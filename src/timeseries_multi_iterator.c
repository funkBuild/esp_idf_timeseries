#include "timeseries_multi_iterator.h"
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>

#include "esp_log.h"

static void heap_swap(size_t* heap, size_t i, size_t j) {
  size_t tmp = heap[i];
  heap[i] = heap[j];
  heap[j] = tmp;
}

/**
 * @brief Compare two sub-iterators by timestamp ascending
 */
static bool heap_less(const timeseries_multi_points_iterator_t* multi, size_t a_idx, size_t b_idx) {
  const multi_points_sub_iter_t* A = &multi->subs[a_idx];
  const multi_points_sub_iter_t* B = &multi->subs[b_idx];
  // ascending by current_ts
  return A->current_ts < B->current_ts;
}

static void heap_sift_up(timeseries_multi_points_iterator_t* multi, size_t pos) {
  while (pos > 0) {
    size_t parent = (pos - 1) / 2;
    if (heap_less(multi, multi->heap[pos], multi->heap[parent])) {
      heap_swap(multi->heap, pos, parent);
      pos = parent;
    } else {
      break;
    }
  }
}

static void heap_sift_down(timeseries_multi_points_iterator_t* multi, size_t pos) {
  size_t size = multi->heap_size;
  while (true) {
    size_t left = 2 * pos + 1;
    size_t right = 2 * pos + 2;
    size_t smallest = pos;
    if (left < size && heap_less(multi, multi->heap[left], multi->heap[smallest])) {
      smallest = left;
    }
    if (right < size && heap_less(multi, multi->heap[right], multi->heap[smallest])) {
      smallest = right;
    }
    if (smallest == pos) {
      break;
    }
    heap_swap(multi->heap, pos, smallest);
    pos = smallest;
  }
}

/**
 * @brief Helper: read the next point from sub-iter i
 * and update multi->subs[i]. If exhausted, mark valid=false.
 */
static bool multi_iter_advance_sub(timeseries_multi_points_iterator_t* multi, size_t i) {
  multi_points_sub_iter_t* sub = &multi->subs[i];
  uint64_t ts = 0;
  timeseries_field_value_t val;

  if (!timeseries_points_iterator_next_timestamp(sub->sub_iter, &ts)) {
    sub->valid = false;
    return false;
  }

  if (!timeseries_points_iterator_next_value(sub->sub_iter, &val)) {
    sub->valid = false;
    // Its remaining points are missing for a reason that may pass.
    if (sub->sub_iter->out_of_memory) multi->failed = true;
    // Free any owned string before abandoning this sub-iterator
    if (sub->current_val.type == TIMESERIES_FIELD_TYPE_STRING) {
      free(sub->current_val.data.string_val.str);
      sub->current_val.data.string_val.str = NULL;
    }
    return false;
  }

  // Free string memory if needed
  /* Save old value for later free */
  timeseries_field_value_t old = sub->current_val;

  sub->current_revision = sub->sub_iter->has_revision
      ? tsdb_revision_at(&sub->sub_iter->revisions, sub->sub_iter->revision_first + sub->sub_iter->current_idx - 1)
      : sub->page_seq;
  sub->current_ts = ts;
  sub->current_val = val; /* new value now installed */

  if (old.type == TIMESERIES_FIELD_TYPE_STRING) {
    free(old.data.string_val.str); /* safe to free old string */
  }

  return true;
}

/* The sub-iterator has no more points. One that this iterator opened is closed
 * and its place in subs[] becomes free. */
static void sub_finished(timeseries_multi_points_iterator_t* multi, size_t i) {
  if (!multi->source.open) return;
  multi_points_sub_iter_t* sub = &multi->subs[i];
  if (sub->current_val.type == TIMESERIES_FIELD_TYPE_STRING) free(sub->current_val.data.string_val.str);
  timeseries_points_iterator_deinit(sub->sub_iter);
  free(sub->sub_iter);
  memset(sub, 0, sizeof(*sub));
  multi->free_subs[multi->free_count++] = i;
}

/* Make sure one more sub-iterator has a place. */
static bool reserve_sub(timeseries_multi_points_iterator_t* multi) {
  if (multi->free_count > 0 || multi->sub_count < multi->sub_cap) return true;
  size_t cap = multi->sub_cap ? multi->sub_cap * 2 : 4;
  if (cap > SIZE_MAX / sizeof(*multi->subs)) return false;
  // An array that grew before another one failed to is only larger than needed.
  multi_points_sub_iter_t* subs = realloc(multi->subs, cap * sizeof(*subs));
  if (!subs) return false;
  multi->subs = subs;
  size_t** lists[] = {&multi->heap, &multi->dedup_buffer, &multi->free_subs};
  for (size_t i = 0; i < sizeof(lists) / sizeof(lists[0]); i++) {
    size_t* grown = realloc(*lists[i], cap * sizeof(*grown));
    if (!grown) return false;
    *lists[i] = grown;
  }
  multi->sub_cap = multi->dedup_buffer_cap = cap;
  return true;
}

/* An entry could not be opened. If there are new entries, everything that is
 * open goes, also points read but not returned: they may have been replaced
 * meanwhile. The merge goes on behind the last point returned. */
static bool renew_entries(timeseries_multi_points_iterator_t* multi) {
  size_t count = 0;
  if (!multi->source.renew || !multi->source.renew(multi->source.ctx, multi->next_ts, &count)) return false;
  while (multi->heap_size > 0) sub_finished(multi, multi->heap[--multi->heap_size]);
  multi->source.count = count;
  multi->next_entry = 0;
  if (count > 0) multi->next_start = multi->source.start(multi->source.ctx, 0);
  return true;
}

/* Whether an entry may hold a point at or before the earliest one known. Asked
 * for every point. */
static inline bool entries_due(const timeseries_multi_points_iterator_t* multi) {
  return multi->next_entry < multi->source.count &&
         (multi->heap_size == 0 || multi->next_start <= multi->subs[multi->heap[0]].current_ts);
}

/* Open every entry that is due. Afterwards all candidates for the next
 * timestamp are in the heap, so the winner among equal timestamps is the same as with all entries open. */
static bool open_due_entries(timeseries_multi_points_iterator_t* multi) {
  while (entries_due(multi)) {
    timeseries_points_iterator_t* iter = reserve_sub(multi) ? calloc(1, sizeof(*iter)) : NULL;
    if (!iter || !multi->source.open(multi->source.ctx, multi->next_entry, iter)) {
      free(iter);
      if (iter && renew_entries(multi)) continue;
      goto fail;
    }
    const uint64_t start = multi->next_start;
    size_t i = multi->free_count > 0 ? multi->free_subs[--multi->free_count] : multi->sub_count++;
    multi_points_sub_iter_t* sub = &multi->subs[i];
    memset(sub, 0, sizeof(*sub));
    sub->sub_iter = iter;
    sub->rank = multi->source.rank(multi->source.ctx, multi->next_entry);
    sub->valid = true;
    if (++multi->next_entry < multi->source.count) {
      multi->next_start = multi->source.start(multi->source.ctx, multi->next_entry);
    }
    if (!multi_iter_advance_sub(multi, i)) {
      sub_finished(multi, i);
      continue;
    }
    // Damaged record: later points may have been returned already.
    if (sub->current_ts < start) goto fail;
    multi->heap[multi->heap_size++] = i;
    heap_sift_up(multi, multi->heap_size - 1);
  }
  return true;
fail:
  multi->failed = true;
  multi->valid = false;
  return false;
}

bool timeseries_multi_points_iterator_init_source(const timeseries_points_source_t* source,
                                                  timeseries_multi_points_iterator_t* out_iter) {
  if (!source || !source->start || !source->rank || !source->open || !out_iter) {
    return false;
  }
  memset(out_iter, 0, sizeof(*out_iter));
  out_iter->source = *source;
  if (source->count > 0) out_iter->next_start = source->start(source->ctx, 0);
  out_iter->valid = true;
  return true;
}

/**
 * Init function
 */
bool timeseries_multi_points_iterator_init(timeseries_points_iterator_t** sub_iters, const uint32_t* page_seqs,
                                           size_t sub_count, timeseries_multi_points_iterator_t* out_iter) {
  if (!out_iter || !sub_iters || sub_count == 0) {
    return false;
  }
  memset(out_iter, 0, sizeof(*out_iter));

  // Allocate sub-iterator array
  out_iter->subs = (multi_points_sub_iter_t*)calloc(sub_count, sizeof(multi_points_sub_iter_t));
  if (!out_iter->subs) {
    return false;
  }
  out_iter->heap = (size_t*)calloc(sub_count, sizeof(size_t));
  if (!out_iter->heap) {
    free(out_iter->subs);
    out_iter->subs = NULL;
    return false;
  }

  // Pre-allocate deduplication buffer (Fix #1.4)
  out_iter->dedup_buffer = (size_t*)malloc(sub_count * sizeof(size_t));
  if (!out_iter->dedup_buffer) {
    free(out_iter->heap);
    free(out_iter->subs);
    out_iter->heap = NULL;
    out_iter->subs = NULL;
    return false;
  }
  out_iter->dedup_buffer_cap = sub_count;

  out_iter->sub_count = sub_count;
  out_iter->heap_size = 0;
  out_iter->valid = true;

  // Initialize each sub-iterator state
  for (size_t i = 0; i < sub_count; i++) {
    multi_points_sub_iter_t* sub = &out_iter->subs[i];
    sub->sub_iter = sub_iters[i];
    sub->page_seq = page_seqs ? page_seqs[i] : 0;
    sub->rank = (uint32_t)i;
    sub->valid = true;

    // Attempt to read the first point
    if (!multi_iter_advance_sub(out_iter, i)) {
      // This sub-iterator was empty from the start
      sub->valid = false;
    }
  }

  // Build initial heap of valid subs
  for (size_t i = 0; i < sub_count; i++) {
    if (out_iter->subs[i].valid) {
      out_iter->heap[out_iter->heap_size++] = i;
    }
  }
  // Heapify
  for (ssize_t i = (ssize_t)out_iter->heap_size / 2 - 1; i >= 0; i--) {
    heap_sift_down(out_iter, i);
  }

  return true;
}

/**
 * Next function
 */
bool timeseries_multi_points_iterator_next(timeseries_multi_points_iterator_t* multi_iter, uint64_t* out_ts,
                                           timeseries_field_value_t* out_val) {
  if (!multi_iter || !multi_iter->valid || (entries_due(multi_iter) && !open_due_entries(multi_iter))) {
    return false;
  }

  if (multi_iter->heap_size == 0) {
    // No more data from any sub-iterator
    multi_iter->valid = false;
    return false;
  }

  // 1) Look at the top of the min-heap => smallest timestamp
  size_t top_index = multi_iter->heap[0];
  uint64_t smallest_ts = multi_iter->subs[top_index].current_ts;
  multi_iter->next_ts = smallest_ts + 1;

  // If neither child ties the root, no descendant can tie it either.
  // Advance the unique winner in place: one sift instead of pop + push.
  if ((multi_iter->heap_size < 2 ||
       multi_iter->subs[multi_iter->heap[1]].current_ts != smallest_ts) &&
      (multi_iter->heap_size < 3 ||
       multi_iter->subs[multi_iter->heap[2]].current_ts != smallest_ts)) {
    multi_points_sub_iter_t *sub = &multi_iter->subs[top_index];
    if (out_ts) *out_ts = smallest_ts;
    if (out_val) *out_val = sub->current_val;
    if (sub->current_val.type == TIMESERIES_FIELD_TYPE_STRING) {
      if (!out_val) free(sub->current_val.data.string_val.str);
      sub->current_val.data.string_val.str = NULL;
      sub->current_val.data.string_val.length = 0;
    }
    if (!multi_iter_advance_sub(multi_iter, top_index)) {
      multi_iter->heap[0] = multi_iter->heap[--multi_iter->heap_size];
      sub_finished(multi_iter, top_index);
    }
    if (multi_iter->heap_size > 1) heap_sift_down(multi_iter, 0);
    return true;
  }

  // We'll gather all sub-iterators that have this same timestamp
  // so we can pick the newest (max page_seq)
  uint64_t best_seq = multi_iter->subs[top_index].current_revision;
  size_t best_sub = top_index;

  // We'll pop from the heap each sub-iterator that has the same timestamp
  // keep them in a temporary list
  size_t same_ts_pop_count = 0;
  // Use pre-allocated deduplication buffer (Fix #1.4)
  size_t* popped = multi_iter->dedup_buffer;

  // Fully overlapping records commonly have every head at the same time.
  // Consume that whole group without repeatedly repairing an emptying heap.
  bool all_same = true;
  for (size_t i = 1; i < multi_iter->heap_size; i++) {
    if (multi_iter->subs[multi_iter->heap[i]].current_ts != smallest_ts) {
      all_same = false;
      break;
    }
  }
  if (all_same) {
    same_ts_pop_count = multi_iter->heap_size;
    memcpy(popped, multi_iter->heap, same_ts_pop_count * sizeof(*popped));
    multi_iter->heap_size = 0;
  } else {
    while (multi_iter->heap_size > 0) {
      size_t idx = multi_iter->heap[0];
      if (multi_iter->subs[idx].current_ts != smallest_ts) break;
      multi_iter->heap[0] = multi_iter->heap[--multi_iter->heap_size];
      if (multi_iter->heap_size > 0) heap_sift_down(multi_iter, 0);
      popped[same_ts_pop_count++] = idx;
    }
  }
  for (size_t i = 0; i < same_ts_pop_count; i++) {
    size_t idx = popped[i];
    uint64_t seq = multi_iter->subs[idx].current_revision;
    if (seq >= best_seq && (seq > best_seq || multi_iter->subs[idx].rank > multi_iter->subs[best_sub].rank)) {
      best_seq = seq;
      best_sub = idx;
    }
  }

  // Now 'popped[0..same_ts_pop_count-1]' are the sub-iterators
  // that all had 'smallest_ts'. Among them we keep the one with `best_seq`,
  // discard the others.

  // 2) The "winning" sub-iterator is best_sub
  if (out_ts) {
    *out_ts = smallest_ts;
  }
  if (out_val) {
    *out_val = multi_iter->subs[best_sub].current_val;
    // Transfer string ownership to the caller: NULL out the winning sub's
    // string pointer so that multi_iter_advance_sub (called below) does not
    // free the string we just handed to the caller via out_val.
    if (multi_iter->subs[best_sub].current_val.type == TIMESERIES_FIELD_TYPE_STRING) {
      multi_iter->subs[best_sub].current_val.data.string_val.str = NULL;
      multi_iter->subs[best_sub].current_val.data.string_val.length = 0;
    }
  } else {
    // No caller to receive ownership — free the string to avoid leak
    if (multi_iter->subs[best_sub].current_val.type == TIMESERIES_FIELD_TYPE_STRING) {
      free(multi_iter->subs[best_sub].current_val.data.string_val.str);
      multi_iter->subs[best_sub].current_val.data.string_val.str = NULL;
      multi_iter->subs[best_sub].current_val.data.string_val.length = 0;
    }
  }

  // 3) For each popped sub-iterator:
  //    - if it's the “winner,” we read its next point
  //    - if it's not the winner, we just discard that point
  //      (and read next from the sub-iterator anyway, because we consumed it)
  for (size_t i = 0; i < same_ts_pop_count; i++) {
    size_t sid = popped[i];

    // Attempt to read the next point from that sub-iterator
    if (multi_iter->subs[sid].valid) {
      // We'll do an unconditional advance, because we consumed the point
      // (even if it lost, it’s been “consumed” from the perspective of dedup).
      if (!multi_iter_advance_sub(multi_iter, sid)) {
        // sub-iterator is exhausted => no re-insertion into heap
        sub_finished(multi_iter, sid);
        continue;
      }
      // If we successfully read the next point, push it back into heap
      if (multi_iter->subs[sid].valid) {
        multi_iter->heap[multi_iter->heap_size++] = sid;
        if (!all_same) heap_sift_up(multi_iter, multi_iter->heap_size - 1);
      }
    }
  }
  if (all_same) {
    for (size_t i = multi_iter->heap_size / 2; i > 0; i--)
      heap_sift_down(multi_iter, i - 1);
  }
  // No free needed - using pre-allocated buffer (Fix #1.4)

  return true;
}

void timeseries_multi_points_iterator_deinit(timeseries_multi_points_iterator_t* multi_iter) {
  if (!multi_iter) {
    return;
  }

  // Free any string memory
  for (size_t i = 0; i < multi_iter->sub_count; i++) {
    if (multi_iter->subs[i].current_val.type == TIMESERIES_FIELD_TYPE_STRING) {
      free(multi_iter->subs[i].current_val.data.string_val.str);
    }
    if (multi_iter->source.open && multi_iter->subs[i].sub_iter) {
      timeseries_points_iterator_deinit(multi_iter->subs[i].sub_iter);
      free(multi_iter->subs[i].sub_iter);
    }
  }
  free(multi_iter->free_subs);

  if (multi_iter->subs) {
    // We do NOT deinit sub->sub_iter here unless we own them
    // They might be owned externally.
    free(multi_iter->subs);
    multi_iter->subs = NULL;
  }
  if (multi_iter->heap) {
    free(multi_iter->heap);
    multi_iter->heap = NULL;
  }
  if (multi_iter->dedup_buffer) {
    free(multi_iter->dedup_buffer);
    multi_iter->dedup_buffer = NULL;
  }
  memset(multi_iter, 0, sizeof(*multi_iter));
}

// Equal timestamps can appear only below equal-timestamp parents. Visit just
// that subtree when peek needs the same winner as next; depth is O(log n).
static size_t peek_winner(const timeseries_multi_points_iterator_t *multi,
                          size_t pos, uint64_t timestamp, size_t best) {
  if (pos >= multi->heap_size) return best;
  size_t index = multi->heap[pos];
  if (multi->subs[index].current_ts != timestamp) return best;
  if (multi->subs[index].current_revision > multi->subs[best].current_revision ||
      (multi->subs[index].current_revision == multi->subs[best].current_revision &&
       multi->subs[index].rank > multi->subs[best].rank)) best = index;
  best = peek_winner(multi, 2 * pos + 1, timestamp, best);
  return peek_winner(multi, 2 * pos + 2, timestamp, best);
}

bool timeseries_multi_points_iterator_peek(timeseries_multi_points_iterator_t* multi_iter, uint64_t* out_ts,
                                           timeseries_field_value_t* out_val) {
  if (!multi_iter || !out_ts || !out_val) {
    return false;
  }
  if (!multi_iter->valid || (entries_due(multi_iter) && !open_due_entries(multi_iter)) || multi_iter->heap_size == 0) {
    return false;
  }

  // The top of the heap is the sub-iterator with the smallest current_ts
  size_t top_index = multi_iter->heap[0];
  top_index = peek_winner(multi_iter, 0, multi_iter->subs[top_index].current_ts, top_index);
  multi_points_sub_iter_t* sub = &multi_iter->subs[top_index];

  if (!sub->valid) {
    // Shouldn't happen if heap_size > 0, but just in case
    return false;
  }

  *out_ts = sub->current_ts;
  *out_val = sub->current_val;
  return true;
}
