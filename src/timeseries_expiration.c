#include "timeseries_epoch.h"
#include "timeseries_expiration.h"
#include "timeseries_record_order.h"
#include "timeseries_revision.h"

#include "esp_err.h"
#include "esp_log.h"
#include "esp_partition.h"

#include "timeseries_compaction.h"        // timeseries_compact_page_list()
#include "timeseries_compaction_merge.h"  // tsdb_record_ref_t
#include "timeseries_flash_utils.h"       // tsdb_flash_write_byte()
#include "timeseries_data.h"
#include "timeseries_internal.h"
#include "timeseries_iterator.h"
#include "timeseries_page_cache.h"        // tsdb_pagecache_get_total_active_size(), batches
#include "timeseries_page_cache_snapshot.h"

#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"

#include <inttypes.h>
#include <stdlib.h>
#include <string.h>

static const char *TAG = "TimeseriesExpiration";

/*
 * Expiration by horizon.
 *
 * Guarantee: after a run there is one horizon T such that no point older
 * than T survives and no point at or after T is removed, for every series,
 * whatever the record layout. (A point inserted while the run is in progress
 * may be older than T; it is expired by a later run.) The exception is a run
 * that has to drop whole pages, see below: then the series end at different
 * times.
 *
 * A run picks the smallest T whose removal is estimated to free the
 * requested bytes. T is found by a TSDB_EXPIRE_EDGES-way search: each pass
 * evaluates TSDB_EXPIRE_EDGES candidate horizons over a window, and the next
 * pass searches the part of the chosen bucket where the estimate can change
 * (inside some record's span). Empty time between records is never
 * subdivided, so one outlier timestamp far from the rest (2^62, microseconds
 * among milliseconds, UINT64_MAX) cannot make the steps coarser than the
 * data: the search ends at a 1 ms step or at a record boundary, so a run
 * removes at most the target plus the points at the chosen timestamp (and
 * the conservative trim charge below).
 *   - a record entirely before T is soft-deleted (as before);
 *   - a record straddling T is trimmed: its page is rewritten without the points
 *     before T, by the merge of a compaction (the points keep their revisions),
 *     and the new page takes the place of the old one in the order of the pages;
 *   - other records at or after T are untouched.
 * The pages come in the order in which their data was written
 * (timeseries_clearing.c): so a value goes before the one that replaced it, and
 * does not show again meanwhile, nor if a trim fails: that leaves its page as it
 * was, and nothing further is deleted. The pages that lost records are
 * then rewritten without them (timeseries_compact_page_list), which is what
 * returns space. The usage threshold only decides whether a run starts; a run
 * frees the requested bytes (reduction_threshold of the partition), as it
 * always has. If a round frees less than that (records appended meanwhile,
 * or the trim bound), a later horizon is chosen for the rest, at most
 * TSDB_EXPIRE_MAX_ROUNDS times per run.
 *
 * Estimates are conservative: a trimmed record is charged a new record of
 * its kept fraction plus 25% and a fixed overhead. At most
 * TSDB_EXPIRE_MAX_TRIMS records are trimmed per round; if the horizon that
 * frees enough would need more, the largest horizon below it within that bound
 * is used and the next round continues. If there is none, as with more series
 * than the bound, the pages written first are dropped instead
 * (tsdb_drop_oldest()).
 *
 * The horizon is not stored: every run recomputes it from the records.
 */
#define TSDB_EXPIRE_EDGES 128
#define TSDB_EXPIRE_MAX_TRIMS 64
#define TSDB_EXPIRE_MAX_ROUNDS 4
#define TSDB_EXPIRE_TRIM_OVERHEAD 64
// Each refinement shrinks the step at least TSDB_EXPIRE_EDGES-fold; 128^10 > 2^64.
#define TSDB_EXPIRE_MAX_REFINES 10

// Makes the header's times those of the record's oldest and newest point. In a
// record out of time order they are not: taken as they are, its newest points
// could be expired as old ones. False if the record is not usable, or cannot be
// read now.
static bool oldest_and_newest(timeseries_db_t *db, uint32_t record_offset, timeseries_field_data_header_t *rec) {
  uint64_t oldest, newest;
  tsdb_record_order_t order = tsdb_record_oldest_newest(db, record_offset + sizeof(*rec), rec, &oldest, &newest);
  rec->start_time = oldest;
  rec->end_time = newest;
  return order != TSDB_RECORD_FAILED && oldest <= newest;  // a damaged record goes by its header
}

// The record's start_time and end_time are those of its oldest and newest point.
typedef bool (*record_visit_t)(void *ctx, uint32_t page_offset, const timeseries_page_header_t *page,
                               uint32_t record_offset, const timeseries_field_data_header_t *record);

// Visit every live (not soft-deleted) record of every ACTIVE field-data page.
static bool visit_live_records(timeseries_db_t *db, record_visit_t visit, void *ctx) {
  timeseries_page_cache_iterator_t page_iter;
  if (!timeseries_page_cache_iterator_init(db, &page_iter)) return false;
  uint8_t *window = malloc(4096);
  bool ok = window != NULL;
  timeseries_page_header_t hdr;
  uint32_t page_offset = 0, page_size = 0;
  while (ok && timeseries_page_cache_iterator_next(&page_iter, &hdr, &page_offset, &page_size)) {
    if (hdr.magic_number != TIMESERIES_MAGIC_NUM || hdr.page_type != TIMESERIES_PAGE_TYPE_FIELD_DATA ||
        hdr.page_state != TIMESERIES_PAGE_STATE_ACTIVE)
      continue;
    timeseries_fielddata_iterator_t it;
    if (!timeseries_fielddata_iterator_init_window(db, page_offset, page_size, window, 4096, &it)) {
      ok = false;
    } else {
      timeseries_field_data_header_t rec;
      while (ok && timeseries_fielddata_iterator_next(&it, &rec)) {
        if (!(rec.flags & TSDB_FIELDDATA_FLAG_DELETED)) continue;  // bit cleared = deleted
        if (!rec.record_count || !oldest_and_newest(db, page_offset + it.current_record_offset, &rec)) continue;
        ok = visit(ctx, page_offset, &hdr, it.current_record_offset, &rec);
      }
      if (it.read_error) ok = false;
      timeseries_fielddata_iterator_deinit(&it);
    }
  }
  timeseries_page_cache_iterator_deinit(&page_iter);
  free(window);
  return ok;
}

// ---------------------------------------------------------------------------
// Choosing the horizon
// ---------------------------------------------------------------------------

typedef struct {
  uint64_t min_start, max_end;
  size_t records;
} bounds_ctx_t;

static bool visit_bounds(void *p, uint32_t po, const timeseries_page_header_t *ph, uint32_t ro,
                         const timeseries_field_data_header_t *r) {
  (void)po;
  (void)ph;
  (void)ro;
  bounds_ctx_t *b = p;
  if (!b->records || r->start_time < b->min_start) b->min_start = r->start_time;
  if (!b->records || r->end_time > b->max_end) b->max_end = r->end_time;
  b->records++;
  return true;
}

// Candidate horizons edge[i] = min(lo + (i+1)*width, hi), i < TSDB_EXPIRE_EDGES.
// Bucket i holds the values v with edge[i-1] <= v < edge[i] (edge[-1] = lo).
typedef struct {
  uint64_t lo, hi, width;
  int64_t full_from[TSDB_EXPIRE_EDGES + 1];  // difference array: bytes of records ending before edge
  int64_t net[TSDB_EXPIRE_EDGES];            // straddling records: bytes freed minus trim output
  uint32_t straddlers[TSDB_EXPIRE_EDGES];    // records with start < edge[i] <= end
  uint32_t lo_straddlers;                    // records with start < lo <= end
  // Where the estimate can change inside bucket i: the lowest record start
  // in it and the highest end + 1 of a record ending in it.
  uint64_t first_start[TSDB_EXPIRE_EDGES], last_end[TSDB_EXPIRE_EDGES];
  bool any_start[TSDB_EXPIRE_EDGES], any_end[TSDB_EXPIRE_EDGES];
} edges_t;

static uint64_t edge_at(const edges_t *e, size_t i) {
  uint64_t span = e->hi - e->lo;
  // (i+1)*width > span, tested without forming the product (it can wrap).
  if (e->width > span / (i + 1)) return e->hi;
  return e->lo + (uint64_t)(i + 1) * e->width;
}

// First edge index whose value is > x (TSDB_EXPIRE_EDGES if none).
static size_t first_edge_above(const edges_t *e, uint64_t x) {
  if (x < e->lo) return 0;
  if (x >= e->hi) return TSDB_EXPIRE_EDGES;  // edges are <= hi (clamped ones equal it)
  return (size_t)((x - e->lo) / e->width);  // < TSDB_EXPIRE_EDGES since x - lo < hi - lo
}

static uint32_t record_bytes(const timeseries_field_data_header_t *r) {
  return (uint32_t)sizeof(*r) + r->record_length;
}

// Conservative size of the record a trim at horizon t (start < t <= end) writes.
static int64_t trim_output_estimate(const timeseries_field_data_header_t *r, uint64_t t) {
  // Kept fraction of the time span, (a+1)/(b+1). Both spans can be 2^64 wide
  // (a record over [0, UINT64_MAX]), so they are scaled below 2^32 first,
  // rounding the fraction up; the product with the count then fits.
  uint64_t a = r->end_time - t, b = r->end_time - r->start_time, num, den;
  if (b < (1ULL << 32)) {
    num = a + 1;
    den = b + 1;
  } else {
    unsigned s = 0;
    while ((b >> s) >= (1ULL << 32)) s++;
    num = (a >> s) + 1;  // (a+1)/(b+1) <= ((a>>s)+1)/(b>>s), and b>>s >= 2^31
    den = b >> s;
  }
  uint64_t kept = (num * (uint64_t)r->record_count + den - 1) / den;
  if (kept > r->record_count) kept = r->record_count;
  uint64_t bytes = ((uint64_t)r->record_length * kept + r->record_count - 1) / r->record_count;
  return (int64_t)(sizeof(*r) + TSDB_EXPIRE_TRIM_OVERHEAD + bytes + bytes / 4);
}

static bool visit_edges(void *p, uint32_t po, const timeseries_page_header_t *ph, uint32_t ro,
                        const timeseries_field_data_header_t *r) {
  (void)po;
  (void)ph;
  (void)ro;
  edges_t *e = p;
  if (r->start_time < e->lo && r->end_time >= e->lo) e->lo_straddlers++;
  if (r->start_time >= e->lo) {
    size_t b = first_edge_above(e, r->start_time);
    if (b < TSDB_EXPIRE_EDGES && (!e->any_start[b] || r->start_time < e->first_start[b])) {
      e->first_start[b] = r->start_time;
      e->any_start[b] = true;
    }
  }
  if (r->end_time >= e->lo) {
    size_t b = first_edge_above(e, r->end_time);  // b < EDGES: end < hi, so end + 1 cannot wrap
    if (b < TSDB_EXPIRE_EDGES && (!e->any_end[b] || r->end_time + 1 > e->last_end[b])) {
      e->last_end[b] = r->end_time + 1;
      e->any_end[b] = true;
    }
  }
  // Records entirely before edge i: every edge above end_time.
  e->full_from[first_edge_above(e, r->end_time)] += record_bytes(r);
  // Records straddling edge i: start < edge <= end.
  for (size_t i = first_edge_above(e, r->start_time); i < TSDB_EXPIRE_EDGES; i++) {
    uint64_t t = edge_at(e, i);
    if (t > r->end_time) break;
    if (t <= r->start_time) continue;
    e->straddlers[i]++;
    e->net[i] += (int64_t)record_bytes(r) - trim_output_estimate(r, t);
  }
  return true;
}

// Evaluate the candidate horizons in (lo, hi]. freed[i] is the estimated
// bytes a run at edge i returns.
static bool evaluate_edges(timeseries_db_t *db, edges_t *e, uint64_t lo, uint64_t hi, int64_t *freed) {
  memset(e, 0, sizeof(*e));
  e->lo = lo;
  e->hi = hi;
  uint64_t span = hi - lo;  // ceil(span / EDGES) without the wrapping add
  e->width = span / TSDB_EXPIRE_EDGES + (span % TSDB_EXPIRE_EDGES != 0);
  if (!e->width) e->width = 1;
  if (!visit_live_records(db, visit_edges, e)) return false;
  int64_t full = 0;
  for (size_t i = 0; i < TSDB_EXPIRE_EDGES; i++) {
    full += e->full_from[i];
    freed[i] = full + e->net[i];
  }
  return true;
}

// Smallest edge freeing >= target. If more records straddle it than one round
// may trim, the largest edge below it that keeps the bound and frees anything:
// never one above, however few straddle it. With more series than the bound,
// that would be one near the newest point, and nearly all of the history would
// go to free a few KiB. False when there is none.
static bool pick_edge(const edges_t *e, const int64_t *freed, int64_t target, size_t *out, bool *met) {
  size_t i = 0;
  while (i < TSDB_EXPIRE_EDGES && freed[i] < target) i++;
  *met = i < TSDB_EXPIRE_EDGES && e->straddlers[i] <= TSDB_EXPIRE_MAX_TRIMS;
  if (*met) {
    *out = i;
    return true;
  }
  while (i-- > 0) {
    if (e->straddlers[i] <= TSDB_EXPIRE_MAX_TRIMS && freed[i] > 0) {
      *out = i;
      return true;
    }
  }
  return false;
}

// The part (*lo, *hi] of bucket i (edge[i-1], edge[i]] worth searching. The
// estimate only changes at a horizon inside some record's (start, end + 1],
// so the smallest horizon in the bucket that frees what edge[i] frees lies
// there; empty time around the records is dropped. *hi frees what edge[i]
// frees: no record straddles or ends in [*hi, edge[i]).
static void narrow_bucket(const edges_t *e, size_t i, uint64_t *lo, uint64_t *hi) {
  uint64_t a = i ? edge_at(e, i - 1) : e->lo, b = edge_at(e, i);
  bool crosses_a = i ? e->straddlers[i - 1] > 0 : e->lo_straddlers > 0;
  *lo = (!crosses_a && e->any_start[i]) ? e->first_start[i] : a;
  *hi = (!e->straddlers[i] && e->any_end[i]) ? e->last_end[i] : b;
  if (*lo >= *hi) {
    *lo = a;
    *hi = b;
  }
}

// Choose the horizon for this round; 0 when there is none. *crowded: because
// more records straddle every useful one than a round may trim.
static bool choose_horizon(timeseries_db_t *db, int64_t target, uint64_t *horizon, bool *crowded) {
  *horizon = 0;
  *crowded = false;
  bounds_ctx_t b = {0};
  if (!visit_live_records(db, visit_bounds, &b)) return false;
  if (!b.records) return true;
  // The last edge (max_end + 1) removes everything and needs no trims. At
  // UINT64_MAX it saturates: a point there is never expired, the rest can be.
  uint64_t lo = b.min_start, hi = b.max_end == UINT64_MAX ? UINT64_MAX : b.max_end + 1;
  if (lo >= hi) return true;  // every point is at UINT64_MAX
  edges_t *e = malloc(sizeof(*e));
  int64_t *freed = malloc(TSDB_EXPIRE_EDGES * sizeof(*freed));
  bool ok = e && freed;
  size_t i = 0;
  bool met = false;
  if (ok) ok = evaluate_edges(db, e, lo, hi, freed);
  if (ok && pick_edge(e, freed, target, &i, &met)) {
    uint64_t t = edge_at(e, i);
    // When the target decided the edge, search its bucket again, narrowed to
    // the records in it, until the step is 1 ms. A coarse edge must not stand
    // in for a finer search that finds none: with one time far from the rest,
    // it lies behind all of the history.
    for (int pass = 0; met && e->width > 1 && pass < TSDB_EXPIRE_MAX_REFINES; pass++) {
      uint64_t a, z;
      narrow_bucket(e, i, &a, &z);
      if (z - a <= 1) {
        t = z;  // the only candidate left
        break;
      }
      size_t j;
      bool met2 = false;
      ok = evaluate_edges(db, e, a, z, freed);
      if (!ok || !pick_edge(e, freed, target, &j, &met2)) {
        t = 0;
        *crowded = ok;
        break;
      }
      i = j;
      t = edge_at(e, i);
      met = met2;
    }
    *horizon = t;
  } else if (ok) {
    for (size_t k = 0; k < TSDB_EXPIRE_EDGES && !*crowded; k++) *crowded = e->straddlers[k] > TSDB_EXPIRE_MAX_TRIMS;
  }
  free(e);
  free(freed);
  return ok;
}

// ---------------------------------------------------------------------------
// Applying the horizon
// ---------------------------------------------------------------------------

// The pages with records that straddle the horizon.
typedef struct {
  uint64_t horizon;
  struct {
    uint32_t offset, size, sequence;
    uint8_t level;
    size_t trimmed, deleted;  // records
    int64_t freed;
  } pages[TSDB_EXPIRE_MAX_TRIMS];
  size_t count, records;
  bool overflow;
} trims_t;
typedef typeof(((trims_t *)0)->pages[0]) trim_page_t;

// Whether the data of the first page was written before that of the second:
// < 0, 0 (the same page), > 0.
static int compare_age(uint8_t level, uint32_t sequence, uint8_t other_level, uint32_t other_sequence) {
  if (level != other_level) return level > other_level ? -1 : 1;
  return sequence < other_sequence ? -1 : sequence > other_sequence;
}

static int compare_trims(const void *a, const void *b) {
  const trim_page_t *x = a, *y = b;
  return compare_age(x->level, x->sequence, y->level, y->sequence);
}

static bool visit_straddlers(void *p, uint32_t po, const timeseries_page_header_t *ph, uint32_t ro,
                             const timeseries_field_data_header_t *r) {
  (void)ro;
  trims_t *t = p;
  if (!(r->start_time < t->horizon && r->end_time >= t->horizon)) return true;
  if (t->records == TSDB_EXPIRE_MAX_TRIMS) {
    t->overflow = true;
    return false;
  }
  t->records++;
  if (!t->count || t->pages[t->count - 1].offset != po) {
    memset(&t->pages[t->count], 0, sizeof(t->pages[0]));
    t->pages[t->count].offset = po;
    t->pages[t->count].size = ph->page_size;
    t->pages[t->count].sequence = ph->sequence_num;
    t->pages[t->count++].level = ph->field_data_level;
  }
  t->pages[t->count - 1].trimmed++;
  t->pages[t->count - 1].freed += (int64_t)record_bytes(r) - trim_output_estimate(r, t->horizon);
  return true;
}

typedef struct {
  uint32_t *pages;
  size_t count, capacity;
  bool oom;
} page_list_t;

static bool page_list_add(page_list_t *l, uint32_t page) {
  for (size_t i = 0; i < l->count; i++)
    if (l->pages[i] == page) return true;
  if (l->count == l->capacity) {
    size_t cap = l->capacity ? l->capacity * 2 : 16;
    uint32_t *grown = realloc(l->pages, cap * sizeof(*grown));
    if (!grown) {
      l->oom = true;
      return false;
    }
    l->pages = grown;
    l->capacity = cap;
  }
  l->pages[l->count++] = page;
  return true;
}

// Soft-delete one record: clear its DELETED bit (1 -> 0). Caller holds
// flash_write_mutex. The record must still be the one that was found.
bool tsdb_soft_delete_record(timeseries_db_t *db, const tsdb_record_ref_t *ref) {
  uint32_t abs = ref->page_offset + ref->record_offset;
  timeseries_page_header_t page;
  timeseries_field_data_header_t now;
  if (esp_partition_read(db->partition, ref->page_offset, &page, sizeof(page)) != ESP_OK ||
      esp_partition_read(db->partition, abs, &now, sizeof(now)) != ESP_OK)
    return false;
  if (page.magic_number != TIMESERIES_MAGIC_NUM || page.page_state != TIMESERIES_PAGE_STATE_ACTIVE ||
      tsdb_page_number(&page) != ref->page_sequence || memcmp(now.series_id, ref->header.series_id, 16) ||
      now.record_count != ref->header.record_count || now.record_length != ref->header.record_length) {
    ESP_LOGW(TAG, "Record @0x%08" PRIx32 " changed since it was found; not deleted", abs);
    return false;
  }
  if (!(now.flags & TSDB_FIELDDATA_FLAG_DELETED)) return true;
  return tsdb_flash_write_byte(db->partition, abs + offsetof(timeseries_field_data_header_t, flags),
                               (uint8_t)(now.flags & ~TSDB_FIELDDATA_FLAG_DELETED)) == ESP_OK;
}

typedef struct {
  tsdb_record_ref_t ref;
  uint8_t level;  // of its page
} expired_record_t;

typedef struct {
  uint64_t horizon;
  expired_record_t *records;  // all points older than the horizon
  size_t count, capacity;
} expired_t;

static bool visit_expired(void *p, uint32_t po, const timeseries_page_header_t *ph, uint32_t ro,
                          const timeseries_field_data_header_t *r) {
  expired_t *x = p;
  if (r->end_time >= x->horizon) return true;
  if (x->count == x->capacity) {
    size_t cap = x->capacity ? x->capacity * 2 : 64;
    expired_record_t *grown = realloc(x->records, cap * sizeof(*grown));
    if (!grown) return false;
    x->records = grown;
    x->capacity = cap;
  }
  x->records[x->count++] = (expired_record_t){{po, ph->sequence_num, ro, *r}, ph->field_data_level};
  return true;
}

// By the age of the page, in a page oldest points first.
static int compare_expired(const void *a, const void *b) {
  const expired_record_t *x = a, *y = b;
  const int age = compare_age(x->level, x->ref.page_sequence, y->level, y->ref.page_sequence);
  if (age) return age;
  return x->ref.header.end_time < y->ref.header.end_time ? -1 : x->ref.header.end_time > y->ref.header.end_time;
}

// One round at `horizon`, page by page in the order in which their data was
// written. A page with records that straddle it is rewritten from there on,
// completely or not at all; in the others, expired records are deleted. Ends at
// the first failure. *freed: bytes the round returns (deleted records, less a
// conservative estimate of the trim outputs).
static bool expire_before(timeseries_db_t *db, uint64_t horizon, page_list_t *modified, size_t *trimmed,
                          size_t *deleted, int64_t *freed) {
  *trimmed = *deleted = 0;
  *freed = 0;
  trims_t *trims = calloc(1, sizeof(*trims));
  if (!trims) return false;
  trims->horizon = horizon;
  expired_t x = {.horizon = horizon};
  bool ok = visit_live_records(db, visit_straddlers, trims) && visit_live_records(db, visit_expired, &x);
  if (trims->overflow) {
    // Records were appended since the horizon was chosen; the next round
    // chooses again.
    ESP_LOGW(TAG, "More than %d records straddle the horizon; skipping this round", TSDB_EXPIRE_MAX_TRIMS);
  }
  // Expired records in the same pages go with the rewriting.
  size_t left = 0;
  for (size_t i = 0; ok && i < x.count; i++) {
    size_t p = 0;
    while (p < trims->count && trims->pages[p].offset != x.records[i].ref.page_offset) p++;
    if (p == trims->count) {
      x.records[left++] = x.records[i];
    } else {
      trims->pages[p].deleted++;
      trims->pages[p].freed += record_bytes(&x.records[i].ref.header);
    }
  }
  x.count = left;
  qsort(trims->pages, trims->count, sizeof(trims->pages[0]), compare_trims);
  if (x.count) qsort(x.records, x.count, sizeof(*x.records), compare_expired);
  for (size_t p = 0, i = 0; ok && (p < trims->count || i < x.count);) {
    const trim_page_t *page = p < trims->count ? &trims->pages[p] : NULL;
#define BEFORE_THE_PAGE(record) \
  (!page || compare_age((record).level, (record).ref.page_sequence, page->level, page->sequence) < 0)
    if (i == x.count || !BEFORE_THE_PAGE(x.records[i])) {
      ok = tsdb_trim_page_held(db, page->offset, page->size, page->level, horizon);
      if (!ok) break;
      *trimmed += page->trimmed;
      *deleted += page->deleted;
      *freed += page->freed;
      p++;
      continue;
    }
    // A few at a time, so inserts can go on.
    tsdb_write_lock(db);
    for (size_t end = i + 32; ok && i < end && i < x.count && BEFORE_THE_PAGE(x.records[i]); i++) {
      const tsdb_record_ref_t *ref = &x.records[i].ref;
      ok = tsdb_soft_delete_record(db, ref) && page_list_add(modified, ref->page_offset);
      if (!ok) break;
      ++*deleted;
      *freed += record_bytes(&ref->header);
    }
    if (db->flash_write_mutex) xSemaphoreGive(db->flash_write_mutex);
#undef BEFORE_THE_PAGE
  }
  free(trims);
  free(x.records);
  return ok;
}

/**
 * @brief Return usage as a fraction (0.0..1.0).
 */
static bool get_usage_ratio(timeseries_db_t *db, float *out_ratio) {
  if (!db || !out_ratio) {
    return false;
  }
  uint32_t partition_size = db->partition->size;
  uint32_t used_space = tsdb_pagecache_get_total_active_size(db);
  *out_ratio = (float)used_space / (float)partition_size;
  return true;
}

// Lowers *left by what was freed. *crowded as in choose_horizon().
static bool expire_to_horizon(timeseries_db_t *db, int64_t *left, bool *crowded) {
  bool ok = true;
  uint64_t previous = 0;
  *crowded = false;
  for (int round = 0; round < TSDB_EXPIRE_MAX_ROUNDS && *left > 0; round++) {
    uint64_t horizon = 0;
    if (!choose_horizon(db, *left, &horizon, crowded)) return false;
    if (!horizon || horizon <= previous) break;  // nothing (more) to expire
    page_list_t modified = {0};
    size_t trimmed = 0, deleted = 0;
    int64_t freed = 0;
    ok = expire_before(db, horizon, &modified, &trimmed, &deleted, &freed);
    *left -= freed;
    ESP_LOGI(TAG, "Expiration round %d: horizon %" PRIu64 ", %zu record(s) trimmed, %zu deleted", round, horizon,
             trimmed, deleted);
    // Reclaim what was deleted, even after a partial failure.
    if (modified.count && !timeseries_compact_page_list(db, modified.pages, modified.count)) ok = false;
    free(modified.pages);
    if (!ok) break;
    // Nothing read so far is used again: the pages this round retired can
    // hold the next round's trims.
    tsdb_epoch_quiesce(db);
    previous = horizon;
  }
  return ok;
}

bool timeseries_expiration_run(timeseries_db_t *db, float usage_threshold,
                               float reduction_threshold) {
  // Positive comparisons also reject NaN, before the float-to-integer conversion.
  if (!db || !db->partition || !db->partition->size ||
      !(usage_threshold > 0.0f && usage_threshold < 1.0f) ||
      !(reduction_threshold > 0.0f && reduction_threshold < 1.0f)) return false;
  float used_ratio;
  if (!get_usage_ratio(db, &used_ratio)) return false;
  if (used_ratio < usage_threshold) return true;

  // Own the slot throughout discovery, deletion and rewriting. A streaming
  // compactor may already have decoded a source record; deleting that source
  // while it runs would let its output resurrect the expired data.
  bool expected = false;
  if (!atomic_compare_exchange_strong(&db->compaction_in_progress, &expected, true)) return false;
  uint32_t bytes_to_free = (uint32_t)((float)db->partition->size * reduction_threshold);
  if (!bytes_to_free) bytes_to_free = 1;
  tsdb_restore_time_order_held(db);
  bool ok = tsdb_expire_bytes_held(db, bytes_to_free);
  atomic_store(&db->compaction_in_progress, false);
  return ok;
}

// The calling task frees space: its allocations may use the reserves
// (timeseries_data.h). Returns the previous holder, for exempt_end().
static TaskHandle_t exempt_begin(timeseries_db_t *db) {
  return atomic_exchange(&db->maintenance_exempt, xTaskGetCurrentTaskHandle());
}

static void exempt_end(timeseries_db_t *db, TaskHandle_t previous) {
  atomic_store(&db->maintenance_exempt, previous);
}

bool tsdb_expire_bytes_held(timeseries_db_t *db, uint32_t bytes_to_free) {
  if (!db || !db->partition || !bytes_to_free) return false;
  TaskHandle_t previous = exempt_begin(db);
  uint32_t no_room = atomic_load(&db->no_room_count);
  int64_t left = bytes_to_free;
  bool crowded = false;
  bool ok = expire_to_horizon(db, &left, &crowded);
  // On a full, fragmented partition the trims may find no room even in the
  // reserves; a failed trim deletes nothing. With more series than a round may
  // trim, trims would write many times what they free. Dropping the oldest
  // pages needs no room and writes next to nothing. (Other failures are
  // reported as they are.) Space given up already that a running operation may
  // still read is not made up for: a later run finds it free.
  const bool short_of_room = !ok && atomic_load(&db->no_room_count) != no_room;
  if (left > 0 && (short_of_room || (ok && crowded)) &&
      !(tsdb_retired_pinned_by_others(db) &&
        tsdb_usable_free_after_readers(db) >= tsdb_usable_free(db) + bytes_to_free)) {
    size_t pages = 0;
    ok = tsdb_drop_oldest(db, tsdb_usable_free_after_readers(db) + (uint32_t)left, SIZE_MAX, &pages, NULL) && pages;
  }
  exempt_end(db, previous);
  return ok;
}

// ---------------------------------------------------------------------------
// Reclaiming deleted records
// ---------------------------------------------------------------------------

/*
 * A deleted record keeps its space until its page is rewritten. Expiration
 * and dropping rewrite the pages they change, and compaction drops deleted
 * records as it merges, but a rewrite can fail for lack of room, and the top
 * level is never compacted: deleted records left there would hold the space
 * while clearing expired live data instead.
 */
typedef struct {
  uint32_t offset, size, live;
} page_garbage_t;

// The live and deleted record bytes of an ACTIVE field-data page.
static bool page_record_bytes(timeseries_db_t *db, uint32_t offset, uint32_t size, uint8_t *window, uint32_t *live,
                              uint32_t *dead) {
  timeseries_fielddata_iterator_t it;
  timeseries_field_data_header_t r;
  *live = *dead = 0;
  if (!timeseries_fielddata_iterator_init_window(db, offset, size, window, 4096, &it)) return false;
  while (timeseries_fielddata_iterator_next(&it, &r)) {
    uint32_t b = (uint32_t)sizeof(r) + r.record_length +
                 ((r.flags & TSDB_FIELDDATA_FLAG_REVISION) ? (uint32_t)sizeof(uint64_t) : 0);
    if (r.flags & TSDB_FIELDDATA_FLAG_DELETED) *live += b;  // bit cleared = deleted
    else *dead += b;
  }
  bool ok = !it.read_error;
  timeseries_fielddata_iterator_deinit(&it);
  return ok;
}

// Pages without live records first (retiring them allocates nothing), then
// by the bytes a rewrite frees, roughly.
static int compare_garbage(const void *a, const void *b) {
  const page_garbage_t *x = a, *y = b;
  if (!x->live != !y->live) return x->live ? 1 : -1;
  uint32_t gx = x->size - x->live, gy = y->size - y->live;
  return gx > gy ? -1 : gx < gy;
}

bool tsdb_reclaim_deleted_held(timeseries_db_t *db, bool rewrite, uint32_t *reclaimed) {
  if (reclaimed) *reclaimed = 0;
  if (!db || !db->partition) return false;
  page_garbage_t *pages = NULL;
  size_t count = 0, capacity = 0;
  uint8_t *window = malloc(4096);
  bool ok = window != NULL;
  timeseries_page_cache_iterator_t it;
  timeseries_page_header_t hdr;
  uint32_t offset = 0, size = 0;
  if (ok) ok = timeseries_page_cache_iterator_init(db, &it);
  if (!ok) {
    free(window);
    return false;
  }
  while (ok && timeseries_page_cache_iterator_next(&it, &hdr, &offset, &size)) {
    if (hdr.magic_number != TIMESERIES_MAGIC_NUM || hdr.page_type != TIMESERIES_PAGE_TYPE_FIELD_DATA ||
        hdr.page_state != TIMESERIES_PAGE_STATE_ACTIVE)
      continue;
    uint32_t live = 0, dead = 0;
    if (!page_record_bytes(db, offset, size, window, &live, &dead) || !dead) continue;
    // A rewrite frees the page less its live records, in whole sectors.
    if (live && (!rewrite || tsdb_round_up_4k((uint32_t)sizeof(hdr) + live) + 4096 > size)) continue;
    if (count == capacity) {
      size_t cap = capacity ? capacity * 2 : 32;
      page_garbage_t *grown = realloc(pages, cap * sizeof(*grown));
      if (!grown) {
        ok = false;
        break;
      }
      pages = grown;
      capacity = cap;
    }
    pages[count++] = (page_garbage_t){offset, size, live};
  }
  timeseries_page_cache_iterator_deinit(&it);
  free(window);
  if (count) qsort(pages, count, sizeof(*pages), compare_garbage);
  TaskHandle_t previous = exempt_begin(db);
  for (size_t i = 0; ok && i < count; i++) {
    uint32_t new_size = pages[i].live ? tsdb_round_up_4k((uint32_t)sizeof(hdr) + pages[i].live) : 0;
    if (!timeseries_compact_page_list(db, &pages[i].offset, 1)) continue;  // no room: a later run retries
    if (reclaimed && pages[i].size > new_size) *reclaimed += pages[i].size - new_size;
  }
  exempt_end(db, previous);
  if (count) ESP_LOGI(TAG, "Reclaiming deleted records on %zu page(s)", count);
  free(pages);
  return ok;
}
