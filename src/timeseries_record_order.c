#include "timeseries_record_order.h"

#include "alp/alp_int_codec.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "gorilla/gorilla_stream_decoder.h"
#include "timeseries_compaction.h"
#include "timeseries_data.h"
#include "timeseries_epoch.h"
#include "timeseries_iterator.h"
#include "timeseries_page_cache.h"
#include "timeseries_revision.h"

#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

#include <inttypes.h>
#include <stdlib.h>
#include <string.h>

static const char *TAG = "TSDB_ORDER";

/* The timestamps of a record in stored order. The value column is not read. */
static tsdb_record_order_t read_times(timeseries_db_t *db, uint32_t data_offset,
                                      const timeseries_field_data_header_t *h, uint64_t **out) {
  const uint32_t part = db->partition->size;
  const size_t count = h->record_count;
  timeseries_col_data_header_t col;
  *out = NULL;
  if (data_offset > part || h->record_length > part - data_offset || h->record_length < sizeof(col) || !count)
    return TSDB_RECORD_UNREADABLE;
  if (esp_partition_read(db->partition, data_offset, &col, sizeof(col)) != ESP_OK) return TSDB_RECORD_FAILED;
  if (!col.ts_len || col.ts_len > h->record_length - sizeof(col)) return TSDB_RECORD_UNREADABLE;
  const uint32_t ts_offset = data_offset + sizeof(col);
  const bool raw = (h->flags & TSDB_FIELDDATA_FLAG_COMPRESSED) != 0;
  if (raw && col.ts_len != count * sizeof(uint64_t)) return TSDB_RECORD_UNREADABLE;

  uint64_t *times = malloc(count * sizeof(*times));
  if (!times) return TSDB_RECORD_FAILED;
  if (raw) {
    if (esp_partition_read(db->partition, ts_offset, times, col.ts_len) != ESP_OK) {
      free(times);
      return TSDB_RECORD_FAILED;
    }
    *out = times;
    return TSDB_RECORD_ORDERED;
  }
  uint8_t *packed = malloc(col.ts_len);
  if (!packed || esp_partition_read(db->partition, ts_offset, packed, col.ts_len) != ESP_OK) {
    free(packed);
    free(times);
    return TSDB_RECORD_FAILED;
  }
  bool decoded, out_of_memory;
  if (!(h->flags & TSDB_FIELDDATA_FLAG_ENCODING_ALP)) {
    decoded = alp_decode_int_checked(packed, col.ts_len, (int64_t *)times, count, &out_of_memory);
  } else {
    gorilla_decoder_stream_t stream;
    memset(&stream, 0, sizeof(stream));
    decoded = gorilla_decoder_init_direct(&stream, GORILLA_STREAM_INT, packed, col.ts_len);
    out_of_memory = !decoded;  // it only allocates
    for (size_t i = 0; decoded && i < count; i++) decoded = gorilla_decoder_get_timestamp(&stream, &times[i]);
    gorilla_decoder_deinit(&stream);
  }
  free(packed);
  if (!decoded) {
    free(times);
    return out_of_memory ? TSDB_RECORD_FAILED : TSDB_RECORD_UNREADABLE;
  }
  *out = times;
  return TSDB_RECORD_ORDERED;
}

/* Heap sort: bounded stack, no allocation. */
static void sift_down(uint64_t *a, size_t root, size_t n) {
  uint64_t item = a[root];
  while (root < n / 2) {
    size_t child = root * 2 + 1;
    if (child + 1 < n && a[child] < a[child + 1]) child++;
    if (item >= a[child]) break;
    a[root] = a[child];
    root = child;
  }
  a[root] = item;
}
static void sort_times(uint64_t *a, size_t n) {
  for (size_t i = n / 2; i; i--) sift_down(a, i - 1, n);
  for (size_t end = n; end > 1;) {
    --end;
    uint64_t t = a[0];
    a[0] = a[end];
    a[end] = t;
    sift_down(a, 0, end);
  }
}

tsdb_record_order_t tsdb_record_spans(timeseries_db_t *db, uint32_t data_offset,
                                      const timeseries_field_data_header_t *h, tsdb_record_span_t **spans,
                                      size_t *count) {
  *spans = NULL;
  *count = 0;
  uint64_t *times = NULL;
  tsdb_record_order_t result = read_times(db, data_offset, h, &times);
  if (result != TSDB_RECORD_ORDERED) return result;
  const size_t n = h->record_count;
  bool ascending = true;
  for (size_t i = 1; ascending && i < n; i++) ascending = times[i] > times[i - 1];
  if (!ascending) sort_times(times, n);
  if (!ascending || times[0] != h->start_time || times[n - 1] != h->end_time) result = TSDB_RECORD_UNORDERED;

  // Full spans, one more for the wide gap, one for the rest.
  tsdb_record_span_t *list = malloc((ascending ? 1 : n / TSDB_RECORD_SPAN_POINTS + 2) * sizeof(*list));
  if (!list) {
    free(times);
    return TSDB_RECORD_FAILED;
  }
  size_t used = 0;
  if (ascending) {
    list[used++] = (tsdb_record_span_t){times[0], times[n - 1], (uint16_t)n};
  } else {
    const uint64_t wide = (times[n - 1] - times[0]) / 2;
    tsdb_record_span_t span = {times[0], times[0], 1};
    for (size_t i = 1; i < n; i++) {
      if (times[i] == span.last) continue;
      // A span never ends at time 0: as the end of a range, 0 means no end.
      if (span.last != 0 && (span.points >= TSDB_RECORD_SPAN_POINTS || times[i] - span.last > wide)) {
        list[used++] = span;
        span = (tsdb_record_span_t){times[i], times[i], 1};
      } else {
        span.last = times[i];
        span.points++;
      }
    }
    list[used++] = span;
  }
  free(times);
  *spans = list;
  *count = used;
  return result;
}

tsdb_record_order_t tsdb_record_oldest_newest(timeseries_db_t *db, uint32_t data_offset,
                                              const timeseries_field_data_header_t *h, uint64_t *oldest,
                                              uint64_t *newest) {
  *oldest = h->start_time;
  *newest = h->end_time;
  if (tsdb_record_times_reliable(db, h)) return TSDB_RECORD_ORDERED;
  tsdb_record_span_t *spans = NULL;
  size_t count = 0;
  const tsdb_record_order_t order = tsdb_record_spans(db, data_offset, h, &spans, &count);
  if (order == TSDB_RECORD_ORDERED || order == TSDB_RECORD_UNORDERED) {
    *oldest = spans[0].first;
    *newest = spans[count - 1].last;
  }
  free(spans);
  return order;
}

void tsdb_point_versions_free(tsdb_point_versions_t *versions) {
  free(versions->times);
  free(versions->revisions);
  memset(versions, 0, sizeof(*versions));
}

tsdb_record_order_t tsdb_point_versions_read(timeseries_db_t *db, uint32_t sequence, uint32_t data_offset,
                                             const timeseries_field_data_header_t *h,
                                             tsdb_point_versions_t *versions) {
  memset(versions, 0, sizeof(*versions));
  tsdb_record_order_t result = read_times(db, data_offset, h, &versions->times);
  if (result != TSDB_RECORD_ORDERED) return result;
  versions->count = h->record_count;
  tsdb_revision_t revision = {.value = tsdb_legacy_revision(sequence, data_offset)};
  if (!(h->flags & TSDB_FIELDDATA_FLAG_REVISION)) {  // bit cleared: it stores them
    timeseries_col_data_header_t col;
    if (esp_partition_read(db->partition, data_offset, &col, sizeof(col)) != ESP_OK) result = TSDB_RECORD_FAILED;
    else if ((uint64_t)sizeof(col) + col.ts_len + col.val_len > h->record_length) result = TSDB_RECORD_UNREADABLE;
    else if (!tsdb_revision_read(db, data_offset, h->record_length, sizeof(col) + col.ts_len + col.val_len,
                                 h->record_count, h->flags, &revision))
      result = TSDB_RECORD_FAILED;
    if (result != TSDB_RECORD_ORDERED) {
      tsdb_point_versions_free(versions);
      return result;
    }
  }
  versions->revisions = revision.values;
  versions->lowest = versions->highest = tsdb_revision_at(&revision, 0);
  bool ascending = true;
  for (size_t i = 1; i < versions->count; i++) {
    const uint64_t r = tsdb_revision_at(&revision, i);
    if (r < versions->lowest) versions->lowest = r;
    if (r > versions->highest) versions->highest = r;
    if (versions->times[i] < versions->times[i - 1]) ascending = false;
  }
  if (!ascending) {
    // Points with revisions of their own are in order. If they are not, only
    // the bounds of the revisions still hold.
    free(versions->revisions);
    versions->revisions = NULL;
    sort_times(versions->times, versions->count);
  }
  return TSDB_RECORD_ORDERED;
}

bool tsdb_point_versions_would_show(const tsdb_point_versions_t *other, const tsdb_point_versions_t *gone) {
  for (size_t i = 0, k = 0; i < other->count && k < gone->count;) {
    if (other->times[i] < gone->times[k]) {
      i++;
    } else if (other->times[i] > gone->times[k]) {
      k++;
    } else {
      const uint64_t mine = other->revisions ? other->revisions[i] : other->lowest;
      const uint64_t its = gone->revisions ? gone->revisions[k] : gone->highest;
      if (mine <= its) return true;
      i++;
    }
  }
  return false;
}

/* ---- putting the stored records in order ---------------------------------- */

#define ORDER_WINDOW_BYTES 4096
#define ORDER_YIELD_RECORDS 16

typedef struct {
  uint32_t sequence, offset, size;
  uint8_t level;
} order_page_t;

/* The oldest field-data page after *page (by sequence and offset), up to the
 * sequence `newest`. */
static bool next_page(timeseries_db_t *db, uint32_t newest, order_page_t *page, bool *failed) {
  timeseries_page_cache_iterator_t it;
  if (!timeseries_page_cache_iterator_init(db, &it)) {
    *failed = true;
    return false;
  }
  bool found = false;
  order_page_t best = {0};
  timeseries_page_header_t h;
  uint32_t offset, size;
  while (timeseries_page_cache_iterator_next(&it, &h, &offset, &size)) {
    if (h.page_type != TIMESERIES_PAGE_TYPE_FIELD_DATA || h.page_state != TIMESERIES_PAGE_STATE_ACTIVE) continue;
    const uint32_t seq = h.sequence_num;
    if (seq > newest || seq < page->sequence || (seq == page->sequence && offset <= page->offset)) continue;
    if (found && (seq > best.sequence || (seq == best.sequence && offset > best.offset))) continue;
    best = (order_page_t){seq, offset, size, h.field_data_level};
    found = true;
  }
  timeseries_page_cache_iterator_deinit(&it);
  if (found) *page = best;
  return found;
}

/* Whether a record of the page is out of order: TSDB_RECORD_ORDERED,
 * _UNORDERED or _FAILED. An unreadable one is damaged; sorting cannot help. */
static tsdb_record_order_t page_order(timeseries_db_t *db, const order_page_t *page, uint8_t *window,
                                      size_t *checked) {
  timeseries_fielddata_iterator_t it;
  if (!timeseries_fielddata_iterator_init_window(db, page->offset, page->size, window, ORDER_WINDOW_BYTES, &it))
    return TSDB_RECORD_FAILED;
  tsdb_record_order_t result = TSDB_RECORD_ORDERED;
  timeseries_field_data_header_t h;
  while (result == TSDB_RECORD_ORDERED && timeseries_fielddata_iterator_next(&it, &h)) {
    if (!(h.flags & TSDB_FIELDDATA_FLAG_DELETED) || !h.record_count || tsdb_record_header_reliable(&h)) continue;
    if (++*checked % ORDER_YIELD_RECORDS == 0) vTaskDelay(1);  // reading alone never waits
    tsdb_record_span_t *spans = NULL;
    size_t count = 0;
    result = tsdb_record_spans(db, page->offset + it.current_record_offset + sizeof(h), &h, &spans, &count);
    free(spans);
    if (result == TSDB_RECORD_UNREADABLE) result = TSDB_RECORD_ORDERED;
  }
  if (it.read_error) result = TSDB_RECORD_FAILED;
  timeseries_fielddata_iterator_deinit(&it);
  return result;
}

bool tsdb_time_order_run_due(timeseries_db_t *db) {
  return !atomic_load(&db->time_order_known) && !atomic_load(&db->time_order_tried) &&
         esp_timer_get_time() - db->opened_at_us >= TSDB_TIME_ORDER_DELAY_US;
}

void tsdb_restore_time_order_held(timeseries_db_t *db) {
  if (atomic_load(&db->time_order_known) || atomic_load(&db->time_order_failures) >= TSDB_TIME_ORDER_MAX_FAILURES)
    return;
  atomic_store(&db->time_order_tried, true);
  uint8_t *window = malloc(ORDER_WINDOW_BYTES);
  // What is written from now on is in order.
  const uint32_t newest = atomic_load(&db->sequence_num);
  order_page_t page = {0};
  size_t checked = 0, sorted = 0, left = 0, failed = window ? 0 : 1;
  bool stopped = !window, merge_l0 = true;
  while (!stopped && failed < TSDB_TIME_ORDER_MAX_FAILURES) {
    tsdb_epoch_quiesce(db);  // no page offset is held here: the last source can be reused
    // This can take minutes, and what is done stays done: let a delete or an
    // insert without space go first.
    if (atomic_load(&db->maintenance_waiters) || !atomic_load(&db->initialized)) {
      stopped = true;
      break;
    }
    // Inserts go on meanwhile. Merge what they add as usual, or a long run would
    // let them use up the room kept for them.
    if (merge_l0 && atomic_load(&db->l0_page_count) >= MIN_PAGES_FOR_COMPACTION)
      merge_l0 = timeseries_compact_level0_pages(db);
    bool unlisted = false;
    if (!next_page(db, newest, &page, &unlisted)) {
      failed += unlisted;
      break;
    }
    tsdb_record_order_t order = page_order(db, &page, window, &checked);
    if (order == TSDB_RECORD_FAILED) failed++;
    if (order != TSDB_RECORD_UNORDERED) continue;
    bool no_room = false;
    if (tsdb_sort_page_held(db, page.offset, page.size, page.level, &no_room)) {
      sorted++;
    } else if (no_room) {
      left++;
    } else if (db->gave_way) {
      stopped = true;
    } else {
      failed++;
    }
  }
  free(window);
  if (!failed && !left && !stopped) atomic_store(&db->time_order_known, true);
  // A page that fails costs the part of the new one that was written, and a
  // damaged one fails every time: three in all, then no more until a restart.
  atomic_fetch_add(&db->time_order_failures, (uint8_t)failed);
  if (sorted || left || failed)
    ESP_LOGW(TAG, "%u stored records checked, %u pages put in time order%s", (unsigned)checked, (unsigned)sorted,
             failed ? "; others failed" : left ? "; no room for others" : "");
}
