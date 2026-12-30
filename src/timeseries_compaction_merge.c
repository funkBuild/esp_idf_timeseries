#include "timeseries_epoch.h"
#include "timeseries_compaction_merge.h"
#include "timeseries_data.h"
#include "timeseries_iterator.h"
#include "timeseries_metadata.h"
#include "timeseries_page_stream_writer.h"
#include "timeseries_points_iterator.h"
#include "timeseries_record_order.h"
#include "alp/alp_encoder.h"
#include "alp/alp_int_codec.h"
#include "esp_log.h"
#include <inttypes.h>
#include <stdlib.h>
#include <string.h>

static const char* TAG = "TimeseriesCompactionMerge";

/* Descriptors scale with records; decoded storage is needed only for records
 * whose timestamp ranges overlap the current merge position. Raw records use
 * fixed-size read windows instead of copying their complete columns. */
#define RAW_WINDOW_POINTS 64
#define ISOLATED_WINDOW_POINTS 512
#define OUTPUT_CHUNK_POINTS 1024
#define STRING_CHUNK_BYTES 8192

/* A record, or a span of one whose points are not in time order. */
typedef struct {
  uint8_t series[16];
  uint64_t first, last;  // the points to take from it
  uint32_t offset, sequence;
  uint16_t count, length;
  uint8_t flags;
  bool sort;  // read through the points iterator, which restores the order
  timeseries_field_type_e type;
} merge_record_t;

typedef struct {
  merge_record_t* items;
  size_t used, capacity;
  uint32_t bytes;  // of the source records
} merge_list_t;

typedef struct {
  const merge_record_t* record;
  timeseries_points_iterator_t* decoded;
  uint8_t* raw;
  uint32_t ts_offset, val_offset, val_end;
  size_t read, total, cached, index, width, window_points;
  size_t first_revision;  // of the first point read, in the record's revisions
  bool started;           // timestamp is set
  uint64_t timestamp;
  tsdb_revision_t revisions;
  uint64_t revision;
  timeseries_field_value_t value;
} merge_cursor_t;

static void value_free(timeseries_field_value_t* v) {
  if (v->type == TIMESERIES_FIELD_TYPE_STRING) free(v->data.string_val.str);
  memset(v, 0, sizeof(*v));
}

static void cursor_free(merge_cursor_t* c) {
  if (!c) return;
  value_free(&c->value);
  if (c->decoded) {
    timeseries_points_iterator_deinit(c->decoded);
    free(c->decoded);
  }
  free(c->revisions.values);
  free(c->raw);
  free(c);
}

typedef enum { CURSOR_POINT, CURSOR_END, CURSOR_FAILED } cursor_result_t;

/* Reads the next stored point. A decode failure is an error, never the end. */
static bool cursor_decode(timeseries_db_t* db, merge_cursor_t* c, uint64_t* ts, timeseries_field_value_t* v) {
  v->type = c->record->type;
  if (c->decoded) {
    return timeseries_points_iterator_next_timestamp(c->decoded, ts) &&
           timeseries_points_iterator_next_value(c->decoded, v);
  }
  if (c->index == c->cached) {
    c->cached = c->total - c->read;
    if (c->cached > c->window_points) c->cached = c->window_points;
    c->index = 0;
    if (esp_partition_read(db->partition, c->ts_offset + c->read * 8, c->raw, c->cached * 8) != ESP_OK) return false;
    if (c->width && esp_partition_read(db->partition, c->val_offset + c->read * c->width,
                                       c->raw + c->window_points * 8, c->cached * c->width) != ESP_OK)
      return false;
  }
  memcpy(ts, c->raw + c->index * 8, 8);
  const uint8_t* p = c->raw + c->window_points * 8 + c->index * c->width;
  switch (v->type) {
    case TIMESERIES_FIELD_TYPE_INT:
      memcpy(&v->data.int_val, p, 8);
      break;
    case TIMESERIES_FIELD_TYPE_FLOAT:
      memcpy(&v->data.float_val, p, 8);
      break;
    case TIMESERIES_FIELD_TYPE_BOOL:
      v->data.bool_val = *p != 0;
      break;
    case TIMESERIES_FIELD_TYPE_STRING: {
      uint32_t len;
      if (c->val_offset > c->val_end || c->val_end - c->val_offset < 4 ||
          esp_partition_read(db->partition, c->val_offset, &len, 4) != ESP_OK)
        return false;
      c->val_offset += 4;
      if (len > c->val_end - c->val_offset) return false;
      char* str = malloc((size_t)len + 1);
      if (!str) return false;
      if (len && esp_partition_read(db->partition, c->val_offset, str, len) != ESP_OK) {
        free(str);
        return false;
      }
      str[len] = 0;
      v->data.string_val.str = str;
      v->data.string_val.length = len;
      c->val_offset += len;
      break;
    }
    default:
      return false;
  }
  c->index++;
  return true;
}

/* Moves to the next point. A point outside the record's times, or behind the
 * one before it, can only come from a damaged record (records known to be out
 * of order are read sorted): it is left out, as in queries. Failing instead
 * would keep the whole level from being compacted for good. */
static cursor_result_t cursor_read(timeseries_db_t* db, merge_cursor_t* c) {
  while (c->read < c->total) {
    uint64_t ts;
    timeseries_field_value_t v;
    if (!cursor_decode(db, c, &ts, &v)) return CURSOR_FAILED;
    const size_t index = c->read++;
    if (ts < c->record->first || ts > c->record->last || (c->started && ts < c->timestamp)) {
      ESP_LOGW(TAG, "Leaving out a point with an impossible time (record @0x%08" PRIx32 ")", c->record->offset);
      value_free(&v);
      continue;
    }
    const tsdb_revision_t* revision = c->decoded ? &c->decoded->revisions : &c->revisions;
    bool has_revision = c->decoded ? c->decoded->has_revision : !(c->record->flags & TSDB_FIELDDATA_FLAG_REVISION);
    c->revision = has_revision ? tsdb_revision_at(revision, c->first_revision + index)
                               : tsdb_legacy_revision(c->record->sequence, c->record->offset);
    c->timestamp = ts;
    c->value = v;
    c->started = true;
    return CURSOR_POINT;
  }
  return CURSOR_END;
}

/* Opens the record and reads its first point. *out is NULL if it has none. */
static bool cursor_open(timeseries_db_t* db, const merge_record_t* r, bool isolated, merge_cursor_t** out) {
  *out = NULL;
  merge_cursor_t* c = calloc(1, sizeof(*c));
  if (!c) return false;
  c->record = r;
  c->total = r->count;
  c->window_points = isolated ? ISOLATED_WINDOW_POINTS : RAW_WINDOW_POINTS;
  if (c->window_points > r->count) c->window_points = r->count;
  if (r->sort || (r->flags & TSDB_FIELDDATA_FLAG_COMPRESSED) == 0) {
    c->decoded = calloc(1, sizeof(*c->decoded));
    if (!c->decoded || !timeseries_points_iterator_init_range(db, r->offset, r->length, r->count, r->type, r->flags,
                                                              c->decoded, r->first, r->last))
      goto fail;
    c->first_revision = c->decoded->revision_first + c->decoded->current_idx;
    c->total = c->decoded->ts_count - c->decoded->current_idx;
  } else {
    timeseries_col_data_header_t h;
    if (r->length < sizeof(h) || r->offset > db->partition->size || r->length > db->partition->size - r->offset ||
        esp_partition_read(db->partition, r->offset, &h, sizeof(h)) != ESP_OK)
      goto fail;
    if (h.ts_len != (size_t)r->count * 8 || h.ts_len > r->length - sizeof(h) ||
        h.val_len > r->length - sizeof(h) - h.ts_len)
      goto fail;
    if (!tsdb_revision_read(db, r->offset, r->length, sizeof(h) + h.ts_len + h.val_len,
                             r->count, r->flags, &c->revisions)) goto fail;
    c->width = r->type == TIMESERIES_FIELD_TYPE_STRING ? 0 : r->type == TIMESERIES_FIELD_TYPE_BOOL ? 1 : 8;
    if (c->width && h.val_len < c->width * r->count) goto fail;
    c->ts_offset = r->offset + sizeof(h);
    c->val_offset = c->ts_offset + h.ts_len;
    c->val_end = c->val_offset + h.val_len;
    c->raw = malloc(c->window_points * (8 + c->width));
    if (!c->raw) goto fail;
  }
  switch (cursor_read(db, c)) {
    case CURSOR_POINT:
      *out = c;
      return true;
    case CURSOR_END:
      cursor_free(c);
      return true;
    default: break;
  }
fail:
  cursor_free(c);
  return false;
}

static bool record_less(const merge_record_t* a, const merge_record_t* b) {
  int series = memcmp(a->series, b->series, 16);
  if (series) return series < 0;
  if (a->first != b->first) return a->first < b->first;
  if (a->sequence != b->sequence) return a->sequence < b->sequence;
  return a->offset < b->offset;
}

static void records_sift(merge_record_t* a, size_t root, size_t n) {
  merge_record_t item = a[root];
  while (root < n / 2) {
    size_t child = root * 2 + 1;
    if (child + 1 < n && record_less(&a[child], &a[child + 1])) child++;
    if (!record_less(&item, &a[child])) break;
    a[root] = a[child];
    root = child;
  }
  a[root] = item;
}
static void records_sort(merge_record_t* a, size_t n) {
  for (size_t i = n / 2; i; i--) records_sift(a, i - 1, n);
  for (size_t end = n; end > 1;) {
    --end;
    merge_record_t tmp = a[0];
    a[0] = a[end];
    a[end] = tmp;
    records_sift(a, 0, end);
  }
}

static void heap_push(merge_cursor_t** heap, size_t* n, merge_cursor_t* c) {
  size_t i = (*n)++;
  while (i && heap[(i - 1) / 2]->timestamp > c->timestamp) {
    heap[i] = heap[(i - 1) / 2];
    i = (i - 1) / 2;
  }
  heap[i] = c;
}
static void heap_fix(merge_cursor_t** heap, size_t n) {
  if (!n) return;
  merge_cursor_t* c = heap[0];
  size_t i = 0;
  while (i < n / 2) {
    size_t child = i * 2 + 1;
    if (child + 1 < n && heap[child + 1]->timestamp < heap[child]->timestamp) child++;
    if (c->timestamp <= heap[child]->timestamp) break;
    heap[i] = heap[child];
    i = child;
  }
  heap[i] = c;
}

typedef struct {
  uint64_t* timestamps;
  uint64_t* revisions;
  uint64_t scalar_revision;
  void* values;
  size_t count, capacity, string_bytes;
  timeseries_field_type_e type;
} output_chunk_t;

static void chunk_clear(output_chunk_t* out) {
  if (out->type == TIMESERIES_FIELD_TYPE_STRING) {
    string_array_t* strings = out->values;
    for (size_t i = 0; i < out->count; i++) free(strings[i].str);
  }
  out->count = out->string_bytes = 0;
}

static bool chunk_flush(timeseries_page_stream_writer_t* writer, const uint8_t* series, output_chunk_t* out) {
  if (!out->count) return true;
  bool ok = false;
  writer->point_revisions = out->revisions ? out->revisions : &out->scalar_revision;
  writer->point_revision_count = out->revisions ? out->count : 1;
  if (out->type == TIMESERIES_FIELD_TYPE_INT || out->type == TIMESERIES_FIELD_TYPE_FLOAT) {
    uint8_t *ts_encoded = NULL, *val_encoded = NULL;
    size_t ts_len = alp_encode_int((int64_t*)out->timestamps, out->count, &ts_encoded);
    size_t val_len = 0;
    if (ts_len)
      val_len = out->type == TIMESERIES_FIELD_TYPE_INT ? alp_encode_int(out->values, out->count, &val_encoded)
                                                       : alp_encode(out->values, out->count, &val_encoded);
    if (ts_len && val_len)
      ok = timeseries_page_stream_writer_write_alp_series(writer, series, ts_encoded, ts_len, val_encoded, val_len,
                                                          (uint16_t)out->count, out->timestamps[0],
                                                          out->timestamps[out->count - 1]);
    free(ts_encoded);
    free(val_encoded);
  } else {
    if (!timeseries_page_stream_writer_begin_series(writer, series, out->type)) goto done;
    for (size_t i = 0; i < out->count; i++)
      if (!timeseries_page_stream_writer_write_timestamp(writer, out->timestamps[i])) goto done;
    if (!timeseries_page_stream_writer_finalize_timestamp(writer)) goto done;
    for (size_t i = 0; i < out->count; i++) {
      timeseries_field_value_t v = {.type = out->type};
      if (out->type == TIMESERIES_FIELD_TYPE_BOOL)
        v.data.bool_val = ((bool*)out->values)[i];
      else {
        string_array_t* str = &((string_array_t*)out->values)[i];
        v.data.string_val.str = str->str;
        v.data.string_val.length = str->length;
      }
      if (!timeseries_page_stream_writer_write_value(writer, &v)) goto done;
    }
    ok = timeseries_page_stream_writer_end_series(writer);
  }
done:
  writer->point_revisions = NULL;
  writer->point_revision_count = 0;
  chunk_clear(out);
  return ok;
}

/* Transfers ownership, including when a flush fails. */
static bool chunk_put(timeseries_page_stream_writer_t* writer, const uint8_t* series, output_chunk_t* out, uint64_t ts,
                      timeseries_field_value_t* v, uint64_t revision) {
  if (out->count == out->capacity || (out->type == TIMESERIES_FIELD_TYPE_STRING && out->count &&
                                      v->data.string_val.length > STRING_CHUNK_BYTES - out->string_bytes)) {
    if (!chunk_flush(writer, series, out)) {
      value_free(v);
      return false;
    }
  }
  if (!out->count) out->scalar_revision = revision;
  if (!out->revisions && revision != out->scalar_revision) {
    out->revisions = malloc(out->capacity * sizeof(*out->revisions));
    if (!out->revisions) { value_free(v); return false; }
    for (size_t i = 0; i < out->count; i++) out->revisions[i] = out->scalar_revision;
  }
  out->timestamps[out->count] = ts;
  if (out->revisions) out->revisions[out->count] = revision;
  switch (out->type) {
    case TIMESERIES_FIELD_TYPE_INT:
      ((int64_t*)out->values)[out->count] = v->data.int_val;
      break;
    case TIMESERIES_FIELD_TYPE_FLOAT:
      ((double*)out->values)[out->count] = v->data.float_val;
      break;
    case TIMESERIES_FIELD_TYPE_BOOL:
      ((bool*)out->values)[out->count] = v->data.bool_val;
      break;
    case TIMESERIES_FIELD_TYPE_STRING: {
      string_array_t* str = &((string_array_t*)out->values)[out->count];
      str->str = v->data.string_val.str;
      str->length = v->data.string_val.length;
      out->string_bytes += str->length;
      v->data.string_val.str = NULL;
      break;
    }
    default:
      return false;
  }
  out->count++;
  if (out->string_bytes >= STRING_CHUNK_BYTES) return chunk_flush(writer, series, out);
  return true;
}

// Whether a compaction breaks off, because an insert needs a page it reads.
static bool gives_way(timeseries_db_t* db) {
  if (!atomic_load(&db->space_waiters)) return false;
  db->gave_way = true;
  return true;
}

// Points before min_ts are left out of the output (expiration trims records
// that straddle its horizon); compaction passes 0.
static bool merge_series(timeseries_db_t* db, timeseries_page_stream_writer_t* writer, merge_record_t* records,
                         size_t n, uint64_t min_ts) {
  output_chunk_t out = {.capacity = TSDB_ALP_CHUNK_MAX_POINTS, .type = records[0].type};
  if (out.capacity > OUTPUT_CHUNK_POINTS) out.capacity = OUTPUT_CHUNK_POINTS;
  if (out.type == TIMESERIES_FIELD_TYPE_STRING && out.capacity > 128) out.capacity = 128;
  size_t width = out.type == TIMESERIES_FIELD_TYPE_STRING ? sizeof(string_array_t)
                 : out.type == TIMESERIES_FIELD_TYPE_BOOL ? sizeof(bool)
                                                          : 8;
  out.timestamps = malloc(out.capacity * 8);
  out.values = malloc(out.capacity * width);
  merge_cursor_t** heap = calloc(n, sizeof(*heap));
  bool ok = false, pending = false;
  size_t heap_count = 0, next = 0;
  uint64_t timestamp = 0;
  uint64_t revision = 0;
  timeseries_field_value_t value = {0};
  if (!out.timestamps || !out.values || !heap) goto done;
  while (next < n || heap_count) {
    if (gives_way(db)) goto done;
    // Equal starts may be consumed immediately: the pending output point
    // resolves ties, avoiding one live cursor per one-point duplicate record.
    while (next < n && (!heap_count || records[next].first < heap[0]->timestamp)) {
      if (records[next].type != out.type) goto done;
      // A disjoint record is the only live cursor. Use larger reads there
      // without multiplying that buffer by the overlapping-record count.
      bool isolated = heap_count == 0 && (next + 1 == n || records[next + 1].first > records[next].last);
      merge_cursor_t* c;
      if (!cursor_open(db, &records[next++], isolated, &c)) goto done;
      if (c) heap_push(heap, &heap_count, c);
    }
    if (!heap_count) break;  // the last records had no points
    merge_cursor_t* c = heap[0];
    uint64_t ts = c->timestamp;
    timeseries_field_value_t v = c->value;
    memset(&c->value, 0, sizeof(c->value));
    if (ts < min_ts) {
      value_free(&v);  // before the expiration horizon: not kept
    } else {
      if (pending && ts != timestamp) {
        if (!chunk_put(writer, records[0].series, &out, timestamp, &value, revision)) {
          value_free(&v);
          goto done;
        }
        pending = false;
      }
      if (!pending || c->revision >= revision) {
        value_free(&value);
        value = v;
        timestamp = ts;
        revision = c->revision;
        pending = true;
      } else {
        value_free(&v);
      }
    }
    switch (cursor_read(db, c)) {
      case CURSOR_POINT: break;
      case CURSOR_END:
        cursor_free(c);
        heap[0] = heap[--heap_count];
        break;
      default: goto done;
    }
    heap_fix(heap, heap_count);
  }
  if (pending && !chunk_put(writer, records[0].series, &out, timestamp, &value, revision)) goto done;
  ok = chunk_flush(writer, records[0].series, &out);
done:
  value_free(&value);
  for (size_t i = 0; i < heap_count; i++) cursor_free(heap[i]);
  chunk_clear(&out);
  free(out.timestamps);
  free(out.revisions);
  free(out.values);
  free(heap);
  return ok;
}

/* Adds a record of a series of known type to the list: as it is if its header
 * can be relied on, else by the spans its timestamps show. False on an
 * allocation failure, or if the record cannot be read. */
static bool merge_list_add(timeseries_db_t* db, merge_list_t* list, const timeseries_field_data_header_t* h,
                           uint32_t offset, uint32_t sequence, timeseries_field_type_e type) {
  if (!h->record_count) return true;
  tsdb_record_span_t header_span = {h->start_time, h->end_time, h->record_count}, *spans = &header_span;
  size_t count = 1;
  bool sort = false;
  if (!tsdb_record_times_reliable(db, h)) {
    tsdb_record_order_t order = tsdb_record_spans(db, offset, h, &spans, &count);
    if (order != TSDB_RECORD_ORDERED && order != TSDB_RECORD_UNORDERED) return false;
    sort = order == TSDB_RECORD_UNORDERED;
  }
  bool ok = h->record_length <= UINT32_MAX - list->bytes;
  if (ok && count > list->capacity - list->used) {
    size_t cap = list->capacity ? list->capacity * 2 : 16;
    while (cap < list->used + count) cap *= 2;
    merge_record_t* grown = cap <= SIZE_MAX / sizeof(*grown) ? realloc(list->items, cap * sizeof(*grown)) : NULL;
    if (grown) {
      list->items = grown;
      list->capacity = cap;
    }
    ok = grown != NULL;
  }
  for (size_t i = 0; ok && i < count; i++) {
    merge_record_t* r = &list->items[list->used++];
    *r = (merge_record_t){.first = spans[i].first, .last = spans[i].last, .offset = offset, .sequence = sequence,
                          .count = h->record_count, .length = h->record_length, .flags = h->flags, .sort = sort,
                          .type = type};
    memcpy(r->series, h->series_id, sizeof(r->series));
  }
  if (ok) list->bytes += h->record_length;
  if (spans != &header_span) free(spans);
  return ok;
}

/* Merges the records of the list, series by series, into pages of to_level. */
static bool merge_list_write(timeseries_db_t* db, merge_list_t* list, uint8_t to_level, tsdb_page_place_t place,
                             uint64_t min_ts, tsdb_page_cache_snapshot_t* batch) {
  if (!list->used) return true;
  merge_record_t* records = list->items;
  records_sort(records, list->used);
  timeseries_page_stream_writer_t writer = {.batch_snapshot = batch, .place = place};
  if (!timeseries_page_stream_writer_init(db, &writer, to_level, list->bytes)) return false;
  bool ok = true;
  for (size_t first = 0; first < list->used && ok;) {
    size_t end = first + 1;
    while (end < list->used && memcmp(records[first].series, records[end].series, 16) == 0) end++;
    ok = merge_series(db, &writer, records + first, end - first, min_ts);
    first = end;
  }
  if (ok) ok = timeseries_page_stream_writer_finalize(&writer);
  if (!ok) timeseries_page_stream_writer_abort(&writer);
  return ok;
}

bool tsdb_compact_stream_records(timeseries_db_t* db, const tsdb_level_page_t* pages, size_t page_count,
                                 uint8_t to_level, uint64_t min_ts, tsdb_page_cache_snapshot_t* batch) {
  merge_list_t list = {0};
  uint8_t* scan_buffer = malloc(4096);
  if (!scan_buffer) return false;
  bool ok = true;
  // A page rewritten within its level keeps its place there (timeseries_clearing.c).
  tsdb_page_place_t place = {.sequence = 0, .in_order = true};
  db->gave_way = false;
  for (size_t p = 0; p < page_count && ok; p++) {
    if (gives_way(db)) {
      ok = false;
      break;
    }
    timeseries_page_header_t header;
    timeseries_fielddata_iterator_t it;
    if (esp_partition_read(db->partition, pages[p].offset, &header, sizeof(header)) != ESP_OK ||
        !timeseries_fielddata_iterator_init_window(db, pages[p].offset, pages[p].size, scan_buffer, 4096, &it)) {
      ok = false;
      break;
    }
    header.sequence_num = tsdb_page_number(&header);
    if (header.field_data_level == to_level) place.sequence = header.sequence_num;
    if (header.order_mark != TSDB_PAGE_IN_ORDER) place.in_order = false;
    timeseries_field_data_header_t h;
    while (ok && timeseries_fielddata_iterator_next(&it, &h)) {
      if (!(h.flags & TSDB_FIELDDATA_FLAG_DELETED)) continue;
      timeseries_field_type_e type;
      tsdb_series_type_status_t type_status = tsdb_lookup_series_type_status(db, h.series_id, &type);
      if (type_status == TSDB_SERIES_TYPE_ABSENT) {
        // No metadata describes this series any more (it was deleted while a
        // record of it was in flight, before deletes were ordered against
        // inserts and compaction). No query can reach it and it cannot be
        // decoded; leave it out of the output instead of failing the level.
        ESP_LOGW(TAG, "Dropping a record of a series with no metadata from page @0x%08" PRIx32, pages[p].offset);
        continue;
      }
      ok = type_status == TSDB_SERIES_TYPE_FOUND &&
           merge_list_add(db, &list, &h, pages[p].offset + it.current_record_offset + sizeof(h), header.sequence_num,
                          type);
    }
    ok = ok && !it.read_error;
    timeseries_fielddata_iterator_deinit(&it);
  }
  free(scan_buffer);
  // From here on it reads only the pages it has claimed. Others that are dropped
  // meanwhile can be used again at once.
  tsdb_epoch_idle(db, true);
  if (ok) ok = merge_list_write(db, &list, to_level, place, min_ts, batch);
  tsdb_epoch_idle(db, false);
  free(list.items);
  return ok;
}
