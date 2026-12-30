/**
 * @file timeseries_record_order_test.c
 * @brief Stored records whose points are not in time order.
 *
 * Firmware before the write revision joined records in its compaction without
 * comparing them, and stored an insert's points in the order given
 * (timeseries_record_order.h). These tests write such records in every format
 * that occurs, with and without the revision that a later page rewrite adds,
 * and check queries against a model of what was stored: every point once, in
 * time order, the last written of those at the same time.
 */
#include "sdkconfig.h"
#include "alp/alp_encoder.h"
#include "alp/alp_int_codec.h"
#include "esp_partition.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "timeseries.h"
#include "timeseries_compaction.h"
#include "timeseries_data.h"
#include "timeseries_expiration.h"
#include "timeseries_id_list.h"
#include "timeseries_internal.h"
#include "gorilla/gorilla_stream_encoder.h"
#include "timeseries_iterator.h"
#include "timeseries_metadata.h"
#include "timeseries_points_iterator.h"
#include "timeseries_record_order.h"
#include "timeseries_page_cache.h"
#include "unity.h"

#include <inttypes.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern timeseries_db_t *timeseries_get_db_handle(void);
#if CONFIG_IDF_TARGET_LINUX
void tsdb_audit_heap_watch(bool on, size_t limit);
void tsdb_audit_fail_reads_at(size_t offset);
void tsdb_audit_fail_calloc(size_t count, size_t size);
bool tsdb_audit_calloc_failed(void);
void tsdb_audit_allocation_probe(size_t fail_nth, bool measure);
bool tsdb_audit_allocation_hit(void);
void tsdb_audit_fail_read_at(size_t offset, bool armed);
size_t tsdb_audit_heap_peak(void);
#endif

/* ---- the model: what a series holds ------------------------------------------- */
#define SERIES 3
#define SLOTS 600      /* possible times, see slot_time() */
#define EARLY_SLOTS 40 /* of these, before the clock was set: 0, 1, 2 ... s */
#define T0 1700000000000ULL
static const char *const TAGS[SERIES] = {"a", "b", "c"};
typedef struct {
  bool present;
  int32_t value; /* last written */
} point_t;
static point_t (*s_model)[SLOTS];
static timeseries_field_type_e s_type;
static int32_t s_next_value;
static uint32_t s_rng;
static uint32_t rnd(uint32_t n) {
  s_rng = s_rng * 1103515245u + 12345u;
  return (s_rng >> 16) % n;
}
static uint64_t slot_time(size_t slot) { return slot < EARLY_SLOTS ? slot * 1000ULL : T0 + slot * 1000ULL; }

static void make_value(int32_t value, timeseries_field_value_t *v, char text[16]) {
  v->type = s_type;
  switch (s_type) {
    case TIMESERIES_FIELD_TYPE_FLOAT: v->data.float_val = value * 0.25; break;
    case TIMESERIES_FIELD_TYPE_INT: v->data.int_val = value; break;
    case TIMESERIES_FIELD_TYPE_BOOL: v->data.bool_val = value & 1; break;
    case TIMESERIES_FIELD_TYPE_STRING:
      snprintf(text, 16, "s%" PRId32, value);
      v->data.string_val.str = text;
      v->data.string_val.length = strlen(text);
      break;
  }
}
static bool same_value(int32_t value, const timeseries_field_value_t *got) {
  timeseries_field_value_t want;
  char text[16];
  make_value(value, &want, text);
  if (got->type != s_type) return false;
  switch (s_type) {
    case TIMESERIES_FIELD_TYPE_FLOAT: return got->data.float_val == want.data.float_val;
    case TIMESERIES_FIELD_TYPE_INT: return got->data.int_val == want.data.int_val;
    case TIMESERIES_FIELD_TYPE_BOOL: return got->data.bool_val == want.data.bool_val;
    default: return got->data.string_val.str && got->data.string_val.length == want.data.string_val.length &&
                    !memcmp(got->data.string_val.str, text, want.data.string_val.length);
  }
}

static bool insert_slots(size_t series, const uint16_t *slots, size_t count) {
  static uint64_t ts[1024];
  static timeseries_field_value_t v[1024];
  static char text[1024][16];
  for (size_t i = 0; i < count; i++) {
    ts[i] = slot_time(slots[i]);
    make_value(s_next_value, &v[i], text[i]);
    s_model[series][slots[i]] = (point_t){true, s_next_value++};
  }
  const char *key = "tag", *field = "v";
  timeseries_insert_data_t in = {.measurement_name = "order", .tag_keys = &key, .tag_values = (const char **)&TAGS[series],
                                 .num_tags = 1, .field_names = &field, .field_values = v, .num_fields = 1,
                                 .timestamps_ms = ts, .num_points = count};
  return timeseries_insert(&in);
}

/* ---- records as earlier firmware left them ---------------------------------------- */
typedef enum { RAW, ALP, FORMATS, GORILLA /* numbers only */ } format_t;

/* The page under construction. */
static struct {
  uint8_t bytes[32768];
  size_t used;
  uint32_t offset, sequence;
} s_page;

static void page_begin(uint8_t level) {
  timeseries_db_t *db = timeseries_get_db_handle();
  uint32_t size = 0;
  TEST_ASSERT_TRUE(tsdb_reserve_blank_region(db, sizeof(s_page.bytes), NULL, &s_page.offset, &size));
  s_page.sequence = atomic_fetch_add(&db->sequence_num, 1) + 1;
  memset(s_page.bytes, 0xFF, sizeof(s_page.bytes));
  timeseries_page_header_t h;
  memset(&h, 0xFF, sizeof(h));
  h.magic_number = TIMESERIES_MAGIC_NUM;
  h.page_type = TIMESERIES_PAGE_TYPE_FIELD_DATA;
  h.page_state = TIMESERIES_PAGE_STATE_ACTIVE;
  h.sequence_num = s_page.sequence;
  h.field_data_level = level;
  h.page_size = size;
  memcpy(s_page.bytes, &h, sizeof(h));
  s_page.used = sizeof(h);
}
static void page_end(void) {
  timeseries_db_t *db = timeseries_get_db_handle();
  timeseries_page_header_t h;
  memcpy(&h, s_page.bytes, sizeof(h));
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_write(db->partition, s_page.offset, s_page.bytes, sizeof(s_page.bytes)));
  TEST_ASSERT_TRUE(tsdb_finalize_reserved_region(db, s_page.offset, &h, NULL));
}

typedef enum {
  NO_REVISION,
  ONE_REVISION,         /* what a page rewrite adds */
  REVISION_PER_POINT,   /* what only a merge writes, which compares the points */
} revision_t;

/* So many values are missing at the end of a Gorilla record. */
static size_t s_values_missing;

typedef struct {
  uint8_t bytes[256];
  size_t used;
} encoded_t;
static bool keep_encoded(void *ctx, const uint8_t *data, size_t length) {
  encoded_t *e = ctx;
  if (length > sizeof(e->bytes) - e->used) return false;
  memcpy(e->bytes + e->used, data, length);
  e->used += length;
  return true;
}
static uint8_t *encode_gorilla(const uint64_t *numbers, size_t count, size_t *length) {
  encoded_t e = {.used = 0};
  gorilla_stream_t stream;
  TEST_ASSERT_TRUE(gorilla_stream_init(&stream, GORILLA_STREAM_INT, NULL, 0, keep_encoded, &e));
  for (size_t i = 0; i < count; i++) TEST_ASSERT_TRUE(gorilla_stream_add_timestamp(&stream, numbers[i]));
  TEST_ASSERT_TRUE(gorilla_stream_finish(&stream));
  gorilla_stream_deinit(&stream);
  uint8_t *copy = malloc(e.used);
  TEST_ASSERT_NOT_NULL(copy);
  memcpy(copy, e.bytes, e.used);
  *length = e.used;
  return copy;
}

/* One record with the points in the order given, its header naming the first
 * and the last. Newer than every record before it. False if the page is full. */
static bool page_add(const unsigned char id[16], format_t format, revision_t with, const uint64_t *ts,
                     const int32_t *values, size_t count) {
  uint8_t *ts_col = NULL, *val_col = NULL;
  size_t ts_len = 0, val_len = 0;
  if (format == RAW) {
    ts_len = count * 8;
    ts_col = malloc(ts_len);
    val_col = malloc(count * 24);
    TEST_ASSERT_TRUE(ts_col && val_col);
    memcpy(ts_col, ts, ts_len);
    for (size_t i = 0; i < count; i++) {
      timeseries_field_value_t v;
      char text[16];
      make_value(values[i], &v, text);
      if (s_type == TIMESERIES_FIELD_TYPE_STRING) {
        uint32_t len = (uint32_t)v.data.string_val.length;
        memcpy(val_col + val_len, &len, 4);
        memcpy(val_col + val_len + 4, text, len);
        val_len += 4 + len;
      } else if (s_type == TIMESERIES_FIELD_TYPE_BOOL) {
        val_col[val_len++] = v.data.bool_val;
      } else {
        memcpy(val_col + val_len, &v.data, 8);
        val_len += 8;
      }
    }
  } else if (format == GORILLA) {
    uint64_t numbers[16];
    TEST_ASSERT_LESS_OR_EQUAL(16, count);
    for (size_t i = 0; i < count; i++) numbers[i] = (uint64_t)values[i];
    ts_col = encode_gorilla(ts, count, &ts_len);
    val_col = encode_gorilla(numbers, count - s_values_missing, &val_len);
  } else {
    ts_len = alp_encode_int((const int64_t *)ts, count, &ts_col);
    int64_t *plain = malloc(count * 8);
    TEST_ASSERT_NOT_NULL(plain);
    for (size_t i = 0; i < count; i++) {
      timeseries_field_value_t v;
      make_value(values[i], &v, NULL);
      memcpy(&plain[i], &v.data, 8);
    }
    val_len = s_type == TIMESERIES_FIELD_TYPE_FLOAT ? alp_encode((const double *)plain, count, &val_col)
                                                    : alp_encode_int(plain, count, &val_col);
    free(plain);
    TEST_ASSERT_TRUE(ts_len && val_len);
  }
  timeseries_field_data_header_t h;
  memset(&h, 0xFF, sizeof(h));
  if (format == ALP) h.flags &= ~(TSDB_FIELDDATA_FLAG_COMPRESSED | TSDB_FIELDDATA_FLAG_ENCODING_ALP);
  if (format == GORILLA) h.flags &= ~TSDB_FIELDDATA_FLAG_COMPRESSED;
  if (with != NO_REVISION) h.flags &= ~TSDB_FIELDDATA_FLAG_REVISION;
  if (with == REVISION_PER_POINT) h.flags &= ~(TSDB_FIELDDATA_FLAG_REVISION_VECTOR | TSDB_FIELDDATA_FLAG_REVISION_RLE);
  timeseries_col_data_header_t col = {.ts_len = (uint32_t)ts_len, .val_len = (uint32_t)val_len};
  const uint64_t revision = ((uint64_t)s_page.sequence << 32) | (s_page.offset + s_page.used + sizeof(h));
  /* A vector is a list of runs (count, revision), then the highest revision. */
  uint8_t trailer[18];
  const uint16_t run = (uint16_t)count;
  memcpy(trailer, &run, 2);
  memcpy(trailer + 2, &revision, 8);
  memcpy(trailer + 10, &revision, 8);
  const uint8_t *trailer_start = with == REVISION_PER_POINT ? trailer : trailer + 10;
  const size_t trailer_length = with == NO_REVISION ? 0 : (size_t)(trailer + sizeof(trailer) - trailer_start);
  h.record_count = (uint16_t)count;
  h.record_length = (uint16_t)(sizeof(col) + ts_len + val_len + trailer_length);
  h.start_time = ts[0];
  h.end_time = ts[count - 1];
  memcpy(h.series_id, id, 16);
  const bool fits = sizeof(h) + h.record_length <= sizeof(s_page.bytes) - s_page.used;
  if (fits) {
    uint8_t *p = s_page.bytes + s_page.used;
    memcpy(p, &h, sizeof(h));
    memcpy(p + sizeof(h), &col, sizeof(col));
    memcpy(p + sizeof(h) + sizeof(col), ts_col, ts_len);
    memcpy(p + sizeof(h) + sizeof(col) + ts_len, val_col, val_len);
    memcpy(p + sizeof(h) + h.record_length - trailer_length, trailer_start, trailer_length);
    s_page.used += sizeof(h) + h.record_length;
  }
  free(ts_col);
  free(val_col);
  return fits;
}

static void series_id_of(size_t series, unsigned char id[16]) {
  timeseries_db_t *db = timeseries_get_db_handle();
  uint32_t measurement = 0;
  TEST_ASSERT_TRUE(tsdb_find_measurement_id(db, "order", &measurement));
  timeseries_series_id_list_t list;
  tsdb_series_id_list_init(&list);
  TEST_ASSERT_TRUE(tsdb_find_series_ids_for_tag(db, measurement, "tag", TAGS[series], &list));
  TEST_ASSERT_EQUAL(1, list.count);
  memcpy(id, list.ids[0].bytes, 16);
  tsdb_series_id_list_free(&list);
}

/* The shapes earlier firmware left behind. Returns the number of points. */
static size_t random_slots(uint16_t *slots, size_t max) {
  const uint32_t shape = rnd(5);
  size_t n = 0;
  if (shape == 0) {  // an insert in any order, with repeated times
    n = 1 + rnd((uint32_t)max);
    for (size_t i = 0; i < n; i++) slots[i] = (uint16_t)rnd(SLOTS);
  } else {  // ascending runs, one after the other
    const size_t runs = 1 + rnd(4);
    for (size_t r = 0; r < runs; r++) {
      size_t slot = shape == 1 && r % 2 ? rnd(EARLY_SLOTS) : EARLY_SLOTS + rnd(SLOTS - EARLY_SLOTS);
      const size_t step = 1 + rnd(3), length = 1 + rnd((uint32_t)(max / runs));
      for (size_t i = 0; i < length && slot < SLOTS && n < max; i++, slot += step) slots[n++] = (uint16_t)slot;
    }
  }
  return n;
}

static void store_old_records(size_t records, size_t max_points) {
  unsigned char ids[SERIES][16];
  for (size_t s = 0; s < SERIES; s++) series_id_of(s, ids[s]);
  page_begin((uint8_t)(1 + rnd(3)));
  for (size_t r = 0; r < records; r++) {
    static uint16_t slots[1024];
    static uint64_t ts[1024];
    static int32_t values[1024];
    const size_t series = rnd(SERIES), n = random_slots(slots, max_points);
    const bool numeric = s_type == TIMESERIES_FIELD_TYPE_FLOAT || s_type == TIMESERIES_FIELD_TYPE_INT;
    const format_t format = numeric ? (format_t)rnd(FORMATS) : RAW;
    const bool rewritten = rnd(2);
    for (size_t i = 0; i < n; i++) {
      ts[i] = slot_time(slots[i]);
      values[i] = s_next_value + (int32_t)i;
    }
    if (!page_add(ids[series], format, rewritten, ts, values, n)) break;
    for (size_t i = 0; i < n; i++) s_model[series][slots[i]] = (point_t){true, values[i]};
    s_next_value += (int32_t)n;
  }
  page_end();
}

/* A database of the asked type: a point per series, then old records. Reopened,
 * so that inserts are newer than the old records. */
static void open_old_database(timeseries_field_type_e type, size_t pages, size_t records, size_t max_points) {
  s_type = type;
  s_next_value = 1;
  memset(s_model, 0, SERIES * sizeof(*s_model));
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  atomic_store(&timeseries_get_db_handle()->compaction_in_progress, true);  // no background task
  for (size_t s = 0; s < SERIES; s++) TEST_ASSERT_TRUE(insert_slots(s, (const uint16_t[]){(uint16_t)(100 + s)}, 1));
  for (size_t p = 0; p < pages; p++) store_old_records(records, max_points);
  timeseries_deinit();
  TEST_ASSERT_TRUE(timeseries_init());
  atomic_store(&timeseries_get_db_handle()->compaction_in_progress, true);
}
static void close_database(void) {
  atomic_store(&timeseries_get_db_handle()->compaction_in_progress, false);
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
}

/* ---- comparing queries with the model ------------------------------------------------ */
typedef struct {
  int series;             /* -1: all */
  size_t from, to;        /* slots */
  bool open_start, open_end;
  size_t limit;
  uint32_t window;        /* 0: raw */
  bool latest;            /* else count */
} question_t;

static bool in_question(const question_t *q, size_t slot) {
  return (q->open_start || slot >= q->from) && (q->open_end || slot <= q->to);
}

static bool answer_matches(const question_t *q) {
  const char *key = "tag", *tag = q->series >= 0 ? TAGS[q->series] : NULL;
  const uint64_t start = q->open_start ? 0 : slot_time(q->from);
  timeseries_query_t query = {.measurement_name = "order", .tag_keys = &key, .tag_values = &tag,
                              .num_tags = q->series >= 0 ? 1 : 0, .start_ms = (int64_t)start,
                              .end_ms = q->open_end ? 0 : (int64_t)slot_time(q->to), .limit = q->limit,
                              .rollup_interval = q->window,
                              .aggregate_method = q->latest ? TSDB_AGGREGATION_LAST : TSDB_AGGREGATION_COUNT};
  timeseries_query_result_t r = {0};
  bool ok = timeseries_query(&query, &r);
  size_t row = 0;
  for (size_t slot = 0; ok && slot < SLOTS && !(q->limit && row == q->limit);) {
    // The slots of the next row: one time, or one window.
    size_t end = slot + 1;
    const uint64_t t = slot_time(slot);
    const uint64_t window_start = q->window && t >= start ? start + (t - start) / q->window * q->window : t;
    while (q->window && t >= start && end < SLOTS && slot_time(end) - window_start < q->window) end++;
    int64_t count = 0;
    size_t last = 0;
    for (size_t i = slot; i < end; i++)
      for (int s = 0; s < SERIES; s++)
        if ((q->series < 0 || q->series == s) && in_question(q, i) && s_model[s][i].present) {
          count++;
          last = i;
        }
    slot = end;
    if (!count) continue;
    ok = row < r.num_points && r.timestamps[row] == window_start;
    if (ok && q->window && !q->latest) ok = r.columns[0].values[row].data.int_val == count;
    if (ok && (!q->window || q->latest)) {  // of several series any may win a tie
      bool match = false;
      for (int s = 0; s < SERIES; s++)
        match |= (q->series < 0 || q->series == s) && s_model[s][last].present &&
                 same_value(s_model[s][last].value, &r.columns[0].values[row]);
      ok = match;
    }
    row++;
  }
  ok = ok && r.num_points == row;
  timeseries_query_free_result(&r);
  return ok;
}

static bool ask_everything(char *what, size_t what_size) {
  bool ok = true;
  for (int i = 0; ok && i < 24; i++) {
    question_t q = {.series = (int)rnd(SERIES + 1) - 1, .from = rnd(SLOTS), .to = rnd(SLOTS), .open_start = rnd(2),
                    .open_end = rnd(2)};
    if (i < 4) q.open_start = q.open_end = true, q.series = i - 1;
    if (q.from > q.to) {
      size_t t = q.from;
      q.from = q.to;
      q.to = t;
    }
    if (slot_time(q.to) == 0) q.open_end = true;      // 0 means no bound
    if (slot_time(q.from) == 0) q.open_start = true;
    if (rnd(2)) q.window = (1 + rnd(90)) * 1000;
    // A limit takes the first series' rows only, so ask one series.
    if (rnd(3) == 0 && q.series >= 0) q.limit = 1 + rnd(40);
    q.latest = rnd(2);
    ok = answer_matches(&q);
    if (!ok)
      snprintf(what, what_size, "type %d series %d slots %u%s-%u%s limit %u window %" PRIu32 " %s", (int)s_type,
               q.series, (unsigned)q.from, q.open_start ? "(open)" : "", (unsigned)q.to, q.open_end ? "(open)" : "",
               (unsigned)q.limit, q.window, q.latest ? "latest" : "count");
  }
  return ok;
}

/* ---- tests ------------------------------------------------------------------------------ */
TEST_CASE("record order: records of earlier firmware are read completely and in order",
          "[record_order][record_order_query]") {
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  char what[160] = "";
  bool ok = true;
  for (uint32_t round = 0; ok && round < 24; round++) {
    s_rng = 77u + round * 7919u;
    open_old_database((timeseries_field_type_e)(round % 4), 1 + rnd(3), 1 + rnd(10), 8 + rnd(round % 3 ? 100 : 1000));
    ok = ask_everything(what, sizeof(what));
    // Points inserted now are newer than all of these.
    for (int i = 0; ok && i < 6; i++) {
      uint16_t slots[40];
      size_t n = random_slots(slots, 40);
      ok = insert_slots(rnd(SERIES), slots, n);
    }
    if (ok) ok = ask_everything(what, sizeof(what));
    close_database();
  }
  free(s_model);
  s_model = NULL;
  TEST_ASSERT_TRUE_MESSAGE(ok, what);
}

/* What is on flash, seen through the headers and the timestamps in stored order. */
typedef struct {
  size_t live, unordered; /* records; unordered: out of time order, or a header that says something else */
  size_t at_level[5];     /* pages */
} stored_t;
static stored_t look_at_flash(void) {
  stored_t s = {0};
  timeseries_db_t *db = timeseries_get_db_handle();
  timeseries_page_iterator_t pages;
  TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
  timeseries_page_header_t page;
  uint32_t offset, size;
  uint8_t *column = malloc(65536);
  uint64_t *ts = malloc(65535 * sizeof(*ts));
  TEST_ASSERT_TRUE(column && ts);
  while (timeseries_page_iterator_next(&pages, &page, &offset, &size)) {
    if (page.page_type != TIMESERIES_PAGE_TYPE_FIELD_DATA) continue;
    if (page.field_data_level < 5) s.at_level[page.field_data_level]++;
    timeseries_fielddata_iterator_t it;
    TEST_ASSERT_TRUE(timeseries_fielddata_iterator_init(db, offset, size, &it));
    timeseries_field_data_header_t h;
    while (timeseries_fielddata_iterator_next(&it, &h)) {
      if (!(h.flags & TSDB_FIELDDATA_FLAG_DELETED)) continue;
      s.live++;
      timeseries_col_data_header_t col;
      const uint32_t at = offset + it.current_record_offset + sizeof(h);
      TEST_ASSERT_EQUAL(ESP_OK, esp_partition_read(db->partition, at, &col, sizeof(col)));
      TEST_ASSERT_EQUAL(ESP_OK, esp_partition_read(db->partition, at + sizeof(col), column, col.ts_len));
      if (h.flags & TSDB_FIELDDATA_FLAG_COMPRESSED) memcpy(ts, column, col.ts_len);
      else if (h.flags & TSDB_FIELDDATA_FLAG_ENCODING_ALP) continue;  // written by the merge only (bool, string)
      else TEST_ASSERT_TRUE(alp_decode_int(column, col.ts_len, (int64_t *)ts, h.record_count));
      bool good = ts[0] == h.start_time && ts[h.record_count - 1] == h.end_time;
      for (size_t i = 1; i < h.record_count; i++) good = good && ts[i] > ts[i - 1];
      if (!good) s.unordered++;
    }
    timeseries_fielddata_iterator_deinit(&it);
  }
  free(column);
  free(ts);
  return s;
}

TEST_CASE("record order: a level with records out of time order can be compacted",
          "[record_order][record_order_compact]") {
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  char what[160] = "";
  bool ok = true, compacted = true;
  size_t unordered = 0, left = 0;
  for (uint32_t round = 0; ok && compacted && round < 12; round++) {
    s_rng = 991u + round * 104729u;
    open_old_database((timeseries_field_type_e)(round % 4), 7, 6, 200);
    timeseries_db_t *db = timeseries_get_db_handle();
    unordered += look_at_flash().unordered;
    for (int i = 0; ok && i < 4; i++) {
      uint16_t slots[40];
      size_t n = random_slots(slots, 40);
      ok = insert_slots(rnd(SERIES), slots, n);
    }
    // Level by level, as the background task does, with at least four pages.
    for (uint8_t level = 1; ok && level < 4; level++) {
      while (compacted && look_at_flash().at_level[level] >= MIN_PAGES_FOR_COMPACTION) {
        compacted = timeseries_compact_level_pages(db, level, (uint8_t)(level + 1));
        if (compacted) ok = ask_everything(what, sizeof(what));
      }
    }
    atomic_store(&db->compaction_in_progress, false);
    compacted = compacted && timeseries_compact_force_sync();
    left += look_at_flash().unordered;
    ok = ok && ask_everything(what, sizeof(what));
    if (ok && compacted) {
      timeseries_deinit();
      TEST_ASSERT_TRUE(timeseries_init());
      ok = ask_everything(what, sizeof(what));
    }
    close_database();
  }
  free(s_model);
  s_model = NULL;
  TEST_ASSERT_TRUE_MESSAGE(compacted, "a level could not be compacted");
  TEST_ASSERT_TRUE_MESSAGE(ok, what);
  TEST_ASSERT_GREATER_THAN(50, unordered);
  TEST_ASSERT_EQUAL(0, left);
}

TEST_CASE("record order: the first maintenance puts every record in order, once",
          "[record_order][record_order_restore]") {
  // Too few pages for a compaction, and some on the highest level, which is
  // never compacted. An insert gets it done, but not right after a start: a
  // node that sleeps most of the time would do it at every wake.
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  char what[160] = "";
  bool ok = true;
  for (uint32_t round = 0; ok && round < 4; round++) {
    s_rng = 31u + round * 15485863u;
    open_old_database((timeseries_field_type_e)round, 2, 8, 200);
    timeseries_db_t *db = timeseries_get_db_handle();
    TEST_ASSERT_GREATER_THAN(0, look_at_flash().unordered);
    TEST_ASSERT_FALSE(atomic_load(&db->time_order_known));
    atomic_store(&db->compaction_in_progress, false);
    ok = insert_slots(0, (const uint16_t[]){500}, 1);
    TEST_ASSERT_FALSE(atomic_load(&db->compaction_in_progress));
    TEST_ASSERT_FALSE(atomic_load(&db->time_order_known));
    db->opened_at_us -= TSDB_TIME_ORDER_DELAY_US;
    ok = ok && insert_slots(0, (const uint16_t[]){501}, 1);
    TEST_ASSERT_TRUE(atomic_load(&db->compaction_in_progress) || atomic_load(&db->time_order_known));
    TEST_ASSERT_TRUE(timeseries_compact_sync());  // waits for the task the insert started
    TEST_ASSERT_TRUE(atomic_load(&db->time_order_known));
    TEST_ASSERT_EQUAL(0, look_at_flash().unordered);
    ok = ok && ask_everything(what, sizeof(what));

    // After a restart the records with several points are looked at again, and
    // nothing is written.
    timeseries_deinit();
    TEST_ASSERT_TRUE(timeseries_init());
    const uint32_t sequence = atomic_load(&db->sequence_num);
    const size_t live = look_at_flash().live;
    TEST_ASSERT_TRUE(timeseries_compact_sync());
    TEST_ASSERT_TRUE(atomic_load(&db->time_order_known));
    TEST_ASSERT_EQUAL_UINT32(sequence, atomic_load(&db->sequence_num));
    TEST_ASSERT_EQUAL(live, look_at_flash().live);
    ok = ok && ask_everything(what, sizeof(what));
    close_database();
  }
  free(s_model);
  s_model = NULL;
  TEST_ASSERT_TRUE_MESSAGE(ok, what);
}

TEST_CASE("record order: a damaged record does not take its neighbours with it",
          "[record_order][record_order_damage]") {
  // A record with a revision for each point was written in time order. If its
  // points are not, or its header says something else, it is damaged: what lies
  // outside the header's times is left out, the rest and all other records stay
  // readable, and the level can still be compacted.
  static const uint64_t before[] = {T0 + 1000, T0 + 2000, T0 + 3000}, after[] = {T0 + 90000, T0 + 91000};
  static const uint64_t damaged[] = {T0 + 10000, T0 + 40000, T0 + 20000, T0 + 95000, T0 + 30000};
  static const uint64_t expected[] = {T0 + 1000,  T0 + 2000,  T0 + 3000, T0 + 10000,
                                      T0 + 20000, T0 + 30000, T0 + 90000, T0 + 91000};
  static const int32_t values[] = {1, 2, 3, 4, 5};
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  const char *key = "tag";
  timeseries_query_t q = {.measurement_name = "order", .tag_keys = &key, .tag_values = (const char **)&TAGS[0],
                          .num_tags = 1, .start_ms = (int64_t)T0 + 1, .end_ms = (int64_t)T0 + 99000};
  bool asked[2 * FORMATS] = {0}, compacted[FORMATS] = {0};
  size_t rows[2 * FORMATS] = {0};
  bool right[2 * FORMATS] = {0};
  for (format_t format = RAW; format < FORMATS; format++) {
    open_old_database(TIMESERIES_FIELD_TYPE_INT, 0, 0, 0);
    timeseries_db_t *db = timeseries_get_db_handle();
    unsigned char id[16];
    series_id_of(0, id);
    page_begin(2);
    TEST_ASSERT_TRUE(page_add(id, format, REVISION_PER_POINT, before, values, 3));
    TEST_ASSERT_TRUE(page_add(id, format, REVISION_PER_POINT, damaged, values, 5));
    TEST_ASSERT_TRUE(page_add(id, format, REVISION_PER_POINT, after, values, 2));
    page_end();
    timeseries_deinit();
    TEST_ASSERT_TRUE(timeseries_init());
    atomic_store(&db->compaction_in_progress, false);
    for (int round = 0; round < 2; round++) {
      timeseries_query_result_t r = {0};
      const size_t i = (size_t)(format * 2 + round);
      asked[i] = timeseries_query(&q, &r);
      rows[i] = r.num_points;
      right[i] = r.num_points == 8 && !memcmp(r.timestamps, expected, sizeof(expected));
      timeseries_query_free_result(&r);
      if (!round) compacted[format] = timeseries_compact_force_sync();
    }
    close_database();
  }
  free(s_model);
  s_model = NULL;
  for (size_t i = 0; i < 2 * FORMATS; i++) {
    TEST_ASSERT_TRUE_MESSAGE(asked[i], "the query failed");
    TEST_ASSERT_TRUE_MESSAGE(compacted[i / 2], "the level could not be compacted");
    TEST_ASSERT_EQUAL(8, rows[i]);
    TEST_ASSERT_TRUE_MESSAGE(right[i], "wrong points");
  }
}

TEST_CASE("record order: of a record out of order whose values are cut, the rest is read",
          "[record_order][record_order_cut]") {
  // Firmware 1.0.x left such records. One made every query that touched it fail.
  // Behind the four values left, a few more come out of the last bits, but not
  // twelve. The last point is at a time for which there is another one in front.
  static const uint64_t before[] = {T0 + 1000, T0 + 2000}, after[] = {T0 + 90000, T0 + 91000};
  static const uint64_t cut[16] = {T0 + 10000, T0 + 40000, T0 + 20000, T0 + 15000, T0 + 50000, T0 + 51000,
                                   T0 + 52000, T0 + 53000, T0 + 54000, T0 + 55000, T0 + 56000, T0 + 57000,
                                   T0 + 58000, T0 + 59000, T0 + 60000, T0 + 40000};
  static const int32_t first[] = {1, 2}, values[16] = {300, 4, 5000, 60, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18};
  static const struct {
    uint64_t time;
    int32_t value;
  } expected[] = {{T0 + 1000, 1},   {T0 + 2000, 2}, {T0 + 10000, 300}, {T0 + 15000, 60},
                  {T0 + 20000, 5000}, {T0 + 40000, 4}, {T0 + 90000, 1},  {T0 + 91000, 2}};
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  const char *key = "tag";
  timeseries_query_t q = {.measurement_name = "order", .tag_keys = &key, .tag_values = (const char **)&TAGS[0],
                          .num_tags = 1};
  char what[100] = "";
  size_t rows[3] = {0};
  for (int with = 0; with < 2; with++) {
    open_old_database(TIMESERIES_FIELD_TYPE_INT, 0, 0, 0);
    unsigned char id[16];
    series_id_of(0, id);
    page_begin(2);
    TEST_ASSERT_TRUE(page_add(id, GORILLA, NO_REVISION, before, first, 2));
    s_values_missing = 12;
    const bool added = page_add(id, GORILLA, with ? ONE_REVISION : NO_REVISION, cut, values, 16);
    s_values_missing = 0;
    TEST_ASSERT_TRUE(added);
    TEST_ASSERT_TRUE(page_add(id, GORILLA, NO_REVISION, after, first, 2));
    page_end();
    timeseries_deinit();
    TEST_ASSERT_TRUE(timeseries_init());
    atomic_store(&timeseries_get_db_handle()->compaction_in_progress, false);
    // As it is, then after the page was put in order and compacted.
    for (int round = 0; round < 2; round++) {
      timeseries_query_result_t r = {0};
      const bool asked = timeseries_query(&q, &r);
      rows[round] = r.num_points;
      size_t found = 0;
      for (size_t i = 0; asked && i < r.num_points; i++)
        for (size_t k = 0; k < sizeof(expected) / sizeof(expected[0]); k++)
          found += r.timestamps[i] == expected[k].time && r.columns[0].values[i].data.int_val == expected[k].value;
      const bool right = asked && found == sizeof(expected) / sizeof(expected[0]) && r.num_points < 19;
      if (!right && !what[0])
        snprintf(what, sizeof(what), "record %d, round %d: query %s, %u rows, %u right", with, round,
                 asked ? "ok" : "failed", (unsigned)r.num_points, (unsigned)found);
      timeseries_query_free_result(&r);
      if (!round && !timeseries_compact_force_sync() && !what[0])
        snprintf(what, sizeof(what), "record %d: the level could not be compacted", with);
    }
    close_database();
  }
  free(s_model);
  s_model = NULL;
  printf("RECORD_ORDER_CUT %u and %u rows %s\n", (unsigned)rows[0], (unsigned)rows[1], what);
  TEST_ASSERT_TRUE_MESSAGE(!what[0], what);
}

TEST_CASE("record order: a cut record does not bring a replaced value back when its page goes",
          "[record_order][record_order_cut_last]") {
  // The series ends with a record whose last values are missing. The points in
  // front of them have newer versions in the next record: the newest one that can
  // be read is not to be kept as the last point of the series.
  static uint64_t times[16];
  static int32_t old_values[16], new_values[12];
  for (int i = 0; i < 16; i++) {
    times[i] = T0 + (uint64_t)(i + 1) * 10000;
    old_values[i] = 100 + i * i;
    if (i < 12) new_values[i] = 5000 + i * i;
  }
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  open_old_database(TIMESERIES_FIELD_TYPE_INT, 0, 0, 0);
  timeseries_db_t *db = timeseries_get_db_handle();
  unsigned char id[16];
  series_id_of(0, id);
  page_begin(2);
  s_values_missing = 12;
  const bool added = page_add(id, GORILLA, NO_REVISION, times, old_values, 16);
  s_values_missing = 0;
  TEST_ASSERT_TRUE(added);
  TEST_ASSERT_TRUE(page_add(id, GORILLA, NO_REVISION, times, new_values, 12));
  page_end();
  timeseries_deinit();
  TEST_ASSERT_TRUE(timeseries_init());
  atomic_store(&db->compaction_in_progress, true);
  const char *key = "tag";
  timeseries_query_t q = {.measurement_name = "order", .tag_keys = &key, .tag_values = (const char **)&TAGS[0],
                          .num_tags = 1};
  size_t rows[2], replaced[2] = {0};
  bool ok = true, dropped = false;
  for (int round = 0; round < 2; round++) {
    timeseries_query_result_t r = {0};
    ok = timeseries_query(&q, &r) && ok;
    rows[round] = r.num_points;
    for (size_t i = 0; i < r.num_points; i++)
      replaced[round] += r.timestamps[i] <= times[11] && r.columns[0].values[i].data.int_val < 5000;
    timeseries_query_free_result(&r);
    if (!round) ok = tsdb_drop_oldest_page_held(db, &dropped) && ok;
  }
  atomic_store(&db->compaction_in_progress, false);
  close_database();
  free(s_model);
  s_model = NULL;
  printf("RECORD_ORDER_CUT_LAST %u rows, %u after the page went, %u and %u replaced values\n", (unsigned)rows[0],
         (unsigned)rows[1], (unsigned)replaced[0], (unsigned)replaced[1]);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(dropped);
  TEST_ASSERT_GREATER_OR_EQUAL(12, rows[0]);
  TEST_ASSERT_EQUAL(0, replaced[0]);
  TEST_ASSERT_EQUAL_MESSAGE(0, replaced[1], "a replaced value is the last point now");
}

TEST_CASE("record order: clearing old data keeps new points stored in front of old ones",
          "[record_order][record_order_expire]") {
  // [new points | late old ones]: the header ends with an old point, which
  // used to be taken for the newest one of the record.
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  open_old_database(TIMESERIES_FIELD_TYPE_INT, 0, 0, 0);
  timeseries_db_t *db = timeseries_get_db_handle();
  unsigned char id[16];
  series_id_of(0, id);
  static uint64_t ts[400];
  static int32_t values[400];
  page_begin(2);
  for (int r = 0; r < 4; r++) {  // plain old records, to be cleared first
    for (int i = 0; i < 400; i++) ts[i] = T0 - 9000000 + (uint64_t)(r * 400 + i) * 1000, values[i] = i;
    TEST_ASSERT_TRUE(page_add(id, ALP, false, ts, values, 400));
  }
  // The header reads T0 - 8 h ... T0 - 7.9 h; most points are from T0 on.
  for (int i = 0; i < 400; i++) {
    ts[i] = i == 0 ? T0 - 8000000 : i < 390 ? T0 + 1000000 + (uint64_t)i * 1000 : T0 - 7900000 + (uint64_t)i;
    values[i] = i;
  }
  TEST_ASSERT_TRUE(page_add(id, ALP, false, ts, values, 400));
  page_end();
  timeseries_deinit();
  TEST_ASSERT_TRUE(timeseries_init());
  atomic_store(&db->compaction_in_progress, false);
  // Clear a little: some of the oldest points go.
  TEST_ASSERT_TRUE(timeseries_expiration_run(db, 0.0001f, 0.0005f));
  const char *key = "tag";
  timeseries_query_t q = {.measurement_name = "order", .tag_keys = &key, .tag_values = (const char **)&TAGS[0],
                          .num_tags = 1, .start_ms = (int64_t)(T0 + 1000000)};
  timeseries_query_result_t r = {0};
  bool ok = timeseries_query(&q, &r);
  const size_t new_points = r.num_points;
  timeseries_query_free_result(&r);
  uint64_t lo = 0, hi = 0;
  uint32_t points = 0;
  ok = ok && timeseries_get_timestamp_range("order", &lo, &hi, &points);
  close_database();
  free(s_model);
  s_model = NULL;
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_LESS_THAN_MESSAGE(2003, points, "nothing was cleared");
  TEST_ASSERT_EQUAL_MESSAGE(389, new_points, "new points were cleared as old");
}

#if CONFIG_IDF_TARGET_LINUX
TEST_CASE("record order: putting old records in order loses nothing when memory runs out",
          "[record_order][record_order_oom_pass]") {
  // One page with a single record, mostly compressed. An allocation that fails while
  // their times are read must not pass for a damaged record, whose header is
  // then believed: points outside it would be left out, for good after the
  // next compaction.
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  char what[160] = "";
  size_t tried = 0, lost = 0;
  bool wrongly_known = false;
  for (uint32_t seed = 0; seed < 8; seed++) {
    for (size_t nth = 1; !lost && !wrongly_known && nth < 400; nth++) {
      s_rng = 900u + seed * 7919u;
      open_old_database(TIMESERIES_FIELD_TYPE_INT, 1, 1, 200);
      timeseries_db_t *db = timeseries_get_db_handle();
      tsdb_audit_allocation_probe(nth, false);
      tsdb_restore_time_order_held(db);
      const bool hit = tsdb_audit_allocation_hit();
      tsdb_audit_allocation_probe(0, false);
      wrongly_known = atomic_load(&db->time_order_known) && look_at_flash().unordered > 0;
      if (!ask_everything(what, sizeof(what))) lost = nth;
      atomic_store(&db->compaction_in_progress, false);
      (void)timeseries_compact_force_sync();
      if (!lost && !ask_everything(what, sizeof(what))) lost = nth;
      close_database();
      if (!hit) break;
      tried++;
    }
  }
  free(s_model);
  s_model = NULL;
  TEST_ASSERT_GREATER_THAN(40, tried);
  TEST_ASSERT_FALSE_MESSAGE(wrongly_known, "a database with records out of order was declared to be in order");
  TEST_ASSERT_EQUAL_MESSAGE(0, lost, what);
}

TEST_CASE("record order: a page that cannot be rewritten does not hold up the others",
          "[record_order][record_order_bad_page]") {
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  s_rng = 4711;
  open_old_database(TIMESERIES_FIELD_TYPE_FLOAT, 6, 4, 200);
  timeseries_db_t *db = timeseries_get_db_handle();
  // The first metadata lookup of the merge fails once.
  const size_t before = look_at_flash().unordered;
  tsdb_audit_fail_calloc(1, sizeof(timeseries_points_iterator_t));
  tsdb_restore_time_order_held(db);
  const bool failed = tsdb_audit_calloc_failed();
  tsdb_audit_fail_calloc(0, 0);
  const size_t after = look_at_flash().unordered;
  const uint8_t failures = atomic_load(&db->time_order_failures);
  const bool known = atomic_load(&db->time_order_known);
  tsdb_restore_time_order_held(db);
  const size_t in_the_end = look_at_flash().unordered;
  char what[160] = "";
  const bool complete = ask_everything(what, sizeof(what));
  close_database();
  free(s_model);
  s_model = NULL;
  TEST_ASSERT_TRUE(failed);
  TEST_ASSERT_GREATER_THAN(4, before);
  TEST_ASSERT_LESS_THAN_MESSAGE(before / 2, after, "the pages after the one that failed were left out");
  TEST_ASSERT_EQUAL(1, failures);
  TEST_ASSERT_FALSE(known);
  TEST_ASSERT_EQUAL_MESSAGE(0, in_the_end, "the next maintenance did not go on");
  TEST_ASSERT_TRUE_MESSAGE(complete, what);
}

static void delete_task(void *arg) {
  *(volatile int *)arg = timeseries_delete_measurement("other") ? 1 : -1;
  vTaskDelete(NULL);
}
TEST_CASE("record order: the pass over old records makes way for a delete",
          "[record_order][record_order_yield]") {
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  s_rng = 99;
  open_old_database(TIMESERIES_FIELD_TYPE_INT, 8, 4, 200);
  timeseries_db_t *db = timeseries_get_db_handle();
  const size_t before = look_at_flash().unordered;
  // The pass owns the slot (as the background task does) and a delete waits.
  volatile int deleted = 0;
  TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(delete_task, "delete", 8192, (void *)&deleted, tskIDLE_PRIORITY + 2, NULL));
  vTaskDelay(pdMS_TO_TICKS(100));
  tsdb_restore_time_order_held(db);
  const size_t after = look_at_flash().unordered;
  const bool known = atomic_load(&db->time_order_known);
  const uint8_t failures = atomic_load(&db->time_order_failures);
  atomic_store(&db->compaction_in_progress, false);
  for (int wait = 0; wait < 500 && !deleted; wait++) vTaskDelay(pdMS_TO_TICKS(10));
  // It goes on with the next maintenance.
  const bool compacted = timeseries_compact_sync();
  const size_t in_the_end = look_at_flash().unordered;
  char what[160] = "";
  const bool complete = ask_everything(what, sizeof(what));
  close_database();
  free(s_model);
  s_model = NULL;
  TEST_ASSERT_GREATER_THAN(8, before);
  TEST_ASSERT_GREATER_THAN_MESSAGE(before / 2, after, "the pass went on although a delete was waiting");
  TEST_ASSERT_FALSE(known);
  TEST_ASSERT_EQUAL(0, failures);
  TEST_ASSERT_EQUAL(1, deleted);
  TEST_ASSERT_TRUE(compacted);
  TEST_ASSERT_EQUAL(0, in_the_end);
  TEST_ASSERT_TRUE_MESSAGE(complete, what);
}

static size_t pages_at_level(timeseries_db_t *db, uint8_t level) {
  timeseries_page_cache_iterator_t it;
  size_t count = 0;
  if (!timeseries_page_cache_iterator_init(db, &it)) return 0;
  timeseries_page_header_t header;
  uint32_t offset, size;
  while (timeseries_page_cache_iterator_next(&it, &header, &offset, &size))
    if (header.page_type == TIMESERIES_PAGE_TYPE_FIELD_DATA && header.field_data_level == level) count++;
  timeseries_page_cache_iterator_deinit(&it);
  return count;
}
TEST_CASE("record order: a compaction of several levels makes way for a delete",
          "[record_order][record_order_yield_levels]") {
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_db_t *db = timeseries_get_db_handle();
  // The test owns the slot, as the background task does. Pages at level 1:
  atomic_store(&db->compaction_in_progress, true);
  static uint64_t ts[500];
  static timeseries_field_value_t values[500];
  const char *field = "v";
  bool ok = true;
  uint32_t random = 7;
  uint64_t t = 1700000000000ULL;
  for (int run = 0; ok && run <= MIN_PAGES_FOR_COMPACTION; run++) {
    while (ok && pages_at_level(db, 0) <= MIN_PAGES_FOR_COMPACTION) {
      for (size_t i = 0; i < 500; i++) {
        random = random * 1103515245u + 12345u;
        ts[i] = t += 1000;
        values[i].type = TIMESERIES_FIELD_TYPE_FLOAT;
        values[i].data.float_val = (double)random / 7.0;
      }
      timeseries_insert_data_t in = {.measurement_name = "levels", .field_names = &field, .field_values = values,
                                     .num_fields = 1, .timestamps_ms = ts, .num_points = 500};
      ok = timeseries_insert(&in);
    }
    if (run < MIN_PAGES_FOR_COMPACTION) ok = ok && timeseries_compact_level0_pages(db);
  }
  const size_t level0 = pages_at_level(db, 0), level1 = pages_at_level(db, 1);
  volatile int deleted = 0;
  TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(delete_task, "delete", 8192, (void *)&deleted, tskIDLE_PRIORITY + 2, NULL));
  vTaskDelay(pdMS_TO_TICKS(100));
  ok = ok && timeseries_compact_all_levels(db);
  const size_t level0_after = pages_at_level(db, 0), level1_after = pages_at_level(db, 1);
  atomic_store(&db->compaction_in_progress, false);
  for (int wait = 0; wait < 500 && !deleted; wait++) vTaskDelay(pdMS_TO_TICKS(10));
  // The next run does the rest.
  ok = ok && timeseries_compact_sync();
  const size_t level1_in_the_end = pages_at_level(db, 1);
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_GREATER_OR_EQUAL(MIN_PAGES_FOR_COMPACTION, level0);
  TEST_ASSERT_GREATER_OR_EQUAL(MIN_PAGES_FOR_COMPACTION, level1);
  TEST_ASSERT_LESS_THAN_MESSAGE(level0, level0_after, "a waiting task must not keep level 0 from being compacted");
  TEST_ASSERT_GREATER_THAN_MESSAGE(level1, level1_after, "the compaction went on although a delete was waiting");
  TEST_ASSERT_EQUAL(1, deleted);
  TEST_ASSERT_LESS_THAN(MIN_PAGES_FOR_COMPACTION, level1_in_the_end);
}

TEST_CASE("record order: a record that cannot be read does not keep maintenance busy",
          "[record_order][record_order_give_up]") {
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  s_rng = 77;
  open_old_database(TIMESERIES_FIELD_TYPE_FLOAT, 2, 4, 200);
  timeseries_db_t *db = timeseries_get_db_handle();
  // The first record in doubt.
  uint32_t failing = 0;
  timeseries_page_iterator_t pages;
  TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
  timeseries_page_header_t page;
  uint32_t offset, size;
  while (!failing && timeseries_page_iterator_next(&pages, &page, &offset, &size)) {
    if (page.page_type != TIMESERIES_PAGE_TYPE_FIELD_DATA) continue;
    timeseries_fielddata_iterator_t it;
    TEST_ASSERT_TRUE(timeseries_fielddata_iterator_init(db, offset, size, &it));
    timeseries_field_data_header_t h;
    while (!failing && timeseries_fielddata_iterator_next(&it, &h))
      if (h.record_count > 1) failing = offset + it.current_record_offset + sizeof(h);
    timeseries_fielddata_iterator_deinit(&it);
  }
  TEST_ASSERT_NOT_EQUAL(0, failing);
  atomic_store(&db->compaction_in_progress, false);
  db->opened_at_us -= TSDB_TIME_ORDER_DELAY_US;
  tsdb_audit_fail_reads_at(failing);  // for this thread
  bool ok = true;
  for (int i = 0; ok && i < 6; i++) ok = timeseries_compact_sync();
  const uint8_t after_runs = atomic_load(&db->time_order_failures);
  unsigned started = 0;
  for (uint16_t i = 0; ok && i < 12; i++) {
    ok = insert_slots(0, (const uint16_t[]){(uint16_t)(100 + i)}, 1);
    if (atomic_load(&db->compaction_in_progress)) started++;
    for (int wait = 0; wait < 500 && atomic_load(&db->compaction_in_progress); wait++) vTaskDelay(1);
  }
  const uint8_t after_inserts = atomic_load(&db->time_order_failures);
  const bool known = atomic_load(&db->time_order_known);
  tsdb_audit_fail_read_at(0, false);
  char what[160] = "";
  const bool complete = ask_everything(what, sizeof(what));
  close_database();
  free(s_model);
  s_model = NULL;
  TEST_ASSERT_TRUE_MESSAGE(ok, "an insert or a maintenance run failed");
  TEST_ASSERT_EQUAL(TSDB_TIME_ORDER_MAX_FAILURES, after_runs);
  TEST_ASSERT_EQUAL(0, started);
  TEST_ASSERT_EQUAL(TSDB_TIME_ORDER_MAX_FAILURES, after_inserts);
  TEST_ASSERT_FALSE(known);
  TEST_ASSERT_TRUE_MESSAGE(complete, what);
}

TEST_CASE("record order: many wide records do not need much memory", "[record_order][record_order_memory]") {
  // Each record: newer points first, then a few from before the clock was set,
  // so it covers the whole time axis. Held in memory until its last point, 120
  // of them would take 16 KB each.
  enum { PAGES = 12, RECORDS = 10, POINTS = 1000, EARLY = 8 };
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  open_old_database(TIMESERIES_FIELD_TYPE_INT, 0, 0, 0);
  unsigned char id[16];
  series_id_of(0, id);
  static uint64_t ts[POINTS];
  static int32_t values[POINTS];
  size_t stored = SERIES;
  for (int p = 0; p < PAGES; p++) {
    page_begin(2);
    for (int r = 0; r < RECORDS; r++) {
      const int k = p * RECORDS + r;
      for (int i = 0; i < POINTS; i++) {
        ts[i] = i < POINTS - EARLY ? T0 + SLOTS * 1000 + ((uint64_t)k * POINTS + i) * 60000 : (uint64_t)(k * EARLY + i);
        values[i] = i;
      }
      TEST_ASSERT_TRUE(page_add(id, ALP, r & 1, ts, values, POINTS));
      stored += POINTS;
    }
    page_end();
  }
  timeseries_deinit();
  TEST_ASSERT_TRUE(timeseries_init());
  atomic_store(&timeseries_get_db_handle()->compaction_in_progress, true);
  size_t peak[2];
  int64_t counted = 0;
  bool ok[2];
  for (int k = 0; k < 2; k++) {
    timeseries_query_t q = {.measurement_name = "order", .rollup_interval = k ? 0 : 86400000, .limit = k ? 5 : 0,
                            .aggregate_method = TSDB_AGGREGATION_COUNT};
    timeseries_query_result_t r = {0};
    tsdb_audit_heap_watch(true, 0);
    ok[k] = timeseries_query(&q, &r);
    peak[k] = tsdb_audit_heap_peak();
    tsdb_audit_heap_watch(false, 0);
    for (size_t i = 0; !k && i < r.num_points; i++) counted += r.columns[0].values[i].data.int_val;
    timeseries_query_free_result(&r);
  }
  close_database();
  free(s_model);
  s_model = NULL;
  printf("RECORD_ORDER_MEMORY %u points in %d records: daily count peak=%zu bytes, limit 5 peak=%zu bytes\n",
         (unsigned)stored, PAGES * RECORDS, peak[0], peak[1]);
  TEST_ASSERT_TRUE(ok[0] && ok[1]);
  TEST_ASSERT_EQUAL_INT64(stored, counted);
  TEST_ASSERT_LESS_THAN(300 * 1024, peak[0]);
  TEST_ASSERT_LESS_THAN(300 * 1024, peak[1]);
}

void tsdb_audit_allocation_probe(size_t, bool);
bool tsdb_audit_allocation_hit(void);
TEST_CASE("record order: every allocation failure fails the query cleanly", "[record_order][record_order_oom]") {
  s_model = calloc(SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  size_t failures = 0, wrong = 0;
  for (int type = 0; type < 4; type++) {
    s_rng = 4242u + (uint32_t)type;
    open_old_database((timeseries_field_type_e)type, 2, 5, 60);
    timeseries_query_t q = {.measurement_name = "order"};
    timeseries_query_result_t r = {0};
    TEST_ASSERT_TRUE(timeseries_query(&q, &r));
    const size_t whole = r.num_points;
    timeseries_query_free_result(&r);
    TEST_ASSERT_GREATER_THAN(0, whole);
    for (size_t nth = 1; nth < 2000; nth++) {
      tsdb_audit_allocation_probe(nth, false);
      bool ok = timeseries_query(&q, &r);
      bool hit = tsdb_audit_allocation_hit();
      tsdb_audit_allocation_probe(0, false);
      if (!ok) wrong += r.num_points != 0;
      else wrong += r.num_points != whole;
      timeseries_query_free_result(&r);
      if (!hit) break;
      failures++;
    }
    char what[160];
    wrong += !ask_everything(what, sizeof(what));
    close_database();
  }
  free(s_model);
  s_model = NULL;
  TEST_ASSERT_GREATER_THAN(20, failures);
  TEST_ASSERT_EQUAL(0, wrong);
}
#endif
