/**
 * @file timeseries_query_stream_test.c
 * @brief Queries read a series' records one after the other, in time order.
 *
 * A record is opened when the result reaches its first point and closed after
 * its last one, so the memory a query needs follows its answer and the records
 * that overlap in time, not the stored history. These tests bound that memory,
 * and check that the answers are those of the stored points: random databases
 * with out-of-order, overlapping and rewritten points are compared with a model
 * kept in RAM.
 */
#include "sdkconfig.h"
#include "esp_partition.h"
#include "esp_timer.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "timeseries.h"
#include "timeseries_data.h"
#include "timeseries_epoch.h"
#include "timeseries_expiration.h"
#include "timeseries_internal.h"
#include "timeseries_iterator.h"
#include "timeseries_multi_iterator.h"
#include "timeseries_page_cache.h"
#include "unity.h"

#include <inttypes.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern timeseries_db_t *timeseries_get_db_handle(void);

#define T0 1700000000000ULL
#define MINUTE 60000ULL

static bool insert_run(const char *measurement, uint64_t first, uint64_t step, size_t count, int64_t base) {
  static uint64_t ts[500];
  static timeseries_field_value_t v[500];
  const char *field = "v";
  for (size_t i = 0; i < count; i++) {
    ts[i] = first + i * step;
    v[i].type = TIMESERIES_FIELD_TYPE_INT;
    v[i].data.int_val = base + (int64_t)i;
  }
  timeseries_insert_data_t in = {.measurement_name = measurement, .field_names = &field, .field_values = v,
                                 .num_fields = 1, .timestamps_ms = ts, .num_points = count};
  return timeseries_insert(&in);
}

#if CONFIG_IDF_TARGET_LINUX
void tsdb_audit_heap_watch(bool on, size_t limit);
size_t tsdb_audit_heap_peak(void);
size_t tsdb_audit_heap_refused(void);
void tsdb_audit_reset_reads(void);
size_t tsdb_audit_read_bytes(void);

typedef struct {
  bool ok;
  size_t rows, peak, refused, read;
} measured_t;
static measured_t measure(const timeseries_query_t *q, size_t limit, timeseries_query_result_t *r) {
  measured_t m;
  memset(r, 0, sizeof(*r));
  tsdb_audit_reset_reads();
  tsdb_audit_heap_watch(true, limit);
  m.ok = timeseries_query(q, r);
  m.peak = tsdb_audit_heap_peak();
  m.refused = tsdb_audit_heap_refused();
  tsdb_audit_heap_watch(false, 0);
  m.read = tsdb_audit_read_bytes();
  m.rows = r->num_points;
  return m;
}

TEST_CASE("query stream: memory does not grow with the stored history", "[query_stream][query_stream_memory]") {
  enum { BATCH = 500, DAY = 1440 };
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  size_t roll_peak[2] = {0}, limit_peak[2] = {0}, day_peak[2] = {0};
  size_t stored = 0;
  for (int size = 0; size < 2; size++) {
    const size_t points = size ? 100000 : 20000;  // 14 and 69 days at one a minute
    bool ok = true;
    for (; ok && stored < points; stored += BATCH) ok = insert_run("long", T0 + stored * MINUTE, MINUTE, BATCH, stored);
    TEST_ASSERT_TRUE(ok);
    TEST_ASSERT_TRUE(timeseries_compact_force_sync());

    timeseries_query_result_t r;
    timeseries_query_t q = {.measurement_name = "long", .rollup_interval = DAY * MINUTE,
                            .aggregate_method = TSDB_AGGREGATION_COUNT};
    measured_t m = measure(&q, 0, &r);
    int64_t total = 0;
    for (size_t i = 0; i < r.num_points; i++) total += r.columns[0].values[i].data.int_val;
    timeseries_query_free_result(&r);
    TEST_ASSERT_TRUE(m.ok);
    TEST_ASSERT_EQUAL_INT64(points, total);
    roll_peak[size] = m.peak;
    printf("QUERY_STREAM %zu points: daily count rows=%zu peak=%zu bytes", points, m.rows, m.peak);

    timeseries_query_t first = {.measurement_name = "long", .limit = 1};
    m = measure(&first, 0, &r);
    TEST_ASSERT_TRUE(m.ok);
    TEST_ASSERT_EQUAL(1, r.num_points);
    TEST_ASSERT_EQUAL_UINT64(T0, r.timestamps[0]);
    TEST_ASSERT_EQUAL_INT64(0, r.columns[0].values[0].data.int_val);
    timeseries_query_free_result(&r);
    limit_peak[size] = m.peak;
    printf(", limit 1 peak=%zu bytes", m.peak);

    timeseries_query_t day = {.measurement_name = "long", .start_ms = (int64_t)(T0 + 5 * DAY * MINUTE),
                              .end_ms = (int64_t)(T0 + 6 * DAY * MINUTE), .rollup_interval = 60 * MINUTE,
                              .aggregate_method = TSDB_AGGREGATION_MAX};
    m = measure(&day, 0, &r);
    TEST_ASSERT_TRUE(m.ok);
    TEST_ASSERT_EQUAL(25, r.num_points);
    TEST_ASSERT_EQUAL_INT64(5 * DAY + 59, r.columns[0].values[0].data.int_val);
    timeseries_query_free_result(&r);
    day_peak[size] = m.peak;
    printf(", one day hourly peak=%zu bytes\n", m.peak);
  }
  // A daily roll-up of a long history with little heap left: it used to take
  // all of it before failing, and other tasks' allocations failed meanwhile.
  timeseries_query_result_t r;
  timeseries_query_t q = {.measurement_name = "long", .rollup_interval = DAY * MINUTE,
                          .aggregate_method = TSDB_AGGREGATION_AVG};
  measured_t tight = measure(&q, 512 * 1024, &r);
  timeseries_query_free_result(&r);
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
  TEST_ASSERT_LESS_THAN_MESSAGE(300 * 1024, roll_peak[1], "heap used by a daily roll-up");
  TEST_ASSERT_LESS_THAN_MESSAGE(100 * 1024, limit_peak[1], "heap used by a query for one row");
  TEST_ASSERT_LESS_THAN_MESSAGE(100 * 1024, day_peak[1], "heap used by a query over one day");
  TEST_ASSERT_LESS_THAN_MESSAGE(roll_peak[0] + 32 * 1024, roll_peak[1], "heap grows with the history");
  TEST_ASSERT_TRUE_MESSAGE(tight.ok, "roll-up failed with 512 KB of heap");
  TEST_ASSERT_EQUAL(0, tight.refused);
}

TEST_CASE("query stream: a roll-up with a point in each window needs memory for its rows only",
          "[query_stream][query_stream_memory]") {
  // 4,200 rows: just above 4,096, where the arrays of a growing result double.
  enum { ROWS = 4200, FIELDS = 4 };
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  static const char *const fields[FIELDS] = {"a", "b", "c", "d"};
  uint64_t *ts = malloc(ROWS * sizeof(*ts));
  timeseries_field_value_t *v = malloc(ROWS * FIELDS * sizeof(*v));
  TEST_ASSERT_TRUE(ts && v);
  for (size_t i = 0; i < ROWS; i++) ts[i] = T0 + i * MINUTE;
  for (size_t i = 0; i < ROWS * FIELDS; i++)
    v[i] = (timeseries_field_value_t){.type = TIMESERIES_FIELD_TYPE_INT, .data.int_val = (int64_t)i};
  timeseries_insert_data_t in = {.measurement_name = "minute", .field_names = (const char **)fields, .field_values = v,
                                 .num_fields = FIELDS, .timestamps_ms = ts, .num_points = ROWS};
  const bool stored = timeseries_insert(&in);
  free(ts);
  free(v);
  TEST_ASSERT_TRUE(stored);
  TEST_ASSERT_TRUE(timeseries_compact_force_sync());
  timeseries_query_result_t r;
  timeseries_query_t q = {.measurement_name = "minute", .rollup_interval = MINUTE,
                          .aggregate_method = TSDB_AGGREGATION_AVG};
  measured_t m = measure(&q, 0, &r);
  const size_t rows = r.num_points;
  timeseries_query_free_result(&r);
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
  const size_t result = ROWS * (sizeof(uint64_t) + FIELDS * sizeof(timeseries_field_value_t));
  printf("QUERY_STREAM %d rows of %d fields: %zu bytes, peak=%zu bytes\n", ROWS, FIELDS, result, m.peak);
  TEST_ASSERT_TRUE(m.ok);
  TEST_ASSERT_EQUAL(ROWS, rows);
  TEST_ASSERT_LESS_THAN_MESSAGE(result + result / 4 + 64 * 1024, m.peak, "heap used by the roll-up");
}

TEST_CASE("query stream: raw rows need memory for the rows only", "[query_stream][query_stream_memory]") {
  enum { POINTS = 20000, BATCH = 500 };
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  bool ok = true;
  for (size_t at = 0; ok && at < POINTS; at += BATCH) ok = insert_run("raw", T0 + at * MINUTE, MINUTE, BATCH, at);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(timeseries_compact_force_sync());
  timeseries_query_t q = {.measurement_name = "raw"};
  timeseries_query_result_t r;
  measured_t m = measure(&q, 0, &r);
  ok = m.ok && r.num_points == POINTS;
  for (size_t i = 0; ok && i < POINTS; i++)
    ok = r.timestamps[i] == T0 + i * MINUTE && r.columns[0].values[i].data.int_val == (int64_t)i;
  timeseries_query_free_result(&r);
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
  TEST_ASSERT_TRUE(ok);
  // The result and one buffer of the same size, and the records being read.
  const size_t row = sizeof(uint64_t) + sizeof(timeseries_field_value_t);
  printf("QUERY_STREAM raw rows=%d peak=%zu bytes, rows take %zu\n", POINTS, m.peak, POINTS * row);
  TEST_ASSERT_LESS_THAN(2 * POINTS * row + 100 * 1024, m.peak);
}
#endif

/* ---- random databases against a model ---------------------------------------- */
#define MODEL_SERIES 3
#define MODEL_SLOTS 400 /* possible timestamps, SLOT_MS apart */
#define SLOT_MS 1000ULL
typedef struct {
  bool present;
  int64_t value; /* of the last insert at this time */
} model_point_t;
static model_point_t (*s_model)[MODEL_SLOTS]; /* per series */
static const char *const MODEL_TAGS[MODEL_SERIES] = {"a", "b", "c"};
static uint32_t s_rng;
static uint32_t rnd(uint32_t n) {
  s_rng = s_rng * 1103515245u + 12345u;
  return (s_rng >> 16) % n;
}

static void model_value(timeseries_field_type_e type, int64_t value, timeseries_field_value_t *v, char text[24]) {
  v->type = type;
  switch (type) {
    case TIMESERIES_FIELD_TYPE_FLOAT: v->data.float_val = (double)value * 0.5; break;
    case TIMESERIES_FIELD_TYPE_INT: v->data.int_val = value; break;
    case TIMESERIES_FIELD_TYPE_BOOL: v->data.bool_val = value & 1; break;
    case TIMESERIES_FIELD_TYPE_STRING:
      snprintf(text, 24, "s%" PRId64, value);
      v->data.string_val.str = text;
      v->data.string_val.length = strlen(text);
      break;
  }
}
static bool model_equal(timeseries_field_type_e type, int64_t want, const timeseries_field_value_t *got) {
  timeseries_field_value_t v;
  char text[24];
  model_value(type, want, &v, text);
  if (got->type != type) return false;
  switch (type) {
    case TIMESERIES_FIELD_TYPE_FLOAT: return got->data.float_val == v.data.float_val;
    case TIMESERIES_FIELD_TYPE_INT: return got->data.int_val == v.data.int_val;
    case TIMESERIES_FIELD_TYPE_BOOL: return got->data.bool_val == v.data.bool_val;
    default: return got->data.string_val.length == v.data.string_val.length && got->data.string_val.str &&
                    memcmp(got->data.string_val.str, text, v.data.string_val.length) == 0;
  }
}

/* A batch of points of one series: a run, or scattered in any order and with
 * repeated timestamps, over whatever is there already. */
static bool model_insert(timeseries_field_type_e type, int64_t *next_value) {
  static uint64_t ts[64];
  static timeseries_field_value_t v[64];
  static char text[64][24];
  const size_t series = rnd(MODEL_SERIES), count = 1 + rnd(rnd(4) ? 40 : 3);
  const bool scattered = rnd(3) == 0;
  const size_t first = rnd(MODEL_SLOTS), step = 1 + rnd(4);
  for (size_t i = 0; i < count; i++) {
    size_t slot = scattered ? rnd(MODEL_SLOTS) : (first + i * step) % MODEL_SLOTS;
    ts[i] = T0 + slot * SLOT_MS;
    model_value(type, *next_value, &v[i], text[i]);
    s_model[series][slot] = (model_point_t){true, (*next_value)++};
  }
  const char *field = "v", *key = "tag", *tag = MODEL_TAGS[series];
  timeseries_insert_data_t in = {.measurement_name = "model", .tag_keys = &key, .tag_values = &tag, .num_tags = 1,
                                 .field_names = &field, .field_values = v, .num_fields = 1, .timestamps_ms = ts,
                                 .num_points = count};
  return timeseries_insert(&in);
}

/* Raw query of one series, with an optional range and limit. */
static bool model_check_raw(timeseries_field_type_e type, size_t series, size_t from, size_t to, size_t limit) {
  const char *key = "tag", *tag = MODEL_TAGS[series];
  timeseries_query_t q = {.measurement_name = "model", .tag_keys = &key, .tag_values = &tag, .num_tags = 1,
                          .start_ms = (int64_t)(T0 + from * SLOT_MS), .end_ms = (int64_t)(T0 + to * SLOT_MS),
                          .limit = limit};
  if (from == 0 && to == MODEL_SLOTS - 1) q.start_ms = q.end_ms = 0;
  timeseries_query_result_t r = {0};
  bool ok = timeseries_query(&q, &r);
  size_t row = 0;
  for (size_t slot = from; ok && slot <= to && !(limit && row == limit); slot++) {
    if (!s_model[series][slot].present) continue;
    ok = row < r.num_points && r.timestamps[row] == T0 + slot * SLOT_MS &&
         model_equal(type, s_model[series][slot].value, &r.columns[0].values[row]);
    row++;
  }
  ok = ok && r.num_points == row;
  timeseries_query_free_result(&r);
  return ok;
}

/* Count and latest value per window, over all series or one. */
static bool model_check_rollup(timeseries_field_type_e type, int only, size_t window, size_t from, bool latest) {
  const char *key = "tag", *tag = only >= 0 ? MODEL_TAGS[only] : NULL;
  timeseries_query_t q = {.measurement_name = "model", .tag_keys = &key, .tag_values = &tag,
                          .num_tags = only >= 0 ? 1 : 0, .rollup_interval = (uint32_t)(window * SLOT_MS),
                          .start_ms = (int64_t)(T0 + from * SLOT_MS),
                          .aggregate_method = latest ? TSDB_AGGREGATION_LAST : TSDB_AGGREGATION_COUNT};
  timeseries_query_result_t r = {0};
  bool ok = timeseries_query(&q, &r);
  size_t row = 0;
  for (size_t start = from; ok && start < MODEL_SLOTS; start += window) {
    int64_t count = 0;
    size_t last_slot = 0;
    for (size_t slot = start; slot < start + window && slot < MODEL_SLOTS; slot++)
      for (size_t s = 0; s < MODEL_SERIES; s++)
        if ((only < 0 || (size_t)only == s) && s_model[s][slot].present) {
          count++;
          last_slot = slot;
        }
    if (!count) continue;
    ok = row < r.num_points && r.timestamps[row] == T0 + start * SLOT_MS;
    if (ok && !latest) ok = r.columns[0].values[row].data.int_val == count;
    if (ok && latest) {  // any series may win a tie at the last timestamp
      bool match = false;
      for (size_t s = 0; s < MODEL_SERIES; s++)
        match |= (only < 0 || (size_t)only == s) && s_model[s][last_slot].present &&
                 model_equal(type, s_model[s][last_slot].value, &r.columns[0].values[row]);
      ok = match;
    }
    row++;
  }
  ok = ok && r.num_points == row;
  timeseries_query_free_result(&r);
  return ok;
}

TEST_CASE("query stream: random overlapping and rewritten points read back as written",
          "[query_stream][query_stream_model]") {
  enum { ROUNDS = 12, STEPS = 40 };
  s_model = calloc(MODEL_SERIES, sizeof(*s_model));
  TEST_ASSERT_NOT_NULL(s_model);
  char what[96] = "";
  bool ok = true;
  int checks = 0;
  for (int round = 0; ok && round < ROUNDS; round++) {
    const timeseries_field_type_e type = (timeseries_field_type_e)(round % 4);
    s_rng = 7919u * (uint32_t)round + 1;
    memset(s_model, 0, MODEL_SERIES * sizeof(*s_model));
    TEST_ASSERT_TRUE(timeseries_init());
    TEST_ASSERT_TRUE(timeseries_clear_all());
    int64_t next_value = 1;
    for (int step = 0; ok && step < STEPS; step++) {
      snprintf(what, sizeof(what), "round %d (type %d) step %d", round, (int)type, step);
      for (int i = 0; ok && i < 5; i++) ok = model_insert(type, &next_value);
      if (ok && rnd(6) == 0) ok = timeseries_compact_sync();
      if (ok && rnd(12) == 0) ok = timeseries_compact_force_sync();
      size_t a = rnd(MODEL_SLOTS), b = rnd(MODEL_SLOTS);
      ok = ok && model_check_raw(type, rnd(MODEL_SERIES), 0, MODEL_SLOTS - 1, 0) &&
           model_check_raw(type, rnd(MODEL_SERIES), a < b ? a : b, a < b ? b : a, rnd(2) ? 0 : 1 + rnd(50)) &&
           model_check_rollup(type, (int)rnd(MODEL_SERIES + 1) - 1, 1 + rnd(60), rnd(MODEL_SLOTS), rnd(2));
      checks += 3;
    }
    timeseries_deinit();
  }
  free(s_model);
  s_model = NULL;
  printf("QUERY_STREAM_MODEL checks=%d\n", checks);
  TEST_ASSERT_TRUE_MESSAGE(ok, what);
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
}

/* ---- records that cannot be read ------------------------------------------------ */

/* Offset on flash of the header of the record starting at `start`. */
static uint32_t find_record(timeseries_db_t *db, uint64_t start, timeseries_field_data_header_t *out) {
  timeseries_page_cache_iterator_t pages;
  TEST_ASSERT_TRUE(timeseries_page_cache_iterator_init(db, &pages));
  timeseries_page_header_t page;
  uint32_t offset, size, found = 0;
  while (!found && timeseries_page_cache_iterator_next(&pages, &page, &offset, &size)) {
    if (page.page_type != TIMESERIES_PAGE_TYPE_FIELD_DATA) continue;
    timeseries_fielddata_iterator_t it;
    TEST_ASSERT_TRUE(timeseries_fielddata_iterator_init(db, offset, size, &it));
    while (!found && timeseries_fielddata_iterator_next(&it, out))
      if ((out->flags & TSDB_FIELDDATA_FLAG_DELETED) && out->start_time == start)
        found = offset + it.current_record_offset;
    timeseries_fielddata_iterator_deinit(&it);
  }
  timeseries_page_cache_iterator_deinit(&pages);
  TEST_ASSERT_NOT_EQUAL(0, found);
  return found;
}

/* Three records of ten points each, one after the other. */
static timeseries_db_t *three_records(void) {
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  for (int i = 0; i < 3; i++) TEST_ASSERT_TRUE(insert_run("three", 1000 + i * 100, 1, 10, i * 10));
  return timeseries_get_db_handle();
}
static bool query_three(uint32_t interval, size_t limit, size_t *rows) {
  timeseries_query_t q = {.measurement_name = "three", .limit = limit, .rollup_interval = interval,
                          .aggregate_method = TSDB_AGGREGATION_COUNT};
  timeseries_query_result_t r = {0};
  bool ok = timeseries_query(&q, &r);
  *rows = r.num_points;
  timeseries_query_free_result(&r);
  return ok;
}

TEST_CASE("query stream: a damaged record fails the queries that reach it", "[query_stream][query_stream_damage]") {
  // The length of its timestamp column does not match its number of points.
  timeseries_db_t *db = three_records();
  timeseries_field_data_header_t h;
  uint32_t record = find_record(db, 1100, &h);
  const uint8_t no_length[4] = {0, 0, 0, 0};
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_write(db->partition, record + sizeof(h), no_length, sizeof(no_length)));
  size_t rows = 99;
  TEST_ASSERT_FALSE(query_three(0, 0, &rows));
  TEST_ASSERT_EQUAL(0, rows);
  TEST_ASSERT_FALSE(query_three(50, 0, &rows));
  TEST_ASSERT_EQUAL(0, rows);
  // Ten rows are complete without it.
  TEST_ASSERT_TRUE(query_three(0, 10, &rows));
  TEST_ASSERT_EQUAL(10, rows);
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
}

/* Replace flash bytes; bits may be set as well as cleared. */
static void patch_flash(const esp_partition_t *part, uint32_t offset, const void *bytes, size_t length) {
  uint32_t base = offset & ~0xFFFu;
  uint8_t *sectors = malloc(8192);
  TEST_ASSERT_NOT_NULL(sectors);
  TEST_ASSERT_LESS_OR_EQUAL(8192, offset - base + length);
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_read(part, base, sectors, 8192));
  memcpy(sectors + offset - base, bytes, length);
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_erase_range(part, base, 8192));
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_write(part, base, sectors, 8192));
  free(sectors);
}

TEST_CASE("query stream: a record whose header starts after its points is read by its points",
          "[query_stream][query_stream_damage]") {
  // The first record's header names the start of the last one, its points are
  // earlier. Earlier firmware left such records (timeseries_record_order.h).
  timeseries_db_t *db = three_records();
  timeseries_field_data_header_t h;
  uint32_t record = find_record(db, 1000, &h);
  h.start_time = h.end_time = 1205;
  patch_flash(db->partition, record, &h, sizeof(h));
  // Such a record is there when the database is opened, never later.
  timeseries_deinit();
  TEST_ASSERT_TRUE(timeseries_init());
  size_t rows = 99;
  TEST_ASSERT_TRUE(query_three(0, 0, &rows));
  TEST_ASSERT_EQUAL(30, rows);
  TEST_ASSERT_TRUE(query_three(50, 0, &rows));
  TEST_ASSERT_EQUAL(3, rows);
  TEST_ASSERT_TRUE(query_three(0, 10, &rows));
  TEST_ASSERT_EQUAL(10, rows);
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
}

TEST_CASE("query stream: records of earlier firmware with points out of time order are read completely",
          "[query_stream][query_stream_legacy]") {
  // Compaction used to append one record to the next without comparing them, so
  // a record without a write revision can go back in time, and its header does
  // not say where it starts. The range below begins in its middle, at a point
  // before the header's start.
  static const uint64_t points[] = {1050, 1005, 1030, 1090};
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  TEST_ASSERT_TRUE(insert_run("legacy", 1020, 20, 3, 20));  // 1020, 1040, 1060
  TEST_ASSERT_TRUE(insert_run("legacy", 1035, 1, 1, 35));
  TEST_ASSERT_TRUE(insert_run("legacy", 1050, 1, 4, 50));  // becomes the old record
  timeseries_db_t *db = timeseries_get_db_handle();
  timeseries_field_data_header_t h;
  uint32_t record = find_record(db, 1050, &h);
  const uint32_t length = sizeof(h) + h.record_length;
  uint8_t *bytes = malloc(length);
  TEST_ASSERT_NOT_NULL(bytes);
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_read(db->partition, record, bytes, length));
  // No revision flag, no revision after the columns.
  h.flags |= TSDB_FIELDDATA_FLAG_REVISION;
  h.record_length -= sizeof(uint64_t);
  h.end_time = 1090;
  memcpy(bytes, &h, sizeof(h));
  memcpy(bytes + sizeof(h) + sizeof(timeseries_col_data_header_t), points, sizeof(points));
  memset(bytes + length - sizeof(uint64_t), 0xFF, sizeof(uint64_t));
  patch_flash(db->partition, record, bytes, length);
  free(bytes);
  timeseries_deinit();  // it is there when the database is opened
  TEST_ASSERT_TRUE(timeseries_init());

  static const uint64_t raw[] = {1020, 1030, 1035, 1040, 1050, 1060, 1090};
  timeseries_query_t q = {.measurement_name = "legacy", .start_ms = 1006};
  timeseries_query_result_t r = {0};
  bool ok = timeseries_query(&q, &r) && r.num_points == 7;
  for (size_t i = 0; ok && i < 7; i++) ok = r.timestamps[i] == raw[i];
  timeseries_query_free_result(&r);
  TEST_ASSERT_TRUE(ok);

  static const uint64_t windows[] = {1016, 1026, 1036, 1046, 1056, 1086};
  static const int64_t counts[] = {1, 2, 1, 1, 1, 1};
  q.rollup_interval = 10;
  q.aggregate_method = TSDB_AGGREGATION_COUNT;
  ok = timeseries_query(&q, &r) && r.num_points == 6;
  for (size_t i = 0; ok && i < 6; i++)
    ok = r.timestamps[i] == windows[i] && r.columns[0].values[i].data.int_val == counts[i];
  timeseries_query_free_result(&r);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
}

/* ---- space held by a running query ------------------------------------------------ */
typedef struct {
  timeseries_db_t *db;
  SemaphoreHandle_t entered, leave, left;
} reader_t;
static void reader_task(void *arg) {
  reader_t *r = arg;
  int slot = tsdb_epoch_enter(r->db);
  xSemaphoreGive(r->entered);
  xSemaphoreTake(r->leave, portMAX_DELAY);
  tsdb_epoch_exit(r->db, slot);
  xSemaphoreGive(r->left);
  vTaskDelete(NULL);
}

TEST_CASE("query stream: history is not cleared again while a query holds the space",
          "[query_stream][query_stream_space]") {
  // Pages given up are free only when no running operation can read them any
  // more. The background task runs again and again meanwhile (every insert
  // finds little free space); each run used to clear another part.
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_db_t *db = timeseries_get_db_handle();
  TEST_ASSERT_TRUE(db->space.drop_oldest);
  atomic_store(&db->compaction_in_progress, true);  // this test is the background task
  bool ok = true;
  for (size_t at = 0; ok && !tsdb_clear_space_needed(db) && at < 200000; at += 500)
    ok = insert_run("full", T0 + at * MINUTE, MINUTE, 500, at);
  const bool full = tsdb_clear_space_needed(db);

  reader_t r = {.db = db, .entered = xSemaphoreCreateBinary(), .leave = xSemaphoreCreateBinary(),
                .left = xSemaphoreCreateBinary()};
  TEST_ASSERT_TRUE(r.entered && r.leave && r.left);
  TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(reader_task, "stream_reader", 4096, &r, tskIDLE_PRIORITY + 1, NULL));
  xSemaphoreTake(r.entered, portMAX_DELAY);
  uint32_t used[4], held;
  used[0] = tsdb_pagecache_get_total_active_size(db);
  for (int run = 1; run < 4; run++) {
    ok = ok && tsdb_clear_space_held(db);
    used[run] = tsdb_pagecache_get_total_active_size(db);
  }
  held = tsdb_usable_free(db);
  xSemaphoreGive(r.leave);
  xSemaphoreTake(r.left, portMAX_DELAY);
  const uint32_t released = tsdb_usable_free(db);
  const uint32_t enough = db->space.clear_free;
  ok = ok && tsdb_clear_space_held(db);
  const uint32_t after = tsdb_pagecache_get_total_active_size(db);
  atomic_store(&db->compaction_in_progress, false);
  vSemaphoreDelete(r.entered);
  vSemaphoreDelete(r.leave);
  vSemaphoreDelete(r.left);
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
  printf("QUERY_STREAM_SPACE used %" PRIu32 " -> %" PRIu32 " -> %" PRIu32 " -> %" PRIu32 " KB, usable %" PRIu32
         " KB while read, %" PRIu32 " KB after\n",
         used[0] / 1024, used[1] / 1024, used[2] / 1024, used[3] / 1024, held / 1024, released / 1024);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(full);
  TEST_ASSERT_LESS_THAN_UINT32(used[0], used[1]);
  TEST_ASSERT_LESS_THAN_UINT32_MESSAGE(enough, held, "the reader does not hold the cleared space: nothing tested");
  TEST_ASSERT_EQUAL_UINT32_MESSAGE(used[1], used[3], "more history was cleared while a reader held the space");
  TEST_ASSERT_GREATER_OR_EQUAL_UINT32(enough, released);
  TEST_ASSERT_EQUAL_UINT32(used[1], after);
}

static volatile int64_t s_insert_began;  // of the insert that is running; 0: none
static volatile bool s_reader_ended;
static void slow_reader_ends(void *arg) {
  // When an insert has been waiting for a while.
  reader_t *r = arg;
  while (!s_insert_began || esp_timer_get_time() - s_insert_began < 2500000) vTaskDelay(pdMS_TO_TICKS(20));
  s_reader_ended = true;
  xSemaphoreGive(r->leave);
  vTaskDelete(NULL);
}
TEST_CASE("query stream: an insert waits for a reader instead of dropping more history",
          "[query_stream][query_stream_wait]") {
  // As above, but the inserts go on until there is no room. A page dropped now
  // cannot be used before the reader has left: dropping one after the other would
  // cost the history and not help the insert. It is stored then. (A query does
  // not hold pages that long; other operations may.)
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_db_t *db = timeseries_get_db_handle();
  TEST_ASSERT_TRUE(db->space.drop_oldest);
  atomic_store(&db->compaction_in_progress, true);
  bool ok = true;
  size_t at = 0;
  for (; ok && !tsdb_clear_space_needed(db) && at < 200000; at += 500)
    ok = insert_run("full", T0 + at * MINUTE, MINUTE, 500, at);
  atomic_store(&db->compaction_in_progress, false);
  ok = ok && timeseries_compact_sync();
  for (; ok && !tsdb_clear_space_needed(db) && at < 900000; at += 500) {
    ok = insert_run("full", T0 + at * MINUTE, MINUTE, 500, at);
    while (atomic_load(&db->compaction_in_progress)) vTaskDelay(1);
  }

  reader_t r = {.db = db, .entered = xSemaphoreCreateBinary(), .leave = xSemaphoreCreateBinary(),
                .left = xSemaphoreCreateBinary()};
  TEST_ASSERT_TRUE(r.entered && r.leave && r.left);
  TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(reader_task, "stream_reader", 4096, &r, tskIDLE_PRIORITY + 1, NULL));
  xSemaphoreTake(r.entered, portMAX_DELAY);
  uint64_t lo = 0, hi = 0;
  uint32_t before = 0, after = 0;
  ok = ok && timeseries_get_timestamp_range("full", &lo, &hi, &before);
  s_insert_began = 0;
  s_reader_ended = false;
  TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(slow_reader_ends, "stream_ender", 4096, &r, tskIDLE_PRIORITY + 1, NULL));
  int accepted = 0;
  int64_t longest = 0;
  while (ok && !s_reader_ended && accepted < 400) {
    const int64_t start = esp_timer_get_time();
    s_insert_began = start;
    ok = insert_run("full", T0 + at * MINUTE, MINUTE, 500, at);
    const int64_t took = esp_timer_get_time() - start;
    accepted += ok;
    at += 500;
    if (took > longest) longest = took;
  }
  xSemaphoreTake(r.left, portMAX_DELAY);
  while (atomic_load(&db->compaction_in_progress)) vTaskDelay(1);
  ok = ok && timeseries_get_timestamp_range("full", &lo, &hi, &after);
  const bool works_again = insert_run("full", T0 + at * MINUTE, MINUTE, 500, at);
  while (atomic_load(&db->compaction_in_progress)) vTaskDelay(1);
  vSemaphoreDelete(r.entered);
  vSemaphoreDelete(r.leave);
  vSemaphoreDelete(r.left);
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
  printf("QUERY_STREAM_WAIT %" PRIu32 " -> %" PRIu32 " points, %d inserts accepted, longest %d ms\n", before, after,
         accepted, (int)(longest / 1000));
  TEST_ASSERT_TRUE_MESSAGE(ok, "an insert was refused");
  TEST_ASSERT_LESS_THAN_MESSAGE(400, accepted, "no insert had to wait: nothing tested");
  TEST_ASSERT_TRUE_MESSAGE(works_again, "inserts still fail after the query");
  TEST_ASSERT_GREATER_THAN_UINT32_MESSAGE(before / 10 * 9, after, "history was dropped while a query held the space");
}
