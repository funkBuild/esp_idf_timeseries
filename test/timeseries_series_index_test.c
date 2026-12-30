/**
 * @file timeseries_series_index_test.c
 * @brief Index entries (field lists and tag index) that name many series.
 *
 * An index entry lists the 16-byte IDs of the series under one key. The IDs
 * of a key are spread over several entries of bounded size, so any number of
 * series can share a tag value or a field. These tests check the writer, every
 * reader, delete and compaction with such keys, databases written by earlier
 * firmware (one entry of up to 509 IDs per key, and metadata pages without
 * content), and a power cut at each flash program and erase step.
 */
#include "sdkconfig.h"
#include "esp_partition.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "mbedtls/md.h"
#include "timeseries.h"
#include "timeseries_data.h"
#include "timeseries_id_list.h"
#include "timeseries_internal.h"
#include "timeseries_iterator.h"
#include "timeseries_metadata.h"
#include "unity.h"

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern timeseries_db_t *timeseries_get_db_handle(void);

/* Most IDs a new entry holds (timeseries_metadata.c); earlier firmware put up
 * to 509 (one page) into one. */
#define ENTRY_MAX_IDS 250
#define OLD_ENTRY_IDS 509

/* ---- power cut ------------------------------------------------------------
 * The flash programs a write in ascending 32-byte steps and erases sector by
 * sector. After `left` such steps nothing more reaches the flash until power
 * is back, so what a restart then finds is what a cut at that step leaves.
 * Called by the write and erase wraps (eleventh and tenth pass tests). */
#define POWER_STEP_BYTES 32u
static struct {
  volatile bool armed, cut;
  volatile size_t left, steps;
} s_power;
/* Writes of index entries fail without reaching the flash. */
static volatile bool s_fail_index_writes;
esp_err_t __real_esp_partition_write(const esp_partition_t *, size_t, const void *, size_t);
esp_err_t __real_esp_partition_erase_range(const esp_partition_t *, size_t, size_t);

/* Steps of `total` that still reach the flash. */
static size_t power_take(size_t total) {
  size_t done = s_power.cut ? 0 : total < s_power.left ? total : s_power.left;
  s_power.left -= done;
  s_power.steps += done;
  if (done < total) s_power.cut = true;
  return done;
}
/* A region that is worn out: writes of at least `shortest` bytes, or erases,
 * fail there. And one failure of a write or erase anywhere, the nth from now. */
static struct {
  size_t from, to, shortest;
  bool erases;
  size_t nth, in_a_row, count;
} s_worn;
void tsdb_test_worn_region(size_t from, size_t to, size_t shortest, bool erases) {
  s_worn.from = from;
  s_worn.to = to;
  s_worn.shortest = shortest;
  s_worn.erases = erases;
}
/* 0: no more. Returns whether the failure before happened. */
bool tsdb_test_fail_flash_ops(size_t nth, size_t in_a_row) {
  const bool hit = s_worn.nth && s_worn.count >= s_worn.nth;
  s_worn.nth = nth;
  s_worn.in_a_row = in_a_row;
  s_worn.count = 0;
  return hit;
}
bool tsdb_test_fail_one_flash_op(size_t nth) { return tsdb_test_fail_flash_ops(nth, 1); }
static bool worn(size_t offset, size_t length, bool erase) {
  if (s_worn.nth && ++s_worn.count >= s_worn.nth && s_worn.count < s_worn.nth + s_worn.in_a_row) return true;
  return offset < s_worn.to && offset + length > s_worn.from &&
         (erase ? s_worn.erases : s_worn.shortest && length >= s_worn.shortest);
}
bool tsdb_test_power_write(const esp_partition_t *part, size_t offset, const void *data, size_t length,
                           esp_err_t *err) {
  if (worn(offset, length, false)) {
    // Of several in a row, the first one writes half.
    if (s_worn.in_a_row > 1 && s_worn.count == s_worn.nth) __real_esp_partition_write(part, offset, data, length / 2);
    *err = ESP_FAIL;
    return true;
  }
  const uint8_t *entry = data;
  if (s_fail_index_writes && length > sizeof(timeseries_entry_header_t) && entry[0] == TIMESERIES_DELETE_MARKER_VALID &&
      (entry[1] == TIMESERIES_KEYTYPE_TAGINDEX || entry[1] == TIMESERIES_KEYTYPE_FIELDLISTINDEX)) {
    *err = ESP_FAIL;
    return true;
  }
  if (!s_power.armed) return false;
  size_t first = POWER_STEP_BYTES - offset % POWER_STEP_BYTES;
  if (first > length) first = length;
  size_t steps = (length ? 1 : 0) + (length - first + POWER_STEP_BYTES - 1) / POWER_STEP_BYTES;
  size_t done = power_take(steps);
  size_t bytes = done == steps ? length : done ? first + (done - 1) * POWER_STEP_BYTES : 0;
  if (bytes) __real_esp_partition_write(part, offset, data, bytes);
  *err = done == steps ? ESP_OK : ESP_FAIL;
  return true;
}
bool tsdb_test_power_erase(const esp_partition_t *part, size_t offset, size_t length, esp_err_t *err) {
  if (worn(offset, length, true)) {
    *err = ESP_FAIL;
    return true;
  }
  if (!s_power.armed) return false;
  size_t steps = length / 4096, done = power_take(steps);
  if (done) __real_esp_partition_erase_range(part, offset, done * 4096);
  *err = done == steps ? ESP_OK : ESP_FAIL;
  return true;
}
static void power_arm(size_t steps) {
  s_power.left = steps;
  s_power.steps = 0;
  s_power.cut = false;
  s_power.armed = true;
}
static bool power_back(void) {
  s_power.armed = false;
  return s_power.cut;
}
/* For the tests of other files. */
void tsdb_test_power_arm(size_t steps) { power_arm(steps); }
bool tsdb_test_power_back(size_t *steps) {
  if (steps) *steps = s_power.steps;
  return power_back();
}

/* ---- fixture -------------------------------------------------------------- */
#define SITE "A"

/* Rows of one field, filtered by up to two tags; SIZE_MAX if the query fails. */
static size_t count_rows(const char *measurement, const char *dev, const char *site, const char *field) {
  const char *keys[2], *values[2];
  size_t n = 0;
  if (dev) { keys[n] = "dev"; values[n++] = dev; }
  if (site) { keys[n] = "site"; values[n++] = site; }
  timeseries_query_t q = {.measurement_name = measurement, .tag_keys = keys, .tag_values = values, .num_tags = n,
                          .field_names = &field, .num_fields = 1};
  timeseries_query_result_t r = {0};
  size_t rows = timeseries_query(&q, &r) ? r.num_points : SIZE_MAX;
  timeseries_query_free_result(&r);
  return rows;
}

/* ---- metadata on flash ----------------------------------------------------- */
typedef struct {
  size_t pages;        /* metadata pages */
  size_t live_pages;   /* of these, with a live entry */
  size_t live_entries;
  size_t entries;      /* live entries with the asked key */
  size_t ids;          /* IDs in them */
  size_t distinct;     /* different IDs in them */
  size_t largest;      /* most IDs in any index entry of the database */
} meta_stats_t;

/* `key` is matched without its "<measurement id>:" prefix. */
static meta_stats_t scan_metadata(timeseries_keytype_t type, const char *key) {
  meta_stats_t s = {0};
  timeseries_db_t *db = timeseries_get_db_handle();
  TEST_ASSERT_NOT_NULL(db);
  timeseries_series_id_list_t seen;
  tsdb_series_id_list_init(&seen);
  timeseries_page_iterator_t pages;
  TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
  timeseries_page_header_t page;
  uint32_t offset, size;
  while (timeseries_page_iterator_next(&pages, &page, &offset, &size)) {
    if (page.page_type != TIMESERIES_PAGE_TYPE_METADATA) continue;
    s.pages++;
    bool live = false;
    timeseries_entity_iterator_t it;
    TEST_ASSERT_TRUE(timeseries_entity_iterator_init(db, offset, size, &it));
    TEST_ASSERT_TRUE(timeseries_entity_iterator_buffer(&it));
    timeseries_entry_header_t h;
    while (timeseries_entity_iterator_next(&it, &h)) {
      if (h.delete_marker != TIMESERIES_DELETE_MARKER_VALID) continue;
      live = true;
      s.live_entries++;
      if (h.key_type != TIMESERIES_KEYTYPE_TAGINDEX && h.key_type != TIMESERIES_KEYTYPE_FIELDLISTINDEX) continue;
      size_t n = h.value_len / 16;
      if (n > s.largest) s.largest = n;
      char name[128];
      unsigned char *ids = malloc(h.value_len + 1u);
      TEST_ASSERT_NOT_NULL(ids);
      TEST_ASSERT_TRUE(timeseries_entity_iterator_read_data(&it, &h, name, ids));
      name[h.key_len] = '\0';
      const char *rest = strchr(name, ':');
      if (h.key_type == type && key && rest && strcmp(rest + 1, key) == 0) {
        s.entries++;
        s.ids += n;
        for (size_t i = 0; i < n; i++) {
          bool known = false;
          for (size_t k = 0; k < seen.count && !known; k++) known = !memcmp(seen.ids[k].bytes, ids + i * 16, 16);
          if (!known) TEST_ASSERT_TRUE(tsdb_series_id_list_append(&seen, ids + i * 16));
        }
      }
      free(ids);
    }
    timeseries_entity_iterator_deinit(&it);
    if (live) s.live_pages++;
  }
  s.distinct = seen.count;
  tsdb_series_id_list_free(&seen);
  return s;
}

static void fresh_db(void) {
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
}
static void reopen(void) {
  timeseries_deinit();
  TEST_ASSERT_TRUE(timeseries_init());
}
static void close_db(void) {
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
}

/* ---- tests ------------------------------------------------------------------ */
#if CONFIG_IDF_TARGET_LINUX  // hundreds of series: each of these takes QEMU from ten minutes to hours
static const char *const FIELDS[] = {"temp", "hum", "batt", "rssi", "snr", "co2"};
#define NUM_FIELDS 6

static double value_of(int device, int field, int round) { return device * 100.0 + field * 10.0 + round; }
static uint64_t time_of(int device, int round) { return 1700000000000ULL + round * 600000ULL + device; }

/* One point of the first `fields` fields for one device, tagged dev=<n>,site=A. */
static bool insert_device(const char *measurement, int device, int fields, int round) {
  char dev[16];
  snprintf(dev, sizeof(dev), "%04d", device);
  const char *keys[] = {"dev", "site"}, *values[] = {dev, SITE};
  timeseries_field_value_t v[NUM_FIELDS];
  for (int f = 0; f < fields; f++) {
    v[f].type = TIMESERIES_FIELD_TYPE_FLOAT;
    v[f].data.float_val = value_of(device, f, round);
  }
  uint64_t ts = time_of(device, round);
  timeseries_insert_data_t in = {.measurement_name = measurement, .tag_keys = keys, .tag_values = values,
                                 .num_tags = 2, .field_names = (const char **)FIELDS, .field_values = v,
                                 .num_fields = (size_t)fields, .timestamps_ms = &ts, .num_points = 1};
  return timeseries_insert(&in);
}

static bool insert_history(size_t points) {
  bool ok = true;
  const char *field = "v";
  for (size_t at = 0; ok && at < points; at += 100) {
    uint64_t ts[100];
    timeseries_field_value_t v[100];
    for (size_t i = 0; i < 100; i++) {
      ts[i] = 1600000000000ULL + (at + i) * 1000;
      v[i].type = TIMESERIES_FIELD_TYPE_INT;
      v[i].data.int_val = (int64_t)(at + i);
    }
    timeseries_insert_data_t in = {.measurement_name = "history", .field_names = &field, .field_values = v,
                                   .num_fields = 1, .timestamps_ms = ts, .num_points = 100};
    ok = timeseries_insert(&in);
  }
  return ok;
}

static bool history_intact(size_t points) {
  timeseries_query_t q = {.measurement_name = "history"};
  timeseries_query_result_t r = {0};
  bool ok = timeseries_query(&q, &r) && r.num_points == points;
  for (size_t i = 0; ok && i < points; i++) ok = r.columns[0].values[i].data.int_val == (int64_t)i;
  timeseries_query_free_result(&r);
  return ok;
}

/* True when every field of the device returns its points with their values. */
static bool device_intact(const char *measurement, int device, int first_field, int fields, int rounds) {
  char dev[16];
  snprintf(dev, sizeof(dev), "%04d", device);
  const char *keys[] = {"site", "dev"}, *values[] = {SITE, dev};
  bool ok = true;
  for (int f = first_field; ok && f < fields; f++) {
    const char *field = FIELDS[f];
    timeseries_query_t q = {.measurement_name = measurement, .tag_keys = keys, .tag_values = values, .num_tags = 2,
                            .field_names = &field, .num_fields = 1};
    timeseries_query_result_t r = {0};
    ok = timeseries_query(&q, &r) && r.num_points == (size_t)rounds;
    for (int i = 0; ok && i < rounds; i++)
      ok = r.timestamps[i] == time_of(device, i) && r.columns[0].values[i].data.float_val == value_of(device, f, i);
    timeseries_query_free_result(&r);
  }
  return ok;
}

/* The number of points of a field by a roll-up over everything. */
static int64_t count_rollup(const char *measurement, const char *site, const char *field) {
  const char *key = "site";
  timeseries_query_t q = {.measurement_name = measurement, .tag_keys = &key, .tag_values = &site,
                          .num_tags = site ? 1 : 0, .field_names = &field, .num_fields = 1,
                          .rollup_interval = UINT32_MAX, .aggregate_method = TSDB_AGGREGATION_COUNT};
  timeseries_query_result_t r = {0};
  int64_t total = -1;
  if (timeseries_query(&q, &r)) {
    total = 0;
    for (size_t i = 0; i < r.num_points; i++) total += r.columns[0].values[i].data.int_val;
  }
  timeseries_query_free_result(&r);
  return total;
}

TEST_CASE("series index: more series share a tag value than fit in one page", "[series_index][series_index_many]") {
  // 100 devices with 6 fields: 600 series under site=A. One entry can name
  // 509. Each insert of a series that could not be indexed used to add an
  // empty metadata page, until the partition held nothing else.
  enum { DEVICES = 100, ROUNDS = 40 };
  fresh_db();
  TEST_ASSERT_TRUE(insert_history(2000));
  int failed = 0, first_failed = -1;
  for (int r = 0; r < ROUNDS && failed < 48; r++) {  // three rounds show the pages piling up
    for (int d = 0; d < DEVICES; d++) {
      if (!insert_device("sensors", d, NUM_FIELDS, r) && failed++ == 0) first_failed = r * DEVICES + d;
    }
  }
  meta_stats_t tag = scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, "site:" SITE);
  printf("SERIES_INDEX failed=%d first=%d metadata_pages=%zu entries=%zu ids=%zu distinct=%zu largest=%zu\n", failed,
         first_failed, tag.pages, tag.entries, tag.ids, tag.distinct, tag.largest);
  TEST_ASSERT_EQUAL_MESSAGE(0, failed, "inserts of new series failed");
  TEST_ASSERT_LESS_OR_EQUAL_MESSAGE(10, tag.pages, "metadata pages were left behind");
  TEST_ASSERT_EQUAL(DEVICES * NUM_FIELDS, tag.distinct);
  TEST_ASSERT_EQUAL_MESSAGE(tag.distinct, tag.ids, "a series is listed twice");
  TEST_ASSERT_LESS_OR_EQUAL(ENTRY_MAX_IDS, tag.largest);
  for (int pass = 0; pass < 2; pass++) {
    TEST_ASSERT_TRUE_MESSAGE(history_intact(2000), "other data was dropped");
    TEST_ASSERT_EQUAL(DEVICES * ROUNDS, count_rows("sensors", NULL, SITE, "temp"));
    TEST_ASSERT_EQUAL(DEVICES * ROUNDS, count_rows("sensors", NULL, NULL, "co2"));
    TEST_ASSERT_EQUAL_INT64(DEVICES * ROUNDS, count_rollup("sensors", SITE, "hum"));
    TEST_ASSERT_EQUAL_INT64(DEVICES * ROUNDS, count_rollup("sensors", NULL, "snr"));
    for (int d = 0; d < DEVICES; d += 9) TEST_ASSERT_TRUE(device_intact("sensors", d, 0, NUM_FIELDS, ROUNDS));
    uint64_t lo = 0, hi = 0;
    uint32_t points = 0;
    TEST_ASSERT_TRUE(timeseries_get_timestamp_range("sensors", &lo, &hi, &points));
    TEST_ASSERT_EQUAL_UINT64(time_of(0, 0), lo);
    TEST_ASSERT_EQUAL_UINT64(time_of(DEVICES - 1, ROUNDS - 1), hi);
    TEST_ASSERT_EQUAL_UINT32(DEVICES * ROUNDS * NUM_FIELDS, points);
    tsdb_tag_pair_t *tags = NULL;
    size_t num_tags = 0;
    TEST_ASSERT_TRUE(timeseries_get_tags_for_measurement("sensors", &tags, &num_tags));
    TEST_ASSERT_EQUAL_MESSAGE(DEVICES + 1, num_tags, "a tag is listed twice or missing");
    for (size_t i = 0; i < num_tags; i++) {
      free(tags[i].key);
      free(tags[i].val);
    }
    free(tags);
    char **fields = NULL;
    size_t num_fields = 0;
    TEST_ASSERT_TRUE(timeseries_get_fields_for_measurement("sensors", &fields, &num_fields));
    TEST_ASSERT_EQUAL_MESSAGE(NUM_FIELDS, num_fields, "a field is listed twice or missing");
    for (size_t i = 0; i < num_fields; i++) free(fields[i]);
    free(fields);
    if (pass == 0) {
      TEST_ASSERT_TRUE(timeseries_compact_force_sync());
      reopen();
    }
  }
  // Every series is known: writing them again changes no metadata.
  size_t live_before = scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, NULL).live_entries;
  for (int d = 0; d < DEVICES; d++) TEST_ASSERT_TRUE(insert_device("sensors", d, NUM_FIELDS, ROUNDS));
  TEST_ASSERT_EQUAL(live_before, scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, NULL).live_entries);
  close_db();
}

TEST_CASE("series index: delete with several entries per key", "[series_index][series_index_delete]") {
  enum { DEVICES = 300, LAST = 2 };  // 300 series per field, 600 under site=A
  fresh_db();
  TEST_ASSERT_TRUE(insert_history(500));
  for (int d = 0; d < DEVICES; d++) {
    TEST_ASSERT_TRUE(insert_device("sensors", d, LAST, 0));
    TEST_ASSERT_TRUE(insert_device("other", d, 1, 0));
  }
  TEST_ASSERT_GREATER_THAN(1, scan_metadata(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "temp").entries);
  TEST_ASSERT_TRUE(timeseries_delete_measurement_and_field("sensors", "temp"));
  for (int pass = 0; pass < 2; pass++) {
    TEST_ASSERT_EQUAL(0, count_rows("sensors", NULL, SITE, "temp"));
    TEST_ASSERT_EQUAL(0, count_rows("sensors", NULL, NULL, "temp"));
    TEST_ASSERT_EQUAL(DEVICES, count_rows("sensors", NULL, SITE, "hum"));
    TEST_ASSERT_EQUAL(DEVICES, count_rows("sensors", NULL, NULL, "hum"));
    TEST_ASSERT_EQUAL(DEVICES, count_rows("other", NULL, SITE, "temp"));
    for (int d = 0; d < DEVICES; d += 7) TEST_ASSERT_TRUE(device_intact("sensors", d, 1, LAST, 1));
    if (pass == 0) reopen();
  }
  // A deleted series is indexed again by its next insert, and only its new point is there.
  TEST_ASSERT_TRUE(insert_device("sensors", 5, LAST, 1));
  TEST_ASSERT_EQUAL(1, count_rows("sensors", NULL, SITE, "temp"));
  TEST_ASSERT_EQUAL(DEVICES + 1, count_rows("sensors", NULL, SITE, "hum"));

  TEST_ASSERT_TRUE(timeseries_delete_measurement("sensors"));
  for (int pass = 0; pass < 2; pass++) {
    TEST_ASSERT_EQUAL(0, count_rows("sensors", NULL, SITE, "hum"));
    TEST_ASSERT_EQUAL(DEVICES, count_rows("other", NULL, SITE, "temp"));
    TEST_ASSERT_TRUE(history_intact(500));
    if (pass == 0) reopen();
  }
  TEST_ASSERT_TRUE(timeseries_delete_measurement("other"));
  // Left: "history" with its measurement, field list and type entries.
  TEST_ASSERT_EQUAL(3, scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, NULL).live_entries);
  reopen();
  TEST_ASSERT_EQUAL_MESSAGE(1, scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, NULL).pages,
                            "metadata pages without content were not given back");
  TEST_ASSERT_TRUE(history_intact(500));
  close_db();
}

TEST_CASE("series index: deleting a field that thousands of entries name completes",
          "[series_index][series_index_delete_many]") {
  // Taking a series out of its tag entries rewrites them, which moves metadata
  // pages again and again. The delete must go on as long as it gets further.
  enum { DEVICES = 650, USED = NUM_FIELDS };
  fresh_db();
  timeseries_db_t *db = timeseries_get_db_handle();
  // No background compaction meanwhile: it would hold on to the space of every
  // metadata page that moves while it runs, and here thousands do.
  atomic_store(&db->compaction_in_progress, true);
  int failed = 0;
  for (int d = 0; d < DEVICES; d++) failed += !insert_device("sensors", d, USED, 0);
  atomic_store(&db->compaction_in_progress, false);
  TEST_ASSERT_EQUAL(0, failed);
  uint32_t moves = db->metadata_page_gen;
  bool deleted = timeseries_delete_measurement_and_field("sensors", FIELDS[0]);
  moves = db->metadata_page_gen - moves;
  printf("SERIES_INDEX_DELETE_MANY page moves=%" PRIu32 "\n", moves);
  TEST_ASSERT_TRUE_MESSAGE(deleted, "delete gave up");
  TEST_ASSERT_GREATER_THAN_MESSAGE(16, moves, "too few page moves to test anything");
  TEST_ASSERT_EQUAL(0, scan_metadata(TIMESERIES_KEYTYPE_FIELDLISTINDEX, FIELDS[0]).entries);
  TEST_ASSERT_EQUAL(DEVICES * (USED - 1), scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, "site:" SITE).ids);
  TEST_ASSERT_EQUAL(0, count_rows("sensors", NULL, SITE, FIELDS[0]));
  TEST_ASSERT_EQUAL(DEVICES, count_rows("sensors", NULL, SITE, FIELDS[1]));
  close_db();
}
#endif

static const char *const ORDER_KEYS[] = {"a", "b", "c"}, *const ORDER_VALUES[] = {"1", "2", "3"};
/* One point of field "v" with the tags a, b and c in the given order. */
static bool insert_permuted(const int order[3], uint64_t ts, double value) {
  const char *keys[3], *values[3], *field = "v";
  for (int i = 0; i < 3; i++) {
    keys[i] = ORDER_KEYS[order[i]];
    values[i] = ORDER_VALUES[order[i]];
  }
  timeseries_field_value_t v = {.type = TIMESERIES_FIELD_TYPE_FLOAT, .data.float_val = value};
  timeseries_insert_data_t in = {.measurement_name = "orders", .tag_keys = keys, .tag_values = values, .num_tags = 3,
                                 .field_names = &field, .field_values = &v, .num_fields = 1, .timestamps_ms = &ts,
                                 .num_points = 1};
  return timeseries_insert(&in);
}
static bool orders_intact(size_t points) {
  // Whatever tags are asked for, and in whatever order.
  static const char *const names[][3] = {{0}, {"b"}, {"c", "a"}, {"a", "c"}, {"b", "c", "a"}, {"c", "b", "a"}};
  static const char *const contents[][3] = {{0}, {"2"}, {"3", "1"}, {"1", "3"}, {"2", "3", "1"}, {"3", "2", "1"}};
  static const size_t counts[] = {0, 1, 2, 2, 3, 3};
  bool ok = true;
  for (size_t i = 0; ok && i < 6; i++) {
    timeseries_query_t q = {.measurement_name = "orders", .tag_keys = (const char **)names[i],
                            .tag_values = (const char **)contents[i], .num_tags = counts[i]};
    timeseries_query_result_t r = {0};
    ok = timeseries_query(&q, &r) && r.num_points == points;
    for (size_t p = 0; ok && p < points; p++)
      ok = r.timestamps[p] == 1000 + p && r.columns[0].values[p].data.float_val == (double)p;
    timeseries_query_free_result(&r);
  }
  return ok;
}

/* Registers a series and stores one point under a given measurement ID, as
 * earlier firmware did: without looking whether the tags are stored already. */
static bool store_directly(const char *measurement, uint32_t id, const char **keys, const char **values, size_t tags,
                           const char *field, uint64_t ts, double value) {
  timeseries_db_t *db = timeseries_get_db_handle();
  char name[160];
  size_t used = (size_t)snprintf(name, sizeof(name), "%s", measurement);
  for (size_t t = 0; t < tags; t++)
    used += (size_t)snprintf(name + used, sizeof(name) - used, ":%s:%s", keys[t], values[t]);
  used += (size_t)snprintf(name + used, sizeof(name) - used, ":%s", field);
  unsigned char series[16];
  timeseries_field_value_t v = {.type = TIMESERIES_FIELD_TYPE_FLOAT, .data.float_val = value};
  if (mbedtls_md(mbedtls_md_info_from_type(MBEDTLS_MD_MD5), (const unsigned char *)name, used, series) != 0) return false;
  TEST_ASSERT_TRUE(xSemaphoreTake(db->flash_write_mutex, portMAX_DELAY) == pdTRUE);
  bool ok = tsdb_index_field_for_series(db, id, field, series) &&
            tsdb_ensure_series_type_in_metadata(db, series, v.type) &&
            tsdb_index_tags_for_series(db, id, keys, values, tags, series);
  xSemaphoreGive(db->flash_write_mutex);
  return ok && tsdb_append_multiple_points(db, series, &ts, &v, 1);
}
static uint32_t id_of(const char *measurement) {
  uint32_t id = 0;
  timeseries_db_t *db = timeseries_get_db_handle();
  TEST_ASSERT_TRUE(xSemaphoreTake(db->flash_write_mutex, portMAX_DELAY) == pdTRUE);
  const bool ok = tsdb_find_measurement_id(db, measurement, &id) || tsdb_create_measurement_id(db, measurement, &id);
  xSemaphoreGive(db->flash_write_mutex);
  TEST_ASSERT_TRUE(ok);
  return id;
}
static bool store_permuted(const int order[3], uint64_t ts, double value) {
  const char *k[3], *v[3];
  for (int i = 0; i < 3; i++) {
    k[i] = ORDER_KEYS[order[i]];
    v[i] = ORDER_VALUES[order[i]];
  }
  return store_directly("orders", id_of("orders"), k, v, 3, "v", ts, value);
}

TEST_CASE("series index: series stored under other tag orders stay readable and are deleted",
          "[series_index][series_index_tag_order]") {
  // Scripts used to store the same tags in an order that changed with each
  // start, and each order was a series of its own.
  static const int orders[6][3] = {{0, 1, 2}, {2, 1, 0}, {1, 0, 2}, {0, 2, 1}, {2, 0, 1}, {1, 2, 0}};
  fresh_db();
  size_t points = 0;
  for (int o = 5; o >= 0; o--)
    for (int i = 0; i < 4; i++, points++)
      TEST_ASSERT_TRUE(store_permuted(orders[o], 1000 + points, (double)points));
  TEST_ASSERT_EQUAL(6, scan_metadata(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "v").ids);
  TEST_ASSERT_TRUE(orders_intact(points));
  // The sorted order goes on as one series.
  for (int i = 0; i < 20; i++, points++) TEST_ASSERT_TRUE(insert_permuted(orders[0], 1000 + points, (double)points));
  TEST_ASSERT_EQUAL(6, scan_metadata(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "v").ids);
  TEST_ASSERT_TRUE(timeseries_compact_force_sync());
  reopen();
  TEST_ASSERT_TRUE(orders_intact(points));
  TEST_ASSERT_TRUE(timeseries_delete_measurement_and_field("orders", "v"));
  TEST_ASSERT_TRUE(orders_intact(0));
  TEST_ASSERT_EQUAL(0, scan_metadata(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "v").ids);

  for (int o = 0; o < 6; o++) TEST_ASSERT_TRUE(store_permuted(orders[o], 1000 + o, o));
  TEST_ASSERT_TRUE(orders_intact(6));
  TEST_ASSERT_TRUE(timeseries_delete_measurement("orders"));
  reopen();
  TEST_ASSERT_TRUE(orders_intact(0));
  TEST_ASSERT_EQUAL(0, scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, "b:2").ids);
  close_db();
}

TEST_CASE("series index: a stored series goes on whatever the order of its tags",
          "[series_index][series_index_any_order]") {
  // As above, then sorted tags after an update: no series is added, and a
  // point rewritten at its time replaces the stored one.
  static const int sorted[3] = {0, 1, 2}, stored_a[3] = {2, 0, 1}, stored_b[3] = {1, 2, 0};
  fresh_db();
  TEST_ASSERT_TRUE(store_permuted(stored_a, 1000, 0));
  size_t metadata = scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, NULL).live_entries;
  for (int round = 0; round < 3; round++) {
    TEST_ASSERT_TRUE(insert_permuted(sorted, 1001 + (uint64_t)round, 1 + round));
    reopen();  // nothing is cached
  }
  TEST_ASSERT_TRUE(insert_permuted(stored_b, 1003, 3));
  TEST_ASSERT_TRUE(orders_intact(4));
  TEST_ASSERT_EQUAL(1, scan_metadata(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "v").ids);
  TEST_ASSERT_EQUAL(metadata, scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, NULL).live_entries);

  // Two stored orders: always the same one is continued.
  TEST_ASSERT_TRUE(store_permuted(stored_b, 1004, 4));
  for (int round = 0; round < 4; round++) {
    reopen();
    TEST_ASSERT_TRUE(insert_permuted(sorted, 1005, 5));
  }
  TEST_ASSERT_TRUE(orders_intact(6));
  TEST_ASSERT_EQUAL(2, scan_metadata(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "v").ids);

  // A series with one tag more, or with fewer, is another one, and so is one of
  // another field.
  const char *more_keys[] = {"a", "b", "c", "d"}, *more_values[] = {"1", "2", "3", "4"};
  TEST_ASSERT_TRUE(store_directly("orders", id_of("orders"), more_keys, more_values, 4, "w", 1000, 7));
  const char *keys[] = {"c", "a"}, *values[] = {"3", "1"}, *field = "w";
  uint64_t ts = 1000;
  timeseries_field_value_t v = {.type = TIMESERIES_FIELD_TYPE_FLOAT, .data.float_val = 8};
  timeseries_insert_data_t in = {.measurement_name = "orders", .tag_keys = keys, .tag_values = values, .num_tags = 2,
                                 .field_names = &field, .field_values = &v, .num_fields = 1, .timestamps_ms = &ts,
                                 .num_points = 1};
  TEST_ASSERT_TRUE(timeseries_insert(&in));
  TEST_ASSERT_EQUAL(2, scan_metadata(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "w").ids);
  // One type for the same tags, as always: points of another are refused in
  // any order, and do not start a series that would take the place of this one.
  field = "v";
  in.tag_keys = more_keys;
  in.tag_values = more_values;
  in.num_tags = 3;
  for (int round = 0; round < 2; round++) {
    v = (timeseries_field_value_t){.type = TIMESERIES_FIELD_TYPE_INT, .data.int_val = 9};
    TEST_ASSERT_FALSE(timeseries_insert(&in));
    TEST_ASSERT_TRUE(insert_permuted(sorted, 1005, 5));
    reopen();
  }
  TEST_ASSERT_TRUE(orders_intact(6) || count_rows("orders", NULL, NULL, "v") == 6);
  TEST_ASSERT_EQUAL(2, scan_metadata(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "v").ids);
  close_db();
}

TEST_CASE("series index: a series with six tags goes on whatever their order", "[series_index][series_index_six_tags]") {
  static const char *keys[] = {"a", "b", "c", "d", "e", "f"}, *values[] = {"1", "2", "3", "4", "5", "6"};
  static const uint8_t orders[][6] = {{5, 4, 3, 2, 1, 0}, {2, 5, 0, 3, 1, 4}, {0, 1, 2, 3, 4, 5}, {1, 0, 3, 2, 5, 4}};
  fresh_db();
  TEST_ASSERT_TRUE(store_directly("orders", id_of("orders"), keys, values, 6, "v", 1000, 0));
  for (int i = 0; i < 4; i++) {
    const char *k[6], *v[6], *field = "v";
    for (int t = 0; t < 6; t++) {
      k[t] = keys[orders[i][t]];
      v[t] = values[orders[i][t]];
    }
    uint64_t ts = 1001 + (uint64_t)i;
    timeseries_field_value_t value = {.type = TIMESERIES_FIELD_TYPE_FLOAT, .data.float_val = 1 + i};
    timeseries_insert_data_t in = {.measurement_name = "orders", .tag_keys = k, .tag_values = v, .num_tags = 6,
                                   .field_names = &field, .field_values = &value, .num_fields = 1,
                                   .timestamps_ms = &ts, .num_points = 1};
    TEST_ASSERT_TRUE(timeseries_insert(&in));
    reopen();
  }
  TEST_ASSERT_TRUE(orders_intact(5));
  TEST_ASSERT_EQUAL(1, scan_metadata(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "v").ids);
  close_db();
}

TEST_CASE("series index: a series that lacks some of its tags is not continued in another order",
          "[series_index][series_index_order_part]") {
  // As a power cut under earlier firmware leaves one: in the list of its field
  // and of one tag, with a type. Its points could not be found by the others.
  static const int sorted[3] = {0, 1, 2};
  fresh_db();
  const uint32_t id = id_of("orders");
  const char *keys[] = {"c", "b", "a"}, *values[] = {"3", "2", "1"};
  // Other series with the same tags, so that no list is empty or the shortest.
  TEST_ASSERT_TRUE(store_directly("orders", id, keys, values, 3, "w", 1, 0));
  TEST_ASSERT_TRUE(store_directly("orders", id, keys, values, 3, "x", 1, 0));
  timeseries_db_t *db = timeseries_get_db_handle();
  unsigned char series[16];
  const char name[] = "orders:c:3:b:2:a:1:v";
  TEST_ASSERT_EQUAL(0, mbedtls_md(mbedtls_md_info_from_type(MBEDTLS_MD_MD5), (const unsigned char *)name,
                                  sizeof(name) - 1, series));
  TEST_ASSERT_TRUE(xSemaphoreTake(db->flash_write_mutex, portMAX_DELAY) == pdTRUE);
  const bool built = tsdb_index_field_for_series(db, id, "v", series) &&
                     tsdb_ensure_series_type_in_metadata(db, series, TIMESERIES_FIELD_TYPE_FLOAT) &&
                     tsdb_index_tags_for_series(db, id, keys, values, 1, series);
  xSemaphoreGive(db->flash_write_mutex);
  TEST_ASSERT_TRUE(built);
  reopen();
  for (int i = 0; i < 3; i++) TEST_ASSERT_TRUE(insert_permuted(sorted, 1000 + (uint64_t)i, i));
  for (int t = 0; t < 3; t++) {
    const char *field = "v";
    timeseries_query_t q = {.measurement_name = "orders", .tag_keys = &keys[t], .tag_values = &values[t], .num_tags = 1,
                            .field_names = &field, .num_fields = 1};
    timeseries_query_result_t r = {0};
    TEST_ASSERT_TRUE(timeseries_query(&q, &r));
    TEST_ASSERT_EQUAL_MESSAGE(3, r.num_points, "points cannot be found by one of their tags");
    timeseries_query_free_result(&r);
  }
  close_db();
}

#if CONFIG_IDF_TARGET_LINUX  // the same, or with faults that only the host can inject
/* The metadata page without entries that was created last, or UINT32_MAX. */
static uint32_t blank_metadata_page(timeseries_db_t *db) {
  timeseries_page_iterator_t pages;
  TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
  timeseries_page_header_t page;
  uint32_t offset, size, found = UINT32_MAX, newest = 0;
  while (timeseries_page_iterator_next(&pages, &page, &offset, &size)) {
    uint8_t first = 0;
    if (page.page_type == TIMESERIES_PAGE_TYPE_METADATA && page.sequence_num >= newest &&
        esp_partition_read(db->partition, offset + sizeof(page) + 1, &first, 1) == ESP_OK && first == 0xFF) {
      found = offset;
      newest = page.sequence_num;
    }
  }
  return found;
}

/* Merge every entry of a key into one, on a page of its own: the layout of
 * earlier firmware. */
static void merge_entries_as_earlier_firmware(timeseries_keytype_t type, const char *key) {
  timeseries_db_t *db = timeseries_get_db_handle();
  char full[128] = "";
  unsigned char *ids = malloc(OLD_ENTRY_IDS * 16);
  TEST_ASSERT_NOT_NULL(ids);
  size_t n = 0;
  TEST_ASSERT_TRUE(xSemaphoreTake(db->flash_write_mutex, portMAX_DELAY) == pdTRUE);
  timeseries_page_iterator_t pages;
  TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
  timeseries_page_header_t page;
  uint32_t offset, size;
  while (timeseries_page_iterator_next(&pages, &page, &offset, &size)) {
    if (page.page_type != TIMESERIES_PAGE_TYPE_METADATA) continue;
    timeseries_entity_iterator_t it;
    TEST_ASSERT_TRUE(timeseries_entity_iterator_init(db, offset, size, &it));
    timeseries_entry_header_t h;
    while (timeseries_entity_iterator_next(&it, &h)) {
      if (h.delete_marker != TIMESERIES_DELETE_MARKER_VALID || h.key_type != type) continue;
      char name[128];
      TEST_ASSERT_TRUE(timeseries_entity_iterator_read_data(&it, &h, name, NULL));
      name[h.key_len] = '\0';
      const char *rest = strchr(name, ':');
      if (!rest || strcmp(rest + 1, key) != 0) continue;
      strcpy(full, name);
      TEST_ASSERT_LESS_OR_EQUAL(OLD_ENTRY_IDS, n + h.value_len / 16);
      TEST_ASSERT_TRUE(timeseries_entity_iterator_read_data(&it, &h, NULL, ids + n * 16));
      n += h.value_len / 16;
      TEST_ASSERT_TRUE(tsdb_soft_delete_entry(db, offset, it.current_entry_offset));
    }
    timeseries_entity_iterator_deinit(&it);
  }
  TEST_ASSERT_TRUE(timeseries_metadata_create_page(db));
  uint32_t blank = blank_metadata_page(db);
  TEST_ASSERT_NOT_EQUAL(UINT32_MAX, blank);
  timeseries_entry_header_t h = {.delete_marker = TIMESERIES_DELETE_MARKER_VALID, .key_type = type,
                                 .key_len = (uint16_t)strlen(full), .value_len = (uint16_t)(n * 16)};
  size_t length = sizeof(h) + h.key_len + h.value_len;
  uint8_t *entry = malloc(length);
  TEST_ASSERT_NOT_NULL(entry);
  memcpy(entry, &h, sizeof(h));
  memcpy(entry + sizeof(h), full, h.key_len);
  memcpy(entry + sizeof(h) + h.key_len, ids, h.value_len);
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_write(db->partition, blank + sizeof(page), entry, length));
  xSemaphoreGive(db->flash_write_mutex);
  free(entry);
  free(ids);
}

TEST_CASE("series index: a full entry of earlier firmware is kept and extended by another",
          "[series_index][series_index_old_layout]") {
  enum { MORE = 40 };
  fresh_db();
  TEST_ASSERT_TRUE(insert_history(500));
  for (int d = 0; d < OLD_ENTRY_IDS; d++) TEST_ASSERT_TRUE(insert_device("sensors", d, 1, 0));
  merge_entries_as_earlier_firmware(TIMESERIES_KEYTYPE_TAGINDEX, "site:" SITE);
  merge_entries_as_earlier_firmware(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "temp");
  reopen();
  meta_stats_t tag = scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, "site:" SITE);
  TEST_ASSERT_EQUAL(1, tag.entries);
  TEST_ASSERT_EQUAL(OLD_ENTRY_IDS, tag.distinct);
  size_t pages_before = tag.pages;
  TEST_ASSERT_EQUAL(OLD_ENTRY_IDS, count_rows("sensors", NULL, SITE, "temp"));

  int failed = 0;
  for (int r = 0; r < 3; r++)
    for (int d = OLD_ENTRY_IDS; d < OLD_ENTRY_IDS + MORE; d++) failed += !insert_device("sensors", d, 1, r);
  tag = scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, "site:" SITE);
  meta_stats_t list = scan_metadata(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "temp");
  TEST_ASSERT_EQUAL_MESSAGE(0, failed, "inserts of new series failed");
  TEST_ASSERT_LESS_OR_EQUAL(pages_before + 2, tag.pages);
  TEST_ASSERT_EQUAL(2, tag.entries);
  TEST_ASSERT_EQUAL(2, list.entries);
  TEST_ASSERT_EQUAL_MESSAGE(OLD_ENTRY_IDS, tag.largest, "the entry of earlier firmware was rewritten");
  TEST_ASSERT_EQUAL(OLD_ENTRY_IDS + MORE, tag.ids);
  TEST_ASSERT_EQUAL(OLD_ENTRY_IDS + MORE, list.ids);
  // Series named by the old entry are found there and not indexed again.
  for (int d = 0; d < OLD_ENTRY_IDS; d += 50) TEST_ASSERT_TRUE(insert_device("sensors", d, 1, 1));
  TEST_ASSERT_EQUAL(OLD_ENTRY_IDS + MORE, scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, "site:" SITE).ids);
  for (int d = OLD_ENTRY_IDS; d < OLD_ENTRY_IDS + MORE; d++) TEST_ASSERT_TRUE(device_intact("sensors", d, 0, 1, 3));

  // Deleting one of them rewrites its list without it, beside the others.
  TEST_ASSERT_TRUE(timeseries_delete_measurement("sensors"));
  reopen();
  TEST_ASSERT_EQUAL(0, count_rows("sensors", NULL, SITE, "temp"));
  TEST_ASSERT_EQUAL(3, scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, NULL).live_entries);
  TEST_ASSERT_TRUE(history_intact(500));
  close_db();
}

TEST_CASE("series index: metadata pages without content are given back at start-up",
          "[series_index][series_index_reclaim]") {
  // What earlier firmware leaves of a database with too many series under one
  // key: the space is taken by empty metadata pages, and no insert works.
  fresh_db();
  TEST_ASSERT_TRUE(insert_history(500));
  TEST_ASSERT_TRUE(insert_device("sensors", 1, NUM_FIELDS, 0));
  timeseries_db_t *db = timeseries_get_db_handle();
  TEST_ASSERT_TRUE(xSemaphoreTake(db->flash_write_mutex, portMAX_DELAY) == pdTRUE);
  size_t created = 0;
  while (timeseries_metadata_create_page(db)) created++;
  xSemaphoreGive(db->flash_write_mutex);
  meta_stats_t before = scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, "site:" SITE);
  TEST_ASSERT_GREATER_THAN(200, created);
  TEST_ASSERT_GREATER_THAN(created, before.pages);
  TEST_ASSERT_EQUAL(1, before.live_pages);

  // One of them holds only deleted entries, one a cut-short entry header: the
  // second may hide something a reader cannot see, so it stays.
  uint32_t page = blank_metadata_page(db);
  const uint8_t deleted[] = {TIMESERIES_DELETE_MARKER_DELETED, TIMESERIES_KEYTYPE_MEASUREMENT, 1, 0, 4, 0,
                             'x', 9, 0, 0, 0, 0xFF};
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_write(db->partition, page + sizeof(timeseries_page_header_t), deleted,
                                               sizeof(deleted)));
  page = blank_metadata_page(db);
  const uint8_t torn[] = {0xFF, TIMESERIES_KEYTYPE_TAGINDEX, 0xFF, 0x7F, 0xFF, 0xFF};
  TEST_ASSERT_EQUAL(ESP_OK,
                    esp_partition_write(db->partition, page + sizeof(timeseries_page_header_t), torn, sizeof(torn)));
  reopen();
  meta_stats_t after = scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, "site:" SITE);
  printf("SERIES_INDEX_RECLAIM pages %zu -> %zu\n", before.pages, after.pages);
  TEST_ASSERT_EQUAL_MESSAGE(2, after.pages, "empty metadata pages were not given back");
  TEST_ASSERT_EQUAL(before.live_entries, after.live_entries);
  TEST_ASSERT_EQUAL(before.ids, after.ids);
  TEST_ASSERT_TRUE(history_intact(500));
  TEST_ASSERT_TRUE(device_intact("sensors", 1, 0, NUM_FIELDS, 1));
  for (int d = 2; d < 40; d++) TEST_ASSERT_TRUE(insert_device("sensors", d, NUM_FIELDS, 0));
  reopen();
  TEST_ASSERT_TRUE(history_intact(500));
  for (int d = 1; d < 40; d++) TEST_ASSERT_TRUE(device_intact("sensors", d, 0, NUM_FIELDS, 1));

  // With nothing live anywhere one page stays, and the database is usable.
  TEST_ASSERT_TRUE(timeseries_clear_all());
  db = timeseries_get_db_handle();
  TEST_ASSERT_TRUE(xSemaphoreTake(db->flash_write_mutex, portMAX_DELAY) == pdTRUE);
  for (int i = 0; i < 5; i++) TEST_ASSERT_TRUE(timeseries_metadata_create_page(db));
  xSemaphoreGive(db->flash_write_mutex);
  reopen();
  TEST_ASSERT_EQUAL(1, scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, NULL).pages);
  TEST_ASSERT_TRUE(insert_history(100));
  reopen();
  TEST_ASSERT_TRUE(history_intact(100));
  close_db();
}

void tsdb_audit_fail_malloc_always(size_t size);
TEST_CASE("series index: no metadata page is added when memory or a flash write fails",
          "[series_index][series_index_oom]") {
  // An entry that cannot be built or written says nothing about room on the
  // pages, and the application repeats the insert again and again.
  enum { DEVICES = 60 };
  fresh_db();
  for (int d = 0; d < DEVICES; d++) TEST_ASSERT_TRUE(insert_device("sensors", d, 1, 0));
  size_t pages = scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, NULL).pages;
  // The longer copy of the field list: header, "1:temp" and one more ID.
  timeseries_db_t *db = timeseries_get_db_handle();
  uint32_t id = 0;
  TEST_ASSERT_TRUE(tsdb_find_measurement_id(db, "sensors", &id));
  char key[32];
  int key_len = snprintf(key, sizeof(key), "%" PRIu32 ":temp", id);
  tsdb_audit_fail_malloc_always(sizeof(timeseries_entry_header_t) + key_len + (DEVICES + 1) * 16);
  int accepted = 0;
  for (int i = 0; i < 5; i++) accepted += insert_device("sensors", DEVICES + i, 1, 0);
  tsdb_audit_fail_malloc_always(0);
  s_fail_index_writes = true;
  for (int i = 0; i < 5; i++) accepted += insert_device("sensors", DEVICES + i, 1, 0);
  s_fail_index_writes = false;
  TEST_ASSERT_EQUAL(0, accepted);
  TEST_ASSERT_EQUAL_MESSAGE(pages, scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, NULL).pages,
                            "failed inserts left metadata pages behind");
  for (int i = 0; i < 5; i++) TEST_ASSERT_TRUE(insert_device("sensors", DEVICES + i, 1, 0));
  TEST_ASSERT_EQUAL(DEVICES + 5, count_rows("sensors", NULL, SITE, "temp"));
  close_db();
}

/* ---- power cut at each step --------------------------------------------------- */
static uint8_t *s_image;
static void image_save(const esp_partition_t *part) {
  s_image = malloc(part->size);
  TEST_ASSERT_NOT_NULL(s_image);
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_read(part, 0, s_image, part->size));
}
static void image_restore(const esp_partition_t *part) {
  static uint8_t sector[4096];
  for (size_t at = 0; at < part->size; at += sizeof(sector)) {
    TEST_ASSERT_EQUAL(ESP_OK, esp_partition_read(part, at, sector, sizeof(sector)));
    if (memcmp(sector, s_image + at, sizeof(sector)) == 0) continue;
    TEST_ASSERT_EQUAL(ESP_OK, esp_partition_erase_range(part, at, sizeof(sector)));
    TEST_ASSERT_EQUAL(ESP_OK, esp_partition_write(part, at, s_image + at, sizeof(sector)));
  }
}

/* Devices [from, to) are inserted with the power failing after `steps`;
 * returns how many inserts were acknowledged. */
static int insert_until_cut(int from, int to, size_t steps, bool *cut) {
  TEST_ASSERT_TRUE(timeseries_init());
  power_arm(steps);
  int done = from;
  while (done < to && insert_device("sensors", done, 1, 0)) done++;
  *cut = power_back();
  timeseries_deinit();
  return done;
}

static void check_after_cut(size_t steps, int acknowledged, int to, size_t max_pages) {
  char what[96];
  snprintf(what, sizeof(what), "power cut after step %zu, %d devices acknowledged", steps, acknowledged);
  TEST_ASSERT_TRUE_MESSAGE(timeseries_init(), what);
  // The interrupted insert is repeated, as the application does with its next
  // sample, then the rest follows.
  for (int d = acknowledged; d < to; d++) TEST_ASSERT_TRUE_MESSAGE(insert_device("sensors", d, 1, 0), what);
  for (int pass = 0; pass < 2; pass++) {
    TEST_ASSERT_EQUAL_MESSAGE(to, count_rows("sensors", NULL, SITE, "temp"), what);
    TEST_ASSERT_EQUAL_MESSAGE(to, count_rows("sensors", NULL, NULL, "temp"), what);
    TEST_ASSERT_TRUE_MESSAGE(history_intact(100), what);
    if (pass == 0) reopen();
  }
  meta_stats_t tag = scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, "site:" SITE);
  // An entry cut short names, besides whole IDs, at most one partial ID and
  // the erased one. No series has them; readers leave them out.
  TEST_ASSERT_GREATER_OR_EQUAL_MESSAGE(to, tag.distinct, what);
  TEST_ASSERT_LESS_OR_EQUAL_MESSAGE(to + 2, tag.distinct, what);
  TEST_ASSERT_LESS_OR_EQUAL_MESSAGE(max_pages, tag.pages, what);
  timeseries_deinit();
}

TEST_CASE("series index: a power cut at any step of a full entry's split loses nothing",
          "[series_index][series_index_power]") {
  // The inserts fill the entries of site=A and "temp" to their limit, start a
  // second one, and compact or add metadata pages on the way.
  enum { FROM = ENTRY_MAX_IDS - 2, TO = ENTRY_MAX_IDS + 2 };
  fresh_db();
  TEST_ASSERT_TRUE(insert_history(100));
  for (int d = 0; d < FROM; d++) TEST_ASSERT_TRUE(insert_device("sensors", d, 1, 0));
  const esp_partition_t *part = timeseries_get_db_handle()->partition;
  TEST_ASSERT_TRUE(timeseries_compact_force_sync());
  size_t pages = scan_metadata(TIMESERIES_KEYTYPE_TAGINDEX, NULL).pages;
  timeseries_deinit();
  image_save(part);

  bool cut = false;
  TEST_ASSERT_EQUAL(TO, insert_until_cut(FROM, TO, SIZE_MAX, &cut));
  TEST_ASSERT_FALSE(cut);
  const size_t total = s_power.steps;
  TEST_ASSERT_GREATER_THAN(100, total);
  // A prime stride reaches every kind of step (erase, page header, entry
  // header, IDs, delete marker) and keeps the number of restarts low.
  size_t cuts = 0;
  for (size_t at = 0; at < total; at += at < 40 || at + 40 > total ? 1 : 13) {
    image_restore(part);
    int acknowledged = insert_until_cut(FROM, TO, at, &cut);
    // Where new pages go depends on the page numbers, which go on from run to
    // run. So a run can take a few steps less than the first, and end uncut.
    if (!cut) {
      TEST_ASSERT_GREATER_THAN(total - 40, at);
      continue;
    }
    check_after_cut(at, acknowledged, TO, pages + 3);
    cuts++;
  }
  printf("SERIES_INDEX_POWER steps=%zu cuts=%zu\n", total, cuts);
  free(s_image);
  s_image = NULL;
  TEST_ASSERT_TRUE(timeseries_init());
  close_db();
}

/* Entries with the ID of a series but no type: only their last byte was not
 * written. (An ID cut short ends in erased bytes, and is that of no series.) */
static size_t unwritten_types(void) {
  timeseries_db_t *db = timeseries_get_db_handle();
  timeseries_page_iterator_t pages;
  TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
  timeseries_page_header_t page;
  uint32_t offset, size;
  size_t found = 0;
  while (timeseries_page_iterator_next(&pages, &page, &offset, &size)) {
    if (page.page_type != TIMESERIES_PAGE_TYPE_METADATA) continue;
    timeseries_entity_iterator_t it;
    timeseries_entry_header_t entry;
    TEST_ASSERT_TRUE(timeseries_entity_iterator_init(db, offset, size, &it));
    while (timeseries_entity_iterator_next(&it, &entry)) {
      unsigned char id[16];
      uint8_t type = 0;
      if (entry.key_type == TIMESERIES_KEYTYPE_FIELDINDEX && entry.key_len == 16 && entry.value_len == 1 &&
          entry.delete_marker == TIMESERIES_DELETE_MARKER_VALID &&
          timeseries_entity_iterator_read_data(&it, &entry, id, &type) && type == 0xFF && id[15] != 0xFF)
        found++;
    }
    timeseries_entity_iterator_deinit(&it);
  }
  return found;
}

TEST_CASE("series index: a power cut while a series is registered does not shut it out",
          "[series_index][series_index_power_new]") {
  // At every step, and behind different numbers of entries, so that a write
  // can end at any byte of an entry. One cut leaves the type of the series
  // unwritten, behind a complete header and ID.
  enum { BEFORE = 100 };
  size_t steps = 0, unwritten = 0, refused = 0, missing = 0;
  char first[64] = "";
  for (int before = 1; before <= BEFORE && !unwritten; before++) {
    fresh_db();
    for (int d = 0; d < before; d++) TEST_ASSERT_TRUE(insert_device("sensors", d, 1, 0));
    const esp_partition_t *part = timeseries_get_db_handle()->partition;
    timeseries_deinit();
    image_save(part);
    bool cut = false;
    TEST_ASSERT_EQUAL(before + 1, insert_until_cut(before, before + 1, SIZE_MAX, &cut));
    const size_t total = s_power.steps;
    for (size_t at = 0; at < total; at++) {
      image_restore(part);
      (void)insert_until_cut(before, before + 1, at, &cut);
      TEST_ASSERT_TRUE(cut);
      TEST_ASSERT_TRUE(timeseries_init());
      unwritten += unwritten_types();
      const bool stored = insert_device("sensors", before, 1, 0);
      const bool there = count_rows("sensors", NULL, NULL, "temp") == (size_t)before + 1 &&
                         count_rows("sensors", NULL, SITE, "temp") == (size_t)before + 1;
      if ((!stored || !there) && !first[0]) snprintf(first, sizeof(first), "%d devices, step %zu of %zu", before, at, total);
      refused += !stored;
      missing += !there;
      steps++;
      timeseries_deinit();
    }
    free(s_image);
    s_image = NULL;
    TEST_ASSERT_TRUE(timeseries_init());
    close_db();
  }
  printf("SERIES_INDEX_POWER_NEW cuts=%zu, %zu left no type, refused=%zu missing=%zu first: %s\n", steps, unwritten,
         refused, missing, first);
  TEST_ASSERT_GREATER_THAN_MESSAGE(0, unwritten, "no cut left the type unwritten: this tests nothing");
  TEST_ASSERT_EQUAL_MESSAGE(0, refused, "inserts into the series are refused after the cut");
  TEST_ASSERT_EQUAL_MESSAGE(0, missing, "points are missing from a query after the cut");
}

// Where the next metadata entry goes: behind the last one of the first page with space.
static uint32_t next_entry_at(timeseries_db_t *db, uint32_t size) {
  timeseries_page_iterator_t pages;
  TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
  timeseries_page_header_t page;
  uint32_t offset, page_size, at = 0;
  while (!at && timeseries_page_iterator_next(&pages, &page, &offset, &page_size)) {
    if (page.page_type != TIMESERIES_PAGE_TYPE_METADATA || page.page_state != TIMESERIES_PAGE_STATE_ACTIVE) continue;
    timeseries_entity_iterator_t it;
    timeseries_entry_header_t h;
    uint32_t end = sizeof(page);
    TEST_ASSERT_TRUE(timeseries_entity_iterator_init(db, offset, page_size, &it));
    while (timeseries_entity_iterator_next(&it, &h)) end = it.current_entry_offset + sizeof(h) + h.key_len + h.value_len;
    timeseries_entity_iterator_deinit(&it);
    if (end + size <= page_size) at = offset + end;
  }
  return at;
}

TEST_CASE("series index: one of many series without a written type does not hide the others",
          "[series_index][series_index_unwritten_many]") {
  // The types of many series are read in one pass over the metadata. After a
  // power cut the entry that was cut short comes before the good one.
  enum { DEVICES = 100 };
  static const uint8_t cut_short[] = {0xFF, 0x07};  // nothing written, or a part of the bits
  for (int k = 0; k < 2; k++) {
    fresh_db();
    for (int d = 0; d < DEVICES; d++) TEST_ASSERT_TRUE(insert_device("sensors", d, 1, 0));
    timeseries_db_t *db = timeseries_get_db_handle();
    const uint32_t id = id_of("sensors");
    const char *keys[] = {"dev", "site"}, *values[] = {"0100", SITE};
    const char name[] = "sensors:dev:0100:site:" SITE ":temp";
    struct {
      timeseries_entry_header_t h;
      unsigned char id[16];
      uint8_t type;
    } __attribute__((packed)) entry = {.h = {.delete_marker = TIMESERIES_DELETE_MARKER_VALID,
                                             .key_type = TIMESERIES_KEYTYPE_FIELDINDEX, .key_len = 16, .value_len = 1},
                                       .type = cut_short[k]};
    TEST_ASSERT_EQUAL(0, mbedtls_md(mbedtls_md_info_from_type(MBEDTLS_MD_MD5), (const unsigned char *)name,
                                    sizeof(name) - 1, entry.id));
    TEST_ASSERT_TRUE(xSemaphoreTake(db->flash_write_mutex, portMAX_DELAY) == pdTRUE);
    bool built = tsdb_index_tags_for_series(db, id, keys, values, 2, entry.id) &&
                 tsdb_index_field_for_series(db, id, "temp", entry.id);
    const uint32_t at = next_entry_at(db, sizeof(entry));
    built = built && at && esp_partition_write(db->partition, at, &entry, sizeof(entry)) == ESP_OK;
    xSemaphoreGive(db->flash_write_mutex);
    TEST_ASSERT_TRUE(built);
    reopen();
    TEST_ASSERT_EQUAL(DEVICES, count_rows("sensors", NULL, NULL, "temp"));
    TEST_ASSERT_TRUE(insert_device("sensors", DEVICES, 1, 0));
    for (int pass = 0; pass < 2; pass++) {
      TEST_ASSERT_EQUAL(DEVICES + 1, count_rows("sensors", NULL, NULL, "temp"));
      TEST_ASSERT_EQUAL(1, count_rows("sensors", "0100", SITE, "temp"));
      reopen();
    }
    close_db();
  }
}

/* Whether a live entry of this kind, for any key that ends in `key`, names the series. */
static bool names_series(timeseries_keytype_t type, const char *key, const unsigned char id[16]) {
  timeseries_db_t *db = timeseries_get_db_handle();
  timeseries_page_iterator_t pages;
  TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
  timeseries_page_header_t page;
  uint32_t offset, size;
  bool found = false;
  while (timeseries_page_iterator_next(&pages, &page, &offset, &size)) {
    if (page.page_type != TIMESERIES_PAGE_TYPE_METADATA) continue;
    timeseries_entity_iterator_t it;
    timeseries_entry_header_t h;
    TEST_ASSERT_TRUE(timeseries_entity_iterator_init(db, offset, size, &it));
    while (timeseries_entity_iterator_next(&it, &h)) {
      if (h.delete_marker != TIMESERIES_DELETE_MARKER_VALID || h.key_type != type || h.key_len >= 128) continue;
      char name[128];
      unsigned char *ids = malloc(h.value_len);
      TEST_ASSERT_NOT_NULL(ids);
      if (timeseries_entity_iterator_read_data(&it, &h, name, ids)) {
        name[h.key_len] = '\0';
        const char *rest = strchr(name, ':');
        for (size_t i = 0; rest && strcmp(rest + 1, key) == 0 && i + 16 <= h.value_len; i += 16)
          if (memcmp(ids + i, id, 16) == 0) found = true;
      }
      free(ids);
    }
    timeseries_entity_iterator_deinit(&it);
  }
  return found;
}

TEST_CASE("series index: a power cut leaves a new series in the list of its field only with all its tags",
          "[series_index][series_index_power_order]") {
  // Earlier firmware reads nothing of a field if a series in its list has no
  // type yet. So the list comes after everything else but the type.
  static const int order[3] = {0, 1, 2};
  const char name[] = "orders:a:1:b:2:c:3:v";
  unsigned char id[16];
  TEST_ASSERT_EQUAL(0, mbedtls_md(mbedtls_md_info_from_type(MBEDTLS_MD_MD5), (const unsigned char *)name,
                                  sizeof(name) - 1, id));
  fresh_db();
  TEST_ASSERT_TRUE(insert_device("sensors", 0, 1, 0));
  (void)id_of("orders");
  const esp_partition_t *part = timeseries_get_db_handle()->partition;
  timeseries_deinit();
  image_save(part);
  size_t total = 0, early = 0, cuts = 0;
  for (size_t at = SIZE_MAX; at == SIZE_MAX || at < total; at++) {
    image_restore(part);
    TEST_ASSERT_TRUE(timeseries_init());
    power_arm(at);
    (void)insert_permuted(order, 1000, 0);
    if (power_back()) cuts++;
    if (at == SIZE_MAX) total = s_power.steps;
    timeseries_deinit();
    TEST_ASSERT_TRUE(timeseries_init());
    if (names_series(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "v", id) &&
        !(names_series(TIMESERIES_KEYTYPE_TAGINDEX, "a:1", id) && names_series(TIMESERIES_KEYTYPE_TAGINDEX, "b:2", id) &&
          names_series(TIMESERIES_KEYTYPE_TAGINDEX, "c:3", id)))
      early++;
    TEST_ASSERT_TRUE(insert_permuted(order, 1000, 0));
    TEST_ASSERT_TRUE(orders_intact(1));
    timeseries_deinit();
  }
  free(s_image);
  s_image = NULL;
  TEST_ASSERT_TRUE(timeseries_init());
  close_db();
  printf("SERIES_INDEX_POWER_ORDER steps=%zu cuts=%zu, in the list of the field too early after %zu\n", total, cuts, early);
  TEST_ASSERT_GREATER_THAN(10, cuts);
  TEST_ASSERT_EQUAL_MESSAGE(0, early, "in the list of the field before its tags");
}
#endif
