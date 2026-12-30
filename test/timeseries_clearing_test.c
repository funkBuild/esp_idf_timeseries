#include "unity.h"
#include "timeseries.h"
#include "timeseries_compaction.h"
#include "timeseries_data.h"
#include "timeseries_epoch.h"
#include "timeseries_expiration.h"
#include "timeseries_flash_utils.h"
#include "timeseries_internal.h"
#include "timeseries_iterator.h"
#include "timeseries_page_cache.h"
#include "timeseries_page_cache_snapshot.h"
#include "esp_partition.h"
#include "esp_timer.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include <stdatomic.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

// Making room on a full partition (timeseries_clearing.c): whole pages go, what
// was written first goes first. No value that was replaced shows again, no
// series loses its newest point, nothing written meanwhile goes, and an insert
// hardly waits.

extern timeseries_db_t *timeseries_get_db_handle(void);
#if CONFIG_IDF_TARGET_LINUX
void tsdb_audit_reset_reads(void);
size_t tsdb_audit_read_bytes(void);
void tsdb_test_fail_task_creation(bool fail);
void tsdb_test_power_arm(size_t steps);
bool tsdb_test_power_back(size_t *steps);
void tsdb_audit_on_post_read(bool (*callback)(size_t offset, const void *buffer, size_t size));
void tsdb_test_worn_region(size_t from, size_t to, size_t shortest, bool erases);
bool tsdb_test_fail_one_flash_op(size_t nth);
bool tsdb_test_fail_flash_ops(size_t nth, size_t in_a_row);
void tsdb_test_arm_read_fault(size_t start, size_t end);
void tsdb_test_disarm_read_fault(void);
void tsdb_audit_heap_watch(bool on, size_t limit);
size_t tsdb_audit_heap_peak(void);
size_t tsdb_audit_heap_refused(void);
void tsdb_audit_allocation_probe(size_t fail_nth, bool measure);
bool tsdb_audit_allocation_hit(void);
void tsdb_audit_fail_read_at(size_t offset, bool armed);
void tsdb_audit_fail_later_read_at(size_t offset, size_t skip);
size_t tsdb_audit_fail_two_reads(size_t nth);
#endif

#define T0 1700000000000ULL
#define MINUTE 60000ULL
#define DAY 86400000ULL

static uint32_t s_seed;
static double random_fraction(void) {  // compresses poorly, so pages fill quickly
  s_seed ^= s_seed << 13;
  s_seed ^= s_seed >> 17;
  s_seed ^= s_seed << 5;
  return (double)s_seed / 4294967296.0;
}

static void wait_for_maintenance(timeseries_db_t *db) {
  for (int i = 0; i < 3000 && atomic_load(&db->compaction_in_progress); i++) vTaskDelay(pdMS_TO_TICKS(10));
}

// Leaves about `keep` bytes of usable space: the rest is held by blank regions
// (cache placeholders, never dropped or compacted) until the database is cleared.
static void hold_all_but(timeseries_db_t *db, uint32_t keep) {
  typeof(db->space) space = db->space;
  memset(&db->space, 0, sizeof(db->space));
  uint32_t o, sz;
  while (tsdb_usable_free(db) > keep + 64 * 1024 && tsdb_reserve_blank_region(db, 64 * 1024, NULL, &o, &sz)) {
  }
  db->space = space;
  tsdb_usable_free(db);
}

// Leaves no free sector. What pages leave free later is too little for reserves,
// so there are none until the database is opened again.
static void hold_all(timeseries_db_t *db) {
  hold_all_but(db, 0);
  db->space.insert_reserve = db->space.maintenance_reserve = 0;
  uint32_t o, sz;
  while (tsdb_reserve_blank_region(db, 4096, NULL, &o, &sz)) {
  }
  tsdb_usable_free(db);
}

// Points of one series, a minute apart. The whole part of a value is its version.
#define PUT_MAX 1000
static bool put(int series, uint64_t from, size_t points, int version) {
  uint64_t *ts = malloc(points * sizeof(*ts));
  timeseries_field_value_t *values = malloc(points * sizeof(*values));
  TEST_ASSERT_TRUE(ts && values);
  for (size_t i = 0; i < points; i++) {
    ts[i] = from + i * MINUTE;
    values[i].type = TIMESERIES_FIELD_TYPE_FLOAT;
    values[i].data.float_val = version + random_fraction();
  }
  char dev[8];
  snprintf(dev, sizeof(dev), "%03d", series);
  const char *key = "dev", *value = dev, *field = "v";
  timeseries_insert_data_t in = {.measurement_name = "clr", .tag_keys = &key, .tag_values = &value, .num_tags = 1,
                                 .field_names = &field, .field_values = values, .num_fields = 1,
                                 .timestamps_ms = ts, .num_points = points};
  const bool ok = timeseries_insert(&in);
  free(ts);
  free(values);
  return ok;
}

typedef struct {
  size_t points;
  size_t older;      // of these with a lower version than asked for
  uint64_t newest;
  int newest_version;
} found_t;

// The points of a series from `from` to `to` (0: all).
static found_t look(int series, uint64_t from, uint64_t to, int version) {
  found_t f = {0};
  char dev[8];
  snprintf(dev, sizeof(dev), "%03d", series);
  const char *key = "dev", *value = dev;
  timeseries_query_t q = {.measurement_name = "clr", .tag_keys = &key, .tag_values = &value, .num_tags = 1,
                          .start_ms = (int64_t)from, .end_ms = (int64_t)to};
  timeseries_query_result_t r = {0};
  TEST_ASSERT_TRUE(timeseries_query(&q, &r));
  f.points = r.num_points;
  for (size_t i = 0; i < r.num_points; i++) {
    const int v = (int)r.columns[0].values[i].data.float_val;
    if (v < version) f.older++;
    if (r.timestamps[i] >= f.newest) {
      f.newest = r.timestamps[i];
      f.newest_version = v;
    }
  }
  timeseries_query_free_result(&r);
  return f;
}

// The same for texts, a minute apart from T0 on.
static bool put_texts(size_t points) {
  uint64_t ts[40];
  timeseries_field_value_t values[40];
  char texts[40][16];
  TEST_ASSERT_LESS_OR_EQUAL(40, points);
  for (size_t i = 0; i < points; i++) {
    ts[i] = T0 + i * MINUTE;
    snprintf(texts[i], sizeof(texts[i]), "text %u", (unsigned)(s_seed + i) % 100000);
    values[i].type = TIMESERIES_FIELD_TYPE_STRING;
    values[i].data.string_val.str = texts[i];
    values[i].data.string_val.length = strlen(texts[i]);
  }
  const char *field = "text";
  timeseries_insert_data_t in = {.measurement_name = "txt", .field_names = &field, .field_values = values,
                                 .num_fields = 1, .timestamps_ms = ts, .num_points = points};
  return timeseries_insert(&in);
}
static size_t s_texts;
static uint64_t newest_text(void) {
  timeseries_query_t q = {.measurement_name = "txt"};
  timeseries_query_result_t r = {0};
  TEST_ASSERT_TRUE(timeseries_query(&q, &r));
  const uint64_t newest = r.num_points ? r.timestamps[r.num_points - 1] : 0;
  s_texts = r.num_points;
  timeseries_query_free_result(&r);
  return newest;
}

// An empty database whose maintenance slot the test holds: no background task.
static timeseries_db_t *open_empty(uint32_t seed) {
  TEST_ASSERT_TRUE(timeseries_init());
  timeseries_db_t *db = timeseries_get_db_handle();
  atomic_store(&db->compaction_in_progress, false);  // a test that failed may have held it
  TEST_ASSERT_TRUE(timeseries_clear_all());
  atomic_store(&db->compaction_in_progress, true);
  s_seed = seed;
  return db;
}

static void close_empty(timeseries_db_t *db) {
  atomic_store(&db->compaction_in_progress, false);
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
}

static void reopen(timeseries_db_t *db) {
  atomic_store(&db->compaction_in_progress, false);
  timeseries_deinit();
  TEST_ASSERT_TRUE(timeseries_init());
  atomic_store(&db->compaction_in_progress, true);
}

static bool to_highest_level(timeseries_db_t *db) { return timeseries_compact_all_levels_force(db); }

static bool drop_page(timeseries_db_t *db) {
  bool dropped = false;
  return tsdb_drop_oldest_page_held(db, &dropped) && dropped;
}

// Clears about this much, as the background task does.
static bool clear_bytes(timeseries_db_t *db, uint32_t bytes) {
  return tsdb_drop_oldest(db, tsdb_usable_free_after_readers(db) + bytes, SIZE_MAX, NULL, NULL);
}

// ---- pages ----

typedef struct {
  uint32_t offset;
  timeseries_page_header_t header;
} page_t;

// Internal RAM is scarce on the target: all tests share these.
static page_t s_pages[64], s_pages_after[64];

// The field-data pages, by level and number.
static size_t list_pages(timeseries_db_t *db, page_t *pages, size_t most) {
  timeseries_page_cache_iterator_t it;
  uint32_t size;
  size_t n = 0;
  page_t p;
  TEST_ASSERT_TRUE(timeseries_page_cache_iterator_init(db, &it));
  while (timeseries_page_cache_iterator_next(&it, &p.header, &p.offset, &size)) {
    if (p.header.page_type != TIMESERIES_PAGE_TYPE_FIELD_DATA || p.header.page_state != TIMESERIES_PAGE_STATE_ACTIVE)
      continue;
    TEST_ASSERT_LESS_THAN(most, n);
    size_t i = n++;
    for (; i > 0 && (pages[i - 1].header.field_data_level < p.header.field_data_level ||
                     (pages[i - 1].header.field_data_level == p.header.field_data_level &&
                      pages[i - 1].header.sequence_num > p.header.sequence_num));
         i--)
      pages[i] = pages[i - 1];
    pages[i] = p;
  }
  timeseries_page_cache_iterator_deinit(&it);
  return n;
}

// Changes stored bytes, whatever they are. The database is opened again after.
static void overwrite(timeseries_db_t *db, uint32_t at, const void *bytes, size_t n) {
  uint8_t *sector = malloc(4096);
  TEST_ASSERT_NOT_NULL(sector);
  const uint32_t start = at & ~4095u;
  TEST_ASSERT_LESS_OR_EQUAL(4096, at - start + n);
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_read(db->partition, start, sector, 4096));
  memcpy(sector + (at - start), bytes, n);
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_erase_range(db->partition, start, 4096));
  TEST_ASSERT_EQUAL(ESP_OK, esp_partition_write(db->partition, start, sector, 4096));
  free(sector);
}

// As a page of earlier firmware: without the mark, and with a new number if it
// was rewritten.
static uint16_t s_no_mark = 0xFFFF;  // any value but the mark will do
static void make_old(timeseries_db_t *db, const page_t *page, uint32_t new_number) {
  const uint16_t no_mark = s_no_mark;
  overwrite(db, page->offset + offsetof(timeseries_page_header_t, order_mark), &no_mark, sizeof(no_mark));
  if (new_number)
    overwrite(db, page->offset + offsetof(timeseries_page_header_t, sequence_num), &new_number, sizeof(new_number));
}

// ---- the order ----

// Series 1: 1000 points, of which the last 100 are written again, as version 2,
// with 900 newer ones. Both parts, and later data of other series, are in pages
// of their own.
enum { FIRST = 1000, AGAIN = 100, SECOND = 1000, FILLERS = 3 };
#define AGAIN_FROM (T0 + (FIRST - AGAIN) * MINUTE)
static bool two_versions(timeseries_db_t *db) {
  bool ok = put(1, T0, FIRST, 1) && to_highest_level(db) && put(1, AGAIN_FROM, SECOND, 2) && to_highest_level(db);
  for (int i = 0; ok && i < FILLERS; i++) ok = put(10 + i, T0 + (5 + i) * DAY, PUT_MAX, 1) && to_highest_level(db);
  return ok && put(20, T0 + 9 * DAY, 10, 1);
}

// Drops page after page; false once a replaced value shows, or a newest point is
// gone.
static bool drop_all_pages(timeseries_db_t *db, size_t *steps, char *what, size_t size) {
  const uint64_t last = AGAIN_FROM + (SECOND - 1) * MINUTE;
  for (*steps = 0; *steps < 40 && drop_page(db); ++*steps) {
    const found_t again = look(1, AGAIN_FROM, AGAIN_FROM + (AGAIN - 1) * MINUTE, 2), all = look(1, 0, 0, 0);
    if (!again.older && all.newest == last && all.newest_version == 2) continue;
    snprintf(what, size, "after page %u: %u replaced values shown, newest point %d min off", (unsigned)*steps + 1,
             (unsigned)again.older, (int)((int64_t)(last - all.newest) / (int64_t)MINUTE));
    return false;
  }
  return true;
}

TEST_CASE("clearing: a value that was replaced does not show again after an expiration", "[clearing][full_expire_order]") {
  // The expiration rewrites the oldest page. It stays the oldest.
  timeseries_db_t *db = open_empty(3);
  bool ok = two_versions(db);
  const bool expired = ok && tsdb_expire_bytes_held(db, 3 * 1024);
  const found_t left = look(1, 0, AGAIN_FROM - 1, 1);
  size_t steps = 0;
  char what[100] = "";
  const bool right = ok && drop_all_pages(db, &steps, what, sizeof(what));
  close_empty(db);
  printf("FULL_EXPIRE_ORDER %u points of the first page left, %u pages dropped %s\n", (unsigned)left.points,
         (unsigned)steps, what);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(expired);
  TEST_ASSERT_LESS_THAN_MESSAGE(FIRST - AGAIN, left.points, "nothing was trimmed: nothing tested");
  TEST_ASSERT_GREATER_THAN_MESSAGE(0, left.points, "nothing was trimmed: nothing tested");
  TEST_ASSERT_TRUE_MESSAGE(right, what);
  TEST_ASSERT_GREATER_THAN(FILLERS, steps);
}

TEST_CASE("clearing: a value that was replaced does not show again after old records are put in order",
          "[clearing][full_sort_order]") {
  // What this does with a page of level 0 whose records are out of order: the
  // pages before it, which it may have corrected, must not be left behind.
  timeseries_db_t *db = open_empty(5);
  bool ok = put(1, T0, FIRST, 1) && put(1, AGAIN_FROM, SECOND, 2);
  page_t *const pages = s_pages;
  const size_t n = list_pages(db, pages, 64);
  TEST_ASSERT_GREATER_THAN(3, n);
  bool sorted = false, no_room = false;
  // The page in which the second version starts: the first with a higher one.
  for (size_t i = n / 2; ok && !sorted && i < n; i++) {
    TEST_ASSERT_EQUAL(0, pages[i].header.field_data_level);
    sorted = tsdb_sort_page_held(db, pages[i].offset, pages[i].header.page_size, 0, &no_room);
  }
  ok = ok && put(20, T0 + 9 * DAY, 10, 1);
  size_t steps = 0;
  char what[100] = "";
  const bool right = sorted && drop_all_pages(db, &steps, what, sizeof(what));
  close_empty(db);
  printf("FULL_SORT_ORDER %u pages of level 0, %u pages dropped %s\n", (unsigned)n, (unsigned)steps, what);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(sorted);
  TEST_ASSERT_TRUE_MESSAGE(right, what);
  TEST_ASSERT_GREATER_THAN(0, steps);
}

TEST_CASE("clearing: pages of earlier firmware go by the age of their data", "[clearing][full_old_order]") {
  // It gave the oldest page, which it had rewritten, a new number.
  timeseries_db_t *db = open_empty(7);
  bool ok = two_versions(db);
  page_t *const pages = s_pages;
  const size_t n = list_pages(db, pages, 64);
  TEST_ASSERT_GREATER_THAN(FILLERS + 1, n);
  s_no_mark = 0x1234;
  for (size_t i = 0; i < n; i++)
    make_old(db, &pages[i], i ? 0 : atomic_load(&db->sequence_num) + 1);
  s_no_mark = 0xFFFF;
  reopen(db);
  const found_t before = look(1, 0, 0, 0);
  ok = ok && drop_page(db);
  const found_t first = look(1, 0, AGAIN_FROM - 1, 1), second = look(1, AGAIN_FROM, 0, 2);
  size_t steps = 0;
  char what[100] = "";
  const bool right = ok && drop_all_pages(db, &steps, what, sizeof(what));
  close_empty(db);
  printf("FULL_OLD_ORDER %u points; after one page %u and %u; %u more pages dropped %s\n", (unsigned)before.points,
         (unsigned)first.points, (unsigned)second.points, (unsigned)steps, what);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL(FIRST - AGAIN + SECOND, before.points);
  TEST_ASSERT_EQUAL_MESSAGE(0, first.points, "the page with the oldest data did not go first");
  TEST_ASSERT_EQUAL(SECOND, second.points);
  TEST_ASSERT_TRUE_MESSAGE(right, what);
  TEST_ASSERT_GREATER_THAN(FILLERS - 1, steps);
}

// The offset of the page's first record of a series, relative to the page; 0 if none.
static uint32_t find_record(timeseries_db_t *db, const page_t *page, int nth, timeseries_field_data_header_t *h) {
  timeseries_fielddata_iterator_t it;
  uint32_t at = 0;
  TEST_ASSERT_TRUE(timeseries_fielddata_iterator_init(db, page->offset, page->header.page_size, &it));
  for (int i = 0; i <= nth && timeseries_fielddata_iterator_next(&it, h); i++)
    if (i == nth) at = it.current_record_offset;
  timeseries_fielddata_iterator_deinit(&it);
  return at;
}

TEST_CASE("clearing: what a page of earlier firmware had replaced goes with it", "[clearing][full_old_replaced]") {
  // The page that seems the oldest holds newer versions of points in the middle
  // of a record of another page. That record also holds the newest points of its
  // series: the very last one is kept.
  timeseries_db_t *db = open_empty(9);
  const uint64_t last = T0 + (PUT_MAX - 1) * MINUTE;
  bool ok = put(1, T0, PUT_MAX, 1) && to_highest_level(db) && put(30, T0, 5, 1) &&
            put(1, T0 + 500 * MINUTE, 50, 2) && put(10, T0 + 5 * DAY, PUT_MAX, 1) && put(20, T0 + 9 * DAY, 10, 1);
  page_t *const pages = s_pages;
  const size_t n = list_pages(db, pages, 64);
  TEST_ASSERT_GREATER_THAN(2, n);
  TEST_ASSERT_EQUAL(4, pages[0].header.field_data_level);
  TEST_ASSERT_EQUAL(0, pages[1].header.field_data_level);
  // The first record of the second page: as if it was written before all others.
  timeseries_field_data_header_t h;
  const uint32_t at = find_record(db, &pages[1], 0, &h);
  TEST_ASSERT_NOT_EQUAL(0, at);
  TEST_ASSERT_EQUAL(5, h.record_count);
  // One revision, at the end of the record (bits cleared: it has one, it is a list).
  TEST_ASSERT_EQUAL(TSDB_FIELDDATA_FLAG_REVISION_VECTOR,
                    h.flags & (TSDB_FIELDDATA_FLAG_REVISION | TSDB_FIELDDATA_FLAG_REVISION_VECTOR));
  const uint64_t oldest = 1;
  overwrite(db, pages[1].offset + at + sizeof(h) + h.record_length - sizeof(oldest), &oldest, sizeof(oldest));
  for (size_t i = 0; i < n; i++) make_old(db, &pages[i], 0);
  reopen(db);
  const found_t before = look(1, 0, 0, 0);
  ok = ok && drop_page(db);
  const found_t again = look(1, T0 + 500 * MINUTE, T0 + 549 * MINUTE, 2), after = look(1, 0, 0, 0);
  const found_t others = look(20, 0, 0, 0);
  size_t steps = 0;
  bool newest = true;
  for (; ok && steps < 20 && drop_page(db); steps++) newest = newest && look(1, 0, 0, 0).newest == last;
  close_empty(db);
  printf("FULL_OLD_REPLACED %u points, after one page %u, %u replaced values shown; %u more pages\n",
         (unsigned)before.points, (unsigned)after.points, (unsigned)again.older, (unsigned)steps);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL(PUT_MAX, before.points);
  TEST_ASSERT_EQUAL_MESSAGE(0, again.older, "replaced values show again");
  TEST_ASSERT_TRUE_MESSAGE(after.newest == last, "the newest point is gone");
  TEST_ASSERT_LESS_THAN(PUT_MAX, after.points);
  TEST_ASSERT_EQUAL(10, others.points);
  TEST_ASSERT_TRUE_MESSAGE(newest, "the newest point is gone later");
  TEST_ASSERT_GREATER_THAN(0, steps);
}

static bool delete_record(timeseries_db_t *db, const page_t *page, int nth) {
  timeseries_field_data_header_t h;
  const uint32_t at = find_record(db, page, nth, &h);
  return at && tsdb_flash_write_byte(db->partition, page->offset + at + offsetof(timeseries_field_data_header_t, flags),
                                     h.flags & ~TSDB_FIELDDATA_FLAG_DELETED) == ESP_OK;  // bit cleared = deleted
}

// The next points go to a new page of level 0.
static void next_page(timeseries_db_t *db) {
  const size_t n = list_pages(db, s_pages, 64);
  if (!n || s_pages[n - 1].header.field_data_level) return;
  db->compaction_claimed_pages[0] = s_pages[n - 1].offset;
  db->compaction_claimed_count = 1;
  db->last_l0_cache_valid = false;
  TEST_ASSERT_TRUE(put(50, T0, 1, 1));
  db->compaction_claimed_count = 0;
  db->last_l0_cache_valid = false;
}

// Gives the record with this many points in the newest page another revision.
static void set_revision(timeseries_db_t *db, size_t points, uint64_t revision) {
  const size_t n = list_pages(db, s_pages, 64);
  timeseries_field_data_header_t h;
  uint32_t at = 0;
  for (int i = 0; i < 8; i++) {
    at = find_record(db, &s_pages[n - 1], i, &h);
    if (!at || h.record_count == points) break;
  }
  TEST_ASSERT_NOT_EQUAL(0, at);
  TEST_ASSERT_EQUAL(points, h.record_count);
  TEST_ASSERT_EQUAL(TSDB_FIELDDATA_FLAG_REVISION_VECTOR,
                    h.flags & (TSDB_FIELDDATA_FLAG_REVISION | TSDB_FIELDDATA_FLAG_REVISION_VECTOR));
  overwrite(db, s_pages[n - 1].offset + at + sizeof(h) + h.record_length - sizeof(revision), &revision,
            sizeof(revision));
}

// A merged record holds points of many revisions. The page that goes first has
// newer versions of points in the merged page, whose highest revision is above
// theirs. That page has newer versions of points in a third one.
#define BESIDE (T0 + 500 * MINUTE + MINUTE / 2)
#define MIXED_LAST (T0 + (PUT_MAX - 1) * MINUTE)
static bool mixed_by_old_firmware(timeseries_db_t *db) {
  bool ok = put(1, T0, PUT_MAX, 1) && put(2, T0, PUT_MAX, 1);
  const uint64_t between = db->write_revision + 1;
  for (int i = 0; i < 6; i++) ok = ok && put(40, T0 + (uint64_t)i * MINUTE, 1, 1);
  ok = ok && put(1, T0 + 900 * MINUTE, 50, 3) && put(2, T0 + 100 * MINUTE, 50, 3) && to_highest_level(db);

  // The third page. It seems younger than the merged one, because of its first
  // record, so it is looked at before that one: what it has in it that had been
  // replaced there is only found in a second look. The last record is older than all
  // of series 1, but has no point at the same time as any other.
  ok = ok && put(41, T0, 5, 1) && put(1, T0 + 900 * MINUTE, 50, 2) && put(1, BESIDE, 40, 2);
  set_revision(db, 50, between + 1);
  set_revision(db, 40, 2);

  // The page that goes first.
  next_page(db);
  ok = ok && put(30, T0, 5, 1) && put(1, T0 + 500 * MINUTE, 50, 2) && put(2, T0 + 951 * MINUTE, 49, 2);
  set_revision(db, 1, 1);
  set_revision(db, 50, between);
  set_revision(db, 49, between + 2);
  next_page(db);
  ok = ok && put(10, T0 + 5 * DAY, PUT_MAX, 1);
  const size_t n = list_pages(db, s_pages, 64);
  for (size_t i = 0; i < n; i++) make_old(db, &s_pages[i], 0);
  reopen(db);
  return ok;
}
// Says in `what` what is wrong with these series, if anything.
static bool mixed_is_right(char *what, size_t size) {
  const found_t corrected = look(1, T0 + 500 * MINUTE, T0 + 549 * MINUTE + MINUTE / 2, 2);
  const found_t chain = look(1, T0 + 900 * MINUTE, T0 + 949 * MINUTE, 3);
  const found_t one = look(1, 0, 0, 0), two = look(2, 0, 0, 0);
  if (!corrected.older && !chain.older && one.newest == MIXED_LAST && two.newest == MIXED_LAST &&
      two.newest_version == 2) return true;
  snprintf(what, size, "%u and %u replaced values, newest points %s, version %d", (unsigned)corrected.older,
           (unsigned)chain.older, one.newest == MIXED_LAST && two.newest == MIXED_LAST ? "there" : "gone",
           two.newest_version);
  return false;
}

TEST_CASE("clearing: replaced values stay away, whatever earlier firmware had merged", "[clearing][full_old_mixed]") {
  timeseries_db_t *db = open_empty(23);
  const bool ok = mixed_by_old_firmware(db);
  char what[120] = "";
  size_t steps = 0, left = 0, beside = 0;
  bool right = true;
  for (; ok && right && steps < 20; steps++) {
    right = mixed_is_right(what, sizeof(what));
    if (steps == 1) {
      left = look(1, 0, 0, 0).points;
      for (int i = 0; i < 40; i++) beside += look(1, BESIDE + i * MINUTE, BESIDE + i * MINUTE, 2).points;
    }
    if (!drop_page(db)) break;
  }
  close_empty(db);
  printf("FULL_OLD_MIXED %u pages dropped, %u points of series 1 after the first: %s\n", (unsigned)steps,
         (unsigned)left, right ? "all right" : what);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE_MESSAGE(right, what);
  TEST_ASSERT_GREATER_THAN(1, steps);
  TEST_ASSERT_EQUAL_MESSAGE(40, beside, "a record that shows no replaced point is gone");
}

TEST_CASE("clearing: replaced records that a compaction is reading keep the page", "[clearing][full_old_claimed]") {
  // The compaction would write them again.
  timeseries_db_t *db = open_empty(23);
  const bool ok = mixed_by_old_firmware(db);
  const size_t before = look(1, 0, 0, 0).points;
  TEST_ASSERT_EQUAL(4, s_pages[0].header.field_data_level);
  size_t merged = 0;  // one page, or one for each series
  for (; s_pages[merged].header.field_data_level == 4; merged++)
    db->compaction_claimed_pages[merged] = s_pages[merged].offset;
  db->compaction_claimed_count = merged;
  bool in_use = false;
  size_t dropped = 0;
  (void)tsdb_drop_oldest(db, UINT32_MAX, 1, &dropped, &in_use);
  const size_t meanwhile = look(1, 0, 0, 0).points;
  db->compaction_claimed_count = 0;
  char what[120] = "";
  const bool then = drop_page(db), right = mixed_is_right(what, sizeof(what));
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(in_use);
  TEST_ASSERT_EQUAL(0, dropped);
  TEST_ASSERT_EQUAL_MESSAGE(before, meanwhile, "records were deleted that a compaction reads");
  TEST_ASSERT_TRUE(then);
  TEST_ASSERT_TRUE_MESSAGE(right, what);
}

#if CONFIG_IDF_TARGET_LINUX
TEST_CASE("clearing: a power cut among replaced records shows none of them", "[clearing][full_old_cut]") {
  char what[120] = "";
  size_t steps = 1, cuts = 0;
  bool right = true;
  for (size_t cut = 0; right && cut <= steps; cut++) {
    timeseries_db_t *db = open_empty(23);
    TEST_ASSERT_TRUE(mixed_by_old_firmware(db));
    tsdb_test_power_arm(cut ? cut - 1 : SIZE_MAX);
    (void)drop_page(db);
    cuts += tsdb_test_power_back(cut ? NULL : &steps);
    reopen(db);
    right = mixed_is_right(what, sizeof(what));
    // The next clearing finds what the first one left.
    for (int i = 0; right && i < 3 && drop_page(db); i++) right = mixed_is_right(what, sizeof(what));
    close_empty(db);
    if (!right) printf("FULL_OLD_CUT after %u of %u steps\n", (unsigned)cut, (unsigned)steps);
  }
  printf("FULL_OLD_CUT %u cuts %s\n", (unsigned)cuts, right ? "all right" : what);
  TEST_ASSERT_TRUE_MESSAGE(right, what);
  TEST_ASSERT_GREATER_THAN(4, cuts);
}
#endif

TEST_CASE("clearing: a last point stored again does not make its page young", "[clearing][full_old_age]") {
  // It has a new revision. Merged with old data it can come first in the page.
  timeseries_db_t *db = open_empty(43);
  bool ok = put(1, T0, 100, 1);
  for (int s = 2; s < 20; s++) ok = ok && put(s, T0, 1, 1);
  ok = ok && to_highest_level(db);
  TEST_ASSERT_EQUAL(1, list_pages(db, s_pages, 64));
  timeseries_field_data_header_t h;
  const uint32_t at = find_record(db, &s_pages[0], 0, &h), old = s_pages[0].offset;
  TEST_ASSERT_NOT_EQUAL(0, at);
  TEST_ASSERT_EQUAL(1, h.record_count);
  ok = ok && put(60, T0 + DAY, 500, 1);
  next_page(db);
  ok = ok && put(61, T0 + 2 * DAY, 50, 1);
  const uint64_t revision = db->write_revision;
  overwrite(db, old + at + sizeof(h) + h.record_length - sizeof(revision), &revision, sizeof(revision));
  const size_t n = list_pages(db, s_pages, 64);
  for (size_t i = 0; i < n; i++) make_old(db, &s_pages[i], 0);
  reopen(db);
  const bool dropped = drop_page(db);
  const size_t oldest = look(1, 0, 0, 0).points, younger = look(60, 0, 0, 0).points;
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(dropped);
  TEST_ASSERT_EQUAL_MESSAGE(500, younger, "a younger page went first");
  TEST_ASSERT_EQUAL(1, oldest);
}

TEST_CASE("clearing: of two pages with a last point, the current one is kept", "[clearing][full_old_tie]") {
  // Both hold the newest time of a series that has stopped, and go in one step.
  // The page with the newer version seems the older one, because of its first record.
  timeseries_db_t *db = open_empty(29);
  bool ok = put(1, T0, 50, 1);
  next_page(db);
  ok = ok && put(30, T0, 5, 1) && put(1, T0, 50, 2);
  set_revision(db, 1, 0);
  next_page(db);
  ok = ok && put(10, T0 + 5 * DAY, 100, 1);
  const size_t n = list_pages(db, s_pages, 64);
  for (size_t i = 0; i < n; i++) make_old(db, &s_pages[i], 0);
  reopen(db);
  const found_t before = look(1, 0, 0, 0);
  (void)clear_bytes(db, 2 * s_pages[0].header.page_size);  // false: the last point takes a page
  const size_t left = list_pages(db, s_pages, 64);
  const found_t after = look(1, 0, 0, 0);
  close_empty(db);
  printf("FULL_OLD_TIE %u pages, then %u; the last point has version %d, before %d\n", (unsigned)n, (unsigned)left,
         after.newest_version, before.newest_version);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL(3, n);
  TEST_ASSERT_EQUAL(2, before.newest_version);
  TEST_ASSERT_EQUAL(1, after.points);
  TEST_ASSERT_EQUAL_MESSAGE(2, after.newest_version, "the last point is a replaced one");
}

// The page that holds these goes first, whatever is in it: its first record, that of
// next_page(), seems the oldest. A page with later data of another series follows.
static void goes_first(timeseries_db_t *db) {
  set_revision(db, 1, 1);
  next_page(db);
  TEST_ASSERT_TRUE(put(10, T0 + 5 * DAY, 100, 1));
  const size_t n = list_pages(db, s_pages, 64);
  for (size_t i = 0; i < n; i++) make_old(db, &s_pages[i], 0);
  reopen(db);
}

TEST_CASE("clearing: all records in a page tell what it had replaced", "[clearing][full_old_two_records]") {
  // The first record of the series has the newer versions, not its last one.
  timeseries_db_t *db = open_empty(91);
  db->write_revision += 10;  // goes_first() needs one below all others
  bool ok = put(1, T0, 50, 1);
  next_page(db);
  ok = ok && put(1, T0, 50, 2) && put(1, T0 + 1000 * MINUTE, 40, 2);
  goes_first(db);
  const found_t before = look(1, 0, 0, 2);
  ok = ok && drop_page(db);
  const found_t after = look(1, 0, 0, 2);
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL(90, before.points);
  TEST_ASSERT_EQUAL(0, before.older);
  TEST_ASSERT_EQUAL_MESSAGE(0, after.older, "replaced values show again");
  TEST_ASSERT_EQUAL(1, after.points);
  TEST_ASSERT_EQUAL_UINT64(T0 + 1039 * MINUTE, after.newest);
}

TEST_CASE("clearing: a damaged record in a page takes nothing with it", "[clearing][full_old_damaged]") {
  // Its times cannot be read. Another page has older versions of them, which show now.
  timeseries_db_t *db = open_empty(93);
  db->write_revision += 10;
  bool ok = put(1, T0, 50, 1);
  next_page(db);
  ok = ok && put(1, T0, 40, 2);
  const size_t n = list_pages(db, s_pages, 64);
  timeseries_field_data_header_t h;
  const uint32_t at = find_record(db, &s_pages[n - 1], 1, &h);
  TEST_ASSERT_NOT_EQUAL(0, at);
  TEST_ASSERT_EQUAL(40, h.record_count);
  const uint32_t record = s_pages[n - 1].offset + at + sizeof(h), length_of_times = 7;
  goes_first(db);
  // Not before: a start takes it for a write that was cut off, and deletes it.
  overwrite(db, record, &length_of_times, sizeof(length_of_times));
  const bool dropped = drop_page(db);
  const size_t left = look(1, 0, 0, 0).points;
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(dropped);
  TEST_ASSERT_EQUAL_MESSAGE(50, left, "a record that had not been replaced is gone");
}

TEST_CASE("clearing: an impossible revision does not make a last point the current one", "[clearing][full_old_impossible]") {
  // Two records in the page end with the same point. That of the first is damaged.
  timeseries_db_t *db = open_empty(94);
  db->write_revision += 10;
  bool ok = put(60, T0, 5, 1);
  next_page(db);
  ok = ok && put(1, T0, 50, 1) && put(1, T0 + 10 * MINUTE, 40, 2);
  const size_t n = list_pages(db, s_pages, 64);
  timeseries_field_data_header_t h;
  const uint32_t at = find_record(db, &s_pages[n - 1], 1, &h);
  TEST_ASSERT_NOT_EQUAL(0, at);
  TEST_ASSERT_EQUAL(50, h.record_count);
  const uint64_t impossible = UINT64_MAX - 5;
  const uint32_t revision = s_pages[n - 1].offset + at + sizeof(h) + h.record_length - sizeof(impossible);
  goes_first(db);
  overwrite(db, revision, &impossible, sizeof(impossible));  // as above
  const bool dropped = drop_page(db);
  const found_t left = look(1, 0, 0, 2);
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(dropped);
  TEST_ASSERT_EQUAL(1, left.points);
  TEST_ASSERT_EQUAL_UINT64(T0 + 49 * MINUTE, left.newest);
  TEST_ASSERT_EQUAL_MESSAGE(0, left.older, "the last point is a replaced one");
}

TEST_CASE("clearing: a series that goes on in two other pages counts once", "[clearing][full_twice_elsewhere]") {
  // The look for series that end with the page is over when all go on elsewhere.
  // Series 1 does so in the last two pages, series 2 in the one before.
  timeseries_db_t *db = open_empty(95);
  const uint64_t last = T0 + 149 * MINUTE;
  bool ok = put(1, T0, 150, 1) && put(2, T0, 150, 1) && to_highest_level(db);
  TEST_ASSERT_EQUAL(1, list_pages(db, s_pages, 64));
  ok = ok && put(2, last, 1, 2);
  next_page(db);
  ok = ok && put(1, last, 1, 2);
  next_page(db);
  ok = ok && put(1, last, 1, 3) && drop_page(db);
  const found_t one = look(1, 0, 0, 3), two = look(2, 0, 0, 2);
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL(1, one.points);
  TEST_ASSERT_EQUAL(0, one.older);
  TEST_ASSERT_EQUAL(1, two.points);
  TEST_ASSERT_EQUAL_MESSAGE(0, two.older, "a replaced value was stored again");
}

TEST_CASE("clearing: of two records with a last point, the later one is kept", "[clearing][full_same_end]") {
  timeseries_db_t *db = open_empty(47);
  bool ok = put(1, T0, 50, 1) && put(1, T0 + 10 * MINUTE, 40, 2) && put(3, T0, 5, 1);
  next_page(db);
  ok = ok && put(10, T0 + 5 * DAY, 100, 1);
  const bool dropped = drop_page(db);
  const found_t after = look(1, 0, 0, 0);
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(dropped);
  TEST_ASSERT_EQUAL(1, after.points);
  TEST_ASSERT_EQUAL_MESSAGE(2, after.newest_version, "the last point is a replaced one");
}

TEST_CASE("clearing: a page that comes back to its place takes records at its end", "[clearing][full_place_again]") {
  // Rewritten without its deleted records, the newest page of level 0 keeps its
  // number. In time it is where it was before, with fewer records in it.
  timeseries_db_t *db = open_empty(31);
  bool ok = true;
  for (int s = 1; ok && s <= 60; s++) ok = put(s, T0, 5, 1);
  TEST_ASSERT_EQUAL(1, list_pages(db, s_pages, 64));
  uint32_t place = 0, seen = 0, rewritten = 0, back = 0;
  for (; ok && rewritten < 55 && !back; rewritten++) {
    list_pages(db, s_pages, 64);
    ok = delete_record(db, &s_pages[0], 0);
    const uint32_t from = s_pages[0].offset;
    ok = ok && timeseries_compact_page_list(db, &from, 1);
    list_pages(db, s_pages, 64);
    if (rewritten == 1) {
      place = s_pages[0].offset;
      seen = (unsigned)look(60, 0, 0, 0).points;  // the query remembers how much of the page is used
      // The regions that follow are taken: the next pages go to few places.
      hold_all_but(db, 128 * 1024);
    }
    back = rewritten > 1 && s_pages[0].offset == place;
  }
  ok = ok && put(70, T0, 5, 1);
  const size_t found = look(70, 0, 0, 0).points;
  close_empty(db);
  printf("FULL_PLACE_AGAIN after %u rewrites %s, %u of 5 points found\n", (unsigned)rewritten,
         back ? "in the same place" : "not back", (unsigned)found);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL(5, seen);
  TEST_ASSERT_TRUE_MESSAGE(back, "the page did not come back");
  TEST_ASSERT_EQUAL_MESSAGE(5, found, "stored points are not found");
}

#if CONFIG_IDF_TARGET_LINUX
TEST_CASE("clearing: an expiration that breaks off shows no replaced value", "[clearing][full_expire_broken]") {
  // The page with the newer version of the same points comes first in the
  // partition. One flash operation fails, a different one each time; at first, the
  // page with the older version cannot be marked as gone at all.
  char what[100] = "";
  unsigned broken = 0;
  bool all_done = false;
  for (size_t nth = 0; nth < 60 && !all_done; nth++) {
    timeseries_db_t *db = open_empty(37);
    bool ok = put(1, T0, 500, 2);
    set_revision(db, 500, 60);
    next_page(db);
    ok = ok && put(1, T0, 499, 1);
    set_revision(db, 499, 50);
    TEST_ASSERT_EQUAL(2, list_pages(db, s_pages, 64));
    TEST_ASSERT_LESS_THAN(s_pages[1].offset, s_pages[0].offset);
    const uint32_t numbers[2] = {s_pages[0].header.sequence_num, s_pages[1].header.sequence_num};
    for (int i = 0; i < 2; i++)
      overwrite(db, s_pages[i].offset + offsetof(timeseries_page_header_t, sequence_num), &numbers[1 - i],
                sizeof(numbers[0]));
    reopen(db);
    const found_t before = look(1, 0, 0, 2);
    if (nth) (void)tsdb_test_fail_one_flash_op(nth);
    else tsdb_test_worn_region(s_pages[1].offset, s_pages[1].offset + 16, 1, false);
    const bool expired = tsdb_expire_bytes_held(db, 3 * 1024);
    const bool hit = tsdb_test_fail_one_flash_op(0) || !nth;
    tsdb_test_worn_region(0, 0, 0, false);
    const found_t after = look(1, 0, 0, 2);
    close_empty(db);
    TEST_ASSERT_TRUE(ok);
    TEST_ASSERT_EQUAL(500, before.points);
    TEST_ASSERT_EQUAL(0, before.older);
    all_done = !hit;
    if (all_done && (!expired || after.points == 500))
      snprintf(what, sizeof(what), "nothing failed, but it did not expire");
    broken += !expired;
    if (after.older && !what[0])
      snprintf(what, sizeof(what), "after operation %u failed: %u replaced values", (unsigned)nth, (unsigned)after.older);
  }
  printf("FULL_EXPIRE_BROKEN broken off %u times, %s\n", broken, what[0] ? what : "no replaced value");
  TEST_ASSERT_TRUE_MESSAGE(!what[0], what);
  TEST_ASSERT_TRUE(all_done);
  TEST_ASSERT_GREATER_THAN(0, broken);
}

typedef struct {
  timeseries_db_t *db;
  volatile bool started, done;
} reclaim_t;
static reclaim_t s_reclaim;
static void reclaiming_task(void *arg) {
  (void)arg;
  s_reclaim.started = true;
  (void)tsdb_reclaim_deleted_held(s_reclaim.db, true, NULL);
  s_reclaim.done = true;
  vTaskDelete(NULL);
}
// Within a step of the clearing, which holds the write mutex: the background
// task begins to reclaim, and has to wait.
static bool reclaim_begins(size_t offset, const void *buffer, size_t size) {
  (void)offset, (void)buffer, (void)size;
  if (xSemaphoreTake(s_reclaim.db->flash_write_mutex, 0) == pdTRUE) {
    xSemaphoreGive(s_reclaim.db->flash_write_mutex);
    return false;
  }
  tsdb_audit_on_post_read(NULL);
  if (xTaskCreate(reclaiming_task, "reclaim", 16384, NULL, tskIDLE_PRIORITY + 1, NULL) == pdPASS)
    vTaskDelay(pdMS_TO_TICKS(300));
  return false;
}
TEST_CASE("clearing: the leave to use the reserves ends with the step", "[clearing][full_reserve_leave]") {
  timeseries_db_t *db = open_empty(41);
  bool ok = put(1, T0, 500, 1);
  next_page(db);
  ok = ok && put(2, T0, 50, 1) && put(3, T0, 50, 1);
  next_page(db);
  ok = ok && put(4, T0, 50, 1);
  const size_t n = list_pages(db, s_pages, 64);
  TEST_ASSERT_EQUAL(3, n);
  // Something to reclaim, in the second page.
  ok = ok && delete_record(db, &s_pages[1], 1);
  s_reclaim = (reclaim_t){.db = db};
  tsdb_audit_on_post_read(reclaim_begins);
  ok = ok && drop_page(db);
  tsdb_audit_on_post_read(NULL);
  for (int i = 0; i < 1000 && s_reclaim.started && !s_reclaim.done; i++) vTaskDelay(pdMS_TO_TICKS(10));
  // A reserve that only a task with leave may touch.
  const uint32_t reserve = db->space.insert_reserve;
  db->space.insert_reserve = db->partition->size;
  const bool leave = tsdb_insert_page_fits(db, true, false);
  db->space.insert_reserve = reserve;
  const bool ran = s_reclaim.done;
  close_empty(db);
  printf("FULL_RESERVE_LEAVE reclaimed %d, still has leave %d\n", ran, leave);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(ran);
  TEST_ASSERT_FALSE_MESSAGE(leave, "inserts of this task may use the reserves from now on");
}
#endif

TEST_CASE("clearing: records go to the newest page of level 0, whatever space others have", "[clearing][full_newest_level0]") {
  // The other half of the order. An older page is left with space if a
  // compaction that had read it broke off.
  timeseries_db_t *db = open_empty(17);
  bool ok = put(1, T0, 50, 1);
  page_t *const pages = s_pages;
  TEST_ASSERT_EQUAL(1, list_pages(db, pages, 64));
  db->compaction_claimed_pages[0] = pages[0].offset;
  db->compaction_claimed_count = 1;
  db->last_l0_cache_valid = false;
  ok = ok && put(1, T0, 50, 2);
  db->compaction_claimed_count = 0;
  db->last_l0_cache_valid = false;
  ok = ok && put(1, T0, 1, 3);
  const size_t n = list_pages(db, pages, 64);
  const found_t before = look(1, T0, T0, 3);
  ok = ok && drop_page(db);
  const found_t after = look(1, T0, T0, 3);
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL(2, n);
  TEST_ASSERT_EQUAL(0, before.older);
  TEST_ASSERT_EQUAL(1, after.points);
  TEST_ASSERT_EQUAL_MESSAGE(0, after.older, "a replaced value shows again");
}

TEST_CASE("clearing: a page rewritten within its level keeps its number", "[clearing][full_numbers_kept]") {
  // The order of the pages rests on it. Rewritten are pages with deleted
  // records, with records that an expiration cuts, or out of order. The mark
  // stays as well, and what is merged from pages without it gets none.
  page_t *const before = s_pages, *const after = s_pages_after;
  char what[100] = "";
  for (int way = 0; way < 4 && !what[0]; way++) {
    timeseries_db_t *db = open_empty(11 + way);
    bool ok = put(1, T0, 600, 1) && put(2, T0 + 300 * MINUTE, 600, 1) && to_highest_level(db) &&
              put(3, T0 + 2 * DAY, 600, 1) && to_highest_level(db) && put(4, T0 + 3 * DAY, 600, 1) &&
              to_highest_level(db) && put(20, T0 + 9 * DAY, 10, 1);
    size_t n = list_pages(db, before, 64);
    const bool unmarked = way == 1;
    if (unmarked) {
      make_old(db, &before[0], 0);
      reopen(db);
    }
    if (way < 2) {
      timeseries_field_data_header_t h;
      const uint32_t at = find_record(db, &before[0], 0, &h);
      const uint8_t flags = h.flags & (uint8_t)~TSDB_FIELDDATA_FLAG_DELETED;
      TEST_ASSERT_EQUAL(ESP_OK, esp_partition_write(db->partition, before[0].offset + at +
                                                    offsetof(timeseries_field_data_header_t, flags), &flags, 1));
      ok = ok && timeseries_compact_page_list(db, &before[0].offset, 1);
    } else if (way == 2) {
      ok = ok && tsdb_expire_bytes_held(db, 1024);
    } else {
      bool no_room = false;
      ok = ok && tsdb_sort_page_held(db, before[0].offset, before[0].header.page_size,
                                     before[0].header.field_data_level, &no_room);
    }
    TEST_ASSERT_TRUE(ok);
    n = list_pages(db, after, 64);
    if (after[0].offset == before[0].offset) snprintf(what, sizeof(what), "way %d: not rewritten", way);
    else if (after[0].header.sequence_num != before[0].header.sequence_num ||
             after[0].header.field_data_level != before[0].header.field_data_level)
      snprintf(what, sizeof(what), "way %d: number %u became %u", way, (unsigned)before[0].header.sequence_num,
               (unsigned)after[0].header.sequence_num);
    else if ((after[0].header.order_mark == TSDB_PAGE_IN_ORDER) == unmarked)
      snprintf(what, sizeof(what), "way %d: mark %04x", way, after[0].header.order_mark);
    TEST_ASSERT_GREATER_THAN(3, n);
    close_empty(db);
  }
  // Level 0 with one page of earlier firmware, the first or the last one.
  bool merged = true;
  uint16_t mark_of_mixed[4], mark_of_new = 0;
  for (int way = 0; way < 4; way++) {
    timeseries_db_t *db = open_empty(15);
    TEST_ASSERT_TRUE(put(1, T0, PUT_MAX, 1));
    size_t n = list_pages(db, before, 64);
    TEST_ASSERT_GREATER_THAN(1, n);
    for (size_t i = 0; i < n; i++) TEST_ASSERT_EQUAL_HEX16(TSDB_PAGE_IN_ORDER, before[i].header.order_mark);
    s_no_mark = way < 2 ? 0xFFFF : 0x4F50;
    make_old(db, &before[way % 2 ? n - 1 : 0], 0);
    s_no_mark = 0xFFFF;
    reopen(db);
    merged = merged && to_highest_level(db);
    n = list_pages(db, after, 64);
    mark_of_mixed[way] = after[0].header.order_mark;
    TEST_ASSERT_TRUE(put(2, T0, PUT_MAX, 1) && to_highest_level(db));
    n = list_pages(db, after, 64);
    mark_of_new = after[n - 1].header.order_mark;
    close_empty(db);
  }
  TEST_ASSERT_TRUE_MESSAGE(!what[0], what);
  TEST_ASSERT_TRUE(merged);
  for (int way = 0; way < 4; way++)
    TEST_ASSERT_NOT_EQUAL_MESSAGE(TSDB_PAGE_IN_ORDER, mark_of_mixed[way], "merged from a page without the mark");
  TEST_ASSERT_EQUAL_HEX16(TSDB_PAGE_IN_ORDER, mark_of_new);
}

// ---- the newest points ----

// Pages of four series, one page per compaction, `days` days from t0 on.
static bool four_series(timeseries_db_t *db, uint64_t t0, int days) {
  bool ok = true;
  for (int d = 0; ok && d < days; d++) {
    for (int k = 0; ok && k < 4; k++) ok = put(10 + k, t0 + d * DAY, 600, 1);
    ok = ok && to_highest_level(db);
  }
  return ok;
}

TEST_CASE("clearing: a series that has stopped keeps its last point", "[clearing][full_stopped_series]") {
  // The first page holds much old data and two series that end there: one long
  // ago, one with points ahead of all others.
  timeseries_db_t *db = open_empty(32);
  bool ok = put(1, T0, PUT_MAX, 1) && put(2, T0, 5, 1) && put(3, T0 + 100 * DAY, 5, 1) && to_highest_level(db) &&
            four_series(db, T0 + 10 * DAY, 6);
  const uint32_t used = tsdb_pagecache_get_total_active_size(db);
  bool there = true;
  size_t steps = 0, others = 0;
  for (; ok && steps < 40 && drop_page(db); steps++) {
    there = there && look(1, 0, 0, 0).newest == T0 + (PUT_MAX - 1) * MINUTE && look(2, 0, 0, 0).newest == T0 + 4 * MINUTE &&
            look(3, 0, 0, 0).newest == T0 + 100 * DAY + 4 * MINUTE;
    for (int s = 10; s < 14; s++) {
      there = there && look(s, 0, 0, 0).newest == T0 + 15 * DAY + 599 * MINUTE;
      if (!steps) others += look(s, 0, 0, 0).points;
    }
  }
  const size_t left = look(1, 0, 0, 0).points + look(2, 0, 0, 0).points + look(3, 0, 0, 0).points;
  const uint32_t used_last = tsdb_pagecache_get_total_active_size(db);
  close_empty(db);
  printf("FULL_STOPPED_SERIES %u pages dropped, %u -> %u KB, %u points left of the three\n", (unsigned)steps,
         (unsigned)(used / 1024), (unsigned)(used_last / 1024), (unsigned)left);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_GREATER_THAN(5, steps);
  TEST_ASSERT_TRUE_MESSAGE(there, "the newest point of a series went");
  TEST_ASSERT_EQUAL_MESSAGE(6 * 4 * 600, others, "newer data went instead of that of the stopped series");
  TEST_ASSERT_EQUAL_MESSAGE(3, left, "more than the last points are kept");
  TEST_ASSERT_LESS_THAN(used / 4, used_last);
}

TEST_CASE("clearing: the last point is not stored again if a newer value is elsewhere", "[clearing][full_last_replaced]") {
  // The page written last has only an older point of the series. The one before
  // it has the new value of the newest point.
  timeseries_db_t *db = open_empty(35);
  const uint64_t last = T0 + (PUT_MAX - 1) * MINUTE;
  bool ok = put(1, T0, PUT_MAX, 1) && to_highest_level(db) && put(1, last, 1, 2) && put(10, T0 + 5 * DAY, PUT_MAX, 1) &&
            put(1, T0 + 10 * MINUTE, 1, 2);
  ok = ok && drop_page(db);
  const found_t all = look(1, 0, 0, 0);
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL(2, all.points);
  TEST_ASSERT_TRUE(all.newest == last);
  TEST_ASSERT_EQUAL_MESSAGE(2, all.newest_version, "a replaced value shows again");
}

TEST_CASE("clearing: last points that were stored again do not keep other pages from going", "[clearing][full_last_level0]") {
  // Nothing is compacted yet, as after a large batch. The first page holds the
  // end of a series; stored again, it stands behind all that was written before.
  timeseries_db_t *db = open_empty(37);
  bool ok = put(2, T0, 5, 1);
  for (int i = 0; ok && i < 4; i++) ok = put(10, T0 + (uint64_t)i * PUT_MAX * MINUTE, PUT_MAX, 1);
  page_t *const pages = s_pages;
  const size_t n = list_pages(db, pages, 64);
  size_t steps = 0;
  bool there = true;
  for (; ok && steps < 40 && drop_page(db); steps++)
    there = there && look(2, 0, 0, 0).newest == T0 + 4 * MINUTE &&
            look(10, 0, 0, 0).newest == T0 + (4 * PUT_MAX - 1) * MINUTE;
  const size_t left = look(10, 0, 0, 0).points;
  const uint32_t counted = atomic_load(&db->l0_page_count), level0 = (uint32_t)list_pages(db, pages, 64);
  close_empty(db);
  printf("FULL_LAST_LEVEL0 %u pages, %u dropped, %u points left\n", (unsigned)n, (unsigned)steps, (unsigned)left);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE_MESSAGE(there, "the newest point of a series went");
  TEST_ASSERT_GREATER_OR_EQUAL_MESSAGE(n - 1, steps, "pages with old data stayed");
  TEST_ASSERT_LESS_THAN(PUT_MAX, left);
  TEST_ASSERT_EQUAL_UINT32_MESSAGE(level0, counted, "pages of level 0 counted wrongly");
}

TEST_CASE("clearing: a late correction goes after what it corrected", "[clearing][full_newest_overlap]") {
  // Series 2: 20 points, of which the first eight are corrected much later. The
  // record with the original ones also holds the newest point.
  timeseries_db_t *db = open_empty(33);
  bool ok = put(2, T0, 20, 1) && put(3, T0 + 50 * DAY, PUT_MAX, 1) && to_highest_level(db) &&
            four_series(db, T0 - 2 * DAY, 3) && put(2, T0, 8, 2) && put(1, T0 - 9 * DAY, PUT_MAX, 1) &&
            to_highest_level(db) && put(20, T0, 10, 1);
  bool right = true;
  size_t steps = 0;
  for (; ok && right && steps < 40 && drop_page(db); steps++) {
    const found_t all = look(2, 0, 0, 0), corrected = look(2, T0, T0 + 7 * MINUTE, 2);
    right = all.newest == T0 + 19 * MINUTE && !corrected.older && (steps || (corrected.points == 8 && all.points == 9));
  }
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE(right);
  TEST_ASSERT_GREATER_THAN(4, steps);
}

// ---- how much goes ----

#if CONFIG_IDF_TARGET_LINUX
enum { MANY = 90, MANY_POINTS = 200 };
#else
enum { MANY = 70, MANY_POINTS = 100 };  // each step takes minutes under QEMU
#endif
static bool many_history(timeseries_db_t *db, uint64_t t0, int rounds) {
  bool ok = true;
  for (int round = 0; ok && round < rounds; round++) {
    for (int s = 0; ok && s < MANY; s++) ok = put(s, t0 + (uint64_t)round * MANY_POINTS * MINUTE, MANY_POINTS, 1);
    ok = ok && to_highest_level(db);
  }
  return ok;
}
static size_t many_total(void) {
  size_t total = 0;
  for (int s = 0; s < MANY; s++) total += look(s, 0, 0, 0).points;
  return total;
}

TEST_CASE("clearing: a little space takes a little history, whatever the times and however many series",
          "[clearing][full_many_series]") {
  // More series than an expiration cuts in one round (64), and one time far from
  // the rest: from before the clock was set, or years ahead, or after months off.
  static const char *const names[] = {"nothing else", "a point at 1970", "a point in ten years", "seven months off"};
  char what[160] = "";
#if CONFIG_IDF_TARGET_LINUX
  enum { KINDS = 4 };
#else
  enum { KINDS = 2 };
#endif
  for (int kind = 0; kind < KINDS; kind++) {
    for (int expire = 0; expire < 2; expire++) {
      timeseries_db_t *db = open_empty(11);
      bool ok = many_history(db, T0, kind == 3 ? 3 : 5);
      if (kind == 1) ok = ok && put(0, 5000, 1, 1);
      if (kind == 2) ok = ok && put(0, T0 + 3650 * DAY, 1, 1);
      if (kind == 3) ok = ok && many_history(db, T0 + 210 * DAY, 2);
      const size_t before = many_total();
      const uint32_t used = tsdb_pagecache_get_total_active_size(db), asked = used / 8;
#if CONFIG_IDF_TARGET_LINUX
      tsdb_audit_reset_reads();
#endif
      ok = ok && (expire ? tsdb_expire_bytes_held(db, asked) : clear_bytes(db, asked));
#if CONFIG_IDF_TARGET_LINUX
      const size_t read = tsdb_audit_read_bytes();
#else
      const size_t read = 0;
#endif
      const uint32_t left = tsdb_pagecache_get_total_active_size(db);
      const size_t after = many_total();
      const uint64_t ahead = look(0, 0, 0, 0).newest;
      close_empty(db);
      printf("FULL_MANY_SERIES %s, %s: %u -> %u KB, %u of %u points, %u KB read\n", names[kind],
             expire ? "expired" : "cleared", (unsigned)(used / 1024), (unsigned)(left / 1024), (unsigned)after,
             (unsigned)before, (unsigned)(read / 1024));
      if (what[0]) continue;
      if (!ok || used - left < asked / 4 * 3 || after < before / 10 * 7)
        snprintf(what, sizeof(what), "%s, expire %d: %u of %u points left", names[kind], expire, (unsigned)after,
                 (unsigned)before);
      else if (!expire && read > used)
        snprintf(what, sizeof(what), "%s: %u KB read to clear %u of %u KB", names[kind], (unsigned)(read / 1024),
                 (unsigned)((used - left) / 1024), (unsigned)(used / 1024));
      else if (kind == 2 && ahead != T0 + 3650 * DAY)
        snprintf(what, sizeof(what), "the point ahead went");
    }
  }
  TEST_ASSERT_TRUE_MESSAGE(!what[0], what);
}

TEST_CASE("clearing: series with times ahead do not push out the latest data of others", "[clearing][full_forecast]") {
  // Some series also store a forecast for the next week.
  enum { ROUNDS = 6 };
  timeseries_db_t *db = open_empty(21);
  bool ok = true;
  const uint64_t length = MANY_POINTS * MINUTE;
  for (int round = 0; ok && round < ROUNDS; round++) {
    for (int s = 7; ok && s < MANY; s += 18) ok = put(s, T0 + round * length + 7 * DAY, 24, 1);
    ok = ok && many_history(db, T0 + round * length, 1);
  }
  const uint32_t used = tsdb_pagecache_get_total_active_size(db);
  ok = ok && clear_bytes(db, used / 2);
  size_t latest = 0, expected = 0;
  for (int s = 0; ok && s < MANY; s++) {
    if (s % 18 == 7) continue;
    latest += look(s, T0 + (ROUNDS - 1) * length, 0, 0).points;
    expected += MANY_POINTS;
  }
  const uint32_t left = tsdb_pagecache_get_total_active_size(db);
  close_empty(db);
  printf("FULL_FORECAST %u -> %u KB, %u of %u latest points\n", (unsigned)(used / 1024), (unsigned)(left / 1024),
         (unsigned)latest, (unsigned)expected);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_LESS_THAN(used, left);
  TEST_ASSERT_EQUAL_MESSAGE(expected, latest, "the latest data was cleared before older data");
}

// ---- inserts ----

typedef struct {
  volatile bool stop, stopped;
  volatile int stored;
  SemaphoreHandle_t ready;
} catching_up_t;
static void catching_up_logger(void *arg) {
  catching_up_t *c = arg;
  // What came before the clearing began may go.
  timeseries_db_t *db = timeseries_get_db_handle();
  const uint32_t usable = tsdb_usable_free_after_readers(db);
  xSemaphoreGive(c->ready);
  while (!c->stop && tsdb_usable_free_after_readers(db) <= usable) vTaskDelay(1);
  for (; !c->stop; vTaskDelay(1))
    if (c->stored < 10 && put(9, T0 + (1000 + c->stored * PUT_MAX) * MINUTE, PUT_MAX, 1)) c->stored++;
  c->stopped = true;
  vTaskDelete(NULL);
}
TEST_CASE("clearing: a point written while old data is cleared stays, however old its time",
          "[clearing][full_later_points]") {
  // A logger that is behind, or one that catches up: its points are the oldest
  // of all. The clearing goes on until nothing else is left. Meanwhile the page
  // that was the newest at the beginning fills up, and others come behind it.
  timeseries_db_t *db = open_empty(41);
  bool ok = four_series(db, T0 + 10 * DAY, 4) && put(9, T0, 100, 1);
  page_t *const pages = s_pages;
  const size_t before = list_pages(db, pages, 64);
  catching_up_t c = {.ready = xSemaphoreCreateBinary()};
  TEST_ASSERT_NOT_NULL(c.ready);
  TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(catching_up_logger, "logger", 16384, &c, tskIDLE_PRIORITY + 2, NULL));
  xSemaphoreTake(c.ready, portMAX_DELAY);
  size_t dropped = 0;
  (void)tsdb_drop_oldest(db, UINT32_MAX, SIZE_MAX, &dropped, NULL);
  c.stop = true;
  while (!c.stopped) vTaskDelay(1);
  vSemaphoreDelete(c.ready);
  const size_t there = look(9, T0 + 1000 * MINUTE, 0, 0).points;
  close_empty(db);
  printf("FULL_LATER_POINTS %u of %u pages dropped, %u of %d points there\n", (unsigned)dropped, (unsigned)before,
         (unsigned)there, c.stored * PUT_MAX);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL(before - 1, dropped);
  TEST_ASSERT_GREATER_THAN(0, c.stored);
  TEST_ASSERT_EQUAL_MESSAGE(c.stored * PUT_MAX, there, "points written meanwhile went");
}

// Many points at once, as from a logger that reports once a day.
static bool put_batch(uint64_t from, int version) {
  bool ok = true;
  for (int s = 0; ok && s < 25; s++) ok = put(s, from, PUT_MAX, version);
  return ok;
}

TEST_CASE("clearing: an insert makes room itself", "[clearing][full_insert_time]") {
  // The background task is busy with something long, or cannot be created. A
  // batch much larger than the free space is stored all the same, at once.
#if CONFIG_IDF_TARGET_LINUX
  enum { WAYS = 2 };
#else
  enum { WAYS = 1 };
#endif
  for (int way = 0; way < WAYS; way++) {
    timeseries_db_t *db = open_empty(3);
    bool ok = put_batch(T0, 1) && put_batch(T0 + DAY, 1) && to_highest_level(db);
    hold_all_but(db, 80 * 1024);
#if CONFIG_IDF_TARGET_LINUX
    if (way) {
      atomic_store(&db->compaction_in_progress, false);
      tsdb_test_fail_task_creation(true);
    }
#endif
    int refused = 0;
    int64_t longest = 0;
    size_t kept = 0;
    for (int day = 2; ok && day < 4; day++) {
      for (int s = 0; s < 25; s++) {
        const int64_t start = esp_timer_get_time();
        if (!put(s, T0 + day * DAY, PUT_MAX, 1)) refused++;
        const int64_t took = esp_timer_get_time() - start;
        if (took > longest) longest = took;
      }
      kept = 0;
      for (int s = 0; s < 25; s++) kept += look(s, T0 + day * DAY, 0, 0).points;
    }
#if CONFIG_IDF_TARGET_LINUX
    if (way) {
      tsdb_test_fail_task_creation(false);
      atomic_store(&db->compaction_in_progress, true);
    }
#endif
    close_empty(db);
    printf("FULL_INSERT_TIME %s: %d of 50 refused, longest %d ms, %u of %u points of the last batch\n",
           way ? "no background task" : "background task busy", refused, (int)(longest / 1000), (unsigned)kept,
           25 * PUT_MAX);
    TEST_ASSERT_TRUE(ok);
    TEST_ASSERT_EQUAL_MESSAGE(0, refused, "points were refused");
#if CONFIG_IDF_TARGET_LINUX
    TEST_ASSERT_LESS_THAN_MESSAGE(2000, (int)(longest / 1000), "one insert took too long");
#endif
    TEST_ASSERT_GREATER_THAN_MESSAGE(0, kept, "nothing of the last batch is there");
  }
}

TEST_CASE("clearing: a new series is stored on a full partition", "[clearing][full_new_series]") {
  // The entry that registers it needs a metadata page, and there is no room for
  // one. Known series do not come to the rescue: all inserts are new ones.
  enum { SERIES = 12, POINTS = 200, NEW = 160 };
  timeseries_db_t *db = open_empty(9);
  const typeof(db->space) space = db->space;
  db->space.drop_oldest = true;
  bool ok = true;
  for (int round = 0; ok && round < 12; round++)
    for (int s = 0; ok && s < SERIES; s++) ok = put(s, T0 + (uint64_t)round * POINTS * MINUTE, POINTS, 1);
  ok = ok && to_highest_level(db);
  atomic_store(&db->compaction_in_progress, false);
  // As after a restart in the middle of a maintenance that used the reserve.
  hold_all_but(db, 64 * 1024);
  db->space.clear_free = 0;
  db->space.maintenance_reserve = tsdb_usable_free(db);
  int refused = 0;
  for (int s = 100; ok && s < 100 + NEW; s++) refused += !put(s, T0 + 1000 * DAY, 1, 1);
  size_t stored = 0, total = 0;
  for (int s = 100; ok && s < 100 + NEW; s++) stored += look(s, 0, 0, 0).points;
  for (int s = 0; ok && s < SERIES; s++) total += look(s, 0, 0, 0).points;
  wait_for_maintenance(db);
  db->space = space;
  close_empty(db);
  printf("FULL_NEW_SERIES %d of %d new series refused, %u stored; history %u points\n", refused, NEW, (unsigned)stored,
         (unsigned)total);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL_MESSAGE(0, refused, "inserts of new series were refused");
  TEST_ASSERT_EQUAL_MESSAGE(NEW, stored, "a new series cannot be read");
  TEST_ASSERT_GREATER_THAN_MESSAGE(SERIES * POINTS * 6, total, "most of the history was dropped");
}

typedef struct {
  timeseries_db_t *db;
  SemaphoreHandle_t entered, leave;
  volatile int done, inserted;
} waiting_t;
// Until so many inserts have found no room since the count was `from`: they wait.
static bool wait_for_no_room(timeseries_db_t *db, uint32_t from, uint32_t times) {
  for (int i = 0; i < 2000 && atomic_load(&db->no_room_count) - from < times; i++) vTaskDelay(pdMS_TO_TICKS(10));
  return atomic_load(&db->no_room_count) - from >= times;
}
static void holding_reader(void *arg) {
  waiting_t *w = arg;
  const int slot = tsdb_epoch_enter(w->db);
  xSemaphoreGive(w->entered);
  xSemaphoreTake(w->leave, portMAX_DELAY);
  tsdb_epoch_exit(w->db, slot);
  w->done++;
  vTaskDelete(NULL);
}
static void new_series_inserter(void *arg) {
  waiting_t *w = arg;
  for (int s = 100; s < 260; s++) {
    if (!put(s, T0 + 1000 * DAY, 1, 1)) break;
    w->inserted++;
  }
  w->done++;
  vTaskDelete(NULL);
}
TEST_CASE("clearing: an insert that waits for space holds up nobody else", "[clearing][full_insert_mutex]") {
  // It needs a metadata page. Space is there, but a query may still read it.
  timeseries_db_t *db = open_empty(9);
  const typeof(db->space) space = db->space;
  bool ok = true;
  for (int round = 0; ok && round < 10; round++)
    for (int s = 0; ok && s < 12; s++) ok = put(s, T0 + (uint64_t)round * 200 * MINUTE, 200, 1);
  ok = ok && to_highest_level(db);
  hold_all_but(db, 64 * 1024);
  db->space.clear_free = 0;
  waiting_t w = {.db = db, .entered = xSemaphoreCreateBinary(), .leave = xSemaphoreCreateBinary()};
  TEST_ASSERT_TRUE(w.entered && w.leave);
  TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(holding_reader, "reader", 4096, &w, tskIDLE_PRIORITY + 1, NULL));
  xSemaphoreTake(w.entered, portMAX_DELAY);
  ok = ok && drop_page(db);
  db->space.maintenance_reserve = tsdb_usable_free(db);
  atomic_store(&db->compaction_in_progress, false);
  const uint32_t no_room = atomic_load(&db->no_room_count);
  TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(new_series_inserter, "inserter", 16384, &w, tskIDLE_PRIORITY + 1, NULL));
  const bool waits = wait_for_no_room(db, no_room, 1);
  // Meanwhile another task takes the write mutex. If the insert held it, it would
  // not find the space free in its time, and would be refused.
  for (int i = 0; i < 30; i++) {
    TEST_ASSERT_EQUAL(pdTRUE, xSemaphoreTake(db->flash_write_mutex, portMAX_DELAY));
    xSemaphoreGive(db->flash_write_mutex);
    vTaskDelay(pdMS_TO_TICKS(10));
  }
  xSemaphoreGive(w.leave);
  while (w.done < 2) vTaskDelay(pdMS_TO_TICKS(10));
  wait_for_maintenance(db);
  vSemaphoreDelete(w.entered);
  vSemaphoreDelete(w.leave);
  db->space = space;
  close_empty(db);
  printf("FULL_INSERT_MUTEX %d of 160 inserts accepted\n", w.inserted);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE_MESSAGE(waits, "no insert had to wait: nothing tested");
  TEST_ASSERT_EQUAL_MESSAGE(160, w.inserted, "the waiting insert held the mutex");
}

// Something that reads for a while, and began before the space was needed.
static void reader_for_a_while(void *arg) {
  timeseries_db_t *db = timeseries_get_db_handle();
  const int slot = tsdb_epoch_enter(db);
  xSemaphoreGive((SemaphoreHandle_t)arg);
  vTaskDelay(pdMS_TO_TICKS(1500));
  tsdb_epoch_exit(db, slot);
  xSemaphoreGive((SemaphoreHandle_t)arg);
  vTaskDelete(NULL);
}
TEST_CASE("clearing: without a single free sector the last points stay", "[clearing][full_last_sector]") {
  // Firmware that kept no reserves filled the partition to the last sector: a last
  // point can only be stored again where its own page was.
  for (int reads = 0; reads < 2; reads++) {
    timeseries_db_t *db = open_empty(83);
    bool ok = put(1, T0, 5, 1) && put_texts(3) && put(2, T0 + DAY, 600, 1) && to_highest_level(db) &&
              put(3, T0 + 2 * DAY, 600, 1) && to_highest_level(db);
    hold_all(db);
    SemaphoreHandle_t reader = xSemaphoreCreateCounting(2, 0);
    TEST_ASSERT_NOT_NULL(reader);
    if (reads) {
      TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(reader_for_a_while, "reader", 4096, reader, tskIDLE_PRIORITY + 2, NULL));
      xSemaphoreTake(reader, portMAX_DELAY);
    }
    const bool stored = put(3, T0 + 3 * DAY, 5, 1);
    if (reads) xSemaphoreTake(reader, portMAX_DELAY);
    vSemaphoreDelete(reader);
    reopen(db);
    const found_t one = look(1, 0, 0, 1), two = look(2, 0, 0, 1), three = look(3, T0 + 3 * DAY, 0, 1);
    const uint64_t text = newest_text();
    close_empty(db);
    printf("FULL_LAST_SECTOR %s: stored %d, %u of 5 new points, of the page that went %u, %u and %u points left\n",
           reads ? "read meanwhile" : "nothing else", stored, (unsigned)three.points, (unsigned)one.points,
           (unsigned)two.points, (unsigned)s_texts);
    TEST_ASSERT_TRUE(ok);
    TEST_ASSERT_TRUE_MESSAGE(stored, "the insert was refused");
    TEST_ASSERT_EQUAL(5, three.points);
    TEST_ASSERT_LESS_THAN_MESSAGE(600, two.points, "the page is still there: nothing tested");
    TEST_ASSERT_EQUAL_UINT64_MESSAGE(T0 + 4 * MINUTE, one.newest, "a last point is gone");
    TEST_ASSERT_EQUAL_UINT64_MESSAGE(T0 + DAY + 599 * MINUTE, two.newest, "a last point is gone");
    TEST_ASSERT_EQUAL_UINT64_MESSAGE(T0 + 2 * MINUTE, text, "a last text is gone");
  }
}

TEST_CASE("clearing: last texts that have no room go with their page", "[clearing][full_last_texts]") {
  // Compressed they take a small page, stored again 140 KB. As many are kept as
  // the page makes room for. The others do not stand in the way, nor in memory.
  enum { TEXTS = 40, LENGTH = 3500 };
  timeseries_db_t *db = open_empty(97);
  char *text = malloc(LENGTH + 1);
  TEST_ASSERT_NOT_NULL(text);
  memset(text, 'a', LENGTH);
  text[LENGTH] = 0;
  bool ok = true;
  for (int s = 0; ok && s < TEXTS; s++) {
    char dev[8];
    snprintf(dev, sizeof(dev), "%03d", s);
    const char *key = "dev", *value = dev, *field = "text";
    uint64_t time = T0;
    timeseries_field_value_t v = {.type = TIMESERIES_FIELD_TYPE_STRING};
    v.data.string_val.str = text;
    v.data.string_val.length = LENGTH;
    timeseries_insert_data_t in = {.measurement_name = "txt", .tag_keys = &key, .tag_values = &value, .num_tags = 1,
                                   .field_names = &field, .field_values = &v, .num_fields = 1,
                                   .timestamps_ms = &time, .num_points = 1};
    ok = timeseries_insert(&in);
  }
  free(text);
  ok = ok && to_highest_level(db) && put(3, T0 + DAY, 600, 1) && to_highest_level(db);
  const size_t pages = list_pages(db, s_pages, 64);
  const uint32_t size = s_pages[0].header.page_size;
  hold_all(db);
  size_t memory = 0;
#if CONFIG_IDF_TARGET_LINUX
  tsdb_audit_heap_watch(true, 0);
#endif
  const bool stored = put(3, T0 + 2 * DAY, 5, 1);
#if CONFIG_IDF_TARGET_LINUX
  memory = tsdb_audit_heap_peak();
  tsdb_audit_heap_watch(false, 0);
#endif
  timeseries_query_t q = {.measurement_name = "txt", .limit = 0};
  size_t kept = 0;
  for (int s = 0; s < TEXTS; s++) {
    char dev[8];
    snprintf(dev, sizeof(dev), "%03d", s);
    const char *key = "dev", *value = dev;
    q.tag_keys = &key, q.tag_values = &value, q.num_tags = 1;
    timeseries_query_result_t r = {0};
    ok = timeseries_query(&q, &r) && ok;
    kept += r.num_points;
    timeseries_query_free_result(&r);
  }
  close_empty(db);
  printf("FULL_LAST_TEXTS %u pages, the first of %u bytes; stored %d, %u of %u texts left, %u bytes of memory\n",
         (unsigned)pages, (unsigned)size, stored, (unsigned)kept, (unsigned)TEXTS, (unsigned)memory);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_LESS_THAN_MESSAGE(TEXTS * LENGTH / 2, size, "all of them have room: nothing tested");
  TEST_ASSERT_TRUE_MESSAGE(stored, "the insert was refused");
  TEST_ASSERT_GREATER_THAN(0, kept);
  TEST_ASSERT_LESS_THAN(TEXTS, kept);
  TEST_ASSERT_LESS_THAN_MESSAGE(TEXTS * LENGTH / 2, memory, "more waits than there will be room for");
}

#if CONFIG_IDF_TARGET_LINUX
typedef struct {
  timeseries_db_t *db;
  bool merges;  // a compaction; else a query
  int delay_ms;
  SemaphoreHandle_t began, ended;
  volatile bool ok, running;
  volatile size_t points, wrong;
  int ran_ms;
} slow_reader_t;
static slow_reader_t s_slow;
// Reads of points take this long, as if there was much more to read. Of a merge
// only the last part of each column: the look for the records at its beginning
// reads whole columns and windows of 4 KB.
static bool slow_read(size_t offset, const void *buffer, size_t size) {
  (void)offset, (void)buffer;
  if (s_slow.merges ? size < 100 || size > 1500 : size > 3900 && size <= 4096) return false;
  if (xSemaphoreTake(s_slow.db->flash_write_mutex, 0) != pdTRUE) return false;  // it lists the records
  xSemaphoreGive(s_slow.db->flash_write_mutex);
  xSemaphoreGive(s_slow.began);
  vTaskDelay(pdMS_TO_TICKS(s_slow.delay_ms));
  return false;
}
static void slow_reader(void *arg) {
  (void)arg;
  tsdb_audit_on_post_read(slow_read);
  if (s_slow.merges) {
    const int slot = tsdb_epoch_enter(s_slow.db);
    s_slow.ok = timeseries_compact_level_pages(s_slow.db, 0, 1);
    tsdb_epoch_exit(s_slow.db, slot);
  } else {
    timeseries_query_t q = {.measurement_name = "clr"};
    timeseries_query_result_t r = {0};
    s_slow.ok = timeseries_query(&q, &r);
    s_slow.points = r.num_points;
    for (size_t i = 0; i < r.num_points; i++)
      s_slow.wrong += (int)r.columns[0].values[i].data.float_val != 1 || (i && r.timestamps[i] <= r.timestamps[i - 1]);
    timeseries_query_free_result(&r);
  }
  tsdb_audit_on_post_read(NULL);
  s_slow.running = false;
  xSemaphoreGive(s_slow.ended);
  vTaskDelete(NULL);
}
enum { A_QUERY, A_MERGE_OF_THE_FIRST, A_MERGE_OF_OTHERS };
static void holds_up_no_insert(int what, int delay_ms, int at_most_ms, const char *name) {
  const bool merges = what != A_QUERY;
  timeseries_db_t *db = open_empty(53);
  bool ok = true;
  for (int i = 0; ok && i < 40; i++) ok = put(1, T0 + (uint64_t)i * DAY, 600, 1);
  for (int i = 0; what == A_MERGE_OF_OTHERS && ok && i < 60; i++) ok = put(3, T0 + (uint64_t)i * DAY, 600, 1);
  if (what != A_MERGE_OF_THE_FIRST) ok = ok && to_highest_level(db);
  for (int i = 0; what == A_MERGE_OF_OTHERS && ok && i < 8; i++) ok = put(2, T0 + (uint64_t)i * DAY, 600, 1);
  hold_all_but(db, what == A_MERGE_OF_OTHERS ? 200 * 1024 : 100 * 1024);
  s_slow = (slow_reader_t){.db = db, .merges = merges, .delay_ms = delay_ms, .running = true,
                           .began = xSemaphoreCreateCounting(100000, 0), .ended = xSemaphoreCreateBinary()};
  TEST_ASSERT_TRUE(s_slow.began && s_slow.ended);
  const int64_t start = esp_timer_get_time();
  TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(slow_reader, "slow_reader", 16384, NULL, tskIDLE_PRIORITY + 1, NULL));
  TEST_ASSERT_EQUAL_MESSAGE(pdTRUE, xSemaphoreTake(s_slow.began, pdMS_TO_TICKS(20000)), "it reads nothing");
  // Far more than there is room for.
  int refused = 0, beside = 0;
  int64_t longest = 0;
  for (int i = 40; ok && i < 80; i++) {
    const int64_t before = esp_timer_get_time();
    refused += !put(1, T0 + (uint64_t)i * DAY, 600, 1);
    beside += s_slow.running;
    if (esp_timer_get_time() - before > longest) longest = esp_timer_get_time() - before;
    if (!merges) vTaskDelay(pdMS_TO_TICKS(150));  // or all that the query could read goes at once
  }
  xSemaphoreTake(s_slow.ended, portMAX_DELAY);
  const int read_for = s_slow.ran_ms = (int)((esp_timer_get_time() - start) / 1000);
  const size_t newest = look(1, T0 + 79 * DAY, 0, 1).points;
  vSemaphoreDelete(s_slow.began);
  vSemaphoreDelete(s_slow.ended);
  close_empty(db);
  printf("%s ran for %d ms, meanwhile %d of 40 inserts, longest %d ms, %d refused; result %d, %u points, %u wrong\n",
         name, read_for, beside, (int)(longest / 1000), refused, s_slow.ok, (unsigned)s_slow.points,
         (unsigned)s_slow.wrong);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL(0, refused);
  TEST_ASSERT_LESS_THAN_MESSAGE(at_most_ms, (int)(longest / 1000), "an insert was held up");
  TEST_ASSERT_EQUAL(600, newest);
  TEST_ASSERT_EQUAL(0, s_slow.wrong);
}
TEST_CASE("clearing: a long query holds up no insert", "[clearing][full_beside_query]") {
  holds_up_no_insert(A_QUERY, 300, 4000, "FULL_BESIDE_QUERY");
  TEST_ASSERT_TRUE_MESSAGE(s_slow.ok, "the query failed");
  TEST_ASSERT_GREATER_THAN(600, s_slow.points);
  TEST_ASSERT_GREATER_THAN_MESSAGE(4000, s_slow.ran_ms, "it did not run for long: nothing tested");
}
TEST_CASE("clearing: a compaction of the page that has to go breaks off", "[clearing][full_beside_merge]") {
  holds_up_no_insert(A_MERGE_OF_THE_FIRST, 200, 4000, "FULL_BESIDE_MERGE");
  TEST_ASSERT_TRUE_MESSAGE(!s_slow.ok, "it did not break off: nothing tested");
}
TEST_CASE("clearing: a compaction of other pages holds up no insert and goes on", "[clearing][full_beside_other_merge]") {
  // The pages that go are none of its own: their space can be used at once.
  holds_up_no_insert(A_MERGE_OF_OTHERS, 600, 4000, "FULL_BESIDE_OTHER_MERGE");
  TEST_ASSERT_TRUE(s_slow.ok);
  TEST_ASSERT_GREATER_THAN_MESSAGE(7000, s_slow.ran_ms, "it did not run for long: nothing tested");
}

// While the first record of a query is read: that page goes, and the next one,
// which has newer versions of some of its points. Newer data comes.
static int s_gone;  // 0: not yet, 1: done, -1: failed
static bool pages_go(size_t offset, const void *buffer, size_t size) {
  (void)offset, (void)buffer, (void)size;
  timeseries_db_t *db = timeseries_get_db_handle();
  if (xSemaphoreTake(db->flash_write_mutex, 0) != pdTRUE) return false;  // it lists the records
  xSemaphoreGive(db->flash_write_mutex);
  tsdb_audit_on_post_read(NULL);
  s_gone = drop_page(db) && drop_page(db) && put(1, T0 + 5000 * MINUTE, 10, 1) ? 1 : -1;
  return false;
}
TEST_CASE("clearing: a query whose pages go shows no replaced value and nothing newer", "[clearing][full_query_renewed]") {
  // Once for the points, once for their number: a point read twice only shows there.
  for (int count = 0; count < 2; count++) {
    timeseries_db_t *db = open_empty(71);
    bool ok = put(1, T0, 500, 1);
    next_page(db);
    ok = ok && put(1, T0 + 300 * MINUTE, 50, 2);
    next_page(db);
    // One record that stays begins at times the query has passed by then.
    ok = ok && put(1, T0 + 1000 * MINUTE, 100, 1) && put(1, T0 + 298 * MINUTE + MINUTE / 2, 5, 1);
    const found_t before = look(1, 0, 0, 0);
    s_gone = 0;
    tsdb_audit_on_post_read(pages_go);
    size_t points = 0;
    uint64_t newest = T0 + 1099 * MINUTE;
    if (count) {
      const char *key = "dev", *value = "001";
      timeseries_query_t q = {.measurement_name = "clr", .tag_keys = &key, .tag_values = &value, .num_tags = 1,
                              .rollup_interval = 1000 * DAY, .aggregate_method = TSDB_AGGREGATION_COUNT};
      timeseries_query_result_t r = {0};
      ok = ok && timeseries_query(&q, &r);
      for (size_t i = 0; i < r.num_points; i++) {
        const timeseries_field_value_t *v = &r.columns[0].values[i];
        points += v->type == TIMESERIES_FIELD_TYPE_INT ? (size_t)v->data.int_val : (size_t)v->data.float_val;
      }
      timeseries_query_free_result(&r);
    } else {
      const found_t all = look(1, 0, 0, 0);
      points = all.points;
      newest = all.newest;
    }
    tsdb_audit_on_post_read(NULL);
    const int gone = s_gone;
    close_empty(db);
    printf("FULL_QUERY_RENEWED %u points before, %s %u with pages gone meanwhile, newest %d min\n",
           (unsigned)before.points, count ? "counted" : "returned", (unsigned)points, (int)((newest - T0) / MINUTE));
    TEST_ASSERT_TRUE(ok);
    TEST_ASSERT_EQUAL(605, before.points);
    TEST_ASSERT_EQUAL(1, gone);
    TEST_ASSERT_EQUAL_MESSAGE(T0 + 1099 * MINUTE, newest, "points written after the query began");
    // Up to the correction from the record it had read, then what is still there.
    TEST_ASSERT_EQUAL_MESSAGE(300 + 100 + 5, points, "points in front of the correction, and behind it, each once");
  }
}

// While the first record is read, the field is deleted and stored again as texts.
static bool field_becomes_text(size_t offset, const void *buffer, size_t size) {
  (void)offset, (void)buffer, (void)size;
  timeseries_db_t *db = timeseries_get_db_handle();
  if (xSemaphoreTake(db->flash_write_mutex, 0) != pdTRUE) return false;  // it lists the records
  xSemaphoreGive(db->flash_write_mutex);
  tsdb_audit_on_post_read(NULL);
  // As next_page() does, but without numbers in the field.
  const size_t n = list_pages(db, s_pages, 64);
  atomic_store(&db->compaction_in_progress, false);
  bool ok = timeseries_delete_measurement("clr");
  atomic_store(&db->compaction_in_progress, true);
  db->compaction_claimed_pages[0] = s_pages[n - 1].offset;
  db->compaction_claimed_count = 1;
  db->last_l0_cache_valid = false;
  uint64_t ts[5];
  timeseries_field_value_t values[5];
  for (int i = 0; i < 5; i++) {
    ts[i] = T0 + (1000 + i) * MINUTE;
    values[i].type = TIMESERIES_FIELD_TYPE_STRING;
    values[i].data.string_val.str = "a text, not a number";
    values[i].data.string_val.length = strlen(values[i].data.string_val.str);
  }
  const char *key = "dev", *value = "001", *field = "v";
  timeseries_insert_data_t in = {.measurement_name = "clr", .tag_keys = &key, .tag_values = &value, .num_tags = 1,
                                 .field_names = &field, .field_values = values, .num_fields = 1,
                                 .timestamps_ms = ts, .num_points = 5};
  ok = ok && timeseries_insert(&in);
  db->compaction_claimed_count = 0;
  db->last_l0_cache_valid = false;
  s_gone = ok && drop_page(db) && drop_page(db) ? 1 : -1;
  return false;
}
TEST_CASE("clearing: a query does not take texts for numbers if the field changes meanwhile",
          "[clearing][full_query_type]") {
  timeseries_db_t *db = open_empty(73);
  bool ok = put(1, T0, 500, 1);
  next_page(db);
  ok = ok && put(1, T0 + 1000 * MINUTE, 100, 1);
  s_gone = 0;
  tsdb_audit_on_post_read(field_becomes_text);
  timeseries_query_t q = {.measurement_name = "clr"};
  timeseries_query_result_t r = {0};
  const bool answered = timeseries_query(&q, &r);
  tsdb_audit_on_post_read(NULL);
  size_t wrong = 0;
  for (size_t i = 0; i < r.num_points; i++)
    wrong += r.columns[0].type != TIMESERIES_FIELD_TYPE_FLOAT || (int)r.columns[0].values[i].data.float_val != 1;
  const size_t points = r.num_points;
  timeseries_query_free_result(&r);
  memset(&r, 0, sizeof(r));
  const bool again = timeseries_query(&q, &r) && r.num_points == 5 && r.columns[0].type == TIMESERIES_FIELD_TYPE_STRING;
  timeseries_query_free_result(&r);
  close_empty(db);
  printf("FULL_QUERY_TYPE answered %d, %u points, %u of them wrong; the next query %s\n", answered, (unsigned)points,
         (unsigned)wrong, again ? "right" : "wrong");
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL_MESSAGE(1, s_gone, "the field did not change: nothing tested");
  TEST_ASSERT_EQUAL(0, wrong);
  TEST_ASSERT_TRUE(again);
}

TEST_CASE("clearing: a sector that cannot be erased hides no page from the next start", "[clearing][full_stale_header]") {
  // It keeps the header of the page that was there, which was larger. The second
  // time that header cannot be cleared either.
  for (int way = 0; way < 2; way++) {
    timeseries_db_t *db = open_empty(85);
    bool ok = put(1, T0, 3000, 1) && to_highest_level(db) && put(2, T0, 3000, 1) && to_highest_level(db) &&
              put(3, T0 + DAY, 600, 1) && to_highest_level(db) && put(3, T0 + 2 * DAY, 5, 1);
    hold_all(db);
    TEST_ASSERT_GREATER_THAN(2, list_pages(db, s_pages, 64));
    const page_t first = s_pages[0];
    ok = ok && drop_page(db);
    tsdb_test_worn_region(first.offset, first.offset + 4096, way ? 1 : 0, true);
    ok = ok && put(3, T0 + 3 * DAY, 1500, 1);
    tsdb_test_worn_region(0, 0, 0, false);
    const size_t before = look(3, T0 + 3 * DAY, 0, 1).points;
    size_t behind = 0;  // pages where the larger one was
    for (size_t i = list_pages(db, s_pages, 64); i-- > 0;)
      behind += s_pages[i].offset > first.offset && s_pages[i].offset < first.offset + first.header.page_size;
    reopen(db);
    const size_t after = look(3, T0 + 3 * DAY, 0, 1).points;
    close_empty(db);
    printf("FULL_STALE_HEADER header %s: %u pages behind the sector, %u points, %u after a restart\n",
           way ? "stays" : "can be cleared", (unsigned)behind, (unsigned)before, (unsigned)after);
    TEST_ASSERT_TRUE(ok);
    TEST_ASSERT_EQUAL(1500, before);
    if (!way) TEST_ASSERT_GREATER_THAN_MESSAGE(0, behind, "nothing tested");
    TEST_ASSERT_EQUAL_MESSAGE(1500, after, "a page is not found any more");
  }
}

TEST_CASE("clearing: an insert cut off by failed writes leaves no broken points", "[clearing][full_torn_append]") {
  // Two flash operations fail, one after the other: a part of the record, and the
  // first try to seal what was written of it.
  char what[100] = "";
  size_t tried = 0;
  for (size_t nth = 1; nth < 40; nth++) {
    timeseries_db_t *db = open_empty(77);
    bool ok = put(1, T0, 20, 1);
    (void)tsdb_test_fail_flash_ops(nth, 2);
    const bool stored = put(1, T0, 20, 2);
    const bool hit = tsdb_test_fail_flash_ops(0, 0);
    const found_t after = look(1, 0, 0, stored ? 2 : 1);
    ok = ok && put(1, T0, 20, 3) && to_highest_level(db);
    const found_t then = look(1, 0, 0, 3);
    close_empty(db);
    if (!what[0] && (!ok || after.points != 20 || after.older || then.points != 20 || then.older))
      snprintf(what, sizeof(what), "operation %u: stored %d, %u points, %u broken, then %u and %u older", (unsigned)nth,
               stored, (unsigned)after.points, (unsigned)after.older, (unsigned)then.points, (unsigned)then.older);
    if (!hit) break;
    tried++;
  }
  printf("FULL_TORN_APPEND %u places %s\n", (unsigned)tried, what);
  TEST_ASSERT_TRUE_MESSAGE(!what[0], what);
  TEST_ASSERT_GREATER_THAN(0, tried);
}

TEST_CASE("clearing: two failed reads in a compaction bring no deleted points back", "[clearing][full_failed_twice]") {
  // The first one ends it; the second one is in marking a page that it had
  // written already. That page must not be there after a restart.
  size_t twice = 0, back = 0, failed;
  for (size_t nth = 5; nth < 4000; nth += 23) {
    timeseries_db_t *db = open_empty(73);
    bool ok = true;
    for (int i = 0; ok && i < 10; i++) ok = put(1, T0 + (uint64_t)i * DAY, PUT_MAX, 1);
    (void)tsdb_audit_fail_two_reads(nth);
    (void)timeseries_compact_level_pages(db, 0, 1);
    failed = tsdb_audit_fail_two_reads(0);
    atomic_store(&db->compaction_in_progress, false);
    ok = ok && timeseries_delete_measurement("clr");
    reopen(db);
    ok = ok && put(1, T0 + 100 * DAY, 1, 2);
    const size_t points = look(1, 0, 0, 0).points;
    close_empty(db);
    TEST_ASSERT_TRUE(ok);
    twice += failed == 2;
    back += points != 1;
    if (!failed) break;
  }
  printf("FULL_FAILED_TWICE %u times two reads failed, deleted points back %u times\n", (unsigned)twice, (unsigned)back);
  TEST_ASSERT_EQUAL(0, back);
  TEST_ASSERT_GREATER_THAN(2, twice);
}
#endif

#if CONFIG_IDF_TARGET_LINUX
TEST_CASE("clearing: a power cut leaves no replaced value and no series without its newest point",
          "[clearing][full_clear_cut]") {
  // Half of the runs with pages of earlier firmware, where more than the page
  // itself goes.
  enum { CUTS = 24 };
  size_t cuts = 0, wrong = 0;
  char what[120] = "";
  for (int old = 0; old < 2; old++) {
    size_t steps = 0;
    for (int part = 0; part <= CUTS; part++) {
      timeseries_db_t *db = open_empty(51);
      bool ok = put(2, T0, 5, 1) && two_versions(db);
      if (old) {
        page_t *const pages = s_pages;
        const size_t n = list_pages(db, pages, 64);
        for (size_t i = 0; i < n; i++) make_old(db, &pages[i], i == 1 ? atomic_load(&db->sequence_num) + 1 : 0);
        reopen(db);
      }
      tsdb_test_power_arm(part ? steps * (size_t)(part - 1) / CUTS : SIZE_MAX);
      for (int i = 0; i < 4; i++) (void)drop_page(db);
      if (tsdb_test_power_back(part ? NULL : &steps)) cuts++;
      reopen(db);
      const found_t again = look(1, AGAIN_FROM, AGAIN_FROM + (AGAIN - 1) * MINUTE, 2), all = look(1, 0, 0, 0);
      const bool good = ok && !again.older && all.newest == AGAIN_FROM + (SECOND - 1) * MINUTE &&
                        look(2, 0, 0, 0).newest == T0 + 4 * MINUTE;
      if (!good && !wrong++)
        snprintf(what, sizeof(what), "old %d, cut %d of %d: %u replaced values, newest %d min off", old, part, CUTS,
                 (unsigned)again.older, (int)((int64_t)(AGAIN_FROM + (SECOND - 1) * MINUTE - all.newest) / (int64_t)MINUTE));
      close_empty(db);
    }
    TEST_ASSERT_GREATER_THAN(8, steps);
  }
  printf("FULL_CLEAR_CUT %u cuts, %u wrong %s\n", (unsigned)cuts, (unsigned)wrong, what);
  TEST_ASSERT_EQUAL_MESSAGE(0, wrong, what);
  TEST_ASSERT_GREATER_THAN(CUTS, cuts);
}
#endif

typedef struct {
  timeseries_db_t *db;
  volatile bool ok, done;
} compactor_t;
static void compactor(void *arg) {
  compactor_t *c = arg;
  c->ok = timeseries_compact_level_pages(c->db, 0, 1);
  c->done = true;
  vTaskDelete(NULL);
}
TEST_CASE("clearing: a compaction leaves out a page that was dropped before it began", "[clearing][full_gone_before]") {
  // It has listed its pages and waits for the write mutex. Meanwhile one of them
  // goes, and in the second round there is another page in its place.
  for (int way = 0; way < 2; way++) {
    timeseries_db_t *db = open_empty(63);
    bool ok = true;
    for (int s = 1; ok && s < 6; s++) {
      ok = put(s, T0, 500, 1);
      next_page(db);
    }
    const size_t n = list_pages(db, s_pages, 64);
    TEST_ASSERT_GREATER_THAN(4, n);
    TEST_ASSERT_EQUAL(500, look(1, 0, 0, 0).points);
    compactor_t c = {.db = db};
    TEST_ASSERT_EQUAL(pdTRUE, xSemaphoreTake(db->flash_write_mutex, portMAX_DELAY));
    TaskHandle_t task = NULL;
    TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(compactor, "compactor", 16384, &c, tskIDLE_PRIORITY + 1, &task));
    // It waits if it is blocked for a while.
    int blocked = 0;
    for (int i = 0; i < 2000 && blocked < 20 && !c.done; i++) {
      vTaskDelay(pdMS_TO_TICKS(10));
      blocked = eTaskGetState(task) == eBlocked ? blocked + 1 : 0;
    }
    const bool waited = blocked == 20 && !c.done;
    timeseries_page_header_t header = s_pages[0].header;
    header.sequence_num = atomic_fetch_add(&db->sequence_num, 1) + 1;
    ok = ok && tsdb_pagecache_remove_entry(db, s_pages[0].offset) &&
         (!way || tsdb_pagecache_add_entry(db, s_pages[0].offset, &header));
    xSemaphoreGive(db->flash_write_mutex);
    while (!c.done) vTaskDelay(pdMS_TO_TICKS(10));
    const size_t after = list_pages(db, s_pages_after, 64), points = look(1, 0, 0, 0).points;
    const uint8_t level = s_pages_after[0].header.field_data_level;
    close_empty(db);
    TEST_ASSERT_TRUE(ok);
    TEST_ASSERT_TRUE_MESSAGE(waited, "the compaction did not wait: nothing tested");
    TEST_ASSERT_EQUAL_MESSAGE(way ? 500 : 0, points, "points of a page that was gone came back");
    TEST_ASSERT_EQUAL(way ? n : n - 1, after);
    TEST_ASSERT_EQUAL_MESSAGE(0, level, "a page that was not on the list was merged");
  }
}

static void one_inserter(void *arg) {
  waiting_t *w = arg;
  w->inserted += put(200, T0 + 1000 * DAY, 3000, 1);  // several pages
  xSemaphoreGive(w->entered);
  vTaskDelete(NULL);
}
TEST_CASE("clearing: two inserts that wait for space do not wait for each other", "[clearing][full_two_waiting]") {
  timeseries_db_t *db = open_empty(65);
  const typeof(db->space) space = db->space;
  bool ok = true;
  for (int round = 0; ok && round < 10; round++)
    for (int s = 0; ok && s < 12; s++) ok = put(s, T0 + (uint64_t)round * 200 * MINUTE, 200, 1);
  ok = ok && to_highest_level(db);
  hold_all_but(db, 64 * 1024);
  db->space.clear_free = 0;
  waiting_t w = {.db = db, .entered = xSemaphoreCreateCounting(8, 0), .leave = xSemaphoreCreateBinary()};
  TEST_ASSERT_TRUE(w.entered && w.leave);
  TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(holding_reader, "reader", 4096, &w, tskIDLE_PRIORITY + 1, NULL));
  xSemaphoreTake(w.entered, portMAX_DELAY);
  ok = ok && drop_page(db);
  // Now no page is to be had, and the ones there are take no more records.
  db->space.insert_reserve = db->space.maintenance_reserve = tsdb_usable_free(db);
  size_t claimed = 0;
  for (size_t i = 0, n = list_pages(db, s_pages, 64); i < n; i++)
    if (s_pages[i].header.field_data_level == 0) db->compaction_claimed_pages[claimed++] = s_pages[i].offset;
  db->compaction_claimed_count = claimed;
  db->last_l0_cache_valid = false;
  const uint32_t no_room = atomic_load(&db->no_room_count);
  for (int i = 0; i < 2; i++)
    TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(one_inserter, "inserter", 16384, &w, tskIDLE_PRIORITY + 1, NULL));
  const bool wait = wait_for_no_room(db, no_room, 2);
  const int before = w.inserted;
  xSemaphoreGive(w.leave);
  for (int i = 0; i < 2; i++) xSemaphoreTake(w.entered, portMAX_DELAY);
  while (!w.done) vTaskDelay(pdMS_TO_TICKS(10));
  db->compaction_claimed_count = 0;
  vSemaphoreDelete(w.entered);
  vSemaphoreDelete(w.leave);
  db->space = space;
  close_empty(db);
  printf("FULL_TWO_WAITING %d stored while the reader held the space, then %d\n", before, w.inserted);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE_MESSAGE(wait && !before, "they did not have to wait: nothing tested");
  // If one held back what the other gives up, it would be refused when its time is over.
  TEST_ASSERT_EQUAL_MESSAGE(2, w.inserted, "they waited for each other");
}

TEST_CASE("clearing: an insert that waits does not hold back what is given up meanwhile", "[clearing][full_wait_idle]") {
  // It drops nothing itself, and the background task is busy. Another task drops
  // pages: they can be used at once, the insert reads none of them.
  timeseries_db_t *db = open_empty(69);
  const typeof(db->space) space = db->space;
  bool ok = true;
  for (int round = 0; ok && round < 10; round++)
    for (int s = 0; ok && s < 12; s++) ok = put(s, T0 + (uint64_t)round * 200 * MINUTE, 200, 1);
  ok = ok && to_highest_level(db);
  db->space.drop_oldest = false;
  db->space.insert_reserve = db->space.maintenance_reserve = tsdb_usable_free(db);
  waiting_t w = {.db = db, .entered = xSemaphoreCreateCounting(8, 0)};
  TEST_ASSERT_TRUE(w.entered);
  const uint32_t no_room = atomic_load(&db->no_room_count);
  TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(one_inserter, "inserter", 16384, &w, tskIDLE_PRIORITY + 1, NULL));
  const bool waits = wait_for_no_room(db, no_room, 1);
  const int before = w.inserted;
  for (int i = 0; ok && i < 4; i++) ok = drop_page(db);
  xSemaphoreTake(w.entered, portMAX_DELAY);
  vSemaphoreDelete(w.entered);
  db->space = space;
  close_empty(db);
  printf("FULL_WAIT_IDLE stored %d, then %d\n", before, w.inserted);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_TRUE_MESSAGE(waits && !before, "it did not have to wait: nothing tested");
  TEST_ASSERT_EQUAL_MESSAGE(1, w.inserted, "it held back the space it waited for");
}

#if CONFIG_IDF_TARGET_LINUX
static size_t s_reads, s_unlocked_reads;
static bool count_unlocked(size_t offset, const void *buffer, size_t size) {
  (void)offset, (void)buffer, (void)size;
  s_reads++;
  if (xSemaphoreTake(timeseries_get_db_handle()->flash_write_mutex, 0) == pdTRUE) {
    xSemaphoreGive(timeseries_get_db_handle()->flash_write_mutex);
    s_unlocked_reads++;
  }
  return false;
}
TEST_CASE("clearing: a step holds the write mutex from its first look on", "[clearing][full_step_locked]") {
  // What it finds in the other pages has to be true still when the page goes.
  timeseries_db_t *db = open_empty(67);
  bool ok = two_versions(db);
  s_reads = s_unlocked_reads = 0;
  tsdb_audit_on_post_read(count_unlocked);
  ok = ok && drop_page(db);
  tsdb_audit_on_post_read(NULL);
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_GREATER_THAN(3, s_reads);
  TEST_ASSERT_EQUAL(0, s_unlocked_reads);
}
#endif

TEST_CASE("clearing: a page that a compaction is reading is not dropped", "[clearing][full_in_use]") {
  timeseries_db_t *db = open_empty(61);
  const bool ok = two_versions(db);
  page_t *const pages = s_pages;
  TEST_ASSERT_GREATER_THAN(FILLERS, list_pages(db, pages, 64));
  db->compaction_claimed_pages[0] = pages[0].offset;
  db->compaction_claimed_count = 1;
  bool in_use = false;
  size_t dropped = 0;
  const bool reached = tsdb_drop_oldest(db, UINT32_MAX, 1, &dropped, &in_use);
  const found_t there = look(1, 0, AGAIN_FROM - 1, 1);
  db->compaction_claimed_count = 0;
  const bool then = drop_page(db);
  close_empty(db);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_FALSE(reached);
  TEST_ASSERT_TRUE(in_use);
  TEST_ASSERT_EQUAL(0, dropped);
  TEST_ASSERT_EQUAL(FIRST - AGAIN, there.points);
  TEST_ASSERT_TRUE(then);
}

#if CONFIG_IDF_TARGET_LINUX
static int s_batch;  // 0: not yet, 1: stored, -1: refused
static bool batch_during_merge(size_t offset, const void *buffer, size_t size) {
  (void)offset, (void)buffer, (void)size;
  timeseries_db_t *db = timeseries_get_db_handle();
  // The background task has counted its pages and reads them now.
  if (!db->compaction_claimed_count || xSemaphoreTake(db->flash_write_mutex, 0) != pdTRUE) return false;
  xSemaphoreGive(db->flash_write_mutex);
  tsdb_audit_on_post_read(NULL);  // not for the reads of the inserts
  bool ok = true;
  for (int s = 0; ok && s < 12; s++) ok = put(20 + s, T0, PUT_MAX, 1);
  s_batch = ok ? 1 : -1;
  return false;
}
// The hook of the reads is one of the task that sets it.
static void watch_reads(void) { tsdb_audit_on_post_read(batch_during_merge); }
static void leave_reads(void) { tsdb_audit_on_post_read(NULL); }
TEST_CASE("clearing: what a batch leaves behind is compacted without a further insert", "[clearing][full_backlog]") {
  // Inserts go on while the background task compacts: then there are more
  // pages of level 0 after its run than before. No other insert may follow for a
  // day.
  timeseries_db_t *db = open_empty(63);
  bool ok = true;
  for (int s = 0; ok && s < 4; s++) ok = put(s, T0, PUT_MAX, 1);
  const uint32_t before = atomic_load(&db->l0_page_count);
  atomic_store(&db->compaction_in_progress, false);
  s_batch = 0;
  timeseries_set_compaction_hooks(watch_reads, leave_reads);
  ok = ok && timeseries_compact();
  vTaskDelay(1);
  wait_for_maintenance(db);
  timeseries_set_compaction_hooks(NULL, NULL);
  const uint32_t left = atomic_load(&db->l0_page_count);
  atomic_store(&db->compaction_in_progress, true);
  close_empty(db);
  printf("FULL_BACKLOG %u pages of level 0 before, %u left\n", (unsigned)before, (unsigned)left);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL_MESSAGE(1, s_batch, "no batch came during the merge: nothing tested");
  TEST_ASSERT_LESS_THAN(MIN_PAGES_FOR_COMPACTION, left);
}
#endif

TEST_CASE("clearing: enough space is kept free for merges of the higher levels", "[clearing][full_reserve]") {
  static const uint32_t size[] = {1024 * 1024, 2048 * 1024, 5120 * 1024, 18632 * 1024};
  static const uint32_t least[] = {128 * 1024, 128 * 1024, 256 * 1024, 256 * 1024};
  timeseries_db_t *db = calloc(1, sizeof(*db));
  TEST_ASSERT_NOT_NULL(db);
  uint32_t kept[4];
  for (int i = 0; i < 4; i++) {
    const esp_partition_t partition = {.size = size[i]};
    db->partition = &partition;
    tsdb_space_config_default(db);
    kept[i] = db->space.clear_free;
  }
  free(db);
  for (int i = 0; i < 4; i++) {
    TEST_ASSERT_GREATER_OR_EQUAL_UINT32(least[i], kept[i]);
    TEST_ASSERT_LESS_OR_EQUAL_UINT32(size[i] / 8, kept[i]);
  }
}

// ---- damaged pages, and steps that fail ----

// Series 1 (300 points) and 2 (five) end in the first page. Then other data.
enum { STOPPED = 180 };  // in one record: on the target it holds 200 at most
static bool two_that_stopped(timeseries_db_t *db) {
  return put(1, T0, STOPPED, 1) && put(2, T0, 5, 1) && to_highest_level(db) && four_series(db, T0 + 5 * DAY, 3) &&
         put(20, T0 + 9 * DAY, 10, 1);
}

// The record of a series in a page; 0: none. Its header is in *h.
static uint32_t record_of(timeseries_db_t *db, const page_t *page, size_t points, timeseries_field_data_header_t *h) {
  for (int nth = 0; nth < 16; nth++) {
    const uint32_t at = find_record(db, page, nth, h);
    if (at && h->record_count == points) return page->offset + at;
  }
  return 0;
}

// The metadata entry that holds the type of the series of this record.
static uint32_t type_entry_of(timeseries_db_t *db, const unsigned char id[16], timeseries_entry_header_t *h) {
  timeseries_page_iterator_t pages;
  timeseries_page_header_t page;
  uint32_t offset, size, found = 0;
  TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
  while (!found && timeseries_page_iterator_next(&pages, &page, &offset, &size)) {
    if (page.page_type != TIMESERIES_PAGE_TYPE_METADATA || page.page_state != TIMESERIES_PAGE_STATE_ACTIVE) continue;
    timeseries_entity_iterator_t it;
    TEST_ASSERT_TRUE(timeseries_entity_iterator_init(db, offset, size, &it));
    while (!found && timeseries_entity_iterator_next(&it, h)) {
      unsigned char key[16];
      uint8_t type;
      if (h->key_type == TIMESERIES_KEYTYPE_FIELDINDEX && h->key_len == 16 && h->value_len == 1 &&
          timeseries_entity_iterator_read_data(&it, h, key, &type) && !memcmp(key, id, 16))
        found = offset + it.current_entry_offset;
    }
    timeseries_entity_iterator_deinit(&it);
  }
  return found;
}

TEST_CASE("clearing: a damaged record does not keep its page from going", "[clearing][full_damaged_last]") {
  // Its series ends with it, so the clearing wants to store its last point again.
  static const char *const ways[] = {"values", "end of the values", "end time far ahead", "end time in the past",
                                     "no type", "another type", "point count"};
  char what[160] = "";
  for (int way = 0; way < 7; way++) {
    timeseries_db_t *db = open_empty(70 + way);
    bool ok = true;
    for (int s = 30; s < 38; s++) ok = ok && put(s, T0, 5, 1);  // more that have stopped, in the same page
    ok = ok && two_that_stopped(db);
    page_t *const pages = s_pages;
    size_t n = list_pages(db, pages, 64);
    timeseries_field_data_header_t h;
    timeseries_col_data_header_t col;
    const uint32_t at = record_of(db, &pages[0], STOPPED, &h);
    TEST_ASSERT_NOT_EQUAL(0, at);
    TEST_ASSERT_EQUAL(ESP_OK, esp_partition_read(db->partition, at + sizeof(h), &col, sizeof(col)));
    const uint32_t values = at + sizeof(h) + sizeof(col) + col.ts_len;
    TEST_ASSERT_GREATER_THAN(2 * 256, col.val_len);
    uint8_t rubbish[256];
    for (size_t i = 0; i < sizeof(rubbish); i++) rubbish[i] = (uint8_t)(random_fraction() * 256);
    if (way == 0) overwrite(db, values, rubbish, sizeof(rubbish));
    if (way == 1) {
      memset(rubbish, 0, sizeof(rubbish));
      overwrite(db, values + col.val_len - sizeof(rubbish), rubbish, sizeof(rubbish));
    }
    if (way == 2 || way == 3) {
      const uint64_t end = way == 2 ? 1ULL << 62 : T0 + 5 * MINUTE;
      overwrite(db, at + offsetof(timeseries_field_data_header_t, end_time), &end, sizeof(end));
    }
    if (way == 4 || way == 5) {
      timeseries_entry_header_t e;
      const uint32_t entry = type_entry_of(db, h.series_id, &e);
      TEST_ASSERT_NOT_EQUAL(0, entry);
      const uint8_t deleted = 0, type = TIMESERIES_FIELD_TYPE_STRING;
      if (way == 4) overwrite(db, entry + offsetof(timeseries_entry_header_t, delete_marker), &deleted, 1);
      else overwrite(db, entry + sizeof(e) + 16, &type, 1);
    }
    if (way == 6) {
      const uint16_t count = 9000;
      overwrite(db, at + offsetof(timeseries_field_data_header_t, record_count), &count, sizeof(count));
    }
    reopen(db);
    n = list_pages(db, pages, 64);
    size_t steps = 0;
    bool kept = true;
    for (; ok && steps < 20 && drop_page(db); steps++) {
      kept = kept && look(2, 0, 0, 0).newest == T0 + 4 * MINUTE;
      for (int s = 30; s < 38; s++) kept = kept && look(s, 0, 0, 0).newest == T0 + 4 * MINUTE;
    }
    const size_t left = list_pages(db, s_pages_after, 64);
    // And the way it shows in the field: a full partition, no background task.
    int refused = 0;
    ok = ok && four_series(db, T0 + 12 * DAY, 2);
    hold_all_but(db, 80 * 1024);
    for (int i = 0; ok && i < 60; i++) refused += !put(i % 4 + 10, T0 + (uint64_t)(20 + i / 4) * DAY, 600, 1);
    close_empty(db);
    printf("FULL_DAMAGED_LAST %s: %u of %u pages dropped, %u left, last point of the other %s, %d of 60 refused\n",
           ways[way], (unsigned)steps, (unsigned)n, (unsigned)left, kept ? "there" : "gone", refused);
    if (!what[0] && (!ok || steps + 1 < n || !kept || refused))
      snprintf(what, sizeof(what), "%s: %u of %u pages went, other series %d, %d inserts refused", ways[way],
               (unsigned)steps, (unsigned)n, kept, refused);
  }
  TEST_ASSERT_TRUE_MESSAGE(!what[0], what);
}

TEST_CASE("clearing: a page with a destroyed number does not turn the order round", "[clearing][full_damaged_number]") {
  // Taken as the highest number so far, it would be followed by 0, 1, 2: merged to
  // the highest level, new data would then go before old data. And a page with the
  // number 0 would get a new one when it is rewritten.
  char what[120] = "";
  static const uint32_t numbers[] = {0xFFFFFFFF, 0xFFFFFFFE, 0};
  for (int way = 0; way < 3; way++) {
    timeseries_db_t *db = open_empty(90);
    bool ok = two_that_stopped(db);
    size_t n = list_pages(db, s_pages, 64);
    const page_t *hurt = &s_pages[way == 1 ? n - 1 : 0];  // the newest of level 0, the oldest of all
    overwrite(db, hurt->offset + offsetof(timeseries_page_header_t, sequence_num), &numbers[way], sizeof(numbers[way]));
    reopen(db);
    if (way == 2) {  // it is rewritten without one of its two series
      timeseries_field_data_header_t h;
      (void)find_record(db, hurt, 0, &h);
      ok = ok && delete_record(db, hurt, h.record_count == 5 ? 0 : 1) &&
           timeseries_compact_page_list(db, &hurt->offset, 1);
    }
    const found_t old = look(1, 0, 0, 0);
    ok = ok && put(10, T0 + 20 * DAY, 600, 2) && to_highest_level(db) && put(11, T0 + 21 * DAY, 10, 2);
    const bool dropped = drop_page(db);
    const size_t left = look(10, T0 + 20 * DAY, 0, 0).points, old_left = look(1, 0, 0, 0).points;
    close_empty(db);
    printf("FULL_DAMAGED_NUMBER %s: %u of 600 new points left, %u of %u old ones\n", way == 1 ? "newest page" : "oldest page",
           (unsigned)left, (unsigned)old_left, (unsigned)old.points);
    if (!what[0] && (!ok || !dropped || left < 600 || old_left >= old.points))
      snprintf(what, sizeof(what), "way %d: %u of 600 new points left, %u of %u old ones", way, (unsigned)left,
               (unsigned)old_left, (unsigned)old.points);
  }
  TEST_ASSERT_TRUE_MESSAGE(!what[0], what);
}

#if CONFIG_IDF_TARGET_LINUX
TEST_CASE("clearing: a page that goes unseen is none that has to stay", "[clearing][full_unseen]") {
  // Without memory nothing is looked at. One page is being merged, the other is
  // the one that inserts write to.
  timeseries_db_t *db = open_empty(87);
  const bool ok = put(1, T0, 600, 1) && to_highest_level(db) && put(2, T0 + DAY, 5, 1);
  const size_t pages = list_pages(db, s_pages, 64);
  db->compaction_claimed_pages[0] = s_pages[0].offset;
  db->compaction_claimed_count = 1;
  size_t dropped = 0;
  bool in_use = false;
  tsdb_audit_heap_watch(true, 1);
  (void)tsdb_drop_oldest(db, UINT32_MAX, SIZE_MAX, &dropped, &in_use);
  const size_t refused = tsdb_audit_heap_refused();
  tsdb_audit_heap_watch(false, 0);
  db->compaction_claimed_count = 0;
  const size_t one = look(1, 0, 0, 1).points, two = look(2, 0, 0, 1).points;
  close_empty(db);
  printf("FULL_UNSEEN %u of %u pages dropped, %u and %u points left\n", (unsigned)dropped, (unsigned)pages, (unsigned)one,
         (unsigned)two);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL(2, pages);
  TEST_ASSERT_GREATER_THAN_MESSAGE(2, refused, "it had the memory for a look: nothing tested");
  TEST_ASSERT_EQUAL(0, dropped);
  TEST_ASSERT_TRUE(in_use);
  TEST_ASSERT_EQUAL(600, one);
  TEST_ASSERT_EQUAL(5, two);
}

TEST_CASE("clearing: when erases fail for a while, the space is there again after", "[clearing][full_erases_fail]") {
  timeseries_db_t *db = open_empty(89);
  const bool ok = put(1, T0, 600, 1) && put(2, T0, 1, 1);
  const uint32_t before = tsdb_usable_free(db);
  tsdb_test_worn_region(0, db->partition->size, 0, true);
  int refused = 0, stored = 0;
  for (int i = 1; i <= 40; i++) refused += !put(2, T0 + (uint64_t)i * DAY, 600, 1);
  tsdb_test_worn_region(0, 0, 0, false);
  const uint32_t after = tsdb_usable_free(db);
  for (int i = 41; i <= 60; i++) stored += put(2, T0 + (uint64_t)i * DAY, 600, 1);
  close_empty(db);
  printf("FULL_ERASES_FAIL %d of 40 refused, usable %u -> %u KB, then %d of 20 stored\n", refused,
         (unsigned)(before / 1024), (unsigned)(after / 1024), stored);
  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_GREATER_THAN_MESSAGE(0, refused, "nothing failed: nothing tested");
  TEST_ASSERT_LESS_OR_EQUAL_MESSAGE(48 * 1024, before - after, "too much was set aside");
  TEST_ASSERT_EQUAL(20, stored);
}

TEST_CASE("clearing: a page goes whatever fails, for good or once", "[clearing][full_failing_step]") {
  static const char *const ways[] = {"none",
                                     "the values of a last point cannot be read",
                                     "another page cannot be read",
                                     "the metadata cannot be read",
                                     "no memory",
                                     "nothing can be written but marks",
                                     "the page cannot be marked",
                                     "its space cannot be erased"};
  char what[200] = "";
  for (int way = 0; way < 8; way++) {
    timeseries_db_t *db = open_empty(80);
    bool ok = two_that_stopped(db);
    page_t *const pages = s_pages;
    const size_t n = list_pages(db, pages, 64);
    timeseries_field_data_header_t h;
    const uint32_t record = record_of(db, &pages[0], STOPPED, &h);
    TEST_ASSERT_NOT_EQUAL(0, record);
    timeseries_entry_header_t e;
    const uint32_t entry = type_entry_of(db, h.series_id, &e);
    const uint32_t first = pages[0].offset, end = first + pages[0].header.page_size;
    memset(db->type_cache, 0, db->type_cache_size * sizeof(*db->type_cache));
    if (way == 1) tsdb_test_arm_read_fault(record + 200, record + 1000);
    if (way == 2) tsdb_test_arm_read_fault(pages[2].offset + 64, pages[2].offset + pages[2].header.page_size);
    if (way == 3) tsdb_test_arm_read_fault(entry, entry + 8);
    if (way == 4) tsdb_audit_heap_watch(true, 100);
    if (way == 5) tsdb_test_worn_region(0, db->partition->size, 2, true);
    if (way == 6) tsdb_test_worn_region(first, end, 1, false);
    if (way == 7) tsdb_test_worn_region(first, end, 0, true);
    const int64_t start = esp_timer_get_time();
    const bool dropped = drop_page(db);
    const int took = (int)((esp_timer_get_time() - start) / 1000);
    if (way == 1 || way == 2 || way == 3) tsdb_test_disarm_read_fault();
    if (way == 4) tsdb_audit_heap_watch(false, 0);
    const size_t left = list_pages(db, s_pages_after, 64);
    bool gone = true;
    for (size_t i = 0; i < left; i++) gone = gone && s_pages_after[i].offset != first;
    const found_t one = look(1, 0, 0, 0), two = look(2, 0, 0, 0);
    const bool kept = two.newest == T0 + 4 * MINUTE, kept_one = one.newest == T0 + (STOPPED - 1) * MINUTE;
    // The inserts go on, also where the page was.
    int refused = 0;
    if (way == 6 || way == 7) {
      hold_all_but(db, 80 * 1024);
      for (int i = 0; ok && i < 60; i++) refused += !put(i % 4 + 10, T0 + (uint64_t)(20 + i / 4) * DAY, 600, 1);
    }
    tsdb_test_worn_region(0, 0, 0, false);
    close_empty(db);
    printf("FULL_FAILING_STEP %s: dropped %d, gone %d, %d ms, last points kept %d and %d, %d of 60 refused\n", ways[way],
           dropped, gone, took, kept_one, kept, refused);
    const bool may_lose = way >= 3 && way <= 5;
    if (!what[0] && (!ok || !dropped || !gone || refused || took > 2000 || (!may_lose && !kept) ||
                     (!may_lose && way != 1 && !kept_one)))
      snprintf(what, sizeof(what), "%s: dropped %d, gone %d, %d ms, kept %d and %d, %d refused", ways[way], dropped,
               gone, took, kept_one, kept, refused);
    TEST_ASSERT_GREATER_THAN(3, n);
  }
  // One failure, at every place in turn, costs nothing.
  size_t tried[3] = {0};
  for (int kind = 0; kind < 3; kind++) {  // memory, a write or erase, a read of the page
    for (size_t nth = 1; nth < 400; nth++) {
      timeseries_db_t *db = open_empty(80);
      bool ok = put(1, T0, 60, 1) && put(2, T0, 5, 1) && put_texts(30) && to_highest_level(db) && put(10, T0 + DAY, 300, 1) &&
                to_highest_level(db) && put(20, T0 + 9 * DAY, 10, 1);
      const size_t n = list_pages(db, s_pages, 64);
      if (kind == 0) tsdb_audit_allocation_probe(nth, false);
      if (kind == 1) tsdb_test_fail_one_flash_op(nth);
      if (kind == 2) tsdb_audit_fail_later_read_at(s_pages[0].offset + 20, nth - 1);
      const bool dropped = drop_page(db) && drop_page(db);  // the texts are in the second one
      const bool hit = kind == 0 ? tsdb_audit_allocation_hit()
                                 : kind == 1 ? tsdb_test_fail_one_flash_op(0) : nth <= s_pages[0].header.page_size / 40;
      tsdb_audit_allocation_probe(0, false);
      if (kind == 2) tsdb_audit_fail_read_at(0, false);
      const bool one = look(1, 0, 0, 0).newest == T0 + 59 * MINUTE, two = look(2, 0, 0, 0).newest == T0 + 4 * MINUTE &&
                                                                          newest_text() == T0 + 29 * MINUTE;
      TEST_ASSERT_EQUAL_MESSAGE(1, s_texts, "the texts were not in the pages that went: nothing tested");
      close_empty(db);
      if (!hit) break;
      tried[kind]++;
      if (!what[0] && (!ok || !dropped || !one || !two))
        snprintf(what, sizeof(what), "one failure, kind %d, place %u of a drop: dropped %d, last points %d and %d", kind,
                 (unsigned)nth, dropped, one, two);
      TEST_ASSERT_GREATER_THAN(2, n);
    }
  }
  printf("FULL_FAILING_STEP one failure: %u allocations, %u writes and erases, %u reads\n", (unsigned)tried[0],
         (unsigned)tried[1], (unsigned)tried[2]);
  TEST_ASSERT_TRUE_MESSAGE(!what[0], what);
  TEST_ASSERT_GREATER_THAN(8, tried[0]);
  TEST_ASSERT_GREATER_THAN(2, tried[1]);
}
#endif
