/**
 * @file timeseries_lookup_failure_test.c
 * @brief Metadata lookups that cannot read everything.
 *
 * A lookup that ran out of memory, or could not read a part of the metadata,
 * must not be taken for "there is no such thing": an insert would give the
 * measurement a second ID, under which nothing stored before is found, and a
 * delete would remove a measurement's name and leave a part of its data behind.
 */
#include "sdkconfig.h"
#if CONFIG_IDF_TARGET_LINUX
#include "esp_partition.h"
#include "timeseries.h"
#include "timeseries_internal.h"
#include "timeseries_iterator.h"
#include "timeseries_metadata.h"
#include "unity.h"

#include <stdio.h>
#include <string.h>

extern timeseries_db_t *timeseries_get_db_handle(void);
void tsdb_audit_allocation_probe(size_t fail_nth, bool measure);
bool tsdb_audit_allocation_hit(void);
void tsdb_audit_fail_read_at(size_t offset, bool armed);
void tsdb_audit_fail_later_read_at(size_t offset, size_t skip);
void tsdb_test_arm_read_fault(size_t start, size_t end);
void tsdb_test_disarm_read_fault(void);

#define FILLERS 30 /* measurements stored between the two fields of "m" */

static bool insert_point(const char *measurement, const char *field, uint64_t ts) {
  timeseries_field_value_t v = {.type = TIMESERIES_FIELD_TYPE_INT, .data.int_val = (int64_t)ts};
  timeseries_insert_data_t in = {.measurement_name = measurement, .field_names = &field, .field_values = &v,
                                 .num_fields = 1, .timestamps_ms = &ts, .num_points = 1};
  return timeseries_insert(&in);
}
static size_t rows_of(const char *measurement, const char *field) {
  timeseries_query_t q = {.measurement_name = measurement, .field_names = &field, .num_fields = 1};
  timeseries_query_result_t r = {0};
  size_t rows = timeseries_query(&q, &r) ? r.num_points : SIZE_MAX;
  timeseries_query_free_result(&r);
  return rows;
}

/* "m" with the field "first" at the start of the metadata and "late" far behind. */
static void build_database(void) {
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(insert_point("m", "first", 1000));
  for (int i = 0; i < FILLERS; i++) {
    char name[24];
    snprintf(name, sizeof(name), "filler%02d", i);
    TEST_ASSERT_TRUE(insert_point(name, "v", 1000));
  }
  TEST_ASSERT_TRUE(insert_point("m", "late", 1000));
  // No cached IDs or types.
  timeseries_deinit();
  TEST_ASSERT_TRUE(timeseries_init());
}
static void close_database(void) {
  TEST_ASSERT_TRUE(timeseries_clear_all());
  timeseries_deinit();
}

typedef struct {
  uint32_t entry;     /* flash offset of the live entry asked for, 0 if none */
  size_t entries;     /* how many there are */
  size_t live_points; /* records in the database (each has one point here) */
} found_t;
static found_t look_at_flash(timeseries_keytype_t type, const char *key_end) {
  found_t found = {0};
  timeseries_db_t *db = timeseries_get_db_handle();
  timeseries_page_iterator_t pages;
  TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
  timeseries_page_header_t page;
  uint32_t offset, size;
  while (timeseries_page_iterator_next(&pages, &page, &offset, &size)) {
    if (page.page_type == TIMESERIES_PAGE_TYPE_FIELD_DATA) {
      timeseries_fielddata_iterator_t it;
      timeseries_field_data_header_t h;
      TEST_ASSERT_TRUE(timeseries_fielddata_iterator_init(db, offset, size, &it));
      while (timeseries_fielddata_iterator_next(&it, &h))
        if (h.flags & TSDB_FIELDDATA_FLAG_DELETED) found.live_points += h.record_count;
      timeseries_fielddata_iterator_deinit(&it);
    } else if (page.page_type == TIMESERIES_PAGE_TYPE_METADATA) {
      timeseries_entity_iterator_t it;
      timeseries_entry_header_t h;
      TEST_ASSERT_TRUE(timeseries_entity_iterator_init(db, offset, size, &it));
      while (timeseries_entity_iterator_next(&it, &h)) {
        if (h.delete_marker != TIMESERIES_DELETE_MARKER_VALID || h.key_type != type || h.key_len >= 128) continue;
        char key[128];
        TEST_ASSERT_TRUE(timeseries_entity_iterator_read_data(&it, &h, key, NULL));
        key[h.key_len] = '\0';
        const size_t n = strlen(key_end);
        if (h.key_len < n || strcmp(key + h.key_len - n, key_end) != 0) continue;
        found.entry = offset + it.current_entry_offset;
        found.entries++;
      }
      timeseries_entity_iterator_deinit(&it);
    }
  }
  return found;
}

TEST_CASE("lookup failure: a measurement is not deleted by half a list of its series",
          "[lookup_failure][lookup_failure_delete]") {
  build_database();
  const found_t late = look_at_flash(TIMESERIES_KEYTYPE_FIELDLISTINDEX, ":late");
  TEST_ASSERT_EQUAL(1, late.entries);
  TEST_ASSERT_EQUAL(FILLERS + 2, late.live_points);

  tsdb_test_arm_read_fault(late.entry, late.entry + 1);
  const bool field_deleted = timeseries_delete_measurement_and_field("m", "late");
  const bool deleted = timeseries_delete_measurement("m");
  tsdb_test_disarm_read_fault();
  const size_t first = rows_of("m", "first"), late_rows = rows_of("m", "late");

  const bool again = timeseries_delete_measurement("m");
  const size_t left = look_at_flash(TIMESERIES_KEYTYPE_FIELDLISTINDEX, ":late").live_points;
  close_database();
  TEST_ASSERT_FALSE_MESSAGE(field_deleted, "deleting a field that could not be looked up succeeded");
  TEST_ASSERT_FALSE_MESSAGE(deleted, "deleting a measurement by half a list succeeded");
  TEST_ASSERT_EQUAL(1, first);
  TEST_ASSERT_EQUAL(1, late_rows);
  TEST_ASSERT_TRUE(again);
  TEST_ASSERT_EQUAL_MESSAGE(FILLERS, left, "records of the measurement were left behind");
}

/* What an insert into "m" with one failure must leave behind. */
static bool insert_was_clean(bool inserted) {
  const size_t rows = rows_of("m", "first");
  return look_at_flash(TIMESERIES_KEYTYPE_MEASUREMENT, "m").entries == 1 && (inserted ? rows == 2 : rows == 1 || rows == 2);
}

TEST_CASE("lookup failure: an insert does not give a stored measurement a second ID",
          "[lookup_failure][lookup_failure_insert]") {
  char what[80] = "";
  size_t refused = 0, tried = 0;
  // Every allocation once ...
  for (size_t nth = 1; !what[0] && nth < 200; nth++) {
    build_database();
    tsdb_audit_allocation_probe(nth, false);
    const bool ok = insert_point("m", "first", 2000);
    const bool hit = tsdb_audit_allocation_hit();
    tsdb_audit_allocation_probe(0, false);
    if (!insert_was_clean(ok)) snprintf(what, sizeof(what), "allocation %u failed", (unsigned)nth);
    close_database();
    if (!hit) break;
    tried++;
    if (!ok) refused++;
  }
  // ... and one read at each place where a block of metadata may start.
  for (uint32_t at = sizeof(timeseries_page_header_t), block = 64; !what[0] && at < TIMESERIES_METADATA_PAGE_SIZE;
       at += block, block = at - sizeof(timeseries_page_header_t)) {
    build_database();
    const uint32_t entry = look_at_flash(TIMESERIES_KEYTYPE_MEASUREMENT, "m").entry;
    tsdb_audit_fail_read_at(entry - sizeof(timeseries_page_header_t) + at, true);
    const bool ok = insert_point("m", "first", 2000);
    tsdb_audit_fail_read_at(0, false);
    if (!insert_was_clean(ok)) snprintf(what, sizeof(what), "the read at +%u failed", (unsigned)at);
    close_database();
    tried++;
    if (!ok) refused++;
  }
  TEST_ASSERT_TRUE_MESSAGE(!what[0], what);
  TEST_ASSERT_GREATER_THAN(5, tried);
  TEST_ASSERT_GREATER_THAN(0, refused);
}

/* The offsets in the first metadata page at which a read may start: blocks of a
 * buffered scan, and the entries. At most `max` of them. */
static size_t metadata_read_offsets(uint32_t *offsets, size_t max) {
  timeseries_db_t *db = timeseries_get_db_handle();
  timeseries_page_iterator_t pages;
  TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
  timeseries_page_header_t page;
  uint32_t offset, size;
  size_t n = 0;
  while (timeseries_page_iterator_next(&pages, &page, &offset, &size)) {
    if (page.page_type != TIMESERIES_PAGE_TYPE_METADATA) continue;
    for (uint32_t at = sizeof(page), block = 64; at < size && n < max; at += block, block = at - sizeof(page))
      offsets[n++] = offset + at;
    timeseries_entity_iterator_t it;
    timeseries_entry_header_t h;
    TEST_ASSERT_TRUE(timeseries_entity_iterator_init(db, offset, size, &it));
    while (timeseries_entity_iterator_next(&it, &h) && n < max) offsets[n++] = offset + it.current_entry_offset;
    timeseries_entity_iterator_deinit(&it);
  }
  return n;
}

TEST_CASE("lookup failure: a query does not leave out a series whose type it could not read",
          "[lookup_failure][lookup_failure_type]") {
  build_database();
  uint32_t offsets[200];
  const size_t n = metadata_read_offsets(offsets, 200);
  const int64_t whole = 1 + 1;  // "m" has one point in each of two fields
  size_t failed = 0, wrong = 0, wrong_type = 0;
  // The query reads the metadata for the measurement, for its series, and then
  // for the types of those.
  for (size_t i = 0; i < n * 4; i++) {
    timeseries_deinit();  // no type is cached
    TEST_ASSERT_TRUE(timeseries_init());
    tsdb_audit_fail_later_read_at(offsets[i / 4], i % 4);
    timeseries_query_t q = {.measurement_name = "m"};
    timeseries_query_result_t r = {0};
    const bool ok = timeseries_query(&q, &r);
    tsdb_audit_fail_read_at(0, false);
    if (!ok) failed++;
    else if ((int64_t)(r.num_points * r.num_columns) != whole) wrong++;
    for (size_t c = 0; ok && r.num_points && c < r.num_columns; c++)
      if (r.columns[c].type != TIMESERIES_FIELD_TYPE_INT || r.columns[c].values[0].type != TIMESERIES_FIELD_TYPE_INT ||
          r.columns[c].values[0].data.int_val != 1000)
        wrong_type++;
    timeseries_query_free_result(&r);
  }
  close_database();
  TEST_ASSERT_EQUAL_MESSAGE(0, wrong, "an incomplete result was given as a complete one");
  TEST_ASSERT_EQUAL_MESSAGE(0, wrong_type, "values were read as another type");
  TEST_ASSERT_GREATER_THAN(0, failed);
}

TEST_CASE("lookup failure: a query of many series says so if it could not read all of their types",
          "[lookup_failure][lookup_failure_type_many]") {
  // With more series than one lookup each is worth, their types are read in one
  // pass over the metadata.
  enum { SERIES = 100, OFFSETS = 700 };
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
  const char *key = "dev", *field = "v";
  for (int s = 0; s < SERIES; s++) {
    char dev[8];
    snprintf(dev, sizeof(dev), "%d", s);
    const char *value = dev;
    uint64_t ts = 1000 + (uint64_t)s;
    timeseries_field_value_t v = {.type = TIMESERIES_FIELD_TYPE_INT, .data.int_val = s};
    timeseries_insert_data_t in = {.measurement_name = "many", .tag_keys = &key, .tag_values = &value, .num_tags = 1,
                                   .field_names = &field, .field_values = &v, .num_fields = 1, .timestamps_ms = &ts,
                                   .num_points = 1};
    TEST_ASSERT_TRUE(timeseries_insert(&in));
  }
  uint32_t *offsets = malloc(OFFSETS * sizeof(*offsets));
  TEST_ASSERT_NOT_NULL(offsets);
  const size_t n = metadata_read_offsets(offsets, OFFSETS);
  size_t failed = 0, wrong = 0, tried = 0;
  for (size_t i = 0; i < n * 3; i++) {
    timeseries_deinit();
    TEST_ASSERT_TRUE(timeseries_init());
    tsdb_audit_fail_later_read_at(offsets[i / 3], i % 3);
    timeseries_query_t q = {.measurement_name = "many", .field_names = &field, .num_fields = 1};
    timeseries_query_result_t r = {0};
    const bool ok = timeseries_query(&q, &r);
    tsdb_audit_fail_read_at(0, false);
    bool right = ok && r.num_points == SERIES;
    for (size_t p = 0; right && p < SERIES; p++) right = r.columns[0].values[p].data.int_val == (int64_t)p;
    if (!ok) failed++;
    else if (!right) wrong++;
    tried++;
    timeseries_query_free_result(&r);
  }
  free(offsets);
  close_database();
  TEST_ASSERT_GREATER_THAN(300, tried);
  TEST_ASSERT_GREATER_THAN(0, failed);
  TEST_ASSERT_EQUAL_MESSAGE(0, wrong, "an incomplete result was given as a complete one");
}

TEST_CASE("lookup failure: a metadata page that cannot be read is not compacted or given up",
          "[lookup_failure][lookup_failure_page]") {
  // A page with deleted entries in front and live ones behind, and no room.
  build_database();
  for (int i = 0; i < 12; i++) {
    char name[24];
    snprintf(name, sizeof(name), "filler%02d", i);
    TEST_ASSERT_TRUE(timeseries_delete_measurement(name));
  }
  timeseries_db_t *db = timeseries_get_db_handle();
  uint32_t offsets[250];
  const size_t n = metadata_read_offsets(offsets, 250);
  TEST_ASSERT_GREATER_THAN(60, n);
  size_t lost = 0;
  for (size_t i = 0; !lost && i < n; i++) {
    tsdb_audit_fail_read_at(offsets[i], true);
    tsdb_release_empty_metadata_pages(db);
    tsdb_audit_fail_read_at(offsets[i], true);
    // New series until the page is full and compacted.
    for (int s = 0; s < 3; s++) {
      char field[24];
      snprintf(field, sizeof(field), "f%03u_%d", (unsigned)i, s);
      (void)insert_point("grow", field, 1000);
    }
    tsdb_audit_fail_read_at(0, false);
    if (rows_of("m", "first") != 1 || rows_of("m", "late") != 1 || rows_of("filler20", "v") != 1) lost = i + 1;
  }
  timeseries_deinit();
  TEST_ASSERT_TRUE(timeseries_init());
  const bool there = rows_of("m", "first") == 1 && rows_of("m", "late") == 1 && rows_of("filler20", "v") == 1;
  close_database();
  TEST_ASSERT_EQUAL_MESSAGE(0, lost, "index entries were lost (read + 1)");
  TEST_ASSERT_TRUE_MESSAGE(there, "index entries were lost at the next start");
}

TEST_CASE("lookup failure: a value of another type is refused even if the type cannot be looked up",
          "[lookup_failure][lookup_failure_value]") {
  // The series is known by its cached ID, its type has left the type cache
  // (more than 128 series). One string in an integer field makes the field
  // unreadable, for all of its series.
  build_database();
  timeseries_db_t *db = timeseries_get_db_handle();
  uint32_t offsets[200];
  const size_t reads = metadata_read_offsets(offsets, 200);
  size_t accepted = 0, tried = 0;
  for (size_t i = 0; i < reads + 12; i++) {
    TEST_ASSERT_TRUE(insert_point("m", "first", 1000));
    memset(db->type_cache, 0, db->type_cache_size * sizeof(*db->type_cache));
    if (i < reads) tsdb_audit_fail_read_at(offsets[i], true);
    else tsdb_audit_allocation_probe(i - reads + 1, false);
    const char *field = "first";
    uint64_t ts = 2000;
    char text[] = "text";
    timeseries_field_value_t v = {.type = TIMESERIES_FIELD_TYPE_STRING,
                                  .data.string_val = {.str = text, .length = sizeof(text) - 1}};
    timeseries_insert_data_t in = {.measurement_name = "m", .field_names = &field, .field_values = &v,
                                   .num_fields = 1, .timestamps_ms = &ts, .num_points = 1};
    if (timeseries_insert(&in)) accepted++;
    tsdb_audit_fail_read_at(0, false);
    tsdb_audit_allocation_probe(0, false);
    tried++;
  }
  const size_t rows = rows_of("m", "first");
  close_database();
  TEST_ASSERT_GREATER_THAN(20, tried);
  TEST_ASSERT_EQUAL_MESSAGE(0, accepted, "strings were stored in an integer field");
  TEST_ASSERT_EQUAL(1, rows);
}

TEST_CASE("lookup failure: a delete that could not mark every record can be repeated",
          "[lookup_failure][lookup_failure_delete_page]") {
  // Reads in the data page fail, or in the metadata page. Whatever a delete
  // says: after one that succeeded, a new point is the only one.
  size_t wrong = 0, failed = 0, tried = 0;
  for (size_t i = 0; !wrong && i < 60; i++) {
    build_database();
    for (uint64_t t = 0; t < 20; t++) TEST_ASSERT_TRUE(insert_point("m", "first", 3000 + t));
    timeseries_db_t *db = timeseries_get_db_handle();
    // Every record header of "m" is somewhere in the level-0 pages; fail a
    // range that moves through them, then one that moves through the metadata.
    timeseries_page_iterator_t pages;
    TEST_ASSERT_TRUE(timeseries_page_iterator_init(db, &pages));
    timeseries_page_header_t page;
    uint32_t offset, size, start = UINT32_MAX;
    const uint8_t type = i < 30 ? TIMESERIES_PAGE_TYPE_FIELD_DATA : TIMESERIES_PAGE_TYPE_METADATA;
    while (timeseries_page_iterator_next(&pages, &page, &offset, &size))
      if (page.page_type == type) start = offset;
    TEST_ASSERT_NOT_EQUAL(UINT32_MAX, start);
    const uint32_t at = start + sizeof(page) + (uint32_t)(i % 30) * 73;
    tsdb_test_arm_read_fault(at, at + 1);
    bool deleted = timeseries_delete_measurement("m");
    tsdb_test_disarm_read_fault();
    if (!deleted) failed++;
    for (int again = 0; !deleted && again < 3; again++) deleted = timeseries_delete_measurement("m");
    // Not even the type of the old series is left.
    const char *field = "first";
    uint64_t ts = 9000;
    timeseries_field_value_t v = {.type = TIMESERIES_FIELD_TYPE_BOOL, .data.bool_val = true};
    timeseries_insert_data_t in = {.measurement_name = "m", .field_names = &field, .field_values = &v,
                                   .num_fields = 1, .timestamps_ms = &ts, .num_points = 1};
    if (!deleted || !timeseries_insert(&in) || rows_of("m", "first") != 1 || rows_of("m", "late") != 0) wrong = i + 1;
    close_database();
    tried++;
  }
  TEST_ASSERT_EQUAL_MESSAGE(0, wrong, "deleted points came back, or the delete cannot be completed (case + 1)");
  TEST_ASSERT_GREATER_THAN(3, failed);
  TEST_ASSERT_EQUAL(60, tried);
}

/* One point of "tagged", with its tags in one order or the other. */
static bool insert_tagged(bool turned, uint64_t ts, int64_t value) {
  const char *keys[2][2] = {{"dev", "site"}, {"site", "dev"}}, *values[2][2] = {{"7", "A"}, {"A", "7"}};
  const char *field = "f";
  timeseries_field_value_t v = {.type = TIMESERIES_FIELD_TYPE_INT, .data.int_val = value};
  timeseries_insert_data_t in = {.measurement_name = "tagged", .tag_keys = keys[turned], .tag_values = values[turned],
                                 .num_tags = 2, .field_names = &field, .field_values = &v, .num_fields = 1,
                                 .timestamps_ms = &ts, .num_points = 1};
  return timeseries_insert(&in);
}
TEST_CASE("lookup failure: a series that is registered in part does not split the points of its tags",
          "[lookup_failure][lookup_failure_register]") {
  // The registration of a new series breaks off at some allocation, or its
  // delete does. Then its tags come in another order, which is registered in
  // full, and after that in the first order again. Both must go on with one
  // series: of two, a query shows either value for a time that both have.
  size_t split = 0, broken[2] = {0};
  bool deleting = false;
  for (size_t nth = 1; !split; nth++) {
    TEST_ASSERT_TRUE(timeseries_init());
    TEST_ASSERT_TRUE(timeseries_clear_all());
    timeseries_deinit();
    TEST_ASSERT_TRUE(timeseries_init());
    TEST_ASSERT_TRUE(insert_point("other", "f", 1000));
    if (deleting) TEST_ASSERT_TRUE(insert_tagged(true, 1000, 1));
    tsdb_audit_allocation_probe(nth, false);
    const bool done = deleting ? timeseries_delete_measurement("tagged") : insert_tagged(true, 1000, 1);
    const bool hit = tsdb_audit_allocation_hit();
    tsdb_audit_allocation_probe(0, false);
    if (!done) {
      broken[deleting]++;
      timeseries_deinit();
      TEST_ASSERT_TRUE(timeseries_init());
      TEST_ASSERT_TRUE(insert_tagged(false, 1000, 2));
      timeseries_deinit();
      TEST_ASSERT_TRUE(timeseries_init());
      TEST_ASSERT_TRUE(insert_tagged(true, 1000, 3));
      const char *field = "f";
      timeseries_query_t q = {.measurement_name = "tagged", .field_names = &field, .num_fields = 1};
      timeseries_query_result_t r = {0};
      if (!timeseries_query(&q, &r) || r.num_points != 1 || r.columns[0].values[0].data.int_val != 3)
        split = nth + (deleting ? 1000 : 0);
      timeseries_query_free_result(&r);
    }
    close_database();
    if (!hit && deleting) break;
    if (!hit) {
      deleting = true;
      nth = 0;
    }
  }
  TEST_ASSERT_EQUAL_MESSAGE(0, split, "the older of two values for one time is shown (allocation; + 1000: delete)");
  TEST_ASSERT_GREATER_THAN(3, broken[0]);
  TEST_ASSERT_GREATER_THAN(3, broken[1]);
}

/* Live metadata entries of each kind. */
typedef struct {
  size_t measurements, types, tags, fields;
} entries_t;
static entries_t count_entries(void) {
  return (entries_t){look_at_flash(TIMESERIES_KEYTYPE_MEASUREMENT, "").entries,
                     look_at_flash(TIMESERIES_KEYTYPE_FIELDINDEX, "").entries,
                     look_at_flash(TIMESERIES_KEYTYPE_TAGINDEX, "").entries,
                     look_at_flash(TIMESERIES_KEYTYPE_FIELDLISTINDEX, "").entries};
}
static bool is_listed(const char *measurement) {
  char **names = NULL;
  size_t n = 0;
  bool found = false;
  TEST_ASSERT_TRUE(timeseries_get_measurements(&names, &n));
  for (size_t i = 0; i < n; i++) {
    if (strcmp(names[i], measurement) == 0) found = true;
    free(names[i]);
  }
  free(names);
  return found;
}

TEST_CASE("lookup failure: an insert that can never be registered leaves nothing behind",
          "[lookup_failure][lookup_failure_long_tag]") {
  // A tag or field too long for an index entry. A series that is in the list
  // of a field but has no type makes earlier firmware read nothing of the
  // field at all, and a measurement without points would be listed.
  build_database();
  const entries_t before = count_entries();
  char too_long[140];
  memset(too_long, 'x', sizeof(too_long));
  too_long[130] = '\0';
  size_t accepted = 0;
  for (int i = 0; i < 8; i++) {
    const char *keys[] = {"dev", i & 1 ? "note" : too_long}, *values[] = {"7", i & 1 ? too_long : "ok"};
    const char *field = i & 2 ? too_long : "first";
    uint64_t ts = 5000;
    timeseries_field_value_t v = {.type = TIMESERIES_FIELD_TYPE_INT, .data.int_val = 1};
    timeseries_insert_data_t in = {.measurement_name = i & 4 ? "fresh" : "m", .tag_keys = keys, .tag_values = values,
                                   .num_tags = i & 2 ? 1 : 2, .field_names = &field, .field_values = &v,
                                   .num_fields = 1, .timestamps_ms = &ts, .num_points = 1};
    if (timeseries_insert(&in)) accepted++;
  }
  const entries_t after = count_entries();
  const bool listed = is_listed("fresh");
  close_database();
  TEST_ASSERT_EQUAL(0, accepted);
  TEST_ASSERT_EQUAL_MESSAGE(before.fields, after.fields, "a refused series is in the list of its field");
  TEST_ASSERT_EQUAL_MESSAGE(before.tags, after.tags, "a refused series is in the list of a tag");
  TEST_ASSERT_EQUAL(before.types, after.types);
  TEST_ASSERT_EQUAL_MESSAGE(before.measurements, after.measurements, "a measurement without points was created");
  TEST_ASSERT_FALSE(listed);
}

bool tsdb_test_fail_mark(size_t nth);
TEST_CASE("lookup failure: a delete that says it is done leaves nothing of the measurement",
          "[lookup_failure][lookup_failure_delete_done]") {
  // One flash write fails, or one read of the metadata; a delete that reports
  // that is repeated. Then neither the name nor an entry of a series is left.
  uint32_t offsets[200];
  size_t listed = 0, left = 0, failed = 0, tried = 0, n = 0;
  char first[64] = "";
  for (size_t i = 0;; i++) {
    TEST_ASSERT_TRUE(timeseries_init());
    TEST_ASSERT_TRUE(timeseries_clear_all());
    TEST_ASSERT_TRUE(insert_point("other", "v", 1000));
    const entries_t rest = count_entries();
    for (int d = 0; d < 3; d++) {
      char dev[8];
      snprintf(dev, sizeof(dev), "%d", d);
      const char *key = "dev", *value = dev, *fields[] = {"a", "b"};
      uint64_t ts = 1000;
      timeseries_field_value_t v[2] = {{.type = TIMESERIES_FIELD_TYPE_INT, .data.int_val = d},
                                       {.type = TIMESERIES_FIELD_TYPE_INT, .data.int_val = d}};
      timeseries_insert_data_t in = {.measurement_name = "m", .tag_keys = &key, .tag_values = &value, .num_tags = 1,
                                     .field_names = fields, .field_values = v, .num_fields = 2, .timestamps_ms = &ts,
                                     .num_points = 1};
      TEST_ASSERT_TRUE(timeseries_insert(&in));
    }
    // As a registration leaves it that broke off: tags of a series that no field lists.
    timeseries_db_t *db = timeseries_get_db_handle();
    uint32_t id = 0;
    const char *lone_key = "dev", *lone_value = "9";
    const unsigned char lone[16] = {1, 2, 3};
    TEST_ASSERT_TRUE(tsdb_find_measurement_id(db, "m", &id));
    TEST_ASSERT_TRUE(xSemaphoreTake(db->flash_write_mutex, portMAX_DELAY) == pdTRUE);
    const bool left_over = tsdb_index_tags_for_series(db, id, &lone_key, &lone_value, 1, lone);
    xSemaphoreGive(db->flash_write_mutex);
    TEST_ASSERT_TRUE(left_over);
    timeseries_deinit();
    TEST_ASSERT_TRUE(timeseries_init());
    if (!i) n = metadata_read_offsets(offsets, 200);
    const bool reads = i < n * 6;
    if (reads) tsdb_audit_fail_later_read_at(offsets[i / 6], i % 6);
    else tsdb_test_fail_mark(i - n * 6 + 1);
    bool done = timeseries_delete_measurement("m");
    tsdb_audit_fail_read_at(0, false);
    const bool hit = tsdb_test_fail_mark(0);
    if (!done) failed++;
    const bool said_so = done;
    for (int again = 0; !done && again < 3; again++) done = timeseries_delete_measurement("m");
    const bool name = is_listed("m");
    const entries_t now = count_entries();
    const bool clean = now.types == rest.types && now.tags == rest.tags && now.fields == rest.fields;
    if ((!done || name || !clean) && !first[0])
      snprintf(first, sizeof(first), "%s %u, delete %d", reads ? "read" : "write", (unsigned)(reads ? i : i - n * 6 + 1),
               said_so);
    listed += name;
    left += !clean;
    TEST_ASSERT_TRUE(done);
    close_database();
    if (!reads && !hit) break;
    tried++;
  }
  printf("LOOKUP_FAILURE_DELETE_DONE %u faults, %u deletes failed, %u times still listed, %u with entries left, first: %s\n",
         (unsigned)tried, (unsigned)failed, (unsigned)listed, (unsigned)left, first);
  TEST_ASSERT_GREATER_THAN(10, failed);
  TEST_ASSERT_EQUAL_MESSAGE(0, listed, first);
  TEST_ASSERT_EQUAL_MESSAGE(0, left, first);
}
#endif
