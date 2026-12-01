/**
 * @file timeseries_type_cache_race_test.c
 * @brief Regression tests for P-C5: TOCTOU race where an unlocked flash scan in
 *        tsdb_lookup_series_type_cached() / tsdb_lookup_series_type_status()
 *        poisons type_cache across delete/clear_all.
 */

#include "sdkconfig.h"
#include "unity.h"
#include "timeseries.h"
#include "timeseries_internal.h"
#include "timeseries_metadata.h"
#include "mbedtls/md.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>

extern timeseries_db_t *timeseries_get_db_handle(void);

#if CONFIG_IDF_TARGET_LINUX

extern void tsdb_audit_on_post_read(
    bool (*callback)(size_t offset, const void *buffer, size_t size));

typedef enum {
    PC5_LOOKUP_CACHED,
    PC5_LOOKUP_STATUS,
} pc5_lookup_mode_t;

typedef enum {
    PC5_DELETE_MEASUREMENT,
    PC5_DELETE_FIELD,
    PC5_CLEAR_ALL,
} pc5_delete_mode_t;

static timeseries_db_t *s_race_db = NULL;
static unsigned char s_target_series_id[16];
static uint8_t s_target_type = 0;
static pc5_lookup_mode_t s_lookup_mode = PC5_LOOKUP_CACHED;
static SemaphoreHandle_t s_scan_read_done = NULL;
static SemaphoreHandle_t s_allow_reader_finish = NULL;
static SemaphoreHandle_t s_reader_done = NULL;
static bool s_reader_found = false;
static timeseries_field_type_e s_reader_type = TIMESERIES_FIELD_TYPE_FLOAT;

static void compute_series_id(const char *measurement, const char *field,
                              unsigned char out[16]) {
    char key[128];
    int len = snprintf(key, sizeof(key), "%s:%s", measurement, field);
    TEST_ASSERT_GREATER_THAN(0, len);
    TEST_ASSERT_LESS_THAN((int)sizeof(key), len);
    TEST_ASSERT_EQUAL(
        0, mbedtls_md(mbedtls_md_info_from_type(MBEDTLS_MD_MD5),
                      (const unsigned char *)key, (size_t)len, out));
}

static bool buffer_contains_fieldindex(const uint8_t *buf, size_t size,
                                       const unsigned char series_id[16],
                                       uint8_t field_type) {
    const size_t entry_len = sizeof(timeseries_entry_header_t) + 16 + 1;
    if (!buf || size < entry_len) {
        return false;
    }
    for (size_t i = 0; i + entry_len <= size; i++) {
        timeseries_entry_header_t hdr;
        memcpy(&hdr, buf + i, sizeof(hdr));
        if (hdr.delete_marker == TIMESERIES_DELETE_MARKER_VALID &&
            hdr.key_type == TIMESERIES_KEYTYPE_FIELDINDEX &&
            hdr.key_len == 16 && hdr.value_len == 1 &&
            memcmp(buf + i + sizeof(hdr), series_id, 16) == 0 &&
            buf[i + sizeof(hdr) + 16] == field_type) {
            return true;
        }
    }
    return false;
}

/* Fires inside reader task right after scan_series_type() reads the metadata
 * page bytes containing the valid FIELDINDEX entry into RAM, before
 * scan_series_type() returns and attempts to populate type_cache. */
static bool reader_pause_after_fieldindex_read(size_t offset,
                                               const void *buffer,
                                               size_t size) {
    (void)offset;
    if (!buffer_contains_fieldindex((const uint8_t *)buffer, size,
                                    s_target_series_id, s_target_type)) {
        return false;
    }
    xSemaphoreGive(s_scan_read_done);
    xSemaphoreTake(s_allow_reader_finish, pdMS_TO_TICKS(5000));
    return true;
}

static void reader_task(void *arg) {
    (void)arg;
    tsdb_audit_on_post_read(reader_pause_after_fieldindex_read);
    timeseries_field_type_e found_type = TIMESERIES_FIELD_TYPE_FLOAT;
    if (s_lookup_mode == PC5_LOOKUP_CACHED) {
        s_reader_found = tsdb_lookup_series_type_cached(
            s_race_db, s_target_series_id, &found_type);
    } else {
        s_reader_found =
            tsdb_lookup_series_type_status(s_race_db, s_target_series_id,
                                           &found_type) ==
            TSDB_SERIES_TYPE_FOUND;
    }
    tsdb_audit_on_post_read(NULL);
    s_reader_type = found_type;
    xSemaphoreGive(s_reader_done);
    vTaskDelete(NULL);
}

static bool insert_int_point(const char *measurement, const char *field,
                             uint64_t ts, int64_t val) {
    timeseries_field_value_t fv = {.type = TIMESERIES_FIELD_TYPE_INT,
                                   .data.int_val = val};
    timeseries_insert_data_t ins = {
        .measurement_name = measurement,
        .field_names = &field,
        .num_fields = 1,
        .timestamps_ms = &ts,
        .field_values = &fv,
        .num_points = 1,
    };
    return timeseries_insert(&ins);
}

static void run_pre_delete_scan_race(pc5_lookup_mode_t lookup_mode,
                                     pc5_delete_mode_t delete_mode) {
    TEST_ASSERT_TRUE(timeseries_init());
    TEST_ASSERT_TRUE(timeseries_clear_all());

    const char *meas = "m";
    const char *field = "f";
    TEST_ASSERT_TRUE(insert_int_point(meas, field, 1000, 42));

    timeseries_db_t *db = timeseries_get_db_handle();
    TEST_ASSERT_NOT_NULL(db);
    compute_series_id(meas, field, s_target_series_id);
    s_target_type = (uint8_t)TIMESERIES_FIELD_TYPE_INT;
    s_race_db = db;
    s_lookup_mode = lookup_mode;
    s_reader_found = false;

    /* Sanity check: FIELDINDEX is on flash with type INT. */
    timeseries_field_type_e check_type = TIMESERIES_FIELD_TYPE_FLOAT;
    TEST_ASSERT_TRUE(tsdb_lookup_series_type_in_metadata(
        db, s_target_series_id, &check_type));
    TEST_ASSERT_EQUAL(TIMESERIES_FIELD_TYPE_INT, check_type);

    /* Force a type_cache miss for the reader task so it must scan flash. */
    tsdb_clear_type_cache(db);

    s_scan_read_done = xSemaphoreCreateBinary();
    s_allow_reader_finish = xSemaphoreCreateBinary();
    s_reader_done = xSemaphoreCreateBinary();
    TEST_ASSERT_NOT_NULL(s_scan_read_done);
    TEST_ASSERT_NOT_NULL(s_allow_reader_finish);
    TEST_ASSERT_NOT_NULL(s_reader_done);

    TEST_ASSERT_EQUAL(pdPASS,
                      xTaskCreate(reader_task, "pc5_reader", 8192, NULL,
                                  tskIDLE_PRIORITY + 1, NULL));

    /* Wait until reader has snapshotted gen and read pre-delete FIELDINDEX. */
    bool scan_paused =
        xSemaphoreTake(s_scan_read_done, pdMS_TO_TICKS(2000)) == pdTRUE;

    /* Now delete/clear the series completely while reader is paused. */
    bool deleted = false;
    if (scan_paused) {
        switch (delete_mode) {
            case PC5_DELETE_MEASUREMENT:
                deleted = timeseries_delete_measurement(meas);
                break;
            case PC5_DELETE_FIELD:
                deleted = timeseries_delete_measurement_and_field(meas, field);
                break;
            case PC5_CLEAR_ALL:
                deleted = timeseries_clear_all();
                break;
        }
    }

    bool absent_on_flash_after_delete =
        !tsdb_lookup_series_type_in_metadata(db, s_target_series_id,
                                             &check_type);

    /* Resume reader so it tries to store its stale pre-delete type in cache. */
    xSemaphoreGive(s_allow_reader_finish);
    bool reader_finished =
        xSemaphoreTake(s_reader_done, pdMS_TO_TICKS(2000)) == pdTRUE;

    /* 1) type_cache must NOT have been poisoned by the stale reader. */
    timeseries_field_type_e after_type = TIMESERIES_FIELD_TYPE_FLOAT;
    bool cache_poisoned =
        tsdb_lookup_series_type_cached(db, s_target_series_id, &after_type);

    /* 2) Subsequent tsdb_ensure_series_type_in_metadata() MUST write FIELDINDEX
     *    to flash (not skip it via a stale cache hit!). */
    bool ensured = tsdb_ensure_series_type_in_metadata(
        db, s_target_series_id, TIMESERIES_FIELD_TYPE_INT);
    timeseries_field_type_e flash_type = TIMESERIES_FIELD_TYPE_FLOAT;
    bool written_to_flash = tsdb_lookup_series_type_in_metadata(
        db, s_target_series_id, &flash_type);

    vSemaphoreDelete(s_scan_read_done);
    vSemaphoreDelete(s_allow_reader_finish);
    vSemaphoreDelete(s_reader_done);
    s_scan_read_done = s_allow_reader_finish = s_reader_done = NULL;
    s_race_db = NULL;
    timeseries_deinit();

    TEST_ASSERT_TRUE(scan_paused);
    TEST_ASSERT_TRUE(deleted);
    TEST_ASSERT_TRUE(absent_on_flash_after_delete);
    TEST_ASSERT_TRUE(reader_finished);
    TEST_ASSERT_TRUE(s_reader_found);
    TEST_ASSERT_EQUAL(TIMESERIES_FIELD_TYPE_INT, s_reader_type);
    TEST_ASSERT_FALSE_MESSAGE(
        cache_poisoned,
        "Stale pre-delete scan poisoned type_cache after delete/clear");
    TEST_ASSERT_TRUE(ensured);
    TEST_ASSERT_TRUE_MESSAGE(
        written_to_flash,
        "tsdb_ensure_series_type_in_metadata skipped writing FIELDINDEX to flash");
    TEST_ASSERT_EQUAL(TIMESERIES_FIELD_TYPE_INT, flash_type);
}

TEST_CASE("pc5: tsdb_lookup_series_type_cached race with delete_measurement",
          "[cache][pc5]") {
    run_pre_delete_scan_race(PC5_LOOKUP_CACHED, PC5_DELETE_MEASUREMENT);
}

TEST_CASE("pc5: tsdb_lookup_series_type_status race with delete_measurement_and_field",
          "[cache][pc5]") {
    run_pre_delete_scan_race(PC5_LOOKUP_STATUS, PC5_DELETE_FIELD);
}

TEST_CASE("pc5: tsdb_lookup_series_type_cached race with clear_all",
          "[cache][pc5]") {
    run_pre_delete_scan_race(PC5_LOOKUP_CACHED, PC5_CLEAR_ALL);
}

/* Race 2: reader starts its scan AFTER delete_measurement has already bumped
 * schema_gen on entry, BEFORE delete_measurement finishes soft-deleting
 * FIELDINDEX on flash. If delete does not bump schema_gen again under
 * type_cache_mutex after flash deletion, the reader snapshots the already-bumped
 * gen, reads the still-valid FIELDINDEX, and poisons type_cache after
 * tsdb_clear_type_cache() runs. */
static SemaphoreHandle_t s_deleter_entered_flash = NULL;
static SemaphoreHandle_t s_allow_deleter_finish = NULL;
static SemaphoreHandle_t s_deleter_done = NULL;
static bool s_deleter_ok = false;

static bool deleter_pause_before_meta_delete(size_t offset, const void *buffer,
                                             size_t size) {
    (void)offset;
    (void)buffer;
    (void)size;
    /* First flash read inside delete_measurement_owned happens AFTER the
     * entry schema_gen bump and BEFORE FIELDINDEX is soft-deleted. */
    xSemaphoreGive(s_deleter_entered_flash);
    xSemaphoreTake(s_allow_deleter_finish, pdMS_TO_TICKS(5000));
    return true;
}

static void deleter_task(void *arg) {
    const char *meas = (const char *)arg;
    tsdb_audit_on_post_read(deleter_pause_before_meta_delete);
    s_deleter_ok = timeseries_delete_measurement(meas);
    tsdb_audit_on_post_read(NULL);
    xSemaphoreGive(s_deleter_done);
    vTaskDelete(NULL);
}

TEST_CASE("pc5: scan started mid-delete before flash soft-delete cannot poison type_cache",
          "[cache][pc5]") {
    TEST_ASSERT_TRUE(timeseries_init());
    TEST_ASSERT_TRUE(timeseries_clear_all());

    const char *meas = "m";
    const char *field = "f";
    TEST_ASSERT_TRUE(insert_int_point(meas, field, 1000, 42));

    timeseries_db_t *db = timeseries_get_db_handle();
    TEST_ASSERT_NOT_NULL(db);
    compute_series_id(meas, field, s_target_series_id);
    s_target_type = (uint8_t)TIMESERIES_FIELD_TYPE_INT;
    s_race_db = db;
    s_lookup_mode = PC5_LOOKUP_CACHED;
    s_reader_found = false;
    s_deleter_ok = false;

    /* Force type_cache miss. */
    tsdb_clear_type_cache(db);

    s_deleter_entered_flash = xSemaphoreCreateBinary();
    s_allow_deleter_finish = xSemaphoreCreateBinary();
    s_deleter_done = xSemaphoreCreateBinary();
    s_scan_read_done = xSemaphoreCreateBinary();
    s_allow_reader_finish = xSemaphoreCreateBinary();
    s_reader_done = xSemaphoreCreateBinary();
    TEST_ASSERT_NOT_NULL(s_deleter_entered_flash);
    TEST_ASSERT_NOT_NULL(s_allow_deleter_finish);
    TEST_ASSERT_NOT_NULL(s_deleter_done);
    TEST_ASSERT_NOT_NULL(s_scan_read_done);
    TEST_ASSERT_NOT_NULL(s_allow_reader_finish);
    TEST_ASSERT_NOT_NULL(s_reader_done);

    /* 1) Start deleter; wait until it has bumped schema_gen on entry and
     *    begun scanning flash (before FIELDINDEX is deleted). */
    TEST_ASSERT_EQUAL(pdPASS,
                      xTaskCreate(deleter_task, "pc5_deleter", 8192,
                                  (void *)meas, tskIDLE_PRIORITY + 1, NULL));
    bool deleter_paused =
        xSemaphoreTake(s_deleter_entered_flash, pdMS_TO_TICKS(2000)) == pdTRUE;

    /* 2) Start reader NOW (snapshots post-entry schema_gen), let it read the
     *    still-valid FIELDINDEX, and pause before storing into type_cache. */
    bool scan_paused = false;
    if (deleter_paused) {
        TEST_ASSERT_EQUAL(pdPASS,
                          xTaskCreate(reader_task, "pc5_reader2", 8192, NULL,
                                      tskIDLE_PRIORITY + 1, NULL));
        scan_paused =
            xSemaphoreTake(s_scan_read_done, pdMS_TO_TICKS(2000)) == pdTRUE;
    }

    /* 3) Let deleter complete soft-deleting FIELDINDEX and clearing type_cache. */
    xSemaphoreGive(s_allow_deleter_finish);
    bool deleter_finished =
        xSemaphoreTake(s_deleter_done, pdMS_TO_TICKS(2000)) == pdTRUE;

    /* 4) Let reader resume and attempt to store its stale INT type. */
    xSemaphoreGive(s_allow_reader_finish);
    bool reader_finished =
        xSemaphoreTake(s_reader_done, pdMS_TO_TICKS(2000)) == pdTRUE;

    /* 5) Verify type_cache is NOT poisoned and re-inserting as FLOAT succeeds! */
    timeseries_field_type_e cached_type = TIMESERIES_FIELD_TYPE_BOOL;
    bool cache_poisoned =
        tsdb_lookup_series_type_cached(db, s_target_series_id, &cached_type);

    uint64_t ts = 2000;
    timeseries_field_value_t fv = {.type = TIMESERIES_FIELD_TYPE_FLOAT,
                                   .data.float_val = 3.14};
    timeseries_insert_data_t ins = {
        .measurement_name = meas,
        .field_names = &field,
        .num_fields = 1,
        .timestamps_ms = &ts,
        .field_values = &fv,
        .num_points = 1,
    };
    bool reinsert_float_ok = timeseries_insert(&ins);
    timeseries_field_type_e flash_type = TIMESERIES_FIELD_TYPE_BOOL;
    bool flash_has_float =
        tsdb_lookup_series_type_in_metadata(db, s_target_series_id, &flash_type);

    vSemaphoreDelete(s_deleter_entered_flash);
    vSemaphoreDelete(s_allow_deleter_finish);
    vSemaphoreDelete(s_deleter_done);
    vSemaphoreDelete(s_scan_read_done);
    vSemaphoreDelete(s_allow_reader_finish);
    vSemaphoreDelete(s_reader_done);
    s_deleter_entered_flash = s_allow_deleter_finish = s_deleter_done = NULL;
    s_scan_read_done = s_allow_reader_finish = s_reader_done = NULL;
    s_race_db = NULL;
    timeseries_deinit();

    TEST_ASSERT_TRUE(deleter_paused);
    TEST_ASSERT_TRUE(scan_paused);
    TEST_ASSERT_TRUE(deleter_finished);
    TEST_ASSERT_TRUE(s_deleter_ok);
    TEST_ASSERT_TRUE(reader_finished);
    TEST_ASSERT_TRUE(s_reader_found);
    TEST_ASSERT_FALSE_MESSAGE(
        cache_poisoned,
        "Mid-delete scan poisoned type_cache after delete_measurement finished");
    TEST_ASSERT_TRUE_MESSAGE(
        reinsert_float_ok,
        "Re-insert with new type FLOAT failed due to stale type_cache entry");
    TEST_ASSERT_TRUE(flash_has_float);
    TEST_ASSERT_EQUAL(TIMESERIES_FIELD_TYPE_FLOAT, flash_type);
}

#endif /* CONFIG_IDF_TARGET_LINUX */

TEST_CASE("pc5: tsdb_type_cache_store_if_gen rejects stale pre-delete generation",
          "[cache][pc5]") {
    TEST_ASSERT_TRUE(timeseries_init());
    TEST_ASSERT_TRUE(timeseries_clear_all());

    const char *meas = "m_gen";
    const char *field = "f_gen";
    uint64_t ts = 1000;
    timeseries_field_value_t fv = {.type = TIMESERIES_FIELD_TYPE_INT,
                                   .data.int_val = 7};
    timeseries_insert_data_t ins = {
        .measurement_name = meas,
        .field_names = &field,
        .num_fields = 1,
        .timestamps_ms = &ts,
        .field_values = &fv,
        .num_points = 1,
    };
    TEST_ASSERT_TRUE(timeseries_insert(&ins));

    timeseries_db_t *db = timeseries_get_db_handle();
    TEST_ASSERT_NOT_NULL(db);

    unsigned char sid[16];
    char key[64];
    int klen = snprintf(key, sizeof(key), "%s:%s", meas, field);
    TEST_ASSERT_GREATER_THAN(0, klen);
    TEST_ASSERT_EQUAL(
        0, mbedtls_md(mbedtls_md_info_from_type(MBEDTLS_MD_MD5),
                      (const unsigned char *)key, (size_t)klen, sid));

    /* Snapshot schema_gen before delete (simulating scan started pre-delete). */
    uint32_t pre_delete_gen =
        atomic_load_explicit(&db->schema_gen, memory_order_acquire);

    /* Delete measurement completely. */
    TEST_ASSERT_TRUE(timeseries_delete_measurement(meas));

    /* Delayed store with pre-delete gen must NOT poison type_cache. */
    tsdb_type_cache_store_if_gen(db, sid, TIMESERIES_FIELD_TYPE_INT,
                                 pre_delete_gen);

    timeseries_field_type_e found_type = TIMESERIES_FIELD_TYPE_FLOAT;
    TEST_ASSERT_FALSE(tsdb_lookup_series_type_cached(db, sid, &found_type));

    /* Subsequent tsdb_ensure_series_type_in_metadata() MUST write FIELDINDEX
     * to flash. */
    TEST_ASSERT_TRUE(tsdb_ensure_series_type_in_metadata(
        db, sid, TIMESERIES_FIELD_TYPE_INT));
    TEST_ASSERT_TRUE(tsdb_lookup_series_type_in_metadata(db, sid, &found_type));
    TEST_ASSERT_EQUAL(TIMESERIES_FIELD_TYPE_INT, found_type);

    /* Matching current gen DOES store into type_cache. */
    tsdb_clear_type_cache(db);
    uint32_t cur_gen =
        atomic_load_explicit(&db->schema_gen, memory_order_acquire);
    unsigned char fake_sid[16];
    memset(fake_sid, 0xA5, sizeof(fake_sid));
    tsdb_type_cache_store_if_gen(db, fake_sid, TIMESERIES_FIELD_TYPE_STRING,
                                 cur_gen);
    found_type = TIMESERIES_FIELD_TYPE_FLOAT;
    TEST_ASSERT_TRUE(tsdb_lookup_series_type_cached(db, fake_sid, &found_type));
    TEST_ASSERT_EQUAL(TIMESERIES_FIELD_TYPE_STRING, found_type);

    timeseries_deinit();
}
