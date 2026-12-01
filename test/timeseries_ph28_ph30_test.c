/**
 * @file timeseries_ph28_ph30_test.c
 * @brief TDD regression tests for P-H28, P-H29, and P-H30.
 */

#include "sdkconfig.h"
#include "unity.h"
#include "timeseries.h"
#include "timeseries_cache.h"
#include "timeseries_internal.h"
#include "timeseries_iterator.h"
#include "timeseries_metadata.h"
#include "timeseries_page_cache.h"
#include "timeseries_page_cache_snapshot.h"
#include "timeseries_points_iterator.h"
#include "mbedtls/md.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern timeseries_db_t *timeseries_get_db_handle(void);

#if CONFIG_IDF_TARGET_LINUX

extern void tsdb_audit_on_cache_insert(void (*callback)(void));
extern void tsdb_audit_fail_calloc(size_t count, size_t size);
extern bool tsdb_audit_calloc_failed(void);

/* ============================================================================
 * P-H28: insert_ordered_once() must insert into series_cache while holding
 * flash_write_mutex so a concurrent delete/clear_all cannot delete metadata,
 * clear series_cache, and then get re-poisoned by the unlocked insert.
 * ============================================================================ */

typedef enum {
    PH28_DELETE_MEASUREMENT,
    PH28_DELETE_FIELD,
} ph28_delete_mode_t;

static ph28_delete_mode_t s_ph28_mode = PH28_DELETE_MEASUREMENT;
static const char *s_ph28_meas = "ph28_meas";
static const char *s_ph28_field = "val";
static SemaphoreHandle_t s_ph28_delete_trigger = NULL;
static SemaphoreHandle_t s_ph28_delete_done = NULL;
static SemaphoreHandle_t s_ph28_insert_done = NULL;
static _Atomic bool s_ph28_delete_finished = false;
static bool s_ph28_delete_ran_before_cache_insert = false;
static bool s_ph28_delete_ok = false;
static bool s_ph28_insert_ok = false;
static bool s_ph28_insert_finished_after_delete = false;

static void ph28_compute_series_id(const char *meas, const char *field,
                                   unsigned char out[16]) {
    char key[128];
    int len = snprintf(key, sizeof(key), "%s:%s", meas, field);
    TEST_ASSERT_GREATER_THAN(0, len);
    TEST_ASSERT_LESS_THAN((int)sizeof(key), len);
    TEST_ASSERT_EQUAL(
        0, mbedtls_md(mbedtls_md_info_from_type(MBEDTLS_MD_MD5),
                      (const unsigned char *)key, (size_t)len, out));
}

static void ph28_on_cache_insert(void) {
    /* Wake the higher-priority deleter task. If flash_write_mutex was already
     * released (bug), the deleter runs to completion right here before
     * tsdb_cache_insert_series_id() populates the cache, re-poisoning it!
     * If flash_write_mutex is still held (fixed), the deleter blocks on
     * flash_write_mutex until after cache insert + unlock, so this wait times
     * out and the deleter is serialized cleanly after the cache insert. */
    xSemaphoreGive(s_ph28_delete_trigger);
    if (xSemaphoreTake(s_ph28_delete_done, pdMS_TO_TICKS(100)) == pdTRUE) {
        s_ph28_delete_ran_before_cache_insert = true;
        /* Re-give so main test task can also observe completion. */
        xSemaphoreGive(s_ph28_delete_done);
    }
}

static void ph28_deleter_task(void *arg) {
    (void)arg;
    if (xSemaphoreTake(s_ph28_delete_trigger, pdMS_TO_TICKS(2000)) == pdTRUE) {
        if (s_ph28_mode == PH28_DELETE_MEASUREMENT) {
            s_ph28_delete_ok = timeseries_delete_measurement(s_ph28_meas);
        } else {
            s_ph28_delete_ok = timeseries_delete_measurement_and_field(s_ph28_meas, s_ph28_field);
        }
        atomic_store(&s_ph28_delete_finished, true);
        xSemaphoreGive(s_ph28_delete_done);
    }
    vTaskDelete(NULL);
}

static void ph28_inserter_task(void *arg) {
    (void)arg;
    uint64_t ts = 1000;
    timeseries_field_value_t fv = {
        .type = TIMESERIES_FIELD_TYPE_INT,
        .data.int_val = 777,
    };
    const char *fields[1] = {s_ph28_field};
    timeseries_insert_data_t ins = {
        .measurement_name = s_ph28_meas,
        .field_names = fields,
        .num_fields = 1,
        .timestamps_ms = &ts,
        .field_values = &fv,
        .num_points = 1,
    };

    tsdb_audit_on_cache_insert(ph28_on_cache_insert);
    s_ph28_insert_ok = timeseries_insert(&ins);
    tsdb_audit_on_cache_insert(NULL);
    s_ph28_insert_finished_after_delete = atomic_load(&s_ph28_delete_finished);
    xSemaphoreGive(s_ph28_insert_done);
    vTaskDelete(NULL);
}

static void run_ph28_race(ph28_delete_mode_t mode) {
    TEST_ASSERT_TRUE(timeseries_init());
    TEST_ASSERT_TRUE(timeseries_clear_all());

    s_ph28_mode = mode;
    atomic_store(&s_ph28_delete_finished, false);
    s_ph28_delete_ran_before_cache_insert = false;
    s_ph28_delete_ok = false;
    s_ph28_insert_ok = false;
    s_ph28_insert_finished_after_delete = false;

    s_ph28_delete_trigger = xSemaphoreCreateBinary();
    s_ph28_delete_done = xSemaphoreCreateBinary();
    s_ph28_insert_done = xSemaphoreCreateBinary();
    TEST_ASSERT_NOT_NULL(s_ph28_delete_trigger);
    TEST_ASSERT_NOT_NULL(s_ph28_delete_done);
    TEST_ASSERT_NOT_NULL(s_ph28_insert_done);

    /* Deleter has higher priority so as soon as flash_write_mutex is released
     * it preempts and runs before the inserter appends points, exercising the
     * retry path deterministically. */
    TEST_ASSERT_EQUAL(pdPASS,
                      xTaskCreate(ph28_deleter_task, "ph28_del", 8192, NULL,
                                  tskIDLE_PRIORITY + 2, NULL));
    TEST_ASSERT_EQUAL(pdPASS,
                      xTaskCreate(ph28_inserter_task, "ph28_ins", 8192, NULL,
                                  tskIDLE_PRIORITY + 1, NULL));

    TEST_ASSERT_EQUAL(pdTRUE, xSemaphoreTake(s_ph28_insert_done, pdMS_TO_TICKS(5000)));
    TEST_ASSERT_EQUAL(pdTRUE, xSemaphoreTake(s_ph28_delete_done, pdMS_TO_TICKS(5000)));

    vSemaphoreDelete(s_ph28_delete_trigger);
    vSemaphoreDelete(s_ph28_delete_done);
    vSemaphoreDelete(s_ph28_insert_done);
    s_ph28_delete_trigger = NULL;
    s_ph28_delete_done = NULL;
    s_ph28_insert_done = NULL;

    /* Core race invariant: delete must NOT run between metadata write and
     * series_cache insert (both must be protected by flash_write_mutex). */
    TEST_ASSERT_FALSE_MESSAGE(
        s_ph28_delete_ran_before_cache_insert,
        "delete/clear_all ran between flash_write_mutex unlock and tsdb_cache_insert_series_id");
    TEST_ASSERT_TRUE(s_ph28_delete_ok);
    TEST_ASSERT_TRUE(s_ph28_insert_ok);

    timeseries_db_t *db = timeseries_get_db_handle();
    TEST_ASSERT_NOT_NULL(db);
    unsigned char sid[16];
    ph28_compute_series_id(s_ph28_meas, s_ph28_field, sid);

    if (s_ph28_insert_finished_after_delete) {
        /* Insert retried after delete: metadata AND data must both exist and
         * be queryable (no orphaned unqueryable data from poisoned cache). */
        timeseries_field_type_e ftype = TIMESERIES_FIELD_TYPE_FLOAT;
        TEST_ASSERT_TRUE_MESSAGE(
            tsdb_lookup_series_type_in_metadata(db, sid, &ftype),
            "Series metadata missing on flash after post-delete retry (poisoned series_cache)");
        TEST_ASSERT_EQUAL(TIMESERIES_FIELD_TYPE_INT, ftype);

        timeseries_query_t q = {
            .measurement_name = s_ph28_meas,
            .start_ms = 0,
            .end_ms = 2000,
        };
        timeseries_query_result_t res = {0};
        TEST_ASSERT_TRUE(timeseries_query(&q, &res));
        TEST_ASSERT_EQUAL_UINT(1, res.num_points);
        TEST_ASSERT_EQUAL_UINT(1, res.num_columns);
        TEST_ASSERT_EQUAL_UINT64(1000, res.timestamps[0]);
        TEST_ASSERT_EQUAL_INT64(777, res.columns[0].values[0].data.int_val);
        timeseries_query_free_result(&res);
    } else {
        /* Insert completed before delete: cache must not be poisoned. */
        unsigned char cached_sid[16];
        char key[128];
        snprintf(key, sizeof(key), "%s:%s", s_ph28_meas, s_ph28_field);
        TEST_ASSERT_FALSE(tsdb_cache_lookup_series_id(db, key, cached_sid));
    }
}

TEST_CASE("ph28: delete_measurement cannot race series_cache insert and orphan data", "[ph28]") {
    run_ph28_race(PH28_DELETE_MEASUREMENT);
}

TEST_CASE("ph28: delete_measurement_and_field cannot race series_cache insert and orphan data", "[ph28]") {
    run_ph28_race(PH28_DELETE_FIELD);
}

/* ============================================================================
 * P-H29: points_iterator_init_impl() must reject ALP-flagged compressed records
 * when series_type is not FLOAT or INT (prevents type confusion on STRING/BOOL).
 * ============================================================================ */

static bool find_alp_record_on_flash(timeseries_db_t *db,
                                     uint32_t *out_data_offset,
                                     uint32_t *out_length,
                                     uint16_t *out_count,
                                     uint8_t *out_flags) {
    timeseries_page_iterator_t piter;
    if (!timeseries_page_iterator_init(db, &piter)) {
        return false;
    }
    timeseries_page_header_t phdr;
    uint32_t page_off = 0, page_size = 0;
    while (timeseries_page_iterator_next(&piter, &phdr, &page_off, &page_size)) {
        if (phdr.page_type != TIMESERIES_PAGE_TYPE_FIELD_DATA ||
            phdr.page_state != TIMESERIES_PAGE_STATE_ACTIVE) {
            continue;
        }
        timeseries_fielddata_iterator_t fiter;
        if (!timeseries_fielddata_iterator_init(db, page_off, page_size, &fiter)) {
            continue;
        }
        timeseries_field_data_header_t fhdr;
        while (timeseries_fielddata_iterator_next(&fiter, &fhdr)) {
            bool is_compressed = (fhdr.flags & TSDB_FIELDDATA_FLAG_COMPRESSED) == 0;
            bool is_alp = (fhdr.flags & TSDB_FIELDDATA_FLAG_ENCODING_ALP) == 0;
            if (is_compressed && is_alp) {
                *out_data_offset = page_off + fiter.current_record_offset + sizeof(fhdr);
                *out_length = fhdr.record_length;
                *out_count = fhdr.record_count;
                *out_flags = fhdr.flags;
                timeseries_fielddata_iterator_deinit(&fiter);
                return true;
            }
        }
        timeseries_fielddata_iterator_deinit(&fiter);
    }
    return false;
}

static void run_ph29_test(size_t num_points) {
    TEST_ASSERT_TRUE(timeseries_init());
    TEST_ASSERT_TRUE(timeseries_clear_all());

    uint64_t *timestamps = malloc(num_points * sizeof(uint64_t));
    timeseries_field_value_t *values = calloc(num_points, sizeof(timeseries_field_value_t));
    TEST_ASSERT_NOT_NULL(timestamps);
    TEST_ASSERT_NOT_NULL(values);

    for (size_t i = 0; i < num_points; i++) {
        timestamps[i] = 10000 + (uint64_t)i * 1000;
        values[i].type = TIMESERIES_FIELD_TYPE_INT;
        values[i].data.int_val = 0x41414141 + (int64_t)i;
    }

    const char *field = "x";
    timeseries_insert_data_t ins = {
        .measurement_name = "ph29_m",
        .field_names = &field,
        .num_fields = 1,
        .timestamps_ms = timestamps,
        .field_values = values,
        .num_points = num_points,
    };
    TEST_ASSERT_TRUE(timeseries_insert(&ins));
    free(timestamps);
    free(values);

    /* Force compaction to write an ALP-compressed field-data record. */
    TEST_ASSERT_TRUE(timeseries_compact_force_sync());

    timeseries_db_t *db = timeseries_get_db_handle();
    TEST_ASSERT_NOT_NULL(db);

    uint32_t data_off = 0, rec_len = 0;
    uint16_t rec_cnt = 0;
    uint8_t flags = 0;
    TEST_ASSERT_TRUE_MESSAGE(
        find_alp_record_on_flash(db, &data_off, &rec_len, &rec_cnt, &flags),
        "Expected an ALP-compressed record after force compaction");
    TEST_ASSERT_EQUAL_UINT16(num_points, rec_cnt);

    /* Sanity check: valid INT type succeeds with ALP flags. */
    timeseries_points_iterator_t ok_iter;
    TEST_ASSERT_TRUE(timeseries_points_iterator_init(
        db, data_off, rec_len, rec_cnt, TIMESERIES_FIELD_TYPE_INT, flags, &ok_iter));
    uint64_t ts = 0;
    timeseries_field_value_t val = {0};
    TEST_ASSERT_TRUE(timeseries_points_iterator_next_timestamp(&ok_iter, &ts));
    TEST_ASSERT_TRUE(timeseries_points_iterator_next_value(&ok_iter, &val));
    TEST_ASSERT_EQUAL_INT64(0x41414141, val.data.int_val);
    timeseries_points_iterator_deinit(&ok_iter);

    /* Corrupted / bit-flipped ALP flag with STRING series_type MUST be rejected. */
    timeseries_points_iterator_t str_iter;
    bool str_ok = timeseries_points_iterator_init(
        db, data_off, rec_len, rec_cnt, TIMESERIES_FIELD_TYPE_STRING, flags, &str_iter);
    if (str_ok) {
        timeseries_points_iterator_deinit(&str_iter);
    }
    TEST_ASSERT_FALSE_MESSAGE(
        str_ok, "ALP-flagged record with TIMESERIES_FIELD_TYPE_STRING must be rejected");

    /* Corrupted / bit-flipped ALP flag with BOOL series_type MUST be rejected. */
    timeseries_points_iterator_t bool_iter;
    bool bool_ok = timeseries_points_iterator_init(
        db, data_off, rec_len, rec_cnt, TIMESERIES_FIELD_TYPE_BOOL, flags, &bool_iter);
    if (bool_ok) {
        timeseries_points_iterator_deinit(&bool_iter);
    }
    TEST_ASSERT_FALSE_MESSAGE(
        bool_ok, "ALP-flagged record with TIMESERIES_FIELD_TYPE_BOOL must be rejected");
}

TEST_CASE("ph29: ALP-flagged record rejected for STRING and BOOL (eager <= 128)", "[ph29]") {
    run_ph29_test(16);
}

TEST_CASE("ph29: ALP-flagged record rejected for STRING and BOOL (streaming > 128)", "[ph29]") {
    run_ph29_test(140);
}

/* ============================================================================
 * P-H30: timeseries_clear_all() must abort without erasing flash when
 * tsdb_pagecache_clear() fails due to OOM on tsdb_snapshot_create(0).
 * ============================================================================ */

TEST_CASE("ph30: clear_all aborts and preserves flash data when pagecache_clear OOMs", "[ph30]") {
    TEST_ASSERT_TRUE(timeseries_init());
    TEST_ASSERT_TRUE(timeseries_clear_all());

    const char *field = "temp";
    uint64_t timestamps[3] = {1000, 2000, 3000};
    timeseries_field_value_t values[3] = {
        {.type = TIMESERIES_FIELD_TYPE_FLOAT, .data.float_val = 21.5},
        {.type = TIMESERIES_FIELD_TYPE_FLOAT, .data.float_val = 22.5},
        {.type = TIMESERIES_FIELD_TYPE_FLOAT, .data.float_val = 23.5},
    };
    timeseries_insert_data_t ins = {
        .measurement_name = "ph30_meas",
        .field_names = &field,
        .num_fields = 1,
        .timestamps_ms = timestamps,
        .field_values = values,
        .num_points = 3,
    };
    TEST_ASSERT_TRUE(timeseries_insert(&ins));

    /* Inject OOM on tsdb_snapshot_create(0) inside tsdb_pagecache_clear(). */
    tsdb_audit_fail_calloc(1, sizeof(tsdb_page_cache_snapshot_t));
    bool cleared = timeseries_clear_all();
    bool calloc_hit = tsdb_audit_calloc_failed();
    tsdb_audit_fail_calloc(0, 0);

    TEST_ASSERT_TRUE_MESSAGE(calloc_hit,
                             "Expected calloc failure to hit tsdb_snapshot_create(0)");
    TEST_ASSERT_FALSE_MESSAGE(cleared,
                              "timeseries_clear_all() must return false when pagecache_clear OOMs");

    /* Existing data on flash must be completely preserved and queryable! */
    timeseries_query_t q = {
        .measurement_name = "ph30_meas",
        .start_ms = 0,
        .end_ms = 5000,
    };
    timeseries_query_result_t res = {0};
    TEST_ASSERT_TRUE(timeseries_query(&q, &res));
    TEST_ASSERT_EQUAL_UINT(3, res.num_points);
    TEST_ASSERT_EQUAL_UINT(1, res.num_columns);
    TEST_ASSERT_DOUBLE_WITHIN(0.001, 21.5, res.columns[0].values[0].data.float_val);
    TEST_ASSERT_DOUBLE_WITHIN(0.001, 22.5, res.columns[0].values[1].data.float_val);
    TEST_ASSERT_DOUBLE_WITHIN(0.001, 23.5, res.columns[0].values[2].data.float_val);
    timeseries_query_free_result(&res);

    /* Verify locks and maintenance slot were properly released: subsequent
     * insert and clear_all must both succeed. */
    uint64_t ts4 = 4000;
    timeseries_field_value_t v4 = {.type = TIMESERIES_FIELD_TYPE_FLOAT, .data.float_val = 24.5};
    timeseries_insert_data_t ins4 = {
        .measurement_name = "ph30_meas",
        .field_names = &field,
        .num_fields = 1,
        .timestamps_ms = &ts4,
        .field_values = &v4,
        .num_points = 1,
    };
    TEST_ASSERT_TRUE(timeseries_insert(&ins4));
    TEST_ASSERT_TRUE(timeseries_clear_all());
}

#endif /* CONFIG_IDF_TARGET_LINUX */
