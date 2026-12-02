/**
 * @file timeseries_m43_l32_test.c
 * @brief TDD regression tests for M43, M44, M45, M46, and L31.
 */

#include "sdkconfig.h"
#include "unity.h"
#include "timeseries.h"
#include "timeseries_expiration.h"
#include "timeseries_internal.h"
#include "timeseries_metadata.h"
#include "timeseries_page_cache.h"
#include "timeseries_query.h"
#include "timeseries_query_parser.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"

#include <limits.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern timeseries_db_t *timeseries_get_db_handle(void);

#if CONFIG_IDF_TARGET_LINUX
extern void tsdb_audit_fail_malloc(size_t size);
extern void tsdb_audit_fail_realloc(size_t size);
extern void tsdb_audit_allocation_probe(size_t fail_nth, bool measure);
extern bool tsdb_audit_allocation_hit(void);
#endif

static void m43_l32_reset_db(void) {
  TEST_ASSERT_TRUE(timeseries_init());
  TEST_ASSERT_TRUE(timeseries_clear_all());
}

static bool insert_int_points(const char *meas, const char **tag_keys,
                              const char **tag_vals, size_t num_tags,
                              const char *field, const uint64_t *ts,
                              const int64_t *vals, size_t n) {
  timeseries_field_value_t *fvals = calloc(n, sizeof(*fvals));
  if (!fvals) return false;
  for (size_t i = 0; i < n; i++) {
    fvals[i].type = TIMESERIES_FIELD_TYPE_INT;
    fvals[i].data.int_val = vals[i];
  }
  const char *fields[1] = {field};
  timeseries_insert_data_t ins = {
      .measurement_name = meas,
      .tag_keys = tag_keys,
      .tag_values = tag_vals,
      .num_tags = num_tags,
      .field_names = fields,
      .field_values = fvals,
      .num_fields = 1,
      .timestamps_ms = (uint64_t *)ts,
      .num_points = n,
  };
  bool ok = timeseries_insert(&ins);
  free(fvals);
  return ok;
}

/* ============================================================================
 * M43: timeseries_query_get_timestamp_range() must hold flash_write_mutex
 * during scan (preventing torn L0 reads) and propagate OOM instead of
 * silently returning partial results.
 * ============================================================================ */

#if CONFIG_IDF_TARGET_LINUX

typedef struct {
  timeseries_db_t *db;
  SemaphoreHandle_t locked_sem;
  SemaphoreHandle_t done_sem;
  _Atomic bool writer_released;
} m43_lock_ctx_t;

static void m43_writer_holder_task(void *arg) {
  m43_lock_ctx_t *ctx = (m43_lock_ctx_t *)arg;
  TEST_ASSERT_TRUE(xSemaphoreTake(ctx->db->flash_write_mutex, pdMS_TO_TICKS(2000)) == pdTRUE);
  xSemaphoreGive(ctx->locked_sem);
  /* Hold the write mutex briefly to simulate an in-progress L0 append. */
  vTaskDelay(pdMS_TO_TICKS(80));
  atomic_store(&ctx->writer_released, true);
  xSemaphoreGive(ctx->db->flash_write_mutex);
  xSemaphoreGive(ctx->done_sem);
  vTaskDelete(NULL);
}

TEST_CASE("M43: get_timestamp_range acquires flash_write_mutex during scan",
          "[m43_l32][m43]") {
  m43_l32_reset_db();

  uint64_t ts[2] = {1000, 2000};
  int64_t vals[2] = {10, 20};
  TEST_ASSERT_TRUE(insert_int_points("m43_lock", NULL, NULL, 0, "v", ts, vals, 2));

  timeseries_db_t *db = timeseries_get_db_handle();
  TEST_ASSERT_NOT_NULL(db);
  TEST_ASSERT_NOT_NULL(db->flash_write_mutex);

  m43_lock_ctx_t ctx = {
      .db = db,
      .locked_sem = xSemaphoreCreateBinary(),
      .done_sem = xSemaphoreCreateBinary(),
      .writer_released = false,
  };
  TEST_ASSERT_NOT_NULL(ctx.locked_sem);
  TEST_ASSERT_NOT_NULL(ctx.done_sem);

  TEST_ASSERT_EQUAL(
      pdPASS, xTaskCreate(m43_writer_holder_task, "m43_wr", 4096, &ctx, 5, NULL));
  TEST_ASSERT_TRUE(xSemaphoreTake(ctx.locked_sem, pdMS_TO_TICKS(2000)) == pdTRUE);

  uint64_t lo = 0, hi = 0;
  uint32_t count = 0;
  bool ok = timeseries_get_timestamp_range("m43_lock", &lo, &hi, &count);
  bool released_before_return = atomic_load(&ctx.writer_released);

  TEST_ASSERT_TRUE(xSemaphoreTake(ctx.done_sem, pdMS_TO_TICKS(2000)) == pdTRUE);
  vSemaphoreDelete(ctx.locked_sem);
  vSemaphoreDelete(ctx.done_sem);

  TEST_ASSERT_TRUE(ok);
  TEST_ASSERT_EQUAL_UINT64(1000, lo);
  TEST_ASSERT_EQUAL_UINT64(2000, hi);
  TEST_ASSERT_EQUAL_UINT32(2, count);
  TEST_ASSERT_TRUE_MESSAGE(released_before_return,
                           "get_timestamp_range ran without acquiring flash_write_mutex");
}

TEST_CASE("M43: get_timestamp_range propagates OOM instead of partial results",
          "[m43_l32][m43]") {
  m43_l32_reset_db();

  /* Page 1: compact into a small L1 page (page_size = 4096). */
  uint64_t ts1[2] = {1000, 2000};
  int64_t vals1[2] = {1, 2};
  TEST_ASSERT_TRUE(insert_int_points("m43_oom", NULL, NULL, 0, "v", ts1, vals1, 2));
  TEST_ASSERT_TRUE(timeseries_compact_force_sync());

  /* Page 2: fresh L0 page (page_size = TIMESERIES_FIELD_DATA_PAGE_SIZE > 4096). */
  uint64_t ts2[2] = {5000, 6000};
  int64_t vals2[2] = {5, 6};
  TEST_ASSERT_TRUE(insert_int_points("m43_oom", NULL, NULL, 0, "v", ts2, vals2, 2));

  /* Fail the realloc for the larger L0 page buffer. */
  size_t l0_data_size = TIMESERIES_FIELD_DATA_PAGE_SIZE - sizeof(timeseries_page_header_t);
  uint64_t lo = 0, hi = 0;
  uint32_t count = 0;

  tsdb_audit_fail_realloc(l0_data_size);
  bool ok = timeseries_get_timestamp_range("m43_oom", &lo, &hi, &count);
  tsdb_audit_fail_realloc(0);

  TEST_ASSERT_FALSE_MESSAGE(ok, "OOM during page scan must fail instead of returning partial range");
}

#endif /* CONFIG_IDF_TARGET_LINUX */

/* ============================================================================
 * M44: timeseries_delete_measurement() must succeed and remove metadata even
 * when the measurement has 0 remaining series (e.g. after deleting its last
 * field via timeseries_delete_measurement_and_field()).
 * ============================================================================ */

TEST_CASE("M44: delete_measurement removes ghost measurement with 0 remaining series",
          "[m43_l32][m44]") {
  m43_l32_reset_db();

  uint64_t ts[2] = {1000, 2000};
  int64_t vals[2] = {42, 43};
  TEST_ASSERT_TRUE(insert_int_points("m44_ghost", NULL, NULL, 0, "only_field", ts, vals, 2));

  /* Deleting the only field leaves the measurement record with 0 series. */
  TEST_ASSERT_TRUE(timeseries_delete_measurement_and_field("m44_ghost", "only_field"));

  /* Deleting the now-empty measurement must succeed and erase its metadata. */
  TEST_ASSERT_TRUE_MESSAGE(timeseries_delete_measurement("m44_ghost"),
                           "delete_measurement failed on measurement with 0 remaining series");

  timeseries_db_t *db = timeseries_get_db_handle();
  uint32_t meas_id = 0;
  TEST_ASSERT_FALSE_MESSAGE(tsdb_find_measurement_id(db, "m44_ghost", &meas_id),
                            "ghost measurement metadata still present after delete_measurement");

  char **measurements = NULL;
  size_t num_measurements = 0;
  TEST_ASSERT_TRUE(timeseries_get_measurements(&measurements, &num_measurements));
  for (size_t i = 0; i < num_measurements; i++) {
    TEST_ASSERT_NOT_EQUAL(0, strcmp(measurements[i], "m44_ghost"));
    free(measurements[i]);
  }
  free(measurements);
}

/* ============================================================================
 * M45: Negative start_ms / end_ms must not wrap to ~UINT64_MAX.
 * ============================================================================ */

TEST_CASE("M45: negative start_ms and end_ms handled cleanly in raw and rollup queries",
          "[m43_l32][m45]") {
  m43_l32_reset_db();

  uint64_t ts[3] = {1000, 2000, 3000};
  int64_t vals[3] = {10, 20, 30};
  TEST_ASSERT_TRUE(insert_int_points("m45_neg", NULL, NULL, 0, "v", ts, vals, 3));

  /* 1. Raw query: negative start_ms, unbounded end_ms -> returns all 3 points. */
  {
    timeseries_query_t q = {
        .measurement_name = "m45_neg",
        .start_ms = -1000,
        .end_ms = 0,
    };
    timeseries_query_result_t res;
    TEST_ASSERT_TRUE(timeseries_query(&q, &res));
    TEST_ASSERT_EQUAL_size_t(3, res.num_points);
    TEST_ASSERT_EQUAL_UINT64(1000, res.timestamps[0]);
    TEST_ASSERT_EQUAL_UINT64(3000, res.timestamps[2]);
    timeseries_query_free_result(&res);
  }

  /* 2. Raw query: negative start_ms, positive end_ms -> returns points <= end_ms. */
  {
    timeseries_query_t q = {
        .measurement_name = "m45_neg",
        .start_ms = INT64_MIN,
        .end_ms = 2000,
    };
    timeseries_query_result_t res;
    TEST_ASSERT_TRUE(timeseries_query(&q, &res));
    TEST_ASSERT_EQUAL_size_t(2, res.num_points);
    TEST_ASSERT_EQUAL_UINT64(1000, res.timestamps[0]);
    TEST_ASSERT_EQUAL_UINT64(2000, res.timestamps[1]);
    timeseries_query_free_result(&res);
  }

  /* 3. Rollup/aggregation query: negative start_ms, unbounded end_ms -> returns all buckets. */
  {
    timeseries_query_t q = {
        .measurement_name = "m45_neg",
        .start_ms = -5000,
        .end_ms = 0,
        .rollup_interval = 1000,
        .aggregate_method = TSDB_AGGREGATION_AVG,
    };
    timeseries_query_result_t res;
    TEST_ASSERT_TRUE(timeseries_query(&q, &res));
    TEST_ASSERT_EQUAL_size_t(3, res.num_points);
    timeseries_query_free_result(&res);
  }

  /* 4. Negative end_ms clamped to 0 (unbounded, matching start_ms <= 0 and
   *    existing UINT64_MAX-in-int64_t callers) -> returns all 3 points cleanly. */
  {
    timeseries_query_t q = {
        .measurement_name = "m45_neg",
        .start_ms = 0,
        .end_ms = -100,
    };
    timeseries_query_result_t res;
    TEST_ASSERT_TRUE(timeseries_query(&q, &res));
    TEST_ASSERT_EQUAL_size_t(3, res.num_points);
    timeseries_query_free_result(&res);
  }

  /* 5. Both negative -> clamped to (0, 0) unbounded -> returns all 3 points cleanly. */
  {
    timeseries_query_t q = {
        .measurement_name = "m45_neg",
        .start_ms = -500,
        .end_ms = -100,
    };
    timeseries_query_result_t res;
    TEST_ASSERT_TRUE(timeseries_query(&q, &res));
    TEST_ASSERT_EQUAL_size_t(3, res.num_points);
    timeseries_query_free_result(&res);
  }
}

/* ============================================================================
 * M46: tsdb_reclaim_deleted_held() must report net reclaimed bytes (not full
 * page size) so tsdb_clear_space_held() does not abort prematurely.
 * ============================================================================ */

/* Helper: generate deterministic pseudo-random printable string so Gorilla
 * string compression cannot collapse it to a few bytes. */
static void fill_incompressible(char *buf, size_t len, uint32_t seed) {
  uint32_t x = seed ? seed : 0x12345678u;
  for (size_t i = 0; i + 1 < len; i++) {
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    buf[i] = (char)('!' + (x % 90u));
  }
  buf[len - 1] = '\0';
}

TEST_CASE("M46: reclaim_deleted_held counts net reclaimed bytes accurately",
          "[m43_l32][m46]") {
  m43_l32_reset_db();
  timeseries_db_t *db = timeseries_get_db_handle();
  TEST_ASSERT_NOT_NULL(db);

  /* Populate a single multi-sector L1 page with two series of incompressible strings:
   * - "keep": ~12 KiB (survives rewrite)
   * - "drop": ~8 KiB (deleted -> frees ~8 KiB net, NOT the full ~24 KiB page) */
  char payload[240];
  for (int i = 0; i < 60; i++) {
    fill_incompressible(payload, sizeof(payload), 1000u + (uint32_t)i);
    uint64_t ts = 10000 + (uint64_t)i * 10;
    timeseries_field_value_t fv = {
        .type = TIMESERIES_FIELD_TYPE_STRING,
        .data.string_val = {.str = payload, .length = sizeof(payload) - 1},
    };
    const char *f = "keep";
    timeseries_insert_data_t ins = {
        .measurement_name = "m46_net",
        .field_names = &f,
        .field_values = &fv,
        .num_fields = 1,
        .timestamps_ms = &ts,
        .num_points = 1,
    };
    TEST_ASSERT_TRUE(timeseries_insert(&ins));
  }
  for (int i = 0; i < 40; i++) {
    fill_incompressible(payload, sizeof(payload), 20000u + (uint32_t)i);
    uint64_t ts = 20000 + (uint64_t)i * 10;
    timeseries_field_value_t fv = {
        .type = TIMESERIES_FIELD_TYPE_STRING,
        .data.string_val = {.str = payload, .length = sizeof(payload) - 1},
    };
    const char *f = "drop";
    timeseries_insert_data_t ins = {
        .measurement_name = "m46_net",
        .field_names = &f,
        .field_values = &fv,
        .num_fields = 1,
        .timestamps_ms = &ts,
        .num_points = 1,
    };
    TEST_ASSERT_TRUE(timeseries_insert(&ins));
  }

  /* Compact into L1 so both fields live on one large multi-sector page. */
  TEST_ASSERT_TRUE(timeseries_compact_force_sync());

  /* Delete "drop" -> soft-deletes its records on that page without rewriting yet. */
  TEST_ASSERT_TRUE(timeseries_delete_measurement_and_field("m46_net", "drop"));

  uint32_t active_before = tsdb_pagecache_get_total_active_size(db);
  uint32_t reclaimed = 0;
  TEST_ASSERT_TRUE(tsdb_reclaim_deleted_held(db, true, &reclaimed));
  uint32_t active_after = tsdb_pagecache_get_total_active_size(db);

  TEST_ASSERT_GREATER_THAN_UINT32(0, reclaimed);
  TEST_ASSERT_GREATER_THAN_UINT32(active_after, active_before);
  uint32_t actual_net = active_before - active_after;
  /* Reclaimed must equal the actual net active bytes freed, not the full old page size. */
  TEST_ASSERT_EQUAL_UINT32_MESSAGE(actual_net, reclaimed,
                                   "reclaim_deleted_held over-counted full page size instead of net reclaimed bytes");
}

TEST_CASE("M46: clear_space_held does not stop early when partial-page reclaim frees less than needed",
          "[m43_l32][m46]") {
  m43_l32_reset_db();
  timeseries_db_t *db = timeseries_get_db_handle();
  TEST_ASSERT_NOT_NULL(db);

  /* Write ~40 KiB of incompressible string data so active size >> 1% of 2 MiB (~20 KiB)
   * and deleting "drop" frees ~8 KiB net while the page itself is ~40+ KiB. */
  char payload[240];
  for (int i = 0; i < 160; i++) {
    fill_incompressible(payload, sizeof(payload), 30000u + (uint32_t)i);
    uint64_t ts = 1000 + (uint64_t)i * 100;
    timeseries_field_value_t fv = {
        .type = TIMESERIES_FIELD_TYPE_STRING,
        .data.string_val = {.str = payload, .length = sizeof(payload) - 1},
    };
    const char *f = "keep";
    timeseries_insert_data_t ins = {
        .measurement_name = "m46_clear",
        .field_names = &f,
        .field_values = &fv,
        .num_fields = 1,
        .timestamps_ms = &ts,
        .num_points = 1,
    };
    TEST_ASSERT_TRUE(timeseries_insert(&ins));
  }
  for (int i = 0; i < 40; i++) {
    fill_incompressible(payload, sizeof(payload), 60000u + (uint32_t)i);
    uint64_t ts = 50000 + (uint64_t)i * 100;
    timeseries_field_value_t fv = {
        .type = TIMESERIES_FIELD_TYPE_STRING,
        .data.string_val = {.str = payload, .length = sizeof(payload) - 1},
    };
    const char *f = "drop";
    timeseries_insert_data_t ins = {
        .measurement_name = "m46_clear",
        .field_names = &f,
        .field_values = &fv,
        .num_fields = 1,
        .timestamps_ms = &ts,
        .num_points = 1,
    };
    TEST_ASSERT_TRUE(timeseries_insert(&ins));
  }

  TEST_ASSERT_TRUE(timeseries_compact_force_sync());
  TEST_ASSERT_TRUE(timeseries_delete_measurement_and_field("m46_clear", "drop"));

  uint32_t active_before = tsdb_pagecache_get_total_active_size(db);
  uint32_t usable_before = tsdb_usable_free(db);
  /* Require 20 KiB more usable free space: net reclaim of "drop" (~12 KiB) is
   * LESS than 20 KiB, while the full page size (~48+ KiB) is GREATER than 20 KiB,
   * so the buggy full-page accounting stops early without reaching clear_free! */
  uint32_t target_free = usable_before + 20480;
  TEST_ASSERT_GREATER_THAN_UINT32(28672, active_before);

  __typeof__(db->space) saved_space = db->space;
  db->space.drop_oldest = true;
  db->space.max_usage_percent = 0;
  db->space.clear_free = target_free;

  bool cleared = tsdb_clear_space_held(db);
  uint32_t usable_after = tsdb_usable_free(db);

  db->space = saved_space;

  TEST_ASSERT_TRUE(cleared);
  TEST_ASSERT_GREATER_OR_EQUAL_UINT32_MESSAGE(
      target_free, usable_after,
      "clear_space_held aborted prematurely without reaching clear_free target");
}

/* ============================================================================
 * L31: Silent OOM list drops in timeseries_query.c + tsdb_query_string_free(NULL)
 * ============================================================================ */

#if CONFIG_IDF_TARGET_LINUX

TEST_CASE("L31: query propagates OOM on fields_to_query append", "[m43_l32][l31]") {
  m43_l32_reset_db();

  uint64_t ts[1] = {1000};
  int64_t vals[1] = {7};
  TEST_ASSERT_TRUE(insert_int_points("l31_fields", NULL, NULL, 0, "f1", ts, vals, 1));

  const char *fields[1] = {"f1"};
  timeseries_query_t q = {
      .measurement_name = "l31_fields",
      .field_names = fields,
      .num_fields = 1,
  };
  timeseries_query_result_t res;

  /* tsdb_string_list_reserve_one allocates 8 * sizeof(char*) on first append. */
  tsdb_audit_fail_realloc(8 * sizeof(char *));
  bool ok = timeseries_query(&q, &res);
  tsdb_audit_fail_realloc(0);

  timeseries_query_free_result(&res);
  TEST_ASSERT_FALSE_MESSAGE(ok, "OOM adding field name must fail query instead of returning empty success");
}

TEST_CASE("L31: query propagates OOM on tag series copy and intersection", "[m43_l32][l31]") {
  m43_l32_reset_db();

  /* Create 18 distinct series matching k1=v1 and k2=v2 so other->count > 16
   * triggers heap allocation in intersect_series_id_lists(). */
  for (int i = 0; i < 18; i++) {
    char id_val[16];
    snprintf(id_val, sizeof(id_val), "s%d", i);
    const char *tk[3] = {"k1", "k2", "id"};
    const char *tv[3] = {"v1", "v2", id_val};
    uint64_t ts[1] = {1000 + (uint64_t)i};
    int64_t vals[1] = {i};
    TEST_ASSERT_TRUE(insert_int_points("l31_tags", tk, tv, 3, "v", ts, vals, 1));
  }

  /* 1. Fail tsdb_series_id_list_copy(&matched_series, &tag_series[0]) specifically:
   * tag_series[0] grows by powers of 2 (8->16->32), whereas copy reallocs exact count (18*16=288). */
  {
    const char *tk[1] = {"k1"};
    const char *tv[1] = {"v1"};
    const char *fields[1] = {"v"};
    timeseries_query_t q = {
        .measurement_name = "l31_tags",
        .tag_keys = tk,
        .tag_values = tv,
        .num_tags = 1,
        .field_names = fields,
        .num_fields = 1,
    };
    timeseries_query_result_t res;
    tsdb_audit_fail_realloc(18 * sizeof(timeseries_series_id_t));
    bool ok = timeseries_query(&q, &res);
    tsdb_audit_fail_realloc(0);
    timeseries_query_free_result(&res);
    TEST_ASSERT_FALSE_MESSAGE(ok, "OOM copying tag series list must fail query");
  }

  /* 2. Fail malloc(18 * 16) inside intersect_series_id_lists() for 2 tags. */
  {
    const char *tk[2] = {"k1", "k2"};
    const char *tv[2] = {"v1", "v2"};
    timeseries_query_t q = {
        .measurement_name = "l31_tags",
        .tag_keys = tk,
        .tag_values = tv,
        .num_tags = 2,
    };
    timeseries_query_result_t res;
    tsdb_audit_fail_malloc(18 * 16);
    bool ok = timeseries_query(&q, &res);
    tsdb_audit_fail_malloc(0);
    timeseries_query_free_result(&res);
    TEST_ASSERT_FALSE_MESSAGE(ok, "OOM in intersect_series_id_lists must fail query");
  }
  /* 3. Sweep every allocation in the 2-tag query: no OOM may silently return ok=true. */
  {
    const char *tk[2] = {"k1", "k2"};
    const char *tv[2] = {"v1", "v2"};
    const char *fields[1] = {"v"};
    timeseries_query_t q = {
        .measurement_name = "l31_tags",
        .tag_keys = tk,
        .tag_values = tv,
        .num_tags = 2,
        .field_names = fields,
        .num_fields = 1,
    };
    size_t hits = 0;
    for (size_t nth = 1; nth <= 40; nth++) {
      timeseries_query_result_t res;
      tsdb_audit_allocation_probe(nth, false);
      bool ok = timeseries_query(&q, &res);
      bool hit = tsdb_audit_allocation_hit();
      tsdb_audit_allocation_probe(0, false);
      if (!hit) {
        timeseries_query_free_result(&res);
        break;
      }
      hits++;
      /* An OOM must either fail the query (ok == false), or — if it only hit an
       * optional capacity pre-allocation — still return all 18 points intact.
       * It must NEVER silently return ok == true with dropped/truncated data. */
      if (ok) {
        TEST_ASSERT_EQUAL_size_t_MESSAGE(
            18, res.num_points,
            "OOM during tag-filtered query silently returned truncated/empty results");
      }
      timeseries_query_free_result(&res);
    }
    TEST_ASSERT_GREATER_THAN_size_t(5, hits);
  }
}

#endif /* CONFIG_IDF_TARGET_LINUX */

TEST_CASE("L31: tsdb_query_string_free(NULL) is a safe no-op", "[m43_l32_null][l31]") {
  tsdb_query_string_free(NULL);
}
