/*
 * TSDB review 2026-09-23 (TSDB_REVIEW.md): deterministic phases R1-R13, R25.
 * Interleaving tests park one task at a hook (linker --wrap) and let the main
 * task run a conflicting public-API operation, then check a user-visible
 * oracle. Fault tests inject one flash-write or allocation failure.
 * run_tests.sh runs all of them before the churn; REVIEW=<id> runs one.
 * R10 (torn appends seen by unlocked readers) has no phase: see the note at
 * the end of this file.
 */
#include <inttypes.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "esp_partition.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "timeseries.h"
#include "timeseries_internal.h"
#include "timeseries_iterator.h"
#include "timeseries_metadata.h"
#include "timeseries_page_cache.h"
#include "timeseries_page_stream_writer.h"
#include "timeseries_compaction.h"
#include "timeseries_data.h"

extern timeseries_db_t* review_db(void);

/* ---- gates --------------------------------------------------------------- */
enum { G_STREAM_INIT, G_WRITE_LOCK, G_TYPE_LOOKUP, G_ENTITY_INIT, G_ENTITY_DEINIT, G_FD_INIT, G_QUERY_RECORD, G_COUNT };
typedef struct {
  atomic_bool armed;
  atomic_int skip;  // passes before it parks
  TaskHandle_t _Atomic target;
  SemaphoreHandle_t hit, go;
} gate_t;
static gate_t g[G_COUNT];

static void gates_init(void) {
  for (int i = 0; i < G_COUNT; i++) {
    g[i].hit = xSemaphoreCreateBinary();
    g[i].go = xSemaphoreCreateBinary();
  }
}
static void gate_pass(int id) {
  if (!atomic_load(&g[id].armed)) return;
  if (xTaskGetCurrentTaskHandle() != atomic_load(&g[id].target)) return;
  if (atomic_fetch_sub(&g[id].skip, 1) > 0) return;
  atomic_store(&g[id].armed, false);
  xSemaphoreGive(g[id].hit);
  xSemaphoreTake(g[id].go, portMAX_DELAY);
}
static void gate_arm_nth(int id, TaskHandle_t t, int nth) {
  atomic_store(&g[id].target, t);
  atomic_store(&g[id].skip, nth);
  atomic_store(&g[id].armed, true);
}
static void gate_arm(int id, TaskHandle_t t) { gate_arm_nth(id, t, 0); }
static bool gate_wait(int id, int ms) { return xSemaphoreTake(g[id].hit, pdMS_TO_TICKS(ms)) == pdTRUE; }
static void gate_release(int id) { xSemaphoreGive(g[id].go); }
// A phase that runs something against a parked task has nothing to test, and
// would wait for ever, if that task holds the write lock.
static bool write_lock_is_free(void) {
  SemaphoreHandle_t lock = review_db()->flash_write_mutex;
  if (xSemaphoreTake(lock, 0) != pdTRUE) return false;
  xSemaphoreGive(lock);
  return true;
}

bool __real_timeseries_page_stream_writer_init(timeseries_db_t* db, timeseries_page_stream_writer_t* w,
                                               uint8_t to_level, uint32_t prev);
bool __wrap_timeseries_page_stream_writer_init(timeseries_db_t* db, timeseries_page_stream_writer_t* w,
                                               uint8_t to_level, uint32_t prev) {
  gate_pass(G_STREAM_INIT);
  return __real_timeseries_page_stream_writer_init(db, w, to_level, prev);
}
// Before the lock: what was looked up without it can be out of date in a moment.
void __real_tsdb_write_lock(timeseries_db_t* db);
void __wrap_tsdb_write_lock(timeseries_db_t* db) {
  gate_pass(G_WRITE_LOCK);
  __real_tsdb_write_lock(db);
}
// The type is known, and nothing done with it yet.
tsdb_series_type_status_t __real_tsdb_lookup_series_type_status(timeseries_db_t* db, const unsigned char id[16],
                                                                timeseries_field_type_e* t);
tsdb_series_type_status_t __wrap_tsdb_lookup_series_type_status(timeseries_db_t* db, const unsigned char id[16],
                                                                timeseries_field_type_e* t) {
  const tsdb_series_type_status_t status = __real_tsdb_lookup_series_type_status(db, id, t);
  gate_pass(G_TYPE_LOOKUP);
  return status;
}
bool __real_timeseries_entity_iterator_init(timeseries_db_t* db, uint32_t off, uint32_t sz,
                                            timeseries_entity_iterator_t* it);
bool __wrap_timeseries_entity_iterator_init(timeseries_db_t* db, uint32_t off, uint32_t sz,
                                            timeseries_entity_iterator_t* it) {
  gate_pass(G_ENTITY_INIT);
  return __real_timeseries_entity_iterator_init(db, off, sz, it);
}
// A page of the metadata has been read, and nothing done with it yet.
void __real_timeseries_entity_iterator_deinit(timeseries_entity_iterator_t* it);
void __wrap_timeseries_entity_iterator_deinit(timeseries_entity_iterator_t* it) {
  __real_timeseries_entity_iterator_deinit(it);
  gate_pass(G_ENTITY_DEINIT);
}
// The timestamp range opens each data page with this. It holds the write lock
// for the whole scan.
bool __real_timeseries_fielddata_iterator_init_with_buffer(timeseries_db_t* db, uint32_t off, uint32_t sz, uint8_t* b,
                                                           uint32_t cap, timeseries_fielddata_iterator_t* it);
bool __wrap_timeseries_fielddata_iterator_init_with_buffer(timeseries_db_t* db, uint32_t off, uint32_t sz, uint8_t* b,
                                                           uint32_t cap, timeseries_fielddata_iterator_t* it) {
  gate_pass(G_FD_INIT);
  return __real_timeseries_fielddata_iterator_init_with_buffer(db, off, sz, b, cap, it);
}
// A query has seen that the page of its next record is still there, and is
// about to read from it without a lock.
static uint32_t s_parked_record;
bool __real_tsdb_pagecache_same_page(timeseries_db_t* db, uint32_t at, uint32_t clock);
bool __wrap_tsdb_pagecache_same_page(timeseries_db_t* db, uint32_t at, uint32_t clock) {
  const bool same = __real_tsdb_pagecache_same_page(db, at, clock);
  if (same && atomic_load(&g[G_QUERY_RECORD].armed) &&
      xTaskGetCurrentTaskHandle() == atomic_load(&g[G_QUERY_RECORD].target))
    s_parked_record = at;
  if (same) gate_pass(G_QUERY_RECORD);
  return same;
}

extern TaskHandle_t _Atomic review_fail_alloc_task;
// One-shot flash-write failure (tsdb_churn.c): the next esp_partition_write by
// review_fail_write_task with length review_fail_write_len (and, unless
// UINT32_MAX, at offset review_fail_write_offset) returns ESP_FAIL.
extern TaskHandle_t _Atomic review_fail_write_task;
extern _Atomic uint32_t review_fail_write_len, review_fail_write_offset;
static void fail_next_write(size_t len, uint32_t offset) {
  atomic_store(&review_fail_write_len, (uint32_t)len);
  atomic_store(&review_fail_write_offset, offset);
  atomic_store(&review_fail_write_task, xTaskGetCurrentTaskHandle());
}
static atomic_bool s_fail_after_finalize;
// For other phase files: arm (true) the one-shot "fail the next allocation
// after a successful stream-writer finalize"; returns whether it was still
// armed (false once it fired).
bool review_arm_fail_after_finalize(bool arm) {
  if (arm) {
    atomic_store(&s_fail_after_finalize, true);
    return true;
  }
  bool still = atomic_exchange(&s_fail_after_finalize, false);
  atomic_store(&review_fail_alloc_task, (TaskHandle_t)NULL);
  return still;
}
bool __real_timeseries_page_stream_writer_finalize(timeseries_page_stream_writer_t* w);
bool __wrap_timeseries_page_stream_writer_finalize(timeseries_page_stream_writer_t* w) {
  bool ok = __real_timeseries_page_stream_writer_finalize(w);
  // R6: the output page is complete on flash; fail the next allocation the
  // compaction makes (publication in finish_compaction_batch).
  if (ok && atomic_exchange(&s_fail_after_finalize, false))
    atomic_store(&review_fail_alloc_task, xTaskGetCurrentTaskHandle());
  return ok;
}

/* ---- helpers ------------------------------------------------------------- */
static uint64_t s_ts = 1800000000000ULL;

static bool put(const char* m, const char* f, timeseries_field_value_t v, size_t n) {
  const char* fn[1] = {f};
  timeseries_field_value_t* fv = calloc(n, sizeof(*fv));
  uint64_t* ts = calloc(n, sizeof(*ts));
  for (size_t i = 0; i < n; i++) {
    fv[i] = v;
    if (v.type == TIMESERIES_FIELD_TYPE_FLOAT) fv[i].data.float_val = v.data.float_val + (double)i;
    ts[i] = (s_ts += 1000);
  }
  timeseries_insert_data_t d = {.measurement_name = m, .field_names = fn, .field_values = fv, .num_fields = 1,
                                .timestamps_ms = ts, .num_points = n};
  bool ok = timeseries_insert(&d);
  free(fv);
  free(ts);
  return ok;
}
static timeseries_field_value_t F(double x) {
  return (timeseries_field_value_t){.type = TIMESERIES_FIELD_TYPE_FLOAT, .data.float_val = x};
}
static size_t count_points(const char* m, const char* f) {
  const char* fn[1] = {f};
  timeseries_query_t q = {.measurement_name = m, .field_names = fn, .num_fields = 1};
  timeseries_query_result_t r;
  memset(&r, 0, sizeof r);
  if (!timeseries_query(&q, &r)) return (size_t)-1;
  size_t n = r.num_points;
  timeseries_query_free_result(&r);
  return n;
}
// Points and the sum of their values; 0 if the query fails.
static uint32_t read_points(const char* m, const char* f, double* sum) {
  const char* fn[1] = {f};
  timeseries_query_t q = {.measurement_name = m, .field_names = fn, .num_fields = 1};
  timeseries_query_result_t r;
  memset(&r, 0, sizeof r);
  *sum = 0;
  uint32_t n = 0;
  if (timeseries_query(&q, &r)) {
    n = (uint32_t)r.num_points;
    for (size_t i = 0; i < r.num_points; i++) *sum += r.columns[0].values[i].data.float_val;
    timeseries_query_free_result(&r);
  }
  return n;
}
static void level_pages(uint32_t out[5]) {
  tsdb_usage_summary_t s;
  memset(&s, 0, sizeof s);
  timeseries_get_usage_summary(&s);
  for (int i = 0; i < 5; i++) out[i] = s.page_summaries[i].num_pages;
}

// Live records of a series that has no type in the metadata (any more). No
// query reads them, a merge leaves them out, and an insert into a new series of
// the same name brings them back.
static unsigned records_without_type(void) {
  timeseries_db_t* db = review_db();
  timeseries_page_cache_iterator_t it;
  unsigned n = 0;
  if (!timeseries_page_cache_iterator_init(db, &it)) return 0;
  timeseries_page_header_t h;
  uint32_t o, s;
  while (timeseries_page_cache_iterator_next(&it, &h, &o, &s)) {
    timeseries_fielddata_iterator_t records;
    timeseries_field_data_header_t r;
    if (h.page_type != TIMESERIES_PAGE_TYPE_FIELD_DATA || !timeseries_fielddata_iterator_init(db, o, s, &records))
      continue;
    while (timeseries_fielddata_iterator_next(&records, &r)) {
      timeseries_field_type_e type;
      if ((r.flags & TSDB_FIELDDATA_FLAG_DELETED) &&  // bit cleared = deleted
          __real_tsdb_lookup_series_type_status(db, r.series_id, &type) != TSDB_SERIES_TYPE_FOUND)
        n++;
    }
    timeseries_fielddata_iterator_deinit(&records);
  }
  timeseries_page_cache_iterator_deinit(&it);
  return n;
}
// Three more L0 pages with another series, as the normal (threshold 4) L0->L1
// compaction needs. The caller keeps the auto-trigger from compacting.
static void fill_l0_pages(void) {
  for (int k = 0; k < 64; k++) {
    uint32_t lv[5];
    level_pages(lv);
    if (lv[0] >= 4) break;
    put("other", "f", F(k), 300);
  }
}

/* ---- worker tasks -------------------------------------------------------- */
typedef struct {
  int kind;
  volatile bool result;
  SemaphoreHandle_t done, start;
  const char* m;
  const char* f;
  timeseries_field_value_t v;
  size_t n;  // points to insert; 0: one
  uint64_t lo, hi;
  uint32_t cnt;
  double sum;
} job_t;
enum { J_COMPACT, J_INSERT, J_RANGE, J_QUERY, J_LIST, J_DELETE, J_CLEAR };
static void worker(void* arg) {
  job_t* j = arg;
  xSemaphoreTake(j->start, portMAX_DELAY);
  switch (j->kind) {
    case J_COMPACT: j->result = timeseries_compact_sync(); break;
    case J_INSERT: j->result = put(j->m, j->f, j->v, j->n ? j->n : 1); break;
    case J_DELETE: j->result = timeseries_delete_measurement(j->m); break;
    case J_CLEAR: j->result = timeseries_clear_all(); break;
    case J_RANGE: j->result = timeseries_get_timestamp_range(j->m, &j->lo, &j->hi, &j->cnt); break;
    case J_QUERY:
      j->cnt = read_points(j->m, j->f, &j->sum);
      j->result = j->cnt > 0;
      break;
    case J_LIST: {
      char** ms = NULL;
      size_t n = 0;
      j->result = timeseries_get_measurements(&ms, &n);
      j->cnt = (uint32_t)n;
      for (size_t i = 0; i < n; i++) free(ms[i]);
      free(ms);
      break;
    }
  }
  xSemaphoreGive(j->done);
  vTaskDelete(NULL);
}
static TaskHandle_t spawn(job_t* j) {
  j->done = xSemaphoreCreateBinary();
  j->start = xSemaphoreCreateBinary();
  TaskHandle_t h = NULL;
  xTaskCreate(worker, "rv_worker", 32768, j, 1, &h);
  return h;
}

// Parks the job at the gate for the nth time it gets there. False if it ends
// before that.
static bool park(job_t* j, int gate, int nth) {
  TaskHandle_t h = spawn(j);
  gate_arm_nth(gate, h, nth);
  xSemaphoreGive(j->start);
  while (!gate_wait(gate, 10))
    if (uxSemaphoreGetCount(j->done)) {
      atomic_store(&g[gate].armed, false);
      return false;
    }
  return true;
}

/* ---- R1: delete during an in-flight level compaction resurrects data ----- */
static int t_delete_during_compaction(void) {
  int bad = 0;
  timeseries_db_t* db = review_db();
  timeseries_clear_all();
  // One level only: a merge of the next one would clear away what this one did.
  atomic_store(&db->compaction_in_progress, true);
  if (!put("dr", "v", F(1.0), 200)) { printf("R1: FAIL setup insert\n"); return 1; }
  fill_l0_pages();
  atomic_store(&db->compaction_in_progress, false);
  printf("R1: before: points=%zu\n", count_points("dr", "v"));
  job_t j = {.kind = J_COMPACT};
  if (!park(&j, G_STREAM_INIT, 0)) { printf("R1: FAIL compaction did not reach the merge writer\n"); return 1; }
  if (!write_lock_is_free()) {
    printf("R1: FAIL the merge holds the write lock: nothing to race\n");
    gate_release(G_STREAM_INIT);
    return 1;
  }
  // Compaction has read every live record header of the L0 pages and is about
  // to write them into an L1 page. Delete the measurement now.
  // Delete from another task (a fixed library may make it wait for the
  // compaction); give it time to run, then let the compaction continue.
  job_t d = {.kind = J_DELETE, .m = "dr"};
  spawn(&d);
  xSemaphoreGive(d.start);
  bool del_done_first = xSemaphoreTake(d.done, pdMS_TO_TICKS(500)) == pdTRUE;
  gate_release(G_STREAM_INIT);
  xSemaphoreTake(j.done, portMAX_DELAY);
  if (!del_done_first) xSemaphoreTake(d.done, portMAX_DELAY);
  printf("R1: delete_measurement during compaction -> %d (completed while compaction parked: %d)\n", d.result,
         del_done_first);
  uint32_t lv[5];
  level_pages(lv);
  const unsigned orphans = records_without_type();
  printf("R1: compaction -> %d; pages L0=%" PRIu32 " L1=%" PRIu32 " L2=%" PRIu32 "; records without a type=%u\n",
         j.result, lv[0], lv[1], lv[2], orphans);
  if (!j.result || !d.result || !lv[1] || orphans) {
    printf("R1: FAIL the merge wrote records of the deleted series, or one of the two failed\n");
    bad++;
  }
  // (a) Re-creating the same series (same name/field -> same series id) must
  // not bring the deleted points back.
  put("dr", "v", F(1000.0), 1);
  size_t n = count_points("dr", "v");
  printf("R1: after delete + 1 new point: points=%zu (want 1)\n", n);
  if (n != 1) {
    printf("R1: FAIL %zu deleted points resurrected\n", n - 1);
    bad++;
  }
  // (b) A later compaction must still work.
  bool c2 = timeseries_compact_force_sync();
  n = count_points("dr", "v");
  printf("R1: next force compaction -> %d; points=%zu (want 1)\n", c2, n);
  if (!c2 || n != 1) {
    printf("R1: FAIL compaction fails after a delete that raced a compaction\n");
    bad++;
  }
  return bad;
}

/* ---- R2: insert racing delete_measurement ------------------------------- */
// An insert looks up the measurement, the series and its type without a lock
// in between. A delete, and one that is followed by another insert, comes in
// at each of these places in turn: before every lock the insert takes, after
// every look at a type and after every look at a page of metadata. The insert
// then counts as if it had come after the delete. No live record may be left
// without a type, and none of another type than its series.
typedef struct {
  const char* what;
  const char* field;  // "v" is known, another one is not
  size_t points;
  bool evicted;  // the type is not in the cache
  bool again;    // the delete is followed by an insert of booleans
} insert_race_t;

// Points of a field, 0 if there is no such field. *others: not of this type.
static size_t points_of_type(const char* m, const char* f, timeseries_field_type_e type, size_t* others) {
  const char* fn[1] = {f};
  timeseries_query_t q = {.measurement_name = m, .field_names = fn, .num_fields = 1};
  timeseries_query_result_t r;
  memset(&r, 0, sizeof r);
  *others = 0;
  if (!timeseries_query(&q, &r)) return 0;
  const size_t n = r.num_points;
  for (size_t i = 0; i < n; i++) *others += r.columns[0].values[i].type != type;
  timeseries_query_free_result(&r);
  return n;
}
static int race_insert(const insert_race_t* c, int gate, const char* where) {
  int bad = 0;
  unsigned raced = 0, locked = 0;
  for (int nth = 0;; nth++) {
    timeseries_clear_all();
    bool ok = put("id", "v", F(1.0), 5);
    if (c->evicted) tsdb_clear_type_cache(review_db());
    job_t j = {.kind = J_INSERT, .m = "id", .f = c->field, .v = F(100.0), .n = c->points};
    if (!park(&j, gate, nth)) break;
    if (!write_lock_is_free()) {  // no delete gets in here
      locked++;
      gate_release(gate);
      xSemaphoreTake(j.done, portMAX_DELAY);
      continue;
    }
    raced++;
    ok = timeseries_delete_measurement("id") && ok;
    const timeseries_field_value_t yes = {.type = TIMESERIES_FIELD_TYPE_BOOL, .data.bool_val = true};
    if (c->again) ok = put("id", c->field, yes, 3) && ok;
    gate_release(gate);
    xSemaphoreTake(j.done, portMAX_DELAY);
    const unsigned orphans = records_without_type();
    ok = timeseries_compact_force_sync() && ok;
    size_t others, old = 0, none;
    const size_t n = points_of_type("id", c->field, c->again ? TIMESERIES_FIELD_TYPE_BOOL : TIMESERIES_FIELD_TYPE_FLOAT,
                                    &others);
    if (strcmp(c->field, "v")) old = points_of_type("id", "v", TIMESERIES_FIELD_TYPE_FLOAT, &none);
    if (!ok || j.result == c->again || n != (c->again ? 3 : c->points) || others || old || orphans) {
      printf("R2: FAIL %s, delete %s no. %d: insert -> %d, %zu points (%zu of another type), %zu deleted ones back, "
             "%u records without a type, rest %s\n", c->what, where, nth, j.result, n, others, old, orphans,
             ok ? "ok" : "failed");
      bad++;
    }
  }
  printf("R2: %s, delete %s: %u places (and %u under the lock)\n", c->what, where, raced, locked);
  // Metadata is only read if a type is not in the cache, or a series is new.
  if (!raced && (gate != G_ENTITY_DEINIT || c->evicted)) {
    printf("R2: FAIL %s, delete %s: no such place, nothing tested\n", c->what, where);
    bad++;
  }
  return bad;
}
static int t_insert_racing_delete(void) {
  static const insert_race_t cases[] = {{"known series", "v", 1, false, false},
                                        {"known series, stored again as bool", "v", 1, false, true},
                                        {"type not cached", "v", 1, true, false},
                                        {"type not cached, stored again as bool", "v", 1, true, true},
                                        {"new field", "w", 1, false, false},
                                        {"new field, stored first as bool", "w", 1, false, true},
                                        {"many points", "v", 1500, false, false},
                                        {"many points, stored again as bool", "v", 1500, false, true}};
  int bad = 0;
  for (size_t i = 0; i < sizeof cases / sizeof cases[0]; i++) {
    bad += race_insert(&cases[i], G_WRITE_LOCK, "before lock");
    bad += race_insert(&cases[i], G_TYPE_LOOKUP, "after look at a type");
    bad += race_insert(&cases[i], G_ENTITY_DEINIT, "after page of metadata");
  }
  return bad;
}

/* ---- free space, taken by hand ------------------------------------------ */
// Reserving a region erases it.
static size_t fill_blank(uint32_t* held, size_t cap) {
  size_t n = 0;
  uint32_t o, sz;
  while (n < cap && tsdb_reserve_blank_region(review_db(), 4096, NULL, &o, &sz)) held[n++] = o;
  return n;
}
static uint32_t s_held[1024];
// Whatever is free is erased, and free again after.
static size_t erase_free_space(void) {
  timeseries_db_t* db = review_db();
  typeof(db->space) space = db->space;
  memset(&db->space, 0, sizeof(db->space));
  const size_t n = fill_blank(s_held, 1024);
  for (size_t i = 0; i < n; i++) tsdb_release_reserved_region(db, s_held[i], NULL);
  db->space = space;
  return n;
}

/* ---- R3: unlocked type check reads a retired+reused metadata page -------- */
static uint32_t first_meta_page(void) {
  timeseries_page_cache_iterator_t it;
  uint32_t found = UINT32_MAX;
  if (!timeseries_page_cache_iterator_init(review_db(), &it)) return found;
  timeseries_page_header_t h;
  uint32_t o, s;
  while (timeseries_page_cache_iterator_next(&it, &h, &o, &s))
    if (h.page_type == TIMESERIES_PAGE_TYPE_METADATA && found == UINT32_MAX) found = o;
  timeseries_page_cache_iterator_deinit(&it);
  return found;
}
static int page_type_at(uint32_t off) {
  timeseries_page_cache_iterator_t it;
  int t = -1;
  if (!timeseries_page_cache_iterator_init(review_db(), &it)) return t;
  timeseries_page_header_t h;
  uint32_t o, s;
  while (timeseries_page_cache_iterator_next(&it, &h, &o, &s))
    if (o == off) t = h.page_type;
  timeseries_page_cache_iterator_deinit(&it);
  return t;
}
static bool page_at(uint32_t off, timeseries_page_header_t* out) {
  timeseries_page_cache_iterator_t it;
  bool f = false;
  if (!timeseries_page_cache_iterator_init(review_db(), &it)) return f;
  timeseries_page_header_t h;
  uint32_t o, s;
  while (timeseries_page_cache_iterator_next(&it, &h, &o, &s))
    if (o == off) f = true, *out = h;
  timeseries_page_cache_iterator_deinit(&it);
  return f;
}
static unsigned s_churn_i;
static void churn_metadata_until_moved(uint32_t gen0) {
  timeseries_db_t* db = review_db();
  for (unsigned k = 0; k < 4000 && db->metadata_page_gen == gen0; k++) {
    char node[16];
    snprintf(node, sizeof node, "r%u", s_churn_i++);
    const char* tk[2] = {"node", "grp"};
    const char* tv[2] = {node, (k & 1) ? "x" : "y"};
    const char* fn[1] = {"a"};
    timeseries_field_value_t fv[1] = {F(k)};
    uint64_t ts = (s_ts += 1000);
    timeseries_insert_data_t d = {.measurement_name = "churn", .tag_keys = tk, .tag_values = tv, .num_tags = 2,
                                  .field_names = fn, .field_values = fv, .num_fields = 1, .timestamps_ms = &ts,
                                  .num_points = 1};
    timeseries_insert(&d);
  }
}
static int t_type_check_reads_reused_page(void) {
  int bad = 0;
  timeseries_db_t* db = review_db();
  timeseries_clear_all();
  if (!put("tb", "v", F(1.5), 3)) { printf("R3: FAIL setup\n"); return 1; }
  uint32_t meta = first_meta_page();
  // Evict the series' type from the 128-slot type cache (routine on the
  // device: sync_heartbeat alone writes 40 series), keeping the series-id
  // cache entry, so the next insert takes the unlocked metadata type scan.
  tsdb_clear_type_cache(db);
  timeseries_field_value_t wrong = {.type = TIMESERIES_FIELD_TYPE_BOOL, .data.bool_val = true};
  job_t j = {.kind = J_INSERT, .m = "tb", .f = "v", .v = wrong};
  TaskHandle_t h = spawn(&j);
  gate_arm(G_ENTITY_INIT, h);
  xSemaphoreGive(j.start);
  if (!gate_wait(G_ENTITY_INIT, 20000)) { printf("R3: FAIL insert did not scan metadata\n"); return 1; }
  if (!write_lock_is_free()) {
    printf("R3: FAIL the insert reads the metadata with the write lock: nothing to race\n");
    gate_release(G_ENTITY_INIT);
    return 1;
  }
  // The inserting task holds the metadata page list {meta,...} and no lock.
  const uint32_t gen0 = db->metadata_page_gen;
  churn_metadata_until_moved(gen0);
  printf("R3: metadata page @0x%05" PRIx32 " gen %" PRIu32 "->%" PRIu32 ", type now at that offset=%d\n", meta, gen0,
         db->metadata_page_gen, page_type_at(meta));
  const size_t erased = erase_free_space();
  printf("R3: %zu free regions erased\n", erased);
  if (page_type_at(meta) == TIMESERIES_PAGE_TYPE_METADATA) {
    printf("R3: FAIL the metadata page did not go: nothing tested\n");
    bad++;
  }
  gate_release(G_ENTITY_INIT);
  xSemaphoreTake(j.done, portMAX_DELAY);
  printf("R3: BOOL insert into FLOAT series 'tb.v' -> %d (want 0: type is immutable)\n", j.result);
  if (j.result) {
    printf("R3: FAIL type validation bypassed by a scan of a reused metadata region\n");
    bad++;
  }
  size_t n = count_points("tb", "v");
  bool c = timeseries_compact_force_sync();
  printf("R3: query points=%zu (3 float + %d bool), force compaction -> %d\n", n, j.result ? 1 : 0, c);
  return bad;
}

/* ---- R4: a page goes, and its place is wanted, while a query reads it ---- */
static bool page_with(uint32_t record, uint32_t* off, timeseries_page_header_t* out) {
  timeseries_page_cache_iterator_t it;
  bool f = false;
  if (!timeseries_page_cache_iterator_init(review_db(), &it)) return f;
  timeseries_page_header_t h;
  uint32_t o, s;
  while (timeseries_page_cache_iterator_next(&it, &h, &o, &s))
    if (record >= o && record - o < s) f = true, *off = o, *out = h;
  timeseries_page_cache_iterator_deinit(&it);
  return f;
}
static int t_query_reads_page_that_goes(void) {
  int bad = 0;
  timeseries_db_t* db = review_db();
  timeseries_clear_all();
  // Keep the auto-trigger from compacting while the scene is set up.
  atomic_store(&db->compaction_in_progress, true);
  put("tr", "v", F(1.0), 50);
  fill_l0_pages();
  double sum0;
  const uint32_t n0 = read_points("tr", "v", &sum0);
  job_t j = {.kind = J_QUERY, .m = "tr", .f = "v"};
  if (!park(&j, G_QUERY_RECORD, 0)) { printf("R4: FAIL the query did not read a record\n"); return 1; }
  if (!write_lock_is_free()) {
    printf("R4: FAIL the query reads with the write lock: nothing to race\n");
    gate_release(G_QUERY_RECORD);
    return 1;
  }
  uint32_t offset = 0;
  timeseries_page_header_t before = {0}, now;
  bool ok = page_with(s_parked_record, &offset, &before);
  // The page is compacted away. Then all space that is free gets erased.
  atomic_store(&db->compaction_in_progress, false);
  ok = timeseries_compact_sync() && ok;
  const bool gone = !page_at(offset, &now) || now.sequence_num != before.sequence_num;
  const size_t erased = erase_free_space();
  gate_release(G_QUERY_RECORD);
  xSemaphoreTake(j.done, portMAX_DELAY);
  printf("R4: query parked on a record @0x%05" PRIx32 " of page @0x%05" PRIx32 "; page gone=%d, %zu free regions "
         "erased; points %" PRIu32 " -> %" PRIu32 ", sum %.0f -> %.0f\n", s_parked_record, offset, gone, erased, n0,
         j.cnt, sum0, j.sum);
  if (!ok || !gone) {
    printf("R4: FAIL the page did not go: nothing tested\n");
    bad++;
  }
  if (j.cnt != n0 || j.sum != sum0) {
    printf("R4: FAIL the place of a page was used again under a query that reads it\n");
    bad++;
  }
  return bad;
}

/* ---- R5: metadata offset cache survives deinit/init ---------------------- */
static int t_reinit_stale_metadata_cache(void) {
  int bad = 0;
  timeseries_db_t* db = review_db();
  timeseries_clear_all();
  put("m1", "v", F(1.0), 1);
  char** ms = NULL;
  size_t n = 0;
  timeseries_get_measurements(&ms, &n);  // populates the metadata page cache
  for (size_t i = 0; i < n; i++) free(ms[i]);
  free(ms);
  uint32_t meta = first_meta_page();
  const esp_partition_t* part = db->partition;
  uint8_t* page = malloc(TIMESERIES_METADATA_PAGE_SIZE);
  esp_partition_read(part, meta, page, TIMESERIES_METADATA_PAGE_SIZE);
  timeseries_deinit();
  // A different on-flash image, e.g. restored from a backup: same metadata,
  // but at another offset.
  uint32_t other = meta + 0x10000;
  esp_partition_erase_range(part, 0, part->size);
  esp_partition_write(part, other, page, TIMESERIES_METADATA_PAGE_SIZE);
  free(page);
  if (!timeseries_init()) { printf("R5: FAIL re-init\n"); return 1; }
  ms = NULL;
  n = 0;
  timeseries_get_measurements(&ms, &n);
  printf("R5: metadata moved 0x%05" PRIx32 "->0x%05" PRIx32 ", measurements after re-init=%zu (want 1)\n", meta,
         other, n);
  for (size_t i = 0; i < n; i++) free(ms[i]);
  free(ms);
  if (n != 1) {
    printf("R5: FAIL a metadata page list from before timeseries_deinit/init was used\n");
    bad++;
  }
  return bad;
}

/* ---- R6: compaction that fails after writing its output duplicates data -- */
static int t_compaction_oom_after_output(void) {
  int bad = 0;
  timeseries_clear_all();
  put("oom", "v", F(1.0), 100);
  size_t n0 = count_points("oom", "v");
  atomic_store(&s_fail_after_finalize, true);
  bool c = timeseries_compact_force_sync();
  const bool injected = !atomic_load(&s_fail_after_finalize) && !atomic_load(&review_fail_alloc_task);
  atomic_store(&s_fail_after_finalize, false);
  atomic_store(&review_fail_alloc_task, (TaskHandle_t)NULL);
  size_t n1 = count_points("oom", "v");
  uint32_t lv[5];
  level_pages(lv);
  tsdb_usage_summary_t us;
  timeseries_get_usage_summary(&us);
  printf("R6: after failed compaction: L0=%" PRIu32 " L1=%" PRIu32 " used=%" PRIu32 " B\n", lv[0], lv[1], us.used_space_bytes);
  // Reboot: rebuild the page cache from flash.
  timeseries_deinit();
  if (!timeseries_init()) { printf("R6: FAIL re-init\n"); return 1; }
  size_t n2 = count_points("oom", "v");
  level_pages(lv);
  printf("R6: after restart: L0=%" PRIu32 " L1=%" PRIu32 "\n", lv[0], lv[1]);
  if (lv[1] != 0) {
    printf("R6: FAIL the failed compaction's output page is ACTIVE after restart (source still ACTIVE too)\n");
    bad++;
  }
  printf("R6: points before=%zu, compaction(with one OOM)->%d, after=%zu, after restart=%zu\n", n0, c, n1, n2);
  if (!injected || c) {
    printf("R6: FAIL no allocation failed after the output was written: nothing tested\n");
    bad++;
  }
  if (n2 != n0) {
    printf("R6: FAIL a failed compaction left its output page ACTIVE on flash (%zu duplicate points after restart)\n",
           n2 - n0);
    bad++;
  }
  return bad;
}


/* ---- R7: metadata lookups see at most 4 metadata pages ------------------- */
static unsigned active_metadata_pages(void) {
  tsdb_usage_summary_t us;
  memset(&us, 0, sizeof us);
  timeseries_get_usage_summary(&us);
  return us.metadata_summary.num_pages;
}
static int t_metadata_page_cap(void) {
  int bad = 0;
  timeseries_clear_all();
  unsigned n = 0, failed = 0;
  char name[96];
  // ~150 bytes of live metadata per measurement: 6 pages need ~330.
  for (; n < 700 && active_metadata_pages() < 6; n++) {
    snprintf(name, sizeof name, "metadata_capacity_%04u_padding_padding_padding_padding", n);
    if (!put(name, "v", F(n), 1) && failed++ < 3) printf("R7: insert %u failed (metadata pages=%u)\n", n, active_metadata_pages());
  }
  char** ms = NULL;
  size_t listed = 0;
  timeseries_get_measurements(&ms, &listed);
  for (size_t i = 0; i < listed; i++) free(ms[i]);
  free(ms);
  unsigned missing = 0;
  for (unsigned i = 0; i < n; i += 7) {
    snprintf(name, sizeof name, "metadata_capacity_%04u_padding_padding_padding_padding", i);
    if (count_points(name, "v") != 1) missing++;
  }
  printf("R7: measurements=%u metadata pages=%u failed inserts=%u listed=%zu sampled-missing=%u\n", n,
         active_metadata_pages(), failed, listed, missing);
  if (failed || listed != n || missing) {
    printf("R7: FAIL metadata beyond the 4 lowest-offset metadata pages is invisible or unwritable\n");
    bad++;
  }
  return bad;
}

/* ---- R8: a region that cannot be written ------------------------------- */
// The header of a new L0 page cannot be written: the points go to another one.
// The region would be chosen again and again, so it stays reserved until the
// next start, but not more than 32 KiB (8 sectors) in all.
static unsigned placeholder_pages(void) {
  timeseries_page_cache_iterator_t it;
  unsigned n = 0;
  if (!timeseries_page_cache_iterator_init(review_db(), &it)) return 0;
  timeseries_page_header_t h;
  uint32_t o, s;
  while (timeseries_page_cache_iterator_next(&it, &h, &o, &s))
    if (h.page_type == 0xFF) n++;
  timeseries_page_cache_iterator_deinit(&it);
  return n;
}
static int t_l0_header_write_fails(void) {
  enum { FAILURES = 12, MOST = 8 * 4096 / TIMESERIES_FIELD_DATA_PAGE_SIZE };
  int bad = 0;
  timeseries_clear_all();
  put("lk", "v", F(1.0), 1);  // metadata, caches and the first L0 page exist
  unsigned injected = 0, stored = 0, first = 0, most = 0;
  for (int k = 0; k < FAILURES; k++) {
    // The next 20-byte write by this task is the new L0 page header.
    fail_next_write(sizeof(timeseries_page_header_t), UINT32_MAX);
    stored += put("lk", "v", F(2.0), 1500);  // needs new L0 pages
    injected += !atomic_load(&review_fail_write_task);
    atomic_store(&review_fail_write_task, (TaskHandle_t)NULL);
    const unsigned held = placeholder_pages();
    if (!k) first = held;
    if (held > most) most = held;
  }
  const size_t n = count_points("lk", "v");
  timeseries_deinit();
  if (!timeseries_init()) { printf("R8: FAIL re-init\n"); return 1; }
  const unsigned after = placeholder_pages();
  const size_t n_after = count_points("lk", "v");
  printf("R8: %u failed L0 header writes, %u of %d inserts stored, %zu points; regions set aside %u, then at most %u "
         "(limit %d), after restart %u, points %zu\n",
         injected, stored, FAILURES, n, first, most, MOST, after, n_after);
  if (injected != FAILURES || stored != FAILURES || n != 1 + 1500 * FAILURES || n_after != n) {
    printf("R8: FAIL points were lost when the header of a page could not be written\n");
    bad++;
  }
  if (first > 1 || most > MOST || after) {
    printf("R8: FAIL more than the failed region, more than the limit, or for longer than until a restart\n");
    bad++;
  }
  return bad;
}

/* ---- R9: failed obsolete-mark in metadata compaction leaves 2 copies ----- */
static unsigned live_measurement_entries(const char* name) {
  timeseries_page_cache_iterator_t it;
  unsigned n = 0;
  if (!timeseries_page_cache_iterator_init(review_db(), &it)) return 0;
  timeseries_page_header_t h;
  uint32_t o, s;
  while (timeseries_page_cache_iterator_next(&it, &h, &o, &s)) {
    if (h.page_type != TIMESERIES_PAGE_TYPE_METADATA) continue;
    timeseries_entity_iterator_t e;
    if (!__real_timeseries_entity_iterator_init(review_db(), o, TIMESERIES_METADATA_PAGE_SIZE, &e)) continue;
    timeseries_entry_header_t eh;
    while (timeseries_entity_iterator_next(&e, &eh)) {
      if (eh.key_type != TIMESERIES_KEYTYPE_MEASUREMENT || eh.delete_marker != TIMESERIES_DELETE_MARKER_VALID ||
          eh.key_len != strlen(name) || eh.value_len != 4)
        continue;
      char k[64];
      uint32_t id;
      if (timeseries_entity_iterator_read_data(&e, &eh, k, &id) && !memcmp(k, name, eh.key_len)) n++;
    }
    timeseries_entity_iterator_deinit(&e);
  }
  timeseries_page_cache_iterator_deinit(&it);
  return n;
}
static int t_metadata_fallback_duplicate(void) {
  int bad = 0;
  timeseries_db_t* db = review_db();
  timeseries_clear_all();
  put("fb", "v", F(1.0), 1);
  uint32_t meta = first_meta_page();
  // The header write that marks the old page OBSOLETE fails once.
  fail_next_write(sizeof(timeseries_page_header_t), meta);
  const uint32_t gen0 = db->metadata_page_gen;
  churn_metadata_until_moved(gen0);
  bool injected = atomic_load(&review_fail_write_task) == NULL;
  atomic_store(&review_fail_write_task, (TaskHandle_t)NULL);
  unsigned live = live_measurement_entries("fb");
  timeseries_deinit();
  if (!timeseries_init()) { printf("R9: FAIL re-init\n"); return 1; }
  unsigned after = live_measurement_entries("fb");
  printf("R9: failure injected=%d; live copies of measurement 'fb': %u, after restart %u (want 1)\n", injected, live,
         after);
  if (!injected) {
    printf("R9: FAIL no metadata compaction reached the obsolete-mark write\n");
    bad++;
  } else if (live != 1 || after != 1) {
    printf("R9: FAIL a metadata compaction whose obsolete-mark failed left two ACTIVE copies of every entry\n");
    bad++;
  }
  return bad;
}

/* ---- R11: near-full partition, free space only in pinned retired regions - */
static int t_near_full_with_reader(void) {
  int bad = 0;
  timeseries_db_t* db = review_db();
  timeseries_clear_all();
  // The scene takes every free region by hand: no free-space reserves, and
  // no dropping of old data (this phase is about space a reader pins).
  typeof(db->space) space = db->space;
  memset(&db->space, 0, sizeof(db->space));
  atomic_store(&db->compaction_in_progress, true);  // no auto-compaction while the scene is set
  for (int k = 0; k < 64; k++) {
    uint32_t lv0[5];
    level_pages(lv0);
    if (lv0[0] >= 4) break;
    put("nf", "v", F(k), 300);
  }
  uint32_t l0[8];
  size_t nl0 = 0;
  {
    timeseries_page_cache_iterator_t it;
    timeseries_page_header_t h;
    uint32_t o, s2;
    timeseries_page_cache_iterator_init(db, &it);
    while (timeseries_page_cache_iterator_next(&it, &h, &o, &s2))
      if (h.page_type == TIMESERIES_PAGE_TYPE_FIELD_DATA && h.field_data_level == 0 && nl0 < 8) l0[nl0++] = o;
    timeseries_page_cache_iterator_deinit(&it);
  }
  // Take every blank region, then give back 64 KiB for the compaction output.
  uint32_t* const held = s_held;
  size_t nheld = fill_blank(held, 1024);
  for (size_t i = 0, run = 0; i < nheld && run < 16; i++) {
    tsdb_release_reserved_region(db, held[i], NULL);
    held[i] = UINT32_MAX;
    run++;
  }
  // A query is about to read from one of the L0 pages.
  double sum0;
  const uint32_t n0 = read_points("nf", "v", &sum0);
  job_t j = {.kind = J_QUERY, .m = "nf", .f = "v"};
  const bool parked = park(&j, G_QUERY_RECORD, 0);
  if (!parked || !write_lock_is_free()) {
    printf("R11: FAIL the query did not read a record, or does so with the write lock: nothing to race\n");
    if (parked) gate_release(G_QUERY_RECORD);
    db->space = space;
    atomic_store(&db->compaction_in_progress, false);
    return 1;
  }
  atomic_store(&db->compaction_in_progress, false);
  bool c = timeseries_compact_level0_pages(db);  // retires the L0 pages
  // Take all blank space again, except the retired L0 pages: the only space
  // left for an insert is what the reader may still be reading.
  size_t n2 = fill_blank(held + nheld, 1024 - nheld);
  for (size_t i = nheld; i < nheld + n2; i++)
    for (size_t k = 0; k < nl0; k++)
      if (held[i] >= l0[k] && held[i] < l0[k] + TIMESERIES_FIELD_DATA_PAGE_SIZE) {
        tsdb_release_reserved_region(db, held[i], NULL);
        held[i] = UINT32_MAX;
        break;
      }
  nheld += n2;
  // An insert that needs a new L0 page must get one once the reader is done.
  job_t ins = {.kind = J_INSERT, .m = "nf2", .f = "v", .v = F(7.0)};
  spawn(&ins);
  xSemaphoreGive(ins.start);
  const bool waited = xSemaphoreTake(ins.done, pdMS_TO_TICKS(300)) != pdTRUE;
  gate_release(G_QUERY_RECORD);
  xSemaphoreTake(j.done, portMAX_DELAY);
  if (waited) xSemaphoreTake(ins.done, portMAX_DELAY);
  printf("R11: L0 pages=%zu compaction -> %d; insert needing a page while a query held the only free space: waited=%d "
         "-> %d (want 1); the query read %" PRIu32 " of %" PRIu32 " points\n", nl0, c, waited, ins.result, j.cnt, n0);
  if (!c || !waited) {
    printf("R11: FAIL the insert did not have to wait: nothing tested, or the space of the query was taken\n");
    bad++;
  }
  if (!ins.result) {
    printf("R11: FAIL insert failed although retired space became reusable when the query had read\n");
    bad++;
  }
  if (j.cnt != n0 || j.sum != sum0) {
    printf("R11: FAIL the query read from a page that was used again\n");
    bad++;
  }
  for (size_t i = 0; i < nheld; i++)
    if (held[i] != UINT32_MAX) tsdb_release_reserved_region(db, held[i], NULL);
  db->space = space;
  return bad;
}

/* ---- R13: clear_all erases pages a reader is still reading ------------- */
// A query reads without a lock, a timestamp range holds the write lock.
static int clear_all_under(int kind, int gate, const char* reader) {
  int bad = 0;
  timeseries_clear_all();
  put("cr", "v", F(1.0), 50);
  double sum0;
  const uint32_t n0 = read_points("cr", "v", &sum0);
  job_t j = {.kind = kind, .m = "cr", .f = "v"};
  if (!park(&j, gate, 0)) { printf("R13: FAIL the %s did not read a page\n", reader); return 1; }
  if (kind == J_QUERY && !write_lock_is_free()) {
    printf("R13: FAIL the query reads with the write lock: nothing to race\n");
    bad++;
  }
  job_t c = {.kind = J_CLEAR};
  spawn(&c);
  xSemaphoreGive(c.start);
  bool cleared_under_reader = xSemaphoreTake(c.done, pdMS_TO_TICKS(300)) == pdTRUE;
  gate_release(gate);
  xSemaphoreTake(j.done, portMAX_DELAY);
  if (!cleared_under_reader) xSemaphoreTake(c.done, portMAX_DELAY);
  printf("R13: clear_all finished while a %s was active=%d; reader count=%" PRIu32 " (want %" PRIu32
         "); clear_all -> %d\n", reader, cleared_under_reader, j.cnt, n0, c.result);
  if (j.cnt != n0 || (kind == J_QUERY && j.sum != sum0) || !c.result) {
    printf("R13: FAIL clear_all erased pages an active %s was reading\n", reader);
    bad++;
  }
  return bad;
}
static int t_clear_all_under_reader(void) {
  return clear_all_under(J_QUERY, G_QUERY_RECORD, "query") + clear_all_under(J_RANGE, G_FD_INIT, "timestamp range");
}

/* ---- R12: a record whose series has no metadata blocks compaction -------- */
static int t_orphan_record_blocks_compaction(void) {
  int bad = 0;
  timeseries_db_t* db = review_db();
  timeseries_clear_all();
  put("real", "v", F(1.0), 5);
  // A record of a series whose metadata was deleted (left on flash by the R2
  // race before it was fixed, or by a delete during a pre-fix compaction).
  unsigned char orphan[16];
  memset(orphan, 0xA5, sizeof orphan);
  uint64_t ts = (s_ts += 1000);
  timeseries_field_value_t v = F(3.0);
  bool w = tsdb_append_multiple_points(db, orphan, &ts, &v, 1);
  bool c1 = timeseries_compact_force_sync();
  bool c2 = timeseries_compact_force_sync();
  size_t n = count_points("real", "v");
  printf("R12: orphan written=%d; force compaction -> %d, again -> %d; real points=%zu (want 5)\n", w, c1, c2, n);
  if (!c1 || !c2 || n != 5) {
    printf("R12: FAIL a record of a deleted series makes every compaction of its level fail\n");
    bad++;
  }
  return bad;
}

/* ---- R25: a page that goes while a merge runs stays gone ---------------- */
// The merge publishes its pages at the end. Meanwhile inserts have compacted a
// page of metadata: if the merge brings the old one back, it is listed again
// while its place is free for others.
static int t_page_goes_beside_merge(void) {
  int bad = 0;
  timeseries_db_t* db = review_db();
  timeseries_clear_all();
  atomic_store(&db->compaction_in_progress, true);  // no auto-compaction while the scene is set
  put("mg", "v", F(1.0), 200);
  fill_l0_pages();
  atomic_store(&db->compaction_in_progress, false);
  const uint32_t meta = first_meta_page(), gen0 = db->metadata_page_gen;
  job_t j = {.kind = J_COMPACT};
  if (!park(&j, G_STREAM_INIT, 0)) { printf("R25: FAIL compaction did not reach the merge writer\n"); return 1; }
  if (!write_lock_is_free()) {
    printf("R25: FAIL the merge holds the write lock: nothing to race\n");
    gate_release(G_STREAM_INIT);
    return 1;
  }
  churn_metadata_until_moved(gen0);
  const bool moved = db->metadata_page_gen != gen0 && page_type_at(meta) == -1;
  gate_release(G_STREAM_INIT);
  xSemaphoreTake(j.done, portMAX_DELAY);
  unsigned pages = 0, wrong = 0;
  timeseries_page_cache_iterator_t it;
  if (timeseries_page_cache_iterator_init(db, &it)) {
    timeseries_page_header_t listed, h;
    uint32_t o, s;
    while (timeseries_page_cache_iterator_next(&it, &listed, &o, &s)) {
      pages++;
      wrong += esp_partition_read(db->partition, o, &h, sizeof h) != ESP_OK || h.magic_number != TIMESERIES_MAGIC_NUM ||
               h.page_state != TIMESERIES_PAGE_STATE_ACTIVE || h.sequence_num != listed.sequence_num;
    }
    timeseries_page_cache_iterator_deinit(&it);
  }
  const size_t n = count_points("mg", "v");
  printf("R25: metadata page @0x%05" PRIx32 " gone during the merge=%d; merge -> %d; %u pages listed, %u of them not "
         "active on the flash; points=%zu (want 200)\n", meta, moved, j.result, pages, wrong, n);
  if (!moved || !j.result) {
    printf("R25: FAIL no page went, or the merge failed: nothing tested\n");
    bad++;
  }
  if (!pages || wrong || n != 200) {
    printf("R25: FAIL the merge listed a page again that had gone\n");
    bad++;
  }
  return bad;
}

/* R10, not a phase. Unlocked readers can observe an append in progress (the
 * device flash driver programs <=256-byte pages and releases its lock between
 * them). Record headers end with series_id, so a torn record header never
 * matches a series and is skipped; a record whose header is complete but whose
 * data is not yet written is only read by the locked query path. A torn
 * metadata entry is always the newest entry, so no reader can depend on it
 * yet. No reader returns a wrong answer from it, so there is no oracle. */

int review_main(const char* which) {
  gates_init();
  struct {
    const char* name;
    int (*fn)(void);
  } t[] = {{"R1", t_delete_during_compaction},
           {"R2", t_insert_racing_delete},
           {"R3", t_type_check_reads_reused_page},
           {"R4", t_query_reads_page_that_goes},
           {"R5", t_reinit_stale_metadata_cache},
           {"R6", t_compaction_oom_after_output},
           {"R7", t_metadata_page_cap},
           {"R8", t_l0_header_write_fails},
           {"R9", t_metadata_fallback_duplicate},
           {"R11", t_near_full_with_reader},
           {"R12", t_orphan_record_blocks_compaction},
           {"R13", t_clear_all_under_reader},
           {"R25", t_page_goes_beside_merge}};
  int bad = 0;
  for (size_t i = 0; i < sizeof t / sizeof t[0]; i++) {
    if (strcmp(which, "all") && strcmp(which, t[i].name)) continue;
    int b = t[i].fn();
    printf("%s %s\n", b ? "FAIL" : "PASS", t[i].name);
    fflush(stdout);
    bad += b;
  }
  extern int retention_main(const char* which);
  bad += retention_main(which);
  return bad;
}
