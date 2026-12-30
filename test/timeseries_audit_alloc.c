#include "sdkconfig.h"
#if CONFIG_IDF_TARGET_LINUX
#include <stddef.h>
#include <stdbool.h>
#include "esp_partition.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"
#include "timeseries_points_iterator.h"
#include "timeseries_page_cache.h"
#include "timeseries_page_stream_writer.h"

/* Optional allocation/read probes for compaction regressions. */
static _Thread_local size_t sixth_fail_nth, sixth_alloc_index, sixth_largest, sixth_bytes;
static _Thread_local bool sixth_hit, sixth_measure;
static _Thread_local size_t sixth_read_offset;
static _Thread_local bool sixth_read_armed;
static _Thread_local bool sixth_read_persistent;
static _Thread_local bool sixth_read_hit;
static _Thread_local size_t sixth_read_skip;
static _Thread_local void (*allocation_callback)(void);
void tsdb_audit_on_allocation(void (*callback)(void)) { allocation_callback = callback; }
void tsdb_audit_allocation_probe(size_t fail_nth, bool measure) {
    sixth_fail_nth = fail_nth; sixth_alloc_index = sixth_largest = sixth_bytes = 0;
    sixth_hit = false; sixth_measure = measure;
}
bool tsdb_audit_allocation_hit(void) { return sixth_hit; }
size_t tsdb_audit_largest_allocation(void) { return sixth_largest; }
size_t tsdb_audit_allocation_count(void) { return sixth_alloc_index; }
/* Sum of requested sizes, including failed requests; not live or peak heap. */
size_t tsdb_audit_allocation_bytes(void) { return sixth_bytes; }
/* Live heap of the calling task since the watch began, its highest value, and
 * a limit above which its allocations fail (0: none). Blocks allocated before
 * the watch and freed during it do not count below zero. */
#include <malloc.h>
static _Thread_local bool heap_watched;
static _Thread_local size_t heap_live, heap_peak, heap_limit, heap_refused;
void tsdb_audit_heap_watch(bool on, size_t limit) {
    heap_watched = on;
    heap_limit = limit;
    if (on) heap_live = heap_peak = heap_refused = 0;
}
size_t tsdb_audit_heap_peak(void) { return heap_peak; }
size_t tsdb_audit_heap_refused(void) { return heap_refused; }
static void *heap_added(void *p) {
    if (heap_watched && p) {
        heap_live += malloc_usable_size(p);
        if (heap_live > heap_peak) heap_peak = heap_live;
    }
    return p;
}
void tsdb_audit_heap_freed(void *p) {  // also called by the free wrap (timeseries_host_sim_guards.c)
    if (!heap_watched || !p) return;
    size_t size = malloc_usable_size(p);
    heap_live = heap_live > size ? heap_live - size : 0;
}
/* Every allocation of exactly this size fails (0: none). */
static _Thread_local size_t failing_size;
static _Thread_local size_t failing_size_hits;
void tsdb_audit_fail_allocations_of(size_t size) { failing_size = size; failing_size_hits = 0; }
size_t tsdb_audit_failed_allocations_of(void) { return failing_size_hits; }
static bool allocation_probe(size_t size) {
    if (failing_size && size == failing_size) {
        failing_size_hits++;
        return true;
    }
    if (heap_watched && heap_limit && heap_live + size > heap_limit) {
        heap_refused++;
        return true;
    }
    if (allocation_callback) {
        void (*callback)(void) = allocation_callback;
        allocation_callback = NULL;
        callback();
    }
    if (sixth_measure && size > sixth_largest) sixth_largest = size;
    if (sixth_measure) sixth_bytes = size > SIZE_MAX - sixth_bytes ? SIZE_MAX : sixth_bytes + size;
    if (sixth_measure || sixth_fail_nth) ++sixth_alloc_index;
    if (sixth_fail_nth && sixth_alloc_index == sixth_fail_nth) {
        sixth_hit = true; return true;
    }
    return false;
}
void tsdb_audit_fail_read_at(size_t offset, bool armed) {
    sixth_read_offset = offset; sixth_read_armed = armed; sixth_read_persistent = false;
    sixth_read_hit = false; sixth_read_skip = 0;
}
/* The read at the offset after `skip` others there. */
void tsdb_audit_fail_later_read_at(size_t offset, size_t skip) {
    tsdb_audit_fail_read_at(offset, true); sixth_read_skip = skip;
}
bool tsdb_audit_read_failed(void) { return sixth_read_hit; }
void tsdb_audit_fail_reads_at(size_t offset) {
    sixth_read_offset = offset; sixth_read_armed = sixth_read_persistent = true;
}

static _Thread_local bool fail_timestamp_finalize, timestamp_finalize_hit;
void tsdb_audit_fail_timestamp_finalize(bool fail) {
    fail_timestamp_finalize = fail; timestamp_finalize_hit = false;
}
bool tsdb_audit_timestamp_finalize_hit(void) { return timestamp_finalize_hit; }
bool __real_timeseries_page_stream_writer_finalize_timestamp(timeseries_page_stream_writer_t *);
bool __wrap_timeseries_page_stream_writer_finalize_timestamp(timeseries_page_stream_writer_t *writer) {
    bool result = __real_timeseries_page_stream_writer_finalize_timestamp(writer);
    if (fail_timestamp_finalize) {
        fail_timestamp_finalize = false; timestamp_finalize_hit = true; return false;
    }
    return result;
}

/* Fail one matching allocation in the calling test task only. */
static _Thread_local size_t fail_count, fail_size;
static _Thread_local bool did_fail;
void tsdb_audit_fail_calloc(size_t count, size_t size) {
    fail_count = count;
    fail_size = size;
    did_fail = false;
}
bool tsdb_audit_calloc_failed(void) { return did_fail; }
// Allocations run with all signals blocked (timeseries_host_sim_guards.c).
#include <signal.h>
void tsdb_host_sim_block_signals(sigset_t *old);
void *__real_calloc(size_t, size_t);
void *__wrap_calloc(size_t count, size_t size) {
    if (size && count <= SIZE_MAX / size && allocation_probe(count * size)) return NULL;
    if (fail_size && count == fail_count && size == fail_size) {
        fail_size = 0;
        did_fail = true;
        return NULL;
    }
    sigset_t old;
    tsdb_host_sim_block_signals(&old);
    void *p = heap_added(__real_calloc(count, size));
    pthread_sigmask(SIG_SETMASK, &old, NULL);
    return p;
}

static _Thread_local size_t fail_malloc_size, fail_realloc_size, fail_malloc_always_size;
void tsdb_audit_fail_malloc(size_t size) { fail_malloc_size = size; }
void tsdb_audit_fail_realloc(size_t size) { fail_realloc_size = size; }
/* Every malloc of exactly this size fails until reset with 0. */
void tsdb_audit_fail_malloc_always(size_t size) { fail_malloc_always_size = size; }
void *__real_malloc(size_t);
void *__wrap_malloc(size_t size) {
    if (allocation_probe(size)) return NULL;
    if (size && size == fail_malloc_size) { fail_malloc_size = 0; return NULL; }
    if (size && size == fail_malloc_always_size) return NULL;
    sigset_t old;
    tsdb_host_sim_block_signals(&old);
    void *p = heap_added(__real_malloc(size));
    pthread_sigmask(SIG_SETMASK, &old, NULL);
    return p;
}
void *__real_realloc(void *, size_t);
void *__wrap_realloc(void *ptr, size_t size) {
    if (allocation_probe(size)) return NULL;
    if (size && size == fail_realloc_size) { fail_realloc_size = 0; return NULL; }
    sigset_t old;
    tsdb_host_sim_block_signals(&old);
    tsdb_audit_heap_freed(ptr);
    void *p = __real_realloc(ptr, size);
    heap_added(p ? p : ptr);
    pthread_sigmask(SIG_SETMASK, &old, NULL);
    return p;
}

static _Thread_local size_t read_bytes, read_calls;
void tsdb_audit_reset_reads(void) { read_bytes = read_calls = 0; }
size_t tsdb_audit_read_bytes(void) { return read_bytes; }
size_t tsdb_audit_read_calls(void) { return read_calls; }
static _Thread_local TaskHandle_t decode_task;
static _Thread_local SemaphoreHandle_t decode_done;
static _Thread_local bool decode_progress;
void tsdb_audit_on_decode(TaskHandle_t task, SemaphoreHandle_t done) {
    decode_task = task; decode_done = done; decode_progress = false;
}
bool tsdb_audit_decode_progress(void) { return decode_progress; }
bool __real_timeseries_points_iterator_next_value(timeseries_points_iterator_t *, timeseries_field_value_t *);
bool __wrap_timeseries_points_iterator_next_value(timeseries_points_iterator_t *iter, timeseries_field_value_t *value) {
    if (decode_task) {
        TaskHandle_t task = decode_task;
        decode_task = NULL;
        xTaskNotifyGive(task);
        decode_progress = xSemaphoreTake(decode_done, pdMS_TO_TICKS(200)) == pdTRUE;
    }
    return __real_timeseries_points_iterator_next_value(iter, value);
}
extern timeseries_db_t *timeseries_get_db_handle(void);
static _Thread_local TaskHandle_t publish_task;
static _Thread_local SemaphoreHandle_t publish_done;
static _Thread_local bool publish_progress;
void tsdb_audit_on_publish(TaskHandle_t task, SemaphoreHandle_t done) {
    publish_task = task; publish_done = done; publish_progress = false;
}
bool tsdb_audit_publish_progress(void) { return publish_progress; }
void __real_tsdb_pagecache_batch_sort(tsdb_page_cache_snapshot_t *);
void __wrap_tsdb_pagecache_batch_sort(tsdb_page_cache_snapshot_t *batch) {
    timeseries_db_t *db;
    if (publish_task && (db = timeseries_get_db_handle()) && !db->active_batch) {
        TaskHandle_t task = publish_task;
        publish_task = NULL;
        xTaskNotifyGive(task);
        publish_progress = xSemaphoreTake(publish_done, pdMS_TO_TICKS(200)) == pdTRUE;
    }
    __real_tsdb_pagecache_batch_sort(batch);
}

static _Thread_local void (*cache_insert_callback)(void);
void tsdb_audit_on_cache_insert(void (*callback)(void)) { cache_insert_callback = callback; }
void __real_tsdb_cache_insert_series_id(timeseries_db_t *, const char *, const unsigned char[16]);
void __wrap_tsdb_cache_insert_series_id(timeseries_db_t *db, const char *key,
                                        const unsigned char series_id[16]) {
    if (cache_insert_callback) {
        void (*cb)(void) = cache_insert_callback;
        cache_insert_callback = NULL;
        cb();
    }
    __real_tsdb_cache_insert_series_id(db, key, series_id);
}

static _Thread_local TaskHandle_t recycle_task;
static _Thread_local size_t recycle_offset;
static _Thread_local bool (*post_read_callback)(size_t offset, const void *buffer, size_t size);
void tsdb_audit_on_post_read(bool (*callback)(size_t offset, const void *buffer, size_t size)) {
    post_read_callback = callback;
}
void tsdb_audit_recycle_on_read(TaskHandle_t task, size_t offset) {
    recycle_task = task;
    recycle_offset = offset;
}
// The nth read from now on fails, and after it the next one of four bytes: that of
// tsdb_flash_write_byte(). Returns how many failed since the last call.
static _Thread_local size_t two_reads_nth, two_reads_failed;
size_t tsdb_audit_fail_two_reads(size_t nth) {
    const size_t failed = two_reads_failed;
    two_reads_nth = nth;
    two_reads_failed = 0;
    return failed;
}
esp_err_t __real_esp_partition_read(const esp_partition_t *, size_t, void *, size_t);
bool tsdb_test_read_fault(size_t offset, size_t size);  // timeseries_recovery_test.c
esp_err_t __wrap_esp_partition_read(const esp_partition_t *part, size_t offset,
                                  void *buffer, size_t size) {
    if (two_reads_nth && --two_reads_nth == 0) {
        two_reads_failed = 1;
        return ESP_FAIL;
    }
    if (two_reads_failed == 1 && size == 4) {
        two_reads_failed = 2;
        return ESP_FAIL;
    }
    if (sixth_read_armed && offset == sixth_read_offset && sixth_read_skip) {
        sixth_read_skip--;
    } else if (sixth_read_armed && offset == sixth_read_offset) {
        sixth_read_armed = sixth_read_persistent; sixth_read_hit = true; return ESP_FAIL;
    }
    if (tsdb_test_read_fault(offset, size)) return ESP_FAIL;
    read_bytes += size;
    read_calls++;
    if (recycle_task && offset == recycle_offset && size == 8) {
        TaskHandle_t task = recycle_task;
        recycle_task = NULL;
        xTaskNotifyGive(task);
        // Allow the writer to attempt reuse after query record discovery.
        vTaskDelay(pdMS_TO_TICKS(20));
    }
    esp_err_t err = __real_esp_partition_read(part, offset, buffer, size);
    if (err == ESP_OK && post_read_callback) {
        bool (*cb)(size_t, const void *, size_t) = post_read_callback;
        if (cb(offset, buffer, size)) {
            post_read_callback = NULL;
        }
    }
    return err;
}
#endif
