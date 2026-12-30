#include "timeseries_data.h"
#include "timeseries_epoch.h"
#include "timeseries_expiration.h"
#include "timeseries_revision.h"
#include "timeseries_flash_utils.h"
#include "esp_log.h"
#include "esp_partition.h"
#include "mbedtls/md.h"
#include "esp_timer.h"
#include "timeseries_compaction.h" // for timeseries_compact_level0_pages()
#include "timeseries_internal.h"
#include "timeseries_iterator.h"
#include "timeseries_page_cache.h"
#include "timeseries_page_cache_snapshot.h"
#include "timeseries_record_order.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"

#include <inttypes.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>

static const char *TAG = "TimeseriesData";

// ---------------------------------------------------------------------------
// Centralized blank-region allocation (serialized by region_alloc_mutex)
// ---------------------------------------------------------------------------
// Longest wait of one allocation for retired space still read by another
// operation.
#define TSDB_RETIRED_WAIT_MS 5000
// Longest time one insert waits for space, for all of its fields together. Its
// task may have a motor to stop, and the task watchdog is not fed meanwhile.
#define TSDB_INSERT_WAIT_MS 5000
// If a compaction reads the page that has to go, it breaks off after this time.
#define TSDB_COMPACTION_GIVES_WAY_MS 1000

void tsdb_insert_begin(timeseries_db_t *db, int slot) {
    if (slot >= 0) db->epoch_slots[slot].wait_until_us = esp_timer_get_time() + TSDB_INSERT_WAIT_MS * 1000LL;
}

// Until when the insert that this task is in may wait; 0 if it is in none.
static int64_t insert_wait_until(timeseries_db_t *db) {
    TaskHandle_t me = xTaskGetCurrentTaskHandle();
    for (int i = 0; i < TSDB_EPOCH_SLOTS; i++)
        if (atomic_load(&db->epoch_slots[i].owner) == me && db->epoch_slots[i].wait_until_us)
            return db->epoch_slots[i].wait_until_us;
    return 0;
}

// Wear leveling (TSDB_WEAR_ROTATE_PAGES, timeseries_data.h).
static uint32_t wear_origin(const timeseries_db_t *db) {
    uint32_t sectors = db->partition->size / 4096;
    return sectors ? ((atomic_load(&db->sequence_num) / TSDB_WEAR_ROTATE_PAGES) % sectors) * 4096 : 0;
}

// Free space and reserves (timeseries_data.h).
void tsdb_space_config_default(timeseries_db_t *db) {
    db->space.insert_reserve = CONFIG_TIMESERIES_INSERT_RESERVE_KB * 1024u;
    db->space.maintenance_reserve = CONFIG_TIMESERIES_MAINTENANCE_RESERVE_KB * 1024u;
#ifdef CONFIG_TIMESERIES_WHEN_FULL_DROP_OLDEST
    db->space.drop_oldest = true;
    db->space.clear_free = CONFIG_TIMESERIES_CLEAR_FREE_KB * 1024u;
    db->space.max_usage_percent = CONFIG_TIMESERIES_MAX_USAGE_PERCENT;
#else
    db->space.drop_oldest = false;
    db->space.clear_free = 0;
    db->space.max_usage_percent = 0;
#endif
    // A small partition keeps most of its space for data.
    uint32_t size = db->partition ? db->partition->size : 0;
    if (db->space.insert_reserve > size / 8) db->space.insert_reserve = size / 8;
    if (db->space.maintenance_reserve > size / 16) db->space.maintenance_reserve = size / 16;
    // With less, the higher levels merge few pages at a time: their records stay
    // short, and headers take the space of data.
    const uint32_t least = size / 16 < 256 * 1024u ? size / 16 : 256 * 1024u;
    if (db->space.clear_free && db->space.clear_free < least) db->space.clear_free = least;
    if (db->space.clear_free > size / 4) db->space.clear_free = size / 4;
}

static uint32_t usable_len(uint32_t len) { return len >= TSDB_USABLE_RUN_MIN ? len : 0; }

// Usable free space after taking [start, start + size) out of the free run
// [run, run_end), given `usable` before.
static uint32_t usable_after(uint32_t usable, uint32_t run, uint32_t run_end, uint32_t start, uint32_t size) {
    return usable - usable_len(run_end - run) + usable_len(start - run) + usable_len(run_end - start - size);
}

// Calls visit(ctx, run, run_end) for each free run of `occupied`, in offset
// order. The iterator may return one free run in pieces (it splits at
// OBSOLETE cache entries); adjacent pieces are joined.
typedef bool (*free_run_visit_t)(void *ctx, uint32_t run, uint32_t run_end);
static bool visit_free_runs(timeseries_db_t *db, tsdb_page_cache_snapshot_t *occupied, free_run_visit_t visit,
                            void *ctx) {
    timeseries_blank_iterator_t it;
    if (!timeseries_blank_iterator_init_with_snapshot(db, &it, 4096, occupied)) return false;
    bool have = false, more = true;
    uint32_t run = 0, run_end = 0, piece = 0, piece_size = 0;
    while (more) {
        more = timeseries_blank_iterator_next(&it, &piece, &piece_size);
        if (more && have && piece == run_end) {
            run_end += piece_size;
            continue;
        }
        if (have && !visit(ctx, run, run_end)) break;
        have = true;
        run = piece;
        run_end = piece + piece_size;
    }
    timeseries_blank_iterator_deinit(&it);
    return true;
}

static bool add_usable(void *ctx, uint32_t run, uint32_t run_end) {
    *(uint32_t *)ctx += usable_len(run_end - run);
    return true;
}

static uint32_t usable_free_in(timeseries_db_t *db, tsdb_page_cache_snapshot_t *occupied) {
    uint32_t usable = 0;
    if (occupied) visit_free_runs(db, occupied, add_usable, &usable);
    return usable;
}

uint32_t tsdb_usable_free(timeseries_db_t *db) {
    if (!db || !db->partition || !db->snapshot_mutex) return 0;
    tsdb_page_cache_snapshot_t *occupied = tsdb_occupied_snapshot(db);
    uint32_t usable = usable_free_in(db, occupied);
    tsdb_snapshot_release(occupied);
    atomic_store(&db->usable_free, usable);
    return usable;
}

uint32_t tsdb_usable_free_after_readers(timeseries_db_t *db) {
    if (!db || !db->partition || !db->snapshot_mutex) return 0;
    tsdb_page_cache_snapshot_t *live = tsdb_snapshot_acquire_current(db);
    uint32_t usable = usable_free_in(db, live);
    tsdb_snapshot_release(live);
    return usable;
}

// The usable free space an allocation must leave: a task that frees space
// (expiration) may use all of it.
static uint32_t reserve_for(timeseries_db_t *db, bool l0) {
    const TaskHandle_t me = xTaskGetCurrentTaskHandle();
    if (atomic_load(&db->maintenance_exempt) == me || atomic_load(&db->clearing_exempt) == me) return 0;
    return l0 ? db->space.insert_reserve : db->space.maintenance_reserve;
}

typedef struct {
    uint32_t size, origin, keep, usable;
    bool have_first, found;
    uint32_t first, first_run, first_run_end, offset, run, run_end;
} region_search_t;

// The region within [run, run_end) that leaves at least `keep` usable free
// space, starting at or after `start` if it can: placing it at the end of the
// run keeps the rest of the run in one piece.
static bool place_in_run(const region_search_t *s, uint32_t run, uint32_t run_end, uint32_t start,
                         uint32_t *out) {
    if (start < run || start >= run_end || run_end - start < s->size) return false;
    if (!s->keep || usable_after(s->usable, run, run_end, start, s->size) >= s->keep) {
        *out = start;
        return true;
    }
    uint32_t end = run_end - s->size;
    if (usable_after(s->usable, run, run_end, end, s->size) < s->keep) return false;
    *out = end;
    return true;
}

static bool search_run(void *ctx, uint32_t run, uint32_t run_end) {
    region_search_t *s = ctx;
    uint32_t at = 0;
    if (run_end - run < s->size) return true;
    if (!s->have_first && place_in_run(s, run, run_end, run, &at)) {
        s->have_first = true;
        s->first = at;
        s->first_run = run;
        s->first_run_end = run_end;
    }
    if (!place_in_run(s, run, run_end, run < s->origin ? s->origin : run, &at)) return true;
    s->offset = at;
    s->run = run;
    s->run_end = run_end;
    s->found = true;
    return false;
}

// The first region of `size` bytes in the free runs of `occupied` that starts
// at or after `origin`, else (wrapping) the first one from offset 0, among
// those that leave at least `keep` bytes of usable free space.
// *out_run_start is the start of the free run holding it; *out_usable the
// usable free space it leaves.
static bool find_free_region(timeseries_db_t *db, tsdb_page_cache_snapshot_t *occupied, uint32_t size,
                             uint32_t origin, uint32_t keep, uint32_t *out_offset, uint32_t *out_run_start,
                             uint32_t *out_usable) {
    region_search_t s = {.size = size, .origin = origin, .keep = keep, .usable = usable_free_in(db, occupied)};
    if (!visit_free_runs(db, occupied, search_run, &s)) return false;
    if (!s.found && s.have_first) {
        s.offset = s.first;
        s.run = s.first_run;
        s.run_end = s.first_run_end;
        s.found = true;
    }
    if (!s.found) {
        *out_usable = s.usable;
        return false;
    }
    *out_offset = s.offset;
    *out_run_start = s.run;
    *out_usable = usable_after(s.usable, s.run, s.run_end, s.offset, size);
    return true;
}

// A region that starts inside a free run can lie inside the extent of an old
// OBSOLETE or FREE header earlier in the run. Startup skips such a page by its
// page_size and would never see the new page (nor protect its space). Clear
// the magic of every header the startup scan would honour across `start`: only
// bits are cleared, and the scan then steps sector by sector through that old
// page's records, as it already does through the unreused rest of any page.
// A region starting at its run start needs nothing: the erase removes any
// header at that offset, and none earlier reaches past an occupied region.
static bool unshadow_region(timeseries_db_t *db, uint32_t run_start, uint32_t start) {
    for (uint32_t at = run_start; at < start;) {
        uint32_t next = 0;
        tsdb_page_scan_step_t step = tsdb_page_scan_step(db->partition, at, NULL, &next);
        if (step == TSDB_PAGE_SCAN_READ_ERROR) return false;
        if (step == TSDB_PAGE_SCAN_PAGE && next > start) {
            static const uint32_t no_magic = 0;
            if (esp_partition_write(db->partition, at, &no_magic, sizeof(no_magic)) != ESP_OK) return false;
            ESP_LOGD(TAG, "Cleared stale page header @0x%08" PRIx32 " covering new region @0x%08" PRIx32, at, start);
            next = (at & ~0xFFFu) + 4096;
        }
        at = next;
    }
    return true;
}

// Flash that cannot be erased would be chosen for the next page again and again,
// and count as free. Its sectors are reserved until the next start instead, up to
// a limit: if more fail, it is not the sectors. Returns whether another region is
// worth a try. Caller holds region_alloc_mutex.
#define TSDB_MAX_WORN_SECTORS 8
static bool set_worn_sectors_aside(timeseries_db_t *db, uint32_t offset, uint32_t size) {
    for (uint32_t at = offset, aside_size; at < offset + size; at += aside_size) {
        aside_size = 4096;
        if (esp_partition_erase_range(db->partition, at, 4096) == ESP_OK) continue;
        if (db->worn_sectors >= TSDB_MAX_WORN_SECTORS) return false;
        // It may keep the header of a larger old page: the next start would skip
        // what is written behind the sector. If the header cannot be cleared
        // either, nothing is written there.
        if (!unshadow_region(db, at, at + 4096)) {
            uint32_t next = 0;
            if (tsdb_page_scan_step(db->partition, at, NULL, &next) != TSDB_PAGE_SCAN_PAGE) return false;
            aside_size = next - at;
        }
        timeseries_page_header_t aside;
        memset(&aside, 0xFF, sizeof(aside));
        aside.magic_number = TIMESERIES_MAGIC_NUM;
        aside.page_state = TIMESERIES_PAGE_STATE_ACTIVE;
        aside.page_size = aside_size;
        aside.sequence_num = 0;  // as any reservation: no page
        if (!tsdb_pagecache_add_entry(db, at, &aside)) return false;
        db->worn_sectors++;
        ESP_LOGE(TAG, "Sector @0x%08" PRIx32 " cannot be erased; not used until the next start", at);
    }
    return true;
}

// `cursor` non-NULL: search from *cursor (next-fit) instead of the rotating
// origin, and advance it past the region.
static bool reserve_region_try(timeseries_db_t *db, uint32_t min_size, tsdb_page_cache_snapshot_t *batch_snapshot,
                               uint32_t *cursor, uint32_t *out_offset, uint32_t *out_size, bool *again) {
    *again = false;
    if (!db || !db->partition || !db->region_alloc_mutex || !db->snapshot_mutex || !out_offset || !out_size ||
        !min_size || min_size > UINT32_MAX - 4095) return false;
    uint32_t reserve_size = ((min_size + 4095) / 4096) * 4096;
    if (reserve_size > db->partition->size) return false;
    xSemaphoreTake(db->region_alloc_mutex, portMAX_DELAY);

    // All reservations are published in the live snapshot while this mutex is
    // held. A compaction batch may predate an insert, so it cannot be used as
    // the allocator's source of truth.
    if (batch_snapshot && !tsdb_pagecache_batch_reserve(batch_snapshot, 1)) {
        xSemaphoreGive(db->region_alloc_mutex);
        return false;
    }
    // Free = neither live nor retired-and-still-readable (timeseries_epoch.h).
    // When only retired space would fit, wait (bounded) for the operations
    // that may still read it instead of failing: they are short readers or
    // are about to leave, and space retired a moment ago is not "full".
    // An L0 page leaves the insert reserve, any other region the maintenance
    // reserve (timeseries_data.h).
    uint32_t region_ofs = 0, run_start = 0, usable = 0;
    uint32_t origin = !cursor ? wear_origin(db) : *cursor < db->partition->size ? *cursor & ~0xFFFu : 0;
    uint32_t keep = reserve_for(db, cursor != NULL);
    const bool insert = insert_wait_until(db) != 0;
    TickType_t wait_start = xTaskGetTickCount();
    for (;;) {
        tsdb_page_cache_snapshot_t *occupied = tsdb_occupied_snapshot(db);
        bool found = occupied && find_free_region(db, occupied, reserve_size, origin, keep, &region_ofs, &run_start,
                                                  &usable);
        tsdb_snapshot_release(occupied);
        if (occupied) atomic_store(&db->usable_free, usable);
        if (found) break;
        // An insert does not wait here: it holds flash_write_mutex, and pages
        // that a compaction may be waiting for. It waits in tsdb_make_room().
        bool wait = occupied && !insert && tsdb_retired_pinned_by_others(db) &&
                    (TickType_t)(xTaskGetTickCount() - wait_start) <= pdMS_TO_TICKS(TSDB_RETIRED_WAIT_MS);
        xSemaphoreGive(db->region_alloc_mutex);
        if (!wait) {
            if (occupied) atomic_fetch_add(&db->no_room_count, 1);
            return false;
        }
        vTaskDelay(1);
        xSemaphoreTake(db->region_alloc_mutex, portMAX_DELAY);
    }

    // A failed unshadow leaves only some headers cleared, which startup
    // tolerates; the run start needs no unshadowing.
    if (region_ofs != run_start && !unshadow_region(db, run_start, region_ofs)) {
        ESP_LOGW(TAG, "Could not clear stale headers before @0x%08" PRIx32 "; allocating at the run start",
                 region_ofs);
        region_ofs = run_start;
    }

    // Erase only the reserved portion. Sectors that cannot be erased are set
    // aside, and another region takes their place.
    if (esp_partition_erase_range(db->partition, region_ofs, reserve_size) != ESP_OK) {
        *again = set_worn_sectors_aside(db, region_ofs, reserve_size);
        if (cursor) *cursor = region_ofs + reserve_size;  // whatever the reason, the next try goes elsewhere
        xSemaphoreGive(db->region_alloc_mutex);
        return false;
    }

    // Register in both snapshots so neither path can double-allocate
    // Create a placeholder header for registration
    timeseries_page_header_t placeholder_hdr;
    memset(&placeholder_hdr, 0xFF, sizeof(placeholder_hdr));
    placeholder_hdr.magic_number = TIMESERIES_MAGIC_NUM;
    placeholder_hdr.page_state = TIMESERIES_PAGE_STATE_ACTIVE;
    placeholder_hdr.page_size = reserve_size;
    // Sequence 0 (real pages start at 1): a placeholder is always superseded by
    // the real header written at finalize. The commit-batch merge resolves a
    // shared offset by newest sequence_num, so the placeholder must compare as
    // OLDEST — leaving it at the memset 0xFFFFFFFF would make it wrongly win and
    // clobber the real header, hiding the finalized page from readers.
    placeholder_hdr.sequence_num = 0;

    // Publish live first. On failure the caller's batch still has its original
    // entries/removal history. Preallocated private storage cannot fail below.
    if (!tsdb_pagecache_add_entry(db, region_ofs, &placeholder_hdr)) {
        xSemaphoreGive(db->region_alloc_mutex);
        return false;
    }
    if (batch_snapshot) {
        tsdb_pagecache_batch_add(batch_snapshot, region_ofs, &placeholder_hdr);
    }

    if (cursor) *cursor = region_ofs + reserve_size;
    *out_offset = region_ofs;
    *out_size = reserve_size;
    xSemaphoreGive(db->region_alloc_mutex);
    return true;
}

static bool reserve_region(timeseries_db_t *db, uint32_t min_size, tsdb_page_cache_snapshot_t *batch_snapshot,
                           uint32_t *cursor, uint32_t *out_offset, uint32_t *out_size) {
    bool again = true;
    for (int attempt = 0; again && attempt <= TSDB_MAX_WORN_SECTORS; attempt++)
        if (reserve_region_try(db, min_size, batch_snapshot, cursor, out_offset, out_size, &again)) return true;
    return false;
}

bool tsdb_reserve_blank_region(timeseries_db_t *db, uint32_t min_size,
                                tsdb_page_cache_snapshot_t *batch_snapshot,
                                uint32_t *out_offset, uint32_t *out_size) {
    return reserve_region(db, min_size, batch_snapshot, NULL, out_offset, out_size);
}

bool tsdb_insert_page_fits(timeseries_db_t *db, bool l0, bool after_readers) {
    if (!db || !db->partition || !db->region_alloc_mutex || !db->snapshot_mutex) return false;
    uint32_t keep = reserve_for(db, l0), ofs = 0, run = 0, usable = 0;
    xSemaphoreTake(db->region_alloc_mutex, portMAX_DELAY);
    tsdb_page_cache_snapshot_t *occupied =
        after_readers ? tsdb_snapshot_acquire_current(db) : tsdb_occupied_snapshot(db);
    bool found = occupied && find_free_region(db, occupied,
                                              l0 ? TIMESERIES_FIELD_DATA_PAGE_SIZE : TIMESERIES_METADATA_PAGE_SIZE, 0,
                                              keep, &ofs, &run, &usable);
    tsdb_snapshot_release(occupied);
    xSemaphoreGive(db->region_alloc_mutex);
    return found;
}

bool tsdb_finalize_reserved_region(timeseries_db_t *db, uint32_t offset,
                                   const timeseries_page_header_t *hdr,
                                   tsdb_page_cache_snapshot_t *batch_snapshot) {
    if (!db || !hdr) return false;
    xSemaphoreTake(db->region_alloc_mutex, portMAX_DELAY);
    bool ok = tsdb_pagecache_add_entry(db, offset, hdr);
    if (batch_snapshot) ok = tsdb_pagecache_batch_add(batch_snapshot, offset, hdr) && ok;
    xSemaphoreGive(db->region_alloc_mutex);
    return ok;
}

void tsdb_release_reserved_region(timeseries_db_t *db, uint32_t offset,
                                  tsdb_page_cache_snapshot_t *batch_snapshot) {
    if (!db) return;
    xSemaphoreTake(db->region_alloc_mutex, portMAX_DELAY);
    /* A relocation may already have copied an ACTIVE header over the
     * placeholder. Make the abandoned reservation non-live on flash before
     * removing it from RAM caches so reboot scanning cannot resurrect it. */
    (void)tsdb_flash_write_byte(
        db->partition, offset + offsetof(timeseries_page_header_t, page_state),
        TIMESERIES_PAGE_STATE_OBSOLETE);
    (void)tsdb_pagecache_remove_entry(db, offset);
    if (batch_snapshot) tsdb_pagecache_batch_remove(batch_snapshot, offset);
    xSemaphoreGive(db->region_alloc_mutex);
}

void tsdb_region_not_writable(timeseries_db_t *db, uint32_t offset, uint32_t size) {
    if (!db) return;
    xSemaphoreTake(db->region_alloc_mutex, portMAX_DELAY);
    const uint32_t sectors = size / 4096;
    const bool aside = db->worn_sectors + sectors <= TSDB_MAX_WORN_SECTORS;
    if (aside) db->worn_sectors += sectors;  // the reservation stays
    xSemaphoreGive(db->region_alloc_mutex);
    if (aside) ESP_LOGE(TAG, "Region @0x%08" PRIx32 " cannot be written; not used until the next start", offset);
    else tsdb_release_reserved_region(db, offset, NULL);
}

// Forward declarations. Not inline: what these need of the stack is not needed
// while an insert makes room, which goes deep.
static __attribute__((noinline)) bool find_level0_page_with_space(timeseries_db_t *db,
                                        size_t bytes_needed,
                                        bool *out_any_l0_exists,
                                        uint32_t *out_page_offset,
                                        uint32_t *out_used_offset);
static bool create_level0_field_page(timeseries_db_t *db, uint32_t *out_offset);

// Writes a multi-point record: [field_data_header_t + data].
static __attribute__((noinline)) bool write_points_to_page(timeseries_db_t *db, uint32_t page_offset,
                                 uint32_t used_offset,
                                 const unsigned char series_id[16],
                                 const uint64_t *timestamps,
                                 const timeseries_field_value_t *vals,
                                 size_t npoints, const size_t *indices, size_t bytes_needed);

/**
 * @brief Returns the uncompressed size for a single field value (in a column).
 */

/* Effective payload length of a string field.
 *
 * A NULL str with a non-zero length would make the writer memcpy from NULL.
 * Both the sizing and writing paths below route through this so they cannot
 * disagree about how many bytes the record holds — a mismatch there would
 * either truncate the record or overrun the buffer the size call reserved. */
static size_t field_value_string_len(const timeseries_field_value_t *val) {
  if (val->data.string_val.str == NULL) {
    return 0;
  }
  return val->data.string_val.length;
}

bool tsdb_validate_point_values(const timeseries_field_value_t *values, size_t count) {
  const size_t max_string = TIMESERIES_FIELD_DATA_PAGE_SIZE -
      sizeof(timeseries_page_header_t) - sizeof(timeseries_field_data_header_t) -
      sizeof(timeseries_col_data_header_t) - sizeof(uint64_t) - sizeof(uint32_t) - sizeof(uint64_t);
  if (!values || count > SIZE_MAX / sizeof(*values)) return false;
  for (size_t i = 0; i < count; i++) {
    if (values[i].type < TIMESERIES_FIELD_TYPE_FLOAT ||
        values[i].type > TIMESERIES_FIELD_TYPE_STRING) return false;
    if (values[i].type == TIMESERIES_FIELD_TYPE_STRING &&
        field_value_string_len(&values[i]) > max_string) return false;
  }
  return true;
}

static size_t
field_value_uncompressed_size(const timeseries_field_value_t *val) {
  switch (val->type) {
  case TIMESERIES_FIELD_TYPE_FLOAT:
  case TIMESERIES_FIELD_TYPE_INT:
    return 8; // store as 8-byte double or int64
  case TIMESERIES_FIELD_TYPE_BOOL:
    return 1; // store as 0/1
  case TIMESERIES_FIELD_TYPE_STRING:
    // store a 4-byte length + the string data
    return 4 + field_value_string_len(val);
  default:
    ESP_LOGE("TimeseriesData", "Unknown field type %d in uncompressed_size", val->type);
    return 0;
  }
}

/**
 * @brief Write the uncompressed value into `out_buf` (which must be big
 * enough). Returns how many bytes were written.
 */
static size_t
field_value_write_uncompressed(const timeseries_field_value_t *val,
                               uint8_t *out_buf) {
  size_t written = 0;
  switch (val->type) {
  case TIMESERIES_FIELD_TYPE_FLOAT: {
    double d = (double)val->data.float_val;
    memcpy(out_buf, &d, 8);
    written = 8;
    break;
  }
  case TIMESERIES_FIELD_TYPE_INT: {
    int64_t i64 = (int64_t)val->data.int_val;
    memcpy(out_buf, &i64, 8);
    written = 8;
    break;
  }
  case TIMESERIES_FIELD_TYPE_BOOL: {
    out_buf[0] = val->data.bool_val ? 1 : 0;
    written = 1;
    break;
  }
  case TIMESERIES_FIELD_TYPE_STRING: {
    /* Must match field_value_uncompressed_size exactly: the caller sized
     * out_buf from that function, so any divergence here overruns it. */
    uint32_t len = (uint32_t)field_value_string_len(val);
    memcpy(out_buf, &len, 4);
    written = 4;
    if (len > 0) {
      memcpy(out_buf + 4, val->data.string_val.str, len);
      written += len;
    }
    break;
  }
  }
  return written;
}

/**
 * @brief Calculate bytes needed for a 'columnar' uncompressed record of
 * `npoints`.
 *
 * The final layout is:
 *   timeseries_field_data_header_t +
 *   timeseries_col_data_header_t +
 *   (npoints * 8 for timestamps) +
 *   sum of uncompressed sizes of all values.
 */
static size_t
calc_bytes_needed_for_npoints_columnar(size_t npoints,
                                       const timeseries_field_value_t *vals,
                                       const size_t *indices) {
  size_t overhead = sizeof(timeseries_field_data_header_t) +
                    sizeof(timeseries_col_data_header_t);

  // Timestamps always 8 bytes each
  size_t timestamps_sz = npoints * 8;

  // Sum of value sizes
  size_t values_sz = 0;
  for (size_t i = 0; i < npoints; i++) {
    values_sz += field_value_uncompressed_size(&vals[indices ? indices[i] : i]);
  }

  return overhead + timestamps_sz + values_sz + sizeof(uint64_t);
}

/**
 * @brief Append multiple data points (timestamps+values) to level-0 pages,
 *        splitting if needed. If none exist, create a new L0 page.
 *        If all are full, run compaction, then create a new page.
 */
bool tsdb_append_multiple_points(timeseries_db_t *db,
                                 const unsigned char series_id[16],
                                 const uint64_t *timestamps,
                                 const timeseries_field_value_t *values,
                                 size_t count) {
  if (!db || !series_id || !timestamps || !values || (count == 0)) {
    ESP_LOGE(TAG, "Invalid arguments to tsdb_append_multiple_points.");
    return false;
  }
  if (db->chunk_size == 0 || count > SIZE_MAX / sizeof(*values)) {
    return false;
  }

  tsdb_point_order_t order;
  if (!tsdb_point_order_init(timestamps, count, &order)) return false;
  bool ok = tsdb_append_ordered_points(db, series_id, timestamps, values, &order);
  tsdb_point_order_deinit(&order);
  return ok;
}

bool tsdb_append_ordered_points(timeseries_db_t *db, const unsigned char series_id[16],
                                const uint64_t *timestamps, const timeseries_field_value_t *values,
                                const tsdb_point_order_t *order) {
  return tsdb_append_ordered_points_checked(db, series_id, timestamps, values, order, NULL, NULL);
}

// flash_write_mutex is held. On a schema change, release it and report stale.
static bool schema_changed(timeseries_db_t *db, const uint32_t *schema_gen, bool *stale) {
  if (!schema_gen || atomic_load(&db->schema_gen) == *schema_gen) return false;
  if (db->flash_write_mutex) xSemaphoreGive(db->flash_write_mutex);
  if (stale) *stale = true;
  return true;
}

static bool make_room_until(timeseries_db_t *db, bool l0, int64_t until, int64_t gives_way_at, bool *asked) {
  const uint32_t size = db->partition->size, step = size / 16 < 64 * 1024 ? size / 16 : 64 * 1024;
  bool compacted = false;
  while (!tsdb_insert_page_fits(db, l0, false)) {
    if (!tsdb_insert_page_fits(db, l0, true)) {
      if (db->space.drop_oldest) {
        bool in_use = false;
        if (tsdb_drop_oldest(db, tsdb_usable_free_after_readers(db) + step, SIZE_MAX, NULL, &in_use)) continue;
        // Nothing is left to drop, or the flash fails.
        if (!in_use && !tsdb_insert_page_fits(db, l0, true)) return false;
        if (in_use && !*asked && esp_timer_get_time() >= gives_way_at) {
          atomic_fetch_add(&db->space_waiters, 1);
          *asked = true;
        }
      } else if (!atomic_load(&db->compaction_in_progress)) {
        if (compacted || !tsdb_launch_compaction(db)) return false;
        compacted = true;
      }
    }
    if (esp_timer_get_time() >= until) return false;
    tsdb_epoch_idle(db, true);
    vTaskDelay(pdMS_TO_TICKS(10) ? pdMS_TO_TICKS(10) : 1);
    tsdb_epoch_idle(db, false);
  }
  return true;
}

// An insert that finds no space drops the pages written first itself, a few at a
// time, whatever the background task is doing. It only has to wait if that is
// not possible at once: a compaction is reading the page whose turn it is, or
// another operation still reads what was dropped. Neither queries nor
// compactions do that for long. While waiting it holds nothing back. Without
// clearing old data only a compaction can make room. Returns whether the page
// fits.
bool tsdb_make_room(timeseries_db_t *db, bool l0) {
  const int64_t gives_way_at = esp_timer_get_time() + TSDB_COMPACTION_GIVES_WAY_MS * 1000LL;
  int64_t until = insert_wait_until(db);
  if (!until) until = esp_timer_get_time() + TSDB_INSERT_WAIT_MS * 1000LL;
  bool asked = false;
  const bool fits = make_room_until(db, l0, until, gives_way_at, &asked);
  if (asked) atomic_fetch_sub(&db->space_waiters, 1);
  return fits;
}

// Creates a new L0 page, or makes room for one: then there may be a page with
// space already, that of the last points stored again. So look again. Called
// holding flash_write_mutex; on failure it has been released.
static bool create_l0_page_or_make_room(timeseries_db_t *db, const uint32_t *schema_gen, bool *stale) {
  for (int attempt = 0; attempt < 3; attempt++) {
    const uint32_t no_room = atomic_load(&db->no_room_count);
    uint32_t offset;
    if (create_level0_field_page(db, &offset)) return true;
    const bool full = atomic_load(&db->no_room_count) != no_room;
    if (db->flash_write_mutex) xSemaphoreGive(db->flash_write_mutex);
    if (full && !tsdb_make_room(db, true)) break;
    if (!full && attempt == 2) break;
    if (db->flash_write_mutex) tsdb_write_lock(db);
    if (schema_changed(db, schema_gen, stale)) return false;
    if (full) return true;
    // The header could not be written. Another place may do.
  }
  ESP_LOGE(TAG, "No space for a new L0 page");
  return false;
}

bool tsdb_append_ordered_points_checked(timeseries_db_t *db, const unsigned char series_id[16],
                                        const uint64_t *timestamps, const timeseries_field_value_t *values,
                                        const tsdb_point_order_t *order, const uint32_t *schema_gen,
                                        bool *stale) {
  if (stale) *stale = false;
  if (!db || !series_id || !timestamps || !values || !order || !order->count || !db->chunk_size ||
      order->count > order->source_count ||
      (!order->indices && order->count != order->source_count) ||
      !tsdb_validate_point_values(values, order->source_count)) return false;
  if (order->indices) {
    for (size_t i = 0; i < order->count; i++)
      if (order->indices[i] >= order->source_count) return false;
  }
  size_t count = order->count;
  ESP_LOGV(TAG,
           "tsdb_append_multiple_points: series=%.2X%.2X%.2X%.2X..., count=%zu",
           series_id[0], series_id[1], series_id[2], series_id[3], count);

  // Use configurable chunk size from DB context
  const size_t chunk_size = db->chunk_size;

  size_t remaining = count;
  size_t idx = 0;

  while (remaining > 0) {
    size_t npoints_possible = (remaining > chunk_size) ? chunk_size : remaining;

    // Log progress for large inserts
    if (count > chunk_size && remaining % 500 == 0) {
      ESP_LOGI(TAG, "Insert progress: %zu/%zu points completed",
               count - remaining, count);
    }

    // Size caller-owned input before taking the flash mutex. Reuse this
    // result through page allocation and serialization instead of rescanning.
    size_t bytes_needed = calc_bytes_needed_for_npoints_columnar(
        npoints_possible, order->indices ? values : values + idx,
        order->indices ? order->indices + idx : NULL);

    // Take flash write mutex to protect L0 page finding/creation/writing
    if (db->flash_write_mutex) {
      tsdb_write_lock(db);
    }
    if (schema_changed(db, schema_gen, stale)) return false;

    while (npoints_possible > 0) {
      bool any_l0_exists = false;
      uint32_t page_offset = 0, used_offset = 0;

      if (find_level0_page_with_space(db, bytes_needed, &any_l0_exists,
                                      &page_offset, &used_offset)) {
        // We have space => write
        ESP_LOGV(TAG, "Writing %zu points to page @0x%08" PRIX32 " (bytes needed: %zu)",
                 npoints_possible, page_offset, bytes_needed);
        if (!write_points_to_page(db, page_offset, used_offset, series_id,
                                  order->indices ? timestamps : timestamps + idx,
                                  order->indices ? values : values + idx,
                                  npoints_possible, order->indices ? order->indices + idx : NULL, bytes_needed)) {
          ESP_LOGE(TAG, "Failed writing points to L0=0x%08" PRIx32,
                   page_offset);
          if (db->flash_write_mutex) {
            xSemaphoreGive(db->flash_write_mutex);
          }
          return false;
        }
        idx += npoints_possible;
        remaining -= npoints_possible;
        break;
      } else {
        // No page can hold npoints_possible
        if (!any_l0_exists) {
          // no L0 pages => create one
          ESP_LOGV(TAG, "No existing L0 pages => creating one...");
          if (!create_l0_page_or_make_room(db, schema_gen, stale)) return false;
          // now try again
          continue;
        } else {
          // L0 pages exist but all are full
          if (npoints_possible == 1) {
            // can't store even 1 => create new L0 page without compaction
            ESP_LOGV(TAG, "All L0 pages full => creating new L0 page (progress: %zu/%zu points)",
                     count - remaining, count);
            if (!create_l0_page_or_make_room(db, schema_gen, stale)) return false;
            continue;
          } else {
            // reduce npoints_possible
            ESP_LOGV(TAG, "Can't fit %zu points (need %zu bytes), trying %zu points",
                     npoints_possible, bytes_needed, npoints_possible / 2);
            npoints_possible /= 2;
            bytes_needed = calc_bytes_needed_for_npoints_columnar(
                npoints_possible, order->indices ? values : values + idx,
                order->indices ? order->indices + idx : NULL);
          }
        }
      }
    } // end while (npoints_possible > 0)

    if (db->flash_write_mutex) {
      xSemaphoreGive(db->flash_write_mutex);
    }

    if (npoints_possible == 0) {
      ESP_LOGE(TAG, "Unable to store any points. Out of space?");
      return false;
    }
  } // end while (remaining > 0)

  ESP_LOGV(TAG, "Successfully appended all %zu points to L0 pages", count);
  return true;
}

static size_t l0_usage_slot(uint32_t offset) {
  return (offset / TIMESERIES_FIELD_DATA_PAGE_SIZE) % TSDB_L0_USAGE_CACHE_SIZE;
}

void tsdb_forget_l0_usage(timeseries_db_t *db, uint32_t offset) {
  const size_t slot = l0_usage_slot(offset);
  if (db->l0_usage_cache && db->l0_usage_cache[slot].offset == offset)
    memset(&db->l0_usage_cache[slot], 0, sizeof(db->l0_usage_cache[slot]));
}

static bool is_page_claimed_by_compaction(timeseries_db_t *db, uint32_t offset) {
    for (size_t i = 0; i < db->compaction_claimed_count; i++) {
        if (db->compaction_claimed_pages[i] == offset) return true;
    }
    return false;
}

size_t tsdb_count_l0_pages(timeseries_db_t *db) {
    size_t count = 0;
    timeseries_page_cache_iterator_t iter;
    if (!timeseries_page_cache_iterator_init(db, &iter)) return 0;
    timeseries_page_header_t hdr;
    uint32_t offset, size;
    while (timeseries_page_cache_iterator_next(&iter, &hdr, &offset, &size)) {
        if (hdr.page_type == TIMESERIES_PAGE_TYPE_FIELD_DATA &&
            hdr.page_state == TIMESERIES_PAGE_STATE_ACTIVE &&
            hdr.field_data_level == 0) {
            count++;
        }
    }
    timeseries_page_cache_iterator_deinit(&iter);
    return count;
}

/**
 * @brief Finds or creates an L0 page that has enough space for `bytes_needed`.
 */
static bool find_level0_page_with_space(timeseries_db_t *db,
                                        size_t bytes_needed,
                                        bool *out_any_l0_exists,
                                        uint32_t *out_page_offset,
                                        uint32_t *out_used_offset) {
  if (!db || !out_any_l0_exists || !out_page_offset || !out_used_offset) {
    return false;
  }

  *out_any_l0_exists = false;

  // Page to skip in the fallback scan: only set when step 1 found the cached
  // page genuinely too full. It must stay UINT32_MAX otherwise — using the
  // (possibly stale/zero) last_l0_page_offset would wrongly skip a valid L0
  // page that happens to live at that offset (e.g. offset 0 on a cold cache).
  uint32_t skip_page = UINT32_MAX;

  // ---------------------------------------
  // 1) Quick check against cached L0 page (no flash read needed)
  // ---------------------------------------
  if (db->last_l0_cache_valid) {
    // Check if this page is claimed by compaction
    if (is_page_claimed_by_compaction(db, db->last_l0_page_offset)) {
      db->last_l0_cache_valid = false;
      // fall through to full scan
    } else {
      *out_any_l0_exists = true;
      uint32_t free_space = db->last_l0_page_size - db->last_l0_used_offset;

      if (free_space >= bytes_needed) {
        // We can use the cached page immediately
        *out_page_offset = db->last_l0_page_offset;
        *out_used_offset = db->last_l0_used_offset;
        return true;
      }
      // Page too full — remember it so the scan skips its expensive
      // field-data iteration, then invalidate and scan for another.
      skip_page = db->last_l0_page_offset;
      db->last_l0_cache_valid = false;
    }
  }

  // ---------------------------------------
  // 2) Fallback: scan all pages in the cache
  // ---------------------------------------

  timeseries_page_cache_iterator_t page_iter;
  if (!timeseries_page_cache_iterator_init(db, &page_iter)) {
    return false;
  }

  bool found_space = false;
  timeseries_page_header_t hdr;
  uint32_t page_offset = 0, page_size = 0;

  // Only the page created last takes more records, however much space others
  // have: so the pages are in the order in which their data was written, and an
  // older value never outlives the one that replaced it (timeseries_clearing.c).
  uint32_t newest = 0;
  while (timeseries_page_cache_iterator_next(&page_iter, &hdr, &page_offset, &page_size))
    if (hdr.page_type == TIMESERIES_PAGE_TYPE_FIELD_DATA && hdr.page_state == TIMESERIES_PAGE_STATE_ACTIVE &&
        hdr.field_data_level == 0 && hdr.sequence_num > newest)
      newest = hdr.sequence_num;
  timeseries_page_cache_iterator_deinit(&page_iter);
  if (!timeseries_page_cache_iterator_init(db, &page_iter)) return false;

  while (timeseries_page_cache_iterator_next(&page_iter, &hdr, &page_offset,
                                             &page_size)) {
    if (hdr.magic_number == TIMESERIES_MAGIC_NUM &&
        hdr.page_type == TIMESERIES_PAGE_TYPE_FIELD_DATA &&
        hdr.page_state == TIMESERIES_PAGE_STATE_ACTIVE &&
        hdr.field_data_level == 0) {
      *out_any_l0_exists = true; // We have at least one L0 page

      // Skip pages claimed by compaction early (before expensive scan)
      if (is_page_claimed_by_compaction(db, page_offset)) {
        continue;
      }

      // Skip the page we already know is full from the cache check
      if (page_offset == skip_page || hdr.sequence_num != newest) {
        continue;
      }

      size_t slot = l0_usage_slot(page_offset);
      uint32_t last_offset = sizeof(timeseries_page_header_t);
      if (db->l0_usage_cache && hdr.sequence_num != 0 && db->l0_usage_cache[slot].offset == page_offset &&
          db->l0_usage_cache[slot].sequence == hdr.sequence_num) {
        last_offset = db->l0_usage_cache[slot].used;
      } else {
        // Determine how many bytes have been used in this L0 page.
        // Reuse db->write_buffer to avoid per-scan malloc (safe: caller holds flash_write_mutex).
        timeseries_fielddata_iterator_t f_iter;
        uint32_t data_size = page_size - sizeof(timeseries_page_header_t);
        if (db->write_buffer && db->write_buffer_capacity >= data_size) {
          if (!timeseries_fielddata_iterator_init_with_buffer(
                  db, page_offset, page_size,
                  db->write_buffer, (uint32_t)db->write_buffer_capacity,
                  &f_iter)) {
            continue;
          }
        } else {
          if (!timeseries_fielddata_iterator_init(db, page_offset, page_size,
                                                  &f_iter)) {
            continue;
          }
        }

        timeseries_field_data_header_t f_hdr;
        uint64_t min_time = UINT64_MAX, max_time = 0;

        while (timeseries_fielddata_iterator_next(&f_iter, &f_hdr)) {
          last_offset = f_iter.offset;
          if (f_hdr.start_time < min_time) min_time = f_hdr.start_time;
          if (f_hdr.end_time > max_time) max_time = f_hdr.end_time;
          if (!tsdb_record_times_reliable(db, &f_hdr)) {  // the next query finds out
            min_time = 0;
            max_time = UINT64_MAX;
          }
        }
        bool read_error = f_iter.read_error;
        timeseries_fielddata_iterator_deinit(&f_iter);
        if (read_error) continue;
        if (db->l0_usage_cache) {
          db->l0_usage_cache[slot].offset = page_offset;
          db->l0_usage_cache[slot].sequence = hdr.sequence_num;
          db->l0_usage_cache[slot].used = last_offset;
          db->l0_usage_cache[slot].min_time = min_time;
          db->l0_usage_cache[slot].max_time = max_time;
        }
      }

      uint32_t free_space = page_size > last_offset ? page_size - last_offset : 0;
      if (free_space >= bytes_needed) {
        // Found a suitable page
        *out_page_offset = page_offset;
        *out_used_offset = last_offset;
        found_space = true;

        // Update the DB cache for next time
        db->last_l0_cache_valid = true;
        db->last_l0_page_offset = page_offset;
        db->last_l0_used_offset = last_offset;
        db->last_l0_page_size = page_size;
        break;
      }
    }
  }

  timeseries_page_cache_iterator_deinit(&page_iter);
  return found_space;
}

/**
 * @brief Creates a new L0 page using the blank iterator to find space.
 */

static bool create_level0_field_page(timeseries_db_t *db,
                                     uint32_t *out_offset) {
  if (!db || !db->partition || !out_offset) {
    return false;
  }

  uint32_t l0_size = TIMESERIES_FIELD_DATA_PAGE_SIZE;

  // 1) Reserve a blank region (mutex-protected, registers placeholder). L0
  //    pages live only until compaction: next-fit spreads them over the
  //    partition (timeseries_data.h, wear leveling).
  uint32_t blank_offset = 0;
  uint32_t blank_length = 0;
  if (!reserve_region(db, l0_size, NULL, &db->l0_cursor, &blank_offset, &blank_length)) {
    ESP_LOGW(TAG, "No blank region found to create L0 page (size=%u).",
             (unsigned int)l0_size);
    return false;
  }

  if (blank_offset + l0_size > db->partition->size) {
    ESP_LOGW(TAG, "Blank region extends beyond partition boundary!");
    tsdb_release_reserved_region(db, blank_offset, NULL);
    return false;
  }

  // 2) Write proper page header (replaces placeholder written by reserve)
  timeseries_page_header_t new_hdr;
  memset(&new_hdr, 0xFF, sizeof(new_hdr));
  new_hdr.magic_number = TIMESERIES_MAGIC_NUM;
  new_hdr.page_type = TIMESERIES_PAGE_TYPE_FIELD_DATA;
  new_hdr.page_state = TIMESERIES_PAGE_STATE_ACTIVE;
  // Reserve a unique physical page sequence across concurrent allocations.
  new_hdr.sequence_num = atomic_fetch_add(&db->sequence_num, 1) + 1;
  new_hdr.field_data_level = 0;
  new_hdr.page_size = l0_size;
  new_hdr.order_mark = TSDB_PAGE_IN_ORDER;

  esp_err_t err = esp_partition_write(db->partition, blank_offset, &new_hdr,
                            sizeof(new_hdr));
  if (err != ESP_OK) {
    ESP_LOGE(TAG, "Failed to write L0 header (err=0x%x)", err);
    tsdb_region_not_writable(db, blank_offset, blank_length);
    return false;
  }

  // 3) Update the live snapshot cache entry with the real header
  // (replaces the placeholder registered by tsdb_reserve_blank_region)
  if (!tsdb_pagecache_add_entry(db, blank_offset, &new_hdr)) {
    ESP_LOGE(TAG, "OOM updating page cache with L0 header @0x%08" PRIx32, blank_offset);
    tsdb_release_reserved_region(db, blank_offset, NULL);
    return false;
  }

  // The compactor owns its batch exclusively. Commit merges this live
  // header, avoiding a second snapshot mutation on every L0 allocation.

  *out_offset = blank_offset;
  ESP_LOGV(TAG, "Created new level-0 page @0x%08" PRIx32 " (size=%u bytes).",
           blank_offset, (unsigned int)l0_size);

  // 4) Update the "last L0" cache
  db->last_l0_cache_valid = true;
  db->last_l0_page_offset = blank_offset;
  db->last_l0_used_offset = sizeof(timeseries_page_header_t);
  db->last_l0_page_size = l0_size;

  size_t slot = l0_usage_slot(blank_offset);
  if (db->l0_usage_cache) {
    db->l0_usage_cache[slot].offset = blank_offset;
    db->l0_usage_cache[slot].sequence = new_hdr.sequence_num;
    db->l0_usage_cache[slot].used = sizeof(timeseries_page_header_t);
    db->l0_usage_cache[slot].min_time = UINT64_MAX;
    db->l0_usage_cache[slot].max_time = 0;
  }

  // 5) Increment tracked L0 page count
  atomic_fetch_add(&db->l0_page_count, 1);

  return true;
}

// Set the append position of an L0 page in both caches.
static void set_l0_used(timeseries_db_t *db, uint32_t page_offset, uint32_t used) {
  size_t slot = l0_usage_slot(page_offset);
  if (db->l0_usage_cache && db->l0_usage_cache[slot].offset == page_offset) db->l0_usage_cache[slot].used = used;
  if (db->last_l0_cache_valid && db->last_l0_page_offset == page_offset) db->last_l0_used_offset = used;
}

/* An append failed. The flash driver programs a record in ascending chunks,
 * so a prefix of it may be on flash; programming the next record over it
 * would AND the two into a corrupt one. Unless nothing was programmed, the
 * region is sealed as a deleted record of its intended length (programming
 * only clears bits: this completes a torn header, or just clears the DELETED
 * bit of a whole one) and appends continue after it. If that cannot be
 * verified, the page takes no more appends; startup repair (tsdb_repair_torn_records)
 * neutralises its tail. Caller holds flash_write_mutex. */
static void seal_failed_append(timeseries_db_t *db, uint32_t page_offset, uint32_t used_offset,
                               const timeseries_field_data_header_t *intended, size_t total_write) {
  uint32_t addr = page_offset + used_offset;
  uint8_t chunk[64];
  bool blank = true, read_ok = true;
  for (size_t done = 0; blank && read_ok && done < total_write; done += sizeof(chunk)) {
    size_t n = total_write - done < sizeof(chunk) ? total_write - done : sizeof(chunk);
    read_ok = esp_partition_read(db->partition, addr + done, chunk, n) == ESP_OK;
    for (size_t i = 0; read_ok && i < n; i++)
      if (chunk[i] != 0xFF) {
        blank = false;
        break;
      }
  }
  if (read_ok && blank) return;  // nothing programmed: the space is still usable

  timeseries_field_data_header_t seal = *intended, now;
  seal.flags &= (uint8_t)~TSDB_FIELDDATA_FLAG_DELETED;
  // Unsealed, it could be taken for the newest version of its points.
  bool sealed = false;
  for (int attempt = 0; !sealed && attempt < TSDB_WRITE_ATTEMPTS; attempt++)
    sealed = esp_partition_write(db->partition, addr, &seal, sizeof(seal)) == ESP_OK &&
             esp_partition_read(db->partition, addr, &now, sizeof(now)) == ESP_OK &&
             now.record_length == intended->record_length && !(now.flags & TSDB_FIELDDATA_FLAG_DELETED);
  if (sealed) {
    ESP_LOGW(TAG, "Failed append @0x%08" PRIx32 " sealed as a deleted record (%zu bytes)", addr, total_write);
    set_l0_used(db, page_offset, used_offset + (uint32_t)total_write);
  } else {
    ESP_LOGE(TAG, "Failed append @0x%08" PRIx32 " could not be sealed; page @0x%08" PRIx32 " takes no more appends",
             addr, page_offset);
    set_l0_used(db, page_offset, TIMESERIES_FIELD_DATA_PAGE_SIZE);
    if (db->last_l0_cache_valid && db->last_l0_page_offset == page_offset) db->last_l0_cache_valid = false;
  }
}

/**
 * @brief Write one multi-point field data entry using
 * timeseries_field_data_header_t, storing how many bytes follow in
 * 'record_length'.
 */
static bool write_points_to_page(timeseries_db_t *db, uint32_t page_offset,
                                 uint32_t used_offset,
                                 const unsigned char series_id[16],
                                 const uint64_t *timestamps,
                                 const timeseries_field_value_t *vals,
                                 size_t npoints, const size_t *indices, size_t bytes_needed) {
  // 1) Prepare the field_data_header
  timeseries_field_data_header_t fhdr;
  memset(&fhdr, 0xff, sizeof(fhdr));
  uint64_t revision;
  if (!tsdb_revision_next_locked(db, &revision)) return false;
  fhdr.flags &= ~TSDB_FIELDDATA_FLAG_REVISION;

  if (npoints > UINT16_MAX) {
    ESP_LOGE("TimeseriesData", "npoints %zu exceeds uint16_t max", npoints);
    return false;
  }
  fhdr.record_count = (uint16_t)npoints;
  fhdr.start_time = timestamps[indices ? indices[0] : 0];
  fhdr.end_time = timestamps[indices ? indices[npoints - 1] : npoints - 1];
  memcpy(fhdr.series_id, series_id, 16);

  // 2) Reuse the exact size used to select the page.
  size_t ts_size = npoints * sizeof(uint64_t);
  size_t val_size = bytes_needed - sizeof(fhdr) - sizeof(timeseries_col_data_header_t) - ts_size - sizeof(revision);

  // Column header
  timeseries_col_data_header_t col_hdr;
  memset(&col_hdr, 0, sizeof(col_hdr));
  col_hdr.ts_len = (uint32_t)ts_size;
  col_hdr.val_len = (uint32_t)val_size;

  size_t total_col_data = sizeof(col_hdr) + ts_size + val_size + sizeof(revision);
  if (total_col_data > 0xFFFF) {
    ESP_LOGE(TAG,
             "Record too big for 16-bit field_data_header.record_length: %zu",
             total_col_data);
    return false;
  }
  fhdr.record_length = (uint16_t)total_col_data;

  // 3) Use pre-allocated buffer if available, otherwise allocate.
  //    SAFETY: write_buffer is shared state, safe here because caller holds flash_write_mutex.
  //    Buffer includes fhdr + col_hdr + timestamps + values (single flash write).
  size_t total_write = sizeof(fhdr) + total_col_data;
  uint8_t *write_buf = NULL;
  bool using_preallocated = false;

  if (db->write_buffer && db->write_buffer_capacity >= total_write) {
    write_buf = db->write_buffer;
    using_preallocated = true;
  }

  if (!write_buf) {
    write_buf = (uint8_t *)malloc(total_write);
    if (!write_buf) {
      return false;
    }
  }

  // 4) Fill write_buf: fhdr + col_hdr + timestamps + values
  size_t buf_offset = 0;
  memcpy(write_buf + buf_offset, &fhdr, sizeof(fhdr));
  buf_offset += sizeof(fhdr);

  memcpy(write_buf + buf_offset, &col_hdr, sizeof(col_hdr));
  buf_offset += sizeof(col_hdr);

  if (indices) {
    for (size_t i = 0; i < npoints; i++)
      memcpy(write_buf + buf_offset + i * sizeof(uint64_t), &timestamps[indices[i]], sizeof(uint64_t));
  } else {
    memcpy(write_buf + buf_offset, timestamps, ts_size);
  }
  buf_offset += ts_size;

  for (size_t i = 0; i < npoints; i++) {
    buf_offset +=
        field_value_write_uncompressed(&vals[indices ? indices[i] : i], write_buf + buf_offset);
  }

  memcpy(write_buf + buf_offset, &revision, sizeof(revision));
  buf_offset += sizeof(revision);

  // 5) Single flash write for fhdr + column data
  uint32_t write_addr = page_offset + used_offset;
  esp_err_t err =
      esp_partition_write(db->partition, write_addr, write_buf, total_write);

  if (!using_preallocated) {
    free(write_buf);
  }

  if (err != ESP_OK) {
    seal_failed_append(db, page_offset, used_offset, &fhdr, total_write);
    return false;
  }

  size_t slot = l0_usage_slot(page_offset);
  if (db->l0_usage_cache && db->l0_usage_cache[slot].offset == page_offset) {
    db->l0_usage_cache[slot].used = used_offset + sizeof(fhdr) + fhdr.record_length;
    if (fhdr.start_time < db->l0_usage_cache[slot].min_time)
      db->l0_usage_cache[slot].min_time = fhdr.start_time;
    if (fhdr.end_time > db->l0_usage_cache[slot].max_time)
      db->l0_usage_cache[slot].max_time = fhdr.end_time;
  }

  // 6) Update the "last used offset" if this is indeed the last-l0 page
  //    (It should be, but double-check offset matches the db cache.)
  if (db->last_l0_cache_valid && (db->last_l0_page_offset == page_offset)) {
    db->last_l0_used_offset = used_offset + sizeof(fhdr) + fhdr.record_length;
  }

  ESP_LOGV(TAG, "Wrote %zu pts @0x%08" PRIx32 " -> next=0x%08" PRIx32, npoints,
           (page_offset + used_offset),
           (page_offset + used_offset + sizeof(fhdr) + fhdr.record_length));

  return true;
}

bool tsdb_append_point_locked(timeseries_db_t *db, const unsigned char series_id[16], uint64_t timestamp,
                              const timeseries_field_value_t *value) {
  const size_t bytes = calc_bytes_needed_for_npoints_columnar(1, value, NULL);
  // In a page there is, in a new one, or, as a page that could not be written takes
  // no more records, in another new one.
  for (int attempt = 0; attempt < 4; attempt++) {
    bool any = false;
    uint32_t page = 0, used = 0;
    if (!find_level0_page_with_space(db, bytes, &any, &page, &used)) (void)create_level0_field_page(db, &page);
    else if (write_points_to_page(db, page, used, series_id, &timestamp, value, 1, NULL, bytes)) return true;
  }
  return false;
}
