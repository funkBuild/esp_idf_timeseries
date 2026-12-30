#ifndef TIMESERIES_INTERNAL_H
#define TIMESERIES_INTERNAL_H

#include "esp_partition.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>

// -----------------------------------------------------------------------------
// Page State Constants
// These values are flash-friendly: transitions only require clearing bits (1->0)
// FREE (0xFF) -> ACTIVE (0x01): clear bits 7-1
// ACTIVE (0x01) -> OBSOLETE (0x00): clear bit 0
// -----------------------------------------------------------------------------
#define TIMESERIES_PAGE_STATE_FREE 0xFF
#define TIMESERIES_PAGE_STATE_ACTIVE 0x01
#define TIMESERIES_PAGE_STATE_OBSOLETE 0x00

// -----------------------------------------------------------------------------
// Page Type Constants
// -----------------------------------------------------------------------------
#define TIMESERIES_PAGE_TYPE_METADATA 0x01
#define TIMESERIES_PAGE_TYPE_FIELD_DATA 0x02

// -----------------------------------------------------------------------------
// Entry (Metadata) Key Types
// -----------------------------------------------------------------------------
typedef enum {
  TIMESERIES_KEYTYPE_MEASUREMENT = 0x01,
  TIMESERIES_KEYTYPE_FIELDINDEX = 0x02,
  TIMESERIES_KEYTYPE_TAGINDEX = 0x03,
  TIMESERIES_KEYTYPE_FIELDLISTINDEX = 0x04,
  TIMESERIES_KEYTYPE_FIELDDATA = 0x10,
} timeseries_keytype_t;

// -----------------------------------------------------------------------------
// Delete Marker (for metadata entries)
// -----------------------------------------------------------------------------
#define TIMESERIES_DELETE_MARKER_VALID 0xFF
#define TIMESERIES_DELETE_MARKER_DELETED 0x00

// -----------------------------------------------------------------------------
// Page Size Definitions
// -----------------------------------------------------------------------------

/**
 * For metadata pages, we only need 8KB each.
 * (Be sure to handle partition writes/erases in multiples of 8KB.)
 */
#define TIMESERIES_METADATA_PAGE_SIZE (8 * 1024U)

/**
 * Field data pages are multiples of 32KB or 64KB, etc.
 * Here we define 32KB for demonstration.
 */
#define TIMESERIES_FIELD_DATA_PAGE_SIZE (8 * 1024U)

/**
 * Magic number used to identify TSDB pages: "TSDB" => 0x54534442
 */
#define TIMESERIES_MAGIC_NUM 0x54534442

// -----------------------------------------------------------------------------
// Page Header
// -----------------------------------------------------------------------------

/**
 * @brief Header stored at the start of each page.
 *
 * If page_type == TIMESERIES_PAGE_TYPE_FIELD_DATA,
 * then field_data_level indicates the "level" (0=uncompressed, 1+=compressed).
 */
#pragma pack(push, 1)
typedef struct {
  uint32_t magic_number; // e.g. TIMESERIES_MAGIC_NUM = 0x54534442
  uint8_t page_type;     // METADATA, FIELD_DATA
  uint8_t page_state;    // FREE, ACTIVE, OBSOLETE
  uint16_t order_mark;   // of field-data pages: TSDB_PAGE_IN_ORDER or 0xFFFF
  uint32_t sequence_num; // for compaction ordering

  // If page_type == TIMESERIES_PAGE_TYPE_FIELD_DATA,
  // this indicates level (0=uncompressed, 1+=compressed).
  // Otherwise unused (0).
  uint8_t field_data_level;

  // Add a dynamic page size so we know how large this page is.
  // This will replace or augment your old static approach.
  uint32_t page_size;

  // Keep the rest of the reserved space for future expansions.
  uint8_t reserved2[3];

} timeseries_page_header_t;

/**
 * The page and all pages it was merged from were written by firmware that keeps
 * pages in the order in which their data was written (timeseries_clearing.c).
 * Earlier firmware left 0xFFFF here and does not look at it.
 */
#define TSDB_PAGE_IN_ORDER 0x4F52

/* How often it is tried to mark a page or a record as gone. */
#define TSDB_WRITE_ATTEMPTS 3

/**
 * A page number read from the flash. No page has the number 0, and no flash lasts
 * for a billion of them: such a number is damaged, and the page counts as the
 * oldest. A high one taken as it is would soon be followed by 0, and all new pages
 * would seem the oldest; one without a number would get a new one when rewritten.
 */
static inline uint32_t tsdb_page_number(const timeseries_page_header_t *header) {
  const uint32_t number = header->sequence_num;
  return !number || number > 1000000000u ? 1 : number;
}

// The place of a new field-data page in that order.
typedef struct {
  uint32_t sequence;  // its number; 0: the next one, behind all others
  bool in_order;      // whether it gets the mark
} tsdb_page_place_t;

/**
 * @brief Header stored before each *metadata* entry (key-value style).
 *
 * The layout is: [entry_header][key bytes][value bytes].
 * Typically used for measurement definitions, tags, indexes.
 */
typedef struct {
  uint8_t delete_marker; // 0xFF = valid, 0x00 = soft-deleted
  uint8_t key_type;      // e.g. MEASUREMENT, TAGINDEX, etc.
  uint16_t key_len;      // key length in bytes
  uint16_t value_len;    // value length in bytes
                         // Followed by: key[key_len] + value[value_len]
} timeseries_entry_header_t;

/**
 * Bitmask flags for field data header.
 * Example usage:
 *   #define TSDB_FIELDDATA_FLAG_DELETED    (1 << 0)
 *   #define TSDB_FIELDDATA_FLAG_COMPRESSED (1 << 1)
 */
#define TSDB_FIELDDATA_FLAG_DELETED 0x01
#define TSDB_FIELDDATA_FLAG_COMPRESSED 0x02
/* Encoding discriminator (NOR-flash convention: bit erased=1 → Gorilla, cleared=0 → ALP).
 * Bit 2 = 1 (erased default) → Gorilla (all pre-existing pages, backward compat)
 * Bit 2 = 0 (cleared)        → ALP (int64 timestamps + float64/int64 values) */
#define TSDB_FIELDDATA_FLAG_ENCODING_ALP  0x04
/* Cleared bits identify persisted write order; erased records use legacy page order. */
#define TSDB_FIELDDATA_FLAG_REVISION 0x08
#define TSDB_FIELDDATA_FLAG_REVISION_VECTOR 0x10
/* Vector codec: erased = ALP, cleared = (uint16 run, uint64 revision) pairs. */
#define TSDB_FIELDDATA_FLAG_REVISION_RLE 0x20

/**
 * @brief Header stored at the start of each *field data* record
 *        (not key-value-based).
 *
 * The layout is:
 * [timeseries_field_data_header_t] + [raw data of points].
 *
 * This replaces the old approach of "key_len" + "value_len" for field data.
 */
typedef struct {
  /**
   * flags bitfield:
   *   bit0 => deleted
   *   bit1 => compressed
   *   etc.
   */
  uint8_t flags;

  /**
   * The number of records in this entry (like the # of points).
   */
  uint16_t record_count;
  uint16_t record_length;

  /**
   * Start and end timestamps for these points.
   * Could be used for quick scanning or indexing.
   */
  uint64_t start_time;
  uint64_t end_time;

  /**
   * The series ID (16 bytes) referencing measurement + tags + field name.
   */
  unsigned char series_id[16];

} timeseries_field_data_header_t;
#pragma pack(pop)

_Static_assert(sizeof(timeseries_page_header_t) == 20, "page header size changed");
_Static_assert(sizeof(timeseries_entry_header_t) == 6, "entry header size changed");

// -----------------------------------------------------------------------------
// DB Context
// -----------------------------------------------------------------------------

// Series ID cache for fast lookup
#ifdef CONFIG_TIMESERIES_USE_SERIES_ID_CACHE
  #define SERIES_ID_CACHE_SIZE CONFIG_TIMESERIES_SERIES_ID_CACHE_SIZE
#else
  #define SERIES_ID_CACHE_SIZE 0
#endif

typedef enum {
  TSDB_CACHE_EMPTY = 0,     // Slot has never been used (or was cleared)
  TSDB_CACHE_VALID = 1,     // Slot holds a live entry
  TSDB_CACHE_TOMBSTONE = 2, // Unused; kept for enum stability
} tsdb_cache_slot_state_t;

typedef struct {
  char key[128];                // measurement+tags+field string
  unsigned char series_id[16];  // Cached series ID
  uint32_t last_access;          // For LRU eviction (if CONFIG_TIMESERIES_CACHE_USE_LRU)
  uint8_t state;                 // tsdb_cache_slot_state_t
  uint8_t padding[3];           // Explicit padding to 4-byte boundary
} series_id_cache_entry_t;

#ifdef CONFIG_TIMESERIES_ENABLE_CACHE_STATS
typedef struct {
  uint32_t hits;
  uint32_t misses;
  uint32_t evictions;
  uint32_t insertions;
} series_cache_stats_t;
#endif

// Series type cache for query optimization (Phase 2)
typedef struct {
  unsigned char series_id[16];  // Series ID key
  uint8_t field_type;            // Cached field type (timeseries_field_type_e)
  bool valid;                    // Is this entry valid?
} series_type_cache_entry_t;

typedef struct {
  uint32_t offset;
  timeseries_page_header_t header;
  uint32_t entered;  // tsdb_pagecache_clock() when this page came here
} timeseries_cached_page_t;

// Forward declaration of snapshot type
/* Stored content an init attempt could not read, for the recovery ladder
 * (timeseries_init_with_recovery). Pages hold [offset, offset + size). */
#define TSDB_INIT_MAX_BAD_PAGES 16
typedef struct {
  bool transient;  // a failure unrelated to stored content (e.g. out of memory)
  bool overflow;   // more bad pages were seen than fit below
  uint8_t count;
  struct {
    uint32_t offset, size;
  } pages[TSDB_INIT_MAX_BAD_PAGES];
} tsdb_init_faults_t;

typedef struct tsdb_page_cache_snapshot tsdb_page_cache_snapshot_t;

// Measurement ID cache entry
typedef struct {
  char name[64];
  uint32_t id;
  bool valid;
} meas_cache_entry_t;

typedef struct {
  _Atomic bool initialized;
  uint32_t next_measurement_id;
  _Atomic uint32_t sequence_num;
  uint64_t write_revision; // protected by flash_write_mutex; recovered from record trailers
  const esp_partition_t *partition; // pointer to the 'storage' partition

  // Page cache (snapshot-based, reference-counted)
  tsdb_page_cache_snapshot_t *current_snapshot;
  SemaphoreHandle_t snapshot_mutex;
  SemaphoreHandle_t flash_write_mutex;
  SemaphoreHandle_t region_alloc_mutex;       // Serializes blank-region allocation
  uint32_t l0_cursor;                         // Next-fit start for L0 pages (region_alloc_mutex)
  SemaphoreHandle_t series_cache_mutex;       // Guards the series-ID cache (lock-free reads on dual-core would tear the 128-byte key)
  SemaphoreHandle_t type_cache_mutex;         // Guards the series type cache (read by queries, written by inserts)
  tsdb_page_cache_snapshot_t *active_batch;   // Compactor-owned batch; other tasks must never mutate it

  // Compaction claim set (prevents inserts into pages being compacted)
#define TSDB_COMPACTION_TASK_STACK_SIZE 6144
#define TSDB_MAX_COMPACTION_CLAIMED_PAGES 32
  uint32_t compaction_claimed_pages[TSDB_MAX_COMPACTION_CLAIMED_PAGES];
  size_t compaction_claimed_count;

  // On-demand compaction
  _Atomic TaskHandle_t compaction_task_handle;
  _Atomic bool compaction_in_progress;
  SemaphoreHandle_t compaction_done_sem;   // Signalled by compaction task before vTaskDelete
  _Atomic uint32_t compaction_generation;  // Incremented after each compaction run
  _Atomic uint32_t l0_page_count;          // Tracked atomically to avoid per-insert scan
  // Every stored record has its points in time order and a header that says
  // so. Records written now always do; false while some may be left from
  // earlier firmware (timeseries_record_order.h).
  _Atomic bool time_order_known;
  _Atomic bool time_order_tried;           // a maintenance run looked, since opening
  _Atomic uint8_t time_order_failures;     // of these runs; not counting want of room
#define TSDB_TIME_ORDER_MAX_FAILURES 3
  int64_t opened_at_us;                    // esp_timer time of a successful open
// Inserts do not start such a run sooner after opening: a node that sleeps
// between a few inserts would otherwise do it at every wake. Any other
// maintenance does it first.
#define TSDB_TIME_ORDER_DELAY_US (60 * 1000000LL)

  // Bounded L0 occupancy/time-range cache, guarded by flash_write_mutex. An entry goes
  // with its page (tsdb_forget_l0_usage()); collisions only cause another header scan.
#define TSDB_L0_USAGE_CACHE_SIZE 256
  struct {
    uint32_t offset, sequence, used;
    uint64_t min_time, max_time;
  } *l0_usage_cache; // Optional heap cache; NULL uses authoritative page scans.

  // Last used L0 page/offset
  bool last_l0_cache_valid;
  uint32_t last_l0_page_offset;
  uint32_t last_l0_used_offset;
  uint32_t last_l0_page_size;

#ifdef CONFIG_TIMESERIES_USE_SERIES_ID_CACHE
  // Series ID cache
  series_id_cache_entry_t *series_cache;
  uint32_t cache_access_counter;  // For LRU tracking
  #ifdef CONFIG_TIMESERIES_ENABLE_CACHE_STATS
  series_cache_stats_t cache_stats;
  #endif
#endif

  // Series type cache for query optimization (Phase 2)
  series_type_cache_entry_t *type_cache;
  size_t type_cache_size;

  // Incremented each time tsdb_compact_metadata_page moves a metadata page to
  // a new region. After that, page/entry offsets captured before the
  // compaction may name a retired page whose region can be reused. Protected
  // by flash_write_mutex, like every metadata writer.
  uint32_t metadata_page_gen;
  // Schema generation: incremented under flash_write_mutex by every operation
  // that removes metadata (measurement/field delete, clear_all). An insert
  // that decided from the series-id / measurement caches without holding the
  // mutex re-checks it under the mutex before each append, and restarts if it
  // moved, so its points are never written for a series a delete has removed.
  _Atomic uint32_t schema_gen;

  // Epoch-based reclamation of flash regions (timeseries_epoch.h). Slots are
  // internal DRAM (16 x 24 bytes); the retired-region table is PSRAM.
#define TSDB_EPOCH_SLOTS 16
  _Atomic uint32_t reclaim_epoch;
  struct {
    TaskHandle_t _Atomic owner;
    _Atomic uint32_t epoch;
    _Atomic bool idle;
    int64_t wait_until_us;  // of an insert (tsdb_insert_begin()); the owner's own
  } epoch_slots[TSDB_EPOCH_SLOTS];
  struct tsdb_retired_region {
    uint32_t offset, size, epoch;
  } *retired;  // guarded by snapshot_mutex
  size_t retired_count, retired_cap;

  // Pre-allocated write buffer for chunks
  uint8_t *write_buffer;
  size_t write_buffer_capacity;

  // Chunk size for large inserts (default 300)
  size_t chunk_size;

  // Free space and retention (timeseries_data.h), from Kconfig at init. A
  // zeroed database (built by hand in unit tests) has no reserves, bounds no
  // compaction by free space, and stops when full.
  struct {
    uint32_t insert_reserve;      // usable free bytes an L0 page must leave
    uint32_t maintenance_reserve; // usable free bytes compaction must leave
    uint32_t clear_free;          // background clearing below this usable free
    uint8_t max_usage_percent;    // background clearing above this usage (0 = off)
    bool drop_oldest;             // an insert without space drops the oldest data
  } space;
  _Atomic uint32_t usable_free;           // as of the last allocation or reclaim
  // Tasks that free space may use the reserves. Set only by the holder of the
  // maintenance slot, and by the holder of flash_write_mutex while it drops pages.
  _Atomic TaskHandle_t maintenance_exempt, clearing_exempt;
  uint8_t worn_sectors;                   // that cannot be erased, set aside until the next start
  _Atomic bool records_deleted;           // since deleted records were last reclaimed
  _Atomic uint32_t maintenance_waiters;   // tasks that wait for the maintenance slot
  _Atomic uint32_t space_waiters;         // inserts that need a page a compaction reads: it breaks off
  bool gave_way;                          // the last merge did; for the holder of the slot
  _Atomic uint32_t no_room_count;         // allocations refused for lack of free space

  // Measurement ID cache (avoids per-insert flash scan)
#define MEAS_ID_CACHE_SIZE 16
  meas_cache_entry_t *meas_cache; // heap-allocated array of MEAS_ID_CACHE_SIZE
  uint8_t meas_cache_next;        // round-robin eviction index

  // Application hooks (registered via timeseries_set_compaction_hooks /
  // timeseries_set_log_hook). Raw function-pointer types so this internal
  // header needn't pull in the public timeseries.h typedefs.
  void (*pre_compact_hook)(void);
  void (*post_compact_hook)(void);
  void (*log_hook)(int level, const char *message);

  // Why the last init attempt failed (timeseries_repair.h). Written only by
  // the task running init, under the lifecycle guard.
  tsdb_init_faults_t init_faults;
} timeseries_db_t;

typedef struct {
  uint8_t *data;
  size_t size;
  size_t capacity;
} CompressedBuffer;

typedef struct {
  CompressedBuffer *cb;
  size_t offset;
} DecoderContext;

/**
 * @brief Launch a one-shot compaction task (async).
 * Returns false if compaction is already in progress or task creation fails.
 */
bool tsdb_launch_compaction(timeseries_db_t *db);
size_t tsdb_count_l0_pages(timeseries_db_t *db);

#endif // TIMESERIES_INTERNAL_H
