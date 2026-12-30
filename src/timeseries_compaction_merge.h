#pragma once
#include "timeseries_compaction.h"

/* Merges the points of the pages from min_ts on. Caller owns source-page claims
 * and the private cache batch. Failure leaves
 * source retirement to the caller; partial output is aborted here. */
bool tsdb_compact_stream_records(timeseries_db_t *db, const tsdb_level_page_t *pages,
                                size_t page_count, uint8_t to_level, uint64_t min_ts,
                                tsdb_page_cache_snapshot_t *batch);

/* One live field-data record, as expiration or clearing found it. */
typedef struct {
  uint32_t page_offset;    // page start in the partition
  uint32_t page_sequence;  // detects page replacement at the same offset
  uint32_t record_offset;  // record header, relative to the page start
  timeseries_field_data_header_t header;
} tsdb_record_ref_t;

/* Soft-deletes the record. Caller holds flash_write_mutex. False if another one
 * is there now, or it cannot be written. */
bool tsdb_soft_delete_record(timeseries_db_t *db, const tsdb_record_ref_t *ref);

/* How often something is read that fails before it is taken for damaged. */
#define TSDB_READ_ATTEMPTS 3
