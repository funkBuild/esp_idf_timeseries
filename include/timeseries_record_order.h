#pragma once
#include "timeseries_internal.h"
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/*
 * Time order inside a stored record.
 *
 * Every record written since the write revision exists has its points in
 * ascending time order, each time once, and a header that names the first and
 * the last of them. Records of earlier firmware need not:
 *  - an insert stored its points in the order given;
 *  - the compaction above level 0 joined the records of a series one after the
 *    other, oldest page first, without comparing their times. Late or repeated
 *    points then follow newer ones, and the header names the first and last
 *    point of the record, not the earliest and latest.
 * A page rewrite copies such a record as it is and gives it a (scalar) write
 * revision, so the flags do not tell. Only a revision vector does: the merge
 * that writes one has compared the points.
 *
 * Readers handle these records with tsdb_record_spans() and the points
 * iterator, which returns the points of any record in time order. Of two
 * points of one record at the same time, the later one was written later.
 */

/* Whether the header can be taken at its word without reading the record. */
static inline bool tsdb_record_header_reliable(const timeseries_field_data_header_t *h) {
  return h->start_time <= h->end_time &&
         (h->record_count <= 1 ||
          !(h->flags & (TSDB_FIELDDATA_FLAG_REVISION | TSDB_FIELDDATA_FLAG_REVISION_VECTOR)));
}
/* The same with what is known of the whole database (db->time_order_known).
 * Hold flash_write_mutex from this call until the records are found. */
static inline bool tsdb_record_times_reliable(const timeseries_db_t *db, const timeseries_field_data_header_t *h) {
  return tsdb_record_header_reliable(h) ||
         (h->start_time <= h->end_time && atomic_load(&((timeseries_db_t *)db)->time_order_known));
}

/* A part of a record's points: all those with first <= time <= last. */
typedef struct {
  uint64_t first, last;
  uint16_t points;  // different times in it
} tsdb_record_span_t;

/* Most points in one span of a record that is not in time order: 4 KB of
 * times and values once opened. */
#define TSDB_RECORD_SPAN_POINTS 256

typedef enum {
  TSDB_RECORD_ORDERED,     // in time order, header right; *spans is one span
  TSDB_RECORD_UNORDERED,   // not so; *spans covers its points
  TSDB_RECORD_UNREADABLE,  // its timestamps cannot be decoded
  TSDB_RECORD_FAILED,      // out of memory, or the flash could not be read
} tsdb_record_order_t;

/**
 * @brief Read the timestamps of a record and divide its points into spans of
 *        time that do not overlap, in ascending order.
 *
 * A record in time order is one span. Any other is divided into spans of at
 * most TSDB_RECORD_SPAN_POINTS points, and at a gap wider than half of the time
 * it covers (points stored before the clock was set). Merging the spans like
 * separate records keeps each open for a short time only.
 *
 * @param data_offset  Of the column header, behind the record header.
 * @param spans        Heap array for the caller to free; NULL unless ORDERED or
 *                     UNORDERED.
 */
tsdb_record_order_t tsdb_record_spans(timeseries_db_t *db, uint32_t data_offset,
                                      const timeseries_field_data_header_t *header, tsdb_record_span_t **spans,
                                      size_t *count);

/**
 * @brief The times of a record's oldest and newest point. If they cannot be
 *        told (UNREADABLE or FAILED), those in its header.
 */
tsdb_record_order_t tsdb_record_oldest_newest(timeseries_db_t *db, uint32_t data_offset,
                                              const timeseries_field_data_header_t *header, uint64_t *oldest,
                                              uint64_t *newest);

/* The points of a record in time order, and which version of its point each is. */
typedef struct {
  uint64_t *times;
  uint64_t *revisions;       // of each point; NULL if they are not told apart
  uint64_t lowest, highest;  // of the revisions
  size_t count;
} tsdb_point_versions_t;

/**
 * @brief Read them. The caller frees them (tsdb_point_versions_free()).
 *
 * @param sequence  Number of the page: tells the revision of a record that stores none.
 * @return ORDERED, UNREADABLE if the record is damaged, FAILED if memory is short
 *         or the flash could not be read (or the revisions, for whatever reason).
 */
tsdb_record_order_t tsdb_point_versions_read(timeseries_db_t *db, uint32_t sequence, uint32_t data_offset,
                                             const timeseries_field_data_header_t *header,
                                             tsdb_point_versions_t *versions);
void tsdb_point_versions_free(tsdb_point_versions_t *versions);

/**
 * @brief Whether `other` has a point at the same time as one of `gone` that is not
 *        newer than it: that one would show once `gone` is deleted.
 */
bool tsdb_point_versions_would_show(const tsdb_point_versions_t *other, const tsdb_point_versions_t *gone);

/**
 * @brief Rewrite the records that are not in time order, so that every reader
 *        (also earlier firmware) can rely on the headers: compaction, clearing
 *        old data by age, and queries, which then need not read timestamps
 *        first. Sets db->time_order_known when none is left.
 *
 * Reads the timestamps of the records in doubt, once per start, without a
 * lock. A page with a record out of order is merged into a new one, as in a
 * compaction, so at most one page is stored twice at a time and a reset leaves
 * either the old or the new one. A page that finds no room is left for the next
 * maintenance; until then queries, compaction and expiration look for
 * themselves. So they do for good after TSDB_TIME_ORDER_MAX_FAILURES failures.
 *
 * The caller holds the maintenance slot (compaction_in_progress).
 */
void tsdb_restore_time_order_held(timeseries_db_t *db);
/* Whether an insert should start a run: none was tried since the database was
 * opened, a while ago. */
bool tsdb_time_order_run_due(timeseries_db_t *db);
