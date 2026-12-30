/**
 * @file timeseries_clearing.c
 * @brief Making room on a full partition: what was written first goes first.
 *
 * Pages go whole: the highest level first, within a level the lowest number.
 * Inserts write to the newest page of level 0 only, and a compaction moves the
 * lowest numbers of a level up. So this is the order of writing: a value that was
 * replaced goes before the one that replaced it, and never shows again. It holds
 * only if a page rewritten within its level keeps its number (tsdb_check_numbers_kept()).
 *
 * The times in the points do not matter: a clock that is wrong, a forecast or a
 * logger that catches up changes nothing about what goes.
 *
 * A series can end in such a page: it has stopped, or writes rarely. Its newest
 * point is stored once more before the page goes, as an insert stores it: it counts
 * as written now. So no series loses the point that shows its latest value.
 *
 * Earlier firmware gave rewritten pages new numbers. Its pages, and those merged
 * from them, lack the mark TSDB_PAGE_IN_ORDER. While there are any, pages go by
 * the revision of their data, roughly: a merged record holds points of many
 * revisions, so two pages can each have replaced points of the other. A record in
 * another page that would show a replaced point therefore goes as well, and what
 * that one had replaced. This takes a look at every page, until the last one
 * without the mark is gone; so one look has to do for several pages.
 *
 * A step takes the write mutex and drops a page. It needs no space, except for the
 * last points. If there is no free sector at all, as earlier firmware could leave
 * it, they wait in memory until the page has gone. So the background task and an
 * insert that finds no space do the same, beside a running compaction: only pages
 * that one is reading have to stay.
 *
 * Every step ends with a page less, or recording would end on a full partition.
 * What cannot be read in several tries is taken for damaged and left out: a last
 * point, a record, a page. If memory is short, or the flash refuses a write, the
 * step is tried again a few times; then the page goes without a look at it.
 */
#include "esp_log.h"
#include "timeseries_compaction.h"
#include "timeseries_compaction_merge.h"
#include "timeseries_data.h"
#include "timeseries_epoch.h"
#include "timeseries_expiration.h"
#include "timeseries_flash_utils.h"
#include "timeseries_internal.h"
#include "timeseries_iterator.h"
#include "timeseries_metadata.h"
#include "timeseries_page_cache.h"
#include "timeseries_page_cache_snapshot.h"
#include "timeseries_points_iterator.h"
#include "timeseries_record_order.h"
#include "timeseries_revision.h"

#include <inttypes.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

static const char *TAG = "TSDB_CLEARING";

typedef struct {
  uint32_t offset, sequence, size;
  uint8_t level;
  uint64_t written;  // the revision of its data; only if not all pages have the mark
} old_page_t;

static bool read_flash(timeseries_db_t *db, uint32_t at, void *out, size_t size) {
  for (int attempt = 0; attempt < TSDB_READ_ATTEMPTS; attempt++)
    if (esp_partition_read(db->partition, at, out, size) == ESP_OK) return true;
  return false;
}

// The highest revision in a record: what it ends with. False if it cannot be
// read.
static bool record_revision(timeseries_db_t *db, uint32_t sequence, uint32_t data_offset,
                            const timeseries_field_data_header_t *r, uint64_t *revision) {
  *revision = tsdb_legacy_revision(sequence, data_offset);  // of a record that stores none
  if ((r->flags & TSDB_FIELDDATA_FLAG_REVISION) || r->record_length < sizeof(*revision)) return true;
  return read_flash(db, data_offset + r->record_length - sizeof(*revision), revision, sizeof(*revision));
}

// When the data of a page was written, roughly: the revision of its first
// record. A record with one point can be a last point that was stored once more;
// then a later one tells. UINT64_MAX (goes last) if the page has no record yet or
// cannot be read now, 0 if it is damaged.
static uint64_t page_written(timeseries_db_t *db, const old_page_t *page) {
  const uint32_t end = page->offset + page->size;
  uint64_t written = UINT64_MAX;
  for (uint32_t at = page->offset + sizeof(timeseries_page_header_t); at < end;) {
    timeseries_field_data_header_t r;
    if (sizeof(r) > end - at) break;
    if (!read_flash(db, at, &r, sizeof(r))) return UINT64_MAX;
    at += sizeof(r);
    if (r.record_count == UINT16_MAX || r.record_length > end - at) break;  // the end, or damaged from here on
    uint64_t revision;
    if (!record_revision(db, page->sequence, at, &r, &revision)) return UINT64_MAX;
    if (tsdb_revision_plausible(db, revision) && revision < written) written = revision;
    if (r.record_count > 1 || page->level == 0) break;
    at += r.record_length + ((r.flags & TSDB_FIELDDATA_FLAG_REVISION) ? sizeof(uint64_t) : 0);
  }
  return written != UINT64_MAX || page->level == 0 ? written : 0;
}

static int compare_order(const void *a, const void *b) {
  const old_page_t *x = a, *y = b;
  if (x->written != y->written) return x->written < y->written ? -1 : 1;
  if (x->level != y->level) return x->level > y->level ? -1 : 1;
  return x->sequence < y->sequence ? -1 : x->sequence > y->sequence;
}

static bool is_data_page(const timeseries_page_header_t *h) {
  return h->page_type == TIMESERIES_PAGE_TYPE_FIELD_DATA && h->page_state == TIMESERIES_PAGE_STATE_ACTIVE &&
         !tsdb_pagecache_is_placeholder(h);
}

// Inserts add to the newest page of level 0. The one that was it when a clearing
// began, and those created since, stay: `stay` is its number.
static bool page_stays(const old_page_t *page, uint32_t stay) { return page->level == 0 && page->sequence >= stay; }

// Whether all pages have the mark: then their order is certain (see above). Sets
// *stay if it is 0.
static bool all_pages_marked(timeseries_db_t *db, const tsdb_page_cache_snapshot_t *live, uint32_t *stay) {
  bool all = true;
  uint32_t newest0 = 0;
  for (size_t i = 0; i < live->count; i++) {
    const timeseries_page_header_t *h = &live->entries[i].header;
    if (!is_data_page(h)) continue;
    if (h->order_mark != TSDB_PAGE_IN_ORDER) all = false;
    if (h->field_data_level == 0 && h->sequence_num > newest0) newest0 = h->sequence_num;
  }
  if (!*stay) *stay = newest0 ? newest0 : atomic_load(&db->sequence_num) + 1;
  return all;
}

static old_page_t old_page(timeseries_db_t *db, const timeseries_cached_page_t *entry, bool all_marked, uint32_t stay) {
  const timeseries_page_header_t *h = &entry->header;
  old_page_t page = {entry->offset, h->sequence_num, h->page_size, h->field_data_level, 0};
  if (!all_marked) page.written = page_stays(&page, stay) ? UINT64_MAX : page_written(db, &page);
  return page;
}

// All field-data pages, the one written first in front, those that stay last.
static old_page_t *pages_by_age(timeseries_db_t *db, size_t *count, bool *all_marked, uint32_t *stay) {
  *count = 0;
  tsdb_page_cache_snapshot_t *live = tsdb_snapshot_acquire_current(db);
  if (!live) return NULL;
  *all_marked = all_pages_marked(db, live, stay);
  old_page_t *pages = malloc((live->count ? live->count : 1) * sizeof(*pages));
  for (size_t i = 0; pages && i < live->count; i++)
    if (is_data_page(&live->entries[i].header)) pages[(*count)++] = old_page(db, &live->entries[i], *all_marked, *stay);
  tsdb_snapshot_release(live);
  if (pages) qsort(pages, *count, sizeof(*pages), compare_order);
  return pages;
}

// ---------------------------------------------------------------------------
// What goes with a page, and what has to be kept
// ---------------------------------------------------------------------------

typedef struct {
  size_t records;          // that go
  uint64_t first, end;     // of these: oldest and newest point
  tsdb_record_ref_t last;  // the one with the newest point
  uint64_t end_before;     // the newest point of the others, 0 if there are none
  size_t newest;           // the one found last (gone_record_t), only if by_revision
  bool stays;              // whether there are other records
  uint64_t elsewhere;      // the newest point in these
} dropped_series_t;

typedef struct {
  tsdb_record_ref_t ref;
  uint64_t revision;  // the highest in it, 0 if not known: then it has replaced nothing
  size_t next;        // the one of the series found before it, or NO_RECORD
} gone_record_t;
#define NO_RECORD SIZE_MAX

typedef struct {
  unsigned char series_id[16];
  uint64_t time;
  timeseries_field_value_t value;
} last_point_t;

typedef struct {
  timeseries_db_t *db;
  const old_page_t *page;  // being visited
  dropped_series_t *series;
  size_t count, capacity, ending;  // ending: not known to go on after the page
  bool sorted;                     // the series, by ID
  size_t points;                   // in the pages that go
  bool by_revision;     // some pages lack the mark: look in all, for replaced records as well
  gone_record_t *gone;  // only then: the records in these pages, behind them those in other pages that go too
  size_t in_pages, gone_count, gone_capacity;
  size_t compared;      // so many of them have been compared with all others
  last_point_t *waiting;  // last points that there is no room for until a page has gone
  size_t waiting_count, waiting_capacity;
  size_t waiting_room;  // bytes: no more than the pages that go make room for
  bool failed;          // out of memory
} drop_t;

static bool grow(void **items, size_t count, size_t *capacity, size_t item) {
  if (count < *capacity) return true;
  const size_t more = *capacity ? *capacity * 2 : 32;
  void *grown = realloc(*items, more * item);
  if (!grown) return false;
  *items = grown;
  *capacity = more;
  return true;
}

static int compare_id(const void *a, const void *b) {
  const dropped_series_t *x = a, *y = b;
  return memcmp(x->last.header.series_id, y->last.header.series_id, sizeof(x->last.header.series_id));
}

static dropped_series_t *find_series(const drop_t *d, const unsigned char id[16]) {
  if (d->sorted) {
    dropped_series_t key;
    memcpy(key.last.header.series_id, id, sizeof(key.last.header.series_id));
    return bsearch(&key, d->series, d->count, sizeof(key), compare_id);
  }
  for (size_t i = 0; i < d->count; i++)
    if (!memcmp(d->series[i].last.header.series_id, id, 16)) return &d->series[i];
  return NULL;
}

// These return false to end the visit.
typedef bool (*record_visit_t)(drop_t *d, uint32_t record, const timeseries_field_data_header_t *r);

// Whether what it takes to look into a record can be allocated, roughly: the
// windows of the decoders, a copy of the record, up to 24 bytes for a point. If so,
// and it still cannot be read, the record is damaged.
static bool memory_for_look(const timeseries_field_data_header_t *r) {
  void *memory = malloc(48 * 1024u + r->record_length + r->record_count * 24u);
  free(memory);
  return memory != NULL;
}

// The times of the oldest and newest point; those in the header if the record
// is damaged. False if memory is short.
static bool record_times(timeseries_db_t *db, uint32_t data_offset, timeseries_field_data_header_t *r) {
  for (int attempt = 1;; attempt++) {
    uint64_t oldest, newest;
    if (tsdb_record_oldest_newest(db, data_offset, r, &oldest, &newest) != TSDB_RECORD_FAILED) {
      r->start_time = oldest;
      r->end_time = newest;
      return true;
    }
    if (attempt == TSDB_READ_ATTEMPTS) return memory_for_look(r);
  }
}

// Visits the live records of a page, with the times of their oldest and newest
// point. A page ends for this where it cannot be read.
static void visit_records(drop_t *d, const old_page_t *page, uint8_t *window, record_visit_t visit) {
  timeseries_db_t *db = d->db;
  d->page = page;
  timeseries_fielddata_iterator_t it;
  if (!timeseries_fielddata_iterator_init_window(db, page->offset, page->size, window, 4096, &it)) return;
  timeseries_field_data_header_t r;
  int failed_reads = 0;
  for (bool go_on = true; go_on && !d->failed;) {
    if (!timeseries_fielddata_iterator_next(&it, &r)) {
      if (!it.read_error || tsdb_stopped_at_malformed(db, page->offset, page->size, it.current_record_offset)) break;
      if (++failed_reads == TSDB_READ_ATTEMPTS) {
        ESP_LOGW(TAG, "Page @0x%08" PRIx32 " cannot be read from +0x%" PRIx32 " on", page->offset,
                 it.current_record_offset);
        break;
      }
      // Once more from the same record, but only its header: what cannot be read
      // may be the values of one record.
      it.window_capacity = sizeof(r);
      it.page_buf_size = 0;
      it.read_error = false;
      it.valid = true;
      continue;
    }
    failed_reads = 0;
    if (!(r.flags & TSDB_FIELDDATA_FLAG_DELETED) || !r.record_count) continue;  // bit cleared = deleted
    if (record_times(db, page->offset + it.current_record_offset + sizeof(r), &r))
      go_on = visit(d, it.current_record_offset, &r);
    else
      d->failed = true;
  }
  timeseries_fielddata_iterator_deinit(&it);
}

// False if the revision is not known: the record is damaged, or cannot be read.
static bool known_revision(drop_t *d, uint32_t record, const timeseries_field_data_header_t *r, uint64_t *revision) {
  return record_revision(d->db, d->page->sequence, d->page->offset + record + sizeof(*r), r, revision) &&
         tsdb_revision_plausible(d->db, *revision);
}

// False if the record is damaged, or memory is short (d->failed).
static bool read_versions(drop_t *d, const tsdb_record_ref_t *ref, tsdb_point_versions_t *versions) {
  const uint32_t data_offset = ref->page_offset + ref->record_offset + sizeof(ref->header);
  for (int attempt = 1; attempt <= TSDB_READ_ATTEMPTS; attempt++) {
    const tsdb_record_order_t result =
        tsdb_point_versions_read(d->db, ref->page_sequence, data_offset, &ref->header, versions);
    if (result != TSDB_RECORD_FAILED) return result == TSDB_RECORD_ORDERED;
  }
  if (!memory_for_look(&ref->header)) d->failed = true;
  return false;
}

static bool one_revision(const timeseries_field_data_header_t *r) {
  return (r->flags & (TSDB_FIELDDATA_FLAG_REVISION | TSDB_FIELDDATA_FLAG_REVISION_VECTOR)) != 0;
}

// The revision of the record's newest point.
static uint64_t end_revision(drop_t *d, const gone_record_t *record) {
  if (one_revision(&record->ref.header) || !record->revision) return record->revision;
  tsdb_point_versions_t v;
  if (!read_versions(d, &record->ref, &v)) return 0;
  const uint64_t revision = v.revisions ? v.revisions[v.count - 1] : v.highest;
  tsdb_point_versions_free(&v);
  return revision;
}

// Whether a record that stays would show a point that one of those that go has
// replaced.
static bool would_show(drop_t *d, const dropped_series_t *s, const gone_record_t *other) {
  const timeseries_field_data_header_t *r = &other->ref.header;
  tsdb_point_versions_t mine = {0};
  bool shows = false;
  for (size_t i = s->newest; !shows && !d->failed && i != NO_RECORD && i >= d->compared; i = d->gone[i].next) {
    const gone_record_t *gone = &d->gone[i];
    if (r->start_time > gone->ref.header.end_time || r->end_time < gone->ref.header.start_time) continue;
    // Most often all of it is newer.
    if (one_revision(r) && other->revision > gone->revision) continue;
    if (!mine.times && !read_versions(d, &other->ref, &mine)) break;  // damaged: it shows nothing
    if (mine.lowest > gone->revision) continue;
    tsdb_point_versions_t its;
    if (!read_versions(d, &gone->ref, &its)) continue;
    shows = tsdb_point_versions_would_show(&mine, &its);
    tsdb_point_versions_free(&its);
  }
  tsdb_point_versions_free(&mine);
  return shows;
}

// Adds a record to those that go.
static void record_goes(drop_t *d, dropped_series_t *s, const gone_record_t *record) {
  const timeseries_field_data_header_t *r = &record->ref.header;
  if (d->by_revision) {
    if (!grow((void **)&d->gone, d->gone_count, &d->gone_capacity, sizeof(*d->gone))) {
      d->failed = true;
      return;
    }
    d->gone[d->gone_count] = *record;
    d->gone[d->gone_count].next = s->newest;
  }
  bool last = r->end_time > s->end;
  if (r->end_time == s->end) {
    // The same point twice: the one that was current. In marked pages that is the
    // one found later.
    last = true;
    for (size_t i = s->newest; d->by_revision && last && i != NO_RECORD; i = d->gone[i].next)
      if (d->gone[i].ref.header.end_time == s->end)
        last = end_revision(d, &d->gone[i]) <= end_revision(d, record);
  }
  if (r->start_time < s->first) s->first = r->start_time;
  const uint64_t other = last ? s->end : r->end_time;
  if (s->records++ > 0 && other > s->end_before) s->end_before = other;
  if (last) {
    s->end = r->end_time;
    s->last = record->ref;
  }
  if (d->by_revision) s->newest = d->gone_count++;
}

static gone_record_t found_record(drop_t *d, uint32_t record, const timeseries_field_data_header_t *r) {
  gone_record_t found = {.ref = {.page_offset = d->page->offset, .page_sequence = d->page->sequence,
                                 .record_offset = record, .header = *r}};
  if (d->by_revision && !known_revision(d, record, r, &found.revision)) found.revision = 0;
  return found;
}

static bool visit_dropped(drop_t *d, uint32_t record, const timeseries_field_data_header_t *r) {
  d->points += r->record_count;
  const gone_record_t found = found_record(d, record, r);
  dropped_series_t *s = find_series(d, r->series_id);
  if (!s) {
    if (!grow((void **)&d->series, d->count, &d->capacity, sizeof(*d->series))) {
      d->failed = true;
      return false;
    }
    s = &d->series[d->count++];
    *s = (dropped_series_t){.first = r->start_time, .end = r->end_time, .last = found.ref, .newest = NO_RECORD};
  }
  record_goes(d, s, &found);
  return true;
}

static bool goes_already(const drop_t *d, const dropped_series_t *s, uint32_t record) {
  for (size_t i = s->newest; i != NO_RECORD && i >= d->in_pages; i = d->gone[i].next)
    if (d->gone[i].ref.page_offset == d->page->offset && d->gone[i].ref.record_offset == record) return true;
  return false;
}

static bool visit_other(drop_t *d, uint32_t record, const timeseries_field_data_header_t *r) {
  dropped_series_t *s = find_series(d, r->series_id);
  if (!s) return true;
  if (d->by_revision) {
    if (goes_already(d, s, record)) return true;
    if (r->start_time <= s->end && r->end_time >= s->first) {
      const gone_record_t found = found_record(d, record, r);
      if (found.revision && would_show(d, s, &found)) {
        record_goes(d, s, &found);
        return true;
      }
    }
  }
  // It goes on with the same time as well: then the value there is the newer one.
  const bool went_on = s->stays && s->elsewhere >= s->end;
  if (!s->stays || r->end_time > s->elsewhere) s->elsewhere = r->end_time;
  s->stays = true;
  if (!went_on && s->elsewhere >= s->end) d->ending--;
  return d->by_revision || d->ending > 0;
}

// Finds what goes with the first n pages and which series end with them. Most
// series go on in the pages written last, so few pages are read, unless one has
// stopped.
static bool look_around(drop_t *d, const old_page_t *pages, size_t count, size_t n) {
  uint8_t *window = malloc(4096);
  if (!window) return false;
  for (size_t i = 0; i < n && !d->failed; i++) visit_records(d, &pages[i], window, visit_dropped);
  if (d->count) qsort(d->series, d->count, sizeof(*d->series), compare_id);
  d->sorted = d->count > 0;
  d->in_pages = d->gone_count;
  // Once more for each record found, as that may have replaced others. They are
  // most often in pages that come later in the same look: older ones.
  size_t found;
  do {
    found = d->gone_count;
    d->ending = d->count;
    for (size_t i = 0; i < d->count; i++) d->series[i].stays = false;
    for (size_t i = count; i-- > n && !d->failed && (d->by_revision || d->ending);)
      visit_records(d, &pages[i], window, visit_other);
    d->compared = found;
  } while (!d->failed && d->gone_count > found);
  free(window);
  return !d->failed;
}

// ---------------------------------------------------------------------------
// Dropping
// ---------------------------------------------------------------------------

// ONLY_MOVED: the page held nothing but last points, which are in another one now.
// DROP_FAILED: memory is short, or the last points cannot be written.
typedef enum { DROPPED, ONLY_MOVED, NONE_LEFT, IN_USE, DROP_FAILED } drop_result_t;

static bool compaction_reads(const timeseries_db_t *db, uint32_t page_offset) {
  for (size_t i = 0; i < db->compaction_claimed_count; i++)
    if (db->compaction_claimed_pages[i] == page_offset) return true;
  return false;
}

// The newest point of a record, but none before `from`. Of a damaged one, the
// newest that can be read. False if there is none, or memory is short (*failed).
static bool read_last_point(timeseries_db_t *db, const tsdb_record_ref_t *ref, uint64_t from, uint64_t *time,
                            timeseries_field_value_t *value, bool *failed) {
  const timeseries_field_data_header_t *h = &ref->header;
  const uint32_t data_offset = ref->page_offset + ref->record_offset + sizeof(*h);
  bool found = false, short_of_memory = false;
  timeseries_points_iterator_t *it = malloc(sizeof(*it));
  for (int attempt = 0; it && !found && attempt < TSDB_READ_ATTEMPTS; attempt++) {
    // Without metadata nobody can ask for the series.
    const tsdb_series_type_status_t known = tsdb_lookup_series_type_status(db, h->series_id, &value->type);
    if (known == TSDB_SERIES_TYPE_ABSENT) break;
    memset(it, 0, sizeof(*it));
    if (known != TSDB_SERIES_TYPE_FOUND ||
        !timeseries_points_iterator_init_range(db, data_offset, h->record_length, h->record_count, value->type,
                                               h->flags, it, from, h->end_time))
      continue;
    uint64_t t;
    timeseries_field_value_t v;
    while (timeseries_points_iterator_next_timestamp(it, &t) && timeseries_points_iterator_next_value(it, &v)) {
      if (found && value->type == TIMESERIES_FIELD_TYPE_STRING) free(value->data.string_val.str);
      *value = v;
      *time = t;
      found = true;
    }
    // Then the points behind this one are not damaged.
    short_of_memory = it->out_of_memory;
    if (short_of_memory && found) {
      if (value->type == TIMESERIES_FIELD_TYPE_STRING) free(value->data.string_val.str);
      found = false;
    }
    timeseries_points_iterator_deinit(it);
  }
  *failed = !it || (!found && (short_of_memory || !memory_for_look(h)));
  free(it);
  return found;
}

// Stores the newest point of each series that ends with the pages once more. If
// that fails, the next step goes on from there: those stored are found again.
// *only_these: the pages held nothing else.
static bool keep_last_points(timeseries_db_t *db, drop_t *d, bool *only_these) {
  size_t stored = 0;
  for (size_t i = 0; i < d->count; i++) {
    const dropped_series_t *s = &d->series[i];
    if (s->stays && s->elsewhere >= s->end) continue;
    // Of a damaged record, a point in front of the last one has to do. But there
    // may be a newer version of it, up to where other records end.
    const uint64_t others = s->stays && s->elsewhere > s->end_before ? s->elsewhere : s->end_before;
    uint64_t time;
    timeseries_field_value_t value;
    bool failed;
    if (!read_last_point(db, &s->last, others < s->end ? others + 1 : s->end, &time, &value, &failed)) {
      if (failed) return false;
      ESP_LOGW(TAG, "No last point can be read from the record @0x%08" PRIx32 "; it goes with its page",
               s->last.page_offset + s->last.record_offset);
      continue;
    }
    const bool ok = !d->waiting_count && tsdb_append_point_locked(db, s->last.header.series_id, time, &value);
    const bool text = value.type == TIMESERIES_FIELD_TYPE_STRING;
    if (!ok && (d->waiting_count || !tsdb_insert_page_fits(db, true, false))) {
      const size_t bytes = sizeof(*d->waiting) + (text ? value.data.string_val.length : 0);
      if (bytes > d->waiting_room) {
        ESP_LOGE(TAG, "No room for the last point of a series; it goes with its page");
        if (text) free(value.data.string_val.str);
        continue;
      }
      if (grow((void **)&d->waiting, d->waiting_count, &d->waiting_capacity, sizeof(*d->waiting))) {
        last_point_t *point = &d->waiting[d->waiting_count++];
        memcpy(point->series_id, s->last.header.series_id, sizeof(point->series_id));
        point->time = time;
        point->value = value;
        d->waiting_room -= bytes;
        stored++;
        continue;
      }
    }
    if (text) free(value.data.string_val.str);
    if (!ok) return false;
    stored++;
  }
  if (stored) ESP_LOGI(TAG, "Stored the last point of %zu series again", stored);
  *only_these = stored && stored == d->points && d->gone_count == d->in_pages;
  return true;
}

// False if memory is short. If the page cannot be marked on the flash it goes all
// the same: its space is erased when it is used again. (A restart before that
// brings it back, as the page to go first.)
static bool retire_page(timeseries_db_t *db, const old_page_t *page) {
  bool marked = false;
  for (int attempt = 0; !marked && attempt < TSDB_WRITE_ATTEMPTS; attempt++)
    marked = tsdb_flash_write_byte(db->partition, page->offset + offsetof(timeseries_page_header_t, page_state),
                                   TIMESERIES_PAGE_STATE_OBSOLETE) == ESP_OK;
  if (!marked) ESP_LOGE(TAG, "Page @0x%08" PRIx32 " cannot be marked on the flash", page->offset);
  if (db->last_l0_cache_valid && db->last_l0_page_offset == page->offset) db->last_l0_cache_valid = false;
  if (!tsdb_pagecache_remove_entry(db, page->offset)) return false;
  if (page->level == 0) {
    atomic_fetch_sub(&db->l0_page_count, 1);
    tsdb_forget_l0_usage(db, page->offset);
  }
  ESP_LOGI(TAG, "Dropped the page written first, @0x%08" PRIx32 " (%" PRIu32 " KiB, level %u)", page->offset,
           page->size / 1024, page->level);
  return true;
}

// So long a step waits for them, holding the write mutex.
#define TSDB_READERS_LEAVE_MS 1000

// Stores the points that waited until a page has gone, from *next on.
static void store_waiting(timeseries_db_t *db, const drop_t *d, size_t *next) {
  // The space is free when all have left that may still read the page.
  tsdb_epoch_quiesce(db);
  (void)tsdb_epoch_synchronize(db, TSDB_READERS_LEAVE_MS);
  while (*next < d->waiting_count &&
         tsdb_append_point_locked(db, d->waiting[*next].series_id, d->waiting[*next].time, &d->waiting[*next].value))
    (*next)++;
}

// Drops the first n pages.
static drop_result_t drop_pages(timeseries_db_t *db, const old_page_t *pages, size_t n, drop_t *d) {
  // What a compaction has read already it would write again.
  for (size_t i = d->in_pages; i < d->gone_count; i++)
    if (compaction_reads(db, d->gone[i].ref.page_offset)) return IN_USE;
  bool only_moved = false;
  if (!keep_last_points(db, d, &only_moved)) return DROP_FAILED;
  // Points that wait need the space of the page at once, so nobody may be reading
  // it. What begins now takes the write mutex before it reads points.
  if (d->waiting_count && !tsdb_epoch_synchronize(db, TSDB_READERS_LEAVE_MS)) return IN_USE;
  // Before the pages, and the one found last first: after a power cut in between,
  // what is left of them is found again in the same way.
  for (size_t i = d->gone_count; i-- > d->in_pages;) {
    const tsdb_record_ref_t *ref = &d->gone[i].ref;
    bool deleted = false;
    for (int attempt = 0; !deleted && attempt < TSDB_WRITE_ATTEMPTS; attempt++) deleted = tsdb_soft_delete_record(db, ref);
    if (!deleted)
      ESP_LOGE(TAG, "A replaced record @0x%08" PRIx32 " cannot be deleted", ref->page_offset + ref->record_offset);
    atomic_store(&db->records_deleted, true);
  }
  size_t next = 0;
  for (size_t i = 0; i < n; i++) {
    if (!retire_page(db, &pages[i])) return DROP_FAILED;
    if (next < d->waiting_count) store_waiting(db, d, &next);
  }
  if (next < d->waiting_count)
    ESP_LOGE(TAG, "The last points of %zu series cannot be stored again", d->waiting_count - next);
  return only_moved ? ONLY_MOVED : DROPPED;
}

// Drops the page written first or, if that takes a look at all, up to max_pages
// until `bytes` are free. *stay: see page_stays(). Caller holds
// flash_write_mutex: nothing is written, deleted or replaced by a compaction
// meanwhile, so what is found in the other pages is what the partition holds.
static drop_result_t drop_first_locked(timeseries_db_t *db, uint32_t bytes, size_t max_pages, uint32_t *stay,
                                       size_t *dropped) {
  size_t count = 0, n = 0;
  bool all_marked = true;
  old_page_t *pages = pages_by_age(db, &count, &all_marked, stay);
  if (!pages) return DROP_FAILED;
  if (all_marked) max_pages = 1;
  // A running compaction will give up the pages it reads.
  drop_result_t result = db->compaction_claimed_count ? IN_USE : NONE_LEFT;
  uint32_t size = 0;
  for (; n < max_pages && n < count && size < bytes; n++) {
    if (page_stays(&pages[n], *stay)) break;
    if (compaction_reads(db, pages[n].offset)) {
      result = IN_USE;
      break;
    }
    size += pages[n].size;
  }
  if (n) {
    drop_t d = {.db = db, .by_revision = !all_marked, .waiting_room = size};
    result = look_around(&d, pages, count, n) ? drop_pages(db, pages, n, &d) : DROP_FAILED;
    for (size_t i = 0; i < d.waiting_count; i++)
      if (d.waiting[i].value.type == TIMESERIES_FIELD_TYPE_STRING) free(d.waiting[i].value.data.string_val.str);
    free(d.waiting);
    free(d.series);
    free(d.gone);
  }
  free(pages);
  *dropped = result == DROPPED ? n : 0;
  return result;
}

// The same without memory, and without a look at the page: its last points are
// lost, and what it had replaced can show again. Caller holds flash_write_mutex.
static drop_result_t drop_first_unseen(timeseries_db_t *db, uint32_t *stay, size_t *dropped) {
  tsdb_page_cache_snapshot_t *live = tsdb_snapshot_acquire_current(db);
  if (!live) return DROP_FAILED;
  const bool all_marked = all_pages_marked(db, live, stay);
  old_page_t first = {0};
  bool found = false;
  for (size_t i = 0; i < live->count; i++) {
    if (!is_data_page(&live->entries[i].header)) continue;
    const old_page_t page = old_page(db, &live->entries[i], all_marked, *stay);
    if (page_stays(&page, *stay) || compaction_reads(db, page.offset)) continue;
    if (!found || compare_order(&page, &first) < 0) first = page;
    found = true;
  }
  tsdb_snapshot_release(live);
  if (!found) return db->compaction_claimed_count ? IN_USE : NONE_LEFT;
  ESP_LOGE(TAG, "Page @0x%08" PRIx32 " goes without its last points", first.offset);
  if (!retire_page(db, &first)) return DROP_FAILED;
  *dropped = 1;
  return DROPPED;
}

// Of a step that fails, before the page goes unseen.
#define TSDB_DROP_ATTEMPTS 3

bool tsdb_drop_oldest(timeseries_db_t *db, uint32_t goal, size_t max_pages, size_t *dropped, bool *in_use) {
  if (dropped) *dropped = 0;
  if (in_use) *in_use = false;
  if (!db || !db->partition) return false;
  size_t done = 0;
  uint32_t stay = 0;
  int failed = 0;
  // Others make room as well, so look again after each step.
  uint32_t usable;
  for (bool first = true; done < max_pages && (usable = tsdb_usable_free_after_readers(db)) < goal; first = false) {
    // An insert that waits for the mutex would not get it otherwise. Memory may come back.
    if (!first) vTaskDelay(failed ? pdMS_TO_TICKS(50) : 1);
    if (db->flash_write_mutex) tsdb_write_lock(db);
    // What the step writes may use the free-space reserves.
    atomic_store(&db->clearing_exempt, xTaskGetCurrentTaskHandle());
    size_t n = 0;
    const drop_result_t r = failed < TSDB_DROP_ATTEMPTS
                                ? drop_first_locked(db, goal - usable, max_pages - done, &stay, &n)
                                : drop_first_unseen(db, &stay, &n);
    atomic_store(&db->clearing_exempt, (TaskHandle_t)NULL);
    if (db->flash_write_mutex) xSemaphoreGive(db->flash_write_mutex);
    if (r == IN_USE && in_use) *in_use = true;
    done += n;
    failed = r == DROP_FAILED ? failed + 1 : 0;
    if (r == NONE_LEFT || r == IN_USE || failed > TSDB_DROP_ATTEMPTS) break;
  }
  tsdb_epoch_quiesce(db);
  if (dropped) *dropped = done;
  return done == max_pages || tsdb_usable_free_after_readers(db) >= goal;
}

bool tsdb_drop_oldest_page_held(timeseries_db_t *db, bool *dropped) {
  size_t n = 0;
  const bool ok = tsdb_drop_oldest(db, UINT32_MAX, 1, &n, NULL);
  if (dropped) *dropped = n > 0;
  return ok;
}

// ---------------------------------------------------------------------------
// In the background, before inserts need the space
// ---------------------------------------------------------------------------

// Cleared beyond what is asked for, so that this does not run for every page.
#define TSDB_CLEAR_STEP (64 * 1024u)

bool tsdb_clear_space_needed(timeseries_db_t *db) {
  if (!db || !db->partition || !db->space.drop_oldest) return false;
  if (db->space.clear_free && atomic_load(&db->usable_free) < db->space.clear_free) return true;
  return db->space.max_usage_percent && (uint64_t)tsdb_pagecache_get_total_active_size(db) * 100 >
                                            (uint64_t)db->partition->size * db->space.max_usage_percent;
}

// The usable free space to reach, 0 if there is enough.
static uint64_t clear_space_goal(timeseries_db_t *db) {
  const uint32_t usable = tsdb_usable_free_after_readers(db);
  uint64_t goal = usable < db->space.clear_free ? db->space.clear_free : 0;
  if (db->space.max_usage_percent) {
    const uint64_t used = tsdb_pagecache_get_total_active_size(db);
    const uint64_t limit = (uint64_t)db->partition->size * db->space.max_usage_percent / 100;
    if (used > limit && usable + (used - limit) > goal) goal = usable + (used - limit);
  }
  return goal;
}

bool tsdb_clear_space_held(timeseries_db_t *db) {
  if (!db || !db->partition || !db->space.drop_oldest) return true;
  uint64_t goal = clear_space_goal(db);
  if (!goal) return true;
  // Deleted records first: reclaiming them loses no data.
  if (atomic_exchange(&db->records_deleted, false)) {
    uint32_t reclaimed = 0;
    (void)tsdb_reclaim_deleted_held(db, true, &reclaimed);
    if (reclaimed) {
      tsdb_epoch_quiesce(db);
      goal = clear_space_goal(db);
      if (!goal) return true;
    }
  }
  const uint32_t step = db->partition->size / 64;
  goal += step < TSDB_CLEAR_STEP ? step : TSDB_CLEAR_STEP;
  if (goal > db->partition->size) goal = db->partition->size;
  (void)tsdb_drop_oldest(db, (uint32_t)goal, SIZE_MAX, NULL, NULL);
  tsdb_usable_free(db);
  return !clear_space_goal(db);
}
