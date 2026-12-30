#include "timeseries_epoch.h"
#include "timeseries_query.h"
#include "timeseries_data.h"
#include "timeseries_id_list.h"
#include "timeseries_iterator.h"
#include "timeseries_metadata.h"
#include "timeseries_multi_series_iterator.h"
#include "timeseries_page_cache.h"
#include "timeseries_page_cache_snapshot.h"
#include "timeseries_points_iterator.h"
#include "timeseries_record_order.h"
#include "timeseries_string_list.h"

#include "esp_log.h"

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static const char *TAG = "timeseries_query";

/* Rows allocated up front for a roll-up (24 bytes each with one field). */
#define QUERY_ROLLUP_INITIAL_ROWS 256

// Snapshots own headers, not flash bytes. Hold flash_write_mutex until the
// series, their types and their records are known, so that one state of the
// database is queried. The records themselves are read while the result is
// built, without the mutex: a stored record's points never change. A query can
// read for a long time, and an insert on a full partition cannot wait for it. So
// between two records it holds no page (timeseries_epoch.h). If the page of the
// next record is gone, because it was dropped or merged into another one, the
// records are listed again and the query goes on behind the last point it has.
typedef struct {
  timeseries_db_t *db;
  bool held;
} query_read_guard_t;

static void query_read_unlock(query_read_guard_t *guard) {
  if (!guard->held) return;
  guard->held = false;
  if (guard->db->flash_write_mutex) xSemaphoreGive(guard->db->flash_write_mutex);
}

/* Very small 32-bit FNV-1a hash for 16-byte IDs – good enough
   for < 2 k entries and has no multiplier overflow on 32-bit MCUs. */
static inline uint32_t hash_series_id16(const uint8_t id[16]) {
  uint32_t h = 2166136261u;
  for (int i = 0; i < 16; ++i) {
    h ^= id[i];
    h *= 16777619u;
  }
  return h;
}

static size_t next_pow2(size_t n) {
  if (n < 2)
    return 2;
  --n;
  n |= n >> 1;
  n |= n >> 2;
  n |= n >> 4;
  n |= n >> 8;
  n |= n >> 16;
  return n + 1;
}

/* --------------------------------------------------------------------- */
/* Build the table from every (field × series) once, before page scan.   */
/* Returns true on success; false = OOM.                                 */
static bool series_lookup_build(field_info_t *fields, size_t num_fields,
                                series_lookup_t *tbl_out) {
  /* 1. Count series */
  size_t total = 0;
  for (size_t f = 0; f < num_fields; ++f)
    total += fields[f].num_series;

  /* 2. Allocate a table at ≤50 % load factor, power-of-two size   */
  size_t cap = next_pow2(total * 2);
  series_lookup_entry_t *ent = calloc(cap, sizeof(*ent));
  if (!ent)
    return false;

  tbl_out->entries = ent;
  tbl_out->capacity = cap;

  /* 3. Insert */
  for (size_t f = 0; f < num_fields; ++f)
    for (size_t s = 0; s < fields[f].num_series; ++s) {
      series_record_list_t *srl = &fields[f].series_lists[s];
      const uint8_t *id = srl->series_id.bytes;
      uint32_t h = hash_series_id16(id);
      size_t idx = h & (cap - 1);

      while (ent[idx].used) /* linear probe */
        idx = (idx + 1) & (cap - 1);

      memcpy(ent[idx].id.bytes, id, 16);
      ent[idx].srl = srl;
      ent[idx].used = true;
    }
  return true;
}

static inline series_record_list_t *
series_lookup_find(const series_lookup_t *tbl, const uint8_t id[16]) {
  size_t cap = tbl->capacity;
  size_t idx = hash_series_id16(id) & (cap - 1);

  while (tbl->entries[idx].used) {
    if (memcmp(tbl->entries[idx].id.bytes, id, 16) == 0)
      return tbl->entries[idx].srl; /* hit */
    idx = (idx + 1) & (cap - 1);
  }
  return NULL; /* miss */
}

static void series_lookup_free(series_lookup_t *tbl) {
  free(tbl->entries);
  tbl->entries = NULL;
  tbl->capacity = 0;
}

/**
 * @brief Our single function that will read data for multiple fields (and
 *        their series lists) in one pass.
 */
static size_t fetch_series_data(timeseries_db_t *db, field_info_t *fields_array,
                                size_t num_fields,
                                const timeseries_query_t *query,
                                timeseries_query_result_t *result, bool *out_ok,
                                query_read_guard_t *guard);

/**
 * @brief Combine two series ID lists by intersecting them, storing the result
 *        in \p out_list.
 *
 * @param[in,out] out_list  The resulting intersection is stored here.
 * @param[in]     new_list  The list to intersect with \p out_list.
 */
static bool
intersect_series_id_lists(timeseries_series_id_list_t *out_list,
                          const timeseries_series_id_list_t *new_list);

static void free_record_array(series_record_list_t *srl) {
  if (srl && srl->records) {
    free(srl->records);
    srl->records = NULL;
    srl->count = 0;
    srl->capacity = 0;
  }
}

bool timeseries_query_execute(timeseries_db_t *db,
                              const timeseries_query_t *query,
                              timeseries_query_result_t *result) {
  if (!db || !query || !result || !query->measurement_name) {
    return false;
  }
  memset(result, 0, sizeof(*result));
  if ((query->num_tags && (!query->tag_keys || !query->tag_values)) ||
      (query->num_fields && !query->field_names)) return false;
  for (size_t t = 0; t < query->num_tags; t++) {
    if (!query->tag_keys[t] || !query->tag_values[t]) return false;
  }
  for (size_t f = 0; f < query->num_fields; f++) {
    if (!query->field_names[f]) return false;
  }

  query_read_guard_t guard = {.db = db, .held = true};
  if (db->flash_write_mutex) tsdb_write_lock(db);

  /* -------------------------------------------------------------------- */
  /*  House-keeping vars                                                  */
  /* -------------------------------------------------------------------- */
  bool ok = false; /* final return value       */
  size_t actual_fields_count = 0;
  field_info_t *fields_array = NULL;
  timeseries_series_id_list_t *tag_series = NULL;   /* one per tag filter */
  timeseries_series_id_list_t *field_series = NULL; /* parallel to fields_to_query */
  size_t field_series_count = 0;

  timeseries_series_id_list_t matched_series;
  tsdb_series_id_list_init(&matched_series);

  timeseries_string_list_t fields_to_query;
  tsdb_string_list_init(&fields_to_query);

  /* -------------------------------------------------------------------- */
  /*  Result initialisation                                               */
  /* -------------------------------------------------------------------- */
  memset(result, 0, sizeof(*result));

  /* -------------------------------------------------------------------- */
  /*  1.  Resolve measurement                                             */
  /* -------------------------------------------------------------------- */
  /* The measurement-ID cache is guarded by flash_write_mutex, held above. */
  uint32_t measurement_id = 0;
  if (!tsdb_meas_cache_lookup(db, query->measurement_name, &measurement_id)) {
    const tsdb_lookup_t found = tsdb_lookup_measurement_id(db, query->measurement_name, &measurement_id);
    if (found != TSDB_LOOKUP_FOUND) {
      ESP_LOGW(TAG, "Measurement '%s' not found.", query->measurement_name);
      ok = found == TSDB_LOOKUP_ABSENT; /* empty result   */
      goto cleanup;
    }
    tsdb_meas_cache_store(db, query->measurement_name, measurement_id);
  }

  /* -------------------------------------------------------------------- */
  /*  2.  One metadata scan: series per tag filter and per field          */
  /* -------------------------------------------------------------------- */
  if (query->num_fields > 0) {
    for (size_t i = 0; i < query->num_fields; ++i) {
      if (!tsdb_string_list_append_unique(&fields_to_query, query->field_names[i])) {
        ESP_LOGE(TAG, "Out of memory adding field '%s' to query", query->field_names[i]);
        goto cleanup;
      }
    }
  }
  if (query->num_tags > 0) {
    tag_series = calloc(query->num_tags, sizeof(*tag_series));
    if (!tag_series) {
      ESP_LOGE(TAG, "Out of memory for tag series lists");
      goto cleanup;
    }
    for (size_t i = 0; i < query->num_tags; ++i) {
      tsdb_series_id_list_init(&tag_series[i]);
    }
  }
  if (!tsdb_collect_query_series(db, measurement_id, query->tag_keys,
                                 query->tag_values, query->num_tags,
                                 tag_series, &fields_to_query,
                                 query->num_fields == 0, &field_series)) {
    ESP_LOGE(TAG, "Failed to collect series for measurement '%s'",
             query->measurement_name);
    goto cleanup;
  }
  field_series_count = fields_to_query.count;

  /* Tag filters intersect in query order. Without tag filters every field
   * list is used as is; a measurement with no series ends with no fields. */
  if (query->num_tags > 0) {
    for (size_t i = 0; i < query->num_tags; ++i) {
      if (i == 0) {
        if (!tsdb_series_id_list_copy(&matched_series, &tag_series[i])) {
          ESP_LOGE(TAG, "Out of memory copying tag series list");
          goto cleanup;
        }
      } else {
        if (!intersect_series_id_lists(&matched_series, &tag_series[i])) {
          ESP_LOGE(TAG, "Out of memory intersecting tag series lists");
          goto cleanup;
        }
      }
    }
    if (matched_series.count == 0) {
      ESP_LOGD(TAG, "No series matched the tag filters (or none exist).");
      ok = true; /* empty result   */
      goto cleanup;
    }
  }

  if (fields_to_query.count == 0) {
    ESP_LOGD(TAG, "No fields found for measurement '%s'.",
             query->measurement_name);
    ok = true; /* empty result   */
    goto cleanup;
  }

  /* -------------------------------------------------------------------- */
  /*  3.  Allocate & populate `fields_array`                              */
  /* -------------------------------------------------------------------- */

  fields_array = calloc(fields_to_query.count, sizeof(field_info_t));
  if (!fields_array) {
    ESP_LOGE(TAG, "Out of memory for fields_array");
    goto cleanup;
  }

  for (size_t f = 0; f < fields_to_query.count; ++f) {
    const char *fname = fields_to_query.items[f];

    /* Take ownership of this field's list. */
    timeseries_series_id_list_t field_series_f = field_series[f];
    tsdb_series_id_list_init(&field_series[f]);
    ESP_LOGD(TAG, "Field '%s' (meas_id=%" PRIu32 "): found %zu series_ids",
             fname, measurement_id, field_series_f.count);
    for (size_t si = 0; si < field_series_f.count && si < 3; si++) {
      ESP_LOGD(TAG, "  series_id[%zu]: %02X%02X%02X%02X%02X%02X%02X%02X...",
               si,
               field_series_f.ids[si].bytes[0], field_series_f.ids[si].bytes[1],
               field_series_f.ids[si].bytes[2], field_series_f.ids[si].bytes[3],
               field_series_f.ids[si].bytes[4], field_series_f.ids[si].bytes[5],
               field_series_f.ids[si].bytes[6], field_series_f.ids[si].bytes[7]);
    }
    if (field_series_f.count == 0) {
      tsdb_series_id_list_free(&field_series_f);
      continue;
    }

    if (query->num_tags > 0) {
      if (!intersect_series_id_lists(&field_series_f, &matched_series)) {
        ESP_LOGE(TAG, "Out of memory intersecting field and tag series lists");
        tsdb_series_id_list_free(&field_series_f);
        goto cleanup;
      }
    }
    if (field_series_f.count == 0) {
      tsdb_series_id_list_free(&field_series_f);
      continue;
    }

    field_info_t *fi = &fields_array[actual_fields_count];

    fi->field_name = fname;
    fi->series_ids = field_series_f;
    fi->num_series = field_series_f.count;
    fi->series_lists = calloc(field_series_f.count, sizeof(series_record_list_t));

    if (!fi->series_lists) {
      ESP_LOGE(TAG, "Out of memory for series_lists");
      tsdb_series_id_list_free(&field_series_f);
      goto cleanup; /* early error    */
    }

    for (size_t s = 0; s < field_series_f.count; ++s) {
      fi->series_lists[s].series_id = field_series_f.ids[s];
      fi->series_lists[s].records = NULL;
      fi->series_lists[s].count = 0;
      fi->series_lists[s].capacity = 0;
    }
    ++actual_fields_count;
  }

  if (actual_fields_count == 0) {
    ok = true; /* nothing to do  */
    goto cleanup;
  }

  // Log which series_ids we're looking for
  for (size_t f = 0; f < actual_fields_count; ++f) {
    ESP_LOGD(TAG, "Looking for field '%s' with %zu series:", fields_array[f].field_name, fields_array[f].num_series);
    for (size_t s = 0; s < fields_array[f].num_series; ++s) {
      ESP_LOGD(TAG, "  Series %zu: %02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X",
               s,
               fields_array[f].series_lists[s].series_id.bytes[0], fields_array[f].series_lists[s].series_id.bytes[1],
               fields_array[f].series_lists[s].series_id.bytes[2], fields_array[f].series_lists[s].series_id.bytes[3],
               fields_array[f].series_lists[s].series_id.bytes[4], fields_array[f].series_lists[s].series_id.bytes[5],
               fields_array[f].series_lists[s].series_id.bytes[6], fields_array[f].series_lists[s].series_id.bytes[7],
               fields_array[f].series_lists[s].series_id.bytes[8], fields_array[f].series_lists[s].series_id.bytes[9],
               fields_array[f].series_lists[s].series_id.bytes[10], fields_array[f].series_lists[s].series_id.bytes[11],
               fields_array[f].series_lists[s].series_id.bytes[12], fields_array[f].series_lists[s].series_id.bytes[13],
               fields_array[f].series_lists[s].series_id.bytes[14], fields_array[f].series_lists[s].series_id.bytes[15]);
    }
  }

  /* -------------------------------------------------------------------- */
  /*  5.  Fetch & aggregate                                               */
  /* -------------------------------------------------------------------- */

  size_t points_fetched = fetch_series_data(db, fields_array, actual_fields_count, query, result, &ok, &guard);
  if (points_fetched == 0 && result->num_points == 0) {
    ESP_LOGD(TAG, "fetch_series_data returned no points");
  }

cleanup:
  query_read_unlock(&guard);
  /* -------------------------------------------------------------------- */
  /*  6.  Release every allocation made above                             */
  /* -------------------------------------------------------------------- */

  if (fields_array) {
    for (size_t i = 0; i < actual_fields_count; ++i) {
      /* 6a. free record arrays generated in fetch_series_data */
      for (size_t s = 0; s < fields_array[i].num_series; ++s) {
        free_record_array(&fields_array[i].series_lists[s]);
      }

      /* 6b. free per-field arrays & lists */
      free(fields_array[i].series_lists);
      tsdb_series_id_list_free(&fields_array[i].series_ids);
    }
    free(fields_array);
  }

  if (tag_series) {
    for (size_t i = 0; i < query->num_tags; ++i) {
      tsdb_series_id_list_free(&tag_series[i]);
    }
    free(tag_series);
  }
  if (field_series) {
    for (size_t i = 0; i < field_series_count; ++i) {
      tsdb_series_id_list_free(&field_series[i]);
    }
    free(field_series);
  }
  tsdb_string_list_free(&fields_to_query);
  tsdb_series_id_list_free(&matched_series);
  if (!ok) timeseries_query_free_result(result);

  return ok;
}

// -----------------------------------------------------------------------------
// Private (static) Helpers
// -----------------------------------------------------------------------------

/**
 * @brief Find a column by name; if none, create a new one with the given type.
 *
 * @param[in,out] result      The query result
 * @param[in]     field_name  The column name
 * @param[in]     field_type  The timeseries_field_type_e from metadata
 * @return The column index
 */
static size_t find_or_create_column(timeseries_query_result_t *result,
                                    const char *field_name,
                                    timeseries_field_type_e field_type,
                                    size_t result_capacity) {
  // A) Search for an existing column with the same name
  for (size_t c = 0; c < result->num_columns; c++) {
    if (strcmp(result->columns[c].name, field_name) == 0) {
      // If there's a type mismatch, decide how to handle it
      if (result->columns[c].type != field_type) {
        ESP_LOGW(TAG, "Column '%s' has conflicting types (existing=%d, new=%d)",
                 field_name, (int)result->columns[c].type, (int)field_type);
      }
      return c;
    }
  }

  // B) Not found => create a new column
  size_t new_col_index = result->num_columns;
  size_t new_num_cols = new_col_index + 1;

  timeseries_query_result_column_t *new_cols =
      realloc(result->columns, new_num_cols * sizeof(*new_cols));
  if (!new_cols) {
    ESP_LOGE(TAG, "Out of memory creating new column '%s'", field_name);
    return SIZE_MAX; /* signal fatal OOM */
  }
  result->columns = new_cols;

  // Initialize the new column before incrementing num_columns
  memset(&result->columns[new_col_index], 0,
         sizeof(result->columns[new_col_index]));
  result->columns[new_col_index].name = strdup(field_name);
  if (!result->columns[new_col_index].name) {
    ESP_LOGE(TAG, "OOM allocating column name '%s'", field_name);
    return SIZE_MAX;
  }
  result->columns[new_col_index].type = field_type;

  // Allocate values array at the current result capacity (which may have been
  // pre-allocated during estimation). This avoids the need for NULL checks on
  // every ensure_result_capacity call. When alloc_size is 0 (empty result set),
  // skip allocation — values stays NULL and ensure_result_capacity will allocate
  // on demand if rows are added later.
  size_t alloc_size = result_capacity > result->num_points
                          ? result_capacity : result->num_points;
  if (alloc_size > 0) {
    result->columns[new_col_index].values =
        calloc(alloc_size, sizeof(timeseries_field_value_t));
    if (!result->columns[new_col_index].values) {
      free((void *)result->columns[new_col_index].name);
      result->columns[new_col_index].name = NULL;
      ESP_LOGE(TAG, "OOM allocating %" PRIu32 " cells (%" PRIu32 " bytes) for column '%s'",
               (uint32_t)alloc_size, (uint32_t)(alloc_size * sizeof(timeseries_field_value_t)),
               field_name);
      return SIZE_MAX;
    }
  }

  // Only increment num_columns after the column is fully initialized
  result->num_columns = new_num_cols;

  return new_col_index;
}

/* Rows the arrays of a result have room for, and the most it probably gets:
 * the raw points, windows or limit of the query, whichever is least. */
typedef struct {
  size_t allocated, expected;
} row_capacity_t;

/**
 * @brief Ensure the result has capacity for the requested number of rows.
 *        Grows by doubling to amortize allocation cost, but not beyond the
 *        rows expected at most as long as those are enough.
 */
static bool ensure_result_capacity(timeseries_query_result_t *result,
                                   row_capacity_t *rows, size_t required) {
  size_t *capacity = &rows->allocated;
  if (required <= *capacity) {
    return true;
  }
  const size_t max_capacity = SIZE_MAX / sizeof(timeseries_field_value_t);
  if (required > max_capacity) return false;
  size_t new_cap = *capacity ? *capacity : 64;
  while (new_cap < required) {
    if (new_cap > max_capacity / 2) {
      new_cap = required;
      break;
    }
    new_cap *= 2;
  }
  if (required <= rows->expected && new_cap > rows->expected) new_cap = rows->expected;
  uint64_t *new_ts = realloc(result->timestamps, new_cap * sizeof(uint64_t));
  if (!new_ts) {
    ESP_LOGE(TAG, "OOM expanding timestamps capacity to %zu", new_cap);
    return false;
  }
  result->timestamps = new_ts;

  // Note: if a column realloc below fails, timestamps (and any earlier
  // columns) will already be at new_cap while *capacity stays at the old
  // value.  This is intentional — the oversized arrays waste a little memory
  // but remain valid, and *capacity is only updated after ALL reallocs
  // succeed so the caller never indexes beyond the smallest allocation.
  for (size_t c = 0; c < result->num_columns; c++) {
    timeseries_field_value_t *new_vals =
        realloc(result->columns[c].values,
                new_cap * sizeof(timeseries_field_value_t));
    if (!new_vals) {
      ESP_LOGE(TAG, "OOM expanding column %zu capacity to %zu", c, new_cap);
      return false;
    }
    result->columns[c].values = new_vals;
  }
  *capacity = new_cap;
  return true;
}

/**
 * @brief Find a row index with the given timestamp; if none, add a new row.
 *
 * Uses a forward cursor hint for O(1) amortized lookup when timestamps
 * arrive in sorted order (the common case for aggregation rollup).
 *
 * @param[in,out] result   The query result
 * @param[in]     ts       The timestamp to match
 * @param[in,out] capacity Current capacity of result arrays
 * @param[in,out] hint     Forward cursor — start search here, updated on return
 * @return The row index corresponding to this timestamp
 */
static size_t find_or_create_row(timeseries_query_result_t *result,
                                 uint64_t ts, row_capacity_t *rows,
                                 size_t *hint) {
  // Forward scan from hint (both input and existing data are sorted)
  size_t h = *hint;
  if (h > result->num_points) h = 0;

  while (h < result->num_points && result->timestamps[h] < ts) {
    h++;
  }
  if (h < result->num_points && result->timestamps[h] == ts) {
    *hint = h + 1;
    return h;
  }

  // Not found — insert at position h
  size_t insert_pos = h;
  if (!ensure_result_capacity(result, rows, result->num_points + 1)) {
    return SIZE_MAX;
  }

  if (insert_pos < result->num_points) {
    size_t shift = result->num_points - insert_pos;
    memmove(&result->timestamps[insert_pos + 1],
            &result->timestamps[insert_pos],
            shift * sizeof(uint64_t));
    for (size_t c = 0; c < result->num_columns; c++) {
      memmove(&result->columns[c].values[insert_pos + 1],
              &result->columns[c].values[insert_pos],
              shift * sizeof(timeseries_field_value_t));
    }
  }

  result->timestamps[insert_pos] = ts;
  for (size_t c = 0; c < result->num_columns; c++) {
    memset(&result->columns[c].values[insert_pos], 0,
           sizeof(timeseries_field_value_t));
  }

  result->num_points++;
  *hint = insert_pos + 1;
  return insert_pos;
}

/**
 * @brief Merge sorted field data into the result in O(n + m) time.
 *
 * Both the existing result timestamps and the new timestamps must be sorted.
 * Instead of per-point memmove (O(n²)), this counts new insertions, expands
 * the arrays once, and fills from right-to-left in a single pass.
 */
static bool merge_sorted_field_data(timeseries_query_result_t *result,
                                    size_t col_index,
                                    const uint64_t *new_ts,
                                    const timeseries_field_value_t *new_vals,
                                    size_t new_count,
                                    row_capacity_t *rows) {
  if (new_count == 0) return true;

  size_t old_count = result->num_points;

  // Fast path: no existing data — bulk copy
  if (old_count == 0) {
    if (!ensure_result_capacity(result, rows, new_count)) return false;
    memcpy(result->timestamps, new_ts, new_count * sizeof(uint64_t));
    memcpy(result->columns[col_index].values, new_vals,
           new_count * sizeof(timeseries_field_value_t));
    for (size_t c = 0; c < result->num_columns; c++) {
      if (c != col_index) {
        memset(result->columns[c].values, 0,
               new_count * sizeof(timeseries_field_value_t));
      }
    }
    result->num_points = new_count;
    return true;
  }

  // Count insertions before transferring any string ownership. The reverse
  // merge below must be the only pass that replaces/frees existing values.
  size_t insert_count = 0;
  size_t old_pos = 0;
  for (size_t ni = 0; ni < new_count; ni++) {
    while (old_pos < old_count && result->timestamps[old_pos] < new_ts[ni])
      old_pos++;
    if (old_pos == old_count || result->timestamps[old_pos] != new_ts[ni])
      insert_count++;
    else
      old_pos++;
  }
  if (insert_count > SIZE_MAX - old_count) return false;
  size_t merged_count = old_count + insert_count;
  if (!ensure_result_capacity(result, rows, merged_count)) return false;

  // Reverse merge: fill from right to left so we never overwrite unread data
  ssize_t oi = (ssize_t)old_count - 1;
  ssize_t ni = (ssize_t)new_count - 1;
  ssize_t ki = (ssize_t)merged_count - 1;

  while (ki >= 0) {
    bool take_old;
    if (oi < 0) {
      take_old = false;
    } else if (ni < 0) {
      take_old = true;
    } else if (result->timestamps[oi] > new_ts[ni]) {
      take_old = true;
    } else if (result->timestamps[oi] < new_ts[ni]) {
      take_old = false;
    } else {
      // Equal timestamps — keep old row, set value for current column.
      if ((size_t)ki != (size_t)oi) {
        result->timestamps[ki] = result->timestamps[oi];
        for (size_t c = 0; c < result->num_columns; c++) {
          if (c != col_index) {
            result->columns[c].values[ki] = result->columns[c].values[oi];
          }
        }
      }
      // The old value for this column at row `oi` is being superseded by the
      // newer series' value (col_index is intentionally not copied above). Free
      // it if it owns a string so we don't leak it. This slot is never read
      // again (only overwritten as ki descends), so NULLing is just insurance.
      {
        timeseries_field_value_t *old_cv = &result->columns[col_index].values[oi];
        if (old_cv->type == TIMESERIES_FIELD_TYPE_STRING && old_cv->data.string_val.str) {
          free(old_cv->data.string_val.str);
          old_cv->data.string_val.str = NULL;
        }
      }
      result->columns[col_index].values[ki] = new_vals[ni];
      oi--; ni--; ki--;
      continue;
    }

    if (take_old) {
      if ((size_t)ki != (size_t)oi) {
        result->timestamps[ki] = result->timestamps[oi];
        for (size_t c = 0; c < result->num_columns; c++) {
          result->columns[c].values[ki] = result->columns[c].values[oi];
        }
      }
      oi--;
    } else {
      // New timestamp — insert with zero-initialized values for other columns
      result->timestamps[ki] = new_ts[ni];
      for (size_t c = 0; c < result->num_columns; c++) {
        if (c == col_index) {
          result->columns[c].values[ki] = new_vals[ni];
        } else {
          memset(&result->columns[c].values[ki], 0,
                 sizeof(timeseries_field_value_t));
        }
      }
      ni--;
    }
    ki--;
  }

  result->num_points = merged_count;
  return true;
}

static int cmp_series_id_asc(const void *a, const void *b) {
  return memcmp(((const timeseries_series_id_t *)a)->bytes,
                ((const timeseries_series_id_t *)b)->bytes, 16);
}

static bool
intersect_series_id_lists(timeseries_series_id_list_t *out,
                          const timeseries_series_id_list_t *other) {
  if (!out || !other)
    return false;

  /* Trivial early exit */
  if (out->count == 0 || other->count == 0) {
    tsdb_series_id_list_clear(out);
    return true;
  }

  /* Sort both lists in-place (16 B keys; qsort is fine for ≤1k) */
  qsort(out->ids, out->count, sizeof(timeseries_series_id_t),
        cmp_series_id_asc);

  /* We must not modify 'other'; copy to sort. Use stack for small counts. */
  timeseries_series_id_t stack_tmp[16]; /* 256 bytes on stack */
  timeseries_series_id_t *tmp;
  bool tmp_on_heap = false;
  if (other->count <= 16) {
    tmp = stack_tmp;
  } else {
    tmp = malloc(other->count * sizeof(timeseries_series_id_t));
    if (!tmp) {
      ESP_LOGE(TAG, "OOM in intersect_series_id_lists (%zu entries)", other->count);
      tsdb_series_id_list_clear(out);
      return false;
    }
    tmp_on_heap = true;
  }
  memcpy(tmp, other->ids, other->count * sizeof(timeseries_series_id_t));
  qsort(tmp, other->count, sizeof(timeseries_series_id_t), cmp_series_id_asc);

  /* Linear sweep */
  timeseries_series_id_list_t result;
  tsdb_series_id_list_init(&result);

  bool ok = true;
  size_t i = 0, j = 0;
  while (i < out->count && j < other->count) {
    int cmp = memcmp(out->ids[i].bytes, tmp[j].bytes, 16);
    if (cmp == 0) { /* match */
      if (!tsdb_series_id_list_append(&result, out->ids[i].bytes)) {
        ESP_LOGE(TAG, "OOM appending intersection result");
        ok = false;
        break;
      }
      ++i;
      ++j;
    } else if (cmp < 0) {
      ++i;
    } else {
      ++j;
    }
  }

  if (tmp_on_heap) free(tmp);

  /* Replace 'out' with the intersection */
  tsdb_series_id_list_clear(out);
  if (ok && !tsdb_series_id_list_copy(out, &result)) {
    ESP_LOGE(TAG, "OOM copying intersection result");
    ok = false;
  }
  tsdb_series_id_list_free(&result);
  return ok;
}

/**
 * @brief Append a record to the growable array (unsorted).
 *        Persisted revisions resolve duplicates without sorting this array.
 */
static bool field_record_array_append(timeseries_db_t *db, series_record_list_t *srl,
                                      const timeseries_field_data_header_t *fdh,
                                      uint32_t absolute_offset,
                                      uint32_t page_sequence, const timeseries_fielddata_iterator_t *iterator) {
  if (srl->count >= srl->capacity) {
    size_t new_cap = srl->capacity ? srl->capacity * 2 : 8;
    field_record_info_t *new_arr =
        realloc(srl->records, new_cap * sizeof(field_record_info_t));
    if (!new_arr) {
      return false;
    }
    srl->records = new_arr;
    srl->capacity = new_cap;
  }

  field_record_info_t *rec = &srl->records[srl->count++];
  rec->record_offset = absolute_offset;
  rec->start_time = fdh->start_time;
  rec->end_time = fdh->end_time;
  rec->points = fdh->record_count;
  rec->reliable = tsdb_record_times_reliable(db, fdh);
  rec->order = (uint32_t)(srl->count - 1);
  rec->revision = tsdb_legacy_revision(page_sequence, absolute_offset);
  rec->cached_revision = false;
  // Reuse bytes already in the header-scan window. A boundary-crossing or
  // larger record falls back to the iterator's checked trailer read.
  if ((fdh->flags & TSDB_FIELDDATA_FLAG_COMPRESSED) &&
      !(fdh->flags & TSDB_FIELDDATA_FLAG_REVISION) &&
      (fdh->flags & TSDB_FIELDDATA_FLAG_REVISION_VECTOR) && fdh->record_length >= sizeof(uint64_t)) {
    uint32_t relative = iterator->current_record_offset + sizeof(*fdh) + fdh->record_length -
                        sizeof(uint64_t) - sizeof(timeseries_page_header_t);
    if (iterator->page_buf && relative >= iterator->window_start &&
        relative - iterator->window_start <= iterator->page_buf_size &&
        sizeof(uint64_t) <= iterator->page_buf_size - (relative - iterator->window_start)) {
      memcpy(&rec->revision, iterator->page_buf + relative - iterator->window_start, sizeof(uint64_t));
      rec->cached_revision = true;
    }
  }
  rec->record_count = fdh->record_count;
  rec->record_length = fdh->record_length;
  rec->data_flags = fdh->flags;
  return true;
}

/* Frees a string value the result did not take ownership of. */
static void query_value_release(timeseries_field_value_t *v) {
  if (v->type == TIMESERIES_FIELD_TYPE_STRING && v->data.string_val.str)
    free(v->data.string_val.str);
}

/* What a query reads from: the records of all its series. */
struct query_series;
typedef struct {
  timeseries_db_t *db;
  const timeseries_query_t *query;
  field_info_t *fields;
  size_t num_fields;
  series_lookup_t lookup;
  uint64_t last;     // no later points: those written meanwhile would keep it going
  uint32_t clock;    // of the page cache, when the records were listed
  uint32_t listing;  // how often they were
  const struct query_series *holder;  // for this one the query holds its pages
} query_records_t;

/* If pages are always gone again before a series gets any further, the query
 * holds them after so many listings, until it does. */
#define QUERY_LISTINGS_IN_VAIN 8
/* It holds them to its end if it had to read timestamps to find the order of
 * records (timeseries_record_order.h): it would have to do so for each listing.
 * That is over soon after the start. */
#define HOLDS_TO_THE_END ((const struct query_series *)-1)

static bool query_list_records(query_records_t *q);
static bool query_list_again(query_records_t *q);

/* The records of one series, as a source for a multi-points iterator. */
typedef struct query_series {
  query_records_t *q;
  series_record_list_t *srl; /* from query_order_records() */
  const field_info_t *field;
  timeseries_field_type_e type;  // of the field when the query began to answer
  uint32_t listing;  // the one that *srl is from
  uint64_t from;     // no earlier points
  bool outdated;     // why a record could not be opened
  uint8_t in_vain;   // listings since it got further
} query_series_t;

static int cmp_record_start(const void *a, const void *b) {
  const field_record_info_t *x = a, *y = b;
  if (x->start_time != y->start_time) return x->start_time < y->start_time ? -1 : 1;
  return x->order < y->order ? -1 : x->order > y->order;
}

static uint64_t query_record_start(void *ctx, size_t i) {
  const query_series_t *series = ctx;
  const uint64_t start = series->srl->records[i].start_time;
  return start > series->from ? start : series->from;
}

static uint32_t query_record_rank(void *ctx, size_t i) {
  return ((const query_series_t *)ctx)->srl->records[i].order;
}

static uint64_t query_range_start(const timeseries_query_t *query) {
  return query->start_ms > 0 ? (uint64_t)query->start_ms : 0;
}
static uint64_t query_range_end(const timeseries_query_t *query) {
  return query->end_ms > 0 ? (uint64_t)query->end_ms : UINT64_MAX;
}

/* Reads the points of the record that lie in the query's range and in the
 * times of the entry. Points outside those (a damaged record) are left out:
 * the merge may be past them already. */
static bool query_record_open(void *ctx, size_t i, timeseries_points_iterator_t *pit) {
  query_series_t *series = ctx;
  query_records_t *q = series->q;
  series->outdated = series->listing != q->listing;  // another series found its page gone
  if (series->outdated) return false;
  /* The field was deleted meanwhile and stored again with another type. */
  if (!series->field->readable || series->field->type != series->type) return false;
  const field_record_info_t *rec = &series->srl->records[i];
  uint64_t first = query_range_start(q->query), last = q->last;
  if (query_record_start(ctx, i) > first) first = query_record_start(ctx, i);
  if (rec->end_time < last) last = rec->end_time;
  if (q->holder == series && query_record_start(ctx, i) > series->from) q->holder = NULL;
  if (!q->holder) {
    tsdb_epoch_idle(q->db, false);
    series->outdated = !tsdb_pagecache_same_page(q->db, rec->record_offset, q->clock);
  }
  const bool opened = !series->outdated &&
      timeseries_points_iterator_init_range_with_revision(
          q->db, rec->record_offset, rec->record_length, rec->record_count, series->type, rec->data_flags, pit,
          first, last, rec->cached_revision ? &rec->revision : NULL);
  if (!q->holder) tsdb_epoch_idle(q->db, true);
  if (!opened) return false;
  if (!pit->has_revision) {
    pit->has_revision = true;
    pit->revisions.value = rec->revision;
  }
  return true;
}

static bool query_records_renew(void *ctx, uint64_t from, size_t *count) {
  query_series_t *series = ctx;
  query_records_t *q = series->q;
  if (!series->outdated) return false;
  if (series->listing == q->listing) {
    series->in_vain = from > series->from ? 0 : series->in_vain + 1;
    if (series->in_vain == QUERY_LISTINGS_IN_VAIN) q->holder = series;
    if (!query_list_again(q)) return false;
  }
  series->listing = q->listing;
  series->from = from;
  series_record_list_t *srl = series->srl;
  size_t kept = 0;
  for (size_t i = 0; i < srl->count; i++)
    if (srl->records[i].end_time >= from) srl->records[kept++] = srl->records[i];
  *count = srl->count = kept;
  return true;
}

/* Settle which points each record of the series has in the range, and sort the
 * records by their first point. A record whose header cannot be relied on is
 * replaced by its spans in the range (timeseries_record_order.h): its header
 * neither says when it starts nor whether it reaches into the range. */
static bool query_order_records(timeseries_db_t *db, uint64_t start, uint64_t end, series_record_list_t *srl) {
  series_record_list_t out = {.series_id = srl->series_id};
  bool ok = true;
  for (size_t i = 0; ok && i < srl->count; i++) {
    const field_record_info_t *rec = &srl->records[i];
    tsdb_record_span_t header_span = {rec->start_time, rec->end_time, rec->record_count}, *spans = &header_span;
    size_t count = 1;
    if (!rec->reliable) {
      const timeseries_field_data_header_t header = {.flags = rec->data_flags, .record_count = rec->record_count,
                                                     .record_length = rec->record_length,
                                                     .start_time = rec->start_time, .end_time = rec->end_time};
      switch (tsdb_record_spans(db, rec->record_offset, &header, &spans, &count)) {
        case TSDB_RECORD_ORDERED:
        case TSDB_RECORD_UNORDERED: break;
        case TSDB_RECORD_UNREADABLE:  // opening it says so, if the query reaches it
          spans = &header_span;
          count = 1;
          break;
        default: ok = false; break;
      }
    }
    for (size_t k = 0; ok && k < count; k++) {
      if (spans[k].last < start || spans[k].first > end) continue;
      if (out.count == out.capacity) {
        size_t capacity = out.capacity ? out.capacity * 2 : srl->count + 4;
        field_record_info_t *grown = realloc(out.records, capacity * sizeof(*grown));
        if (!grown) {
          ok = false;
          break;
        }
        out.records = grown;
        out.capacity = capacity;
      }
      out.records[out.count] = *rec;
      out.records[out.count].start_time = spans[k].first;
      out.records[out.count].end_time = spans[k].last;
      out.records[out.count++].points = spans[k].points;
    }
    if (spans != &header_span) free(spans);
  }
  if (ok && out.count > 1) qsort(out.records, out.count, sizeof(*out.records), cmp_record_start);
  free_record_array(srl);
  *srl = out;
  return ok;
}

/* Merges the records of *series, which must outlive *mpit. */
static bool query_open_series(query_series_t *series, timeseries_multi_points_iterator_t *mpit) {
  series->listing = series->q->listing;
  const timeseries_points_source_t source = {
      .ctx = series,
      .count = series->srl->count,
      .start = query_record_start,
      .rank = query_record_rank,
      .open = query_record_open,
      .renew = query_records_renew,
  };
  return timeseries_multi_points_iterator_init_source(&source, mpit);
}

/* Sets fld->type and fld->readable from the metadata. False if a type could
 * not be looked up. */
static bool query_resolve_type(timeseries_db_t *db, field_info_t *fld) {
  // Determine a consistent field_type for all series in this field
  timeseries_field_type_e field_type = TIMESERIES_FIELD_TYPE_FLOAT;
  bool field_type_determined = false;

  // Few series have their types in the cache. Of many, each one missing there
  // would cost a scan of the metadata: one scan for all is cheaper.
  uint8_t *types = NULL;
  if (fld->num_series > db->type_cache_size / 2) {
    types = malloc(fld->num_series);
    if (!types || !tsdb_lookup_series_types(db, fld->series_ids.ids, fld->num_series, types)) {
      free(types);
      return false;
    }
  }

  bool ok = true;
  for (size_t s = 0; s < fld->num_series; s++) {
    timeseries_field_type_e series_type = TIMESERIES_FIELD_TYPE_FLOAT;
    tsdb_series_type_status_t status;
    if (types) {
      status = types[s] == TSDB_NO_SERIES_TYPE ? TSDB_SERIES_TYPE_ABSENT : TSDB_SERIES_TYPE_FOUND;
      series_type = (timeseries_field_type_e)types[s];
    } else {
      status = tsdb_lookup_series_type_status(db, fld->series_lists[s].series_id.bytes, &series_type);
    }
    if (status == TSDB_SERIES_TYPE_UNKNOWN) {
      ok = false;
      break;
    }
    if (status == TSDB_SERIES_TYPE_ABSENT) {
      ESP_LOGW(TAG,
               "No type in metadata for series=%.2X%.2X%.2X%.2X..., "
               "field='%s'. Leaving the series out.",
               fld->series_lists[s].series_id.bytes[0],
               fld->series_lists[s].series_id.bytes[1],
               fld->series_lists[s].series_id.bytes[2],
               fld->series_lists[s].series_id.bytes[3], fld->field_name);
      // A power cut while a series is registered can leave its ID (or part
      // of one) in the field list and nothing else. Its records, if any,
      // cannot be decoded; the other series of the field can.
      fld->series_lists[s].count = 0;
      continue;
    }

    if (!field_type_determined) {
      field_type = series_type;
      field_type_determined = true;
    } else if (series_type != field_type) {
      ESP_LOGE(
          TAG,
          "Field '%s' has conflicting series types (%d != %d). Skipping.",
          fld->field_name, (int)series_type, (int)field_type);
      field_type_determined = false;
      break;
    }
  }
  free(types);
  fld->type = field_type;
  fld->readable = ok && field_type_determined;
  return ok;
}

static bool query_any_records(const field_info_t *fields, size_t num_fields) {
  for (size_t f = 0; f < num_fields; f++)
    for (size_t s = 0; s < fields[f].num_series; s++)
      if (fields[f].series_lists[s].count > 0) return true;
  return false;
}

/* A single pass over the pages, to gather the records of all series. Caller
 * holds flash_write_mutex. */
static bool query_list_records(query_records_t *q) {
  timeseries_db_t *db = q->db;
  const uint64_t start_bound = query_range_start(q->query);
  const uint64_t end_bound = q->query->end_ms > 0 ? (uint64_t)q->query->end_ms : 0;
  bool complete = true;
  q->clock = tsdb_pagecache_clock();

  timeseries_page_cache_iterator_t page_iter;
  if (!timeseries_page_cache_iterator_init(db, &page_iter)) {
    ESP_LOGE(TAG, "Failed to init page iterator");
    return false;
  }

  timeseries_page_header_t hdr;
  uint32_t page_offset = 0;
  uint32_t page_size = 0;
  int pages_processed = 0;
  int field_data_pages = 0;
  int records_found = 0;

  // Bounded header window: large record payloads are read only if selected.
  uint8_t *shared_page_buf = NULL;
  uint32_t shared_page_buf_cap = 0;

  while (timeseries_page_cache_iterator_next(&page_iter, &hdr, &page_offset,
                                             &page_size)) {
    pages_processed++;
    // Only process FIELD_DATA pages
    if (hdr.page_type != TIMESERIES_PAGE_TYPE_FIELD_DATA) {
      ESP_LOGV(TAG, "Skipping non-field-data page @0x%08X type=%u state=%u",
               (unsigned int)page_offset, hdr.page_type, hdr.page_state);
      continue;
    }
    field_data_pages++;
    ESP_LOGD(TAG, "Scanning FIELD_DATA page @0x%08X size=%u level=%u state=%u",
             (unsigned int)page_offset, (unsigned int)page_size, hdr.field_data_level, hdr.page_state);

    // A cached L0 used length also avoids reading the erased tail. The same
    // sequence check as the insert path rejects occupancy from recycled pages.
    size_t usage_slot = (page_offset / TIMESERIES_FIELD_DATA_PAGE_SIZE) % TSDB_L0_USAGE_CACHE_SIZE;
    const bool use_usage = db->l0_usage_cache && hdr.field_data_level == 0 && hdr.sequence_num != 0;
    bool bounds_known = false;
    if (use_usage && db->l0_usage_cache[usage_slot].offset == page_offset &&
        db->l0_usage_cache[usage_slot].sequence == hdr.sequence_num &&
        db->l0_usage_cache[usage_slot].used <= page_size) {
      if ((start_bound != 0 && db->l0_usage_cache[usage_slot].max_time < start_bound) ||
          (end_bound != 0 && db->l0_usage_cache[usage_slot].min_time > end_bound))
        continue;
      bounds_known = db->l0_usage_cache[usage_slot].min_time != 0 ||
                     db->l0_usage_cache[usage_slot].max_time != UINT64_MAX;
      page_size = db->l0_usage_cache[usage_slot].used;
    }

    // Grow shared buffer if this page is larger
    if (page_size <= sizeof(timeseries_page_header_t)) {
      ESP_LOGW(TAG, "Corrupt page @0x%08X: page_size=%u too small, skipping",
               (unsigned int)page_offset, (unsigned int)page_size);
      continue;
    }
    uint32_t data_size = page_size - sizeof(timeseries_page_header_t);
    if (data_size > 4096) data_size = 4096;
    if (data_size > shared_page_buf_cap) {
      uint8_t *new_buf = realloc(shared_page_buf, data_size);
      if (!new_buf) {
        complete = false;
        ESP_LOGW(TAG, "realloc(%u) failed for page @0x%08X, skipping",
                 (unsigned int)data_size, (unsigned int)page_offset);
        continue;
      }
      shared_page_buf = new_buf;
      shared_page_buf_cap = data_size;
    }

    timeseries_fielddata_iterator_t fdata_iter;
    if (!timeseries_fielddata_iterator_init_window(
            db, page_offset, page_size, shared_page_buf,
            shared_page_buf_cap, &fdata_iter)) {
      ESP_LOGW(TAG, "Failed to init fielddata_iterator on page @0x%08X",
               (unsigned int)page_offset);
      complete = false;
      continue;
    }

    timeseries_field_data_header_t fdh;
    uint32_t used = sizeof(timeseries_page_header_t);
    uint64_t min_time = UINT64_MAX, max_time = 0;
    int page_records = 0;
    int page_records_matched = 0;
    while (timeseries_fielddata_iterator_next(&fdata_iter, &fdh)) {
      used = fdata_iter.offset;
      page_records++;
      // Skip if flagged as deleted
      if ((fdh.flags & TSDB_FIELDDATA_FLAG_DELETED) == 0) {
        ESP_LOGD(TAG, "Skipping deleted record @0x%08X flags=0x%02X",
                 (unsigned int)fdata_iter.current_record_offset, fdh.flags);
        continue;
      }

      // Calculate the absolute offset for the raw data portion
      uint32_t absolute_offset = page_offset +
                                 fdata_iter.current_record_offset +
                                 sizeof(timeseries_field_data_header_t);

      if (use_usage && !bounds_known) {
        uint64_t oldest, newest;
        tsdb_record_order_t order = tsdb_record_oldest_newest(db, absolute_offset, &fdh, &oldest, &newest);
        if (order == TSDB_RECORD_UNREADABLE || order == TSDB_RECORD_FAILED) {  // never skip the page
          oldest = 0;
          newest = UINT64_MAX;
        }
        if (oldest < min_time) min_time = oldest;
        if (newest > max_time) max_time = newest;
      }

      /* Fast path: single probe instead of nested loops */
      series_record_list_t *srl = series_lookup_find(&q->lookup, fdh.series_id);
      if (srl) {
        // Skip records entirely outside the query time range
        // (as far as the header can tell; query_order_records() checks the rest)
        if (tsdb_record_times_reliable(db, &fdh) && ((end_bound != 0 && fdh.start_time > end_bound) ||
                                                 (start_bound != 0 && fdh.end_time < start_bound))) continue;
        records_found++;
        page_records_matched++;
        bool is_compressed = (fdh.flags & TSDB_FIELDDATA_FLAG_COMPRESSED) == 0;
        ESP_LOGD(TAG, "MATCH: series %02X%02X%02X%02X... @0x%08X count=%u len=%u compressed=%d",
                 fdh.series_id[0], fdh.series_id[1], fdh.series_id[2], fdh.series_id[3],
                 (unsigned int)absolute_offset, fdh.record_count, fdh.record_length, is_compressed);
        if (!field_record_array_append(db, srl, &fdh, absolute_offset,
                                       hdr.sequence_num, &fdata_iter)) complete = false;
      } else {
        ESP_LOGD(TAG, "No match for series %02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X%02X (flags=0x%02X, records=%u)",
                 fdh.series_id[0], fdh.series_id[1], fdh.series_id[2], fdh.series_id[3],
                 fdh.series_id[4], fdh.series_id[5], fdh.series_id[6], fdh.series_id[7],
                 fdh.series_id[8], fdh.series_id[9], fdh.series_id[10], fdh.series_id[11],
                 fdh.series_id[12], fdh.series_id[13], fdh.series_id[14], fdh.series_id[15],
                 fdh.flags, fdh.record_count);
      }
    } // end while fielddata_iterator
    if (fdata_iter.read_error) complete = false;
    else if (use_usage && !bounds_known) {
      // Warm occupancy and time bounds even when the first access after boot
      // is a query. All records, including other series, were looked at.
      db->l0_usage_cache[usage_slot].offset = page_offset;
      db->l0_usage_cache[usage_slot].sequence = hdr.sequence_num;
      db->l0_usage_cache[usage_slot].used = used;
      db->l0_usage_cache[usage_slot].min_time = min_time;
      db->l0_usage_cache[usage_slot].max_time = max_time;
    }
    timeseries_fielddata_iterator_deinit(&fdata_iter);
    ESP_LOGD(TAG, "Page @0x%08X: %d records scanned, %d matched",
             (unsigned int)page_offset, page_records, page_records_matched);
  } // end while page_iterator
  timeseries_page_cache_iterator_deinit(&page_iter);
  free(shared_page_buf);

  ESP_LOGD(TAG, "Page scan: %d pages, %d field_data pages, %d records",
           pages_processed, field_data_pages, records_found);
  for (size_t f = 0; f < q->num_fields; f++) complete = query_resolve_type(db, &q->fields[f]) && complete;
  return complete;
}

static bool query_order_all(query_records_t *q) {
  uint64_t newest = 0;
  for (size_t f = 0; f < q->num_fields; f++)
    for (size_t s = 0; s < q->fields[f].num_series; s++) {
      series_record_list_t *srl = &q->fields[f].series_lists[s];
      for (size_t i = 0; i < srl->count && !q->holder; i++)
        if (!srl->records[i].reliable) q->holder = HOLDS_TO_THE_END;
      if (srl->count > 0 && !query_order_records(q->db, query_range_start(q->query), q->last, srl)) return false;
      for (size_t i = 0; i < srl->count; i++)
        if (srl->records[i].end_time > newest) newest = srl->records[i].end_time;
    }
  if (newest < q->last) q->last = newest;
  return true;
}

/* The records of all series as they are now. */
static bool query_list_again(query_records_t *q) {
  for (size_t f = 0; f < q->num_fields; f++)
    for (size_t s = 0; s < q->fields[f].num_series; s++) {
      series_record_list_t *srl = &q->fields[f].series_lists[s];
      free_record_array(srl);
      srl->count = 0;
    }
  q->listing++;
  ESP_LOGD(TAG, "Pages of this query are gone; listing its records again");
  tsdb_epoch_idle(q->db, false);
  if (q->db->flash_write_mutex) tsdb_write_lock(q->db);
  bool ok = query_list_records(q);
  if (q->db->flash_write_mutex) xSemaphoreGive(q->db->flash_write_mutex);
  ok = ok && query_order_all(q);
  if (!q->holder) tsdb_epoch_idle(q->db, true);
  return ok;
}

static size_t fetch_series_data(timeseries_db_t *db, field_info_t *fields_array,
                                size_t num_fields,
                                const timeseries_query_t *query,
                                timeseries_query_result_t *result, bool *out_ok,
                                query_read_guard_t *guard) {
  *out_ok = false;
  bool complete = true;
  if (!db || !fields_array || num_fields == 0 || !query || !result) {
    ESP_LOGW(TAG, "Invalid input to fetch_series_data");
    return 0;
  }
  const uint64_t start_bound = query->start_ms > 0 ? (uint64_t)query->start_ms : 0;
  const uint64_t end_bound = query->end_ms > 0 ? (uint64_t)query->end_ms : 0;

  row_capacity_t rows = {0};

  // --------------------------------------------------------------------------
  // PART A: Gather the records of each series. All series in a field have to
  // share the same type.
  // --------------------------------------------------------------------------
  query_records_t q = {
      .db = db, .query = query, .fields = fields_array, .num_fields = num_fields, .last = query_range_end(query)};
  if (!series_lookup_build(fields_array, num_fields, &q.lookup)) {
    ESP_LOGE(TAG, "OOM building series-id lookup table");
    return 0;
  }
  complete = query_list_records(&q);

  // Early exit: no records found — return empty result without creating columns
  if (!query_any_records(fields_array, num_fields)) {
    *out_ok = complete;
    series_lookup_free(&q.lookup);
    return 0;
  }

  // --------------------------------------------------------------------------
  // PART B: Let writers go on
  // --------------------------------------------------------------------------
  query_read_unlock(guard);
  complete = complete && query_order_all(&q);
  if (!query_any_records(fields_array, num_fields)) {  // none reaches into the range after all
    *out_ok = complete;
    series_lookup_free(&q.lookup);
    return 0;
  }

  // Pre-estimate result capacity from collected record counts.
  // Take the max across fields (not the sum), because each field stores the
  // same timestamps independently — summing would over-count by num_fields×.
  {
    size_t estimated_points = 0;
    for (size_t f = 0; f < num_fields; f++) {
      size_t field_points = 0;
      for (size_t s = 0; s < fields_array[f].num_series; s++) {
        for (size_t i = 0; i < fields_array[f].series_lists[s].count; i++) {
          field_points += fields_array[f].series_lists[s].records[i].points;
        }
      }
      if (field_points > estimated_points)
        estimated_points = field_points;
    }
    if (query->rollup_interval > 0 && query->start_ms > 0 && query->end_ms > query->start_ms) {
      uint64_t windows = (uint64_t)(query->end_ms - query->start_ms) / query->rollup_interval + 1;
      if (windows < estimated_points) estimated_points = (size_t)windows;
    }
    if (query->limit > 0 && estimated_points > (size_t)query->limit) {
      estimated_points = (size_t)query->limit;
    }
    rows.expected = estimated_points;
    // A roll-up returns one row per occupied window. How many are occupied is
    // not known, so start with few rows at most and let the result grow.
    if (query->rollup_interval > 0 && estimated_points > QUERY_ROLLUP_INITIAL_ROWS) {
      estimated_points = QUERY_ROLLUP_INITIAL_ROWS;
    }
    ESP_LOGD(TAG, "Estimated %" PRIu32 " points from record headers", (uint32_t)estimated_points);
    if (estimated_points > 0) {
      rows.allocated = estimated_points;
      result->timestamps = malloc(rows.allocated * sizeof(uint64_t));
      if (!result->timestamps) {
        ESP_LOGE(TAG, "OOM pre-allocating %" PRIu32 " timestamps", (uint32_t)rows.allocated);
        rows.allocated = 0;
      }
    }
  }

  size_t total_points_aggregated = 0;
  if (!q.holder) tsdb_epoch_idle(db, true);  // see query_read_guard_t

  timeseries_aggregation_method_e agg_method = query->aggregate_method;

  // A failed query returns nothing, so the first failure ends it.
  for (size_t f = 0; f < num_fields && complete; f++) {
    field_info_t *fld = &fields_array[f];
    if (!fld->readable) {
      continue;
    }
    const timeseries_field_type_e field_type = fld->type;

    // ----------------------------------------------------------------------
    // PART C: Build multi_points_iterator per series, unify via
    // multi_series_iterator
    //         and store the aggregator results in the `result` struct.
    // ----------------------------------------------------------------------
    // We'll create a column in `result` for this field (if not already
    // present). This is the column we'll store all aggregated points into.
    size_t col_index =
        find_or_create_column(result, fld->field_name, field_type,
                              rows.allocated);

    if (col_index == SIZE_MAX) {
      complete = false;
      /* Fatal: ends the query */
      continue;
    }

    // Keep track of how many data points we've inserted for this field
    // so we can respect the `query->limit` per-field (as requested).
    size_t inserted_for_this_field = 0;
    bool field_limit_reached = false;

    if (query->rollup_interval == 0) {
      // ====================================================================
      // PASS-THROUGH MODE: process each series independently.
      // Only the records of one series that overlap in time are open at once.
      // find_or_create_row maintains sorted timestamp order via insertion.
      // ====================================================================
      for (size_t s = 0; s < fld->num_series && !field_limit_reached && complete; s++) {
        series_record_list_t *srl = &fld->series_lists[s];
        if (srl->count > 0) {
          query_series_t series = {.q = &q, .srl = srl, .field = fld, .type = field_type};
          timeseries_multi_points_iterator_t mpit;
          if (query_open_series(&series, &mpit)) {
            // Pre-compute total record count to avoid repeated buffer doubling,
            // which causes OOM due to peak memory (old + new buffer during realloc).
            size_t total_records = 0;
            for (size_t ri = 0; ri < srl->count; ri++) {
              total_records += srl->records[ri].points;
            }
            // Apply query limit if set
            if (query->limit != 0 && total_records > query->limit) {
              total_records = query->limit;
            }
            // Use at least 64 to avoid zero-size alloc, cap at total_records
            size_t buf_cap = (total_records > 64) ? total_records : 64;

            // Buffer points from iterator, then merge into result in O(n+m)
            size_t buf_count = 0;
            uint64_t *buf_ts = malloc(buf_cap * sizeof(uint64_t));
            timeseries_field_value_t *buf_vals = malloc(buf_cap * sizeof(timeseries_field_value_t));
            bool buf_ok = (buf_ts && buf_vals);

            if (buf_ok) {
              uint64_t ts;
              timeseries_field_value_t val;
              for (;;) {
                // Before reading on: the next point may be in another record.
                if (query->limit != 0 && inserted_for_this_field >= query->limit) {
                  field_limit_reached = true;
                  break;
                }
                if (!timeseries_multi_points_iterator_next(&mpit, &ts, &val)) break;
                if (start_bound != 0 && ts < start_bound) {
                  query_value_release(&val);
                  continue;
                }
                if (end_bound != 0 && ts > end_bound) {
                  query_value_release(&val);
                  break;
                }
                // Grow buffer if needed
                if (buf_count == buf_cap) {
                  size_t new_cap = buf_cap * 2;
                  uint64_t *nt = realloc(buf_ts, new_cap * sizeof(uint64_t));
                  timeseries_field_value_t *nv = realloc(buf_vals, new_cap * sizeof(timeseries_field_value_t));
                  if (!nt || !nv) {
                    if (nt) buf_ts = nt;
                    if (nv) buf_vals = nv;
                    complete = false;
                    ESP_LOGE(TAG, "OOM growing point buffer for field '%s'", fld->field_name);
                    query_value_release(&val);
                    field_limit_reached = true;
                    break;
                  }
                  buf_ts = nt;
                  buf_vals = nv;
                  buf_cap = new_cap;
                }

                buf_ts[buf_count] = ts;
                buf_vals[buf_count] = val;
                buf_count++;
                inserted_for_this_field++;
                total_points_aggregated++;
              }

              if (mpit.failed) {
                complete = false;
                ESP_LOGE(TAG, "Failed reading a record of field '%s'", fld->field_name);
              }

              // Merge buffered points into result — O(n + m) instead of O(n²)
              if (buf_count > 0) {
                if (!merge_sorted_field_data(result, col_index, buf_ts, buf_vals,
                                             buf_count, &rows)) {
                  complete = false;
                  ESP_LOGE(TAG, "OOM merging result for field '%s'", fld->field_name);
                  // A failed merge has not transferred ownership to the result.
                  for (size_t bi = 0; bi < buf_count; bi++) {
                    query_value_release(&buf_vals[bi]);
                  }
                }
              }
            } else {
              complete = false;
              ESP_LOGE(TAG, "OOM allocating point buffer for field '%s'", fld->field_name);
            }

            free(buf_ts);
            free(buf_vals);

            timeseries_multi_points_iterator_deinit(&mpit);
          } else {
            complete = false;
          }
        }
      } // end sequential series processing
    } else {
      // ====================================================================
      // AGGREGATION MODE: every series is merged at the same time, each with
      // its records that overlap the current window open
      // ====================================================================

      // Build a multi_points_iterator for each series.
      timeseries_multi_points_iterator_t **series_multi_iters =
          calloc(fld->num_series, sizeof(*series_multi_iters));
      timeseries_multi_points_iterator_t *mpit_batch =
          calloc(fld->num_series, sizeof(timeseries_multi_points_iterator_t));
      query_series_t *series_batch = calloc(fld->num_series, sizeof(*series_batch));
      if (!series_multi_iters || !mpit_batch || !series_batch) {
        free(series_multi_iters);
        free(mpit_batch);
        free(series_batch);
        complete = false;
        ESP_LOGE(TAG, "OOM: cannot allocate iterator arrays for field='%s'",
                 fld->field_name);
        continue;
      }

      for (size_t s = 0; s < fld->num_series && complete; s++) {
        if (fld->series_lists[s].count == 0) continue;
        series_batch[s] = (query_series_t){.q = &q, .srl = &fld->series_lists[s], .field = fld, .type = field_type};
        if (query_open_series(&series_batch[s], &mpit_batch[s])) {
          series_multi_iters[s] = &mpit_batch[s];
        } else {
          complete = false;
        }
      } // end for each series in field

      timeseries_multi_series_iterator_t ms_iter;
      if (!complete || !timeseries_multi_series_iterator_init(
              series_multi_iters, fld->num_series, query->rollup_interval,
              agg_method, &ms_iter)) {
        complete = false;
        ESP_LOGW(TAG, "Failed multi-series aggregator for '%s'", fld->field_name);
      } else {
        /* One window grid for every field (the query start, else the epoch):
         * windows starting at each field's own first sample never lined up,
         * so fields sampled a few ms apart landed in separate rows. */
        timeseries_multi_series_iterator_align(&ms_iter, start_bound);
        size_t agg_hint = 0;
        while (query->limit == 0 || inserted_for_this_field < query->limit) {
          uint64_t rollup_ts = 0;
          timeseries_field_value_t val_agg;
          if (!timeseries_multi_series_iterator_next(&ms_iter, &rollup_ts, &val_agg))
            break;

          if (start_bound != 0 && rollup_ts < start_bound) {
            query_value_release(&val_agg);
            continue;
          }
          if (end_bound != 0 && rollup_ts > end_bound) {
            query_value_release(&val_agg);
            break;
          }
          size_t row_index = find_or_create_row(result, rollup_ts, &rows, &agg_hint);
          if (row_index == SIZE_MAX) {
            complete = false;
            ESP_LOGE(TAG, "OOM inserting new result row – aborting field '%s'", fld->field_name);
            query_value_release(&val_agg);
            break;
          }

          if (result->columns[col_index].values[row_index].type == TIMESERIES_FIELD_TYPE_STRING &&
              result->columns[col_index].values[row_index].data.string_val.str) {
            free(result->columns[col_index].values[row_index].data.string_val.str);
          }
          result->columns[col_index].values[row_index].type = val_agg.type;
          result->columns[col_index].values[row_index].data = val_agg.data;

          inserted_for_this_field++;
          total_points_aggregated++;
        } // end while aggregator
        timeseries_multi_series_iterator_deinit(&ms_iter);
      }

      // Cleanup: deinit iterators, then free batch allocations
      for (size_t s = 0; s < fld->num_series; s++) {
        if (series_multi_iters[s]) {
          if (series_multi_iters[s]->failed) {
            complete = false;
            ESP_LOGE(TAG, "Failed reading a record of field '%s'", fld->field_name);
          }
          timeseries_multi_points_iterator_deinit(series_multi_iters[s]);
        }
      }
      free(series_multi_iters);
      free(mpit_batch);
      free(series_batch);
    } // end aggregation mode
  } // end for each field
  tsdb_epoch_idle(db, false);

  series_lookup_free(&q.lookup);

  *out_ok = complete;
  return total_points_aggregated;
}

// =============================================================================
// Timestamp Range (header-only scan, no decompression)
// =============================================================================

bool timeseries_query_get_timestamp_range(timeseries_db_t *db,
                                          const char *measurement_name,
                                          uint64_t *out_min_ms,
                                          uint64_t *out_max_ms,
                                          uint32_t *out_point_count) {
  if (!db || !measurement_name || !out_min_ms || !out_max_ms) {
    return false;
  }

  *out_min_ms = 0;
  *out_max_ms = 0;
  if (out_point_count) *out_point_count = 0;

  query_read_guard_t guard = {.db = db, .held = true};
  if (db->flash_write_mutex) tsdb_write_lock(db);

  // 1. Resolve measurement
  uint32_t measurement_id = 0;
  if (!tsdb_find_measurement_id(db, measurement_name, &measurement_id)) {
    query_read_unlock(&guard);
    return false;
  }

  // 2. Get all series IDs for this measurement
  timeseries_series_id_list_t all_series;
  tsdb_series_id_list_init(&all_series);
  if (!tsdb_find_all_series_ids_for_measurement(db, measurement_id, &all_series) ||
      all_series.count == 0) {
    tsdb_series_id_list_free(&all_series);
    query_read_unlock(&guard);
    return false;
  }

  // 3. Build a hash set of series IDs for fast lookup
  size_t cap = 2;
  while (cap < all_series.count * 2) cap *= 2;

  typedef struct { unsigned char id[16]; bool used; } id_entry_t;
  id_entry_t *set = calloc(cap, sizeof(id_entry_t));
  if (!set) {
    tsdb_series_id_list_free(&all_series);
    query_read_unlock(&guard);
    return false;
  }

  for (size_t i = 0; i < all_series.count; i++) {
    uint32_t h = hash_series_id16(all_series.ids[i].bytes);
    size_t idx = h & (cap - 1);
    while (set[idx].used) idx = (idx + 1) & (cap - 1);
    memcpy(set[idx].id, all_series.ids[i].bytes, 16);
    set[idx].used = true;
  }
  tsdb_series_id_list_free(&all_series);

  // 4. Scan all field data pages, reading only headers
  uint64_t global_min = UINT64_MAX;
  uint64_t global_max = 0;
  uint32_t total_points = 0;
  bool found_any = false;
  bool scan_ok = true;

  timeseries_page_cache_iterator_t page_iter;
  if (!timeseries_page_cache_iterator_init(db, &page_iter)) {
    free(set);
    query_read_unlock(&guard);
    return false;
  }

  uint8_t *shared_buf = NULL;
  uint32_t shared_buf_cap = 0;
  timeseries_page_header_t hdr;
  uint32_t page_offset = 0, page_size = 0;

  while (timeseries_page_cache_iterator_next(&page_iter, &hdr, &page_offset, &page_size)) {
    if (hdr.page_type != TIMESERIES_PAGE_TYPE_FIELD_DATA) continue;

    if (page_size <= sizeof(timeseries_page_header_t)) {
      ESP_LOGW(TAG, "Corrupt page @0x%08X: page_size=%u too small, skipping",
               (unsigned int)page_offset, (unsigned int)page_size);
      continue;
    }
    uint32_t data_size = page_size - sizeof(timeseries_page_header_t);
    if (data_size > shared_buf_cap) {
      uint8_t *new_buf = realloc(shared_buf, data_size);
      if (!new_buf) {
        ESP_LOGE(TAG, "OOM: realloc(%u) failed for page @0x%08X",
                 (unsigned int)data_size, (unsigned int)page_offset);
        scan_ok = false;
        break;
      }
      shared_buf = new_buf;
      shared_buf_cap = data_size;
    }

    timeseries_fielddata_iterator_t fdata_iter;
    if (!timeseries_fielddata_iterator_init_with_buffer(
            db, page_offset, page_size, shared_buf, shared_buf_cap, &fdata_iter)) {
      ESP_LOGW(TAG, "Failed to init fielddata_iterator on page @0x%08X",
               (unsigned int)page_offset);
      scan_ok = false;
      break;
    }

    timeseries_field_data_header_t fdh;
    while (timeseries_fielddata_iterator_next(&fdata_iter, &fdh)) {
      if ((fdh.flags & TSDB_FIELDDATA_FLAG_DELETED) == 0) continue;

      // Check if this series belongs to our measurement
      uint32_t h = hash_series_id16(fdh.series_id);
      size_t idx = h & (cap - 1);
      bool match = false;
      while (set[idx].used) {
        if (memcmp(set[idx].id, fdh.series_id, 16) == 0) { match = true; break; }
        idx = (idx + 1) & (cap - 1);
      }
      if (!match) continue;

      found_any = true;
      if (fdh.start_time < global_min) global_min = fdh.start_time;
      if (fdh.end_time > global_max) global_max = fdh.end_time;
      total_points += fdh.record_count;
    }
    if (fdata_iter.read_error) {
      scan_ok = false;
    }
    timeseries_fielddata_iterator_deinit(&fdata_iter);
    if (!scan_ok) break;
  }
  timeseries_page_cache_iterator_deinit(&page_iter);
  query_read_unlock(&guard);
  free(shared_buf);
  free(set);

  if (!scan_ok || !found_any) {
    return false;  // error or no data found
  }

  *out_min_ms = global_min;
  *out_max_ms = global_max;
  if (out_point_count) *out_point_count = total_points;
  return true;
}
