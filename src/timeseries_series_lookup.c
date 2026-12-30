#include "timeseries_series_lookup.h"

#include "timeseries_id_list.h"
#include "timeseries_string_list.h"

#include "esp_log.h"
#include "mbedtls/md.h"

#include <inttypes.h>
#include <stdlib.h>
#include <string.h>

static const char *TAG = "TSDB_SERIES";

/* Orders are tried up to this many tags: 6! = 720 hashes, a few ms. */
#define MAX_PERMUTED_TAGS 6

static bool list_has(const timeseries_series_id_list_t *l, const unsigned char id[16]) {
  for (size_t i = 0; i < l->count; i++)
    if (!memcmp(l->ids[i].bytes, id, 16)) return true;
  return false;
}

/* The next permutation in lexicographic order; false after the last one. */
static bool next_order(uint8_t *order, size_t n) {
  size_t i = n - 1;
  while (i > 0 && order[i - 1] >= order[i]) i--;
  if (!i) return false;
  size_t j = n - 1;
  while (order[j] <= order[i - 1]) j--;
  uint8_t t = order[i - 1];
  order[i - 1] = order[j];
  order[j] = t;
  for (size_t a = i, b = n - 1; a < b; a++, b--) {
    t = order[a];
    order[a] = order[b];
    order[b] = t;
  }
  return true;
}

/* As timeseries_insert() names a series: "measurement:key:value:...:field". */
static bool hash_in_order(const timeseries_insert_data_t *data, size_t field, const uint8_t *order,
                          unsigned char id[16]) {
  char key[256];
  size_t used = strlen(data->measurement_name);
  if (used >= sizeof(key)) return false;
  memcpy(key, data->measurement_name, used);
  for (size_t part = 0; part < data->num_tags * 2 + 1; part++) {
    const char *text = part == data->num_tags * 2 ? data->field_names[field]
                       : part % 2                 ? data->tag_values[order[part / 2]]
                                                  : data->tag_keys[order[part / 2]];
    const size_t length = strlen(text);
    if (length + 1 >= sizeof(key) - used) return false;
    key[used++] = ':';
    memcpy(key + used, text, length);
    used += length;
  }
  return mbedtls_md(mbedtls_md_info_from_type(MBEDTLS_MD_MD5), (const unsigned char *)key, used, id) == 0;
}

tsdb_lookup_t tsdb_lookup_series_in_any_order(timeseries_db_t *db, uint32_t measurement_id,
                                              const timeseries_insert_data_t *data, size_t field,
                                              timeseries_field_type_e type, unsigned char id[16], bool *same_type) {
  *same_type = false;
  const size_t n = data->num_tags;
  if (n < 2 || n > MAX_PERMUTED_TAGS) return TSDB_LOOKUP_ABSENT;

  // The name of a series is its ID, so the IDs in question are known: at most
  // one per order. One of them counts if the field and all tags list it (a
  // power cut can leave a series registered in part).
  tsdb_lookup_t result = TSDB_LOOKUP_FAILED;
  timeseries_series_id_list_t tagged[MAX_PERMUTED_TAGS], *of_field = NULL;
  timeseries_string_list_t fields;
  tsdb_string_list_init(&fields);
  for (size_t t = 0; t < n; t++) tsdb_series_id_list_init(&tagged[t]);
  if (!tsdb_string_list_append_unique(&fields, data->field_names[field]) ||
      !tsdb_collect_query_series(db, measurement_id, data->tag_keys, data->tag_values, n, tagged, &fields, false,
                                 &of_field))
    goto done;
  result = TSDB_LOOKUP_ABSENT;
  const timeseries_series_id_list_t *shortest = &of_field[0];
  for (size_t t = 0; t < n; t++)
    if (tagged[t].count < shortest->count) shortest = &tagged[t];

  uint8_t order[MAX_PERMUTED_TAGS];
  for (size_t t = 0; t < n; t++) order[t] = (uint8_t)t;
  if (shortest->count) {
    do {
      unsigned char hash[16];
      if (!hash_in_order(data, field, order, hash)) {
        result = TSDB_LOOKUP_FAILED;
        break;
      }
      bool listed = list_has(shortest, hash) && list_has(&of_field[0], hash);
      for (size_t t = 0; listed && t < n; t++) listed = list_has(&tagged[t], hash);
      if (!listed) continue;
      timeseries_field_type_e stored;
      const tsdb_series_type_status_t status = tsdb_lookup_series_type_status(db, hash, &stored);
      if (status == TSDB_SERIES_TYPE_FOUND) {
        // Several orders may be stored: one that can take the points, and of
        // those always the same one.
        const bool same = stored == type;
        if (result == TSDB_LOOKUP_FOUND && (same != *same_type ? !same : memcmp(hash, id, 16) >= 0)) continue;
        memcpy(id, hash, 16);
        *same_type = same;
        result = TSDB_LOOKUP_FOUND;
      } else if (status != TSDB_SERIES_TYPE_ABSENT) {
        result = TSDB_LOOKUP_FAILED;
        break;
      }
    } while (next_order(order, n));
  }

done:
  if (result == TSDB_LOOKUP_FAILED) ESP_LOGE(TAG, "Could not look up the series of '%s'", data->measurement_name);
  if (of_field) {
    for (size_t i = 0; i < fields.count; i++) tsdb_series_id_list_free(&of_field[i]);
    free(of_field);
  }
  for (size_t t = 0; t < n; t++) tsdb_series_id_list_free(&tagged[t]);
  tsdb_string_list_free(&fields);
  return result;
}
