// timeseries_metadata.h

#ifndef TIMESERIES_METADATA_H
#define TIMESERIES_METADATA_H

#include "timeseries.h"
#include "timeseries_id_list.h" // Needed for timeseries_series_id_list_t
#include "timeseries_internal.h"
#include "timeseries_string_list.h"

#ifdef __cplusplus
extern "C" {
#endif

/**
 * @brief Load existing pages from flash into the in-memory page cache
 *        and ensure at least one active metadata page exists.
 *
 * @param db    Pointer to the timeseries database context
 * @return true if successful, false otherwise
 */
bool tsdb_load_pages_into_memory(timeseries_db_t *db);

/* A lookup that could not read all of the metadata (flash read failure, out of
 * memory) knows nothing about what it did not find. */
typedef enum { TSDB_LOOKUP_FOUND, TSDB_LOOKUP_ABSENT, TSDB_LOOKUP_FAILED } tsdb_lookup_t;

/**
 * @brief The measurement ID of a name. A caller that acts on a missing
 *        measurement (creates it, reports it as empty or deleted) must tell
 *        ABSENT from FAILED.
 */
tsdb_lookup_t tsdb_lookup_measurement_id(timeseries_db_t *db, const char *measurement_name, uint32_t *out_id);

/* The series IDs of a field, as tsdb_find_series_ids_for_field(). */
tsdb_lookup_t tsdb_lookup_series_ids_for_field(timeseries_db_t *db, uint32_t measurement_id, const char *field_name,
                                               timeseries_series_id_list_t *out_series_list);

/**
 * @brief Look for an existing measurement ID for the given measurement name.
 *
 * @param db                Pointer to the database context
 * @param measurement_name  Null-terminated measurement name string
 * @param out_id            Pointer to store the found measurement ID
 * @return true if found, false otherwise
 */
bool tsdb_find_measurement_id(timeseries_db_t *db, const char *measurement_name,
                              uint32_t *out_id);

/**
 * @brief Create a new measurement ID for the given measurement name and
 *        store an entry in the metadata.
 *
 * @param db                Pointer to the database context
 * @param measurement_name  Null-terminated measurement name string
 * @param out_id            Pointer to store the newly created measurement ID
 * @return true if creation succeeded, false otherwise
 */
bool tsdb_create_measurement_id(timeseries_db_t *db,
                                const char *measurement_name, uint32_t *out_id);


/**
 * @brief Look up the existing field type for a given 16-byte series ID. (Used
 *        by tests; the firmware uses tsdb_lookup_series_type_status().)
 *
 * @param db        Pointer to the database context
 * @param series_id 16-byte series identifier
 * @param out_type  Pointer to store the field type
 * @return true if found, false otherwise
 */
bool tsdb_lookup_series_type_in_metadata(timeseries_db_t *db,
                                         const unsigned char series_id[16],
                                         timeseries_field_type_e *out_type);

/**
 * @brief As tsdb_lookup_series_type_status(), but an error counts as "no such
 *        series". (Used by tests.)
 */
bool tsdb_lookup_series_type_cached(timeseries_db_t *db,
                                     const unsigned char series_id[16],
                                     timeseries_field_type_e *out_type);

typedef enum {
  TSDB_SERIES_TYPE_FOUND,   // *out_type is set
  TSDB_SERIES_TYPE_ABSENT,  // every metadata page was read: the series has no type (deleted)
  TSDB_SERIES_TYPE_UNKNOWN, // a metadata page could not be read or listed
} tsdb_series_type_status_t;

/**
 * @brief As tsdb_lookup_series_type_cached, but tells "no such series" apart
 *        from "could not read the metadata".
 */
tsdb_series_type_status_t tsdb_lookup_series_type_status(timeseries_db_t *db, const unsigned char series_id[16],
                                                         timeseries_field_type_e *out_type);

/**
 * @brief The types of many series in one scan of the metadata.
 *
 * @param types  Out, one per ID: the type, or TSDB_NO_SERIES_TYPE if the series
 *               has none (deleted).
 * @return false if a part of the metadata could not be read, or out of memory.
 */
#define TSDB_NO_SERIES_TYPE 0xFF
bool tsdb_lookup_series_types(timeseries_db_t *db, const timeseries_series_id_t *ids, size_t count, uint8_t *types);

/**
 * @brief Store a (series_id -> type) entry in the series type cache only if
 *        db->schema_gen still equals expected_gen (checked under
 *        type_cache_mutex). Prevents unlocked flash scans started before a
 *        delete or clear_all from poisoning type_cache afterwards.
 */
void tsdb_type_cache_store_if_gen(timeseries_db_t *db,
                                  const unsigned char series_id[16],
                                  timeseries_field_type_e type,
                                  uint32_t expected_gen);

/**
 * @brief Clear the series type cache and advance schema_gen under
 *        type_cache_mutex so in-flight metadata scans started before flash
 *        deletion finished cannot repopulate stale entries.
 */
void tsdb_clear_type_cache(timeseries_db_t *db);

/**
 * @brief Ensure the metadata has an entry for this series_id and field type.
 *        If it does not exist, creates it. If it exists with a conflicting
 *        type, returns false.
 *
 * @param db        Pointer to the database context
 * @param series_id 16-byte series identifier
 * @param field_type Type of the field (e.g., float, int)
 * @return true on success or if it already matches, false on error/conflict
 */
bool tsdb_ensure_series_type_in_metadata(timeseries_db_t *db,
                                         const unsigned char series_id[16],
                                         timeseries_field_type_e field_type);

/**
 * @brief Whether the index can hold these tags and this field (NULL: only the
 *        tags) of a measurement. Ask before anything is written: an insert that
 *        is refused must not leave a part of a new series behind.
 */
bool tsdb_index_keys_fit(uint32_t measurement_id, const char **tag_keys, const char **tag_values, size_t num_tags,
                         const char *field_name);

/**
 * @brief Insert or update tag indexing for a given series ID. Each tag
 * key-value pair is associated with the measurement ID so we can query later.
 *
 * @param db             Pointer to the database context
 * @param measurement_id Numeric measurement ID
 * @param tag_keys       Array of tag keys
 * @param tag_values     Array of corresponding tag values
 * @param num_tags       Number of tags
 * @param series_id      16-byte series identifier
 * @return true if successfully indexed, false otherwise
 */
bool tsdb_index_tags_for_series(timeseries_db_t *db, uint32_t measurement_id,
                                const char **tag_keys, const char **tag_values,
                                size_t num_tags,
                                const unsigned char series_id[16]);

/**
 * @brief Record that a given series ID belongs to (measurement_id, field_name).
 *        Internally, this upserts an index entry so that future queries can
 *        find all series for a measurement/field pair.
 *
 * @param db             Pointer to the database context
 * @param measurement_id Numeric measurement ID
 * @param field_name     The field key name
 * @param series_id      16-byte series identifier
 * @return true if successfully updated, false otherwise
 */
bool tsdb_index_field_for_series(timeseries_db_t *db, uint32_t measurement_id,
                                 const char *field_name,
                                 const unsigned char series_id[16]);

/**
 * @brief Look up all series IDs matching a given (measurement_id, tag_key,
 *        tag_value).
 *
 * @param db                Pointer to the database context
 * @param measurement_id    Numeric measurement ID
 * @param tag_key           The tag key to search for
 * @param tag_value         The tag value to match
 * @param out_series_list   A timeseries_series_id_list_t object to which
 *                          matching series IDs will be appended
 * @return true if one or more series IDs were found, false otherwise
 *
 * (Used by tests; queries use tsdb_collect_query_series().)
 */
bool tsdb_find_series_ids_for_tag(timeseries_db_t *db, uint32_t measurement_id,
                                  const char *tag_key, const char *tag_value,
                                  timeseries_series_id_list_t *out_series_list);

/* The same for a field. (Used by tests; the firmware uses
 * tsdb_lookup_series_ids_for_field().) */
bool tsdb_find_series_ids_for_field(
    timeseries_db_t *db, uint32_t measurement_id, const char *field_name,
    timeseries_series_id_list_t *out_series_list);

/**
 * @brief Retrieve all known measurement names (no duplicates).
 *
 * @param db               Pointer to the database context
 * @param out_measurements A string list to which measurement names are appended
 * @return true if at least one measurement was found, false otherwise
 */
bool tsdb_list_all_measurements(timeseries_db_t *db,
                                timeseries_string_list_t *out_measurements);

/**
 * @brief Retrieve all distinct field names for a given measurement ID.
 *
 * @param db              Pointer to the database context
 * @param measurement_id  Numeric measurement ID
 * @param out_fields      A string list to which field names are appended
 * @return true if at least one field name was found, false otherwise
 */
bool tsdb_list_fields_for_measurement(timeseries_db_t *db,
                                      uint32_t measurement_id,
                                      timeseries_string_list_t *out_fields);

bool timeseries_metadata_create_page(timeseries_db_t *db);

/**
 * @brief Give back the space of metadata pages without a live entry, keeping
 *        at least one metadata page.
 *
 * Runs once at start-up. Earlier firmware added an empty page for every insert
 * of a series it could not index, until the partition held little else. A page
 * that cannot be read completely stays. Readable by earlier firmware: a page
 * goes from active to obsolete, as after a metadata page compaction.
 */
void tsdb_release_empty_metadata_pages(timeseries_db_t *db);

/**
 * @brief Scan all metadata entries to find the maximum measurement ID.
 *        Used during init to restore next_measurement_id across reboots.
 *        Both measurement entries and the "<id>:..." keys of tag and field
 *        index entries count, so an ID whose measurement entry was lost
 *        (metadata page erased by init recovery) is never handed out again.
 *
 * @param db      Pointer to the database context
 * @param out_max Pointer to store the maximum measurement ID found (0 if none)
 * @return true if scan completed (including no metadata pages, max 0); false
 *         if the metadata pages could not be listed or read (OOM, or a flash
 *         read error: that page is recorded in db->init_faults). On false the
 *         maximum is unknown: timeseries_init fails rather than guess it.
 */
bool tsdb_find_max_measurement_id(timeseries_db_t *db, uint32_t *out_max);

bool tsdb_find_all_series_ids_for_measurement(
    timeseries_db_t *db, uint32_t measurement_id,
    timeseries_series_id_list_t *out_series_list);

/**
 * @brief Soft-delete a metadata entry at the given offset.
 */
bool tsdb_soft_delete_entry(timeseries_db_t *db, uint32_t page_offset,
                            uint32_t current_entry_offset);

bool tsdb_replace_seriesid_list_entry(timeseries_db_t *db,
                                      uint32_t old_page_offset,
                                      uint32_t old_entry_offset,
                                      timeseries_keytype_t key_type,
                                      const char *key,
                                      const unsigned char *series_ids,
                                      size_t series_id_count);

/**
 * @brief Remove all metadata entries (MEASUREMENT, TAGINDEX, FIELDLISTINDEX)
 *        belonging to the named measurement.
 */
bool tsdb_remove_measurement_from_metadata(timeseries_db_t *db,
                                            const char *measurement_name);

/**
 * @brief Get all tag key-value pairs for a given measurement ID.
 *        Caller must free the returned array and its strings.
 */
bool timeseries_metadata_get_tags_for_measurement(
    timeseries_db_t *db, uint32_t measurement_id,
    tsdb_tag_pair_t **out_tags, size_t *out_num_tags);

/**
 * @brief Measurement-ID cache (db->meas_cache). The caller holds
 *        db->flash_write_mutex (when it exists) across the call.
 */
bool tsdb_meas_cache_lookup(timeseries_db_t *db, const char *measurement_name,
                            uint32_t *out_id);
void tsdb_meas_cache_store(timeseries_db_t *db, const char *measurement_name,
                           uint32_t id);

/**
 * @brief Gather, in ONE scan of the metadata pages, the series IDs a query
 *        needs. Same matching rules as tsdb_find_series_ids_for_tag() and
 *        tsdb_find_series_ids_for_field(), same order.
 *
 * @param tag_series  num_tags initialised lists; tag_series[i] receives the IDs
 *                    of tag "<measurement_id>:tag_keys[i]:tag_values[i]".
 * @param fields      Field names. With discover_fields, every field of the
 *                    measurement is appended in first-seen order (as
 *                    tsdb_list_fields_for_measurement() does).
 * @param field_series On success, a malloc'd array of fields->count lists,
 *                    parallel to fields->items; the caller frees each list
 *                    and the array.
 * @return false on OOM (outputs may then be partial; *field_series is still
 *         owned by the caller if non-NULL). Missing metadata is not an error.
 */
bool tsdb_collect_query_series(timeseries_db_t *db, uint32_t measurement_id,
                               const char **tag_keys, const char **tag_values,
                               size_t num_tags,
                               timeseries_series_id_list_t *tag_series,
                               timeseries_string_list_t *fields,
                               bool discover_fields,
                               timeseries_series_id_list_t **field_series);

#ifdef __cplusplus
}
#endif

#endif // TIMESERIES_METADATA_H
