#pragma once
#include "timeseries.h"
#include "timeseries_internal.h"
#include "timeseries_metadata.h"

/**
 * @brief The series that has exactly the tags of an insert, stored under
 *        another order of them.
 *
 * A series is identified by its tags in the order in which they were given
 * when it was new. Callers whose order varies (a Lua table has none; the
 * binding sorts it) reach the stored series through this instead of starting
 * another one beside it, which every query would have to read as well.
 *
 * Of several stored orders one whose values are of `type` is preferred;
 * otherwise the result is always the same one.
 *
 * @param id         Out: the stored series, if FOUND.
 * @param same_type  Out: whether its values are of `type`.
 * @return ABSENT also for fewer than two tags, or more than six. The caller
 *         holds flash_write_mutex. One scan of the metadata.
 */
tsdb_lookup_t tsdb_lookup_series_in_any_order(timeseries_db_t *db, uint32_t measurement_id,
                                              const timeseries_insert_data_t *data, size_t field,
                                              timeseries_field_type_e type, unsigned char id[16], bool *same_type);
