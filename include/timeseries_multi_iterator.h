#ifndef TIMESERIES_MULTI_ITERATOR_H
#define TIMESERIES_MULTI_ITERATOR_H

#include "timeseries_points_iterator.h"
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct multi_points_sub_iter_t {
  timeseries_points_iterator_t *sub_iter;
  uint64_t current_ts;
  timeseries_field_value_t current_val;
  uint64_t current_revision;
  uint32_t page_seq;
  uint32_t rank; ///< decides ties of timestamp and revision: the highest wins
  bool valid;
} multi_points_sub_iter_t;

/**
 * @brief Records that a multi-points iterator opens itself, each when the merge
 *        reaches it, and closes again when they are used up.
 *
 * Entries are numbered by ascending start.
 */
typedef struct {
  void *ctx;
  size_t count;
  /** No point of entry i is earlier than this. */
  uint64_t (*start)(void *ctx, size_t i);
  /** See multi_points_sub_iter_t.rank. */
  uint32_t (*rank)(void *ctx, size_t i);
  /** Initialise *iter on entry i. On failure nothing stays allocated. */
  bool (*open)(void *ctx, size_t i, timeseries_points_iterator_t *iter);
  /** May be NULL. Called if an entry could not be opened: whether that was
   *  because the entries are out of date, and there are new ones now. These hold
   *  the points from `from` on; *count is their number. */
  bool (*renew)(void *ctx, uint64_t from, size_t *count);
} timeseries_points_source_t;

typedef struct timeseries_multi_points_iterator_t {
  multi_points_sub_iter_t *subs;
  size_t *heap;     ///< min-heap of sub-indexes
  size_t heap_size; ///< how many valid sub-iterators remain
  size_t sub_count;

  bool valid;

  // Only with timeseries_multi_points_iterator_init_source(). The iterator
  // then owns its sub-iterators, and subs[] holds the open ones only.
  bool failed; ///< an entry could not be opened, or not read to its end for lack of
               ///< memory: the points returned are not all
  timeseries_points_source_t source;
  size_t next_entry;   ///< first entry not opened yet
  uint64_t next_start; ///< its start
  uint64_t next_ts;    ///< no point that is still to be returned is earlier
  size_t sub_cap;      ///< allocated length of subs, heap, dedup_buffer, free_subs
  size_t *free_subs;   ///< indexes below sub_count that are not in use
  size_t free_count;

  // Pre-allocated deduplication buffer (Fix #1.4)
  size_t *dedup_buffer;
  size_t dedup_buffer_cap;
} timeseries_multi_points_iterator_t;

/**
 * @brief Initialize a multi-points iterator that merges multiple
 *        timeseries_points_iterator_t sub-iterators. Persisted revisions take
 *        precedence over page_seqs. The page_seqs array may be NULL, in which
 *        case unversioned ties use input order. (Used by tests; queries use
 *        timeseries_multi_points_iterator_init_source().)
 */
bool timeseries_multi_points_iterator_init(
    timeseries_points_iterator_t **sub_iters, const uint32_t *page_seqs,
    size_t sub_count, timeseries_multi_points_iterator_t *out_iter);

/**
 * @brief As timeseries_multi_points_iterator_init, but over records that are
 *        opened on demand: memory follows the number of records that overlap
 *        in time, not the number of records.
 *
 * Returns the same points in the same order as opening all entries at once.
 * Allocates nothing yet. If an entry cannot be opened, or holds a point
 * earlier than its start, next() and peek() end and `failed` is set.
 */
bool timeseries_multi_points_iterator_init_source(
    const timeseries_points_source_t *source,
    timeseries_multi_points_iterator_t *out_iter);

/**
 * @brief Return the next (timestamp,value) from this multi-iterator in
 *        ascending timestamp order. If multiple sub-iterators share the
 *        same timestamp, the highest revision (or legacy page_seq) wins; equal priorities choose
 *        the later input iterator. Peek uses the same rule.
 */
bool timeseries_multi_points_iterator_next(
    timeseries_multi_points_iterator_t *multi_iter, uint64_t *out_ts,
    timeseries_field_value_t *out_val);

/**
 * @brief A proper "peek" function that returns the next (timestamp,value)
 *        that would be returned by `..._next()` but does *not* consume it.
 *        If no data remain, returns false.
 */
bool timeseries_multi_points_iterator_peek(
    timeseries_multi_points_iterator_t *multi_iter, uint64_t *out_ts,
    timeseries_field_value_t *out_val);

/**
 * @brief Deinit the multi-points iterator. Frees its arrays, and the open
 *        sub-iterators if it opened them itself (init_source); those passed to
 *        timeseries_multi_points_iterator_init stay the caller's.
 */
void timeseries_multi_points_iterator_deinit(
    timeseries_multi_points_iterator_t *multi_iter);

#ifdef __cplusplus
}
#endif

#endif // TIMESERIES_MULTI_ITERATOR_H
