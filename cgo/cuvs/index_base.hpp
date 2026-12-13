/* 
 * Copyright 2021 Matrix Origin
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include "device_memory.hpp"
#include "helper.h"
#include "host_memory.hpp"

#include <filesystem>
#include "index_cost.hpp"


#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-parameter"
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
#pragma GCC diagnostic ignored "-Wmissing-field-initializers"
#include <raft/core/bitset.cuh>
#include <raft/core/copy.cuh>
#include <raft/core/resources.hpp>
#include <raft/core/device_mdspan.hpp>
#include <thrust/fill.h>
#include <thrust/functional.h>
#include <thrust/transform.h>
#pragma GCC diagnostic pop

#include "cuvs_types.h"
#include "cuvs_worker.hpp"
#include "filter.hpp"
#include "quantize.hpp"
#include "json.hpp"
#include <cuvs/distance/distance.hpp>
#include <vector>
#include <string>
#include <memory>
#include <shared_mutex>
#include <algorithm>
#include <atomic>
#include <fstream>
#include <limits>
#include <numeric>
#include <map>
#include <mutex>
#include <unordered_map>
#include <sys/stat.h>
#include <cerrno>
#include <iostream>

namespace matrixone {

// kStagingReserveFloorRowsNs / staging_grow_rows are the staging arenas' growth
// rule, at namespace scope so a test can walk the REAL sequence rather than
// restate it. `want` is the row count that must fit, `bound` is
// staging_bound_rows(): double from a floor, cap at the bound, never go below
// what is needed.
//
// The Go planner (memory.HostRowsFittingStaged) deliberately does NOT mirror this
// schedule. It charges 2x the staged row cost, which is correct for any schedule
// because the superseded buffer can never exceed `bound`. This is exposed so the
// two can be checked against each other, not so the planner can copy it.
inline constexpr uint64_t kStagingReserveFloorRowsNs = 4096;

inline uint64_t staging_grow_rows(uint64_t want, uint64_t bound) {
    uint64_t g = std::max<uint64_t>(want * 2, kStagingReserveFloorRowsNs);
    g = std::min<uint64_t>(g, bound);
    return std::max<uint64_t>(g, want);                     // never below what we need
}


using ::distance_type_t;
using ::quantization_t;
using ::distribution_mode_t;

// =============================================================================
// gpu_index_base_t — Developer Guide
// =============================================================================
//
// OVERVIEW
// --------
// gpu_index_base_t<B, T, BuildParams, IdT> is the CRTP-style base class shared by
// all three GPU index types:
//
//   gpu_ivf_flat_t<T>   (IdT = int64_t)   // base hardcoded to float
//   gpu_ivf_pq_t<B, T>  (IdT = int64_t)   // B = base/source element type, T = storage type
//   gpu_cagra_t<B, T>   (IdT = uint32_t)  // B = base/source element type, T = storage type
//
// It provides:
//   - Pre-build vector buffering (flattened_host_dataset)
//   - External-ID mapping (host_ids / id_to_index_)
//   - Soft-delete bitset (host + per-device GPU cache)
//   - Scalar quantizer for 1-byte types
//   - Serialization helpers (save/load ids, bitset, manifest)
//   - Worker lifecycle management
//
//
// LIFECYCLE
// ---------
// Every index goes through these stages in order:
//
//   1. Construct   — allocates host buffers, creates worker
//   2. start()     — starts worker threads and GPU resources
//   3. add_chunk() / add_chunk_float()
//                  — fills flattened_host_dataset (pre-build only)
//   4. build()     — uploads dataset to GPU, runs cuVS build, sets is_loaded_=true,
//                    clears flattened_host_dataset, calls init_deleted_bitset()
//   5. search() / search_float()
//                  — concurrent reads, no lock during GPU work
//   6. extend() / extend_float()
//                  — serialized by extend_mutex_; updates count+current_offset_
//                    under unique_lock after GPU work completes
//   7. delete_id() — soft-delete under unique_lock; increments bitset_version_
//   8. destroy()   — stops worker, frees GPU resources
//
// Calling extend() or delete_id() before build() is an error (throws).
// Calling add_chunk() after build() is an error (throws).
//
//
// DISTRIBUTION MODES
// ------------------
// SINGLE_GPU (default)
//   - One GPU, one cuVS index object (index_ unique_ptr).
//   - build: submit_main() + wait()
//   - search: submit() (round-robin load-balance across search threads)
//   - extend: submit_main() + wait(); GPU sequential indices required for cuVS.
//
// REPLICATED
//   - N GPUs, each holds a full copy of the index in replicated_indices_[rank].
//   - build: submit_all_devices() — concurrent build on all GPUs.
//   - search: submit() — dispatches to any GPU, uses per-thread cached index ptr.
//   - extend: submit_all_devices() — concurrent extend on all GPUs; set_ids() is
//             called ONCE (in extend(), not extend_internal()) after all GPUs done.
//   - WARNING: dataset_device_ptr_ / replicated_datasets_ are stale after extend
//              and must be reset immediately under unique_lock.
//
// SHARDED
//   - N GPUs, each holds a disjoint slice of the index.
//   - build: submit_all_devices() — each GPU builds its shard.
//   - search: submit_all_devices_no_wait() — all shards searched in parallel,
//             results merged via merge_sharded_results().
//   - extend: routes new rows to the last shard via submit_to_rank(last_rank).
//             shard-local seq_ids = [old_last_shard_size .. old_last_shard_size+n_rows).
//             replicated_datasets_[last_rank] erased (stale); other shards' entries untouched.
//   - SHARDED shard sizing: rows_per_shard is rounded DOWN to a multiple of 32
//     (i.e., (count / num_shards) & ~31). The last shard absorbs the remainder.
//     This is required for word-aligned bitset slicing in sync_shard_bitset().
//     The same rounded value must be used in both build_internal and search_internal.
//
//
// LOCKING RULES  (see also CLAUDE.md for the full table)
// -------------
// mutex_ is a std::shared_mutex covering all shared host-side state:
//   - is_loaded_, count, current_offset_
//   - host_ids, id_to_index_
//   - deleted_bitset_
//   - replicated_indices_, replicated_datasets_
//   - dataset_device_ptr_
//
// Use shared_lock  for: reading a pointer, checking is_loaded_, reads in search.
// Use unique_lock  for: any write to the above; count/current_offset_ increment.
// NO lock during GPU operations (build, extend, search kernel launch).
//
// extend_mutex_ (std::mutex, in derived classes) serializes concurrent extend()
// calls so that set_ids() offsets and GPU execution order always agree.
// It is acquired AFTER checking is_loaded_ under unique_lock, and held across
// the entire GPU operation + count update.
//
// Per-device bitset caches each have their own std::mutex (device_bitset_cache_t::mutex)
// protected by a double-check pattern: check version, acquire device mutex, recheck.
// The main mutex_ is acquired as shared_lock inside the device mutex to read
// deleted_bitset_ safely.
// Lock order for search/sync path: device_bitsets_mutex_ → device mutex → mutex_ (shared).
//   device_bitsets_mutex_ is released before mutex_ is acquired (lookup only), so the
//   effective nesting is: device mutex → mutex_ (shared).
// Lock order for init/load path: mutex_ (unique) is acquired first, then released before
//   device_bitsets_mutex_ or device_shard_bitsets_mutex_.  These two never overlap.
//
//
// ID MAPPING
// ----------
// Two modes, cannot mix within one index:
//
// Sequential IDs (host_ids is empty):
//   - Vectors are addressed by their insertion order (0, 1, 2, ...).
//   - delete_id(k) marks internal position k.
//   - search results are returned as raw internal positions.
//
// Custom IDs (host_ids non-empty, set via set_ids() or add_chunk(ids)):
//   - host_ids[internal_pos] = external_id
//   - id_to_index_[external_id] = internal_pos  (reverse map)
//   - delete_id(external_id) looks up id_to_index_ to find internal pos.
//   - search results are translated: neighbors[i] = host_ids[raw_result[i]].
//   - set_ids() must only be called under unique_lock (or before build).
//
//
// SOFT-DELETE BITSET
// ------------------
// deleted_bitset_ is a host vector<uint32_t> acting as a packed bit array.
// Bit layout: bit j = (deleted_bitset_[j/32] >> (j%32)) & 1
//   1 = alive (valid), 0 = deleted.
//
// Lifecycle:
//   - init_deleted_bitset() is called from build() after is_loaded_ = true.
//     Allocates ceil(current_offset_ / 32) words, all set to ~0U (all alive).
//   - delete_id() clears the bit for the target position and increments
//     deleted_count_ and bitset_version_.
//   - Before each GPU search, if deleted_count_ > 0, the host bitset is synced
//     to a per-device raft::core::bitset via sync_device_bitset() (non-SHARDED)
//     or sync_shard_bitset() (SHARDED). Uses version-based double-check caching.
//
// SHARDED bitset slicing (sync_shard_bitset):
//   Because SHARDED shards search shard-local IDs (0..shard_sz), the bitset
//   passed to the cuVS filter must be indexed locally.  sync_shard_bitset()
//   copies the word-aligned slice deleted_bitset_[start_word .. start_word+n_words)
//   where start_word = shard_offset / 32.  This works because rows_per_shard
//   is always a multiple of 32 (see above), so start_word is always an integer.
//
//
// QUANTIZER  (1-byte types only: int8_t, uint8_t)
// ------------------------------------------------
// scalar_quantizer_t<B> quantizer_ maps source-type B values into the storage
// range [min, max] and packs them into int8/uint8.
//
// Training (on the ORIGINAL float/half source data only):
//   - add_chunk_float() / add_chunk_quantize() buffer their raw B chunks in
//     staging_data_/staging_spans_; flush_pending_float_chunks_internal() — invoked at
//     build time via train_quantizer_if_needed() — trains the quantizer on ALL
//     buffered rows at once, then quantizes them into storage. (No "first chunk"
//     or 500-sample heuristic; the full buffered set is used.)
//
//     DECISION — prefix training is intentional, WON'T FIX (owner: cpegeric).
//     The buffered set is the first `quantizer_train_limit` source rows (an
//     ORDER-independent scan prefix, plumbed from the SQL WITH option). A review
//     raised that a small limit trains [min,max] on a non-representative prefix
//     and degrades search on out-of-range vectors. This is by design and accepted:
//     the limit is fully user-controlled — set quantizer_train_limit high enough
//     (up to a full-table scan) to train on a representative sample. Nothing caps
//     it, so there is no correctness loss the engine can or should force. Do not
//     re-raise; do not add an automatic full-scan fallback (it would defeat the
//     bounded-memory / bounded-time purpose of the limit).
//   - The quantizer is NEVER trained from flattened_host_dataset: for a 1-byte T
//     that buffer holds only storage bytes, so training on it would learn the
//     COMPRESSED range, not the original float range.
//   - A pre-quantized index (rows added via add_chunk(T*), with no original
//     floats and no set_quantizer()) therefore leaves the quantizer UNTRAINED.
//     Base-typed (B) search/extend on it requires an explicit range via
//     set_quantizer() first — quantize_query() (search) and
//     upload_float_matrix_as_T() (extend) throw "quantizer not trained" otherwise.
//
// Extended/searched vectors must lie within the trained [min, max] range; values
// outside it are clamped and produce degraded search quality.
//
//
// SERIALIZATION  (save_dir / load_dir)
// ------------------------------------
// save_dir(dir) writes:
//   manifest.json    — metadata (type, quantization, dim, count, components list)
//   index.<fmt>      — cuVS index serialized by the derived class
//   ids.bin          — host_ids (omitted if sequential IDs)
//   quantizer.bin    — quantizer params (omitted if not trained)
//   bitset.bin       — deleted_bitset_ (omitted if no deletions)
//
// load_dir(dir) reads manifest.json, deserializes each component, then calls
// init_deleted_bitset() to recreate GPU caches.
//
// =============================================================================

/**
 * Map a cuvs-returned raw neighbor index to its external pkid (or -1 sentinel).
 *
 * cuvs::neighbors::*::search may return junk values (e.g. UINT32_MAX cast to
 * int64) in unfilled neighbor slots when `limit` exceeds the available count,
 * or when a filter excludes everything. Result rows beyond the available
 * neighbors are undefined — unguarded `host_ids[raw]` walks past the vector
 * and segfaults.
 *
 * Use this helper for every post-search host_ids subscript:
 *   - returns -1 when `raw` is outside `[0, data_size)` — this is the
 *     primary guard against cuvs sentinel/junk values;
 *   - returns `raw + offset` directly when `host_ids` is empty (implicit-id
 *     mode, used in SHARDED-without-custom-IDs);
 *   - otherwise returns `host_ids[raw + offset]`, with a defensive
 *     out-of-range fallback to -1.
 *
 * `raw`       — value from `search_res.neighbors[i]` (cuvs's local index).
 * `offset`    — 0 for non-SHARDED; in SHARDED mode the prefix sum of
 *               preceding shard sizes (`sum(shard_sizes_[0..rank-1])`).
 * `data_size` — count of vectors backing `raw`'s local index space:
 *               `this->count` for non-SHARDED, `this->shard_sizes_[rank]`
 *               for SHARDED. The `raw < data_size` check catches cuvs
 *               junk (UINT32_MAX etc.) without depending on host_ids.
 * `host_ids`  — local-id → pkid table; empty for implicit-id indexes.
 */
template <typename IdT>
inline int64_t map_neighbor_id(int64_t raw, int64_t offset,
                               int64_t data_size,
                               const std::vector<IdT>& host_ids) {
    if (raw < 0 || raw >= data_size) return -1;
    const int64_t global_pos = raw + offset;
    if (host_ids.empty()) return global_pos;
    // Defensive: host_ids.size() should equal sum of all shard sizes when
    // populated, so global_pos is in range by construction once raw passed
    // the data_size guard. Keep the check explicit to fail-safe.
    if (global_pos >= static_cast<int64_t>(host_ids.size())) return -1;
    return static_cast<int64_t>(host_ids[global_pos]);
}

// =============================================================================
// Top-k clamp + sentinel-padding helpers (peers of map_neighbor_id).
//
// cuVS rejects k > index_size. The Go planner over-fetches (5× LIMIT for small
// limits, see pkg/sql/plan/apply_indices.go:84) to compensate for post-filter
// dropouts, which on small indexes pushes k past the row count. Each cuVS
// wrapper search clamps k via clamp_k_to_index_size(limit, shard_sz), runs
// the search at the clamped k, then pads tail slots with (-1, FLT_MAX) so the
// externally-visible buffer shape stays (num_queries × limit). map_neighbor_id
// above already passes -1 through (raw < 0 → -1). Sentinel values match the
// existing convention (helper.h cpu_topk_merge_sharded pads with (-1, FLT_MAX);
// apply_host_post_filter_locked uses FLT_MAX).
// =============================================================================


inline uint32_t clamp_k_to_index_size(uint32_t limit, uint64_t shard_sz) {
    return static_cast<uint32_t>(
        std::min<uint64_t>(static_cast<uint64_t>(limit), shard_sz));
}

// ivf_probed_rows_lower_bound bounds the neighbors a search of n_probes lists of an IVF index
// may request: the sum of its n_probes smallest lists, empty ones included, since cuVS selects
// lists by centroid distance whatever their size. When that sum is 0 and the index holds rows,
// the bound is its smallest non-empty list. accum_sorted is the index's list sizes summed in
// descending order (n_lists + 1 entries, accum_sorted[i] = the i largest lists), as cuVS keeps
// it on the host. Asked for more neighbors than its probed lists hold, cuVS returns slots that
// are not neighbors, not the kOutOfBoundsRecord it documents: ivf_flat repeats an id with an
// infinite distance, ivf_pq returns real ids with wrong distances.
template <typename IdxT>
inline uint64_t ivf_probed_rows_lower_bound(const IdxT* accum_sorted, uint32_t n_lists, uint32_t n_probes) {
    if (accum_sorted == nullptr || n_lists == 0) return 0;
    const uint32_t p = std::min(n_probes, n_lists);
    const IdxT total = accum_sorted[n_lists];
    const IdxT largest = accum_sorted[n_lists - p];
    if (total > largest) return static_cast<uint64_t>(total - largest);
    if (p == 0 || total == 0) return 0;
    uint32_t non_empty = n_lists;
    while (accum_sorted[non_empty] == accum_sorted[non_empty - 1]) --non_empty;
    return static_cast<uint64_t>(accum_sorted[non_empty] - accum_sorted[non_empty - 1]);
}

// Scatter a tightly-packed (num_queries × effective_k) device->host result
// into a strided (num_queries × limit) destination, padding each row's tail
// [effective_k, limit) with (neighbor_sentinel, FLT_MAX). NeighborT is
// int64_t for IVF/BF and uint32_t for CAGRA's raw_neighbors.
template <typename NeighborT>
inline void scatter_with_padding(NeighborT*       dst_neighbors,
                                 float*           dst_distances,
                                 const NeighborT* src_neighbors,
                                 const float*     src_distances,
                                 uint64_t         num_queries,
                                 uint32_t         limit,
                                 uint32_t         effective_k,
                                 NeighborT        neighbor_sentinel) {
    const float kDistSentinel = std::numeric_limits<float>::max();
    for (uint64_t q = 0; q < num_queries; ++q) {
        if (effective_k > 0) {
            std::memcpy(dst_neighbors + q * limit,
                        src_neighbors + q * effective_k,
                        static_cast<size_t>(effective_k) * sizeof(NeighborT));
            std::memcpy(dst_distances + q * limit,
                        src_distances + q * effective_k,
                        static_cast<size_t>(effective_k) * sizeof(float));
        }
        std::fill(dst_neighbors + q * limit + effective_k,
                  dst_neighbors + (q + 1) * limit,
                  neighbor_sentinel);
        std::fill(dst_distances + q * limit + effective_k,
                  dst_distances + (q + 1) * limit,
                  kDistSentinel);
    }
}

// All-sentinel fill for the empty-shard early-return (effective_k == 0).
template <typename NeighborT>
inline void fill_all_sentinel(NeighborT* neighbors, float* distances,
                              size_t count, NeighborT neighbor_sentinel) {
    std::fill_n(neighbors, count, neighbor_sentinel);
    std::fill_n(distances, count, std::numeric_limits<float>::max());
}

// Post-process a search result's distances in place:
//   - InnerProduct: flip the sign. cuvs returns the inner product (larger is
//     closer); negating it gives MO's inner_product distance, -dot (smaller is
//     closer). See docs/sql/vector-distance-functions.md.
//   - quantized L2 (dequant_factor != 1): rescale the quantized-domain distance
//     back to the base (f32) scale, so a 1-byte (int8/uint8) main index merges
//     on the same scale as the base-typed CDC overflow brute force. The factor
//     comes from quantized_l2_dequant_factor() (1/scalar^2 for squared L2). IP
//     and L2-dequant are mutually exclusive — IP/cosine + int8/uint8 is rejected
//     at plan time (an affine quantizer is not a pure rescale for IP/cosine).
// ±FLT_MAX sentinels (padded / filtered-out slots from scatter_with_padding or
// fill_all_sentinel above) are preserved. No-op for plain f32/f16 L2.
inline void transform_distance(distance_type_t metric,
                               float* distances, size_t count,
                               double dequant_factor = 1.0) {
    const bool flip    = (metric == DistanceType_InnerProduct);
    const bool rescale = (dequant_factor != 1.0);
    if (!flip && !rescale) return;
    const float kSentinel = std::numeric_limits<float>::max();
    for (size_t i = 0; i < count; ++i) {
        if (distances[i] == kSentinel || distances[i] == -kSentinel) continue;
        if (flip) distances[i] *= -1.0f;
        else      distances[i] = static_cast<float>(static_cast<double>(distances[i]) * dequant_factor);
    }
}

// Convenience overload for the persistent-index path where distances live in
// a std::vector. Same semantics as the (float*, size_t) form.
inline void transform_distance(distance_type_t metric,
                               std::vector<float>& distances,
                               double dequant_factor = 1.0) {
    transform_distance(metric, distances.data(), distances.size(), dequant_factor);
}

// Output of gpu_index_base_t::build_filter_host_mask for rows
// [start_row, start_row + shard_sz): bit p is set when row start_row + p passes
// the predicates and the membership and is not deleted. `mask` is empty unless
// `has_filter`. `deletes_only` distinguishes the no-user / has-deletes case:
// the caller resolves the device bitset via acquire_delete_bitset_device on a
// worker thread instead of uploading anything.
struct host_mask_bundle_t {
    std::vector<uint32_t> mask;
    uint64_t              popcount = 0;
    bool                  has_filter = false;
    bool                  deletes_only = false;
};

// The masks gpu_index_base_t::prepare_bitset builds for one search: one per
// shard for a SHARDED index, one otherwise. Only the index that built it
// (owner) searches with it. A search copies the mask pointers, so freeing it
// does not end a running search.
struct prepared_bitset_t {
    const void*                                      owner = nullptr;
    std::vector<std::shared_ptr<host_mask_bundle_t>> masks;
};

/**
 * @brief Base class for GPU-based vector indices (IVF-Flat, IVF-PQ, CAGRA).
 *
 * See the Developer Guide block above for full details on lifecycle, locking,
 * distribution modes, ID mapping, and the soft-delete bitset system.
 *
 * @tparam B           Base/query/quantizer-SOURCE element type: float or half
 * @tparam T           Storage element type: float, half (__half), int8_t, uint8_t
 * @tparam BuildParams Index-specific build parameter struct
 * @tparam IdT         Neighbor ID type: int64_t (IVF) or uint32_t (CAGRA)
 */
template <typename B, typename T, typename BuildParams, typename IdT = int64_t>
class gpu_index_base_t {
public:
    using base_type    = B;
    using storage_type = T;
    // ---- Index configuration (immutable after build) ----
    uint32_t dimension = 0;          ///< Vector dimensionality
    distance_type_t metric;          ///< Distance metric (L2, IP, cosine, ...)
    BuildParams build_params;        ///< Index-type-specific build parameters
    std::vector<int> devices_;       ///< GPU device IDs to use
    distribution_mode_t dist_mode;   ///< SINGLE_GPU / REPLICATED / SHARDED

    // ---- Mutable counters (protected by mutex_) ----
    uint64_t count = 0;              ///< cap(): total allocated slots (after build = total vectors)
    // current_offset_: number of vectors actually inserted; len() reads this.
    // Before build: incremented by add_chunk(). After build: incremented by extend().
    // Invariant: current_offset_ <= count always holds after build.

    // ---- Pre-build host buffer (cleared after build()) ----
    // Holds raw T vectors [count x dimension] during the add_chunk phase.
    // Released immediately after build_internal() completes to free host RAM.
    std::vector<T> flattened_host_dataset;

    // ---- Staging arena for quantizer training (1-byte storage only) ----
    //
    // When T is int8_t/uint8_t the quantizer is an affine map q(x)=round(x*mul+add)
    // derived from a [min,max] range, so NOTHING can be encoded until that range
    // exists. Until then rows can only be held raw. Staging stops at
    // quantizer_train_limit_ rows; the flush trains on them and quantizes them
    // into flattened_host_dataset, and every row after that is mapped on arrival.
    //
    // WHY NOT TWO PASSES (sample+train, then re-read and encode)?
    // Not available at this layer. Rows arrive ONE PER CALL across the cgo
    // boundary, and chunk_data points into Go-owned memory valid only for that
    // call — the index cannot retain it, let alone replay it. The source is a
    // SQL scan driven by the table function; re-reading means re-executing that
    // query, which is the caller's business and something this class has no
    // handle on. So within this layer there are exactly two options: retain
    // every row until training, or train on what has arrived so far.
    //
    // WHY NOT RETAIN EVERYTHING?
    // That is O(N*sizeof(B)) host memory — 3.07 GB of raw f32 for a 1M x 768
    // build, on top of the 768 MB quantized result. It is what OOM-killed
    // mo-service at 20.2 GB RSS and is the reason this staging bound exists. It
    // buys a strided sample over the whole table, which is only worth paying for
    // if arrival order correlates with value.
    //
    // WHY A PREFIX IS SOUND.
    // Two separate arguments, and they do different work:
    //   * Contract. The build scan has no ORDER BY, so the engine owes no
    //     ordering and nothing downstream may assume one. This is what makes
    //     training on arrival order PERMISSIBLE — we are not breaking a promise,
    //     because none was made. Note it is "unspecified", not "guaranteed
    //     unsorted": an engine may legitimately return storage order.
    //   * Practice. Bulk ingest and the build scan are both PARALLEL, so the
    //     first N arrivals are interleaved across the table rather than being
    //     the head of it. Measured directly: a 1M-row table loaded from a
    //     STRICTLY value-ordered CSV (value == id, ascending) returns its first
    //     200k arrivals spanning ids [49153, 983040] — 93% of the value range.
    //     That is what makes the sample representative, and therefore what
    //     protects RECALL. Note the effect is size-dependent: the same test at
    //     20k rows stayed in file order ([1,1000] for the first 1000), because
    //     parallelism does not engage on a small load. Small tables are also
    //     where the whole table fits under the staging bound and the question
    //     does not arise.
    // Measured on wiki 1M, this design vs the old full-table strided sample:
    // cagra f32+int8 0.9378 vs 0.9407, cagra f16+int8 0.9400 vs 0.9377, ivfpq
    // f32+int8 0.8315 vs 0.8253 — within run-to-run noise in both directions,
    // with host staging down from ~3 GB to ~0.31 GB. That dataset is not
    // value-ordered, so it shows no regression here; it is not a proof for a
    // magnitude-sorted source.
    //
    // The one shape this does NOT cover is a caller handing over a large
    // value-ordered buffer in a SINGLE call — see the bulk shortcut in
    // ingest_quantized_rows, which trains from the caller's own buffer instead
    // and covers the whole chunk up to the VRAM cap.
    //
    // Only ever accessed from submit_main() tasks (serialised), so no extra
    // locking is needed beyond what those tasks already take.
    // (Fields are in protected: — see below.)

    // ---- External ID mapping ----
    // If non-empty: host_ids[internal_pos] = external_id.
    // If empty: internal positions are used directly as IDs.
    // Written under unique_lock (during build AND during extend() for post-build appends).
    // Must be read under shared_lock in search (extend() may append after build).
    std::vector<IdT> host_ids;

    // ---- Worker and GPU resource management ----
    std::unique_ptr<cuvs_worker_t> worker;  ///< Thread pool + CUDA stream pool
    int64_t batch_window_us_ = 0;           ///< Request-level batching window (µs); 0 = off. See dynamic_batching.hpp
    bool dynb_conservative_dispatch_ = false; ///< cuVS dynamic_batching conservative_dispatch flag
    mutable std::shared_mutex mutex_;       ///< Guards all shared host-side state (see Locking Rules)
    bool is_loaded_ = false;                ///< True once build() has completed successfully
    int build_device_id_ = 0;              ///< Primary GPU used for SINGLE_GPU mode
    std::vector<uint64_t> shard_sizes_;    ///< Per-shard row counts established at build time (SHARDED mode)

    // SINGLE_GPU: points to the device copy of the build dataset (stale after extend, reset then).
    std::shared_ptr<void> dataset_device_ptr_;

    // REPLICATED: per-device index and dataset pointers (device_id → shared_ptr<DerivedIndex>).
    // Keyed by device id. Written under unique_lock, read under shared_lock in search.
    std::map<int, std::shared_ptr<void>> replicated_indices_;
    std::map<int, std::shared_ptr<void>> replicated_datasets_;

    // ---- Soft-delete bitset (host side, protected by mutex_) ----
    // Packed uint32 array: bit j = 1 means position j is alive, 0 means deleted.
    // Indexed by internal position (0-based), NOT by external host_id.
    // Bit word: deleted_bitset_[j/32], bit position: j%32.
    std::vector<uint32_t> deleted_bitset_;
    uint64_t deleted_count_ = 0;            ///< Number of soft-deleted vectors
    std::atomic<uint64_t> bitset_version_{0}; ///< Incremented on every delete; drives cache invalidation

    // Per-device GPU cache for the full bitset (non-SHARDED modes).
    // Each entry is invalidated when bitset_version_ advances.
    // Double-check pattern: check version → lock device mutex → recheck → rebuild if stale.
    struct device_bitset_cache_t {
        std::shared_ptr<void> ptr;  ///< raft::core::bitset<uint32_t, int64_t>* (type-erased)
        uint64_t version = 0;       ///< Last known bitset_version_ when ptr was synced
        std::mutex mutex;           ///< Per-device lock for rebuilding (never held during GPU build)
    };
    std::mutex device_bitsets_mutex_;  ///< Guards the map itself (not individual entries)
    std::map<int, std::shared_ptr<device_bitset_cache_t>> device_deleted_bitsets_;

    // Per-shard GPU cache for shard-local bitset slices (SHARDED mode only).
    // Keyed by RANK (the shard index), NOT physical dev_id — consistent with
    // replicated_indices_/replicated_datasets_, which are also rank-keyed. In
    // SHARDED mode each rank owns one shard with its own shard_offset, so under
    // the gpu_multi_simulation [0,0,…] device list (multiple ranks → one physical
    // device) keying by dev_id made two shards collide on one cache entry and
    // reuse each other's bitset slice — wrong deletes for filtered SHARDED search.
    // On real multi-GPU rank == dev_id, so this is a no-op there.
    // Entry covers global positions [shard_offset, shard_offset+shard_sz);
    // bit j of the shard bitset = global bit (shard_offset + j).
    // shard_offset is always a multiple of 32 (enforced by rows_per_shard rounding at build).
    std::mutex device_shard_bitsets_mutex_;
    std::map<int, std::shared_ptr<device_bitset_cache_t>> device_shard_bitsets_;

    // ---- External-to-internal ID reverse map (protected by mutex_) ----
    // Populated by set_ids() / add_chunk(ids). id_to_index_[external_id] = internal_pos.
    // Used only when host_ids is non-empty.
    std::unordered_map<IdT, uint64_t> id_to_index_;

    // id_to_index_ is DERIVED state, built on demand rather than during ingest.
    //
    // delete_id() is its only reader, and the lifecycle above forbids delete_id()
    // before build(), so nothing can read it while a build is running. It is not
    // serialized either -- save_ids() writes host_ids alone, and load_ids() rebuilds
    // from that. Populating it per row during a build therefore cost one malloc per
    // row, plus rehash spikes, for a structure Pack() throws away: ~40 bytes/row of
    // host memory that no reader ever saw. On a narrow int8 vector that was more
    // than a fifth of the whole per-row host cost, which is capacity taken from the
    // index for nothing.
    //
    // INVARIANT: the map is either EMPTY (not built yet) or COMPLETE for host_ids.
    // id_index_built_ separates "empty because unbuilt" from "empty because there
    // are no ids", so an id-less index does not rebuild on every delete. Writers
    // extend the map only once it is built; ensure_id_index() materialises it the
    // first time a reader needs it.
    bool id_index_built_ = false;

    // ---- Host-resident filter columns for pre-filtered search (protected by mutex_) ----
    // Populated before build() via set_filter_columns() + add_filter_chunk().
    // Retained for the lifetime of the index — search-time predicate eval reads
    // directly from this store (see filter.hpp / eval_filter_bitmap_cpu).
    // Empty means the index has no INCLUDE columns and only unfiltered search applies.
    FilterStore filter_host_;

    // cost_ is this index's DEVICE cost model (index_cost.hpp). Each index type
    // constructs its own concrete cost in its constructor, so "what does a row
    // cost" and "what will this build peak at" have exactly one definition per
    // index and every caller -- the capacity planner and the build claim alike --
    // reads the same object.
    std::unique_ptr<matrixone::index_cost_base> cost_;

    // build_peak_bytes: what a build of `rows` rows is about to allocate. Routed
    // through cost_ so the claim cannot drift from the planner's model.
    // The per-index budget fraction, for the claim sites below and for
    // rows_fitting. 0 when no cost class is attached, which the governor reads as
    // "use the default".
    size_t budget_percent() const { return cost_ ? cost_->budget_percent() : 0; }

    size_t build_peak_bytes(uint64_t rows) const {
        return cost_ ? cost_->build_peak_bytes(rows) : 0;
    }

    gpu_index_base_t() = default;
    virtual ~gpu_index_base_t() {
        destroy();
    }
    
    // Helper to get or create a per-shard bitset cache info, keyed by RANK
    // (the shard index) so shards sharing one physical device under simulation
    // don't collide (see device_shard_bitsets_ declaration).
    std::shared_ptr<device_bitset_cache_t> get_device_shard_bitset_info(int rank) {
        std::lock_guard<std::mutex> lock(device_shard_bitsets_mutex_);
        auto it = device_shard_bitsets_.find(rank);
        if (it == device_shard_bitsets_.end()) {
            auto info = std::make_shared<device_bitset_cache_t>();
            device_shard_bitsets_[rank] = info;
            return info;
        }
        return it->second;
    }

    std::shared_ptr<device_bitset_cache_t> get_device_bitset_info(int dev_id) {
        std::lock_guard<std::mutex> lock(device_bitsets_mutex_);
        auto it = device_deleted_bitsets_.find(dev_id);
        if (it == device_deleted_bitsets_.end()) {
            auto info = std::make_shared<device_bitset_cache_t>();
            device_deleted_bitsets_[dev_id] = info;
            return info;
        }
        return it->second;
    }

    // Factor that rescales a quantized-domain L2 distance back to the base (f32)
    // scale, for transform_distance(). For 1-byte storage (int8/uint8) the index
    // computes L2 over the quantized vectors, where each element is
    // q(x)=scalar*x+offset with scalar=255/(max-min); the per-element offset is a
    // constant translation that cancels in a difference, so
    // ||q(a)-q(b)||^2 = scalar^2*||a-b||^2 (and scalar*||a-b|| for the sqrt
    // metrics). Returning 1/scalar^2 (resp. 1/scalar) undoes that, so a quantized
    // main-index distance lands on the SAME scale as the base-typed CDC overflow
    // brute force — otherwise mergeMultiResults compares scalar^2-scaled main
    // distances against base-scale overflow distances and the overflow rows
    // wrongly dominate the top-k. Also makes the reported l2_distance correct.
    //
    // Returns 1.0 (no-op) for plain f32/f16 storage, an untrained quantizer, a
    // degenerate range, or a non-L2 metric (IP/cosine are not a pure rescale
    // under an affine quantizer and are rejected at plan time).
    double quantized_l2_dequant_factor() const {
        if constexpr (sizeof(T) == 1) {
            if (!this->quantizer_.is_trained()) return 1.0;
            const double range = static_cast<double>(this->quantizer_.max()) -
                                 static_cast<double>(this->quantizer_.min());
            if (!(range > 0.0)) return 1.0;
            const double s = 255.0 / range; // scalar
            switch (this->metric) {
                case DistanceType_L2Expanded:
                case DistanceType_L2Unexpanded:
                    return 1.0 / (s * s); // distances are squared L2
                case DistanceType_L2SqrtExpanded:
                case DistanceType_L2SqrtUnexpanded:
                    return 1.0 / s;
                default:
                    return 1.0; // IP / cosine: scale alone can't reconcile them
            }
        }
        return 1.0;
    }

    // Sync a shard-local slice of the deleted bitset to device (SHARDED mode).
    // shard_offset must be a multiple of 32 (enforced at build time).
    // Bit j of the resulting device bitset = global bit (shard_offset + j).
    void sync_shard_bitset(int rank, uint64_t shard_offset, uint64_t shard_sz, raft::resources const& res) {
        auto info = get_device_shard_bitset_info(rank);
        uint64_t current_ver = bitset_version_.load();

        if (info->version < current_ver || !info->ptr) {
            std::lock_guard<std::mutex> lock(info->mutex);
            if (info->version < current_ver || !info->ptr) {
                std::shared_lock<std::shared_mutex> base_lock(mutex_);

                using bs_t = raft::core::bitset<uint32_t, int64_t>;
                // make_shared up front so a throwing raft::copy / thrust::fill_n
                // can't leak the bitset. Cast to shared_ptr<void> on the success
                // path; on throw the local shared_ptr destructs and frees.
                auto bs_owned = std::make_shared<bs_t>(res, static_cast<int64_t>(shard_sz));
                bs_t* bs = bs_owned.get();
                uint64_t n_words   = (shard_sz + 31) / 32;
                uint64_t start_word = shard_offset / 32; // always integer since shard_offset % 32 == 0

                if (deleted_bitset_.empty() || start_word >= deleted_bitset_.size()) {
                    // No deletions recorded in this shard's range — mark all alive
                    thrust::fill_n(raft::resource::get_thrust_policy(res),
                                   bs->data(), static_cast<int64_t>(n_words), ~0U);
                } else {
                    uint64_t avail      = deleted_bitset_.size() - start_word;
                    uint64_t copy_words = std::min(n_words, avail);
                    raft::copy(res,
                        raft::make_device_vector_view<uint32_t, int64_t>(bs->data(), static_cast<int64_t>(copy_words)),
                        raft::make_host_vector_view<const uint32_t, int64_t>(
                            deleted_bitset_.data() + start_word, static_cast<int64_t>(copy_words)));
                    if (copy_words < n_words) {
                        thrust::fill_n(raft::resource::get_thrust_policy(res),
                                       bs->data() + static_cast<int64_t>(copy_words),
                                       static_cast<int64_t>(n_words - copy_words), ~0U);
                    }
                }

                info->ptr     = std::static_pointer_cast<void>(bs_owned);
                info->version = current_ver;
            }
        }
    }

    // Helper to sync host bitset to device if stale. Should be called within search.
    void sync_device_bitset(int dev_id, raft::resources const& res) {
        auto info = get_device_bitset_info(dev_id);
        uint64_t current_ver = bitset_version_.load();

        if (info->version < current_ver || !info->ptr) {
            std::lock_guard<std::mutex> lock(info->mutex);
            if (info->version < current_ver || !info->ptr) {
                std::shared_lock<std::shared_mutex> base_lock(mutex_);

                using bs_t = raft::core::bitset<uint32_t, int64_t>;
                // make_shared up front — same rationale as the build_search_bitset
                // sibling above. Ownership transfers via static_pointer_cast on
                // success; on throw, bs_owned destructs locally and frees.
                auto bs_owned = std::make_shared<bs_t>(res, static_cast<int64_t>(current_offset_));
                bs_t* bs = bs_owned.get();
                uint64_t n_words = (current_offset_ + 31) / 32;

                if (deleted_bitset_.empty()) {
                    thrust::fill_n(raft::resource::get_thrust_policy(res),
                                   bs->data(), static_cast<int64_t>(n_words), ~0U);
                } else {
                    // Copy the recorded portion first, then fill any tail beyond it.
                    // Both ops use the same CUDA stream (from res) so ordering is guaranteed.
                    uint64_t copy_words = std::min<uint64_t>(n_words, deleted_bitset_.size());
                    raft::copy(res,
                        raft::make_device_vector_view<uint32_t, int64_t>(bs->data(), static_cast<int64_t>(copy_words)),
                        raft::make_host_vector_view<const uint32_t, int64_t>(deleted_bitset_.data(), static_cast<int64_t>(copy_words)));
                    if (copy_words < n_words) {
                        thrust::fill_n(raft::resource::get_thrust_policy(res),
                                       bs->data() + static_cast<int64_t>(copy_words),
                                       static_cast<int64_t>(n_words - copy_words), ~0U);
                    }
                }

                info->ptr     = std::static_pointer_cast<void>(bs_owned);
                info->version = current_ver;
            }
        }
    }

    // ---------------------------------------------------------------------
    // Filter bitmap construction — split into CPU and GPU halves.
    //
    // The original build_search_bitset (kept below as a thin wrapper for
    // CAGRA / IVF-Flat callers that already run inside a worker callback)
    // did three things in sequence: parse predicates, eval an OpenMP host
    // bitmap (AND-merged with the delete slice), and upload H2D + sync. For
    // IVF-PQ those three phases are split so the CPU work can run on the
    // calling Go-routine's thread while the worker thread stays focused on
    // GPU work. See cgo/cuvs/ivf_pq.hpp:search_with_filter for the use site.
    // ---------------------------------------------------------------------

    using host_mask_bundle_t = ::matrixone::host_mask_bundle_t;

    // Relaxed predicate used only to gate an optional stream sync in the
    // derived search paths (no user filter + no soft deletes ⇒ build_search_bitset
    // is a pure no-op, so the post-H2D sync_stream is wasted). build_search_bitset
    // / build_filter_host_mask re-check deleted_count_ under mutex_, so a race here
    // is harmless: a 0→1 transition just means the deletes-only path runs (which
    // does its own device-bitset sync), a 1→0 transition means one wasted sync.
    bool has_soft_deletes() {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return deleted_count_ > 0;
    }

    // CPU-only half of build_search_bitset. Safe to call from any thread:
    // touches no GPU handle, only filter_host_ (post-build immutable) and a
    // brief shared_lock on mutex_ for host_ids / deleted_bitset_ access.
    // Returns has_filter=false on the unfiltered path and on the deletes-only
    // path (with deletes_only=true in the latter case so the caller dispatches
    // to acquire_delete_bitset_device instead of upload_host_mask).
    host_mask_bundle_t
    build_filter_host_mask(const std::string& preds_json,
                           uint64_t start_row,
                           uint64_t shard_sz,
                           const mo_membership_t& mem = {}) {
        host_mask_bundle_t out;

        std::vector<PredOp> preds;
        if (!preds_json.empty()) preds = parse_preds(preds_json);
        validate_membership(mem);
        // A membership is a user filter: it always builds a mask.
        const bool has_user = !preds.empty() || membership_active(mem);

        uint64_t del_count;
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            del_count = this->deleted_count_;
        }
        const bool has_del = del_count > 0;

        if (!has_user && !has_del) {
            return out;  // unfiltered path
        }
        if (!has_user) {
            out.deletes_only = true;
            return out;  // worker resolves cached device delete bitset
        }

        // User-filter path: evaluate on CPU, AND in the delete slice on CPU
        // (when present), then upload the already-combined bitmap. Single-pass
        // fusion via eval_filter_bitmap_cpu_fused — predicate eval, delete
        // AND-merge, and popcount all happen inside one OpenMP loop, so the
        // bitmap is touched exactly once instead of three times.
        //
        // Lock-scope optimization: filter_host_ is post-build immutable, so
        // the fused eval only needs mutex_ when at least one predicate
        // references the synthetic __mo_pk_host_id column (kHostIdColIdx) —
        // that's the one input that can race with concurrent extend()
        // reallocating host_ids. Otherwise snapshot the deleted_bitset_ slice
        // under a brief shared_lock and run the eval unlocked.
        // A membership tests host_ids, so it takes the locked path too.
        bool needs_host_ids = membership_active(mem);
        for (const auto& p : preds) {
            if (p.col_idx == kHostIdColIdx) { needs_host_ids = true; break; }
        }

        // Materialize the per-shard delete-bitset slice once. start_row is 0
        // (non-SHARDED) or a multiple of 32 (SHARDED), so start_word is always
        // an integer (see class-level doc). Tail words past the recorded
        // delete-bitset get filled with 0xFFFFFFFFu so the AND inside the
        // fused loop becomes a no-op there.
        std::vector<uint32_t> del_slice;
        auto snapshot_del_slice = [&] {
            if (!has_del || this->deleted_bitset_.empty()) return;
            const uint64_t nwords     = (shard_sz + 31) / 32;
            const uint64_t start_word = start_row / 32;
            const uint64_t del_words  = this->deleted_bitset_.size();
            del_slice.resize(nwords);
            for (uint64_t w = 0; w < nwords; ++w) {
                del_slice[w] = (start_word + w < del_words)
                                 ? this->deleted_bitset_[start_word + w]
                                 : 0xFFFFFFFFu;
            }
        };

        std::vector<uint32_t> host_mask;
        uint64_t pc = 0;
        if (needs_host_ids) {
            // Slow path: host_ids may move under us; hold lock across eval.
            std::shared_lock<std::shared_mutex> lock(mutex_);
            HostIdsView hv;
            if (!this->host_ids.empty()) {
                if (this->host_ids.size() < start_row + shard_sz) {
                    throw std::runtime_error(
                        "build_filter_host_mask: ids for " + std::to_string(this->host_ids.size()) +
                        " rows do not cover rows [" + std::to_string(start_row) + ", " +
                        std::to_string(start_row + shard_sz) + ")");
                }
                static_assert(std::is_same_v<IdT, int64_t>,
                    "PK filter path assumes IdT == int64_t; update HostIdsView.type dispatch");
                hv.data  = this->host_ids.data();
                hv.count = this->host_ids.size();
                hv.type  = FilterColType::INT64;
            }
            snapshot_del_slice();
            host_mask = eval_filter_bitmap_cpu_fused(
                this->filter_host_, preds, start_row, shard_sz,
                del_slice.empty() ? nullptr : &del_slice, hv, mem, pc);
        } else {
            // Fast path: snapshot delete slice under a brief lock, then run
            // the fused eval unlocked. eval reads filter_host_ which is
            // post-build immutable, and host_ids is unused on this path so
            // a concurrent extend() reallocating it is harmless.
            if (has_del) {
                std::shared_lock<std::shared_mutex> lock(mutex_);
                snapshot_del_slice();
            }
            HostIdsView hv;  // unused on this path
            host_mask = eval_filter_bitmap_cpu_fused(
                this->filter_host_, preds, start_row, shard_sz,
                del_slice.empty() ? nullptr : &del_slice, hv, mo_membership_t{}, pc);
        }

        out.mask       = std::move(host_mask);
        out.popcount   = pc;
        out.has_filter = true;
        return out;
    }

    // GPU half — must run on the worker thread. Allocates a device bitset on
    // the handle's stream and queues the H2D copy. Does NOT sync the stream:
    // the caller must keep `host_mask` alive until the search kernel and the
    // terminal handle.sync() finish. In the new IVF-PQ filter path the mask
    // lives in a host_mask_bundle_t owned by a shared_ptr captured in the
    // worker lambda, so it outlives the kernel naturally.
    std::shared_ptr<raft::core::bitset<uint32_t, int64_t>>
    upload_host_mask(raft_handle_wrapper_t& handle,
                     const std::vector<uint32_t>& host_mask,
                     uint64_t shard_sz) {
        using bs_t = raft::core::bitset<uint32_t, int64_t>;
        auto res = handle.get_raft_resources();
        // Rows past the mask (appended after it was built) are cleared; mask
        // words past the shard are not copied.
        auto bs  = std::make_shared<bs_t>(*res, static_cast<int64_t>(shard_sz), false);
        const int64_t nwords = std::min<int64_t>(static_cast<int64_t>(host_mask.size()),
                                                 static_cast<int64_t>((shard_sz + 31) / 32));
        if (nwords > 0) {
            raft::copy(
                *res,
                raft::make_device_vector_view<uint32_t, int64_t>(bs->data(), nwords),
                raft::make_host_vector_view<const uint32_t, int64_t>(host_mask.data(), nwords));
        }
        return bs;
    }

    // Deletes-only path: returns the cached device delete bitset (alias).
    // Must run on the worker thread because sync_shard_bitset /
    // sync_device_bitset touch the GPU stream.
    std::shared_ptr<raft::core::bitset<uint32_t, int64_t>>
    acquire_delete_bitset_device(raft_handle_wrapper_t& handle,
                                 uint64_t start_row,
                                 uint64_t shard_sz) {
        using bs_t = raft::core::bitset<uint32_t, int64_t>;
        auto res   = handle.get_raft_resources();
        int dev_id = handle.get_device_id();
        if (this->dist_mode == DistributionMode_SHARDED) {
            // SHARDED: per-shard slice cached by RANK (shards may share a physical
            // device under simulation). start_row is the shard's global offset.
            int rank = handle.get_rank();
            this->sync_shard_bitset(rank, start_row, shard_sz, *res);
            return std::static_pointer_cast<bs_t>(
                this->get_device_shard_bitset_info(rank)->ptr);
        }
        // REPLICATED/SINGLE: the full deleted bitset is identical across replicas
        // on a device, so the full-bitset cache stays keyed by physical dev_id.
        this->sync_device_bitset(dev_id, *res);
        return std::static_pointer_cast<bs_t>(
            this->get_device_bitset_info(dev_id)->ptr);
    }

    // Build a raft::core::bitset<uint32_t, int64_t> for rows [start_row, start_row+shard_sz)
    // that represents (user_filter AND NOT deleted). Dispatches on four cases:
    //
    //   no filter, no deletes    → returns nullptr (caller runs the unfiltered search path)
    //   no filter, has deletes   → reuses the cached device delete bitset (shared_ptr aliased)
    //   filter, no deletes       → evaluates CPU bitmap, uploads H2D, returns a new owning bitset
    //   filter + deletes         → evaluates CPU bitmap, ANDs with host delete slice on the CPU,
    //                              uploads the already-combined bitmap in one H2D copy.
    //
    // This entry point preserves the original "compute + upload + sync inside the
    // worker callback" semantics for CAGRA / IVF-Flat. IVF-PQ's filtered path
    // calls build_filter_host_mask + upload_host_mask directly so the CPU half
    // can run off-worker; see cgo/cuvs/ivf_pq.hpp.
    //
    // `out_user_mask` (optional): if non-null AND a user filter is present, the
    // function populates *out_user_mask with the packed host bitmap uploaded to
    // the device. out_popcount (optional): receives popcount of
    // the combined mask.
    std::shared_ptr<raft::core::bitset<uint32_t, int64_t>>
    build_search_bitset(raft_handle_wrapper_t& handle,
                        const std::string& preds_json,
                        uint64_t start_row,
                        uint64_t shard_sz,
                        std::vector<uint32_t>* out_user_mask = nullptr,
                        uint64_t* out_popcount = nullptr) {
        auto bundle = this->build_filter_host_mask(preds_json, start_row, shard_sz);

        if (!bundle.has_filter && !bundle.deletes_only) {
            return nullptr;  // unfiltered
        }
        if (bundle.deletes_only) {
            return this->acquire_delete_bitset_device(handle, start_row, shard_sz);
        }

        if (out_popcount) *out_popcount = bundle.popcount;
        auto bs = this->upload_host_mask(handle, bundle.mask, shard_sz);
        // Drain the H2D DMA before bundle.mask (function-local) goes out of scope.
        // The new IVF-PQ filter path skips this wrapper and keeps the bundle alive
        // via shared_ptr capture, so it does not pay this sync.
        auto res = handle.get_raft_resources();
        raft::resource::sync_stream(*res);

        if (out_user_mask) *out_user_mask = std::move(bundle.mask);
        return bs;
    }

    // cuVS bitset_filter quirk: when fewer rows pass (user_filter AND NOT
    // deleted) than `limit`, brute force, IVF-Flat and IVF-PQ fill the
    // remaining result slots with filter-excluded or deleted rows instead of
    // sentinels. The post-filter below re-tests each raw result position
    // against the host mask and replaces a failing slot with (-1, FLT_MAX).
    // It runs on raw (pre-map_neighbor_id) positions in [0, shard_sz).

    // Replaces every raw position not set in host_mask with (-1, FLT_MAX).
    // Reads no index state, so it needs no lock.
    template <typename ResultT>
    static void apply_host_mask_post_filter(ResultT& search_res,
                                            uint64_t shard_sz,
                                            const std::vector<uint32_t>& host_mask) {
        const float kDistSentinel = std::numeric_limits<float>::max();
        for (size_t i = 0; i < search_res.neighbors.size(); ++i) {
            const int64_t raw = search_res.neighbors[i];
            if (raw < 0) continue;
            const uint64_t p = static_cast<uint64_t>(raw);
            if (p >= shard_sz || p / 32 >= host_mask.size()
                || !((host_mask[p / 32] >> (p % 32)) & 1U)) {
                search_res.neighbors[i] = -1;
                search_res.distances[i] = kDistSentinel;
            }
        }
    }

    // Post-filter for rows [start_row, start_row + shard_sz). user_host_mask
    // is the uploaded (user_filter AND NOT deleted) mask, or empty on the
    // deletes-only path, where each returned row is looked up in deleted_bitset_.
    // Caller must hold mutex_ as shared_lock: reads deleted_bitset_ and
    // deleted_count_.
    template <typename ResultT>
    void apply_host_post_filter_locked(ResultT& search_res,
                                       uint64_t start_row,
                                       uint64_t shard_sz,
                                       const std::vector<uint32_t>& user_host_mask) const {
        if (!user_host_mask.empty()) {
            apply_host_mask_post_filter(search_res, shard_sz, user_host_mask);
            return;
        }
        if (this->deleted_count_ == 0) return;
        // deleted_bitset_ has a set bit for a live row; rows past its end are live.
        const float kDistSentinel = std::numeric_limits<float>::max();
        const uint64_t del_words  = this->deleted_bitset_.size();
        for (size_t i = 0; i < search_res.neighbors.size(); ++i) {
            const int64_t raw = search_res.neighbors[i];
            if (raw < 0) continue;
            const uint64_t p   = static_cast<uint64_t>(raw);
            const uint64_t row = start_row + p;
            if (p >= shard_sz
                || (row / 32 < del_words
                    && !((this->deleted_bitset_[row / 32] >> (row % 32)) & 1U))) {
                search_res.neighbors[i] = -1;
                search_res.distances[i] = kDistSentinel;
            }
        }
    }

    // Off-worker mask-building helpers shared by the filtered-search entry
    // points of every derived index type (IVF-PQ, CAGRA, IVF-Flat). Both
    // evaluate predicates on the calling thread and wrap each bundle in a
    // shared_ptr so worker lambdas can capture it by value; the bundle's
    // host_mask therefore outlives the worker's H2D + kernel naturally and
    // upload_host_mask does not need its own sync_stream.

    // SHARDED: one bundle per shard, sized [start_row(rank), shard_sizes_[rank]).
    std::vector<std::shared_ptr<host_mask_bundle_t>>
    build_filter_shard_masks(const std::string& preds_json, const mo_membership_t& mem = {}) {
        const int num_shards = static_cast<int>(this->devices_.size());
        std::vector<std::shared_ptr<host_mask_bundle_t>> shard_masks(num_shards);
        for (int rank = 0; rank < num_shards; ++rank) {
            uint64_t shard_sz  = this->shard_sizes_[rank];
            uint64_t start_row = 0;
            for (int r = 0; r < rank; ++r) start_row += this->shard_sizes_[r];
            shard_masks[rank] = std::make_shared<host_mask_bundle_t>(
                this->build_filter_host_mask(preds_json, start_row, shard_sz, mem));
        }
        return shard_masks;
    }

    // SINGLE_GPU / REPLICATED: a single bundle covering [0, count).
    std::shared_ptr<host_mask_bundle_t>
    build_filter_single_mask(const std::string& preds_json, const mo_membership_t& mem = {}) {
        return std::make_shared<host_mask_bundle_t>(
            this->build_filter_host_mask(preds_json, /*start_row=*/0, this->count, mem));
    }

    // Builds the masks of one search once, for the search_*_with_bitset calls
    // of this index to reuse: one per shard when sharded, one otherwise.
    std::unique_ptr<prepared_bitset_t>
    prepare_bitset(const std::string& preds_json, const mo_membership_t& mem, bool sharded) {
        auto pb   = std::make_unique<prepared_bitset_t>();
        pb->owner = this;
        if (sharded) {
            pb->masks = this->build_filter_shard_masks(preds_json, mem);
        } else {
            pb->masks.push_back(this->build_filter_single_mask(preds_json, mem));
        }
        return pb;
    }

    // The masks of pb, checked to be built by this index with the same shape.
    const std::vector<std::shared_ptr<host_mask_bundle_t>>&
    bitset_masks(const prepared_bitset_t* pb, bool sharded) const {
        if (!pb) throw std::invalid_argument("search_with_bitset: bitset is null");
        if (pb->owner != this) {
            throw std::invalid_argument("search_with_bitset: bitset was prepared by another index");
        }
        const size_t want = sharded ? this->devices_.size() : 1;
        if (pb->masks.size() != want) {
            throw std::invalid_argument("search_with_bitset: bitset has " + std::to_string(pb->masks.size()) +
                                        " masks, the index needs " + std::to_string(want));
        }
        return pb->masks;
    }

    void set_ids(const IdT* ids, uint64_t count_vectors, uint64_t offset = 0) {
        if (!ids) return;
        std::unique_lock<std::shared_mutex> lock(mutex_);
        set_ids_internal(ids, count_vectors, offset);
    }

    // Materialise id_to_index_ from host_ids. CALLER MUST HOLD mutex_ (unique_lock):
    // this takes no lock of its own, because its only caller already holds one and
    // re-locking a shared_mutex here would deadlock.
    //
    // Sized up front, so the build the reader pays for is one allocation and n
    // inserts rather than the doubling rehash sequence the per-row path incurred.
    //
    // Trusts the WHOLE of host_ids, which is sound because the writers refuse to
    // leave a hole in it (see the all-ids-or-all-id-less guard in add_chunk). A
    // hole would zero-fill, and a zero is indistinguishable from a legitimate
    // external id 0.
    // Host bytes per row of id_to_index_: 24 for the unordered_map node, 8 for
    // the allocator header, 8 for the bucket slot. Mirrors
    // pkg/vectorindex/memory.HostIDMapBytesPerRow, which is the authority: the
    // claim below covers only the allocation, so the Go cache budget is what
    // charges the map for as long as it stays resident.
    static constexpr size_t kIdMapBytesPerRow = 40;

    // Claims the host memory a load is about to materialise out of `dir`.
    //
    // The artifact is the authoritative size here: a search-path load has no
    // capacity to model from (IndexCapacity is resolved by the build operator
    // and never written back), so sizing from config would claim nothing at all.
    //
    // The returned claim is meant to be held for the whole of load_dir and to
    // drop on scope exit -- by then the components are materialised and the
    // availability reading has moved by the same amount. Over-claims by
    // manifest.json and by anything the loader frees again before returning,
    // which is the direction that cannot under-admit.
    host_memory_governor::reservation claim_host_components(const std::string& dir,
                                                            const char* who) {
        size_t          need = 0;
        std::error_code ec;
        for (std::filesystem::directory_iterator it(dir, ec), end; !ec && it != end;
             it.increment(ec)) {
            std::error_code fec;
            if (!it->is_regular_file(fec) || fec) continue;
            if (!matrixone::is_host_resident_component(it->path().filename().string()))
                continue;
            const auto n = it->file_size(fec);
            if (!fec) need += static_cast<size_t>(n);
        }
        if (need == 0) return host_memory_governor::reservation();
        return host_memory_governor::reserve(need, who);
    }

    void ensure_id_index() {
        if (this->id_index_built_) return;
        // Completeness check for the OTHER direction of the all-ids-or-none contract.
        // The writers refuse a hole before the ids (add_chunk / set_ids_internal /
        // the flush span), and run_extend refuses an id-less extend of an id-bearing
        // index -- but rows can be appended from several independent sites and there
        // is no single choke point to guard, so the invariant is asserted here, where
        // the ambiguity actually bites and every one of those paths converges.
        //
        // host_ids.size() >= current_offset_ for a well-formed index: equal normally,
        // greater when a constructor pre-filled ids to `count` and current_offset_ has
        // not caught up. Smaller means rows exist that no id addresses, so the map
        // cannot be complete and delete_id would silently miss them.
        if (this->host_ids.size() < this->current_offset_) {
            throw std::runtime_error(
                "ensure_id_index: index has " + std::to_string(this->current_offset_) +
                " rows but ids for only " + std::to_string(this->host_ids.size()) +
                "; an index is either all-ids or all-id-less, not a mix");
        }
        // Materialising the map allocates for the WHOLE index at once -- around
        // 3.5 GB at 88M rows -- on a path where failing to allocate leaves the
        // index unloadable rather than merely refused. It is claimed here rather
        // than at load because an index that never has a delete replayed never
        // builds the map at all.
        //
        // Under delete_id's mutex_, and reserve() reads /proc (~39us on the dev
        // box). id_index_built_ makes this once per index, not once per delete,
        // so hoisting the sample into delete_id would turn one sample into one
        // per deleted row.
        const size_t need = this->host_ids.size() * kIdMapBytesPerRow;
        host_memory_governor::reservation claim;
        if (need > 0) claim = host_memory_governor::reserve(need, "id map");

        this->id_to_index_.reserve(this->host_ids.size());
        for (uint64_t i = 0; i < this->host_ids.size(); ++i) {
            this->id_to_index_[this->host_ids[i]] = i;
        }
        claim.release();
        this->id_index_built_ = true;
    }

    void set_ids_internal(const IdT* ids, uint64_t count_vectors, uint64_t offset = 0) {
        if (!ids) return;
        // std::cout << "[DEBUG] set_ids: count=" << count_vectors << " offset=" << offset 
        //           << " first_id=" << ids[0] << " last_id=" << ids[count_vectors-1] 
        //           << " sizeof(IdT)=" << sizeof(IdT) << std::endl;
        // See the contract note in add_chunk: ids must extend or overwrite the
        // existing range, never start past its end and leave a zero-filled hole.
        if (this->host_ids.size() < offset) {
            throw std::runtime_error(
                "set_ids: would leave rows " + std::to_string(this->host_ids.size()) +
                ".." + std::to_string(offset) + " without ids; an index is either "
                "all-ids or all-id-less, not a mix");
        }
        if (this->host_ids.size() < offset + count_vectors) {
            this->host_ids.resize(offset + count_vectors);
        }
        std::copy(ids, ids + count_vectors, this->host_ids.begin() + offset);
        // Extend the map only if a reader already forced it into existence; otherwise
        // leave it empty and let ensure_id_index() build it complete on demand.
        if (this->id_index_built_) {
            for (uint64_t i = 0; i < count_vectors; ++i) {
                this->id_to_index_[ids[i]] = offset + i;
            }
        }
    }

    // Brings up the worker and whatever else the index needs before ingest or
    // search. It allocates nothing on its own: the large host buffers are
    // claimed and taken where they are used -- see allocate_host_capacity.
    virtual void start() {}
    virtual void build() {}

    // Common management methods
    virtual void destroy() {
        // Drop any rows still staged by an index destroyed before build()
        // (failed CREATE INDEX, DROP during ingest).
        {
            std::unique_lock<std::shared_mutex> lock(mutex_);
            pending_total_count_ = 0;
            std::vector<B>().swap(staging_data_);
            std::vector<IdT>().swap(staging_ids_);
            std::vector<staged_span_t>().swap(staging_spans_);
        }
        if (worker) worker->stop();
    }

    // ---- Request-level batching knobs (see dynamic_batching.hpp) ----
    // These live on the index, not the worker — the worker just runs tasks; the
    // index search paths (search_internal) read these to drive cuVS dynamic_batching.

    // Batching window in microseconds; 0 (default) disables request-level batching,
    // > 0 enables it and is used as the cuVS dynamic_batching dispatch_timeout_ms.
    void set_batch_window(int64_t window_us) {
        if (worker) worker->sync();  // drain in-flight work before flipping the knob
        batch_window_us_ = window_us;
    }
    int64_t batch_window() const { return batch_window_us_; }

    // cuVS dynamic_batching conservative_dispatch: false (default) ⇒ dispatch
    // eagerly at the full batch size (low latency, possible padding waste);
    // true ⇒ wait until the batch fills or the window elapses, then dispatch at
    // the real size (no waste, exposes upstream latency). Changing it invalidates
    // the cached dynamic_batching wrappers (rebuilt lazily on the next search).
    void set_dynb_conservative_dispatch(bool enable) {
        if (worker) worker->sync();
        dynb_conservative_dispatch_ = enable;
    }
    bool dynb_conservative_dispatch() const { return dynb_conservative_dispatch_; }

    // Estimate of the per-GPU search concurrency: the number of worker threads
    // servicing one device queue (≈ ThreadsSearch / numGPU). Used as the cuVS
    // dynamic_batching max_batch_size hint so a batch fills as fast as the
    // threads committing to it (dynb_cache_t clamps it to kDynBMaxBatchSize).
    int64_t dynb_concurrency_hint() const {
        const size_t ndev = std::max<size_t>(1, devices_.size());
        const int64_t nthr = worker ? static_cast<int64_t>(worker->nthread()) : 1;
        return std::max<int64_t>(1, nthr / static_cast<int64_t>(ndev));
    }

    uint64_t cap() const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return count; 
    }
    uint64_t len() const { 
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return current_offset_; 
    }

    void add_chunk(const T* chunk_data, uint64_t chunk_count, int64_t offset = -1, const IdT* ids = nullptr) {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (is_loaded_) throw std::runtime_error("Cannot add chunk to built index");

        uint64_t target_offset;
        if (offset == -1) {
            target_offset = current_offset_;
            current_offset_ += chunk_count;
        } else {
            target_offset = static_cast<uint64_t>(offset);
            if (target_offset + chunk_count > current_offset_) {
                current_offset_ = target_offset + chunk_count;
            }
        }
        if (current_offset_ > count) count = current_offset_;

        size_t required_elements = static_cast<size_t>(current_offset_) * dimension;
        if (flattened_host_dataset.size() < required_elements) {
            flattened_host_dataset.resize(required_elements);
        }

        std::copy(chunk_data, chunk_data + chunk_count * dimension, flattened_host_dataset.begin() + (target_offset * dimension));

        if (this->dist_mode == DistributionMode_SHARDED) {
            // Pre-calculate shard distribution if we're in sharded mode.
            // Note: This will be re-calculated/finalized in build().
            int num_shards = static_cast<int>(this->devices_.size());
            if (this->shard_sizes_.size() != (size_t)num_shards) {
                this->shard_sizes_.assign(num_shards, 0);
            }
            uint64_t total = this->current_offset_;
            uint64_t rows_per_shard = (total / num_shards) & ~static_cast<uint64_t>(31);
            for (int i = 0; i < num_shards - 1; ++i) this->shard_sizes_[i] = rows_per_shard;
            this->shard_sizes_.back() = total - rows_per_shard * (num_shards - 1);
        }

        if (ids) {
            // An index is all-ids or all-id-less; a MIX is rejected here rather than
                // silently tolerated. Writing ids at target_offset when host_ids ends
                // before it leaves the rows in between zero-filled, and a zero is
                // indistinguishable from a legitimate external id 0: search would report
                // 0 for those rows (map_neighbor_id subscripts host_ids directly) and
                // ensure_id_index would map id 0 onto one of them. Nothing constructs
                // such an index today -- every entry point supplies ids for all chunks
                // or none -- so this turns an unwritten assumption into a checked one,
                // and is what lets ensure_id_index trust the whole of host_ids.
            if (host_ids.size() < target_offset) {
                throw std::runtime_error(
                    "add_chunk: would leave rows " + std::to_string(host_ids.size()) +
                    ".." + std::to_string(target_offset) + " without ids; an index is "
                    "either all-ids or all-id-less, not a mix");
            }
            if (host_ids.size() < current_offset_) {
                host_ids.resize(current_offset_);
            }
            std::copy(ids, ids + chunk_count, host_ids.begin() + target_offset);
            // Build-time path: the map is unbuilt here by construction (delete_id
            // cannot run before build()), so this loop is skipped and the per-row
            // malloc never happens.
            if (id_index_built_) {
                for (uint64_t i = 0; i < chunk_count; ++i) {
                    id_to_index_[ids[i]] = target_offset + i;
                }
            }
        }
    }

    // ---- Filter column ingest (build-time only) ----
    //
    // Typical call sequence (mirrors add_chunk for vectors):
    //   idx.set_filter_columns("[{\"name\":\"price\",\"type\":2}, ...]", total_count);
    //   for each batch:
    //       idx.add_filter_chunk(0, prices_bytes, price_null_bm, nrows);
    //       idx.add_filter_chunk(1, cats_bytes,   nullptr,       nrows);
    //   idx.build();
    //
    // Both throw if the index is already built.  filter_host_ is read-only
    // after build() and is persisted alongside the index via save_dir().

    void set_filter_columns(const std::string& col_meta_json, uint64_t total_count) {
        auto cols = parse_filter_col_meta(col_meta_json);

        // FilterStore::init resizes every INCLUDE column to capacity * elem_size,
        // so this is a capacity-sized host allocation like the vector buffer and
        // claims the same way. A build with several fixed-width INCLUDE columns
        // can spend more here than on a narrow vector.
        //
        // Claimed before the lock: the availability reading touches /proc and the
        // cgroup files, and there is no reason to hold mutex_ across that.
        size_t need = 0;
        for (const auto& m : cols) {
            need += static_cast<size_t>(total_count) * filter_col_elem_size(m.type);
        }
        host_memory_governor::reservation claim;
        if (need > 0) claim = host_memory_governor::reserve(need, "filter columns");

        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (is_loaded_) throw std::runtime_error("Cannot set filter columns on built index");
        filter_host_.init(std::move(cols), total_count);
        claim.release();
    }

    // null_bitmap: packed uint32 words, LSB-first (bit i = row i is not-null).
    //              nullptr means the chunk has no nulls.
    void add_filter_chunk(uint32_t col_idx, const void* data,
                          const uint32_t* null_bitmap, uint64_t nrows) {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (is_loaded_) throw std::runtime_error("Cannot add filter chunk to built index");
        filter_host_.add_chunk(col_idx, data, null_bitmap, nrows);
    }

    // Initialize (or reset) the deleted bitset after index build.
    // All positions are marked valid (1). Must be called after is_loaded_ = true.
    void init_deleted_bitset() {
        {
            std::unique_lock<std::shared_mutex> lock(mutex_);
            uint64_t n_bits = current_offset_;
            uint64_t n_words = (n_bits + 31) / 32;
            if (deleted_bitset_.size() < n_words) {
                std::vector<uint32_t> new_bitset(n_words, ~0U);
                if (!deleted_bitset_.empty()) {
                    std::copy(deleted_bitset_.begin(), deleted_bitset_.end(), new_bitset.begin());
                }
                deleted_bitset_ = std::move(new_bitset);
            }
            bitset_version_.fetch_add(1);
        } // release mutex_ before acquiring device cache locks (lock-order: device_*_mutex_ must not be held while waiting for mutex_ unique_lock)
        {
            std::lock_guard<std::mutex> ds_lock(device_bitsets_mutex_);
            device_deleted_bitsets_.clear();
        }
        {
            std::lock_guard<std::mutex> ss_lock(device_shard_bitsets_mutex_);
            device_shard_bitsets_.clear();
        }
    }

    // Soft-delete by external ID (or internal position if no custom IDs).
    void delete_id(IdT id) {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        uint64_t pos;
        if (!host_ids.empty()) {
            // The only reader, and the only place the map is ever built. Under the
            // unique_lock taken above, so ensure_id_index() must not take its own.
            ensure_id_index();
            auto it = id_to_index_.find(id);
            if (it == id_to_index_.end()) return; // not found
            pos = it->second;
        } else {
            pos = static_cast<uint64_t>(id);
        }
        if (pos >= current_offset_) return;

        // Ensure bitset is large enough (lazy allocation)
        uint64_t n_words = (current_offset_ + 31) / 32;
        if (deleted_bitset_.size() < n_words) {
            deleted_bitset_.resize(n_words, ~0U);
        }

        uint32_t word = static_cast<uint32_t>(pos / 32);
        uint32_t bit  = static_cast<uint32_t>(pos % 32);
        if ((deleted_bitset_[word] >> bit) & 1U) {
            deleted_bitset_[word] &= ~(1U << bit); // clear bit: mark deleted
            ++deleted_count_;
            bitset_version_.fetch_add(1);
        }
    }

    // Cap a requested quantizer training-sample row count so its device copy fits
    // in ~60% of FREE GPU memory. train() uploads the sample as ONE contiguous
    // n_rows*dim*sizeof(B) block; a single block rarely fits 80% of free memory
    // once the pool is fragmented, and cuVS needs scratch for the quantile
    // reduction — so 60% with headroom. High dim => fewer rows (Google's rule to
    // avoid OOM during the training call). Logs when it caps (no silent
    // truncation); a no-op when cudaMemGetInfo fails or the sample already fits.
    // Must run on the target device (called from the flush worker task).
    // Rows to stage before training must run: the training sample we need
    // (quantizer_train_limit_), bounded by what the device can actually train on
    // in one shot.
    //
    // Both bounds are load-bearing. Without the limit, staging would retain far
    // more than the sample needs. Without the GPU bound, quantizer_train_limit
    // -- settable straight from SQL and deliberately unclamped -- would size the
    // host buffer directly: `quantizer_train_limit 50000000` at dim 768 / f32
    // stages 50M * 3072 B = 153 GB before anything trims it, since
    // cap_train_rows_to_gpu_mem only trims the DEVICE copy, at flush, long after
    // the host buffer has grown. Taking the min keeps the SQL knob expressive
    // and harmless.
    //
    // Called under the staging lock inside a submit_main task, so a device is
    // current; a cudaMemGetInfo failure throws rather than guessing (see
    // cap_train_rows_to_gpu_mem).
    //
    // Measured ONCE per index and reused. The builders stage one row per call,
    // so measuring per chunk would mean a cudaMemGetInfo driver call per row --
    // and, on a device too small for the requested sample, one "train sample
    // capped" log line per row. Once is also the right cadence: the figure is
    // only a staging ceiling, and cap_train_rows_to_gpu_mem is applied again at
    // flush (once per flush, not per row) against the free VRAM that actually
    // matters -- the amount available when the training upload happens.
    uint64_t staging_row_limit() {
        uint64_t cached = staging_row_limit_.load(std::memory_order_relaxed);
        if (cached != 0) return cached;
        uint64_t want;
        {
            // set_quantizer_train_limit writes this under unique_lock; read it
            // under the shared lock rather than racing it. The GPU query below
            // stays OUTSIDE the lock (CLAUDE.md rule 1).
            std::shared_lock<std::shared_mutex> lock(mutex_);
            want = quantizer_train_limit_;
        }
        // The rule lives in matrixone::quantizer_staging_rows so the Go planner,
        // which must charge this arena against the host budget, asks the same
        // function instead of reimplementing it.
        uint64_t limit = matrixone::quantizer_staging_rows(
            static_cast<size_t>(dimension) * sizeof(B), want, this->budget_percent());
        staging_row_limit_.store(limit, std::memory_order_relaxed);
        return limit;
    }

    // Thin wrapper over matrixone::rows_fitting_gpu_mem, which owns the
    // fraction-of-free-VRAM rule shared with the index-build capacity bound. It throws rather than falling back
    // to the requested count: this runs inside a submit_main task, so a device is current
    // by construction and a cudaMemGetInfo failure means the context is already broken
    // (sticky launch error, device reset). Returning requested_rows would send an
    // unchecked upload into a dead context and surface the real fault later as an opaque
    // allocation failure inside train().
    //
    // Re-caps the training sample at FLUSH, against the free VRAM that actually
    // matters by then. Must use the index's own fraction: the upload claim in
    // train_quantizer_from_host reserves at budget_percent(), so re-capping at the
    // governor default would retain a sample the very next reservation refuses --
    // 75% here against IVF-PQ's 65% there. Same defect the trainset probe had.
    int64_t cap_train_rows_to_gpu_mem(int64_t requested_rows) const {
        return matrixone::cap_rows_to_gpu_mem(
            requested_rows, static_cast<size_t>(dimension) * sizeof(B), "quantizer",
            this->budget_percent());
    }

    // Allocates the capacity-sized host buffers, claiming them from the host
    // governor first.
    //
    // These are the build's large host allocations: flattened_host_dataset at
    // capacity * dim * sizeof(T), and for the pre-allocating constructors
    // host_ids at capacity * sizeof(IdT). Both are taken here in full, which is
    // what lets ONE claim with ONE lifetime cover them.
    //
    // The claim is released as soon as the buffers exist, not when they are
    // freed: from that moment the bytes are visible in the availability reading
    // instead, and a claim still on the ledger would be counted twice. See
    // host_memory_governor::reservation::release.
    //
    // resize()+clear() rather than reserve(): reserve() obtains the allocation
    // but leaves the pages unfaulted, and the availability reading (cgroup
    // usage, or MemAvailable) only moves once a page is touched -- so releasing
    // the claim would leave the bytes counted in neither the ledger nor
    // availability, and a second build could be admitted against them. The
    // alternative is to hold the claim for the buffer's whole lifetime, which
    // permits a bare reserve() but double-counts every page as ingest faults
    // it. Faulting now costs one linear pass; holding costs a concurrent build
    // this claim's worth of headroom for the length of the build. clear() then
    // returns size() to 0 while KEEPING the capacity, so the append path and
    // the host_ids.empty() id-less test are both unchanged.
    //
    // THROWS if the host cannot admit the buffers, which propagates out of the
    // constructor and is reported to the caller as a failed index creation.
    void allocate_host_capacity(const char* who, bool with_ids) {
        const size_t rows      = static_cast<size_t>(this->count);
        const size_t elems     = rows * this->dimension;
        const size_t vec_bytes = elems * sizeof(T);
        const size_t id_bytes  = with_ids ? rows * sizeof(IdT) : 0;
        const size_t need      = vec_bytes + id_bytes;
        if (need == 0) return;  // a zero-row index allocates nothing to claim for

        auto claim = host_memory_governor::reserve(need, who);
        this->flattened_host_dataset.resize(elems);
        if (with_ids) {
            this->host_ids.resize(this->count);
            this->host_ids.clear();
        }
        claim.release();
    }


    // Upper bound on rows this index can ever stage: the staging bound, further
    // capped by the index's capacity (staging beyond capacity is impossible).
    uint64_t staging_bound_rows(uint64_t stage_limit) const {
        uint64_t bound = stage_limit;
        if (this->count > 0) bound = std::min<uint64_t>(bound, this->count);
        return bound < 1 ? 1 : bound;
    }

    // Append `count` rows to the staging arenas and record the span describing
    // them. Caller holds mutex_ and has already clamped `count` to the room left
    // under the staging bound.
    //
    // The merge below is what keeps staging_spans_ from becoming per-row
    // metadata: two consecutive calls that both append (offset -1) and agree
    // about ids are indistinguishable from one larger append, so the last span
    // is extended rather than a new one pushed. Its four conditions are each
    // load-bearing — offsets must both be "append", ids-ness must match (or the
    // merged span would claim ids it does not have, or hide ids it does), and
    // the rows must be physically adjacent in staging_data_.
    // NOTE: the row-count parameter is deliberately NOT named `count` — that is
    // the member holding this index's constructor row count, and shadowing it
    // here silently sized the arena to the incoming chunk (1 row in production)
    // instead of the table, so the "single pre-allocation" grew geometrically.
    void stage_rows_locked(const B* rows, uint64_t n_rows, int64_t offset,
                           const IdT* ids, uint64_t stage_limit) {
        // Grow the arenas geometrically toward the bound rather than jumping to
        // it. Reserving the full bound up front allocated for a table we may not
        // have: `count` is the index's CAPACITY (cap(): total allocated slots),
        // not its row count, so a 1000-row table created with an explicit
        // max_index_capacity — or simply a default 100k train limit — reserved
        // ~307 MB at dim 768 to stage 3 MB. Doubling keeps the allocation count
        // logarithmic (the thing the arena exists for: production stages one row
        // per call) while never over-allocating more than 2x what is in use.
        const uint64_t bound = staging_bound_rows(stage_limit);
        const uint64_t need  = pending_total_count_ + n_rows;

        auto grow_to = [&](uint64_t want) { return staging_grow_rows(want, bound); };
        const bool grow_data = staging_data_.capacity() < need * dimension;
        const bool grow_ids  = ids && staging_ids_.capacity() < need;
        const uint64_t data_rows = grow_data ? grow_to(need) : 0;
        const uint64_t ids_rows  = grow_ids ? grow_to(need) : 0;

        // Claim what the growth ADDS, not what the arenas will hold: most calls
        // fit the existing capacity and add nothing. One claim covers both
        // arenas so a growth is admitted or refused as a unit.
        //
        // This runs under the caller's mutex_, and reserve() reads /proc and the
        // cgroup files -- measured at ~39us per call on the dev box. It is taken
        // only when the arenas actually grow, and growth is geometric toward the
        // bound, so a whole build pays it a handful of times rather than once per
        // staged row. Sampling before the lock instead would mean sampling on
        // EVERY call, which is the far worse trade: production stages one row per
        // call.
        //
        // Held across the growth AND the inserts, and the growth MATERIALISES the
        // whole span before the claim is released.
        //
        // A bare reserve() would leave the geometric slack beyond `need`
        // allocated but unfaulted, and cgroup usage only moves on fault. The
        // claim covering that slack was then released against memory the kernel
        // had not charged, and every later call that fits inside the slack takes
        // no claim at all (grow_data is false) while faulting it. Two builders
        // could each pass a growth admission, release having touched only their
        // current rows, and then consume their unclaimed slack concurrently.
        //
        // resize-then-restore is the same idiom allocate_host_capacity uses:
        // resize() value-initialises, which faults every page, and shrinking the
        // size afterwards keeps the capacity. So by the time the claim drops, the
        // bytes it stood for are charged to the availability the next caller
        // reads, and no byte of the arena is accounted in neither place.
        // The FULL replacement buffer, not the delta over the current capacity.
        // A growing resize does not extend in place: it allocates the new buffer,
        // copies, and only then frees the old one, so the transient peak is old +
        // new. Availability already reflects the old buffer (its pages are
        // faulted), so what still has to be admitted is the whole new one.
        //
        // Claiming the delta under-admits by the old buffer's size, and that gap
        // is exactly what a peak has to cover: with an arena at S/2 resident and
        // a target of S = 75% of initial free, the delta passes the budget while
        // the allocation itself needs S against less free than that.
        // The Go planner (memory.HostRowsFittingStaged) charges 2x the staged row
        // cost so a plan it admits can always reach this bound. That factor rests
        // on two properties of the code below, not on the doubling ratio: at most
        // ONE superseded buffer is resident when the claim is taken, and the claim
        // is exactly its replacement. Changing the ratio or the floor is safe;
        // holding a second old buffer, or claiming more than the replacement, is
        // not -- update the planner's charge with it.
        size_t growth = 0;
        if (grow_data) growth += static_cast<size_t>(data_rows) * dimension * sizeof(B);
        if (grow_ids) growth += static_cast<size_t>(ids_rows) * sizeof(IdT);
        host_memory_governor::reservation staging_claim;
        if (growth > 0) staging_claim = host_memory_governor::reserve(growth, "quantizer staging");

        if (grow_data) {
            const size_t keep = staging_data_.size();
            staging_data_.resize(static_cast<size_t>(data_rows) * dimension);
            staging_data_.resize(keep);
        }
        if (grow_ids) {
            const size_t keep = staging_ids_.size();
            staging_ids_.resize(static_cast<size_t>(ids_rows));
            staging_ids_.resize(keep);
        }

        const uint64_t start_row = pending_total_count_;
        const uint64_t ids_start = staging_ids_.size();
        staging_data_.insert(staging_data_.end(), rows, rows + n_rows * dimension);
        if (ids) staging_ids_.insert(staging_ids_.end(), ids, ids + n_rows);
        pending_total_count_ += n_rows;
        staging_claim.release();

        if (!staging_spans_.empty()) {
            staged_span_t& last = staging_spans_.back();
            if (last.offset == -1 && offset == -1 &&
                last.has_ids == (ids != nullptr) &&
                last.start_row + last.count == start_row) {
                last.count += n_rows;   // merge consecutive appends
                return;
            }
        }
        staging_spans_.push_back(
            staged_span_t{start_row, n_rows, offset, ids_start, ids != nullptr});
    }

    // Upload `n_rows` rows starting at `rows` and train the quantizer on them.
    // No host-side copy: the caller's buffer is uploaded as-is, so this works
    // equally for the staging arena and for a caller's own chunk.
    // Must run inside a submit_main task; takes no lock across the GPU work.
    void train_quantizer_from_host(raft_handle_wrapper_t& handle,
                                   const B* rows, int64_t n_rows) {
        auto res = handle.get_raft_resources();
        {
            // Scoped so the device matrix is released before the caller's
            // quantize pass — handing the VRAM back before the index build asks
            // for it (a 1M CAGRA build peaks at 7.65 of 8.15 GB).
            //
            // GOVERNED. This upload is n_rows x dimension of B and was the one
            // large device allocation on this path taking no claim, so two int8
            // builds could observe the same free VRAM and upload concurrently --
            // cap_train_rows_to_gpu_mem is only a snapshot, not an admission, and
            // a snapshot cannot serialise anything. The claim is declared BEFORE
            // the matrix so it is destroyed after it, holding the ledger for the
            // allocation's whole lifetime rather than just the decision.
            //
            // Covers the matrix, not quantizer_.train's internal scratch, which
            // cuVS sizes; the matrix is the dominant term and the budget fraction
            // is what the remainder rides in.
            const size_t upload_bytes =
                static_cast<size_t>(n_rows) * static_cast<size_t>(this->dimension) * sizeof(B);
            matrixone::device_memory_governor::reservation train_claim;
            if (upload_bytes > 0) {
                train_claim = matrixone::device_memory_governor::reserve(
                    upload_bytes, "quantizer::train upload", this->budget_percent());
            }
            auto host_view = raft::make_host_matrix_view<const B, int64_t>(
                rows, n_rows, static_cast<int64_t>(dimension));
            auto dev = raft::make_device_matrix<B, int64_t>(*res, n_rows, dimension);
            raft::copy(*res, dev.view(), host_view);
            quantizer_.train(*res, dev.view());
            handle.sync();
        }
        // Brief unique_lock after sync publishes the trained state: the
        // lock/unlock is a memory barrier, so any later shared_lock sees
        // is_trained() == true.
        { std::unique_lock<std::shared_mutex> _pub_lock(mutex_); }
    }

    // Flush the staging arena: train the quantizer on the staged rows, then
    // quantize every staged row into flattened_host_dataset and release the
    // arena. Must be called only from inside a submit_main() task (GPU work is
    // legal there). GPU operations run without holding mutex_; shared state is
    // updated under unique_lock per span after the GPU work completes.
    void flush_pending_float_chunks_internal(raft_handle_wrapper_t& handle) {
        std::vector<B>             data;
        std::vector<IdT>           sids;
        std::vector<staged_span_t> spans;
        uint64_t total;
        {
            std::unique_lock<std::shared_mutex> lock(mutex_);
            if (staging_spans_.empty()) return;
            data  = std::move(staging_data_);
            sids  = std::move(staging_ids_);
            spans = std::move(staging_spans_);
            total = pending_total_count_;
            pending_total_count_ = 0;
            staging_data_.clear();
            staging_ids_.clear();
            staging_spans_.clear();
        }

        auto res = handle.get_raft_resources();

        // --- GPU work: train the quantizer on the staged rows — NO LOCK ---
        //
        // The quantizer is a scale + offset derived from the value range
        // ([min,max] -> 8-bit codes), so it needs a representative sample of the
        // element population, not every row.
        //
        // The arena is contiguous, so the first n_train rows upload directly —
        // no intermediate copy. n_train == total except when free VRAM fell
        // since the one-time staging measurement; the staged rows are the first
        // stage_limit of the ARRIVAL stream either way (random for the
        // one-row-per-call builders, and a bulk caller's rows past the bound
        // were never staged, so there is nothing further to sample from).
        int64_t n_train = cap_train_rows_to_gpu_mem(
            std::min<int64_t>(static_cast<int64_t>(total),
                              static_cast<int64_t>(quantizer_train_limit_)));
        train_quantizer_from_host(handle, data.data(), n_train);

        // --- Quantize the staged rows on the CPU and store. The quantizer is
        // trained (above), so B->T is a pure host affine map — no per-row GPU
        // round-trip. One transform_host call per SPAN, and the production path
        // merges into a single span. ---
        for (const staged_span_t& sp : spans) {
            std::unique_lock<std::shared_mutex> lock(mutex_);
            uint64_t target_offset;
            if (sp.offset == -1) {
                target_offset = current_offset_;
                current_offset_ += sp.count;
            } else {
                target_offset = static_cast<uint64_t>(sp.offset);
                if (target_offset + sp.count > current_offset_) {
                    current_offset_ = target_offset + sp.count;
                }
            }
            if (current_offset_ > count) count = current_offset_;

            size_t required_elements = static_cast<size_t>(current_offset_) * dimension;
            if (flattened_host_dataset.size() < required_elements) {
                flattened_host_dataset.resize(required_elements);
            }
            quantizer_.template transform_host<T>(
                data.data() + static_cast<size_t>(sp.start_row) * dimension,
                flattened_host_dataset.data() + target_offset * dimension,
                static_cast<size_t>(sp.count) * dimension);

            if (this->dist_mode == DistributionMode_SHARDED) {
                int num_shards = static_cast<int>(this->devices_.size());
                if (this->shard_sizes_.size() != (size_t)num_shards) {
                    this->shard_sizes_.assign(num_shards, 0);
                }
                uint64_t shard_total = this->current_offset_;
                uint64_t rows_per_shard = (shard_total / num_shards) & ~static_cast<uint64_t>(31);
                for (int i = 0; i < num_shards - 1; ++i) this->shard_sizes_[i] = rows_per_shard;
                this->shard_sizes_.back() = shard_total - rows_per_shard * (num_shards - 1);
            }

            if (sp.has_ids) {
                // Same all-ids-or-none contract as add_chunk; a span that starts past
                // the end of host_ids would zero-fill the gap.
                if (host_ids.size() < target_offset) {
                    throw std::runtime_error(
                        "flush_pending: would leave rows " + std::to_string(host_ids.size()) +
                        ".." + std::to_string(target_offset) + " without ids; an index is "
                        "either all-ids or all-id-less, not a mix");
                }
                if (host_ids.size() < current_offset_) {
                    host_ids.resize(current_offset_);
                }
                const IdT* span_ids = sids.data() + sp.ids_start;
                std::copy(span_ids, span_ids + sp.count, host_ids.begin() + target_offset);
                if (id_index_built_) {
                    for (uint64_t i = 0; i < sp.count; ++i) {
                        id_to_index_[span_ids[i]] = target_offset + i;
                    }
                }
            }
        }

        // Release the arena now that every staged row has been quantized into
        // flattened_host_dataset; it is never read again.
        std::vector<B>().swap(data);
        std::vector<IdT>().swap(sids);
    }

    // Shared 1-byte (int8/uint8) ingest path for add_chunk_float and
    // add_chunk_quantize.
    //
    // The two differ only in how the rows arrive: add_chunk_quantize is handed
    // base-typed rows directly, add_chunk_float converts its f32 input to B
    // first. Everything after that — the staging bound, the bulk-training
    // shortcut, the split against the bound, the flush, and the trained
    // fast-path quantize of the remainder — was identical, and keeping two
    // verbatim copies in step by hand is exactly how the paths drift.
    //
    // Runs INSIDE a submit_main task (the caller owns the submit/wait), so GPU
    // work is legal here and `rows` stays alive for the whole call.
    void ingest_quantized_rows(raft_handle_wrapper_t& handle, const B* rows,
                               uint64_t chunk_count, int64_t offset, const IdT* ids) {
                {
                    std::shared_lock<std::shared_mutex> lock(mutex_);
                    if (is_loaded_) throw std::runtime_error("Cannot add chunk to built index");
                }
                bool trained;
                uint64_t staged = 0;   // rows of this chunk taken by staging
                {
                    std::shared_lock<std::shared_mutex> lock(mutex_);
                    trained = quantizer_.is_trained();
                }
                if (!trained) {
                    // Measured with NO lock held: it issues cudaMemGetInfo and
                    // may log when the device trims the sample, and CLAUDE.md
                    // rule 1 forbids a GPU call under the mutex. Memoized, so
                    // this costs one driver query per index.
                    const uint64_t stage_limit = staging_row_limit();
                    bool should_flush = false;
                    // A caller that hands over at least a full training
                    // sample in ONE contiguous buffer needs no staging at
                    // all: train straight off their rows, then quantize the
                    // whole chunk on the trained path below. Costs no host
                    // allocation (the upload reads the caller's buffer
                    // directly) and needs no strided sample. `staged` stays
                    // 0, so the fast path stores every row exactly once.
                    //
                    // WHY KEEP THIS for a path production does not take (the
                    // builders always pass chunk_count == 1): without it a bulk
                    // caller stages the first stage_limit rows, copying them
                    // into the arena for no reason — they are already contiguous
                    // and alive in the caller's buffer for the whole call. The C
                    // API, the .cu tests and benchmark_cuvs all take this path,
                    // and it is the only one that trains on the whole of a bulk
                    // chunk rather than on its first stage_limit rows.
                    //
                    // The upload is bounded by cap_train_rows_to_gpu_mem, so
                    // it never exceeds 60% of free VRAM however large the
                    // chunk is. Two cases follow:
                    //   chunk <= that cap  training covers the ENTIRE chunk,
                    //                      so a value-ordered bulk load
                    //                      learns a range over all of it.
                    //                      This is the common case: 1M rows
                    //                      at dim 768 / f32 is 3 GB, inside
                    //                      60% of an 8 GB card.
                    //   chunk >  that cap  training covers the chunk's
                    //                      LEADING rows only (e.g. ~1.4M of
                    //                      a 10M-row call on an 8 GB card),
                    //                      so a value-ordered load that big
                    //                      still learns a prefix range and
                    //                      clamps its tail. Accepted: it
                    //                      needs a single call larger than
                    //                      60% of VRAM from a caller whose
                    //                      rows are value-ordered, and no
                    //                      shipping path passes
                    //                      chunk_count > 1 at all.
                    bool arena_empty;
                    {
                        std::shared_lock<std::shared_mutex> lock(mutex_);
                        arena_empty = (pending_total_count_ == 0);
                    }
                    if (arena_empty && chunk_count >= stage_limit) {
                        // Re-check under the exclusive lock before training:
                        // set_quantizer() may have pinned an explicit range
                        // between the shared_lock read above and here, and
                        // training would silently overwrite it. The staging
                        // branch does the same re-check.
                        bool do_train;
                        {
                            std::unique_lock<std::shared_mutex> lock(mutex_);
                            do_train = !quantizer_.is_trained();
                        }
                        if (do_train) {
                            // Bounded by free VRAM ONLY, deliberately not by
                            // quantizer_train_limit_: that limit sizes the
                            // host STAGING arena, and this path stages
                            // nothing — it uploads out of the caller's own
                            // buffer. Applying it here would train on the
                            // first train_limit rows of a value-ordered bulk
                            // load and clamp the tail, for no memory saving.
                            train_quantizer_from_host(
                                handle, rows,
                                cap_train_rows_to_gpu_mem(
                                    static_cast<int64_t>(chunk_count)));
                        }
                        trained = true;
                    } else {
                    {
                        std::unique_lock<std::shared_mutex> lock(mutex_);
                        if (!quantizer_.is_trained()) {
                            // Stage only what still fits under the bound. The
                            // check used to run AFTER appending the whole chunk,
                            // so a single add_chunk_quantize(base, 1'000'000, ...)
                            // staged 1M rows against a 100k bound and the bound
                            // guaranteed nothing (cgo/cuvs/test/benchmark_cuvs.cu
                            // hands over a whole dataset in one call). Splitting
                            // here is what makes the bound hold for ANY caller;
                            // the rows past the split are quantized below, on the
                            // trained fast path, and never staged.
                            uint64_t room = (stage_limit > pending_total_count_)
                                          ? (stage_limit - pending_total_count_) : 0;
                            staged = std::min<uint64_t>(chunk_count, room);
                            if (staged > 0) {
                                stage_rows_locked(rows, staged, offset,
                                                  ids, stage_limit);
                            }
                            if (pending_total_count_ >= stage_limit) {
                                should_flush = true;
                            }
                        } else {
                            trained = true; // trained on another thread while copying
                        }
                    }
                    if (should_flush) {
                        flush_pending_float_chunks_internal(handle);
                    }
                    }   // end of the non-bulk staging branch
                    // Fully staged (and possibly flushed with the rest) — done.
                    if (!trained && staged == chunk_count) return;
                    // Otherwise the quantizer is trained now — either by the flush
                    // above, or by a set_quantizer() that raced in — and the rows
                    // from `staged` on are quantized directly below.
                }

                // Quantizer trained: CPU affine map straight into the dataset
                // (pure host transform — no per-chunk GPU round-trip). Operates
                // on the rows staging did NOT take (all of them in the steady
                // state, where staged == 0).
                const B*   q_data   = rows + staged * dimension;
                const IdT* q_ids    = ids ? ids + staged : nullptr;
                uint64_t   q_count  = chunk_count - staged;
                int64_t    q_offset = (offset == -1)
                                    ? -1 : offset + static_cast<int64_t>(staged);
                if (q_count == 0) return;

                std::unique_lock<std::shared_mutex> lock(mutex_);
                uint64_t target_offset;
                if (q_offset == -1) {
                    target_offset = current_offset_;
                    current_offset_ += q_count;
                } else {
                    target_offset = static_cast<uint64_t>(q_offset);
                    if (target_offset + q_count > current_offset_) {
                        current_offset_ = target_offset + q_count;
                    }
                }
                if (current_offset_ > count) count = current_offset_;

                size_t required_elements = static_cast<size_t>(current_offset_) * dimension;
                if (flattened_host_dataset.size() < required_elements) {
                    flattened_host_dataset.resize(required_elements);
                }
                quantizer_.template transform_host<T>(
                    q_data,
                    flattened_host_dataset.data() + (target_offset * dimension),
                    static_cast<size_t>(q_count) * dimension);

                if (this->dist_mode == DistributionMode_SHARDED) {
                    int num_shards = static_cast<int>(this->devices_.size());
                    if (this->shard_sizes_.size() != (size_t)num_shards) {
                        this->shard_sizes_.assign(num_shards, 0);
                    }
                    uint64_t total = this->current_offset_;
                    uint64_t rows_per_shard = (total / num_shards) & ~static_cast<uint64_t>(31);
                    for (int i = 0; i < num_shards - 1; ++i) this->shard_sizes_[i] = rows_per_shard;
                    this->shard_sizes_.back() = total - rows_per_shard * (num_shards - 1);
                }

                if (q_ids) {
                    this->set_ids_internal(q_ids, q_count, target_offset);
                }
                return;
    }


    void add_chunk_float(const float* chunk_data, uint64_t chunk_count, int64_t offset = -1, const IdT* ids = nullptr) {
        uint64_t job_id = worker->submit_main(
            [this, chunk_data, chunk_count, offset, ids](raft_handle_wrapper_t& handle) -> std::any {
                {
                    std::shared_lock<std::shared_mutex> lock(mutex_);
                    if (is_loaded_) throw std::runtime_error("Cannot add chunk to built index");
                }

                // If quantization is needed (T is 1-byte)
                if constexpr (sizeof(T) == 1) {
                    // The staging arena and the quantizer both work on the
                    // SOURCE type B, so convert the incoming f32 chunk once
                    // (identical bytes when B==float; per-element float->half
                    // cast when B==half) and hand it to the shared 1-byte
                    // ingest path — the same one add_chunk_quantize uses.
                    std::vector<B> chunk_b(chunk_count * dimension);
                    for (size_t i = 0; i < chunk_count * dimension; ++i) {
                        chunk_b[i] = static_cast<B>(chunk_data[i]);
                    }
                    this->ingest_quantized_rows(handle, chunk_b.data(), chunk_count, offset, ids);
                    return std::any();
		} else {
                    // Storage is float/half: no quantizer, no staging — copy
                    // straight into the dataset.
                    std::unique_lock<std::shared_mutex> lock(mutex_);
                    uint64_t target_offset;
                    if (offset == -1) {
                        target_offset = current_offset_;
                        current_offset_ += chunk_count;
                    } else {
                        target_offset = static_cast<uint64_t>(offset);
                        if (target_offset + chunk_count > current_offset_) {
                            current_offset_ = target_offset + chunk_count;
                        }
                    }
                    if (current_offset_ > count) count = current_offset_;

                    size_t required_elements = static_cast<size_t>(current_offset_) * dimension;
                    if (flattened_host_dataset.size() < required_elements) {
                        flattened_host_dataset.resize(required_elements);
                    }
                    // For T=float: trivial copy. For T=__half: implicit float→half per element
                    // via __half::operator=(float), which is correct (float32→float16 narrowing).
                    std::copy(chunk_data, chunk_data + chunk_count * dimension, flattened_host_dataset.begin() + (target_offset * dimension));

                    if (this->dist_mode == DistributionMode_SHARDED) {
                        int num_shards = static_cast<int>(this->devices_.size());
                        if (this->shard_sizes_.size() != (size_t)num_shards) {
                            this->shard_sizes_.assign(num_shards, 0);
                        }
                        uint64_t total = this->current_offset_;
                        uint64_t rows_per_shard = (total / num_shards) & ~static_cast<uint64_t>(31);
                        for (int i = 0; i < num_shards - 1; ++i) this->shard_sizes_[i] = rows_per_shard;
                        this->shard_sizes_.back() = total - rows_per_shard * (num_shards - 1);
                    }

                    if (ids) {
                        this->set_ids_internal(ids, chunk_count, target_offset);
                    }
                }
                return std::any();
            }
        );
        auto res = worker->wait(job_id).get();
        if (res.error) std::rethrow_exception(res.error);
    }

    void train_quantizer(const B* train_data, uint64_t n_samples) {
        uint64_t job_id = worker->submit_main(
            [this, train_data, n_samples](raft_handle_wrapper_t& handle) -> std::any {
                auto res = handle.get_raft_resources();
                auto train_host_view = raft::make_host_matrix_view<const B, int64_t>(train_data, n_samples, dimension);
                auto train_device = raft::make_device_matrix<B, int64_t>(*res, n_samples, dimension);
                raft::copy(*res, train_device.view(), train_host_view);
                quantizer_.train(*res, train_device.view());
                handle.sync();
                return std::any();
            }
        );
        auto res = worker->wait(job_id).get();
        if (res.error) std::rethrow_exception(res.error);
    }

    void train_quantizer_if_needed() {
        if constexpr (sizeof(T) == 1) {
            uint64_t job_id = worker->submit_main(
                [this](raft_handle_wrapper_t& handle) -> std::any {
                    // 1. Flush any buffered chunks first
                    flush_pending_float_chunks_internal(handle);

                    // 2. Do NOT auto-train the quantizer from flattened_host_dataset.
                    // For a 1-byte storage type that buffer only ever holds STORAGE
                    // bytes — raw T from add_chunk(T*) (a pre-quantized index) or the
                    // post-flush quantized output — never original floats. Training on
                    // it would learn the COMPRESSED range (e.g. int8 [-128,127]) instead
                    // of the true float range, so later base-typed search/extend would
                    // silently quantize against the wrong min/max.
                    //
                    // Correct training happens above in flush_pending_float_chunks_internal()
                    // on the ORIGINAL floats buffered by add_chunk_float()/add_chunk_quantize().
                    // A pre-quantized index (built solely via add_chunk(T*)) therefore
                    // leaves the quantizer untrained; base-typed (B) search/extend on it
                    // requires an explicit range via set_quantizer() first. Both base-typed
                    // entry points already throw "quantizer not trained" while it is
                    // untrained — search via quantize_query() and extend via
                    // upload_float_matrix_as_T() — so the op fails loudly instead of
                    // mis-quantizing against a wrong range.
                    return std::any();
                }
            );
            auto res = worker->wait(job_id).get();
            if (res.error) std::rethrow_exception(res.error);
        }
    }

    void set_quantizer(float min, float max) {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        quantizer_.set_quantizer(min, max);
    }

    void get_quantizer(float* min, float* max) {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        *min = static_cast<float>(quantizer_.min());
        *max = static_cast<float>(quantizer_.max());
    }

    // Set the number of rows to stage and train the int8/uint8 quantizer on. 0 keeps the default (kDefaultQuantizerTrainLimit).
    // Call before build/flush; it sizes the training SAMPLE only, never the
    // staging buffer -- it IS the staging bound: rows are staged until this
    // many are held, then the quantizer trains on them and the buffer is freed.
    // Unclamped on purpose; cap_train_rows_to_gpu_mem() trims the device copy if
    // the value is larger than free VRAM allows.
    void set_quantizer_train_limit(uint64_t n) {
        if (n == 0) return;
        {
            std::unique_lock<std::shared_mutex> lock(mutex_);
            quantizer_train_limit_ = n;
        }
        // Drop the memoized staging bound: it was derived from the OLD limit, so
        // leaving it would silently ignore this call. Normally a no-op — every
        // production caller sets the limit in the constructor, before any row is
        // staged — but a caller that changes it mid-build gets the value it
        // asked for rather than the one measured first.
        staging_row_limit_.store(0, std::memory_order_relaxed);
    }

    // ---- Native B-source quantization (base element B -> 1-byte T) ----
    // Base-typed (B) add: converts the SOURCE-typed chunk to storage T, the add
    // counterpart of search_quantize (symmetric: same B->T conversion). Routes by
    // (B,T): B==T is a native store; sizeof(T)==1 buffers the B chunk for deferred
    // quantizer training (the B->T transform happens at build via
    // flush_pending_float_chunks_internal — B==float and B==half both supported,
    // no f32 detour for half); the remaining (B=float, T=half) case casts f32->f16
    // via add_chunk_float (std::copy into vector<half> = __half assignment).
    void add_chunk_quantize(const B* chunk_data, uint64_t chunk_count, int64_t offset = -1, const IdT* ids = nullptr) {
        if constexpr (std::is_same_v<B, T>) {
            // B == T: no conversion — native storage add.
            this->add_chunk(chunk_data, chunk_count, offset, ids);
        } else if constexpr (sizeof(T) == 1) {
            // int8/uint8 storage: quantize B -> T. Rows are staged raw until the
            // quantizer is trained (nothing can be quantized before it exists),
            // then every later chunk is mapped on the fly straight into
            // flattened_host_dataset. Staging stops at quantizer_train_limit_
            // rows — the training sample — or at build(), whichever comes first,
            // so the raw buffer never exceeds the sample it exists to feed. Same
            // stage/flush/
            // stream shape as add_chunk_float, but the input is already base type
            // B (no f32->B conversion). GPU training must run in a worker task,
            // so submit_main.
            uint64_t job_id = worker->submit_main(
                [this, chunk_data, chunk_count, offset, ids](raft_handle_wrapper_t& handle) -> std::any {
                    {
                        std::shared_lock<std::shared_mutex> lock(mutex_);
                        if (is_loaded_) throw std::runtime_error("Cannot add chunk to built index");
                    }
                    this->ingest_quantized_rows(handle, chunk_data, chunk_count, offset, ids);
                    return std::any();
                }
            );
            auto res = worker->wait(job_id).get();
            if (res.error) std::rethrow_exception(res.error);
        } else if constexpr (std::is_same_v<B, float>) {
            // B=float, T=half (sizeof(T)!=1): f32 -> T cast via add_chunk_float.
            this->add_chunk_float(chunk_data, chunk_count, offset, ids);
        } else {
            throw std::runtime_error("add_chunk_quantize: unsupported (base,storage) type combination");
        }
    }

    // Returns a snapshot of host_ids by value. The previous signature
    // (const IdT*) released the shared_lock before the caller could read,
    // so a concurrent extend() resize would invalidate the pointer.
    // Callers that only need to test for empty can compare the returned
    // vector's empty() instead. Zero call sites today, but the contract
    // change forecloses the dangling-pointer trap if one is added later.
    std::vector<IdT> get_host_ids() const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return host_ids;
    }

    void save_ids(const std::string& filename) const {
        std::ofstream os(filename, std::ios::binary);
        if (!os) throw std::runtime_error("Failed to open file for saving IDs: " + filename);
        // Hold a single lock for the entire snapshot to avoid TOCTOU: another
        // thread modifying host_ids between the size read and the data write
        // would produce a file whose header and body disagree.
        std::shared_lock<std::shared_mutex> lock(mutex_);
        uint64_t size = host_ids.size();
        os.write(reinterpret_cast<const char*>(&size), sizeof(size));
        if (size > 0) {
            os.write(reinterpret_cast<const char*>(host_ids.data()), size * sizeof(IdT));
        }
    }

    void load_ids(const std::string& filename) {
        std::ifstream is(filename, std::ios::binary);
        // Any open failure here is a real error — callers that treat "no
        // sidecar" as legitimate must probe the file before calling.
        // (See the three load() sites in cagra/ivf_flat/ivf_pq.hpp which do
        // exactly this.) load_common_components is the manifest-driven
        // counterpart: it only calls load_ids when m.has_ids is true.
        if (!is) throw std::runtime_error("Failed to open file for loading IDs: " + filename);
        uint64_t size;
        is.read(reinterpret_cast<char*>(&size), sizeof(size));
        // Read STRAIGHT into host_ids. The previous shape staged into a
        // temp_ids(size) and then let set_ids copy it into host_ids, so both
        // buffers were live at once and the load peaked at 2*size*sizeof(IdT) --
        // ~1.4 GB at 88M rows where the retained array is ~704 MB. The host
        // admission this path takes is sized from ids.bin, i.e. the RETAINED
        // array, so the staging copy was demand nothing had admitted.
        //
        // Resizing under the lock and reading outside it keeps the lock off the
        // file I/O: host_ids.data() is stable once resized, and nothing else can
        // reach this index during a load.
        IdT* dst = nullptr;
        {
            std::unique_lock<std::shared_mutex> lock(mutex_);
            this->host_ids.clear();
            this->id_to_index_.clear();
            // Back to "unbuilt", not "complete and empty": host_ids is repopulated
            // below, and the map must be rebuilt from it on the next delete.
            this->id_index_built_ = false;
            if (size > 0) {
                this->host_ids.resize(size);
                dst = this->host_ids.data();
            }
        }
        if (size > 0) {
            is.read(reinterpret_cast<char*>(dst), size * sizeof(IdT));
            if (!is) {
                std::unique_lock<std::shared_mutex> lock(mutex_);
                this->host_ids.clear();
                throw std::runtime_error("Short read loading IDs from: " + filename);
            }
        }
    }

    // Returns a string name for the template element type T.
    std::string element_type_name() const {
        if constexpr (std::is_same_v<T, float>) return "float32";
        else if constexpr (sizeof(T) == 2)      return "float16";
        else if constexpr (std::is_same_v<T, int8_t>) return "int8";
        else return "uint8";
    }

    // Creates a directory and all its parents. Ignores EEXIST at each level.
    static void ensure_dir(const std::string& dir) {
        for (size_t pos = 1; pos <= dir.size(); ++pos) {
            if (pos == dir.size() || dir[pos] == '/') {
                std::string partial = dir.substr(0, pos);
                if (partial.empty() || partial == ".") continue;
                if (::mkdir(partial.c_str(), 0755) != 0 && errno != EEXIST) {
                    throw std::runtime_error("Failed to create directory: " + partial +
                                             " (errno=" + std::to_string(errno) + ")");
                }
            }
        }
    }

    // Writes the soft-delete bitset to {dir}/bitset.bin.
    // Format: [uint64 n_bits][uint64 n_words][uint64 deleted_count][uint32 words...]
    void save_bitset(const std::string& dir) const {
        std::string filename = dir + "/bitset.bin";
        std::ofstream os(filename, std::ios::binary);
        if (!os) throw std::runtime_error("Failed to open bitset file for writing: " + filename);
        uint64_t n_bits, n_words, d_count;
        std::vector<uint32_t> bs_copy;
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            n_bits  = current_offset_;
            n_words = deleted_bitset_.size();
            d_count = deleted_count_;
            bs_copy = deleted_bitset_;
        }
        os.write(reinterpret_cast<const char*>(&n_bits),       sizeof(n_bits));
        os.write(reinterpret_cast<const char*>(&n_words),      sizeof(n_words));
        os.write(reinterpret_cast<const char*>(&d_count), sizeof(d_count));
        if (n_words > 0) {
            os.write(reinterpret_cast<const char*>(bs_copy.data()),
                     n_words * sizeof(uint32_t));
        }
    }

    // Restores the soft-delete bitset from a file written by save_bitset().
    void load_bitset_from_file(const std::string& filename) {
        std::ifstream is(filename, std::ios::binary);
        if (!is) throw std::runtime_error("Failed to open bitset file for reading: " + filename);
        uint64_t n_bits = 0, n_words = 0, d_count = 0;
        is.read(reinterpret_cast<char*>(&n_bits),       sizeof(n_bits));
        is.read(reinterpret_cast<char*>(&n_words),      sizeof(n_words));
        is.read(reinterpret_cast<char*>(&d_count), sizeof(d_count));
        std::vector<uint32_t> temp_bs(n_words);
        if (n_words > 0) {
            is.read(reinterpret_cast<char*>(temp_bs.data()),
                    n_words * sizeof(uint32_t));
        }
        
        {
            std::unique_lock<std::shared_mutex> lock(mutex_);
            deleted_bitset_ = std::move(temp_bs);
            deleted_count_ = d_count;
            bitset_version_.fetch_add(1);
        } // release mutex_ before acquiring device cache locks
        {
            std::lock_guard<std::mutex> ds_lock(device_bitsets_mutex_);
            device_deleted_bitsets_.clear();
        }
        {
            std::lock_guard<std::mutex> ss_lock(device_shard_bitsets_mutex_);
            device_shard_bitsets_.clear();
        }
    }

    // -------------------------------------------------------------------------
    // Manifest helpers — shared by save_dir / load_dir in all derived classes
    // -------------------------------------------------------------------------

    struct manifest_data_t {
        std::string raw;          // full manifest.json content
        std::string comp_json;    // "components" sub-object
        bool has_ids            = false;
        bool has_quantizer      = false;
        bool has_bitset         = false;
        bool has_filter         = false;
    };

    // Saves ids, quantizer, bitset, and filter data (when present) to dir.
    // Returns comp_entry strings for each saved file.
    std::vector<std::string> save_common_components(const std::string& dir) const {
        bool has_ids, has_quantizer, has_bitset, has_filter;
        // Snapshot the filter data under the lock; writing to disk happens without
        // holding the lock since FilterStore::save only reads from its buffers.
        FilterStore filter_snapshot;
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            has_ids            = !this->host_ids.empty();
            has_quantizer      = this->quantizer_.is_trained();
            has_bitset         = !this->deleted_bitset_.empty();
            has_filter         = !this->filter_host_.empty();
            if (has_filter) filter_snapshot = this->filter_host_;  // copy
        }

        if (has_ids)            this->save_ids(dir + "/ids.bin");
        if (has_quantizer)      this->quantizer_.save_to_file(dir + "/quantizer.bin");
        if (has_bitset)         this->save_bitset(dir);
        if (has_filter)         filter_snapshot.save(dir + "/filter_data.bin");

        std::vector<std::string> entries;
        if (has_ids)            entries.push_back("    \"ids\": \"ids.bin\"");
        if (has_quantizer)      entries.push_back("    \"quantizer\": \"quantizer.bin\"");
        if (has_bitset)         entries.push_back("    \"bitset\": \"bitset.bin\"");
        if (has_filter)         entries.push_back("    \"filter_data\": \"filter_data.bin\"");
        return entries;
    }

    // Returns the JSON component entry for sharded index files.
    std::string shards_comp_entry() const {
        std::string s = "    \"shards\": [";
        for (int i = 0; i < static_cast<int>(this->devices_.size()); ++i) {
            s += "\"shard_" + std::to_string(i) + ".bin\"";
            if (i + 1 < static_cast<int>(this->devices_.size())) s += ", ";
        }
        s += "]";
        return s;
    }

    // Writes manifest.json to dir.
    // build_params_json: inner key:value lines for the "build_params" object.
    // comp_entries: per-component JSON lines for the "components" object.
    void write_manifest(const std::string& dir, const std::string& index_type,
                        const std::string& build_params_json,
                        const std::vector<std::string>& comp_entries) const {
        bool has_ids, has_quantizer, has_bitset, has_filter;
        uint64_t cap_val, len_val, del_count, bs_ver;
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            has_ids            = !this->host_ids.empty();
            has_quantizer      = this->quantizer_.is_trained();
            has_bitset         = !this->deleted_bitset_.empty();
            has_filter         = !this->filter_host_.empty();
            cap_val       = this->count;
            len_val       = this->current_offset_;
            del_count     = this->deleted_count_;
            bs_ver        = this->bitset_version_.load();
        }

        std::ofstream mf(dir + "/manifest.json");
        if (!mf) throw std::runtime_error("Failed to create manifest.json in: " + dir);

        mf << "{\n";
        mf << "  \"schema_version\": 1,\n";
        mf << "  \"index_type\": \""    << index_type                    << "\",\n";
        mf << "  \"element_type\": \""  << this->element_type_name()     << "\",\n";
        mf << "  \"dimension\": "       << this->dimension               << ",\n";
        mf << "  \"metric\": "          << static_cast<int>(this->metric) << ",\n";
        mf << "  \"dist_mode\": "       << static_cast<int>(this->dist_mode) << ",\n";
        mf << "  \"capacity\": "        << cap_val                       << ",\n";
        mf << "  \"length\": "          << len_val                       << ",\n";
        mf << "  \"has_ids\": "         << (has_ids       ? "true" : "false") << ",\n";
        mf << "  \"has_quantizer\": "   << (has_quantizer ? "true" : "false") << ",\n";
        mf << "  \"has_bitset\": "      << (has_bitset    ? "true" : "false") << ",\n";
        mf << "  \"has_filter\": "      << (has_filter    ? "true" : "false") << ",\n";
        mf << "  \"deleted_count\": "   << del_count                     << ",\n";
        mf << "  \"bitset_version\": "  << bs_ver                        << ",\n";
        mf << "  \"devices\": [";
        for (size_t i = 0; i < this->devices_.size(); ++i) {
            mf << this->devices_[i];
            if (i + 1 < this->devices_.size()) mf << ", ";
        }
        mf << "],\n";
        mf << "  \"build_params\": {\n" << build_params_json << "\n  },\n";
        mf << "  \"components\": {\n";
        for (size_t i = 0; i < comp_entries.size(); ++i) {
            mf << comp_entries[i];
            if (i + 1 < comp_entries.size()) mf << ",";
            mf << "\n";
        }
        mf << "  }\n}\n";
    }

    // Reads manifest.json from dir, validates schema and index_type,
    // restores common index fields, and returns parsed manifest data.
    manifest_data_t read_manifest(const std::string& dir, const std::string& expected_type) {
        std::ifstream mf(dir + "/manifest.json");
        if (!mf) throw std::runtime_error("Failed to open manifest.json in: " + dir);
        std::string raw((std::istreambuf_iterator<char>(mf)),
                         std::istreambuf_iterator<char>());

        int64_t schema_ver = json_int(raw, "schema_version");
        if (schema_ver != 1)
            throw std::runtime_error("Unsupported manifest schema_version: " +
                                     std::to_string(schema_ver));
        std::string idx_type = json_value(raw, "index_type");
        if (idx_type != expected_type)
            throw std::runtime_error("manifest index_type is '" + idx_type +
                                     "', expected '" + expected_type + "'");

        this->dimension       = static_cast<uint32_t>(json_int(raw, "dimension"));
        this->count           = static_cast<uint64_t>(json_int(raw, "capacity"));
        this->current_offset_ = static_cast<uint64_t>(json_int(raw, "length"));
        this->metric          = static_cast<distance_type_t>(json_int(raw, "metric"));
        this->dist_mode       = static_cast<distribution_mode_t>(json_int(raw, "dist_mode"));
        this->deleted_count_  = static_cast<uint64_t>(json_int(raw, "deleted_count"));

        manifest_data_t m;
        m.raw           = raw;
        m.comp_json          = json_object(raw, "components");
        m.has_ids            = json_bool(raw, "has_ids");
        m.has_quantizer      = json_bool(raw, "has_quantizer");
        m.has_bitset         = json_bool(raw, "has_bitset");
        m.has_filter         = json_bool(raw, "has_filter");
        return m;
    }

    // Loads ids, quantizer, bitset, and filter data from dir using the parsed manifest data.
    void load_common_components(const std::string& dir, const manifest_data_t& m) {
        if (m.has_ids) {
            this->load_ids(dir + "/" + json_value(m.comp_json, "ids"));
        }
        if (m.has_quantizer) {
            this->quantizer_.load_from_file(dir + "/" + json_value(m.comp_json, "quantizer"));
        }
        if (m.has_bitset) {
            this->load_bitset_from_file(dir + "/" + json_value(m.comp_json, "bitset"));
        }
        if (m.has_filter) {
            std::string fname = json_value(m.comp_json, "filter_data");
            std::unique_lock<std::shared_mutex> lock(mutex_);
            this->filter_host_.load(dir + "/" + fname);
        }
    }

    virtual std::string info() const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        std::string json = "{";
        json += "\"element_size\": " + std::to_string(sizeof(T)) + ", ";
        json += "\"dimension\": " + std::to_string(dimension) + ", ";
        json += "\"metric\": " + std::to_string((int)metric) + ", ";
        json += "\"status\": \"" + std::string(is_loaded_ ? "Loaded" : "Empty") + "\", ";
        json += "\"capacity\": " + std::to_string(count) + ", ";
        json += "\"current_length\": " + std::to_string(current_offset_) + ", ";
        json += "\"dist_mode\": " + std::to_string((int)dist_mode) + ", ";
        json += "\"has_ids\": " + std::string(host_ids.empty() ? "false" : "true") + ", ";
        json += "\"devices\": [";
        for (size_t i = 0; i < devices_.size(); ++i) {
            json += std::to_string(devices_[i]) + (i == devices_.size() - 1 ? "" : ", ");
        }
        json += "]";
        return json; // Caller will close the object or add more fields
    }

protected:
    // Scalar quantizer over the SOURCE element type B (float or half). Used only
    // when the STORAGE type T is 1-byte (int8/uint8); for float/half storage the
    // add path casts B->T directly with no quantizer.
    scalar_quantizer_t<B> quantizer_;
    uint64_t current_offset_ = 0;
    // Serializes concurrent extend() calls. Held across GPU work and count update so that
    // set_ids() offsets always match the GPU execution order. Does NOT block searches.
    std::mutex extend_mutex_;

    // Common scaffolding for extend / extend_float in IVF-Flat, IVF-PQ, and
    // CAGRA. Caller supplies a dispatch_fn that performs the per-device GPU
    // work via this->extend_internal[_float]. The helper owns the
    // CLAUDE.md-rule-4 contract — `set_ids_internal`, `count`, and
    // `current_offset_` are always updated together under the same
    // unique_lock — and the dist_mode-specific worker dispatch:
    //
    //   - pre-extend `is_loaded_` / `n_rows == 0` check (unique_lock)
    //   - snapshot `old_count`
    //   - acquire `extend_mutex_` to serialize concurrent extends
    //   - generate sequential IDs, dispatch per dist_mode
    //   - post-extend `set_ids_internal` + count / current_offset_ /
    //     shard_sizes_ update (unique_lock)
    //
    // dispatch_fn signature:
    //   void(raft_handle_wrapper_t& handle, const int64_t* seq_ids, uint64_t n_rows)
    //
    // `support_sharded` is checked at runtime — CAGRA passes false because
    // cuVS does not support SHARDED CAGRA extend. `fn_name` is used only to
    // format error messages.
    template <typename DispatchFn>
    void run_extend(const char* fn_name,
                    uint64_t n_rows,
                    const IdT* new_ids,
                    bool support_sharded,
                    DispatchFn&& dispatch_fn) {
        uint64_t old_count;
        {
            std::unique_lock<std::shared_mutex> lock(this->mutex_);
            if (!this->is_loaded_) {
                throw std::runtime_error(std::string(fn_name) + ": index not built");
            }
            if (n_rows == 0) return;
            // The other half of the all-ids-or-all-id-less contract enforced by the
            // writers (see add_chunk). Those catch a hole BEFORE the ids; this catches
            // one after: extending an id-bearing index without ids leaves the new rows
            // with no entry in host_ids, so search resolves them to -1 (map_neighbor_id
            // falls back when global_pos runs past host_ids) and delete_id can never
            // address them. Checked before any GPU work so the refusal costs nothing.
            //
            // An all-id-less extend of an all-id-less index is unaffected and stays
            // supported -- host_ids is empty on both sides, and run_extend skips
            // set_ids_internal entirely when new_ids is null.
            if (!new_ids && !this->host_ids.empty()) {
                throw std::runtime_error(
                    std::string(fn_name) + ": index has ids for its existing " +
                    std::to_string(this->host_ids.size()) + " rows, so the extension must "
                    "supply them too; an index is either all-ids or all-id-less, not a mix");
            }
            old_count = this->count;
        }

        // Serialize concurrent extends — callers queue here rather than race
        std::lock_guard<std::mutex> extend_lock(this->extend_mutex_);

        if (this->dist_mode == DistributionMode_REPLICATED) {
            std::vector<int64_t> seq_ids(n_rows);
            std::iota(seq_ids.begin(), seq_ids.end(), static_cast<int64_t>(old_count));
            this->worker->submit_all_devices(
                [&](raft_handle_wrapper_t& handle) -> std::any {
                    dispatch_fn(handle, seq_ids.data(), n_rows);
                    return std::any();
                });
        } else if (this->dist_mode == DistributionMode_SHARDED) {
            if (!support_sharded) {
                throw std::runtime_error(std::string(fn_name) +
                                         ": SHARDED mode not supported");
            }
            // Extend the last shard only. Compute shard-local seq_ids.
            const int num_shards = static_cast<int>(this->devices_.size());
            uint64_t last_shard_offset = 0;
            for (int r = 0; r < num_shards - 1; ++r) {
                last_shard_offset += this->shard_sizes_[r];
            }
            const uint64_t old_shard_size = old_count - last_shard_offset;
            std::vector<int64_t> seq_ids(n_rows);
            std::iota(seq_ids.begin(), seq_ids.end(), static_cast<int64_t>(old_shard_size));
            const size_t last_rank = static_cast<size_t>(num_shards - 1);
            uint64_t job_id = this->worker->submit_to_rank(last_rank,
                [&](raft_handle_wrapper_t& handle) -> std::any {
                    dispatch_fn(handle, seq_ids.data(), n_rows);
                    return std::any();
                });
            auto result_wait = this->worker->wait(job_id).get();
            if (result_wait.error) std::rethrow_exception(result_wait.error);
        } else {
            std::vector<int64_t> seq_ids(n_rows);
            std::iota(seq_ids.begin(), seq_ids.end(), static_cast<int64_t>(old_count));
            uint64_t job_id = this->worker->submit_main(
                [&](raft_handle_wrapper_t& handle) -> std::any {
                    dispatch_fn(handle, seq_ids.data(), n_rows);
                    return std::any();
                });
            auto result_wait = this->worker->wait(job_id).get();
            if (result_wait.error) std::rethrow_exception(result_wait.error);
        }

        {
            std::unique_lock<std::shared_mutex> lock(this->mutex_);
            if (new_ids) {
                this->set_ids_internal(new_ids, n_rows, old_count);
            }
            if (this->dist_mode == DistributionMode_SHARDED) {
                this->shard_sizes_.back() += n_rows;
            }
            this->count          += n_rows;
            this->current_offset_ += n_rows;
        }
    }

    // Upload a [n_rows x dimension] T host matrix to a transient T device
    // buffer on raw_device_mr (pool-bypass — extend's upload buffer is
    // one-shot, freed on return). Returns the storage; caller takes a
    // device_matrix_view over storage.data() for the cuvs::extend call.
    // Does NOT sync — caller pairs with sync_stream() / handle.sync()
    // before the host-side input goes out of scope.
    rmm::device_uvector<T> upload_T_matrix(
        raft_handle_wrapper_t& handle, const T* host_data, uint64_t n_rows) {
        auto res    = handle.get_raft_resources();
        auto stream = raft::resource::get_cuda_stream(*res);
        // Claim the upload before allocating it. extend() decides how much it is
        // about to move to the device well before it moves it, and that window is
        // invisible to a live cudaMemGetInfo -- which is exactly what a claim is
        // for. The claim ends when this returns: by then the buffer exists and
        // every later admission sees it in the free figure, so holding it longer
        // would count the same bytes twice.
        const size_t upload_bytes = static_cast<size_t>(n_rows) * this->dimension * sizeof(T);
        matrixone::device_memory_governor::reservation upload_claim;
        if (upload_bytes > 0) {
            upload_claim = matrixone::device_memory_governor::reserve(upload_bytes, "index::upload", this->budget_percent());
        }
        rmm::device_uvector<T> storage(
            static_cast<size_t>(n_rows) * this->dimension, stream, matrixone::raw_device_mr_ref());
        auto device_view = raft::make_device_matrix_view<T, int64_t>(
            storage.data(), (int64_t)n_rows, (int64_t)this->dimension);
        raft::copy(*res, device_view,
                   raft::make_host_matrix_view<const T, int64_t>(
                       host_data, n_rows, this->dimension));
        return storage;
    }

    // Upload a [n_rows x dimension] float host matrix to a transient T
    // device buffer on raw_device_mr. If T is float, copies directly;
    // otherwise stages through a float device buffer and quantizes (1-byte
    // T) or casts (half). Same lifecycle / no-sync contract as
    // upload_T_matrix above.
    rmm::device_uvector<T> upload_float_matrix_as_T(
        raft_handle_wrapper_t& handle, const float* host_data, uint64_t n_rows) {
        auto res    = handle.get_raft_resources();
        auto stream = raft::resource::get_cuda_stream(*res);
        // As upload_T_matrix, but this path can stage more than the destination:
        // a non-float T also materialises the f32 source on device, and a half
        // base adds a B buffer on top. Charge the peak, not just the result --
        // under-claiming the staging is how a concurrent load gets admitted
        // against memory this upload is about to take.
        const size_t elems = static_cast<size_t>(n_rows) * this->dimension;
        size_t upload_bytes = elems * sizeof(T);
        if constexpr (!std::is_same_v<T, float>) {
            upload_bytes += elems * sizeof(float);
            if constexpr (!std::is_same_v<B, float>) {
                upload_bytes += elems * sizeof(B);
            }
        }
        matrixone::device_memory_governor::reservation upload_claim;
        if (upload_bytes > 0) {
            upload_claim = matrixone::device_memory_governor::reserve(upload_bytes, "index::upload", this->budget_percent());
        }
        rmm::device_uvector<T> storage(
            static_cast<size_t>(n_rows) * this->dimension, stream, matrixone::raw_device_mr_ref());
        auto device_view = raft::make_device_matrix_view<T, int64_t>(
            storage.data(), (int64_t)n_rows, (int64_t)this->dimension);
        if constexpr (std::is_same_v<T, float>) {
            raft::copy(*res, device_view,
                       raft::make_host_matrix_view<const float, int64_t>(
                           host_data, n_rows, this->dimension));
        } else {
            rmm::device_uvector<float> float_storage(
                static_cast<size_t>(n_rows) * this->dimension, stream, matrixone::raw_device_mr_ref());
            auto float_view = raft::make_device_matrix_view<float, int64_t>(
                float_storage.data(), (int64_t)n_rows, (int64_t)this->dimension);
            raft::copy(*res, float_view,
                       raft::make_host_matrix_view<const float, int64_t>(
                           host_data, n_rows, this->dimension));
            if constexpr (sizeof(T) == 1) {
                if (!this->quantizer_.is_trained()) {
                    throw std::runtime_error(
                        "upload_float_matrix_as_T: quantizer not trained");
                }
                if constexpr (std::is_same_v<B, float>) {
                    this->quantizer_.template transform<T>(
                        *res, float_view, storage.data(), true);
                } else {
                    // B == half: quantizer is half-source. Cast the f32 input to
                    // half on-device, then transform half -> T.
                    rmm::device_uvector<B> b_storage(
                        static_cast<size_t>(n_rows) * this->dimension, stream, matrixone::raw_device_mr_ref());
                    auto b_view = raft::make_device_matrix_view<B, int64_t>(
                        b_storage.data(), (int64_t)n_rows, (int64_t)this->dimension);
                    raft::copy(*res, b_view, float_view);
                    this->quantizer_.template transform<T>(
                        *res, b_view, storage.data(), true);
                }
            } else {
                // T is half — cast float → half
                raft::copy(*res, device_view, float_view);
            }
        }
        return storage;
    }

    // Deferred B-source chunk buffer for quantizer training (1-byte storage T).
    // See class-level comment block above for full description. Holds the raw
    // SOURCE element type B (float or half); the quantizer trains on B and
    // transforms B->T at flush time.
    // Rows staged by ONE add_chunk_* call, described as a range inside the
    // shared arenas (staging_data_ / staging_ids_) instead of owning its own
    // buffers the way the old pending_float_chunk_t did.
    //
    // WHY THIS EXISTS AT ALL — the arenas are appended sequentially by a single
    // worker thread, so row positions are implicit and a span looks redundant.
    // It is not, because two properties are per-CALL, not per-cycle, and flush
    // has to reproduce them exactly:
    //
    //   offset   Where the caller wants these rows placed. -1 (every caller
    //            today) means "append at current_offset_", so consecutive calls
    //            form one run. A caller passing an explicit position instead
    //            starts a new, separately-placed group; without spans the flush
    //            could only place everything sequentially and would silently put
    //            those rows at the wrong index.
    //   has_ids  Whether the caller supplied ids. The API allows nullptr, and a
    //            span without ids must be skipped by the id/id_to_index_ update
    //            rather than reading someone else's ids. ids_start is that
    //            span's first index in staging_ids_, which is why a no-ids call
    //            does not shift the ids of the calls around it.
    //
    // WHAT IT COSTS IN PRACTICE — nothing: consecutive appends that agree about
    // ids merge (see stage_rows_locked), so the shipping path (one row per call,
    // offset -1, ids always present) produces EXACTLY ONE span whether it stages
    // 1 row or 100 000, and flush runs its loop once. Spans multiply only for a
    // caller that interleaves explicit offsets or alternates ids, which no
    // caller in this repo does — every C entry point hardcodes offset -1.
    struct staged_span_t {
        uint64_t start_row;  ///< first row of this span within staging_data_
        uint64_t count;      ///< rows in this span
        int64_t  offset;     ///< -1 = append at current_offset_; >= 0 = explicit
        uint64_t ids_start;  ///< this span's first index in staging_ids_ (iff has_ids)
        bool     has_ids;    ///< false => flush skips the id update for these rows
    };
    // (kQuantizerTrainThreshold, a hard 1000-row early-train trigger, was
    // removed: it trained every f32->int8/uint8 build on the first ~1000 rows
    // and made set_quantizer_train_limit inert on that path. Both paths now
    // stage exactly quantizer_train_limit_ rows.)
    // Rows staged and trained on for the int8/uint8 scalar quantizer. Default
    // 100000; settable per index via set_quantizer_train_limit, and capped to
    // 60% of free GPU memory (cap_train_rows_to_gpu_mem / staging_row_limit).
    // 100k rows give a fine 0.99-quantile estimate at a few hundred MB of f32
    // even at high dim; 1M would be ~3-4 GB and get capped.
    static constexpr uint64_t kDefaultQuantizerTrainLimit =
        matrixone::kDefaultQuantizerTrainLimit;
    uint64_t quantizer_train_limit_ = kDefaultQuantizerTrainLimit;
    // Contiguous staging arena: ONE allocation sized to the staging bound (which
    // is known before the first row lands), appended into as rows arrive,
    // uploaded to the device in place, then released at flush. Replaces a
    // vector-of-vectors that cost two heap allocations plus a 64-byte record per
    // staged ROW (the builders stage one row per call) and forced a second
    // full-size copy at flush just to make the rows contiguous for raft::copy.
    std::vector<B>             staging_data_;
    std::vector<IdT>           staging_ids_;
    std::vector<staged_span_t> staging_spans_;
    uint64_t pending_total_count_ = 0;
    // First reservation step for the staging arenas — big enough that a
    // one-row-per-call build does not thrash on the early doublings, small
    // enough to be irrelevant for a tiny table.
    static constexpr uint64_t kStagingReserveFloorRows = kStagingReserveFloorRowsNs;
    // min(quantizer_train_limit_, GPU-trainable rows); measured once, then reused.
    // Atomic because staging_row_limit() runs OUTSIDE mutex_ (it issues a CUDA
    // driver query and may log, neither of which may happen under the lock).
    std::atomic<uint64_t> staging_row_limit_{0};
};

} // namespace matrixone
