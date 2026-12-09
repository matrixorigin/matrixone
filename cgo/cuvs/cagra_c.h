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

#ifndef CAGRA_C_H
#define CAGRA_C_H

#include "../membership.h"
#include "helper.h"
#include "cuvs_types.h"
#include <stdbool.h>

#ifdef __cplusplus
extern "C" {
#endif

// Opaque pointer to the C++ gpu_cagra_t object
typedef void* gpu_cagra_c;

// Opaque pointer to the C++ CAGRA search result object
typedef void* gpu_cagra_result_c;

// btype = base/query/quantizer-source element type (Quantization_F32 or F16).
// qtype = storage element type. Wired combos: F32 base {F32,F16,INT8,UINT8};
// F16 base {F16,INT8,UINT8}. Other combinations set errmsg and return NULL.

// Constructor for building from dataset
gpu_cagra_c gpu_cagra_new(const void* dataset_data, uint64_t count_vectors, uint32_t dimension,
                            distance_type_t metric, cagra_build_params_t build_params,
                            const int* devices, int device_count, uint32_t nthread,
                            distribution_mode_t dist_mode, quantization_t btype, quantization_t qtype,
                            const int64_t* ids, void* errmsg);

// Constructor for loading from file
gpu_cagra_c gpu_cagra_load_file(const char* filename, uint32_t dimension, distance_type_t metric,
                                 cagra_build_params_t build_params,
                                 const int* devices, int device_count, uint32_t nthread,
                                 distribution_mode_t dist_mode, quantization_t btype, quantization_t qtype, void* errmsg);

// Destructor
void gpu_cagra_destroy(gpu_cagra_c index_c, void* errmsg);

// Start function (initializes worker and resources)
void gpu_cagra_start(gpu_cagra_c index_c, void* errmsg);

// Build function (actually triggers the build/load logic)
void gpu_cagra_build(gpu_cagra_c index_c, void* errmsg);

// Constructor for an empty index (pre-allocates)
gpu_cagra_c gpu_cagra_new_empty(uint64_t total_count, uint32_t dimension, distance_type_t metric,
                                     cagra_build_params_t build_params,
                                     const int* devices, int device_count, uint32_t nthread,
                                     distribution_mode_t dist_mode, quantization_t btype, quantization_t qtype,
                                     const int64_t* ids, void* errmsg);

// Add chunk of data (same type as index quantization)
void gpu_cagra_add_chunk(gpu_cagra_c index_c, const void* chunk_data, uint64_t chunk_count, const int64_t* ids, void* errmsg);

// Add chunk of data (from float, with on-the-fly quantization if needed)
void gpu_cagra_add_chunk_float(gpu_cagra_c index_c, const float* chunk_data, uint64_t chunk_count, const int64_t* ids, void* errmsg);

// Add chunk of base-typed (B) data, quantizing natively to a 1-byte storage type
// (int8/uint8) via the B-source quantizer. Requires int8/uint8 storage.
void gpu_cagra_add_chunk_quantize(gpu_cagra_c index_c, const void* base_data, uint64_t chunk_count, const int64_t* ids, void* errmsg);

// Quantize a base-typed (B) query to the 1-byte storage type via the B-source
// quantizer, writing num_queries*dimension bytes into out. Requires int8/uint8 storage.
void gpu_cagra_quantize_query(gpu_cagra_c index_c, const void* base_data, uint64_t num_queries, void* out, void* errmsg);

// Trains the scalar quantizer (if T is 1-byte)
void gpu_cagra_train_quantizer(gpu_cagra_c index_c, const void* train_data, uint64_t n_samples, void* errmsg);

void gpu_cagra_set_batch_window(gpu_cagra_c index_c, int64_t window_us, void* errmsg);

void gpu_cagra_set_dynb_conservative_dispatch(gpu_cagra_c index_c, bool enable, void* errmsg);

void gpu_cagra_set_quantizer(gpu_cagra_c index_c, float min, float max, void* errmsg);
void gpu_cagra_get_quantizer(gpu_cagra_c index_c, float* min, float* max, void* errmsg);

// Destructor


void gpu_cagra_save(gpu_cagra_c index_c, const char* filename, void* errmsg);

// Save all components (index, IDs, quantizer, bitset) to a directory + manifest.json
void gpu_cagra_save_dir(gpu_cagra_c index_c, const char* dir, void* errmsg);

// Delete ID from index (soft delete via bitset)
void gpu_cagra_delete_id(gpu_cagra_c index_c, int64_t id, void* errmsg);

// Load all components from a directory previously written by gpu_cagra_save_dir.
// The index must have been created (e.g. via gpu_cagra_new_empty) and started before calling this.
void gpu_cagra_load_dir(gpu_cagra_c index_c, const char* dir,
                         distribution_mode_t target_mode, void* errmsg);

// Search function
typedef struct {
    gpu_cagra_result_c result_ptr;
} gpu_cagra_search_res_t;

gpu_cagra_search_res_t gpu_cagra_search(gpu_cagra_c index_c, const void* queries_data, uint64_t num_queries, 
                                            uint32_t query_dimension, uint32_t limit, 
                                            cagra_search_params_t search_params, void* errmsg);

// Quantize search: query in the BASE element type B (float or half); the index
// converts it to storage type T (copy / quantize / f32->f16 cast) internally.
gpu_cagra_search_res_t gpu_cagra_search_quantize(gpu_cagra_c index_c, const void* queries_data, uint64_t num_queries,
                                                uint32_t query_dimension, uint32_t limit,
                                                cagra_search_params_t search_params, void* errmsg);

// Asynchronous search functions
uint64_t gpu_cagra_search_async(gpu_cagra_c index_c, const void* queries_data, uint64_t num_queries,
                                   uint32_t query_dimension, uint32_t limit,
                                   cagra_search_params_t search_params, void* errmsg);

uint64_t gpu_cagra_search_quantize_async(gpu_cagra_c index_c, const void* queries_data, uint64_t num_queries,
                                         uint32_t query_dimension, uint32_t limit,
                                         cagra_search_params_t search_params, void* errmsg);

gpu_cagra_search_res_t gpu_cagra_search_wait(gpu_cagra_c index_c, uint64_t job_id, void* errmsg);

// Get results from result object

void gpu_cagra_get_neighbors(gpu_cagra_result_c result_c, uint64_t total_elements, int64_t* neighbors);
void gpu_cagra_get_distances(gpu_cagra_result_c result_c, uint64_t total_elements, float* distances);

// Free result object
void gpu_cagra_free_result(gpu_cagra_result_c result_c);

// Returns the capacity of the index buffer
uint64_t gpu_cagra_cap(gpu_cagra_c index_c);

// Returns the current number of vectors in the index
uint64_t gpu_cagra_len(gpu_cagra_c index_c);

// Returns info about the index as a JSON string
char* gpu_cagra_info(gpu_cagra_c index_c, void* errmsg);

// Returns a heap-allocated NUL-terminated JSON string of the index's
// INCLUDE column metadata in the same shape gpu_cagra_set_filter_columns
// consumes. Returns "" for indexes built without INCLUDE columns. Caller
// frees with free().
char* gpu_cagra_get_filter_col_meta_json(gpu_cagra_c index_c, void* errmsg);

// Extend function
// new_ids may be NULL to auto-assign sequential IDs starting from current index size
void gpu_cagra_extend(gpu_cagra_c index_c, const void* additional_data, uint64_t num_vectors,
                      const int64_t* new_ids, void* errmsg);

// Merge function
gpu_cagra_c gpu_cagra_merge(gpu_cagra_c* indices_c, int num_indices, uint32_t nthread, const int* devices, int device_count, void* errmsg);

// ---------- Pre-filter (INCLUDE columns) ----------

// Register filter column metadata. Must be called before add_filter_chunk(), before build().
// col_meta_json: JSON array, e.g. [{"name":"price","type":2},{"name":"cat","type":1}]
//   type values: 0=int32, 1=int64, 2=float32, 3=float64, 4=uint64 (VARCHAR hash)
void gpu_cagra_set_filter_columns(gpu_cagra_c index_c, const char* col_meta_json,
                                   uint64_t total_count, void* errmsg);

// Append nrows raw values for filter column col_idx. data is raw bytes
// (nrows * elem_size, row-major). null_bitmap is packed uint32 words
// (LSB-first, bit i = 1 means row i IS NULL) of ceil(nrows/32) entries, or
// NULL when the chunk has no nulls. Must precede build().
void gpu_cagra_add_filter_chunk(gpu_cagra_c index_c, uint32_t col_idx,
                                 const void* data, const uint32_t* null_bitmap,
                                 uint64_t nrows, void* errmsg);

// Filtered variants of gpu_cagra_search / gpu_cagra_search_quantize. preds_json is a JSON
// predicate array; passing NULL or "" yields unfiltered behavior.
// membership: primary keys ANDed into the filter mask (cbitmap, CRoaring, sorted64 or paged bitmap,
// see ../membership.h); a NULL filter is none, any other kind is an error.
gpu_cagra_search_res_t gpu_cagra_search_with_filter(gpu_cagra_c index_c, const void* queries_data,
                                                     uint64_t num_queries, uint32_t query_dimension,
                                                     uint32_t limit, cagra_search_params_t search_params,
                                                     const char* preds_json, mo_membership_t membership, void* errmsg);

// Query in the BASE element type B (float or half); converted to storage T internally.
gpu_cagra_search_res_t gpu_cagra_search_quantize_with_filter(gpu_cagra_c index_c, const void* queries_data,
                                                           uint64_t num_queries, uint32_t query_dimension,
                                                           uint32_t limit, cagra_search_params_t search_params,
                                                           const char* preds_json, mo_membership_t membership, void* errmsg);

// Async variant of gpu_cagra_search_quantize_with_filter. Returns a job_id that
// is collected with the existing gpu_cagra_search_wait. Lets multi-index
// callers fan out filtered searches across shards in parallel.
uint64_t gpu_cagra_search_quantize_with_filter_async(gpu_cagra_c index_c, const void* queries_data,
                                                   uint64_t num_queries, uint32_t query_dimension,
                                                   uint32_t limit, cagra_search_params_t search_params,
                                                   const char* preds_json, mo_membership_t membership, void* errmsg);

// gpu_cagra_prepare_bitset builds the filter masks of a search once, from
// preds_json and membership as gpu_cagra_search_quantize_with_filter, for the
// gpu_cagra_search_quantize_with_bitset calls of this index to reuse. Returns
// NULL with errmsg set on failure; free it with gpu_bitset_free. The membership
// is not referenced after it returns.
gpu_bitset_c gpu_cagra_prepare_bitset(gpu_cagra_c index_c, const char* preds_json,
                                       mo_membership_t membership, void* errmsg);

// gpu_cagra_search_quantize_with_filter on a bitset from gpu_cagra_prepare_bitset
// of this index.
gpu_cagra_search_res_t gpu_cagra_search_quantize_with_bitset(gpu_cagra_c index_c, const void* queries_data,
                                                             uint64_t num_queries, uint32_t query_dimension,
                                                             uint32_t limit, cagra_search_params_t search_params,
                                                             gpu_bitset_c bitset, void* errmsg);

// Async variant of gpu_cagra_search_quantize_with_bitset, collected with
// gpu_cagra_search_wait.
uint64_t gpu_cagra_search_quantize_with_bitset_async(gpu_cagra_c index_c, const void* queries_data,
                                                    uint64_t num_queries, uint32_t query_dimension,
                                                    uint32_t limit, cagra_search_params_t search_params,
                                                    gpu_bitset_c bitset, void* errmsg);








// gpu_cagra_rows_fitting answers "how many rows of this index shape fit on these devices",
// entirely in C++. The per-row cost model and the budget live on the cost class
// (index_cost.hpp); the caller supplies the shape and consumes a row count.
//
// No index is needed: a cost object is a value type. ASK ONCE, before anything
// has been allocated -- a later call sees the memory earlier sub-indexes took
// and would shrink each successive capacity instead of sharing one.
int gpu_cagra_rows_fitting(uint64_t dim, uint64_t elem_size, uint64_t intermediate_graph_degree,
                           const int* device_ids, int num_devices, int dist_mode,
                           int64_t* out_rows, uint64_t* out_per_row,
                           int* out_min_device, uint64_t* out_min_free, void* errmsg);

#ifdef __cplusplus
}
#endif

#endif // CAGRA_C_H
