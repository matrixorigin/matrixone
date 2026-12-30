/*
 * Copyright 2026 Matrix Origin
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

/*
 * usearch filtered search against a doc_id membership. Not an XCall function:
 * MatrixOne's HNSW index calls it through pkg/common/xcall, once per search,
 * and usearch calls the membership test in C for every candidate key.
 */

#ifndef _XCALL_USEARCH_H_
#define _XCALL_USEARCH_H_

#include <stdint.h>

#include "usearch.h"
#include "xcall_sdk.h"

/* One search. Every field is 8 bytes, so the Go mirror (xcall.UsearchSearch)
 * has the same layout without padding rules. It holds no Go pointers: the
 * query and the result slots are separate arguments. */
typedef struct XCUsearchSearch {
    usearch_index_t index;  /* in: the usearch index */
    const void *filter;     /* in: membership handle, or NULL to keep every key */
    int64_t query_kind;     /* in: usearch_scalar_kind_t of the query */
    int64_t filter_kind;    /* in: MO_MEMBERSHIP_* (../membership.h) */
    int64_t exact;          /* in: 0 the graph, 1 every key, XC_USEARCH_EXACT_BY_KEYS the
                             * keys of the (exact) membership */
    int64_t metric_kind;    /* in: usearch_metric_kind_t, for XC_USEARCH_EXACT_BY_KEYS */
    uint64_t count;         /* in: slots in keys and distances */
    uint64_t found;         /* out: keys found */
    const char *error;      /* out: usearch's message, NULL on success */
} XCUsearchSearch;

_Static_assert(sizeof(XCUsearchSearch) == 72, "XCUsearchSearch layout");

/* exact: measure the keys of the exact membership the index holds instead of every key;
 * equal distances are ordered by ascending key. */
#define XC_USEARCH_EXACT_BY_KEYS 2

/* XCUsearch_FilteredSearch searches s->index for the s->count nearest keys
 * to query that pass the membership, into keys and distances. size is the
 * caller's sizeof(XCUsearchSearch): when it differs from this SDK's, s is
 * left untouched and XC_ERR_BAD_VEC is returned; otherwise XC_OK, with any
 * usearch failure in s->error. */
XC_EXPORT int32_t XCUsearch_FilteredSearch(XCUsearchSearch *s, uint64_t size, const void *query,
                                        usearch_key_t *keys, usearch_distance_t *distances);

// Floating inner products are -dot, byte inner products remain 1-dot.
// A distinct symbol prevents loading an older SDK with different score units.
XC_EXPORT int32_t XCUsearch_RankWithKernel64(XCUsearchSearch *s, uint64_t size, const void *query,
                                            usearch_key_t *keys, double *distances, uint64_t simd_l2);

/* Returns NULL on success or a borrowed error message. */
XC_EXPORT const char *XCUsearch_Get(usearch_index_t index, usearch_key_t key, void *dst,
                                    uint64_t bytes, usearch_scalar_kind_t kind);

#endif
