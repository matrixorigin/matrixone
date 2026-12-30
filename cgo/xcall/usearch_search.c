// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "xcall_usearch.h"
#include "../membership.h"
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#define XXH_INLINE_ALL
#include "xxhash.h"

// mo_bloom_contains64 tests a usearch key against a MO_MEMBERSHIP_BLOOM buffer
// built by pkg/common/bloomfilter: "XXBF", k (u32), nbits (a power of two), seed,
// then the bit words. An 8-byte key hashes as is (XXH3-128 with the seed); probe i
// is bit fmix64(low + i*high) & (nbits-1), as bloomProbe in pkg/common/bloomfilter.
static int mo_bloom_contains64(const void *filter, uint64_t key) {
    const uint8_t *b = (const uint8_t *)filter;
    uint32_t k;
    uint64_t nbits, seed;
    memcpy(&k, b + 4, 4);
    memcpy(&nbits, b + 8, 8);
    memcpy(&seed, b + 16, 8);
    if (nbits == 0) return 0;
    const uint64_t *words = (const uint64_t *)(b + 24);
    uint8_t kb[8];
    memcpy(kb, &key, sizeof(kb));
    XXH128_hash_t h = XXH3_128bits_withSeed(kb, sizeof(kb), seed);
    for (uint32_t i = 0; i < k; i++) {
        uint64_t pos = h.low64 + (uint64_t)i * h.high64;
        pos ^= pos >> 33;
        pos *= 0xff51afd7ed558ccdULL;
        pos ^= pos >> 33;
        pos *= 0xc4ceb9fe1a85ec53ULL;
        pos ^= pos >> 33;
        pos &= nbits - 1;
        if (((words[pos >> 6] >> (pos & 63)) & 1) == 0) return 0;
    }
    return 1;
}

// Per-candidate membership predicate. `data` is a mo_membership_t carrying
// the docfilter C handle + its kind; each usearch key (a uint64) is tested
// against the structure matching that kind. A NULL handle keeps every key.
static int filtered_search_membership_cb(usearch_key_t key, void *data) {
    const mo_membership_t *m = (const mo_membership_t *)data;
    if (!m || !m->filter) {
        return 1; // no filter -> keep all
    }
    switch (m->kind) {
        case MO_MEMBERSHIP_BLOOM:
            return mo_bloom_contains64(m->filter, (uint64_t)key);
        case MO_MEMBERSHIP_CBITMAP:
        case MO_MEMBERSHIP_SORTED64:
        case MO_MEMBERSHIP_PBITMAP:
            return mo_membership_exact_contains(m, (uint64_t)key) ? 1 : 0;
        default:
            // Unknown kind: fail CLOSED (exclude). Keeping the candidate here
            // would silently disable filtering for the whole search. The Go
            // caller also validates the kind before entering this path, so this
            // is defense in depth.
            return 0;
    }
}

// exact_search_by_keys measures the keys of an exact membership the index holds, instead of
// every indexed key: the count nearest, ordered by (distance, key).
static size_t exact_search_by_keys(
    usearch_index_t index,
    void const* query_vector, usearch_scalar_kind_t scalar_kind,
    usearch_metric_kind_t metric_kind, size_t count,
    void *filter, int filter_kind,
    usearch_key_t* keys, usearch_distance_t* distances, double *wide, uint64_t l2_mode, usearch_error_t* error);

static int32_t filtered_search(XCUsearchSearch *s, uint64_t size, const void *query,
                               usearch_key_t *keys, usearch_distance_t *distances, double *wide, uint64_t l2_mode) {
    if (size != sizeof(XCUsearchSearch)) {
        return XC_ERR_BAD_VEC;
    }
    mo_membership_t m = {.filter = s->filter, .kind = (int)s->filter_kind};
    usearch_scalar_kind_t kind = (usearch_scalar_kind_t)s->query_kind;
    usearch_error_t error = NULL;
    if (s->exact == XC_USEARCH_EXACT_BY_KEYS) {
        s->found = exact_search_by_keys(s->index, query, kind, (usearch_metric_kind_t)s->metric_kind,
                (size_t)s->count, (void *)s->filter, m.kind, keys, distances, wide, l2_mode, &error);
    } else if (wide) {
        s->found = usearch_search_f64_with_mode(s->index, query, kind, (size_t)s->count,
                filtered_search_membership_cb, &m, s->exact != 0, keys, wide, l2_mode, &error);
    } else {
        s->found = usearch_filtered_search(s->index, query, kind, (size_t)s->count,
                filtered_search_membership_cb, &m, s->exact != 0, keys, distances, &error);
    }
    s->error = error;
    return XC_OK;
}

XC_EXPORT int32_t XCUsearch_FilteredSearch(XCUsearchSearch *s, uint64_t size, const void *query,
                                         usearch_key_t *keys, usearch_distance_t *distances) {
    return filtered_search(s, size, query, keys, distances, NULL, 0);
}

XC_EXPORT int32_t XCUsearch_RankWithModes64(XCUsearchSearch *s, uint64_t size, const void *query,
                                           usearch_key_t *keys, double *distances, uint64_t l2_mode) {
    return filtered_search(s, size, query, keys, NULL, distances, l2_mode);
}

// Bytes of one vector of `dims` scalars of `kind`; 0 for an unsupported kind.
static size_t exact_keys_vector_bytes(usearch_scalar_kind_t kind, size_t dims) {
    switch (kind) {
        case usearch_scalar_f64_k:
            return dims * 8;
        case usearch_scalar_f32_k:
            return dims * 4;
        case usearch_scalar_bf16_k:
        case usearch_scalar_f16_k:
            return dims * 2;
        case usearch_scalar_i8_k:
        case usearch_scalar_u8_k:
            return dims;
        case usearch_scalar_b1_k:
            return (dims + 7) / 8;
        default:
            return 0;
    }
}

// The bit pattern test is used because -ffast-math folds d != d to false.
static inline int exact_keys_is_nan(double d) {
    uint64_t bits;
    memcpy(&bits, &d, sizeof(bits));
    return (bits & 0x7ff0000000000000ull) == 0x7ff0000000000000ull && (bits & 0x000fffffffffffffull) != 0;
}

// Total order on (distance, key): NaN distances after all others, then by key.
static inline int exact_keys_less(double da, usearch_key_t ka,
                                  double db, usearch_key_t kb) {
    int na = exact_keys_is_nan(da);
    int nb = exact_keys_is_nan(db);
    if (na || nb) {
        if (na != nb) {
            return nb;
        }
        return ka < kb;
    }
    if (da != db) {
        return da < db;
    }
    return ka < kb;
}

typedef struct exact_keys_state_t {
    usearch_index_t index;
    void const *query;
    void *vector;
    usearch_scalar_kind_t kind;
    usearch_metric_kind_t metric;
    size_t dims;
    size_t limit;
    size_t size;
    usearch_key_t *keys;
    usearch_distance_t *distances;
    double *wide;
    uint64_t l2_mode;
    usearch_error_t *error;
} exact_keys_state_t;

// The caller's output buffer is the bounded heap. Preserve wide scores
// during insertion and comparisons, without a second allocation.
static inline double exact_keys_distance(const exact_keys_state_t *s, size_t i) {
    return s->wide ? s->wide[i] : s->distances[i];
}

static inline void exact_keys_set(exact_keys_state_t *s, size_t i, double d) {
    if (s->wide) {
        s->wide[i] = d;
    } else {
        s->distances[i] = (usearch_distance_t)d;
    }
}

static void exact_keys_swap(exact_keys_state_t *s, size_t a, size_t b) {
    usearch_key_t k = s->keys[a];
    double d = exact_keys_distance(s, a);
    s->keys[a] = s->keys[b];
    exact_keys_set(s, a, exact_keys_distance(s, b));
    s->keys[b] = k;
    exact_keys_set(s, b, d);
}

// Restores the max-heap order of the first n entries below position i.
static void exact_keys_sift_down(exact_keys_state_t *s, size_t i, size_t n) {
    for (;;) {
        size_t largest = i;
        size_t l = 2 * i + 1;
        size_t r = l + 1;
        if (l < n && exact_keys_less(exact_keys_distance(s, largest), s->keys[largest],
                                     exact_keys_distance(s, l), s->keys[l])) {
            largest = l;
        }
        if (r < n && exact_keys_less(exact_keys_distance(s, largest), s->keys[largest],
                                     exact_keys_distance(s, r), s->keys[r])) {
            largest = r;
        }
        if (largest == i) {
            return;
        }
        exact_keys_swap(s, i, largest);
        i = largest;
    }
}

static void exact_keys_push(exact_keys_state_t *s, usearch_key_t key, double d) {
    if (s->size < s->limit) {
        size_t i = s->size++;
        s->keys[i] = key;
        exact_keys_set(s, i, d);
        while (i > 0) {
            size_t parent = (i - 1) / 2;
            if (!exact_keys_less(exact_keys_distance(s, parent), s->keys[parent], d, key)) {
                break;
            }
            exact_keys_swap(s, i, parent);
            i = parent;
        }
        return;
    }
    if (!exact_keys_less(d, key, exact_keys_distance(s, 0), s->keys[0])) {
        return;
    }
    s->keys[0] = key;
    exact_keys_set(s, 0, d);
    exact_keys_sift_down(s, 0, s->size);
}

// Measures one membership key the index holds. The removed-slot key of usearch
// (UINT64_MAX) is never returned, as in the exact filtered search.
static bool exact_keys_visit(uint64_t key, void *data) {
    exact_keys_state_t *s = (exact_keys_state_t *)data;
    if (key == UINT64_MAX) {
        return true;
    }
    size_t found = usearch_get(s->index, (usearch_key_t)key, 1, s->vector, s->kind, s->error);
    if (*s->error) {
        return false;
    }
    if (found == 0) {
        return true;
    }
    double d = s->wide
        ? usearch_score_f64_with_mode(s->query, s->vector, s->kind, s->dims, s->metric, s->l2_mode, s->error)
        : usearch_distance(s->query, s->vector, s->kind, s->dims, s->metric, s->error);
    if (*s->error) {
        return false;
    }
    exact_keys_push(s, (usearch_key_t)key, d);
    return true;
}

static size_t exact_search_by_keys(
    usearch_index_t index,
    void const* query_vector, usearch_scalar_kind_t scalar_kind,
    usearch_metric_kind_t metric_kind, size_t count,
    void *filter, int filter_kind,
    usearch_key_t* keys, usearch_distance_t* distances, double *wide, uint64_t l2_mode, usearch_error_t* error) {

    if (!filter || !mo_membership_is_exact_kind(filter_kind)) {
        *error = "exact search by keys needs an exact membership";
        return 0;
    }
    if (count == 0) {
        return 0;
    }
    size_t dims = usearch_dimensions(index, error);
    if (*error) {
        return 0;
    }
    size_t bytes = exact_keys_vector_bytes(scalar_kind, dims);
    if (bytes == 0) {
        *error = "exact search by keys: unsupported scalar kind";
        return 0;
    }
    void *vector = malloc(bytes);
    if (!vector) {
        *error = "exact search by keys: out of memory";
        return 0;
    }

    exact_keys_state_t s;
    s.index = index;
    s.query = query_vector;
    s.vector = vector;
    s.kind = scalar_kind;
    s.metric = metric_kind;
    s.dims = dims;
    s.limit = count;
    s.size = 0;
    s.keys = keys;
    s.distances = distances;
    s.wide = wide;
    s.l2_mode = l2_mode;
    s.error = error;

    mo_membership_t m;
    m.filter = filter;
    m.kind = filter_kind;
    if (!mo_membership_foreach_key(&m, exact_keys_visit, &s) && !*error) {
        *error = "exact search by keys: out of memory";
    }
    free(vector);
    if (*error) {
        return 0;
    }

    for (size_t n = s.size; n > 1; n--) {
        exact_keys_swap(&s, 0, n - 1);
        exact_keys_sift_down(&s, 0, n - 1);
    }
    return s.size;
}

XC_EXPORT const char *XCUsearch_Get(usearch_index_t index, usearch_key_t key, void *dst,
                                    uint64_t bytes, usearch_scalar_kind_t kind) {
    usearch_error_t error = NULL;
    size_t dims = usearch_dimensions(index, &error);
    if (error) return error;
    if (!bytes || bytes != exact_keys_vector_bytes(kind, dims)) return "usearch dimension not match";
    size_t found = usearch_get(index, key, 1, dst, kind, &error);
    if (error) return error;
    return found == 1 ? NULL : "usearch candidate vector not found";
}
