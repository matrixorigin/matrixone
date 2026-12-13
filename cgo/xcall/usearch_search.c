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
#include <string.h>

#define XXH_INLINE_ALL
#include "xxhash.h"

// mo_bloom_contains64 tests a usearch key against a MO_MEMBERSHIP_BLOOM buffer
// built by pkg/common/bloomfilter: "XXBF", k (u32), nbits (a power of two), seed,
// then the bit words. An 8-byte key hashes as is (XXH3-128 with the seed); bit i
// of the k probes is (low + i*high) & (nbits-1).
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
        uint64_t pos = (h.low64 + (uint64_t)i * h.high64) & (nbits - 1);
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
            return mo_membership_exact_contains(m, (uint64_t)key) ? 1 : 0;
        default:
            // Unknown kind: fail CLOSED (exclude). Keeping the candidate here
            // would silently disable filtering for the whole search. The Go
            // caller also validates the kind before entering this path, so this
            // is defense in depth.
            return 0;
    }
}

XC_EXPORT int32_t XCUsearch_FilteredSearch(XCUsearchSearch *s, uint64_t size, const void *query,
                                           usearch_key_t *keys, usearch_distance_t *distances) {
    if (size != sizeof(XCUsearchSearch)) {
        return XC_ERR_BAD_VEC;
    }
    mo_membership_t m;
    m.filter = s->filter;
    m.kind = (int)s->filter_kind;

    usearch_error_t error = NULL;
    s->found = usearch_filtered_search(s->index,
            query,
            (usearch_scalar_kind_t)s->query_kind,
            (size_t)s->count,
            filtered_search_membership_cb,
            &m,
            s->exact != 0,
            keys,
            distances,
            &error);
    s->error = error;
    return XC_OK;
}
