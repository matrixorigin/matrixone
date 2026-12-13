// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Membership of uint64 keys (primary keys) shared by the vector index searches:
// usearch (cgo/xcall/usearch_search.c) tests each candidate key, cuVS (cgo/cuvs/filter.hpp)
// ANDs the test into its per-row filter mask.
//
// Go (pkg/common/docfilter) builds every membership; C only reads it. A handle
// points at one flat, read-only, 8-byte-aligned buffer of little-endian words,
// laid out per kind:
//
//   MO_MEMBERSHIP_CBITMAP   [base][nbits][words...]   bit i of the words is the
//                                                     value base + i, i < nbits
//   MO_MEMBERSHIP_SORTED64  [count][v0 < v1 < ...]    count sorted distinct values
//   MO_MEMBERSHIP_BLOOM     "XXBF"[k u32][nbits][seed][words...]  (approximate;
//                           read by cgo/xcall/usearch_search.c, never by cuVS)
//
// The cuVS C++ tests build these buffers by hand, so a change to the Go-side
// layout does not fail them. The tests that hand Go-built buffers to the C
// readers are the cross-language guard: TestFilteredSearchMembership* in
// pkg/vectorindex/usearchex (all three kinds) and the *PreparedBitset tests in
// pkg/cuvs (gpu build tag; cbitmap and sorted64). Change the layout only with
// them, and with the readers below.
#ifndef MO_MEMBERSHIP_H
#define MO_MEMBERSHIP_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// Membership kinds. They MUST match the Tag* constants of pkg/common/docfilter:
// the kind is the tag of the docfilter.MembershipFilter whose C handle is passed.
#define MO_MEMBERSHIP_BLOOM    0  // bloom filter (approximate)
#define MO_MEMBERSHIP_CBITMAP  3  // dense bitmap over [base, base+nbits) (exact)
#define MO_MEMBERSHIP_SORTED64 4  // sorted distinct values (exact)

// A membership: the C handle of a docfilter.MembershipFilter and its kind. A NULL
// filter is no membership.
typedef struct mo_membership_t {
    const void *filter;
    int kind;
} mo_membership_t;

static inline bool mo_cbitmap_contain(const void *f, uint64_t val) {
    const uint64_t *w = (const uint64_t *)f;
    if (!w) return false;
    // val - base wraps for a value below base, so one compare checks the span.
    const uint64_t off = val - w[0];
    if (off >= w[1]) return false;
    return ((w[2 + (off >> 6)] >> (off & 63)) & 1) != 0;
}

static inline bool mo_sorted64_contains(const void *f, uint64_t key) {
    const uint64_t *w = (const uint64_t *)f;
    if (!w) return false;
    const uint64_t *v = w + 1;
    size_t lo = 0, hi = (size_t)w[0];
    while (lo < hi) {
        size_t mid = lo + ((hi - lo) >> 1);
        if (v[mid] < key) lo = mid + 1;
        else hi = mid;
    }
    return lo < (size_t)w[0] && v[lo] == key;
}

// mo_membership_is_exact_kind reports whether kind is one mo_membership_exact_contains
// tests: cbitmap or sorted64.
static inline bool mo_membership_is_exact_kind(int kind) {
    return kind == MO_MEMBERSHIP_CBITMAP || kind == MO_MEMBERSHIP_SORTED64;
}

// mo_membership_exact_contains tests key against a cbitmap or sorted64 membership.
static inline bool mo_membership_exact_contains(const mo_membership_t *m, uint64_t key) {
    if (m->kind == MO_MEMBERSHIP_CBITMAP) return mo_cbitmap_contain(m->filter, key);
    return mo_sorted64_contains(m->filter, key);
}

#ifdef __cplusplus
}
#endif

#endif  // MO_MEMBERSHIP_H
