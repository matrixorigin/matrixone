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

package mo_cgo_native

/*
#include <stdlib.h>
#include <string.h>
#include "usearchex.h"

// bitmap_count counts the set bits of value through libmo: a 1-dimension
// usearch index holds the keys 0..63, and an exact filtered search through a
// sorted64 membership of the set bit positions returns exactly those keys.
static size_t bitmap_count(uint64_t value) {
    usearch_error_t err = NULL;
    usearch_init_options_t opts;
    memset(&opts, 0, sizeof(opts));
    opts.metric_kind = usearch_metric_l2sq_k;
    opts.quantization = usearch_scalar_f32_k;
    opts.dimensions = 1;
    usearch_index_t index = usearch_init(&opts, &err);
    if (!index || err) return 0;
    usearch_reserve(index, 64, &err);
    for (uint64_t key = 0; key < 64 && !err; key++) {
        float v = (float)key;
        usearch_add(index, key, &v, usearch_scalar_f32_k, &err);
    }
    uint64_t members[65];
    size_t n = 0;
    for (uint64_t pos = 0; pos < 64; pos++) {
        if (value & ((uint64_t)1 << pos)) members[1 + n++] = pos;
    }
    members[0] = n;
    usearch_key_t keys[64];
    usearch_distance_t dists[64];
    float query = 0;
    size_t found = 0;
    if (!err) {
        found = usearchex_filtered_search_with_membership(index, &query, usearch_scalar_f32_k, 64,
            members, MO_MEMBERSHIP_SORTED64, 1, keys, dists, &err);
    }
    usearch_free(index, &err);
    return err ? 0 : found;
}
*/
import "C"

// BitmapCount references libmo without declaring its native link dependencies.
// The external test wrapper owns that link closure for its transitive caller.
// It counts value's set bits with libmo's usearch filtered search.
func BitmapCount(value uint64) uint64 {
	return uint64(C.bitmap_count(C.uint64_t(value)))
}
