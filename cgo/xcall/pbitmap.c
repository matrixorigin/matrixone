// Copyright 2026 Matrix Origin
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

#include "xcall_sdk.h"
#include "pbitmap.h"

// Keep Go pointers out of the descriptor. The data, nulls and result are
// separate arguments, borrowed only for this call.
typedef struct {
    uint64_t bytes, width, rows, null_bytes;
} Fixed;

static int add_fixed(void *pb, const Fixed *v, const void *data, const void *nulls,
                     uint64_t start, uint64_t budget) {
    return pbitmap_add_fixed_from(pb, data, v->bytes, v->width, v->rows, nulls,
                                  v->null_bytes, start, budget);
}

static int test_fixed(const void *pb, const Fixed *v, const void *data, const void *nulls,
                      void *result) {
    return pbitmap_test_fixed(pb, data, v->bytes, v->width, v->rows, nulls,
                              v->null_bytes, result);
}

// The SDK already links libpbitmap for usearch. Expose its entry points in
// one versioned table, independent of the SQL XCall_* namespace. Change the
// version for any incompatible signature or field order change.
typedef struct {
    int (*create)(void **, uint32_t, uint32_t);
    void (*free)(void *);
    int (*add)(void *, const Fixed *, const void *, const void *, uint64_t, uint64_t);
    size_t (*next)(const void *);
    uint64_t (*need)(const void *);
    int (*finish)(void *, uint64_t);
    int (*merge)(void *, void *const *, size_t, uint64_t);
    int (*finalize)(void *, uint64_t);
    uint64_t (*bytes)(const void *);
    uint64_t (*count)(const void *);
    bool (*range)(const void *, uint64_t *, uint64_t *);
    int (*or_words)(const void *, uint64_t, uint64_t, uint64_t *);
    bool (*contains)(const void *, uint64_t);
    int (*test)(const void *, const Fixed *, const void *, const void *, void *);
    size_t (*size)(const void *);
    bool (*serialize)(const void *, uint8_t *, size_t);
    int (*load)(const void *, size_t, void **);
} PBitmapAPI;

// A size check alone cannot detect reordered fields. Pin both layouts for V1.
#define CHECK_SLOT(type, field, index) \
    _Static_assert(offsetof(type, field) == (index) * 8, #type "." #field " offset")
CHECK_SLOT(Fixed, bytes, 0);
CHECK_SLOT(Fixed, width, 1);
CHECK_SLOT(Fixed, rows, 2);
CHECK_SLOT(Fixed, null_bytes, 3);
CHECK_SLOT(PBitmapAPI, create, 0);
CHECK_SLOT(PBitmapAPI, free, 1);
CHECK_SLOT(PBitmapAPI, add, 2);
CHECK_SLOT(PBitmapAPI, next, 3);
CHECK_SLOT(PBitmapAPI, need, 4);
CHECK_SLOT(PBitmapAPI, finish, 5);
CHECK_SLOT(PBitmapAPI, merge, 6);
CHECK_SLOT(PBitmapAPI, finalize, 7);
CHECK_SLOT(PBitmapAPI, bytes, 8);
CHECK_SLOT(PBitmapAPI, count, 9);
CHECK_SLOT(PBitmapAPI, range, 10);
CHECK_SLOT(PBitmapAPI, or_words, 11);
CHECK_SLOT(PBitmapAPI, contains, 12);
CHECK_SLOT(PBitmapAPI, test, 13);
CHECK_SLOT(PBitmapAPI, size, 14);
CHECK_SLOT(PBitmapAPI, serialize, 15);
CHECK_SLOT(PBitmapAPI, load, 16);
#undef CHECK_SLOT

XC_EXPORT const PBitmapAPI *XCPBitmap_V1(uint64_t table_size, uint64_t fixed_size) {
    static const PBitmapAPI api = {
        .create = pbitmap_create,
        .free = pbitmap_free,
        .add = add_fixed,
        .next = pbitmap_next,
        .need = pbitmap_need,
        .finish = pbitmap_finish,
        .merge = pbitmap_merge_all,
        .finalize = pbitmap_finalize,
        .bytes = pbitmap_bytes,
        .count = pbitmap_count,
        .range = pbitmap_range,
        .or_words = pbitmap_or_words,
        .contains = pbitmap_contains,
        .test = test_fixed,
        .size = pbitmap_serialized_size,
        .serialize = pbitmap_serialize_into,
        .load = pbitmap_load,
    };
    if (table_size != sizeof(api) || fixed_size != sizeof(Fixed) ||
        PBITMAP_OK != 0 || PBITMAP_BUDGET != 5) {
        return NULL;
    }
    return &api;
}
