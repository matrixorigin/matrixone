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

package bloomfilter

/*
#include "../../../cgo/blockbloom.h"
*/
import "C"

import (
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// blockedFilterBitsPerKey is the size a blocked filter keeps per key. Block
// counts are powers of two, so a filter holds 10 to 20 bits per key: about 1%
// of absent keys pass at 10 bits per key, and 0.2% at 15.
const blockedFilterBitsPerKey = 10

// maxBlockedFilterKeys bounds the sizing arithmetic well below overflow.
const maxBlockedFilterKeys = 1 << 40

// BlockedFilter is a split-block bloom filter over integer keys
// (cgo/blockbloom.h): a probe reads one cache line, and the filter can shrink
// to the keys it actually holds once they are all added. It exists in one
// process only, with no serialized form. Build and probe vectors must have
// the same type.
//
// Adding is not safe for concurrent use. Testing is, once adding has stopped.
type BlockedFilter struct {
	ptr *C.blockbloom_t
}

func blockedFilterBlocks(keys int64) uint64 {
	const blockBits = C.BLOCKBLOOM_BLOCK_BYTES * 8
	keys = max(keys, 1)
	return nextPow2((uint64(keys)*blockedFilterBitsPerKey + blockBits - 1) / blockBits)
}

// BlockedFilterBytes returns the memory NewBlockedFilter allocates for keys
// expected keys. ok is false when keys is too large to size.
func BlockedFilterBytes(keys int64) (bytes uint64, ok bool) {
	if keys > maxBlockedFilterKeys {
		return 0, false
	}
	bytes = C.BLOCKBLOOM_HEADER_BYTES + blockedFilterBlocks(keys)*C.BLOCKBLOOM_BLOCK_BYTES
	return (bytes + 63) &^ 63, true
}

// NewBlockedFilter allocates an empty filter sized for keys expected keys. It
// returns false when keys is too large or the allocation fails.
func NewBlockedFilter(keys int64) (*BlockedFilter, bool) {
	if keys > maxBlockedFilterKeys {
		return nil, false
	}
	ptr := C.blockbloom_init(C.uint64_t(blockedFilterBlocks(keys)))
	if ptr == nil {
		return nil, false
	}
	return &BlockedFilter{ptr: ptr}, true
}

// Free releases the filter, which must no longer be in use.
func (f *BlockedFilter) Free() {
	if f != nil && f.ptr != nil {
		C.blockbloom_free(f.ptr)
		f.ptr = nil
	}
}

// Bytes returns the size of the blocks in use, which Shrink reduces.
func (f *BlockedFilter) Bytes() uint64 {
	return uint64(f.ptr.nblocks) * C.BLOCKBLOOM_BLOCK_BYTES
}

// Shrink folds the filter to the size NewBlockedFilter(keys) would have
// allocated, if that is smaller. The result equals the filter that adding the
// same keys at that size would have built. The allocation is kept.
func (f *BlockedFilter) Shrink(keys int64) {
	if blocks := blockedFilterBlocks(keys); blocks < uint64(f.ptr.nblocks) {
		C.blockbloom_fold(f.ptr, C.uint64_t(blocks))
	}
}

// AddVector adds the non-NULL values of an integer vector. It returns false,
// adding nothing, for any other vector.
func (f *BlockedFilter) AddVector(v *vector.Vector) bool {
	keys, nulls, n, ok := blockedFilterInput(v)
	if !ok {
		return false
	}
	if n > 0 {
		C.blockbloom_add_fixed(f.ptr, (*C.uint8_t)(&keys[0]), C.size_t(v.GetType().TypeSize()), C.size_t(n), nullWords(nulls), C.size_t(len(nulls)))
	}
	return true
}

// TestFixedVectorInto writes, for each row of an integer vector, 1 to result
// if the value may have been added and 0 if it was not or is NULL. It
// returns false, writing nothing, for any other vector or a short result.
func (f *BlockedFilter) TestFixedVectorInto(v *vector.Vector, result []uint8) bool {
	keys, nulls, n, ok := blockedFilterInput(v)
	if !ok || len(result) < v.Length() {
		return false
	}
	result = result[:v.Length()]
	switch {
	case v.IsConstNull():
		clear(result)
	case n > 0:
		C.blockbloom_test_fixed(f.ptr, (*C.uint8_t)(&keys[0]), C.size_t(v.GetType().TypeSize()), C.size_t(n), nullWords(nulls), C.size_t(len(nulls)), (*C.uint8_t)(&result[0]))
		if v.IsConst() {
			for i := range result {
				result[i] = result[0]
			}
		}
	}
	return true
}

// blockedFilterInput returns the physical keys of v (one for a constant), the
// words of its null bitmap that cover them, and their count.
func blockedFilterInput(v *vector.Vector) (keys []byte, nulls []uint64, n int, ok bool) {
	if v == nil || !v.GetType().Oid.IsInteger() {
		return nil, nil, 0, false
	}
	n, isConst := vecPhysCount(v)
	if n == 0 {
		return nil, nil, 0, true
	}
	data := v.GetData()
	if len(data) < n*v.GetType().TypeSize() {
		return nil, nil, 0, false
	}
	if !isConst {
		nulls = v.GetNulls().GetBitmap().WordsCovering(n)
	}
	return data, nulls, n, true
}

func nullWords(words []uint64) *C.uint64_t {
	if len(words) == 0 {
		return nil
	}
	return (*C.uint64_t)(&words[0])
}
