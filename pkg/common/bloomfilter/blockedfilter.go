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

import (
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// blockedFilterBitsPerKey is the size a blocked filter keeps per key. Block
// counts are powers of two, so a filter holds 10 to 20 bits per key: about 1%
// of absent keys pass at 10 bits per key, and 0.2% at 15.
const blockedFilterBitsPerKey = 10

// maxBlockedFilterKeys bounds the sizing arithmetic well below overflow.
const maxBlockedFilterKeys = 1 << 40

// blockedFilterBlockBytes is the size of one block: eight 32-bit words.
const blockedFilterBlockBytes = 32

// blockReuseBytes is the filter size above which the SIMD kernels reuse the
// previous row's answer for an equal key. A sorted or clustered key column
// repeats keys, and above this size most tests miss the cache, so skipping
// one saves far more than the unpredictable equal-key branch costs; below it
// the branch costs more than the test it skips. Measured on an Intel Core
// Ultra 9 275HX: reuse loses up to a 2 MiB filter and wins from 8 MiB. The
// scalar kernels test more slowly and always reuse.
const blockReuseBytes = 4 << 20

// BlockedFilter is a split-block bloom filter over integer keys (see
// blockedfilter_kernel.go): a test reads one cache line, and the filter can
// shrink to the keys it actually holds once they are all added. It exists in
// one process only, with no serialized form. Build and probe vectors must
// have the same type.
//
// Adding is not safe for concurrent use. Testing is, once adding has stopped.
type BlockedFilter struct {
	// words holds the allocated blocks; the first mask+1 are in use. The
	// allocation is a power of two bytes, which Go aligns to its size up to
	// a page and to a page beyond, so no block straddles a cache line.
	words []uint32
	mask  uint64
}

func blockedFilterBlocks(keys int64) uint64 {
	const blockBits = blockedFilterBlockBytes * 8
	keys = max(keys, 1)
	return nextPow2((uint64(keys)*blockedFilterBitsPerKey + blockBits - 1) / blockBits)
}

// BlockedFilterBytes returns the memory NewBlockedFilter allocates for keys
// expected keys. ok is false when keys is too large to size.
func BlockedFilterBytes(keys int64) (bytes uint64, ok bool) {
	if keys > maxBlockedFilterKeys {
		return 0, false
	}
	return blockedFilterBlocks(keys) * blockedFilterBlockBytes, true
}

// NewBlockedFilter allocates an empty filter sized for keys expected keys. It
// returns false when keys is too large.
func NewBlockedFilter(keys int64) (*BlockedFilter, bool) {
	if keys > maxBlockedFilterKeys {
		return nil, false
	}
	blocks := blockedFilterBlocks(keys)
	return &BlockedFilter{words: make([]uint32, blocks*8), mask: blocks - 1}, true
}

// Free releases the filter, which must no longer be in use.
func (f *BlockedFilter) Free() {
	if f != nil {
		f.words, f.mask = nil, 0
	}
}

// Bytes returns the size of the blocks in use, which Shrink reduces.
func (f *BlockedFilter) Bytes() uint64 {
	if f.words == nil {
		return 0
	}
	return (f.mask + 1) * blockedFilterBlockBytes
}

// Shrink folds the filter to the size NewBlockedFilter(keys) would have
// allocated, if that is smaller. The result equals the filter that adding the
// same keys at that size would have built. The allocation is kept.
func (f *BlockedFilter) Shrink(keys int64) {
	if blocks := blockedFilterBlocks(keys); blocks < f.mask+1 {
		foldBlocks(f.words[:(f.mask+1)*8], blocks)
		f.mask = blocks - 1
	}
}

// AddVector adds the non-NULL values of an integer vector. It returns false,
// adding nothing, for any other vector.
func (f *BlockedFilter) AddVector(v *vector.Vector) bool {
	if v == nil || !v.GetType().Oid.IsInteger() {
		return false
	}
	n, isConst := vecPhysCount(v)
	if n == 0 {
		return true
	}
	var nulls []uint64
	if !isConst {
		nulls = v.GetNulls().GetBitmap().WordsCovering(n)
	}
	// The key width picks the kernel once per vector.
	switch v.GetType().TypeSize() {
	case 1:
		addKeys(f, vector.MustFixedColNoTypeCheck[int8](v)[:n], nulls)
	case 2:
		addKeys(f, vector.MustFixedColNoTypeCheck[int16](v)[:n], nulls)
	case 4:
		addKeys(f, vector.MustFixedColNoTypeCheck[int32](v)[:n], nulls)
	case 8:
		addKeys(f, vector.MustFixedColNoTypeCheck[int64](v)[:n], nulls)
	default:
		return false
	}
	return true
}

func addKeys[T blockKey](f *BlockedFilter, keys []T, nulls []uint64) {
	if len(nulls) == 0 {
		nulls = nil
	}
	if blockSIMD {
		addKeysSIMD(f.words, f.mask, keys, nulls)
	} else {
		addKeysScalar(f.words, f.mask, keys, nulls)
	}
}

// TestFixedVectorInto writes, for each row of an integer vector, 1 to result
// if the value may have been added and 0 if it was not or is NULL. It
// returns false, writing nothing, for any other vector or a short result.
func (f *BlockedFilter) TestFixedVectorInto(v *vector.Vector, result []uint8) bool {
	if v == nil || !v.GetType().Oid.IsInteger() || len(result) < v.Length() {
		return false
	}
	switch v.GetType().TypeSize() {
	case 1, 2, 4, 8:
	default:
		return false
	}
	result = result[:v.Length()]
	n, isConst := vecPhysCount(v)
	if v.IsConstNull() {
		clear(result)
		return true
	}
	if n == 0 {
		return true
	}
	switch v.GetType().TypeSize() {
	case 1:
		testKeys(f, vector.MustFixedColNoTypeCheck[int8](v)[:n], result)
	case 2:
		testKeys(f, vector.MustFixedColNoTypeCheck[int16](v)[:n], result)
	case 4:
		testKeys(f, vector.MustFixedColNoTypeCheck[int32](v)[:n], result)
	case 8:
		testKeys(f, vector.MustFixedColNoTypeCheck[int64](v)[:n], result)
	}
	if isConst {
		for i := range result {
			result[i] = result[0]
		}
		return true
	}
	clearNullRows(result[:n], v.GetNulls().GetBitmap().WordsCovering(n))
	return true
}

func testKeys[T blockKey](f *BlockedFilter, keys []T, result []uint8) {
	reuse := !blockSIMD || f.Bytes() > blockReuseBytes
	if blockSIMD {
		testKeysSIMD(f.words, f.mask, keys, result, reuse)
	} else {
		testKeysScalar(f.words, f.mask, keys, result, reuse)
	}
}

// clearNullRows writes 0 for every row set in nulls.
func clearNullRows(result []uint8, nulls []uint64) {
	for w, word := range nulls {
		for ; word != 0; word &= word - 1 {
			if i := w*64 + bits.TrailingZeros64(word); i < len(result) {
				result[i] = 0
			}
		}
	}
}
