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

package docfilter

import (
	"encoding/binary"
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// The filters are pure Go. Those a vector-index search tests from C or C++
// (usearch, cuVS) keep their probe structure in one native buffer: malloc'd
// memory off the Go heap, laid out as cgo/membership.h reads it, so the C side
// can hold the pointer across calls and needs no conversion.

// allocNative returns a zeroed native buffer of n bytes and its deallocator.
func allocNative(n int) ([]byte, malloc.Deallocator, error) {
	buf, dealloc, err := malloc.GetDefault(nil).Allocate(uint64(n), malloc.NoHints)
	if err != nil {
		return nil, nil, err
	}
	if buf == nil {
		return nil, nil, moerr.NewInternalErrorNoCtx("docfilter: out of native memory")
	}
	return buf[:n], dealloc, nil
}

// nativeWords views an 8-byte-aligned native buffer as words.
func nativeWords(buf []byte) []uint64 {
	return types.DecodeSlice[uint64](buf[:len(buf)/8*8])
}

// physicalRows is the number of stored values of v: one for a non-null
// constant, none for a const-null or an empty constant, else its length.
func physicalRows(v *vector.Vector) int {
	if v.IsConst() {
		if v.IsConstNull() || v.Length() == 0 {
			return 0
		}
		return 1
	}
	return v.Length()
}

// integerKeys returns the first n stored values of an integer vector widened to
// uint64 by zero extension (the key space of every integer filter), resolving
// the width once. A uint64/int64 vector is returned without a copy.
func integerKeys(v *vector.Vector, n int) []uint64 {
	if n == 0 {
		return nil
	}
	data := v.GetData()
	switch v.GetType().TypeSize() {
	case 8:
		return types.DecodeSlice[uint64](data[:n*8])
	case 4:
		out := make([]uint64, n)
		for i := range out {
			out[i] = uint64(binary.LittleEndian.Uint32(data[i*4:]))
		}
		return out
	case 2:
		out := make([]uint64, n)
		for i := range out {
			out[i] = uint64(binary.LittleEndian.Uint16(data[i*2:]))
		}
		return out
	default:
		out := make([]uint64, n)
		for i := range out {
			out[i] = uint64(data[i])
		}
		return out
	}
}

// nullWords returns the null bitmap words covering the first n rows of a
// non-constant v, or nil when it has no NULL there.
func nullWords(v *vector.Vector, n int) []uint64 {
	if v.IsConst() || n == 0 || !v.GetNulls().Any() {
		return nil
	}
	return v.GetNulls().GetBitmap().WordsCovering(n)
}

func isNullAt(words []uint64, i int) bool {
	return words != nil && i>>6 < len(words) && words[i>>6]>>(uint(i)&63)&1 != 0
}

// keyTester is an exact integer filter's batch probe: res[i] = 1 where keys[i]
// is a member. Each filter owns its loop, so the per-key test inlines.
type keyTester interface {
	testKeys(keys []uint64, res []uint8)
}

// probeIntegers is TestVector for an exact integer filter: res has one byte
// per logical row, 1 where the row's key is a member; NULL rows are 0, and a
// constant's one result is broadcast.
func probeIntegers(f keyTester, v *vector.Vector, cb func(bool, bool, int)) []uint8 {
	length := v.Length()
	res := make([]uint8, length)
	if length == 0 {
		return res
	}
	n := physicalRows(v)
	f.testKeys(integerKeys(v, n), res)
	if words := nullWords(v, n); words != nil {
		for w, word := range words {
			for word != 0 {
				i := w*64 + bits.TrailingZeros64(word)
				word &= word - 1
				if i < n {
					res[i] = 0
				}
			}
		}
	}
	finalizeVecResults(v, res, cb)
	return res
}

// finalizeVecResults expands a TestVector result to all logical rows and invokes cb per row.
// For a CONSTANT vector only res[0] was filled (one physical element), so it is broadcast
// to every row (const-null stays all-zero, every row NULL). For a regular vector res is already
// per-row (#25621).
func finalizeVecResults(v *vector.Vector, res []uint8, cb func(bool, bool, int)) {
	length := v.Length()
	if length == 0 {
		return
	}
	if v.IsConst() {
		r := uint8(0)
		if !v.IsConstNull() {
			r = res[0]
		}
		for i := 0; i < length; i++ {
			res[i] = r
		}
		if cb != nil {
			isNull := v.IsConstNull()
			for i := 0; i < length; i++ {
				cb(res[i] != 0, isNull, i)
			}
		}
		return
	}
	if cb != nil {
		nulls := v.GetNulls()
		for i := 0; i < length; i++ {
			cb(res[i] != 0, nulls.Contains(uint64(i)), i)
		}
	}
}

// eachIntegerKey calls fn with every non-NULL stored value of an integer
// vector, widened as integerKeys does.
func eachIntegerKey(v *vector.Vector, fn func(uint64)) {
	n := physicalRows(v)
	words := nullWords(v, n)
	for i, k := range integerKeys(v, n) {
		if !isNullAt(words, i) {
			fn(k)
		}
	}
}
