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

package hashmap

import (
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// FindInt32Subset probes flat, ordinary INT32 equality keys. A zero mask entry
// or a NULL key produces no match. Scratch is borrowed from an already-warmed
// H8 iterator; other key formats, an uninitialized iterator, and requests that
// would grow scratch are declined without allocating.
func FindInt32Subset(iter Iterator, vec *vector.Vector, start, n int, mask []uint64) ([]uint64, []int64, bool) {
	i, ok := iter.(*intHashMapIterator)
	if !ok || i == nil || i.mp == nil || i.mp.hasNull || n <= 0 || n > UnitLimit ||
		cap(i.keys) < n || cap(i.keyOffs) < n || vec == nil || vec.GetType().Oid != types.T_int32 ||
		vec.IsConst() || vec.IsDictionary() || vec.HasGrouping() || start < 0 ||
		start > vec.Length()-n || (mask != nil && len(mask) < n) {
		return nil, nil, false
	}
	i.ensureCapacity(n) // reslice existing scratch only
	vals := vector.MustFixedColNoTypeCheck[int32](vec)
	nulls := vec.GetNulls()
	hasNull := nulls.Any()
	k := 0
	for j := 0; j < n; j++ {
		if mask != nil && mask[j] == 0 || hasNull && nulls.Contains(uint64(start+j)) {
			continue
		}
		i.keys[k] = 0
		*(*uint32)(unsafe.Pointer(&i.keys[k])) = uint32(vals[start+j]) // identical to fillKeys[uint32]
		i.keyOffs[k] = uint32(j)
		k++
	}
	clear(i.values)
	if k != 0 {
		clear(i.hashes[:k])
		i.mp.hashMap.FindBatch(k, i.hashes[:k], unsafe.Pointer(&i.keys[0]), i.values[:k])
		for j := k - 1; j >= 0; j-- {
			dst := int(i.keyOffs[j])
			if j != dst {
				i.values[dst] = i.values[j]
				i.values[j] = 0
			}
		}
	}
	// Masked rows and NULL keys both emit zero matches; this helper is only for
	// strict inner existence tests, not MARK/anti/grouping semantics.
	copy(i.zValues, OneInt64s[:n])
	return i.values, i.zValues, true
}
