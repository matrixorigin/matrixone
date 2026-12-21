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
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// RowHasher gives rows the hash states under which a StrHashMap that keeps
// NULL keys inserts them, without a table: equal rows get equal states and
// different rows different ones. A caller can then insert the states into
// tables of its own with hashtable.StringHashMap.InsertHashStates.
type RowHasher struct {
	m   StrHashMap
	itr strHashmapIterator
}

// NewRowHasher returns a hasher whose key scratch comes from memPool, charged
// to allocation when it is not nil.
func NewRowHasher(memPool *mpool.MPool, allocation *IteratorAllocation) *RowHasher {
	h := &RowHasher{m: StrHashMap{hasNull: true, mp: memPool, iteratorAllocation: allocation}}
	h.itr.mp = &h.m
	return h
}

// HashStates returns the states of rows [start, start+count) of vecs. They are
// valid until the next call.
func (h *RowHasher) HashStates(start, count int, vecs []*vector.Vector) ([][3]uint64, error) {
	itr := &h.itr
	if err := itr.prepareHashKeys(vecs, start, count); err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, nil
	}
	defer func() {
		for i := 0; i < count; i++ {
			itr.keys[i] = itr.keys[i][:0]
		}
	}()
	copy(itr.zValues[:count], OneInt64s[:count])
	itr.encodeHashKeys(vecs, start, count)
	hashtable.BytesBatchGenHashStates(&itr.keys[0], &itr.strHashStates[0], count)
	return itr.strHashStates[:count], nil
}

// EncodesInPlace reports whether rows of these columns are encoded straight
// into the key scratch. Other columns, such as strings of a Unicode collation
// or JSON, are first canonicalized into values of their own.
func EncodesInPlace(vecs []*vector.Vector) bool {
	for _, vec := range vecs {
		if !vec.GetType().IsFixedLen() && !isFlatRawStringHashKey(vec) && !isFlatCharStringHashKey(vec) {
			return false
		}
	}
	return true
}

// Size is the memory of the scratch.
func (h *RowHasher) Size() int64 {
	return int64(StrIteratorCapacity(&h.itr))
}

// Free releases the key scratch.
func (h *RowHasher) Free() {
	h.itr.releaseScratch()
}
