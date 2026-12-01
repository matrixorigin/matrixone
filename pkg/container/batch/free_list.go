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

package batch

import (
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// FreeList keeps emptied batches for reuse, last in first out, so their vectors
// keep the capacity they grew to. It is not safe for concurrent use.
type FreeList struct {
	batches  []*Batch
	bytes    int // allocated by batches
	maxBytes int // 0 is no limit
}

// NewFreeList returns a list that keeps every batch put in it until Close.
func NewFreeList() *FreeList {
	return &FreeList{}
}

// NewFreeListWithLimit returns a list that keeps at most maxBytes of memory: it
// frees a batch put in it that would take it over.
func NewFreeListWithLimit(maxBytes int) *FreeList {
	if maxBytes <= 0 {
		panic("free list needs a positive limit")
	}
	return &FreeList{maxBytes: maxBytes}
}

func (fl *FreeList) Len() int {
	return len(fl.batches)
}

// Get returns an empty batch of typs whose vectors belong to mp: the
// last one put back if it has those column types and that pool, else a new one.
func (fl *FreeList) Get(typs []types.Type, mp *mpool.MPool) *Batch {
	if n := len(fl.batches); n > 0 && reusable(fl.batches[n-1], typs, mp) {
		bat := fl.batches[n-1]
		fl.batches[n-1] = nil
		fl.batches = fl.batches[:n-1]
		fl.bytes -= bat.Allocated()
		for i, vec := range bat.Vecs {
			// the same type id, but maybe another width, scale or collation
			vec.ResetWithNewType(&typs[i])
		}
		return bat
	}
	return NewWithTypes(typs, mp)
}

// Put empties bat and gives it to the list. mp is bat's pool, to free it
// through when it would take the list over its limit.
func (fl *FreeList) Put(bat *Batch, mp *mpool.MPool) {
	if bat == nil || bat.Vecs == nil {
		return
	}
	bat.CleanOnlyData()
	size := bat.Allocated()
	if fl.maxBytes > 0 && fl.bytes+size > fl.maxBytes {
		bat.Clean(mp)
		return
	}
	fl.batches = append(fl.batches, bat)
	fl.bytes += size
}

// Close frees the batches in the list.
func (fl *FreeList) Close(mp *mpool.MPool) {
	for i, bat := range fl.batches {
		bat.Clean(mp)
		fl.batches[i] = nil
	}
	fl.batches = nil
	fl.bytes = 0
}

// reusable reports whether bat has columns of typs' type ids, all from mp. The
// id fixes a value's layout, so a vector can take any type of its id.
func reusable(bat *Batch, typs []types.Type, mp *mpool.MPool) bool {
	if len(bat.Vecs) != len(typs) {
		return false
	}
	for i, vec := range bat.Vecs {
		if vec == nil || vec.MPool() != mp || vec.GetType().Oid != typs[i].Oid {
			return false
		}
	}
	return true
}
