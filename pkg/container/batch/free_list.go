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

// FreeList keeps emptied batches for reuse, last in first out. It never evicts:
// the vectors keep the capacity they grew to until Close. It is not safe for
// concurrent use.
type FreeList struct {
	batches []*Batch
}

func NewFreeList() *FreeList {
	return &FreeList{}
}

func (fl *FreeList) Len() int {
	return len(fl.batches)
}

// FetchWithTypes returns an empty batch of typs whose vectors belong to mp: the
// last one put back if it has those column types and that pool, else a new one.
func (fl *FreeList) FetchWithTypes(typs []types.Type, mp *mpool.MPool) *Batch {
	if n := len(fl.batches); n > 0 && reusable(fl.batches[n-1], typs, mp) {
		bat := fl.batches[n-1]
		fl.batches[n-1] = nil
		fl.batches = fl.batches[:n-1]
		return bat
	}
	return NewWithTypes(typs, mp)
}

// Putback empties bat and gives it to the list.
func (fl *FreeList) Putback(bat *Batch, _ *mpool.MPool) {
	if bat == nil || bat.Vecs == nil {
		return
	}
	bat.CleanOnlyData()
	fl.batches = append(fl.batches, bat)
}

// Close frees the batches in the list.
func (fl *FreeList) Close(mp *mpool.MPool) {
	for i, bat := range fl.batches {
		bat.Clean(mp)
		fl.batches[i] = nil
	}
	fl.batches = nil
}

// reusable reports whether bat has columns of typs, all from mp.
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
