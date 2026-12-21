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

package mergecte

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// rowKeys finds the new rows of a key of any columns. A row is encoded and
// hashed as the table of strings does it, and its state is inserted.
type rowKeys struct {
	// hashers has one hasher for each worker.
	hashers   []*hashmap.RowHasher
	set       *stateSet[[3]uint64]
	newHasher func() *hashmap.RowHasher
}

func newRowKeys(proc *process.Process, ctr *container) (*rowKeys, error) {
	set, err := newStateSet(ctr.newStringTable(proc), ctr.newScratch(proc), ctr.dedupWorkers, ctr.splitRows)
	if err != nil {
		return nil, err
	}
	newHasher := func() *hashmap.RowHasher { return ctr.allocation.NewRowHasher(proc) }
	return &rowKeys{set: set, newHasher: newHasher}, nil
}

// insert adds the n rows of vecs from start and marks the new ones in inserted.
func (k *rowKeys) insert(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap) error {
	// A hasher has no scratch until its worker hashes, which a worker but
	// the first does only once the set has split.
	for len(k.hashers) < k.set.workers {
		k.hashers = append(k.hashers, k.newHasher())
	}
	hash := func(w, from, to int, states [][3]uint64) error {
		// The hasher takes at most UnitLimit rows at a time.
		for i := from; i < to; i += hashmap.UnitLimit {
			hashed, err := k.hashers[w].HashStates(start+i, min(to-i, hashmap.UnitLimit), vecs)
			if err != nil {
				return err
			}
			copy(states[i:], hashed)
		}
		return nil
	}
	return k.set.insert(n, hash, nil, start, inserted)
}

func (k *rowKeys) size() int64 { return k.set.size() }

func (k *rowKeys) free() {
	k.set.free()
	for _, hasher := range k.hashers {
		hasher.Free()
	}
	k.hashers = nil
}
