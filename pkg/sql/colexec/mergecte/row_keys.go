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

// keptHasherScratch is the most scratch a hasher but the first keeps between
// batches.
const keptHasherScratch = 64 << 10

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
	k := &rowKeys{set: set, newHasher: newHasher, hashers: []*hashmap.RowHasher{newHasher()}}
	// Wide keys can hold more scratch than fits once on every worker.
	// Between large batches the other workers' hashers keep no scratch.
	set.onRelease = func() bool {
		held := false
		for _, hasher := range k.hashers[1:] {
			held = held || hasher.Size() > 0
			hasher.Free()
		}
		return held
	}
	set.onHashAlone = func() bool {
		freed := len(k.hashers) > 1
		// Keep the hasher with the most scratch: the next keys may need it.
		for i, hasher := range k.hashers {
			if hasher.Size() > k.hashers[0].Size() {
				k.hashers[0], k.hashers[i] = hasher, k.hashers[0]
			}
		}
		for i, hasher := range k.hashers[1:] {
			hasher.Free()
			k.hashers[1+i] = nil
		}
		k.hashers = k.hashers[:1]
		return freed
	}
	// The batch that failed to split hashed all its rows at once, the one
	// table hashes them again a chunk at a time.
	set.onUndo = func() { k.hashers[0].Free() }
	return k, nil
}

// insert adds the n rows of vecs from start and marks the new ones in inserted.
func (k *rowKeys) insert(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap) error {
	if k.set.wide(n) && !k.set.settle(k.insertWide(vecs, start, n, inserted)) {
		return nil
	}
	k.set.idle()
	// The hasher takes at most UnitLimit rows at a time.
	for i := 0; i < n; i += hashmap.UnitLimit {
		m := min(n-i, hashmap.UnitLimit)
		states, err := k.hashers[0].HashStates(start+i, m, vecs)
		if err != nil && k.set.goNarrow() {
			// What inserting on all workers held may be what this hasher
			// needs.
			states, err = k.hashers[0].HashStates(start+i, m, vecs)
		}
		if err != nil {
			return err
		}
		if err := k.set.insertChunk(states, nil, start+i, inserted); err != nil {
			return err
		}
	}
	return nil
}

// insertWide adds the rows on all workers of the set at once.
func (k *rowKeys) insertWide(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap) error {
	if !hashmap.EncodesInPlace(vecs) {
		// Canonical values are made outside the scratch: one worker at a
		// time.
		k.set.alone()
	}
	if !k.set.hashAlone {
		for len(k.hashers) < len(k.set.tables) {
			k.hashers = append(k.hashers, k.newHasher())
		}
	}
	hash := func(w, from, to int, states [][3]uint64) error {
		for i := from; i < to; i += hashmap.UnitLimit {
			hashed, err := k.hashers[w].HashStates(start+i, min(to-i, hashmap.UnitLimit), vecs)
			if err != nil {
				return err
			}
			copy(states[i-from:], hashed)
		}
		return nil
	}
	err := k.set.insertBatch(n, hash, nil, start, inserted)
	// A worker but the first keeps little key scratch from one batch to the
	// next: a batch of wide keys would leave it on every worker.
	for _, hasher := range k.hashers[1:] {
		if hasher.Size() > keptHasherScratch {
			hasher.Free()
		}
	}
	return err
}

func (k *rowKeys) size() int64 {
	size := k.set.size()
	for _, hasher := range k.hashers {
		size += hasher.Size()
	}
	return size
}

func (k *rowKeys) release() bool { return k.set.release() }

func (k *rowKeys) free() {
	k.set.free()
	for _, hasher := range k.hashers {
		hasher.Free()
	}
	k.hashers = nil
}
