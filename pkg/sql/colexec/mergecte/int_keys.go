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
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// intKeys finds the new rows of a key of one integer column. The state of a
// value is mix64 of its bits, which is invertible: different values have
// different states. NULL is not in the table; seenNull tells whether it came.
type intKeys struct {
	set      *stateSet[uint64]
	scratch  scratch
	seenNull bool
	// The states of UnitLimit rows on one table, and 1 or 0 for each row
	// without or with NULL; on a split set, for each row of a batch.
	states       [hashmap.UnitLimit]uint64
	notNull      [hashmap.UnitLimit]int64
	batchNotNull []int64
	// values holds the values of UnitLimit rows, for each worker.
	values [maxDedupWorkers][hashmap.UnitLimit]uint64
}

func newIntKeys(proc *process.Process, ctr *container) (*intKeys, error) {
	sc := ctr.newScratch(proc)
	set, err := newStateSet(ctr.newIntTable(proc), sc, ctr.dedupWorkers, ctr.splitRows)
	if err != nil {
		return nil, err
	}
	k := &intKeys{set: set, scratch: sc}
	set.onRelease = func() bool {
		held := cap(k.batchNotNull) > 0
		freeScratch(k.scratch, &k.batchNotNull)
		return held
	}
	return k, nil
}

// insert adds the n rows of vecs from start and marks the new ones in inserted.
func (k *intKeys) insert(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap) error {
	vec := vecs[0]
	if vec.IsConstNull() {
		if !k.seenNull && n > 0 {
			k.seenNull = true
			inserted.Add(uint64(start))
		}
		return nil
	}
	nulls := !vec.IsConst() && vec.GetNulls().Any()
	if k.set.wide(n) && !k.set.settle(k.insertWide(vec, nulls, start, n, inserted)) {
		return nil
	}
	k.set.idle()
	for i := 0; i < n; i += hashmap.UnitLimit {
		m := min(n-i, hashmap.UnitLimit)
		var take []int64
		if nulls {
			take = k.notNull[:m]
			k.findNulls(vec, start+i, take, inserted)
		}
		states := k.states[:m]
		hashInts(states, vec, start+i, &k.values[0])
		if err := k.set.insertChunk(states, take, start+i, inserted); err != nil {
			return err
		}
	}
	return nil
}

// insertWide adds the rows on all workers of the set at once.
func (k *intKeys) insertWide(vec *vector.Vector, nulls bool, start, n int, inserted *bitmap.Bitmap) error {
	var take []int64
	if nulls {
		if err := growScratch(k.scratch, &k.batchNotNull, n); err != nil {
			return err
		}
		take = k.batchNotNull[:n]
		k.findNulls(vec, start, take, inserted)
	}
	hash := func(w, from, to int, states []uint64) error {
		hashInts(states[:to-from], vec, start+from, &k.values[w])
		return nil
	}
	return k.set.insertBatch(n, hash, take, start, inserted)
}

// findNulls sets take to 0 for the rows of vec from start with NULL, 1 for
// the others, and marks the first NULL ever in inserted.
func (k *intKeys) findNulls(vec *vector.Vector, start int, take []int64, inserted *bitmap.Bitmap) {
	nulls := vec.GetNulls()
	for i := range take {
		take[i] = 1
		if nulls.Contains(uint64(start + i)) {
			take[i] = 0
			if !k.seenNull {
				k.seenNull = true
				inserted.Add(uint64(start + i))
			}
		}
	}
}

// hashInts writes the states of the rows of vec from start to states: their
// hashes in the table of integers, which tell values apart. values is the
// caller's scratch.
func hashInts(states []uint64, vec *vector.Vector, start int, values *[hashmap.UnitLimit]uint64) {
	for i := 0; i < len(states); i += hashmap.UnitLimit {
		chunk := states[i:min(len(states), i+hashmap.UnitLimit)]
		intValues(values[:len(chunk)], vec, start+i)
		hashtable.Int64Hashes(values[:len(chunk)], chunk)
	}
}

// intValues writes the values of the rows of vec from start to dst, their
// bits zero-extended.
func intValues(dst []uint64, vec *vector.Vector, start int) {
	switch vec.GetType().TypeSize() {
	case 1:
		copyValues(dst, vector.MustFixedColNoTypeCheck[uint8](vec), vec.IsConst(), start)
	case 2:
		copyValues(dst, vector.MustFixedColNoTypeCheck[uint16](vec), vec.IsConst(), start)
	case 4:
		copyValues(dst, vector.MustFixedColNoTypeCheck[uint32](vec), vec.IsConst(), start)
	default:
		copyValues(dst, vector.MustFixedColNoTypeCheck[uint64](vec), vec.IsConst(), start)
	}
}

func copyValues[T uint8 | uint16 | uint32 | uint64](dst []uint64, values []T, constant bool, start int) {
	if constant {
		for i := range dst {
			dst[i] = uint64(values[0])
		}
		return
	}
	for i, value := range values[start : start+len(dst)] {
		dst[i] = uint64(value)
	}
}

func (k *intKeys) size() int64 { return k.set.size() + scratchSize(k.batchNotNull, 8) }

func (k *intKeys) release() bool { return k.set.release() }

func (k *intKeys) free() {
	k.set.free()
	freeScratch(k.scratch, &k.batchNotNull)
}
