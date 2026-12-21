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
	// notNull is 1 or 0 for each row of a batch without or with NULL.
	notNull []int64
}

func newIntKeys(proc *process.Process, ctr *container) (*intKeys, error) {
	sc := ctr.newScratch(proc)
	set, err := newStateSet(ctr.newIntTable(proc), sc, ctr.dedupWorkers, ctr.splitRows)
	if err != nil {
		return nil, err
	}
	return &intKeys{set: set, scratch: sc}, nil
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
	var take []int64
	if !vec.IsConst() && vec.GetNulls().Any() {
		if err := growScratch(k.scratch, &k.notNull, n); err != nil {
			return err
		}
		take = k.notNull[:n]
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
	hash := func(_, from, to int, states []uint64) error {
		states = states[from:to]
		intValues(states, vec, start+from)
		for i, value := range states {
			states[i] = mix64(value)
		}
		return nil
	}
	return k.set.insert(n, hash, take, start, inserted)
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

func (k *intKeys) size() int64 { return k.set.size() }

func (k *intKeys) free() {
	k.set.free()
	freeScratch(k.scratch, &k.notNull)
}
