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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// packedKeyBits is the size of the hash state of a key in the table of
// strings, and so the most bits a packed key can have.
const packedKeyBits = 192

// packedKeys finds the new rows of a key of several integer columns without
// encoding them as strings. The table of strings identifies a key by a 192-bit
// hash state. A key of integers without NULL that fits in those bits is its own
// state: the bits of its values one after the other. The first word is then
// replaced by an invertible mix of itself and the others, so that it spreads
// the keys over the table and different keys still have different states.
//
// A key with a NULL never equals one without, so such rows have a table of
// their own. They are hashed as the table of strings hashes its keys. Only the
// keys without NULL, the many, are split over workers.
type packedKeys struct {
	set *stateSet[[3]uint64]
	// nulls holds the keys with a NULL, created with the first of them.
	nulls    stateTable[[3]uint64]
	newTable func() (stateTable[[3]uint64], error)
	scratch  scratch
	// The states of UnitLimit rows on one table, and 1 or 0 for each row with
	// or without a NULL; on a split set, for each row of a batch.
	states       [hashmap.UnitLimit][3]uint64
	hasNull      [hashmap.UnitLimit]int64
	noNull       [hashmap.UnitLimit]int64
	batchHasNull []int64
	batchNoNull  []int64
	// nullsDone counts the rows of the last batch on all workers whose NULL
	// keys are in nulls: inserted again alone, they would only grow it.
	nullsDone int
	// The rows with a NULL are inserted UnitLimit at a time.
	values    [hashmap.UnitLimit]uint64
	nullKeys  [hashmap.UnitLimit][]byte
	nullState [hashmap.UnitLimit][3]uint64
}

// usePackedKeys reports whether the rows of these columns are deduplicated as
// packed keys: several integer columns of at most 192 bits together.
func usePackedKeys(vecs []*vector.Vector) bool {
	if len(vecs) < 2 {
		return false
	}
	width := 0
	for _, vec := range vecs {
		if !isIntegerKey(vec.GetType().Oid) {
			return false
		}
		width += 8 * vec.GetType().TypeSize()
	}
	return width <= packedKeyBits
}

func newPackedKeys(proc *process.Process, ctr *container) (*packedKeys, error) {
	k := &packedKeys{newTable: ctr.newStringTable(proc), scratch: ctr.newScratch(proc)}
	var err error
	if k.set, err = newStateSet(k.newTable, k.scratch, ctr.dedupWorkers, ctr.splitRows); err != nil {
		return nil, err
	}
	k.set.onRelease = func() bool {
		held := cap(k.batchHasNull) > 0 || cap(k.batchNoNull) > 0
		freeScratch(k.scratch, &k.batchHasNull)
		freeScratch(k.scratch, &k.batchNoNull)
		return held
	}
	return k, nil
}

// insert adds the n rows of vecs from start and marks the new ones in inserted.
func (k *packedKeys) insert(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap) error {
	nullsDone := 0
	if k.set.wide(n) {
		if !k.set.settle(k.insertWide(vecs, start, n, inserted)) {
			return nil
		}
		nullsDone = k.nullsDone
	}
	k.set.idle()
	for i := 0; i < n; i += hashmap.UnitLimit {
		m := min(n-i, hashmap.UnitLimit)
		states := k.states[:m]
		packStates(states, vecs, start+i)
		withNull := findNulls(vecs, start+i, k.hasNull[:m], k.noNull[:m])
		var take []int64
		if withNull {
			take = k.noNull[:m]
		}
		if err := k.set.insertChunk(states, take, start+i, inserted); err != nil {
			return err
		}
		if withNull && i >= nullsDone && slices.Contains(k.hasNull[:m], 1) {
			err := k.insertNulls(vecs, start+i, k.hasNull[:m], inserted)
			if err != nil && k.set.goNarrow() {
				// What inserting on all workers held may be what the
				// table needs; the chunk did not go in.
				err = k.insertNulls(vecs, start+i, k.hasNull[:m], inserted)
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// insertWide adds the rows on all workers of the set at once.
func (k *packedKeys) insertWide(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap) error {
	var take []int64
	k.nullsDone = 0
	if mayHaveNulls(vecs) {
		if err := growScratch(k.scratch, &k.batchHasNull, n); err != nil {
			return err
		}
		if err := growScratch(k.scratch, &k.batchNoNull, n); err != nil {
			return err
		}
		findNulls(vecs, start, k.batchHasNull[:n], k.batchNoNull[:n])
		take = k.batchNoNull[:n]
	}
	pack := func(_, from, to int, states [][3]uint64) error {
		packStates(states[:to-from], vecs, start+from)
		return nil
	}
	if err := k.set.insertBatch(n, pack, take, start, inserted); err != nil || take == nil {
		return err
	}
	// The rows with a NULL go in once the split, if this batch made it, can
	// no longer be undone, and the one table of before it is freed: the
	// table of keys with a NULL grows where it would on one table.
	k.set.commit()
	for i := 0; i < n; i += hashmap.UnitLimit {
		hasNull := k.batchHasNull[i:min(n, i+hashmap.UnitLimit)]
		if slices.Contains(hasNull, 1) {
			if err := k.insertNulls(vecs, start+i, hasNull, inserted); err != nil {
				return err
			}
		}
		k.nullsDone = i + len(hasNull)
	}
	return nil
}

// packStates writes the packed keys of the rows of vecs from start to states.
func packStates(states [][3]uint64, vecs []*vector.Vector, start int) {
	clear(states)
	offset := 0
	for _, vec := range vecs {
		offset = packColumn(states, vec, start, offset)
	}
	for i := range states {
		s := &states[i]
		s[0] = mix64(s[0] + mix64(s[1]^mix64(s[2]^0x9e3779b97f4a7c15)))
	}
}

// mayHaveNulls reports whether a column of vecs has a NULL.
func mayHaveNulls(vecs []*vector.Vector) bool {
	for _, vec := range vecs {
		if vec.IsConstNull() || !vec.IsConst() && vec.GetNulls().Any() {
			return true
		}
	}
	return false
}

// findNulls sets hasNull and noNull, 1 or 0 for each row from start, and
// reports whether a column has a NULL.
func findNulls(vecs []*vector.Vector, start int, hasNull, noNull []int64) bool {
	if !mayHaveNulls(vecs) {
		return false
	}
	clear(hasNull)
	for _, vec := range vecs {
		switch {
		case vec.IsConstNull():
			for i := range hasNull {
				hasNull[i] = 1
			}
		case !vec.IsConst() && vec.GetNulls().Any():
			nulls := vec.GetNulls()
			for i := range hasNull {
				if nulls.Contains(uint64(start + i)) {
					hasNull[i] = 1
				}
			}
		}
	}
	for i, null := range hasNull {
		noNull[i] = 1 - null
	}
	return true
}

// insertNulls adds the rows from start whose hasNull is 1, at most UnitLimit,
// to their own table. A key is a bit for every column that tells whether it is
// NULL, and the bytes of the other values.
func (k *packedKeys) insertNulls(vecs []*vector.Vector, start int, hasNull []int64, inserted *bitmap.Bitmap) error {
	n := len(hasNull)
	if k.nulls == nil {
		var err error
		if k.nulls, err = k.newTable(); err != nil {
			return err
		}
	}
	keys := k.nullKeys[:n]
	for i := range keys {
		keys[i] = keys[i][:0]
		if hasNull[i] == 0 {
			keys[i] = append(keys[i], hashtable.StrKeyPadding[:]...)
			continue
		}
		mask := len(keys[i])
		// At most 24 columns fit in 192 bits, so the mask fits in the padding.
		keys[i] = append(keys[i], hashtable.StrKeyPadding[:(len(vecs)+7)/8]...)
		for c, vec := range vecs {
			if vec.IsNull(uint64(start + i)) {
				keys[i][mask+c/8] |= 1 << (c % 8)
			}
		}
		for _, vec := range vecs {
			if !vec.IsNull(uint64(start + i)) {
				keys[i] = append(keys[i], vec.GetRawBytesAt(start+i)...)
			}
		}
		if l := len(keys[i]); l < 16 {
			keys[i] = append(keys[i], hashtable.StrKeyPadding[l:]...)
		}
	}
	states := k.nullState[:n]
	hashtable.BytesBatchGenHashStates(&keys[0], &states[0], n)
	return insertNew(k.nulls, states, hasNull, k.values[:n], start, inserted)
}

// packColumn adds the values of a column of rows start.. at bit offset to the
// states, and returns the offset after them. A NULL adds no bits.
func packColumn(states [][3]uint64, vec *vector.Vector, start, offset int) int {
	width := 8 * vec.GetType().TypeSize()
	switch {
	case vec.IsConstNull():
	case width == 8:
		packValues(states, vector.MustFixedColNoTypeCheck[uint8](vec), vec.IsConst(), start, offset, 8)
	case width == 16:
		packValues(states, vector.MustFixedColNoTypeCheck[uint16](vec), vec.IsConst(), start, offset, 16)
	case width == 32:
		packValues(states, vector.MustFixedColNoTypeCheck[uint32](vec), vec.IsConst(), start, offset, 32)
	default:
		packValues(states, vector.MustFixedColNoTypeCheck[uint64](vec), vec.IsConst(), start, offset, 64)
	}
	return offset + width
}

// packValues writes the values of rows start.. at bit offset of the states,
// width bits each.
func packValues[T uint8 | uint16 | uint32 | uint64](states [][3]uint64, values []T, constant bool, start, offset int, width uint) {
	word, bit := offset/64, uint(offset%64)
	if constant {
		value := uint64(values[0])
		for i := range states {
			states[i][word] |= value << bit
			if bit+width > 64 {
				states[i][word+1] |= value >> (64 - bit)
			}
		}
		return
	}
	values = values[start : start+len(states)]
	if bit+width <= 64 {
		for i, value := range values {
			states[i][word] |= uint64(value) << bit
		}
		return
	}
	for i, value := range values {
		states[i][word] |= uint64(value) << bit
		states[i][word+1] |= uint64(value) >> (64 - bit)
	}
}

// mix64 is the finalizer of MurmurHash3. It is invertible, so a state whose
// first word is mix64(w0 + f(w1, w2)) still determines w0.
func mix64(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

func (k *packedKeys) size() int64 {
	size := k.set.size() + scratchSize(k.batchHasNull, 8) + scratchSize(k.batchNoNull, 8)
	if k.nulls != nil {
		size += k.nulls.size()
	}
	return size
}

func (k *packedKeys) release() bool { return k.set.release() }

func (k *packedKeys) free() {
	k.set.free()
	freeScratch(k.scratch, &k.batchHasNull)
	freeScratch(k.scratch, &k.batchNoNull)
	if k.nulls != nil {
		k.nulls.free()
	}
	k.nulls = nil
}
