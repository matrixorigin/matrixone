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

package hashmap

import (
	"bytes"
	"math"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

func validateIteratorVectors(
	vecs []*vector.Vector,
	start int,
	count int,
) error {
	if len(vecs) == 0 || start < 0 || count < 0 || count > UnitLimit {
		return mpool.ErrAllocationAccountInvalid
	}
	for _, vec := range vecs {
		if vec == nil {
			return mpool.ErrAllocationAccountInvalid
		}
		// Scalar const vectors physically store one value and broadcast it across
		// the caller's logical row range. Hash encoders already handle that
		// contract by reading row zero.
		if vec.IsConst() {
			if !vec.CoversLogicalRows(start, count) {
				return mpool.ErrAllocationAccountInvalid
			}
			continue
		}
		if start > vec.Length() || count > vec.Length()-start {
			return mpool.ErrAllocationAccountInvalid
		}
	}
	return nil
}

func rowHasNull(vecs []*vector.Vector, row int) bool {
	for _, vec := range vecs {
		if vec.IsConstNull() || vec.GetNulls().Contains(uint64(row)) {
			return true
		}
	}
	return false
}

// KeyNeedsNaNCheck reports whether SQL equality must exclude NaN from a hash key.
func KeyNeedsNaNCheck(oid types.T) bool {
	// typeswitch:partial Only FLOAT, DOUBLE and these four vector encodings carry NaNs handled by the join iterator.
	return oid == types.T_float32 || oid == types.T_float64 ||
		oid == types.T_array_float32 || oid == types.T_array_float64 ||
		oid == types.T_array_bf16 || oid == types.T_array_float16
}

// markNonMatchingNaNs removes non-reflexive FLOAT keys from an equality
// hashmap without conflating them with SQL NULL. The underlying map sees a
// zero ring value; finishNonMatchingKeys restores the non-NULL state with no
// matching group so MARK joins produce FALSE rather than UNKNOWN.
func markNonMatchingNaNs(
	vecs []*vector.Vector,
	start, count int,
	zValues []int64,
	nonMatching []bool,
) bool {
	if len(nonMatching) < count {
		return false
	}
	marked := false
	for _, vec := range vecs {
		if vec.IsConstNull() {
			continue
		}
		oid := vec.GetType().Oid
		if !KeyNeedsNaNCheck(oid) {
			continue
		}

		nulls := vec.GetNulls()
		isConst := vec.IsConst()
		switch oid {
		case types.T_float32:
			values := vector.MustFixedColNoTypeCheck[float32](vec)
			for i := 0; i < count; i++ {
				row := start + i
				if nulls.Contains(uint64(row)) {
					continue
				}
				valueRow := row
				if isConst {
					valueRow = 0
				}
				if math.IsNaN(float64(values[valueRow])) {
					nonMatching[i] = true
					zValues[i] = 0
					marked = true
				}
			}
		case types.T_float64:
			values := vector.MustFixedColNoTypeCheck[float64](vec)
			for i := 0; i < count; i++ {
				row := start + i
				if nulls.Contains(uint64(row)) {
					continue
				}
				valueRow := row
				if isConst {
					valueRow = 0
				}
				if math.IsNaN(values[valueRow]) {
					nonMatching[i] = true
					zValues[i] = 0
					marked = true
				}
			}
		case types.T_array_float32, types.T_array_float64,
			types.T_array_bf16, types.T_array_float16:
			for i := 0; i < count; i++ {
				row := start + i
				if nulls.Contains(uint64(row)) {
					continue
				}
				valueRow := row
				if isConst {
					valueRow = 0
				}
				value := vec.GetBytesAt(valueRow)
				hasNaN := false
				if oid == types.T_array_float32 {
					for _, element := range types.BytesToArray[float32](value) {
						if math.IsNaN(float64(element)) {
							hasNaN = true
							break
						}
					}
				} else if oid == types.T_array_float64 {
					for _, element := range types.BytesToArray[float64](value) {
						if math.IsNaN(element) {
							hasNaN = true
							break
						}
					}
				} else if oid == types.T_array_bf16 {
					for _, element := range types.BytesToArray[types.BF16](value) {
						if math.IsNaN(float64(element.ToFloat32())) {
							hasNaN = true
							break
						}
					}
				} else {
					for _, element := range types.BytesToArray[types.Float16](value) {
						if math.IsNaN(float64(element.ToFloat32())) {
							hasNaN = true
							break
						}
					}
				}
				if hasNaN {
					nonMatching[i] = true
					zValues[i] = 0
					marked = true
				}
			}
		}
	}
	return marked
}

func finishNonMatchingKeys(
	vecs []*vector.Vector,
	start int,
	values []uint64,
	zValues []int64,
	nonMatching []bool,
) {
	for i, marked := range nonMatching {
		if !marked || rowHasNull(vecs, start+i) {
			continue
		}
		values[i] = 0
		zValues[i] = 1
	}
}

func prepareNonMatchingMask(mask []bool, count int, enabled bool) []bool {
	if !enabled {
		return mask[:0]
	}
	if cap(mask) < count {
		mask = make([]bool, count)
	} else {
		mask = mask[:count]
		clear(mask)
	}
	return mask
}

// MaxStrIteratorCapacity limits how many bytes of backing storage we keep when
// reusing a string iterator. Avoids retaining oversized buffers after handling
// very large strings.
const MaxStrIteratorCapacity = 64 * 1024

func IteratorChangeOwner(itr Iterator, m HashMap) {
	switch it := itr.(type) {
	case *intHashMapIterator:
		it.mp = m.(*IntHashMap)
	case *transactionalIntIterator:
		it.invalidatePreview()
		it.mp = m.(*IntHashMap)
	case *strHashmapIterator:
		changeStrIteratorOwner(it, m.(*StrHashMap))
	case *int64PairIterator:
		changeStrIteratorOwner((*strHashmapIterator)(it), m.(*StrHashMap))
	case *transactionalStrIterator:
		it.invalidatePreview()
		changeStrIteratorOwner(it.strHashmapIterator, m.(*StrHashMap))
	}
}

func changeStrIteratorOwner(it *strHashmapIterator, next *StrHashMap) {
	if !it.keyBufferCompatible(next) {
		it.releaseScratch()
	}
	it.mp = next
	it.lookups = hashtable.FilteredLookups{}
}

func (itr *strHashmapIterator) keyBufferCompatible(next *StrHashMap) bool {
	if itr == nil || cap(itr.keyBuffer) == 0 {
		return true
	}
	if itr.keyBufferMP == nil {
		return next != nil && next.iteratorAllocation == nil
	}
	return next != nil && next.mp == itr.keyBufferMP &&
		next.iteratorAllocation == itr.keyBufferAllocation
}

// IteratorClearOwner detaches the iterator from its hashmap to allow the old
// hashmap to be garbage collected when the iterator is cached.
func IteratorClearOwner(itr Iterator) {
	switch it := itr.(type) {
	case *intHashMapIterator:
		it.mp = nil
	case *transactionalIntIterator:
		it.invalidatePreview()
		it.mp = nil
	case *int64PairIterator:
		(*strHashmapIterator)(it).releaseAccountedScratch()
		it.mp = nil
	case *strHashmapIterator:
		it.releaseAccountedScratch()
		it.mp = nil
	case *transactionalStrIterator:
		it.invalidatePreview()
		it.releaseAccountedScratch()
		it.mp = nil
	}
}

func (itr *transactionalStrIterator) invalidatePreview() {
	if itr != nil {
		itr.epoch++
	}
}

func (itr *transactionalIntIterator) invalidatePreview() {
	if itr != nil {
		itr.epoch++
	}
}

// StrIteratorCapacity reports the retained bytes of all scratch backing arrays
// maintained by a string iterator. Used to decide if a cached iterator should
// be kept.
func StrIteratorCapacity(itr Iterator) int {
	var it *strHashmapIterator
	switch typed := itr.(type) {
	case *strHashmapIterator:
		it = typed
	case *int64PairIterator:
		it = (*strHashmapIterator)(typed)
	case *transactionalStrIterator:
		if typed != nil {
			it = typed.strHashmapIterator
		}
	}
	if it == nil {
		return 0
	}
	capacity := cap(it.keyBuffer)
	add := func(count int, size uintptr) {
		if capacity == int(^uint(0)>>1) {
			return
		}
		bytes := uint64(count) * uint64(size)
		maxInt := uint64(^uint(0) >> 1)
		if bytes > maxInt-uint64(capacity) {
			capacity = int(maxInt)
			return
		}
		capacity += int(bytes)
	}
	add(cap(it.keys), unsafe.Sizeof([]byte(nil)))
	add(cap(it.values), unsafe.Sizeof(uint64(0)))
	add(cap(it.zValues), unsafe.Sizeof(int64(0)))
	add(cap(it.nonMatching), unsafe.Sizeof(bool(false)))
	add(cap(it.strHashStates), unsafe.Sizeof([3]uint64{}))
	return capacity
}

func (itr *strHashmapIterator) releaseScratch() {
	if itr == nil {
		return
	}
	if cap(itr.keyBuffer) > 0 && itr.keyBufferMP != nil {
		itr.keyBufferMP.Free(itr.keyBuffer)
	}
	itr.keyBuffer = nil
	itr.keyBufferMP = nil
	itr.keyBufferAllocation = nil
	itr.clearKeys()
}

func (itr *strHashmapIterator) releaseAccountedScratch() {
	if itr == nil || cap(itr.keyBuffer) == 0 || itr.keyBufferMP == nil {
		return
	}
	itr.keyBufferMP.Free(itr.keyBuffer)
	itr.keyBuffer = nil
	itr.keyBufferMP = nil
	itr.keyBufferAllocation = nil
	itr.clearKeys()
}

func (itr *strHashmapIterator) clearKeys() {
	if itr != nil && cap(itr.keys) > 0 {
		clear(itr.keys[:cap(itr.keys)])
	}
}

func (itr *strHashmapIterator) ensureCapacity(count int) {
	if count <= cap(itr.keys) &&
		count <= cap(itr.values) &&
		count <= cap(itr.zValues) &&
		count <= cap(itr.strHashStates) {
		itr.keys = itr.keys[:count]
		itr.values = itr.values[:count]
		itr.zValues = itr.zValues[:count]
		itr.strHashStates = itr.strHashStates[:count]
		return
	}
	itr.keys = make([][]byte, count)
	itr.values = make([]uint64, count)
	itr.zValues = make([]int64, count)
	itr.strHashStates = make([][3]uint64, count)
}

func (itr *strHashmapIterator) Find(start, count int, vecs []*vector.Vector) ([]uint64, []int64, error) {
	if itr == nil || itr.mp == nil {
		return nil, nil, mpool.ErrAllocationAccountInvalid
	}
	if err := itr.prepareHashKeys(vecs, start, count); err != nil {
		return nil, nil, err
	}
	if count == 0 {
		return itr.values, itr.zValues, nil
	}
	copy(itr.zValues[:count], OneInt64s[:count])
	copy(itr.values[:count], zeroUint64[:count])
	itr.nonMatching = prepareNonMatchingMask(
		itr.nonMatching, count, itr.mp.rejectNaN,
	)
	itr.encodeHashKeys(vecs, start, count)
	hasNonMatching := markNonMatchingNaNs(
		vecs, start, count, itr.zValues[:count], itr.nonMatching,
	)
	itr.lookups.FindStringBatch(itr.mp.hashMap, itr.strHashStates, itr.keys[:count], itr.values)
	if hasNonMatching {
		finishNonMatchingKeys(
			vecs, start, itr.values[:count], itr.zValues[:count], itr.nonMatching,
		)
	}
	return itr.values[:count], itr.zValues[:count], nil
}

func (itr *transactionalStrIterator) Find(
	start, count int,
	vecs []*vector.Vector,
) ([]uint64, []int64, error) {
	itr.invalidatePreview()
	return itr.strHashmapIterator.Find(start, count, vecs)
}

func (itr *transactionalStrIterator) Preflight(
	start, count int,
	vecs []*vector.Vector,
) error {
	if itr == nil || itr.mp == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	itr.invalidatePreview()
	return itr.prepareHashKeys(vecs, start, count)
}

func (itr *transactionalStrIterator) PreviewInsert(
	start, count int,
	vecs []*vector.Vector,
	groupCount uint64,
	plan *InsertPlan,
) error {
	if itr == nil || itr.mp == nil || plan == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	itr.invalidatePreview()
	plan.reset()
	if err := itr.prepareHashKeys(vecs, start, count); err != nil {
		return err
	}
	defer func() {
		for i := 0; i < count; i++ {
			itr.keys[i] = itr.keys[i][:0]
		}
	}()
	if count == 0 {
		plan.base = groupCount
		plan.version = itr.mp.hashMap.Version()
		plan.epoch = itr.epoch
		plan.complete = true
		plan.strOwner = itr
		plan.ready = true
		return nil
	}
	copy(itr.zValues[:count], OneInt64s[:count])
	clear(itr.values[:count])
	itr.nonMatching = prepareNonMatchingMask(
		itr.nonMatching, count, itr.mp.rejectNaN)
	itr.encodeHashKeys(vecs, start, count)
	hashtable.BytesBatchGenHashStates(
		&itr.keys[0], &itr.strHashStates[0], count)
	hasNonMatching := markNonMatchingNaNs(
		vecs, start, count, itr.zValues[:count], itr.nonMatching)
	useRing := !itr.mp.hasNull || itr.mp.rejectNaN
	if err := itr.planStringStates(groupCount, count, plan, useRing); err != nil {
		return err
	}
	if hasNonMatching {
		finishNonMatchingKeys(
			vecs, start, itr.values[:count], itr.zValues[:count], itr.nonMatching)
	}
	return nil
}

func (itr *transactionalStrIterator) planStringStates(groupCount uint64, count int, plan *InsertPlan, useRing bool) error {
	newGroups, version, complete, err := itr.mp.hashMap.PlanInsertStringBatch(
		groupCount, itr.zValues[:count], itr.strHashStates[:count],
		itr.values[:count], plan.slots[:count], plan.inserted[:count], useRing)
	if err != nil {
		return err
	}
	if !complete {
		if err = itr.mp.hashMap.FindPrehashedStringBatch(
			itr.zValues[:count], itr.strHashStates[:count],
			itr.values[:count], useRing); err != nil {
			return err
		}
		newGroups, err = previewMissingStringStates(
			groupCount, itr.zValues[:count], itr.strHashStates[:count],
			itr.values[:count], plan.inserted[:count], useRing)
		if err != nil {
			return err
		}
	}
	plan.count = count
	plan.newGroups = newGroups
	plan.base = groupCount
	plan.version = version
	plan.epoch = itr.epoch
	plan.complete = complete
	plan.strOwner = itr
	plan.ready = true
	return nil
}

// PreviewStringGroups uses the complete VARCHAR ownership hash as a probe,
// never as equality. Existing returns the original key of a zero-based group.
// A nil hash slice recomputes the same domain on uncarried input or reload.
func PreviewStringGroups(it TransactionalIterator, keys *vector.Vector, start, count int, hashes []uint64,
	base uint64, existing func(uint64) ([]byte, bool), plan *InsertPlan) error {
	itr, ok := it.(*transactionalStrIterator)
	if !ok || itr == nil || itr.mp == nil || plan == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	itr.invalidatePreview()
	plan.reset()
	if keys == nil || existing == nil || itr.mp.rejectNaN || count <= 0 || count > UnitLimit || start < 0 || start > keys.Length()-count ||
		(hashes != nil && start > len(hashes)-count) {
		return mpool.ErrAllocationAccountInvalid
	}
	itr.ensureCapacity(count)
	copy(itr.zValues[:count], OneInt64s[:count])
	for i := 0; i < count; i++ {
		row := start + i
		if keys.IsNull(uint64(row)) {
			itr.strHashStates[i] = [3]uint64{}
			continue
		}
		key := keys.GetBytesAt(row)
		var h uint64
		if hashes == nil {
			h = hashtable.StableBytesHash(key)
		} else {
			h = hashes[row]
		}
		// Routing may have fixed the low bits. Fold in the high bits before probing.
		itr.strHashStates[i] = [3]uint64{h ^ (h >> 32), uint64(len(key)) + 1, 0}
	}
	var first [UnitLimit]uint16
	for {
		if err := itr.planStringStates(base, count, plan, !itr.mp.hasNull); err != nil {
			return err
		}
		collision := false
		for i, id := range itr.values[:count] {
			if plan.inserted[i] != 0 {
				first[id-base-1] = uint16(i)
				continue
			}
			// NULL has a dedicated state.
			if itr.strHashStates[i][1] == 0 {
				continue
			}
			var other []byte
			if id > base {
				other = keys.GetBytesAt(start + int(first[id-base-1]))
			} else {
				var valid bool
				other, valid = existing(id - 1)
				if !valid {
					plan.reset()
					return mpool.ErrAllocationAccountInvariant
				}
			}
			if !bytes.Equal(keys.GetBytesAt(start+i), other) {
				itr.strHashStates[i][2]++
				collision = true
			}
		}
		if !collision {
			return nil
		}
		plan.reset()
	}
}

func (itr *transactionalStrIterator) CommitPreview(
	plan *InsertPlan,
) ([]uint64, []int64, error) {
	if itr == nil || itr.mp == nil || plan == nil || !plan.ready ||
		plan.strOwner != itr || plan.intOwner != nil ||
		plan.epoch != itr.epoch ||
		plan.count < 0 || plan.count > UnitLimit {
		return nil, nil, mpool.ErrAllocationAccountInvariant
	}
	count := plan.count
	more := plan.newGroups
	plan.ready = false
	itr.invalidatePreview()
	if itr.mp.rows != plan.base {
		return nil, nil, mpool.ErrAllocationAccountInvariant
	}
	// A duplicate-only unit has nothing to publish. Preview already produced
	// the final group mapping, so avoid a second hash-table pass while still
	// rejecting a plan invalidated by an independently mutated owner.
	if more == 0 {
		if !plan.complete || plan.version != itr.mp.hashMap.Version() {
			return nil, nil, mpool.ErrAllocationAccountInvariant
		}
		return itr.values[:count], itr.zValues[:count], nil
	}
	if err := itr.mp.hashMap.ResizeWithPlan(
		itr.mp.hashMap.PlanResize(more)); err != nil {
		return nil, nil, err
	}
	useRing := !itr.mp.hasNull || itr.mp.rejectNaN
	var originalZ [UnitLimit]int64
	if itr.mp.rejectNaN {
		copy(originalZ[:count], itr.zValues[:count])
		for row, marked := range itr.nonMatching {
			if marked {
				itr.zValues[row] = 0
			}
		}
	}
	if !plan.complete || plan.version != itr.mp.hashMap.Version() {
		var flags [UnitLimit]uint8
		newGroups, version, complete, err := itr.mp.hashMap.PlanInsertStringBatch(
			plan.base, itr.zValues[:count], itr.strHashStates[:count],
			itr.values[:count], plan.slots[:count], flags[:count], useRing)
		if err != nil {
			if itr.mp.rejectNaN {
				copy(itr.zValues[:count], originalZ[:count])
			}
			return nil, nil, err
		}
		if !complete || newGroups != more {
			if itr.mp.rejectNaN {
				copy(itr.zValues[:count], originalZ[:count])
			}
			return nil, nil, mpool.ErrAllocationAccountInvariant
		}
		for row := 0; row < count; row++ {
			if flags[row] != plan.inserted[row] {
				if itr.mp.rejectNaN {
					copy(itr.zValues[:count], originalZ[:count])
				}
				return nil, nil, mpool.ErrAllocationAccountInvariant
			}
		}
		plan.version = version
		plan.complete = true
	}
	err := itr.mp.hashMap.CommitInsertStringBatchPlan(
		plan.version, plan.base, itr.strHashStates[:count],
		itr.values[:count], plan.slots[:count], plan.inserted[:count])
	if itr.mp.rejectNaN {
		copy(itr.zValues[:count], originalZ[:count])
		for row, marked := range itr.nonMatching {
			if marked {
				itr.values[row] = 0
			}
		}
	}
	if err != nil {
		return nil, nil, err
	}
	itr.mp.rows = plan.base + more
	return itr.values[:count], itr.zValues[:count], nil
}

func previewMissingStringStates(
	base uint64,
	zValues []int64,
	states [][3]uint64,
	values []uint64,
	inserted []uint8,
	useRing bool,
) (uint64, error) {
	if len(values) < len(states) || len(inserted) < len(states) ||
		useRing && len(zValues) < len(states) {
		return 0, mpool.ErrAllocationAccountInvalid
	}
	clear(inserted[:len(states)])
	next := base
	var planned [UnitLimit * 2]uint16
	const plannedMask = len(planned) - 1
	for row, state := range states {
		if useRing && zValues[row] == 0 {
			values[row] = 0
			continue
		}
		if values[row] > base {
			return 0, mpool.ErrAllocationAccountInvariant
		}
		if values[row] != 0 {
			continue
		}
		for slot := int(state[0]) & plannedMask; ; slot = (slot + 1) & plannedMask {
			entry := planned[slot]
			if entry == 0 {
				next++
				values[row] = next
				inserted[row] = 1
				planned[slot] = uint16(row + 1)
				break
			}
			prior := int(entry - 1)
			if states[prior] == state {
				values[row] = values[prior]
				break
			}
		}
	}
	return next - base, nil
}

// Insert a row from multiple columns into the hashmap, return true if it is new, otherwise false
func (itr *strHashmapIterator) DetectDup(vecs []*vector.Vector, row int) (bool, error) {
	if !itr.mp.rejectNaN {
		if err := itr.prepareHashKeys(vecs, row, 1); err != nil {
			return false, err
		}
		keys := itr.keys
		defer func() { keys[0] = keys[0][:0] }()
		itr.encodeHashKeys(vecs, row, 1)
		if err := itr.mp.hashMap.InsertStringBatch(
			itr.strHashStates, keys[:1], itr.values[:1],
		); err != nil {
			return false, err
		}
		if itr.values[0] > itr.mp.rows {
			itr.mp.rows++
			return true, nil
		}
		return false, nil
	}
	before := itr.mp.rows
	values, zValues, err := itr.Insert(row, 1, vecs)
	if err != nil {
		return false, err
	}
	return zValues[0] != 0 && values[0] > before, nil
}

func (itr *transactionalStrIterator) DetectDup(
	vecs []*vector.Vector,
	row int,
) (bool, error) {
	itr.invalidatePreview()
	return itr.strHashmapIterator.DetectDup(vecs, row)
}

func (itr *strHashmapIterator) Insert(start, count int, vecs []*vector.Vector) ([]uint64, []int64, error) {
	var err error
	if itr == nil || itr.mp == nil {
		return nil, nil, mpool.ErrAllocationAccountInvalid
	}
	if err = itr.prepareHashKeys(vecs, start, count); err != nil {
		return nil, nil, err
	}
	if count == 0 {
		return itr.values, itr.zValues, nil
	}
	defer func() {
		for i := 0; i < count; i++ {
			itr.keys[i] = itr.keys[i][:0]
		}
	}()
	copy(itr.zValues[:count], OneInt64s[:count])
	itr.nonMatching = prepareNonMatchingMask(
		itr.nonMatching, count, itr.mp.rejectNaN,
	)
	itr.encodeHashKeys(vecs, start, count)
	hasNonMatching := markNonMatchingNaNs(
		vecs, start, count, itr.zValues[:count], itr.nonMatching,
	)

	if itr.mp.hasNull && !itr.mp.rejectNaN {
		err = itr.mp.hashMap.InsertStringBatch(itr.strHashStates, itr.keys[:count], itr.values)
	} else {
		err = itr.mp.hashMap.InsertStringBatchWithRing(itr.zValues, itr.strHashStates, itr.keys[:count], itr.values)
	}

	vs, zvs := itr.values[:count], itr.zValues[:count]
	if err != nil {
		return nil, nil, err
	}
	if hasNonMatching {
		finishNonMatchingKeys(vecs, start, vs, zvs, itr.nonMatching)
	}
	updateHashTableRows(&itr.mp.rows, itr.mp.hasNull && !itr.mp.rejectNaN, vs, zvs)
	return vs, zvs, err
}

func (itr *transactionalStrIterator) Insert(
	start, count int,
	vecs []*vector.Vector,
) ([]uint64, []int64, error) {
	itr.invalidatePreview()
	return itr.strHashmapIterator.Insert(start, count, vecs)
}

func (itr *intHashMapIterator) Find(start, count int, vecs []*vector.Vector) ([]uint64, []int64, error) {
	if itr == nil || itr.mp == nil {
		return nil, nil, mpool.ErrAllocationAccountInvalid
	}
	if err := validateIteratorVectors(vecs, start, count); err != nil {
		return nil, nil, err
	}
	itr.ensureCapacity(count)
	if count == 0 {
		return itr.values, itr.zValues, nil
	}
	for i := 0; i < count; i++ {
		itr.keys[i] = 0
	}
	copy(itr.keyOffs[:count], zeroUint32)
	copy(itr.zValues[:count], OneInt64s[:count])
	copy(itr.values[:count], zeroUint64[:count])
	itr.nonMatching = prepareNonMatchingMask(
		itr.nonMatching, count, itr.mp.rejectNaN,
	)
	itr.encodeHashKeys(vecs, start, count)
	hasNonMatching := markNonMatchingNaNs(
		vecs, start, count, itr.zValues[:count], itr.nonMatching,
	)
	itr.findEncodedKeys(count)
	if hasNonMatching {
		finishNonMatchingKeys(
			vecs, start, itr.values[:count], itr.zValues[:count], itr.nonMatching,
		)
	}
	return itr.values[:count], itr.zValues[:count], nil
}

// findEncodedKeys probes the nonempty prefix prepared by the caller.
func (itr *intHashMapIterator) findEncodedKeys(count int) {
	if itr.mp.direct != nil {
		itr.mp.direct.FindBatch(itr.keys[:count], itr.values[:count])
		return
	}
	clear(itr.hashes[:count])
	itr.mp.hashMap.FindBatch(count, itr.hashes[:count], unsafe.Pointer(&itr.keys[0]), itr.values[:count])
}

func (itr *transactionalIntIterator) Find(
	start, count int,
	vecs []*vector.Vector,
) ([]uint64, []int64, error) {
	itr.invalidatePreview()
	return itr.intHashMapIterator.Find(start, count, vecs)
}

func (itr *transactionalIntIterator) Preflight(
	start, count int,
	vecs []*vector.Vector,
) error {
	if itr == nil || itr.mp == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	itr.invalidatePreview()
	if err := validateIteratorVectors(vecs, start, count); err != nil {
		return err
	}
	itr.ensureCapacity(count)
	return nil
}

// SupportsIntKeyLookup checks the encoding before a consumer accepts a batch
// whose new groups must be validated against this index.
func SupportsIntKeyLookup(build Iterator) bool {
	b, ok := build.(*intHashMapIterator)
	return ok && b != nil && b.mp != nil && !b.mp.hasNull
}

// PreviewMatchedIntGroups admits only keys in build. Committed groups must
// be a subset of build. The returned build ordinals identify
// newly matched keys and are borrowed until the next build lookup.
// Plan values always belong to the grouping map, never the build map.
func PreviewMatchedIntGroups(
	groups TransactionalIterator, build Iterator, start, count int, vecs []*vector.Vector, base uint64, plan *InsertPlan,
) ([]uint64, int, error) {
	plan.reset()
	g, ok := groups.(*transactionalIntIterator)
	if plan == nil || !ok || g == nil || g.intHashMapIterator == nil || g.mp == nil || g.mp.hasNull ||
		!SupportsIntKeyLookup(build) || g.intHashMapIterator == build || g.mp.rows != base ||
		len(vecs) != 1 || vecs[0] == nil || !vecs[0].GetType().Oid.IsInteger() ||
		vecs[0].IsDict() || vecs[0].HasNull() {
		return nil, 0, mpool.ErrAllocationAccountInvalid
	}
	ids, valid, err := g.Find(start, count, vecs)
	if err != nil {
		return nil, 0, err
	}
	b := build.(*intHashMapIterator)
	b.ensureCapacity(count)
	n, runs := b.collectUnresolved(g.keys[:count], ids)
	plan.direct = g.mp.direct != nil
	clear(plan.inserted[:count])
	matched, missed := 0, 0
	if n > 0 {
		b.findEncodedKeys(n)
		// Compact only verified matches into the front of the lookup
		// scratch. Keep the original positions to scatter the group IDs.
		for i, id := range b.values[:n] {
			row := b.keyOffs[i]
			if runs {
				end := uint32(b.zValues[i])
				if id == 0 {
					clear(valid[row:end])
					missed += int(end - row)
					continue
				}
				b.zValues[matched] = int64(end)
			} else if id == 0 {
				valid[row] = 0
				missed++
				continue
			}
			b.values[matched], b.keyOffs[matched] = id, row
			matched++
		}
	}
	plan.count, plan.base, plan.epoch = count, base, g.epoch
	plan.complete, plan.version = true, g.mp.hashMap.Version()
	if matched > 0 {
		// The two maps have unrelated IDs. Reuse lookup scratch to plan
		// only verified proposals, keeping the build ordinals for the join.
		proposals := b.hashes[:matched]
		var first [UnitLimit]uint8
		if !plan.direct {
			for i, row := range b.keyOffs[:matched] {
				b.keys[i] = g.hashes[row]
			}
			plan.newGroups, plan.version, plan.complete, err = g.mp.hashMap.PlanInsertBatch(
				matched, base, nil, b.keys[:matched], nil, proposals,
				plan.slots[:matched], first[:matched], false, true)
			if err != nil {
				return nil, 0, err
			}
		}
		if plan.direct || !plan.complete {
			// A unique build ordinal is an exact key identity. Direct plans
			// need no collision slots. A full hash table resolves them on resize.
			clear(proposals)
			plan.newGroups, err = previewMissingIntHashes(base, nil, b.values[:matched], proposals, first[:matched], false)
			if err != nil {
				return nil, 0, err
			}
		}
		// Row numbers are increasing and row >= i. Expand backwards so
		// scattering slots cannot overwrite another proposal's source.
		for i := matched - 1; i >= 0; i-- {
			row := b.keyOffs[i]
			ids[row], plan.inserted[row] = proposals[i], first[i]
			plan.slots[row] = plan.slots[i]
			if runs {
				for j := int64(row) + 1; j < b.zValues[i]; j++ {
					ids[j] = proposals[i]
				}
			}
		}
		if plan.direct {
			copy(plan.slots[:count], g.keys[:count])
		}
	}
	plan.intOwner, plan.ready = g, true
	return b.values[:matched], missed, nil
}

func sameFourKeys(v *[4]uint64, key uint64) bool {
	return (v[0]^key)|(v[1]^key)|(v[2]^key)|(v[3]^key) == 0
}

// collectUnresolved gathers keys and positions for a single bounded lookup.
func (itr *intHashMapIterator) collectUnresolved(keys, ids []uint64) (int, bool) {
	// Equal adjacent keys share a Group ID or one unresolved lookup.
	// A constant first block selects the encoding, never the result.
	if len(keys) >= 4 && sameFourKeys((*[4]uint64)(keys), keys[0]) {
		n := 0
		for start := 0; start < len(keys); {
			end := start + 1
			for end+4 <= len(keys) {
				v := (*[4]uint64)(keys[end : end+4])
				if !sameFourKeys(v, keys[start]) {
					break
				}
				end += 4
			}
			for end < len(keys) && keys[end] == keys[start] {
				end++
			}
			if ids[start] == 0 {
				itr.keys[n], itr.keyOffs[n], itr.zValues[n] = keys[start], uint32(start), int64(end)
				n++
			}
			start = end
		}
		return n, true
	}
	n := 0
	collect := func(i int, id uint64) {
		// Reuse the unclaimed slot until the next hole. The write is
		// unconditional to avoid branching on randomly interleaved hits.
		itr.keys[n], itr.keyOffs[n] = keys[i], uint32(i)
		if id == 0 {
			n++
		}
	}
	i := 0
	for ; i+4 <= len(ids); i += 4 {
		v := (*[4]uint64)(ids[i : i+4])
		// A missing group is zero and underflows on subtraction. A
		// high-bit ID conservatively takes the individual checks too.
		if (v[0]-1)|(v[1]-1)|(v[2]-1)|(v[3]-1) < 1<<63 {
			continue
		}
		collect(i, v[0])
		collect(i+1, v[1])
		collect(i+2, v[2])
		collect(i+3, v[3])
	}
	for ; i < len(ids); i++ {
		collect(i, ids[i])
	}
	return n, false
}

func (itr *transactionalIntIterator) PreviewInsert(
	start, count int,
	vecs []*vector.Vector,
	groupCount uint64,
	plan *InsertPlan,
) error {
	if itr == nil || itr.mp == nil || plan == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	itr.invalidatePreview()
	plan.reset()
	if err := validateIteratorVectors(vecs, start, count); err != nil {
		return err
	}
	itr.ensureCapacity(count)
	if count == 0 {
		plan.base = groupCount
		plan.version = itr.mp.hashMap.Version()
		plan.epoch = itr.epoch
		plan.complete = true
		plan.intOwner = itr
		plan.ready = true
		return nil
	}
	clear(itr.keys[:count])
	clear(itr.keyOffs[:count])
	defer func() {
		clear(itr.keys[:count])
		clear(itr.keyOffs[:count])
	}()
	copy(itr.zValues[:count], OneInt64s[:count])
	itr.nonMatching = prepareNonMatchingMask(
		itr.nonMatching, count, itr.mp.rejectNaN)
	itr.encodeHashKeys(vecs, start, count)
	hasNonMatching := markNonMatchingNaNs(
		vecs, start, count, itr.zValues[:count], itr.nonMatching)
	useRing := !itr.mp.hasNull || itr.mp.rejectNaN
	if itr.mp.direct != nil {
		// The direct index excludes rejectNaN, so no key is non-matching.
		newGroups, err := itr.mp.direct.PlanInsertBatch(
			groupCount, itr.zValues[:count], itr.keys[:count],
			itr.values[:count], plan.inserted[:count], useRing)
		if err != nil {
			return err
		}
		// Commit needs the keys; the iterator's copy is cleared on return.
		copy(plan.slots[:count], itr.keys[:count])
		plan.count, plan.newGroups, plan.base = count, newGroups, groupCount
		plan.epoch, plan.complete, plan.direct = itr.epoch, true, true
		plan.intOwner, plan.ready = itr, true
		return nil
	}
	newGroups, version, complete, err := itr.mp.hashMap.PlanInsertBatch(
		count, groupCount, itr.zValues[:count], itr.hashes[:count],
		unsafe.Pointer(&itr.keys[0]), itr.values[:count],
		plan.slots[:count], plan.inserted[:count], useRing, false)
	if err != nil {
		return err
	}
	if !complete {
		if err = itr.mp.hashMap.FindPrehashedBatch(
			itr.zValues[:count], itr.hashes[:count],
			itr.values[:count], useRing); err != nil {
			return err
		}
		newGroups, err = previewMissingIntHashes(
			groupCount, itr.zValues[:count], itr.hashes[:count],
			itr.values[:count], plan.inserted[:count], useRing)
		if err != nil {
			return err
		}
	}
	if hasNonMatching {
		finishNonMatchingKeys(
			vecs, start, itr.values[:count], itr.zValues[:count], itr.nonMatching)
	}
	plan.count = count
	plan.newGroups = newGroups
	plan.base = groupCount
	plan.version = version
	plan.epoch = itr.epoch
	plan.complete = complete
	plan.intOwner = itr
	plan.ready = true
	return nil
}

func previewMissingIntHashes(
	base uint64,
	zValues []int64,
	hashes []uint64,
	values []uint64,
	inserted []uint8,
	useRing bool,
) (uint64, error) {
	if len(values) < len(hashes) || len(inserted) < len(hashes) ||
		useRing && len(zValues) < len(hashes) {
		return 0, mpool.ErrAllocationAccountInvalid
	}
	clear(inserted[:len(hashes)])
	next := base
	var planned [UnitLimit * 2]uint16
	const plannedMask = len(planned) - 1
	for row, hash := range hashes {
		if useRing && zValues[row] == 0 {
			values[row] = 0
			continue
		}
		if values[row] > base {
			return 0, mpool.ErrAllocationAccountInvariant
		}
		if values[row] != 0 {
			continue
		}
		for slot := int(hash) & plannedMask; ; slot = (slot + 1) & plannedMask {
			entry := planned[slot]
			if entry == 0 {
				next++
				values[row] = next
				inserted[row] = 1
				planned[slot] = uint16(row + 1)
				break
			}
			prior := int(entry - 1)
			if hashes[prior] == hash {
				values[row] = values[prior]
				break
			}
		}
	}
	return next - base, nil
}

// PreviewNullableGroups uses private, transactional H8 storage for a tuple of
// integer columns whose values fit in one word. Unlike the ordinary H8 codec,
// a NULL is not encoded by taking bytes away from the value of the next field.
// Use the regular group's reservation: before preview at least one full work
// unit must fit in the table's empty slots.
func PreviewNullableGroups(it TransactionalIterator, start, count int, vecs []*vector.Vector, base uint64, plan *InsertPlan) error {
	itr, ok := it.(*transactionalIntIterator)
	if !ok || itr == nil || itr.mp == nil || !itr.mp.hasNull || itr.mp.direct != nil ||
		itr.mp.rejectNaN || plan == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	itr.invalidatePreview()
	plan.reset()
	if err := validateIteratorVectors(vecs, start, count); err != nil {
		return err
	}
	if count == 0 || len(vecs) > 8 {
		return mpool.ErrAllocationAccountInvalid
	}
	itr.ensureCapacity(count)
	copy(itr.zValues, OneInt64s[:count])
	values, tags := itr.keys[:count], itr.keyOffs[:count]
	clear(values)
	clear(tags)
	shift := uint(0)
	for col, v := range vecs {
		id := v.GetType().Oid
		next := shift + uint(id.FixedLength()*8)
		if !id.IsInteger() || next > 64 {
			return mpool.ErrAllocationAccountInvalid
		}
		bit := uint32(1) << uint(col)
		switch next - shift {
		case 8:
			packGroupColumn[uint8](v, start, values, tags, bit, shift)
		case 16:
			packGroupColumn[uint16](v, start, values, tags, bit, shift)
		case 32:
			packGroupColumn[uint32](v, start, values, tags, bit, shift)
		case 64:
			packGroupColumn[uint64](v, start, values, tags, bit, shift)
		default:
			return mpool.ErrAllocationAccountInvalid
		}
		shift = next
	}
	// For a fixed mask, xor-shifts and odd multiplication permute the
	// entire word. Different masks are compared explicitly in the table.
	for row, word := range values {
		word ^= uint64(tags[row]) * 0x9e3779b97f4a7c15
		word ^= word >> 32
		word *= 0xd6e8feb86659fd93
		word ^= word >> 32
		itr.hashes[row] = word
	}
	n, generation, complete, err := itr.mp.hashMap.PlanTaggedInsertBatch(
		count, base, nil, itr.hashes[:count], nil, itr.values[:count],
		plan.slots[:count], plan.inserted[:count], false, true, tags)
	if err != nil {
		return err
	}
	if !complete {
		return mpool.ErrAllocationAccountInvariant
	}
	plan.count, plan.newGroups, plan.base = count, n, base
	plan.version, plan.epoch = generation, itr.epoch
	plan.complete, plan.intOwner, plan.ready, plan.tagged = true, itr, true, true
	return nil
}

func packGroupColumn[T uint8 | uint16 | uint32 | uint64](v *vector.Vector, start int, keys []uint64, tags []uint32, bit uint32, shift uint) {
	if v.IsConst() || v.IsDict() {
		for i := range keys {
			if v.IsNull(uint64(start + i)) {
				tags[i] |= bit
			} else {
				keys[i] |= uint64(vector.GetFixedAtNoTypeCheck[T](v, start+i)) << shift
			}
		}
		return
	}
	data := vector.MustFixedColNoTypeCheck[T](v)[start : start+len(keys)]
	if !v.HasNull() {
		for i, x := range data {
			keys[i] |= uint64(x) << shift
		}
		return
	}
	ns := v.GetNulls()
	for i, x := range data {
		if ns.Contains(uint64(start + i)) {
			tags[i] |= bit
		} else {
			keys[i] |= uint64(x) << shift
		}
	}
}

// FillNullableGroupHashes pairs with PreviewNullableGroups. Only the private
// work table uses tagged IDs; neither rows nor serialized keys contain tags.
func (m *IntHashMap) FillNullableGroupHashes(dst []uint64) []uint64 {
	return m.hashMap.FillTaggedGroupHashes(dst)
}

func (itr *transactionalIntIterator) CommitPreview(
	plan *InsertPlan,
) ([]uint64, []int64, error) {
	if itr == nil || itr.mp == nil || plan == nil || !plan.ready ||
		plan.intOwner != itr || plan.strOwner != nil ||
		plan.epoch != itr.epoch ||
		plan.count < 0 || plan.count > UnitLimit {
		return nil, nil, mpool.ErrAllocationAccountInvariant
	}
	count := plan.count
	more := plan.newGroups
	plan.ready = false
	itr.invalidatePreview()
	if itr.mp.rows != plan.base {
		return nil, nil, mpool.ErrAllocationAccountInvariant
	}
	if plan.direct {
		published, err := itr.commitDirect(plan)
		if err != nil {
			return nil, nil, err
		}
		if published {
			return itr.values[:count], itr.zValues[:count], nil
		}
	}
	// A duplicate-only unit has nothing to publish. Preview already produced
	// the final group mapping, so avoid a second hash-table pass while still
	// rejecting a plan invalidated by an independently mutated owner.
	if more == 0 {
		if !plan.complete || plan.version != itr.mp.hashMap.Version() {
			return nil, nil, mpool.ErrAllocationAccountInvariant
		}
		return itr.values[:count], itr.zValues[:count], nil
	}
	if err := itr.mp.hashMap.ResizeWithPlan(
		itr.mp.hashMap.PlanResize(more)); err != nil {
		return nil, nil, err
	}
	var tags []uint32
	if plan.tagged {
		tags = itr.keyOffs[:count]
	}
	if !plan.complete || plan.version != itr.mp.hashMap.Version() {
		useRing := !itr.mp.hasNull || itr.mp.rejectNaN
		var originalZ [UnitLimit]int64
		if itr.mp.rejectNaN {
			copy(originalZ[:count], itr.zValues[:count])
			for row, marked := range itr.nonMatching {
				if marked {
					itr.zValues[row] = 0
				}
			}
		}
		var flags [UnitLimit]uint8
		newGroups, version, complete, err := itr.mp.hashMap.PlanTaggedInsertBatch(
			count, plan.base, itr.zValues[:count], itr.hashes[:count], nil,
			itr.values[:count], plan.slots[:count], flags[:count],
			useRing, true, tags)
		if itr.mp.rejectNaN {
			copy(itr.zValues[:count], originalZ[:count])
		}
		if err != nil {
			return nil, nil, err
		}
		if !complete || newGroups != more {
			return nil, nil, mpool.ErrAllocationAccountInvariant
		}
		for row := 0; row < count; row++ {
			if flags[row] != plan.inserted[row] {
				return nil, nil, mpool.ErrAllocationAccountInvariant
			}
		}
		plan.version = version
		plan.complete = true
	}
	if err := itr.mp.hashMap.CommitTaggedInsertBatchPlan(
		plan.version, plan.base, itr.hashes[:count],
		itr.values[:count], plan.slots[:count],
		plan.inserted[:count], tags); err != nil {
		return nil, nil, err
	}
	itr.mp.rows = plan.base + more
	return itr.values[:count], itr.zValues[:count], nil
}

// commitDirect publishes a direct-index plan. When the keys have outgrown the
// index it moves them to the hash table instead, and returns false so that
// the caller's hash path publishes the plan there with the same values.
func (itr *transactionalIntIterator) commitDirect(plan *InsertPlan) (bool, error) {
	direct, count := itr.mp.direct, plan.count
	if direct == nil {
		return false, mpool.ErrAllocationAccountInvariant
	}
	if plan.newGroups == 0 {
		return true, nil
	}
	published, err := direct.CommitInsertBatch(
		plan.base, plan.slots[:count], itr.values[:count], plan.inserted[:count])
	if err != nil && !mpool.IsRetryableAllocationCapacity(err) {
		return false, err
	}
	if published {
		itr.mp.rows = plan.base + plan.newGroups
		return true, nil
	}
	// Too sparse, or no memory for new pages: a hash table may still fit.
	if moveErr := itr.mp.leaveDirectIndex(plan.newGroups); moveErr != nil {
		if err != nil {
			return false, err
		}
		return false, moveErr
	}
	hashtable.Int64Hashes(plan.slots[:count], itr.hashes[:count])
	plan.direct, plan.complete = false, false
	return false, nil
}

func (itr *intHashMapIterator) DetectDup(vecs []*vector.Vector, row int) (bool, error) {
	if itr == nil || itr.mp == nil {
		return false, mpool.ErrAllocationAccountInvalid
	}
	before := itr.mp.rows
	values, zValues, err := itr.Insert(row, 1, vecs)
	if err != nil {
		return false, err
	}
	return zValues[0] != 0 && values[0] > before, nil
}

func (itr *transactionalIntIterator) DetectDup(
	vecs []*vector.Vector,
	row int,
) (bool, error) {
	itr.invalidatePreview()
	return itr.intHashMapIterator.DetectDup(vecs, row)
}

func (itr *intHashMapIterator) Insert(start, count int, vecs []*vector.Vector) ([]uint64, []int64, error) {
	var err error
	if itr == nil || itr.mp == nil {
		return nil, nil, mpool.ErrAllocationAccountInvalid
	}
	if err = validateIteratorVectors(vecs, start, count); err != nil {
		return nil, nil, err
	}
	itr.ensureCapacity(count)
	if count == 0 {
		return itr.values, itr.zValues, nil
	}
	// Only planned inserts use the direct index.
	if err = itr.mp.leaveDirectIndex(uint64(count)); err != nil {
		return nil, nil, err
	}

	// Find leaves encoded scratch populated. Initialize every insertion,
	// including read-to-write transitions and reuse with a different owner.
	for i := 0; i < count; i++ {
		itr.keys[i] = 0
	}
	copy(itr.keyOffs[:count], zeroUint32)

	copy(itr.zValues[:count], OneInt64s[:count])
	itr.nonMatching = prepareNonMatchingMask(
		itr.nonMatching, count, itr.mp.rejectNaN,
	)
	itr.encodeHashKeys(vecs, start, count)
	hasNonMatching := markNonMatchingNaNs(
		vecs, start, count, itr.zValues[:count], itr.nonMatching,
	)
	copy(itr.hashes[:count], zeroUint64[:count])
	if itr.mp.hasNull && !itr.mp.rejectNaN {
		err = itr.mp.hashMap.InsertBatch(count, itr.hashes[:count], unsafe.Pointer(&itr.keys[0]), itr.values)
	} else {
		err = itr.mp.hashMap.InsertBatchWithRing(count, itr.zValues, itr.hashes[:count], unsafe.Pointer(&itr.keys[0]), itr.values)
	}
	vs, zvs := itr.values[:count], itr.zValues[:count]
	if err != nil {
		return nil, nil, err
	}
	if hasNonMatching {
		finishNonMatchingKeys(vecs, start, vs, zvs, itr.nonMatching)
	}
	updateHashTableRows(&itr.mp.rows, itr.mp.hasNull && !itr.mp.rejectNaN, vs, zvs)
	return vs, zvs, err
}

func (itr *transactionalIntIterator) Insert(
	start, count int,
	vecs []*vector.Vector,
) ([]uint64, []int64, error) {
	itr.invalidatePreview()
	return itr.intHashMapIterator.Insert(start, count, vecs)
}

func (itr *intHashMapIterator) ensureCapacity(count int) {
	if count > UnitLimit {
		panic("int hashmap iterator count exceeds UnitLimit")
	}
	keyCount := count
	if count > 0 && itr.mp != nil && itr.mp.hasNull {
		// A nullable 8-byte key stores a null marker followed by the value. The
		// last key can therefore use one byte in a guard slot past the logical
		// key slice, including when count is UnitLimit.
		keyCount++
	}
	if count <= cap(itr.keyOffs) && keyCount <= cap(itr.keys) {
		itr.keys = itr.keys[:count]
		itr.keyOffs = itr.keyOffs[:count]
		itr.values = itr.values[:count]
		itr.zValues = itr.zValues[:count]
		itr.hashes = itr.hashes[:count]
		return
	}

	itr.keys = make([]uint64, keyCount)[:count]
	itr.keyOffs = make([]uint32, count)
	itr.values = make([]uint64, count)
	itr.zValues = make([]int64, count)
	itr.hashes = make([]uint64, count)
}

func updateHashTableRows(rows *uint64, hasNull bool, vs []uint64, zvs []int64) {
	groupCount := *rows
	if hasNull {
		for _, v := range vs {
			if v > groupCount {
				groupCount++
			}
		}
	} else {
		for i, v := range vs {
			if zvs[i] == 0 {
				continue
			}
			if v > groupCount {
				groupCount++
			}
		}
	}
	*rows = groupCount
}

func (m *IntHashMap) FillNullableGroupBuckets(dst []uint8, mult uint64, shift uint) {
	m.hashMap.FillTaggedGroupBuckets(dst, mult, shift)
}

// int64PairIterator has the same scratch and owner as a string iterator.
// Only Find changes. Insert and DetectDup always use the ordinary encoder.
type int64PairIterator strHashmapIterator

// WithInt64PairLookup selects a two-BIGINT probe without allocating a wrapper.
// The caller must use the returned iterator in place of the original.
func WithInt64PairLookup(it Iterator, vecs []*vector.Vector) Iterator {
	if itr, ok := it.(*strHashmapIterator); ok && itr != nil && itr.mp != nil && !itr.mp.hasNull && flatInt64Pair(vecs) {
		return (*int64PairIterator)(itr)
	}
	return it
}

func (it *int64PairIterator) Insert(start, count int, vecs []*vector.Vector) ([]uint64, []int64, error) {
	return (*strHashmapIterator)(it).Insert(start, count, vecs)
}

func (it *int64PairIterator) DetectDup(vecs []*vector.Vector, row int) (bool, error) {
	return (*strHashmapIterator)(it).DetectDup(vecs, row)
}

func flatInt64Pair(vecs []*vector.Vector) bool {
	if len(vecs) != 2 {
		return false
	}
	for _, v := range vecs {
		if v == nil || v.IsConst() || v.IsDict() || v.HasNull() {
			return false
		}
		if oid := v.GetType().Oid; oid != types.T_int64 && oid != types.T_uint64 {
			return false
		}
	}
	return true
}

func (it *int64PairIterator) Find(start, count int, vecs []*vector.Vector) ([]uint64, []int64, error) {
	itr := (*strHashmapIterator)(it)
	if itr == nil || itr.mp == nil || itr.mp.hasNull || count == 0 || !flatInt64Pair(vecs) {
		return itr.Find(start, count, vecs)
	}
	// Leave growth and admission to Find. The build encoder concatenates
	// two native words in column order, with no NULL marker or padding.
	if cap(itr.keyBuffer) < 16*count {
		return itr.Find(start, count, vecs)
	}
	if err := validateIteratorVectors(vecs, start, count); err != nil {
		return nil, nil, err
	}
	itr.ensureCapacity(count)
	itr.keyBuffer = itr.keyBuffer[:16*count]
	x := vector.MustFixedColNoTypeCheck[uint64](vecs[0])[start : start+count]
	y := vector.MustFixedColNoTypeCheck[uint64](vecs[1])[start : start+count]
	pairs := types.DecodeSlice[[2]uint64](itr.keyBuffer)
	for j := range pairs {
		pairs[j] = [2]uint64{x[j], y[j]}
		itr.keys[j] = types.EncodeSlice(pairs[j : j+1])
	}
	copy(itr.zValues, OneInt64s)
	itr.lookups.FindStringBatch(itr.mp.hashMap, itr.strHashStates, itr.keys, itr.values)
	return itr.values, itr.zValues, nil
}
