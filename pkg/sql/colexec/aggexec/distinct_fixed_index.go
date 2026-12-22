// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package aggexec

import (
	"encoding/binary"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

// Fixed COUNT(DISTINCT) states own exact (local group, value) slots and a
// per-group log. Every data-scaled column is off-heap and charged to the
// operator MPool; collisions never substitute for complete key comparison.
const (
	distinctFixedIndexInitialSlots = 256
	distinctFixedIndexSmallSlots   = 16
	// A state with fewer groups is normally a single-group or short-lived
	// work set; retaining an index there costs more than it saves.  Partial
	// states read from a parallel aggregate can have fewer than AggBatchSize
	// rows while still containing thousands of groups, so the activation gate
	// must be lower than the physical chunk size.
	distinctFixedIndexMinGroups       = 1024
	distinctFixedIndexLoadNumerator   = 7
	distinctFixedIndexLoadDenominator = 10
	distinctFixedIndexEmptyGroup      = math.MaxUint16
)

// 2^27 is the largest power of two of uint64 values that fits in a
// single MPool allocation. Keep the original flat layout up to this
// point. Beyond it, a logical column spans equal-sized MPool pages.
const distinctMaxPageSize = 1 << 27

type distinctColumn[T uint64 | int32 | uint16] struct {
	first []T
	rest  [][]T
	size  int
}

func makeDistinctColumn[T uint64 | int32 | uint16](mp *mpool.MPool, n, pageSize int) (distinctColumn[T], error) {
	var c distinctColumn[T]
	if pageSize == 0 {
		pageSize = distinctMaxPageSize
	}
	if n <= 0 || n&(n-1) != 0 || pageSize < 0 || pageSize&(pageSize-1) != 0 {
		return c, mpool.ErrAllocationAccountInvalid
	}
	first, err := mpool.MakeSlice[T](min(n, pageSize), mp, true)
	if err != nil {
		return c, err
	}
	c.first = first
	c.size = n
	if n > pageSize {
		c.rest = make([][]T, n/pageSize-1)
		for i := range c.rest {
			c.rest[i], err = mpool.MakeSlice[T](pageSize, mp, true)
			if err != nil {
				c.free(mp)
				return c, err
			}
		}
	}
	return c, nil
}

func (c *distinctColumn[T]) at(i int) *T {
	if uint(i) < uint(len(c.first)) {
		return &c.first[i]
	}
	pageSize := uint(len(c.first))
	return &c.rest[uint(i)/pageSize-1][uint(i)%pageSize]
}

func (c *distinctColumn[T]) copyFrom(src *distinctColumn[T]) {
	copy(c.first, src.first)
	for i, page := range src.rest {
		copy(c.rest[i], page)
	}
}

func (c *distinctColumn[T]) free(mp *mpool.MPool) {
	mpool.FreeSlice(mp, c.first)
	for _, page := range c.rest {
		mpool.FreeSlice(mp, page)
	}
	*c = distinctColumn[T]{}
}

type distinctFixedIndex struct {
	slotKeys   distinctColumn[uint64]
	slotGroups distinctColumn[uint16]
	groupHead  []int32
	logKeys    distinctColumn[uint64]
	logNext    distinctColumn[int32]
	count      uint32
	groupLimit int
	// Zero uses the allocator limit. Tests use smaller powers of two to
	// exercise rehashing and partial allocation failures without GiB of RAM.
	pageSize int
}

func distinctFixedIndexWidth(
	info *aggInfo,
	c int,
) int {
	if c < distinctFixedIndexMinGroups {
		return 0
	}
	width := distinctFixedKeyWidth(info)
	if width == 0 {
		return 0
	}
	return width
}

func distinctFixedKeyWidth(info *aggInfo) int {
	if info == nil || !info.isDistinct || !info.saveArg ||
		!info.fixedDistinct || len(info.argTypes) != 1 {
		return 0
	}
	size := int(info.argTypes[0].GetSize())
	if size <= 0 || size > 8 || !info.argTypes[0].IsFixedLen() {
		return 0
	}
	return size
}

func decodeDistinctFixedKey(key []byte, width int) (uint16, uint64, bool) {
	if width <= 0 || width > 8 || len(key) != kAggArgPrefixSz+width {
		return 0, 0, false
	}
	var raw [8]byte
	copy(raw[:], key[kAggArgPrefixSz:])
	return binary.BigEndian.Uint16(key[:kAggArgPrefixSz]),
		binary.LittleEndian.Uint64(raw[:]), true
}

func distinctFixedHash(group uint64, key uint64) uint64 {
	// SplitMix64's finalizer gives a cheap, high-quality probe start even when
	// values are sequential and all rows belong to one aggregate group.
	x := key ^ (uint64(group) + 0x9e3779b97f4a7c15)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// find returns the matching slot or the first empty slot. A healthy table
// always has free space. Bound the probe even for a corrupt, full table.
func (index *distinctFixedIndex) find(group uint16, key uint64) (int, bool) {
	n := index.slotGroups.size
	mask := n - 1
	for probes, slot := 0, int(distinctFixedHash(uint64(group), key))&mask; probes < n; probes, slot = probes+1, (slot+1)&mask {
		stored := *index.slotGroups.at(slot)
		if stored == distinctFixedIndexEmptyGroup {
			return slot, false
		}
		if stored == group && *index.slotKeys.at(slot) == key {
			return slot, true
		}
	}
	return -1, false
}

func (index *distinctFixedIndex) allocate(
	mp *mpool.MPool,
	slots int,
) (keys distinctColumn[uint64], groups distinctColumn[uint16], err error) {
	keys, err = makeDistinctColumn[uint64](mp, slots, index.pageSize)
	if err != nil {
		return
	}
	groups, err = makeDistinctColumn[uint16](mp, slots, index.pageSize)
	if err != nil {
		keys.free(mp)
		return
	}
	for i := range groups.first {
		groups.first[i] = distinctFixedIndexEmptyGroup
	}
	for _, page := range groups.rest {
		for i := range page {
			page[i] = distinctFixedIndexEmptyGroup
		}
	}
	return
}

func (index *distinctFixedIndex) allocateGroupHeads(
	mp *mpool.MPool,
) error {
	if len(index.groupHead) != 0 {
		return nil
	}
	var (
		heads []int32
		err   error
	)
	groupLimit := index.groupLimit
	if groupLimit <= 0 || groupLimit > AggBatchSize {
		groupLimit = AggBatchSize
	}
	heads, err = mpool.MakeSlice[int32](groupLimit, mp, true)
	if err != nil {
		return err
	}
	for i := range heads {
		heads[i] = -1
	}
	index.groupHead = heads
	return nil
}

func (index *distinctFixedIndex) ensureLogCapacity(
	mp *mpool.MPool,
	required uint64,
) error {
	if required <= uint64(index.logKeys.size) {
		return nil
	}
	capacity := uint64(index.logKeys.size)
	if capacity == 0 {
		capacity = distinctFixedIndexInitialSlots
	}
	for capacity < required {
		if capacity > math.MaxInt/2 {
			return mpool.ErrAllocationAllocatorLimit
		}
		capacity *= 2
	}
	keys, err := makeDistinctColumn[uint64](mp, int(capacity), index.pageSize)
	if err != nil {
		return err
	}
	next, err := makeDistinctColumn[int32](mp, int(capacity), index.pageSize)
	if err != nil {
		keys.free(mp)
		return err
	}
	keys.copyFrom(&index.logKeys)
	next.copyFrom(&index.logNext)
	index.logKeys.free(mp)
	index.logNext.free(mp)
	index.logKeys, index.logNext = keys, next
	return nil
}

func (index *distinctFixedIndex) free(mp *mpool.MPool) {
	if index == nil {
		return
	}
	index.slotKeys.free(mp)
	index.slotGroups.free(mp)
	mpool.FreeSlice(mp, index.groupHead)
	index.logKeys.free(mp)
	index.logNext.free(mp)
	*index = distinctFixedIndex{}
}

func (index *distinctFixedIndex) grow(
	mp *mpool.MPool,
) error {
	oldSlots := index.slotKeys.size
	if oldSlots == 0 {
		initial := distinctFixedIndexInitialSlots
		if index.groupLimit > 0 && index.groupLimit < 64 {
			initial = distinctFixedIndexSmallSlots
		}
		newKeys, newGroups, err := index.allocate(mp, initial)
		if err != nil {
			return err
		}
		if err = index.allocateGroupHeads(mp); err != nil {
			newKeys.free(mp)
			newGroups.free(mp)
			return err
		}
		index.slotKeys = newKeys
		index.slotGroups = newGroups
		return nil
	}
	if oldSlots > math.MaxInt/2 {
		return mpool.ErrAllocationAllocatorLimit
	}
	newKeys, newGroups, err := index.allocate(mp, oldSlots*2)
	if err != nil {
		return err
	}
	mask := newKeys.size - 1
	for oldSlot := range oldSlots {
		oldGroup := *index.slotGroups.at(oldSlot)
		if oldGroup == distinctFixedIndexEmptyGroup {
			continue
		}
		oldKey := *index.slotKeys.at(oldSlot)
		for slot := int(distinctFixedHash(uint64(oldGroup), oldKey)) & mask; ; slot = (slot + 1) & mask {
			if *newGroups.at(slot) == distinctFixedIndexEmptyGroup {
				*newGroups.at(slot) = oldGroup
				*newKeys.at(slot) = oldKey
				break
			}
		}
	}
	index.slotKeys.free(mp)
	index.slotGroups.free(mp)
	index.slotKeys, index.slotGroups = newKeys, newGroups
	return nil
}

func (index *distinctFixedIndex) ensureCapacityFor(
	mp *mpool.MPool,
	extra uint64,
) error {
	if extra == 0 {
		return nil
	}
	if extra > math.MaxInt32 {
		return mpool.ErrAllocationAllocatorLimit
	}
	if uint64(index.count) > math.MaxInt32-extra {
		return mpool.ErrAllocationAllocatorLimit
	}
	required := uint64(index.count) + extra
	if index.slotKeys.size == 0 {
		if err := index.grow(mp); err != nil {
			return err
		}
	}
	for required*distinctFixedIndexLoadDenominator >=
		uint64(index.slotKeys.size)*distinctFixedIndexLoadNumerator {
		if err := index.grow(mp); err != nil {
			return err
		}
	}
	return index.ensureLogCapacity(mp, required)
}

// add checks for duplicates before reserving space. Reuse the probe slot
// unless growth rehashed the table, and publish only after both the hash
// table and the per-group log can accept the key.
func (index *distinctFixedIndex) add(mp *mpool.MPool, group uint16, key uint64) (duplicate bool, err error) {
	if index == nil || index.slotGroups.size != index.slotKeys.size {
		return false, mpool.ErrAllocationAccountInvariant
	}
	n := index.slotKeys.size
	slot, found := index.find(group, key)
	if found {
		return true, nil
	}
	if err := index.ensureCapacityFor(mp, 1); err != nil {
		return false, err
	}
	if n != index.slotKeys.size {
		slot, _ = index.find(group, key)
	}
	if slot < 0 || int(group) >= len(index.groupHead) ||
		int(index.count) >= index.logKeys.size || index.logKeys.size != index.logNext.size {
		return false, mpool.ErrAllocationAccountInvariant
	}
	*index.slotGroups.at(slot) = group
	*index.slotKeys.at(slot) = key
	*index.logKeys.at(int(index.count)) = key
	*index.logNext.at(int(index.count)) = index.groupHead[group]
	index.groupHead[group] = int32(index.count)
	index.count++
	return false, nil
}

func (index *distinctFixedIndex) forEach(group uint16, fn func(uint64) error) error {
	if index != nil && len(index.groupHead) == 0 && index.count == 0 {
		return nil
	}
	if index == nil || fn == nil || int(group) >= len(index.groupHead) ||
		index.logKeys.size != index.logNext.size {
		return mpool.ErrAllocationAccountInvalid
	}
	visited := uint32(0)
	if index.groupHead[group] < -1 {
		return mpool.ErrAllocationAccountInvariant
	}
	for pos := index.groupHead[group]; pos >= 0; pos = *index.logNext.at(int(pos)) {
		if visited >= index.count {
			return mpool.ErrAllocationAccountInvariant
		}
		visited++
		if int(pos) >= index.logKeys.size {
			return mpool.ErrAllocationAccountInvariant
		}
		if *index.logNext.at(int(pos)) < -1 {
			return mpool.ErrAllocationAccountInvariant
		}
		if err := fn(*index.logKeys.at(int(pos))); err != nil {
			return err
		}
	}
	return nil
}

// mergeInto imports one source group directly into a destination fixed index.
// Each key reserves its slot and log space before publication. Earlier keys
// may remain after a later allocation fails; their log and count stay coherent.
func (index *distinctFixedIndex) mergeInto(
	mp *mpool.MPool,
	targetGroup uint16,
	source *distinctFixedIndex,
	sourceGroup uint16,
) (uint32, error) {
	if index == nil || source == nil ||
		int(targetGroup) >= index.groupLimit ||
		int(sourceGroup) >= source.groupLimit ||
		source.logKeys.size != source.logNext.size {
		return 0, mpool.ErrAllocationAccountInvariant
	}
	// An empty source has never needed to allocate its optional index columns.
	// It is still a valid fixed-width state and contributes no keys.
	if len(source.groupHead) == 0 && source.count == 0 {
		return 0, nil
	}
	if int(sourceGroup) >= len(source.groupHead) {
		return 0, mpool.ErrAllocationAccountInvariant
	}
	var added uint32
	visited := uint32(0)
	for pos := source.groupHead[sourceGroup]; pos >= 0; pos = *source.logNext.at(int(pos)) {
		if visited >= source.count {
			return added, mpool.ErrAllocationAccountInvariant
		}
		visited++
		if int(pos) >= source.logKeys.size {
			return added, mpool.ErrAllocationAccountInvariant
		}
		value := *source.logKeys.at(int(pos))
		duplicate, err := index.add(
			mp, targetGroup, value)
		if err != nil {
			return added, err
		}
		if duplicate {
			continue
		}
		added++
	}
	return added, nil
}
