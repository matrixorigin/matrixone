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

package window

import (
	"bytes"
	"hash/maphash"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type windowDistinctEntry struct {
	key         []byte
	hash        uint64
	count       int
	first, last int
	member      int
}

// slidingDistinct binds the key encoder to one aggregate input and tracks
// the current sorted partition. The table owns its keys. Numeric aggregates
// also link duplicate rows in frame order modulo the ring capacity.
type slidingDistinct struct {
	appendKey func(dst, raw []byte) []byte

	seed     maphash.Seed
	table    []windowDistinctEntry
	count    int
	keyBytes uint64
	scratch  []byte

	next    []int
	members []int // occupied table slots, independent of the table's high-water capacity
	reps    []int
	value   *vector.Vector
}

func bindSlidingDistinctKey(typ types.Type) func(dst, raw []byte) []byte {
	if typ.Oid == types.T_float32 {
		codec := keycodec.NewFloat32Codec(typ.Scale)
		return func(dst, raw []byte) []byte {
			if len(raw) != types.T_float32.TypeLen() {
				return append(dst, raw...)
			}
			key := codec.CanonicalBytes(types.DecodeFixed[float32](raw))
			return append(dst, key[:]...)
		}
	}
	return func(dst, raw []byte) []byte {
		return keycodec.AppendCanonicalValue(dst, typ, raw)
	}
}

func (s *slidingDistinct) free(proc *process.Process, a *colexec.AnalyticAllocation) {
	size := s.keyBytes + colexec.AnalyticSliceBytes(s.scratch) +
		colexec.AnalyticSliceBytes(s.table) + colexec.AnalyticSliceBytes(s.next) +
		colexec.AnalyticSliceBytes(s.members) + colexec.AnalyticSliceBytes(s.reps)
	a.FreeVector(proc, s.value)
	*s = slidingDistinct{}
	a.ReleaseMetadata(size)
}

func (s *slidingDistinct) resetFrame(proc *process.Process, a *colexec.AnalyticAllocation) {
	appendKey := s.appendKey
	s.free(proc, a)
	s.appendKey = appendKey
	s.seed = maphash.MakeSeed()
}

func (ctr *container) freeSlidingDistinct(proc *process.Process) {
	if ctr.runningDistinct != nil {
		ctr.runningDistinct.free(proc, &ctr.allocation)
		ctr.runningDistinct = nil
	}
}

// Keep the table half full and repair the probe chain on deletion. Its
// backing has an explicit capacity charge and does not grow with the number
// of keys that have already left the frame.
func distinctSlot(table []windowDistinctEntry, hash uint64, key []byte) int {
	mask := len(table) - 1
	for i := int(hash) & mask; ; i = (i + 1) & mask {
		entry := &table[i]
		if entry.count == 0 || entry.hash == hash && bytes.Equal(entry.key, key) {
			return i
		}
	}
}

func (s *slidingDistinct) growTable(proc *process.Process, a *colexec.AnalyticAllocation) error {
	if len(s.table) > math.MaxInt/2 {
		return mpool.ErrAllocationAccountInvariant
	}
	table, err := colexec.GrowAnalyticSlice([]windowDistinctEntry(nil), max(8, len(s.table)*2), proc, a)
	if err != nil {
		return err
	}
	for i, e := range s.table {
		if err = checkCanceled(proc, i); err != nil {
			a.ReleaseMetadata(colexec.AnalyticSliceBytes(table))
			return err
		}
		if e.count != 0 {
			table[distinctSlot(table, e.hash, e.key)] = e
		}
	}
	oldTable := s.table
	s.table = table
	for i, oldSlot := range s.members {
		e := oldTable[oldSlot]
		s.members[i] = distinctSlot(table, e.hash, e.key)
	}
	a.ReleaseMetadata(colexec.AnalyticSliceBytes(oldTable))
	return nil
}

func (s *slidingDistinct) changeRow(proc *process.Process, a *colexec.AnalyticAllocation,
	vec *vector.Vector, row int, add, numeric bool) error {
	if vec.IsNull(uint64(row)) {
		return nil
	}
	typ, raw := *vec.GetType(), vec.GetRawBytesAt(row)
	size := keycodec.CanonicalValueSize(typ, raw)
	var err error
	s.scratch, err = colexec.GrowAnalyticSlice(s.scratch, size, proc, a)
	if err != nil {
		return err
	}
	key := s.appendKey(s.scratch[:0], raw)
	if len(key) != size {
		return mpool.ErrAllocationAccountInvariant
	}
	hash := maphash.Bytes(s.seed, key)
	var slot int
	if len(s.table) != 0 {
		slot = distinctSlot(s.table, hash, key)
	}
	if !add {
		if len(s.table) == 0 {
			return moerr.NewInternalErrorNoCtx("missing DISTINCT window member")
		}
		entry := &s.table[slot]
		if entry.count == 0 {
			return moerr.NewInternalErrorNoCtx("missing DISTINCT window member")
		}
		entry.count--
		if entry.count > 0 {
			if numeric {
				entry.first = s.next[row%len(s.next)]
			}
			return nil
		}
		keySize := uint64(len(entry.key))
		if numeric {
			last := len(s.members) - 1
			moved := s.members[last]
			s.members[entry.member] = moved
			s.table[moved].member = entry.member
			s.members = s.members[:last]
		}
		*entry = windowDistinctEntry{}
		mask := len(s.table) - 1
		for i := (slot + 1) & mask; s.table[i].count > 0; i = (i + 1) & mask {
			moved := s.table[i]
			s.table[i] = windowDistinctEntry{}
			slot := distinctSlot(s.table, moved.hash, moved.key)
			s.table[slot] = moved
			if numeric {
				s.members[moved.member] = slot
			}
		}
		s.count--
		s.keyBytes -= keySize
		a.ReleaseMetadata(keySize)
		return nil
	}
	if len(s.table) != 0 && s.table[slot].count > 0 {
		entry := &s.table[slot]
		if numeric {
			s.next[entry.last%len(s.next)] = row
			entry.last = row
		}
		entry.count++
		return nil
	}
	if uint64(s.count) == math.MaxUint32 {
		return moerr.NewInternalErrorNoCtx("agg fillArg: too many distinct arguments")
	}
	if s.count == len(s.table)/2 {
		if err := s.growTable(proc, a); err != nil {
			return err
		}
		slot = distinctSlot(s.table, hash, key)
	}
	if numeric {
		s.members, err = colexec.GrowAnalyticSlice(s.members, s.count+1, proc, a)
		if err != nil {
			return err
		}
		s.members[s.count] = slot
	}
	if err := a.ReserveMetadata(proc, uint64(len(key))); err != nil {
		return err
	}
	owned := make([]byte, len(key))
	copy(owned, key)
	s.keyBytes += uint64(len(owned))
	s.table[slot] = windowDistinctEntry{
		key: owned, hash: hash, count: 1, first: row, last: row, member: s.count,
	}
	s.count++
	return nil
}

func (s *slidingDistinct) growLinks(proc *process.Process, a *colexec.AnalyticAllocation,
	left, right, width int) error {
	if width <= len(s.next) {
		return nil
	}
	if len(s.next) <= math.MaxInt/2 {
		width = max(width, 2*len(s.next))
	}
	next, err := colexec.GrowAnalyticSlice([]int(nil), width, proc, a)
	if err != nil {
		return err
	}
	for row := left; row < right; row++ {
		if err = checkCanceled(proc, row-left); err != nil {
			a.ReleaseMetadata(colexec.AnalyticSliceBytes(next))
			return err
		}
		next[row%len(next)] = s.next[row%len(s.next)]
	}
	old := colexec.AnalyticSliceBytes(s.next)
	s.next = next
	a.ReleaseMetadata(old)
	return nil
}

func (ctr *container) snapshotSlidingDistinct(idx int, ap *Window, proc *process.Process) (*vector.Vector, error) {
	s := ctr.runningDistinct
	var err error
	s.reps, err = colexec.GrowAnalyticSlice(s.reps, s.count, proc, &ctr.allocation)
	if err != nil {
		return nil, err
	}
	for i, slot := range s.members {
		if err = checkCanceled(proc, i); err != nil {
			return nil, err
		}
		s.reps[i] = s.table[slot].first
	}
	// Equal keys may have different raw values (e.g. scaled FLOAT). Feed
	// the first live row of each key in original frame order to the same
	// DISTINCT executor used by the general path.
	slices.Sort(s.reps)
	exec, err := ctr.newAggregateExecutor(idx, ap, proc, 1)
	if err != nil {
		return nil, err
	}
	defer exec.Free()
	fill, err := aggexec.BindWindowFill(exec, ctr.aggVecs[idx].Vec)
	if err != nil {
		return nil, err
	}
	for i, row := range s.reps {
		if err = checkCanceled(proc, i); err != nil {
			return nil, err
		}
		if err = fill(0, row); err != nil {
			return nil, err
		}
	}
	vecs, err := aggexec.FlushWithContext(proc.Ctx, exec)
	if err != nil {
		return nil, err
	}
	return aggexec.MergeSplitResult(vecs)
}

func (ctr *container) processSlidingDistinctRange(idx int, ap *Window, proc *process.Process,
	outputStart, outputEnd int, frame *plan.FrameClause) (_ *vector.Vector, retErr error) {
	var result *vector.Vector
	defer func() {
		if retErr != nil {
			ctr.allocation.FreeVector(proc, result)
			ctr.freeSlidingDistinct(proc)
			ctr.freeRunningAgg()
		}
	}()
	if outputStart != ctr.runningNextRow {
		return nil, moerr.NewInternalErrorNoCtx("sliding DISTINCT window output is not sequential")
	}
	mp, err := ctr.allocation.MP(proc)
	if err != nil {
		return nil, err
	}
	vec := ctr.aggVecs[idx].Vec[0]
	if ctr.runningDistinct == nil {
		ctr.runningDistinct = &slidingDistinct{
			appendKey: bindSlidingDistinctKey(*vec.GetType()),
			seed:      maphash.MakeSeed(),
		}
	}
	s := ctr.runningDistinct
	numeric := ap.Aggs[idx].GetAggID() != aggexec.AggIdOfCountColumn
	n := ctr.bat.RowCount()
	start := 0
	if len(ctr.ps) > 0 {
		start = int(ctr.ps[ctr.runningPartition])
	}
	end := partitionEnd(ctr.ps, ctr.runningPartition, n)
	for row := outputStart; row < outputEnd; row++ {
		if err = checkCanceled(proc, row-outputStart); err != nil {
			return nil, err
		}
		if row == end {
			s.resetFrame(proc, &ctr.allocation)
			ctr.runningPartition++
			start, end = row, partitionEnd(ctr.ps, ctr.runningPartition, n)
			ctr.runningLeft, ctr.runningRight, ctr.runningPeerEnd = row, row, row
		}
		if frame.Type == plan.FrameClause_ROWS || row >= ctr.runningPeerEnd {
			left, right, err := ctr.buildInterval(proc, row, start, end, frame)
			if err != nil {
				return nil, err
			}
			left = min(max(left, start), end)
			right = max(left, min(right, end))
			if left < ctr.runningLeft || right < ctr.runningRight {
				// A non-monotonic contiguous interval cannot use edge deltas.
				s.resetFrame(proc, &ctr.allocation)
				ctr.runningLeft, ctr.runningRight = left, left
			}
			changed := left != ctr.runningLeft || right != ctr.runningRight
			if err = ctr.moveDistinctFrame(proc, vec, left, right, numeric); err != nil {
				return nil, err
			}
			if numeric && (changed || s.value == nil) {
				ctr.allocation.FreeVector(proc, s.value)
				s.value, err = ctr.snapshotSlidingDistinct(idx, ap, proc)
				if err != nil {
					return nil, err
				}
			}
			if frame.Type == plan.FrameClause_RANGE && len(ctr.os) > 0 {
				_, ctr.runningPeerEnd = buildPeerInterval(ctr.os, row, start, end)
			}
		}
		if result == nil {
			typ := types.T_int64.ToType()
			if numeric {
				typ = *s.value.GetType()
			}
			result = vector.NewVec(typ, mp)
			if err = result.PreExtend(outputEnd-outputStart, mp); err != nil {
				return nil, err
			}
		}
		if numeric {
			err = result.UnionOne(s.value, 0, mp)
		} else {
			err = vector.AppendFixed(result, int64(s.count), false, mp)
		}
		if err != nil {
			return nil, err
		}
	}
	ctr.runningNextRow = outputEnd
	if outputEnd == n {
		ctr.freeSlidingDistinct(proc)
		ctr.freeRunningAgg()
	}
	return result, nil
}

func (ctr *container) moveDistinctFrame(proc *process.Process, vec *vector.Vector, left, right int, numeric bool) error {
	s := ctr.runningDistinct
	a := &ctr.allocation
	// Only touch rows in the old or new interval. In particular, a gap
	// between successive non-overlapping frames never enters the table.
	for row := ctr.runningLeft; row < min(left, ctr.runningRight); row++ {
		if err := checkCanceled(proc, row-ctr.runningLeft); err != nil {
			return err
		}
		if err := s.changeRow(proc, a, vec, row, false, numeric); err != nil {
			return err
		}
	}
	if numeric {
		if err := s.growLinks(proc, a, left, ctr.runningRight, right-left); err != nil {
			return err
		}
	}
	addStart := max(ctr.runningRight, left)
	for row := addStart; row < right; row++ {
		if err := checkCanceled(proc, row-addStart); err != nil {
			return err
		}
		if err := s.changeRow(proc, a, vec, row, true, numeric); err != nil {
			return err
		}
	}
	ctr.runningLeft, ctr.runningRight = left, right
	return nil
}
