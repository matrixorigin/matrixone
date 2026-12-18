// Copyright 2023 Matrix Origin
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

package logtailreplay

import (
	"bytes"
	"container/heap"
	"context"
	"fmt"
	"math"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/tidwall/btree"
)

type RowsIter interface {
	Next() bool
	Close() error
	Entry() *RowEntry
}

type rowsIter struct {
	prune        *rowPruner
	ts           types.TS
	iter         btree.IterG[*RowEntry]
	firstCalled  bool
	lastRowID    types.Rowid
	checkBlockID bool
	blockID      types.Blockid
	iterDeleted  bool
}

var _ RowsIter = new(rowsIter)

type rawReplayRowsIter struct {
	iter   btree.IterG[*RowEntry]
	curRow *RowEntry
}

var _ RowsIter = new(rawReplayRowsIter)

func (p *rawReplayRowsIter) Next() bool {
	if !p.iter.Next() {
		return false
	}
	p.curRow = p.iter.Item()
	return true
}

func (p *rawReplayRowsIter) Entry() *RowEntry {
	return p.curRow
}

func (p *rawReplayRowsIter) Close() error {
	p.iter.Release()
	return nil
}

// rowPruner only positions the physical cursor. rowsIter.Next retains sole
// ownership of visibility and version arbitration, including after a seek.
type rowPruner struct {
	ctx          context.Context
	ranges       *btree.BTreeG[*blockRangeSummary]
	pred         readutil.ReplayInt32Equal
	block        types.Blockid
	initialized  bool
	chunks       *[replayChunkCount]int32Range
	through      uint32
	unproductive int
	steps, seeks int
	pivot        RowEntry
	key          blockRangeSummary
}

func (p *PartitionState) NewPrunedRowsIter(ctx context.Context, ts types.TS, pred readutil.ReplayInt32Equal) *rowsIter {
	it := p.NewRowsIter(ts, nil, false)
	if p.blockRanges != nil && pred.Name != "" {
		it.prune = &rowPruner{ctx: ctx, ranges: p.blockRanges, pred: pred}
	}
	return it
}

// skipTo returns the inclusive last offset of a disjoint interval. For
// candidates cache its end so sequential rows need no more tree lookups.
func (r *rowPruner) skipTo(e *RowEntry) (uint32, bool) {
	offset := e.RowID.GetRowOffset()
	if !r.initialized || r.block != e.BlockID {
		r.initialized = true
		r.block = e.BlockID
		r.key.block = e.BlockID
		r.chunks = nil
		if s, ok := r.ranges.Get(&r.key); ok {
			for i, c := range s.cols {
				if c.seq != r.pred.Seq || c.name != r.pred.Name {
					continue
				}
				if c.bounds.excludes(r.pred.Value) {
					return math.MaxUint32, true
				}
				if s.chunks != nil {
					r.chunks = &s.chunks[i]
				}
				break
			}
		}
	} else if offset <= r.through {
		return 0, false
	}
	r.through = math.MaxUint32
	if chunk := offset / replayChunkRows; r.chunks != nil && chunk < uint32(len(r.chunks)) {
		r.through = (chunk+1)*replayChunkRows - 1
		if r.chunks[chunk].excludes(r.pred.Value) {
			return r.through, true
		}
	}
	r.unproductive++
	return 0, false
}

func (r *rowPruner) advance(iter *btree.IterG[*RowEntry]) bool {
	for {
		r.steps++
		if r.steps%256 == 1 && r.ctx.Err() != nil {
			return false
		}
		// Scattered keys can overlap every chunk. Stop probing this reader
		// after one full block's worth of consecutive unproductive intervals.
		if r.unproductive >= replayChunkCount {
			return true
		}
		e := iter.Item()
		end, skip := r.skipTo(e)
		if !skip {
			return true
		}
		r.unproductive = 0
		r.seeks++
		// Seek is inclusive. Use the last RowID with the oldest timestamp,
		// then consume any versions still at that offset (also MaxUint32).
		r.pivot.BlockID = e.BlockID
		r.pivot.RowID = types.NewRowid(&e.BlockID, end)
		if !iter.Seek(&r.pivot) {
			return false
		}
		for iter.Item().RowID == r.pivot.RowID {
			if !iter.Next() {
				return false
			}
		}
		// Inspect the seek landing itself, without another Next.
	}
}

func (p *rowsIter) Next() bool {
	for {
		if !p.firstCalled {
			if p.checkBlockID {
				if !p.iter.Seek(&RowEntry{
					BlockID: p.blockID,
				}) {
					return false
				}
			} else {
				if !p.iter.First() {
					return false
				}
			}
			p.firstCalled = true
		} else {
			if !p.iter.Next() {
				return false
			}
		}

		if p.prune != nil && !p.prune.advance(&p.iter) {
			return false
		}
		entry := p.iter.Item()

		if p.checkBlockID && entry.BlockID != p.blockID {
			// no more
			return false
		}
		if entry.Time.GT(&p.ts) {
			// not visible
			continue
		}
		if entry.RowID.EQ(&p.lastRowID) {
			// already met
			continue
		}
		if entry.Deleted != p.iterDeleted {
			// not wanted, skip to next row id
			p.lastRowID = entry.RowID
			continue
		}

		p.lastRowID = entry.RowID
		return true
	}
}

func (p *rowsIter) Entry() *RowEntry {
	return p.iter.Item()
}

func (p *rowsIter) Close() error {
	p.prune = nil
	p.iter.Release()
	return nil
}

type primaryKeyIter struct {
	ts     types.TS
	spec   PrimaryKeyMatchSpec
	iter   btree.IterG[*PrimaryIndexEntry]
	rows   *btree.BTreeG[*RowEntry]
	curRow *RowEntry

	specHint struct {
		isDelIter bool
	}
}

type PrimaryKeyMatchSpec struct {
	// Next() --> Move() --> moveInner()
	// the existence of Move is to avoid
	// the redundant comparison .
	Move      func(p *primaryKeyIter) bool
	Name      string
	moveInner func(p *primaryKeyIter) bool
}

type primaryKeyReplayIter struct {
	iter        btree.IterG[*PrimaryIndexEntry]
	rows        *btree.BTreeG[*RowEntry]
	key         []byte
	start       types.TS
	end         types.TS
	iterDeleted bool
	curRow      *RowEntry
	firstCalled bool
}

var _ RowsIter = new(primaryKeyReplayIter)

func (p *primaryKeyReplayIter) Next() bool {
	for {
		var ok bool
		if !p.firstCalled {
			p.firstCalled = true
			ok = p.iter.Seek(&PrimaryIndexEntry{
				Bytes:      p.key,
				Time:       p.end,
				RowEntryID: math.MaxInt64,
			})
		} else {
			ok = p.iter.Next()
		}
		if !ok {
			return false
		}

		entry := p.iter.Item()
		if !bytes.Equal(entry.Bytes, p.key) {
			return false
		}
		if entry.Time.GT(&p.end) {
			continue
		}
		if entry.Time.LT(&p.start) {
			return false
		}
		if entry.Deleted != p.iterDeleted {
			continue
		}

		row, ok := p.rows.Get(&RowEntry{
			ID:      entry.RowEntryID,
			BlockID: entry.BlockID,
			RowID:   entry.RowID,
			Time:    entry.Time,
		})
		if !ok {
			continue
		}
		p.curRow = row
		return true
	}
}

func (p *primaryKeyReplayIter) Entry() *RowEntry {
	return p.curRow
}

func (p *primaryKeyReplayIter) Close() error {
	p.iter.Release()
	return nil
}

func Exact(key []byte) PrimaryKeyMatchSpec {
	// if bytes and time matched, we hope scan from the first
	var pivot = PrimaryIndexEntry{
		RowEntryID: math.MaxInt64,
	}

	first := true
	finished := false
	spec := PrimaryKeyMatchSpec{
		Name: "Exact",
		moveInner: func(p *primaryKeyIter) bool {
			if finished {
				return false
			}
			var ok bool
			if first {
				first = false

				pivot.Bytes = key
				pivot.Time = p.ts

				if ok = p.iter.Seek(&pivot); !ok {
					return false
				}

			} else {
				ok = p.iter.Next()
				if !ok {
					return false
				}
			}
			return true
		},
	}

	spec.Move = func(p *primaryKeyIter) bool {
		var ok bool
		for {
			ok = spec.moveInner(p)
			if !ok {
				return false
			}

			item := p.iter.Item()
			if !bytes.Equal(item.Bytes, key) {
				finished = true
				return false
			}
			if p.specHint.isDelIter != item.Deleted {
				continue
			}

			// Transferred deletes can precede the current insertion without a
			// fixed count limit. For a unique PK, only the newest insertion at
			// or before ts can be live; isPKItemValid still checks its RowID's
			// visibility. Older insertions cannot become live again if it was
			// deleted. Delete iterators must keep visiting all physical RowIDs.
			finished = !p.specHint.isDelIter
			return true
		}
	}

	return spec
}

func Prefix(prefix []byte) PrimaryKeyMatchSpec {

	// if bytes and time matched, we hope scan from the first
	var pivot = PrimaryIndexEntry{
		RowEntryID: math.MaxInt64,
	}

	first := true
	spec := PrimaryKeyMatchSpec{
		Name: "Prefix",
		moveInner: func(p *primaryKeyIter) bool {
			var ok bool
			if first {
				first = false

				pivot.Bytes = prefix
				pivot.Time = p.ts

				ok = p.iter.Seek(&pivot)
			} else {
				ok = p.iter.Next()
			}

			if !ok {
				return false
			}

			return true
		},
	}

	spec.Move = func(p *primaryKeyIter) bool {
		var ok bool
		for {
			if ok = spec.moveInner(p); !ok {
				return false
			}

			item := p.iter.Item()
			// Both insertions and tombstones share the same ordered key range.
			if !bytes.HasPrefix(item.Bytes, prefix) {
				return false
			}
			if item.Deleted == p.specHint.isDelIter {
				return true
			}
		}
	}

	return spec
}

func MinMax(min []byte, max []byte) PrimaryKeyMatchSpec {
	return PrimaryKeyMatchSpec{}
}

// ExactNonUnique matches every index entry whose key bytes equal the given
// value. Cluster keys are nonunique: unlike Exact, which stops after a bounded
// number of moves to exploit primary-key uniqueness, this spec visits all
// entries sharing the value so no duplicate cluster key is lost.
func ExactNonUnique(key []byte) PrimaryKeyMatchSpec {
	// if bytes and time matched, we hope scan from the first
	var pivot = PrimaryIndexEntry{
		RowEntryID: math.MaxInt64,
	}

	first := true
	spec := PrimaryKeyMatchSpec{
		Name: "ExactNonUnique",
		moveInner: func(p *primaryKeyIter) bool {
			var ok bool
			if first {
				first = false

				pivot.Bytes = key
				pivot.Time = p.ts

				ok = p.iter.Seek(&pivot)
			} else {
				ok = p.iter.Next()
			}

			return ok
		},
	}

	spec.Move = func(p *primaryKeyIter) bool {
		var ok bool
		for {
			if ok = spec.moveInner(p); !ok {
				return false
			}

			if p.specHint.isDelIter != p.iter.Item().Deleted {
				continue
			}

			return bytes.Equal(p.iter.Item().Bytes, key)
		}
	}

	return spec
}

// fullKeySuccessor returns the smallest byte string strictly greater than
// key: appending one zero byte, since no string lies between key and
// key||0x00.
func fullKeySuccessor(key []byte) []byte {
	out := make([]byte, 0, len(key)+1)
	out = append(out, key...)
	return append(out, 0x00)
}

// prefixSuccessor returns a byte string that sorts after every string
// carrying prefix as a prefix and before any string whose prefix-long head
// is greater: increment the last non-0xFF byte and truncate after it. ok is
// false when prefix is all 0xFF, where no bound below the remaining keys
// exists.
func prefixSuccessor(prefix []byte) ([]byte, bool) {
	out := make([]byte, len(prefix))
	copy(out, prefix)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != 0xFF {
			out[i]++
			return out[:i+1], true
		}
	}
	return nil, false
}

// seekPastKeyRun seeks the iterator to the first entry whose key is at or
// after successor, jumping over an entire run of equal or prefix-equal
// lower-bound entries with one counted seek instead of a linear walk. The
// pivot keeps the snapshot timestamp so entries committed after ts stay
// skipped, matching the initial seek's convention.
func seekPastKeyRun(p *primaryKeyIter, successor []byte) bool {
	pivot := PrimaryIndexEntry{
		Bytes:      successor,
		Time:       p.ts,
		RowEntryID: math.MaxInt64,
	}
	return p.iter.Seek(&pivot)
}

func BetweenKind(lb, ub []byte, kind int) PrimaryKeyMatchSpec {
	// 0: [,]
	// 1: (,]
	// 2: [,)
	// 3: (,)
	// 4: prefix between [,]
	// 5: prefix between (,]
	// 6: prefix between [,)
	// 7: prefix between (,)
	var validCheck func(bb []byte) bool
	var seek2First func(p *primaryKeyIter) bool
	switch kind {
	case 0:
		validCheck = func(bb []byte) bool {
			return bytes.Compare(bb, ub) <= 0
		}
		seek2First = func(p *primaryKeyIter) bool { return true }
	case 1:
		validCheck = func(bb []byte) bool { return bytes.Compare(bb, ub) <= 0 }
		seek2First = func(p *primaryKeyIter) bool { return seekPastKeyRun(p, fullKeySuccessor(lb)) }
	case 2:
		validCheck = func(bb []byte) bool { return bytes.Compare(bb, ub) < 0 }
		seek2First = func(p *primaryKeyIter) bool { return true }
	case 3:
		validCheck = func(bb []byte) bool { return bytes.Compare(bb, ub) < 0 }
		seek2First = func(p *primaryKeyIter) bool { return seekPastKeyRun(p, fullKeySuccessor(lb)) }
	case 4:
		validCheck = func(bb []byte) bool { return types.PrefixCompare(bb, ub) <= 0 }
		seek2First = func(p *primaryKeyIter) bool { return true }
	case 5:
		validCheck = func(bb []byte) bool { return types.PrefixCompare(bb, ub) <= 0 }
		seek2First = func(p *primaryKeyIter) bool {
			if len(lb) == 0 {
				return false
			}
			succ, ok := prefixSuccessor(lb)
			if !ok {
				// An all-0xFF prefix excludes everything that can follow.
				return false
			}
			return seekPastKeyRun(p, succ)
		}
	case 6:
		validCheck = func(bb []byte) bool { return types.PrefixCompare(bb, ub) < 0 }
		seek2First = func(p *primaryKeyIter) bool { return true }
	case 7:
		validCheck = func(bb []byte) bool { return types.PrefixCompare(bb, ub) < 0 }
		seek2First = func(p *primaryKeyIter) bool {
			if len(lb) == 0 {
				return false
			}
			succ, ok := prefixSuccessor(lb)
			if !ok {
				// An all-0xFF prefix excludes everything that can follow.
				return false
			}
			return seekPastKeyRun(p, succ)
		}
	default:
		logutil.Infof("between kind missed: kind: %d, lb=%v, ub=%v\n", kind, lb, ub)
		validCheck = func(bb []byte) bool { return true }
		seek2First = func(p *primaryKeyIter) bool { return true }
	}

	// if bytes and time matched, we hope scan from the first
	var pivot = PrimaryIndexEntry{
		RowEntryID: math.MaxInt64,
	}

	first := true
	spec := PrimaryKeyMatchSpec{
		Name: "Between Kind",
		moveInner: func(p *primaryKeyIter) bool {
			var ok bool
			if first {
				first = false

				pivot.Bytes = lb
				pivot.Time = p.ts

				if ok = p.iter.Seek(&pivot); ok {
					ok = seek2First(p)
				}
			} else {
				ok = p.iter.Next()
			}

			if !ok {
				return false
			}

			return true
		},
	}

	spec.Move = func(p *primaryKeyIter) bool {
		var ok bool
		for {
			if ok = spec.moveInner(p); !ok {
				return false
			}

			item := p.iter.Item()
			if !validCheck(item.Bytes) {
				return false
			}
			if p.specHint.isDelIter != item.Deleted {
				continue
			}
			return true
		}
	}

	return spec
}

type phase int

const (
	scan phase = 0
	seek phase = 1
)

func LessKind(ub []byte, closed bool) PrimaryKeyMatchSpec {
	first := true
	return PrimaryKeyMatchSpec{
		Move: func(p *primaryKeyIter) bool {
			var ok bool
			if first {
				first = false
				ok = p.iter.First()
				return ok
			}

			ok = p.iter.Next()
			if !ok {
				return false
			}

			if closed {
				return bytes.Compare(p.iter.Item().Bytes, ub) <= 0
			}

			return bytes.Compare(p.iter.Item().Bytes, ub) < 0
		},
	}
}

func GreatKind(lb []byte, closed bool) PrimaryKeyMatchSpec {
	// a > x
	// a >= x
	first := true
	return PrimaryKeyMatchSpec{
		Move: func(p *primaryKeyIter) bool {
			var ok bool
			if first {
				first = false
				ok = p.iter.Seek(&PrimaryIndexEntry{
					Bytes: lb,
					Time:  p.ts,
					// if bytes and time matched, we hope scan from the first
					RowEntryID: math.MaxInt64,
				})

				for ok && !closed && bytes.Equal(p.iter.Item().Bytes, lb) {
					ok = p.iter.Next()
				}
				return ok
			}

			return p.iter.Next()
		},
	}
}

func InKind(encodes [][]byte, kind int) PrimaryKeyMatchSpec {
	var encoded []byte

	idx := 0
	vecLen := len(encodes)
	currentPhase := seek

	var match func(key, ee []byte) bool
	if kind == function.PREFIX_IN {
		match = bytes.HasPrefix
	} else {
		match = bytes.Equal
	}

	var prev []byte = nil
	updateEncoded := func() bool {
		if idx == 0 && idx < vecLen {
			prev = encodes[idx]
			encoded = encodes[idx]
			idx++
			return true
		}

		for idx < vecLen && match(encodes[idx], prev) {
			idx++
		}

		if idx >= vecLen {
			return false
		}

		// not match
		prev = encodes[idx]
		encoded = encodes[idx]
		idx++
		return true
	}

	// if bytes and time matched, we hope scan from the first
	var pivot = PrimaryIndexEntry{
		RowEntryID: math.MaxInt64,
	}

	spec := PrimaryKeyMatchSpec{
		Name: "InKind",
		moveInner: func(p *primaryKeyIter) (ret bool) {
			// TODO: optimize the case where len(encodes) >> the primary index size, refer to the UT TestPrefixIn
			for {
				switch currentPhase {
				case seek:
					if !updateEncoded() {
						// out of vec
						return false
					}

					pivot.Bytes = encoded
					pivot.Time = p.ts

					if !p.iter.Seek(&pivot) {
						return false
					}
					if match(p.iter.Item().Bytes, encoded) {
						currentPhase = scan
						return true
					}

				case scan:
					if !p.iter.Next() {
						return false
					}
					if match(p.iter.Item().Bytes, encoded) {
						return true
					}
					p.iter.Prev()
					currentPhase = seek
				}
			}
		},
	}

	spec.Move = func(p *primaryKeyIter) bool {
		var ok bool
		for {
			if ok = spec.moveInner(p); !ok {
				return false
			}

			if p.specHint.isDelIter != p.iter.Item().Deleted {
				continue
			}

			return true
		}
	}

	return spec
}

var _ RowsIter = new(primaryKeyIter)

func (p *primaryKeyIter) isPKItemValid(pkItem PrimaryIndexEntry) bool {
	iter := p.rows.Iter()
	defer iter.Release()

	var pivot = &RowEntry{
		Time:    p.ts,
		BlockID: pkItem.BlockID,
		RowID:   pkItem.RowID,
	}

	// for 1000*10 items:
	// Seek() ≈ 10x compare(pk bytes) ≈ 10x Next()
	for ok := iter.Seek(pivot); ok; ok = iter.Next() {
		row := iter.Item()

		if !row.RowID.EQ(&pkItem.RowID) {
			break
		}

		if p.specHint.isDelIter && !row.Deleted {
			// pick up deletes, should test each item
			continue

		} else if !p.specHint.isDelIter && row.Deleted {
			// pick up inserts, quick break if found this item deleted already
			break
		}

		if row.ID == pkItem.RowEntryID {
			p.curRow = row
			return true
		}

		return false
	}

	return false
}

func (p *primaryKeyIter) Next() bool {
	for {
		if !p.spec.Move(p) {
			return false
		}

		entry := p.iter.Item()

		if p.isPKItemValid(*entry) {
			return true
		}
	}
}

func (p *primaryKeyIter) Entry() *RowEntry {
	return p.curRow
}

func (p *primaryKeyIter) Close() error {
	p.iter.Release()
	return nil
}

type primaryKeyDelIter struct {
	primaryKeyIter
	bid types.Blockid
}

var _ RowsIter = new(primaryKeyDelIter)

func (p *primaryKeyDelIter) Next() bool {
	for {
		if !p.spec.Move(&p.primaryKeyIter) {
			return false
		}

		entry := p.iter.Item()

		if entry.BlockID.Compare(&p.bid) != 0 {
			continue
		}

		if p.isPKItemValid(*entry) {
			return true
		}
	}
}

func (p *PartitionState) NewRowsIter(ts types.TS, blockID *types.Blockid, iterDeleted bool) *rowsIter {
	iter := p.rows.Iter()
	ret := &rowsIter{
		ts:          ts,
		iter:        iter,
		iterDeleted: iterDeleted,
	}
	if blockID != nil {
		ret.checkBlockID = true
		ret.blockID = *blockID
	}
	return ret
}

func (p *PartitionState) NewRawReplayRowsIter() RowsIter {
	return &rawReplayRowsIter{iter: p.rows.Iter()}
}

func (p *PartitionState) NewExactPrimaryKeyReplayIter(
	start, end types.TS,
	key []byte,
	iterDeleted bool,
) RowsIter {
	return &primaryKeyReplayIter{
		iter:        p.rowPrimaryKeyIndex.Iter(),
		rows:        p.rows,
		key:         key,
		start:       start,
		end:         end,
		iterDeleted: iterDeleted,
	}
}

func buildSpec(op int, keys [][]byte) PrimaryKeyMatchSpec {
	switch op {
	case function.EQUAL:
		return Exact(keys[0])

	case function.PREFIX_EQ:
		return Prefix(keys[0])

	case function.IN, function.PREFIX_IN:
		// // may be it's better to iterate rows instead.
		// if len(f.packed) > 128 {
		// 	return
		// }
		//spec = logtailreplay.InKind(f.packed, f.Op)
		return InKind(keys, op)

	case function.LESS_EQUAL, function.LESS_THAN:
		return LessKind(keys[0], op == function.LESS_EQUAL)

	case function.GREAT_EQUAL, function.GREAT_THAN:
		return GreatKind(keys[0], op == function.GREAT_EQUAL)

	case function.BETWEEN, readutil.RangeLeftOpen,
		readutil.RangeRightOpen, readutil.RangeBothOpen, function.PREFIX_BETWEEN,
		readutil.PrefixRangeLeftOpen, readutil.PrefixRangeRightOpen, readutil.PrefixRangeBothOpen:
		var kind int
		switch op {
		case function.BETWEEN:
			kind = 0
		case readutil.RangeLeftOpen:
			kind = 1
		case readutil.RangeRightOpen:
			kind = 2
		case readutil.RangeBothOpen:
			kind = 3
		case function.PREFIX_BETWEEN:
			kind = 4
		case readutil.PrefixRangeLeftOpen:
			kind = 5
		case readutil.PrefixRangeRightOpen:
			kind = 6
		case readutil.PrefixRangeBothOpen:
			kind = 7
		}

		return BetweenKind(keys[0], keys[1], kind)
	}

	panic(fmt.Sprintf("build spec failed, %v, %v", op, keys))
}

func (p *PartitionState) NewPrimaryKeyIter(
	ts types.TS,
	op int,
	keys [][]byte,
) *primaryKeyIter {
	index := p.rowPrimaryKeyIndex
	return &primaryKeyIter{
		ts:   ts,
		spec: buildSpec(op, keys),
		iter: index.Iter(),
		rows: p.rows,
	}
}

type primaryKeyIterHeap struct {
	children []primaryKeyOrderedIter
	indexes  []int
}

func (h primaryKeyIterHeap) Len() int {
	return len(h.indexes)
}

func (h primaryKeyIterHeap) Less(i, j int) bool {
	left := h.children[h.indexes[i]].currentIndexEntry()
	right := h.children[h.indexes[j]].currentIndexEntry()
	return left.Less(right)
}

func (h primaryKeyIterHeap) Swap(i, j int) {
	h.indexes[i], h.indexes[j] = h.indexes[j], h.indexes[i]
}

func (h *primaryKeyIterHeap) Push(value any) {
	h.indexes = append(h.indexes, value.(int))
}

func (h *primaryKeyIterHeap) Pop() any {
	last := len(h.indexes) - 1
	value := h.indexes[last]
	h.indexes = h.indexes[:last]
	return value
}

type primaryKeyUnionIter struct {
	heap        primaryKeyIterHeap
	initialized bool
	closed      bool
	curRow      *RowEntry
	last        PrimaryIndexEntry
	hasLast     bool
}

var _ RowsIter = new(primaryKeyUnionIter)

type primaryKeyOrderedIter interface {
	RowsIter
	currentIndexEntry() *PrimaryIndexEntry
}

func (p *primaryKeyIter) currentIndexEntry() *PrimaryIndexEntry {
	return p.iter.Item()
}

func samePrimaryIndexEntry(left, right *PrimaryIndexEntry) bool {
	return left.RowEntryID == right.RowEntryID &&
		left.Time.Compare(&right.Time) == 0 &&
		bytes.Equal(left.Bytes, right.Bytes)
}

func (p *primaryKeyUnionIter) Next() bool {
	if p.closed {
		return false
	}
	if !p.initialized {
		p.initialized = true
		for idx := range p.heap.children {
			if p.heap.children[idx].Next() {
				heap.Push(&p.heap, idx)
			}
		}
	}

	for p.heap.Len() > 0 {
		idx := heap.Pop(&p.heap).(int)
		child := p.heap.children[idx]
		entry := *child.currentIndexEntry()
		row := child.Entry()
		if child.Next() {
			heap.Push(&p.heap, idx)
		}

		if p.hasLast && samePrimaryIndexEntry(&entry, &p.last) {
			continue
		}
		p.last = entry
		p.hasLast = true
		p.curRow = row
		return true
	}

	return false
}

func (p *primaryKeyUnionIter) Entry() *RowEntry {
	return p.curRow
}

func (p *primaryKeyUnionIter) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	var firstErr error
	for idx := range p.heap.children {
		if err := p.heap.children[idx].Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	p.heap.children = nil
	p.heap.indexes = nil
	return firstErr
}

func (p *PartitionState) NewPrimaryKeyIterWithFilters(
	ts types.TS,
	filters []readutil.MemPKFilterSpec,
) RowsIter {
	if len(filters) == 1 {
		return p.NewPrimaryKeyIter(ts, filters[0].Op, filters[0].Keys)
	}

	children := make([]primaryKeyOrderedIter, 0, len(filters))
	for idx := range filters {
		children = append(children, p.NewPrimaryKeyIter(ts, filters[idx].Op, filters[idx].Keys))
	}
	return &primaryKeyUnionIter{
		heap: primaryKeyIterHeap{children: children},
	}
}

func (p *PartitionState) NewPrimaryKeyDelIterWithFilters(
	ts *types.TS,
	bid *types.Blockid,
	filters []readutil.MemPKFilterSpec,
) RowsIter {
	if len(filters) == 1 {
		return p.NewPrimaryKeyDelIter(ts, bid, filters[0].Op, filters[0].Keys)
	}

	children := make([]primaryKeyOrderedIter, 0, len(filters))
	for idx := range filters {
		children = append(children, p.NewPrimaryKeyDelIter(ts, bid, filters[idx].Op, filters[idx].Keys))
	}
	return &primaryKeyUnionIter{
		heap: primaryKeyIterHeap{children: children},
	}
}

func (p *PartitionState) NewPrimaryKeyDelIter(
	ts *types.TS,
	bid *types.Blockid,
	op int,
	keys [][]byte,
) *primaryKeyDelIter {
	index := p.rowPrimaryKeyIndex
	delIter := &primaryKeyDelIter{
		primaryKeyIter: primaryKeyIter{
			ts:   *ts,
			spec: buildSpec(op, keys),
			iter: index.Iter(),
			rows: p.rows,
		},
		bid: *bid,
	}

	delIter.specHint.isDelIter = true
	return delIter
}

// buildClusterSpec is buildSpec for the nonunique cluster-key index: primary-key
// equality scans the full value; an exclusive lower bound seeks past its
// duplicate run. Other operators reuse the shared primary-key spec.
func buildClusterSpec(op int, keys [][]byte) PrimaryKeyMatchSpec {
	if op == function.EQUAL {
		return ExactNonUnique(keys[0])
	}
	if op == function.GREAT_THAN {
		return GreatKind(fullKeySuccessor(keys[0]), true)
	}
	return buildSpec(op, keys)
}

// NewClusterKeyIter returns an iterator over the partition state's cluster-key
// index. Matching candidates are validated against the authoritative rows tree
// at ts through the same isPKItemValid used by the primary-key iterator, so
// visibility (deletes, MVCC versions, future commits) is decided by row
// identity rather than by the index entry.
//
// The caller is responsible for having verified the index covers the queried
// schema; NewClusterKeyIterWithFilters is the guarded production entry.
func (p *PartitionState) NewClusterKeyIter(
	ts types.TS,
	op int,
	keys [][]byte,
) *primaryKeyIter {
	index := p.rowClusterIndex
	return &primaryKeyIter{
		ts:   ts,
		spec: buildClusterSpec(op, keys),
		iter: index.Iter(),
		rows: p.rows,
	}
}

// ClusterIndexReadyFor reports whether cluster-key pruning is sound for a
// query on the given compound column name: the index must be complete and
// built under the same name. A rename or reorder of the cluster parts, or any
// unindexed retained version, makes it false.
func (p *PartitionState) ClusterIndexReadyFor(key readutil.ClusterKeyDescriptor) bool {
	return p.rowClusterIndex != nil && !p.clusterIndexDisabled && p.clusterKey.SameSchema(key)
}

// NewClusterKeyIterWithFilters is the guarded cluster-key read entry shared by
// both committed in-memory datasources. When the index cannot prove complete
// coverage of the queried compound column it fails open to the general row
// iteration, so no committed version can be missed; only the pruning is lost.
func (p *PartitionState) NewClusterKeyIterWithFilters(
	ts types.TS,
	key readutil.ClusterKeyDescriptor,
	filters []readutil.MemPKFilterSpec,
) RowsIter {
	if !p.ClusterIndexReadyFor(key) || !p.clusterCandidatesSelective(filters) {
		return p.NewRowsIter(ts, nil, false)
	}

	return p.newClusterKeyIterWithFilters(ts, filters)
}

// clusterCandidatesSelective is only a cost hint. Probe retained index entries
// without row visibility lookups, stopping before a broad query pays N log R.
func (p *PartitionState) clusterCandidatesSelective(filters []readutil.MemPKFilterSpec) bool {
	budget := max(4, p.rows.Len()/64)
	if len(filters) == 0 || len(filters) > budget {
		return false
	}
	keys := 0
	for _, filter := range filters {
		keys += len(filter.Keys)
		if keys > 2*budget {
			return false
		}
	}
	for _, filter := range filters {
		probe := primaryKeyIter{ts: types.MaxTs(), iter: p.rowClusterIndex.Iter()}
		spec := buildClusterSpec(filter.Op, filter.Keys)
		for budget > 0 && spec.Move(&probe) {
			budget--
		}
		probe.iter.Release()
		if budget == 0 {
			return false
		}
	}
	return true
}

func (p *PartitionState) newClusterKeyIterWithFilters(ts types.TS, filters []readutil.MemPKFilterSpec) RowsIter {
	if len(filters) == 1 {
		return p.NewClusterKeyIter(ts, filters[0].Op, filters[0].Keys)
	}

	children := make([]primaryKeyOrderedIter, 0, len(filters))
	for idx := range filters {
		children = append(children, p.NewClusterKeyIter(ts, filters[idx].Op, filters[idx].Keys))
	}
	return &primaryKeyUnionIter{
		heap: primaryKeyIterHeap{children: children},
	}
}
