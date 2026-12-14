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

package aggexec

import (
	"context"
	"encoding/binary"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

// An ordered GROUP_CONCAT(DISTINCT) keeps each distinct entry, a value with
// its order-by fields, once. A value that comes with many order keys keeps
// them all, though Final writes it only where it first comes in the order.
// compact keeps just that first entry of each value, at a batch boundary once
// the saved state has doubled since the last compaction: the state stays
// within about twice what Final needs.

// groupConcatCompactMin is the saved size below which an ordered DISTINCT
// state is not compacted.
const groupConcatCompactMin = 1 << 20

// maybeCompact compacts an ordered DISTINCT state that has doubled.
func (g *groupConcat) maybeCompact(s *States) error {
	if g.unordered() || !g.distinctEntries() {
		return nil
	}
	if s.savedBytes() < max(g.compactMin, 2*g.compactedBytes) {
		return nil
	}
	if err := g.compact(s.Context(), s); err != nil {
		return err
	}
	g.compactedBytes = s.savedBytes()
	return nil
}

// groupConcatKept is an entry compact keeps: its group and tag, and where
// its bytes end in compact's buffer.
type groupConcatKept struct {
	group uint64
	tag   uint64
	end   int
}

// compact replaces the saved entries of every group with the first entry of
// each value in the ORDER BY order, as Final would pick them.
func (g *groupConcat) compact(ctx context.Context, s *States) (err error) {
	ae := s.ae
	var buf []byte
	var kept []groupConcatKept
	defer func() {
		freeAccounted(ae.mp, buf)
		freeAccounted(ae.mp, kept)
	}()
	for group := 0; group < ae.GetNumGroups(); group++ {
		chunk, row := s.Pos(uint64(group))
		if s.SavedRows(chunk, row) == 0 {
			continue
		}
		if buf, kept, err = g.keepFirstOfEachValue(ctx, s, chunk, row, uint64(group), buf, kept); err != nil {
			return err
		}
	}
	if err = s.clearSaved(); err != nil {
		return err
	}
	start := 0
	for _, k := range kept {
		if err = s.saveEntry(k.group, buf[start:k.end], k.tag); err != nil {
			return err
		}
		start = k.end
	}
	return nil
}

// keepFirstOfEachValue appends to buf and kept the entries of a group that
// Final would write.
func (g *groupConcat) keepFirstOfEachValue(
	ctx context.Context, s *States, chunk, row int, group uint64,
	buf []byte, kept []groupConcatKept,
) (_ []byte, _ []groupConcatKept, err error) {
	ae := s.ae
	entries, err := g.savedEntries(ctx, s, chunk, row)
	if err != nil {
		return buf, kept, err
	}
	defer mpool.FreeSlice(ae.mp, entries)
	selectors, orderVectors, err := g.sortEntries(ctx, entries)
	if err != nil {
		return buf, kept, err
	}
	defer mpool.FreeSlice(ae.mp, selectors)
	freeVectors(orderVectors, ae.mp)
	first, err := g.firstOfEachValue(entries, selectors)
	if err != nil {
		return buf, kept, err
	}
	for _, selector := range first {
		e := entries[selector]
		at := len(buf)
		if buf, err = growAccounted(ae, buf, at+4+len(e.concatPayload)+len(e.orderPayload)); err != nil {
			return buf, kept, err
		}
		appendGroupConcatBody(buf[at:at], e)
		n := len(kept)
		if kept, err = growAccounted(ae, kept, n+1); err != nil {
			return buf, kept, err
		}
		kept[n] = groupConcatKept{group: group, tag: e.sourceRow, end: len(buf)}
	}
	return buf, kept, nil
}

// appendGroupConcatBody appends an ordered entry after its source row: the
// length of the concatenated fields, those fields and the order-by fields.
func appendGroupConcatBody(dst []byte, e groupConcatEntry) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(e.concatPayload)))
	dst = append(dst, e.concatPayload...)
	return append(dst, e.orderPayload...)
}

// growAccounted returns s with length n, moving it to a larger accounted
// slice when its capacity is short.
func growAccounted[T any](ae *aggExec, s []T, n int) ([]T, error) {
	if n <= cap(s) {
		return s[:n], nil
	}
	next, err := makeAccountedScratch[T](ae.allocation, ae.mp, max(n, 2*cap(s)))
	if err != nil {
		return s, err
	}
	copy(next, s)
	freeAccounted(ae.mp, s)
	return next[:n], nil
}

func freeAccounted[T any](mp *mpool.MPool, s []T) {
	if cap(s) > 0 {
		mpool.FreeSlice(mp, s[:cap(s)])
	}
}
