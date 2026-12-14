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
	"bytes"
	"context"
	"slices"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mosort "github.com/matrixorigin/matrixone/pkg/sort"
)

// groupConcatBuffer is the result of one group: an accounted buffer under an
// allocation account, else a slice.
type groupConcatBuffer interface {
	Write([]byte) (int, error)
	Len() int
	Bytes() []byte
	Resize(int) error
	Reset()
}

type sliceGroupConcatBuffer struct{ data []byte }

func (b *sliceGroupConcatBuffer) Write(p []byte) (int, error) {
	b.data = append(b.data, p...)
	return len(p), nil
}
func (b *sliceGroupConcatBuffer) Len() int      { return len(b.data) }
func (b *sliceGroupConcatBuffer) Bytes() []byte { return b.data }
func (b *sliceGroupConcatBuffer) Reset()        { b.data = b.data[:0] }
func (b *sliceGroupConcatBuffer) Resize(n int) error {
	b.data = b.data[:n]
	return nil
}

// groupConcatWriter writes a group's result, at most maxLen bytes of it. It
// reports discarded bytes as written, so fmt-based encoders keep SQL
// truncation instead of failing with io.ErrShortWrite.
type groupConcatWriter struct {
	buffer       groupConcatBuffer
	maxLen       uint64
	binaryResult bool
	truncated    bool
}

func (w *groupConcatWriter) Write(value []byte) (int, error) {
	written := len(value)
	if written == 0 || w.truncated {
		return written, nil
	}
	length := uint64(w.buffer.Len())
	if length >= w.maxLen {
		w.truncated = true
		return written, nil
	}
	remaining := w.maxLen - length
	if uint64(len(value)) > remaining {
		value = value[:int(remaining)]
		w.truncated = true
	}
	if _, err := w.buffer.Write(value); err != nil {
		return 0, err
	}
	if w.truncated && !w.binaryResult {
		validLength := w.buffer.Len()
		for validLength > 0 && !utf8.Valid(w.buffer.Bytes()[:validLength]) {
			validLength--
		}
		if err := w.buffer.Resize(validLength); err != nil {
			return 0, err
		}
	}
	return written, nil
}

// groupConcatOutput writes the entries of one group, numbering the
// truncation warning of the one that is cut.
type groupConcatOutput struct {
	g       *groupConcat
	w       groupConcatWriter
	first   bool
	lastRow uint64
}

func (g *groupConcat) newOutput(buffer groupConcatBuffer) *groupConcatOutput {
	buffer.Reset()
	return &groupConcatOutput{
		g:     g,
		first: true,
		w: groupConcatWriter{
			buffer:       buffer,
			maxLen:       g.maxLen,
			binaryResult: groupConcatResultIsBinary(g.def.Result),
		},
	}
}

// add writes an entry's concatenated fields; it returns false once the
// result is cut.
func (o *groupConcatOutput) add(concatPayload []byte, sourceRow uint64) (bool, error) {
	g := o.g
	row := g.warningRowForSource(sourceRow)
	if !o.first {
		before := o.w.buffer.Len()
		if _, err := o.w.Write(g.separator); err != nil {
			return false, err
		}
		if o.w.truncated {
			g.recordSeparatorTruncation(row, o.lastRow, before, o.w.buffer.Len())
			return false, nil
		}
	}
	o.first = false
	before := o.w.buffer.Len()
	args := g.def.Args
	if err := payloadFieldIterator(concatPayload, g.concatArgCnt,
		func(i int, isNull bool, data []byte) error {
			if isNull || o.w.truncated {
				return nil
			}
			return writeGroupConcatData(&o.w, args[i], data, g.timeZone)
		}); err != nil {
		return false, err
	}
	if o.w.truncated {
		g.recordPayloadTruncation(row, o.lastRow, before, o.w.buffer.Len())
		return false, nil
	}
	rememberGroupConcatPayloadRow(&o.lastRow, row, before, o.w.buffer.Len())
	return true, nil
}

func (g *groupConcat) final(s *States, chunk int, out *vector.Vector) (err error) {
	if chunk == 0 {
		// A Flush is one result generation: its warnings replace any earlier
		// ones, and a failed one leaves none.
		g.clearTruncationWarnings()
		g.warningRowCount = 0
		g.flushGroups = s.ae.GetNumGroups()
	}
	defer func() {
		if err != nil {
			g.clearTruncationWarnings()
		}
	}()
	ae := s.ae
	var buffer groupConcatBuffer = &sliceGroupConcatBuffer{}
	if ae.allocation != nil {
		accounted, err := ae.allocation.newArgumentBuffer(ae.mp)
		if err != nil {
			return err
		}
		defer accounted.Free()
		buffer = accounted
	}
	ctx := s.Context()
	if err = context.Cause(ctx); err != nil {
		return err
	}
	for row := 0; row < s.Rows(chunk); row++ {
		if row&1023 == 1023 {
			if err = context.Cause(ctx); err != nil {
				return err
			}
		}
		group := chunk*AggBatchSize + row
		spilled := group < len(g.orderedSpillRuns) && len(g.orderedSpillRuns[group]) > 0
		if !spilled && s.SavedRows(chunk, row) == 0 {
			if err = vector.AppendNull(out, ae.mp); err != nil {
				return err
			}
			continue
		}
		o := g.newOutput(buffer)
		switch {
		case spilled:
			err = g.flushSpilledGroup(ctx, group, o)
		case g.unordered():
			err = g.flushInInputOrder(s, chunk, row, o)
		default:
			err = g.flushOrdered(ctx, s, chunk, row, o)
		}
		if err != nil {
			return err
		}
		if err = vector.AppendBytes(out, buffer.Bytes(), false, ae.mp); err != nil {
			return err
		}
	}
	return nil
}

func (g *groupConcat) flushInInputOrder(s *States, chunk, row int, o *groupConcatOutput) error {
	distinct := g.distinctEntries()
	return s.EachSavedTagged(chunk, row, func(entry []byte, tag uint64) error {
		if o.w.truncated {
			return nil
		}
		e := groupConcatEntry{concatPayload: entry, sourceRow: tag}
		if !distinct {
			var err error
			if e, err = g.decodeEntry(entry); err != nil {
				return err
			}
		}
		_, err := o.add(e.concatPayload, e.sourceRow)
		return err
	})
}

// savedEntries decodes the entries of a group, in arrival order.
func (g *groupConcat) savedEntries(ctx context.Context, s *States, chunk, row int) ([]groupConcatEntry, error) {
	n := s.SavedRows(chunk, row)
	entries, err := makeAccountedScratch[groupConcatEntry](s.ae.allocation, s.ae.mp, n)
	if err != nil {
		return nil, err
	}
	i := 0
	err = s.EachSaved(chunk, row, func(entry []byte) error {
		if i&1023 == 0 {
			if err := context.Cause(ctx); err != nil {
				return err
			}
		}
		if i == n {
			return mpool.ErrAllocationAccountInvariant
		}
		e, err := g.decodeEntry(entry)
		entries[i] = e
		i++
		return err
	})
	if err == nil && i != n {
		err = mpool.ErrAllocationAccountInvariant
	}
	if err != nil {
		mpool.FreeSlice(s.ae.mp, entries)
		return nil, err
	}
	return entries, nil
}

// flushOrdered writes a group's entries in the ORDER BY order; under DISTINCT
// each value once, where it first comes in that order.
func (g *groupConcat) flushOrdered(ctx context.Context, s *States, chunk, row int, o *groupConcatOutput) error {
	entries, err := g.savedEntries(ctx, s, chunk, row)
	if err != nil {
		return err
	}
	defer mpool.FreeSlice(s.ae.mp, entries)
	selectors, orderVectors, err := g.sortEntries(ctx, entries)
	if err != nil {
		return err
	}
	defer mpool.FreeSlice(s.ae.mp, selectors)
	defer freeVectors(orderVectors, s.ae.mp)
	if s.Distinct() {
		if selectors, err = g.firstOfEachValue(entries, selectors); err != nil {
			return err
		}
	}
	for i, selector := range selectors {
		if i&1023 == 0 {
			if err := context.Cause(ctx); err != nil {
				return err
			}
		}
		e := entries[selector]
		if more, err := o.add(e.concatPayload, e.sourceRow); err != nil || !more {
			return err
		}
	}
	return nil
}

type groupConcatRank struct {
	entry int64
	rank  int64
}

// firstOfEachValue keeps, of the sorted selectors, the first of each
// concatenated value.
func (g *groupConcat) firstOfEachValue(entries []groupConcatEntry, selectors []int64) ([]int64, error) {
	ae := g.s.ae
	ranks, err := makeAccountedScratch[groupConcatRank](ae.allocation, ae.mp, len(selectors))
	if err != nil {
		return nil, err
	}
	defer mpool.FreeSlice(ae.mp, ranks)
	for rank, entry := range selectors {
		ranks[rank] = groupConcatRank{entry: entry, rank: int64(rank)}
	}
	slices.SortFunc(ranks, func(left, right groupConcatRank) int {
		if cmp := bytes.Compare(entries[left.entry].concatPayload, entries[right.entry].concatPayload); cmp != 0 {
			return cmp
		}
		return int(left.rank - right.rank)
	})
	kept := 0
	for _, candidate := range ranks {
		if kept > 0 && bytes.Equal(entries[ranks[kept-1].entry].concatPayload,
			entries[candidate.entry].concatPayload) {
			continue
		}
		ranks[kept] = candidate
		kept++
	}
	slices.SortFunc(ranks[:kept], func(left, right groupConcatRank) int {
		return int(left.rank - right.rank)
	})
	for i := 0; i < kept; i++ {
		selectors[i] = ranks[i].entry
	}
	return selectors[:kept], nil
}

// sortEntries returns the entries' order: selectors into entries, sorted by
// the order-by fields, and the vectors of those fields.
func (g *groupConcat) sortEntries(ctx context.Context, entries []groupConcatEntry) ([]int64, []*vector.Vector, error) {
	ae := g.s.ae
	orderVectors, err := g.restoreOrderVectors(ctx, entries)
	if err != nil {
		return nil, nil, err
	}
	selectors, err := makeAccountedScratch[int64](ae.allocation, ae.mp, len(entries))
	if err != nil {
		freeVectors(orderVectors, ae.mp)
		return nil, nil, err
	}
	for i := range selectors {
		selectors[i] = int64(i)
	}
	mosort.SortByVectors(selectors, orderVectors, g.orderDesc, g.orderNullsLast)
	return selectors, orderVectors, nil
}

func freeVectors(vectors []*vector.Vector, mp *mpool.MPool) {
	for _, vec := range vectors {
		if vec != nil {
			vec.Free(mp)
		}
	}
}

// restoreOrderVectors builds a vector of each order-by field of the entries.
func (g *groupConcat) restoreOrderVectors(ctx context.Context, entries []groupConcatEntry) (_ []*vector.Vector, err error) {
	ae := g.s.ae
	orderTypes := g.orderTypes()
	orderVectors := make([]*vector.Vector, len(orderTypes))
	defer func() {
		if err != nil {
			freeVectors(orderVectors, ae.mp)
		}
	}()
	for i, typ := range orderTypes {
		if orderVectors[i], err = ae.allocation.newVector(typ, ae.mp); err != nil {
			return nil, err
		}
		if err = orderVectors[i].PreExtend(len(entries), ae.mp); err != nil {
			return nil, err
		}
		orderVectors[i].SetLength(len(entries))
	}
	for row := range entries {
		if row&1023 == 0 {
			if err = context.Cause(ctx); err != nil {
				return nil, err
			}
		}
		if err = g.setOrderVectorRow(orderVectors, orderTypes, row, entries[row].orderPayload); err != nil {
			return nil, err
		}
	}
	return orderVectors, nil
}

func (g *groupConcat) setOrderVectorRow(orderVectors []*vector.Vector, orderTypes []types.Type, row int, payload []byte) error {
	mp := g.s.ae.mp
	return payloadFieldIterator(payload, len(orderTypes),
		func(column int, isNull bool, data []byte) error {
			vec := orderVectors[column]
			vec.GetNulls().Del(uint64(row))
			if isNull {
				if err := vec.PreExtendNulls(vec.Length(), mp); err != nil {
					return err
				}
				vec.GetNulls().Add(uint64(row))
				return nil
			}
			typ := orderTypes[column]
			if !typ.IsVarlen() && len(data) != typ.TypeSize() {
				return moerr.NewInternalErrorNoCtx("invalid group_concat order payload field size")
			}
			return vec.SetRawBytesAt(row, data, mp)
		})
}
