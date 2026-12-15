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
	"bufio"
	"container/heap"
	"context"
	"encoding/binary"
	"io"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mosort "github.com/matrixorigin/matrixone/pkg/sort"
)

// An ordered GROUP_CONCAT that spills writes each group's entries, sorted, as
// a run of a temporary file: each entry a big-endian uint32 length and the
// entry (appendGroupConcatEntry). A group's runs merge at Final; once a group
// has groupConcatMergeFanIn runs of a level they merge into one of the next.

type groupConcatSpillRun struct {
	start int64
	end   int64
	pos   int64
	level int64
}

type groupConcatRunHeap struct {
	runs      []int
	vectors   []*vector.Vector
	desc      []bool
	nullsLast []bool
}

func (h groupConcatRunHeap) Len() int { return len(h.runs) }
func (h groupConcatRunHeap) Less(i, j int) bool {
	left, right := int64(h.runs[i]), int64(h.runs[j])
	pair := [2]int64{left, right}
	mosort.SortByVectors(pair[:], h.vectors, h.desc, h.nullsLast)
	if pair[0] != left {
		return false
	}
	reversed := [2]int64{right, left}
	mosort.SortByVectors(reversed[:], h.vectors, h.desc, h.nullsLast)
	if reversed[0] == right {
		return left < right
	}
	return true
}
func (h groupConcatRunHeap) Swap(i, j int) { h.runs[i], h.runs[j] = h.runs[j], h.runs[i] }
func (h *groupConcatRunHeap) Push(value any) {
	h.runs = append(h.runs, value.(int))
}
func (h *groupConcatRunHeap) Pop() any {
	last := len(h.runs) - 1
	value := h.runs[last]
	h.runs = h.runs[:last]
	return value
}

// spillOrderedState writes every group's saved entries as a run, and clears
// them.
func (g *groupConcat) spillOrderedState(ctx context.Context) error {
	if g.h0SpillFile == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	s := g.s
	groups := s.ae.GetNumGroups()
	for len(g.orderedSpillRuns) < groups {
		g.orderedSpillRuns = append(g.orderedSpillRuns, nil)
	}
	for group := 0; group < groups; group++ {
		chunk, row := s.Pos(uint64(group))
		if s.SavedRows(chunk, row) == 0 {
			continue
		}
		entries, err := g.savedEntries(ctx, s, chunk, row)
		if err != nil {
			return err
		}
		err = g.writeOrderedRun(ctx, group, entries)
		if err == nil {
			err = g.compactSpillRunsIncrementally(ctx, group)
		}
		mpool.FreeSlice(s.ae.mp, entries)
		if err != nil {
			return err
		}
	}
	g.compactedBytes = 0
	return s.clearSaved()
}

func (g *groupConcat) writeOrderedRun(ctx context.Context, group int, entries []groupConcatEntry) error {
	mp := g.s.ae.mp
	selectors, vectors, err := g.sortEntries(ctx, entries)
	if err != nil {
		return err
	}
	defer mpool.FreeSlice(mp, selectors)
	defer freeVectors(vectors, mp)

	if g.h0SpillData == nil {
		if g.h0SpillData, err = g.h0SpillFile(); err != nil {
			return err
		}
	}
	file := g.h0SpillData
	start, err := file.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	writer := bufio.NewWriterSize(file, 64*1024)
	var payload []byte
	for _, selector := range selectors {
		if err = context.Cause(ctx); err != nil {
			return err
		}
		payload = appendGroupConcatEntry(payload[:0], entries[selector])
		if err = writeGroupConcatRunEntry(writer, payload); err != nil {
			return err
		}
	}
	if err = writer.Flush(); err != nil {
		return err
	}
	end, err := file.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	g.orderedSpillRuns[group] = append(g.orderedSpillRuns[group], groupConcatSpillRun{
		start: start, end: end, pos: start,
	})
	if g.h0SpillReport != nil {
		g.h0SpillReport(end-start, int64(len(entries)), g.s.ae.Size()+g.Size())
	}
	return nil
}

func writeGroupConcatRunEntry(w io.Writer, payload []byte) error {
	var size [4]byte
	binary.BigEndian.PutUint32(size[:], uint32(len(payload)))
	if _, err := w.Write(size[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

func (g *groupConcat) readRunEntry(run *groupConcatSpillRun) (*groupConcatEntry, error) {
	if run.pos >= run.end {
		return nil, nil
	}
	file := g.h0SpillData
	var size [4]byte
	if n, err := file.ReadAt(size[:], run.pos); err != nil {
		if n != 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	run.pos += int64(len(size))
	payloadSize := int(binary.BigEndian.Uint32(size[:]))
	if int64(payloadSize) > run.end-run.pos {
		return nil, moerr.NewInternalErrorNoCtx("invalid group_concat spill run")
	}
	payload := make([]byte, payloadSize)
	if _, err := file.ReadAt(payload, run.pos); err != nil {
		return nil, err
	}
	run.pos += int64(payloadSize)
	e, err := g.decodeEntry(payload)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

// runMerge walks a set of runs in the ORDER BY order.
type runMerge struct {
	g      *groupConcat
	ctx    context.Context
	runs   []groupConcatSpillRun
	heads  []*groupConcatEntry
	active []groupConcatEntry
	heap   *groupConcatRunHeap
	// replaced counts the order-by bytes of the heads read since the head
	// vectors were last rebuilt: a vector keeps the bytes it replaces.
	replaced int
}

func (g *groupConcat) newRunMerge(ctx context.Context, source []groupConcatSpillRun) (*runMerge, error) {
	m := &runMerge{
		g:      g,
		ctx:    ctx,
		runs:   slices.Clone(source),
		heads:  make([]*groupConcatEntry, len(source)),
		active: make([]groupConcatEntry, len(source)),
	}
	for i := range m.runs {
		m.runs[i].pos = m.runs[i].start
		entry, err := g.readRunEntry(&m.runs[i])
		if err != nil {
			return nil, err
		}
		if entry == nil {
			return nil, moerr.NewInternalErrorNoCtx("empty group_concat spill run")
		}
		m.heads[i], m.active[i] = entry, *entry
	}
	vectors, err := g.restoreOrderVectors(ctx, m.active)
	if err != nil {
		return nil, err
	}
	m.heap = &groupConcatRunHeap{
		runs:      make([]int, len(m.runs)),
		vectors:   vectors,
		desc:      g.orderDesc,
		nullsLast: g.orderNullsLast,
	}
	for i := range m.heap.runs {
		m.heap.runs[i] = i
	}
	heap.Init(m.heap)
	return m, nil
}

func (m *runMerge) free() {
	freeVectors(m.heap.vectors, m.g.s.ae.mp)
}

// next returns the next entry, or nil at the end.
func (m *runMerge) next() (*groupConcatEntry, error) {
	if m.heap.Len() == 0 {
		return nil, nil
	}
	if err := context.Cause(m.ctx); err != nil {
		return nil, err
	}
	run := heap.Pop(m.heap).(int)
	entry := m.heads[run]
	head, err := m.g.readRunEntry(&m.runs[run])
	if err != nil {
		return nil, err
	}
	m.heads[run] = head
	if head != nil {
		m.active[run] = *head
		if err = m.g.setOrderVectorRow(m.heap.vectors, m.g.orderTypes(), run, head.orderPayload); err != nil {
			return nil, err
		}
		m.replaced += len(head.orderPayload)
		heap.Push(m.heap, run)
	}
	if m.replaced >= int(groupConcatMaxH0RunSize) {
		refreshed, err := m.g.restoreOrderVectors(m.ctx, m.active)
		if err != nil {
			return nil, err
		}
		freeVectors(m.heap.vectors, m.g.s.ae.mp)
		m.heap.vectors = refreshed
		heap.Init(m.heap)
		m.replaced = 0
	}
	return entry, nil
}

// flushSpilledGroup writes a spilled group's entries; under DISTINCT each
// value once.
func (g *groupConcat) flushSpilledGroup(ctx context.Context, group int, o *groupConcatOutput) error {
	if err := g.compactSpillRuns(ctx, group); err != nil {
		return err
	}
	m, err := g.newRunMerge(ctx, g.orderedSpillRuns[group])
	if err != nil {
		return err
	}
	defer m.free()
	var seen map[string]struct{}
	if g.s.Distinct() {
		seen = make(map[string]struct{})
	}
	for {
		entry, err := m.next()
		if err != nil || entry == nil {
			return err
		}
		if seen != nil {
			if _, ok := seen[string(entry.concatPayload)]; ok {
				continue
			}
			seen[string(entry.concatPayload)] = struct{}{}
		}
		if more, err := o.add(entry.concatPayload, entry.sourceRow); err != nil || !more {
			return err
		}
	}
}

func (g *groupConcat) compactSpillRuns(ctx context.Context, group int) error {
	runs := g.orderedSpillRuns[group]
	for len(runs) > groupConcatMergeFanIn {
		compacted := make([]groupConcatSpillRun, 0,
			(len(runs)+groupConcatMergeFanIn-1)/groupConcatMergeFanIn)
		for start := 0; start < len(runs); start += groupConcatMergeFanIn {
			end := min(start+groupConcatMergeFanIn, len(runs))
			if end-start == 1 {
				compacted = append(compacted, runs[start])
				continue
			}
			merged, err := g.mergeSpillRuns(ctx, runs[start:end])
			if err != nil {
				return err
			}
			compacted = append(compacted, merged)
		}
		runs = compacted
	}
	g.orderedSpillRuns[group] = runs
	return nil
}

func (g *groupConcat) compactSpillRunsIncrementally(ctx context.Context, group int) error {
	runs := g.orderedSpillRuns[group]
	for len(runs) >= groupConcatMergeFanIn {
		start := len(runs) - groupConcatMergeFanIn
		level := runs[start].level
		sameLevel := true
		for i := start + 1; i < len(runs); i++ {
			if runs[i].level != level {
				sameLevel = false
				break
			}
		}
		if !sameLevel {
			break
		}
		merged, err := g.mergeSpillRuns(ctx, runs[start:])
		if err != nil {
			return err
		}
		merged.level = level + 1
		runs = append(runs[:start], merged)
	}
	g.orderedSpillRuns[group] = runs
	return nil
}

func (g *groupConcat) mergeSpillRuns(ctx context.Context, source []groupConcatSpillRun) (groupConcatSpillRun, error) {
	m, err := g.newRunMerge(ctx, source)
	if err != nil {
		return groupConcatSpillRun{}, err
	}
	defer m.free()
	start, err := g.h0SpillData.Seek(0, io.SeekEnd)
	if err != nil {
		return groupConcatSpillRun{}, err
	}
	writer := bufio.NewWriterSize(g.h0SpillData, 64*1024)
	var payload []byte
	var rows int64
	for {
		entry, err := m.next()
		if err != nil {
			return groupConcatSpillRun{}, err
		}
		if entry == nil {
			break
		}
		payload = appendGroupConcatEntry(payload[:0], *entry)
		if err = writeGroupConcatRunEntry(writer, payload); err != nil {
			return groupConcatSpillRun{}, err
		}
		rows++
	}
	if err = writer.Flush(); err != nil {
		return groupConcatSpillRun{}, err
	}
	end, err := g.h0SpillData.Seek(0, io.SeekCurrent)
	if err != nil {
		return groupConcatSpillRun{}, err
	}
	if g.h0SpillReport != nil {
		g.h0SpillReport(end-start, rows, g.s.ae.Size()+g.Size())
	}
	return groupConcatSpillRun{start: start, end: end, pos: start}, nil
}
