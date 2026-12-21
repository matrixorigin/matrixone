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

package mergeorder

import (
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// noRun is a run without rows left. It loses to every other run.
const noRun = int32(-1)

// minCopiedChunk is the number of consecutive rows of one run that are copied
// as a range instead of being gathered row by row.
const minCopiedChunk = 8

// runMerger picks the rows of the container's resident sorted runs in order.
//
// It is a loser tree: leaf i is run i, inner node p holds the run that lost
// the match at p, and nodes[0] is the winner of all. Replacing the winner's
// row replays only the matches between its leaf and the root, one comparison
// for each level; a binary heap needs two.
//
// Picked rows are pending until flush copies them column by column.
type runMerger struct {
	ctr   *container
	nodes []int32
	alive int
	// second is the run whose row follows the winner's, or noRun when it is not
	// known. It stays the same for as long as the winner does.
	second int32

	pendingRuns [batchSizeCheckInterval]int32
	pendingRows [batchSizeCheckInterval]int64
	pending     int
	// pendingBytes is the size of the pending rows in the output. It is only
	// counted if mayFill: all rows together may exceed an output batch.
	pendingBytes int
	mayFill      bool
	sources      [batchSizeCheckInterval]*vector.Vector
}

func newRunMerger(ctr *container) *runMerger {
	m := &runMerger{ctr: ctr, nodes: make([]int32, max(1, len(ctr.batchList))), second: noRun}
	size := 0
	for _, bat := range ctr.batchList {
		if bat == nil {
			continue
		}
		m.alive++
		size += bat.Size()
		for _, vec := range bat.Vecs {
			// Size counts a string that these share only once.
			if vec.GetType().IsVarlen() && (vec.IsConst() || vec.IsDict()) {
				m.mayFill = true
			}
		}
	}
	m.mayFill = m.mayFill || size >= maxBatchSizeToSend
	m.nodes[0] = m.play(1)
	return m
}

// play fills the subtree at node p and returns its winner. Node p's children
// are 2p and 2p+1; from len(nodes) on they are the leaves.
func (m *runMerger) play(p int) int32 {
	if run := p - len(m.nodes); run >= 0 {
		if m.ctr.batchList[run] == nil {
			return noRun
		}
		return int32(run)
	}
	left, right := m.play(2*p), m.play(2*p+1)
	if m.before(right, left) {
		left, right = right, left
	}
	m.nodes[p] = right
	return left
}

// before reports whether the next row of run a sorts before that of run b.
func (m *runMerger) before(a, b int32) bool {
	if a == noRun || b == noRun {
		return a != noRun
	}
	ctr := m.ctr
	return ctr.compareInMemoryRows(int(a), ctr.indexList[a], int(b), ctr.indexList[b]) < 0
}

func (m *runMerger) winner() int {
	return int(m.nodes[0])
}

// replay finds the winner after the next row of run, the last winner, changed
// or run ended.
func (m *runMerger) replay(run int) {
	current := int32(run)
	if m.ctr.batchList[run] == nil {
		current = noRun
	} else if m.second != noRun && !m.before(m.second, current) {
		return
	}
	m.second = noRun
	for p := (run + len(m.nodes)) / 2; p > 0; p /= 2 {
		if m.before(m.nodes[p], current) {
			m.nodes[p], current = current, m.nodes[p]
		}
	}
	m.nodes[0] = current
}

// runnerUp returns the run whose row follows the winner's: it lost to the
// winner itself. At least two runs must have rows left.
func (m *runMerger) runnerUp() int {
	if m.second == noRun {
		for p := (m.winner() + len(m.nodes)) / 2; p > 0; p /= 2 {
			if m.before(m.nodes[p], m.second) {
				m.second = m.nodes[p]
			}
		}
	}
	return int(m.second)
}

// pick adds up to cnt of the next rows of run to the pending ones and returns
// how many it added. It stops when no more fit into the pending rows, or with
// the row that makes them at least room bytes.
func (m *runMerger) pick(run, cnt, room int) int {
	cnt = min(cnt, batchSizeCheckInterval-m.pending)
	start := m.ctr.indexList[run]
	for i := range cnt {
		m.pendingRuns[m.pending] = int32(run)
		m.pendingRows[m.pending] = start + int64(i)
		m.pending++
		if m.mayFill {
			m.pendingBytes += rowBytes(m.ctr.batchList[run], int(start)+i)
			if m.pendingBytes >= room {
				return i + 1
			}
		}
	}
	return cnt
}

// rowBytes returns what row adds to the Size of a batch it is copied to.
func rowBytes(bat *batch.Batch, row int) int {
	size := 0
	for _, vec := range bat.Vecs {
		typ := vec.GetType()
		size += typ.TypeSize()
		if typ.IsVarlen() && !vec.IsNull(uint64(row)) {
			if n := len(vec.GetBytesAt(row)); n > types.VarlenaInlineSize {
				size += n
			}
		}
	}
	return size
}

// flush appends the pending rows to out.
func (m *runMerger) flush(out *batch.Batch, mp *mpool.MPool) error {
	if m.pending == 0 {
		return nil
	}
	sources := m.sources[:m.pending]
	for col, vec := range out.Vecs {
		for i, run := range m.pendingRuns[:m.pending] {
			sources[i] = m.ctr.batchList[run].Vecs[col]
		}
		if err := vec.UnionRowsFrom(sources, m.pendingRows[:m.pending], mp); err != nil {
			return err
		}
	}
	m.pending = 0
	m.pendingBytes = 0
	return nil
}
