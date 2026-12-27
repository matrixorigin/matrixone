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

package table_scan

import (
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	collectSmallRows = 64                       // a batch of at most this many rows is collected
	collectRows      = colexec.DefaultBatchSize // never more rows in one batch
	collectBytes     = 8 << 20                  // hand on at this size, as the connector does
	collectShare     = 256                      // all scan threads together hold at most this fraction of the statement's memory limit
	collectMinShare  = 1 << 20                  // hold nothing if one thread's part of that is smaller
)

// collectState gathers the few rows that a selective scan keeps of each block
// into one batch, so the operators above run once for thousands of rows and not
// once per block.
type collectState struct {
	threads     uint64       // of this scan, at least 1
	allowed     bool         // the pipeline reads the whole scan before it returns a row
	pending     *batch.Batch // rows collected so far
	pendingMP   *mpool.MPool
	handed      bool // the last Call returned pending
	carry       bool // the scan's own batch goes out, or into pending, before the next read
	readerEnded bool
	collected   int64 // batches
	marks       []vector.AppendCheckpoint
	budget      memoryBudget // of the statement, nil before the first use
}

// memoryBudget tells how full the statement's memory and the CN's are.
type memoryBudget interface{ HalfMemoryFree() bool }

// SetMayHoldRows implements vm.RowHolder.
func (tableScan *TableScan) SetMayHoldRows(allowed bool) {
	tableScan.ctr.collect.allowed = allowed && tableScan.narrowRows() && colexec.CanRegroupRows(tableScan.FilterExprs) &&
		colexec.CanRegroupRows(tableScan.RuntimeFilterExprs) && colexec.CanRegroupRows(tableScan.ProjectList)
	tableScan.ctr.collect.threads = uint64(max(tableScan.GetMaxParallel(), 1))
}

// narrowRows reports whether a read needs little memory, whatever its rows are. The
// scan's own expressions, too, need little for them (CanRegroupRows). As rows are only
// held while much more than that is free, they cannot take what the next read needs.
func (tableScan *TableScan) narrowRows() bool {
	typs := make([]types.Type, len(tableScan.Types))
	for i, typ := range tableScan.Types {
		typs[i] = types.MustTypeFromPlan(typ)
	}
	return colexec.NarrowRows(typs)
}

// resumeCollect starts a Call. It returns a batch if one is left over from the
// last Call.
func (tableScan *TableScan) resumeCollect(proc *process.Process) (*batch.Batch, error) {
	c := &tableScan.ctr.collect
	if c.handed {
		c.handed = false
		if c.readerEnded {
			c.free() // the rest of the statement may need the memory
		} else {
			c.pending.CleanOnlyData()
		}
	}
	if !c.carry {
		return nil, nil
	}
	c.carry = false
	return tableScan.collectBatch(proc)
}

// collectBatch takes the scan's batch after all filters. It returns the batch
// to hand on, or nil to read on. Rows keep their order.
func (tableScan *TableScan) collectBatch(proc *process.Process) (*batch.Batch, error) {
	c, buf := &tableScan.ctr.collect, tableScan.ctr.buf
	// With GroupHaving, a shuffle above takes the keys of the dropped groups after
	// each batch, so no batch may stay here. Today a scan below a shuffle holds
	// nothing anyway; this keeps it safe if that changes.
	if !c.allowed || tableScan.ctr.msgReceiver != nil || tableScan.GroupHaving != nil {
		return buf, nil
	}
	mp, held := tableScan.mp(proc), 0
	if c.pending != nil {
		held = c.pending.RowCount()
	}
	rows := buf.RowCount()
	added := false
	if rows <= collectSmallRows && held+rows <= collectRows && c.fits(buf, held) && c.room(proc, mp, buf) {
		var err error
		if added, err = c.add(buf, mp); err != nil {
			return nil, err
		}
	}
	if !added {
		if held == 0 {
			return buf, nil
		}
		c.carry = true
		return c.hand(), nil
	}
	c.collected++
	if held+rows == collectRows || c.pending.Size() >= collectBytes {
		return c.hand(), nil
	}
	return nil, nil
}

// endCollect returns the last collected rows when the reader has ended.
func (c *collectState) endCollect() *batch.Batch {
	if c.pending == nil || c.pending.RowCount() == 0 {
		c.free()
		return nil
	}
	c.readerEnded = true
	return c.hand()
}

func (c *collectState) hand() *batch.Batch {
	c.handed = true
	return c.pending
}

// fits reports whether buf holds plain rows with the columns of pending. A
// column that only the scan's own filter reads may be empty, then it stays so.
func (c *collectState) fits(buf *batch.Batch, held int) bool {
	if buf.HasSelection() || len(buf.ExtraBuf()) != 0 || buf.Recursive != 0 || buf.ShuffleIDX != 0 {
		return false
	}
	for i, vec := range buf.Vecs {
		if vec == nil || vec.IsConst() || vec.IsDict() || vec.Length() != 0 && vec.Length() != buf.RowCount() {
			return false
		}
		if held > 0 && (vec.Length() == 0) != (c.pending.Vecs[i].Length() == 0) {
			return false
		}
		if c.pending != nil && *c.pending.Vecs[i].GetType() != *vec.GetType() {
			return false
		}
	}
	return true
}

// beforeRead keeps held rows from taking memory that the next read, or another
// operator of the statement, may need: a read that is refused memory fails the
// query and cannot be repeated. When memory gets short it returns the held rows,
// which go out before the read, and in the next Call it frees their memory.
func (c *collectState) beforeRead(proc *process.Process, mp *mpool.MPool) *batch.Batch {
	if c.pending == nil || c.room(proc, mp, nil) {
		return nil
	}
	if c.pending.RowCount() > 0 {
		return c.hand()
	}
	c.free()
	return nil
}

// room reports whether pending may exist with the rows of more added to it: at least
// half of the statement's memory limit and half of the CN's memory are free, and
// pending stays below this thread's part of a small share of the limit, also while it
// grows. Under a small limit nothing is held: operators such as runtime filters take
// what is free, so a query can be so close to its limit that a few KB more, or larger
// batches, make it fail.
func (c *collectState) room(proc *process.Process, mp *mpool.MPool, more *batch.Batch) bool {
	account := mp.ViewAccount()
	if account == nil {
		c.allowed = false // nothing would count the held rows
		return false
	}
	held, ok := c.sizeWith(more)
	if !ok {
		return false
	}
	snapshot := account.Snapshot()
	share := snapshot.Limit / (collectShare * c.threads)
	if share < collectMinShare {
		c.allowed = false
		return false
	}
	if held > share || snapshot.Used > snapshot.Limit/2 {
		return false
	}
	if c.budget == nil {
		budget, err := proc.GetExecutionAllocationBudget()
		if err != nil {
			return false
		}
		if c.budget, _ = budget.(memoryBudget); c.budget == nil {
			return false
		}
	}
	return c.budget.HalfMemoryFree()
}

// sizeWith returns the most memory that pending has while the rows of more are added:
// a buffer that grows exists twice for a moment.
func (c *collectState) sizeWith(more *batch.Batch) (size uint64, ok bool) {
	columns := 0
	if more != nil {
		columns = len(more.Vecs)
	} else if c.pending != nil {
		columns = len(c.pending.Vecs)
	}
	copied := collectRows / 8 // no null bitmap that has to grow is larger
	grown := func(used, capacity, added int) bool {
		if used+added <= capacity {
			return true
		}
		next, ok := mpool.GrowCapacity(int64(capacity), int64(used+added))
		if !ok {
			return false
		}
		size += uint64(next) - uint64(capacity)
		copied = max(copied, capacity)
		return true
	}
	for i := range columns {
		var data, area, dataCap, areaCap int
		if c.pending != nil {
			vec := c.pending.Vecs[i]
			data, dataCap = vec.Length()*vec.GetType().TypeSize(), cap(vec.GetData())
			area, areaCap = len(vec.GetArea()), cap(vec.GetArea())
			size += uint64(vec.Allocated())
		}
		if more == nil {
			continue
		}
		size += collectRows / 8 // its null bitmap
		vec := more.Vecs[i]
		if !grown(data, dataCap, vec.Length()*vec.GetType().TypeSize()) || !grown(area, areaCap, payload(vec)) {
			return 0, false
		}
	}
	return size + uint64(copied), true
}

// payload returns the bytes that add copies into the area of its own column: the
// strings of the rows of vec that are not stored in the row itself. The area of vec
// can hold more, as a filter leaves the strings of the rows it drops.
func payload(vec *vector.Vector) int {
	size := 0
	if vec.GetType().IsVarlen() && len(vec.GetArea()) > 0 {
		for row := range vec.Length() {
			size += int(vector.VarlenaPayloadSize(vec, row))
		}
	}
	return size
}

// add copies the rows of buf into pending. It reports false, with pending as it
// was, if there is no memory for them.
func (c *collectState) add(buf *batch.Batch, mp *mpool.MPool) (bool, error) {
	if c.pending == nil {
		c.pending, c.pendingMP = batch.NewWithSize(len(buf.Vecs)), mp
		for i, vec := range buf.Vecs {
			c.pending.Vecs[i] = vector.NewVec(*vec.GetType(), mp)
		}
	}
	marks := c.marks[:0]
	for _, vec := range c.pending.Vecs {
		marks = append(marks, vec.MakeAppendCheckpoint())
	}
	c.marks = marks
	for i, vec := range buf.Vecs {
		if vec.Length() == 0 {
			continue
		}
		if err := c.pending.Vecs[i].UnionBatch(vec, 0, vec.Length(), nil, c.pendingMP); err != nil {
			// The rows go out uncopied: take back what was added.
			for j := range i + 1 {
				if buf.Vecs[j].Length() == 0 {
					continue
				}
				if err := c.pending.Vecs[j].RollbackAppend(marks[j], buf.RowCount()); err != nil {
					return false, err
				}
			}
			return false, nil
		}
	}
	c.pending.SetRowCount(c.pending.RowCount() + buf.RowCount())
	return true, nil
}

func (c *collectState) reset() {
	if c.pending != nil {
		c.pending.CleanOnlyData()
	}
	c.budget = nil // the next execution has its own
	c.allowed, c.handed, c.carry, c.readerEnded, c.collected = false, false, false, false, 0
}

func (c *collectState) free() {
	if c.pending != nil {
		c.pending.Clean(c.pendingMP)
		c.pending = nil
	}
}
