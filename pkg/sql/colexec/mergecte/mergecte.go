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

package mergecte

import (
	"bytes"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "merge_cte"

func (mergeCTE *MergeCTE) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": merge cte ")
}

func (mergeCTE *MergeCTE) OpType() vm.OpType {
	return vm.MergeCTE
}

func (mergeCTE *MergeCTE) Prepare(proc *process.Process) error {
	if mergeCTE.OpAnalyzer == nil {
		mergeCTE.OpAnalyzer = process.NewAnalyzer(mergeCTE.GetIdx(), mergeCTE.IsFirst, mergeCTE.IsLast, "merge cte")
	} else {
		mergeCTE.OpAnalyzer.Reset()
	}

	mergeCTE.ctr.curNodeCnt = int32(mergeCTE.NodeCnt)
	mergeCTE.ctr.status = sendInitial
	mergeCTE.ctr.dedupKeys = mergeCTE.DedupKeys
	// A prepared statement can run with a different limit on every EXECUTE.
	// Suppressing a repeated key could hide a whole round (and its error).
	if FirstVisitEnabled(proc, mergeCTE.FirstVisitBound) {
		mergeCTE.ctr.dedupKeys = mergeCTE.FirstVisitKeys
	}
	if err := mergeCTE.ctr.bindMemory(proc); err != nil {
		return err
	}
	mergeCTE.ctr.distinct = mergeCTE.Distinct
	if mergeCTE.Workers > 0 && mergeCTE.ctr.dedupWorkers == 0 {
		mergeCTE.ctr.dedupWorkers = mergeCTE.Workers
	}
	return nil
}

// FirstVisitEnabled checks the current execution's limit for both the
// coordinator's MIN projection and its recursive producer.
func FirstVisitEnabled(proc *process.Process, bound int64) bool {
	return bound > 0 && bound <= int64(recursionLimit(proc))
}

func recursionLimit(proc *process.Process) int {
	if resolve := proc.GetResolveVariableFunc(); resolve != nil {
		if val, err := resolve("cte_max_recursion_depth", true, false); err == nil {
			if v, ok := val.(int64); ok {
				return int(v)
			}
		}
	}
	return moDefaultRecursionMax
}

// checkRecursionDepth counts a round that added rows against
// cte_max_recursion_depth.
//
// A search the planner generates, which deduplicates on DedupKeys, is not
// limited: no SQL syntax sets the keys, and the generated searches end by
// themselves, since their keys only take values of table columns and a bounded
// phase. A row may also stand for no vertex, such as the end of an edge to a
// vertex that does not exist, and a round of such rows alone is no level of
// the search. cte_max_memory_bytes and cancellation, which every call of a
// child checks, still stop a long search.
func (mergeCTE *MergeCTE) checkRecursionDepth(proc *process.Process) error {
	if len(mergeCTE.DedupKeys) > 0 {
		return nil
	}
	nextLevel := mergeCTE.ctr.recursiveLevel + 1
	if nextLevel > recursionLimit(proc) {
		return moerr.NewCheckRecursiveLevel(proc.Ctx)
	}
	mergeCTE.ctr.recursiveLevel = nextLevel
	return nil
}

func (mergeCTE *MergeCTE) Call(proc *process.Process) (vm.CallResult, error) {
	if err, isCanceled := vm.CancelCheck(proc); isCanceled {
		return vm.CancelResult, err
	}
	analyzer := mergeCTE.OpAnalyzer

	result := vm.NewCallResult()
	var err error
	ctr := &mergeCTE.ctr

	switch ctr.status {
	case sendInitial:
		// A batch without new rows is not sent.
		for len(ctr.bats) == 0 && ctr.status == sendInitial {
			result, err = vm.ChildrenCall(mergeCTE.GetChildren(0), proc, analyzer)
			if err != nil {
				result.Status = vm.ExecStop
				return result, err
			}

			if result.Status == vm.ExecYield {
				return result, nil
			}
			if result.Batch == nil {
				if cancelErr, isCanceled := vm.CancelCheck(proc); isCanceled {
					result.Status = vm.ExecStop
					return result, cancelErr
				}
				ctr.status = sendLastTag
			} else if _, err = ctr.addBatch(proc, analyzer, result.Batch); err != nil {
				result.Status = vm.ExecStop
				return result, err
			}
		}

		fallthrough
	case sendLastTag:
		if mergeCTE.ctr.status == sendLastTag {
			mergeCTE.ctr.status = sendRecursive
			recursiveBatch, err := ctr.cacheRecursiveBatch(proc)
			if err != nil {
				result.Status = vm.ExecStop
				return result, err
			}
			if len(mergeCTE.ctr.bats) == 0 {
				mergeCTE.ctr.bats = append(mergeCTE.ctr.bats, recursiveBatch)
			} else {
				mergeCTE.ctr.bats[0] = recursiveBatch
			}
		}
	case sendRecursive:
		for !mergeCTE.ctr.last {
			result, err = vm.ChildrenCall(mergeCTE.GetChildren(1), proc, analyzer)
			if err != nil {
				result.Status = vm.ExecStop
				return result, err
			}
			if result.Status == vm.ExecYield {
				return result, nil
			}
			if result.Batch == nil {
				if cancelErr, isCanceled := vm.CancelCheck(proc); isCanceled {
					result.Status = vm.ExecStop
					return result, cancelErr
				}
				result.Status = vm.ExecStop
				return result, nil
			}

			if result.Batch.Last() {
				mergeCTE.ctr.curNodeCnt--
				if mergeCTE.ctr.curNodeCnt == 0 {
					mergeCTE.ctr.last = true
					mergeCTE.ctr.curNodeCnt = int32(mergeCTE.NodeCnt)
					hasRecursiveRows := mergeCTE.ctr.hasRecursiveRows
					mergeCTE.ctr.hasRecursiveRows = false
					if hasRecursiveRows {
						if err = mergeCTE.checkRecursionDepth(proc); err != nil {
							result.Status = vm.ExecStop
							return result, err
						}
					}
					if _, err = ctr.addBatch(proc, analyzer, result.Batch); err != nil {
						result.Status = vm.ExecStop
						return result, err
					}
					break
				}
			} else {
				added, err := ctr.addBatch(proc, analyzer, result.Batch)
				if err != nil {
					result.Status = vm.ExecStop
					return result, err
				}
				mergeCTE.ctr.hasRecursiveRows = mergeCTE.ctr.hasRecursiveRows || added
			}

		}
	}

	mergeCTE.ctr.buf = mergeCTE.ctr.bats[0]
	mergeCTE.ctr.bats = mergeCTE.ctr.bats[1:]
	if mergeCTE.ctr.buf.Last() {
		mergeCTE.ctr.last = false
	}

	result.Batch = mergeCTE.ctr.buf
	result.Status = vm.ExecHasMore
	return result, nil
}

// addBatch queues the rows of src to be sent, and reports whether it had any.
// With Distinct these are the rows not seen before. A step over a dense graph
// finds few of them in each batch, so they are collected in full batches.
func (ctr *container) addBatch(proc *process.Process, analyzer process.Analyzer, src *batch.Batch) (bool, error) {
	var insertedRows *bitmap.Bitmap
	if ctr.distinct && !src.Last() && !src.IsEmpty() {
		var err error
		if insertedRows, err = ctr.filterInsertedRows(proc, src, analyzer); err != nil {
			return false, err
		}
		count := insertedRows.Count()
		if count == 0 {
			return false, nil
		}
		if ctr.lastQueuedFits(count) {
			index := ctr.i - 1
			err := ctr.memory.AppendRows(proc, analyzer, ctr.freeBats, index, src, insertedRows)
			// An append that failed after it began has emptied the slot.
			if err != nil && ctr.freeBats[index] != nil && ctr.releaseKeys() {
				err = ctr.memory.AppendRows(proc, analyzer, ctr.freeBats, index, src, insertedRows)
			}
			return true, err
		}
	}
	appBat, err := ctr.cacheBatch(proc, analyzer, src, insertedRows)
	if err != nil {
		return false, err
	}
	ctr.bats = append(ctr.bats, appBat)
	return appBat.RowCount() > 0, nil
}

// lastQueuedFits reports whether the last cached batch is still to be sent and
// has room for count more rows.
func (ctr *container) lastQueuedFits(count int) bool {
	if len(ctr.bats) == 0 {
		return false
	}
	last := ctr.bats[len(ctr.bats)-1]
	return !last.Last() && last == ctr.freeBats[ctr.i-1] && last.RowCount()+count <= colexec.DefaultBatchSize
}

// cacheBatch copies the selected rows of src, or all of them, to the next slot.
func (ctr *container) cacheBatch(
	proc *process.Process,
	analyzer process.Analyzer,
	src *batch.Batch,
	insertedRows *bitmap.Bitmap,
) (*batch.Batch, error) {
	if ctr.i == len(ctr.freeBats) {
		if err := ctr.admitCachedBatch(proc, len(src.Vecs)); err != nil {
			return nil, err
		}
	}

	var appBat *batch.Batch
	err := ctr.retryReleased(func() (err error) {
		appBat, err = ctr.memory.CacheBatch(proc, analyzer, &ctr.freeBats, ctr.i, src, insertedRows)
		return err
	})
	if err != nil {
		return nil, err
	}
	ctr.i++
	return appBat, nil
}

// initHashTable creates the set for rows of the given columns. Integers are
// not encoded as strings: one integer has a table of integers, two start as a
// bit matrix, several are packed in the states of the table of strings.
func (ctr *container) initHashTable(proc *process.Process, vecs []*vector.Vector) error {
	var keys keySet
	var err error
	switch {
	case len(vecs) == 1 && isIntegerKey(vecs[0].GetType().Oid):
		keys, err = newIntKeys(proc, ctr)
	case useBitMatrix(vecs) && ctr.roomForBitMatrix(proc):
		keys, err = newBitMatrix(proc, ctr, vecs)
	case usePackedKeys(vecs):
		keys, err = newPackedKeys(proc, ctr)
	default:
		keys, err = newRowKeys(proc, ctr)
	}
	if err != nil {
		return err
	}
	ctr.keys = keys
	return nil
}

// newStringTable returns a function that creates tables of 192-bit states,
// charged to the operator.
func (ctr *container) newStringTable(proc *process.Process) func() (stateTable[[3]uint64], error) {
	return func() (stateTable[[3]uint64], error) {
		table, err := ctr.allocation.NewHashTable(proc)
		if err != nil {
			return nil, err
		}
		return stringTable{table}, nil
	}
}

// newScratch returns the allocator of buffers that grow with the batches.
func (ctr *container) newScratch(proc *process.Process) scratch {
	return scratch{mp: proc.Mp(), allocation: &ctr.allocation}
}

// newIntTable returns a function that creates tables of 64-bit states,
// charged to the operator.
func (ctr *container) newIntTable(proc *process.Process) func() (stateTable[uint64], error) {
	return func() (stateTable[uint64], error) {
		table, err := ctr.allocation.NewIntHashTable(proc)
		if err != nil {
			return nil, err
		}
		return intTable{table}, nil
	}
}

// isIntegerKey reports whether equal values of a type are equal integers of at
// most 8 bytes.
func isIntegerKey(oid types.T) bool {
	// typeswitch:partial all other types use the table for any row
	switch oid {
	case types.T_bool,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_date, types.T_time, types.T_datetime, types.T_timestamp:
		return true
	}
	return false
}

func (ctr *container) filterInsertedRows(
	proc *process.Process,
	src *batch.Batch,
	analyzer process.Analyzer,
) (*bitmap.Bitmap, error) {
	count := src.RowCount()
	keyVecs := src.Vecs
	if len(ctr.dedupKeys) > 0 {
		keyVecs = ctr.keyVecs[:0]
		for _, pos := range ctr.dedupKeys {
			if pos < 0 || int(pos) >= len(src.Vecs) {
				return nil, moerr.NewInternalErrorf(proc.Ctx,
					"recursive CTE dedup key %d is outside a row of %d columns", pos, len(src.Vecs))
			}
			keyVecs = append(keyVecs, src.Vecs[pos])
		}
		ctr.keyVecs = keyVecs
		defer clear(keyVecs)
	}
	if err := ctr.insertedRows.InitWithSize(int64(count), proc.Mp()); err != nil {
		return nil, err
	}
	if ctr.keys == nil {
		if err := ctr.initHashTable(proc, keyVecs); err != nil {
			return nil, err
		}
	}
	// All rows at once, so that the work of a batch can be split.
	if err := ctr.keys.insert(keyVecs, 0, count, &ctr.insertedRows); err != nil {
		return nil, err
	}
	if size := ctr.keys.size(); size > ctr.keysPeak {
		analyzer.Alloc(size - ctr.keysPeak)
		ctr.keysPeak = size
	}
	return &ctr.insertedRows, nil
}

func (ctr *container) cacheRecursiveBatch(proc *process.Process) (*batch.Batch, error) {
	if ctr.i == len(ctr.freeBats) {
		if err := ctr.admitCachedBatch(proc, 1); err != nil {
			return nil, err
		}
	}
	var cached *batch.Batch
	if ctr.i < len(ctr.freeBats) {
		cached = ctr.freeBats[ctr.i]
	}
	b, err := makeRecursiveBatch(proc)
	if err != nil {
		return nil, err
	}
	replacement, err := ctr.memory.BeginReplacement(proc.Ctx, cached, b)
	if err != nil {
		ctr.allocation.CleanBatch(proc, b)
		return nil, err
	}
	if err = replacement.Commit(b); err != nil {
		ctr.allocation.CleanBatch(proc, b)
		replacement.Rollback()
		return nil, err
	}
	if ctr.i == len(ctr.freeBats) {
		ctr.freeBats = append(ctr.freeBats, b)
	} else {
		if ctr.freeBats[ctr.i] != nil {
			ctr.allocation.CleanBatch(proc, ctr.freeBats[ctr.i])
		}
		ctr.freeBats[ctr.i] = b
	}
	ctr.i++
	return b, nil
}

// freeBats retains every cached batch until Reset. Charge its headers plus
// the two pointer directories at the same lifetime, including append growth
// and the fixed recursive marker payload.
func (ctr *container) admitCachedBatch(proc *process.Process, vectors int) error {
	size := uint64(unsafe.Sizeof(batch.Batch{})) + uint64(vectors)*uint64(unsafe.Sizeof(vector.Vector{})+unsafe.Sizeof((*vector.Vector)(nil))) + 128
	return ctr.retryReleased(func() error { return ctr.directories.ReserveMetadata(proc, size) })
}

// retryReleased calls f, and once more if it failed and the key set freed
// memory that it holds only to go faster. f can run again after it failed.
func (ctr *container) retryReleased(f func() error) error {
	err := f()
	if err != nil && ctr.releaseKeys() {
		err = f()
	}
	return err
}

// releaseKeys frees what the key set holds only to go faster, and reports
// whether it held anything.
func (ctr *container) releaseKeys() bool {
	return ctr.keys != nil && ctr.keys.release()
}

func (ctr *container) bindMemory(proc *process.Process) error {
	err := ctr.memory.Bind(proc, ctr.freeBats)
	if err == nil || !moerr.IsMoErrCode(err, moerr.ErrCteMemoryQuotaExceeded) {
		return err
	}
	for _, bat := range ctr.freeBats {
		if bat != nil {
			ctr.allocation.CleanBatch(proc, bat)
		}
	}
	ctr.buf = nil
	ctr.bats = nil
	ctr.freeBats = nil
	ctr.i = 0
	ctr.memory.Release()
	return ctr.memory.Bind(proc, nil)
}

func makeRecursiveBatch(proc *process.Process) (*batch.Batch, error) {
	b := batch.NewWithSize(1)
	b.SetVector(0, vector.NewVec(types.T_varchar.ToType(), proc.Mp()))
	if err := fillRecursiveBatch(proc, b); err != nil {
		b.Clean(proc.Mp())
		return nil, err
	}
	return b, nil
}

func fillRecursiveBatch(proc *process.Process, b *batch.Batch) error {
	if err := vector.AppendBytes(b.GetVector(0), []byte("check recursive status"), false, proc.GetMPool()); err != nil {
		return err
	}
	b.ShuffleIDX = 0
	batch.SetLength(b, 1)
	b.SetLast()
	return nil
}
