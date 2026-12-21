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

package mergeorder

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	plan2 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "merge_order"

func newBatchWithAllocation(
	proc *process.Process,
	source *batch.Batch,
	view *mpool.MPool,
) (*batch.Batch, error) {
	destination, err := proc.NewBatchFromSrcWithAllocation(source, 0, view)
	if err != nil {
		return nil, err
	}
	return destination, nil
}

func cloneBatchWithAllocation(
	proc *process.Process,
	source *batch.Batch,
	view *mpool.MPool,
) (*batch.Batch, error) {
	if view == nil {
		return source.Dup(proc.Mp())
	}
	destination, err := newBatchWithAllocation(proc, source, view)
	if err != nil {
		return nil, err
	}
	if err = source.CloneTo(destination, view); err != nil {
		return nil, err
	}
	return destination, nil
}

func (ctr *container) prepareInMemoryMerge(proc *process.Process, fs []*plan.OrderBySpec) error {
	if len(ctr.batchList) <= 1 {
		return nil
	}
	for i := range ctr.batchList {
		if ctr.orderCols[i] != nil {
			continue
		}
		cols, err := ctr.evaluateOrderColumns(proc, ctr.batchList[i])
		if err != nil {
			return err
		}
		ctr.orderCols[i] = cols
	}
	if err := ctr.generateCompares(fs); err != nil {
		return err
	}
	ctr.indexList = make([]int64, len(ctr.batchList))
	ctr.initMerger()
	return nil
}

func (ctr *container) generateCompares(fs []*plan.OrderBySpec) (err error) {
	if len(ctr.compares) > 0 {
		return nil
	}
	ctr.orderTypes = make([]types.Type, len(fs))
	for i, spec := range fs {
		ctr.orderTypes[i] = types.MustTypeFromPlan(spec.Expr.Typ)
	}
	ctr.compares, err = colexec.NewSQLCompares(fs)
	return err
}

func calcFixedRowBytes(vecs []*vector.Vector) int {
	rowBytes := 0
	for _, vec := range vecs {
		typ := vec.GetType()
		if typ.IsVarlen() {
			return 0
		}
		rowBytes += typ.TypeSize()
	}
	if rowBytes < 1 {
		return 0
	}
	return rowBytes
}

func computeBatchDrainChunk(src *batch.Batch, start int64, currentSize int, fixedRowBytes int) int {
	remaining := src.RowCount() - int(start)
	if remaining <= 0 {
		return 0
	}
	budget := maxBatchSizeToSend - currentSize
	if budget <= 0 {
		return 0
	}

	if fixedRowBytes > 0 {
		maxByBudget := budget / fixedRowBytes
		if maxByBudget < 1 {
			maxByBudget = 1
		}
		if maxByBudget > maxDrainChunkRows {
			maxByBudget = maxDrainChunkRows
		}
		if maxByBudget < remaining {
			return maxByBudget
		}
		return remaining
	}

	avgRowBytes := src.Size() / max(1, src.RowCount())
	if avgRowBytes < 1 {
		avgRowBytes = 1
	}
	maxByBudget := budget / avgRowBytes
	if maxByBudget < 1 {
		maxByBudget = 1
	}
	if maxByBudget > maxVarlenDrainChunkRows {
		maxByBudget = maxVarlenDrainChunkRows
	}
	if maxByBudget < remaining {
		return maxByBudget
	}
	return remaining
}

func (ctr *container) compareInMemoryRows(left int, leftRow int64, right int, rightRow int64) int {
	return ctr.compares.Compare(ctr.orderKeys[left], leftRow, ctr.orderKeys[right], rightRow)
}

func (ctr *container) computeInMemoryWinnerChunk(winner int, loser int, budgetChunk int) int {
	if budgetChunk <= 1 {
		return budgetChunk
	}
	start := ctr.indexList[winner]
	loserRow := ctr.indexList[loser]
	remaining := ctr.batchList[winner].RowCount() - int(start)
	if remaining <= 1 {
		return remaining
	}
	limit := budgetChunk
	if limit > remaining {
		limit = remaining
	}
	if limit > maxWinnerChunkRows {
		limit = maxWinnerChunkRows
	}

	return ctr.winnerChunk(ctr.orderKeys[winner], start, ctr.orderKeys[loser], loserRow, limit)
}

// winnerChunk counts the rows of winner from start, which is known to be one,
// that sort no later than row loserRow of loser, up to limit.
func (ctr *container) winnerChunk(winner []vector.SQLColumn, start int64, loser []vector.SQLColumn, loserRow int64, limit int) int {
	chunk := 1
	if len(ctr.compares) == 1 {
		compare, winnerCol, loserCol := ctr.compares[0], winner[0], loser[0]
		for chunk < limit && compare(winnerCol, start+int64(chunk), loserCol, loserRow) <= 0 {
			chunk++
		}
		return chunk
	}
	for chunk < limit && ctr.compares.Compare(winner, start+int64(chunk), loser, loserRow) <= 0 {
		chunk++
	}
	return chunk
}

func (ctr *container) initMerger() {
	if len(ctr.batchList) <= 1 {
		ctr.merger = nil
		return
	}
	ctr.orderKeys = make([][]vector.SQLColumn, len(ctr.batchList))
	for i := range ctr.batchList {
		if ctr.batchList[i] != nil {
			ctr.orderKeys[i] = vector.AppendSQLColumns(nil, ctr.orderCols[i]...)
		}
	}
	ctr.merger = newRunMerger(ctr)
}

// advanceInMemoryBatch moves run index past its next chunk rows, releases the
// run at its end, and finds the next winner. No pending row may be of a run
// that ends.
func (ctr *container) advanceInMemoryBatch(proc *process.Process, index int, chunk int) {
	ctr.indexList[index] += int64(chunk)
	if ctr.indexList[index] >= int64(ctr.batchList[index].RowCount()) {
		ctr.removeInMemoryBatch(proc, index)
		ctr.merger.alive--
	}
	ctr.merger.replay(index)
}

func (ctr *container) removeInMemoryBatch(proc *process.Process, index int) {
	bat := ctr.batchList[index]
	ctr.spillMemUsage -= int64(bat.Allocated())
	freeOrderColumns(proc.GetMPool(), bat, ctr.orderCols[index])
	bat.Clean(ctr.residentMP(proc))
	ctr.batchList[index] = nil
	ctr.orderCols[index] = nil
	if ctr.orderKeys != nil {
		ctr.orderKeys[index] = nil
	}
	ctr.indexList[index] = -1
}

func (ctr *container) pickAndSend(proc *process.Process, result *vm.CallResult) (sendOver bool, err error) {
	mp, err := ctr.outputMP(proc)
	if err != nil {
		return false, err
	}
	if ctr.buf != nil && ctr.bufMP != mp {
		ctr.cleanBuf()
	}
	if ctr.buf == nil {
		ctr.buf, err = newBatchWithAllocation(
			proc,
			ctr.batchList[0],
			mp,
		)
		if err != nil {
			return false, err
		}
		ctr.bufMP = mp
	} else {
		ctr.buf.CleanOnlyData()
	}

	merger := ctr.merger
	if merger == nil {
		ctr.buf.SetRowCount(0)
		result.Batch = ctr.buf
		return true, nil
	}
	wholeLength := 0
	fixedRowBytes := calcFixedRowBytes(ctr.buf.Vecs)
	winnerLimit := maxWinnerChunkRows
	if fixedRowBytes == 0 {
		winnerLimit = maxVarlenDrainChunkRows // computeBatchDrainChunk takes no more
	}
	last := -1
	outSize, full := 0, false
	for merger.alive > 0 && !full {
		run := merger.winner()
		src := ctr.batchList[run]
		start := ctr.indexList[run]
		remaining := src.RowCount() - int(start)
		chunk := 1
		if merger.alive == 1 {
			chunk = min(remaining, maxDrainChunkRows)
		} else if run == last {
			// A run that wins twice may win for long: look for all of its rows
			// that sort before those of the other runs.
			chunk = ctr.computeInMemoryWinnerChunk(run, merger.runnerUp(), winnerLimit)
		}
		last = run

		if chunk < minCopiedChunk {
			chunk = merger.pick(run, chunk, maxBatchSizeToSend-outSize)
			full = outSize+merger.pendingBytes >= maxBatchSizeToSend
			if full || merger.pending == batchSizeCheckInterval || chunk == remaining {
				if err = merger.flush(ctr.buf, mp); err != nil {
					return false, err
				}
				outSize = ctr.buf.Size()
			}
		} else {
			if err = merger.flush(ctr.buf, mp); err != nil {
				return false, err
			}
			chunk = min(chunk, max(1, computeBatchDrainChunk(src, start, ctr.buf.Size(), fixedRowBytes)))
			if err = appendContiguousRows(ctr.buf, src, start, chunk, mp); err != nil {
				return false, err
			}
			outSize = ctr.buf.Size()
			full = outSize >= maxBatchSizeToSend
		}
		wholeLength += chunk
		ctr.advanceInMemoryBatch(proc, run, chunk)
	}
	if err = merger.flush(ctr.buf, mp); err != nil {
		return false, err
	}
	sendOver = merger.alive == 0
	ctr.buf.SetRowCount(wholeLength)
	result.Batch = ctr.buf
	return sendOver, nil
}

func (mergeOrder *MergeOrder) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	ap := mergeOrder
	buf.WriteString(": mergeorder([")
	for i, f := range ap.OrderBySpecs {
		if i > 0 {
			buf.WriteString(", ")
		}
		buf.WriteString(f.String())
	}
	buf.WriteString("])")
}

func (mergeOrder *MergeOrder) OpType() vm.OpType {
	return vm.MergeOrder
}

func (mergeOrder *MergeOrder) Prepare(proc *process.Process) (err error) {
	if mergeOrder.OpAnalyzer == nil {
		mergeOrder.OpAnalyzer = process.NewAnalyzer(mergeOrder.GetIdx(), mergeOrder.IsFirst, mergeOrder.IsLast, "merge order")
	} else {
		mergeOrder.OpAnalyzer.Reset()
	}

	ctr := &mergeOrder.ctr
	ctr.setSpillThreshold(mergeOrder.SpillThreshold)
	registeredGrowth := false
	if ctr.allocationAccount != nil {
		ctr.budget, err = proc.GetExecutionResourceBudget()
		if err != nil {
			return err
		}
		if ctr.growthParticipant == nil {
			ctr.growthParticipant, err = ctr.budget.RegisterMemoryGrowthParticipant()
			if err != nil {
				return err
			}
			registeredGrowth = true
		}
	}
	defer func() {
		if err != nil && registeredGrowth {
			ctr.releaseGrowthParticipant()
		}
	}()
	if err = ctr.allocationViews(proc.Mp()); err != nil {
		return err
	}
	if len(mergeOrder.ctr.executors) == 0 {
		ctr.batchList = make([]*batch.Batch, 0, defaultCacheBatchSize)
		ctr.orderCols = make([][]*vector.Vector, 0, defaultCacheBatchSize)

		mergeOrder.ctr.executors = make([]colexec.ExpressionExecutor, len(mergeOrder.OrderBySpecs))
		for i := range mergeOrder.ctr.executors {
			mergeOrder.ctr.executors[i], err = colexec.NewExpressionExecutorWithAllocation(
				proc,
				mergeOrder.OrderBySpecs[i].Expr,
				ctr.expressionAllocation,
			)
			if err != nil {
				return err
			}
		}
	}
	ctr.initSpillKeyMetadata(mergeOrder.OrderBySpecs)
	return nil
}

func (ctr *container) initSpillKeyMetadata(fs []*plan.OrderBySpec) {
	if len(ctr.executors) == 0 {
		return
	}
	ctr.spillKeyIndexes = ctr.spillKeyIndexes[:0]
	ctr.spillColPos = make([]int32, len(ctr.executors))
	for i := range ctr.executors {
		if ctr.executors[i].IsColumnExpr() {
			ctr.spillColPos[i] = fs[i].Expr.Expr.(*plan2.Expr_Col).Col.ColPos
			continue
		}
		ctr.spillColPos[i] = -1
		ctr.spillKeyIndexes = append(ctr.spillKeyIndexes, i)
	}
}

func (mergeOrder *MergeOrder) Call(
	proc *process.Process,
) (callResult vm.CallResult, callErr error) {
	defer func() {
		callErr = hashbuild.TerminalBudgetErrorForOperator(proc.Ctx, "merge order", callErr)
	}()
	analyzer := mergeOrder.OpAnalyzer

	ctr := &mergeOrder.ctr
	for {
		switch ctr.status {
		case receiving:
			input, err := vm.ChildrenCall(mergeOrder.GetChildren(0), proc, analyzer)
			if err != nil {
				return vm.CancelResult, err
			}
			if input.Status == vm.ExecYield {
				return input, nil
			}

			if input.Batch == nil {
				ctr.releaseGrowthParticipant()
				// The child may cancel the process while returning EOF, after this
				// MergeOrder invocation has passed vm.Exec's entry cancellation check.
				if err, canceled := vm.CancelCheck(proc); canceled {
					return vm.CancelResult, err
				}
				if ctr.spilling {
					if err = ctr.prepareSpillFinalMerge(proc, mergeOrder.OrderBySpecs, analyzer); err != nil {
						return input, err
					}
					if len(ctr.spillReaders) == 0 {
						ctr.status = finish
					} else {
						ctr.status = spillSending
					}
					continue
				}

				// if number of block is less than 2, no need to do merge sort.
				ctr.status = normalSending
				if len(ctr.batchList) > 1 {
					if err = ctr.prepareInMemoryMerge(proc, mergeOrder.OrderBySpecs); err != nil {
						return input, err
					}
					ctr.status = pickUpSending
				}
				continue
			}

			if input.Batch.IsEmpty() {
				continue
			}

			orderCols, evalErr := ctr.evaluateOrderColumns(proc, input.Batch)
			if evalErr != nil && mpool.IsRetryableAllocationCapacity(evalErr) && len(ctr.batchList) > 0 {
				if err = ctr.generateCompares(mergeOrder.OrderBySpecs); err != nil {
					return vm.CancelResult, err
				}
				if err = ctr.spillCachedRuns(proc, analyzer); err != nil {
					return vm.CancelResult, err
				}
				orderCols, evalErr = ctr.evaluateOrderColumns(proc, input.Batch)
			}
			if evalErr != nil {
				return vm.CancelResult, evalErr
			}

			if ctr.shouldSpill(int64(input.Batch.Allocated())) || len(ctr.batchList) >= maxResidentBatches {
				if !ctr.spilling {
					if err = ctr.generateCompares(mergeOrder.OrderBySpecs); err != nil {
						freeOrderColumns(proc.Mp(), input.Batch, orderCols)
						cleanOwned(input.Batch)
						return vm.CancelResult, err
					}
					if err = ctr.spillCachedRuns(proc, analyzer); err != nil {
						freeOrderColumns(proc.Mp(), input.Batch, orderCols)
						cleanOwned(input.Batch)
						return vm.CancelResult, err
					}
				}
				if err = ctr.spillEvaluatedBatch(
					proc,
					input.Batch,
					orderCols,
					analyzer,
				); err != nil {
					freeOrderColumns(proc.Mp(), input.Batch, orderCols)
					cleanOwned(input.Batch)
					return vm.CancelResult, err
				}
				freeOrderColumns(proc.Mp(), input.Batch, orderCols)
				cleanOwned(input.Batch)
				continue
			}

			retained, err := ctr.retainedView(proc)
			if err != nil {
				freeOrderColumns(proc.Mp(), input.Batch, orderCols)
				return vm.CancelResult, err
			}
			bat, err := cloneBatchWithAllocation(
				proc,
				input.Batch,
				retained,
			)
			if err != nil && mpool.IsRetryableAllocationCapacity(err) {
				if err := ctr.generateCompares(mergeOrder.OrderBySpecs); err != nil {
					freeOrderColumns(proc.Mp(), input.Batch, orderCols)
					return vm.CancelResult, err
				}
				if spillErr := ctr.spillCachedRuns(proc, analyzer); spillErr != nil {
					freeOrderColumns(proc.Mp(), input.Batch, orderCols)
					return vm.CancelResult, spillErr
				}
				err = ctr.spillEvaluatedBatch(
					proc,
					input.Batch,
					orderCols,
					analyzer,
				)
				freeOrderColumns(proc.Mp(), input.Batch, orderCols)
				cleanOwned(input.Batch)
				if err != nil {
					return vm.CancelResult, err
				}
				continue
			}
			if err != nil {
				freeOrderColumns(proc.Mp(), input.Batch, orderCols)
				return vm.CancelResult, err
			}
			ctr.remapRetainedOrderColumns(bat, orderCols)
			analyzer.Alloc(int64(bat.Size()))
			ctr.batchList = append(ctr.batchList, bat)
			ctr.orderCols = append(ctr.orderCols, orderCols)
			ctr.spillMemUsage += int64(bat.Allocated())
			if ctr.shouldSpill(0) {
				if err = ctr.spillCachedRuns(proc, analyzer); err != nil {
					return vm.CancelResult, err
				}
			}

		case normalSending:
			if len(ctr.batchList) == 0 {
				return vm.CancelResult, nil
			}

			// If only one batch, no need to sort. just send it.
			if len(ctr.batchList) == 1 {
				freeOrderColumns(
					proc.Mp(),
					ctr.batchList[0],
					ctr.orderCols[0],
				)
				ctr.orderCols[0] = nil
				ctr.cleanBuf()
				ctr.buf = ctr.batchList[0]
				ctr.bufMP = ctr.residentMP(proc)
				ctr.batchList[0] = nil
				result := vm.NewCallResult()
				result.Batch = ctr.buf
				return result, nil
			}
			return vm.CancelResult, nil

		case pickUpSending:
			result := vm.NewCallResult()
			sendOver, err := ctr.pickAndSend(proc, &result)
			if sendOver {
				ctr.status = finish
				return result, err
			}
			result.Status = vm.ExecHasMore
			return result, err

		case spillSending:
			result := vm.NewCallResult()
			sendOver, err := ctr.sendSpillResult(proc, &result)
			if sendOver {
				ctr.status = finish
			} else {
				result.Status = vm.ExecHasMore
			}
			return result, err

		case finish:
			return vm.CancelResult, nil
		}
	}
}
