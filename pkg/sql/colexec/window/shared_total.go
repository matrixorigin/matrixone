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
	"context"
	"sync"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// TotalExchange combines the partial aggregates of the workers that evaluate
// one OVER () window in parallel. Every worker publishes the serialized state
// of its own rows once, an empty worker included. The last one to do so merges
// them, and all workers read the merged states. States travel as bytes, so no
// worker touches memory another worker owns.
type TotalExchange struct {
	mu      sync.Mutex
	workers int
	// partials[worker][aggregate] belongs to the last worker once all are in.
	partials [][][]byte
	// totals[aggregate] and err are immutable once ready is closed.
	totals   [][]byte
	err      error
	finished bool
	ready    chan struct{}
}

func NewTotalExchange(workers int) *TotalExchange {
	return &TotalExchange{
		workers:  workers,
		partials: make([][][]byte, 0, workers),
		ready:    make(chan struct{}),
	}
}

// publish adds the states of one worker. The last worker gets those of all
// workers, and must call finish or abort.
func (e *TotalExchange) publish(partial [][]byte) ([][][]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.finished && e.err != nil {
		return nil, e.err
	}
	if len(e.partials) == e.workers {
		return nil, moerr.NewInternalErrorNoCtx("window total received more states than workers")
	}
	e.partials = append(e.partials, partial)
	if len(e.partials) < e.workers {
		return nil, nil
	}
	return e.partials, nil
}

// finish hands the merged states to all workers, unless one aborted meanwhile.
func (e *TotalExchange) finish(totals [][]byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.finished {
		e.totals, e.partials, e.finished = totals, nil, true
		close(e.ready)
	}
}

// abort releases the workers that wait for a state that will never arrive.
// It has no effect once the totals are there.
func (e *TotalExchange) abort(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.finished {
		return
	}
	if err == nil {
		err = context.Canceled
	}
	e.err = err
	e.finished = true
	close(e.ready)
}

func (e *TotalExchange) wait(proc *process.Process) ([][]byte, error) {
	select {
	case <-e.ready:
		return e.totals, e.err
	case <-proc.Ctx.Done():
		if err, canceled := vm.CancelCheck(proc); canceled && err != nil {
			return nil, err
		}
		return nil, context.Cause(proc.Ctx)
	}
}

// CanShareTotal reports whether every window expression is an aggregate over
// the whole input whose result does not depend on how the rows are divided
// among workers. A floating-point SUM does, through rounding.
func CanShareTotal(specs []*plan.Expr, aggs []aggexec.AggFuncExecExpression) bool {
	if len(specs) == 0 || len(specs) != len(aggs) {
		return false
	}
	for i, spec := range specs {
		w := spec.GetW()
		if w == nil || len(w.PartitionBy) != 0 || len(w.OrderBy) != 0 ||
			!(fullPartitionWindowFrame(w.Frame) || cumulativeRangeWindowFrame(w.Frame)) ||
			aggs[i].IsDistinct() || aggs[i].GetExtraConfig() != nil {
			return false
		}
		args := aggs[i].GetArgExpressions()
		if len(args) != 1 {
			return false
		}
		arg := types.T(args[0].Typ.Id)
		switch aggs[i].GetAggID() {
		case aggexec.AggIdOfCountStar, aggexec.AggIdOfCountColumn:
		case aggexec.AggIdOfSum:
			if !arg.IsInteger() && !arg.IsDecimal() {
				return false
			}
		case aggexec.AggIdOfMin, aggexec.AggIdOfMax:
			if !arg.IsInteger() && !arg.IsDecimal() && !arg.IsDateRelate() {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// abortTotal runs when the operator is reset or freed. A worker that stops
// before publishing must not leave the others waiting.
func (window *Window) abortTotal(err error) {
	if window.Total != nil {
		window.Total.abort(err)
	}
}

// sharedInput is a worker's input to a shared total. Every child batch is
// copied once, at its own size, and added to the worker's partial aggregates as
// it arrives. Once the totals are known the copies are emitted in input order,
// each with the totals, and released after the consumer is done with them. A
// single growing batch would copy its rows again at every growth.
type sharedInput struct {
	// chunks is charged to the allocation as metadata, by its capacity.
	chunks []*batch.Batch
	// next is the chunk to emit; chunks before freed are released.
	next, freed int
	// chunkHeaders is the metadata charged for the headers of each kept chunk,
	// zero without an allocation account.
	chunkHeaders uint64
	// aggs[i] is the partial aggregate of Aggs[i] over the chunks.
	aggs []aggexec.AggFuncExec
	// args is the argument of the aggregate being filled.
	args [1]*vector.Vector
	// results[i] is the one value of the total of Aggs[i].
	results []*vector.Vector
}

// totalChunkHeaders is the Go memory a kept copy of bat holds outside its
// vectors' data, which the pool charges: the batch and its vector headers.
func totalChunkHeaders(bat *batch.Batch) uint64 {
	return uint64(unsafe.Sizeof(batch.Batch{})) +
		uint64(len(bat.Vecs))*uint64(unsafe.Sizeof(vector.Vector{})+unsafe.Sizeof((*vector.Vector)(nil)))
}

// appendTotalInput adds a child batch to this worker's partial aggregates and
// keeps a copy of it.
func (ctr *container) appendTotalInput(window *Window, proc *process.Process, input *batch.Batch) error {
	if err, canceled := vm.CancelCheck(proc); canceled {
		return err
	}
	if ctr.total.aggs == nil {
		aggs := make([]aggexec.AggFuncExec, len(window.Aggs))
		for i := range aggs {
			var err error
			if aggs[i], err = ctr.newAggregateExecutor(i, window, proc, 1); err != nil {
				freeAggs(aggs)
				return err
			}
		}
		ctr.total.aggs = aggs
	}
	// Each batch's argument is filled as evaluated, CONSTANT or FLAT: a vector
	// kept across batches would keep the first one's representation.
	inputs := []*batch.Batch{input}
	for i, exec := range ctr.total.aggs {
		vec, err := ctr.aggVecs[i].Executor[0].Eval(proc, inputs, nil)
		if err != nil {
			return err
		}
		ctr.total.args[0] = vec
		err = aggexec.BulkFillRange(exec, 0, 0, input.RowCount(), ctr.total.args[:])
		ctr.total.args[0] = nil
		if err != nil {
			return err
		}
	}
	return ctr.keepTotalChunk(proc, input)
}

// keepTotalChunk keeps a copy of input, charging its headers and its slot in
// the chunk directory as metadata. A failed chunk is neither kept nor charged;
// a directory grown for it stays, charged by its capacity.
func (ctr *container) keepTotalChunk(proc *process.Process, input *batch.Batch) error {
	mp, err := ctr.allocation.MP(proc)
	if err != nil {
		return err
	}
	headers := uint64(0)
	if ctr.allocation.Account != nil {
		headers = totalChunkHeaders(input)
	}
	if err = ctr.allocation.ReserveMetadata(proc, headers); err != nil {
		return err
	}
	chunks, err := colexec.GrowAnalyticSlice(ctr.total.chunks, len(ctr.total.chunks)+1, proc, &ctr.allocation)
	if err != nil {
		ctr.allocation.ReleaseMetadata(headers)
		return err
	}
	ctr.total.chunks = chunks[:len(chunks)-1]
	chunk, err := input.Dup(mp)
	if err != nil {
		ctr.allocation.ReleaseMetadata(headers)
		return err
	}
	ctr.total.chunks, ctr.total.chunkHeaders = chunks, headers
	ctr.total.chunks[len(chunks)-1] = chunk
	return nil
}

// shareTotals publishes this worker's partial aggregates and turns the states
// of all workers into the totals that every local row receives.
func (ctr *container) shareTotals(window *Window, proc *process.Process) error {
	partials := make([][]byte, len(window.Aggs))
	for i := range partials {
		var err error
		if partials[i], err = ctr.partialTotal(i, window, proc); err != nil {
			return err
		}
	}
	freeAggs(ctr.total.aggs)
	ctr.total.aggs = nil
	all, err := window.Total.publish(partials)
	if err != nil {
		return err
	}
	if all != nil {
		totals := make([][]byte, len(partials))
		for i := range totals {
			if totals[i], err = ctr.mergePartialTotals(i, window, proc, all); err != nil {
				window.Total.abort(err)
				return err
			}
		}
		window.Total.finish(totals)
	}
	totals, err := window.Total.wait(proc)
	if err != nil || len(ctr.total.chunks) == 0 {
		return err
	}
	ctr.total.results = make([]*vector.Vector, len(totals))
	for i := range totals {
		if ctr.total.results[i], err = ctr.totalResult(i, window, proc, totals[i]); err != nil {
			return err
		}
	}
	return nil
}

// partialTotal returns the state of this worker's partial aggregate idx: an
// empty one when the worker had no rows.
func (ctr *container) partialTotal(idx int, window *Window, proc *process.Process) ([]byte, error) {
	if ctr.total.aggs != nil {
		return totalState(ctr.total.aggs[idx])
	}
	exec, err := ctr.newAggregateExecutor(idx, window, proc, 1)
	if err != nil {
		return nil, err
	}
	defer exec.Free()
	return totalState(exec)
}

// emitTotal returns the next kept chunk with the totals, or nil after the last.
// The chunk's columns are read-only windows, released by cleanOutput together
// with the chunk.
func (ctr *container) emitTotal(proc *process.Process, analyzer process.Analyzer) (*batch.Batch, error) {
	if ctr.total.next == len(ctr.total.chunks) {
		return nil, nil
	}
	mp, err := ctr.allocation.MP(proc)
	if err != nil {
		return nil, err
	}
	chunk := ctr.total.chunks[ctr.total.next]
	rows := chunk.RowCount()
	out, err := chunk.Window(0, rows)
	if err != nil {
		return nil, err
	}
	windowCols := len(out.Vecs)
	for _, total := range ctr.total.results {
		vec, err := ctr.allocation.NewVector(proc, *total.GetType())
		if err == nil {
			out.Vecs = append(out.Vecs, vec)
			err = vec.UnionMulti(total, 0, rows, mp)
		}
		if err != nil {
			for i, v := range out.Vecs {
				if i < windowCols {
					v.Free(nil)
				} else {
					ctr.allocation.FreeVector(proc, v)
				}
			}
			return nil, err
		}
		analyzer.Alloc(int64(vec.Size()))
	}
	out.SetRowCount(rows)
	ctr.total.next++
	ctr.rBat, ctr.rBatWindowCols = out, windowCols
	return out, nil
}

// releaseEmittedTotals frees the chunks whose output the consumer is done with.
func (ctr *container) releaseEmittedTotals(proc *process.Process) {
	for ; ctr.total.freed < ctr.total.next; ctr.total.freed++ {
		ctr.allocation.CleanBatch(proc, ctr.total.chunks[ctr.total.freed])
		ctr.total.chunks[ctr.total.freed] = nil
		ctr.allocation.ReleaseMetadata(ctr.total.chunkHeaders)
	}
}

func (ctr *container) freeTotal(proc *process.Process) {
	for _, chunk := range ctr.total.chunks {
		if chunk != nil {
			ctr.allocation.CleanBatch(proc, chunk)
			ctr.allocation.ReleaseMetadata(ctr.total.chunkHeaders)
		}
	}
	ctr.allocation.ReleaseMetadata(colexec.AnalyticSliceBytes(ctr.total.chunks))
	freeAggs(ctr.total.aggs)
	for _, vec := range ctr.total.results {
		if vec != nil {
			ctr.allocation.FreeVector(proc, vec)
		}
	}
	ctr.total = sharedInput{}
}

func freeAggs(aggs []aggexec.AggFuncExec) {
	for _, exec := range aggs {
		if exec != nil {
			exec.Free()
		}
	}
}

func (ctr *container) mergePartialTotals(
	idx int, window *Window, proc *process.Process, partials [][][]byte,
) ([]byte, error) {
	if err := ctr.makeAggregateExecutor(idx, window, proc, 1); err != nil {
		return nil, err
	}
	defer ctr.freeAggFun()
	for _, worker := range partials {
		if err := ctr.mergeTotalState(idx, window, proc, worker[idx]); err != nil {
			return nil, err
		}
	}
	return totalState(ctr.batAggs[idx])
}

func totalState(exec aggexec.AggFuncExec) ([]byte, error) {
	var state bytes.Buffer
	if err := exec.SaveIntermediateResult(1, [][]uint8{{1}}, &state); err != nil {
		return nil, err
	}
	return state.Bytes(), nil
}

// totalResult returns the one value of a merged state.
func (ctr *container) totalResult(idx int, window *Window, proc *process.Process, state []byte) (*vector.Vector, error) {
	if err := ctr.makeAggregateExecutor(idx, window, proc, 1); err != nil {
		return nil, err
	}
	defer ctr.freeAggFun()
	if err := ctr.mergeTotalState(idx, window, proc, state); err != nil {
		return nil, err
	}
	vecs, err := aggexec.FlushWithContext(proc.Ctx, ctr.batAggs[idx])
	if err != nil {
		return nil, err
	}
	result, err := aggexec.MergeSplitResult(vecs)
	if err != nil {
		return nil, err
	}
	if result.Length() != 1 {
		ctr.allocation.FreeVector(proc, result)
		return nil, moerr.NewInternalErrorNoCtx("window total must have exactly one value")
	}
	return result, nil
}

func (ctr *container) mergeTotalState(idx int, window *Window, proc *process.Process, state []byte) error {
	partial, err := ctr.newAggregateExecutor(idx, window, proc, 0)
	if err != nil {
		return err
	}
	defer partial.Free()
	// newAggregateExecutor allocates from the process pool, and the executor
	// applies its own account.
	if err = partial.UnmarshalFromReader(bytes.NewReader(state), proc.Mp()); err != nil {
		return err
	}
	return ctr.mergeOne(idx, partial, 0, 0)
}
