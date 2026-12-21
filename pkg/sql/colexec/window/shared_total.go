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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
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

// shareTotals publishes this worker's partial aggregates and turns the states
// of all workers into the results that every local row receives.
func (ctr *container) shareTotals(window *Window, proc *process.Process) error {
	empty := ctr.bat == nil || ctr.bat.IsEmpty()
	if !empty {
		if err := ctr.evalAggVector(ctr.bat, proc); err != nil {
			return err
		}
	}
	partials := make([][]byte, len(window.WinSpecList))
	for i := range partials {
		var err error
		if partials[i], err = ctr.partialTotal(i, window, proc, empty); err != nil {
			return err
		}
	}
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
	if err != nil || empty {
		return err
	}
	if len(totals) == 1 {
		ctr.fullPartitionResults, err = ctr.totalResult(0, window, proc, totals[0])
		return err
	}
	ctr.aggregateStates = make([]windowAggregateState, len(totals))
	for i := range totals {
		if ctr.aggregateStates[i].fullPartitionResults, err = ctr.totalResult(i, window, proc, totals[i]); err != nil {
			return err
		}
	}
	return nil
}

// partialTotal aggregates this worker's rows and returns the state. It does so
// in chunks, to notice a cancellation between them and to bound the scratch.
func (ctr *container) partialTotal(idx int, window *Window, proc *process.Process, empty bool) ([]byte, error) {
	if err := ctr.makeAggregateExecutor(idx, window, proc, 1); err != nil {
		return nil, err
	}
	defer ctr.freeAggFun()
	if !empty {
		rows := ctr.bat.RowCount()
		for start := 0; start < rows; start += colexec.DefaultBatchSize {
			if err := checkCanceled(proc, 0); err != nil {
				return nil, err
			}
			n := min(rows-start, colexec.DefaultBatchSize)
			if err := aggexec.BulkFillRange(ctr.batAggs[idx], 0, start, n, ctr.aggVecs[idx].Vec); err != nil {
				return nil, err
			}
		}
	}
	return ctr.totalState(idx)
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
	return ctr.totalState(idx)
}

func (ctr *container) totalState(idx int) ([]byte, error) {
	var state bytes.Buffer
	if err := ctr.batAggs[idx].SaveIntermediateResult(1, [][]uint8{{1}}, &state); err != nil {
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
