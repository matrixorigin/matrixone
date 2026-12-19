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
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// TotalExchange combines the partial aggregates of the workers that evaluate
// one OVER () window in parallel. Every worker publishes the serialized state
// of its own rows once, an empty worker included, and then reads all of them.
// States travel as bytes, so no worker touches memory another worker owns.
type TotalExchange struct {
	mu      sync.Mutex
	workers int
	// states[worker][aggregate] is immutable once ready is closed.
	states    [][][]byte
	published int
	err       error
	finished  bool
	ready     chan struct{}
}

func NewTotalExchange(workers int) *TotalExchange {
	return &TotalExchange{
		workers: workers,
		states:  make([][][]byte, 0, workers),
		ready:   make(chan struct{}),
	}
}

func (e *TotalExchange) publish(states [][]byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.finished {
		if e.err != nil {
			return e.err
		}
		return moerr.NewInternalErrorNoCtx("window total received more states than workers")
	}
	e.states = append(e.states, states)
	e.published++
	if e.published == e.workers {
		e.finished = true
		close(e.ready)
	}
	return nil
}

// abort releases the workers that wait for a state that will never arrive.
// It has no effect once every worker has published.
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

func (e *TotalExchange) wait(proc *process.Process) ([][][]byte, error) {
	select {
	case <-e.ready:
		return e.states, e.err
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
	if err := window.Total.publish(partials); err != nil {
		return err
	}
	states, err := window.Total.wait(proc)
	if err != nil || empty {
		return err
	}
	if len(window.WinSpecList) == 1 {
		ctr.fullPartitionResults, err = ctr.mergeTotals(0, window, proc, states)
		return err
	}
	ctr.aggregateStates = make([]windowAggregateState, len(window.WinSpecList))
	for i := range ctr.aggregateStates {
		if ctr.aggregateStates[i].fullPartitionResults, err = ctr.mergeTotals(i, window, proc, states); err != nil {
			return err
		}
	}
	return nil
}

func (ctr *container) partialTotal(idx int, window *Window, proc *process.Process, empty bool) ([]byte, error) {
	if err := ctr.makeAggregateExecutor(idx, window, proc, 1); err != nil {
		return nil, err
	}
	defer ctr.freeAggFun()
	if !empty {
		if err := ctr.batAggs[idx].BulkFill(0, ctr.aggVecs[idx].Vec); err != nil {
			return nil, err
		}
	}
	var state bytes.Buffer
	if err := ctr.batAggs[idx].SaveIntermediateResult(1, [][]uint8{{1}}, &state); err != nil {
		return nil, err
	}
	return state.Bytes(), nil
}

func (ctr *container) mergeTotals(
	idx int, window *Window, proc *process.Process, states [][][]byte,
) (*vector.Vector, error) {
	if err := ctr.makeAggregateExecutor(idx, window, proc, 1); err != nil {
		return nil, err
	}
	defer ctr.freeAggFun()
	for _, worker := range states {
		if err := ctr.mergeTotalState(idx, window, proc, worker[idx]); err != nil {
			return nil, err
		}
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
