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

package colexec

import (
	"fmt"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type paginationCountingExecutor struct {
	calls int
	freed int
	mp    *mpool.MPool
	vec   *vector.Vector
	err   error
}

func (e *paginationCountingExecutor) Eval(
	proc *process.Process, _ []*batch.Batch, _ *bitmap.Bitmap,
) (*vector.Vector, error) {
	if e.vec != nil {
		e.vec.Free(e.mp)
		e.vec = nil
	}
	e.calls++
	e.mp = proc.Mp()
	if e.err != nil {
		return nil, e.err
	}
	var err error
	e.vec, err = vector.NewConstFixed(types.T_uint64.ToType(), uint64(e.calls), 1, e.mp)
	if err != nil {
		return nil, err
	}
	return e.vec, nil
}

func (e *paginationCountingExecutor) EvalWithoutResultReusing(
	proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap,
) (*vector.Vector, error) {
	return e.Eval(proc, batches, selectList)
}

func (e *paginationCountingExecutor) ResetForNextQuery() {}
func (e *paginationCountingExecutor) IsColumnExpr() bool { return false }
func (e *paginationCountingExecutor) TypeName() string   { return "pagination counter" }
func (e *paginationCountingExecutor) Free() {
	e.freed++
	if e.vec != nil {
		e.vec.Free(e.mp)
		e.vec = nil
	}
}

func paginationCounterOwners(share *PaginationExpressionShare, counter *paginationCountingExecutor) (ExpressionExecutor, ExpressionExecutor) {
	state := &memoExpressionState{executor: counter, refs: 1, cacheErrors: true}
	share.memos[-1] = state
	first := &paginationExpressionExecutor{
		executor: &memoRootExpressionExecutor{
			executor:               &memoExpressionExecutor{state: state},
			states:                 []*memoExpressionState{state},
			preserveMemoAcrossEval: true,
		},
		share: share,
	}
	state.refs.Retain()
	second := &paginationExpressionExecutor{executor: &memoExpressionExecutor{state: state}, share: share}
	return first, second
}

func paginationValue(t *testing.T, proc *process.Process, executor ExpressionExecutor) uint64 {
	t.Helper()
	vec, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	return vector.GetFixedAtWithTypeCheck[uint64](vec, 0)
}

func TestPaginationExpressionShareOnceResetAndFree(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	counter := new(paginationCountingExecutor)
	first, second := paginationCounterOwners(NewPaginationExpressionShare(), counter)
	require.Equal(t, uint64(1), paginationValue(t, proc, first))
	require.Equal(t, uint64(1), paginationValue(t, proc, second))
	require.Equal(t, 1, counter.calls, "both owners must consume one evaluation")

	first.ResetForNextQuery()
	require.Equal(t, uint64(2), paginationValue(t, proc, second))
	require.Equal(t, 2, counter.calls, "query reset must admit the next value")
	first.Free()
	second.Free()
	require.Equal(t, 1, counter.freed, "shared state must be freed once")
	require.Zero(t, proc.Mp().CurrNB())
}

func TestPaginationExpressionShareConcurrentPrepare(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	counter := new(paginationCountingExecutor)
	first, second := paginationCounterOwners(NewPaginationExpressionShare(), counter)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		executor := first
		if i%2 != 0 {
			executor = second
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			vec, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			if err != nil {
				errs <- err
				return
			}
			if got := vector.GetFixedAtWithTypeCheck[uint64](vec, 0); got != 1 {
				errs <- fmt.Errorf("got value %d, want 1", got)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, 1, counter.calls)
	first.Free()
	second.Free()
	require.Equal(t, 1, counter.freed)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestPaginationExpressionShareZeroValue(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	var share PaginationExpressionShare
	expr := &plan.Expr{
		Typ:   types.T_uint64.ToType().PlanType(),
		AuxId: -1,
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_U64Val{U64Val: 7},
		}},
	}
	first, err := share.NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	second, err := share.NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	require.Equal(t, uint64(7), paginationValue(t, proc, first))
	require.Equal(t, uint64(7), paginationValue(t, proc, second))
	first.ResetForNextQuery()
	second.ResetForNextQuery()
	first.Free()
	second.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func paginationUint64Literal(auxID int32, value uint64) *plan.Expr {
	return &plan.Expr{
		Typ:   types.T_uint64.ToType().PlanType(),
		AuxId: auxID,
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_U64Val{U64Val: value},
		}},
	}
}

func paginationCleanup(t *testing.T, executors ...*ExpressionExecutor) {
	t.Helper()
	t.Cleanup(func() {
		for _, executor := range executors {
			if *executor != nil {
				(*executor).Free()
				*executor = nil
			}
		}
	})
}

func TestPaginationExpressionShareErrorAndReset(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	counter := new(paginationCountingExecutor)
	injected := fmt.Errorf("injected pagination failure")
	counter.err = injected
	first, second := paginationCounterOwners(NewPaginationExpressionShare(), counter)
	paginationCleanup(t, &first, &second)
	batches := []*batch.Batch{batch.EmptyForConstFoldBatch}

	_, err := first.Eval(proc, batches, nil)
	require.ErrorIs(t, err, injected)
	_, err = second.Eval(proc, batches, nil)
	require.ErrorIs(t, err, injected, "the second owner must observe the same execution error")
	require.Equal(t, 1, counter.calls, "a failed side-effecting evaluation must run once per execution")

	counter.err = nil
	first.ResetForNextQuery()
	require.Equal(t, uint64(2), paginationValue(t, proc, second), "query reset must not retain an earlier error")
	require.Equal(t, 2, counter.calls)
	first.Free()
	first = nil
	second.Free()
	second = nil
	require.Equal(t, 1, counter.freed)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestPaginationExpressionShareLateRegistrationAfterFree(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	share := NewPaginationExpressionShare()
	expr := paginationUint64Literal(-1, 7)
	first, err := share.NewExpressionExecutor(proc, expr)
	paginationCleanup(t, &first)
	require.NoError(t, err)
	second, err := share.NewExpressionExecutor(proc, expr)
	paginationCleanup(t, &second)
	require.NoError(t, err)
	require.Equal(t, uint64(7), paginationValue(t, proc, first))
	require.Equal(t, uint64(7), paginationValue(t, proc, second))
	first.Free()
	first = nil
	second.Free()
	second = nil

	if state := share.memos[-1]; state != nil {
		require.NotNil(t, state.executor, "a late owner must not inherit a state freed by the last earlier owner")
	}
	third, err := share.NewExpressionExecutor(proc, expr)
	paginationCleanup(t, &third)
	require.NoError(t, err)
	require.Equal(t, uint64(7), paginationValue(t, proc, third))
	third.Free()
	third = nil
	require.Zero(t, proc.Mp().CurrNB())
}

func TestPaginationExpressionShareFailedConstructionDoesNotRetainMemo(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	share := NewPaginationExpressionShare()
	broken := bindTestFunction(t, proc, "+",
		paginationUint64Literal(-1, 7),
		&plan.Expr{Typ: types.T_uint64.ToType().PlanType()},
	)
	executor, err := share.NewExpressionExecutor(proc, broken)
	paginationCleanup(t, &executor)
	require.Error(t, err)
	require.Nil(t, executor)

	if state := share.memos[-1]; state != nil {
		require.NotNil(t, state.executor, "failed construction must not leave a freed memo registered for reuse")
	}
	valid := paginationUint64Literal(-1, 7)
	late, err := share.NewExpressionExecutor(proc, valid)
	paginationCleanup(t, &late)
	require.NoError(t, err)
	require.Equal(t, uint64(7), paginationValue(t, proc, late))
	late.Free()
	late = nil
	require.Zero(t, proc.Mp().CurrNB())
}
