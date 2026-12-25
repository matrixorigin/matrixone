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
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// PaginationExpressionShare owns scalar memo state for one compiled execution.
// Negative AuxIds are immutable plan identities; all mutable values live here.
// The mutex also makes concurrent operator Prepare calls evaluate once.
type PaginationExpressionShare struct {
	mu    sync.Mutex
	memos map[int32]*memoExpressionState
}

func NewPaginationExpressionShare() *PaginationExpressionShare {
	return &PaginationExpressionShare{memos: make(map[int32]*memoExpressionState)}
}

// NewExpressionExecutor builds a scalar executor whose planner memo identities
// are shared with the other pagination owners. Ordinary expression roots keep
// their per-Eval reset; these roots reset only for the next query execution.
func (s *PaginationExpressionShare) NewExpressionExecutor(
	proc *process.Process, expr *plan.Expr,
) (ExpressionExecutor, error) {
	if s == nil {
		return NewExpressionExecutor(proc, expr)
	}
	if err := plan.RequireLegacyCollations(expr); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.memos == nil {
		s.memos = make(map[int32]*memoExpressionState)
	}
	buildCtx := &expressionExecutorBuildContext{
		memos:           s.memos,
		cacheMemoErrors: true,
		valueCalls:      bindValueCalls(nil, expr),
	}
	executor, err := newExpressionExecutorWithAllocation(
		proc, expr, nil, buildCtx, expressionDiagnosticScope{})
	if err != nil {
		// Builders normally free their partial children. If a failure path leaves
		// a newly created state live, it is still owned only by this failed call.
		for _, state := range buildCtx.states {
			if state.executor != nil {
				state.executor.Free()
				state.executor = nil
				state.clear()
			}
		}
		s.pruneFreedMemos()
		return nil, err
	}
	root := buildCtx.root(executor)
	if memoRoot, ok := root.(*memoRootExpressionExecutor); ok {
		memoRoot.preserveMemoAcrossEval = true
	}
	return &paginationExpressionExecutor{executor: root, share: s}, nil
}

// pruneFreedMemos retires identities whose last owner was released. The caller
// holds s.mu, so no new owner can Retain a state while it is being pruned.
func (s *PaginationExpressionShare) pruneFreedMemos() {
	for id, state := range s.memos {
		if state.executor == nil {
			delete(s.memos, id)
		}
	}
}

type paginationExpressionExecutor struct {
	executor ExpressionExecutor
	share    *PaginationExpressionShare
}

func (e *paginationExpressionExecutor) Eval(
	proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap,
) (*vector.Vector, error) {
	e.share.mu.Lock()
	defer e.share.mu.Unlock()
	return e.executor.Eval(proc, batches, selectList)
}

func (e *paginationExpressionExecutor) EvalWithoutResultReusing(
	proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap,
) (*vector.Vector, error) {
	e.share.mu.Lock()
	defer e.share.mu.Unlock()
	return e.executor.EvalWithoutResultReusing(proc, batches, selectList)
}

func (e *paginationExpressionExecutor) ResetForNextQuery() {
	e.share.mu.Lock()
	defer e.share.mu.Unlock()
	e.executor.ResetForNextQuery()
}

func (e *paginationExpressionExecutor) Free() {
	e.share.mu.Lock()
	defer e.share.mu.Unlock()
	e.executor.Free()
	e.share.pruneFreedMemos()
}

func (e *paginationExpressionExecutor) IsColumnExpr() bool {
	return e.executor.IsColumnExpr()
}

func (e *paginationExpressionExecutor) TypeName() string {
	return e.executor.TypeName()
}
