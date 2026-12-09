// Copyright 2022 Matrix Origin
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

package table_function

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(TableFunction)

type TableFunction struct {
	ctr container

	Rets             []*plan.ColDef
	Args             []*plan.Expr
	Attrs            []string
	Params           []byte
	FuncName         string
	Limit            *plan.Expr
	IsSingle         bool
	IndexMaintenance *executor.IndexMaintenanceSpec

	// Named-snapshot read timestamp from the FUNCTION_SCAN node (Node.ScanSnapshot). Set by
	// the planner only, never from TVF arguments (#27941).
	ScanSnapshot *plan.Snapshot

	OffsetTotal [][2]int64
	CanOpt      bool

	vm.OperatorBase
}

func (tableFunction *TableFunction) GetOperatorBase() *vm.OperatorBase {
	return &tableFunction.OperatorBase
}

// CanPruneInputForRejectAll is limited to numeric generate_series calls whose
// arguments cannot produce effects or diagnostics when evaluation is skipped.
func (tableFunction *TableFunction) CanPruneInputForRejectAll() bool {
	if tableFunction.FuncName != "generate_series" || len(tableFunction.Children) != 0 ||
		tableFunction.Limit != nil || len(tableFunction.Args) == 0 || len(tableFunction.Args) > 3 {
		return false
	}
	for i, arg := range tableFunction.Args {
		value, ok := generateSeriesInt64Literal(arg)
		if !ok || (i == 2 && value == 0) {
			return false
		}
	}
	return true
}

func generateSeriesInt64Literal(expr *plan.Expr) (int64, bool) {
	if expr == nil {
		return 0, false
	}
	lit := expr.GetLit()
	if lit == nil || lit.Isnull {
		return 0, false
	}
	switch value := lit.Value.(type) {
	case *plan.Literal_I32Val:
		return int64(value.I32Val), true
	case *plan.Literal_I64Val:
		return value.I64Val, true
	default:
		return 0, false
	}
}

func init() {
	reuse.CreatePool[TableFunction](
		func() *TableFunction {
			return &TableFunction{}
		},
		func(a *TableFunction) {
			*a = TableFunction{}
		},
		reuse.DefaultOptions[TableFunction]().
			WithEnableChecker(),
	)
}

func (tableFunction TableFunction) TypeName() string {
	return opName
}

func NewArgument() *TableFunction {
	return reuse.Alloc[TableFunction](nil)
}

func (tableFunction *TableFunction) Release() {
	if tableFunction != nil {
		reuse.Free(tableFunction, nil)
	}
}

type tvfState interface {
	reset(tf *TableFunction, proc *process.Process)
	start(tf *TableFunction, proc *process.Process, nthRow int, analyzer process.Analyzer) error
	end(tf *TableFunction, proc *process.Process) error
	call(tf *TableFunction, proc *process.Process) (vm.CallResult, error)
	free(tf *TableFunction, proc *process.Process, pipelineFailed bool, err error)
}

type container struct {
	// schema
	retSchema        []types.Type
	executorsForArgs []colexec.ExpressionExecutor

	// next row cursor.   inputBatch holds batch from children cross
	// calls, we do not own it and do not free it.
	nextRow    int
	inputBatch *batch.Batch
	isDone     bool // when table_function op as source op, after give a constant batch first time, set isDone true
	// hold arg vectors, we do not own them and do not free them.
	argVecs []*vector.Vector

	// opaque, each table function has its own state.
	state tvfState
}

// evalLimitExpression evaluates a LIMIT expression once during Prepare. The
// executor is intentionally short-lived: LIMIT is constant for one execution,
// and freeing it here avoids adding another resource to every table-function
// state's Reset/Free lifecycle.
func evalLimitExpression(proc *process.Process, expr *plan.Expr, defaultValue uint64) (uint64, error) {
	if expr == nil {
		return defaultValue, nil
	}
	if literal := expr.GetLit(); literal != nil {
		if literal.Isnull {
			return 0, moerr.NewInvalidInput(proc.Ctx, "LIMIT cannot be NULL")
		}
		if value, ok := literal.Value.(*plan.Literal_U64Val); ok {
			return value.U64Val, nil
		}
		return 0, moerr.NewInvalidInputf(proc.Ctx, "LIMIT must evaluate to uint64, got %s", expr.Typ.String())
	}
	executor, err := colexec.NewExpressionExecutor(proc, expr)
	if err != nil {
		return 0, err
	}
	defer executor.Free()

	vec, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		return 0, err
	}
	if vec == nil || vec.Length() == 0 || vec.IsNull(0) {
		return 0, moerr.NewInvalidInput(proc.Ctx, "LIMIT cannot be NULL")
	}
	if vec.GetType().Oid != types.T_uint64 {
		return 0, moerr.NewInvalidInputf(proc.Ctx, "LIMIT must evaluate to uint64, got %s", vec.GetType().String())
	}
	return vector.MustFixedColWithTypeCheck[uint64](vec)[0], nil
}

func (tableFunction *TableFunction) Reset(proc *process.Process, pipelineFailed bool, err error) {
	if tableFunction == nil {
		return
	}
	tableFunction.ctr.nextRow = 0
	tableFunction.ctr.inputBatch = nil
	tableFunction.ctr.isDone = false
	for i := range tableFunction.ctr.executorsForArgs {
		if tableFunction.ctr.executorsForArgs[i] != nil {
			if i < len(tableFunction.ctr.argVecs) {
				tableFunction.ctr.argVecs[i] = nil
			}
			tableFunction.ctr.executorsForArgs[i].ResetForNextQuery()
		}
	}
	if tableFunction.ctr.state != nil {
		tableFunction.ctr.state.reset(tableFunction, proc)
	}
}

func (tableFunction *TableFunction) Free(proc *process.Process, pipelineFailed bool, err error) {
	if tableFunction == nil {
		return
	}
	tableFunction.ctr.cleanExecutors()
	if tableFunction.ctr.state != nil {
		tableFunction.ctr.state.free(tableFunction, proc, pipelineFailed, err)
	}
}

func (ctr *container) cleanExecutors() {
	for i := range ctr.executorsForArgs {
		if ctr.executorsForArgs[i] != nil {
			if i < len(ctr.argVecs) {
				ctr.argVecs[i] = nil
			}
			ctr.executorsForArgs[i].Free()
		}
	}
	ctr.argVecs = nil
	ctr.executorsForArgs = nil
}

// simple state for table function that only produce one batch.
// but we do not know how to generate the batch, so leave start to each impl.
type simpleOneBatchState struct {
	called bool
	// result batch, we own it.
	batch *batch.Batch
}

func (s *simpleOneBatchState) reset(tf *TableFunction, proc *process.Process) {
	if s.batch != nil {
		s.batch.CleanOnlyData()
	}
}

func (s *simpleOneBatchState) free(tf *TableFunction, proc *process.Process, pipelineFailed bool, err error) {
	if s.batch != nil {
		s.batch.Clean(proc.Mp())
	}
}

func (s *simpleOneBatchState) call(tf *TableFunction, proc *process.Process) (vm.CallResult, error) {
	if s.called {
		return vm.CancelResult, nil
	}
	s.called = true
	if s.batch.RowCount() == 0 {
		return vm.CancelResult, nil
	}
	return vm.CallResult{Status: vm.ExecNext, Batch: s.batch}, nil
}

func (s *simpleOneBatchState) startPreamble(tf *TableFunction, proc *process.Process, nthRow int) {
	_ = proc
	_ = nthRow
	s.called = false
	if s.batch == nil {
		s.batch = tf.createResultBatch(proc.Mp())
	} else {
		s.batch.CleanOnlyData()
	}
}

func (s *simpleOneBatchState) end(tf *TableFunction, proc *process.Process) error {
	return nil
}
