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
	"cmp"
	"math"
	"regexp"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// failingExecutor is a filter that fails with err and may warn.
type failingExecutor struct {
	ExpressionExecutor
	err   error
	warns bool
	calls int
}

func (e *failingExecutor) Eval(proc *process.Process, _ []*batch.Batch, _ *bitmap.Bitmap) (*vector.Vector, error) {
	e.calls++
	if e.warns {
		proc.GetWarningSink().(interface{ AppendWarningCount(uint64) }).AppendWarningCount(1)
	}
	return nil, e.err
}

func retryTestCall(t *testing.T, proc *process.Process, name string, args ...*plan.Expr) *plan.Expr {
	argTypes := make([]types.Type, len(args))
	for i, arg := range args {
		argTypes[i] = types.MustTypeFromPlan(arg.Typ)
	}
	f, err := function.GetFunctionByName(proc.Ctx, name, argTypes)
	require.NoError(t, err)
	ret := f.GetReturnType()
	return &plan.Expr{Typ: ret.PlanType(), Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{Obj: f.GetEncodedOverloadID(), ObjName: name}, Args: args}}}
}

func TestFilterRetry(t *testing.T) {
	proc := testutil.NewProc(t)
	outer := &process.WarningProbe{}
	proc.WarningSink = outer
	column := &plan.Expr{Typ: types.T_int64.ToType().PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	rowError := moerr.NewOutOfRangeNoCtx("int", "")
	rows := func(n int) *batch.Batch {
		bat := batch.NewWithSize(0)
		bat.SetRowCount(n)
		return bat
	}
	columns := []*plan.Expr{column, column, column}
	executor := &failingExecutor{err: rowError}
	postpone := func(r *FilterRetry, pos, n int) bool {
		return r.Postpone(proc, pos, rowError, columns, 0, executor, rows(n), nil)
	}

	t.Run("one filter fails", func(t *testing.T) {
		var r FilterRetry
		order := r.Begin(3)
		require.Equal(t, []int{0, 1, 2}, order)
		require.True(t, postpone(&r, 0, 10))
		require.Equal(t, []int{1, 2, 0}, order)
		require.True(t, r.Retried(0))
		require.False(t, r.Retried(1))
		require.False(t, postpone(&r, 2, 5), "no filter is left to drop the row")
		require.Equal(t, []int{1, 2, 0}, r.Begin(3), "it stays behind for the next batch")
		require.False(t, r.Retried(0))
		r.Reset()
		require.Equal(t, []int{0, 1, 2}, r.Begin(3))
		require.Equal(t, []int{0, 1}, r.Begin(2))
	})
	t.Run("malformed JSON in a row", func(t *testing.T) {
		var r FilterRetry
		order := r.Begin(2)
		err := moerr.NewInvalidJSONTextInParam(proc.Ctx, 1, "json_depth")
		require.True(t, r.Postpone(proc, 0, err, columns[:2], 0, &failingExecutor{err: err}, rows(2), nil))
		require.Equal(t, []int{1, 0}, order)
	})
	t.Run("two filters fail", func(t *testing.T) {
		var r FilterRetry
		order := r.Begin(3)
		require.True(t, postpone(&r, 0, 10))
		require.True(t, postpone(&r, 0, 10))
		require.Equal(t, []int{2, 0, 1}, order)
		// Filter 2 dropped rows: 0 fails again, and 1 may drop its row.
		require.True(t, postpone(&r, 1, 6))
		require.Equal(t, []int{2, 1, 0}, order)
		require.False(t, postpone(&r, 1, 6), "all others failed on the same rows")
	})
	t.Run("the rest dropped no row", func(t *testing.T) {
		var r FilterRetry
		r.Begin(2)
		require.True(t, postpone(&r, 0, 10))
		require.False(t, postpone(&r, 1, 10))
	})
	t.Run("the first error of a batch", func(t *testing.T) {
		result := func(r *FilterRetry, err error) error {
			r.FirstError(&err)
			return err
		}
		later := moerr.NewQueryInterrupted(proc.Ctx)
		var r FilterRetry
		r.Begin(2)
		require.Equal(t, later, result(&r, later), "no filter was postponed")
		require.True(t, postpone(&r, 0, 10))
		require.NoError(t, result(&r, nil))
		require.Equal(t, rowError, result(&r, later))
		r.Begin(2)
		require.Equal(t, later, result(&r, later), "another batch")
		require.True(t, postpone(&r, 0, 10))
		r.Reset()
		r.Begin(2)
		require.Equal(t, later, result(&r, later), "another execution")
	})
	t.Run("a mask selects the rows", func(t *testing.T) {
		mask := &bitmap.Bitmap{}
		mask.InitWithSize(10, proc.Mp())
		defer mask.Free()
		mask.AddRange(0, 4)
		var r FilterRetry
		r.Begin(2)
		require.True(t, r.Postpone(proc, 0, rowError, columns, 0, executor, rows(10), mask))
		require.Equal(t, 4, r.failedAt[0])
	})
	t.Run("not postponed", func(t *testing.T) {
		literal := func(v int64) *plan.Expr {
			return &plan.Expr{Typ: column.Typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: v}}}}
		}
		volatile := retryTestCall(t, proc, "+", column, column)
		volatile.GetF().Args = []*plan.Expr{column, retryTestCall(t, proc, "rand")}
		for name, tc := range map[string]struct {
			err  error
			expr *plan.Expr
			next *plan.Expr
			warn bool
		}{
			"interrupted":                {err: moerr.NewQueryInterrupted(proc.Ctx), expr: column},
			"out of memory":              {err: moerr.NewOOMNoCtx(), expr: column},
			"internal":                   {err: moerr.NewInternalErrorNoCtx("x"), expr: column},
			"cancelled":                  {err: proc.Ctx.Err(), expr: column},
			"no column":                  {err: rowError, expr: literal(1)},
			"volatile function":          {err: rowError, expr: volatile},
			"no expression":              {err: rowError},
			"the next one has an effect": {err: rowError, expr: column, next: volatile},
			"a fixed part fails":         {err: rowError, expr: retryTestCall(t, proc, "+", column, retryTestCall(t, proc, "+", literal(math.MaxInt64), literal(1)))},
			"it warned":                  {err: rowError, expr: column, warn: true},
		} {
			var r FilterRetry
			order := r.Begin(2)
			require.False(t, r.Postpone(proc, 0, tc.err, []*plan.Expr{tc.expr, cmp.Or(tc.next, column)}, 0,
				&failingExecutor{err: tc.err, warns: tc.warn}, rows(1), nil), name)
			require.Equal(t, []int{0, 1}, order, name)
		}
	})
	t.Run("invalid pattern", func(t *testing.T) {
		_, err := regexp.Compile("[")
		var r FilterRetry
		r.Begin(2)
		require.True(t, r.Postpone(proc, 0, err, columns, 0, &failingExecutor{err: err}, rows(1), nil))
	})
	require.False(t, outer.Warned(), "the check for warnings must not add one")
}

func TestCanEvaluateAgain(t *testing.T) {
	proc := testutil.NewProc(t)
	col := func(typ types.T) *plan.Expr {
		return &plan.Expr{Typ: typ.ToType().PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	}
	varchar, enum := col(types.T_varchar), col(types.T_enum)
	for _, expr := range []*plan.Expr{
		col(types.T_int64),
		retryTestCall(t, proc, "abs", col(types.T_int64)),
		retryTestCall(t, proc, "regexp_instr", varchar, varchar),
		retryTestCall(t, proc, "json_extract", varchar, varchar),
		retryTestCall(t, proc, "cast_index_to_value", varchar, enum), // declared volatile
	} {
		reads, again := canEvaluateAgain(expr)
		require.True(t, reads && again, expr.String())
	}
	for _, expr := range []*plan.Expr{
		retryTestCall(t, proc, "rand"),
		retryTestCall(t, proc, "nextval", varchar),
		retryTestCall(t, proc, "sleep", col(types.T_uint64)),
		{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{}}},
		{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{}}},
	} {
		_, again := canEvaluateAgain(expr)
		require.False(t, again, expr.String())
	}
}
