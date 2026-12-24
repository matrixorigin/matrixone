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
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// Issue #30213 / PR #30373: runtime constant folding must not collapse
// per-row STR_TO_DATE diagnostics over multi-row batches, while proven
// warning-free constants still fold.
func TestStrToDateRuntimeWarningFolding(t *testing.T) {
	sval := func(v string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar), Width: int32(len(v))},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: v}}},
		}
	}
	marker := func(oid types.T) *plan.Expr {
		switch oid {
		case types.T_date:
			return &plan.Expr{Typ: plan.Type{Id: int32(oid)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dateval{Dateval: 0}}}}
		case types.T_datetime:
			return &plan.Expr{Typ: plan.Type{Id: int32(oid)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Datetimeval{Datetimeval: 0}}}}
		case types.T_time:
			return &plan.Expr{Typ: plan.Type{Id: int32(oid)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Timeval{Timeval: 0}}}}
		default:
			t.Fatalf("unexpected marker type %v", oid)
			return nil
		}
	}
	makeExpr := func(val, fmtStr string, overloadIdx int32, retT types.T) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(retT)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.STR_TO_DATE, overloadIdx), ObjName: "str_to_date"},
				Args: []*plan.Expr{sval(val), sval(fmtStr), marker(retT)},
			}},
		}
	}

	for _, tc := range []struct {
		name         string
		expr         *plan.Expr
		wantWarnings uint64
		wantFold     bool
	}{
		{"invalid date warns per row", makeExpr("2024-02-31", "%Y-%m-%d", 1, types.T_date), 3, false},
		{"trailing datetime warns per row", makeExpr("2024-01-02 10:30:45xyz", "%Y-%m-%d %H:%i:%s", 0, types.T_datetime), 3, false},
		{"invalid time warns per row", makeExpr("25:61:00", "%H:%i:%s", 2, types.T_time), 3, false},
		{"valid date folds", makeExpr("2024-01-02", "%Y-%m-%d", 1, types.T_date), 0, true},
		{"valid datetime folds", makeExpr("2024-01-02 10:30:45", "%Y-%m-%d %H:%i:%s", 0, types.T_datetime), 0, true},
		{"valid time folds", makeExpr("10:30:45", "%H:%i:%s", 2, types.T_time), 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			proc.SetStmtProfile(&process.StmtProfile{})
			proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
			proc.SetBaseProcessRunningStatus(true)
			budget := process.NewWarningDiagnosticBudget(16 << 10)
			warnings := process.NewWarningDiagnosticBatch(16, true, budget)
			proc.SetWarningDiagnosticBatch(warnings)

			executor, err := NewExpressionExecutor(proc, tc.expr)
			require.NoError(t, err)
			defer executor.Free()

			input := batch.New(nil)
			input.SetRowCount(3)
			result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.Equal(t, 3, result.Length())
			require.Equal(t, tc.wantFold, executor.(*FunctionExpressionExecutor).folded.canFold)

			total, _, owner, charge, _ := warnings.Take()
			if charge != 0 {
				owner.Release(charge)
			}
			require.Equal(t, tc.wantWarnings, total)
			require.Zero(t, budget.Used())
		})
	}
}

func TestLogicalShortCircuitSkipsDiagnosticOperands(t *testing.T) {
	ctx := context.Background()
	sval := func(v string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar), Width: int32(len(v))},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: v}}},
		}
	}
	bval := func(v bool) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Bval{Bval: v}}},
		}
	}
	bnull := func() *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
		}
	}
	boolCol := func(pos int32, name string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: pos, Name: name}},
		}
	}
	varcharCol := func(pos int32, name string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar), Width: 64},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: pos, Name: name}},
		}
	}
	strToDateDate := func(valExpr *plan.Expr) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_date)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.STR_TO_DATE, 1), ObjName: "str_to_date"},
				Args: []*plan.Expr{
					valExpr,
					sval("%Y-%m-%d"),
					{Typ: plan.Type{Id: int32(types.T_date)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dateval{Dateval: 0}}}},
				},
			}},
		}
	}
	isNotNullFn, err := function.GetFunctionByName(ctx, "isnotnull", []types.Type{types.T_date.ToType()})
	require.NoError(t, err)
	isNotNull := func(arg *plan.Expr) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: isNotNullFn.GetEncodedOverloadID(), ObjName: "isnotnull"},
				Args: []*plan.Expr{arg},
			}},
		}
	}
	logicalExpr := func(op string, args ...*plan.Expr) *plan.Expr {
		var fid int32 = function.AND
		if op == "or" {
			fid = function.OR
		}
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(fid, 0), ObjName: op},
				Args: args,
			}},
		}
	}

	newProcWithWarnings := func(t *testing.T) (*process.Process, func() (uint64, []process.WarningDiagnostic)) {
		t.Helper()
		proc := testutil.NewProcess(t)
		t.Cleanup(func() { proc.Free() })
		proc.SetStmtProfile(&process.StmtProfile{})
		proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
		proc.SetBaseProcessRunningStatus(true)
		budget := process.NewWarningDiagnosticBudget(16 << 10)
		warnings := process.NewWarningDiagnosticBatch(16, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)
		return proc, func() (uint64, []process.WarningDiagnostic) {
			total, rows, owner, charge, _ := warnings.Take()
			copied := append([]process.WarningDiagnostic(nil), rows...)
			if charge != 0 {
				owner.Release(charge)
			}
			require.Zero(t, budget.Used())
			warnings = process.NewWarningDiagnosticBatch(16, true, budget)
			proc.SetWarningDiagnosticBatch(warnings)
			return total, copied
		}
	}

	makeBoolVarcharBatch := func(t *testing.T, proc *process.Process, flags []*bool, raws []string) *batch.Batch {
		t.Helper()
		require.Equal(t, len(flags), len(raws))
		bat := batch.NewWithSize(2)
		bvec := vector.NewVec(types.T_bool.ToType())
		svec := vector.NewVec(types.T_varchar.ToType())
		for i := range flags {
			if flags[i] == nil {
				require.NoError(t, vector.AppendFixed(bvec, false, true, proc.Mp()))
			} else {
				require.NoError(t, vector.AppendFixed(bvec, *flags[i], false, proc.Mp()))
			}
			require.NoError(t, vector.AppendBytes(svec, []byte(raws[i]), false, proc.Mp()))
		}
		bat.Vecs[0] = bvec
		bat.Vecs[1] = svec
		bat.SetRowCount(len(flags))
		t.Cleanup(func() { bat.Clean(proc.Mp()) })
		return bat
	}

	bPtr := func(v bool) *bool { return &v }
	requireBoolVec := func(t *testing.T, vec *vector.Vector, want []*bool) {
		t.Helper()
		require.Equal(t, len(want), vec.Length())
		bs := vector.GenerateFunctionFixedTypeParameter[bool](vec)
		for i, exp := range want {
			got, isNull := bs.GetValue(uint64(i))
			if exp == nil {
				require.True(t, isNull, "row %d expected NULL", i)
			} else {
				require.False(t, isNull, "row %d expected non-NULL %v", i, *exp)
				require.Equal(t, *exp, got, "row %d mismatch", i)
			}
		}
	}

	t.Run("dynamic_or_short_circuit_skips_warned_rows", func(t *testing.T) {
		proc, takeWarnings := newProcWithWarnings(t)
		bat := makeBoolVarcharBatch(t, proc,
			[]*bool{bPtr(true), bPtr(false), nil, bPtr(false)},
			[]string{"2024-02-31", "2024-01-02", "2024-01-02", "2024-01-02xyz"},
		)
		expr := logicalExpr("or", boolCol(0, "flag"), isNotNull(strToDateDate(varcharCol(1, "raw"))))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		requireBoolVec(t, res, []*bool{bPtr(true), bPtr(true), bPtr(true), bPtr(true)})

		total, rows := takeWarnings()
		require.EqualValues(t, 1, total)
		require.Len(t, rows, 1)
		require.EqualValues(t, 1292, rows[0].Code)
	})

	t.Run("dynamic_and_short_circuit_and_3valued_null", func(t *testing.T) {
		proc, takeWarnings := newProcWithWarnings(t)
		bat := makeBoolVarcharBatch(t, proc,
			[]*bool{bPtr(false), bPtr(true), nil, bPtr(false)},
			[]string{"2024-02-31", "2024-01-02", "not-a-date", "2024-01-02xyz"},
		)
		expr := logicalExpr("and", boolCol(0, "flag"), isNotNull(strToDateDate(varcharCol(1, "raw"))))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		// Row 0: FALSE AND <skip> = FALSE; Row 1: TRUE AND TRUE = TRUE;
		// Row 2: NULL AND FALSE = FALSE (must warn 1411); Row 3: FALSE AND <skip> = FALSE.
		requireBoolVec(t, res, []*bool{bPtr(false), bPtr(true), bPtr(false), bPtr(false)})

		total, rows := takeWarnings()
		require.EqualValues(t, 1, total)
		require.Len(t, rows, 1)
		require.EqualValues(t, 1411, rows[0].Code)
	})

	t.Run("all_rows_skipped_multi_batch_reset_and_partial_selectList", func(t *testing.T) {
		proc, takeWarnings := newProcWithWarnings(t)
		expr := logicalExpr("and", boolCol(0, "flag"), isNotNull(strToDateDate(varcharCol(1, "raw"))))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		// Batch 1: every row short-circuits (0 warnings).
		bat1 := makeBoolVarcharBatch(t, proc,
			[]*bool{bPtr(false), bPtr(false)},
			[]string{"2024-02-31", "not-a-date"},
		)
		res, err := executor.Eval(proc, []*batch.Batch{bat1}, nil)
		require.NoError(t, err)
		requireBoolVec(t, res, []*bool{bPtr(false), bPtr(false)})
		total, _ := takeWarnings()
		require.Zero(t, total)

		// Batch 2 on same executor: row 0 evaluates RHS (1 warning), row 1 skips.
		bat2 := makeBoolVarcharBatch(t, proc,
			[]*bool{bPtr(true), bPtr(false)},
			[]string{"2024-02-31", "not-a-date"},
		)
		res, err = executor.Eval(proc, []*batch.Batch{bat2}, nil)
		require.NoError(t, err)
		requireBoolVec(t, res, []*bool{bPtr(false), bPtr(false)})
		total, rows := takeWarnings()
		require.EqualValues(t, 1, total)
		require.Len(t, rows, 1)
		require.Contains(t, rows[0].Message, "2024-02-31")

		// After ResetForNextQuery with incoming partial selectList: only row 1 runs.
		executor.ResetForNextQuery()
		bat3 := makeBoolVarcharBatch(t, proc,
			[]*bool{bPtr(true), bPtr(true)},
			[]string{"2024-02-31", "not-a-date"},
		)
		res, err = executor.Eval(proc, []*batch.Batch{bat3}, []bool{false, true})
		require.NoError(t, err)
		requireBoolVec(t, res, []*bool{nil, bPtr(false)})
		total, rows = takeWarnings()
		require.EqualValues(t, 1, total)
		require.Len(t, rows, 1)
		require.Contains(t, rows[0].Message, "not-a-date")
	})

	t.Run("constant_logical_short_circuit_folding", func(t *testing.T) {
		invalidPred := func() *plan.Expr {
			return isNotNull(strToDateDate(sval("2024-02-31")))
		}
		for _, tc := range []struct {
			name         string
			expr         *plan.Expr
			wantFold     bool
			wantVal      bool
			wantWarnings uint64
		}{
			{"false_and_invalid_folds_zero_warnings", logicalExpr("and", bval(false), invalidPred()), true, false, 0},
			{"true_or_invalid_folds_zero_warnings", logicalExpr("or", bval(true), invalidPred()), true, true, 0},
			{"true_and_invalid_warns_per_row", logicalExpr("and", bval(true), invalidPred()), false, false, 3},
			{"null_and_invalid_warns_per_row", logicalExpr("and", bnull(), invalidPred()), false, false, 3},
			{"invalid_and_false_evaluates_lhs_per_row", logicalExpr("and", invalidPred(), bval(false)), false, false, 3},
		} {
			t.Run(tc.name, func(t *testing.T) {
				proc, takeWarnings := newProcWithWarnings(t)
				executor, err := NewExpressionExecutor(proc, tc.expr)
				require.NoError(t, err)
				defer executor.Free()

				input := batch.New(nil)
				input.SetRowCount(3)
				res, err := executor.Eval(proc, []*batch.Batch{input}, nil)
				require.NoError(t, err)
				require.Equal(t, tc.wantFold, executor.(*FunctionExpressionExecutor).folded.canFold)
				requireBoolVec(t, res, []*bool{bPtr(tc.wantVal), bPtr(tc.wantVal), bPtr(tc.wantVal)})
				total, _ := takeWarnings()
				require.EqualValues(t, tc.wantWarnings, total)
			})
		}
	})

	isNullFn, err := function.GetFunctionByName(ctx, "isnull", []types.Type{types.T_date.ToType()})
	require.NoError(t, err)
	isNull := func(arg *plan.Expr) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: isNullFn.GetEncodedOverloadID(), ObjName: "isnull"},
				Args: []*plan.Expr{arg},
			}},
		}
	}
	eqInt64Fn, err := function.GetFunctionByName(ctx, "=", []types.Type{types.T_int64.ToType(), types.T_int64.ToType()})
	require.NoError(t, err)
	eqInt64 := func(lhs, rhs *plan.Expr) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: eqInt64Fn.GetEncodedOverloadID(), ObjName: "="},
				Args: []*plan.Expr{lhs, rhs},
			}},
		}
	}
	inDateFn, err := function.GetFunctionByName(ctx, "in", []types.Type{types.T_date.ToType(), types.T_date.ToType()})
	require.NoError(t, err)
	inDateList := func(lhs *plan.Expr, items ...*plan.Expr) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: inDateFn.GetEncodedOverloadID(), ObjName: "in"},
				Args: []*plan.Expr{
					lhs,
					{
						Typ:  plan.Type{Id: int32(types.T_date)},
						Expr: &plan.Expr_List{List: &plan.ExprList{List: items}},
					},
				},
			}},
		}
	}
	int64Col := func(pos int32, name string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: pos, Name: name}},
		}
	}
	int64Lit := func(v int64) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: v}}},
		}
	}
	dateCol := func(pos int32, name string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_date)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: pos, Name: name}},
		}
	}
	dateLit := func(d types.Date) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_date)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dateval{Dateval: int32(d)}}},
		}
	}

	t.Run("nested_and_or_short_circuit_skips_diagnostic_rows", func(t *testing.T) {
		proc, takeWarnings := newProcWithWarnings(t)
		iPtr := func(v int64) *int64 { return &v }
		flags := []*bool{bPtr(false), bPtr(true), bPtr(true), nil, bPtr(true)}
		as := []*int64{iPtr(0), iPtr(1), iPtr(0), iPtr(0), nil}
		raws := []string{"2024-02-31", "not-a-date", "2024-01-02xyz", "2024-02-31", "2024-02-31"}

		bat := batch.NewWithSize(3)
		bvec := vector.NewVec(types.T_bool.ToType())
		ivec := vector.NewVec(types.T_int64.ToType())
		svec := vector.NewVec(types.T_varchar.ToType())
		for i := range flags {
			if flags[i] == nil {
				require.NoError(t, vector.AppendFixed(bvec, false, true, proc.Mp()))
			} else {
				require.NoError(t, vector.AppendFixed(bvec, *flags[i], false, proc.Mp()))
			}
			if as[i] == nil {
				require.NoError(t, vector.AppendFixed(ivec, int64(0), true, proc.Mp()))
			} else {
				require.NoError(t, vector.AppendFixed(ivec, *as[i], false, proc.Mp()))
			}
			require.NoError(t, vector.AppendBytes(svec, []byte(raws[i]), false, proc.Mp()))
		}
		bat.Vecs[0], bat.Vecs[1], bat.Vecs[2] = bvec, ivec, svec
		bat.SetRowCount(len(flags))
		t.Cleanup(func() { bat.Clean(proc.Mp()) })

		// enabled AND (a = 1 OR STR_TO_DATE(raw, '%Y-%m-%d') IS NULL)
		expr := logicalExpr("and",
			boolCol(0, "enabled"),
			logicalExpr("or",
				eqInt64(int64Col(1, "a"), int64Lit(1)),
				isNull(strToDateDate(varcharCol(2, "raw"))),
			),
		)
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		// Row 0: FALSE AND <skip> = FALSE (0 warnings)
		// Row 1: TRUE AND (TRUE OR <skip>) = TRUE (0 warnings)
		// Row 2: TRUE AND (FALSE OR FALSE) = FALSE (1292)
		// Row 3: NULL AND (FALSE OR TRUE) = NULL (1411)
		// Row 4: TRUE AND (NULL OR TRUE) = TRUE (1411)
		requireBoolVec(t, res, []*bool{bPtr(false), bPtr(true), bPtr(false), nil, bPtr(true)})

		total, rows := takeWarnings()
		require.EqualValues(t, 3, total)
		require.Len(t, rows, 3)
		require.EqualValues(t, 1292, rows[0].Code)
		require.EqualValues(t, 1411, rows[1].Code)
		require.EqualValues(t, 1411, rows[2].Code)
	})

	t.Run("outer_and_inner_lhs_diagnostic_short_circuits", func(t *testing.T) {
		proc, takeWarnings := newProcWithWarnings(t)
		bat := batch.NewWithSize(3)
		bvec0 := vector.NewVec(types.T_bool.ToType())
		bvec1 := vector.NewVec(types.T_bool.ToType())
		svec := vector.NewVec(types.T_varchar.ToType())
		for _, v := range []bool{false, true, true} {
			require.NoError(t, vector.AppendFixed(bvec0, v, false, proc.Mp()))
		}
		for _, v := range []bool{true, true, false} {
			require.NoError(t, vector.AppendFixed(bvec1, v, false, proc.Mp()))
		}
		for _, s := range []string{"2024-02-31", "2024-02-31", "2024-01-02"} {
			require.NoError(t, vector.AppendBytes(svec, []byte(s), false, proc.Mp()))
		}
		bat.Vecs[0], bat.Vecs[1], bat.Vecs[2] = bvec0, bvec1, svec
		bat.SetRowCount(3)
		t.Cleanup(func() { bat.Clean(proc.Mp()) })

		// enabled AND (STR_TO_DATE(raw, '%Y-%m-%d') IS NULL AND flag2)
		// Inner AND has diagnostics only in operand 0; outer AND must still detect
		// subtree diagnostics and pass a partial selectList to mask row 0.
		expr := logicalExpr("and",
			boolCol(0, "enabled"),
			logicalExpr("and",
				isNull(strToDateDate(varcharCol(2, "raw"))),
				boolCol(1, "flag2"),
			),
		)
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		requireBoolVec(t, res, []*bool{bPtr(false), bPtr(true), bPtr(false)})

		total, rows := takeWarnings()
		require.EqualValues(t, 1, total)
		require.Len(t, rows, 1)
		require.EqualValues(t, 1411, rows[0].Code)
		require.Contains(t, rows[0].Message, "2024-02-31")
	})

	t.Run("and_with_diagnostic_in_list_short_circuits", func(t *testing.T) {
		proc, takeWarnings := newProcWithWarnings(t)
		validDate, parseErr := types.ParseDateCast("2024-01-01")
		require.NoError(t, parseErr)

		// enabled AND (dt IN (STR_TO_DATE('2024-02-31', '%Y-%m-%d'), DATE '2024-01-01'))
		expr := logicalExpr("and",
			boolCol(0, "enabled"),
			inDateList(
				dateCol(1, "dt"),
				strToDateDate(sval("2024-02-31")),
				dateLit(validDate),
			),
		)
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		makeBatch := func(flags []bool) *batch.Batch {
			bat := batch.NewWithSize(2)
			bvec := vector.NewVec(types.T_bool.ToType())
			dvec := vector.NewVec(types.T_date.ToType())
			for _, f := range flags {
				require.NoError(t, vector.AppendFixed(bvec, f, false, proc.Mp()))
				require.NoError(t, vector.AppendFixed(dvec, validDate, false, proc.Mp()))
			}
			bat.Vecs[0], bat.Vecs[1] = bvec, dvec
			bat.SetRowCount(len(flags))
			t.Cleanup(func() { bat.Clean(proc.Mp()) })
			return bat
		}

		// All rows short-circuited: IN list must not run -> 0 warnings.
		res, err := executor.Eval(proc, []*batch.Batch{makeBatch([]bool{false, false})}, nil)
		require.NoError(t, err)
		requireBoolVec(t, res, []*bool{bPtr(false), bPtr(false)})
		total, _ := takeWarnings()
		require.Zero(t, total)

		// Mixed rows: only row 1 runs -> 1 warning (1411).
		res, err = executor.Eval(proc, []*batch.Batch{makeBatch([]bool{false, true})}, nil)
		require.NoError(t, err)
		requireBoolVec(t, res, []*bool{bPtr(false), bPtr(true)})
		total, rows := takeWarnings()
		require.EqualValues(t, 1, total)
		require.Len(t, rows, 1)
		require.EqualValues(t, 1411, rows[0].Code)
	})
}

func TestLogicalDiagnosticFreeUsesDirectVectorEval(t *testing.T) {
	ctx := context.Background()
	const (
		rowCount           = 8192
		payloadSize        = 1024
		maxDirectEvalBytes = 1 << 20 // 1 MiB ceiling; vector.Union on 8192x1KiB copies >8 MiB
	)
	widePayload := strings.Repeat("x", payloadSize)

	lengthFn, err := function.GetFunctionByName(ctx, "length", []types.Type{types.T_varchar.ToType()})
	require.NoError(t, err)
	gtFn, err := function.GetFunctionByName(ctx, ">", []types.Type{types.T_int64.ToType(), types.T_int64.ToType()})
	require.NoError(t, err)
	isNullFn, err := function.GetFunctionByName(ctx, "isnull", []types.Type{types.T_date.ToType()})
	require.NoError(t, err)

	boolCol := func(pos int32, name string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: pos, Name: name}},
		}
	}
	varcharCol := func(pos int32, name string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar), Width: 2048},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: pos, Name: name}},
		}
	}
	sval := func(v string) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar), Width: int32(len(v))},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: v}}},
		}
	}
	lengthGtZero := func(col *plan.Expr) *plan.Expr {
		lengthExpr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: lengthFn.GetEncodedOverloadID(), ObjName: "length"},
				Args: []*plan.Expr{col},
			}},
		}
		zeroExpr := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}},
		}
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: gtFn.GetEncodedOverloadID(), ObjName: ">"},
				Args: []*plan.Expr{lengthExpr, zeroExpr},
			}},
		}
	}
	strToDateIsNull := func(col *plan.Expr) *plan.Expr {
		stdExpr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_date)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.STR_TO_DATE, 1), ObjName: "str_to_date"},
				Args: []*plan.Expr{
					col,
					sval("%Y-%m-%d"),
					{Typ: plan.Type{Id: int32(types.T_date)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dateval{Dateval: 0}}}},
				},
			}},
		}
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: isNullFn.GetEncodedOverloadID(), ObjName: "isnull"},
				Args: []*plan.Expr{stdExpr},
			}},
		}
	}
	logicalExpr := func(op string, args ...*plan.Expr) *plan.Expr {
		var fid int32 = function.AND
		if op == "or" {
			fid = function.OR
		}
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(fid, 0), ObjName: op},
				Args: args,
			}},
		}
	}
	var findFuncByID func(exec ExpressionExecutor, fid int32) *FunctionExpressionExecutor
	findFuncByID = func(exec ExpressionExecutor, fid int32) *FunctionExpressionExecutor {
		fn, ok := exec.(*FunctionExpressionExecutor)
		if !ok {
			return nil
		}
		if fn.fid == fid {
			return fn
		}
		for _, child := range fn.parameterExecutor {
			if found := findFuncByID(child, fid); found != nil {
				return found
			}
		}
		return nil
	}
	bPtr := func(v bool) *bool { return &v }
	requireBoolAt := func(t *testing.T, vec *vector.Vector, row int, want *bool) {
		t.Helper()
		bs := vector.GenerateFunctionFixedTypeParameter[bool](vec)
		got, isNull := bs.GetValue(uint64(row))
		if want == nil {
			require.True(t, isNull, "row %d expected NULL", row)
		} else {
			require.False(t, isNull, "row %d expected non-NULL %v", row, *want)
			require.Equal(t, *want, got, "row %d mismatch", row)
		}
	}
	assertNoPayloadCopy := func(t *testing.T, executor ExpressionExecutor, mpDelta int64) {
		t.Helper()
		lengthExec := findFuncByID(executor, function.LENGTH)
		require.NotNil(t, lengthExec)
		require.Empty(t, lengthExec.selectedParameterVectors, "diagnostic-free LENGTH must not compact wide VARCHAR inputs via vector.Union")
		require.Nil(t, lengthExec.selectedResult, "diagnostic-free LENGTH must not allocate partial-selection scatter buffers")
		retained, ok := ExpressionExecutorRetainedBytes(executor)
		require.True(t, ok)
		require.Less(t, retained, uint64(maxDirectEvalBytes), "executor retained bytes=%d should not copy 8192x1KiB VARCHAR payload", retained)
		require.Less(t, mpDelta, int64(maxDirectEvalBytes), "mpool eval delta=%d should not copy 8192x1KiB VARCHAR payload", mpDelta)
	}

	t.Run("and_mixed_selection_wide_varchar_no_copy", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()

		bat := batch.NewWithSize(2)
		bvec := vector.NewVec(types.T_bool.ToType())
		svec := vector.NewVec(types.T_varchar.ToType())
		for i := 0; i < rowCount; i++ {
			switch i {
			case 0: // FALSE AND TRUE = FALSE
				require.NoError(t, vector.AppendFixed(bvec, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(widePayload), false, proc.Mp()))
			case 1: // NULL AND TRUE = NULL
				require.NoError(t, vector.AppendFixed(bvec, false, true, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(widePayload), false, proc.Mp()))
			case 2: // TRUE AND FALSE = FALSE
				require.NoError(t, vector.AppendFixed(bvec, true, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(""), false, proc.Mp()))
			case 3: // NULL AND FALSE = FALSE
				require.NoError(t, vector.AppendFixed(bvec, false, true, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(""), false, proc.Mp()))
			default: // TRUE AND TRUE = TRUE
				require.NoError(t, vector.AppendFixed(bvec, true, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(widePayload), false, proc.Mp()))
			}
		}
		bat.Vecs[0], bat.Vecs[1] = bvec, svec
		bat.SetRowCount(rowCount)
		defer bat.Clean(proc.Mp())

		expr := logicalExpr("and", boolCol(0, "enabled"), lengthGtZero(varcharCol(1, "payload")))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		beforeEval := proc.Mp().CurrNB()
		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		mpDelta := proc.Mp().CurrNB() - beforeEval

		assertNoPayloadCopy(t, executor, mpDelta)
		require.Equal(t, rowCount, res.Length())
		requireBoolAt(t, res, 0, bPtr(false))
		requireBoolAt(t, res, 1, nil)
		requireBoolAt(t, res, 2, bPtr(false))
		requireBoolAt(t, res, 3, bPtr(false))
		for i := 4; i < rowCount; i++ {
			requireBoolAt(t, res, i, bPtr(true))
		}
	})

	t.Run("or_mixed_selection_wide_varchar_no_copy", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()

		bat := batch.NewWithSize(2)
		bvec := vector.NewVec(types.T_bool.ToType())
		svec := vector.NewVec(types.T_varchar.ToType())
		for i := 0; i < rowCount; i++ {
			switch i {
			case 0: // TRUE OR TRUE = TRUE
				require.NoError(t, vector.AppendFixed(bvec, true, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(widePayload), false, proc.Mp()))
			case 1: // NULL OR TRUE = TRUE
				require.NoError(t, vector.AppendFixed(bvec, false, true, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(widePayload), false, proc.Mp()))
			case 2: // FALSE OR FALSE = FALSE
				require.NoError(t, vector.AppendFixed(bvec, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(""), false, proc.Mp()))
			case 3: // NULL OR FALSE = NULL
				require.NoError(t, vector.AppendFixed(bvec, false, true, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(""), false, proc.Mp()))
			default: // FALSE OR TRUE = TRUE
				require.NoError(t, vector.AppendFixed(bvec, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(widePayload), false, proc.Mp()))
			}
		}
		bat.Vecs[0], bat.Vecs[1] = bvec, svec
		bat.SetRowCount(rowCount)
		defer bat.Clean(proc.Mp())

		expr := logicalExpr("or", boolCol(0, "enabled"), lengthGtZero(varcharCol(1, "payload")))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		beforeEval := proc.Mp().CurrNB()
		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		mpDelta := proc.Mp().CurrNB() - beforeEval

		assertNoPayloadCopy(t, executor, mpDelta)
		require.Equal(t, rowCount, res.Length())
		requireBoolAt(t, res, 0, bPtr(true))
		requireBoolAt(t, res, 1, bPtr(true))
		requireBoolAt(t, res, 2, bPtr(false))
		requireBoolAt(t, res, 3, nil)
		for i := 4; i < rowCount; i++ {
			requireBoolAt(t, res, i, bPtr(true))
		}
	})

	t.Run("nested_diagnostic_free_and_or_no_copy", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()

		bat := batch.NewWithSize(3)
		bvec0 := vector.NewVec(types.T_bool.ToType())
		bvec1 := vector.NewVec(types.T_bool.ToType())
		svec := vector.NewVec(types.T_varchar.ToType())
		for i := 0; i < rowCount; i++ {
			switch i {
			case 0: // FALSE AND (FALSE OR TRUE) = FALSE
				require.NoError(t, vector.AppendFixed(bvec0, false, false, proc.Mp()))
				require.NoError(t, vector.AppendFixed(bvec1, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(widePayload), false, proc.Mp()))
			case 1: // TRUE AND (TRUE OR TRUE) = TRUE
				require.NoError(t, vector.AppendFixed(bvec0, true, false, proc.Mp()))
				require.NoError(t, vector.AppendFixed(bvec1, true, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(widePayload), false, proc.Mp()))
			case 2: // TRUE AND (FALSE OR FALSE) = FALSE
				require.NoError(t, vector.AppendFixed(bvec0, true, false, proc.Mp()))
				require.NoError(t, vector.AppendFixed(bvec1, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(""), false, proc.Mp()))
			case 3: // TRUE AND (NULL OR FALSE) = NULL
				require.NoError(t, vector.AppendFixed(bvec0, true, false, proc.Mp()))
				require.NoError(t, vector.AppendFixed(bvec1, false, true, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(""), false, proc.Mp()))
			case 4: // NULL AND (FALSE OR FALSE) = FALSE
				require.NoError(t, vector.AppendFixed(bvec0, false, true, proc.Mp()))
				require.NoError(t, vector.AppendFixed(bvec1, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(""), false, proc.Mp()))
			default: // TRUE AND (FALSE OR TRUE) = TRUE
				require.NoError(t, vector.AppendFixed(bvec0, true, false, proc.Mp()))
				require.NoError(t, vector.AppendFixed(bvec1, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(svec, []byte(widePayload), false, proc.Mp()))
			}
		}
		bat.Vecs[0], bat.Vecs[1], bat.Vecs[2] = bvec0, bvec1, svec
		bat.SetRowCount(rowCount)
		defer bat.Clean(proc.Mp())

		expr := logicalExpr("and",
			boolCol(0, "enabled"),
			logicalExpr("or", boolCol(1, "flag2"), lengthGtZero(varcharCol(2, "payload"))),
		)
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		beforeEval := proc.Mp().CurrNB()
		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		mpDelta := proc.Mp().CurrNB() - beforeEval

		assertNoPayloadCopy(t, executor, mpDelta)
		requireBoolAt(t, res, 0, bPtr(false))
		requireBoolAt(t, res, 1, bPtr(true))
		requireBoolAt(t, res, 2, bPtr(false))
		requireBoolAt(t, res, 3, nil)
		requireBoolAt(t, res, 4, bPtr(false))
		for i := 5; i < rowCount; i++ {
			requireBoolAt(t, res, i, bPtr(true))
		}
	})

	t.Run("lhs_diagnostic_rhs_wide_varchar_no_copy", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.SetStmtProfile(&process.StmtProfile{})
		proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
		proc.SetBaseProcessRunningStatus(true)
		budget := process.NewWarningDiagnosticBudget(16 << 10)
		warnings := process.NewWarningDiagnosticBatch(16, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)

		bat := batch.NewWithSize(2)
		rawVec := vector.NewVec(types.T_varchar.ToType())
		payloadVec := vector.NewVec(types.T_varchar.ToType())
		for i := 0; i < rowCount; i++ {
			switch i {
			case 0: // valid date -> IS NULL is FALSE -> FALSE AND TRUE = FALSE
				require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-01-02"), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
			case 1: // invalid date -> warns 1411, IS NULL is TRUE -> TRUE AND TRUE = TRUE
				require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-02-31"), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
			case 2: // NULL -> IS NULL is TRUE, 0 warnings -> TRUE AND FALSE = FALSE
				require.NoError(t, vector.AppendBytes(rawVec, nil, true, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(""), false, proc.Mp()))
			default: // NULL -> IS NULL is TRUE, 0 warnings -> TRUE AND TRUE = TRUE
				require.NoError(t, vector.AppendBytes(rawVec, nil, true, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
			}
		}
		bat.Vecs[0], bat.Vecs[1] = rawVec, payloadVec
		bat.SetRowCount(rowCount)
		defer bat.Clean(proc.Mp())

		expr := logicalExpr("and", strToDateIsNull(varcharCol(0, "raw")), lengthGtZero(varcharCol(1, "payload")))
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		beforeEval := proc.Mp().CurrNB()
		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		mpDelta := proc.Mp().CurrNB() - beforeEval

		assertNoPayloadCopy(t, executor, mpDelta)
		requireBoolAt(t, res, 0, bPtr(false))
		requireBoolAt(t, res, 1, bPtr(true))
		requireBoolAt(t, res, 2, bPtr(false))
		for i := 3; i < rowCount; i++ {
			requireBoolAt(t, res, i, bPtr(true))
		}

		total, rows, owner, charge, _ := warnings.Take()
		if charge != 0 {
			owner.Release(charge)
		}
		require.EqualValues(t, 1, total)
		require.Len(t, rows, 1)
		require.EqualValues(t, 1411, rows[0].Code)
		require.Contains(t, rows[0].Message, "2024-02-31")
		require.Zero(t, budget.Used())
	})

	t.Run("multiary_and_pure_middle_no_copy_diagnostic_tail_masked", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.SetStmtProfile(&process.StmtProfile{})
		proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
		proc.SetBaseProcessRunningStatus(true)
		budget := process.NewWarningDiagnosticBudget(16 << 10)
		warnings := process.NewWarningDiagnosticBatch(16, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)

		bat := batch.NewWithSize(3)
		bvec := vector.NewVec(types.T_bool.ToType())
		payloadVec := vector.NewVec(types.T_varchar.ToType())
		rawVec := vector.NewVec(types.T_varchar.ToType())
		for i := 0; i < rowCount; i++ {
			switch i {
			case 0: // enabled=FALSE -> skips STR_TO_DATE (0 warnings)
				require.NoError(t, vector.AppendFixed(bvec, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-02-31"), false, proc.Mp()))
			case 1: // enabled=TRUE, LENGTH=0 -> FALSE short-circuits STR_TO_DATE (0 warnings)
				require.NoError(t, vector.AppendFixed(bvec, true, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(""), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, []byte("not-a-date"), false, proc.Mp()))
			case 2: // enabled=TRUE, LENGTH>0 -> STR_TO_DATE evaluates and warns 1411
				require.NoError(t, vector.AppendFixed(bvec, true, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-02-31"), false, proc.Mp()))
			case 3: // enabled=NULL, LENGTH>0, valid date -> NULL AND TRUE AND FALSE = FALSE (0 warnings)
				require.NoError(t, vector.AppendFixed(bvec, false, true, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-01-02"), false, proc.Mp()))
			default: // enabled=TRUE, LENGTH>0, raw=NULL -> TRUE (0 warnings)
				require.NoError(t, vector.AppendFixed(bvec, true, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, nil, true, proc.Mp()))
			}
		}
		bat.Vecs[0], bat.Vecs[1], bat.Vecs[2] = bvec, payloadVec, rawVec
		bat.SetRowCount(rowCount)
		defer bat.Clean(proc.Mp())

		expr := logicalExpr("and",
			boolCol(0, "enabled"),
			lengthGtZero(varcharCol(1, "payload")),
			strToDateIsNull(varcharCol(2, "raw")),
		)
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		beforeEval := proc.Mp().CurrNB()
		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		mpDelta := proc.Mp().CurrNB() - beforeEval

		assertNoPayloadCopy(t, executor, mpDelta)
		requireBoolAt(t, res, 0, bPtr(false))
		requireBoolAt(t, res, 1, bPtr(false))
		requireBoolAt(t, res, 2, bPtr(true))
		requireBoolAt(t, res, 3, bPtr(false))
		for i := 4; i < rowCount; i++ {
			requireBoolAt(t, res, i, bPtr(true))
		}

		total, rows, owner, charge, _ := warnings.Take()
		if charge != 0 {
			owner.Release(charge)
		}
		require.EqualValues(t, 1, total)
		require.Len(t, rows, 1)
		require.EqualValues(t, 1411, rows[0].Code)
		require.Contains(t, rows[0].Message, "2024-02-31")
		require.Zero(t, budget.Used())
	})

	iffBoolFn, err := function.GetFunctionByName(ctx, "iff", []types.Type{types.T_bool.ToType(), types.T_bool.ToType(), types.T_bool.ToType()})
	require.NoError(t, err)
	iffBool := func(cond, thenExpr, elseExpr *plan.Expr) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: iffBoolFn.GetEncodedOverloadID(), ObjName: "iff"},
				Args: []*plan.Expr{cond, thenExpr, elseExpr},
			}},
		}
	}
	bLit := func(v bool) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Bval{Bval: v}}},
		}
	}

	t.Run("if_all_true_inherited_mask_and_wide_varchar_no_copy", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.SetStmtProfile(&process.StmtProfile{})
		proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
		proc.SetBaseProcessRunningStatus(true)
		budget := process.NewWarningDiagnosticBudget(16 << 10)
		warnings := process.NewWarningDiagnosticBatch(16, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)

		bat := batch.NewWithSize(5)
		takeVec := vector.NewVec(types.T_bool.ToType())
		guardVec := vector.NewVec(types.T_bool.ToType())
		enabledVec := vector.NewVec(types.T_bool.ToType())
		payloadVec := vector.NewVec(types.T_varchar.ToType())
		rawVec := vector.NewVec(types.T_varchar.ToType())
		for i := 0; i < rowCount; i++ {
			require.NoError(t, vector.AppendFixed(takeVec, true, false, proc.Mp()))
			require.NoError(t, vector.AppendFixed(enabledVec, true, false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
			switch i {
			case 0: // guard=FALSE -> skips STR_TO_DATE (0 warnings)
				require.NoError(t, vector.AppendFixed(guardVec, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-02-31"), false, proc.Mp()))
			case 1: // guard=TRUE -> STR_TO_DATE warns 1411
				require.NoError(t, vector.AppendFixed(guardVec, true, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-02-31"), false, proc.Mp()))
			default: // guard=TRUE, raw=NULL -> TRUE (0 warnings)
				require.NoError(t, vector.AppendFixed(guardVec, true, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, nil, true, proc.Mp()))
			}
		}
		bat.Vecs[0], bat.Vecs[1], bat.Vecs[2], bat.Vecs[3], bat.Vecs[4] = takeVec, guardVec, enabledVec, payloadVec, rawVec
		bat.SetRowCount(rowCount)
		defer bat.Clean(proc.Mp())

		// IF(take_branch, guard AND (enabled AND LENGTH(payload) > 0) AND STR_TO_DATE(raw, '%Y-%m-%d') IS NULL, FALSE)
		expr := iffBool(
			boolCol(0, "take_branch"),
			logicalExpr("and",
				boolCol(1, "guard"),
				logicalExpr("and", boolCol(2, "enabled"), lengthGtZero(varcharCol(3, "payload"))),
				strToDateIsNull(varcharCol(4, "raw")),
			),
			bLit(false),
		)
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		beforeEval := proc.Mp().CurrNB()
		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		mpDelta := proc.Mp().CurrNB() - beforeEval

		assertNoPayloadCopy(t, executor, mpDelta)
		requireBoolAt(t, res, 0, bPtr(false))
		for i := 1; i < rowCount; i++ {
			requireBoolAt(t, res, i, bPtr(true))
		}

		total, rows, owner, charge, _ := warnings.Take()
		if charge != 0 {
			owner.Release(charge)
		}
		require.EqualValues(t, 1, total)
		require.Len(t, rows, 1)
		require.EqualValues(t, 1411, rows[0].Code)
		require.Contains(t, rows[0].Message, "2024-02-31")
		require.Zero(t, budget.Used())
	})

	t.Run("if_all_true_inherited_mask_or_wide_varchar_no_copy", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.SetStmtProfile(&process.StmtProfile{})
		proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
		proc.SetBaseProcessRunningStatus(true)
		budget := process.NewWarningDiagnosticBudget(16 << 10)
		warnings := process.NewWarningDiagnosticBatch(16, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)

		bat := batch.NewWithSize(5)
		takeVec := vector.NewVec(types.T_bool.ToType())
		guardVec := vector.NewVec(types.T_bool.ToType())
		enabledVec := vector.NewVec(types.T_bool.ToType())
		payloadVec := vector.NewVec(types.T_varchar.ToType())
		rawVec := vector.NewVec(types.T_varchar.ToType())
		for i := 0; i < rowCount; i++ {
			require.NoError(t, vector.AppendFixed(takeVec, true, false, proc.Mp()))
			require.NoError(t, vector.AppendFixed(enabledVec, false, false, proc.Mp()))
			switch i {
			case 0: // guard=TRUE -> short-circuits OR (0 warnings)
				require.NoError(t, vector.AppendFixed(guardVec, true, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-02-31"), false, proc.Mp()))
			case 1: // guard=FALSE, enabled=FALSE, LENGTH=0 -> evaluates STR_TO_DATE (warns 1411)
				require.NoError(t, vector.AppendFixed(guardVec, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(""), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-02-31"), false, proc.Mp()))
			case 2: // guard=FALSE, enabled=FALSE, LENGTH=0, valid date -> FALSE (0 warnings)
				require.NoError(t, vector.AppendFixed(guardVec, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(""), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-01-02"), false, proc.Mp()))
			default: // guard=FALSE, LENGTH>0=TRUE -> short-circuits STR_TO_DATE (0 warnings)
				require.NoError(t, vector.AppendFixed(guardVec, false, false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
				require.NoError(t, vector.AppendBytes(rawVec, []byte("not-a-date"), false, proc.Mp()))
			}
		}
		bat.Vecs[0], bat.Vecs[1], bat.Vecs[2], bat.Vecs[3], bat.Vecs[4] = takeVec, guardVec, enabledVec, payloadVec, rawVec
		bat.SetRowCount(rowCount)
		defer bat.Clean(proc.Mp())

		// IF(take_branch, guard OR (enabled OR LENGTH(payload) > 0) OR STR_TO_DATE(raw, '%Y-%m-%d') IS NULL, TRUE)
		expr := iffBool(
			boolCol(0, "take_branch"),
			logicalExpr("or",
				boolCol(1, "guard"),
				logicalExpr("or", boolCol(2, "enabled"), lengthGtZero(varcharCol(3, "payload"))),
				strToDateIsNull(varcharCol(4, "raw")),
			),
			bLit(true),
		)
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		beforeEval := proc.Mp().CurrNB()
		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		mpDelta := proc.Mp().CurrNB() - beforeEval

		assertNoPayloadCopy(t, executor, mpDelta)
		requireBoolAt(t, res, 0, bPtr(true))
		requireBoolAt(t, res, 1, bPtr(true))
		requireBoolAt(t, res, 2, bPtr(false))
		for i := 3; i < rowCount; i++ {
			requireBoolAt(t, res, i, bPtr(true))
		}

		total, rows, owner, charge, _ := warnings.Take()
		if charge != 0 {
			owner.Release(charge)
		}
		require.EqualValues(t, 1, total)
		require.Len(t, rows, 1)
		require.EqualValues(t, 1411, rows[0].Code)
		require.Contains(t, rows[0].Message, "2024-02-31")
		require.Zero(t, budget.Used())
	})

	t.Run("nested_diagnostic_or_and_lhs_diag_inner_wide_varchar_no_copy", func(t *testing.T) {
		newDiagProc := func(t *testing.T) (*process.Process, *process.WarningDiagnosticBatch, *process.WarningDiagnosticBudget) {
			t.Helper()
			proc := testutil.NewProcess(t)
			t.Cleanup(func() { proc.Free() })
			proc.SetStmtProfile(&process.StmtProfile{})
			proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
			proc.SetBaseProcessRunningStatus(true)
			budget := process.NewWarningDiagnosticBudget(16 << 10)
			warnings := process.NewWarningDiagnosticBatch(16, true, budget)
			proc.SetWarningDiagnosticBatch(warnings)
			return proc, warnings, budget
		}

		// Case A: guard AND (LENGTH(payload) > 0 OR STR_TO_DATE(raw, '%Y-%m-%d') IS NULL)
		// Inner OR is diagnostic-bearing (shortCircuitLogical=true), with pure wide-VARCHAR LENGTH as arg0.
		t.Run("outer_and_inner_or_pure_lhs_diag_rhs", func(t *testing.T) {
			proc, warnings, budget := newDiagProc(t)
			bat := batch.NewWithSize(3)
			guardVec := vector.NewVec(types.T_bool.ToType())
			payloadVec := vector.NewVec(types.T_varchar.ToType())
			rawVec := vector.NewVec(types.T_varchar.ToType())
			for i := 0; i < rowCount; i++ {
				switch i {
				case 0: // guard=FALSE -> skips STR_TO_DATE (0 warnings)
					require.NoError(t, vector.AppendFixed(guardVec, false, false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(payloadVec, []byte(""), false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-02-31"), false, proc.Mp()))
				case 1: // guard=TRUE, LENGTH=0 -> evaluates STR_TO_DATE (warns 1411)
					require.NoError(t, vector.AppendFixed(guardVec, true, false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(payloadVec, []byte(""), false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-02-31"), false, proc.Mp()))
				default: // guard=TRUE, LENGTH>0 -> short-circuits STR_TO_DATE (0 warnings)
					require.NoError(t, vector.AppendFixed(guardVec, true, false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(rawVec, []byte("not-a-date"), false, proc.Mp()))
				}
			}
			bat.Vecs[0], bat.Vecs[1], bat.Vecs[2] = guardVec, payloadVec, rawVec
			bat.SetRowCount(rowCount)
			defer bat.Clean(proc.Mp())

			expr := logicalExpr("and",
				boolCol(0, "guard"),
				logicalExpr("or", lengthGtZero(varcharCol(1, "payload")), strToDateIsNull(varcharCol(2, "raw"))),
			)
			executor, err := NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer executor.Free()

			beforeEval := proc.Mp().CurrNB()
			res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
			require.NoError(t, err)
			mpDelta := proc.Mp().CurrNB() - beforeEval

			assertNoPayloadCopy(t, executor, mpDelta)
			requireBoolAt(t, res, 0, bPtr(false))
			for i := 1; i < rowCount; i++ {
				requireBoolAt(t, res, i, bPtr(true))
			}

			total, rows, owner, charge, _ := warnings.Take()
			if charge != 0 {
				owner.Release(charge)
			}
			require.EqualValues(t, 1, total)
			require.Len(t, rows, 1)
			require.EqualValues(t, 1411, rows[0].Code)
			require.Zero(t, budget.Used())
		})

		// Case B: guard AND (STR_TO_DATE(raw, '%Y-%m-%d') IS NULL AND LENGTH(payload) > 0)
		// Inner AND has diagnostics only in operand 0 (shortCircuitLogical=false); pure wide-VARCHAR LENGTH is arg1.
		t.Run("outer_and_inner_and_diag_lhs_pure_rhs", func(t *testing.T) {
			proc, warnings, budget := newDiagProc(t)
			bat := batch.NewWithSize(3)
			guardVec := vector.NewVec(types.T_bool.ToType())
			payloadVec := vector.NewVec(types.T_varchar.ToType())
			rawVec := vector.NewVec(types.T_varchar.ToType())
			for i := 0; i < rowCount; i++ {
				switch i {
				case 0: // guard=FALSE -> skips STR_TO_DATE (0 warnings)
					require.NoError(t, vector.AppendFixed(guardVec, false, false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-02-31"), false, proc.Mp()))
				case 1: // guard=TRUE -> STR_TO_DATE warns 1411
					require.NoError(t, vector.AppendFixed(guardVec, true, false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(rawVec, []byte("2024-02-31"), false, proc.Mp()))
				default: // guard=TRUE, raw=NULL -> TRUE (0 warnings)
					require.NoError(t, vector.AppendFixed(guardVec, true, false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(payloadVec, []byte(widePayload), false, proc.Mp()))
					require.NoError(t, vector.AppendBytes(rawVec, nil, true, proc.Mp()))
				}
			}
			bat.Vecs[0], bat.Vecs[1], bat.Vecs[2] = guardVec, payloadVec, rawVec
			bat.SetRowCount(rowCount)
			defer bat.Clean(proc.Mp())

			expr := logicalExpr("and",
				boolCol(0, "guard"),
				logicalExpr("and", strToDateIsNull(varcharCol(2, "raw")), lengthGtZero(varcharCol(1, "payload"))),
			)
			executor, err := NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer executor.Free()

			beforeEval := proc.Mp().CurrNB()
			res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
			require.NoError(t, err)
			mpDelta := proc.Mp().CurrNB() - beforeEval

			assertNoPayloadCopy(t, executor, mpDelta)
			requireBoolAt(t, res, 0, bPtr(false))
			for i := 1; i < rowCount; i++ {
				requireBoolAt(t, res, i, bPtr(true))
			}

			total, rows, owner, charge, _ := warnings.Take()
			if charge != 0 {
				owner.Release(charge)
			}
			require.EqualValues(t, 1, total)
			require.Len(t, rows, 1)
			require.EqualValues(t, 1411, rows[0].Code)
			require.Zero(t, budget.Used())
		})
	})

	t.Run("if_partial_mask_preserves_div_by_zero_guard_and_diagnostic_mask", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		defer proc.Free()
		proc.SetStmtProfile(&process.StmtProfile{})
		proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
		proc.SetBaseProcessRunningStatus(true)
		atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, 1)
		defer atomic.StoreInt32(&proc.Base.DivByZeroErrorMode, -1)
		budget := process.NewWarningDiagnosticBudget(16 << 10)
		warnings := process.NewWarningDiagnosticBatch(16, true, budget)
		proc.SetWarningDiagnosticBatch(warnings)

		neFloatFn, err := function.GetFunctionByName(ctx, "<>", []types.Type{types.T_float64.ToType(), types.T_float64.ToType()})
		require.NoError(t, err)
		divFloatFn, err := function.GetFunctionByName(ctx, "/", []types.Type{types.T_float64.ToType(), types.T_float64.ToType()})
		require.NoError(t, err)
		gtFloatFn, err := function.GetFunctionByName(ctx, ">", []types.Type{types.T_float64.ToType(), types.T_float64.ToType()})
		require.NoError(t, err)

		f64Col := func(pos int32, name string) *plan.Expr {
			return &plan.Expr{
				Typ:  plan.Type{Id: int32(types.T_float64)},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: pos, Name: name}},
			}
		}
		f64Lit := func(v float64) *plan.Expr {
			return &plan.Expr{
				Typ:  plan.Type{Id: int32(types.T_float64)},
				Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dval{Dval: v}}},
			}
		}
		divGtZero := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: gtFloatFn.GetEncodedOverloadID(), ObjName: ">"},
				Args: []*plan.Expr{
					{
						Typ: plan.Type{Id: int32(types.T_float64)},
						Expr: &plan.Expr_F{F: &plan.Function{
							Func: &plan.ObjectRef{Obj: divFloatFn.GetEncodedOverloadID(), ObjName: "/"},
							Args: []*plan.Expr{f64Lit(1.0), f64Col(0, "x")},
						}},
					},
					f64Lit(0.0),
				},
			}},
		}
		xNotZero := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: neFloatFn.GetEncodedOverloadID(), ObjName: "<>"},
				Args: []*plan.Expr{f64Col(0, "x"), f64Lit(0.0)},
			}},
		}

		bat := batch.NewWithSize(3)
		xVec := vector.NewVec(types.T_float64.ToType())
		guardVec := vector.NewVec(types.T_bool.ToType())
		rawVec := vector.NewVec(types.T_varchar.ToType())
		for _, v := range []float64{0.0, 2.0, 2.0} {
			require.NoError(t, vector.AppendFixed(xVec, v, false, proc.Mp()))
		}
		for _, v := range []bool{true, false, true} {
			require.NoError(t, vector.AppendFixed(guardVec, v, false, proc.Mp()))
		}
		for _, s := range []string{"2024-02-31", "not-a-date", "2024-02-31"} {
			require.NoError(t, vector.AppendBytes(rawVec, []byte(s), false, proc.Mp()))
		}
		bat.Vecs[0], bat.Vecs[1], bat.Vecs[2] = xVec, guardVec, rawVec
		bat.SetRowCount(3)
		defer bat.Clean(proc.Mp())

		// Counterfactual: unguarded 1.0/x errors on row 0.
		unguardedExec, err := NewExpressionExecutor(proc, divGtZero)
		require.NoError(t, err)
		_, divErr := unguardedExec.Eval(proc, []*batch.Batch{bat}, nil)
		unguardedExec.Free()
		require.Error(t, divErr)

		// IF(x <> 0, guard AND (1.0 / x > 0.0) AND STR_TO_DATE(raw, '%Y-%m-%d') IS NULL, FALSE)
		// Row 0: x=0 excluded by IF -> no DivByZero, 0 warnings, FALSE.
		// Row 1: x=2, guard=FALSE -> skips STR_TO_DATE, 0 warnings, FALSE.
		// Row 2: x=2, guard=TRUE -> 1.0/2.0>0 is TRUE, STR_TO_DATE warns 1411, TRUE.
		expr := iffBool(
			xNotZero,
			logicalExpr("and", boolCol(1, "guard"), divGtZero, strToDateIsNull(varcharCol(2, "raw"))),
			bLit(false),
		)
		executor, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()

		res, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		require.NoError(t, err)
		requireBoolAt(t, res, 0, bPtr(false))
		requireBoolAt(t, res, 1, bPtr(false))
		requireBoolAt(t, res, 2, bPtr(true))

		total, rows, owner, charge, _ := warnings.Take()
		if charge != 0 {
			owner.Release(charge)
		}
		require.EqualValues(t, 1, total)
		require.Len(t, rows, 1)
		require.EqualValues(t, 1411, rows[0].Code)
		require.Contains(t, rows[0].Message, "2024-02-31")
		require.Zero(t, budget.Used())
	})
}
