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
}
