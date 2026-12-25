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

package plan

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestBindUTCFunctionReturnTypeScale(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name     string
		function string
		oid      types.T
		fsp      int64
	}{
		{name: "utc time scale zero", function: "utc_time", oid: types.T_time, fsp: 0},
		{name: "utc time scale three", function: "utc_time", oid: types.T_time, fsp: 3},
		{name: "utc time scale six", function: "utc_time", oid: types.T_time, fsp: 6},
		{name: "utc timestamp scale zero", function: "utc_timestamp", oid: types.T_datetime, fsp: 0},
		{name: "utc timestamp scale three", function: "utc_timestamp", oid: types.T_datetime, fsp: 3},
		{name: "utc timestamp scale six", function: "utc_timestamp", oid: types.T_datetime, fsp: 6},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			expr, err := BindFuncExprImplByPlanExpr(ctx, test.function, []*Expr{makePlan2Int64ConstExprWithType(test.fsp)})
			require.NoError(t, err)
			require.Equal(t, int32(test.oid), expr.Typ.Id)
			require.Equal(t, int32(test.fsp), expr.Typ.Width)
			require.Equal(t, int32(test.fsp), expr.Typ.Scale)
		})
	}

	for _, test := range []struct {
		name     string
		function string
		oid      types.T
	}{
		{name: "utc time default scale", function: "utc_time", oid: types.T_time},
		{name: "utc timestamp default scale", function: "utc_timestamp", oid: types.T_datetime},
	} {
		t.Run(test.name, func(t *testing.T) {
			expr, err := BindFuncExprImplByPlanExpr(ctx, test.function, nil)
			require.NoError(t, err)
			require.Equal(t, int32(test.oid), expr.Typ.Id)
			require.Zero(t, expr.Typ.Width)
			require.Zero(t, expr.Typ.Scale)
		})
	}
}

func TestBindUTCFunctionRejectsInvalidFractionalSecondPrecision(t *testing.T) {
	ctx := context.Background()
	column := &Expr{
		Typ: Type{Id: int32(types.T_int64)},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
			RelPos: 0,
			ColPos: 0,
		}},
	}
	expression, err := BindFuncExprImplByPlanExpr(ctx, "+", []*Expr{
		makePlan2Int64ConstExprWithType(1),
		makePlan2Int64ConstExprWithType(2),
	})
	require.NoError(t, err)

	invalidArgs := []struct {
		name     string
		expr     *Expr
		contains string
	}{
		{name: "column", expr: column, contains: "integer literal between 0 and 6"},
		{name: "expression", expr: expression, contains: "integer literal between 0 and 6"},
		{name: "null", expr: makePlan2NullConstExprWithType(), contains: "integer literal between 0 and 6"},
		{name: "negative", expr: makePlan2Int64ConstExprWithType(-1), contains: "negative precision -1 specified"},
		{name: "above maximum", expr: makePlan2Int64ConstExprWithType(7), contains: "Too-big precision 7 specified"},
		{name: "above int32 maximum", expr: makePlan2Int64ConstExprWithType(2147483648), contains: "Too-big precision 2147483648 specified"},
	}

	for _, function := range []string{"utc_time", "utc_timestamp"} {
		for _, test := range invalidArgs {
			t.Run(function+"/"+test.name, func(t *testing.T) {
				expr, err := BindFuncExprImplByPlanExpr(ctx, function, []*Expr{test.expr})
				require.Nil(t, expr)
				require.ErrorContains(t, err, test.contains)
			})
		}
	}
}

func TestBuildUTCFunctionReturnTypePrecision(t *testing.T) {
	tests := []struct {
		function string
		oid      types.T
	}{
		{function: "utc_time", oid: types.T_time},
		{function: "utc_timestamp", oid: types.T_datetime},
	}

	for _, test := range tests {
		t.Run(test.function, func(t *testing.T) {
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
				"select "+test.function+"(0), "+test.function+"(3), "+test.function+"(6)", 1)
			require.NoError(t, err)

			pl, err := BuildPlan(NewMockCompilerContext(true), stmt, false)
			require.NoError(t, err)

			var results []*planpb.Expr
			for _, node := range pl.GetQuery().Nodes {
				for _, expr := range node.ProjectList {
					if expr.GetF() != nil && expr.GetF().GetFunc().GetObjName() == test.function {
						results = append(results, expr)
					}
				}
			}
			require.Len(t, results, 3)
			for fsp, result := range results {
				require.Equal(t, int32(test.oid), result.Typ.Id)
				require.Equal(t, int32(fsp*3), result.Typ.Width)
				require.Equal(t, int32(fsp*3), result.Typ.Scale)
			}
		})
	}
}

func TestConvertTzBindAndEvalPrecision(t *testing.T) {
	const inputBase = "2024-01-02 03:04:05"
	const outputBase = "2024-01-02 11:04:05"
	for fsp := int32(0); fsp <= MaxFsp; fsp++ {
		suffix := ""
		if fsp > 0 {
			suffix = "." + "123456"[:fsp]
		}
		for _, inputType := range []types.T{types.T_datetime, types.T_timestamp, types.T_varchar} {
			t.Run(fmt.Sprintf("%s/%d", inputType, fsp), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				defer proc.Free()
				proc.GetSessionInfo().TimeZone = time.UTC
				typ := inputType.ToTypeWithScale(fsp)
				input := makePlan2StringConstExprWithType(inputBase + suffix)
				bat := batch.EmptyForConstFoldBatch
				switch inputType {
				case types.T_datetime, types.T_timestamp:
					input = &Expr{Typ: makePlan2Type(&typ), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}}
					bat = batch.NewWithSize(1)
					defer bat.Clean(proc.Mp())
					bat.SetRowCount(1)
					if inputType == types.T_datetime {
						dt, err := types.ParseDatetime(inputBase+suffix, fsp)
						require.NoError(t, err)
						bat.Vecs[0], err = vector.NewConstFixed(typ, dt, 1, proc.Mp())
						require.NoError(t, err)
					} else {
						ts, err := types.ParseTimestamp(time.UTC, inputBase+suffix, fsp)
						require.NoError(t, err)
						bat.Vecs[0], err = vector.NewConstFixed(typ, ts, 1, proc.Mp())
						require.NoError(t, err)
					}
				}

				expr, err := BindFuncExprImplByPlanExpr(t.Context(), "convert_tz", []*Expr{
					input, makePlan2StringConstExprWithType("+00:00"), makePlan2StringConstExprWithType("+08:00"),
				})
				require.NoError(t, err)
				require.Equal(t, int32(types.T_datetime), expr.Typ.Id)
				require.Equal(t, fsp, expr.Typ.Scale)
				require.Equal(t, fsp, expr.GetF().Args[0].Typ.Scale)
				executor, err := colexec.NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				defer executor.Free()
				out, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
				require.NoError(t, err)
				require.False(t, out.IsNull(0))
				require.Equal(t, fsp, out.GetType().Scale)
				require.Equal(t, outputBase+suffix, vector.GetFixedAtWithTypeCheck[types.Datetime](out, 0).String2(fsp))
			})
		}
	}
}

func TestConvertTzNonLiteralStringPrecision(t *testing.T) {
	const input = "2024-01-02 03:04:05.123456"
	for _, oid := range []types.T{types.T_varchar, types.T_char, types.T_text, types.T_any} {
		t.Run(oid.String(), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			typ := oid.ToType()
			bat := batch.NewWithSize(1)
			defer bat.Clean(proc.Mp())
			bat.SetRowCount(1)
			expr := GetColExpr(makePlan2Type(&typ), 0, 0)
			if oid == types.T_any {
				expr.Expr = &planpb.Expr_P{P: &planpb.ParamRef{}}
			} else {
				var err error
				bat.Vecs[0], err = vector.NewConstBytes(typ, []byte(input), 1, proc.Mp())
				require.NoError(t, err)
			}
			converted, err := BindFuncExprImplByPlanExpr(t.Context(), "convert_tz", []*Expr{
				expr, makePlan2StringConstExprWithType("+00:00"), makePlan2StringConstExprWithType("+08:00"),
			})
			require.NoError(t, err)
			require.Equal(t, int32(MaxFsp), converted.Typ.Scale)
			require.Equal(t, int32(MaxFsp), converted.GetF().Args[0].Typ.Scale)
			if oid == types.T_any {
				require.NotNil(t, converted.GetF().Args[0].GetF().Args[0].GetP())
				return
			}
			executor, err := colexec.NewExpressionExecutor(proc, converted)
			require.NoError(t, err)
			defer executor.Free()
			out, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
			require.NoError(t, err)
			require.False(t, out.IsNull(0))
			require.Equal(t, "2024-01-02 11:04:05.123456", vector.GetFixedAtWithTypeCheck[types.Datetime](out, 0).String2(MaxFsp))
		})
	}

	for _, literal := range []*Expr{makePlan2NullConstExprWithType(), makePlan2StringConstExprWithType("not a datetime.12")} {
		converted, err := BindFuncExprImplByPlanExpr(t.Context(), "convert_tz", []*Expr{
			literal, makePlan2StringConstExprWithType("+00:00"), makePlan2StringConstExprWithType("+08:00"),
		})
		require.NoError(t, err)
		require.Zero(t, converted.Typ.Scale)
		require.Zero(t, converted.GetF().Args[0].Typ.Scale)
	}
}

func TestConvertTzPreparedStringPrecision(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	param, err := (&baseBinder{}).baseBindParam(&tree.ParamExpr{}, 0, false)
	require.NoError(t, err)
	params := vector.NewVec(types.T_text.ToType())
	defer params.Free(proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("2024-01-02 03:04:05.123456"), false, proc.Mp()))
	proc.SetPrepareParams(params)
	defer proc.SetPrepareParams(nil)

	converted, err := BindFuncExprImplByPlanExpr(t.Context(), "convert_tz", []*Expr{
		param, makePlan2StringConstExprWithType("+00:00"), makePlan2StringConstExprWithType("+08:00"),
	})
	require.NoError(t, err)
	require.Equal(t, int32(MaxFsp), converted.Typ.Scale)
	require.Equal(t, int32(MaxFsp), converted.GetF().Args[0].Typ.Scale)
	charType := types.T_varchar.ToType()
	result, err := appendExplicitCastBeforeExpr(t.Context(), converted, makePlan2Type(&charType))
	require.NoError(t, err)
	executor, err := colexec.NewExpressionExecutor(proc, result)
	require.NoError(t, err)
	defer executor.Free()
	out, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	require.NoError(t, err)
	require.False(t, out.IsNull(0))
	require.Equal(t, "2024-01-02 11:04:05.123456", out.GetStringAt(0))
}

func TestConvertTzMixedTemporalComparisons(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC
	const whole = "2024-01-02 03:04:05"
	const fractional = whole + ".123456"
	datetime, err := types.ParseDatetime(fractional, 6)
	require.NoError(t, err)
	timestamp, err := types.ParseTimestamp(time.UTC, whole, 0)
	require.NoError(t, err)

	tsType := types.T_timestamp.ToTypeWithScale(0)
	dtType := types.T_datetime.ToTypeWithScale(6)
	input := batch.NewWithSize(2)
	defer input.Clean(proc.Mp())
	input.SetRowCount(3)
	input.Vecs[0] = vector.NewVec(tsType)
	input.Vecs[1] = vector.NewVec(dtType)
	for row, value := range []types.Datetime{datetime, timestamp.ToDatetime(time.UTC), 0} {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], timestamp, row == 2, proc.Mp()))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], value, row == 2, proc.Mp()))
	}

	tsColumn := GetColExpr(makePlan2Type(&tsType), 0, 0)
	dtColumn := GetColExpr(makePlan2Type(&dtType), 0, 1)
	tsConstant := MakePlan2TimestampConstExprWithType(int64(timestamp))
	tsConstant.Typ.Scale = 0
	dtConstant, err := BindFuncExprImplByPlanExpr(t.Context(), "convert_tz", []*Expr{
		makePlan2StringConstExprWithType(fractional),
		makePlan2StringConstExprWithType("+00:00"), makePlan2StringConstExprWithType("+00:00"),
	})
	require.NoError(t, err)

	for _, operands := range []struct {
		name string
		ts   *Expr
		dt   *Expr
	}{
		{"timestamp column", tsColumn, dtConstant},
		{"datetime column", tsConstant, dtColumn},
		{"two columns", tsColumn, dtColumn},
		{"two constants", tsConstant, dtConstant},
	} {
		for _, op := range []struct {
			name    string
			tsFirst bool
			dtFirst bool
		}{
			{"=", false, false}, {"<>", true, true}, {"!=", true, true},
			{"<", true, false}, {"<=", true, false}, {">", false, true}, {">=", false, true},
			{"<=>", false, false},
		} {
			for _, order := range []struct {
				left, right *Expr
				want        bool
			}{
				{operands.ts, operands.dt, op.tsFirst},
				{operands.dt, operands.ts, op.dtFirst},
			} {
				t.Run(fmt.Sprintf("%s/%s/%s first", operands.name, op.name, types.T(order.left.Typ.Id)), func(t *testing.T) {
					predicate, err := BindFuncExprImplByPlanExpr(t.Context(), op.name, []*Expr{order.left, order.right})
					require.NoError(t, err)
					args := predicate.GetF().Args
					tsArg, dtArg := args[0], args[1]
					if order.left == operands.dt {
						tsArg, dtArg = dtArg, tsArg
					}
					if operands.name == "datetime column" {
						require.Same(t, dtColumn, dtArg)
						require.Same(t, tsConstant, tsArg)
					} else {
						require.Same(t, operands.ts, tsArg)
						require.Equal(t, int32(types.T_timestamp), dtArg.Typ.Id)
						require.Equal(t, int32(6), dtArg.Typ.Scale)
					}
					if operands.name == "timestamp column" && op.name == "=" {
						require.True(t, serializedIndexComparisonUsable(predicate.GetF(), tsColumn.Typ))
					}
					executor, err := colexec.NewExpressionExecutor(proc, predicate)
					require.NoError(t, err)
					defer executor.Free()
					out, err := executor.Eval(proc, []*batch.Batch{input}, nil)
					require.NoError(t, err)
					require.False(t, out.IsNull(0))
					require.Equal(t, order.want, vector.GetFixedAtWithTypeCheck[bool](out, 0))
					if op.name == "<=>" && operands.name == "two columns" {
						require.False(t, out.IsNull(1))
						require.True(t, vector.GetFixedAtWithTypeCheck[bool](out, 1))
						require.False(t, out.IsNull(2))
						require.True(t, vector.GetFixedAtWithTypeCheck[bool](out, 2))
					}
					if op.name == "<=>" && operands.name == "datetime column" {
						require.False(t, out.IsNull(2))
						require.False(t, vector.GetFixedAtWithTypeCheck[bool](out, 2))
					}
				})
			}
		}
	}
}

func TestNowAndUTCConvertTzBindAndEval(t *testing.T) {
	for tz, offset := range map[string]int{
		"+08:00": 8 * 3600,
		"+00:00": 0,
		"-05:00": -5 * 3600,
		"+05:30": 5*3600 + 30*60,
	} {
		t.Run(tz, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			proc.GetSessionInfo().TimeZone = time.FixedZone(tz, offset)
			proc.Base.UnixTime = time.Date(2024, 1, 1, 23, 4, 5, 123456000, time.UTC).UnixNano()

			for _, tc := range []struct {
				utcFSP, nowFSP int
				equal          bool
			}{
				{-1, -1, true},
				{0, 0, true}, {1, 1, true}, {2, 2, true}, {3, 3, true}, {4, 4, true}, {5, 5, true}, {6, 6, true},
				{6, -1, false}, {0, 6, false},
			} {
				t.Run(fmt.Sprintf("utc=%d/now=%d", tc.utcFSP, tc.nowFSP), func(t *testing.T) {
					bindClock := func(name string, fsp int, typ types.T) *Expr {
						t.Helper()
						var args []*Expr
						if fsp >= 0 {
							args = []*Expr{makePlan2Int64ConstExprWithType(int64(fsp))}
						}
						expr, err := BindFuncExprImplByPlanExpr(t.Context(), name, args)
						require.NoError(t, err)
						require.Equal(t, int32(typ), expr.Typ.Id)
						require.Equal(t, int32(max(fsp, 0)), expr.Typ.Scale, name)
						require.Equal(t, expr.Typ.Scale, expr.Typ.Width, name)
						return expr
					}
					utc := bindClock("utc_timestamp", tc.utcFSP, types.T_datetime)
					converted, err := BindFuncExprImplByPlanExpr(t.Context(), "convert_tz", []*Expr{
						utc, makePlan2StringConstExprWithType("+00:00"), makePlan2StringConstExprWithType(tz),
					})
					require.NoError(t, err)
					require.Equal(t, utc.Typ.Scale, converted.Typ.Scale)
					for _, name := range []string{"now", "current_timestamp", "localtime", "localtimestamp"} {
						t.Run(name, func(t *testing.T) {
							now := bindClock(name, tc.nowFSP, types.T_timestamp)
							predicate, err := BindFuncExprImplByPlanExpr(t.Context(), "=", []*Expr{converted, now})
							require.NoError(t, err)
							executor, err := colexec.NewExpressionExecutor(proc, predicate)
							require.NoError(t, err)
							defer executor.Free()
							out, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
							require.NoError(t, err)
							require.False(t, out.IsNull(0))
							require.Equal(t, tc.equal, vector.GetFixedAtWithTypeCheck[bool](out, 0))
						})
					}
				})
			}
		})
	}
}

func TestNowDynamicPrecisionComparison(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC
	proc.Base.UnixTime = time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC).UnixNano()

	datetime, err := types.ParseDatetime("2024-01-02 03:04:05.123456", 6)
	require.NoError(t, err)
	datetimeType := types.T_datetime.ToTypeWithScale(6)
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.SetRowCount(1)
	input.Vecs[0] = vector.NewVec(datetimeType)
	require.NoError(t, vector.AppendFixed(input.Vecs[0], datetime, false, proc.Mp()))

	param, err := (&baseBinder{}).baseBindParam(&tree.ParamExpr{}, 0, false)
	require.NoError(t, err)
	length, err := BindFuncExprImplByPlanExpr(t.Context(), "length", []*Expr{param})
	require.NoError(t, err)
	now, err := BindFuncExprImplByPlanExpr(t.Context(), "now", []*Expr{length})
	require.NoError(t, err)
	require.Equal(t, int32(6), now.Typ.Scale)
	require.Equal(t, int32(6), now.Typ.Width)
	// The keyword grammar for the aliases accepts literal FSP only. Their
	// conservative type still applies when a plan binds a dynamic argument.
	for _, name := range []string{"current_timestamp", "localtime", "localtimestamp"} {
		expr, err := BindFuncExprImplByPlanExpr(t.Context(), name, []*Expr{DeepCopyExpr(length)})
		require.NoError(t, err)
		require.Equal(t, int32(6), expr.Typ.Scale, name)
		require.Equal(t, int32(6), expr.Typ.Width, name)
	}

	for _, tc := range []struct {
		op         string
		fsp3, fsp6 bool
	}{
		{"=", false, true}, {"<=>", false, true}, {"<>", true, false}, {"!=", true, false},
		{"<", false, false}, {"<=", false, true}, {">", true, false}, {">=", true, true},
	} {
		t.Run(tc.op, func(t *testing.T) {
			predicate, err := BindFuncExprImplByPlanExpr(t.Context(), tc.op, []*Expr{
				GetColExpr(makePlan2Type(&datetimeType), 0, 0), DeepCopyExpr(now),
			})
			require.NoError(t, err)
			for i, text := range []string{"abc", "abcdef"} {
				t.Run(text, func(t *testing.T) {
					params := vector.NewVec(types.T_text.ToType())
					defer params.Free(proc.Mp())
					require.NoError(t, vector.AppendBytes(params, []byte(text), false, proc.Mp()))
					proc.SetPrepareParams(params)
					defer proc.SetPrepareParams(nil)
					out, free, err := colexec.GetReadonlyResultFromExpression(proc, predicate, []*batch.Batch{input})
					require.NoError(t, err)
					defer free()
					require.False(t, out.IsNull(0))
					require.Equal(t, []bool{tc.fsp3, tc.fsp6}[i], vector.GetFixedAtWithTypeCheck[bool](out, 0))
				})
			}
		})
	}
}

func TestConvertTzFractionalTextComparisons(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC

	const whole = "2024-01-02 03:04:05"
	const fraction = whole + ".123456"
	typ := types.T_datetime.ToTypeWithScale(0)
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.SetRowCount(1)
	dt, err := types.ParseDatetime(whole, 0)
	require.NoError(t, err)
	input.Vecs[0], err = vector.NewConstFixed(typ, dt, 1, proc.Mp())
	require.NoError(t, err)
	params := vector.NewVec(types.T_text.ToType())
	defer params.Free(proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte(fraction), false, proc.Mp()))
	proc.SetPrepareParams(params)
	defer proc.SetPrepareParams(nil)

	col := GetColExpr(makePlan2Type(&typ), 0, 0)
	convert, err := BindFuncExprImplByPlanExpr(t.Context(), "convert_tz", []*Expr{
		col, makePlan2StringConstExprWithType("+00:00"), makePlan2StringConstExprWithType("+00:00"),
	})
	require.NoError(t, err)
	require.Zero(t, convert.Typ.Scale)

	assertValue := func(t *testing.T, predicate *Expr, want bool) {
		t.Helper()
		eval, err := colexec.NewExpressionExecutor(proc, predicate)
		require.NoError(t, err)
		defer eval.Free()
		out, err := eval.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		require.False(t, out.IsNull(0))
		require.Equal(t, want, vector.GetFixedAtWithTypeCheck[bool](out, 0))
	}
	param, err := (&baseBinder{}).baseBindParam(&tree.ParamExpr{}, 0, false)
	require.NoError(t, err)
	for _, text := range []struct {
		name string
		expr *Expr
	}{
		{"literal", makePlan2StringConstExprWithType(fraction)},
		{"parameter", param},
		{"unknown parameter type", &Expr{Typ: Type{Id: int32(types.T_any)}, Expr: param.Expr}},
	} {
		for _, operand := range []struct {
			name string
			expr *Expr
		}{
			{"convert_tz", convert},
			{"bare column", col},
		} {
			for _, op := range []struct {
				name        string
				forwardWant bool
				reverseWant bool
			}{
				{"=", false, false}, {"<=>", false, false},
				{"<", true, false}, {"<=", true, false},
				{">", false, true}, {">=", false, true},
				{"<>", true, true},
			} {
				for _, reversed := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/%s/reversed=%t", text.name, operand.name, op.name, reversed), func(t *testing.T) {
						args := []*Expr{operand.expr, text.expr}
						temporal, bound, want := 0, 1, op.forwardWant
						if reversed {
							args[0], args[1] = args[1], args[0]
							temporal, bound, want = 1, 0, op.reverseWant
						}
						predicate, err := BindFuncExprImplByPlanExpr(t.Context(), op.name, args)
						require.NoError(t, err)
						f := predicate.GetF()
						require.True(t, function.IsFullPrecisionTemporalComparison(f.Func.Obj))
						require.Same(t, operand.expr, f.Args[temporal])
						require.Equal(t, int32(MaxFsp), f.Args[bound].Typ.Scale)
						assertValue(t, predicate, want)
					})
				}
			}
			t.Run(text.name+"/"+operand.name+"/between", func(t *testing.T) {
				predicate, err := BindFuncExprImplByPlanExpr(t.Context(), "between", []*Expr{
					operand.expr, text.expr, makePlan2StringConstExprWithType("2024-01-02 03:04:06"),
				})
				require.NoError(t, err)
				f := predicate.GetF()
				require.Same(t, operand.expr, f.Args[0])
				require.Equal(t, int32(MaxFsp), f.Args[1].Typ.Scale)
				require.Equal(t, int32(MaxFsp), f.Args[2].Typ.Scale)
				assertValue(t, predicate, false)

				inRange, err := BindFuncExprImplByPlanExpr(t.Context(), "between", []*Expr{
					operand.expr, makePlan2StringConstExprWithType(whole), text.expr,
				})
				require.NoError(t, err)
				assertValue(t, inRange, true)
			})
		}
	}

	// Released plans already contain their scale-0 conversion and slot-0 ID.
	legacyBound, err := appendCastBeforeExpr(t.Context(), makePlan2StringConstExprWithType(fraction), makePlan2Type(&typ))
	require.NoError(t, err)
	legacy, err := BindFuncExprImplByPlanExpr(t.Context(), "=", []*Expr{col, legacyBound})
	require.NoError(t, err)
	require.Equal(t, function.EncodeOverloadID(function.EQUAL, 0), legacy.GetF().Func.Obj)
	assertValue(t, legacy, true)
}

func TestUnixTimestampIntegralDecimalRoundTrip(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC
	for _, typ := range []types.Type{
		types.New(types.T_decimal64, 12, 0), types.New(types.T_decimal128, 20, 0), types.New(types.T_decimal256, 45, 0),
	} {
		t.Run(typ.Oid.String(), func(t *testing.T) {
			row := batch.NewWithSize(1)
			defer row.Clean(proc.Mp())
			row.SetRowCount(1)
			var err error
			switch typ.Oid {
			case types.T_decimal64:
				row.Vecs[0], err = vector.NewConstFixed(typ, types.Decimal64(1), 1, proc.Mp())
			case types.T_decimal128:
				row.Vecs[0], err = vector.NewConstFixed(typ, types.Decimal128{B0_63: 1}, 1, proc.Mp())
			case types.T_decimal256:
				row.Vecs[0], err = vector.NewConstFixed(typ, types.Decimal256{B0_63: 1}, 1, proc.Mp())
			}
			require.NoError(t, err)
			dt, err := BindFuncExprImplByPlanExpr(t.Context(), "from_unixtime", []*Expr{GetColExpr(makePlan2Type(&typ), 0, 0)})
			require.NoError(t, err)
			require.Zero(t, dt.Typ.Width)
			require.Equal(t, "cast", dt.GetF().GetFunc().GetObjName())
			call := dt.GetF().Args[0]
			require.Equal(t, function.EncodeOverloadID(function.FROM_UNIXTIME, 3), call.GetF().Func.Obj)
			require.EqualValues(t, types.T_decimal256, call.GetF().Args[0].Typ.Id)
			require.Zero(t, call.GetF().Args[0].Typ.Scale)
			require.Nil(t, schemaExprRebindContext(t.Context(), dt).Value(legacyEpochBindingKey{}))
			nested, err := BindFuncExprImplByPlanExpr(t.Context(), "unix_timestamp", []*Expr{dt})
			require.NoError(t, err)
			require.EqualValues(t, types.T_int64, nested.Typ.Id)
			for _, expr := range []*Expr{dt, nested} {
				require.Zero(t, expr.Typ.Scale)
				exec, err := colexec.NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				defer exec.Free()
				for range 2 {
					out, err := exec.Eval(proc, []*batch.Batch{row}, nil)
					require.NoError(t, err)
					require.Zero(t, out.GetType().Scale)
					require.False(t, out.IsNull(0))
					if expr == dt {
						require.Zero(t, out.GetType().Width)
						require.Equal(t, "1970-01-01 00:00:01", vector.GetFixedAtWithTypeCheck[types.Datetime](out, 0).String2(0))
					} else {
						require.EqualValues(t, 1, vector.GetFixedAtWithTypeCheck[int64](out, 0))
					}
				}
			}
		})
	}
}

func TestUnixTimestampFormatRemap(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockOptimizer(false).CurrentContext(), true, false)
	for _, typ := range []types.Type{
		types.T_float64.ToType(), types.New(types.T_decimal128, 20, 6), types.T_int32.ToType(), types.T_varchar.ToType(),
	} {
		t.Run(typ.Oid.String(), func(t *testing.T) {
			param, err := (&baseBinder{}).baseBindParam(&tree.ParamExpr{Offset: 0}, 0, false)
			require.NoError(t, err)
			col := GetColExpr(Type{Id: int32(types.T_varchar), Width: 20}, 7, 1)
			for _, mask := range []*Expr{param, col} {
				epoch := GetColExpr(makePlan2Type(&typ), 7, 0)
				expr, err := BindFuncExprImplByPlanExpr(t.Context(), "from_unixtime", []*Expr{epoch, mask})
				require.NoError(t, err)
				// The outgoing map of a scan contains only its original tag.
				require.NoError(t, builder.remapColRefForExpr(expr, map[[2]int32][2]int32{
					{7, 0}: {0, 0}, {7, 1}: {0, 1},
				}, nil))
			}
		})
	}
}

func TestUnixTimestampFormattedEndpoint(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC
	const want = "3001-01-18 23:59:59.500000"
	last, err := types.ParseDatetime(want, 6)
	require.NoError(t, err)
	dt := makePlan2DateTimeConstExprWithType(int64(last))
	dt.Typ.Width, dt.Typ.Scale = 6, 6
	seconds, err := BindFuncExprImplByPlanExpr(t.Context(), "unix_timestamp", []*Expr{dt})
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		seconds *Expr
		null    bool
	}{
		{"typed", seconds, false},
		{"double", makePlan2Float64ConstExprWithType(32536771199.5), false},
		{"invalid_double", makePlan2Float64ConstExprWithType(32536771200), true},
		{"invalid_decimal", makePlan2StringConstExprWithType("32536771200.000000"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, mask := range []string{"unformatted", "%Y-%m-%d %H:%i:%s.%f", ""} {
				args := []*Expr{DeepCopyExpr(tc.seconds)}
				if mask != "unformatted" {
					args = append(args, makePlan2StringConstExprWithType(mask))
				}
				expr, err := BindFuncExprImplByPlanExpr(t.Context(), "from_unixtime", args)
				require.NoError(t, err)
				out, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{batch.EmptyForConstFoldBatch})
				require.NoError(t, err)
				defer free()
				require.Equal(t, tc.null, out.IsNull(0), mask)
				if tc.null {
					continue
				}
				switch mask {
				case "unformatted":
					require.Equal(t, last, vector.GetFixedAtWithTypeCheck[types.Datetime](out, 0))
				case "":
					require.Empty(t, out.GetStringAt(0))
				default:
					require.Equal(t, want, out.GetStringAt(0))
				}
			}
		})
	}
}

type epochViewContext struct {
	*MockCompilerContext
	ddl    string
	legacy bool
}

func (c *epochViewContext) GetRestoreViewLegacyEpoch() bool { return c.legacy }
func (c *epochViewContext) GetRootSql() string              { return c.ddl }

func TestUnixTimestampViewBinding(t *testing.T) {
	const ddl = "create view epoch_v as select unix_timestamp(ts) as u, unix_timestamp('2024-02-29') as i," +
		" unix_timestamp(s) as d, from_unixtime(x) as dt from epoch_t"
	for _, legacy := range []bool{true, false} {
		t.Run(fmt.Sprintf("legacy_%t", legacy), func(t *testing.T) {
			ctx := &epochViewContext{NewMockCompilerContext(true), ddl, legacy}
			db := ctx.DefaultDatabase()
			ctx.objects["epoch_t"] = &ObjectRef{SchemaName: db, ObjName: "epoch_t"}
			ctx.tables["epoch_t"] = &TableDef{Name: "epoch_t", DbName: db, TableType: catalog.SystemOrdinaryRel,
				Cols: []*ColDef{
					{Name: "ts", Typ: Type{Id: int32(types.T_timestamp), Width: 3, Scale: 3}},
					{Name: "s", Typ: Type{Id: int32(types.T_varchar), Width: 30}},
					{Name: "x", Typ: Type{Id: int32(types.T_float64)}},
				}}
			build := func(sql string) *Plan {
				t.Helper()
				stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				p, err := BuildPlan(ctx, stmt, false)
				require.NoError(t, err)
				return p
			}
			view := build(ddl).GetDdl().GetCreateView().TableDef
			var data ViewData
			require.NoError(t, json.Unmarshal([]byte(view.ViewSql.View), &data))
			require.Equal(t, !legacy, data.FreshEpochSemantics)
			require.True(t, data.RightJoinUsingStarOrder)
			if legacy {
				require.NotContains(t, view.ViewSql.View, "fresh_epoch_semantics")
				require.EqualValues(t, types.T_int64, view.Cols[0].Typ.Id)
				require.Zero(t, view.Cols[3].Typ.Scale)
			} else {
				require.EqualValues(t, types.T_decimal128, view.Cols[0].Typ.Id)
				require.EqualValues(t, 3, view.Cols[0].Typ.Scale)
				require.EqualValues(t, 6, view.Cols[3].Typ.Scale)
			}
			ctx.legacy = false
			view.DbName, view.TableType = db, catalog.SystemViewRel
			ctx.objects["epoch_v"] = &ObjectRef{SchemaName: db, ObjName: "epoch_v"}
			ctx.tables["epoch_v"] = view
			p := build("select * from epoch_v")
			for i, col := range GetResultColumnsFromPlan(p) {
				require.Equal(t, view.Cols[i].Typ.Id, col.Typ.Id)
				require.Equal(t, view.Cols[i].Typ.Scale, col.Typ.Scale)
			}
			slots := make(map[int32]bool)
			for _, node := range p.GetQuery().Nodes {
				for _, expr := range node.ProjectList {
					require.NoError(t, visitPlanExprTree(expr, func(e *Expr) error {
						if id, slot := function.DecodeOverloadID(e.GetF().GetFunc().GetObj()); id == function.UNIX_TIMESTAMP {
							slots[slot] = true
						}
						return nil
					}))
				}
			}
			if legacy {
				require.Equal(t, map[int32]bool{1: true, 2: true, 3: true}, slots)
			} else {
				require.Equal(t, map[int32]bool{5: true, 6: true, 7: true}, slots)
			}
		})
	}
}

func TestUnixTimestampTextConversion(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC
	for _, text := range []string{"+1.25e+0", "125E-2", "-1", "1+2", "1-2", "1e2+3", "1e-", "1.2foo"} {
		t.Run(text, func(t *testing.T) {
			params := vector.NewVec(types.T_text.ToType())
			defer params.Free(proc.Mp())
			for _, value := range []string{text, "%s.%f"} {
				require.NoError(t, vector.AppendBytes(params, []byte(value), false, proc.Mp()))
			}
			proc.SetPrepareParams(params)
			defer proc.SetPrepareParams(nil)
			makeParam := func(n int) *Expr {
				expr, err := (&baseBinder{}).baseBindParam(&tree.ParamExpr{Offset: n}, 0, false)
				require.NoError(t, err)
				return expr
			}
			for _, args := range [][]*Expr{{makePlan2StringConstExprWithType(text)}, {makeParam(0), makeParam(1)}} {
				expr, err := BindFuncExprImplByPlanExpr(t.Context(), "from_unixtime", args)
				require.NoError(t, err)
				out, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{batch.EmptyForConstFoldBatch})
				if free != nil {
					defer free()
				}
				switch text {
				case "+1.25e+0", "125E-2":
					require.NoError(t, err)
					require.False(t, out.IsNull(0))
					if len(args) == 1 {
						require.Equal(t, "1970-01-01 00:00:01.250000", vector.GetFixedAtWithTypeCheck[types.Datetime](out, 0).String2(6))
					} else {
						require.Equal(t, "01.250000", out.GetStringAt(0))
					}
				case "-1":
					require.NoError(t, err)
					require.True(t, out.IsNull(0))
				default:
					require.ErrorContains(t, err, "invalid numeric string")
				}
			}
		})
	}
}

func TestFromUnixTimeAndDateFormatPreserveNullableWithNotNullInputs(t *testing.T) {
	notNullCol := func(typ types.Type, pos int32) *Expr {
		pt := makePlan2Type(&typ)
		pt.NotNullable = true
		return GetColExpr(pt, 0, pos)
	}
	intCol := notNullCol(types.T_int64.ToType(), 0)
	dblCol := notNullCol(types.T_float64.ToType(), 1)
	decCol := notNullCol(types.New(types.T_decimal128, 10, 0), 2)
	dtCol := notNullCol(types.New(types.T_datetime, 0, 0), 3)
	fmtCol := notNullCol(types.New(types.T_varchar, 32, 0), 4)
	paramFmt, err := (&baseBinder{}).baseBindParam(&tree.ParamExpr{Offset: 0}, 0, false)
	require.NoError(t, err)
	paramFmt.Typ.NotNullable = true

	cases := []struct {
		name string
		fn   string
		args []*Expr
	}{
		{"from_unixtime(int)", "from_unixtime", []*Expr{intCol}},
		{"from_unixtime(double)", "from_unixtime", []*Expr{dblCol}},
		{"from_unixtime(decimal0)", "from_unixtime", []*Expr{decCol}},
		{"from_unixtime(int, const)", "from_unixtime", []*Expr{intCol, makePlan2StringConstExprWithType("%Y-%m-%d")}},
		{"from_unixtime(double, const)", "from_unixtime", []*Expr{dblCol, makePlan2StringConstExprWithType("%Y-%m-%d")}},
		{"from_unixtime(double, empty const)", "from_unixtime", []*Expr{dblCol, makePlan2StringConstExprWithType("")}},
		{"from_unixtime(int, col)", "from_unixtime", []*Expr{intCol, fmtCol}},
		{"from_unixtime(double, col)", "from_unixtime", []*Expr{dblCol, fmtCol}},
		{"from_unixtime(double, param)", "from_unixtime", []*Expr{dblCol, paramFmt}},
		{"date_format(dt, col)", "date_format", []*Expr{dtCol, fmtCol}},
		{"date_format(dt, empty const)", "date_format", []*Expr{dtCol, makePlan2StringConstExprWithType("")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := BindFuncExprImplByPlanExpr(t.Context(), tc.fn, tc.args)
			require.NoError(t, err)
			require.False(t, expr.Typ.NotNullable, "%s must remain nullable for NOT NULL inputs", tc.name)
		})
	}
}

func TestBindSessionTimestampVariableType(t *testing.T) {
	binder := &baseBinder{}
	for _, tc := range []struct {
		name   string
		expr   *tree.VarExpr
		wantID types.T
	}{
		{"sys_timestamp", &tree.VarExpr{Name: "timestamp", System: true}, types.T_float64},
		{"sys_TIMESTAMP_upper", &tree.VarExpr{Name: "TIMESTAMP", System: true}, types.T_float64},
		{"user_timestamp", &tree.VarExpr{Name: "timestamp", System: false}, types.T_text},
		{"other_sysvar", &tree.VarExpr{Name: "time_zone", System: true}, types.T_text},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound, err := binder.baseBindVar(tc.expr, 0, true)
			require.NoError(t, err)
			require.Equal(t, int32(tc.wantID), bound.Typ.Id)
		})
	}
}
