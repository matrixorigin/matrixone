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
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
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
