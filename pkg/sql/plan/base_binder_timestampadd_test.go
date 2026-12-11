// Copyright 2024 Matrix Origin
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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/stretchr/testify/require"
)

func TestBindTimestampAddReturnType(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		input, unitType types.T
		overload        int32
	}{
		{types.T_datetime, types.T_varchar, 1},
		{types.T_timestamp, types.T_varchar, 2},
		{types.T_datetime, types.T_char, 5},
		{types.T_timestamp, types.T_char, 6},
	} {
		for _, scale := range []int32{0, 3, 6} {
			input := tc.input.ToTypeWithScale(scale)
			registered, err := function.GetFunctionByName(ctx, "timestampadd", []types.Type{
				tc.unitType.ToType(), types.T_int64.ToType(), input,
			})
			require.NoError(t, err)
			require.Equal(t, types.New(tc.input, scale, scale), registered.GetReturnType())
			for _, unit := range []string{"MINUTE", "minute", "MiNuTe", "SECOND", "HOUR", "DAY", "MONTH", "YEAR", "microsecond", ""} {
				t.Run(fmt.Sprintf("%s/%s/%d/%s", tc.input, tc.unitType, scale, unit), func(t *testing.T) {
					unitExpr := timestampAddTestUnit(unit, tc.unitType)
					wantScale := scale
					if unit == "" || unit == "microsecond" {
						wantScale = 6
					}
					expr, err := BindFuncExprImplByPlanExpr(ctx, "timestampadd", []*Expr{
						unitExpr, makePlan2Int64ConstExprWithType(1), timestampAddTestColumn(input),
					})
					require.NoError(t, err)
					require.Equal(t, int32(tc.input), expr.Typ.Id)
					require.Equal(t, wantScale, expr.Typ.Scale)
					require.Equal(t, wantScale, expr.Typ.Width)
					fn, overload := function.DecodeOverloadID(expr.GetF().Func.Obj)
					require.Equal(t, int32(function.TIMESTAMPADD), fn)
					require.Equal(t, tc.overload, overload)
				})
			}
		}
	}

	for _, tc := range []struct {
		unit  string
		oid   types.T
		scale int32
	}{
		{"DAY", types.T_date, 0},
		{"day", types.T_date, 0},
		{"WEEK", types.T_date, 0},
		{"MONTH", types.T_date, 0},
		{"QUARTER", types.T_date, 0},
		{"YEAR", types.T_date, 0},
		{"MINUTE", types.T_datetime, 0},
		{"HOUR", types.T_datetime, 0},
		{"SECOND", types.T_datetime, 0},
		{"MICROSECOND", types.T_datetime, 6},
		{"bogus", types.T_datetime, 6},
		{"", types.T_datetime, 6},
	} {
		t.Run("date/"+tc.unit, func(t *testing.T) {
			expr, err := BindFuncExprImplByPlanExpr(ctx, "timestampadd", []*Expr{
				timestampAddTestUnit(tc.unit, types.T_varchar), makePlan2Int64ConstExprWithType(1),
				timestampAddTestColumn(types.T_date.ToType()),
			})
			require.NoError(t, err)
			require.Equal(t, int32(tc.oid), expr.Typ.Id)
			require.Equal(t, tc.scale, expr.Typ.Scale)
			require.Equal(t, tc.scale, expr.Typ.Width)
		})
	}

	t.Run("date/null_unit", func(t *testing.T) {
		expr, err := BindFuncExprImplByPlanExpr(ctx, "timestampadd", []*Expr{
			makePlan2NullConstExprWithType(), makePlan2Int64ConstExprWithType(1),
			timestampAddTestColumn(types.T_date.ToType()),
		})
		require.NoError(t, err)
		require.Equal(t, int32(types.T_datetime), expr.Typ.Id)
		require.Equal(t, int32(6), expr.Typ.Scale)
		require.Equal(t, int32(6), expr.Typ.Width)
	})

	expr, err := BindFuncExprImplByPlanExpr(ctx, "timestampadd", []*Expr{
		makePlan2StringConstExprWithType("MICROSECOND"), makePlan2Int64ConstExprWithType(1),
		makePlan2StringConstExprWithType("2024-02-29 23:59:58.250001"),
	})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_varchar), expr.Typ.Id)
	_, overload := function.DecodeOverloadID(expr.GetF().Func.Obj)
	require.Equal(t, int32(3), overload)
}

func timestampAddTestUnit(unit string, oid types.T) *Expr {
	if unit == "" {
		return timestampAddTestColumn(oid.ToType())
	}
	expr := makePlan2StringConstExprWithType(unit)
	expr.Typ.Id = int32(oid)
	return expr
}

func timestampAddTestColumn(typ types.Type) *Expr {
	return &Expr{Typ: makePlan2Type(&typ), Expr: &pb.Expr_Col{Col: &ColRef{}}}
}

func TestBindTimestampAddCTEBounds(t *testing.T) {
	opt := NewMockOptimizer(false)
	proc := opt.CurrentContext().GetProcess()
	cleanupMockProcess(t, proc)
	p, err := buildSingleStmt(opt, t, `
WITH events AS (
  SELECT 9007199254740992 AS ref, CAST('2024-03-01 07:59:58.000000' AS DATETIME(6)) AS at_local, 480 AS offset_min
  UNION ALL SELECT 9007199254740993, CAST('2024-02-29 18:59:58.000000' AS DATETIME(6)), -300
  UNION ALL SELECT 9007199254740994, CAST('2024-03-01 05:44:58.000000' AS DATETIME(6)), 345
  UNION ALL SELECT 9007199254740995, CAST('2024-02-29 18:59:58.250001' AS DATETIME(6)), -300
  UNION ALL SELECT 9007199254740996, CAST('2024-02-29 23:59:58.250001' AS DATETIME(6)), 0
  UNION ALL SELECT 9007199254740997, CAST('2024-03-01 05:45:00.000008' AS DATETIME(6)), 345
  UNION ALL SELECT 9007199254740998, CAST('2024-03-01 08:00:00.250009' AS DATETIME(6)), 480
), normalized AS (
  SELECT ref, TIMESTAMPADD(MINUTE, -offset_min, at_local) AS utc FROM events
)
SELECT utc,
       utc >= '2024-02-29 23:59:58.250001' AS plain_lower,
       utc < '2024-03-01 00:00:00.250009' AS plain_upper,
       '2024-02-29 23:59:58.250001' <= utc AS commuted_lower,
       utc >= CAST('2024-02-29 23:59:58.250001' AS DATETIME(6)) AS typed_lower,
       utc < CAST('2024-03-01 00:00:00.250009' AS DATETIME(6)) AS typed_upper
FROM normalized`)
	require.NoError(t, err)
	columns := GetResultColumnsFromPlan(p)
	require.Len(t, columns, 6)
	require.Equal(t, "utc", columns[0].Name)
	require.Equal(t, int32(types.T_datetime), columns[0].Typ.Id)
	require.Equal(t, int32(6), columns[0].Typ.Scale)
	require.Equal(t, int32(6), columns[0].Typ.Width)

	q := p.GetQuery()
	root := q.Nodes[q.Steps[len(q.Steps)-1]]
	fold := rule.NewConstantFold(false)
	for i, tc := range []struct {
		op    string
		bound int
		value string
	}{
		{">=", 1, "2024-02-29 23:59:58.250001"},
		{"<", 1, "2024-03-01 00:00:00.250009"},
		{"<=", 0, "2024-02-29 23:59:58.250001"},
		{">=", 1, "2024-02-29 23:59:58.250001"},
		{"<", 1, "2024-03-01 00:00:00.250009"},
	} {
		t.Run(columns[i+1].Name, func(t *testing.T) {
			comparison := root.ProjectList[i+1].GetF()
			require.NotNil(t, comparison)
			require.Equal(t, tc.op, comparison.Func.ObjName)
			require.Equal(t, int32(6), comparison.Args[1-tc.bound].Typ.Scale)
			bound := comparison.Args[tc.bound]
			require.Equal(t, int32(types.T_datetime), bound.Typ.Id)
			require.Equal(t, int32(6), bound.Typ.Scale)
			if cast := bound.GetF(); cast != nil {
				require.Equal(t, "cast", cast.Func.ObjName)
				require.Equal(t, tc.value, cast.Args[0].GetLit().GetSval())
				require.Equal(t, int32(6), cast.Args[1].Typ.Scale)
			}
			node := &Node{ProjectList: []*Expr{DeepCopyExpr(bound)}}
			fold.Apply(node, nil, proc)
			folded := node.ProjectList[0]
			require.Equal(t, int32(6), folded.Typ.Scale)
			require.IsType(t, &pb.Literal_Datetimeval{}, folded.GetLit().GetValue())
			require.Equal(t, tc.value, types.Datetime(folded.GetLit().GetDatetimeval()).String2(6))
		})
	}
}

func TestBindTimestampAddRuntimeBounds(t *testing.T) {
	opt := NewMockOptimizer(false)
	proc := opt.CurrentContext().GetProcess()
	cleanupMockProcess(t, proc)
	datetime := types.T_datetime.ToTypeWithScale(6)
	text := types.T_varchar.ToType()
	for _, tc := range []struct {
		name, op, bound string
		nullInput       bool
		nullCount       bool
		nullBound       bool
		want            bool
		errCode         uint16
	}{
		{name: "lower inclusive", op: ">=", bound: "2024-02-29 23:59:58.250001", want: true},
		{name: "upper exclusive", op: "<", bound: "2024-02-29 23:59:58.250001"},
		{name: "one microsecond above", op: ">=", bound: "2024-02-29 23:59:58.250002"},
		{name: "null input", op: ">=", bound: "2024-02-29 23:59:58.250001", nullInput: true},
		{name: "null interval", op: ">=", bound: "2024-02-29 23:59:58.250001", nullCount: true},
		{name: "null bound", op: ">=", nullBound: true},
		{name: "empty bound", op: ">="},
		{name: "malformed bound", op: ">=", bound: "not a datetime", errCode: moerr.ErrInvalidInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dt, err := types.ParseDatetime("2024-02-29 23:58:58.250001", 6)
			require.NoError(t, err)
			input := &Expr{
				Typ:  makePlan2Type(&datetime),
				Expr: &pb.Expr_Lit{Lit: &pb.Literal{Isnull: tc.nullInput, Value: &pb.Literal_Datetimeval{Datetimeval: int64(dt)}}},
			}
			count := makePlan2Int64ConstExprWithType(1)
			count.GetLit().Isnull = tc.nullCount
			utc, err := BindFuncExprImplByPlanExpr(proc.Ctx, "timestampadd", []*Expr{
				makePlan2StringConstExprWithType("minute"), count, input,
			})
			require.NoError(t, err)
			comparison, err := BindFuncExprImplByPlanExpr(proc.Ctx, tc.op, []*Expr{utc, timestampAddTestColumn(text)})
			require.NoError(t, err)
			cast := comparison.GetF().Args[1]
			require.Equal(t, int32(6), cast.Typ.Scale)
			require.Equal(t, "cast", cast.GetF().Func.ObjName)
			require.NotNil(t, cast.GetF().Args[0].GetCol())

			b := batch.NewWithSize(1)
			defer b.Clean(proc.Mp())
			b.Vecs[0] = vector.NewVec(text)
			require.NoError(t, vector.AppendBytes(b.Vecs[0], []byte(tc.bound), tc.nullBound, proc.Mp()))
			b.SetRowCount(1)
			vec, free, err := colexec.GetReadonlyResultFromExpression(proc, comparison, []*batch.Batch{b})
			if free != nil {
				defer free()
			}
			if tc.errCode != 0 {
				require.True(t, moerr.IsMoErrCode(err, tc.errCode), "got %v, want error code %d", err, tc.errCode)
				return
			}
			require.NoError(t, err)
			wantNull := tc.nullInput || tc.nullCount || tc.nullBound || tc.bound == ""
			require.Equal(t, wantNull, vec.IsNull(0))
			if !wantNull {
				require.Equal(t, tc.want, vector.GetFixedAtWithTypeCheck[bool](vec, 0))
			}
		})
	}
}
