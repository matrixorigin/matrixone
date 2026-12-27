// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// The expected values are the results of MySQL 8.4.
func TestIntegerDivStringFloatJSONOperandsEvaluate(t *testing.T) {
	ctx := context.Background()
	proc := testutil.NewProcess(t)
	for _, tc := range []struct {
		sql      string
		want     int64
		wantNull bool
	}{
		{sql: "'7' div '7'", want: 1},
		{sql: "'7' div '2'", want: 3},
		{sql: "'-7' div '2'", want: -3},
		{sql: "'7.9' div '2'", want: 3},
		{sql: "cast('7' as char(20)) div cast('2' as text)", want: 3},
		{sql: "cast('7' as text) div cast('2' as varchar(20))", want: 3},
		{sql: "cast(7 as float) div cast('2' as json)", want: 3},
		{sql: "cast('2' as json) div cast(7 as float)", want: 0},
		{sql: "null div '7'", wantNull: true},
		{sql: "'7' div null", wantNull: true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "select "+tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ast := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			bound, err := NewDefaultBinder(ctx, nil, nil, planpb.Type{}, nil).BindExpr(ast, 0, false)
			require.NoError(t, err)
			require.Equal(t, int32(types.T_int64), bound.Typ.Id)
			folded, err := ConstantFold(batch.EmptyForConstFoldBatch, bound, proc, false, true)
			require.NoError(t, err)
			result, free, err := colexec.GetReadonlyResultFromExpression(proc, folded, []*batch.Batch{batch.EmptyForConstFoldBatch})
			require.NoError(t, err)
			defer free()
			require.Equal(t, tc.wantNull, result.IsConstNull() || result.IsNull(0))
			if !tc.wantNull {
				require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[int64](result, 0))
			}
		})
	}
}

func TestIntegerDivStringFloatJSONColumnsBind(t *testing.T) {
	column := func(oid types.T) *Expr {
		return &Expr{Typ: planpb.Type{Id: int32(oid)}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}}
	}
	texts := []types.T{types.T_char, types.T_varchar, types.T_text}
	pairs := make([][2]types.T, 0, 2+len(texts)*len(texts))
	pairs = append(pairs, [2]types.T{types.T_float32, types.T_json}, [2]types.T{types.T_json, types.T_float32})
	for _, left := range texts {
		for _, right := range texts {
			pairs = append(pairs, [2]types.T{left, right})
		}
	}
	for _, pair := range pairs {
		t.Run(pair[0].String()+" div "+pair[1].String(), func(t *testing.T) {
			bound, err := BindFuncExprImplByPlanExpr(context.Background(), "div", []*Expr{column(pair[0]), column(pair[1])})
			require.NoError(t, err)
			require.Equal(t, int32(types.T_int64), bound.Typ.Id)
			for _, arg := range bound.GetF().Args {
				require.Equal(t, int32(types.T_float64), arg.Typ.Id)
			}
		})
	}

	_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, "select n_name div n_comment, n_comment div n_name from nation")
	require.NoError(t, err)
}

// A parameter next to a string is bound as TEXT when the statement is prepared.
func TestIntegerDivStringAndParamPrepare(t *testing.T) {
	for _, tc := range []struct {
		sql   string
		param int64
	}{
		{sql: "prepare issue36041_left from 'select ''7'' div ?'", param: 2},
		{sql: "prepare issue36041_right from 'select ? div ''2'''", param: 7},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			queryPlan := prepared.GetDcl().GetPrepare().Plan
			filled, _, err := FillValuesOfParamsInPlanWithSpecialization(context.Background(), queryPlan, []any{sqlIntParam(tc.param)})
			require.NoError(t, err)
			got, err := evalPreparedDivExpr(t, filled)
			require.NoError(t, err)
			require.Equal(t, int64(3), got)
		})
	}
}

// / shares the cast rule of DIV, so FLOAT with JSON must bind there too.
func TestDivFloatJSONColumnsBind(t *testing.T) {
	column := func(oid types.T) *Expr {
		return &Expr{Typ: planpb.Type{Id: int32(oid)}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}}
	}
	for _, pair := range [][2]types.T{{types.T_float32, types.T_json}, {types.T_json, types.T_float32}} {
		bound, err := BindFuncExprImplByPlanExpr(context.Background(), "/", []*Expr{column(pair[0]), column(pair[1])})
		require.NoError(t, err, "%s / %s", pair[0], pair[1])
		require.Equal(t, int32(types.T_float64), bound.Typ.Id)
	}
}
