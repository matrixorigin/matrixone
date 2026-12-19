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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/stretchr/testify/require"
)

func TestPreparedNumericContextKeepsExplicitDecimalThroughWeakLiteral(t *testing.T) {
	prepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		"prepare stmt_decimal_weak_literal from 'select cast(abs(? + 0.5) as decimal(20,2))'")
	require.NoError(t, err)

	paramTypes := collectUniquePlanParamTypes(t, prepared.GetDcl().GetPrepare().Plan)
	require.Len(t, paramTypes, 1)
	for _, typ := range paramTypes {
		require.Equal(t, int32(types.T_decimal128), typ.Id)
		require.Equal(t, int32(20), typ.Width)
		require.Equal(t, int32(2), typ.Scale)
	}

	doublePrepared, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		"prepare stmt_double_weak_literal from 'select cast(abs(? + 0.5) as double)'")
	require.NoError(t, err)
	doubleParamTypes := collectUniquePlanParamTypes(t, doublePrepared.GetDcl().GetPrepare().Plan)
	require.Len(t, doubleParamTypes, 1)
	for _, typ := range doubleParamTypes {
		require.Equal(t, int32(types.T_float64), typ.Id)
	}
}

func TestPreparedNumericContextUsesInsertValuesTarget(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		want       planpb.Type
		paramCount int
	}{
		{
			name: "binary arithmetic",
			sql:  "insert into constraint_test.emp (sal) values (? + ?)",
			want: planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
		},
		{
			name: "mod function",
			sql:  "insert into constraint_test.emp (sal) values (mod(?, ?))",
			want: planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
		},
		{
			name: "double sibling overrides decimal target",
			sql:  "insert into constraint_test.emp (sal) values ((? + ?) + cast(1 as double))",
			want: planpb.Type{Id: int32(types.T_float64)},
		},
		{
			name:       "numeric function",
			sql:        "insert into constraint_test.emp (sal) values (abs(?))",
			want:       planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			paramCount: 1,
		},
		{
			name:       "parenthesized numeric function",
			sql:        "insert into constraint_test.emp (sal) values (((abs(?))))",
			want:       planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			paramCount: 1,
		},
		{
			name:       "cast wrapped numeric function",
			sql:        "insert into constraint_test.emp (sal) values (cast(abs(?) as decimal(7, 2)))",
			want:       planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			paramCount: 1,
		},
		{
			name:       "numeric function inside arithmetic",
			sql:        "insert into constraint_test.emp (sal) values (abs(?) + 0)",
			want:       planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			paramCount: 1,
		},
		{
			name:       "replace numeric function",
			sql:        "replace into constraint_test.emp (sal) values (abs(?))",
			want:       planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			paramCount: 1,
		},
		{
			name:       "insert set numeric function",
			sql:        "insert into constraint_test.emp set sal = abs(?)",
			want:       planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			paramCount: 1,
		},
		{
			name:       "replace set numeric function",
			sql:        "replace into constraint_test.emp set sal = abs(?)",
			want:       planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			paramCount: 1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			stmts, err := mysql.Parse(optimizer.CurrentContext().GetContext(), test.sql, 1)
			require.NoError(t, err)

			queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
			require.NoError(t, err)

			paramTypes := collectUniquePlanParamTypes(t, queryPlan)
			paramCount := test.paramCount
			if paramCount == 0 {
				paramCount = 2
			}
			require.Len(t, paramTypes, paramCount)
			for _, typ := range paramTypes {
				require.Equal(t, test.want.Id, typ.Id)
				if test.want.Id == int32(types.T_decimal64) {
					require.Equal(t, test.want, typ)
				}
			}
		})
	}
}

func TestNumericValuesFunctionWithoutParamsKeepsOwnArgDomain(t *testing.T) {
	tests := []string{
		"insert into constraint_test.emp (sal) values (length(100000.5))",
		"insert into constraint_test.emp (sal) values (char_length(100000.5))",
		"replace into constraint_test.emp (sal) values (length(100000.5))",
		"insert into constraint_test.emp set sal = char_length(100000.5)",
	}

	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			stmts, err := mysql.Parse(optimizer.CurrentContext().GetContext(), sql, 1)
			require.NoError(t, err)

			_, err = BuildPlan(optimizer.CurrentContext(), stmts[0], false, nil)
			require.NoError(t, err)
		})
	}
}

func TestPreparedNumericReturningFunctionKeepsIndependentArgDomain(t *testing.T) {
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	stmts, err := mysql.Parse(optimizer.CurrentContext().GetContext(),
		"insert into constraint_test.emp (empno) values (field(?, ?, ?))", 1)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
	require.NoError(t, err)
	found := false
	check := func(expr *planpb.Expr) {
		walkPlanExpr(expr, func(item *planpb.Expr) {
			fn := item.GetF()
			if fn == nil || fn.Func == nil || fn.Func.ObjName != "field" {
				return
			}
			found = true
			require.Len(t, fn.Args, 3)
			for _, arg := range fn.Args {
				require.Equal(t, int32(types.T_text), arg.Typ.Id)
			}
		})
	}
	for _, node := range queryPlan.GetQuery().Nodes {
		for _, expr := range node.ProjectList {
			check(expr)
		}
		if node.RowsetData != nil {
			for _, col := range node.RowsetData.Cols {
				for _, data := range col.Data {
					check(data.Expr)
				}
			}
		}
	}
	require.True(t, found)
}

func TestPreparedNumericContextUsesInsertSelectTarget(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		want       types.T
		paramCount int
	}{
		{
			name:       "direct select",
			sql:        "insert into constraint_test.emp (sal) select ? + ?",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "dynamic abs inherits target",
			sql:        "insert into constraint_test.emp (sal) select abs(?)",
			want:       types.T_decimal64,
			paramCount: 1,
		},
		{
			name:       "parenthesized dynamic abs inherits target",
			sql:        "insert into constraint_test.emp (sal) select (abs(?))",
			want:       types.T_decimal64,
			paramCount: 1,
		},
		{
			name:       "dynamic floor inherits target",
			sql:        "insert into constraint_test.emp (sal) select floor(?)",
			want:       types.T_decimal64,
			paramCount: 1,
		},
		{
			name:       "parenthesized select",
			sql:        "insert into constraint_test.emp (sal) (select ? + ?)",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "union select",
			sql:        "insert into constraint_test.emp (sal) (select ? + ? union all select ? + ?)",
			want:       types.T_decimal64,
			paramCount: 4,
		},
		{
			name:       "double sibling overrides target",
			sql:        "insert into constraint_test.emp (sal) select (? + ?) + cast(1 as double)",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name: "case double result overrides target",
			sql: "insert into constraint_test.emp (sal) select ? + " +
				"case when 1 = 1 then cast(1 as double) else 0 end",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "if double result overrides target",
			sql: "insert into constraint_test.emp (sal) select ? + " +
				"if(1 = 1, cast(-100000 as double), 0)",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "coalesce double result overrides target",
			sql: "insert into constraint_test.emp (sal) select ? + " +
				"coalesce(cast(-100000 as double), 0)",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "ifnull double result overrides target",
			sql: "insert into constraint_test.emp (sal) select ? + " +
				"ifnull(cast(-100000 as double), 0)",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "nullif double result overrides target",
			sql: "insert into constraint_test.emp (sal) select ? + " +
				"nullif(cast(-100000 as double), 0)",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "abs double result overrides target",
			sql: "insert into constraint_test.emp (sal) select ? + " +
				"abs(cast(-100000 as double))",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "abs nested arithmetic double result overrides target",
			sql: "insert into constraint_test.emp (sal) select ? + " +
				"abs(? + cast(-100000 as double))",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name: "floor double result overrides target",
			sql: "insert into constraint_test.emp (sal) select ? + " +
				"floor(cast(-100000 as double))",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "power double result overrides target",
			sql: "insert into constraint_test.emp (sal) select ? + " +
				"power(cast(-100000 as double), 1)",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name:       "dynamic sqrt fixes approximate domain",
			sql:        "insert into constraint_test.emp (sal) select ? + sqrt(?)",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name:       "dynamic power fixes approximate domain",
			sql:        "insert into constraint_test.emp (sal) select ? + power(?, ?)",
			want:       types.T_float64,
			paramCount: 3,
		},
		{
			name: "derived dynamic sqrt propagates approximate domain",
			sql: "insert into constraint_test.emp (sal) " +
				"select ? + sqrt(d.x) from (select ? + ? as x) d",
			want:       types.T_float64,
			paramCount: 3,
		},
		{
			name: "cte dynamic power propagates approximate domain",
			sql: "insert into constraint_test.emp (sal) " +
				"with c as (select ? + ? as x) select ? + power(c.x, ?) from c",
			want:       types.T_float64,
			paramCount: 4,
		},
		{
			name:       "dynamic arithmetic inside abs keeps target",
			sql:        "insert into constraint_test.emp (sal) select abs(? + ?)",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "derived arithmetic inside abs propagates target",
			sql: "insert into constraint_test.emp (sal) " +
				"select abs(d.x + 0) from (select ? + ? as x) d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "cte unary inside abs propagates target",
			sql: "insert into constraint_test.emp (sal) " +
				"with c as (select ? + ? as x) select abs(-c.x) from c",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "schema qualified table does not shadow cte lineage",
			sql: "insert into constraint_test.emp (empno, sal) " +
				"with emp as (select ? + ? as x) " +
				"select p.empno, q.x from constraint_test.emp p cross join emp q",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "long cte chain propagates target",
			sql: "insert into constraint_test.emp (sal) " +
				"with c1 as (select ? + ? as x), " +
				"c2 as (select x from c1), c3 as (select x from c2), " +
				"c4 as (select x from c3), c5 as (select x from c4), " +
				"c6 as (select x from c5), c7 as (select x from c6), " +
				"c8 as (select x from c7) select x from c8",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "aggregate double result overrides target",
			sql: "insert into constraint_test.emp (sal) " +
				"select ? + avg(cast(100000 as double)) from nation",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "window double result overrides target",
			sql: "insert into constraint_test.emp (sal) " +
				"select ? + avg(cast(100000 as double)) over () from nation",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "union common double domain overrides target",
			sql: "insert into constraint_test.emp (sal) " +
				"(select ? + ? union all select cast(0 as double))",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name: "intersect common double domain overrides target",
			sql: "insert into constraint_test.emp (sal) " +
				"(select ? + ? intersect select cast(0 as double))",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name: "minus common double domain overrides target",
			sql: "insert into constraint_test.emp (sal) " +
				"(select ? + ? minus select cast(0 as double))",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name: "nested non numeric function exposes only final numeric result",
			sql: "insert into constraint_test.emp (sal) select ? + " +
				"length(concat(cast(1 as decimal(30, 2)), ''))",
			want:       types.T_decimal64,
			paramCount: 1,
		},
		{
			name: "case result arithmetic keeps target",
			sql: "insert into constraint_test.emp (sal) select " +
				"case when 1 = 1 then ? + ? else 0 end",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "group by position",
			sql:        "insert into constraint_test.emp (sal) select ? + ? from constraint_test.emp group by 1",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "scalar subquery",
			sql:        "insert into constraint_test.emp (sal) select (select ? + ?)",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "scalar subquery inside arithmetic",
			sql:        "insert into constraint_test.emp (sal) select (select ? + ?) + 0",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "scalar subquery follows double sibling domain",
			sql:        "insert into constraint_test.emp (sal) select (select ? + ?) + cast(1 as double)",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name:       "outer parameter follows scalar subquery double domain",
			sql:        "insert into constraint_test.emp (sal) select (select cast(1 as double)) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "outer parameter follows scalar derived values double domain",
			sql: "insert into constraint_test.emp (sal) select " +
				"(select d.x from (values row(cast(-100000 as double))) as d(x)) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "outer parameter follows scalar parenthesized values double domain",
			sql: "insert into constraint_test.emp (sal) select " +
				"(select d.x from ((values row(cast(-100000 as double)))) as d(x)) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "outer parameter follows scalar derived column double domain",
			sql: "insert into constraint_test.emp (sal) select " +
				"(select x from (select cast(1 as double) as x) d) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "outer parameter follows nested scalar derived column double domain",
			sql: "insert into constraint_test.emp (sal) select " +
				"(select d.x from (select x from (select cast(1 as double) as x) s) d) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "outer parameter follows scalar derived star double domain",
			sql: "insert into constraint_test.emp (sal) select " +
				"(select x from (select * from (select cast(1 as double) as x) s) d) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "outer parameter follows scalar qualified star double domain",
			sql: "insert into constraint_test.emp (sal) select " +
				"(select x from (select s.* from (select cast(1 as double) as x) s) d) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "outer parameter follows scalar cte column double domain",
			sql: "insert into constraint_test.emp (sal) select " +
				"(select x from (with c as (select cast(1 as double) as x) select x from c) d) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "outer parameter follows scalar cte star double domain",
			sql: "insert into constraint_test.emp (sal) select " +
				"(select x from (with c as (select cast(1 as double) as x), " +
				"d as (select * from c) select x from d) q) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "outer parameter follows scalar qualified cte star double domain",
			sql: "insert into constraint_test.emp (sal) select " +
				"(with c as (select cast(1 as double) as x) select c.* from c) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "outer parameter follows scalar merged join star double domain",
			sql: "insert into constraint_test.emp (sal) select " +
				"(select x from (select * from (select 1 as a) l join " +
				"(select 1 as a, cast(1 as double) as x) r using (a)) d) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name: "outer parameter follows scalar natural join star double domain",
			sql: "insert into constraint_test.emp (sal) select " +
				"(select x from (select * from (select 1 as a) l natural join " +
				"(select 1 as a, cast(1 as double) as x) r) d) + ?",
			want:       types.T_float64,
			paramCount: 1,
		},
		{
			name:       "outer parameter keeps decimal target with scalar integer subquery",
			sql:        "insert into constraint_test.emp (sal) select (select 1) + ?",
			want:       types.T_decimal64,
			paramCount: 1,
		},
		{
			name:       "scalar subquery inside unary arithmetic",
			sql:        "insert into constraint_test.emp (sal) select -(select ? + ?)",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "scalar subquery inside mod",
			sql:        "insert into constraint_test.emp (sal) select mod((select ? + ?), 1)",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "derived table passthrough",
			sql:        "insert into constraint_test.emp (sal) select x from (select ? + ? as x) d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "derived arithmetic passthrough",
			sql:        "insert into constraint_test.emp (sal) select d.x + 0 from (select ? + ? as x) d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "derived dynamic abs passthrough",
			sql:        "insert into constraint_test.emp (sal) select abs(d.x) from (select ? + ? as x) d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "derived values alias passthrough",
			sql:        "insert into constraint_test.emp (sal) select d.x from (values row(? + ?)) as d(x)",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "derived values default column passthrough",
			sql:        "insert into constraint_test.emp (sal) select d.column_0 from (values row(? + ?)) as d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "derived parenthesized values passthrough",
			sql:        "insert into constraint_test.emp (sal) select d.x from ((values row(? + ?))) as d(x)",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "derived values union passthrough",
			sql: "insert into constraint_test.emp (sal) select d.x " +
				"from ((values row(? + ?)) union all select ? + ?) as d(x)",
			want:       types.T_decimal64,
			paramCount: 4,
		},
		{
			name: "derived values multiple rows passthrough",
			sql: "insert into constraint_test.emp (sal) select d.x " +
				"from (values row(? + ?), row(? + ?)) as d(x)",
			want:       types.T_decimal64,
			paramCount: 4,
		},
		{
			name: "derived values target column only",
			sql: "insert into constraint_test.emp (sal) select d.x " +
				"from (values row(1, ? + ?)) as d(ignored, x)",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "derived if root passthrough",
			sql: "insert into constraint_test.emp (sal) select if(1 = 1, d.x, 0) " +
				"from (select ? + ? as x) d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "derived case root passthrough",
			sql: "insert into constraint_test.emp (sal) select " +
				"case when 1 = 1 then d.x else 0 end from (select ? + ? as x) d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "derived arithmetic double sibling overrides target",
			sql: "insert into constraint_test.emp (sal) select d.x + cast(0 as double) " +
				"from (select ? + ? as x) d",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name:       "unnamed sibling does not block derived passthrough",
			sql:        "insert into constraint_test.emp (sal) select d.x from (select ? + ? as x, 1) d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "physical source advances unqualified star target",
			sql: "insert into constraint_test.emp (empno, ename, job, mgr, sal) " +
				"select * from nation cross join (select ? + ? as v) d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "nested derived table passthrough",
			sql:        "insert into constraint_test.emp (sal) select x from (select x from (select ? + ? as x) d1) d2",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "nested derived star passthrough",
			sql:        "insert into constraint_test.emp (sal) select d.x from (select * from (select ? + ? as x) s) d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "nested derived merged star passthrough",
			sql: "insert into constraint_test.emp (sal) select d.v from " +
				"(select * from (select 1 as a) x join (select 1 as a, ? + ? as v) y using (a)) d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "sibling reads enclosing cte before its namesake is declared",
			sql: "insert into constraint_test.emp (sal, empno) with x as (select ? + ? as v) " +
				"(with d as (select v from x), x as (select 1 as v) select d.v, x.v from d cross join x)",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "parenthesized cte passthrough",
			sql:        "insert into constraint_test.emp (sal) (with c as (select ? + ? as x) select x from c)",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "cte passthrough",
			sql:        "insert into constraint_test.emp (sal) with c as (select ? + ? as x) select x from c",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "cte arithmetic passthrough",
			sql: "insert into constraint_test.emp (sal) with c as (select ? + ? as x) " +
				"select x + 0 from c",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "cte dynamic abs passthrough",
			sql: "insert into constraint_test.emp (sal) with c as (select ? + ? as x) " +
				"select abs(c.x) from c",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "cte coalesce root passthrough",
			sql: "insert into constraint_test.emp (sal) with c as (select ? + ? as x) " +
				"select coalesce(c.x, 0) from c",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "aliased cte passthrough",
			sql:        "insert into constraint_test.emp (sal) with c(y) as (select ? + ?) select q.y from c q",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "derived column alias passthrough",
			sql:        "insert into constraint_test.emp (sal) select d.y from (select ? + ?) d(y)",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name:       "derived qualified star passthrough",
			sql:        "insert into constraint_test.emp (sal, comm) select d.* from (select ? + ? as x, ? + ? as y) d",
			want:       types.T_decimal64,
			paramCount: 4,
		},
		{
			name: "derived union passthrough",
			sql: "insert into constraint_test.emp (sal) select d.x from " +
				"(select ? + ? as x union all select ? + ?) d",
			want:       types.T_decimal64,
			paramCount: 4,
		},
		{
			name: "chained cte passthrough",
			sql: "insert into constraint_test.emp (sal) " +
				"with c as (select ? + ? as x), d as (select x from c) select x from d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "chained cte star passthrough",
			sql: "insert into constraint_test.emp (sal) " +
				"with c as (select ? + ? as x), d as (select * from c) select d.x from d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "derived conflicting targets fall back",
			sql: "insert into constraint_test.emp (sal, empno) " +
				"select d.x, d.x from (select ? + ? as x) d",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name: "derived values conflicting targets fall back",
			sql: "insert into constraint_test.emp (sal, empno) " +
				"select d.x, d.x from (values row(? + ?)) as d(x)",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name: "derived conflicting targets reverse order fall back",
			sql: "insert into constraint_test.emp (empno, sal) " +
				"select d.x, d.x from (select ? + ? as x) d",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name: "cte conflicting targets fall back",
			sql: "insert into constraint_test.emp (sal, empno) " +
				"with c as (select ? + ? as x) select c.x, c.x from c",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name: "cte conflict stays ambiguous across three aliases",
			sql: "insert into constraint_test.emp (sal, empno, mgr) " +
				"with c as (select ? + ? as x) select a.x, b.x, d.x " +
				"from c a cross join c b cross join c d",
			want:       types.T_float64,
			paramCount: 2,
		},
		{
			name: "derived identical targets propagate",
			sql: "insert into constraint_test.emp (sal, comm) " +
				"select d.x, d.x from (select ? + ? as x) d",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "recursive cte seed target",
			sql: "insert into constraint_test.emp (sal) with recursive c(x) as " +
				"(select ? + ? union all select x from c where x < 1) select x from c",
			want:       types.T_decimal64,
			paramCount: 2,
		},
		{
			name: "recursive cte member target",
			sql: "insert into constraint_test.emp (sal) with recursive c(x) as " +
				"(select 0 union all select ? + ? from c where x < 1) select x from c",
			want:       types.T_decimal64,
			paramCount: 2,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			stmts, err := mysql.Parse(optimizer.CurrentContext().GetContext(), test.sql, 1)
			require.NoError(t, err)

			queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
			require.NoError(t, err)

			paramTypes := collectUniquePlanParamTypes(t, queryPlan)
			require.Len(t, paramTypes, test.paramCount)
			for _, typ := range paramTypes {
				require.Equal(t, int32(test.want), typ.Id)
				if test.want == types.T_decimal64 {
					require.Equal(t, int32(7), typ.Width)
					require.Equal(t, int32(2), typ.Scale)
				}
			}
		})
	}
}

func TestPreparedNumericFunctionControlArgUsesOverloadType(t *testing.T) {
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	stmts, err := mysql.Parse(
		optimizer.CurrentContext().GetContext(),
		"insert into constraint_test.emp (sal) select round(?, ?)",
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
	require.NoError(t, err)

	paramTypes := collectUniquePlanParamTypes(t, queryPlan)
	require.Equal(t, planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2}, paramTypes[1])
	require.Equal(t, int32(types.T_int64), paramTypes[2].Id)
}

func TestPreparedNumericAggregateReachesCorrelatedDerivedTable(t *testing.T) {
	optimizer := NewMockOptimizer(true, newPlanTestProcess(t))
	// SUM seeds a float64 target for d.x before the correlated derived source is
	// bound, exercising the numeric-projection buildTable entry.
	stmt, err := mysql.ParseOne(
		optimizer.CurrentContext().GetContext(),
		"insert into constraint_test.emp (sal) "+
			"select (select sum(d.x) from "+
			"(select ? as x from NATION n2 "+
			"where n2.N_REGIONKEY = n1.N_REGIONKEY) d) from NATION n1",
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmt, true, nil)
	require.NoError(t, err)

	paramTypes := collectUniquePlanParamTypes(t, queryPlan)
	require.Equal(t, map[int32]planpb.Type{
		1: {Id: int32(types.T_float64)},
	}, paramTypes)
	require.True(t, hasJoinType(queryPlan.GetQuery(), planpb.Node_LEFT))
	assertReachablePlanHasNoCorrelatedExpr(t, queryPlan.GetQuery())
}

func TestSeedNumericSourceTargetKeepsAmbiguousPositionEmpty(t *testing.T) {
	decimal72 := planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2}
	decimal74 := planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 4}
	source := numericProjectionSourceInfo{
		targets:         make([]planpb.Type, 1),
		targetAmbiguous: make([]bool, 1),
	}

	seedNumericSourceTarget(&source, 0, decimal72)
	require.Equal(t, decimal72, source.targets[0])
	seedNumericSourceTarget(&source, 0, decimal72)
	require.Equal(t, decimal72, source.targets[0])

	seedNumericSourceTarget(&source, 0, decimal74)
	require.Equal(t, planpb.Type{}, source.targets[0])
	require.True(t, source.targetAmbiguous[0])

	seedNumericSourceTarget(&source, 0, decimal72)
	require.Equal(t, planpb.Type{}, source.targets[0])
}

func TestStoreNumericTableProjectionTargetsKeepsConflictAmbiguous(t *testing.T) {
	decimal72 := planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2}
	uint32Type := planpb.Type{Id: int32(types.T_uint32)}
	source := &tree.Select{}
	targets := make(map[*tree.Select][]planpb.Type)
	ambiguous := make(map[*tree.Select][]bool)

	storeNumericTableProjectionTargetsWithMerge(targets, ambiguous, source, []planpb.Type{decimal72}, false)
	storeNumericTableProjectionTargetsWithMerge(targets, ambiguous, source, []planpb.Type{uint32Type}, false)
	require.Equal(t, planpb.Type{}, targets[source][0])
	require.True(t, ambiguous[source][0])

	storeNumericTableProjectionTargetsWithMerge(targets, ambiguous, source, []planpb.Type{uint32Type}, false)
	require.Equal(t, planpb.Type{}, targets[source][0])
	require.True(t, ambiguous[source][0])
}

func TestPreparedNumericContextUsesPaginatedValuesCTEProjection(t *testing.T) {
	const target = "dst_num (i, sal) "
	const explicit = "(with v(i) as (values row(1)) select v.*, ? + ? as sal from v limit 2)"
	const implicit = "(with v as (values row(1)) select v.*, ? + ? as sal from v limit 2)"
	const outerLimit = " limit 1"
	for _, tc := range []struct {
		name, sql string
		physical  bool
	}{
		{"explicit", "insert into " + target + explicit, false},
		{"explicit_outer_limit", "insert into " + target + explicit + outerLimit, false},
		{"explicit_shadows_physical", "insert into " + target + explicit, true},
		{"explicit_outer_limit_shadows_physical", "insert into " + target + explicit + outerLimit, true},
		{"implicit_outer_limit", "insert into " + target + implicit + outerLimit, false},
		{"implicit_shadows_physical", "insert into " + target + implicit + outerLimit, true},
		{"replace", "replace into " + target + implicit + outerLimit, true},
		{"legacy", "insert into " + target + explicit + outerLimit + " on duplicate key update sal = 0", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(true, newPlanTestProcess(t))
			intType := planpb.Type{Id: int32(types.T_int32)}
			ddl, err := runOneStmt(optimizer, t, "create table dst_num (i int, sal decimal(7,2))")
			require.NoError(t, err)
			dst := ddl.GetDdl().GetCreateTable().GetTableDef()
			dst.Cols = append(dst.Cols, &planpb.ColDef{
				Name: catalog.Row_ID, Typ: planpb.Type{Id: int32(types.T_Rowid)}, Hidden: true,
			})
			dst.Name2ColIndex = make(map[string]int32, len(dst.Cols))
			for i, col := range dst.Cols {
				dst.Name2ColIndex[col.Name] = int32(i)
			}
			optimizer.ctxt.tables["dst_num"] = dst
			optimizer.ctxt.objects["dst_num"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "dst_num"}
			if tc.physical {
				optimizer.ctxt.tables["v"] = &planpb.TableDef{
					Name: "v",
					Cols: []*planpb.ColDef{{Name: "a", Typ: intType}, {Name: "b", Typ: intType}, {Name: "c", Typ: intType}},
				}
				optimizer.ctxt.objects["v"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "v"}
			}
			p, err := runOneStmt(optimizer, t, "prepare p from '"+tc.sql+"'")
			require.NoError(t, err)
			prepared := p.GetDcl().GetPrepare()
			require.NotNil(t, prepared)
			require.Len(t, prepared.GetParamTypes(), 2)
			got := collectUniquePlanParamTypes(t, prepared.GetPlan())
			require.Len(t, got, 2)
			for _, pos := range []int32{0, 1} {
				require.Contains(t, got, pos)
				require.Equal(t, int32(types.T_decimal64), got[pos].Id)
			}
		})
	}
}

func TestPreparedNumericContextUsesPaginatedTableFunctionProjection(t *testing.T) {
	const target = "dst_num (i, j, sal) "
	const source = "(with v(i) as (values row(1)) select "
	const function = "generate_series(1, 1) as g"
	const joined = " from v cross join " + function
	const projection = source + "v.*, g.*, ? + ? as sal" + joined + " limit 2)"
	const outerLimit = " limit 1"
	for _, tc := range []struct{ name, sql string }{
		{"no_outer_limit", "insert into " + target + projection},
		{"outer_limit", "insert into " + target + projection + outerLimit},
		{"explicit_columns", "insert into " + target + source + "v.i, g.result, ? + ? as sal" + joined + " limit 2)" + outerLimit},
		{"unqualified_star", "insert into " + target + source + "*, ? + ? as sal" + joined + " limit 2)" + outerLimit},
		{"column_alias", "insert into " + target + projection + outerLimit},
		{"comma_join", "insert into " + target + source + "*, ? + ? as sal from v, " + function + " limit 2)" + outerLimit},
		{"replace", "replace into " + target + projection + outerLimit},
		{"keyless_odku", "insert into " + target + projection + outerLimit + " on duplicate key update sal = 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(true, newPlanTestProcess(t))
			ddl, err := runOneStmt(optimizer, t, "create table dst_num (i int, j int, sal decimal(7,2))")
			require.NoError(t, err)
			dst := ddl.GetDdl().GetCreateTable().GetTableDef()
			dst.Cols = append(dst.Cols, &planpb.ColDef{
				Name: catalog.Row_ID, Typ: planpb.Type{Id: int32(types.T_Rowid)}, Hidden: true,
			})
			dst.Name2ColIndex = make(map[string]int32, len(dst.Cols))
			for i, col := range dst.Cols {
				dst.Name2ColIndex[col.Name] = int32(i)
			}
			optimizer.ctxt.tables["dst_num"] = dst
			optimizer.ctxt.objects["dst_num"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "dst_num"}

			var p *Plan
			if tc.name == "column_alias" {
				// The TVF grammar accepts a relation alias. Exercise the
				// binder's column-alias list through the AST it consumes.
				stmt, parseErr := mysql.ParseOne(t.Context(), tc.sql, 1)
				require.NoError(t, parseErr)
				t.Cleanup(stmt.Free)
				inner := getSelectTree(stmt.(*tree.Insert).Rows)
				join := inner.Select.(*tree.SelectClause).From.Tables[0].(*tree.JoinTableExpr)
				join.Right.(*tree.AliasedTableExpr).As.Cols = tree.IdentifierList{"x"}
				sources := collectNumericProjectionSources(join.Right, "", nil)
				require.Len(t, sources, 1)
				builder := NewQueryBuilder(planpb.Query_SELECT, optimizer.CurrentContext(), false, false)
				resolveNumericProjectionSourceOutputs(builder, inner, nil, sources, make(map[*tree.Select]bool))
				require.Equal(t, []string{"x"}, sources[0].outputNames)
				p, err = BuildPlan(optimizer.CurrentContext(), &tree.PrepareStmt{Name: "p", Stmt: stmt}, false, nil)
			} else {
				p, err = runOneStmt(optimizer, t, "prepare p from '"+tc.sql+"'")
			}
			require.NoError(t, err)
			prepared := p.GetDcl().GetPrepare()
			require.NotNil(t, prepared)
			require.Len(t, prepared.GetParamTypes(), 2)
			got := collectUniquePlanParamTypes(t, prepared.GetPlan())
			require.Len(t, got, 2)
			require.Equal(t, []int32{32, 32}, []int32{got[0].Id, got[1].Id})
		})
	}
}

func TestPreparedNumericContextUsesStarVisibleColumns(t *testing.T) {
	const jsonTable = "json_table('[1]', '$[*]' columns (__mo_filepath int path '$', i int path '$')) as j"
	const joined = " from " + jsonTable + " cross join (select ? + ? as sal) as d"
	for _, tc := range []struct{ name, source string }{
		{"json_qualified", "(select j.*, d.sal, 0" + joined + ")"},
		{"json_bare", "(select *, 0" + joined + ")"},
		{"json_explicit", "(select j.i, d.sal, 0" + joined + ")"},
		{"json_outer_limit", "(select j.*, d.sal, 0" + joined + ") limit 1"},
		{"json_bare_outer_limit", "(select *, 0" + joined + ") limit 1"},
		{"json_qualified_page", "(with v as (select 1) select j.*, d.sal, 0" + joined + " limit 2) limit 1"},
		{"json_bare_page", "(with v as (select 1) select *, 0" + joined + " limit 2) limit 1"},
		{"derived_alias", "(select j.*, d.sal, 0 from (select 0, 1) as j(__mo_filepath, i) cross join (select ? + ? as sal) as d)"},
		{"derived_position", "(select j.*, 0 from (select 0, 1, ? + ?) as j(__mo_filepath, i, sal))"},
		{"derived_position_bare", "(select *, 0 from (select 0 as __mo_filepath, 1 as i, ? + ? as sal) as j)"},
		{"explicit_hidden", "(select j.__mo_filepath, d.sal, 0" + joined + ")"},
		{"derived_renamed_visible", "(select j.*, 0 from (select 1 as __mo_filepath, ? + ? as sal) as j(i, sal))"},
		{"derived_nested_star", "(select q.*, 0 from (select j.*, d.sal" + joined + ") as q(i, sal))"},
		{"natural_hidden", "(select *, 0 from (select 1 as __mo_filepath, 1 as i) j natural join (select 1 as __mo_filepath, ? + ? as sal) d)"},
		{"using_hidden", "(select *, 0 from (select 1 as __mo_filepath, 1 as i) j join (select 1 as __mo_filepath, ? + ? as sal) d using (__mo_filepath))"},
		{"right_using_hidden", "(select *, 0 from (select 1 as __mo_filepath, ? + ? as sal) d right join (select 1 as __mo_filepath, 1 as i) j using (__mo_filepath))"},
		{"natural_right_hidden", "(select *, 0 from (select 1 as __mo_filepath, ? + ? as sal) d natural right join (select 1 as __mo_filepath, 1 as i) j)"},
		{"natural_multiple", "(select * from (select 0 as __mo_filepath, 1 as i, ? + ? as sal) j natural join (select 0 as __mo_filepath, 1 as sal, 1 as i, 0 as n) d)"},
		{"cte_position", "(with c(__mo_filepath, i, sal) as (select 0, 1, ? + ?) select c.*, 0 from c)"},
		{"values_cte", "(with c(__mo_filepath, i) as (values row(0, 1)) select c.*, d.sal, 0 from c cross join (select ? + ? as sal) as d)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(true, newPlanTestProcess(t))
			ddl, err := runOneStmt(optimizer, t, "create table dst_num (i int, wide_value decimal(20,4), narrow_value decimal(7,2))")
			require.NoError(t, err)
			optimizer.ctxt.tables["dst_num"] = ddl.GetDdl().GetCreateTable().GetTableDef()
			optimizer.ctxt.objects["dst_num"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "dst_num"}

			sql := "insert into dst_num (i, wide_value, narrow_value) " + tc.source
			p, err := runOneStmt(optimizer, t, "prepare p from '"+strings.ReplaceAll(sql, "'", "''")+"'")
			require.NoError(t, err)
			prepared := p.GetDcl().GetPrepare()
			require.Len(t, prepared.GetParamTypes(), 2)
			got := collectUniquePlanParamTypes(t, prepared.GetPlan())
			require.Len(t, got, 2)
			require.Equal(t, []int32{33, 33}, []int32{got[0].Id, got[1].Id})
		})
	}
}

func TestPreparedNumericContextUsesPaginationWithDeferredHeadings(t *testing.T) {
	const inner = `(select h.*, ? + ? as sal from historical {snapshot="daily"} as h limit 2)`
	const generated = `(with v(i) as (values row(1)) select h.*, ? + ? as sal from historical {snapshot="daily"} as h limit 2) limit 1`
	const page = "with v as (select 1) (select 0 as __mo_filepath, ? + ? as sal, 1 as n limit 2) limit 1"
	const aliased = ` from (select h.*, ? + ? as sal, 0 as pad from historical {snapshot="daily"} as h limit 2) as d(__mo_filepath, i, sal, pad) limit 1`
	const narrow = "(i, wide_value, narrow_value) "
	const wide = "(narrow_value, wide_value, i) "
	for _, tc := range []struct {
		name, sql string
		oid       int32
	}{
		{"generated_page", narrow + generated, 32},
		{"generated_filepath", wide + page, 33},
		{"nested_generated_filepath", wide + "(" + page + ") limit 1", 33},
		{"aliased_qualified_star", narrow + "select d.*" + aliased, 33},
		{"aliased_bare_star", narrow + "select *" + aliased, 33},
		{"qualified_star", narrow + "select d.* from " + inner + " as d limit 1", 31},
		{"unknown_star", narrow + `select d.* from (select h.*, ? + ? as sal from historical {snapshot="daily"} as h) as d`, 31},
		{"join_with_deferred_leaf", narrow + "select d.* from " + inner + ` as d cross join historical {snapshot="daily"} as other limit 1`, 31},
		{"join_with_placeholder", narrow + "select d.* from " + inner + " as d cross join dual limit 1", 31},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(true, newPlanTestProcess(t))
			intType := planpb.Type{Id: int32(types.T_int32)}
			optimizer.ctxt.tables["historical"] = &planpb.TableDef{
				Name: "historical",
				Cols: []*planpb.ColDef{{Name: "i", Typ: intType}, {Name: "j", Typ: intType}},
			}
			optimizer.ctxt.objects["historical"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "historical"}

			ddl, err := runOneStmt(optimizer, t, "create table dst_num (i int, wide_value decimal(20,4), narrow_value decimal(7,2))")
			require.NoError(t, err)
			optimizer.ctxt.tables["dst_num"] = ddl.GetDdl().GetCreateTable().GetTableDef()
			optimizer.ctxt.objects["dst_num"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "dst_num"}

			p, err := runOneStmt(optimizer, t, "prepare p from 'insert into dst_num "+tc.sql+"'")
			require.NoError(t, err)
			prepared := p.GetDcl().GetPrepare()
			require.NotNil(t, prepared)
			require.Len(t, prepared.GetParamTypes(), 2)
			got := collectUniquePlanParamTypes(t, prepared.GetPlan())
			require.Len(t, got, 2)
			require.Equal(t, []int32{tc.oid, tc.oid}, []int32{got[0].Id, got[1].Id})
		})
	}
}

func TestNumericProjectionPageStarHeadings(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), true, false)
	stmt, err := mysql.ParseOne(t.Context(), "with v as (select 1) (select 0 as __mo_filepath, 1 as i limit 2) limit 1", 1)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)
	sel := stmt.(*tree.Select)
	page, pages, _, ok := ordinaryPaginationWrap(builder, sel, false, nil, sel, nil)
	require.True(t, ok)
	names := func() []string {
		return numericProjectionOutputNames(builder, page, NewBindContext(builder, nil), make(map[*tree.Select]bool))
	}
	require.Equal(t, []string{"i"}, names())
	defer builder.registerSyntheticPages(pages)()
	require.Equal(t, []string{"__mo_filepath", "i"}, names())
}

func TestNumericProjectionUsesResolvedCTEOutputNames(t *testing.T) {
	for _, tc := range []struct {
		name, definition, from string
		want                   []string
	}{
		{"bare_values", "v as (values row(1, 2), row(3, 4))", "v", []string{"column_0", "column_1"}},
		{"cte_alias", "v(x, y) as (values row(1, 2))", "v", []string{"x", "y"}},
		{"table_alias", "v(x, y) as (values row(1, 2))", "(select * from v) as z(p, q)", []string{"p", "q"}},
		{"values_clause", "v as ((values row(1, 2)))", "v", []string{"column_0", "column_1"}},
		{"unequal_rows", "v as (values row(1), row(2, 3))", "v", nil},
		{"cte_alias_arity", "v(x, y) as (values row(1))", "v", nil},
		{"derived_short_alias", "v as (values row(1, 2))", "(select * from v) as z(p)", []string{"p", "column_1"}},
		{"cte_hidden_bare", "v as (select * from (select 0, 1) as j(__mo_filepath, i))", "v", []string{"i"}},
		{"cte_hidden_qualified", "v as (select j.* from (select 0, 1) as j(__MO_FILEPATH, i))", "v", []string{"i"}},
		{"empty_bare_sibling", "v as (select *, 0 as __mo_filepath from (select 0 as __mo_filepath) as h)", "v", []string{"__mo_filepath"}},
		{"empty_qualified_sibling", "v as (select h.*, 0 as __mo_filepath from (select 0 as __mo_filepath) as h)", "v", []string{"__mo_filepath"}},
		{"empty_bare_between", "v as (select 1 as a, *, 2 as b from (select 0 as __mo_filepath) as h)", "v", []string{"a", "b"}},
		{"unknown_bare_sibling", "v as (select *, 0 as i from nonexistent_table)", "v", nil},
		{"cte_named_hidden", "v as (select j.__mo_filepath, j.i from (select 0, 1) as j(__mo_filepath, i))", "v", []string{"__mo_filepath", "i"}},
		{"cte_star_over_partial_alias", "v as (select * from (select 10 as old_key, 1 as i) as d(k))", "v", []string{"k", "i"}},
		{"cte_star_over_overlong_alias", "v as (select * from (select 1 as i) as d(k, extra))", "v", nil},
		{"derived_overlong_alias", "v as (values row(1, 2))", "(select * from v) as z(p, q, r)", nil},
		{"cte_then_short_alias", "v(x, y) as (values row(1, 2))", "(select * from v) as z(p)", []string{"p", "y"}},
		{"cte_short_list_cannot_be_repaired", "v(x) as (values row(1, 2))", "(select * from v) as z(p, q)", nil},
		{"unproved_select_cte", "v as (select * from nonexistent_table)", "v", nil},
		{"qualified_physical", "v as (values row(1))", "tpch.v", []string{"physical"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.tables["v"] = &planpb.TableDef{
				Name: "v",
				Cols: []*planpb.ColDef{{Name: "physical", Typ: planpb.Type{Id: int32(types.T_int32)}}},
			}
			mock.ctxt.objects["v"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "v"}
			stmt, err := mysql.ParseOne(t.Context(), "with "+tc.definition+" select * from "+tc.from, 1)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)
			builder := NewQueryBuilder(planpb.Query_SELECT, mock.CurrentContext(), false, false)
			scope := NewBindContext(builder, nil)
			sel := stmt.(*tree.Select)
			require.NoError(t, builder.preprocessCte(sel, scope))
			clause := sel.Select.(*tree.SelectClause)
			sources := collectNumericProjectionSources(clause.From.Tables[0], "", nil)
			require.Len(t, sources, 1)

			resolveNumericProjectionSourceOutputs(builder, sel, scope, sources, make(map[*tree.Select]bool))
			wantNames := tc.want
			if tc.name == "cte_short_list_cannot_be_repaired" {
				// The outer aliases specify headings only. The scalar types
				// remain unknown and the binder must reject the inner CTE.
				wantNames = []string{"p", "q"}
				_, err := runOneStmt(mock, t, "with "+tc.definition+" select * from "+tc.from)
				require.ErrorContains(t, err, "2 columns available but 1 columns specified")
			}
			require.Equal(t, wantNames, sources[0].outputNames)
			require.Equal(t, wantNames != nil, sources[0].outputKnown)
			if tc.from == "v" {
				require.Equal(t, tc.want, builder.cteDeclarationOutputNames(scope.findCTE("v"), scope))
			}
			binder := NewProjectionBinder(builder, scope, nil)
			scalar, ok := binder.numericScalarSources(sel, clause, 0, make(map[*tree.Select]bool), nil)
			require.True(t, ok)
			require.Len(t, scalar, 1)
			require.Equal(t, tc.want != nil, scalar[0].known)
			if scalar[0].known {
				require.Equal(t, tc.want, scalar[0].cols)
			}
			if tc.from != "tpch.v" {
				binder.ctx = nil
				scalar, ok = binder.numericScalarSources(sel, clause, 0, make(map[*tree.Select]bool), nil)
				require.True(t, ok)
				require.Equal(t, tc.want != nil, scalar[0].known)
				if scalar[0].known {
					require.Equal(t, tc.want, scalar[0].cols)
				}
			}
		})
	}
}

func TestPreparedNumericContextUsesClusterTableStarVisibility(t *testing.T) {
	tests := []struct {
		name      string
		accountID uint32
		sql       string
	}{
		{
			name:      "tenant unqualified star hides account id",
			accountID: 1,
			sql: "insert into constraint_test.emp (empno, sal) " +
				"select * from cluster_numeric_src cross join (select ? + ? as x) d",
		},
		{
			name:      "tenant qualified star hides account id",
			accountID: 1,
			sql: "insert into constraint_test.emp (empno, sal) " +
				"select s.*, d.* from cluster_numeric_src s cross join (select ? + ? as x) d",
		},
		{
			name:      "system star keeps account id",
			accountID: catalog.System_Account,
			sql: "insert into constraint_test.emp (empno, mgr, sal) " +
				"select * from cluster_numeric_src cross join (select ? + ? as x) d",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			optimizer.ctxt.GetAccountIdFunc = func() (uint32, error) {
				return test.accountID, nil
			}
			optimizer.ctxt.tables["cluster_numeric_src"] = &planpb.TableDef{
				Name:      "cluster_numeric_src",
				TableType: catalog.SystemClusterRel,
				Cols: []*planpb.ColDef{
					{Name: "visible_col", Typ: planpb.Type{Id: int32(types.T_uint32)}},
					{Name: catalog.ExternalFilePath, Typ: planpb.Type{Id: int32(types.T_varchar)}},
					{Name: util.GetClusterTableAttributeName(), Typ: planpb.Type{Id: int32(types.T_uint32)}},
				},
			}
			optimizer.ctxt.objects["cluster_numeric_src"] = &planpb.ObjectRef{ObjName: "cluster_numeric_src"}

			stmt, err := mysql.ParseOne(optimizer.CurrentContext().GetContext(), test.sql, 1)
			require.NoError(t, err)
			queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmt, true, nil)
			require.NoError(t, err)

			paramTypes := collectUniquePlanParamTypes(t, queryPlan)
			require.Len(t, paramTypes, 2)
			for _, typ := range paramTypes {
				require.Equal(t, int32(types.T_decimal64), typ.Id)
				require.Equal(t, int32(7), typ.Width)
				require.Equal(t, int32(2), typ.Scale)
			}
		})
	}
}

func TestPreparedNumericContextUsesClusterTableStarVisibilityInScalarLineage(t *testing.T) {
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	optimizer.ctxt.GetAccountIdFunc = func() (uint32, error) {
		return 1, nil
	}
	optimizer.ctxt.tables["cluster_numeric_src"] = &planpb.TableDef{
		Name:      "cluster_numeric_src",
		TableType: catalog.SystemClusterRel,
		Cols: []*planpb.ColDef{
			{Name: "visible_col", Typ: planpb.Type{Id: int32(types.T_uint32)}},
			{Name: catalog.ExternalFilePath, Typ: planpb.Type{Id: int32(types.T_varchar)}},
			{Name: util.GetClusterTableAttributeName(), Typ: planpb.Type{Id: int32(types.T_uint32)}},
		},
	}
	optimizer.ctxt.objects["cluster_numeric_src"] = &planpb.ObjectRef{ObjName: "cluster_numeric_src"}

	stmt, err := mysql.ParseOne(
		optimizer.CurrentContext().GetContext(),
		"insert into constraint_test.emp (sal) select "+
			"(select x from (select * from cluster_numeric_src cross join "+
			"(select cast(1 as double) as x) d) q(a, x)) + ?",
		1,
	)
	require.NoError(t, err)
	queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmt, true, nil)
	require.NoError(t, err)

	paramTypes := collectUniquePlanParamTypes(t, queryPlan)
	require.Len(t, paramTypes, 1)
	for _, typ := range paramTypes {
		require.Equal(t, int32(types.T_float64), typ.Id)
	}
}

func TestPreparedNumericContextDoesNotPropagateThroughExistsSubquery(t *testing.T) {
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	stmt, err := mysql.ParseOne(
		optimizer.CurrentContext().GetContext(),
		"insert into constraint_test.emp (sal) select (select ? + ? where exists(select ? + ?))",
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmt, true, nil)
	require.NoError(t, err)

	paramTypes := collectUniquePlanParamTypes(t, queryPlan)
	require.Len(t, paramTypes, 4)
	for _, pos := range []int32{1, 2} {
		require.Equal(t, planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2}, paramTypes[pos])
	}
	for _, pos := range []int32{3, 4} {
		require.Equal(t, int32(types.T_float64), paramTypes[pos].Id)
	}
}

func TestPreparedNumericContextKeepsIndependentGroupByParameters(t *testing.T) {
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	stmt, err := mysql.ParseOne(
		optimizer.CurrentContext().GetContext(),
		"insert into constraint_test.emp (sal) select ? + ? from nation group by ? + ?",
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmt, true, nil)
	require.NoError(t, err)

	paramTypes := collectUniquePlanParamTypes(t, queryPlan)
	require.Len(t, paramTypes, 4)
	for _, pos := range []int32{1, 2} {
		require.Equal(t, planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2}, paramTypes[pos])
	}
	for _, pos := range []int32{3, 4} {
		require.Equal(t, int32(types.T_float64), paramTypes[pos].Id)
	}
}

func TestPreparedNumericContextReusesGroupByAliasParameters(t *testing.T) {
	for _, grouping := range []string{"group by x", "group by x with rollup", "group by rollup(x)", "group by 1 with rollup"} {
		t.Run(grouping, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			stmt, err := mysql.ParseOne(
				optimizer.CurrentContext().GetContext(),
				"insert into constraint_test.emp (sal) select ? + ? as x from nation "+grouping,
				1,
			)
			require.NoError(t, err)

			queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmt, true, nil)
			require.NoError(t, err)

			paramTypes := collectUniquePlanParamTypes(t, queryPlan)
			require.Len(t, paramTypes, 2)
			for _, typ := range paramTypes {
				require.Equal(t, int32(types.T_decimal64), typ.Id)
				require.Equal(t, int32(7), typ.Width)
				require.Equal(t, int32(2), typ.Scale)
			}
		})
	}
}

func TestResolveNumericScalarColumnIsScopeSafe(t *testing.T) {
	doubleScan := numericAstTypedOperand(planpb.Type{Id: int32(types.T_float64)})
	sources := []numericScalarSource{
		{alias: "a", cols: []string{"x"}, types: []numericAstTypeScan{doubleScan}, known: true},
		{alias: "b", cols: []string{"x"}, types: []numericAstTypeScan{doubleScan}, known: true},
	}

	_, ok := resolveNumericScalarColumn(sources, tree.NewUnresolvedName(tree.NewCStr("x", 0)))
	require.False(t, ok)

	scan, ok := resolveNumericScalarColumn(
		sources,
		tree.NewUnresolvedName(tree.NewCStr("a", 0), tree.NewCStr("x", 0)),
	)
	require.True(t, ok)
	require.Len(t, scan.strong, 1)
	require.Equal(t, int32(types.T_float64), scan.strong[0].Id)

	sources[1] = numericScalarSource{alias: "b"}
	_, ok = resolveNumericScalarColumn(sources, tree.NewUnresolvedName(tree.NewCStr("x", 0)))
	require.False(t, ok)
}

func TestPreparedNumericContextHandlesMergedJoinStarColumns(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		want       types.T
		paramCount int
	}{
		{
			name: "using join unqualified star",
			sql: "insert into constraint_test.emp (empno, sal) select * " +
				"from (select 1 as a) x join (select 1 as a, ? + ? as v) y using (a)",
			want: types.T_decimal64,
		},
		{
			name: "natural join unqualified star",
			sql: "insert into constraint_test.emp (empno, sal) select * " +
				"from (select 1 as a) x natural join (select 1 as a, ? + ? as v) y",
			want: types.T_decimal64,
		},
		{
			name: "using join qualified star",
			sql: "insert into constraint_test.emp (empno, sal) select y.* " +
				"from (select 1 as a) x join (select 1 as a, ? + ? as v) y using (a)",
			want: types.T_decimal64,
		},
		{
			name: "on join unqualified star",
			sql: "insert into constraint_test.emp (empno, mgr, sal) select * " +
				"from (select 1 as a) x join (select 1 as b, ? + ? as v) y on x.a = y.b",
			want: types.T_decimal64,
		},
		{
			name: "right using join chooses right merged column",
			sql: "insert into constraint_test.emp (sal, empno) select * " +
				"from (select 1 as a) x right join (select ? + ? as a, 1 as v) y using (a)",
			want: types.T_decimal64,
		},
		{
			name: "full using join propagates both merged arms",
			sql: "insert into constraint_test.emp (sal, empno) select * " +
				"from (select ? + ? as a) x full join (select ? + ? as a, 1 as v) y using (a)",
			want:       types.T_decimal64,
			paramCount: 4,
		},
		{
			name: "nested using joins preserve star order",
			sql: "insert into constraint_test.emp (empno, mgr, sal) select * from " +
				"((select 1 as a) x join (select 1 as a, 1 as b) y using (a)) " +
				"join (select 1 as b, ? + ? as v) z using (b)",
			want: types.T_decimal64,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			stmt, err := mysql.ParseOne(optimizer.CurrentContext().GetContext(), test.sql, 1)
			require.NoError(t, err)

			queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmt, true, nil)
			require.NoError(t, err)

			paramTypes := collectUniquePlanParamTypes(t, queryPlan)
			paramCount := test.paramCount
			if paramCount == 0 {
				paramCount = 2
			}
			require.Len(t, paramTypes, paramCount)
			for _, typ := range paramTypes {
				require.Equal(t, int32(test.want), typ.Id)
				if test.want == types.T_decimal64 {
					require.Equal(t, int32(7), typ.Width)
					require.Equal(t, int32(2), typ.Scale)
				}
			}
		})
	}
}

func TestPreparedNumericContextUsesSampleSuffixTarget(t *testing.T) {
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	stmt, err := mysql.ParseOne(
		optimizer.CurrentContext().GetContext(),
		"insert into constraint_test.emp (sal, deptno, comm) "+
			"select ? + ?, sample(n_nationkey, 1 rows), ? + ? from nation",
		1,
	)
	require.NoError(t, err)

	queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmt, true, nil)
	require.NoError(t, err)

	paramTypes := collectUniquePlanParamTypes(t, queryPlan)
	require.Len(t, paramTypes, 4)
	for pos, typ := range paramTypes {
		require.Equal(t, int32(types.T_decimal64), typ.Id)
		require.Equal(t, int32(7), typ.Width, "parameter %d has the wrong width", pos)
		require.Equal(t, int32(2), typ.Scale, "parameter %d has the wrong scale", pos)
	}
}

func TestPreparedNumericContextUsesLegacyInsertSelectTarget(t *testing.T) {
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	stmt, err := mysql.ParseOne(
		optimizer.CurrentContext().GetContext(),
		"insert into ext(v) select ? + ? from nation",
		1,
	)
	require.NoError(t, err)

	insertStmt := stmt.(*tree.Insert)
	tableDef := &planpb.TableDef{
		Name:      "ext",
		TableType: catalog.SystemExternalRel,
		Cols: []*planpb.ColDef{{
			Name: "v",
			Typ:  planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
		}},
	}
	builder := NewQueryBuilder(planpb.Query_SELECT, optimizer.CurrentContext(), true, false)
	bindCtx := NewBindContext(builder, nil)
	info := &dmlSelectInfo{tblInfo: &dmlTableInfo{
		tableDefs: []*planpb.TableDef{tableDef},
		objRef:    []*planpb.ObjectRef{{ObjName: "ext"}},
	}}

	_, _, _, err = initInsertStmt(builder, bindCtx, insertStmt, info)
	require.NoError(t, err)

	paramTypes := collectUniquePlanParamTypes(t, &Plan{Plan: &planpb.Plan_Query{Query: builder.qry}})
	require.Len(t, paramTypes, 2)
	for _, typ := range paramTypes {
		require.Equal(t, int32(types.T_decimal64), typ.Id)
		require.Equal(t, int32(7), typ.Width)
		require.Equal(t, int32(2), typ.Scale)
	}
}

func collectUniquePlanParamTypes(t *testing.T, queryPlan *Plan) map[int32]planpb.Type {
	t.Helper()
	result := make(map[int32]planpb.Type)
	query := queryPlan.GetQuery()
	if query == nil {
		return result
	}
	for _, node := range query.Nodes {
		for _, expr := range node.ProjectList {
			collectExprParamTypesByPos(t, expr, result)
		}
		for _, expr := range node.FilterList {
			collectExprParamTypesByPos(t, expr, result)
		}
		for _, expr := range node.GroupBy {
			collectExprParamTypesByPos(t, expr, result)
		}
		for _, expr := range node.AggList {
			collectExprParamTypesByPos(t, expr, result)
		}
		for _, expr := range node.OnUpdateExprs {
			collectExprParamTypesByPos(t, expr, result)
		}
		if dedup := node.DedupJoinCtx; dedup != nil {
			for _, expr := range dedup.UpdateColExprList {
				collectExprParamTypesByPos(t, expr, result)
			}
		}
		if rowset := node.RowsetData; rowset != nil {
			for _, col := range rowset.Cols {
				for _, data := range col.Data {
					collectExprParamTypesByPos(t, data.Expr, result)
				}
			}
		}
	}
	return result
}

func collectExprParamTypesByPos(t *testing.T, expr *planpb.Expr, result map[int32]planpb.Type) {
	t.Helper()
	collectExprEffectiveParamPlanTypesByPos(expr, planpb.Type{}, func(pos int32, typ planpb.Type) {
		if previous, ok := result[pos]; ok {
			require.Equal(t, previous.Id, typ.Id, "parameter %d has inconsistent type id", pos)
			require.Equal(t, previous.Width, typ.Width, "parameter %d has inconsistent width", pos)
			require.Equal(t, previous.Scale, typ.Scale, "parameter %d has inconsistent scale", pos)
			return
		}
		result[pos] = typ
	})
}

func collectExprEffectiveParamPlanTypesByPos(
	expr *planpb.Expr,
	inherited planpb.Type,
	collect func(int32, planpb.Type),
) {
	if expr == nil {
		return
	}
	if param := expr.GetP(); param != nil {
		typ := inherited
		if typ.Id == 0 {
			typ = expr.Typ
		}
		collect(param.Pos, typ)
		return
	}
	if fn := expr.GetF(); fn != nil {
		childType := inherited
		if fn.Func != nil && (fn.Func.ObjName == "cast" ||
			((fn.Func.ObjName == "cast_strict" || fn.Func.ObjName == "cast_assign") &&
				types.T(expr.Typ.Id).IsDateRelate())) {
			childType = expr.Typ
		} else if childType.Id == 0 && types.T(expr.Typ.Id).ToType().IsNumeric() {
			// Numeric operators carry the resolved width and scale on their result;
			// prepared children inherit that effective operation type.
			childType = expr.Typ
		}
		for _, arg := range fn.Args {
			collectExprEffectiveParamPlanTypesByPos(arg, childType, collect)
		}
	}
}

func TestPreparedNonNumericAssignmentKeepsTargetType(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want types.T
	}{
		{
			name: "update varchar assignment",
			sql:  "update constraint_test.emp set ename = ? where empno = 1",
			want: types.T_text,
		},
		{
			name: "insert values varchar assignment",
			sql:  "insert into constraint_test.emp (empno, ename) values (1, ?)",
			want: types.T_text,
		},
		{
			name: "insert select varchar assignment",
			sql:  "insert into constraint_test.emp (empno, ename) select 1, ?",
			want: types.T_text,
		},
		{
			name: "on duplicate key update date assignment",
			sql: "insert into constraint_test.emp (empno, hiredate) values (1, '2024-01-01') " +
				"on duplicate key update hiredate = ?",
			want: types.T_date,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			stmts, err := mysql.Parse(optimizer.CurrentContext().GetContext(), test.sql, 1)
			require.NoError(t, err)

			queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
			require.NoError(t, err)

			paramTypes := collectUniquePlanParamTypes(t, queryPlan)
			require.Len(t, paramTypes, 1)
			for _, typ := range paramTypes {
				require.Equal(t, int32(test.want), typ.Id)
			}
		})
	}
}

func TestNumericAssignmentTargetKeepsGroupedProjection(t *testing.T) {
	// a numeric assignment target must not re-bind a projection that is itself a
	// GROUP BY key against the raw scan columns; it should resolve to the grouped
	// column and plan without a "must appear in the GROUP BY clause" error.
	tests := []string{
		"insert into constraint_test.emp (sal) select empno + deptno from constraint_test.emp group by empno + deptno",
		"insert into constraint_test.emp (sal) select empno + deptno as s from constraint_test.emp group by empno + deptno",
	}
	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			stmts, err := mysql.Parse(optimizer.CurrentContext().GetContext(), sql, 1)
			require.NoError(t, err)

			_, err = BuildPlan(optimizer.CurrentContext(), stmts[0], false, nil)
			require.NoError(t, err)
		})
	}
}

func TestParameterizedGroupingSetsKeepDistinctPositions(t *testing.T) {
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	stmts, err := mysql.Parse(
		optimizer.CurrentContext().GetContext(),
		"select count(*) from nation group by grouping sets "+
			"((n_regionkey + ?), (n_nationkey + ?))",
		1,
	)
	require.NoError(t, err)
	queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
	require.NoError(t, err)
	require.Len(t, collectUniquePlanParamTypes(t, queryPlan), 2)

	seen := make(map[int]bool)
	for _, node := range queryPlan.GetQuery().Nodes {
		if node.NodeType != planpb.Node_AGG || len(node.GroupingFlag) != 2 {
			continue
		}
		active := -1
		for pos, grouped := range node.GroupingFlag {
			if !grouped {
				continue
			}
			require.Equal(t, -1, active)
			active = pos
		}
		if active >= 0 {
			seen[active] = true
		}
	}
	require.Equal(t, map[int]bool{0: true, 1: true}, seen)
}

func TestNumericConditionalContextSkipsPredicateParams(t *testing.T) {
	tests := []string{
		"insert into constraint_test.emp (sal) select ? + " +
			"if(? = 1, cast(-100000 as double), 0)",
		"insert into constraint_test.emp (sal) select ? + " +
			"case when ? = 1 then cast(-100000 as double) else 0 end",
	}
	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			stmts, err := mysql.Parse(optimizer.CurrentContext().GetContext(), sql, 1)
			require.NoError(t, err)

			queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
			require.NoError(t, err)
			paramTypes := collectUniquePlanParamTypes(t, queryPlan)
			require.Equal(t, int32(types.T_float64), paramTypes[1].Id)
			require.Equal(t, int32(types.T_int64), paramTypes[2].Id)
		})
	}
}

func TestValuesExprIsFuncCall(t *testing.T) {
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	sql := "insert into constraint_test.emp (sal) values " +
		"(1), (-1), (mod(1, 2)), ((mod(1, 2))), (abs(1)), ((abs(1))), (cast(abs(1) as double))"
	stmts, err := mysql.Parse(optimizer.CurrentContext().GetContext(), sql, 1)
	require.NoError(t, err)

	insertStmt, ok := stmts[0].(*tree.Insert)
	require.True(t, ok)
	valuesClause, ok := insertStmt.Rows.Select.(*tree.ValuesClause)
	require.True(t, ok)

	wants := []bool{false, false, false, false, true, true, true}
	require.Len(t, valuesClause.Rows, len(wants))
	for i, want := range wants {
		require.Equal(t, want, valuesExprIsFuncCall(valuesClause.Rows[i][0]), "row %d", i)
	}
}

func TestBindProjectionListWithSampleFunc(t *testing.T) {
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	sql := "select n_name, sample(n_nationkey, 10 rows) from nation group by n_name"
	stmts, err := mysql.Parse(optimizer.CurrentContext().GetContext(), sql, 1)
	require.NoError(t, err)

	_, err = BuildPlan(optimizer.CurrentContext(), stmts[0], false, nil)
	require.NoError(t, err)
}

func TestPreparedNumericContextUsesUpdateTarget(t *testing.T) {
	tests := []struct {
		name         string
		sql          string
		want         planpb.Type
		checkFlatten bool
		paramCount   int
	}{
		{
			name: "update decimal assignment",
			sql:  "update constraint_test.emp set sal = ? + ? where empno = 1",
			want: planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
		},
		{
			name:       "update dynamic abs inherits target",
			sql:        "update constraint_test.emp set sal = abs(?) where empno = 1",
			want:       planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			paramCount: 1,
		},
		{
			name:       "sequential update dynamic abs inherits target",
			sql:        "update constraint_test.emp set sal = abs(?), comm = sal where empno = 1",
			want:       planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			paramCount: 1,
		},
		{
			name: "update double sibling overrides target",
			sql:  "update constraint_test.emp set sal = (? + ?) + cast(1 as double) where empno = 1",
			want: planpb.Type{Id: int32(types.T_float64)},
		},
		{
			name: "update case double result overrides target",
			sql: "update constraint_test.emp set sal = ? + " +
				"case when 1 = 1 then cast(1 as double) else 0 end where empno = 1",
			want:       planpb.Type{Id: int32(types.T_float64)},
			paramCount: 1,
		},
		{
			name: "update case result arithmetic keeps target",
			sql: "update constraint_test.emp set sal = " +
				"case when 1 = 1 then ? + ? else 0 end where empno = 1",
			want:       planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			paramCount: 2,
		},
		{
			name:       "update parameter follows scalar subquery double domain",
			sql:        "update constraint_test.emp set sal = (select cast(1 as double)) + ? where empno = 1",
			want:       planpb.Type{Id: int32(types.T_float64)},
			paramCount: 1,
		},
		{
			name: "update parameter follows scalar derived column double domain",
			sql: "update constraint_test.emp set sal = " +
				"(select x from (select cast(1 as double) as x) d) + ? where empno = 1",
			want:       planpb.Type{Id: int32(types.T_float64)},
			paramCount: 1,
		},
		{
			name: "update parameter follows scalar derived star double domain",
			sql: "update constraint_test.emp set sal = " +
				"(select x from (select * from (select cast(1 as double) as x) s) d) + ? " +
				"where empno = 1",
			want:       planpb.Type{Id: int32(types.T_float64)},
			paramCount: 1,
		},
		{
			name: "on duplicate key update decimal assignment",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = ? + ?",
			want: planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
		},
		{
			name: "on duplicate key update dynamic abs inherits target",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = abs(?)",
			want:       planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			paramCount: 1,
		},
		{
			name: "on duplicate key update scalar subquery",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = (select ? + ?)",
			want:         planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			checkFlatten: true,
		},
		{
			name: "on duplicate key update case double result overrides target",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = ? + " +
				"case when 1 = 1 then cast(1 as double) else 0 end",
			want:       planpb.Type{Id: int32(types.T_float64)},
			paramCount: 1,
		},
		{
			name: "on duplicate key update case result arithmetic keeps target",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = case when 1 = 1 then ? + ? else 0 end",
			want:         planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			checkFlatten: true,
			paramCount:   2,
		},
		{
			name: "on duplicate key update scalar subquery with from",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = (select ? + ? from nation limit 1)",
			want:         planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			checkFlatten: true,
		},
		{
			name: "on duplicate key update scalar subquery inside arithmetic",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = (select ? + ?) + 0",
			want:         planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			checkFlatten: true,
		},
		{
			name: "on duplicate key update scalar subquery follows double sibling domain",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = (select ? + ?) + cast(1 as double)",
			want:         planpb.Type{Id: int32(types.T_float64)},
			checkFlatten: true,
		},
		{
			name: "on duplicate key update parameter follows scalar subquery double domain",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = (select cast(1 as double)) + ?",
			want:         planpb.Type{Id: int32(types.T_float64)},
			checkFlatten: true,
			paramCount:   1,
		},
		{
			name: "on duplicate key update parameter follows scalar derived column double domain",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = " +
				"(select x from (select cast(1 as double) as x) d) + ?",
			want:         planpb.Type{Id: int32(types.T_float64)},
			checkFlatten: true,
			paramCount:   1,
		},
		{
			name: "on duplicate key update parameter follows scalar derived star double domain",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = " +
				"(select x from (select * from (select cast(1 as double) as x) s) d) + ?",
			want:         planpb.Type{Id: int32(types.T_float64)},
			checkFlatten: true,
			paramCount:   1,
		},
		{
			name: "on duplicate key update scalar subquery inside unary arithmetic",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = -(select ? + ?)",
			want:         planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			checkFlatten: true,
		},
		{
			name: "on duplicate key update scalar subquery inside mod",
			sql: "insert into constraint_test.emp (empno, sal) values (1, 1) " +
				"on duplicate key update sal = mod((select ? + ?), 1)",
			want:         planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			checkFlatten: true,
		},
		{
			name: "on duplicate key update multiple numeric assignments",
			sql: "insert into constraint_test.emp (empno, sal, comm) values (1, 1, 1) " +
				"on duplicate key update sal = (select ? + ?) + 0, comm = ? + ?",
			want:         planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
			checkFlatten: true,
			paramCount:   4,
		},
		{
			name: "update from derived source",
			sql: "update constraint_test.emp set sal = d.x " +
				"from (select ? + ? as x) d where emp.empno = 1",
			want: planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
		},
		{
			name: "update from derived conditional root",
			sql: "update constraint_test.emp set sal = if(1 = 1, d.x, 0) " +
				"from (select ? + ? as x) d where emp.empno = 1",
			want: planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
		},
		{
			name: "update from derived dynamic abs root",
			sql: "update constraint_test.emp set sal = abs(d.x) " +
				"from (select ? + ? as x) d where emp.empno = 1",
			want: planpb.Type{Id: int32(types.T_decimal64), Width: 7, Scale: 2},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			stmts, err := mysql.Parse(optimizer.CurrentContext().GetContext(), test.sql, 1)
			require.NoError(t, err)

			queryPlan, err := BuildPlan(optimizer.CurrentContext(), stmts[0], true, nil)
			require.NoError(t, err)

			paramTypes := collectUniquePlanParamTypes(t, queryPlan)
			paramCount := test.paramCount
			if paramCount == 0 {
				paramCount = 2
			}
			require.Len(t, paramTypes, paramCount)
			for _, typ := range paramTypes {
				require.Equal(t, test.want.Id, typ.Id)
				if test.want.Id == int32(types.T_decimal64) {
					require.Equal(t, test.want.Width, typ.Width)
					require.Equal(t, test.want.Scale, typ.Scale)
				}
			}
			if test.checkFlatten {
				dedupCount := 0
				updateExprCount := 0
				for _, node := range queryPlan.GetQuery().Nodes {
					if node.DedupJoinCtx == nil {
						continue
					}
					dedupCount++
					for _, expr := range node.DedupJoinCtx.UpdateColExprList {
						updateExprCount++
						require.False(t, exprContainsSubqueryRef(expr))
					}
				}
				require.Positive(t, dedupCount)
				require.Positive(t, updateExprCount)
			}
		})
	}
}

func exprContainsSubqueryRef(expr *planpb.Expr) bool {
	if expr == nil {
		return false
	}
	if expr.GetSub() != nil {
		return true
	}
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if exprContainsSubqueryRef(arg) {
				return true
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if exprContainsSubqueryRef(item) {
				return true
			}
		}
	}
	return false
}

func walkPlanExpr(expr *planpb.Expr, visit func(*planpb.Expr)) {
	if expr == nil {
		return
	}
	visit(expr)
	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			walkPlanExpr(arg, visit)
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			walkPlanExpr(item, visit)
		}
	}
}
