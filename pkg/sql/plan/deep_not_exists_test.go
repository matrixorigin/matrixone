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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

const independentDeepNotExistsBody = `select 1 from tpch.nation2 b
where b.n_nationkey = a.n_nationkey and b.r_regionkey = 1
and not exists (select 1 from tpch.nation c where c.n_name = a.n_name and c.n_regionkey = 1)`

func TestIndependentDeepNotExists(t *testing.T) {
	const exists = "exists (" + independentDeepNotExistsBody + ")"
	const branch = "a.n_regionkey = 1 or (a.n_regionkey = 0 and " + exists + ")"
	const prefix = "select count(*) from tpch.nation a where "
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"original", prefix + branch},
		{"middle_null", prefix + strings.Replace(branch, "b.r_regionkey = 1", "b.r_regionkey = null", 1)},
		{"inner_null_commuted", prefix + strings.Replace(branch, "c.n_regionkey = 1", "null = c.n_regionkey", 1)},
		{"outer_join_reordered_and_commuted", `select a.n_nationkey
			from tpch.nation a left join tpch.region r on r.r_regionkey = a.n_regionkey
			where a.n_regionkey = 1 or (a.n_regionkey = 0 and exists (
				select 1 from tpch.nation2 allocation where not exists (
					select 1 from tpch.nation account
					where account.n_regionkey = 1 and a.n_comment = account.n_comment
				) and 1 = allocation.r_regionkey and a.n_nationkey = allocation.n_nationkey
			)) order by a.n_nationkey limit 3 offset 1`},
		{"two_candidates", prefix + branch + " or " + exists},
		{"outer_full_join_without_candidate", `select a.n_nationkey from tpch.nation a
			full outer join tpch.region d on a.n_regionkey = d.r_regionkey where
			exists (select 1 from tpch.nation2 b where b.n_nationkey = a.n_nationkey)`},
		{"single_level_not_exists", prefix + "not exists (select 1 from tpch.nation2 b where b.n_nationkey = a.n_nationkey)"},
		{"only_parent_reference", prefix + strings.Replace(exists, "c.n_name = a.n_name", "c.n_name = b.n_name", 1)},
		{"ancestor_gate", prefix + strings.Replace(exists, "c.n_name = a.n_name", "a.n_regionkey = 1", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := runOneStmt(NewMockOptimizer(false), t, tc.sql)
			require.NoError(t, err)
			assertReachablePlanHasNoCorrelatedExpr(t, result.GetQuery())
		})
	}

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"outer_full_join", "select a.n_nationkey from tpch.nation a full outer join tpch.region d on a.n_regionkey = d.r_regionkey where " + exists},
		{"outer_full_join_in_derived_table", `select a.n_nationkey from (
			select n.n_nationkey, n.n_name from tpch.nation n full outer join tpch.region d on n.n_regionkey = d.r_regionkey
		) a where ` + exists},
		{"direct_intermediate_dependency", prefix + strings.Replace(exists, "c.n_name = a.n_name", "c.n_name = a.n_name and c.n_nationkey = b.n_nationkey", 1)},
		{"implicit_intermediate_dependency", prefix + strings.Replace(exists, "c.n_name = a.n_name", "c.n_name = a.n_name and c.n_regionkey = r_regionkey", 1)},
		{"positive_inner_with_intermediate_key", prefix + strings.Replace(exists, "not exists", "exists", 1)},
		{"intermediate_or", prefix + strings.Replace(exists, "and not exists", "or not exists", 1)},
		{"outer_negation", prefix + "not " + exists},
		{"outer_case", prefix + "case when " + exists + " then true else false end"},
		{"outer_comparison", prefix + exists + " = true"},
		{"intermediate_page", prefix + "exists (" + independentDeepNotExistsBody + " limit 1 offset 1)"},
		{"inner_page", prefix + strings.Replace(exists, "c.n_regionkey = 1)", "c.n_regionkey = 1 limit 1 offset 1)", 1)},
		{"intermediate_distinct", prefix + strings.Replace(exists, "select 1", "select distinct b.n_nationkey", 1)},
		{"inner_aggregate", prefix + strings.Replace(exists, "select 1 from tpch.nation c", "select count(*) from tpch.nation c", 1)},
		{"inner_having_false", prefix + strings.Replace(exists, "c.n_regionkey = 1)", "c.n_regionkey = 1 having false)", 1)},
		{"inner_order_by", prefix + strings.Replace(exists, "c.n_regionkey = 1)", "c.n_regionkey = 1 order by c.n_name)", 1)},
		{"inner_volatile_filter", prefix + strings.Replace(exists, "c.n_regionkey = 1", "c.n_regionkey = 1 and rand() > 0.1", 1)},
		{"inner_row_conversion", prefix + strings.Replace(exists, "c.n_regionkey = 1", "cast(c.n_comment as signed) = 1", 1)},
		{"no_intermediate_key", prefix + strings.Replace(exists, "b.n_nationkey = a.n_nationkey and ", "", 1)},
		{"two_inner_subqueries", prefix + "exists (" + independentDeepNotExistsBody + " and not exists (select 1 from tpch.nation d where d.n_name = a.n_name))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(false), t, tc.sql)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
		})
	}
}

func TestIndependentDeepNotExistsQuotedIntegers(t *testing.T) {
	const sql = "select a.n_nationkey from tpch.nation a where a.n_regionkey = 1 or " +
		"(a.n_regionkey = 0 and exists (" + independentDeepNotExistsBody + "))"
	for _, tc := range []struct {
		name, middle, inner string
		typ                 types.T
		reject              bool
	}{
		{"both", "b.r_regionkey = '60003'", "c.n_regionkey = '60003'", types.T_int64, false},
		{"middle_only", "'60003' = b.r_regionkey", "c.n_regionkey = 1", types.T_int64, false},
		{"inner_only", "b.r_regionkey = 1", "c.n_regionkey = '-9223372036854775808'", types.T_int64, false},
		{"unsigned_limit", "b.r_regionkey = '255'", "c.n_regionkey = '0'", types.T_uint8, false},
		{"overflow", "b.r_regionkey = '256'", "c.n_regionkey = 1", types.T_uint8, true},
		{"negative_unsigned", "b.r_regionkey = 1", "c.n_regionkey = '-1'", types.T_uint64, true},
		{"trailing_text", "b.r_regionkey = 1", "c.n_regionkey = '1x'", types.T_int64, true},
		{"explicit_cast", "b.r_regionkey = 1", "c.n_regionkey = cast('1' as signed)", types.T_int64, true},
		{"mixed_correlation", "b.r_regionkey = '1'", "c.n_regionkey = '1' and c.n_nationkey = b.n_nationkey", types.T_int64, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false)
			setDeepExistenceTestColumnType(t, ctx, "nation2", "r_regionkey", tc.typ)
			setDeepExistenceTestColumnType(t, ctx, "nation", "n_regionkey", tc.typ)
			query := strings.NewReplacer("b.r_regionkey = 1", tc.middle, "c.n_regionkey = 1", tc.inner).Replace(sql)
			result, err := buildDeepExistsSelect(t, ctx, query, false)
			if tc.reject {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
				return
			}
			require.NoError(t, err)
			assertReachablePlanHasNoCorrelatedExpr(t, result.GetQuery())
		})
	}
}

func TestIndependentDeepNotExistsLiteralProvenance(t *testing.T) {
	local := &Binding{tag: 1, cols: []string{"k"}}
	col := GetColExpr(Type{Id: int32(types.T_int64), Width: 64}, local.tag, 0)
	value := makePlan2StringConstExprWithType("60003")
	expr, err := BindFuncExprImplByPlanExpr(t.Context(), "=", []*Expr{col, value})
	require.NoError(t, err)
	require.True(t, deepExistenceBoundComparison(expr, local))

	// The same bytes are not proof of a literal if they came from a
	// different expression, or if the binder marked them as binary.
	lit := value.GetLit()
	require.NotNil(t, lit)
	lit.Src = GetColExpr(value.Typ, local.tag+1, 0)
	require.False(t, deepExistenceBoundComparison(expr, local))
	lit.Src = nil
	lit.IsBin = true
	require.False(t, deepExistenceBoundComparison(expr, local))
	lit.IsBin = false
	expr.GetF().Args[1].GetF().Args[1].Typ.Id = int32(types.T_uint64)
	require.False(t, deepExistenceBoundComparison(expr, local))
}

func TestIndependentDeepNotExistsPrepare(t *testing.T) {
	const sql = `select a.n_nationkey from tpch.nation a
		where a.n_regionkey = ? or (a.n_regionkey = ? and exists (
			select 1 from tpch.nation2 b where b.n_nationkey = a.n_nationkey and b.r_regionkey = ?
			and not exists (select 1 from tpch.nation c where c.n_name = a.n_name and c.n_regionkey = ?)
		))`
	newContext := func() *MockCompilerContext {
		ctx := NewMockCompilerContext(false)
		for table, column := range map[string]string{"nation": "n_regionkey", "nation2": "r_regionkey"} {
			setDeepExistenceTestColumnType(t, ctx, table, column, types.T_int64)
		}
		return ctx
	}
	ctx := newContext()
	for _, tc := range []struct {
		name, sql string
	}{
		{"explicit_signed_cast", strings.Replace(sql, "c.n_regionkey = ?", "c.n_regionkey = cast(? as signed)", 1)},
		{"explicit_bigint_cast", strings.Replace(sql, "c.n_regionkey = ?", "c.n_regionkey = cast(? as bigint)", 1)},
		{"intermediate_explicit_bigint_cast", strings.Replace(sql, "b.r_regionkey = ?", "b.r_regionkey = cast(? as bigint)", 1)},
		{"inner_having_parameter", strings.Replace(sql, "c.n_regionkey = ?)", "c.n_regionkey = ? having ? = 1)", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildDeepExistsSelect(t, ctx, tc.sql, true)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
		})
	}
	t.Run("explicit_date_cast", func(t *testing.T) {
		dateCtx := newContext()
		setDeepExistenceTestColumnType(t, dateCtx, "nation", "n_comment", types.T_date)
		dateSQL := strings.Replace(sql, "c.n_regionkey = ?", "c.n_comment = ?", 1)
		_, err := buildDeepExistsSelect(t, dateCtx, dateSQL, true)
		require.NoError(t, err)
		_, err = buildDeepExistsSelect(t, dateCtx,
			strings.Replace(dateSQL, "c.n_comment = ?", "c.n_comment = cast(? as date)", 1), true)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
	})

	result, err := buildDeepExistsSelect(t, ctx, sql, true)
	require.NoError(t, err)
	query := result.GetQuery()
	assertReachablePlanHasNoCorrelatedExpr(t, query)
	deps, parameterTypes, err := ResetPreparePlan(ctx, result)
	require.NoError(t, err)
	require.Len(t, parameterTypes, 4)
	tables := make([]string, 0, len(deps))
	for _, dep := range deps {
		tables = append(tables, dep.ObjName)
	}
	require.ElementsMatch(t, []string{"nation", "nation2", "nation"}, tables)

	paramsByScan := make(map[string][]int32)
	allPositions := make(map[int32]bool)
	walker := &QueryBuilder{qry: query}
	for _, root := range query.Steps {
		require.False(t, walker.deepExistenceSubtreeContains(root, func(node *plan.Node) bool {
			for _, exprs := range [][]*Expr{node.FilterList, node.BlockFilterList, node.ProjectList, node.OnList} {
				for _, expr := range exprs {
					walkPlanExpr(expr, func(expr *Expr) {
						require.Nil(t, expr.GetSub())
						if param := expr.GetP(); param != nil {
							allPositions[param.Pos] = true
							if node.NodeType == plan.Node_TABLE_SCAN {
								table := node.TableDef.Name
								paramsByScan[table] = append(paramsByScan[table], param.Pos)
							}
						}
					})
				}
			}
			return false
		}))
	}
	require.Equal(t, map[int32]bool{0: true, 1: true, 2: true, 3: true}, allPositions)
	require.Contains(t, paramsByScan["nation2"], int32(2))
	require.NotContains(t, paramsByScan["nation2"], int32(3))
	require.Contains(t, paramsByScan["nation"], int32(3))
	require.NotContains(t, paramsByScan["nation"], int32(2))
}

func buildDeepExistsSelect(t *testing.T, ctx CompilerContext, sql string, prepare bool) (*Plan, error) {
	t.Helper()
	stmts, err := mysql.Parse(t.Context(), sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	return BuildPlan(ctx, stmts[0], prepare)
}

func TestIndependentDeepNotExistsMarkScope(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(false), false, false)
	ctx := NewBindContext(builder, nil)
	ctx.allowDeepNotExists = true
	stmts, err := mysql.Parse(t.Context(),
		"select a.n_nationkey from tpch.nation a where a.n_regionkey = 1 or (a.n_regionkey = 0 and exists ("+
			independentDeepNotExistsBody+"))", 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	root, err := builder.bindSelect(stmts[0].(*tree.Select), ctx, true)
	require.NoError(t, err)
	require.Nil(t, ctx.deepNotExistsCandidates)
	require.Len(t, ctx.whereFilters, 1)
	condition := ctx.whereFilters[0].GetF()
	require.Equal(t, "or", condition.GetFunc().GetObjName())
	require.Len(t, condition.Args, 2)

	var marks []*plan.Node
	require.False(t, builder.deepExistenceSubtreeContains(root, func(node *plan.Node) bool {
		if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_MARK {
			marks = append(marks, node)
		}
		for _, exprs := range [][]*Expr{node.OnList, node.FilterList, node.ProjectList, node.BlockFilterList} {
			for _, expr := range exprs {
				require.False(t, hasSubquery(expr))
				require.False(t, paginationHasCorrCol(expr))
			}
		}
		return false
	}))
	require.Len(t, marks, 2)
	for _, mark := range marks {
		require.Len(t, mark.BindingTags, 1)
		hasMark := func(col *plan.ColRef) bool { return col.RelPos == mark.BindingTags[0] }
		require.Nil(t, findFilterColRef(condition.Args[0], hasMark))
		require.NotNil(t, findFilterColRef(condition.Args[1], hasMark))
		outerTag := ctx.bindings[0].tag
		require.Len(t, mark.OnList, 1)
		require.NotNil(t, findFilterColRef(mark.OnList[0], func(col *plan.ColRef) bool {
			return col.RelPos == outerTag
		}))
	}
}

func TestIndependentDeepNotExistsOuterJoinKeys(t *testing.T) {
	const prefix = "select a.n_nationkey from tpch.nation a "
	const filter = " where a.n_regionkey = 1 or (a.n_regionkey = 0 and exists (" + independentDeepNotExistsBody + "))"
	for _, tc := range []struct {
		name, join, middleKey, innerKey   string
		wantMiddleIsTrue, wantInnerIsTrue bool
	}{
		{"middle_and_inner_null_extension",
			"left join tpch.nation d on d.n_nationkey = a.n_nationkey and a.n_nationkey = 2",
			"b.n_nationkey = d.n_nationkey", "c.n_nationkey = d.n_nationkey", true, true},
		{"inner_commuted",
			"left join tpch.nation d on d.n_nationkey = a.n_nationkey and a.n_nationkey = 2",
			"b.n_nationkey = a.n_nationkey", "d.n_nationkey = c.n_nationkey", false, true},
		{"preserved_side",
			"left join tpch.nation d on d.n_nationkey = a.n_nationkey and a.n_nationkey = 2",
			"b.n_nationkey = a.n_nationkey", "c.n_nationkey = a.n_nationkey", false, false},
		{"inner_join",
			"join tpch.nation d on d.n_nationkey = a.n_nationkey",
			"b.n_nationkey = d.n_nationkey", "c.n_nationkey = d.n_nationkey", false, false},
		{"already_nullable",
			"left join tpch.nation d on d.n_nationkey = a.n_nationkey",
			"b.n_nationkey = a.n_nationkey", "c.n_comment = d.n_comment", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := prefix + tc.join + strings.NewReplacer(
				"b.n_nationkey = a.n_nationkey", tc.middleKey,
				"c.n_name = a.n_name", tc.innerKey,
			).Replace(filter)
			assertDeepExistenceMarkPredicates(t, NewMockCompilerContext(false), sql,
				[]bool{tc.wantInnerIsTrue}, []bool{tc.wantMiddleIsTrue})
		})
	}
}

func TestIndependentDeepNotExistsHashEquality(t *testing.T) {
	const prefix = "select a.n_nationkey from tpch.nation a where a.n_regionkey = 1 or exists ("
	for _, tc := range []struct {
		name string
		typ  types.T
	}{
		{"json", types.T_json},
		{"double", types.T_float64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false)
			for _, table := range []string{"nation", "nation2"} {
				col := setDeepExistenceTestColumnType(t, ctx, table, "n_comment", tc.typ)
				col.Typ.NotNullable = true
				col.Default.NullAbility = false
			}
			for _, site := range []struct {
				name, sql string
				want      []bool
			}{
				{"inner", strings.Replace(independentDeepNotExistsBody, "c.n_name = a.n_name", "c.n_comment = a.n_comment", 1), []bool{true, false}},
				{"middle", strings.NewReplacer("b.n_nationkey = a.n_nationkey", "b.n_comment = a.n_comment",
					"c.n_name = a.n_name", "c.n_nationkey = a.n_nationkey").Replace(independentDeepNotExistsBody), []bool{false, true}},
			} {
				t.Run(site.name, func(t *testing.T) {
					assertDeepExistenceMarkPredicates(t, ctx, prefix+site.sql+")", site.want[:1], site.want[1:])
				})
			}
		})
	}
}

func TestIndependentDeepNotExistsRepeatedLocalKey(t *testing.T) {
	const prefix = `select a.n_nationkey, d.n_nationkey from tpch.nation a
		left join tpch.nation2 d on d.n_nationkey = a.n_nationkey and d.n_nationkey = a.n_regionkey
		where exists (`
	const body = `select b.n_nationkey from tpch.nation2 b where b.n_nationkey = a.n_nationkey
		and not exists (select c.n_nationkey from tpch.nation2 c where c.n_nationkey = a.n_regionkey)`
	t.Run("middle", func(t *testing.T) {
		sql := prefix + strings.Replace(body, "b.n_nationkey = a.n_nationkey", "b.n_nationkey = a.n_nationkey and a.n_regionkey = b.n_nationkey", 1) + ")"
		assertDeepExistenceMarkPredicates(t, NewMockCompilerContext(false), sql, []bool{false}, []bool{false, true})
	})
	t.Run("inner", func(t *testing.T) {
		sql := prefix + strings.Replace(body, "c.n_nationkey = a.n_regionkey", "c.n_nationkey = a.n_nationkey and a.n_regionkey = c.n_nationkey", 1) + ")"
		assertDeepExistenceMarkPredicates(t, NewMockCompilerContext(false), sql, []bool{false, true}, []bool{false})
	})
}

func TestIndependentDeepNotExistsViewDefinition(t *testing.T) {
	const selectSQL = "select a.n_nationkey from tpch.nation a where exists (" + independentDeepNotExistsBody + ")"
	for _, tc := range []struct {
		name, sql string
	}{
		{"direct", "create view v as " + selectSQL},
		{"parenthesized", "create view v as (" + selectSQL + ")"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmts, err := mysql.Parse(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			_, err = BuildPlan(NewMockCompilerContext(false), stmts[0], false)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
		})
	}
}

func TestIndependentDeepNotExistsValuesKeys(t *testing.T) {
	const sql = `select a.id from (values row(2,cast(null as signed)), row(3,cast(3 as signed))) a(id,k)
		where a.id = 99 or exists (
			select 1 from tpch.nation2 b where b.n_nationkey = a.id
			and not exists (select 1 from tpch.nation c where c.n_nationkey = a.k)
		) order by a.id`
	ctx := NewMockCompilerContext(false)
	for _, table := range []string{"nation", "nation2"} {
		setDeepExistenceTestColumnType(t, ctx, table, "n_nationkey", types.T_int64)
	}
	assertDeepExistenceMarkPredicates(t, ctx, sql, []bool{true}, []bool{true})
}

func setDeepExistenceTestColumnType(t *testing.T, ctx *MockCompilerContext, table, name string, typ types.T) *ColDef {
	t.Helper()
	def := ctx.tables[table]
	require.NotNil(t, def)
	for _, column := range def.Cols {
		if column.Name == name {
			column.Typ.Id = int32(typ)
			column.Typ.Width = 0
			column.Typ.Scale = 0
			return column
		}
	}
	t.Fatalf("column %s.%s not found", table, name)
	return nil
}

func assertDeepExistenceMarkPredicates(t *testing.T, ctx CompilerContext, sql string, wantWrappers ...[]bool) {
	t.Helper()
	stmts, err := mysql.Parse(t.Context(), sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	bindCtx := NewBindContext(builder, nil)
	bindCtx.allowDeepNotExists = true
	root, err := builder.bindSelect(stmts[0].(*tree.Select), bindCtx, true)
	require.NoError(t, err)
	var wrappers [][]bool
	require.False(t, builder.deepExistenceSubtreeContains(root, func(node *plan.Node) bool {
		if node.NodeType != plan.Node_JOIN || node.JoinType != plan.Node_MARK {
			return false
		}
		var matches []bool
		for _, pred := range node.OnList {
			wrapped := pred.GetF().GetFunc().GetObjName() == "istrue"
			matches = append(matches, wrapped)
			if wrapped {
				require.Len(t, pred.GetF().Args, 1)
				pred = pred.GetF().Args[0]
			}
			require.Equal(t, "=", pred.GetF().GetFunc().GetObjName())
		}
		wrappers = append(wrappers, matches)
		return false
	}))
	// The outermost mark is from the innermost NOT EXISTS in the SQL.
	require.Equal(t, wantWrappers, wrappers)
}
