// Copyright 2023 Matrix Origin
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

package plan

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestRemoveDistinctOverProjectedPrimaryKey(t *testing.T) {
	column := func(tag, pos int32) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: pos}},
		}
	}
	makeBuilder := func() *QueryBuilder {
		return &QueryBuilder{qry: &Query{Nodes: []*Node{
			{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}, TableDef: &plan.TableDef{
				Pkey: &plan.PrimaryKeyDef{Names: []string{"a", "b"}}, Name2ColIndex: map[string]int32{"a": 0, "b": 1},
			}},
			{NodeType: plan.Node_PROJECT, Children: []int32{0}, BindingTags: []int32{2}, ProjectList: []*plan.Expr{column(1, 0), column(1, 1)}},
			{NodeType: plan.Node_AGG, Children: []int32{1}, BindingTags: []int32{3, 4}, GroupBy: []*plan.Expr{column(2, 0), column(2, 1)}},
		}}}
	}
	t.Run("shared input can also be consumed without the scalar aggregate", func(t *testing.T) {
		b := makeBuilder()
		key, err := BindFuncExprImplByPlanExpr(t.Context(), "nextval", []*plan.Expr{makePlan2StringConstExprWithType("s")})
		require.NoError(t, err)
		b.qry.Nodes[2].GroupBy = append(b.qry.Nodes[2].GroupBy, key)
		b.qry.Nodes = append(b.qry.Nodes,
			&Node{NodeType: plan.Node_PROJECT, Children: []int32{2}, BindingTags: []int32{5}, ProjectList: []*Expr{column(3, 0)}},
			&Node{NodeType: plan.Node_AGG, Children: []int32{3}, AggList: []*Expr{column(5, 0)}},
		)
		b.qry.Steps = []int32{3, 4}
		b.rewriteEffectlessAggToProject(4)
		require.Equal(t, plan.Node_AGG, b.qry.Nodes[2].NodeType)
	})
	for _, tc := range []struct {
		name   string
		change func(*QueryBuilder)
		want   plan.Node_NodeType
	}{
		{"complete key", func(*QueryBuilder) {}, plan.Node_PROJECT},
		{"multiple projections", func(b *QueryBuilder) {
			b.qry.Nodes = append(b.qry.Nodes, &Node{
				NodeType: plan.Node_PROJECT, Children: []int32{1}, BindingTags: []int32{5},
				ProjectList: []*plan.Expr{column(2, 0), column(2, 1)},
			})
			b.qry.Nodes[2].Children[0] = 3
			b.qry.Nodes[2].GroupBy = []*plan.Expr{column(5, 0), column(5, 1)}
		}, plan.Node_PROJECT},
		{"complete key with literal", func(b *QueryBuilder) {
			agg := b.qry.Nodes[2]
			agg.GroupBy = append(agg.GroupBy, makePlan2Int64ConstExprWithType(1))
		}, plan.Node_PROJECT},
		{"complete key with dynamic literal", func(b *QueryBuilder) {
			key := makePlan2Int64ConstExprWithType(1)
			key.GetLit().Src = &plan.Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}
			agg := b.qry.Nodes[2]
			agg.GroupBy = append(agg.GroupBy, key)
		}, plan.Node_AGG},
		{"complete key with projected cast", func(b *QueryBuilder) {
			proj, agg := b.qry.Nodes[1], b.qry.Nodes[2]
			raw := GetColExpr(plan.Type{Id: int32(types.T_varchar)}, 1, 2)
			cast, err := makePlan2CastExpr(t.Context(), raw, plan.Type{Id: int32(types.T_int64)})
			require.NoError(t, err)
			proj.ProjectList = append(proj.ProjectList, cast)
			agg.GroupBy = append(agg.GroupBy, GetColExpr(cast.Typ, 2, 2))
		}, plan.Node_AGG},
		{"missing key column", func(b *QueryBuilder) { b.qry.Nodes[2].GroupBy = b.qry.Nodes[2].GroupBy[:1] }, plan.Node_AGG},
		{"no primary key", func(b *QueryBuilder) { b.qry.Nodes[0].TableDef.Pkey = nil }, plan.Node_AGG},
		{"join input", func(b *QueryBuilder) { b.qry.Nodes[0].NodeType = plan.Node_JOIN }, plan.Node_AGG},
		{"same column twice", func(b *QueryBuilder) { b.qry.Nodes[1].ProjectList[1] = column(1, 0) }, plan.Node_AGG},
		{"computed key", func(b *QueryBuilder) { b.qry.Nodes[1].ProjectList[0] = makePlan2Int64ConstExprWithType(1) }, plan.Node_AGG},
		{"different type", func(b *QueryBuilder) { b.qry.Nodes[1].ProjectList[0].Typ.Id = int32(types.T_int32) }, plan.Node_AGG},
		{"different binding", func(b *QueryBuilder) { b.qry.Nodes[2].GroupBy[0].GetCol().RelPos = 99 }, plan.Node_AGG},
		{"different scan binding", func(b *QueryBuilder) { b.qry.Nodes[1].ProjectList[0].GetCol().RelPos = 99 }, plan.Node_AGG},
		{"physical grouping key", func(b *QueryBuilder) { b.qry.Nodes[2].GroupByHashKey = []int32{0} }, plan.Node_AGG},
		{"grouping set sentinel", func(b *QueryBuilder) { b.qry.Nodes[2].GroupingFlag = []bool{true, false} }, plan.Node_AGG},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := makeBuilder()
			tc.change(builder)
			builder.rewriteEffectlessAggToProject(2)
			require.Equal(t, tc.want, builder.qry.Nodes[2].NodeType)
		})
	}
}

func TestPrimaryKeyGroupingExpressions(t *testing.T) {
	// LIMIT prevents the scalar consumer from guaranteeing full evaluation.
	// Only expressions that can be dropped may lose their grouping here.
	check := func(t *testing.T, source string, keep bool) {
		t.Helper()
		q, err := runOneStmt(NewMockOptimizer(true), t,
			"select count(*) from (select distinct n_nationkey, "+source+" limit 1) d")
		require.NoError(t, err)
		for _, n := range q.GetQuery().Nodes {
			if n.NodeType == plan.Node_AGG && len(n.GroupBy) != 0 {
				require.True(t, keep, source)
				return
			}
		}
		require.False(t, keep, source)
	}
	for _, tc := range []struct {
		expr      string
		keepGroup bool
	}{
		{"rand()", false},
		{"now()", false},
		{"n_comment is null", false},
		{"cast(n_regionkey as signed)", false},
		{"(n_regionkey + 1) in (1,2,3)", false},
		{"abs(n_regionkey) + 1", false},
		{"(n_regionkey + 9223372036854775807) - 9223372036854775807", true},
		{"abs(n_regionkey) + 9223372036854775807", true},
		{"n_regionkey * 2", false},
		{"coalesce(n_regionkey, 0) + 1", false},
		{"n_regionkey > 7", false},
		{"n_regionkey in (1,2,3)", false},
		{"case when n_regionkey is null then 0 else n_regionkey + 1 end", false},
		{"abs(n_regionkey) is null", false},
		{"abs(cast(n_regionkey as signed) - 9223372036854775807)", true},
		{"cast(n_comment as signed) is null", true},
		{"cast(n_regionkey as signed) + 9223372036854775807", true},
		{"n_regionkey * 9223372036854775807", true},
		{"nextval('s') is null", true},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			for _, source := range []string{
				tc.expr + " as x from nation",
				tc.expr + " as x from (select n_nationkey,n_comment,n_regionkey from nation) a",
				"v is null as x from (select n_nationkey, " + tc.expr + " as v from nation) a",
			} {
				check(t, source, tc.keepGroup)
			}
		})
	}

	// Both consumers need the projected range, not just its BIGINT type.
	for _, tc := range []struct {
		input string
		keep  bool
	}{
		{"n_regionkey + 1", false},
		{"cast(n_regionkey as signed)", false},
		{"cast(n_comment as signed)", true},
		{"n_regionkey + 9223372036854775807", true},
		{"cast(nextval('s') as signed)", true},
	} {
		check(t, "x+1, abs(x) from (select n_nationkey, "+tc.input+" as x from nation) a", tc.keep)
	}
}

func TestDetermineHashOnPKRequiresNonNullableJoinKeys(t *testing.T) {
	tests := []struct {
		name             string
		leftNotNullable  bool
		rightNotNullable bool
		wantHashOnPK     bool
	}{
		{
			name:             "both join keys are not nullable",
			leftNotNullable:  true,
			rightNotNullable: true,
			wantHashOnPK:     true,
		},
		{
			name:             "left join key is nullable",
			leftNotNullable:  false,
			rightNotNullable: true,
			wantHashOnPK:     true,
		},
		{
			name:             "right primary key join key is nullable",
			leftNotNullable:  true,
			rightNotNullable: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder := buildHashOnPKTestBuilder(tt.leftNotNullable, tt.rightNotNullable)

			determineHashOnPK(2, builder)

			require.Equal(t, tt.wantHashOnPK, builder.qry.Nodes[2].Stats.HashmapStats.HashOnPK)
		})
	}
}

func TestDetermineHashOnPKWithAdditionalExpression(t *testing.T) {
	for _, buildExpr := range []bool{true, false} {
		b := buildHashOnPKTestBuilder(true, true)
		join := b.qry.Nodes[2]
		determineHashOnPK(2, b)
		require.True(t, join.Stats.HashmapStats.HashOnPK)

		// A later rewrite adds another equality. A NULL build key can
		// remove a row from the hash map without removing its payload.
		side := 0
		if buildExpr {
			side = 1
		}
		typ := plan.Type{Id: int32(types.T_int64)}
		table := b.qry.Nodes[side].TableDef
		table.Cols = append(table.Cols, &plan.ColDef{Name: "v", Typ: typ})
		table.Name2ColIndex["v"] = 1
		key, err := BindFuncExprImplByPlanExpr(t.Context(), "+", []*plan.Expr{
			GetColExpr(typ, int32(side+1), 1), makePlan2Int64ConstExprWithType(1),
		})
		require.NoError(t, err)
		extra := DeepCopyExpr(join.OnList[0])
		extra.GetF().Args[side] = key
		join.OnList = append(join.OnList, extra)
		determineHashOnPK(2, b)
		require.Equal(t, !buildExpr, join.Stats.HashmapStats.HashOnPK)
	}
}

func buildHashOnPKTestBuilder(leftNotNullable bool, rightNotNullable bool) *QueryBuilder {
	leftType := plan.Type{Id: int32(types.T_int64), NotNullable: leftNotNullable}
	rightType := plan.Type{Id: int32(types.T_int64), NotNullable: rightNotNullable}

	leftExpr := GetColExpr(leftType, 1, 0)
	rightExpr := GetColExpr(rightType, 2, 0)
	eqExpr := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool), NotNullable: true},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: getFunctionObjRef(function.EncodeOverloadID(int32(function.EQUAL), 0), "="),
				Args: []*plan.Expr{leftExpr, rightExpr},
			},
		},
	}

	return &QueryBuilder{
		qry: &plan.Query{
			Nodes: []*plan.Node{
				{
					NodeType:    plan.Node_TABLE_SCAN,
					NodeId:      0,
					BindingTags: []int32{1},
					TableDef: &plan.TableDef{
						Name:          "left_t",
						Cols:          []*plan.ColDef{{Name: "l_col", Typ: leftType}},
						Name2ColIndex: map[string]int32{"l_col": 0},
					},
				},
				{
					NodeType:    plan.Node_TABLE_SCAN,
					NodeId:      1,
					BindingTags: []int32{2},
					TableDef: &plan.TableDef{
						Name:          "right_t",
						Cols:          []*plan.ColDef{{Name: "r_pk", Typ: rightType}},
						Name2ColIndex: map[string]int32{"r_pk": 0},
						Pkey:          &plan.PrimaryKeyDef{PkeyColName: "r_pk", Names: []string{"r_pk"}},
					},
				},
				{
					NodeType: plan.Node_JOIN,
					NodeId:   2,
					Stats: &plan.Stats{
						HashmapStats: &plan.HashMapStats{},
					},
					Children: []int32{0, 1},
					JoinType: plan.Node_INNER,
					OnList:   []*plan.Expr{eqExpr},
				},
			},
		},
	}
}

func TestRemapWindowClause(t *testing.T) {
	b := &QueryBuilder{
		compCtx: &MockCompilerContext{
			ctx: context.Background(),
		},
		nameByColRef:        make(map[[2]int32]string),
		optimizationHistory: []string{"test optimization history"},
	}

	t.Run("current window output maps to appended column", func(t *testing.T) {
		expr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: 7,
					ColPos: 1,
				},
			},
		}
		b.nameByColRef[[2]int32{7, 1}] = "rank_in_product"

		err := b.remapWindowClause(expr, 7, 1, 3, map[[2]int32][2]int32{}, nil)
		require.NoError(t, err)
		require.Equal(t, int32(-1), expr.GetCol().RelPos)
		require.Equal(t, int32(3), expr.GetCol().ColPos)
		require.Equal(t, "rank_in_product", expr.GetCol().Name)
	})

	t.Run("previous window output remaps through child projection", func(t *testing.T) {
		expr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_decimal128)},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: 7,
					ColPos: 0,
				},
			},
		}
		b.nameByColRef[[2]int32{7, 0}] = "product_total"

		colMap := map[[2]int32][2]int32{
			{7, 0}: {0, 2},
		}
		err := b.remapWindowClause(expr, 7, 1, 3, colMap, nil)
		require.NoError(t, err)
		require.Equal(t, int32(0), expr.GetCol().RelPos)
		require.Equal(t, int32(2), expr.GetCol().ColPos)
		require.Equal(t, "product_total", expr.GetCol().Name)
	})

	t.Run("function expression remaps current and previous window outputs", func(t *testing.T) {
		prevExpr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_decimal128)},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: 7,
					ColPos: 0,
				},
			},
		}
		currExpr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: 7,
					ColPos: 1,
				},
			},
		}
		b.nameByColRef[[2]int32{7, 0}] = "product_total"
		b.nameByColRef[[2]int32{7, 1}] = "rank_in_product"

		filterExpr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_bool)},
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: getFunctionObjRef(0, "and"),
					Args: []*plan.Expr{
						{
							Typ: plan.Type{Id: int32(types.T_bool)},
							Expr: &plan.Expr_F{
								F: &plan.Function{
									Func: getFunctionObjRef(0, ">"),
									Args: []*plan.Expr{
										prevExpr,
										{
											Typ: plan.Type{Id: int32(types.T_decimal128)},
											Expr: &plan.Expr_Lit{
												Lit: &plan.Literal{
													Value: &plan.Literal_Decimal128Val{
														Decimal128Val: &plan.Decimal128{
															A: 500,
															B: 0,
														},
													},
												},
											},
										},
									},
								},
							},
						},
						{
							Typ: plan.Type{Id: int32(types.T_bool)},
							Expr: &plan.Expr_F{
								F: &plan.Function{
									Func: getFunctionObjRef(0, "="),
									Args: []*plan.Expr{
										currExpr,
										{
											Typ: plan.Type{Id: int32(types.T_int64)},
											Expr: &plan.Expr_Lit{
												Lit: &plan.Literal{
													Value: &plan.Literal_I64Val{I64Val: 1},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		}

		colMap := map[[2]int32][2]int32{
			{7, 0}: {0, 2},
		}
		err := b.remapWindowClause(filterExpr, 7, 1, 3, colMap, nil)
		require.NoError(t, err)
		require.Equal(t, int32(0), prevExpr.GetCol().RelPos)
		require.Equal(t, int32(2), prevExpr.GetCol().ColPos)
		require.Equal(t, "product_total", prevExpr.GetCol().Name)
		require.Equal(t, int32(-1), currExpr.GetCol().RelPos)
		require.Equal(t, int32(3), currExpr.GetCol().ColPos)
		require.Equal(t, "rank_in_product", currExpr.GetCol().Name)
	})

	t.Run("missing remap still returns error", func(t *testing.T) {
		expr := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_timestamp)},
			Expr: &plan.Expr_Col{
				Col: &plan.ColRef{
					RelPos: 3,
					ColPos: 3,
					Name:   "test",
				},
			},
		}

		f := &Expr{
			Expr: &plan.Expr_F{
				F: &plan.Function{
					Func: getFunctionObjRef(1, "n"),
					Args: []*Expr{expr},
				},
			},
			Typ: plan.Type{},
		}

		err := b.remapWindowClause(f, 1, 0, 1, map[[2]int32][2]int32{}, nil)
		t.Log(err)
		require.Error(t, err)
	})
}

func TestRemapHavingClause(t *testing.T) {
	b := &QueryBuilder{
		compCtx: &MockCompilerContext{ctx: context.Background()},
		nameByColRef: map[[2]int32]string{
			{1, 0}: "group_key",
			{2, 2}: "kept_aggregate",
		},
	}

	t.Run("remaps compacted aggregate inside list", func(t *testing.T) {
		expr := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
			GetColExpr(plan.Type{Id: int32(types.T_int64)}, 1, 0),
			GetColExpr(plan.Type{Id: int32(types.T_int64)}, 2, 2),
		}}}}

		err := b.remapHavingClause(expr, 1, 2, 1, 3, []int32{-1, -1, 0})
		require.NoError(t, err)
		require.Equal(t, int32(-1), expr.GetList().List[0].GetCol().RelPos)
		require.Equal(t, int32(0), expr.GetList().List[0].GetCol().ColPos)
		require.Equal(t, int32(-2), expr.GetList().List[1].GetCol().RelPos)
		require.Equal(t, int32(1), expr.GetList().List[1].GetCol().ColPos)
	})

	for _, tc := range []struct {
		name string
		expr *plan.Expr
	}{
		{
			name: "rejects out of range aggregate slot",
			expr: GetColExpr(plan.Type{Id: int32(types.T_int64)}, 2, 3),
		},
		{
			name: "rejects pruned aggregate slot",
			expr: GetColExpr(plan.Type{Id: int32(types.T_int64)}, 2, 0),
		},
		{
			name: "rejects invalid group slot",
			expr: GetColExpr(plan.Type{Id: int32(types.T_int64)}, 1, 1),
		},
		{
			name: "rejects unknown relation tag",
			expr: GetColExpr(plan.Type{Id: int32(types.T_int64)}, 3, 0),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := b.remapHavingClause(tc.expr, 1, 2, 1, 3, []int32{-1, -1, 0})
			require.Error(t, err)
		})
	}

	t.Run("rejects inconsistent aggregate position map", func(t *testing.T) {
		expr := GetColExpr(plan.Type{Id: int32(types.T_int64)}, 2, 2)
		err := b.remapHavingClause(expr, 1, 2, 1, 3, []int32{0})
		require.Error(t, err)
	})
}

func TestAggregateDependsOnInputOrder(t *testing.T) {
	makeAgg := func(name string) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: name}}}}
	}

	for _, name := range []string{"group_concat", "json_arrayagg", "json_objectagg"} {
		t.Run(name, func(t *testing.T) {
			require.True(t, aggregateDependsOnInputOrder(makeAgg(name)))
		})
	}
	require.False(t, aggregateDependsOnInputOrder(makeAgg("sum")))
	require.False(t, aggregateDependsOnInputOrder(GetColExpr(plan.Type{Id: int32(types.T_int64)}, 1, 0)))
	require.False(t, aggregateDependsOnInputOrder(&plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{}}}))
}

func TestBuildWindowFilterOnNonProjectedColumns(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		`WITH ranked AS (
			SELECT
				a,
				b,
				SUM(a) OVER (PARTITION BY a) AS product_total,
				ROW_NUMBER() OVER (PARTITION BY a ORDER BY b DESC) AS rank_in_product
			FROM cte_test.t1
		)
		SELECT a FROM ranked WHERE rank_in_product = 1 ORDER BY a;`,
		`WITH ranked AS (
			SELECT
				a,
				b,
				SUM(a) OVER (PARTITION BY a) AS product_total,
				ROW_NUMBER() OVER (PARTITION BY a ORDER BY b DESC) AS rank_in_product
			FROM cte_test.t1
		)
		SELECT a FROM ranked WHERE product_total > 1 ORDER BY a;`,
	}

	for _, sql := range sqls {
		_, err := buildSingleStmt(mock, t, sql)
		require.NoError(t, err, sql)
	}
}
