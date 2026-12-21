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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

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

func TestDetermineHashOnPKAllowsUntaggedInternalScan(t *testing.T) {
	builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{{
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: &plan.TableDef{
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}},
			Name2ColIndex: map[string]int32{"id": 0},
		},
	}}}}

	require.NotPanics(t, func() {
		require.Nil(t, determineHashOnPK(0, builder))
		require.Nil(t, findHashOnPKTable(0, 1, builder))
	})
}

func TestDetermineHashOnPKInvalidatesPriorProof(t *testing.T) {
	for _, change := range []string{"predicate", "input", "primary-key", "nullable"} {
		t.Run(change, func(t *testing.T) {
			builder := buildHashOnPKTestBuilder(true, true)
			join := builder.qry.Nodes[2]
			determineHashOnPK(2, builder)
			require.True(t, join.Stats.HashmapStats.HashOnPK)
			switch change {
			case "predicate":
				join.OnList = nil
			case "input":
				builder.qry.Nodes[0].BindingTags = []int32{3}
			case "primary-key":
				builder.qry.Nodes[1].TableDef.Pkey = nil
			case "nullable":
				join.OnList[0].GetF().Args[1].Typ.NotNullable = false
			}
			determineHashOnPK(2, builder)
			require.False(t, join.Stats.HashmapStats.HashOnPK, "proof belongs to the current join inputs and predicate")
		})
	}
}

func TestDetermineHashOnPKRequiresGroupingCompatiblePrimaryKey(t *testing.T) {
	tests := []struct {
		name         string
		typ          plan.Type
		wantHashOnPK bool
	}{
		{
			name:         "varchar control",
			typ:          plan.Type{Id: int32(types.T_varchar), Width: 8, NotNullable: true},
			wantHashOnPK: true,
		},
		{
			name: "float64 signed zero",
			typ:  plan.Type{Id: int32(types.T_float64), NotNullable: true},
		},
		{
			name: "char trailing spaces",
			typ:  plan.Type{Id: int32(types.T_char), Width: 8, NotNullable: true},
		},
		{
			name: "collated varchar",
			typ: plan.Type{
				Id: int32(types.T_varchar), Width: 8, Charset: uint32(types.CharsetUTF8), NotNullable: true,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := buildHashOnPKTestBuilder(true, true)
			builder.qry.Nodes[0].TableDef.Cols[0].Typ = test.typ
			builder.qry.Nodes[1].TableDef.Cols[0].Typ = test.typ
			joinFn := builder.qry.Nodes[2].OnList[0].GetF()
			require.NotNil(t, joinFn)
			joinFn.Args[0].Typ = test.typ
			joinFn.Args[1].Typ = test.typ

			determineHashOnPK(2, builder)

			require.Equal(t, test.wantHashOnPK,
				builder.qry.Nodes[2].Stats.HashmapStats.HashOnPK)
		})
	}
}

func TestDetermineHashOnPKRequiresDirectColumnEquality(t *testing.T) {
	tests := []struct {
		name         string
		wrapRightKey bool
		wantHashOnPK bool
	}{
		{
			name:         "zero tag direct primary key control",
			wantHashOnPK: true,
		},
		{
			name:         "zero tag wrapped primary key is not a proof",
			wrapRightKey: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := buildHashOnPKTestBuilder(true, true)
			builder.qry.Nodes[1].BindingTags[0] = 0
			joinFn := builder.qry.Nodes[2].OnList[0].GetF()
			require.NotNil(t, joinFn)
			rightKey := joinFn.Args[1]
			rightKey.GetCol().RelPos = 0
			if test.wrapRightKey {
				joinFn.Args[1] = &plan.Expr{
					Typ: rightKey.Typ,
					Expr: &plan.Expr_F{F: &plan.Function{
						Func: getFunctionObjRef(0, "cast"),
						Args: []*plan.Expr{rightKey},
					}},
				}
			}

			determineHashOnPK(2, builder)

			require.Equal(t, test.wantHashOnPK,
				builder.qry.Nodes[2].Stats.HashmapStats.HashOnPK)
		})
	}
}

func TestDetermineHashOnPKRejectsCrossTypeDirectEquality(t *testing.T) {
	tests := []struct {
		name      string
		leftType  plan.Type
		rightType plan.Type
	}{
		{
			name:      "datetime probe to timestamp primary key",
			leftType:  plan.Type{Id: int32(types.T_datetime), NotNullable: true},
			rightType: plan.Type{Id: int32(types.T_timestamp), NotNullable: true},
		},
		{
			name:      "timestamp probe to datetime primary key",
			leftType:  plan.Type{Id: int32(types.T_timestamp), NotNullable: true},
			rightType: plan.Type{Id: int32(types.T_datetime), NotNullable: true},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := buildHashOnPKTestBuilder(true, true)
			builder.qry.Nodes[0].TableDef.Cols[0].Typ = test.leftType
			builder.qry.Nodes[1].TableDef.Cols[0].Typ = test.rightType
			joinFn := builder.qry.Nodes[2].OnList[0].GetF()
			joinFn.Args[0].Typ = test.leftType
			joinFn.Args[1].Typ = test.rightType

			determineHashOnPK(2, builder)

			require.False(t, builder.qry.Nodes[2].Stats.HashmapStats.HashOnPK,
				"session-time-zone conversion is not a storage-key uniqueness proof")
		})
	}
}

func TestDetermineHashOnPKRequiresTypeMetadataToMatchReferencedColumns(t *testing.T) {
	tests := []struct {
		name         string
		exprType     plan.Type
		wantHashOnPK bool
	}{
		{
			name:         "matching expression and schema types",
			exprType:     plan.Type{Id: int32(types.T_int64), NotNullable: true},
			wantHashOnPK: true,
		},
		{
			name:     "join expressions agree but disagree with schema",
			exprType: plan.Type{Id: int32(types.T_uint64), NotNullable: true},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := buildHashOnPKTestBuilder(true, true)
			joinFn := builder.qry.Nodes[2].OnList[0].GetF()
			require.NotNil(t, joinFn)
			joinFn.Args[0].Typ = test.exprType
			joinFn.Args[1].Typ = test.exprType

			determineHashOnPK(2, builder)

			require.Equal(t, test.wantHashOnPK,
				builder.qry.Nodes[2].Stats.HashmapStats.HashOnPK)
		})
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

func TestSharedComputationOptimizerHint(t *testing.T) {
	builder := &QueryBuilder{}
	require.False(t, builder.sharedComputationDisabled())
	handleOptimizerHints("sharedComputation=1", builder)
	require.True(t, builder.sharedComputationDisabled())
	handleOptimizerHints("sharedComputation=0", builder)
	require.False(t, builder.sharedComputationDisabled())
}

func TestOuterAntiPlanningOptimizerHint(t *testing.T) {
	builder := &QueryBuilder{}
	handleOptimizerHints("outerAntiPlanning=1", builder)
	require.True(t, builder.outerAntiPlanningDisabled())

	handleOptimizerHints("outerAntiPlanning=0", builder)
	require.False(t, builder.outerAntiPlanningDisabled())
}

func TestRemapHavingClause(t *testing.T) {
	b := &QueryBuilder{
		compCtx: &MockCompilerContext{ctx: context.Background()},
		nameByColRef: map[[2]int32]string{
			{1, 1}: "group_key",
			{2, 2}: "kept_aggregate",
		},
	}

	t.Run("remaps compacted groups and aggregates inside list", func(t *testing.T) {
		expr := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
			GetColExpr(plan.Type{Id: int32(types.T_int64)}, 1, 1),
			GetColExpr(plan.Type{Id: int32(types.T_int64)}, 2, 2),
		}}}}

		err := b.remapHavingClause(expr, 1, 2, 1, 3, []int32{-1, 0}, []int32{-1, -1, 0})
		require.NoError(t, err)
		require.Equal(t, "group_key", expr.GetList().List[0].GetCol().Name)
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
			err := b.remapHavingClause(tc.expr, 1, 2, 1, 3, nil, []int32{-1, -1, 0})
			require.Error(t, err)
		})
	}

	t.Run("rejects inconsistent aggregate position map", func(t *testing.T) {
		expr := GetColExpr(plan.Type{Id: int32(types.T_int64)}, 2, 2)
		err := b.remapHavingClause(expr, 1, 2, 1, 3, nil, []int32{0})
		require.Error(t, err)
	})
}

func TestReplaceColumnsForExprTraversesEveryNestedExpressionContainer(t *testing.T) {
	const (
		oldTag = int32(7)
		newTag = int32(9)
	)
	oldCol := func() *plan.Expr {
		return GetColExpr(plan.Type{Id: int32(types.T_int64)}, oldTag, 0)
	}
	tests := []struct {
		name             string
		expr             *plan.Expr
		wantReplacements int
	}{
		{
			name: "literal source",
			expr: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_I64Val{I64Val: 1},
				Src:   oldCol(),
			}}},
			wantReplacements: 1,
		},
		{
			name: "expression list",
			expr: &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{
				List: []*plan.Expr{oldCol(), oldCol()},
			}}},
			wantReplacements: 2,
		},
		{
			name: "subquery child",
			expr: &plan.Expr{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{
				Child: oldCol(),
			}}},
			wantReplacements: 1,
		},
		{
			name: "window frame",
			expr: &plan.Expr{Expr: &plan.Expr_W{W: &plan.WindowSpec{
				Frame: &plan.FrameClause{
					Start: &plan.FrameBound{Val: oldCol()},
					End:   &plan.FrameBound{Val: oldCol()},
				},
			}}},
			wantReplacements: 2,
		},
	}

	projMap := map[[2]int32]*plan.Expr{
		{oldTag, 0}: GetColExpr(plan.Type{Id: int32(types.T_int64)}, newTag, 3),
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := replaceColumnsForExpr(test.expr, projMap)
			replacements := 0
			require.NoError(t, plan.VisitExprTree(got, func(expr *plan.Expr) error {
				if col := expr.GetCol(); col != nil {
					require.NotEqual(t, oldTag, col.RelPos)
					if col.RelPos == newTag && col.ColPos == 3 {
						replacements++
					}
				}
				return nil
			}))
			require.Equal(t, test.wantReplacements, replacements)
		})
	}
}

func TestAggregateDependsOnInputOrder(t *testing.T) {
	makeAgg := func(name string, id int64) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: name, Obj: id}}}}
	}

	for _, id := range []int64{
		aggexec.AggIdOfGroupConcat, aggexec.AggIdOfJsonArrayAgg, aggexec.AggIdOfJsonObjectAgg,
	} {
		require.True(t, aggregateDependsOnInputOrder(makeAgg("", id)), "aggregate %d", id)
		// The DISTINCT form is the same aggregate.
		require.True(t, aggregateDependsOnInputOrder(
			makeAgg("", int64(uint64(id)|function.Distinct))), "aggregate %d", id)
	}
	require.False(t, aggregateDependsOnInputOrder(makeAgg("sum", aggexec.AggIdOfSum)))

	// The id decides, not the name: a function named like an order-sensitive
	// builtin is not one, and a builtin keeps its traits under any name.
	require.False(t, aggregateDependsOnInputOrder(makeAgg("group_concat", aggexec.AggIdOfSum)))
	require.True(t, aggregateDependsOnInputOrder(makeAgg("sum", aggexec.AggIdOfGroupConcat)))
	// An aggregate without traits, such as a UDA, keeps its input order.
	require.True(t, aggregateDependsOnInputOrder(makeAgg("my_agg", 9999<<32)))
	// A user-defined aggregate keeps its input order without a COMBINEFUNC.
	for _, combine := range []bool{false, true} {
		def := &plan.UdaDefinition{Name: "u", StateTypes: []*plan.Type{{Id: int32(types.T_int64)}}}
		if combine {
			def.Combinefunc = []*plan.Expr{{}}
		}
		raw, err := def.Marshal()
		require.NoError(t, err)
		uda := makeAgg("u", aggexec.AggIdOfUda)
		uda.GetF().AggConfig = &plan.AggregateConfig{Kind: &plan.AggregateConfig_Uda{Uda: &plan.UdaConfig{Definition: raw}}}
		require.Equal(t, !combine, aggregateDependsOnInputOrder(uda), "combine %v", combine)
	}

	require.False(t, aggregateDependsOnInputOrder(GetColExpr(plan.Type{Id: int32(types.T_int64)}, 1, 0)))
	require.False(t, aggregateDependsOnInputOrder(&plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{}}}))
}

func TestBuildWindowFilterOnNonProjectedColumns(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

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

// Both physical UNIQUE consumers retain logical expressions for diagnostics.
// Those expressions must follow a source projection when it is inlined, and
// must keep a join alive when they are its only output consumer.
func TestUniqueDiagnosticsSurviveOptimizerRewrites(t *testing.T) {
	for _, preInsert := range []bool{false, true} {
		name := "dedup join"
		if preInsert {
			name = "preinsert unique"
		}
		t.Run(name, func(t *testing.T) {
			col := func(tag int32) *plan.Expr {
				return &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar), Width: 3}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: 1}}}
			}
			consumer := &plan.Node{NodeId: 3, NodeType: plan.Node_JOIN, Children: []int32{2, 4}}
			setDiagnostic := func(expr *plan.Expr) {
				if preInsert {
					consumer.PreInsertUkCtx = &plan.PreInsertUkCtx{KeyDiagnosticExprs: []*plan.ExprList{nil, {List: []*plan.Expr{expr}}}}
				} else {
					consumer.DedupKeyExprs = []*plan.Expr{expr}
				}
			}
			getDiagnostic := func() *plan.Expr {
				if preInsert {
					return consumer.PreInsertUkCtx.KeyDiagnosticExprs[1].List[0]
				}
				return consumer.DedupKeyExprs[0]
			}
			if preInsert {
				consumer.NodeType = plan.Node_PRE_INSERT_UK
				consumer.Children = []int32{2}
			}
			setDiagnostic(col(11))
			builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{
				{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{7}},
				{NodeId: 1, NodeType: plan.Node_PROJECT, BindingTags: []int32{11}, Children: []int32{0}, ProjectList: []*plan.Expr{col(7), col(7)}},
				{NodeId: 2, NodeType: plan.Node_FILTER, Children: []int32{1}},
				consumer,
				{NodeId: 4, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{8}},
			}}}
			refs := make(map[[2]int32]int)
			builder.countColRefs(3, refs)
			require.Equal(t, 1, refs[[2]int32{11, 1}], "diagnostics are live column consumers")
			root, _ := builder.removeSimpleProjections(3, plan.Node_UNKNOWN, false, refs)
			require.Equal(t, int32(3), root)
			require.Equal(t, []int32{0}, builder.qry.Nodes[2].Children, "the source projection was inlined")
			require.Equal(t, int32(7), getDiagnostic().GetCol().RelPos)
			require.Equal(t, int32(1), getDiagnostic().GetCol().ColPos)
			require.Equal(t, int32(3), getDiagnostic().Typ.Width)

			// Only the diagnostic consumes the right side of this PK LEFT JOIN.
			builder.qry.Nodes[2] = &plan.Node{NodeId: 2, NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT, Children: []int32{0, 4}, Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{HashOnPK: true}}}
			setDiagnostic(col(8))
			tags := make(map[int32]int)
			builder.removeEffectlessLeftJoins(3, tags)
			require.Equal(t, int32(2), consumer.Children[0], "diagnostic-only output keeps the join")
			for _, count := range tags {
				require.Zero(t, count, "tag accounting must balance after traversal")
			}
			consumer.DedupKeyExprs = nil
			consumer.PreInsertUkCtx = nil
			builder.removeEffectlessLeftJoins(3, make(map[int32]int))
			require.Equal(t, int32(0), consumer.Children[0], "without the consumer the PK LEFT JOIN is removable")
		})
	}
}

// A SINGLE join returns NULL for the subquery's columns when an outer row has no
// match. An expression that can turn NULL into a value must stay below the join,
// or an unmatched row gets that value instead of NULL (#35522).
func TestSingleJoinKeepsComputedProjectionBelow(t *testing.T) {
	const from = `from tpch.region r join tpch.supplier s on r.r_regionkey = s.s_suppkey
		where r.r_regionkey = n.n_regionkey) as v from tpch.nation n`
	const fromTable = `from tpch.region r where r.r_regionkey = n.n_regionkey) as v from tpch.nation n`
	tests := []struct {
		name   string
		sql    string
		inline bool
	}{
		{name: "literal over a join", sql: "select n.n_nationkey, (select 5 " + from},
		{name: "null-tolerant expression over a join", sql: "select n.n_nationkey, (select coalesce(r.r_name, 'x') " + from},
		{name: "null-tolerant expression over a table", sql: "select n.n_nationkey, (select coalesce(r.r_name, 'x') " + fromTable},
		{name: "null-tolerant argument", sql: "select n.n_nationkey, (select coalesce(r.r_regionkey, 1) + 1 " + fromTable},
		// NULL + 1 is NULL. Below the join it would also run for the inner
		// rows that match nothing, and could overflow there.
		{name: "null-propagating expression", inline: true, sql: "select n.n_nationkey, (select r.r_regionkey + 1 " + fromTable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			root := query.Nodes[query.Steps[len(query.Steps)-1]]
			require.Equal(t, plan.Node_PROJECT, root.NodeType)
			if test.inline {
				require.NotNil(t, root.ProjectList[1].GetF(), "the expression runs on matched rows only")
				return
			}

			// Follow the subquery's value from the result down to the join.
			node, pos := root, int32(1)
			for node.NodeType != plan.Node_JOIN {
				col := node.ProjectList[pos].GetCol()
				require.NotNil(t, col, "%s computes the value above the SINGLE join", node.NodeType)
				node, pos = query.Nodes[node.Children[col.RelPos]], col.ColPos
			}
			require.Equal(t, plan.Node_SINGLE, node.JoinType)
			col := node.ProjectList[pos].GetCol()
			require.NotNil(t, col)
			require.True(t, nodeNullExtendsChild(node, int(col.RelPos)))
		})
	}
}

// A right-sided SINGLE join has its children swapped when the last pass runs, so
// the null-extended input is child 0.
func TestSingleJoinProjectionFollowsNullExtendedChild(t *testing.T) {
	for _, rightJoin := range []bool{false, true} {
		t.Run(fmt.Sprintf("right=%v", rightJoin), func(t *testing.T) {
			outer := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 11}}}
			inner := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 12}}}
			join := &plan.Node{NodeId: 6, NodeType: plan.Node_JOIN, JoinType: plan.Node_SINGLE, Children: []int32{2, 5}}
			if rightJoin {
				join.IsRightJoin = true
				join.Children = []int32{5, 2}
			}
			project := func(id, child, tag int32) *plan.Node {
				return &plan.Node{NodeId: id, NodeType: plan.Node_PROJECT, BindingTags: []int32{tag}, Children: []int32{child},
					ProjectList: []*plan.Expr{newSubqueryBoolConst(true)}}
			}
			builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{
				{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}},
				{NodeId: 1, NodeType: plan.Node_FILTER, Children: []int32{0}},
				project(2, 1, 11),
				{NodeId: 3, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{2}},
				{NodeId: 4, NodeType: plan.Node_FILTER, Children: []int32{3}},
				project(5, 4, 12),
				join,
				{NodeId: 7, NodeType: plan.Node_PROJECT, BindingTags: []int32{13}, Children: []int32{6}, ProjectList: []*plan.Expr{outer, inner}},
			}}}
			refs := make(map[[2]int32]int)
			builder.countColRefs(7, refs)
			builder.removeSimpleProjections(7, plan.Node_UNKNOWN, false, refs)

			want := []int32{1, 5}
			if rightJoin {
				want = []int32{5, 1}
			}
			require.Equal(t, want, join.Children, "only the projection of the null-extended child stays")
			top := builder.qry.Nodes[7].ProjectList
			require.NotNil(t, top[0].GetLit())
			require.NotNil(t, top[1].GetCol())
		})
	}
}

// The match marker of a lifted correlated projection must stay below the join too:
// above it, the marker is always true and the CASE cannot tell a missing row.
func TestSingleJoinKeepsMatchMarkerBelow(t *testing.T) {
	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		select n.n_nationkey, (select if(n.n_nationkey = 1, r.r_regionkey, 0)
			from tpch.region r join tpch.supplier s on r.r_regionkey = s.s_suppkey
			where r.r_regionkey = n.n_regionkey) as v
		from tpch.nation n`)
	require.NoError(t, err)

	cases := 0
	var visit func(expr *plan.Expr)
	visit = func(expr *plan.Expr) {
		fn := expr.GetF()
		if fn == nil {
			return
		}
		if fn.Func.ObjName == "case" {
			cases++
			require.Nil(t, fn.Args[0].GetLit(), "the match marker is a constant")
		}
		for _, arg := range fn.Args {
			visit(arg)
		}
	}
	for _, node := range logicPlan.GetQuery().Nodes {
		for _, expr := range node.ProjectList {
			visit(expr)
		}
	}
	require.NotZero(t, cases)
}
