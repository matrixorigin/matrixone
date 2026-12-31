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
	"slices"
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

func TestDetermineHashOnPKPropagatesOnlyValidJoinKeys(t *testing.T) {
	for _, tt := range []struct {
		name      string
		joinType  plan.Node_JoinType
		rightJoin bool
		wantLeft  bool
		wantRight bool
	}{
		{name: "inner", joinType: plan.Node_INNER, wantLeft: true, wantRight: true},
		{name: "left", joinType: plan.Node_LEFT, wantLeft: true},
		{name: "asof left", joinType: plan.Node_ASOF_LEFT, wantLeft: true},
		{name: "right", joinType: plan.Node_RIGHT, rightJoin: true},
		{name: "full outer", joinType: plan.Node_OUTER, rightJoin: true},
		{name: "semi", joinType: plan.Node_SEMI, wantLeft: true},
		{name: "right semi", joinType: plan.Node_SEMI, rightJoin: true},
		{name: "anti", joinType: plan.Node_ANTI, wantLeft: true},
		{name: "right anti", joinType: plan.Node_ANTI, rightJoin: true},
		{name: "single", joinType: plan.Node_SINGLE, wantLeft: true},
		{name: "mark", joinType: plan.Node_MARK, wantLeft: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			builder := buildHashOnPKTestBuilder(true, true)
			nodes := builder.qry.Nodes
			nodes[0].TableDef.Pkey = &plan.PrimaryKeyDef{PkeyColName: "l_col", Names: []string{"l_col"}}
			lower := nodes[2]
			lower.JoinType, lower.IsRightJoin = tt.joinType, tt.rightJoin

			probe := &plan.Node{NodeId: 3, NodeType: plan.Node_TABLE_SCAN,
				BindingTags: []int32{3}, TableDef: nodes[0].TableDef}
			upper := &plan.Node{NodeId: 4, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER,
				Children: []int32{3, 2}, Stats: &plan.Stats{HashmapStats: &plan.HashMapStats{}}}
			builder.qry.Nodes = append(nodes, probe, upper)

			// Read the result proof directly, including join sides that do
			// not expose both inputs as columns.
			colMap := determineHashOnPK(lower.NodeId, builder)
			require.True(t, lower.Stats.HashmapStats.HashOnPK)
			left, right := uint64(1)<<32, uint64(2)<<32
			_, hasLeft := colMap[left]
			require.Equal(t, tt.wantLeft, hasLeft)
			require.Equal(t, tt.wantRight, slices.Contains(colMap[left], right))
			if tt.joinType != plan.Node_LEFT && tt.joinType != plan.Node_INNER {
				return
			}

			// A physical build above the lower join may use either column.
			// Supply the operands in reverse order to exercise orientation.
			for _, key := range []struct {
				tag  int32
				want bool
			}{{1, tt.wantLeft}, {2, tt.wantRight}} {
				eq := DeepCopyExpr(lower.OnList[0])
				args := eq.GetF().Args
				args[0].GetCol().RelPos = key.tag
				args[1].GetCol().RelPos = 3
				upper.OnList = []*plan.Expr{eq}
				determineHashOnPK(upper.NodeId, builder)
				require.Equal(t, key.want, upper.Stats.HashmapStats.HashOnPK)
			}

			// The preserved key still proves uniqueness when both lower
			// columns are used. An additional null-extended key can
			// nevertheless make the hash table skip the physical row.
			rightEq := upper.OnList[0]
			leftEq := DeepCopyExpr(rightEq)
			leftEq.GetF().Args[1].GetCol().RelPos = 1
			upper.OnList = []*plan.Expr{leftEq, rightEq}
			determineHashOnPK(upper.NodeId, builder)
			require.Equal(t, tt.wantRight, upper.Stats.HashmapStats.HashOnPK)
		})
	}
}

func TestDetermineHashOnPKChecksAllBuildKeys(t *testing.T) {
	builder := buildHashOnPKTestBuilder(true, true)
	join := builder.qry.Nodes[2]
	pkEq := join.OnList[0]
	extraEq := DeepCopyExpr(pkEq)
	for i, arg := range extraEq.GetF().Args {
		arg.GetCol().ColPos = 1
		scan := builder.qry.Nodes[i]
		scan.TableDef.Cols = append(scan.TableDef.Cols, &plan.ColDef{Name: "extra", Typ: arg.Typ})
	}
	join.OnList = []*plan.Expr{plan.NewFunctionExpr(pkEq.Typ,
		getFunctionObjRef(function.AndFunctionEncodedID, "and"), []*plan.Expr{pkEq, extraEq})}

	determineHashOnPK(join.NodeId, builder)
	require.True(t, join.Stats.HashmapStats.HashOnPK, "both build keys are non-nullable")

	extraEq.GetF().Args[0].Typ.NotNullable = false
	determineHashOnPK(join.NodeId, builder)
	require.True(t, join.Stats.HashmapStats.HashOnPK, "a nullable probe key cannot skip a build row")

	extraEq.GetF().Args[1].Typ.NotNullable = false
	determineHashOnPK(join.NodeId, builder)
	require.False(t, join.Stats.HashmapStats.HashOnPK, "a nullable extra build key invalidates the proof")

	for _, oid := range []types.T{types.T_float32, types.T_float64} {
		typ := plan.Type{Id: int32(oid), NotNullable: true}
		for i, arg := range extraEq.GetF().Args {
			arg.Typ = typ
			builder.qry.Nodes[i].TableDef.Cols[1].Typ = typ
		}
		determineHashOnPK(join.NodeId, builder)
		require.False(t, join.Stats.HashmapStats.HashOnPK, "the hash table can skip NaN for %s", oid)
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
				joinFn.Args[1] = plan.NewFunctionExpr(rightKey.Typ, getFunctionObjRef(0, "cast"), []*plan.Expr{rightKey})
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
	eqExpr := plan.NewFunctionExpr(
		plan.Type{Id: int32(types.T_bool), NotNullable: true},
		getFunctionObjRef(function.EncodeOverloadID(int32(function.EQUAL), 0), "="),
		[]*plan.Expr{leftExpr, rightExpr},
	)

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
		expr := GetColExpr(plan.Type{Id: int32(types.T_int64)}, 7, 1)
		b.nameByColRef[[2]int32{7, 1}] = "rank_in_product"

		err := b.remapWindowClause(expr, 7, 1, 3, map[[2]int32][2]int32{}, nil)
		require.NoError(t, err)
		require.Equal(t, int32(-1), expr.GetCol().RelPos)
		require.Equal(t, int32(3), expr.GetCol().ColPos)
		require.Equal(t, "rank_in_product", expr.GetCol().Name)
	})

	t.Run("previous window output remaps through child projection", func(t *testing.T) {
		expr := GetColExpr(plan.Type{Id: int32(types.T_decimal128)}, 7, 0)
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
		prevExpr := GetColExpr(plan.Type{Id: int32(types.T_decimal128)}, 7, 0)
		currExpr := GetColExpr(plan.Type{Id: int32(types.T_int64)}, 7, 1)
		b.nameByColRef[[2]int32{7, 0}] = "product_total"
		b.nameByColRef[[2]int32{7, 1}] = "rank_in_product"

		filterExpr := plan.NewFunctionExpr(plan.Type{Id: int32(types.T_bool)}, getFunctionObjRef(0, "and"), []*plan.Expr{
			plan.NewFunctionExpr(plan.Type{Id: int32(types.T_bool)}, getFunctionObjRef(0, ">"), []*plan.Expr{
				prevExpr,
				plan.NewLiteralExpr(
					plan.Type{Id: int32(types.T_decimal128)},
					&plan.Literal{Value: &plan.Literal_Decimal128Val{Decimal128Val: &plan.Decimal128{A: 500, B: 0}}},
				),
			}),
			plan.NewFunctionExpr(plan.Type{Id: int32(types.T_bool)}, getFunctionObjRef(0, "="), []*plan.Expr{
				currExpr,
				plan.NewLiteralExpr(plan.Type{Id: int32(types.T_int64)}, &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}),
			}),
		})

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
		expr := plan.NewColExpr(plan.Type{Id: int32(types.T_timestamp)}, 3, 3, "test")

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
			name:             "literal source",
			expr:             plan.NewLiteralExpr(plan.Type{}, &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}, Src: oldCol()}),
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
	mock := newTestOptimizer(t)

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
		mustBuildAndCopy(t, mock, sql)
	}
}

func TestRemoveSimpleProjectionsThroughInputWrappers(t *testing.T) {
	for _, tc := range []struct {
		parent plan.Node_NodeType
		keep   bool
	}{
		{plan.Node_PRE_INSERT, true},
		{plan.Node_UNION_ALL, true},
		{plan.Node_PROJECT, false},
	} {
		t.Run(tc.parent.String(), func(t *testing.T) {
			typ := plan.Type{Id: int32(types.T_int64)}
			// The source order is (payload, key), the target order is (key, payload).
			project := &plan.Node{
				NodeId: 1, NodeType: plan.Node_PROJECT, BindingTags: []int32{11}, Children: []int32{0},
				ProjectList: []*plan.Expr{GetColExpr(typ, 7, 1), GetColExpr(typ, 7, 0)},
			}
			filter := &plan.Node{NodeId: 2, NodeType: plan.Node_FILTER, Children: []int32{1}}
			check := &plan.Node{NodeId: 3, NodeType: plan.Node_ASSERT, Children: []int32{2},
				FilterList: []*plan.Expr{GetColExpr(typ, 11, 0)}}
			builder := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{
				{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{7}}, project, filter, check,
			}}}
			refs := make(map[[2]int32]int)
			builder.countColRefs(check.NodeId, refs)
			builder.removeSimpleProjections(check.NodeId, tc.parent, false, refs)
			if tc.keep {
				require.Equal(t, project.NodeId, filter.Children[0])
				require.Equal(t, int32(11), check.FilterList[0].GetCol().RelPos)
			} else {
				require.Equal(t, int32(0), filter.Children[0])
				require.Equal(t, int32(7), check.FilterList[0].GetCol().RelPos)
				require.Equal(t, int32(1), check.FilterList[0].GetCol().ColPos)
			}
		})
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
