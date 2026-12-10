// Copyright 2026 Matrix Origin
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
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func leftJoinCountTestBuilder(t *testing.T) (*QueryBuilder, int32) {
	t.Helper()
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	b := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	keyType := plan.Type{Id: int32(types.T_int32), NotNullable: true}
	valueType := plan.Type{Id: int32(types.T_int64), NotNullable: true}
	leftTag, rightTag := b.genNewBindTag(), b.genNewBindTag()
	leftDef := &plan.TableDef{TblId: 1101, Name2ColIndex: map[string]int32{"k": 0},
		Cols: []*plan.ColDef{{Name: "k", Typ: keyType}}}
	rightDef := &plan.TableDef{TblId: 1102, Name2ColIndex: map[string]int32{"k": 0, "v": 1},
		Cols: []*plan.ColDef{{Name: "k", Typ: keyType}, {Name: "v", Typ: valueType}}}
	left := b.appendNode(&plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{leftTag},
		TableDef: leftDef, Stats: &plan.Stats{Outcnt: 100}}, nil)
	right := b.appendNode(&plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{rightTag},
		TableDef: rightDef, Stats: &plan.Stats{Outcnt: 100}}, nil)
	b.tag2Table[leftTag], b.tag2Table[rightTag] = leftDef, rightDef
	on, err := BindFuncExprImplByPlanExpr(b.GetContext(), "=", []*plan.Expr{
		GetColExpr(keyType, leftTag, 0), GetColExpr(keyType, rightTag, 0)})
	require.NoError(t, err)
	join := b.appendNode(&plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT,
		Children: []int32{left, right}, OnList: []*plan.Expr{on}}, nil)
	outerValueType := valueType
	outerValueType.NotNullable = false
	count, err := BindFuncExprImplByPlanExpr(b.GetContext(), "count", []*plan.Expr{
		GetColExpr(outerValueType, rightTag, 1)})
	require.NoError(t, err)
	groupTag, countTag := b.genNewBindTag(), b.genNewBindTag()
	agg := b.appendNode(&plan.Node{NodeType: plan.Node_AGG, Children: []int32{join},
		BindingTags: []int32{groupTag, countTag}, AggList: []*plan.Expr{count}}, nil)
	root := b.appendNode(&plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{agg},
		BindingTags: []int32{b.genNewBindTag()}, ProjectList: []*plan.Expr{GetColExpr(count.Typ, countTag, 0)}}, nil)
	b.qry.Steps = []int32{root}
	return b, root
}

func TestLeftJoinColumnCountRewriteIsAtomic(t *testing.T) {
	b, root := leftJoinCountTestBuilder(t)
	agg, join := b.qry.Nodes[3], b.qry.Nodes[2]
	oldType := agg.AggList[0].Typ
	oldOn := proto.Clone(join.OnList[0])
	oldProject := proto.Clone(b.qry.Nodes[root])

	require.True(t, b.rewriteLeftJoinColumnCount(root))
	require.Equal(t, plan.Node_INNER, join.JoinType)
	require.False(t, join.EmitCompressedRowCount, "remapping owns compressed-count admission")
	require.True(t, proto.Equal(oldOn, join.OnList[0]))
	require.True(t, proto.Equal(oldProject, b.qry.Nodes[root]))
	rewritten := agg.AggList[0]
	require.Equal(t, oldType, rewritten.Typ)
	require.Equal(t, "starcount", rewritten.GetF().Func.ObjName)
	id, _ := function.DecodeOverloadID(rewritten.GetF().Func.Obj)
	require.Equal(t, int32(function.STARCOUNT), id)
	require.Equal(t, int64(1), rewritten.GetF().Args[0].GetLit().GetI64Val())
	require.False(t, rewritten.GetF().Args[0].GetLit().Isnull)
	require.True(t, rewritten.GetF().Args[0].Typ.NotNullable)
	require.Nil(t, rewritten.GetF().Args[0].GetCol())

	before := proto.Clone(b.qry)
	require.False(t, b.rewriteLeftJoinColumnCount(root))
	require.True(t, proto.Equal(before, b.qry), "the rewritten shape is idempotent")
}

func TestLeftJoinColumnCountCompositeEquality(t *testing.T) {
	b, root := leftJoinCountTestBuilder(t)
	join := b.qry.Nodes[2]
	second := DeepCopyExpr(join.OnList[0])
	join.OnList[0] = mustLeftJoinCountAnd(t, b, join.OnList[0], second)
	require.True(t, b.rewriteLeftJoinColumnCount(root))
	require.Equal(t, plan.Node_INNER, join.JoinType)
}

func mustLeftJoinCountAnd(t *testing.T, b *QueryBuilder, left, right *plan.Expr) *plan.Expr {
	t.Helper()
	expr, err := BindFuncExprImplByPlanExpr(b.GetContext(), "and", []*plan.Expr{left, right})
	require.NoError(t, err)
	return expr
}

func TestLeftJoinColumnCountRejections(t *testing.T) {
	for _, name := range []string{
		"source-nullable", "distinct", "starcount", "inner", "mixed", "grouped", "having",
		"having-parent", "residual", "non-equality", "expression-key", "null-safe", "wrapped",
		"left-argument", "empty-on", "shared-step", "limit", "lock", "non-plain", "unsafe-filter",
		"malformed-edge", "malformed-agg-edge", "malformed-project-edge", "for-update", "disabled",
	} {
		t.Run(name, func(t *testing.T) {
			b, root := leftJoinCountTestBuilder(t)
			agg, join, left, right := b.qry.Nodes[3], b.qry.Nodes[2], b.qry.Nodes[0], b.qry.Nodes[1]
			switch name {
			case "source-nullable":
				right.TableDef.Cols[1].Typ.NotNullable = false
				agg.AggList[0].GetF().Args[0].Typ.NotNullable = true
			case "distinct":
				fn := agg.AggList[0].GetF()
				fn.Func.Obj = int64(uint64(fn.Func.Obj) | function.Distinct)
			case "starcount":
				var err error
				agg.AggList[0], err = BindFuncExprImplByPlanExpr(b.GetContext(), "starcount",
					[]*plan.Expr{makePlan2Int64ConstExprWithType(1)})
				require.NoError(t, err)
			case "inner":
				join.JoinType = plan.Node_INNER
			case "mixed":
				agg.AggList = append(agg.AggList, DeepCopyExpr(agg.AggList[0]))
			case "grouped":
				agg.GroupBy = []*plan.Expr{GetColExpr(left.TableDef.Cols[0].Typ, left.BindingTags[0], 0)}
				agg.GroupingFlag = []bool{true}
			case "having":
				agg.FilterList = []*plan.Expr{makePlan2BoolConstExprWithType(true)}
			case "having-parent":
				root = b.appendNode(&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{root},
					FilterList: []*plan.Expr{makePlan2BoolConstExprWithType(true)}}, nil)
				b.qry.Steps = []int32{root}
			case "residual":
				pred, err := BindFuncExprImplByPlanExpr(b.GetContext(), ">", []*plan.Expr{
					GetColExpr(left.TableDef.Cols[0].Typ, left.BindingTags[0], 0),
					GetColExpr(right.TableDef.Cols[0].Typ, right.BindingTags[0], 0)})
				require.NoError(t, err)
				join.OnList = append(join.OnList, pred)
			case "non-equality", "expression-key", "null-safe":
				leftExpr := GetColExpr(left.TableDef.Cols[0].Typ, left.BindingTags[0], 0)
				rightExpr := GetColExpr(right.TableDef.Cols[0].Typ, right.BindingTags[0], 0)
				op := ">"
				if name == "expression-key" {
					var err error
					rightExpr, err = BindFuncExprImplByPlanExpr(b.GetContext(), "+", []*plan.Expr{
						rightExpr, makePlan2Int32ConstExprWithType(1)})
					require.NoError(t, err)
					op = "="
				} else if name == "null-safe" {
					op = "<=>"
				}
				pred, err := BindFuncExprImplByPlanExpr(b.GetContext(), op, []*plan.Expr{leftExpr, rightExpr})
				require.NoError(t, err)
				join.OnList = []*plan.Expr{pred}
			case "wrapped":
				arg := agg.AggList[0].GetF().Args[0]
				wrapped, err := BindFuncExprImplByPlanExpr(b.GetContext(), "coalesce", []*plan.Expr{
					arg, makePlan2Int64ConstExprWithType(0)})
				require.NoError(t, err)
				agg.AggList[0], err = BindFuncExprImplByPlanExpr(b.GetContext(), "count", []*plan.Expr{wrapped})
				require.NoError(t, err)
			case "left-argument":
				var err error
				agg.AggList[0], err = BindFuncExprImplByPlanExpr(b.GetContext(), "count", []*plan.Expr{
					GetColExpr(left.TableDef.Cols[0].Typ, left.BindingTags[0], 0)})
				require.NoError(t, err)
			case "empty-on":
				join.OnList = nil
			case "shared-step":
				b.qry.Steps = []int32{root, join.NodeId}
			case "limit":
				b.qry.Nodes[root].Limit = makePlan2Int64ConstExprWithType(1)
			case "lock":
				agg.LockTargets = []*plan.LockTarget{{}}
			case "non-plain":
				right.NodeType = plan.Node_PROJECT
			case "unsafe-filter":
				random, err := BindFuncExprImplByPlanExpr(b.GetContext(), "rand", nil)
				require.NoError(t, err)
				pred, err := BindFuncExprImplByPlanExpr(b.GetContext(), ">", []*plan.Expr{
					random, makePlan2Float64ConstExprWithType(0)})
				require.NoError(t, err)
				right.FilterList = []*plan.Expr{pred}
			case "malformed-edge":
				join.Children[1] = int32(len(b.qry.Nodes) + 1)
			case "malformed-agg-edge":
				agg.Children[0] = int32(len(b.qry.Nodes) + 1)
			case "malformed-project-edge":
				b.qry.Nodes[root].Children[0] = int32(len(b.qry.Nodes) + 1)
			case "for-update":
				b.isForUpdate = true
			case "disabled":
				b.optimizerHints = &OptimizerHints{aggPushDown: 1}
			}
			before := proto.Clone(b.qry)
			require.False(t, b.rewriteLeftJoinColumnCount(root))
			require.True(t, proto.Equal(before, b.qry), "rejected proposals must not mutate the plan")
		})
	}
}

func TestLeftJoinColumnCountSQLReachability(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	stmt, err := mysql.ParseOne(ctx.GetContext(),
		"select count(o_orderkey) from customer left join orders on c_custkey=o_custkey", 1)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)
	p, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	query := p.GetQuery()
	found := false
	for _, node := range query.Nodes {
		if node.NodeType != plan.Node_AGG || len(node.Children) != 1 || len(node.AggList) != 1 ||
			node.AggList[0].GetF().GetFunc().GetObjName() != "starcount" {
			continue
		}
		join := query.Nodes[node.Children[0]]
		if join.NodeType == plan.Node_JOIN && join.JoinType == plan.Node_INNER {
			found = true
			require.True(t, join.EmitCompressedRowCount)
			require.Equal(t, int64(1), node.AggList[0].GetF().Args[0].GetLit().GetI64Val())
		}
	}
	require.True(t, found, "the SQL query must reach the compressed INNER starcount shape: %s", query.String())
}
