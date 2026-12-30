// Copyright 2024 Matrix Origin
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
	"math"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	executortest "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type fixedProcessCompilerContext struct {
	*MockCompilerContext
	proc *process.Process
}

func TestAggFilterPushdownKeepsColumnFreePredicatesOnGlobalAggregate(t *testing.T) {
	// A set branch may supply a literal for the column used by an outer filter.
	// Neither FALSE nor UNKNOWN can eliminate the result by filtering the input.
	for _, filter := range []*plan.Expr{
		makePlan2BoolConstExprWithType(false),
		makeTypedNull(plan.Type{Id: int32(types.T_bool)}),
	} {
		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
		scan := &plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{builder.genNewBindTag()}}
		agg := &plan.Node{
			NodeType:    plan.Node_AGG,
			Children:    []int32{0},
			BindingTags: []int32{builder.genNewBindTag(), builder.genNewBindTag()},
		}
		builder.qry.Nodes = []*plan.Node{scan, agg}

		_, residual := builder.pushdownFilters(1, []*plan.Expr{filter}, false)
		require.Empty(t, residual)
		require.Empty(t, scan.FilterList)
		require.Equal(t, []*plan.Expr{filter}, agg.FilterList)
	}
}

func TestSetFilterPushdownKeepsVolatilePredicateAboveSet(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	leftScan, rightScan := builder.genNewBindTag(), builder.genNewBindTag()
	leftTag, rightTag, setTag, outerTag := builder.genNewBindTag(), builder.genNewBindTag(), builder.genNewBindTag(), builder.genNewBindTag()
	intType := Type{Id: int32(types.T_int64)}
	builder.qry.Nodes = []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{leftScan}},
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{rightScan}},
		{NodeType: plan.Node_PROJECT, BindingTags: []int32{leftTag}, Children: []int32{0}, ProjectList: []*plan.Expr{GetColExpr(intType, leftScan, 0)}},
		{NodeType: plan.Node_PROJECT, BindingTags: []int32{rightTag}, Children: []int32{1}, ProjectList: []*plan.Expr{GetColExpr(intType, rightScan, 0)}},
		{NodeType: plan.Node_UNION, BindingTags: []int32{setTag}, Children: []int32{2, 3}, ProjectList: []*plan.Expr{GetColExpr(intType, leftTag, 0)}},
	}
	col := GetColExpr(intType, setTag, 0)
	stable, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), ">", []*plan.Expr{col, makePlan2Int64ConstExprWithType(1)})
	require.NoError(t, err)
	rand, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "rand", nil)
	require.NoError(t, err)
	volatile, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), ">", []*plan.Expr{rand, makePlan2Float64ConstExprWithType(0.5)})
	require.NoError(t, err)
	randomBytes, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "random_bytes", []*plan.Expr{col})
	require.NoError(t, err)
	randomFilter, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnotnull", []*plan.Expr{randomBytes})
	require.NoError(t, err)
	outer := GetColExpr(Type{Id: int32(types.T_bool)}, outerTag, 0)

	root, remaining := builder.pushdownFilters(4, []*plan.Expr{stable, volatile, randomFilter, outer}, false)
	require.EqualValues(t, 4, root)
	require.Equal(t, []*plan.Expr{volatile, randomFilter, outer}, remaining)
	require.Len(t, builder.qry.Nodes[0].FilterList, 1)
	require.Len(t, builder.qry.Nodes[1].FilterList, 1)
	require.True(t, containsOnlyTags(builder.qry.Nodes[0].FilterList[0], map[int32]bool{leftScan: true}))
	require.True(t, containsOnlyTags(builder.qry.Nodes[1].FilterList[0], map[int32]bool{rightScan: true}))
}

func TestFilterDoesNotCrossOffsetWithoutLimit(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	tag := builder.genNewBindTag()
	col := GetColExpr(Type{Id: int32(types.T_int64)}, tag, 0)
	builder.qry.Nodes = []*plan.Node{{
		NodeType:    plan.Node_TABLE_SCAN,
		BindingTags: []int32{tag},
		Offset:      makePlan2Int64ConstExprWithType(1),
	}}
	filter, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), ">", []*plan.Expr{col, makePlan2Int64ConstExprWithType(1)})
	require.NoError(t, err)
	root, remaining := builder.pushdownFilters(0, []*plan.Expr{filter}, false)
	require.Zero(t, root)
	require.Equal(t, []*plan.Expr{filter}, remaining)
	require.Empty(t, builder.qry.Nodes[0].FilterList)
}

func (c *fixedProcessCompilerContext) GetProcess() *process.Process {
	return c.proc
}

func TestDMLRowFilterKeepsFinalImage(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_UPDATE, NewMockCompilerContext(true), false, false)
	tag := builder.genNewBindTag()
	builder.qry.Nodes = []*plan.Node{{
		NodeType:    plan.Node_TABLE_SCAN,
		BindingTags: []int32{tag},
		Stats:       &plan.Stats{Outcnt: 100},
	}}
	check := GetColExpr(Type{Id: int32(types.T_bool)}, tag, 0)
	id := builder.appendRowBoundFilter(nil, 0, []*plan.Expr{check}, nil)
	parent := makePlan2BoolConstExprWithType(false)

	require.Equal(t, float64(100), builder.qry.Nodes[id].Stats.Outcnt)
	root, residual := builder.pushdownFilters(id, []*plan.Expr{parent}, false)
	require.Equal(t, id, root)
	require.Equal(t, []*plan.Expr{check}, builder.qry.Nodes[id].FilterList)
	require.Equal(t, []*plan.Expr{parent}, residual)
	require.Empty(t, builder.qry.Nodes[0].FilterList)
}

func setupLeftJoinBase(t *testing.T) (*MockCompilerContext, *QueryBuilder, *plan.Expr, *plan.Expr, *plan.Expr) {
	t.Helper()

	ctx := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	leftTag := builder.GenNewBindTag()
	rightTag := builder.GenNewBindTag()

	intType := Type{Id: int32(types.T_int64)}

	leftIDCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: leftTag,
				ColPos: 0,
			},
		},
	}
	rightIDCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: rightTag,
				ColPos: 0,
			},
		},
	}
	leftSpaceCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: leftTag,
				ColPos: 1,
			},
		},
	}

	onExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftIDCol), DeepCopyExpr(rightIDCol),
	})
	require.NoError(t, err)

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{leftTag},
			ProjectList: []*plan.Expr{
				DeepCopyExpr(leftIDCol),
				DeepCopyExpr(leftSpaceCol),
			},
		},
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{rightTag},
			ProjectList: []*plan.Expr{
				DeepCopyExpr(rightIDCol),
			},
		},
		{
			NodeType: plan.Node_JOIN,
			JoinType: plan.Node_LEFT,
			Children: []int32{0, 1},
			OnList:   []*plan.Expr{onExpr},
			ProjectList: []*plan.Expr{
				DeepCopyExpr(leftIDCol),
				DeepCopyExpr(leftSpaceCol),
				DeepCopyExpr(rightIDCol),
			},
		},
	}

	return ctx, builder, leftIDCol, rightIDCol, leftSpaceCol
}

// Count entries, not elapsed time or process-wide allocations: even a short
// chain detects repeated empty deduction passes without exhausting CI memory.
func pushdownFilterVisitCount(builder *QueryBuilder) int {
	visits := 0
	for _, entry := range builder.optimizationHistory {
		if strings.HasPrefix(entry, "pushdownFilters:before (") {
			visits++
		}
	}
	return visits
}

func TestGroupingKeyFilterEvaluation(t *testing.T) {
	for _, tc := range []struct {
		key, predicate string
		push           bool
	}{
		{"rand()", "x < 0.5", false},
		{"rand()", "k = 2", true},
		{"rand()", "k = 2 and x < 0.5", true},
		{"rand()", "k = 2 or x < 0.5", false},
		{"now()", "k = 2", true},
		{"lastval()", "k = 2", false},
		{"cast(nextval('s') as signed)", "x <= 2", false},
		{"cast(nextval('s') as signed)", "k = 2", false},
		{"abs(n_regionkey)", "k = 2", true},
		{"abs(n_regionkey)", "x = cast(currval('s') as signed)", false},
		{"abs(n_regionkey)", "cast(nextval('s') as signed) <= 2", false},
	} {
		t.Run(tc.key+"/"+tc.predicate, func(t *testing.T) {
			q, err := runOneStmt(NewMockOptimizer(true), t, "select k,x from (select distinct n_regionkey k, "+
				tc.key+" x from nation) d where "+tc.predicate)
			require.NoError(t, err)
			query := q.GetQuery()
			scan := onlyTableScanBelow(t, query, query.Nodes[query.Steps[0]])
			require.Equal(t, tc.push, len(scan.FilterList) != 0)
		})
	}
}

func TestPrimaryKeyGroupingMustEvaluateKeys(t *testing.T) {
	for _, tc := range []struct {
		key, suffix, aggregate, predicate string
		group, publish                    bool
	}{
		{"n_nationkey", "", "count(*)", "k = 2", false, false},
		{"n_nationkey", " limit 1", "count(*)", "k = 2", true, false},
		{"n_regionkey", "", "count(*)", "k = 2", true, false},
		{"n_nationkey", "", "count(*)", "x = currval('s')", false, true},
		{"n_nationkey", "", "max(if(x = lastval(), k, 0))", "k = 2", false, true},
	} {
		stmt := "select " + tc.aggregate + " from (select distinct " + tc.key + " k, nextval('s') x from nation" + tc.suffix + ") d where " + tc.predicate
		p, err := runOneStmt(NewMockOptimizer(true), t, stmt)
		require.NoError(t, err)
		q := p.GetQuery()
		n := q.Nodes[q.Steps[0]]
		evaluations := 0
		for {
			if containsFilterFunction(n.ProjectList, "nextval") || containsFilterFunction(n.GroupBy, "nextval") {
				evaluations++
				require.Equal(t, tc.publish, n.ExtraOptions == SequencePublication, stmt)
				require.Equal(t, tc.group, n.NodeType == plan.Node_AGG, stmt)
			}
			if len(n.Children) == 0 {
				break
			}
			n = q.Nodes[n.Children[0]]
		}
		require.Equal(t, 1, evaluations, stmt)
		require.Empty(t, n.FilterList, stmt)
	}
}

func TestPushdownFiltersSkipsEmptyDeduction(t *testing.T) {
	for _, joinType := range []plan.Node_JoinType{
		plan.Node_INNER, plan.Node_SEMI, plan.Node_RIGHT,
		plan.Node_ANTI, plan.Node_LEFT, plan.Node_SINGLE,
	} {
		for _, chainSide := range []int{0, 1} {
			for _, tables := range []int{4, 8} {
				t.Run(fmt.Sprintf("%s/chainSide=%d/tables=%d", joinType, chainSide, tables), func(t *testing.T) {
					builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
					for i := 0; i < tables; i++ {
						builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
							NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{int32(i)},
							Stats: &plan.Stats{Outcnt: 2},
						})
					}
					root := int32(0)
					for i := 1; i < tables; i++ {
						children := []int32{root, int32(i)}
						if chainSide == 1 {
							children[0], children[1] = children[1], children[0]
						}
						builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
							NodeType: plan.Node_JOIN, JoinType: joinType,
							Children: children, Stats: &plan.Stats{Outcnt: 2},
						})
						root = int32(len(builder.qry.Nodes) - 1)
					}

					newRoot, remaining := builder.pushdownFilters(root, nil, false)
					require.Equal(t, root, newRoot)
					require.Empty(t, remaining)
					require.Len(t, builder.qry.Nodes, 2*tables-1)
					require.Equal(t, len(builder.qry.Nodes), pushdownFilterVisitCount(builder),
						"without deduced predicates each node must be visited exactly once")
					for _, node := range builder.qry.Nodes {
						require.Empty(t, node.FilterList)
						if node.NodeType == plan.Node_JOIN {
							require.Equal(t, joinType, node.JoinType)
						}
					}
				})
			}
		}
	}
}

func TestPushdownFiltersPreservesNonemptyDeduction(t *testing.T) {
	for _, tc := range []struct {
		name     string
		joinType plan.Node_JoinType
		fromLeft bool
		inOnList bool
	}{
		{"inner-left-to-right", plan.Node_INNER, true, false},
		{"inner-right-to-left", plan.Node_INNER, false, false},
		{"semi-left-to-right", plan.Node_SEMI, true, false},
		{"semi-right-to-left", plan.Node_SEMI, false, true},
		{"anti-right-to-left", plan.Node_ANTI, false, true},
		{"left-left-to-right", plan.Node_LEFT, true, false},
		{"single-left-to-right", plan.Node_SINGLE, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, builder, leftCol, rightCol, _ := setupLeftJoinBase(t)
			builder.qry.Nodes[2].JoinType = tc.joinType
			col := rightCol
			if tc.fromLeft {
				col = leftCol
			}
			filter, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
				DeepCopyExpr(col), MakePlan2Int64ConstExprWithType(7),
			})
			require.NoError(t, err)
			filters := []*plan.Expr{filter}
			if tc.inOnList {
				builder.qry.Nodes[2].OnList = append(builder.qry.Nodes[2].OnList, filter)
				filters = nil
			}

			root, remaining := builder.pushdownFilters(2, filters, false)
			require.Equal(t, int32(2), root)
			require.Empty(t, remaining)
			require.Equal(t, tc.joinType, builder.qry.Nodes[root].JoinType)
			for i, expectedCol := range []*plan.Expr{leftCol, rightCol} {
				require.Len(t, builder.qry.Nodes[i].FilterList, 1)
				pred := builder.qry.Nodes[i].FilterList[0].GetF()
				require.NotNil(t, pred)
				require.Equal(t, "=", pred.Func.ObjName)
				require.Len(t, pred.Args, 2)
				require.Equal(t, expectedCol.GetCol(), pred.Args[0].GetCol())
				require.NotNil(t, pred.Args[1].GetLit())
				require.Equal(t, int64(7), pred.Args[1].GetLit().GetI64Val())
			}
		})
	}
}

func TestPrepareJoinChain(t *testing.T) {
	const tables = 8
	var sql strings.Builder
	sql.WriteString("prepare join_chain from 'select n1.n_name from nation n1")
	for i := 2; i <= tables; i++ {
		fmt.Fprintf(&sql, " join nation n%d on n%d.n_nationkey = n%d.n_nationkey", i, i-1, i)
	}
	sql.WriteString(" where n1.n_nationkey = 1'")

	ctx := NewMockCompilerContext(true)
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := process.NewTopProcess(ctx.GetContext(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(proc.Free)
	ctx.GetProcessFunc = func() *process.Process { return proc }
	proc.SetResolveVariableFunc(ctx.ResolveVariable)
	stmt, err := mysql.ParseOne(ctx.GetContext(), sql.String(), 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	prepared := p.GetDcl().GetPrepare()
	require.NotNil(t, prepared)
	require.True(t, prepared.Plan.IsPrepare)
	query := prepared.Plan.GetQuery()
	require.NotNil(t, query)
	require.Len(t, query.Steps, 1)
	require.Equal(t, []string{"n_name"}, query.Headings)
	scans, joins, filteredScans := 0, 0, 0
	var visit func(int32)
	visit = func(id int32) {
		node := query.Nodes[id]
		if node.NodeType == plan.Node_TABLE_SCAN {
			scans++
			require.Equal(t, "nation", node.TableDef.Name)
			if len(node.FilterList) > 0 {
				filteredScans++
			}
		}
		if node.NodeType == plan.Node_JOIN {
			joins++
			require.Equal(t, plan.Node_INNER, node.JoinType)
		}
		for _, child := range node.Children {
			visit(child)
		}
	}
	visit(query.Steps[0])
	require.Equal(t, tables, scans)
	require.Equal(t, tables-1, joins)
	require.Positive(t, filteredScans)
}

func TestLeftJoinOrFilterKeepsLeftJoin(t *testing.T) {
	ctx, builder, leftIDCol, rightIDCol, leftSpaceCol := setupLeftJoinBase(t)

	isNotNullExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnotnull", []*plan.Expr{
		DeepCopyExpr(rightIDCol),
	})
	require.NoError(t, err)

	constExpr := &plan.Expr{
		Typ: leftIDCol.Typ,
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_I64Val{I64Val: 11},
			},
		},
	}
	eqExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftSpaceCol),
		constExpr,
	})
	require.NoError(t, err)

	filterExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*plan.Expr{
		isNotNullExpr,
		eqExpr,
	})
	require.NoError(t, err)

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterExpr}, false)
	require.Equal(t, plan.Node_LEFT, builder.qry.Nodes[nodeID].JoinType, "left join should not be rewritten to inner join")
	require.Len(t, cantPushdown, 1)

	require.Equal(t, int32(types.T_bool), filterExpr.Typ.Id)
}

func TestLeftJoinOrFilterWithConstKeepsLeftJoin(t *testing.T) {
	ctx, builder, leftIDCol, rightIDCol, leftSpaceCol := setupLeftJoinBase(t)

	rightConst := &plan.Expr{
		Typ: rightIDCol.Typ,
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_I64Val{I64Val: 5},
			},
		},
	}
	rightEqConst, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(rightIDCol),
		rightConst,
	})
	require.NoError(t, err)

	leftConst := &plan.Expr{
		Typ: leftIDCol.Typ,
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{
				Value: &plan.Literal_I64Val{I64Val: 11},
			},
		},
	}
	leftEqConst, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftSpaceCol),
		leftConst,
	})
	require.NoError(t, err)

	filterExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*plan.Expr{
		rightEqConst,
		leftEqConst,
	})
	require.NoError(t, err)

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterExpr}, false)
	require.Equal(t, plan.Node_LEFT, builder.qry.Nodes[nodeID].JoinType)
	require.Len(t, cantPushdown, 1)
}

func TestLeftJoinOrFilterWithAndKeepsLeftJoin(t *testing.T) {
	ctx, builder, leftIDCol, rightIDCol, leftSpaceCol := setupLeftJoinBase(t)

	isNotNullExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnotnull", []*plan.Expr{
		DeepCopyExpr(rightIDCol),
	})
	require.NoError(t, err)

	leftEquals11, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftSpaceCol),
		{
			Typ: leftIDCol.Typ,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_I64Val{I64Val: 11},
				},
			},
		},
	})
	require.NoError(t, err)

	orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*plan.Expr{
		isNotNullExpr,
		leftEquals11,
	})
	require.NoError(t, err)

	leftEquals12, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftSpaceCol),
		{
			Typ: leftIDCol.Typ,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_I64Val{I64Val: 12},
				},
			},
		},
	})
	require.NoError(t, err)

	filterExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*plan.Expr{
		orExpr,
		leftEquals12,
	})
	require.NoError(t, err)

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterExpr}, false)
	require.Equal(t, plan.Node_LEFT, builder.qry.Nodes[nodeID].JoinType)
	require.Len(t, cantPushdown, 1)
}

func TestQueryPublicationLeftJoinNullRejection(t *testing.T) {
	for _, entry := range []string{"pushdown", "decorrelation"} {
		t.Run(entry, func(t *testing.T) {
			for _, tc := range []struct {
				name        string
				publication bool
				partial     bool
				wantJoin    plan.Node_JoinType
			}{
				{"publication with partial predicate", true, true, plan.Node_LEFT},
				{"publication with total predicate", true, false, plan.Node_INNER},
				{"ordinary join with partial predicate", false, true, plan.Node_INNER},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx, builder, leftCol, rightCol, _ := setupLeftJoinBase(t)
					join := builder.qry.Nodes[2]

					leftScan := builder.qry.Nodes[0]
					scanTag := builder.genNewBindTag()
					leftScan.BindingTags[0] = scanTag
					for _, col := range leftScan.ProjectList {
						col.GetCol().RelPos = scanTag
					}
					outputTag := leftCol.GetCol().RelPos
					join.Children[0] = int32(len(builder.qry.Nodes))
					builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
						NodeType: plan.Node_PROJECT, Children: []int32{0},
						BindingTags: []int32{outputTag}, ProjectList: DeepCopyExprList(leftScan.ProjectList),
					})
					if tc.publication {
						builder.queryPublicationBoundaries = map[int32]queryPublicationBoundary{outputTag: {total: true}}
					}

					value := rightCol
					if tc.partial {
						var err error
						value, err = BindFuncExprImplByPlanExpr(ctx.GetContext(), "+", []*plan.Expr{rightCol, makePlan2Int64ConstExprWithType(1)})
						require.NoError(t, err)
					}
					filter, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnotnull", []*plan.Expr{value})
					require.NoError(t, err)
					require.Equal(t, !tc.partial, queryPublicationExprIsTotal(filter))

					if entry == "pushdown" {
						filters := []*plan.Expr{filter}
						var wantRemaining []*plan.Expr
						if tc.wantJoin == plan.Node_LEFT {
							wantRemaining = append(wantRemaining, filter)
						}
						if tc.publication {
							random, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "rand", nil)
							require.NoError(t, err)
							volatile, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), ">", []*plan.Expr{rightCol, random})
							require.NoError(t, err)
							require.True(t, evaluationCountMatters(volatile))
							filters = append(filters, volatile)
							wantRemaining = append(wantRemaining, volatile)
						}
						_, remaining := builder.pushdownFilters(2, filters, false)
						require.Equal(t, wantRemaining, remaining)
						require.Len(t, join.OnList, 1)
					} else {
						outer := &plan.Expr{
							Typ:  rightCol.Typ,
							Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: builder.genNewBindTag(), Depth: 1}},
						}
						correlated, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{rightCol, outer})
						require.NoError(t, err)
						join.Children[1] = int32(len(builder.qry.Nodes))
						root := join.Children[1] + 1
						builder.qry.Nodes = append(builder.qry.Nodes,
							&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{1}, FilterList: []*plan.Expr{correlated}},
							&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{2}, FilterList: []*plan.Expr{filter}},
						)
						_, pulled, err := builder.pullupCorrelatedPredicates(root, nil, plan.SubqueryRef_EXISTS, true, predicatePullup{byteKeyBoundary: -1, preserveBoundary: -1})
						if tc.wantJoin == plan.Node_LEFT {
							require.ErrorContains(t, err, "correlated predicate below a null-extending join")
						} else {
							require.NoError(t, err)
							require.Equal(t, []*plan.Expr{correlated}, pulled)
						}
					}
					require.Equal(t, tc.wantJoin, join.JoinType)
				})
			}
		})
	}
}

func TestLeftJoinEliminationPreservesEffects(t *testing.T) {
	for _, tc := range []struct {
		predicate string
		joins     int
	}{
		{"r.o_orderkey > 0", 0},
		{"rand() < 0.5", 0},
		{"cast(nextval('s') as signed) < 0", 1},
		{"rand() < cast(nextval('s') as signed)", 1},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false), t,
				"select l.o_orderkey from tpch.orders l left join tpch.orders r "+
					"on l.o_orderkey=r.o_orderkey and "+tc.predicate)
			require.NoError(t, err)
			require.Equal(t, tc.joins, countReachableNodeType(p.GetQuery(), plan.Node_JOIN))
		})
	}
}

func TestJoinKeyEvaluationScope(t *testing.T) {
	for _, tc := range []struct {
		key     string
		perPair bool
	}{
		{"o.o_orderkey + @delta = n.n_nationkey", false},
		{"concat(database(), o.o_clerk) = n.n_name", false},
		{"concat(user(), o.o_clerk) = n.n_name", false},
		{"datediff(o.o_orderdate, '2000-01-01') = n.n_nationkey", false},
		{"inet_aton(o.o_clerk) = n.n_nationkey", false},
		{"convert(o.o_clerk using binary) = convert(n.n_name using BINARY)", false},
		{"convert(convert(o.o_clerk using utf8mb3) using binary) = convert(n.n_name using binary)", true},
		{"convert(o.o_clerk using utf8mb3) = n.n_name", true},
		{"char(o.o_orderkey using utf8mb3) = n.n_name", true},
		{"unix_timestamp(o.o_orderdate) = n.n_nationkey", false},
		{"o.o_orderkey + unix_timestamp() = n.n_nationkey", true},
		{"o.o_orderkey + rand() = n.n_nationkey", true},
		{"o.o_orderkey + cast(nextval('s') as signed) = n.n_nationkey", true},
	} {
		t.Run(tc.key, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false), t,
				"select count(*) from tpch.orders o join tpch.nation n on "+tc.key)
			require.NoError(t, err)
			q := p.GetQuery()
			node := q.Nodes[q.Steps[0]]
			var filters []*plan.Expr
			for len(node.Children) == 1 {
				filters = append(filters, node.FilterList...)
				node = q.Nodes[node.Children[0]]
			}
			require.Equal(t, plan.Node_JOIN, node.NodeType)
			if tc.perPair {
				require.Empty(t, node.OnList)
				require.Len(t, filters, 1)
			} else {
				require.Empty(t, filters)
				require.Len(t, node.OnList, 1, "a stable equality must remain a join key")
			}
		})
	}
}

func TestJoinPushdownRetainsListJoinCondition(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	leftTag, rightTag := builder.genNewBindTag(), builder.genNewBindTag()
	col := func(tag int32) *plan.Expr {
		return &plan.Expr{Typ: Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag}}}
	}
	filter := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "in"},
		Args: []*plan.Expr{col(leftTag), {Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
			col(rightTag), makePlan2Int64ConstExprWithType(1),
		}}}}},
	}}}
	builder.qry.Nodes = []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{leftTag}, Stats: &plan.Stats{Outcnt: 10}},
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{rightTag}, Stats: &plan.Stats{Outcnt: 10}},
		{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}},
	}

	_, remaining := builder.pushdownFilters(2, []*plan.Expr{filter}, false)
	require.Empty(t, remaining)
	require.Equal(t, []*plan.Expr{filter}, builder.qry.Nodes[2].OnList)
	require.Empty(t, builder.qry.Nodes[0].FilterList)
	require.Empty(t, builder.qry.Nodes[1].FilterList)
}

func TestJoinOrderPushdownKeepsOuterScopeFilterAtJoin(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()
	outerTag := builder.genNewBindTag()
	intType := Type{Id: int32(types.T_int64)}

	leftCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: leftTag, ColPos: 0},
		},
	}
	rightCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: rightTag, ColPos: 0},
		},
	}
	outerCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: outerTag, ColPos: 0},
		},
	}
	filterExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftCol),
		DeepCopyExpr(outerCol),
	})
	require.NoError(t, err)

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{leftTag},
			ProjectList: []*plan.Expr{DeepCopyExpr(leftCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{rightTag},
			ProjectList: []*plan.Expr{DeepCopyExpr(rightCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
		{
			NodeType:    plan.Node_JOIN,
			JoinType:    plan.Node_INNER,
			Children:    []int32{0, 1},
			ProjectList: []*plan.Expr{DeepCopyExpr(leftCol), DeepCopyExpr(rightCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
	}

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterExpr}, true)
	require.Equal(t, int32(2), nodeID)
	require.Empty(t, cantPushdown)
	require.Empty(t, builder.qry.Nodes[0].FilterList)
	require.Empty(t, builder.qry.Nodes[1].FilterList)
	require.Len(t, builder.qry.Nodes[2].OnList, 1)
	require.Same(t, filterExpr, builder.qry.Nodes[2].OnList[0])
}

func TestJoinOrderPushdownKeepsOuterScopeFilterAtJoinWithExistingOnList(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()
	outerTag := builder.genNewBindTag()
	intType := Type{Id: int32(types.T_int64)}

	leftCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: leftTag, ColPos: 0},
		},
	}
	rightCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: rightTag, ColPos: 0},
		},
	}
	outerCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: outerTag, ColPos: 0},
		},
	}
	onExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftCol),
		DeepCopyExpr(rightCol),
	})
	require.NoError(t, err)
	filterExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(leftCol),
		DeepCopyExpr(outerCol),
	})
	require.NoError(t, err)

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{leftTag},
			ProjectList: []*plan.Expr{DeepCopyExpr(leftCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{rightTag},
			ProjectList: []*plan.Expr{DeepCopyExpr(rightCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
		{
			NodeType:    plan.Node_JOIN,
			JoinType:    plan.Node_INNER,
			Children:    []int32{0, 1},
			OnList:      []*plan.Expr{onExpr},
			ProjectList: []*plan.Expr{DeepCopyExpr(leftCol), DeepCopyExpr(rightCol)},
			Stats:       &plan.Stats{Outcnt: 10},
		},
	}

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterExpr}, true)
	require.Equal(t, int32(2), nodeID)
	require.Len(t, cantPushdown, 1)
	require.Same(t, filterExpr, cantPushdown[0])
	require.Empty(t, builder.qry.Nodes[0].FilterList)
	require.Empty(t, builder.qry.Nodes[1].FilterList)
	require.Len(t, builder.qry.Nodes[2].OnList, 1)
	require.Same(t, onExpr, builder.qry.Nodes[2].OnList[0])
}

func TestJoinOrderPushdownDetectsOuterScopeTagInsideExprList(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()
	outerTag := builder.genNewBindTag()
	intType := Type{Id: int32(types.T_int64)}

	leftCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: leftTag, ColPos: 0},
		},
	}
	outerCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: outerTag, ColPos: 0},
		},
	}
	filterExpr := &plan.Expr{
		Typ: Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "="},
			Args: []*plan.Expr{
				DeepCopyExpr(leftCol),
				{
					Typ: intType,
					Expr: &plan.Expr_List{List: &plan.ExprList{
						List: []*plan.Expr{DeepCopyExpr(outerCol)},
					}},
				},
			},
		}},
	}

	leftTags := map[int32]bool{leftTag: true}
	rightTags := map[int32]bool{rightTag: true}

	require.Equal(t, int8(JoinSideLeft|JoinSideOuter), getJoinSideWithOuterScope(filterExpr, leftTags, rightTags, 0))
	require.False(t, containsOnlyTags(filterExpr, leftTags))
}

func TestWindowFilterPushesDownToOwningWindowNode(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	baseTag := builder.GenNewBindTag()
	windowTag := builder.GenNewBindTag()
	intType := Type{Id: int32(types.T_int64)}

	baseCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: baseTag,
				ColPos: 0,
			},
		},
	}
	prevWindowCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: windowTag,
				ColPos: 0,
			},
		},
	}
	currentWindowCol := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: windowTag,
				ColPos: 1,
			},
		},
	}

	filterOnPrevWindow, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(prevWindowCol),
		{
			Typ: intType,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_I64Val{I64Val: 1},
				},
			},
		},
	})
	require.NoError(t, err)

	filterOnCurrentWindow, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(currentWindowCol),
		{
			Typ: intType,
			Expr: &plan.Expr_Lit{
				Lit: &plan.Literal{
					Value: &plan.Literal_I64Val{I64Val: 1},
				},
			},
		},
	})
	require.NoError(t, err)

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{baseTag},
			ProjectList: []*plan.Expr{DeepCopyExpr(baseCol)},
		},
		{
			NodeType:    plan.Node_WINDOW,
			Children:    []int32{0},
			WindowIdx:   0,
			BindingTags: []int32{windowTag},
			WinSpecList: []*plan.Expr{DeepCopyExpr(prevWindowCol)},
		},
		{
			NodeType:    plan.Node_WINDOW,
			Children:    []int32{1},
			WindowIdx:   1,
			BindingTags: []int32{windowTag},
			WinSpecList: []*plan.Expr{DeepCopyExpr(currentWindowCol)},
		},
	}

	nodeID, cantPushdown := builder.pushdownFilters(2, []*plan.Expr{filterOnPrevWindow, filterOnCurrentWindow}, false)
	require.Equal(t, int32(2), nodeID)
	require.Empty(t, cantPushdown)
	require.Len(t, builder.qry.Nodes[2].FilterList, 2)
	require.Empty(t, builder.qry.Nodes[1].FilterList)
	require.Same(t, filterOnPrevWindow, builder.qry.Nodes[2].FilterList[0])
	require.Same(t, filterOnCurrentWindow, builder.qry.Nodes[2].FilterList[1])
}

// TestWindowNonPartitionFilterNotPushedDown verifies that a filter on a
// non-partition-by column is NOT pushed below the WINDOW node (issue #24020).
func TestWindowNonPartitionFilterNotPushedDown(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)

	baseTag := builder.GenNewBindTag()
	windowTag := builder.GenNewBindTag()
	intType := Type{Id: int32(types.T_int64)}

	// col-a: partition-by column
	colA := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: baseTag, ColPos: 0},
		},
	}
	// col-b: non-partition-by column
	colB := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{RelPos: baseTag, ColPos: 1},
		},
	}

	winExpr := &plan.Expr{
		Typ: intType,
		Expr: &plan.Expr_W{
			W: &plan.WindowSpec{
				WindowFunc:  &plan.Expr{Typ: intType},
				PartitionBy: []*plan.Expr{DeepCopyExpr(colA)},
			},
		},
	}

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{baseTag},
		},
		{
			NodeType:    plan.Node_WINDOW,
			Children:    []int32{0},
			BindingTags: []int32{windowTag},
			WinSpecList: []*plan.Expr{winExpr},
		},
	}

	// Filter on non-partition-by column — must NOT be pushed down.
	filterOnB, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(colB),
		{Typ: intType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}}},
	})
	require.NoError(t, err)

	// Filter on partition-by column — safe to push down.
	filterOnA, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{
		DeepCopyExpr(colA),
		{Typ: intType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 42}}}},
	})
	require.NoError(t, err)

	nodeID, cantPushdown := builder.pushdownFilters(1, []*plan.Expr{filterOnB, filterOnA}, false)
	require.Equal(t, int32(1), nodeID)
	// filterOnB must come back as cantPushdown (not pushed below window).
	require.Len(t, cantPushdown, 1)
	require.Same(t, filterOnB, cantPushdown[0])
	// filterOnA (partition-by col) should have been pushed to the child.
	require.Empty(t, builder.qry.Nodes[1].FilterList)
}

func TestFunctionScanDoesNotDropMixedTagFilter(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	childTag := builder.GenNewBindTag()
	functionTag := builder.GenNewBindTag()
	intType := Type{Id: int32(types.T_int64)}
	childCol := GetColExpr(intType, childTag, 0)
	functionCol := GetColExpr(intType, functionTag, 0)
	filter, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*plan.Expr{childCol, functionCol})
	require.NoError(t, err)

	builder.qry.Nodes = []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{childTag}},
		{NodeType: plan.Node_FUNCTION_SCAN, BindingTags: []int32{functionTag}, Children: []int32{0}},
	}

	_, cantPushdown := builder.pushdownFilters(1, []*plan.Expr{filter}, false)
	require.Len(t, cantPushdown, 1)
	require.True(t, exprStructuralEqual(filter, cantPushdown[0]))
	require.Empty(t, builder.qry.Nodes[0].FilterList)
	require.Empty(t, builder.qry.Nodes[1].FilterList)
}

func TestPushdownKeepsVolatileProjectBoundary(t *testing.T) {
	for _, tc := range []struct {
		name     string
		function string
		volatile bool
	}{
		{name: "column"},
		{name: "uuid", function: "uuid", volatile: true},
		{name: "random bytes", function: "random_bytes", volatile: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(true)
			builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
			scanTag, projectTag := builder.GenNewBindTag(), builder.GenNewBindTag()
			expr := GetColExpr(Type{Id: int32(types.T_int64)}, scanTag, 0)
			if tc.function != "" {
				var err error
				var args []*plan.Expr
				if tc.function == "random_bytes" {
					args = []*plan.Expr{expr}
				}
				expr, err = BindFuncExprImplByPlanExpr(ctx.GetContext(), tc.function, args)
				require.NoError(t, err)
			}
			filter, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnotnull", []*plan.Expr{GetColExpr(expr.Typ, projectTag, 0)})
			require.NoError(t, err)
			builder.qry.Nodes = []*plan.Node{
				{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{scanTag}},
				{NodeType: plan.Node_PROJECT, BindingTags: []int32{projectTag}, Children: []int32{0}, ProjectList: []*plan.Expr{expr}},
			}
			_, remaining := builder.pushdownFilters(1, []*plan.Expr{filter}, false)
			if tc.volatile {
				require.Equal(t, []*plan.Expr{filter}, remaining)
				require.Empty(t, builder.qry.Nodes[0].FilterList)
			} else {
				require.Empty(t, remaining)
				require.Len(t, builder.qry.Nodes[0].FilterList, 1)
			}
		})
	}
}

func makeVectorTopPushdownBuilder(limit uint64) (*QueryBuilder, *plan.Node, *plan.Node) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	scanTag := builder.GenNewBindTag()

	vectorCol := &plan.Expr{
		Typ: Type{Id: int32(types.T_array_float32), Width: 2},
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: scanTag,
				ColPos: 1,
			},
		},
	}
	orderExpr := &plan.Expr{
		Typ: Type{Id: int32(types.T_float64), NotNullable: true},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &ObjectRef{ObjName: metric.DistFn_L2Distance},
				Args: []*plan.Expr{
					DeepCopyExpr(vectorCol),
					MakePlan2Vecf32ConstExprWithType("[0,0]", 2),
				},
			},
		},
	}

	builder.qry.Nodes = []*plan.Node{
		{
			NodeType:    plan.Node_TABLE_SCAN,
			BindingTags: []int32{scanTag},
			TableDef:    &plan.TableDef{TableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
			Stats:       &plan.Stats{BlockNum: 2},
		},
		{
			NodeType:    plan.Node_PROJECT,
			Children:    []int32{0},
			ProjectList: []*plan.Expr{orderExpr},
		},
		{
			NodeType: plan.Node_SORT,
			Children: []int32{1},
			OrderBy: []*plan.OrderBySpec{
				{
					Expr: &plan.Expr{
						Typ: Type{Id: int32(types.T_float64), NotNullable: true},
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{ColPos: 0},
						},
					},
				},
			},
			Limit: MakePlan2Uint64ConstExprWithType(limit),
		},
	}

	return builder, builder.qry.Nodes[0], builder.qry.Nodes[1]
}

func TestPushdownVectorIndexTopToTableScanSkipsOverflowLimit(t *testing.T) {
	builder, scanNode, projNode := makeVectorTopPushdownBuilder(maxVectorIndexTopPushdownLimit + 1)

	builder.pushdownVectorIndexTopToTableScan(2)

	require.Nil(t, scanNode.IndexReaderParam)
	require.Nil(t, projNode.ProjectList[0].GetCol())
	require.NotNil(t, projNode.ProjectList[0].GetF())
}

func TestPushdownVectorIndexTopToTableScanKeepsSupportedLimit(t *testing.T) {
	builder, scanNode, projNode := makeVectorTopPushdownBuilder(8)

	builder.pushdownVectorIndexTopToTableScan(2)

	require.NotNil(t, scanNode.IndexReaderParam)
	require.False(t, scanNode.IndexReaderParam.SkipNaN)
	require.Equal(t, uint64(8), scanNode.IndexReaderParam.Limit.GetLit().GetU64Val())
	require.NotNil(t, projNode.ProjectList[0].GetCol())
}

func TestVectorEntriesTopRequiresQualifiedRows(t *testing.T) {
	for _, tc := range []struct {
		name     string
		filters  []string
		wantPush bool
	}{
		{"unfiltered", nil, true},
		{"centroid prefix", []string{"prefix"}, true},
		{"included column only", []string{"business"}, false},
		{"centroid and included column", []string{"prefix", "business"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, scan, project := makeVectorTopPushdownBuilder(2)
			scan.TableDef.Name2ColIndex = map[string]int32{catalog.CPrimaryKeyColName: 0}
			for _, filter := range tc.filters {
				op, pos := "prefix_eq", int32(0)
				if filter == "business" {
					op, pos = "=", 2
				}
				typ := Type{Id: int32(types.T_varchar)}
				col := GetColExpr(typ, scan.BindingTags[0], pos)
				expr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), op, []*plan.Expr{col, makePlan2StringConstExprWithType("key")})
				require.NoError(t, err)
				scan.FilterList = append(scan.FilterList, expr)
			}
			builder.pushdownVectorIndexTopToTableScan(2)
			require.Equal(t, tc.wantPush, scan.GetIndexReaderParam().GetLimit() != nil)
			require.Equal(t, tc.wantPush, project.ProjectList[0].GetCol() != nil)
		})
	}
}

func TestIvfExactRankKeepsPublicPredicate(t *testing.T) {
	builder, scan, project := makeVectorTopPushdownBuilder(2)
	proc := testutil.NewProcess(t)
	proc.Ctx = context.WithValue(proc.Ctx, defines.IvfExactSearch{}, true)
	builder.compCtx = &fixedProcessCompilerContext{MockCompilerContext: NewMockCompilerContext(true), proc: proc}
	column := GetColExpr(Type{Id: int32(types.T_array_float64), Width: 2}, scan.BindingTags[0], 1)
	distance, err := BindFuncExprImplByPlanExpr(proc.Ctx, metric.DistFn_InnerProduct, []*plan.Expr{column, MakePlan2Vecf64ConstExprWithType("[1,0]", 2)})
	require.NoError(t, err)
	predicate, err := BindFuncExprImplByPlanExpr(proc.Ctx, "<", []*plan.Expr{distance, makePlan2Float64ConstExprWithType(0)})
	require.NoError(t, err)
	scan.FilterList = []*plan.Expr{predicate}
	project.ProjectList[0] = distance
	builder.pushdownVectorIndexTopToTableScan(2)
	require.Equal(t, function.EncodeOverloadID(function.IVF_F32_L2_SCORE, 2), project.ProjectList[0].GetF().Func.Obj)
	require.Equal(t, metric.DistFn_InnerProduct, scan.FilterList[0].GetF().Args[0].GetF().Func.ObjName)
	require.Nil(t, scan.GetIndexReaderParam().GetLimit())
}

func TestPushdownVectorIndexTopToTableScanPropagatesExactPkIvfReaderParam(t *testing.T) {
	scanNode := &plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: &plan.TableDef{TableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
	}
	readerParam := &plan.IndexReaderParam{
		Limit:        MakePlan2Uint64ConstExprWithType(10),
		OrigFuncName: metric.DistFn_L2Distance,
		DistRange: &plan.DistRange{
			LowerBoundType: plan.BoundType_INCLUSIVE,
			LowerBound:     MakePlan2Int64ConstExprWithType(7),
		},
		PartitionCnCnt: 2,
		PartitionCnIdx: 1,
	}
	proc := testutil.NewProcess(t)
	proc.Ctx = context.WithValue(proc.Ctx, defines.IvfReaderParam{}, readerParam)
	compilerCtx := &fixedProcessCompilerContext{
		MockCompilerContext: NewMockCompilerContext(true),
		proc:                proc,
	}
	builder := NewQueryBuilder(plan.Query_SELECT, compilerCtx, false, true)
	builder.qry.Nodes = []*plan.Node{scanNode}

	builder.pushdownVectorIndexTopToTableScan(0)

	require.NotNil(t, scanNode.IndexReaderParam)
	require.Nil(t, scanNode.IndexReaderParam.Limit)
	require.Equal(t, metric.DistFn_L2Distance, scanNode.IndexReaderParam.OrigFuncName)
	require.Equal(t, readerParam.DistRange, scanNode.IndexReaderParam.DistRange)
	require.Equal(t, int32(2), scanNode.IndexReaderParam.PartitionCnCnt)
	require.Equal(t, int32(1), scanNode.IndexReaderParam.PartitionCnIdx)
	require.True(t, IsIvfSearchEntriesInternalScan(scanNode))
}

func TestPushdownVectorIndexTopToTableScanSkipsDynamicLimit(t *testing.T) {
	builder, scanNode, projNode := makeVectorTopPushdownBuilder(8)
	builder.qry.Nodes[2].Limit = &plan.Expr{
		Typ:  Type{Id: int32(types.T_uint64)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}

	require.NotPanics(t, func() { builder.pushdownVectorIndexTopToTableScan(2) })
	require.Nil(t, scanNode.IndexReaderParam)
	require.NotNil(t, projNode.ProjectList[0].GetF())
}

func TestPushdownTopThroughLeftJoinSkipsOverflowingCandidateLimit(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
	leftTag := builder.GenNewBindTag()
	left := &plan.Node{NodeType: plan.Node_TABLE_SCAN, NodeId: 0, BindingTags: []int32{leftTag}}
	right := &plan.Node{NodeType: plan.Node_TABLE_SCAN, NodeId: 1}
	join := &plan.Node{NodeType: plan.Node_JOIN, NodeId: 2, JoinType: plan.Node_LEFT, Children: []int32{0, 1}}
	sort := &plan.Node{
		NodeType: plan.Node_SORT,
		NodeId:   3,
		Children: []int32{2},
		OrderBy: []*plan.OrderBySpec{{Expr: &plan.Expr{
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: leftTag, ColPos: 0}},
		}}},
		Limit:  MakePlan2Uint64ConstExprWithType(math.MaxUint64),
		Offset: MakePlan2Uint64ConstExprWithType(1),
	}
	builder.qry.Nodes = []*plan.Node{left, right, join, sort}

	require.NotPanics(t, func() { builder.pushdownTopThroughLeftJoin(3) })
	require.Equal(t, []int32{0, 1}, join.Children)
	require.Len(t, builder.qry.Nodes, 4)
}

func TestIvfCandidateTopKeepsOnlyConservativeBlockPruning(t *testing.T) {
	for _, tc := range []struct {
		function   string
		column     string
		wantNative bool
	}{
		{"prefix_in", catalog.CPrimaryKeyColName, true},
		{"prefix_eq", catalog.CPrimaryKeyColName, true},
		{"prefix_in", "other", false},
		{"=", catalog.CPrimaryKeyColName, false},
	} {
		builder, scan, _ := makeVectorTopPushdownBuilder(101)
		proc := testutil.NewProcess(t)
		proc.Ctx = context.WithValue(proc.Ctx, defines.IvfCandidateSearch{}, true)
		builder.compCtx = &fixedProcessCompilerContext{MockCompilerContext: NewMockCompilerContext(true), proc: proc}
		scan.TableDef.Cols = []*plan.ColDef{{Name: tc.column}}
		scan.TableDef.Name2ColIndex = map[string]int32{tc.column: 0}
		needle := makePlan2StringConstExprWithType("key")
		if tc.function == "prefix_in" {
			needle = &plan.Expr{Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Len: 1}}}
		}
		prefix := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: tc.function},
			Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: scan.BindingTags[0]}}}, needle}}}}
		scan.FilterList = []*plan.Expr{prefix}
		scan.BlockFilterList = []*plan.Expr{prefix}
		builder.pushdownVectorIndexTopToTableScan(2)
		require.Equal(t, tc.wantNative, scan.IndexReaderParam != nil)
		require.Equal(t, tc.wantNative, scan.IndexReaderParam.GetSkipNaN())
		require.Equal(t, tc.wantNative, len(scan.FilterList) == 0)
		require.Equal(t, []*plan.Expr{prefix}, scan.BlockFilterList)
	}
}

func TestPushdownIvfPostPhysicalKeyOrder(t *testing.T) {
	for _, tc := range []struct {
		name     string
		marked   bool
		desc     bool
		offset   bool
		wrongKey bool
		noPush   bool
	}{
		{name: "marked", marked: true},
		{name: "sql fallback", marked: true, noPush: true},
		{name: "unmarked"},
		{name: "descending", marked: true, desc: true},
		{name: "offset", marked: true, offset: true},
		{name: "arbitrary key", marked: true, wrongKey: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, scan, project := makeVectorTopPushdownBuilder(260)
			proc := testutil.NewProcess(t)
			probe := project.ProjectList[0].GetF().Args[1]
			probe.Expr = &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_VecVal{
				VecVal: string(types.ArrayToBytes([]float32{0, 0})),
			}}}
			pkType := plan.Type{Id: int32(types.T_varchar), Width: 64, NotNullable: true}
			if tc.marked {
				marker := &plan.IndexReaderParam{
					OrigFuncName: metric.DistFn_L2Distance,
					OrderBy: []*plan.OrderBySpec{
						{Expr: GetColExpr(project.ProjectList[0].Typ, 0, 1)},
						{Expr: GetColExpr(pkType, 0, 0), Collation: types.OrderCollationBinary},
					},
				}
				proc.Ctx = context.WithValue(proc.Ctx, defines.IvfReaderParam{}, marker)
			}
			builder.compCtx = &fixedProcessCompilerContext{MockCompilerContext: NewMockCompilerContext(true), proc: proc}
			scan.TableDef.Cols = []*plan.ColDef{
				{Name: catalog.CPrimaryKeyColName, Typ: pkType},
				{Name: catalog.SystemSI_IVFFLAT_TblCol_Entries_entry, Typ: project.ProjectList[0].GetF().Args[0].Typ},
				{Name: catalog.SystemSI_IVFFLAT_TblCol_Entries_pk, Typ: pkType},
			}
			scan.TableDef.Name2ColIndex = map[string]int32{
				catalog.CPrimaryKeyColName: 0, catalog.SystemSI_IVFFLAT_TblCol_Entries_entry: 1, catalog.SystemSI_IVFFLAT_TblCol_Entries_pk: 2,
			}
			scan.FilterList = []*plan.Expr{{
				Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: "prefix_eq"},
					Args: []*plan.Expr{GetColExpr(pkType, scan.BindingTags[0], 0), makePlan2StringConstExprWithType("key")},
				}},
			}}
			project.BindingTags = []int32{builder.GenNewBindTag()}
			keyPos := int32(2)
			if tc.wrongKey {
				keyPos = 0
			}
			project.ProjectList = append(project.ProjectList, GetColExpr(pkType, scan.BindingTags[0], keyPos))
			sort := builder.qry.Nodes[2]
			sort.OrderBy[0].Expr.GetCol().RelPos = project.BindingTags[0]
			sort.OrderBy = append(sort.OrderBy, &plan.OrderBySpec{Expr: GetColExpr(pkType, project.BindingTags[0], 1)})
			if tc.desc {
				sort.OrderBy[1].Flag = plan.OrderBySpec_DESC
			}
			if tc.offset {
				sort.Offset = MakePlan2Uint64ConstExprWithType(1)
			}
			if tc.noPush {
				builder.optimizerHints = &OptimizerHints{pushDownLimitToScan: 1}
			}

			builder.pushdownVectorIndexTopToTableScan(2)
			accepted := tc.marked && !tc.desc && !tc.offset && !tc.wrongKey
			pushed := accepted && !tc.noPush
			require.Equal(t, pushed, scan.GetIndexReaderParam().GetLimit() != nil)
			if accepted {
				require.Equal(t, types.OrderCollationBinary, sort.OrderBy[1].Collation)
			}
			if pushed {
				require.Len(t, scan.IndexReaderParam.OrderBy, 2)
				require.Equal(t, keyPos, scan.IndexReaderParam.OrderBy[1].Expr.GetCol().ColPos)
				require.EqualValues(t, 260, scan.IndexReaderParam.Limit.GetLit().GetU64Val())
				require.EqualValues(t, 1, len(scan.FilterList))
				require.NotNil(t, project.ProjectList[0].GetCol())
				require.Len(t, scan.BindingTags, 2)
			} else {
				require.NotNil(t, project.ProjectList[0].GetF())
			}
		})
	}
}

func TestPushdownGeneratedIvfEntriesRank(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := NewMockCompilerContext(true)
	ctx.GetProcessFunc = func() *process.Process { return proc }
	entry := makeTestColDef("embedding", types.T_array_float32)
	entry.Typ.Width = 2
	id := makeTestColDef("id", types.T_int64)
	_, tables, err := (ivfflatplan.Hooks{}).BuildSecondaryIndexDefs(
		ctx, makeIvfIndexWithInclude("embedding"), map[string]*ColDef{"id": id, "embedding": entry}, nil, "id")
	require.NoError(t, err)
	entries := tables[2]
	ctx.tables[entries.Name] = entries
	ctx.objects[entries.Name] = &ObjectRef{SchemaName: "tpch", ObjName: entries.Name}

	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{
		OrigFuncName: metric.DistFn_L2Distance,
		OrderBy: []*plan.OrderBySpec{
			{Expr: GetColExpr(plan.Type{Id: int32(types.T_float64)}, 0, 1)},
			{Expr: GetColExpr(id.Typ, 0, 0)},
		},
	}
	rt := runtime.ServiceRuntime(proc.GetService())
	previous, exists := rt.GetGlobalVariables(runtime.InternalSQLExecutor)
	exec := executortest.NewMockSQLExecutor(gomock.NewController(t))
	rt.SetGlobalVariables(runtime.InternalSQLExecutor, exec)
	t.Cleanup(func() {
		if exists {
			rt.SetGlobalVariables(runtime.InternalSQLExecutor, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(runtime.InternalSQLExecutor, exec)
		}
	})
	exec.EXPECT().Exec(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(internalCtx context.Context, sql string, _ executor.Options) (executor.Result, error) {
			require.Contains(t, sql, "vecf32_from_base64(")
			stmt, err := mysql.ParseOne(internalCtx, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			previousCtx := proc.Ctx
			proc.Ctx = internalCtx
			defer func() { proc.Ctx = previousCtx }()
			qry, err := NewBaseOptimizer(ctx).Optimize(stmt, false)
			require.NoError(t, err)
			for _, node := range qry.Nodes {
				if node.NodeType != plan.Node_TABLE_SCAN || node.GetTableDef().GetName() != entries.Name {
					continue
				}
				reader := node.GetIndexReaderParam()
				require.Len(t, reader.GetOrderBy(), 2)
				require.EqualValues(t, 260, reader.GetLimit().GetLit().GetU64Val())
				distance := reader.OrderBy[0].Expr.GetF()
				require.Equal(t, metric.DistFn_L2sqDistance, distance.GetFunc().GetObjName())
				require.Equal(t, string(types.ArrayToBytes([]float32{1, 2})), distance.Args[1].GetLit().GetVecVal())
				require.Equal(t, entries.Name+"."+catalog.SystemSI_IVFFLAT_TblCol_Entries_pk, reader.OrderBy[1].Expr.GetCol().Name)
				for _, col := range node.ProjectList {
					if col.GetCol().GetName() == "__dist_func__" {
						return executor.Result{}, nil
					}
				}
				t.Fatal("entries scan is missing the synthetic distance column")
			}
			t.Fatal("optimized query is missing the entries scan")
			return executor.Result{}, nil
		})
	cfg := vectorindex.IndexConfig{}
	cfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	// A fresh index uses centroid 1 without issuing a centroid lookup.
	idx := &ivfflat.IvfflatSearchIndex[float32]{Version: 1}
	_, _, err = idx.Search(sqlproc, cfg, vectorindex.IndexTableConfig{DbName: "tpch", EntriesTable: entries.Name},
		[]float32{1, 2}, vectorindex.RuntimeConfig{Limit: 260}, 0)
	require.NoError(t, err)
}

func TestFullTextProjectionFilterPushdown(t *testing.T) {
	const query = "with hits as (select id, base_id, match(title,body) against('hello') score %s " +
		"from ft where match(title,body) against('hello') %s) select id, score from hits " +
		"where locate('open',base_id)>0 %s limit 2"
	for _, tc := range []struct {
		name, sibling, window, extra string
		push                         bool
	}{
		{name: "independent column", push: true},
		{name: "score stays above MATCH", extra: "and score is not null", push: true},
		{name: "limit", window: "limit 3"},
		{name: "offset", window: "limit 3 offset 1"},
		{name: "computed output", sibling: ", rand() r", extra: "and r < 0.5"},
		{name: "potential conversion error", extra: "and cast(base_id as signed) > 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(newIssue24822Optimizer(), t, fmt.Sprintf(query, tc.sibling, tc.window, tc.extra))
			require.NoError(t, err)
			q := p.GetQuery()
			require.Equal(t, 1, countReachableFullTextScans(q))
			require.Zero(t, countReachableFullTextMatches(q))
			scan := issue28158FindTableScanUnder(q, q.Steps[0], "ft")
			require.NotNil(t, scan)
			if tc.push {
				require.Len(t, scan.FilterList, 1)
				require.Equal(t, ">", scan.FilterList[0].GetF().GetFunc().GetObjName())
			} else {
				require.Empty(t, scan.FilterList)
			}
		})
	}
}

func TestSequenceGroupingPublicationEligibility(t *testing.T) {
	for _, tc := range []struct {
		keys    string
		publish bool
	}{
		{"nextval('s') x", true},
		{"cast(nextval('s') as signed) x", true},
		{"nextval('s') x, currval('other') y", false},
		{"nextval('s') x, lastval() y", false},
		{"nextval('s') x, nextval('s') y", false},
		{"case when n_regionkey>0 then nextval('s') else '0' end x", false},
		{"setval('s','1') x", false},
	} {
		stmt := "select count(*) from (select distinct n_nationkey, " + tc.keys + " from nation) d where x=currval('s')"
		checkSequenceGroupingPlan(t, stmt, tc.publish)
	}
}

func TestSequenceGroupingConsumerEffects(t *testing.T) {
	for _, tc := range []struct {
		aggregate, predicate string
		publish              bool
	}{
		{"max(cast(currval('s') as signed))", "x < currval('s')", true},
		{"max(cast(lastval() as signed))", "x = lastval()", true},
		{"max(cast(nextval('s') as signed))", "x < currval('s')", false},
		{"max(cast(setval('s','7') as signed))", "x < currval('s')", false},
		{"count(*)", "x < currval('s') and nextval('other') is not null", false},
		{"count(*)", "x = currval(nextval('other'))", false},
	} {
		stmt := "select " + tc.aggregate + " from (select distinct n_nationkey, nextval('s') x from nation) d where " + tc.predicate
		checkSequenceGroupingPlan(t, stmt, tc.publish)
	}
}

func checkSequenceGroupingPlan(t *testing.T, stmt string, publish bool) {
	t.Helper()
	p, err := runOneStmt(NewMockOptimizer(true), t, stmt)
	require.NoError(t, err, stmt)
	q := p.GetQuery()
	for n := q.Nodes[q.Steps[0]]; ; n = q.Nodes[n.Children[0]] {
		if n.ExtraOptions == SequencePublication {
			require.True(t, publish, stmt)
			require.Len(t, n.ProjectList, 1, stmt)
			break
		}
		if len(n.GroupBy) > 0 {
			require.False(t, publish, stmt)
			break
		}
		require.Len(t, n.Children, 1, stmt)
	}
}
