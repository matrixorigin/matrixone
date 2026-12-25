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
	"strconv"
	"strings"
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

const cteCommonTopNProducer = `with c as (select l_suppkey, max(l_orderkey) m from lineitem group by l_suppkey) `

// cteProducerTopN returns the SORT directly below the single shared CTE SINK,
// skipping projections added by column pruning, or nil when there is none.
func cteProducerTopN(t *testing.T, query *planpb.Query) *planpb.Node {
	t.Helper()
	var sink *planpb.Node
	for nodeID := range cteReachablePlanNodes(query) {
		if node := query.Nodes[nodeID]; node.NodeType == planpb.Node_SINK {
			require.Nil(t, sink, "expected one shared CTE producer")
			sink = node
		}
	}
	require.NotNil(t, sink, "expected one shared CTE producer")
	node := query.Nodes[sink.Children[0]]
	for node.NodeType == planpb.Node_PROJECT && len(node.Children) == 1 {
		node = query.Nodes[node.Children[0]]
	}
	if node.NodeType != planpb.Node_SORT {
		return nil
	}
	return node
}

// cteConsumerTopNLimits returns the literal limits of the SORT directly above
// every SINK_SCAN, or -1 for a reader without one.
func cteConsumerTopNLimits(query *planpb.Query) []int64 {
	reachable := cteReachablePlanNodes(query)
	var limits []int64
	for nodeID := range reachable {
		scan := query.Nodes[nodeID]
		if scan.NodeType != planpb.Node_SINK_SCAN {
			continue
		}
		limit := int64(-1)
		for parentID := range reachable {
			parent := query.Nodes[parentID]
			if parent.NodeType != planpb.Node_SORT || len(parent.Children) != 1 ||
				parent.Children[0] != int32(nodeID) {
				continue
			}
			if value, ok := getLiteralUint64(parent.Limit); ok {
				limit = int64(value)
			}
		}
		limits = append(limits, limit)
	}
	return limits
}

func TestCTECommonConsumerTopNHoisted(t *testing.T) {
	arm := `(select l_suppkey, m from c order by m+0, l_suppkey limit 8)`
	for _, tc := range []struct {
		name string
		sql  string
		refs int
	}{
		{
			name: "two consumers",
			sql:  cteCommonTopNProducer + `select sum(m) from (` + arm + ` union all ` + arm + `) u`,
			refs: 2,
		},
		{
			name: "three consumers",
			sql: cteCommonTopNProducer + `select sum(m) from (` + arm + ` union all ` + arm +
				` union all ` + arm + `) u`,
			refs: 3,
		},
		{
			name: "descending",
			sql: cteCommonTopNProducer + `select sum(m) from (
				(select m from c order by m desc, l_suppkey limit 5) union all
				(select m from c order by m desc, l_suppkey limit 5)) u`,
			refs: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			logicPlan, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			require.Equal(t, tc.refs, countReachableNodeType(query, planpb.Node_SINK_SCAN))

			sort := cteProducerTopN(t, query)
			require.NotNil(t, sort, "the common consumer TopN must bound the shared producer")
			limit, ok := getLiteralUint64(sort.Limit)
			require.True(t, ok)
			require.Len(t, sort.OrderBy, 2)
			require.Nil(t, sort.Offset)

			consumerLimits := cteConsumerTopNLimits(query)
			require.Len(t, consumerLimits, tc.refs)
			for _, consumerLimit := range consumerLimits {
				require.Equal(t, int64(limit), consumerLimit, "every consumer keeps its own TopN")
			}
		})
	}
}

func TestCTECommonConsumerTopNHoistedOrderContract(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	logicPlan, err := runOneStmt(mock, t, cteCommonTopNProducer+`select sum(m) from (
		(select m from c order by m desc, l_suppkey limit 5) union all
		(select m from c order by m desc, l_suppkey limit 5)) u`)
	require.NoError(t, err)
	sort := cteProducerTopN(t, logicPlan.GetQuery())
	require.NotNil(t, sort)
	limit, _ := getLiteralUint64(sort.Limit)
	require.Equal(t, uint64(5), limit)
	require.Equal(t, planpb.OrderBySpec_DESC, sort.OrderBy[0].Flag&planpb.OrderBySpec_DESC)
	require.Zero(t, sort.OrderBy[1].Flag&planpb.OrderBySpec_DESC)
}

func TestCTECommonConsumerTopNNotHoisted(t *testing.T) {
	arm := `(select l_suppkey, m from c order by m+0, l_suppkey limit 8)`
	for _, tc := range []struct {
		name string
		sql  string
		refs int
	}{
		{
			name: "different limits",
			sql: cteCommonTopNProducer + `select sum(m) from (` + arm + ` union all
				(select l_suppkey, m from c order by m+0, l_suppkey limit 9)) u`,
			refs: 2,
		},
		{
			name: "different direction",
			sql: cteCommonTopNProducer + `select sum(m) from (` + arm + ` union all
				(select l_suppkey, m from c order by m+0 desc, l_suppkey limit 8)) u`,
			refs: 2,
		},
		{
			name: "different order keys",
			sql: cteCommonTopNProducer + `select sum(m) from (` + arm + ` union all
				(select l_suppkey, m from c order by m+0 limit 8)) u`,
			refs: 2,
		},
		{
			name: "consumer without topn",
			sql: cteCommonTopNProducer + `select sum(m) from (` + arm + ` union all
				(select l_suppkey, m from c)) u`,
			refs: 2,
		},
		{
			name: "offset",
			sql: cteCommonTopNProducer + `select sum(m) from (
				(select l_suppkey, m from c order by m+0, l_suppkey limit 8 offset 2) union all
				(select l_suppkey, m from c order by m+0, l_suppkey limit 8 offset 2)) u`,
			refs: 2,
		},
		{
			name: "volatile order",
			sql: cteCommonTopNProducer + `select sum(m) from (
				(select l_suppkey, m from c order by rand() limit 8) union all
				(select l_suppkey, m from c order by rand() limit 8)) u`,
			refs: 2,
		},
		{
			name: "filter below topn",
			sql: cteCommonTopNProducer + `select sum(m) from (
				(select l_suppkey, m from c where l_suppkey > 3 order by m+0, l_suppkey limit 8) union all
				(select l_suppkey, m from c where l_suppkey > 3 order by m+0, l_suppkey limit 8)) u`,
			refs: 2,
		},
		{
			name: "three consumers one differs",
			sql: cteCommonTopNProducer + `select sum(m) from (` + arm + ` union all ` + arm + ` union all
				(select l_suppkey, m from c order by m+0, l_suppkey limit 7)) u`,
			refs: 3,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			logicPlan, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			require.Equal(t, tc.refs, countReachableNodeType(query, planpb.Node_SINK_SCAN),
				"the CTE must still be reused so that the hoist gate is exercised")
			require.Nil(t, cteProducerTopN(t, query), "the shared producer must stay unbounded")
		})
	}
}

// The hoist evaluates reader projections on at most L rows instead of every
// producer row, so a fallible projection entry keeps the producer unbounded.
func TestCTECommonConsumerTopNReaderProjection(t *testing.T) {
	query := func(projection, order string) string {
		arm := `(select l_suppkey, ` + projection + ` from c order by ` + order + ` limit 8)`
		return cteCommonTopNProducer + `select count(*) from (` + arm + ` union all ` + arm + `) u`
	}
	for _, tc := range []struct {
		name    string
		sql     string
		hoisted bool
	}{
		{name: "plain columns", sql: query(`m`, `m+0, l_suppkey`), hoisted: true},
		{name: "order key projected", sql: query(`m+0 as ord`, `ord, l_suppkey`), hoisted: true},
		{name: "widening cast", sql: query(`cast(l_suppkey as bigint) s`, `m+0, l_suppkey`), hoisted: true},
		{name: "total string cast", sql: query(`cast(m as varchar(20)) s`, `m+0, l_suppkey`), hoisted: true},
		{name: "integer div", sql: query(`m div -1 q`, `m+0, l_suppkey`)},
		{name: "integer div order key", sql: query(`m`, `m div -1, l_suppkey`)},
		{name: "varchar to int cast", sql: query(`cast(cast(m as varchar(20)) as signed) q`, `m+0, l_suppkey`)},
		{name: "llm chat", sql: query(`llm_chat('echo', '', '', '', cast(m as varchar(20))) q`, `m+0, l_suppkey`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			logicPlan, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			require.Equal(t, 2, countReachableNodeType(query, planpb.Node_SINK_SCAN),
				"the CTE must still be reused so that the hoist gate is exercised")
			sort := cteProducerTopN(t, query)
			if !tc.hoisted {
				require.Nil(t, sort, "a fallible reader projection keeps the producer unbounded")
				return
			}
			require.NotNil(t, sort, "a total reader projection may move above the producer TopN")
			limit, ok := getLiteralUint64(sort.Limit)
			require.True(t, ok)
			require.Equal(t, uint64(8), limit)
		})
	}
}

func TestCTECommonConsumerTopNProjectionIsTotal(t *testing.T) {
	typ := planpb.Type{Id: 22}
	project := func(exprs ...*planpb.Expr) *planpb.Node {
		return &planpb.Node{NodeType: planpb.Node_PROJECT, BindingTags: []int32{5}, ProjectList: exprs}
	}
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(false, newPlanTestProcess(t)), false, false)
	require.True(t, builder.cteConsumerProjectionIsTotal(project()))
	require.True(t, builder.cteConsumerProjectionIsTotal(project(
		GetColExpr(typ, 3, 0), makePlan2Int64ConstExprWithType(1))))
	require.False(t, builder.cteConsumerProjectionIsTotal(project(GetColExpr(typ, 3, 0), nil)))
	require.False(t, builder.cteConsumerProjectionIsTotal(project(
		GetColExpr(typ, 3, 0), &planpb.Expr{Typ: typ, Expr: &planpb.Expr_F{F: &planpb.Function{}}})))
}

func TestCTECommonConsumerTopNSQLCalcFoundRows(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	logicPlan, err := runOneStmt(mock, t, cteCommonTopNProducer+`select sql_calc_found_rows sum(m) from (
		(select l_suppkey, m from c order by m+0, l_suppkey limit 8) union all
		(select l_suppkey, m from c order by m+0, l_suppkey limit 8)) u`)
	require.NoError(t, err)
	query := logicPlan.GetQuery()
	require.Equal(t, 2, countReachableNodeType(query, planpb.Node_SINK_SCAN))
	require.Nil(t, cteProducerTopN(t, query))
}

func TestCTECommonConsumerTopNGlobalGates(t *testing.T) {
	cteRef := &CTERef{occurrences: make([]cteOccurrence, 2)}
	for _, builder := range []*QueryBuilder{
		{sqlCalcFoundRows: true},
		{isForUpdate: true},
		{optimizerHints: &OptimizerHints{pushDownLimitToScan: 1}},
	} {
		require.Equal(t, int32(7), builder.hoistCommonCTEConsumerTopN(cteRef, 0, 7))
	}
	builder := &QueryBuilder{}
	require.Equal(t, int32(7), builder.hoistCommonCTEConsumerTopN(nil, 0, 7))
	require.Equal(t, int32(7), builder.hoistCommonCTEConsumerTopN(
		&CTERef{occurrences: make([]cteOccurrence, 1)}, 0, 7))
}

func TestCTECommonConsumerTopNExprHelpers(t *testing.T) {
	typ := planpb.Type{Id: 22}
	col := func(tag, pos int32) *planpb.Expr { return GetColExpr(typ, tag, pos) }
	fn := func(args ...*planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Typ: typ, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "+"}, Args: args}}}
	}
	project := &planpb.Node{NodeType: planpb.Node_PROJECT, BindingTags: []int32{5},
		ProjectList: []*planpb.Expr{col(3, 1)}}

	inlined := inlineCTEConsumerProjection(fn(col(5, 0), col(9, 0)), project)
	require.NotNil(t, inlined)
	require.Equal(t, int32(3), inlined.GetF().Args[0].GetCol().RelPos)
	require.Equal(t, int32(9), inlined.GetF().Args[1].GetCol().RelPos)
	require.Nil(t, inlineCTEConsumerProjection(col(5, 1), project), "out-of-range reference")
	require.Nil(t, inlineCTEConsumerProjection(fn(col(5, 1)), project))
	require.Nil(t, inlineCTEConsumerProjection(fn(nil), project))
	require.Nil(t, inlineCTEConsumerProjection(&planpb.Expr{Expr: &planpb.Expr_F{}}, project))

	require.True(t, cteConsumerOrderExprIsLocal(fn(col(3, 1), makePlan2Int64ConstExprWithType(1)), 3, 2))
	require.False(t, cteConsumerOrderExprIsLocal(nil, 3, 2))
	require.False(t, cteConsumerOrderExprIsLocal(col(3, 2), 3, 2))
	require.False(t, cteConsumerOrderExprIsLocal(col(4, 0), 3, 2))
	require.False(t, cteConsumerOrderExprIsLocal(fn(col(4, 0)), 3, 2))
	require.False(t, cteConsumerOrderExprIsLocal(&planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{}}}, 3, 2))
	require.False(t, cteConsumerOrderExprIsLocal(&planpb.Expr{Expr: &planpb.Expr_P{P: &planpb.ParamRef{}}}, 3, 2))

	spec := func(expr *planpb.Expr, flag planpb.OrderBySpec_OrderByFlag, collation string) *planpb.OrderBySpec {
		return &planpb.OrderBySpec{Expr: expr, Flag: flag, Collation: collation}
	}
	base := []*planpb.OrderBySpec{spec(col(3, 0), planpb.OrderBySpec_INTERNAL, "")}
	require.True(t, sameCTEConsumerOrder(base, []*planpb.OrderBySpec{spec(col(3, 0), planpb.OrderBySpec_INTERNAL, "")}))
	require.False(t, sameCTEConsumerOrder(base, nil))
	require.False(t, sameCTEConsumerOrder(base, []*planpb.OrderBySpec{spec(col(3, 0), planpb.OrderBySpec_DESC, "")}))
	require.False(t, sameCTEConsumerOrder(base, []*planpb.OrderBySpec{spec(col(3, 0), planpb.OrderBySpec_INTERNAL, "binary")}))
	require.False(t, sameCTEConsumerOrder(base, []*planpb.OrderBySpec{spec(col(3, 1), planpb.OrderBySpec_INTERNAL, "")}))
}

func TestCTECommonConsumerTopNSortShapes(t *testing.T) {
	builder := &QueryBuilder{}
	occurrence := cteOccurrence{rootTag: 3, types: make([]planpb.Type, 2)}
	order := []*planpb.OrderBySpec{{Expr: GetColExpr(planpb.Type{Id: 22}, 3, 0)}}
	limit := makePlan2Uint64ConstExprWithType(8)
	for name, sort := range map[string]*planpb.Node{
		"no order":     {Limit: limit},
		"filter":       {OrderBy: order, Limit: limit, FilterList: []*planpb.Expr{limit}},
		"rank option":  {OrderBy: order, Limit: limit, RankOption: &planpb.RankOption{}},
		"offset":       {OrderBy: order, Limit: limit, Offset: limit},
		"no limit":     {OrderBy: order},
		"zero limit":   {OrderBy: order, Limit: makePlan2Uint64ConstExprWithType(0)},
		"dynamic":      {OrderBy: order, Limit: &planpb.Expr{Expr: &planpb.Expr_P{P: &planpb.ParamRef{}}}},
		"nil spec":     {OrderBy: []*planpb.OrderBySpec{nil}, Limit: limit},
		"foreign tag":  {OrderBy: []*planpb.OrderBySpec{{Expr: GetColExpr(planpb.Type{Id: 22}, 4, 0)}}, Limit: limit},
		"bad position": {OrderBy: []*planpb.OrderBySpec{{Expr: GetColExpr(planpb.Type{Id: 22}, 3, 2)}}, Limit: limit},
	} {
		_, _, ok := builder.canonicalCTEConsumerTopN(occurrence, sort, nil)
		require.False(t, ok, name)
	}
	got, value, ok := builder.canonicalCTEConsumerTopN(occurrence, &planpb.Node{OrderBy: order, Limit: limit}, nil)
	require.True(t, ok)
	require.Equal(t, uint64(8), value)
	require.Len(t, got, 1)
	require.NotSame(t, order[0].Expr, got[0].Expr, "the canonical order is a copy")
}

func TestCTECommonConsumerTopNPathShapes(t *testing.T) {
	limit := makePlan2Uint64ConstExprWithType(8)
	order := []*planpb.OrderBySpec{{Expr: GetColExpr(planpb.Type{Id: 22}, 5, 0)}}
	newBuilder := func(nodes ...*planpb.Node) *QueryBuilder {
		return &QueryBuilder{qry: &planpb.Query{Nodes: nodes}}
	}
	occurrence := cteOccurrence{rootID: 0, rootTag: 3, types: make([]planpb.Type, 1)}
	project := func() *planpb.Node {
		return &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{0}, BindingTags: []int32{5},
			ProjectList: []*planpb.Expr{GetColExpr(planpb.Type{Id: 22}, 3, 0)}}
	}
	sort := &planpb.Node{NodeType: planpb.Node_SORT, Children: []int32{1}, OrderBy: order, Limit: limit}

	builder := newBuilder(&planpb.Node{}, project(), sort)
	got, value, ok := builder.cteConsumerTopN(occurrence, map[int32][]int32{0: {1}, 1: {2}})
	require.True(t, ok)
	require.Equal(t, uint64(8), value)
	require.Equal(t, int32(3), got[0].Expr.GetCol().RelPos)

	_, _, ok = builder.cteConsumerTopN(occurrence, map[int32][]int32{0: {1, 2}})
	require.False(t, ok, "shared parent")
	_, _, ok = builder.cteConsumerTopN(occurrence, map[int32][]int32{0: {1}})
	require.False(t, ok, "no topn above the projection")

	limited := project()
	limited.Limit = limit
	builder = newBuilder(&planpb.Node{}, limited, sort)
	_, _, ok = builder.cteConsumerTopN(occurrence, map[int32][]int32{0: {1}, 1: {2}})
	require.False(t, ok, "bounded projection")

	builder = newBuilder(&planpb.Node{}, &planpb.Node{NodeType: planpb.Node_FILTER, Children: []int32{0}}, sort)
	_, _, ok = builder.cteConsumerTopN(occurrence, map[int32][]int32{0: {1}, 1: {2}})
	require.False(t, ok, "filter")

	builder = newBuilder(&planpb.Node{}, &planpb.Node{NodeType: planpb.Node_JOIN, Children: []int32{0, 0}})
	_, _, ok = builder.cteConsumerTopN(occurrence, map[int32][]int32{0: {1}})
	require.False(t, ok, "join")
}

// cteSinkColumnSources resolves every column published by the single shared
// CTE SINK down to the producer AGG output it reads, as "group:<pos>" or
// "agg:<func>(<arg pos>)". Each step checks that the reference is a distinct
// child column inside the child's projection.
func cteSinkColumnSources(t *testing.T, query *planpb.Query) []string {
	t.Helper()
	var sink *planpb.Node
	for nodeID := range cteReachablePlanNodes(query) {
		if node := query.Nodes[nodeID]; node.NodeType == planpb.Node_SINK {
			sink = node
		}
	}
	require.NotNil(t, sink)
	sources := make([]string, len(sink.ProjectList))
	for i := range sink.ProjectList {
		node, expr := sink, sink.ProjectList[i]
		for node.NodeType != planpb.Node_AGG {
			require.Len(t, node.Children, 1, "%s", node.NodeType)
			child := query.Nodes[node.Children[0]]
			col := expr.GetCol()
			require.NotNil(t, col, "%s output %d must be a column reference", node.NodeType, i)
			require.Zero(t, col.RelPos)
			require.GreaterOrEqual(t, col.ColPos, int32(0))
			require.Less(t, int(col.ColPos), len(child.ProjectList), "%s -> %s", node.NodeType, child.NodeType)
			seen := make(map[int32]bool, len(node.ProjectList))
			for _, other := range node.ProjectList {
				otherCol := other.GetCol()
				require.NotNil(t, otherCol)
				require.False(t, seen[otherCol.ColPos], "%s publishes child column %d twice", node.NodeType, otherCol.ColPos)
				seen[otherCol.ColPos] = true
			}
			node, expr = child, child.ProjectList[col.ColPos]
		}
		col := expr.GetCol()
		require.NotNil(t, col)
		switch col.RelPos {
		case -1:
			sources[i] = "group:" + strconv.Itoa(int(col.ColPos))
		case -2:
			// Aggregate outputs are numbered after the group keys.
			aggPos := int(col.ColPos) - len(node.GroupBy)
			require.GreaterOrEqual(t, aggPos, 0)
			require.Less(t, aggPos, len(node.AggList))
			agg := node.AggList[aggPos].GetF()
			require.NotNil(t, agg)
			require.Len(t, agg.Args, 1)
			sources[i] = "agg:" + agg.Func.ObjName + "(" + strconv.Itoa(int(agg.Args[0].GetCol().GetColPos())) + ")"
		default:
			t.Fatalf("unexpected AGG output reference %d", col.RelPos)
		}
	}
	return sources
}

func TestCTECommonConsumerTopNProducerPublishesColumns(t *testing.T) {
	producer := `with c as (select l_suppkey, max(l_orderkey) m, max(l_discount) dsc
		from lineitem group by l_suppkey) `
	query := func(secondLimit string) string {
		return producer + `select sum(m), sum(dsc) from (
			(select l_suppkey, m, dsc from c order by m+0, l_suppkey limit 8) union all
			(select l_suppkey, m, dsc from c order by m+0, l_suppkey limit ` + secondLimit + `)) u`
	}
	plan := func(sql string) *planpb.Query {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		logicPlan, err := runOneStmt(mock, t, sql)
		require.NoError(t, err)
		return logicPlan.GetQuery()
	}

	hoisted := plan(query("8"))
	require.NotNil(t, cteProducerTopN(t, hoisted))
	control := plan(query("9"))
	require.Nil(t, cteProducerTopN(t, control))

	hoistedSources := cteSinkColumnSources(t, hoisted)
	require.Len(t, hoistedSources, 3)
	require.Equal(t, cteSinkColumnSources(t, control), hoistedSources,
		"the bounded producer must publish the same columns as the unbounded one")
	aggs := 0
	for _, source := range hoistedSources {
		if strings.HasPrefix(source, "agg:max(") {
			aggs++
		}
	}
	require.Equal(t, 2, aggs, "both producer aggregates must survive column pruning")
}

func TestCTECommonConsumerTopNProducerTagMismatch(t *testing.T) {
	typ := planpb.Type{Id: 22}
	limit := makePlan2Uint64ConstExprWithType(8)
	occurrence := func(rootID, tag int32) cteOccurrence {
		return cteOccurrence{rootID: rootID, rootTag: tag, types: []planpb.Type{typ}}
	}
	sort := func(child, tag int32) *planpb.Node {
		return &planpb.Node{NodeType: planpb.Node_SORT, Children: []int32{child}, Limit: limit,
			OrderBy: []*planpb.OrderBySpec{{Expr: GetColExpr(typ, tag, 0)}}}
	}
	project := func(tag int32) *planpb.Node {
		return &planpb.Node{NodeType: planpb.Node_PROJECT, BindingTags: []int32{tag},
			ProjectList: []*planpb.Expr{makePlan2Int64ConstExprWithType(1)}}
	}
	nodes := []*planpb.Node{project(3), sort(0, 3), project(4), sort(2, 4),
		{NodeType: planpb.Node_UNION_ALL, Children: []int32{1, 3}}, project(7)}
	builder := &QueryBuilder{qry: &planpb.Query{Nodes: nodes}}
	cteRef := &CTERef{occurrences: []cteOccurrence{occurrence(0, 3), occurrence(2, 4)}}
	require.Equal(t, int32(5), builder.hoistCommonCTEConsumerTopN(cteRef, 4, 5),
		"a producer root that does not publish the occurrence tag must stay unbounded")
	require.Len(t, builder.qry.Nodes, len(nodes))
}
