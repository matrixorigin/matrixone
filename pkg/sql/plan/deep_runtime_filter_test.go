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
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func newDeepRuntimeFilterTestBuilder(t *testing.T) *QueryBuilder {
	b := newRuntimeFilterSingleTestBuilder(t, false)
	probe, _ := configureRuntimeFilterCompositePK(b)
	outer := b.qry.Nodes[2]
	outer.JoinType = planpb.Node_INNER
	outer.OnList = outer.OnList[:1]
	outer.OnList[0].GetF().Args[0].GetCol().Name = "a"
	probe.ProjectList = []*planpb.Expr{GetColExpr(probe.TableDef.Cols[0].Typ, 1, 0)}
	sibling := DeepCopyNode(probe)
	sibling.NodeId, sibling.BindingTags = 3, []int32{3}
	sibling.ProjectList[0].GetCol().RelPos = 3
	lower := &planpb.Node{NodeId: 4, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER,
		Children: []int32{3, 0}, OnList: []*planpb.Expr{makeRuntimeFilterTestEq(probe.TableDef.Cols[0].Typ, 3, 1, 0, 0)},
		Stats: &planpb.Stats{Outcnt: 1000000, Cost: 2000000, HashmapStats: &planpb.HashMapStats{Shuffle: true}},
	}
	filter := &planpb.Node{NodeId: 5, NodeType: planpb.Node_FILTER, Children: []int32{4}}
	b.qry.Nodes = append(b.qry.Nodes, sibling, lower, filter)
	outer.Children[0] = 5
	b.qry.StmtType, b.qry.Steps = planpb.Query_SELECT, []int32{2}
	return b
}

func TestDeepRuntimeFilterLineageAndGuards(t *testing.T) {
	setPlanTestGlobalVariable(t, "", "runtime_filter_limit_in", int64(3))
	for _, tc := range []struct {
		name string
		edit func(*QueryBuilder)
		want bool
	}{
		{name: "inner build descent and transparent filter", want: true},
		{name: "commuted equality retains original ON", want: true, edit: func(b *QueryBuilder) {
			args := b.qry.Nodes[2].OnList[0].GetF().Args
			args[0], args[1] = args[1], args[0]
		}},
		{name: "total widening text predicate on probe path", want: true, edit: func(b *QueryBuilder) {
			charType := planpb.Type{Id: int32(types.T_char), Width: 1}
			varcharType := planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
			for _, id := range []int{0, 3} {
				b.qry.Nodes[id].TableDef.Cols[1].Typ = charType
			}
			left, err := appendCastBeforeExpr(b.GetContext(), GetColExpr(charType, 1, 1), varcharType)
			require.NoError(t, err)
			right, err := appendCastBeforeExpr(b.GetContext(), GetColExpr(charType, 3, 1), varcharType)
			require.NoError(t, err)
			predicate, err := BindFuncExprImplByPlanExpr(b.GetContext(), "<>", []*planpb.Expr{left, right})
			require.NoError(t, err)
			b.qry.Nodes[5].FilterList = []*planpb.Expr{predicate}
		}},
		{name: "fallible skipped sibling", edit: func(b *QueryBuilder) {
			b.qry.Nodes[3].FilterList = []*planpb.Expr{makeMixedSideRuntimeFilterResidual(b.qry.Nodes[0].TableDef.Cols[0].Typ, 3, 3)}
		}},
		{name: "barrier", edit: func(b *QueryBuilder) { b.qry.Nodes[5].FilterIsBarrier = true }},
		{name: "local limit", edit: func(b *QueryBuilder) { b.qry.Nodes[5].Limit = makePlan2Int64ConstExprWithType(1) }},
		{name: "outer join", edit: func(b *QueryBuilder) { b.qry.Nodes[4].JoinType = planpb.Node_LEFT }},
		{name: "shared subtree", edit: func(b *QueryBuilder) { b.qry.Nodes[4].Children[0] = 0 }},
		{name: "source step", edit: func(b *QueryBuilder) { b.qry.Nodes[3].SourceStep = []int32{0} }},
		{name: "unknown binding", edit: func(b *QueryBuilder) { b.qry.Nodes[2].OnList[0].GetF().Args[0].GetCol().RelPos = 99 }},
		{name: "ordinary key limit", edit: func(b *QueryBuilder) { b.qry.Nodes[2].Stats.HashmapStats.HashmapSize = 4 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newDeepRuntimeFilterTestBuilder(t)
			if tc.edit != nil {
				tc.edit(b)
			}
			before := proto.Clone(b.qry).(*planpb.Query)
			b.generateRuntimeFilters(2)
			outer, scan := b.qry.Nodes[2], b.qry.Nodes[0]
			if !tc.want {
				require.Empty(t, outer.RuntimeFilterBuildList)
				require.Empty(t, scan.RuntimeFilterProbeList)
				return
			}
			require.Len(t, outer.RuntimeFilterBuildList, 1)
			require.Len(t, scan.RuntimeFilterProbeList, 1)
			require.True(t, scan.RuntimeFilterProbeList[0].NotOnPk)
			require.Equal(t, int32(3), outer.RuntimeFilterBuildList[0].UpperLimit)
			tags, safe := DeepOrdinaryRuntimeFilterTags(b.qry)
			require.True(t, safe)
			require.Equal(t, []int32{outer.RuntimeFilterBuildList[0].Tag}, tags)
			// Keep the original estimates and distribution; compile may remove
			// the optional pair without leaving optimistic RF-only statistics.
			for i, node := range b.qry.Nodes {
				copy := DeepCopyNode(node)
				copy.RuntimeFilterBuildList, copy.RuntimeFilterProbeList = nil, nil
				require.True(t, proto.Equal(before.Nodes[i], copy))
			}
		})
	}
}

func TestDeepRuntimeFilterRejectsCyclicScanWait(t *testing.T) {
	b := newDeepRuntimeFilterTestBuilder(t)
	const tag int32 = 7
	b.qry.Nodes[2].RuntimeFilterBuildList = []*planpb.RuntimeFilterSpec{{Tag: tag, BuildExpr: makePlan2Int64ConstExprWithType(1)}}
	// The build scan cannot wait for the join whose build it supplies. An
	// unsafe candidate must be returned for physical fallback, not ignored.
	b.qry.Nodes[1].RuntimeFilterProbeList = []*planpb.RuntimeFilterSpec{{Tag: tag, Expr: makePlan2Int64ConstExprWithType(1)}}
	tags, safe := DeepOrdinaryRuntimeFilterTags(b.qry)
	require.Equal(t, []int32{tag}, tags)
	require.False(t, safe)
	b.qry.Nodes[0].RuntimeFilterProbeList = b.qry.Nodes[1].RuntimeFilterProbeList
	b.qry.Nodes[1].RuntimeFilterProbeList = nil
	_, safe = DeepOrdinaryRuntimeFilterTags(b.qry)
	require.True(t, safe)
}

// A deep pair is planned and reported safe inside a step that stores its rows;
// it is unsafe when its join lies in a step whose tree cannot be proved.
func TestDeepRuntimeFilterPerStep(t *testing.T) {
	setPlanTestGlobalVariable(t, "", "runtime_filter_limit_in", int64(3))
	b := newDeepRuntimeFilterTestBuilder(t)
	asSinkProducerStep(b.qry)
	b.generateRuntimeFilters(b.qry.Steps[0])
	outer, scan := b.qry.Nodes[2], b.qry.Nodes[0]
	require.Len(t, outer.RuntimeFilterBuildList, 1)
	require.Len(t, scan.RuntimeFilterProbeList, 1)
	tags, safe := DeepOrdinaryRuntimeFilterTags(b.qry)
	require.True(t, safe)
	require.Equal(t, []int32{outer.RuntimeFilterBuildList[0].Tag}, tags)

	// The same pair in a step that also reads stored rows is not proved.
	b.qry.Nodes[3].NodeType, b.qry.Nodes[3].SourceStep = planpb.Node_SINK_SCAN, []int32{0}
	b.qry.Steps = []int32{b.qry.Steps[0], 2}
	b.qry.Nodes[b.qry.Steps[0]].Children = []int32{1}
	_, safe = DeepOrdinaryRuntimeFilterTags(b.qry)
	require.False(t, safe)
}

// addUnionAllBranch makes the tree under root the left branch of a UNION ALL,
// whose right branch scans another table, and returns the UNION ALL's node ID.
func addUnionAllBranch(q *planpb.Query, root int32) int32 {
	id := int32(len(q.Nodes))
	other := DeepCopyNode(q.Nodes[1])
	other.NodeId, other.BindingTags = id, []int32{id}
	union := &planpb.Node{NodeId: id + 1, NodeType: planpb.Node_UNION_ALL, Children: []int32{root, id},
		BindingTags: []int32{id + 1}, Stats: &planpb.Stats{Outcnt: 1000000}}
	q.Nodes = append(q.Nodes, other, union)
	return union.NodeId
}

// UNION ALL keeps the deep filters inside its branches. No filter crosses it,
// and one that depends on anything outside its subtree still stops them all.
func TestDeepRuntimeFilterUnderUnionAll(t *testing.T) {
	setPlanTestGlobalVariable(t, "", "runtime_filter_limit_in", int64(3))
	for _, tc := range []struct {
		name string
		edit func(b *QueryBuilder) int32 // returns the step root
		want bool
	}{
		{name: "join in a branch", want: true, edit: func(b *QueryBuilder) int32 {
			return addUnionAllBranch(b.qry, 2)
		}},
		{name: "nested", want: true, edit: func(b *QueryBuilder) int32 {
			return addUnionAllBranch(b.qry, addUnionAllBranch(b.qry, 2))
		}},
		{name: "between the join and the scan", edit: func(b *QueryBuilder) int32 {
			b.qry.Nodes[2].Children[0] = addUnionAllBranch(b.qry, 5)
			return 2
		}},
		{name: "branch shared with the other one", edit: func(b *QueryBuilder) int32 {
			root := addUnionAllBranch(b.qry, 2)
			b.qry.Nodes[root].Children[1] = 1
			return root
		}},
		{name: "barrier", edit: func(b *QueryBuilder) int32 {
			root := addUnionAllBranch(b.qry, 2)
			b.qry.Nodes[root].FilterIsBarrier = true
			return root
		}},
		{name: "reads another step", edit: func(b *QueryBuilder) int32 {
			root := addUnionAllBranch(b.qry, 2)
			b.qry.Nodes[root].SourceStep = []int32{0}
			return root
		}},
		{name: "unproved node in the other branch", edit: func(b *QueryBuilder) int32 {
			root := addUnionAllBranch(b.qry, 2)
			b.qry.Nodes[b.qry.Nodes[root].Children[1]].NodeType = planpb.Node_FUNCTION_SCAN
			return root
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newDeepRuntimeFilterTestBuilder(t)
			root := tc.edit(b)
			b.qry.Steps = []int32{root}
			b.generateRuntimeFilters(root)
			join, scan := b.qry.Nodes[2], b.qry.Nodes[0]
			if !tc.want {
				require.Empty(t, join.RuntimeFilterBuildList)
				require.Empty(t, scan.RuntimeFilterProbeList)
				return
			}
			require.Len(t, join.RuntimeFilterBuildList, 1)
			require.Len(t, scan.RuntimeFilterProbeList, 1)
			require.Equal(t, join.RuntimeFilterBuildList[0].Tag, scan.RuntimeFilterProbeList[0].Tag)
			tags, safe := DeepOrdinaryRuntimeFilterTags(b.qry)
			require.True(t, safe)
			require.Equal(t, []int32{join.RuntimeFilterBuildList[0].Tag}, tags)
		})
	}
}

// Admitting UNION ALL for deep filters does not admit it for local domains.
func TestLocalDomainProofRejectsUnionAll(t *testing.T) {
	q := localDomainTestQuery()
	root := q.Steps[0]
	require.NotNil(t, newLocalDomainProof(q, root))
	require.Nil(t, newLocalDomainProof(q, addUnionAllBranch(q, root)))
}

// newAggregateRuntimeFilterTestBuilder plans outer RIGHT JOIN (SELECT a,
// group_concat(b) FROM probe GROUP BY a): the join drops every group without a
// build key, so the key filter may reject rows below the aggregate.
func newAggregateRuntimeFilterTestBuilder(t *testing.T) *QueryBuilder {
	b := newRuntimeFilterSingleTestBuilder(t, false)
	probe, _ := configureRuntimeFilterCompositePK(b)
	join := b.qry.Nodes[2]
	join.JoinType, join.IsRightJoin = planpb.Node_RIGHT, true
	keyType := probe.TableDef.Cols[0].Typ
	key := GetColExpr(keyType, probe.BindingTags[0], 0)
	key.GetCol().Name = "a"
	const groupTag, aggregateTag int32 = 11, 12
	list := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_text)}, Expr: &planpb.Expr_F{F: &planpb.Function{
		Func: &planpb.ObjectRef{ObjName: "group_concat", Obj: function.EncodeOverloadID(function.GROUP_CONCAT, 0)},
		Args: []*planpb.Expr{GetColExpr(probe.TableDef.Cols[1].Typ, probe.BindingTags[0], 1)},
	}}}
	agg := &planpb.Node{NodeId: 3, NodeType: planpb.Node_AGG, Children: []int32{0}, BindingTags: []int32{groupTag, aggregateTag},
		GroupBy: []*planpb.Expr{key}, GroupingFlag: []bool{true}, AggList: []*planpb.Expr{list},
		Stats: &planpb.Stats{Outcnt: 1000000, HashmapStats: &planpb.HashMapStats{}}}
	b.qry.Nodes = append(b.qry.Nodes, agg)
	join.Children[0] = 3
	join.OnList = join.OnList[:1]
	arg := join.OnList[0].GetF().Args[0]
	arg.GetCol().RelPos, arg.GetCol().ColPos = groupTag, 0
	b.qry.StmtType, b.qry.Steps = planpb.Query_SELECT, []int32{2}
	return b
}

func TestDeepRuntimeFilterThroughAggregate(t *testing.T) {
	setPlanTestGlobalVariable(t, "", "runtime_filter_limit_in", int64(3))
	count := func(args ...*planpb.Expr) *planpb.Expr {
		return &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_int64)}, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "count", Obj: function.EncodeOverloadID(function.COUNT, 0)}, Args: args}}}
	}
	for _, tc := range []struct {
		name string
		edit func(b *QueryBuilder, join, agg, probe *planpb.Node)
		want bool
	}{
		{name: "list per key", want: true},
		{name: "inner join", want: true, edit: func(_ *QueryBuilder, join, _, _ *planpb.Node) {
			join.JoinType, join.IsRightJoin = planpb.Node_INNER, false
		}},
		{name: "count", want: true, edit: func(_ *QueryBuilder, _, agg, _ *planpb.Node) {
			agg.AggList = []*planpb.Expr{count(DeepCopyExpr(agg.GroupBy[0]))}
		}},
		{name: "left join keeps groups without a match", edit: func(_ *QueryBuilder, join, _, _ *planpb.Node) {
			join.JoinType, join.IsRightJoin = planpb.Node_LEFT, false
		}},
		{name: "key is an aggregate", edit: func(_ *QueryBuilder, join, agg, _ *planpb.Node) {
			join.OnList[0].GetF().Args[0].GetCol().RelPos = agg.BindingTags[1]
		}},
		{name: "text group key", edit: func(_ *QueryBuilder, join, agg, probe *planpb.Node) {
			// Text keys of one group can differ, for example in case.
			text := planpb.Type{Id: int32(types.T_varchar), Width: 10}
			agg.GroupBy[0].Typ, probe.TableDef.Cols[0].Typ = text, text
			for _, arg := range join.OnList[0].GetF().Args {
				arg.Typ = text
			}
		}},
		{name: "computed group key", edit: func(_ *QueryBuilder, _, agg, _ *planpb.Node) {
			agg.GroupBy = append(agg.GroupBy, count(DeepCopyExpr(agg.GroupBy[0])))
		}},
		{name: "computed argument", edit: func(_ *QueryBuilder, _, agg, _ *planpb.Node) {
			agg.AggList = []*planpb.Expr{count(count(DeepCopyExpr(agg.GroupBy[0])))}
		}},
		{name: "aggregate that can fail", edit: func(_ *QueryBuilder, _, agg, _ *planpb.Node) {
			agg.AggList[0].GetF().Func.Obj = function.EncodeOverloadID(function.JSON_OBJECTAGG, 0)
		}},
		{name: "grouping set", edit: func(_ *QueryBuilder, _, agg, _ *planpb.Node) { agg.GroupingFlag = []bool{false} }},
		{name: "limited groups", edit: func(_ *QueryBuilder, _, agg, _ *planpb.Node) { agg.Limit = makePlan2Int64ConstExprWithType(1) }},
		{name: "limited groups below a filter", edit: func(b *QueryBuilder, join, agg, _ *planpb.Node) {
			agg.Limit = makePlan2Int64ConstExprWithType(1)
			b.qry.Nodes = append(b.qry.Nodes, &planpb.Node{NodeId: 4, NodeType: planpb.Node_FILTER, Children: []int32{3}})
			join.Children[0] = 4
		}},
		{name: "groups that another join would NULL-extend", edit: func(b *QueryBuilder, join, _, probe *planpb.Node) {
			other := DeepCopyNode(b.qry.Nodes[1])
			other.NodeId, other.BindingTags = 4, []int32{14}
			lower := &planpb.Node{NodeId: 5, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_RIGHT, IsRightJoin: true, Children: []int32{3, 4},
				OnList: []*planpb.Expr{makeRuntimeFilterTestEq(probe.TableDef.Cols[0].Typ, 11, 14, 0, 0)},
				Stats:  &planpb.Stats{Outcnt: 1000000, HashmapStats: &planpb.HashMapStats{Shuffle: true}}}
			b.qry.Nodes = append(b.qry.Nodes, other, lower)
			join.Children[0] = 5
		}},
		{name: "groups on the kept side of another join", want: true, edit: func(b *QueryBuilder, join, _, probe *planpb.Node) {
			other := DeepCopyNode(probe)
			other.NodeId, other.BindingTags = 4, []int32{14}
			lower := &planpb.Node{NodeId: 5, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_RIGHT, IsRightJoin: true, Children: []int32{4, 3},
				OnList: []*planpb.Expr{makeRuntimeFilterTestEq(probe.TableDef.Cols[0].Typ, 14, 11, 0, 0)},
				Stats:  &planpb.Stats{Outcnt: 1000000, HashmapStats: &planpb.HashMapStats{Shuffle: true}}}
			other.ProjectList = []*planpb.Expr{GetColExpr(probe.TableDef.Cols[0].Typ, 14, 0)}
			b.qry.Nodes = append(b.qry.Nodes, other, lower)
			join.Children[0] = 5
		}},
		{name: "limited input", edit: func(_ *QueryBuilder, _, _, probe *planpb.Node) { probe.Limit = makePlan2Int64ConstExprWithType(1) }},
		{name: "shared aggregate", edit: func(b *QueryBuilder, _, _, _ *planpb.Node) { b.qry.Nodes[1].Children = []int32{3} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newAggregateRuntimeFilterTestBuilder(t)
			join, agg, probe := b.qry.Nodes[2], b.qry.Nodes[3], b.qry.Nodes[0]
			if tc.edit != nil {
				tc.edit(b, join, agg, probe)
			}
			b.generateRuntimeFilters(2)
			if !tc.want {
				require.Empty(t, join.RuntimeFilterBuildList)
				require.Empty(t, probe.RuntimeFilterProbeList)
				return
			}
			require.Len(t, join.RuntimeFilterBuildList, 1)
			require.Len(t, probe.RuntimeFilterProbeList, 1)
			require.Equal(t, probe.BindingTags[0], probe.RuntimeFilterProbeList[0].Expr.GetCol().RelPos)
			tags, safe := DeepOrdinaryRuntimeFilterTags(b.qry)
			require.True(t, safe)
			require.Equal(t, []int32{join.RuntimeFilterBuildList[0].Tag}, tags)
			b.forceJoinOnOneCN(2, false)
			require.False(t, probe.Stats.ForceOneCN, "an optional filter must not move the scan to one CN")
		})
	}
}

func TestAggregateArgumentIsTotal(t *testing.T) {
	b := newAggregateRuntimeFilterTestBuilder(t)
	col := func(oid types.T, width int32) *planpb.Expr {
		return GetColExpr(planpb.Type{Id: int32(oid), Width: width}, 1, 0)
	}
	bind := func(name string, args ...*planpb.Expr) *planpb.Expr {
		expr, err := BindFuncExprImplByPlanExpr(b.GetContext(), name, args)
		require.NoError(t, err)
		return expr
	}
	cast := func(arg *planpb.Expr, oid types.T, width int32) *planpb.Expr {
		expr, err := appendCastBeforeExpr(b.GetContext(), arg, planpb.Type{Id: int32(oid), Width: width})
		require.NoError(t, err)
		return expr
	}
	name := col(types.T_varchar, 20)
	for _, tc := range []struct {
		name string
		expr *planpb.Expr
		want bool
	}{
		{"column", name, true},
		{"literal", makePlan2StringConstExprWithType(" "), true},
		{"concat of text and an integer", bind("concat", name, makePlan2StringConstExprWithType(" "), col(types.T_int32, 0)), true},
		{"nested concat", bind("concat", bind("concat", name, name), col(types.T_int64, 0)), true},
		{"integer as wide text", cast(col(types.T_int64, 0), types.T_varchar, 30), true},
		{"integer as narrow text", cast(col(types.T_int64, 0), types.T_varchar, 3), false},
		{"binary data as text", cast(col(types.T_varbinary, 10), types.T_varchar, 40), false},
		{"concat of JSON", bind("concat", name, col(types.T_json, 0)), false},
		{"concat of a cast that can fail", bind("concat", name, cast(name, types.T_int32, 0)), false},
		{"text as an integer", cast(name, types.T_int32, 0), false},
		{"division", bind("/", col(types.T_int32, 0), col(types.T_int32, 0)), false},
		{"volatile", bind("concat", name, bind("uuid")), false},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, aggregateArgumentIsTotal(tc.expr)) })
	}
}
