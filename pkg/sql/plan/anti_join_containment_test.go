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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

type antiContainmentTestConfig struct {
	reversed                bool
	emptyBindingTags        bool
	bareScans               bool
	outerComputedProjection bool
	differentObject         bool
	disconnectedKey         bool
	nonPlain                bool
	computedProjection      bool
	multiTable              bool
	unsafePredicate         bool
}

func TestRemoveImpliedAntiJoin(t *testing.T) {
	tests := []struct {
		name   string
		config antiContainmentTestConfig
		want   bool
	}{
		{name: "contained inner witness", want: true},
		{name: "contained outer witness", config: antiContainmentTestConfig{reversed: true}, want: true},
		{name: "empty scan binding tags", config: antiContainmentTestConfig{emptyBindingTags: true}, want: true},
		{name: "bare scans infer key tags", config: antiContainmentTestConfig{bareScans: true}, want: true},
		{name: "different witness source", config: antiContainmentTestConfig{differentObject: true}},
		{name: "disconnected membership key", config: antiContainmentTestConfig{disconnectedKey: true}},
		{name: "inner join is not plain", config: antiContainmentTestConfig{nonPlain: true}},
		{name: "computed inner projection fails closed", config: antiContainmentTestConfig{computedProjection: true}},
		{name: "computed outer projection fails closed", config: antiContainmentTestConfig{reversed: true, outerComputedProjection: true}},
		{name: "multi table witness fails closed", config: antiContainmentTestConfig{multiTable: true}},
		{name: "unsafe removed predicate", config: antiContainmentTestConfig{unsafePredicate: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder, outerID, innerID, xID := makeAntiContainmentTestPlan(t, test.config)
			changed := builder.removeImpliedAntiJoins(outerID)
			require.Equal(t, test.want, changed)
			outer := builder.qry.Nodes[outerID]
			if test.want {
				require.Equal(t, xID, outer.Children[0])
				return
			}
			require.Equal(t, innerID, outer.Children[0])
		})
	}
}

func TestAntiContainmentRejectsVolatilePredicate(t *testing.T) {
	random, err := BindFuncExprImplByPlanExpr(context.Background(), "rand", nil)
	require.NoError(t, err)
	predicate, err := BindFuncExprImplByPlanExpr(context.Background(), ">", []*planpb.Expr{
		random, semiContainmentTestColumn(20, 1),
	})
	require.NoError(t, err)
	require.False(t, antiContainmentSafePredicateExpr(predicate))
}

func TestImpliedAntiJoinPlanRewrite(t *testing.T) {
	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		select count(*)
		from supplier s
		where not exists (
			select 1 from partsupp ps
			where ps.ps_suppkey = s.s_suppkey and ps.ps_availqty > 0
		)
		and not exists (
			select 1 from partsupp ps where ps.ps_suppkey = s.s_suppkey
		)`)
	require.NoError(t, err)
	query := logicPlan.GetQuery()
	require.Equal(t, 1, countReachableAntiJoins(query))
	require.Equal(t, 1, countReachableTableScans(query, "partsupp"))

	control, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		select count(*)
		from supplier s
		where not exists (
			select 1 from partsupp ps where ps.ps_suppkey = s.s_suppkey
		)`)
	require.NoError(t, err)
	require.Equal(t, 1, countReachableAntiJoins(control.GetQuery()))
}

func TestImpliedAntiJoinRejectsIndependentWitnesses(t *testing.T) {
	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		select count(*)
		from supplier s
		where not exists (
			select 1 from partsupp ps
			where ps.ps_suppkey = s.s_suppkey and ps.ps_availqty > 0
		)
		and not exists (
			select 1 from partsupp ps
			where ps.ps_suppkey = s.s_suppkey and ps.ps_availqty < 0
		)`)
	require.NoError(t, err)
	require.Equal(t, 2, countReachableAntiJoins(logicPlan.GetQuery()))
}

func countReachableAntiJoins(query *planpb.Query) int {
	count := 0
	for nodeID := range cteReachablePlanNodes(query) {
		node := query.Nodes[nodeID]
		if node.NodeType == planpb.Node_JOIN && node.JoinType == planpb.Node_ANTI {
			count++
		}
	}
	return count
}

func makeAntiContainmentTestPlan(
	t *testing.T,
	config antiContainmentTestConfig,
) (*QueryBuilder, int32, int32, int32) {
	t.Helper()
	query := &planpb.Query{}
	appendNode := func(node *planpb.Node) int32 {
		node.NodeId = int32(len(query.Nodes))
		query.Nodes = append(query.Nodes, node)
		return node.NodeId
	}
	scan := func(object int64, tag int32) int32 {
		node := &planpb.Node{
			NodeType:    planpb.Node_TABLE_SCAN,
			BindingTags: []int32{tag},
			ObjRef:      &planpb.ObjectRef{Obj: object, ObjName: "t"},
			TableDef:    &planpb.TableDef{Name: "t"},
		}
		if config.emptyBindingTags {
			node.BindingTags = nil
			node.ProjectList = []*planpb.Expr{semiContainmentTestColumn(tag, 0)}
		}
		if config.bareScans {
			node.BindingTags = nil
			node.ProjectList = nil
		}
		return appendNode(node)
	}
	filter := func(child int32, tag int32, unsafe bool) int32 {
		predicate := semiContainmentTestComparison(t, ">", tag, 1, tag, 2)
		if unsafe {
			predicate = &planpb.Expr{
				Typ: planpb.Type{Id: int32(types.T_bool)},
				Expr: &planpb.Expr_F{F: &planpb.Function{
					Func: &planpb.ObjectRef{Obj: -1, ObjName: "unsafe"},
					Args: []*planpb.Expr{semiContainmentTestColumn(tag, 1)},
				}},
			}
		}
		return appendNode(&planpb.Node{
			NodeType: planpb.Node_FILTER, Children: []int32{child},
			FilterList: []*planpb.Expr{predicate},
		})
	}

	xID := scan(3, 30)
	aRoot := scan(1, 10)
	if config.reversed {
		aRoot = filter(aRoot, 10, false)
	}
	bObject := int64(1)
	if config.differentObject {
		bObject = 2
	}
	bRoot := scan(bObject, 20)
	if config.multiTable {
		extra := scan(2, 21)
		bRoot = appendNode(&planpb.Node{
			NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER,
			Children: []int32{bRoot, extra},
			OnList:   []*planpb.Expr{semiContainmentTestComparison(t, "=", 20, 0, 21, 0)},
		})
	}
	if !config.reversed {
		bRoot = filter(bRoot, 20, config.unsafePredicate)
	}

	innerKeyPos := int32(0)
	if config.disconnectedKey {
		innerKeyPos = 1
	}
	innerID := appendNode(&planpb.Node{
		NodeType: planpb.Node_JOIN, JoinType: planpb.Node_ANTI,
		Children: []int32{xID, bRoot},
		OnList:   []*planpb.Expr{semiContainmentTestComparison(t, "=", 30, 0, 20, innerKeyPos)},
	})
	if config.nonPlain {
		inner := query.Nodes[innerID]
		inner.Limit = &planpb.Expr{}
	}
	if config.computedProjection {
		inner := query.Nodes[innerID]
		inner.ProjectList = []*planpb.Expr{semiContainmentTestComparison(t, "=", 30, 0, 30, 0)}
	}
	outerID := appendNode(&planpb.Node{
		NodeType: planpb.Node_JOIN, JoinType: planpb.Node_ANTI,
		Children: []int32{innerID, aRoot},
		OnList:   []*planpb.Expr{semiContainmentTestComparison(t, "=", 30, 0, 10, 0)},
	})
	if config.outerComputedProjection {
		outer := query.Nodes[outerID]
		outer.ProjectList = []*planpb.Expr{semiContainmentTestComparison(t, "=", 30, 0, 30, 0)}
	}
	return &QueryBuilder{qry: query}, outerID, innerID, xID
}

func TestImpliedAntiJoinRejectsProjectedDifferentKeys(t *testing.T) {
	// Two correlated NOT EXISTS witnesses can project different columns of
	// the same physical table into the same slot of their derived
	// relations. Slot-position equality does not prove the keys are the
	// same column: merging these witnesses admits rows that violate the
	// removed membership condition.
	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		select count(*)
		from supplier s
		where not exists (
			select 1 from (select ps_suppkey from partsupp) p
			where p.ps_suppkey = s.s_suppkey
		)
		and not exists (
			select 1 from (select ps_availqty from partsupp) q
			where q.ps_availqty = s.s_suppkey
		)`)
	require.NoError(t, err)
	require.Equal(t, 2, countReachableAntiJoins(logicPlan.GetQuery()))
}

func TestImpliedAntiJoinKeepsProjectedSameKey(t *testing.T) {
	// Positive control: both witnesses project the same full-width,
	// original-order column list, so slot positions preserve their lineage
	// to the underlying columns and the contained witness is still implied.
	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		select count(*)
		from supplier s
		where not exists (
			select 1 from (select ps_partkey, ps_suppkey, ps_availqty, ps_supplycost, ps_comment from partsupp) p
			where p.ps_suppkey = s.s_suppkey and p.ps_availqty > 0
		)
		and not exists (
			select 1 from (select ps_partkey, ps_suppkey, ps_availqty, ps_supplycost, ps_comment from partsupp) q
			where q.ps_suppkey = s.s_suppkey
		)`)
	require.NoError(t, err)
	require.Equal(t, 1, countReachableAntiJoins(logicPlan.GetQuery()))
}

func TestImpliedAntiJoinKeepsReorderedSameKey(t *testing.T) {
	// Reordered projections still merge when both witnesses use the same
	// reorder: the slot-lineage check resolves each referenced slot to its
	// underlying column on both sides, so the keys are provably the same
	// column and the contained witness is still implied.
	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		select count(*)
		from supplier s
		where not exists (
			select 1 from (select ps_suppkey, ps_partkey from partsupp) p
			where p.ps_suppkey = s.s_suppkey and p.ps_partkey > 0
		)
		and not exists (
			select 1 from (select ps_suppkey, ps_partkey from partsupp) q
			where q.ps_suppkey = s.s_suppkey
		)`)
	require.NoError(t, err)
	require.Equal(t, 1, countReachableAntiJoins(logicPlan.GetQuery()))
}
