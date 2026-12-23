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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestInSubqueryEliminatesUnobservedSort(t *testing.T) {
	const membership = " from bvt_test1.t1 l where l.a in (select "
	for _, tt := range []struct {
		name  string
		sql   string
		plain string
		outer int
	}{
		{"count and sum", "select count(*), sum(l.a)" + membership + "r.a from bvt_test2.t2 r order by r.a)", "select count(*), sum(l.a)" + membership + "r.a from bvt_test2.t2 r)", 0},
		{"descending without aggregate", "select l.a" + membership + "r.a from bvt_test2.t2 r order by r.a desc)", "select l.a" + membership + "r.a from bvt_test2.t2 r)", 0},
		{"alias and hidden key", "select l.a" + membership + "r.a as k from bvt_test2.t2 r order by k desc, r.b)", "select l.a" + membership + "r.a as k from bvt_test2.t2 r)", 0},
		{"ordinal and outer order", "select l.a" + membership + "r.a from bvt_test2.t2 r order by 1) order by l.b desc", "select l.a" + membership + "r.a from bvt_test2.t2 r) order by l.b desc", 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			plain, outer := inSubquerySortCounts(t, tt.plain)
			require.Zero(t, plain)
			require.Equal(t, tt.outer, outer)
			inner, outer := inSubquerySortCounts(t, tt.sql)
			require.Equal(t, plain, inner, "the membership input has the same order demand as the unsorted control")
			require.Equal(t, tt.outer, outer)
		})
	}
}

func TestInSubqueryRetainsObservableOrUnsafeSort(t *testing.T) {
	const from = "select l.a from bvt_test1.t1 l where "
	const right = "(select r.a from bvt_test2.t2 r "
	for _, tt := range []struct {
		name string
		sql  string
	}{
		{"limit", from + "l.a in " + right + "order by r.a limit 2)"},
		{"offset", from + "l.a in " + right + "order by r.a limit 2 offset 1)"},
		{"correlation", from + "l.a in " + right + "where r.b = l.b order by r.a)"},
		{"window", from + "l.a in (select row_number() over (order by r.a) as k from bvt_test2.t2 r order by k)"},
		{"not in", from + "l.a not in " + right + "order by r.a)"},
		{"wrapped not", from + "not (l.a in " + right + "order by r.a))"},
		{"any", from + "l.a = any " + right + "order by r.a)"},
		{"value expression", "select l.a in " + right + "order by r.a) from bvt_test1.t1 l"},
		{"or expression", from + "l.a in " + right + "order by r.a) or l.b = 1"},
		{"derived join input", "select l.a from bvt_test1.t1 l join " + right + "order by r.a) s on l.a = s.a"},
		{"volatile hidden key", from + "l.a in " + right + "order by rand())"},
		{"failing hidden key", from + "l.a in " + right + "order by regexp_substr('a', cast(r.b as varchar)))"},
		{"calculated member", from + "l.a in (select r.a + 1 from bvt_test2.t2 r order by r.b)"},
		{"calculated left operand", from + "l.a + 1 in " + right + "order by r.b)"},
		{"join below sort", from + "l.a in (select r.a from bvt_test2.t2 r left join bvt_test2.t3 x on r.a = x.a order by x.a)"},
		{"distinct below sort", from + "l.a in (select distinct r.a from bvt_test2.t2 r order by r.a)"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			inner, _ := inSubquerySortCounts(t, tt.sql)
			require.Positive(t, inner)
		})
	}
}

func TestInSubqueryRetainsSortForNestedLocks(t *testing.T) {
	const inner = "select l.a from bvt_test1.t1 l where l.a in (select r.a from bvt_test2.t2 r order by r.a)"
	for _, tt := range []struct {
		name, lock string
		want       int
	}{
		{"without a lock", "", 0},
		{"for update", " for update", 1},
		{"for share", " for share", 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Run("membership block", func(t *testing.T) {
				sql := "select d.a from (" + inner + tt.lock + ") d"
				sorts, _ := inSubquerySortCounts(t, sql)
				require.Equal(t, tt.want, sorts)
			})
			t.Run("enclosing block", func(t *testing.T) {
				sql := "select e.a from (select d.a from (" + inner + ") d" + tt.lock + ") e"
				sorts, _ := inSubquerySortCounts(t, sql)
				require.Equal(t, tt.want, sorts)
			})
		})
	}
}

func inSubquerySortCounts(t *testing.T, sql string) (inner, outer int) {
	t.Helper()
	logical, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
	require.NoError(t, err)
	query := logical.GetQuery()
	require.NotNil(t, query)
	var foundInner bool
	for _, node := range reachableNodes(query) {
		if node.NodeType == planpb.Node_TABLE_SCAN && node.ObjRef.GetSchemaName() == "bvt_test2" {
			foundInner = true
		}
		if node.NodeType != planpb.Node_SORT {
			continue
		}
		var hasInner, hasOuter bool
		for id := range reachableNodeIDsFrom(query, node.NodeId) {
			n := query.Nodes[id]
			if n.NodeType != planpb.Node_TABLE_SCAN {
				continue
			}
			switch n.ObjRef.GetSchemaName() {
			case "bvt_test1":
				hasOuter = true
			case "bvt_test2":
				hasInner = true
			}
		}
		if hasOuter {
			outer++
		} else if hasInner {
			inner++
		}
	}
	require.True(t, foundInner, "right source must remain reachable")
	return
}

func TestInSubquerySortOwnershipAndLineage(t *testing.T) {
	const (
		leftID int32 = iota
		scanID
		keysID
		sortID
		resultID
		markID
		rootID
	)
	const leftTag, scanTag, keysTag, resultTag = 10, 11, 12, 13
	for _, tt := range []struct {
		name   string
		change func(*QueryBuilder)
	}{
		{name: "exclusive input"},
		{"shared MARK", func(b *QueryBuilder) { b.qry.Nodes[rootID].Children = append(b.qry.Nodes[rootID].Children, markID) }},
		{"shared Sort in the same step", func(b *QueryBuilder) { b.qry.Nodes[rootID].Children = append(b.qry.Nodes[rootID].Children, sortID) }},
		{"shared result across steps", func(b *QueryBuilder) { b.qry.Steps = append(b.qry.Steps, resultID) }},
		{"shared key projection", func(b *QueryBuilder) { b.qry.Steps = append(b.qry.Steps, keysID) }},
		{"shared scan", func(b *QueryBuilder) { b.qry.Steps = append(b.qry.Steps, scanID) }},
		{"unreachable MARK", func(b *QueryBuilder) { b.qry.Steps = []int32{resultID} }},
		{"stale MARK input", func(b *QueryBuilder) { b.qry.Nodes[markID].Children[1] = keysID }},
		{"stale result input", func(b *QueryBuilder) { b.qry.Nodes[resultID].Children[0] = keysID }},
		{"projected Sort", func(b *QueryBuilder) { b.qry.Nodes[sortID].ProjectList = b.qry.Nodes[resultID].ProjectList }},
		{"foreign sort key", func(b *QueryBuilder) { b.qry.Nodes[sortID].OrderBy[0].Expr.GetCol().RelPos = scanTag }},
		{"foreign projected column", func(b *QueryBuilder) { b.qry.Nodes[keysID].ProjectList[0].GetCol().RelPos = leftTag }},
		{"sort key out of bounds", func(b *QueryBuilder) { b.qry.Nodes[sortID].OrderBy[0].Expr.GetCol().ColPos = 1 }},
		{"scan column out of bounds", func(b *QueryBuilder) { b.qry.Nodes[keysID].ProjectList[0].GetCol().ColPos = 1 }},
		{"mismatched sort type", func(b *QueryBuilder) { b.qry.Nodes[sortID].OrderBy[0].Expr.Typ.Width++ }},
		{"mismatched scan type", func(b *QueryBuilder) { b.qry.Nodes[scanID].TableDef.Cols[0].Typ.Width++ }},
		{"hint", func(b *QueryBuilder) { handleOptimizerHints("subqueryPredicatePlanning=1", b) }},
		{"for update", func(b *QueryBuilder) { b.isForUpdate = true }},
		{"found rows", func(b *QueryBuilder) { b.sqlCalcFoundRows = true }},
		{"DML", func(b *QueryBuilder) { b.qry.StmtType = planpb.Query_DELETE }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			typ := makePlan2Int64ConstExprWithType(0).Typ
			outer := GetColExpr(typ, leftTag, 0)
			equality, err := BindFuncExprImplByPlanExpr(context.Background(), "=", []*planpb.Expr{
				outer, GetColExpr(typ, resultTag, 0),
			})
			require.NoError(t, err)
			nodes := []*planpb.Node{
				{NodeId: leftID, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{leftTag}},
				{NodeId: scanID, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{scanTag},
					TableDef: &planpb.TableDef{TableType: catalog.SystemOrdinaryRel, Cols: []*planpb.ColDef{{Typ: typ}}}},
				{NodeId: keysID, NodeType: planpb.Node_PROJECT, Children: []int32{scanID}, BindingTags: []int32{keysTag},
					ProjectList: []*planpb.Expr{GetColExpr(typ, scanTag, 0)}},
				{NodeId: sortID, NodeType: planpb.Node_SORT, Children: []int32{keysID},
					OrderBy: []*planpb.OrderBySpec{{Expr: GetColExpr(typ, keysTag, 0)}}},
				{NodeId: resultID, NodeType: planpb.Node_PROJECT, Children: []int32{sortID}, BindingTags: []int32{resultTag},
					ProjectList: []*planpb.Expr{GetColExpr(typ, keysTag, 0)}},
				{NodeId: markID, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_MARK,
					Children: []int32{leftID, resultID}, OnList: []*planpb.Expr{equality}},
				{NodeId: rootID, NodeType: planpb.Node_PROJECT, Children: []int32{markID}},
			}
			builder := &QueryBuilder{qry: &planpb.Query{StmtType: planpb.Query_SELECT, Nodes: nodes, Steps: []int32{rootID}}}
			builder.recordInSubquerySort(markID, resultID, outer)
			require.Len(t, builder.inSubquerySorts, 1)
			if tt.change != nil {
				tt.change(builder)
			}
			if tt.change == nil {
				builder.removeInSubquerySorts()
				require.Equal(t, []int32{keysID}, nodes[resultID].Children)
				require.Equal(t, []int32{leftID, resultID}, nodes[markID].Children)
				require.Same(t, equality, nodes[markID].OnList[0])
				return
			}
			before := builder.qry.String()
			builder.removeInSubquerySorts()
			require.Equal(t, before, builder.qry.String())
		})
	}
}
