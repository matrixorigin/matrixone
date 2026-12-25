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
	"slices"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestScalarMaxProductCountElimination(t *testing.T) {
	for _, tc := range []struct {
		name, output, join, right, tail string
		max, hint                       string
		keepProduct, prepared, bigint   bool
		wantParams                      int
	}{
		{name: "filtered both sides INT", right: "where r.r_regionkey>0", tail: " where t.n_nationkey>0"},
		{name: "filtered both sides BIGINT", right: "where r.r_regionkey>0", tail: " where t.n_nationkey>0", bigint: true},
		{name: "conjunction with exact narrowed literals", right: "where r.r_regionkey>0 and r.r_regionkey < 10", tail: " where t.n_nationkey>0"},
		{name: "plain scans"},
		{name: "prepared no markers", right: "where r.r_regionkey>0", tail: " where t.n_nationkey>0", bigint: true, prepared: true},
		{name: "prepared left marker", tail: " where t.n_nationkey>?", keepProduct: true, prepared: true, wantParams: 1},
		{name: "prepared right marker", right: "where r.r_regionkey>?", keepProduct: true, prepared: true, wantParams: 1},
		{name: "left volatile and overflow predicates", tail: " where rand() = 2 and (t.n_nationkey + 1) <> 0", keepProduct: true},
		{name: "left overflow and volatile predicates", tail: " where (t.n_nationkey + 1) <> 0 and rand() = 2", keepProduct: true},
		{name: "distinct MAX", max: "max(distinct r.r_regionkey) as ignored", keepProduct: true},
		{name: "multiple right aggregates", max: "max(r.r_regionkey) as ignored, min(r.r_regionkey) as another", keepProduct: true},
		{name: "aggregate hint", hint: "aggPushDown=1", keepProduct: true},
		{name: "left HAVING", tail: " having count(*)>0", keepProduct: true},
		{name: "right HAVING", right: "having max(r.r_regionkey)>0", keepProduct: true},
		{name: "right grouping", right: "group by r.r_regionkey", keepProduct: true},
		{name: "right limit", right: "limit 0", keepProduct: true},
		{name: "right offset", right: "limit 1 offset 1", keepProduct: true},
		{name: "right volatile filter", right: "where rand() > 0.1", keepProduct: true},
		{name: "right fallible filter", right: "where r.r_regionkey + 2147483647 > 0", keepProduct: true},
		{name: "right value observed", output: "count(s.ignored)", keepProduct: true},
		{name: "string star", output: "count('*')", keepProduct: true},
		{name: "left output grouping", output: "t.n_nationkey, count(*)", tail: " group by t.n_nationkey", keepProduct: true},
		{name: "left wrapper", join: "left join", tail: " on true", keepProduct: true},
		{name: "conditioned join", join: "join", tail: " on true", keepProduct: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			if tc.bigint {
				mock.ctxt.tables["nation"].Cols[0].Typ = types.T_int64.ToType().PlanType()
				mock.ctxt.tables["region"].Cols[0].Typ = types.T_int64.ToType().PlanType()
			}
			if tc.hint != "" {
				setPlanTestGlobalVariable(t, mock.CurrentContext().GetProcess().GetService(), "optimizer_hints", tc.hint)
			}
			output, join, max := tc.output, tc.join, tc.max
			if output == "" {
				output = "count(*) as c"
			}
			if join == "" {
				join = "cross join"
			}
			if max == "" {
				max = "max(r.r_regionkey) as ignored"
			}
			sql := "select " + output + " from nation t " + join +
				" (select " + max + " from region r " + tc.right + ") s" + tc.tail
			p := buildScalarMaxProductCountTest(t, mock, sql, tc.prepared)
			require.Equal(t, tc.keepProduct, reachablePlanHasNodeType(p.GetQuery(), plan.Node_JOIN))
			schemas, params, err := ResetPreparePlan(mock.CurrentContext(), p)
			require.NoError(t, err)
			require.Len(t, params, tc.wantParams)
			if tc.keepProduct {
				return
			}
			q := p.GetQuery()
			require.Equal(t, []string{"c"}, q.Headings)
			root := q.Nodes[q.Steps[0]]
			require.Equal(t, int32(types.T_int64), root.ProjectList[0].Typ.Id)
			require.True(t, root.ProjectList[0].Typ.NotNullable)
			uses := (&QueryBuilder{qry: q}).nodeUseCounts(q.Steps)
			aggCount := 0
			for id := range uses {
				node := q.Nodes[id]
				require.NotEqual(t, "region", node.GetObjRef().GetObjName())
				if node.NodeType == plan.Node_AGG {
					aggCount++
				}
			}
			require.Equal(t, 1, aggCount)
			require.True(t, slices.ContainsFunc(q.Nodes, func(n *plan.Node) bool {
				return n.NodeType == plan.Node_TABLE_SCAN && n.GetObjRef().GetObjName() == "region" &&
					n.ExtraOptions == validationPrivilegeCarrierExtraOptions && uses[n.NodeId] == 0
			}))
			require.True(t, slices.ContainsFunc(schemas, func(obj *plan.ObjectRef) bool {
				return obj.ObjName == "region"
			}))
		})
	}
}

func buildScalarMaxProductCountTest(t *testing.T, mock *MockOptimizer, sql string, prepared bool) *Plan {
	t.Helper()
	ctx := mock.CurrentContext()
	stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(ctx, stmt, prepared, nil)
	require.NoError(t, err)
	return p
}

func TestScalarMaxProductCountRejectsUnexpectedBoundState(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(project, join, right, scan *plan.Node)
	}{
		{name: "original binding"},
		{name: "hidden right value", mutate: func(project, join, right, scan *plan.Node) {
			project.PhysicalEqualityKeyList = []*plan.Expr{GetColExpr(right.ProjectList[0].Typ, right.BindingTags[0], 0)}
		}},
		{name: "duplicate tag producer", mutate: func(project, join, right, scan *plan.Node) {
			project.BindingTags[0] = right.BindingTags[0]
		}},
		{name: "shared input", mutate: func(project, join, right, scan *plan.Node) {
			join.Children[1] = join.Children[0]
		}},
		{name: "wrong result slot", mutate: func(project, join, right, scan *plan.Node) {
			project.ProjectList[0].GetCol().ColPos = 1
		}},
		{name: "join filter", mutate: func(project, join, right, scan *plan.Node) {
			join.FilterList = []*plan.Expr{makePlan2BoolConstExprWithType(true)}
		}},
		{name: "right plugin catalog dependency", mutate: func(project, join, right, scan *plan.Node) {
			scan.TableDef.Indexes = append(scan.TableDef.Indexes, &plan.IndexDef{
				IndexAlgo: catalog.MOIndexFullTextAlgo.ToString(), IndexTableName: "right_fulltext_index",
			})
		}},
		{name: "source step", mutate: func(project, join, right, scan *plan.Node) {
			right.SourceStep = []int32{0}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			ctx := mock.CurrentContext()
			stmt, err := mysql.ParseOne(ctx.GetContext(),
				"select count(*) from nation t cross join (select max(r_regionkey) from region) s", 1)
			require.NoError(t, err)
			defer stmt.Free()
			builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, true)
			builder.zeroScalarPolicy = zeroScalarExecutable
			root, err := builder.bindSelect(stmt.(*tree.Select), NewBindContext(builder, nil), true)
			require.NoError(t, err)
			builder.qry.Steps = []int32{root}
			project := builder.qry.Nodes[root]
			count := builder.qry.Nodes[project.Children[0]]
			join := builder.qry.Nodes[count.Children[0]]
			require.Equal(t, plan.Node_JOIN, join.NodeType)
			right := builder.qry.Nodes[join.Children[1]]
			if tc.mutate == nil {
				builder.eliminateScalarMaxProductCount(root)
				require.Len(t, builder.validationPrivilegeCarriers, 1)
				return
			}
			max := builder.qry.Nodes[right.Children[0]]
			scan := builder.qry.Nodes[max.Children[0]]
			require.Equal(t, plan.Node_TABLE_SCAN, scan.NodeType)
			tc.mutate(project, join, right, scan)
			before := proto.Clone(builder.qry).(*plan.Query)
			builder.eliminateScalarMaxProductCount(root)
			require.True(t, proto.Equal(before, builder.qry), "rejected rewrite modified the query")
			require.Empty(t, builder.validationPrivilegeCarriers)
		})
	}
}

func TestScalarMaxProductCountNarrowLiteralProof(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	ctx := mock.CurrentContext()
	stmt, err := mysql.ParseOne(ctx.GetContext(),
		"select max(r_regionkey) from region where r_regionkey>0 and r_regionkey<10", 1)
	require.NoError(t, err)
	defer stmt.Free()
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, true)
	builder.zeroScalarPolicy = zeroScalarExecutable
	root, err := builder.bindSelect(stmt.(*tree.Select), NewBindContext(builder, nil), true)
	require.NoError(t, err)
	agg := builder.qry.Nodes[builder.qry.Nodes[root].Children[0]]
	filter := builder.qry.Nodes[agg.Children[0]]
	require.Equal(t, plan.Node_FILTER, filter.NodeType)
	scan := builder.qry.Nodes[filter.Children[0]]
	for _, predicate := range filter.FilterList {
		require.True(t, scalarMaxProductLocalFilter(predicate, scan, true), "%s", predicate)
		require.True(t, scalarMaxProductTotalPredicate(predicate), "%s", predicate)
		require.False(t, builder.containsStatementInvariantFilterDiagnostic(predicate), "%s", predicate)
	}
}
