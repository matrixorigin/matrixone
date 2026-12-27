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

	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestUncorrelatedExistsWitnessPlanning(t *testing.T) {
	const outer = "select count(*), sum(p_partkey) from part p where "
	for _, tc := range []struct {
		name, sql string
		pruned    bool
		bound     bool
	}{
		{"scalar count", outer + "exists (select count(*) from lineitem)", true, false},
		{"scalar count string literal", outer + "exists (select count('*') from lineitem)", true, false},
		{"nullable witness", outer + "exists (select l_comment from lineitem)", false, true},
		{"literal witness", outer + "exists (select 1 from lineitem)", false, true},
		{"having", outer + "exists (select count(*) from lineitem having count(*) > 0)", false, false},
		{"grouped", outer + "exists (select count(*) from lineitem group by l_partkey)", false, false},
		{"disjunction", outer + "p_partkey = 7 or exists (select count(*) from lineitem)", false, false},
		{"distinct aggregate", outer + "exists (select count(distinct l_partkey) from lineitem)", false, false},
		{"distinct witness", outer + "exists (select distinct l_comment from lineitem)", false, false},
		{"limit zero", outer + "exists (select count(*) from lineitem limit 0)", false, false},
		{"ordered pagination", outer + "exists (select l_comment from lineitem order by l_orderkey limit 2 offset 1)", false, false},
		{"correlated witness", outer + "exists (select l_comment from lineitem l where l.l_partkey = p.p_partkey)", false, false},
		{"fallible count input", outer + "exists (select count(*) from lineitem where l_orderkey + 9223372036854775807 > 0)", false, false},
		{"fallible witness", outer + "exists (select l_orderkey + 9223372036854775807 from lineitem)", false, false},
		{"volatile witness", outer + "exists (select rand() from lineitem)", false, false},
		{"negative", outer + "not exists (select count(*) from lineitem)", false, false},
		{"projected", "select exists (select l_comment from lineitem) from part", false, false},
		{"plain group witness", outer + "exists (select l_partkey from lineitem group by l_partkey)", false, true},
		{"plain group literal", outer + "exists (select 1 from lineitem group by l_partkey, l_suppkey)", false, true},
		// A filtered witness can bound a misestimated selective scan to one reader.
		{"filtered plain group keeps grouping", outer + "exists (select l_partkey from lineitem where l_orderkey > 1 group by l_partkey)", false, false},
		{"filtered plain group literal keeps grouping", outer + "exists (select 1 from lineitem where l_orderkey > 1 group by l_partkey, l_suppkey)", false, false},
		{"fallible group key", outer + "exists (select 1 from lineitem group by l_orderkey + 9223372036854775807)", false, false},
		{"fallible group projection", outer + "exists (select l_partkey + 9223372036854775807 from lineitem group by l_partkey)", false, false},
		{"group having", outer + "exists (select l_partkey from lineitem group by l_partkey having l_partkey > 1)", false, false},
		{"group rollup", outer + "exists (select l_partkey from lineitem group by l_partkey with rollup)", false, false},
		{"group cube", outer + "exists (select l_partkey from lineitem group by cube(l_partkey))", false, false},
		{"group grouping sets", outer + "exists (select l_partkey from lineitem group by grouping sets((l_partkey)))", false, false},
		{"group grouping sets with empty set", outer + "exists (select l_partkey from lineitem group by grouping sets((l_partkey), ()))", false, false},
		{"group aggregate", outer + "exists (select l_partkey, max(l_suppkey) from lineitem group by l_partkey)", false, false},
		{"distinct group", outer + "exists (select distinct l_partkey from lineitem group by l_partkey)", false, false},
		{"negative group", outer + "not exists (select l_partkey from lineitem group by l_partkey)", false, false},
		{"correlated group", outer + "exists (select l_partkey from lineitem l where l.l_partkey = p.p_partkey group by l_partkey)", false, false},
		{"group over join", outer + "exists (select l_partkey from lineitem join supplier on l_suppkey = s_suppkey group by l_partkey)", false, false},
		{"scalar count truth", "select 1 where (select count(*) from lineitem where l_orderkey > 1) > 0", false, true},
		{"fallible scalar count truth", "select 1 where (select count(*) from lineitem where l_orderkey + 9223372036854775807 > 0) > 0", false, false},
		{"group over derived", outer + "exists (select x from (select l_partkey as x from lineitem limit 10) d group by x)", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := NewMockOptimizer(false, newPlanTestProcess(t))
			p, err := runOneStmt(opt, t, tc.sql)
			require.NoError(t, err)
			query := p.GetQuery()
			if tc.pruned {
				require.Zero(t, countReachableTableScans(query, "lineitem"))
				require.False(t, reachableNodeType(query, pb.Node_JOIN))
				require.Equal(t, 1, reachableNodeTypeCount(query, pb.Node_AGG))
				require.True(t, hasExistsPrivilegeCarrier(query, "lineitem"))
				return
			}

			requireExistsWitnessBound(t, query, tc.bound)
		})
	}
}

// requireExistsWitnessBound checks whether a SEMI build side is a LIMIT 1
// witness without an AGG.
func requireExistsWitnessBound(t *testing.T, query *pb.Query, bound bool) {
	t.Helper()
	require.Positive(t, countReachableTableScans(query, "lineitem"))
	semi, boundedBuild, witnessAgg := false, false, false
	require.NoError(t, pb.WalkQueryNodes(query, func(_ int32, node *pb.Node) error {
		if node.NodeType == pb.Node_JOIN && node.JoinType == pb.Node_SEMI && !node.IsRightJoin {
			semi = true
			build := query.Nodes[node.Children[1]]
			witnessAgg = witnessAgg || subtreeHasNodeType(query, node.Children[1], pb.Node_AGG)
			// LIMIT can move through a projection onto the scan.
			for {
				limit, literal := getLiteralUint64(build.Limit)
				if literal && limit == 1 {
					boundedBuild = true
					break
				}
				if build.NodeType != pb.Node_PROJECT || len(build.Children) != 1 {
					break
				}
				build = query.Nodes[build.Children[0]]
			}
		}
		return nil
	}))
	require.Equal(t, bound, boundedBuild)
	if bound {
		require.True(t, semi)
		require.False(t, witnessAgg)
	}
}

// A prepared parameter inside the witness keeps today's plan; a parameter
// only in the outer query does not block the rewrite.
func TestUncorrelatedExistsPlainGroupWitnessPrepared(t *testing.T) {
	const outer = "select count(*), sum(p_partkey) from part p where "
	for _, tc := range []struct {
		name, sql string
		bound     bool
	}{
		{"no parameter", outer + "exists (select l_partkey from lineitem group by l_partkey)", true},
		{"outer parameter", outer + "p_partkey > ? and exists (select l_partkey from lineitem group by l_partkey)", true},
		{"projection parameter", outer + "exists (select ? from lineitem group by l_partkey)", false},
		{"group key parameter", outer + "exists (select 1 from lineitem group by l_partkey, ?)", false},
		// Not bound because the witness is filtered, independent of the parameter.
		{"inner where parameter", outer + "exists (select l_partkey from lineitem where l_partkey > ? group by l_partkey)", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
			stmts, err := mysql.Parse(ctx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			p, err := BuildPlan(ctx, stmts[0], true, nil)
			require.NoError(t, err)
			requireExistsWitnessBound(t, p.GetQuery(), tc.bound)
		})
	}
}

func subtreeHasNodeType(q *pb.Query, id int32, typ pb.Node_NodeType) bool {
	node := q.Nodes[id]
	if node.NodeType == typ {
		return true
	}
	for _, child := range node.Children {
		if subtreeHasNodeType(q, child, typ) {
			return true
		}
	}
	return false
}

func hasExistsPrivilegeCarrier(q *pb.Query, table string) bool {
	for _, node := range q.Nodes {
		if IsValidationPrivilegeCarrier(node) && node.GetObjRef().GetObjName() == table {
			return true
		}
	}
	return false
}

func TestUncorrelatedCountExistsPreparedDependency(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	stmts, err := mysql.Parse(ctx.GetContext(),
		"select p_partkey from part where p_partkey > ? and exists (select count(*) from lineitem)", 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	query, err := NewBaseOptimizer(ctx).Optimize(stmts[0], true, nil)
	require.NoError(t, err)
	require.Zero(t, countReachableTableScans(query, "lineitem"))
	require.True(t, hasExistsPrivilegeCarrier(query, "lineitem"))
	require.Contains(t, query.CatalogDependencies, &pb.ObjectRef{
		Obj:        int64(ctx.tables["lineitem"].TblId),
		SchemaName: "tpch",
		ObjName:    "lineitem",
	})
}
