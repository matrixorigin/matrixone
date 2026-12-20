// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"fmt"
	"strings"
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// recursiveStepContext gives the TPC-H tables their sizes at scale factor 1,
// with a distinct key in every row.
type recursiveStepContext struct {
	*MockCompilerContext
	cache *StatsCache
}

func (c *recursiveStepContext) GetStatsCache() *StatsCache { return c.cache }

func (c *recursiveStepContext) Stats(obj *planpb.ObjectRef, _ *Snapshot) (*statsinfo.StatsInfo, error) {
	if obj == nil {
		return nil, nil
	}
	rows := map[string]float64{"lineitem": 6_000_000, "orders": 1_500_000, "customer": 150_000, "partsupp": 800_000, "nation": 25}[obj.ObjName]
	stats := NewStatsInfo()
	stats.TableCnt, stats.BlockNumber = rows, int64(rows/8192)+1
	for _, col := range c.tables[obj.ObjName].Cols {
		stats.NdvMap[col.Name] = rows
	}
	return stats, nil
}

// The joins of a recursive step with large tables on their leading keys start
// at the previous round, so that each can look its keys up.
func TestRecursiveStepJoinOrder(t *testing.T) {
	for _, tc := range []struct{ name, step, want string }{
		{"one table", "select o_custkey from r join orders on o_orderkey = r.k", "(r orders)"},
		{"chain of keys", "select c_nationkey from r, orders, customer where o_orderkey = r.k and c_custkey = o_custkey", "((r orders) customer)"},
		{"written the other way round", "select c_nationkey from customer, orders, r where c_custkey = o_custkey and o_orderkey = r.k", "((r orders) customer)"},
		{"both tables by the key of the round", "select o_custkey from r, orders, customer where o_orderkey = r.k and c_custkey = r.k", "((r orders) customer)"},
		{"leading key column of a composite key", "select l_partkey from r, lineitem, orders where l_orderkey = r.k and o_orderkey = l_partkey", "((r lineitem) orders)"},
		{"filtered round", "select c_nationkey from r, orders, customer where o_orderkey = r.k and c_custkey = o_custkey and r.k < 100", "((r orders) customer)"},
		// nation is small, so a hash table on it costs nothing.
		{"small table after the lookups", "select n_regionkey from r, orders, customer, nation where o_orderkey = r.k and c_custkey = o_custkey and n_nationkey = c_nationkey", "(((r orders) customer) nation)"},
		// No lookup by o_custkey, which is no key: the ordinary order.
		{"not the leading key", "select c_nationkey from r, orders, customer where o_custkey = r.k and c_custkey = o_custkey", "(r (orders customer))"},
		// A join on the whole primary key adds no rows, so it goes before the
		// lookup, which can add rows.
		{"small table on the round before the lookup", "select ps_suppkey from partsupp, r, nation where ps_partkey = r.k and n_nationkey = r.k", "((r nation) partsupp)"},
		{"large table on the round before the lookup", "select ps_suppkey from partsupp, r, customer where ps_partkey = r.k and c_custkey = r.k", "((r customer) partsupp)"},
		{"small tables on both ends of the lookup", "select n2.n_nationkey from partsupp, nation n1, nation n2, r where n1.n_nationkey = r.k and ps_partkey = n1.n_nationkey and n2.n_nationkey = ps_suppkey", "(((r nation) partsupp) nation)"},
		{"small table by another column", "select ps_suppkey from partsupp, r, nation where ps_partkey = r.k and n_regionkey = r.k", "((r partsupp) nation)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The keys of the round have the type of the keys that it is joined on.
			first := "select o_orderkey from orders where o_orderkey = 1"
			if strings.Contains(tc.step, "partsupp") {
				first = "select c_custkey from customer where c_custkey = 1"
			}
			sql := "with recursive r(k) as (" + first + " union " + tc.step + ") select count(*) from r"
			ctx := &recursiveStepContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t)), cache: NewStatsCache()}
			p, err := BuildPlan(ctx, parseRecursiveStep(t, sql), false, nil)
			require.NoError(t, err)
			query := p.GetQuery()
			var shape func(id int32) string
			shape = func(id int32) string {
				node := query.Nodes[id]
				switch node.NodeType {
				case planpb.Node_RECURSIVE_SCAN:
					return "r"
				case planpb.Node_TABLE_SCAN:
					return node.TableDef.Name
				case planpb.Node_JOIN:
					return fmt.Sprintf("(%s %s)", shape(node.Children[0]), shape(node.Children[1]))
				}
				require.Len(t, node.Children, 1, node.NodeType.String())
				return shape(node.Children[0])
			}
			var steps []string
			for _, step := range query.Steps {
				for _, node := range query.Nodes {
					if node.NodeType == planpb.Node_RECURSIVE_CTE && len(node.SourceStep) == 2 && node.SourceStep[1] < int32(len(query.Steps)) && query.Steps[node.SourceStep[1]] == step {
						steps = append(steps, shape(step))
					}
				}
			}
			require.Equal(t, []string{tc.want}, steps, strings.TrimSpace(sql))
		})
	}
}

func parseRecursiveStep(t *testing.T, sql string) tree.Statement {
	t.Helper()
	stmt, err := mysql.ParseOne(t.Context(), sql, 1)
	require.NoError(t, err)
	t.Cleanup(stmt.Free)
	return stmt
}
