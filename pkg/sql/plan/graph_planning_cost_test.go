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
	"fmt"
	"runtime"
	"strings"
	"testing"

	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

// graphShortestPaths returns a pattern of n path searches with conditions
// conditions: half read no variable, half the start of the first search.
func graphShortestPaths(n, conditions int) string {
	var paths, where []string
	for i := 0; i < n; i++ {
		paths = append(paths, fmt.Sprintf("any shortest (a%d)-[is reports_to]->*(b%d)", i, i))
	}
	for i := 0; i < conditions; i++ {
		if i%2 == 0 {
			where = append(where, fmt.Sprintf("%d <> -1", i))
		} else {
			where = append(where, fmt.Sprintf("a0.name <> 'x%d'", i))
		}
	}
	return "select * from graph_table(split_graph match " + strings.Join(paths, ", ") +
		" where " + strings.Join(where, " and ") + " columns (a0.name as n))"
}

// graphBalancedAnd returns n conditions over the ends of a one-edge pattern,
// joined by AND as a balanced tree.
func graphBalancedAnd(lo, hi int) string {
	if hi-lo == 1 {
		return fmt.Sprintf("a.name <> 'x%d'", lo)
	}
	mid := (lo + hi) / 2
	return "(" + graphBalancedAnd(lo, mid) + " and " + graphBalancedAnd(mid, hi) + ")"
}

// graphPlanBytes returns the bytes allocated to plan sql once.
func graphPlanBytes(t *testing.T, compiler CompilerContext, sql string, budget graphPlanBudget) (uint64, error) {
	g := firstGraphTable(t, parseGraphStatement(t, compiler, sql))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	b := NewQueryBuilder(pb.Query_SELECT, compiler, false, true)
	b.graphBudget = &budget
	_, err := b.bindGraphTable(g, NewBindContext(b, nil))
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc, err
}

// Placing the conditions of the graph predicate does not take work for every
// pair of a search and a condition. The node budget here stops planning at the
// first search, so that only the placement grows with the number of searches.
func TestGraphShortestPlacementIsLinear(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphSplitDecl)
	budget := graphPlanBudget{extensions: graphCandidateBudget, branches: graphBranchBudget, nodes: 1}
	bytes := func(paths int) uint64 {
		n, err := graphPlanBytes(t, compiler, graphShortestPaths(paths, 512), budget)
		require.ErrorContains(t, err, "plan node budget exceeded")
		return n
	}
	bytes(4) // warm up
	few, many := bytes(16), bytes(64)
	t.Logf("%d bytes for 16 searches, %d for 64", few, many)
	require.Less(t, float64(many)/float64(few), 2.0, "%d bytes for 16 searches, %d for 64", few, many)
}

// A pattern without a path search keeps its predicate as written: a balanced
// tree of conditions is not rebuilt into a list, which the binder splits in
// quadratic time.
func TestGraphTablePredicateKeepsShape(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphSplitDecl)
	bytes := func(conditions int) uint64 {
		sql := "select * from graph_table(split_graph match (a)-[is reports_to]->(b) where " + graphBalancedAnd(0, conditions) + " columns (a.name as n))"
		n, err := graphPlanBytes(t, compiler, sql, newGraphPlanBudget())
		require.NoError(t, err)
		return n
	}
	bytes(64) // warm up
	few, many := bytes(2048), bytes(8192)
	t.Logf("%d bytes for 2048 conditions, %d for 8192", few, many)
	require.Less(t, float64(many)/float64(few), 6.0, "%d bytes for 2048 conditions, %d for 8192", few, many)
}

func BenchmarkGraphShortestPlanning(b *testing.B) {
	split := newGraphTestCompiler(b, graphEmployeeDDL, graphReportsDDL)
	registerGraph(b, split, graphSplitDecl)
	for _, c := range []struct {
		name     string
		compiler CompilerContext
		sql      string
	}{
		{"searches=700/conditions=4000", split, graphShortestPaths(700, 4000)},
		{"searches=64/conditions=256", split, graphShortestPaths(64, 256)},
		{"searches=8/conditions=64", split, graphShortestPaths(8, 64)},
		{"ordinary/balanced=8192", split, "select * from graph_table(split_graph match (a)-[is reports_to]->(b) where " + graphBalancedAnd(0, 8192) + " columns (a.name as n))"},
	} {
		b.Run(c.name, func(b *testing.B) {
			stmt, err := mysql.ParseOne(c.compiler.GetContext(), c.sql, 1)
			require.NoError(b, err)
			defer stmt.Free()
			for range b.N {
				_, err = BuildPlan(c.compiler, stmt, false, nil)
			}
			if err != nil {
				b.Logf("%v", err)
			}
		})
	}
}
