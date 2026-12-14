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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

// A view over GRAPH_TABLE reads its rows through the graph, so it depends on
// the graph and on every base table the graph reads. Each is recorded once,
// with its relation kind, whichever role in the graph a table plays.
func TestGraphTableViewRecordsGraphAndBaseTables(t *testing.T) {
	compiler := newGraphTestCompiler(t, graphEmployeeDDL, graphReportsDDL)
	registerGraph(t, compiler, graphOrgDecl)
	registerGraph(t, compiler, graphSplitDecl)
	const managers = "graph_table(%s match (e is person)-[is reports_to]->(m is person) columns (e.name as name, m.name as manager_name))"
	type relation struct{ name, kind string }
	graph := func(name string) relation { return relation{name, catalog.SystemGraphRel} }
	table := func(name string) relation { return relation{name, catalog.SystemOrdinaryRel} }
	for _, tc := range []struct {
		name, query string
		want        []relation
	}{
		{
			// pgq_employee is both the vertex and the edge table.
			name:  "edge table is the vertex table",
			query: "select * from " + fmt.Sprintf(managers, "org_graph"),
			want:  []relation{graph("org_graph"), table("pgq_employee")},
		},
		{
			name:  "separate edge table",
			query: "select * from " + fmt.Sprintf(managers, "split_graph"),
			want:  []relation{graph("split_graph"), table("pgq_employee"), table("pgq_reports")},
		},
		{
			name: "two graphs over a shared table",
			query: "select a.name, b.manager_name from " + fmt.Sprintf(managers, "org_graph") + " a join " +
				fmt.Sprintf(managers, "split_graph") + " b on a.name = b.name",
			want: []relation{graph("org_graph"), graph("split_graph"), table("pgq_employee"), table("pgq_reports")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := "create view v as " + tc.query
			root := &rootSQLCompilerContext{MockCompilerContext: compiler, rootSQL: sql}
			p, err := BuildPlan(root, parseGraphStatement(t, compiler, sql), false, nil)
			require.NoError(t, err)
			var data ViewData
			require.NoError(t, json.Unmarshal([]byte(p.GetDdl().GetCreateView().GetTableDef().GetViewSql().GetView()), &data))
			got := make([]relation, 0, len(data.Dependencies))
			for _, dependency := range data.Dependencies {
				require.Equal(t, "tpch", dependency.DatabaseName, dependency.RelationName)
				got = append(got, relation{dependency.RelationName, dependency.RelationKind})
			}
			require.ElementsMatch(t, tc.want, got)
		})
	}
}
