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

package mysql

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestCreatePropertyGraphSyntax(t *testing.T) {
	const sql = `CREATE PROPERTY GRAPH IF NOT EXISTS Db1.Org_Graph
	  VERTEX TABLES (
	    employee AS people KEY (id) LABEL person PROPERTIES (name, title AS role) LABEL staff NO PROPERTIES,
	    dept KEY (org, id)
	  )
	  EDGE TABLES (
	    employee AS reports KEY (id)
	      SOURCE KEY (id) REFERENCES people (id)
	      DESTINATION KEY (manager_id) REFERENCES people (id)
	      LABEL reports_to NO PROPERTIES
	  )`
	stmt, err := ParseOne(context.Background(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	g, ok := stmt.(*tree.CreatePropertyGraph)
	require.True(t, ok, "%T", stmt)
	require.True(t, g.IfNotExists)
	require.Equal(t, tree.Identifier("db1"), g.Name.SchemaName)
	require.Equal(t, tree.Identifier("org_graph"), g.Name.ObjectName)
	require.Equal(t, []string{"dept", "employee"}, g.BaseTableNames())
	require.Len(t, g.Vertices, 2)
	people := g.Vertices[0]
	require.Equal(t, tree.Identifier("employee"), people.Table)
	require.Equal(t, tree.Identifier("people"), people.Alias)
	require.Equal(t, tree.IdentifierList{"id"}, people.Key)
	require.Len(t, people.Labels, 2)
	require.Equal(t, []tree.GraphProperty{{Column: "name"}, {Column: "title", Alias: "role"}}, people.Labels[0].Properties)
	require.Nil(t, people.Labels[1].Properties)
	dept := g.Vertices[1]
	require.Empty(t, dept.Alias)
	require.Equal(t, tree.IdentifierList{"org", "id"}, dept.Key)
	require.Empty(t, dept.Labels)
	require.Len(t, g.Edges, 1)
	edge := g.Edges[0]
	require.Equal(t, tree.IdentifierList{"id"}, edge.Source.Columns)
	require.Equal(t, tree.Identifier("people"), edge.Destination.Vertex)
	require.Equal(t, tree.IdentifierList{"manager_id"}, edge.Destination.Columns)
	require.Equal(t, tree.IdentifierList{"id"}, edge.Destination.ReferencedKey)

	formatted := tree.String(g, dialect.MYSQL)
	require.True(t, strings.HasPrefix(formatted, "create property graph if not exists db1.org_graph vertex tables ("), formatted)
	again, err := ParseOne(context.Background(), formatted, 1)
	require.NoError(t, err, formatted)
	defer again.Free()
	require.Equal(t, formatted, tree.String(again, dialect.MYSQL))
}

func TestPropertyGraphStatementSyntax(t *testing.T) {
	for sql, want := range map[string]string{
		"DROP PROPERTY GRAPH g":                      "drop property graph g",
		"drop property graph if exists db1.g":        "drop property graph if exists db1.g",
		"SHOW CREATE PROPERTY GRAPH g":               "show create property graph g",
		"show create property graph db1.g":           "show create property graph db1.g",
		"SHOW PROPERTY GRAPHS":                       "show property graphs",
		"show property graphs from db1":              "show property graphs from db1",
		"show property graphs in db1":                "show property graphs from db1",
		"grant select on property graph db1.g to r1": "grant select on property graph db1.g to r1",
		"revoke select on property graph g from r1":  "revoke select on property graph g from r1",
		"create property graph g vertex tables (t as v key (id) label l properties (a))": "create property graph g vertex tables (t as v key (id) label l properties (a))",
	} {
		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, sql)
		require.Equal(t, want, tree.String(stmt, dialect.MYSQL), sql)
		stmt.Free()
	}
	for _, sql := range []string{
		"show property tables",
		"create property graph g",
		"create property graph g edge tables (t as e key (id) source key (a) references v (id) destination key (b) references v (id) label l no properties)",
		"drop property g",
	} {
		_, err := ParseOne(context.Background(), sql, 1)
		require.Error(t, err, sql)
	}
}

// The declaration words are non-reserved, and GRAPHS is not a keyword at all:
// existing names keep their meaning.
func TestGraphKeywordsRemainIdentifiers(t *testing.T) {
	for _, sql := range []string{
		"create table graph (source int, destination int, label varchar(10), edge int, vertex int, property int, graphs int)",
		"select source, destination, label, edge, vertex, property, graph, graphs from graph as label",
		"select g.source from graph g join property p on g.edge = p.vertex where g.label = 'x'",
		"select * from generate_series(1, 3) as source",
		"show columns from property",
	} {
		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, sql)
		stmt.Free()
	}
}

// Before CREATE PROPERTY GRAPH these words were bare identifiers. Positions
// that accept only ID-like names (function calls, role names and Iceberg
// refs) must still accept them, as must the ordinary identifier positions.
func TestGraphKeywordsKeepBareIdentifierPositions(t *testing.T) {
	templates := []string{
		// ID-only positions: generic_function_name, role_name, iceberg_ref_name.
		"select {w}(1)",
		"select {w}(a, b) from t",
		"create role {w}",
		"drop role {w}",
		"grant select on table t to {w}",
		"grant {w} to u1",
		"revoke {w} from u1",
		"set role {w}",
		"alter role {w} rename to r2",
		"alter role {w} add rule \"select 1\" on table db.t",
		"show rules on role {w}",
		"select * from t for iceberg ref {w}",
		// Ordinary identifier positions.
		"select a {w} from t",
		"select * from t {w}",
		"select * from db.{w}",
		"with {w} as (select 1) select * from {w}",
		"select count({w}) from t group by {w} having {w} > 1 order by {w}",
		"insert into t ({w}) values (1)",
		"update t set {w} = 1 where {w} = 2",
		"alter table t rename column a to {w}",
		"create index {w} on t ({w})",
		"create user {w} identified by 'x'",
		"prepare {w} from 'select 1'",
		"create account {w} admin_name 'a' identified by 'b'",
	}
	for _, w := range []string{"graph", "property", "vertex", "edge", "label", "source", "destination"} {
		for _, tpl := range templates {
			sql := strings.ReplaceAll(tpl, "{w}", w)
			stmt, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err, sql)
			stmt.Free()
		}
	}
}
