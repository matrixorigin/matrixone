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

package mysql

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestGraphTableOneHopSyntax(t *testing.T) {
	const query = `SELECT * FROM GRAPH_TABLE (
        org_graph MATCH (e IS person WHERE e.name = 'Alice')
        -[IS reports_to]->(m IS person) COLUMNS (m.name AS manager_name))`
	stmt, err := ParseOne(context.Background(), query, 1)
	require.NoError(t, err)
	defer stmt.Free()
	from := func(s tree.Statement) *tree.AliasedTableExpr {
		clause := s.(*tree.Select).Select.(*tree.SelectClause)
		return clause.From.Tables[0].(*tree.JoinTableExpr).Left.(*tree.AliasedTableExpr)
	}
	table := from(stmt)
	require.Empty(t, table.As.Alias)
	g := table.Expr.(*tree.GraphTable)
	require.Equal(t, "org_graph", g.Graph.Origin())
	require.Equal(t, "e", g.Source.Variable.Origin())
	require.Equal(t, "person", g.Source.Labels[0].Origin())
	require.IsType(t, &tree.ComparisonExpr{}, g.Source.Where.Expr)
	require.Nil(t, g.Where)
	require.Len(t, g.Hops, 1)
	require.Nil(t, g.Hops[0].Edge.Variable)
	require.Equal(t, "reports_to", g.Hops[0].Edge.Labels[0].Origin())
	require.Equal(t, "m", g.Hops[0].Destination.Variable.Origin())
	require.Equal(t, "manager_name", g.Columns[0].As.Origin())
	formatted := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithSingleQuoteString())
	again, err := ParseOne(context.Background(), formatted, 1)
	require.NoError(t, err, formatted)
	defer again.Free()
	require.Equal(t, formatted, tree.StringWithOpts(again, dialect.MYSQL, tree.WithSingleQuoteString()))

	mixed, err := ParseOne(context.Background(), strings.NewReplacer("(e IS", "(E IS", "e.name", "E.name").Replace(query), 0)
	require.NoError(t, err)
	defer mixed.Free()
	source := from(mixed).Expr.(*tree.GraphTable).Source
	require.Equal(t, "E", source.Variable.Compare())
	require.Equal(t, source.Variable.Compare(), source.Where.Expr.(*tree.ComparisonExpr).Left.(*tree.UnresolvedName).TblName())

	for _, sql := range []string{
		"select graph_table from graph_table",
		"select graph_table(x) from t",
		"select * from graph_table(1) as t",
		"select json_col->'$.a' from t",
	} {
		other, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, sql)
		other.Free()
	}

	for _, malformed := range []string{
		strings.Replace(query, "GRAPH_TABLE", "other_function", 1),
		strings.Replace(query, "]->", "]=>", 1),
		strings.Replace(query, "(m IS person)", "(m IS )", 1),
	} {
		_, err := ParseOne(context.Background(), malformed, 1)
		require.Error(t, err, malformed)
	}
}

func TestCreatePropertyGraphSyntax(t *testing.T) {
	const sql = "CREATE PROPERTY GRAPH Org VERTEX TABLES (Staff AS people KEY (site, id) LABEL person PROPERTIES (name AS display_name)) " +
		"EDGE TABLES (Reports AS reporting KEY (edge_id) SOURCE KEY (site, emp) REFERENCES people (site, id) " +
		"DESTINATION KEY (site, boss) REFERENCES people (site, id) LABEL reports_to NO PROPERTIES, " +
		"Staff AS peers KEY (site, id) SOURCE KEY (site, id) REFERENCES people (site, id) " +
		"DESTINATION KEY (site, id) REFERENCES people (site, id) LABEL peer NO PROPERTIES)"
	stmt, err := ParseOne(t.Context(), sql, 0)
	require.NoError(t, err)
	defer stmt.Free()
	g := stmt.(*tree.CreatePropertyGraph)
	require.Equal(t, tree.Identifier("Org"), g.Name)
	require.Equal(t, []string{"Reports", "Staff"}, g.BaseTableNames())
	require.Equal(t, tree.Identifier("Staff"), g.Vertices[0].Table)
	require.Equal(t, []tree.GraphProperty{{Column: "name", Alias: "display_name"}}, g.Vertices[0].Labels[0].Properties)
	require.Equal(t, tree.IdentifierList{"site", "boss"}, g.Edges[0].Destination.Columns)
	require.Equal(t, tree.IdentifierList{"site", "id"}, g.Edges[0].Destination.ReferencedKey)
	formatted := tree.String(g, dialect.MYSQL)
	again, err := ParseOne(t.Context(), formatted, 0)
	require.NoError(t, err)
	defer again.Free()
	require.Equal(t, stmt, again)
	// The new grammar words remain usable as unquoted SQL identifiers.
	other, err := ParseOne(t.Context(), "select property, graph, vertex, edge, source, destination, label from graph", 1)
	require.NoError(t, err)
	other.Free()
}

func TestGraphChainSyntax(t *testing.T) {
	const query = "select * from graph_table(g match (a is v)-[is x]->(b is v where b.id > 2)<-[r is y]-(c is v)-[is z]-(a is v) where a.id = c.id columns(r.id as edge_id))"
	stmt, err := ParseOne(t.Context(), query, 1)
	require.NoError(t, err)
	defer stmt.Free()
	clause := stmt.(*tree.Select).Select.(*tree.SelectClause)
	g := clause.From.Tables[0].(*tree.JoinTableExpr).Left.(*tree.AliasedTableExpr).Expr.(*tree.GraphTable)
	require.Len(t, g.Hops, 3)
	require.Equal(t, tree.GraphOutgoing, g.Hops[0].Direction)
	require.NotNil(t, g.Hops[0].Destination.Where)
	require.Equal(t, tree.GraphIncoming, g.Hops[1].Direction)
	require.Equal(t, tree.GraphEither, g.Hops[2].Direction)
	require.Equal(t, "a", g.Hops[2].Destination.Variable.Compare())
	formatted := tree.String(g, dialect.MYSQL)
	again, err := ParseOne(t.Context(), "select * from "+formatted, 1)
	require.NoError(t, err)
	defer again.Free()
	require.Equal(t, tree.String(stmt, dialect.MYSQL), tree.String(again, dialect.MYSQL))
	for _, bad := range []string{"<-[r is y]->(c is v)", "<-[r is y]-", "-[r is y]->{2}(c is v)"} {
		_, err := ParseOne(t.Context(), strings.Replace(query, "<-[r is y]-(c is v)", bad, 1), 1)
		require.Error(t, err)
	}
	arithmetic, err := ParseOne(t.Context(), "select 1<-2", 1)
	require.NoError(t, err)
	arithmetic.Free()
}

func TestGraphLabelSyntax(t *testing.T) {
	const ddl = "create property graph g vertex tables (staff as v key(id) label employee properties(id) label contractor no properties)"
	const edges = " edge tables (staff as e key(id) source key(id) references v(id) destination key(id) references v(id) label reports no properties label mentors properties(id))"
	const vertex = "select * from graph_table(g match (v) columns(v.id as id))"
	const walk = "select * from graph_table(g match (v is employee|contractor|employee)-[r is reports|`has|pipe`]->(w) columns(r.id as id))"
	for _, sql := range []string{ddl, ddl + edges, vertex, walk, "select 1 | 2"} {
		stmt, err := ParseOne(t.Context(), sql, 1)
		require.NoError(t, err, sql)
		formatted := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithQuoteIdentifier())
		again, err := ParseOne(t.Context(), formatted, 1)
		require.NoError(t, err, formatted)
		require.Equal(t, formatted, tree.StringWithOpts(again, dialect.MYSQL, tree.WithQuoteIdentifier()))
		again.Free()
		stmt.Free()
	}
	for _, bad := range []string{"employee|", "|employee", "employee||contractor"} {
		_, err := ParseOne(t.Context(), strings.Replace(walk, "employee|contractor|employee", bad, 1), 1)
		require.Error(t, err, bad)
	}
}
