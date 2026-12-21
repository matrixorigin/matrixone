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

package sqlintegration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// A start predicate of ANY SHORTEST with a subquery sees the properties of the
// start, as in a fixed-length pattern: a table the subquery declares does not
// hide it, a name in the subquery does not reach a column that is no property,
// and a path that no edge can take still binds it.
func TestGraphTableAnyShortestStartFilterScope(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists pgq_start_scope")
		pgExec(t, ctx, conn, "create database pgq_start_scope", "use pgq_start_scope",
			"create table node (id bigint primary key, name varchar(8), secret int)", "insert into node values (1, 'a', 10), (2, 'b', 20)",
			"create table link (id int primary key, src bigint, dst bigint)", "insert into link values (1, 1, 2), (2, 2, 1)",
			"create property graph net vertex tables (node as node key (id) label node properties (id, name)) edge tables "+
				"(link as link key (id) source key (src) references node (id) destination key (dst) references node (id) label link no properties)",
			"create table firm (id bigint primary key)", "insert into firm values (1)",
			"create table human (id bigint primary key)", "insert into human values (5)",
			"create table owns (id int primary key, src bigint, dst bigint)", "insert into owns values (1, 5, 1)",
			"create property graph estate vertex tables (firm as firm key (id) label firm properties (id), human as human key (id) label human properties (id)) edge tables "+
				"(owns as owns key (id) source key (src) references human (id) destination key (dst) references firm (id) label owns no properties)")
		const shortest, fixed = "any shortest (a %s)-[is link]->*(b)", "(a %s)-[is link]->{0,2}(b)"

		// A table of the subquery does not hide the start, whatever its alias.
		for _, alias := range []string{"x", "`start vertex`", "`start filter`", "start", "start_1"} {
			require.Equal(t, []string{"1|1", "1|2"}, graphRows(t, ctx, conn, "select * from graph_table(net match any shortest (a where exists (select 1 from node as "+
				alias+" where a.id = 1))-[is link]->*(b) columns (a.id as a, b.id as b)) order by a, b"), alias)
		}
		require.Equal(t, []string{"1|1", "1|2"}, graphRows(t, ctx, conn, "select * from graph_table(net match any shortest "+
			"(a where a.id in (select src from link where id = 1 and dst = a.id + 1))-[is link]->*(b) columns (a.id as a, b.id as b)) order by a, b"))
		// Beside a condition without a subquery, which still limits the search.
		require.Equal(t, []string{"1|1", "1|2"}, graphRows(t, ctx, conn, "select * from graph_table(net match any shortest (a where a.id <= 2 and "+
			"exists (select 1 from node as `start vertex` where a.id = 1))-[is link]->*(b) columns (a.id as a, b.id as b)) order by a, b"))
		_, err = conn.ExecContext(ctx, "select * from graph_table(estate match any shortest (a is firm where a.id = 1 and exists (select 1 from missing_table))-[is owns]->+(b) columns (a.id as a))")
		require.ErrorContains(t, err, "missing_table")
		// The same holds for a condition of the graph predicate.
		require.Equal(t, []string{"1|1", "1|2"}, graphRows(t, ctx, conn, "select * from graph_table(net match any shortest (a)-[is link]->*(b) "+
			"where exists (select 1 from node as `start vertex` where a.id = 1) columns (a.id as a, b.id as b)) order by a, b"))

		for _, pattern := range []string{shortest, fixed} {
			// A name in the subquery does not reach a column that is no property.
			for column, predicate := range map[string]string{"name": "name = 'a'", "secret": "secret = 10"} {
				_, err := conn.ExecContext(ctx, "select * from graph_table(net match "+fmt.Sprintf(pattern, "where exists (select 1 from link l where "+predicate+")")+" columns (a.id as a))")
				require.ErrorContains(t, err, "column "+column+" does not exist", pattern)
			}
			// A path no edge can take still binds the predicate.
			_, err := conn.ExecContext(ctx, "select * from graph_table(estate match "+fmt.Sprintf(strings.Replace(pattern, "link", "owns", 1), "is firm where exists (select 1 from missing_table)")+
				" columns (a.id as a))")
			require.ErrorContains(t, err, "missing_table", pattern)
			// Its subqueries keep the names of their outputs.
			for _, predicate := range []string{"where (select a.id order by id) = 1", "where (select a.id as id order by id) = 1",
				"where exists (select 1 from (select a.id) t where t.id = 1)", "where (select a.id union all select 0 order by id desc limit 1) = 1"} {
				query := "select distinct a, b from graph_table(net match " + fmt.Sprintf(pattern, predicate) + " columns (a.id as a, b.id as b)) order by a, b"
				require.Equal(t, []string{"1|1", "1|2"}, graphRows(t, ctx, conn, query), query)
			}
			_, err = conn.ExecContext(ctx, "select * from graph_table(net match "+fmt.Sprintf(pattern, "where exists (select a.id, t.n as id from (select 2 as n) t order by id)")+" columns (a.id as a))")
			require.ErrorContains(t, err, "ambiguous", pattern)
		}

		// A subquery that reads the enclosing query through a subquery of its
		// own: the one start with an edge to o reaches two vertices with any
		// number of edges, and one with exactly one, as in plain SQL over a
		// derived table.
		for pattern, want := range map[string][]string{
			"any shortest (a %s)-[is link]->*(b)":     {"1|2", "2|2"},
			"any shortest (a %s)-[is link]->+(b)":     {"1|2", "2|2"},
			"any shortest (a %s)-[is link]->{1,1}(b)": {"1|1", "2|1"},
			"(a %s)-[is link]->{1,1}(b)":              {"1|1", "2|1"},
		} {
			for _, predicate := range []string{"where exists (select 1 from link r where r.dst = o.id and r.src = a.id)", "where a.id in (select src from link r where r.dst = o.id)"} {
				query := "select o.id, (select count(*) from graph_table(net match " + fmt.Sprintf(pattern, predicate) + " columns (a.id as a)) g) from node o order by o.id"
				require.Equal(t, want, graphRows(t, ctx, conn, query), query)
			}
		}
		require.Equal(t, []string{"1|1", "2|1"}, graphRows(t, ctx, conn, "select o.id, (select count(*) from (select a.id from node a where exists (select 1 from link r where r.dst = o.id and r.src = a.id)) g) from node o order by o.id"))
		// A subquery that reads the enclosing query directly works.
		require.Equal(t, []string{"1|4", "2|0"}, graphRows(t, ctx, conn, "select o.id, (select count(*) from graph_table(net match any shortest (a where "+
			"exists (select 1 where o.id = 1))-[is link]->*(b) columns (a.id as a)) g) from node o order by o.id"))

		// A condition without a subquery still limits where the search starts,
		// also beside one with a subquery, so a search within the depth limit
		// stays within it.
		pgExec(t, ctx, conn, "create table chain (id bigint primary key, src bigint, dst bigint)", "insert into chain values (1, 1, 2), (2, 2, 3)",
			"create property graph line vertex tables (node as node key (id) label node properties (id)) edge tables "+
				"(chain as link key (id) source key (src) references node (id) destination key (dst) references node (id) label link no properties)",
			"insert into node values (3, 'c', 30)", "set cte_max_recursion_depth = 1")
		reach := "select count(*) from graph_table(line match any shortest (a where %s)-[is link]->*(b) columns (a.id as a)) g"
		for _, predicate := range []string{"a.id = 2", "a.id = 2 and exists (select 1 from chain r where r.src = a.id)", "a.id = 2 and a.id in (select 2)"} {
			require.Equal(t, []string{"2"}, graphRows(t, ctx, conn, fmt.Sprintf(reach, predicate)), predicate)
		}
		// So does one with a subquery alone, also with a volatile function,
		// which the search evaluates before it starts.
		for predicate, want := range map[string]string{"a.id in (select 2)": "2", "a.id = (select max(src) from chain)": "2",
			"exists (select 1 from chain r where r.src = a.id and r.dst = 3)": "2", "rand() < (select 0)": "0", "a.id = 2 or rand() < (select 0)": "2"} {
			require.Equal(t, []string{want}, graphRows(t, ctx, conn, fmt.Sprintf(reach, predicate)), predicate)
		}
		// Also with a parameter of a prepared statement.
		for _, start := range []int{2, 3} {
			require.Equal(t, []string{fmt.Sprint(4 - start)}, graphRows(t, ctx, conn, fmt.Sprintf(reach, "a.id in (select ?)"), start))
		}
		pgExec(t, ctx, conn, "set cte_max_recursion_depth = 1000")
		// A volatile function decides once for a start: all of its paths, or none.
		for i := 0; i < 24; i++ {
			got := graphRows(t, ctx, conn, fmt.Sprintf(reach, "a.id = 1 and rand() < (select 0.5)"))
			require.Contains(t, [][]string{{"0"}, {"3"}}, got)
		}
		// A search of at least one edge evaluates a subquery only on the starts it
		// can leave, as a pattern without a quantifier does: vertex 3, which no
		// edge leaves, would make it return two rows.
		scalarStart := "(select r.src from chain r where r.src < a.id) = 1"
		for _, pattern := range []string{"(a where %s)-[is link]->%s(b)", "(a)-[is link]->%[2]s(b) where %[1]s"} {
			query := "select count(*) from graph_table(line match %s columns (a.id as a)) g"
			plain := graphRows(t, ctx, conn, fmt.Sprintf(query, fmt.Sprintf(pattern, scalarStart, "{1,1}")))
			require.Equal(t, []string{"1"}, plain, pattern)
			for _, quantifier := range []string{"{1,1}", "+"} {
				require.Equal(t, plain, graphRows(t, ctx, conn, fmt.Sprintf(query, "any shortest "+fmt.Sprintf(pattern, scalarStart, quantifier))), quantifier)
			}
			// A path without an edge starts at vertex 3 too.
			_, err := conn.ExecContext(ctx, fmt.Sprintf(query, "any shortest "+fmt.Sprintf(pattern, scalarStart, "*")))
			require.ErrorContains(t, err, "more than 1 row", pattern)
		}
		// Nor on the starts whose edges fail the edge predicate, also beside a
		// volatile condition of it: vertex 2 has an edge, but not to 2.
		pgExec(t, ctx, conn, "create property graph dline vertex tables (node as node key (id) label node properties (id)) edge tables "+
			"(chain as link key (id) source key (src) references node (id) destination key (dst) references node (id) label link properties (dst))")
		edgeStart := "(select r.src from chain r where r.src <= a.id) = 1"
		for _, pattern := range []string{"(a where %s)-[e is link where e.dst = 2 and rand() < 1]->%s(b)", "(a)-[e is link where e.dst = 2 and rand() < 1]->%[2]s(b) where %[1]s"} {
			query := "select count(*) from graph_table(dline match %s columns (a.id as a)) g"
			require.Equal(t, []string{"1"}, graphRows(t, ctx, conn, fmt.Sprintf(query, fmt.Sprintf(pattern, edgeStart, "{1,1}"))), pattern)
			for _, quantifier := range []string{"{1,1}", "+"} {
				require.Equal(t, []string{"1"}, graphRows(t, ctx, conn, fmt.Sprintf(query, "any shortest "+fmt.Sprintf(pattern, edgeStart, quantifier))), quantifier)
			}
		}
		pgExec(t, ctx, conn, "delete from node where id = 3")

		// A path no edge can take binds every condition, as a pattern without a
		// quantifier does: one that reads the start, one that fails on its own,
		// and one the search would take.
		for _, predicate := range []string{"exists (select 1 from owns r where r.dst = a.id and r.no_such_column = 1)", "a.id in (select no_such_column from owns)",
			"a.id = 1 and a.id in (select no_such_column from owns)", "a.id = (select 1, 2)"} {
			for _, where := range []string{"(a is firm where %s)-[is owns]->{1,1}(b)", "(a is firm)-[is owns]->{1,1}(b) where %s"} {
				_, plain := conn.ExecContext(ctx, "select * from graph_table(estate match "+fmt.Sprintf(where, predicate)+" columns (a.id as a))")
				require.Error(t, plain, predicate)
				_, err := conn.ExecContext(ctx, "select * from graph_table(estate match any shortest "+fmt.Sprintf(where, predicate)+" columns (a.id as a))")
				require.EqualError(t, err, plain.Error(), predicate)
			}
		}

		// The predicate takes no round of the recursion.
		pgExec(t, ctx, conn, "set cte_max_recursion_depth = 1")
		require.Equal(t, []string{"4"}, graphRows(t, ctx, conn, "select count(*) from graph_table(net match any shortest (a where exists (select 1))-[is link]->+(b) columns (a.id as a)) g"))
		pgExec(t, ctx, conn, "set cte_max_recursion_depth = 0")
		require.Equal(t, []string{"2"}, graphRows(t, ctx, conn, "select count(*) from graph_table(net match any shortest (a where exists (select 1))-[is link]->{1,1}(b) columns (a.id as a)) g"))
		pgExec(t, ctx, conn, "set cte_max_recursion_depth = 1000")

		// A property reads its stored value: the labels of the ENUM are the
		// reverse of their numbers.
		pgExec(t, ctx, conn, "create table colors (id bigint primary key, shade enum('2','1'))", "insert into colors values (1, '2'), (2, '1')",
			"create table hues (id bigint primary key, src bigint, dst bigint)", "insert into hues values (1, 1, 2), (2, 2, 1)",
			"create property graph bright vertex tables (colors as node key (id) label node properties (id, shade)) edge tables "+
				"(hues as link key (id) source key (src) references node (id) destination key (dst) references node (id) label link no properties)")
		enum := func(match string) []string {
			return graphRows(t, ctx, conn, "select a, b from graph_table(bright match "+match+" columns (a.id as a, b.id as b)) g order by a, b")
		}
		// A condition without a subquery reads the stored value, also beside
		// one with a subquery, in the element pattern or the graph predicate.
		for _, match := range []string{"any shortest (a where cast(a.shade as unsigned) = 1)-[is link]->%s(b)",
			"any shortest (a where cast(a.shade as unsigned) = 1 and exists (select 1))-[is link]->%s(b)",
			"any shortest (a where exists (select 1))-[is link]->%s(b) where cast(a.shade as unsigned) = 1",
			"any shortest (a)-[is link]->%s(b) where cast(a.shade as unsigned) = 1 and exists (select 1)"} {
			require.Equal(t, []string{"1|2"}, enum(fmt.Sprintf(match, "{1,1}")), match)
			require.Equal(t, []string{"1|1", "1|2"}, enum(fmt.Sprintf(match, "*")), match)
		}
		// One with a subquery also reads it, as the base table does. Inside the
		// subquery it reads what a pattern without a quantifier reads there.
		for inSubquery, correlated := range map[string]bool{"exists (select 1 where cast(a.shade as unsigned) = 1)": true,
			"cast(a.shade as unsigned) = (select 1)": false, "cast(a.shade as unsigned) in (select 1 union all select 3)": false} {
			start := graphRows(t, ctx, conn, "select id from colors a where "+inSubquery)
			if correlated {
				start = graphRows(t, ctx, conn, "select a from graph_table(bright match (a where "+inSubquery+") columns (a.id as a)) g")
			}
			require.Len(t, start, 1, inSubquery)
			require.Equal(t, []string{start[0] + "|1", start[0] + "|2"}, enum("any shortest (a where "+inSubquery+")-[is link]->*(b)"), inSubquery)
			// A search of at least one edge reads the starts as the anchor of a
			// pattern without a quantifier does.
			require.Equal(t, enum("(a where "+inSubquery+")-[is link]->{1,1}(b)"), enum("any shortest (a where "+inSubquery+")-[is link]->{1,1}(b)"), inSubquery)
		}
		shades := "select distinct a, s from graph_table(bright match %s columns (a.id as a, cast(a.shade as unsigned) as s)) g order by a"
		// The columns read the stored value, as they do without the condition.
		require.Equal(t, graphRows(t, ctx, conn, fmt.Sprintf(shades, "(a)-[is link]->{1,1}(b)")),
			graphRows(t, ctx, conn, fmt.Sprintf(shades, "any shortest (a where exists (select 1))-[is link]->{1,1}(b)")))

		// A nested GRAPH_TABLE does not bind the variables of this one: e.src
		// reads the enclosing query, not the end vertex.
		require.Equal(t, []string{"1|2", "2|0"}, graphRows(t, ctx, conn, "select e.src, (select count(*) from graph_table(net match any shortest (a where exists "+
			"(select 1 from graph_table(net match (u) where exists (select 1 where e.src = 1) columns (u.id as z)) q))-[is link]->{1,1}(e) columns (a.id as a)) g) "+
			"from (select id as src from node) e order by 1"))

		// Two such paths, of which one has no edge to take.
		impossible := "select * from graph_table(estate match any shortest (a is firm where exists (select 1 %s))-[is owns]->+(b), " +
			"any shortest (c is human where exists (select 1 %s))-[is owns]->+(d) columns (a.id as a))"
		require.Empty(t, graphRows(t, ctx, conn, fmt.Sprintf(impossible, "", "")))
		_, err = conn.ExecContext(ctx, fmt.Sprintf(impossible, "", "from missing_table"))
		require.ErrorContains(t, err, "missing_table")

		// A CTE of the query named like a CTE the search makes is the one the
		// subquery reads, as in a pattern without a quantifier.
		for _, name := range []string{"any shortest 0 from node", "any shortest 0 starts from node", "ANY SHORTEST 0 FROM NODE"} {
			query := "with `" + name + "` as (select 2 as x) select distinct a, b from graph_table(net match %s columns (a.id as a, b.id as b)) g order by a, b"
			for _, predicate := range []string{"a.id in (select x from `" + name + "`)", "exists (select 1 from `" + name + "` where x = a.id) or rand() < 0"} {
				plain := graphRows(t, ctx, conn, fmt.Sprintf(query, "(a where "+predicate+")-[is link]->{0,2}(b)"))
				require.Equal(t, []string{"2|1", "2|2"}, plain, name)
				require.Equal(t, plain, graphRows(t, ctx, conn, fmt.Sprintf(query, "any shortest (a where "+predicate+")-[is link]->*(b)")), name)
				require.Equal(t, plain, graphRows(t, ctx, conn, fmt.Sprintf(query, "any shortest (a)-[is link]->*(b) where "+predicate)), name)
			}
		}

		// The other conditions on the start come first: a scalar subquery reads
		// only the starts that pass them, as in a pattern without a quantifier.
		scalar := "(select l.src from link l where l.src <= a.id) = 1"
		pairs := "select distinct a, b from graph_table(net match %s columns (a.id as a, b.id as b)) g order by a, b"
		for _, shape := range []string{"(a where a.name = 'a' and %s)-[is link]->%s(b)", "(a)-[is link]->%[2]s(b) where a.name = 'a' and %[1]s"} {
			plain := graphRows(t, ctx, conn, fmt.Sprintf(pairs, fmt.Sprintf(shape, scalar, "{0,2}")))
			require.Equal(t, []string{"1|1", "1|2"}, plain, shape)
			require.Equal(t, plain, graphRows(t, ctx, conn, fmt.Sprintf(pairs, "any shortest "+fmt.Sprintf(shape, scalar, "*"))), shape)
			// A start that passes them still has its subquery evaluated.
			failing := strings.Replace(shape, "'a'", "'b'", 1)
			_, plainErr := conn.ExecContext(ctx, fmt.Sprintf(pairs, fmt.Sprintf(failing, scalar, "{0,2}")))
			require.ErrorContains(t, plainErr, "more than 1 row", shape)
			_, err := conn.ExecContext(ctx, fmt.Sprintf(pairs, "any shortest "+fmt.Sprintf(failing, scalar, "*")))
			require.ErrorContains(t, err, "more than 1 row", shape)
		}

		// A condition with a subquery and a volatile function that reads the
		// enclosing query: each outer row gets its own starts.
		perRow := "select o.id, (select count(*) from graph_table(net match %s columns (a.id as a)) g) from node o order by o.id"
		for _, pattern := range []string{"any shortest (a where %s)-[is link]->*(b)", "any shortest (a)-[is link]->*(b) where %s"} {
			for _, predicate := range []string{"a.id in (select o.id) or rand() < 0", "a.id = 1 and rand() < (select o.id - 1)"} {
				query := fmt.Sprintf(perRow, fmt.Sprintf(pattern, predicate))
				want := map[string][]string{"a.id in (select o.id) or rand() < 0": {"1|2", "2|2"}, "a.id = 1 and rand() < (select o.id - 1)": {"1|0", "2|2"}}[predicate]
				require.Equal(t, want, graphRows(t, ctx, conn, query), query)
			}
		}

		// A path no edge can take evaluates no condition, as a pattern without a
		// quantifier: a scalar subquery of several rows does not fail, and one that
		// reads the enclosing query with a volatile function is planned.
		for _, pattern := range []string{"(a is firm where %s)-[is owns]->{1,1}(b)", "(a is firm)-[is owns]->{1,1}(b) where %s"} {
			for _, shortest := range []string{"", "any shortest "} {
				query := "select count(*) from graph_table(estate match " + shortest + fmt.Sprintf(pattern, "(select id from node) = 1") + " columns (a.id as a)) g"
				require.Equal(t, []string{"0"}, graphRows(t, ctx, conn, query), query)
				query = "select o.id, (select count(*) from graph_table(estate match " + shortest + fmt.Sprintf(pattern, "a.id in (select o.id) or rand() < 0") +
					" columns (a.id as a)) g) from node o order by o.id"
				require.Equal(t, []string{"1|0", "2|0"}, graphRows(t, ctx, conn, query), query)
			}
		}
	})
}

// A subquery of a start condition reads the names a pattern without a
// quantifier reads: a CTE of the enclosing query rather than a table of that
// name, a view, and a table without the privilege the same as elsewhere.
func TestGraphTableAnyShortestStartFilterNames(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database, role, user, password = "pgq_start_names", "pgq_start_names_role", "pgq_start_names_user", "PgqStart01"
		port := cn.GetServiceConfig().CN.Frontend.Port
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer cleanupSQLIntegration(t, cn, "drop user if exists "+user, "drop role if exists "+role, "drop database if exists "+database, "drop database if exists "+database+"_elsewhere")
		pgExec(t, ctx, conn, "create database "+database, "use "+database,
			"create table node (id bigint primary key, secret int)", "insert into node values (1, 10), (2, 20), (3, 30)",
			"create table link (id int primary key, src bigint, dst bigint)", "insert into link values (1, 1, 2), (2, 2, 3)",
			"create property graph net vertex tables (node as node key (id) label node properties (id)) edge tables "+
				"(link as link key (id) source key (src) references node (id) destination key (dst) references node (id) label link no properties)",
			"create table t (id bigint)", "insert into t values (1)",
			"create view v as select id from node where id = 3",
			"create table secret (id bigint)", "insert into secret values (2)",
			"create table other (id bigint, secret int)", "insert into other values (1, 10)")
		paths := func(q graphQuerier, with, predicate string) (shortest, plain []string) {
			query := with + " select distinct a, b from graph_table(net match %s columns (a.id as a, b.id as b)) g order by a, b"
			shortest = graphRows(t, ctx, q, fmt.Sprintf(query, "any shortest (a where "+predicate+")-[is link]->*(b)"))
			plain = graphRows(t, ctx, q, fmt.Sprintf(query, "(a where "+predicate+")-[is link]->{0,2}(b)"))
			return shortest, plain
		}
		for _, tc := range []struct {
			with, predicate string
			want            []string
		}{
			// A CTE hides the table t.
			{"with t as (select 2 as id)", "a.id in (select id from t)", []string{"2|2", "2|3"}},
			{"with t as (select 2 as id)", "a.id = (select max(id) from t)", []string{"2|2", "2|3"}},
			// A CTE of no table name.
			{"with only_cte as (select 2 as id)", "a.id in (select id from only_cte)", []string{"2|2", "2|3"}},
			{"", "a.id in (select id from t)", []string{"1|1", "1|2", "1|3"}},
			{"", "a.id in (select id from v)", []string{"3|3"}},
		} {
			shortest, plain := paths(conn, tc.with, tc.predicate)
			require.Equal(t, tc.want, shortest, tc.predicate)
			require.Equal(t, tc.want, plain, tc.predicate)
		}

		// A CTE without the column does not let a name of the subquery reach a
		// column of the start that is no property.
		for _, with := range []string{"with other as (select 1 as x)", "with node as (select 1 as x)"} {
			query := with + " select * from graph_table(net match %s columns (a.id as a)) g"
			predicate := "exists (select 1 from other where secret = 10)"
			if strings.Contains(with, "node") {
				predicate = "exists (select 1 from node where secret = 10)"
			}
			_, plainErr := conn.ExecContext(ctx, fmt.Sprintf(query, "(a where "+predicate+")-[is link]->{0,2}(b)"))
			require.ErrorContains(t, plainErr, "secret", with)
			_, err := conn.ExecContext(ctx, fmt.Sprintf(query, "any shortest (a where "+predicate+")-[is link]->*(b)"))
			require.EqualError(t, err, plainErr.Error(), with)
		}

		// A view reads the tables of its own database, whatever the session's
		// database: once link has lost secret, secret is a column of node,
		// which is no property, and of a table link elsewhere.
		pgExec(t, ctx, conn, "alter table link add column secret int",
			"create view far as select count(*) as c from graph_table(net match any shortest (a where exists (select 1 from link l where secret = 10))"+
				"-[is link]->*(b) columns (a.id as a)) g",
			"alter table link drop column secret",
			"create database "+database+"_elsewhere", "use "+database+"_elsewhere", "create table link (id int, secret int)", "insert into link values (1, 10)")
		for _, current := range []string{database, database + "_elsewhere"} {
			pgExec(t, ctx, conn, "use "+current)
			_, err := conn.ExecContext(ctx, "select c from "+database+".far")
			require.ErrorContains(t, err, "secret", current)
		}
		pgExec(t, ctx, conn, "use "+database)

		// A table without the privilege fails as in a pattern without a
		// quantifier; the others pass.
		pgExec(t, ctx, conn, "create role "+role, "create user "+user+" identified by '"+password+"' default role "+role,
			"grant connect on account * to "+role, "grant select on property graph "+database+".net to "+role,
			"grant select on table "+database+".node to "+role, "grant select on table "+database+".link to "+role,
			"grant select on table "+database+".t to "+role)
		reader := pgOpen(t, ctx, fmt.Sprintf("sys#%s#%s:%s@tcp(127.0.0.1:%d)/%s", user, role, password, port, database))
		shortest, plain := paths(reader, "", "a.id in (select id from t)")
		require.Equal(t, []string{"1|1", "1|2", "1|3"}, shortest)
		require.Equal(t, shortest, plain)
		for _, predicate := range []string{"a.id in (select id from secret)", "a.id in (select id from v)"} {
			query := "select * from graph_table(net match %s columns (a.id as a, b.id as b))"
			_, plainErr := reader.ExecContext(ctx, fmt.Sprintf(query, "(a where "+predicate+")-[is link]->{0,2}(b)"))
			require.ErrorContains(t, plainErr, "privilege", predicate)
			_, err := reader.ExecContext(ctx, fmt.Sprintf(query, "any shortest (a where "+predicate+")-[is link]->*(b)"))
			require.EqualError(t, err, plainErr.Error(), predicate)
		}
	})
}

// A start condition that reads the enclosing query gives each of its rows the
// starts of that row: none, some or all of them, also when it reads the row
// two subqueries down. A chain has one walk between two vertices, so every
// quantifier finds what plain SQL finds. graph_shortest_path.sql has more
// outer rows than one batch holds.
func TestGraphTableAnyShortestStartFilterPerRow(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists pgq_start_rows")
		pgExec(t, ctx, conn, "create database pgq_start_rows", "use pgq_start_rows",
			"create table node (id bigint primary key)", "insert into node values (1), (2), (3), (4)",
			"create table link (id int primary key, src bigint, dst bigint)", "insert into link values (1, 1, 2), (2, 2, 3), (3, 3, 4)",
			// The starts of each group: none of group 0, one of group 1, two of
			// group 2, and every vertex for group 9.
			"create table pick (k int, v bigint)", "insert into pick values (1, 3), (2, 1), (2, 2), (5, 4)",
			"create table o (id int primary key, k int)", "insert into o values (1, 0), (2, 1), (3, 2), (4, 9)",
			"create property graph chain vertex tables (node as node key (id) label node properties (id)) edge tables "+
				"(link as link key (id) source key (src) references node (id) destination key (dst) references node (id) label link no properties)")
		conditions := []string{
			"a.id in (select v from pick p where p.k = o.k or o.k = 9)",
			"exists (select 1 from pick p where p.v = a.id and (p.k = o.k or o.k = 9))",
			// Two subqueries down.
			"a.id in (select v from pick p where exists (select 1 where p.k = o.k)) or exists (select 1 where o.k = 9)",
			"a.id in (select v from pick p where p.v in (select v from pick q where q.k = o.k or o.k = 9))",
		}
		// Plain SQL: on a chain, b is reachable from a when b.id >= a.id.
		plain := "select o.k, (select count(*) from node a join node b on b.id >= a.id where %s) from %s o order by o.id"
		graph := "select o.k, (select count(*) from graph_table(chain match %s columns (a.id as a, b.id as b)) g) from %s o order by o.id"
		want := []string{"0|0", "1|2", "2|7", "9|10"}
		for _, condition := range conditions {
			require.Equal(t, want, graphRows(t, ctx, conn, fmt.Sprintf(plain, condition, "o")), condition)
			for _, pattern := range []string{"any shortest (a where %s)-[is link]->*(b)", "(a where %s)-[is link]->{0,3}(b)", "any shortest (a)-[is link]->*(b) where %s"} {
				match := fmt.Sprintf(pattern, condition)
				require.Equal(t, want, graphRows(t, ctx, conn, fmt.Sprintf(graph, match, "o")), match)
			}
			// With at least one edge, a start reaches one vertex less.
			require.Equal(t, []string{"0|0", "1|1", "2|5", "9|6"}, graphRows(t, ctx, conn, fmt.Sprintf(graph, fmt.Sprintf("any shortest (a where %s)-[is link]->+(b)", condition), "o")), condition)
		}

		// A volatile edge predicate decides once per edge, also when a start
		// condition with a subquery only keeps the starts an edge leaves: about
		// half of 4,096 edges pass rand() < 0.5 (a second evaluation would keep
		// a quarter, ten standard deviations away).
		pgExec(t, ctx, conn, "create table long_node (id bigint primary key)", "insert into long_node select result from generate_series(1, 4097) g",
			"create table long_link (id int primary key, src bigint, dst bigint)", "insert into long_link select result, result, result + 1 from generate_series(1, 4096) g",
			"create property graph long vertex tables (long_node as node key (id) label node properties (id)) edge tables "+
				"(long_link as link key (id) source key (src) references node (id) destination key (dst) references node (id) label link no properties)")
		for _, match := range []string{"any shortest (a where exists (select 1))-[e is link where rand() < 0.5]->{1,1}(b)",
			"any shortest (a where a.id in (select id from long_node))-[e is link where rand() < 0.5]->{1,1}(b)",
			"any shortest (a)-[e is link where rand() < 0.5]->{1,1}(b) where exists (select 1)",
			"any shortest (a where exists (select 1))<-[e is link where rand() < 0.5]-{1,1}(b)"} {
			var n int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from graph_table(long match "+match+" columns (a.id as a)) g").Scan(&n))
			require.True(t, n > 1700 && n < 2400, "%s: %d", match, n)
		}
	})
}
