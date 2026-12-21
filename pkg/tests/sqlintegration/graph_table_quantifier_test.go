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
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// walkEdge is an edge of the test graph. Road edges connect towns and have a
// length; ferries connect a town to an island and back.
type walkEdge struct {
	table, from, to string
	length          int
}

type walkStep struct {
	table      string // "" is any edge table
	reverse    bool   // follow edges from their end to their start
	either     bool
	longer     int // 0, or roads must be longer
	least, max int
}

// walkKey is the two ends and the number of edges of a walk.
type walkKey struct {
	from, to string
	length   int
}

// countWalks lists the walks of least to max edges from each vertex by
// following edges one at a time, and counts them per pair of ends and length.
func countWalks(vertices []string, edges []walkEdge, s walkStep) map[walkKey]int {
	found := make(map[walkKey]int)
	var follow func(start, at string, length int)
	follow = func(start, at string, length int) {
		if length >= s.least {
			found[walkKey{start, at, length}]++
		}
		if length == s.max {
			return
		}
		for _, e := range edges {
			if (s.table != "" && e.table != s.table) || (s.longer > 0 && (e.table != "road" || e.length <= s.longer)) {
				continue
			}
			if (s.either || !s.reverse) && e.from == at {
				follow(start, e.to, length+1)
			}
			// A loop is one edge, not one per direction.
			if (s.either || s.reverse) && e.to == at && (!s.either || e.from != e.to) {
				follow(start, e.from, length+1)
			}
		}
	}
	for _, v := range vertices {
		follow(v, v, 0)
	}
	return found
}

// shortestWalks gives the length of the shortest walk of at least s.least edges
// between every pair of vertices, from the sets of vertices that are exactly
// one, two, three edges away. max is negative without an upper bound.
func shortestWalks(vertices []string, edges []walkEdge, s walkStep) map[walkKey]int {
	one := s
	one.least, one.max = 1, 1
	next := make(map[string][]string)
	for walk := range countWalks(vertices, edges, one) {
		next[walk.from] = append(next[walk.from], walk.to)
	}
	// A shortest walk repeats no vertex once it has its least edges.
	last := s.least + len(vertices)
	if s.max >= 0 {
		last = min(last, s.max)
	}
	found := make(map[walkKey]int)
	for _, start := range vertices {
		seen, at := make(map[string]bool), map[string]bool{start: true}
		for length := 0; length <= last; length++ {
			after := make(map[string]bool)
			for v := range at {
				if length >= s.least && !seen[v] {
					seen[v] = true
					found[walkKey{start, v, length}] = 1
				}
				for _, to := range next[v] {
					after[to] = true
				}
			}
			at = after
		}
	}
	return found
}

// walkGraph runs a test over a graph of towns and islands.
func walkGraph(t *testing.T, database string, test func(ctx context.Context, conn *sql.Conn, vertices []string, edges []walkEdge)) {

	t.Helper()
	towns, islands := []string{"t1", "t2", "t3", "t4"}, []string{"i1", "i2"}
	edges := []walkEdge{
		// A cycle of three towns, a parallel road, a loop and a dead end.
		{"road", "t1", "t2", 300}, {"road", "t2", "t3", 500}, {"road", "t3", "t1", 400},
		{"road", "t1", "t2", 900}, {"road", "t2", "t2", 100}, {"road", "t3", "t4", 200},
		{"ferry", "t1", "i1", 0}, {"ferry", "t4", "i1", 0}, {"ferry", "t4", "i2", 0},
		{"back", "i1", "t2", 0}, {"back", "i2", "t4", 0},
	}
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		setup := []string{"create database " + database, "use " + database}
		for _, table := range []string{"town", "island"} {
			setup = append(setup, "create table "+table+" (name varbinary(8) primary key)")
		}
		setup = append(setup, "insert into town values ('"+strings.Join(towns, "'), ('")+"')", "insert into island values ('"+strings.Join(islands, "'), ('")+"')")
		for table, null := range map[string]string{"road": "", "ferry": " not null", "back": " not null"} {
			setup = append(setup, "create table "+table+" (id int primary key, src varbinary(8)"+null+", dst varbinary(8)"+null+", length int)")
		}
		// Roads with an open end connect nothing.
		setup = append(setup, "insert into road values (101, 't2', null, 300), (102, null, 't1', 300), (103, null, null, 300)")
		for i, e := range edges {
			setup = append(setup, fmt.Sprintf("insert into %s values (%d, '%s', '%s', %d)", e.table, i, e.from, e.to, e.length))
		}
		edgeTable := func(table, source, destination, properties string) string {
			return fmt.Sprintf("%[1]s as %[1]s key (id) source key (src) references %[2]s (name) destination key (dst) references %[3]s (name) label %[1]s %[4]s", table, source, destination, properties)
		}
		setup = append(setup, "create property graph map vertex tables (town as town key (name) label town properties (name), island as island key (name) label island properties (name)) edge tables ("+
			edgeTable("road", "town", "town", "properties (length)")+", "+edgeTable("ferry", "town", "island", "no properties")+", "+edgeTable("back", "island", "town", "no properties")+")")
		pgExec(t, ctx, conn, setup...)
		// Filters on flushed rows also skip blocks, by the names of columns. No
		// other column has values as large as the lengths.
		for _, table := range []string{"town", "island", "road", "ferry", "back"} {
			require.Len(t, graphRows(t, ctx, conn, "select mo_ctl('dn', 'flush', '"+database+"."+table+"')"), 1)
		}

		test(ctx, conn, append(append([]string{}, towns...), islands...), edges)
	})
}

// compareWalks checks an edge pattern between two vertices, with and without a
// filter on the start, from a vertex to itself, and to one vertex table.
func compareWalks(t *testing.T, ctx context.Context, conn *sql.Conn, search, edge string, want map[walkKey]int) {
	t.Helper()
	for _, end := range []struct{ match, where string }{
		{"(a)" + edge + "(b)", ""}, {"(a)" + edge + "(b)", " where a.name = 't1'"}, {"(a is town)" + edge + "(a)", ""}, {"(a)" + edge + "(b is island)", ""}, {"(a where a.name = 't3')" + edge + "(b)", ""},
	} {
		loop, toIsland := strings.HasSuffix(end.match, "(a)"), strings.HasSuffix(end.match, "island)")
		rows := []string{}
		for walk, n := range want {
			if (end.where != "" && walk.from != "t1") || (strings.Contains(end.match, "'t3'") && walk.from != "t3") ||
				(loop && (walk.from != walk.to || walk.from[0] != 't')) || (toIsland && walk.to[0] != 'i') {
				continue
			}
			rows = append(rows, fmt.Sprintf("%s|%s|%d|%d", walk.from, walk.to, walk.length, n))
		}
		last := "b.name"
		if loop {
			last = "a.name"
		}
		require.ElementsMatch(t, rows, graphRows(t, ctx, conn, "select x, y, edges, count(*) from graph_table(map match p = "+search+end.match+end.where+" columns (a.name as x, "+last+" as y, path_length(p) as edges)) g group by x, y, edges"), search+end.match+end.where)
	}
}

// A bounded quantifier returns one row per walk. The expected walks are
// enumerated edge by edge, independently of the plan.
func TestGraphTableBoundedQuantifiers(t *testing.T) {
	walkGraph(t, "pgq_quantifier", func(ctx context.Context, conn *sql.Conn, all []string, edges []walkEdge) {
		for _, tc := range []struct {
			edge string
			walk walkStep
		}{
			{"-[is road]->{1,4}", walkStep{table: "road", least: 1, max: 4}},
			{"-[is road]->{3}", walkStep{table: "road", least: 3, max: 3}},
			{"-[is road]->{,3}", walkStep{table: "road", max: 3}},
			{"<-[is road]-{2,3}", walkStep{table: "road", reverse: true, least: 2, max: 3}},
			{"-[is road]-{0,3}", walkStep{table: "road", either: true, max: 3}},
			{"-[e is road where e.length > 200]->{1,3}", walkStep{table: "road", longer: 200, least: 1, max: 3}},
			// Edges of several tables, also in one walk.
			{"->{1,4}", walkStep{least: 1, max: 4}},
			{"-{2}", walkStep{either: true, least: 2, max: 2}},
		} {
			t.Run(tc.edge, func(t *testing.T) {
				compareWalks(t, ctx, conn, "", tc.edge, countWalks(all, edges, tc.walk))
			})
		}
	})
}

// ANY SHORTEST returns one row for every pair of vertices connected within the
// bounds, and ends on cycles without an upper bound.
func TestGraphTableAnyShortest(t *testing.T) {
	walkGraph(t, "pgq_shortest", func(ctx context.Context, conn *sql.Conn, all []string, edges []walkEdge) {
		for _, tc := range []struct {
			edge string
			walk walkStep
		}{
			{"-[is road]->*", walkStep{table: "road", max: -1}},
			{"-[is road]->+", walkStep{table: "road", least: 1, max: -1}},
			{"<-[is road]-+", walkStep{table: "road", reverse: true, least: 1, max: -1}},
			{"-[is road]-*", walkStep{table: "road", either: true, max: -1}},
			// The shortest walk of at least two edges can be longer than the
			// shortest one, and can pass its end on the way.
			{"-[is road]->{2,}", walkStep{table: "road", least: 2, max: -1}},
			{"-[is road]->{3,4}", walkStep{table: "road", least: 3, max: 4}},
			{"-[is road]->{,2}", walkStep{table: "road", max: 2}},
			{"-[e is road where e.length > 200]->+", walkStep{table: "road", longer: 200, least: 1, max: -1}},
			// Paths over several edge and vertex tables.
			{"->*", walkStep{max: -1}},
			{"->+", walkStep{least: 1, max: -1}},
			{"-+", walkStep{either: true, least: 1, max: -1}},
			{"<-{2,3}", walkStep{reverse: true, least: 2, max: 3}},
		} {
			t.Run(tc.edge, func(t *testing.T) {
				compareWalks(t, ctx, conn, "any shortest ", tc.edge, shortestWalks(all, edges, tc.walk))
			})
		}
		// Beside another path, and in a subquery of the outer statement.
		require.ElementsMatch(t, []string{"t1|i1|1", "t3|i1|2", "t2|i1|3", "t4|i1|1"}, graphRows(t, ctx, conn,
			"select * from graph_table(map match p = any shortest (a is town)->+(i is island), (x is town)-[is ferry]->(i) where x.name = 't1' columns (a.name as a, i.name as i, path_length(p) as n))"))
		require.Equal(t, []string{"t3"}, graphRows(t, ctx, conn,
			"select name from town where name in (select b from graph_table(map match p = any shortest (a is town)-[is road]->*(b is town) where a.name = 't1' and path_length(p) = 2 columns (b.name as b)))"))
		require.Equal(t, []string{"6|1|11"}, graphRows(t, ctx, conn,
			"select * from graph_table(map match p = any shortest (a)->*(b) where a.name = 't1' columns (count(*) as reached, count(distinct a.name) as starts, sum(path_length(p)) as total))"))
		// A subquery on the start vertex also limits where the search starts. It
		// is evaluated once: LIMIT without ORDER BY can pick other rows each time.
		starts := func(want string, where string) {
			t.Helper()
			require.Equal(t, []string{want}, graphRows(t, ctx, conn, "select count(distinct a), count(*) from graph_table(map match any shortest (a is town"+where+" columns (a.name as a, b.name as b)) g"), where)
		}
		starts("2|8", ")-[is road]->*(b) where a.name in (select name from town where name in ('t1', 't3'))")
		starts("2|8", " where a.name in (select name from town where name in ('t1', 't3')))-[is road]->*(b)")
		starts("1|4", " where a.name = (select min(name) from town))-[is road]->*(b)")
		// With at least one edge the search starts with the first edge.
		starts("2|8", ")-[is road]->+(b) where a.name in (select name from town where name in ('t1', 't3', 't4'))")
		starts("1|4", " where a.name = (select min(name) from town))-[is road]->+(b)")
		starts("1|4", " where a.name = (select min(name) from town))-[is road]-+(b)")
		starts("3|12", " where exists (select 1 from road v join road e on e.src = v.dst where v.src = a.name and v.dst <> 't4'))-[is road]->+(b)")
		// The subquery's own tables have the names of the generated scans.
		starts("3|12", " where exists (select 1 from road v join road e on e.src = v.dst where v.src = a.name and v.dst <> 't4'))-[is road]->*(b)")
		require.Equal(t, []string{"2"}, graphRows(t, ctx, conn,
			"select count(distinct a) from graph_table(map match any shortest (a is town)-[is road]->*(b) where a.name in (select name from (select name from town limit 2) t) columns (a.name as a, b.name as b)) g"))
		require.Equal(t, []string{"t1|1|2"}, graphRows(t, ctx, conn,
			"select * from graph_table(map match p = any shortest (a is town)-[is road]->*(b) where a.name = (select min(name) from town) and b.name in (select dst from road where src = 't2') and path_length(p) > 0 columns (max(a.name) as a, min(path_length(p)) as low, max(path_length(p)) as high))"))
		// A temporary table named like an edge table does not stand in for it.
		pgExec(t, ctx, conn, "create temporary table road (id int primary key, src varbinary(8), dst varbinary(8), length int)")
		require.Equal(t, []string{"4"}, graphRows(t, ctx, conn, "select count(*) from graph_table(map match any shortest (a where a.name = 't1')-[is road]->*(b) columns (b.name as b))"))
	})
}

// The CTEs of the searches do not take the name of a relation the query reads:
// a table, a CTE of the query, or a table that does not exist.
func TestGraphTableAnyShortestRelationNames(t *testing.T) {
	walkGraph(t, "pgq_shortest_names", func(ctx context.Context, conn *sql.Conn, _ []string, _ []walkEdge) {
		const search = "select count(*), min(x) from graph_table(map match any shortest (a is town where a.name = 't1'%s)-[is road]->*(b)%s columns (%s as x)) g"
		// Each query returns 4|x only if it reads the relation, whose row is x.
		reads := func(name, x string) map[string]string {
			read := "(select x from `" + name + "`)"
			exists := "exists (select 1 from `" + name + "` where x = " + x + ")"
			return map[string]string{
				"start filter": fmt.Sprintf(search, " and "+exists, "", x),
				"graph filter": fmt.Sprintf(search, "", " where "+exists, x),
				"columns":      fmt.Sprintf(search, "", "", read),
				"nested":       fmt.Sprintf(search, "", "", "(select max("+x+") from graph_table(map match (u is town) where "+exists+" columns (u.name as z)) q)"),
				"nested start": fmt.Sprintf(search, " and exists (select 1 from graph_table(map match (u is town) where "+exists+" columns (u.name as z)) q)", "", x),
				"cte body":     "with c as (select x from `" + name + "`) " + fmt.Sprintf(search, "", "", "(select x from c)"),
			}
		}
		// The name of the search from town, and one in other case.
		for _, name := range []string{"any shortest 0 from town", "ANY SHORTEST 0 FROM TOWN"} {
			pgExec(t, ctx, conn, "create table `"+name+"` (x int)", "insert into `"+name+"` values (7)")
			for shape, query := range reads(name, "7") {
				t.Run("table "+name+" "+shape, func(t *testing.T) {
					require.Equal(t, []string{"4|7"}, graphRows(t, ctx, conn, query))
				})
			}
			// A CTE of the query of that name, which hides the table, also
			// beside another CTE.
			for shape, query := range reads(name, "8") {
				cte := "with `" + name + "` as (select 8 as x) " + query
				if rest, ok := strings.CutPrefix(query, "with "); ok {
					cte = "with `" + name + "` as (select 8 as x), " + rest
				}
				t.Run("cte "+name+" "+shape, func(t *testing.T) {
					require.Equal(t, []string{"4|8"}, graphRows(t, ctx, conn, cte))
				})
			}
			pgExec(t, ctx, conn, "drop table `"+name+"`")
			for shape, query := range reads(name, "7") {
				t.Run("missing "+name+" "+shape, func(t *testing.T) {
					_, err := conn.ExecContext(ctx, query)
					require.ErrorContains(t, err, `table "`+strings.ToLower(name)+`" does not exist`)
				})
			}
		}
		// A start subquery that reads a column named like one of a search: a
		// search read by mistake gives rows instead of an error.
		startIn := "select count(*) from graph_table(map match any shortest (a is town where a.name in (select start_0 from `any shortest 0 from town`))-[is road]->*(b) columns (a.name as a)) g"
		require.Equal(t, []string{"4"}, graphRows(t, ctx, conn, "with `any shortest 0 from town` as (select 't2' as start_0) "+startIn))
		_, err := conn.ExecContext(ctx, startIn)
		require.ErrorContains(t, err, `table "any shortest 0 from town" does not exist`)
		// A later CTE of an enclosing WITH is not in scope in an earlier one,
		// where it also hides a CTE of its name that the earlier one declares.
		pgExec(t, ctx, conn, "create table `any shortest 0 from town` (x int)", "insert into `any shortest 0 from town` values (7)")
		for _, later := range []string{"any shortest 0 from town", "any shortest 0 from town 1", "any shortest 0 from town 2"} {
			t.Run("later "+later, func(t *testing.T) {
				require.Equal(t, []string{"4|7"}, graphRows(t, ctx, conn, "with c as (select * from graph_table(map match any shortest (a is town where a.name = 't1')-[is road]->*(b) "+
					"columns ((select x from pgq_shortest_names.`any shortest 0 from town`) as x)) g), `"+later+"` as (select 1) select count(*), min(x) from c"))
			})
		}
	})
}

// An edge can be the row of the vertex that it leaves, such as a message with
// the message it replies to. A search over such edges gives the same paths as
// one over a copy of them in a table of their own.
func TestGraphTableAnyShortestEdgeInVertexRow(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists pgq_vertex_row")
		const declaration = "create property graph %s vertex tables (post as post key (a, b) label post properties (a, b, n)) edge tables (%s as reply key (a, b) " +
			"source key (a, b) references post (a, b) destination key (%s) references post (a, b) label reply properties (n))"
		pgExec(t, ctx, conn, "create database pgq_vertex_row", "use pgq_vertex_row",
			"create table post (a int, b varbinary(4), up_a int, up_b varbinary(4), n int, primary key (a, b))",
			// Two replies to one post, a chain, a cycle of three, a reply to itself,
			// to a post that does not exist, and to half a key.
			"insert into post values (1,'x',null,null,1), (2,'x',1,'x',2), (3,'x',1,'x',3), (4,'x',3,'x',4), (5,'x',4,'x',5), "+
				"(6,'y',7,'y',6), (7,'y',8,'y',7), (8,'y',6,'y',8), (9,'y',8,'y',9), (10,'z',10,'z',10), (11,'z',99,'z',11), (12,'z',1,null,12), (13,'z',null,'x',13)",
			"create table link (a int, b varbinary(4), up_a int, up_b varbinary(4), n int, primary key (a, b))", "insert into link select * from post",
			fmt.Sprintf(declaration, "same", "post", "up_a, up_b"), fmt.Sprintf(declaration, "apart", "link", "up_a, up_b"))
		require.Len(t, graphRows(t, ctx, conn, "select mo_ctl('dn', 'flush', 'pgq_vertex_row.post')"), 1)
		for _, tc := range []struct {
			pattern string
			rows    int
		}{
			{"(x)-[is reply]->+(y)", 20},
			{"(x)<-[is reply]-+(y)", 20},
			{"(x)-[is reply]->*(y)", 29},
			{"(x)-[is reply]-*(y)", 45},
			{"(x)-[is reply]->{2,}(y)", 16},
			{"(x)-[is reply]->{2,3}(y)", 12},
			{"(x)-[r is reply where r.n > 3]->+(y)", 16},
			{"(x where x.n in (select n from link where n < 6))-[is reply]->+(y)", 7},
			{"(x)-[is reply]->+(x)", 4},
		} {
			t.Run(tc.pattern, func(t *testing.T) {
				end := "y"
				if strings.HasSuffix(tc.pattern, "(x)") {
					end = "x"
				}
				rows := func(graph string) []string {
					return graphRows(t, ctx, conn, "select * from graph_table("+graph+" match p = any shortest "+tc.pattern+" columns (x.a as xa, x.b as xb, "+end+".a as ya, "+end+".b as yb, path_length(p) as n)) order by xa, xb, ya, yb, n")
				}
				want := rows("apart")
				require.Equal(t, want, rows("same"))
				require.Len(t, want, tc.rows)
			})
		}
	})
}

// An edge key of another type than the vertex key matches by SQL equality, as
// in an ordinary pattern: 2.125 is no vertex, while 2.0 is vertex 2. The
// shortest walks are the shortest of the walks that a bounded quantifier
// matches with ordinary joins.
func TestGraphTableAnyShortestMixedKeyTypes(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists pgq_mixed_keys")
		const declaration = "create property graph g_%[1]s vertex tables (v as v key (id) label v properties (id)) edge tables (%[1]s as e key (id) " +
			"source key (src) references v (id) destination key (dst) references v (id) label e no properties)"
		pgExec(t, ctx, conn, "create database pgq_mixed_keys", "use pgq_mixed_keys",
			"create table v (id bigint primary key)", "insert into v values (1), (2), (3)",
			// Fractional keys that round to a vertex, and their integral controls.
			"create table fractional (id int primary key, src double, dst double)",
			"insert into fractional values (1, 1, 2.125), (2, 2, 3), (3, 2.5, 1)",
			"create table integral (id int primary key, src double, dst double)",
			"insert into integral values (1, 1, 2.0), (2, 2, 3), (3, 3.0, 1)",
			fmt.Sprintf(declaration, "fractional"), fmt.Sprintf(declaration, "integral"))
		for _, graph := range []string{"fractional", "integral"} {
			for _, edge := range []string{"-[is e]->", "<-[is e]-", "-[is e]-"} {
				for _, quantifier := range []struct{ shortest, walks string }{{"*", "{0,3}"}, {"+", "{1,3}"}, {"{2,3}", "{2,3}"}} {
					t.Run(graph+edge+quantifier.shortest, func(t *testing.T) {
						shortest := graphRows(t, ctx, conn, "select * from graph_table(g_"+graph+" match p = any shortest (a)"+edge+quantifier.shortest+
							"(b) columns (a.id as a, b.id as b, path_length(p) as n)) order by a, b")
						walks := graphRows(t, ctx, conn, "select a, b, min(n) from graph_table(g_"+graph+" match p = (a)"+edge+quantifier.walks+
							"(b) columns (a.id as a, b.id as b, path_length(p) as n)) group by a, b order by a, b")
						require.Equal(t, walks, shortest)
					})
				}
			}
		}
		require.Equal(t, []string{"2|3|1"}, graphRows(t, ctx, conn,
			"select * from graph_table(g_fractional match p = any shortest (a)-[is e]->+(b) columns (a.id as a, b.id as b, path_length(p) as n))"))
		require.Equal(t, []string{"1|1|0", "2|2|0", "2|3|1", "3|3|0"}, graphRows(t, ctx, conn,
			"select * from graph_table(g_fractional match p = any shortest (a)-[is e]->*(b) columns (a.id as a, b.id as b, path_length(p) as n)) order by a, b"))
	})
}

// A search that begins with its first edge takes the type of the vertex key
// from that edge. An INT edge into BIGINT vertices must not make later BIGINT
// keys, such as 2147483648, fit an INT.
func TestGraphTableAnyShortestNarrowFirstEdge(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists pgq_narrow_first")
		const declaration = "create property graph g_%[1]s vertex tables (a as a key (id) label a properties (id), b as b key (id) label b properties (id)) " +
			"edge tables (%[1]s as ab key (id) source key (src) references a (id) destination key (dst) references b (id) label e no properties, " +
			"bb as bb key (id) source key (src) references b (id) destination key (dst) references b (id) label e no properties)"
		pgExec(t, ctx, conn, "create database pgq_narrow_first", "use pgq_narrow_first",
			"create table a (id bigint primary key)", "insert into a values (1)",
			"create table b (id bigint primary key)", "insert into b values (2), (2147483647), (2147483648)",
			"create table narrow (id int primary key, src int, dst int)", "insert into narrow values (1, 1, 2)",
			"create table wide (id int primary key, src bigint, dst bigint)", "insert into wide values (1, 1, 2)",
			"create table bb (id int primary key, src bigint, dst bigint)", "insert into bb values (1, 2, 2147483647), (2, 2, 2147483648)",
			fmt.Sprintf(declaration, "narrow"), fmt.Sprintf(declaration, "wide"))
		for _, graph := range []string{"narrow", "wide"} {
			for _, quantifier := range []struct{ shortest, walks string }{{"+", "{1,3}"}, {"*", "{0,3}"}, {"{2,3}", "{2,3}"}} {
				t.Run(graph+quantifier.shortest, func(t *testing.T) {
					shortest := graphRows(t, ctx, conn, "select * from graph_table(g_"+graph+" match p = any shortest (x is a)-[is e]->"+quantifier.shortest+
						"(y) columns (x.id as x, y.id as y, path_length(p) as n)) order by x, y")
					walks := graphRows(t, ctx, conn, "select x, y, min(n) from graph_table(g_"+graph+" match p = (x is a)-[is e]->"+quantifier.walks+
						"(y) columns (x.id as x, y.id as y, path_length(p) as n)) group by x, y order by x, y")
					require.Equal(t, walks, shortest)
				})
			}
			require.Equal(t, []string{"1|2|1", "1|2147483647|2", "1|2147483648|2"}, graphRows(t, ctx, conn,
				"select * from graph_table(g_"+graph+" match p = any shortest (x is a)-[is e]->+(y) columns (x.id as x, y.id as y, path_length(p) as n)) order by x, y"))
		}
	})
}

// An edge may point to a vertex that does not exist. No path ends there or
// passes through it, and the search does not fail at cte_max_recursion_depth
// because of it.
func TestGraphTableAnyShortestDanglingEdge(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists pgq_dangling")
		pgExec(t, ctx, conn, "create database pgq_dangling", "use pgq_dangling",
			"create table v (id int primary key, up int)", "insert into v values (1, 2), (2, 99), (3, null)",
			"create table e (id int primary key, src int, dst int)",
			// 99 does not exist, but has an edge to 3.
			"insert into e values (1, 1, 2), (2, 2, 99), (3, 99, 3)",
			"create property graph g vertex tables (v as v key (id) label v properties (id)) edge tables (e as e key (id) "+
				"source key (src) references v (id) destination key (dst) references v (id) label e no properties)",
			// The same edges in the rows of the vertices.
			"create property graph same vertex tables (v as v key (id) label v properties (id)) edge tables (v as e key (id) "+
				"source key (id) references v (id) destination key (up) references v (id) label e no properties)")
		for _, graph := range []string{"g", "same"} {
			search := func(quantifier string) []string {
				return graphRows(t, ctx, conn, "select * from graph_table("+graph+" match p = any shortest (a where a.id = 1)-[is e]->"+quantifier+
					"(b) columns (b.id as b, path_length(p) as n)) order by b")
			}
			for _, depth := range []string{"1000", "1"} {
				pgExec(t, ctx, conn, "set cte_max_recursion_depth = "+depth)
				require.Equal(t, []string{"1|0", "2|1"}, search("*"), graph+" at depth "+depth)
				require.Equal(t, []string{"2|1"}, search("+"), graph+" at depth "+depth)
			}
		}
		// With a direct edge 2->3, the path to 3 has two edges, not three.
		pgExec(t, ctx, conn, "set cte_max_recursion_depth = 1000", "insert into e values (4, 2, 3)")
		require.Equal(t, []string{"1|0", "2|1", "3|2"}, graphRows(t, ctx, conn,
			"select * from graph_table(g match p = any shortest (a where a.id = 1)-[is e]->*(b) columns (b.id as b, path_length(p) as n)) order by b"))
	})
}

// cte_max_recursion_depth limits recursive CTEs, not ANY SHORTEST searches:
// they end when no round reaches a new vertex.
func TestGraphTableAnyShortestBeyondRecursionDepth(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists pgq_long_chain")
		// A chain of eight edges, and a cycle back to its start.
		pgExec(t, ctx, conn, "create database pgq_long_chain", "use pgq_long_chain",
			"create table v (id int primary key)", "insert into v select result from generate_series(1, 9) g",
			"create table e (id int primary key, src int, dst int)", "insert into e select result, result, result + 1 from generate_series(1, 8) g",
			"insert into e values (9, 9, 1)",
			"create property graph g vertex tables (v as v key (id) label v properties (id)) edge tables (e as e key (id) "+
				"source key (src) references v (id) destination key (dst) references v (id) label e no properties)",
			"set cte_max_recursion_depth = 5")
		for quantifier, want := range map[string]string{"*": "9|8", "+": "9|9", "{2,}": "9|10", "{10,}": "9|18", "{1,50}": "9|9"} {
			require.Equal(t, []string{want}, graphRows(t, ctx, conn, "select count(*), max(n) from graph_table(g match p = any shortest (a where a.id = 1)-[is e]->"+
				quantifier+"(b) columns (path_length(p) as n)) x"), quantifier)
		}
		require.Equal(t, []string{"81|4"}, graphRows(t, ctx, conn, "select count(*), max(n) from graph_table(g match p = any shortest (a)-[is e]-*(b) columns (path_length(p) as n)) x"))
		// The same search written as a recursive CTE still stops at the limit.
		for _, query := range []string{
			"with recursive r(id, n) as (select 1, 0 union all select e.dst, r.n + 1 from r join e on e.src = r.id where r.n < 8) select count(*) from r",
			"with recursive r(id) as (select 1 union select e.dst from r join e on e.src = r.id) select count(*) from r",
		} {
			require.ErrorContains(t, graphQueryError(ctx, conn, query), "recursive level out of range", query)
		}
	})
}
