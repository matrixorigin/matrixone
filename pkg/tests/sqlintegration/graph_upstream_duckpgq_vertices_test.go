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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

// DuckPGQ pattern_matching/vertex_elimination.test and
// create_pg/incomplete_edges.test (see graph_upstream_duckpgq_test.go).
//
// DuckPGQ by default trusts that edge endpoints reference existing vertices
// and may skip the vertex join. MatrixOne implements SQL/PGQ's implicit
// removal of incomplete edges (G941): an edge whose endpoint has no vertex row
// never matches. Where the two disagree, the expected rows are DuckPGQ's with
// vertex join elimination disabled, which follow the strict semantics.

var duckVertexSetup = []string{
	"create table person (id bigint primary key, name varchar(16))",
	"create table tag (id bigint primary key, name varchar(16))",
	"create table category (id bigint primary key, name varchar(16))",
	"create table firm (id bigint primary key, name varchar(16))",
	"create table organisation (id bigint primary key, name varchar(16), mask bigint)",
	"create table flight (carrier varbinary(8), number int, primary key (carrier, number))",
	"create table forum (id bigint primary key, title varchar(16))",
	"create table knows (src bigint not null, dst bigint not null, primary key (src, dst))",
	// hasinterest rows are not unique by their columns (one tagId is NULL), so
	// a synthetic id identifies each edge.
	"create table hasinterest (id int primary key, personId bigint not null, tagId bigint)",
	"create table hascategory (tagId bigint not null, categoryId bigint not null, primary key (tagId, categoryId))",
	"create table hasmoderator (forumId bigint, personId bigint, primary key (forumId, personId))",
	"create table worksat (personId bigint, organisationId bigint, primary key (personId, organisationId))",
	"create table books (personId bigint, carrier varbinary(8), number int, primary key (personId, carrier, number))",
	"insert into person values (1, 'Alice'), (2, 'Bob'), (3, 'Carol')",
	"insert into tag values (10, 't1'), (11, 't2')",
	"insert into category values (100, 'Athlete'), (101, 'Artist')",
	"insert into firm values (2, 'CWI')",
	"insert into organisation values (200, 'VU', 1), (201, 'CWI', 2)",
	"insert into flight values ('KL', 1), ('KL', 2), ('LH', 1)",
	"insert into forum values (1000, 'f1')",
	"insert into knows values (1, 2), (2, 3), (3, 1), (1, 3)",
	"insert into hasinterest values (1, 1, 10), (2, 2, 10), (3, 3, 11), (4, 1, NULL)",
	"insert into hascategory values (10, 100), (11, 101)",
	"insert into hasmoderator values (1000, 1)",
	"insert into worksat values (1, 200), (2, 201), (3, 201)",
	"insert into books values (1, 'KL', 1), (2, 'KL', 1), (3, 'LH', 1)",
}

const duckVertexDecl = `CREATE PROPERTY GRAPH g
	VERTEX TABLES (
		person AS person KEY (id) LABEL person PROPERTIES (id, name),
		tag AS tag KEY (id) LABEL tag PROPERTIES (id, name),
		category AS category KEY (id) LABEL category PROPERTIES (id, name),
		firm AS firm KEY (id) LABEL firm PROPERTIES (id, name),
		organisation AS organisation KEY (id) LABEL organisation PROPERTIES (id, name, mask),
		flight AS flight KEY (carrier, number) LABEL flight PROPERTIES (carrier, number),
		forum AS forum KEY (id) LABEL forum PROPERTIES (id, title))
	EDGE TABLES (
		knows AS knows KEY (src, dst) SOURCE KEY (src) REFERENCES person (id)
			DESTINATION KEY (dst) REFERENCES person (id) LABEL knows PROPERTIES (src, dst),
		hasinterest AS hasinterest KEY (id) SOURCE KEY (personid) REFERENCES person (id)
			DESTINATION KEY (tagid) REFERENCES tag (id) LABEL hasinterest PROPERTIES (personid, tagid),
		hascategory AS hascategory KEY (tagid, categoryid) SOURCE KEY (tagid) REFERENCES tag (id)
			DESTINATION KEY (categoryid) REFERENCES category (id) LABEL hascategory PROPERTIES (tagid, categoryid),
		hasmoderator AS hasmoderator KEY (forumid, personid) SOURCE KEY (forumid) REFERENCES forum (id)
			DESTINATION KEY (personid) REFERENCES person (id) LABEL hasmoderator PROPERTIES (forumid, personid),
		worksat AS worksat KEY (personid, organisationid) SOURCE KEY (personid) REFERENCES person (id)
			DESTINATION KEY (organisationid) REFERENCES organisation (id) LABEL worksat PROPERTIES (personid, organisationid),
		books AS books KEY (personid, carrier, number) SOURCE KEY (personid) REFERENCES person (id)
			DESTINATION KEY (carrier, number) REFERENCES flight (carrier, number) LABEL books PROPERTIES (personid, carrier, number))`

const duckAthletes = "SELECT * FROM GRAPH_TABLE (g MATCH (p IS Person)-[hi IS hasInterest]->(t IS Tag)-[hc IS hasCategory]->(c IS Category) WHERE c.name = ? COLUMNS (p.id AS id, t.id AS tagId)) g"

var duckKnowsEither = []string{"1|2", "1|3", "1|3", "2|1", "2|3", "3|1", "3|1", "3|2"}

var duckVertexCases = []upstreamGraphCase{
	{ref: "vertex_elimination:145", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (p IS Person)-[hi IS hasInterest]->(t IS Tag)-[hc IS hasCategory]->(c IS Category) WHERE c.name = 'Athlete' COLUMNS (p.id, t.id AS tagId)) g",
		want: []string{"1|10", "2|10"}},
	{ref: "vertex_elimination:156", sql: "SELECT id, tagId FROM GRAPH_TABLE (g MATCH (p IS Person)-[hi IS hasInterest]->(t IS Tag)-[hc IS hasCategory]->(c IS Category) WHERE c.name = 'Athlete' COLUMNS (p.id, t.id AS tagId)) g",
		want: []string{"1|10", "2|10"}},
	{ref: "vertex_elimination:230", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (p IS Person)-[hi IS hasInterest]->(t IS Tag)-[hc IS hasCategory]->(c IS Category) WHERE p.id + t.id > 11 COLUMNS (p.id * 2 AS doubled, c.name)) g",
		want: []string{"4|Athlete", "6|Artist"}},
	{ref: "vertex_elimination:303", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (p IS Person)-[hi IS hasInterest]->(t IS Tag) WHERE t.name = 't1' COLUMNS (p.id)) g",
		want: []string{"1", "2"}},
	{ref: "vertex_elimination:411", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (p IS Person) COLUMNS (p.id)) g", want: []string{"1", "2", "3"}},
	{ref: "vertex_elimination:436", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (f IS Forum)-[m IS hasModerator]->(p IS Person) COLUMNS (f.id, p.id AS id_2)) g", want: []string{"1000|1"}},
	{ref: "vertex_elimination:462", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (a IS Person)-[k IS knows]->(b IS Person), (a IS Person)-[hi IS hasInterest]->(t IS Tag) COLUMNS (a.id, b.name, t.name AS name_2)) g",
		want: []string{"1|Bob|t1", "1|Carol|t1", "2|Carol|t1", "3|Alice|t2"}},
	{ref: "vertex_elimination:480", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (a IS Person)-[k1 IS knows]->(b IS Person)-[k2 IS knows]->(a IS Person) COLUMNS (a.id, b.id AS id_2)) g",
		want: []string{"1|3", "3|1"}},
	{ref: "vertex_elimination:490", sql: "SELECT count(*) FROM GRAPH_TABLE (g MATCH (a IS Person)-[k IS knows]->(a IS Person) COLUMNS (a.id)) g", want: []string{"0"}},
	{ref: "vertex_elimination:504", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (a IS Person)-[k IS knows]-(b IS Person) COLUMNS (a.id, b.id AS id_2)) g", want: duckKnowsEither},
	{ref: "vertex_elimination:535", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (a IS Person)-[k IS knows]-(b IS Firm) COLUMNS (a.id, b.id AS id_2)) g",
		note: "deviation: DuckPGQ joins knows endpoints to Firm rows by key value (1|2, 3|2); knows references Person only, so no assignment exists"},
	{ref: "vertex_elimination:544", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (a IS Person)<-[k IS knows]->(b IS Person) COLUMNS (a.id, b.id AS id_2)) g",
		err: "syntax error", note: "<-[ ]-> edges (G043) are outside the subset"},
	{ref: "vertex_elimination:624", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (p IS Person)-[b IS books]->(f IS Flight) WHERE f.carrier = 'KL' COLUMNS (p.id, f.carrier, f.number)) g",
		want: []string{"1|KL|1", "2|KL|1"}},
	{ref: "vertex_elimination:643", sql: "SELECT id, other FROM GRAPH_TABLE (g MATCH (p IS Person)-[b IS books]->(f IS Flight)<-[b2 IS books]-(p2 IS Person) WHERE p.id <> p2.id COLUMNS (p.id, p2.id AS other)) g",
		want: []string{"1|2", "2|1"}},
	{ref: "vertex_elimination:658", sql: "SELECT count(*) FROM GRAPH_TABLE (g MATCH (p IS Person)-[hi IS hasInterest]->(t IS Tag) COLUMNS (t.id)) g", want: []string{"3"}},
	{ref: "vertex_elimination:665", sql: "SELECT count(*) FROM GRAPH_TABLE (g MATCH (p IS Person)-[hi IS hasInterest]->(t IS Tag) COLUMNS (t.id)) g WHERE id IS NULL", want: []string{"0"}},
}

// After DuckPGQ inserts edges whose tag 99 and flight XX 9 do not exist.
var duckDanglingCases = []upstreamGraphCase{
	{ref: "vertex_elimination:681,718", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (p IS Person)-[hi IS hasInterest]->(t IS Tag) COLUMNS (p.id AS id, t.id AS tagId)) g",
		want: []string{"1|10", "2|10", "3|11"}, note: "deviation at 681: with vertex join elimination DuckPGQ also returns 2|99; 718 disables it"},
	{ref: "vertex_elimination:692", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (p IS Person)-[b IS books]->(f IS Flight) COLUMNS (p.id, f.carrier, f.number)) g",
		want: []string{"1|KL|1", "2|KL|1", "3|LH|1"}, note: "deviation: DuckPGQ also returns the dangling 1|XX|9"},
	{ref: "vertex_elimination:704", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (p IS Person)-[hi IS hasInterest]->(t IS Tag) WHERE t.name IS NOT NULL COLUMNS (p.id, t.id AS tagId)) g",
		want: []string{"1|10", "2|10", "3|11"}},
	{ref: "vertex_elimination:738", sql: duckAthletes, args: []any{"Athlete"}, want: []string{"1|10", "2|10"}},
	{ref: "vertex_elimination:744", sql: duckAthletes, args: []any{"Artist"}, want: []string{"3|11"}},
}

func TestGraphUpstreamDuckPGQVertexElimination(t *testing.T) {
	runUpstreamGraphSuite(t, "pgq_duck_vertices", []upstreamGraphStep{
		{setup: duckVertexSetup, graphs: []string{duckVertexDecl}, cases: duckVertexCases},
		{setup: []string{"insert into hasinterest values (5, 2, 99)", "insert into books values (1, 'XX', 9)"}, cases: duckDanglingCases},
	})
}

// DuckPGQ rejects a graph declaration while an edge row has an endpoint
// without a vertex. SQL/PGQ (G941) and MatrixOne accept the declaration, and
// such an edge, like one with a NULL endpoint, matches nothing.
func TestGraphUpstreamDuckPGQIncompleteEdges(t *testing.T) {
	runUpstreamGraphSuite(t, "pgq_duck_incomplete", []upstreamGraphStep{{
		setup: []string{
			"create table person (id bigint primary key, name varchar(16))",
			"insert into person values (1, 'Alice'), (2, 'Bob')",
			"create table knows (id int primary key, src bigint, dst bigint)",
			"insert into knows values (1, 1, 2), (2, 2, 1), (3, 1, NULL), (4, NULL, 2), (5, 2, 99)",
			"create table flight (carrier varbinary(8), number int, primary key (carrier, number))",
			"insert into flight values ('KL', 1), ('LH', 1)",
			"create table books (personId bigint, carrier varbinary(8), number int, primary key (personId, carrier, number))",
			"insert into books values (1, 'KL', 1), (1, 'XX', 9)",
		},
		graphs: []string{`CREATE PROPERTY GRAPH g
			VERTEX TABLES (person AS person KEY (id) LABEL person PROPERTIES (id, name),
				flight AS flight KEY (carrier, number) LABEL flight PROPERTIES (carrier, number))
			EDGE TABLES (
				knows AS knows KEY (id) SOURCE KEY (src) REFERENCES person (id)
					DESTINATION KEY (dst) REFERENCES person (id) LABEL knows PROPERTIES (src, dst),
				books AS books KEY (personid, carrier, number) SOURCE KEY (personid) REFERENCES person (id)
					DESTINATION KEY (carrier, number) REFERENCES flight (carrier, number) LABEL books PROPERTIES (personid))`},
		cases: []upstreamGraphCase{
			{ref: "incomplete_edges:69", sql: "SELECT * FROM GRAPH_TABLE (g MATCH (a IS Person)-[k IS knows]->(b IS Person) COLUMNS (a.id AS a, b.id AS b)) g",
				want: []string{"1|2", "2|1"}, note: "includes the dangling edge 2->99 that DuckPGQ refuses at declaration (24)"},
			{ref: "incomplete_edges:128", sql: "SELECT count(*) FROM GRAPH_TABLE (g MATCH (p IS Person)-[b IS books]->(f IS Flight) COLUMNS (p.id)) g",
				want: []string{"1"}, note: "deviation: DuckPGQ counts 2, including the dangling booking of XX 9"},
		},
	}})
}

// factorized_path_count.test checks 2- and 3-hop counts on a skewed follows
// graph that DuckDB generates with random(). This test generates a skewed
// graph deterministically (ten hub vertices receive 1,500 extra edges) and
// compares every GRAPH_TABLE result with the equivalent SQL joins.
func TestGraphUpstreamDuckPGQPathCounts(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn := testutils.RequireCN(t, c, 0)
		const database = "pgq_duck_path_counts"
		db, conn := openGraphDatabase(t, ctx, cn, database)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		defer conn.Close()
		graphExec(t, ctx, conn,
			"create table person (id bigint primary key, age int)",
			"insert into person select result, 18 + (result * 37) % 60 from generate_series(1, 1000) g",
			"create table follows (id bigint primary key, src bigint, dst bigint)",
			"insert into follows select result, (result * 7919) % 1000 + 1, (result * 104729) % 1000 + 1 from generate_series(1, 8000) g",
			"insert into follows select 8000 + result, (result * 31) % 1000 + 1, (result % 10) * 100 + 1 from generate_series(1, 1500) g",
			"insert into follows values (100000, 1, 5000)") // dangling destination
		defer registerGraph(t, ctx, conn, `CREATE PROPERTY GRAPH g VERTEX TABLES (person AS person KEY (id) LABEL person PROPERTIES (id, age))
			EDGE TABLES (follows AS follows KEY (id) SOURCE KEY (src) REFERENCES person (id)
			DESTINATION KEY (dst) REFERENCES person (id) LABEL follows PROPERTIES (id))`)()

		const twoHop = "(a IS person)-[r1 IS follows]->(b IS person)-[r2 IS follows]->(c IS person)"
		const twoHopSQL = "person a join follows r1 on r1.src = a.id join person b on b.id = r1.dst join follows r2 on r2.src = b.id join person c on c.id = r2.dst"
		for _, tc := range []struct {
			name, graph, sql string
			empty            bool
		}{
			{"factorized_path_count:63 two hops",
				"select count(*) from graph_table(g match " + twoHop + " columns (a.id as a_id)) g",
				"select count(*) from " + twoHopSQL, false},
			{"factorized_path_count:81 filtered",
				"select count(*) from graph_table(g match " + twoHop + " where b.age < 50 and c.age > 25 columns (a.id as a_id)) g",
				"select count(*) from " + twoHopSQL + " where b.age < 50 and c.age > 25", false},
			{"factorized_path_count:90 three hops",
				"select count(*) from graph_table(g match " + twoHop + "-[r3 IS follows]->(d IS person) columns (a.id as a_id)) g",
				"select count(*) from " + twoHopSQL + " join follows r3 on r3.src = c.id join person d on d.id = r3.dst", false},
			{"factorized_path_count:98 grouped",
				"select b_id, count(*) from graph_table(g match " + twoHop + " columns (b.id as b_id)) g group by b_id order by 2 desc, 1 limit 3",
				"select b.id, count(*) from " + twoHopSQL + " group by b.id order by 2 desc, 1 limit 3", false},
			{"factorized_path_count:109 aggregates",
				"select count(*), sum(a_id), min(a_id), max(c_age), count(c_age), sum(c_age) from graph_table(g match " + twoHop + " columns (a.id as a_id, c.age as c_age)) g",
				"select count(*), sum(a.id), min(a.id), max(c.age), count(c.age), sum(c.age) from " + twoHopSQL, false},
			{"factorized_path_count:117 empty",
				"select count(*) from graph_table(g match " + twoHop + " where b.age > 1000 columns (a.id as a_id)) g",
				"select count(*) from " + twoHopSQL + " where b.age > 1000", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got := graphRows(t, ctx, conn, tc.graph)
				require.Equal(t, graphRows(t, ctx, conn, tc.sql), got)
				// The generated graph must produce matches except where the filter excludes all.
				require.Equal(t, tc.empty, got[0] == "0" || got[0] == "0|NULL|NULL|NULL|0|NULL", got)
			})
		}
	})
}
