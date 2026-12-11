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

import "testing"

// DuckPGQ (github.com/cwida/duckpgq-extension, commit a0f9bf366f9c; MIT
// License), test/sql. References are file:line of each query. Besides the
// adaptations listed in graph_upstream_test.go, DuckPGQ statements are
// rewritten as follows: the colon label form (a:Person) becomes (a IS Person),
// FROM-first queries become SELECT * FROM, and a table without a declared key
// gets a primary key over the columns that identify its rows.
//
// Not ported, with the reason: EXPLAIN, DESCRIBE and settings that select
// DuckPGQ operators; GRAPH TABLE written as two words; rowid properties;
// list_transform lambdas; discriminated labels (LABEL ... IN mask(...));
// prepared statements across graph changes; and factorized_path_count.test,
// whose data comes from DuckDB's random() (TestGraphUpstreamDuckPGQPathCounts
// checks the same 2- and 3-hop counts on deterministic data).

const duckStudentSetup = `create table student (id bigint primary key, name varchar(16))`

var duckBasicSetup = []string{
	duckStudentSetup,
	"insert into student values (0, 'Daniel'), (1, 'Tavneet'), (2, 'Gabor'), (3, 'Peter'), (4, 'David')",
	"create table know (src bigint, dst bigint, createDate bigint, primary key (src, dst))",
	"insert into know values (0, 1, 10), (0, 2, 11), (0, 3, 12), (3, 0, 13), (1, 2, 14), (1, 3, 15), (2, 3, 16), (4, 3, 17)",
	"create table school (name varchar(16), id bigint primary key, kind varchar(16))",
	"insert into school values ('VU', 0, 'University'), ('UVA', 1, 'University')",
	"create table studyat (personId bigint, schoolId bigint, primary key (personId, schoolId))",
	"insert into studyat values (0, 0), (1, 0), (2, 1), (3, 1), (4, 1)",
}

const duckBasicDecl = `CREATE PROPERTY GRAPH pg
	VERTEX TABLES (
		student AS student KEY (id) LABEL person PROPERTIES (id, name),
		school AS school KEY (id) LABEL school PROPERTIES (name, id, kind))
	EDGE TABLES (
		know AS know KEY (src, dst) SOURCE KEY (src) REFERENCES student (id)
			DESTINATION KEY (dst) REFERENCES student (id) LABEL knows PROPERTIES (src, dst, createdate),
		studyat AS studyat KEY (personid, schoolid) SOURCE KEY (personid) REFERENCES student (id)
			DESTINATION KEY (schoolid) REFERENCES school (id) LABEL studyat PROPERTIES (personid, schoolid))`

var duckAllKnows = []string{"Daniel|Tavneet", "Daniel|Gabor", "Daniel|Peter", "Peter|Daniel", "Tavneet|Gabor", "Tavneet|Peter", "Gabor|Peter", "David|Peter"}

var duckBasicCases = []upstreamGraphCase{
	{ref: "basic_match:41", sql: "SELECT study.name, study.school FROM GRAPH_TABLE (pg MATCH (a IS Person)-[s IS StudyAt]->(b IS School) WHERE a.name = 'Daniel' COLUMNS (a.name as name, b.name as school)) study",
		want: []string{"Daniel|VU"}},
	{ref: "basic_match:52", sql: "SELECT study.name, study.school, study.know_name FROM GRAPH_TABLE (pg MATCH (a2 IS Person)-[s2 IS StudyAt]->(b IS School)<-[s IS StudyAt]-(a IS Person) WHERE a.name = 'Daniel' and a.id <> a2.id COLUMNS (a.name as name, b.name as school, a2.name as know_name)) study",
		want: []string{"Daniel|VU|Tavneet"}},
	{ref: "basic_match:64", sql: "SELECT study.id FROM GRAPH_TABLE (pg MATCH (a IS Person) COLUMNS (a.id)) study",
		want: []string{"0", "1", "2", "3", "4"}},
	{ref: "basic_match:78", sql: "SELECT study.a_id, study.name FROM GRAPH_TABLE (pg MATCH (a IS Person) WHERE a.id = 0 COLUMNS (a.id as a_id, a.name)) study",
		want: []string{"0|Daniel"}},
	{ref: "basic_match:90", sql: "SELECT study.a_name, study.b_name FROM GRAPH_TABLE (pg MATCH (a IS Person)-[k IS Knows]->(b IS Person) WHERE a.name = 'Daniel' COLUMNS (a.name as a_name, b.name as b_name)) study",
		want: []string{"Daniel|Tavneet", "Daniel|Gabor", "Daniel|Peter"}},
	{ref: "basic_match:103", sql: "SELECT study.a_name, study.b_name FROM GRAPH_TABLE (pg MATCH (a IS Person)-[k IS Knows]->(b IS Person) WHERE a.name = 'Daniel' and b.name = 'Gabor' COLUMNS (a.name as a_name, b.name as b_name)) study",
		want: []string{"Daniel|Gabor"}},
	{ref: "basic_match:114", sql: "SELECT study.a_name, study.b_name FROM GRAPH_TABLE (pg MATCH (a IS Person)<-[k IS Knows]-(b IS Person) WHERE a.name = 'Peter' COLUMNS (a.name as a_name, b.name as b_name)) study",
		want: []string{"Peter|Daniel", "Peter|Tavneet", "Peter|Gabor", "Peter|David"}},
	{ref: "basic_match:128", sql: "SELECT study.a_name, study.b_name FROM GRAPH_TABLE (pg MATCH (a IS Person)-[k IS Knows]-(b IS Person) WHERE a.name = 'Peter' COLUMNS (a.name as a_name, b.name as b_name)) study ORDER BY a_name, b_name",
		want: []string{"Peter|Daniel", "Peter|Daniel", "Peter|David", "Peter|Gabor", "Peter|Tavneet"}, ordered: true},
	{ref: "basic_match:144", sql: "SELECT study.a_name, study.b_name FROM GRAPH_TABLE (pg MATCH (a IS Person)<-[k IS Knows]->(b IS Person) WHERE a.name = 'Peter' COLUMNS (a.name as a_name, b.name as b_name)) study",
		err: "syntax error", note: "<-[ ]-> edges (G043) are outside the subset"},
	{ref: "basic_match:155", sql: "SELECT study.a_name, count(study.b_name) FROM GRAPH_TABLE (pg MATCH (a IS Person)-[k IS Knows]->(b IS Person) COLUMNS (a.name as a_name, b.name as b_name)) study GROUP BY study.a_name ORDER BY count(study.b_name) DESC, study.a_name",
		want: []string{"Daniel|3", "Tavneet|2", "David|1", "Gabor|1", "Peter|1"}, ordered: true},
	{ref: "basic_match:171", sql: "SELECT study.a_name, study.b_name, study.c_name FROM GRAPH_TABLE (pg MATCH (a IS Person)-[k IS Knows]->(b IS Person)-[k2 IS Knows]->(c IS Person)-[k3 IS Knows]->(a IS Person) COLUMNS (a.name as a_name, b.name as b_name, c.name as c_name)) study ORDER BY study.a_name, study.b_name, study.c_name",
		want: []string{"Daniel|Gabor|Peter", "Daniel|Tavneet|Peter", "Gabor|Peter|Daniel", "Peter|Daniel|Gabor", "Peter|Daniel|Tavneet", "Tavneet|Peter|Daniel"}, ordered: true},
	{ref: "basic_match:187", sql: "SELECT study.a_name, study.b_name FROM GRAPH_TABLE (pg MATCH (IS Person)-[k IS Knows]->(b IS Person) COLUMNS (a.name as a_name, b.name as b_name)) study", err: "unknown graph variable a"},
	{ref: "basic_match:196", sql: "SELECT study.a_name, study.b_name FROM GRAPH_TABLE (pg MATCH (a)-[k IS Knows]->(b IS Person) COLUMNS (a.ncame as a_name, b.name as b_name)) study", err: "unknown graph property a.ncame"},
	{ref: "basic_match:205", sql: "SELECT study.a_name, study.b_name FROM GRAPH_TABLE (pg MATCH ()-[k IS Knows]->(b IS Person) COLUMNS (a.name as a_name, b.name as b_name)) study", err: "unknown graph variable a"},
	{ref: "basic_match:215", sql: "SELECT * FROM GRAPH_TABLE (pg MATCH (a IS Person)-[k IS Knows]->(b IS Person) COLUMNS (a.name as a_name, b.name as b_name)) study", want: duckAllKnows},
	{ref: "basic_match:232", sql: "SELECT * FROM GRAPH_TABLE (pg MATCH (a IS PERSON)-[k IS knows]->(B IS Person) COLUMNS (a.name as a_name, b.name as b_name)) study", want: duckAllKnows},
	{ref: "basic_match:250", sql: "SELECT * FROM GRAPH_TABLE (pg MATCH (a IS PERSON)-[k IS knows]->(b IS person) COLUMNS (avg(a.id))) study",
		want: []string{"1.3750"}, note: "the aggregate spans every match"},
	{ref: "basic_match:261", sql: "SELECT * FROM GRAPH_TABLE (pg MATCH (a IS PERSON)-[k IS knows]->(b IS person) COLUMNS (a.*)) study", err: "all-properties"},
	{ref: "basic_match:313", sql: "SELECT * FROM GRAPH_TABLE (pg MATCH (a IS PERSON)-[k IS knows]->(b IS person) COLUMNS (a, k, b)) study",
		err: "GRAPH_TABLE element reference a", note: "element references in COLUMNS are outside the subset"},
	{ref: "basic_match:329", sql: "SELECT * FROM GRAPH_TABLE (pg MATCH (a IS PERSON)-[k IS knows]->(b IS person) COLUMNS (doesnotexist, k, b)) study", err: "doesnotexist must be qualified by a graph variable"},
}

func TestGraphUpstreamDuckPGQBasicMatch(t *testing.T) {
	runUpstreamGraphSuite(t, "pgq_duck_basic", []upstreamGraphStep{{setup: duckBasicSetup, graphs: []string{duckBasicDecl}, cases: duckBasicCases}})
}

func TestGraphUpstreamDuckPGQUndirectedAndKeyword(t *testing.T) {
	danielFriends := []string{"Daniel|David", "Daniel|Gabor", "Daniel|Peter", "Daniel|Peter", "Daniel|Tavneet"}
	runUpstreamGraphSuite(t, "pgq_duck_undirected", []upstreamGraphStep{{
		setup: []string{
			duckStudentSetup,
			"insert into student values (0, 'Daniel'), (1, 'Tavneet'), (2, 'Gabor'), (3, 'Peter'), (4, 'David')",
			"create table know (src bigint, dst bigint, createDate bigint, primary key (src, dst))",
			"insert into know values (0, 1, 10), (0, 2, 11), (0, 3, 12), (3, 0, 13), (1, 2, 14), (1, 3, 15), (2, 3, 16), (4, 3, 17), (4, 0, 18)",
			"create table person (id bigint not null primary key)",
			"insert into person values (1)",
			"create table person_knows_person (person1id bigint not null, person2id bigint not null, primary key (person1id, person2id))",
			"insert into person_knows_person values (1, 1)",
			"create table kw_student (id bigint primary key, name varchar(16))",
			"insert into kw_student values (0, 'Daniel'), (1, 'Tavneet')",
			"create table kw_know (src bigint, dst bigint, primary key (src, dst))",
			"insert into kw_know values (0, 1)",
		},
		graphs: []string{
			`CREATE PROPERTY GRAPH pg VERTEX TABLES (student AS student KEY (id) LABEL student PROPERTIES (id, name))
				EDGE TABLES (know AS know KEY (src, dst) SOURCE KEY (src) REFERENCES student (id)
				DESTINATION KEY (dst) REFERENCES student (id) LABEL know PROPERTIES (src, dst, createdate))`,
			`CREATE PROPERTY GRAPH self_loop_pg VERTEX TABLES (person AS person KEY (id) LABEL person PROPERTIES (id))
				EDGE TABLES (person_knows_person AS person_knows_person KEY (person1id, person2id)
				SOURCE KEY (person1id) REFERENCES person (id) DESTINATION KEY (person2id) REFERENCES person (id)
				LABEL knows PROPERTIES (person1id, person2id))`,
			`CREATE PROPERTY GRAPH kw VERTEX TABLES (kw_student AS student KEY (id) LABEL person PROPERTIES (id, name))
				EDGE TABLES (kw_know AS know KEY (src, dst) SOURCE KEY (src) REFERENCES student (id)
				DESTINATION KEY (dst) REFERENCES student (id) LABEL knows PROPERTIES (src, dst))`,
		},
		cases: []upstreamGraphCase{
			{ref: "undirected_edges:28", sql: `SELECT a.name AS person, b.name AS friend FROM ((SELECT know.src, know.dst FROM know) UNION ALL (SELECT know.dst, know.src FROM know)) AS k, student AS b, student AS a
				WHERE ((a.id = k.src) AND (b.id = k.dst) AND (a.name = 'Daniel')) ORDER BY person, friend`,
				want: danielFriends, ordered: true, note: "the upstream relational oracle"},
			{ref: "undirected_edges:41", sql: "SELECT person, friend FROM GRAPH_TABLE (pg MATCH (a IS Student)-[k IS know]-(b IS Student) WHERE a.name = 'Daniel' COLUMNS (a.name as person, b.name as friend)) g ORDER BY person, friend",
				want: danielFriends, ordered: true},
			{ref: "undirected_edges:58", sql: "SELECT * FROM GRAPH_TABLE (pg MATCH (a IS Student)-[k IS know]-(b IS Student) WHERE a.name = 'Daniel' COLUMNS (a.name as person, b.name as friend, k.createDate as cdate)) g ORDER BY person, friend, cdate",
				want: []string{"Daniel|David|18", "Daniel|Gabor|11", "Daniel|Peter|12", "Daniel|Peter|13", "Daniel|Tavneet|10"}, ordered: true},
			{ref: "undirected_edges:94", sql: "SELECT * FROM GRAPH_TABLE (self_loop_pg MATCH (person1 IS Person)-[k IS Knows]-(person1 IS Person) COLUMNS (k.Person1Id AS person1id, k.Person2Id AS person2id)) g",
				want: []string{"1|1"}},
			{ref: "graph_table_keyword:32", sql: "SELECT id FROM GRAPH_TABLE (kw MATCH (Person) COLUMNS (Person.id as id)) g ORDER BY id",
				want: []string{"0", "1"}, ordered: true},
			{ref: "graph_table_keyword:38", sql: "SELECT person, friend FROM GRAPH_TABLE (kw MATCH (p IS Person)-[k IS Knows]->(q IS Person) COLUMNS (p.name AS person, q.name AS friend)) g ORDER BY person, friend",
				want: []string{"Daniel|Tavneet"}, ordered: true},
			{ref: "graph_table_keyword:48", sql: "SELECT person, friend FROM GRAPH_TABLE (kw MATCH (q IS Person)<-[k IS Knows]-(p IS Person) COLUMNS (p.name AS person, q.name AS friend)) g ORDER BY person, friend",
				want: []string{"Daniel|Tavneet"}, ordered: true},
			{ref: "graph_table_keyword:58", sql: "SELECT gt.person, gt.friend FROM GRAPH_TABLE (kw MATCH (p IS Person)-[k IS Knows]->(q IS Person) COLUMNS (p.name AS person, q.name AS friend)) AS gt ORDER BY gt.person, gt.friend",
				want: []string{"Daniel|Tavneet"}, ordered: true},
		},
	}})
}

func TestGraphUpstreamDuckPGQUnionAndAnonymous(t *testing.T) {
	q := func(where, cols string) string {
		return "SELECT * FROM GRAPH_TABLE(pg MATCH (a IS Student" + where + ") COLUMNS (" + cols + ")) g"
	}
	id0, id1 := " WHERE a.id = 0", " WHERE a.id = 1"
	rdf := func(cols, rel string) string {
		return "SELECT concat('ex:', addr) AS addr, " + cols + " AS org, concat('ex:', p) AS p, '" + rel + "' AS rel FROM GRAPH_TABLE(rdf_pg MATCH (n0 IS Person)-[e0 IS LivesIn]->(n1 IS Location) COLUMNS (n1.id AS addr, n0.name AS org_name, n0.id AS p, n1.city AS city)) g WHERE city = 'Paris'"
	}
	rdfRows := []string{"ex:l1|Alice|ex:p1|ex:name", "ex:l1|Bob|ex:p2|ex:name", "ex:l1|ex:Person|ex:p1|rdf:type", "ex:l1|ex:Person|ex:p2|rdf:type"}
	runUpstreamGraphSuite(t, "pgq_duck_union", []upstreamGraphStep{{
		setup: []string{
			duckStudentSetup,
			"insert into student values (0, 'Daniel'), (1, 'Tavneet'), (2, 'Gabor'), (3, 'Peter'), (4, 'David')",
			"create table know (src bigint, dst bigint, createDate bigint, primary key (src, dst))",
			"insert into know values (0, 1, 10), (0, 2, 11), (0, 3, 12), (3, 0, 13), (1, 2, 14), (1, 3, 15), (2, 3, 16), (4, 3, 17)",
			// String keys are binary so that SQL equality distinguishes stored keys.
			"create table person (id varbinary(8) primary key, name varchar(16))",
			"insert into person values ('p1', 'Alice'), ('p2', 'Bob'), ('p3', 'Carol')",
			"create table location (id varbinary(8) primary key, city varchar(16))",
			"insert into location values ('l1', 'Paris'), ('l2', 'Berlin')",
			"create table livesin (person_id varbinary(8), location_id varbinary(8), primary key (person_id, location_id))",
			"insert into livesin values ('p1', 'l1'), ('p2', 'l1'), ('p3', 'l2')",
			"create table g40person (id int primary key, name varchar(8))",
			"insert into g40person values (1, 'A'), (2, 'B'), (3, 'C')",
			"create table g40school (id int primary key, name varchar(8))",
			"insert into g40school values (10, 'VU'), (11, 'UvA')",
			"create table g40knows (src int, dst int, primary key (src, dst))",
			"insert into g40knows values (1, 2), (2, 3)",
			"create table g40studyat (pid int, sid int, primary key (pid, sid))",
			"insert into g40studyat values (1, 10), (2, 10), (3, 11)",
		},
		graphs: []string{
			`CREATE PROPERTY GRAPH pg VERTEX TABLES (student AS student KEY (id) LABEL student PROPERTIES (id, name))
				EDGE TABLES (know AS know KEY (src, dst) SOURCE KEY (src) REFERENCES student (id)
				DESTINATION KEY (dst) REFERENCES student (id) LABEL know PROPERTIES (src, dst, createdate))`,
			`CREATE PROPERTY GRAPH rdf_pg VERTEX TABLES (person AS person KEY (id) LABEL person PROPERTIES (id, name),
				location AS location KEY (id) LABEL location PROPERTIES (id, city))
				EDGE TABLES (livesin AS livesin KEY (person_id, location_id) SOURCE KEY (person_id) REFERENCES person (id)
				DESTINATION KEY (location_id) REFERENCES location (id) LABEL livesin PROPERTIES (person_id, location_id))`,
			`CREATE PROPERTY GRAPH single VERTEX TABLES (g40person AS person KEY (id) LABEL person PROPERTIES (id, name))
				EDGE TABLES (g40knows AS knows KEY (src, dst) SOURCE KEY (src) REFERENCES person (id)
				DESTINATION KEY (dst) REFERENCES person (id) LABEL knows PROPERTIES (src, dst))`,
			`CREATE PROPERTY GRAPH g40 VERTEX TABLES (g40person AS person KEY (id) LABEL person PROPERTIES (id, name),
				g40school AS school KEY (id) LABEL school PROPERTIES (id, name))
				EDGE TABLES (g40knows AS knows KEY (src, dst) SOURCE KEY (src) REFERENCES person (id)
				DESTINATION KEY (dst) REFERENCES person (id) LABEL knows PROPERTIES (src, dst),
				g40studyat AS studyat KEY (pid, sid) SOURCE KEY (pid) REFERENCES person (id)
				DESTINATION KEY (sid) REFERENCES school (id) LABEL studyat PROPERTIES (pid, sid))`,
		},
		cases: []upstreamGraphCase{
			{ref: "union_graph_table:28", sql: q(id0, "a.name AS name") + " UNION ALL " + q(id1, "a.name AS name") + " ORDER BY name", want: []string{"Daniel", "Tavneet"}, ordered: true},
			{ref: "union_graph_table:38", sql: q(id0, "a.name AS name") + " UNION " + q(id0, "a.name AS name") + " ORDER BY name", want: []string{"Daniel"}, ordered: true},
			{ref: "union_graph_table:47", sql: q("", "a.name AS name") + " EXCEPT " + q(id0, "a.name AS name") + " ORDER BY name", want: []string{"David", "Gabor", "Peter", "Tavneet"}, ordered: true},
			{ref: "union_graph_table:59", sql: q("", "a.name AS name") + " INTERSECT " + q(id0, "a.name AS name") + " ORDER BY name", want: []string{"Daniel"}, ordered: true},
			{ref: "union_graph_table:68", sql: "WITH cte AS (" + q(id0, "a.name AS name") + " UNION ALL " + q(id1, "a.name AS name") + ") SELECT * FROM cte ORDER BY name", want: []string{"Daniel", "Tavneet"}, ordered: true},
			{ref: "union_graph_table:81", sql: "WITH friends AS (SELECT * FROM GRAPH_TABLE(pg MATCH (a IS Student WHERE a.name = 'Daniel')-[k IS know]->(b IS Student) COLUMNS (b.name)) g) SELECT * FROM friends UNION ALL " + q(" WHERE a.id = 4", "a.name AS name") + " ORDER BY name",
				want: []string{"David", "Gabor", "Peter", "Tavneet"}, ordered: true},
			{ref: "union_graph_table:99", sql: "WITH cte1 AS (" + q(id0, "a.id AS id, a.name AS name") + "), cte2 AS (" + q(id1, "a.id AS id, a.name AS name") + ") SELECT * FROM cte1 UNION ALL SELECT * FROM cte2 ORDER BY id",
				want: []string{"0|Daniel", "1|Tavneet"}, ordered: true},
			{ref: "union_graph_table:142", sql: rdf("'ex:Person'", "rdf:type") + " UNION " + rdf("org_name", "ex:name"), want: rdfRows, note: "concat() for ||"},
			{ref: "union_graph_table:162", sql: rdf("'ex:Person'", "rdf:type") + " UNION ALL " + rdf("org_name", "ex:name"), want: rdfRows, note: "concat() for ||"},
			{ref: "G040_anonymous_elements:38", sql: "SELECT * FROM GRAPH_TABLE (single MATCH ()-[k IS Knows]->(b IS Person) COLUMNS (b.name)) g ORDER BY 1", want: []string{"B", "C"}, ordered: true},
			{ref: "G040_anonymous_elements:44", sql: "SELECT * FROM GRAPH_TABLE (g40 MATCH ( IS Person)-[s IS StudyAt]->(b IS School) COLUMNS (b.name)) g ORDER BY 1", want: []string{"UvA", "VU", "VU"}, ordered: true},
			{ref: "G040_anonymous_elements:52", sql: "SELECT * FROM GRAPH_TABLE (single MATCH (a IS Person)-[IS knows]->(b IS Person) COLUMNS (a.name, b.name AS name_2)) g ORDER BY 1", want: []string{"A|B", "B|C"}, ordered: true, note: "unlabeled edge spelled as every edge label"},
			{ref: "G040_anonymous_elements:58", sql: "SELECT * FROM GRAPH_TABLE (g40 MATCH (a IS Person)-[ IS Knows]->(b IS Person) COLUMNS (a.name, b.name AS name_2)) g ORDER BY 1", want: []string{"A|B", "B|C"}, ordered: true},
			{ref: "G040_anonymous_elements:65", sql: "SELECT * FROM GRAPH_TABLE (single MATCH (a IS Person)-[IS knows]->()) g ORDER BY 1", err: "syntax error", note: "COLUMNS is required (G905 is outside the subset)"},
			{ref: "G040_anonymous_elements:72", sql: "SELECT * FROM GRAPH_TABLE (single MATCH (a IS Person)-[IS knows]->() COLUMNS (*)) g", err: "all-properties"},
			{ref: "G040_anonymous_elements:121", sql: "SELECT * FROM GRAPH_TABLE (single MATCH ()-[IS knows]->()-[IS knows]->() COLUMNS (1 AS one)) g", want: []string{"1"}, note: "unlabeled edges spelled as every edge label"},
			{ref: "G040_anonymous_elements:127", sql: "SELECT * FROM GRAPH_TABLE (g40 MATCH (a IS Person)-[IS knows|studyat]->(b IS School) COLUMNS (a.name, b.name AS name_2)) g ORDER BY 1", want: []string{"A|VU", "B|VU", "C|UvA"}, ordered: true},
			{ref: "G040_anonymous_elements:134", sql: "SELECT * FROM GRAPH_TABLE (g40 MATCH (a IS School)<-[IS knows|studyat]-(b IS Person) COLUMNS (a.name, b.name AS name_2)) g ORDER BY 1, 2", want: []string{"UvA|C", "VU|A", "VU|B"}, ordered: true},
			{ref: "G040_anonymous_elements:141", sql: "SELECT * FROM GRAPH_TABLE (g40 MATCH (a IS Person)-[IS knows|studyat]-(b IS Person) COLUMNS (a.name, b.name AS name_2)) g ORDER BY 1, 2", want: []string{"A|B", "B|A", "B|C", "C|B"}, ordered: true},
			{ref: "G040_anonymous_elements:150", sql: "SELECT * FROM GRAPH_TABLE (g40 MATCH ()-[s IS StudyAt]->(b IS School) COLUMNS (b.name)) g ORDER BY 1", want: []string{"UvA", "VU", "VU"}, ordered: true,
				note: "deviation: DuckPGQ requires a label on an anonymous vertex when the graph has several vertex tables; SQL/PGQ lets () match any vertex"},
			{ref: "G040_anonymous_elements:155", sql: "SELECT * FROM GRAPH_TABLE (g40 MATCH (a IS School)-[IS knows|studyat]->(b IS Person) COLUMNS (a.name, b.name AS name_2)) g",
				note: "deviation: DuckPGQ rejects an edge pattern that no edge table satisfies; MatrixOne returns no rows"},
		},
	}})
}
