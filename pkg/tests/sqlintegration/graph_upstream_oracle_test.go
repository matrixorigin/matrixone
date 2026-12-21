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

// Oracle Database 23ai/26ai documented SQL property graph examples over the
// students graph. Oracle publishes no regression suite; these cases restate
// the documented sample data and queries, and the expected rows are the
// results the documentation shows. References:
//   - sqlrf: Oracle Database 26 SQL Language Reference, "GRAPH_TABLE Operator"
//     and "Value Expressions for GRAPH_TABLE";
//   - spgdg: Oracle Property Graph 23.4 Developer's Guide, "Examples for SQL
//     Property Graph Queries" (Example 5-n) and "Creating a SQL Property Graph".
//
// The sample uses the 23.4 table names. birthdate AS dob is stored in a dob
// column. Not ported: JSON dot notation, AS OF SCN/TIMESTAMP, PL/SQL
// functions, and the examples that aggregate over a quantified pattern or
// iterate over its elements (aggregation, MATCHNUM 2, ELEMENT_NUMBER, PATH_NAME
// and Example 5-15).

var oracleStudentsSetup = []string{
	"create table university (id int primary key, name varchar(10))",
	"insert into university values (1, 'ABC'), (2, 'XYZ')",
	"create table persons (person_id int primary key, name varchar(10), birthdate date, height double, dob date)",
	`insert into persons values (1, 'John', '1963-06-13', 1.8, '1963-06-13'), (2, 'Mary', '1982-09-25', 1.65, '1982-09-25'),
		(3, 'Bob', '1966-03-11', 1.75, '1966-03-11'), (4, 'Alice', '1987-02-01', 1.7, '1987-02-01')`,
	"create table student_of (s_id int primary key, s_univ_id int, s_person_id int, subject varchar(10))",
	"insert into student_of values (1, 1, 1, 'Arts'), (2, 1, 3, 'Music'), (3, 2, 2, 'Math'), (4, 2, 4, 'Science')",
	"create table friends (friendship_id int primary key, person_a int, person_b int, meeting_date date)",
	"insert into friends values (1, 1, 3, '2000-09-01'), (2, 2, 4, '2000-09-19'), (3, 2, 1, '2000-09-19'), (4, 3, 2, '2001-07-10')",
	// Oracle "Creating a SQL Property Graph": a height property of another type.
	"create table t2 (id int primary key, height varchar(4))",
	"insert into t2 values (1, '1.80'), (2, '1.65')",
}

var oracleGraphs = []string{
	`CREATE PROPERTY GRAPH students_graph
		VERTEX TABLES (
			persons AS persons KEY (person_id) LABEL person PROPERTIES (person_id, name, dob) LABEL person_ht PROPERTIES (height),
			university AS university KEY (id) LABEL university PROPERTIES (id, name))
		EDGE TABLES (
			friends AS friends KEY (friendship_id) SOURCE KEY (person_a) REFERENCES persons (person_id)
				DESTINATION KEY (person_b) REFERENCES persons (person_id) LABEL friends PROPERTIES (friendship_id, meeting_date),
			student_of AS student_of KEY (s_id) SOURCE KEY (s_person_id) REFERENCES persons (person_id)
				DESTINATION KEY (s_univ_id) REFERENCES university (id) LABEL student_of PROPERTIES (subject))`,
}

var oracleCases = []upstreamGraphCase{
	{ref: "sqlrf GRAPH_TABLE example", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a IS person) -[e IS friends]- (b IS person) WHERE a.name = 'John' COLUMNS (b.name AS name)) g",
		want: []string{"Mary", "Bob"}},
	{ref: "sqlrf property reference 1", sql: "SELECT GT.name, GT.birthday FROM GRAPH_TABLE (students_graph MATCH (p IS person|university) COLUMNS (p.name AS name, p.dob AS birthday)) GT ORDER BY GT.birthday, GT.name",
		want: []string{"John|1963-06-13", "Bob|1966-03-11", "Mary|1982-09-25", "Alice|1987-02-01", "ABC|NULL", "XYZ|NULL"},
		note: "compared as a multiset: Oracle sorts NULL last and MySQL first"},
	{ref: "sqlrf property reference 2", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (n IS person) COLUMNS (n.name AS name, n.height AS height)) g ORDER BY height",
		want: []string{"Mary|1.65", "Alice|1.7", "Bob|1.75", "John|1.8"}, ordered: true, note: "height comes from label person_ht, which the pattern does not name"},
	{ref: "sqlrf vertex id 1", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (p1 IS person) -[e1 IS friends]- (p2 IS person) WHERE p1.name = 'Mary' COLUMNS (vertex_id(p2) AS p2_id)) g",
		err: "GRAPH_TABLE graph function vertex_id(p2)", note: "VERTEX_ID (G100) is outside the subset"},
	{ref: "sqlrf vertex equal 1", sql: "SELECT name FROM GRAPH_TABLE (students_graph MATCH (p IS person) -[IS friends]- (friend IS person) -[IS friends]- (friend_of_friend IS person) WHERE p.name = 'Mary' AND p.person_id <> friend_of_friend.person_id COLUMNS (friend_of_friend.name AS name)) g ORDER BY name",
		want: []string{"Bob", "John"}, ordered: true, note: "NOT vertex_equal(p, friend_of_friend) spelled as key inequality"},
	{ref: "sqlrf source and destination 1", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (p1 IS person) -[e IS friends]- (p2 IS person) WHERE p1.name = 'Mary' COLUMNS (e.friendship_id AS friendship_id, CASE WHEN p1 IS SOURCE OF e THEN p1.name ELSE p2.name END AS from_person)) g",
		err: "syntax error", note: "IS SOURCE OF (G112) is outside the subset"},
	{ref: "sqlrf matchnum 1", sql: "SELECT count(*), count(DISTINCT matchnum), group_concat(name ORDER BY name) FROM GRAPH_TABLE (students_graph MATCH (p IS person) COLUMNS (MATCHNUM() AS matchnum, p.name AS name)) g",
		want: []string{"4|4|Alice,Bob,John,Mary"}, note: "the numbering order is unspecified, so the adaptation checks one distinct number per match"},
	{ref: "sqlrf is labeled 1", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (p1 IS person) -[IS friends|student_of]-> (x IS person|university) WHERE p1.name = 'Bob' COLUMNS (CASE WHEN x IS LABELED person THEN 'PERSON' ELSE 'UNIVERSITY' END AS label)) g",
		err: "syntax error", note: "IS LABELED (G111) is outside the subset"},
	{ref: "sqlrf property exists 1", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (x IS person|university) COLUMNS (PROPERTY_EXISTS(x, dob) AS has_dob)) g",
		want: []string{"1", "1", "1", "1", "0", "0"}, note: "MatrixOne returns BOOL as 1 and 0"},
	{ref: "spgdg sql graph queries sample", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a IS person) -[e IS friends]-> (b IS person WHERE b.name = 'Mary') WHERE a.name = 'John' COLUMNS (a.name AS person_a, b.name AS person_b)) g",
		note: "no result shown; John's only outgoing friendship is with Bob"},
	{ref: "spgdg 5-5", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a IS person) -[e IS friends]-> (b IS person WHERE b.name='Alice') WHERE a.name='Mary' COLUMNS (a.name AS person_a, b.name AS person_b)) g",
		want: []string{"Mary|Alice"}},
	{ref: "spgdg 5-6", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a IS person) <-[e IS friends]- (b IS person WHERE b.name='Mary') WHERE a.name='Alice' COLUMNS (a.name AS person_a, b.name AS person_b)) g",
		want: []string{"Alice|Mary"}},
	{ref: "spgdg 5-7", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a IS person) -[e IS friends] - (b IS person WHERE b.name='Alice' OR b.name='Mary') WHERE (a.name='Alice' OR a.name='Mary') COLUMNS (a.name AS person_a, b.name AS person_b)) g",
		want: []string{"Mary|Alice", "Alice|Mary"}},
	{ref: "spgdg 5-8", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a IS person) -[]-> (b IS person) COLUMNS (a.name AS person_a, b.name AS person_b)) g",
		want: []string{"Mary|John", "Bob|Mary", "John|Bob", "Mary|Alice"}},
	{ref: "spgdg 5-9", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a IS person WHERE a.name = 'John') -[IS friends]-> (b IS person), (a IS person WHERE a.name = 'John') -[IS student_of]-> (c IS university) COLUMNS (a.name AS person_a, b.name AS person_b, c.name as university)) g",
		want: []string{"John|Bob|ABC"}},
	{ref: "spgdg 5-11", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a IS person) -[IS friends]-> (b IS person) -[IS friends]-> (c IS person) -[IS friends]-> (a) COLUMNS (a.name AS person_a, b.name AS person_b, c.name AS person_c)) g",
		want: []string{"Bob|Mary|John", "John|Bob|Mary", "Mary|John|Bob"}},
	{ref: "spgdg 5-12", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a is person|university) COLUMNS (a.name AS name, a.dob AS dob)) g",
		want: []string{"John|1963-06-13", "Mary|1982-09-25", "Bob|1966-03-11", "Alice|1987-02-01", "ABC|NULL", "XYZ|NULL"}},
	{ref: "spgdg 5-13", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a IS person), (a IS person_ht) COLUMNS (a.name as name, a.dob as dob, a.height as height)) g",
		want: []string{"John|1963-06-13|1.8", "Mary|1982-09-25|1.65", "Bob|1966-03-11|1.75", "Alice|1987-02-01|1.7"}},
	{ref: "spgdg 5-14 exact", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a is person WHERE a.name='Mary') -[is friends]->{2} (b is person) COLUMNS (a.name AS a , b.name AS b)) g",
		want: []string{"Mary|Bob"}},
	{ref: "spgdg 5-14 range", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a is person WHERE a.name='Mary') -[is friends]->{1, 2} (b is person) COLUMNS (a.name AS a , b.name AS b)) g",
		want: []string{"Mary|Alice", "Mary|John", "Mary|Bob"}},
	{ref: "spgdg 5-14 upper bound", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a is person WHERE a.name='Mary') -[is friends]->{,2} (b is person) COLUMNS (a.name AS a , b.name AS b)) g",
		want: []string{"Mary|Mary", "Mary|Alice", "Mary|John", "Mary|Bob"}},
	{ref: "spgdg 5-21", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a IS person WHERE a.name='John') -[e IS friends]->{,1} (b IS person) WHERE a.person_id = b.person_id COLUMNS (a.person_id AS id_a, b.person_id AS id_b)) g",
		want: []string{"1|1"}, note: "VERTEX_EQUAL(a, b) and VERTEX_ID spelled with the key"},
	{ref: "spgdg 5-16", sql: "SELECT * FROM GRAPH_TABLE (students_graph MATCH (a IS person) -[e IS friends]-> (b IS person WHERE b.name = ?) WHERE a.name='John' COLUMNS (a.name AS person_a, b.name AS person_b, e.meeting_date AS met_on)) g",
		args: []any{"Bob"}, want: []string{"John|Bob|2000-09-01"}, note: "the bind variable becomes a prepared-statement parameter"},
	{ref: "spgdg creating graph g4", sql: `CREATE PROPERTY GRAPH g4 VERTEX TABLES (
		persons AS persons KEY (person_id) LABEL person PROPERTIES (name, height),
		t2 AS t2 KEY (id) LABEL t2 PROPERTIES (height))`,
		err: "inconsistent declared types", note: "Oracle rejects mixed property types by default (ORA-42414)"},
}

func TestGraphUpstreamOracleStudents(t *testing.T) {
	runUpstreamGraphSuite(t, "pgq_oracle_students", []upstreamGraphStep{{setup: oracleStudentsSetup, graphs: oracleGraphs, cases: oracleCases}})
}
