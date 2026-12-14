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
	"strings"
	"testing"
)

// PostgreSQL 19 Beta 3 graph_table.sql, graphs g1, g3 and g4. See
// graph_upstream_postgres_test.go for the source and the statements not ported.
// Each later g1 step re-declares the graph with the edge tables that the
// upstream ALTER PROPERTY GRAPH ... ADD EDGE TABLES adds at that point.

const pgG1Edges = "el1|el2|l1"

// Columns elname, lprop1 and lprop2 store the upstream properties
// "vname/ename AS elname", 'vl2_prop'/'vl3_prop' AS lprop1 and eprop1 * 10 AS lprop2.
var pgG1Setup = []string{
	"create table v1 (id int primary key, vname varchar(10), vprop1 int, vprop2 int, elname varchar(10))",
	"create table v2 (id1 int, id2 int, vname varchar(10), vprop1 int, vprop2 int, lprop1 varchar(10), elname varchar(10), primary key (id1, id2))",
	"create table v3 (id int primary key, vname varchar(10), vprop1 int, vprop2 int, lprop1 varchar(10), elname varchar(10))",
	"create table e1_2 (id_1 int, id_2_1 int, id_2_2 int, ename varchar(10), eprop1 int, elname varchar(10), primary key (id_1, id_2_1, id_2_2))",
	"create table e1_3 (id_1 int, id_3 int, ename varchar(10), eprop1 int, elname varchar(10), primary key (id_1, id_3))",
	"create table e2_3 (id_2_1 int, id_2_2 int, id_3 int, ename varchar(10), eprop1 int, lprop2 int, elname varchar(10), primary key (id_2_1, id_2_2, id_3))",
	"insert into v1 values (1, 'v11', 10, 100, 'v11'), (2, 'v12', 20, 200, 'v12'), (3, 'v13', 30, 300, 'v13')",
	"insert into v2 values (1000, 1, 'v21', 1010, 1100, 'vl2_prop', 'v21'), (1000, 2, 'v22', 1020, 1200, 'vl2_prop', 'v22'), (1000, 3, 'v23', 1030, 1300, 'vl2_prop', 'v23')",
	"insert into v3 values (2001, 'v31', 2010, 2100, 'vl3_prop', 'v31'), (2002, 'v32', 2020, 2200, 'vl3_prop', 'v32'), (2003, 'v33', 2030, 2300, 'vl3_prop', 'v33')",
	"insert into e1_2 values (1, 1000, 2, 'e121', 10001, 'e121'), (2, 1000, 1, 'e122', 10002, 'e122')",
	"insert into e1_3 values (1, 2003, 'e131', 10003, 'e131'), (1, 2001, 'e132', 10004, 'e132')",
	"insert into e2_3 values (1000, 2, 2002, 'e231', 10005, 100050, 'e231')",
}

const pgG1Vertices = `VERTEX TABLES (
		v1 AS v1 KEY (id) LABEL vl1 PROPERTIES (vname, vprop1) LABEL l1 PROPERTIES (elname),
		v2 AS v2 KEY (id1, id2) LABEL vl2 PROPERTIES (vname, vprop2, lprop1)
			LABEL vl3 PROPERTIES (vname, vprop1, lprop1) LABEL l1 PROPERTIES (elname),
		v3 AS v3 KEY (id) LABEL vl3 PROPERTIES (vname, vprop1, lprop1) LABEL l1 PROPERTIES (elname))`

var pgG1EdgeTables = []string{
	`e1_2 AS e1_2 KEY (id_1, id_2_1, id_2_2) SOURCE KEY (id_1) REFERENCES v1 (id)
		DESTINATION KEY (id_2_1, id_2_2) REFERENCES v2 (id1, id2)
		LABEL el1 PROPERTIES (eprop1, ename) LABEL l1 PROPERTIES (elname)`,
	`e1_3 AS e1_3 KEY (id_1, id_3) SOURCE KEY (id_1) REFERENCES v1 (id) DESTINATION KEY (id_3) REFERENCES v3 (id)
		LABEL el1 PROPERTIES (ename, eprop1) LABEL l1 PROPERTIES (elname)`,
	`e2_3 AS e2_3 KEY (id_2_1, id_2_2, id_3) SOURCE KEY (id_2_1, id_2_2) REFERENCES v2 (id1, id2)
		DESTINATION KEY (id_3) REFERENCES v3 (id) LABEL el2 PROPERTIES (ename, lprop2) LABEL l1 PROPERTIES (elname)`,
	`e2_1 AS e2_1 KEY (id_2_1, id_2_2, id_1) SOURCE KEY (id_2_1, id_2_2) REFERENCES v2 (id1, id2)
		DESTINATION KEY (id_1) REFERENCES v1 (id) LABEL el1 PROPERTIES (eprop1, ename) LABEL l1 PROPERTIES (elname)`,
	`e3_2 AS e3_2 KEY (id_3, id_2_1, id_2_2) SOURCE KEY (id_3) REFERENCES v3 (id)
		DESTINATION KEY (id_2_1, id_2_2) REFERENCES v2 (id1, id2) LABEL el2 PROPERTIES (ename, lprop2) LABEL l1 PROPERTIES (elname)`,
	`e3_3 AS e3_3 KEY (src_id, dest_id) SOURCE KEY (src_id) REFERENCES v3 (id) DESTINATION KEY (dest_id) REFERENCES v3 (id)
		LABEL el2 PROPERTIES (ename, lprop2) LABEL l1 PROPERTIES (elname)`,
}

// pgG1Decl declares g1 with the first n edge tables.
func pgG1Decl(n int) string {
	return "CREATE PROPERTY GRAPH g1 " + pgG1Vertices + " EDGE TABLES (" + strings.Join(pgG1EdgeTables[:n], ", ") + ")"
}

var pgG1Cases = []upstreamGraphCase{
	{ref: "280", sql: "SELECT count(*) FROM GRAPH_TABLE (g1 MATCH ()-[IS " + pgG1Edges + "]->() COLUMNS (1 AS one))", want: []string{"5"}, note: "unlabeled edge spelled as every edge label"},
	{ref: "281", sql: "SELECT count(*) FROM GRAPH_TABLE (g1 MATCH ()-[IS " + pgG1Edges + "]->() COLUMNS (1 AS one))", want: []string{"5"}, note: "abbreviated edge spelled as every edge label"},
	{ref: "288", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (a IS vl1 | vl2) COLUMNS (a.vname, a.vprop1))",
		want: []string{"v11|10", "v12|20", "v13|30", "v21|1010", "v22|1020", "v23|1030"}},
	{ref: "290", sql: "SELECT src, conn, dest, lprop1, vprop2, vprop1 FROM GRAPH_TABLE (g1 MATCH (a IS vl1)-[b IS el1]->(c IS vl2 | vl3) COLUMNS (a.vname AS src, b.ename AS conn, c.vname AS dest, c.lprop1, c.vprop2, c.vprop1))",
		want: []string{"v12|e122|v21|vl2_prop|1100|1010", "v11|e121|v22|vl2_prop|1200|1020", "v11|e131|v33|vl3_prop|NULL|2030", "v11|e132|v31|vl3_prop|NULL|2010"}},
	{ref: "292", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (v1 IS vl2)-[conn IS " + pgG1Edges + "]-(v2) COLUMNS (v1.vname AS v1name, conn.ename AS cname, v2.vname AS v2name))",
		want: []string{"v21|e122|v12", "v22|e121|v11", "v22|e231|v32"}},
	{ref: "293", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (v1 IS vl2)-[IS " + pgG1Edges + "]-(v2) COLUMNS (v1.vname AS v1name, v2.vname AS v2name))",
		want: []string{"v21|v12", "v22|v11", "v22|v32"}},
	{ref: "297", sql: "SELECT src, src_vprop2, conn, dest FROM GRAPH_TABLE (g1 MATCH (a IS vl1)-[b IS el1]->(c IS vl2 | vl3) COLUMNS (a.vname AS src, a.vprop2 AS src_vprop2, b.ename AS conn, c.vname AS dest))", err: "unknown graph property a.vprop2"},
	{ref: "299", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (src)-[conn IS " + pgG1Edges + "]->(dest) COLUMNS (src.vname AS svname, src.ename AS sename))", err: "unknown graph property src.ename"},
	{ref: "301", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (src)-[conn IS " + pgG1Edges + "]->(dest) COLUMNS (conn.vname AS cvname, conn.ename AS cename))", err: "unknown graph property conn.vname"},
	{ref: "303", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (src IS el1)-[conn IS " + pgG1Edges + "]->(dest) COLUMNS (conn.ename AS cename))", err: "unknown vertex label el1"},
	{ref: "304", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (src IS el1 | vl1)-[conn IS " + pgG1Edges + "]->(dest) COLUMNS (conn.ename AS cename))", err: "unknown vertex label el1"},
	{ref: "314", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH ()() COLUMNS (1 as one))", err: "syntax error"},
	{ref: "315", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH -> COLUMNS (1 AS one))", err: "syntax error"},
	{ref: "316", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH ()-[]- COLUMNS (1 AS one))", err: "syntax error"},
	{ref: "317", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH ()-> ->() COLUMNS (1 AS one))", err: "syntax error"},
	{ref: "320", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (a)-[IS " + pgG1Edges + " WHERE a.vprop1 = 10]->(c) COLUMNS (a.vname AS aname, c.vname AS cname))", err: "another element's variable a"},
	{ref: "321", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (WHERE b.eprop1 = 10001)-[b IS " + pgG1Edges + "]->(c) COLUMNS (b.ename AS bname, c.vname AS cname))", err: "another element's variable b"},
	{ref: "326", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (src)-[conn IS " + pgG1Edges + "]->(dest) COLUMNS (src.vname AS svname, conn.ename AS cename, dest.vname AS dvname, src.vprop1 AS svp1, src.vprop2 AS svp2, src.lprop1 AS slp1, dest.vprop1 AS dvp1, dest.vprop2 AS dvp2, dest.lprop1 AS dlp1, conn.eprop1 AS cep1, conn.lprop2 AS clp2))",
		want: []string{
			"v12|e122|v21|20|NULL|NULL|1010|1100|vl2_prop|10002|NULL",
			"v11|e121|v22|10|NULL|NULL|1020|1200|vl2_prop|10001|NULL",
			"v11|e131|v33|10|NULL|NULL|2030|NULL|vl3_prop|10003|NULL",
			"v11|e132|v31|10|NULL|NULL|2010|NULL|vl3_prop|10004|NULL",
			"v22|e231|v32|1020|1200|vl2_prop|2020|NULL|vl3_prop|NULL|100050",
		}},
	{ref: "328", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (src IS vl1 | vl2 | vl3)-[conn IS " + pgG1Edges + "]->(dest) COLUMNS (src.vname AS svname, conn.ename AS cename, dest.vname AS dvname))",
		want: []string{"v12|e122|v21", "v11|e121|v22", "v11|e131|v33", "v11|e132|v31", "v22|e231|v32"}},
	{ref: "330", sql: `WITH all_connected_vertices AS (SELECT svn, dvn FROM GRAPH_TABLE (g1 MATCH (src)-[conn IS ` + pgG1Edges + `]->(dest) COLUMNS (src.vname AS svn, dest.vname AS dvn))),
		all_vertices AS (SELECT vn FROM GRAPH_TABLE (g1 MATCH (vertex) COLUMNS (vertex.vname AS vn)))
		SELECT vn FROM all_vertices EXCEPT (SELECT svn FROM all_connected_vertices UNION SELECT dvn FROM all_connected_vertices) ORDER BY vn`,
		want: []string{"v13", "v23"}, ordered: true},
	{ref: "334", sql: "SELECT sn, cn, dn FROM GRAPH_TABLE (g1 MATCH (src IS l1)-[conn IS l1]->(dest IS l1) COLUMNS (src.elname AS sn, conn.elname AS cn, dest.elname AS dn))",
		want: []string{"v12|e122|v21", "v11|e121|v22", "v11|e131|v33", "v11|e132|v31", "v22|e231|v32"}},
	{ref: "618", sql: "SELECT sname, dname FROM GRAPH_TABLE (g1 MATCH (src)-[IS " + pgG1Edges + "]->(dest) WHERE src.vprop1 > (SELECT max(v1.vprop1) FROM v1) COLUMNS(src.vname AS sname, dest.vname AS dname))",
		want: []string{"v22|v32"}, note: "deviation: PostgreSQL rejects subqueries within GRAPH_TABLE; only v22 has vprop1 above max(v1.vprop1) = 30"},
	{ref: "622", sql: `SELECT src.vname, count(*) FROM v1 AS src GROUP BY src.vname
		HAVING count(*) >= (SELECT count(*) FROM GRAPH_TABLE (g1 MATCH (a IS vl1 | vl2) COLUMNS (a.vname AS n)) WHERE n = src.vname) ORDER BY vname`,
		want: []string{"v11|1", "v12|1", "v13|1"}, ordered: true},
}

// After ALTER PROPERTY GRAPH g1 ADD EDGE TABLES (e2_1, e3_2) and new rows.
var pgG1CycleSetup = []string{
	"create table e2_1 (id_2_1 int, id_2_2 int, id_1 int, ename varchar(10), eprop1 int, elname varchar(10), primary key (id_2_1, id_2_2, id_1))",
	"create table e3_2 (id_3 int, id_2_1 int, id_2_2 int, ename varchar(10), eprop1 int, lprop2 int, elname varchar(10), primary key (id_3, id_2_1, id_2_2))",
	"insert into e1_2 values (3, 1000, 3, 'e123', 10007, 'e123')",
	"insert into e2_1 values (1000, 1, 2, 'e211', 10006, 'e211'), (1000, 3, 3, 'e212', 10008, 'e212')",
	"insert into e3_2 values (2002, 1000, 2, 'e321', 10009, 100090, 'e321')",
}

func pgCycle(match, where string) string {
	return "SELECT * FROM GRAPH_TABLE (g1 MATCH " + strings.ReplaceAll(match, "->", "-[IS "+pgG1Edges+"]->") + where +
		" COLUMNS (a.vname AS self, b.vname AS through, a.vprop1 AS self_p1, b.vprop1 AS through_p1)) ORDER BY self, through"
}

var pgSixCycles = []string{"v12|v21|20|1010", "v13|v23|30|1030", "v21|v12|1010|20", "v22|v32|1020|2020", "v23|v13|1030|30", "v32|v22|2020|1020"}

var pgG1CycleCases = []upstreamGraphCase{
	{ref: "373", sql: pgCycle("(a)->(b)->(c)", " WHERE a.vname = c.vname"), want: pgSixCycles, ordered: true},
	{ref: "375", sql: pgCycle("(a)->(b)->(a)", ""), want: pgSixCycles, ordered: true},
	{ref: "377", sql: pgCycle("(a WHERE a.vprop1 < 2000)->(b WHERE b.vprop1 > 20)->(a WHERE a.vprop1 > 20)", ""),
		want: []string{"v13|v23|30|1030", "v22|v32|1020|2020", "v23|v13|1030|30"}, ordered: true},
	{ref: "378", sql: pgCycle("(a)->(b WHERE b.vprop1 > 20)->(a WHERE a.vprop1 >= 20 AND a.vprop1 <= 2000)", ""),
		want: []string{"v12|v21|20|1010", "v13|v23|30|1030", "v22|v32|1020|2020", "v23|v13|1030|30"}, ordered: true, note: "BETWEEN spelled as two comparisons"},
	{ref: "379", sql: pgCycle("(a WHERE a.vprop1 >= 20 AND a.vprop1 <= 2000)->(b WHERE b.vprop1 > 20)->(a WHERE a.vprop1 >= 20 AND a.vprop1 <= 2000)", ""),
		want: []string{"v12|v21|20|1010", "v13|v23|30|1030", "v22|v32|1020|2020", "v23|v13|1030|30"}, ordered: true, note: "BETWEEN spelled as two comparisons"},
	{ref: "381", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (a IS l1)-[a IS l1]->(b IS l1) COLUMNS (a.ename AS aename, b.ename AS bename)) ORDER BY 1, 2", err: "both a vertex and an edge"},
	{ref: "382", sql: pgCycle("(a IS vl1)->(b)->(a IS vl2)", " WHERE a.vname <> b.vname"),
		note: "deviation: PostgreSQL rejects different label expressions on one variable; MatrixOne requires every label test, which no element table passes"},
	{ref: "383", sql: pgCycle("(a IS vl1)->(b)->(a)", ""), want: []string{"v12|v21|20|1010", "v13|v23|30|1030"}, ordered: true},
	{ref: "384", sql: pgCycle("(a)->(b)->(a IS vl1)", ""), want: []string{"v12|v21|20|1010", "v13|v23|30|1030"}, ordered: true},
}

// After ALTER PROPERTY GRAPH g1 ADD EDGE TABLES (e3_3) with one self-loop.
var pgG1LoopSetup = []string{
	"create table e3_3 (src_id int, dest_id int, ename varchar(10), eprop1 int, lprop2 int, elname varchar(10), primary key (src_id, dest_id))",
	"insert into e3_3 values (2003, 2003, 'e331', 10010, 100100, 'e331')",
}

var pgG1LoopCases = []upstreamGraphCase{
	{ref: "404", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (a)-[b IS " + pgG1Edges + "]->(a)-[b IS " + pgG1Edges + "]->(a) COLUMNS (a.vname AS self, b.ename AS loop_name))", want: []string{"v33|e331"}},
	{ref: "405", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (a)-[b IS " + pgG1Edges + "]->(c)-[b IS " + pgG1Edges + "]->(d) COLUMNS (a.vname AS aname, b.ename AS bname, c.vname AS cname, d.vname AS dname))",
		want: []string{"v33|e331|v33|v33"},
		note: "deviation: PostgreSQL rejects an edge variable repeated between different vertex variables; MatrixOne binds the same edge, which only a self-loop satisfies"},
	{ref: "407", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (a)-[c IS " + pgG1Edges + "]-(a) COLUMNS (a.vname AS self, c.ename AS loop_name))", want: []string{"v33|e331"}},
	{ref: "408", sql: "SELECT * FROM GRAPH_TABLE (g1 MATCH (a)-[IS " + pgG1Edges + "]-(a) COLUMNS (a.vname AS self))", want: []string{"v33"}, note: "abbreviated edge spelled as every edge label"},
}

func TestGraphUpstreamPostgresG1(t *testing.T) {
	runUpstreamGraphSuite(t, "pgq_pg_g1", []upstreamGraphStep{
		{setup: pgG1Setup, graphs: []string{pgG1Decl(3)}, cases: pgG1Cases},
		{setup: pgG1CycleSetup, graphs: []string{pgG1Decl(5)}, cases: pgG1CycleCases},
		{setup: pgG1LoopSetup, graphs: []string{pgG1Decl(6)}, cases: pgG1LoopCases},
	})
}

// Graph g3 is declared over tables with inheritance children upstream; the
// parent and child rows are stored in one table here. Graph g4 uses range
// partitions with the upstream LIST partition boundaries: inserting into a
// table with a primary key and a single-value LIST partition, such as
// VALUES IN (3), panics in partition pruning on main (issue #30330),
// independently of GRAPH_TABLE.
func TestGraphUpstreamPostgresG3G4(t *testing.T) {
	g3 := []string{"10|100|20", "20|200|30", "30|300|10"}
	runUpstreamGraphSuite(t, "pgq_pg_g3g4", []upstreamGraphStep{{
		setup: []string{
			"create table pv (id int primary key, val int)",
			"insert into pv values (1, 10), (2, 20), (3, 30)",
			"create table pe (id int primary key, src int, dest int, val int, flag bool)",
			"insert into pe values (1, 1, 2, 100, false), (2, 2, 3, 200, false), (3, 3, 1, 300, true)",
			"create table ptnv (id int primary key, val int) partition by range (id) (partition prtv1 values less than (3), partition prtv2 values less than (4))",
			"insert into ptnv values (1, 10), (2, 20), (3, 30)",
			"create table ptne (id int primary key, src int, dest int, val int) partition by range (id) (partition ptne1 values less than (3), partition ptne2 values less than (4))",
			"insert into ptne values (1, 1, 2, 100), (2, 2, 3, 200), (3, 3, 1, 300)",
		},
		graphs: []string{
			`CREATE PROPERTY GRAPH g3 VERTEX TABLES (pv AS pv KEY (id) LABEL pv PROPERTIES (id, val))
				EDGE TABLES (pe AS pe KEY (id) SOURCE KEY (src) REFERENCES pv (id) DESTINATION KEY (dest) REFERENCES pv (id)
				LABEL pe PROPERTIES (id, src, dest, val, flag))`,
			`CREATE PROPERTY GRAPH g4 VERTEX TABLES (ptnv AS ptnv KEY (id) LABEL ptnv PROPERTIES (id, val))
				EDGE TABLES (ptne AS ptne KEY (id) SOURCE KEY (src) REFERENCES ptnv (id) DESTINATION KEY (dest) REFERENCES ptnv (id)
				LABEL ptne PROPERTIES (id, src, dest, val))`,
		},
		cases: []upstreamGraphCase{
			{ref: "507", sql: "SELECT * FROM GRAPH_TABLE (g3 MATCH (s IS pv)-[e IS pe]->(d IS pv) COLUMNS (s.val AS sval, e.val AS eval, d.val AS dval)) ORDER BY 1, 2, 3", want: g3, ordered: true},
			{ref: "509", sql: "SELECT * FROM GRAPH_TABLE (g3 MATCH (s IS pv)-[e IS pe WHERE e.flag]->(d IS pv) COLUMNS (s.val AS sval, e.val AS eval, d.val AS dval)) ORDER BY 1, 2, 3", want: []string{"30|300|10"}, ordered: true},
			{ref: "510", sql: "SELECT * FROM GRAPH_TABLE (g3 MATCH (s IS pv)-[e IS pe]->(d IS pv) WHERE e.flag COLUMNS (s.val AS sval, e.val AS eval, d.val AS dval)) ORDER BY 1, 2, 3", want: []string{"30|300|10"}, ordered: true},
			{ref: "538", sql: "SELECT * FROM GRAPH_TABLE (g4 MATCH (s IS ptnv)-[e IS ptne]->(d IS ptnv) COLUMNS (s.val AS sval, e.val AS eval, d.val AS dval)) ORDER BY 1, 2, 3", want: g3, ordered: true},
			{ref: "540", sql: "SELECT * FROM GRAPH_TABLE (g4 MATCH (s)-[e IS ptne]-(d) WHERE s.id = 3 COLUMNS (s.val AS sval, e.val AS eval, d.val AS dval)) ORDER BY 1, 2, 3", want: []string{"30|200|20", "30|300|10"}, ordered: true},
			{ref: "541", sql: "SELECT * FROM GRAPH_TABLE (g4 MATCH (s WHERE s.id = 3)-[e IS ptne]-(d) COLUMNS (s.val AS sval, e.val AS eval, d.val AS dval)) ORDER BY 1, 2, 3", want: []string{"30|200|20", "30|300|10"}, ordered: true},
		},
	}})
}

// create_property_graph.sql:211: a property must have one collation across
// the graph. MatrixOne's default collation is utf8mb4_general_ci.
func TestGraphUpstreamPostgresPropertyCollation(t *testing.T) {
	runUpstreamGraphSuite(t, "pgq_pg_collation", []upstreamGraphStep{{
		setup: []string{
			"create table tc1 (a int primary key, b varchar(10))",
			"create table tc2 (a int primary key, b varchar(10))",
			"create table tc3 (a int primary key, b varchar(10) collate utf8mb4_bin)",
			"insert into tc1 values (1, 'x')",
			"insert into tc2 values (1, 'y')",
			"insert into tc3 values (1, 'X')",
		},
		graphs: []string{
			"CREATE PROPERTY GRAPH gc2 VERTEX TABLES (tc1 AS tc1 KEY (a) LABEL tc1 PROPERTIES (a, b), tc2 AS tc2 KEY (a) LABEL tc2 PROPERTIES (a, b))",
		},
		cases: []upstreamGraphCase{
			{ref: "create_property_graph:211", sql: "CREATE PROPERTY GRAPH gc1 VERTEX TABLES (tc1 AS tc1 KEY (a) LABEL tc1 PROPERTIES (a, b), tc2 AS tc2 KEY (a) LABEL tc2 PROPERTIES (a, b), tc3 AS tc3 KEY (a) LABEL tc3 PROPERTIES (a, b))", err: "inconsistent declared types"},
			{ref: "create_property_graph:211 control", sql: "SELECT * FROM GRAPH_TABLE (gc2 MATCH (v) COLUMNS (v.b AS b)) g", want: []string{"x", "y"}},
		},
	}})
}
