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

// PuppyGraph documents graph queries in openCypher and Gremlin over the
// TinkerPop "modern" graph (docs.puppygraph.com: "Querying PostgreSQL Data as
// a Graph", "Querying using Gremlin", "Querying using openCypher",
// "Modeling"). Each case restates one documented fixed-length query as an
// SQL/PGQ pattern. The tutorial states the answer of its 2-hop query; for the
// reference examples, which show no output, the expected rows follow from the
// documented data and the step semantics noted in each case.

var puppyModernSetup = []string{
	// String keys are binary so that SQL equality distinguishes stored keys.
	"create table person (id varbinary(8) primary key, name varchar(16), age int)",
	"insert into person values ('v1', 'marko', 29), ('v2', 'vadas', 27), ('v4', 'josh', 32), ('v6', 'peter', 35)",
	"create table software (id varbinary(8) primary key, name varchar(16), lang varchar(16))",
	"insert into software values ('v3', 'lop', 'java'), ('v5', 'ripple', 'java')",
	"create table knows (id varbinary(8) primary key, from_id varbinary(8), to_id varbinary(8), weight double)",
	"insert into knows values ('e7', 'v1', 'v2', 0.5), ('e8', 'v1', 'v4', 1.0)",
	"create table created (id varbinary(8) primary key, from_id varbinary(8), to_id varbinary(8), weight double)",
	"insert into created values ('e9', 'v1', 'v3', 0.4), ('e10', 'v4', 'v5', 1.0), ('e11', 'v4', 'v3', 0.4), ('e12', 'v6', 'v3', 0.2)",
	// The same vertices with text keys, whose default collation can make
	// distinct stored keys compare equal.
	"create table person_text (id varchar(8) primary key, name varchar(16))",
}

var puppyModernGraphs = []string{
	`CREATE PROPERTY GRAPH modern
		VERTEX TABLES (
			person AS person KEY (id) LABEL person PROPERTIES (id, name, age),
			software AS software KEY (id) LABEL software PROPERTIES (id, name, lang))
		EDGE TABLES (
			knows AS knows KEY (id) SOURCE KEY (from_id) REFERENCES person (id)
				DESTINATION KEY (to_id) REFERENCES person (id) LABEL knows PROPERTIES (id, from_id, to_id, weight),
			created AS created KEY (id) SOURCE KEY (from_id) REFERENCES person (id)
				DESTINATION KEY (to_id) REFERENCES software (id) LABEL created PROPERTIES (id, from_id, to_id, weight))`,
}

func puppy(match, cols string) string {
	return "SELECT * FROM GRAPH_TABLE (modern MATCH " + match + " COLUMNS (" + cols + ")) g"
}

const puppyAny = "knows|created"

var puppyModernCases = []upstreamGraphCase{
	{ref: "tutorial: software created by people marko knows", sql: puppy("(p IS person)-[IS knows]->(f IS person)-[IS created]->(s IS software) WHERE p.name = 'marko'", "p.name AS p, f.name AS f, s.name AS s"),
		want: []string{"marko|josh|lop", "marko|josh|ripple"}, note: "the tutorial states two paths: marko knows josh, who created lop and ripple"},
	{ref: "gremlin V(person[v1]).out()", sql: puppy("(a IS person WHERE a.id = 'v1')-[IS "+puppyAny+"]->(b)", "b.name AS name"), want: []string{"vadas", "josh", "lop"}},
	{ref: "gremlin V(person[v1]).out(knows)", sql: puppy("(a IS person WHERE a.id = 'v1')-[IS knows]->(b)", "b.name AS name"), want: []string{"vadas", "josh"}},
	{ref: "gremlin V(software[v3]).in()", sql: puppy("(s IS software WHERE s.id = 'v3')<-[IS "+puppyAny+"]-(p)", "p.name AS name"), want: []string{"marko", "josh", "peter"}},
	{ref: "gremlin V(software[v3]).in(created)", sql: puppy("(s IS software WHERE s.id = 'v3')<-[IS created]-(p)", "p.name AS name"), want: []string{"marko", "josh", "peter"}},
	{ref: "gremlin V(person[v1]).both()", sql: puppy("(a IS person WHERE a.id = 'v1')-[IS "+puppyAny+"]-(b)", "b.name AS name"), want: []string{"vadas", "josh", "lop"}},
	{ref: "gremlin V(person[v1]).both(knows)", sql: puppy("(a IS person WHERE a.id = 'v1')-[IS knows]-(b)", "b.name AS name"), want: []string{"vadas", "josh"}},
	{ref: "gremlin V(person[v1]).outE(created)", sql: puppy("(a IS person WHERE a.id = 'v1')-[e IS created]->(b)", "e.id AS id"), want: []string{"e9"}},
	{ref: "gremlin V(software[v3]).inE(created)", sql: puppy("(s IS software WHERE s.id = 'v3')<-[e IS created]-(p)", "e.id AS id"), want: []string{"e9", "e11", "e12"}},
	{ref: "gremlin V(person[v1]).bothE()", sql: puppy("(a IS person WHERE a.id = 'v1')-[e IS "+puppyAny+"]-(b)", "e.id AS id"), want: []string{"e7", "e8", "e9"}},
	{ref: "gremlin E(knows[e7]).outV()", sql: puppy("(a)-[e IS knows WHERE e.id = 'e7']->(b)", "a.name AS name"), want: []string{"marko"}},
	{ref: "gremlin E(knows[e7]).inV()", sql: puppy("(a)-[e IS knows WHERE e.id = 'e7']->(b)", "b.name AS name"), want: []string{"vadas"}},
	{ref: "gremlin E(knows[e7]).bothV()", sql: puppy("(a)-[e IS knows WHERE e.id = 'e7']-(b)", "a.name AS name"), want: []string{"marko", "vadas"},
		note: "each orientation of the edge binds a to one endpoint"},
	{ref: "gremlin V(person[v1]).out().out().path()", sql: puppy("(a IS person WHERE a.id = 'v1')-[IS "+puppyAny+"]->(b)-[IS "+puppyAny+"]->(c)", "a.name AS a, b.name AS b, c.name AS c"),
		want: []string{"marko|josh|ripple", "marko|josh|lop"}},
	{ref: "gremlin V().out().out().dedup()", sql: "SELECT DISTINCT c FROM GRAPH_TABLE (modern MATCH (a)-[IS " + puppyAny + "]->(b)-[IS " + puppyAny + "]->(x) COLUMNS (x.name AS c)) g",
		want: []string{"ripple", "lop"}},
	{ref: "gremlin V().out().count()", sql: "SELECT count(*) FROM GRAPH_TABLE (modern MATCH (a)-[IS " + puppyAny + "]->(b) COLUMNS (1 AS one)) g", want: []string{"6"}},
	{ref: "cypher MATCH (v1)-[e]->(v2) RETURN count(*)", sql: "SELECT count(*) FROM GRAPH_TABLE (modern MATCH (v1)-[e IS " + puppyAny + "]->(v2) COLUMNS (1 AS one)) g", want: []string{"6"}},
	{ref: "gremlin V().as(a).out().as(b).select(a, b)", sql: puppy("(a)-[IS "+puppyAny+"]->(b)", "a.name AS a, b.name AS b"),
		want: []string{"marko|vadas", "marko|josh", "marko|lop", "josh|ripple", "josh|lop", "peter|lop"}},
	{ref: "gremlin V().has(name, marko)", sql: puppy("(v WHERE v.name = 'marko')", "v.id AS id"), want: []string{"v1"}},
	{ref: "gremlin V().hasId(person[v1], person[v4], person[v6])", sql: puppy("(v IS person) WHERE v.id = 'v1' OR v.id = 'v4' OR v.id = 'v6'", "v.name AS name"), want: []string{"marko", "josh", "peter"}},
	{ref: "gremlin V().union(out(knows), out(created))", sql: puppy("(a)-[IS "+puppyAny+"]->(b)", "b.name AS name"), want: []string{"vadas", "josh", "lop", "ripple", "lop", "lop"}},
	{ref: "modeling MATCH (p:Person) WHERE id(p) = 'Person[v1]'", sql: puppy("(p IS person WHERE p.id = 'v1')", "p.name AS name"), want: []string{"marko"}},
	{ref: "modeling text keys", sql: "CREATE PROPERTY GRAPH modern_text VERTEX TABLES (person_text AS person KEY (id) LABEL person PROPERTIES (id, name))",
		err: "does not distinguish stored keys", note: "a key with a collation that can equate distinct strings is outside the subset"},
}

// PuppyGraph's default TRUST endpoint mode can count an edge whose endpoint
// has no vertex row; its STRICT mode and MatrixOne exclude it.
var puppyStrictCases = []upstreamGraphCase{
	{ref: "release notes: STRICT endpoints", sql: "SELECT count(*) FROM GRAPH_TABLE (modern MATCH (a IS person WHERE a.name = 'marko')-[e IS knows]->(b) COLUMNS (e.id AS id)) g",
		want: []string{"2"}, note: "the edge e99 to the missing vertex v99 does not match"},
}

func TestGraphUpstreamPuppyGraphModern(t *testing.T) {
	runUpstreamGraphSuite(t, "pgq_puppy_modern", []upstreamGraphStep{
		{setup: puppyModernSetup, graphs: puppyModernGraphs, cases: puppyModernCases},
		{setup: []string{"insert into knows values ('e99', 'v1', 'v99', 0.1)"}, cases: puppyStrictCases},
	})
}
