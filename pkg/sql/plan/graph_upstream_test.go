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
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// Graph declaration checks from PostgreSQL 19 Beta 3
// src/test/regress/sql/create_property_graph.sql (tag REL_19_BETA3;
// PostgreSQL License); refs are its line numbers. Declarations are restated
// with the explicit aliases, keys and labels of MatrixOne's subset, and a
// renamed property becomes a column of the property's name. ALTER, DROP,
// dependency, privilege and temporary-graph checks belong to durable DDL. The
// collation check at line 211 runs against the real catalog in
// TestGraphUpstreamPostgresPropertyCollation, since this mock does not record
// column collations.
func TestGraphDeclarationUpstreamPostgres(t *testing.T) {
	compiler := newGraphTestCompiler(t,
		"create table t1 (a int primary key, b varchar(10))",
		"create table t2 (i int primary key, j int, k int)",
		"create table e1 (a int, i int, t varchar(10), primary key (a, i))",
		"create table tm1 (a int primary key, p1 varchar(10))",
		"create table tm2 (i int primary key, p1 int)",
		"create table tw1 (a int primary key, p1 varchar(10))",
		"create table tw2 (i int primary key, p1 varchar(15))",
		"create table tw3 (i int primary key, p1 varchar(10))",
		"create table tl2 (i int primary key, a int, b int, k int)",
		"create table gv1 (a int primary key, b varchar(10))",
		"create table ge (id int primary key, k1 varchar(10), k2 int, c varchar(10))",
		"create table ge_ok (id int primary key, k1 bigint, k2 int, c varchar(10))",
		"create table gv2 (m int primary key, n varchar(10))")
	const query = "select * from graph_table(gx match (v) columns (1 as one))"
	for _, tc := range []struct{ ref, decl, err string }{
		{"106", "vertex tables (xx as xx key (a) label xx no properties)", "xx"},
		{"107", "vertex tables (t1 as t1 key (a) label t1 no properties, t2 as t2 key (i) label t2 no properties, t1 as t1 key (a) label t1x no properties)", "duplicate graph element alias t1"},
		{"109", `vertex tables (t1 as tt key (a) label tt no properties, t2 as t2 key (i) label t2 no properties)
			edge tables (e1 as e1 key (a, i) source key (a) references t1 (a) destination key (i) references t2 (i) label e1 no properties)`, "unknown vertex element t1"},
		{"114", `vertex tables (t1 as t1 key (a) label t1 no properties, t2 as t2 key (i) label t2 no properties)
			edge tables (e1 as e1 key (a, i) source key (a) references t1 (a) destination key (i) references tx (i) label e1 no properties)`, "unknown vertex element tx"},
		{"137", "vertex tables (tm1 as tm1 key (a) label tm1 properties (p1), tm2 as tm2 key (i) label tm2 properties (p1))", "inconsistent declared types"},
		{"146", "vertex tables (tw1 as tw1 key (a) label tw1 properties (p1), tw2 as tw2 key (i) label tw2 properties (p1))", "inconsistent declared types"},
		{"156", "vertex tables (tw1 as tw1 key (a) label tw1 properties (p1), tw3 as tw3 key (i) label tw3 properties (p1))", ""},
		{"164", "vertex tables (t1 as t1 key (a) label l1 properties (a, a))", "duplicate graph property a"},
		{"170", "vertex tables (t1 as t1 key (a) label l1 no properties label l1 no properties)", "duplicate graph label l1"},
		{"176", "vertex tables (t1 as t1 key (a) label l1 properties (a, b), tl2 as tl2 key (i) label l1 properties (a, b, k))", "different properties"},
		{"181", "vertex tables (t1 as t1 key (a) label l1 properties (a, b), tl2 as tl2 key (i) label l1 properties (a))", "different properties"},
		{"186", "vertex tables (t1 as t1 key (a) label l1 properties (a, b), tl2 as tl2 key (i) label l1 properties (a, k))", "different properties"},
		{"278", `vertex tables (gv1 as gv1 key (a) label gv1 no properties, gv2 as gv2 key (m) label gv2 no properties)
			edge tables (ge as e key (id) source key (k1) references gv1 (a) destination key (k2) references gv2 (m) label e no properties)`, "incomparable graph endpoint"},
		{"286", `vertex tables (gv1 as gv1 key (a) label gv1 no properties, gv2 as gv2 key (m) label gv2 no properties)
			edge tables (ge_ok as e key (id) source key (k1) references gv1 (a) destination key (k2) references gv2 (m) label e no properties)`, ""},
	} {
		t.Run(tc.ref, func(t *testing.T) {
			registerGraph(t, compiler, "create property graph gx "+tc.decl)
			_, err := buildGraphPlan(t, compiler, query)
			if tc.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.err)
		})
	}

	// Declarations outside the grammar of the subset fail when parsed.
	for _, tc := range []struct{ ref, decl string }{
		{"120", "vertex tables (t1 as t1 key (a) label t1 no properties) edge tables (e1 source t1 destination t2)"},
		{"125", "vertex tables (t1 as t1 key (a) label foo properties (a + 1 as aa) label bar properties (1 + a as aa))"},
	} {
		_, err := ParseGraphDeclaration(context.Background(), "create property graph gx "+tc.decl)
		require.ErrorContains(t, err, "syntax error", tc.ref)
	}
}

func TestGraphTableTypedLiterals(t *testing.T) {
	compiler := newGraphTestCompiler(t, "create table pgq_orders (id int primary key, ordered_when date, ts timestamp)")
	registerGraph(t, compiler, "create property graph orders vertex tables (pgq_orders as o key (id) label orders properties (id, ordered_when, ts))")
	_, err := buildGraphPlan(t, compiler, "select * from graph_table(orders match (o where o.ordered_when = date '2024-01-02' and o.ts < timestamp '2024-01-03 00:00:00') columns (o.id as id))")
	require.NoError(t, err)
	// A call over a property is an ordinary scalar expression.
	_, err = buildGraphPlan(t, compiler, "select * from graph_table(orders match (o where date(o.ts) = '2024-01-02') columns (o.id as id))")
	require.NoError(t, err)
}
