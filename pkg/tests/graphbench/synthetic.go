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

package graphbench

import (
	"fmt"
	"strings"
)

// loadBatch bounds the rows one INSERT ... SELECT generates.
const loadBatch = 5_000_000

// insertSeries emits batched INSERT ... SELECT statements over
// generate_series(first, n-1); select uses "result" as the row number.
func insertSeries(table string, first, n int64, sel string) []string {
	var out []string
	for _, b := range batches(n, loadBatch) {
		lo := b[0]
		if lo < first {
			lo = first
		}
		if lo > b[1] {
			continue
		}
		out = append(out, fmt.Sprintf("insert into %s select %s from generate_series(%d, %d) g", table, sel, lo, b[1]))
	}
	return out
}

// SyntheticDataset generates the acceptance-matrix data deterministically:
// n employees in a reporting tree of fan-out 10, n follows edges of which one
// in five ends at the hub employee 0, three party tables of n/3 rows under one
// label, and n composite-key vertices and edges. A name filter such as
// name = 'e7' selects one row in a thousand.
func SyntheticDataset(n int64) Dataset {
	m := n / 3 // rows per party table
	ds := Dataset{Name: fmt.Sprintf("synthetic-%d", n), Database: "graphbench_synthetic"}
	ds.Setup = []string{
		"create table employee (id bigint primary key, name varchar(32), dept int, manager_id bigint)",
		"create table reports (id bigint primary key, src bigint, dst bigint)",
		"create table follows (id bigint primary key, src bigint, dst bigint)",
		"create table cvertex (k1 bigint, k2 int, name varchar(32), primary key (k1, k2))",
		"create table cedge (id bigint primary key, s1 bigint, s2 int, d1 bigint, d2 int)",
	}
	ds.Setup = append(ds.Setup, insertSeries("employee", 0, n,
		"result, concat('e', cast(result % 1000 as varchar)), cast(result % 100 as int), case when result = 0 then null else (result - 1) div 10 end")...)
	ds.Setup = append(ds.Setup, insertSeries("reports", 1, n, "result, result, (result - 1) div 10")...)
	ds.Setup = append(ds.Setup, insertSeries("follows", 0, n, fmt.Sprintf(
		"result, (result * 7919 + 13) %% %d, case when result %% 5 = 0 then 0 else (result * 104729 + 7) %% %d end", n, n))...)
	for _, p := range []string{"a", "b", "c"} {
		ds.Setup = append(ds.Setup, fmt.Sprintf("create table party_%s (id bigint primary key, name varchar(32))", p))
		ds.Setup = append(ds.Setup, insertSeries("party_"+p, 0, m, "result, concat('p', cast(result % 1000 as varchar))")...)
	}
	for _, l := range []string{"ab", "bc", "ca"} {
		ds.Setup = append(ds.Setup, fmt.Sprintf("create table link_%s (id bigint primary key, src bigint, dst bigint)", l))
		ds.Setup = append(ds.Setup, insertSeries("link_"+l, 0, m, fmt.Sprintf(
			"result, (result * 7919 + 13) %% %d, (result * 104729 + 7) %% %d", m, m))...)
	}
	ds.Setup = append(ds.Setup, insertSeries("cvertex", 0, n,
		"result div 4, cast(result % 4 as int), concat('c', cast(result % 1000 as varchar))")...)
	target := fmt.Sprintf("((result * 7919 + 13) %% %d)", n)
	ds.Setup = append(ds.Setup, insertSeries("cedge", 0, n, fmt.Sprintf(
		"result, result div 4, cast(result %% 4 as int), %s div 4, cast(%s %% 4 as int)", target, target))...)
	ds.Tables = []string{"employee", "reports", "follows", "party_a", "party_b", "party_c", "link_ab", "link_bc", "link_ca", "cvertex", "cedge"}
	ds.Graphs = syntheticGraphs
	ds.Cases = syntheticCases(n)
	return ds
}

var syntheticGraphs = []string{
	`CREATE PROPERTY GRAPH org
		VERTEX TABLES (employee AS people KEY (id) LABEL person PROPERTIES (id, name, dept))
		EDGE TABLES (employee AS reports KEY (id)
			SOURCE KEY (id) REFERENCES people (id) DESTINATION KEY (manager_id) REFERENCES people (id)
			LABEL reports_to NO PROPERTIES)`,
	`CREATE PROPERTY GRAPH org_split
		VERTEX TABLES (employee AS people KEY (id) LABEL person PROPERTIES (id, name, dept))
		EDGE TABLES (reports AS reports KEY (id)
			SOURCE KEY (src) REFERENCES people (id) DESTINATION KEY (dst) REFERENCES people (id)
			LABEL reports_to NO PROPERTIES)`,
	`CREATE PROPERTY GRAPH social
		VERTEX TABLES (employee AS people KEY (id) LABEL person PROPERTIES (id, name, dept))
		EDGE TABLES (follows AS follows KEY (id)
			SOURCE KEY (src) REFERENCES people (id) DESTINATION KEY (dst) REFERENCES people (id)
			LABEL follows NO PROPERTIES)`,
	`CREATE PROPERTY GRAPH parties
		VERTEX TABLES (
			party_a AS pa KEY (id) LABEL party PROPERTIES (id, name),
			party_b AS pb KEY (id) LABEL party PROPERTIES (id, name),
			party_c AS pc KEY (id) LABEL party PROPERTIES (id, name))
		EDGE TABLES (
			link_ab AS lab KEY (id) SOURCE KEY (src) REFERENCES pa (id) DESTINATION KEY (dst) REFERENCES pb (id) LABEL link NO PROPERTIES,
			link_bc AS lbc KEY (id) SOURCE KEY (src) REFERENCES pb (id) DESTINATION KEY (dst) REFERENCES pc (id) LABEL link NO PROPERTIES,
			link_ca AS lca KEY (id) SOURCE KEY (src) REFERENCES pc (id) DESTINATION KEY (dst) REFERENCES pa (id) LABEL link NO PROPERTIES)`,
	`CREATE PROPERTY GRAPH comp
		VERTEX TABLES (cvertex AS cv KEY (k1, k2) LABEL cnode PROPERTIES (k1, k2, name))
		EDGE TABLES (cedge AS ce KEY (id)
			SOURCE KEY (s1, s2) REFERENCES cv (k1, k2) DESTINATION KEY (d1, d2) REFERENCES cv (k1, k2)
			LABEL clink NO PROPERTIES)`,
}

// chain joins employee rows upward or downward along manager_id: hop i reads
// e<i> and, in the explicit form, the edge occurrence r<i>.
func chain(hops int, down, explicit bool) string {
	var b strings.Builder
	b.WriteString("employee e0")
	for i := 1; i <= hops; i++ {
		prev, cur := fmt.Sprintf("e%d", i-1), fmt.Sprintf("e%d", i)
		switch {
		case down:
			fmt.Fprintf(&b, " join employee %s on %s.manager_id = %s.id", cur, cur, prev)
		case explicit:
			fmt.Fprintf(&b, " join employee r%d on r%d.id = %s.id join employee %s on %s.id = r%d.manager_id", i, i, prev, cur, cur, i)
		default:
			fmt.Fprintf(&b, " join employee %s on %s.id = %s.manager_id", cur, cur, prev)
		}
	}
	return b.String()
}

// pattern spells the same chain as a graph pattern.
func pattern(hops int, down bool, start string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "(e0 is person where %s)", start)
	for i := 1; i <= hops; i++ {
		if down {
			fmt.Fprintf(&b, "<-[is reports_to]-(e%d is person)", i)
		} else {
			fmt.Fprintf(&b, "-[is reports_to]->(e%d is person)", i)
		}
	}
	return b.String()
}
