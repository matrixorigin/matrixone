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

import "fmt"

// Acceptance-matrix rows of the design doc.
const (
	rowSelective = "Selective one hop"
	rowChains    = "Two and three hops"
	rowSkew      = "Skew and high fan-out"
	rowLabels    = "Multiple labels"
	rowComposite = "Composite keys"
)

func syntheticCases(n int64) []Case {
	const selective = "e0.name = 'e7'"
	var cases []Case

	// Selective one hop: the edge shares the employee scan, or reads a
	// separate edge table.
	cases = append(cases,
		newCase("one_hop_shared", rowSelective,
			"select name from graph_table(org match "+pattern(1, false, selective)+" columns (e1.name as name)) g",
			"select e1.name from "+chain(1, false, false)+" where "+selective,
			"select e1.name from "+chain(1, false, true)+" where "+selective),
		newCase("one_hop_split", rowSelective,
			"select name from graph_table(org_split match "+pattern(1, false, selective)+" columns (e1.name as name)) g",
			"select e1.name from employee e0 join reports r on r.src = e0.id join employee e1 on e1.id = r.dst where "+selective),
	)

	// Chains: upward each row has one manager; downward each hop multiplies
	// the rows by the fan-out.
	for _, hops := range []int{2, 3} {
		last := fmt.Sprintf("e%d", hops)
		cases = append(cases,
			newCase(fmt.Sprintf("hops%d_up", hops), rowChains,
				fmt.Sprintf("select name from graph_table(org match %s columns (%s.name as name)) g", pattern(hops, false, selective), last),
				fmt.Sprintf("select %s.name from %s where %s", last, chain(hops, false, false), selective),
				fmt.Sprintf("select %s.name from %s where %s", last, chain(hops, false, true), selective)),
			newCase(fmt.Sprintf("hops%d_down", hops), rowChains,
				fmt.Sprintf("select count(*), sum(dept) from graph_table(org match %s columns (%s.dept as dept)) g", pattern(hops, true, selective), last),
				fmt.Sprintf("select count(*), sum(%s.dept) from %s where %s", last, chain(hops, true, false), selective)),
		)
	}

	// Skew: one in five follows edges ends at employee 0.
	leaf := n - 1
	cases = append(cases,
		newCase("hub_fan_in", rowSkew,
			"select count(*), sum(id) from graph_table(social match (h is person where h.id = 0)<-[is follows]-(x is person) columns (x.id as id)) g",
			"select count(*), sum(x.id) from employee h join follows f on f.dst = h.id join employee x on x.id = f.src where h.id = 0"),
		newCase("hub_two_hops", rowSkew,
			"select count(*), sum(id) from graph_table(social match (h is person where h.id = 0)<-[is follows]-(x is person)<-[is follows]-(y is person) columns (y.id as id)) g",
			"select count(*), sum(y.id) from employee h join follows f1 on f1.dst = h.id join employee x on x.id = f1.src join follows f2 on f2.dst = x.id join employee y on y.id = f2.src where h.id = 0"),
		newCase("leaf_fan_out", rowSkew,
			fmt.Sprintf("select name from graph_table(social match (l is person where l.id = %d)-[is follows]->(x is person) columns (x.name as name)) g", leaf),
			fmt.Sprintf("select x.name from employee l join follows f on f.src = l.id join employee x on x.id = f.dst where l.id = %d", leaf)),
		// Either direction: the reverse orientation skips self-loops, which
		// the forward one already matched.
		newCase("either_direction", rowSkew,
			"select name from graph_table(social match (a is person where a.name = 'e7')-[is follows]-(b is person) columns (b.name as name)) g",
			unionAll(
				"select b.name from employee a join follows f on f.src = a.id join employee b on b.id = f.dst where a.name = 'e7'",
				"select b.name from employee a join follows f on f.dst = a.id join employee b on b.id = f.src where a.name = 'e7' and f.src <> f.dst")),
	)

	// Multiple labels: party spans three tables; link connects a->b, b->c, c->a.
	hop := func(from, l, to string) string {
		return fmt.Sprintf("party_%s x join link_%s l on l.src = x.id join party_%s y on y.id = l.dst", from, l, to)
	}
	cases = append(cases,
		newCase("labels_one_hop", rowLabels,
			"select name from graph_table(parties match (x is party where x.name = 'p7')-[is link]->(y is party) columns (y.name as name)) g",
			unionAll(
				"select y.name from "+hop("a", "ab", "b")+" where x.name = 'p7'",
				"select y.name from "+hop("b", "bc", "c")+" where x.name = 'p7'",
				"select y.name from "+hop("c", "ca", "a")+" where x.name = 'p7'")),
		newCase("labels_two_hops", rowLabels,
			"select count(*), sum(id) from graph_table(parties match (x is party where x.name = 'p7')-[is link]->(y is party)-[is link]->(z is party) columns (z.id as id)) g",
			"select count(*), sum(id) from ("+unionAll(
				"select z.id from "+hop("a", "ab", "b")+" join link_bc l2 on l2.src = y.id join party_c z on z.id = l2.dst where x.name = 'p7'",
				"select z.id from "+hop("b", "bc", "c")+" join link_ca l2 on l2.src = y.id join party_a z on z.id = l2.dst where x.name = 'p7'",
				"select z.id from "+hop("c", "ca", "a")+" join link_ab l2 on l2.src = y.id join party_b z on z.id = l2.dst where x.name = 'p7'")+") u"),
	)

	// Composite keys: (BIGINT, INT) vertex keys and endpoints.
	ckey := func(edge, v, side string) string {
		return fmt.Sprintf("%s.%s1 = %s.k1 and %s.%s2 = %s.k2", edge, side, v, edge, side, v)
	}
	cases = append(cases,
		newCase("composite_one_hop", rowComposite,
			"select name from graph_table(comp match (a is cnode where a.name = 'c7')-[is clink]->(b is cnode) columns (b.name as name)) g",
			"select b.name from cvertex a join cedge e on "+ckey("e", "a", "s")+" join cvertex b on "+ckey("e", "b", "d")+" where a.name = 'c7'"),
		newCase("composite_two_hops", rowComposite,
			"select count(*), sum(k1) from graph_table(comp match (a is cnode where a.name = 'c7')-[is clink]->(b is cnode)-[is clink]->(c is cnode) columns (c.k1 as k1)) g",
			"select count(*), sum(c.k1) from cvertex a join cedge e1 on "+ckey("e1", "a", "s")+" join cvertex b on "+ckey("e1", "b", "d")+
				" join cedge e2 on "+ckey("e2", "b", "s")+" join cvertex c on "+ckey("e2", "c", "d")+" where a.name = 'c7'"),
	)
	return cases
}
