// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"strings"
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// sharedCorrelatedInput reports how many times lineitem is scanned and, when
// the plan computes one input in a producer step, how many columns it stores
// and how many readers it has.
func sharedCorrelatedInput(q *planpb.Query) (lineitemScans, stored, readers int) {
	for _, root := range q.Steps {
		seen := make(map[int32]bool)
		var walk func(int32)
		walk = func(id int32) {
			if seen[id] {
				return
			}
			seen[id] = true
			n := q.Nodes[id]
			switch {
			case n.NodeType == planpb.Node_TABLE_SCAN && n.TableDef.Name == "lineitem":
				lineitemScans++
			case n.NodeType == planpb.Node_SINK_SCAN && n.TableDef.Name == "correlated_input":
				readers++
			case n.NodeType == planpb.Node_SINK:
				stored = len(n.ProjectList)
			}
			for _, child := range n.Children {
				walk(child)
			}
		}
		walk(root)
	}
	return
}

func TestShareCorrelatedAggregateInput(t *testing.T) {
	const part = "p_brand = 'Brand#54' and p_container = 'LG BAG'"
	q17 := func(outer, inner string) string {
		return "select sum(l_extendedprice) / 7.0 from lineitem, part where p_partkey = l_partkey and " + part +
			outer + " and l_quantity < (select 0.2 * avg(l_quantity) from lineitem where l_partkey = p_partkey" + inner + ")"
	}
	// stored counts the columns the readers need: p_partkey equals l_partkey
	// in every stored row, so it is never one of them.
	shared := []struct {
		name, sql string
		stored    int
	}{
		{"q17", q17("", ""), 3},
		{"same input filter on both sides", q17(" and l_shipmode = 'AIR'", " and l_shipmode = 'AIR'"), 3},
		{"equalities written the other way", "select count(*) from lineitem, part where l_partkey = p_partkey and " + part +
			" and l_quantity < (select max(l_quantity) from lineitem where p_partkey = l_partkey)", 2},
		{"grouped outer query", "select p_size, sum(l_extendedprice) from lineitem, part where p_partkey = l_partkey and " +
			part + " and l_quantity > (select avg(l_quantity) from lineitem where l_partkey = p_partkey) group by p_size", 4},
		{"outer column in the subquery's result", "select sum(l_extendedprice) from lineitem, part where p_partkey = l_partkey and " +
			part + " and l_quantity < (select avg(l_quantity) * p_size / 10 from lineitem where l_partkey = p_partkey)", 4},
	}
	for _, tc := range shared {
		t.Run(tc.name, func(t *testing.T) {
			scans, stored, readers := sharedCorrelatedInput(tpchSF100PlanSQL(t, tc.sql))
			require.Equal(t, 1, scans)
			require.Equal(t, 2, readers)
			require.Equal(t, tc.stored, stored)
		})
	}

	// Each case breaks one premise; sharing would change the aggregate's
	// groups, so lineitem must still be read for each side.
	separate := []struct {
		name, sql string
	}{
		{"outer filters the input more", q17(" and l_shipmode = 'AIR'", "")},
		{"subquery filters the input more", q17("", " and l_shipmode = 'AIR'")},
		{"outer relation not unique on the key",
			"select count(*) from lineitem, partsupp where ps_partkey = l_partkey and ps_availqty < 10" +
				" and l_quantity < (select 0.2 * avg(l_quantity) from lineitem where l_partkey = ps_partkey)"},
		{"correlated to the input relation",
			"select count(*) from lineitem l1, part where p_partkey = l1.l_partkey and " + part +
				" and l1.l_quantity < (select avg(l2.l_quantity) from lineitem l2 where l2.l_partkey = l1.l_partkey)"},
		{"another predicate joins the two sides", q17(" and p_size > l_linenumber", "")},
		{"volatile predicate", q17(" and rand() >= 0", "")},
		{"no restriction on the outer relation", strings.Replace(q17("", ""), " and "+part, "", 1)},
	}
	for _, tc := range separate {
		t.Run(tc.name, func(t *testing.T) {
			scans, _, readers := sharedCorrelatedInput(tpchSF100PlanSQL(t, tc.sql))
			require.Equal(t, 2, scans)
			require.Zero(t, readers)
		})
	}
}
