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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestFindRecursiveFirstVisit(t *testing.T) {
	const one = `with recursive r(v,d) as (
        select cast(1 as bigint),0
        union select e.b,r.d+1 from r join bvt_test1.t1 e on e.a=r.v where r.d<8
    ) `
	const grouped = "select v,min(d) from r group by v"
	const target = "select coalesce(min(d),-1) from r where v=17"
	const multi = `with recursive r(s,d,v) as (
        select a,0,a from bvt_test1.t1 where a in (1,3)
        union select s,d+1,e.a from r join bvt_test1.t1 e on e.b=v where d<5
    ) select z,count(*) from (select s,v,min(d) z from r group by s,v) f group by z order by z`

	for _, tc := range []struct {
		name, sql string
		keys      []int32
		bound     int64
	}{
		{"grouped", one + grouped, []int32{0}, 8},
		{"target", one + target, []int32{0}, 8},
		{"reverse multi-source histogram", multi, []int32{0, 2}, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, err := planWithDedupKeys(t, tc.sql, statementWith)
			require.NoError(t, err)
			ctes := recursiveCTENodes(q)
			require.Len(t, ctes, 1)
			keys, bound := findRecursiveFirstVisit(q, ctes[0], true)
			require.Equal(t, tc.keys, keys)
			require.Equal(t, tc.bound, bound)
			require.Empty(t, ctes[0].RecursiveDedupKey)

			keys, bound = findRecursiveFirstVisit(q, ctes[0], false)
			if len(tc.keys) == 1 {
				require.Empty(t, keys)
				require.Zero(t, bound)
			} else {
				require.Equal(t, tc.keys, keys)
				require.Equal(t, tc.bound, bound)
			}
		})
	}

	change := func(from, to string) string { return strings.Replace(one, from, to, 1) + grouped }
	for _, tc := range []struct{ name, sql string }{
		{"bag", change("union", "union all")},
		{"nonuniform anchor", change("cast(1 as bigint),0", "a,b from bvt_test1.t1")},
		{"step", change("r.d+1", "r.d+2")},
		{"unbounded", change("where r.d<8", "")},
		{"depth-dependent join", change("e.a=r.v", "e.a=r.d")},
		{"extra depth filter", change("r.d<8", "r.d<8 and r.d<>2")},
		{"depth-dependent key", change("e.b,r.d", "r.d,r.d")},
		{"volatile", change("r.d<8", "r.d<8 and rand()<0.5")},
		{"fallible", change("e.b,r.d", "e.b+1,r.d")},
		{"pagination", change("r.d<8", "r.d<8 limit 3")},
		{"shared", one + "select min(x.d),max(y.d) from r x join r y on x.v=y.v"},
		{"positive lengths", one + "select v,min(d) from r where d>0 group by v"},
		{"count", one + "select v,min(d),count(*) from r group by v"},
		{"depth grouping", one + "select min(d) from r group by d"},
		{"transformed depth", one + "select v,min(-d) from r group by v"},
		{"visible depths", one + "select v,d from r"},
		{"target expression can fail", one + "select min(d) from r where v+d=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, err := planWithDedupKeys(t, tc.sql, statementWith)
			require.NoError(t, err)
			ctes := recursiveCTENodes(q)
			require.NotEmpty(t, ctes)
			for _, cte := range ctes {
				keys, bound := findRecursiveFirstVisit(q, cte, true)
				require.Empty(t, keys)
				require.Zero(t, bound)
			}
		})
	}
}

func TestRecursiveMinimumBound(t *testing.T) {
	const prefix = `with recursive r(s,v,d) as (
        select a,a,0 from bvt_test1.t1 where a in (1,3)
        union select s,e.a,d+1 from r join bvt_test1.t1 e on e.b=v where d<5
    ) `
	const histogram = "select z,count(*) from (select min(d) z from r group by s,v) f group by z order by z"
	change := func(from, to string) string { return strings.Replace(prefix+histogram, from, to, 1) }
	for _, tc := range []struct {
		name, sql string
		want      int64
	}{
		{"complete", prefix + histogram, 5},
		{"partial", change("by s,v", "by v"), 0},
		{"reordered", change("by s,v", "by v,s"), 0},
		{"repeated", change("by s,v", "by s,s"), 0},
		{"having", change("by s,v", "by s,v having min(d)>0"), 0},
		{"limited", change("by s,v", "by s,v limit 3"), 0},
		{"walks", change("union", "union all"), 0},
		{"depth in middle", `with recursive r(s,d,v) as (
            select a,0,a from bvt_test1.t1 where a in (1,3)
            union select s,d+1,e.a from r join bvt_test1.t1 e on e.b=v where d<5
        ) ` + histogram, 0},
		{"additional reader", prefix + strings.TrimSuffix(histogram, " order by z") + " union all select d,count(*) from r group by d", 0},
		{"computed count", change("count(*)", "starcount(z+1)"), 0},
		{"user lock", change("count(*)", "starcount(get_lock(if(z=0,'min_probe',NULL),0))"), 0},
		{"other aggregate", change("count(*)", "sum(z)"), 0},
		{"no outer count", prefix + "select min(d) from r group by s,v", 0},
		{"target", prefix + "select min(d) from r where v=17", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, err := planWithDedupKeys(t, tc.sql, statementWith)
			require.NoError(t, err)
			var found int64
			for _, n := range q.Nodes {
				if n.NodeType != plan.Node_AGG {
					continue
				}
				bound := RecursiveMinimumBound(q, n)
				found += bound
				if bound != 0 {
					n.GroupingFlag = []bool{true, false}
					require.Zero(t, RecursiveMinimumBound(q, n))
					n.GroupingFlag = nil
					n.GroupByHashKey = []int32{0}
					require.Zero(t, RecursiveMinimumBound(q, n))
				}
			}
			require.Equal(t, tc.want, found)
		})
	}
}
