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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLateralDerivedPlan(t *testing.T) {
	const from = "select * from nation n "
	const where = " from region r where r.r_regionkey = n.n_regionkey"
	for _, query := range []string{
		from + ", lateral (select n.n_name) x(v)",
		from + "join lateral (select max(r_name),count(*)" + where + ") x(m,c) on true",
		from + "left join lateral (select r_name" + where + " order by r_regionkey limit 2 offset 1) x on x.r_name <> n.n_name",
		from + "cross join lateral (select distinct r_name from region where r_regionkey between n.n_regionkey and n.n_nationkey) x",
		from + "join lateral (select r_name" + where + " group by r_name having count(*) > 0) x on true",
		from + "join lateral (select row_number() over(order by r_name)" + where + ") x(rn) on true",
		from + "join lateral (select r_name" + where + " union all select n.n_name) x(v) on true",
		from + "join lateral (select n.n_regionkey) x(k) on true left join lateral (select n.n_nationkey+x.k) y(j) on true",
		from + "join lateral (select y.k from region r join lateral (select r.r_regionkey+n.n_regionkey) y(k) on true) x on true",
		from + "join lateral (select 1) x(k) on true",
		"select (select count(*) from (select r_name" + where + " order by r_name limit 2) d) from nation n",
		from + "where exists(select 1 from (select n.n_name) d)",
	} {
		t.Run(query, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true), t, query)
			require.NoError(t, err)
			assertReachablePlanHasNoCorrelatedExpr(t, p.GetQuery())
		})
	}
	for _, query := range []string{
		from + "join (select n.n_name) d on true",
		from + "right join lateral (select n.n_name) d on true",
		from + ", lateral (select r.r_name) x, region r",
		from + ", lateral (select n.n_name)",
		from + ", lateral (select n.n_name) x(a,b)",
	} {
		_, err := runOneStmt(NewMockOptimizer(true), t, query)
		require.Error(t, err, query)
	}
}
