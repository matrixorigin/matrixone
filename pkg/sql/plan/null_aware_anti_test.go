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
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// An ANTI join made from the bare mark of <op> ALL is null-aware for each
// operand that is not proven NOT NULL; NOT EXISTS, NOT IN (a hash join on an
// equality) and correlated forms keep the plain ANTI join.
func TestNullAwareAntiFacts(t *testing.T) {
	for _, tc := range []struct {
		name        string
		sql         string
		outer, list bool
	}{
		{"both proven", "select n_name from tpch.nation n where n.n_regionkey > all (select r_regionkey from tpch.region r)", false, false},
		{"list from max of an empty set", "select n_name from tpch.nation n where n.n_regionkey > all (select max(r_regionkey) from tpch.region r where r_regionkey < 0)", false, true},
		{"list behind a left join", "select n_name from tpch.nation n where n.n_regionkey <= all (select r.r_regionkey from tpch.nation x left join tpch.region r on x.n_regionkey = r.r_regionkey)", false, true},
		{"outer behind a left join", "select n.n_name from tpch.nation n left join tpch.region r on n.n_regionkey = r.r_regionkey where r.r_regionkey >= all (select n_nationkey from tpch.nation)", true, false},
		{"list from a union all with an empty max", "select n_name from tpch.nation n where n.n_regionkey > all (select r_regionkey from tpch.region union all select max(r_regionkey) from tpch.region where r_regionkey < 0)", false, true},
		{"list from a union of columns", "select n_name from tpch.nation n where n.n_regionkey > all (select r_regionkey from tpch.region union select n_regionkey from tpch.nation)", false, false},
		{"list from an except with an empty max", "select n_name from tpch.nation n where n.n_regionkey > all (select max(r_regionkey) from tpch.region where r_regionkey < 0 except select r_regionkey from tpch.region)", false, true},
		{"not equal all", "select n_name from tpch.nation n where n.n_regionkey <> all (select max(r_regionkey) from tpch.region r where r_regionkey < 0)", false, true},
		{"not exists", "select n_name from tpch.nation n where not exists (select 1 from tpch.region r where r.r_regionkey = n.n_regionkey)", false, false},
		{"not in stays for the hash join", "select n_name from tpch.nation n where n.n_regionkey not in (select max(r_regionkey) from tpch.region r where r_regionkey < 0)", false, false},
		{"correlated all", "select n_name from tpch.nation n where n.n_regionkey > all (select r.r_regionkey from tpch.region r where r.r_name = n.n_name)", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			var antis []*planpb.Node
			for _, node := range reachableFlattenSubqueryNodes(p.GetQuery()) {
				if node.NodeType == planpb.Node_JOIN && node.JoinType == planpb.Node_ANTI {
					antis = append(antis, node)
				}
			}
			require.NotEmpty(t, antis, "the statement must plan an ANTI join")
			if !tc.outer && !tc.list {
				for _, node := range antis {
					require.False(t, node.NullAwareOuter || node.NullAwareList, "plain ANTI expected")
				}
				return
			}
			require.Len(t, antis, 1)
			require.Equal(t, tc.outer, antis[0].NullAwareOuter, "outer fact")
			require.Equal(t, tc.list, antis[0].NullAwareList, "list fact")
			require.False(t, IsEquiJoin2(antis[0].OnList), "a null-aware ANTI join must run as a loop join")
		})
	}
}
