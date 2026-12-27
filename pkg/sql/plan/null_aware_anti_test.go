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

// An ANTI join made from the bare mark of <op> ALL is null-aware, whatever the
// declared types say; one made from NOT IN records which operand is not proven
// NOT NULL, and is plain when both are (TPC-H Q16). NOT EXISTS and correlated
// forms keep the plain ANTI join.
func TestNullAwareAntiFacts(t *testing.T) {
	for _, tc := range []struct {
		name        string
		sql         string
		outer, list bool
	}{
		{"declared not null", "select n_name from tpch.nation n where n.n_regionkey > all (select r_regionkey from tpch.region r)", true, true},
		{"list from max of an empty set", "select n_name from tpch.nation n where n.n_regionkey > all (select max(r_regionkey) from tpch.region r where r_regionkey < 0)", true, true},
		{"list behind a left join", "select n_name from tpch.nation n where n.n_regionkey <= all (select r.r_regionkey from tpch.nation x left join tpch.region r on x.n_regionkey = r.r_regionkey)", true, true},
		{"outer behind a left join", "select n.n_name from tpch.nation n left join tpch.region r on n.n_regionkey = r.r_regionkey where r.r_regionkey >= all (select n_nationkey from tpch.nation)", true, true},
		{"list from a union all with an empty max", "select n_name from tpch.nation n where n.n_regionkey > all (select r_regionkey from tpch.region union all select max(r_regionkey) from tpch.region where r_regionkey < 0)", true, true},
		{"list from a union of columns", "select n_name from tpch.nation n where n.n_regionkey > all (select r_regionkey from tpch.region union select n_regionkey from tpch.nation)", true, true},
		{"list from an except with an empty max", "select n_name from tpch.nation n where n.n_regionkey > all (select max(r_regionkey) from tpch.region where r_regionkey < 0 except select r_regionkey from tpch.region)", true, true},
		{"not equal all", "select n_name from tpch.nation n where n.n_regionkey <> all (select max(r_regionkey) from tpch.region r where r_regionkey < 0)", true, true},
		{"not exists", "select n_name from tpch.nation n where not exists (select 1 from tpch.region r where r.r_regionkey = n.n_regionkey)", false, false},
		{"not in over an empty max", "select n_name from tpch.nation n where n.n_regionkey not in (select max(r_regionkey) from tpch.region r where r_regionkey < 0)", false, true},
		{"not in over columns", "select n_name from tpch.nation n where n.n_regionkey not in (select r_regionkey from tpch.region r where r_name <> 'ASIA')", false, false},
		{"not in, list from an inner join", "select n_name from tpch.nation n where n.n_nationkey not in (select s.s_nationkey from tpch.supplier s join tpch.nation x on s.s_nationkey = x.n_nationkey)", false, false},
		{"not in, list from a left join", "select n_name from tpch.nation n where n.n_regionkey not in (select r.r_regionkey from tpch.nation x left join tpch.region r on x.n_regionkey = r.r_regionkey)", false, true},
		{"not in, list from a union all", "select n_name from tpch.nation n where n.n_regionkey not in (select r_regionkey from tpch.region union all select max(r_regionkey) from tpch.region where r_regionkey < 0)", false, true},
		{"not in, outer behind a left join", "select n.n_name from tpch.nation n left join tpch.region r on n.n_regionkey = r.r_regionkey where r.r_regionkey not in (select n_nationkey from tpch.nation)", true, false},
		{"not in, list from a group key over columns", "select n_name from tpch.nation n where n.n_regionkey not in (select r_regionkey from tpch.region group by r_regionkey)", false, false},
		{"not in, list from an aggregate result", "select n_name from tpch.nation n where n.n_regionkey not in (select max(r_regionkey) from tpch.region group by r_name)", false, true},
		// The plan keeps its facts under a LIMIT; compile decides per
		// execution (clearNullAwareWithoutFullConsumer).
		{"not in under a limit", "select n_name from tpch.nation n where n.n_regionkey not in (select max(r_regionkey) from tpch.region r where r_regionkey < 0) limit 10", false, true},
		{"all under a limit (#35958)", "select n_name from tpch.nation n where n.n_regionkey > all (select max(r_regionkey) from tpch.region r where r_regionkey < 0) limit 10", true, true},
		{"not in under order by limit", "select n_name from tpch.nation n where n.n_regionkey not in (select max(r_regionkey) from tpch.region r where r_regionkey < 0) order by n_name limit 10", false, true},
		{"not in under count with a limit", "select count(*) from tpch.nation n where n.n_regionkey not in (select max(r_regionkey) from tpch.region r where r_regionkey < 0) limit 1", false, true},
		{"tpch q16", "select p_brand, p_type, p_size, count(distinct ps_suppkey) as supplier_cnt from tpch.partsupp, tpch.part where p_partkey = ps_partkey and p_brand <> 'Brand#35' and p_type not like 'ECONOMY BURNISHED%' and p_size in (14, 7, 21, 24, 35, 33, 2, 20) and ps_suppkey not in (select s_suppkey from tpch.supplier where s_comment like '%Customer%Complaints%') group by p_brand, p_type, p_size order by supplier_cnt desc, p_brand, p_type, p_size", false, false},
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
		})
	}
}

// NOT IN gets its NULL-correct join only as the statement's only IN, ANY or
// ALL subquery; <op> ALL keeps its facts (#35958) in any case.
func TestNullAwareOnlyWithOneQuantifiedSubquery(t *testing.T) {
	const notIn = "n.n_regionkey not in (select max(r_regionkey) from tpch.region where r_regionkey < 0)"
	for _, tc := range []struct {
		name      string
		sql       string
		notInFact bool // some equality ANTI keeps a fact
		allFact   bool // some non-equality ANTI keeps its facts
	}{
		{"one not in", "select n_name from tpch.nation n where " + notIn, true, false},
		{"two not in side by side", "select n_name from tpch.nation n where " + notIn + " and n.n_nationkey not in (select max(r_regionkey) from tpch.region where r_regionkey < 0)", false, false},
		{"nested not in", "select n_name from tpch.nation n where n.n_regionkey not in (select max(x.n_regionkey) from tpch.nation x where x.n_nationkey not in (select max(r_regionkey) from tpch.region where r_regionkey < 0))", false, false},
		{"not in and a plain in", "select n_name from tpch.nation n where " + notIn + " and n.n_nationkey in (select r_regionkey from tpch.region)", false, false},
		{"not in and all", "select n_name from tpch.nation n where " + notIn + " and n.n_nationkey > all (select max(r_regionkey) from tpch.region where r_regionkey < 0)", false, true},
		{"cte with not in used twice", "with c as (select n_name from tpch.nation n where " + notIn + ") select count(*) from c c1, c c2", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			var notInFact, allFact bool
			for _, node := range reachableFlattenSubqueryNodes(p.GetQuery()) {
				if node.NodeType != planpb.Node_JOIN || node.JoinType != planpb.Node_ANTI || len(node.OnList) != 1 {
					continue
				}
				fact := node.NullAwareOuter || node.NullAwareList
				if fn := node.OnList[0].GetF(); fn != nil && IsEqualFunc(fn.Func.GetObj()) {
					notInFact = notInFact || fact
				} else {
					allFact = allFact || fact
				}
			}
			require.Equal(t, tc.notInFact, notInFact, "NOT IN facts")
			require.Equal(t, tc.allFact, allFact, "ALL facts")
		})
	}
}

// A RIGHT ANTI join gets no runtime filter (and so no local domain) on a list
// key that may be NULL: the filter would drop the NULL key.
func TestNullAwareListGetsNoRuntimeFilter(t *testing.T) {
	node := &planpb.Node{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_ANTI, IsRightJoin: true}
	require.True(t, analyzeRuntimeFilterJoinPolicy(node).eligible)
	node.NullAwareOuter = true
	require.True(t, analyzeRuntimeFilterJoinPolicy(node).eligible, "an unproven outer key alone keeps the filter")
	node.NullAwareList = true
	require.False(t, analyzeRuntimeFilterJoinPolicy(node).eligible)
	require.False(t, joinCanConsumeIndexHints(node))
}

// A null-aware RIGHT ANTI join whose list gets a runtime filter from the outer
// build loses the outer fact (main's plan and answer); a shuffle's dependency
// spec without an expression filters nothing and keeps it.
func TestClearOuterFactUnderListFilter(t *testing.T) {
	for _, tc := range []struct {
		name  string
		right bool
		expr  bool
		keeps bool
	}{
		{"filter on the list", true, true, false},
		{"filter with a build expression only", true, true, false},
		{"shuffle dependency only", true, false, true},
		{"left ANTI builds its list", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := &planpb.RuntimeFilterSpec{Tag: 1}
			if tc.expr && tc.name == "filter with a build expression only" {
				spec.BuildExpr = &planpb.Expr{}
			} else if tc.expr {
				spec.Expr = &planpb.Expr{}
			}
			join := &planpb.Node{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_ANTI, IsRightJoin: tc.right,
				NullAwareOuter: true, NullAwareList: true, RuntimeFilterBuildList: []*planpb.RuntimeFilterSpec{spec}}
			// The join sits below a parent, so the walk must reach it.
			root := &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{1}}
			builder := &QueryBuilder{qry: &planpb.Query{Nodes: []*planpb.Node{root, join}}}
			builder.clearOuterFactUnderListFilter(0)
			require.Equal(t, tc.keeps, join.NullAwareOuter)
			require.True(t, join.NullAwareList, "the list fact stays")
		})
	}
}
