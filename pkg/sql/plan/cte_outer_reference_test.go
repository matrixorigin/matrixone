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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestLocalCTEOuterReferencesExecutablePlan(t *testing.T) {
	for _, tc := range []namedSQL{
		{"split where constrains recursive producer domain",
			`select p.n_nationkey from tpch.nation p where not exists (
				with recursive ancestors as (
					select a.* from tpch.nation a where a.n_nationkey=p.n_regionkey
					union all
					select a.* from tpch.nation a join ancestors
						on ancestors.n_regionkey=a.n_nationkey
				) select * from ancestors where n_name='inactive'
			) and p.n_name='active'`},
		{"split where constrains throwing producer",
			`select p.n_nationkey from tpch.nation p where p.n_nationkey=2 and
				(with q(n) as (select abs(p.n_regionkey)) select n from q)>0`},
		{"split where constrains throwing consumer",
			`select p.n_nationkey from tpch.nation p where p.n_nationkey=2 and
				(with q(n) as (select p.n_regionkey) select abs(n) from q)>0`},
		{"split where conjuncts reversed",
			`select p.n_nationkey from tpch.nation p where
				(with q(n) as (select abs(p.n_regionkey)) select n from q)>0 and p.n_nationkey=2`},
		{"consumer where constrains producer domain",
			`select p.n_nationkey, (with q(n) as (select abs(p.n_regionkey))
				select n from q where p.n_nationkey=2) from tpch.nation p`},
		{"consumer where constrains consumer domain",
			`select p.n_nationkey, (with q(n) as (select p.n_regionkey)
				select abs(n) from q where p.n_nationkey=2) from tpch.nation p`},
		{"runtime demand remains after consumer offset",
			`select p.n_nationkey, (with q(n) as (select p.n_nationkey)
				select n from (select n from q limit 1 offset 1) d
				where p.n_nationkey=@demand) from tpch.nation p`},
		{"runtime demand remains after total consumer filter",
			`select p.n_nationkey, (with q(n) as (select p.n_nationkey)
				select count(*) from q where n<0 and p.n_nationkey=@demand) from tpch.nation p`},
		{"null demand is total despite untyped null cast",
			`select p.n_nationkey, (with q(n) as (select abs(p.n_regionkey))
				select count(*) from q where p.n_nationkey=null) from tpch.nation p`},
		{"recursive demand with widened integer abs",
			`select p.n_nationkey, (with recursive q(n) as (
				select p.n_nationkey union all select n from q where n=1)
				select count(*) from q where abs(p.n_nationkey)=2) from tpch.nation p`},
		{"window consumer demand preserves identity",
			`select p.n_nationkey, (with q(n) as (select abs(p.n_regionkey))
				select n from (select n,row_number() over(order by n) rn from q) d
				where p.n_nationkey=2) from tpch.nation p`},
		{"distinct consumer demand preserves identity",
			`select p.n_nationkey, (with q(n) as (select p.n_regionkey)
				select abs(n) from (select distinct n from q) d where p.n_nationkey=2)
				from tpch.nation p`},
		{"paginated consumer demand preserves filter order",
			`select p.n_nationkey, (with q(n) as (select p.n_regionkey)
				select abs(n) from (select n from q limit 1) d where p.n_nationkey=2 or n>0)
				from tpch.nation p`},
		{"distinct consumer text physical keys preserve identity",
			`select p.n_nationkey, (with q(n) as
				(select cast(2 as char(5)) from tpch.nation a where p.n_nationkey>0)
				select cast(n as signed) from (select distinct n from q) d where p.n_nationkey>0)
				from tpch.nation p`},
		{"mixed consumer predicate stays below projection",
			`select p.n_nationkey, (with q(n) as (select p.n_regionkey)
				select abs(n) from q where p.n_nationkey=2 or n>0) from tpch.nation p`},
		{"ordinary count having user variable",
			`select p.n_nationkey, (select count(*) from tpch.nation a
				where a.n_nationkey=p.n_nationkey having count(*)=@having_limit)
				from tpch.nation p`},
		{"ordinary count having system variable",
			`select p.n_nationkey, (select count(*) from tpch.nation a
				where a.n_nationkey=p.n_nationkey having count(*)=@@session.auto_increment_increment)
				from tpch.nation p`},
		{"ordinary count having outer reference",
			`select p.n_nationkey, (select count(*) from tpch.nation a
				where a.n_nationkey=p.n_nationkey having count(*)=p.n_regionkey)
				from tpch.nation p`},
		{"ordinary count having multiple conjuncts",
			`select p.n_nationkey, (select count(*) from tpch.nation a
				where a.n_nationkey=p.n_nationkey having count(*)>0 and count(*)<2)
				from tpch.nation p`},
		{"ordinary count having in list",
			`select p.n_nationkey, (select count(*) from tpch.nation a
				where a.n_nationkey=p.n_nationkey having count(*) in (0,1))
				from tpch.nation p`},
		{"local count in empty group",
			`select p.n_nationkey, (with q(n) as (select p.n_nationkey where p.n_nationkey<2)
				select count(*) in (0,1) from q) from tpch.nation p`},
		{"local count case empty group",
			`select p.n_nationkey, (with q(n) as (select p.n_nationkey where p.n_nationkey<2)
				select case when count(*) in (0,1) then 7 else 8 end from q) from tpch.nation p`},
		{"local count having multiple conjuncts",
			`select p.n_nationkey, (with q(n) as
				(select p.n_nationkey from tpch.nation a where a.n_nationkey=p.n_nationkey)
				select count(*) from q having count(*)>0 and count(*)<2) from tpch.nation p`},
		{"split where safe consumer",
			`select p.n_nationkey from tpch.nation p where p.n_nationkey=2 and
				(with q(n) as (select p.n_regionkey) select n from q)>0`},
		{"unguarded producer cast on filtered domain",
			`select (with q(n) as (select cast(p.n_name as signed)) select n from q)
				from tpch.nation p where p.n_nationkey=2`},
		{"paginated safe local producer",
			`select p.n_nationkey, (with q(n) as (select p.n_regionkey) select n from q)
				from tpch.nation p order by p.n_nationkey desc limit 1`},
		{"outer join on safe local producer",
			`select p.n_nationkey, b.n_nationkey from tpch.nation p
				left join tpch.nation b on case when p.n_nationkey=1 then false else
				(with q(n) as (select p.n_regionkey) select n from q)>0 end`},
		{"unguarded producer abs on filtered domain",
			`select (with q(n) as (select abs(p.n_regionkey)) select n from q)
				from tpch.nation p where p.n_nationkey=2`},
		{"safe producer cast",
			`select p.n_nationkey, (with q(n) as
				(select cast(p.n_nationkey as signed)) select n from q) from tpch.nation p`},
		{"count expression having limit one",
			`select p.n_nationkey, (select count(*)+1 from tpch.nation a
				where a.n_nationkey=p.n_nationkey having count(*)=1 limit 1)
				from tpch.nation p`},
		{"count expression multiply limit one",
			`select p.n_nationkey, (select count(*)*2 from tpch.nation a
				where a.n_nationkey=p.n_nationkey limit 1) from tpch.nation p`},
		{"two counts with order",
			`select p.n_nationkey, (select count(*)+count(a.n_nationkey) from tpch.nation a
				where a.n_nationkey=p.n_nationkey order by count(*)) from tpch.nation p`},
		{"local count expression having limit one",
			`select p.n_nationkey, (with q(n) as
				(select p.n_nationkey from tpch.nation a where a.n_nationkey=p.n_nationkey)
				select count(*)+1 from q having count(*)=1 limit 1) from tpch.nation p`},
		{"local two counts with order",
			`select p.n_nationkey, (with q(n) as
				(select p.n_nationkey from tpch.nation a where a.n_nationkey=p.n_nationkey)
				select count(*)+count(n) from q order by count(*)) from tpch.nation p`},
		{"bit or offset deletes scalar result",
			`select p.n_nationkey, (select bit_or(a.n_nationkey) from tpch.nation a
				where a.n_nationkey=p.n_nationkey limit 1 offset 1) from tpch.nation p`},
		{"bit and offset deletes scalar result",
			`select p.n_nationkey, (select bit_and(a.n_nationkey) from tpch.nation a
				where a.n_nationkey=p.n_nationkey limit 1 offset 1) from tpch.nation p`},
		{"ordinary count having limit zero",
			`select p.n_nationkey, (select count(*)+1 from tpch.nation a
				where a.n_nationkey=p.n_nationkey having count(*)>=0 limit 0)
				from tpch.nation p`},
		{"ordinary count having offset deletes result",
			`select p.n_nationkey, (select count(*)+1 from tpch.nation a
				where a.n_nationkey=p.n_nationkey having count(*)>=0 limit 1 offset 1)
				from tpch.nation p`},
		{"ordinary grouped having control",
			`select p.n_nationkey, (select count(*) from tpch.nation a
				where a.n_nationkey=p.n_nationkey group by a.n_nationkey having count(*)=1)
				from tpch.nation p`},
		{"ordinary count order limit one",
			`select p.n_nationkey, (select count(*) from tpch.nation a
				where a.n_nationkey=p.n_nationkey and a.n_nationkey<2 order by count(*) limit 1)
				from tpch.nation p`},
		{"ordinary count order wrapper",
			`select p.n_nationkey, (select count(*) from tpch.nation a
				where a.n_nationkey=p.n_nationkey and a.n_nationkey<2 order by count(*))
				from tpch.nation p`},
		{"local count order wrapper",
			`select p.n_nationkey, (with q(n) as (select p.n_regionkey from tpch.nation a
				where a.n_nationkey=p.n_nationkey and a.n_nationkey<2)
				select count(*) from q order by count(*)) from tpch.nation p`},
		{"ordinary scalar control", `select p.n_nationkey, (select p.n_regionkey) from tpch.nation p`},
		{"noncorrelated recursive control",
			`select p.n_nationkey, (with recursive r(n) as (
				select 3 union all select n-1 from r where n>1
			) select count(*) from r) from tpch.nation p`},
		{"local scalar projection",
			`select p.n_nationkey,
				(with q(n) as (select p.n_regionkey) select n from q)
				from tpch.nation p`},
		{"recursive seed projection",
			`select p.n_nationkey, (with recursive r(n) as (
				select p.n_regionkey union all select n-1 from r where n>1
			) select count(*) from r) from tpch.nation p`},
		{"filtered outer domain",
			`select (with recursive r(n) as (
				select p.n_regionkey union all select n-1 from r where n>1
			) select count(*) from r) from tpch.nation p where p.n_nationkey=99`},
		{"recursive member parameter",
			`select p.n_nationkey, (with recursive r(n) as (
				select 1 union all select n+1 from r where n<p.n_regionkey
			) select count(*) from r) from tpch.nation p`},
		{"recursive distinct identity",
			`select p.n_nationkey, (with recursive r(n) as (
				select p.n_regionkey union distinct select n from r where n is not null
			) select count(*) from r) from tpch.nation p`},
		{"explicit group count empty input",
			`select (with q(n) as (select p.n_regionkey from tpch.nation a where a.n_nationkey=-1)
				select count(*) from q group by n) from tpch.nation p`},
		{"explicit group count with offset",
			`select (with q(n) as (select p.n_regionkey from tpch.nation a where a.n_nationkey=-1)
				select count(*) from q group by n limit 1 offset 1) from tpch.nation p`},
		{"consumer window per outer row",
			`select (with q(n) as (select p.n_regionkey)
				select row_number() over (order by n) from q) from tpch.nation p`},
		{"count having consumer",
			`select (with q(n) as (select p.n_regionkey)
				select count(*) from q having count(*)=0) from tpch.nation p`},
		{"union all consumer",
			`select p.n_nationkey from tpch.nation p where exists (
				with q(n) as (select p.n_regionkey)
				select n from q union all select n from q)`},
		{"multiple consumers",
			`select (with q(n) as (select p.n_regionkey)
				select a.n+b.n from q a join q b on a.n=b.n) from tpch.nation p`},
		{"multiple outer parameters",
			`select (with recursive r(n) as (
				select p.n_regionkey+p.n_nationkey
				union all select n-1 from r where n>p.n_regionkey
			) select count(*) from r) from tpch.nation p`},
		{"chained producers",
			`select (with q(n) as (select p.n_regionkey),
				r(n) as (select n+1 from q) select n from r) from tpch.nation p`},
		{"correlated join branches",
			`select (with q(n) as (select a.n_nationkey+b.n_nationkey
				from (select n_nationkey from tpch.nation where n_regionkey=p.n_regionkey) a
				join (select n_nationkey from tpch.nation where n_regionkey=p.n_regionkey) b
				on a.n_nationkey=b.n_nationkey) select n from q limit 1) from tpch.nation p`},
		{"recursive ancestor predicate without skipped conjunct",
			`select p.n_nationkey from tpch.nation p where not exists (
				with recursive ancestors as (
					select a.* from tpch.nation a where a.n_nationkey=p.n_regionkey
					union all
					select a.* from tpch.nation a join ancestors
						on ancestors.n_regionkey=a.n_nationkey
				) select * from ancestors where n_name='inactive'
			)`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, tc.sql)
			query := logicPlan.GetQuery()
			require.NotNil(t, query)
			assertReachablePlanHasNoCorrelatedExpr(t, query)
		})
	}
}

func TestLocalCTEDemandBarrierRequiresParameterization(t *testing.T) {
	for _, tc := range []struct {
		name     string
		subquery string
		barrier  bool
	}{
		{"ordinary scalar", `select max(n_regionkey) from tpch.nation`, false},
		{"independent producer", `with q as (select n_regionkey from tpch.nation)
			select max(n_regionkey) from q`, false},
		{"nested independent producers", `with q as (select n_regionkey from tpch.nation),
			r as (select n_regionkey from q) select max(n_regionkey) from r`, false},
		{"predicate-only correlation", `with q as (select a.n_regionkey from tpch.nation a
			where a.n_nationkey=p.n_nationkey) select max(n_regionkey) from q`, false},
		{"projected outer reference", `with q(n) as (select p.n_regionkey) select n from q`, true},
		{"nested projected outer reference", `with q(n) as (select p.n_regionkey),
			r(n) as (select n from q) select n from r`, true},
		{"independent recursive producer", `with recursive q(n) as
			(select 1 union all select n+1 from q where n<2) select count(*) from q`, false},
		{"recursive seed predicate", `with recursive q(n) as
			(select a.n_nationkey from tpch.nation a where a.n_nationkey=p.n_nationkey
			union all select n+1 from q where n<2) select count(*) from q`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logicPlan := mustPlanSQL(t, `select p.n_nationkey from tpch.nation p where p.n_nationkey=2 and (`+tc.subquery+`)>0`)
			query := logicPlan.GetQuery()
			assertReachablePlanHasNoCorrelatedExpr(t, query)
			barrier := false
			for id := range cteReachablePlanNodes(query) {
				barrier = barrier || query.Nodes[id].FilterIsBarrier
			}
			require.Equal(t, tc.barrier, barrier, "only a parameterized CTE needs a demand-domain barrier")
		})
	}
}

func TestLocalCTEDomainAdmissionIsAtomic(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, newTestCompiler(t, false), false, false)
	ctx := NewBindContext(builder, nil)
	rowType := &planpb.Type{Id: int32(types.T_Rowid), NotNullable: true}
	valueType := &planpb.Type{Id: int32(types.T_int32)}
	outerTag := builder.genNewBindTag()
	outerID := builder.appendNode(&planpb.Node{NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{outerTag}}, ctx)
	ctx.bindings = []*Binding{{tag: outerTag, nodeId: outerID,
		cols: []string{catalog.Row_ID, "v"}, colIsHidden: []bool{true, false}, types: []*planpb.Type{rowType, valueType}}}
	makeProducer := func(limited bool) int32 {
		leaf := builder.appendNode(&planpb.Node{NodeType: planpb.Node_VALUE_SCAN}, ctx)
		project := &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{leaf},
			BindingTags: []int32{builder.genNewBindTag()}, ProjectList: []*planpb.Expr{{
				Typ: *valueType, Expr: &planpb.Expr_Corr{Corr: &planpb.CorrColRef{RelPos: outerTag, ColPos: 1, Depth: 1}},
			}}}
		if limited {
			project.Limit = makePlan2Uint64ConstExprWithType(1)
		}
		return builder.appendNode(project, ctx)
	}
	good, bad := makeProducer(false), makeProducer(true)
	root := builder.appendNode(&planpb.Node{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER,
		Children: []int32{good, bad}}, ctx)
	builder.localCTERoots = map[int32]bool{good: true, bad: true}
	before, err := builder.qry.Marshal()
	require.NoError(t, err)
	_, err = builder.parameterizeLocalCTEs(outerID, root, ctx, planpb.SubqueryRef_SCALAR, false)
	require.ErrorContains(t, err, "producer contains pagination")
	after, err := builder.qry.Marshal()
	require.NoError(t, err)
	require.Equal(t, before, after, "rejecting a later producer must not publish the earlier rewrite")

	// Logical view provenance survives scan elimination and is now carried
	// by ViewPath. It must still exclude this outer relation from replay.
	builder.qry.Nodes[outerID].ViewPath = []*planpb.ViewStep{{DatabaseName: "db", ViewName: "v"}}
	before, err = builder.qry.Marshal()
	require.NoError(t, err)
	_, err = builder.parameterizeLocalCTEs(outerID, good, ctx, planpb.SubqueryRef_SCALAR, false)
	require.ErrorContains(t, err, "outer input cannot be safely replayed")
	after, err = builder.qry.Marshal()
	require.NoError(t, err)
	require.Equal(t, before, after, "rejecting view replay must not publish plan changes")
}

func TestPreparedLocalCTEOuterReferences(t *testing.T) {
	for _, tc := range []struct {
		name   string
		sql    string
		demand bool
	}{
		{"outer parameter", `select (with recursive r(n) as (
			select p.n_regionkey union all select n-1 from r where n>1
		) select count(*) from r) from tpch.nation p where p.n_nationkey=?`, false},
		{"empty seed explicit parameter conversion", `select p.n_nationkey,
			(with recursive q(n) as (select p.n_nationkey where p.n_nationkey<0
			union all select n from q where n=1)
			select count(*) from q where p.n_nationkey=cast(? as signed))
			from tpch.nation p`, true},
		{"distinct parameter demand", `select p.n_nationkey,
			(with q(n) as (select abs(p.n_regionkey))
			select n from (select distinct n from q) d where p.n_nationkey=?)
			from tpch.nation p`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := mustParseStmt(t, context.Background(), tc.sql)
			defer stmt.Free()
			logicPlan, err := BuildPlan(newTestCompiler(t, true), stmt, true, nil)
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			assertReachablePlanHasNoCorrelatedExpr(t, query)
			if tc.demand {
				found := false
				for _, node := range query.Nodes {
					if !node.FilterIsBarrier {
						continue
					}
					for _, filter := range node.FilterList {
						walkLocalCTEExpr(filter, func(e *planpb.Expr) { found = found || e.GetP() != nil })
					}
				}
				require.True(t, found, "PREPARE must retain a parameterized replay-domain filter")
			}
		})
	}
}

func TestLocalCTERuntimeDemandFollowsConsumerFilter(t *testing.T) {
	logicPlan := mustPlanSQL(t, `select p.n_nationkey, (with q(n) as (select p.n_nationkey)
		select count(*) from q where n<0 and p.n_nationkey=@demand) from tpch.nation p`)
	query := logicPlan.GetQuery()
	found := false
	var visit func(int32)
	visit = func(id int32) {
		node := query.Nodes[id]
		variable := false
		for _, filter := range node.FilterList {
			walkLocalCTEExpr(filter, func(e *planpb.Expr) { variable = variable || e.GetV() != nil })
		}
		if variable {
			require.True(t, node.FilterIsBarrier)
			require.Len(t, node.Children, 1)
			child := query.Nodes[node.Children[0]]
			require.Equal(t, planpb.Node_FILTER, child.NodeType)
			require.True(t, child.FilterIsBarrier)
			require.NotEmpty(t, child.FilterList)
			for _, filter := range child.FilterList {
				walkLocalCTEExpr(filter, func(e *planpb.Expr) { require.Nil(t, e.GetV()) })
			}
			found = true
		}
		for _, child := range node.Children {
			visit(child)
		}
	}
	for _, root := range query.Steps {
		visit(root)
	}
	require.True(t, found, "the live plan must retain both ordered barriers")
}

func TestLocalCTERuntimeDemandRetainsDerivedInputBoundary(t *testing.T) {
	for _, result := range []string{"n", "count(*)"} {
		for _, demand := range []string{"@demand", "cast(@demand as signed)"} {
			t.Run(result+"/"+demand, func(t *testing.T) {
				logicPlan := mustPlanSQL(t, `select p.n_nationkey, (with q(n) as (select p.n_nationkey)
					select `+result+` from (select n from q where n<0) d
					where p.n_nationkey=`+demand+`) from tpch.nation p`)
				query := logicPlan.GetQuery()
				assertReachablePlanHasNoCorrelatedExpr(t, query)
				found := false
				var visit func(int32)
				visit = func(id int32) {
					n := query.Nodes[id]
					for _, filter := range n.FilterList {
						walkLocalCTEExpr(filter, func(e *planpb.Expr) {
							if e.GetV() != nil {
								require.Equal(t, planpb.Node_FILTER, n.NodeType, "variable must not reach the replay scan")
								require.True(t, n.FilterIsBarrier, "runtime-only WHERE must retain its input boundary")
								found = true
							}
						})
					}
					for _, child := range n.Children {
						visit(child)
					}
				}
				for _, root := range query.Steps {
					visit(root)
				}
				require.True(t, found)
			})
		}
	}
}

func TestLocalCTEVariableDemandPreservesReferences(t *testing.T) {
	for _, tc := range []struct {
		sqlVar         string
		name           string
		system, global bool
	}{
		{"@demand", "demand", false, false},
		{"@@session.auto_increment_increment", "auto_increment_increment", true, false},
		{"@@global.auto_increment_increment", "auto_increment_increment", true, true},
	} {
		t.Run(tc.sqlVar, func(t *testing.T) {
			sql := `select p.n_nationkey, (with recursive q(n) as (
				select p.n_nationkey union all select n from q where n=1)
				select count(*) from q where p.n_nationkey=` + tc.sqlVar + `) from tpch.nation p`
			logicPlan := mustPlanSQL(t, sql)
			query := logicPlan.GetQuery()
			assertReachablePlanHasNoCorrelatedExpr(t, query)
			found := false
			for _, node := range query.Nodes {
				if !node.FilterIsBarrier {
					continue
				}
				for _, filter := range node.FilterList {
					walkLocalCTEExpr(filter, func(e *planpb.Expr) {
						if v := e.GetV(); v != nil {
							require.Equal(t, tc.name, v.Name)
							require.Equal(t, tc.system, v.System)
							require.Equal(t, tc.global, v.Global)
							found = true
						}
					})
				}
			}
			require.True(t, found, "replay filter must retain the variable's runtime scope")
		})
	}
}

func TestLocalCTEWidenedAbsProof(t *testing.T) {
	for _, typ := range []types.T{types.T_int8, types.T_int16, types.T_int32, types.T_int64} {
		expr := mustBindFunction(t, context.Background(), "abs", []*planpb.Expr{
			GetColExpr(planpb.Type{Id: int32(typ)}, 1, 0),
		})
		require.Equal(t, typ != types.T_int64, localCTEWidenedAbsIsTotal(expr), typ.String())
	}
}

func TestLocalCTEGuardedLiteralProof(t *testing.T) {
	lit := func(value int64) *planpb.Literal {
		return &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: value}}
	}
	require.True(t, localCTEIntegerLiteralFits(lit(2), types.T_int32))
	require.False(t, localCTEIntegerLiteralFits(lit(2147483648), types.T_int32))
	require.False(t, localCTEIntegerLiteralFits(lit(-1), types.T_uint32))
	require.False(t, localCTEIntegerLiteralFits(&planpb.Literal{
		Value: &planpb.Literal_U64Val{U64Val: ^uint64(0)},
	}, types.T_int32))
	require.True(t, localCTEStringLiteralFits(&planpb.Literal{
		Value: &planpb.Literal_Sval{Sval: "active"},
	}, planpb.Type{Id: int32(types.T_varchar), Width: 20}))
	require.False(t, localCTEStringLiteralFits(lit(42), planpb.Type{Id: int32(types.T_varchar), Width: 20}))
}

func TestLocalCTEOuterReferencesUseDependentDomains(t *testing.T) {
	for _, tc := range []namedSQL{
		{"non equality having must not lose filter",
			`select (with q(n) as (select p.n_regionkey)
				select count(n) from q where n<=p.n_nationkey having count(n)=0)
				from tpch.nation p`},
		{"exists empty aggregate is one row",
			`select p.n_nationkey from tpch.nation p where exists (
				with q(n) as (select p.n_regionkey from tpch.nation a where a.n_nationkey=-1)
				select count(*) from q)`},
		{"in empty aggregate is one row",
			`select p.n_nationkey from tpch.nation p where 0 in (
				with q(n) as (select p.n_regionkey from tpch.nation a where a.n_nationkey=-1)
				select count(*) from q)`},
		{"union empty aggregate result",
			`select p.n_nationkey from tpch.nation p where exists (
				with q(n) as (select p.n_regionkey from tpch.nation a where a.n_nationkey=-1)
				select count(*) from q union all select count(*) from q)`},
		{"nested empty aggregates",
			`select (with q(n) as (select p.n_regionkey from tpch.nation a where a.n_nationkey=-1)
				select sum(c) from (select count(*) as c from q) s)
				from tpch.nation p`},
		{"window predicate before row numbering",
			`select (with q(n) as (select p.n_regionkey from tpch.nation a where a.n_nationkey in (1,2))
				select row_number() over (order by n desc) from q where n<=p.n_nationkey)
				from tpch.nation p`},
		{"count pagination without having limit zero",
			`select (with q(n) as (select p.n_regionkey)
				select count(*) from q limit 0) from tpch.nation p`},
		{"count pagination without having offset",
			`select (with q(n) as (select p.n_regionkey)
				select count(*) from q limit 1 offset 1) from tpch.nation p`},
		{"grouped count window cannot use count fallback",
			`select (with q(n) as (select p.n_regionkey)
				select row_number() over (order by count(*)) from q group by n)
				from tpch.nation p`},
		{"join on outer reference must not reach executor",
			`select (with q(n) as (select p.n_regionkey)
				select count(*) from q join tpch.nation b
				on n=b.n_regionkey and n=p.n_regionkey) from tpch.nation p`},
		{"window count fallback without having",
			`select (with q(n) as (select p.n_regionkey)
				select row_number() over (order by count(*)) from q) from tpch.nation p`},
		{"having with limit zero",
			`select (with q(n) as (select p.n_regionkey)
				select count(*) from q having count(*)=0 limit 0) from tpch.nation p`},
		{"having with offset",
			`select (with q(n) as (select p.n_regionkey)
				select count(*) from q having count(*)=0 limit 1 offset 1) from tpch.nation p`},
		{"having in union branches",
			`select p.n_nationkey from tpch.nation p where exists (
				with q(n) as (select p.n_regionkey from tpch.nation a where a.n_nationkey=-1)
				select count(*) from q having count(*)=0
				union all select count(*) from q having count(*)=0)`},
		{"outer join consumer preserves left rows",
			`select (with q(n) as (select p.n_regionkey)
				select count(*) from tpch.nation a left join q on a.n_regionkey=q.n)
				from tpch.nation p`},
		{"having result is not count",
			`select (with q(n) as (select p.n_regionkey)
				select row_number() over (order by count(*)) from q having count(*)=1) from tpch.nation p`},
		{"non scalar count having",
			`select p.n_nationkey from tpch.nation p where exists (
				with q(n) as (select p.n_regionkey)
				select count(*) from q having count(*)=0)`},
		{"one union arm has no identity",
			`select p.n_nationkey from tpch.nation p where exists (
				with q(n) as (select p.n_regionkey)
				select n from q union all select 7)`},
		{"outer join multiplicity",
			`select (with q(n) as (select p.n_regionkey) select n from q)
				from tpch.nation p join tpch.nation a on a.n_regionkey=p.n_regionkey`},
		{"recursive limit",
			`select (with recursive r(n) as (
				select p.n_regionkey union all select n-1 from r where n>1 limit 2
			) select count(*) from r) from tpch.nation p`},
		{"explicit values expression executor",
			`select (with q(n) as (select p.n_regionkey+v.x from (values row(rand())) v(x))
				select n from q) from tpch.nation p`},
		{"variable demand cannot cross dependent producer row selection",
			`select p.n_nationkey, (with recursive r(n) as (
				select p.n_nationkey union all select n from r where n<0),
				q(n) as (select n from r where n<0)
				select count(*) from q where p.n_nationkey=@demand) from tpch.nation p`},
		{"system variable demand cannot cross dependent producer",
			`select p.n_nationkey, (with recursive r(n) as (
				select p.n_nationkey union all select n from r where n<0),
				q(n) as (select n from r where n<0)
				select count(*) from q where p.n_nationkey=@@session.auto_increment_increment) from tpch.nation p`},
		{"variable demand cannot cross a failing seed input",
			`select p.n_nationkey, (with q(n) as (
				select p.n_nationkey where cast(p.n_name as signed)>0)
				select n from q where p.n_nationkey=@demand) from tpch.nation p`},
		{"unproven outer demand cannot start recursive replay",
			`select p.n_nationkey, (with recursive q(n) as (
				select p.n_nationkey union all select n from q where n=1)
				select count(*) from q where abs(cast(p.n_name as signed))=2) from tpch.nation p`},
		{"guarded recursive operator can fail on skipped partition",
			`select p.n_nationkey, case when p.n_nationkey=2 then
				(with recursive r(n) as (
					select p.n_nationkey union all select n from r where n=1
				) select count(*) from r) else 0 end from tpch.nation p`},
		{"guarded recursive member arithmetic needs totality proof",
			`select p.n_nationkey, case when p.n_nationkey=1 then 0 else
				(with recursive r(n) as (
					select p.n_regionkey union all select n-1 from r where n>1
				) select count(*) from r) end from tpch.nation p`},
		{"guarded chained producer arithmetic needs totality proof",
			`select case when p.n_nationkey=1 then 0 else
				(with q(n) as (select p.n_regionkey),
				r(n) as (select n+1 from q) select n from r) end
				from tpch.nation p`},
		{"throwing consumer abs in inactive case",
			`select p.n_nationkey, case when p.n_nationkey=1 then 0 else
				(with q(n) as (select p.n_regionkey) select abs(n) from q) end
				from tpch.nation p`},
		{"throwing consumer arithmetic in inactive case",
			`select p.n_nationkey, case when p.n_nationkey=1 then 0 else
				(with q(n) as (select p.n_regionkey) select n-1 from q) end
				from tpch.nation p`},
		{"outer join on conditional producer abs",
			`select p.n_nationkey, b.n_nationkey from tpch.nation p
				left join tpch.nation b on case when p.n_nationkey=1 then false else
				(with q(n) as (select abs(p.n_regionkey)) select n from q)>0 end`},
		{"outer join on conditional consumer abs",
			`select p.n_nationkey, b.n_nationkey from tpch.nation p
				left join tpch.nation b on case when p.n_nationkey=1 then false else
				(with q(n) as (select p.n_regionkey) select abs(n) from q)>0 end`},
		{"outer limit skips throwing producer",
			`select p.n_nationkey, (with q(n) as (select abs(p.n_regionkey)) select n from q)
				from tpch.nation p order by p.n_nationkey desc limit 1`},
		{"outer offset skips throwing consumer",
			`select p.n_nationkey, (with q(n) as (select p.n_regionkey) select abs(n) from q)
				from tpch.nation p order by p.n_nationkey limit 1 offset 1`},
		{"throwing producer abs in inactive case",
			`select p.n_nationkey, case when p.n_nationkey=1 then 0 else
				(with q(n) as (select abs(p.n_regionkey)) select n from q) end
				from tpch.nation p`},
		{"throwing producer cast in inactive case",
			`select p.n_nationkey, case when p.n_nationkey=1 then 0 else
				(with q(n) as (select cast(p.n_name as signed)) select n from q) end
				from tpch.nation p`},
		{"throwing producer cast in active case",
			`select p.n_nationkey, case when p.n_nationkey=1 then
				(with q(n) as (select cast(p.n_name as signed)) select n from q) else 0 end
				from tpch.nation p`},
		{"volatile producer",
			`select (with q(n) as (select p.n_regionkey+rand()) select n from q)
				from tpch.nation p`},
		{"producer pagination",
			`select (with q(n) as (select p.n_regionkey from tpch.nation limit 1)
				select n from q) from tpch.nation p`},
		{"producer grouping",
			`select (with q(n) as (select p.n_regionkey+count(*) from tpch.nation)
				select n from q) from tpch.nation p`},
		{"producer outer join",
			`select (with q(n) as (select p.n_regionkey from tpch.nation a
				left join tpch.nation b on a.n_nationkey=b.n_nationkey)
				select n from q) from tpch.nation p`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := mustPlanSQL(t, tc.sql)
			require.NotNil(t, p.GetQuery().Correlation)
			require.NoError(t, p.GetQuery().ValidateCorrelation())
		})
	}
}
