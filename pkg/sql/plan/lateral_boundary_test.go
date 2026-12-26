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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func bindLateralBoundary(t *testing.T, sql string) (*QueryBuilder, int32) {
	t.Helper()
	b := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	stmt, err := mysql.ParseOne(t.Context(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	id, err := b.bindSelect(stmt.(*tree.Select), NewBindContext(b, nil), true)
	require.NoError(t, err)
	return b, id
}

func TestLateralBoundaryCTE(t *testing.T) {
	const cte = "with s as (select l_suppkey k, count(*) n from lineitem group by l_suppkey) "
	t.Run("independent", func(t *testing.T) {
		sql := cte + "select a.k,x.n from s a join lateral (select b.n from s b where b.k=a.k) x on true order by a.k"
		b, _ := bindLateralBoundary(t, sql)
		require.Len(t, b.cteRefs, 1)
		require.Len(t, b.cteRefs[0].occurrences, 2)
		for _, occ := range b.cteRefs[0].occurrences {
			require.Len(t, b.qry.Nodes[occ.rootID].ProjectList, len(occ.types))
		}
		_, err := runOneStmt(NewMockOptimizer(true), t, sql)
		require.NoError(t, err)
	})
	t.Run("changed_layout", func(t *testing.T) {
		b, id := bindLateralBoundary(t, cte+"select a.k,b.n from s a join s b on a.k=b.k order by a.k")
		ref := b.cteRefs[0]
		require.True(t, b.canReuseCTE(ref, id))
		n := b.qry.Nodes[ref.occurrences[1].rootID]
		n.ProjectList = append(n.ProjectList, makePlan2Int64ConstExprWithType(1))
		require.False(t, b.canReuseCTE(ref, id))
	})
}

func TestLateralBoundaryGrouping(t *testing.T) {
	key := makePlan2Int64ConstExprWithType(1)
	for _, tc := range []struct {
		name string
		node plan.Node
	}{
		{"subtotal", plan.Node{GroupingFlag: []bool{false}}},
		{"physical", plan.Node{GroupByHashKey: []int32{0}}},
		{"rollup_filter", plan.Node{RollupFilter: true}},
		{"end", plan.Node{IsEnd: true}},
		{"filter", plan.Node{FilterList: []*Expr{constTrue}}},
		{"block", plan.Node{BlockFilterList: []*Expr{constTrue}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := &tc.node
			n.NodeType, n.BindingTags, n.GroupBy = plan.Node_AGG, []int32{1, 2}, []*Expr{key}
			captured := &Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 1}}}
			require.False(t, domainNeedsOnlyGroupKeys(n, nil, []*Expr{captured}))
		})
	}
	t.Run("copy", func(t *testing.T) {
		require.True(t, DeepCopyNode(&plan.Node{RollupFilter: true}).RollupFilter)
	})
}

func TestLateralBoundaryWindow(t *testing.T) {
	b := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	ctx := NewBindContext(b, nil)
	typ := plan.Type{Id: int32(types.T_int64)}
	col := GetColExpr(typ, 1, 0)
	key := GetColExpr(typ, 2, 1)
	child := b.appendNode(&plan.Node{NodeType: plan.Node_VALUE_SCAN}, ctx)
	w := &plan.WindowSpec{PartitionBy: []*Expr{col}}
	win := &plan.Node{NodeType: plan.Node_WINDOW, Children: []int32{child}, BindingTags: []int32{3}, WinSpecList: []*Expr{{Expr: &plan.Expr_W{W: w}}}}
	b.addWindowPartitionKeys(win, []*Expr{key}, ctx)
	order := b.qry.Nodes[win.Children[0]].OrderBy
	require.Len(t, order, 2)
	require.True(t, sameDerivedColumn(col, order[0].Expr))
	require.True(t, sameDerivedColumn(key, order[1].Expr))
}

func TestLateralBoundarySafety(t *testing.T) {
	const from = " from nation n "
	const rhs = " (select d.v from (select r_regionkey v from region where r_regionkey=n.n_regionkey limit 2) d)"
	for _, tc := range []struct{ name, sql string }{
		{"sum", "select a.s,x.z from (select sum(cast(n_regionkey as double)) s from nation) a join lateral (select a.s z) x on true"},
		{"avg", "select a.s,x.z from (select avg(n_regionkey) s from nation) a join lateral (select a.s z) x on true"},
		{"warning", "select x.z" + from + "join lateral (select cast(n.n_name as signed) z limit 1) x on true"},
		{"any", "select cast(nextval('1') as signed) < any" + rhs + from},
		{"all", "select cast(nextval('1') as signed) > all" + rhs + from},
		{"in", "select rand() in" + rhs + from},
		{"not_in", "select rand() not in" + rhs + from},
		{"tuple", "select (n.n_regionkey,rand()) in (select a.k,a.k from (select r_regionkey k from region where r_regionkey=n.n_regionkey limit 2) a)" + from},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(true), t, tc.sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%s: %v", tc.sql, err)
		})
	}
	t.Run("unsafe_case", func(t *testing.T) {
		_, err := runOneStmt(NewMockOptimizer(true), t, "select case when n.n_regionkey>0 then cast(n.n_name as double) in"+rhs+" else false end"+from)
		require.ErrorContains(t, err, "unsafe comparison")
	})
	t.Run("float_mark", func(t *testing.T) {
		b, _ := bindLateralBoundary(t, "select cast(n.n_regionkey as double) in"+rhs+from)
		for _, n := range b.qry.Nodes {
			if n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_MARK {
				require.Equal(t, "coalesce", n.OnList[len(n.OnList)-1].GetF().GetFunc().GetObjName())
				return
			}
		}
		t.Fatal("missing MARK")
	})
}
