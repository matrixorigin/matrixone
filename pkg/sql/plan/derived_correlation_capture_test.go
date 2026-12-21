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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// A derived table whose only outer reference sits in a subquery of its own
// (an EXISTS or IN that waits for the enclosing block) still captures it.
func TestDerivedTableCapturesReferenceInNestedSubquery(t *testing.T) {
	for _, sql := range []string{
		// EXISTS
		`select o.n_nationkey, (select count(*) from (select a.n_nationkey from nation a
		  where exists (select 1 from region r where r.r_regionkey = o.n_regionkey and r.r_regionkey = a.n_regionkey)) g)
		 from nation o`,
		// IN
		`select o.n_nationkey, (select count(*) from (select a.n_nationkey from nation a
		  where a.n_regionkey in (select r.r_regionkey from region r where r.r_regionkey = o.n_regionkey)) g)
		 from nation o`,
		// EXISTS around the derived table
		`select o.n_nationkey from nation o where exists (select 1 from (select a.n_nationkey from nation a
		  where exists (select 1 from region r where r.r_regionkey = o.n_regionkey and r.r_regionkey = a.n_regionkey)) g)`,
		// a derived table that is not a plain filter over a scan
		`select o.n_nationkey, (select count(*) from (select a.n_nationkey from nation a
		  where exists (select 1 from region r where r.r_regionkey = o.n_regionkey and r.r_regionkey = a.n_regionkey)
		  order by 1 limit 3) g) from nation o`,
		// a derived table in a derived table
		`select o.n_nationkey, (select count(*) from (select h.n_nationkey from (select a.n_nationkey from nation a
		  where exists (select 1 from region r where r.r_regionkey = o.n_regionkey and r.r_regionkey = a.n_regionkey)) h) g)
		 from nation o`,
		// the reference names a scope two levels above the derived table
		`select o.n_nationkey, (select (select count(*) from (select a.n_nationkey from nation a
		  where exists (select 1 from region r where r.r_regionkey = o.n_regionkey and r.r_regionkey = a.n_regionkey
		  and r.r_regionkey <> p.n_nationkey)) g) from nation p where p.n_nationkey = o.n_nationkey)
		 from nation o`,
		// an outer GROUP BY key binds to the group tag of the outer block
		`select o.n_nationkey, (select count(*) from (select a.n_nationkey from nation a
		  where a.n_nationkey in (select r.n_nationkey from nation r where r.n_nationkey = o.n_nationkey)) g)
		 from nation o group by o.n_nationkey`,
		`select o.n_nationkey, (select count(*) from (select a.n_nationkey from nation a
		  where a.n_nationkey = o.n_nationkey order by 1 limit 3) g)
		 from nation o group by o.n_nationkey`,
	} {
		p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t, sql)
		require.NoError(t, err, sql)
		require.NoError(t, p.GetQuery().ValidateCorrelation(), sql)
	}
}

// A FROM sibling stays out of reach for a subquery of a derived table, as it
// does for the derived table itself (no LATERAL).
func TestDerivedTableNestedSubqueryCannotSeeFromSibling(t *testing.T) {
	_, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t,
		`select o.n_nationkey, g.n_nationkey from nation o, (select a.n_nationkey from nation a
		  where exists (select 1 from region r where r.r_regionkey = o.n_regionkey and r.r_regionkey = a.n_regionkey)) g`)
	require.Error(t, err)
	require.False(t, moerr.IsMoErrCode(err, moerr.ErrInternal), err.Error())
}

func TestNormalizeDependentDerivedTableCountsSubqueryLevels(t *testing.T) {
	const (
		outerTag   int32 = 41
		derivedTag int32 = 42
		innerTag   int32 = 43
	)
	// Nodes 0-2 are a subquery (scan, filter, project); nodes 3-5 are the
	// derived table, whose filter holds that subquery.
	newNodes := func(inner ...*plan.Expr) []*plan.Node {
		return []*plan.Node{
			{NodeType: plan.Node_TABLE_SCAN},
			{NodeType: plan.Node_FILTER, Children: []int32{0}, FilterList: inner},
			{NodeType: plan.Node_PROJECT, Children: []int32{1}, ProjectList: []*plan.Expr{newFlattenSubqueryTestColExpr(innerTag)}},
			{NodeType: plan.Node_TABLE_SCAN},
			{NodeType: plan.Node_FILTER, Children: []int32{3}, FilterList: []*plan.Expr{{
				Typ:  plan.Type{Id: int32(types.T_bool)},
				Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{Typ: plan.SubqueryRef_EXISTS, NodeId: 2}},
			}}},
			{NodeType: plan.Node_PROJECT, Children: []int32{4}, ProjectList: []*plan.Expr{newFlattenSubqueryTestColExpr(derivedTag)}},
		}
	}
	newBuilder := func(nodes []*plan.Node) *QueryBuilder {
		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
		builder.qry.Nodes = nodes
		return builder
	}
	newScope := func() (owner, ctx *BindContext) {
		owner = NewBindContext(nil, nil)
		owner.bindingByTag[outerTag] = nil
		return owner, NewBindContext(nil, owner)
	}

	t.Run("ancestor reference in a subquery is a capture", func(t *testing.T) {
		outer := &plan.CorrColRef{RelPos: outerTag, Depth: 2}
		local := &plan.CorrColRef{RelPos: derivedTag, Depth: 1}
		builder := newBuilder(newNodes(newTransparentDerivedEquality(outer, innerTag), newTransparentDerivedEquality(local, innerTag)))
		_, ctx := newScope()
		require.NoError(t, builder.normalizeDependentDerivedTable(5, ctx))
		require.Equal(t, int32(2), outer.Depth)
		require.Equal(t, int32(1), local.Depth)
		require.True(t, ctx.isCorrelated)
		require.True(t, builder.dependentRelations[5])
	})

	t.Run("outer grouping column is a capture", func(t *testing.T) {
		const groupTag int32 = 44
		outer := &plan.CorrColRef{RelPos: groupTag, Depth: 2}
		builder := newBuilder(newNodes(newTransparentDerivedEquality(outer, innerTag)))
		owner := NewBindContext(nil, nil)
		owner.groupTag = groupTag
		ctx := NewBindContext(nil, owner)
		require.NoError(t, builder.normalizeDependentDerivedTable(5, ctx))
		require.Equal(t, int32(2), outer.Depth)
		require.True(t, ctx.isCorrelated)
	})

	t.Run("binder-backed scope forwards one level past the subquery", func(t *testing.T) {
		outer := &plan.CorrColRef{RelPos: outerTag, Depth: 3}
		local := &plan.CorrColRef{RelPos: derivedTag, Depth: 1}
		builder := newBuilder(newNodes(newTransparentDerivedEquality(outer, innerTag), newTransparentDerivedEquality(local, innerTag)))
		_, ctx := newScope()
		ctx.binder = NewWhereBinder(builder, ctx)
		require.NoError(t, builder.normalizeDependentDerivedTable(5, ctx))
		require.Equal(t, int32(2), outer.Depth)
		require.Equal(t, int32(1), local.Depth)
		require.True(t, ctx.isCorrelated)
	})

	t.Run("reference inside the derived table is no capture", func(t *testing.T) {
		local := &plan.CorrColRef{RelPos: derivedTag, Depth: 1}
		builder := newBuilder(newNodes(newTransparentDerivedEquality(local, innerTag)))
		_, ctx := newScope()
		err := builder.normalizeDependentDerivedTable(5, ctx)
		require.ErrorContains(t, err, "derived correlation has no capture")
		require.False(t, ctx.isCorrelated)
	})

	t.Run("FROM sibling stays non lateral", func(t *testing.T) {
		sibling := &plan.CorrColRef{RelPos: outerTag, Depth: 2}
		builder := newBuilder(newNodes(newTransparentDerivedEquality(sibling, innerTag)))
		ctx := NewBindContext(nil, nil)
		ctx.bindingByTag[outerTag] = nil
		err := builder.normalizeDependentDerivedTable(5, ctx)
		require.ErrorContains(t, err, "correlated subquery in FROM clause is not yet implemented")
		require.Equal(t, int32(2), sibling.Depth)
		require.False(t, ctx.isCorrelated)
	})

	t.Run("ancestor reference that does not leave the subquery is rejected", func(t *testing.T) {
		outer := &plan.CorrColRef{RelPos: outerTag, Depth: 1}
		builder := newBuilder(newNodes(newTransparentDerivedEquality(outer, innerTag)))
		_, ctx := newScope()
		err := builder.normalizeDependentDerivedTable(5, ctx)
		require.ErrorContains(t, err, "correlated subquery in FROM clause is not yet implemented")
		require.False(t, ctx.isCorrelated)
	})
}
