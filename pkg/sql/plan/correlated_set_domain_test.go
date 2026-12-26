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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestCorrelatedSetPageInputs(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	typ := plan.Type{Id: int32(types.T_int64), NotNullable: true}
	for id, name := range []string{"page_outer", "page_inner"} {
		table := &plan.TableDef{Name: name, TblId: uint64(8000 + id), TableType: catalog.SystemOrdinaryRel,
			Cols: []*plan.ColDef{{Name: "k", Typ: typ}, {Name: "v", Typ: typ}},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: "k", Names: []string{"k"}}, Name2ColIndex: map[string]int32{"k": 0, "v": 1}}
		ctx.tables[name] = table
		ctx.objects[name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: name, Obj: int64(table.TblId)}
	}
	t.Run("sort sibling reuses scalar", func(t *testing.T) {
		for _, suffix := range []string{"", " limit 1"} {
			q := buildSetPageQuery(t, ctx, `select o.k,
				(select cast(concat('1',i.v) as signed) from page_inner i where i.k=o.k
				 union all select 0 from page_inner i where i.k=o.k and i.k<0) n
				from page_outer o order by n+(select 1),o.k`+suffix, false)
			require.Equal(t, 1, countReachableNodeType(q, plan.Node_UNION_ALL))
		}
	})
	t.Run("scalar", func(t *testing.T) {
		checkSetPageBranches(t, ctx, `select o.k,
			(select i.v from page_inner i where i.k<o.k union select i.v from page_inner i where i.k<o.k and i.k>0)
			from page_outer o order by o.k limit 1`, false, 0)
	})
	const page = `exists (select i.v from page_inner i where i.k=o.k and (i.v=o.v or i.v=?)
		union select 99 limit 1 offset 1) from page_outer o `
	t.Run("filtered page with ties", func(t *testing.T) {
		checkSetPageBranches(t, ctx, "select o.k, "+page+"where o.k >= ? order by o.v limit 1 offset 2", true, 2)
	})
	for _, tc := range []struct{ name, projection, order string }{
		{"prepared exists", "o.k", "o.k"},
		{"uncacheable projection", "o.k, now()", "o.k"},
		{"computed alias", "o.k + 0 as x", "x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := "select " + tc.projection + ", " + page + "order by " + tc.order + " limit 1 offset 2"
			checkSetPageBranches(t, ctx, sql, true, 2)
		})
	}
}

func TestScalarDistinctOnJoinedPage(t *testing.T) {
	for _, tc := range []struct {
		name, expr, predicate, page string
		prepare                     bool
	}{
		{"integer equality", "i.id+1", "i.id=o.id", "order by o.id limit 1 offset 1", false},
		{"prepared equality", "i.id+1", "i.id=o.id", "where o.id=? limit 1", true},
		{"enum range", "i.e+0", "i.id>=o.id", "where o.id=2 limit 1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newMySQLSpecialOrderMock()
			table := mock.ctxt.tables["enum_order_t"]
			table.TableType = catalog.SystemOrdinaryRel
			table.Cols[0].Typ.Id = int32(types.T_int32)
			query := "select (select distinct " + tc.expr + " from enum_order_t i where " + tc.predicate +
				") from enum_order_t o join enum_order_t a on a.id=o.id " + tc.page
			q := buildSetPageQuery(t, &mock.ctxt, query, tc.prepare)
			// Evaluate the scalar against the selected rows without replaying the outer join.
			require.Equal(t, 3, countReachableNodeType(q, plan.Node_TABLE_SCAN))
		})
	}
}

func TestScalarDistinctIntegerBounds(t *testing.T) {
	ctx := t.Context()
	enum := GetColExpr(plan.Type{Id: int32(types.T_enum), Enumvalues: "red,blue"}, 1, 0)
	cast := func(target types.T) *Expr {
		t.Helper()
		expr, err := makePlan2CastExpr(ctx, enum, plan.Type{Id: int32(target)})
		require.NoError(t, err)
		return expr
	}
	wide := cast(types.T_int64)
	require.True(t, scalarDistinctIntegerSafe(wide))
	require.False(t, scalarDistinctIntegerSafe(cast(types.T_int8)))
	require.Nil(t, integerSourceColumn(wide, true))

	// Even if a later subtraction would cancel it, the addition may overflow.
	maxInt := makePlan2Int64ConstExprWithType(math.MaxInt64)
	sum, err := BindFuncExprImplByPlanExpr(ctx, "+", []*Expr{wide, maxInt})
	require.NoError(t, err)
	diff, err := BindFuncExprImplByPlanExpr(ctx, "-", []*Expr{sum, maxInt})
	require.NoError(t, err)
	require.False(t, scalarDistinctIntegerSafe(diff))
}

func buildSetPageQuery(t *testing.T, ctx *MockCompilerContext, sql string, prepare bool) *plan.Query {
	t.Helper()
	stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	defer stmts[0].Free()
	p, err := BuildPlan(ctx, stmts[0], prepare)
	require.NoError(t, err)
	q := p.GetQuery()
	require.NotNil(t, q)
	return q
}

func checkSetPageBranches(t *testing.T, ctx *MockCompilerContext, sql string, prepare bool, wantOffset uint64) {
	t.Helper()
	q := buildSetPageQuery(t, ctx, sql, prepare)
	var unions []*plan.Node
	var findUnions func(int32)
	findUnions = func(id int32) {
		n := q.Nodes[id]
		if n.NodeType == plan.Node_UNION {
			unions = append(unions, n)
		}
		for _, child := range n.Children {
			findUnions(child)
		}
	}
	for _, root := range q.Steps {
		findUnions(root)
	}
	require.Len(t, unions, 1)
	require.Len(t, unions[0].Children, 2)
	var boundedOuter func(int32, bool) bool
	boundedOuter = func(id int32, bounded bool) bool {
		n := q.Nodes[id]
		if n.NodeType == plan.Node_SORT {
			limit, ok := getLiteralUint64(n.Limit)
			offset, _ := getLiteralUint64(n.Offset)
			bounded = bounded || ok && limit == 1 && offset == wantOffset
		}
		if n.NodeType == plan.Node_TABLE_SCAN && n.TableDef != nil && n.TableDef.Name == "page_outer" {
			return bounded
		}
		for _, child := range n.Children {
			if boundedOuter(child, bounded) {
				return true
			}
		}
		return false
	}
	for _, branch := range unions[0].Children {
		require.True(t, boundedOuter(branch, false), "each UNION branch must read only the selected outer page")
	}
}

func TestRepeatableCorrelatedSetPage(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*QueryBuilder, *plan.Node, *plan.Node) int32
		want bool
	}{
		{"primary key order", func(*QueryBuilder, *plan.Node, *plan.Node) int32 { return 1 }, true},
		{"descending offset", func(_ *QueryBuilder, _ *plan.Node, p *plan.Node) int32 {
			p.OrderBy[0].Flag = plan.OrderBySpec_DESC
			p.Offset = makePlan2Uint64ConstExprWithType(2)
			return 1
		}, true},
		{"previous scalar", func(b *QueryBuilder, _ *plan.Node, _ *plan.Node) int32 {
			b.qry.Nodes = append(b.qry.Nodes, &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_SINGLE, Children: []int32{1, 0}})
			return 2
		}, true},
		{"limited previous scalar", func(b *QueryBuilder, _ *plan.Node, _ *plan.Node) int32 {
			b.qry.Nodes = append(b.qry.Nodes, &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_SINGLE,
				Children: []int32{1, 0}, Limit: makePlan2Uint64ConstExprWithType(1)})
			return 2
		}, false},
		{"non-unique ordering", func(_ *QueryBuilder, _ *plan.Node, p *plan.Node) int32 {
			p.OrderBy[0].Expr.GetCol().ColPos = 1
			return 1
		}, false},
		{"primary key after non-unique column", func(_ *QueryBuilder, _ *plan.Node, p *plan.Node) int32 {
			p.OrderBy = append([]*plan.OrderBySpec{{Expr: GetColExpr(p.OrderBy[0].Expr.Typ, 1, 1)}}, p.OrderBy...)
			return 1
		}, false},
		{"primary key breaks every tie", func(_ *QueryBuilder, _ *plan.Node, p *plan.Node) int32 {
			p.OrderBy = append(p.OrderBy, &plan.OrderBySpec{Expr: GetColExpr(p.OrderBy[0].Expr.Typ, 1, 1)})
			return 1
		}, true},
		{"new page binding", func(_ *QueryBuilder, _ *plan.Node, p *plan.Node) int32 { p.BindingTags = []int32{2}; return 1 }, false},
		{"non-integer key", func(_ *QueryBuilder, s *plan.Node, p *plan.Node) int32 {
			s.TableDef.Cols[0].Typ.Id = int32(types.T_varchar)
			p.OrderBy[0].Expr.Typ.Id = int32(types.T_varchar)
			return 1
		}, false},
		{"mismatched order type", func(_ *QueryBuilder, _ *plan.Node, p *plan.Node) int32 {
			p.OrderBy[0].Expr.Typ.Id = int32(types.T_int32)
			return 1
		}, false},
		{"composite key", func(_ *QueryBuilder, s *plan.Node, _ *plan.Node) int32 {
			s.TableDef.Pkey.Names = append(s.TableDef.Pkey.Names, "value")
			return 1
		}, false},
		{"no primary key", func(_ *QueryBuilder, s *plan.Node, _ *plan.Node) int32 { s.TableDef.Pkey = nil; return 1 }, false},
		{"filtered scan", func(_ *QueryBuilder, s *plan.Node, _ *plan.Node) int32 { s.FilterList = []*Expr{constTrue}; return 1 }, false},
		{"unstable scan", func(_ *QueryBuilder, s *plan.Node, _ *plan.Node) int32 { s.NotCacheable = true; return 1 }, false},
		{"dynamic limit", func(_ *QueryBuilder, _ *plan.Node, p *plan.Node) int32 {
			p.Limit = &Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{}}}
			return 1
		}, false},
		{"dynamic offset", func(_ *QueryBuilder, _ *plan.Node, p *plan.Node) int32 {
			p.Offset = &Expr{Expr: &plan.Expr_P{P: &plan.ParamRef{}}}
			return 1
		}, false},
		{"empty page", func(_ *QueryBuilder, _ *plan.Node, p *plan.Node) int32 {
			p.Limit = makePlan2Uint64ConstExprWithType(0)
			return 1
		}, false},
		{"unbounded page", func(_ *QueryBuilder, _ *plan.Node, p *plan.Node) int32 {
			p.Limit = makePlan2Uint64ConstExprWithType(uint64(objectio.BlockMaxRows))
			return 1
		}, false},
		{"locking read", func(b *QueryBuilder, _ *plan.Node, _ *plan.Node) int32 { b.isForUpdate = true; return 1 }, false},
		{"update", func(b *QueryBuilder, _ *plan.Node, _ *plan.Node) int32 { b.qry.StmtType = plan.Query_UPDATE; return 1 }, false},
		{"calculate found rows", func(b *QueryBuilder, _ *plan.Node, _ *plan.Node) int32 { b.sqlCalcFoundRows = true; return 1 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
			typ := plan.Type{Id: int32(types.T_int64), NotNullable: true}
			scan := &plan.Node{NodeType: plan.Node_TABLE_SCAN, NodeId: 0, BindingTags: []int32{1}, TableDef: &plan.TableDef{
				TableType: catalog.SystemOrdinaryRel, Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				Cols: []*plan.ColDef{{Name: "id", Typ: typ}, {Name: "value", Typ: typ}}, Name2ColIndex: map[string]int32{"id": 0, "value": 1},
			}}
			page := &plan.Node{NodeType: plan.Node_SORT, NodeId: 1, Children: []int32{0},
				OrderBy: []*plan.OrderBySpec{{Expr: GetColExpr(typ, 1, 0)}}, Limit: makePlan2Uint64ConstExprWithType(1)}
			b.qry.Nodes = []*plan.Node{scan, page}
			root := tc.edit(b, scan, page)
			corr := &Expr{Typ: typ, Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 1, ColPos: 0, Depth: 1}}}
			require.Equal(t, tc.want, b.prepareCorrelatedSetPage(root, scan, b.paginationOuterIdentity(0), []*Expr{corr}, false) != nil)
		})
	}
}

func TestCorrelatedSetScanDomainRequiresRowPreservingJoins(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	scan := func(tag int32) *plan.Node {
		return &plan.Node{
			NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{tag},
			TableDef: &plan.TableDef{
				TableType:     catalog.SystemOrdinaryRel,
				Name2ColIndex: map[string]int32{catalog.Row_ID: 0},
				Cols:          []*plan.ColDef{{Name: catalog.Row_ID, Typ: plan.Type{Id: int32(types.T_Rowid)}}},
			},
		}
	}
	join := &plan.Node{NodeType: plan.Node_JOIN, Children: []int32{0, 1}}
	builder.qry.Nodes = []*plan.Node{scan(1), scan(2), join}
	builder.tag2NodeID[1], builder.tag2NodeID[2] = 0, 1
	for _, test := range []struct {
		name         string
		kind         plan.Node_JoinType
		tag          int32
		wantScan     bool
		wantIdentity bool
	}{
		{"inner filters left", plan.Node_INNER, 1, false, true},
		{"inner filters right", plan.Node_INNER, 2, false, true},
		{"semi filters left", plan.Node_SEMI, 1, false, false},
		{"anti filters left", plan.Node_ANTI, 1, false, false},
		{"left preserves left", plan.Node_LEFT, 1, true, true},
		{"left null extends right", plan.Node_LEFT, 2, false, false},
		{"right preserves right", plan.Node_RIGHT, 2, true, true},
		{"mark preserves left", plan.Node_MARK, 1, true, true},
		{"single preserves left", plan.Node_SINGLE, 1, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			join.JoinType = test.kind
			_, key, _, scanOnly := builder.correlatedSetScanDomain(2, test.tag)
			require.Equal(t, test.wantScan, scanOnly)
			require.Equal(t, test.wantIdentity, key != nil)
		})
	}
}

func TestCorrelatedSetGroupKeyMustSurviveScalarJoinRemoval(t *testing.T) {
	b := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	typ := plan.Type{Id: int32(types.T_int64)}
	key := GetColExpr(typ, 1, 0)
	table := &plan.TableDef{TableType: catalog.SystemOrdinaryRel, Cols: []*plan.ColDef{{Typ: typ}}}
	b.qry.Nodes = []*plan.Node{
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}, TableDef: table},
		{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{2}, TableDef: table},
		{NodeType: plan.Node_JOIN, JoinType: plan.Node_SINGLE, Children: []int32{0, 1}},
		{NodeType: plan.Node_AGG, Children: []int32{2}, BindingTags: []int32{3, 4}, GroupBy: []*Expr{key}},
	}
	columns := []*Expr{{Typ: typ, Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 3, Depth: 1}}}}
	require.True(t, b.correlatedSetValueDomainInputSafe(3, columns, aggregateSetDomain, nil))
	key.GetCol().RelPos = 2
	require.False(t, b.correlatedSetValueDomainInputSafe(3, columns, aggregateSetDomain, nil))
}

func TestCorrelatedSetDomainSemiJoinRequiresOneInput(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	left := &plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}}
	right := &plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{2}}
	join := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}}
	filter := &plan.Node{NodeType: plan.Node_FILTER, Children: []int32{2}, FilterList: []*Expr{constTrue}}
	builder.qry.Nodes = []*plan.Node{left, right, join, filter}
	column := func(tag int32) *Expr {
		return &Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: tag, Depth: 1}}}
	}
	for _, test := range []struct {
		name       string
		columns    []*Expr
		want, swap bool
	}{
		{"left", []*Expr{column(1)}, true, false},
		{"right", []*Expr{column(2)}, true, true},
		{"both", []*Expr{column(1), column(2)}, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			id, swap, filters, ok := builder.correlatedSetDomainSemiJoin(3, test.columns, nil)
			require.Equal(t, test.want, ok)
			if ok {
				require.Equal(t, int32(2), id)
				require.Equal(t, test.swap, swap)
				require.Equal(t, []*Expr{constTrue}, filters)
			}
		})
	}
	join.JoinType = plan.Node_LEFT
	_, _, _, ok := builder.correlatedSetDomainSemiJoin(3, []*Expr{column(1)}, nil)
	require.False(t, ok)
}

func TestCorrelatedSetDomainSemiJoinRespectsPublicationBoundary(t *testing.T) {
	for _, tc := range []struct {
		name        string
		publication bool
		coalesce    bool
		wantSemi    bool
	}{
		{name: "ordinary coalesce", coalesce: true, wantSemi: true},
		{name: "publication coalesce", publication: true, coalesce: true},
		{name: "publication total predicate", publication: true, wantSemi: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, builder, leftCol, rightCol, _ := setupLeftJoinBase(t)
			joinID := int32(2)
			join := builder.qry.Nodes[joinID]
			join.ProjectList = nil
			leftTag := leftCol.GetCol().RelPos
			if tc.publication {
				leftTag = builder.genNewBindTag()
				left := &plan.Node{
					NodeType: plan.Node_PROJECT, Children: []int32{join.Children[0]},
					BindingTags: []int32{leftTag}, ProjectList: []*Expr{leftCol},
				}
				join.Children[0] = int32(len(builder.qry.Nodes))
				builder.qry.Nodes = append(builder.qry.Nodes, left)
				builder.queryPublicationBoundaries = map[int32]queryPublicationBoundary{leftTag: {total: true}}
			}
			operand := DeepCopyExpr(rightCol)
			zero := makePlan2Int64ConstExprWithType(0)
			if tc.coalesce {
				var err error
				operand, err = BindFuncExprImplByPlanExpr(ctx.GetContext(), "coalesce", []*Expr{operand, zero})
				require.NoError(t, err)
			}
			filter, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), ">", []*Expr{operand, zero})
			require.NoError(t, err)
			require.Equal(t, !tc.coalesce, queryPublicationExprIsTotal(filter))
			root := int32(len(builder.qry.Nodes))
			builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
				NodeType: plan.Node_FILTER, Children: []int32{joinID}, FilterList: []*Expr{filter},
			})
			column := &Expr{Typ: leftCol.Typ,
				Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: leftTag, Depth: 1}}}

			id, swap, filters, ok := builder.correlatedSetDomainSemiJoin(root, []*Expr{column}, nil)
			require.Equal(t, tc.wantSemi, ok)
			if ok {
				require.Equal(t, joinID, id)
				require.False(t, swap)
				require.Equal(t, []*Expr{filter}, filters)
			}
		})
	}
}

func TestCorrelatedSetInputCopyRetainsPublicationBoundary(t *testing.T) {
	ctx := newQueryPublicationOptimizerContext(t, "select id, amount from terms where amount > 2")
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	bindCtx := NewBindContext(builder, nil)
	source, err := builder.bindQueryPublication(ctx.meta, bindCtx, nil, "export")
	require.NoError(t, err)
	project := builder.qry.Nodes[source]
	require.Equal(t, plan.Node_PROJECT, project.NodeType)
	oldTag := project.BindingTags[0]
	boundary, found := builder.queryPublicationBoundary(project)
	require.True(t, found)
	require.True(t, boundary.total)
	keys := []*Expr{{Typ: project.ProjectList[0].Typ,
		Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: oldTag, Depth: 1}}}}
	require.True(t, builder.correlatedSetValueDomainSafe(source, keys))

	tags := make(map[int32]int32)
	copyID := builder.copyCorrelatedSetInput(source, bindCtx, tags)
	copy := builder.qry.Nodes[copyID]
	newTag := copy.BindingTags[0]
	require.NotEqual(t, oldTag, newTag)
	require.Equal(t, newTag, tags[oldTag])
	require.True(t, builder.queryPublicationBoundaryBelow(copyID))
	copiedBoundary, found := builder.queryPublicationBoundary(copy)
	require.True(t, found)
	require.Equal(t, boundary, copiedBoundary)
	for id := copyID; ; id = builder.qry.Nodes[id].Children[0] {
		node := builder.qry.Nodes[id]
		if node.NodeType == plan.Node_TABLE_SCAN {
			require.Equal(t, uint32(1), node.QueryPublicationRef)
			break
		}
		require.Len(t, node.Children, 1)
	}
}

func TestCorrelatedSetValueDomainRejectsSharedInputs(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, false)
	scan := func(tag int32) *plan.Node {
		return &plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{tag},
			TableDef: &plan.TableDef{TableType: catalog.SystemOrdinaryRel}}
	}
	left, right := scan(1), scan(2)
	join := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}}
	builder.qry.Nodes = []*plan.Node{left, right, join}
	column := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 1, Depth: 1}}}
	require.True(t, builder.correlatedSetValueDomainSafe(2, []*Expr{column}))
	join.Children[1] = 0
	require.False(t, builder.correlatedSetValueDomainSafe(2, []*Expr{column}))
	join.Children[1] = 1
	right.BindingTags[0] = 1
	require.False(t, builder.correlatedSetValueDomainSafe(2, []*Expr{column}))
	join.Children[1] = 2
	require.False(t, builder.correlatedSetValueDomainSafe(2, []*Expr{column}))
}

func TestCorrelatedSetIntegerBoundsFromFilters(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_int32)}
	column := func(tag int32) *Expr { return GetColExpr(typ, tag, 0) }
	correlated := func(tag int32) *Expr {
		return &Expr{Typ: typ, Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: tag, Depth: 1}}}
	}
	compare := func(op string, left, right *Expr) *Expr {
		return &Expr{Typ: plan.Type{Id: int32(types.T_bool)}, Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: op}, Args: []*Expr{left, right},
		}}}
	}
	literal := func(n int64) *Expr { return makePlan2Int64ConstExprWithType(n) }
	sum := &Expr{Typ: typ, Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "+", Obj: function.EncodeOverloadID(int32(function.PLUS), 0)},
		Args: []*Expr{correlated(1), correlated(2)},
	}}}
	predicate := compare("<", column(3), sum)
	require.False(t, correlatedSetExpressionSafe(predicate))

	filters := []*Expr{
		compare(">=", column(1), literal(-5)), compare("<=", column(1), literal(5)),
		compare("<", literal(-3), column(2)), compare("<", column(2), literal(3)),
	}
	ranges := integerRangesFromFilters(filters)
	require.Equal(t, int64(-5), ranges[[2]int32{1, 0}].min.Int64())
	require.Equal(t, int64(5), ranges[[2]int32{1, 0}].max.Int64())
	require.Equal(t, int64(-2), ranges[[2]int32{2, 0}].min.Int64())
	require.Equal(t, int64(2), ranges[[2]int32{2, 0}].max.Int64())
	require.True(t, correlatedSetExpressionSafeWithColumns(predicate, ranges))

	// An OR is not a bound, and a boundary value that can overflow is unsafe.
	or := compare("or", compare("=", column(1), literal(1)), compare("=", column(1), literal(2)))
	require.Empty(t, integerRangesFromFilters([]*Expr{or}))
	narrowType := plan.Type{Id: int32(types.T_int8)}
	narrow := &Expr{Typ: narrowType, Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "cast", Obj: function.EncodeOverloadID(int32(function.CAST), 0)},
		Args: []*Expr{column(1), {Typ: narrowType, Expr: &plan.Expr_T{T: &plan.TargetType{}}}},
	}}}
	require.Empty(t, integerRangesFromFilters([]*Expr{compare("=", narrow, literal(1))}))
	require.Empty(t, integerRangesFromFilters([]*Expr{compare("<=>", column(1), makePlan2NullConstExprWithType())}))
	overflow := integerRangesFromFilters([]*Expr{
		compare("=", column(1), literal(2147483647)), compare("=", column(2), literal(1)),
	})
	require.False(t, correlatedSetExpressionSafeWithColumns(predicate, overflow))
	require.False(t, correlatedSetExpressionSafeWithColumns(predicate, integerRangesFromFilters(filters[:2])))
}
