// Copyright 2022 Matrix Origin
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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
)

func TestSetParentRejectsJoinGraphCycle(t *testing.T) {
	vertices := makeJoinVertices(3)
	setParent(0, 1, vertices)
	setParent(1, 2, vertices)

	setParent(2, 0, vertices)

	require.Equal(t, int32(-1), vertices[2].parent)
	require.False(t, vertices[0].children[2])
	require.True(t, findParent(0, 2, vertices))
	require.False(t, findParent(2, 0, vertices))
}

func TestJoinGraphWalksTerminateOnExistingCycle(t *testing.T) {
	vertices := makeJoinVertices(3)
	vertices[0].parent = 1
	vertices[1].parent = 2
	vertices[2].parent = 1
	vertices[1].children[2] = true
	vertices[2].children[1] = true

	require.False(t, findParent(0, 0, vertices))
	require.False(t, findSelectivityInChildren(1, vertices))
}

func TestJoinGraphWalksIgnoreInvalidVertexIDs(t *testing.T) {
	vertices := makeJoinVertices(2)
	vertices[0].parent = 3
	vertices[0].children[3] = true

	require.False(t, findParent(0, 1, vertices))
	require.False(t, findSelectivityInChildren(0, vertices))
}

func TestDimensionOrderingUsesParentKeyActiveDomain(t *testing.T) {
	dateDimension := &joinVertex{
		node: &plan.Node{Stats: &plan.Stats{
			Selectivity: 365.0 / 73049.0, Outcnt: 365,
		}},
		selectivityOnParent: 365.0 / 1827.0,
	}
	itemDimension := &joinVertex{
		node: &plan.Node{Stats: &plan.Stats{
			Selectivity: 15406.0 / 300000.0, Outcnt: 15406,
		}},
		selectivityOnParent: 15406.0 / 300000.0,
	}

	// Raw dimension selectivity incorrectly prefers the date table because its
	// catalog covers about 200 years. Relative to the fact table's five-year
	// key domain, the item predicate is the more selective join.
	require.Less(t, dateDimension.node.Stats.Selectivity, itemDimension.node.Stats.Selectivity)
	require.Greater(t, compareJoinVertexStats(dateDimension, itemDimension), 0)

	dateDimension.selectivityOnParent = -1
	itemDimension.selectivityOnParent = -1
	require.Less(t, compareJoinVertexStats(dateDimension, itemDimension), 0,
		"missing parent-key NDV must retain the existing ordering fallback")
}

func TestSetSelectivityOnParentUsesActiveJoinKeyDomain(t *testing.T) {
	statsCache := NewStatsCache()
	stats := NewStatsInfo()
	stats.TableCnt = 2_880_000_000
	stats.NdvMap["sold_date_sk"] = 1827
	statsCache.Set(1, stats)
	builder := NewQueryBuilder(plan.Query_SELECT, &statsCacheCompilerContext{
		MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
		statsCache:          statsCache,
	}, false, false)
	parentTable := &plan.TableDef{
		TblId: 1,
		Cols:  []*plan.ColDef{{Name: "sold_date_sk"}},
	}
	vertices := makeJoinVertices(2)
	vertices[0].node.NodeId = 0
	vertices[0].node.BindingTags = []int32{0}
	vertices[0].node.Stats.Outcnt = 91
	vertices[1].node.NodeId = 1
	vertices[1].node.BindingTags = []int32{1}
	vertices[1].node.Stats.Outcnt = 2_880_000_000
	setParent(0, 1, vertices)

	childTable := &plan.TableDef{TblId: 2, Cols: []*plan.ColDef{{Name: "dimension_key"}}}
	childStats := NewStatsInfo()
	childStats.TableCnt = 73_049
	childStats.NdvMap["dimension_key"] = 73_049
	statsCache.Set(2, childStats)
	builder.tag2Table[0] = childTable
	builder.tag2Table[1] = parentTable
	builder.qry.Nodes = []*plan.Node{vertices[0].node, vertices[1].node}

	builder.setSelectivityOnParent(
		0, 1, []int32{0}, []int32{0}, childTable, parentTable, vertices)
	require.InDelta(t, 91.0/1827.0, vertices[0].selectivityOnParent, 1e-12)

	stats.NdvMap["sold_date_sk"] = 100_000
	childStats.NdvMap["dimension_key"] = 1000
	vertices[0].node.Stats.Outcnt = 100
	setParent(0, 1, vertices)
	builder.setSelectivityOnParent(
		0, 1, []int32{0}, []int32{0}, childTable, parentTable, vertices)
	require.InDelta(t, 0.1, vertices[0].selectivityOnParent, 1e-12,
		"the active domain cannot exceed the dimension key domain")

	delete(stats.NdvMap, "sold_date_sk")
	setParent(0, 1, vertices)
	builder.setSelectivityOnParent(
		0, 1, []int32{0}, []int32{0}, childTable, parentTable, vertices)
	require.Equal(t, float64(-1), vertices[0].selectivityOnParent)
}

func TestJoinGraphOrdersDimensionsByFactKeyActiveDomain(t *testing.T) {
	statsCache := NewStatsCache()
	for tableID, stats := range map[uint64]*statsinfo.StatsInfo{
		1: {TableCnt: 2_880_000_000, NdvMap: map[string]float64{
			"ss_item_sk": 289_000, "ss_sold_date_sk": 1823,
		}},
		2: {TableCnt: 300_000, NdvMap: map[string]float64{"i_item_sk": 300_000}},
		3: {TableCnt: 73_049, NdvMap: map[string]float64{"d_date_sk": 73_049}},
	} {
		statsCache.Set(tableID, stats)
	}
	ctx := &statsCacheCompilerContext{
		MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
		statsCache:          statsCache,
	}
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	factTable := &plan.TableDef{TblId: 1, Cols: []*plan.ColDef{
		{Name: "ss_item_sk"}, {Name: "ss_sold_date_sk"},
	}}
	itemTable := &plan.TableDef{TblId: 2, Cols: []*plan.ColDef{{Name: "i_item_sk"}}}
	dateTable := &plan.TableDef{TblId: 3, Cols: []*plan.ColDef{{Name: "d_date_sk"}}}
	builder.tag2Table[0] = factTable
	builder.tag2Table[1] = itemTable
	builder.tag2Table[2] = dateTable
	builder.qry.Nodes = []*plan.Node{
		{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{0}, TableDef: factTable,
			Stats: &plan.Stats{Cost: 2_880_000_000, Outcnt: 2_880_000_000, Selectivity: 1}},
		{NodeId: 1, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}, TableDef: itemTable,
			Stats: &plan.Stats{Cost: 300_000, Outcnt: 3282, Selectivity: 0.0109}},
		{NodeId: 2, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{2}, TableDef: dateTable,
			Stats: &plan.Stats{Cost: 73_049, Outcnt: 365, Selectivity: 0.005}},
	}
	joinCondition := func(leftTag, leftCol, rightTag, rightCol int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "="},
			Args: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: leftTag, ColPos: leftCol}}},
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rightTag, ColPos: rightCol}}},
			},
		}}}
	}

	vertices := builder.getJoinGraph(builder.qry.Nodes, []*plan.Expr{
		joinCondition(0, 0, 1, 0),
		joinCondition(0, 1, 2, 0),
	})
	require.Equal(t, int32(0), vertices[1].parent)
	require.Equal(t, int32(0), vertices[2].parent)
	require.InDelta(t, 3282.0/289_000.0, vertices[1].selectivityOnParent, 1e-12)
	require.InDelta(t, 365.0/1823.0, vertices[2].selectivityOnParent, 1e-12)

	builder.buildSubJoinTree(vertices, 0, nil)
	require.Equal(t, []int32{0, 1}, builder.qry.Nodes[3].Children,
		"the item restriction must be applied before the one-year date restriction")
}

func TestSemiJoinPushdownUsesFactKeyActiveDomain(t *testing.T) {
	statsCache := NewStatsCache()
	for tableID, stats := range map[uint64]*statsinfo.StatsInfo{
		1: {TableCnt: 2_880_000_000, NdvMap: map[string]float64{
			"ss_item_sk": 289_000, "ss_sold_date_sk": 1823,
		}},
		2: {TableCnt: 300_000, NdvMap: map[string]float64{"i_item_sk": 300_000}},
		3: {TableCnt: 73_049, NdvMap: map[string]float64{"d_date_sk": 73_049}},
	} {
		statsCache.Set(tableID, stats)
	}
	ctx := &statsCacheCompilerContext{
		MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
		statsCache:          statsCache,
	}
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	factTable := &plan.TableDef{TblId: 1, Cols: []*plan.ColDef{
		{Name: "ss_item_sk"}, {Name: "ss_sold_date_sk"},
	}}
	itemTable := &plan.TableDef{TblId: 2, Cols: []*plan.ColDef{{Name: "i_item_sk"}}}
	dateTable := &plan.TableDef{TblId: 3, Cols: []*plan.ColDef{{Name: "d_date_sk"}}}
	builder.tag2Table[0] = factTable
	builder.tag2Table[1] = itemTable
	builder.tag2Table[2] = dateTable
	joinCondition := func(leftTag, leftCol, rightTag, rightCol int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "="},
			Args: []*plan.Expr{
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: leftTag, ColPos: leftCol}}},
				{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rightTag, ColPos: rightCol}}},
			},
		}}}
	}
	builder.qry.Nodes = []*plan.Node{
		{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{0}, TableDef: factTable,
			Stats: &plan.Stats{Outcnt: 2_880_000_000, Selectivity: 1}},
		{NodeId: 1, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1}, TableDef: itemTable,
			Stats: &plan.Stats{Outcnt: 300, Selectivity: 0.001}},
		{NodeId: 2, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{2}, TableDef: dateTable,
			Stats: &plan.Stats{Outcnt: 91, Selectivity: 0.0012}},
		{NodeId: 3, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 2},
			OnList: []*plan.Expr{joinCondition(0, 1, 2, 0)},
			Stats:  &plan.Stats{Outcnt: 143_000_000, Selectivity: 0.0012}},
		{NodeId: 4, NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI, Children: []int32{3, 1},
			OnList: []*plan.Expr{joinCondition(0, 0, 1, 0)},
			Stats:  &plan.Stats{Outcnt: 143_000, Selectivity: 0.001}},
	}
	activeSelectivity, ok := builder.getJoinActiveDomainSelectivity(4)
	require.True(t, ok)
	require.InDelta(t, 300.0/289_000.0, activeSelectivity, 1e-12)
	builder.qry.Nodes[4].JoinType = plan.Node_ANTI
	activeSelectivity, ok = builder.getJoinActiveDomainSelectivity(4)
	require.True(t, ok)
	require.InDelta(t, 1-300.0/289_000.0, activeSelectivity, 1e-12,
		"ANTI selectivity is the complement of the matching key fraction")
	// An unfiltered but smaller build key domain cannot cover every probe
	// key. Using min(probeNDV, buildNDV) would incorrectly estimate zero output.
	statsCache.Set(2, &statsinfo.StatsInfo{TableCnt: 100, NdvMap: map[string]float64{"i_item_sk": 100}})
	builder.qry.Nodes[1].Stats.Outcnt = 100
	activeSelectivity, ok = builder.getJoinActiveDomainSelectivity(4)
	require.True(t, ok)
	require.InDelta(t, 1-100.0/289_000.0, activeSelectivity, 1e-12)
	statsCache.Set(2, &statsinfo.StatsInfo{TableCnt: 300_000, NdvMap: map[string]float64{"i_item_sk": 300_000}})
	builder.qry.Nodes[1].Stats.Outcnt = 300
	builder.qry.Nodes[4].JoinType = plan.Node_LEFT
	_, ok = builder.getJoinActiveDomainSelectivity(4)
	require.False(t, ok, "unsupported join semantics must retain the existing fallback")
	builder.qry.Nodes[4].JoinType = plan.Node_SEMI

	root := builder.pushdownSemiAntiJoins(4)
	require.Equal(t, int32(3), root)
	require.Equal(t, []int32{4, 2}, builder.qry.Nodes[3].Children)
	require.Equal(t, []int32{0, 1}, builder.qry.Nodes[4].Children)
}

func TestBoundPlanOrdersDimensionsByFactKeyActiveDomain(t *testing.T) {
	mock := NewEmptyCompilerContext(newPlanTestProcess(t))
	mock.dbs = map[string]bool{"tpch": true}
	registerTable := func(tableID uint64, name string, columns ...string) *plan.TableDef {
		defs := make([]*plan.ColDef, len(columns))
		for i, column := range columns {
			defs[i] = &plan.ColDef{Name: column, Typ: plan.Type{Id: int32(types.T_int32)}}
		}
		table := &plan.TableDef{
			TblId: tableID, Name: name, TableType: catalog.SystemOrdinaryRel, Cols: defs,
			Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
		}
		mock.tables[name] = table
		mock.objects[name] = &plan.ObjectRef{Obj: int64(tableID), ObjName: name, SchemaName: "tpch"}
		return table
	}
	fact := registerTable(1001, "active_fact", "f_item_sk", "f_date_sk")
	item := registerTable(1002, "active_item", "i_item_sk", "i_filter")
	date := registerTable(1003, "active_date", "d_date_sk", "d_filter")

	statsCache := NewStatsCache()
	for tableID, stats := range map[uint64]*statsinfo.StatsInfo{
		fact.TblId: {TableName: fact.Name, TableCnt: 2_880_000_000, NdvMap: map[string]float64{
			"f_item_sk": 289_000, "f_date_sk": 1823,
		}},
		item.TblId: {TableName: item.Name, TableCnt: 300_000, NdvMap: map[string]float64{
			"i_item_sk": 300_000, "i_filter": 100,
		}},
		date.TblId: {TableName: date.Name, TableCnt: 73_049, NdvMap: map[string]float64{
			"d_date_sk": 73_049, "d_filter": 200,
		}},
	} {
		statsCache.Set(tableID, stats)
	}
	ctx := &fixedStatsCompilerContext{statsCacheCompilerContext: &statsCacheCompilerContext{
		MockCompilerContext: mock, statsCache: statsCache,
	}}
	stmts, err := mysql.Parse(ctx.GetContext(), `
		select count(*)
		from active_fact, active_item, active_date
		where f_item_sk = i_item_sk and f_date_sk = d_date_sk
		  and i_filter = 1 and d_filter = 1`, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	defer stmts[0].Free()
	built, err := BuildPlan(ctx, stmts[0], false, nil)
	require.NoError(t, err)

	var firstDimension string
	var scanTables func(int32) []string
	scanTables = func(nodeID int32) []string {
		node := built.GetQuery().Nodes[nodeID]
		if node.NodeType == plan.Node_TABLE_SCAN {
			return []string{node.TableDef.Name}
		}
		var tables []string
		for _, child := range node.Children {
			tables = append(tables, scanTables(child)...)
		}
		if node.NodeType == plan.Node_JOIN && len(tables) == 2 {
			if tables[0] == fact.Name {
				firstDimension = tables[1]
			} else if tables[1] == fact.Name {
				firstDimension = tables[0]
			}
		}
		return tables
	}
	for _, step := range built.GetQuery().Steps {
		scanTables(step)
	}
	require.Equal(t, item.Name, firstDimension)
}

// Scans of one table have the same statistics. Their order must not depend on
// the iteration order of a map, or a query gets another plan from time to time.
func TestEqualDimensionsAlwaysGetTheSamePlan(t *testing.T) {
	for name, sql := range map[string]string{
		"one fact table": `select count(*) from lineitem, part p1, part p2, part p3
			where l_partkey = p1.p_partkey and l_suppkey = p2.p_partkey and l_linenumber = p3.p_partkey`,
		"a cycle of self joins": `select count(*) from nation n1, nation n2, nation n3,
			customer c1, customer c2, customer c3, orders o1, orders o2, orders o3
			where n1.n_regionkey = n2.n_regionkey and n1.n_regionkey = n3.n_regionkey
			and c1.c_nationkey = n1.n_nationkey and c2.c_nationkey = n2.n_nationkey and c3.c_nationkey = n3.n_nationkey
			and o1.o_custkey = c1.c_custkey and o1.o_shippriority = c2.c_custkey
			and o2.o_custkey = c2.c_custkey and o2.o_shippriority = c3.c_custkey
			and o3.o_custkey = c3.c_custkey and o3.o_shippriority = c1.c_custkey`,
	} {
		t.Run(name, func(t *testing.T) {
			plans := map[string]int{}
			for range 50 {
				logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
				require.NoError(t, err)
				plans[logicPlan.GetQuery().String()]++
			}
			require.Len(t, plans, 1, "different plans of 50")
		})
	}
}

func makeJoinVertices(n int) []*joinVertex {
	vertices := make([]*joinVertex, n)
	for i := range vertices {
		vertices[i] = &joinVertex{
			node: &plan.Node{
				Stats: &plan.Stats{
					Selectivity: 1,
					Outcnt:      1,
				},
			},
			children:            make(map[int32]bool),
			parent:              -1,
			selectivityOnParent: -1,
		}
	}
	return vertices
}

func TestOrderedJoinInstallsOnlyAvailableCrossingPredicates(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	typ := plan.Type{Id: int32(types.T_int64)}
	for i := int32(0); i < 3; i++ {
		builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{NodeId: i, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{i + 1}, Stats: &plan.Stats{Outcnt: 10, Cost: 10, Selectivity: 1}})
	}
	bind := func(name string, args ...*plan.Expr) *plan.Expr {
		e, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), name, args)
		require.NoError(t, err)
		return e
	}
	a, b, c := GetColExpr(typ, 1, 0), GetColExpr(typ, 2, 0), GetColExpr(typ, 3, 0)
	first := bind("=", a, b)
	composite := bind("=", GetColExpr(typ, 1, 1), GetColExpr(typ, 2, 1))
	nonEqui := bind("<", a, b)
	three := bind("=", bind("+", a, b), c)
	leafOnly := bind("=", a, MakePlan2Int64ConstExprWithType(1))
	pending := []*plan.Expr{three, first, leafOnly, composite, nonEqui}
	ab, pending := builder.appendOrderedJoin([]int32{0, 1}, pending)
	require.Equal(t, []*plan.Expr{first, composite, nonEqui}, builder.qry.Nodes[ab].OnList)
	require.Equal(t, []*plan.Expr{three, leafOnly}, pending)
	abc, pending := builder.appendOrderedJoin([]int32{ab, 2}, pending)
	require.Equal(t, []*plan.Expr{three}, builder.qry.Nodes[abc].OnList)
	require.Equal(t, []*plan.Expr{leafOnly}, pending)
	require.Equal(t, []*plan.Expr{first, composite, nonEqui}, builder.qry.Nodes[ab].OnList, "pending slice compaction must not overwrite transferred predicates")
	// A connected three-way predicate cannot constrain the initial two inputs.
	cross, remaining := builder.appendOrderedJoin([]int32{0, 1}, []*plan.Expr{three})
	require.Empty(t, builder.qry.Nodes[cross].OnList)
	require.Equal(t, float64(100), builder.qry.Nodes[cross].Stats.Outcnt)
	require.Equal(t, []*plan.Expr{three}, remaining)
}

func TestJoinOrderPrefersAvailablePredicates(t *testing.T) {
	for _, tc := range []struct {
		name     string
		star     bool
		triangle bool
		threeWay bool
		volatile bool
		products int
		first    []int32
	}{
		{"available binary before incomplete hyperedge", true, false, true, false, 0, []int32{1, 2}},
		{"all binary choices preserve cost order", true, true, true, false, 0, []int32{2, 3}},
		{"volatile predicate cannot constrain join", true, false, false, true, 0, []int32{1, 2}},
		{"unavoidable three-way product", false, false, true, false, 1, []int32{2, 3}},
		{"disconnected inputs", false, false, false, false, 2, []int32{2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
			builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
			for i, rows := range []float64{1000, 10, 20} {
				builder.qry.Nodes = append(builder.qry.Nodes, &plan.Node{
					NodeId: int32(i), NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{int32(i + 1)},
					Stats: &plan.Stats{Outcnt: rows, Cost: rows, Selectivity: 1},
				})
			}
			bind := func(name string, args ...*plan.Expr) *plan.Expr {
				expr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), name, args)
				require.NoError(t, err)
				return expr
			}
			typ := plan.Type{Id: int32(types.T_int64)}
			a, b, c := GetColExpr(typ, 1, 0), GetColExpr(typ, 2, 0), GetColExpr(typ, 3, 0)
			var conds []*plan.Expr
			if tc.star {
				// Theta edges avoid the separate PK/FK dimension-ordering path.
				conds = append(conds, bind(">", a, b), bind(">", a, c))
			}
			if tc.triangle {
				conds = append(conds, bind(">", b, c))
			}
			if tc.threeWay {
				conds = append(conds, bind("=", a, bind("+", b, c)))
			}
			if tc.volatile {
				conds = append(conds, bind(">", bind("+", b, bind("rand")), c))
			}
			ab := builder.appendNode(&plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{0, 1}}, nil)
			root := builder.appendNode(&plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{ab, 2}, OnList: conds}, nil)
			root = builder.determineJoinOrder(root)
			products := 0
			var first []int32
			var walk func(int32)
			walk = func(id int32) {
				node := builder.qry.Nodes[id]
				for _, child := range node.Children {
					walk(child)
				}
				if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_INNER {
					if len(node.OnList) == 0 {
						products++
					}
					if first == nil {
						first = builder.enumerateTags(id)
					}
				}
			}
			walk(root)
			require.Equal(t, tc.products, products)
			require.ElementsMatch(t, tc.first, first)
		})
	}
}

func TestJoinHyperedgeCollectsOnlyKnownInputs(t *testing.T) {
	col := func(tag int32) *plan.Expr { return GetColExpr(plan.Type{Id: int32(types.T_int64)}, tag, 0) }
	for _, tc := range []struct {
		name string
		expr *plan.Expr
		want map[int32]bool
	}{
		{"unknown tag is not leaf zero", col(99), map[int32]bool{}},
		{"list dependencies", &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{col(2), col(3), col(99)}}}}, map[int32]bool{1: true, 2: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := make(map[int32]bool)
			getHyperEdgeFromExpr(tc.expr, map[int32]int32{1: 0, 2: 1, 3: 2}, got)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestHasColExprRequiresCompleteInputOwnership(t *testing.T) {
	col := func(rel int32) *plan.Expr { return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel}}} }
	fn := func(args ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{}, Args: args}}}
	}
	literal := makePlan2StringConstExprWithType("change", false)
	for _, tc := range []struct {
		name string
		expr *plan.Expr
		want int32
	}{
		{"left", fn(col(0), literal, col(0)), 0},
		{"right", fn(literal, col(1)), 1},
		{"mixed middle", fn(col(0), col(1), col(0)), -1},
		{"mixed first", fn(col(1), col(0), col(0)), -1},
		{"mixed last", fn(col(0), col(0), col(1)), -1},
		{"nested conflict", fn(fn(col(0), col(1)), col(0)), -1},
		{"mixed list", fn(&plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{col(0), col(1)}}}}, col(0)), -1},
		{"constant", literal, -1},
		{"unknown input", fn(col(0), col(2)), -1},
		{"correlated", fn(col(0), &plan.Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: 0}}}), -1},
		{"subquery", fn(col(0), &plan.Expr{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{}}}), -1},
		{"nil child", fn(col(0), nil), -1},
		{"missing function", &plan.Expr{Expr: &plan.Expr_F{}}, -1},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, HasColExpr(tc.expr, -1)) })
	}
	require.Equal(t, int32(1), HasColExpr(literal, 1))
	require.Equal(t, int32(-1), HasColExpr(col(0), 1))
}

func TestEquiJoinConditionChecksAllOperands(t *testing.T) {
	col := func(rel int32) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel}}}
	}
	bind := func(name string, args ...*plan.Expr) *plan.Expr {
		expr, err := BindFuncExprImplByPlanExpr(context.Background(), name, args)
		require.NoError(t, err)
		return expr
	}
	key := bind("=", col(1), col(0))
	require.True(t, IsEquiJoinCondition(key))
	require.Equal(t, int32(0), key.GetF().Args[0].GetCol().RelPos)
	require.Equal(t, int32(1), key.GetF().Args[1].GetCol().RelPos)
	mixed := bind("=", bind("+", col(0), col(1)), col(1))
	require.False(t, IsEquiJoinCondition(mixed))
	require.False(t, isRowCountOnlyInnerEquiJoin(&plan.Node{JoinType: plan.Node_INNER, OnList: []*plan.Expr{key, mixed}}))
	require.True(t, isRowCountOnlyInnerEquiJoin(&plan.Node{JoinType: plan.Node_INNER, OnList: []*plan.Expr{key}}))
	require.False(t, IsEquiJoinCondition(bind("=", col(0), col(0))))
	require.False(t, IsEquiJoinCondition(bind("=", col(0), makePlan2Int64ConstExprWithType(1))))
}

// A flattened scalar subquery joins on `col = f(subquery result)`. The one-row
// input must still become a dimension of the table it filters.
func TestJoinGraphOneRowExpressionDimension(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	builder.qry.Nodes = []*plan.Node{
		{NodeId: 0, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{0},
			Stats: &plan.Stats{Cost: 29_000_000, Outcnt: 29_000_000, Selectivity: 1}},
		{NodeId: 1, NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{1},
			Stats: &plan.Stats{Cost: 600_000, Outcnt: 600_000, Selectivity: 1}},
		{NodeId: 2, NodeType: plan.Node_AGG, BindingTags: []int32{2, 3},
			Stats: &plan.Stats{Cost: 1000, Outcnt: 1, Selectivity: 1}},
	}
	col := func(tag, pos int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: pos}}}
	}
	lit := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 5}}}}
	fn := func(name string, args ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: name}, Args: args}}}
	}
	scalar := fn("coalesce", col(3, 0), lit)

	for name, cond := range map[string]*plan.Expr{
		"column = f(one row)": fn("=", col(0, 0), scalar),
		"f(one row) = column": fn("=", scalar, col(0, 0)),
	} {
		t.Run(name, func(t *testing.T) {
			vertices := builder.getJoinGraph(builder.qry.Nodes, []*plan.Expr{cond})
			require.Equal(t, int32(0), vertices[2].parent)
			require.True(t, vertices[0].children[2])
		})
	}

	for name, cond := range map[string]*plan.Expr{
		"both inputs on one side": fn("=", col(0, 0), fn("+", col(1, 0), col(3, 0))),
		"no one-row input":        fn("=", col(0, 0), fn("abs", col(1, 0))),
		"not an equality":         fn("<", col(0, 0), scalar),
		"unknown input":           fn("=", col(0, 0), fn("coalesce", col(9, 0), lit)),
		"constant only":           fn("=", col(0, 0), lit),
	} {
		t.Run(name, func(t *testing.T) {
			vertices := builder.getJoinGraph(builder.qry.Nodes, []*plan.Expr{cond})
			for _, vertex := range vertices {
				require.Equal(t, int32(-1), vertex.parent)
			}
		})
	}
}

// The scalar subquery's single row must reach orders before orders is joined
// with customer, so the primary key lookup filters orders first.
func TestBoundPlanJoinsScalarSubqueryExpressionFirst(t *testing.T) {
	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		select o_orderkey, c_name from orders, customer
		where o_custkey = c_custkey
		  and o_orderkey = (select coalesce(min(l_orderkey), 5) from lineitem where l_partkey = 3)`)
	require.NoError(t, err)
	nodes := logicPlan.GetQuery().Nodes
	isOrdersScan := func(id int32) bool {
		return nodes[id].NodeType == plan.Node_TABLE_SCAN && nodes[id].TableDef.Name == "orders"
	}
	found := false
	// Walk the plan, not qry.Nodes: that also holds the replaced join tree.
	var walk func(int32)
	walk = func(id int32) {
		node := nodes[id]
		if node.NodeType == plan.Node_JOIN && len(node.Children) == 2 {
			for i, child := range node.Children {
				if isOrdersScan(child) {
					found = true
					require.Equal(t, plan.Node_AGG, nodes[node.Children[1-i]].NodeType,
						"orders must first join the scalar subquery")
				}
			}
		}
		for _, child := range node.Children {
			walk(child)
		}
	}
	for _, step := range logicPlan.GetQuery().Steps {
		walk(step)
	}
	require.True(t, found, "no join reads orders directly")
}
