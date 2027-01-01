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
	"maps"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

// A derived table joins orders, which is itself a dimension of lineitem. If it
// is provably unique on its join key it must join orders before lineitem does;
// otherwise the join order is the one used before.
func TestDerivedUniqueKeyJoinsItsFactFirst(t *testing.T) {
	mock := newTestOptimizer(t)
	const tail = ` from lineitem l, orders o, d where d.k = o.o_custkey and o.o_orderkey = l.l_orderkey`
	for _, tc := range []struct {
		name  string
		sql   string
		first bool
	}{
		{"grouped by the key", `with d as (select c_nationkey k, max(c_acctbal) m from customer where c_name = 'a' group by c_nationkey) select count(*)` + tail, true},
		{"key determines the other grouping column",
			`with d as (select c_custkey k, count(o_orderkey) n from customer left join orders on c_custkey = o_custkey where c_name = 'a' group by c_custkey, c_nationkey having count(o_orderkey) < 5) select count(*)` + tail, true},
		{"shared CTE",
			`with d as (select c_custkey k from customer left join orders on c_custkey = o_custkey where c_name = 'a' group by c_custkey, c_nationkey having count(o_orderkey) < 5) select count(*), (select count(*) from d)` + tail, true},
		{"key does not determine the other grouping column",
			`with d as (select c_nationkey k from customer where c_name = 'a' group by c_nationkey, c_acctbal) select count(*)` + tail, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logicPlan := mustPlan(t, mock, tc.sql)
			query := logicPlan.GetQuery()
			tables := func(id int32) map[string]bool {
				names := make(map[string]bool)
				var walk func(int32)
				walk = func(id int32) {
					node := query.Nodes[id]
					switch node.NodeType {
					case planpb.Node_TABLE_SCAN:
						names[node.TableDef.Name] = true
					case planpb.Node_AGG, planpb.Node_SINK_SCAN:
						names["d"] = true
						return
					}
					for _, child := range node.Children {
						walk(child)
					}
				}
				walk(id)
				return names
			}
			var derivedFirst, factFirst bool
			for id := range cteReachablePlanNodes(query) {
				node := query.Nodes[id]
				if node.NodeType != planpb.Node_JOIN || node.JoinType != planpb.Node_INNER {
					continue
				}
				names := tables(id)
				if len(names) == 2 && names["orders"] {
					derivedFirst = derivedFirst || names["d"]
					factFirst = factFirst || names["lineitem"]
				}
			}
			require.Equal(t, tc.first, derivedFirst)
			require.Equal(t, !tc.first, factFirst)
		})
	}
}

// Both equalities imply d.k = s_nationkey. Keep d independent only when
// it can filter partsupp on its leading sort column.
func TestDerivedKeyAcrossCompositeJoin(t *testing.T) {
	const sql = `with d as (select c_nationkey k from customer where c_name = 'a' group by c_nationkey)
		select ps_suppkey from partsupp join supplier on ps_suppkey = s_suppkey and `
	for _, tc := range []struct {
		name, key, hints string
		prune            bool
	}{
		{"leading key", "ps_partkey", "", true},
		{"other column", "ps_availqty", "", false},
		{"filters disabled", "ps_partkey", "runtimeFilter=1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &localDomainFoldContext{CompilerContext: newTestCompiler(t, false), hints: tc.hints}
			query := mustPlanWithContext(t, ctx.GetContext(), ctx, sql+tc.key+" = s_nationkey join d on d.k = "+tc.key).GetQuery()
			scan, factJoin := outerScan(t, query, "partsupp")
			_, dimensionJoin := outerScan(t, query, "supplier")
			require.Equal(t, tc.prune, probesColumn(scan, tc.key))
			require.Equal(t, tc.prune, factJoin == dimensionJoin)
		})
	}
}

// Every plan shape the proof reads, over a scan (tag 1) with primary key
// column 0 and a plain column 1.
func TestRowsUniqueOn(t *testing.T) {
	typ := planpb.Type{Id: int32(types.T_int64), NotNullable: true}
	col := func(tag, pos int32) *planpb.Expr { return GetColExpr(typ, tag, pos) }
	computed := makePlan2Int64ConstExprWithType(1)
	scan := func() *planpb.Node {
		return &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{1}, TableDef: &planpb.TableDef{
			Cols:          []*planpb.ColDef{{Name: "id", Typ: typ}, {Name: "v", Typ: typ}},
			Name2ColIndex: map[string]int32{"id": 0, "v": 1},
			Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		}}
	}
	node := func(nodeType planpb.Node_NodeType, edit func(*planpb.Node)) *planpb.Node {
		n := &planpb.Node{NodeType: nodeType, Children: []int32{0}}
		if edit != nil {
			edit(n)
		}
		return n
	}
	agg := func(edit func(*planpb.Node), groupBy ...*planpb.Expr) *planpb.Node {
		return node(planpb.Node_AGG, func(n *planpb.Node) {
			n.BindingTags, n.GroupBy = []int32{2, 3}, groupBy
			if edit != nil {
				edit(n)
			}
		})
	}
	join := func(joinType planpb.Node_JoinType) *planpb.Node {
		return node(planpb.Node_JOIN, func(n *planpb.Node) { n.JoinType, n.Children = joinType, []int32{0, 0} })
	}
	project := node(planpb.Node_PROJECT, func(n *planpb.Node) {
		n.BindingTags, n.ProjectList = []int32{2}, []*planpb.Expr{col(1, 1), col(1, 0), computed}
	})
	sink := func(option string) *planpb.Node {
		return node(planpb.Node_SINK, func(n *planpb.Node) {
			n.ExtraOptions, n.ProjectList = option, []*planpb.Expr{col(1, 1), col(1, 0)}
		})
	}
	reader := func(steps ...int32) *planpb.Node {
		return &planpb.Node{NodeType: planpb.Node_SINK_SCAN, BindingTags: []int32{4}, SourceStep: steps}
	}

	for _, tc := range []struct {
		name  string
		nodes []*planpb.Node // above the scan; the last one is the root
		tag   int32
		cols  []int32
		want  bool
	}{
		{"scan, primary key", nil, 1, []int32{0}, true},
		{"scan, primary key and more", nil, 1, []int32{1, 0}, true},
		{"scan, other column", nil, 1, []int32{1}, false},
		{"filter", []*planpb.Node{node(planpb.Node_FILTER, nil)}, 1, []int32{0}, true},
		{"sort", []*planpb.Node{node(planpb.Node_SORT, nil)}, 1, []int32{0}, true},
		{"projected key", []*planpb.Node{project}, 2, []int32{1}, true},
		{"projected other column", []*planpb.Node{project}, 2, []int32{0}, false},
		{"computed column", []*planpb.Node{project}, 2, []int32{2}, false},
		{"semi join", []*planpb.Node{join(planpb.Node_SEMI)}, 1, []int32{0}, true},
		{"anti join", []*planpb.Node{join(planpb.Node_ANTI)}, 1, []int32{0}, true},
		{"inner join may repeat rows", []*planpb.Node{join(planpb.Node_INNER)}, 1, []int32{0}, false},
		{"left join may repeat rows", []*planpb.Node{join(planpb.Node_LEFT)}, 1, []int32{0}, false},
		{"one group", []*planpb.Node{agg(nil)}, 3, []int32{0}, true},
		{"all grouping keys", []*planpb.Node{agg(nil, col(1, 1), computed)}, 2, []int32{0, 1}, true},
		{"part of the grouping keys", []*planpb.Node{agg(nil, col(1, 1), col(1, 0))}, 2, []int32{0}, false},
		{"primary key determines the rest", []*planpb.Node{agg(nil, col(1, 1), col(1, 0))}, 2, []int32{1}, true},
		{"primary key does not determine an expression", []*planpb.Node{agg(nil, col(1, 0), computed)}, 2, []int32{0}, false},
		{"primary key does not determine another table", []*planpb.Node{agg(nil, col(1, 0), col(9, 0))}, 2, []int32{0}, false},
		{"aggregate value", []*planpb.Node{agg(nil, col(1, 1))}, 3, []int32{0}, false},
		{"grouping sets", []*planpb.Node{agg(func(n *planpb.Node) { n.GroupingFlag = []bool{false} }, col(1, 1))}, 2, []int32{0}, false},
		{"rollup", []*planpb.Node{agg(func(n *planpb.Node) { n.ExtraOptions = sortRollupExtraOption }, col(1, 1))}, 2, []int32{0}, false},
		{"shared CTE, key", []*planpb.Node{sink(materialized.CTESinkOption), reader(0)}, 4, []int32{1}, true},
		{"shared CTE, other column", []*planpb.Node{sink(materialized.CTESinkOption), reader(0)}, 4, []int32{0}, false},
		{"other sink", []*planpb.Node{sink(""), reader(0)}, 4, []int32{1}, false},
		{"several sources", []*planpb.Node{sink(materialized.CTESinkOption), reader(0, 0)}, 4, []int32{1}, false},
		{"unknown step", []*planpb.Node{sink(materialized.CTESinkOption), reader(7)}, 4, []int32{1}, false},
		{"union all", []*planpb.Node{node(planpb.Node_UNION_ALL, nil)}, 1, []int32{0}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := &QueryBuilder{
				qry:        &planpb.Query{Nodes: append([]*planpb.Node{scan()}, tc.nodes...), Steps: []int32{1}},
				tag2NodeID: map[int32]int32{1: 0},
			}
			root := int32(len(tc.nodes))
			cols := make(map[[2]int32]bool)
			for _, pos := range tc.cols {
				cols[[2]int32{tc.tag, pos}] = true
			}
			require.Equal(t, tc.want, builder.rowsUniqueOn(root, cols))
		})
	}
}

// A derived table (vertex 0) is attached only to a table that is itself a
// dimension and is estimated larger than the derived table.
func TestAttachUniqueDerivedDimensions(t *testing.T) {
	typ := planpb.Type{Id: int32(types.T_int64), NotNullable: true}
	for _, tc := range []struct {
		name          string
		groupBy       []int32
		derivedRows   float64
		factParent    int32
		derivedParent int32
		want          int32
	}{
		{"table is a dimension", []int32{0}, 10, 2, -1, 1},
		{"table is a root", []int32{0}, 10, -1, -1, -1},
		{"derived table is not smaller", []int32{0}, 1000, 2, -1, -1},
		{"derived table is not unique", []int32{0, 1}, 10, 2, -1, -1},
		{"derived table has a parent", []int32{0}, 10, 2, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
			agg := &planpb.Node{NodeType: planpb.Node_AGG, NodeId: 0, BindingTags: []int32{1, 2}, Stats: &planpb.Stats{Outcnt: tc.derivedRows}}
			for _, pos := range tc.groupBy {
				agg.GroupBy = append(agg.GroupBy, GetColExpr(typ, 9, pos))
			}
			builder.qry.Nodes = []*planpb.Node{
				agg,
				{NodeType: planpb.Node_TABLE_SCAN, NodeId: 1, BindingTags: []int32{3}, Stats: &planpb.Stats{Outcnt: 1000}},
				{NodeType: planpb.Node_TABLE_SCAN, NodeId: 2, BindingTags: []int32{4}, Stats: &planpb.Stats{Outcnt: 5000}},
			}
			builder.tag2Table[3], builder.tag2Table[4] = &planpb.TableDef{}, &planpb.TableDef{}
			vertices := make([]*joinVertex, 3)
			for i := range vertices {
				vertices[i] = &joinVertex{node: builder.qry.Nodes[i], children: make(map[int32]bool), parent: -1}
			}
			setParent(1, tc.factParent, vertices)
			setParent(0, tc.derivedParent, vertices)
			on := mustBindFunction(t, ctx.GetContext(), "=", []*planpb.Expr{GetColExpr(typ, 3, 1), GetColExpr(typ, 1, 0)})
			builder.attachUniqueDerivedDimensions(vertices, []*planpb.Expr{on})
			require.Equal(t, tc.want, vertices[0].parent)
		})
	}
}

// A derived table (vertex 0) joins its own dimensions before the table it is
// attached to, so each of them, at any depth, must be provably unique too. One
// is a dimension by its statistics when its key is only nearly unique.
func TestAttachUniqueDerivedDimensionsNeedsUniqueDimensions(t *testing.T) {
	typ := planpb.Type{Id: int32(types.T_int64), NotNullable: true}
	const primaryKey, other = 0, 1 // column positions of a dimension
	for _, tc := range []struct {
		name string
		// The columns by which the derived table joins its dimension, and
		// that dimension joins its own. None: there is no such dimension.
		child, grandchild []int32
		oneRow            bool
		want              int32
	}{
		{"no dimension", nil, nil, false, 1},
		{"unique dimension", []int32{primaryKey}, nil, false, 1},
		{"unique dimension, two conditions", []int32{other, primaryKey}, nil, false, 1},
		{"nearly unique dimension", []int32{other}, nil, false, -1},
		{"one-row dimension", []int32{other}, nil, true, 1},
		{"unique dimension of a unique dimension", []int32{primaryKey}, []int32{primaryKey}, false, 1},
		{"nearly unique dimension of a unique dimension", []int32{primaryKey}, []int32{other}, false, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
			table := &planpb.TableDef{
				Cols:          []*planpb.ColDef{{Name: "id", Typ: typ}, {Name: "v", Typ: typ}},
				Name2ColIndex: map[string]int32{"id": 0, "v": 1},
				Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			}
			scan := func(id, tag int32, rows float64) *planpb.Node {
				builder.tag2Table[tag] = table
				return &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, NodeId: id, BindingTags: []int32{tag}, TableDef: table, Stats: &planpb.Stats{Outcnt: rows}}
			}
			builder.qry.Nodes = []*planpb.Node{
				{NodeType: planpb.Node_AGG, NodeId: 0, BindingTags: []int32{1, 2}, GroupBy: []*planpb.Expr{GetColExpr(typ, 9, 0)}, Stats: &planpb.Stats{Outcnt: 10}},
				scan(1, 3, 1000), scan(2, 4, 5000), scan(3, 5, 100), scan(4, 6, 100),
			}
			if tc.oneRow {
				builder.qry.Nodes[3] = &planpb.Node{NodeType: planpb.Node_AGG, NodeId: 3, BindingTags: []int32{7, 5}, Stats: &planpb.Stats{Outcnt: 1}}
				delete(builder.tag2Table, 5)
			}
			vertices := make([]*joinVertex, len(builder.qry.Nodes))
			for i := range vertices {
				vertices[i] = &joinVertex{node: builder.qry.Nodes[i], children: make(map[int32]bool), parent: -1}
			}
			var conds []*planpb.Expr
			equal := func(leftTag, leftCol, rightTag, rightCol int32) {
				on := mustBindFunction(t, ctx.GetContext(), "=", []*planpb.Expr{GetColExpr(typ, leftTag, leftCol), GetColExpr(typ, rightTag, rightCol)})
				conds = append(conds, on)
			}
			equal(3, other, 1, 0)
			setParent(1, 2, vertices)
			for _, col := range tc.child {
				equal(2, 0, 5, col)
				setParent(3, 0, vertices)
			}
			for _, col := range tc.grandchild {
				equal(5, other, 6, col)
				setParent(4, 3, vertices)
			}
			builder.attachUniqueDerivedDimensions(vertices, conds)
			require.Equal(t, tc.want, vertices[0].parent)
		})
	}
}

// d is unique on k, but joins x first. When x.z is only nearly unique, d and x
// together are not unique on k, and t must join its fact first, as before.
func TestDerivedUniqueKeyWithNearlyUniqueDimension(t *testing.T) {
	mock := NewEmptyCompilerContext(testutil.NewPlanProcess(t))
	mock.dbs = map[string]bool{"tpch": true}
	statsCache := NewStatsCache()
	for i, table := range []struct {
		name, first, second, primaryKey string
		rows, firstNdv, secondNdv       float64
	}{
		{"p", "k", "z", "", 2, 2, 2},
		{"t", "id", "k", "id", 4000, 4000, 2},
		{"f", "tid", "v", "", 8000, 200, 8000},
		{"x_nearly", "z", "w", "", 1000, 960, 1000},
		{"x_unique", "z", "w", "z", 1000, 1000, 1000},
	} {
		id := uint64(2001 + i)
		def := &planpb.TableDef{
			TblId: id, Name: table.name, TableType: catalog.SystemOrdinaryRel,
			Cols: []*planpb.ColDef{
				{Name: table.first, Typ: planpb.Type{Id: int32(types.T_int32), NotNullable: true}},
				{Name: table.second, Typ: planpb.Type{Id: int32(types.T_int32), NotNullable: true}},
			},
			Name2ColIndex: map[string]int32{table.first: 0, table.second: 1},
			Pkey:          &planpb.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
		}
		if table.primaryKey != "" {
			def.Pkey = &planpb.PrimaryKeyDef{PkeyColName: table.primaryKey, Names: []string{table.primaryKey}}
		}
		mock.tables[table.name] = def
		mock.objects[table.name] = &planpb.ObjectRef{Obj: int64(id), ObjName: table.name, SchemaName: "tpch"}
		statsCache.Set(id, &statsinfo.StatsInfo{TableName: table.name, TableCnt: table.rows,
			NdvMap: map[string]float64{table.first: table.firstNdv, table.second: table.secondNdv}})
	}
	ctx := &fixedStatsCompilerContext{statsCacheCompilerContext: &statsCacheCompilerContext{
		MockCompilerContext: mock, statsCache: statsCache,
	}}
	for table, derivedFirst := range map[string]bool{"x_nearly": false, "x_unique": true} {
		t.Run(table, func(t *testing.T) {
			stmts, err := mysql.Parse(ctx.GetContext(), `with d as (select k, max(z) z from p group by k)
				select count(*) from f join t on f.tid = t.id join d on t.k = d.k join `+table+` x on d.z = x.z`, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			built := mustBuildPlan(t, ctx, stmts[0])
			query := built.GetQuery()
			var withoutFact bool // t joins the derived side below its join with f
			var walk func(int32) map[string]bool
			walk = func(id int32) map[string]bool {
				node := query.Nodes[id]
				names := make(map[string]bool)
				if node.NodeType == planpb.Node_TABLE_SCAN {
					names[node.TableDef.Name] = true
				}
				for _, child := range node.Children {
					maps.Copy(names, walk(child))
				}
				if node.NodeType == planpb.Node_JOIN && names["t"] && names["p"] && !names["f"] {
					withoutFact = true
				}
				return names
			}
			names := walk(query.Steps[len(query.Steps)-1])
			require.Len(t, names, 4)
			require.Equal(t, derivedFirst, withoutFact)
		})
	}
}
