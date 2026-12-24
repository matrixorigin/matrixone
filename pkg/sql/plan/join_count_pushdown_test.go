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

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

// joinCountContext uses TPC-H tables as a graph: partsupp is an edge table with
// 80 edges per vertex, and lineitem holds 100 rows per supplier.
func joinCountContext(t *testing.T) *fixedStatsCompilerContext {
	t.Helper()
	ctx := &fixedStatsCompilerContext{&statsCacheCompilerContext{
		MockCompilerContext: NewMockCompilerContext(false, newPlanTestProcess(t)), statsCache: NewStatsCache(),
	}}
	for name, table := range map[string]struct {
		rows float64
		ndv  map[string]float64
	}{
		"partsupp": {80000, map[string]float64{"ps_partkey": 1000, "ps_suppkey": 1000}},
		"lineitem": {100000, map[string]float64{"l_suppkey": 1000, "l_partkey": 1000, "l_orderkey": 25000, "l_comment": 1000}},
		"supplier": {1000, map[string]float64{"s_suppkey": 1000, "s_nationkey": 25, "s_comment": 1000}},
		"nation":   {2, map[string]float64{"n_nationkey": 2, "n_regionkey": 2}},
	} {
		def := ctx.tables[name]
		require.NotNil(t, def)
		s := &statsinfo.StatsInfo{TableCnt: table.rows, BlockNumber: 1, TableName: name,
			NdvMap: table.ndv, SizeMap: map[string]uint64{}, DataTypeMap: map[string]uint64{}}
		for _, col := range def.Cols {
			s.SizeMap[col.Name], s.DataTypeMap[col.Name] = uint64(table.rows*8), uint64(col.Typ.Id)
		}
		ctx.statsCache.Set(def.TblId, s)
	}
	return ctx
}

func TestJoinCountPushdownSQL(t *testing.T) {
	const twoHops = `select count(*) from partsupp e1 join partsupp e2
		on e1.ps_suppkey = e2.ps_partkey and e1.ps_partkey <> e2.ps_suppkey
		join lineitem on l_suppkey = e2.ps_suppkey`
	for _, tc := range []struct {
		name, sql string
		// counted is the table whose rows are counted before the joins.
		counted string
	}{
		{"two hops", twoHops, "lineitem"},
		{"two hops, open triangle", twoHops + ` left join partsupp e3
			on e3.ps_partkey = e1.ps_partkey and e3.ps_suppkey = e2.ps_suppkey where e3.ps_partkey is null`, "lineitem"},
		{"not exists above the joins", twoHops + ` where not exists
			(select 1 from supplier where s_suppkey = l_suppkey)`, "lineitem"},
		{"scan filter stays below the count", twoHops + ` where l_linenumber = 1`, "lineitem"},
		{"used in an expression", `select c + 1 from (` + twoHops + `) t(c)`, "lineitem"},

		{"unique key has nothing to count", `select count(*) from supplier join partsupp on s_suppkey = ps_suppkey`, ""},
		{"one match per counted row", `select count(*) from lineitem join supplier on l_suppkey = s_suppkey`, ""},
		{"selective third input", `select count(*) from lineitem join supplier on l_suppkey = s_suppkey
			join nation on s_nationkey = n_nationkey`, ""},
		{"selective filter", twoHops + ` where e1.ps_partkey = 7 and e1.ps_suppkey = 8`, ""},
		{"unknown distinct count of a second key", `select count(*) from lineitem a join lineitem b
			on a.l_suppkey = b.l_suppkey and a.l_linenumber <> b.l_linenumber`, ""},
		{"having", twoHops + ` having count(*) > 5`, ""},
		{"grouped", `select e1.ps_partkey, count(*) from partsupp e1 join lineitem on l_suppkey = e1.ps_suppkey group by e1.ps_partkey`, ""},
		{"count of a column", `select count(l_comment) from partsupp join lineitem on l_suppkey = ps_suppkey`, ""},
		{"second aggregate", `select count(*), max(l_comment) from partsupp join lineitem on l_suppkey = ps_suppkey`, ""},
		{"text key", `select count(*) from lineitem a join lineitem b on a.l_comment = b.l_comment`, ""},
		{"computed key", `select count(*) from partsupp join lineitem on l_suppkey + 1 = ps_suppkey`, ""},
		{"range condition", `select count(*) from partsupp join lineitem on l_suppkey = ps_suppkey and l_partkey < ps_partkey`, ""},
		{"volatile condition", twoHops + ` and rand() < 0.5`, ""},
		{"filter that can fail", twoHops + ` where 10 / e1.ps_availqty > 1`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := joinCountContext(t)
			stmt, err := mysql.ParseOne(ctx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			query := p.GetQuery()
			counted, sums := "", 0
			for _, node := range reachableNodes(query) {
				if node.NodeType != plan.Node_AGG {
					continue
				}
				switch node.AggList[0].GetF().Func.ObjName {
				case "sum":
					sums++
				case "starcount":
					child := query.Nodes[node.Children[0]]
					if len(node.GroupBy) == 1 && child.NodeType == plan.Node_TABLE_SCAN {
						counted = child.TableDef.Name
					}
				}
			}
			require.Equal(t, tc.counted, counted)
			require.Equal(t, tc.counted != "", sums == 1)
		})
	}
}

// joinCountTestBuilder plans COUNT(*) over edge JOIN attr ON edge.k = attr.k,
// with 10000 edges over 100 keys and 20000 attributes over 50 keys.
func joinCountTestBuilder(t *testing.T) (*QueryBuilder, int32) {
	t.Helper()
	ctx := &fixedStatsCompilerContext{&statsCacheCompilerContext{
		MockCompilerContext: NewMockCompilerContext(false, newPlanTestProcess(t)), statsCache: NewStatsCache(),
	}}
	b := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	keyType := plan.Type{Id: int32(types.T_int64)}
	scans, tags := make([]int32, 0, 2), make([]int32, 0, 2)
	for i, name := range []string{"edge", "attr"} {
		tag := b.genNewBindTag()
		def := &plan.TableDef{TblId: uint64(1001 + i), Name: name, Name2ColIndex: map[string]int32{"k": 0},
			Cols: []*plan.ColDef{{Name: "k", Typ: keyType}}}
		rows := float64(10000 * (i + 1))
		scans = append(scans, b.appendNode(&plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{tag},
			TableDef: def, Stats: &plan.Stats{Outcnt: rows, Selectivity: 1}}, nil))
		tags = append(tags, tag)
		b.tag2Table[tag] = def
		ctx.statsCache.Set(def.TblId, &statsinfo.StatsInfo{TableCnt: rows, NdvMap: map[string]float64{"k": float64(100 / (i + 1))}})
	}
	on, err := BindFuncExprImplByPlanExpr(b.GetContext(), "=", []*plan.Expr{GetColExpr(keyType, tags[0], 0), GetColExpr(keyType, tags[1], 0)})
	require.NoError(t, err)
	join := b.appendNode(&plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: scans, OnList: []*plan.Expr{on}}, nil)
	count, err := BindFuncExprImplByPlanExpr(b.GetContext(), "starcount", []*plan.Expr{makePlan2Int64ConstExprWithType(1)})
	require.NoError(t, err)
	countTag := b.genNewBindTag()
	agg := b.appendNode(&plan.Node{NodeType: plan.Node_AGG, Children: []int32{join},
		BindingTags: []int32{b.genNewBindTag(), countTag}, AggList: []*plan.Expr{count}}, nil)
	root := b.appendNode(&plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{agg},
		BindingTags: []int32{b.genNewBindTag()}, ProjectList: []*plan.Expr{GetColExpr(count.Typ, countTag, 0)}}, nil)
	b.qry.Steps = []int32{root}
	return b, root
}

func TestJoinCountPushdownOutput(t *testing.T) {
	b, root := joinCountTestBuilder(t)
	join, agg := b.qry.Nodes[2], b.qry.Nodes[3]
	countType, countTag := agg.AggList[0].Typ, agg.BindingTags[1]
	require.Equal(t, root, b.pushDownJoinCounts(root))

	// The count keeps its tag, its type and the value 0 for no rows.
	project := b.qry.Nodes[b.qry.Nodes[root].Children[0]]
	require.Equal(t, plan.Node_PROJECT, project.NodeType)
	require.Equal(t, []int32{countTag}, project.BindingTags)
	require.Equal(t, countType, project.ProjectList[0].Typ)
	require.Equal(t, "coalesce", project.ProjectList[0].GetF().Func.ObjName)
	require.Equal(t, int64(0), project.ProjectList[0].GetF().Args[1].GetLit().GetI64Val())

	// The input with more rows per key is counted, and the join reads its groups.
	require.Equal(t, []int32{agg.NodeId}, project.Children)
	partial := b.qry.Nodes[join.Children[1]]
	require.Equal(t, plan.Node_AGG, partial.NodeType)
	require.Equal(t, []int32{1}, partial.Children)
	require.Equal(t, "starcount", partial.AggList[0].GetF().Func.ObjName)
	require.Equal(t, partial.BindingTags[0], join.OnList[0].GetF().Args[1].GetCol().RelPos)
	require.Equal(t, "sum", agg.AggList[0].GetF().Func.ObjName)
	require.Equal(t, partial.BindingTags[1], agg.AggList[0].GetF().Args[0].GetCol().RelPos)

	before := proto.Clone(b.qry)
	b.pushDownJoinCounts(root)
	require.True(t, proto.Equal(before, b.qry), "the rewritten shape is idempotent")
}

func TestJoinCountPushdownRejections(t *testing.T) {
	for name, change := range map[string]func(b *QueryBuilder, root *int32){
		"disabled":   func(b *QueryBuilder, _ *int32) { b.optimizerHints = &OptimizerHints{aggPushDown: 1} },
		"for update": func(b *QueryBuilder, _ *int32) { b.isForUpdate = true },
		"shared count": func(b *QueryBuilder, root *int32) {
			second := b.appendNode(&plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{3},
				BindingTags: []int32{b.genNewBindTag()}, ProjectList: DeepCopyExprList(b.qry.Nodes[*root].ProjectList)}, nil)
			*root = b.appendNode(&plan.Node{NodeType: plan.Node_UNION_ALL, Children: []int32{*root, second}}, nil)
			b.qry.Steps = []int32{*root}
		},
		"shared scan": func(b *QueryBuilder, root *int32) { b.qry.Steps = []int32{1, *root} },
		"shared join": func(b *QueryBuilder, root *int32) { b.qry.Steps = []int32{2, *root} },
		"having": func(b *QueryBuilder, _ *int32) {
			b.qry.Nodes[3].FilterList = []*plan.Expr{makePlan2BoolConstExprWithType(true)}
		},
		"join limit":    func(b *QueryBuilder, _ *int32) { b.qry.Nodes[2].Limit = makePlan2Int64ConstExprWithType(1) },
		"left join":     func(b *QueryBuilder, _ *int32) { b.qry.Nodes[2].JoinType = plan.Node_LEFT },
		"default stats": func(b *QueryBuilder, _ *int32) { b.qry.Nodes[0].Stats = DefaultStats() },
		"missing stats": func(b *QueryBuilder, _ *int32) { b.qry.Nodes[0].Stats = nil },
		"missing ndv": func(b *QueryBuilder, _ *int32) {
			b.compCtx.GetStatsCache().Set(1001, &statsinfo.StatsInfo{TableCnt: 10000})
		},
		"no condition": func(b *QueryBuilder, _ *int32) { b.qry.Nodes[2].OnList = nil },
		"constant condition": func(b *QueryBuilder, _ *int32) {
			b.qry.Nodes[2].OnList = []*plan.Expr{makePlan2BoolConstExprWithType(true)}
		},
	} {
		t.Run(name, func(t *testing.T) {
			b, root := joinCountTestBuilder(t)
			change(b, &root)
			before := proto.Clone(b.qry)
			require.Equal(t, root, b.pushDownJoinCounts(root))
			require.True(t, proto.Equal(before, b.qry), "a rejected rewrite must not change the plan")
		})
	}
}

func TestJoinCountSaving(t *testing.T) {
	b, _ := joinCountTestBuilder(t)
	scan := b.qry.Nodes[1]
	keys := []*plan.Expr{GetColExpr(scan.TableDef.Cols[0].Typ, scan.BindingTags[0], 0)}
	// 20000 rows in 50 groups: the joined rows shrink by a factor of 400.
	require.Equal(t, 1e6-20000-2500, b.joinCountSaving(scan, keys, 1e6))
	require.Zero(t, b.joinCountSaving(scan, keys, 40000), "joining twice the input does not pay for counting it")
	scan.Stats.Outcnt = 50
	require.Zero(t, b.joinCountSaving(scan, keys, 1e6), "every row is its own group")
}
