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
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/stretchr/testify/require"
)

func outerCountTestBuilder(t *testing.T) (*QueryBuilder, int32) {
	t.Helper()
	ctx := &fixedStatsCompilerContext{&statsCacheCompilerContext{
		MockCompilerContext: newTestCompiler(t, false), statsCache: NewStatsCache(),
	}}
	b := NewQueryBuilder(plan.Query_SELECT, ctx, false, false)
	keyType := plan.Type{Id: int32(types.T_int32), NotNullable: true}
	valueType := plan.Type{Id: int32(types.T_int64)}
	leftTag, rightTag := b.genNewBindTag(), b.genNewBindTag()
	leftDef := &plan.TableDef{TblId: 1001, Pkey: &plan.PrimaryKeyDef{Names: []string{"k"}, PkeyColName: "k"},
		Name2ColIndex: map[string]int32{"k": 0}, Cols: []*plan.ColDef{{Name: "k", Typ: keyType}}}
	rightDef := &plan.TableDef{TblId: 1002, Name2ColIndex: map[string]int32{"k": 0, "v": 1},
		Cols: []*plan.ColDef{{Name: "k", Typ: keyType}, {Name: "v", Typ: valueType}}}
	left := b.appendNode(&plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{leftTag},
		TableDef: leftDef, Stats: &plan.Stats{Outcnt: 100}}, nil)
	right := b.appendNode(&plan.Node{NodeType: plan.Node_TABLE_SCAN, BindingTags: []int32{rightTag},
		TableDef: rightDef, Stats: &plan.Stats{Outcnt: 10000}}, nil)
	b.tag2Table[leftTag], b.tag2Table[rightTag] = leftDef, rightDef
	ctx.statsCache.Set(rightDef.TblId, &statsinfo.StatsInfo{TableCnt: 10000, NdvMap: map[string]float64{"k": 100}})
	on := mustBindFunction(t, b.GetContext(), "=", []*plan.Expr{GetColExpr(keyType, leftTag, 0), GetColExpr(keyType, rightTag, 0)})
	join := b.appendNode(&plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_LEFT,
		Children: []int32{left, right}, OnList: []*plan.Expr{on}}, nil)
	count := mustBindFunction(t, b.GetContext(), "count", []*plan.Expr{GetColExpr(valueType, rightTag, 1)})
	groupTag, countTag := b.genNewBindTag(), b.genNewBindTag()
	agg := b.appendNode(&plan.Node{NodeType: plan.Node_AGG, Children: []int32{join},
		BindingTags: []int32{groupTag, countTag}, GroupingFlag: []bool{true},
		GroupBy: []*plan.Expr{GetColExpr(keyType, leftTag, 0)}, AggList: []*plan.Expr{count}}, nil)
	root := b.appendNode(&plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{agg},
		BindingTags: []int32{b.genNewBindTag()}, ProjectList: []*plan.Expr{GetColExpr(keyType, groupTag, 0), GetColExpr(count.Typ, countTag, 0)}}, nil)
	return b, root
}

func TestOuterCountPushdownPreservesOutputs(t *testing.T) {
	b, root := outerCountTestBuilder(t)
	oldType := b.qry.Nodes[3].AggList[0].Typ
	b.qry.Nodes[2].IsRightJoin = true
	b.pushDownOuterCounts(root)
	restored := b.qry.Nodes[3]
	require.Equal(t, plan.Node_PROJECT, restored.NodeType)
	require.Equal(t, oldType, restored.ProjectList[1].Typ)
	require.Equal(t, "coalesce", restored.ProjectList[1].GetF().Func.ObjName)
	require.Equal(t, int64(0), restored.ProjectList[1].GetF().Args[1].GetLit().GetI64Val())
	require.Equal(t, restored.BindingTags[0], b.qry.Nodes[root].ProjectList[1].GetCol().RelPos)
	require.Equal(t, int32(1), b.qry.Nodes[root].ProjectList[1].GetCol().ColPos)
	join := b.qry.Nodes[2]
	require.False(t, join.IsRightJoin, "orientation must be recosted for the new build")
	partial := b.qry.Nodes[join.Children[1]]
	require.Equal(t, plan.Node_AGG, partial.NodeType)
	require.Equal(t, oldType, partial.AggList[0].Typ)
	require.True(t, IsBuiltinFunction(partial.AggList[0].GetF(), function.COUNT), "v can be NULL")
	require.Equal(t, b.qry.Nodes[1].BindingTags[0], partial.AggList[0].GetF().Args[0].GetCol().RelPos)
	require.Equal(t, partial.BindingTags[0], join.OnList[0].GetF().Args[1].GetCol().RelPos)
	require.NotEqual(t, restored.BindingTags[0], partial.BindingTags[0])
	before := proto.Clone(b.qry)
	b.pushDownOuterCounts(root)
	require.True(t, proto.Equal(before, b.qry), "the rewritten shape is idempotent")
}

func TestOuterCountPushdownRejections(t *testing.T) {
	for _, name := range []string{"nonunique", "distinct", "starcount", "inner", "mixed", "having", "rollup", "small", "high-ndv", "shared", "shared-step", "limit", "unsafe-filter", "residual", "disabled"} {
		t.Run(name, func(t *testing.T) {
			b, root := outerCountTestBuilder(t)
			agg, join, left, right := b.qry.Nodes[3], b.qry.Nodes[2], b.qry.Nodes[0], b.qry.Nodes[1]
			switch name {
			case "nonunique":
				left.TableDef.Pkey = nil
			case "distinct":
				fn := agg.AggList[0].GetF()
				fn.Func.Obj = int64(uint64(fn.Func.Obj) | function.Distinct)
			case "starcount":
				var err error
				agg.AggList[0], err = BindFuncExprImplByPlanExpr(b.GetContext(), "starcount", []*plan.Expr{makePlan2Int64ConstExprWithType(1)})
				require.NoError(t, err)
			case "inner":
				join.JoinType = plan.Node_INNER
			case "mixed":
				agg.AggList = append(agg.AggList, DeepCopyExpr(agg.AggList[0]))
			case "having":
				agg.FilterList = []*plan.Expr{makePlan2BoolConstExprWithType(true)}
			case "rollup":
				agg.GroupingFlag = []bool{false}
			case "small":
				right.Stats.Outcnt = 1
			case "high-ndv":
				left.Stats.Outcnt = 99
			case "shared":
				root = b.appendNode(&plan.Node{NodeType: plan.Node_UNION_ALL, Children: []int32{root, root}}, nil)
			case "shared-step":
				b.qry.Steps = []int32{root, right.NodeId}
			case "limit":
				right.Limit = makePlan2Int64ConstExprWithType(1)
			case "unsafe-filter":
				right.FilterList = []*plan.Expr{GetColExpr(plan.Type{Id: int32(types.T_int64)}, right.BindingTags[0], 1)}
			case "residual":
				pred := DeepCopyExpr(join.OnList[0])
				join.OnList = append(join.OnList, pred)
			case "disabled":
				b.optimizerHints = &OptimizerHints{aggPushDown: 1}
			}
			before := proto.Clone(b.qry)
			b.pushDownOuterCounts(root)
			require.True(t, proto.Equal(before, b.qry), "rejected proposals must not mutate the plan")
		})
	}
}

func TestOuterCountCostBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		rows, groups, preserved float64
		want                    bool
	}{
		{"threshold", 1024, 256, 256, true}, {"tiny", 1023, 100, 100, false},
		{"no-reduction", 1024, 257, 300, false}, {"larger-state", 1024, 100, 99, false},
		{"unknown", 1024, -1, 300, false}, {"nan", math.NaN(), 1, 300, false},
		{"infinite", 1024, math.Inf(1), 300, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, outerCountCostAllows(&plan.Stats{Outcnt: tc.rows}, &plan.Stats{Outcnt: tc.preserved}, tc.groups))
		})
	}
}

func TestOuterCountIntegerSpanBounds(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		oid                  types.T
		groups, lo, hi, want float64
		nullable             bool
	}{
		{"overlapping object NDV", types.T_int32, 3484895, 1, 1499999, 1499999, false},
		{"possible NULL group", types.T_int32, 3484895, 1, 1499999, 1500000, true},
		{"retain smaller estimate", types.T_int16, 10, 0, 100, 10, false},
		{"single value", types.T_uint8, 100, 7, 7, 1, false},
		{"uninitialized zone map", types.T_int32, 100, 0, 0, 100, false},
		{"unsigned full domain", types.T_uint32, 5e9, 0, math.MaxUint32, 4294967296, false},
		{"unsupported precision", types.T_int64, 1e6, 1, 100, 1e6, false},
		{"not integer", types.T_float64, 100, 1, 10, 100, false},
		{"unknown NDV", types.T_int32, -1, 1, 10, -1, false},
		{"invalid range", types.T_int32, 100, 10, 1, 100, false},
		{"fractional bound", types.T_int32, 100, 1.5, 10, 100, false},
		{"out of type domain", types.T_int8, 1000, -129, 127, 1000, false},
		{"negative unsigned", types.T_uint32, 100, -1, 10, 100, false},
		{"NaN", types.T_int32, 100, math.NaN(), 10, 100, false},
		{"infinity", types.T_int32, 100, 1, math.Inf(1), 100, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, boundNDVByIntegerSpan(tc.groups, tc.oid, tc.lo, tc.hi, tc.nullable))
		})
	}
}

func TestOuterCountSQLReachability(t *testing.T) {
	ctx := &fixedStatsCompilerContext{&statsCacheCompilerContext{
		MockCompilerContext: newTestCompiler(t, false), statsCache: NewStatsCache(),
	}}
	for _, name := range []string{"customer", "orders"} {
		table := ctx.tables[name]
		require.NotNil(t, table)
		rows := float64(1000)
		if name == "orders" {
			rows = 10000
		}
		s := &statsinfo.StatsInfo{TableCnt: rows, BlockNumber: 1, TableName: name,
			NdvMap: map[string]float64{}, SizeMap: map[string]uint64{}, DataTypeMap: map[string]uint64{}}
		for _, col := range table.Cols {
			s.NdvMap[col.Name], s.SizeMap[col.Name], s.DataTypeMap[col.Name] = rows, uint64(rows*8), uint64(col.Typ.Id)
		}
		if name == "orders" {
			// An overestimated NDV must not exceed the known INT32 span.
			s.NdvMap["o_custkey"] = 3500
			s.MinValMap = map[string]float64{"o_custkey": 1}
			s.MaxValMap = map[string]float64{"o_custkey": 999}
		}
		ctx.statsCache.Set(table.TblId, s)
	}
	sql := `select c_count, count(*) as custdist from
		(select c_custkey, count(o_orderkey) as c_count from customer
		 left join orders on c_custkey=o_custkey and o_comment not like '%pending%accounts%'
		 group by c_custkey) x group by c_count order by custdist desc, c_count desc`
	stmt := mustParseStmt(t, ctx.GetContext(), sql)
	t.Cleanup(stmt.Free)
	p := mustBuildPlan(t, ctx, stmt)
	query := p.GetQuery()
	found := false
	seen := make(map[int32]bool)
	var visit func(int32)
	visit = func(id int32) {
		if seen[id] {
			return
		}
		seen[id] = true
		n := query.Nodes[id]
		if n.NodeType == plan.Node_AGG {
			child := query.Nodes[n.Children[0]]
			if child.NodeType == plan.Node_TABLE_SCAN && child.TableDef.Name == "orders" {
				found = true
				require.Len(t, n.AggList, 1)
				require.True(t, IsBuiltinFunction(n.AggList[0].GetF(), function.STARCOUNT), "count rows before null extension")
				// Only the grouping key should leave the scan. The comment
				// is still needed to evaluate the join's pushed predicate.
				require.Len(t, child.TableDef.Cols, 2)
				require.Equal(t, "o_custkey", child.TableDef.Cols[0].Name)
				require.Equal(t, "o_comment", child.TableDef.Cols[1].Name)
				require.NotEmpty(t, child.FilterList)
				require.Len(t, child.ProjectList, 1)
				require.NotNil(t, child.ProjectList[0].GetCol())
				require.Equal(t, int32(0), child.ProjectList[0].GetCol().ColPos)
			}
		}
		for _, child := range n.Children {
			visit(child)
		}
	}
	for _, root := range query.Steps {
		visit(root)
	}
	require.True(t, found, "unchanged Q13 must count ORDERS before the outer join: %s", query.String())
}

func TestOuterCountKeepsSortKeyInDeleteSource(t *testing.T) {
	ctx := lateGroupFetchTPCHContext(t, 1, "", nil)
	ctx.isDml = true
	// Put the counted primary key second. Dropping it would leave just
	// the grouping column when DELETE revisits the scan's shuffle key.
	orders := ctx.tables["orders"]
	orders.Cols[0], orders.Cols[1] = orders.Cols[1], orders.Cols[0]
	orders.Name2ColIndex = make(map[string]int32)
	for i, col := range orders.Cols {
		col.Seqnum = uint32(i)
		orders.Name2ColIndex[col.Name] = int32(i)
	}
	stmt := mustParseStmt(t, ctx.GetContext(), `delete a,b from constraint_test.docs_ft a
		join constraint_test.docs_vec_raw b on a.id=b.id
		join (select c_custkey as k, count(o_orderkey) as n from customer
		      left join orders on c_custkey=o_custkey group by c_custkey) d
		on a.id=d.k and b.payload=d.n`)
	t.Cleanup(stmt.Free)
	q := mustBuildPlan(t, ctx, stmt).GetQuery()
	for _, n := range q.Nodes {
		if n.NodeType == plan.Node_AGG && q.Nodes[n.Children[0]].GetTableDef().GetName() == "orders" {
			require.Len(t, n.AggList, 1)
			require.True(t, IsBuiltinFunction(n.AggList[0].GetF(), function.COUNT))
			return
		}
	}
	t.Fatal("expected a grouped count on orders in the DELETE source")
}

// A small NDV on the range column alone cannot justify grouping by a
// high-cardinality pair. Missing stats must not hide a known unique key.
func TestRangeCountGroupingCost(t *testing.T) {
	b, _ := outerCountTestBuilder(t)
	outer, input := b.qry.Nodes[0], b.qry.Nodes[1]
	keys := []*plan.Expr{
		GetColExpr(input.TableDef.Cols[0].Typ, input.BindingTags[0], 0),
		GetColExpr(input.TableDef.Cols[1].Typ, input.BindingTags[0], 1),
	}
	require.True(t, b.rangeCountPays(input, outer, keys[:1]))
	require.False(t, b.rangeCountPays(input, outer, keys), "unknown compound NDV on a large scan")
	b.compCtx.GetStatsCache().Set(input.TableDef.TblId, &statsinfo.StatsInfo{
		TableCnt: 10000, NdvMap: map[string]float64{"k": 100, "v": 100},
	})
	require.False(t, b.rangeCountPays(input, outer, keys))
	input.Stats.Outcnt = 100
	require.False(t, b.rangeCountPays(input, outer, keys[:1]), "high NDV even within one batch")
}

type outerDomainWorkspace struct{ client.Workspace }

func (*outerDomainWorkspace) JoinDomainCurrent(_, _ uint64, snapshot types.TS) bool {
	return snapshot == types.BuildTS(2, 0)
}

func (*outerDomainWorkspace) Readonly() bool { return true }

func setOuterDomainReader(t *testing.T, ctx *fixedStatsCompilerContext) {
	t.Helper()
	op, closeClient := client.NewTestTxnOperator(t.Context())
	t.Cleanup(closeClient)
	op.AddWorkspace(&outerDomainWorkspace{})
	ctx.GetProcess().Base.TxnOperator = op
}

// Give both sides the same set of odd keys. Min/max and NDV alone would
// also admit an unrelated table with mostly even keys.
func outerTestDistribution(table *plan.TableDef, col *plan.ColDef, rows, distinct int) *statsinfo.ExactJoinDistribution {
	oid := types.T(col.Typ.Id)
	base := uint64(1)
	if oid.IsSignedInt() {
		base += 1 << (8*oid.TypeLen() - 1)
	}
	span := 2*distinct - 1
	bitmap := bytes.Repeat([]byte{0x55}, (span+7)/8)
	bitmap[len(bitmap)-1] &= 0xff >> ((-span) & 7)
	snapshot := types.BuildTS(2, 0)
	return &statsinfo.ExactJoinDistribution{Version: statsinfo.ExactJoinDistributionVersion, IntegerDomainSnapshot: snapshot[:],
		TableVersion: table.Version, PopulationRows: uint64(rows),
		IntegerDomains: []*statsinfo.IntegerDomain{{Name: col.Name, Seqnum: col.Seqnum, TypeId: uint32(oid),
			Base: base, Span: uint32(span), Bitmap: bitmap, NonNullRows: uint64(rows)}}}
}

func outerExtremumTestBuilder(t *testing.T, name string) (*QueryBuilder, int32) {
	t.Helper()
	b, root := outerCountTestBuilder(t)
	right, agg := b.qry.Nodes[1], b.qry.Nodes[3]
	ctx := b.compCtx.(*fixedStatsCompilerContext)
	setOuterDomainReader(t, ctx)
	cache := ctx.statsCache
	for _, n := range b.qry.Nodes[:2] {
		n.Stats.TableCnt = n.Stats.Outcnt
		cache.Set(n.TableDef.TblId, &statsinfo.StatsInfo{TableName: "test", TableCnt: n.Stats.Outcnt,
			NdvMap:           map[string]float64{"k": 100},
			JoinDistribution: outerTestDistribution(n.TableDef, n.TableDef.Cols[0], int(n.Stats.Outcnt), 100)})
	}
	measure := mustBindFunction(t, b.GetContext(), name, []*plan.Expr{
		GetColExpr(right.TableDef.Cols[1].Typ, right.BindingTags[0], 1)})
	agg.AggList[0] = measure
	b.qry.Nodes[root].ProjectList[1] = GetColExpr(measure.Typ, agg.BindingTags[1], 0)
	return b, root
}

func TestOuterExtremumPushdownPreservesOutputs(t *testing.T) {
	for _, name := range []string{"min", "max"} {
		for _, variant := range []string{"plain", "filtered", "not-null-column"} {
			t.Run(name+"/"+variant, func(t *testing.T) {
				b, root := outerExtremumTestBuilder(t, name)
				join, right := b.qry.Nodes[2], b.qry.Nodes[1]
				filtered := variant == "filtered"
				if variant == "not-null-column" {
					// The binder keeps NOT NULL on MIN of a NOT NULL nullable-side
					// column; the restored reference must still be nullable.
					measure := b.qry.Nodes[3].AggList[0]
					right.TableDef.Cols[1].Typ.NotNullable = true
					measure.Typ.NotNullable = true
					measure.GetF().Args[0].Typ.NotNullable = true
				}
				if filtered {
					pred := mustBindFunction(t, b.GetContext(), "=", []*plan.Expr{
						GetColExpr(right.TableDef.Cols[1].Typ, right.BindingTags[0], 1), makePlan2Int64ConstExprWithType(5)})
					join.OnList = append(join.OnList, pred)
				}
				oldType := b.qry.Nodes[3].AggList[0].Typ
				outType := oldType
				outType.NotNullable = false
				if filtered {
					before := proto.Clone(b.qry)
					require.False(t, b.pushDownOuterCounts(root))
					require.True(t, proto.Equal(before, b.qry), "rejected rewrite must not mutate the plan")
					return
				}
				require.True(t, b.pushDownOuterCounts(root))
				restored := b.qry.Nodes[3]
				require.Equal(t, plan.Node_PROJECT, restored.NodeType)
				require.Len(t, restored.ProjectList, 2)
				require.Equal(t, outType, restored.ProjectList[1].Typ)
				ref := restored.ProjectList[1].GetCol()
				require.NotNil(t, ref, "MIN/MAX need no restoration")
				require.Equal(t, int32(0), ref.ColPos)
				require.Equal(t, restored.BindingTags[0], b.qry.Nodes[root].ProjectList[1].GetCol().RelPos)
				require.Equal(t, int32(1), b.qry.Nodes[root].ProjectList[1].GetCol().ColPos)
				require.Equal(t, outType, b.qry.Nodes[root].ProjectList[1].Typ)
				require.Equal(t, plan.Node_LEFT, join.JoinType)
				require.Len(t, join.OnList, 1)
				partial := b.qry.Nodes[join.Children[1]]
				require.Equal(t, plan.Node_AGG, partial.NodeType)
				require.Equal(t, ref.RelPos, partial.BindingTags[1])
				require.Equal(t, name, partial.AggList[0].GetF().Func.ObjName)
				require.Equal(t, oldType, partial.AggList[0].Typ)
				require.Equal(t, partial.BindingTags[0], join.OnList[0].GetF().Args[1].GetCol().RelPos)
				input := b.qry.Nodes[partial.Children[0]]
				require.Equal(t, right.NodeId, input.NodeId)
				before := proto.Clone(b.qry)
				require.False(t, b.pushDownOuterCounts(root))
				require.True(t, proto.Equal(before, b.qry), "the rewritten shape is idempotent")
			})
		}
	}
}

func TestOuterExtremumPushdownRejections(t *testing.T) {
	for _, name := range []string{"expression", "left-column", "non-pk-group", "distinct", "two-aggs", "sum",
		"retyped", "non-total", "cross-side", "small", "selective-preserved", "disabled"} {
		t.Run(name, func(t *testing.T) {
			b, root := outerExtremumTestBuilder(t, "min")
			agg, join, left, right := b.qry.Nodes[3], b.qry.Nodes[2], b.qry.Nodes[0], b.qry.Nodes[1]
			v := GetColExpr(right.TableDef.Cols[1].Typ, right.BindingTags[0], 1)
			bind := func(name string, args ...*plan.Expr) *plan.Expr {
				expr := mustBindFunction(t, b.GetContext(), name, args)
				return expr
			}
			switch name {
			case "expression":
				agg.AggList[0] = bind("min", bind("+", v, makePlan2Int64ConstExprWithType(1)))
			case "left-column":
				leftKey := GetColExpr(left.TableDef.Cols[0].Typ, left.BindingTags[0], 0)
				leftKey.Typ.NotNullable = false
				agg.AggList[0] = bind("min", leftKey)
			case "non-pk-group":
				agg.GroupBy[0] = GetColExpr(right.TableDef.Cols[0].Typ, right.BindingTags[0], 0)
			case "distinct":
				fn := agg.AggList[0].GetF()
				fn.Func.Obj = int64(uint64(fn.Func.Obj) | function.Distinct)
			case "two-aggs":
				agg.AggList = append(agg.AggList, bind("max", v))
			case "sum":
				agg.AggList[0] = bind("sum", v)
			case "retyped":
				agg.AggList[0].Typ.Id = int32(types.T_int32)
			case "non-total":
				join.OnList = append(join.OnList, DeepCopyExpr(v))
			case "cross-side":
				join.OnList = append(join.OnList, bind("<", GetColExpr(left.TableDef.Cols[0].Typ, left.BindingTags[0], 0),
					GetColExpr(right.TableDef.Cols[0].Typ, right.BindingTags[0], 0)))
			case "small":
				right.Stats.Outcnt = 1023
			case "selective-preserved":
				left.Stats.Outcnt = 1
			case "disabled":
				b.optimizerHints = &OptimizerHints{aggPushDown: 1}
			}
			before := proto.Clone(b.qry)
			require.False(t, b.pushDownOuterCounts(root))
			require.True(t, proto.Equal(before, b.qry), "rejected proposals must not mutate the plan")
		})
	}
}

type outerDomainRecorder struct {
	CompilerContext
	domains []JoinDomainDependency
}

func (r *outerDomainRecorder) RecordJoinDomain(d JoinDomainDependency) {
	r.domains = append(r.domains, d)
}

func TestCachedPlanStatsChangedRechecksBothJoinDomains(t *testing.T) {
	b, root := outerExtremumTestBuilder(t, "max")
	for _, scan := range b.qry.Nodes[:2] {
		scan.ObjRef = &plan.ObjectRef{Obj: int64(scan.TableDef.TblId)}
	}
	ctx := &outerDomainRecorder{CompilerContext: b.compCtx}
	b.compCtx = ctx
	require.True(t, b.pushDownOuterCounts(root))
	require.Len(t, ctx.domains, 2)
	p := &plan.Plan{Plan: &plan.Plan_Query{Query: b.qry}}
	changed, err := CachedPlanStatsChanged(p, ctx, ctx.domains...)
	require.NoError(t, err)
	require.False(t, changed)
	for i := range ctx.domains {
		stale := append([]JoinDomainDependency(nil), ctx.domains...)
		stale[i].analyzed = types.BuildTS(1, 0)
		changed, err = CachedPlanStatsChanged(p, ctx, stale...)
		require.NoError(t, err)
		require.True(t, changed)
	}
}

func TestOuterExtremumDomainEvidence(t *testing.T) {
	for _, tc := range []struct {
		name string
		want bool
	}{
		{"sparse subset", true}, {"different interior", false}, {"missing evidence", false},
		{"absent snapshot", false}, {"short snapshot", false}, {"long snapshot", false},
		{"stale snapshot", false}, {"no reader", false},
		{"stale version", false}, {"partial column", false}, {"same name different type", false},
		{"duplicate identity", false}, {"missing pk row", false}, {"malformed", false},
		{"nullable fact", true}, {"mostly null", false}, {"large fact", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, root := outerExtremumTestBuilder(t, "min")
			left, right := b.qry.Nodes[0], b.qry.Nodes[1]
			ls := b.getStatsInfoByTableID(left.TableDef.TblId).GetStats()
			rs := b.getStatsInfoByTableID(right.TableDef.TblId).GetStats()
			dist := rs.JoinDistribution
			key := dist.IntegerDomains[0]
			switch tc.name {
			case "sparse subset":
				key.Bitmap[0] &^= 4
			case "different interior":
				key.Bitmap[0] ^= 6 // replace 3 by 2, preserving both extrema and NDV
			case "missing evidence":
				rs.JoinDistribution = nil
			case "absent snapshot":
				dist.IntegerDomainSnapshot = nil
			case "short snapshot":
				dist.IntegerDomainSnapshot = dist.IntegerDomainSnapshot[:len(types.TS{})-1]
			case "long snapshot":
				dist.IntegerDomainSnapshot = append(dist.IntegerDomainSnapshot, 0)
			case "stale snapshot":
				dist.IntegerDomainSnapshot[0]++
			case "no reader":
				b.compCtx.GetProcess().Base.TxnOperator = nil
			case "stale version":
				right.TableDef.Version++
			case "partial column":
				key.Seqnum++
			case "same name different type":
				key.TypeId = uint32(types.T_uint32)
			case "duplicate identity":
				dist.IntegerDomains = append(dist.IntegerDomains, key)
			case "missing pk row":
				ls.JoinDistribution.IntegerDomains[0].Bitmap[0] &^= 4
			case "malformed":
				key.Bitmap = nil
			case "nullable fact", "mostly null":
				right.TableDef.Cols[0].Typ.NotNullable = false
				key.NullRows = 1000
				if tc.name == "mostly null" {
					key.NullRows = 9500
				}
				key.NonNullRows -= key.NullRows
			case "large fact":
				n := statsinfo.ExactJoinMaxRows + 1
				dist.PopulationRows, key.NonNullRows = n, n
				rs.TableCnt, right.Stats.TableCnt, right.Stats.Outcnt = float64(n), float64(n), float64(n)
			}
			ctx := &outerDomainRecorder{CompilerContext: b.compCtx}
			b.compCtx = ctx
			before := proto.Clone(b.qry)
			require.Equal(t, tc.want, b.pushDownOuterCounts(root))
			if !tc.want {
				require.True(t, proto.Equal(before, b.qry))
				require.Empty(t, ctx.domains)
				return
			}
			require.Equal(t, []JoinDomainDependency{
				{database: left.TableDef.DbId, table: left.TableDef.TblId, analyzed: types.BuildTS(2, 0)},
				{database: right.TableDef.DbId, table: right.TableDef.TblId, analyzed: types.BuildTS(2, 0)},
			}, ctx.domains)
		})
	}
}

func TestOuterExtremumCostBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		rows, groups, preserved, joined float64
		want                            bool
	}{
		// Exact join-first rows must be at least 90% of F, with a 2x partial reduction.
		{"half-groups", 1024, 512, 1024, 1536, true}, {"over-half", 1024, 513, 1024, 1535, false},
		{"fixture", 32768, 8206, 8192, 32712, true}, {"coverage-boundary", 10000, 1000, 900, 9000, true},
		{"below-coverage-boundary", 10000, 1000, 899, 8990, false},
		{"selective", 2048, 64, 4, 128, false}, {"low-match-large", 2097152, 32768, 4096, 262144, false},
		{"disjoint-equal-cardinality", 2097152, 32768, 32768, 32768, false},
		{"full-match", 2097152, 32768, 32768, 2097152, true},
		{"tiny", 1023, 1, 1023, 1023, false}, {"zero", 1024, 0, 100, 100, false},
		{"unknown", 1024, -1, 300, 1000, false}, {"nan", math.NaN(), 1, 300, 300, false},
		{"nan-preserved", 1024, 1, math.NaN(), 300, false}, {"infinite", 1024, math.Inf(1), 300, 300, false},
		{"unknown-join", 1024, 1, 300, -1, false},
		{"huge", 1024, math.MaxFloat64, math.MaxFloat64, math.MaxFloat64, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, outerExtremumCostAllows(&plan.Stats{Outcnt: tc.rows}, &plan.Stats{Outcnt: tc.preserved}, tc.groups, tc.joined))
		})
	}
	require.False(t, outerExtremumCostAllows(nil, &plan.Stats{Outcnt: 1}, 1, 1))
	require.False(t, outerExtremumCostAllows(&plan.Stats{Outcnt: 4096}, nil, 1, 1))
	// COUNT keeps its stricter gate: the fixture estimate does not admit COUNT.
	require.False(t, outerCountCostAllows(&plan.Stats{Outcnt: 32768}, &plan.Stats{Outcnt: 8192}, 8206))
}

// outerExtremumSQLPlan builds sql on the tpch mock with 1000 customers and
// 10000 orders over 1000 matching o_custkey values.
func outerExtremumSQLPlan(t *testing.T, sql string) *plan.Query {
	t.Helper()
	ctx := &fixedStatsCompilerContext{&statsCacheCompilerContext{
		MockCompilerContext: newTestCompiler(t, false), statsCache: NewStatsCache(),
	}}
	setOuterDomainReader(t, ctx)
	for _, name := range []string{"customer", "orders"} {
		table := ctx.tables[name]
		require.NotNil(t, table)
		rows := float64(1000)
		if name == "orders" {
			rows = 10000
		}
		s := &statsinfo.StatsInfo{TableCnt: rows, BlockNumber: 1, TableName: name,
			NdvMap: map[string]float64{}, SizeMap: map[string]uint64{}, DataTypeMap: map[string]uint64{},
			MinValMap: map[string]float64{}, MaxValMap: map[string]float64{}}
		key := "c_custkey"
		if name == "orders" {
			key = "o_custkey"
		}
		for i, col := range table.Cols {
			col.Seqnum = uint32(i)
			s.NdvMap[col.Name], s.SizeMap[col.Name], s.DataTypeMap[col.Name] = rows, uint64(rows*8), uint64(col.Typ.Id)
			s.MinValMap[col.Name], s.MaxValMap[col.Name] = 1, rows
			if col.Name == key {
				s.NdvMap[key], s.MaxValMap[key] = 1000, 1999
				s.JoinDistribution = outerTestDistribution(table, col, int(rows), 1000)
			}
		}
		require.NotNil(t, s.JoinDistribution)
		ctx.statsCache.Set(table.TblId, s)
	}
	stmt := mustParseStmt(t, ctx.GetContext(), sql)
	t.Cleanup(stmt.Free)
	p := mustBuildPlan(t, ctx, stmt)
	return p.GetQuery()
}

// outerExtremumAggShape reports the fact-side aggregates (directly over the
// ORDERS scan) and whether any aggregate sits above a join.
func outerExtremumAggShape(query *plan.Query) (partials []*plan.Node, final bool) {
	seen := make(map[int32]bool)
	var visit func(int32)
	visit = func(id int32) {
		if seen[id] {
			return
		}
		seen[id] = true
		n := query.Nodes[id]
		if n.NodeType == plan.Node_AGG && len(n.AggList) == 1 {
			child := query.Nodes[n.Children[0]]
			for child.NodeType == plan.Node_FILTER || child.NodeType == plan.Node_PROJECT {
				child = query.Nodes[child.Children[0]]
			}
			switch {
			case child.NodeType == plan.Node_TABLE_SCAN && child.TableDef.Name == "orders":
				partials = append(partials, n)
			case child.NodeType == plan.Node_JOIN:
				final = true
			}
		}
		for _, child := range n.Children {
			visit(child)
		}
	}
	for _, root := range query.Steps {
		visit(root)
	}
	return partials, final
}

func TestOuterExtremumSQLReachability(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		want      bool
	}{
		{"min", "select c_custkey, min(o_totalprice) from customer left join orders on c_custkey=o_custkey group by c_custkey", true},
		{"max-filtered", "select c_custkey, max(o_shippriority) from customer left join orders on c_custkey=o_custkey and o_orderkey > 10 group by c_custkey", false},
		{"selective-preserved", "select c_custkey, min(o_totalprice) from customer left join orders on c_custkey=o_custkey where c_nationkey = 5 group by c_custkey", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := outerExtremumSQLPlan(t, tc.sql)
			partials, final := outerExtremumAggShape(query)
			require.Equal(t, tc.want, len(partials) == 1, "fact-side aggregate: %s", query.String())
			require.Equal(t, !tc.want, final, "aggregate above the join: %s", query.String())
		})
	}
}

// A varchar measure goes through the rewrite unchanged: the partial
// aggregate keeps the bound MIN/MAX type and the output is its nullable form.
func TestOuterExtremumVarcharSQLPath(t *testing.T) {
	for _, tc := range []struct{ fn, col string }{{"min", "o_comment"}, {"max", "o_clerk"}} {
		t.Run(tc.fn+"/"+tc.col, func(t *testing.T) {
			query := outerExtremumSQLPlan(t, "select c_custkey, "+tc.fn+"("+tc.col+
				") as m from customer left join orders on c_custkey=o_custkey group by c_custkey")
			partials, final := outerExtremumAggShape(query)
			require.Len(t, partials, 1, "fact-side aggregate: %s", query.String())
			require.False(t, final, "aggregate above the join: %s", query.String())
			measure := partials[0].AggList[0]
			require.Equal(t, tc.fn, measure.GetF().Func.ObjName)
			require.Equal(t, int32(types.T_varchar), measure.Typ.Id)
			arg := measure.GetF().Args[0]
			require.NotNil(t, arg.GetCol())
			require.Equal(t, "orders."+tc.col, arg.GetCol().Name)
			ref := plan.Expr{Typ: arg.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}}}
			ref.Typ.NotNullable = false
			want := mustBindFunction(t, context.Background(), tc.fn, []*plan.Expr{&ref})
			out := query.Nodes[query.Steps[0]]
			require.Equal(t, plan.Node_PROJECT, out.NodeType)
			require.Len(t, out.ProjectList, 2)
			got := out.ProjectList[1].Typ
			require.Equal(t, want.Typ.Id, got.Id)
			require.Equal(t, want.Typ.Width, got.Width)
			require.Equal(t, want.Typ.Scale, got.Scale)
			require.False(t, got.NotNullable, "an outer join measure is nullable")
		})
	}
}
