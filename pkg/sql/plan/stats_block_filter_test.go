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
	"errors"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

type zoneMapStatsTestCompilerContext struct {
	*MockCompilerContext
	stats      *statsinfo.StatsInfo
	statsCache *StatsCache
	err        error
}

func (ctx *zoneMapStatsTestCompilerContext) GetStatsCache() *StatsCache {
	return ctx.statsCache
}

func TestCompoundBlockSelectivityUsesBlockCoverage(t *testing.T) {
	ctx := context.Background()
	bind := func(name string, args ...*planpb.Expr) *planpb.Expr {
		expr, err := BindFuncExprImplByPlanExpr(ctx, name, args)
		require.NoError(t, err)
		return expr
	}
	col := func(pos int32) *planpb.Expr {
		return GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 1, pos)
	}
	bound := func(v int64) *planpb.Expr { return MakePlan2Int64ConstExprWithType(v) }
	table := &planpb.TableDef{
		Pkey: &planpb.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
		Cols: []*planpb.ColDef{
			{Name: "id", Primary: true, Typ: planpb.Type{Id: int32(types.T_int64)}},
			{Name: "k", Typ: planpb.Type{Id: int32(types.T_int64)}},
		},
	}
	stats := &statsinfo.StatsInfo{ShuffleRangeMap: map[string]*statsinfo.ShuffleRange{
		"id": {Overlap: 0}, "k": {Overlap: 1},
	}}

	interval := func(pos int32, from int64) *planpb.Expr {
		lo := bind(">", col(pos), bound(from))
		hi := bind("<", col(pos), bound(from+5))
		lo.Selectivity, hi.Selectivity = 0.5, 0.5
		rangeExpr := bind("and", lo, hi)
		rangeExpr.Selectivity = 1e-8
		return rangeExpr
	}
	compound := bind("or", interval(1, 10), interval(1, 20))
	compound.Selectivity = 1e-7
	scan, pruning := estimateScanFilterBlockSelectivity(compound, table, stats, nil)
	require.Equal(t, 1.0, scan)
	require.InDelta(t, 5e-5, pruning, 1e-12)

	stats.MinValMap = map[string]float64{"k": 0}
	stats.MaxValMap = map[string]float64{"k": 1e9}
	betweenArm := func(lo int64) *planpb.Expr {
		e := bind("between", col(1), bound(lo), bound(lo+10))
		e.Selectivity = 1e-8
		return e
	}
	betweenUnion := bind("or", betweenArm(6_000_000), betweenArm(16_000_000))
	betweenUnion.Selectivity = compound.Selectivity
	scan, pruning = estimateScanFilterBlockSelectivity(betweenUnion, table, stats, nil)
	require.Equal(t, 1.0, scan)
	require.InDelta(t, 5e-5, pruning, 1e-12)

	// Top-level single BETWEEN and IN_RANGE on an unsorted high-overlap column
	// must estimate the same broad block coverage as equivalent >= AND <=.
	singleBetween := betweenArm(36_000_000)
	scan, pruning = estimateScanFilterBlockSelectivity(singleBetween, table, stats, nil)
	require.Equal(t, 1.0, scan)
	require.InDelta(t, 5e-6, pruning, 1e-12)

	singleInRange := makeInRangeExpr(col(1), bound(36_000_000), bound(36_000_100), 3)
	singleInRange.Selectivity = 1e-8
	scan, pruning = estimateScanFilterBlockSelectivity(singleInRange, table, stats, nil)
	require.Equal(t, 1.0, scan)
	require.InDelta(t, 5e-6, pruning, 1e-12)

	// Ordered PK column still uses narrow layout selectivity for single BETWEEN.
	orderedBetween := bind("between", col(0), bound(36_000_000), bound(36_000_100))
	orderedBetween.Selectivity = 1e-8
	scan, pruning = estimateScanFilterBlockSelectivity(orderedBetween, table, stats, nil)
	require.Equal(t, orderedBetween.Selectivity, scan)
	require.Equal(t, orderedBetween.Selectivity, pruning)

	// Reversed and point native BETWEEN intervals retain fallback/narrow coverage.
	reversedBetween := bind("between", col(1), bound(500_000_000), bound(499_999_990))
	reversedBetween.Selectivity = 1e-8
	require.Equal(t, 1e-8, rangeScanBoundSelectivity(reversedBetween.GetF(), stats, "k", 1e-8))
	scan, pruning = estimateScanFilterBlockSelectivity(reversedBetween, table, stats, nil)
	require.InDelta(t, 5e-6, scan, 1e-12)
	require.InDelta(t, 5e-6, pruning, 1e-12)
	pointBetween := bind("between", col(1), bound(500_000_000), bound(500_000_000))
	pointBetween.Selectivity = 1e-8
	require.Equal(t, 1e-8, rangeScanBoundSelectivity(pointBetween.GetF(), stats, "k", 1e-8))
	scan, pruning = estimateScanFilterBlockSelectivity(pointBetween, table, stats, nil)
	require.InDelta(t, 5e-6, scan, 1e-12)
	require.InDelta(t, 5e-6, pruning, 1e-12)

	// Wide BIGINT endpoints that collide in float64 still use range bound coverage.
	wideLo := int64(4611686018427387905)
	stats.MinValMap["k"] = 0
	stats.MaxValMap["k"] = float64(wideLo) * 2
	wideUnion := bind("or", betweenArm(wideLo), betweenArm(wideLo+4096))
	wideUnion.Selectivity = compound.Selectivity
	scan, _ = estimateScanFilterBlockSelectivity(wideUnion, table, stats, nil)
	require.Equal(t, 1.0, scan)

	// Ordered point probes and ordered intervals keep layout estimates.
	a, b := bind("=", col(0), bound(10)), bind("=", col(0), bound(20))
	a.Selectivity, b.Selectivity = 0.001, 0.001
	points := bind("or", a, b)
	points.Selectivity = 0.002
	scan, _ = estimateScanFilterBlockSelectivity(points, table, stats, nil)
	require.Equal(t, 0.002, scan)

	ordered := bind("or", interval(0, 10), interval(0, 20))
	ordered.Selectivity = compound.Selectivity
	scan, _ = estimateScanFilterBlockSelectivity(ordered, table, stats, nil)
	require.Equal(t, ordered.Selectivity, scan)

	// Mixed-column OR retains existing estimate.
	mixed := bind("or", interval(1, 10), bind("and", a, interval(1, 20)))
	mixed.Selectivity = compound.Selectivity
	scan, _ = estimateScanFilterBlockSelectivity(mixed, table, stats, nil)
	require.Equal(t, estimateFilterBlockSelectivity(ctx, mixed, table, stats), scan)
}

func newRangeORPlanContext(tb testing.TB, typ types.T, maxValue float64) (*zoneMapStatsTestCompilerContext, *statsinfo.StatsInfo) {
	tb.Helper()
	mock := NewMockCompilerContext(false)
	table := mock.tables["nation"]
	table.TblId = 42001
	pos := -1
	for i, col := range table.Cols {
		if col.Name == "n_regionkey" {
			pos = i
			break
		}
	}
	require.GreaterOrEqual(tb, pos, 0)
	table.Cols[pos].Typ.Id = int32(typ)
	mock.objects["nation"].Obj = int64(table.TblId)
	stats := NewStatsInfo()
	stats.TableCnt, stats.BlockNumber = 10_000_000, 1_228
	stats.DataTypeMap["n_regionkey"] = uint64(typ)
	stats.MinValMap["n_regionkey"], stats.MaxValMap["n_regionkey"] = 0, maxValue
	stats.ShuffleRangeMap["n_regionkey"] = &statsinfo.ShuffleRange{Overlap: 0.99}
	cache := NewStatsCache()
	cache.Set(table.TblId, stats)
	return &zoneMapStatsTestCompilerContext{
		MockCompilerContext: mock,
		stats:               stats,
		statsCache:          cache,
	}, stats
}

func TestPlanScanKeepsRangeORBlockFilter(t *testing.T) {
	regular, stats := newRangeORPlanContext(t, types.T_int32, 1e9)
	wide, _ := newRangeORPlanContext(t, types.T_int64, 1<<63)
	// Each pair of bounds near 2^62 rounds to the same float64.
	widePredicate := func(width int64) string {
		const first int64 = 1<<62 + 1
		return fmt.Sprintf("(n_regionkey between %d and %d) or (n_regionkey between %d and %d)",
			first, first+width, first+4096, first+4096+width)
	}
	for _, tc := range []struct {
		ctx             *zoneMapStatsTestCompilerContext
		name, predicate string
		broadScan       bool
	}{
		{regular, "open ranges", "(n_regionkey > 499999990 and n_regionkey < 500000000) or (n_regionkey > 749999990 and n_regionkey < 750000000)", true},
		{regular, "closed ranges", "(n_regionkey between 499999991 and 499999999) or (n_regionkey between 749999991 and 749999999)", true},
		{regular, "domain edges", "(n_regionkey between 1 and 9) or (n_regionkey between 999999991 and 999999999)", false},
		{regular, "point ranges", "(n_regionkey between 499999991 and 499999991) or (n_regionkey between 749999991 and 749999991)", false},
		{regular, "single interior range", "n_regionkey between 499999991 and 499999999", true},
		{regular, "single domain edge", "n_regionkey between 1 and 9", false},
		{regular, "single point range", "n_regionkey between 499999991 and 499999991", false},
		{wide, "distinct BIGINT bounds", widePredicate(8), true},
		{wide, "point BIGINT bounds", widePredicate(0), false},
		{wide, "single wide BIGINT range", fmt.Sprintf("n_regionkey between %d and %d", int64(1<<62+1), int64(1<<62+9)), true},
		{wide, "single wide BIGINT point", fmt.Sprintf("n_regionkey between %d and %d", int64(1<<62+1), int64(1<<62+1)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(tc.ctx.GetContext(), "select n_regionkey from nation where "+tc.predicate, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(tc.ctx, stmt, false)
			require.NoError(t, err)
			var scan *planpb.Node
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType == planpb.Node_TABLE_SCAN {
					scan = node
					break
				}
			}
			require.NotNil(t, scan)
			if tc.broadScan {
				require.GreaterOrEqual(t, scan.Stats.BlockNum, int32(stats.BlockNumber))
				require.Equal(t, stats.TableCnt, scan.Stats.Cost)
			} else {
				require.EqualValues(t, 1, scan.Stats.BlockNum)
			}
			require.Less(t, scan.Stats.Outcnt, 1.0)
			require.Len(t, scan.FilterList, 1)
			require.Len(t, scan.BlockFilterList, 1, "object overlap must not discard block zonemap pruning")
			require.True(t, blockFilterSemanticallyEquivalent(scan.FilterList[0], scan.BlockFilterList[0]))
		})
	}
}

func TestOpenRangeBlockCoverageAtRoundedDomain(t *testing.T) {
	// Every block can contain a value strictly inside these ranges even
	// when the recorded column min and max round to the same float64.
	const unsigned = uint64(1) << 63
	clock := int64(types.DatetimeFromClock(2026, 12, 3, 0, 0, 0, 0))
	decimal64 := func(v uint64) *planpb.Expr {
		return MakePlan2Decimal64ExprWithType(types.Decimal64(v), &planpb.Type{Id: int32(types.T_decimal64), Width: 18, Scale: 1})
	}
	decimal128 := func(v uint64) *planpb.Expr {
		return MakePlan2Decimal128ExprWithType(types.Decimal128{B0_63: v}, &planpb.Type{Id: int32(types.T_decimal128), Width: 20, Scale: 2})
	}
	for _, tc := range []struct {
		name   string
		bucket float64
		lo, hi *planpb.Expr
	}{
		{"negative bigint", -1 << 62, MakePlan2Int64ConstExprWithType(-1<<62 - 9), MakePlan2Int64ConstExprWithType(-1<<62 - 1)},
		{"unsigned bigint", 1 << 63, makePlan2Uint64ConstExprWithType(unsigned + 1), makePlan2Uint64ConstExprWithType(unsigned + 9)},
		{"datetime", float64(clock), makePlan2DateTimeConstExprWithType(clock + 1), makePlan2DateTimeConstExprWithType(clock + 3)},
		{"decimal scales", 1 << 54, decimal64(180143985094819841), decimal128(1801439850948198490)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stats := NewStatsInfo()
			stats.MinValMap["k"], stats.MaxValMap["k"] = tc.bucket, tc.bucket
			col := GetColExpr(tc.hi.Typ, 1, 0)
			const fallback = 0.001
			coverage := func(lo, hi *planpb.Expr) float64 {
				return rangeScanBoundSelectivity(makeInRangeExpr(col, lo, hi, 3).GetF(), stats, "k", fallback)
			}
			require.Equal(t, 1.0, coverage(tc.lo, tc.hi))
			require.Equal(t, fallback, coverage(tc.hi, tc.lo))
			require.Equal(t, fallback, coverage(tc.lo, tc.lo))
		})
	}

	// Nil decimal payload literals must fail safely without panicking.
	_, ok := rangeLiteralAsFloat64(&planpb.Expr{
		Typ:  planpb.Type{Id: int32(types.T_decimal64), Scale: 2},
		Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Decimal64Val{Decimal64Val: nil}}},
	}, types.T_decimal64)
	require.False(t, ok)
	_, ok = rangeLiteralAsFloat64(&planpb.Expr{
		Typ:  planpb.Type{Id: int32(types.T_decimal128), Scale: 2},
		Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Decimal128Val{Decimal128Val: nil}}},
	}, types.T_decimal128)
	require.False(t, ok)
}

func TestMissingStatsPreservesExistingBlockFilters(t *testing.T) {
	ctx := context.Background()
	bind := func(name string, args ...*planpb.Expr) *planpb.Expr {
		expr, err := BindFuncExprImplByPlanExpr(ctx, name, args)
		require.NoError(t, err)
		return expr
	}
	intCol := GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 1, 0)
	strCol := GetColExpr(planpb.Type{Id: int32(types.T_varchar)}, 1, 1)
	compoundCol := GetColExpr(planpb.Type{Id: int32(types.T_varchar)}, 1, 2)
	for _, tc := range []struct {
		name     string
		statsErr bool
		disabled bool
		ordinary bool
	}{
		{name: "missing"}, {name: "error", statsErr: true}, {name: "disabled", disabled: true},
		{name: "ordinary", ordinary: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			compCtx := &zoneMapStatsTestCompilerContext{MockCompilerContext: &MockCompilerContext{ctx: ctx}}
			if tc.statsErr {
				compCtx.err = errors.New("statistics unavailable")
			}
			builder := NewQueryBuilder(planpb.Query_SELECT, compCtx, false, false)
			builder.optimizerHints = &OptimizerHints{}
			if tc.disabled {
				builder.optimizerHints.blockFilter = 2
			}
			prefix := func(value string) *planpb.Expr {
				return bind("prefix_eq", strCol, MakePlan2StringConstExprWithType(value))
			}
			oldA := prefix("existing")
			oldB := bind("prefix_eq", compoundCol, MakePlan2StringConstExprWithType("composite"))
			oldList := []*planpb.Expr{oldA, oldB}
			newPrefix := prefix("new")
			newPrefixIn := builder.replaceNonEqualCondition(
				&planpb.IndexDef{Parts: []string{"k", catalog.CreateAlias(catalog.CPrimaryKeyColName)}},
				makeStringInFilterExpr(1, 1, "a", "b"), 1, makeTestIndexTableDef(),
			)
			require.Equal(t, "prefix_in", newPrefixIn.GetF().Func.ObjName)
			simple := bind("=", intCol, MakePlan2Int64ConstExprWithType(7))
			volatile := bind(">", intCol, bind("rand"))
			node := &planpb.Node{
				NodeType: planpb.Node_TABLE_SCAN,
				ObjRef:   &planpb.ObjectRef{Obj: 42},
				TableDef: &planpb.TableDef{Name: catalog.IndexTableNamePrefix + "test", Pkey: &planpb.PrimaryKeyDef{PkeyColName: "compound", Names: []string{"id", "other"}},
					Name2ColIndex: map[string]int32{"id": 0, "k": 1, "compound": 2, "other": 3},
					Cols:          []*planpb.ColDef{{Name: "id", Typ: intCol.Typ}, {Name: "k", Typ: strCol.Typ}, {Name: "compound", Typ: compoundCol.Typ}, {Name: "other", Typ: intCol.Typ}}},
				BindingTags: []int32{1}, FilterList: []*planpb.Expr{simple, newPrefix, newPrefixIn, volatile}, BlockFilterList: oldList,
			}
			if tc.ordinary {
				node.TableDef.Name = "ordinary"
			}
			for range 2 {
				require.Equal(t, DefaultStats(), calcScanStats(node, builder))
				if tc.disabled {
					require.Empty(t, node.BlockFilterList)
				} else {
					want := []*planpb.Expr{oldA, oldB, simple}
					if !tc.ordinary {
						want = append(want, newPrefix, newPrefixIn)
					}
					require.Len(t, node.BlockFilterList, len(want))
					for _, expected := range want {
						found := false
						for _, actual := range node.BlockFilterList {
							found = found || blockFilterSemanticallyEquivalent(expected, actual)
						}
						require.True(t, found, "existing and simple filters must survive")
					}
				}
				require.Equal(t, []*planpb.Expr{simple, newPrefix, newPrefixIn, volatile}, node.FilterList)
				require.Equal(t, []*planpb.Expr{oldA, oldB}, oldList, "must not overwrite a shared input slice")
			}
		})
	}
}

func (ctx *zoneMapStatsTestCompilerContext) Stats(*ObjectRef, *Snapshot) (*statsinfo.StatsInfo, error) {
	return ctx.stats, ctx.err
}

// 真实解析/绑定路径：直列常量 IN 应准入，子查询 IN 不属于该安全域。
func TestPlanNonPrimaryInBlockFilters(t *testing.T) {
	for _, tc := range []struct {
		sql            string
		scans, filters int
	}{
		{"select n_name from nation where n_name in ('2024.12', '2025.12')", 1, 1},
		{"select n_name from nation where n_name in (null, '2025.12', '2024.12', '2025.12')", 1, 1},
		{"select n_regionkey from nation where n_regionkey in (1, 3)", 1, 1},
		{"select n_name from nation where n_name in (select n_name from nation2)", 2, 0},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			mock := NewMockCompilerContext(false)
			// 避免通用 mock 的 map 遍历序号落入系统表保留 ID。
			mock.tables["nation"].TblId = 42001
			mock.tables["nation2"].TblId = 42002
			ctx := &zoneMapStatsTestCompilerContext{MockCompilerContext: mock, stats: &statsinfo.StatsInfo{
				TableCnt: 60000, BlockNumber: 9,
				ShuffleRangeMap: map[string]*statsinfo.ShuffleRange{"n_name": {Overlap: 1}, "n_regionkey": {Overlap: 1}},
			}}
			stmt, err := mysql.ParseOne(ctx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			scans, filters := 0, 0
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType != planpb.Node_TABLE_SCAN {
					continue
				}
				scans++
				for _, filter := range node.BlockFilterList {
					if filter.GetF().GetFunc().GetObjName() == "in" {
						filters++
						require.NotNil(t, filter.GetF().Args[0].GetCol())
						require.True(t, isRuntimeConstExpr(filter.GetF().Args[1]))
					}
				}
			}
			require.Equal(t, tc.scans, scans)
			require.Equal(t, tc.filters, filters)
		})
	}
}

func TestCalcScanStatsSimpleBlockFilters(t *testing.T) {
	ctx := context.Background()
	bind := func(name string, args ...*planpb.Expr) *planpb.Expr {
		expr, err := BindFuncExprImplByPlanExpr(ctx, name, args)
		require.NoError(t, err)
		return expr
	}
	column := func(pos int32) *planpb.Expr {
		return GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 1, pos)
	}
	bound := func(value int64) *planpb.Expr { return MakePlan2Int64ConstExprWithType(value) }
	rangeExpr := func() *planpb.Expr { return bind("between", column(1), bound(100), bound(150)) }
	inList := func(items ...*planpb.Expr) *planpb.Expr {
		return bind("in", column(1), &planpb.Expr{Typ: column(1).Typ, Expr: &planpb.Expr_List{
			List: &planpb.ExprList{List: items},
		}})
	}
	inExpr := func() *planpb.Expr { return inList(bound(100), bound(150)) }
	null := &planpb.Expr{Typ: column(1).Typ, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Isnull: true}}}
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB())
	})
	inVector := func(values []int64) *planpb.Expr {
		v := vector.NewVec(types.T_int64.ToType())
		defer v.Free(mp)
		require.NoError(t, vector.AppendFixedList(v, values, nil, mp))
		data, err := v.MarshalBinary()
		require.NoError(t, err)
		return MakeInExpr(ctx, column(1), int32(len(values)), data, false)
	}

	type testCase struct {
		name         string
		expr         func() *planpb.Expr
		hints        *OptimizerHints
		overlap      *statsinfo.ShuffleRange
		missingStats bool
		statsErr     bool
		want         bool
	}
	tests := []testCase{
		{name: "in full overlap", expr: inExpr, overlap: &statsinfo.ShuffleRange{Overlap: 1}, want: true},
		{name: "in vector", expr: func() *planpb.Expr { return inVector([]int64{100, 150}) }, want: true},
		{name: "in empty vector", expr: func() *planpb.Expr { return inVector(nil) }, want: true},
		{name: "in missing stats", expr: inExpr, missingStats: true, want: true},
		{name: "in stats error", expr: inExpr, statsErr: true, want: true},
		{name: "in disabled", expr: inExpr, hints: &OptimizerHints{blockFilter: 2}},
		{name: "in missing disabled", expr: inExpr, missingStats: true, hints: &OptimizerHints{blockFilter: 2}},
		{name: "in nullable list", expr: func() *planpb.Expr { return inList(null, bound(100)) }, want: true},
		{name: "in all null", expr: func() *planpb.Expr { return inList(null) }, want: true},
		{name: "in parameter list", expr: func() *planpb.Expr {
			return inList(bound(100), &planpb.Expr{Typ: column(1).Typ, Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}}})
		}, want: true},
		{name: "in correlated list", expr: func() *planpb.Expr { return inList(bound(100), column(0)) }},
		{name: "in volatile list", expr: func() *planpb.Expr { return inList(bind("rand"), bound(100)) }},
		{name: "in computed column", expr: func() *planpb.Expr {
			return bind("in", bind("+", column(1), bound(1)), inExpr().GetF().Args[1])
		}},
		{name: "not in", expr: func() *planpb.Expr { return bind("not", inExpr()) }},
		{name: "missing overlap", expr: rangeExpr, want: true},
		{name: "full overlap", expr: rangeExpr, overlap: &statsinfo.ShuffleRange{Overlap: 1}, want: true},
		{name: "default hints", expr: rangeExpr, hints: &OptimizerHints{}, want: true},
		{name: "unrelated hint", expr: rangeExpr, hints: &OptimizerHints{execType: 2}, want: true},
		{name: "forced", expr: rangeExpr, hints: &OptimizerHints{blockFilter: 1}, want: true},
		{name: "disabled", expr: rangeExpr, hints: &OptimizerHints{blockFilter: 2}},
		{name: "missing stats", expr: rangeExpr, missingStats: true, want: true},
		{name: "stats error", expr: rangeExpr, statsErr: true, want: true},
		{name: "missing stats disabled", expr: rangeExpr, missingStats: true, hints: &OptimizerHints{blockFilter: 2}},
		{name: "primary control", expr: func() *planpb.Expr { return bind("between", column(0), bound(100), bound(150)) }, want: true},
		{name: "column comparison", expr: func() *planpb.Expr { return bind("=", column(1), column(0)) }},
		{name: "column arithmetic", expr: func() *planpb.Expr { return bind(">", bind("+", column(1), bound(1)), bound(150)) }},
		{name: "forced column arithmetic", expr: func() *planpb.Expr { return bind(">", bind("+", column(1), bound(1)), bound(150)) }, hints: &OptimizerHints{blockFilter: 1}, want: true},
		{name: "unsupported function", expr: func() *planpb.Expr { return bind(">", bind("sin", column(1)), bound(0)) }, hints: &OptimizerHints{blockFilter: 1}},
		{name: "volatile bound", expr: func() *planpb.Expr { return bind(">", column(1), bind("rand")) }, hints: &OptimizerHints{blockFilter: 1}},
		{name: "constant bound expression", expr: func() *planpb.Expr { return bind(">", column(1), bind("+", bound(99), bound(1))) }, want: true},
		{name: "parameter bound", expr: func() *planpb.Expr {
			return bind(">", column(1), &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_int64)}, Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}}})
		}, want: true},
		{name: "in range", expr: func() *planpb.Expr {
			return bind("in_range", column(1), bound(100), bound(150), MakePlan2Uint8ConstExprWithType(0))
		}, want: true},
		{name: "commuted equality", expr: func() *planpb.Expr { return bind("=", bound(100), column(1)) }, want: true},
		{name: "commuted inequality", expr: func() *planpb.Expr { return bind("<", bound(100), column(1)) }, want: true},
		{name: "eq", expr: func() *planpb.Expr { return bind("=", column(1), bound(100)) }, want: true},
		{name: "lt", expr: func() *planpb.Expr { return bind("<", column(1), bound(100)) }, want: true},
		{name: "le", expr: func() *planpb.Expr { return bind("<=", column(1), bound(100)) }, want: true},
		{name: "gt", expr: func() *planpb.Expr { return bind(">", column(1), bound(100)) }, want: true},
		{name: "ge", expr: func() *planpb.Expr { return bind(">=", column(1), bound(100)) }, want: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stats := &statsinfo.StatsInfo{
				TableCnt: 60000, BlockNumber: 9,
				ShuffleRangeMap: map[string]*statsinfo.ShuffleRange{"k": test.overlap},
			}
			if test.missingStats {
				stats = nil
			}
			compCtx := &zoneMapStatsTestCompilerContext{
				MockCompilerContext: &MockCompilerContext{ctx: ctx},
				stats:               stats,
			}
			if test.statsErr {
				compCtx.err = errors.New("statistics unavailable")
			}
			builder := NewQueryBuilder(planpb.Query_SELECT, compCtx, false, false)
			builder.optimizerHints = test.hints
			filter := test.expr()
			// 固定行选择率，使普通列在缺失/高 overlap 时得到块选择率 1。
			filter.Selectivity = 0.5
			node := &planpb.Node{
				NodeType: planpb.Node_TABLE_SCAN,
				ObjRef:   &planpb.ObjectRef{Obj: 42},
				TableDef: &planpb.TableDef{
					TblId: 42, Name: "non_primary_zonemap",
					Pkey: &planpb.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
					Cols: []*planpb.ColDef{
						{Name: "id", Primary: true, Typ: planpb.Type{Id: int32(types.T_int64)}},
						{Name: "k", Seqnum: 1, Typ: planpb.Type{Id: int32(types.T_int64)}},
					},
				},
				FilterList: []*planpb.Expr{filter},
			}
			for range 2 {
				actual := calcScanStats(node, builder)
				if test.missingStats || test.statsErr {
					require.Equal(t, DefaultStats(), actual, "准入不能伪造统计")
				} else {
					blockSel := estimateFilterBlockSelectivity(ctx, filter, node.TableDef, stats)
					require.Equal(t, 60000*blockSel, actual.Cost, "不能靠降低估算成本绕过准入")
				}
				if test.want {
					require.Len(t, node.BlockFilterList, 1, "重复计算不能丢失或重复添加谓词")
					require.True(t, blockFilterSemanticallyEquivalent(filter, node.BlockFilterList[0]))
					require.NotSame(t, filter, node.BlockFilterList[0])
				} else {
					require.Empty(t, node.BlockFilterList)
				}
				require.Same(t, filter, node.FilterList[0], "行过滤必须保留")
			}
		})
	}
}
