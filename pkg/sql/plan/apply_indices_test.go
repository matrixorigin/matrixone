// Copyright 2024 Matrix Origin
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
	"context"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeleteSelectiveBackfillKeepsIndexJoinAtScale(t *testing.T) {
	for _, tc := range []struct {
		name            string
		tableCnt        float64
		value           int32
		equalityOnly    bool
		bound, total    uint64
		wantSelectivity float64
		wantIndex       bool
	}{
		{name: "small table", tableCnt: 10_000, value: 500, wantSelectivity: 0.5, wantIndex: true},
		{name: "rare prefix", tableCnt: 100_000, value: 500, wantSelectivity: 240.0 / 100_000, wantIndex: true},
		{name: "large table", tableCnt: 999_999, value: 500, wantSelectivity: 240.0 / 999_999, wantIndex: true},
		{name: "hot prefix", tableCnt: 100_000, value: 1, equalityOnly: true, wantSelectivity: 0.5},
		// Without a usable ANALYZE summary, vary only the snapshot observation.
		{name: "all physical rows", tableCnt: 100_000, value: 1, bound: 250_000, total: 250_000, wantSelectivity: 0.5},
		{name: "broad after update", tableCnt: 100_000, value: 1, bound: 75_000, total: 100_000, wantSelectivity: 0.5},
		{name: "rare after update", tableCnt: 100_000, value: 1, bound: 350, total: 100_000, wantSelectivity: 0.0035, wantIndex: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true)
			addIndexHintChoiceTableForTest(mock)
			boundCtx := &equalityBoundContext{CompilerContext: mock.CurrentContext()}
			builder := NewQueryBuilder(planpb.Query_SELECT, boundCtx, false, true)
			bindCtx := NewBindContext(builder, nil)
			objRef, tableDef, err := builder.compCtx.Resolve("tpch", "index_hint_t", nil)
			require.NoError(t, err)

			tag := builder.genNewBindTag()
			intType := planpb.Type{Id: int32(types.T_int32)}
			newFilter := func(colPos int32, op string, value int32) *planpb.Expr {
				return &planpb.Expr{
					Typ: planpb.Type{Id: int32(types.T_bool)},
					Expr: &planpb.Expr_F{F: &planpb.Function{
						Func: &planpb.ObjectRef{ObjName: op},
						Args: []*planpb.Expr{
							{Typ: intType, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: tag, ColPos: colPos, Name: tableDef.Cols[colPos].Name}}},
							{Typ: intType, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_I32Val{I32Val: value}}}},
						},
					}},
				}
			}
			if tc.total != 0 {
				boundCtx.rows, boundCtx.total = tc.bound, tc.total
			} else {
				rareHash := indexPrefixHashForTest(t, builder, newFilter(1, "=", 500).GetF().Args[1])
				hotHash := indexPrefixHashForTest(t, builder, newFilter(1, "=", 1).GetF().Args[1])
				boundCtx.frequencies = engine.IndexPrefixFrequencies{
					"a": {Rows: uint64(tc.tableCnt), Frequent: map[uint64]uint64{
						rareHash: 240, hotHash: uint64(tc.tableCnt) - 240,
					}},
				}
			}

			eq := newFilter(1, "=", tc.value)
			eq.Selectivity = 0.5
			residual := newFilter(2, "<", 500)
			residual.Selectivity = 0.501
			filters := []*planpb.Expr{eq, residual}
			scanSelectivity := 0.2505
			if tc.equalityOnly {
				// Isolate the broad equality decision from the range-index fallback.
				filters = []*planpb.Expr{eq}
				scanSelectivity = 0.9976
			}
			stats := &planpb.Stats{
				TableCnt: tc.tableCnt, Cost: tc.tableCnt,
				Outcnt: scanSelectivity * tc.tableCnt, Selectivity: scanSelectivity,
				BlockNum: int32(tc.tableCnt/8192 + 1),
			}
			node := &planpb.Node{
				NodeType:    planpb.Node_TABLE_SCAN,
				ObjRef:      objRef,
				TableDef:    tableDef,
				BindingTags: []int32{tag},
				FilterList:  filters,
				Stats:       stats,
			}
			eq.Selectivity = builder.tightenIndexedEquality(node, eq, tc.tableCnt)
			require.InDelta(t, tc.wantSelectivity, eq.Selectivity, 1e-12)

			scanID := builder.appendNode(node, bindCtx)
			// appendNode derives stats; restore the controlled estimate under test.
			node.Stats = stats
			colRefCnt := map[[2]int32]int{{tag, 0}: 1, {tag, 1}: 1, {tag, 2}: 1, {tag, 3}: 1}
			rootID := builder.applyIndicesForFiltersRegularIndexCandidates(scanID, node, colRefCnt, nil, nil, true)
			hasIndexJoin := false
			for _, planNode := range builder.qry.Nodes {
				if planNode.NodeType == planpb.Node_JOIN && planNode.JoinType == planpb.Node_INDEX {
					hasIndexJoin = true
					break
				}
			}
			require.Equal(t, tc.wantIndex, hasIndexJoin)
			if tc.wantIndex {
				require.NotEqual(t, scanID, rootID)
			} else {
				require.Equal(t, scanID, rootID)
			}
		})
	}
}

func TestUniqueIndexOrOfNarrowIntegerRanges(t *testing.T) {
	mock := NewMockOptimizer(true)
	table := mock.ctxt.tables["single_idx_t"]
	index := table.Indexes[0]
	index.Unique = true
	index.IndexName = "uk_val"

	bounds := [...]int{15_000_000, 25_000_000, 35_000_000, 45_000_000, 55_000_000,
		65_000_000, 75_000_000, 85_000_000, 95_000_000, 5_000_000}
	arms := make([]string, 0, len(bounds))
	for _, upper := range bounds {
		arms = append(arms, fmt.Sprintf("(val < %d and val > %d)", upper, upper-10))
	}
	sql := "select id, val from single_idx_t force index(uk_val) where " + strings.Join(arms, " or ")
	queryPlan, err := runOneStmt(mock, t, sql)
	require.NoError(t, err)
	indexScan := findFirstIndexScanNode(queryPlan)
	require.NotNil(t, indexScan, "the ten narrow ranges must drive the unique index")
	require.Equal(t, "uk_val", indexScan.IndexScanInfo.IndexName)
	require.Len(t, indexScan.FilterList, 1)
	require.Equal(t, "or", indexScan.FilterList[0].GetF().Func.ObjName)
	var countRanges func(*planpb.Expr) int
	countRanges = func(expr *planpb.Expr) int {
		fn := expr.GetF()
		require.NotNil(t, fn)
		if fn.Func.ObjName == "in_range" {
			return 1
		}
		require.Equal(t, "or", fn.Func.ObjName)
		count := 0
		for _, arm := range fn.Args {
			count += countRanges(arm)
		}
		return count
	}
	require.Equal(t, 10, countRanges(indexScan.FilterList[0]))
	var originalResidual bool
	for _, node := range queryPlan.GetQuery().Nodes {
		if node.NodeType != planpb.Node_TABLE_SCAN || node.IndexScanInfo.IsIndexScan || node.TableDef == nil || node.TableDef.Name != "single_idx_t" {
			continue
		}
		require.Len(t, node.FilterList, 1, "index candidates must not become executable base filters")
		fn := node.FilterList[0].GetF()
		originalResidual = fn != nil && fn.Func.ObjName == "or" && len(fn.Args) > 0 &&
			fn.Args[0].GetF() != nil && fn.Args[0].GetF().Func.ObjName == "and"
	}
	require.True(t, originalResidual, "the original SQL comparisons must remain exact residuals")

	mixedPlan, err := runOneStmt(mock, t,
		"select id from single_idx_t where (val > 9 and val < 20) or (id > 20 and id < 30)")
	require.NoError(t, err)
	require.Empty(t, findFirstIndexScanName(mixedPlan),
		"an OR arm on a different column cannot be served by the val index")

	// Helper to assert no expr tree contains a synthesized in_range function.
	var containsInRange func(*planpb.Expr) bool
	containsInRange = func(expr *planpb.Expr) bool {
		if expr == nil || expr.GetF() == nil {
			return false
		}
		fn := expr.GetF()
		if fn.Func != nil && fn.Func.ObjName == "in_range" {
			return true
		}
		for _, arg := range fn.Args {
			if containsInRange(arg) {
				return true
			}
		}
		return false
	}

	// Equality wins: unselected synthesized or(in_range, ...) must NEVER leak
	// into the winning index scan's FilterList or base scan's FilterList.
	eqWinsPlan, err := runOneStmt(mock, t,
		"select id, val from single_idx_t force index(uk_val) where val = 15 and ((val > 10 and val < 20) or (val > 30 and val < 40))")
	require.NoError(t, err)
	eqIdxScan := findFirstIndexScanNode(eqWinsPlan)
	require.NotNil(t, eqIdxScan)
	require.Equal(t, "uk_val", eqIdxScan.IndexScanInfo.IndexName)
	for _, f := range eqIdxScan.FilterList {
		require.False(t, containsInRange(f), "unselected synthesized in_range must not leak into winning equality index scan")
	}
	for _, node := range eqWinsPlan.GetQuery().Nodes {
		if node.NodeType == planpb.Node_TABLE_SCAN && !node.IndexScanInfo.IsIndexScan {
			for _, f := range node.FilterList {
				require.False(t, containsInRange(f), "synthesized in_range must not leak into base scan")
			}
		}
	}

	// IGNORE INDEX prevents index use and leaves no synthesized in_range on base scan.
	ignorePlan, err := runOneStmt(mock, t,
		"select id, val from single_idx_t ignore index(uk_val) where (val > 10 and val < 20) or (val > 30 and val < 40)")
	require.NoError(t, err)
	require.Empty(t, findFirstIndexScanName(ignorePlan))
	for _, node := range ignorePlan.GetQuery().Nodes {
		if node.NodeType == planpb.Node_TABLE_SCAN {
			for _, f := range node.FilterList {
				require.False(t, containsInRange(f))
			}
		}
	}

	// Covering index scan on OR ranges: uses or(in_range, ...) as leading filter
	// and keeps the original OR as residual with Selectivity = 1 (no double-counting).
	coverPlan, err := runOneStmt(mock, t,
		"select val from single_idx_t force index(uk_val) where (val >= -100 and val <= -50) or (val > 10 and val < 20)")
	require.NoError(t, err)
	coverScan := findFirstIndexScanNode(coverPlan)
	require.NotNil(t, coverScan)
	require.Equal(t, "uk_val", coverScan.IndexScanInfo.IndexName)
	require.Len(t, coverScan.FilterList, 2)
	require.Equal(t, 2, countRanges(coverScan.FilterList[0]))
	require.False(t, containsInRange(coverScan.FilterList[1]), "covering residual must be the original SQL OR")
	require.Equal(t, 1.0, coverScan.FilterList[1].Selectivity, "covering residual must not double-count selectivity")

	// Covering index scan when equality wins: no synthesized in_range in FilterList.
	coverEqPlan, err := runOneStmt(mock, t,
		"select val from single_idx_t force index(uk_val) where val = 15 and ((val > 10 and val < 20) or (val > 30 and val < 40))")
	require.NoError(t, err)
	coverEqScan := findFirstIndexScanNode(coverEqPlan)
	require.NotNil(t, coverEqScan)
	for _, f := range coverEqScan.FilterList {
		require.False(t, containsInRange(f), "covering equality scan must not receive unselected synthesized in_range")
	}

	// Out-of-domain / fractional bounds on integer unique column must be rejected
	// by bound normalization rather than synthesizing an imprecise in_range.
	nonIntPlan, err := runOneStmt(mock, t,
		"select id, val from single_idx_t force index(uk_val) where (val > 10.5 and val < 20.5) or (val > 30.5 and val < 40.5)")
	require.NoError(t, err)
	for _, node := range nonIntPlan.GetQuery().Nodes {
		if node.NodeType == planpb.Node_TABLE_SCAN {
			for _, f := range node.FilterList {
				require.False(t, containsInRange(f), "fractional bounds must not synthesize integer in_range")
			}
		}
	}

	// Dual-index fixture: UNIQUE KEY uk_val(val) + non-unique KEY sk_val_id(val, id).
	// Regardless of index slice order, the synthesized OR-range must ONLY match uk_val
	// and never be picked up by the non-unique sk_val_id (no prefix_in_range).
	for _, ukFirst := range []bool{true, false} {
		name := "uk_before_sk"
		if !ukFirst {
			name = "sk_before_uk"
		}
		t.Run("dual_index_"+name, func(t *testing.T) {
			dualMock := NewMockOptimizer(true)
			dualTable := dualMock.ctxt.tables["single_idx_t"]
			uk := dualTable.Indexes[0]
			uk.Unique = true
			uk.IndexName = "uk_val"
			sk := &planpb.IndexDef{
				IdxId:          uk.IdxId + "_sk",
				IndexName:      "sk_val_id",
				Parts:          []string{"val", catalog.CreateAlias("id")},
				Unique:         false,
				IndexTableName: uk.IndexTableName,
				TableExist:     true,
				IndexAlgo:      uk.IndexAlgo,
			}
			if ukFirst {
				dualTable.Indexes = []*planpb.IndexDef{uk, sk}
			} else {
				dualTable.Indexes = []*planpb.IndexDef{sk, uk}
			}
			for _, q := range []string{
				"select id, val from single_idx_t where (val > 10 and val < 20) or (val > 30 and val < 40)",
				"select val from single_idx_t where (val > 10 and val < 20) or (val > 30 and val < 40)",
			} {
				p, err := runOneStmt(dualMock, t, q)
				require.NoError(t, err)
				idxScan := findFirstIndexScanNode(p)
				require.NotNil(t, idxScan)
				require.Equal(t, "uk_val", idxScan.IndexScanInfo.IndexName, "synthesized OR-range must bind exclusively to unique index uk_val")
				require.True(t, idxScan.IndexScanInfo.IsUnique)
			}
		})
	}

	// Covering index scan with real stats: exact SQL OR residual stays in FilterList
	// for execution, while BlockNum and Cost match a single lookup (not shrunk by 0.2x).
	t.Run("covering_scan_residual_does_not_double_count_block_cost", func(t *testing.T) {
		statsMock := NewMockCompilerContext(false)
		tbl := statsMock.tables["single_idx_t"]
		uk := tbl.Indexes[0]
		uk.Unique = true
		uk.IndexName = "uk_val"

		idxTbl := statsMock.tables[uk.IndexTableName]
		require.NotNil(t, idxTbl)
		idxKeyCol := idxTbl.Cols[0].Name
		idxStats := NewStatsInfo()
		idxStats.TableCnt = 1_000_000
		idxStats.BlockNumber = 1000
		idxStats.DataTypeMap[idxKeyCol] = uint64(types.T_int32)
		idxStats.MinValMap[idxKeyCol], idxStats.MaxValMap[idxKeyCol] = 0, 1_000_000
		idxStats.ShuffleRangeMap[idxKeyCol] = &statsinfo.ShuffleRange{Overlap: 0}

		cache := NewStatsCache()
		cache.Set(idxTbl.TblId, idxStats)
		compCtx := &zoneMapStatsTestCompilerContext{
			MockCompilerContext: statsMock,
			stats:               idxStats,
			statsCache:          cache,
		}
		stmt, err := mysql.ParseOne(compCtx.GetContext(),
			"select val from single_idx_t force index(uk_val) where (val > 100000 and val < 150000) or (val > 300000 and val < 350000)", 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(compCtx, stmt, false)
		require.NoError(t, err)

		coverScan := findFirstIndexScanNode(p)
		require.NotNil(t, coverScan)
		require.Equal(t, "uk_val", coverScan.IndexScanInfo.IndexName)
		require.Len(t, coverScan.FilterList, 2)
		require.Equal(t, 2, countRanges(coverScan.FilterList[0]))
		require.False(t, containsInRange(coverScan.FilterList[1]))

		// Compute baseline stats for a single-filter scan with ONLY FilterList[0].
		baselineBuilder := NewQueryBuilder(planpb.Query_SELECT, compCtx, false, false)
		baselineNode := &planpb.Node{
			NodeType:      planpb.Node_TABLE_SCAN,
			ObjRef:        coverScan.ObjRef,
			TableDef:      coverScan.TableDef,
			IndexScanInfo: coverScan.IndexScanInfo,
			BindingTags:   coverScan.BindingTags,
			FilterList:    []*planpb.Expr{DeepCopyExpr(coverScan.FilterList[0])},
		}
		baselineStats := calcScanStats(baselineNode, baselineBuilder)
		require.Equal(t, baselineStats.BlockNum, coverScan.Stats.BlockNum,
			"covering scan residual must not shrink BlockNum via double counting")
		require.InDelta(t, baselineStats.Cost, coverScan.Stats.Cost, 1e-6,
			"covering scan residual must not shrink Cost via double counting")
		require.InDelta(t, baselineStats.Outcnt, coverScan.Stats.Outcnt, 1e-6,
			"covering scan residual must not double-count Outcnt")
	})
}

type perTableStatsCompilerContext struct {
	*MockCompilerContext
	statsCache *StatsCache
}

func (ctx *perTableStatsCompilerContext) GetStatsCache() *StatsCache {
	return ctx.statsCache
}

func (ctx *perTableStatsCompilerContext) Stats(obj *planpb.ObjectRef, _ *planpb.Snapshot) (*statsinfo.StatsInfo, error) {
	if obj != nil && ctx.statsCache != nil {
		w := ctx.statsCache.Get(uint64(obj.Obj))
		if s := w.GetStats(); s != nil {
			return s, nil
		}
	}
	return nil, nil
}

func TestUniqueIndexWideBigIntDomainRangeSelectivity(t *testing.T) {
	buildFixture := func(tableCnt float64, blockNum int64) *perTableStatsCompilerContext {
		statsMock := NewMockCompilerContext(false)
		tbl := statsMock.tables["single_idx_t"]
		tbl.Cols[1].Typ = planpb.Type{Id: int32(types.T_int64), Width: 64}
		// Add a non-indexed payload column so SELECT id, val, payload requires an index join.
		payloadCol := &planpb.ColDef{
			Name:  "payload",
			ColId: 3,
			Typ:   planpb.Type{Id: int32(types.T_varchar), Width: 64},
		}
		tbl.Cols = append(tbl.Cols, payloadCol)
		if tbl.Name2ColIndex == nil {
			tbl.Name2ColIndex = make(map[string]int32, len(tbl.Cols))
			for i, c := range tbl.Cols {
				tbl.Name2ColIndex[c.Name] = int32(i)
			}
		} else {
			tbl.Name2ColIndex["payload"] = int32(len(tbl.Cols) - 1)
		}

		uk := tbl.Indexes[0]
		uk.Unique = true
		uk.IndexName = "uk_val"
		idxTbl := statsMock.tables[uk.IndexTableName]
		require.NotNil(t, idxTbl)
		idxTbl.Cols[0].Typ = planpb.Type{Id: int32(types.T_int64), Width: 64}
		idxKeyCol := idxTbl.Cols[0].Name

		baseStats := NewStatsInfo()
		baseStats.TableName = tbl.Name
		baseStats.TableCnt = tableCnt
		baseStats.BlockNumber = blockNum
		baseStats.DataTypeMap["val"] = uint64(types.T_int64)
		baseStats.MinValMap["val"] = -9e18
		baseStats.MaxValMap["val"] = 9e18
		baseStats.NdvMap["val"] = tableCnt
		baseStats.ShuffleRangeMap["val"] = &statsinfo.ShuffleRange{Overlap: 0.99}

		idxStats := NewStatsInfo()
		idxStats.TableName = idxTbl.Name
		idxStats.TableCnt = tableCnt
		idxStats.BlockNumber = blockNum
		idxStats.DataTypeMap[idxKeyCol] = uint64(types.T_int64)
		idxStats.MinValMap[idxKeyCol] = -9e18
		idxStats.MaxValMap[idxKeyCol] = 9e18
		idxStats.NdvMap[idxKeyCol] = tableCnt
		idxStats.ShuffleRangeMap[idxKeyCol] = &statsinfo.ShuffleRange{Overlap: 0}

		cache := NewStatsCache()
		cache.Set(tbl.TblId, baseStats)
		cache.Set(idxTbl.TblId, idxStats)
		return &perTableStatsCompilerContext{
			MockCompilerContext: statsMock,
			statsCache:          cache,
		}
	}

	bounds := [...]int{15_000_000, 25_000_000, 35_000_000, 45_000_000, 55_000_000,
		65_000_000, 75_000_000, 85_000_000, 95_000_000, 5_000_000}
	arms := make([]string, 0, len(bounds))
	for _, upper := range bounds {
		arms = append(arms, fmt.Sprintf("(val < %d and val > %d)", upper, upper-10))
	}

	cases := []struct {
		name     string
		tableCnt float64
		blockNum int64
		sql      string
	}{
		{
			name:     "1B_single_narrow_open_range_Q6_24",
			tableCnt: 1_000_000_000,
			blockNum: 123_948,
			sql:      "select id, val, payload from single_idx_t where val > 34999900 and val < 35000000",
		},
		{
			name:     "1B_ten_narrow_open_ranges_OR_Q6_25",
			tableCnt: 1_000_000_000,
			blockNum: 123_948,
			sql:      "select id, val, payload from single_idx_t where " + strings.Join(arms, " or "),
		},
		{
			name:     "60k_table_wide_bigint_two_arm_OR",
			tableCnt: 60_000,
			blockNum: 8,
			sql:      "select id, val, payload from single_idx_t where (val > 9 and val < 20) or (val > 20 and val < 30)",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compCtx := buildFixture(tc.tableCnt, tc.blockNum)
			stmt, err := mysql.ParseOne(compCtx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(compCtx, stmt, false)
			require.NoError(t, err)

			idxScan := findFirstIndexScanNode(p)
			require.NotNil(t, idxScan, "narrow BIGINT range must select unique index uk_val without float64 cancellation")
			require.Equal(t, "uk_val", idxScan.IndexScanInfo.IndexName)
			require.True(t, idxScan.IndexScanInfo.IsUnique)
			require.Equal(t, tc.tableCnt, idxScan.Stats.TableCnt)
			require.Less(t, idxScan.Stats.Selectivity, 1e-4)
			require.Equal(t, ExecTypeTP, GetExecType(p.GetQuery(), false, false),
				"narrow unique-index range lookup must stay on the TP execution path")
		})
	}
}

func TestNonUniqueIndexOrOfNarrowIntegerRanges(t *testing.T) {
	buildFixture := func(tableCnt float64, blockNum int64, minVal, maxVal float64, unique bool) *perTableStatsCompilerContext {
		statsMock := NewMockCompilerContext(false)
		tbl := statsMock.tables["single_idx_t"]
		tbl.Cols[1].Typ = planpb.Type{Id: int32(types.T_int32), Width: 32}
		payloadCol := &planpb.ColDef{
			Name:  "payload",
			ColId: 3,
			Typ:   planpb.Type{Id: int32(types.T_varchar), Width: 64},
		}
		tbl.Cols = append(tbl.Cols, payloadCol)
		if tbl.Name2ColIndex == nil {
			tbl.Name2ColIndex = make(map[string]int32, len(tbl.Cols))
			for i, c := range tbl.Cols {
				tbl.Name2ColIndex[c.Name] = int32(i)
			}
		} else {
			tbl.Name2ColIndex["payload"] = int32(len(tbl.Cols) - 1)
		}

		idx := tbl.Indexes[0]
		idx.Unique = unique
		idxTbl := statsMock.tables[idx.IndexTableName]
		require.NotNil(t, idxTbl)
		if unique {
			idx.IndexName = "uk_val"
			idx.Parts = []string{"val"}
			idxTbl.Cols[0].Typ = planpb.Type{Id: int32(types.T_int32), Width: 32}
		} else {
			idx.IndexName = "idx_val"
			idx.Parts = []string{"val", catalog.CreateAlias("id")}
			idxTbl.Cols[0].Typ = planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
		}
		idxKeyCol := idxTbl.Cols[0].Name

		baseStats := NewStatsInfo()
		baseStats.TableName = tbl.Name
		baseStats.TableCnt = tableCnt
		baseStats.BlockNumber = blockNum
		baseStats.DataTypeMap["val"] = uint64(types.T_int32)
		baseStats.MinValMap["val"] = minVal
		baseStats.MaxValMap["val"] = maxVal
		baseStats.NdvMap["val"] = tableCnt
		baseStats.ShuffleRangeMap["val"] = &statsinfo.ShuffleRange{Overlap: 0.99}

		idxStats := NewStatsInfo()
		idxStats.TableName = idxTbl.Name
		idxStats.TableCnt = tableCnt
		idxStats.BlockNumber = blockNum
		idxStats.DataTypeMap[idxKeyCol] = uint64(idxTbl.Cols[0].Typ.Id)
		idxStats.MinValMap[idxKeyCol] = minVal
		idxStats.MaxValMap[idxKeyCol] = maxVal
		idxStats.NdvMap[idxKeyCol] = tableCnt
		idxStats.ShuffleRangeMap[idxKeyCol] = &statsinfo.ShuffleRange{Overlap: 0}

		cache := NewStatsCache()
		cache.Set(tbl.TblId, baseStats)
		cache.Set(idxTbl.TblId, idxStats)
		return &perTableStatsCompilerContext{
			MockCompilerContext: statsMock,
			statsCache:          cache,
		}
	}

	var countPrefixInRange func(*planpb.Expr) int
	countPrefixInRange = func(expr *planpb.Expr) int {
		fn := expr.GetF()
		require.NotNil(t, fn)
		if fn.Func.ObjName == "prefix_in_range" {
			return 1
		}
		require.Equal(t, "or", fn.Func.ObjName)
		count := 0
		for _, arm := range fn.Args {
			count += countPrefixInRange(arm)
		}
		return count
	}

	var containsSynthesizedRange func(*planpb.Expr) bool
	containsSynthesizedRange = func(expr *planpb.Expr) bool {
		if expr == nil || expr.GetF() == nil {
			return false
		}
		fn := expr.GetF()
		if fn.Func != nil && (fn.Func.ObjName == "in_range" || fn.Func.ObjName == "prefix_in_range") {
			return true
		}
		for _, arg := range fn.Args {
			if containsSynthesizedRange(arg) {
				return true
			}
		}
		return false
	}

	bounds := [...]int{15_000_000, 25_000_000, 35_000_000, 45_000_000, 55_000_000,
		65_000_000, 75_000_000, 85_000_000, 95_000_000, 5_000_000}
	arms := make([]string, 0, len(bounds))
	for _, upper := range bounds {
		arms = append(arms, fmt.Sprintf("(val < %d and val > %d)", upper, upper-10))
	}

	t.Run("1B_ten_narrow_open_ranges_OR_Q6_16", func(t *testing.T) {
		compCtx := buildFixture(1_000_000_000, 124_371, -2e9, 2e9, false)
		stmt, err := mysql.ParseOne(compCtx.GetContext(),
			"select id, val, payload from single_idx_t where "+strings.Join(arms, " or "), 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(compCtx, stmt, false)
		require.NoError(t, err)

		idxScan := findFirstIndexScanNode(p)
		require.NotNil(t, idxScan, "ten narrow integer OR-ranges must drive non-unique secondary index idx_val")
		require.Equal(t, "idx_val", idxScan.IndexScanInfo.IndexName)
		require.False(t, idxScan.IndexScanInfo.IsUnique)
		require.Len(t, idxScan.FilterList, 1)
		require.Equal(t, 10, countPrefixInRange(idxScan.FilterList[0]))
		require.Len(t, idxScan.BlockFilterList, 1, "index scan must retain or(prefix_in_range, ...) block filter for zonemap pruning")
		require.Equal(t, 10, countPrefixInRange(idxScan.BlockFilterList[0]))
		require.Less(t, idxScan.Stats.Selectivity, 1e-4)
		require.Equal(t, ExecTypeTP, GetExecType(p.GetQuery(), false, false),
			"narrow non-unique index OR-range lookup must stay on the TP execution path")

		var foundBase bool
		for _, node := range p.GetQuery().Nodes {
			if node.NodeType != planpb.Node_TABLE_SCAN || node.IndexScanInfo.IsIndexScan || node.TableDef == nil || node.TableDef.Name != "single_idx_t" {
				continue
			}
			foundBase = true
			require.Len(t, node.FilterList, 1)
			require.False(t, containsSynthesizedRange(node.FilterList[0]),
				"synthesized in_range must not leak into base-table residual filter")
		}
		require.True(t, foundBase)
	})

	t.Run("large_range_rejected_by_stats_guard", func(t *testing.T) {
		// Outcnt ~= 40,000 passes allowedByScanStats() on a 10M PK table,
		// but exceeds InFilterCardLimitNonPK (10,000) so the non-unique range
		// index must be skipped by shouldSkipLargeRangeIndexByStats.
		compCtx := buildFixture(10_000_000, 1_228, 0, 10_000_000, false)
		stmt, err := mysql.ParseOne(compCtx.GetContext(),
			"select id, val, payload from single_idx_t where (val > 100000 and val < 120000) or (val > 200000 and val < 220000)", 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(compCtx, stmt, false)
		require.NoError(t, err)

		require.Nil(t, findFirstIndexScanNode(p),
			"non-unique OR-range with Outcnt >= InFilterCardLimitNonPK must fall back to table scan")
		for _, node := range p.GetQuery().Nodes {
			if node.NodeType == planpb.Node_TABLE_SCAN {
				for _, f := range node.FilterList {
					require.False(t, containsSynthesizedRange(f))
				}
			}
		}
	})

	t.Run("skewed_narrow_integers_do_not_bypass_via_bounded_unique_guard", func(t *testing.T) {
		// Only 16 distinct integers exist in (10,20) U (30,40), but on a [0,100]
		// domain with 1B rows a non-unique index can match ~160M duplicate rows.
		// applyBoundedOrRange must remain unique-only.
		sql := "select id, val, payload from single_idx_t where (val > 10 and val < 20) or (val > 30 and val < 40)"

		nonUniqueCtx := buildFixture(1_000_000_000, 124_371, 0, 100, false)
		stmt, err := mysql.ParseOne(nonUniqueCtx.GetContext(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		nonUniquePlan, err := BuildPlan(nonUniqueCtx, stmt, false)
		require.NoError(t, err)
		require.Nil(t, findFirstIndexScanNode(nonUniquePlan),
			"skewed non-unique index must not bypass broad-scan guard via boundedUniqueOrRange")

		// Control: on a unique index, 16 distinct integers prove <= 16 rows.
		uniqueCtx := buildFixture(1_000_000_000, 124_371, 0, 100, true)
		stmt2, err := mysql.ParseOne(uniqueCtx.GetContext(), sql, 1)
		require.NoError(t, err)
		defer stmt2.Free()
		uniquePlan, err := BuildPlan(uniqueCtx, stmt2, false)
		require.NoError(t, err)
		ukScan := findFirstIndexScanNode(uniquePlan)
		require.NotNil(t, ukScan, "unique index with 16 proven integer keys must still use applyBoundedOrRange")
		require.Equal(t, "uk_val", ukScan.IndexScanInfo.IndexName)
	})

	t.Run("dual_index_hint_fallback_to_non_unique", func(t *testing.T) {
		dualMock := NewMockOptimizer(true)
		dualTable := dualMock.ctxt.tables["single_idx_t"]
		uk := dualTable.Indexes[0]
		uk.Unique = true
		uk.IndexName = "uk_val"
		skIdxTblName := uk.IndexTableName + "_sk"
		skIdxTbl := DeepCopyTableDef(dualMock.ctxt.tables[uk.IndexTableName], true)
		skIdxTbl.Name = skIdxTblName
		skIdxTbl.TblId = skIdxTbl.TblId + 100
		skIdxTbl.Cols[0].Typ = planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
		dualMock.ctxt.tables[skIdxTblName] = skIdxTbl
		skObjRef := DeepCopyObjectRef(dualMock.ctxt.objects[uk.IndexTableName])
		skObjRef.ObjName = skIdxTblName
		skObjRef.Obj = int64(skIdxTbl.TblId)
		dualMock.ctxt.objects[skIdxTblName] = skObjRef
		sk := &planpb.IndexDef{
			IdxId:          uk.IdxId + "_sk",
			IndexName:      "sk_val_id",
			Parts:          []string{"val", catalog.CreateAlias("id")},
			Unique:         false,
			IndexTableName: skIdxTblName,
			TableExist:     true,
			IndexAlgo:      uk.IndexAlgo,
		}
		dualTable.Indexes = []*planpb.IndexDef{uk, sk}
		for _, q := range []string{
			"select id, val from single_idx_t force index(sk_val_id) where (val > 10 and val < 20) or (val > 30 and val < 40)",
			"select id, val from single_idx_t ignore index(uk_val) where (val > 10 and val < 20) or (val > 30 and val < 40)",
		} {
			p, err := runOneStmt(dualMock, t, q)
			require.NoError(t, err)
			idxScan := findFirstIndexScanNode(p)
			require.NotNil(t, idxScan)
			require.Equal(t, "sk_val_id", idxScan.IndexScanInfo.IndexName)
			require.False(t, idxScan.IndexScanInfo.IsUnique)
			require.Equal(t, 2, countPrefixInRange(idxScan.FilterList[0]))
		}
	})

	t.Run("narrower_non_unique_index_preferred_regardless_of_order", func(t *testing.T) {
		for _, wideFirst := range []bool{true, false} {
			name := "wide_first"
			if !wideFirst {
				name = "narrow_first"
			}
			t.Run(name, func(t *testing.T) {
				compCtx := buildFixture(1_000_000, 128, -1e9, 1e9, false)
				tbl := compCtx.tables["single_idx_t"]
				narrow := tbl.Indexes[0]
				narrow.IndexName = "sk_narrow"
				wide := &planpb.IndexDef{
					IdxId:          narrow.IdxId + "_wide",
					IndexName:      "sk_wide",
					Parts:          []string{"val", "payload", catalog.CreateAlias("id")},
					Unique:         false,
					IndexTableName: narrow.IndexTableName,
					TableExist:     true,
					IndexAlgo:      narrow.IndexAlgo,
				}
				if wideFirst {
					tbl.Indexes = []*planpb.IndexDef{wide, narrow}
				} else {
					tbl.Indexes = []*planpb.IndexDef{narrow, wide}
				}
				// Add a fourth unindexed column so neither index covers the query.
				extraCol := &planpb.ColDef{
					Name:  "extra",
					ColId: 4,
					Typ:   planpb.Type{Id: int32(types.T_int32), Width: 32},
				}
				tbl.Cols = append(tbl.Cols, extraCol)
				tbl.Name2ColIndex["extra"] = int32(len(tbl.Cols) - 1)

				stmt, err := mysql.ParseOne(compCtx.GetContext(),
					"select id, val, payload, extra from single_idx_t where (val > 10 and val < 20) or (val > 30 and val < 40)", 1)
				require.NoError(t, err)
				defer stmt.Free()
				p, err := BuildPlan(compCtx, stmt, false)
				require.NoError(t, err)
				idxScan := findFirstIndexScanNode(p)
				require.NotNil(t, idxScan)
				require.Equal(t, "sk_narrow", idxScan.IndexScanInfo.IndexName)
			})
		}
	})

	t.Run("multi_column_unique_index_excluded", func(t *testing.T) {
		compCtx := buildFixture(1_000_000, 128, -1e9, 1e9, true)
		tbl := compCtx.tables["single_idx_t"]
		uk := tbl.Indexes[0]
		uk.IndexName = "uk_val_payload"
		uk.Unique = true
		uk.Parts = []string{"val", "payload"}

		stmt, err := mysql.ParseOne(compCtx.GetContext(),
			"select id, val, payload from single_idx_t where (val > 10 and val < 20) or (val > 30 and val < 40)", 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(compCtx, stmt, false)
		require.NoError(t, err)
		require.Nil(t, findFirstIndexScanNode(p),
			"multi-column unique index must not serve leading-only OR-range because NULL trailing parts are omitted from unique index tables")
	})

	t.Run("covering_non_unique_scan_preserves_residual_without_double_counting", func(t *testing.T) {
		compCtx := buildFixture(1_000_000, 1_000, 0, 1_000_000, false)
		stmt, err := mysql.ParseOne(compCtx.GetContext(),
			"select val from single_idx_t where (val > 100 and val < 150) or (val > 300 and val < 350)", 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(compCtx, stmt, false)
		require.NoError(t, err)

		coverScan := findFirstIndexScanNode(p)
		require.NotNil(t, coverScan)
		require.Equal(t, "idx_val", coverScan.IndexScanInfo.IndexName)
		require.False(t, coverScan.IndexScanInfo.IsUnique)
		require.Len(t, coverScan.FilterList, 2)
		require.Equal(t, 2, countPrefixInRange(coverScan.FilterList[0]))
		require.False(t, containsSynthesizedRange(coverScan.FilterList[1]))
		require.Equal(t, 1.0, coverScan.FilterList[1].Selectivity,
			"covering residual must not double-count selectivity")

		baselineBuilder := NewQueryBuilder(planpb.Query_SELECT, compCtx, false, false)
		baselineNode := &planpb.Node{
			NodeType:      planpb.Node_TABLE_SCAN,
			ObjRef:        coverScan.ObjRef,
			TableDef:      coverScan.TableDef,
			IndexScanInfo: coverScan.IndexScanInfo,
			BindingTags:   coverScan.BindingTags,
			FilterList:    []*planpb.Expr{DeepCopyExpr(coverScan.FilterList[0])},
		}
		baselineStats := calcScanStats(baselineNode, baselineBuilder)
		require.Equal(t, baselineStats.BlockNum, coverScan.Stats.BlockNum)
		require.InDelta(t, baselineStats.Cost, coverScan.Stats.Cost, 1e-6)
		require.InDelta(t, baselineStats.Outcnt, coverScan.Stats.Outcnt, 1e-6)
	})
}

func TestIndexOnlyScanGuard_RandomRangesScenario(t *testing.T) {
	// Simulates sysbench random_ranges on a 10M-row table with secondary index on k.
	// Query: SELECT count(k) FROM sbtest1 WHERE k BETWEEN ? AND ? OR k BETWEEN ? AND ? ...
	// With 10 ranges, estimated outcnt ≈ 10000, selectivity ≈ 0.001.
	//
	// The old guard used InFilterCardLimitNonPK (10000) which rejects this case.
	// The new guard uses GetInFilterCardLimitOnPK which for a 10M table returns 1000000.
	tableCnt := float64(10_000_000)
	outcnt := float64(10_000)
	selectivity := 0.001

	// Old behavior (regression): would reject index-only scan
	oldThreshold := float64(InFilterCardLimitNonPK) // 10000
	oldReject := selectivity >= InFilterSelectivityLimit || outcnt >= oldThreshold
	assert.True(t, oldReject, "old guard should reject random_ranges (outcnt=10000 >= threshold=10000)")

	// New behavior (fix): uses PK card limit scaled to table size
	// GetInFilterCardLimitOnPK("", 10M) = min(10M*0.3, 1M) = 1M (capped at InFilterCardLimitPK)
	newThreshold := float64(GetInFilterCardLimitOnPK("", tableCnt))
	newReject := selectivity >= InFilterSelectivityLimit || outcnt >= newThreshold
	assert.False(t, newReject, "new guard should allow random_ranges (outcnt=10000 < threshold=%v)", newThreshold)
	assert.Equal(t, int32(1_000_000), GetInFilterCardLimitOnPK("", tableCnt))

	// The OOM scenario: truly non-selective query on 10M table (selectivity 0.5, outcnt 5M)
	oomOutcnt := float64(5_000_000)
	oomSelectivity := 0.5
	oomRejectOld := oomSelectivity >= InFilterSelectivityLimit || oomOutcnt >= oldThreshold
	oomRejectNew := oomSelectivity >= InFilterSelectivityLimit || oomOutcnt >= newThreshold
	assert.True(t, oomRejectOld, "old guard should reject non-selective scan")
	assert.True(t, oomRejectNew, "new guard should also reject non-selective scan (selectivity >= 0.3)")
}

func TestIndexHintMissingIndexReturnsMysqlKeyDoesNotExist(t *testing.T) {
	mock := NewMockOptimizer(true)
	_, err := runOneStmt(mock, t, "select val from single_idx_t force index(idx_missing) where val = 1")
	require.Error(t, err)

	var moErr *moerr.Error
	require.ErrorAs(t, err, &moErr)
	require.Equal(t, moerr.ER_KEY_DOES_NOT_EXIST, moErr.MySQLCode())
	require.Equal(t, "42000", moErr.SqlState())
	require.Contains(t, moErr.Error(), "Key 'idx_missing' doesn't exist in table 'single_idx_t'")
}

func TestFilterRegularIndexesByScanHints(t *testing.T) {
	idxA := &planpb.IndexDef{IndexName: "idx_a"}
	idxB := &planpb.IndexDef{IndexName: "idx_b"}
	indexes := []*planpb.IndexDef{idxA, idxB}
	node := &planpb.Node{NodeId: 7}

	testCases := []struct {
		name string
		hint indexHintScopeSet
		want []string
	}{
		{
			name: "use",
			hint: indexHintScopeSet{useSpecified: true, use: map[string]struct{}{"idx_b": {}}},
			want: []string{"idx_b"},
		},
		{
			name: "force",
			hint: indexHintScopeSet{forceSpecified: true, force: map[string]struct{}{"idx_a": {}}},
			want: []string{"idx_a"},
		},
		{
			name: "empty use disables indexes",
			hint: indexHintScopeSet{useSpecified: true},
			want: []string{},
		},
		{
			name: "ignore",
			hint: indexHintScopeSet{ignore: map[string]struct{}{"idx_a": {}}},
			want: []string{"idx_b"},
		},
		{
			name: "ignore wins over force",
			hint: indexHintScopeSet{
				forceSpecified: true,
				force:          map[string]struct{}{"idx_a": {}},
				ignore:         map[string]struct{}{"idx_a": {}},
			},
			want: []string{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			builder := &QueryBuilder{
				indexHintsByScan: map[int32]*indexHintSet{
					node.NodeId: {scan: tc.hint},
				},
			}
			got := builder.filterRegularIndexesByScanHints(node, indexes)
			gotNames := make([]string, 0, len(got))
			for _, idx := range got {
				gotNames = append(gotNames, idx.IndexName)
			}
			require.Equal(t, tc.want, gotNames)
		})
	}
}

func TestRecordIndexHintsValidatesNames(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	tableDef := &planpb.TableDef{
		Name: "t",
		Pkey: &planpb.PrimaryKeyDef{
			PkeyColName: "id",
			Names:       []string{"id"},
		},
		Indexes: []*planpb.IndexDef{
			{IndexName: "idx_a", TableExist: true},
			{IndexName: "idx_unavailable"},
		},
	}

	err := builder.recordIndexHints(1, tableDef, []*tree.IndexHint{
		{HintType: tree.HintForce, HintScope: tree.HintForScan, IndexNames: []string{"PRIMARY"}},
	})
	require.NoError(t, err)

	err = builder.recordIndexHints(1, tableDef, []*tree.IndexHint{
		{HintType: tree.HintUse, HintScope: tree.HintForScan, IndexNames: []string{"idx_missing"}},
	})
	require.Error(t, err)

	var moErr *moerr.Error
	require.ErrorAs(t, err, &moErr)
	require.Equal(t, moerr.ER_KEY_DOES_NOT_EXIST, moErr.MySQLCode())

	err = builder.recordIndexHints(1, tableDef, []*tree.IndexHint{
		{HintType: tree.HintForce, HintScope: tree.HintForScan, IndexNames: []string{"idx_unavailable"}},
	})
	require.Error(t, err)
	require.ErrorAs(t, err, &moErr)
	require.Equal(t, moerr.ER_KEY_DOES_NOT_EXIST, moErr.MySQLCode())
}

func TestRecordIndexHintsMySQLCompatibility(t *testing.T) {
	tableDef := &planpb.TableDef{
		Name: "t",
		Pkey: &planpb.PrimaryKeyDef{
			PkeyColName: "id",
			Names:       []string{"id"},
		},
		Indexes: []*planpb.IndexDef{
			{IndexName: "idx_alpha", TableExist: true},
			{IndexName: "idx_beta", TableExist: true},
		},
	}

	t.Run("unscoped hint applies to all scopes", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
		err := builder.recordIndexHints(1, tableDef, []*tree.IndexHint{
			{HintType: tree.HintUse, HintScope: tree.HintForScan, IndexNames: []string{"idx_al"}},
		})
		require.NoError(t, err)
		hintSet := builder.indexHintsByScan[1]
		require.True(t, hintSet.scan.useSpecified)
		require.True(t, hintSet.join.useSpecified)
		require.True(t, hintSet.order.useSpecified)
		require.True(t, hintSet.group.useSpecified)
		_, ok := hintSet.scan.use["idx_alpha"]
		require.True(t, ok)
		_, ok = hintSet.join.use["idx_alpha"]
		require.True(t, ok)
	})

	t.Run("force and ignore reject empty list", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
		require.Error(t, builder.recordIndexHints(1, tableDef, []*tree.IndexHint{
			{HintType: tree.HintForce, HintScope: tree.HintForJoin},
		}))
		require.Error(t, builder.recordIndexHints(1, tableDef, []*tree.IndexHint{
			{HintType: tree.HintIgnore, HintScope: tree.HintForOrderBy},
		}))
	})

	t.Run("use and force conflict", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
		err := builder.recordIndexHints(1, tableDef, []*tree.IndexHint{
			{HintType: tree.HintUse, HintScope: tree.HintForJoin, IndexNames: []string{"idx_alpha"}},
			{HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"idx_beta"}},
		})
		require.Error(t, err)
	})

	t.Run("use and force conflict across scopes", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
		err := builder.recordIndexHints(1, tableDef, []*tree.IndexHint{
			{HintType: tree.HintUse, HintScope: tree.HintForJoin, IndexNames: []string{"idx_alpha"}},
			{HintType: tree.HintForce, HintScope: tree.HintForOrderBy, IndexNames: []string{"idx_beta"}},
		})
		require.Error(t, err)
	})

	t.Run("ambiguous prefix", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
		err := builder.recordIndexHints(1, tableDef, []*tree.IndexHint{
			{HintType: tree.HintUse, HintScope: tree.HintForJoin, IndexNames: []string{"idx_"}},
		})
		require.Error(t, err)
	})
}

func TestIndexHintAffectsRegularIndexChoice(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	plan, err := runOneStmt(mock, t, "select a from index_hint_t use index(idx_ab) where a = 1")
	require.NoError(t, err)
	require.Equal(t, "idx_ab", findFirstIndexScanName(plan))
}

func TestIndexHintUseEmptyDisablesRegularIndexChoice(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	plan, err := runOneStmt(mock, t, "select a from index_hint_t use index() where a = 1")
	require.NoError(t, err)
	require.Empty(t, findFirstIndexScanName(plan))
}

func TestResultColumnOriginsSurviveCoveringIndex(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)
	const query = "select x.a as v from index_hint_t x "
	base, err := runOneStmt(mock, t, query+"use index() where x.a=5")
	require.NoError(t, err)
	covered, err := runOneStmt(mock, t, query+"force index(idx_a) where x.a=5")
	require.NoError(t, err)
	require.Nil(t, findFirstIndexScanNode(base))
	require.Equal(t, "idx_a", findFirstIndexScanName(covered))
	for _, n := range reachableIndexOrderNodes(covered) {
		if n.NodeType == planpb.Node_TABLE_SCAN {
			require.True(t, n.IndexScanInfo.IsIndexScan)
		}
	}

	want := base.GetQuery().ResultOrigins
	require.Len(t, want, 1)
	require.Equal(t, "index_hint_t", want[0].Table)
	require.Equal(t, "x", want[0].Alias)
	require.Equal(t, "a", want[0].Column)
	require.True(t, want[0].MultipleKey)
	data, err := DeepCopyPlan(covered).MarshalBinary()
	require.NoError(t, err)
	var restored Plan
	require.NoError(t, restored.UnmarshalBinary(data))
	require.Equal(t, want, restored.GetQuery().ResultOrigins)

	computed, err := runOneStmt(mock, t, "select a+1 as a from index_hint_t")
	require.NoError(t, err)
	require.Empty(t, computed.GetQuery().ResultOrigins)
}

func TestIndexHintOrderScopeSelectsCoveringIndexWithoutFilter(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	queryPlan, err := runOneStmt(mock, t, "select a from index_hint_t force index for order by(idx_a) order by a limit 10")
	require.NoError(t, err)
	require.Equal(t, "idx_a", findFirstIndexScanName(queryPlan))

	queryPlan, err = runOneStmt(mock, t, "select a from index_hint_t ignore index for order by(idx_a) order by a limit 10")
	require.NoError(t, err)
	require.NotEqual(t, "idx_a", findFirstIndexScanName(queryPlan))
}

func TestIndexHintOrderScopeKeepsFloatSortLogical(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)
	mock.ctxt.tables["index_hint_t"].Cols[1].Typ = planpb.Type{Id: int32(types.T_float64)}

	queryPlan, err := runOneStmt(mock, t,
		"select a from index_hint_t force index for order by(idx_a) order by a limit 10")
	require.NoError(t, err)
	indexScan := findFirstIndexScanNode(queryPlan)
	require.NotNil(t, indexScan)
	require.Equal(t, "idx_a", indexScan.IndexScanInfo.IndexName)
	require.Empty(t, indexScan.OrderBy)
	require.Nil(t, indexScan.IndexReaderParam)
	require.True(t, planHasSort(queryPlan))
}

func TestIndexHintOrderScopePreservesCoveringIndexFilters(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	queryPlan, err := runOneStmt(mock, t, "select id,a,b from index_hint_t force index for order by(idx_ab) where b = 1 order by a limit 1")
	require.NoError(t, err)
	indexScan := findFirstIndexScanNode(queryPlan)
	require.NotNil(t, indexScan)
	require.Equal(t, "idx_ab", indexScan.IndexScanInfo.IndexName)
	require.NotEmpty(t, indexScan.FilterList)
	require.Nil(t, indexScan.IndexReaderParam)
}

func TestIgnoreIndexForOrderByBlocksCoveringIndexOrderedRead(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	queryPlan, err := runOneStmt(mock, t, `
		select id, a
		from index_hint_t ignore index for order by (idx_a)
		where a = 1
		order by id
		limit 10`)
	require.NoError(t, err)
	indexScan := findFirstIndexScanNode(queryPlan)
	require.NotNil(t, indexScan)
	require.Equal(t, "idx_a", indexScan.IndexScanInfo.IndexName)
	require.Nil(t, indexScan.IndexReaderParam)
	require.Empty(t, indexScan.OrderBy)
	require.False(t, hasMessageType(indexScan.RecvMsgList, int32(message.MsgTopValue)))
	for _, node := range queryPlan.GetQuery().Nodes {
		require.False(t, hasMessageType(node.SendMsgList, int32(message.MsgTopValue)))
	}

	queryPlan, err = runOneStmt(mock, t, `
		select id, a
		from index_hint_t
		where a = 1
		order by id
		limit 10`)
	require.NoError(t, err)
	indexScan = findFirstIndexScanNode(queryPlan)
	require.NotNil(t, indexScan)
	require.Equal(t, "idx_a", indexScan.IndexScanInfo.IndexName)
	require.NotNil(t, indexScan.IndexReaderParam)
	require.NotEmpty(t, indexScan.OrderBy)
	require.True(t, hasMessageType(indexScan.RecvMsgList, int32(message.MsgTopValue)))
}

func hasMessageType(messages []planpb.MsgHeader, msgType int32) bool {
	for _, msg := range messages {
		if msg.MsgType == msgType {
			return true
		}
	}
	return false
}

func TestIndexHintOrderScopeBuildsNonCoveringBackfillJoin(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	queryPlan, err := runOneStmt(mock, t, "select b from index_hint_t force index for order by(idx_a) order by a")
	require.NoError(t, err)
	require.Equal(t, "idx_a", findFirstIndexScanName(queryPlan))
	require.True(t, planHasIndexJoin(queryPlan))
}

func TestIndexHintOrderScopeFindsScanBelowJoin(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	queryPlan, err := runOneStmt(mock, t, "select t1.a from index_hint_t t1 force index for order by(idx_a) join index_hint_t t2 on t1.id = t2.id order by t1.a")
	require.NoError(t, err)
	require.Equal(t, "idx_a", findFirstIndexScanName(queryPlan))
}

func TestIndexHintPrimaryOrderAndGroupScopes(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	queryPlan, err := runOneStmt(mock, t, "select id from index_hint_t force index for order by(primary) order by id")
	require.NoError(t, err)
	require.Empty(t, findFirstIndexScanName(queryPlan))

	queryPlan, err = runOneStmt(mock, t, "select id from index_hint_t ignore index for order by(primary) order by id")
	require.NoError(t, err)
	require.Empty(t, findFirstIndexScanName(queryPlan))

	queryPlan, err = runOneStmt(mock, t, "select id,count(*) from index_hint_t ignore index for group by(primary) group by id")
	require.NoError(t, err)
	require.Empty(t, findFirstIndexScanName(queryPlan))
}

func TestIndexHintGroupScopeSelectsAndIgnoresCoveringIndex(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	queryPlan, err := runOneStmt(mock, t, "select a, count(*) from index_hint_t where a = 1 group by a")
	require.NoError(t, err)
	require.Equal(t, "idx_a", findFirstIndexScanName(queryPlan))

	queryPlan, err = runOneStmt(mock, t, "select a, count(*) from index_hint_t use index for group by(idx_ab) where a = 1 group by a")
	require.NoError(t, err)
	require.Equal(t, "idx_a", findFirstIndexScanName(queryPlan))

	queryPlan, err = runOneStmt(mock, t, "select a, count(*) from index_hint_t ignore index for group by(idx_a) where a = 1 group by a")
	require.NoError(t, err)
	require.Equal(t, "idx_a", findFirstIndexScanName(queryPlan))

	queryPlan, err = runOneStmt(mock, t, "select a, count(*) from index_hint_t force index for group by(idx_a) group by a")
	require.NoError(t, err)
	require.Equal(t, "idx_a", findFirstIndexScanName(queryPlan))

	queryPlan, err = runOneStmt(mock, t, "select a, count(*) from index_hint_t ignore index for group by(idx_a) group by a")
	require.NoError(t, err)
	require.NotEqual(t, "idx_a", findFirstIndexScanName(queryPlan))

	queryPlan, err = runOneStmt(mock, t, "select a, count(*) from index_hint_t force index for group by(idx_ab) where b = 1 group by a")
	require.NoError(t, err)
	indexScan := findFirstIndexScanNode(queryPlan)
	require.NotNil(t, indexScan)
	require.Equal(t, "idx_ab", indexScan.IndexScanInfo.IndexName)
	require.NotEmpty(t, indexScan.FilterList)

	queryPlan, err = runOneStmt(mock, t, "select a, max(b) from index_hint_t force index for group by(idx_a) group by a")
	require.NoError(t, err)
	require.Equal(t, "idx_a", findFirstIndexScanName(queryPlan))
	require.True(t, planHasIndexJoin(queryPlan))

	queryPlan, err = runOneStmt(mock, t, "select a,b from index_hint_t force index for order by(uk_ab) where a is not null and b is not null order by a,b")
	require.NoError(t, err)
	require.Equal(t, "uk_ab", findFirstIndexScanName(queryPlan))

	queryPlan, err = runOneStmt(mock, t, "select a,b,count(*) from index_hint_t force index for group by(uk_ab) where a is not null and b is not null group by a,b")
	require.NoError(t, err)
	require.Equal(t, "uk_ab", findFirstIndexScanName(queryPlan))
}

func TestIndexHintRejectsInvalidCombinations(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	_, err := runOneStmt(mock, t, "select a from index_hint_t force index() where a = 1")
	require.Error(t, err)
	_, err = runOneStmt(mock, t, "select a from index_hint_t ignore index() where a = 1")
	require.Error(t, err)
	_, err = runOneStmt(mock, t, "select a from index_hint_t use index(idx_a) force index(idx_ab) where a = 1")
	require.Error(t, err)
	_, err = runOneStmt(mock, t, "select a from index_hint_t use index(idx_) where a = 1")
	require.Error(t, err)
}

type indexHintResolveFailureContext struct {
	*MockCompilerContext
	nilMetadata bool
}

func (c *indexHintResolveFailureContext) ResolveIndexTableByRef(_ *ObjectRef, _ string, _ *Snapshot) (*ObjectRef, *TableDef, error) {
	if c.nilMetadata {
		return nil, nil, nil
	}
	return nil, nil, moerr.NewInternalErrorNoCtx("injected index metadata failure")
}

func TestHintedIndexAccessReturnsMetadataErrors(t *testing.T) {
	for _, tc := range []struct {
		name        string
		nilMetadata bool
	}{
		{name: "resolve error"},
		{name: "nil metadata", nilMetadata: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &indexHintResolveFailureContext{MockCompilerContext: NewMockCompilerContext(true), nilMetadata: tc.nilMetadata}
			builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, true)
			tag := builder.genNewBindTag()
			idxDef := &planpb.IndexDef{
				IndexName: "idx_a", IndexTableName: "idx_a_table", Parts: []string{"a", catalog.CreateAlias("id")}, TableExist: true,
			}
			tableDef := &planpb.TableDef{
				Name: "t",
				Cols: []*planpb.ColDef{
					{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64)}},
					{Name: "a", Typ: planpb.Type{Id: int32(types.T_int32)}},
				},
				Name2ColIndex: map[string]int32{"id": 0, "a": 1},
				Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				Indexes:       []*planpb.IndexDef{idxDef},
			}
			scanNode := &planpb.Node{
				NodeId: 1, NodeType: planpb.Node_TABLE_SCAN, TableDef: tableDef,
				ObjRef: &planpb.ObjectRef{ObjName: "t"}, BindingTags: []int32{tag},
			}
			idxColMap := make(map[[2]int32]*planpb.Expr)
			_, _, err := builder.tryHintedIndexAccess(idxDef, scanNode, map[[2]int32]int{{tag, 1}: 1}, idxColMap)
			require.Error(t, err)
			require.Empty(t, builder.qry.Nodes)
			require.Empty(t, idxColMap)
		})
	}
}

func TestForceIndexJoinUsesLeadingCompositePrefix(t *testing.T) {
	mock := NewMockOptimizer(true)
	addEventIndexReproTableForTest(mock)

	queryPlan, err := runOneStmt(mock, t, `
		select r.ordinal, max(e.event_idx)
		from (values row(0, 'owner_a', 'run_a', 1, 10),
		            row(1, 'owner_b', 'run_b', 2, 10)) r(ordinal, uid, rid, lo, hi)
		join event_index_repro e force index (idx_control)
		  on e.user_id = r.uid and e.run_id = r.rid
		 and e.event_type = 'user_intent'
		 and e.event_idx > r.lo and e.event_idx <= r.hi
		where e.run_id in ('run_a', 'run_b')
		group by r.ordinal`)
	require.NoError(t, err)
	query := queryPlan.GetQuery()
	require.NotNil(t, query)

	var indexScan, baseScan *planpb.Node
	for _, node := range query.Nodes {
		if node.TableDef == nil || node.TableDef.Name != "event_index_repro" &&
			node.IndexScanInfo.BelongToTable != "event_index_repro" {
			continue
		}
		if node.IndexScanInfo.IsIndexScan {
			indexScan = node
		} else if node.NodeType == planpb.Node_TABLE_SCAN {
			baseScan = node
		}
	}
	require.NotNil(t, indexScan, "the VALUES keys must drive idx_control instead of a base-table-only scan")
	require.Equal(t, "idx_control", indexScan.IndexScanInfo.IndexName)
	require.NotNil(t, baseScan)
	require.NotEmpty(t, baseScan.FilterList,
		"event_type, event_idx, and run_id residuals must remain on the base scan")

	require.Len(t, indexScan.RuntimeFilterProbeList, 1)
	probe := indexScan.RuntimeFilterProbeList[0]
	require.True(t, probe.MatchPrefix)
	require.NotNil(t, probe.Expr)

	var build *planpb.RuntimeFilterSpec
	for _, node := range query.Nodes {
		for _, candidate := range node.RuntimeFilterBuildList {
			if candidate.Tag == probe.Tag {
				build = candidate
			}
		}
	}
	require.NotNil(t, build, "the index probe must have a matching build contract")
	require.True(t, build.MatchPrefix)
	require.Equal(t,
		planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_SERIAL_FULL_V1,
		build.KeyEncoding)
	require.Len(t, build.KeyComponentProbeTypes, 2)
	require.Equal(t, int32(types.T_varchar), build.KeyComponentProbeTypes[0].Id)
	require.Equal(t, int32(types.T_varchar), build.KeyComponentProbeTypes[1].Id)
	require.NotNil(t, build.BuildExpr.GetF())
	require.Equal(t, function.SerialFullFunctionName, build.BuildExpr.GetF().Func.ObjName)
	require.Len(t, build.BuildExpr.GetF().Args, 2)
}

func addEventIndexReproTableForTest(mock *MockOptimizer) {
	idType := planpb.Type{Id: int32(types.T_int64), NotNullable: true}
	ownerType := planpb.Type{Id: int32(types.T_varchar), Width: 128, NotNullable: true}
	eventType := planpb.Type{Id: int32(types.T_varchar), Width: 32, NotNullable: true}
	rowIDType := planpb.Type{Id: int32(types.T_Rowid), NotNullable: true, Width: 16}
	mainTable := &planpb.TableDef{
		TableType: catalog.SystemOrdinaryRel,
		TblId:     25460,
		Name:      "event_index_repro",
		Cols: []*planpb.ColDef{
			{ColId: 0, Name: "id", OriginName: "id", Typ: idType, Primary: true, Pkidx: 1, Default: &planpb.Default{}},
			{ColId: 1, Name: "user_id", OriginName: "user_id", Typ: ownerType, Default: &planpb.Default{}},
			{ColId: 2, Name: "run_id", OriginName: "run_id", Typ: ownerType, Default: &planpb.Default{}},
			{ColId: 3, Name: "event_type", OriginName: "event_type", Typ: eventType, Default: &planpb.Default{}},
			{ColId: 4, Name: "event_idx", OriginName: "event_idx", Typ: idType, Default: &planpb.Default{}},
			{ColId: 5, Name: catalog.Row_ID, OriginName: catalog.Row_ID, Typ: rowIDType, Hidden: true, Default: &planpb.Default{}},
		},
		Pkey: &planpb.PrimaryKeyDef{
			PkeyColName: "id",
			Cols:        []uint64{0},
			Names:       []string{"id"},
		},
		Indexes: []*planpb.IndexDef{{
			IndexName:      "idx_control",
			IndexAlgo:      catalog.MoIndexDefaultAlgo.ToString(),
			IndexTableName: "idx_control_table",
			Parts: []string{
				"user_id", "run_id", "event_type", "event_idx", catalog.CreateAlias("id"),
			},
			TableExist: true,
		}},
		Name2ColIndex: map[string]int32{
			"id": 0, "user_id": 1, "run_id": 2, "event_type": 3, "event_idx": 4,
		},
	}
	mock.ctxt.objects[mainTable.Name] = &ObjectRef{
		SchemaName: "tpch", ObjName: mainTable.Name, Obj: int64(mainTable.TblId),
	}
	mock.ctxt.tables[mainTable.Name] = mainTable
	mock.ctxt.id2name[mainTable.TblId] = mainTable.Name
	mock.ctxt.pks[mainTable.Name] = []int{0}

	addIndexHintIndexTableForTest(mock, "idx_control_table", 25461)
	mock.ctxt.tables["idx_control_table"].Cols[1].Typ = idType
}

func TestIndexJoinCompositePrefixSafetyBoundaries(t *testing.T) {
	t.Run("non-leading forced key is rejected", func(t *testing.T) {
		builder, joinID, leftScanID, leftDef := makeIndexHintJoinBuilder(t)
		leftDef.Indexes = []*planpb.IndexDef{{
			IndexName:      "idx_b_a",
			IndexTableName: "idx_join_a_table",
			Parts:          []string{"b", "a", catalog.CreateAlias("id")},
			TableExist:     true,
		}}
		require.NoError(t, builder.recordIndexHints(leftScanID, leftDef, []*tree.IndexHint{{
			HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"idx_b_a"},
		}}))
		join := builder.qry.Nodes[joinID]
		nodeCount := len(builder.qry.Nodes)

		_, err := builder.applyIndicesForJoins(
			joinID, join, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
		require.NoError(t, err)
		require.Equal(t, leftScanID, join.Children[0])
		require.Empty(t, join.RuntimeFilterBuildList)
		require.Len(t, builder.qry.Nodes, nodeCount)
	})

	t.Run("forced partial unique key requires exact prefix filter", func(t *testing.T) {
		builder, joinID, leftScanID, leftDef := makeIndexHintJoinBuilder(t)
		leftDef.Indexes = []*planpb.IndexDef{{
			IndexName:      "uidx_ab",
			IndexTableName: "idx_join_a_table",
			Parts:          []string{"a", "b"},
			Unique:         true,
			TableExist:     true,
		}}
		require.NoError(t, builder.recordIndexHints(leftScanID, leftDef, []*tree.IndexHint{{
			HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"uidx_ab"},
		}}))
		join := builder.qry.Nodes[joinID]
		nodeCount := len(builder.qry.Nodes)

		_, err := builder.applyIndicesForJoins(
			joinID, join, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
		require.NoError(t, err)
		require.Equal(t, leftScanID, join.Children[0])
		require.Empty(t, join.RuntimeFilterBuildList)
		require.Len(t, builder.qry.Nodes, nodeCount)
	})

	t.Run("forced complete unique key retains fallback", func(t *testing.T) {
		builder, joinID, leftScanID, leftDef := makeIndexHintJoinBuilder(t)
		leftDef.Indexes = []*planpb.IndexDef{{
			IndexName:      "uidx_ab",
			IndexTableName: "idx_join_a_table",
			Parts:          []string{"a", "b"},
			Unique:         true,
			TableExist:     true,
		}}
		require.NoError(t, builder.recordIndexHints(leftScanID, leftDef, []*tree.IndexHint{{
			HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"uidx_ab"},
		}}))
		join := builder.qry.Nodes[joinID]
		leftTag := builder.qry.Nodes[leftScanID].BindingTags[0]
		right := builder.qry.Nodes[join.Children[1]]
		rightTag := right.BindingTags[0]
		floatType := planpb.Type{Id: int32(types.T_float64)}
		leftDef.Cols[1].Typ = floatType
		leftDef.Cols[2].Typ = floatType
		right.TableDef.Cols[0].Typ = floatType
		right.TableDef.Cols[1].Typ = floatType
		join.OnList[0].GetF().Args[0].Typ = floatType
		join.OnList[0].GetF().Args[1].Typ = floatType
		join.OnList = append(join.OnList, ftjMakeEqExpr(
			t, ftjColExpr(leftDef, leftTag, 2), ftjColExpr(right.TableDef, rightTag, 0)))

		_, err := builder.applyIndicesForJoins(
			joinID, join, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
		require.NoError(t, err)
		require.NotEqual(t, leftScanID, join.Children[0])
		require.Empty(t, join.RuntimeFilterBuildList)
		indexJoin := builder.qry.Nodes[join.Children[0]]
		indexScan := builder.qry.Nodes[indexJoin.Children[1]]
		require.Equal(t, "uidx_ab", indexScan.IndexScanInfo.IndexName)
		require.Empty(t, indexScan.RuntimeFilterProbeList)
	})
}

func TestIndexJoinPrefersCompleteKeyOverPartialPrefix(t *testing.T) {
	for _, tc := range []struct {
		name        string
		prefixFirst bool
	}{
		{name: "broad prefix first", prefixFirst: true},
		{name: "selective complete key first"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, joinID, _, leftDef := makeIndexHintJoinBuilder(t)
			leftDef.Cols = append(leftDef.Cols, &planpb.ColDef{
				Name: "lookup", Typ: planpb.Type{Id: int32(types.T_int32)},
			})
			leftDef.Name2ColIndex["lookup"] = 3

			join := builder.qry.Nodes[joinID]
			leftScan := builder.qry.Nodes[join.Children[0]]
			leftScan.Stats.TableCnt = 1_000_000
			leftScan.Stats.Cost = 1_000_000
			right := builder.qry.Nodes[join.Children[1]]
			join.OnList = append(join.OnList, ftjMakeEqExpr(
				t,
				ftjColExpr(leftDef, leftScan.BindingTags[0], 3),
				ftjColExpr(right.TableDef, right.BindingTags[0], 0),
			))

			broadPrefix := &planpb.IndexDef{
				IndexName:      "idx_tenant_unused",
				IndexTableName: "idx_join_a_table",
				Parts:          []string{"a", "b", catalog.CreateAlias("id")},
				TableExist:     true,
			}
			completeKey := &planpb.IndexDef{
				IndexName:      "idx_lookup",
				IndexTableName: "idx_join_b_table",
				Parts:          []string{"lookup", catalog.CreateAlias("id")},
				TableExist:     true,
			}
			if tc.prefixFirst {
				leftDef.Indexes = []*planpb.IndexDef{broadPrefix, completeKey}
			} else {
				leftDef.Indexes = []*planpb.IndexDef{completeKey, broadPrefix}
			}

			_, err := builder.applyIndicesForJoins(
				joinID, join, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
			require.NoError(t, err)
			indexJoin := builder.qry.Nodes[join.Children[0]]
			require.Equal(t, planpb.Node_INDEX, indexJoin.JoinType)
			indexScan := builder.qry.Nodes[indexJoin.Children[1]]
			require.Equal(t, "idx_lookup", indexScan.IndexScanInfo.IndexName,
				"a selective complete-key lookup must not be displaced by catalog order")
		})
	}
}

func TestIndexHintJoinScopeFiltersCandidates(t *testing.T) {
	for _, tc := range []struct {
		name        string
		ignore      bool
		force       bool
		selectivity float64
		outcnt      float64
		wantRewrite bool
	}{
		{name: "control rewrites", wantRewrite: true},
		{name: "join ignore prevents rewrite", ignore: true, wantRewrite: false},
		{name: "high selectivity skips without force", selectivity: 0.8},
		{name: "force bypasses selectivity gate", force: true, selectivity: 0.8, wantRewrite: true},
		{name: "high outcnt skips without force", outcnt: 1000},
		{name: "force bypasses outcnt gate", force: true, outcnt: 1000, wantRewrite: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, joinID, leftScanID, leftDef := makeIndexHintJoinBuilder(t)
			rightScan := builder.qry.Nodes[builder.qry.Nodes[joinID].Children[1]]
			if tc.selectivity > 0 {
				rightScan.Stats.Selectivity = tc.selectivity
			}
			if tc.outcnt > 0 {
				rightScan.Stats.Outcnt = tc.outcnt
			}
			if tc.ignore {
				err := builder.recordIndexHints(leftScanID, leftDef, []*tree.IndexHint{
					{HintType: tree.HintIgnore, HintScope: tree.HintForJoin, IndexNames: []string{"idx_a"}},
				})
				require.NoError(t, err)
			}
			if tc.force {
				err := builder.recordIndexHints(leftScanID, leftDef, []*tree.IndexHint{
					{HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"idx_a"}},
				})
				require.NoError(t, err)
			}
			newID, err := builder.applyIndicesForJoins(joinID, builder.qry.Nodes[joinID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
			require.NoError(t, err)
			require.Equal(t, joinID, newID)
			if tc.wantRewrite {
				require.NotEqual(t, leftScanID, builder.qry.Nodes[joinID].Children[0])
				require.Equal(t, planpb.Node_INDEX, builder.qry.Nodes[builder.qry.Nodes[joinID].Children[0]].JoinType)
			} else {
				require.Equal(t, leftScanID, builder.qry.Nodes[joinID].Children[0])
			}
		})
	}
}

func TestIndexJoinPreservesScanAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name               string
		path, joinPath     []string
		direct, joinDirect string
	}{
		{name: "direct scan must not borrow join view", joinPath: []string{"db.other"}, joinDirect: "db.other"},
		{name: "definer view with no join context", path: []string{"db.v"}, direct: "db.v"},
		{name: "nested view keeps full path", path: []string{"db.outer", "db.inner"}, direct: "db.inner", joinPath: []string{"db.outer"}, joinDirect: "db.outer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, joinID, scanID, _ := makeIndexHintJoinBuilder(t)
			scan := builder.qry.Nodes[scanID]
			scan.OriginViews, scan.DirectView = tc.path, tc.direct
			scan.ScanSnapshot = &planpb.Snapshot{Tenant: &planpb.SnapshotTenant{TenantID: 7}}
			scanCtx := NewBindContext(builder, nil)
			scanCtx.viewChain, scanCtx.directView = tc.path, tc.direct
			builder.ctxByNode[scanID] = scanCtx
			builder.ctxByNode[joinID] = nil
			if tc.joinPath != nil {
				joinCtx := NewBindContext(builder, nil)
				joinCtx.viewChain, joinCtx.directView = tc.joinPath, tc.joinDirect
				builder.ctxByNode[joinID] = joinCtx
			}
			_, err := builder.applyIndicesForJoins(joinID, builder.qry.Nodes[joinID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
			require.NoError(t, err)
			indexJoin := builder.qry.Nodes[builder.qry.Nodes[joinID].Children[0]]
			require.Equal(t, planpb.Node_INDEX, indexJoin.JoinType)
			indexScan := builder.qry.Nodes[indexJoin.Children[1]]
			require.True(t, indexScan.IndexScanInfo.IsIndexScan)
			require.Equal(t, scan.OriginViews, indexScan.OriginViews)
			require.Equal(t, scan.DirectView, indexScan.DirectView)
			require.Equal(t, scan.ScanSnapshot, indexScan.ScanSnapshot)
			require.Equal(t, scan.ObjRef, indexScan.ParentObjRef)
		})
	}
}

func TestIndexJoinBuildsVersionedSerializedRuntimeFilter(t *testing.T) {
	builder, joinID, leftScanID, _ := makeIndexHintJoinBuilder(t)
	join := builder.qry.Nodes[joinID]

	newID, err := builder.applyIndicesForJoins(
		joinID, join, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)
	require.NotEqual(t, leftScanID, join.Children[0])
	require.Len(t, join.RuntimeFilterBuildList, 1)

	buildSpec := join.RuntimeFilterBuildList[0]
	require.Equal(t,
		planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_SERIAL_FULL_V1,
		buildSpec.KeyEncoding)
	require.True(t, buildSpec.MatchPrefix)
	require.Equal(t,
		[]planpb.Type{{Id: int32(types.T_int32)}},
		buildSpec.KeyComponentProbeTypes)
	require.Nil(t, buildSpec.Expr)
	require.Equal(t, int32(0),
		buildSpec.BuildExpr.GetF().Args[0].GetCol().ColPos)

	indexJoin := builder.qry.Nodes[join.Children[0]]
	require.Equal(t, planpb.Node_INDEX, indexJoin.JoinType)
	indexScan := builder.qry.Nodes[indexJoin.Children[1]]
	require.Len(t, indexScan.RuntimeFilterProbeList, 1)
	require.Equal(t, buildSpec.Tag, indexScan.RuntimeFilterProbeList[0].Tag)
}

func TestEnumIndexJoinsRemainEligible(t *testing.T) {
	rt := moruntime.ServiceRuntime("")
	original, hadOriginal := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	rt.SetGlobalVariables(
		moruntime.MOProtocolVersion, defines.MORPCVersion8)
	t.Cleanup(func() {
		if hadOriginal {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, original)
		} else {
			rt.SetGlobalVariables(
				moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})

	enumType := planpb.Type{
		Id:         int32(types.T_enum),
		Enumvalues: "small,large",
	}
	setJoinKeyType := func(
		builder *QueryBuilder,
		join *planpb.Node,
		leftDef *planpb.TableDef,
	) {
		right := builder.qry.Nodes[join.Children[1]]
		leftDef.Cols[1].Typ = enumType
		right.TableDef.Cols[1].Typ = enumType
		join.OnList[0].GetF().Args[0].Typ = enumType
		join.OnList[0].GetF().Args[1].Typ = enumType
	}

	t.Run("serialized secondary index", func(t *testing.T) {
		builder, joinID, leftScanID, leftDef :=
			makeIndexHintJoinBuilder(t)
		join := builder.qry.Nodes[joinID]
		setJoinKeyType(builder, join, leftDef)

		_, err := builder.applyIndicesForJoins(
			joinID, join, map[[2]int32]int{},
			map[[2]int32]*planpb.Expr{})
		require.NoError(t, err)
		require.NotEqual(t, leftScanID, join.Children[0])
		require.Len(t, join.RuntimeFilterBuildList, 1)
		spec := join.RuntimeFilterBuildList[0]
		require.Equal(t,
			planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_SERIAL_FULL_V1,
			spec.KeyEncoding)
		require.Equal(t, []planpb.Type{enumType},
			spec.KeyComponentProbeTypes)
	})

	t.Run("direct unique index", func(t *testing.T) {
		builder, joinID, leftScanID, leftDef :=
			makeIndexHintJoinBuilder(t)
		join := builder.qry.Nodes[joinID]
		setJoinKeyType(builder, join, leftDef)
		leftDef.Indexes = []*planpb.IndexDef{{
			IndexName:      "uidx_a",
			IndexTableName: "idx_join_a_table",
			Parts:          []string{"a"},
			Unique:         true,
			TableExist:     true,
		}}
		mockCtx := builder.compCtx.(*fullTextJoinMockCompilerContext)
		mockCtx.tables["idx_join_a_table"].Cols[0].Typ = enumType

		_, err := builder.applyIndicesForJoins(
			joinID, join, map[[2]int32]int{},
			map[[2]int32]*planpb.Expr{})
		require.NoError(t, err)
		require.NotEqual(t, leftScanID, join.Children[0])
		require.Len(t, join.RuntimeFilterBuildList, 1)
		spec := join.RuntimeFilterBuildList[0]
		require.Equal(t,
			planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
			spec.KeyEncoding)
		require.Equal(t, int32(types.T_enum), spec.ProbeType.Id)
		require.Equal(t, int32(types.T_enum), spec.BuildExpr.Typ.Id)
	})
}

func TestIndexJoinSkipsUnsafeSerializedRuntimeFilter(t *testing.T) {
	builder, joinID, leftScanID, leftDef := makeIndexHintJoinBuilder(t)
	join := builder.qry.Nodes[joinID]
	right := builder.qry.Nodes[join.Children[1]]
	floatType := planpb.Type{Id: int32(types.T_float64)}
	leftDef.Cols[1].Typ = floatType
	right.TableDef.Cols[1].Typ = floatType
	join.OnList[0].GetF().Args[0].Typ = floatType
	join.OnList[0].GetF().Args[1].Typ = floatType
	nodeCount := len(builder.qry.Nodes)
	statsBefore := DeepCopyStats(builder.qry.Nodes[leftScanID].Stats)

	newID, err := builder.applyIndicesForJoins(
		joinID, join, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)
	require.Equal(t, leftScanID, join.Children[0])
	require.Empty(t, join.RuntimeFilterBuildList)
	require.Equal(t, nodeCount, len(builder.qry.Nodes))
	require.Equal(t, statsBefore, builder.qry.Nodes[leftScanID].Stats)
}

func TestIndexJoinSerializedRuntimeFilterUsesCompactedHashSlot(t *testing.T) {
	builder, joinID, _, _ := makeIndexHintJoinBuilder(t)
	join := builder.qry.Nodes[joinID]
	join.OnList = append(
		[]*planpb.Expr{MakePlan2BoolConstExprWithType(true)},
		join.OnList...,
	)

	_, err := builder.applyIndicesForJoins(
		joinID, join, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Len(t, join.RuntimeFilterBuildList, 1)
	require.Equal(t, int32(0),
		join.RuntimeFilterBuildList[0].
			BuildExpr.GetF().Args[0].GetCol().ColPos,
		"residual OnList predicates must not shift compact HashBuild key slots")
}

func TestUniqueIndexRuntimeFilterUsesSelectedHashSlot(t *testing.T) {
	rt := moruntime.ServiceRuntime("")
	original, hadOriginal := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	rt.SetGlobalVariables(
		moruntime.MOProtocolVersion, defines.MORPCVersion8)
	t.Cleanup(func() {
		if hadOriginal {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, original)
		} else {
			rt.SetGlobalVariables(
				moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})

	builder, joinID, _, leftDef := makeIndexHintJoinBuilder(t)
	leftDef.Indexes = []*planpb.IndexDef{{
		IndexName:      "uidx_b",
		IndexTableName: "idx_join_b_table",
		Parts:          []string{"b"},
		Unique:         true,
		TableExist:     true,
	}}
	mockCtx := builder.compCtx.(*fullTextJoinMockCompilerContext)
	mockCtx.tables["idx_join_b_table"].Cols[0].Typ =
		planpb.Type{Id: int32(types.T_int32)}

	join := builder.qry.Nodes[joinID]
	leftTag := builder.qry.Nodes[join.Children[0]].BindingTags[0]
	right := builder.qry.Nodes[join.Children[1]]
	rightTag := right.BindingTags[0]
	// The existing a=b predicate occupies HashBuild slot 0. The unique index
	// matches this second b=a predicate and must therefore publish slot 1.
	join.OnList = append(join.OnList, ftjMakeEqExpr(
		t,
		ftjColExpr(leftDef, leftTag, 2),
		ftjColExpr(right.TableDef, rightTag, 0),
	))

	_, err := builder.applyIndicesForJoins(
		joinID, join, map[[2]int32]int{},
		map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Len(t, join.RuntimeFilterBuildList, 1)
	spec := DeepCopyRuntimeFilterSpec(join.RuntimeFilterBuildList[0])
	require.Equal(t,
		planpb.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
		spec.KeyEncoding)
	require.Equal(t, int32(1), spec.BuildExpr.GetCol().ColPos)

	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	proc.SetMessageBoard(message.NewMessageBoard())
	first := testutil.MakeInt32Vector([]int32{901, 902, 903}, nil, proc.Mp())
	selected := testutil.MakeInt32Vector([]int32{11, 12, 13}, nil, proc.Mp())
	input := batch.NewWithSize(2)
	input.Vecs[0] = first
	input.Vecs[1] = selected
	input.SetRowCount(3)
	child := colexec.NewMockOperator().WithBatchs(
		[]*batch.Batch{input, nil})
	arg := hashbuild.NewArgument()
	arg.JoinMapTag = 9002
	arg.JoinMapRefCnt = 1
	arg.NeedHashMap = true
	arg.Conditions = []*planpb.Expr{
		GetColExpr(planpb.Type{Id: int32(types.T_int32)}, 0, 0),
		GetColExpr(planpb.Type{Id: int32(types.T_int32)}, 0, 1),
	}
	arg.RuntimeFilterSpec = spec
	arg.AppendChild(child)
	registry, account := installIndexPlanHashBuildAllocation(t, arg)
	require.NoError(t, child.Prepare(proc))
	require.NoError(t, arg.Prepare(proc))
	result, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)

	receiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		proc.GetMessageBoard(),
	)
	msgs, done, err := receiver.ReceiveMessage(false, proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, msgs, 1)
	runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_IN), runtimeFilter.Typ)
	payload := vector.NewVec(types.T_any.ToType())
	require.NoError(t, payload.UnmarshalBinary(runtimeFilter.Data))
	require.Equal(t, []int32{11, 12, 13},
		vector.MustFixedColNoTypeCheck[int32](payload))

	payload.Free(proc.Mp())
	runtimeFilter.Destroy()
	arg.Free(proc, false, nil)
	proc.GetMessageBoard().Reset()
	finishIndexPlanHashBuildAllocation(t, registry, account, arg)
	child.Free(proc, false, nil)
	arg.Release()
	child.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestIndexJoinGeneratedSerializedRuntimeFilterExecutesEndToEnd(t *testing.T) {
	rt := moruntime.ServiceRuntime("")
	original, hadOriginal := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	rt.SetGlobalVariables(
		moruntime.MOProtocolVersion, defines.MORPCVersion8)
	t.Cleanup(func() {
		if hadOriginal {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, original)
		} else {
			rt.SetGlobalVariables(
				moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})

	builder, joinID, _, _ := makeIndexHintJoinBuilder(t)
	join := builder.qry.Nodes[joinID]
	join.OnList = append(
		[]*planpb.Expr{MakePlan2BoolConstExprWithType(true)},
		join.OnList...,
	)
	_, err := builder.applyIndicesForJoins(
		joinID, join, map[[2]int32]int{},
		map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Len(t, join.RuntimeFilterBuildList, 1)
	spec := DeepCopyRuntimeFilterSpec(join.RuntimeFilterBuildList[0])
	require.Nil(t, spec.Expr)
	require.NotNil(t, spec.BuildExpr)
	require.True(t, spec.MatchPrefix)

	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	proc.SetMessageBoard(message.NewMessageBoard())
	values := make([]int32, 37)
	for i := range values {
		values[i] = int32(i*17 - 101)
	}
	inputVec := testutil.MakeInt32Vector(values, nil, proc.Mp())
	input := batch.NewWithSize(1)
	input.Vecs[0] = inputVec
	input.SetRowCount(len(values))

	encoder, err := function.NewSerialValueEncoder(inputVec)
	require.NoError(t, err)
	packer := types.NewPacker()
	expected := make(map[string]struct{}, len(values))
	fullKeys := vector.NewVec(types.T_varchar.ToType())
	for i := range values {
		packer.Reset()
		encoder(inputVec, i, packer)
		expected[string(packer.GetBuf())] = struct{}{}
		packer.EncodeInt64(int64(i + 1))
		require.NoError(t, vector.AppendBytes(
			fullKeys, packer.GetBuf(), false, proc.Mp()))
	}
	packer.Reset()
	packer.EncodeInt32(999_999)
	packer.EncodeInt64(1)
	require.NoError(t, vector.AppendBytes(
		fullKeys, packer.GetBuf(), false, proc.Mp()))
	packer.Close()

	child := colexec.NewMockOperator().WithBatchs(
		[]*batch.Batch{input, nil})
	arg := hashbuild.NewArgument()
	arg.JoinMapTag = 9001
	arg.JoinMapRefCnt = 1
	arg.NeedHashMap = true
	arg.HashOnPK = true
	arg.Conditions = []*planpb.Expr{GetColExpr(
		planpb.Type{Id: int32(types.T_int32)}, 0, 0)}
	arg.RuntimeFilterSpec = spec
	arg.AppendChild(child)
	registry, account := installIndexPlanHashBuildAllocation(t, arg)
	require.NoError(t, child.Prepare(proc))
	require.NoError(t, arg.Prepare(proc))
	result, err := vm.Exec(arg, proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, result.Status)

	receiver := message.NewMessageReceiver(
		[]int32{spec.Tag},
		message.AddrBroadCastOnCurrentCN(),
		proc.GetMessageBoard(),
	)
	msgs, done, err := receiver.ReceiveMessage(false, proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, msgs, 1)
	runtimeFilter, ok := msgs[0].(message.RuntimeFilterMessage)
	require.True(t, ok)
	require.Equal(t, int32(message.RuntimeFilter_IN), runtimeFilter.Typ)
	require.Equal(t, int32(len(values)), runtimeFilter.Card)

	payload := vector.NewVec(types.T_any.ToType())
	require.NoError(t, payload.UnmarshalBinary(runtimeFilter.Data))
	require.Equal(t, len(values), payload.Length())
	for i := 0; i < payload.Length(); i++ {
		key := string(payload.GetBytesAt(i))
		_, exists := expected[key]
		require.Truef(t, exists, "unexpected serialized key at row %d", i)
		delete(expected, key)
	}
	require.Empty(t, expected)

	fullBatch := batch.NewWithSize(1)
	fullBatch.Vecs[0] = fullKeys
	fullBatch.SetRowCount(fullKeys.Length())
	inExpr := MakeInExpr(
		proc.Ctx,
		GetColExpr(
			planpb.Type{Id: int32(types.T_varchar)}, 0, 0),
		runtimeFilter.Card,
		runtimeFilter.Data,
		true,
	)
	matches, freeMatches, err := colexec.GetReadonlyResultFromExpression(
		proc, inExpr, []*batch.Batch{fullBatch})
	require.NoError(t, err)
	matchValues := vector.MustFixedColNoTypeCheck[bool](matches)
	require.Len(t, matchValues, len(values)+1)
	for i := range values {
		require.Truef(t, matchValues[i],
			"generated prefix filter rejected row %d", i)
	}
	require.False(t, matchValues[len(values)])
	freeMatches()

	fullBatch.Clean(proc.Mp())
	payload.Free(proc.Mp())
	runtimeFilter.Destroy()
	arg.Free(proc, false, nil)
	proc.GetMessageBoard().Reset()
	finishIndexPlanHashBuildAllocation(t, registry, account, arg)
	child.Free(proc, false, nil)
	arg.Release()
	child.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func installIndexPlanHashBuildAllocation(
	t testing.TB,
	arg *hashbuild.HashBuild,
) (*mpool.AllocationAccountRegistry, *mpool.AllocationAccount) {
	t.Helper()
	registry, err := mpool.NewAllocationAccountRegistry(1, 4_096)
	require.NoError(t, err)
	account, err := registry.Open(1 << 60)
	require.NoError(t, err)
	require.NoError(t, arg.SetAllocationAccount(account))
	return registry, account
}

func finishIndexPlanHashBuildAllocation(
	t testing.TB,
	registry *mpool.AllocationAccountRegistry,
	account *mpool.AllocationAccount,
	arg *hashbuild.HashBuild,
) {
	t.Helper()
	require.NoError(t, arg.ClearAllocationAccount(account))
	snapshot, first, err := registry.CompleteTerminal(account)
	require.NoError(t, err)
	require.True(t, first)
	require.Zero(t, snapshot.Used)
}

func TestForceIndexForJoinBuildsRightAccessWithoutReorder(t *testing.T) {
	builder, joinID, leftScanID, _ := makeIndexHintJoinBuilder(t)
	joinNode := builder.qry.Nodes[joinID]
	rightScanID := joinNode.Children[1]
	rightScan := builder.qry.Nodes[rightScanID]
	rightScan.TableDef.Indexes = []*planpb.IndexDef{{
		IndexName:      "idx_b",
		IndexAlgo:      catalog.MoIndexDefaultAlgo.ToString(),
		IndexTableName: "idx_join_b_table",
		Parts:          []string{"b", catalog.CreateAlias("a")},
		TableExist:     true,
	}}
	rightScan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}}
	rightScan.ObjRef = &planpb.ObjectRef{ObjName: "right_t"}
	rightScan.Stats = &planpb.Stats{TableCnt: 1000, Cost: 1000}

	err := builder.recordIndexHints(rightScanID, rightScan.TableDef, []*tree.IndexHint{{
		HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"idx_b"},
	}})
	require.NoError(t, err)

	newID, err := builder.applyIndicesForJoins(joinID, joinNode, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)
	require.Equal(t, leftScanID, joinNode.Children[0])
	require.NotEqual(t, rightScanID, joinNode.Children[1])
	indexJoin := builder.qry.Nodes[joinNode.Children[1]]
	require.Equal(t, planpb.Node_INDEX, indexJoin.JoinType)
	require.Equal(t, rightScanID, indexJoin.Children[0])
}

func TestForceIndexForJoinReplacesFilterIndexWrapper(t *testing.T) {
	builder, joinID, _, _ := makeIndexHintJoinBuilder(t)
	joinNode := builder.qry.Nodes[joinID]
	rightScanID := joinNode.Children[1]
	rightScan := builder.qry.Nodes[rightScanID]
	rightScan.TableDef.Indexes = []*planpb.IndexDef{
		{IndexName: "idx_filter", IndexTableName: "idx_join_a_table", Parts: []string{"a", catalog.CreateAlias("b")}, TableExist: true},
		{IndexName: "idx_join", IndexTableName: "idx_join_b_table", Parts: []string{"b", catalog.CreateAlias("a")}, TableExist: true},
	}
	rightScan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}}
	rightScan.ObjRef = &planpb.ObjectRef{ObjName: "right_t"}
	require.NoError(t, builder.recordIndexHints(rightScanID, rightScan.TableDef, []*tree.IndexHint{{
		HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"idx_join"},
	}}))

	filterIndexScanID := int32(len(builder.qry.Nodes))
	builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
		NodeId:   filterIndexScanID,
		NodeType: planpb.Node_TABLE_SCAN,
		IndexScanInfo: planpb.IndexScanInfo{
			IsIndexScan: true, IndexName: "idx_filter", BelongToTable: "right_t",
		},
	})
	builder.ctxByNode = append(builder.ctxByNode, builder.ctxByNode[joinID])
	filterWrapperID := int32(len(builder.qry.Nodes))
	builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
		NodeId:   filterWrapperID,
		NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INDEX,
		Children: []int32{rightScanID, filterIndexScanID},
	})
	builder.ctxByNode = append(builder.ctxByNode, builder.ctxByNode[joinID])
	joinNode.Children[1] = filterWrapperID

	newID, err := builder.applyIndicesForJoins(joinID, joinNode, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)
	require.NotEqual(t, filterWrapperID, joinNode.Children[1])
	forcedWrapper := builder.qry.Nodes[joinNode.Children[1]]
	require.Equal(t, planpb.Node_INDEX, forcedWrapper.JoinType)
	forcedIndexScan := builder.qry.Nodes[forcedWrapper.Children[1]]
	require.Equal(t, "idx_join", forcedIndexScan.IndexScanInfo.IndexName)
}

func TestForceIndexForJoinReplacesRealCoveringFilterScan(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)
	tableDef := mock.ctxt.tables["index_hint_t"]
	tableDef.Indexes = append([]*planpb.IndexDef{
		{IndexName: "idx_filter", IndexTableName: "idx_hint_filter", Parts: []string{"a", "b", catalog.CreateAlias("id")}, TableExist: true},
		{IndexName: "idx_join", IndexTableName: "idx_hint_join", Parts: []string{"b", "a", catalog.CreateAlias("id")}, TableExist: true},
	}, tableDef.Indexes...)
	addIndexHintIndexTableForTest(mock, "idx_hint_filter", 25363)
	addIndexHintIndexTableForTest(mock, "idx_hint_join", 25364)

	queryPlan, err := runOneStmt(mock, t, `
		select l.a, r.a, r.b
		from index_hint_t l
		join index_hint_t r force index for join(idx_join) on l.b = r.b
		where r.a = 1`)
	require.NoError(t, err)
	reachableIndexes := reachableIndexScanNames(queryPlan.GetQuery())
	require.Contains(t, reachableIndexes, "idx_join")
	require.NotContains(t, reachableIndexes, "idx_filter")
}

func reachableIndexScanNames(query *planpb.Query) []string {
	if query == nil {
		return nil
	}
	visited := make(map[int32]struct{})
	var names []string
	var visit func(int32)
	visit = func(nodeID int32) {
		if nodeID < 0 || int(nodeID) >= len(query.Nodes) {
			return
		}
		if _, ok := visited[nodeID]; ok {
			return
		}
		visited[nodeID] = struct{}{}
		node := query.Nodes[nodeID]
		if node == nil {
			return
		}
		if node.IndexScanInfo.IsIndexScan {
			names = append(names, node.IndexScanInfo.IndexName)
		}
		for _, childID := range node.Children {
			visit(childID)
		}
	}
	for _, rootID := range query.Steps {
		visit(rootID)
	}
	return names
}

func TestForcePrimaryForJoinPreservesHashOnPKDirection(t *testing.T) {
	builder, joinID, leftScanID, _ := makeIndexHintJoinBuilder(t)
	joinNode := builder.qry.Nodes[joinID]
	rightScanID := joinNode.Children[1]
	rightScan := builder.qry.Nodes[rightScanID]
	rightScan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "b", Names: []string{"b"}}
	require.NoError(t, builder.recordIndexHints(rightScanID, rightScan.TableDef, []*tree.IndexHint{{
		HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{PrimaryKeyName},
	}}))
	joinNode.Stats.HashmapStats.HashOnPK = true
	onList := DeepCopyExprList(joinNode.OnList)

	newID, err := builder.applyIndicesForJoins(joinID, joinNode, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)
	require.Equal(t, []int32{leftScanID, rightScanID}, joinNode.Children)
	require.Equal(t, onList, joinNode.OnList)
	require.True(t, joinNode.Stats.HashmapStats.HashOnPK)
}

func TestForceIndexForJoinReturnsMetadataErrorsAtomically(t *testing.T) {
	for _, nilMetadata := range []bool{false, true} {
		builder, joinID, leftScanID, leftDef := makeIndexHintJoinBuilder(t)
		builder.compCtx = &indexHintResolveFailureContext{
			MockCompilerContext: NewMockCompilerContext(true), nilMetadata: nilMetadata,
		}
		require.NoError(t, builder.recordIndexHints(leftScanID, leftDef, []*tree.IndexHint{{
			HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"idx_a"},
		}}))
		joinNode := builder.qry.Nodes[joinID]
		children := slices.Clone(joinNode.Children)
		onList := DeepCopyExprList(joinNode.OnList)
		nodeCount := len(builder.qry.Nodes)

		newID, err := builder.applyIndicesForJoins(joinID, joinNode, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
		require.Error(t, err)
		require.Equal(t, int32(-1), newID)
		require.Equal(t, nodeCount, len(builder.qry.Nodes))
		require.Equal(t, children, joinNode.Children)
		require.Equal(t, onList, joinNode.OnList)
		require.Empty(t, joinNode.RuntimeFilterBuildList)
	}
}

func TestRightForceIndexForJoinRollsBackSwapOnMetadataError(t *testing.T) {
	builder, joinID, _, _ := makeIndexHintJoinBuilder(t)
	builder.compCtx = &indexHintResolveFailureContext{MockCompilerContext: NewMockCompilerContext(true)}
	joinNode := builder.qry.Nodes[joinID]
	rightScanID := joinNode.Children[1]
	rightScan := builder.qry.Nodes[rightScanID]
	rightScan.TableDef.Indexes = []*planpb.IndexDef{{
		IndexName: "idx_b", IndexAlgo: catalog.MoIndexDefaultAlgo.ToString(),
		IndexTableName: "idx_join_b_table", Parts: []string{"b", catalog.CreateAlias("a")}, TableExist: true,
	}}
	rightScan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}}
	rightScan.ObjRef = &planpb.ObjectRef{ObjName: "right_t"}
	require.NoError(t, builder.recordIndexHints(rightScanID, rightScan.TableDef, []*tree.IndexHint{{
		HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"idx_b"},
	}}))
	children := slices.Clone(joinNode.Children)
	onList := DeepCopyExprList(joinNode.OnList)

	newID, err := builder.applyIndicesForJoins(joinID, joinNode, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.Error(t, err)
	require.Equal(t, int32(-1), newID)
	require.Equal(t, children, joinNode.Children)
	require.Equal(t, onList, joinNode.OnList)
}

func TestForceIndexForJoinAllowsForcingBothSides(t *testing.T) {
	builder, joinID, leftScanID, leftDef := makeIndexHintJoinBuilder(t)
	joinNode := builder.qry.Nodes[joinID]
	rightScanID := joinNode.Children[1]
	rightDef := builder.qry.Nodes[rightScanID].TableDef
	rightDef.Indexes = []*planpb.IndexDef{{
		IndexName: "idx_b", IndexAlgo: catalog.MoIndexDefaultAlgo.ToString(),
		IndexTableName: "idx_join_b_table", Parts: []string{"b", catalog.CreateAlias("a")}, TableExist: true,
	}}
	rightDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}}
	builder.qry.Nodes[rightScanID].ObjRef = &planpb.ObjectRef{ObjName: "right_t"}
	require.NoError(t, builder.recordIndexHints(leftScanID, leftDef, []*tree.IndexHint{{
		HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"idx_a"},
	}}))
	require.NoError(t, builder.recordIndexHints(rightScanID, rightDef, []*tree.IndexHint{{
		HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"idx_b"},
	}}))

	newID, err := builder.applyIndicesForJoins(joinID, joinNode, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)
	require.NotEqual(t, leftScanID, joinNode.Children[0])
	indexJoin := builder.qry.Nodes[joinNode.Children[0]]
	require.Equal(t, planpb.Node_INDEX, indexJoin.JoinType)
	require.Equal(t, "idx_a", builder.qry.Nodes[indexJoin.Children[1]].IndexScanInfo.IndexName)
	require.Equal(t, "idx_b", findIndexScanNameForTable(builder.qry, "right_t"))
}

func findIndexScanNameForTable(query *planpb.Query, table string) string {
	for _, node := range query.Nodes {
		if node.IndexScanInfo.IsIndexScan && node.IndexScanInfo.BelongToTable == table {
			return node.IndexScanInfo.IndexName
		}
	}
	return ""
}

func TestForceIndexForJoinDoesNotBlockOuterJoinFilterAccess(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)
	addOuterJoinHintTable := func(name, indexName string, tableID uint64) {
		tableDef := DeepCopyTableDef(mock.ctxt.tables["index_hint_t"], true)
		tableDef.Name = name
		tableDef.TblId = tableID
		tableDef.Indexes = []*planpb.IndexDef{{
			IndexName: indexName, IndexTableName: "idx_hint_a",
			Parts: []string{"a", catalog.CreateAlias("id")}, TableExist: true,
		}}
		mock.ctxt.objects[name] = &ObjectRef{SchemaName: "tpch", ObjName: name, Obj: int64(tableID)}
		mock.ctxt.tables[name] = tableDef
		mock.ctxt.id2name[tableID] = name
		mock.ctxt.pks[name] = []int{0}
	}
	addOuterJoinHintTable("left_hint_t", "idx_left_a", 25361)
	addOuterJoinHintTable("right_hint_t", "idx_right_a", 25362)

	queryPlan, err := runOneStmt(mock, t, `
		select l.a
		from left_hint_t l force index for join(idx_left_a)
		left join right_hint_t r on l.a = r.a
		where l.a = 1`)
	require.NoError(t, err)
	require.Equal(t, "idx_left_a", findIndexScanNameForTable(queryPlan.GetQuery(), "left_hint_t"))

	queryPlan, err = runOneStmt(mock, t, `
		select r.a
		from left_hint_t l
		right join right_hint_t r force index for join(idx_right_a) on l.a = r.a
		where r.a = 1`)
	require.NoError(t, err)
	require.Equal(t, "idx_right_a", findIndexScanNameForTable(queryPlan.GetQuery(), "right_hint_t"))
}

func TestForceIndexForJoinIsConsumedInsideThreeTableTree(t *testing.T) {
	builder, innerJoinID, _, _ := makeIndexHintJoinBuilder(t)
	innerJoin := builder.qry.Nodes[innerJoinID]
	targetScanID := innerJoin.Children[1]
	targetScan := builder.qry.Nodes[targetScanID]
	targetScan.TableDef.Indexes = []*planpb.IndexDef{{
		IndexName: "idx_b", IndexAlgo: catalog.MoIndexDefaultAlgo.ToString(),
		IndexTableName: "idx_join_b_table", Parts: []string{"b", catalog.CreateAlias("a")}, TableExist: true,
	}}
	targetScan.TableDef.Pkey = &planpb.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}}
	targetScan.ObjRef = &planpb.ObjectRef{ObjName: "target_t"}
	targetScan.Stats = &planpb.Stats{TableCnt: 1000, Cost: 1000}
	require.NoError(t, builder.recordIndexHints(targetScanID, targetScan.TableDef, []*tree.IndexHint{{
		HintType: tree.HintForce, HintScope: tree.HintForJoin, IndexNames: []string{"idx_b"},
	}}))

	ctx := builder.ctxByNode[innerJoinID]
	thirdTag := builder.genNewBindTag()
	thirdDef := &planpb.TableDef{
		Name: "third_t", Cols: []*planpb.ColDef{{Name: "a", Typ: planpb.Type{Id: int32(types.T_int32)}}},
		Name2ColIndex: map[string]int32{"a": 0},
	}
	thirdScanID := builder.appendNode(makeJoinIndexTestScan(thirdDef, thirdTag), ctx)
	outerCond := ftjMakeEqExpr(t, ftjColExpr(targetScan.TableDef, targetScan.BindingTags[0], 0), ftjColExpr(thirdDef, thirdTag, 0))
	outerJoinID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_JOIN, JoinType: planpb.Node_INNER,
		Children: []int32{innerJoinID, thirdScanID}, OnList: []*planpb.Expr{outerCond},
	}, ctx)

	newID, err := builder.applyIndices(outerJoinID, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, outerJoinID, newID)
	require.NotEqual(t, targetScanID, innerJoin.Children[1])
	require.Equal(t, planpb.Node_INDEX, builder.qry.Nodes[innerJoin.Children[1]].JoinType)
	require.Equal(t, targetScanID, builder.qry.Nodes[innerJoin.Children[1]].Children[0])
}

func TestForceIndexPrepassStopsAtQueryBlockBoundary(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	outerCtx := NewBindContext(builder, nil)
	innerCtx := NewBindContext(builder, outerCtx)
	scanTag := builder.genNewBindTag()
	projectTag := builder.genNewBindTag()
	typ := planpb.Type{Id: int32(types.T_int32)}
	tableDef := &planpb.TableDef{
		Name:          "t",
		Cols:          []*planpb.ColDef{{Name: "a", Typ: typ}},
		Name2ColIndex: map[string]int32{"a": 0},
		Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
		Indexes: []*planpb.IndexDef{{
			IndexName: "idx_a", IndexAlgo: catalog.MoIndexDefaultAlgo.ToString(),
			IndexTableName: "idx_a_table", Parts: []string{"a"}, TableExist: true,
		}},
	}
	scanID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{scanTag}, TableDef: tableDef,
		ObjRef: &planpb.ObjectRef{ObjName: "t"},
	}, innerCtx)
	require.NoError(t, builder.recordIndexHints(scanID, tableDef, []*tree.IndexHint{
		{HintType: tree.HintForce, HintScope: tree.HintForOrderBy, IndexNames: []string{"idx_a"}},
		{HintType: tree.HintForce, HintScope: tree.HintForGroupBy, IndexNames: []string{PrimaryKeyName}},
	}))
	aggID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_AGG, Children: []int32{scanID}, GroupBy: []*planpb.Expr{GetColExpr(typ, scanTag, 0)},
	}, innerCtx)
	projectID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_PROJECT, Children: []int32{aggID}, BindingTags: []int32{projectTag},
		ProjectList: []*planpb.Expr{GetColExpr(typ, scanTag, 0)},
	}, outerCtx)
	sortID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_SORT, Children: []int32{projectID},
		OrderBy: []*planpb.OrderBySpec{{Expr: GetColExpr(typ, projectTag, 0)}},
	}, outerCtx)

	newID, err := builder.applyScanOrderingAndHints(sortID, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, sortID, newID)
	require.Equal(t, aggID, builder.qry.Nodes[projectID].Children[0])
	require.Equal(t, scanID, builder.qry.Nodes[aggID].Children[0])
	require.True(t, builder.isScanProtected(scanID))
	require.Empty(t, findFirstIndexScanName(&planpb.Plan{Plan: &planpb.Plan_Query{Query: builder.qry}}))
	require.Len(t, builder.qry.Nodes, 4)
}

func makeIndexHintJoinBuilder(t *testing.T) (*QueryBuilder, int32, int32, *planpb.TableDef) {
	builder := NewQueryBuilder(planpb.Query_SELECT, newFullTextJoinMockCompilerContext(), false, true)
	ctx := NewBindContext(builder, nil)
	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()
	leftDef := makeJoinHintTestTableDef()
	rightDef := &planpb.TableDef{
		Name: "right_t",
		Cols: []*planpb.ColDef{
			{Name: "a", Typ: planpb.Type{Id: int32(types.T_int32)}},
			{Name: "b", Typ: planpb.Type{Id: int32(types.T_int32)}},
		},
		Name2ColIndex: map[string]int32{"a": 0, "b": 1},
	}
	leftScanID := builder.appendNode(makeJoinIndexTestScan(leftDef, leftTag), ctx)
	rightScanID := builder.appendNode(makeJoinIndexTestScan(rightDef, rightTag), ctx)
	builder.qry.Nodes[rightScanID].Stats.Outcnt = 0
	builder.qry.Nodes[rightScanID].Stats.Selectivity = 0.01
	registerFullTextJoinRegularIndexTable(builder, "idx_join_a_table")
	registerFullTextJoinRegularIndexTable(builder, "idx_join_b_table")
	joinCond := ftjMakeEqExpr(t, ftjColExpr(leftDef, leftTag, 1), ftjColExpr(rightDef, rightTag, 1))
	joinID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_JOIN,
		Children: []int32{leftScanID, rightScanID},
		JoinType: planpb.Node_INNER,
		OnList:   []*planpb.Expr{joinCond},
	}, ctx)
	return builder, joinID, leftScanID, leftDef
}

func TestIndexHintOrderScopeControlsTopSortRewrite(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	tag := builder.genNewBindTag()
	indexScan := &planpb.Node{
		NodeId:      1,
		NodeType:    planpb.Node_TABLE_SCAN,
		BindingTags: []int32{tag},
		TableDef: &planpb.TableDef{
			Name: "idx_table",
			Cols: []*planpb.ColDef{
				{Name: catalog.IndexTableIndexColName, Typ: planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
				{Name: catalog.IndexTablePrimaryColName, Typ: planpb.Type{Id: int32(types.T_int32)}},
			},
		},
		IndexScanInfo: planpb.IndexScanInfo{
			IsIndexScan: true,
			IndexName:   "idx_a",
			Parts:       []string{"a", catalog.CreateAlias("id")},
		},
	}
	require.True(t, builder.regularIndexScanAllowedByOrderHints(indexScan))
	builder.indexHintsByScan = map[int32]*indexHintSet{
		indexScan.NodeId: {
			order: indexHintScopeSet{ignore: map[string]struct{}{"idx_a": {}}},
		},
	}
	require.False(t, builder.regularIndexScanAllowedByOrderHints(indexScan))
}

func makeJoinHintTestTableDef() *planpb.TableDef {
	return &planpb.TableDef{
		Name: "left_t",
		Cols: []*planpb.ColDef{
			{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64)}},
			{Name: "a", Typ: planpb.Type{Id: int32(types.T_int32)}},
			{Name: "b", Typ: planpb.Type{Id: int32(types.T_int32)}},
		},
		Name2ColIndex: map[string]int32{
			"id": 0,
			"a":  1,
			"b":  2,
		},
		Pkey: &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Indexes: []*planpb.IndexDef{
			{
				IndexName:      "idx_a",
				IndexTableName: "idx_join_a_table",
				Parts:          []string{"a", "id"},
				TableExist:     true,
			},
			{
				IndexName:      "idx_b",
				IndexTableName: "idx_join_b_table",
				Parts:          []string{"b", "id"},
				TableExist:     true,
			},
		},
	}
}

func addIndexHintChoiceTableForTest(mock *MockOptimizer) {
	idType := planpb.Type{Id: int32(types.T_int32), NotNullable: true}
	intType := planpb.Type{Id: int32(types.T_int32)}
	rowIDType := planpb.Type{Id: int32(types.T_Rowid), NotNullable: true, Width: 16}
	mainTable := &planpb.TableDef{
		TableType: catalog.SystemOrdinaryRel,
		TblId:     25356,
		Name:      "index_hint_t",
		Cols: []*planpb.ColDef{
			{ColId: 0, Name: "id", OriginName: "id", Typ: idType, Primary: true, Pkidx: 1, Default: &planpb.Default{}},
			{ColId: 1, Name: "a", OriginName: "a", Typ: intType, Default: &planpb.Default{NullAbility: true}},
			{ColId: 2, Name: "b", OriginName: "b", Typ: intType, Default: &planpb.Default{NullAbility: true}},
			{ColId: 3, Name: catalog.Row_ID, OriginName: catalog.Row_ID, Typ: rowIDType, Hidden: true, Default: &planpb.Default{}},
		},
		Pkey: &planpb.PrimaryKeyDef{
			PkeyColName: "id",
			Cols:        []uint64{0},
			Names:       []string{"id"},
		},
		Indexes: []*planpb.IndexDef{
			{
				IndexName:      "idx_a",
				Parts:          []string{"a", catalog.CreateAlias("id")},
				IndexTableName: "idx_hint_a",
				TableExist:     true,
			},
			{
				IndexName:      "idx_ab",
				Parts:          []string{"a", "b", catalog.CreateAlias("id")},
				IndexTableName: "idx_hint_ab",
				TableExist:     true,
			},
			{
				IndexName:      "uk_ab",
				Parts:          []string{"a", "b"},
				IndexTableName: "uk_hint_ab",
				TableExist:     true,
				Unique:         true,
			},
			{
				IndexName:      "idx_id",
				Parts:          []string{"id", catalog.CreateAlias("id")},
				IndexTableName: "idx_hint_id",
				TableExist:     true,
			},
		},
		Name2ColIndex: map[string]int32{"id": 0, "a": 1, "b": 2},
	}

	mock.ctxt.objects["index_hint_t"] = &ObjectRef{SchemaName: "tpch", ObjName: "index_hint_t", Obj: 25356}
	mock.ctxt.tables["index_hint_t"] = mainTable
	mock.ctxt.id2name[25356] = "index_hint_t"
	mock.ctxt.pks["index_hint_t"] = []int{0}
	addIndexHintIndexTableForTest(mock, "idx_hint_a", 25357)
	addIndexHintIndexTableForTest(mock, "idx_hint_ab", 25358)
	addIndexHintIndexTableForTest(mock, "uk_hint_ab", 25359)
	addIndexHintIndexTableForTest(mock, "idx_hint_id", 25360)
}

func addIndexHintIndexTableForTest(mock *MockOptimizer, name string, tableID uint64) {
	keyType := planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	pkType := planpb.Type{Id: int32(types.T_int32), NotNullable: true}
	rowIDType := planpb.Type{Id: int32(types.T_Rowid), NotNullable: true, Width: 16}
	tableDef := &planpb.TableDef{
		TableType: catalog.SystemIndexRel,
		TblId:     tableID,
		Name:      name,
		Cols: []*planpb.ColDef{
			{ColId: 0, Name: catalog.IndexTableIndexColName, OriginName: catalog.IndexTableIndexColName, Typ: keyType, Primary: true, Default: &planpb.Default{}},
			{ColId: 1, Name: catalog.IndexTablePrimaryColName, OriginName: catalog.IndexTablePrimaryColName, Typ: pkType, Default: &planpb.Default{}},
			{ColId: 2, Name: catalog.Row_ID, OriginName: catalog.Row_ID, Typ: rowIDType, Hidden: true, Default: &planpb.Default{}},
		},
		Pkey: &planpb.PrimaryKeyDef{
			PkeyColName: catalog.IndexTableIndexColName,
			Cols:        []uint64{0},
			Names:       []string{catalog.IndexTableIndexColName},
		},
		Name2ColIndex: map[string]int32{
			catalog.IndexTableIndexColName:   0,
			catalog.IndexTablePrimaryColName: 1,
		},
	}
	mock.ctxt.objects[name] = &ObjectRef{SchemaName: "tpch", ObjName: name, Obj: int64(tableID)}
	mock.ctxt.tables[name] = tableDef
	mock.ctxt.id2name[tableID] = name
	mock.ctxt.pks[name] = []int{0}
}

func findFirstIndexScanName(p *Plan) string {
	node := findFirstIndexScanNode(p)
	if node == nil {
		return ""
	}
	return node.IndexScanInfo.IndexName
}

func findFirstIndexScanNode(p *Plan) *planpb.Node {
	if p == nil || p.GetQuery() == nil {
		return nil
	}
	for _, node := range p.GetQuery().Nodes {
		if node.IndexScanInfo.IsIndexScan {
			return node
		}
	}
	return nil
}

func planHasIndexJoin(p *Plan) bool {
	if p == nil || p.GetQuery() == nil {
		return false
	}
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == planpb.Node_JOIN && node.JoinType == planpb.Node_INDEX {
			return true
		}
	}
	return false
}

func planHasSort(p *Plan) bool {
	return slices.ContainsFunc(reachableIndexOrderNodes(p), func(n *planpb.Node) bool { return n.NodeType == planpb.Node_SORT })
}

func TestTryIndexOnlyScan_RandomRangesNotRejected(t *testing.T) {
	// End-to-end test: call tryIndexOnlyScan with a node that simulates
	// sysbench random_ranges (10M rows, outcnt=10000, selectivity=0.001).
	// Verify the guard does NOT reject the index-only scan.
	//
	// Strategy: if the guard rejects, tryIndexOnlyScan returns -1 cleanly.
	// If the guard passes, execution continues to ResolveIndexTableByRef which
	// returns nil (mock has no index table), causing a nil-pointer panic downstream.
	// We use recover() to detect this: panic = guard passed, no panic = guard rejected.
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)

	idxDef := &IndexDef{
		IndexName:      "idx_k",
		Parts:          []string{"k", catalog.FakePrimaryKeyColName},
		Unique:         false,
		IndexTableName: "idx_tbl_k",
		TableExist:     true,
	}

	kColPos := int32(1)
	bindTag := builder.genNewBindTag()

	makeNode := func(tableCnt, outcnt, selectivity float64) *planpb.Node {
		return &planpb.Node{
			BindingTags: []int32{bindTag},
			TableDef: &planpb.TableDef{
				Name: "sbtest1",
				Name2ColIndex: map[string]int32{
					"k":                           kColPos,
					catalog.FakePrimaryKeyColName: 0,
				},
				Cols: []*planpb.ColDef{
					{Name: catalog.FakePrimaryKeyColName, Typ: planpb.Type{Id: int32(types.T_uint64)}},
					{Name: "k", Typ: planpb.Type{Id: int32(types.T_int32)}},
				},
				Pkey: &planpb.PrimaryKeyDef{
					PkeyColName: catalog.FakePrimaryKeyColName,
				},
				Indexes: []*planpb.IndexDef{idxDef},
			},
			Stats: &planpb.Stats{
				TableCnt:    tableCnt,
				Outcnt:      outcnt,
				Selectivity: selectivity,
			},
			FilterList: []*planpb.Expr{
				{
					Expr: &planpb.Expr_F{
						F: &planpb.Function{
							Func: &ObjectRef{ObjName: "between"},
							Args: []*planpb.Expr{
								{Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: bindTag, ColPos: kColPos}}},
								{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: 100}}}},
								{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: 200}}}},
							},
						},
					},
				},
			},
		}
	}

	colRefCnt := map[[2]int32]int{
		{bindTag, kColPos}: 1,
	}

	// Helper: returns true if guard passed (panic from nil deref after guard),
	// false if guard rejected (clean -1 return).
	guardPassed := func(node *planpb.Node) bool {
		passed := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					passed = true
				}
			}()
			builder.tryIndexOnlyScan(idxDef, node, colRefCnt, nil, &Snapshot{})
		}()
		return passed
	}

	// random_ranges scenario: 10M rows, outcnt=10000, selectivity=0.001
	// With the fix (PK card limit = 1M), guard should PASS.
	assert.True(t, guardPassed(makeNode(10_000_000, 10_000, 0.001)),
		"random_ranges (10M rows, outcnt=10000) should pass the guard")

	// Same but with outcnt=50000 (still well below 1M threshold)
	assert.True(t, guardPassed(makeNode(10_000_000, 50_000, 0.005)),
		"moderate outcnt (50000) on 10M table should pass the guard")

	// High outcnt (2M on 10M table) → guard should REJECT
	assert.False(t, guardPassed(makeNode(10_000_000, 2_000_000, 0.2)),
		"high outcnt (2M) should be rejected by guard")

	// High selectivity (0.5) → guard should REJECT
	assert.False(t, guardPassed(makeNode(10_000_000, 5_000_000, 0.5)),
		"high selectivity (0.5) should be rejected by guard")

	// Verify threshold arithmetic
	assert.True(t, 10_000 >= InFilterCardLimitNonPK,
		"random_ranges outcnt (10000) >= old threshold (10000) → old code would reject")
	assert.True(t, float64(10_000) < float64(GetInFilterCardLimitOnPK("", 10_000_000)),
		"random_ranges outcnt (10000) < new threshold (1M) → new code allows")
}

func TestSuspendScanProtection_RestoresExactCount(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	const scanID int32 = 42

	builder.protectedScans[scanID] = 3
	restore := builder.suspendScanProtection(scanID)

	assert.False(t, builder.isScanProtected(scanID))

	restore()

	assert.Equal(t, 3, builder.protectedScans[scanID])
}

func TestSuspendScanProtection_NoExistingProtection(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	const scanID int32 = 24

	restore := builder.suspendScanProtection(scanID)
	assert.False(t, builder.isScanProtected(scanID))

	restore()

	_, exists := builder.protectedScans[scanID]
	assert.False(t, exists)
}

func TestSuspendScanProtection_DoesNotDeleteNewProtection(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	const scanID int32 = 88

	restore := builder.suspendScanProtection(scanID)
	builder.protectedScans[scanID] = 1

	restore()

	assert.Equal(t, 1, builder.protectedScans[scanID])
}

func TestSuspendScanProtection_PreservesNewProtectionAlongsideOriginal(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	const scanID int32 = 89

	builder.protectedScans[scanID] = 3
	restore := builder.suspendScanProtection(scanID)
	builder.protectedScans[scanID] = 2

	restore()

	assert.Equal(t, 5, builder.protectedScans[scanID])
}

func TestWithSuspendedScanProtection_RestoresAfterPanic(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	const scanID int32 = 64

	builder.protectedScans[scanID] = 2

	recovered := false
	func() {
		defer func() {
			if recover() != nil {
				recovered = true
			}
		}()

		builder.withSuspendedScanProtection(scanID, func() {
			assert.False(t, builder.isScanProtected(scanID))
			panic("boom")
		})
	}()

	assert.True(t, recovered)
	assert.Equal(t, 2, builder.protectedScans[scanID])
}

func TestFullTextJoinRewriteLeftChild(t *testing.T) {
	builder, joinID, leftScanID, rightScanID := buildFullTextJoinRewriteTestPlan(t, true, false, false)

	newID, err := builder.applyIndicesForJoins(joinID, builder.qry.Nodes[joinID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)

	joinNode := builder.qry.Nodes[joinID]
	require.NotEqual(t, leftScanID, joinNode.Children[0])
	require.Equal(t, rightScanID, joinNode.Children[1])
	require.Equal(t, planpb.Node_JOIN, builder.qry.Nodes[joinNode.Children[0]].NodeType)
	require.Equal(t, 1, countFullTextFunctionScans(builder, joinNode.Children[0]))
	require.False(t, nodeHasFullTextMatchFilter(builder.qry.Nodes[leftScanID]))
	require.Len(t, joinNode.OnList, 1)
}

func TestFullTextJoinRewriteRightChild(t *testing.T) {
	builder, joinID, leftScanID, rightScanID := buildFullTextJoinRewriteTestPlan(t, false, true, false)

	newID, err := builder.applyIndicesForJoins(joinID, builder.qry.Nodes[joinID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)

	joinNode := builder.qry.Nodes[joinID]
	require.Equal(t, leftScanID, joinNode.Children[0])
	require.NotEqual(t, rightScanID, joinNode.Children[1])
	require.Equal(t, planpb.Node_JOIN, builder.qry.Nodes[joinNode.Children[1]].NodeType)
	require.Equal(t, 1, countFullTextFunctionScans(builder, joinNode.Children[1]))
	require.False(t, nodeHasFullTextMatchFilter(builder.qry.Nodes[rightScanID]))
	require.Len(t, joinNode.OnList, 1)
}

func TestFullTextJoinRewriteFallsBackToScanContextWhenJoinContextIsNil(t *testing.T) {
	builder, joinID, leftScanID, _ := buildFullTextJoinRewriteTestPlan(t, true, false, false)
	builder.ctxByNode[joinID] = nil

	newID, err := builder.applyIndicesForJoins(joinID, builder.qry.Nodes[joinID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)
	require.NotEqual(t, leftScanID, builder.qry.Nodes[joinID].Children[0])
	require.Equal(t, 1, countFullTextFunctionScans(builder, builder.qry.Nodes[joinID].Children[0]))
	require.False(t, nodeHasFullTextMatchFilter(builder.qry.Nodes[leftScanID]))
}

func TestFullTextJoinRewriteBothChildren(t *testing.T) {
	builder, joinID, leftScanID, rightScanID := buildFullTextJoinRewriteTestPlan(t, true, true, false)

	newID, err := builder.applyIndicesForJoins(joinID, builder.qry.Nodes[joinID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)

	joinNode := builder.qry.Nodes[joinID]
	require.NotEqual(t, leftScanID, joinNode.Children[0])
	require.NotEqual(t, rightScanID, joinNode.Children[1])
	require.Equal(t, 1, countFullTextFunctionScans(builder, joinNode.Children[0]))
	require.Equal(t, 1, countFullTextFunctionScans(builder, joinNode.Children[1]))
	require.False(t, nodeHasFullTextMatchFilter(builder.qry.Nodes[leftScanID]))
	require.False(t, nodeHasFullTextMatchFilter(builder.qry.Nodes[rightScanID]))
}

func TestFullTextJoinRewriteSkipsOuterJoins(t *testing.T) {
	tests := []struct {
		name          string
		joinType      planpb.Node_JoinType
		leftFullText  bool
		rightFullText bool
	}{
		{
			name:         "left join preserved left child",
			joinType:     planpb.Node_LEFT,
			leftFullText: true,
		},
		{
			name:          "right join preserved right child",
			joinType:      planpb.Node_RIGHT,
			rightFullText: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder, joinID, leftScanID, rightScanID := buildFullTextJoinRewriteTestPlan(t, tt.leftFullText, tt.rightFullText, false)
			joinNode := builder.qry.Nodes[joinID]
			joinNode.JoinType = tt.joinType

			newID, err := builder.applyIndicesForJoins(joinID, joinNode, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
			require.NoError(t, err)
			require.Equal(t, joinID, newID)
			require.Equal(t, leftScanID, joinNode.Children[0])
			require.Equal(t, rightScanID, joinNode.Children[1])
			require.Equal(t, 0, countFullTextFunctionScans(builder, joinID))

			if tt.leftFullText {
				require.True(t, nodeHasFullTextMatchFilter(builder.qry.Nodes[leftScanID]))
			}
			if tt.rightFullText {
				require.True(t, nodeHasFullTextMatchFilter(builder.qry.Nodes[rightScanID]))
			}
		})
	}
}

func TestFullTextJoinRewritePreservesNonFullTextFilter(t *testing.T) {
	builder, joinID, leftScanID, _ := buildFullTextJoinRewriteTestPlan(t, true, false, true)

	newID, err := builder.applyIndicesForJoins(joinID, builder.qry.Nodes[joinID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)

	leftScan := builder.qry.Nodes[leftScanID]
	require.Len(t, leftScan.FilterList, 1)
	require.Equal(t, "=", leftScan.FilterList[0].GetF().Func.ObjName)
	require.False(t, nodeHasFullTextMatchFilter(leftScan))
	require.Equal(t, 1, countFullTextFunctionScans(builder, builder.qry.Nodes[joinID].Children[0]))
}

func TestFullTextCandidateLimitIncludesOffset(t *testing.T) {
	builder, joinID, leftScanID, _ := buildFullTextJoinRewriteTestPlan(t, true, false, false)
	scan := builder.qry.Nodes[leftScanID]
	scan.Limit = makePlan2Uint64ConstExprWithType(10)
	scan.Offset = makePlan2Uint64ConstExprWithType(5)

	newID, changed, err := builder.applyFullTextFiltersForScanInJoin(
		joinID,
		scan,
		map[[2]int32]int{},
		map[[2]int32]*planpb.Expr{},
	)
	require.NoError(t, err)
	require.True(t, changed)
	functions := collectFullTextFunctionScans(builder, newID)
	require.Len(t, functions, 1)
	require.Equal(t, uint64(15), functions[0].Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(10), builder.qry.Nodes[newID].Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(5), builder.qry.Nodes[newID].Offset.GetLit().GetU64Val())
	require.Nil(t, scan.Limit)
	require.Nil(t, scan.Offset)
}

func TestFullTextDoesNotLimitIndependentIntersectionInputs(t *testing.T) {
	builder, joinID, leftScanID, _ := buildFullTextJoinRewriteTestPlan(t, true, false, false)
	scan := builder.qry.Nodes[leftScanID]
	scan.FilterList = append(scan.FilterList, DeepCopyExpr(scan.FilterList[0]))
	scan.Limit = makePlan2Uint64ConstExprWithType(10)
	scan.Offset = makePlan2Uint64ConstExprWithType(5)

	newID, changed, err := builder.applyFullTextFiltersForScanInJoin(
		joinID,
		scan,
		map[[2]int32]int{},
		map[[2]int32]*planpb.Expr{},
	)
	require.NoError(t, err)
	require.True(t, changed)
	functions := collectFullTextFunctionScans(builder, newID)
	require.Len(t, functions, 2)
	for _, functionNode := range functions {
		require.Nil(t, functionNode.Limit)
	}
}

func TestFullTextScanProtectionSkipsRegularIndexRule(t *testing.T) {
	builder, joinID, leftScanID, _ := buildFullTextJoinRewriteTestPlan(t, true, false, true)
	leftScan := builder.qry.Nodes[leftScanID]
	leftScan.TableDef.Indexes = append(leftScan.TableDef.Indexes, &planpb.IndexDef{
		IndexName:      "idx_base_id",
		IndexTableName: "__mo_idx_base_id",
		Parts:          []string{"base_id", "id"},
		TableExist:     true,
	})
	registerFullTextJoinRegularIndexTable(builder, "__mo_idx_base_id")

	got := builder.applyIndicesForFilters(leftScanID, leftScan, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.Equal(t, leftScanID, got)
	require.True(t, builder.scanHasMatchedFullTextFilter(leftScan))

	newID, err := builder.applyIndicesForJoins(joinID, builder.qry.Nodes[joinID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)
	require.False(t, nodeHasFullTextMatchFilter(leftScan))
	require.Len(t, leftScan.FilterList, 1)
}

func TestRegularIndexRuleSkipsIrregularIndexes(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindTag := builder.genNewBindTag()
	nodeID := int32(12)
	node := &planpb.Node{
		NodeId:      nodeID,
		BindingTags: []int32{bindTag},
		TableDef: &planpb.TableDef{
			Name: "t",
			Name2ColIndex: map[string]int32{
				"id":     0,
				"status": 1,
			},
			Cols: []*planpb.ColDef{
				{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64)}},
				{Name: "status", Typ: planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
			},
			Pkey: &planpb.PrimaryKeyDef{
				Names:       []string{"id"},
				PkeyColName: "id",
			},
			Indexes: []*planpb.IndexDef{
				{
					IndexName:      "idx_master_status",
					IndexAlgo:      catalog.MOIndexMasterAlgo.ToString(),
					IndexTableName: "__mo_index_master_status",
					Parts:          []string{"status", "id"},
					TableExist:     true,
				},
				{
					IndexName:      "idx_ivf_status",
					IndexAlgo:      catalog.MoIndexIvfFlatAlgo.ToString(),
					IndexTableName: "__mo_index_ivf_status",
					Parts:          []string{"status", "id"},
					TableExist:     true,
				},
			},
		},
		Stats: &planpb.Stats{TableCnt: 10, Outcnt: 1, Selectivity: 0.1},
		FilterList: []*planpb.Expr{
			makeStringEqFilterExpr(bindTag, 1, "active"),
		},
	}

	got := builder.applyIndicesForFiltersRegularIndex(nodeID, node, map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})

	require.Equal(t, nodeID, got)
	require.Empty(t, builder.qry.Nodes)
}

func TestApplyIndicesForJoinsSkipsIrregularIndexes(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	ctx := NewBindContext(builder, nil)
	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()

	leftDef := &planpb.TableDef{
		Name: "left_t",
		Cols: []*planpb.ColDef{
			{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64)}},
			{Name: "status", Typ: planpb.Type{Id: int32(types.T_int32)}},
		},
		Name2ColIndex: map[string]int32{
			"id":     0,
			"status": 1,
		},
		Pkey: &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Indexes: []*planpb.IndexDef{
			{
				IndexName:      "idx_master_status",
				IndexAlgo:      catalog.MOIndexMasterAlgo.ToString(),
				IndexTableName: "__mo_master_status",
				Parts:          []string{"status", "id"},
				TableExist:     true,
			},
			{
				IndexName:      "idx_fulltext_status",
				IndexAlgo:      catalog.MOIndexFullTextAlgo.ToString(),
				IndexTableName: "__mo_fulltext_status",
				Parts:          []string{"status", "id"},
				TableExist:     true,
			},
			{
				IndexName:      "idx_vector_status",
				IndexAlgo:      catalog.MoIndexIvfFlatAlgo.ToString(),
				IndexTableName: "__mo_vector_status",
				Parts:          []string{"status", "id"},
				TableExist:     true,
			},
			{
				IndexName:      "idx_spatial_status",
				IndexAlgo:      catalog.MoIndexRTreeAlgo.ToString(),
				IndexTableName: "__mo_spatial_status",
				Parts:          []string{"status", "id"},
				TableExist:     true,
			},
		},
	}
	rightDef := &planpb.TableDef{
		Name: "right_t",
		Cols: []*planpb.ColDef{
			{Name: "status", Typ: planpb.Type{Id: int32(types.T_int32)}},
		},
		Name2ColIndex: map[string]int32{"status": 0},
	}

	leftScanID := builder.appendNode(makeJoinIndexTestScan(leftDef, leftTag), ctx)
	rightScanID := builder.appendNode(makeJoinIndexTestScan(rightDef, rightTag), ctx)
	joinCond := ftjMakeEqExpr(t, ftjColExpr(leftDef, leftTag, 1), ftjColExpr(rightDef, rightTag, 0))
	joinID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_JOIN,
		Children: []int32{leftScanID, rightScanID},
		JoinType: planpb.Node_INNER,
		OnList:   []*planpb.Expr{joinCond},
	}, ctx)

	newID, err := builder.applyIndicesForJoins(joinID, builder.qry.Nodes[joinID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)
	require.Equal(t, joinID, newID)

	joinNode := builder.qry.Nodes[joinID]
	require.Equal(t, leftScanID, joinNode.Children[0])
	require.Equal(t, rightScanID, joinNode.Children[1])
	require.Empty(t, joinNode.RuntimeFilterBuildList)
	require.Len(t, builder.qry.Nodes, 3)
}

func TestFindMatchFullTextIndexRequiresScanBindingAndConstantMode(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	ftDef := makeFullTextJoinTestTableDef("ft", true)
	ftTag := builder.genNewBindTag()
	baseTag := builder.genNewBindTag()
	scan := makeFullTextJoinTestScan(ftDef, ftTag, nil)

	matched := builder.findMatchFullTextIndex(makeFullTextMatchExpr("hello", 0, ftDef, ftTag, []int32{2, 3}).GetF(), scan)
	require.NotNil(t, matched)

	crossTableExpr := makeFullTextMatchExpr("hello", 0, ftDef, ftTag, []int32{2})
	crossTableExpr.GetF().Args = append(crossTableExpr.GetF().Args, &planpb.Expr{
		Typ: ftDef.Cols[3].Typ,
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
			RelPos: baseTag,
			ColPos: 3,
			Name:   "body",
		}},
	})
	require.Nil(t, builder.findMatchFullTextIndex(crossTableExpr.GetF(), scan))

	dynamicPatternExpr := makeFullTextMatchExpr("hello", 0, ftDef, ftTag, []int32{2, 3})
	textTyp := types.T_text.ToType()
	dynamicPatternExpr.GetF().Args[0] = &planpb.Expr{
		Typ:  makePlan2Type(&textTyp),
		Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}},
	}
	require.NotNil(t, builder.findMatchFullTextIndex(dynamicPatternExpr.GetF(), scan))

	dynamicModeExpr := makeFullTextMatchExpr("hello", 0, ftDef, ftTag, []int32{2, 3})
	int64Typ := types.T_int64.ToType()
	dynamicModeExpr.GetF().Args[1] = &planpb.Expr{
		Typ:  makePlan2Type(&int64Typ),
		Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 1}},
	}
	require.Nil(t, builder.findMatchFullTextIndex(dynamicModeExpr.GetF(), scan))
}

func buildFullTextJoinRewriteTestPlan(t *testing.T, leftFullText, rightFullText, leftExtraFilter bool) (*QueryBuilder, int32, int32, int32) {
	t.Helper()

	builder := NewQueryBuilder(planpb.Query_SELECT, newFullTextJoinMockCompilerContext(), false, true)
	ctx := NewBindContext(builder, nil)

	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()
	leftDef := makeFullTextJoinTestTableDef("ft_left", leftFullText)
	rightDef := makeFullTextJoinTestTableDef("ft_right", rightFullText)

	var leftFilters []*planpb.Expr
	if leftFullText {
		leftFilters = append(leftFilters, makeFullTextMatchExpr("hello", 0, leftDef, leftTag, []int32{2, 3}))
	}
	if leftExtraFilter {
		leftFilters = append(leftFilters, ftjMakeEqExpr(t, ftjColExpr(leftDef, leftTag, 1), makePlan2StringConstExprWithType("b1", false)))
	}

	var rightFilters []*planpb.Expr
	if rightFullText {
		rightFilters = append(rightFilters, makeFullTextMatchExpr("hello", 0, rightDef, rightTag, []int32{2, 3}))
	}

	leftScanID := builder.appendNode(makeFullTextJoinTestScan(leftDef, leftTag, leftFilters), ctx)
	rightScanID := builder.appendNode(makeFullTextJoinTestScan(rightDef, rightTag, rightFilters), ctx)
	joinCond := ftjMakeEqExpr(t, ftjColExpr(leftDef, leftTag, 1), ftjColExpr(rightDef, rightTag, 0))
	joinID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_JOIN,
		Children: []int32{leftScanID, rightScanID},
		JoinType: planpb.Node_INNER,
		OnList:   []*planpb.Expr{joinCond},
	}, ctx)

	return builder, joinID, leftScanID, rightScanID
}

type fullTextJoinMockCompilerContext struct {
	*MockCompilerContext
}

func newFullTextJoinMockCompilerContext() *fullTextJoinMockCompilerContext {
	return &fullTextJoinMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true)}
}

func (m *fullTextJoinMockCompilerContext) ResolveVariable(varName string, isSystemVar, isGlobalVar bool) (interface{}, error) {
	if varName == "ft_relevancy_algorithm" {
		return "", nil
	}
	return m.MockCompilerContext.ResolveVariable(varName, isSystemVar, isGlobalVar)
}

func (m *fullTextJoinMockCompilerContext) GetProcess() *process.Process {
	proc := m.MockCompilerContext.GetProcess()
	proc.SetResolveVariableFunc(m.ResolveVariable)
	return proc
}

func registerFullTextJoinRegularIndexTable(builder *QueryBuilder, indexTableName string) {
	mockCtx := builder.compCtx.(*fullTextJoinMockCompilerContext)
	key := strings.ToLower(indexTableName)
	mockCtx.objects[key] = &planpb.ObjectRef{
		SchemaName: "test",
		ObjName:    indexTableName,
	}
	mockCtx.tables[key] = &planpb.TableDef{
		Name: indexTableName,
		Cols: []*planpb.ColDef{
			{Name: catalog.IndexTableIndexColName, Typ: planpb.Type{Id: int32(types.T_varchar), Width: 191}},
			{Name: catalog.IndexTablePrimaryColName, Typ: planpb.Type{Id: int32(types.T_varchar), Width: 191}},
		},
		Name2ColIndex: map[string]int32{
			catalog.IndexTableIndexColName:   0,
			catalog.IndexTablePrimaryColName: 1,
		},
	}
}

func makeFullTextJoinTestTableDef(name string, withFullTextIndex bool) *planpb.TableDef {
	tableDef := &planpb.TableDef{
		Name: name,
		Cols: []*planpb.ColDef{
			{Name: "id", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 191}},
			{Name: "base_id", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 191}},
			{Name: "title", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 512}},
			{Name: "body", Typ: planpb.Type{Id: int32(types.T_text)}},
		},
		Name2ColIndex: map[string]int32{
			"id":      0,
			"base_id": 1,
			"title":   2,
			"body":    3,
		},
		Pkey: &planpb.PrimaryKeyDef{
			PkeyColName: "id",
			Names:       []string{"id"},
		},
	}
	if withFullTextIndex {
		tableDef.Indexes = append(tableDef.Indexes, &planpb.IndexDef{
			IndexName:      "ft_idx_" + name,
			IndexAlgo:      catalog.MOIndexFullTextAlgo.ToString(),
			IndexTableName: "__mo_fts_idx_" + name,
			Parts:          []string{"title", "body"},
			TableExist:     true,
		})
	}
	return tableDef
}

func makeFullTextJoinTestScan(tableDef *planpb.TableDef, tag int32, filters []*planpb.Expr) *planpb.Node {
	return &planpb.Node{
		NodeType:    planpb.Node_TABLE_SCAN,
		TableDef:    tableDef,
		ObjRef:      &planpb.ObjectRef{SchemaName: "test", ObjName: tableDef.Name},
		BindingTags: []int32{tag},
		FilterList:  filters,
		Stats: &planpb.Stats{
			TableCnt:    1000,
			Outcnt:      100,
			Selectivity: 0.1,
			Cost:        1000,
		},
	}
}

func makeJoinIndexTestScan(tableDef *planpb.TableDef, tag int32) *planpb.Node {
	return &planpb.Node{
		NodeType:    planpb.Node_TABLE_SCAN,
		TableDef:    tableDef,
		ObjRef:      &planpb.ObjectRef{SchemaName: "test", ObjName: tableDef.Name},
		BindingTags: []int32{tag},
		Stats: &planpb.Stats{
			TableCnt:    1000,
			Outcnt:      100,
			Selectivity: 0.1,
			Cost:        1000,
		},
	}
}

func makeFullTextMatchExpr(pattern string, mode int64, tableDef *planpb.TableDef, tag int32, colPositions []int32) *planpb.Expr {
	args := []*planpb.Expr{
		makePlan2StringConstExprWithType(pattern, false),
		makePlan2Int64ConstExprWithType(mode),
	}
	for _, pos := range colPositions {
		args = append(args, ftjColExpr(tableDef, tag, pos))
	}
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool)},
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "fulltext_match"},
			Args: args,
		}},
	}
}

func ftjColExpr(tableDef *planpb.TableDef, tag, pos int32) *planpb.Expr {
	return &planpb.Expr{
		Typ: tableDef.Cols[pos].Typ,
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
			RelPos: tag,
			ColPos: pos,
			Name:   tableDef.Cols[pos].Name,
		}},
	}
}

func ftjMakeEqExpr(t *testing.T, left, right *planpb.Expr) *planpb.Expr {
	t.Helper()

	expr, err := BindFuncExprImplByPlanExpr(context.Background(), "=", []*planpb.Expr{left, right})
	require.NoError(t, err)
	return expr
}

func countFullTextFunctionScans(builder *QueryBuilder, nodeID int32) int {
	return len(collectFullTextFunctionScans(builder, nodeID))
}

func collectFullTextFunctionScans(builder *QueryBuilder, nodeID int32) []*planpb.Node {
	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return nil
	}

	var nodes []*planpb.Node
	if node.NodeType == planpb.Node_FUNCTION_SCAN &&
		node.TableDef != nil &&
		node.TableDef.TblFunc != nil &&
		node.TableDef.TblFunc.Name == fulltext_index_scan_func_name {
		nodes = append(nodes, node)
	}
	for _, childID := range node.Children {
		nodes = append(nodes, collectFullTextFunctionScans(builder, childID)...)
	}
	return nodes
}

func nodeHasFullTextMatchFilter(node *planpb.Node) bool {
	for _, expr := range node.FilterList {
		fn := expr.GetF()
		if fn != nil && fn.Func.ObjName == "fulltext_match" {
			return true
		}
	}
	return false
}

func TestCalculatePostFilterOverFetchFactor(t *testing.T) {
	tests := []struct {
		name          string
		originalLimit uint64
		expectedMin   float64
		expectedMax   float64
	}{
		// Small limits (< 10): should return 5.0x
		{
			name:          "Very small limit - 1",
			originalLimit: 1,
			expectedMin:   5.0,
			expectedMax:   5.0,
		},
		{
			name:          "Very small limit - 3",
			originalLimit: 3,
			expectedMin:   5.0,
			expectedMax:   5.0,
		},
		{
			name:          "Small limit - 5",
			originalLimit: 5,
			expectedMin:   5.0,
			expectedMax:   5.0,
		},
		{
			name:          "Small limit boundary - 9",
			originalLimit: 9,
			expectedMin:   5.0,
			expectedMax:   5.0,
		},

		// Medium limits (10-49): should return 2.0x
		{
			name:          "Medium limit lower boundary - 10",
			originalLimit: 10,
			expectedMin:   2.0,
			expectedMax:   2.0,
		},
		{
			name:          "Medium limit - 20",
			originalLimit: 20,
			expectedMin:   2.0,
			expectedMax:   2.0,
		},
		{
			name:          "Medium limit - 30",
			originalLimit: 30,
			expectedMin:   2.0,
			expectedMax:   2.0,
		},
		{
			name:          "Medium limit upper boundary - 49",
			originalLimit: 49,
			expectedMin:   2.0,
			expectedMax:   2.0,
		},

		// Large limits (50-99): should return 1.5x
		{
			name:          "Large limit lower boundary - 50",
			originalLimit: 50,
			expectedMin:   1.5,
			expectedMax:   1.5,
		},
		{
			name:          "Large limit - 75",
			originalLimit: 75,
			expectedMin:   1.5,
			expectedMax:   1.5,
		},
		{
			name:          "Large limit upper boundary - 99",
			originalLimit: 99,
			expectedMin:   1.5,
			expectedMax:   1.5,
		},

		// Very large limits (100-199): should return 1.3x
		{
			name:          "Very large limit lower boundary - 100",
			originalLimit: 100,
			expectedMin:   1.3,
			expectedMax:   1.3,
		},
		{
			name:          "Very large limit - 150",
			originalLimit: 150,
			expectedMin:   1.3,
			expectedMax:   1.3,
		},
		{
			name:          "Very large limit upper boundary - 199",
			originalLimit: 199,
			expectedMin:   1.3,
			expectedMax:   1.3,
		},

		// Huge limits (200+): should return 1.2x
		{
			name:          "Huge limit lower boundary - 200",
			originalLimit: 200,
			expectedMin:   1.2,
			expectedMax:   1.2,
		},
		{
			name:          "Huge limit - 500",
			originalLimit: 500,
			expectedMin:   1.2,
			expectedMax:   1.2,
		},
		{
			name:          "Huge limit - 1000",
			originalLimit: 1000,
			expectedMin:   1.2,
			expectedMax:   1.2,
		},
		{
			name:          "Huge limit - 10000",
			originalLimit: 10000,
			expectedMin:   1.2,
			expectedMax:   1.2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := calculatePostFilterOverFetchFactor(tt.originalLimit)

			if result < tt.expectedMin || result > tt.expectedMax {
				t.Errorf("calculatePostFilterOverFetchFactor(%d) = %f, want between %f and %f",
					tt.originalLimit, result, tt.expectedMin, tt.expectedMax)
			}

			// Verify the result is positive
			if result <= 0 {
				t.Errorf("calculatePostFilterOverFetchFactor(%d) = %f, want positive value",
					tt.originalLimit, result)
			}

			// Verify the result is at least 1.0 (must fetch at least original limit)
			if result < 1.0 {
				t.Errorf("calculatePostFilterOverFetchFactor(%d) = %f, want >= 1.0",
					tt.originalLimit, result)
			}
		})
	}
}

func TestCalculateOverFetchLimitSaturates(t *testing.T) {
	require.Equal(t, uint64(0), calculateOverFetchLimit(0, 5))
	require.Equal(t, uint64(20), calculateOverFetchLimit(10, 2))
	require.Equal(t, uint64(15), calculateOverFetchLimit(5, 1))
	require.Equal(t, uint64(math.MaxUint64), calculateOverFetchLimit(15372286728091293696, 1.2))
	require.Equal(t, uint64(math.MaxUint64), calculateOverFetchLimit(math.MaxUint64, 1.2))
	require.Equal(t, uint64(math.MaxUint64), calculateOverFetchLimit(math.MaxUint64-5, 1))
}

func TestPositiveLiteralLimitRejectsReaderOverflow(t *testing.T) {
	require.True(t, isPositiveLiteralLimit(makePlan2Uint64ConstExprWithType(1)))
	require.False(t, isPositiveLiteralLimit(makePlan2Uint64ConstExprWithType(0)))
	require.False(t, isPositiveLiteralLimit(makePlan2Uint64ConstExprWithType(maxVectorIndexTopPushdownLimit+1)))
}

// Test the actual over-fetch calculation results
func TestCalculatePostFilterOverFetchFactor_ActualValues(t *testing.T) {
	testCases := []struct {
		limit         uint64
		expectedFetch uint64 // expected number of rows to fetch
	}{
		// Small limits (5x factor)
		{limit: 3, expectedFetch: 15},  // 3 * 5 = 15
		{limit: 5, expectedFetch: 25},  // 5 * 5 = 25
		{limit: 10, expectedFetch: 20}, // 10 * 2 = 20 (crosses boundary)

		// Medium limits (2x factor)
		{limit: 20, expectedFetch: 40}, // 20 * 2 = 40
		{limit: 30, expectedFetch: 60}, // 30 * 2 = 60
		{limit: 49, expectedFetch: 98}, // 49 * 2 = 98
		{limit: 50, expectedFetch: 75}, // 50 * 1.5 = 75 (crosses boundary)

		// Large limits (1.5x factor)
		{limit: 80, expectedFetch: 120},  // 80 * 1.5 = 120
		{limit: 99, expectedFetch: 148},  // 99 * 1.5 = 148.5, truncated to 148
		{limit: 100, expectedFetch: 130}, // 100 * 1.3 = 130 (crosses boundary)

		// Very large limits (1.3x factor)
		{limit: 150, expectedFetch: 195}, // 150 * 1.3 = 195
		{limit: 199, expectedFetch: 258}, // 199 * 1.3 = 258.7, truncated to 258
		{limit: 200, expectedFetch: 240}, // 200 * 1.2 = 240 (crosses boundary)

		// Huge limits (1.2x factor)
		{limit: 250, expectedFetch: 300},   // 250 * 1.2 = 300
		{limit: 500, expectedFetch: 600},   // 500 * 1.2 = 600
		{limit: 1000, expectedFetch: 1200}, // 1000 * 1.2 = 1200
	}

	for _, tc := range testCases {
		t.Run("", func(t *testing.T) {
			factor := calculatePostFilterOverFetchFactor(tc.limit)
			actualFetch := uint64(float64(tc.limit) * factor)

			if actualFetch != tc.expectedFetch {
				t.Errorf("For limit %d: got fetch %d, want %d (factor: %f)",
					tc.limit, actualFetch, tc.expectedFetch, factor)
			}
		})
	}
}

func TestCalculateFilteredPostModeOverFetchFactor_ActualValues(t *testing.T) {
	testCases := []struct {
		limit    uint64
		expected float64
	}{
		{
			limit:    3,
			expected: 5.0,
		},
		{
			limit:    10,
			expected: 5.0,
		},
		{
			limit:    49,
			expected: 5.0,
		},
		{
			limit:    50,
			expected: 2.0,
		},
		{
			limit:    99,
			expected: 2.0,
		},
		{
			limit:    100,
			expected: 1.5,
		},
		{
			limit:    199,
			expected: 1.5,
		},
		{
			limit:    200,
			expected: 1.3,
		},
	}

	for _, tc := range testCases {
		t.Run("", func(t *testing.T) {
			assert.Equal(t, tc.expected, calculateFilteredPostModeOverFetchFactor(tc.limit))
		})
	}
}

func makeTestRegularIndexPrefixEq(t *testing.T, numArgs int) *planpb.Expr {
	return makeTestRegularIndexPrefixEqWithSerialFunc(t, numArgs, "serial_full")
}

func makeTestRegularIndexPrefixEqWithSerialFunc(t *testing.T, numArgs int, serialFunc string) *planpb.Expr {
	t.Helper()
	args := make([]*planpb.Expr, 0, numArgs)
	for i := 0; i < numArgs; i++ {
		args = append(args, &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_int32)},
			Expr: &planpb.Expr_Lit{
				Lit: &planpb.Literal{
					Value: &planpb.Literal_I32Val{I32Val: int32(i + 1)},
				},
			},
		})
	}
	serialExpr, err := BindFuncExprImplByPlanExpr(context.Background(), serialFunc, args)
	require.NoError(t, err)
	prefixExpr, err := BindFuncExprImplByPlanExpr(context.Background(), "prefix_eq", []*planpb.Expr{
		GetColExpr(planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}, 100, 0),
		serialExpr,
	})
	require.NoError(t, err)
	return prefixExpr
}

func makeTestRegularIndexPKLessThan(t *testing.T, value int64) *planpb.Expr {
	return makeTestRegularIndexPKRange(t, "<", 100, 1, value, false)
}

func makeTestRegularIndexPKRange(t *testing.T, op string, tag, colPos int32, value int64, constFirst bool) *planpb.Expr {
	t.Helper()
	colExpr := GetColExpr(planpb.Type{Id: int32(types.T_int64)}, tag, colPos)
	valueExpr := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_int64)},
		Expr: &planpb.Expr_Lit{
			Lit: &planpb.Literal{
				Value: &planpb.Literal_I64Val{I64Val: value},
			},
		},
	}
	args := []*planpb.Expr{colExpr, valueExpr}
	if constFirst {
		args[0], args[1] = args[1], args[0]
	}
	expr, err := BindFuncExprImplByPlanExpr(context.Background(), op, args)
	require.NoError(t, err)
	return expr
}

func requireTestRegularIndexCursorRange(t *testing.T, expr *planpb.Expr, numKeyParts int, op string) *planpb.Expr {
	t.Helper()
	fn := expr.GetF()
	require.NotNil(t, fn)
	require.Equal(t, "prefix_in_range", fn.Func.ObjName)
	require.Len(t, fn.Args, 4)

	leftSerial := fn.Args[1].GetF()
	rightSerial := fn.Args[2].GetF()
	require.NotNil(t, leftSerial)
	require.NotNil(t, rightSerial)
	require.Equal(t, "serial_full", leftSerial.Func.ObjName)
	require.Equal(t, "serial_full", rightSerial.Func.ObjName)

	var prefixArgs, fullArgs []*planpb.Expr
	switch op {
	case "<", "<=":
		prefixArgs, fullArgs = leftSerial.Args, rightSerial.Args
	case ">", ">=":
		prefixArgs, fullArgs = rightSerial.Args, leftSerial.Args
	default:
		t.Fatalf("unsupported cursor operator %q", op)
	}
	require.Len(t, prefixArgs, numKeyParts)
	require.Len(t, fullArgs, numKeyParts+1)
	for i := range prefixArgs {
		require.True(t, reflect.DeepEqual(prefixArgs[i], fullArgs[i]))
	}

	wantFlag := uint32(0)
	if op == "<" {
		wantFlag = 2
	} else if op == ">" {
		wantFlag = 1
	}
	require.Equal(t, wantFlag, fn.Args[3].GetLit().GetU8Val())
	return fullArgs[numKeyParts]
}

func makeTestRegularIndexProjectBuilder(
	t *testing.T,
	prefixArgCount int,
	projectExpr *planpb.Expr,
	sortFlag planpb.OrderBySpec_OrderByFlag,
) (*QueryBuilder, int32) {
	t.Helper()

	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	builder.nameByColRef[[2]int32{200, 0}] = "id"

	scanNode := &planpb.Node{
		NodeType: planpb.Node_TABLE_SCAN,
		NodeId:   0,
		TableDef: &planpb.TableDef{
			Cols: []*planpb.ColDef{
				{
					Name: catalog.IndexTableIndexColName,
					Typ:  planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen},
				},
				{
					Name: catalog.IndexTablePrimaryColName,
					Typ:  planpb.Type{Id: int32(types.T_int64)},
				},
			},
			Indexes: []*planpb.IndexDef{{IndexName: "idx_user_active"}},
		},
		BindingTags: []int32{100},
		FilterList:  []*planpb.Expr{makeTestRegularIndexPrefixEq(t, prefixArgCount)},
		IndexScanInfo: planpb.IndexScanInfo{
			IsIndexScan:    true,
			IndexName:      "idx_user_active",
			BelongToTable:  "events",
			Parts:          []string{"user_id", "is_active", "id"},
			IsUnique:       false,
			IndexTableName: "__mo_index_secondary_idx_user_active",
		},
	}

	sortProjectNode := &planpb.Node{
		NodeType:    planpb.Node_PROJECT,
		NodeId:      1,
		BindingTags: []int32{200},
		Children:    []int32{0},
		ProjectList: []*planpb.Expr{projectExpr},
	}

	sortNode := &planpb.Node{
		NodeType: planpb.Node_SORT,
		NodeId:   2,
		Children: []int32{1},
		OrderBy: []*planpb.OrderBySpec{
			{
				Expr: GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 200, 0),
				Flag: sortFlag,
			},
		},
		Limit: &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_uint64)},
			Expr: &planpb.Expr_Lit{
				Lit: &planpb.Literal{
					Value: &planpb.Literal_U64Val{U64Val: 20},
				},
			},
		},
	}

	projNode := &planpb.Node{
		NodeType: planpb.Node_PROJECT,
		NodeId:   3,
		Children: []int32{2},
	}

	builder.qry.Nodes = []*planpb.Node{scanNode, sortProjectNode, sortNode, projNode}
	return builder, 3
}

func makeTestRegularIndexMessageBuilder(
	t *testing.T,
	prefixArgCount int,
	sortColPos int32,
	sortFlag planpb.OrderBySpec_OrderByFlag,
) (*QueryBuilder, int32) {
	t.Helper()

	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)

	scanNode := &planpb.Node{
		NodeType: planpb.Node_TABLE_SCAN,
		NodeId:   0,
		TableDef: &planpb.TableDef{
			Cols: []*planpb.ColDef{
				{
					Name: catalog.IndexTableIndexColName,
					Typ:  planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen},
				},
				{
					Name: catalog.IndexTablePrimaryColName,
					Typ:  planpb.Type{Id: int32(types.T_int64), NotNullable: true},
				},
			},
		},
		BindingTags: []int32{100},
		FilterList:  []*planpb.Expr{makeTestRegularIndexPrefixEq(t, prefixArgCount)},
		IndexScanInfo: planpb.IndexScanInfo{
			IsIndexScan:    true,
			IndexName:      "idx_user_active",
			BelongToTable:  "events",
			Parts:          []string{"user_id", "is_active", "__mo_alias_id"},
			IsUnique:       false,
			IndexTableName: "__mo_index_secondary_idx_user_active",
		},
	}

	sortExpr := GetColExpr(scanNode.TableDef.Cols[sortColPos].Typ, 100, sortColPos)
	sortExpr.GetCol().Name = scanNode.TableDef.Cols[sortColPos].Name

	sortNode := &planpb.Node{
		NodeType: planpb.Node_SORT,
		NodeId:   1,
		Children: []int32{0},
		OrderBy: []*planpb.OrderBySpec{
			{
				Expr: sortExpr,
				Flag: sortFlag,
			},
		},
		Limit: &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_uint64)},
			Expr: &planpb.Expr_Lit{
				Lit: &planpb.Literal{
					Value: &planpb.Literal_U64Val{U64Val: 20},
				},
			},
		},
	}

	projNode := &planpb.Node{
		NodeType: planpb.Node_PROJECT,
		NodeId:   2,
		Children: []int32{1},
	}

	builder.qry.Nodes = []*planpb.Node{scanNode, sortNode, projNode}
	return builder, 2
}

func TestApplyIndicesForProjectPushesTopValueThroughRegularIndexPKOrder(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexProjectBuilder(
		t,
		2,
		GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 100, 1),
		planpb.OrderBySpec_DESC,
	)

	_, err := builder.applyIndicesForProject(rootNodeID, builder.qry.Nodes[rootNodeID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)

	scanNode := builder.qry.Nodes[0]
	sortProjectNode := builder.qry.Nodes[1]
	sortNode := builder.qry.Nodes[2]

	require.Len(t, sortNode.SendMsgList, 1)
	assert.Equal(t, int32(message.MsgTopValue), sortNode.SendMsgList[0].MsgType)
	require.Len(t, scanNode.RecvMsgList, 1)
	assert.Equal(t, sortNode.SendMsgList[0], scanNode.RecvMsgList[0])

	require.Len(t, scanNode.OrderBy, 1)
	scanOrderCol := scanNode.OrderBy[0].Expr.GetCol()
	require.NotNil(t, scanOrderCol)
	assert.Equal(t, int32(100), scanOrderCol.RelPos)
	assert.Equal(t, int32(0), scanOrderCol.ColPos)
	assert.Equal(t, catalog.IndexTableIndexColName, scanOrderCol.Name)
	assert.Equal(t, planpb.OrderBySpec_DESC, scanNode.OrderBy[0].Flag)
	require.NotNil(t, scanNode.IndexReaderParam)
	require.Len(t, scanNode.IndexReaderParam.OrderBy, 1)
	assert.Equal(t, uint64(20), scanNode.IndexReaderParam.Limit.GetLit().GetU64Val())
	indexParamCol := scanNode.IndexReaderParam.OrderBy[0].Expr.GetCol()
	require.NotNil(t, indexParamCol)
	assert.Equal(t, int32(100), indexParamCol.RelPos)
	assert.Equal(t, int32(0), indexParamCol.ColPos)
	assert.Equal(t, catalog.IndexTableIndexColName, indexParamCol.Name)
	assert.Equal(t, planpb.OrderBySpec_DESC, scanNode.IndexReaderParam.OrderBy[0].Flag)

	sortOrderCol := sortNode.OrderBy[0].Expr.GetCol()
	require.NotNil(t, sortOrderCol)
	assert.Equal(t, int32(200), sortOrderCol.RelPos)
	assert.Equal(t, int32(1), sortOrderCol.ColPos)

	require.Len(t, sortProjectNode.ProjectList, 2)
	hiddenKeyProjectCol := sortProjectNode.ProjectList[1].GetCol()
	require.NotNil(t, hiddenKeyProjectCol)
	assert.Equal(t, int32(100), hiddenKeyProjectCol.RelPos)
	assert.Equal(t, int32(0), hiddenKeyProjectCol.ColPos)
	assert.Equal(t, "id", builder.nameByColRef[[2]int32{200, 1}])
}

func TestApplyIndicesForProjectPushesTopValueThroughRegularIndexPKOrderAsc(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexProjectBuilder(
		t,
		2,
		GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 100, 1),
		0,
	)

	_, err := builder.applyIndicesForProject(rootNodeID, builder.qry.Nodes[rootNodeID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)

	scanNode := builder.qry.Nodes[0]
	sortNode := builder.qry.Nodes[2]

	require.Len(t, sortNode.SendMsgList, 1)
	require.Len(t, scanNode.OrderBy, 1)
	assert.Equal(t, planpb.OrderBySpec_OrderByFlag(0), sortNode.OrderBy[0].Flag)
	assert.Equal(t, planpb.OrderBySpec_OrderByFlag(0), scanNode.OrderBy[0].Flag)
	assert.Equal(t, catalog.IndexTableIndexColName, scanNode.OrderBy[0].Expr.GetCol().Name)
	require.NotNil(t, scanNode.IndexReaderParam)
	require.Len(t, scanNode.IndexReaderParam.OrderBy, 1)
	assert.Equal(t, uint64(20), scanNode.IndexReaderParam.Limit.GetLit().GetU64Val())
	assert.Equal(t, planpb.OrderBySpec_OrderByFlag(0), scanNode.IndexReaderParam.OrderBy[0].Flag)
	assert.Equal(t, catalog.IndexTableIndexColName, scanNode.IndexReaderParam.OrderBy[0].Expr.GetCol().Name)
}

func TestApplyIndicesForProjectSkipsOrderedLimitForFloatSortKey(t *testing.T) {
	floatType := planpb.Type{Id: int32(types.T_float64)}
	builder, rootNodeID := makeTestRegularIndexProjectBuilder(
		t,
		2,
		GetColExpr(floatType, 100, 1),
		planpb.OrderBySpec_DESC,
	)
	scanNode := builder.qry.Nodes[0]
	sortNode := builder.qry.Nodes[2]
	scanNode.TableDef.Cols[1].Typ = floatType
	sortNode.OrderBy[0].Expr.Typ = floatType

	_, err := builder.applyIndicesForProject(rootNodeID, builder.qry.Nodes[rootNodeID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)

	// The serialized hidden key is not SQL-order-compatible for floats. Keep
	// the logical float Sort intact and use the index only as an access path.
	require.Empty(t, scanNode.OrderBy)
	require.Empty(t, scanNode.RecvMsgList)
	require.Empty(t, sortNode.SendMsgList)
	require.Equal(t, int32(types.T_float64), sortNode.OrderBy[0].Expr.Typ.Id)
	require.Equal(t, int32(0), sortNode.OrderBy[0].Expr.GetCol().ColPos)
	assert.Nil(t, scanNode.IndexReaderParam)
}

func TestApplyIndicesForProjectSkipsFloatCursorRangeRewrite(t *testing.T) {
	floatType := planpb.Type{Id: int32(types.T_float64)}
	builder, rootNodeID := makeTestRegularIndexProjectBuilder(
		t,
		2,
		GetColExpr(floatType, 100, 1),
		planpb.OrderBySpec_DESC,
	)
	scanNode := builder.qry.Nodes[0]
	sortNode := builder.qry.Nodes[2]
	scanNode.TableDef.Cols[1].Typ = floatType
	sortNode.OrderBy[0].Expr.Typ = floatType
	floatCursor, err := BindFuncExprImplByPlanExpr(context.Background(), "<", []*planpb.Expr{
		GetColExpr(floatType, 100, 1),
		MakePlan2Float64ConstExprWithType(4900),
	})
	require.NoError(t, err)
	scanNode.FilterList = []*planpb.Expr{makeTestRegularIndexPrefixEq(t, 2), floatCursor}

	_, err = builder.applyIndicesForProject(rootNodeID, builder.qry.Nodes[rootNodeID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)

	assert.Nil(t, scanNode.IndexReaderParam)
	require.Empty(t, scanNode.OrderBy)
	require.Empty(t, sortNode.SendMsgList)
	assert.True(t, isRegularIndexFullPrefixEquality(scanNode.FilterList[0], 2))
}

func TestApplyIndicesForProjectSkipsOrderedLimitWithAdditionalResidualFilter(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexProjectBuilder(
		t,
		2,
		GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 100, 1),
		planpb.OrderBySpec_DESC,
	)
	scanNode := builder.qry.Nodes[0]
	scanNode.FilterList = append(scanNode.FilterList, makeTestRegularIndexPKLessThan(t, 4900))
	scanNode.FilterList = append(scanNode.FilterList, makeTestRegularIndexPKRange(t, ">", 100, 1, 100, false))

	_, err := builder.applyIndicesForProject(rootNodeID, builder.qry.Nodes[rootNodeID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)

	sortNode := builder.qry.Nodes[2]
	require.Len(t, sortNode.SendMsgList, 1)
	require.Len(t, scanNode.RecvMsgList, 1)
	require.Len(t, scanNode.OrderBy, 1)
	assert.Equal(t, catalog.IndexTableIndexColName, scanNode.OrderBy[0].Expr.GetCol().Name)
	assert.Nil(t, scanNode.IndexReaderParam)
}

func TestApplyIndicesForProjectPushesOrderedLimitWithCursorRange(t *testing.T) {
	for _, op := range []string{"<", "<=", ">", ">="} {
		t.Run(op, func(t *testing.T) {
			builder, rootNodeID := makeTestRegularIndexProjectBuilder(
				t,
				2,
				GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 100, 1),
				planpb.OrderBySpec_DESC,
			)
			scanNode := builder.qry.Nodes[0]
			scanNode.FilterList = []*planpb.Expr{
				makeTestRegularIndexPrefixEq(t, 2),
				makeTestRegularIndexPKRange(t, op, 100, 1, 4900, false),
			}

			_, err := builder.applyIndicesForProject(rootNodeID, builder.qry.Nodes[rootNodeID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
			require.NoError(t, err)

			require.NotNil(t, scanNode.IndexReaderParam)
			requireTestRegularIndexCursorRange(t, scanNode.FilterList[0], 2, op)
			require.Len(t, scanNode.IndexReaderParam.OrderBy, 1)
			assert.Equal(t, uint64(20), scanNode.IndexReaderParam.Limit.GetLit().GetU64Val())
			assert.Equal(t, catalog.IndexTableIndexColName, scanNode.IndexReaderParam.OrderBy[0].Expr.GetCol().Name)
		})
	}
}

func TestHandleMessageFromTopToScanRewritesRegularIndexPKOrderToHiddenKey(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexMessageBuilder(t, 2, 1, planpb.OrderBySpec_DESC)

	builder.handleMessageFromTopToScan(rootNodeID)

	scanNode := builder.qry.Nodes[0]
	sortNode := builder.qry.Nodes[1]

	require.Len(t, sortNode.SendMsgList, 1)
	require.Len(t, scanNode.RecvMsgList, 1)
	require.Len(t, scanNode.OrderBy, 1)
	require.NotNil(t, scanNode.IndexReaderParam)
	require.Len(t, scanNode.IndexReaderParam.OrderBy, 1)
	assert.Equal(t, uint64(20), scanNode.IndexReaderParam.Limit.GetLit().GetU64Val())

	sortOrderCol := sortNode.OrderBy[0].Expr.GetCol()
	require.NotNil(t, sortOrderCol)
	assert.Equal(t, int32(100), sortOrderCol.RelPos)
	assert.Equal(t, int32(0), sortOrderCol.ColPos)
	assert.Equal(t, catalog.IndexTablePrimaryColName, sortOrderCol.Name)

	scanOrderCol := scanNode.OrderBy[0].Expr.GetCol()
	require.NotNil(t, scanOrderCol)
	assert.Equal(t, int32(100), scanOrderCol.RelPos)
	assert.Equal(t, int32(0), scanOrderCol.ColPos)
	assert.Equal(t, catalog.IndexTableIndexColName, scanOrderCol.Name)
	indexParamCol := scanNode.IndexReaderParam.OrderBy[0].Expr.GetCol()
	require.NotNil(t, indexParamCol)
	assert.Equal(t, int32(100), indexParamCol.RelPos)
	assert.Equal(t, int32(0), indexParamCol.ColPos)
	assert.Equal(t, catalog.IndexTableIndexColName, indexParamCol.Name)
}

func TestNullableTopValueDoesNotRewriteRegularIndexOrder(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexMessageBuilder(t, 2, 1, planpb.OrderBySpec_DESC)
	scanNode := builder.qry.Nodes[0]
	sortNode := builder.qry.Nodes[1]
	scanNode.TableDef.Cols[1].Typ.NotNullable = false
	sortNode.OrderBy[0].Expr.Typ.NotNullable = false

	builder.handleMessageFromTopToScan(rootNodeID)

	require.Len(t, sortNode.SendMsgList, 1)
	require.Len(t, scanNode.RecvMsgList, 1)
	require.Nil(t, scanNode.IndexReaderParam)
	require.Equal(t, int32(1), sortNode.OrderBy[0].Expr.GetCol().ColPos)
	require.Equal(t, int32(1), scanNode.OrderBy[0].Expr.GetCol().ColPos)
}

func TestHandleMessageFromTopToScanSkipsOrderedLimitForFloatSortKey(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexMessageBuilder(t, 2, 1, planpb.OrderBySpec_DESC)
	floatType := planpb.Type{Id: int32(types.T_float64)}
	scanNode := builder.qry.Nodes[0]
	sortNode := builder.qry.Nodes[1]
	scanNode.TableDef.Cols[1].Typ = floatType
	sortNode.OrderBy[0].Expr.Typ = floatType

	builder.handleMessageFromTopToScan(rootNodeID)

	require.Empty(t, scanNode.OrderBy)
	require.Empty(t, scanNode.RecvMsgList)
	require.Empty(t, sortNode.SendMsgList)
	require.Equal(t, int32(types.T_float64), sortNode.OrderBy[0].Expr.Typ.Id)
	require.Equal(t, int32(1), sortNode.OrderBy[0].Expr.GetCol().ColPos)
	assert.Nil(t, scanNode.IndexReaderParam)
}

func TestHandleMessageFromTopToScanMultiKey(t *testing.T) {
	for _, tc := range []struct {
		name     string
		flag     planpb.OrderBySpec_OrderByFlag
		nullable bool
		ascFirst bool
		offset   bool
		quoted   bool
		geometry types.T
	}{
		{name: "descending", flag: planpb.OrderBySpec_DESC},
		{name: "mixed"},
		{name: "offset", offset: true},
		{name: "nullable_asc_with_tie", nullable: true, ascFirst: true},
		{name: "nullable_desc_with_tie", nullable: true},
		{name: "quoted_column_fallback", quoted: true},
		{name: "geometry_fallback", geometry: types.T_geometry},
		{name: "geometry32_fallback", geometry: types.T_geometry32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, rootID := makeTestRegularIndexMessageBuilder(t, 2, 1, planpb.OrderBySpec_DESC)
			scan, sort := builder.qry.Nodes[0], builder.qry.Nodes[1]
			sort.OrderBy[0].Expr.Typ.NotNullable = !tc.nullable
			if tc.ascFirst {
				sort.OrderBy[0].Flag = planpb.OrderBySpec_ASC
			}
			if tc.geometry != 0 {
				sort.OrderBy[0].Expr.Typ.Id = int32(tc.geometry)
				scan.TableDef.Cols[1].Typ = sort.OrderBy[0].Expr.Typ
			}
			if tc.quoted {
				scan.TableDef.Cols[1].Name = "k.part"
			}
			sort.OrderBy = append(sort.OrderBy, &planpb.OrderBySpec{
				Expr: GetColExpr(scan.TableDef.Cols[0].Typ, scan.BindingTags[0], 0), Flag: tc.flag,
			})
			if tc.offset {
				sort.Offset = makePlan2Uint64ConstExprWithType(1)
			}
			original := DeepCopyExpr(sort.OrderBy[0].Expr)
			builder.handleMessageFromTopToScan(rootID)
			require.Equal(t, original, sort.OrderBy[0].Expr, "多键不能改写为单键索引截断顺序")
			require.Nil(t, scan.IndexReaderParam, "不能按首键截断掉次键胜者")
			if tc.quoted || tc.geometry != 0 {
				require.Empty(t, sort.SendMsgList)
				require.Empty(t, scan.RecvMsgList)
				require.Empty(t, scan.OrderBy)
				require.Len(t, sort.OrderBy, 2)
				return
			}
			require.Len(t, sort.SendMsgList, 1)
			require.Equal(t, sort.SendMsgList, scan.RecvMsgList)
			require.Len(t, scan.OrderBy, 1)
			require.Equal(t, original, scan.OrderBy[0].Expr)
			require.Len(t, sort.OrderBy, 2)
		})
	}
}

func TestHandleMessageFromTopToScanThroughDirectProjection(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	ctx := NewBindContext(builder, nil)
	scanTag := builder.genNewBindTag()
	projectTag := builder.genNewBindTag()
	colType := planpb.Type{Id: int32(types.T_int64), NotNullable: true}

	scanID := builder.appendNode(&planpb.Node{
		NodeType:    planpb.Node_TABLE_SCAN,
		BindingTags: []int32{scanTag},
		TableDef: &planpb.TableDef{
			Name:          "t",
			Cols:          []*planpb.ColDef{{Name: "id", Typ: colType}},
			Name2ColIndex: map[string]int32{"id": 0},
		},
	}, ctx)
	projectID := builder.appendNode(&planpb.Node{
		NodeType:    planpb.Node_PROJECT,
		Children:    []int32{scanID},
		BindingTags: []int32{projectTag},
		ProjectList: []*planpb.Expr{GetColExpr(colType, scanTag, 0)},
	}, ctx)
	sortID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_SORT,
		Children: []int32{projectID},
		OrderBy: []*planpb.OrderBySpec{{
			Expr: GetColExpr(colType, projectTag, 0),
		}},
		Limit: makePlan2Uint64ConstExprWithType(10),
	}, ctx)

	builder.handleMessageFromTopToScan(sortID)

	scan := builder.qry.Nodes[scanID]
	require.Len(t, builder.qry.Nodes[sortID].SendMsgList, 1)
	require.Len(t, scan.RecvMsgList, 1)
	require.Len(t, scan.OrderBy, 1)
	require.Equal(t, scanTag, scan.OrderBy[0].Expr.GetCol().RelPos)
	require.Equal(t, int32(0), scan.OrderBy[0].Expr.GetCol().ColPos)
}

func TestHandleMessageFromTopToScanPushesRegularIndexLimitThroughDirectProjection(t *testing.T) {
	builder, rootID := makeTestRegularIndexMessageBuilder(t, 2, 1, planpb.OrderBySpec_DESC)
	sortID := builder.qry.Nodes[rootID].Children[0]
	scanNode := builder.qry.Nodes[0]
	sortNode := builder.qry.Nodes[sortID]
	projectTag := int32(200)
	projectID := int32(len(builder.qry.Nodes))
	builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
		NodeType:    planpb.Node_PROJECT,
		NodeId:      projectID,
		Children:    []int32{scanNode.NodeId},
		BindingTags: []int32{projectTag},
		ProjectList: []*planpb.Expr{GetColExpr(scanNode.TableDef.Cols[1].Typ, scanNode.BindingTags[0], 1)},
	})
	sortNode.Children[0] = projectID
	sortNode.OrderBy[0].Expr = GetColExpr(scanNode.TableDef.Cols[1].Typ, projectTag, 0)

	builder.handleMessageFromTopToScan(sortID)

	require.NotNil(t, scanNode.IndexReaderParam)
	require.Len(t, scanNode.IndexReaderParam.OrderBy, 1)
	require.Equal(t, uint64(20), scanNode.IndexReaderParam.Limit.GetLit().GetU64Val())
	require.Equal(t, scanNode.BindingTags[0], scanNode.IndexReaderParam.OrderBy[0].Expr.GetCol().RelPos)
	require.Equal(t, catalog.IndexTableIndexColName, scanNode.IndexReaderParam.OrderBy[0].Expr.GetCol().Name)
}

func TestHandleMessageFromTopToScanSkipsSortWithoutOrderKey(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	builder.qry.Nodes = []*planpb.Node{
		{NodeType: planpb.Node_TABLE_SCAN, NodeId: 0},
		{NodeType: planpb.Node_SORT, NodeId: 1, Children: []int32{0}, Limit: makePlan2Uint64ConstExprWithType(1)},
	}

	require.NotPanics(t, func() { builder.handleMessageFromTopToScan(1) })
	require.Empty(t, builder.qry.Nodes[0].RecvMsgList)
}

func TestHandleMessageFromTopToScanPreservesShuffleOnRejectedPath(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()
	left := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, NodeId: 0, BindingTags: []int32{leftTag}}
	right := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, NodeId: 1, BindingTags: []int32{rightTag}}
	join := &planpb.Node{
		NodeType:               planpb.Node_JOIN,
		NodeId:                 2,
		JoinType:               planpb.Node_INNER,
		Children:               []int32{0, 1},
		Stats:                  &planpb.Stats{HashmapStats: &planpb.HashMapStats{Shuffle: true}},
		RuntimeFilterProbeList: []*planpb.RuntimeFilterSpec{{Tag: 1}},
		RuntimeFilterBuildList: []*planpb.RuntimeFilterSpec{{Tag: 1}},
	}
	sort := &planpb.Node{
		NodeType: planpb.Node_SORT,
		NodeId:   3,
		Children: []int32{2},
		OrderBy: []*planpb.OrderBySpec{{Expr: &planpb.Expr{
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: rightTag, ColPos: 0}},
		}}},
		Limit: makePlan2Uint64ConstExprWithType(1),
	}
	builder.qry.Nodes = []*planpb.Node{left, right, join, sort}

	builder.handleMessageFromTopToScan(3)

	require.True(t, join.Stats.HashmapStats.Shuffle)
	require.Len(t, join.RuntimeFilterProbeList, 1)
	require.Len(t, join.RuntimeFilterBuildList, 1)
	require.Empty(t, sort.SendMsgList)
}

func TestHandleMessageFromTopToScanDisablesShuffleOnAcceptedPath(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	leftTag := builder.genNewBindTag()
	rightTag := builder.genNewBindTag()
	left := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, NodeId: 0, BindingTags: []int32{leftTag}}
	right := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, NodeId: 1, BindingTags: []int32{rightTag}}
	join := &planpb.Node{
		NodeType:               planpb.Node_JOIN,
		NodeId:                 2,
		JoinType:               planpb.Node_INNER,
		Children:               []int32{0, 1},
		Stats:                  &planpb.Stats{HashmapStats: &planpb.HashMapStats{Shuffle: true}},
		RuntimeFilterProbeList: []*planpb.RuntimeFilterSpec{{Tag: 1}},
		RuntimeFilterBuildList: []*planpb.RuntimeFilterSpec{{Tag: 1}},
	}
	sort := &planpb.Node{
		NodeType: planpb.Node_SORT,
		NodeId:   3,
		Children: []int32{2},
		OrderBy: []*planpb.OrderBySpec{{Expr: &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_int64), NotNullable: true},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: leftTag, ColPos: 0}},
		}}},
		Limit: makePlan2Uint64ConstExprWithType(1),
	}
	builder.qry.Nodes = []*planpb.Node{left, right, join, sort}

	builder.handleMessageFromTopToScan(3)

	require.False(t, join.Stats.HashmapStats.Shuffle)
	require.Empty(t, join.RuntimeFilterProbeList)
	require.Empty(t, join.RuntimeFilterBuildList)
	require.Len(t, sort.SendMsgList, 1)
	require.Len(t, left.RecvMsgList, 1)
}

func TestHandleMessageFromTopToScanSkipsOrderedLimitWithAdditionalResidualFilter(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexMessageBuilder(t, 2, 1, planpb.OrderBySpec_DESC)
	scanNode := builder.qry.Nodes[0]
	scanNode.FilterList = append(scanNode.FilterList, makeTestRegularIndexPKLessThan(t, 4900))
	scanNode.FilterList = append(scanNode.FilterList, makeTestRegularIndexPKRange(t, ">", 100, 1, 100, false))

	builder.handleMessageFromTopToScan(rootNodeID)

	sortNode := builder.qry.Nodes[1]
	require.Len(t, sortNode.SendMsgList, 1)
	require.Len(t, scanNode.RecvMsgList, 1)
	require.Len(t, scanNode.OrderBy, 1)
	assert.Equal(t, catalog.IndexTableIndexColName, scanNode.OrderBy[0].Expr.GetCol().Name)
	assert.Nil(t, scanNode.IndexReaderParam)
}

func TestHandleMessageFromTopToScanPushesOrderedLimitWithCursorRange(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexMessageBuilder(t, 2, 1, planpb.OrderBySpec_DESC)
	scanNode := builder.qry.Nodes[0]
	scanNode.FilterList = []*planpb.Expr{
		makeTestRegularIndexPrefixEq(t, 2),
		makeTestRegularIndexPKLessThan(t, 4900),
	}

	builder.handleMessageFromTopToScan(rootNodeID)

	require.NotNil(t, scanNode.IndexReaderParam)
	requireTestRegularIndexCursorRange(t, scanNode.FilterList[0], 2, "<")
	require.Len(t, scanNode.IndexReaderParam.OrderBy, 1)
	assert.Equal(t, uint64(20), scanNode.IndexReaderParam.Limit.GetLit().GetU64Val())
}

func TestHandleMessageFromTopToScanSkipsOrderedLimitAcrossFilter(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexMessageBuilder(t, 2, 1, planpb.OrderBySpec_DESC)
	scanNode := builder.qry.Nodes[0]
	scanNode.FilterList = []*planpb.Expr{
		makeTestRegularIndexPrefixEq(t, 2),
		makeTestRegularIndexPKLessThan(t, 4900),
	}

	filterID := int32(len(builder.qry.Nodes))
	builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
		NodeType:   planpb.Node_FILTER,
		NodeId:     filterID,
		Children:   []int32{0},
		FilterList: []*planpb.Expr{makeTestRegularIndexPKLessThan(t, 4800)},
	})
	builder.qry.Nodes[1].Children[0] = filterID

	builder.handleMessageFromTopToScan(rootNodeID)

	sortNode := builder.qry.Nodes[1]
	require.Len(t, sortNode.SendMsgList, 1)
	require.Len(t, scanNode.RecvMsgList, 1)
	require.Len(t, scanNode.OrderBy, 1)
	assert.Nil(t, scanNode.IndexReaderParam)
	assert.True(t, isRegularIndexFullPrefixEquality(scanNode.FilterList[0], 2))
}

func TestHandleMessageFromTopToScanSkipsOrderedLimitAcrossCardinalityReducingJoin(t *testing.T) {
	for _, joinType := range []planpb.Node_JoinType{planpb.Node_INNER, planpb.Node_SEMI} {
		t.Run(joinType.String(), func(t *testing.T) {
			builder, rootNodeID := makeTestRegularIndexMessageBuilder(t, 2, 1, planpb.OrderBySpec_DESC)
			scanNode := builder.qry.Nodes[0]
			scanNode.FilterList = []*planpb.Expr{
				makeTestRegularIndexPrefixEq(t, 2),
				makeTestRegularIndexPKLessThan(t, 4900),
			}

			rightScanID := int32(len(builder.qry.Nodes))
			builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
				NodeType:    planpb.Node_TABLE_SCAN,
				NodeId:      rightScanID,
				BindingTags: []int32{300},
				TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{
					{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64)}},
				}},
			})
			joinCond, err := BindFuncExprImplByPlanExpr(context.Background(), "=", []*planpb.Expr{
				GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 100, 1),
				GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 300, 0),
			})
			require.NoError(t, err)

			joinID := int32(len(builder.qry.Nodes))
			builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
				NodeType: planpb.Node_JOIN,
				NodeId:   joinID,
				Children: []int32{0, rightScanID},
				JoinType: joinType,
				OnList:   []*planpb.Expr{joinCond},
				Stats: &planpb.Stats{
					HashmapStats: &planpb.HashMapStats{},
				},
			})
			builder.qry.Nodes[1].Children[0] = joinID

			builder.handleMessageFromTopToScan(rootNodeID)

			sortNode := builder.qry.Nodes[1]
			require.Len(t, sortNode.SendMsgList, 1)
			require.Len(t, scanNode.RecvMsgList, 1)
			require.Len(t, scanNode.OrderBy, 1)
			assert.Nil(t, scanNode.IndexReaderParam)
			assert.True(t, isRegularIndexFullPrefixEquality(scanNode.FilterList[0], 2))
		})
	}
}

func TestHandleMessageFromTopToScanKeepsPKOrderWhenPrefixIncomplete(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexMessageBuilder(t, 1, 1, planpb.OrderBySpec_DESC)

	builder.handleMessageFromTopToScan(rootNodeID)

	scanNode := builder.qry.Nodes[0]
	sortNode := builder.qry.Nodes[1]

	require.Len(t, sortNode.SendMsgList, 1)
	require.Len(t, scanNode.RecvMsgList, 1)
	require.Len(t, scanNode.OrderBy, 1)
	assert.Nil(t, scanNode.IndexReaderParam)

	sortOrderCol := sortNode.OrderBy[0].Expr.GetCol()
	require.NotNil(t, sortOrderCol)
	assert.Equal(t, int32(1), sortOrderCol.ColPos)
	assert.Equal(t, catalog.IndexTablePrimaryColName, sortOrderCol.Name)

	scanOrderCol := scanNode.OrderBy[0].Expr.GetCol()
	require.NotNil(t, scanOrderCol)
	assert.Equal(t, int32(1), scanOrderCol.ColPos)
	assert.Equal(t, catalog.IndexTablePrimaryColName, scanOrderCol.Name)
}

func TestRegularIndexFullPrefixEqualityRequiresSerialFull(t *testing.T) {
	assert.True(t, isRegularIndexFullPrefixEquality(makeTestRegularIndexPrefixEq(t, 2), 2))
	assert.False(t, isRegularIndexFullPrefixEquality(makeTestRegularIndexPrefixEqWithSerialFunc(t, 2, "serial"), 2))
}

func TestRewriteRegularIndexCursorRangeFilter(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	scanNode := &planpb.Node{
		BindingTags: []int32{100},
		TableDef: &planpb.TableDef{
			Cols: []*planpb.ColDef{
				{Name: catalog.IndexTableIndexColName, Typ: planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
				{Name: catalog.IndexTablePrimaryColName, Typ: planpb.Type{Id: int32(types.T_int64)}},
			},
		},
		IndexScanInfo: planpb.IndexScanInfo{
			IsIndexScan: true,
			Parts:       []string{"user_id", "is_active", "__mo_alias_id"},
		},
	}

	for _, tc := range []struct {
		name       string
		op         string
		constFirst bool
		expectedOp string
	}{
		{name: "less", op: "<", expectedOp: "<"},
		{name: "less reversed", op: ">", constFirst: true, expectedOp: "<"},
		{name: "less equal", op: "<=", expectedOp: "<="},
		{name: "greater", op: ">", expectedOp: ">"},
		{name: "greater reversed", op: "<", constFirst: true, expectedOp: ">"},
		{name: "greater equal", op: ">=", expectedOp: ">="},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cursorFilter := makeTestRegularIndexPKRange(t, tc.op, 100, 1, 4900, tc.constFirst)
			scanNode.FilterList = []*planpb.Expr{
				makeTestRegularIndexPrefixEq(t, 2),
				cursorFilter,
			}
			require.True(t, builder.rewriteRegularIndexCursorRangeFilter(scanNode))
			cursor := requireTestRegularIndexCursorRange(t, scanNode.FilterList[0], 2, tc.expectedOp)
			assert.Equal(t, int64(4900), cursor.GetLit().GetI64Val())
			assert.Same(t, cursorFilter, scanNode.FilterList[1])
		})
	}

	scanNode.FilterList = []*planpb.Expr{
		makeTestRegularIndexPrefixEq(t, 2),
		makeTestRegularIndexPKRange(t, "<", 100, 1, 4900, false),
		makeTestRegularIndexPKRange(t, ">", 100, 1, 100, false),
	}
	assert.False(t, builder.rewriteRegularIndexCursorRangeFilter(scanNode))
	assert.True(t, isRegularIndexFullPrefixEquality(scanNode.FilterList[0], 2))

	paramCursor, err := BindFuncExprImplByPlanExpr(context.Background(), "<", []*planpb.Expr{
		GetColExpr(scanNode.TableDef.Cols[1].Typ, 100, 1),
		{
			Typ:  scanNode.TableDef.Cols[1].Typ,
			Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}},
		},
	})
	require.NoError(t, err)
	scanNode.FilterList = []*planpb.Expr{makeTestRegularIndexPrefixEq(t, 2), paramCursor}
	assert.True(t, builder.rewriteRegularIndexCursorRangeFilter(scanNode))

	computedCursorValue, err := BindFuncExprImplByPlanExpr(context.Background(), "+", []*planpb.Expr{
		MakePlan2Int64ConstExprWithType(4899),
		MakePlan2Int64ConstExprWithType(1),
	})
	require.NoError(t, err)
	computedCursor, err := BindFuncExprImplByPlanExpr(context.Background(), "<", []*planpb.Expr{
		GetColExpr(scanNode.TableDef.Cols[1].Typ, 100, 1),
		computedCursorValue,
	})
	require.NoError(t, err)
	scanNode.FilterList = []*planpb.Expr{makeTestRegularIndexPrefixEq(t, 2), computedCursor}
	assert.False(t, builder.rewriteRegularIndexCursorRangeFilter(scanNode))
	assert.True(t, isRegularIndexFullPrefixEquality(scanNode.FilterList[0], 2))

	scanNode.TableDef.Cols[1].Typ = planpb.Type{Id: int32(types.T_varchar), Width: 64}
	stringCursor, err := BindFuncExprImplByPlanExpr(context.Background(), "<", []*planpb.Expr{
		GetColExpr(scanNode.TableDef.Cols[1].Typ, 100, 1),
		{
			Typ: planpb.Type{Id: int32(types.T_varchar), Width: 11},
			Expr: &planpb.Expr_Lit{
				Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: "id_00004900"}},
			},
		},
	})
	require.NoError(t, err)
	scanNode.FilterList = []*planpb.Expr{makeTestRegularIndexPrefixEq(t, 2), stringCursor}
	assert.True(t, builder.rewriteRegularIndexCursorRangeFilter(scanNode))
	requireTestRegularIndexCursorRange(t, scanNode.FilterList[0], 2, "<")
}

func TestApplyIndicesForProjectSkipsRegularIndexPKOrderWithoutFullPrefixEquality(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexProjectBuilder(
		t,
		1,
		GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 100, 1),
		planpb.OrderBySpec_DESC,
	)

	_, err := builder.applyIndicesForProject(rootNodeID, builder.qry.Nodes[rootNodeID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)

	scanNode := builder.qry.Nodes[0]
	sortProjectNode := builder.qry.Nodes[1]
	sortNode := builder.qry.Nodes[2]

	assert.Empty(t, sortNode.SendMsgList)
	assert.Empty(t, scanNode.RecvMsgList)
	assert.Empty(t, scanNode.OrderBy)
	assert.Nil(t, scanNode.IndexReaderParam)
	require.Len(t, sortProjectNode.ProjectList, 1)
}

func TestApplyIndicesForProjectSkipsRegularIndexPKOrderForNonPKSortColumn(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexProjectBuilder(
		t,
		2,
		GetColExpr(planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}, 100, 0),
		planpb.OrderBySpec_DESC,
	)

	_, err := builder.applyIndicesForProject(rootNodeID, builder.qry.Nodes[rootNodeID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)

	scanNode := builder.qry.Nodes[0]
	sortProjectNode := builder.qry.Nodes[1]
	sortNode := builder.qry.Nodes[2]

	assert.Empty(t, sortNode.SendMsgList)
	assert.Empty(t, scanNode.RecvMsgList)
	assert.Empty(t, scanNode.OrderBy)
	assert.Nil(t, scanNode.IndexReaderParam)
	require.Len(t, sortProjectNode.ProjectList, 1)
}

func TestHandleMessageFromTopToScanSkipsOrderedLimitForOffsetOrRank(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*planpb.Node)
	}{
		{
			name: "offset",
			setup: func(sortNode *planpb.Node) {
				sortNode.Offset = &planpb.Expr{
					Typ: planpb.Type{Id: int32(types.T_uint64)},
					Expr: &planpb.Expr_Lit{
						Lit: &planpb.Literal{Value: &planpb.Literal_U64Val{U64Val: 3}},
					},
				}
			},
		},
		{
			name: "rank",
			setup: func(sortNode *planpb.Node) {
				sortNode.RankOption = &planpb.RankOption{}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, rootNodeID := makeTestRegularIndexMessageBuilder(t, 2, 1, planpb.OrderBySpec_DESC)
			sortNode := builder.qry.Nodes[1]
			scanNode := builder.qry.Nodes[0]
			scanNode.FilterList = []*planpb.Expr{
				makeTestRegularIndexPrefixEq(t, 2),
				makeTestRegularIndexPKLessThan(t, 4900),
			}
			tc.setup(sortNode)

			builder.handleMessageFromTopToScan(rootNodeID)

			require.Len(t, sortNode.SendMsgList, 1)
			require.Len(t, scanNode.RecvMsgList, 1)
			require.Len(t, scanNode.OrderBy, 1)
			assert.Nil(t, scanNode.IndexReaderParam)
			assert.True(t, isRegularIndexFullPrefixEquality(scanNode.FilterList[0], 2))
		})
	}
}

func TestApplyIndicesForProjectSkipsOrderedLimitForOffsetOrRank(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*planpb.Node)
	}{
		{
			name: "offset",
			setup: func(sortNode *planpb.Node) {
				sortNode.Offset = &planpb.Expr{
					Typ: planpb.Type{Id: int32(types.T_uint64)},
					Expr: &planpb.Expr_Lit{
						Lit: &planpb.Literal{Value: &planpb.Literal_U64Val{U64Val: 3}},
					},
				}
			},
		},
		{
			name: "rank",
			setup: func(sortNode *planpb.Node) {
				sortNode.RankOption = &planpb.RankOption{}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder, rootNodeID := makeTestRegularIndexProjectBuilder(
				t,
				2,
				GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 100, 1),
				planpb.OrderBySpec_DESC,
			)
			sortNode := builder.qry.Nodes[2]
			scanNode := builder.qry.Nodes[0]
			scanNode.FilterList = []*planpb.Expr{
				makeTestRegularIndexPrefixEq(t, 2),
				makeTestRegularIndexPKLessThan(t, 4900),
			}
			tc.setup(sortNode)

			_, err := builder.applyIndicesForProject(rootNodeID, builder.qry.Nodes[rootNodeID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
			require.NoError(t, err)

			assert.Empty(t, sortNode.SendMsgList)
			assert.Empty(t, scanNode.RecvMsgList)
			assert.Empty(t, scanNode.OrderBy)
			assert.Nil(t, scanNode.IndexReaderParam)
			assert.True(t, isRegularIndexFullPrefixEquality(scanNode.FilterList[0], 2))
		})
	}
}

// Benchmark the function to ensure it's fast
func BenchmarkCalculatePostFilterOverFetchFactor(b *testing.B) {
	limits := []uint64{1, 5, 10, 20, 50, 100, 200, 500, 1000, 10000}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, limit := range limits {
			_ = calculatePostFilterOverFetchFactor(limit)
		}
	}
}

// Test edge case: zero limit (defensive programming)
func TestCalculatePostFilterOverFetchFactor_EdgeCases(t *testing.T) {
	// Test with zero - should still work (though not expected in real usage)
	result := calculatePostFilterOverFetchFactor(0)
	if result != 5.0 {
		t.Errorf("calculatePostFilterOverFetchFactor(0) = %f, want 5.0", result)
	}

	// Test with max uint64 value
	result = calculatePostFilterOverFetchFactor(^uint64(0))
	if result != 1.2 {
		t.Errorf("calculatePostFilterOverFetchFactor(max_uint64) = %f, want 1.2", result)
	}
}

// Test that the factor decreases as limit increases (monotonic property)
func TestCalculatePostFilterOverFetchFactor_MonotonicDecrease(t *testing.T) {
	testLimits := []uint64{1, 5, 10, 20, 50, 100, 200, 500, 1000}

	var prevFactor float64 = 10.0 // Start with a high value

	for _, limit := range testLimits {
		currentFactor := calculatePostFilterOverFetchFactor(limit)

		if currentFactor > prevFactor {
			t.Errorf("Factor should decrease as limit increases: limit=%d factor=%f > previous factor=%f",
				limit, currentFactor, prevFactor)
		}

		prevFactor = currentFactor
	}
}

func TestTryMatchMoreLeadingFiltersRequiresContiguousPrefix(t *testing.T) {
	idxDef := &IndexDef{
		Parts: []string{"uid", "typ", "flag", "__mo_alias_id"},
	}
	node := &planpb.Node{
		TableDef: &planpb.TableDef{
			Name2ColIndex: map[string]int32{
				"uid":  1,
				"typ":  2,
				"flag": 3,
				"id":   0,
			},
		},
		// Filters only on uid and flag, missing typ.
		FilterList: []*planpb.Expr{
			makeEqFilterExpr(1),
			makeEqFilterExpr(3),
		},
	}

	leadingPos := tryMatchMoreLeadingFilters(idxDef, node, 0)
	if !reflect.DeepEqual([]int32{0}, leadingPos) {
		t.Fatalf("unexpected leading positions, got=%v, want=%v", leadingPos, []int32{0})
	}
}

func TestGetIndexForNonEquiCond_DetectsPairedRangeOnIndexColumn(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindTag := builder.genNewBindTag()
	idxDef := &IndexDef{
		IndexName:      "idx_price",
		Parts:          []string{"price", catalog.FakePrimaryKeyColName},
		Unique:         false,
		IndexTableName: "__mo_index_secondary_idx_price",
	}

	node := &planpb.Node{
		BindingTags: []int32{bindTag},
		TableDef: &planpb.TableDef{
			Name2ColIndex: map[string]int32{
				catalog.FakePrimaryKeyColName: 0,
				"price":                       1,
			},
			Cols: []*planpb.ColDef{
				{Name: catalog.FakePrimaryKeyColName, Typ: planpb.Type{Id: int32(types.T_uint64)}},
				{Name: "price", Typ: planpb.Type{Id: int32(types.T_int64)}},
			},
			Pkey:    &planpb.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
			Indexes: []*planpb.IndexDef{idxDef},
		},
		FilterList: []*planpb.Expr{
			makeRangeFilterExpr(bindTag, 1, ">=", 99),
			makeRangeFilterExpr(bindTag, 1, "<=", 299),
		},
	}

	idxPos, filterIdx := builder.getIndexForNonEquiCond([]*planpb.IndexDef{idxDef}, node)
	require.Equal(t, 0, idxPos)
	require.ElementsMatch(t, []int32{0, 1}, filterIdx)
}

func TestGetIndexForNonEquiCond_SkipsLargePairedRangeByStats(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindTag := builder.genNewBindTag()
	idxDef := &IndexDef{
		IndexName:      "idx_price",
		Parts:          []string{"price", catalog.FakePrimaryKeyColName},
		Unique:         false,
		IndexTableName: "__mo_index_secondary_idx_price",
	}

	node := &planpb.Node{
		BindingTags: []int32{bindTag},
		TableDef: &planpb.TableDef{
			Name2ColIndex: map[string]int32{
				catalog.FakePrimaryKeyColName: 0,
				"price":                       1,
			},
			Cols: []*planpb.ColDef{
				{Name: catalog.FakePrimaryKeyColName, Typ: planpb.Type{Id: int32(types.T_uint64)}},
				{Name: "price", Typ: planpb.Type{Id: int32(types.T_int64)}},
			},
			Pkey:    &planpb.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
			Indexes: []*planpb.IndexDef{idxDef},
		},
		Stats: &planpb.Stats{
			TableCnt:    100000,
			Outcnt:      float64(InFilterCardLimitNonPK),
			Selectivity: 0.05,
		},
		FilterList: []*planpb.Expr{
			makeRangeFilterExpr(bindTag, 1, ">=", 99),
			makeRangeFilterExpr(bindTag, 1, "<=", 299),
		},
	}

	idxPos, filterIdx := builder.getIndexForNonEquiCond([]*planpb.IndexDef{idxDef}, node)
	require.Equal(t, -1, idxPos)
	require.Nil(t, filterIdx)
}

func TestIndexTableLookupSerialFunc(t *testing.T) {
	assert.Equal(t, "serial_full", indexTableLookupSerialFunc(&planpb.IndexDef{
		Parts:  []string{"status", catalog.CreateAlias(catalog.CPrimaryKeyColName)},
		Unique: false,
	}))
	assert.Equal(t, "serial", indexTableLookupSerialFunc(&planpb.IndexDef{
		Parts:  []string{"status", "due"},
		Unique: true,
	}))
	assert.Equal(t, "serial", indexTableLookupSerialFunc(&planpb.IndexDef{
		Parts:  []string{"status"},
		Unique: false,
	}))
}

func TestReplaceEqualConditionUsesSerialFullForNonUniqueCompositeIndex(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	idxDef := &planpb.IndexDef{
		Parts:  []string{"status", "due", catalog.CreateAlias(catalog.CPrimaryKeyColName)},
		Unique: false,
	}
	idxTableDef := makeTestIndexTableDef()
	filters := []*planpb.Expr{makeStringEqFilterExpr(0, 3, "active")}

	expr := builder.replaceEqualCondition(idxDef, filters, []int32{0}, 42, idxTableDef)

	require.NotNil(t, expr.GetF())
	require.Equal(t, "prefix_eq", expr.GetF().Func.ObjName)
	assert.Equal(t, "serial_full", wrappedSerialFuncName(t, expr.GetF().Args[1]))
}

func TestReplaceEqualConditionKeepsSerialForUniqueCompositeIndex(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	idxDef := &planpb.IndexDef{
		Parts:  []string{"status", "due"},
		Unique: true,
	}
	idxTableDef := makeTestIndexTableDef()
	filters := []*planpb.Expr{
		makeStringEqFilterExpr(0, 3, "active"),
		makeStringEqFilterExpr(0, 4, "2026-07-02 00:00:00"),
	}

	expr := builder.replaceEqualCondition(idxDef, filters, []int32{0, 1}, 42, idxTableDef)

	require.NotNil(t, expr.GetF())
	require.Equal(t, "=", expr.GetF().Func.ObjName)
	assert.Equal(t, "serial", wrappedSerialFuncName(t, expr.GetF().Args[1]))
}

func TestReplaceNonEqualConditionUsesSerialFullForNonUniqueCompositeIndexIn(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	idxDef := &planpb.IndexDef{
		Parts:  []string{"status", "due", catalog.CreateAlias(catalog.CPrimaryKeyColName)},
		Unique: false,
	}

	expr := builder.replaceNonEqualCondition(idxDef, makeStringInFilterExpr(0, 3, "active", "expiring"), 42, makeTestIndexTableDef())

	require.NotNil(t, expr.GetF())
	require.Equal(t, "prefix_in", expr.GetF().Func.ObjName)
	assertListItemsWrappedBySerialFunc(t, expr.GetF().Args[1], "serial_full", 2)
}

func TestReplaceNonEqualConditionWrapsEachPreparedInListItemWithSerialFull(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	idxDef := &planpb.IndexDef{
		Parts:  []string{"b", catalog.CreateAlias(catalog.CPrimaryKeyColName)},
		Unique: false,
	}

	expr := builder.replaceNonEqualCondition(idxDef, makeParamInFilterExpr(0, 1, 10), 42, makeTestIndexTableDef())

	require.NotNil(t, expr.GetF())
	require.Equal(t, "prefix_in", expr.GetF().Func.ObjName)
	assertListItemsWrappedBySerialFunc(t, expr.GetF().Args[1], "serial_full", 10)
	for i, item := range expr.GetF().Args[1].GetList().List {
		args := item.GetF().Args
		require.Len(t, args, 1)
		require.NotNil(t, args[0].GetP())
		assert.Equal(t, int32(i), args[0].GetP().Pos)
	}
}

func TestTryIndexOnlyScanKeepsResidualFilterForSerialFullNullSemantics(t *testing.T) {
	tests := []struct {
		name         string
		makeFilter   func(relPos int32) *planpb.Expr
		lookupFunc   string
		residualFunc string
	}{
		{
			name: "prepared equality",
			makeFilter: func(relPos int32) *planpb.Expr {
				return makeParamEqFilterExpr(relPos, 1, 0)
			},
			lookupFunc:   "prefix_eq",
			residualFunc: "=",
		},
		{
			name: "prepared in list",
			makeFilter: func(relPos int32) *planpb.Expr {
				return makeParamInFilterExpr(relPos, 1, 2)
			},
			lookupFunc:   "prefix_in",
			residualFunc: "in",
		},
		{
			name: "literal null equality",
			makeFilter: func(relPos int32) *planpb.Expr {
				return makeNullEqFilterExpr(relPos, 1)
			},
			lookupFunc:   "prefix_eq",
			residualFunc: "=",
		},
		{
			name: "literal null in list",
			makeFilter: func(relPos int32) *planpb.Expr {
				return makeIntInFilterExprWithNull(relPos, 1)
			},
			lookupFunc:   "prefix_in",
			residualFunc: "in",
		},
		{
			name: "prepared between",
			makeFilter: func(relPos int32) *planpb.Expr {
				return makeParamBetweenFilterExpr(relPos, 1, 0, 1)
			},
			lookupFunc:   "prefix_between",
			residualFunc: "between",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, false)
			ctx := NewBindContext(builder, nil)
			bindTag := builder.genNewBindTag()
			idxDef := &planpb.IndexDef{
				IndexName:      "idx_status_id",
				IndexAlgo:      catalog.MoIndexDefaultAlgo.ToString(),
				IndexTableName: catalog.IndexTableNamePrefix + "status_id",
				Parts:          []string{"status", "id"},
				Unique:         false,
				TableExist:     true,
			}
			registerMockIndexTable(t, builder, idxDef.IndexTableName)
			node := &planpb.Node{
				NodeType:    planpb.Node_TABLE_SCAN,
				ObjRef:      &planpb.ObjectRef{SchemaName: "test", ObjName: "t"},
				BindingTags: []int32{bindTag},
				TableDef: &planpb.TableDef{
					Name: "t",
					Cols: []*planpb.ColDef{
						{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64)}},
						{Name: "status", Typ: planpb.Type{Id: int32(types.T_int32)}},
					},
					Name2ColIndex: map[string]int32{
						"id":     0,
						"status": 1,
					},
					Pkey: &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				},
				Stats:      &planpb.Stats{TableCnt: 100, Outcnt: 1, Selectivity: 0.01, Cost: 100},
				FilterList: []*planpb.Expr{tt.makeFilter(bindTag)},
			}
			scanID := builder.appendNode(node, ctx)

			idxNodeID := builder.tryIndexOnlyScan(idxDef, builder.qry.Nodes[scanID], map[[2]int32]int{{bindTag, 1}: 1}, map[[2]int32]*planpb.Expr{}, &Snapshot{})
			require.NotEqual(t, int32(-1), idxNodeID)

			idxNode := builder.qry.Nodes[idxNodeID]
			require.Len(t, idxNode.FilterList, 2)
			require.Equal(t, tt.lookupFunc, idxNode.FilterList[0].GetF().Func.ObjName)
			if tt.lookupFunc == "prefix_eq" || tt.lookupFunc == "prefix_in" {
				// MockCompilerContext reports unavailable statistics. The newly
				// constructed index scan must still receive its safe lookup filter.
				requireFuncNames(t, idxNode.BlockFilterList, tt.lookupFunc)
			}

			residual := idxNode.FilterList[1].GetF()
			require.NotNil(t, residual)
			require.Equal(t, tt.residualFunc, residual.Func.ObjName)
			require.Equal(t, "serial_extract", wrappedSerialFuncName(t, residual.Args[0]))
		})
	}
}

func TestTryIndexOnlyScanRetainsExactResidualForByteStringLiterals(t *testing.T) {
	tests := []struct {
		name       string
		makeFilter func(relPos int32) *planpb.Expr
		lookupFunc string
	}{
		{
			name: "literal equality",
			makeFilter: func(relPos int32) *planpb.Expr {
				return makeStringEqFilterExpr(relPos, 1, "active")
			},
			lookupFunc: "prefix_eq",
		},
		{
			name: "literal in list",
			makeFilter: func(relPos int32) *planpb.Expr {
				return makeStringInFilterExpr(relPos, 1, "active", "expired")
			},
			lookupFunc: "prefix_in",
		},
		{
			name: "literal between",
			makeFilter: func(relPos int32) *planpb.Expr {
				return makeStringBetweenFilterExpr(relPos, 1, "active", "expired")
			},
			lookupFunc: "prefix_between",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
			ctx := NewBindContext(builder, nil)
			bindTag := builder.genNewBindTag()
			idxDef := &planpb.IndexDef{
				IndexName:      "idx_status_id",
				IndexAlgo:      catalog.MoIndexDefaultAlgo.ToString(),
				IndexTableName: "__mo_idx_status_id",
				Parts:          []string{"status", "id"},
				Unique:         false,
				TableExist:     true,
			}
			registerMockIndexTable(t, builder, idxDef.IndexTableName)
			node := &planpb.Node{
				NodeType:    planpb.Node_TABLE_SCAN,
				ObjRef:      &planpb.ObjectRef{SchemaName: "test", ObjName: "t"},
				BindingTags: []int32{bindTag},
				TableDef: &planpb.TableDef{
					Name: "t",
					Cols: []*planpb.ColDef{
						{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64)}},
						{Name: "status", Typ: planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
					},
					Name2ColIndex: map[string]int32{
						"id":     0,
						"status": 1,
					},
					Pkey: &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				},
				Stats:      &planpb.Stats{TableCnt: 100, Outcnt: 1, Selectivity: 0.01, Cost: 100},
				FilterList: []*planpb.Expr{tt.makeFilter(bindTag)},
			}
			scanID := builder.appendNode(node, ctx)

			idxNodeID := builder.tryIndexOnlyScan(idxDef, builder.qry.Nodes[scanID], map[[2]int32]int{{bindTag, 1}: 1}, map[[2]int32]*planpb.Expr{}, &Snapshot{})
			require.NotEqual(t, int32(-1), idxNodeID)

			idxNode := builder.qry.Nodes[idxNodeID]
			require.Len(t, idxNode.FilterList, 2)
			require.Equal(t, float64(1), idxNode.FilterList[1].Selectivity)
			require.Equal(t, tt.lookupFunc, idxNode.FilterList[0].GetF().Func.ObjName)
			// Non-NULL strings can have an escaped-NUL prefix peer too.
			require.Equal(t, "serial_extract", wrappedSerialFuncName(t, idxNode.FilterList[1].GetF().Args[0]))
		})
	}
}

func TestReplaceRangePairCondition_UsesPrefixBetweenForSecondaryIndex(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindTag := builder.genNewBindTag()
	idxDef := &planpb.IndexDef{
		Parts:  []string{"price", catalog.CreateAlias(catalog.CPrimaryKeyColName)},
		Unique: false,
	}
	filters := []*planpb.Expr{
		makeRangeFilterExpr(bindTag, 1, ">=", 99),
		makeRangeFilterExpr(bindTag, 1, "<=", 299),
	}
	filters[0].Selectivity = 0.3
	filters[1].Selectivity = 0.4

	idxTableDef := &planpb.TableDef{
		Cols: []*planpb.ColDef{
			{
				Name: catalog.IndexTableIndexColName,
				Typ:  planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen},
			},
			{
				Name: catalog.IndexTablePrimaryColName,
				Typ:  planpb.Type{Id: int32(types.T_uint64)},
			},
		},
	}

	expr := builder.replaceRangePairCondition(idxDef, filters, []int32{0, 1}, 42, idxTableDef)
	require.NotNil(t, expr.GetF())
	require.Equal(t, "prefix_between", expr.GetF().Func.ObjName)
	assert.Equal(t, "serial_full", wrappedSerialFuncName(t, expr.GetF().Args[1]))
	assert.Equal(t, "serial_full", wrappedSerialFuncName(t, expr.GetF().Args[2]))
	require.InDelta(t, 0.12, expr.Selectivity, 1e-9)
}

func TestGetIndexForNonEquiCond_PrefersFirstPairedRangeByFilterOrder(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindTag := builder.genNewBindTag()
	idxPrice := &IndexDef{
		IndexName:      "idx_price",
		Parts:          []string{"price", catalog.FakePrimaryKeyColName},
		Unique:         false,
		IndexTableName: "__mo_index_secondary_idx_price",
	}
	idxQuantity := &IndexDef{
		IndexName:      "idx_quantity",
		Parts:          []string{"quantity", catalog.FakePrimaryKeyColName},
		Unique:         false,
		IndexTableName: "__mo_index_secondary_idx_quantity",
	}

	node := &planpb.Node{
		BindingTags: []int32{bindTag},
		TableDef: &planpb.TableDef{
			Name2ColIndex: map[string]int32{
				catalog.FakePrimaryKeyColName: 0,
				"price":                       1,
				"quantity":                    2,
			},
			Cols: []*planpb.ColDef{
				{Name: catalog.FakePrimaryKeyColName, Typ: planpb.Type{Id: int32(types.T_uint64)}},
				{Name: "price", Typ: planpb.Type{Id: int32(types.T_int64)}},
				{Name: "quantity", Typ: planpb.Type{Id: int32(types.T_int64)}},
			},
			Pkey:    &planpb.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
			Indexes: []*planpb.IndexDef{idxPrice, idxQuantity},
		},
		FilterList: []*planpb.Expr{
			makeRangeFilterExpr(bindTag, 2, ">=", 10),
			makeRangeFilterExpr(bindTag, 2, "<=", 20),
			makeRangeFilterExpr(bindTag, 1, ">=", 100),
			makeRangeFilterExpr(bindTag, 1, "<=", 200),
		},
	}

	idxPos, filterIdx := builder.getIndexForNonEquiCond([]*planpb.IndexDef{idxPrice, idxQuantity}, node)
	require.Equal(t, 1, idxPos)
	require.Equal(t, []int32{0, 1}, filterIdx)
}

func TestGetIndexForNonEquiCond_KeepsEarlierNonPairedFilterPriority(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	bindTag := builder.genNewBindTag()
	idxPrice := &IndexDef{
		IndexName:      "idx_price",
		Parts:          []string{"price", catalog.FakePrimaryKeyColName},
		Unique:         false,
		IndexTableName: "__mo_index_secondary_idx_price",
	}
	idxQuantity := &IndexDef{
		IndexName:      "idx_quantity",
		Parts:          []string{"quantity", catalog.FakePrimaryKeyColName},
		Unique:         false,
		IndexTableName: "__mo_index_secondary_idx_quantity",
	}

	node := &planpb.Node{
		BindingTags: []int32{bindTag},
		TableDef: &planpb.TableDef{
			Name2ColIndex: map[string]int32{
				catalog.FakePrimaryKeyColName: 0,
				"price":                       1,
				"quantity":                    2,
			},
			Cols: []*planpb.ColDef{
				{Name: catalog.FakePrimaryKeyColName, Typ: planpb.Type{Id: int32(types.T_uint64)}},
				{Name: "price", Typ: planpb.Type{Id: int32(types.T_int64)}},
				{Name: "quantity", Typ: planpb.Type{Id: int32(types.T_int64)}},
			},
			Pkey:    &planpb.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
			Indexes: []*planpb.IndexDef{idxPrice, idxQuantity},
		},
		FilterList: []*planpb.Expr{
			makeRangeFilterExpr(bindTag, 1, ">=", 100),
			makeRangeFilterExpr(bindTag, 2, ">=", 10),
			makeRangeFilterExpr(bindTag, 2, "<=", 20),
		},
	}

	idxPos, filterIdx := builder.getIndexForNonEquiCond([]*planpb.IndexDef{idxPrice, idxQuantity}, node)
	require.Equal(t, 0, idxPos)
	require.Equal(t, []int32{0}, filterIdx)
}

func makeEqFilterExpr(colPos int32) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "="},
				Args: []*planpb.Expr{
					{
						Expr: &planpb.Expr_Col{
							Col: &planpb.ColRef{
								RelPos: 0,
								ColPos: colPos,
							},
						},
					},
					{
						Expr: &planpb.Expr_Lit{
							Lit: &planpb.Literal{
								Value: &planpb.Literal_I64Val{I64Val: 1},
							},
						},
					},
				},
			},
		},
	}
}

func makeTestIndexTableDef() *planpb.TableDef {
	return &planpb.TableDef{
		Name: "__mo_index_table",
		Cols: []*planpb.ColDef{
			{
				Name: catalog.IndexTableIndexColName,
				Typ:  planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen},
			},
			{
				Name: catalog.IndexTablePrimaryColName,
				Typ:  planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen},
			},
		},
		Name2ColIndex: map[string]int32{
			catalog.IndexTableIndexColName:   0,
			catalog.IndexTablePrimaryColName: 1,
		},
	}
}

func registerMockIndexTable(t *testing.T, builder *QueryBuilder, indexTableName string) {
	t.Helper()

	key := strings.ToLower(indexTableName)
	objRef := &planpb.ObjectRef{SchemaName: "test", ObjName: indexTableName}
	tableDef := makeTestIndexTableDef()
	tableDef.Name = indexTableName

	switch mockCtx := builder.compCtx.(type) {
	case *MockCompilerContext:
		mockCtx.objects[key] = objRef
		mockCtx.tables[key] = tableDef
	case *fullTextJoinMockCompilerContext:
		mockCtx.objects[key] = objRef
		mockCtx.tables[key] = tableDef
	default:
		t.Fatalf("unexpected compiler context %T", builder.compCtx)
	}
}

func makeStringEqFilterExpr(relPos, colPos int32, val string) *planpb.Expr {
	typ := planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool)},
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "="},
				Args: []*planpb.Expr{
					{
						Typ: typ,
						Expr: &planpb.Expr_Col{
							Col: &planpb.ColRef{
								RelPos: relPos,
								ColPos: colPos,
							},
						},
					},
					{
						Typ: typ,
						Expr: &planpb.Expr_Lit{
							Lit: &planpb.Literal{
								Value: &planpb.Literal_Sval{Sval: val},
							},
						},
					},
				},
			},
		},
	}
}

func makeParamEqFilterExpr(relPos, colPos, paramPos int32) *planpb.Expr {
	typ := planpb.Type{Id: int32(types.T_int32)}
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool)},
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "="},
				Args: []*planpb.Expr{
					{
						Typ: typ,
						Expr: &planpb.Expr_Col{
							Col: &planpb.ColRef{
								RelPos: relPos,
								ColPos: colPos,
							},
						},
					},
					{
						Typ: typ,
						Expr: &planpb.Expr_P{
							P: &planpb.ParamRef{Pos: paramPos},
						},
					},
				},
			},
		},
	}
}

func makeNullEqFilterExpr(relPos, colPos int32) *planpb.Expr {
	typ := planpb.Type{Id: int32(types.T_int32)}
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool)},
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "="},
				Args: []*planpb.Expr{
					{
						Typ: typ,
						Expr: &planpb.Expr_Col{
							Col: &planpb.ColRef{
								RelPos: relPos,
								ColPos: colPos,
							},
						},
					},
					{
						Typ: typ,
						Expr: &planpb.Expr_Lit{
							Lit: &planpb.Literal{Isnull: true},
						},
					},
				},
			},
		},
	}
}

func makeStringInFilterExpr(relPos, colPos int32, vals ...string) *planpb.Expr {
	typ := planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	list := make([]*planpb.Expr, 0, len(vals))
	for _, val := range vals {
		list = append(list, &planpb.Expr{
			Typ: typ,
			Expr: &planpb.Expr_Lit{
				Lit: &planpb.Literal{
					Value: &planpb.Literal_Sval{Sval: val},
				},
			},
		})
	}
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool)},
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "in"},
				Args: []*planpb.Expr{
					{
						Typ: typ,
						Expr: &planpb.Expr_Col{
							Col: &planpb.ColRef{
								RelPos: relPos,
								ColPos: colPos,
							},
						},
					},
					{
						Typ: typ,
						Expr: &planpb.Expr_List{
							List: &planpb.ExprList{List: list},
						},
					},
				},
			},
		},
	}
}

func makeIntInFilterExprWithNull(relPos, colPos int32) *planpb.Expr {
	typ := planpb.Type{Id: int32(types.T_int32)}
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool)},
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "in"},
				Args: []*planpb.Expr{
					{
						Typ: typ,
						Expr: &planpb.Expr_Col{
							Col: &planpb.ColRef{
								RelPos: relPos,
								ColPos: colPos,
							},
						},
					},
					{
						Typ: typ,
						Expr: &planpb.Expr_List{
							List: &planpb.ExprList{List: []*planpb.Expr{
								{
									Typ: typ,
									Expr: &planpb.Expr_Lit{
										Lit: &planpb.Literal{
											Value: &planpb.Literal_I32Val{I32Val: 1},
										},
									},
								},
								{
									Typ: typ,
									Expr: &planpb.Expr_Lit{
										Lit: &planpb.Literal{Isnull: true},
									},
								},
							}},
						},
					},
				},
			},
		},
	}
}

func makeStringBetweenFilterExpr(relPos, colPos int32, lower, upper string) *planpb.Expr {
	typ := planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool)},
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "between"},
				Args: []*planpb.Expr{
					{
						Typ: typ,
						Expr: &planpb.Expr_Col{
							Col: &planpb.ColRef{
								RelPos: relPos,
								ColPos: colPos,
							},
						},
					},
					{
						Typ: typ,
						Expr: &planpb.Expr_Lit{
							Lit: &planpb.Literal{
								Value: &planpb.Literal_Sval{Sval: lower},
							},
						},
					},
					{
						Typ: typ,
						Expr: &planpb.Expr_Lit{
							Lit: &planpb.Literal{
								Value: &planpb.Literal_Sval{Sval: upper},
							},
						},
					},
				},
			},
		},
	}
}

func wrappedSerialFuncName(t *testing.T, expr *planpb.Expr) string {
	t.Helper()
	require.NotNil(t, expr)
	fn := expr.GetF()
	require.NotNil(t, fn)
	return fn.Func.ObjName
}

func assertListItemsWrappedBySerialFunc(t *testing.T, expr *planpb.Expr, serialFunc string, expectedLen int) {
	t.Helper()
	require.NotNil(t, expr)
	list := expr.GetList()
	require.NotNil(t, list)
	require.Len(t, list.List, expectedLen)
	for _, item := range list.List {
		assert.Equal(t, serialFunc, wrappedSerialFuncName(t, item))
	}
}

func makeParamInFilterExpr(relPos, colPos int32, n int) *planpb.Expr {
	typ := planpb.Type{Id: int32(types.T_int32)}
	list := make([]*planpb.Expr, 0, n)
	for i := 0; i < n; i++ {
		list = append(list, &planpb.Expr{
			Typ: typ,
			Expr: &planpb.Expr_P{
				P: &planpb.ParamRef{Pos: int32(i)},
			},
		})
	}
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool)},
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "in"},
				Args: []*planpb.Expr{
					{
						Typ: typ,
						Expr: &planpb.Expr_Col{
							Col: &planpb.ColRef{
								RelPos: relPos,
								ColPos: colPos,
							},
						},
					},
					{
						Typ: typ,
						Expr: &planpb.Expr_List{
							List: &planpb.ExprList{List: list},
						},
					},
				},
			},
		},
	}
}

func makeParamBetweenFilterExpr(relPos, colPos, lowerParamPos, upperParamPos int32) *planpb.Expr {
	typ := planpb.Type{Id: int32(types.T_int32)}
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool)},
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "between"},
				Args: []*planpb.Expr{
					{
						Typ: typ,
						Expr: &planpb.Expr_Col{
							Col: &planpb.ColRef{
								RelPos: relPos,
								ColPos: colPos,
							},
						},
					},
					{
						Typ: typ,
						Expr: &planpb.Expr_P{
							P: &planpb.ParamRef{Pos: lowerParamPos},
						},
					},
					{
						Typ: typ,
						Expr: &planpb.Expr_P{
							P: &planpb.ParamRef{Pos: upperParamPos},
						},
					},
				},
			},
		},
	}
}

func makeRangeFilterExpr(relPos, colPos int32, op string, val int64) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: op},
				Args: []*planpb.Expr{
					{
						Typ: planpb.Type{Id: int32(types.T_int64)},
						Expr: &planpb.Expr_Col{
							Col: &planpb.ColRef{
								RelPos: relPos,
								ColPos: colPos,
							},
						},
					},
					{
						Typ: planpb.Type{Id: int32(types.T_int64)},
						Expr: &planpb.Expr_Lit{
							Lit: &planpb.Literal{
								Value: &planpb.Literal_I64Val{I64Val: val},
							},
						},
					},
				},
			},
		},
	}
}

func makeSpatialConstGeometryExpr() *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "st_geomfromtext"},
				Args: []*planpb.Expr{
					{
						Expr: &planpb.Expr_Lit{
							Lit: &planpb.Literal{
								Value: &planpb.Literal_Sval{Sval: "POINT(1 1)"},
							},
						},
					},
				},
			},
		},
	}
}

func makeSpatialColExpr(colPos int32) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_Col{
			Col: &planpb.ColRef{
				RelPos: 0,
				ColPos: colPos,
			},
		},
	}
}

func makeSpatialDistanceExpr(left, right *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "st_distance"},
				Args: []*planpb.Expr{left, right},
			},
		},
	}
}

func makeComparisonExpr(op string, left, right *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: op},
				Args: []*planpb.Expr{left, right},
			},
		},
	}
}

func makeInt64LiteralExpr(v int64) *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_Lit{
			Lit: &planpb.Literal{
				Value: &planpb.Literal_I64Val{I64Val: v},
			},
		},
	}
}

func TestCheckSpatialIndexFilterPredicate(t *testing.T) {
	filter := &planpb.Expr{
		Expr: &planpb.Expr_F{
			F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "st_intersects"},
				Args: []*planpb.Expr{
					makeSpatialColExpr(1),
					makeSpatialConstGeometryExpr(),
				},
			},
		},
	}

	col := checkSpatialIndexFilter(filter)
	require.NotNil(t, col)
	require.Equal(t, int32(1), col.ColPos)
}

func TestSpatialIndexOnlyScanInheritsOrderHints(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	ctx := NewBindContext(builder, nil)
	tag := builder.genNewBindTag()
	idxDef := &planpb.IndexDef{
		IndexName: "idx_g", IndexAlgo: catalog.MoIndexRTreeAlgo.ToString(),
		IndexTableName: "idx_g_table", Parts: []string{"g"}, TableExist: true,
	}
	tableDef := &planpb.TableDef{
		Name: "spatial_t",
		Cols: []*planpb.ColDef{
			{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64)}},
			{Name: "g", Typ: planpb.Type{Id: int32(types.T_geometry)}},
		},
		Name2ColIndex: map[string]int32{"id": 0, "g": 1},
		Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Indexes:       []*planpb.IndexDef{idxDef},
	}
	filter := &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{
		Func: &planpb.ObjectRef{ObjName: "st_intersects"},
		Args: []*planpb.Expr{makeSpatialColExpr(1), makeSpatialConstGeometryExpr()},
	}}}
	filter.GetF().Args[0].GetCol().RelPos = tag
	scanID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_TABLE_SCAN, ObjRef: &planpb.ObjectRef{ObjName: "spatial_t"},
		TableDef: tableDef, BindingTags: []int32{tag}, FilterList: []*planpb.Expr{filter},
	}, ctx)
	require.NoError(t, builder.recordIndexHints(scanID, tableDef, []*tree.IndexHint{{
		HintType: tree.HintIgnore, HintScope: tree.HintForOrderBy, IndexNames: []string{"idx_g"},
	}}))
	registerMockIndexTable(t, builder, idxDef.IndexTableName)

	idxScanID := builder.trySpatialIndexOnlyScan(
		idxDef, builder.qry.Nodes[scanID], map[[2]int32]int{{tag, 0}: 1, {tag, 1}: 1},
		map[[2]int32]*planpb.Expr{}, &Snapshot{},
	)
	require.NotEqual(t, int32(-1), idxScanID)
	idxScan := builder.qry.Nodes[idxScanID]
	require.Equal(t, "idx_g", idxScan.IndexScanInfo.IndexName)
	require.False(t, builder.regularIndexScanAllowedByOrderHints(idxScan))
}

func TestCheckSpatialIndexFilterDistanceComparison(t *testing.T) {
	filter := makeComparisonExpr(
		"<=",
		makeSpatialDistanceExpr(makeSpatialColExpr(2), makeSpatialConstGeometryExpr()),
		makeInt64LiteralExpr(0),
	)

	col := checkSpatialIndexFilter(filter)
	require.NotNil(t, col)
	require.Equal(t, int32(2), col.ColPos)
}

func TestCheckSpatialIndexFilterDistanceComparisonConstOnLeft(t *testing.T) {
	filter := makeComparisonExpr(
		">=",
		makeInt64LiteralExpr(0),
		makeSpatialDistanceExpr(makeSpatialColExpr(3), makeSpatialConstGeometryExpr()),
	)

	col := checkSpatialIndexFilter(filter)
	require.NotNil(t, col)
	require.Equal(t, int32(3), col.ColPos)
}

func TestCheckSpatialIndexFilterDistanceRejectsNonConstGeometryArg(t *testing.T) {
	filter := makeComparisonExpr(
		"<=",
		makeSpatialDistanceExpr(makeSpatialColExpr(1), makeSpatialColExpr(2)),
		makeInt64LiteralExpr(0),
	)

	require.Nil(t, checkSpatialIndexFilter(filter))
}

func TestCheckIndexFilter_RangeOps(t *testing.T) {
	colExpr := makeSpatialColExpr(5)
	constExpr := makeInt64LiteralExpr(10)

	tests := []struct {
		name       string
		op         string
		left       *planpb.Expr
		right      *planpb.Expr
		wantType   int
		wantColPos int32
	}{
		{"col >= const", ">=", colExpr, constExpr, NonEqualIndexCondition, 5},
		{"col <= const", "<=", colExpr, constExpr, NonEqualIndexCondition, 5},
		{"col > const", ">", colExpr, constExpr, NonEqualIndexCondition, 5},
		{"col < const", "<", colExpr, constExpr, NonEqualIndexCondition, 5},
		{"const >= col", ">=", constExpr, colExpr, NonEqualIndexCondition, 5},
		{"const <= col", "<=", constExpr, colExpr, NonEqualIndexCondition, 5},
		{"const > col", ">", constExpr, colExpr, NonEqualIndexCondition, 5},
		{"const < col", "<", constExpr, colExpr, NonEqualIndexCondition, 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := makeComparisonExpr(tt.op, tt.left, tt.right)
			fn := filter.GetF()
			gotType, gotCol := checkIndexFilter(fn)
			assert.Equal(t, tt.wantType, gotType)
			require.NotNil(t, gotCol)
			assert.Equal(t, tt.wantColPos, gotCol.ColPos)
		})
	}
}

func TestCanonicalRangeOp(t *testing.T) {
	colExpr := makeSpatialColExpr(1)
	constExpr := makeInt64LiteralExpr(5)

	tests := []struct {
		name  string
		op    string
		left  *planpb.Expr
		right *planpb.Expr
		want  string
	}{
		{"col >= const → >=", ">=", colExpr, constExpr, ">="},
		{"col > const → >", ">", colExpr, constExpr, ">"},
		{"col <= const → <=", "<=", colExpr, constExpr, "<="},
		{"col < const → <", "<", colExpr, constExpr, "<"},
		{"const >= col → <=", ">=", constExpr, colExpr, "<="},
		{"const > col → <", ">", constExpr, colExpr, "<"},
		{"const <= col → >=", "<=", constExpr, colExpr, ">="},
		{"const < col → >", "<", constExpr, colExpr, ">"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			filter := makeComparisonExpr(tt.op, tt.left, tt.right)
			fn := filter.GetF()
			got := canonicalRangeOp(fn)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestRangeFilterConstValue(t *testing.T) {
	colExpr := makeSpatialColExpr(1)
	constExpr := makeInt64LiteralExpr(42)

	// col >= const: value is const (right side)
	filter1 := makeComparisonExpr(">=", colExpr, constExpr)
	val1 := rangeFilterConstValue(filter1.GetF())
	require.NotNil(t, val1)
	assert.Equal(t, int64(42), val1.GetLit().GetI64Val())

	// const < col: value is const (left side)
	filter2 := makeComparisonExpr("<", constExpr, colExpr)
	val2 := rangeFilterConstValue(filter2.GetF())
	require.NotNil(t, val2)
	assert.Equal(t, int64(42), val2.GetLit().GetI64Val())
}

func TestIsRangeOp(t *testing.T) {
	tests := []struct {
		op       string
		expected bool
	}{
		{">=", true},
		{">", true},
		{"<=", true},
		{"<", true},
		{"in_range", true},
		{"=", false},
		{"in", false},
		{"between", false},
		{"or", false},
		{"prefix_in_range", false},
	}
	for _, tt := range tests {
		fn := &planpb.Function{Func: &planpb.ObjectRef{ObjName: tt.op}}
		assert.Equal(t, tt.expected, isRangeOp(fn), "isRangeOp(%q)", tt.op)
	}
}

func TestCopyNodePreservesScopedIndexRestrictions(t *testing.T) {
	for _, scope := range []tree.IndexHintScope{tree.HintForScan, tree.HintForJoin, tree.HintForOrderBy, tree.HintForGroupBy} {
		for _, kind := range []tree.IndexHintType{tree.HintIgnore, tree.HintForce} {
			t.Run(fmt.Sprintf("scope=%d/kind=%d", scope, kind), func(t *testing.T) {
				builder, root, scanID, table := makeIndexHintJoinBuilder(t)
				require.NoError(t, builder.recordIndexHints(scanID, table, []*tree.IndexHint{{
					HintType: kind, HintScope: scope, IndexNames: []string{"idx_a"},
				}}))
				copyID := builder.copyNode(builder.ctxByNode[root], root)
				copiedScan := builder.qry.Nodes[builder.qry.Nodes[copyID].Children[0]]
				builder.rebindScanNode(copiedScan)
				secondID := builder.copyNode(builder.ctxByNode[root], copiedScan.NodeId)
				secondScan := builder.qry.Nodes[secondID]
				indexes := builder.filterRegularIndexesByHints(secondScan, table.Indexes, func(hints *indexHintSet) indexHintScopeSet {
					switch scope {
					case tree.HintForJoin:
						return hints.join
					case tree.HintForOrderBy:
						return hints.order
					case tree.HintForGroupBy:
						return hints.group
					default:
						return hints.scan
					}
				})
				require.Len(t, indexes, 1)
				if kind == tree.HintIgnore {
					require.Equal(t, "idx_b", indexes[0].IndexName)
				} else {
					require.Equal(t, "idx_a", indexes[0].IndexName)
				}
				require.Same(t, builder.qry.Nodes[scanID], builder.indexHintOwnerScan(secondID), "copies retain the logical hint owner")
				right := builder.qry.Nodes[copyID].Children[1]
				require.Nil(t, builder.indexHintsByScan[right], "an unrelated scan must not inherit its sibling's hint")
			})
		}
	}
}

func TestIndependentIndexPrefilterRetainsItsPhysicalScan(t *testing.T) {
	builder, root, scanID, table := makeIndexHintJoinBuilder(t)
	require.NoError(t, builder.recordIndexHints(scanID, table, []*tree.IndexHint{{
		HintType: tree.HintForce, HintScope: tree.HintForScan, IndexNames: []string{"idx_a"},
	}}))
	ctx := builder.ctxByNode[root]
	original := builder.qry.Nodes[scanID]
	copyID := builder.copyScanForIndexPrefilter(ctx, original, original.FilterList)
	copyScan := builder.qry.Nodes[copyID]
	require.NotEqual(t, original.BindingTags[0], copyScan.BindingTags[0])
	require.Same(t, copyScan, builder.baseScanForIndexAccess(copyID))
	require.True(t, builder.scanHintsForceIndexes(copyScan))

	indexID := builder.appendNode(&planpb.Node{
		NodeType:      planpb.Node_TABLE_SCAN,
		IndexScanInfo: planpb.IndexScanInfo{IsIndexScan: true},
	}, ctx)
	builder.inheritIndexHints(indexID, copyID)
	require.Same(t, copyScan, builder.baseScanForIndexAccess(indexID))
}

func TestFullTextCandidateLimitSQLCalcFoundRowsKeepsCompleteStream(t *testing.T) {
	builder, joinID, leftScanID, _ := buildFullTextJoinRewriteTestPlan(t, true, false, false)
	builder.sqlCalcFoundRows = true
	scan := builder.qry.Nodes[leftScanID]
	scan.Limit = makePlan2Uint64ConstExprWithType(10)
	scan.Offset = makePlan2Uint64ConstExprWithType(5)

	newID, changed, err := builder.applyFullTextFiltersForScanInJoin(
		joinID,
		scan,
		map[[2]int32]int{},
		map[[2]int32]*planpb.Expr{},
	)
	require.NoError(t, err)
	require.True(t, changed)
	functions := collectFullTextFunctionScans(builder, newID)
	require.Len(t, functions, 1)
	require.Nil(t, functions[0].Limit,
		"the full-text TVF must not truncate candidates before FOUND_ROWS counting")
	require.Equal(t, uint64(10), builder.qry.Nodes[newID].Limit.GetLit().GetU64Val())
	require.Equal(t, uint64(5), builder.qry.Nodes[newID].Offset.GetLit().GetU64Val())
	require.Nil(t, scan.Limit)
	require.Nil(t, scan.Offset)
}

func TestApplyIndicesForProjectSQLCalcFoundRowsSkipsOrderedLimit(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexProjectBuilder(
		t,
		2,
		GetColExpr(planpb.Type{Id: int32(types.T_int64)}, 100, 1),
		planpb.OrderBySpec_DESC,
	)
	builder.sqlCalcFoundRows = true

	_, err := builder.applyIndicesForProject(rootNodeID, builder.qry.Nodes[rootNodeID], map[[2]int32]int{}, map[[2]int32]*planpb.Expr{})
	require.NoError(t, err)

	scanNode := builder.qry.Nodes[0]
	sortNode := builder.qry.Nodes[2]
	require.Len(t, scanNode.OrderBy, 1)
	require.Len(t, sortNode.SendMsgList, 1)
	require.Nil(t, scanNode.IndexReaderParam)
}

func TestHandleMessageFromTopToScanSQLCalcFoundRowsSkipsOrderedLimit(t *testing.T) {
	builder, rootNodeID := makeTestRegularIndexMessageBuilder(t, 2, 1, planpb.OrderBySpec_DESC)
	builder.sqlCalcFoundRows = true

	builder.handleMessageFromTopToScan(rootNodeID)

	scanNode := builder.qry.Nodes[0]
	sortNode := builder.qry.Nodes[1]
	require.Len(t, sortNode.SendMsgList, 1)
	require.Len(t, scanNode.RecvMsgList, 1)
	require.Len(t, scanNode.OrderBy, 1)
	require.Nil(t, scanNode.IndexReaderParam)
}

func TestForceIndexForOrderSQLCalcFoundRowsSkipsOrderedLimit(t *testing.T) {
	mock := NewMockOptimizer(true)
	addIndexHintChoiceTableForTest(mock)

	queryPlan, err := runOneStmt(mock, t,
		"select sql_calc_found_rows a from index_hint_t force index for order by(idx_a) where a = 1 order by a limit 1")
	require.NoError(t, err)
	indexScan := findFirstIndexScanNode(queryPlan)
	require.NotNil(t, indexScan)
	require.Equal(t, "idx_a", indexScan.IndexScanInfo.IndexName)
	require.NotEmpty(t, indexScan.OrderBy)
	require.Nil(t, indexScan.IndexReaderParam)
}

func TestClassicFullTextScorePage(t *testing.T) {
	const match = "match(title, body) against('+alpha beta -gamma' in boolean mode)"
	const query = "select id, " + match + " as score from ft where " + match + " and base_id is null"
	const page = " order by score desc limit 2 offset 1"
	for _, tc := range []struct {
		name, sql    string
		prefilter    int8
		sorts, joins int
	}{
		{"default", query + page, 0, 1, 1},
		{"prefilter", query + page, 1, 1, 1},
		{"score first", "select " + match + " as score, id from ft where " + match + " and base_id is null" + page, 1, 1, 1},
		{"no page", query + " order by score desc", 1, 2, 2},
		{"no residual", strings.TrimSuffix(query, " and base_id is null") + page, 1, 2, 1},
		{"secondary", query + " order by score desc, id limit 2 offset 1", 1, 2, 2},
		{"ascending", query + " order by score limit 2", 1, 2, 2},
		{"expression", query + " order by score + 1 desc limit 2", 1, 2, 2},
		{"payload", strings.Replace(query, "select id", "select title", 1) + page, 1, 2, 2},
		{"intersection", query + " and match(title, body) against('delta')" + page, 1, 2, 3},
		{"found rows", strings.Replace(query, "select", "select sql_calc_found_rows", 1) + page, 1, 2, 2},
		{"overflow", query + " order by score desc limit 18446744073709551615 offset 1", 1, 2, 2},
		{"oversized", query + " order by score desc limit 2147483647 offset 1", 1, 2, 2},
		{"dynamic limit", "prepare p from \"" + query + " order by score desc limit ?\"", 1, 2, 2},
		{"dynamic offset", "prepare p from \"" + query + " order by score desc limit 2 offset ?\"", 1, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newIssue24822Optimizer()
			defaults := NewMockCompilerContext(true)
			opt.ctx.ResolveVariableFunc = func(name string, system, global bool) (any, error) {
				if name == "fulltext_bloom_filter_pushdown" {
					return tc.prefilter, nil
				}
				return defaults.ResolveVariable(name, system, global)
			}
			p, err := runOneStmt(opt, t, tc.sql)
			require.NoError(t, err)
			q := p.GetQuery()
			if prep := p.GetDcl().GetPrepare(); prep != nil {
				q = prep.Plan.GetQuery()
			}
			var sorts, joins, scans, searches int
			var visit func(int32)
			visit = func(id int32) {
				n := q.Nodes[id]
				switch n.NodeType {
				case planpb.Node_SORT:
					sorts++
				case planpb.Node_JOIN:
					joins++
					require.NotEmpty(t, n.OnList)
				case planpb.Node_TABLE_SCAN:
					scans++
				case planpb.Node_FUNCTION_SCAN:
					searches++
					require.Nil(t, n.Limit)
					require.Nil(t, n.Offset)
				}
				for _, child := range n.Children {
					visit(child)
				}
			}
			visit(q.Steps[0])
			require.Positive(t, searches)
			require.Equal(t, tc.sorts, sorts)
			require.Equal(t, tc.joins, joins)
			if tc.sorts == 1 {
				require.Equal(t, 1, scans)
				require.Equal(t, 1, searches)
			}
		})
	}
}
