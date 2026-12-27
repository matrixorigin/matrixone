// Copyright 2025 Matrix Origin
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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	index2 "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/require"
)

func TestHintQueryTypePreservesExecutionContracts(t *testing.T) {
	for _, tc := range []struct {
		name string
		hint int
		want *planpb.Stats
	}{
		{name: "no override", want: DefaultStats()},
		{name: "minimal", hint: 1, want: DefaultMinimalStats()},
		{name: "big", hint: 2, want: DefaultBigStats()},
		{name: "huge", hint: 3, want: DefaultHugeStats()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stats := DefaultStats()
			stats.ForceOneCN = true
			stats.Dop = 3
			stats.Sql = "scan source"
			hashmap := &planpb.HashMapStats{
				HashmapSize: 7, HashOnPK: true, Shuffle: true,
				ShuffleColIdx: 2, ShuffleColMin: 1, ShuffleColMax: 9,
				Ranges: []float64{2, 5},
			}
			stats.HashmapStats = hashmap
			builder := &QueryBuilder{
				qry:            &planpb.Query{Nodes: []*planpb.Node{{Stats: stats}}},
				optimizerHints: &OptimizerHints{execType: tc.hint},
			}

			builder.hintQueryType()

			want := *tc.want
			want.ForceOneCN, want.Dop, want.Sql, want.HashmapStats = true, 3, "scan source", hashmap
			require.Equal(t, &want, stats)
			require.Same(t, hashmap, stats.HashmapStats)
		})
	}
}

func TestHintQueryTypeKeepsRuntimeFilterDeliveryLocal(t *testing.T) {
	for _, hint := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("execType-%d", hint), func(t *testing.T) {
			builder := newRuntimeFilterSingleTestBuilder(false)
			join := builder.qry.Nodes[2]
			join.JoinType = planpb.Node_DEDUP
			join.RuntimeFilterBuildList = []*planpb.RuntimeFilterSpec{{Tag: 1}}
			builder.forceJoinOnOneCN(2, false)
			require.True(t, builder.qry.Nodes[0].Stats.ForceOneCN)
			builder.optimizerHints = &OptimizerHints{execType: hint}

			builder.hintQueryType()

			require.True(t, builder.qry.Nodes[0].Stats.ForceOneCN,
				"cost overrides must not distribute a current-CN runtime-filter consumer")
			require.True(t, builder.qry.Nodes[1].Stats.ForceOneCN)
			require.NotEqual(t, ExecTypeAP_MULTICN, GetExecType(builder.qry, false, false))

			// The same cost hint still permits distributed execution when there is
			// no locality constraint. This is not a global single-CN fallback.
			for _, node := range builder.qry.Nodes {
				node.Stats.ForceOneCN = false
			}
			if hint > 1 {
				require.Equal(t, ExecTypeAP_MULTICN, GetExecType(builder.qry, false, false))
			}
		})
	}
}

func TestHintQueryTypeMinimalEstimatesRespectShuffle(t *testing.T) {
	for _, tc := range []struct {
		name    string
		shuffle bool
		want    ExecType
	}{
		{name: "without shuffle", want: ExecTypeTP},
		{name: "with shuffle", shuffle: true, want: ExecTypeAP_ONECN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stats := DefaultBigStats()
			stats.HashmapStats.Shuffle = tc.shuffle
			builder := &QueryBuilder{
				qry: &planpb.Query{Nodes: []*planpb.Node{{
					NodeType: planpb.Node_JOIN,
					Stats:    stats,
				}}},
				optimizerHints: &OptimizerHints{execType: 1},
			}

			builder.hintQueryType()

			require.Equal(t, DefaultMinimalStats().Cost, stats.Cost)
			require.Equal(t, tc.shuffle, stats.HashmapStats.Shuffle)
			require.Equal(t, tc.want, GetExecType(builder.qry, false, false))
		})
	}
}

func TestCalcBlockSelectivityUsingShuffleRangeBareColumn(t *testing.T) {
	t.Run("bare column uses the generic overlap estimate", func(t *testing.T) {
		expr := &planpb.Expr{
			Selectivity: 0.5,
			Expr: &planpb.Expr_Col{
				Col: &planpb.ColRef{Name: "enabled"},
			},
		}

		require.Equal(t, 1.0, calcBlockSelectivityUsingShuffleRange(nil, "enabled", expr))
	})

	t.Run("special function keeps its direct estimate", func(t *testing.T) {
		expr := &planpb.Expr{
			Selectivity: 0.25,
			Expr: &planpb.Expr_F{
				F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: "prefix_eq"}},
			},
		}

		require.Equal(t, 0.25, calcBlockSelectivityUsingShuffleRange(nil, "enabled", expr))
	})
}

func TestSafeStatsRatiosAvoidNonFiniteSelectivity(t *testing.T) {
	t.Run("limit never increases cardinality", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, &MockCompilerContext{ctx: context.Background()}, false, false)
		node := &planpb.Node{
			NodeType: planpb.Node_VALUE_SCAN,
			Stats:    &planpb.Stats{Outcnt: 10, Cost: 10, Selectivity: 1},
			Limit:    MakePlan2Uint64ConstExprWithType(100),
		}
		builder.qry.Nodes = []*planpb.Node{node}

		ReCalcNodeStats(0, builder, false, false, false)

		require.Equal(t, float64(10), node.Stats.Outcnt)
	})

	t.Run("offset estimate remains idempotent", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, &MockCompilerContext{ctx: context.Background()}, false, false)
		node := &planpb.Node{
			NodeType: planpb.Node_VALUE_SCAN,
			Stats:    &planpb.Stats{Outcnt: 10, Cost: 10, Selectivity: 1},
			Limit:    MakePlan2Uint64ConstExprWithType(8),
			Offset:   MakePlan2Uint64ConstExprWithType(7),
		}
		builder.qry.Nodes = []*planpb.Node{node}

		ReCalcNodeStats(0, builder, false, false, false)
		ReCalcNodeStats(0, builder, false, false, false)

		require.Equal(t, float64(8), node.Stats.Outcnt)
	})

	t.Run("scan block budget includes offset", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, &MockCompilerContext{ctx: context.Background()}, false, false)
		stats := &planpb.Stats{Outcnt: 100000, Cost: 100000, Selectivity: 1, BlockNum: 20}
		limit := MakePlan2Uint64ConstExprWithType(10)
		offset := MakePlan2Uint64ConstExprWithType(50000)

		applyScanPaginationToStats(stats, limit, offset, builder)
		applyScanPaginationToStats(stats, limit, offset, builder)

		require.Equal(t, float64(10), stats.Outcnt)
		require.Equal(t, int32(7), stats.BlockNum)
	})

	t.Run("limit over zero cost", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, &MockCompilerContext{ctx: context.Background()}, false, false)
		node := &planpb.Node{
			NodeType: planpb.Node_VALUE_SCAN,
			Stats:    &planpb.Stats{},
			Limit: &planpb.Expr{
				Expr: &planpb.Expr_Lit{
					Lit: &planpb.Literal{
						Value: &planpb.Literal_U64Val{U64Val: 10},
					},
				},
			},
		}
		builder.qry.Nodes = []*planpb.Node{node}

		ReCalcNodeStats(0, builder, false, false, false)

		require.True(t, isFinite(node.Stats.Selectivity), "selectivity = %v", node.Stats.Selectivity)
	})

	t.Run("runtime filter over zero table count", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, &MockCompilerContext{ctx: context.Background()}, false, false)
		scanNode := &planpb.Node{
			NodeType: planpb.Node_TABLE_SCAN,
			Stats: &planpb.Stats{
				TableCnt: 0,
				Outcnt:   5,
				BlockNum: 1,
			},
		}
		buildNode := &planpb.Node{
			NodeType: planpb.Node_VALUE_SCAN,
			Stats: &planpb.Stats{
				Outcnt: 10,
			},
		}
		joinNode := &planpb.Node{
			NodeType: planpb.Node_JOIN,
			JoinType: planpb.Node_INDEX,
			Children: []int32{0, 1},
		}
		builder.qry.Nodes = []*planpb.Node{scanNode, buildNode, joinNode}

		recalcStatsByRuntimeFilter(scanNode, joinNode, builder)

		require.True(t, isFinite(scanNode.Stats.Selectivity), "selectivity = %v", scanNode.Stats.Selectivity)
	})

	t.Run("prefix equality over zero table count", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, &MockCompilerContext{ctx: context.Background()}, false, false)
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "prefix_eq"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}}},
					},
				},
			},
		}
		stats := &pb.StatsInfo{TableCnt: 0}

		selectivity := estimateExprSelectivity(expr, builder, stats)

		require.True(t, isFinite(selectivity), "selectivity = %v", selectivity)
	})

	t.Run("tp force over zero table count", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, &MockCompilerContext{ctx: context.Background()}, false, false)
		node := &planpb.Node{
			NodeType: planpb.Node_TABLE_SCAN,
			Stats: &planpb.Stats{
				TableCnt: 0,
				Outcnt:   10,
				Cost:     10,
			},
		}
		builder.qry.Nodes = []*planpb.Node{node}

		forceScanNodeStatsTP(0, builder)

		require.True(t, isFinite(node.Stats.Selectivity), "selectivity = %v", node.Stats.Selectivity)
	})
}

func TestStatsSelectivityClampAvoidsNonFiniteJoin(t *testing.T) {
	t.Run("not over year equality stays in range", func(t *testing.T) {
		builder := newStatsTestBuilderWithNDV("d", 1)
		col := &planpb.Expr{
			Expr: &planpb.Expr_Col{
				Col: &planpb.ColRef{RelPos: 0, ColPos: 0, Name: "d"},
			},
		}
		yearExpr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "year"},
					Args: []*planpb.Expr{col},
				},
			},
		}
		eqExpr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "="},
					Args: []*planpb.Expr{
						yearExpr,
						{
							Expr: &planpb.Expr_P{
								P: &planpb.ParamRef{Pos: 0},
							},
						},
					},
				},
			},
		}
		notExpr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "not"},
					Args: []*planpb.Expr{eqExpr},
				},
			},
		}

		selectivity := estimateExprSelectivity(notExpr, builder, nil)

		require.True(t, isFinite(selectivity), "selectivity = %v", selectivity)
		require.GreaterOrEqual(t, selectivity, 0.0)
		require.LessOrEqual(t, selectivity, 1.0)
	})

	t.Run("join clamps invalid child selectivity before pow", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, &MockCompilerContext{ctx: context.Background()}, false, false)
		left := &planpb.Node{
			NodeType: planpb.Node_VALUE_SCAN,
			Stats: &planpb.Stats{
				Outcnt:      10,
				Cost:        10,
				Selectivity: -364,
				BlockNum:    1,
			},
		}
		right := &planpb.Node{
			NodeType: planpb.Node_VALUE_SCAN,
			Stats: &planpb.Stats{
				Outcnt:      10,
				Cost:        10,
				Selectivity: 0.5,
				BlockNum:    1,
			},
		}
		join := &planpb.Node{
			NodeType: planpb.Node_JOIN,
			JoinType: planpb.Node_INNER,
			Children: []int32{0, 1},
			Stats:    DefaultStats(),
		}
		builder.qry.Nodes = []*planpb.Node{left, right, join}

		ReCalcNodeStats(2, builder, false, false, false)

		require.True(t, isFinite(join.Stats.Selectivity), "selectivity = %v", join.Stats.Selectivity)
		require.GreaterOrEqual(t, join.Stats.Selectivity, 0.0)
		require.LessOrEqual(t, join.Stats.Selectivity, 1.0)
		require.True(t, isFinite(join.Stats.Outcnt), "outcnt = %v", join.Stats.Outcnt)
	})

	t.Run("anti join clamps invalid right selectivity for outcnt", func(t *testing.T) {
		builder := NewQueryBuilder(planpb.Query_SELECT, &MockCompilerContext{ctx: context.Background()}, false, false)
		left := &planpb.Node{
			NodeType: planpb.Node_VALUE_SCAN,
			Stats: &planpb.Stats{
				Outcnt:      100,
				Cost:        100,
				Selectivity: 0.5,
				BlockNum:    1,
			},
		}
		right := &planpb.Node{
			NodeType: planpb.Node_VALUE_SCAN,
			Stats: &planpb.Stats{
				Outcnt:      10,
				Cost:        10,
				Selectivity: math.Inf(1),
				BlockNum:    1,
			},
		}
		join := &planpb.Node{
			NodeType: planpb.Node_JOIN,
			JoinType: planpb.Node_ANTI,
			Children: []int32{0, 1},
			Stats:    DefaultStats(),
		}
		builder.qry.Nodes = []*planpb.Node{left, right, join}

		ReCalcNodeStats(2, builder, false, false, false)

		require.True(t, isFinite(join.Stats.Outcnt), "outcnt = %v", join.Stats.Outcnt)
		require.GreaterOrEqual(t, join.Stats.Outcnt, 0.0)
		require.True(t, isFinite(join.Stats.Selectivity), "selectivity = %v", join.Stats.Selectivity)
		require.GreaterOrEqual(t, join.Stats.Selectivity, 0.0)
		require.LessOrEqual(t, join.Stats.Selectivity, 1.0)
	})
}

func newStatsTestBuilderWithNDV(colName string, ndv float64) *QueryBuilder {
	statsCache := NewStatsCache()
	stats := NewStatsInfo()
	stats.TableCnt = 1000
	stats.NdvMap[colName] = ndv
	statsCache.Set(1, stats)
	ctx := &statsCacheCompilerContext{
		MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
		statsCache:          statsCache,
	}
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	builder.tag2Table[0] = &planpb.TableDef{
		TblId: 1,
		Cols: []*planpb.ColDef{
			{
				Name: colName,
				Typ:  planpb.Type{Id: int32(types.T_date)},
			},
		},
	}
	return builder
}

type statsCacheCompilerContext struct {
	*MockCompilerContext
	statsCache *StatsCache
}

func (ctx *statsCacheCompilerContext) GetStatsCache() *StatsCache {
	return ctx.statsCache
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func makeQueryWithScan(tableType string, rowsize float64, blockNum int32) *planpb.Query {
	n := &planpb.Node{
		NodeType: planpb.Node_TABLE_SCAN,
		TableDef: &planpb.TableDef{TableType: tableType},
		Stats: &planpb.Stats{
			Rowsize:  rowsize,
			BlockNum: blockNum,
		},
	}
	return &planpb.Query{
		Nodes: []*planpb.Node{n},
		Steps: []int32{0},
	}
}

func makeQueryWithScanStats(tableType string, rowsize float64, tableCnt float64, blockNum int32, nodes ...*planpb.Node) *planpb.Query {
	scan := &planpb.Node{
		NodeType: planpb.Node_TABLE_SCAN,
		TableDef: &planpb.TableDef{TableType: tableType},
		Stats: &planpb.Stats{
			Rowsize:  rowsize,
			TableCnt: tableCnt,
			BlockNum: blockNum,
		},
	}
	qryNodes := append([]*planpb.Node{scan}, nodes...)
	return &planpb.Query{
		Nodes: qryNodes,
		Steps: []int32{0},
	}
}

func makeLimitExprForStatsTest() *planpb.Expr {
	return &planpb.Expr{
		Expr: &planpb.Expr_Lit{
			Lit: &planpb.Literal{
				Value: &planpb.Literal_U64Val{U64Val: 10},
			},
		},
	}
}

func makeFunctionScanForStatsTest(funcName string, limit *planpb.Expr) *planpb.Node {
	param := &planpb.IndexReaderParam{Limit: limit}
	if funcName == ivfflatplan.IVFFLATSearchFuncName {
		param.OrigFuncName = "l2_distance"
	}
	return &planpb.Node{
		NodeType: planpb.Node_FUNCTION_SCAN,
		Stats:    &planpb.Stats{},
		TableDef: &planpb.TableDef{
			TableType: "func_table",
			TblFunc:   &planpb.TableFunction{Name: funcName},
		},
		IndexReaderParam: param,
		Children:         []int32{0},
	}
}

func makeShuffleJoinForStatsTest(exprBased bool) *planpb.Node {
	right := &planpb.Expr{
		Expr: &planpb.Expr_Col{
			Col: &planpb.ColRef{ColPos: 1},
		},
	}
	if exprBased {
		right = &planpb.Expr{
			Expr: &planpb.Expr_Lit{
				Lit: &planpb.Literal{Value: &planpb.Literal_U64Val{U64Val: 1}},
			},
		}
	}
	return &planpb.Node{
		NodeType: planpb.Node_JOIN,
		Stats: &planpb.Stats{
			HashmapStats: &planpb.HashMapStats{
				Shuffle:       true,
				ShuffleColIdx: 0,
			},
		},
		OnList: []*planpb.Expr{
			{
				Expr: &planpb.Expr_F{
					F: &planpb.Function{
						Args: []*planpb.Expr{
							{
								Expr: &planpb.Expr_Col{
									Col: &planpb.ColRef{ColPos: 0},
								},
							},
							right,
						},
					},
				},
			},
		},
	}
}

func makeIvfEntriesOrderByLimitParamForStatsTest() *planpb.IndexReaderParam {
	return &planpb.IndexReaderParam{
		OrderBy:      []*planpb.OrderBySpec{{Expr: &planpb.Expr{}}},
		Limit:        makeLimitExprForStatsTest(),
		OrigFuncName: "l2_distance",
	}
}

func TestGetExecType_VectorIndex_WideRows_OneCN(t *testing.T) {
	// rowsize just above threshold, blockNum between oneCN and multiCN thresholds
	q := makeQueryWithScan(catalog.SystemSI_IVFFLAT_TblType_Entries, float64(RowSizeThreshold+1), LargeBlockThresholdForOneCN+1)
	got := GetExecType(q, false, false)
	if got != ExecTypeAP_ONECN {
		t.Fatalf("expected ExecTypeAP_ONECN, got %v", got)
	}
}

func TestGetExecType_VectorIndex_WideRows_MultiCN(t *testing.T) {
	q := makeQueryWithScan(catalog.Hnsw_TblType_Storage, float64(RowSizeThreshold+1), LargeBlockThresholdForMultiCN+1)
	got := GetExecType(q, false, false)
	if got != ExecTypeAP_MULTICN {
		t.Fatalf("expected ExecTypeAP_MULTICN, got %v", got)
	}
}

func TestGetExecType_VectorIndex_WideRows_MultiCNCappedForDDL(t *testing.T) {
	q := makeQueryWithScan(catalog.Hnsw_TblType_Storage, float64(RowSizeThreshold+1), LargeBlockThresholdForMultiCN+1)
	got := GetExecType(q, true, false)
	require.Equal(t, ExecTypeAP_ONECN, got)
}

func TestGetExecType_NonVectorTable_NotForcedByRowsize(t *testing.T) {
	// Non-vector tables should not trigger rowsize shortcut; with small blockNum, expect TP
	q := makeQueryWithScan("normal_table", float64(RowSizeThreshold+10), LargeBlockThresholdForOneCN)
	got := GetExecType(q, false, false)
	if got != ExecTypeTP {
		t.Fatalf("expected ExecTypeTP for non-vector table, got %v", got)
	}
}

func TestGetExecType_IvfSearchEntries_InternalIndexReaderScanUsesMultiCNEvenWithTinyStats(t *testing.T) {
	q := makeQueryWithScanStats(
		catalog.SystemSI_IVFFLAT_TblType_Entries,
		1,
		1,
		1,
	)
	q.Nodes[0].IndexReaderParam = makeIvfEntriesOrderByLimitParamForStatsTest()

	got := GetExecType(q, false, false)

	require.Equal(t, ExecTypeAP_MULTICN, got)
}

func TestGetExecType_IvfSearchEntries_InternalIndexReaderScanDoesNotRequireStatsEstimate(t *testing.T) {
	q := makeQueryWithScanStats(
		catalog.SystemSI_IVFFLAT_TblType_Entries,
		0,
		0,
		1,
	)
	q.Nodes[0].IndexReaderParam = makeIvfEntriesOrderByLimitParamForStatsTest()

	got := GetExecType(q, false, false)

	require.Equal(t, ExecTypeAP_MULTICN, got)
}

func TestGetExecType_IvfSearchEntries_RowsizeShortcutDoesNotDowngradeMultiCN(t *testing.T) {
	q := makeQueryWithScanStats(
		catalog.SystemSI_IVFFLAT_TblType_Entries,
		float64(RowSizeThreshold+1),
		1,
		LargeBlockThresholdForOneCN+1,
	)
	q.Nodes[0].IndexReaderParam = makeIvfEntriesOrderByLimitParamForStatsTest()

	got := GetExecType(q, false, false)

	require.Equal(t, ExecTypeAP_MULTICN, got)
}

func TestGetExecType_IvfSearchEntries_InternalIndexReaderScanMultiCNCappedForDDL(t *testing.T) {
	q := makeQueryWithScanStats(
		catalog.SystemSI_IVFFLAT_TblType_Entries,
		1,
		1,
		1,
	)
	q.Nodes[0].IndexReaderParam = makeIvfEntriesOrderByLimitParamForStatsTest()

	got := GetExecType(q, true, false)

	require.Equal(t, ExecTypeAP_ONECN, got)
}

func TestGetExecType_IvfSearchFunctionScanUsesMultiCNEvenWithTinyStats(t *testing.T) {
	q := &planpb.Query{
		Nodes: []*planpb.Node{
			makeFunctionScanForStatsTest(ivfflatplan.IVFFLATSearchFuncName, makeLimitExprForStatsTest()),
		},
		Steps: []int32{0},
	}

	got := GetExecType(q, false, false)

	require.Equal(t, ExecTypeAP_MULTICN, got)
}

func TestGetExecType_IvfSearchFunctionScanMultiCNCappedForDDL(t *testing.T) {
	q := &planpb.Query{
		Nodes: []*planpb.Node{
			makeFunctionScanForStatsTest(ivfflatplan.IVFFLATSearchFuncName, makeLimitExprForStatsTest()),
		},
		Steps: []int32{0},
	}

	got := GetExecType(q, true, false)

	require.Equal(t, ExecTypeAP_ONECN, got)
}

func TestGetExecType_IvfSearchFunctionScanRespectsForceOneCN(t *testing.T) {
	q := &planpb.Query{
		Nodes: []*planpb.Node{
			makeFunctionScanForStatsTest(ivfflatplan.IVFFLATSearchFuncName, makeLimitExprForStatsTest()),
		},
		Steps: []int32{0},
	}
	q.Nodes[0].Stats.ForceOneCN = true

	got := GetExecType(q, false, false)

	require.Equal(t, ExecTypeAP_ONECN, got)
}

func TestGetExecType_IvfSearchFunctionScanWithNormalShuffleIsTraversalOrderIndependent(t *testing.T) {
	tests := []struct {
		name     string
		ivfFirst bool
	}{
		{name: "ivf before shuffle", ivfFirst: true},
		{name: "shuffle before ivf"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ivf := makeFunctionScanForStatsTest(ivfflatplan.IVFFLATSearchFuncName, makeLimitExprForStatsTest())
			shuffle := makeShuffleJoinForStatsTest(false)
			nodes := []*planpb.Node{shuffle, ivf}
			if tt.ivfFirst {
				nodes = []*planpb.Node{ivf, shuffle}
			}
			q := &planpb.Query{Nodes: nodes, Steps: []int32{0}}

			got := GetExecType(q, false, false)

			require.Equal(t, ExecTypeAP_MULTICN, got)
		})
	}
}

func TestGetExecType_IvfSearchFunctionScanWithShuffleKeepsHardOneCNBlockers(t *testing.T) {
	tests := []struct {
		name             string
		txnHaveDDL       bool
		exprBasedShuffle bool
		forceOneCN       bool
	}{
		{name: "transaction DDL or write restriction", txnHaveDDL: true},
		{name: "expression based shuffle", exprBasedShuffle: true},
		{name: "explicit ForceOneCN", forceOneCN: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ivf := makeFunctionScanForStatsTest(ivfflatplan.IVFFLATSearchFuncName, makeLimitExprForStatsTest())
			ivf.Stats.ForceOneCN = tt.forceOneCN
			q := &planpb.Query{
				Nodes: []*planpb.Node{ivf, makeShuffleJoinForStatsTest(tt.exprBasedShuffle)},
				Steps: []int32{0},
			}

			got := GetExecType(q, tt.txnHaveDDL, false)

			require.Equal(t, ExecTypeAP_ONECN, got)
		})
	}
}

func TestGetExecType_ForceOneCNPrecedesLargeStatsForEveryTraversalOrder(t *testing.T) {
	largeScan := func(forceOneCN bool) *planpb.Node {
		return &planpb.Node{
			NodeType: planpb.Node_TABLE_SCAN,
			TableDef: &planpb.TableDef{},
			Stats: &planpb.Stats{
				BlockNum:   int32(BlockThresholdForOneCN + 1),
				Cost:       float64(costThresholdForOneCN + 1),
				ForceOneCN: forceOneCN,
			},
		}
	}
	forcedIvf := func() *planpb.Node {
		n := makeFunctionScanForStatsTest(ivfflatplan.IVFFLATSearchFuncName, makeLimitExprForStatsTest())
		n.Stats.ForceOneCN = true
		return n
	}

	tests := []struct {
		name  string
		nodes []*planpb.Node
	}{
		{name: "large ordinary scan before forced IVF", nodes: []*planpb.Node{largeScan(false), forcedIvf()}},
		{name: "forced IVF before large ordinary scan", nodes: []*planpb.Node{forcedIvf(), largeScan(false)}},
		{name: "large forced IVF scan", nodes: []*planpb.Node{func() *planpb.Node {
			n := forcedIvf()
			n.Stats.BlockNum = int32(BlockThresholdForOneCN + 1)
			n.Stats.Cost = float64(costThresholdForOneCN + 1)
			return n
		}()}},
		{name: "large forced ordinary scan", nodes: []*planpb.Node{largeScan(true)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := GetExecType(&planpb.Query{Nodes: tt.nodes, Steps: []int32{0}}, false, false)
			require.Equal(t, ExecTypeAP_ONECN, got)
		})
	}
}

func TestGetExecType_ProductionIvfPlanShapeUsesMultiCNWithoutHint(t *testing.T) {
	baseScan := &planpb.Node{
		NodeType: planpb.Node_TABLE_SCAN,
		TableDef: &planpb.TableDef{},
		Stats: &planpb.Stats{
			BlockNum: 50,
			Cost:     400010,
		},
	}
	ivf := makeFunctionScanForStatsTest(ivfflatplan.IVFFLATSearchFuncName, makeLimitExprForStatsTest())
	ivf.Stats.Cost = 0
	join := makeShuffleJoinForStatsTest(false)
	join.Stats.BlockNum = 50
	join.Stats.Cost = 400010

	for _, nodes := range [][]*planpb.Node{
		{baseScan, ivf, join},
		{baseScan, join, ivf},
		{join, ivf, baseScan},
		{join, baseScan, ivf},
		{ivf, baseScan, join},
		{ivf, join, baseScan},
	} {
		got := GetExecType(&planpb.Query{Nodes: nodes, Steps: []int32{0}}, false, false)
		require.Equal(t, ExecTypeAP_MULTICN, got)
	}
}

func TestGetExecType_IvfSearchEntries_MultiCNCappedForExprBasedShuffle(t *testing.T) {
	q := makeQueryWithScanStats(
		catalog.SystemSI_IVFFLAT_TblType_Entries,
		1,
		1,
		1,
		&planpb.Node{
			NodeType: planpb.Node_JOIN,
			Stats: &planpb.Stats{
				HashmapStats: &planpb.HashMapStats{
					Shuffle:       true,
					ShuffleColIdx: 0,
				},
			},
			OnList: []*planpb.Expr{
				{
					Expr: &planpb.Expr_F{
						F: &planpb.Function{
							Args: []*planpb.Expr{
								{
									Expr: &planpb.Expr_Col{
										Col: &planpb.ColRef{ColPos: 0},
									},
								},
								{
									Expr: &planpb.Expr_Lit{
										Lit: &planpb.Literal{Value: &planpb.Literal_U64Val{U64Val: 1}},
									},
								},
							},
						},
					},
				},
			},
		},
	)
	q.Nodes[0].IndexReaderParam = makeIvfEntriesOrderByLimitParamForStatsTest()

	got := GetExecType(q, false, false)

	require.Equal(t, ExecTypeAP_ONECN, got)
}

func TestGetExecType_IvfSearchEntries_MultiCNCappedForDDLEvenWithManyBlocks(t *testing.T) {
	q := makeQueryWithScanStats(
		catalog.SystemSI_IVFFLAT_TblType_Entries,
		float64(RowSizeThreshold+1),
		500*1024,
		LargeBlockThresholdForMultiCN+1,
	)
	q.Nodes[0].IndexReaderParam = makeIvfEntriesOrderByLimitParamForStatsTest()

	got := GetExecType(q, true, false)

	require.Equal(t, ExecTypeAP_ONECN, got)
}

func TestGetExecType_IvfSearchEntries_InternalIndexReaderScanRequiresSearchShape(t *testing.T) {
	tests := []struct {
		name  string
		param *planpb.IndexReaderParam
	}{
		{
			name: "nil index reader param",
		},
		{
			name:  "limit only is not enough",
			param: &planpb.IndexReaderParam{Limit: makeLimitExprForStatsTest()},
		},
		{
			name:  "order only is not enough",
			param: &planpb.IndexReaderParam{OrderBy: []*planpb.OrderBySpec{{Expr: &planpb.Expr{}}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := makeQueryWithScanStats(
				catalog.SystemSI_IVFFLAT_TblType_Entries,
				1,
				1,
				1,
			)
			q.Nodes[0].IndexReaderParam = tt.param

			got := GetExecType(q, false, false)

			require.Equal(t, ExecTypeTP, got)
		})
	}
}

func TestGetExecType_IvfSearchEntries_FunctionScanDoesNotPromoteUnrelatedEntriesScan(t *testing.T) {
	searchNode := makeFunctionScanForStatsTest("generate_series", makeLimitExprForStatsTest())
	q := makeQueryWithScanStats(
		catalog.SystemSI_IVFFLAT_TblType_Entries,
		1,
		1,
		1,
		searchNode,
	)

	got := GetExecType(q, false, false)

	require.Equal(t, ExecTypeTP, got)
}

func TestGetExecType_IvfSearchMultiCN_DoesNotApplyToOtherTableTypes(t *testing.T) {
	q := makeQueryWithScanStats(
		catalog.Hnsw_TblType_Storage,
		1,
		1,
		1,
	)
	q.Nodes[0].IndexReaderParam = makeIvfEntriesOrderByLimitParamForStatsTest()

	got := GetExecType(q, false, false)

	require.Equal(t, ExecTypeTP, got)
}

func TestIsIvfSearchEntriesTableScan_UnhappyPaths(t *testing.T) {
	require.False(t, isIvfSearchEntriesTableScan(nil))
	require.False(t, isIvfSearchEntriesTableScan(&planpb.Node{NodeType: planpb.Node_VALUE_SCAN}))
	require.False(t, isIvfSearchEntriesTableScan(&planpb.Node{
		NodeType: planpb.Node_TABLE_SCAN,
		TableDef: &planpb.TableDef{TableType: catalog.Hnsw_TblType_Storage},
	}))
	require.True(t, isIvfSearchEntriesTableScan(&planpb.Node{
		NodeType: planpb.Node_TABLE_SCAN,
		TableDef: &planpb.TableDef{TableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
	}))
}

func TestIsIvfEntriesIndexReaderScan_UnhappyPaths(t *testing.T) {
	require.False(t, isIvfEntriesIndexReaderScan(&planpb.Node{}))
	require.False(t, isIvfEntriesIndexReaderScan(&planpb.Node{
		IndexReaderParam: &planpb.IndexReaderParam{Limit: makeLimitExprForStatsTest()},
	}))
	require.False(t, isIvfEntriesIndexReaderScan(&planpb.Node{
		IndexReaderParam: &planpb.IndexReaderParam{OrderBy: []*planpb.OrderBySpec{{Expr: &planpb.Expr{}}}},
	}))
	require.False(t, isIvfEntriesIndexReaderScan(&planpb.Node{
		IndexReaderParam: &planpb.IndexReaderParam{
			OrderBy: []*planpb.OrderBySpec{{Expr: &planpb.Expr{}}},
			Limit:   makeLimitExprForStatsTest(),
		},
	}))
	require.True(t, isIvfEntriesIndexReaderScan(&planpb.Node{
		IndexReaderParam: &planpb.IndexReaderParam{
			OrigFuncName: "l2_distance",
		},
	}))
}

func TestIsIvfSearchEntriesInternalScan(t *testing.T) {
	tests := []struct {
		name string
		node *planpb.Node
		want bool
	}{
		{
			name: "nil node",
		},
		{
			name: "wrong table type",
			node: &planpb.Node{
				NodeType: planpb.Node_TABLE_SCAN,
				TableDef: &planpb.TableDef{TableType: catalog.Hnsw_TblType_Storage},
				IndexReaderParam: &planpb.IndexReaderParam{
					OrderBy: []*planpb.OrderBySpec{{Expr: &planpb.Expr{}}},
					Limit:   makeLimitExprForStatsTest(),
				},
			},
		},
		{
			name: "not table scan",
			node: &planpb.Node{
				NodeType: planpb.Node_VALUE_SCAN,
				TableDef: &planpb.TableDef{TableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
				IndexReaderParam: &planpb.IndexReaderParam{
					OrderBy: []*planpb.OrderBySpec{{Expr: &planpb.Expr{}}},
					Limit:   makeLimitExprForStatsTest(),
				},
			},
		},
		{
			name: "limit only is not internal search",
			node: &planpb.Node{
				NodeType:         planpb.Node_TABLE_SCAN,
				TableDef:         &planpb.TableDef{TableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
				IndexReaderParam: &planpb.IndexReaderParam{Limit: makeLimitExprForStatsTest()},
			},
		},
		{
			name: "order by limit without ivf marker",
			node: &planpb.Node{
				NodeType: planpb.Node_TABLE_SCAN,
				TableDef: &planpb.TableDef{TableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
				IndexReaderParam: &planpb.IndexReaderParam{
					OrderBy: []*planpb.OrderBySpec{{Expr: &planpb.Expr{}}},
					Limit:   makeLimitExprForStatsTest(),
				},
			},
		},
		{
			name: "valid original distance function without limit",
			node: &planpb.Node{
				NodeType: planpb.Node_TABLE_SCAN,
				TableDef: &planpb.TableDef{TableType: catalog.SystemSI_IVFFLAT_TblType_Entries},
				IndexReaderParam: &planpb.IndexReaderParam{
					OrigFuncName: "l2_distance",
				},
			},
			want: true,
		},
		{
			name: "direct ivf search function without rewrite marker",
			node: func() *planpb.Node {
				n := makeFunctionScanForStatsTest(ivfflatplan.IVFFLATSearchFuncName, makeLimitExprForStatsTest())
				n.IndexReaderParam.OrigFuncName = ""
				return n
			}(),
		},
		{
			name: "valid ivf search function scan",
			node: makeFunctionScanForStatsTest(ivfflatplan.IVFFLATSearchFuncName, makeLimitExprForStatsTest()),
			want: true,
		},
		{
			name: "unrelated function scan",
			node: makeFunctionScanForStatsTest("generate_series", makeLimitExprForStatsTest()),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, IsIvfSearchEntriesInternalScan(tt.node))
		})
	}
}

func TestDeepCopyIndexReaderParamCopiesOrigFuncName(t *testing.T) {
	oldParam := &planpb.IndexReaderParam{
		OrigFuncName:   "l2_distance",
		Limit:          makeLimitExprForStatsTest(),
		PartitionCnCnt: 2,
		PartitionCnIdx: 1,
		DistRange: &planpb.DistRange{
			LowerBoundType: planpb.BoundType_EXCLUSIVE,
			LowerBound:     makeLimitExprForStatsTest(),
		},
	}

	got := DeepCopyIndexReaderParam(oldParam)

	require.NotSame(t, oldParam, got)
	require.Equal(t, oldParam.OrigFuncName, got.OrigFuncName)
	require.Equal(t, oldParam.PartitionCnCnt, got.PartitionCnCnt)
	require.Equal(t, oldParam.PartitionCnIdx, got.PartitionCnIdx)
	require.NotSame(t, oldParam.Limit, got.Limit)
	require.NotSame(t, oldParam.DistRange, got.DistRange)
}

// TestUpdateStatsInfo_Decimal64_NegativeValues tests that negative decimal64 values
// are correctly converted to float64 for statistics
func TestUpdateStatsInfo_Decimal64_NegativeValues(t *testing.T) {
	// Test case: DECIMAL(10, 2) with negative values
	// Example: -123.45 and 456.78
	scale := int32(2)

	// Create negative decimal: -123.45
	negativeValue, err := types.Decimal64FromFloat64(-123.45, 10, scale)
	require.NoError(t, err)

	// Create positive decimal: 456.78
	positiveValue, err := types.Decimal64FromFloat64(456.78, 10, scale)
	require.NoError(t, err)

	// Create zonemap with negative min and positive max
	zm := index2.NewZM(types.T_decimal64, scale)
	minBuf := types.EncodeDecimal64(&negativeValue)
	maxBuf := types.EncodeDecimal64(&positiveValue)
	index2.UpdateZM(zm, minBuf)
	index2.UpdateZM(zm, maxBuf)

	// Create table definition with decimal64 column
	tableDef := &planpb.TableDef{
		Name: "test_table",
		Cols: []*planpb.ColDef{
			{
				Name: "balance",
				Typ: planpb.Type{
					Id:    int32(types.T_decimal64),
					Scale: scale,
					Width: 10,
				},
			},
			{
				Name: catalog.Row_ID,
			},
		},
	}

	// Create TableStatsInfo
	info := &TableStatsInfo{
		ColumnZMs:     []index2.ZM{zm},
		DataTypes:     []types.Type{types.New(types.T_decimal64, 10, scale)},
		ColumnNDVs:    []float64{2},
		NullCnts:      []int64{0},
		ColumnSize:    []int64{8},
		ShuffleRanges: []*pb.ShuffleRange{nil},
	}

	// Create StatsInfo
	statsInfo := &pb.StatsInfo{
		MinValMap:       make(map[string]float64),
		MaxValMap:       make(map[string]float64),
		NdvMap:          make(map[string]float64),
		DataTypeMap:     make(map[string]uint64),
		NullCntMap:      make(map[string]uint64),
		SizeMap:         make(map[string]uint64),
		ShuffleRangeMap: make(map[string]*pb.ShuffleRange),
	}

	// Call UpdateStatsInfo
	UpdateStatsInfo(info, tableDef, statsInfo)

	// Verify results
	minVal := statsInfo.MinValMap["balance"]
	maxVal := statsInfo.MaxValMap["balance"]

	// The key assertion: min should be less than max
	require.Less(t, minVal, maxVal, "Min value should be less than max value")

	// Verify approximate values (allowing for floating point precision)
	require.InDelta(t, -123.45, minVal, 0.01, "Min value should be approximately -123.45")
	require.InDelta(t, 456.78, maxVal, 0.01, "Max value should be approximately 456.78")

	// Before the fix, minVal would have been a huge positive number like 18446744073514074000
	// This check ensures that didn't happen
	require.Greater(t, minVal, -1000.0, "Min value should not be an extremely large number")
	require.Less(t, minVal, 0.0, "Min value should be negative")
}

// TestUpdateStatsInfo_Decimal128_NegativeValues tests that negative decimal128 values
// are correctly converted with proper scale
func TestUpdateStatsInfo_Decimal128_NegativeValues(t *testing.T) {
	// Test case: DECIMAL(20, 4) with negative values
	scale := int32(4)

	// Create negative decimal: -9876543210.1234
	negativeValue, err := types.Decimal128FromFloat64(-9876543210.1234, 20, scale)
	require.NoError(t, err)

	// Create positive decimal: 1234567890.5678
	positiveValue, err := types.Decimal128FromFloat64(1234567890.5678, 20, scale)
	require.NoError(t, err)

	// Create zonemap
	zm := index2.NewZM(types.T_decimal128, scale)
	minBuf := types.EncodeDecimal128(&negativeValue)
	maxBuf := types.EncodeDecimal128(&positiveValue)
	index2.UpdateZM(zm, minBuf)
	index2.UpdateZM(zm, maxBuf)

	// Create table definition
	tableDef := &planpb.TableDef{
		Name: "test_table",
		Cols: []*planpb.ColDef{
			{
				Name: "amount",
				Typ: planpb.Type{
					Id:    int32(types.T_decimal128),
					Scale: scale,
					Width: 20,
				},
			},
			{
				Name: catalog.Row_ID,
			},
		},
	}

	// Create TableStatsInfo
	info := &TableStatsInfo{
		ColumnZMs:     []index2.ZM{zm},
		DataTypes:     []types.Type{types.New(types.T_decimal128, 20, scale)},
		ColumnNDVs:    []float64{2},
		NullCnts:      []int64{0},
		ColumnSize:    []int64{16},
		ShuffleRanges: []*pb.ShuffleRange{nil},
	}

	// Create StatsInfo
	statsInfo := &pb.StatsInfo{
		MinValMap:       make(map[string]float64),
		MaxValMap:       make(map[string]float64),
		NdvMap:          make(map[string]float64),
		DataTypeMap:     make(map[string]uint64),
		NullCntMap:      make(map[string]uint64),
		SizeMap:         make(map[string]uint64),
		ShuffleRangeMap: make(map[string]*pb.ShuffleRange),
	}

	// Call UpdateStatsInfo
	UpdateStatsInfo(info, tableDef, statsInfo)

	// Verify results
	minVal := statsInfo.MinValMap["amount"]
	maxVal := statsInfo.MaxValMap["amount"]

	// The key assertion: min should be less than max
	require.Less(t, minVal, maxVal, "Min value should be less than max value")

	// Verify approximate values
	require.InDelta(t, -9876543210.1234, minVal, 0.01, "Min value should be approximately -9876543210.1234")
	require.InDelta(t, 1234567890.5678, maxVal, 0.01, "Max value should be approximately 1234567890.5678")

	// Ensure min is negative and within reasonable range
	require.Less(t, minVal, 0.0, "Min value should be negative")
}

// TestUpdateStatsInfo_ShuffleRangeWrittenWhenZoneMapNotInited tests the fix for the bug where
// UpdateStatsInfo used to continue (skip the rest of the loop) when ColumnZMs[i].IsInited() was false,
// so that even when collect had populated info.ShuffleRanges[i], it was never written to s.ShuffleRangeMap.
// After the fix, we only skip decoding min/max from ZoneMap when not inited; we still run the ShuffleRange
// block and allow writing when canFill is true (relaxed so that !IsInited() does not block the write).
func TestUpdateStatsInfo_ShuffleRangeWrittenWhenZoneMapNotInited(t *testing.T) {
	// ZoneMap left not inited (no UpdateZM call) — simulates collect seeing objects where this column's ZM was never inited.
	zm := index2.NewZM(types.T_int64, 0)
	require.False(t, zm.IsInited(), "ZoneMap must be not inited to test this path")

	// ShuffleRange produced by collect (e.g. from NDV accumulation in later objects).
	sr := NewShuffleRange(false)
	sr.Update(1, 100000, 200000, 0)

	// TableCnt and NDV above thresholds so canFill can be true (ShuffleThreshHoldOfNDV = 50000).
	tableCnt := 200000.0
	colNDV := 60000.0

	tableDef := &planpb.TableDef{
		Name: "test_table",
		Cols: []*planpb.ColDef{
			{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64)}},
			{Name: catalog.Row_ID},
		},
	}

	info := &TableStatsInfo{
		ColumnZMs:     []index2.ZM{zm},
		DataTypes:     []types.Type{types.New(types.T_int64, 0, 0)},
		ColumnNDVs:    []float64{colNDV},
		NullCnts:      []int64{0},
		ColumnSize:    []int64{8},
		ShuffleRanges: []*pb.ShuffleRange{sr},
		TableRowCount: tableCnt,
	}

	s := &pb.StatsInfo{
		MinValMap:       make(map[string]float64),
		MaxValMap:       make(map[string]float64),
		NdvMap:          make(map[string]float64),
		DataTypeMap:     make(map[string]uint64),
		NullCntMap:      make(map[string]uint64),
		SizeMap:         make(map[string]uint64),
		ShuffleRangeMap: make(map[string]*pb.ShuffleRange),
	}

	UpdateStatsInfo(info, tableDef, s)

	// Before the fix: continue skipped the ShuffleRange block, so ShuffleRangeMap stayed empty.
	require.NotNil(t, s.ShuffleRangeMap["id"], "ShuffleRange must be written when ZoneMap is not inited but ShuffleRange is present and other canFill conditions are met")
	require.Nil(t, info.ShuffleRanges[0], "UpdateStatsInfo nils out info.ShuffleRanges after copying to s")
}

// TestUpdateStatsInfo_Decimal_DifferentScales tests decimal conversion with various scales
func TestUpdateStatsInfo_Decimal_DifferentScales(t *testing.T) {
	testCases := []struct {
		name     string
		scale    int32
		minFloat float64
		maxFloat float64
	}{
		{"scale_0", 0, -100.0, 200.0},
		{"scale_2", 2, -99.99, 199.99},
		{"scale_4", 4, -1234.5678, 5678.1234},
		{"scale_6", 6, -0.123456, 0.987654},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Create decimal values
			minDec, err := types.Decimal64FromFloat64(tc.minFloat, 18, tc.scale)
			require.NoError(t, err)

			maxDec, err := types.Decimal64FromFloat64(tc.maxFloat, 18, tc.scale)
			require.NoError(t, err)

			// Create zonemap
			zm := index2.NewZM(types.T_decimal64, tc.scale)
			minBuf := types.EncodeDecimal64(&minDec)
			maxBuf := types.EncodeDecimal64(&maxDec)
			index2.UpdateZM(zm, minBuf)
			index2.UpdateZM(zm, maxBuf)

			// Create table definition
			tableDef := &planpb.TableDef{
				Name: "test_table",
				Cols: []*planpb.ColDef{
					{
						Name: "value",
						Typ: planpb.Type{
							Id:    int32(types.T_decimal64),
							Scale: tc.scale,
							Width: 18,
						},
					},
					{
						Name: catalog.Row_ID,
					},
				},
			}

			// Create TableStatsInfo
			info := &TableStatsInfo{
				ColumnZMs:     []index2.ZM{zm},
				DataTypes:     []types.Type{types.New(types.T_decimal64, 18, tc.scale)},
				ColumnNDVs:    []float64{2},
				NullCnts:      []int64{0},
				ColumnSize:    []int64{8},
				ShuffleRanges: []*pb.ShuffleRange{nil},
			}

			// Create StatsInfo
			statsInfo := &pb.StatsInfo{
				MinValMap:       make(map[string]float64),
				MaxValMap:       make(map[string]float64),
				NdvMap:          make(map[string]float64),
				DataTypeMap:     make(map[string]uint64),
				NullCntMap:      make(map[string]uint64),
				SizeMap:         make(map[string]uint64),
				ShuffleRangeMap: make(map[string]*pb.ShuffleRange),
			}

			// Call UpdateStatsInfo
			UpdateStatsInfo(info, tableDef, statsInfo)

			// Verify results
			minVal := statsInfo.MinValMap["value"]
			maxVal := statsInfo.MaxValMap["value"]

			require.Less(t, minVal, maxVal, "Min value should be less than max value")
			require.InDelta(t, tc.minFloat, minVal, 0.01, "Min value mismatch")
			require.InDelta(t, tc.maxFloat, maxVal, 0.01, "Max value mismatch")
		})
	}
}

// TestCalcNodeDOP_DistinctAggregation tests that distinct aggregation nodes
// are correctly set to Dop=1 and ForceOneCN=true
func TestCalcNodeDOP_DistinctAggregation(t *testing.T) {
	// Create a plan with an AGG node containing SUM(DISTINCT ...)
	// Use a variable to avoid constant overflow when combining SUM with Distinct flag
	countVal := uint64(function.EncodeOverloadID(function.SUM, 0))
	distinctVal := uint64(function.Distinct)
	countWithDistinct := int64(countVal | distinctVal)
	p := &planpb.Plan{
		Plan: &planpb.Plan_Query{
			Query: &planpb.Query{
				Nodes: []*planpb.Node{
					// Child node (scan)
					{
						NodeId:   0,
						NodeType: planpb.Node_TABLE_SCAN,
						Stats:    DefaultStats(),
					},
					// AGG node with SUM(DISTINCT ...)
					{
						NodeId:   1,
						NodeType: planpb.Node_AGG,
						Children: []int32{0},
						Stats:    DefaultStats(),
						AggList: []*planpb.Expr{
							{
								Expr: &planpb.Expr_F{
									F: &planpb.Function{
										Func: &planpb.ObjectRef{
											// SUM with Distinct flag: use uint64 to avoid overflow, then convert to int64
											// Similar to having_binder.go:144, we need to convert to uint64 first
											Obj:     countWithDistinct,
											ObjName: "count",
										},
										Args: []*planpb.Expr{
											{
												Typ: planpb.Type{Id: int32(types.T_int64)},
												Expr: &planpb.Expr_Col{
													Col: &planpb.ColRef{ColPos: 0},
												},
											},
										},
									},
								},
							},
						},
					},
				},
				Steps: []int32{1},
			},
		},
		IsPrepare: false,
	}

	// Call CalcNodeDOP with multiple CPUs
	ncpu := int32(8)
	lencn := 2
	CalcNodeDOP(p, 1, ncpu, lencn)

	// Verify that the AGG node has Dop=1 and ForceOneCN=true
	aggNode := p.GetQuery().Nodes[1]
	require.NotNil(t, aggNode.Stats, "AGG node should have Stats")
	require.Equal(t, int32(1), aggNode.Stats.Dop, "Distinct aggregation should have Dop=1")
	require.True(t, aggNode.Stats.ForceOneCN, "Distinct aggregation should have ForceOneCN=true")

	// Verify that child node also has Dop=1 (recursively set)
	childNode := p.GetQuery().Nodes[0]
	require.NotNil(t, childNode.Stats, "Child node should have Stats")
	require.Equal(t, int32(1), childNode.Stats.Dop, "Child node should have Dop=1 (recursively set)")
}

// TestCalcNodeDOP_NonDistinctAggregation tests that non-distinct aggregation nodes
// are not affected by the distinct aggregation logic
func TestCalcNodeDOP_NonDistinctAggregation(t *testing.T) {
	// Create a plan with an AGG node containing COUNT (without DISTINCT)
	p := &planpb.Plan{
		Plan: &planpb.Plan_Query{
			Query: &planpb.Query{
				Nodes: []*planpb.Node{
					// Child node (scan)
					{
						NodeId:   0,
						NodeType: planpb.Node_TABLE_SCAN,
						Stats:    DefaultStats(),
					},
					// AGG node with COUNT (no DISTINCT)
					{
						NodeId:   1,
						NodeType: planpb.Node_AGG,
						Children: []int32{0},
						Stats:    DefaultStats(),
						AggList: []*planpb.Expr{
							{
								Expr: &planpb.Expr_F{
									F: &planpb.Function{
										Func: &planpb.ObjectRef{
											Obj:     int64(function.COUNT), // COUNT without Distinct flag
											ObjName: "count",
										},
										Args: []*planpb.Expr{
											{
												Typ: planpb.Type{Id: int32(types.T_int64)},
												Expr: &planpb.Expr_Col{
													Col: &planpb.ColRef{ColPos: 0},
												},
											},
										},
									},
								},
							},
						},
					},
				},
				Steps: []int32{1},
			},
		},
		IsPrepare: false,
	}

	// Call CalcNodeDOP with multiple CPUs
	ncpu := int32(8)
	lencn := 2
	CalcNodeDOP(p, 1, ncpu, lencn)

	// Verify that the AGG node does NOT have ForceOneCN=true
	aggNode := p.GetQuery().Nodes[1]
	require.NotNil(t, aggNode.Stats, "AGG node should have Stats")
	require.False(t, aggNode.Stats.ForceOneCN, "Non-distinct aggregation should NOT have ForceOneCN=true")
	// Dop should be calculated normally (not forced to 1)
	require.Greater(t, aggNode.Stats.Dop, int32(0), "Non-distinct aggregation should have Dop > 0")
}

// TestCalcNodeDOP_DistinctAggregationWithNilStats tests that distinct aggregation
// nodes with nil Stats are handled correctly
func TestCalcNodeDOP_DistinctAggregationWithNilStats(t *testing.T) {
	// Create a plan with an AGG node containing SUM(DISTINCT ...) but no Stats
	// Use a variable to avoid constant overflow when combining SUM with Distinct flag
	countVal := uint64(function.EncodeOverloadID(function.SUM, 0))
	distinctVal := uint64(function.Distinct)
	countWithDistinct := int64(countVal | distinctVal)
	p := &planpb.Plan{
		Plan: &planpb.Plan_Query{
			Query: &planpb.Query{
				Nodes: []*planpb.Node{
					// Child node (scan)
					{
						NodeId:   0,
						NodeType: planpb.Node_TABLE_SCAN,
						Stats:    DefaultStats(),
					},
					// AGG node with SUM(DISTINCT ...) but nil Stats
					{
						NodeId:   1,
						NodeType: planpb.Node_AGG,
						Children: []int32{0},
						Stats:    nil, // nil Stats
						AggList: []*planpb.Expr{
							{
								Expr: &planpb.Expr_F{
									F: &planpb.Function{
										Func: &planpb.ObjectRef{
											// SUM with Distinct flag: use uint64 to avoid overflow, then convert to int64
											// Similar to having_binder.go:144, we need to convert to uint64 first
											Obj:     countWithDistinct,
											ObjName: "count",
										},
										Args: []*planpb.Expr{
											{
												Typ: planpb.Type{Id: int32(types.T_int64)},
												Expr: &planpb.Expr_Col{
													Col: &planpb.ColRef{ColPos: 0},
												},
											},
										},
									},
								},
							},
						},
					},
				},
				Steps: []int32{1},
			},
		},
		IsPrepare: false,
	}

	// Call CalcNodeDOP
	ncpu := int32(8)
	lencn := 2
	CalcNodeDOP(p, 1, ncpu, lencn)

	// Verify that Stats was created and set correctly
	aggNode := p.GetQuery().Nodes[1]
	require.NotNil(t, aggNode.Stats, "Stats should be created for distinct aggregation")
	require.Equal(t, int32(1), aggNode.Stats.Dop, "Distinct aggregation should have Dop=1")
	require.True(t, aggNode.Stats.ForceOneCN, "Distinct aggregation should have ForceOneCN=true")
}

func TestGetExprNdv(t *testing.T) {
	ctx := context.Background()
	mockCtx := &MockCompilerContext{ctx: ctx}
	builder := NewQueryBuilder(planpb.Query_SELECT, mockCtx, false, false)

	// Setup test table with stats
	builder.qry.Nodes = append(builder.qry.Nodes, &planpb.Node{
		NodeType: planpb.Node_TABLE_SCAN,
		Stats: &planpb.Stats{
			TableCnt: 1000,
		},
	})

	// Mock column stats
	colRef := &planpb.ColRef{
		RelPos: 0,
		ColPos: 0,
		Name:   "test_col",
	}
	builder.tag2Table = make(map[int32]*TableDef)
	builder.tag2Table[0] = &TableDef{
		Name: "test_table",
		Cols: []*ColDef{
			{
				Name: "test_col",
				Typ:  planpb.Type{Id: int32(types.T_int64)},
			},
		},
	}

	t.Run("year function", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "year"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		// year divides by 365, so result can be negative if col ndv is -1
		require.NotEqual(t, 0.0, ndv)
	})

	t.Run("substring function", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "substring"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		require.LessOrEqual(t, ndv, 25.0)
	})

	t.Run("mod with i64 literal", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "%"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
						{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: 10}}}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		// Unknown NDV should remain unknown
		require.Equal(t, -1.0, ndv)
	})

	t.Run("mod with i32 literal", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "mod"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
						{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_I32Val{I32Val: 5}}}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		require.Equal(t, -1.0, ndv)
	})

	t.Run("mod with i16 literal", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "%"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
						{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_I16Val{I16Val: 3}}}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		require.Equal(t, -1.0, ndv)
	})

	t.Run("mod with i8 literal", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "%"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
						{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_I8Val{I8Val: 2}}}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		require.Equal(t, -1.0, ndv)
	})

	t.Run("mod with u64 literal", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "%"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
						{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_U64Val{U64Val: 100}}}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		require.Equal(t, -1.0, ndv)
	})

	t.Run("mod with u32 literal", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "%"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
						{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_U32Val{U32Val: 50}}}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		require.Equal(t, -1.0, ndv)
	})

	t.Run("mod with u16 literal", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "%"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
						{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_U16Val{U16Val: 20}}}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		require.Equal(t, -1.0, ndv)
	})

	t.Run("mod with u8 literal", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "%"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
						{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_U8Val{U8Val: 7}}}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		require.Equal(t, -1.0, ndv)
	})

	t.Run("mod with negative literal", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "%"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
						{Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: -5}}}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		// Negative modValue falls back to column NDV
		require.Equal(t, -1.0, ndv)
	})

	t.Run("mod with non-literal", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "%"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
						{Expr: &planpb.Expr_Col{Col: colRef}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		// Non-literal falls back to column NDV
		require.Equal(t, -1.0, ndv)
	})

	t.Run("mod with single arg", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "%"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		// Single arg falls back to column NDV
		require.Equal(t, -1.0, ndv)
	})

	t.Run("default function", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "abs"},
					Args: []*planpb.Expr{
						{Expr: &planpb.Expr_Col{Col: colRef}},
					},
				},
			},
		}
		ndv := getExprNdv(expr, builder)
		// Default function returns column NDV
		require.Equal(t, -1.0, ndv)
	})

	t.Run("zero-argument function", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_F{
				F: &planpb.Function{
					Func: &planpb.ObjectRef{ObjName: "rand"},
				},
			},
		}
		require.Equal(t, -1.0, getExprNdv(expr, builder))
	})

	t.Run("column reference", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_Col{Col: colRef},
		}
		ndv := getExprNdv(expr, builder)
		require.True(t, ndv > 0 || ndv == -1)
	})

	t.Run("unsupported expr type", func(t *testing.T) {
		expr := &planpb.Expr{
			Expr: &planpb.Expr_Lit{
				Lit: &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: 42}},
			},
		}
		ndv := getExprNdv(expr, builder)
		require.Equal(t, -1.0, ndv)
	})
}

// compareStats must be a valid strict weak ordering (transitive + antisymmetric)
// so it is safe to use with slices.SortFunc. See issue #25702.
func TestCompareStatsIsStrictWeakOrdering(t *testing.T) {
	// The review counter-example that broke the old sliding-window comparator:
	// A~B and B~C (within 0.01) but A and C fall in different buckets. With the
	// 0.01-grid bucketing there is no cycle.
	a := &Stats{Selectivity: 0.000, Outcnt: 3}
	b := &Stats{Selectivity: 0.009, Outcnt: 2}
	c := &Stats{Selectivity: 0.018, Outcnt: 1}
	// a and b share selectivity bucket 0 -> compare outcnt (3 vs 2) -> b before a.
	require.True(t, compareStats(b, a) < 0)
	require.True(t, compareStats(a, b) > 0)
	require.True(t, compareStats(b, c) < 0) // bucket 0 < bucket 1
	require.True(t, compareStats(a, c) < 0) // bucket 0 < bucket 1
	// consistent order b < a < c (the old comparator produced a b<a<c<b cycle).

	// antisymmetry + transitivity over a grid of selectivity/outcnt values.
	var xs []*Stats
	for _, s := range []float64{-0.01, 0, 0.004, 0.009, 0.01, 0.015, 0.02, 0.099, 0.1, 0.5, 1.0} {
		for _, o := range []float64{0, 1, 2, 100} {
			xs = append(xs, &Stats{Selectivity: s, Outcnt: o})
		}
	}
	lt := func(x, y *Stats) bool { return compareStats(x, y) < 0 }
	for _, x := range xs {
		for _, y := range xs {
			// antisymmetry: not (x<y and y<x)
			require.False(t, lt(x, y) && lt(y, x))
			for _, z := range xs {
				// transitivity: x<y and y<z => x<z
				if lt(x, y) && lt(y, z) {
					require.True(t, lt(x, z), "transitivity: %+v < %+v < %+v", x, y, z)
				}
			}
		}
	}
}

func TestCalcNodeDOPMergeableCountDistinct(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		t.Run(fmt.Sprint("non-count=", mixed), func(t *testing.T) {
			distinct := func(id int32) *planpb.Expr {
				return &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{Obj: int64(uint64(function.EncodeOverloadID(id, 0)) | function.Distinct)}}}}
			}
			scan := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, Stats: DefaultStats()}
			agg := &planpb.Node{NodeType: planpb.Node_AGG, Children: []int32{0}, Stats: DefaultStats(), AggList: []*planpb.Expr{distinct(function.COUNT)}}
			agg.Stats.HashmapStats = &planpb.HashMapStats{Shuffle: true}
			if mixed {
				agg.AggList = append(agg.AggList, distinct(function.SUM))
			}
			p := &planpb.Plan{Plan: &planpb.Plan_Query{Query: &planpb.Query{Nodes: []*planpb.Node{scan, agg}, Steps: []int32{1}}}}
			CalcNodeDOP(p, 1, 4, 2)
			if mixed {
				require.True(t, agg.Stats.ForceOneCN)
				require.Equal(t, int32(1), agg.Stats.Dop)
			} else {
				require.False(t, agg.Stats.ForceOneCN)
				require.Greater(t, agg.Stats.Dop, int32(1))
			}
			agg.Stats = nil
			CalcNodeDOP(p, 1, 4, 2)
			require.NotNil(t, agg.Stats)
		})
	}
}

type fixedStatsCompilerContext struct {
	*statsCacheCompilerContext
}

func (ctx *fixedStatsCompilerContext) Stats(
	obj *planpb.ObjectRef,
	_ *planpb.Snapshot,
) (*pb.StatsInfo, error) {
	wrapper := ctx.statsCache.Get(uint64(obj.Obj))
	return wrapper.GetStats(), nil
}

func TestEstimateAndSelectivityNormalizesSameColumnRanges(t *testing.T) {
	statsCache := NewStatsCache()
	stats := NewStatsInfo()
	stats.TableCnt = 300_000
	stats.DataTypeMap["price"] = uint64(types.T_decimal64)
	stats.MinValMap["price"] = 0.09
	stats.MaxValMap["price"] = 99.99
	stats.DataTypeMap["other"] = uint64(types.T_decimal64)
	stats.MinValMap["other"] = 0.09
	stats.MaxValMap["other"] = 99.99
	statsCache.Set(1, stats)
	ctx := &statsCacheCompilerContext{
		MockCompilerContext: &MockCompilerContext{ctx: context.Background()},
		statsCache:          statsCache,
	}
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	builder.tag2Table[0] = &planpb.TableDef{
		TblId: 1,
		Cols: []*planpb.ColDef{
			{Name: "price", Typ: planpb.Type{Id: int32(types.T_decimal64), Scale: 2}},
			{Name: "other", Typ: planpb.Type{Id: int32(types.T_decimal64), Scale: 2}},
		},
	}

	decimalRange := func(column int32, name string, value int64) *planpb.Expr {
		columnExpr := &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_decimal64), Scale: 2},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
				RelPos: 0, ColPos: column, Name: builder.tag2Table[0].Cols[column].Name,
			}},
		}
		literalExpr := &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_decimal64), Scale: 2},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{
				Value: &planpb.Literal_Decimal64Val{Decimal64Val: &planpb.Decimal64{A: value}},
			}},
		}
		bound, err := BindFuncExprImplByPlanExpr(context.Background(), name, []*planpb.Expr{columnExpr, literalExpr})
		require.NoError(t, err)
		return bound
	}
	and := func(left, right *planpb.Expr) *planpb.Expr {
		return &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_bool)},
			Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "and"},
				Args: []*planpb.Expr{left, right},
			}},
		}
	}

	// The four predicates represent one interval, [36, 45]. Their estimate
	// must not shrink merely because equivalent, weaker bounds are repeated.
	overlapping := and(
		decimalRange(0, ">=", 3600),
		and(decimalRange(0, ">=", 3500), and(
			decimalRange(0, "<=", 4500), decimalRange(0, "<=", 5000))),
	)
	wantInterval := (45.0 - 36.0 + 1) / (99.99 - 0.09)
	require.InDelta(t, wantInterval, estimateExprSelectivity(overlapping, builder, stats), 1e-12)

	strongerLowerBound := and(decimalRange(0, ">=", 3500), decimalRange(0, ">=", 3600))
	wantLowerBound := (99.99 - 36.0 + 1) / (99.99 - 0.09)
	require.InDelta(t, wantLowerBound, estimateExprSelectivity(strongerLowerBound, builder, stats), 1e-12)

	contradictory := and(decimalRange(0, ">=", 5000), decimalRange(0, "<=", 4500))
	require.InDelta(t, 0.00000001, estimateExprSelectivity(contradictory, builder, stats), 1e-15)
	exclusivePoint := and(decimalRange(0, ">", 4500), decimalRange(0, "<=", 4500))
	require.InDelta(t, 0.00000001, estimateExprSelectivity(exclusivePoint, builder, stats), 1e-15)
	inclusivePoint := and(decimalRange(0, ">=", 4500), decimalRange(0, "<=", 4500))
	require.Greater(t, estimateExprSelectivity(inclusivePoint, builder, stats), 0.00000001)

	// Predicates on different columns remain independent.
	independent := and(decimalRange(0, ">=", 3600), decimalRange(1, "<=", 4500))
	wantIndependent := andSelectivity(
		(99.99-36.0+1)/(99.99-0.09),
		(45.0-0.09+1)/(99.99-0.09),
	)
	require.InDelta(t, wantIndependent, estimateExprSelectivity(independent, builder, stats), 1e-12)

	// Moving an out-of-domain endpoint to the observed boundary must preserve
	// the fact that the boundary value satisfies the original predicate.
	stats.MinValMap["price"] = 10
	stats.MaxValMap["price"] = 10
	redundantLowerBounds := and(decimalRange(0, ">", 100), decimalRange(0, ">", 200))
	require.Equal(t, 1.0, estimateExprSelectivity(redundantLowerBounds, builder, stats))
	redundantUpperBounds := and(decimalRange(0, "<", 2000), decimalRange(0, "<", 3000))
	require.Equal(t, 1.0, estimateExprSelectivity(redundantUpperBounds, builder, stats))
	// At this magnitude the statistics distinguish adjacent DECIMAL(18,2)
	// values, so an exclusive bound at the observed maximum still proves emptiness.
	exclusiveMaximum := and(decimalRange(0, ">", 1000), decimalRange(0, "<=", 1001))
	require.Equal(t, 1e-8, estimateExprSelectivity(exclusiveMaximum, builder, stats))

	// The decimal literals and both statistics endpoints round to one float64.
	const lower int64 = 900000000000000000
	stats.MinValMap["price"] = types.Decimal64ToFloat64(types.Decimal64(lower+1), 2)
	stats.MaxValMap["price"] = types.Decimal64ToFloat64(types.Decimal64(lower+50), 2)
	for _, tc := range []struct {
		name             string
		lowerOp, upperOp string
		lower, upper     int64
		want             float64
	}{
		{"covering open range", ">", "<", lower, lower + 51, 1},
		{"reversed closed range", ">=", "<=", lower + 51, lower, 1e-8},
		{"exclusive point", ">", "<=", lower, lower, 1e-8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lowerBound := decimalRange(0, tc.lowerOp, tc.lower)
			upperBound := decimalRange(0, tc.upperOp, tc.upper)
			require.Equal(t, tc.want, estimateExprSelectivity(and(lowerBound, upperBound), builder, stats))

			var open uint8
			if tc.lowerOp == ">" {
				open |= 1
			}
			if tc.upperOp == "<" {
				open |= 2
			}
			rangeExpr := &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: &planpb.ObjectRef{ObjName: "in_range"},
				Args: []*planpb.Expr{lowerBound.GetF().Args[0], lowerBound.GetF().Args[1],
					upperBound.GetF().Args[1], MakePlan2Uint8ConstExprWithType(open)},
			}}}
			require.Equal(t, tc.want, calcSelectivityByMinMaxForDecimal("in_range",
				stats.MinValMap["price"], stats.MaxValMap["price"], rangeExpr))
			require.Equal(t, tc.want, rangeScanBoundSelectivity(rangeExpr.GetF(), stats, "price", tc.want))
		})
	}
	// A stricter bound in the same float bucket can still make the group empty.
	stricter := and(decimalRange(0, ">=", lower), and(decimalRange(0, ">=", lower+52), decimalRange(0, "<=", lower+51)))
	require.Equal(t, 1e-8, estimateExprSelectivity(stricter, builder, stats))
}

func TestEstimateIntervalSelectivityPreservesClippedBoundaryMembership(t *testing.T) {
	const emptySelectivity = 0.00000001
	tests := []struct {
		name                     string
		lower, upper             float64
		hasLower, lowerInclusive bool
		hasUpper, upperInclusive bool
		want                     float64
	}{
		{
			name:  "exclusive lower below singleton domain",
			lower: 1, hasLower: true,
			want: 1,
		},
		{
			name:  "exclusive upper above singleton domain",
			upper: 20, hasUpper: true,
			want: 1,
		},
		{
			name:  "exclusive bounds outside singleton domain",
			lower: 1, hasLower: true,
			upper: 20, hasUpper: true,
			want: 1,
		},
		{
			name:  "exclusive lower at singleton boundary",
			lower: 10, hasLower: true,
			want: emptySelectivity,
		},
		{
			name:  "exclusive upper at singleton boundary",
			upper: 10, hasUpper: true,
			want: emptySelectivity,
		},
		{
			name:  "inclusive singleton",
			lower: 10, hasLower: true, lowerInclusive: true,
			upper: 10, hasUpper: true, upperInclusive: true,
			want: 1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := estimateIntervalSelectivity(
				10, 10,
				test.lower, test.hasLower, test.lowerInclusive,
				test.upper, test.hasUpper, test.upperInclusive,
			)
			require.Equal(t, test.want, got)
		})
	}
}

func TestBoundFilterListNormalizesSameColumnRanges(t *testing.T) {
	mock := NewMockCompilerContext(false)
	part := mock.tables["part"]
	require.NotNil(t, part)
	part.TblId = 42002
	statsCache := NewStatsCache()
	stats := NewStatsInfo()
	stats.TableName = "part"
	stats.TableCnt = 200_000
	stats.DataTypeMap["p_retailprice"] = uint64(types.T_decimal64)
	stats.MinValMap["p_retailprice"] = 0.09
	stats.MaxValMap["p_retailprice"] = 99.99
	mock.objects["part"].Obj = int64(part.TblId)
	statsCache.Set(part.TblId, stats)
	ctx := &fixedStatsCompilerContext{statsCacheCompilerContext: &statsCacheCompilerContext{
		MockCompilerContext: mock, statsCache: statsCache,
	}}

	stmts, err := mysql.Parse(ctx.GetContext(), `
		select p_partkey from part
		where p_retailprice >= 36.00 and p_retailprice >= 35.00
		  and p_retailprice <= 45.00 and p_retailprice <= 50.00`, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	defer stmts[0].Free()
	built, err := BuildPlan(ctx, stmts[0], false)
	require.NoError(t, err)

	var scan *planpb.Node
	for _, node := range built.GetQuery().Nodes {
		if node.NodeType == planpb.Node_TABLE_SCAN && node.TableDef.Name == "part" {
			scan = node
			break
		}
	}
	require.NotNil(t, scan)
	require.InDelta(t, (45.0-36.0+1)/(99.99-0.09), scan.Stats.Selectivity, 1e-12)
}

func TestSemiJoinKeepsSharedProducerOffProbeSide(t *testing.T) {
	// Step 1 reads step 0. If the probe also reads 0, waiting for a
	// hash table built from step 1 can stall their common producer.
	typ := Type{Id: int32(types.T_int64)}
	equal, err := BindFuncExprImplByPlanExpr(context.Background(), "=", []*Expr{
		GetColExpr(typ, 10, 0), GetColExpr(typ, 20, 0),
	})
	require.NoError(t, err)
	q := &Query{Steps: []int32{0, 2, 3}, Nodes: []*Node{
		{NodeType: planpb.Node_SINK},
		{NodeType: planpb.Node_SINK_SCAN, SourceStep: []int32{0}},
		{NodeType: planpb.Node_SINK, Children: []int32{1}},
		{NodeType: planpb.Node_SINK},
		{NodeType: planpb.Node_SINK_SCAN, BindingTags: []int32{10}, SourceStep: []int32{1}, Stats: &Stats{Outcnt: 1}},
		{NodeType: planpb.Node_SINK_SCAN, BindingTags: []int32{20}, SourceStep: []int32{2}, Stats: &Stats{Outcnt: 1000}},
		{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_SEMI, Children: []int32{4, 5}, OnList: []*Expr{equal}},
	}}
	builder := &QueryBuilder{qry: q}
	builder.determineBuildAndProbeSide(6, false)
	require.True(t, q.Nodes[6].IsRightJoin, "independent streams should still use the smaller build")
	q.Nodes[5].SourceStep[0] = 0
	builder.determineBuildAndProbeSide(6, false)
	require.False(t, q.Nodes[6].IsRightJoin)
}
