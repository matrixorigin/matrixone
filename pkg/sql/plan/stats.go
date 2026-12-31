// Copyright 2022 Matrix Origin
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
	"bytes"
	"cmp"
	"context"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const blockThresholdForTpQuery = 32
const BlockThresholdForOneCN = 512
const costThresholdForOneCN = 160000
const costThresholdForTpQuery = 240000
const highNDVcolumnThreshHold = 0.95
const statsCacheInitSize = 128
const statsCacheMaxSize = 8192
const defaultTableCount = 1000.0

// StatsInfoUsable reports whether a statistics object contains a real table
// cardinality observation. Persisted-object statistics use
// AccurateObjectNumber; an explicit table-wide scan can also observe committed
// rows before the first object is flushed. A successfully completed observation
// carries TableName, which distinguishes an exact empty table from an
// uninitialized zero-valued StatsInfo.
func StatsInfoUsable(stats *pb.StatsInfo) bool {
	if stats == nil || math.IsNaN(stats.TableCnt) || math.IsInf(stats.TableCnt, 0) || stats.TableCnt < 0 {
		return false
	}
	return stats.AccurateObjectNumber > 0 || stats.TableCnt > 0 || stats.TableName != ""
}

// StatsInfoUsableForCache requires a completed published observation. Transient
// row bounds remain useful to the planner but must be refreshed for admission.
func StatsInfoUsableForCache(stats *pb.StatsInfo) bool {
	return StatsInfoUsable(stats) && stats.TableName != ""
}

// StatsCacheEligible excludes workspace writes and historical snapshots from
// the ordinary table-ID fast cache.
func StatsCacheEligible(proc *process.Process, snapshot *plan.Snapshot) bool {
	if IsSnapshotValid(snapshot) {
		return false
	}
	if proc != nil && proc.GetTxnOperator() != nil {
		if ws := proc.GetTxnOperator().GetWorkspace(); ws != nil {
			return ws.Readonly()
		}
	}
	return true
}

func estimatedBlocks(blocks float64) int32 {
	if blocks >= float64(math.MaxInt32-1) || math.IsInf(blocks, 1) {
		return math.MaxInt32
	}
	return int32(blocks) + 1
}

func statsForTableDef(
	ctx CompilerContext,
	obj *plan.ObjectRef,
	tableDef *plan.TableDef,
	snapshot *plan.Snapshot,
) (*pb.StatsInfo, error) {
	if versioned, ok := ctx.(TableDefStatsCompilerContext); ok {
		return versioned.StatsWithTableDef(obj, tableDef, snapshot)
	}
	return ctx.Stats(obj, snapshot)
}

// RowSizeThreshold Regardless of the table,
// the minimum row size is 100.
// However, due to inaccurate statistical information,
// the RowSizeThreshold is tentatively set at 128,
// and it is only used for tables with vector indexes
const RowSizeThreshold = 128
const LargeBlockThresholdForOneCN = 4
const LargeBlockThresholdForMultiCN = 32

// for test
var ForceScanOnMultiCN atomic.Bool

func finiteOr(value float64, fallback float64) float64 {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return fallback
	}
	return value
}

func safeRatio(numerator float64, denominator float64, fallback float64) float64 {
	if denominator == 0 || math.IsNaN(denominator) || math.IsInf(denominator, 0) {
		return fallback
	}
	return finiteOr(numerator/denominator, fallback)
}

func clampSelectivity(value float64, fallback float64) float64 {
	value = finiteOr(value, fallback)
	if value < 0 {
		return 0
	}
	if value > 1 {
		return 1
	}
	return value
}

func safeSelectivityRatio(numerator float64, denominator float64) float64 {
	return clampSelectivity(safeRatio(numerator, denominator, 1), 1)
}

func SetForceScanOnMultiCN(v bool) {
	ForceScanOnMultiCN.Store(v)
}

func GetForceScanOnMultiCN() bool {
	return ForceScanOnMultiCN.Load()
}

type ExecType int

const (
	ExecTypeTP ExecType = iota
	ExecTypeAP_ONECN
	ExecTypeAP_MULTICN
)

// The StatsInfoWrapper caches the stats query result for a table.
type StatsInfoWrapper struct {
	stats     *pb.StatsInfo // last query result (may be nil)
	lastVisit int64         // last visit time (unix seconds), 0 means not cached
}

// Exists returns true if the wrapper has been set (lastVisit > 0).
func (w *StatsInfoWrapper) Exists() bool {
	return w.lastVisit > 0
}

// GetStats returns the cached stats.
func (w *StatsInfoWrapper) GetStats() *pb.StatsInfo {
	return w.stats
}

// GetLastVisit returns the last visit time (unix seconds).
func (w *StatsInfoWrapper) GetLastVisit() int64 {
	return w.lastVisit
}

type StatsCache struct {
	cache map[uint64]StatsInfoWrapper
}

func NewStatsCache() *StatsCache {
	return &StatsCache{
		cache: make(map[uint64]StatsInfoWrapper, statsCacheInitSize),
	}
}

// Get returns the cached wrapper for the table.
// Use wrapper.Exists() to check if it was actually cached.
func (sc *StatsCache) Get(tableID uint64) StatsInfoWrapper {
	if sc == nil {
		return StatsInfoWrapper{}
	}
	return sc.cache[tableID]
}

// Set caches the stats result for the table.
func (sc *StatsCache) Set(tableID uint64, stats *pb.StatsInfo) {
	sc.set(tableID, stats)
}

// SetAndReportReset caches stats and reports whether the bounded cache evicted
// all prior entries. Callers that keep side metadata can reset it in lockstep.
func (sc *StatsCache) SetAndReportReset(tableID uint64, stats *pb.StatsInfo) bool {
	return sc.set(tableID, stats)
}

func (sc *StatsCache) set(tableID uint64, stats *pb.StatsInfo) bool {
	if sc == nil {
		return false
	}
	reset := false
	if len(sc.cache) > statsCacheMaxSize {
		sc.cache = make(map[uint64]StatsInfoWrapper, statsCacheInitSize)
		logutil.Infof("statscache entries more than %v in long session, release memory", statsCacheMaxSize)
		reset = true
	}
	sc.cache[tableID] = StatsInfoWrapper{
		stats:     stats,
		lastVisit: time.Now().Unix(),
	}
	return reset
}

// Delete removes one table without disturbing unrelated session statistics.
func (sc *StatsCache) Delete(tableID uint64) {
	if sc == nil {
		return
	}
	delete(sc.cache, tableID)
}

func NewStatsInfo() *pb.StatsInfo {
	return &pb.StatsInfo{
		NdvMap:             make(map[string]float64),
		MinValMap:          make(map[string]float64),
		MaxValMap:          make(map[string]float64),
		DataTypeMap:        make(map[string]uint64),
		NullCntMap:         make(map[string]uint64),
		SizeMap:            make(map[string]uint64),
		ShuffleRangeMap:    make(map[string]*pb.ShuffleRange),
		BlockNumber:        0,
		ApproxObjectNumber: 0,
		TableCnt:           0,
	}
}

type TableStatsInfo struct {
	ColumnZMs            []objectio.ZoneMap
	DataTypes            []types.Type
	ColumnNDVs           []float64
	MaxNDVs              []float64
	NDVinMaxObject       []float64 // NDV in the object with maximum row count, per column
	NDVinMinObject       []float64 // NDV in the object with minimum row count, per column
	NullCnts             []int64
	ShuffleRanges        []*pb.ShuffleRange
	ColumnSize           []int64
	MaxObjectRowCount    uint32 // Maximum row count among all objects in the table
	MinObjectRowCount    uint32 // Minimum row count among all objects in the table
	BlockNumber          int64
	AccurateObjectNumber int64
	ApproxObjectNumber   int64
	TableRowCount        float64 // Total row count in the table
	SampledRowCount      int64   // Rows in the objects sampled for column statistics
}

func NewTableStatsInfo(lenCols int) *TableStatsInfo {
	info := &TableStatsInfo{
		ColumnZMs:      make([]objectio.ZoneMap, lenCols),
		DataTypes:      make([]types.Type, lenCols),
		ColumnNDVs:     make([]float64, lenCols),
		MaxNDVs:        make([]float64, lenCols),
		NDVinMaxObject: make([]float64, lenCols),
		NDVinMinObject: make([]float64, lenCols),
		NullCnts:       make([]int64, lenCols),
		ColumnSize:     make([]int64, lenCols),
		ShuffleRanges:  make([]*pb.ShuffleRange, lenCols),
	}
	return info
}

func AdjustNDV(info *TableStatsInfo, tableDef *TableDef, s *pb.StatsInfo) {
	if info.AccurateObjectNumber > 1 {
		for i, coldef := range tableDef.Cols[:len(tableDef.Cols)-1] {
			if info.ColumnNDVs[i] > s.TableCnt {
				info.ColumnNDVs[i] = s.TableCnt * 0.99 // to avoid a bug
			}
			colName := coldef.Name
			rate := info.ColumnNDVs[i] / info.TableRowCount
			if info.ColumnNDVs[i] < 3 {
				info.ColumnNDVs[i] *= (4 - info.ColumnNDVs[i])
				continue
			}
			if info.MaxNDVs[i] < 50 {
				info.ColumnNDVs[i] = info.MaxNDVs[i]
				continue
			}
			if info.MaxNDVs[i] < 500 && rate < 0.01 {
				info.ColumnNDVs[i] = info.MaxNDVs[i]
				continue
			}
			overlap := 1.0
			if s.ShuffleRangeMap[colName] != nil {
				overlap = s.ShuffleRangeMap[colName].Overlap
			}
			if overlap < overlapThreshold/3 {
				info.ColumnNDVs[i] = info.TableRowCount * rate
				continue
			}
			if util.GetSortOrder(tableDef, int32(i)) != -1 && overlap < overlapThreshold/2 {
				info.ColumnNDVs[i] = info.TableRowCount * rate
				continue
			}
			rateMin := info.NDVinMinObject[i] / float64(info.MinObjectRowCount)
			rateMax := info.NDVinMaxObject[i] / float64(info.MaxObjectRowCount)
			if rateMin/rateMax > 0.8 && rateMin/rateMax < 1.2 && overlap < overlapThreshold/2 {
				info.ColumnNDVs[i] = info.TableRowCount * rate * (1 - overlap)
				continue
			}

			if info.NDVinMinObject[i] == info.NDVinMaxObject[i] && info.NDVinMaxObject[i] == info.MaxNDVs[i] && overlap > overlapThreshold/2 {
				info.ColumnNDVs[i] = info.MaxNDVs[i]
				continue
			}
			if info.NDVinMinObject[i]/info.NDVinMaxObject[i] > 0.99 && info.NDVinMaxObject[i]/info.MaxNDVs[i] > 0.99 && overlap > overlapThreshold*2/3 {
				info.ColumnNDVs[i] = info.MaxNDVs[i] * 1.1
				continue
			}
			if info.NDVinMinObject[i]/info.NDVinMaxObject[i] > 0.95 && float64(info.MinObjectRowCount)/float64(info.MaxObjectRowCount) < 0.85 && overlap > overlapThreshold {
				if rateMax < 0.3 {
					info.ColumnNDVs[i] = info.MaxNDVs[i] * 1.1
				} else {
					info.ColumnNDVs[i] = info.MaxNDVs[i] / (1 - rateMax)
				}
				continue
			}

			//don't know how to calc ndv, just guess
			if util.GetSortOrder(tableDef, int32(i)) > 0 && overlap > overlapThreshold/2 {
				if info.AccurateObjectNumber > 100 {
					info.ColumnNDVs[i] /= 80
				} else {
					info.ColumnNDVs[i] = info.MaxNDVs[i] * 3
				}
				continue
			}
			if overlap > overlapThreshold {
				if info.AccurateObjectNumber > 100 {
					info.ColumnNDVs[i] /= 30
				} else {
					info.ColumnNDVs[i] = info.MaxNDVs[i] * 3
				}
			} else {
				info.ColumnNDVs[i] /= math.Pow(float64(info.AccurateObjectNumber), (1-rate)*overlap)
			}
		}
	}

	for i, coldef := range tableDef.Cols[:len(tableDef.Cols)-1] {
		colName := coldef.Name
		s.NdvMap[colName] = info.ColumnNDVs[i]
		if s.NdvMap[colName] > s.TableCnt {
			s.NdvMap[colName] = s.TableCnt * 0.99
		}
		// Overlapping objects may count the same values many times. DATE
		// stores an int32 day number, so its zone-map span also bounds the
		// estimated domain. Only use this representation for NDV estimation.
		spanType := info.DataTypes[i].Oid
		if spanType == types.T_date {
			spanType = types.T_int32
		}
		s.NdvMap[colName] = boundNDVByExactIntegerSpan(s.NdvMap[colName], spanType,
			s.MinValMap[colName], s.MaxValMap[colName], s.NullCntMap[colName] > 0)
	}
}

func UpdateStatsInfo(info *TableStatsInfo, tableDef *plan.TableDef, s *pb.StatsInfo) {
	start := time.Now()
	defer func() {
		v2.TxnStatementUpdateStatsInfoMapHistogram.Observe(time.Since(start).Seconds())
	}()
	s.ApproxObjectNumber = info.ApproxObjectNumber
	s.AccurateObjectNumber = info.AccurateObjectNumber
	s.BlockNumber = info.BlockNumber
	s.TableCnt = info.TableRowCount
	s.TableName = tableDef.Name

	for i, coldef := range tableDef.Cols[:len(tableDef.Cols)-1] {
		colName := coldef.Name
		s.DataTypeMap[colName] = uint64(info.DataTypes[i].Oid)
		s.NullCntMap[colName] = uint64(info.NullCnts[i])
		s.SizeMap[colName] = uint64(info.ColumnSize[i])

		// When ZoneMap is not inited we cannot decode min/max from it; set them to 0 and skip the type switch.
		// We must NOT continue here: the ShuffleRange block below must still run so that a ShuffleRange
		// produced by collect (e.g. from NDV accumulation in later objects) is written to s.ShuffleRangeMap.
		// Otherwise, "collect has ShuffleRanges[i] but ZoneMap never inited" would leave ShuffleRangeMap empty.
		if !info.ColumnZMs[i].IsInited() {
			s.MinValMap[colName] = 0
			s.MaxValMap[colName] = 0
		} else {
			// the zone map's own scale: it is the scale the data was written
			// with, which may differ from the table's after ALTER TABLE
			typ := info.DataTypes[i]
			typ.Scale = info.ColumnZMs[i].GetScale()
			if minVal, ok := types.RawToFloat64(typ, info.ColumnZMs[i].GetMinBuf()); ok {
				maxVal, _ := types.RawToFloat64(typ, info.ColumnZMs[i].GetMaxBuf())
				s.MinValMap[colName] = minVal
				s.MaxValMap[colName] = maxVal
			}
		}

		if info.ShuffleRanges[i] != nil {
			// Allow writing ShuffleRange when we have one from collect and other conditions are met.
			// When ZoneMap is not inited we set min=max=0, so min!=max is false; we relax by allowing
			// write when !IsInited() so that collect-produced ShuffleRanges are not dropped.
			canFill := (s.MinValMap[colName] != s.MaxValMap[colName] || !info.ColumnZMs[i].IsInited()) &&
				s.TableCnt > ShuffleThreshHoldOfNDV*2 &&
				info.ColumnNDVs[i] >= ShuffleThreshHoldOfNDV &&
				!util.JudgeIsCompositeClusterByColumn(colName) &&
				colName != catalog.CPrimaryKeyColName
			if canFill {
				histogram := info.ShuffleRanges[i]
				histogram.Eval()
				// A late start or missing zone map can leave sampled rows
				// unrepresented. Keep the legacy estimate in that case.
				if histogram.IsStrType && histogram.Sz != info.SampledRowCount {
					histogram.StringResult = nil
				}
				histogram.ReleaseUnused()
				s.ShuffleRangeMap[colName] = histogram
			}
			info.ShuffleRanges[i] = nil
		}
	}
}

// cols in one table, return if ndv of  multi column is high enough
func isHighNdvCols(cols []int32, tableDef *TableDef, builder *QueryBuilder) bool {
	if tableDef == nil {
		return false
	}
	// first to check if it is primary key.
	if containsAllSQLEqualityCompatiblePKs(cols, tableDef) {
		return true
	}

	w := builder.getStatsInfoByTableID(tableDef.TblId)
	if w == nil || w.GetStats() == nil {
		return false
	}
	s := w.GetStats()
	var totalNDV float64 = 1
	for i := range cols {
		totalNDV *= s.NdvMap[tableDef.Cols[cols[i]].Name]
	}
	return totalNDV > s.TableCnt*highNDVcolumnThreshHold
}

func (builder *QueryBuilder) getColNDVRatio(cols []int32, tableDef *TableDef) float64 {
	if tableDef == nil {
		return 0
	}
	// first to check if it is primary key.
	if containsAllSQLEqualityCompatiblePKs(cols, tableDef) {
		return 1
	}

	w := builder.getStatsInfoByTableID(tableDef.TblId)
	if w == nil || w.GetStats() == nil {
		return 0
	}
	s := w.GetStats()
	var totalNDV float64 = 1
	for i := range cols {
		totalNDV *= s.NdvMap[tableDef.Cols[cols[i]].Name]
	}
	result := safeRatio(totalNDV, s.TableCnt, 0)
	if result > 1 {
		result = 1
	}
	return result
}

func (builder *QueryBuilder) getStatsInfoByTableID(tableID uint64) *StatsInfoWrapper {
	if builder == nil {
		return nil
	}
	sc := builder.compCtx.GetStatsCache()
	if sc == nil {
		return nil
	}
	w := sc.Get(tableID)
	if !w.Exists() {
		return nil
	}
	return &w
}

func (builder *QueryBuilder) getStatsInfoByCol(col *plan.ColRef) *StatsInfoWrapper {
	if builder == nil {
		return nil
	}
	sc := builder.compCtx.GetStatsCache()
	if sc == nil {
		return nil
	}
	tableDef, ok := builder.tag2Table[col.RelPos]
	if !ok {
		return nil
	}
	//fix column name
	if len(col.Name) == 0 {
		col.Name = tableDef.Cols[col.ColPos].Name
	}
	w := sc.Get(tableDef.TblId)
	if !w.Exists() {
		return nil
	}
	return &w
}

func (builder *QueryBuilder) getColNdv(col *plan.ColRef) float64 {
	w := builder.getStatsInfoByCol(col)
	if w == nil || w.GetStats() == nil {
		return -1
	}
	ndv, exists := w.GetStats().NdvMap[col.Name]
	if !exists {
		return -1
	}
	return ndv
}

// sinkScanColNdv returns the NDV of column col of a Sink Scan: the NDV of the
// column the producer writes at that position. No table owns the scan's
// binding tag, so getColNdv does not find it, and a group by over a shared
// result was estimated at one group. It returns -1 when the column cannot be
// followed, including once column references hold positions instead of tags:
// the checks below hold only for tags, which start at 1.
func (builder *QueryBuilder) sinkScanColNdv(col *plan.ColRef) float64 {
	if builder == nil || builder.qry == nil {
		return -1
	}
	nodes, steps := builder.qry.Nodes, builder.qry.Steps
	nodeID, ok := builder.tag2NodeID[col.RelPos]
	if !ok || nodeID < 0 || int(nodeID) >= len(nodes) {
		return -1
	}
	scan := nodes[nodeID]
	// A producer may read its own result again, as a recursive CTE does.
	if builder.sinkScanNdvVisiting[nodeID] {
		return -1
	}
	if scan.NodeType != plan.Node_SINK_SCAN || len(scan.SourceStep) != 1 ||
		col.ColPos < 0 || int(col.ColPos) >= len(scan.ProjectList) {
		return -1
	}
	if own := scan.ProjectList[col.ColPos].GetCol(); own == nil ||
		own.RelPos != col.RelPos || own.ColPos != col.ColPos {
		return -1
	}
	step := scan.SourceStep[0]
	if step < 0 || int(step) >= len(steps) || steps[step] < 0 || int(steps[step]) >= len(nodes) {
		return -1
	}
	sink := nodes[steps[step]]
	if sink.NodeType != plan.Node_SINK || len(sink.Children) != 1 ||
		int(col.ColPos) >= len(sink.ProjectList) {
		return -1
	}
	// The sink writes its child's output: follow it into the child's
	// projection, whose expressions reference the producer's tables.
	out := sink.ProjectList[col.ColPos].GetCol()
	child := nodes[sink.Children[0]]
	if out == nil || child.NodeType != plan.Node_PROJECT || len(child.BindingTags) == 0 ||
		out.RelPos != child.BindingTags[0] || out.ColPos < 0 || int(out.ColPos) >= len(child.ProjectList) {
		return -1
	}
	// Take the NDV only of a column the producer passes through. A computed
	// value keeps its unknown NDV: the default estimate of a function follows
	// its first argument (CASE WHEN id = 1 THEN 1 ELSE 0 END would get the NDV
	// of id), and a promoted CHAR value groups by a hidden PAD SPACE key that
	// a shuffle on the visible column would not route by.
	if child.ProjectList[out.ColPos].GetCol() == nil {
		return -1
	}
	if builder.sinkScanNdvVisiting == nil {
		builder.sinkScanNdvVisiting = make(map[int32]bool)
	}
	builder.sinkScanNdvVisiting[nodeID] = true
	defer delete(builder.sinkScanNdvVisiting, nodeID)
	return getExprNdv(child.ProjectList[out.ColPos], builder)
}

// Keep the outer-count estimate on its original set of small integer types.
func boundNDVByIntegerSpan(ndv float64, keyType types.T, lo, hi float64, includeNull bool) float64 {
	if keyType == types.T_int64 || keyType == types.T_uint64 {
		return ndv
	}
	return boundNDVByExactIntegerSpan(ndv, keyType, lo, hi, includeNull)
}

// Exactly represented min/max values cap NDV overestimates from overlapping objects.
func boundNDVByExactIntegerSpan(ndv float64, keyType types.T, lo, hi float64, includeNull bool) float64 {
	span, ok := exactIntegerStatsSpan(keyType, lo, hi)
	if !ok || !finitePositive(ndv) {
		return ndv
	}
	if includeNull {
		span++
	}
	return math.Min(ndv, span)
}

// With endpoints strictly within ±2^52, their inclusive span and an optional
// NULL group also fit exactly in the float64 statistics representation.
const maxExactIntegerStatsEndpoint = 1<<52 - 1

func exactIntegerStatsSpan(keyType types.T, lo, hi float64) (float64, bool) {
	var lower, upper float64
	switch keyType {
	case types.T_int8:
		lower, upper = math.MinInt8, math.MaxInt8
	case types.T_int16:
		lower, upper = math.MinInt16, math.MaxInt16
	case types.T_int32:
		lower, upper = math.MinInt32, math.MaxInt32
	case types.T_uint8:
		upper = math.MaxUint8
	case types.T_uint16:
		upper = math.MaxUint16
	case types.T_uint32:
		upper = math.MaxUint32
	case types.T_int64:
		lower, upper = -maxExactIntegerStatsEndpoint, maxExactIntegerStatsEndpoint
	case types.T_uint64:
		upper = maxExactIntegerStatsEndpoint
	default:
		return 0, false
	}
	// UpdateStatsInfo uses [0,0] for an uninitialized zone map.
	if !(lo >= lower && lo <= hi && hi <= upper) ||
		math.Trunc(lo) != lo || math.Trunc(hi) != hi || lo == 0 && hi == 0 {
		return 0, false
	}
	return hi - lo + 1, true
}

func getNullSelectivity(arg *plan.Expr, builder *QueryBuilder, isnull bool) float64 {
	switch exprImpl := arg.Expr.(type) {
	case *plan.Expr_Col:
		col := exprImpl.Col
		w := builder.getStatsInfoByCol(col)
		if w == nil || w.GetStats() == nil {
			break
		}
		s := w.GetStats()
		nullCount, exists := s.NullCntMap[col.Name]
		if !exists {
			break
		}
		nullCnt := float64(nullCount)
		if isnull {
			return safeRatio(nullCnt, s.TableCnt, 0.1)
		} else {
			return 1 - safeRatio(nullCnt, s.TableCnt, 0.1)
		}
	}

	if isnull {
		return 0.1
	} else {
		return 0.9
	}
}

// this function is used to calculate the ndv of expressions,
// like year(l_orderdate), substring(phone_number), and assume col is the first argument
// if only the ndv of column is needed, please call getColNDV
// if this function fail, it will return -1
func getExprNdv(expr *plan.Expr, builder *QueryBuilder) float64 {
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		funcName := exprImpl.F.Func.ObjName
		switch funcName {
		case "year":
			return getExprNdv(exprImpl.F.Args[0], builder) / 365
		case "substring":
			// no good way to calc ndv for substring
			return math.Min(getExprNdv(exprImpl.F.Args[0], builder), 25)
		case "%", "mod":
			// For modulo operations like b%N, the NDV is at most N
			if len(exprImpl.F.Args) < 2 {
				return getExprNdv(exprImpl.F.Args[0], builder)
			}
			lit := exprImpl.F.Args[1].GetLit()
			if lit == nil {
				// Second argument is not a literal, fallback to column NDV
				return getExprNdv(exprImpl.F.Args[0], builder)
			}

			var modValue float64
			switch v := lit.Value.(type) {
			case *plan.Literal_I64Val:
				if v.I64Val > 0 {
					modValue = float64(v.I64Val)
				}
			case *plan.Literal_I32Val:
				if v.I32Val > 0 {
					modValue = float64(v.I32Val)
				}
			case *plan.Literal_I16Val:
				if v.I16Val > 0 {
					modValue = float64(v.I16Val)
				}
			case *plan.Literal_I8Val:
				if v.I8Val > 0 {
					modValue = float64(v.I8Val)
				}
			case *plan.Literal_U64Val:
				if v.U64Val > 0 && v.U64Val <= math.MaxInt64 {
					modValue = float64(v.U64Val)
				}
			case *plan.Literal_U32Val:
				if v.U32Val > 0 {
					modValue = float64(v.U32Val)
				}
			case *plan.Literal_U16Val:
				if v.U16Val > 0 {
					modValue = float64(v.U16Val)
				}
			case *plan.Literal_U8Val:
				if v.U8Val > 0 {
					modValue = float64(v.U8Val)
				}
			}

			if modValue > 0 {
				// Take min of column NDV and modulo value for conservative estimate
				colNdv := getExprNdv(exprImpl.F.Args[0], builder)
				if colNdv > 0 {
					return math.Min(colNdv, modValue)
				}
				// Unknown NDV should remain unknown, not become a small certain value
				return colNdv
			}
			// Invalid modValue (zero, negative, or overflow), fallback to column NDV
			return getExprNdv(exprImpl.F.Args[0], builder)
		default:
			if len(exprImpl.F.Args) == 0 {
				return -1
			}
			return getExprNdv(exprImpl.F.Args[0], builder)
		}
	case *plan.Expr_Col:
		ndv := builder.getColNdv(exprImpl.Col)
		if ndv >= 0 {
			return ndv
		}
		if _, ok := builder.syntheticNDVCols[[2]int32{
			exprImpl.Col.RelPos, exprImpl.Col.ColPos,
		}]; ok && expr.Ndv > 0 {
			return expr.Ndv
		}
		if shared := builder.sinkScanColNdv(exprImpl.Col); shared >= 0 {
			return shared
		}
		return ndv
	}
	return -1
}

func estimateEqualitySelectivity(expr *plan.Expr, builder *QueryBuilder, s *pb.StatsInfo) float64 {
	// only filter like func(col)=1 or col=? can estimate outcnt
	// and only 1 colRef is allowd in the filter. otherwise, no good method to calculate
	col := extractColRefInFilter(expr)
	if col == nil {
		return 0.01
	}
	if col.Name == catalog.CPrimaryKeyColName {
		if s != nil {
			return safeRatio(1, s.TableCnt, 0.0000001)
		} else {
			return 0.0000001
		}
	}
	ndv := getExprNdv(expr, builder)
	if ndv > 0 {
		return safeSelectivityRatio(1, ndv)
	}
	return 0.01
}

// calcSelectivityByMinMaxForDecimal handles decimal types with proper scale conversion
func calcSelectivityByMinMaxForDecimal(funcName string, min, max float64, expr *plan.Expr) float64 {
	if max < min {
		return 0.1
	}

	// Extract literal expressions with type information (which includes scale)
	fn := expr.GetF()
	if fn == nil || len(fn.Args) < 2 {
		return 0.1
	}

	// Get scale from the literal expr's type
	var val1, val2 float64
	var ok bool

	switch funcName {
	case ">", ">=", "<", "<=":
		lit := fn.Args[1].GetLit()
		if lit == nil {
			return 0.1
		}
		// Use the expr's type which contains scale information
		scale := fn.Args[1].Typ.Scale
		val1, ok = getDecimalLiteralValue(lit, scale)
		if !ok {
			return 0.1
		}

		typ := types.T(fn.Args[0].Typ.Id)
		e := rangeEndpoint{set: true, inclusive: funcName == ">=" || funcName == "<=", val: val1, lit: lit, scale: scale,
			dataScale: fn.Args[0].Typ.Scale, hasDataScale: true}
		if funcName == "<" || funcName == "<=" {
			return estimateRangeSelectivity(typ, min, max, rangeEndpoint{}, e)
		}
		return estimateRangeSelectivity(typ, min, max, e, rangeEndpoint{})

	case "between", "in_range":
		lit1 := fn.Args[1].GetLit()
		lit2 := fn.Args[2].GetLit()
		if lit1 == nil || lit2 == nil {
			return 0.1
		}
		scale1 := fn.Args[1].Typ.Scale
		scale2 := fn.Args[2].Typ.Scale
		val1, ok = getDecimalLiteralValue(lit1, scale1)
		if !ok {
			return 0.1
		}
		val2, ok = getDecimalLiteralValue(lit2, scale2)
		if !ok {
			return 0.1
		}
		return estimateRangeSelectivity(types.T(fn.Args[0].Typ.Id), min, max,
			rangeEndpoint{set: true, inclusive: true, val: val1, lit: lit1, scale: scale1, dataScale: fn.Args[0].Typ.Scale, hasDataScale: true},
			rangeEndpoint{set: true, inclusive: true, val: val2, lit: lit2, scale: scale2, dataScale: fn.Args[0].Typ.Scale, hasDataScale: true})

	default:
		return 0.1
	}
}

// getDecimalLiteralValue extracts the actual float64 value from a decimal literal using its scale
func getDecimalLiteralValue(lit *plan.Literal, scale int32) (float64, bool) {
	if val64, ok := lit.Value.(*plan.Literal_Decimal64Val); ok {
		dec64 := types.Decimal64(val64.Decimal64Val.A)
		return types.Decimal64ToFloat64(dec64, scale), true
	}
	if val128, ok := lit.Value.(*plan.Literal_Decimal128Val); ok {
		dec128 := types.Decimal128{
			B0_63:   uint64(val128.Decimal128Val.A),
			B64_127: uint64(val128.Decimal128Val.B),
		}
		return types.Decimal128ToFloat64(dec128, scale), true
	}
	return 0, false
}

func calcSelectivityByMinMax(funcName string, min, max float64, typ types.T, vals []*plan.Literal) float64 {
	if max < min {
		//something error happend
		return 0.1
	}
	switch funcName {
	case ">", ">=", "<", "<=":
		if val, ok := getFloat64Value(typ, vals[0]); ok {
			e := rangeEndpoint{set: true, inclusive: funcName == ">=" || funcName == "<=", val: val, lit: vals[0]}
			if funcName == "<" || funcName == "<=" {
				return estimateRangeSelectivity(typ, min, max, rangeEndpoint{}, e)
			}
			return estimateRangeSelectivity(typ, min, max, e, rangeEndpoint{})
		}
	case "between", "in_range":
		if val1, ok := getFloat64Value(typ, vals[0]); ok {
			if val2, ok := getFloat64Value(typ, vals[1]); ok {
				return estimateRangeSelectivity(typ, min, max,
					rangeEndpoint{set: true, inclusive: true, val: val1, lit: vals[0]},
					rangeEndpoint{set: true, inclusive: true, val: val2, lit: vals[1]})
			}
		}
	}
	// an unknown operator or a literal of another type
	return 0.1
}

func getFloat64Value(typ types.T, lit *plan.Literal) (float64, bool) {
	switch typ {
	case types.T_float32:
		if val, valOk := lit.Value.(*plan.Literal_Fval); valOk {
			return float64(val.Fval), true
		}
	case types.T_float64:
		if val, valOk := lit.Value.(*plan.Literal_Dval); valOk {
			return val.Dval, true
		}
	case types.T_int8:
		if val, valOk := lit.Value.(*plan.Literal_I8Val); valOk {
			return float64(val.I8Val), true
		}
	case types.T_int16:
		if val, valOk := lit.Value.(*plan.Literal_I16Val); valOk {
			return float64(val.I16Val), true
		}
	case types.T_int32:
		if val, valOk := lit.Value.(*plan.Literal_I32Val); valOk {
			return float64(val.I32Val), true
		}
	case types.T_int64:
		if val, valOk := lit.Value.(*plan.Literal_I64Val); valOk {
			return float64(val.I64Val), true
		}
	case types.T_uint8:
		if val, valOk := lit.Value.(*plan.Literal_U8Val); valOk {
			return float64(val.U8Val), true
		}
	case types.T_uint16:
		if val, valOk := lit.Value.(*plan.Literal_U16Val); valOk {
			return float64(val.U16Val), true
		}
	case types.T_uint32:
		if val, valOk := lit.Value.(*plan.Literal_U32Val); valOk {
			return float64(val.U32Val), true
		}
	case types.T_uint64:
		if val, valOk := lit.Value.(*plan.Literal_U64Val); valOk {
			return float64(val.U64Val), true
		}
	case types.T_date:
		if val, valOk := lit.Value.(*plan.Literal_Dateval); valOk {
			return float64(val.Dateval), true
		}
	case types.T_time:
		if val, valOk := lit.Value.(*plan.Literal_Timeval); valOk {
			return float64(val.Timeval), true
		}
	case types.T_datetime:
		if val, valOk := lit.Value.(*plan.Literal_Datetimeval); valOk {
			return float64(val.Datetimeval), true
		}
	case types.T_timestamp:
		if val, valOk := lit.Value.(*plan.Literal_Timestampval); valOk {
			return float64(val.Timestampval), true
		}
	case types.T_decimal64:
		if val, valOk := lit.Value.(*plan.Literal_Decimal64Val); valOk {
			// Note: This path is only used for non-decimal column types
			// For decimal columns, use calcSelectivityByMinMaxForDecimal instead
			return float64(val.Decimal64Val.A), true
		}
	case types.T_decimal128:
		if val, valOk := lit.Value.(*plan.Literal_Decimal128Val); valOk {
			d := types.Decimal128{B0_63: uint64(val.Decimal128Val.A), B64_127: uint64(val.Decimal128Val.B)}
			return float64(types.Decimal128ToFloat64(d, 0)), true
		}
	}

	return 0, false
}

func estimateNonEqualitySelectivity(expr *plan.Expr, funcName string, builder *QueryBuilder) float64 {
	// only filter like func(colRef)>1 , or (colRef=1) or (colRef=2) can estimate outcnt
	// and only 1 colRef is allowd in the filter. otherwise, no good method to calculate
	colRef := extractColRefInFilter(expr)
	if colRef == nil {
		return 0.1
	}
	w := builder.getStatsInfoByCol(colRef)
	if w == nil || w.GetStats() == nil {
		return 0.1
	}

	//check strict filter, otherwise can not estimate outcnt by min/max val
	colRef, litType, literals, colFnName, hasDynamicParam := extractColRefAndLiteralsInFilter(expr)
	if hasDynamicParam {
		// assume dynamic parameter always has low selectivity
		if funcName == "between" || funcName == "in_range" {
			return 0.0001
		} else {
			return 0.01
		}
	}
	s := w.GetStats()
	if colRef != nil && len(literals) > 0 {
		if colFnName == "" {
			if sel, ok := builder.estimateStringRangeSelectivity([]*plan.Expr{expr}, colRef); ok {
				return sel
			}
		}
		typeID, hasType := s.DataTypeMap[colRef.Name]
		minVal, hasMin := s.MinValMap[colRef.Name]
		maxVal, hasMax := s.MaxValMap[colRef.Name]
		if !hasType || !hasMin || !hasMax {
			return 0.1
		}
		typ := types.T(typeID)
		finish := func(sel float64) float64 { return rangeSelectivityOfRows(sel, s, colRef.Name) }

		switch colFnName {
		case "":
			// CRITICAL FIX: For decimal types, we need to pass the expr to get scale information
			// Decimal literals store internal scaled values, need proper conversion
			if typ == types.T_decimal64 || typ == types.T_decimal128 {
				return finish(calcSelectivityByMinMaxForDecimal(
					funcName, minVal, maxVal, expr))
			}
			return finish(calcSelectivityByMinMax(
				funcName, minVal, maxVal, typ, literals))
		case "year":
			switch typ {
			case types.T_date:
				minDate := types.Date(minVal)
				maxDate := types.Date(maxVal)
				return finish(calcSelectivityByMinMax(funcName, float64(minDate.Year()), float64(maxDate.Year()), litType, literals))
			case types.T_datetime:
				// TODO
			}
		}
	}

	return 0.1
}

func estimateExprSelectivity(expr *plan.Expr, builder *QueryBuilder, s *pb.StatsInfo) float64 {
	if expr == nil {
		return 1.0
	}
	if expr.Selectivity != 0 {
		return expr.Selectivity // already calculated
	}

	ret := 1.0
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		funcName := exprImpl.F.Func.ObjName
		switch funcName {
		case "=":
			ret = estimateEqualitySelectivity(expr, builder, s)
		case "!=", "<>":
			ret = 0.9
		case ">", "<", ">=", "<=", "between", "in_range":
			ret = estimateNonEqualitySelectivity(expr, funcName, builder)
		case "and":
			ret = estimateAndSelectivity(exprImpl.F.Args, builder, s)
		case "or":
			ret = estimateExprSelectivity(exprImpl.F.Args[0], builder, s)
			for i := 1; i < len(exprImpl.F.Args); i++ {
				sel2 := estimateExprSelectivity(exprImpl.F.Args[i], builder, s)
				ret = orSelectivity(ret, sel2)
			}
		case "not":
			ret = clampSelectivity(1-estimateExprSelectivity(exprImpl.F.Args[0], builder, s), 1)
		case "like":
			ret = builder.estimateLikeSelectivity(expr)
		case "prefix_eq":
			if containsDynamicParam(expr) {
				if s != nil {
					return safeRatio(100, s.TableCnt, 0.0000001)
				} else {
					return 0.0000001
				}
			} else {
				return 0.0001
			}
		case "in", "prefix_in":
			card := 1.0
			switch arg1Impl := exprImpl.F.Args[1].Expr.(type) {
			case *plan.Expr_Vec:
				card = float64(arg1Impl.Vec.Len)
			case *plan.Expr_List:
				card = float64(len(arg1Impl.List.List))
			}
			if funcName == "prefix_in" {
				card *= 10
			}
			ndv := getExprNdv(expr, builder)
			if ndv > card {
				ret = card / ndv
			} else {
				ret = 0.5
			}
		case "prefix_between", "prefix_in_range":
			ret = 0.001
		case "isnull", "is_null":
			ret = getNullSelectivity(exprImpl.F.Args[0], builder, true)
		case "isnotnull", "is_not_null":
			ret = getNullSelectivity(exprImpl.F.Args[0], builder, false)
		default:
			ret = 0.15
		}
	case *plan.Expr_Lit:
		ret = 1.0
		// Contradiction folding (normalizeColumnDomain) and constant folding can
		// reduce a whole filter list to one boolean literal. Its row fraction is
		// exact: TRUE keeps every row, while FALSE and NULL keep none. Estimating
		// the always-empty case as 1.0 sized scans and the operators above them
		// for the full table behind an always-empty filter (#32068). This floor
		// matches the empty-range estimate of estimateRangeSelectivity.
		if IsFalseExpr(expr) || exprImpl.Lit.GetIsnull() {
			ret = 0.00000001
		}
	}
	ret = clampSelectivity(ret, 1)
	expr.Selectivity = ret
	return ret
}

type rangeSelectivityKey struct {
	relPos    int32
	colPos    int32
	colFnName string
}

// estimateAndSelectivity treats constant ranges on the same column as one
// interval. Multiplying nested predicates such as x >= 35, x >= 36, x <= 45,
// x <= 50 counts the same restriction four times and makes estimates depend on
// the binder's AND-tree shape rather than on the represented interval.
func estimateAndSelectivity(args []*plan.Expr, builder *QueryBuilder, s *pb.StatsInfo) float64 {
	conjuncts := make([]*plan.Expr, 0, len(args))
	for _, arg := range args {
		flattenAndConjuncts(arg, &conjuncts)
	}
	groups := make([][]*plan.Expr, 0)
	groupByKey := make(map[rangeSelectivityKey]int)
	groupForConjunct := make([]int, len(conjuncts))
	for i := range groupForConjunct {
		groupForConjunct[i] = -1
	}
	for i, conjunct := range conjuncts {
		key, ok := rangeSelectivityGroupKey(conjunct)
		if !ok {
			continue
		}
		groupIndex, exists := groupByKey[key]
		if !exists {
			groupIndex = len(groups)
			groupByKey[key] = groupIndex
			groups = append(groups, nil)
		}
		groups[groupIndex] = append(groups[groupIndex], conjunct)
		groupForConjunct[i] = groupIndex
	}

	ret := 1.0
	emitted := make([]bool, len(groups))
	for i, conjunct := range conjuncts {
		groupIndex := groupForConjunct[i]
		if groupIndex < 0 || len(groups[groupIndex]) == 1 {
			ret = andSelectivity(ret, estimateExprSelectivity(conjunct, builder, s))
			continue
		}
		if emitted[groupIndex] {
			continue
		}
		emitted[groupIndex] = true
		groupSelectivity, ok := estimateConjunctiveRangeSelectivity(
			groups[groupIndex], builder)
		if !ok {
			for _, grouped := range groups[groupIndex] {
				ret = andSelectivity(ret, estimateExprSelectivity(grouped, builder, s))
			}
			continue
		}
		ret = andSelectivity(ret, groupSelectivity)
	}
	return ret
}

func flattenAndConjuncts(expr *plan.Expr, result *[]*plan.Expr) {
	if fn := expr.GetF(); fn != nil && fn.Func.ObjName == "and" {
		for _, arg := range fn.Args {
			flattenAndConjuncts(arg, result)
		}
		return
	}
	*result = append(*result, expr)
}

func rangeSelectivityGroupKey(expr *plan.Expr) (rangeSelectivityKey, bool) {
	fn := expr.GetF()
	if fn == nil {
		return rangeSelectivityKey{}, false
	}
	switch fn.Func.ObjName {
	case ">", ">=", "<", "<=", "between":
	default:
		return rangeSelectivityKey{}, false
	}
	col, _, literals, colFnName, hasDynamicParam := extractColRefAndLiteralsInFilter(expr)
	if col == nil || hasDynamicParam || len(literals) == 0 {
		return rangeSelectivityKey{}, false
	}
	for _, literal := range literals {
		if literal == nil {
			return rangeSelectivityKey{}, false
		}
	}
	return rangeSelectivityKey{
		relPos: col.RelPos, colPos: col.ColPos, colFnName: colFnName,
	}, true
}

func estimateConjunctiveRangeSelectivity(
	exprs []*plan.Expr,
	builder *QueryBuilder,
) (float64, bool) {
	if len(exprs) == 0 {
		return 0, false
	}
	col, litType, _, colFnName, _ := extractColRefAndLiteralsInFilter(exprs[0])
	if col == nil {
		return 0, false
	}
	w := builder.getStatsInfoByCol(col)
	if w == nil || w.GetStats() == nil {
		return 0, false
	}
	if colFnName == "" {
		if sel, ok := builder.estimateStringRangeSelectivity(exprs, col); ok {
			return sel, true
		}
	}
	stats := w.GetStats()
	typeID, hasType := stats.DataTypeMap[col.Name]
	minValue, hasMin := stats.MinValMap[col.Name]
	maxValue, hasMax := stats.MaxValMap[col.Name]
	if !hasType || !hasMin || !hasMax || maxValue < minValue {
		return 0, false
	}
	typ := types.T(typeID)
	if colFnName == "year" {
		if typ != types.T_date {
			return 0, false
		}
		minValue = float64(types.Date(minValue).Year())
		maxValue = float64(types.Date(maxValue).Year())
		typ = litType
	}

	var lower, upper float64
	var hasLower, hasUpper bool
	var lowerInclusive, upperInclusive bool
	var lowerExpr, upperExpr *plan.Expr
	// An incomparable tie leaves the bound unknown among the tied literals until a strictly
	// stronger float64 replaces it.
	var lowerTieUnknown, upperTieUnknown bool
	// stronger reports whether a bound of literal expr and float64 val replaces the bound of
	// literal cur and float64 curVal, sign 1 for a lower bound and -1 for an upper, and
	// whether the two literals are equal or unordered. Comparable literals are ordered as
	// written, since their float64s may order the other way; others by their float64s.
	stronger := func(sign int, val float64, expr *plan.Expr, curVal float64, cur *plan.Expr) (replace, tie, unknown bool) {
		if c, ok := compareRangeLiterals(expr, cur); ok {
			return sign*c > 0, c == 0, false
		}
		if val == curVal {
			return false, true, true
		}
		return float64(sign)*(val-curVal) > 0, false, false
	}
	addLower := func(val float64, expr *plan.Expr, inclusive bool) {
		if !hasLower {
			lower, lowerExpr, lowerInclusive, hasLower = val, expr, inclusive, true
			return
		}
		replace, tie, unknown := stronger(1, val, expr, lower, lowerExpr)
		switch {
		case replace:
			lowerTieUnknown = lowerTieUnknown && !(val > lower)
			lower, lowerExpr, lowerInclusive = val, expr, inclusive
		case tie:
			lowerInclusive = lowerInclusive && inclusive
			lowerTieUnknown = lowerTieUnknown || unknown
		}
	}
	addUpper := func(val float64, expr *plan.Expr, inclusive bool) {
		if !hasUpper {
			upper, upperExpr, upperInclusive, hasUpper = val, expr, inclusive, true
			return
		}
		replace, tie, unknown := stronger(-1, val, expr, upper, upperExpr)
		switch {
		case replace:
			upperTieUnknown = upperTieUnknown && !(val < upper)
			upper, upperExpr, upperInclusive = val, expr, inclusive
		case tie:
			upperInclusive = upperInclusive && inclusive
			upperTieUnknown = upperTieUnknown || unknown
		}
	}
	for _, expr := range exprs {
		fn := expr.GetF()
		if fn == nil {
			return 0, false
		}
		first, ok := rangeLiteralAsFloat64(fn.Args[1], typ)
		if !ok {
			return 0, false
		}
		switch fn.Func.ObjName {
		case ">", ">=":
			addLower(first, fn.Args[1], fn.Func.ObjName == ">=")
		case "<", "<=":
			addUpper(first, fn.Args[1], fn.Func.ObjName == "<=")
		case "between":
			second, secondOK := rangeLiteralAsFloat64(fn.Args[2], typ)
			if !secondOK {
				return 0, false
			}
			addLower(first, fn.Args[1], true)
			addUpper(second, fn.Args[2], true)
		}
	}
	endpoint := func(set, inclusive, tieUnknown bool, val float64, expr *plan.Expr) rangeEndpoint {
		if !set {
			return rangeEndpoint{}
		}
		e := rangeEndpoint{set: true, inclusive: inclusive, val: val, lit: expr.GetLit(), scale: expr.Typ.Scale, inexact: tieUnknown}
		e.dataScale, e.hasDataScale = filterColumnScale(exprs[0])
		return e
	}
	return rangeSelectivityOfRows(estimateRangeSelectivity(typ, minValue, maxValue,
		endpoint(hasLower, lowerInclusive, lowerTieUnknown, lower, lowerExpr),
		endpoint(hasUpper, upperInclusive, upperTieUnknown, upper, upperExpr)), stats, col.Name), true
}

func rangeLiteralAsFloat64(expr *plan.Expr, typ types.T) (float64, bool) {
	literal := expr.GetLit()
	if literal == nil {
		return 0, false
	}
	if typ == types.T_decimal64 || typ == types.T_decimal128 {
		return getDecimalLiteralValue(literal, expr.Typ.Scale)
	}
	return getFloat64Value(typ, literal)
}

// rangeSelectivityOfRows turns sel, a range's share of the non-NULL values between a
// column's bounds, into its share of the table's rows. Bounds a transient estimate borrowed
// may not cover the rows it counts, so they never prove a range keeps every row.
func rangeSelectivityOfRows(sel float64, s *pb.StatsInfo, col string) float64 {
	if sel >= 1 && !StatsInfoUsableForCache(s) {
		sel = 0.1
	}
	if nulls, ok := s.NullCntMap[col]; ok && s.TableCnt > 0 && float64(nulls) <= s.TableCnt {
		sel = math.Max(0.00000001, sel*(1-float64(nulls)/s.TableCnt))
	}
	return sel
}

// maxExactStatsValue is the largest magnitude every integer up to which a float64 holds exactly.
const maxExactStatsValue = 1 << 53

// discreteStatsType reports whether the min/max statistics of a column of type typ count
// whole units (integers, days, microseconds, years), so a range keeps a countable number of values.
func discreteStatsType(typ types.T) bool {
	switch typ {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_date, types.T_time, types.T_datetime, types.T_timestamp, types.T_year:
		return true
	}
	return false
}

// roundedStatsBoundIntegers returns the smallest and largest integers whose float64 is
// bound: those within half a step of it, a midpoint included when bound's last mantissa
// bit is even (round to nearest, ties to even).
func roundedStatsBoundIntegers(bound float64) (lo, hi *big.Float) {
	even := math.Float64bits(bound)&1 == 0
	b := exactBigFloat(bound)
	half := exactBigFloat(0.5)
	midLo := exactBigFloat(math.Nextafter(bound, math.Inf(-1)))
	midLo.Add(midLo, b).Mul(midLo, half)
	midHi := exactBigFloat(math.Nextafter(bound, math.Inf(1)))
	midHi.Add(midHi, b).Mul(midHi, half)
	lo, hi = bigCeil(midLo), bigFloor(midHi)
	if midLo.IsInt() && !even {
		lo.Add(lo, exactBigFloat(1))
	}
	if midHi.IsInt() && !even {
		hi.Sub(hi, exactBigFloat(1))
	}
	return lo, hi
}

func exactBigFloat(x float64) *big.Float {
	return new(big.Float).SetPrec(256).SetFloat64(x)
}

func bigFloor(x *big.Float) *big.Float {
	i, _ := x.Int(nil)
	f := new(big.Float).SetPrec(256).SetInt(i)
	if f.Cmp(x) > 0 {
		f.Sub(f, exactBigFloat(1))
	}
	return f
}

func bigCeil(x *big.Float) *big.Float {
	i, _ := x.Int(nil)
	f := new(big.Float).SetPrec(256).SetInt(i)
	if f.Cmp(x) < 0 {
		f.Add(f, exactBigFloat(1))
	}
	return f
}

// compareRangeLiterals compares two range literals of one column exactly: integers,
// temporal values and decimals of any scale. ok is false for any other pair.
func compareRangeLiterals(x, y *plan.Expr) (int, bool) {
	a, b := x.GetLit(), y.GetLit()
	if a == nil || b == nil {
		return 0, false
	}
	if p, ok := literalInt64(a); ok {
		if q, ok := literalInt64(b); ok {
			return cmp.Compare(p, q), true
		}
		return 0, false
	}
	if p, ok := a.Value.(*plan.Literal_U64Val); ok {
		if q, ok := b.Value.(*plan.Literal_U64Val); ok {
			return cmp.Compare(p.U64Val, q.U64Val), true
		}
		return 0, false
	}
	p, ok := literalDecimal128(a)
	if !ok {
		return 0, false
	}
	q, ok := literalDecimal128(b)
	if !ok {
		return 0, false
	}
	return types.CompareDecimal128WithScale(p, q, x.Typ.Scale, y.Typ.Scale), true
}

// literalDecimal128 widens a decimal64 or decimal128 literal to decimal128.
func literalDecimal128(l *plan.Literal) (types.Decimal128, bool) {
	switch v := l.Value.(type) {
	case *plan.Literal_Decimal64Val:
		hi := uint64(0)
		if v.Decimal64Val.A < 0 {
			hi = math.MaxUint64
		}
		return types.Decimal128{B0_63: uint64(v.Decimal64Val.A), B64_127: hi}, true
	case *plan.Literal_Decimal128Val:
		return types.Decimal128{B0_63: uint64(v.Decimal128Val.A), B64_127: uint64(v.Decimal128Val.B)}, true
	}
	return types.Decimal128{}, false
}

// literalFloatExact reports whether val, the float64 of lit, holds lit's value exactly.
func literalFloatExact(lit *plan.Literal, val float64) bool {
	signed := func(x int64) bool {
		if math.Abs(val) < maxExactStatsValue {
			return true
		}
		if val == math.MinInt64 { // -2^63 is a float64; int64(val) below would overflow past it
			return x == math.MinInt64
		}
		return math.Abs(val) < math.MaxInt64 && int64(val) == x
	}
	switch v := lit.Value.(type) {
	case *plan.Literal_I64Val:
		return signed(v.I64Val)
	case *plan.Literal_Datetimeval:
		return signed(v.Datetimeval)
	case *plan.Literal_Timestampval:
		return signed(v.Timestampval)
	case *plan.Literal_Timeval:
		return signed(v.Timeval)
	case *plan.Literal_U64Val:
		return val < maxExactStatsValue || val < math.MaxUint64 && uint64(val) == v.U64Val
	}
	return true
}

// decimalLiteralExact reports whether val, the float64 of the decimal lit at scale, converts
// back to lit's value.
func decimalLiteralExact(lit *plan.Literal, scale int32, val float64) bool {
	switch v := lit.Value.(type) {
	case *plan.Literal_Decimal64Val:
		back, err := types.Decimal64FromFloat64(val, 18, scale)
		return err == nil && int64(back) == v.Decimal64Val.A
	case *plan.Literal_Decimal128Val:
		back, err := types.Decimal128FromFloat64(val, 38, scale)
		return err == nil && int64(back.B0_63) == v.Decimal128Val.A && int64(back.B64_127) == v.Decimal128Val.B
	}
	return true
}

// rangeEndpoint is one bound of a range predicate on a column: its float64 in the unit of the
// column's statistics and, when known, the literal it came from.
type rangeEndpoint struct {
	set, inclusive bool
	val            float64
	lit            *plan.Literal
	scale          int32 // a decimal literal's scale
	inexact        bool  // a merge could not tell which of tied literals this bound is
	// dataScale is a decimal column's scale, the scale its values and statistics have;
	// set by callers that know the column.
	dataScale    int32
	hasDataScale bool
}

// decimalValue is a decimal bound's literal, when the bound is known to be that literal.
func (e rangeEndpoint) decimalValue() (types.Decimal128, bool) {
	if e.inexact || e.lit == nil {
		return types.Decimal128{}, false
	}
	return literalDecimal128(e.lit)
}

// exact reports whether val holds the literal's value exactly.
func (e rangeEndpoint) exact(typ types.T) bool {
	if e.inexact || e.lit == nil {
		return false
	}
	// typeswitch:partial decimal256 range literals never reach here: getDecimalLiteralValue rejects them first
	if typ == types.T_decimal64 || typ == types.T_decimal128 {
		return decimalLiteralExact(e.lit, e.scale, e.val)
	}
	return literalFloatExact(e.lit, e.val)
}

// estimateRangeSelectivity estimates the share of a column's non-NULL values that a range
// keeps, from the column's min and max statistics (#34577): lower and upper are the range's
// bounds, either of which may be unset. A range the statistics prove empty is the low
// estimate 1e-8 and one they prove full is 1. When they cannot decide, it is the default
// 0.1: the statistics are the uninitialized [0, 0] or not numbers, a literal's float64
// rounds onto a bound, or the real min or max that a rounded statistic stands for could
// make the range empty or full. Otherwise it is the share of the values the range keeps:
// counted for an integer-like column, a proportion of [min, max] for any other.
func estimateRangeSelectivity(typ types.T, min, max float64, lower, upper rangeEndpoint) float64 {
	return rangeSelectivity(typ, min, max, lower, upper, 0.1)
}

// rangeSelectivity is estimateRangeSelectivity returning undecided when the statistics
// cannot decide whether the range is empty or full: 0.1 for a share of rows, 1 for whether
// a block may hold a value of the range.
func rangeSelectivity(typ types.T, min, max float64, lower, upper rangeEndpoint, undecided float64) float64 {
	if math.IsNaN(min) || math.IsNaN(max) || max < min || min == 0 && max == 0 ||
		lower.set && math.IsNaN(lower.val) || upper.set && math.IsNaN(upper.val) {
		return 0.1
	}
	if discreteStatsType(typ) {
		return discreteRangeSelectivity(typ, min, max, lower, upper, undecided)
	}
	return continuousRangeSelectivity(typ, min, max, lower, upper, undecided)
}

const emptyRangeSelectivity = 0.00000001

// discreteRangeSelectivity estimates a range on an integer-like column with exact integer
// arithmetic. Each statistic stands for the integers of the column's type that round to it;
// the range is empty or full only when every possible min and max agree.
func discreteRangeSelectivity(typ types.T, min, max float64, lower, upper rangeEndpoint, undecided float64) float64 {
	domainLo, domainHi := integerStatsDomain(typ)
	minLo, minHi, ok1 := statsBoundCandidates(min, domainLo, domainHi)
	maxLo, maxHi, ok2 := statsBoundCandidates(max, domainLo, domainHi)
	if !ok1 || !ok2 || minLo.Cmp(maxHi) > 0 {
		return 0.1
	}
	// a and b are the smallest and largest integers the range keeps; nil is unbounded.
	var a, b *big.Int
	if lower.set {
		v, ok := endpointExactValue(typ, lower)
		if !ok {
			return undecided
		}
		a = bigCeilInt(v)
		if !lower.inclusive && v.IsInt() {
			a.Add(a, big.NewInt(1))
		}
	}
	if upper.set {
		v, ok := endpointExactValue(typ, upper)
		if !ok {
			return undecided
		}
		b = bigFloorInt(v)
		if !upper.inclusive && v.IsInt() {
			b.Sub(b, big.NewInt(1))
		}
	}
	kept := func(m, M *big.Int) *big.Int {
		lo, hi := m, M
		if a != nil && a.Cmp(lo) > 0 {
			lo = a
		}
		if b != nil && b.Cmp(hi) < 0 {
			hi = b
		}
		n := new(big.Int).Sub(hi, lo)
		if n.Sign() < 0 {
			return new(big.Int)
		}
		return n.Add(n, big.NewInt(1))
	}
	coversAll := func(m, M *big.Int) bool {
		return (a == nil || a.Cmp(m) <= 0) && (b == nil || b.Cmp(M) >= 0)
	}
	// The most values the range can keep: the smallest min and largest max; the fewest: the
	// largest min and the smallest max not below it.
	if kept(minLo, maxHi).Sign() == 0 {
		return emptyRangeSelectivity
	}
	if coversAll(minLo, maxHi) {
		return 1
	}
	leastMax := maxLo
	if minHi.Cmp(leastMax) > 0 {
		leastMax = minHi
	}
	if kept(minHi, leastMax).Sign() == 0 || coversAll(minHi, leastMax) {
		return undecided
	}
	storedMin, _ := exactBigFloat(min).Int(nil)
	storedMax, _ := exactBigFloat(max).Int(nil)
	keptN, _ := new(big.Float).SetInt(kept(storedMin, storedMax)).Float64()
	span := new(big.Int).Sub(storedMax, storedMin)
	spanN, _ := new(big.Float).SetInt(span.Add(span, big.NewInt(1))).Float64()
	return math.Min(1-emptyRangeSelectivity, math.Max(emptyRangeSelectivity, clampSelectivity(keptN/spanN, 0.1)))
}

// continuousRangeSelectivity estimates a range on a float or decimal column as the share of
// [min, max] it keeps: a proportion for a float, a count of scale steps for a decimal.
func continuousRangeSelectivity(typ types.T, min, max float64, lower, upper rangeEndpoint, undecided float64) float64 {
	// typeswitch:partial decimal256 range literals never reach here: getDecimalLiteralValue rejects them first
	decimal := typ == types.T_decimal64 || typ == types.T_decimal128
	if decimal {
		lower = decimalEndpointAtDataScale(typ, lower, true)
		upper = decimalEndpointAtDataScale(typ, upper, false)
	}
	// A bound whose value is not known exactly cannot be ordered against a statistic it
	// rounds onto. A decimal bound with its literal is ordered exactly further down.
	known := func(e rangeEndpoint) bool {
		if decimal {
			_, ok := e.decimalValue()
			return ok
		}
		return e.exact(typ)
	}
	for _, e := range []rangeEndpoint{lower, upper} {
		if e.set && !known(e) && (e.val == min || e.val == max) {
			return undecided
		}
	}
	// Bounds whose order is unknown (one float64, a value not known exactly) cannot show
	// the range empty by themselves; the statistics may still.
	if lower.set && upper.set {
		c, ordered := cmp.Compare(lower.val, upper.val), true
		if c == 0 {
			ordered = known(lower) && known(upper)
			if ordered && decimal {
				p, _ := lower.decimalValue()
				q, _ := upper.decimalValue()
				c = types.CompareDecimal128WithScale(p, q, lower.scale, upper.scale)
			}
		}
		if ordered && (c > 0 || c == 0 && (!lower.inclusive || !upper.inclusive)) {
			return emptyRangeSelectivity
		}
	}
	if decimalStatsHideSteps(typ, min, max, lower, upper) {
		return undecided
	}
	if lower.set && (lower.val > max || lower.val == max && !lower.inclusive) ||
		upper.set && (upper.val < min || upper.val == min && !upper.inclusive) {
		return emptyRangeSelectivity
	}
	if (!lower.set || lower.val < min || lower.val == min && lower.inclusive) &&
		(!upper.set || upper.val > max || upper.val == max && upper.inclusive) {
		return 1
	}
	// A decimal column holds multiples of its scale's step, so a range of width w keeps
	// w/step + 1 of the (max-min)/step + 1 values, and a strict bound inside [min, max]
	// moves by one step; a float column is a plain proportion.
	step := 0.0
	// typeswitch:partial decimal256 range literals never reach here: getDecimalLiteralValue rejects them first
	if typ == types.T_decimal64 || typ == types.T_decimal128 {
		scale := lower.scale
		if !lower.set || upper.set && upper.scale > scale {
			scale = upper.scale
		}
		if lower.hasDataScale {
			scale = lower.dataScale
		} else if upper.hasDataScale {
			scale = upper.dataScale
		}
		step = math.Pow10(-int(scale))
	}
	lo, hi := min, max
	if lower.set && lower.val >= lo {
		lo = lower.val
		if !lower.inclusive {
			lo += step
		}
	}
	if upper.set && upper.val <= hi {
		hi = upper.val
		if !upper.inclusive {
			hi -= step
		}
	}
	// Halves keep a span across most of the float64 range finite.
	sel := (hi/2 - lo/2 + step/2) / (max/2 - min/2 + step/2)
	if math.IsNaN(sel) || math.IsInf(sel, 0) {
		return 0.1
	}
	// Neither empty nor full was proven: keep the estimate strictly between the two.
	return math.Min(1-emptyRangeSelectivity, math.Max(emptyRangeSelectivity, clampSelectivity(sel, 0.1)))
}

// decimalEndpointAtDataScale rewrites a decimal bound to the column's scale, so that it
// and the statistics are the float64s of decimals of one scale: a coarser literal is scaled
// up exactly; a finer one moves to the nearest column value on the range's side and becomes
// inclusive (d > 0.105 on DECIMAL(_, 2) is d >= 0.11). A bound the column type cannot hold
// keeps its literal and is no longer exact.
func decimalEndpointAtDataScale(typ types.T, e rangeEndpoint, lower bool) rangeEndpoint {
	if !e.set || !e.hasDataScale || e.inexact || e.scale == e.dataScale || e.lit == nil {
		return e
	}
	d, ok := literalDecimal128(e.lit)
	if !ok {
		return e
	}
	c := decimal128BigInt(d)
	diff := int64(e.dataScale) - int64(e.scale)
	pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(abs64(diff)), nil)
	if diff > 0 {
		c.Mul(c, pow)
	} else {
		q, r := new(big.Int).DivMod(c, pow, new(big.Int)) // q = floor(c / pow)
		if r.Sign() != 0 {
			if lower {
				q.Add(q, big.NewInt(1))
			}
			e.inclusive = true
		}
		c = q
	}
	// typeswitch:partial only decimal64 and decimal128 columns reach here (continuousRangeSelectivity)
	switch typ {
	case types.T_decimal64:
		if !c.IsInt64() {
			e.inexact = true
			return e
		}
		e.lit = &plan.Literal{Value: &plan.Literal_Decimal64Val{Decimal64Val: &plan.Decimal64{A: c.Int64()}}}
		e.val = types.Decimal64ToFloat64(types.Decimal64(c.Int64()), e.dataScale)
	default:
		x, ok := bigIntDecimal128(c)
		if !ok {
			e.inexact = true
			return e
		}
		e.lit = &plan.Literal{Value: &plan.Literal_Decimal128Val{Decimal128Val: &plan.Decimal128{A: int64(x.B0_63), B: int64(x.B64_127)}}}
		e.val = types.Decimal128ToFloat64(x, e.dataScale)
	}
	e.scale = e.dataScale
	return e
}

func abs64(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}

// decimal128BigInt is the signed coefficient of a two's complement decimal128.
func decimal128BigInt(x types.Decimal128) *big.Int {
	c := new(big.Int).SetUint64(x.B64_127)
	c.Lsh(c, 64).Or(c, new(big.Int).SetUint64(x.B0_63))
	if x.Sign() {
		c.Sub(c, new(big.Int).Lsh(big.NewInt(1), 128))
	}
	return c
}

// bigIntDecimal128 is the two's complement decimal128 of c, when it fits in 128 bits.
func bigIntDecimal128(c *big.Int) (types.Decimal128, bool) {
	if c.BitLen() > 127 {
		return types.Decimal128{}, false
	}
	u := new(big.Int).Set(c)
	if u.Sign() < 0 {
		u.Add(u, new(big.Int).Lsh(big.NewInt(1), 128))
	}
	mask := new(big.Int).SetUint64(math.MaxUint64)
	lo := new(big.Int).And(u, mask).Uint64()
	hi := new(big.Int).Rsh(u, 64).Uint64()
	return types.Decimal128{B0_63: lo, B64_127: hi}, true
}

// filterColumnScale is the scale of the column a range filter compares.
func filterColumnScale(expr *plan.Expr) (int32, bool) {
	for _, arg := range expr.GetF().GetArgs() {
		if arg.GetCol() != nil {
			return arg.Typ.Scale, true
		}
	}
	return 0, false
}

// decimalStatsHideSteps reports whether a bound of a range on a decimal column can fall on
// either side of the decimal that a min or max statistic was rounded from. The float64 of a
// decimal does not decrease as the decimal grows, so a bound whose float64 differs from the
// statistic is on one side of every decimal that rounds to it. A bound whose float64 equals
// the statistic is itself such a decimal, and decides only when the next decimal on the
// side its comparison excludes rounds elsewhere: d > L and d <= L look at L plus one step,
// d >= L and d < L at L minus one step.
func decimalStatsHideSteps(typ types.T, min, max float64, lower, upper rangeEndpoint) bool {
	// typeswitch:partial decimal256 range literals never reach here: getDecimalLiteralValue rejects them first
	if typ != types.T_decimal64 && typ != types.T_decimal128 {
		return false
	}
	for i, e := range []rangeEndpoint{lower, upper} {
		if !e.set {
			continue
		}
		for _, stat := range []float64{min, max} {
			if !decimalFloatMonotone(e) {
				if e.val == stat || !decimal128SideProven(e, stat) {
					return true
				}
				continue
			}
			if e.val == stat && decimalNeighbourShares(e, (i == 0) != e.inclusive) {
				return true
			}
		}
	}
	return false
}

// decimalFloatMonotone reports whether the float64 conversion is non-decreasing around the
// endpoint's literal: always for decimal64; for decimal128 while the high word of the
// coefficient's magnitude is below 2^53, so that it converts exactly.
func decimalFloatMonotone(e rangeEndpoint) bool {
	v, ok := e.lit.GetValue().(*plan.Literal_Decimal128Val)
	if !ok {
		return true
	}
	x := types.Decimal128{B0_63: uint64(v.Decimal128Val.A), B64_127: uint64(v.Decimal128Val.B)}
	if x.Sign() {
		x = x.Minus()
	}
	return x.B64_127 < 1<<53
}

// decimal128SideProven reports, for a decimal128 literal whose float64 differs from stat,
// whether every decimal whose float64 is stat lies on the side of the literal that their
// float64s show. Within one high word the float64 does not decrease as the low word grows,
// so a coefficient with the literal's high word converts on the literal's side of the
// literal's own float64. A coefficient with a higher high word converts to at least that
// of the next high word with a zero low word, and one with a lower high word to at most
// that of the previous high word with an all-ones low word.
func decimal128SideProven(e rangeEndpoint, stat float64) bool {
	v, ok := e.lit.GetValue().(*plan.Literal_Decimal128Val)
	if !ok {
		return false
	}
	x := types.Decimal128{B0_63: uint64(v.Decimal128Val.A), B64_127: uint64(v.Decimal128Val.B)}
	neg := x.Sign()
	val := e.val
	if neg {
		x = x.Minus()
		val, stat = -val, -stat
	}
	if stat < 0 {
		// stat and the literal have opposite signs
		return true
	}
	if val > stat {
		next := types.Decimal128ToFloat64(types.Decimal128{B64_127: x.B64_127 + 1}, e.scale)
		return next > stat
	}
	if x.B64_127 == 0 {
		return true
	}
	prev := types.Decimal128ToFloat64(types.Decimal128{B0_63: math.MaxUint64, B64_127: x.B64_127 - 1}, e.scale)
	return prev < stat
}

// decimalNeighbourShares reports whether the decimal one step above (up) or below the
// endpoint's literal, at the literal's scale, has the endpoint's float64.
func decimalNeighbourShares(e rangeEndpoint, up bool) bool {
	step := int64(-1)
	if up {
		step = 1
	}
	switch v := e.lit.GetValue().(type) {
	case *plan.Literal_Decimal64Val:
		c := v.Decimal64Val.A
		if up && c == math.MaxInt64 || !up && c == math.MinInt64 {
			return false
		}
		return types.Decimal64ToFloat64(types.Decimal64(c+step), e.scale) == e.val
	case *plan.Literal_Decimal128Val:
		c := decimal128BigInt(types.Decimal128{B0_63: uint64(v.Decimal128Val.A), B64_127: uint64(v.Decimal128Val.B)})
		n, ok := bigIntDecimal128(c.Add(c, big.NewInt(step)))
		return ok && types.Decimal128ToFloat64(n, e.scale) == e.val
	}
	return true
}

// integerStatsDomain is the range of values an integer-like column can hold.
func integerStatsDomain(typ types.T) (*big.Int, *big.Int) {
	// typeswitch:partial only the unsigned integers differ from the signed 64-bit domain
	switch typ {
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		return new(big.Int), new(big.Int).SetUint64(math.MaxUint64)
	}
	return big.NewInt(math.MinInt64), big.NewInt(math.MaxInt64)
}

// statsBoundCandidates returns the smallest and largest integers of [domainLo, domainHi]
// whose float64 is bound: bound itself below 2^53, and the integers that round to it past.
func statsBoundCandidates(bound float64, domainLo, domainHi *big.Int) (*big.Int, *big.Int, bool) {
	if math.IsInf(bound, 0) || math.Trunc(bound) != bound {
		return nil, nil, false
	}
	var lo, hi *big.Int
	if math.Abs(bound) < maxExactStatsValue {
		lo, _ = exactBigFloat(bound).Int(nil)
		hi = new(big.Int).Set(lo)
	} else {
		l, h := roundedStatsBoundIntegers(bound)
		lo, _ = l.Int(nil)
		hi, _ = h.Int(nil)
	}
	if lo.Cmp(domainLo) < 0 {
		lo = new(big.Int).Set(domainLo)
	}
	if hi.Cmp(domainHi) > 0 {
		hi = new(big.Int).Set(domainHi)
	}
	return lo, hi, lo.Cmp(hi) <= 0
}

// endpointExactValue is the exact value of an integer-like column's range literal: the
// literal's integer, or its float64 when that holds the literal exactly.
func endpointExactValue(typ types.T, e rangeEndpoint) (*big.Float, bool) {
	if e.inexact {
		return nil, false
	}
	if e.lit != nil {
		switch v := e.lit.Value.(type) {
		case *plan.Literal_U64Val:
			return new(big.Float).SetPrec(256).SetUint64(v.U64Val), true
		case *plan.Literal_U32Val:
			return new(big.Float).SetPrec(256).SetUint64(uint64(v.U32Val)), true
		case *plan.Literal_U16Val:
			return new(big.Float).SetPrec(256).SetUint64(uint64(v.U16Val)), true
		case *plan.Literal_U8Val:
			return new(big.Float).SetPrec(256).SetUint64(uint64(v.U8Val)), true
		}
		if n, ok := literalInt64(e.lit); ok {
			return new(big.Float).SetPrec(256).SetInt64(n), true
		}
	}
	if !math.IsInf(e.val, 0) && (e.exact(typ) || math.Abs(e.val) < maxExactStatsValue) {
		return exactBigFloat(e.val), true
	}
	return nil, false
}

// literalInt64 is a signed integer or temporal literal's value.
func literalInt64(l *plan.Literal) (int64, bool) {
	switch v := l.Value.(type) {
	case *plan.Literal_I64Val:
		return v.I64Val, true
	case *plan.Literal_I32Val:
		return int64(v.I32Val), true
	case *plan.Literal_I16Val:
		return int64(v.I16Val), true
	case *plan.Literal_I8Val:
		return int64(v.I8Val), true
	case *plan.Literal_Dateval:
		return int64(v.Dateval), true
	case *plan.Literal_Timeval:
		return v.Timeval, true
	case *plan.Literal_Datetimeval:
		return v.Datetimeval, true
	case *plan.Literal_Timestampval:
		return v.Timestampval, true
	}
	return 0, false
}

func bigFloorInt(x *big.Float) *big.Int {
	i, _ := bigFloor(x).Int(nil)
	return i
}

func bigCeilInt(x *big.Float) *big.Int {
	i, _ := bigCeil(x).Int(nil)
	return i
}

func estimateFilterWeight(expr *plan.Expr, w float64) float64 {
	if expr == nil || expr.GetF() == nil {
		return 0 //something error
	}
	if expr.GetF().Func.ObjName == "prefix_in" || expr.GetF().Func.ObjName == "prefix_eq" || expr.GetF().Func.ObjName == "prefix_between" || expr.GetF().Func.ObjName == "prefix_in_range" {
		return 0 //make prefix_in and prefix_eq always the first filter
	}
	switch oid := types.T(expr.Typ.Id); {
	case oid.IsDecimal():
		// a decimal costs its size in bytes
		w += float64(oid.TypeLen())
	case oid == types.T_float32, oid == types.T_float64:
		w += 8
	case oid == types.T_char, oid == types.T_varchar, oid == types.T_text:
		if expr.Typ.Width < types.VarlenaInlineSize {
			w += 1
		} else {
			w += float64(expr.Typ.Width)
		}
	case oid == types.T_json, oid == types.T_datalink:
		w += 32
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_F:
		funcImpl := exprImpl.F
		objName := funcImpl.Func.GetObjName()
		switch objName {
		case "like":
			w += 32
		case "cast":
			w += 8
		case "in":
			w += 3
		case "or":
			w += 8
		case "<>", "!=":
			w += 2
		case "<", "<=":
			w += 1.5
		default:
			w += 1
		}
		if strings.HasPrefix(objName, "json_") {
			w += 512
		}
		for _, child := range exprImpl.F.Args {
			w += estimateFilterWeight(child, 0)
		}
	}
	return w
}

// Short varlen values are commonly cheaper to fetch with the predicate
// columns in one I/O. For bounded values, use the logical payload of a full
// object block instead of a field-width-only cutoff. A 96-byte value in the
// standard 8192-row block represents 768 KiB, which is large enough to avoid
// eagerly copying the whole output column for a selective filter. Unbounded
// payload types are always candidates.
const lateMaterializationMinVarlenBlockBytes = 768 << 10

// IsLateMaterializationCandidate reports whether a column can benefit from selected-row reads.
func IsLateMaterializationCandidate(typ plan.Type) bool {
	switch types.T(typ.Id) {
	case types.T_text,
		types.T_blob,
		types.T_json,
		types.T_datalink,
		types.T_geometry,
		types.T_geometry32,
		types.T_array_float32,
		types.T_array_float64,
		types.T_array_bf16,
		types.T_array_float16,
		types.T_array_int8,
		types.T_array_uint8,
		types.T_array_float8,
		types.T_array_float4:
		return true
	case types.T_char, types.T_varchar, types.T_binary, types.T_varbinary:
		return typ.Width > 0 &&
			int64(typ.Width)*int64(objectio.BlockMaxRows) >= lateMaterializationMinVarlenBlockBytes
	default:
		return false
	}
}

// estimateScanFilterBlockSelectivity returns the scan estimate and the
// original estimate used to decide whether to retain the pruning predicate.
// The caller has checked zonemap support for the entire tree.
func estimateScanFilterBlockSelectivity(expr *plan.Expr, tableDef *plan.TableDef, s *pb.StatsInfo, builder *QueryBuilder) (scan, pruning float64) {
	col := extractColRefInFilter(expr)
	pruning = estimateColumnBlockSelectivity(expr, tableDef, s, col)
	fn := expr.GetF().GetFunc().GetObjName()
	if pruning >= 1 || fn != "and" && fn != "or" {
		return pruning, pruning
	}
	colName := tableDef.Cols[col.ColPos].Name
	// Row selectivity is already a useful proxy for blocks on ordered data.
	if util.GetSortOrder(tableDef, col.ColPos) >= 0 || getOverlap(s, colName) < overlapThreshold/3 ||
		!exprOnlyReferencesColumns(expr, col.RelPos, map[int32]struct{}{col.ColPos: {}}) {
		return pruning, pruning
	}
	return max(pruning, estimateScanBranchBlockSelectivity(expr, colName, s, builder)), pruning
}

// Branches share one column and one zonemap capability check. Compose their
// estimates without reclassifying the subtrees or recomputing Boolean row estimates.
func estimateScanBranchBlockSelectivity(expr *plan.Expr, colName string, s *pb.StatsInfo, builder *QueryBuilder) float64 {
	fn := expr.GetF()
	op := fn.GetFunc().GetObjName()
	switch op {
	case "and":
		selectivity := 1.0
		for _, arg := range fn.Args {
			selectivity = min(selectivity, estimateScanBranchBlockSelectivity(arg, colName, s, builder))
		}
		return selectivity
	case "or":
		selectivity := 0.0
		for _, arg := range fn.Args {
			selectivity += estimateScanBranchBlockSelectivity(arg, colName, s, builder)
			if selectivity >= 1 {
				return 1
			}
		}
		return selectivity
	}
	if extractColRefInFilter(expr) == nil {
		return 1
	}
	sel := estimateExprSelectivity(expr, builder, s)
	if op == "between" || op == "in_range" {
		sel = rangeScanBoundSelectivity(fn, s, colName, sel)
	}
	return calcBlockSelectivityUsingShuffleRange(s, colName, expr, sel)
}

// A block intersects [lo, hi] if blockMax >= lo and blockMin <= hi.
// Use the more selective bound, just as for the explicit conjunction.
func rangeScanBoundSelectivity(fn *plan.Function, s *pb.StatsInfo, colName string, fallback float64) float64 {
	if s == nil || fn.Args[0].GetCol() == nil {
		return fallback
	}
	minValue, hasMin := s.MinValMap[colName]
	maxValue, hasMax := s.MaxValMap[colName]
	typ := types.T(fn.Args[0].Typ.Id)
	lo, hasLo := rangeLiteralAsFloat64(fn.Args[1], typ)
	hi, hasHi := rangeLiteralAsFloat64(fn.Args[2], typ)
	if !hasMin || !hasMax || maxValue < minValue || !hasLo || !hasHi || lo > hi {
		return fallback
	}
	var open uint32
	if lo == hi {
		if !rangeLiteralsIncreaseOnFloatTie(fn.Args[1], fn.Args[2]) {
			return fallback
		}
		// Both distinct endpoints fall in one statistics bucket. An open
		// bound cannot exclude that bucket on the strength of its float64 value.
	} else if len(fn.Args) == 4 {
		open = fn.Args[3].GetLit().GetU8Val()
	}
	// A block may hold a value of the range unless the statistics prove it cannot.
	colScale := fn.Args[0].Typ.Scale
	lower := rangeSelectivity(typ, minValue, maxValue, rangeEndpoint{set: true, inclusive: open&1 == 0,
		val: lo, lit: fn.Args[1].GetLit(), scale: fn.Args[1].Typ.Scale, dataScale: colScale, hasDataScale: true}, rangeEndpoint{}, 1)
	upper := rangeSelectivity(typ, minValue, maxValue, rangeEndpoint{}, rangeEndpoint{set: true,
		inclusive: open&2 == 0, val: hi, lit: fn.Args[2].GetLit(), scale: fn.Args[2].Typ.Scale, dataScale: colScale, hasDataScale: true}, 1)
	return min(lower, upper)
}

// Both literals have been decoded in the column domain. Only these types can
// have distinct ordered values with the same float64 representation.
func rangeLiteralsIncreaseOnFloatTie(lo, hi *plan.Expr) bool {
	rhs := hi.GetLit()
	switch lhs := lo.GetLit().Value.(type) {
	case *plan.Literal_I64Val:
		return lhs.I64Val < rhs.GetI64Val()
	case *plan.Literal_U64Val:
		return lhs.U64Val < rhs.GetU64Val()
	case *plan.Literal_Timeval:
		return lhs.Timeval < rhs.GetTimeval()
	case *plan.Literal_Datetimeval:
		return lhs.Datetimeval < rhs.GetDatetimeval()
	case *plan.Literal_Timestampval:
		return lhs.Timestampval < rhs.GetTimestampval()
	case *plan.Literal_Decimal64Val, *plan.Literal_Decimal128Val:
		l, ls, lok := exactDecimalCoefficient(lo)
		r, rs, rok := exactDecimalCoefficient(hi)
		return lok && rok && types.CompareDecimal256WithScale(l, r, ls, rs) < 0
	}
	return false
}

// harsh estimate of block selectivity, will improve it in the future
func estimateFilterBlockSelectivity(ctx context.Context, expr *plan.Expr, tableDef *plan.TableDef, s *pb.StatsInfo) float64 {
	if !ExprIsZonemappable(ctx, expr) {
		return 1
	}
	return estimateColumnBlockSelectivity(expr, tableDef, s, extractColRefInFilter(expr))
}

func estimateColumnBlockSelectivity(expr *plan.Expr, tableDef *plan.TableDef, s *pb.StatsInfo, col *plan.ColRef) float64 {
	if col != nil && col.ColPos >= 0 && int(col.ColPos) < len(tableDef.Cols) {
		sortOrder := util.GetSortOrder(tableDef, col.ColPos)
		blocksel := calcBlockSelectivityUsingShuffleRange(s, tableDef.Cols[col.ColPos].Name, expr, expr.Selectivity)
		switch sortOrder {
		case 0:
			blocksel = math.Min(blocksel, 0.2)
		case 1:
			blocksel = math.Min(blocksel, 0.5)
		case 2:
			blocksel = math.Min(blocksel, 0.7)
		}
		return blocksel
	}
	return 1
}

func sortFilterListByStats(ctx context.Context, nodeID int32, builder *QueryBuilder) {
	node := builder.qry.Nodes[nodeID]
	if len(node.Children) > 0 {
		for _, child := range node.Children {
			sortFilterListByStats(ctx, child, builder)
		}
	}
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if node.ObjRef != nil && len(node.FilterList) >= 1 {
			// Use a STABLE sort with a strict comparator, deliberately not a plain
			// (unstable) sort. Filter evaluation order is semantically significant
			// here: it decides which predicate a vector/IVF index probes with (see
			// #25639) and which value a runtime bool error reports. A stable sort
			// keeps equal-cost filters in their original, as-written relative order,
			// which is a deterministic and well-defined tie order; an unstable sort
			// would reorder equal-cost filters arbitrarily and make those results
			// depend on the sort implementation's internals.
			slices.SortStableFunc(node.FilterList, func(a, b *plan.Expr) int {
				cost1 := estimateFilterWeight(a, 0) * a.Selectivity
				cost2 := estimateFilterWeight(b, 0) * b.Selectivity
				return cmp.Compare(cost1, cost2)
			})
		}
	}
}

// residualFilterRows estimates the rows that pass the filters left above a join
// and the share of the input they are. Such filters are hard to estimate, so 5%
// is assumed. "a <> b" alone drops few rows, though: taking it for selective
// makes a join above it hash its larger input.
func (builder *QueryBuilder) residualFilterRows(node *plan.Node) (rows, selectivity float64) {
	input := builder.qry.Nodes[node.Children[0]]
	if len(node.FilterList) == 0 {
		return input.Stats.Outcnt * 0.05, 0.05
	}
	selectivity = 1
	for _, filter := range node.FilterList {
		fn := filter.GetF()
		if fn == nil || (fn.Func.ObjName != "<>" && fn.Func.ObjName != "!=") {
			return input.Stats.Outcnt * 0.05, 0.05
		}
		selectivity *= estimateExprSelectivity(filter, builder, nil)
	}
	selectivity = max(selectivity, 0.05)
	return builder.uniqueKeyRowBound(node.Children[0]) * selectivity, selectivity
}

// uniqueKeyRowBound lowers a node's row estimate where INNER joins read a table
// by a complete unique key: each row of the other input finds at most one row.
// The ordinary estimate of such a join is as large as the table until runtime
// filters are planned, after the hash sides are chosen.
func (builder *QueryBuilder) uniqueKeyRowBound(nodeID int32) float64 {
	node := builder.qry.Nodes[nodeID]
	rows := node.Stats.Outcnt
	switch node.NodeType {
	case plan.Node_FILTER, plan.Node_PROJECT:
		if len(node.Children) == 1 {
			rows = min(rows, builder.uniqueKeyRowBound(node.Children[0]))
		}
	case plan.Node_JOIN:
		if node.JoinType != plan.Node_INNER {
			break
		}
		keys := make(map[int32][]int32, 2)
		for _, condition := range node.OnList {
			if ok, first, second := checkStrictJoinPred(condition); ok {
				keys[first.RelPos] = append(keys[first.RelPos], first.ColPos)
				keys[second.RelPos] = append(keys[second.RelPos], second.ColPos)
			}
		}
		for i, childID := range node.Children {
			scan := builder.qry.Nodes[childID]
			if scan.NodeType == plan.Node_TABLE_SCAN && scan.TableDef != nil && len(scan.BindingTags) > 0 &&
				scanUniqueOn(scan, keys[scan.BindingTags[0]]) {
				rows = min(rows, builder.uniqueKeyRowBound(node.Children[1-i]))
			}
		}
	}
	return rows
}

// fewKeysJoinRows bounds an INNER join whose smaller input has far fewer rows
// than the larger input has distinct join keys: each row of the smaller input
// matches only the rows that share its key, |L|*|R|/NDV(key) rows in all. The
// general estimate divides by the smaller input's rows instead, as if its keys
// covered the larger input's, and keeps nearly all of the larger input.
//
// The bound is as good as the smaller input's row count. When that count is an
// underestimate (a skewed key, a chain of joins), the bound carries the error
// to every join above it. Join ordering compares whole subtrees by these
// counts, so it keeps the general estimate: an ordering built on a compounded
// underestimate can read a large input with no filter at all. So do the
// rewrites before it, which shape its input, including the order of the inputs
// of INNER joins. The side recorded for an outer, SEMI or ANTI join, and the
// decisions made after ordering (build side, shuffle, runtime filters,
// aggregation placement) use the bound; each of them reads one join's inputs.
//
// DML plans keep the general estimate: index maintenance sizes its own key
// filters from it.
func fewKeysJoinRows(node *plan.Node, builder *QueryBuilder, leftStats, rightStats *plan.Stats) float64 {
	if builder.qry.StmtType != plan.Query_SELECT || builder.orderingJoins {
		return math.Inf(1)
	}
	large, small := 0, 1
	if leftStats.Outcnt < rightStats.Outcnt {
		large, small = 1, 0
	}
	stats := [2]*plan.Stats{leftStats, rightStats}
	largeRows, smallRows := stats[large].Outcnt, stats[small].Outcnt
	largeTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(node.Children[large]) {
		largeTags[tag] = true
	}
	ndv := 0.0
	for _, pred := range node.OnList {
		f := pred.GetF()
		if f == nil || len(f.Args) != 2 || !IsEqualFunc(f.Func.GetObj()) {
			continue
		}
		for _, arg := range f.Args {
			if containsOnlyTags(arg, largeTags) {
				ndv = math.Max(ndv, math.Min(getExprNdv(arg, builder), largeRows))
			}
		}
	}
	if smallRows < 1 || ndv < smallRows*10 {
		return math.Inf(1)
	}
	return largeRows * smallRows / ndv
}

// residualInequalityBuildCapacityBound separates join-order cardinality from the
// capacity envelope used to select a spillable hash-build topology. Residual
// inequality filters currently use a heuristic 5% selectivity, but != and <>
// can retain nearly every input row. When such a filter is the direct build
// child, its input cardinality is a more conservative planning bound that does
// not require accurate predicate statistics.
func residualInequalityBuildCapacityBound(nodeID int32, builder *QueryBuilder) (float64, bool) {
	return ResidualInequalityBuildCapacityBound(builder.qry, nodeID)
}

// ResidualInequalityBuildCapacityBound is the same prefilter risk estimate
// used by shuffle admission, exposed to physical-plan review after remapping.
// It is conditional on the input cardinality estimate, not an actual row cap.
func ResidualInequalityBuildCapacityBound(query *plan.Query, nodeID int32) (float64, bool) {
	if query == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) {
		return 0, false
	}
	node := query.Nodes[nodeID]
	if node == nil || node.Stats == nil {
		return 0, false
	}
	cardinality := node.Stats.Outcnt
	if node.NodeType != plan.Node_FILTER || len(node.Children) != 1 ||
		!containsResidualInequality(node.FilterList) {
		return 0, false
	}
	if node.Children[0] < 0 || int(node.Children[0]) >= len(query.Nodes) {
		return 0, false
	}
	child := query.Nodes[node.Children[0]]
	if child != nil && child.Stats != nil && child.Stats.Outcnt > cardinality {
		return child.Stats.Outcnt, true
	}
	return cardinality, true
}

func containsResidualInequality(filters []*plan.Expr) bool {
	for _, filter := range filters {
		if containsInequalityExpr(filter) {
			return true
		}
	}
	return false
}

func containsInequalityExpr(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	switch fn.Func.ObjName {
	case "!=", "<>":
		return true
	case "and", "or":
		for _, arg := range fn.Args {
			if containsInequalityExpr(arg) {
				return true
			}
		}
	}
	return false
}

func ReCalcNodeStats(nodeID int32, builder *QueryBuilder, recursive bool, leafNode bool, needResetHashMapStats bool) {
	if builder.isViewSchemaMemoScan(nodeID) {
		return
	}
	node := builder.qry.Nodes[nodeID]
	if recursive {
		if len(node.Children) > 0 {
			for _, child := range node.Children {
				ReCalcNodeStats(child, builder, recursive, leafNode, needResetHashMapStats)
			}
		}
	}

	var leftStats, rightStats, childStats *Stats
	if len(node.Children) == 1 {
		childStats = builder.qry.Nodes[node.Children[0]].Stats
	} else if len(node.Children) == 2 {
		leftStats = builder.qry.Nodes[node.Children[0]].Stats
		rightStats = builder.qry.Nodes[node.Children[1]].Stats
	}

	if node.Stats == nil {
		if node.NodeType != plan.Node_EXTERNAL_SCAN && node.NodeType != plan.Node_TABLE_SCAN {
			node.Stats = DefaultStats()
		}
	}

	switch node.NodeType {
	case plan.Node_JOIN:
		if needResetHashMapStats {
			resetHashMapStats(node.Stats)
		}
		if node.Stats.HashmapStats.Shuffle {
			return //dont calc shuffle nodes again
		}

		ndv := math.Min(leftStats.Outcnt, rightStats.Outcnt)
		if ndv < 1 {
			ndv = 1
		}
		leftSelectivity := clampSelectivity(leftStats.Selectivity, 1)
		rightSelectivity := clampSelectivity(rightStats.Selectivity, 1)
		selectivity := estimateJoinSelectivity(leftSelectivity, rightSelectivity)
		selectivity_out := andSelectivity(leftSelectivity, rightSelectivity)

		for _, pred := range node.OnList {
			if node.JoinType == plan.Node_DEDUP && node.IsRightJoin {
				pred.Ndv = leftStats.Outcnt
			} else if pred.Ndv <= 0 {
				pred.Ndv = getExprNdv(pred, builder)
			}
		}

		switch node.JoinType {
		case plan.Node_INNER:
			// Outcnt already includes filters on each input. A cartesian
			// product has no join-key NDV or additional join selectivity;
			// in particular, an empty input must keep its zero result.
			outcnt := leftStats.Outcnt * rightStats.Outcnt
			if len(node.OnList) > 0 {
				outcnt = outcnt / ndv * selectivity
				if outcnt < rightStats.Outcnt && leftStats.Selectivity > 0.95 {
					outcnt = rightStats.Outcnt
				}
				if builder.probeFilteredByOwnRuntimeFilter(node) {
					outcnt = leftStats.Outcnt
				}
				if rows, ok := singleRowEquiJoinRows(node, builder, leftStats, rightStats); ok {
					outcnt = math.Min(outcnt, rows)
				}
				outcnt = math.Min(outcnt, fewKeysJoinRows(node, builder, leftStats, rightStats))
			}
			if exact, ok := estimateExactJoinRows(node, builder); ok {
				outcnt = exact
			}
			node.Stats.Outcnt = outcnt
			node.Stats.Cost = leftStats.Cost + rightStats.Cost
			node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
			node.Stats.Selectivity = selectivity_out
			node.Stats.BlockNum = leftStats.BlockNum

		case plan.Node_LEFT, plan.Node_ASOF, plan.Node_ASOF_LEFT:
			node.Stats.Outcnt = leftStats.Outcnt
			node.Stats.Cost = leftStats.Cost + rightStats.Cost
			node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
			node.Stats.Selectivity = selectivity_out
			node.Stats.BlockNum = leftStats.BlockNum

		case plan.Node_RIGHT:
			node.Stats.Outcnt = rightStats.Outcnt
			node.Stats.Cost = leftStats.Cost + rightStats.Cost
			node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
			node.Stats.Selectivity = selectivity
			node.Stats.BlockNum = leftStats.BlockNum

		case plan.Node_DEDUP:
			if !node.IsRightJoin {
				node.Stats.Outcnt = rightStats.Outcnt
				node.Stats.Cost = leftStats.Cost + rightStats.Cost
				node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
				node.Stats.Selectivity = selectivity
				node.Stats.BlockNum = leftStats.BlockNum
			} else {
				node.Stats.Outcnt = leftStats.Outcnt
				node.Stats.Cost = leftStats.Cost + rightStats.Cost
				node.Stats.HashmapStats.HashmapSize = leftStats.Outcnt
				node.Stats.Selectivity = selectivity
				node.Stats.BlockNum = rightStats.BlockNum
			}

		case plan.Node_OUTER:
			node.Stats.Outcnt = leftStats.Outcnt + rightStats.Outcnt
			node.Stats.Cost = leftStats.Cost + rightStats.Cost
			node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
			node.Stats.Selectivity = selectivity_out
			node.Stats.BlockNum = leftStats.BlockNum

		case plan.Node_SEMI:
			node.Stats.Outcnt = estimateSemiJoinOutcnt(node, builder, node.Children[0], node.Children[1], leftStats, rightStats)
			node.Stats.Cost = leftStats.Cost + rightStats.Cost
			node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
			node.Stats.Selectivity = leftSelectivity * safeSelectivityRatio(node.Stats.Outcnt, leftStats.Outcnt)
			node.Stats.BlockNum = leftStats.BlockNum

		case plan.Node_INDEX:
			node.Stats.Outcnt = leftStats.Outcnt * selectivity
			node.Stats.Cost = leftStats.Cost + rightStats.Cost
			node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
			node.Stats.Selectivity = selectivity_out
			node.Stats.BlockNum = leftStats.BlockNum

		case plan.Node_ANTI:
			if builder.outerAntiPlanningDisabled() {
				node.Stats.Outcnt = leftStats.Outcnt * (1 - rightSelectivity) * 0.5
			} else {
				node.Stats.Outcnt = estimateAntiJoinOutcnt(
					node, builder, node.Children[0], node.Children[1], leftStats, rightStats)
			}
			node.Stats.Cost = leftStats.Cost + rightStats.Cost
			node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
			node.Stats.Selectivity = selectivity_out
			node.Stats.BlockNum = leftStats.BlockNum

		case plan.Node_SINGLE, plan.Node_MARK:
			node.Stats.Outcnt = leftStats.Outcnt
			node.Stats.Cost = leftStats.Cost + rightStats.Cost
			node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
			node.Stats.Selectivity = selectivity_out
			node.Stats.BlockNum = leftStats.BlockNum

		case plan.Node_L2: //L2 join is very time-consuming, increase the cost to get more dop
			node.Stats.Outcnt = leftStats.Outcnt
			node.Stats.Cost = (leftStats.Cost + rightStats.Cost) * 8
			node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
			node.Stats.Selectivity = selectivity_out
			node.Stats.BlockNum = int32(min(int64(leftStats.BlockNum)*8, int64(math.MaxInt32)))
		}

	case plan.Node_AGG:
		if needResetHashMapStats {
			resetHashMapStats(node.Stats)
		}
		if len(node.GroupBy) > 0 {
			incnt := childStats.Outcnt
			outcnt := 1.0
			for i, groupby := range node.GroupBy {
				ndv := getExprNdv(groupby, builder)
				if ndv > 1 {
					groupby.Ndv = ndv
					if isPhysicalGroupByKey(node, i) {
						outcnt *= ndv
					}
				}
			}
			builder.boundDeterminedGroupNDVs(node)
			if outcnt > incnt {
				outcnt = math.Min(incnt, outcnt*math.Pow(childStats.Selectivity, 0.8))
			}
			outcnt = builder.capSingleBindingGroupingSets(node, outcnt)
			node.Stats.Outcnt = outcnt
			node.Stats.Cost = incnt + outcnt
			node.Stats.HashmapStats.HashmapSize = outcnt
			node.Stats.Selectivity = 1
			if len(node.FilterList) > 0 {
				node.Stats.Outcnt *= 0.0001
				node.Stats.Selectivity *= 0.0001
			}
		} else {
			node.Stats.Outcnt = 1
			node.Stats.Cost = childStats.Cost
			node.Stats.HashmapStats.HashmapSize = 1
			node.Stats.Selectivity = 1
		}
		node.Stats.BlockNum = estimatedBlocks(childStats.Outcnt / objectio.BlockMaxRows)

	case plan.Node_UNION:
		if needResetHashMapStats {
			resetHashMapStats(node.Stats)
		}
		node.Stats.Outcnt = (leftStats.Outcnt + rightStats.Outcnt) * 0.7
		node.Stats.Cost = leftStats.Outcnt + rightStats.Outcnt
		node.Stats.Selectivity = 1
		node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
		node.Stats.BlockNum = leftStats.BlockNum

	case plan.Node_UNION_ALL:
		node.Stats.Outcnt = leftStats.Outcnt + rightStats.Outcnt
		node.Stats.Cost = leftStats.Outcnt + rightStats.Outcnt
		node.Stats.Selectivity = 1
		node.Stats.BlockNum = leftStats.BlockNum

	case plan.Node_INTERSECT:
		if needResetHashMapStats {
			resetHashMapStats(node.Stats)
		}
		node.Stats.Outcnt = math.Min(leftStats.Outcnt, rightStats.Outcnt) * 0.5
		node.Stats.Cost = leftStats.Outcnt + rightStats.Outcnt
		node.Stats.Selectivity = 1
		node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
		node.Stats.BlockNum = leftStats.BlockNum

	case plan.Node_INTERSECT_ALL:
		if needResetHashMapStats {
			resetHashMapStats(node.Stats)
		}
		node.Stats.Outcnt = math.Min(leftStats.Outcnt, rightStats.Outcnt) * 0.7
		node.Stats.Cost = leftStats.Outcnt + rightStats.Outcnt
		node.Stats.Selectivity = 1
		node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
		node.Stats.BlockNum = leftStats.BlockNum

	case plan.Node_MINUS:
		if needResetHashMapStats {
			resetHashMapStats(node.Stats)
		}
		minus := math.Max(leftStats.Outcnt, rightStats.Outcnt) - math.Min(leftStats.Outcnt, rightStats.Outcnt)
		node.Stats.Outcnt = minus * 0.5
		node.Stats.Cost = leftStats.Outcnt + rightStats.Outcnt
		node.Stats.Selectivity = 1
		node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
		node.Stats.BlockNum = leftStats.BlockNum

	case plan.Node_MINUS_ALL:
		if needResetHashMapStats {
			resetHashMapStats(node.Stats)
		}
		minus := math.Max(leftStats.Outcnt, rightStats.Outcnt) - math.Min(leftStats.Outcnt, rightStats.Outcnt)
		node.Stats.Outcnt = minus * 0.7
		node.Stats.Cost = leftStats.Outcnt + rightStats.Outcnt
		node.Stats.Selectivity = 1
		node.Stats.HashmapStats.HashmapSize = rightStats.Outcnt
		node.Stats.BlockNum = leftStats.BlockNum

	case plan.Node_VALUE_SCAN:
		if node.RowsetData != nil {
			rowCount := float64(node.RowsetData.RowCount)
			node.Stats.TableCnt = rowCount
			node.Stats.BlockNum = int32(rowCount/float64(options.DefaultBlockMaxRows) + 1)
			node.Stats.Cost = rowCount
			node.Stats.Outcnt = rowCount
			node.Stats.Selectivity = 1
		} else if node.TableDef == nil && len(node.Children) == 0 {
			// The executor supplies one dummy row for no-FROM/DUAL input.
			node.Stats.TableCnt = 1
			node.Stats.Cost = 1
			node.Stats.Outcnt = 1
			node.Stats.Selectivity = 1
			node.Stats.BlockNum = 1
		}

	case plan.Node_VECTOR_QUERY_TOP:
		node.Stats = DeepCopyStats(builder.qry.Nodes[node.Children[1]].Stats)
		node.Stats.ForceOneCN = true

	case plan.Node_VECTOR_QUERY_SOURCE:
		node.Stats = DefaultStats()
		node.Stats.Outcnt = 1
		node.Stats.TableCnt = 1
		node.Stats.Selectivity = 1

	case plan.Node_SINK_SCAN:
		sourceNode := builder.qry.Steps[node.GetSourceStep()[0]]
		node.Stats = builder.qry.Nodes[sourceNode].Stats

	case plan.Node_RECURSIVE_SCAN:
		sourceNode := builder.qry.Steps[node.GetSourceStep()[0]]
		node.Stats = builder.qry.Nodes[sourceNode].Stats

	case plan.Node_EXTERNAL_SCAN:
		//calc for external scan is heavy, avoid recalc of this
		if node.Stats == nil || node.Stats.TableCnt == 0 {
			node.Stats = getExternalStats(node, builder)
		}

	case plan.Node_TABLE_SCAN:
		//calc for scan is heavy. use leafNode to judge if scan need to recalculate
		if node.ObjRef != nil && leafNode {
			if builder.isRestore {
				node.Stats = DefaultHugeStats()
			} else {
				if len(node.BindingTags) > 0 {
					builder.tag2Table[node.BindingTags[0]] = node.TableDef
				}
				newStats := calcScanStats(node, builder)
				if needResetHashMapStats {
					resetHashMapStats(newStats)
				}
				node.Stats = newStats
			}
		}

	case plan.Node_FILTER:
		rows, selectivity := builder.residualFilterRows(node)
		node.Stats.Outcnt = rows
		if node.Stats.Outcnt < 1 {
			node.Stats.Outcnt = 1
		}
		node.Stats.Cost = childStats.Cost
		node.Stats.Selectivity = selectivity
		node.Stats.BlockNum = childStats.BlockNum

	case plan.Node_ASSERT:
		// ASSERT validates rows without changing cardinality or ordering.
		node.Stats = DeepCopyStats(childStats)

	case plan.Node_FUNCTION_SCAN:
		if !computeFunctionScan(node.TableDef.TblFunc.Name, node.TblFuncExprList, node.Stats) {
			if len(node.Children) > 0 && childStats != nil {
				node.Stats.Outcnt = childStats.Outcnt
				node.Stats.Cost = childStats.Outcnt
				node.Stats.Selectivity = childStats.Selectivity
				node.Stats.BlockNum = childStats.BlockNum
			}
		}

	case plan.Node_INDEX_SEARCH_SCAN:
		// The index plugin computes this leaf's access-path cardinality and cost
		// before join ordering. Recalculation must not replace it with child or
		// synthetic-table statistics.
		if node.Stats == nil {
			node.Stats = DefaultStats()
		}

	case plan.Node_INSERT:
		if len(node.Children) > 0 && childStats != nil {
			node.Stats.BlockNum = childStats.BlockNum
			node.Stats.Outcnt = childStats.Outcnt
			node.Stats.Cost = childStats.Outcnt
			node.Stats.Selectivity = childStats.Selectivity
			node.Stats.Rowsize = GetRowSizeFromTableDef(node.TableDef, true) * 0.8
		}

	case plan.Node_APPLY:
		node.Stats.Outcnt = leftStats.Outcnt
		node.Stats.Cost = leftStats.Outcnt
		node.Stats.Selectivity = leftStats.Selectivity
		node.Stats.BlockNum = leftStats.BlockNum

	default:
		if len(node.Children) > 0 && childStats != nil {
			node.Stats.Outcnt = childStats.Outcnt
			node.Stats.Cost = childStats.Outcnt
			node.Stats.Selectivity = childStats.Selectivity
			node.Stats.BlockNum = childStats.BlockNum
		}
	}

	// LIMIT caps the output cardinality. It never increases an estimate, and a
	// fold failure must not turn into an optimizer panic.
	if node.Limit != nil {
		if node.NodeType == plan.Node_TABLE_SCAN {
			applyScanPaginationToStats(node.Stats, node.Limit, node.Offset, builder)
		} else {
			applyLimitToStats(node.Stats, node.Limit, builder)
		}
	}
}

// reCalcNodeStatsAfterSwap mirrors ReCalcNodeStats recursion after
// swapJoinChildren has changed the physical child order. IsRightJoin is set
// before that swap, so putting this rule in the general stats pass would select
// the wrong preserved side during earlier optimizer phases.
func reCalcNodeStatsAfterSwap(nodeID int32, builder *QueryBuilder, recursive bool, leafNode bool, needResetHashMapStats bool) {
	node := builder.qry.Nodes[nodeID]
	if recursive {
		for _, childID := range node.Children {
			reCalcNodeStatsAfterSwap(childID, builder, true, leafNode, needResetHashMapStats)
		}
	}

	ReCalcNodeStats(nodeID, builder, false, leafNode, needResetHashMapStats)
	if node.NodeType != plan.Node_JOIN || !node.IsRightJoin {
		return
	}

	preservedStats := builder.qry.Nodes[node.Children[1]].Stats
	switch node.JoinType {
	case plan.Node_SINGLE:
		node.Stats.Outcnt = preservedStats.Outcnt
		node.Stats.BlockNum = preservedStats.BlockNum
		node.Stats.Selectivity = preservedStats.Selectivity
	case plan.Node_SEMI:
		matchingStats := builder.qry.Nodes[node.Children[0]].Stats
		node.Stats.Outcnt = estimateSemiJoinOutcnt(node, builder, node.Children[1], node.Children[0], preservedStats, matchingStats)
		node.Stats.Selectivity = clampSelectivity(preservedStats.Selectivity, 1) * safeSelectivityRatio(node.Stats.Outcnt, preservedStats.Outcnt)
		node.Stats.BlockNum = preservedStats.BlockNum
	case plan.Node_ANTI:
		matchingStats := builder.qry.Nodes[node.Children[0]].Stats
		if builder.outerAntiPlanningDisabled() {
			matchingSelectivity := clampSelectivity(matchingStats.Selectivity, 1)
			node.Stats.Outcnt = preservedStats.Outcnt * (1 - matchingSelectivity) * 0.5
		} else {
			node.Stats.Outcnt = estimateAntiJoinOutcnt(
				node, builder, node.Children[1], node.Children[0], preservedStats, matchingStats)
		}
		node.Stats.BlockNum = preservedStats.BlockNum
	default:
		return
	}
	if node.Limit != nil {
		applyLimitToStats(node.Stats, node.Limit, builder)
	}
}

// singleRowEquiJoinRows estimates an inner equi-join whose one input is an
// aggregate without GROUP BY, such as `x = (select max(...))`. The general
// estimate divides by the smaller input and so assumes every row of the other
// input matches; against at most one row the join is a filter `key = value`
// on the other input, estimated as such filters are: 1/NDV of the key, else
// 1%. An input merely estimated at one row (a tiny table) is not enough.
func singleRowEquiJoinRows(node *plan.Node, builder *QueryBuilder, leftStats, rightStats *plan.Stats) (float64, bool) {
	if len(node.Children) != 2 {
		return 0, false
	}
	many, one := leftStats.Outcnt, rightStats.Outcnt
	if !builder.yieldsAtMostOneRow(node.Children[1]) {
		if !builder.yieldsAtMostOneRow(node.Children[0]) {
			return 0, false
		}
		many, one = one, many
	}
	selectivity := 1.0
	for _, pred := range node.OnList {
		f := pred.GetF()
		if f == nil || len(f.Args) != 2 || !IsEqualFunc(f.Func.GetObj()) {
			return 0, false
		}
		if ndv := math.Max(getExprNdv(f.Args[0], builder), getExprNdv(f.Args[1], builder)); ndv >= 1 {
			selectivity *= 1 / ndv
		} else {
			selectivity *= 0.01
		}
	}
	return many * math.Min(one, 1) * selectivity, true
}

// yieldsAtMostOneRow reports whether a node returns at most one row by
// construction: an aggregate without GROUP BY, possibly under projections or
// filters.
func (builder *QueryBuilder) yieldsAtMostOneRow(nodeID int32) bool {
	for nodeID >= 0 && int(nodeID) < len(builder.qry.Nodes) {
		node := builder.qry.Nodes[nodeID]
		switch node.NodeType {
		case plan.Node_AGG:
			return len(node.GroupBy) == 0
		case plan.Node_PROJECT, plan.Node_FILTER:
			if len(node.Children) != 1 {
				return false
			}
			nodeID = node.Children[0]
		default:
			return false
		}
	}
	return false
}

// estimateJoinSelectivity retains the directional filtering heuristic for
// clamped inputs. After a physical swap, the preserved input still comes first.
func estimateJoinSelectivity(preservedSelectivity, matchingSelectivity float64) float64 {
	return clampSelectivity(math.Pow(matchingSelectivity, math.Pow(preservedSelectivity, 0.2)), 1)
}

// Filtering within the matching input is not the probability that a preserved
// key has a match. Use the same overlap uncertainty as ANTI, rather than applying
// the matching input's source-filter ratio a second time.
func estimateSemiJoinOutcnt(node *plan.Node, builder *QueryBuilder, preservedID, matchingID int32, preserved, matching *Stats) float64 {
	rows := math.Max(0, finiteOr(preserved.Outcnt, 0))
	if rows == 0 || matching.Outcnt <= 0 {
		return 0
	}
	if len(node.OnList) == 0 {
		return rows
	}
	// A filtered unique-key dimension has no duplicate-key amplification.
	// Retain the existing dimension-domain estimate for this proven case.
	if antiJoinLeftKeysArePrimaryKey(node, builder, matchingID, preservedID) {
		outcnt := rows * estimateJoinSelectivity(clampSelectivity(preserved.Selectivity, 1), clampSelectivity(matching.Selectivity, 1))
		if antiJoinLeftKeysArePrimaryKey(node, builder, preservedID, matchingID) {
			outcnt = math.Min(outcnt, math.Max(0, finiteOr(matching.Outcnt, 0)))
		}
		return outcnt
	}
	return rows - estimateAntiJoinOutcnt(node, builder, preservedID, matchingID, preserved, matching)
}

// estimateAntiJoinOutcnt estimates how many logical-left rows survive an ANTI
// join. Child selectivity describes filtering within that child; it is not the
// probability that a left join key is present on the right. In the absence of
// key-overlap statistics, keep the uncertainty-neutral 50% estimate.
//
// A primary key on the left gives us a stronger structural bound: each right
// input row can eliminate at most one left row. Apply that invariant to the
// estimated input cardinalities without requiring key-overlap statistics.
func estimateAntiJoinOutcnt(
	node *plan.Node,
	builder *QueryBuilder,
	leftNodeID int32,
	rightNodeID int32,
	leftStats *Stats,
	rightStats *Stats,
) float64 {
	leftRows := math.Max(0, finiteOr(leftStats.Outcnt, 0))
	rightRows := math.Max(0, finiteOr(rightStats.Outcnt, 0))
	outcnt := leftRows * 0.5
	if antiJoinLeftKeysArePrimaryKey(node, builder, leftNodeID, rightNodeID) {
		outcnt = math.Max(outcnt, leftRows-rightRows)
	}
	return math.Min(leftRows, math.Max(0, outcnt))
}

// antiJoinLeftKeysArePrimaryKey deliberately proves only the base-table case.
// Joins and aggregates can duplicate rows, so primary-key provenance through
// those operators requires a separate uniqueness property rather than a tag
// match alone.
func antiJoinLeftKeysArePrimaryKey(
	node *plan.Node,
	builder *QueryBuilder,
	leftNodeID int32,
	rightNodeID int32,
) bool {
	if node == nil || builder == nil || builder.qry == nil || len(node.Children) != 2 {
		return false
	}
	left := builder.qry.Nodes[leftNodeID]
	if left == nil || left.NodeType != plan.Node_TABLE_SCAN || left.TableDef == nil ||
		left.TableDef.Pkey == nil || len(left.TableDef.Pkey.Names) == 0 ||
		len(left.BindingTags) != 1 {
		return false
	}
	for _, name := range left.TableDef.Pkey.Names {
		if _, ok := left.TableDef.Name2ColIndex[name]; !ok {
			return false
		}
	}

	leftTags := map[int32]bool{left.BindingTags[0]: true}
	rightTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(rightNodeID) {
		rightTags[tag] = true
	}

	leftKeyCols := make([]int32, 0, len(left.TableDef.Pkey.Names))
	for _, condition := range node.OnList {
		fn := condition.GetF()
		if fn == nil || len(fn.Args) != 2 || !IsEqualFunc(fn.Func.GetObj()) || isJSONNumericComparisonArgs(fn.Args) {
			continue
		}
		first, second := fn.Args[0].GetCol(), fn.Args[1].GetCol()
		switch {
		case first != nil && second != nil && leftTags[first.RelPos] && rightTags[second.RelPos]:
			leftKeyCols = append(leftKeyCols, first.ColPos)
		case first != nil && second != nil && rightTags[first.RelPos] && leftTags[second.RelPos]:
			leftKeyCols = append(leftKeyCols, second.ColPos)
		}
	}
	// DML joins can compare the complete encoded PK directly. A single
	// candidate then matches at most one stored row, just as when all
	// key components are compared separately.
	pk := left.TableDef.Pkey
	if len(pk.Names) > 1 && pk.PkeyColName == catalog.CPrimaryKeyColName {
		if pos, ok := left.TableDef.Name2ColIndex[pk.PkeyColName]; ok &&
			pos >= 0 && int(pos) < len(left.TableDef.Cols) && slices.Contains(leftKeyCols, pos) {
			col := left.TableDef.Cols[pos]
			if col != nil && col.Hidden && col.Name == pk.PkeyColName && rawVarcharEqualityDomain(col.Typ) {
				return true
			}
		}
	}
	for _, name := range pk.Names {
		if !slices.Contains(leftKeyCols, left.TableDef.Name2ColIndex[name]) {
			return false
		}
	}
	return true
}

func applyLimitToStats(stats *Stats, limit *plan.Expr, builder *QueryBuilder) {
	if stats == nil {
		return
	}
	originalOutcnt := stats.Outcnt
	if limitValue, ok := literalUint64ForStats(limit, builder); ok && float64(limitValue) < stats.Outcnt {
		stats.Outcnt = float64(limitValue)
	}
	if stats.Outcnt != originalOutcnt {
		stats.Selectivity = safeSelectivityRatio(stats.Outcnt, stats.Cost)
	}
}

func applyScanPaginationToStats(stats *Stats, limit, offset *plan.Expr, builder *QueryBuilder) {
	if stats == nil {
		return
	}
	limitValue, literalLimit := literalUint64ForStats(limit, builder)
	if literalLimit && limitValue == 0 {
		stats.BlockNum = 0
		stats.Cost = 0
		applyLimitToStats(stats, limit, builder)
		return
	}

	if candidate, ok := buildCandidateLimit(limit, offset); ok {
		if candidateValue, literal := getLiteralUint64(candidate); literal && stats.Selectivity > 0 {
			rowsToScan := float64(candidateValue) / stats.Selectivity
			blockEstimate := math.Min(math.Ceil(rowsToScan/objectio.BlockMaxRows), math.MaxInt32)
			newBlockNum := max(int32(blockEstimate), int32(1))
			if newBlockNum < stats.BlockNum {
				stats.BlockNum = newBlockNum
				stats.Cost = float64(stats.BlockNum) * objectio.BlockMaxRows
			}
		}
	}
	applyLimitToStats(stats, limit, builder)
}

func literalUint64ForStats(expr *plan.Expr, builder *QueryBuilder) (uint64, bool) {
	if expr == nil {
		return 0, false
	}
	value, ok := getLiteralUint64(expr)
	if !ok && !containsDynamicParam(expr) && !defines.IsNoEvaluationViewBinding(builder.GetContext()) {
		folded, err := ConstantFold(
			batch.EmptyForConstFoldBatch,
			DeepCopyExpr(expr),
			builder.compCtx.GetProcess(),
			false,
			true,
		)
		if err == nil && folded != nil {
			value, ok = getLiteralUint64(folded)
		}
	}
	return value, ok
}

func computeFunctionScan(name string, exprs []*Expr, nodeStat *Stats) bool {
	if name != "generate_series" {
		return false
	}
	var cost float64
	var canGetCost bool
	if len(exprs) == 1 {
		cost, canGetCost = getCost(nil, exprs[0], nil)
	} else if len(exprs) == 2 {
		if exprs[0].Typ.Id != exprs[1].Typ.Id {
			return false
		}
		cost, canGetCost = getCost(exprs[0], exprs[1], nil)
	} else if len(exprs) == 3 {
		if !(exprs[0].Typ.Id == exprs[1].Typ.Id && exprs[1].Typ.Id == exprs[2].Typ.Id) {
			return false
		}
		cost, canGetCost = getCost(exprs[0], exprs[1], exprs[2])
	} else {
		return false
	}
	if !canGetCost {
		return false
	}
	nodeStat.Outcnt = cost
	nodeStat.TableCnt = cost
	nodeStat.Cost = cost
	nodeStat.Selectivity = 1
	return true
}

func getCost(start *Expr, end *Expr, step *Expr) (float64, bool) {
	var startNum, endNum, stepNum float64
	var flag1, flag2, flag3 bool
	getInt32Val := func(e *Expr) (float64, bool) {
		if s, ok := e.Expr.(*plan.Expr_Lit); ok {
			if v, ok := s.Lit.Value.(*plan.Literal_I32Val); ok && !s.Lit.Isnull {
				return float64(v.I32Val), true
			}
		}
		return 0, false
	}
	getInt64Val := func(e *Expr) (float64, bool) {
		if s, ok := e.Expr.(*plan.Expr_Lit); ok {
			if v, ok := s.Lit.Value.(*plan.Literal_I64Val); ok && !s.Lit.Isnull {
				return float64(v.I64Val), true
			}
		}
		return 0, false
	}

	switch end.Typ.Id {
	case int32(types.T_int32):
		if start == nil {
			startNum, flag1 = 0, true
		} else {
			startNum, flag1 = getInt32Val(start)
		}
		endNum, flag2 = getInt32Val(end)
		flag3 = true
		if step != nil {
			stepNum, flag3 = getInt32Val(step)
		}
		if !(flag1 && flag2 && flag3) {
			return 0, false
		}
	case int32(types.T_int64):
		if start == nil {
			startNum, flag1 = 0, true
		} else {
			startNum, flag1 = getInt64Val(start)
		}
		endNum, flag2 = getInt64Val(end)
		flag3 = true
		if step != nil {
			stepNum, flag3 = getInt64Val(step)
		}
		if !(flag1 && flag2 && flag3) {
			return 0, false
		}
	}
	if step == nil {
		if startNum > endNum {
			stepNum = -1
		} else {
			stepNum = 1
		}
	}
	ret := (endNum - startNum + 1) / stepNum
	if ret < 0 {
		return 0, false
	}
	return ret, true
}

func transposeTableScanFilters(proc *process.Process, qry *Query, nodeId int32) {
	node := qry.Nodes[nodeId]
	if node.NodeType == plan.Node_TABLE_SCAN && len(node.FilterList) > 0 {
		for i, e := range node.FilterList {
			transposedExpr, err := ConstantTranspose(e, proc)
			if err == nil && transposedExpr != nil {
				node.FilterList[i] = transposedExpr
			}
		}
	}
	for _, childId := range node.Children {
		transposeTableScanFilters(proc, qry, childId)
	}
}

func foldTableScanFilters(proc *process.Process, qry *Query, nodeId int32, foldInExpr bool) {
	node := qry.Nodes[nodeId]
	if node.NodeType == plan.Node_TABLE_SCAN && len(node.FilterList) > 0 {
		for i, e := range node.FilterList {
			foldedExpr, err := ConstantFold(batch.EmptyForConstFoldBatch, e, proc, false, foldInExpr)
			if err == nil && foldedExpr != nil {
				node.FilterList[i] = foldedExpr
			}
		}
	}
	for _, childId := range node.Children {
		foldTableScanFilters(proc, qry, childId, foldInExpr)
	}
}

// runtimeFilterScan is a scan a join's runtime filter scaled, and the rows
// it was scaled to.
type runtimeFilterScan struct {
	scan *plan.Node
	rows float64
}

// probeFilteredByOwnRuntimeFilter reports whether a join's probe input already
// has the build side's filtering in its estimate: the join's runtime filter
// scaled a scan of it by the build side's selectivity, and the scan still has
// those rows. Each probe row left is one the build side keeps, so the join
// must not apply that selectivity again. LDBC BI 11 estimated a person's
// friendships at 313 rows from the 1,944 its filter left on the friendship
// scan, a sixth of them.
func (builder *QueryBuilder) probeFilteredByOwnRuntimeFilter(join *plan.Node) bool {
	if builder.qry.StmtType != plan.Query_SELECT {
		return false
	}
	s, ok := builder.runtimeFilterScans[join]
	return ok && s.scan.Stats != nil && s.scan.Stats.Outcnt == s.rows
}

func recalcStatsByRuntimeFilter(scanNode *plan.Node, joinNode *plan.Node, builder *QueryBuilder) {
	if scanNode.NodeType != plan.Node_TABLE_SCAN {
		return
	}
	if joinNode.NodeType != plan.Node_JOIN && joinNode.NodeType != plan.Node_FUZZY_FILTER {
		return
	}

	if joinNode.JoinType == plan.Node_INDEX || joinNode.JoinType == plan.Node_DEDUP || joinNode.NodeType == plan.Node_FUZZY_FILTER {
		scanNode.Stats.Outcnt = builder.qry.Nodes[joinNode.Children[1]].Stats.Outcnt
		if scanNode.Stats.Outcnt > scanNode.Stats.TableCnt {
			scanNode.Stats.Outcnt = scanNode.Stats.TableCnt
		}
		newBlockNum := scanNode.Stats.Outcnt
		if newBlockNum > 64 {
			newBlockNum = (scanNode.Stats.Outcnt / 2)
		} else if newBlockNum > 256 {
			newBlockNum = (scanNode.Stats.Outcnt / 4)
		}
		if newBlockNum < float64(scanNode.Stats.BlockNum) {
			scanNode.Stats.BlockNum = int32(newBlockNum)
		}
		scanNode.Stats.Cost = float64(scanNode.Stats.BlockNum) * objectio.BlockMaxRows
		if scanNode.Stats.Cost > scanNode.Stats.TableCnt {
			scanNode.Stats.Cost = scanNode.Stats.TableCnt
		}
		scanNode.Stats.Selectivity = safeSelectivityRatio(scanNode.Stats.Outcnt, scanNode.Stats.TableCnt)
		return
	}
	runtimeFilterSel := finiteOr(builder.qry.Nodes[joinNode.Children[1]].Stats.Selectivity, 1)
	scanNode.Stats.Cost *= runtimeFilterSel
	scanNode.Stats.Outcnt *= runtimeFilterSel
	if builder.runtimeFilterScans == nil {
		builder.runtimeFilterScans = make(map[*plan.Node]runtimeFilterScan)
	}
	builder.runtimeFilterScans[joinNode] = runtimeFilterScan{scan: scanNode, rows: scanNode.Stats.Outcnt}
	if scanNode.Stats.Cost < 1 {
		scanNode.Stats.Cost = 1
	}
	newBlockNum := estimatedBlocks(scanNode.Stats.Outcnt / 3)
	if newBlockNum < scanNode.Stats.BlockNum {
		scanNode.Stats.BlockNum = newBlockNum
	}
	scanNode.Stats.Selectivity = andSelectivity(scanNode.Stats.Selectivity, runtimeFilterSel)
}

// isSimpleZoneMapFilter 只识别可将边界值一次性物化的直接列比较。
// 准入仍须通过 ExprIsZonemappable；这不是复杂表达式的安全性证明。
func isSimpleZoneMapFilter(expr *plan.Expr) bool {
	fn := expr.GetF()
	argCount := 2
	switch fn.GetFunc().GetObjName() {
	case "=", "<", "<=", ">", ">=", "in":
	case "between":
		argCount = 3
	case "in_range":
		argCount = 4
	default:
		return false
	}
	if !hasNonNilFunctionArgs(fn, argCount) {
		return false
	}
	if fn.GetFunc().GetObjName() == "in" {
		// IN 的操作数不可交换；列表在常量折叠前后分别表示为 List/Vec。
		return fn.Args[0].GetCol() != nil &&
			(fn.Args[1].GetList() != nil || fn.Args[1].GetVec() != nil) &&
			isRuntimeConstExpr(fn.Args[1])
	}
	if fn.Args[0].GetCol() == nil {
		return argCount == 2 && fn.Args[1].GetCol() != nil && isRuntimeConstExpr(fn.Args[0])
	}
	for _, bound := range fn.Args[1:] {
		if !isRuntimeConstExpr(bound) {
			return false
		}
	}
	return true
}

func calcScanStats(node *plan.Node, builder *QueryBuilder) *plan.Stats {
	if builder.isRestore {
		return DefaultHugeStats()
	}
	if builder.skipStats {
		return DefaultStats()
	}
	internal := InternalTable(node.TableDef)
	if internal && !scansCatalogOfAllAccounts(node) {
		return DefaultStats()
	}

	var scanSnapshot *plan.Snapshot
	if node.ScanSnapshot != nil {
		scanSnapshot = node.ScanSnapshot
	}

	s, err := statsForTableDef(
		builder.compCtx, node.ObjRef, node.TableDef, scanSnapshot)
	if err != nil {
		s = nil
	}
	if internal && (s == nil || s.TableCnt < largeCatalogRows) {
		return DefaultStats()
	}

	hint := 0
	if builder.optimizerHints != nil {
		hint = builder.optimizerHints.blockFilter
	}
	var blockSel float64 = 1
	var preservedCompositeFilters []*plan.Expr
	if hint != 2 {
		preservedCompositeFilters = existingCompositeBlockFilters(node)
	}

	var blockExprList []*plan.Expr
	ctx := builder.GetContext()
	for i := range node.FilterList {
		filter := node.FilterList[i]
		admitWithoutStats := hint != 2 && (hint == 1 || isSimpleZoneMapFilter(filter) ||
			strings.HasPrefix(node.TableDef.Name, catalog.IndexTableNamePrefix) || logicalPrefixOnTable(filter.GetF(), node.TableDef))
		zonemappable := (s != nil || admitWithoutStats) && ExprIsZonemappable(ctx, filter)
		currentBlockSel, pruningSel := 1.0, 1.0
		if s != nil {
			filter.Selectivity = estimateExprSelectivity(filter, builder, s)
			if zonemappable {
				currentBlockSel, pruningSel = estimateScanFilterBlockSelectivity(filter, node.TableDef, s, builder)
			}
			filter.Selectivity = builder.tightenIndexedEquality(node, filter, s.TableCnt)
		}
		// A full scan estimate can coexist with useful block-level pruning.
		if hint != 2 && zonemappable && (admitWithoutStats || pruningSel < 1) {
			copyOfExpr := DeepCopyExpr(filter)
			copyOfExpr.Selectivity = pruningSel
			blockExprList = append(blockExprList, copyOfExpr)
		}
		blockSel = andSelectivity(blockSel, currentBlockSel)
	}
	blockExprList = append(blockExprList, preservedCompositeFilters...)
	node.BlockFilterList = deduplicateBlockFilterList(blockExprList)
	if s == nil {
		return DefaultStats()
	}
	stats := new(plan.Stats)
	stats.TableCnt = s.TableCnt
	stats.Selectivity = estimateExprSelectivity(colexec.RewriteFilterExprList(node.FilterList), builder, s)
	stats.Outcnt = stats.Selectivity * stats.TableCnt
	stats.Cost = stats.TableCnt * blockSel
	stats.BlockNum = estimatedBlocks(float64(s.BlockNumber) * blockSel)
	// estimate average row size from collected table stats: sum(SizeMap)/TableCnt
	// SizeMap stores approximate persisted bytes per column (using OriginSize); divide by total rows to get bytes/row
	if totalSize, complete := completeStatsSizeMap(s, node.TableDef); stats.TableCnt > 0 && totalSize > 0 && complete {
		stats.Rowsize = float64(totalSize) / stats.TableCnt
	} else if node.TableDef != nil {
		// A partial ANALYZE generation intentionally omits unselected columns.
		// Never mistake that subset for the complete physical row width.
		stats.Rowsize = GetRowSizeFromTableDef(node.TableDef, true) * 0.8
	} else {
		stats.Rowsize = 0
	}

	return stats
}

func forceScanNodeStatsTP(nodeID int32, builder *QueryBuilder) {
	stats := builder.qry.Nodes[nodeID].Stats
	if stats.Outcnt > 1000 {
		stats.Outcnt = 1000
	}
	if stats.Cost > 1000 {
		stats.Cost = 1000
	}
	if stats.BlockNum > 16 {
		stats.BlockNum = 16
	}
	stats.Selectivity = safeSelectivityRatio(stats.Outcnt, stats.TableCnt)
}

// A scan of a catalog table with fewer rows is planned with default statistics.
const largeCatalogRows = 1_000_000

// scansCatalogOfAllAccounts returns whether a scan reads the tables or columns of
// all accounts, or of many. With many tables one core is too slow for that. Other
// queries on the catalog need no statistics: they read the few blocks of an account.
func scansCatalogOfAllAccounts(node *plan.Node) bool {
	if id := node.TableDef.TblId; id != catalog.MO_TABLES_ID && id != catalog.MO_COLUMNS_ID {
		return false
	}
	for _, filter := range node.FilterList {
		// Only these select a few values. A range can have all accounts.
		fn := filter.GetF()
		if fn == nil || len(fn.Args) != 2 {
			continue
		}
		name := fn.GetFunc().GetObjName()
		if name != "=" && name != "in" && name != "prefix_eq" && name != "prefix_in" {
			continue
		}
		col, value := fn.Args[0].GetCol(), fn.Args[1]
		if col == nil && name == "=" {
			col, value = fn.Args[1].GetCol(), fn.Args[0]
		}
		if col == nil || int(col.ColPos) >= len(node.TableDef.Cols) || exprHasColRef(value) {
			continue
		}
		column := node.TableDef.Cols[col.ColPos].Name
		// The planner makes a prefix of the composite key from complete values, the
		// account first. A prefix of any other column can match many tables.
		if strings.HasPrefix(name, "prefix_") && column != catalog.CPrimaryKeyColName {
			continue
		}
		switch column {
		case catalog.SystemRelAttr_AccID, catalog.CPrimaryKeyColName,
			catalog.SystemRelAttr_ID, catalog.SystemColAttr_RelID, catalog.SystemColAttr_UniqName:
			// Constant lists are folded to vectors.
			if max(len(value.GetList().GetList()), int(value.GetVec().GetLen())) <= 100 {
				return false
			}
		}
	}
	return true
}

func InternalTable(tableDef *TableDef) bool {
	switch tableDef.TblId {
	case catalog.MO_DATABASE_ID, catalog.MO_TABLES_ID, catalog.MO_COLUMNS_ID:
		return true
	}
	if strings.HasPrefix(tableDef.Name, "sys_") {
		return true
	}
	if strings.HasPrefix(tableDef.Name, "mo_") {
		return true
	}
	return false
}

func DefaultHugeStats() *plan.Stats {
	stats := new(Stats)
	stats.TableCnt = 100000000
	stats.Cost = 100000000
	stats.Outcnt = 100000000
	stats.Selectivity = 1
	stats.BlockNum = 10000
	stats.Rowsize = 10000
	stats.HashmapStats = &plan.HashMapStats{}
	return stats
}

func DefaultBigStats() *plan.Stats {
	stats := new(Stats)
	stats.TableCnt = 10000000
	stats.Cost = float64(costThresholdForOneCN + 1)
	stats.Outcnt = float64(costThresholdForOneCN + 1)
	stats.Selectivity = 1
	stats.BlockNum = int32(BlockThresholdForOneCN + 1)
	stats.Rowsize = 1000
	stats.HashmapStats = &plan.HashMapStats{}
	return stats
}

func IsDefaultStats(stats *plan.Stats) bool {
	return stats.Cost == 1000 && stats.TableCnt == defaultTableCount && stats.Outcnt == 1000 && stats.Selectivity == 1 && stats.BlockNum == 1 && stats.Rowsize == 100
}

func DefaultStats() *plan.Stats {
	stats := new(Stats)
	stats.TableCnt = defaultTableCount
	stats.Cost = 1000
	stats.Outcnt = 1000
	stats.Selectivity = 1
	stats.BlockNum = 1
	stats.Rowsize = 100
	stats.HashmapStats = &plan.HashMapStats{}
	return stats
}

func DefaultMinimalStats() *plan.Stats {
	stats := new(Stats)
	stats.TableCnt = 100000
	stats.Cost = 10
	stats.Outcnt = 10
	stats.Selectivity = 0.0001
	stats.BlockNum = 1
	stats.Rowsize = 1
	stats.HashmapStats = &plan.HashMapStats{}
	return stats
}

func resetHashMapStats(stats *plan.Stats) {
	if stats.HashmapStats == nil {
		stats.HashmapStats = &plan.HashMapStats{}
	}
	stats.HashmapStats.HashmapSize = 1
	stats.HashmapStats.HashOnPK = false
	stats.HashmapStats.Shuffle = false
}

// fanoutAwareRows raises a node's row estimate for INNER equality joins whose
// key is unique on neither side. The ordinary estimate divides by the smaller
// input, as if its key were unique: two hops over a friendship table then look
// no larger than one. With both key NDVs known the textbook estimate
// |L| * |R| / max(NDV(L), NDV(R)) applies. It never lowers Outcnt, so joins
// with a unique side keep their estimate, and unknown statistics change nothing.
// A literal LIMIT caps the raised estimate, as it caps Outcnt.
func (builder *QueryBuilder) fanoutAwareRows(nodeID int32) float64 {
	node := builder.qry.Nodes[nodeID]
	rows := builder.fanoutAwareRowsBeforeLimit(node)
	if node.Limit != nil {
		if limit, ok := literalUint64ForStats(node.Limit, builder); ok {
			rows = min(rows, float64(limit))
		}
	}
	return max(rows, node.Stats.Outcnt)
}

func (builder *QueryBuilder) fanoutAwareRowsBeforeLimit(node *plan.Node) float64 {
	rows := node.Stats.Outcnt
	switch node.NodeType {
	case plan.Node_FILTER:
		// Outcnt assumes that any residual filter keeps 5% of its input.
		input := builder.fanoutAwareRows(node.Children[0])
		if input <= builder.qry.Nodes[node.Children[0]].Stats.Outcnt {
			return rows
		}
		return max(rows, input*estimateAndSelectivity(node.FilterList, builder, nil))
	case plan.Node_PROJECT, plan.Node_SORT:
		return max(rows, builder.fanoutAwareRows(node.Children[0]))
	case plan.Node_JOIN:
		if node.JoinType != plan.Node_INNER || len(node.OnList) == 0 {
			return rows
		}
		// A key that is unique in its table, as join ordering judges it, joins
		// each row of the other side to at most one row: there is no fan-out to
		// count. The formula below would still exceed Outcnt there, because it
		// leaves out the selectivity Outcnt applies to filtered inputs.
		domains, unique, known := builder.joinKeyDomains(node)
		if !known || unique {
			return rows
		}
		domain := 1.0
		for _, ndv := range domains {
			domain *= ndv
		}
		estimate := builder.fanoutAwareRows(node.Children[0]) * builder.fanoutAwareRows(node.Children[1]) / domain
		if !math.IsNaN(estimate) && !math.IsInf(estimate, 0) {
			return max(rows, estimate)
		}
	}
	return rows
}

// joinKeyDomains returns max(NDV(L), NDV(R)) of each key column, and whether
// the key is unique in one of its tables. They are not known when a condition
// is not a plain column equality or when a column has no NDV.
func (builder *QueryBuilder) joinKeyDomains(node *plan.Node) (domains []float64, unique, known bool) {
	keyCols := make(map[int32][]int32, 2)
	for _, condition := range node.OnList {
		ok, first, second := checkStrictJoinPred(condition)
		if !ok {
			return nil, false, false
		}
		firstNDV, secondNDV := builder.getColNdv(first), builder.getColNdv(second)
		if firstNDV <= 0 || secondNDV <= 0 {
			return nil, false, false
		}
		domains = append(domains, max(firstNDV, secondNDV))
		keyCols[first.RelPos] = append(keyCols[first.RelPos], first.ColPos)
		keyCols[second.RelPos] = append(keyCols[second.RelPos], second.ColPos)
	}
	for tag, cols := range keyCols {
		if isHighNdvCols(cols, builder.tag2Table[tag], builder) {
			return domains, true, true
		}
	}
	return domains, false, true
}

// fanoutCeilingRows is the size to assume for a node before building a hash
// table on it against the ordinary choice. fanoutAwareRows keeps Outcnt when
// the statistics do not give the size; here that would pass a hidden product
// off as a small input. So each operator gets the most rows its inputs allow,
// and +Inf if that is not known. Only column NDVs and the estimates of scans are
// taken as they are. A literal LIMIT is a bound.
func (builder *QueryBuilder) fanoutCeilingRows(nodeID int32) float64 {
	node := builder.qry.Nodes[nodeID]
	rows, product, raised := node.Stats.Outcnt, 1.0, false
	inputs := make([]float64, len(node.Children))
	for i, childID := range node.Children {
		inputs[i] = builder.fanoutCeilingRows(childID)
		product *= inputs[i]
		raised = raised || inputs[i] > builder.qry.Nodes[childID].Stats.Outcnt
	}

	// Outcnt is derived from the Outcnt of the inputs: it holds only if theirs
	// does. A leaf without statistics has a made-up one.
	ceiling := rows
	if raised || len(node.Children) == 0 && IsDefaultStats(node.Stats) {
		ceiling = math.Inf(1)
	}
	switch node.NodeType {
	case plan.Node_FILTER:
		// A filter left above a join can keep every row: the statistics of a
		// column do not count the NULLs an outer join adds to it.
		ceiling = inputs[0]
	case plan.Node_PROJECT, plan.Node_SORT:
		ceiling = inputs[0]
		// This projection emits its input once for each grouping set.
		if sets, ok := DecodeGroupingSetExpandOption(node.ExtraOptions); ok {
			ceiling *= float64(sets)
		}
	case plan.Node_AGG:
		// There are never more groups than input rows, nor than combinations of
		// their keys. Outcnt can be lower than both.
		groups := 1.0
		for _, key := range node.GroupBy {
			groups *= builder.groupKeyCeiling(node, key)
		}
		ceiling = min(inputs[0], groups)
	case plan.Node_UNION, plan.Node_UNION_ALL:
		ceiling = inputs[0] + inputs[1]
	case plan.Node_MINUS, plan.Node_MINUS_ALL, plan.Node_INTERSECT, plan.Node_INTERSECT_ALL:
		ceiling = inputs[0]
	case plan.Node_JOIN:
		switch node.JoinType {
		case plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE, plan.Node_MARK:
			ceiling = inputs[0]
		case plan.Node_INNER, plan.Node_LEFT, plan.Node_RIGHT, plan.Node_OUTER:
			ceiling = math.Inf(1)
			if domains, _, known := builder.joinKeyDomains(node); known {
				// Key columns can be correlated, so only the most selective
				// one is certain to divide the product.
				ceiling = product
				if len(domains) > 0 {
					ceiling /= slices.Max(domains)
				}
			}
			// An outer join adds the unmatched rows of its preserved inputs to
			// the matches. A few rows can have all the matches, so up to all of
			// a preserved input comes on top.
			switch node.JoinType {
			case plan.Node_LEFT:
				ceiling += inputs[0]
			case plan.Node_RIGHT:
				ceiling += inputs[1]
			case plan.Node_OUTER:
				ceiling += inputs[0] + inputs[1]
			}
		}
	case plan.Node_FUNCTION_SCAN:
		if len(node.Children) > 0 {
			ceiling = math.Inf(1)
		}
	case plan.Node_APPLY, plan.Node_TIME_WINDOW,
		plan.Node_SINK_SCAN, plan.Node_RECURSIVE_SCAN, plan.Node_RECURSIVE_CTE:
		// The rows come from a correlated input, from the window definition or
		// from another step.
		ceiling = math.Inf(1)
	}
	if math.IsNaN(ceiling) {
		ceiling = math.Inf(1)
	}
	if node.Limit != nil {
		if limit, ok := literalUint64ForStats(node.Limit, builder); ok {
			ceiling = min(ceiling, float64(limit))
		}
	}
	return max(ceiling, rows)
}

// groupKeyCeiling returns the most values a group key can have, +Inf if that is
// not known. Only the statistics of a table column are a bound: the NDV of an
// expression is a guess, also where a rewrite copied it to the column it made
// of the expression. A column that is a group key of the aggregate below, as
// the DISTINCT rewrite creates, has no more values than that key.
func (builder *QueryBuilder) groupKeyCeiling(node *plan.Node, key *plan.Expr) float64 {
	for col := key.GetCol(); col != nil; col = key.GetCol() {
		if ndv := builder.getColNdv(col); ndv > 0 {
			// NULL is one more value, which the NDV does not count: an outer
			// join or a grouping set can add it.
			return ndv + 1
		}
		node = builder.qry.Nodes[node.Children[0]]
		if node.NodeType != plan.Node_AGG || len(node.BindingTags) == 0 ||
			node.BindingTags[0] != col.RelPos || int(col.ColPos) >= len(node.GroupBy) {
			break
		}
		key = node.GroupBy[col.ColPos]
	}
	return math.Inf(1)
}

// keepInnerProductOffBuildSide is the INNER counterpart of the fan-out check of
// right-sided joins in determineBuildAndProbeSide. Outcnt does not model joins
// on keys unique on neither side, so the ordinary comparison can build the hash
// table on a product of such joins. When the build input is one, it becomes the
// probe input if its fan-out aware size is still at least the other input's
// largest possible size, and a hash table on it would take at least as much
// memory. A size or width the statistics do not give keeps the ordinary
// choice. SELECT only, like the estimates it reads.
func (builder *QueryBuilder) keepInnerProductOffBuildSide(node *plan.Node) {
	if builder.qry.StmtType != plan.Query_SELECT || len(node.Children) != 2 || !builder.IsEquiJoin(node) {
		return
	}
	probe, build := node.Children[0], node.Children[1]
	fanout := builder.fanoutAwareRows(build)
	if !(fanout > builder.qry.Nodes[build].Stats.Outcnt) {
		return
	}
	ceiling := builder.fanoutCeilingRows(probe)
	if fanout*1.2 < ceiling {
		return
	}
	node.Children[0], node.Children[1] = build, probe
	if !builder.needsMoreBuildMemory(node, fanout*1.2, ceiling) {
		node.Children[0], node.Children[1] = probe, build
	}
}

// needsMoreBuildMemory reports whether a hash table on the left input of a join
// takes at least as much memory as one on the right input, for the given rows.
// Each row takes a cell, and its columns that the join or a node above it
// reads. A width the statistics do not give counts against the right input.
func (builder *QueryBuilder) needsMoreBuildMemory(join *plan.Node, leftRows, rightRows float64) bool {
	reads := make(map[[2]int32]int)
	countNodeColRefs(join, reads)
	found := false
	for _, rootID := range builder.qry.Steps {
		inStep, _, known := builder.countColRefsAbove(rootID, join.NodeId, reads)
		if !known {
			return false
		}
		found = found || inStep
	}
	if !found {
		return false
	}
	return leftRows*builder.buildRowBytes(join.Children[0], reads, 0) >=
		rightRows*builder.buildRowBytes(join.Children[1], reads, math.Inf(1))
}

// countColRefsAbove counts the references of the nodes between nodeID and a
// join below it that can read the output of that join. A projection or an
// aggregate reads it for the last time and hides it from the nodes above.
// known is false when another kind of node can read it, perhaps by position.
func (builder *QueryBuilder) countColRefsAbove(nodeID, joinID int32, reads map[[2]int32]int) (found, hidden, known bool) {
	if nodeID == joinID {
		return true, false, true
	}
	node := builder.qry.Nodes[nodeID]
	visible := false
	for _, childID := range node.Children {
		below, hiddenBelow, knownBelow := builder.countColRefsAbove(childID, joinID, reads)
		if !knownBelow {
			return true, false, false
		}
		found = found || below
		visible = visible || below && !hiddenBelow
	}
	if !visible {
		return found, true, true
	}
	switch node.NodeType {
	case plan.Node_PROJECT, plan.Node_AGG:
		hidden = true
	case plan.Node_JOIN, plan.Node_FILTER, plan.Node_SORT, plan.Node_PARTITION, plan.Node_WINDOW:
	default:
		return true, false, false
	}
	countNodeColRefs(node, reads)
	return true, hidden, true
}

// buildRowBytes is the memory a hash table on a node takes for each row: a hash
// cell and the columns of the node that are read. unknown is the width of a
// column that the statistics do not give.
func (builder *QueryBuilder) buildRowBytes(nodeID int32, reads map[[2]int32]int, unknown float64) float64 {
	const cell = 16 // of an integer key, the smallest one
	owners := make(map[int32]*plan.Node)
	var collect func(int32)
	collect = func(id int32) {
		node := builder.qry.Nodes[id]
		for _, tag := range node.BindingTags {
			owners[tag] = node
		}
		for _, childID := range node.Children {
			collect(childID)
		}
	}
	collect(nodeID)

	bytes := float64(cell)
	for col := range reads {
		if owners[col[0]] == nil {
			continue
		}
		if width, ok := builder.columnBytes(owners, col[0], col[1]); ok {
			bytes += width
		} else {
			bytes += unknown
		}
	}
	return bytes
}

// columnBytes returns the bytes a column takes in memory for each row, and
// whether they are known: the size of a fixed-size type, or else the average of
// the table column that it passes on.
func (builder *QueryBuilder) columnBytes(owners map[int32]*plan.Node, tag, pos int32) (float64, bool) {
	node := owners[tag]
	if node == nil || pos < 0 {
		return 0, false
	}
	var exprs []*plan.Expr
	switch {
	case node.NodeType == plan.Node_TABLE_SCAN:
		if node.TableDef == nil || int(pos) >= len(node.TableDef.Cols) {
			return 0, false
		}
		if width, ok := fixedTypeRetainedBytes(types.T(node.TableDef.Cols[pos].Typ.Id)); ok {
			return width, true
		}
		// No size in the statistics means that it is missing.
		width, ok := builder.estimatedTableScanColumnRetainedBytes(node, pos)
		return max(width, types.VarlenaSize), ok && width > 0
	case node.NodeType == plan.Node_PROJECT:
		exprs = node.ProjectList
	case node.NodeType == plan.Node_AGG && tag == node.BindingTags[0]:
		exprs = node.GroupBy
	case node.NodeType == plan.Node_AGG && len(node.BindingTags) > 1 && tag == node.BindingTags[1]:
		exprs = node.AggList
	}
	if int(pos) >= len(exprs) {
		return 0, false
	}
	if width, ok := fixedTypeRetainedBytes(types.T(exprs[pos].Typ.Id)); ok {
		return width, true
	}
	if col := exprs[pos].GetCol(); col != nil {
		return builder.columnBytes(owners, col.RelPos, col.ColPos)
	}
	return 0, false
}

func (builder *QueryBuilder) determineBuildAndProbeSide(nodeID int32, recursive bool) {
	if builder.optimizerHints != nil && builder.optimizerHints.joinOrdering != 0 {
		return
	}

	node := builder.qry.Nodes[nodeID]
	if recursive && len(node.Children) > 0 {
		for _, child := range node.Children {
			builder.determineBuildAndProbeSide(child, recursive)
		}
	}
	if node.NodeType != plan.Node_JOIN {
		return
	}
	if node.JoinType == plan.Node_LEFT || node.JoinType == plan.Node_SEMI ||
		node.JoinType == plan.Node_ANTI || node.JoinType == plan.Node_SINGLE {
		// A row-dependent diagnostic needs LoopJoin to evaluate the selected
		// ON arm even when hash keys do not match. LoopJoin implements these
		// joins with the logical left input as probe; preserve that layout
		// across both cost-based and recursive-side orientation choices.
		for _, expr := range node.OnList {
			if ContainsGuardedJoinDiagnosticWithProof(builder.compCtx.GetProcess(), expr,
				builder.preparedParameterDiagnosticsFree()) {
				node.IsRightJoin = false
				return
			}
		}
	}
	// The payload and the winner scan consume the same streaming sink.
	// The payload must build first, regardless of join costs or hints.
	if node.JoinType == plan.Node_SEMI && builder.qry.Nodes[node.Children[1]].ExtraOptions == ReplaceWinnerScan {
		node.IsRightJoin = true
		return
	}
	// A predeclared runtime-filter pair is a physical dependency: child 1 must
	// build and publish before child 0 may probe. Reversing the children turns
	// the producer into a consumer and creates a wait cycle.
	if len(node.RuntimeFilterBuildList) > 0 {
		return
	}

	leftChild := builder.qry.Nodes[node.Children[0]]
	rightChild := builder.qry.Nodes[node.Children[1]]
	if rightChild.NodeType == plan.Node_FUNCTION_SCAN {
		return
	}

	switch node.JoinType {
	case plan.Node_INNER, plan.Node_OUTER:
		if node.JoinType == plan.Node_INNER {
			leftMarked := builder.joinInputContainsCTEHashBuildScan(
				node.Children[0], make(map[int32]bool))
			rightMarked := builder.joinInputContainsCTEHashBuildScan(
				node.Children[1], make(map[int32]bool))
			if leftMarked || rightMarked {
				// CTE drain admission marked one exact equality-hash build.
				// Preserve it as the physical right/build child even if ordinary
				// cardinality costing would choose the opposite orientation.
				if leftMarked && !rightMarked {
					node.Children[0], node.Children[1] = node.Children[1], node.Children[0]
				}
				break
			}
		}
		// UPDATE rewrites deliberately put an unfiltered hidden index on the probe
		// side so a selective target can publish a runtime filter before scanning
		// the index. Cardinality alone is not sufficient for the opposite,
		// full-target case: the index and target have the same row count, while
		// retaining the full target row in HashBuild can be orders of magnitude
		// larger and force avoidable spill.
		//
		// Override the existing cardinality policy only for a proven full regular-
		// secondary-index maintenance join whose index row is strictly narrower
		// than a conservative lower estimate of the retained target row. If the
		// shape or either width estimate is unavailable, preserve the established
		// decision below. Predeclared runtime-filter dependencies have already
		// returned above and can never be reversed here.
		if node.JoinType == plan.Node_INNER && builder.qry.StmtType == plan.Query_UPDATE {
			if swap, decided := builder.preferDominatingSecondaryIndexBuild(node.Children[0], node.Children[1]); decided {
				if swap {
					node.Children[0], node.Children[1] = node.Children[1], node.Children[0]
				}
				break
			}
		}

		factor1 := 1.0
		factor2 := 1.0
		if leftChild.NodeType == plan.Node_TABLE_SCAN && rightChild.NodeType == plan.Node_TABLE_SCAN {
			w1 := builder.getStatsInfoByTableID(leftChild.TableDef.TblId)
			w2 := builder.getStatsInfoByTableID(rightChild.TableDef.TblId)
			if w1 != nil && w2 != nil && w1.GetStats() != nil && w2.GetStats() != nil {
				t1size, complete1 := completeStatsSizeMap(w1.GetStats(), leftChild.TableDef)
				t2size, complete2 := completeStatsSizeMap(w2.GetStats(), rightChild.TableDef)
				if complete1 && complete2 && t1size > 0 && t2size > 0 {
					factor1 = math.Pow(float64(t1size), 0.1)
					factor2 = math.Pow(float64(t2size), 0.1)
				}
			}
		}
		if leftChild.Stats.Outcnt*factor1 < rightChild.Stats.Outcnt*factor2 {
			node.Children[0], node.Children[1] = node.Children[1], node.Children[0]
		}
		if node.JoinType == plan.Node_INNER {
			builder.keepInnerProductOffBuildSide(node)
		}
		// FULL OUTER JOIN reuses the right-join code path in hashjoin to emit
		// unmatched build (right) rows. Compile-time logic (e.g. forceOneCN)
		// keys off node.IsRightJoin for full outer too.
		if node.JoinType == plan.Node_OUTER {
			node.IsRightJoin = true
		}

	case plan.Node_LEFT, plan.Node_SEMI, plan.Node_ANTI, plan.Node_SINGLE:
		// Some shared CTE readers are admitted only because a LEFT or equality
		// SEMI join must fully consume their build input. Preserve that proof: a
		// right-sided choice would turn the marked reader into the probe input,
		// which may stop without draining it.
		if (node.JoinType == plan.Node_LEFT || node.JoinType == plan.Node_SEMI || node.JoinType == plan.Node_SINGLE) &&
			builder.joinInputContainsCTEHashBuildScan(node.Children[1], make(map[int32]bool)) {
			node.IsRightJoin = false
			break
		}
		leftBuildRows := leftChild.Stats.Outcnt
		if rows, ok := builder.filteredGroupBuildRows[node]; ok && node.JoinType == plan.Node_LEFT {
			leftBuildRows = min(rows, leftBuildRows)
		}
		if node.JoinType == plan.Node_ANTI && leftChild.NodeType == plan.Node_JOIN && leftChild.JoinType == plan.Node_INNER {
			if selectivity, known := builder.getJoinActiveDomainSelectivity(leftChild.NodeId); known {
				// The legacy INNER estimate can apply a dimension's historical
				// filter fraction instead of its coverage of the fact key domain.
				// Do not choose a wide ANTI build solely from that lower estimate.
				leftBuildRows = max(leftBuildRows, builder.qry.Nodes[leftChild.Children[0]].Stats.Outcnt*selectivity)
				node.IsRightJoin = false
			}
		}
		//right joins does not support non equal join for now
		if builder.optimizerHints != nil && builder.optimizerHints.disableRightJoin != 0 {
			node.IsRightJoin = false
		} else if builder.IsEquiJoin(node) &&
			(buildsOnLeftInput(leftBuildRows, rightChild.Stats.Outcnt) || builder.singleRowOnDupProbes[nodeID]) {
			// Build on the offered row even if the stored table still has
			// empty-table statistics, so its lookup can filter the scan.
			node.IsRightJoin = true
		}
		// A right-sided join builds its hash table on the left input. Joins on
		// non-unique keys multiply rows, which Outcnt does not model. When the
		// left input is such a product, compare fan-out aware sizes and keep the
		// product on the probe side unless it is still the smaller input. The
		// right input then becomes the hash side, so its size must be known too:
		// otherwise the ordinary choice stands. So it does when the right input
		// has fewer rows but needs more memory. This check only ever removes a
		// right-sided choice, on the estimates of the current pass; it never
		// makes one.
		if node.IsRightJoin {
			// A build-only reduction is not fan-out. Look for an increase
			// over both the original estimate and the costed build rows.
			if leftFanout := builder.fanoutAwareRows(node.Children[0]); leftFanout > max(leftChild.Stats.Outcnt, leftBuildRows) {
				rightCeiling := builder.fanoutCeilingRows(node.Children[1])
				if leftFanout*1.2 >= rightCeiling && builder.needsMoreBuildMemory(node, leftFanout*1.2, rightCeiling) {
					node.IsRightJoin = false
				}
			}
		}

	case plan.Node_ASOF, plan.Node_ASOF_LEFT:
		// ASOF is directional: the left input is always the event/probe side and
		// the right input is always the historical/build side.
		node.IsRightJoin = false

	case plan.Node_DEDUP:
		if node.OnDuplicateAction != plan.Node_FAIL || node.DedupJoinCtx != nil {
			node.IsRightJoin = false
		} else if builder.optimizerHints != nil && builder.optimizerHints.disableRightJoin != 0 {
			node.IsRightJoin = false
		} else if rightChild.Stats.Outcnt > 100 && leftChild.Stats.Outcnt < rightChild.Stats.Outcnt {
			node.IsRightJoin = true
		}
	}

	if node.JoinType != plan.Node_ASOF && node.JoinType != plan.Node_ASOF_LEFT &&
		builder.hasRecursiveScan(builder.qry.Nodes[node.Children[1]]) {
		node.Children[0], node.Children[1] = node.Children[1], node.Children[0]
	}
}

// determineJoinSides runs determineBuildAndProbeSide on each join below
// nodeID whose children it may swap (INNER and FULL OUTER) when swapping is
// true, and on each other join when it is false.
func (builder *QueryBuilder) determineJoinSides(nodeID int32, swapping bool) {
	node := builder.qry.Nodes[nodeID]
	for _, child := range node.Children {
		builder.determineJoinSides(child, swapping)
	}
	if node.NodeType == plan.Node_JOIN &&
		(node.JoinType == plan.Node_INNER || node.JoinType == plan.Node_OUTER) == swapping {
		builder.determineBuildAndProbeSide(nodeID, false)
	}
}

// buildsOnLeftInput is the size rule by which determineBuildAndProbeSide makes
// a LEFT, SEMI, ANTI or SINGLE equi-join right-sided, building its hash table
// on the left input.
func buildsOnLeftInput(leftRows, rightRows float64) bool {
	return leftRows*1.2 < rightRows
}

func completeStatsSizeMap(stats *pb.StatsInfo, tableDef *plan.TableDef) (uint64, bool) {
	if stats == nil || tableDef == nil {
		return 0, false
	}
	var total uint64
	for _, col := range tableDef.Cols {
		if col == nil || col.Hidden {
			continue
		}
		value, exists := stats.SizeMap[col.Name]
		if !exists || math.MaxUint64-total < value {
			return 0, false
		}
		total += value
	}
	return total, true
}

// preferDominatingSecondaryIndexBuild decides whether child 0 should be swapped
// to the physical build position (child 1). It is intentionally limited to a
// UPDATE join with exactly one direct, unfiltered regular-secondary-index scan.
// Those joins have an established probe-side runtime-filter policy, but full
// UPDATE can otherwise retain a much wider target row in HashBuild.
//
// This is a conservative override, not a general join cost model. A proven
// full maintenance join has one regular-index row per target row, so the
// comparison uses retained row width rather than two independently collected
// Outcnt values. The latter can temporarily diverge after UPDATE while old
// objects and tombstones are still visible to statistics. A selective target
// never reaches this path and keeps the existing runtime-filter policy.
func (builder *QueryBuilder) preferDominatingSecondaryIndexBuild(leftID, rightID int32) (swap, decided bool) {
	leftIsIndex := builder.isSecondaryIndexTableWithoutFilters(leftID)
	rightIsIndex := builder.isSecondaryIndexTableWithoutFilters(rightID)
	if leftIsIndex == rightIsIndex {
		return false, false
	}
	otherID := leftID
	if leftIsIndex {
		otherID = rightID
	}
	targetRowSize, targetOK := builder.unrestrictedSecondaryIndexUpdateInputRowSizeLowerBound(otherID)
	if !targetOK {
		return false, false
	}

	leftNode := builder.qry.Nodes[leftID]
	rightNode := builder.qry.Nodes[rightID]
	if _, ok := estimatedHashBuildRetainedBytes(leftNode); !ok {
		return false, false
	}
	if _, ok := estimatedHashBuildRetainedBytes(rightNode); !ok {
		return false, false
	}

	var indexRowSize float64
	var indexOK bool
	if leftIsIndex {
		indexRowSize, indexOK = builder.secondaryIndexRowSizeUpperBound(leftNode)
	} else {
		indexRowSize, indexOK = builder.secondaryIndexRowSizeUpperBound(rightNode)
	}
	if !indexOK || !(indexRowSize < targetRowSize) {
		return false, false
	}

	if leftIsIndex {
		return true, true
	}
	return false, true
}

func (builder *QueryBuilder) isSecondaryIndexTableWithoutFilters(nodeID int32) bool {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return false
	}
	node := builder.qry.Nodes[nodeID]
	return node != nil && node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil &&
		node.Limit == nil && node.Offset == nil && !hasRestrictingFilters(node.FilterList) &&
		!hasRestrictingFilters(node.BlockFilterList) && catalog.IsSecondaryIndexTable(node.TableDef.Name)
}

func hasRestrictingFilters(filters []*plan.Expr) bool {
	for _, filter := range filters {
		if filter == nil {
			return true
		}
		literal := filter.GetLit()
		if filter.Typ.Id != int32(types.T_bool) || literal == nil || literal.Isnull || !literal.GetBval() {
			return true
		}
	}
	return false
}

// unrestrictedSecondaryIndexUpdateInputRowSizeLowerBound proves that the
// non-index side is a full single-table UPDATE stream, optionally extended by
// earlier regular secondary-index maintenance joins, and returns a
// conservative retained-row estimate for that stream.
//
// PROJECT and JOIN currently keep their generic 100-byte Rowsize estimate, so
// using the root Stats here can invert the comparison with a wide target. For
// an UPDATE assignment PROJECT, direct-column lineage plus the scan SizeMap
// gives a conservative lower bound: unchanged columns and retained old index
// values are counted, while computed new values and earlier index-join columns
// are deliberately omitted. Anything that can reduce or reshape the target
// row is rejected and left to the existing optimizer policy.
//
// Lower/upper bounds here are structural bounds within the planner's current
// per-column SizeMap model; like all cost decisions, they remain estimates when
// persisted statistics lag the latest data distribution.
func (builder *QueryBuilder) unrestrictedSecondaryIndexUpdateInputRowSizeLowerBound(nodeID int32) (float64, bool) {
	rowSize, _, ok := builder.unrestrictedSecondaryIndexUpdateScan(nodeID)
	return rowSize, ok
}

// unrestrictedSecondaryIndexUpdateScan is the recursive form used at a
// PROJECT boundary, where both the scan estimate and schema are needed to
// prove that the projection still carries the complete target row.
func (builder *QueryBuilder) unrestrictedSecondaryIndexUpdateScan(nodeID int32) (float64, *plan.TableDef, bool) {
	return builder.unrestrictedSecondaryIndexUpdateScanPath(nodeID, nil)
}

func (builder *QueryBuilder) unrestrictedSecondaryIndexUpdateScanPath(
	nodeID int32,
	visited map[int32]struct{},
) (float64, *plan.TableDef, bool) {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return 0, nil, false
	}
	if visited == nil {
		visited = make(map[int32]struct{})
	}
	if _, ok := visited[nodeID]; ok {
		return 0, nil, false
	}
	visited[nodeID] = struct{}{}
	defer delete(visited, nodeID)

	node := builder.qry.Nodes[nodeID]
	if node == nil || node.Limit != nil || node.Offset != nil ||
		hasRestrictingFilters(node.FilterList) || hasRestrictingFilters(node.BlockFilterList) {
		return 0, nil, false
	}

	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if node.TableDef == nil || node.TableDef.TableType != catalog.SystemOrdinaryRel ||
			strings.HasPrefix(node.TableDef.Name, catalog.PrefixIndexTableName) ||
			catalog.IsSecondaryIndexTable(node.TableDef.Name) ||
			catalog.IsUniqueIndexTable(node.TableDef.Name) || node.Stats == nil || IsDefaultStats(node.Stats) {
			return 0, nil, false
		}
		_, ok := estimatedRetainedBytes(node.Stats.Outcnt, node.Stats.Rowsize)
		return node.Stats.Rowsize, node.TableDef, ok
	case plan.Node_PROJECT:
		if len(node.Children) != 1 {
			return 0, nil, false
		}
		_, tableDef, ok := builder.unrestrictedSecondaryIndexUpdateScanPath(node.Children[0], visited)
		if !ok || !projectMatchesFullTargetRowLayout(node, tableDef) {
			return 0, nil, false
		}
		rowSize, ok := builder.targetProjectionRowSizeLowerBound(node)
		if !ok {
			return 0, nil, false
		}
		return rowSize, tableDef, true
	case plan.Node_JOIN:
		if node.JoinType != plan.Node_INNER || len(node.Children) != 2 {
			return 0, nil, false
		}
		leftIsIndex := builder.isSecondaryIndexTableWithoutFilters(node.Children[0])
		rightIsIndex := builder.isSecondaryIndexTableWithoutFilters(node.Children[1])
		if leftIsIndex == rightIsIndex {
			return 0, nil, false
		}
		if leftIsIndex {
			return builder.unrestrictedSecondaryIndexUpdateScanPath(node.Children[1], visited)
		}
		return builder.unrestrictedSecondaryIndexUpdateScanPath(node.Children[0], visited)
	default:
		return 0, nil, false
	}
}

func projectMatchesFullTargetRowLayout(node *plan.Node, tableDef *plan.TableDef) bool {
	if node == nil || tableDef == nil || len(node.ProjectList) < len(tableDef.Cols) {
		return false
	}
	for i, col := range tableDef.Cols {
		expr := node.ProjectList[i]
		if col == nil || expr == nil || expr.Typ.Id != col.Typ.Id ||
			expr.Typ.Width != col.Typ.Width || expr.Typ.Scale != col.Typ.Scale {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) targetProjectionRowSizeLowerBound(node *plan.Node) (float64, bool) {
	if node == nil || node.NodeType != plan.Node_PROJECT {
		return 0, false
	}
	rowSize := float64(0)
	// Count every direct output slot, including duplicate references. Projection
	// can share their input vector, but HashBuild copies every retained batch
	// slot into its own vector, so duplicates consume memory independently.
	for _, expr := range node.ProjectList {
		width, ok := builder.estimatedDirectExprRetainedBytes(expr, nil)
		if !ok {
			continue
		}
		if rowSize > math.MaxFloat64-width {
			return math.MaxFloat64, true
		}
		rowSize += width
	}
	return rowSize, rowSize > 0 && !math.IsNaN(rowSize) && !math.IsInf(rowSize, 0)
}

func (builder *QueryBuilder) estimatedDirectExprRetainedBytes(expr *plan.Expr, visited map[[2]int32]struct{}) (float64, bool) {
	if expr == nil || expr.GetCol() == nil {
		return 0, false
	}
	col := expr.GetCol()
	nodeID, ok := builder.tag2NodeID[col.RelPos]
	if !ok {
		return 0, false
	}
	return builder.estimatedDirectOutputRetainedBytes(nodeID, col.ColPos, visited)
}

func (builder *QueryBuilder) estimatedDirectOutputRetainedBytes(
	nodeID, colPos int32,
	visited map[[2]int32]struct{},
) (float64, bool) {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return 0, false
	}
	key := [2]int32{nodeID, colPos}
	if visited == nil {
		visited = make(map[[2]int32]struct{})
	}
	if _, ok := visited[key]; ok {
		return 0, false
	}
	visited[key] = struct{}{}
	defer delete(visited, key)

	node := builder.qry.Nodes[nodeID]
	if node == nil {
		return 0, false
	}
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		return builder.estimatedTableScanColumnRetainedBytes(node, colPos)
	case plan.Node_PROJECT:
		if colPos < 0 || int(colPos) >= len(node.ProjectList) {
			return 0, false
		}
		return builder.estimatedDirectExprRetainedBytes(node.ProjectList[colPos], visited)
	default:
		return 0, false
	}
}

func (builder *QueryBuilder) estimatedTableScanColumnRetainedBytes(node *plan.Node, colPos int32) (float64, bool) {
	if node == nil || node.NodeType != plan.Node_TABLE_SCAN || node.TableDef == nil ||
		colPos < 0 || int(colPos) >= len(node.TableDef.Cols) {
		return 0, false
	}
	col := node.TableDef.Cols[colPos]
	if col == nil {
		return 0, false
	}
	if wrapper := builder.getStatsInfoByTableID(node.TableDef.TblId); wrapper != nil {
		stats := wrapper.GetStats()
		if stats != nil && finitePositive(stats.TableCnt) {
			if totalBytes, exists := stats.SizeMap[col.Name]; exists {
				width := float64(totalBytes) / stats.TableCnt
				return width, width >= 0 && !math.IsNaN(width) && !math.IsInf(width, 0)
			}
		}
	}
	return fixedTypeRetainedBytes(types.T(col.Typ.Id))
}

// fixedTypeRetainedBytes is deliberately total over the protobuf type ID
// domain. types.T.FixedLength and TypeLen panic for expression-only, reserved,
// or future type IDs; an optional optimizer estimate must instead decline and
// leave the established build-side policy unchanged.
func fixedTypeRetainedBytes(oid types.T) (float64, bool) {
	switch oid {
	case types.T_bit,
		types.T_bool,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_rune1, types.T_rune2, types.T_rune3, types.T_rune4,
		types.T_date, types.T_time, types.T_datetime, types.T_timestamp, types.T_year,
		types.T_uuid, types.T_enum,
		types.T_TS, types.T_Rowid, types.T_Blockid:
		return float64(oid.TypeLen()), true
	case types.T_Objectid:
		return float64(types.ObjectidSize), true
	default:
		return 0, false
	}
}

func (builder *QueryBuilder) secondaryIndexRowSizeUpperBound(node *plan.Node) (float64, bool) {
	if node == nil || node.NodeType != plan.Node_TABLE_SCAN || node.TableDef == nil || len(node.TableDef.Cols) == 0 {
		return 0, false
	}
	rowSize := float64(0)
	// Build-side selection runs before global column pruning. Counting every
	// current TableDef column may include a column later pruned from the scan,
	// which is intentional: the index side needs an upper bound, while the
	// target projection above supplies a lower bound.
	for i := range node.TableDef.Cols {
		width, ok := builder.estimatedTableScanColumnRetainedBytes(node, int32(i))
		// The index side needs a complete estimate, not a lower bound. A zero
		// persisted size for a non-empty output can represent missing/all-NULL
		// storage data while the retained vector still has physical buffers.
		if !ok || width <= 0 {
			return 0, false
		}
		if rowSize > math.MaxFloat64-width {
			return math.MaxFloat64, true
		}
		rowSize += width
	}
	return rowSize, rowSize > 0 && !math.IsNaN(rowSize) && !math.IsInf(rowSize, 0)
}

func estimatedHashBuildRetainedBytes(node *plan.Node) (float64, bool) {
	if node == nil || node.Stats == nil || IsDefaultStats(node.Stats) {
		return 0, false
	}
	return estimatedRetainedBytes(node.Stats.Outcnt, node.Stats.Rowsize)
}

func estimatedRetainedBytes(rows, rowSize float64) (float64, bool) {
	if math.IsNaN(rows) || math.IsInf(rows, 0) || rows < 0 ||
		math.IsNaN(rowSize) || math.IsInf(rowSize, 0) || rowSize <= 0 {
		return 0, false
	}
	if rows == 0 {
		return 0, true
	}
	if rows > math.MaxFloat64/rowSize {
		return math.MaxFloat64, true
	}
	return rows * rowSize, true
}

func (builder *QueryBuilder) joinInputContainsCTEHashBuildScan(nodeID int32, seen map[int32]bool) bool {
	if seen[nodeID] {
		return false
	}
	seen[nodeID] = true
	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_SINK_SCAN &&
		node.ExtraOptions == materialized.CTEHashBuildScanOption {
		return true
	}
	// A marker below another join pins that nested join, not this ancestor.
	// Looking through the boundary can make two independent build requirements
	// appear to conflict and reject an otherwise safe shared computation.
	if node.NodeType == plan.Node_JOIN {
		return false
	}
	for _, childID := range node.Children {
		if builder.joinInputContainsCTEHashBuildScan(childID, seen) {
			return true
		}
	}
	return false
}

// disableMemoryUnsafeRightDedup keeps RIGHT DEDUP as the small-input fast path.
// Ordinary RIGHT DEDUP inserts every incoming key into its resident hashmap
// and cannot start spilling when that probe-side map grows. Lookup-only RIGHT
// DEDUP retains only the target map. Multiple DEDUP operators used for a
// primary key and unique indexes are chained in one pipeline, so their maps
// coexist and must be budgeted together.
//
// This pass runs immediately before swapJoinChildren. At this point a DEDUP's
// logical left child is the existing target and its logical right child is the
// incoming row stream. Input-unique candidates only retain the target map;
// ordinary candidates retain both sides. The lookup-only class is evaluated
// first. If it remains right-sided, its retained map is included in the
// ordinary class's shared pipeline budget; if it is reverted, ordinary
// candidates are evaluated without it.
func (builder *QueryBuilder) disableMemoryUnsafeRightDedup(rootID int32) {
	const maxUint64 = ^uint64(0)

	var candidates []*plan.Node
	var inputUniqueCandidates []*plan.Node
	var ordinaryCandidates []*plan.Node
	visited := make(map[int32]struct{})
	var collect func(int32)
	collect = func(nodeID int32) {
		if _, ok := visited[nodeID]; ok {
			return
		}
		visited[nodeID] = struct{}{}

		node := builder.qry.Nodes[nodeID]
		for _, childID := range node.Children {
			collect(childID)
		}
		if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_DEDUP && node.IsRightJoin {
			candidates = append(candidates, node)
			if node.DedupInputKeysUnique {
				inputUniqueCandidates = append(inputUniqueCandidates, node)
			} else {
				ordinaryCandidates = append(ordinaryCandidates, node)
			}
		}
	}
	collect(rootID)
	if len(candidates) == 0 {
		return
	}

	// InputUnique candidates retain only the target map. Ordinary candidates
	// retain the existing target+source accounting and all-or-nothing fallback.
	inputUniqueBytes, inputUniqueRows, inputUniqueUnsafe := builder.rightDedupMemoryTotals(inputUniqueCandidates, true, maxUint64)
	ordinaryBytes, ordinaryRows, ordinaryUnsafe := builder.rightDedupMemoryTotals(ordinaryCandidates, false, maxUint64)

	var budget uint64
	if builder.joinSpillMem == 0 {
		// ResolveSpillThreshold is per worker. RIGHT DEDUP is forced onto one
		// CN with DOP 1, but this guard budgets the complete chained stage. The
		// aggregate default therefore restores the GOMAXPROCS factor, yielding
		// roughly one eighth of CN memory after the file-cache reservation.
		perWorkerBudget := uint64(colexec.ResolveSpillThreshold(0))
		workers := uint64(system.GoMaxProcs())
		if workers != 0 && perWorkerBudget <= maxUint64/workers {
			budget = perWorkerBudget * workers
		}
	}
	var queryLimit int64
	if builder.compCtx != nil {
		if proc := builder.compCtx.GetProcess(); proc != nil && proc.Base != nil {
			queryLimit = proc.GetLim().Size
		}
	}
	memoryUnsafe := func(totalBytes, totalRows uint64) bool {
		// Map estimates cover cells only. Leave half of the query cap for
		// growth, key evaluation and live input; explicit spill thresholds cannot
		// enlarge that cap. Do not open an execution generation during planning.
		if queryLimit > 0 && totalBytes > uint64(queryLimit)/2 {
			return true
		}
		if builder.joinSpillMem == 0 {
			return totalBytes > budget
		}
		const maxInt64 = uint64(^uint64(0) >> 1)
		if builder.joinSpillMem <= 100000 {
			if totalRows > maxInt64 {
				return true
			}
		} else if totalBytes > maxInt64 {
			return true
		}
		return colexec.ShouldSpill(
			int64(totalBytes),
			int64(totalRows),
			builder.joinSpillMem,
		)
	}

	// A safe lookup-only map still consumes the same resident pipeline budget
	// as ordinary maps. Include it in both the byte and row threshold checks.
	// If it is independently unsafe, it will be reverted and no longer coexists
	// with the ordinary class.
	if !inputUniqueUnsafe {
		inputUniqueUnsafe = memoryUnsafe(inputUniqueBytes, inputUniqueRows)
	}
	if !ordinaryUnsafe && !inputUniqueUnsafe {
		var ok bool
		ordinaryBytes, ordinaryRows, ok = addRightDedupMemoryTotals(
			ordinaryBytes, ordinaryRows, inputUniqueBytes, inputUniqueRows, maxUint64,
		)
		ordinaryUnsafe = !ok
	}
	if !ordinaryUnsafe {
		ordinaryUnsafe = memoryUnsafe(ordinaryBytes, ordinaryRows)
	}

	if !inputUniqueUnsafe && !ordinaryUnsafe {
		return
	}
	if inputUniqueUnsafe {
		for _, node := range inputUniqueCandidates {
			node.IsRightJoin = false
		}
	}
	if ordinaryUnsafe {
		for _, node := range ordinaryCandidates {
			node.IsRightJoin = false
		}
	}
}

// rightDedupMemoryTotals returns the aggregate map estimate for one class of
// right-side DEDUP candidates. InputUnique candidates intentionally omit the
// incoming cardinality because the runtime map is lookup-only for that side.
func (builder *QueryBuilder) rightDedupMemoryTotals(
	candidates []*plan.Node,
	inputKeysUnique bool,
	maxUint64 uint64,
) (totalBytes, totalRows uint64, unsafe bool) {
	for _, node := range candidates {
		if node == nil || len(node.Children) != 2 {
			return 0, 0, true
		}
		if node.Children[0] < 0 || int(node.Children[0]) >= len(builder.qry.Nodes) ||
			node.Children[1] < 0 || int(node.Children[1]) >= len(builder.qry.Nodes) {
			return 0, 0, true
		}
		targetRows, targetRowsKnown := builder.estimatedNodeRows(node.Children[0])
		if !targetRowsKnown {
			return 0, 0, true
		}
		keyCount := targetRows
		if !inputKeysUnique {
			sourceRows, sourceRowsKnown := builder.estimatedLogicalDedupOutputRows(node.Children[1])
			if !sourceRowsKnown || targetRows > maxUint64-sourceRows {
				return 0, 0, true
			}
			keyCount += sourceRows
		}

		var mapBytes uint64
		if rightDedupUsesIntHashMap(node) {
			mapBytes = hashtable.EstimateInt64HashMapSize(keyCount)
		} else {
			mapBytes = hashtable.EstimateStringHashMapSize(keyCount)
		}
		if mapBytes == maxUint64 {
			return 0, 0, true
		}
		var ok bool
		totalBytes, totalRows, ok = addRightDedupMemoryTotals(
			totalBytes, totalRows, mapBytes, keyCount, maxUint64,
		)
		if !ok {
			return 0, 0, true
		}
	}
	return totalBytes, totalRows, false
}

func addRightDedupMemoryTotals(
	totalBytes, totalRows, extraBytes, extraRows, maxUint64 uint64,
) (uint64, uint64, bool) {
	if extraBytes > maxUint64 || extraRows > maxUint64 ||
		totalBytes > maxUint64-extraBytes || totalRows > maxUint64-extraRows {
		return 0, 0, false
	}
	return totalBytes + extraBytes, totalRows + extraRows, true
}

// estimatedLogicalDedupOutputRows returns the incoming-side cardinality for a
// logical DEDUP chain.  Before children are swapped, every DEDUP preserves its
// right child's rows regardless of which physical implementation is selected.
// Looking through the chain avoids stale right-join output stats making later
// unique-index maps appear artificially small.
func (builder *QueryBuilder) estimatedLogicalDedupOutputRows(nodeID int32) (uint64, bool) {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) || builder.qry.Nodes[nodeID] == nil {
		return 0, false
	}
	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_DEDUP && len(node.Children) == 2 {
		return builder.estimatedLogicalDedupOutputRows(node.Children[1])
	}
	return builder.estimatedNodeRows(nodeID)
}

func (builder *QueryBuilder) estimatedNodeRows(nodeID int32) (uint64, bool) {
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) || builder.qry.Nodes[nodeID] == nil {
		return 0, false
	}
	stats := builder.qry.Nodes[nodeID].Stats
	if stats == nil || IsDefaultStats(stats) || math.IsNaN(stats.Outcnt) || math.IsInf(stats.Outcnt, 0) || stats.Outcnt < 0 || stats.Outcnt >= float64(^uint64(0)) {
		return 0, false
	}
	return uint64(math.Ceil(stats.Outcnt)), true
}

func rightDedupUsesIntHashMap(node *plan.Node) bool {
	keyWidth := 0
	conditions := colexec.SplitAndExprs(node.OnList)
	if len(conditions) == 0 {
		return false
	}
	for _, condition := range conditions {
		fn := condition.GetF()
		if fn == nil || len(fn.Args) != 2 {
			return false
		}

		// Equality operands normally have the same type after binding.  Taking
		// the wider side keeps the estimate conservative if coercion differs.
		width := max(rightDedupKeyWidth(fn.Args[0]), rightDedupKeyWidth(fn.Args[1]))
		if width > 8 || keyWidth > 8-width {
			return false
		}
		keyWidth += width
	}
	return keyWidth <= 8
}

func rightDedupKeyWidth(expr *plan.Expr) int {
	if expr == nil {
		return 128
	}
	typ := types.T(expr.Typ.Id)
	if typ.FixedLength() < 0 {
		return 128
	}
	width := typ.TypeLen()
	if width <= 0 {
		return 128
	}
	return width
}

func (builder *QueryBuilder) hasRecursiveScan(node *plan.Node) bool {
	return builder.hasRecursiveScanPath(node, nil)
}

func (builder *QueryBuilder) hasRecursiveScanPath(node *plan.Node, visited map[*plan.Node]struct{}) bool {
	if node == nil {
		return false
	}
	if node.NodeType == plan.Node_RECURSIVE_SCAN {
		return true
	}
	if visited == nil {
		visited = make(map[*plan.Node]struct{})
	}
	if _, ok := visited[node]; ok {
		return false
	}
	visited[node] = struct{}{}
	defer delete(visited, node)

	for _, nodeID := range node.Children {
		if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
			continue
		}
		if builder.hasRecursiveScanPath(builder.qry.Nodes[nodeID], visited) {
			return true
		}
	}
	return false
}

// compareStats orders join candidates: smaller selectivity first (to reduce
// data), and when the selectivity is very close, smaller outcnt first (join the
// smaller table first). It returns a three-way result (negative when stats1
// sorts before stats2).
//
// "Very close" is defined by bucketing selectivity onto a fixed 0.01 grid rather
// than a sliding |s1-s2| < 0.01 window. The window version is NOT transitive
// (a~b and b~c does not imply a~c), which makes it an invalid comparator for
// slices.SortFunc; the grid is a genuine strict weak ordering. See issue #25702.
func compareStats(stats1, stats2 *Stats) int {
	return compareStatsValues(
		stats1.Selectivity, stats1.Outcnt,
		stats2.Selectivity, stats2.Outcnt)
}

func compareStatsValues(selectivity1, outcnt1, selectivity2, outcnt2 float64) int {
	b1 := int64(math.Floor(selectivity1 / 0.01))
	b2 := int64(math.Floor(selectivity2 / 0.01))
	if b1 != b2 {
		return cmp.Compare(b1, b2)
	}
	// todo we need to calculate ndv of outcnt here
	return cmp.Compare(outcnt1, outcnt2)
}

func andSelectivity(s1, s2 float64) float64 {
	s1 = clampSelectivity(s1, 1)
	s2 = clampSelectivity(s2, 1)
	if s1 < s2 {
		s1, s2 = s2, s1
	}
	if s1 > 0.02 && s2 > 0.02 {
		return clampSelectivity(s1*s2, 1)
	}
	return clampSelectivity(math.Min(s1, s2)*math.Max(math.Pow(s1, s2), math.Pow(s2, s1)), 1)
}

func orSelectivity(s1, s2 float64) float64 {
	var s float64
	s1 = clampSelectivity(s1, 1)
	s2 = clampSelectivity(s2, 1)
	if s1 < s2 {
		s1, s2 = s2, s1
	}
	if math.Abs(s1-s2) < 0.001 && s1 < 0.2 {
		s = s1 + s2
	} else {
		s = math.Max(s1, s2) * 1.5
	}
	if s > 1 {
		return 1
	} else {
		return clampSelectivity(s, 1)
	}
}

func HasShuffleInPlan(qry *plan.Query) bool {
	for _, node := range qry.GetNodes() {
		if IsValidationPrivilegeCarrier(node) {
			continue
		}
		if node.NodeType != plan.Node_TABLE_SCAN && node.Stats.HashmapStats != nil && node.Stats.HashmapStats.Shuffle {
			return true
		}
	}
	return false
}

// dop tuning constants
const (
	// base block-to-core mapping for dop estimation
	dopBlocksBaseUnit    int32 = 16 // default: every ~16 blocks add a core
	dopBlocksPrepareUnit int32 = 64 // prepare: more conservative
	// A selective predicate can touch one object per key even when the row-count
	// estimate predicts only one block. Bound the extra local readers so a
	// clustered lookup does not create a pipeline for every key.
	sparseScanMinCandidates int32 = 8
	sparseScanMaxCandidates int32 = 64
	sparseScanMaxDOP        int32 = 16
)

// sparseScanCandidates counts literal probe values or bounded ranges on one
// column. It is an upper-bound parallelism hint, not an estimate of the blocks
// that will survive pruning.
func sparseScanCandidates(expr *plan.Expr) (*plan.ColRef, int32) {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return nil, 0
	}
	switch fn.Func.ObjName {
	case "in":
		if len(fn.Args) == 2 && fn.Args[0].GetCol() != nil && fn.Args[1].GetVec() != nil {
			return fn.Args[0].GetCol(), min(fn.Args[1].GetVec().GetLen(), sparseScanMaxCandidates)
		}
	case "or":
		if len(fn.Args) < 2 {
			return nil, 0
		}
		var column *plan.ColRef
		var count int32
		for _, arg := range fn.Args {
			armColumn, arm := sparseScanCandidates(arg)
			if arm == 0 || armColumn == nil || column != nil && (column.RelPos != armColumn.RelPos || column.ColPos != armColumn.ColPos) {
				return nil, 0
			}
			if column == nil {
				column = armColumn
			}
			count = min(count+arm, sparseScanMaxCandidates)
		}
		return column, count
	case "and":
		if len(fn.Args) == 2 {
			left, leftLower := sparseScanBound(fn.Args[0])
			right, rightLower := sparseScanBound(fn.Args[1])
			if left != nil && right != nil && left.RelPos == right.RelPos &&
				left.ColPos == right.ColPos && leftLower != rightLower {
				return left, 1
			}
		}
	case "in_range":
		if len(fn.Args) >= 3 && fn.Args[0].GetCol() != nil &&
			fn.Args[1].GetLit() != nil && fn.Args[2].GetLit() != nil {
			return fn.Args[0].GetCol(), 1
		}
	case "=":
		if len(fn.Args) == 2 {
			if col := fn.Args[0].GetCol(); col != nil && fn.Args[1].GetLit() != nil {
				return col, 1
			}
			if col := fn.Args[1].GetCol(); col != nil && fn.Args[0].GetLit() != nil {
				return col, 1
			}
		}
	}
	return nil, 0
}

func sparseScanBound(expr *plan.Expr) (*plan.ColRef, bool) {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 2 {
		return nil, false
	}
	col := fn.Args[0].GetCol()
	commuted := false
	if col == nil {
		col = fn.Args[1].GetCol()
		commuted = true
	}
	if col == nil || fn.Args[0].GetCol() != nil && fn.Args[1].GetCol() != nil {
		return nil, false
	}
	if !commuted && fn.Args[1].GetLit() == nil || commuted && fn.Args[0].GetLit() == nil {
		return nil, false
	}
	switch fn.Func.ObjName {
	case "<", "<=":
		return col, commuted
	case ">", ">=":
		return col, !commuted
	}
	return nil, false
}

func sparseScanDOP(node *plan.Node, ncpu int32) int32 {
	if node == nil || node.NodeType != plan.Node_TABLE_SCAN || node.Stats == nil ||
		node.Stats.TableCnt <= float64(blockThresholdForTpQuery*objectio.BlockMaxRows) {
		return 0
	}
	var candidates int32
	parallel := false
	for _, expr := range node.BlockFilterList {
		_, count := sparseScanCandidates(expr)
		parallel = parallel || count >= sparseScanMinCandidates
		if fn := expr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "or" {
			// Small range unions need fewer readers because each reader may
			// fetch the same index metadata before scanning its blocks.
			if count < blockThresholdForTpQuery {
				count = min(count, 4)
			} else {
				count = min(count, sparseScanMaxDOP)
			}
		}
		candidates = max(candidates, count)
	}
	if !parallel {
		return 0
	}
	return min(candidates, ncpu, sparseScanMaxDOP)
}

// A large IN list can be scattered even when the block estimate is one.
// Range unions have a useful block estimate; avoid promoting a range union
// whose values are all expected to reside in one or two blocks.
func sparseScanPromoteTP(node *plan.Node) bool {
	if sparseScanDOP(node, sparseScanMaxDOP) == 0 {
		return false
	}
	if node.Stats.BlockNum >= 4 {
		return true
	}
	for _, expr := range node.BlockFilterList {
		fn := expr.GetF()
		if fn != nil && fn.Func != nil && fn.Func.ObjName == "in" {
			_, count := sparseScanCandidates(expr)
			if count >= sparseScanMinCandidates {
				return true
			}
		}
	}
	return false
}

func calcDOP(ncpu int32, stats *plan.Stats, isPrepare bool) int32 {
	if ncpu <= 0 {
		return 1
	}

	baseUnit := dopBlocksBaseUnit
	if isPrepare {
		baseUnit = dopBlocksPrepareUnit
	}

	blocks := stats.BlockNum
	var ret int32 = 1
	if blocks > 0 {
		ret = blocks/baseUnit + 1
	}

	rs := stats.Rowsize
	if rs >= RowSizeThreshold {
		// very wide rows: be aggressive
		ret = stats.BlockNum
	}

	if ret > ncpu {
		ret = ncpu
	}
	if ret < 1 {
		ret = 1
	}
	return ret
}

// set node dop and left child recursively
func setNodeDOP(p *plan.Plan, rootID int32, dop int32) {
	qry := p.GetQuery()
	node := qry.Nodes[rootID]
	if len(node.Children) > 0 {
		setNodeDOP(p, node.Children[0], dop)
	}
	if node.NodeType == plan.Node_JOIN &&
		node.Stats != nil &&
		node.Stats.HashmapStats != nil &&
		node.Stats.HashmapStats.Shuffle {
		setNodeDOP(p, node.Children[1], dop)
	}
	if node.Stats != nil {
		if node.NodeType == plan.Node_INDEX_SEARCH_SCAN {
			dop = min(dop, vectorScanDOP(dop, node.IndexSearchScan, p.IsPrepare))
		}
		node.Stats.Dop = dop
	}
}

func CalcNodeDOP(p *plan.Plan, rootID int32, ncpu int32, lencn int) {
	qry := p.GetQuery()
	node := qry.Nodes[rootID]
	for i := range node.Children {
		CalcNodeDOP(p, node.Children[i], ncpu, lencn)
	}
	if node.NodeType == plan.Node_INDEX_SEARCH_SCAN {
		if node.Stats == nil {
			node.Stats = DefaultStats()
		}
		node.Stats.Dop = vectorScanDOP(ncpu, node.IndexSearchScan, p.IsPrepare)
		return
	}

	if node.NodeType == plan.Node_AGG && RequiresSingleStageDistinctAgg(node) {
		if node.Stats == nil {
			node.Stats = DefaultStats()
		}
		setNodeDOP(p, rootID, 1)
		node.Stats.ForceOneCN = true
		return
	}

	if node.Stats.HashmapStats != nil && node.Stats.HashmapStats.Shuffle && node.NodeType != plan.Node_TABLE_SCAN {
		if node.NodeType == plan.Node_JOIN && node.JoinType == plan.Node_DEDUP {
			setNodeDOP(p, rootID, ncpu)
		} else {
			// there was a weird calculate shuffle dop logic here, which does not really make any sense.
			// just use ncpu.
			dop := ncpu
			childDop := qry.Nodes[node.Children[0]].Stats.Dop
			if dop < childDop {
				dop = childDop
			}
			setNodeDOP(p, rootID, dop)
		}
	} else {
		node.Stats.Dop = calcDOP(ncpu, node.Stats, p.IsPrepare)
		if dop := sparseScanDOP(node, ncpu); dop > node.Stats.Dop {
			node.Stats.Dop = dop
		}
	}
}

func CalcQueryDOP(p *plan.Plan, ncpu int32, lencn int, typ ExecType) {
	qry := p.GetQuery()
	if typ == ExecTypeTP || ncpu == 1 {
		for i := range qry.Nodes {
			if IsValidationPrivilegeCarrier(qry.Nodes[i]) {
				continue
			}
			qry.Nodes[i].Stats.Dop = 1
		}
		return
	}
	for i := range qry.Steps {
		CalcNodeDOP(p, qry.Steps[i], ncpu, lencn)
	}
}

func GetExecType(qry *plan.Query, txnHaveDDL bool, isPrepare bool) ExecType {
	if GetForceScanOnMultiCN() {
		return ExecTypeAP_MULTICN
	}
	// Check if this query has expr-based shuffle (serial_full/serial in join conditions).
	// Such queries must run on a single CN to avoid multi-CN lock contention and enable spill.
	// We detect this by inspecting the actual join condition expression: if either side of
	// the equi-join condition is a function expression (not a plain column ref), it's expr-based.
	hasExprBasedShuffle := false
	hasForceOneCN := false
	vectorID, _, localIndexScans, distributedPRE := RequiredIVFPlacement(qry)
	for id, node := range qry.GetNodes() {
		if node == nil || IsValidationPrivilegeCarrier(node) {
			continue
		}
		if node.GetStats().GetForceOneCN() {
			_, localIndex := localIndexScans[int32(id)]
			if !distributedPRE || (!localIndex && int32(id) != vectorID) {
				hasForceOneCN = true
			}
		}
		if node.NodeType == plan.Node_INDEX_SEARCH_SCAN && !distributedPRE && IndexSearchScanPartitioned(node.IndexSearchScan) {
			for _, spec := range node.RuntimeFilterProbeList {
				if spec != nil && spec.MustApply && spec.UseMembershipFilter {
					hasForceOneCN = true
				}
			}
		}
		if node.Stats == nil || node.Stats.HashmapStats == nil {
			continue
		}
		if !node.Stats.HashmapStats.Shuffle {
			continue
		}
		if node.NodeType != plan.Node_JOIN {
			continue
		}
		idx := int(node.Stats.HashmapStats.ShuffleColIdx)
		if idx < 0 || idx >= len(node.OnList) {
			continue
		}
		cond := node.OnList[idx]
		condImpl, ok := cond.Expr.(*plan.Expr_F)
		if !ok || len(condImpl.F.Args) < 2 {
			continue
		}
		leftCol, _ := GetHashColumn(condImpl.F.Args[0])
		rightCol, _ := GetHashColumn(condImpl.F.Args[1])
		if leftCol == nil || rightCol == nil {
			hasExprBasedShuffle = true
			break
		}
	}
	canUseMultiCN := !txnHaveDDL && !hasExprBasedShuffle && !hasForceOneCN
	ret := ExecTypeTP
	for id, node := range qry.GetNodes() {
		if node == nil || IsValidationPrivilegeCarrier(node) {
			continue
		}
		switch node.NodeType {
		case plan.Node_RECURSIVE_CTE, plan.Node_RECURSIVE_SCAN:
			ret = ExecTypeAP_ONECN
		}
		stats := node.Stats
		if stats == nil || stats.BlockNum > int32(BlockThresholdForOneCN) && stats.Cost > float64(costThresholdForOneCN) {
			if !canUseMultiCN {
				return ExecTypeAP_ONECN
			} else {
				return ExecTypeAP_MULTICN
			}
		}
		if isPrepare {
			if ret != ExecTypeAP_MULTICN && (stats.BlockNum > blockThresholdForTpQuery*4 || stats.Cost > costThresholdForTpQuery*4) {
				ret = ExecTypeAP_ONECN
			}
		} else {
			if ret != ExecTypeAP_MULTICN && (stats.BlockNum > blockThresholdForTpQuery || stats.Cost > costThresholdForTpQuery) {
				ret = ExecTypeAP_ONECN
			}
		}
		// Preserve TP execution when PREPARE or max_dop=1 cannot use the extra readers.
		if !isPrepare && qry.GetMaxDop() != 1 && ret == ExecTypeTP && sparseScanPromoteTP(node) {
			ret = ExecTypeAP_ONECN
		}
		// A partitioned index search runs on every CN of an AP plan; any other
		// search plans like the table function it replaced.
		if node.NodeType == plan.Node_INDEX_SEARCH_SCAN && IndexSearchScanPartitioned(node.IndexSearchScan) {
			execType := ExecTypeAP_MULTICN
			if (stats.GetForceOneCN() && !(distributedPRE && int32(id) == vectorID)) || !canUseMultiCN {
				execType = ExecTypeAP_ONECN
			}
			if execType > ret {
				ret = execType
			}
		}
		if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil {
			// due to the inaccuracy of stats.Rowsize, currently only vector index tables are supported
			if (node.TableDef.TableType == catalog.SystemSI_IVFFLAT_TblType_Entries || node.TableDef.TableType == catalog.Hnsw_TblType_Storage) &&
				stats.Rowsize > RowSizeThreshold &&
				stats.BlockNum > LargeBlockThresholdForOneCN {
				execType := ExecTypeAP_ONECN
				if stats.BlockNum > LargeBlockThresholdForMultiCN && canUseMultiCN {
					execType = ExecTypeAP_MULTICN
				}
				if execType > ret {
					ret = execType
				}
			}
		}
		if node.NodeType != plan.Node_TABLE_SCAN && stats.HashmapStats != nil && stats.HashmapStats.Shuffle && ret != ExecTypeAP_MULTICN {
			ret = ExecTypeAP_ONECN
		}
	}
	return ret
}

func GetPlanTitle(qry *plan.Query, txnHaveDDL bool) string {
	ncpu := system.GoMaxProcs()
	switch GetExecType(qry, txnHaveDDL, false) {
	case ExecTypeTP:
		return "TP QUERY PLAN"
	case ExecTypeAP_ONECN:
		return "AP QUERY PLAN ON ONE CN(" + strconv.Itoa(ncpu) + " core)"
	case ExecTypeAP_MULTICN:
		return "AP QUERY PLAN ON MULTICN(" + strconv.Itoa(ncpu) + " core)"
	}
	return "QUERY PLAN"
}

func GetPhyPlanTitle(qry *plan.Query, txnHaveDDL bool) string {
	ncpu := system.GoMaxProcs()
	switch GetExecType(qry, txnHaveDDL, false) {
	case ExecTypeTP:
		return "TP QUERY PHYPLAN"
	case ExecTypeAP_ONECN:
		return "AP QUERY PHYPLAN ON ONE CN(" + strconv.Itoa(ncpu) + " core)"
	case ExecTypeAP_MULTICN:
		return "AP QUERY PHYPLAN ON MULTICN(" + strconv.Itoa(ncpu) + " core)"
	}
	return "QUERY PHYPLAN"
}

func PrintStats(qry *plan.Query) string {
	buf := bytes.NewBuffer(make([]byte, 0, 1024*64))
	buf.WriteString("Print Stats: \n")
	for _, node := range qry.GetNodes() {
		stats := node.Stats
		buf.WriteString(fmt.Sprintf("Node ID: %v, Node Type %v, ", node.NodeId, node.NodeType))
		if stats == nil {
			buf.WriteString("Stats: nil\n")
		} else {
			buf.WriteString(fmt.Sprintf("blocknum %v, outcnt %v \n", node.Stats.BlockNum, node.Stats.Outcnt))
		}
	}
	return buf.String()
}

func DeepCopyStats(stats *plan.Stats) *plan.Stats {
	if stats == nil {
		return nil
	}
	var hashmapStats *plan.HashMapStats
	if stats.HashmapStats != nil {
		hashmapStats = &plan.HashMapStats{
			HashmapSize:   stats.HashmapStats.HashmapSize,
			HashOnPK:      stats.HashmapStats.HashOnPK,
			Shuffle:       stats.HashmapStats.Shuffle,
			ShuffleColIdx: stats.HashmapStats.ShuffleColIdx,
			ShuffleType:   stats.HashmapStats.ShuffleType,
			ShuffleColMin: stats.HashmapStats.ShuffleColMin,
			ShuffleColMax: stats.HashmapStats.ShuffleColMax,
			ShuffleMethod: stats.HashmapStats.ShuffleMethod,
		}
		if len(stats.HashmapStats.StringRanges) > 0 {
			hashmapStats.StringRanges = slices.Clone(stats.HashmapStats.StringRanges)
			hashmapStats.Nullcnt = stats.HashmapStats.Nullcnt
		}
	}
	return &plan.Stats{
		BlockNum:     stats.BlockNum,
		Rowsize:      stats.Rowsize,
		Cost:         stats.Cost,
		Outcnt:       stats.Outcnt,
		TableCnt:     stats.TableCnt,
		Selectivity:  stats.Selectivity,
		HashmapStats: hashmapStats,
		ForceOneCN:   stats.ForceOneCN,
	}
}

func getOverlap(s *pb.StatsInfo, colname string) float64 {
	if s == nil || s.ShuffleRangeMap[colname] == nil {
		return 1.0
	}
	return s.ShuffleRangeMap[colname].Overlap
}

func calcBlockSelectivityUsingShuffleRange(s *pb.StatsInfo, colname string, expr *plan.Expr, sel float64) float64 {
	if fn := expr.GetF(); fn != nil {
		switch fn.Func.ObjName {
		case "isnull", "is_null", "prefix_eq", "prefix_in", "prefix_between", "prefix_in_range": //special handle
			return sel
		}
	}
	overlap := getOverlap(s, colname)
	if overlap < overlapThreshold/3 {
		//very good overlap
		return sel
	}
	_, _, _, _, hasDynamicParam := extractColRefAndLiteralsInFilter(expr)
	if hasDynamicParam {
		// assume dynamic parameter always has low selectivity
		if sel <= 0.02 {
			return sel * 50
		} else {
			return 1
		}
	}
	if overlap > overlapThreshold {
		if sel <= 0.002 {
			return sel * 500
		} else {
			return 1
		}
	}
	ret := sel * 100 / (1 - overlap)
	if ret > 1 {
		ret = 1
	}
	return ret
}

func (builder *QueryBuilder) canSkipStats() bool {
	return builder.skipStats || queryCanSkipStats(builder.qry)
}

func queryCanSkipStats(qry *plan.Query) bool {
	// LIMIT0 may move from PROJECT into a scan while the projection survives.
	// Only unary projection paths preserve this intentional zero-row model.
	if len(qry.Steps) == 1 {
		node := qry.Nodes[qry.Steps[0]]
		for {
			if node.Limit != nil {
				if literal := node.Limit.GetLit(); literal != nil {
					if value, ok := literal.Value.(*plan.Literal_U64Val); ok && value.U64Val == 0 {
						return true
					}
				}
			}
			if node.NodeType != plan.Node_PROJECT || len(node.Children) != 1 {
				break
			}
			node = qry.Nodes[node.Children[0]]
		}
	}
	//skip stats for select count(*) from xx
	if len(qry.Steps) == 1 && len(qry.Nodes) == 3 {
		project := qry.Nodes[qry.Steps[0]]
		if project.NodeType != plan.Node_PROJECT {
			return false
		}
		agg := qry.Nodes[project.Children[0]]
		if agg.NodeType != plan.Node_AGG {
			return false
		}
		if len(agg.AggList) != 1 || len(agg.GroupBy) != 0 {
			return false
		}
		if !IsBuiltinFunction(agg.AggList[0].GetF(), function.STARCOUNT) {
			return false
		}
		scan := qry.Nodes[agg.Children[0]]
		return scan.NodeType == plan.Node_TABLE_SCAN
	}

	return false
}

func (builder *QueryBuilder) hintQueryType() {
	if builder.optimizerHints == nil || builder.optimizerHints.execType == 0 {
		return
	}
	var estimates *plan.Stats
	switch builder.optimizerHints.execType {
	case 1:
		estimates = DefaultMinimalStats()
	case 2:
		estimates = DefaultBigStats()
	case 3:
		estimates = DefaultHugeStats()
	default:
		panic("wrong optimizer hints for execType!")
	}
	for _, node := range builder.qry.GetNodes() {
		// This override runs after runtime-filter generation and placement.
		// Replace cost estimates only: clearing ForceOneCN can strand a scan
		// waiting for a current-CN-only filter on a remote CN. HashmapStats
		// likewise contains already-selected hash/shuffle execution contracts.
		node.Stats.BlockNum = estimates.BlockNum
		node.Stats.Cost = estimates.Cost
		node.Stats.Outcnt = estimates.Outcnt
		node.Stats.Rowsize = estimates.Rowsize
		node.Stats.TableCnt = estimates.TableCnt
		node.Stats.Selectivity = estimates.Selectivity
	}
}

// CachedPlanStatsChanged admits reuse against the unfiltered counts captured
// in this generation. Ordinary estimates may drift by less than a factor of
// two; this is a reoptimization policy, not a bound on actual resource demand.
// Cartesian and resident RIGHT DEDUP plans retain exact admission. Execution
// ranges, Reset and allocation/spill remain responsible for runtime state.
func CachedPlanStatsChanged(p *plan.Plan, ctx CompilerContext, domains ...JoinDomainDependency) (bool, error) {
	// DML can invalidate an exact key set without moving the row count or
	// publishing a new ANALYZE generation. Recheck the original observation.
	for _, domain := range domains {
		if !domain.current(ctx.GetProcess()) {
			return true, nil
		}
	}
	qry := p.GetQuery()
	if qry == nil || queryCanSkipStats(qry) {
		return false, nil
	}
	strict := cachedPlanRequiresExactStats(qry)
	checkedHints, skipTableStats := false, false
	for _, node := range qry.Nodes {
		if node.NodeType == plan.Node_INDEX_SEARCH_SCAN && ivfCacheHintChanged(ctx, node.IndexSearchScan) {
			return true, nil
		}
		if node.NodeType != plan.Node_TABLE_SCAN || node.Stats == nil || node.TableDef == nil ||
			InternalTable(node.TableDef) {
			continue
		}
		if !checkedHints {
			builder := &QueryBuilder{qry: qry, compCtx: ctx}
			builder.parseOptimizeHints()
			// execType overrides scan costs, not the IVF cache hint on a later node.
			skipTableStats = builder.optimizerHints != nil && builder.optimizerHints.execType != 0
			checkedHints = true
		}
		if skipTableStats {
			continue
		}
		stats, err := statsForTableDef(ctx, node.ObjRef, node.TableDef, node.ScanSnapshot)
		if err != nil {
			return false, err
		}
		rows := defaultTableCount
		usable := StatsInfoUsable(stats)
		if usable {
			rows = stats.TableCnt
		}
		if cachedCardinalityNeedsRebuild(node.Stats.TableCnt, rows, strict || !usable) {
			return true, nil
		}
	}
	return false, nil
}

// Compare with the immutable generation baseline, never the last observation:
// gradual growth must eventually replan. Zero, unavailable observations and the
// existing conservative uint64-domain maximum do not receive a drift allowance.
func cachedCardinalityNeedsRebuild(captured, fresh float64, exact bool) bool {
	if math.IsNaN(captured) || math.IsInf(captured, 0) || captured < 0 {
		return true
	}
	if captured == fresh {
		return false
	}
	if exact || captured == 0 || fresh == 0 || captured >= float64(^uint64(0)) || fresh >= float64(^uint64(0)) {
		return true
	}
	return fresh >= 2*captured || captured >= 2*fresh
}

func cachedPlanRequiresExactStats(q *plan.Query) bool {
	if len(q.BackgroundQueries) != 0 || len(q.Steps) == 0 {
		return true
	}
	strictNode := func(n *plan.Node) bool {
		return n.NodeType == plan.Node_JOIN &&
			(n.JoinType == plan.Node_DEDUP && n.IsRightJoin || n.JoinType == plan.Node_INNER && len(n.OnList) == 0)
	}
	// Most reusable plans have no strict candidate. Avoid a traversal bitmap
	// on that hot path, while keeping invalid node references conservative.
	candidate := false
	for _, n := range q.Nodes {
		if n == nil {
			return true
		}
		candidate = candidate || strictNode(n)
		for _, child := range n.Children {
			if child < 0 || int(child) >= len(q.Nodes) {
				return true
			}
		}
	}
	for _, root := range q.Steps {
		if root < 0 || int(root) >= len(q.Nodes) {
			return true
		}
	}
	if !candidate {
		return false
	}
	// Prepared construction may leave abandoned joins in Nodes. Only an
	// executable strict join changes the policy; shared subtrees are visited
	// once, and a cycle is treated as unclassifiable.
	visited := make([]uint8, len(q.Nodes))
	var visit func(int32) bool
	visit = func(id int32) bool {
		if visited[id] == 1 {
			return true
		}
		if visited[id] == 2 {
			return false
		}
		visited[id] = 1
		n := q.Nodes[id]
		if strictNode(n) {
			return true
		}
		for _, child := range n.Children {
			if visit(child) {
				return true
			}
		}
		visited[id] = 2
		return false
	}
	for _, root := range q.Steps {
		if visit(root) {
			return true
		}
	}
	return false
}
