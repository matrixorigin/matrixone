// Copyright 2021 - 2024 Matrix Origin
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
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	routing "github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"
	taeindex "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/require"
)

func TestStringRangeScanRoutesByExactHistogram(t *testing.T) {
	const (
		objectCount   = 4096
		rowsPerObject = 100
		tableID       = 34017
		column        = "k"
	)
	histogram := NewShuffleRange(true)
	histogram.SampleRatio = 1
	type testObject struct {
		stats  *objectio.ObjectStats
		center uint64
	}
	objects := make([]testObject, 0, objectCount)
	var minKey, maxKey uint64
	for i := 0; i < objectCount; i++ {
		key := 0x01000000 + i
		if i >= 256 {
			key = 0x41000000 + i - 256
		}
		upper := key
		if i == objectCount-1 {
			// One interval makes the histogram pass the planner's quality gate.
			upper++
		}
		lo := []byte(fmt.Sprintf("%08x-00", key))
		hi := []byte(fmt.Sprintf("%08x-99", upper))
		histogram.UpdateString(lo, hi, rowsPerObject, 0)
		zm := taeindex.NewZM(types.T_varchar, 0)
		taeindex.UpdateZM(zm, lo)
		taeindex.UpdateZM(zm, hi)
		var id types.Objectid
		binary.BigEndian.PutUint32(id[:], uint32(i))
		obj := objectio.NewObjectStatsWithObjectID(&id, false, false, true)
		objectio.SetObjectStatsSortKeyZoneMap(obj, zm)
		objectio.SetObjectStatsRowCnt(obj, rowsPerObject)
		loKey, hiKey := binary.BigEndian.Uint64(lo), binary.BigEndian.Uint64(hi)
		if i == 0 {
			minKey = loKey
		}
		maxKey = hiKey
		objects = append(objects, testObject{stats: obj, center: loKey/2 + hiKey/2})
	}

	histogram.Eval()
	histogram.ReleaseUnused()
	require.Less(t, histogram.Uniform, uniformThreshold)
	stats := NewStatsInfo()
	stats.TableCnt = objectCount * rowsPerObject
	stats.NdvMap[column] = ShuffleThreshHoldOfNDV
	stats.MinValMap[column], stats.MaxValMap[column] = float64(minKey), float64(maxKey)
	stats.ShuffleRangeMap[column] = histogram
	wire, err := stats.Marshal()
	require.NoError(t, err)
	var restoredStats pb.StatsInfo
	require.NoError(t, restoredStats.Unmarshal(wire))
	cache := NewStatsCache()
	cache.Set(tableID, &restoredStats)

	ctx := &statsCacheCompilerContext{MockCompilerContext: NewMockCompilerContext(false, newPlanTestProcess(t)), statsCache: cache}
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	node := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, Stats: &planpb.Stats{
		TableCnt: stats.TableCnt, HashmapStats: &planpb.HashMapStats{},
	}, TableDef: &planpb.TableDef{
		TblId:         tableID,
		Pkey:          &planpb.PrimaryKeyDef{PkeyColName: column, Names: []string{column}},
		Name2ColIndex: map[string]int32{column: 0},
		Cols:          []*planpb.ColDef{{Name: column, Typ: planpb.Type{Id: int32(types.T_varchar)}}},
	}}
	determineShuffleForScan(node, builder)
	require.Equal(t, planpb.ShuffleType_Range, node.Stats.HashmapStats.ShuffleType)
	require.Nil(t, node.Stats.HashmapStats.Ranges)
	require.Equal(t, histogram.StringResult, node.Stats.HashmapStats.StringRanges)
	// 1023 equal-rank candidates. Two buckets select rank 2044, where the key
	// is 410006fc in the fixture. Its low byte cannot survive float rounding.
	boundary := binary.BigEndian.Uint64([]byte("410006fc"))
	copied := DeepCopyNode(node)
	require.Len(t, copied.Stats.HashmapStats.StringRanges, pb.DefaultEvalSize-1)
	node.Stats.HashmapStats.StringRanges[510] = 0
	require.Equal(t, boundary, copied.Stats.HashmapStats.StringRanges[510])
	node.Stats.HashmapStats.StringRanges[510] = boundary
	wire, err = copied.Marshal()
	require.NoError(t, err)
	var restored planpb.Node
	require.NoError(t, restored.Unmarshal(wire))

	owners := func(scan *planpb.Node, exactBoundary uint64) []int {
		t.Helper()
		result := make([]int, len(objects))
		params := [2]engine.RangesShuffleParam{
			{Node: scan, CNCNT: 2, CNIDX: 0},
			{Node: scan, CNCNT: 2, CNIDX: 1},
		}
		var routedRows [2]uint32
		for i, obj := range objects {
			left := !routing.ShouldSkipObject(&params[0], obj.stats)
			right := !routing.ShouldSkipObject(&params[1], obj.stats)
			require.NotEqual(t, left, right, "object %d must have exactly one owner", i)
			if right {
				result[i] = 1
			}
			if exactBoundary != 0 {
				require.Equal(t, obj.center <= exactBoundary, left, "object %d", i)
			}
			routedRows[result[i]] += obj.stats.Rows()
		}
		require.Equal(t, uint32(objectCount*rowsPerObject), routedRows[0]+routedRows[1])
		t.Logf("exact boundary %#x, rows per CN %v", exactBoundary, routedRows)
		return result
	}
	exactOwners := owners(&restored, boundary)

	// The packed first-column path uses the same selected histogram, with
	// equality belonging to the left bucket.
	composite := DeepCopyNode(&restored)
	composite.TableDef.Pkey.Names = []string{column, "second"}
	packer := types.NewPacker()
	defer packer.Close()
	var id types.Objectid
	obj := objectio.NewObjectStatsWithObjectID(&id, false, false, true)
	for _, key := range []uint64{boundary, boundary + 2} {
		packer.Reset()
		packer.EncodeStringType(binary.BigEndian.AppendUint64(nil, key))
		packer.EncodeInt32(1)
		zm := taeindex.NewZM(types.T_varchar, 0)
		taeindex.UpdateZM(zm, packer.Bytes())
		objectio.SetObjectStatsSortKeyZoneMap(obj, zm)
		params := engine.RangesShuffleParam{Node: composite, CNCNT: 2, CNIDX: 0}
		require.Equal(t, key > boundary, routing.ShouldSkipObject(&params, obj))
	}

	restoredStats.NullCntMap = map[string]uint64{column: uint64(stats.TableCnt) / 2}
	determineShuffleForScan(&restored, builder)
	nullHeavy := DeepCopyNode(&restored)
	require.Equal(t, int64(stats.TableCnt)/2, nullHeavy.Stats.HashmapStats.Nullcnt)
	nullBoundary := binary.BigEndian.Uint64([]byte("01000004"))
	require.NotEqual(t, exactOwners, owners(nullHeavy, nullBoundary))
	delete(restoredStats.NullCntMap, column)

	// Replanning with an otherwise identical but rejected histogram clears the
	// old exact range. Missing statistics must select the same min/max fallback.
	restoredStats.ShuffleRangeMap[column].Uniform = uniformThreshold
	determineShuffleForScan(&restored, builder)
	require.Equal(t, planpb.ShuffleType_Range, restored.Stats.HashmapStats.ShuffleType)
	require.Empty(t, restored.Stats.HashmapStats.StringRanges)
	fallbackOwners := owners(&restored, 0)
	require.NotEqual(t, exactOwners, fallbackOwners)
	delete(restoredStats.ShuffleRangeMap, column)
	determineShuffleForScan(&restored, builder)
	require.Equal(t, fallbackOwners, owners(&restored, 0))

	// An old producer sends only float ranges. Its plan wire data continues
	// to select the legacy NULL-heavy boundary in the object sampler.
	legacy := []float64{float64(minKey + 4096), float64(maxKey), float64(maxKey + 4096), float64(maxKey + 8192)}
	restoredStats.ShuffleRangeMap[column] = &pb.ShuffleRange{IsStrType: true, Result: legacy}
	restoredStats.NullCntMap[column] = uint64(stats.TableCnt) / 2
	determineShuffleForScan(&restored, builder)
	require.Equal(t, legacy, restored.Stats.HashmapStats.Ranges)
	legacyCopy := DeepCopyNode(&restored)
	require.Nil(t, legacyCopy.Stats.HashmapStats.Ranges)
	require.Zero(t, legacyCopy.Stats.HashmapStats.Nullcnt)
	wire, err = restored.Marshal()
	require.NoError(t, err)
	var legacyPlan planpb.Node
	require.NoError(t, legacyPlan.Unmarshal(wire))
	owners(&legacyPlan, uint64(legacy[0]))

	restoredStats.ShuffleRangeMap[column] = histogram
	determineShuffleForScan(&restored, builder)
	require.NotEmpty(t, restored.Stats.HashmapStats.StringRanges)
	builder.optimizerHints = &OptimizerHints{determineShuffle: 2}
	determineShuffleForScan(&restored, builder)
	require.Equal(t, planpb.ShuffleType_Hash, restored.Stats.HashmapStats.ShuffleType)
	require.Empty(t, restored.Stats.HashmapStats.StringRanges)
	builder.optimizerHints = nil
	determineShuffleForScan(&restored, builder)
	require.NotEmpty(t, restored.Stats.HashmapStats.StringRanges)
	cache.Delete(tableID)
	determineShuffleForScan(&restored, builder)
	require.Equal(t, planpb.ShuffleType_Hash, restored.Stats.HashmapStats.ShuffleType)
	require.Empty(t, restored.Stats.HashmapStats.StringRanges)
}

func TestDetermineShuffleForDedupJoinReplacesScanHistogram(t *testing.T) {
	const (
		column   = "k"
		base     = uint64(0x4100000000000000)
		rowCount = 1_000_000
	)
	cache := NewStatsCache()
	ctx := &statsCacheCompilerContext{MockCompilerContext: NewMockCompilerContext(false, newPlanTestProcess(t)), statsCache: cache}
	builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
	left := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{0}, Stats: DefaultStats(),
		TableDef: &planpb.TableDef{
			TblId:         34017,
			Pkey:          &planpb.PrimaryKeyDef{PkeyColName: column, Names: []string{column}},
			Name2ColIndex: map[string]int32{column: 0},
			Cols:          []*planpb.ColDef{{Name: column, Typ: planpb.Type{Id: int32(types.T_varchar)}}},
		}}
	left.Stats.Outcnt = rowCount
	right := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{1}, Stats: DefaultStats(),
		TableDef: left.TableDef}
	right.Stats.Outcnt, right.Stats.TableCnt = rowCount, rowCount
	builder.qry.Nodes = []*planpb.Node{left, right}
	builder.tag2Table[0], builder.tag2Table[1] = left.TableDef, right.TableDef

	stats := NewStatsInfo()
	stats.MinValMap[column], stats.MaxValMap[column] = float64(base), float64(base+1<<20)
	stats.NullCntMap[column] = 31
	cache.Set(left.TableDef.TblId, stats)
	condition := makeShuffleJoinEquality(t, types.T_varchar, ShuffleThreshHoldOfNDV, 0, 1, 0)

	var id types.Objectid
	obj := objectio.NewObjectStatsWithObjectID(&id, false, false, true)
	zm := taeindex.NewZM(types.T_varchar, 0)
	taeindex.UpdateZM(zm, binary.BigEndian.AppendUint64(nil, base+6144))
	objectio.SetObjectStatsSortKeyZoneMap(obj, zm)

	for _, tc := range []struct {
		name   string
		legacy []float64
	}{
		{name: "legacy", legacy: []float64{float64(base), float64(base + 4096), float64(base + 8192), float64(base + 16384)}},
		{name: "no histogram"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stats.ShuffleRangeMap[column] = &pb.ShuffleRange{IsStrType: true, Result: tc.legacy}
			right.Stats.HashmapStats = &planpb.HashMapStats{
				StringRanges: []uint64{base, base + 16384, base + 32768, base + 65536},
				Nullcnt:      17,
			}
			join := &planpb.Node{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_DEDUP, IsRightJoin: true,
				Children: []int32{0, 1}, OnList: []*planpb.Expr{condition}, Stats: DefaultStats()}
			join.Stats.HashmapStats.HashmapSize = rowCount
			determineShuffleForJoin(join, builder)

			require.True(t, join.Stats.HashmapStats.Shuffle)
			require.Equal(t, planpb.ShuffleType_Range, right.Stats.HashmapStats.ShuffleType)
			require.Equal(t, tc.legacy, join.Stats.HashmapStats.Ranges)
			require.Equal(t, tc.legacy, right.Stats.HashmapStats.Ranges)
			require.Nil(t, right.Stats.HashmapStats.StringRanges)
			require.Equal(t, int64(17), right.Stats.HashmapStats.Nullcnt)
			require.Equal(t, int64(31), join.Stats.HashmapStats.Nullcnt)
			require.Equal(t, float64(rowCount), right.Stats.TableCnt)
			join.Stats.TableCnt = rowCount
			_, rowBoundaries := routing.RangeBoundaries(types.T_varchar, join.Stats, 2)
			params := engine.RangesShuffleParam{Node: right, CNCNT: 2}
			require.Equal(t, tc.legacy != nil, routing.ShouldSkipObject(&params, obj))
			require.Equal(t, rowBoundaries, params.ShuffleRangeUint64)
		})
	}
}
