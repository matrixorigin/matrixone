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

package disttae

import (
	"context"
	"encoding/binary"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/require"
)

func TestStringShuffleRangeKeepsObjectZoneMaps(t *testing.T) {
	objects := []struct {
		min, max string
		rows     int64
	}{
		{"01000012", "01000fed", 5000},
		{"41000034", "41000fcb", 10000},
		{"41010056", "41010fa9", 60000},
		{"41020078", "41020f98", 25004},
	}
	var expected []uint64
	// Start at each object so the first zone map's minimum, maximum, or
	// both will change when the collector widens the accumulated map.
	for first := range objects {
		histogram := statsinfo.ShuffleRange{IsStrType: true, SampleRatio: 1}
		accumulated := index.NewZM(types.T_varchar, 0)
		for offset := range objects {
			obj := objects[(first+offset)%len(objects)]
			objectMap := index.NewZM(types.T_varchar, 0)
			index.UpdateZM(objectMap, []byte(obj.min))
			index.UpdateZM(objectMap, []byte(obj.max))
			index.UpdateZM(accumulated, objectMap.GetMinBuf())
			index.UpdateZM(accumulated, objectMap.GetMaxBuf())
			if offset == 0 {
				histogram.UpdateString(accumulated.GetMinBuf(), accumulated.GetMaxBuf(), obj.rows, 0)
			} else {
				histogram.UpdateString(objectMap.GetMinBuf(), objectMap.GetMaxBuf(), obj.rows, 0)
			}
		}
		require.Equal(t, objects[0].min, string(accumulated.GetMinBuf()))
		require.Equal(t, objects[3].max, string(accumulated.GetMaxBuf()))
		require.Equal(t, objects[first].min, string(histogram.Mins[0]), "first object %d", first)
		require.Equal(t, objects[first].max, string(histogram.Maxs[0]), "first object %d", first)
		histogram.Eval()
		require.Empty(t, histogram.Result)
		require.Len(t, histogram.StringResult, statsinfo.DefaultEvalSize-1)
		median := histogram.StringResult[len(histogram.StringResult)/2-1]
		require.Greater(t, median, binary.BigEndian.Uint64([]byte(objects[2].min)))
		require.Less(t, median, binary.BigEndian.Uint64([]byte(objects[2].max)))
		if first == 0 {
			expected = histogram.StringResult
		} else {
			require.Equal(t, expected, histogram.StringResult, "first object %d", first)
		}
	}
}

func TestPatchStatsStringShuffleResult(t *testing.T) {
	key := statsinfo.StatsInfoKey{AccId: 1, DatabaseID: 2, TableID: 3}
	exact := []uint64{1<<63 | 1, 1<<63 | 3}
	legacy := []float64{1, 2}
	gs := &GlobalStats{}
	gs.mu.cond = sync.NewCond(&gs.mu.Mutex)
	gs.mu.statsInfoMap = make(statsByTable[*statsinfo.StatsInfo])
	gs.mu.statsInfoMap.set(key, &statsinfo.StatsInfo{
		NdvMap: map[string]float64{"replace": 100},
		ShuffleRangeMap: map[string]*statsinfo.ShuffleRange{
			"replace": {IsStrType: true, StringResult: exact},
			"clear":   {IsStrType: true, StringResult: exact},
			"keep":    {IsStrType: true, Result: legacy, StringResult: exact},
		},
	})
	ctx := context.Background()
	retained := gs.Get(ctx, key, false)
	require.NotNil(t, retained)
	uniform := 0.25
	replacement := []float64{7, 8}
	patch := &PatchArgs{
		NdvMap: map[string]float64{"replace": 200},
		ShuffleRangeMap: map[string]*ShuffleRangePartialUpdate{
			"replace": {Result: replacement},
			"clear":   {Result: []float64{}},
			"keep":    {Uniform: &uniform},
			"new":     {Uniform: &uniform},
		},
	}
	require.NoError(t, gs.PatchStats(key, patch))
	require.Equal(t, exact, retained.ShuffleRangeMap["replace"].StringResult)
	require.Equal(t, exact, retained.ShuffleRangeMap["clear"].StringResult)
	require.Zero(t, retained.ShuffleRangeMap["keep"].Uniform)
	require.NotContains(t, retained.ShuffleRangeMap, "new")
	require.Equal(t, float64(100), retained.NdvMap["replace"])

	published := gs.Get(ctx, key, false)
	require.Equal(t, float64(200), published.NdvMap["replace"])
	replacement[0] = 99
	got := published.ShuffleRangeMap
	require.Equal(t, []float64{7, 8}, got["replace"].Result)
	require.Nil(t, got["replace"].StringResult)
	require.Equal(t, []float64{}, got["clear"].Result)
	require.Nil(t, got["clear"].StringResult)
	require.Equal(t, exact, got["keep"].StringResult)
	require.Equal(t, legacy, got["keep"].Result)
	require.Equal(t, uniform, got["keep"].Uniform)
	require.Equal(t, uniform, got["new"].Uniform)
}
