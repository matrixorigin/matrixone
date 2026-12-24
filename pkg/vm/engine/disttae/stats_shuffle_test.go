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
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/stretchr/testify/require"
)

func TestPatchStatsStringShuffleResult(t *testing.T) {
	key := statsinfo.StatsInfoKey{AccId: 1, DatabaseID: 2, TableID: 3}
	exact := []uint64{1<<63 | 1, 1<<63 | 3}
	legacy := []float64{1, 2}
	gs := &GlobalStats{}
	gs.mu.cond = sync.NewCond(&gs.mu.Mutex)
	gs.mu.statsInfoMap = make(statsByTable[*statsinfo.StatsInfo])
	gs.mu.statsInfoMap.set(key, &statsinfo.StatsInfo{NdvMap: map[string]float64{"replace": 2}, ShuffleRangeMap: map[string]*statsinfo.ShuffleRange{
		"replace": {IsStrType: true, StringResult: exact},
		"clear":   {IsStrType: true, StringResult: exact},
		"keep":    {IsStrType: true, Result: legacy, StringResult: exact},
	}})
	before := gs.Get(t.Context(), key, false)
	replaced := before.ShuffleRangeMap["replace"]
	uniform := 0.25
	patch := &PatchArgs{NdvMap: map[string]float64{"replace": 3}, ShuffleRangeMap: map[string]*ShuffleRangePartialUpdate{
		"replace": {Result: []float64{7, 8}},
		"clear":   {Result: []float64{}},
		"keep":    {Uniform: &uniform},
	}}
	// Read a retained generation without holding the cache lock, as the planner does.
	start := make(chan struct{})
	read := make(chan []uint64, 1)
	go func() {
		<-start
		read <- replaced.StringResult
	}()
	close(start)
	err := gs.PatchStats(key, patch)
	require.Equal(t, exact, <-read)
	require.NoError(t, err)
	require.Equal(t, exact, replaced.StringResult)
	require.Zero(t, before.ShuffleRangeMap["keep"].Uniform)
	require.EqualValues(t, 2, before.NdvMap["replace"])
	require.EqualValues(t, 3, gs.mu.statsInfoMap.get(key).NdvMap["replace"])
	got := gs.mu.statsInfoMap.get(key).ShuffleRangeMap
	require.Equal(t, []float64{7, 8}, got["replace"].Result)
	require.Nil(t, got["replace"].StringResult)
	require.Equal(t, []float64{}, got["clear"].Result)
	require.Nil(t, got["clear"].StringResult)
	require.Equal(t, exact, got["keep"].StringResult)
	require.Equal(t, legacy, got["keep"].Result)
	require.Equal(t, uniform, got["keep"].Uniform)
}
