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

package aggexec

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAggregateTraits(t *testing.T) {
	orderSensitive := map[int64]bool{
		AggIdOfGroupConcat: true, AggIdOfJsonArrayAgg: true, AggIdOfJsonObjectAgg: true, AggIdOfUda: true,
	}
	singleStage := map[int64]bool{
		AggIdOfPercentileCont: true, AggIdOfPercentileDisc: true, AggIdOfQuantileExactWeighted: true,
		AggIdOfUda: true,
	}
	windowMode := map[int64]WindowMode{
		AggIdOfCountStar: WindowFullPartition, AggIdOfCountColumn: WindowFullPartition,
		AggIdOfSum: WindowFullPartition, AggIdOfAvg: WindowFullPartition,
		AggIdOfMin: WindowFullPartition, AggIdOfMax: WindowFullPartition,
		AggIdOfBitmapOr: WindowFullPartition, AggIdOfBitmapConstruct: WindowFullPartition,
		AggIdOfMedian: WindowAllPartitions, AggIdOfApproxPercentile: WindowAllPartitions,
		AggIdOfPercentileCont: WindowAllPartitions, AggIdOfPercentileDisc: WindowAllPartitions,
		AggIdOfQuantileExactWeighted: WindowAllPartitions,
		AggIdOfUda:                   WindowFullPartition,
	}
	for id, traits := range aggregateTraits {
		require.Equal(t, orderSensitive[id], traits.OrderSensitive, "aggregate %d", id)
		require.Equal(t, singleStage[id], traits.SingleStage, "aggregate %d", id)
		require.Equal(t, windowMode[id], traits.WindowMode, "aggregate %d", id)
		require.Equal(t, windowMode[id] != WindowPerRow, traits.WindowMode.EvaluatesFullPartition())
		require.Equal(t, id == AggIdOfCountColumn, traits.DistinctMerges, "aggregate %d", id)
	}

	// Window functions that are not aggregates, and aggregates without an
	// entry (the internal COUNT of NULL rows), get the traits that
	// keep a plan correct: input order kept, one stage, no merged DISTINCT,
	// per-row window state.
	for _, id := range []int64{-1, 0, AggIdOfCountNullRows, WinIdOfRank, 1 << 62} {
		traits := TraitsOf(id)
		require.Equal(t, unknownAggregateTraits, traits, "aggregate %d", id)
		require.True(t, traits.OrderSensitive)
		require.True(t, traits.SingleStage)
		require.False(t, traits.DistinctMerges)
		require.Equal(t, WindowPerRow, traits.WindowMode)
		require.False(t, traits.WindowMode.EvaluatesFullPartition())
	}
}
