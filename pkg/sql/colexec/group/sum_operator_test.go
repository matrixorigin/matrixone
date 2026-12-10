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

package group

import (
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// TestGroupOperatorSumAddsDoublesPerFill: through the group operator, a SUM
// over DOUBLE adds as before: the operator fills hashmap.UnitLimit rows of a
// batch at a time, each fill sums its rows of a group in row order from
// zero, and that sum adds to the group's. Finite values that cancel stay
// finite where they did: [-1e308, 0, 0, 0, 1e308, 1e308, -1e308, -1e308]
// sums to -1e308, and 1e308, 255 zeros, then 1e308, -1e308, 0, 0 (the last
// four in a fill of their own) to 1e308.
func TestGroupOperatorSumAddsDoublesPerFill(t *testing.T) {
	cancel := []float64{-1e308, 0, 0, 0, 1e308, 1e308, -1e308, -1e308}
	boundary := make([]float64, 260)
	boundary[0], boundary[256], boundary[257] = 1e308, 1e308, -1e308
	// Values of many magnitudes, whose rounding depends on the order.
	mixed := make([]float64, 3*8192+77)
	seed := uint64(11)
	for i := range mixed {
		seed = seed*6364136223846793005 + 1442695040888963407
		mixed[i] = math.Ldexp(float64(seed>>11)/(1<<53)-0.5, int(seed>>3%80)-40)
	}
	for _, tc := range []struct {
		name   string
		values []float64
		size   int // rows per input batch
		ndv    int // 0: scalar
	}{
		{"cancel/scalar", cancel, len(cancel), 0},
		{"cancel/scalar/batch=3", cancel, 3, 0},
		{"cancel/grouped", cancel, len(cancel), 1},
		{"cancel/reversed", reversed(cancel), len(cancel), 0},
		{"boundary/scalar", boundary, len(boundary), 0},
		{"boundary/grouped", boundary, len(boundary), 1},
		{"mixed/scalar", mixed, 8192, 0},
		{"mixed/scalar/batch=100", mixed, 100, 0},
		{"mixed/groups=3", mixed, 8192, 3},
		{"mixed/groups=300", mixed, 8192, 300},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			value := func(row int) any { return tc.values[row] }
			var batches []*batch.Batch
			for start := 0; start < len(tc.values); start += tc.size {
				batches = append(batches, sumInputBatch(t, proc, types.T_float64.ToType(),
					start, min(tc.size, len(tc.values)-start), tc.ndv, value))
			}
			// The keys are those of sumInputBatch; 0 for a scalar SUM.
			want := map[int32]float64{}
			for start := 0; start < len(tc.values); start += tc.size {
				end := min(start+tc.size, len(tc.values))
				for fill := start; fill < end; fill += hashmap.UnitLimit {
					sums := map[int32]float64{}
					for row := fill; row < min(fill+hashmap.UnitLimit, end); row++ {
						sums[int32(row*7919%max(tc.ndv, 1))] += tc.values[row]
					}
					for key, sum := range sums {
						want[key] += sum
					}
				}
			}
			got := map[int32]float64{}
			err := runSumOperator(proc, tc.ndv, sumOfColumn(t, 1, types.T_float64.ToType()), batches,
				func(result *batch.Batch) {
					sums := result.Vecs[len(result.Vecs)-1]
					for row := range result.RowCount() {
						key := int32(0)
						if tc.ndv > 0 {
							key = vector.GetFixedAtNoTypeCheck[int32](result.Vecs[0], row)
						}
						require.False(t, sums.IsNull(uint64(row)))
						got[key] = vector.GetFixedAtNoTypeCheck[float64](sums, row)
					}
				})
			require.NoError(t, err)
			require.Len(t, got, len(want))
			for key, sum := range want {
				require.Equal(t, math.Float64bits(sum), math.Float64bits(got[key]),
					"group %d: want %v, got %v", key, sum, got[key])
			}
			for _, bat := range batches {
				bat.Clean(proc.Mp())
			}
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func reversed(values []float64) []float64 {
	out := make([]float64, len(values))
	for i, v := range values {
		out[len(values)-1-i] = v
	}
	return out
}
