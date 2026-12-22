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
	"math"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestFloatSumAvgBulkMatchesBatch(t *testing.T) {
	for _, typ := range []types.Type{types.T_float32.ToType(), types.T_float64.ToType()} {
		max := math.MaxFloat64
		if typ.Oid == types.T_float32 {
			max = math.MaxFloat32
		}
		// First live row at a word boundary, then a full word and a partial
		// tail. The bitmap may end well before the last live row.
		values := make([]float64, 259)
		missing := make([]bool, len(values))
		for i := range values {
			values[i] = float64(i + 1)
			missing[i] = i < 64 || i == 65 || i == 127
		}
		values[64], values[66], values[67] = max, -max, 3
		cases := []struct {
			name     string
			values   []float64
			nulls    []bool
			constant bool
			n        int
		}{
			{name: "empty"},
			{name: "nullable word boundaries", values: values, nulls: missing},
			{name: "flat", values: []float64{1.25, -0.75, math.SmallestNonzeroFloat32, 3}},
			{name: "nullable", values: []float64{42, -1.25, 42, 2.75}, nulls: []bool{true, false, true, false}},
			{name: "all null", values: []float64{1, 2}, nulls: []bool{true, true}},
			{name: "constant", values: []float64{1.25}, constant: true, n: 23},
			{name: "constant null", constant: true, n: 23},
			{name: "signed zero", values: []float64{math.Copysign(0, -1), math.Copysign(0, -1)}},
			{name: "overflow and cancellation", values: []float64{max, max, -max, -max}},
			{name: "infinities", values: []float64{math.Inf(1), math.Inf(-1)}},
			{name: "nan", values: []float64{1, math.NaN(), 2}},
		}
		for _, isSum := range []bool{true, false} {
			name := "avg"
			aggID := AggIdOfAvg
			if isSum {
				name = "sum"
				aggID = AggIdOfSum
			}
			for _, tc := range cases {
				t.Run(typ.Oid.String()+"/"+name+"/"+tc.name, func(t *testing.T) {
					mp := mpool.MustNewZero()
					t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
					vec := makeFloatBulkTestVector(t, mp, typ, tc.values, tc.nulls, tc.constant, tc.n)
					batch := makeSumAvgExec(mp, isSum, aggID, false, typ)
					bulk := makeSumAvgExec(mp, isSum, aggID, false, typ)
					defer batch.Free()
					defer bulk.Free()
					require.NoError(t, batch.GroupGrow(2))
					require.NoError(t, bulk.GroupGrow(2))
					groups := slices.Repeat([]uint64{2}, vec.Length())
					// Two batches also exercise accumulation into an existing state.
					for range 2 {
						require.NoError(t, batch.BatchFill(0, groups, []*vector.Vector{vec}))
						require.NoError(t, bulk.BulkFill(1, []*vector.Vector{vec}))
					}
					want, err := batch.Flush()
					require.NoError(t, err)
					got, err := bulk.Flush()
					require.NoError(t, err)
					require.Len(t, want, 1)
					require.Len(t, got, 1)
					defer want[0].Free(mp)
					defer got[0].Free(mp)
					for i := 0; i < 2; i++ {
						require.Equal(t, want[0].IsNull(uint64(i)), got[0].IsNull(uint64(i)))
						if want[0].IsNull(uint64(i)) {
							continue
						}
						w := vector.MustFixedColNoTypeCheck[float64](want[0])[i]
						g := vector.MustFixedColNoTypeCheck[float64](got[0])[i]
						if math.IsNaN(w) {
							require.True(t, math.IsNaN(g))
						} else {
							require.Equal(t, math.Float64bits(w), math.Float64bits(g))
						}
					}
				})
			}
		}
	}
}

func makeFloatBulkTestVector(t *testing.T, mp *mpool.MPool, typ types.Type, values []float64, nulls []bool, constant bool, n int) *vector.Vector {
	t.Helper()
	if constant {
		if len(values) == 0 {
			vec := vector.NewConstNull(typ, n, mp)
			t.Cleanup(func() { vec.Free(mp) })
			return vec
		}
		if typ.Oid == types.T_float32 {
			vec, err := vector.NewConstFixed(typ, float32(values[0]), n, mp)
			t.Cleanup(func() { vec.Free(mp) })
			require.NoError(t, err)
			return vec
		}
		vec, err := vector.NewConstFixed(typ, values[0], n, mp)
		t.Cleanup(func() { vec.Free(mp) })
		require.NoError(t, err)
		return vec
	}
	vec := vector.NewVec(typ)
	t.Cleanup(func() { vec.Free(mp) })
	for i, value := range values {
		isNull := len(nulls) != 0 && nulls[i]
		var err error
		if typ.Oid == types.T_float32 {
			err = vector.AppendFixed(vec, float32(value), isNull, mp)
		} else {
			err = vector.AppendFixed(vec, value, isNull, mp)
		}
		require.NoError(t, err)
	}
	return vec
}
