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

package function

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// BenchmarkDateColumnLessThan is Q12's l_commitdate < l_receiptdate: two
// DATE columns, one block of rows, compared through lessThanFn.
func BenchmarkDateColumnLessThan(b *testing.B) {
	const rows = 8192
	for _, withNulls := range []bool{false, true} {
		name := "no-nulls"
		if withNulls {
			name = "nulls"
		}
		b.Run(name, func(b *testing.B) {
			proc := testutil.NewProcess(b)
			defer proc.Free()
			mp := proc.Mp()
			left, right := vector.NewVec(types.T_date.ToType(), mp), vector.NewVec(types.T_date.ToType(), mp)
			defer left.Free(mp)
			defer right.Free(mp)
			for i := 0; i < rows; i++ {
				require.NoError(b, vector.AppendFixed(left, types.Date(9000+i*7%365), withNulls && i%97 == 0, mp))
				require.NoError(b, vector.AppendFixed(right, types.Date(9000+i*11%365), false, mp))
			}
			result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), mp)
			defer result.Free()
			parameters := []*vector.Vector{left, right}
			b.ResetTimer()
			for range b.N {
				if err := result.PreExtendAndReset(rows); err != nil {
					b.Fatal(err)
				}
				if err := lessThanFn(parameters, result, proc, rows); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
		})
	}
}
