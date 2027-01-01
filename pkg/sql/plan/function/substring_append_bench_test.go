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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

// BenchmarkSubstringBatch evaluates SUBSTRING on one scan batch through the
// result wrapper, as the expression executor does.
func BenchmarkSubstringBatch(b *testing.B) {
	const rows = 8192
	for _, c := range []struct {
		name          string
		value         func(int) string
		start, length int64
		nulls         bool
	}{
		{"prefix2", func(i int) string { return fmt.Sprintf("%02d-%03d-%03d-%04d", 10+i%25, i%1000, i%997, i%9973) }, 1, 2, false},
		{"prefix2/null", func(i int) string { return fmt.Sprintf("%02d-%03d-%03d-%04d", 10+i%25, i%1000, i%997, i%9973) }, 1, 2, true},
		{"suffix4", func(i int) string { return fmt.Sprintf("%02d-%03d-%03d-%04d", 10+i%25, i%1000, i%997, i%9973) }, -4, 4, false},
		{"long24", func(i int) string { return fmt.Sprintf("%040d", i) }, 5, 24, false},
		{"long100", func(i int) string { return fmt.Sprintf("%0120d", i) }, 5, 100, false},
		{"nonascii", func(i int) string { return fmt.Sprintf("é%02d-%03d-%04d", 10+i%25, i%1000, i%9973) }, 1, 2, false},
		{"nonascii-late", func(i int) string { return fmt.Sprintf("%02d-%03d-%04dé", 10+i%25, i%1000, i%9973) }, 1, 2, false},
	} {
		b.Run(c.name, func(b *testing.B) {
			proc := testutil.NewProcess(b)
			mp := proc.Mp()
			src := vector.NewVec(types.New(types.T_char, 200, 0), mp)
			defer src.Free(mp)
			for i := 0; i < rows; i++ {
				require.NoError(b, vector.AppendBytes(src, []byte(c.value(i)), c.nulls && i%8 == 0, mp))
			}
			start, err := vector.NewConstFixed(types.T_int64.ToType(), c.start, rows, mp)
			require.NoError(b, err)
			defer start.Free(mp)
			length, err := vector.NewConstFixed(types.T_int64.ToType(), c.length, rows, mp)
			require.NoError(b, err)
			defer length.Free(mp)
			result := vector.NewFunctionResultWrapper(types.New(types.T_varchar, 200, 0), mp)
			defer result.Free()
			args := []*vector.Vector{src, start, length}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := result.PreExtendAndReset(rows); err != nil {
					b.Fatal(err)
				}
				if err := SubStringWith3Args(args, result, proc, rows); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/rows, "ns/row")
		})
	}
}
