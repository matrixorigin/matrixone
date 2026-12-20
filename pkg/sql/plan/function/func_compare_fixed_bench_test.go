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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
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

// BenchmarkFixedCompareShapes costs each route of a fixed-width comparison at
// batch sizes from empty to one full block: two columns, a constant on either
// side, a column with NULLs against a constant, and the shapes that stay on
// opBinaryFixedFixedToFixed (a NULL constant, two constants). date< is Q12's
// filter shape; int64= is the commonest point predicate.
func BenchmarkFixedCompareShapes(b *testing.B) {
	type compare struct {
		name string
		typ  types.Type
		fn   func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int) error
	}
	compares := []compare{
		{"date<", types.T_date.ToType(), lessThanFn},
		{"int64=", types.T_int64.ToType(), equalFn},
	}
	for _, c := range compares {
		for _, shape := range []string{"col-col", "col-const", "const-col", "nullcol-const", "col-null", "const-const"} {
			for _, rows := range []int{0, 1, 8, 64, 8192} {
				b.Run(fmt.Sprintf("%s/%s/rows=%d", c.name, shape, rows), func(b *testing.B) {
					benchmarkFixedCompareShape(b, c.typ, c.fn, shape, rows)
				})
			}
		}
	}
}

func benchmarkFixedCompareShape(
	b *testing.B, typ types.Type,
	fn func([]*vector.Vector, vector.FunctionResultWrapper, *process.Process, int) error,
	shape string, rows int,
) {
	proc := testutil.NewProcess(b)
	defer proc.Free()
	mp := proc.Mp()
	column := func(seed int, withNulls bool) *vector.Vector {
		vec := vector.NewVec(typ, mp)
		for i := 0; i < rows; i++ {
			var err error
			isNull := withNulls && i%8 == 0
			if typ.Oid == types.T_date {
				err = vector.AppendFixed(vec, types.Date(9000+i*seed%365), isNull, mp)
			} else {
				err = vector.AppendFixed(vec, int64(i*seed%365), isNull, mp)
			}
			require.NoError(b, err)
		}
		return vec
	}
	constant := func() *vector.Vector {
		var vec *vector.Vector
		var err error
		if typ.Oid == types.T_date {
			vec, err = vector.NewConstFixed(typ, types.Date(9180), rows, mp)
		} else {
			vec, err = vector.NewConstFixed(typ, int64(180), rows, mp)
		}
		require.NoError(b, err)
		return vec
	}
	var left, right *vector.Vector
	switch shape {
	case "col-col":
		left, right = column(7, false), column(11, false)
	case "col-const":
		left, right = column(7, false), constant()
	case "const-col":
		left, right = constant(), column(11, false)
	case "nullcol-const":
		left, right = column(7, true), constant()
	case "col-null":
		left, right = column(7, false), vector.NewConstNull(typ, rows, mp)
	case "const-const":
		left, right = constant(), constant()
	}
	defer left.Free(mp)
	defer right.Free(mp)
	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), mp)
	defer result.Free()
	parameters := []*vector.Vector{left, right}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := result.PreExtendAndReset(rows); err != nil {
			b.Fatal(err)
		}
		if err := fn(parameters, result, proc, rows); err != nil {
			b.Fatal(err)
		}
	}
}
