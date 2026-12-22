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

package native

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/xcall/registry"
)

// BenchmarkScalar is the cost per row of a SCALAR function over 8192-row
// batches: a + b in LIB (optimised C) and C (tcc), with and without NULLs,
// against the same loop in Go.
func BenchmarkScalar(b *testing.B) {
	setup(b)
	mp := mpool.MustNewZero()
	i64 := typ(types.T_int64)
	const n = 8192
	vals := make([]int64, n)
	for i := range vals {
		vals[i] = int64(i)
	}
	var nulls []int
	for i := 0; i < n; i += 10 {
		nulls = append(nulls, i)
	}
	flat, withNulls := int64s(b, mp, vals), int64s(b, mp, vals, nulls...)
	strict := func(language, handler, source string) registry.Definition {
		body := NewBody(language, handler, source)
		body.NullPolicy = udf.NullReturnNull
		return definition(b, language, body, []types.Type{i64, i64}, i64)
	}
	for _, c := range []struct {
		name string
		def  registry.Definition
		in   *vector.Vector
	}{
		{"lib-strict", strict(udf.LanguageLib, "xc_test_add_i64", sdkLib()), flat},
		{"lib-strict-10%null", strict(udf.LanguageLib, "xc_test_add_i64", sdkLib()), withNulls},
		{"lib-flags", definition(b, udf.LanguageLib, NewBody(udf.LanguageLib, "xc_test_add_i64_nulls", sdkLib()), []types.Type{i64, i64}, i64), flat},
		{"c-strict", strict(udf.LanguageC, "add", addStrict), flat},
		{"c-flags", definition(b, udf.LanguageC, NewBody(udf.LanguageC, "add", addNulls), []types.Type{i64, i64}, i64), flat},
	} {
		b.Run(c.name, func(b *testing.B) {
			r, _ := registry.Lookup(c.def.Language)
			call, err := r.Bind(context.Background(), c.def)
			if err != nil {
				b.Fatal(err)
			}
			defer call.Free()
			o := call.(registry.Outputter)
			in := []*vector.Vector{c.in, c.in}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := o.Output(context.Background(), in, n); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/n, "ns/row")
		})
	}
	b.Run("go", func(b *testing.B) {
		out := make([]int64, n)
		col := vector.MustFixedColNoTypeCheck[int64](flat)
		for i := 0; i < b.N; i++ {
			for j := range out {
				out[j] = col[j] + col[j]
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/n, "ns/row")
	})
}
