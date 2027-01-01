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

package vector

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func BenchmarkAppendBytesRow(b *testing.B) {
	const rows = 8192
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	report := func(b *testing.B) {
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/rows, "ns/row")
	}
	for _, size := range []int{2, 7, 15, 23, 24, 100} {
		value := bytes.Repeat([]byte("a"), size)
		b.Run(fmt.Sprintf("reserved/%d", size), func(b *testing.B) {
			vec := NewVec(types.T_varchar.ToType(), mp)
			defer vec.Free(mp)
			require.NoError(b, vec.PreExtend(rows, mp))
			for i := 0; i < b.N; i++ {
				vec.ResetWithSameType()
				for j := 0; j < rows; j++ {
					if err := AppendBytes(vec, value, false, mp); err != nil {
						b.Fatal(err)
					}
				}
			}
			report(b)
		})
	}
	b.Run("reserved/null", func(b *testing.B) {
		vec := NewVec(types.T_varchar.ToType(), mp)
		defer vec.Free(mp)
		require.NoError(b, vec.PreExtend(rows, mp))
		for i := 0; i < b.N; i++ {
			vec.ResetWithSameType()
			for j := 0; j < rows; j++ {
				if err := AppendBytes(vec, nil, true, mp); err != nil {
					b.Fatal(err)
				}
			}
		}
		report(b)
	})
	for _, size := range []int{2, 24} {
		value := bytes.Repeat([]byte("a"), size)
		b.Run(fmt.Sprintf("unreserved/%d", size), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				vec := NewVec(types.T_varchar.ToType(), mp)
				for j := 0; j < rows; j++ {
					if err := AppendBytes(vec, value, false, mp); err != nil {
						b.Fatal(err)
					}
				}
				vec.Free(mp)
			}
			report(b)
		})
		b.Run(fmt.Sprintf("aliased/%d", size), func(b *testing.B) {
			vec := NewVec(types.T_varchar.ToType(), mp)
			defer vec.Free(mp)
			require.NoError(b, vec.PreExtend(rows, mp))
			for i := 0; i < b.N; i++ {
				vec.ResetWithSameType()
				if err := AppendBytes(vec, value, false, mp); err != nil {
					b.Fatal(err)
				}
				for j := 1; j < rows; j++ {
					if err := AppendBytes(vec, vec.GetBytesAt(0), false, mp); err != nil {
						b.Fatal(err)
					}
				}
			}
			report(b)
		})
	}
	b.Run("dict/2", func(b *testing.B) {
		// One append to a dictionary-encoded destination, which flattens it.
		flat, dict := NewVec(types.T_varchar.ToType(), mp), NewVec(types.T_varchar.ToType(), mp)
		defer flat.Free(mp)
		defer dict.Free(mp)
		for i := range rows {
			require.NoError(b, AppendBytes(flat, []byte{'a' + byte(i%3)}, false, mp))
		}
		ok, err := EncodeDict(dict, flat, mp)
		require.NoError(b, err)
		require.True(b, ok)
		value := []byte("ab")
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			dst := NewVec(types.T_varchar.ToType(), mp)
			if _, err := CopyDict(dst, dict, mp); err != nil {
				b.Fatal(err)
			}
			if err := AppendBytes(dst, value, false, mp); err != nil {
				b.Fatal(err)
			}
			dst.Free(mp)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N), "ns/row")
	})
	for _, size := range []int{2, 24, 100} {
		value := bytes.Repeat([]byte("a"), size)
		b.Run(fmt.Sprintf("result/%d", size), func(b *testing.B) {
			fr := newResultFunc[types.Varlena](types.T_varchar.ToType(), mp)
			defer fr.Free()
			for i := 0; i < b.N; i++ {
				if err := fr.PreExtendAndReset(rows); err != nil {
					b.Fatal(err)
				}
				for j := 0; j < rows; j++ {
					if err := fr.AppendBytes(value, false); err != nil {
						b.Fatal(err)
					}
				}
			}
			report(b)
		})
	}
}
