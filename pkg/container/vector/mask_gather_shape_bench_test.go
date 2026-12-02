// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package vector

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// BenchmarkMaskGatherByCount gathers k rows of an 8192-row column, scattered
// at random or as one contiguous run (the shapes storage search results
// take), by mask (UnionByMask) and by a row list (Union).
func BenchmarkMaskGatherByCount(b *testing.B) {
	const n = 8192
	mp := mpool.MustNewZero()
	for _, typ := range []string{"int64", "varchar"} {
		var src *Vector
		if typ == "int64" {
			src = NewVec(types.T_int64.ToType(), mp)
		} else {
			src = NewVec(types.T_varchar.ToType(), mp)
		}
		for i := range n {
			if typ == "int64" {
				require.NoError(b, AppendFixed(src, int64(i), false, mp))
			} else {
				require.NoError(b, AppendBytes(src, fmt.Appendf(nil, "payload-%08d", i), false, mp))
			}
		}
		for _, shape := range []string{"scatter", "run"} {
			for _, k := range []int{1, 2, 4, 8, 16, 24, 32, 48, 64, 128, 256, 1024, 4096} {
				rng := rand.New(rand.NewSource(int64(k)))
				var rows []int64
				if shape == "run" {
					start := rng.Intn(n - k)
					for i := range k {
						rows = append(rows, int64(start+i))
					}
				} else {
					for _, r := range rng.Perm(n)[:k] {
						rows = append(rows, int64(r))
					}
					sortInt64s(rows)
				}
				var mask bitmap.Bitmap
				require.NoError(b, mask.InitWithRows(n, rows, mp))
				dst := NewVec(*src.GetType(), mp)
				b.Run(fmt.Sprintf("%s/%s/%d/mask", typ, shape, k), func(b *testing.B) {
					for range b.N {
						dst.CleanOnlyData()
						if err := dst.UnionByMask(src, &mask, mp); err != nil {
							b.Fatal(err)
						}
					}
				})
				b.Run(fmt.Sprintf("%s/%s/%d/rows", typ, shape, k), func(b *testing.B) {
					for range b.N {
						dst.CleanOnlyData()
						if err := dst.Union(src, rows, mp); err != nil {
							b.Fatal(err)
						}
					}
				})
				dst.Free(mp)
				mask.Free()
			}
		}
	}
}

func sortInt64s(s []int64) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
