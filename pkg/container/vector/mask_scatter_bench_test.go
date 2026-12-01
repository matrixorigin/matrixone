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
	"fmt"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// BenchmarkMaskScatter scatters a compact column back to 8192 rows under a
// random mask selecting pct% of them, as a selected-row evaluation scatters
// its result: int64 by ScatterByMask, varchar by ScatterByMaskTakingArea.
func BenchmarkMaskScatter(b *testing.B) {
	const n = 8192
	mp := mpool.MustNewZero()
	for _, typ := range []string{"int64", "varchar"} {
		for _, pct := range []int{2, 14, 50, 90} {
			rng := rand.New(rand.NewSource(int64(pct)))
			var mask bitmap.Bitmap
			require.NoError(b, mask.InitWithSize(n, mp))
			for i := range n {
				if rng.Intn(100) < pct {
					mask.Add(uint64(i))
				}
			}
			cnt := mask.Count()
			build := func() *Vector {
				if typ == "int64" {
					vec := NewVec(types.T_int64.ToType(), mp)
					for i := range cnt {
						require.NoError(b, AppendFixed(vec, int64(i), i%13 == 0, mp))
					}
					return vec
				}
				vec := NewVec(types.T_varchar.ToType(), mp)
				for i := range cnt {
					require.NoError(b, AppendBytes(vec, fmt.Appendf(nil, "%030d-%09d", 0, i), i%13 == 0, mp))
				}
				return vec
			}
			b.Run(fmt.Sprintf("%s/%d%%", typ, pct), func(b *testing.B) {
				src := build()
				dst := NewVec(*src.GetType(), mp)
				b.ResetTimer()
				for range b.N {
					dst.ResetWithSameType()
					if typ == "int64" {
						if err := dst.ScatterByMask(src, &mask, n, mp); err != nil {
							b.Fatal(err)
						}
						continue
					}
					if err := dst.ScatterByMaskTakingArea(src, &mask, n, mp); err != nil {
						b.Fatal(err)
					}
					// The taking scatter consumed src, but only reset it: its
					// descriptors are intact. Give the area back and restore
					// its length and NULLs (a few hundred Adds at most).
					src.area, dst.area = dst.area, src.area[:0]
					src.length = cnt
					for i := 0; i < cnt; i += 13 {
						src.nsp.Add(uint64(i))
					}
				}
				b.StopTimer()
				src.Free(mp)
				dst.Free(mp)
			})
			mask.Free()
		}
	}
}
