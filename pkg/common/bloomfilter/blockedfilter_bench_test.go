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

package bloomfilter

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// BenchmarkBlockedFilterTest probes 8192-row int64 vectors of random keys, or
// of sorted keys in runs as a clustered key column gives, against filters
// from cache-resident to memory-resident. Each kernel runs with and without
// reusing equal neighbours' answers, and TestFixedVectorInto picks for itself.
func BenchmarkBlockedFilterTest(b *testing.B) {
	mp := mpool.MustNewZero()
	for _, buildKeys := range []int{8 << 10, 64 << 10, 256 << 10, 1 << 20, 4 << 20, 32 << 20} {
		r := rand.New(rand.NewPCG(1, 2))
		domain := int64(buildKeys) * 10
		f := newTestBlockedFilter(b, int64(buildKeys))
		keys := make([]int64, 8192)
		for done := 0; done < buildKeys; done += len(keys) {
			for i := range keys {
				keys[i] = r.Int64N(domain)
			}
			addKeysSIMD(f.words, f.mask, keys, nil)
		}
		for _, shape := range []string{"random", "runs"} {
			const batches = 256
			vecs := make([]*vector.Vector, batches)
			var k int64
			for i := range vecs {
				for j := 0; j < len(keys); {
					if shape == "random" {
						keys[j] = r.Int64N(domain)
						j++
						continue
					}
					k += 1 + r.Int64N(4)
					for run := 1 + r.IntN(7); run > 0 && j < len(keys); run-- {
						keys[j] = k % domain
						j++
					}
				}
				vecs[i] = vector.NewVec(types.T_int64.ToType(), mp)
				require.NoError(b, vector.AppendFixedList(vecs[i], keys, nil, mp))
			}
			result := make([]uint8, 8192)
			for _, impl := range []string{"auto", "simd", "simd-reuse", "scalar", "scalar-reuse"} {
				b.Run(fmt.Sprintf("filter=%dKiB/%s/%s", f.Bytes()>>10, shape, impl), func(b *testing.B) {
					i := 0
					for b.Loop() {
						v := vecs[i%batches]
						i++
						col := vector.MustFixedColNoTypeCheck[int64](v)
						switch impl {
						case "auto":
							f.TestFixedVectorInto(v, result)
						case "simd":
							testKeysSIMD(f.words, f.mask, col, result, false)
						case "simd-reuse":
							testKeysSIMD(f.words, f.mask, col, result, true)
						case "scalar":
							testKeysScalar(f.words, f.mask, col, result, false)
						case "scalar-reuse":
							testKeysScalar(f.words, f.mask, col, result, true)
						}
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(result)), "ns/row")
				})
			}
			for _, v := range vecs {
				v.Free(mp)
			}
		}
	}
}

// BenchmarkBlockedFilterAdd adds 8192-row int64 vectors of random keys.
func BenchmarkBlockedFilterAdd(b *testing.B) {
	r := rand.New(rand.NewPCG(3, 4))
	keys := make([]int64, 8192)
	for i := range keys {
		keys[i] = r.Int64()
	}
	f := newTestBlockedFilter(b, 4<<20)
	for _, impl := range []string{"simd", "scalar"} {
		b.Run(impl, func(b *testing.B) {
			for b.Loop() {
				if impl == "simd" {
					addKeysSIMD(f.words, f.mask, keys, nil)
				} else {
					addKeysScalar(f.words, f.mask, keys, nil)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(keys)), "ns/row")
		})
	}
}
