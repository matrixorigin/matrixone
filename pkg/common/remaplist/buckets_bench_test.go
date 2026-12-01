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

package remaplist

import (
	"fmt"
	"math/rand"
	"testing"
)

// BenchmarkSplitBuckets splits 8192 rows with random bucket ids.
func BenchmarkSplitBuckets(b *testing.B) {
	const n = 8192
	r := rand.New(rand.NewSource(3))
	for _, buckets := range []int{2, 4, 8, 16, 32, 33, 64, 256} {
		ids := make([]uint64, n)
		for i := range ids {
			ids[i] = uint64(r.Intn(buckets))
		}
		rows := make([]int64, n)
		offs := make([]int64, buckets+1)
		b.Run(fmt.Sprintf("buckets=%d", buckets), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if err := SplitBuckets(ids, rows, offs); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
