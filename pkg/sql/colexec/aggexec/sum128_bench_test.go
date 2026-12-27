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
	"math/rand/v2"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func BenchmarkSumLocal(b *testing.B) {
	const rows = 256
	for _, shape := range []string{"mixed", "random", "sorted", "single"} {
		b.Run(shape, func(b *testing.B) {
			// Rotate batches so the branch predictor cannot memorize the group order.
			var groups [1024][rows]uint64
			var codes [rows]uint8
			var vals [rows]int64
			var sums [4]types.Decimal128
			var entries [32]int64
			r := rand.New(rand.NewPCG(17, 73))
			for i := range entries {
				entries[i] = int64(i) - 11
			}
			for i := range vals {
				codes[i] = uint8(r.IntN(len(entries)))
				vals[i] = entries[codes[i]]
			}
			for j := range groups {
				for i := range groups[j] {
					g := uint64(r.IntN(len(sums)) + 1)
					switch shape {
					case "mixed":
						if i > 0 && r.IntN(2) == 0 {
							g = groups[j][i-1]
						}
					case "sorted":
						g = uint64(i/64 + 1)
					case "single":
						g = 1
					}
					groups[j][i] = g
				}
			}
			b.Run("flat", func(b *testing.B) {
				for i := 0; b.Loop(); i++ {
					sumLocal64(sums[:], groups[i%len(groups)][:], vals[:])
				}
			})
			b.Run("dict", func(b *testing.B) {
				for i := 0; b.Loop(); i++ {
					sumLocalDict(sums[:], groups[i%len(groups)][:], codes[:], entries[:])
				}
			})
		})
	}
}
