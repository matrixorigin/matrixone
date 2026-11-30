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

package containers

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// BenchmarkVectorPoolGet measures lending a pooled vector and returning it.
func BenchmarkVectorPoolGet(b *testing.B) {
	for _, typ := range []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()} {
		mp := mpool.MustNewZero()
		b.Cleanup(func() { mpool.DeleteMPool(mp) })
		pool := NewVectorPool("bench", 128, WithMPool(mp))
		b.Cleanup(pool.Destory)
		b.Run("serial/"+typ.String(), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				ReleaseVector(pool.GetVector(&typ))
			}
		})
		b.Run("parallel/"+typ.String(), func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					ReleaseVector(pool.GetVector(&typ))
				}
			})
		})
	}
}
