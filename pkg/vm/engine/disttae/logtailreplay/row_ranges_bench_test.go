// Copyright 2023 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logtailreplay

import (
	"fmt"
	"runtime"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// Include batch retention, both row indexes and snapshot publication costs.
// The same benchmark runs on the parent without any range-specific API.
func BenchmarkReplayInsertRanges(b *testing.B) {
	for _, tc := range []struct {
		name       string
		rows, cols int
	}{{"block", 8192, 2}, {"wide", 8192, 32}, {"fragment", 1, 2}} {
		b.Run(tc.name, func(b *testing.B) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			packer := types.NewPacker()
			defer packer.Close()
			var attrs []string
			var vecs []*vector.Vector
			for i := range tc.cols + 3 {
				k := types.T_int32
				switch i {
				case 0:
					k = types.T_Rowid
				case 1:
					k = types.T_TS
				case 2:
					k = types.T_int64
				}
				v := vector.NewVec(k.ToType(), mp)
				defer v.Free(mp)
				vecs = append(vecs, v)
				attrs = append(attrs, fmt.Sprintf("v%d", i))
			}
			var block types.Blockid
			block[0] = 1
			for i := range tc.rows {
				require.NoError(b, vector.AppendFixed(vecs[0], types.NewRowid(&block, uint32(i)), false, mp))
				require.NoError(b, vector.AppendFixed(vecs[1], types.BuildTS(1, 0), false, mp))
				require.NoError(b, vector.AppendFixed(vecs[2], int64(i), false, mp))
				for _, v := range vecs[3:] {
					require.NoError(b, vector.AppendFixed(v, int32(i), false, mp))
				}
			}
			data := mustMarshalVectors(vecs...)
			base := NewPartitionState("", false, 42, false)
			ctx := b.Context()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				state := base.Copy()
				state.HandleRowsInsert(ctx, data, attrs, 0, packer, mp)
				runtime.KeepAlive(state)
			}
			b.ReportMetric(float64(b.N*tc.rows)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
