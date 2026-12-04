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

package ioutil

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// BenchmarkReadTombstones measures the per-call cost of reading a cached
// tombstone block: one column when a CN created it, three when the TN did.
func BenchmarkReadTombstones(b *testing.B) {
	for _, byCN := range []bool{true, false} {
		ctx := context.Background()
		fs := testutil.NewSharedFS()
		mp := mpool.MustNewZero()
		b.Cleanup(func() { mpool.DeleteMPool(mp) })
		blockID := *objectio.NewBlockid(objectio.NewSegmentid(), 1, 0)
		hidden := objectio.HiddenColumnSelection_None
		typs := []types.Type{types.T_Rowid.ToType(), types.T_int32.ToType()}
		if !byCN {
			hidden = objectio.HiddenColumnSelection_CommitTS
			typs = append(typs, types.T_TS.ToType())
		}
		input := batch.NewWithTypes(typs, mp)
		const rows = 16
		for i := range uint32(rows) {
			require.NoError(b, vector.AppendFixed(input.Vecs[0], types.NewRowid(&blockID, 2*i), false, mp))
			require.NoError(b, vector.AppendFixed(input.Vecs[1], int32(i), false, mp))
			if !byCN {
				require.NoError(b, vector.AppendFixed(input.Vecs[2], types.BuildTS(1, 0), false, mp))
			}
		}
		input.SetRowCount(rows)
		writer := ConstructTombstoneWriter(hidden, fs)
		_, err := writer.WriteBatch(input)
		require.NoError(b, err)
		blocks, _, err := writer.Sync(ctx)
		require.NoError(b, err)
		input.Clean(mp)
		location := objectio.BuildLocation(writer.GetName(), blocks[0].GetExtent(), rows, blocks[0].GetID())
		snapshot := types.BuildTS(10, 0)
		row := types.NewRowid(&blockID, 6)

		b.Run(fmt.Sprintf("mask/cn_%v", byCN), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				mask, err := FillBlockDeleteMask(ctx, &snapshot, &blockID, location, fs, byCN)
				if err != nil || mask.Count() != rows {
					b.Fatal(mask.Count(), err)
				}
				mask.Release()
			}
		})
		b.Run(fmt.Sprintf("row/cn_%v", byCN), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				deleted, err := IsRowDeletedByLocation(ctx, &snapshot, &row, location, fs, byCN)
				if err != nil || !deleted {
					b.Fatal(deleted, err)
				}
			}
		})
	}
}
