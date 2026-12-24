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

package objectio

import (
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/stretchr/testify/require"
)

type recordingReadFS struct {
	fileservice.FileService
	vectors []fileservice.IOVector
}

func (r *recordingReadFS) Read(ctx context.Context, vector *fileservice.IOVector) error {
	cp := *vector
	cp.Entries = append([]fileservice.IOEntry(nil), vector.Entries...)
	r.vectors = append(r.vectors, cp)
	return r.FileService.Read(ctx, vector)
}

func TestReadOneBlockWithMetaBoundedColumnPrefetchAnnotation(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	mem, err := fileservice.NewMemoryFS("mem", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)

	id := NewObjectid()
	name := BuildObjectNameWithObjectID(&id)
	writer, err := NewObjectWriter(name, mem, 0, []uint16{0, 1}, nil)
	require.NoError(t, err)

	for blk := 0; blk < 4; blk++ {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
		for row := 0; row < 16; row++ {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(blk*16+row), false, mp))
			require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte("payload-value-for-column-1"), false, mp))
		}
		bat.SetRowCount(16)
		_, err = writer.Write(bat)
		require.NoError(t, err)
		bat.Clean(mp)
	}
	writer.WriteObjectMeta(ctx, 64, []ColumnMeta{BuildObjectColumnMeta(), BuildObjectColumnMeta()})
	written, err := writer.WriteEnd(ctx)
	require.NoError(t, err)
	require.Len(t, written, 4)

	loc := BuildLocation(name, written[0].GetExtent(), 16, 0)
	meta, err := FastLoadObjectMeta(ctx, &loc, false, mem)
	require.NoError(t, err)
	dataMeta := meta.MustDataMeta()
	col0Ext := dataMeta.MustGetColumn(0).Location()
	col1Ext := dataMeta.MustGetColumn(1).Location()
	require.Greater(t, col0Ext.Length(), uint32(0))
	require.Greater(t, col1Ext.Length(), uint32(0))

	typs := []types.Type{types.T_int32.ToType(), types.T_varchar.ToType()}

	t.Run("bounded_column_prefetch_annotates_column_bounds", func(t *testing.T) {
		rec := &recordingReadFS{FileService: mem}
		policy := fileservice.Policy(fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch | fileservice.BoundedColumnPrefetch)
		ioVec, err := ReadOneBlock(ctx, &dataMeta, name.String(), 1, []uint16{0, 1}, typs, mp, rec, policy)
		require.NoError(t, err)
		defer ioVec.Release()

		require.Len(t, rec.vectors, 1)
		require.Len(t, rec.vectors[0].Entries, 2)
		require.Equal(t, fileservice.PrefetchRange{Offset: int64(col0Ext.Offset()), Size: int64(col0Ext.Length())}, rec.vectors[0].Entries[0].PrefetchBounds)
		require.Equal(t, fileservice.PrefetchRange{Offset: int64(col1Ext.Offset()), Size: int64(col1Ext.Length())}, rec.vectors[0].Entries[1].PrefetchBounds)
	})

	t.Run("plain_column_prefetch_and_exact_read_leave_bounds_empty", func(t *testing.T) {
		for _, p := range []fileservice.Policy{
			fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch,
			fileservice.SkipFullFilePreloads | fileservice.BoundedColumnPrefetch,
			fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch | fileservice.BoundedColumnPrefetch | fileservice.ExactRead,
		} {
			rec := &recordingReadFS{FileService: mem}
			ioVec, err := ReadOneBlock(ctx, &dataMeta, name.String(), 1, []uint16{0, 1}, typs, mp, rec, p)
			require.NoError(t, err)
			ioVec.Release()
			require.Len(t, rec.vectors, 1)
			for _, e := range rec.vectors[0].Entries {
				require.Zero(t, e.PrefetchBounds)
			}
		}
	})

	t.Run("selected_entry_and_containment_guards", func(t *testing.T) {
		policy := fileservice.Policy(fileservice.SkipFullFilePreloads | fileservice.ColumnPrefetch | fileservice.BoundedColumnPrefetch)

		// Contained selectedEntry receives column bounds.
		blk1Col0 := dataMeta.GetBlockMeta(1).ColumnMeta(0).Location()
		entry := fileservice.IOEntry{
			Offset:         int64(blk1Col0.Offset()),
			Size:           int64(blk1Col0.Length()),
			PrefetchBounds: fileservice.PrefetchRange{Offset: 1, Size: 2},
		}
		annotateColumnPrefetchBounds(&dataMeta, 0, policy, &entry)
		require.Equal(t, fileservice.PrefetchRange{Offset: int64(col0Ext.Offset()), Size: int64(col0Ext.Length())}, entry.PrefetchBounds)

		// Out-of-bounds entry clears any stale PrefetchBounds.
		stale := fileservice.IOEntry{
			Offset:         int64(col1Ext.Offset()),
			Size:           int64(col1Ext.Length()),
			PrefetchBounds: fileservice.PrefetchRange{Offset: 1, Size: 2},
		}
		annotateColumnPrefetchBounds(&dataMeta, 0, policy, &stale)
		require.Zero(t, stale.PrefetchBounds)

		// Seqnum past MaxSeqnum clears bounds safely.
		missingSeq := fileservice.IOEntry{
			Offset:         int64(blk1Col0.Offset()),
			Size:           int64(blk1Col0.Length()),
			PrefetchBounds: fileservice.PrefetchRange{Offset: 1, Size: 2},
		}
		annotateColumnPrefetchBounds(&dataMeta, dataMeta.BlockHeader().MaxSeqnum()+1, policy, &missingSeq)
		require.Zero(t, missingSeq.PrefetchBounds)

		// Overflow guard.
		overflow := fileservice.IOEntry{
			Offset:         math.MaxInt64 - 4,
			Size:           8,
			PrefetchBounds: fileservice.PrefetchRange{Offset: 1, Size: 2},
		}
		annotateColumnPrefetchBounds(&dataMeta, 0, policy, &overflow)
		require.Zero(t, overflow.PrefetchBounds)
	})
}
