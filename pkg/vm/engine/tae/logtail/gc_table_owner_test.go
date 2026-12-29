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

package logtail

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
)

func TestGCTablePITR(t *testing.T) {
	start := types.BuildTS(100, 0)
	drop := types.BuildTS(120, 0)
	p := NewPitrInfo()
	p.tables[19] = []types.TS{start}
	p.tables[21] = []types.TS{start.Next()}
	meta := NewSnapshotMeta()
	add := func(id, db uint64, acc uint32, owner gcTableOwner) {
		if meta.tables[acc] == nil {
			meta.tables[acc] = make(map[uint64]*tableInfo)
		}
		info := &tableInfo{tid: id, dbID: db, accountID: acc, deleteAt: drop, owner: owner}
		meta.tables[acc][id] = info
		meta.tableIDIndex[id] = info
	}
	// The physical row for the original logical ID was already trimmed.
	add(20, 7, 1, gcTableOwner{logicalID: 19})
	add(21, 7, 1, gcTableOwner{parentID: 20})
	add(22, 7, 1, gcTableOwner{parentID: 21})
	add(23, 7, 1, gcTableOwner{logicalID: 19})
	add(24, 7, 1, gcTableOwner{parentID: 23})
	add(25, 7, 1, gcTableOwner{})
	add(26, 8, 1, gcTableOwner{parentID: 20})
	add(27, 7, 2, gcTableOwner{parentID: 20})
	snaps := NewSnapshotInfo()
	_, bounds := meta.AccountToTableSnapshots(snaps, p)
	for id := uint64(20); id <= 24; id++ {
		require.Equal(t, start, *bounds[id])
	}
	for id := uint64(25); id <= 27; id++ {
		require.True(t, bounds[id].IsEmpty())
	}
	p.database[7] = []types.TS{start.Prev()}
	require.Equal(t, start.Prev(), *meta.GetPitrByTable(p, 7, 22))
	delete(p.database, 7)
	require.NoError(t, meta.MergeTableInfo(snaps, p))
	require.Len(t, meta.tableIDIndex, 5)
	require.NoError(t, meta.MergeTableInfo(snaps, NewPitrInfo()))
	require.Empty(t, meta.tableIDIndex)
}

// Write real mo_tables blocks in old and current layouts, then replay the
// checkpoint as after loading a GC cache with physical IDs only.
func TestGCTableOwnerCheckpoint(t *testing.T) {
	ctx := t.Context()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	fs, err := fileservice.NewMemoryFS("shared", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	packer := types.NewPacker()
	defer packer.Close()
	start := types.BuildTS(100, 0)
	data := NewCheckpointData_V2(common.CheckpointAllocator, DefaultCheckpointSize, fs)
	defer data.Close()
	write := func(tid uint64, columns int, extra []byte, drop types.TS) string {
		id := objectio.NewObjectid()
		name := objectio.BuildObjectNameWithObjectID(&id)
		var seqs []uint16
		if columns == 3 {
			seqs = []uint16{catalog.MO_TABLES_REL_ID_IDX, catalog.MO_TABLES_EXTRA_INFO_IDX, catalog.MO_TABLES_LOGICAL_ID_IDX}
		}
		w, err := ioutil.NewBlockWriterNew(fs, name, 0, seqs, false)
		require.NoError(t, err)
		b := batch.NewWithSize(columns)
		defer b.Clean(mp)
		for i := range b.Vecs {
			seq := i
			if seqs != nil {
				seq = int(seqs[i])
			}
			if seq == catalog.MO_TABLES_EXTRA_INFO_IDX {
				b.Vecs[i] = vector.NewVec(types.T_varchar.ToType())
				require.NoError(t, vector.AppendBytes(b.Vecs[i], extra, false, mp))
				continue
			}
			v := tid
			if seq == catalog.MO_TABLES_LOGICAL_ID_IDX {
				v = 19
			}
			b.Vecs[i] = vector.NewVec(types.T_uint64.ToType())
			require.NoError(t, vector.AppendFixed(b.Vecs[i], v, false, mp))
		}
		b.SetRowCount(1)
		_, err = w.WriteBatch(b)
		require.NoError(t, err)
		_, _, err = w.Sync(ctx)
		require.NoError(t, err)
		require.NoError(t, appendValToBatch(0, 1, catalog.MO_TABLES_ID, ckputil.ObjectType_Data,
			w.GetObjectStats(), start.Prev(), drop, packer, data.batch, common.CheckpointAllocator))
		return name.String()
	}
	schema := api.SchemaExtra{FeatureFlag: features.IndexTable, ParentTableID: 20}
	extra, err := schema.Marshal()
	require.NoError(t, err)
	write(20, 21, nil, start.Next())
	write(21, 20, extra, types.TS{})
	write(24, 3, nil, types.TS{})
	write(24, 20, nil, start.Next())
	expired := write(22, 21, []byte{0xff}, start)
	loc, _, err := data.Sync(ctx, fs)
	require.NoError(t, err)
	require.NoError(t, fs.Delete(ctx, expired))
	reader := func() *CKPReader {
		return NewCKPReaderWithTableID_V2(CheckpointCurrentVersion, loc, catalog.MO_TABLES_ID, mp, fs)
	}
	meta := NewSnapshotMeta()
	cache := NewSnapshotMeta()
	cache.tables[1] = make(map[uint64]*tableInfo)
	for _, id := range []uint64{20, 21, 23, 24} {
		cache.tables[1][id] = &tableInfo{tid: id, accountID: 1, pk: string(rune(id))}
		cache.tableIDIndex[id] = cache.tables[1][id]
	}
	_, err = cache.SaveTableInfo("gc/owners.acct", fs)
	require.NoError(t, err)
	require.NoError(t, meta.ReadTableInfo(ctx, "gc/owners.acct", fs))
	require.Zero(t, meta.tableIDIndex[20].owner)
	bad := NewCKPReaderWithTableID_V2(CheckpointCurrentVersion, nil, catalog.MO_TABLES_ID, mp, fs)
	require.Error(t, meta.ReplayTableOwners(ctx, fs, mp, start, []*CKPReader{reader(), bad}))
	require.Zero(t, meta.tableIDIndex[20].owner)
	require.Error(t, meta.ReplayTableOwners(ctx, fs, mp, start.Prev(), []*CKPReader{reader()}))
	require.Zero(t, meta.tableIDIndex[21].owner)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, meta.ReplayTableOwners(canceled, fs, mp, start, nil), context.Canceled)
	require.Error(t, meta.ReplayTableOwners(ctx, fs, mp, start, nil))
	require.NoError(t, meta.ReplayTableOwners(ctx, fs, mp, start, []*CKPReader{reader(), reader()}))
	require.False(t, meta.tableIDIndex[20].ownerPending)
	require.False(t, meta.tableIDIndex[21].ownerPending)
	require.True(t, meta.tableIDIndex[23].ownerPending)
	require.Equal(t, gcTableOwner{logicalID: 19}, meta.tableIDIndex[20].owner)
	require.Equal(t, gcTableOwner{parentID: 20}, meta.tableIDIndex[21].owner)
	require.Equal(t, gcTableOwner{logicalID: 19}, meta.tableIDIndex[24].owner)
	p := NewPitrInfo()
	p.tables[19] = []types.TS{start}
	require.Equal(t, start, *meta.GetPitrByTable(p, 0, 21))
	require.Equal(t, start, *meta.GetPitrByTable(p, 0, 23))
	delete(meta.tableIDIndex, 20)
	require.Equal(t, start, *meta.GetPitrByTable(p, 0, 21))
	delete(p.tables, 19)
	require.True(t, meta.GetPitrByTable(p, 0, 21).IsEmpty())
	require.True(t, meta.GetPitrByTable(p, 0, 23).IsEmpty())
}

func TestGCTableOwnerLayouts(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	extra := vector.NewVec(types.T_varchar.ToType())
	defer extra.Free(mp)
	commit := vector.NewVec(types.T_TS.ToType())
	defer commit.Free(mp)
	logical := vector.NewVec(types.T_uint64.ToType())
	defer logical.Free(mp)
	for i, s := range []api.SchemaExtra{
		{FeatureFlag: features.Partition, ParentTableID: 11},
		{FeatureFlag: features.IndexTable, ParentTableID: 12},
		{ParentTableID: 10},
	} {
		buf, err := s.Marshal()
		require.NoError(t, err)
		require.NoError(t, vector.AppendBytes(extra, buf, false, mp))
		require.NoError(t, vector.AppendFixed(logical, uint64(100), true, mp))
		got, err := gcOwner(extra, []*vector.Vector{commit}, i)
		require.NoError(t, err)
		require.Equal(t, gcTableOwner{parentID: []uint64{11, 12, 0}[i]}, got)
		got, err = gcOwner(extra, []*vector.Vector{logical}, i)
		require.NoError(t, err)
		require.Zero(t, got.logicalID)
	}
	require.NoError(t, vector.AppendBytes(extra, []byte{0xff}, false, mp))
	_, err := gcOwner(extra, nil, 3)
	require.Error(t, err)
}
