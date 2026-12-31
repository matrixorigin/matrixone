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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/stretchr/testify/require"
)

func TestBackupPITRBounds(t *testing.T) {
	now := time.Date(2026, 3, 31, 12, 0, 0, 0, time.Local)
	at := func(d time.Duration) types.TS { return types.BuildTS(now.Add(d).UnixNano(), 0) }

	for _, tc := range []struct {
		level, unit string
		id          uint64
		want        types.TS
	}{
		{"table", "d", 9, at(-20 * time.Minute)},
		{"database", "h", 8, at(-20 * time.Minute)},
		{"account", "h", 7, at(-time.Hour)},
		{"cluster", "m", 0, at(-time.Minute)},
		{"account", "mo", 7, types.BuildTS(time.Date(2026, 2, 28, 12, 0, 0, 0, time.Local).UnixNano(), 0)},
		{"account", "h", 6, types.TS{}},
		{"database", "h", 10, types.TS{}},
		{"table", "d", 11, types.TS{}},
	} {
		p := NewBackupPITR(at(0), 44)
		require.NoError(t, p.AddPolicy(t.Context(), tc.level, tc.unit, 1, at(-20*time.Minute).Physical(), types.Uuid{1}, tc.id))
		require.Equal(t, tc.want, p.lowerBound(7, 8, 9))
	}
}

func TestBackupPITRHistory(t *testing.T) {
	now := time.Date(2026, 3, 31, 12, 0, 0, 0, time.Local)
	cut := types.BuildTS(now.UnixNano(), 0)
	floor := types.BuildTS(now.Add(-time.Minute).UnixNano(), 0)
	p := NewBackupPITR(cut, 44)
	id := types.Uuid{1}
	require.NoError(t, p.AddPolicy(t.Context(), "table", "h", 1, floor.Physical(), id, 35))
	p.bindings[id].include(31)
	p.parents = map[uint64]pitrOwnership{32: {parentID: 31}, 33: {parentID: 32}, 34: {logicalID: 31}}
	for _, tid := range []uint64{31, 32, 33, 34, 35} {
		require.Equal(t, floor, p.lowerBound(2, 12, tid))
	}
	extra := make(map[historyObject]objectio.Location)
	add := func(db, tid uint64, drops ...types.TS) historyObject {
		oid := objectio.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&oid, false, false, false)
		require.NoError(t, objectio.SetObjectStatsExtent(stats, objectio.NewExtent(0, 0, 10, 10)))
		for _, drop := range drops {
			p.selectHistory(extra, 2, db, tid, 0, *stats, types.TS{}, drop)
		}
		return historyObject{id: oid, table: tid}
	}
	historical := add(12, 31, types.TS{})
	catalog := add(1, 21, floor.Next())
	related := add(12, 35, floor.Next())
	unrelated := add(12, 36, types.TS{})
	require.NotContains(t, extra, unrelated)
	require.Nil(t, extra[add(12, 31, types.TS{}, floor)])
	require.Nil(t, extra[add(12, 31, floor, types.TS{})])
	require.Nil(t, extra[add(1, 21, floor.Prev())])
	for _, oid := range []historyObject{historical, catalog, related} {
		require.NotNil(t, extra[oid])
		require.Equal(t, oid.id, *extra[oid].Name().ObjectId())
	}
}

// The global snapshot can omit a generation that has only a create row in
// an older incremental. Keep its data and masks together, and exclude the
// unprotected table in the same checkpoint.
func TestBackupPITRCheckpoint(t *testing.T) {
	ctx := t.Context()
	m := newMoTablesTest(t)
	fs := m.fs
	data := NewCheckpointData_V2(common.CheckpointAllocator, DefaultCheckpointSize, fs)
	defer data.Close()
	packer := types.NewPacker()
	defer packer.Close()
	cut := types.BuildTS(time.Now().UnixNano(), 0)
	floor := types.BuildTS(cut.Physical()-int64(time.Hour), 0)
	add := func(db, tid uint64, kind int8, drop types.TS) string {
		id := objectio.NewObjectid()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
		require.NoError(t, objectio.SetObjectStatsExtent(stats, objectio.NewExtent(0, 0, 100, 100)))
		require.NoError(t, appendValToBatch(2, db, tid, kind, *stats, floor.Prev(), drop, packer, data.batch, common.CheckpointAllocator))
		return stats.ObjectName().String()
	}
	// Resolve the replacement and its index from the checkpoint, without
	// pre-populating the backup's ownership map.
	rows := m.object(ckputil.ObjectType_Data, floor.Physical()-1, floor.Physical()+1,
		moTablesRow{tid: 35, ts: floor.Physical() - 1, logical: 33},
		moTablesRow{tid: 36, ts: floor.Physical() - 1, extra: &api.SchemaExtra{FeatureFlag: features.IndexTable, ParentTableID: 35}},
	)
	require.NoError(t, appendValToBatch(0, catalog.MO_CATALOG_ID, catalog.MO_TABLES_ID,
		rows.kind, rows.stats, floor.Prev(), floor.Next(), packer, data.batch, common.CheckpointAllocator))
	live := add(20, 33, ckputil.ObjectType_Data, types.TS{})
	mask := add(20, 33, ckputil.ObjectType_Tombstone, floor.Next())
	expired := add(20, 33, ckputil.ObjectType_Data, floor)
	other := add(20, 34, ckputil.ObjectType_Data, types.TS{})
	replacement := add(20, 35, ckputil.ObjectType_Data, floor.Next())
	index := add(20, 36, ckputil.ObjectType_Data, floor.Next())
	loc, _, err := data.Sync(ctx, fs)
	require.NoError(t, err)
	p := NewBackupPITR(cut, 44)
	require.NoError(t, p.AddPolicy(ctx, "table", "h", 1, floor.Physical(), types.Uuid{1}, 33))
	p.AddCheckpoint(loc, CheckpointCurrentVersion, nil)
	p.AddCheckpoint(loc, CheckpointCurrentVersion, nil)
	require.Len(t, p.checkpoints, 1)
	files := map[string]*objectio.BackupObject{live: {NeedCopy: false}}
	require.NoError(t, p.AddFiles(ctx, "test", fs, files))
	for _, name := range []string{loc.Name().String(), live, mask, replacement, index} {
		require.Contains(t, files, name)
		require.True(t, files[name].NeedCopy)
	}
	require.NotContains(t, files, other)
	require.NotContains(t, files, expired)
	require.NoError(t, fs.Delete(ctx, loc.Name().String()))
	require.Error(t, p.AddFiles(ctx, "test", fs, map[string]*objectio.BackupObject{}))
}

func TestBackupAccountSnapshotHistory(t *testing.T) {
	ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
	p := NewBackupPITR(ts(100), 0)
	p.SetAccountSnapshots(map[uint32][]types.TS{7: {ts(40), ts(20)}})
	require.Equal(t, ts(20), p.HistoryStart())
	oid := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&oid, false, false, false)
	require.NoError(t, objectio.SetObjectStatsExtent(stats, objectio.NewExtent(0, 0, 10, 10)))
	for _, tc := range []struct {
		name        string
		account     uint32
		db          uint64
		born, until int64
		keep        bool
	}{
		{"visible at creation", 7, 10, 20, 21, true},
		{"gone at snapshot", 7, 10, 10, 20, false},
		{"between points", 7, 10, 21, 40, false},
		{"next point", 7, 10, 21, 41, true},
		{"after last", 7, 10, 42, 60, false},
		{"other account", 8, 10, 1, 51, false},
		{"catalog", 0, 1, 1, 25, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, drops := range [][]types.TS{{{}, ts(tc.until)}, {ts(tc.until), {}}} {
				extra := make(map[historyObject]objectio.Location)
				for _, drop := range drops {
					p.selectHistory(extra, tc.account, tc.db, 99, 0, *stats, ts(tc.born), drop)
				}
				require.Equal(t, tc.keep, extra[historyObject{id: oid, table: 99, created: ts(tc.born)}] != nil)
			}
		})
	}
	// Two owners of one physical file must be evaluated independently.
	extra := make(map[historyObject]objectio.Location)
	p.selectHistory(extra, 7, 10, 91, 0, *stats, ts(2), ts(30))
	p.selectHistory(extra, 7, 10, 92, 0, *stats, ts(2), ts(10))
	require.NotNil(t, extra[historyObject{id: oid, table: 91, created: ts(2)}])
	require.Nil(t, extra[historyObject{id: oid, table: 92, created: ts(2)}])
}
