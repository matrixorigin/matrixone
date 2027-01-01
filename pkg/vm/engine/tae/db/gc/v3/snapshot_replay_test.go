// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gc

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/require"
)

type replayTestFS struct {
	fileservice.FileService
	preserve string
}

func (fs *replayTestFS) Delete(ctx context.Context, paths ...string) error {
	kept := make([]string, 0, len(paths))
	for _, path := range paths {
		if path != fs.preserve {
			kept = append(kept, path)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return fs.FileService.Delete(ctx, kept...)
}

type replayTestRunner struct {
	scanCheckpointRunner
	global *checkpoint.CheckpointEntry
}

func (r *replayTestRunner) MaxGlobalCheckpoint() *checkpoint.CheckpointEntry { return r.global }
func (r *replayTestRunner) ICKPRange(*types.TS, *types.TS, int) []*checkpoint.CheckpointEntry {
	return nil
}
func (r *replayTestRunner) GetAllCheckpointsForBackup(*checkpoint.CheckpointEntry) []*checkpoint.CheckpointEntry {
	return r.entries
}

func writeReplayAccountSnapshot(t *testing.T, fs fileservice.FileService, mp *mpool.MPool) objectio.ObjectStats {
	t.Helper()
	cols := []uint16{logtail.ColSName, logtail.ColTS, logtail.ColLevel, logtail.ColObjId, logtail.ColKind}
	bat := batch.NewWithSize(len(cols))
	defer bat.Clean(mp)
	values := []struct {
		typ   types.T
		value any
	}{
		{types.T_varchar, []byte("same")},
		{types.T_int64, int64(20)},
		{types.T_enum, types.Enum(logtail.SnapshotTypeAccount)},
		{types.T_uint64, uint64(1)},
		{types.T_varchar, []byte("user")},
	}
	for i, value := range values {
		bat.Vecs[i] = vector.NewVec(value.typ.ToType())
		require.NoError(t, vector.AppendAny(bat.Vecs[i], value.value, false, mp))
	}
	bat.SetRowCount(1)
	writer := ioutil.ConstructWriter(0, cols, -1, false, false, fs)
	_, err := writer.WriteBatch(bat)
	require.NoError(t, err)
	_, _, err = writer.Sync(t.Context())
	require.NoError(t, err)
	return writer.GetObjectStats()
}

func TestDroppedSnapshotCatalogReplay(t *testing.T) {
	for _, tc := range []struct {
		name string
		sys  bool
	}{{"last_snapshot", false}, {"sys_control", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			disk, err := fileservice.NewFileService(ctx, fileservice.Config{
				Name: "gc-replay", Backend: "DISK", DataDir: t.TempDir(), Cache: fileservice.DisabledCacheConfig,
			}, nil)
			require.NoError(t, err)
			defer disk.Close(ctx)
			fs := &replayTestFS{FileService: disk}
			mp := common.DebugAllocator

			const tid = 1000
			catalogTable := func(owner uint32, id uint64, name string) catalog.Table {
				return catalog.Table{AccountId: owner, TableId: id, TableName: name,
					DatabaseId: catalog.MO_CATALOG_ID, DatabaseName: catalog.MO_CATALOG}
			}
			var retained []scanCatalogEntry
			for i, tableName := range []string{catalog.MO_SNAPSHOTS, catalog.MO_USER, "mo_role"} {
				def := catalogTable(1, tid+uint64(i), tableName)
				table := writeCatalogTable(t, fs, mp, def, 5, nil, 0)
				drop := writeCatalogTableDelete(t, fs, mp, table, def, 30)
				retained = append(retained,
					scanCatalogEntry{stats: table, kind: ckputil.ObjectType_Data, create: 4},
					scanCatalogEntry{stats: drop, kind: ckputil.ObjectType_Tombstone, create: 29})
			}
			if tc.sys {
				table := writeCatalogTable(t, fs, mp, catalogTable(0, 2000, catalog.MO_SNAPSHOTS), 5, nil, 0)
				retained = append(retained,
					scanCatalogEntry{stats: table, kind: ckputil.ObjectType_Data, create: 4},
					scanCatalogEntry{stats: writeReplayAccountSnapshot(t, fs, mp), kind: ckputil.ObjectType_Data, db: catalog.MO_CATALOG_ID, table: 2000, create: 19})
			}
			self := writeReplayAccountSnapshot(t, fs, mp)
			selfPath := self.ObjectName().String()
			firstObjects := append(retained, scanCatalogEntry{stats: self, kind: ckputil.ObjectType_Data, owner: 1, db: catalog.MO_CATALOG_ID, table: tid, create: 19})
			firstScan := writeCatalogEntries(t, fs, mp, 0, 40, firstObjects...)
			runner := &replayTestRunner{}
			runner.entries = []*checkpoint.CheckpointEntry{firstScan}
			newCleaner := func() *checkpointCleaner {
				return NewCheckpointCleaner(ctx, "gc-replay", fs, nil, runner,
					WithEstimateRows(64), WithGCProbility(1e-9), WithCanGCCacheSize(mpool.MB),
					WithMaxScanCheckpointCount(2)).(*checkpointCleaner)
			}
			cleaner := newCleaner()
			defer cleaner.Stop()
			run := func(end int64, objects []scanCatalogEntry, watermark *checkpoint.CheckpointEntry) {
				t.Helper()
				globalData := writeCatalogEntries(t, fs, mp, 0, end, objects...)
				runner.global = checkpoint.NewCheckpointEntry("gc-replay", types.TS{}, globalData.GetEnd(),
					checkpoint.ET_Global, checkpoint.WithStateEntryOption(checkpoint.ST_Finished))
				runner.global.SetLocation(globalData.GetLocation(), globalData.GetLocation())
				require.NoError(t, cleaner.Process(ctx, func(entry *checkpoint.CheckpointEntry) bool { return entry == watermark }))
				require.Equal(t, watermark.GetEnd(), cleaner.GetScanWaterMark().GetEnd())
				require.Same(t, runner.global, cleaner.GetGCWaterMark())
			}
			replay := func() {
				t.Helper()
				cold := newCleaner()
				defer cold.Stop()
				require.NoError(t, cold.Replay(ctx))
				require.Equal(t, cleaner.GetScanWaterMark().GetEnd(), cold.GetScanWaterMark().GetEnd())
				snapshots, err := cold.GetSnapshots()
				require.NoError(t, err)
				points := snapshots.GetSnapshotsByLevel(logtail.PitrLevelAccount, 1)
				if tc.sys {
					require.Equal(t, []types.TS{types.BuildTS(20, 0)}, points)
				} else {
					require.Empty(t, points)
				}
			}

			run(50, firstObjects, firstScan)
			_, err = fs.StatFile(ctx, selfPath)
			require.NoError(t, err)
			nextScan := writeCatalogEntries(t, fs, mp, 40, 60)
			runner.entries = append(runner.entries, nextScan)
			run(70, retained, firstScan)
			replay()
			_, err = fs.StatFile(ctx, selfPath)
			require.NoError(t, err)

			old := ioutil.MakeGCFullName(ioutil.EncodeSnapshotMetadataName(firstScan.GetStart(), firstScan.GetEnd()))
			fs.preserve = old
			run(90, retained, nextScan)
			_, err = fs.StatFile(ctx, old)
			require.NoError(t, err)
			_, err = fs.StatFile(ctx, selfPath)
			if tc.sys {
				require.NoError(t, err)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "stat after GC: %v", err)
			}
			replay()

			// The old file can outlive several scans. An empty scan must not
			// displace the last durable replacement with a nonexistent file.
			third := writeCatalogEntries(t, fs, mp, 60, 80)
			runner.entries = append(runner.entries, third)
			run(110, retained, third)
			replay()
		})
	}
}
