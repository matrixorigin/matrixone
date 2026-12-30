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
	"encoding/binary"
	"math/rand/v2"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables"
)

// Many objects, in checkpoints of several blocks and files.
func TestMergeManyObjects(t *testing.T) {
	const objects, checkpoints = 3 * DefaultCheckpointBlockRows, 4
	proc := testutil.NewProc(t)
	fs, err := fileservice.Get[fileservice.FileService](proc.GetFileService(), "SHARED")
	require.NoError(t, err)
	ctx := t.Context()

	c := catalog.MockCatalog(tables.NewDataFactory(nil, ""))
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	ids := make([]uint64, 0, 4)
	for i := range 3 {
		schema := catalog.MockSchema(2, 0)
		schema.Name = string(rune('a' + i))
		table, err := db.CreateTableEntry(schema, nil, nil)
		require.NoError(t, err)
		ids = append(ids, table.ID)
	}
	const unknown = 1 << 40 // dropped, and gone from the catalog

	writers := make([]*checkpointMerger, checkpoints)
	for i := range writers {
		writers[i] = &checkpointMerger{data: NewCheckpointData_V2(engine.CheckpointAllocator, 1<<20, fs), packer: types.NewPacker()}
		defer writers[i].packer.Close()
		defer writers[i].data.Close()
	}
	rnd := rand.New(rand.NewPCG(1, 2))
	type object struct {
		table   uint64
		dropped int64
	}
	want := make(map[string]object)
	for range objects {
		id := objectio.NewObjectid()
		row := checkpointRow{db: db.ID, table: append(ids, unknown)[rnd.IntN(4)], objectType: ckputil.ObjectType_Data,
			stats: *objectio.NewObjectStatsWithObjectID(&id, false, false, false)}
		created := rnd.IntN(checkpoints)
		row.createTS = types.BuildTS(int64(created*100+1), 0)
		require.NoError(t, writers[created].write(ctx, &row))
		o := object{table: row.table}
		if dropped := created + 1 + rnd.IntN(checkpoints); dropped < checkpoints {
			o.dropped = int64(dropped*100 + 1)
			row.deleteTS = types.BuildTS(o.dropped, 0)
			require.NoError(t, writers[dropped].write(ctx, &row))
		}
		if o.table != unknown && (o.dropped == 0 || o.dropped >= 200) {
			want[row.stats.ObjectName().String()] = o
		}
	}
	chain := make([]CheckpointLocation, 0, checkpoints)
	files := 0
	for _, w := range writers {
		location, names, err := w.data.Sync(ctx, fs)
		require.NoError(t, err)
		files += len(names)
		chain = append(chain, CheckpointLocation{CheckpointCurrentVersion, location})
	}
	require.Greater(t, files, checkpoints)

	data, err := MergeCheckpoints(ctx, types.BuildTS(400, 0), 200, chain, c, fs)
	require.NoError(t, err)
	defer data.Close()
	location, _, err := data.Sync(ctx, fs)
	require.NoError(t, err)
	reader := NewCKPReader(CheckpointCurrentVersion, location, engine.CheckpointAllocator, fs)
	require.NoError(t, reader.ReadMeta(ctx))
	creations, deletions, lastTable := 0, 0, uint64(0)
	require.NoError(t, reader.ForEachRow(ctx, func(_ uint32, _, table uint64, _ int8,
		stats objectio.ObjectStats, _, drop types.TS, _ types.Rowid) error {
		o, ok := want[stats.ObjectName().String()]
		require.True(t, ok)
		require.Equal(t, o.table, table)
		require.GreaterOrEqual(t, table, lastTable)
		lastTable = table
		if drop.IsEmpty() {
			creations++
		} else {
			deletions++
			require.Equal(t, o.dropped, drop.Physical())
		}
		return nil
	}))
	dropped := 0
	for _, o := range want {
		if o.dropped != 0 {
			dropped++
		}
	}
	require.Equal(t, len(want), creations)
	require.Equal(t, dropped, deletions)

	// Readers find the objects of one table with the index of the checkpoint.
	for _, table := range append(ids, unknown) {
		reader := NewCKPReaderWithTableID_V2(CheckpointCurrentVersion, location, table, engine.CheckpointAllocator, fs)
		require.NoError(t, reader.ReadMeta(ctx))
		found := make(map[string]int64)
		require.NoError(t, reader.ConsumeCheckpointWithTableID(ctx, func(_ context.Context, _ fileservice.FileService, o objectio.ObjectEntry, tombstone bool) error {
			require.False(t, tombstone)
			found[o.ObjectName().String()] = o.DeleteTime.Physical()
			return nil
		}))
		expected := make(map[string]int64)
		for name, o := range want {
			if o.table == table {
				expected[name] = o.dropped
			}
		}
		require.Equal(t, expected, found)
	}

	// Errors.
	_, err = MergeCheckpoints(ctx, types.BuildTS(400, 0), 200, []CheckpointLocation{{CheckpointVersion12, location}}, c, fs)
	require.ErrorContains(t, err, "version 12")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = MergeCheckpoints(canceled, types.BuildTS(400, 0), 200, chain, c, fs)
	require.ErrorIs(t, err, context.Canceled)
}

// writeSortedCheckpoint writes rows that are in the order of the key, so the
// files do not overlap.
func writeSortedCheckpoint(t *testing.T, fs fileservice.FileService, rows []checkpointRow) (CheckpointLocation, []string) {
	w := &checkpointMerger{data: NewCheckpointData_V2(engine.CheckpointAllocator, 1<<20, fs), packer: types.NewPacker()}
	defer w.packer.Close()
	defer w.data.Close()
	for i := range rows {
		require.NoError(t, w.write(t.Context(), &rows[i]))
	}
	location, files, err := w.data.Sync(t.Context(), fs)
	require.NoError(t, err)
	return CheckpointLocation{CheckpointCurrentVersion, location}, files
}

func sortedRows(n int, db, table uint64) []checkpointRow {
	rows := make([]checkpointRow, n)
	for i := range rows {
		var id objectio.ObjectId
		binary.BigEndian.PutUint32(id[:], uint32(i))
		rows[i] = checkpointRow{db: db, table: table, objectType: ckputil.ObjectType_Data, createTS: types.BuildTS(1, 0),
			stats: *objectio.NewObjectStatsWithObjectID(&id, false, false, false)}
	}
	return rows
}

func countFiles(t *testing.T, fs fileservice.FileService) (n int) {
	for _, err := range fs.List(t.Context(), "") {
		require.NoError(t, err)
		n++
	}
	return n
}

// Only files that overlap are open at the same time.
func TestMergeOpensFilesWhenReached(t *testing.T) {
	proc := testutil.NewProc(t)
	fs, err := fileservice.Get[fileservice.FileService](proc.GetFileService(), "SHARED")
	require.NoError(t, err)
	ctx := t.Context()
	c := catalog.MockCatalog(tables.NewDataFactory(nil, ""))
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(2, 0), nil, nil)
	require.NoError(t, err)

	const objects = 5 * DefaultCheckpointBlockRows
	rows := sortedRows(objects, db.ID, table.ID)
	global, files := writeSortedCheckpoint(t, fs, rows)
	require.Greater(t, len(files), 5)
	// Each file begins with the deletion of an object that is the last one of
	// all runs that are open.
	drops := append(make([]CheckpointLocation, 0, 4), global)
	for i := range 3 {
		row := rows[objects-1-i]
		row.deleteTS = types.BuildTS(int64(300+i), 0)
		drop, _ := writeSortedCheckpoint(t, fs, []checkpointRow{row})
		drops = append(drops, drop)
	}
	for _, tc := range []struct {
		chain         []CheckpointLocation
		maxRuns, rows int
	}{
		{drops[:1], 1, objects},
		{drops, 3, objects + 3},
	} {
		m := &checkpointMerger{catalog: c, tables: c.NewTableLookup(), fs: fs, data: NewCheckpointData_V2(engine.CheckpointAllocator, 1<<20, fs)}
		require.NoError(t, m.merge(ctx, tc.chain))
		require.LessOrEqual(t, m.maxOpen, tc.maxRuns)
		location, _, err := m.data.Sync(ctx, fs)
		require.NoError(t, err)
		require.Equal(t, tc.rows, m.data.rows)
		m.data.Close()
		reader := NewCKPReader(CheckpointCurrentVersion, location, engine.CheckpointAllocator, fs)
		require.NoError(t, reader.ReadMeta(ctx))
		created, dropped := make(map[string]struct{}, objects), 0
		require.NoError(t, reader.ForEachRow(ctx, func(_ uint32, _, _ uint64, _ int8,
			stats objectio.ObjectStats, _, drop types.TS, _ types.Rowid) error {
			if drop.IsEmpty() {
				created[stats.ObjectName().String()] = struct{}{}
			} else {
				dropped++
			}
			return nil
		}))
		require.Len(t, created, objects)
		require.Equal(t, tc.rows-objects, dropped)
	}
}

// A merge that fails after it wrote files deletes them.
func TestFailedMergeDeletesItsFiles(t *testing.T) {
	proc := testutil.NewProc(t)
	fs, err := fileservice.Get[fileservice.FileService](proc.GetFileService(), "SHARED")
	require.NoError(t, err)
	c := catalog.MockCatalog(tables.NewDataFactory(nil, ""))
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	table, err := db.CreateTableEntry(catalog.MockSchema(2, 0), nil, nil)
	require.NoError(t, err)

	rows := sortedRows(12*DefaultCheckpointBlockRows, db.ID, table.ID)
	global, files := writeSortedCheckpoint(t, fs, rows)
	last := rows[len(rows)-1]
	last.deleteTS = types.BuildTS(300, 0)
	drop, dropFiles := writeSortedCheckpoint(t, fs, []checkpointRow{last})
	require.NoError(t, fs.Delete(t.Context(), dropFiles[0]))
	before := countFiles(t, fs)
	require.Greater(t, len(files), 5)

	writes := &countingFS{FileService: fs}
	_, err = MergeCheckpoints(t.Context(), types.BuildTS(400, 0), 200, []CheckpointLocation{global, drop}, c, writes)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
	require.Positive(t, writes.writes.Load(), "the merge must fail after it wrote a file")
	require.Equal(t, before, countFiles(t, fs))
}

type countingFS struct {
	fileservice.FileService
	writes atomic.Int64
}

func (fs *countingFS) Write(ctx context.Context, vector fileservice.IOVector) error {
	fs.writes.Add(1)
	return fs.FileService.Write(ctx, vector)
}

func TestMergeUnsortedCheckpoint(t *testing.T) {
	bat := ckputil.MakeDataScanTableIDBatch(engine.CheckpointAllocator)
	run := &checkpointRun{bat: bat, mp: engine.CheckpointAllocator, pos: -1}
	defer run.close()
	m := &checkpointMerger{data: &CheckpointData_V2{batch: bat, allocator: engine.CheckpointAllocator}, packer: types.NewPacker()}
	defer m.packer.Close()
	for _, table := range []uint64{1, 2, 2, 1} {
		id := objectio.NewObjectid()
		require.NoError(t, m.write(t.Context(), &checkpointRow{table: table, stats: *objectio.NewObjectStatsWithObjectID(&id, false, false, false)}))
	}
	run.pos = 0
	ok, err := run.next(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	run.pos = 2
	_, err = run.next(t.Context())
	require.ErrorContains(t, err, "not sorted")
}
