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

package test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
)

type gcTable struct {
	id               uint64
	name             string
	altered          bool
	created, dropped types.TS
}

// GC must know at each scan position which tables exist and which were dropped,
// with only the dropped ones in memory. The test compares it with a model, for a
// GC that is up to date and one that is behind.
func TestGCKnowsTables(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	rng := rand.New(rand.NewSource(1))

	txn, err := tae.StartTxn(nil)
	require.NoError(t, err)
	database, err := testutil.CreateDatabase2(ctx, txn, testutil.DefaultTestDB)
	require.NoError(t, err)
	dbID := database.GetID()
	require.NoError(t, txn.Commit(ctx))
	system, err := tae.Catalog.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	require.NoError(t, err)
	moTables, err := system.GetTableEntryByID(pkgcatalog.MO_TABLES_ID)
	require.NoError(t, err)

	var tables []*gcTable
	open := func() (open []*gcTable) {
		for _, table := range tables {
			if table.dropped.IsEmpty() {
				open = append(open, table)
			}
		}
		return open
	}
	names := 0
	create := func(name string) {
		schema := catalog.MockSchemaAll(3, 1)
		schema.Name = name
		txn, database := tae.GetTestDB()
		rel, err := testutil.CreateRelation2(ctx, txn, database, schema)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(ctx))
		tables = append(tables, &gcTable{id: rel.ID(), name: name, created: txn.GetCommitTS()})
	}
	drop := func(table *gcTable) {
		txn, database := tae.GetTestDB()
		require.NoError(t, testutil.DropRelation2(ctx, txn, database, table.name))
		require.NoError(t, txn.Commit(ctx))
		table.dropped = txn.GetCommitTS()
	}
	rename := func(table *gcTable, name string) {
		txn, database := tae.GetTestDB()
		rel, err := database.GetRelationByName(table.name)
		require.NoError(t, err)
		old := rel.Schema(false).(*catalog.Schema)
		require.NoError(t, rel.AlterTable(ctx, api.NewRenameTableReq(0, 0, table.name, name)))
		require.NoError(t, testutil.ReplaceRelationCatalogRows(ctx, txn, database, rel, old))
		require.NoError(t, txn.Commit(ctx))
		table.name, table.altered = name, true
	}
	newName := func() string { names++; return fmt.Sprintf("t%d", names) }
	step := func() {
		live := open()
		if len(live) < 5 {
			create(newName())
			return
		}
		table := live[rng.Intn(len(live))]
		switch rng.Intn(6) {
		case 0, 1:
			create(newName())
		case 2:
			drop(table)
		case 3: // again with the same name
			drop(table)
			create(table.name)
		case 4: // several times in one checkpoint
			rename(table, newName())
			rename(table, newName())
		case 5: // the name goes to another table, and this one is dropped
			name := table.name
			rename(table, newName())
			create(name)
			drop(table)
		}
	}

	type cleaner struct {
		meta *logtail.SnapshotMeta
		end  types.TS
		// pruned has the dropped tables that no snapshot needs.
		pruned map[uint64]bool
	}
	scan := func(c *cleaner, checkpoints int) {
		for _, entry := range tae.BGCheckpointRunner.ICKPSeekLT(c.end, checkpoints) {
			reader, err := logtail.GetCheckpointReader(ctx, "", tae.Opts.Fs, entry.GetLocation(), entry.GetVersion())
			require.NoError(t, err)
			err = c.meta.Update(ctx, tae.Opts.Fs, reader, entry.GetStart(), entry.GetEnd(), t.Name())
			if errors.Is(err, logtail.ErrNotFlushed) {
				require.NoError(t, tae.DB.ForceFlush(ctx, tae.TxnMgr.Now()))
				err = c.meta.Update(ctx, tae.Opts.Fs, reader, entry.GetStart(), entry.GetEnd(), t.Name())
			}
			require.NoError(t, err)
			c.end = entry.GetEnd()
		}
	}
	lookup := func(c *cleaner, snapshots ...types.TS) *logtail.TableSnapshots {
		info, err := c.meta.GetSnapshot(ctx, "", tae.Opts.Fs, engine.DebugAllocator, snapshots...)
		require.NoError(t, err)
		checkpoints := tae.BGCheckpointRunner.CheckpointsUpTo(c.end)
		require.NotEmpty(t, checkpoints)
		return c.meta.TableSnapshots(info, logtail.NewPitrInfo(),
			logtail.NewScanMoTables(checkpoints, c.end, tae.Opts.Fs, engine.DebugAllocator))
	}
	check := func(c *cleaner, snapshot types.TS) {
		known := lookup(c, snapshot)
		for _, table := range tables {
			exists := table.created.LE(&c.end)
			dropped := !table.dropped.IsEmpty() && table.dropped.LE(&c.end)
			account, ok, err := known.Account(ctx, dbID, table.id)
			require.NoError(t, err)
			require.Zero(t, account)
			// A drop after the end can be known early, also of a table that is
			// created after the end. An ALTER looks like a drop until its new row
			// is read. This only protects more.
			early := !dropped && (!table.dropped.IsEmpty() || table.altered)
			if exists || !early {
				require.Equal(t, exists && !c.pruned[table.id], ok, "%+v at %s", table, c.end.ToString())
			}
			dropAt, hasDrop := c.meta.GetTableDropAt(table.id)
			switch {
			case dropped:
				require.Equal(t, !c.pruned[table.id], hasDrop, "%+v at %s", table, c.end.ToString())
				require.True(t, !hasDrop || dropAt.GE(&table.dropped), "%+v at %s", table, c.end.ToString())
			case hasDrop:
				// An ALTER also deletes the row of the table.
				require.True(t, early, "%+v at %s", table, c.end.ToString())
			}
			protects, _, err := known.Get(ctx, dbID, table.id)
			require.NoError(t, err)
			if ok {
				require.Equal(t, []types.TS{snapshot}, protects)
			} else {
				require.Empty(t, protects)
			}
		}
	}
	prune := func(c *cleaner, snapshot types.TS) {
		require.NoError(t, lookup(c, snapshot).PruneDroppedTables(ctx, c.end))
		for _, table := range tables {
			dropAt, kept := c.meta.GetTableDropAt(table.id)
			if table.dropped.IsEmpty() || table.dropped.GT(&c.end) || c.pruned[table.id] {
				// A table that exists at the end does not look dropped any more.
				require.True(t, !kept || dropAt.GT(&c.end), "%+v at %s", table, c.end.ToString())
				continue
			}
			if snapshot.LT(&table.dropped) && snapshot.GE(&table.created) {
				require.True(t, kept, "%+v is in the snapshot %s", table, snapshot.ToString())
			} else if snapshot.GE(&table.dropped) || !table.altered {
				require.False(t, kept, "%+v is not in the snapshot %s", table, snapshot.ToString())
			}
			c.pruned[table.id] = !kept
		}
	}

	current := &cleaner{meta: logtail.NewSnapshotMeta(), pruned: map[uint64]bool{}}
	behind := &cleaner{meta: logtail.NewSnapshotMeta(), pruned: map[uint64]bool{}}
	const rounds = 14
	snapshots := make([]types.TS, 0, rounds)
	for round := range rounds {
		for range 6 {
			step()
		}
		snapshot := tae.TxnMgr.Now()
		snapshots = append(snapshots, snapshot)
		// Tables also change while the checkpoint runs, before and after its end.
		done := make(chan error, 1)
		go func() { done <- tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()) }()
		for running := true; running; {
			step()
			select {
			case err := <-done:
				require.NoError(t, err)
				running = false
			default:
			}
		}
		if round%4 == 3 {
			testutil.MergeBlocks(t, 0, tae.DB, pkgcatalog.MO_CATALOG, moTables.GetLastestSchema(false), true)
		}
		if round == rounds/2 {
			// It leaves out objects dropped before its end, which the GC that is
			// behind needs. (0 would be the default history.)
			require.NoError(t, tae.DB.ForceGlobalCheckpoint(ctx, tae.TxnMgr.Now(), 1))
		}
		scan(current, 100)
		check(current, snapshot)
		if round%3 == 2 {
			// Also tables that were altered after the snapshot.
			prune(current, snapshots[round-2])
			check(current, snapshot)
		}
		if round >= 3 {
			scan(behind, 1)
			check(behind, snapshot)
		}

		// The table file has the same dropped tables, and no others.
		name := fmt.Sprintf("gc/tables-%d", round)
		_, err := current.meta.SaveTableInfo(name, tae.Opts.Fs)
		require.NoError(t, err)
		saved := *current
		saved.meta = logtail.NewSnapshotMeta()
		require.NoError(t, saved.meta.ReadTableInfo(ctx, name, tae.Opts.Fs))
		require.Equal(t, current.meta.String(), saved.meta.String())
		check(&saved, snapshot)
	}
	dropped := 0
	for _, table := range tables {
		if !table.dropped.IsEmpty() {
			dropped++
		}
	}
	require.Greater(t, dropped, rounds)
	require.Greater(t, len(tables)-dropped, 5)
}

// A tombstone object of the last checkpoint can have deletes from after its end,
// also of rows in an object that was created after the end and has no file yet.
func TestGCLeavesCheckpointWithUnflushedRows(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()

	txn, err := tae.StartTxn(nil)
	require.NoError(t, err)
	_, err = testutil.CreateDatabase2(ctx, txn, testutil.DefaultTestDB)
	require.NoError(t, err)
	require.NoError(t, txn.Commit(ctx))
	create := func(name string) uint64 {
		schema := catalog.MockSchemaAll(3, 1)
		schema.Name = name
		txn, database := tae.GetTestDB()
		rel, err := testutil.CreateRelation2(ctx, txn, database, schema)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(ctx))
		return rel.ID()
	}
	drop := func(name string) {
		txn, database := tae.GetTestDB()
		require.NoError(t, testutil.DropRelation2(ctx, txn, database, name))
		require.NoError(t, txn.Commit(ctx))
	}
	create("first")
	require.NoError(t, tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()))
	create("before")
	drop("first")
	end := tae.TxnMgr.Now()

	system, err := tae.Catalog.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	require.NoError(t, err)
	moTables, err := system.GetTableEntryByID(pkgcatalog.MO_TABLES_ID)
	require.NoError(t, err)
	it := moTables.MakeDataObjectIt()
	for it.Next() {
		if object := it.Item(); object.IsAppendable() {
			object.GetObjectData().FreezeAppend()
		}
	}
	it.Release()
	dropped := create("after")
	drop("after")
	require.NoError(t, tae.DB.ForceCheckpoint(ctx, end))

	checkpoints := tae.BGCheckpointRunner.ICKPSeekLT(types.TS{}, 100)
	require.Len(t, checkpoints, 2)
	update := func(meta *logtail.SnapshotMeta, entry *checkpoint.CheckpointEntry) error {
		reader, err := logtail.GetCheckpointReader(ctx, "", tae.Opts.Fs, entry.GetLocation(), entry.GetVersion())
		require.NoError(t, err)
		return meta.Update(ctx, tae.Opts.Fs, reader, entry.GetStart(), entry.GetEnd(), t.Name())
	}
	meta := logtail.NewSnapshotMeta()
	require.NoError(t, update(meta, checkpoints[0]))
	require.ErrorIs(t, update(meta, checkpoints[1]), logtail.ErrNotFlushed)

	// GC takes the other checkpoint, also if this is the only one that is left.
	all := func(*checkpoint.CheckpointEntry) bool { return true }
	cleaner := tae.DiskCleaner.GetCleaner()
	for range 2 {
		require.NoError(t, cleaner.Process(ctx, all))
		require.NotNil(t, cleaner.GetScanWaterMark())
		require.Equal(t, checkpoints[0].GetEnd(), cleaner.GetScanWaterMark().GetEnd())
	}

	// The next checkpoint waits until the object is flushed.
	require.NoError(t, tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()))
	last := tae.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.NoError(t, update(meta, checkpoints[1]))
	require.NoError(t, update(meta, last))
	_, ok := meta.GetTableDropAt(dropped)
	require.True(t, ok)
	require.NoError(t, cleaner.Process(ctx, all))
	require.Equal(t, last.GetEnd(), cleaner.GetScanWaterMark().GetEnd())
}

// One run scans all checkpoints, also if there are more than fit in one scan.
func TestGCScansAllCheckpoints(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	opts.GCCfg = &options.GCCfg{GCScanCount: 2}
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 1)
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 7)
	defer bat.Close()
	bats := bat.Split(7)
	tae.CreateRelAndAppend(bats[0], true)
	require.NoError(t, tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()))
	for _, bat := range bats[1:] {
		tae.DoAppend(bat)
		require.NoError(t, tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()))
	}
	require.Len(t, tae.BGCheckpointRunner.ICKPSeekLT(types.TS{}, 100), 7)

	cleaner := tae.DiskCleaner.GetCleaner()
	require.NoError(t, cleaner.Process(ctx, func(*checkpoint.CheckpointEntry) bool { return true }))
	last := tae.BGCheckpointRunner.MaxIncrementalCheckpoint()
	require.Equal(t, last.GetEnd(), cleaner.GetScanWaterMark().GetEnd())
}

// If the server stops while GC deletes files, GC deletes the rest after the restart.
func TestGCDeletesFilesAfterRestart(t *testing.T) {
	ctx := context.Background()
	opts := config.WithLongScanAndCKPOpts(nil)
	opts.CheckpointCfg.GlobalVersionInterval = time.Millisecond
	opts.GCCfg = &options.GCCfg{GCDeleteTimeout: time.Nanosecond}
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	schema := catalog.MockSchemaAll(3, 1)
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 40)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	require.NoError(t, tae.DB.ForceFlush(ctx, tae.TxnMgr.Now()))

	var files []string
	txn, rel := tae.GetRelation()
	it := rel.GetMeta().(*catalog.TableEntry).MakeDataObjectIt()
	for it.Next() {
		if stats := it.Item().GetObjectStats(); stats.BlkCnt() > 0 {
			files = append(files, stats.ObjectName().String())
		}
	}
	it.Release()
	require.NoError(t, txn.Commit(ctx))
	require.NotEmpty(t, files)
	exists := func(file string) bool {
		_, err := tae.Opts.Fs.StatFile(ctx, file)
		if err != nil {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), err)
		}
		return err == nil
	}
	checkpoints := func() {
		require.NoError(t, tae.DB.ForceCheckpoint(ctx, tae.TxnMgr.Now()))
		time.Sleep(10 * time.Millisecond)
		require.NoError(t, tae.DB.ForceGlobalCheckpoint(ctx, tae.TxnMgr.Now(), time.Millisecond))
	}
	all := func(*checkpoint.CheckpointEntry) bool { return true }
	tae.DropRelation(t)
	checkpoints()
	require.ErrorIs(t, tae.DiskCleaner.GetCleaner().Process(ctx, all), context.DeadlineExceeded)
	for _, file := range files {
		require.True(t, exists(file))
	}

	tae.Opts.GCCfg.GCDeleteTimeout = time.Minute
	tae.Restart(ctx)
	checkpoints()
	require.NoError(t, tae.DiskCleaner.GetCleaner().Process(ctx, all))
	for _, file := range files {
		require.False(t, exists(file), file)
	}
}

// While tables are written and dropped, the number of files must not grow.
func TestGCKeepsUp(t *testing.T) {
	ctx := context.Background()
	opts := config.WithQuickScanAndCKPOpts(nil)
	opts.GCCfg.GCScanCount = 1
	tae := testutil.NewTestEngine(ctx, ModuleName, t, opts)
	defer tae.Close()
	files := func() (names []string) {
		for entry, err := range tae.Opts.Fs.List(ctx, "") {
			require.NoError(t, err)
			if !entry.IsDir {
				names = append(names, entry.Name)
			}
		}
		return names
	}
	const limit = 40
	written := make(map[string]bool)
	schema := catalog.MockSchemaAll(3, 1)
	tae.BindSchema(schema)
	bat := testutils.MockSchemaBatch(schema, 40)
	defer bat.Close()
	for round := range 20 {
		tae.CreateRelAndAppend(bat, round == 0)
		require.NoError(t, tae.DB.ForceFlush(ctx, tae.TxnMgr.Now()))
		tae.DropRelation(t)
		for _, name := range files() {
			written[name] = true
		}
		// GC may be behind for a moment, but must not need a pause of the writes.
		if round%10 == 9 {
			for deadline := time.Now().Add(20 * time.Second); len(files()) > limit; time.Sleep(10 * time.Millisecond) {
				require.True(t, time.Now().Before(deadline), "%d files after %d rounds", len(files()), round+1)
			}
		}
	}
	require.Greater(t, len(written), 2*limit)
	t.Logf("%d files written, %d left", len(written), len(files()))
}
