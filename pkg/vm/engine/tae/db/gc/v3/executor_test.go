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
	"errors"
	"sync"
	"testing"

	"github.com/RoaringBitmap/roaring/v2/roaring64"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

func TestBuildBloomfilter(t *testing.T) {
	for _, tc := range []struct {
		name         string
		rows         int
		probability  float64
		readFailure  bool
		cancelBefore bool
		cancelDuring bool
	}{
		{name: "explicit sizing", rows: 64, probability: 0.000001},
		// A high explicit probability keeps the default-row contract test small.
		{name: "default rows", probability: 0.9},
		{name: "default probability", rows: 64},
		{name: "reader failure", rows: 64, probability: 0.01, readFailure: true},
		{name: "cancel before acquisition", rows: 64, probability: 0.01, cancelBefore: true},
		{name: "cancel during read", rows: 64, probability: 0.01, cancelDuring: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
			typ := types.T_uint64.ToType()
			buffer := batch.NewFreeListWithLimit(1024)
			t.Cleanup(func() { buffer.Close(mp) })
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			cause := errors.New("GC reader stopped")
			if tc.cancelBefore {
				cancel(cause)
			}
			calls := 0
			values := []uint64{1, 7, 17}
			source := func(_ context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, bat *batch.Batch) (bool, error) {
				calls++
				if tc.readFailure {
					return false, cause
				}
				if calls > 1 {
					return true, nil
				}
				if err := vector.AppendFixedList(bat.Vecs[0], values, nil, mp); err != nil {
					return false, err
				}
				bat.SetRowCount(len(values))
				if tc.cancelDuring {
					cancel(cause)
				}
				return false, nil
			}
			bf, err := BuildBloomfilter(ctx, tc.rows, tc.probability, 0, source, []string{"id"}, []types.Type{typ}, buffer, mp)
			if bf != nil {
				t.Cleanup(bf.Free)
			}
			if tc.cancelBefore {
				require.ErrorIs(t, err, cause)
				require.Nil(t, bf)
				require.Zero(t, calls)
				require.Zero(t, buffer.Len(), "cancelled work must not acquire a batch")
				return
			}
			require.Equal(t, 1, buffer.Len(), "the acquired batch must be returned on every terminal path")
			if tc.readFailure || tc.cancelDuring {
				require.ErrorIs(t, err, cause)
				require.Equal(t, 1, calls)
				return
			}
			require.NoError(t, err)
			require.True(t, bf.Valid())
			require.Equal(t, 2, calls)
			probe := vector.NewVec(typ, mp)
			t.Cleanup(func() { probe.Free(mp) })
			require.NoError(t, vector.AppendFixedList(probe, values, nil, mp))
			checked := 0
			bf.Test(probe, func(exists bool, _ int) { require.True(t, exists); checked++ })
			require.Equal(t, len(values), checked)
		})
	}
}

// gcTableExistenceRunner hands makeTableExists the real catalog while
// letting the rest of the checkpoint.Runner surface stay inert. The racing
// chain under test is entirely real: catalog entries, their MVCC chains, the
// published iterators and the drop writer path.
type gcTableExistenceRunner struct {
	checkpoint.Runner
	cat *catalog.Catalog
}

func (r *gcTableExistenceRunner) GetCatalog() *catalog.Catalog { return r.cat }

// TestTableExistsConcurrentCatalogDrop is the owner
// regression for the UT race on PR CI job 134540016566: the GC
// read each table entry's MVCC chain head / payload / delete TS through
// GetDeleteAtLocked without the entry lock while DBEntry.DropTableEntryByID
// (handle DropRelationByID) inserts the delete node under the entry write
// lock. Live tables must stay present in every concurrent snapshot, committed
// drops must stop being published, and every transaction this test starts is
// driven to a real terminal commit or rollback via the mock factory's store
// registration before the txn manager stops - TxnManager.Stop only parks the
// manager, it does not finalize anyone's transactions. The bounded concurrent
// loop exercises the racing window; it is not a claim of a deterministic
// interleaving, and under -race the pre-fix unlocked read fires on the very
// chains this test mutates.
func TestTableExistsConcurrentCatalogDrop(t *testing.T) {
	cat := catalog.MockCatalog(nil)
	t.Cleanup(func() { require.NoError(t, cat.Close()) })
	txnMgr := txnbase.NewTxnManager(
		catalog.MockTxnStoreFactory(cat),
		catalog.MockTxnFactory(cat),
		types.NewMockHLCClock(1),
	)
	txnMgr.Start(context.Background())
	t.Cleanup(txnMgr.Stop)

	var ownedMu sync.Mutex
	owned := make(map[string]txnif.AsyncTxn)
	track := func(txn txnif.AsyncTxn) {
		ownedMu.Lock()
		owned[txn.GetID()] = txn
		ownedMu.Unlock()
	}
	// Safety net before txnMgr.Stop (LIFO cleanup order): every still-active
	// owned transaction is rolled back so no error or FailNow path can leak
	// one into the manager.
	t.Cleanup(func() {
		ownedMu.Lock()
		defer ownedMu.Unlock()
		for _, txn := range owned {
			if txn.GetTxnState(false) == txnif.TxnStateActive {
				// Nonfatal reporting: keep the original cause visible while
				// still letting every remaining owned rollback, manager.Stop
				// and catalog.Close in the LIFO chain run.
				if err := txn.Rollback(context.Background()); err != nil {
					t.Errorf("safety-net rollback of owned txn %s failed: %v", txn.GetID(), err)
				}
			}
		}
	})

	createTxn, err := txnMgr.StartTxn(nil)
	require.NoError(t, err)
	track(createTxn)
	dbEntry, err := cat.CreateDBEntry(t.Name(), "", "", createTxn)
	require.NoError(t, err)
	// Register the DB entry like mockTxn.CreateDatabase does, so Commit()
	// applies the DB create node too.
	createTxn.GetStore().AddTxnEntry(dbEntry)

	liveIDs := []uint64{91001, 91002, 91003}
	victims := make([]uint64, 0, 12)
	for id := uint64(92001); id < 92001+12; id++ {
		victims = append(victims, id)
	}
	for _, id := range append(append([]uint64{}, liveIDs...), victims...) {
		tbl, err := dbEntry.CreateTableEntryWithTableId(catalog.MockSchema(2, 0), createTxn, nil, id)
		require.NoError(t, err)
		// Register the entry in the txn store exactly like the catalog mock
		// handles do, so Commit() applies the create nodes and later drop
		// txns see committed creators instead of a stale w-w conflict.
		createTxn.GetStore().AddTxnEntry(tbl)
	}
	require.NoError(t, createTxn.Commit(context.Background()))

	runner := &gcTableExistenceRunner{cat: cat}
	build := func(t *testing.T) (map[uint64]bool, error) {
		exists := makeTableExists(newTableSnapshots(nil), runner)
		m := make(map[uint64]bool)
		for _, id := range append(append([]uint64{1 << 40}, liveIDs...), victims...) {
			ok, err := exists(t.Context(), dbEntry.ID, id)
			if err != nil {
				return nil, err
			}
			if ok {
				m[id] = true
			}
		}
		if ok, err := exists(t.Context(), 1<<40, liveIDs[0]); err != nil || ok || m[1<<40] {
			return nil, errors.New("unknown table exists")
		}
		return m, nil
	}

	// Warm boundary: before any drop every live and victim table is present.
	warm, err := build(t)
	require.NoError(t, err)
	for _, id := range append(append([]uint64{}, liveIDs...), victims...) {
		require.True(t, warm[id], "table %d must be visible before the drop starts", id)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 200 {
			m, err := build(t)
			if err != nil {
				t.Errorf("concurrent build failed: %v", err)
				return
			}
			for _, id := range liveIDs {
				if !m[id] {
					t.Errorf("live table %d lost from a concurrent snapshot", id)
					return
				}
			}
		}
	}()
	go func() {
		defer wg.Done()
		for _, id := range victims {
			dropTxn, err := txnMgr.StartTxn(nil)
			if err != nil {
				t.Errorf("start drop txn failed: %v", err)
				return
			}
			track(dropTxn)
			_, dropped, err := dbEntry.DropTableEntryByID(id, dropTxn)
			if err != nil {
				_ = dropTxn.Rollback(context.Background())
				t.Errorf("drop table %d failed: %v", id, err)
				return
			}
			// Register the dropped entry the way mockDBHandle.DropRelationByName
			// does, so the commit below really applies the delete node.
			dropTxn.GetStore().AddTxnEntry(dropped)
			if err := dropTxn.Commit(context.Background()); err != nil {
				t.Errorf("commit drop txn for table %d failed: %v", id, err)
				return
			}
		}
	}()
	wg.Wait()

	// Every transaction this test owns must be terminally committed, and the
	// manager must no longer hold any of them. This only covers txns started
	// by this test; it makes no claim about the manager's own housekeeping.
	// Snapshot under ownedMu, then release it BEFORE the fatal assertions: a
	// require.FailNow inside the critical section would Goexit without the
	// inline Unlock, and the LIFO t.Cleanup below would then wait on the same
	// held mutex forever before it could roll back txns or stop the manager.
	ownedMu.Lock()
	snapshot := make(map[string]txnif.AsyncTxn, len(owned))
	for id, txn := range owned {
		snapshot[id] = txn
	}
	ownedMu.Unlock()
	for id, txn := range snapshot {
		require.Equal(t, txnif.TxnStateCommitted, txn.GetTxnState(false),
			"owned txn %s must be terminally committed", id)
		require.Nil(t, txnMgr.GetTxn(id), "manager must not hold owned txn %s anymore", id)
	}

	// Settled boundary: only commits from here on leave the delete markers
	// applied, so no victim may remain published while every live table must
	// still be present.
	final, err := build(t)
	require.NoError(t, err)
	for _, id := range liveIDs {
		require.True(t, final[id], "live table %d missing after concurrent drops", id)
	}
	for _, id := range victims {
		require.False(t, final[id], "dropped table %d still published to GC", id)
	}
}

type gcObjectReader struct {
	t       *testing.T
	objects []objectio.ObjectStats
}

func (r *gcObjectReader) Close() error { return nil }

func (r *gcObjectReader) Read(_ context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, bat *batch.Batch) (bool, error) {
	if len(r.objects) == 0 {
		return true, nil
	}
	for _, stats := range r.objects {
		require.NoError(r.t, vector.AppendBytes(bat.Vecs[0], stats[:], false, mp))
		require.NoError(r.t, vector.AppendFixed(bat.Vecs[1], types.BuildTS(1, 0), false, mp))
		require.NoError(r.t, vector.AppendFixed(bat.Vecs[2], types.BuildTS(2, 0), false, mp))
		require.NoError(r.t, vector.AppendFixed(bat.Vecs[3], uint64(1), false, mp))
		require.NoError(r.t, vector.AppendFixed(bat.Vecs[4], uint64(1), false, mp))
	}
	bat.SetRowCount(len(r.objects))
	r.objects = nil
	return false, nil
}

// Read one row per batch so the coarse scan cannot reorder records from
// successive checkpoints or assume that aliases occupy the same batch.
type gcHistoryReader []ObjectEntry

func (r *gcHistoryReader) Close() error { return nil }

func (r *gcHistoryReader) Read(_ context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, bat *batch.Batch) (bool, error) {
	if len(*r) == 0 {
		return true, nil
	}
	entry := &(*r)[0]
	*r = (*r)[1:]
	if err := addObjectToBatch(bat, entry.stats, entry, mp); err != nil {
		return false, err
	}
	bat.SetRowCount(1)
	return false, nil
}

func TestActiveSnapshotsAcrossGCWindows(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("gc-readers", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	defer func() { require.Zero(t, mp.CurrNB()) }()
	ts := func(n int64) types.TS { return types.BuildTS(n, 0) }
	stats := func(id byte) *objectio.ObjectStats {
		key := types.Objectid{id}
		return objectio.NewObjectStatsWithObjectID(&key, id == 2, false, false)
	}
	row := func(id byte, tid uint64, start, end int64) ObjectEntry {
		return ObjectEntry{stats: stats(id), db: 7, table: tid, createTS: ts(start), dropTS: ts(end)}
	}
	// Include an appendable tombstone as collected from an incremental checkpoint.
	tombstone := writeScanCheckpointOf(t, fs, mp, 0, 15, scanObject{
		stats: *stats(2), kind: ckputil.ObjectType_Tombstone, create: 10, drop: 12, dropped: true,
	})
	reader := logtail.NewCKPReader(tombstone.GetVersion(), tombstone.GetLocation(), mp, fs)
	require.NoError(t, reader.ReadMeta(ctx))
	objects := make(map[string]map[uint64]*ObjectEntry)
	require.NoError(t, collectObjectsFromCheckpointData(ctx, reader, objects))
	input := gcHistoryReader{
		row(1, 101, 1, 2), row(1, 102, 19, 20), // only the second alias needs protection
		row(3, 101, 11, 19),                  // unreferenced between two points
		row(4, 101, 19, 0),                   // unknown drop in a dropped table
		row(5, 101, 21, 0),                   // born after both readers
		row(6, 101, 1, 0), row(6, 101, 1, 2), // known drop, create first
		row(7, 101, 1, 2), row(7, 101, 1, 0), // known drop, create last
		row(8, 101, 1, 2), row(8, 101, 1, 3), // conflicting drops
		row(9, 101, 1, 30), row(9, 102, 35, 40), // both outside the first pass
	}
	for _, aliases := range objects {
		for _, entry := range aliases {
			input = append(input, *entry)
		}
	}
	run := func(source engine.BaseReader, end int64, points ...types.TS) ([]string, []objectio.ObjectStats) {
		t.Helper()
		ckp := writeScanCheckpoint(t, fs, mp, 0, end, *stats(99))
		until := ckp.GetEnd()
		tables := newTableSnapshots(nil)
		tables.SetActiveSnapshots(points)
		job := NewCheckpointBasedGCJob(
			&until, ckp.GetLocation(), ckp.GetVersion(), source, tables, nil,
			&gcTableExistenceRunner{}, nil, MakeGCWindowBuffer(mpool.MB), true, mp, fs,
			WithGCJobCoarseConfig(64, 0.000001, mpool.MB),
		)
		defer job.Close()
		require.NoError(t, job.Execute(ctx))
		candidates, retained := job.Result()
		defer candidates.Free(mp)
		names := make([]string, candidates.Length())
		for i := range names {
			names[i] = string(candidates.GetBytesAt(i))
		}
		return names, retained
	}
	names := func(ids ...byte) []string {
		result := make([]string, len(ids))
		for i, id := range ids {
			result[i] = stats(id).ObjectName().String()
		}
		return result
	}
	deleted, retained := run(&input, 30, ts(10), ts(20))
	require.ElementsMatch(t, names(3, 5, 6, 6, 7, 7), deleted)
	require.NotEmpty(t, retained)
	// Reopen the surviving window after both readers exit. In particular,
	// both rows for each shared file must have survived the first pass.
	window := NewGCWindow(mp, fs)
	defer window.Close()
	window.files = retained
	window.tsRange.start, window.tsRange.end = ts(1), ts(40)
	deleted, retained = run(window.MakeFilesReader(ctx, fs), 50)
	require.ElementsMatch(t, names(1, 1, 2, 4, 8, 8, 9, 9), deleted)
	require.Empty(t, retained)

	// Alternatively, against checkpoint 40, the second alias of file 9 is
	// visible at 36 and excluded by the coarse filter (drop == end). Its
	// surviving row must veto physical deletion by the first alias.
	ckp := writeScanCheckpoint(t, fs, mp, 0, 40, *stats(99))
	tables := newTableSnapshots(nil)
	tables.SetActiveSnapshots([]types.TS{ts(36)})
	buffer := MakeGCWindowBuffer(mpool.MB)
	defer buffer.Close(mp)
	var submitted []string
	files, _, err := window.ExecuteGlobalCheckpointBasedGC(ctx, ckp, tables, nil,
		&gcTableExistenceRunner{}, nil, buffer, mpool.MB, 64, 0.000001, mp, fs,
		func(batch []string) error {
			submitted = append(submitted, batch...)
			return nil
		})
	require.NoError(t, err)
	require.ElementsMatch(t, files, submitted)
	// The open lifetime of 4 and the conflicting drops of 8 are still
	// protected while there is any reader at or after their creation.
	require.ElementsMatch(t, names(1, 2), files)
}

func TestGCSpillCleanupPreservesFilterError(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("gc-spill", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	// A zero tail cap forces the coarse candidate into a temporary object.
	exec := NewGCExecutor(MakeGCWindowBuffer(mpool.MB), true, 0, mp, fs)
	defer exec.Close()
	id := types.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, false, true, true)
	source := &gcObjectReader{t: t, objects: []objectio.ObjectStats{*stats}}
	coarse := func(_ context.Context, bm *bitmap.Bitmap, _ *batch.Batch, _ *mpool.MPool) error {
		bm.Add(0)
		return nil
	}
	failure := errors.New("fine filter failed")
	fine := func(_ context.Context, _ *bitmap.Bitmap, bat *batch.Batch, _ *mpool.MPool) error {
		require.Equal(t, 1, bat.RowCount())
		return failure
	}
	files, err := exec.Run(ctx, source.Read, coarse, fine, func(context.Context, *batch.Batch) error {
		t.Fatal("unexpected publication after failed filter")
		return nil
	})
	require.ErrorIs(t, err, failure)
	require.Empty(t, files)
}

func TestCheckpointGCDiscardsCandidatesOnFinalSyncError(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewMemoryFS("gc-sync", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	defer func() { require.Zero(t, mp.CurrNB()) }()

	// Keep one object in the checkpoint and stage the other for deletion.
	// The retained object forces a final write after the fine scan.
	liveID, deadID := types.Objectid{1}, types.Objectid{2}
	live := objectio.NewObjectStatsWithObjectID(&liveID, false, true, true)
	dead := objectio.NewObjectStatsWithObjectID(&deadID, false, true, true)
	ckp := writeScanCheckpoint(t, fs, mp, 0, 10, *live)
	ts := ckp.GetEnd()
	source := &gcObjectReader{t: t, objects: []objectio.ObjectStats{*live, *dead}}
	failure := errors.New("final GC sync failed")
	faultFS := &scanFaultFS{FileService: fs}
	job := NewCheckpointBasedGCJob(
		&ts, ckp.GetLocation(), ckp.GetVersion(), source,
		newTableSnapshots(nil), nil,
		&gcTableExistenceRunner{}, nil, MakeGCWindowBuffer(mpool.MB), true, mp, faultFS,
		WithGCJobCoarseConfig(64, 0.000001, mpool.MB),
	)
	defer job.Close()
	var staged int
	faultFS.writeFault = func(string) error {
		staged = job.result.vecToGC.Length()
		return failure
	}

	require.ErrorIs(t, job.Execute(ctx), failure)
	require.Equal(t, 1, staged)
	candidates, retained := job.Result()
	require.Nil(t, candidates)
	require.Empty(t, retained)
}

// newTableSnapshots returns a lookup without live tables, or with an error.
func newTableSnapshots(err error) *logtail.TableSnapshots {
	return logtail.NewSnapshotMeta().TableSnapshots(logtail.NewSnapshotInfo(), logtail.NewPitrInfo(),
		func(context.Context, []uint16, func(*batch.Batch, int) error) error { return err })
}

type tableIDSource struct {
	catalog.TableSource
	ids   *roaring64.Bitmap
	err   error
	calls int
}

func (s *tableIDSource) TableIDs(context.Context) (*roaring64.Bitmap, error) {
	s.calls++
	return s.ids, s.err
}

// Files of a table that is not open must not be deleted, also if it is not
// known whether the table exists.
func TestTableExistsIfNotOpen(t *testing.T) {
	cat := catalog.MockCatalog(nil)
	defer cat.Close()
	source := &tableIDSource{ids: roaring64.New()}
	cat.SetTableSource(source)
	db, err := cat.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	ids := make([]uint64, 0, 3)
	for i := range 3 {
		schema := catalog.MockSchema(2, 0)
		schema.Name = string(rune('a' + i))
		table, err := db.CreateTableEntry(schema, nil, nil)
		require.NoError(t, err)
		ids = append(ids, table.ID)
	}
	runner := &gcTableExistenceRunner{cat: cat}
	unload := func(id uint64) {
		table, err := db.GetTableEntryByID(id)
		require.NoError(t, err)
		require.True(t, db.UnloadTable(table))
	}
	unload(ids[1])
	unload(ids[2])
	source.ids.Add(ids[1]) // the last one was dropped

	exists := makeTableExists(newTableSnapshots(nil), runner)
	for i, want := range []bool{true, true, false} {
		got, err := exists(t.Context(), db.ID, ids[i])
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	require.Equal(t, 1, source.calls)

	source.err = errors.New("cannot read mo_tables")
	_, err = makeTableExists(newTableSnapshots(nil), runner)(t.Context(), db.ID, ids[1])
	require.ErrorIs(t, err, source.err)

	failure := errors.New("cannot read the checkpoints")
	_, err = makeTableExists(newTableSnapshots(failure), runner)(t.Context(), db.ID, ids[0])
	require.ErrorIs(t, err, failure)
}
