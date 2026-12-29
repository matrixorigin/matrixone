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

package disttae

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/panjf2000/ants/v2"
	"github.com/stretchr/testify/require"
)

type loadCleanupFileService struct {
	fileservice.FileService
	err            error
	waitForContext bool
	deleteCalled   bool
	entered        chan struct{}
	release        chan struct{}
}

func (f *loadCleanupFileService) Delete(ctx context.Context, names ...string) error {
	f.deleteCalled = true
	if f.entered != nil {
		close(f.entered)
	}
	if f.release != nil {
		select {
		case <-f.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if f.waitForContext {
		<-ctx.Done()
		return ctx.Err()
	}
	if f.err != nil {
		return f.err
	}
	return f.FileService.Delete(ctx, names...)
}

func TestTableMetaReaderRecordsCloneObjectOwnership(t *testing.T) {
	tbl := newTxnTableForTest()
	txn := tbl.getTxn()
	txn.BindTxnOp(tbl.db.op)
	txn.engine.cloneTxnCache = newCloneTxnCache()
	txn.SetCloneTxn(1)

	stats := mockStatsList(t, 2)
	reader := &TableMetaReader{table: tbl}
	reader.addCloneSharedFile(&stats[0], cloneObjectFromCommittedState)
	reader.addCloneSharedFile(&stats[1], cloneObjectFromTxnWorkspace)

	txnID := txn.op.Txn().ID
	require.True(t, txn.engine.cloneTxnCache.IsSharedFile(txnID, stats[0].ObjectName().String()))
	require.False(t, txn.engine.cloneTxnCache.IsSharedFile(txnID, stats[1].ObjectName().String()))
	require.True(t, txn.engine.cloneTxnCache.IsTxnLocalSharedFile(txnID, stats[1].ObjectName().String()))
}

func TestNewImmutableTableMetaReader(t *testing.T) {
	tbl := newTxnTableForTest()
	tbl.getTxn().proc = testutil.NewProcess(t)
	tbl.getTxn().BindTxnOp(tbl.db.op)
	tbl.getTxn().tableOps = newTableOps()
	tbl.getTxn().tableOps.addCreatedInTxn(tbl.tableId, 0)
	tbl.getTxn().engine.partitions = make(map[[2]uint64]*logtailreplay.Partition)
	tbl.getTxn().engine.cloneTxnCache = newCloneTxnCache()
	tbl.getTxn().SetCloneTxn(1)
	stats := mockStatsList(t, 1)
	statsBat := cloneObjectStatsBatchForTest(t, tbl.getTxn().proc.Mp(), stats...)
	defer statsBat.Clean(tbl.getTxn().proc.Mp())
	tbl.getTxn().writes = append(tbl.getTxn().writes, Entry{
		typ: INSERT, databaseId: tbl.db.databaseId, tableId: tbl.tableId,
		fileName: stats[0].ObjectName().String(), bat: statsBat,
	})
	reader, err := NewImmutableTableMetaReader(context.Background(), tbl, 7)
	require.NoError(t, err)
	metaReader := reader.(*TableMetaReader)
	require.True(t, metaReader.immutableOnly)
	require.Equal(t, 7, metaReader.maxObjects)
	tbl.tableDef = &plan.TableDef{
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols:          []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}, Seqnum: 0}},
		Name2ColIndex: map[string]int32{"a": 0},
	}
	mp := mpool.MustNewZero()
	dataBat := colexec.AllocCNS3ResultBat(false)
	defer dataBat.Clean(mp)
	end, err := reader.Read(context.Background(), nil, nil, mp, dataBat)
	require.NoError(t, err)
	require.False(t, end)
	require.Equal(t, 1, dataBat.RowCount())
	tombstoneBat := colexec.AllocCNS3ResultBat(true)
	defer tombstoneBat.Clean(mp)
	end, err = reader.Read(context.Background(), nil, nil, mp, tombstoneBat)
	require.NoError(t, err)
	require.False(t, end)
	require.Zero(t, tombstoneBat.RowCount())
	end, err = reader.Read(context.Background(), nil, nil, mp, tombstoneBat)
	require.NoError(t, err)
	require.True(t, end)
	require.NoError(t, reader.Close())

	limited, err := NewImmutableTableMetaReader(context.Background(), tbl, 1)
	require.NoError(t, err)
	limited.(*TableMetaReader).objectCount = 1
	limitedBat := colexec.AllocCNS3ResultBat(false)
	defer limitedBat.Clean(mp)
	_, err = limited.Read(context.Background(), nil, nil, mp, limitedBat)
	require.Error(t, err)
	require.NoError(t, limited.Close())

	appendableStats := mockStatsList(t, 1)
	objectio.WithAppendable()(&appendableStats[0])
	appendableBat := cloneObjectStatsBatchForTest(t, tbl.getTxn().proc.Mp(), appendableStats...)
	defer appendableBat.Clean(tbl.getTxn().proc.Mp())
	tbl.getTxn().writes = append(tbl.getTxn().writes, Entry{
		typ: INSERT, databaseId: tbl.db.databaseId, tableId: tbl.tableId,
		fileName: appendableStats[0].ObjectName().String(), bat: appendableBat,
	})
	appendableReader, err := NewImmutableTableMetaReader(context.Background(), tbl, 7)
	require.NoError(t, err)
	appendableOut := colexec.AllocCNS3ResultBat(false)
	defer appendableOut.Clean(mp)
	_, err = appendableReader.Read(context.Background(), nil, nil, mp, appendableOut)
	require.Error(t, err)
	require.NoError(t, appendableReader.Close())
}

func TestImmutableTableMetaReaderDoesNotRetainCloneFilesAcrossStatements(t *testing.T) {
	tbl := newTxnTableForTest()
	txn := tbl.getTxn()
	txn.proc = testutil.NewProcess(t)
	txn.BindTxnOp(tbl.db.op)
	txn.tableOps = newTableOps()
	txn.tableOps.addCreatedInTxn(tbl.tableId, 0)
	txn.engine.partitions = make(map[[2]uint64]*logtailreplay.Partition)
	txn.engine.cloneTxnCache = newCloneTxnCache()
	txn.SetCloneTxn(1)
	tbl.tableDef = &plan.TableDef{
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"a"}, PkeyColName: "a"},
		Cols:          []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}, Seqnum: 0}},
		Name2ColIndex: map[string]int32{"a": 0},
	}

	stats := mockStatsList(t, 2)
	mp := mpool.MustNewZero()
	for statement := range stats {
		statsBat := cloneObjectStatsBatchForTest(t, txn.proc.Mp(), stats[statement])
		defer statsBat.Clean(txn.proc.Mp())
		txn.writes = append(txn.writes, Entry{
			typ: INSERT, databaseId: tbl.db.databaseId, tableId: tbl.tableId,
			fileName: stats[statement].ObjectName().String(), bat: statsBat,
		})

		txn.StartStatement()
		reader, err := NewImmutableTableMetaReader(context.Background(), tbl, 7)
		require.NoError(t, err)
		dataBat := colexec.AllocCNS3ResultBat(false)
		_, err = reader.Read(context.Background(), nil, nil, mp, dataBat)
		require.NoError(t, err)
		dataBat.Clean(mp)
		require.NoError(t, reader.Close())
		txn.EndStatement()

		for i := 0; i <= statement; i++ {
			name := stats[i].ObjectName().String()
			txnID := txn.op.Txn().ID
			require.False(t, txn.engine.cloneTxnCache.IsSharedFile(txnID, name))
			require.False(t, txn.engine.cloneTxnCache.IsTxnLocalSharedFile(txnID, name))
		}
	}
}

func TestProtectCloneFilesDistinguishesExistingOwnership(t *testing.T) {
	tbl := newTxnTableForTest()
	txn := tbl.getTxn()
	txn.BindTxnOp(tbl.db.op)
	txn.engine.cloneTxnCache = newCloneTxnCache()
	txn.SetCloneTxn(1)

	stats := mockStatsList(t, 2)
	mp := mpool.MustNewZero()
	bat := cloneObjectStatsBatchForTest(t, mp, stats[1])
	defer bat.Clean(mp)
	txn.writes = append(txn.writes, Entry{typ: INSERT, fileName: "load-meta", bat: bat})

	txn.ProtectCloneFiles(stats[0].ObjectName().String(), stats[1].ObjectName().String())
	txnID := txn.op.Txn().ID
	require.True(t, txn.engine.cloneTxnCache.IsSharedFile(txnID, stats[0].ObjectName().String()))
	require.True(t, txn.engine.cloneTxnCache.IsTxnLocalSharedFile(txnID, stats[1].ObjectName().String()))
}

func TestTrackLoadFilesDeletesOnlyRolledBackGeneration(t *testing.T) {
	ctx := context.Background()
	fs := newCleanFS(t)
	txnOp, closeFn := client.NewTestTxnOperator(ctx)
	defer closeFn()
	txn := &Transaction{
		engine: &Engine{cloneTxnCache: newCloneTxnCache(), fs: fs},
		op:     txnOp,
	}
	txnOp.AddWorkspace(txn)
	txn.SetCloneTxn(1)

	first := mockStatsList(t, 1)[0].ObjectName().String()
	second := mockStatsList(t, 1)[0].ObjectName().String()
	require.NoError(t, writeObjectToFS(ctx, fs, first))
	require.NoError(t, writeObjectToFS(ctx, fs, second))
	txn.statementID = 1
	txn.TrackLoadFiles(first)
	txn.statementID = 2
	txn.TrackLoadFiles(second)
	require.True(t, txn.engine.cloneTxnCache.IsSharedFile(txnOp.Txn().ID, first))
	require.True(t, txn.engine.cloneTxnCache.IsSharedFile(txnOp.Txn().ID, second))

	statementID := 2
	deleted, err := txn.deleteLoadFiles(ctx, &statementID)
	txn.Lock()
	txn.removeLoadFileProtectionsLocked(deleted)
	txn.Unlock()
	require.NoError(t, err)
	_, err = fs.StatFile(ctx, first)
	require.NoError(t, err)
	_, err = fs.StatFile(ctx, second)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
	require.False(t, txn.engine.cloneTxnCache.IsSharedFile(txnOp.Txn().ID, second))
	require.True(t, txn.engine.cloneTxnCache.IsSharedFile(txnOp.Txn().ID, first))

	deleted, err = txn.deleteLoadFiles(ctx, nil)
	txn.Lock()
	txn.removeLoadFileProtectionsLocked(deleted)
	txn.Unlock()
	require.NoError(t, err)
	_, err = fs.StatFile(ctx, first)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
	require.False(t, txn.engine.cloneTxnCache.IsSharedFile(txnOp.Txn().ID, first))
}

func TestLoadRollbackOwnershipAtPrepare(t *testing.T) {
	for _, failPrepare := range []bool{false, true} {
		t.Run(map[bool]string{false: "prepared", true: "prepare failed"}[failPrepare], func(t *testing.T) {
			ctx := t.Context()
			fs := newCleanFS(t)
			defer fs.Close(ctx)
			op, closeFn := client.NewTestTxnOperator(ctx)
			defer closeFn()
			colexec.NewServer("")
			proc := testutil.NewProc(t)
			txn := &Transaction{
				proc:            proc,
				engine:          &Engine{cloneTxnCache: newCloneTxnCache(), fs: fs},
				op:              op,
				deletedBlocks:   &deletedBlocks{offsets: map[uint64]map[types.Blockid][]int64{}},
				batchSelectList: make(map[*batch.Batch][]int64),
			}
			op.AddWorkspace(txn)
			txn.SetCloneTxn(1)
			stats := mockStatsList(t, 1)
			name := stats[0].ObjectName().String()
			require.NoError(t, writeObjectToFS(ctx, fs, name))
			txn.TrackLoadFiles(name)
			store := catalogCreateTNStoreForTest()
			if failPrepare {
				store.Shards = nil
			}
			txn.appendWorkspaceEntryLocked(Entry{
				typ: INSERT, tableId: 42, fileName: name, tnStore: store,
				bat: cloneObjectStatsBatchForTest(t, proc.Mp(), stats...),
			})
			reqs, err := txn.Commit(ctx)
			if failPrepare {
				require.ErrorContains(t, err, "no reported shard")
			} else {
				require.NoError(t, err)
				require.Len(t, reqs, 1)
			}
			// A failed TN commit rolls back the prepared workspace after unlock.
			// Another LOAD can already have adopted the same name at this point.
			require.NoError(t, txn.Rollback(ctx))
			_, err = fs.StatFile(ctx, name)
			if failPrepare {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
			} else {
				require.NoError(t, err)
			}
			require.False(t, txn.engine.cloneTxnCache.IsSharedFile(op.Txn().ID, name))
		})
	}
}

func TestLoadFileCleanupFailureDoesNotAbortTransactionTeardown(t *testing.T) {
	const cleanupTimeout = 20 * time.Millisecond
	for _, tc := range []struct {
		name           string
		deleteErr      error
		waitForContext bool
	}{
		{name: "delete error", deleteErr: errors.New("delete failed")},
		{name: "blocked delete", waitForContext: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			baseFS := newCleanFS(t)
			defer baseFS.Close(ctx)
			fs := &loadCleanupFileService{
				FileService:    baseFS,
				err:            tc.deleteErr,
				waitForContext: tc.waitForContext,
			}
			txnOp, closeFn := client.NewTestTxnOperator(ctx)
			defer closeFn()
			colexec.NewServer("")
			txn := &Transaction{
				engine:             &Engine{cloneTxnCache: newCloneTxnCache(), fs: fs},
				op:                 txnOp,
				loadCleanupTimeout: cleanupTimeout,
			}
			txnOp.AddWorkspace(txn)
			txn.SetCloneTxn(1)
			name := mockStatsList(t, 1)[0].ObjectName().String()
			txn.TrackLoadFiles(name)
			txnID := txnOp.Txn().ID
			require.True(t, txn.engine.cloneTxnCache.IsSharedFile(txnID, name))

			// Only a blocked Delete should consume the cleanup timeout.
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				err := txn.Rollback(ctx)
				require.True(t, fs.deleteCalled, "rollback returned %v before calling Delete", err)
				if tc.waitForContext {
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.Equal(t, cleanupTimeout, time.Since(start))
				} else {
					require.ErrorIs(t, err, tc.deleteErr)
				}
			})
			require.True(t, txn.removed)
			require.False(t, txn.engine.cloneTxnCache.IsSharedFile(txnID, name))
		})
	}
}

type retryLoadCleanupFileService struct {
	fileservice.FileService
	failures int32
	calls    int32
}

func (f *retryLoadCleanupFileService) Delete(ctx context.Context, names ...string) error {
	f.calls++
	if f.calls <= f.failures {
		return context.DeadlineExceeded
	}
	if err := f.FileService.Delete(ctx, names...); err != nil {
		return err
	}
	return nil
}

func TestLoadFileCleanupRetriesBeforeTransactionTeardown(t *testing.T) {
	ctx := context.Background()
	baseFS := newCleanFS(t)
	fs := &retryLoadCleanupFileService{
		FileService: baseFS,
		failures:    2,
	}
	txnOp, closeFn := client.NewTestTxnOperator(ctx)
	defer closeFn()
	colexec.NewServer("")
	txn := &Transaction{
		engine:             &Engine{cloneTxnCache: newCloneTxnCache(), fs: fs},
		op:                 txnOp,
		loadCleanupTimeout: time.Second,
	}
	txnOp.AddWorkspace(txn)
	txn.SetCloneTxn(1)
	name := mockStatsList(t, 1)[0].ObjectName().String()
	require.NoError(t, baseFS.Write(ctx, fileservice.IOVector{
		FilePath: name,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}},
	}))
	txn.TrackLoadFiles(name)

	require.NoError(t, txn.Rollback(ctx))
	require.True(t, txn.removed)
	_, err := baseFS.StatFile(ctx, name)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))
	require.Equal(t, int32(3), fs.calls)
}

func TestLoadFileCleanupDoesNotHoldTransactionMutex(t *testing.T) {
	ctx := context.Background()
	baseFS := newCleanFS(t)
	fs := &loadCleanupFileService{
		FileService: baseFS,
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	txnOp, closeFn := client.NewTestTxnOperator(ctx)
	defer closeFn()
	txn := &Transaction{
		engine: &Engine{cloneTxnCache: newCloneTxnCache(), fs: fs},
		op:     txnOp,
	}
	txnOp.AddWorkspace(txn)
	txn.SetCloneTxn(1)
	txn.TrackLoadFiles(mockStatsList(t, 1)[0].ObjectName().String())

	done := make(chan error, 1)
	go func() {
		_, err := txn.deleteLoadFiles(ctx, nil)
		done <- err
	}()
	<-fs.entered
	released := false
	defer func() {
		if !released {
			close(fs.release)
		}
	}()
	require.True(t, txn.TryLock(), "file deletion must not hold the transaction mutex")
	txn.Unlock()
	close(fs.release)
	released = true
	require.NoError(t, <-done)
}

func TestCloneTxnIntermediateGCKeepsTxnLocalSharedObjects(t *testing.T) {
	ctx := context.Background()
	fs := newCleanFS(t)

	gcPool, err := ants.NewPool(1)
	require.NoError(t, err)
	defer gcPool.Release()

	txnOp, closeFn := client.NewTestTxnOperator(ctx)
	defer closeFn()

	txn := &Transaction{
		engine: &Engine{
			cloneTxnCache: newCloneTxnCache(),
			gcPool:        gcPool,
			fs:            fs,
		},
		op: txnOp,
	}
	txnOp.AddWorkspace(txn)
	txn.SetCloneTxn(1)

	stats := mockStatsList(t, 2)
	committedSourceName := stats[0].ObjectName().String()
	txnLocalName := stats[1].ObjectName().String()
	require.NoError(t, writeObjectToFS(ctx, fs, committedSourceName))
	require.NoError(t, writeObjectToFS(ctx, fs, txnLocalName))

	txn.engine.cloneTxnCache.AddSharedFile(txn.op.Txn().ID, committedSourceName)
	txn.engine.cloneTxnCache.AddTxnLocalSharedFile(txn.op.Txn().ID, txnLocalName)
	mp := mpool.MustNewZero()
	bat := cloneObjectStatsBatchForTest(t, mp, stats...)
	defer func() {
		bat.Clean(mp)
		require.Zero(t, mp.CurrNB())
	}()
	txn.writes = append(txn.writes, Entry{
		typ:      INSERT,
		fileName: "clone-meta",
		bat:      bat,
	})

	require.NoError(t, txn.GCObjsByIdxRange(0, 0))
	require.True(t, objectExistsInFS(ctx, fs, committedSourceName))
	require.True(t, objectExistsInFS(ctx, fs, txnLocalName))
}

func TestEngineClosePreservesRollbackProtection(t *testing.T) {
	op, release := client.NewTestTxnOperator(context.Background())
	defer release()
	pool, err := ants.NewPool(1)
	require.NoError(t, err)
	e := &Engine{cloneTxnCache: newCloneTxnCache(), gcPool: pool}
	txn := &Transaction{engine: e, op: op}
	txn.SetCloneTxn(1)
	e.cloneTxnCache.AddSharedFile(op.Txn().ID, "committed")

	// A replay rollback can overlap shutdown. A committed source must never
	// reach the delete pool, even after that pool stops accepting work.
	done := make(chan error, 1)
	go func() { done <- gcFiles(txn, cloneGCTxnRollback, "committed") }()
	require.NoError(t, e.Close())
	require.NoError(t, <-done)
	require.NoError(t, gcFiles(txn, cloneGCTxnRollback, "committed"))
}

func TestCloneTxnRollbackGCDeletesTxnLocalSharedObjects(t *testing.T) {
	ctx := context.Background()
	fs := newCleanFS(t)

	gcPool, err := ants.NewPool(1)
	require.NoError(t, err)
	defer gcPool.Release()

	txnOp, closeFn := client.NewTestTxnOperator(ctx)
	defer closeFn()

	txn := &Transaction{
		engine: &Engine{
			cloneTxnCache: newCloneTxnCache(),
			gcPool:        gcPool,
			fs:            fs,
		},
		op: txnOp,
	}
	txnOp.AddWorkspace(txn)
	txn.SetCloneTxn(1)

	stats := mockStatsList(t, 2)
	committedSourceName := stats[0].ObjectName().String()
	txnLocalName := stats[1].ObjectName().String()
	require.NoError(t, writeObjectToFS(ctx, fs, committedSourceName))
	require.NoError(t, writeObjectToFS(ctx, fs, txnLocalName))

	txn.engine.cloneTxnCache.AddSharedFile(txn.op.Txn().ID, committedSourceName)
	txn.engine.cloneTxnCache.AddTxnLocalSharedFile(txn.op.Txn().ID, txnLocalName)
	mp := mpool.MustNewZero()
	bat := cloneObjectStatsBatchForTest(t, mp, stats...)
	defer func() {
		bat.Clean(mp)
		require.Zero(t, mp.CurrNB())
	}()
	txn.writes = append(txn.writes, Entry{
		typ:      INSERT,
		fileName: "clone-meta",
		bat:      bat,
	})

	require.NoError(t, txn.gcObjsByIdxRange(0, 0, cloneGCTxnRollback))
	require.Eventually(t, func() bool {
		return objectExistsInFS(ctx, fs, committedSourceName) &&
			!objectExistsInFS(ctx, fs, txnLocalName)
	}, time.Second, 10*time.Millisecond)
}

func TestCloneTxnCompactionGCDeletesUnreferencedTxnLocalSharedObject(t *testing.T) {
	ctx := context.Background()
	fs := newCleanFS(t)

	gcPool, err := ants.NewPool(1)
	require.NoError(t, err)
	defer gcPool.Release()

	txnOp, closeFn := client.NewTestTxnOperator(ctx)
	defer closeFn()

	txn := &Transaction{
		engine: &Engine{
			cloneTxnCache: newCloneTxnCache(),
			gcPool:        gcPool,
			fs:            fs,
		},
		op: txnOp,
	}
	txnOp.AddWorkspace(txn)
	txn.SetCloneTxn(1)

	stats := mockStatsList(t, 1)
	name := stats[0].ObjectName().String()
	require.NoError(t, writeObjectToFS(ctx, fs, name))
	txn.engine.cloneTxnCache.AddTxnLocalSharedFile(txn.op.Txn().ID, name)

	mp := mpool.MustNewZero()
	bat := cloneObjectStatsBatchForTest(t, mp, stats...)
	txn.writes = append(txn.writes, Entry{
		typ:      INSERT,
		fileName: name,
		bat:      bat,
	})
	txn.writes[0].bat.Clean(mp)
	txn.writes[0].bat = nil
	require.Zero(t, mp.CurrNB())

	txn.unprotectUnreferencedTxnLocalSharedFilesLocked(stats, nil)
	require.False(t, txn.engine.cloneTxnCache.IsTxnLocalSharedFile(txn.op.Txn().ID, name))
	require.NoError(t, txn.GCObjsByStats(stats...))
	require.Eventually(t, func() bool {
		return !objectExistsInFS(ctx, fs, name)
	}, time.Second, 10*time.Millisecond)
}

func TestCloneTxnCompactionGCKeepsLiveTxnLocalSharedObject(t *testing.T) {
	ctx := context.Background()
	fs := newCleanFS(t)

	gcPool, err := ants.NewPool(1)
	require.NoError(t, err)
	defer gcPool.Release()

	txnOp, closeFn := client.NewTestTxnOperator(ctx)
	defer closeFn()

	txn := &Transaction{
		engine: &Engine{
			cloneTxnCache: newCloneTxnCache(),
			gcPool:        gcPool,
			fs:            fs,
		},
		op: txnOp,
	}
	txnOp.AddWorkspace(txn)
	txn.SetCloneTxn(1)

	stats := mockStatsList(t, 1)
	name := stats[0].ObjectName().String()
	require.NoError(t, writeObjectToFS(ctx, fs, name))
	txn.engine.cloneTxnCache.AddTxnLocalSharedFile(txn.op.Txn().ID, name)

	mp := mpool.MustNewZero()
	liveBat := cloneObjectStatsBatchForTest(t, mp, stats...)
	defer func() {
		liveBat.Clean(mp)
		require.Zero(t, mp.CurrNB())
	}()
	txn.writes = append(txn.writes, Entry{
		typ:      INSERT,
		fileName: name,
		bat:      liveBat,
	})

	txn.unprotectUnreferencedTxnLocalSharedFilesLocked(stats, nil)
	require.True(t, txn.engine.cloneTxnCache.IsTxnLocalSharedFile(txn.op.Txn().ID, name))
	require.NoError(t, txn.GCObjsByStats(stats...))
	require.True(t, objectExistsInFS(ctx, fs, name))
}

func TestCloneTxnTablesInVainGCDeletesUnreferencedTxnLocalSharedObject(t *testing.T) {
	ctx := context.Background()
	fs := newCleanFS(t)

	gcPool, err := ants.NewPool(1)
	require.NoError(t, err)
	defer gcPool.Release()

	txnOp, closeFn := client.NewTestTxnOperator(ctx)
	defer closeFn()

	proc := testutil.NewProc(t)
	txn := &Transaction{
		proc: proc,
		engine: &Engine{
			cloneTxnCache: newCloneTxnCache(),
			gcPool:        gcPool,
			fs:            fs,
		},
		op:              txnOp,
		tablesInVain:    map[uint64]int{42: 1},
		deletedBlocks:   &deletedBlocks{offsets: map[uint64]map[types.Blockid][]int64{}},
		batchSelectList: make(map[*batch.Batch][]int64),
	}
	txnOp.AddWorkspace(txn)
	txn.SetCloneTxn(1)

	stats := mockStatsList(t, 1)
	name := stats[0].ObjectName().String()
	require.NoError(t, writeObjectToFS(ctx, fs, name))
	txn.engine.cloneTxnCache.AddTxnLocalSharedFile(txn.op.Txn().ID, name)

	txn.appendWorkspaceEntryLocked(Entry{
		typ:      INSERT,
		tableId:  42,
		fileName: name,
		bat:      cloneObjectStatsBatchForTest(t, proc.Mp(), stats...),
	})

	require.NoError(t, txn.mergeTxnWorkspaceLocked(ctx))
	require.Nil(t, txn.writes[0].bat)
	require.False(t, txn.engine.cloneTxnCache.IsTxnLocalSharedFile(txn.op.Txn().ID, name))
	require.Eventually(t, func() bool {
		return !objectExistsInFS(ctx, fs, name)
	}, time.Second, 10*time.Millisecond)
}

func TestCloneTxnTablesInVainGCKeepsLiveTxnLocalSharedObject(t *testing.T) {
	ctx := context.Background()
	fs := newCleanFS(t)

	gcPool, err := ants.NewPool(1)
	require.NoError(t, err)
	defer gcPool.Release()

	txnOp, closeFn := client.NewTestTxnOperator(ctx)
	defer closeFn()

	proc := testutil.NewProc(t)
	txn := &Transaction{
		proc: proc,
		engine: &Engine{
			cloneTxnCache: newCloneTxnCache(),
			gcPool:        gcPool,
			fs:            fs,
		},
		op:              txnOp,
		tablesInVain:    map[uint64]int{42: 1},
		deletedBlocks:   &deletedBlocks{offsets: map[uint64]map[types.Blockid][]int64{}},
		batchSelectList: make(map[*batch.Batch][]int64),
	}
	txnOp.AddWorkspace(txn)
	txn.SetCloneTxn(1)

	stats := mockStatsList(t, 1)
	name := stats[0].ObjectName().String()
	require.NoError(t, writeObjectToFS(ctx, fs, name))
	txn.engine.cloneTxnCache.AddTxnLocalSharedFile(txn.op.Txn().ID, name)

	liveBat := cloneObjectStatsBatchForTest(t, proc.Mp(), stats...)
	txn.appendWorkspaceEntryLocked(Entry{
		typ:      INSERT,
		tableId:  42,
		fileName: name,
		bat:      cloneObjectStatsBatchForTest(t, proc.Mp(), stats...),
	})
	txn.appendWorkspaceEntryLocked(Entry{
		typ:      INSERT,
		tableId:  43,
		fileName: name,
		bat:      liveBat,
	})

	require.NoError(t, txn.mergeTxnWorkspaceLocked(ctx))
	require.Nil(t, txn.writes[0].bat)
	require.NotNil(t, txn.writes[1].bat)
	require.True(t, txn.engine.cloneTxnCache.IsTxnLocalSharedFile(txn.op.Txn().ID, name))
	require.True(t, objectExistsInFS(ctx, fs, name))

	txn.releaseWorkspaceEntryBatchLocked(1)
}

func TestCloneTxnUnknownCommitReleasesLocalStateWithoutObjectGC(t *testing.T) {
	ctx := context.Background()
	fs := newCleanFS(t)

	gcPool, err := ants.NewPool(1)
	require.NoError(t, err)
	defer gcPool.Release()

	txnOp, closeFn := client.NewTestTxnOperator(ctx)
	defer closeFn()
	colexec.NewServer("")

	proc := testutil.NewProc(t)
	txn := &Transaction{
		proc: proc,
		engine: &Engine{
			cloneTxnCache: newCloneTxnCache(),
			gcPool:        gcPool,
			fs:            fs,
		},
		op:              txnOp,
		tablesInVain:    make(map[uint64]int),
		deletedBlocks:   &deletedBlocks{offsets: map[uint64]map[types.Blockid][]int64{}},
		batchSelectList: make(map[*batch.Batch][]int64),
	}
	txnOp.AddWorkspace(txn)
	txn.SetCloneTxn(1)

	stats := mockStatsList(t, 1)
	name := stats[0].ObjectName().String()
	require.NoError(t, writeObjectToFS(ctx, fs, name))
	txn.engine.cloneTxnCache.AddTxnLocalSharedFile(txn.op.Txn().ID, name)
	txn.appendWorkspaceEntryLocked(Entry{
		typ:      INSERT,
		tableId:  42,
		fileName: name,
		bat:      cloneObjectStatsBatchForTest(t, proc.Mp(), stats...),
	})

	txn.FinalizeCommitWithUnknownResult(ctx)
	require.True(t, txn.removed)
	require.Nil(t, txn.writes[0].bat)
	require.Zero(t, txn.workspaceSize)
	require.False(t, txn.engine.cloneTxnCache.IsTxnLocalSharedFile(txn.op.Txn().ID, name))
	require.True(t, objectExistsInFS(ctx, fs, name))
}

func cloneObjectStatsBatchForTest(
	t *testing.T,
	mp *mpool.MPool,
	statsList ...objectio.ObjectStats,
) *batch.Batch {
	bat := batch.New([]string{catalog.BlockMeta_BlockInfo, catalog.ObjectMeta_ObjectStats})
	bat.SetVector(0, vector.NewVec(types.T_varchar.ToType()))
	bat.SetVector(1, vector.NewVec(types.T_varchar.ToType()))
	for i := range statsList {
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte("block-info"), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], statsList[i].Marshal(), false, mp))
	}
	bat.SetRowCount(len(statsList))
	return bat
}
