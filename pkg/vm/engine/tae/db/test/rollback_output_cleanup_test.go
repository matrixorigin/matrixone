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
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables/jobs"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/testutils/config"
	"github.com/stretchr/testify/require"
)

type blockingRollbackDeleteFS struct {
	fileservice.FileService
	target  atomic.Value
	started chan struct{}
	release chan struct{}
	once    sync.Once
	calls   atomic.Int32
}

func (fs *blockingRollbackDeleteFS) Delete(ctx context.Context, names ...string) error {
	target, _ := fs.target.Load().(string)
	if len(names) == 1 && target != "" && names[0] == target {
		fs.calls.Add(1)
		fs.once.Do(func() { close(fs.started) })
		select {
		case <-fs.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return fs.FileService.Delete(ctx, names...)
}

func TestMergeRollbackCleanupDoesNotBlockTransactions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	dir := t.TempDir()
	baseFS := objectio.TmpNewFileservice(ctx, filepath.Join(dir, "data"))
	defer baseFS.Close(context.Background())
	fs := &blockingRollbackDeleteFS{FileService: baseFS, started: make(chan struct{}), release: make(chan struct{})}
	opts := config.WithLongScanAndCKPOpts(nil)
	opts.Fs = fs
	tae := testutil.NewTestEngineWithDir(ctx, dir, t, opts)
	defer tae.Close()
	release := sync.OnceFunc(func() { close(fs.release) })
	defer release()

	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	bat := catalog.MockBatch(schema, 10)
	defer bat.Close()
	tae.CreateRelAndAppend(bat, true)
	tae.CompactBlocks(true)

	txn, rel := tae.GetRelation()
	obj := testutil.GetOneBlockMeta(rel)
	task, err := jobs.NewMergeObjectsTask(nil, txn, []*catalog.ObjectEntry{obj}, tae.Runtime, 0, false)
	require.NoError(t, err)
	require.NoError(t, task.OnExec(ctx))
	stats := objectio.ObjectStats(task.GetCommitEntry().CreatedObjs[0])
	output := stats.ObjectName().String()
	fs.target.Store(output)
	start := txn.GetStartTS()
	tae.Runtime.BigDeleteHinter.RecordBigDel([]uint64{rel.ID()}, start.Next())

	commitCtx, cancelCommit := context.WithCancel(ctx)
	defer cancelCommit()
	commitDone := make(chan error, 1)
	go func() { commitDone <- txn.Commit(commitCtx) }()
	select {
	case <-fs.started:
	case <-ctx.Done():
		t.Fatal("rollback did not reach output cleanup")
	}
	cancelCommit()

	otherDone := make(chan error, 1)
	go func() {
		other, err := tae.StartTxn(nil)
		if err == nil {
			_, err = other.CreateDatabase("unrelated", "", "")
		}
		if err == nil {
			err = other.Commit(ctx)
		}
		otherDone <- err
	}()
	select {
	case err := <-otherDone:
		require.NoError(t, err, "unrelated commit must not wait for output deletion")
	case <-ctx.Done():
		t.Fatal("unrelated commit blocked behind output cleanup")
	}
	release()
	select {
	case err := <-commitDone:
		require.Error(t, err, "the original merge conflict must be preserved")
	case <-ctx.Done():
		t.Fatal("merge commit did not return after cleanup")
	}
	require.Equal(t, int32(1), fs.calls.Load())
	_, err = fs.StatFile(ctx, output)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
	tae.CheckRowsByScan(10, true)
}

type failedFlushFS struct {
	fileservice.FileService
	snapshot string
	armed    atomic.Bool
	written  chan struct{}
	deleting chan struct{}
	release  chan struct{}
	writeOne sync.Once
	delOne   sync.Once
}

func (fs *failedFlushFS) Write(ctx context.Context, vec fileservice.IOVector) error {
	if !fs.armed.Load() {
		return fs.FileService.Write(ctx, vec)
	}
	if vec.FilePath == fs.snapshot {
		err := fs.FileService.Write(ctx, vec)
		if err == nil {
			fs.writeOne.Do(func() { close(fs.written) })
		}
		return err
	}
	select {
	case <-fs.written:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := fs.FileService.Write(ctx, vec); err != nil {
		return err
	}
	return moerr.NewInternalErrorNoCtx("injected flush output failure")
}

func (fs *failedFlushFS) Delete(ctx context.Context, names ...string) error {
	if len(names) == 1 && names[0] == fs.snapshot {
		fs.delOne.Do(func() { close(fs.deleting) })
		select {
		case <-fs.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return fs.FileService.Delete(ctx, names...)
}

func TestFailedFlushRetainsSnapshotScopeUntilCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	dir := t.TempDir()
	baseFS := objectio.TmpNewFileservice(ctx, filepath.Join(dir, "data"))
	defer baseFS.Close(context.Background())
	fs := &failedFlushFS{FileService: baseFS, written: make(chan struct{}), deleting: make(chan struct{}), release: make(chan struct{})}
	opts := config.WithLongScanAndCKPOpts(nil)
	opts.Fs = fs
	tae := testutil.NewTestEngineWithDir(ctx, dir, t, opts)
	defer tae.Close()
	release := sync.OnceFunc(func() { close(fs.release) })
	defer release()

	schema := catalog.MockSchemaAll(1, 0)
	schema.Extra.BlockMaxRows = 20
	schema.Extra.ObjectMaxBlocks = 5
	tae.BindSchema(schema)
	batch := catalog.MockBatch(schema, 20)
	defer batch.Close()
	batches := batch.Split(2)
	tae.CreateRelAndAppend(batches[0], true)
	oldTxn, oldRel := tae.GetRelation()
	oldMeta := testutil.GetAllAppendableMetas(oldRel, false)
	require.Len(t, oldMeta, 1)
	oldName := objectio.BuildObjectName(oldMeta[0].ID().Segment(), 0).String()
	tae.CompactBlocks(false)
	_, err := fs.StatFile(ctx, oldName)
	require.NoError(t, err)

	delTxn, delRel := tae.GetRelation()
	require.NoError(t, delRel.DeleteByFilter(ctx, handle.NewEQFilter(batches[0].Vecs[0].Get(0))))
	require.NoError(t, delTxn.Commit(ctx))
	tae.DoAppend(batches[1])
	visibleTxn, visibleRel := tae.GetRelation()
	metas := testutil.GetAllAppendableMetas(visibleRel, false)
	require.Len(t, metas, 1)
	fs.snapshot = objectio.BuildObjectName(metas[0].ID().Segment(), 0).String()
	fs.armed.Store(true)
	scopes := []common.ID{*metas[0].AsCommonID()}
	factory := jobs.FlushTableTailTaskFactory(metas, nil, tae.Runtime)
	task, err := tae.Runtime.Scheduler.ScheduleMultiScopedTxnTask(tasks.WaitableCtx, tasks.FlushTableTailTask, scopes, factory)
	require.NoError(t, err)
	select {
	case <-fs.deleting:
	case <-ctx.Done():
		t.Fatal("failed flush did not reach snapshot cleanup")
	}
	require.Error(t, tae.Runtime.Scheduler.CheckAsyncScopes(scopes), "the writer scope must remain held during cleanup")
	testutil.CheckAllColRowsByScan(t, oldRel, 10, true)
	testutil.CheckAllColRowsByScan(t, visibleRel, 19, true)
	_, err = fs.StatFile(ctx, oldName)
	require.NoError(t, err, "an earlier committed snapshot must remain")

	fs.armed.Store(false)
	release()
	require.ErrorContains(t, task.WaitDone(ctx), "injected flush output failure")
	_, err = fs.StatFile(ctx, fs.snapshot)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
	require.Eventually(t, func() bool { return tae.Runtime.Scheduler.CheckAsyncScopes(scopes) == nil }, 5*time.Second, time.Millisecond)
	retry, err := tae.Runtime.Scheduler.ScheduleMultiScopedTxnTask(tasks.WaitableCtx, tasks.FlushTableTailTask, scopes, factory)
	require.NoError(t, err)
	require.NoError(t, retry.WaitDone(ctx))
	_, err = fs.StatFile(ctx, fs.snapshot)
	require.NoError(t, err, "retry must publish its snapshot")
	_, err = fs.StatFile(ctx, oldName)
	require.NoError(t, err)
	testutil.CheckAllColRowsByScan(t, oldRel, 10, true)
	require.NoError(t, oldTxn.Commit(ctx))
	require.NoError(t, visibleTxn.Commit(ctx))
	tae.CheckRowsByScan(19, true)
}

type panicAfterFlush struct {
	tasks.Task
	onFlushed func()
}

func (task *panicAfterFlush) OnExec(ctx context.Context) error {
	if err := task.Task.OnExec(ctx); err != nil {
		return err
	}
	task.onFlushed()
	panic("panic after flush entry registration")
}

func TestScheduledFlushPanicRollsBackRegisteredFiles(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	schema := catalog.MockSchemaAll(1, 0)
	tae.BindSchema(schema)
	batch := catalog.MockBatch(schema, 3)
	defer batch.Close()
	tae.CreateRelAndAppend(batch, true)
	reader, rel := tae.GetRelation()
	metas := testutil.GetAllAppendableMetas(rel, false)
	require.Len(t, metas, 1)
	snapshot := objectio.BuildObjectName(metas[0].ID().Segment(), 0).String()
	var merged string
	factory := func(taskCtx *tasks.Context, txn txnif.AsyncTxn) (tasks.Task, error) {
		flush, err := jobs.NewFlushTableTailTask(taskCtx, txn, metas, nil, tae.Runtime)
		if err != nil {
			return nil, err
		}
		return &panicAfterFlush{Task: flush, onFlushed: func() {
			merged = flush.GetCreatedObjects().GetMeta().(*catalog.ObjectEntry).GetObjectStats().ObjectName().String()
		}}, nil
	}
	task := db.NewScheduledTxnTask(tasks.WaitableCtx, tae.DB, tasks.FlushTableTailTask, nil, factory)
	require.PanicsWithValue(t, "panic after flush entry registration", func() { _ = task.Execute(ctx) })
	require.NotEmpty(t, merged)
	for _, name := range []string{snapshot, merged} {
		_, err := tae.Runtime.Fs.StatFile(ctx, name)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%s: %v", name, err)
	}
	testutil.CheckAllColRowsByScan(t, rel, 3, true)
	require.NoError(t, reader.Commit(ctx))
}

func TestPartialRollbackCleansFilesWhenTransactionCommits(t *testing.T) {
	ctx := context.Background()
	tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
	defer tae.Close()
	txn, err := tae.StartTxn(nil)
	require.NoError(t, err)
	_, err = txn.CreateDatabase("kept", "", "")
	require.NoError(t, err)
	name := objectio.MockObjectName().String()
	require.NoError(t, tae.Runtime.Fs.Write(ctx, fileservice.IOVector{FilePath: name,
		Entries: []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}}}))
	// Freeze can roll back an entry while the rest of the transaction commits.
	txn.SetFreezeFn(func(txn txnif.AsyncTxn) error {
		txn.GetStore().AddRollbackFiles(name)
		return txn.GetStore().Freeze(ctx)
	})
	require.NoError(t, txn.Commit(ctx))
	_, err = tae.Runtime.Fs.StatFile(ctx, name)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
	check, err := tae.StartTxn(nil)
	require.NoError(t, err)
	_, err = check.GetDatabase("kept")
	require.NoError(t, err)
	require.NoError(t, check.Commit(ctx))
}

type rollbackBarrierEntry struct {
	started chan struct{}
	release chan struct{}
}

func (*rollbackBarrierEntry) PrepareCommit() error { return nil }
func (entry *rollbackBarrierEntry) PrepareRollback() error {
	close(entry.started)
	<-entry.release
	return nil
}
func (*rollbackBarrierEntry) ApplyCommit(string) error                 { return nil }
func (*rollbackBarrierEntry) ApplyRollback() error                     { return nil }
func (*rollbackBarrierEntry) MakeCommand(uint32) (txnif.TxnCmd, error) { return nil, nil }

func TestMergeRollbackRetiresTransferBeforeSourceIsReusable(t *testing.T) {
	for _, failedCommit := range []bool{false, true} {
		name := "rollback"
		if failedCommit {
			name = "failed_commit"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			tae := testutil.NewTestEngine(ctx, ModuleName, t, config.WithLongScanAndCKPOpts(nil))
			defer tae.Close()
			schema := catalog.MockSchemaAll(1, 0)
			schema.Extra.BlockMaxRows = 20
			schema.Extra.ObjectMaxBlocks = 5
			tae.BindSchema(schema)
			batch := catalog.MockBatch(schema, 10)
			defer batch.Close()
			tae.CreateRelAndAppend(batch, true)
			tae.CompactBlocks(false)

			txn, rel := tae.GetRelation()
			source := testutil.GetOneBlockMeta(rel)
			table := rel.GetMeta().(*catalog.TableEntry)
			barrier := &rollbackBarrierEntry{started: make(chan struct{}), release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(barrier.release) })
			defer release()
			require.NoError(t, txn.LogTxnEntry(table.GetDB().ID, table.ID, barrier, nil, nil))
			merge, err := jobs.NewMergeObjectsTask(nil, txn, []*catalog.ObjectEntry{source}, tae.Runtime, 0, false)
			require.NoError(t, err)
			require.NoError(t, merge.OnExec(ctx))
			pageID := *source.AsCommonID()
			pageID.SetBlockOffset(0)
			page, err := tae.Runtime.TransferTable.Pin(pageID)
			require.NoError(t, err)
			page.Close()

			rolledBack := make(chan error, 1)
			if failedCommit {
				start := txn.GetStartTS()
				tae.Runtime.BigDeleteHinter.RecordBigDel([]uint64{rel.ID()}, start.Next())
				go func() { rolledBack <- txn.Commit(ctx) }()
			} else {
				go func() { rolledBack <- txn.Rollback(ctx) }()
			}
			select {
			case <-barrier.started:
			case <-ctx.Done():
				t.Fatal("rollback did not reach its catalog boundary")
			}
			_, err = tae.Runtime.TransferTable.Pin(pageID)
			require.Error(t, err, "old transfer state must be removed before the source is released")
			contender, contenderRel := tae.GetRelation()
			err = contenderRel.SoftDeleteObject(source.ID(), false)
			require.Error(t, err, "the source must remain claimed until rollback continues")
			require.NoError(t, contender.Rollback(ctx))
			release()
			select {
			case err := <-rolledBack:
				if failedCommit {
					require.Error(t, err)
					tae.Runtime.BigDeleteHinter.DeleteBigDel(rel.ID())
				} else {
					require.NoError(t, err)
				}
			case <-ctx.Done():
				t.Fatal("rollback did not finish")
			}

			retryTxn, retryRel := tae.GetRelation()
			retrySource := testutil.GetOneBlockMeta(retryRel)
			retry, err := jobs.NewMergeObjectsTask(nil, retryTxn, []*catalog.ObjectEntry{retrySource}, tae.Runtime, 0, false)
			require.NoError(t, err)
			require.NoError(t, retry.OnExec(ctx))
			page, err = tae.Runtime.TransferTable.Pin(pageID)
			require.NoError(t, err, "retry must install its own transfer page")
			page.Close()
			require.NoError(t, retryTxn.Commit(ctx))
			tae.CheckRowsByScan(10, true)
		})
	}
}
