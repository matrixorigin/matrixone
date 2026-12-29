// Copyright 2021 Matrix Origin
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

package jobs

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/mergesort"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tasks"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

type dropScanProbe struct {
	handle.Object
	scans int
	read  func(context.Context, **batch.BatchWithDeletes) error
}

func (p *dropScanProbe) HybridScan(ctx context.Context, dst **batch.BatchWithDeletes, _ uint16, _ []int, _ *mpool.MPool) error {
	p.scans++
	if p.read != nil {
		return p.read(ctx, dst)
	}
	return context.Canceled
}

func (p *dropScanProbe) Scan(context.Context, **batch.BatchWithDeletes, uint16, []int, *mpool.MPool) error {
	p.scans++
	return context.Canceled
}

type mergeDropEntry interface {
	Lock()
	Unlock()
	DropEntryLocked(txnif.TxnReader) (bool, error)
	PrepareRollback() error
	PrepareCommit() error
	ApplyCommit(string) error
}

func TestMergeObjectsStopOnlyAfterCommittedDrop(t *testing.T) {
	for _, target := range []string{"table", "database"} {
		t.Run(target, func(t *testing.T) {
			db := catalog.NewSystemDBEntry(&catalog.Catalog{})
			tbl := catalog.NewSystemTableEntry(db, 100, catalog.MockSchema(1, 0))
			var entry mergeDropEntry = tbl
			if target == "database" {
				entry = db
			}
			probe := &dropScanProbe{}
			task := &mergeObjectsTask{
				tableEntry:       tbl,
				mergedObjs:       []*catalog.ObjectEntry{nil},
				mergedObjsHandle: []handle.Object{probe},
				tnDataBats:       make([]*batch.BatchWithDeletes, 1),
				nMergedBlk:       []int{1},
				blkCnt:           []int{2},
			}
			scan := func() error {
				_, _, _, err := task.LoadNextBatch(context.Background(), 0, nil)
				return err
			}
			// Exercise real MVCC nodes, including a rolled-back DROP.
			for _, action := range []string{"abort", "commit"} {
				txn := txnbase.NewTxn(nil, nil, []byte(action), types.BuildTS(2, 0), types.TS{})
				entry.Lock()
				_, err := entry.DropEntryLocked(txn)
				entry.Unlock()
				require.NoError(t, err)
				require.ErrorIs(t, scan(), context.Canceled)
				if action == "abort" {
					require.NoError(t, entry.PrepareRollback())
					require.ErrorIs(t, scan(), context.Canceled)
					continue
				}
				require.NoError(t, txn.ToPreparingLocked(types.BuildTS(3, 0)))
				require.NoError(t, entry.PrepareCommit())
				require.ErrorIs(t, scan(), context.Canceled)
				// Hold a scan open across commit. It may finish normally;
				// the next block must not start.
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				entered, resume := make(chan struct{}), make(chan struct{})
				probe.read = func(ctx context.Context, dst **batch.BatchWithDeletes) error {
					close(entered)
					select {
					case <-resume:
						*dst = batch.NewBatchWithDeletesTypes([]types.Type{types.T_int32.ToType()}, nil)
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				task.attrs = []string{"id"}
				task.idxs = []int{0}
				task.blkCnt[0] = 3
				done := make(chan error, 1)
				go func() {
					_, _, release, err := task.LoadNextBatch(ctx, 0, nil)
					if release != nil {
						release()
					}
					done <- err
				}()
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				require.NoError(t, entry.ApplyCommit(txn.GetID()))
				require.NoError(t, txn.ToCommittedLocked())
				close(resume)
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				require.Nil(t, task.tnDataBats[0])
				probe.read = nil
			}
			require.Equal(t, 5, probe.scans)
			require.False(t, tbl.IsActive())
			for _, tombstone := range []bool{false, true} {
				task.isTombstone = tombstone
				err := scan()
				require.Equal(t, 5, probe.scans, "committed DROP must stop further scans")
				require.ErrorIs(t, err, mergesort.ErrMergeTargetDropped)
				require.NotErrorIs(t, err, mergesort.ErrNoMoreBlocks)
				require.Equal(t, 2, task.nMergedBlk[0])
			}
		})
	}
}

type dropCleanupFS struct {
	fileservice.FileService
	deleted []string
}

func (fs *dropCleanupFS) Delete(_ context.Context, paths ...string) error {
	fs.deleted = append(fs.deleted, paths...)
	return nil
}

type dropCleanupScheduler struct{ tasks.TaskScheduler }

func (*dropCleanupScheduler) ScheduleScopedFn(_ *tasks.Context, _ tasks.TaskType, _ *model.ID, fn func() error) (tasks.Task, error) {
	return nil, fn()
}

func TestMergeObjectsDropCleansOutputs(t *testing.T) {
	for _, phase := range []string{"scan", "handoff"} {
		t.Run(phase, func(t *testing.T) {
			db := catalog.NewSystemDBEntry(&catalog.Catalog{})
			schema := catalog.MockSchema(1, 0)
			tbl := catalog.NewSystemTableEntry(db, 100, schema)
			obj := catalog.NewStandaloneObject(tbl, types.SystemDBTS, false)
			fs := &dropCleanupFS{}
			task := &mergeObjectsTask{
				createAt: time.Now(), schema: schema, tableEntry: tbl,
				txn:        txnbase.NewTxn(nil, nil, []byte("merge"), types.BuildTS(2, 0), types.TS{}),
				rt:         &dbutils.Runtime{Fs: fs, Scheduler: &dropCleanupScheduler{}, BigDeleteHinter: dbutils.NewBDRecordService()},
				mergedObjs: []*catalog.ObjectEntry{obj}, mergedBlkCnt: []int{0},
				nMergedBlk: []int{1}, blkCnt: []int{2},
			}
			task.BaseTask = tasks.NewBaseTask(task, tasks.DataCompactionTask, tasks.WaitableCtx)
			outputID := objectio.NewObjectid()
			output := objectio.NewObjectStatsWithObjectID(&outputID, false, true, false)
			task.GetCommitEntry().CreatedObjs = [][]byte{output[:]}
			transfer := &mergesort.TransferTable{BlockActive: []bool{true}}
			if phase == "handoff" {
				// No further scans: only the pre-handoff guard can stop this
				// task and release the mapping left by the completed write.
				task.nMergedBlk[0] = task.blkCnt[0]
				task.SetTransferTable(transfer)
			}
			db.GetLatestCommittedNodeLocked().DeletedAt = types.BuildTS(3, 0)
			require.ErrorIs(t, task.Execute(context.Background()), mergesort.ErrMergeTargetDropped)
			require.Equal(t, []string{output.ObjectName().String()}, fs.deleted)
			require.Nil(t, task.transferTable)
			if phase == "handoff" {
				require.Nil(t, transfer.BlockActive)
			}
		})
	}
}
