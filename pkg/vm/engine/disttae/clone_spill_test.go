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
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/panjf2000/ants/v2"
	"github.com/stretchr/testify/require"
)

func TestCloneCommitSpillPublishesOrDiscardsWholeWriterGroup(t *testing.T) {
	for _, entryType := range []int{INSERT, DELETE} {
		name := "INSERT"
		if entryType == DELETE {
			name = "DELETE"
		}
		for _, mode := range []string{"success", "peer failure", "peer failure after persistence", "caller cancellation", "cleanup fails then recovers"} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				txn, _, base, first := newCloneTailFixture(t)
				first.db.accountId = 1
				first.extraInfo = &api.SchemaExtra{}
				second := &txnTable{accountId: 1, tableId: 47, tableName: "clone_peer", db: first.db,
					eng: txn.engine, tableDef: first.tableDef, extraInfo: &api.SchemaExtra{}}
				second.proc.Store(txn.proc)
				txn.tableOps.addCreateTable(genTableKey(1, second.tableName, first.db.databaseId, first.db.databaseName), 0, second)
				txn.writeWorkspaceThreshold = 5 << 20
				txn.engine.config.insertEntryMaxCount = 1
				want := map[string][]int64{first.tableName: {10, 100}, second.tableName: {20, 200}}
				for _, table := range []*txnTable{first, second} {
					func() {
						var bat *batch.Batch
						if entryType == DELETE {
							bat = newDeleteBatchForTest(t, txn.proc, want[table.tableName])
						} else {
							bat = batch.New([]string{objectio.PhysicalAddr_Attr, "a", "v"})
						}
						adopted := false
						defer func() {
							if !adopted {
								bat.Clean(txn.proc.Mp())
							}
						}()
						if entryType == INSERT {
							bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
							bat.Vecs[1] = vector.NewVec(types.T_int64.ToType())
							bat.Vecs[2] = vector.NewVec(types.T_int64.ToType())
							require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.RandomRowid(), false, txn.proc.Mp()))
							require.NoError(t, vector.AppendFixed(bat.Vecs[1], want[table.tableName][0], false, txn.proc.Mp()))
							require.NoError(t, vector.AppendFixed(bat.Vecs[2], want[table.tableName][1], false, txn.proc.Mp()))
							bat.SetRowCount(1)
						}
						txn.appendWorkspaceEntryLocked(Entry{typ: entryType, accountId: 1, databaseId: first.db.databaseId,
							tableId: table.tableId, databaseName: first.db.databaseName, tableName: table.tableName, bat: bat})
						adopted = true
					}()
				}
				before, err := fileservice.SortedList(base.List(t.Context(), ""))
				require.NoError(t, err)
				writeErr := errors.New("injected workspace object write failure")
				fs := &cloneCommitSpillFS{FileService: base, mode: mode, failure: writeErr,
					first: make(chan struct{}), entered: make(chan struct{}, 2), deleteFailed: make(chan struct{}, 1)}
				txn.engine.fs = fs
				pool, err := ants.NewPool(1)
				require.NoError(t, err)
				txn.engine.gcPool = pool
				t.Cleanup(pool.Release)
				t.Cleanup(func() {
					fs.recovered.Store(true)
					txn.engine.waitUnpublishedPendingDrains(time.Second)
				})
				if mode == "cleanup fails then recovers" {
					// A one-writer byte budget admits the peer only after the
					// first writer has released its buffers and handed off files.
					txn.writeWorkspaceThreshold = 1
				}
				ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), 1), 10*time.Second)
				defer cancel()
				finished := make(chan error, 1)
				go func() {
					txn.Lock()
					defer txn.Unlock()
					var count int
					if entryType == INSERT {
						finished <- txn.dumpInsertBatchLocked(ctx, fs, 0, &count, true)
					} else {
						finished <- txn.dumpDeleteBatchLocked(ctx, fs, 0)
					}
				}()
				if mode == "caller cancellation" {
					for range 2 {
						select {
						case <-fs.entered:
						case <-ctx.Done():
							cancel()
							<-finished
							t.Fatal("both writers must enter before cancellation")
						}
					}
					cancel()
				}
				select {
				case err = <-finished:
				case <-ctx.Done():
					// Join before releasing the fixture even on an assertion failure.
					cancel()
					err = <-finished
				}
				if mode != "success" {
					if mode == "caller cancellation" {
						require.ErrorIs(t, err, context.Canceled)
					} else {
						require.ErrorIs(t, err, writeErr)
					}
					if mode == "cleanup fails then recovers" {
						select {
						case <-fs.deleteFailed:
						case <-ctx.Done():
							t.Fatal("unpublished object cleanup never reached storage")
						}
						pending, err := fileservice.SortedList(base.List(t.Context(), ""))
						require.NoError(t, err)
						require.NotEqual(t, before, pending, "failed deletion must leave a durable object to retry")
						fs.recovered.Store(true)
					}
					txn.engine.waitUnpublishedPendingDrains(time.Second)
					after, err := fileservice.SortedList(base.List(t.Context(), ""))
					require.NoError(t, err)
					require.Equal(t, before, after, "unpublished durable objects must be discarded")
					return
				}
				require.NoError(t, err)
				txn.engine.waitUnpublishedPendingDrains(time.Second)
				got := make(map[string][]int64)
				for _, entry := range txn.writes {
					if entry.typ != entryType || entry.fileName == "" {
						continue
					}
					statIndex := 1
					if entryType == DELETE {
						statIndex = 0
					}
					stat := objectio.ObjectStats(entry.bat.Vecs[statIndex].GetBytesAt(0))
					reader, err := ioutil.NewObjectReader(base, stat.ObjectLocation())
					require.NoError(t, err)
					func() {
						rows, release, err := reader.LoadColumns(t.Context(), []uint16{0, 1}, nil, 0, txn.proc.Mp())
						require.NoError(t, err)
						defer release()
						if entryType == DELETE {
							got[entry.tableName] = append([]int64(nil), vector.MustFixedColWithTypeCheck[int64](rows.Vecs[1])...)
							slices.Sort(got[entry.tableName])
						} else {
							got[entry.tableName] = []int64{vector.GetFixedAtNoTypeCheck[int64](rows.Vecs[0], 0), vector.GetFixedAtNoTypeCheck[int64](rows.Vecs[1], 0)}
						}
					}()
				}
				require.Equal(t, want, got)
			})
		}
	}
}

type cloneCommitSpillFS struct {
	fileservice.FileService
	mode         string
	failure      error
	calls        atomic.Int32
	first        chan struct{}
	entered      chan struct{}
	deleteFailed chan struct{}
	recovered    atomic.Bool
}

func (fs *cloneCommitSpillFS) Write(ctx context.Context, vec fileservice.IOVector) error {
	if fs.mode == "success" {
		return fs.FileService.Write(ctx, vec)
	}
	if fs.mode == "caller cancellation" {
		fs.entered <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	if fs.calls.Add(1) == 1 {
		if fs.mode == "peer failure after persistence" || fs.mode == "cleanup fails then recovers" {
			err := fs.FileService.Write(ctx, vec)
			close(fs.first)
			return err
		}
		close(fs.first)
		<-ctx.Done()
		return ctx.Err()
	}
	<-fs.first
	return fs.failure
}

func (fs *cloneCommitSpillFS) Delete(ctx context.Context, names ...string) error {
	if fs.mode == "cleanup fails then recovers" && !fs.recovered.Load() {
		select {
		case fs.deleteFailed <- struct{}{}:
		default:
		}
		return errors.New("injected unpublished object deletion failure")
	}
	return fs.FileService.Delete(ctx, names...)
}
