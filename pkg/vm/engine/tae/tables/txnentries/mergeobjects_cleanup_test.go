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

package txnentries

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

type transientDeleteFS struct {
	fileservice.FileService
	calls atomic.Int32
}

func (fs *transientDeleteFS) Delete(ctx context.Context, names ...string) error {
	if fs.calls.Add(1) == 1 {
		return moerr.NewInternalErrorNoCtx("injected rollback delete failure")
	}
	return fs.FileService.Delete(ctx, names...)
}

type cleanupTestStore struct {
	txnbase.NoopTxnStore
	names []string
}

func (store *cleanupTestStore) AddRollbackFiles(names ...string) {
	store.names = append(store.names, names...)
}

type cleanupTestTxn struct {
	txnif.AsyncTxn
	store txnif.TxnStore
}

func (txn cleanupTestTxn) GetStore() txnif.TxnStore { return txn.store }

func TestRollbackStagesOwnedOutput(t *testing.T) {
	for _, kind := range []string{"merge", "flush"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			base, err := fileservice.NewMemoryFS("cleanup", fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			t.Cleanup(func() { base.Close(ctx) })
			fs := &transientDeleteFS{FileService: base}
			id := objectio.NewObjectidWithSegmentIDAndNum(objectio.NewSegmentid(), 0)
			stats := objectio.NewObjectStats()
			objectio.SetObjectStatsLocation(stats, objectio.MockLocation(objectio.BuildObjectNameWithObjectID(id)))
			name := stats.ObjectName().String()
			require.NoError(t, fs.Write(ctx, fileservice.IOVector{FilePath: name,
				Entries: []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("x")}}}))
			store := &cleanupTestStore{}
			txn := cleanupTestTxn{store: store}
			rt := &dbutils.Runtime{Fs: fs}
			if kind == "merge" {
				entry := &mergeObjectsEntry{txn: txn, rt: rt,
					createdObjs: []*catalog.ObjectEntry{catalog.MockObjectEntry(nil, stats, false, nil, types.TS{})}}
				require.NoError(t, entry.PrepareRollback())
			} else {
				entry := &flushTableTailEntry{txn: txn, rt: rt, createdMergeFile: name}
				require.NoError(t, entry.PrepareRollback())
			}
			require.Equal(t, []string{name}, store.names)
			require.Zero(t, fs.calls.Load(), "transaction processing must not perform cleanup I/O")
			dbutils.DeleteFiles(fs, store.names...)
			require.Equal(t, int32(2), fs.calls.Load())
			_, err = fs.StatFile(ctx, name)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "stat error: %v", err)
		})
	}
}
