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
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/stretchr/testify/require"
)

// A completed writer must make room for an independent table while an earlier
// writer is still uploading. The store barrier controls the ordering; elapsed
// time is only a guard against a deadlocked admission.
func TestWorkspaceSpillReplenishesCompletedWriters(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	txn, _, base, first := newR32MaterializingFixture(t)
	first.db.accountId = 1
	first.extraInfo = &api.SchemaExtra{}
	t.Cleanup(func() {
		for i := range txn.writes {
			txn.releaseWorkspaceEntryBatchLocked(i)
		}
		txn.writes = nil
	})
	txn.engine.config.writeWorkspaceThreshold = 5 << 20
	txn.engine.config.insertEntryMaxCount = 1
	want := map[string]int64{}
	for i, name := range []string{first.tableName, "refill_peer", "refill_next"} {
		table := first
		if i != 0 {
			table = &txnTable{accountId: 1, tableId: uint64(46 + i), tableName: name,
				db: first.db, eng: txn.engine, tableDef: first.tableDef, extraInfo: &api.SchemaExtra{}}
			table.proc.Store(txn.proc)
			txn.tableOps.addCreateTable(genTableKey(1, name, first.db.databaseId, first.db.databaseName), 0, table)
		}
		value := int64(i + 1)
		bat := newInsertBatchWithRowIDForTest(t, txn.proc, []int64{value})
		payload := vector.NewVec(types.T_int64.ToType(), txn.proc.Mp())
		require.NoError(t, vector.AppendFixed(payload, value*100, false, txn.proc.Mp()))
		bat.Vecs = append(bat.Vecs, payload)
		appendWorkspaceEntryForTest(t, txn, Entry{typ: INSERT, accountId: 1, databaseId: first.db.databaseId,
			tableId: table.tableId, databaseName: first.db.databaseName, tableName: name, bat: bat, attrs: []string{objectio.PhysicalAddr_Attr, "a", "v"}})
		want[name] = value
	}
	fs := &spillRefillFS{FileService: base, first: make(chan struct{}), third: make(chan struct{}), release: make(chan struct{})}
	ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), 1), time.Minute)
	defer cancel()
	// Keep the admission bound independent of the real LocalFS publication.
	admission, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	var release sync.Once
	unblock := func() { release.Do(func() { close(fs.release) }) }
	done := make(chan error, 1)
	joined := false
	defer func() {
		unblock()
		cancel()
		if !joined {
			<-done
		}
	}()
	go func() {
		txn.Lock()
		defer txn.Unlock()
		var count int
		done <- txn.dumpInsertBatchLocked(ctx, fs, -1, &count)
	}()
	select {
	case <-fs.first:
	case <-admission.Done():
		t.Fatal("the first upload did not enter storage")
	}
	select {
	case <-fs.third:
	case <-admission.Done():
		t.Fatal("a completed peer did not admit the next table while the first upload was blocked")
	}
	unblock()
	err := <-done
	joined = true
	require.NoError(t, err)
	got := map[string]int64{}
	for _, entry := range txn.writes {
		stat := objectio.ObjectStats(entry.bat.Vecs[1].GetBytesAt(0))
		reader, err := ioutil.NewObjectReader(base, stat.ObjectLocation())
		require.NoError(t, err)
		func() {
			rows, release, err := reader.LoadColumns(t.Context(), []uint16{0, 1}, nil, 0, txn.proc.Mp())
			require.NoError(t, err)
			defer release()
			value := vector.GetFixedAtNoTypeCheck[int64](rows.Vecs[0], 0)
			require.Equal(t, value*100, vector.GetFixedAtNoTypeCheck[int64](rows.Vecs[1], 0))
			got[entry.tableName] = value
		}()
	}
	require.Equal(t, want, got)
	require.NoError(t, txn.checkWorkspaceAccountingLocked())
}

type spillRefillFS struct {
	fileservice.FileService
	arrivals atomic.Int32
	first    chan struct{}
	third    chan struct{}
	release  chan struct{}
}

func (fs *spillRefillFS) Write(ctx context.Context, vec fileservice.IOVector) error {
	switch fs.arrivals.Add(1) {
	case 1:
		close(fs.first)
		select {
		case <-fs.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	case 3:
		close(fs.third)
	}
	return fs.FileService.Write(ctx, vec)
}
