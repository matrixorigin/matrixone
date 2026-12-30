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

package catalog

import (
	"context"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

func TestReplayTablesAreLoadedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const databases, tablesOfDatabase = 10, 200
		var mu sync.Mutex
		loads := make(map[uint64]int)
		running, most := 0, 0
		replay := &replayTables{ctx: t.Context(), tables: make(map[uint64]*replayedTable)}
		replay.load = func(_ context.Context, db *DBEntry, _ string, id uint64) (*TableEntry, error) {
			mu.Lock()
			loads[id]++
			running++
			most = max(most, running)
			mu.Unlock()
			time.Sleep(time.Millisecond)
			mu.Lock()
			running--
			mu.Unlock()
			if id%7 == 0 {
				return nil, moerr.GetOkExpectedEOB()
			}
			return &TableEntry{ID: id, db: db}, nil
		}
		dbs := make([]*DBEntry, 0, databases)
		for i := range uint64(databases) {
			dbs = append(dbs, &DBEntry{ID: 100 + i, DBNode: &DBNode{}})
		}
		order := rand.Perm(databases * tablesOfDatabase)
		dbOf := func(id int) *DBEntry { return dbs[id%databases] }

		// The log is read ahead, and applied in the same order. It has some tables
		// several times.
		go func() {
			for i, id := range order {
				replay.prefetch(dbOf(id), uint64(id))
				replay.prefetch(dbOf(order[i/2]), uint64(order[i/2]))
			}
		}()
		for _, id := range order {
			table := replay.get(dbOf(id), "", uint64(id))
			if id%7 == 0 {
				require.True(t, moerr.IsMoErrCode(table.err, moerr.OkExpectedEOB))
				continue
			}
			require.NoError(t, table.err)
			require.Equal(t, uint64(id), table.entry.ID)
			require.Same(t, dbOf(id), table.entry.db)
		}
		synctest.Wait()
		require.Len(t, loads, len(order))
		for id, n := range loads {
			require.Equal(t, 1, n, id)
		}
		// Applying the log also loads a table.
		require.LessOrEqual(t, most, replayTableLoads+1)
		require.Zero(t, replay.workers)
		require.Empty(t, replay.ranges)
		require.Empty(t, replay.pending)

		// Workers start again for a table that comes later.
		replay.prefetch(dbs[0], 1<<20)
		require.NoError(t, replay.get(dbs[0], "", 1<<20).err)
		synctest.Wait()
		require.Equal(t, 1, loads[1<<20])
		require.Zero(t, replay.workers)
	})
}

// Tables of a range are next to each other in the system tables.
func TestReplayRangesAreSorted(t *testing.T) {
	replay := &replayTables{}
	dbs := make([]*DBEntry, 0, 20)
	for i := range uint64(20) {
		db := &DBEntry{ID: 100 - i, DBNode: &DBNode{}}
		db.acInfo.TenantID = uint32(i % 3)
		dbs = append(dbs, db)
	}
	for _, id := range rand.Perm(1000) {
		replay.pending = append(replay.pending, &replayedTable{db: dbs[id%len(dbs)], id: uint64(id)})
	}
	var all []*replayedTable
	for replay.workers = 1; ; {
		tables := replay.nextRange()
		if tables == nil {
			break
		}
		require.LessOrEqual(t, len(tables), 1000/(4*replayTableLoads)+1)
		all = append(all, tables...)
	}
	require.Len(t, all, 1000)
	require.Zero(t, replay.workers)
	for i, b := range all[1:] {
		a := all[i]
		require.LessOrEqual(t, a.db.GetTenantID(), b.db.GetTenantID())
		if a.db.GetTenantID() == b.db.GetTenantID() {
			require.LessOrEqual(t, a.db.ID, b.db.ID)
			if a.db == b.db {
				require.Less(t, a.id, b.id)
			}
		}
	}
}
