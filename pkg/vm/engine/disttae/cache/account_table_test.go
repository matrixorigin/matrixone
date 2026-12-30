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

package cache

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

// hookedTables calls before and after around each table load.
type hookedTables struct {
	*accountModel
	before, after func() error
}

func (h hookedTables) LoadTable(ctx context.Context, account uint32, name TableName, at timestamp.Timestamp) (*TableItem, Columns, timestamp.Timestamp, error) {
	if h.before != nil {
		if err := h.before(); err != nil {
			return nil, nil, at, err
		}
	}
	item, cols, read, err := h.accountModel.LoadTable(ctx, account, name, at)
	if h.after != nil && err == nil {
		err = h.after()
	}
	return item, cols, read, err
}

func newPartialAccount(t *testing.T) (*accountModel, AccountPin, TableName) {
	m := newAccountModel(t, 0)
	m.partial = func(uint32) bool { return true }
	m.createDatabase(1, 1, modelDatabaseID(1), "db")
	m.createTable(1, 1, modelDatabaseID(1), "db", 100, "t", 0)
	m.applied.Store(1)
	pin, err := m.lazy.AcquireAccount(t.Context(), 1)
	require.NoError(t, err)
	require.True(t, pin.Partial())
	require.Nil(t, m.lazy.GetTableByName(1, modelDatabaseID(1), "t"))
	return m, pin, TableName{DatabaseID: modelDatabaseID(1), Database: "db", Table: "t"}
}

func TestCatalogMissAfterConcurrentGC(t *testing.T) {
	m := newAccountModel(t, 0)
	db := modelDatabaseID(1)
	m.createDatabase(1, 1, db, "db")
	m.createTable(2, 1, db, "db", 100, "t", 0)
	m.applied.Store(2)
	cc := m.lazy
	pin, err := cc.AcquireAccount(t.Context(), 1)
	require.NoError(t, err)
	defer pin.Release()
	m.dropTable(4, 1, "db", "t")
	m.applied.Store(4)

	at := physical(3)
	name := TableName{DatabaseID: db, Database: "db", Table: "t"}
	complete, err := cc.EnsureTable(t.Context(), pin, name, at)
	require.NoError(t, err)
	require.True(t, complete)
	byID, err := cc.EnsureTableID(t.Context(), pin, 100, at)
	require.NoError(t, err)
	require.True(t, byID)
	require.NotNil(t, cc.GetTableByIdAndTime(1, db, 100, at))

	// Force GC between the completeness check and the actual lookup.
	cc.GC(physical(5))
	item := TableItem{AccountId: 1, DatabaseId: db, Name: "t", Ts: at}
	found, err := cc.GetTableWithSchema(t.Context(), &item)
	require.NoError(t, err)
	require.False(t, found)
	require.Nil(t, cc.GetTableByIdAndTime(1, db, 100, at))
	require.False(t, cc.CanConfirmTableMiss(pin, at, complete))
	require.False(t, cc.CanConfirmTableMiss(pin, at, byID))
	require.True(t, cc.CanConfirmTableMiss(pin, physical(6), true))
	require.False(t, cc.CanConfirmTableMiss(pin, physical(6), false))
}

func TestTableChangesWhileItLoads(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(m *accountModel)
		id     uint64 // 0 if the table no longer exists
	}{
		{"drop", func(m *accountModel) { m.dropTable(2, 1, "db", "t") }, 0},
		{"truncate", func(m *accountModel) {
			m.dropTable(2, 1, "db", "t")
			m.createTable(2, 1, modelDatabaseID(1), "db", 101, "t", 0)
		}, 101},
		{"other table", func(m *accountModel) { m.createTable(2, 1, modelDatabaseID(1), "db", 102, "u", 0) }, 100},
	} {
		t.Run(test.name, func(t *testing.T) {
			m, pin, name := newPartialAccount(t)
			defer pin.Release()
			changed := false
			m.lazy.accounts.tables = hookedTables{accountModel: m, after: func() error {
				if !changed {
					changed = true
					test.change(m)
					m.applied.Store(2)
				}
				return nil
			}}
			complete, err := m.lazy.EnsureTable(t.Context(), pin, name, physical(2))
			require.NoError(t, err)
			require.True(t, complete)
			item := m.lazy.GetTableByName(1, name.DatabaseID, "t")
			if test.id == 0 {
				require.Nil(t, item)
			} else {
				require.Equal(t, test.id, item.Id)
			}
			// Only the table that changed is read again, or is known from logtail.
			if test.name == "drop" {
				require.EqualValues(t, 2, m.tableLoads.Load())
			} else {
				require.EqualValues(t, 1, m.tableLoads.Load())
			}
			// The version before the change was not cached.
			if test.name != "other table" {
				complete, err = m.lazy.EnsureTable(t.Context(), pin, name, physical(1))
				require.NoError(t, err)
				require.False(t, complete, "the old snapshot must be read from storage")
			}
		})
	}
}

func TestTableLoadIsShared(t *testing.T) {
	before := testutil.ToFloat64(tableLoadOK)
	m, pin, name := newPartialAccount(t)
	defer pin.Release()
	entered, proceed := make(chan struct{}, 2), make(chan struct{})
	m.lazy.accounts.tables = hookedTables{accountModel: m, before: func() error {
		entered <- struct{}{}
		<-proceed
		return nil
	}}
	results := make(chan error, 2)
	ensure := func() {
		complete, err := m.lazy.EnsureTable(t.Context(), pin, name, physical(1))
		if err == nil && !complete {
			err = errors.New("not complete")
		}
		results <- err
	}
	go ensure()
	<-entered
	go ensure()

	// A caller that waits for the load of another one can give up.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := m.lazy.EnsureTable(ctx, pin, name, physical(1))
	require.ErrorIs(t, err, context.Canceled)

	close(proceed)
	require.NoError(t, <-results)
	require.NoError(t, <-results)
	require.EqualValues(t, 1, m.tableLoads.Load())
	require.Equal(t, before+1, testutil.ToFloat64(tableLoadOK))
	require.Empty(t, pin.state.tableLoads)
}

func TestTableMissIsSharedOnlyWithCurrentWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, pin, name := newPartialAccount(t)
		defer pin.Release()
		// The table was dropped before it was ever loaded.
		m.dropTable(2, 1, name.Database, name.Table)
		m.applied.Store(2)
		proceed := make(chan struct{})
		m.lazy.accounts.tables = hookedTables{accountModel: m, before: func() error {
			<-proceed
			return nil
		}}
		lookup := func(ts int64) <-chan bool {
			result := make(chan bool, 1)
			go func() {
				complete, err := m.lazy.EnsureTable(t.Context(), pin, name, physical(ts))
				if err != nil {
					t.Error(err)
				}
				result <- complete
			}()
			return result
		}
		first := lookup(2)
		synctest.Wait()
		current, historical := lookup(2), lookup(1)
		synctest.Wait()
		close(proceed)
		require.True(t, <-first)
		require.True(t, <-current)
		require.False(t, <-historical, "the earlier snapshot must fall back to storage")
		require.EqualValues(t, 1, m.tableLoads.Load())

		require.True(t, <-lookup(2))
		require.EqualValues(t, 2, m.tableLoads.Load(), "a miss must not outlive the load")
	})
}

func TestTableLoadFailure(t *testing.T) {
	before := testutil.ToFloat64(tableLoadError)
	m, pin, name := newPartialAccount(t)
	defer pin.Release()
	broken := errors.New("broken")
	m.lazy.accounts.tables = hookedTables{accountModel: m, before: func() error { return broken }}
	_, err := m.lazy.EnsureTable(t.Context(), pin, name, physical(1))
	require.ErrorIs(t, err, broken)
	require.Equal(t, before+1, testutil.ToFloat64(tableLoadError))
	require.Empty(t, pin.state.tableLoads)
	m.lazy.accounts.tables = m
	complete, err := m.lazy.EnsureTable(t.Context(), pin, name, physical(1))
	require.NoError(t, err)
	require.True(t, complete)
	require.NotNil(t, m.lazy.GetTableByName(1, name.DatabaseID, "t"))
}

// A table is looked up by ID at a snapshot at which it had another name, and its
// current name belonged to another table. Knowing that name is not enough.
func TestTableIDBeforeRename(t *testing.T) {
	m, pin, name := newPartialAccount(t)
	defer pin.Release()
	ctx, db := t.Context(), modelDatabaseID(1)
	m.createTable(2, 1, db, "db", 200, "u", 0)
	m.applied.Store(2)
	// Only u is in the cache. Then t takes over its name.
	complete, err := m.lazy.EnsureTableID(ctx, pin, 200, physical(2))
	require.NoError(t, err)
	require.True(t, complete)
	m.dropTable(3, 1, "db", "u")
	m.dropTable(4, 1, "db", "t")
	m.createTable(4, 1, db, "db", 100, "u", 1)
	m.applied.Store(4)

	require.NotNil(t, m.whole.GetTableByIdAndTime(1, 0, 100, physical(2)))
	for _, ts := range []int64{2, 3} {
		known, complete := m.lazy.tableKnown(1, TableName{DatabaseID: db, Database: "db", Table: "u"}, physical(ts))
		require.True(t, known && complete, "the name is known at %d", ts)
		complete, err = m.lazy.EnsureTableID(ctx, pin, 100, physical(ts))
		require.NoError(t, err)
		require.False(t, complete, "table 100 was named %s at %d, which the cache does not know", name.Table, ts)
	}
	complete, err = m.lazy.EnsureTableID(ctx, pin, 100, physical(4))
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, "u", m.lazy.GetTableByIdAndTime(1, 0, 100, physical(4)).Name)
}

// Changes before the account was loaded are not known one by one, whether or not
// the change filter has seen a later one.
func TestUnknownTableIsNewerThanSnapshotsBeforeTheAccount(t *testing.T) {
	m, pin, name := newPartialAccount(t)
	defer pin.Release()
	pin.state.start = physical(10)
	query := func(ts int64) bool {
		return m.lazy.HasNewerVersion(&TableChangeQuery{AccountId: 1, DatabaseId: name.DatabaseID, Name: "t", TableId: 100, Ts: physical(ts)})
	}
	set := func(ts int64) {
		m.lazy.tableChange.Lock()
		m.lazy.accounts.changed[tableChangeBucket(1)] = physical(ts)
		m.lazy.tableChange.Unlock()
	}
	for _, test := range []struct{ changed, floor int64 }{{0, 10}, {5, 10}, {10, 10}, {20, 20}} {
		set(test.changed)
		require.True(t, query(test.floor-1), "last change at %d", test.changed)
		require.False(t, query(test.floor), "last change at %d", test.changed)
	}
}

// A dependency on all tables of an account sees changes of tables that are not
// in the cache. A dependency on a database does not.
func TestAccountDependencySeesUnknownTables(t *testing.T) {
	m, pin, name := newPartialAccount(t)
	defer pin.Release()
	newer := func(cc *CatalogCache, db uint64, ts int64) bool {
		return cc.HasNewerVersion(&TableChangeQuery{AccountId: 1, DatabaseId: db, Ts: physical(ts)})
	}
	m.createTable(2, 1, name.DatabaseID, "db", 200, "u", 0)
	m.dropTable(3, 1, "db", "t")
	m.applied.Store(3)
	require.Zero(t, m.tableLoads.Load())
	for _, cc := range []*CatalogCache{m.whole, m.lazy} {
		require.True(t, newer(cc, 0, 1))
		require.True(t, newer(cc, 0, 2))
		require.False(t, newer(cc, 0, 3))
		require.False(t, newer(cc, name.DatabaseID, 2))
	}
	pin.state.start = physical(10)
	require.True(t, newer(m.lazy, 0, 9))
	require.False(t, newer(m.lazy, 0, 10))
}

// A partial account can be unloaded even if it is the only one.
func TestLastPartialAccountUnloads(t *testing.T) {
	before := testutil.ToFloat64(accountEvictions)
	m, pin, name := newPartialAccount(t)
	_, err := m.lazy.EnsureTable(t.Context(), pin, name, physical(1))
	require.NoError(t, err)
	pin.Release()
	m.lazy.tableChange.Lock()
	m.lazy.accounts.limit = 1
	m.lazy.accounts.over.Store(true)
	m.lazy.tableChange.Unlock()
	m.lazy.evictAccounts()
	require.Equal(t, before+1, testutil.ToFloat64(accountEvictions))
	require.Equal(t, AccountCacheStats{}, m.lazy.AccountCacheStats())
	require.Zero(t, m.lazy.tables.data.Len())
}
