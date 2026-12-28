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
	require.Empty(t, pin.state.tableLoads)
}

func TestTableLoadFailure(t *testing.T) {
	m, pin, name := newPartialAccount(t)
	defer pin.Release()
	broken := errors.New("broken")
	m.lazy.accounts.tables = hookedTables{accountModel: m, before: func() error { return broken }}
	_, err := m.lazy.EnsureTable(t.Context(), pin, name, physical(1))
	require.ErrorIs(t, err, broken)
	require.Empty(t, pin.state.tableLoads)
	m.lazy.accounts.tables = m
	complete, err := m.lazy.EnsureTable(t.Context(), pin, name, physical(1))
	require.NoError(t, err)
	require.True(t, complete)
	require.NotNil(t, m.lazy.GetTableByName(1, name.DatabaseID, "t"))
}

// A partial account can be unloaded even if it is the only one.
func TestLastPartialAccountUnloads(t *testing.T) {
	m, pin, name := newPartialAccount(t)
	_, err := m.lazy.EnsureTable(t.Context(), pin, name, physical(1))
	require.NoError(t, err)
	pin.Release()
	m.lazy.tableChange.Lock()
	m.lazy.accounts.limit = 1
	m.lazy.accounts.over.Store(true)
	m.lazy.tableChange.Unlock()
	m.lazy.evictAccounts()
	require.Equal(t, AccountCacheStats{}, m.lazy.AccountCacheStats())
	require.Zero(t, m.lazy.tables.data.Len())
}
