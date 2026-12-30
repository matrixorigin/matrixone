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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
)

// newPrefetchEngine returns an engine whose account 7 has the tables a, b and c
// in mo_catalog, with the IDs 101 to 103, and counts the loads of accounts.
func newPrefetchEngine(load func(context.Context) error) (e *Engine, loads *atomic.Int64) {
	e, loads = &Engine{}, new(atomic.Int64)
	e.pClient.eng = e
	e.pClient.subscribed = subscribedTable{eng: e, m: make(map[uint64]*subEntry)}
	cc := cache.NewCatalog()
	cc.UpdateDuration(types.TS{}, types.MaxTs())
	cc.LoadAccountsOnDemand(func(ctx context.Context, account uint32, _ timestamp.Timestamp) (rows cache.AccountRows, err error) {
		loads.Add(1)
		if load != nil {
			if err = load(ctx); err != nil {
				return
			}
		}
		rows.At = timestamp.Timestamp{PhysicalTime: 1}
		for i, name := range []string{"a", "b", "c"} {
			rows.Tables = append(rows.Tables, &cache.TableItem{AccountId: account, DatabaseId: catalog.MO_CATALOG_ID,
				DatabaseName: catalog.MO_CATALOG, Id: uint64(101 + i), Name: name, CPKey: []byte(name)})
		}
		return
	}, nil)
	e.catalog.Store(cc)
	return
}

func TestPrefetchCatalogTables(t *testing.T) {
	e, _ := newPrefetchEngine(nil)
	e.pClient.subscribed.m[102] = &subEntry{dbID: catalog.MO_CATALOG_ID, state: Subscribed}
	broken := errors.New("broken")
	names := []string{"a", "b", "c", "missing"}

	// Each subscription waits for the other, so they must run in parallel. The
	// failure of one is reported and does not cancel the other.
	var both sync.WaitGroup
	both.Add(2)
	var mu sync.Mutex
	got := map[uint64]string{}
	err := e.prefetchCatalogTables(t.Context(), 7, names, func(ctx context.Context, account, database, table uint64, dbName, name string) error {
		both.Done()
		both.Wait()
		mu.Lock()
		defer mu.Unlock()
		if account != 7 || database != catalog.MO_CATALOG_ID || dbName != catalog.MO_CATALOG {
			t.Errorf("wrong table: %d %d %s", account, database, dbName)
		}
		got[table] = name
		if table == 101 {
			return broken
		}
		return ctx.Err()
	})
	require.ErrorIs(t, err, broken)
	require.Equal(t, map[uint64]string{101: "a", 103: "c"}, got, "only existing tables that are not subscribed")
}

func TestPrefetchCatalogTablesCanceled(t *testing.T) {
	subscribe := func(ctx context.Context, _, _, _ uint64, _, _ string) error {
		<-ctx.Done()
		return ctx.Err()
	}
	// While the subscriptions run.
	e, _ := newPrefetchEngine(nil)
	ctx, cancel := context.WithCancel(t.Context())
	started := make(chan struct{}, 3)
	done := make(chan error, 1)
	go func() {
		done <- e.prefetchCatalogTables(ctx, 7, []string{"a", "b", "c"}, func(ctx context.Context, a, d, i uint64, db, n string) error {
			started <- struct{}{}
			return subscribe(ctx, a, d, i, db, n)
		})
	}()
	for range 3 {
		<-started
	}
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	// While the account loads. A later caller loads it again.
	ctx, cancel = context.WithCancel(t.Context())
	e, loads := newPrefetchEngine(func(ctx context.Context) error {
		cancel()
		return ctx.Err()
	})
	err := e.prefetchCatalogTables(ctx, 7, []string{"a"}, func(context.Context, uint64, uint64, uint64, string, string) error {
		t.Error("subscribed without the account")
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	_, pin, err := e.acquireCatalog(t.Context(), 7)
	require.NoError(t, err)
	pin.Release()
	require.EqualValues(t, 2, loads.Load())
}

// A login to an account whose tables are subscribed starts nothing.
func TestPrefetchCatalogTablesWarm(t *testing.T) {
	e, loads := newPrefetchEngine(nil)
	_, pin, err := e.acquireCatalog(t.Context(), 7)
	require.NoError(t, err)
	pin.Release()
	names := []string{"a", "b", "c"}
	for id := uint64(101); id <= 103; id++ {
		e.pClient.subscribed.m[id] = &subEntry{dbID: catalog.MO_CATALOG_ID, state: Subscribed}
	}
	// The slice of names, the pin and nothing else.
	require.LessOrEqual(t, testing.AllocsPerRun(100, func() { e.PrefetchCatalogTables(t.Context(), 7, names...) }), 1.0)
	require.EqualValues(t, 1, loads.Load())
}
