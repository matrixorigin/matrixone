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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mocklock "github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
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

func TestLoadNameByIDReleasesResult(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime(t.Name(), rt)
	defer runtime.RemoveServiceBasedRuntime(t.Name(), rt)
	op, txn := newResetTxnForTest(t, &Engine{service: t.Name()})
	locks := mocklock.NewMockLockService(gomock.NewController(t))
	locks.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: t.Name()}).AnyTimes()
	txn.proc.Base.LockService = locks
	mp := txn.proc.Mp()
	rt.SetGlobalVariables(runtime.InternalSQLExecutor, queryPublicationFenceExecutor{
		read: func(context.Context, string, executor.Options) (executor.Result, error) {
			res := executor.NewResult(mp)
			b := batch.NewWithSize(2)
			for i, name := range []string{"tbl", "db"} {
				b.Vecs[i] = vector.NewVec(types.T_varchar.ToType())
				require.NoError(t, vector.AppendBytes(b.Vecs[i], []byte(name), false, mp))
			}
			b.SetRowCount(1)
			res.Batches = append(res.Batches, b)
			return res, nil
		},
	})
	before := mp.OnHeapCurrNB()
	db, table, err := loadNameByIdFromStorage(t.Context(), op, 7, 101)
	require.NoError(t, err)
	require.Equal(t, "db", db)
	require.Equal(t, "tbl", table)
	require.Equal(t, before, mp.OnHeapCurrNB())
}

func TestLoadAccountFixedSnapshotAndColumnScope(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime(t.Name(), rt)
	defer runtime.RemoveServiceBasedRuntime(t.Name(), rt)
	rt.SetGlobalVariables(runtime.ClusterService, mockCluster{})
	locks := mocklock.NewMockLockService(gomock.NewController(t))
	locks.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: t.Name()}).AnyTimes()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	tw := client.NewTimestampWaiter(rt.Logger())
	defer tw.Close()
	applied := timestamp.Timestamp{PhysicalTime: 100}
	// Admission has advanced since the loader captured its frontier.
	newer := timestamp.Timestamp{PhysicalTime: 200}
	tw.NotifyLatestCommitTS(newer)
	_, err := tw.GetTimestamp(ctx, newer)
	require.NoError(t, err)

	client.RunTxnTests(func(cli client.TxnClient, _ rpc.TxnSender) {
		e := &Engine{cli: cli, service: t.Name(), ls: locks, mp: mp}
		e.pClient.receivedLogTailTime.tList = make([]atomic.Value, 1)
		e.pClient.receivedLogTailTime.tList[0].Store(applied)
		e.pClient.receivedLogTailTime.ready.Store(true)
		cc := cache.NewCatalog()
		e.catalog.Store(cc)
		loader := catalogLoader{e, cc}
		cc.LoadAccountsOnDemand(loader.LoadAccount, loader)
		for _, limit := range []int{1, 0} {
			cc.SetMaxWholeAccountTables(limit)
			probe := fmt.Sprintf(catalog.MoTablesAccountQueryFormat+" limit %d", 7, limit+1)
			var mu sync.Mutex
			var queries []string
			rt.SetGlobalVariables(runtime.InternalSQLExecutor, queryPublicationFenceExecutor{
				read: func(_ context.Context, sql string, opts executor.Options) (executor.Result, error) {
					if ts := opts.Txn().SnapshotTS(); !ts.Equal(applied.Next()) {
						return executor.Result{}, fmt.Errorf("catalog snapshot advanced to %v", ts)
					}
					mu.Lock()
					queries = append(queries, sql)
					mu.Unlock()
					res := executor.NewResult(mp)
					if sql == probe {
						packer := types.NewPacker()
						defer packer.Close()
						bat, err := catalog.GenCreateTableTuple(catalog.Table{AccountId: 7, DatabaseId: 10, TableId: 101, DatabaseName: "db", TableName: "t"}, mp, packer)
						if err != nil {
							return res, err
						}
						row, err := vector.NewConstFixed(types.T_Rowid.ToType(), types.Rowid{}, 1, mp)
						if err != nil {
							bat.Clean(mp)
							return res, err
						}
						bat.Vecs = append([]*vector.Vector{row}, bat.Vecs...)
						res.Batches = append(res.Batches, bat)
					}
					return res, nil
				},
			})
			rows, err := loader.LoadAccount(ctx, 7, timestamp.Timestamp{})
			require.NoError(t, err)
			require.Equal(t, applied, rows.At)
			require.Equal(t, limit == 0, rows.Partial)
			require.Len(t, rows.Tables, limit)
			want := []string{fmt.Sprintf(catalog.MoDatabaseAccountQueryFormat, 7), probe}
			if rows.Partial {
				want = append(want, fmt.Sprintf(catalog.MoTablesInCatalogQueryFormat, 7), fmt.Sprintf(catalog.MoColumnsInCatalogQueryFormat, 7))
			} else {
				want = append(want, fmt.Sprintf(catalog.MoColumnsAccountQueryFormat, 7))
			}
			require.ElementsMatch(t, want, queries)
		}
	}, client.WithTimestampWaiter(tw), client.WithEnableSacrificingFreshness())
}
