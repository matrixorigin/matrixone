// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/idxcron"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/stretchr/testify/require"
)

type failCatalogColumnsOnce struct {
	executor.SQLExecutor
	query   string
	claimed atomic.Bool
	entered chan struct{}
	resume  chan struct{}
}

func (f *failCatalogColumnsOnce) Exec(ctx context.Context, sql string, options executor.Options) (executor.Result, error) {
	if sql == f.query && f.claimed.CompareAndSwap(false, true) {
		close(f.entered)
		select {
		case <-f.resume:
			return executor.Result{}, moerr.NewInternalError(ctx, "injected catalog column read failure")
		case <-ctx.Done():
			return executor.Result{}, ctx.Err()
		}
	}
	return f.SQLExecutor.Exec(ctx, sql, options)
}

func TestFullAndLazyCatalogSubscribers(t *testing.T) {
	mode := "lazy"
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1), embed.WithPreStart(func(op embed.ServiceOperator) {
		if op.ServiceType() == metadata.ServiceType_CN {
			op.Adjust(func(c *embed.ServiceConfig) {
				c.CN.Frontend.SkipCheckUser = false
				c.CN.Engine.CatalogSubscriptionMode = mode
				if mode == "lazy" {
					c.CN.Engine.CatalogIdleMode = "evict"
					c.CN.Engine.CatalogIdleTTL.Duration = time.Second
				}
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	open := func(user string, op embed.ServiceOperator) *sql.DB {
		t.Helper()
		db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, op.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	lazy, err := cluster.GetCNService(0)
	require.NoError(t, err)
	sys := open("dump", lazy)
	require.NoError(t, waitSystemBootstrap(ctx, sys))
	execSQLRequire(t, ctx, sys, "create account mixed_a admin_name 'root' identified by '111'")
	a := open("mixed_a#root#accountadmin", lazy)
	execSQLRequire(t, ctx, a, "create database mixed")
	execSQLRequire(t, ctx, a, "create table mixed.before_start(id int)")
	var owner uint32
	var dbID uint64
	require.NoError(t, a.QueryRowContext(ctx, "select account_id,dat_id from mo_catalog.mo_database where datname='mixed'").Scan(&owner, &dbID))
	mode = "" // The new CN must subscribe in full without an explicit override.
	require.NoError(t, cluster.StartNewCNService(1))
	full, err := cluster.GetCNService(1)
	require.NoError(t, err)
	reader := open("dump", full)
	eng := full.RawService().(cnservice.Service).GetEngine().(*disttae.Engine)
	check := func(name string, want int) {
		t.Helper()
		var count int
		require.NoError(t, reader.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_tables where reldatabase='mixed' and relname=?", name).Scan(&count))
		require.Equal(t, want, count)
		names, _ := eng.GetLatestCatalogCache().Tables(owner, dbID, types.MaxTs().ToTimestamp())
		if want != 0 {
			require.Contains(t, names, name)
		} else {
			require.NotContains(t, names, name)
		}
	}
	check("before_start", 1)
	execSQLRequire(t, ctx, a, "create table mixed.after_start(id int)")
	check("after_start", 1)
	execSQLRequire(t, ctx, a, "drop table mixed.before_start")
	check("before_start", 0)
	execSQLRequire(t, ctx, reader, "create account mixed_b admin_name 'root' identified by '111'")
	var id uint32
	require.NoError(t, reader.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name='mixed_b'").Scan(&id))
	cold := lazy.RawService().(cnservice.Service).GetEngine().(*disttae.Engine).PushClient()
	require.False(t, cold.CanServeAccount(id, types.MaxTs().ToTimestamp()))
	cn := full.RawService().(cnservice.Service)
	push := cn.GetEngine().(*disttae.Engine).PushClient()
	reconnected := make(chan struct{}, 1)
	push.SetReconnectHandler(func() {
		select {
		case reconnected <- struct{}{}:
		default:
		}
	})
	defer push.SetReconnectHandler(nil)
	require.NoError(t, push.Disconnect())
	select {
	case <-reconnected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, checkLogtailResumed(ctx, cn))
	check("after_start", 1)
	check("before_start", 0)
	require.False(t, cold.CanServeAccount(id, types.MaxTs().ToTimestamp()))

	t.Run("sys show accounts requires a full CN", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		for _, query := range []string{"show accounts", "show accounts like 'mixed_b'", "show accounts like 'mixed_a'"} {
			_, err := sys.ExecContext(ctx, query)
			require.ErrorContains(t, err, "SHOW ACCOUNTS for sys requires a full catalog CN")
		}
		require.False(t, cold.DebugCatalogAccountState(id).InWantedAccounts)
		onlyAccount := func(db *sql.DB, query, want string) {
			t.Helper()
			rows, err := db.QueryContext(ctx, query)
			require.NoError(t, err)
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			require.True(t, rows.Next())
			var name string
			dest := make([]any, len(cols))
			for i := range dest {
				dest[i] = new(any)
			}
			dest[0] = &name
			require.NoError(t, rows.Scan(dest...))
			require.Equal(t, want, name)
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		}
		onlyAccount(reader, "show accounts like 'mixed_b'", "mixed_b")
		onlyAccount(a, "show accounts", "mixed_a")
	})

	t.Run("failed activation does not resurrect a dropped database", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		b := open("mixed_b#root#accountadmin", full)
		execSQLRequire(t, ctx, b, "create database transient_db")
		_, err := cold.AcquireLogtailReadBarrier(ctx)
		require.NoError(t, err)
		le := lazy.RawService().(cnservice.Service).GetEngine().(*disttae.Engine)
		rt := runtime.ServiceRuntime(lazy.ServiceID())
		prev, ok := rt.GetGlobalVariables(runtime.InternalSQLExecutor)
		require.True(t, ok)
		f := &failCatalogColumnsOnce{SQLExecutor: prev.(executor.SQLExecutor), query: catalog.BuildMoColumnsBatchQuery([]uint32{id}), entered: make(chan struct{}), resume: make(chan struct{})}
		rt.SetGlobalVariables(runtime.InternalSQLExecutor, f)
		defer rt.SetGlobalVariables(runtime.InternalSQLExecutor, prev)
		resume := sync.OnceFunc(func() { close(f.resume) })
		defer resume()
		done := make(chan error, 1)
		go func() { done <- le.ActivateTenantCatalog(ctx, id) }()
		select {
		case <-f.entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		item := func(name string) *cache.DatabaseItem {
			return &cache.DatabaseItem{AccountId: id, Name: name, Ts: types.MaxTs().ToTimestamp()}
		}
		partial, _ := le.GetLatestCatalogCache().WithoutActivity().LookupDatabase(item("transient_db"))
		require.True(t, partial, "the failed attempt must already have written the database")
		execSQLRequire(t, ctx, b, "drop database transient_db")
		require.Eventually(t, func() bool {
			return cold.DebugCatalogAccountState(id).DelayedApplyCount != 0
		}, 10*time.Second, 25*time.Millisecond)
		resume()
		require.ErrorContains(t, <-done, "injected catalog column read failure")
		state := cold.DebugCatalogAccountState(id)
		require.Equal(t, "evicted", state.State)
		require.False(t, state.InWantedAccounts)
		execSQLRequire(t, ctx, b, "create database after_failure")
		_, err = cold.AcquireLogtailReadBarrier(ctx)
		require.NoError(t, err)
		raw := le.GetLatestCatalogCache().WithoutActivity()
		found, _ := raw.LookupDatabase(item("transient_db"))
		require.False(t, found, "discard the partial replay")
		found, _ = raw.LookupDatabase(item("after_failure"))
		require.False(t, found, "later logtail must not repopulate a failed cache")

		tenant := open("mixed_b#root#accountadmin", lazy)
		defer tenant.Close()
		var dbName string
		err = tenant.QueryRowContext(ctx, "show databases like 'after_failure'").Scan(&dbName)
		require.NoError(t, err)
		require.Equal(t, "after_failure", dbName)
		found, visible := le.GetLatestCatalogCache().LookupDatabase(item("after_failure"))
		require.True(t, visible && found)
		found, visible = le.GetLatestCatalogCache().LookupDatabase(item("transient_db"))
		require.True(t, visible)
		require.False(t, found)
	})

	t.Run("idle catalog rebuild sees replacement schema", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		require.True(t, cold.CanServeAccount(owner, types.MaxTs().ToTimestamp()))
		execSQLRequire(t, ctx, a, "insert into mixed.after_start values(17)")
		execSQLRequire(t, ctx, a, "create snapshot mixed_before_replace for account")
		require.NoError(t, a.Close())
		require.Eventually(t, func() bool {
			return cold.DebugCatalogAccountState(owner).State == "evicted"
		}, 20*time.Second, 50*time.Millisecond)
		writer := open("mixed_a#root#accountadmin", full)
		execSQLRequire(t, ctx, writer, "drop table mixed.after_start")
		execSQLRequire(t, ctx, writer, "create table mixed.after_start(replacement bigint)")
		execSQLRequire(t, ctx, writer, "insert into mixed.after_start values(41)")
		execSQLRequire(t, ctx, reader, "create publication mixed_pub database mixed account mixed_a,mixed_b")
		execSQLRequire(t, ctx, reader, "alter publication mixed_pub account all")
		subscriber := open("mixed_b#root#accountadmin", lazy)
		require.NoError(t, subscriber.PingContext(ctx))
		require.False(t, cold.CanServeAccount(owner, types.MaxTs().ToTimestamp()))
		// ACCOUNT ALL does not enumerate candidate owners. The publication
		// must activate the physical source without a login by that tenant.
		execSQLRequire(t, ctx, subscriber, "create database mixed_alias from sys publication mixed_pub")
		var value int
		require.NoError(t, subscriber.QueryRowContext(ctx, "select replacement from mixed_alias.after_start").Scan(&value))
		require.Equal(t, 41, value)
		require.True(t, cold.CanServeAccount(owner, types.MaxTs().ToTimestamp()))
		tenant := open("mixed_a#root#accountadmin", lazy)
		require.NoError(t, tenant.PingContext(ctx))
		require.True(t, cold.CanServeAccount(owner, types.MaxTs().ToTimestamp()))
		var oldValue int
		require.NoError(t, tenant.QueryRowContext(ctx, "select id from mixed.after_start {snapshot=mixed_before_replace}").Scan(&oldValue))
		require.Equal(t, 17, oldValue)
	})

	t.Run("restore reads the dropped source without reviving it", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		execSQLRequire(t, ctx, reader, "create account history_src admin_name 'root' identified by '111'")
		execSQLRequire(t, ctx, reader, "create account history_dst admin_name 'root' identified by '111'")
		source := open("history_src#root#accountadmin", lazy)
		execSQLRequire(t, ctx, source, "create database hist")
		execSQLRequire(t, ctx, source, "create table hist.t(id int primary key)")
		execSQLRequire(t, ctx, source, "insert into hist.t values(73)")
		execSQLRequire(t, ctx, reader, "create snapshot hist_snap for account history_src")
		execSQLRequire(t, ctx, reader, "create pitr hist_pitr for account history_src range 1 'h'")
		at := time.Now().Format("2006-01-02 15:04:05.000000000")
		execSQLRequire(t, ctx, source, "insert into hist.t values(99)")
		var sourceID uint32
		require.NoError(t, sys.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name='history_src'").Scan(&sourceID))
		require.NoError(t, source.Close())
		require.Eventually(t, func() bool {
			return cold.DebugCatalogAccountState(sourceID).State == "evicted"
		}, 20*time.Second, 50*time.Millisecond)
		execSQLRequire(t, ctx, reader, "drop account history_src")
		var n int
		require.NoError(t, sys.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_account where account_name='history_src'").Scan(&n))
		require.Zero(t, n)

		checkData := func(tenant string) {
			t.Helper()
			db := open(tenant+"#root#accountadmin", full)
			defer db.Close()
			var sum int
			require.NoError(t, db.QueryRowContext(ctx, "select sum(id) from hist.t").Scan(&sum))
			require.Equal(t, 73, sum)
			old := cold.DebugCatalogAccountState(sourceID)
			require.False(t, old.InWantedAccounts)
			require.False(t, cold.CanServeAccount(sourceID, types.MaxTs().ToTimestamp()))
		}
		execSQLRequire(t, ctx, sys, "restore account history_src {snapshot=hist_snap} to account history_dst")
		checkData("history_dst")

		// The old ID is not in the new stream's subscriptions.
		resumed := make(chan struct{}, 1)
		cold.SetReconnectHandler(func() {
			select {
			case resumed <- struct{}{}:
			default:
			}
		})
		defer cold.SetReconnectHandler(nil)
		require.NoError(t, cold.Disconnect())
		select {
		case <-resumed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		require.NoError(t, checkLogtailResumed(ctx, lazy.RawService().(cnservice.Service)))
		require.Equal(t, "absent", cold.DebugCatalogAccountState(sourceID).State)
		execSQLRequire(t, ctx, sys, fmt.Sprintf("restore account history_src from pitr hist_pitr '%s'", at))
		checkData("history_src")
		require.Equal(t, "evicted", cold.DebugCatalogAccountState(sourceID).State)

		execSQLRequire(t, ctx, reader, "drop account history_src")
		execSQLRequire(t, ctx, reader, "restore account history_src {snapshot=hist_snap}")
		checkData("history_src")
	})

	t.Run("cold catalog matches full after flush and DDL", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		execSQLRequire(t, ctx, reader, "create account gap_owner admin_name 'root' identified by '111'")
		writer := open("gap_owner#root#accountadmin", full)
		execSQLRequire(t, ctx, writer, "create database gapdb")
		execSQLRequire(t, ctx, writer, "create table gapdb.old_table(old_col int)")
		var tenantID uint32
		require.NoError(t, reader.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name='gap_owner'").Scan(&tenantID))
		require.False(t, cold.CanServeAccount(tenantID, types.MaxTs().ToTimestamp()))
		tenant := open("gap_owner#root#accountadmin", lazy)
		if fault.Enable() {
			t.Cleanup(func() { fault.Disable() })
		}
		const gate = "catalog_activation_gap_pull"
		add := func(name, freq, action string, arg int64, target string) {
			t.Helper()
			require.NoError(t, fault.AddFaultPoint(ctx, name, freq, action, arg, target, false))
			t.Cleanup(func() { _, _ = fault.RemoveFaultPoint(context.Background(), name) })
		}
		add(gate, "1:1::", "WAIT", 0, "")
		add("catalog_activation_window_bytes", "1:1::", "ECHO", 1, "")
		add("catalog_gap_waiters", ":::", "GETWAITERS", 0, gate)
		add("catalog_gap_rounds", ":::", "GETCOUNT", 0, gate)
		add("catalog_gap_resume", ":::", "NOTIFY", 0, gate)
		login := make(chan error, 1)
		go func() { login <- tenant.PingContext(ctx) }()
		require.Eventually(t, func() bool {
			n, _, _ := fault.TriggerFault("catalog_gap_waiters")
			return n == 1
		}, 10*time.Second, 10*time.Millisecond)

		// The first suffix overflows on this DDL. Checkpoint while the
		// history worker is still parked; the next gap must span it.
		execSQLRequire(t, ctx, writer, "create table gapdb.during_gap(during_col int)")
		execSQLRequire(t, ctx, reader, "select mo_ctl('dn','flush','mo_catalog.mo_columns')")
		execSQLRequire(t, ctx, reader, "select mo_ctl('dn','checkpoint','')")
		execSQLRequire(t, ctx, writer, "drop table gapdb.old_table")
		execSQLRequire(t, ctx, writer, "create table gapdb.new_table(new_col int)")
		execSQLRequire(t, ctx, writer, "create snapshot gap_snap for account")
		_, err := eng.AcquireLogtailReadBarrier(ctx)
		require.NoError(t, err)
		require.False(t, cold.CanServeAccount(tenantID, types.MaxTs().ToTimestamp()))
		fault.TriggerFault("catalog_gap_resume")
		select {
		case err := <-login:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		rounds, _, _ := fault.TriggerFault("catalog_gap_rounds")
		require.GreaterOrEqual(t, rounds, int64(2))
		require.True(t, cold.CanServeAccount(tenantID, types.MaxTs().ToTimestamp()))
		for _, db := range []*sql.DB{writer, tenant} {
			for _, asOf := range []string{"", " {snapshot=gap_snap}"} {
				for _, q := range []struct{ expr, table, predicate, want string }{
					{"datname", "mo_database", "datname='gapdb'", "gapdb"},
					{"relname", "mo_tables", "reldatabase='gapdb'", "during_gap,new_table"},
					{"attname", "mo_columns", "att_database='gapdb' and attname in ('old_col','new_col','during_col')", "during_col,new_col"},
				} {
					var got string
					query := fmt.Sprintf("select group_concat(%s order by %s) from mo_catalog.%s%s where account_id=? and %s", q.expr, q.expr, q.table, asOf, q.predicate)
					require.NoError(t, db.QueryRowContext(ctx, query, tenantID).Scan(&got))
					require.Equal(t, q.want, got)
				}
			}
		}
	})

	t.Run("foreign publication keeps its source across reconnect", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
		defer cancel()
		execSQLRequire(t, ctx, reader, "create account pin_owner admin_name 'root' identified by '111'")
		writer := open("pin_owner#root#accountadmin", full)
		execSQLRequire(t, ctx, writer, "create database pin_db")
		execSQLRequire(t, ctx, writer, "create table pin_db.t(k int)")
		var source uint32
		require.NoError(t, reader.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name='pin_owner'").Scan(&source))

		// Other CN tasks also lock mo_database. Only park the transaction
		// that first locked the explicit publication recipient in mo_account.
		var accountTable uint64
		require.NoError(t, sys.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase='mo_catalog' and relname='mo_account'").Scan(&accountTable))
		var recipients sync.Map
		tc := runtime.MustGetTestingContext(lazy.ServiceID())
		before := tc.GetBeforeLockFunc()
		defer tc.SetBeforeLockFunc(before)
		entered, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var parked atomic.Bool
		tc.SetBeforeLockFunc(func(txn []byte, table uint64) {
			before(txn, table)
			if table == accountTable {
				recipients.Store(string(txn), struct{}{})
				return
			}
			if table != catalog.MO_DATABASE_ID {
				return
			}
			if _, ok := recipients.LoadAndDelete(string(txn)); ok && parked.CompareAndSwap(false, true) {
				close(entered)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}
		})
		var stmtErr error
		go func() {
			defer close(done)
			_, stmtErr = sys.ExecContext(ctx, "create publication pinned_pub database pin_db table t account pin_owner")
		}()
		release := sync.OnceFunc(func() { close(resume) })
		defer func() { release(); cancel(); <-done }()
		select {
		case <-entered:
		case <-done:
			t.Fatalf("publication ended before source validation: %v", stmtErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		deadline := time.Now().Add(lazy.GetServiceConfig().CN.Engine.CatalogIdleTTL.Duration)
		require.Eventually(t, func() bool {
			return cold.DebugLazyCatalogState(&source).Idle.ScanTime.After(deadline)
		}, 10*time.Second, 25*time.Millisecond)
		state := cold.DebugCatalogAccountState(source)
		require.NotNil(t, state.Idle)
		require.Equal(t, 1, state.Idle.Holders)
		require.True(t, state.InWantedAccounts)

		reconnected := make(chan struct{})
		cold.SetReconnectHandler(sync.OnceFunc(func() { close(reconnected) }))
		defer cold.SetReconnectHandler(nil)
		require.NoError(t, cold.Disconnect())
		select {
		case <-reconnected:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		require.NoError(t, checkLogtailResumed(ctx, lazy.RawService().(cnservice.Service)))
		release()
		<-done
		require.NoError(t, stmtErr)
		var pubs int
		require.NoError(t, reader.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_pubs where pub_name='pinned_pub'").Scan(&pubs))
		require.Equal(t, 1, pubs)
		_, err := sys.ExecContext(ctx, "alter publication pinned_pub table missing_table")
		require.ErrorContains(t, err, "table 'missing_table' not exists")
		execSQLRequire(t, ctx, sys, "create publication coverage_pub database pin_db account pin_owner")
		execSQLRequire(t, ctx, sys, "create database pin_db")
		execSQLRequire(t, ctx, sys, "create table pin_db.unrelated(k int)")
		require.Eventually(t, func() bool { return cold.DebugCatalogAccountState(source).State == "evicted" }, 10*time.Second, 25*time.Millisecond)
		rows, err := sys.QueryContext(ctx, "show publication coverage coverage_pub")
		require.NoError(t, err)
		defer rows.Close()
		var names []string
		for rows.Next() {
			var database, name string
			require.NoError(t, rows.Scan(&database, &name))
			require.Equal(t, "pin_db", database)
			names = append(names, name)
		}
		require.NoError(t, rows.Err())
		require.Equal(t, []string{"*", "t"}, names)
	})

	t.Run("lineage compaction skips only foreign catalogs", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		execSQLRequire(t, ctx, reader, "create account history_owner admin_name 'root' identified by '111'")
		var id uint32
		require.NoError(t, reader.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name='history_owner'").Scan(&id))
		tenant := open("history_owner#root#accountadmin", full)
		rebuild := func(db *sql.DB, name string) uint64 {
			t.Helper()
			execSQLRequire(t, ctx, db, "create database "+name)
			execSQLRequire(t, ctx, db, "create table "+name+".t(id int primary key, v int)")
			execSQLRequire(t, ctx, db, "insert into "+name+".t values(1,17)")
			execSQLRequire(t, ctx, db, "create snapshot "+name+"_snap for account")
			execSQLRequire(t, ctx, db, "alter table "+name+".t modify column v bigint, algorithm=copy")
			var table uint64
			require.NoError(t, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='t'", name).Scan(&table))
			return table
		}
		checkEdge := func(table uint64, want int) {
			t.Helper()
			var count int
			require.NoError(t, reader.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_branch_metadata where table_id=?", table).Scan(&count))
			require.Equal(t, want, count)
		}
		foreign := rebuild(tenant, "foreign_history")
		_, err := cold.AcquireLogtailReadBarrier(ctx)
		require.NoError(t, err)
		checkEdge(foreign, 1)
		require.False(t, cold.DebugCatalogAccountState(id).InWantedAccounts)

		// A task assigned before a CN changed mode must not run a partial scan.
		node := lazy.RawService().(cnservice.Service)
		gc := compile.DataBranchLineageGCExecutor(node.GetSQLExecutor())
		indexes := idxcron.IndexUpdateTaskExecutorFactory(lazy.ServiceID(), node.GetEngine(), node.GetTxnClient(), engine.ISCPAllocator)
		require.ErrorContains(t, gc(ctx, nil), "requires a full catalog subscription")
		require.ErrorContains(t, indexes(ctx, nil), "requires a full catalog subscription")

		local := rebuild(sys, "local_history")
		checkEdge(local, 1)
		execSQLRequire(t, ctx, sys, "alter table local_history.t modify column v decimal(20,0), algorithm=copy")
		execSQLRequire(t, ctx, sys, "drop snapshot local_history_snap")
		checkEdge(local, 0)
		checkEdge(foreign, 1)
		require.False(t, cold.DebugCatalogAccountState(id).InWantedAccounts)
		var value int
		require.NoError(t, tenant.QueryRowContext(ctx, "select v from foreign_history.t{snapshot='foreign_history_snap'}").Scan(&value))
		require.Equal(t, 17, value)
		execSQLRequire(t, ctx, tenant, "drop snapshot foreign_history_snap")
		checkEdge(foreign, 0)
	})
}

func TestCatalogReplayMultiCN(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2), embed.WithPreStart(func(op embed.ServiceOperator) {
		if op.ServiceType() == metadata.ServiceType_CN {
			op.Adjust(func(c *embed.ServiceConfig) { c.CN.Frontend.SkipCheckUser = false })
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	a, err := cluster.GetCNService(0)
	require.NoError(t, err)
	b, err := cluster.GetCNService(1)
	require.NoError(t, err)
	t.Logf("DDL CN=%s, reconnect CN=%s", a.ServiceID(), b.ServiceID())
	open := func(user string, op embed.ServiceOperator) *sql.DB {
		db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, op.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	writer, reader := open("dump", a), open("dump", b)
	require.NoError(t, waitSystemBootstrap(ctx, writer))
	require.NoError(t, waitSystemBootstrap(ctx, reader))
	for _, stmt := range []string{
		"create account replay_tenant admin_name 'root' identified by '111'",
		"create database replay_multi",
		"create table replay_multi.events (id int primary key, payload int)",
		"insert into replay_multi.events values (1,10)",
		"create snapshot replay_multi_snap for table replay_multi events",
		"create table replay_multi.replaced (old_value int)",
		"create table replay_multi.to_rename (v int)",
		"insert into replay_multi.to_rename values (42)",
	} {
		execSQLRequire(t, ctx, writer, stmt)
	}
	tenant := open("replay_tenant#root#accountadmin", b)
	for _, stmt := range []string{
		"create database replay_multi",
		"create table replay_multi.events (id int primary key, tenant_value int)",
		"insert into replay_multi.events values (1,99)",
	} {
		execSQLRequire(t, ctx, tenant, stmt)
	}
	var value int
	require.NoError(t, reader.QueryRowContext(ctx, "select payload from replay_multi.events where id=1").Scan(&value))
	require.Equal(t, 10, value)
	session, err := reader.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, session.Close()) })
	_, err = session.ExecContext(ctx, "set session transaction_isolation='REPEATABLE-READ'")
	require.NoError(t, err)
	tx, err := session.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.QueryRowContext(ctx, "select payload from replay_multi.events where id=1").Scan(&value))
	require.Equal(t, 10, value)
	execSQLRequire(t, ctx, writer, "insert into replay_multi.events(id,payload) values (2,20)")
	var beforeDDL int
	require.NoError(t, tx.QueryRowContext(ctx, "select count(*) from replay_multi.events").Scan(&beforeDDL))
	require.Equal(t, 1, beforeDDL)
	for _, stmt := range []string{
		"alter table replay_multi.events add column extra int default 7",
		"alter table replay_multi.to_rename rename to renamed",
		"drop table replay_multi.replaced",
		"create table replay_multi.replaced (new_value int default 9)",
		"insert into replay_multi.replaced values (default)",
	} {
		execSQLRequire(t, ctx, writer, stmt)
	}
	var beforeReconnect int
	require.NoError(t, tx.QueryRowContext(ctx, "select count(*) from replay_multi.events").Scan(&beforeReconnect))
	require.Equal(t, 1, beforeReconnect)
	cn := b.RawService().(cnservice.Service)
	push := cn.GetEngine().(*disttae.Engine).PushClient()
	entered, resume := make(chan struct{}), make(chan struct{})
	var signal, release sync.Once
	unblock := func() { release.Do(func() { close(resume) }) }
	t.Cleanup(unblock)
	push.SetReconnectHandler(func() {
		signal.Do(func() { close(entered) })
		select {
		case <-resume:
		case <-ctx.Done():
		}
	})
	t.Cleanup(func() { push.SetReconnectHandler(nil) })
	require.NoError(t, push.Disconnect())
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.False(t, push.IsSubscriberReady())
	unblock()
	require.NoError(t, checkLogtailResumed(ctx, cn))
	require.NoError(t, tx.QueryRowContext(ctx, "select payload from replay_multi.events where id=1").Scan(&value))
	require.Equal(t, 10, value)
	var oldCount int
	require.NoError(t, tx.QueryRowContext(ctx, "select count(*) from replay_multi.events").Scan(&oldCount))
	require.Equal(t, 1, oldCount)
	require.NoError(t, tx.Commit())
	require.NoError(t, reader.QueryRowContext(ctx, "select v from replay_multi.renamed").Scan(&value))
	require.Equal(t, 42, value)
	var extra int
	require.NoError(t, reader.QueryRowContext(ctx, "select payload,extra from replay_multi.events where id=2").Scan(&value, &extra))
	require.Equal(t, 20, value)
	require.Equal(t, 7, extra)
	require.NoError(t, reader.QueryRowContext(ctx, "select payload from replay_multi.events {snapshot = 'replay_multi_snap'} where id=1").Scan(&value))
	require.Equal(t, 10, value)
	var count int
	require.NoError(t, reader.QueryRowContext(ctx, "select count(*) from replay_multi.events {snapshot = 'replay_multi_snap'}").Scan(&count))
	require.Equal(t, 1, count)
	require.NoError(t, reader.QueryRowContext(ctx, "select new_value from replay_multi.replaced").Scan(&value))
	require.Equal(t, 9, value)
	require.NoError(t, tenant.QueryRowContext(ctx, "select tenant_value from replay_multi.events where id=1").Scan(&value))
	require.Equal(t, 99, value)
	execSQLRequire(t, ctx, writer, "drop snapshot replay_multi_snap")
	execSQLRequire(t, ctx, tenant, "drop database replay_multi")
	execSQLRequire(t, ctx, writer, "drop database replay_multi")
	execSQLRequire(t, ctx, writer, "drop account replay_tenant")
}
