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
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/stretchr/testify/require"
)

func TestLazyCatalogCrossAccountAdmission(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2), embed.WithPreStart(func(op embed.ServiceOperator) {
		if op.ServiceType() == metadata.ServiceType_CN {
			op.Adjust(func(c *embed.ServiceConfig) {
				c.CN.Engine.CatalogSubscriptionMode = "lazy"
				c.CN.Frontend.SkipCheckUser = false
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	open := func(t *testing.T, index int, user string) *sql.DB {
		t.Helper()
		cn, err := cluster.GetCNService(index)
		require.NoError(t, err)
		cfg := mysql.NewConfig()
		cfg.User, cfg.Passwd = user, "111"
		cfg.Net = "tcp"
		cfg.Addr = fmt.Sprintf("127.0.0.1:%d", cn.GetServiceConfig().CN.Frontend.Port)
		cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 5*time.Second, 30*time.Second, 30*time.Second
		db, err := sql.Open("mysql", cfg.FormatDSN())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	sys0, sys1 := open(t, 0, "dump"), open(t, 1, "dump")
	// Park the real tenant pull. A snapshot on the other CN must finish
	// before we resume it, without relying on a timing comparison.
	duringColdPull := func(t *testing.T, db *sql.DB, query string) (err error) {
		t.Helper()
		if fault.Enable() {
			defer fault.Disable()
		}
		const gate, waiters = "catalog_activation_gap_pull", "admission_catalog_waiters"
		require.NoError(t, fault.AddFaultPoint(ctx, waiters, ":::", "GETWAITERS", 0, gate, false))
		defer fault.RemoveFaultPoint(context.Background(), waiters)
		require.NoError(t, fault.AddFaultPoint(ctx, gate, "1:1::", "WAIT", 0, "", false))
		done := make(chan error, 1)
		defer func() {
			// Removing WAIT releases the worker, including on FailNow.
			_, _ = fault.RemoveFaultPoint(context.Background(), gate)
			err = <-done
		}()
		go func() {
			_, execErr := db.ExecContext(ctx, query)
			done <- execErr
		}()
		parked := func() bool {
			n, _, _ := fault.TriggerFault(waiters)
			return n == 1
		}
		require.Eventually(t, parked, 10*time.Second, 10*time.Millisecond)
		probe, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		execSQLRequire(t, probe, sys0, "create snapshot lazy_independent for account")
		execSQLRequire(t, probe, sys0, "drop snapshot lazy_independent")
		require.True(t, parked())
		return nil
	}
	cn1, err := cluster.GetCNService(1)
	require.NoError(t, err)
	eng1 := cn1.RawService().(cnservice.Service).GetEngine().(*disttae.Engine)
	accountID := func(t *testing.T, name string) uint32 {
		t.Helper()
		var id uint32
		require.NoError(t, sys0.QueryRowContext(ctx,
			"select account_id from mo_catalog.mo_account where account_name=?", name).Scan(&id))
		return id
	}
	defer func() {
		for _, q := range []string{
			"drop snapshot if exists lazy_independent",
			"drop account if exists lazy_drop_owner",
			"drop pitr if exists lazy_account_pitr",
			"drop account if exists lazy_pitr_owner",
			"drop account if exists lazy_pub_owner",
			"drop account if exists lazy_ccpr_owner",
			"drop account if exists lazy_catalog_reader_owner",
			"drop account if exists lazy_remote_owner",
			"drop snapshot if exists lazy_admission_snapshot",
			"drop account if exists lazy_snapshot_owner",
			"drop account if exists lazy_quota_owner",
			"drop snapshot if exists lazy_quota_source_snapshot",
			"drop database if exists lazy_quota_source",
		} {
			func() {
				cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
				defer stop()
				execSQLRequire(t, cleanup, sys0, q)
			}()
		}
	}()
	for _, q := range []string{
		"create database lazy_quota_source",
		"create table lazy_quota_source.base(id int primary key)",
		"insert into lazy_quota_source.base values(1)",
		"create snapshot lazy_quota_source_snapshot for table lazy_quota_source base",
	} {
		execSQLRequire(t, ctx, sys0, q)
	}

	t.Run("sys explicitly activates a cross-account catalog", func(t *testing.T) {
		execSQLRequire(t, ctx, sys0, "create account lazy_catalog_reader_owner admin_name 'admin' identified by '111'")
		tenant := open(t, 0, "lazy_catalog_reader_owner#admin#accountadmin")
		execSQLRequire(t, ctx, tenant, "create database lazy_catalog_reader_db")
		execSQLRequire(t, ctx, tenant, "create table lazy_catalog_reader_db.one(id int)")
		id := accountID(t, "lazy_catalog_reader_owner")
		require.False(t, eng1.PushClient().CanServeAccount(id, types.MaxTs().ToTimestamp()))
		var count int
		require.NoError(t, sys1.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_tables").Scan(&count))
		stmt, err := sys1.PrepareContext(ctx, "select count(*) from mo_catalog.mo_tables where account_id=?")
		require.NoError(t, err)
		defer stmt.Close()
		require.NoError(t, stmt.QueryRowContext(ctx, id).Scan(&count))
		require.False(t, eng1.PushClient().CanServeAccount(id, types.MaxTs().ToTimestamp()),
			"neither a global scan nor a prepared scoped scan should subscribe the CN")
		execSQLRequire(t, ctx, sys1, fmt.Sprintf("select mo_ctl('cn','ActivateTenantCatalog','%d')", id))
		require.True(t, eng1.PushClient().CanServeAccount(id, types.MaxTs().ToTimestamp()))
		check := func(query string, want int) {
			t.Helper()
			for _, db := range []*sql.DB{sys0, sys1} {
				var count int
				require.NoError(t, db.QueryRowContext(ctx, fmt.Sprintf(query, id)).Scan(&count))
				require.Equal(t, want, count)
			}
		}
		check("select count(*) from mo_catalog.mo_database where account_id=%d and datname='lazy_catalog_reader_db'", 1)
		check("select count(*) from mo_catalog.mo_tables where account_id=%d and reldatabase='lazy_catalog_reader_db' and relname='one'", 1)
		check("select count(*) from mo_catalog.mo_columns where account_id=%d and att_database='lazy_catalog_reader_db' and att_relname='one' and attname='id'", 1)
		check("select count(*) from mo_catalog.mo_tables where (account_id=0 or account_id=%d) and reldatabase='lazy_catalog_reader_db' and relname='one'", 1)
		execSQLRequire(t, ctx, tenant, "create table lazy_catalog_reader_db.two(id int)")
		check("select count(*) from mo_catalog.mo_tables where account_id=%d and reldatabase='lazy_catalog_reader_db' and relname='two'", 1)
		execSQLRequire(t, ctx, tenant, "drop table lazy_catalog_reader_db.two")
		check("select count(*) from mo_catalog.mo_tables where account_id=%d and reldatabase='lazy_catalog_reader_db' and relname='two'", 0)
	})

	t.Run("publication commands activate only the catalog they read", func(t *testing.T) {
		makeSource := func(name, subscriber string) uint32 {
			t.Helper()
			execSQLRequire(t, ctx, sys0, "create account "+name+" admin_name 'admin' identified by '111'")
			owner := open(t, 0, name+"#admin#accountadmin")
			execSQLRequire(t, ctx, owner, "create database src")
			execSQLRequire(t, ctx, owner, "create table src.t(id int primary key)")
			execSQLRequire(t, ctx, owner, "create publication pub database * account "+subscriber)
			return accountID(t, name)
		}
		ready := func(id uint32) bool {
			return eng1.PushClient().CanServeAccount(id, types.MaxTs().ToTimestamp())
		}
		ccpr := makeSource("lazy_ccpr_owner", "sys")
		source := makeSource("lazy_pub_owner", "lazy_ccpr_owner")
		require.False(t, ready(ccpr))
		require.False(t, ready(source))

		var db string
		const getDBs = "__++__internal_get_databases - "
		err := sys1.QueryRowContext(ctx, getDBs+"lazy_pub_owner pub account - -").Scan(&db)
		require.ErrorContains(t, err, "does not have permission")
		require.NoError(t, sys1.QueryRowContext(ctx, getDBs+"lazy_ccpr_owner pub database src -").Scan(&db))
		require.Equal(t, "src", db)
		require.False(t, ready(ccpr), "an echoed database name requires no source catalog")
		require.NoError(t, sys1.QueryRowContext(ctx, getDBs+"lazy_ccpr_owner pub account - -").Scan(&db))
		require.Equal(t, "src", db)
		require.True(t, ready(ccpr))
		require.False(t, ready(source), "denied access and unrelated subscriptions must not warm this source")

		reader := open(t, 1, "lazy_ccpr_owner#admin#accountadmin")
		require.NoError(t, duringColdPull(t, reader, "create snapshot pub_snap for table src t from lazy_pub_owner publication pub"))
		require.True(t, ready(source))
		execSQLRequire(t, ctx, reader, "drop snapshot pub_snap from lazy_pub_owner publication pub")
	})

	t.Run("snapshot activates a cold owner", func(t *testing.T) {
		execSQLRequire(t, ctx, sys0, "create account lazy_snapshot_owner admin_name 'admin' identified by '111'")
		tenant := open(t, 0, "lazy_snapshot_owner#admin#accountadmin")
		for _, q := range []string{
			"create database lazy_admission_db",
			"create table lazy_admission_db.t(id int primary key)",
			"insert into lazy_admission_db.t values(1)",
		} {
			execSQLRequire(t, ctx, tenant, q)
		}
		id := accountID(t, "lazy_snapshot_owner")
		require.False(t, eng1.PushClient().CanServeAccount(id, types.MaxTs().ToTimestamp()))
		setQuota := func(n int) {
			t.Helper()
			execSQLRequire(t, ctx, sys1, fmt.Sprintf("select mo_feature_limit_upsert(%d,'snapshot','account',%d)", id, n))
		}
		const create = "create snapshot lazy_admission_snapshot for account lazy_snapshot_owner"
		setQuota(0)
		_, err := sys1.ExecContext(ctx, create)
		require.ErrorContains(t, err, "disabled for account")
		require.False(t, eng1.PushClient().CanServeAccount(id, types.MaxTs().ToTimestamp()))
		setQuota(-1)
		execSQLRequire(t, ctx, sys1, create)
		require.False(t, eng1.PushClient().CanServeAccount(id, types.MaxTs().ToTimestamp()))
		execSQLRequire(t, ctx, sys1, "drop snapshot lazy_admission_snapshot")
		setQuota(1)
		require.NoError(t, duringColdPull(t, sys1, create))
		require.True(t, eng1.PushClient().CanServeAccount(id, types.MaxTs().ToTimestamp()))
		execSQLRequire(t, ctx, tenant, "insert into lazy_admission_db.t values(2)")
		require.NoError(t, tenant.Close())
		execSQLRequire(t, ctx, sys1, "restore account lazy_snapshot_owner {snapshot=lazy_admission_snapshot}")
		restored := open(t, 0, "lazy_snapshot_owner#admin#accountadmin")
		var count int
		require.NoError(t, restored.QueryRowContext(ctx, "select count(*) from lazy_admission_db.t").Scan(&count))
		require.Equal(t, 1, count)
		require.NoError(t, restored.Close())
	})

	t.Run("drop account activates before lifecycle admission", func(t *testing.T) {
		execSQLRequire(t, ctx, sys0, "create account lazy_drop_owner admin_name 'admin' identified by '111'")
		id := accountID(t, "lazy_drop_owner")
		require.False(t, eng1.PushClient().CanServeAccount(id, types.MaxTs().ToTimestamp()))
		require.NoError(t, duringColdPull(t, sys1, "drop account lazy_drop_owner"))
		var count int
		require.NoError(t, sys0.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_account where account_id=?", id).Scan(&count))
		require.Zero(t, count)
	})

	t.Run("remote execution activates a cold catalog", func(t *testing.T) {
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		service0 := cn0.RawService().(cnservice.Service)
		service1 := cn1.RawService().(cnservice.Service)
		require.Eventually(t, func() bool {
			for _, service := range []cnservice.Service{service0, service1} {
				clusterservice.GetMOCluster(service.ID()).ForceRefresh(true)
				nodes, err := service.GetEngine().Nodes(false, "sys", "dump", nil)
				if err != nil || len(nodes) != 2 {
					return false
				}
			}
			return true
		}, 15*time.Second, 100*time.Millisecond)

		execSQLRequire(t, ctx, sys0, "create account lazy_remote_owner admin_name 'admin' identified by '111'")
		tenant := open(t, 0, "lazy_remote_owner#admin#accountadmin")
		for _, q := range []string{
			"create database lazy_remote_db",
			"create table lazy_remote_db.src(id int primary key)",
			"create table lazy_remote_db.dst(id int auto_increment primary key, v int)",
			"insert into lazy_remote_db.src values(1)",
		} {
			execSQLRequire(t, ctx, tenant, q)
		}
		sourceID := accountID(t, "lazy_remote_owner")
		require.False(t, eng1.PushClient().CanServeAccount(sourceID, types.MaxTs().ToTimestamp()))
		oldForce := plan2.GetForceScanOnMultiCN()
		plan2.SetForceScanOnMultiCN(true)
		defer plan2.SetForceScanOnMultiCN(oldForce)
		execSQLRequire(t, ctx, tenant, "insert into lazy_remote_db.dst(v) select id from lazy_remote_db.src")
		require.True(t, eng1.PushClient().CanServeAccount(sourceID, types.MaxTs().ToTimestamp()),
			"the remote pipeline must activate its own catalog")
		var id, value int
		require.NoError(t, tenant.QueryRowContext(ctx, "select id,v from lazy_remote_db.dst").Scan(&id, &value))
		require.Equal(t, 1, id)
		require.Equal(t, 1, value)
	})

	t.Run("cold CN cannot overrun branch quota", func(t *testing.T) {
		execSQLRequire(t, ctx, sys0, "create account lazy_quota_owner admin_name 'admin' identified by '111'")
		tenant := open(t, 0, "lazy_quota_owner#admin#accountadmin")
		defer tenant.Close()
		execSQLRequire(t, ctx, tenant, "create database lazy_quota_target")
		id := accountID(t, "lazy_quota_owner")
		execSQLRequire(t, ctx, sys0, fmt.Sprintf("select mo_feature_limit_upsert(%d,'branch','',1)", id))
		execSQLRequire(t, ctx, sys0, "data branch create table lazy_quota_target.first_branch from lazy_quota_source.base{snapshot='lazy_quota_source_snapshot'} to account lazy_quota_owner")
		require.False(t, eng1.PushClient().CanServeAccount(id, types.MaxTs().ToTimestamp()))
		err := duringColdPull(t, sys1,
			"data branch create table lazy_quota_target.second_branch from lazy_quota_source.base{snapshot='lazy_quota_source_snapshot'} to account lazy_quota_owner")
		require.ErrorContains(t, err, "limit of 1")
		var count int
		require.NoError(t, tenant.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_tables where reldatabase='lazy_quota_target' and relname in ('first_branch','second_branch')").Scan(&count))
		require.Equal(t, 1, count)
	})

	t.Run("alter lineage fits the system schema", func(t *testing.T) {
		execSQLRequire(t, ctx, sys0, "data branch create table lazy_quota_source.history from lazy_quota_source.base")
		execSQLRequire(t, ctx, sys0, "truncate table lazy_quota_source.history")
		execSQLRequire(t, ctx, sys0, "alter table lazy_quota_source.history add column extra int")
		var count int
		require.NoError(t, sys0.QueryRowContext(ctx, "select count(*) from lazy_quota_source.history").Scan(&count))
		require.Zero(t, count)
		require.NoError(t, sys0.QueryRowContext(ctx, "select count(*) from lazy_quota_source.base").Scan(&count))
		require.Equal(t, 1, count)
	})
	t.Run("sys restores a cold account from PITR", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		execSQLRequire(t, ctx, sys0, "create account lazy_pitr_owner admin_name 'admin' identified by '111'")
		tenant := open(t, 0, "lazy_pitr_owner#admin#accountadmin")
		execSQLRequire(t, ctx, tenant, "create database src")
		execSQLRequire(t, ctx, tenant, "create table src.t(id int primary key)")
		execSQLRequire(t, ctx, tenant, "insert into src.t values(1)")
		execSQLRequire(t, ctx, sys0, "create pitr lazy_account_pitr for account lazy_pitr_owner range 1 'h'")
		at := time.Now().Format("2006-01-02 15:04:05.000000000")
		execSQLRequire(t, ctx, tenant, "insert into src.t values(2)")
		require.NoError(t, tenant.Close())
		var id uint32
		require.NoError(t, sys0.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name='lazy_pitr_owner'").Scan(&id))
		require.False(t, eng1.PushClient().CanServeAccount(id, types.MaxTs().ToTimestamp()))
		execSQLRequire(t, ctx, sys1, fmt.Sprintf("restore account lazy_pitr_owner from pitr lazy_account_pitr '%s'", at))
		restored := open(t, 0, "lazy_pitr_owner#admin#accountadmin")
		var value int
		require.NoError(t, restored.QueryRowContext(ctx, "select sum(id) from src.t").Scan(&value))
		require.Equal(t, 1, value)
	})
}
