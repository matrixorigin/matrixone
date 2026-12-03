// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestIssue29208ConcurrentTenantCopyWithLocalHistory(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		for _, owner := range []string{"tenant_snapshot", "retired_branch"} {
			t.Run(owner, func(t *testing.T) {
				testIssue29208ConcurrentTenantCopy(t, cluster, owner)
			})
		}
	})
}

func TestIssue29208ConcurrentTenantCopyWithRemoteProxy(t *testing.T) {
	var seenFirstCN bool
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2), embed.WithPreStart(func(op embed.ServiceOperator) {
		if op.ServiceType() == metadata.ServiceType_CN {
			op.Adjust(func(cfg *embed.ServiceConfig) {
				cfg.CN.Frontend.SkipCheckUser = false
				cfg.CN.LockService.EnableRemoteLocalProxy = seenFirstCN
			})
			seenFirstCN = true
		}
	}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	t.Run("independent_copy", func(t *testing.T) {
		testIssue29208ConcurrentTenantCopy(t, cluster, "cluster_snapshots")
	})
	t.Run("locking_reads_before_copy", func(t *testing.T) {
		testIssue29208CopyAfterLockingReads(t, cluster)
	})
}

func testIssue29208CopyAfterLockingReads(t *testing.T, cluster embed.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cn0, err := cluster.GetCNService(0)
	require.NoError(t, err)
	cn1, err := cluster.GetCNService(1)
	require.NoError(t, err)
	owner := openIssue29715DB(t, cn0.GetServiceConfig().CN.Frontend.Port)
	defer owner.Close()
	worker := openIssue29715DB(t, cn1.GetServiceConfig().CN.Frontend.Port)
	defer worker.Close()
	execSQLRequire(t, ctx, owner, "create database issue29208_proxy_read")
	defer issue29208Cleanup(t, owner, "drop database issue29208_proxy_read")
	execSQLRequire(t, ctx, owner, "create table issue29208_proxy_read.outbox (id int primary key, status int)")
	execSQLRequire(t, ctx, owner, "insert into issue29208_proxy_read.outbox values (1,7)")
	execSQLRequire(t, ctx, owner, "create snapshot issue29208_proxy_read_owner for account")
	defer issue29208Cleanup(t, owner, "drop snapshot issue29208_proxy_read_owner")

	const lookup = "select sname from mo_catalog.mo_snapshots where sname='issue29208_proxy_read_owner'"
	var name string
	require.NoError(t, owner.QueryRowContext(ctx, lookup+" for update").Scan(&name))
	var tableID uint64
	require.NoError(t, owner.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase='mo_catalog' and relname='mo_snapshots'").Scan(&tableID))
	lockOnCN0 := lockservice.GetLockServiceByServiceID(cn0.ServiceID())
	bind, err := lockOnCN0.GetLockTableBind(0, tableID)
	require.NoError(t, err)
	require.Equal(t, lockOnCN0.GetServiceID(), bind.ServiceID)
	syncAuthenticatedClusterCommit(t, ctx, cluster)

	txn, err := worker.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer txn.Rollback()
	require.NoError(t, txn.QueryRowContext(ctx, lookup+" for share").Scan(&name))
	require.Equal(t, "issue29208_proxy_read_owner", name)

	const registry = "select feature_code from mo_catalog.mo_feature_registry where feature_code='SNAPSHOT' for share"
	require.NoError(t, txn.QueryRowContext(ctx, registry).Scan(&name))
	require.Equal(t, "SNAPSHOT", name)
	alterCtx, stopAlter := context.WithTimeout(ctx, 8*time.Second)
	defer stopAlter()
	_, err = txn.ExecContext(alterCtx,
		"/* cloud_nonuser */ alter table issue29208_proxy_read.outbox add column work_id int default 12, algorithm=copy")
	require.NoError(t, err)
	require.NoError(t, txn.Commit())

	var status, workID int
	require.NoError(t, worker.QueryRowContext(ctx,
		"select status,work_id from issue29208_proxy_read.outbox where id=1").Scan(&status, &workID))
	require.Equal(t, 7, status)
	require.Equal(t, 12, workID)
}

func testIssue29208ConcurrentTenantCopy(t *testing.T, cluster embed.Cluster, owner string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cn0, err := cluster.GetCNService(0)
	require.NoError(t, err)
	cn1, err := cluster.GetCNService(1)
	require.NoError(t, err)
	sys := openIssue29715DB(t, cn0.GetServiceConfig().CN.Frontend.Port)
	t.Cleanup(func() { sys.Close() })
	first := issue29208Tenant(t, ctx, sys, cluster, cn0, "issue29208_copy_first")
	const secondAccount = "issue29208_copy_second"
	second := issue29208Tenant(t, ctx, sys, cluster, cn0, secondAccount)
	peer := issue29208OpenTenant(t, secondAccount, cn1)
	statements := []string{
		"update migration.outbox set status=8 where id=1",
		"alter table migration.outbox add column work_id int default 12",
		"alter table migration.outbox drop column attempts",
	}
	resultQuery := "select status,work_id from migration.outbox force index(idx_status) where status=8"
	historicalTable, currentStatus := "migration.outbox", 8
	var snapTS int64
	switch owner {
	case "cluster_snapshots":
		// Keep the worker's SQL at the COPY publication boundary. The
		// separate local-owner case covers preceding DML and index work.
		historicalTable, currentStatus = "migration.plain", 7
		execSQLRequire(t, ctx, second, "create table migration.plain(id int primary key, status int, attempts int)")
		execSQLRequire(t, ctx, second, "insert into migration.plain values(1,7,3)")
		statements = []string{"alter table migration.plain add column work_id int default 12, algorithm=copy"}
		resultQuery = "select status,work_id from migration.plain where id=1"
		for _, snapshot := range []string{"issue29208_snapshot_a", "issue29208_snapshot_b"} {
			execSQLRequire(t, ctx, sys, "create snapshot "+snapshot+" for cluster")
			t.Cleanup(func() { issue29208Cleanup(t, sys, "drop snapshot "+snapshot) })
		}
		require.NoError(t, sys.QueryRowContext(ctx,
			"select ts from mo_catalog.mo_snapshots where sname='issue29208_snapshot_b'").Scan(&snapTS))
		var snapshotsID uint64
		require.NoError(t, sys.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase='mo_catalog' and relname='mo_snapshots'").Scan(&snapshotsID))
		var pinned string
		require.NoError(t, sys.QueryRowContext(ctx,
			"select sname from mo_catalog.mo_snapshots where sname='issue29208_snapshot_a' for update").Scan(&pinned))
		require.Equal(t, "issue29208_snapshot_a", pinned)
		lockOnCN0 := lockservice.GetLockServiceByServiceID(cn0.ServiceID())
		bind, err := lockOnCN0.GetLockTableBind(0, snapshotsID)
		require.NoError(t, err)
		require.Equal(t, lockOnCN0.GetServiceID(), bind.ServiceID, "snapshot rows must be remote from the worker")
		require.True(t, cn1.GetServiceConfig().CN.LockService.EnableRemoteLocalProxy)
	case "tenant_snapshot":
		execSQLRequire(t, ctx, second, "create snapshot issue29208_snapshot_b for account")
		t.Cleanup(func() { issue29208Cleanup(t, second, "drop snapshot issue29208_snapshot_b") })
		require.NoError(t, second.QueryRowContext(ctx,
			"select ts from mo_catalog.mo_snapshots where sname='issue29208_snapshot_b'").Scan(&snapTS))
	case "retired_branch":
		execSQLRequire(t, ctx, second, "data branch create table migration.retired from migration.outbox")
		var retiredID uint64
		require.NoError(t, second.QueryRowContext(ctx,
			"select rel_id from mo_catalog.mo_tables where reldatabase='migration' and relname='retired'").Scan(&retiredID))
		execSQLRequire(t, ctx, second, "drop table migration.retired")
		syncAuthenticatedClusterCommit(t, ctx, cluster)
		var retired bool
		require.NoError(t, sys.QueryRowContext(ctx,
			"select table_deleted from mo_catalog.mo_branch_metadata where table_id=?", retiredID).Scan(&retired))
		require.True(t, retired)
	}
	syncAuthenticatedClusterCommit(t, ctx, cluster)

	const cloudSQL = "/* cloud_nonuser */ "
	holder, err := first.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer holder.Rollback()
	_, err = holder.ExecContext(ctx, cloudSQL+"alter table migration.outbox add column work_id int default 11")
	require.NoError(t, err)

	conn, err := peer.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "set session lock_wait_timeout = 2")
	require.NoError(t, err)
	worker, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer worker.Rollback()
	for _, statement := range statements {
		_, err := worker.ExecContext(ctx, cloudSQL+statement)
		require.NoError(t, err, "independent migration while the first tenant's transaction is open: %s", statement)
	}
	require.NoError(t, worker.Commit())
	require.NoError(t, holder.Rollback())
	var status, workID, attempts int
	require.NoError(t, conn.QueryRowContext(ctx, resultQuery).Scan(&status, &workID))
	require.Equal(t, currentStatus, status)
	require.Equal(t, 12, workID)
	require.NoError(t, first.QueryRowContext(ctx,
		"select attempts from migration.outbox where id=1").Scan(&attempts))
	require.Equal(t, 3, attempts)
	if snapTS == 0 {
		return
	}
	require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf(
		"select status,attempts from %s {MO_TS = %d} where id=1", historicalTable, snapTS)).Scan(&status, &attempts))
	require.Equal(t, 7, status)
	require.Equal(t, 3, attempts)
}

func TestIssue29208TenantSnapshotDuringCopy(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		sys := openIssue29715DB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { sys.Close() })
		const account = "issue29208_local_history"
		primary := issue29208Tenant(t, ctx, sys, cluster, cn0, account)
		peer := issue29208OpenTenant(t, account, cn1)
		syncAuthenticatedClusterCommit(t, ctx, cluster)

		const sourceIdentity = "select rel_id from mo_catalog.mo_tables where reldatabase='migration' and relname='outbox'"
		var sourceID uint64
		require.NoError(t, peer.QueryRowContext(ctx, sourceIdentity).Scan(&sourceID))
		const snapshot = "issue29208_local_snapshot"
		t.Cleanup(func() { issue29208Cleanup(t, primary, "drop snapshot if exists "+snapshot) })
		rt := moruntime.ServiceRuntime(cn1.ServiceID())
		original, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
		require.True(t, ok)
		snapshotResult := make(chan error, 1)
		var createOnce sync.Once
		rt.SetGlobalVariables(moruntime.InternalSQLExecutor, &issue29208CopyObserver{
			SQLExecutor: original.(executor.SQLExecutor), database: "migration", tables: []string{"outbox"},
			afterCopy: func(copyCtx context.Context, _ string, _ []byte) {
				createOnce.Do(func() {
					_, err := primary.ExecContext(copyCtx, "create snapshot "+snapshot+" for account")
					snapshotResult <- err
				})
			},
		})
		defer rt.SetGlobalVariables(moruntime.InternalSQLExecutor, original)
		execSQLRequire(t, ctx, peer, "alter table migration.outbox modify column status bigint, algorithm=copy")
		select {
		case err := <-snapshotResult:
			require.NoError(t, err)
		default:
			t.Fatal("ALTER did not reach the physical copy")
		}
		syncAuthenticatedClusterCommit(t, ctx, cluster)
		var replacementID, lineageParent uint64
		require.NoError(t, peer.QueryRowContext(ctx, sourceIdentity).Scan(&replacementID))
		const lineage = "select p_table_id from mo_catalog.mo_branch_metadata where table_id=?"
		require.NoError(t, sys.QueryRowContext(ctx, lineage, replacementID).Scan(&lineageParent))
		require.Equal(t, sourceID, lineageParent)
		var historicalStatus int
		require.NoError(t, primary.QueryRowContext(ctx,
			"select status from migration.outbox {snapshot = '"+snapshot+"'} where id=1").Scan(&historicalStatus))
		require.Equal(t, 7, historicalStatus)

		gc := compile.DataBranchLineageGCExecutor(cn0.RawService().(cnservice.Service).GetSQLExecutor())
		require.NoError(t, gc(ctx, nil))
		require.NoError(t, sys.QueryRowContext(ctx, lineage, replacementID).Scan(&lineageParent))
		require.Equal(t, sourceID, lineageParent)

		// Deleting a different owner runs compaction. The still-live
		// tenant-owned snapshot must keep the original ALTER edge.
		const extra = "issue29208_extra_snapshot"
		execSQLRequire(t, ctx, primary, "create snapshot "+extra+" for account")
		t.Cleanup(func() { issue29208Cleanup(t, primary, "drop snapshot if exists "+extra) })
		execSQLRequire(t, ctx, primary, "drop snapshot "+extra)
		require.NoError(t, sys.QueryRowContext(ctx, lineage, replacementID).Scan(&lineageParent))
		require.Equal(t, sourceID, lineageParent)
		execSQLRequire(t, ctx, primary, "drop snapshot "+snapshot)
		require.ErrorIs(t, sys.QueryRowContext(ctx, lineage, replacementID).Scan(&lineageParent), sql.ErrNoRows)
	})
}

func TestIssue29208DropTenantWithLocalSnapshot(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		sys := openIssue29715DB(t, cn.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { sys.Close() })
		const account = "issue29208_drop_tenant"
		execSQLRequire(t, ctx, sys, "create account "+account+" admin_name 'admin' identified by '111'")
		t.Cleanup(func() { issue29208Cleanup(t, sys, "drop account if exists "+account) })
		tenant := issue29208OpenTenant(t, account, cn)
		execSQLRequire(t, ctx, tenant, "create database migration")
		execSQLRequire(t, ctx, tenant, "create table migration.outbox(id int primary key)")
		execSQLRequire(t, ctx, tenant, "insert into migration.outbox values (7)")
		execSQLRequire(t, ctx, tenant, "data branch create table migration.child from migration.outbox")
		execSQLRequire(t, ctx, tenant, "create snapshot issue29208_drop_owner for account")
		execSQLRequire(t, ctx, tenant, "alter table migration.child add column status int default 1, algorithm=copy")
		var id int
		require.NoError(t, tenant.QueryRowContext(ctx, "select id from migration.child {snapshot='issue29208_drop_owner'}").Scan(&id))
		require.Equal(t, 7, id)
		execSQLRequire(t, ctx, sys, "drop account "+account)
		require.ErrorIs(t, sys.QueryRowContext(ctx, "select account_id from mo_catalog.mo_account where account_name=?", account).Scan(&id), sql.ErrNoRows)
	})
}

func issue29208Tenant(t *testing.T, ctx context.Context, sys *sql.DB, cluster embed.Cluster, to embed.ServiceOperator, name string) *sql.DB {
	t.Helper()
	execSQLRequire(t, ctx, sys, "create account "+name+" admin_name 'admin' identified by '111'")
	t.Cleanup(func() { issue29208Cleanup(t, sys, "drop account "+name) })
	syncAuthenticatedClusterCommit(t, ctx, cluster)
	db := issue29208OpenTenant(t, name, to)
	execSQLRequire(t, ctx, db, "create database migration")
	execSQLRequire(t, ctx, db,
		"create table migration.outbox(id int primary key, status int, attempts int, index idx_status(status))")
	execSQLRequire(t, ctx, db, "insert into migration.outbox values(1,7,3)")
	return db
}

func issue29208OpenTenant(t *testing.T, name string, cn embed.ServiceOperator) *sql.DB {
	t.Helper()
	dsn := fmt.Sprintf("%s#admin#accountadmin:111@tcp(127.0.0.1:%d)/", name, cn.GetServiceConfig().CN.Frontend.Port)
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}

func issue29208Cleanup(t *testing.T, db *sql.DB, statement string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, statement); err != nil {
		t.Errorf("cleanup %q: %v", statement, err)
	}
}
