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
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

const (
	issue29208First  = "issue29208_copy_first"
	issue29208Second = "issue29208_copy_second"
)

// The test code is sequential, but it interleaves transactions of two sessions in the server.
// ut:race
func TestIssue29208ConcurrentTenantCopyWithSnapshots(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		sys := openIssue277xxDB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { sys.Close() })

		// Only tenant provisioning is shared. Each scenario opens fresh sessions
		// and creates the same new table on both CNs under different accounts.
		issue29208CreateAccount(t, ctx, sys, issue29208First)
		issue29208CreateAccount(t, ctx, sys, issue29208Second)
		issue29208Visible(t, cn0, cn0)
		issue29208Visible(t, cn0, cn1)
		for _, owner := range []string{"none", "account", "cluster"} {
			t.Run(owner, func(t *testing.T) {
				testIssue29208ConcurrentTenantCopy(t, sys, cn0, cn1, owner)
			})
		}
	})
}

func testIssue29208ConcurrentTenantCopy(t *testing.T, sys *sql.DB, cn0, cn1 embed.ServiceOperator, owner string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	database := "migration_" + owner
	table := database + ".outbox"
	first := issue29208Tenant(t, ctx, issue29208First, cn0, database)
	second := issue29208Tenant(t, ctx, issue29208Second, cn1, database)
	prefix := "issue29208_" + owner + "_"
	snapshotA := prefix + "snapshot_a"
	snapshotB := prefix + "snapshot_b"
	var snapTS int64
	switch owner {
	case "cluster":
		for _, snapshot := range []string{snapshotA, snapshotB} {
			execSQLRequire(t, ctx, sys, "create snapshot "+snapshot+" for cluster")
			t.Cleanup(func() { issue29208Cleanup(t, sys, "drop snapshot "+snapshot) })
		}
		require.NoError(t, sys.QueryRowContext(ctx,
			"select ts from mo_catalog.mo_snapshots where sname=?", snapshotB).Scan(&snapTS))
	case "account":
		execSQLRequire(t, ctx, second, "create snapshot "+snapshotB+" for account")
		t.Cleanup(func() { issue29208Cleanup(t, second, "drop snapshot "+snapshotB) })
		require.NoError(t, second.QueryRowContext(ctx,
			"select ts from mo_catalog.mo_snapshots where sname=?", snapshotB).Scan(&snapTS))
	}
	issue29208Visible(t, cn0, cn1)
	issue29208Visible(t, cn1, cn0)

	const cloudSQL = "/* cloud_nonuser */ "
	holder, err := first.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer holder.Rollback()
	_, err = holder.ExecContext(ctx, cloudSQL+"alter table "+table+" add column work_id int default 11")
	require.NoError(t, err)

	conn, err := second.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "set session lock_wait_timeout = 2")
	require.NoError(t, err)
	worker, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer worker.Rollback()
	for _, statement := range []string{
		"update " + table + " set status=8 where id=1",
		"alter table " + table + " add column work_id int default 12",
		"alter table " + table + " drop column attempts",
	} {
		_, err := worker.ExecContext(ctx, cloudSQL+statement)
		require.NoError(t, err, "independent migration while the first tenant's transaction is open: %s", statement)
	}
	require.NoError(t, worker.Commit())
	require.NoError(t, holder.Rollback())
	var status, workID, attempts int
	require.NoError(t, conn.QueryRowContext(ctx,
		"select status,work_id from "+table+" force index(idx_status) where status=8").Scan(&status, &workID))
	require.Equal(t, 8, status)
	require.Equal(t, 12, workID)
	require.NoError(t, first.QueryRowContext(ctx,
		"select attempts from "+table+" where id=1").Scan(&attempts))
	require.Equal(t, 3, attempts)
	if snapTS == 0 {
		return
	}
	require.NoError(t, conn.QueryRowContext(ctx, fmt.Sprintf(
		"select status,attempts from "+table+" {MO_TS = %d} where id=1", snapTS)).Scan(&status, &attempts))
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
		sys := openIssue277xxDB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { sys.Close() })
		const account = "issue29208_local_history"
		issue29208CreateAccount(t, ctx, sys, account)
		issue29208Visible(t, cn0, cn0)
		primary := issue29208Tenant(t, ctx, account, cn0, "migration")
		peer := issue29208OpenTenant(t, account, cn1)
		issue29208Visible(t, cn0, cn1)

		const sourceIdentity = "select rel_id from mo_catalog.mo_tables where reldatabase='migration' and relname='outbox'"
		var sourceID uint64
		require.NoError(t, peer.QueryRowContext(ctx, sourceIdentity).Scan(&sourceID))
		const snapshot = "issue29208_local_snapshot"
		t.Cleanup(func() { issue29208Cleanup(t, primary, "drop snapshot if exists "+snapshot) })
		observer := issue31401Observe(t, cn1.ServiceID())
		observer.hooksMu.Lock()
		observer.afterCopy = func(copyCtx context.Context, copyCount int32) error {
			if copyCount != 1 {
				return nil
			}
			_, err := primary.ExecContext(copyCtx, "create snapshot "+snapshot+" for account")
			return err
		}
		observer.hooksMu.Unlock()
		execSQLRequire(t, ctx, peer, "alter table migration.outbox modify column status bigint, algorithm=copy")
		issue29208Visible(t, cn1, cn0)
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

func TestIssue29208SnapshotPublisherPrecedesNewCopy(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		root := openIssue277xxDB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		defer root.Close()
		peer := openIssue277xxDB(t, cn1.GetServiceConfig().CN.Frontend.Port)
		defer peer.Close()
		const db = "issue29208_publication_order"
		const snapshot = "issue29208_queued_snapshot"
		execSQLRequire(t, ctx, root, "create database "+db)
		defer issue29208Cleanup(t, root, "drop database "+db)
		defer issue29208Cleanup(t, root, "drop snapshot if exists "+snapshot)
		execSQLRequire(t, ctx, root, "create table "+db+".a(id int primary key)")
		execSQLRequire(t, ctx, root, "create table "+db+".b(id int primary key)")
		execSQLRequire(t, ctx, root, "create snapshot issue29208_original_cluster for cluster")
		defer issue29208Cleanup(t, root, "drop snapshot issue29208_original_cluster")
		issue29208Visible(t, cn0, cn1)
		issue29208Visible(t, cn1, cn0)
		var tableID uint64
		require.NoError(t, root.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables "+
			"where account_id=0 and reldatabase='mo_catalog' and relname='mo_feature_registry'").Scan(&tableID))

		holder, err := root.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer holder.Rollback()
		_, err = holder.ExecContext(ctx, "/* cloud_nonuser */ alter table "+db+".a add column v int, algorithm=copy")
		require.NoError(t, err)

		publishCtx, stopPublish := context.WithCancel(ctx)
		defer stopPublish()
		published := make(chan error, 1)
		go func() {
			_, err := root.ExecContext(publishCtx, "create snapshot "+snapshot+" for cluster")
			published <- err
		}()
		waitForIssue29208SnapshotPublisher(t, cluster, tableID, published)

		conn, err := peer.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, "set session lock_wait_timeout=2")
		require.NoError(t, err)
		late, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer late.Rollback()
		alter := "/* cloud_nonuser */ alter table " + db + ".b add column v int, algorithm=copy"
		_, err = late.ExecContext(ctx, alter)
		require.ErrorContains(t, err, "Lock wait timeout exceeded", "later COPY must wait behind the queued publisher")
		_ = late.Rollback()

		require.NoError(t, holder.Commit())
		select {
		case err := <-published:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		execSQLRequire(t, ctx, peer, alter)
	})
}

func waitForIssue29208SnapshotPublisher(t *testing.T, cluster embed.Cluster, tableID uint64, done <-chan error) {
	t.Helper()
	key := types.NewPacker()
	defer key.Close()
	key.EncodeStringType([]byte("SNAPSHOT"))
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		select {
		case err := <-done:
			t.Fatalf("publisher exited before entering the SNAPSHOT queue: %v", err)
		case <-timer.C:
			t.Fatal("publisher did not enter the SNAPSHOT queue")
		case <-tick.C:
			var waiting bool
			cluster.ForeachServices(func(cn embed.ServiceOperator) bool {
				if cn.ServiceType() == metadata.ServiceType_CN {
					service := lockservice.GetLockServiceByServiceID(cn.ServiceID())
					service.IterLocks(func(id uint64, rows [][]byte, entry lockservice.Lock) bool {
						if id == tableID && !entry.IsRangeLock() && bytes.Equal(rows[0], key.Bytes()) {
							entry.IterWaiters(func(lock.WaitTxn) bool {
								waiting = true
								return true
							})
						}
						return !waiting
					})
				}
				return !waiting
			})
			if waiting {
				return
			}
		}
	}
}

func issue29208CreateAccount(t *testing.T, ctx context.Context, sys *sql.DB, name string) {
	t.Helper()
	execSQLRequire(t, ctx, sys, "create account "+name+" admin_name 'admin' identified by '111'")
	t.Cleanup(func() { issue29208Cleanup(t, sys, "drop account "+name) })
}

func issue29208Tenant(t *testing.T, ctx context.Context, name string, cn embed.ServiceOperator, database string) *sql.DB {
	t.Helper()
	db := issue29208OpenTenant(t, name, cn)
	execSQLRequire(t, ctx, db, "create database "+database)
	execSQLRequire(t, ctx, db,
		"create table "+database+".outbox(id int primary key, status int, attempts int, index idx_status(status))")
	execSQLRequire(t, ctx, db, "insert into "+database+".outbox values(1,7,3)")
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

func issue29208Visible(t *testing.T, from, to embed.ServiceOperator) {
	t.Helper()
	committed := from.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
	require.False(t, committed.IsEmpty())
	testutils.WaitLogtailApplied(t, committed, to)
	to.RawService().(cnservice.Service).GetTxnClient().SyncLatestCommitTS(committed)
}

func issue29208Cleanup(t *testing.T, db *sql.DB, statement string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, statement); err != nil {
		t.Errorf("cleanup %q: %v", statement, err)
	}
}
