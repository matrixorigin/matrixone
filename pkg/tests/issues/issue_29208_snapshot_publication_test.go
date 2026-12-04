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
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

func TestIssue29208TenantSnapshotLockIdentity(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		root := openIssue29715DB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { root.Close() })
		const account = "issue29208_snapshot_locks"
		db := issue29208Tenant(t, ctx, root, cluster, cn0, account)
		peer := issue29208OpenTenant(t, account, cn1)
		const snapshot = "issue29208_local_lock"
		execSQLRequire(t, ctx, db, "create snapshot "+snapshot+" for account")
		t.Cleanup(func() { issue29208Cleanup(t, db, "drop snapshot "+snapshot) })
		var pinned string
		require.NoError(t, db.QueryRowContext(ctx,
			"select sname from mo_catalog.mo_snapshots where sname=? for update", snapshot).Scan(&pinned))
		syncAuthenticatedClusterCommit(t, ctx, cluster)

		txn, err := peer.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer txn.Rollback()
		_, err = txn.ExecContext(ctx, "update migration.outbox set status=9 where id=1")
		require.NoError(t, err)
		_, err = txn.ExecContext(ctx, "/* cloud_nonuser */ alter table migration.outbox add column work_id int default 12, algorithm=copy")
		require.NoError(t, err)

		owner := lockservice.GetLockServiceByServiceID(cn0.ServiceID())
		tableID := issue29208CatalogID(t, ctx, db, "mo_snapshots")
		err = issue29208ProbeCatalogLock(t, ctx, owner, tableID, snapshot, lock.LockMode_Exclusive)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict),
			"the named snapshot's default SQL lock must conflict with COPY: %v", err)
		require.NoError(t, txn.Commit())
		syncAuthenticatedClusterCommit(t, ctx, cluster)
		execSQLRequire(t, ctx, db,
			"data branch create table migration.snapshot_proof from migration.outbox {snapshot = '"+snapshot+"'}")
		var value int
		require.NoError(t, db.QueryRowContext(ctx, "select status from migration.snapshot_proof where id=1").Scan(&value))
		require.Equal(t, 7, value)
		require.NoError(t, db.QueryRowContext(ctx, "select status from migration.outbox where id=1").Scan(&value))
		require.Equal(t, 9, value)
	})
}

func TestIssue29208SnapshotLocksCoverHistoricalScope(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		root := openIssue29715DB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		defer root.Close()
		worker := openIssue29715DB(t, cn1.GetServiceConfig().CN.Frontend.Port)
		defer worker.Close()
		const db = "issue29208_snapshot_scope"
		const history = "issue29208_snapshot_history"
		const unrelated = "issue29208_snapshot_other"
		for _, name := range []string{db, history, unrelated} {
			execSQLRequire(t, ctx, root, "create database "+name)
			defer issue29208Cleanup(t, root, "drop database "+name)
		}
		execSQLRequire(t, ctx, root, "create table "+db+".before_rename(id int primary key, v int)")
		execSQLRequire(t, ctx, root, "insert into "+db+".before_rename values (1,7)")
		execSQLRequire(t, ctx, root, "create table "+db+".unrelated(id int primary key)")
		execSQLRequire(t, ctx, root, "create table "+unrelated+".other(id int primary key)")
		execSQLRequire(t, ctx, root, "insert into "+unrelated+".other values (42)")
		execSQLRequire(t, ctx, root,
			"data branch create table "+history+".prior from "+db+".before_rename")
		for _, snap := range []struct{ name, scope string }{
			{"issue29208_earlier_table", "table " + db + " before_rename"},
			{"issue29208_unrelated_table", "table " + db + " unrelated"},
			{"issue29208_account_scope", "account"},
			{"issue29208_current_db", "database " + db},
			{"issue29208_historical_db", "database " + history},
			{"issue29208_unrelated_db", "database " + unrelated},
		} {
			execSQLRequire(t, ctx, root, "create snapshot "+snap.name+" for "+snap.scope)
			defer issue29208Cleanup(t, root, "drop snapshot "+snap.name)
		}
		// Retire the branch and reuse its database name. The named snapshot
		// still contains the old branch even after its protect row is reclaimed.
		execSQLRequire(t, ctx, root, "drop table "+history+".prior")
		execSQLRequire(t, ctx, root, "create snapshot issue29208_empty_db for database "+history)
		defer issue29208Cleanup(t, root, "drop snapshot issue29208_empty_db")
		execSQLRequire(t, ctx, root, "drop database "+history)
		execSQLRequire(t, ctx, root, "create database "+history)
		execSQLRequire(t, ctx, root, "create snapshot issue29208_reused_db for database "+history)
		defer issue29208Cleanup(t, root, "drop snapshot issue29208_reused_db")
		execSQLRequire(t, ctx, root,
			"alter table "+db+".before_rename add column copy_id int default 11, algorithm=copy")
		execSQLRequire(t, ctx, root, "rename table "+db+".before_rename to "+db+".current_name")
		syncAuthenticatedClusterCommit(t, ctx, cluster)

		txn, err := worker.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer txn.Rollback()
		_, err = txn.ExecContext(ctx,
			"/* cloud_nonuser */ alter table "+db+".current_name add column work_id int default 12, algorithm=copy")
		require.NoError(t, err)
		owner := lockservice.GetLockServiceByServiceID(cn0.ServiceID())
		tableID := issue29208CatalogID(t, ctx, root, "mo_snapshots")
		for _, snapshot := range []string{"issue29208_unrelated_table", "issue29208_unrelated_db", "issue29208_empty_db", "issue29208_reused_db"} {
			require.NoError(t, issue29208ProbeCatalogLock(t, ctx, owner, tableID, snapshot, lock.LockMode_Exclusive),
				"%s must remain independent", snapshot)
		}
		for _, snapshot := range []string{"issue29208_earlier_table", "issue29208_account_scope", "issue29208_current_db", "issue29208_historical_db"} {
			err := issue29208ProbeCatalogLock(t, ctx, owner, tableID, snapshot, lock.LockMode_Exclusive)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "%s must remain protected: %v", snapshot, err)
		}
		const proof = "issue29208_snapshot_proof"
		execSQLRequire(t, ctx, root,
			"data branch create database "+proof+" from "+unrelated+" {snapshot='issue29208_unrelated_db'}")
		defer issue29208Cleanup(t, root, "drop database "+proof)
		var id int
		require.NoError(t, root.QueryRowContext(ctx, "select id from "+proof+".other").Scan(&id))
		require.Equal(t, 42, id)
		require.NoError(t, txn.Commit())

		const recovered = "issue29208_snapshot_recovered"
		execSQLRequire(t, ctx, root,
			"data branch create database "+recovered+" from "+history+" {snapshot='issue29208_historical_db'}")
		defer issue29208Cleanup(t, root, "drop database "+recovered)
		var historicalValue int
		require.NoError(t, root.QueryRowContext(ctx, "select v from "+recovered+".prior where id=1").Scan(&historicalValue))
		require.Equal(t, 7, historicalValue)
	})
}

func TestIssue29208HistoricalSnapshotKeepsLineage(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		sys := openIssue29715DB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { sys.Close() })
		for _, tc := range []struct {
			name, scope string
			explicit    bool
		}{
			{"explicit", "database", true},
			{"autocommit", "database", false},
			{"account", "account", false},
			{"cluster", "cluster", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				root := sys
				var worker *sql.DB
				if tc.explicit || tc.scope == "account" {
					account := "issue29208_historical_" + tc.name
					root = issue29208Tenant(t, ctx, sys, cluster, cn0, account)
					worker = issue29208OpenTenant(t, account, cn1)
				} else {
					worker = openIssue29715DB(t, cn1.GetServiceConfig().CN.Frontend.Port)
					defer worker.Close()
				}
				base := "issue29208_base_" + tc.name
				history := "issue29208_history_" + tc.name
				recovered := "issue29208_recovered_" + tc.name
				snapshot := "issue29208_only_history_" + tc.name
				execSQLRequire(t, ctx, root, "create database "+base)
				defer issue29208Cleanup(t, root, "drop database "+base)
				execSQLRequire(t, ctx, root, "create database "+history)
				execSQLRequire(t, ctx, root, "create table "+base+".source(id int primary key, v int)")
				execSQLRequire(t, ctx, root, "insert into "+base+".source values (1,7)")
				execSQLRequire(t, ctx, root, "data branch create table "+history+".prior from "+base+".source")
				execSQLRequire(t, ctx, root, "update "+history+".prior set v=8 where id=1")
				if !tc.explicit {
					// The snapshot will be younger than this generation, but its
					// branch still needs the earlier edge to reach the fork.
					execSQLRequire(t, ctx, root, "alter table "+base+".source modify column v int default 10, algorithm=copy")
				}
				scope := tc.scope
				if scope == "database" {
					scope += " " + history
				}
				execSQLRequire(t, ctx, root, "create snapshot "+snapshot+" for "+scope)
				defer issue29208Cleanup(t, root, "drop snapshot if exists "+snapshot)
				execSQLRequire(t, ctx, root, "drop database "+history)
				execSQLRequire(t, ctx, root, "insert into "+base+".source values (2,9)")
				syncAuthenticatedClusterCommit(t, ctx, cluster)

				alter := "/* cloud_nonuser */ alter table " + base + ".source modify column v int default 11, algorithm=copy"
				if tc.explicit {
					txn, err := worker.BeginTx(ctx, nil)
					require.NoError(t, err)
					defer txn.Rollback()
					_, err = txn.ExecContext(ctx, alter)
					require.NoError(t, err)
					require.NoError(t, txn.Commit())
				} else {
					execSQLRequire(t, ctx, worker, alter)
				}
				syncAuthenticatedClusterCommit(t, ctx, cluster)

				// Dropping an independent snapshot runs lineage compaction while
				// the named snapshot is the sole historical owner.
				execSQLRequire(t, ctx, root, "create table "+base+".control(id int primary key)")
				control := "issue29208_control_" + tc.name
				execSQLRequire(t, ctx, root, "create snapshot "+control+" for table "+base+" control")
				execSQLRequire(t, ctx, root, "drop snapshot "+control)

				execSQLRequire(t, ctx, root,
					"data branch create database "+recovered+" from "+history+" {snapshot='"+snapshot+"'}")
				defer issue29208Cleanup(t, root, "drop database if exists "+recovered)
				execSQLRequire(t, ctx, root, "data branch diff "+recovered+".prior against "+base+".source output count")
				execSQLRequire(t, ctx, root, "data branch merge "+recovered+".prior into "+base+".source")
				for _, row := range []struct{ id, value int }{{1, 8}, {2, 9}} {
					var value int
					require.NoError(t, root.QueryRowContext(ctx, "select v from "+base+".source where id=?", row.id).Scan(&value))
					require.Equal(t, row.value, value)
				}
				var replacementID uint64
				require.NoError(t, root.QueryRowContext(ctx,
					"select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='source'", base).Scan(&replacementID))
				execSQLRequire(t, ctx, root, "drop database "+recovered)
				if tc.scope != "database" {
					// This later cut still covers the account or cluster,
					// but the retired branch is no longer visible in it.
					later := snapshot + "_after_drop"
					execSQLRequire(t, ctx, root, "create snapshot "+later+" for "+tc.scope)
					defer issue29208Cleanup(t, root, "drop snapshot "+later)
				}
				execSQLRequire(t, ctx, root, "drop snapshot "+snapshot)
				var name string
				require.ErrorIs(t, sys.QueryRowContext(ctx,
					"select sname from mo_catalog.mo_snapshots where sname=?", databranchutils.BranchSnapshotName(replacementID)).Scan(&name), sql.ErrNoRows)
			})
		}
	})
}

func TestIssue29208CopyAlterMatchesTableSnapshotIdentity(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openIssue29715DB(t, cn.GetServiceConfig().CN.Frontend.Port)
		defer db.Close()
		const name = "issue29208_table_identity"
		execSQLRequire(t, ctx, db, "create database "+name)
		defer issue29208Cleanup(t, db, "drop database "+name)

		for _, recreated := range []bool{false, true} {
			table := "same_lineage"
			if recreated {
				table = "recreated"
			}
			t.Run(table, func(t *testing.T) {
				relation := name + "." + table
				snapshot := "issue29208_identity_" + table
				create := "create table " + relation + "(id int primary key, v int)"
				execSQLRequire(t, ctx, db, create)
				execSQLRequire(t, ctx, db, "insert into "+relation+" values(1,7)")
				execSQLRequire(t, ctx, db, "create snapshot "+snapshot+" for table "+name+" "+table)
				defer issue29208Cleanup(t, db, "drop snapshot "+snapshot)
				if recreated {
					execSQLRequire(t, ctx, db, "drop table "+relation)
					execSQLRequire(t, ctx, db, create)
					execSQLRequire(t, ctx, db, "insert into "+relation+" values(1,9)")
				} else {
					execSQLRequire(t, ctx, db, "alter table "+relation+" modify column v int default 9, algorithm=copy")
					newTable := table + "_renamed"
					execSQLRequire(t, ctx, db, "rename table "+relation+" to "+name+"."+newTable)
					relation = name + "." + newTable
				}

				_, err := db.ExecContext(ctx,
					"alter table "+relation+" drop column v, add column v int default 13, algorithm=copy")
				if recreated {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "data-branch lineage cannot drop and add column 'v'")
				}
				var value int
				require.NoError(t, db.QueryRowContext(ctx, "select v from "+relation+" where id=1").Scan(&value))
				if recreated {
					require.Equal(t, 13, value)
				} else {
					require.Equal(t, 7, value)
				}
				require.NoError(t, db.QueryRowContext(ctx,
					"select v from "+name+"."+table+" {snapshot='"+snapshot+"'} where id=1").Scan(&value))
				require.Equal(t, 7, value)
			})
		}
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
		root := openIssue29715DB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		defer root.Close()
		peer := openIssue29715DB(t, cn1.GetServiceConfig().CN.Frontend.Port)
		defer peer.Close()
		const db = "issue29208_publication_order"
		const snapshot = "issue29208_queued_snapshot"
		execSQLRequire(t, ctx, root, "create database "+db)
		defer issue29208Cleanup(t, root, "drop database "+db)
		defer issue29208Cleanup(t, root, "drop snapshot if exists "+snapshot)
		execSQLRequire(t, ctx, root, "create table "+db+".a(id int primary key)")
		execSQLRequire(t, ctx, root, "create table "+db+".b(id int primary key)")
		syncAuthenticatedClusterCommit(t, ctx, cluster)
		tableID := issue29208CatalogID(t, ctx, root, "mo_feature_registry")

		holder, err := root.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer holder.Rollback()
		_, err = holder.ExecContext(ctx, "/* cloud_nonuser */ alter table "+db+".a add column v int, algorithm=copy")
		require.NoError(t, err)
		service := issue29208SnapshotGateOwner(t, cluster, cn0.ServiceID(), tableID)

		publishCtx, stopPublish := context.WithCancel(ctx)
		defer stopPublish()
		published := make(chan error, 1)
		go func() {
			_, err := root.ExecContext(publishCtx, "create snapshot "+snapshot+" for database "+db)
			published <- err
		}()
		issue29208WaitForSnapshotGate(t, service, tableID, published)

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

func TestIssue29208ExclusivePublicationUpgrade(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		root := openIssue29715DB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		defer root.Close()
		peer := openIssue29715DB(t, cn1.GetServiceConfig().CN.Frontend.Port)
		defer peer.Close()
		const db = "issue29208_exclusive_gate"
		execSQLRequire(t, ctx, root, "create database "+db)
		defer issue29208Cleanup(t, root, "drop database "+db)
		execSQLRequire(t, ctx, root, "create table "+db+".reader(id int primary key)")
		execSQLRequire(t, ctx, root, "create table "+db+".writer(id int primary key)")
		execSQLRequire(t, ctx, root, "create table "+db+".parent(id int primary key)")
		execSQLRequire(t, ctx, root, "create table "+db+".child(id int primary key, pid int, foreign key(pid) references "+db+".parent(id))")
		syncAuthenticatedClusterCommit(t, ctx, cluster)
		tableID := issue29208CatalogID(t, ctx, root, "mo_feature_registry")

		reader, err := root.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer reader.Rollback()
		_, err = reader.ExecContext(ctx, "/* cloud_nonuser */ alter table "+db+".reader add column v int, algorithm=copy")
		require.NoError(t, err)
		writerConn, err := peer.Conn(ctx)
		require.NoError(t, err)
		defer writerConn.Close()
		_, err = writerConn.ExecContext(ctx, "use "+db)
		require.NoError(t, err)
		writer, err := writerConn.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer writer.Rollback()
		_, err = writer.ExecContext(ctx, "/* cloud_nonuser */ alter table "+db+".writer add column v int, algorithm=copy")
		require.NoError(t, err)
		service := issue29208SnapshotGateOwner(t, cluster, cn0.ServiceID(), tableID)

		upgradeCtx, stopUpgrade := context.WithCancel(ctx)
		defer stopUpgrade()
		upgraded := make(chan error, 1)
		go func() {
			_, err := writer.ExecContext(upgradeCtx, "/* cloud_nonuser */ alter table "+db+".child add column work_id int default 12, algorithm=copy")
			upgraded <- err
		}()
		issue29208WaitForSnapshotGate(t, service, tableID, upgraded)
		require.NoError(t, reader.Commit())
		select {
		case err := <-upgraded:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		err = issue29208ProbeCatalogLock(t, ctx, service, tableID, "SNAPSHOT", lock.LockMode_Shared)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "new readers must wait for the exclusive publisher: %v", err)
		require.NoError(t, writer.Commit())
		execSQLRequire(t, ctx, root, "insert into "+db+".parent values (1)")
		execSQLRequire(t, ctx, root, "insert into "+db+".child(id,pid) values (1,1)")
		_, err = root.ExecContext(ctx, "insert into "+db+".child(id,pid) values (2,2)")
		require.ErrorContains(t, err, "foreign key constraint")
		var workID int
		require.NoError(t, root.QueryRowContext(ctx, "select work_id from "+db+".child where id=1").Scan(&workID))
		require.Equal(t, 12, workID)
	})
}

func issue29208SnapshotGateOwner(t *testing.T, cluster embed.Cluster, readerCN string, tableID uint64) lockservice.LockService {
	t.Helper()
	reader := lockservice.GetLockServiceByServiceID(readerCN)
	bind, err := reader.GetLockTableBind(0, tableID)
	require.NoError(t, err)
	var owner lockservice.LockService
	cluster.ForeachServices(func(cn embed.ServiceOperator) bool {
		if cn.ServiceType() == metadata.ServiceType_CN {
			service := lockservice.GetLockServiceByServiceID(cn.ServiceID())
			if service.GetServiceID() == bind.ServiceID {
				owner = service
				return false
			}
		}
		return true
	})
	require.NotNil(t, owner, "no fixture CN owns the SNAPSHOT gate")
	return owner
}

func issue29208WaitForSnapshotGate(t *testing.T, service lockservice.LockService, tableID uint64, done <-chan error) {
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
			t.Fatalf("statement exited before waiting on the publication gate: %v", err)
		case <-timer.C:
			t.Fatal("statement did not wait on the SNAPSHOT row")
		case <-tick.C:
			var waiting bool
			service.IterLocks(func(id uint64, rows [][]byte, entry lockservice.Lock) bool {
				if id == tableID && !entry.IsRangeLock() && bytes.Equal(rows[0], key.Bytes()) {
					entry.IterWaiters(func(lock.WaitTxn) bool {
						waiting = true
						return true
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

func issue29208CatalogID(t *testing.T, ctx context.Context, db *sql.DB, name string) uint64 {
	t.Helper()
	var tableID uint64
	require.NoError(t, db.QueryRowContext(ctx,
		"select rel_id from mo_catalog.mo_tables where reldatabase='mo_catalog' and relname=?", name).Scan(&tableID))
	return tableID
}

func issue29208ProbeCatalogLock(t *testing.T, ctx context.Context, service lockservice.LockService, tableID uint64, name string, mode lock.LockMode) error {
	t.Helper()
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeStringType([]byte(name))
	probe := uuid.New()
	_, err := service.Lock(ctx, tableID, [][]byte{packer.Bytes()}, probe[:], lock.LockOptions{
		Granularity: lock.Granularity_Row,
		Mode:        mode,
		Policy:      lock.WaitPolicy_FastFail,
	}.WithExactRows())
	require.NoError(t, service.Unlock(ctx, probe[:], timestamp.Timestamp{}))
	return err
}

// A snapshot of the old database must not own a later database with the
// same name, while it must still protect successive COPY generations.
func TestIssue29208CopyAlterMatchesDatabaseSnapshotIdentity(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		sys := openIssue29715DB(t, cn.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { sys.Close() })
		const account = "issue29208_database_owner"
		execSQLRequire(t, ctx, sys, "create account "+account+" admin_name 'admin' identified by '111'")
		t.Cleanup(func() { issue29208Cleanup(t, sys, "drop account "+account) })
		db := issue29208OpenTenant(t, account, cn)
		const database = "issue29208_database_identity"
		const relation = database + ".items"
		const snapshot = "issue29208_old_database"
		const create = "create table " + relation + "(id int primary key, v int)"
		const replace = "alter table " + relation + " drop column v, add column v int default 13, algorithm=copy"
		execSQLRequire(t, ctx, db, "create database "+database)
		defer issue29208Cleanup(t, db, "drop database if exists "+database)
		execSQLRequire(t, ctx, db, create)
		execSQLRequire(t, ctx, db, "insert into "+relation+" values (1,7)")
		execSQLRequire(t, ctx, db, "create snapshot "+snapshot+" for database "+database)
		defer issue29208Cleanup(t, db, "drop snapshot "+snapshot)
		execSQLRequire(t, ctx, db, "alter table "+relation+" modify column v int default 9, algorithm=copy")
		_, err = db.ExecContext(ctx, replace)
		require.ErrorContains(t, err, "data-branch lineage cannot drop and add column 'v'")

		execSQLRequire(t, ctx, db, "drop database "+database)
		execSQLRequire(t, ctx, db, "create database "+database)
		execSQLRequire(t, ctx, db, create)
		execSQLRequire(t, ctx, db, "insert into "+relation+" values (1,11)")
		execSQLRequire(t, ctx, db, replace)

		var value int
		require.NoError(t, db.QueryRowContext(ctx, "select v from "+relation+" where id=1").Scan(&value))
		require.Equal(t, 13, value)
		require.NoError(t, db.QueryRowContext(ctx, "select v from "+relation+" {snapshot='"+snapshot+"'} where id=1").Scan(&value))
		require.Equal(t, 7, value)
	})
}

func TestIssue29208CopyAlterChecksSnapshotTableMembership(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		sys := openIssue29715DB(t, cn.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { sys.Close() })
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const account = "issue29208_snapshot_membership"
		execSQLRequire(t, ctx, sys, "create account "+account+" admin_name 'admin' identified by '111'")
		t.Cleanup(func() { issue29208Cleanup(t, sys, "drop account "+account) })
		tenant := issue29208OpenTenant(t, account, cn)

		for _, scope := range []string{"database", "account", "cluster"} {
			t.Run(scope, func(t *testing.T) {
				db := tenant
				if scope == "cluster" {
					db = sys
				}
				database := "issue29208_membership_" + scope
				snapshot := "issue29208_cut_" + scope
				original := database + ".items"
				late := database + ".later"
				create := func(relation string) {
					t.Helper()
					execSQLRequire(t, ctx, db, "create table "+relation+"(id int primary key, v int)")
					execSQLRequire(t, ctx, db, "insert into "+relation+" values (1,7)")
				}
				replace := func(relation string) string {
					return "alter table " + relation + " drop column v, add column v int default 13, algorithm=copy"
				}
				assertValue := func(relation string, want int) {
					t.Helper()
					var value int
					require.NoError(t, db.QueryRowContext(ctx, "select v from "+relation+" where id=1").Scan(&value))
					require.Equal(t, want, value)
				}
				execSQLRequire(t, ctx, db, "create database "+database)
				defer issue29208Cleanup(t, db, "drop database if exists "+database)
				create(original)
				target := scope
				if scope == "database" {
					target += " " + database
				}
				execSQLRequire(t, ctx, db, "create snapshot "+snapshot+" for "+target)
				defer issue29208Cleanup(t, db, "drop snapshot "+snapshot)
				execSQLRequire(t, ctx, db, "alter table "+original+" modify column v int default 9, algorithm=copy")
				_, err := db.ExecContext(ctx, replace(original))
				require.ErrorContains(t, err, "data-branch lineage cannot drop and add column 'v'")

				create(late)
				txn, err := db.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer txn.Rollback()
				_, err = txn.ExecContext(ctx, "/* cloud_nonuser */ "+replace(late))
				require.NoError(t, err)
				require.NoError(t, txn.Commit())
				assertValue(late, 13)

				execSQLRequire(t, ctx, db, "drop table "+original)
				create(original)
				execSQLRequire(t, ctx, db, replace(original))
				assertValue(original, 13)
				assertValue(original+" {snapshot='"+snapshot+"'}", 7)
			})
		}
	})
}
