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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func partitionLifecycleDB(t *testing.T, cluster Cluster) (*sql.DB, context.Context) {
	t.Helper()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, db.Close())
	})
	return db, ctx
}

func partitionLifecycleExec(t *testing.T, ctx context.Context, db *sql.DB, stmt string) {
	t.Helper()
	_, err := db.ExecContext(ctx, stmt)
	require.NoError(t, err, stmt)
}

func partitionLifecycleCleanup(t *testing.T, ctx context.Context, db *sql.DB, stmt string) {
	t.Helper()
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		_, err := db.ExecContext(cleanup, stmt)
		assert.NoError(t, err, stmt)
	})
}

func TestHashKeyPartitionGrowthReplacementCatalogWire(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		t.Run("catalog", func(t *testing.T) {
			db, ctx := partitionLifecycleDB(t, cluster)
			exec := func(stmt string) { partitionLifecycleExec(t, ctx, db, stmt) }
			exec("create database partition_replacement_catalog")
			partitionLifecycleCleanup(t, ctx, db, "drop database partition_replacement_catalog")
			exec("create table partition_replacement_catalog.root (id int primary key)")
			var rootID uint64
			require.NoError(t, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase='partition_replacement_catalog' and relname='root'").Scan(&rootID))
			for _, tc := range []struct{ table, method string }{{"h", "hash(id)"}, {"k", "key(id)"}} {
				t.Run(tc.table, func(t *testing.T) {
					exec := func(stmt string) { partitionLifecycleExec(t, ctx, db, stmt) }
					name := "partition_replacement_catalog." + tc.table
					exec("create table " + name + " (id int primary key) partition by " + tc.method + " partitions 2")
					exec("insert into " + name + " values (1), (2), (3)")
					pub := "partition_replacement_" + tc.table
					exec("create publication " + pub + " database partition_replacement_catalog table " + tc.table + " account all")
					partitionLifecycleCleanup(t, ctx, db, "drop publication "+pub)
					var logicalID uint64
					require.NoError(t, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase='partition_replacement_catalog' and relname=?", tc.table).Scan(&logicalID))
					// Install the same persisted origin mapping consumed by DROP. The
					// physical replacement must preserve the live logical identity.
					cn, err := cluster.GetCNService(0)
					require.NoError(t, err)
					internal := cn.RawService().(cnservice.Service).GetSQLExecutor()
					origin, err := internal.Exec(ctx, fmt.Sprintf("insert into mo_catalog.mo_branch_restore_origin values (%d,%d)", logicalID, rootID),
						executor.Options{}.WithAccountID(catalog.System_Account).WithWaitCommittedLogApplied())
					require.NoError(t, err)
					origin.Close()
					check := func() {
						var list string
						require.NoError(t, db.QueryRowContext(ctx, "select coalesce(max(table_list), '') from mo_catalog.mo_pubs where pub_name=?", pub).Scan(&list))
						assert.Equal(t, tc.table, list, "published table membership must survive replacement")
						var origins int
						require.NoError(t, db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_branch_restore_origin where logical_id=? and root_logical_id=?", logicalID, rootID).Scan(&origins))
						assert.Equal(t, 1, origins, "branch restore origin must survive replacement")
						var n int
						require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+name).Scan(&n))
						require.Equal(t, 3, n)
					}
					check()
					exec("alter table " + name + " add partition partitions 2")
					check()
					exec("alter table " + name + " coalesce partition 1")
					check()
				})
			}
		})
	})
}

func TestHashKeyPartitionGrowthRoleRuleWire(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		t.Run("active rule", func(t *testing.T) {
			db, ctx := partitionLifecycleDB(t, cluster)
			exec := func(stmt string) { partitionLifecycleExec(t, ctx, db, stmt) }
			exec("create database partition_replacement_rule")
			partitionLifecycleCleanup(t, ctx, db, "drop database partition_replacement_rule")
			exec("create table partition_replacement_rule.policy (id int primary key)")
			exec("create role partition_replacement_reader")
			partitionLifecycleCleanup(t, ctx, db, "drop role partition_replacement_reader")
			exec("alter role partition_replacement_reader add rule 'select * from partition_replacement_rule.policy' on table partition_replacement_rule.policy")
			partitionLifecycleCleanup(t, ctx, db, "alter role partition_replacement_reader drop rule on table partition_replacement_rule.policy")
			_, renameErr := db.ExecContext(ctx, "rename table partition_replacement_rule.policy to partition_replacement_rule.policy_renamed")
			require.ErrorContains(t, renameErr, "while any role rewrite rules exist")
			for _, tc := range []struct{ table, method string }{{"h", "hash(id)"}, {"k", "key(id)"}} {
				t.Run(tc.table, func(t *testing.T) {
					verifyPartitionLifecycleResize(t, ctx, db, "partition_replacement_rule."+tc.table, tc.method)
				})
			}
			var n int
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_role_rule where rule_name='partition_replacement_rule.policy'").Scan(&n))
			require.Equal(t, 1, n)
		})
	})
}

func verifyPartitionLifecycleResize(t *testing.T, ctx context.Context, db *sql.DB, name, method string) {
	t.Helper()
	exec := func(stmt string) { partitionLifecycleExec(t, ctx, db, stmt) }
	exec("create table " + name + " (id int primary key) partition by " + method + " partitions 2")
	exec("insert into " + name + " values (1), (2), (3)")
	for _, change := range []struct {
		clause     string
		partitions int
	}{
		{"add partition partitions 2", 4}, {"coalesce partition 1", 3},
	} {
		exec("alter table " + name + " " + change.clause)
		var n int
		require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+name+" where id in (1,2,3)").Scan(&n))
		require.Equal(t, 3, n)
		schema, table, _ := strings.Cut(name, ".")
		require.NoError(t, db.QueryRowContext(ctx, "select count(*) from information_schema.partitions where table_schema=? and table_name=?", schema, table).Scan(&n))
		require.Equal(t, change.partitions, n)
	}
}

func TestHashKeyPartitionGrowthNonRCRenameWire(t *testing.T) {
	for _, mode := range []txn.TxnMode{txn.TxnMode_Pessimistic, txn.TxnMode_Optimistic} {
		t.Run(mode.String(), func(t *testing.T) {
			require.NoError(t, CloseBaseClusterTests())
			require.NoError(t, CloseSingleCNBaseClusterTests())
			cluster, err := StartTestCluster(WithCNCount(1), WithPreStart(func(s ServiceOperator) {
				adjustBasicClusterService(s)
				if s.ServiceType() == metadata.ServiceType_CN {
					s.Adjust(func(cfg *ServiceConfig) {
						cfg.CN.Txn.Mode = mode.String()
						cfg.CN.Txn.Isolation = txn.TxnIsolation_SI.String()
					})
				}
			}))
			if cluster != nil {
				t.Cleanup(func() { assert.NoError(t, cluster.Close()) })
			}
			require.NoError(t, err)
			db, ctx := partitionLifecycleDB(t, cluster)
			partitionLifecycleExec(t, ctx, db, "create database partition_replacement_si")
			partitionLifecycleCleanup(t, ctx, db, "drop database partition_replacement_si")
			verifyPartitionLifecycleResize(t, ctx, db, "partition_replacement_si.h", "hash(id)")
			verifyPartitionLifecycleResize(t, ctx, db, "partition_replacement_si.k", "key(id)")
		})
	}
}

func TestHashKeyPartitionGrowthSnapshotLifecycleWire(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		t.Run("snapshot owns gate", func(t *testing.T) {
			db, ctx := partitionLifecycleDB(t, cluster)
			exec := func(stmt string) { partitionLifecycleExec(t, ctx, db, stmt) }
			exec("create database partition_resize_lifecycle")
			partitionLifecycleCleanup(t, ctx, db, "drop database partition_resize_lifecycle")
			exec("create table partition_resize_lifecycle.h (id int primary key) partition by hash(id) partitions 2")
			exec("insert into partition_resize_lifecycle.h values (1),(2)")
			exec("create database partition_snapshot_lifecycle")
			partitionLifecycleCleanup(t, ctx, db, "drop database partition_snapshot_lifecycle")
			exec("create table partition_snapshot_lifecycle.other (id int primary key)")
			var registryID uint64
			require.NoError(t, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase='mo_catalog' and relname='mo_feature_registry' and account_id=0").Scan(&registryID))
			cn, err := cluster.GetCNService(0)
			require.NoError(t, err)
			svc := lockservice.GetLockServiceByServiceID(cn.ServiceID())
			require.NotNil(t, svc)
			for i, clause := range []string{"add partition partitions 2", "coalesce partition 1"} {
				t.Run(clause, func(t *testing.T) {
					snapshot := fmt.Sprintf("partition_resize_gate_%d", i)
					partitionLifecycleExec(t, ctx, db, fmt.Sprintf("insert into partition_snapshot_lifecycle.other values (%d)", i+1))
					held, release := make(chan struct{}), make(chan struct{})
					var fired atomic.Bool
					var unblock sync.Once
					resume := func() { unblock.Do(func() { close(release) }) }
					restore := frontend.SetLifecycleAdmissionLockEventHookForTest(func(label string, acquired bool) {
						if acquired && strings.HasPrefix(label, catalog.MO_FEATURE_REGISTRY+"#") && fired.CompareAndSwap(false, true) {
							close(held)
							select {
							case <-release:
							case <-ctx.Done():
							}
						}
					})
					defer restore()
					opCtx, cancel := context.WithCancel(ctx)
					var running sync.WaitGroup
					defer func() { resume(); cancel(); running.Wait() }()
					snapshotResult := make(chan error, 1)
					running.Go(func() {
						_, err := db.ExecContext(opCtx, "create snapshot "+snapshot+" for database partition_snapshot_lifecycle")
						snapshotResult <- err
					})
					select {
					case <-held:
					case err := <-snapshotResult:
						t.Fatalf("snapshot did not acquire lifecycle gate: %v", err)
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					resizeDone := make(chan struct{})
					var resizeErr error
					running.Go(func() {
						_, resizeErr = db.ExecContext(opCtx, "alter table partition_resize_lifecycle.h "+clause)
						close(resizeDone)
					})
					var waited bool
					require.Eventually(t, func() bool {
						select {
						case <-resizeDone:
							return true
						default:
						}
						svc.IterLocks(func(tableID uint64, _ [][]byte, held lockservice.Lock) bool {
							if tableID == registryID {
								held.IterWaiters(func(_ lock.WaitTxn) bool { waited = true; return false })
							}
							return !waited
						})
						return waited
					}, 30*time.Second, 10*time.Millisecond)
					ddlResult := make(chan error, 1)
					running.Go(func() {
						_, err := db.ExecContext(opCtx, "truncate table partition_snapshot_lifecycle.other")
						ddlResult <- err
					})
					resume()
					require.NoError(t, <-snapshotResult)
					partitionLifecycleCleanup(t, ctx, db, "drop snapshot "+snapshot)
					<-resizeDone
					require.True(t, waited, "resize returned before waiting on the held snapshot gate: %v", resizeErr)
					require.NoError(t, resizeErr)
					require.NoError(t, <-ddlResult)
					var n int
					require.NoError(t, db.QueryRowContext(ctx, "select count(*) from partition_resize_lifecycle.h").Scan(&n))
					require.Equal(t, 2, n)
					require.NoError(t, db.QueryRowContext(ctx, "select count(*) from information_schema.partitions where table_schema='partition_resize_lifecycle' and table_name='h'").Scan(&n))
					require.Equal(t, 4-i, n)
					require.NoError(t, db.QueryRowContext(ctx, "select count(*) from partition_snapshot_lifecycle.other").Scan(&n))
					require.Zero(t, n)
					require.NoError(t, db.QueryRowContext(ctx, fmt.Sprintf("select count(*) from partition_snapshot_lifecycle.other{snapshot='%s'} where id=%d", snapshot, i+1)).Scan(&n))
					require.Equal(t, 1, n)
				})
			}
		})
	})
}

func TestHashKeyPartitionGrowthBranchLineageWire(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		for _, method := range []string{"hash", "key"} {
			for _, target := range []string{"src", "forked"} {
				t.Run(method+"/"+target, func(t *testing.T) {
					db, ctx := partitionLifecycleDB(t, cluster)
					schema := "partition_lineage_" + method + "_" + target
					exec := func(stmt string) { partitionLifecycleExec(t, ctx, db, stmt) }
					exec("create database " + schema)
					partitionLifecycleCleanup(t, ctx, db, "drop database "+schema)
					src, fork := schema+".src", schema+".forked"
					exec("create table " + src + " (id int primary key, v int) partition by " + method + "(id) partitions 2")
					exec("insert into " + src + " values (1,10),(2,20),(3,30)")
					exec("data branch create table " + fork + " from " + src)
					exec("update " + fork + " set v=11 where id=1")
					count := func(query string, args ...any) int {
						t.Helper()
						var n int
						require.NoError(t, db.QueryRowContext(ctx, query, args...).Scan(&n), query)
						return n
					}
					id := func(table string) uint64 {
						t.Helper()
						var id uint64
						require.NoError(t, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase=? and relname=?", schema, table).Scan(&id))
						return id
					}
					diff := "data branch diff " + fork + " against " + src + " output count"
					require.Equal(t, 1, count(diff))
					forkIDs := []uint64{id("forked")}
					oldID := id(target)
					for i, clause := range []string{"add partition partitions 1", "coalesce partition 1", "add partition partitions 1"} {
						exec("alter table " + schema + "." + target + " " + clause)
						newID := id(target)
						require.NotEqual(t, oldID, newID)
						level := "alter"
						if target == "forked" {
							level = "alter:table"
							forkIDs = append(forkIDs, newID)
						}
						assert.Equal(t, 1, count("select count(*) from mo_catalog.mo_branch_metadata where table_id=? and p_table_id=? and level=? and not table_deleted", newID, oldID, level), clause)
						assert.Zero(t, count("select count(*) from mo_catalog.mo_branch_metadata where table_id=? and not table_deleted", oldID), clause)
						if i > 0 || target == "forked" {
							assert.Equal(t, 1, count("select count(*) from mo_catalog.mo_branch_metadata where table_id=? and table_deleted", oldID), clause)
						}
						assert.Equal(t, 1, count("select count(*) from mo_catalog.mo_snapshots s join mo_catalog.mo_branch_metadata m on s.ts=m.clone_ts where s.sname=? and s.obj_id=? and m.table_id=?", databranchutils.BranchSnapshotName(newID), oldID, newID), clause)
						var changes int
						if assert.NoError(t, db.QueryRowContext(ctx, diff).Scan(&changes), clause) {
							assert.Equal(t, 1, changes, clause)
						}
						oldID = newID
					}
					exec("drop table " + fork)
					for _, childID := range forkIDs {
						assert.Zero(t, count("select count(*) from mo_catalog.mo_branch_metadata where table_id=? and not table_deleted", childID))
						assert.Zero(t, count("select count(*) from mo_catalog.mo_snapshots where sname=?", databranchutils.BranchSnapshotName(childID)))
					}
				})
			}
		}
	})
}

func TestHashKeyPartitionGrowthBranchLineageRollbackWire(t *testing.T) {
	// An earlier test may own the active fault map. Preserve it in that case.
	if !fault.Status() {
		t.Run("fault_initially_disabled", func(t *testing.T) {
			runHashKeyPartitionGrowthBranchLineageRollbackWire(t)
			require.False(t, fault.Status())
		})
	}
	t.Run("fault_already_enabled", func(t *testing.T) {
		if fault.Enable() {
			defer fault.Disable()
		}
		require.True(t, fault.Status())
		runHashKeyPartitionGrowthBranchLineageRollbackWire(t)
		require.True(t, fault.Status())
	})
}

func runHashKeyPartitionGrowthBranchLineageRollbackWire(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(cluster Cluster) {
		db, ctx := partitionLifecycleDB(t, cluster)
		exec := func(stmt string) { partitionLifecycleExec(t, ctx, db, stmt) }
		const schema = "partition_lineage_rollback"
		exec("create database " + schema)
		partitionLifecycleCleanup(t, ctx, db, "drop database "+schema)
		exec("create table " + schema + ".src (id int primary key, v int) partition by hash(id) partitions 2")
		exec("insert into " + schema + ".src values (1,10),(2,20)")
		exec("data branch create table " + schema + ".forked from " + schema + ".src")
		exec("update " + schema + ".forked set v=11 where id=1")
		var oldID, snapshotID uint64
		const forkIDSQL = "select rel_id from mo_catalog.mo_tables where reldatabase='partition_lineage_rollback' and relname='forked'"
		require.NoError(t, db.QueryRowContext(ctx, forkIDSQL).Scan(&oldID))
		require.NoError(t, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase='mo_catalog' and relname='mo_snapshots' and account_id=0").Scan(&snapshotID))
		// Fail the protective snapshot insert after its successor metadata edge
		// has been staged. The physical swap and both catalog writes must roll back.
		const injected = "partition lineage snapshot write rejected"
		const resize = "alter table " + schema + ".forked add partition partitions 1"
		func() {
			if fault.Enable() {
				defer fault.Disable()
			}
			require.NoError(t, fault.AddFaultPoint(ctx, objectio.FJ_CNWorkspaceWriteTargetTable, ":::", "echo", int64(snapshotID), "", false))
			defer func() {
				removed, err := fault.RemoveFaultPoint(ctx, objectio.FJ_CNWorkspaceWriteTargetTable)
				assert.NoError(t, err)
				assert.True(t, removed)
			}()
			require.NoError(t, fault.AddFaultPoint(ctx, objectio.FJ_CNWorkspaceWriteFailed, ":::", "echo", 0, injected, false))
			defer func() {
				removed, err := fault.RemoveFaultPoint(ctx, objectio.FJ_CNWorkspaceWriteFailed)
				assert.NoError(t, err)
				assert.True(t, removed)
			}()
			_, err := db.ExecContext(ctx, resize)
			require.ErrorContains(t, err, injected)
		}()
		var currentID uint64
		require.NoError(t, db.QueryRowContext(ctx, forkIDSQL).Scan(&currentID))
		require.Equal(t, oldID, currentID)
		var count int
		require.NoError(t, db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_branch_metadata where table_id=? and not table_deleted", oldID).Scan(&count))
		require.Equal(t, 1, count)
		require.NoError(t, db.QueryRowContext(ctx, "select count(*) from mo_catalog.mo_branch_metadata where p_table_id=?", oldID).Scan(&count))
		require.Zero(t, count)
		require.NoError(t, db.QueryRowContext(ctx, "select count(*) from information_schema.partitions where table_schema=? and table_name='forked'", schema).Scan(&count))
		require.Equal(t, 2, count)
		diff := "data branch diff " + schema + ".forked against " + schema + ".src output count"
		require.NoError(t, db.QueryRowContext(ctx, diff).Scan(&count))
		require.Equal(t, 1, count)
		exec(resize)
		require.NoError(t, db.QueryRowContext(ctx, diff).Scan(&count))
		require.Equal(t, 1, count)
	})
}
