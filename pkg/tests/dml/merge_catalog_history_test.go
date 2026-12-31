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

package dml

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
)

func TestDataBranchMergeWithCheckpointCatalog(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		// Each checkpoint scenario gets its own budget, including the initial
		// setup. A slow sibling must not shorten the next MERGE's deadline.
		scenarioContext := func(t *testing.T) context.Context {
			ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), catalog.System_Account), 3*time.Minute)
			t.Cleanup(cancel)
			return ctx
		}
		ctx := scenarioContext(t)
		db := openRetestSQLDB(t, c)
		defer db.Close()
		db.SetMaxOpenConns(1)
		cleanup := func(t *testing.T, stmt string) {
			t.Helper()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			execSQLDB(t, ctx, db, stmt)
		}
		execSQLDB(t, ctx, db, "set role moadmin")

		beforeCreate := types.BuildTS(time.Now().UnixNano(), 0)
		dbName := strings.ToLower(testutils.GetDatabaseName(t))
		execSQLDB(t, ctx, db, fmt.Sprintf("create database `%s`", dbName))
		execSQLDB(t, ctx, db, fmt.Sprintf("use `%s`", dbName))
		defer cleanupTestDatabases(t, db, dbName)

		execSQLDB(t, ctx, db, "create table customers (id int primary key, name varchar(32))")
		execSQLDB(t, ctx, db, "insert into customers values (1,'汉德'),(2,'two'),(3,'three'),(4,'four'),(5,'five'),(6,'six')")
		execSQLDB(t, ctx, db, "data branch create table preview from customers")
		execSQLDB(t, ctx, db, "update preview set name='汉得' where id=1")
		// Persist unrelated catalog insertions and deletions alongside the branch.
		execSQLDB(t, ctx, db, "create table a_unrelated (id int primary key)")
		execSQLDB(t, ctx, db, "create table z_unrelated (id int primary key)")
		execSQLDB(t, ctx, db, "drop table a_unrelated")
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		stateStart := checkpointAndTruncateCatalog(t, cn, ctx, db)
		require.True(t, stateStart.GT(&beforeCreate), "the catalog history must require snapshot recovery")

		start := time.Now()
		execSQLDB(t, ctx, db, "data branch merge preview into customers when conflict skip")
		t.Logf("six-row customer rename with checkpoint catalog: %s", time.Since(start))
		want := [][]string{{"1", "汉得"}, {"2", "two"}, {"3", "three"}, {"4", "four"}, {"5", "five"}, {"6", "six"}}
		require.Equal(t, want, queryStringRows(t, ctx, db, "select id,name from customers order by id"))
		// Repeating the merge must preserve every row and the applied data.
		execSQLDB(t, ctx, db, "data branch merge preview into customers when conflict skip")
		require.Equal(t, want, queryStringRows(t, ctx, db, "select id,name from customers order by id"))

		// Catalog pruning must not change row-level conflict, insert or delete semantics.
		execSQLDB(t, ctx, db, "data branch create table edits from customers")
		execSQLDB(t, ctx, db, "update edits set name='branch' where id=2")
		execSQLDB(t, ctx, db, "update customers set name='main' where id=2")
		// An ALTER replaces the catalog row for the same table. The main
		// change before that rewrite must remain in the conflict window.
		execSQLDB(t, ctx, db, "alter table customers comment 'changed after the fork'")
		execSQLDB(t, ctx, db, "delete from edits where id=3")
		execSQLDB(t, ctx, db, "insert into edits values (7,'seven')")
		execSQLDB(t, ctx, db, "data branch merge edits into customers when conflict skip")
		require.Equal(t, [][]string{{"1", "汉得"}, {"2", "main"}, {"4", "four"}, {"5", "five"}, {"6", "six"}, {"7", "seven"}},
			queryStringRows(t, ctx, db, "select id,name from customers order by id"))

		t.Run("merge preserves writes before a branch rename", func(t *testing.T) {
			ctx := scenarioContext(t)
			execSQLDB(t, ctx, db, "data branch create table revised from customers")
			execSQLDB(t, ctx, db, "update revised set name='before rename' where id=4")
			const tableID = "select rel_id from mo_catalog.mo_tables where reldatabase=database()"
			original := queryStringRows(t, ctx, db, tableID+" and relname='revised'")
			require.Len(t, original, 1)
			execSQLDB(t, ctx, db, "rename table revised to renamed")
			require.Equal(t, original, queryStringRows(t, ctx, db, tableID+" and relname='renamed'"))
			execSQLDB(t, ctx, db, "update renamed set name='after rename' where id=5")

			elapsed, replayStalled, err := mergeWithCatalogReplayBlocked(t, c, ctx, db, dbName,
				"data branch merge renamed into customers when conflict skip")
			t.Logf("renamed branch MERGE took %s; catalog replay stalled=%v; error=%v", elapsed, replayStalled, err)
			require.NoError(t, err)
			require.False(t, replayStalled)
			require.Equal(t, [][]string{{"4", "before rename"}, {"5", "after rename"}},
				queryStringRows(t, ctx, db, "select id,name from customers where id in (4,5) order by id"))
		})

		t.Run("merge preserves writes from a dropped intermediate branch", func(t *testing.T) {
			ctx := scenarioContext(t)
			execSQLDB(t, ctx, db, "create table root_branch (id int primary key, v int)")
			execSQLDB(t, ctx, db, "insert into root_branch values (1,10),(2,20)")
			execSQLDB(t, ctx, db, "data branch create table intermediate from root_branch")
			execSQLDB(t, ctx, db, "update intermediate set v=11 where id=1")
			execSQLDB(t, ctx, db, "rename table intermediate to obsolete_branch")
			execSQLDB(t, ctx, db, "data branch create table leaf_branch from obsolete_branch")
			execSQLDB(t, ctx, db, "update leaf_branch set v=22 where id=2")
			var intermediateID uint64
			require.NoError(t, db.QueryRowContext(ctx,
				"select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='obsolete_branch'").Scan(&intermediateID))
			execSQLDB(t, ctx, db, "data branch delete table obsolete_branch")
			require.Equal(t, [][]string{{"deleted"}}, queryStringRows(t, ctx, db,
				fmt.Sprintf("select 'deleted' from mo_catalog.mo_branch_metadata where table_id=%d and table_deleted", intermediateID)))

			elapsed, replayStalled, err := mergeWithCatalogReplayBlocked(t, c, ctx, db, dbName,
				"data branch merge leaf_branch into root_branch when conflict skip")
			t.Logf("merge across a dropped branch took %s; catalog replay stalled=%v; error=%v", elapsed, replayStalled, err)
			require.NoError(t, err)
			require.False(t, replayStalled)
			require.Equal(t, [][]string{{"1", "11"}, {"2", "22"}},
				queryStringRows(t, ctx, db, "select id,v from root_branch order by id"))
		})

		t.Run("merge through a branch committed with its parent", func(t *testing.T) {
			ctx := scenarioContext(t)
			execSQLDB(t, ctx, db, "begin")
			defer cleanup(t, "rollback")
			execSQLDB(t, ctx, db, "create table new_parent (id int primary key, v int)")
			execSQLDB(t, ctx, db, "insert into new_parent values (1,10),(2,20)")
			execSQLDB(t, ctx, db, "data branch create table new_child from new_parent")
			execSQLDB(t, ctx, db, "commit")

			execSQLDB(t, ctx, db, "rename table new_parent to committed_parent")
			execSQLDB(t, ctx, db, "update new_child set v=11 where id=1")
			execSQLDB(t, ctx, db, "data branch create table new_grandchild from new_child")
			execSQLDB(t, ctx, db, "update new_grandchild set v=22 where id=2")
			elapsed, replayStalled, err := mergeWithCatalogReplayBlocked(t, c, ctx, db, dbName,
				"data branch merge new_grandchild into committed_parent when conflict skip")
			t.Logf("merge across a co-committed parent took %s; catalog replay stalled=%v; error=%v", elapsed, replayStalled, err)
			require.NoError(t, err)
			require.False(t, replayStalled)
			require.Equal(t, [][]string{{"1", "11"}, {"2", "22"}},
				queryStringRows(t, ctx, db, "select id,v from committed_parent order by id"))
		})

		t.Run("merge unrelated tables with rewritten catalog rows", func(t *testing.T) {
			ctx := scenarioContext(t)
			execSQLDB(t, ctx, db, "create table independent_dst (id int primary key, v int)")
			execSQLDB(t, ctx, db, "insert into independent_dst values (1,10),(2,20)")
			execSQLDB(t, ctx, db, "alter table independent_dst comment 'rewritten target'")
			execSQLDB(t, ctx, db, "create table independent_src (id int primary key, v int)")
			execSQLDB(t, ctx, db, "insert into independent_src values (1,11),(3,30)")
			execSQLDB(t, ctx, db, "alter table independent_src comment 'rewritten source'")

			elapsed, replayStalled, err := mergeWithCatalogReplayBlocked(t, c, ctx, db, dbName,
				"data branch merge independent_src into independent_dst when conflict skip")
			t.Logf("unrelated tables MERGE took %s; catalog replay stalled=%v; error=%v", elapsed, replayStalled, err)
			require.NoError(t, err)
			require.False(t, replayStalled)
			require.Equal(t, [][]string{{"1", "10"}, {"2", "20"}, {"3", "30"}},
				queryStringRows(t, ctx, db, "select id,v from independent_dst order by id"))
		})

		t.Run("merge an ancestor snapshot that predates the fork", func(t *testing.T) {
			ctx := scenarioContext(t)
			execSQLDB(t, ctx, db, "create table old_ancestor (id int primary key, v int)")
			execSQLDB(t, ctx, db, "insert into old_ancestor values (1,10)")
			execSQLDB(t, ctx, db, "alter table old_ancestor comment 'rewritten before snapshot'")
			execSQLDB(t, ctx, db, fmt.Sprintf("create snapshot branch_catalog_ancestor_snapshot for table %s old_ancestor", dbName))
			defer cleanup(t, "drop snapshot branch_catalog_ancestor_snapshot")
			execSQLDB(t, ctx, db, "update old_ancestor set v=11 where id=1")
			execSQLDB(t, ctx, db, "data branch create table ancestor_child from old_ancestor")
			execSQLDB(t, ctx, db, "insert into ancestor_child values (2,20)")

			elapsed, replayStalled, err := mergeWithCatalogReplayBlocked(t, c, ctx, db, dbName,
				"data branch merge old_ancestor{snapshot='branch_catalog_ancestor_snapshot'} into ancestor_child when conflict skip")
			t.Logf("historical ancestor MERGE took %s; catalog replay stalled=%v; error=%v", elapsed, replayStalled, err)
			require.NoError(t, err)
			require.False(t, replayStalled)
			require.Equal(t, [][]string{{"1", "11"}, {"2", "20"}},
				queryStringRows(t, ctx, db, "select id,v from ancestor_child order by id"))
		})

		t.Run("merge a snapshot into the same physical table", func(t *testing.T) {
			ctx := scenarioContext(t)
			execSQLDB(t, ctx, db, "create table snapshot_source (id int primary key, v int)")
			execSQLDB(t, ctx, db, "insert into snapshot_source values (1,10)")
			execSQLDB(t, ctx, db, "alter table snapshot_source comment 'rewritten before snapshot'")
			execSQLDB(t, ctx, db, fmt.Sprintf("create snapshot branch_catalog_merge_snapshot for table %s snapshot_source", dbName))
			defer cleanup(t, "drop snapshot branch_catalog_merge_snapshot")
			execSQLDB(t, ctx, db, "update snapshot_source set v=11 where id=1")

			elapsed, replayStalled, err := mergeWithCatalogReplayBlocked(t, c, ctx, db, dbName,
				"data branch merge snapshot_source{snapshot='branch_catalog_merge_snapshot'} into snapshot_source")
			t.Logf("same-table snapshot MERGE took %s; catalog replay stalled=%v; error=%v", elapsed, replayStalled, err)
			require.NoError(t, err)
			require.False(t, replayStalled)
			require.Equal(t, [][]string{{"1", "11"}},
				queryStringRows(t, ctx, db, "select id,v from snapshot_source order by id"))
		})
	})
}

func TestDataBranchMergeDirectParentWithSlowCatalogReplay(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
		db, dbName := openBranchTestDatabase(t, c)
		db.SetMaxOpenConns(1)
		execSQLDB(t, ctx, db, "set role moadmin")
		execSQLDB(t, ctx, db, "create table customers (id int primary key, name varchar(32))")
		execSQLDB(t, ctx, db, "insert into customers values (1,'shared'),(2,'before'),(3,'remove')")
		execSQLDB(t, ctx, db, "alter table customers comment 'updated catalog before the fork'")
		const parentCatalogVersion = "select rel_version from mo_catalog.mo_tables where reldatabase=database() and relname='customers'"
		require.Equal(t, [][]string{{"1"}}, queryStringRows(t, ctx, db, parentCatalogVersion))
		execSQLDB(t, ctx, db, "data branch create table preview from customers")
		execSQLDB(t, ctx, db, "update customers set name='parent' where id=1")
		execSQLDB(t, ctx, db, "update preview set name='child' where id=1")
		execSQLDB(t, ctx, db, "update preview set name='after' where id=2")
		execSQLDB(t, ctx, db, "delete from preview where id=3")
		execSQLDB(t, ctx, db, "insert into preview values (4,'DOF')")

		elapsed, replayStalled, err := mergeWithCatalogReplayBlocked(t, c, ctx, db, dbName,
			"data branch merge preview into customers when conflict skip")

		t.Logf("direct-parent MERGE took %s; catalog replay stalled=%v; error=%v", elapsed, replayStalled, err)
		if err != nil {
			require.Equal(t, [][]string{{"1", "parent"}, {"2", "before"}, {"3", "remove"}},
				queryStringRows(t, ctx, db, "select id,name from customers order by id"), "an interrupted merge must leave the parent intact")
		}
		require.NoError(t, err)
		require.False(t, replayStalled)
		require.Equal(t, [][]string{{"1", "parent"}, {"2", "after"}, {"4", "DOF"}},
			queryStringRows(t, ctx, db, "select id,name from customers order by id"))
	})
}

func TestDataBranchMergeSiblingWithSlowCatalogReplay(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
		db, dbName := openBranchTestDatabase(t, c)
		db.SetMaxOpenConns(1)
		execSQLDB(t, ctx, db, "set role moadmin")
		execSQLDB(t, ctx, db, "create table customers (id int primary key, name varchar(32))")
		execSQLDB(t, ctx, db, "insert into customers values (1,'shared'),(2,'before')")
		execSQLDB(t, ctx, db, "alter table customers comment 'updated catalog before the forks'")
		const parentCatalogVersion = "select rel_version from mo_catalog.mo_tables where reldatabase=database() and relname='customers'"
		require.Equal(t, [][]string{{"1"}}, queryStringRows(t, ctx, db, parentCatalogVersion))

		execSQLDB(t, ctx, db, "data branch create table preview_a from customers")
		// Only the later fork inherits this write. Merging it into the
		// earlier fork must collect the common ancestor's changes between forks.
		execSQLDB(t, ctx, db, "insert into customers values (4,'between forks')")
		execSQLDB(t, ctx, db, "data branch create table preview_b from customers")
		execSQLDB(t, ctx, db, "update preview_a set name='target' where id=1")
		execSQLDB(t, ctx, db, "update preview_b set name='source' where id=1")
		execSQLDB(t, ctx, db, "update preview_b set name='after' where id=2")
		execSQLDB(t, ctx, db, "insert into preview_b values (3,'new')")

		elapsed, replayStalled, err := mergeWithCatalogReplayBlocked(t, c, ctx, db, dbName,
			"data branch merge preview_b into preview_a when conflict skip")
		t.Logf("sibling MERGE took %s; catalog replay stalled=%v; error=%v", elapsed, replayStalled, err)
		require.NoError(t, err)
		require.False(t, replayStalled)
		require.Equal(t, [][]string{{"1", "target"}, {"2", "after"}, {"3", "new"}, {"4", "between forks"}},
			queryStringRows(t, ctx, db, "select id,name from preview_a order by id"))
	})
}

func TestDataBranchMergeAfterSystemAccountRestore(t *testing.T) {
	require.NoError(t, embed.CloseBaseClusterTests())
	require.NoError(t, embed.CloseSingleCNBaseClusterTests())
	const mergeTimeout = 120 * time.Second
	c, err := embed.StartTestCluster(embed.WithCNCount(1), embed.WithPreStart(func(svc embed.ServiceOperator) {
		if svc.ServiceType() != metadata.ServiceType_CN {
			return
		}
		svc.Adjust(func(cfg *embed.ServiceConfig) {
			cfg.CN.Frontend.SessionTimeout.Duration = mergeTimeout
			cfg.CN.Frontend.SkipCheckUser = false
			cfg.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", cfg.CN.Frontend.Port)
		})
	}))
	if c != nil {
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	require.NoError(t, err)

	ctx := defines.AttachAccountId(t.Context(), catalog.System_Account)
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	port := cn.GetServiceConfig().CN.Frontend.Port
	sys, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/mo_catalog", port))
	require.NoError(t, err)
	defer sys.Close()
	sys.SetMaxOpenConns(1)
	execSQLDB(t, ctx, sys, "set role moadmin")

	// A system-account restore must preserve lineage for tenant tables.
	// Create the tenant's branches after the snapshot to verify that their
	// live lineage remains available.
	const tenantName = "restore_merge_tenant"
	tenantID := uint32(testutils.CreateAccount(t, c, tenantName, "111"))
	defer execSQLDB(t, ctx, sys, "drop account "+tenantName)
	tenant, err := sql.Open("mysql", fmt.Sprintf("%s#root:111@tcp(127.0.0.1:%d)/", tenantName, port))
	require.NoError(t, err)
	defer tenant.Close()
	tenant.SetMaxOpenConns(1)
	execSQLDB(t, ctx, tenant, "create database merge_restore_case")
	execSQLDB(t, ctx, tenant, "use merge_restore_case")
	execSQLDB(t, ctx, sys, "create snapshot sys_before_branch_catalog_restore for account sys")
	execSQLDB(t, ctx, tenant, "create table parent_table (id int primary key, name varchar(32))")
	execSQLDB(t, ctx, tenant, "insert into parent_table values (1,'shared'),(2,'before')")
	execSQLDB(t, ctx, tenant, "data branch create table preview_dst from parent_table")
	execSQLDB(t, ctx, tenant, "insert into parent_table values (4,'between forks')")
	execSQLDB(t, ctx, tenant, "data branch create table preview_src from parent_table")
	execSQLDB(t, ctx, tenant, "update preview_dst set name='target' where id=1")
	execSQLDB(t, ctx, tenant, "update preview_src set name='source' where id=1")
	execSQLDB(t, ctx, tenant, "update preview_src set name='after' where id=2")
	execSQLDB(t, ctx, tenant, "insert into preview_src values (3,'new')")
	execSQLDB(t, ctx, tenant, "rename table preview_src to preview_renamed")
	execSQLDB(t, ctx, tenant, "alter table preview_renamed comment 'replace the original catalog row'")

	const catalogSQL = "select rel_id from mo_catalog.mo_tables where reldatabase='mo_catalog' and relname='mo_branch_metadata' and account_id=0"
	var oldCatalogID, newCatalogID uint64
	require.NoError(t, sys.QueryRowContext(ctx, catalogSQL).Scan(&oldCatalogID))
	const tablesSQL = "select relname,rel_id from mo_catalog.mo_tables where reldatabase=database() order by relname"
	tables := queryStringRows(t, ctx, tenant, tablesSQL)
	edgesSQL := fmt.Sprintf(
		"select table_id,p_table_id,clone_ts,level,table_deleted from mo_catalog.mo_branch_metadata where creator=%d order by table_id", tenantID,
	)
	edges := queryStringRows(t, ctx, sys, edgesSQL)
	require.NotEmpty(t, edges)
	execSQLDB(t, ctx, sys, "restore account sys {snapshot='sys_before_branch_catalog_restore'}")
	execSQLDB(t, ctx, sys, "drop snapshot sys_before_branch_catalog_restore")
	require.NoError(t, sys.QueryRowContext(ctx, catalogSQL).Scan(&newCatalogID))
	require.Equal(t, oldCatalogID, newCatalogID)
	require.Equal(t, tables, queryStringRows(t, ctx, tenant, tablesSQL))
	require.Equal(t, edges, queryStringRows(t, ctx, sys, edgesSQL))

	replayStalled, restoreReader := stallTableCreationCatalogReplay(t, cn, ctx, sys)
	defer restoreReader()

	// Use the tenant's MySQL connection, with enough time to receive the
	// server response if the statement reaches its 120-second deadline.
	mergeCtx, cancel := context.WithTimeout(ctx, mergeTimeout+15*time.Second)
	defer cancel()
	start := time.Now()
	_, err = tenant.ExecContext(mergeCtx, "data branch merge preview_renamed into preview_dst when conflict skip")
	t.Logf("MERGE after system account restore took %s; catalog replay stalled=%v; error=%v", time.Since(start), replayStalled.Load(), err)
	const targetSQL = "select id,name from preview_dst order by id"
	if err != nil {
		require.Equal(t, [][]string{{"1", "target"}, {"2", "before"}}, queryStringRows(t, ctx, tenant, targetSQL))
	}
	require.NoError(t, err)
	require.False(t, replayStalled.Load())
	require.Equal(t, [][]string{{"1", "target"}, {"2", "after"}, {"3", "new"}, {"4", "between forks"}},
		queryStringRows(t, ctx, tenant, targetSQL))
}

func mergeWithCatalogReplayBlocked(
	t *testing.T,
	c embed.Cluster,
	ctx context.Context,
	db *sql.DB,
	dbName, merge string,
) (time.Duration, bool, error) {
	t.Helper()
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	replayStalled, restoreReader := stallTableCreationCatalogReplay(t, cn, ctx, db)
	defer restoreReader()

	// Run the frontend SQL executor in-process so the deadline cancels the
	// server-side request and its checkpoint read as well as the caller.
	mergeCtx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	start := time.Now()
	err = frontend.NewInternalExecutor(cn.ServiceID()).Exec(
		mergeCtx, merge,
		internalExecutor.NewOptsBuilder().Database(dbName).Finish(),
	)
	return time.Since(start), replayStalled.Load(), err
}

func stallTableCreationCatalogReplay(
	t *testing.T,
	cn embed.ServiceOperator,
	ctx context.Context,
	db *sql.DB,
) (*atomic.Bool, func()) {
	t.Helper()
	checkpointAndTruncateCatalog(t, cn, ctx, db)

	var replayStalled atomic.Bool
	restore := logtailreplay.SetCheckpointReaderFactoryForTest(func(
		version uint32, loc objectio.Location, tableID uint64, mp *mpool.MPool, fs fileservice.FileService,
	) logtailreplay.CheckpointEntryReader {
		reader := logtail.NewCKPReaderWithTableID_V2(version, loc, tableID, mp, fs)
		if tableID == catalog.MO_TABLES_ID {
			return slowTableCreationCheckpointReader{CKPReader: reader, replayStalled: &replayStalled}
		}
		return reader
	})
	return &replayStalled, restore
}

type slowTableCreationCheckpointReader struct {
	*logtail.CKPReader
	replayStalled *atomic.Bool
}

func (r slowTableCreationCheckpointReader) ConsumeCheckpointWithTableID(
	ctx context.Context,
	visit func(context.Context, fileservice.FileService, objectio.ObjectEntry, bool) error,
) error {
	if engine.CollectChangesDebugLabelFromContext(ctx) == "data-branch-table-cts" {
		r.replayStalled.Store(true)
		<-ctx.Done()
		return ctx.Err()
	}
	return r.CKPReader.ConsumeCheckpointWithTableID(ctx, visit)
}

func checkpointAndTruncateCatalog(t *testing.T, cn embed.ServiceOperator, ctx context.Context, db *sql.DB) types.TS {
	t.Helper()
	service := cn.RawService().(cnservice.Service)
	eng := service.GetEngine().(*disttae.Engine)
	part := eng.GetOrCreateLatestPart(ctx, uint64(catalog.System_Account), catalog.MO_CATALOG_ID, catalog.MO_TABLES_ID)
	previousStart := part.Snapshot().GetStart()

	// Flush before choosing the cutoff so the checkpoint covers the retired
	// catalog objects. GC cannot advance history by collecting an empty range.
	queryStringRows(t, ctx, db, "select mo_ctl('dn','flush','mo_catalog.mo_tables')")
	cutoff, _ := service.GetClock().Now()
	queryStringRows(t, ctx, db, "select mo_ctl('dn','checkpoint','')")
	testutils.WaitLogtailApplied(t, cutoff, cn)
	require.NoError(t, part.Truncate(ctx, [2]uint64{catalog.MO_CATALOG_ID, catalog.MO_TABLES_ID}, types.TimestampToTS(cutoff), nil))

	start := part.Snapshot().GetStart()
	require.True(t, start.GT(&previousStart), "GC must retire catalog history before MERGE")
	return start
}
