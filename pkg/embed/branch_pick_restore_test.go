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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBoundedPickRestoreProtection(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		ctx := t.Context()
		run := func(statements ...string) {
			t.Helper()
			for _, statement := range statements {
				_, err := db.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
			}
		}
		checkRows := func(table, want string) {
			t.Helper()
			var rows string
			require.NoError(t, db.QueryRowContext(ctx,
				"select coalesce(group_concat(concat_ws(':',k,v) order by k),'') from "+table).Scan(&rows))
			require.Equal(t, want, rows)
		}
		run("create database pick_independent",
			"create table pick_independent.old_fail(k int primary key,v int)",
			"create table pick_independent.old_skip(k int primary key,v int)",
			"create database pick_restored",
			"begin",
			"create table pick_restored.root(k int primary key,v int)",
			"insert into pick_restored.root values(1,10),(2,20)",
			"data branch create table pick_restored.src from pick_restored.root",
			"data branch create table pick_restored.dst from pick_restored.root",
			"delete from pick_restored.dst where k=2",
			"commit",
			"data branch create table pick_independent.linked from pick_restored.root",
			"delete from pick_independent.linked where k=2",
			"create snapshot pick_restore_state for database pick_restored",
			"drop database pick_restored",
			"restore database pick_restored {snapshot=pick_restore_state}",
			"create table pick_restored.ordinary_clone clone pick_restored.src",
			"alter table pick_restored.src modify column v int, algorithm=copy",
			"create table pick_restored.fresh_fail(k int primary key,v int)",
			"create table pick_restored.fresh_skip(k int primary key,v int)",
			"begin",
			"create table pick_restored.rebuilt(k int primary key,v int)",
			"insert into pick_restored.rebuilt values(9,90)",
			"alter table pick_restored.rebuilt modify column v int, algorithm=copy",
			"commit",
			"alter table pick_restored.src modify column v int, algorithm=copy",
			"create snapshot pick_restore_lo for account sys",
			"update pick_restored.src set v=52 where k=2",
			"insert into pick_restored.src values(3,80)",
			"create snapshot pick_restore_hi for account sys")
		const pick = "data branch pick pick_restored.src into pick_restored."
		const window = " between snapshot pick_restore_lo and pick_restore_hi"
		for _, mode := range []string{"", " when conflict fail", " when conflict skip"} {
			_, err := db.ExecContext(ctx, pick+"dst"+window+mode)
			checkRows("pick_restored.dst", "1:10")
			require.ErrorContains(t, err, "branch history unavailable after restore")
		}
		for _, tc := range []struct{ table, mode string }{
			{"old_fail", ""},
			{"old_skip", " when conflict skip"},
		} {
			table := "pick_independent." + tc.table
			run("data branch pick pick_restored.src into " + table + window + tc.mode)
			checkRows(table, "2:52,3:80")
		}
		_, err = db.ExecContext(ctx, "data branch pick pick_restored.src into pick_independent.linked"+window+" when conflict skip")
		require.ErrorContains(t, err, "branch history unavailable after restore")
		checkRows("pick_independent.linked", "1:10")
		run(pick + "ordinary_clone" + window + " when conflict skip")
		checkRows("pick_restored.ordinary_clone", "1:10,2:20,3:80")
		run(pick+"fresh_fail"+window, pick+"fresh_skip"+window+" when conflict skip")
		checkRows("pick_restored.fresh_fail", "2:52,3:80")
		checkRows("pick_restored.fresh_skip", "2:52,3:80")
		run(pick + "rebuilt" + window + " when conflict skip")
		checkRows("pick_restored.rebuilt", "2:52,3:80,9:90")
		run(pick + "dst" + window + " when conflict accept")
		checkRows("pick_restored.dst", "1:10,2:52,3:80")
		run("drop snapshot pick_restore_hi", "drop snapshot pick_restore_lo",
			"drop snapshot pick_restore_state", "drop database pick_restored", "drop database pick_independent")
	})
}

func TestBoundedPickAfterPITR(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		writerCN, err := c.GetCNService(0)
		require.NoError(t, err)
		pickCN, err := c.GetCNService(1)
		require.NoError(t, err)
		writer := recoverySQLClient(t, writerCN)
		defer writer.Close()
		picker := recoverySQLClient(t, pickCN)
		defer picker.Close()

		ctx := t.Context()
		exec := func(db *sql.DB, statements ...string) {
			t.Helper()
			for _, stmt := range statements {
				_, err := db.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
		}
		rows := func(db *sql.DB, table, want string) {
			t.Helper()
			var got string
			require.NoError(t, db.QueryRowContext(ctx,
				"select group_concat(concat_ws(':',k,v) order by k) from "+table).Scan(&got))
			require.Equal(t, want, got, table)
		}
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancel()
			for _, stmt := range []string{
				"drop snapshot if exists bounded_pitr_hi",
				"drop snapshot if exists bounded_pitr_lo",
				"drop pitr if exists bounded_pitr_policy",
				"drop database if exists bounded_pitr_dst",
				"drop database if exists bounded_pitr_src",
			} {
				_, err := writer.ExecContext(cleanup, stmt)
				assert.NoError(t, err, stmt)
			}
		}()

		exec(writer, "create database bounded_pitr_src",
			"create pitr bounded_pitr_policy for database bounded_pitr_src range 1 'h'",
			"create database bounded_pitr_dst",
			"create table bounded_pitr_src.src(k int primary key,v int)",
			"insert into bounded_pitr_src.src values(1,10),(2,20)",
			"data branch create table bounded_pitr_dst.linked from bounded_pitr_src.src",
			"delete from bounded_pitr_dst.linked where k=2",
			"create table bounded_pitr_dst.independent(k int primary key,v int)",
			"insert into bounded_pitr_dst.independent values(9,90)")
		restoreAt := time.Now().Format("2006-01-02 15:04:05.999999999")
		exec(writer, "update bounded_pitr_src.src set v=99 where k=2")
		rows(writer, "bounded_pitr_src.src", "1:10,2:99")
		exec(writer, "restore database bounded_pitr_src table src from pitr bounded_pitr_policy '"+restoreAt+"'")
		rows(picker, "bounded_pitr_src.src", "1:10,2:20")

		exec(writer, "create snapshot bounded_pitr_lo for account sys",
			"update bounded_pitr_src.src set v=52 where k=2",
			"insert into bounded_pitr_src.src values(3,80)",
			"create snapshot bounded_pitr_hi for account sys")
		const pick = "data branch pick bounded_pitr_src.src into bounded_pitr_dst."
		const window = " between snapshot bounded_pitr_lo and bounded_pitr_hi"
		for _, mode := range []string{"", " when conflict fail", " when conflict skip"} {
			_, err := picker.ExecContext(ctx, pick+"linked"+window+mode)
			require.ErrorContains(t, err, "branch history unavailable after restore")
			rows(picker, "bounded_pitr_dst.linked", "1:10")
		}
		exec(picker, pick+"independent"+window+" when conflict skip")
		rows(picker, "bounded_pitr_dst.independent", "2:52,3:80,9:90")
		exec(picker, pick+"linked"+window+" when conflict accept")
		rows(picker, "bounded_pitr_dst.linked", "1:10,2:52,3:80")
	})
}

func TestBoundedPickRestoreWithMixedCatalogHistory(t *testing.T) {
	for _, tc := range []struct {
		name, faultPoint, mode string
		lateCommit             bool
	}{
		{name: "stale-at-open", faultPoint: "restore-branch-creation-cutoff"},
		{name: "missing-before-creation", faultPoint: "restore-branch-creation-read-cutoff"},
		{name: "missing-after-creation", faultPoint: "restore-branch-creation-read-cutoff", mode: "after-creation"},
		{name: "late-commit-after-stale-range", faultPoint: "restore-branch-creation-cutoff", lateCommit: true},
		{name: "late-commit-after-missing-range", faultPoint: "restore-branch-creation-read-cutoff", lateCommit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testBoundedPickRestoreWithMixedCatalogHistory(t, tc.faultPoint, tc.mode, tc.lateCommit)
		})
	}
}

func testBoundedPickRestoreWithMixedCatalogHistory(t *testing.T, faultPoint, mode string, lateCommit bool) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		ctx := t.Context()
		exec, query := branchClearSQL(t, db)
		exec("create database pick_mixed_restore")
		exec("create database pick_mixed_older")
		exec("create table pick_mixed_older.dst(k int primary key,v int)")
		exec("insert into pick_mixed_older.dst values(9,90)")

		createFork := func(prefix string) (root uint64, fork int64) {
			t.Helper()
			// A parent created in the fork transaction is absent at the fork's
			// read timestamp. Drop it before the restore snapshot as well, so
			// provenance for the child requires catalog creation replay.
			parent := "pick_mixed_restore." + prefix + "_root"
			child := "pick_mixed_restore." + prefix + "_src"
			exec("begin")
			exec("create table " + parent + "(k int primary key,v int)")
			exec("insert into " + parent + " values(1,10),(2,20)")
			exec("data branch create table " + child + " from " + parent)
			exec("commit")
			require.NoError(t, db.QueryRowContext(ctx, "select coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables where account_id=0 and reldatabase='pick_mixed_restore' and relname=?", prefix+"_root").Scan(&root))
			require.NoError(t, db.QueryRowContext(ctx, "select b.clone_ts from mo_catalog.mo_branch_metadata b join mo_catalog.mo_tables t on b.table_id=t.rel_id where t.account_id=0 and t.reldatabase='pick_mixed_restore' and t.relname=?", prefix+"_src").Scan(&fork))
			exec("drop table " + parent)
			return root, fork
		}
		oldRoot, oldFork := createFork("old")
		newRoot, newFork := createFork("new")
		require.Less(t, oldFork, newFork)
		wantOldRoot := uint64(0)
		if lateCommit {
			// Move the second fork point before the first creation commit
			// while keeping both original commit records in mo_tables history.
			// This models overlapping fork transactions without concurrent DDL.
			newFork = oldFork + 2
			require.Empty(t, query(fmt.Sprintf(
				"select rel_id from mo_catalog.mo_tables {MO_TS = %d} where reldatabase='pick_mixed_restore' and relname='old_root'", newFork), 1))
			var childID uint64
			require.NoError(t, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase='pick_mixed_restore' and relname='new_src'").Scan(&childID))
			catalogCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			catalogExec := cn.RawService().(cnservice.Service).GetSQLExecutor()
			result, err := catalogExec.Exec(catalogCtx, fmt.Sprintf("update mo_catalog.%s set clone_ts=%d where table_id=%d",
				catalog.MO_BRANCH_METADATA, newFork, childID),
				executor.Options{}.WithAccountID(catalog.System_Account).WithWaitCommittedLogApplied())
			result.Close()
			require.NoError(t, err)
			wantOldRoot = oldRoot
		}
		exec("create snapshot pick_mixed_state for database pick_mixed_restore")
		exec("drop database pick_mixed_restore")
		func() {
			// The first range is unreadable. Depending on commit order, the
			// retained range can prove one or both original parents.
			if fault.Enable() {
				defer fault.Disable()
			}
			require.NoError(t, fault.AddFaultPoint(ctx, faultPoint, ":::", "echo", newFork, mode, false))
			defer fault.RemoveFaultPoint(ctx, faultPoint)
			exec("restore database pick_mixed_restore {snapshot=pick_mixed_state}")
		}()
		require.Equal(t, [][]string{{"new_src", fmt.Sprint(newRoot)}, {"old_src", fmt.Sprint(wantOldRoot)}}, query(
			"select t.relname,o.root_logical_id from mo_catalog.mo_tables t join mo_catalog."+catalog.MO_BRANCH_ORIGIN+" o on o.logical_id=coalesce(nullif(t.rel_logical_id,0),t.rel_id) where t.account_id=0 and t.reldatabase='pick_mixed_restore' order by t.relname", 2))

		exec("create table pick_mixed_restore.new_dst(k int primary key,v int)")
		exec("create table pick_mixed_restore.old_dst(k int primary key,v int)")
		exec("create table pick_mixed_restore.altered_dst(k int primary key,v int)")
		exec("create table pick_mixed_restore.rebuilt_dst(k int primary key,v int)")
		exec("insert into pick_mixed_restore.new_dst values(9,90)")
		exec("insert into pick_mixed_restore.old_dst values(9,90)")
		exec("insert into pick_mixed_restore.altered_dst values(9,90)")
		exec("insert into pick_mixed_restore.rebuilt_dst values(9,90)")
		exec("data branch create table pick_mixed_restore.forked_dst from pick_mixed_restore.old_dst")
		exec("create snapshot pick_mixed_lo for account sys")
		exec("alter table pick_mixed_restore.rebuilt_dst modify column v int, algorithm=copy")
		exec("alter table pick_mixed_restore.rebuilt_dst comment='after copy'")
		exec("alter table pick_mixed_restore.forked_dst modify column v int, algorithm=copy")
		exec("alter table pick_mixed_restore.altered_dst comment='after creation'")
		exec("alter table pick_mixed_older.dst comment='after restore'")
		catalogRow := "select rel_id,rel_version from mo_catalog.mo_tables "
		catalogFilter := " where account_id=0 and reldatabase='pick_mixed_restore' and relname='altered_dst'"
		original := query(catalogRow+"{snapshot='pick_mixed_lo'}"+catalogFilter, 2)
		require.Len(t, original, 1)
		require.Equal(t, "0", original[0][1])
		require.Equal(t, [][]string{{original[0][0], "1"}}, query(catalogRow+catalogFilter, 2))
		require.Equal(t, [][]string{{"alter"}}, query(
			"select b.level from mo_catalog.mo_branch_metadata b "+
				"join mo_catalog.mo_tables current_tbl on b.table_id=current_tbl.rel_id "+
				"join mo_catalog.mo_tables {snapshot='pick_mixed_lo'} original_tbl on b.p_table_id=original_tbl.rel_id "+
				"where current_tbl.account_id=0 and current_tbl.reldatabase='pick_mixed_restore' "+
				"and current_tbl.relname='rebuilt_dst' and original_tbl.relname='rebuilt_dst'", 1))
		exec("update pick_mixed_restore.new_src set v=52 where k=2")
		exec("update pick_mixed_restore.old_src set v=62 where k=2")
		exec("insert into pick_mixed_restore.new_src values(3,80)")
		exec("insert into pick_mixed_restore.old_src values(3,81)")
		exec("create snapshot pick_mixed_hi for account sys")
		const window = " between snapshot pick_mixed_lo and pick_mixed_hi"
		for _, mode := range []string{" when conflict fail", " when conflict skip"} {
			if !lateCommit {
				_, err = db.ExecContext(ctx, "data branch pick pick_mixed_restore.old_src into pick_mixed_older.dst"+window+mode)
				require.ErrorContains(t, err, "branch history unavailable after restore")
				require.Equal(t, [][]string{{"9", "90"}}, query("select k,v from pick_mixed_older.dst order by k", 2))
			}
			_, err = db.ExecContext(ctx, "data branch pick pick_mixed_restore.old_src into pick_mixed_restore.old_dst"+window+mode)
			const oldRows = "select k,v from pick_mixed_restore.old_dst order by k"
			require.NoError(t, err)
			require.Equal(t, [][]string{{"2", "62"}, {"3", "81"}, {"9", "90"}}, query(oldRows, 2))
			exec("delete from pick_mixed_restore.old_dst where k in (2,3)")
			exec("data branch pick pick_mixed_restore.old_src into pick_mixed_restore.altered_dst" + window + mode)
			require.Equal(t, [][]string{{"2", "62"}, {"3", "81"}, {"9", "90"}},
				query("select k,v from pick_mixed_restore.altered_dst order by k", 2))
			exec("delete from pick_mixed_restore.altered_dst where k in (2,3)")
			exec("data branch pick pick_mixed_restore.old_src into pick_mixed_restore.rebuilt_dst" + window + mode)
			require.Equal(t, [][]string{{"2", "62"}, {"3", "81"}, {"9", "90"}},
				query("select k,v from pick_mixed_restore.rebuilt_dst order by k", 2))
			exec("delete from pick_mixed_restore.rebuilt_dst where k in (2,3)")
			if !lateCommit {
				_, err = db.ExecContext(ctx, "data branch pick pick_mixed_restore.old_src into pick_mixed_restore.forked_dst"+window+mode)
				require.ErrorContains(t, err, "branch history unavailable after restore")
				require.Equal(t, [][]string{{"9", "90"}}, query("select k,v from pick_mixed_restore.forked_dst order by k", 2))
			} else {
				exec("data branch pick pick_mixed_restore.old_src into pick_mixed_restore.forked_dst" + window + mode)
				require.Equal(t, [][]string{{"2", "62"}, {"3", "81"}, {"9", "90"}},
					query("select k,v from pick_mixed_restore.forked_dst order by k", 2))
				exec("delete from pick_mixed_restore.forked_dst where k in (2,3)")
			}
			exec("data branch pick pick_mixed_restore.new_src into pick_mixed_restore.new_dst" + window + mode)
			require.Equal(t, [][]string{{"2", "52"}, {"3", "80"}, {"9", "90"}},
				query("select k,v from pick_mixed_restore.new_dst order by k", 2))
			exec("delete from pick_mixed_restore.new_dst where k in (2,3)")
		}
		exec("drop snapshot pick_mixed_hi")
		exec("drop snapshot pick_mixed_lo")
		exec("drop snapshot pick_mixed_state")
		exec("drop database pick_mixed_restore")
		exec("drop database pick_mixed_older")
	})
}

// Two IDs must be read successfully before the final, partial batch fails.
// Scope both fault points to RESTORE so PICK uses the ordinary catalog path.
func restoreWithHistoryGap(t *testing.T, exec func(string), statement, point string, id int64, at string) {
	t.Helper()
	ctx := t.Context()
	if fault.Enable() {
		defer fault.Disable()
	}
	const batch = "restore-history-batch-size"
	require.NoError(t, fault.AddFaultPoint(ctx, batch, ":::", "echo", 2, "", false))
	defer fault.RemoveFaultPoint(ctx, batch)
	require.NoError(t, fault.AddFaultPoint(ctx, point, ":::", "echo", id, at, false))
	defer fault.RemoveFaultPoint(ctx, point)
	exec(statement)
}

func TestBoundedPickRestoreOriginBatchGap(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		ctx := t.Context()
		exec, query := branchClearSQL(t, db)
		logicalID := func(table string) uint64 {
			t.Helper()
			var id uint64
			require.NoError(t, db.QueryRowContext(ctx,
				"select coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables where account_id=0 and reldatabase='pick_batch_gap' and relname=?", table).Scan(&id))
			return id
		}

		exec("create database pick_batch_gap")
		exec("create table pick_batch_gap.src(k int primary key,v int)")
		exec("insert into pick_batch_gap.src values(2,20)")
		root := logicalID("src")
		exec("create snapshot pick_batch_first for database pick_batch_gap")
		exec("drop database pick_batch_gap")
		exec("restore database pick_batch_gap {snapshot=pick_batch_first}")
		firstID := logicalID("src")
		require.NotEqual(t, root, firstID)
		exec("create table pick_batch_gap.middle(k int primary key)")
		exec("create table pick_batch_gap.missing(k int primary key,v int)")
		lastID := logicalID("missing")
		require.Equal(t, [][]string{{"3", fmt.Sprint(firstID), fmt.Sprint(lastID)}}, query(
			"select count(*),min(coalesce(nullif(rel_logical_id,0),rel_id)),max(coalesce(nullif(rel_logical_id,0),rel_id)) from mo_catalog.mo_tables where account_id=0 and reldatabase='pick_batch_gap'", 3))
		exec("create snapshot pick_batch_second for database pick_batch_gap")
		exec("drop database pick_batch_gap")
		restoreWithHistoryGap(t, exec, "restore database pick_batch_gap {snapshot=pick_batch_second}",
			"restore-origin-history-gap", int64(lastID), "")
		require.Equal(t, [][]string{{"missing", "0"}, {"src", fmt.Sprint(root)}}, query(
			"select t.relname,o.root_logical_id from mo_catalog.mo_tables t join mo_catalog."+catalog.MO_BRANCH_ORIGIN+
				" o on o.logical_id=coalesce(nullif(t.rel_logical_id,0),t.rel_id) where t.account_id=0 and t.reldatabase='pick_batch_gap' and t.relname in ('missing','src') order by t.relname", 2))

		exec("create table pick_batch_gap.dst(k int primary key,v int)")
		exec("create snapshot pick_batch_lo for account sys")
		exec("update pick_batch_gap.src set v=52 where k=2")
		exec("insert into pick_batch_gap.src values(3,80)")
		exec("create snapshot pick_batch_hi for account sys")
		exec("data branch pick pick_batch_gap.src into pick_batch_gap.dst between snapshot pick_batch_lo and pick_batch_hi when conflict fail")
		require.Equal(t, [][]string{{"2", "52"}, {"3", "80"}}, query("select k,v from pick_batch_gap.dst order by k", 2))
		exec("drop snapshot pick_batch_hi")
		exec("drop snapshot pick_batch_lo")
		exec("drop snapshot pick_batch_second")
		exec("drop snapshot pick_batch_first")
		exec("drop database pick_batch_gap")
	})
}

func TestBoundedPickRestoreParentBatchGap(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		ctx := t.Context()
		exec, query := branchClearSQL(t, db)

		exec("create database pick_parent_roots")
		createRoot := func(name string) int64 {
			t.Helper()
			exec("create table pick_parent_roots." + name + "(k int primary key,v int)")
			exec("insert into pick_parent_roots." + name + " values(2,20)")
			var id int64
			require.NoError(t, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase='pick_parent_roots' and relname=?", name).Scan(&id))
			return id
		}
		firstID := createRoot("root_first")
		exec("create database pick_parent_pad")
		exec("create table pick_parent_pad.middle(k int primary key)")
		exec("data branch create database pick_parent_restore from pick_parent_pad")
		exec("data branch create table pick_parent_restore.src_first from pick_parent_roots.root_first")
		lateID := createRoot("root_last")
		exec("data branch create table pick_parent_restore.src_last from pick_parent_roots.root_last")
		require.Equal(t, [][]string{{"3", fmt.Sprint(firstID), fmt.Sprint(lateID)}}, query(
			"select count(distinct b.p_table_id),min(b.p_table_id),max(b.p_table_id) from mo_catalog.mo_tables t join mo_catalog.mo_branch_metadata b on t.rel_id=b.table_id where t.account_id=0 and t.reldatabase='pick_parent_restore'", 3))

		exec("create snapshot pick_parent_state for database pick_parent_restore")
		exec("drop database pick_parent_restore")
		restore := "restore database pick_parent_restore {snapshot=pick_parent_state}"
		var snapshotTS int64
		require.NoError(t, db.QueryRowContext(ctx, "select ts from mo_catalog.mo_snapshots where sname='pick_parent_state'").Scan(&snapshotTS))
		inject := func(at string) {
			t.Helper()
			restoreWithHistoryGap(t, exec, restore, "restore-fork-parent-history-gap", lateID, at)
		}
		origins := "select t.relname,o.root_logical_id from mo_catalog.mo_tables t join mo_catalog." + catalog.MO_BRANCH_ORIGIN +
			" o on o.logical_id=coalesce(nullif(t.rel_logical_id,0),t.rel_id) where t.account_id=0 and t.reldatabase='pick_parent_restore' and t.relname in ('src_first','src_last') order by t.relname"
		// A gap at the restore snapshot leaves the late parent readable at
		// the fork timestamp. A gap at every timestamp leaves it unknown.
		inject(types.BuildTS(snapshotTS, 0).ToString())
		require.Equal(t, [][]string{{"src_first", fmt.Sprint(firstID)}, {"src_last", fmt.Sprint(lateID)}}, query(origins, 2))
		exec("drop database pick_parent_restore")
		inject("")
		require.Equal(t, [][]string{{"src_first", fmt.Sprint(firstID)}, {"src_last", "0"}}, query(origins, 2))

		exec("create table pick_parent_restore.dst(k int primary key,v int)")
		exec("insert into pick_parent_restore.dst values(9,90)")
		exec("create snapshot pick_parent_lo for account sys")
		for _, src := range []string{"src_first", "src_last"} {
			exec("update pick_parent_restore." + src + " set v=52 where k=2")
			exec("insert into pick_parent_restore." + src + " values(3,80)")
		}
		exec("create snapshot pick_parent_hi for account sys")
		const window = " into pick_parent_restore.dst between snapshot pick_parent_lo and pick_parent_hi when conflict "
		const dstRows = "select k,v from pick_parent_restore.dst order by k"
		for _, mode := range []string{"fail", "skip"} {
			exec("data branch pick pick_parent_restore.src_last" + window + mode)
			require.Equal(t, [][]string{{"2", "52"}, {"3", "80"}, {"9", "90"}}, query(dstRows, 2))
			exec("delete from pick_parent_restore.dst where k in (2,3)")
			exec("data branch pick pick_parent_restore.src_first" + window + mode)
			require.Equal(t, [][]string{{"2", "52"}, {"3", "80"}, {"9", "90"}}, query(dstRows, 2))
			exec("delete from pick_parent_restore.dst where k in (2,3)")
		}
		exec("drop snapshot pick_parent_hi")
		exec("drop snapshot pick_parent_lo")
		exec("drop snapshot pick_parent_state")
		exec("drop database pick_parent_restore")
		exec("drop database pick_parent_roots")
		exec("drop database pick_parent_pad")
	})
}

func TestBoundedPickSingleCreationHistoryGap(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		ctx := t.Context()
		exec, query := branchClearSQL(t, db)

		exec("create database pick_single_gap")
		exec("create table pick_single_gap.dst(k int primary key,v int)")
		exec("create snapshot pick_single_restore for database pick_single_gap")
		exec("drop database pick_single_gap")
		exec("restore database pick_single_gap {snapshot=pick_single_restore}")

		// The fork snapshot precedes its parent's creation commit, and the
		// parent has since been dropped. PICK must replay the child's creation.
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		for _, stmt := range []string{
			"begin",
			"create table pick_single_gap.root(k int primary key,v int)",
			"insert into pick_single_gap.root values(2,20)",
			"data branch create table pick_single_gap.src from pick_single_gap.root",
			"commit",
		} {
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		var childID, parentID, forkTS int64
		require.NoError(t, db.QueryRowContext(ctx,
			"select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase='pick_single_gap' and relname='root'").Scan(&parentID))
		require.NoError(t, db.QueryRowContext(ctx,
			"select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase='pick_single_gap' and relname='src'").Scan(&childID))
		require.NoError(t, db.QueryRowContext(ctx,
			"select clone_ts from mo_catalog.mo_branch_metadata where table_id=?", childID).Scan(&forkTS))
		exec("drop table pick_single_gap.root")
		exec("create snapshot pick_single_lo for account sys")
		exec("update pick_single_gap.src set v=52 where k=2")
		exec("insert into pick_single_gap.src values(3,80)")
		exec("create snapshot pick_single_hi for account sys")
		func() {
			if fault.Enable() {
				defer fault.Disable()
			}
			const point = "pick-creation-history-gap"
			require.NoError(t, fault.AddFaultPoint(ctx, point, ":::", "echo", childID, "", false))
			defer fault.RemoveFaultPoint(ctx, point)
			const parentGap = "restore-fork-parent-history-gap"
			require.NoError(t, fault.AddFaultPoint(ctx, parentGap, ":::", "echo", parentID, types.BuildTS(forkTS, 0).ToString(), false))
			defer fault.RemoveFaultPoint(ctx, parentGap)
			for _, mode := range []string{"fail", "skip"} {
				exec("data branch pick pick_single_gap.src into pick_single_gap.dst between snapshot pick_single_lo and pick_single_hi when conflict " + mode)
				require.Equal(t, [][]string{{"2", "52"}, {"3", "80"}}, query("select k,v from pick_single_gap.dst order by k", 2))
				exec("delete from pick_single_gap.dst")
			}
		}()
		exec("drop snapshot pick_single_hi")
		exec("drop snapshot pick_single_lo")
		exec("drop snapshot pick_single_restore")
		exec("drop database pick_single_gap")
	})
}

func TestBoundedPickRestoreDeepLineage(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		exec, query := branchClearSQL(t, db)

		exec("create database pick_deep_chain")
		exec("create table pick_deep_chain.root(k int primary key,v int)")
		exec("insert into pick_deep_chain.root values(1,10),(2,20)")
		exec("create database pick_deep_restore")
		exec("data branch create table pick_deep_restore.src from pick_deep_chain.root")
		exec("data branch create table pick_deep_restore.dst from pick_deep_chain.root")
		exec("delete from pick_deep_restore.dst where k=2")

		// Seed retired ancestors above the real root so only the two
		// surviving branches need to be created and restored through SQL.
		var rootID uint64
		require.NoError(t, db.QueryRowContext(t.Context(),
			"select rel_id from mo_catalog.mo_tables where account_id=0 and reldatabase='pick_deep_chain' and relname='root'").Scan(&rootID))
		const firstRetiredID, retiredCount = uint64(1 << 60), 1024
		catalogExec := cn.RawService().(cnservice.Service).GetSQLExecutor()
		execCatalog := func(ctx context.Context, stmt string) error {
			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			res, err := catalogExec.Exec(ctx, stmt, executor.Options{}.
				WithAccountID(catalog.System_Account).WithWaitCommittedLogApplied())
			res.Close()
			return err
		}
		metadataTable := "mo_catalog." + catalog.MO_BRANCH_METADATA
		removeAncestry := fmt.Sprintf("delete from %s where table_id=%d or table_id between %d and %d",
			metadataTable, rootID, firstRetiredID, firstRetiredID+retiredCount-1)
		defer func() {
			// Let the catalog delete use execCatalog's full budget. Dropping
			// the database is a separate operation with its own deadline.
			cleanup := context.WithoutCancel(t.Context())
			require.NoError(t, execCatalog(cleanup, removeAncestry))
			ctx, cancel := context.WithTimeout(cleanup, 30*time.Second)
			defer cancel()
			_, err := db.ExecContext(ctx, "drop database pick_deep_chain")
			require.NoError(t, err)
		}()
		var values []string
		child, cloneTS := rootID, time.Now().UnixNano()
		for parent := firstRetiredID; parent < firstRetiredID+retiredCount; parent++ {
			values = append(values, fmt.Sprintf("(%d,%d,%d,0,'table',%t)", child, cloneTS, parent, child != rootID))
			child = parent
			cloneTS--
		}
		require.NoError(t, execCatalog(t.Context(), "insert into "+metadataTable+
			" (table_id,clone_ts,p_table_id,creator,level,table_deleted) values "+strings.Join(values, ",")))
		exec("create snapshot pick_deep_state for database pick_deep_restore")
		exec("drop database pick_deep_restore")
		exec("restore database pick_deep_restore {snapshot=pick_deep_state}")

		const target = "select k,v from pick_deep_restore.dst order by k"
		want := [][]string{{"1", "10"}}
		require.Equal(t, want, query(target, 2))
		exec("create snapshot pick_deep_lo for account sys")
		exec("update pick_deep_restore.src set v=52 where k=2")
		exec("create snapshot pick_deep_hi for account sys")
		const pick = "data branch pick pick_deep_restore.src into pick_deep_restore.dst between snapshot pick_deep_lo and pick_deep_hi"
		for _, mode := range []string{"", " when conflict fail", " when conflict skip"} {
			_, err := db.ExecContext(t.Context(), pick+mode)
			require.Equal(t, want, query(target, 2), "PICK mode %q changed the destination", mode)
			require.ErrorContains(t, err, "branch history unavailable after restore")
		}
		exec(pick + " when conflict accept")
		require.Equal(t, [][]string{{"1", "10"}, {"2", "52"}}, query(target, 2))

		exec("drop snapshot pick_deep_hi")
		exec("drop snapshot pick_deep_lo")
		exec("drop snapshot pick_deep_state")
		exec("drop database pick_deep_restore")
	})
}

func TestBoundedPickTenantSnapshotAfterGC(t *testing.T) {
	require.NoError(t, CloseBaseClusterTests())
	require.NoError(t, CloseSingleCNBaseClusterTests())
	c, err := NewCluster(WithTesting(), WithCNCount(1), WithPreStart(func(svc ServiceOperator) {
		adjustBasicClusterService(svc)
		if svc.ServiceType() == metadata.ServiceType_TN {
			svc.Adjust(func(cfg *ServiceConfig) {
				tn := cfg.TN_please_use_getTNServiceConfig
				if tn == nil {
					tn = cfg.TNCompatible
				}
				tn.GCCfg.CatalogGCInterval.Duration = time.Second
				tn.GCCfg.ScanGCInterval.Duration = 2 * time.Second
				tn.GCCfg.GCTTL.Duration = time.Millisecond
				tn.GCCfg.GCInMemoryTTL.Duration = time.Millisecond
				tn.Ckp.IncrementalInterval.Duration = 2 * time.Second
			})
		}
	}))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Close())
		require.NoError(t, os.RemoveAll(c.(*cluster).options.dataPath))
	})
	require.NoError(t, c.Start())
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	admin := recoverySQLClient(t, cn)
	defer admin.Close()
	sysExec, sysQuery := branchClearSQL(t, admin)
	sysExec("create account pick_tenant admin_name 'admin' identified by '111'")
	sysExec("create database pick_gc")
	tenant := recoverySQLClientWithUser(t, cn, "pick_tenant#admin")
	defer tenant.Close()
	exec, query := branchClearSQL(t, tenant)
	exec("create database pick_gc_data")
	exec("create table pick_gc_data.root(k int primary key,v int)")
	exec("insert into pick_gc_data.root values(1,10),(2,20)")
	exec("data branch create table pick_gc_data.src from pick_gc_data.root")
	exec("data branch create table pick_gc_data.dst from pick_gc_data.root")
	exec("delete from pick_gc_data.dst where k=2")
	const flush = "select mo_ctl('dn','flush','mo_catalog.mo_branch_metadata')"
	const branchObjects = "select object_name from metadata_scan('mo_catalog.mo_branch_metadata','table_id') m"
	sysExec(flush)
	sysExec("create snapshot pick_tenant_state for account pick_tenant")
	// A read right after the flush can still see the object that the flush
	// replaced, which the snapshot does not protect. This session sees its own
	// commit of the snapshot, and so every flush before it.
	snapshotObjects := sysQuery(branchObjects, 1)
	require.NotEmpty(t, snapshotObjects)
	exec("drop database pick_gc_data")
	// Add a second data object so the merge can retire the object visible in
	// the tenant snapshot even when the dropped forks leave only tombstones.
	sysExec("create table pick_gc.root(k int primary key)")
	sysExec("data branch create table pick_gc.branch from pick_gc.root")
	sysExec(flush)
	sysExec("select mo_ctl('dn','inspect','merge trigger -t mo_catalog.mo_branch_metadata --kind l0 --l0-oneshot')")
	for deadline := time.Now().Add(45 * time.Second); ; {
		currentObjects := sysQuery(branchObjects, 1)
		stillVisible := slices.ContainsFunc(snapshotObjects, func(old []string) bool {
			return slices.ContainsFunc(currentObjects, func(current []string) bool {
				return current[0] == old[0]
			})
		})
		if !stillVisible {
			break
		}
		require.True(t, time.Now().Before(deadline), "the branch metadata merge did not retire the snapshot objects")
		time.Sleep(200 * time.Millisecond)
	}
	gcCtx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	assertDiskGCReclaimsProbe(t, gcCtx, admin, c, branchRestartScenario{
		database: "pick_gc", reclaimProbeTable: "probe",
	})
	for _, object := range snapshotObjects {
		require.FileExists(t, filepath.Join(c.(*cluster).options.dataPath, "s3", object[0]))
	}

	sysExec("restore account pick_tenant {snapshot='pick_tenant_state'}")
	const target = "select k,v from pick_gc_data.dst order by k"
	require.Equal(t, [][]string{{"1", "10"}}, query(target, 2))
	exec("create table pick_gc_data.independent(k int primary key,v int)")
	exec("insert into pick_gc_data.independent values(9,90)")
	exec("create snapshot pick_tenant_lo for account")
	exec("update pick_gc_data.src set v=52 where k=2")
	exec("insert into pick_gc_data.src values(3,80)")
	exec("create snapshot pick_tenant_hi for account")
	const pick = "data branch pick pick_gc_data.src into pick_gc_data.dst between snapshot pick_tenant_lo and pick_tenant_hi"
	for _, mode := range []string{"", " when conflict fail", " when conflict skip"} {
		_, err := tenant.ExecContext(t.Context(), pick+mode)
		require.ErrorContains(t, err, "branch history unavailable after restore")
		require.Equal(t, [][]string{{"1", "10"}}, query(target, 2))
	}
	exec("data branch pick pick_gc_data.src into pick_gc_data.independent between snapshot pick_tenant_lo and pick_tenant_hi when conflict fail")
	require.Equal(t, [][]string{{"2", "52"}, {"3", "80"}, {"9", "90"}},
		query("select k,v from pick_gc_data.independent order by k", 2))
	exec(pick + " when conflict accept")
	require.Equal(t, [][]string{{"1", "10"}, {"2", "52"}, {"3", "80"}}, query(target, 2))
}

func TestRestoredPickSurvivesOrdinaryReplacement(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		run := func(statements ...string) {
			t.Helper()
			for _, statement := range statements {
				_, err := conn.ExecContext(t.Context(), statement)
				require.NoError(t, err, statement)
			}
		}
		rows := func(table, want string) {
			t.Helper()
			var got string
			require.NoError(t, conn.QueryRowContext(t.Context(),
				"select coalesce(group_concat(concat_ws(':',k,v) order by k),'') from "+table).Scan(&got))
			require.Equal(t, want, got, table)
		}
		run("create database pick_lost_root", "use pick_lost_root",
			"begin",
			"create table root(k int primary key,v int)",
			"insert into root values(1,10),(2,20)",
			"data branch create table src from root",
			"data branch create table dst from root",
			"delete from dst where k=2",
			"create table other_root(k int primary key,v int)",
			"insert into other_root values(9,90)",
			"data branch create table other_child from other_root",
			"commit",
			"drop table root,other_root",
			"create snapshot pick_lost_state for database pick_lost_root",
			"drop database pick_lost_root",
			"restore database pick_lost_root {snapshot=pick_lost_state}",
			"drop snapshot pick_lost_state",
			"use pick_lost_root")
		rows("dst", "1:10")
		originID := func(table string) uint64 {
			t.Helper()
			var id uint64
			require.NoError(t, conn.QueryRowContext(t.Context(),
				"select coalesce(nullif(rel_logical_id,0),rel_id) from mo_catalog.mo_tables "+
					"where account_id=0 and reldatabase='pick_lost_root' and relname=?", table).Scan(&id))
			return id
		}
		srcID, dstID := originID("src"), originID("dst")
		originCount := func(want uint64) {
			t.Helper()
			var count uint64
			require.NoError(t, conn.QueryRowContext(t.Context(),
				"select count(*) from mo_catalog.mo_branch_restore_origin where logical_id in (?,?)", srcID, dstID).Scan(&count))
			require.Equal(t, want, count)
		}
		originCount(2)
		run("alter table src drop column v, add column v int default 17, algorithm=copy",
			"alter table src modify column v int, algorithm=copy")
		rows("src", "1:17,2:17")
		var retained uint64
		require.NoError(t, conn.QueryRowContext(t.Context(), "select count(*) from mo_catalog.mo_snapshots "+
			"where kind='branch' and database_name='pick_lost_root' and table_name='src'").Scan(&retained))
		require.Zero(t, retained)

		run("data branch create table child from src",
			"create table independent_fail(k int primary key,v int)",
			"create table independent_skip(k int primary key,v int)",
			"create snapshot pick_lost_lo for account sys",
			"update src set v=52 where k=2",
			"insert into src values(3,80)",
			"update child set v=62 where k=2",
			"create snapshot pick_lost_hi for account sys")
		const window = " between snapshot pick_lost_lo and pick_lost_hi"
		for _, tc := range []struct{ source, mode string }{
			{"src", ""},
			{"src", " when conflict fail"},
			{"src", " when conflict skip"},
			{"child", " when conflict skip"},
		} {
			_, err := conn.ExecContext(t.Context(), "data branch pick "+tc.source+" into dst"+window+tc.mode)
			require.ErrorContains(t, err, "branch history unavailable after restore")
			rows("dst", "1:10")
		}
		run("data branch pick src into independent_fail"+window,
			"data branch pick src into independent_skip"+window+" when conflict skip",
			"data branch pick src into other_child"+window+" when conflict skip")
		rows("independent_fail", "2:52,3:80")
		rows("independent_skip", "2:52,3:80")
		rows("other_child", "2:52,3:80,9:90")
		run("truncate table dst")
		originCount(2)
		_, err = conn.ExecContext(t.Context(), "data branch pick src into dst"+window+" when conflict skip")
		require.ErrorContains(t, err, "branch history unavailable after restore")
		rows("dst", "")
		run("data branch pick src into dst" + window + " when conflict accept")
		rows("dst", "2:52,3:80")
		run("drop snapshot pick_lost_hi", "drop snapshot pick_lost_lo")
		run("begin", "drop table src,independent_fail")
		originCount(1)
		run("rollback")
		originCount(2)
		run("drop table src,independent_fail")
		originCount(1)
		run("use mo_catalog", "drop database pick_lost_root")
		originCount(0)
	})
}

func TestBoundedPickBranchCreatedAfterRestore(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db := recoverySQLClient(t, cn)
		defer db.Close()

		for _, restored := range []bool{true, false} {
			schema := "pick_late_restored"
			if !restored {
				schema = "pick_late_independent"
			}
			t.Run(schema, func(t *testing.T) {
				ctx := t.Context()
				conn, err := db.Conn(ctx)
				require.NoError(t, err)
				defer conn.Close()
				run := func(statements ...string) {
					t.Helper()
					for _, statement := range statements {
						_, err := conn.ExecContext(ctx, statement)
						require.NoError(t, err, statement)
					}
				}
				checkRows := func(want string) {
					t.Helper()
					var rows string
					require.NoError(t, conn.QueryRowContext(ctx,
						"select group_concat(concat_ws(':',k,v) order by k) from root").Scan(&rows))
					require.Equal(t, want, rows)
				}
				a, b, lo, hi := schema+"_a", schema+"_b", schema+"_lo", schema+"_hi"
				const createRoot = "create table root(k int primary key,v int)"
				run("create database "+schema, "use "+schema, createRoot,
					"insert into root values(1,10),(2,20)",
					"create snapshot "+a+" for database "+schema,
					"delete from root where k=2", "create snapshot "+b+" for database "+schema,
					"drop database "+schema)
				if restored {
					run("restore database "+schema+" {snapshot="+b+"}", "use "+schema)
				} else {
					run("create database "+schema, "use "+schema, createRoot, "insert into root values(1,10)")
				}
				run("alter table root modify column v int, algorithm=copy",
					"data branch create table src from root{snapshot='"+a+"'}",
					"create snapshot "+lo+" for account sys",
					"update src set v=52 where k=2", "insert into src values(3,80)",
					"create snapshot "+hi+" for account sys")
				checkRows("1:10")
				pick := "data branch pick src into root between snapshot " + lo + " and " + hi
				if restored {
					for _, mode := range []string{"", " when conflict fail", " when conflict skip"} {
						_, err := conn.ExecContext(ctx, pick+mode)
						require.ErrorContains(t, err, "branch history unavailable after restore")
						checkRows("1:10")
					}
					run(pick + " when conflict accept")
				} else {
					run(pick)
				}
				checkRows("1:10,2:52,3:80")
				run("drop snapshot "+hi, "drop snapshot "+lo,
					"drop snapshot "+b, "drop snapshot "+a, "drop database "+schema)
			})
		}
	})
}
