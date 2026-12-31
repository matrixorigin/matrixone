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

package sqlintegration

import (
	"context"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

const (
	issue26111SourceDB       = "issue_26111_source"
	issue26111BranchDB       = "issue_26111_branch"
	issue26111SnapshotBranch = "issue_26111_snapshot_branch"
	issue26111AccountBranch  = "issue_26111_account_branch"
	issue26111SnapshotName   = "issue_26111_snapshot"
	issue26111ExistingTarget = "issue_26111_existing"
	issue26111TargetAccount  = "i26111t"
)

func TestIssue26111DataBranchDatabaseWithCyclicForeignKeys(t *testing.T) {
	// This cross-account scenario owns a disposable fixture generation. Catalog
	// teardown repeats expensive DDL without adding a regression oracle; closing
	// the generation also isolates partial setup and canceled SQL from later tests.
	require.NoError(t, embed.CloseSingleCNBaseClusterTests())
	t.Cleanup(func() {
		if err := embed.CloseSingleCNBaseClusterTests(); err != nil {
			t.Errorf("issue 26111 fixture cleanup failed: %v", err)
		}
	})
	runSQLIntegration(t, func(c embed.Cluster) {
		runIssue26111DataBranchDatabaseWithCyclicForeignKeys(t, c)
	})
}

func runIssue26111DataBranchDatabaseWithCyclicForeignKeys(t *testing.T, c embed.Cluster) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	cn := testutils.RequireCN(t, c, 0)
	port := cn.GetServiceConfig().CN.Frontend.Port
	db := testutils.OpenMySQL(t, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
	db.SetMaxOpenConns(1)
	defer db.Close()
	testutils.RequireExec(t, ctx, db, "set role moadmin")
	require.NoError(t, testutils.WaitSystemBootstrap(ctx, db))

	const (
		sourceDB       = issue26111SourceDB
		branchDB       = issue26111BranchDB
		snapshotBranch = issue26111SnapshotBranch
		accountBranch  = issue26111AccountBranch
		snapshotName   = issue26111SnapshotName
		existingTarget = issue26111ExistingTarget
		targetAccount  = issue26111TargetAccount
	)
	testutils.RequireExec(t, ctx, db, "create database `"+sourceDB+"`")
	testutils.RequireExec(t, ctx, db, "create table `"+sourceDB+"`.`a` (id int primary key, b_id int)")
	testutils.RequireExec(t, ctx, db, "create table `"+sourceDB+"`.`b` (id int primary key, a_id int, constraint `fk_b_a` foreign key (a_id) references `"+sourceDB+"`.`a`(id))")
	testutils.RequireExec(t, ctx, db, "alter table `"+sourceDB+"`.`a` add constraint `fk_a_b` foreign key (b_id) references `"+sourceDB+"`.`b`(id)")
	testutils.RequireExec(t, ctx, db, "insert into `"+sourceDB+"`.`a` values (1, null)")
	testutils.RequireExec(t, ctx, db, "insert into `"+sourceDB+"`.`b` values (1, 1)")
	testutils.RequireExec(t, ctx, db, "update `"+sourceDB+"`.`a` set b_id = 1 where id = 1")
	testutils.RequireExec(t, ctx, db, "create database `"+existingTarget+"`")
	_, err := db.ExecContext(ctx, "data branch create database `"+existingTarget+"` from `"+sourceDB+"`")
	require.Error(t, err)
	var foreignKeyChecks int
	require.NoError(t, db.QueryRowContext(ctx, "select @@session.foreign_key_checks").Scan(&foreignKeyChecks))
	require.Equal(t, 1, foreignKeyChecks)

	testutils.RequireExec(t, ctx, db, "create snapshot "+snapshotName+" for database `"+sourceDB+"`")
	testutils.RequireExec(t, ctx, db, "data branch create database `"+branchDB+"` from `"+sourceDB+"`")
	testutils.RequireExec(t, ctx, db, "data branch create database `"+snapshotBranch+"` from `"+sourceDB+"` {snapshot='"+snapshotName+"'}")
	targetAccountID := testutils.CreateAccount(t, c, targetAccount, "111")
	testutils.RequireExec(t, ctx, db, "data branch create database `"+accountBranch+"` from `"+sourceDB+"` {snapshot='"+snapshotName+"'} to account `"+targetAccount+"`")
	var count int
	require.NoError(t, db.QueryRowContext(ctx,
		"select count(*) from mo_catalog.mo_database where account_id = ? and datname = ?", targetAccountID, accountBranch).Scan(&count))
	require.Equal(t, 1, count)

	for _, destination := range []string{branchDB, snapshotBranch} {
		var count int
		require.NoError(t, db.QueryRowContext(ctx,
			"select count(*) from `"+destination+"`.`a` a join `"+destination+"`.`b` b on a.b_id = b.id and b.a_id = a.id").Scan(&count))
		require.Equal(t, 1, count)
		require.NoError(t, db.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_foreign_keys where db_name = '"+destination+"' and refer_db_name = '"+destination+"' and ((table_name = 'a' and refer_table_name = 'b') or (table_name = 'b' and refer_table_name = 'a'))").Scan(&count))
		require.Equal(t, 2, count)
		_, err = db.ExecContext(ctx, "insert into `"+destination+"`.`a` values (2, 999)")
		require.Error(t, err)
		_, err = db.ExecContext(ctx, "insert into `"+destination+"`.`b` values (2, 999)")
		require.Error(t, err)
	}

	// The cross-account DDL returns only after commit. Verify visibility and FK
	// enforcement through the target account's public SQL path instead of three
	// open-ended catalog polling loops.
	targetDB := testutils.OpenMySQL(t, fmt.Sprintf(
		"%s#root#accountadmin:111@tcp(127.0.0.1:%d)/%s", targetAccount, port, accountBranch,
	))
	defer targetDB.Close()
	require.NoError(t, targetDB.PingContext(ctx))
	require.NoError(t, targetDB.QueryRowContext(ctx,
		"select count(*) from `a` a join `b` b on a.b_id = b.id and b.a_id = a.id").Scan(&count))
	require.Equal(t, 1, count)
	require.NoError(t, targetDB.QueryRowContext(ctx,
		"select count(*) from mo_catalog.mo_foreign_keys where db_name = '"+accountBranch+"' and refer_db_name = '"+accountBranch+"' and ((table_name = 'a' and refer_table_name = 'b') or (table_name = 'b' and refer_table_name = 'a'))").Scan(&count))
	require.Equal(t, 2, count)

	_, err = targetDB.ExecContext(ctx, "insert into `a` values (2, 999)")
	require.Error(t, err)
	_, err = targetDB.ExecContext(ctx, "insert into `b` values (2, 999)")
	require.Error(t, err)

	_, err = db.ExecContext(ctx, "data branch create database `"+accountBranch+"` from `"+sourceDB+"` {snapshot='"+snapshotName+"'} to account `"+targetAccount+"`")
	require.Error(t, err)
	require.NoError(t, db.QueryRowContext(ctx, "select @@session.foreign_key_checks").Scan(&foreignKeyChecks))
	require.Equal(t, 1, foreignKeyChecks)
	require.NoError(t, targetDB.QueryRowContext(ctx,
		"select count(*) from mo_catalog.mo_tables where reldatabase = '"+accountBranch+"' and relkind = 'r'").Scan(&count))
	require.Equal(t, 2, count)
	require.NoError(t, targetDB.QueryRowContext(ctx,
		"select count(*) from mo_catalog.mo_foreign_keys where db_name = '"+accountBranch+"' and refer_db_name = '"+accountBranch+"'").Scan(&count))
	require.Equal(t, 2, count)

	// Keep database lifecycle as an explicit product oracle, separate from fixture
	// cleanup: a branch with restored cyclic foreign keys must remain droppable.
	testutils.RequireExec(t, ctx, db, "drop database `"+branchDB+"`")
}
