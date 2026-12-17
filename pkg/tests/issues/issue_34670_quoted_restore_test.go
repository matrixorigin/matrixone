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

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

// RESTORE FROM PITR takes a timestamp literal and cannot be prepared. Supply a
// fresh timestamp from the test client and verify the restored row on both CNs.
func TestIssue34670QuotedTableRestore(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		testIssue34670QuotedTableRestore(t, cluster)
	})
}

func testIssue34670QuotedTableRestore(t *testing.T, cluster embed.Cluster) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	openCN := func(index int) (*sql.DB, embed.ServiceOperator) {
		t.Helper()
		cn, err := cluster.GetCNService(index)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		require.NoError(t, testutils.WaitSystemBootstrap(ctx, db))
		return db, cn
	}
	writer, writerCN := openCN(0)
	restorer, restorerCN := openCN(1)

	// The next statement on another CN can take a snapshot older than the
	// preceding commit. Wait for logtail application before that statement,
	// then check its result once so a wrong restore cannot pass on retry.
	waitCrossCN := func(t *testing.T, from, to embed.ServiceOperator) {
		t.Helper()
		commitTS := from.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
		require.False(t, commitTS.IsEmpty())
		testutils.WaitLogtailApplied(t, commitTS, to)
	}

	exec := func(t *testing.T, db *sql.DB, statement string) {
		t.Helper()
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, "%s", statement)
	}
	assertValue := func(t *testing.T, db *sql.DB, table, want string) {
		t.Helper()
		var value string
		err := db.QueryRowContext(ctx, "select v from "+table+" where id = 1").Scan(&value)
		require.NoError(t, err)
		require.Equal(t, want, value)
	}
	assertTarget := func(t *testing.T, query, object, wantDatabase, wantTable string) {
		t.Helper()
		var database, table string
		require.NoError(t, restorer.QueryRowContext(ctx, query, object).Scan(&database, &table))
		require.Equal(t, wantDatabase, database)
		require.Equal(t, wantTable, table)
	}

	for _, tc := range []struct {
		name, database, table string
		snapshot              bool
	}{
		{"backtick", "pitr_quote_backtick", "t`tick", false},
		{"apostrophe", "pitr_quote_apostrophe", "t'quote", true},
		{"backslash", "pitr_quote_backslash", `t\name`, true},
		{"plain", "pitr_quote_plain", "plain", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database, table := sqlquote.Ident(tc.database), sqlquote.Ident(tc.table)
			qualified := database + "." + table
			policy := "pitr_34670_" + tc.name
			snapshot := "snapshot_34669_" + tc.name
			exec(t, writer, "create database "+database)
			exec(t, writer, "create table "+qualified+" (id int primary key, v varchar(16))")
			exec(t, writer, "insert into "+qualified+" values (1, 'before')")
			if tc.snapshot {
				exec(t, writer, "create snapshot "+snapshot+" for table "+database+" "+table)
				waitCrossCN(t, writerCN, restorerCN)
				assertTarget(t, "select database_name, table_name from mo_catalog.mo_snapshots where sname = ?", snapshot, tc.database, tc.table)
			}
			exec(t, writer, "create pitr "+policy+" for table "+database+" "+table+" range 1 'h'")
			waitCrossCN(t, writerCN, restorerCN)
			assertTarget(t, "select database_name, table_name from mo_catalog.mo_pitr where pitr_name = ?", policy, tc.database, tc.table)

			// The restore point must lie after PITR creation and before the update.
			restorePoint := time.Now().Truncate(time.Second).Add(time.Second)
			time.Sleep(time.Until(restorePoint.Add(time.Millisecond)))
			exec(t, writer, "update "+qualified+" set v = 'after' where id = 1")
			waitCrossCN(t, writerCN, restorerCN)
			assertValue(t, restorer, qualified, "after")
			exec(t, restorer, fmt.Sprintf("restore database %s table %s from pitr %s '%s'",
				database, table, policy, restorePoint.Format(time.DateTime)))
			waitCrossCN(t, restorerCN, writerCN)
			assertValue(t, writer, qualified, "before")
			assertValue(t, restorer, qualified, "before")

			if tc.snapshot {
				exec(t, writer, "update "+qualified+" set v = 'after' where id = 1")
				waitCrossCN(t, writerCN, restorerCN)
				exec(t, restorer, "restore table "+qualified+"{snapshot='"+snapshot+"'}")
				waitCrossCN(t, restorerCN, writerCN)
				assertValue(t, writer, qualified, "before")
				assertValue(t, restorer, qualified, "before")
				exec(t, writer, "drop snapshot "+snapshot)
			}
			exec(t, writer, "drop pitr "+policy)
			exec(t, writer, "drop database "+database)
		})
	}

	t.Run("database restore and missing historical table", func(t *testing.T) {
		const database = "pitr_quote_db_control"
		const qualified = database + ".`t``tick`"
		const policy = "pitr_34670_database"
		exec(t, writer, "create database "+database)
		exec(t, writer, "create table "+qualified+" (id int primary key, v varchar(16))")
		exec(t, writer, "insert into "+qualified+" values (1, 'before')")
		exec(t, writer, "create pitr "+policy+" for database "+database+" range 1 'h'")

		restorePoint := time.Now().Truncate(time.Second).Add(time.Second)
		time.Sleep(time.Until(restorePoint.Add(time.Millisecond)))
		point := restorePoint.Format(time.DateTime)
		exec(t, writer, "update "+qualified+" set v = 'after' where id = 1")
		waitCrossCN(t, writerCN, restorerCN)
		_, err := restorer.ExecContext(ctx, "restore database "+database+" table `missing``table` from pitr "+policy+" '"+point+"'")
		require.ErrorContains(t, err, "table 'missing`table' does not exists at timestamp")
		assertValue(t, restorer, qualified, "after")

		exec(t, restorer, "restore database "+database+" from pitr "+policy+" '"+point+"'")
		waitCrossCN(t, restorerCN, writerCN)
		assertValue(t, writer, qualified, "before")
		assertValue(t, restorer, qualified, "before")
		exec(t, writer, "drop pitr "+policy)
		exec(t, writer, "drop database "+database)
	})
}
