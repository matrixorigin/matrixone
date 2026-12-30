// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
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
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
)

const dataBranchMergePickTxnError = "DATA BRANCH MERGE/PICK is not supported in transactions"

func TestDataBranchMerge(t *testing.T) {
	embed.RunBaseClusterTests(t,
		func(c embed.Cluster) {
			ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
			defer cancel()

			cn1, err := c.GetCNService(0)
			require.NoError(t, err)

			port := cn1.GetServiceConfig().CN.Frontend.Port
			dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port)
			sqlDB, err := sql.Open("mysql", dsn)
			require.NoError(t, err)
			defer sqlDB.Close()

			t.Log("merge simple LCA regression")
			runMergeSimpleLCARegression(t, ctx, sqlDB)

			t.Log("merge reuses explicit transactions while pick rejects them")
			runDataBranchMergePickExplicitTxn(t, ctx, sqlDB)

			t.Log("merge and pick reject autocommit off implicit transactions")
			runDataBranchMergePickAutocommitOff(t, ctx, sqlDB)
		},
	)
}

func TestDataBranchMergeScopesDestinationBySourceKeys(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		db, _ := openBranchTestDatabase(t, c)
		ctx := t.Context()

		execSQLDB(t, ctx, db, "create table origin (region varchar(8), id int, v int, primary key (region, id))")
		execSQLDB(t, ctx, db, "insert into origin values ('a',1,10),('a',2,20),('a',3,30),('a',4,40),('a',5,50),('a',6,60),('a',7,70),('a',9,90),('b',2,200)")
		execSQLDB(t, ctx, db, "data branch create table src from origin")
		execSQLDB(t, ctx, db, "data branch create table dst_accept from origin")
		execSQLDB(t, ctx, db, "update src set v = v + id where region = 'a' and id in (1,2,6)")
		execSQLDB(t, ctx, db, "delete from src where region = 'a' and id in (3,7,9)")
		execSQLDB(t, ctx, db, "insert into src values ('a',8,80)")

		for _, dst := range []string{"origin", "dst_accept"} {
			execSQLDB(t, ctx, db, "update "+dst+" set v = 99 where region = 'a' and id = 1")
			execSQLDB(t, ctx, db, "update "+dst+" set v = 10 where region = 'a' and id = 1")
			execSQLDB(t, ctx, db, "update "+dst+" set v = 23 where region = 'a' and id = 2")
			execSQLDB(t, ctx, db, "update "+dst+" set v = v + id where region = 'a' and id in (3,4)")
			execSQLDB(t, ctx, db, "update "+dst+" set v = 201 where region = 'b' and id = 2")
			execSQLDB(t, ctx, db, "delete from "+dst+" where region = 'a' and id in (5,6,9)")
		}

		rows := func(dst string) [][]string {
			return queryStringRows(t, ctx, db, "select region, id, v from "+dst+" order by region, id")
		}
		_, err := db.ExecContext(ctx, "data branch merge src into origin")
		var conflict *mysql.MySQLError
		require.ErrorAs(t, err, &conflict)
		require.Equal(t, moerr.ErrInternal, conflict.Number)
		require.Contains(t, conflict.Message, "conflict:")
		require.Equal(t, [][]string{
			{"a", "1", "10"}, {"a", "2", "23"}, {"a", "3", "33"}, {"a", "4", "44"}, {"a", "7", "70"}, {"b", "2", "201"},
		}, rows("origin"))

		execSQLDB(t, ctx, db, "data branch merge src into origin when conflict skip")
		require.Equal(t, [][]string{
			{"a", "1", "11"}, {"a", "2", "23"}, {"a", "3", "33"}, {"a", "4", "44"}, {"a", "8", "80"}, {"b", "2", "201"},
		}, rows("origin"))

		execSQLDB(t, ctx, db, "data branch merge src into dst_accept when conflict accept")
		require.Equal(t, [][]string{
			{"a", "1", "11"}, {"a", "2", "22"}, {"a", "4", "44"}, {"a", "6", "66"}, {"a", "8", "80"}, {"b", "2", "201"},
		}, rows("dst_accept"))
	})
}

func runMergeSimpleLCARegression(t *testing.T, parentCtx context.Context, db *sql.DB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parentCtx, 90*time.Second)
	defer cancel()

	dbName := testutils.GetDatabaseName(t)
	execSQLDB(t, ctx, db, fmt.Sprintf("create database `%s`", dbName))
	execSQLDB(t, ctx, db, fmt.Sprintf("use `%s`", dbName))
	defer func() {
		execSQLDB(t, ctx, db, "use mo_catalog")
		execSQLDB(t, ctx, db, fmt.Sprintf("drop database if exists `%s`", dbName))
	}()

	execSQLDB(t, ctx, db, "create table t0 (a int, b int, primary key(a))")
	execSQLDB(t, ctx, db, "insert into t0 values (1,1),(2,2),(3,3)")

	execSQLDB(t, ctx, db, "data branch create table t1 from t0")
	execSQLDB(t, ctx, db, "insert into t1 values (4,4)")

	execSQLDB(t, ctx, db, "data branch create table t2 from t0")
	execSQLDB(t, ctx, db, "insert into t2 values (5,5)")

	execSQLDB(t, ctx, db, "data branch merge t2 into t1")

	require.Equal(
		t,
		[][]string{
			{"1", "1"},
			{"2", "2"},
			{"3", "3"},
			{"4", "4"},
			{"5", "5"},
		},
		queryStringRows(t, ctx, db, "select a, b from t1 order by a"),
	)

	require.Equal(
		t,
		[][]string{
			{"t1", "INSERT", "4", "4"},
		},
		queryStringRows(t, ctx, db, "data branch diff t2 against t1"),
	)
}

func runDataBranchMergePickExplicitTxn(t *testing.T, parentCtx context.Context, db *sql.DB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parentCtx, 90*time.Second)
	defer cancel()

	dbName := testutils.GetDatabaseName(t)
	execSQLDB(t, ctx, db, fmt.Sprintf("create database `%s`", dbName))
	execSQLDB(t, ctx, db, fmt.Sprintf("use `%s`", dbName))
	defer func() {
		execSQLDB(t, ctx, db, "use mo_catalog")
		execSQLDB(t, ctx, db, fmt.Sprintf("drop database if exists `%s`", dbName))
	}()

	execSQLDB(t, ctx, db, "create table base (id int primary key, v int)")
	execSQLDB(t, ctx, db, "insert into base values (1,1),(2,2)")

	execSQLDB(t, ctx, db, "data branch create table src from base")
	execSQLDB(t, ctx, db, "update src set v = 9 where id = 1")

	execSQLDB(t, ctx, db, "begin")
	execSQLDB(t, ctx, db, "data branch merge src into base when conflict accept")
	execSQLDB(t, ctx, db, "rollback")
	require.Equal(t, [][]string{{"1", "1"}, {"2", "2"}}, queryStringRows(t, ctx, db, "select id, v from base order by id"))

	execSQLDB(t, ctx, db, "begin")
	execSQLDB(t, ctx, db, "data branch merge src into base when conflict accept")
	execSQLDB(t, ctx, db, "commit")
	require.Equal(t, [][]string{{"1", "9"}, {"2", "2"}}, queryStringRows(t, ctx, db, "select id, v from base order by id"))

	execSQLDB(t, ctx, db, "data branch create table pick_src from base")
	execSQLDB(t, ctx, db, "insert into pick_src values (3,3)")
	execSQLDB(t, ctx, db, "begin")
	errMsg := execExpectError(t, ctx, db, "data branch pick pick_src into base keys(3)")
	require.Contains(t, errMsg, dataBranchMergePickTxnError)
	execSQLDB(t, ctx, db, "rollback")

	execSQLDB(t, ctx, db, "begin")
	execSQLDB(t, ctx, db, "create table uncommitted_source (id int primary key, v int)")
	execSQLDB(t, ctx, db, "insert into uncommitted_source values (3,3)")
	_, err := db.ExecContext(ctx, "data branch merge uncommitted_source into base when conflict skip")
	execSQLDB(t, ctx, db, "rollback")
	var unpublished *mysql.MySQLError
	require.ErrorAs(t, err, &unpublished)
	require.Equal(t, moerr.ErrNotSupported, unpublished.Number)
	require.Contains(t, unpublished.Message, "DATA BRANCH on a current table with uncommitted writes")
	require.Equal(t, [][]string{{"1", "9"}, {"2", "2"}}, queryStringRows(t, ctx, db, "select id, v from base order by id"))

	// Before catalog publication, the partitioned operand is a raw txnTable,
	// not the combined delegate used by previously committed relations.
	execSQLDB(t, ctx, db, "create table base_part (id int primary key, v int) partition by range columns(id) (partition p0 values less than (10), partition p1 values less than (MAXVALUE))")
	execSQLDB(t, ctx, db, "insert into base_part values (1,1),(11,11)")
	execSQLDB(t, ctx, db, "begin")
	execSQLDB(t, ctx, db, "create table uncommitted_partitioned_source (id int primary key, v int) partition by range columns(id) (partition p0 values less than (10), partition p1 values less than (MAXVALUE))")
	execSQLDB(t, ctx, db, "insert into uncommitted_partitioned_source values (3,3),(13,13)")
	_, err = db.ExecContext(ctx, "data branch merge uncommitted_partitioned_source into base_part when conflict skip")
	require.ErrorAs(t, err, &unpublished)
	require.Equal(t, moerr.ErrNotSupported, unpublished.Number)
	require.Contains(t, unpublished.Message, "DATA BRANCH on a current table with uncommitted writes")
	execSQLDB(t, ctx, db, "rollback")
	require.Equal(t, [][]string{{"1", "1"}, {"11", "11"}}, queryStringRows(t, ctx, db, "select id, v from base_part order by id"))
}

func runDataBranchMergePickAutocommitOff(t *testing.T, parentCtx context.Context, db *sql.DB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parentCtx, 90*time.Second)
	defer cancel()

	dbName := testutils.GetDatabaseName(t)
	execSQLDB(t, ctx, db, fmt.Sprintf("create database `%s`", dbName))
	execSQLDB(t, ctx, db, fmt.Sprintf("use `%s`", dbName))
	defer func() {
		execSQLDB(t, ctx, db, "set autocommit = 1")
		execSQLDB(t, ctx, db, "use mo_catalog")
		execSQLDB(t, ctx, db, fmt.Sprintf("drop database if exists `%s`", dbName))
	}()

	execSQLDB(t, ctx, db, "create table base (id int primary key, v int)")
	execSQLDB(t, ctx, db, "insert into base values (1,1),(2,2)")

	execSQLDB(t, ctx, db, "data branch create table merge_src from base")
	execSQLDB(t, ctx, db, "update merge_src set v = 9 where id = 1")

	// MERGE/PICK must be rejected immediately under autocommit=0, even when
	// they are the first statement and no implicit transaction is active yet.
	// Otherwise they would commit in a separate background transaction and
	// the following ROLLBACK could not undo them.
	execSQLDB(t, ctx, db, "set autocommit = 0")
	errMsg := execExpectError(t, ctx, db, "data branch merge merge_src into base when conflict accept")
	require.Contains(t, errMsg, dataBranchMergePickTxnError)
	execSQLDB(t, ctx, db, "rollback")
	execSQLDB(t, ctx, db, "set autocommit = 1")

	require.Equal(
		t,
		[][]string{
			{"1", "1"},
			{"2", "2"},
		},
		queryStringRows(t, ctx, db, "select id, v from base order by id"),
	)

	execSQLDB(t, ctx, db, "data branch create table pick_src from base")
	execSQLDB(t, ctx, db, "insert into pick_src values (3,3)")

	execSQLDB(t, ctx, db, "set autocommit = 0")
	errMsg = execExpectError(t, ctx, db, "data branch pick pick_src into base keys(3)")
	require.Contains(t, errMsg, dataBranchMergePickTxnError)
	execSQLDB(t, ctx, db, "rollback")
	execSQLDB(t, ctx, db, "set autocommit = 1")

	require.Equal(
		t,
		[][]string{
			{"1", "1"},
			{"2", "2"},
		},
		queryStringRows(t, ctx, db, "select id, v from base order by id"),
	)
}
