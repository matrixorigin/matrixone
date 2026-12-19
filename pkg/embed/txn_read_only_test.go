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

package embed

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestReadOnlyTransactionSQL(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx := t.Context()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(t *testing.T, statements ...string) {
			t.Helper()
			for _, statement := range statements {
				_, err := conn.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
			}
		}
		checkError := func(t *testing.T, statement string, number uint16, state string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			requireReadOnlySQLError(t, statement, err, number, state)
		}
		checkValue := func(t *testing.T, statement string, want int) {
			t.Helper()
			var got int
			require.NoError(t, conn.QueryRowContext(ctx, statement).Scan(&got), statement)
			require.Equal(t, want, got, statement)
		}

		exec(t, "create database txn_access_mode", "use txn_access_mode")
		defer func() {
			exec(t, "rollback", "set autocommit = 1", "set session transaction read write", "drop database txn_access_mode")
		}()
		exec(t,
			"create table persistent_t (id int primary key, n int)",
			"insert into persistent_t values (1, 10)",
			"create temporary table temp_t (id int primary key, n int)",
			"insert into temp_t values (1, 20)",
			"create sequence seq start with 100",
			"prepare put from 'insert into persistent_t values (2, 20)'",
		)
		binary, err := conn.PrepareContext(ctx, "insert into persistent_t values (?, 40)")
		require.NoError(t, err)
		defer binary.Close()

		t.Run("truncate commits before checking the new transaction mode", func(t *testing.T) {
			exec(t, "create table truncate_t (id int primary key)", "insert into truncate_t values (1)")
			exec(t, "start transaction read only", "truncate table truncate_t", "rollback")
			checkValue(t, "select count(*) from truncate_t", 0)
			exec(t, "insert into truncate_t values (1)", "set session transaction read only")
			defer exec(t, "set session transaction read write")
			checkError(t, "truncate table truncate_t", 1792, "25006")
			checkValue(t, "select count(*) from truncate_t", 1)
		})

		t.Run("bound plans", func(t *testing.T) {
			exec(t, "start transaction read only")
			defer exec(t, "rollback")
			for _, statement := range []string{
				"insert into persistent_t values (2, 20)",
				"update persistent_t as temp_t join temp_t as scratch on scratch.id = temp_t.id set temp_t.n = 40",
				"delete temp_t from persistent_t as temp_t join temp_t as scratch on scratch.id = temp_t.id",
				"replace into persistent_t values (1, 20)",
				"insert into persistent_t values (1, 30) on duplicate key update n = 30",
				"select d.id from (select id from persistent_t for update) as d",
				"with temp_t as (select id from persistent_t for update) select id from temp_t",
				"select nextval('seq')",
				"select setval('seq', 400, false)",
				"insert into temp_t values (5, 50) on duplicate key update n = nextval('seq')",
				"set @x = nextval('seq')",
				"do (select id from persistent_t for update)",
				"execute put",
			} {
				t.Run(statement, func(t *testing.T) { checkError(t, statement, 1792, "25006") })
			}
			_, err := binary.ExecContext(ctx, 4)
			requireReadOnlySQLError(t, "binary EXECUTE", err, 1792, "25006")
			exec(t,
				"insert into temp_t values (2, 30)",
				"insert into temp_t values (2, 40) on duplicate key update n = 50",
				"replace into temp_t values (2, 60)",
				"update temp_t as persistent_t set persistent_t.n = 70 where persistent_t.id = 2",
				"update temp_t as scratch join persistent_t as src on scratch.id = src.id set scratch.n = 75",
				"delete from temp_t where id = 1",
				"explain select nextval('seq')",
				"explain force execute put",
			)
			checkValue(t, "select n from temp_t where id = 2 for update", 70)
			checkValue(t, "select d.id from (select id from persistent_t for share) as d", 1)
			checkValue(t, "select n from persistent_t where id = 1", 10)
		})
		checkValue(t, "select nextval('seq')", 100)

		t.Run("procedure EXECUTE and nested CALL", func(t *testing.T) {
			exec(t,
				"create procedure inner_put() 'begin prepare in_proc from ''insert into persistent_t values (3, 30)''; execute in_proc; end'",
				"create procedure outer_put() 'begin call inner_put(); end'",
				"create procedure temp_put() 'begin prepare in_temp from ''insert into temp_t values (6, 60)''; execute in_temp; deallocate prepare in_temp; end'",
				"start transaction read only",
			)
			defer exec(t, "rollback")
			checkError(t, "call inner_put()", 1792, "25006")
			exec(t, "deallocate prepare in_proc")
			checkError(t, "call outer_put()", 1792, "25006")
			exec(t, "deallocate prepare in_proc", "call temp_put()")
			checkValue(t, "select n from temp_t where id = 6", 60)
			checkValue(t, "select count(*) from persistent_t", 1)
		})

		t.Run("one shot and chain", func(t *testing.T) {
			exec(t, "set autocommit = 0", "set transaction read only",
				"select case when true then (select 7) else 0 end", "do timestampdiff(day, '2026-01-01', '2026-01-02')",
				"prepare scalar_stmt from 'select 1'", "execute scalar_stmt", "begin", "set @x = 1")
			checkError(t, "set transaction read write", 1568, "25001")
			checkError(t, "execute put", 1792, "25006")
			exec(t, "commit and chain")
			checkError(t, "execute put", 1792, "25006")
			exec(t, "rollback and chain")
			checkError(t, "execute put", 1792, "25006")
			exec(t, "rollback", "set autocommit = 1", "set transaction read only")
			checkError(t, "execute put", 1792, "25006")
			exec(t, "set transaction read only")
			checkValue(t, "select id from persistent_t", 1)
			exec(t, "execute put", "delete from persistent_t where id = 2")
			exec(t, "set transaction read only", "do (select id from persistent_t)", "execute put")
			checkValue(t, "select count(*) from persistent_t", 2)
		})

		t.Run("session and explicit overrides", func(t *testing.T) {
			exec(t, "set session transaction read only")
			checkValue(t, "select @@session.tx_read_only", 1)
			checkError(t, "delete from persistent_t where id = 2", 1792, "25006")
			exec(t, "start transaction read write", "delete from persistent_t where id = 2",
				"commit and chain", "execute put", "commit", "set @@tx_read_only = 0")
			exec(t, "delete from persistent_t where id = 2")
			checkError(t, "execute put", 1792, "25006")
			exec(t, "set session tx_read_only = 'OFF'", "execute put")
			checkValue(t, "select @@session.transaction_read_only", 0)
		})

		t.Run("global default and alias", func(t *testing.T) {
			exec(t, "set global transaction read only")
			defer exec(t, "set global transaction read write")
			checkValue(t, "select @@global.tx_read_only", 1)
			checkValue(t, "select @@session.tx_read_only", 0)
			fresh, err := db.Conn(ctx)
			require.NoError(t, err)
			defer fresh.Close()
			var value int
			require.NoError(t, fresh.QueryRowContext(ctx, "select @@transaction_read_only").Scan(&value))
			require.Equal(t, 1, value)
		})

		t.Run("multi-clause global and session restore", func(t *testing.T) {
			defer exec(t, "set session transaction read write", "set global transaction read write")
			exec(t,
				"set transaction isolation level read committed",
				"set global transaction isolation level read committed , read write , isolation level read committed , read only",
				"set session transaction isolation level read committed , read write , isolation level read committed , read only",
				"set session transaction isolation level read committed , isolation level read uncommitted , isolation level repeatable read , isolation level serializable",
				"set session transaction read write",
				"set global transaction read write",
			)
			checkValue(t, "select @@session.transaction_read_only", 0)
			checkValue(t, "select @@global.transaction_read_only", 0)
			freshDB, err := sql.Open("mysql", dsn)
			require.NoError(t, err)
			defer freshDB.Close()
			var value int
			require.NoError(t, freshDB.QueryRowContext(ctx, "select @@transaction_read_only").Scan(&value))
			require.Equal(t, 0, value)
			_, err = freshDB.ExecContext(ctx, "create database if not exists ro_restore_probe_db")
			require.NoError(t, err)
			_, err = freshDB.ExecContext(ctx, "drop database ro_restore_probe_db")
			require.NoError(t, err)
		})
	})
}

func requireReadOnlySQLError(t *testing.T, statement string, err error, number uint16, state string) {
	t.Helper()
	var sqlErr *mysql.MySQLError
	require.ErrorAs(t, err, &sqlErr, statement)
	require.Equal(t, number, sqlErr.Number, statement)
	require.Equal(t, state, string(sqlErr.SQLState[:]), statement)
}
