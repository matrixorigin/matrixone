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
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func requireChildForeignKeyError(t *testing.T, err error, statement string) {
	t.Helper()
	var mysqlErr *mysql.MySQLError
	require.ErrorAs(t, err, &mysqlErr, statement)
	require.Equal(t, uint16(1452), mysqlErr.Number, statement)
	require.Equal(t, "23000", string(mysqlErr.SQLState[:]), statement)
	require.Equal(t, "Cannot add or update a child row: a foreign key constraint fails", mysqlErr.Message, statement)
}

func TestChildForeignKeyWireDiagnostics(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		value := func(statement string) int {
			t.Helper()
			var n int
			require.NoError(t, conn.QueryRowContext(ctx, statement).Scan(&n), statement)
			return n
		}
		ddl := func(table string) string {
			t.Helper()
			var name, definition string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table "+table).Scan(&name, &definition))
			return definition
		}
		reject := func(statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			requireChildForeignKeyError(t, err, statement)
		}

		exec("create database child_fk_wire")
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			_, err := db.ExecContext(cleanup, "drop database child_fk_wire")
			require.NoError(t, err)
		}()
		exec("use child_fk_wire")
		exec("set foreign_key_checks = 1")
		exec("create table p(id int primary key)")
		exec("insert into p values (1)")
		exec("create table c(id int primary key, pid int, foreign key(pid) references p(id))")
		reject("insert into c values (1, 999)")
		require.Zero(t, value("select count(*) from c"))
		exec("insert into c values (1, 1)")

		// COPY validates the backfill against the existing foreign key.
		exec("set foreign_key_checks = 0")
		exec("insert into c values (2, 999)")
		exec("set foreign_key_checks = 1")
		before := ddl("c")
		const copyAlter = "alter table c add column extra int, algorithm=copy"
		reject(copyAlter)
		require.Equal(t, before, ddl("c"))
		require.Equal(t, 1, value("select pid from c where id=1"))
		require.Equal(t, 999, value("select pid from c where id=2"))
		exec("update c set pid = 1 where id = 2")
		exec(copyAlter)
		require.Equal(t, 2, value("select count(*) from c where pid=1 and extra is null"))

		exec("create table inplace_child(id int primary key, pid int)")
		exec("insert into inplace_child values (1, 999)")
		before = ddl("inplace_child")
		reject("alter table inplace_child add constraint fk_inplace foreign key(pid) references p(id), algorithm=inplace")
		require.Equal(t, before, ddl("inplace_child"))
		require.Equal(t, 999, value("select pid from inplace_child where id=1"))
	})
}
