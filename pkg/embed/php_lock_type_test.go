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
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestPHPCompatibilityLockAndTypeBoundaries(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()

		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const database = "php_lock_type_bounds"
		exec := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec("DROP DATABASE IF EXISTS " + database)
		exec("CREATE DATABASE " + database)
		defer func() {
			_, _ = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+database)
		}()
		exec("USE " + database)
		exec("set session mo_mysql_ddl_compat=1")
		exec("create table jobs(id int primary key, v boolean, t tinyint(1))")
		exec("insert into jobs values (3,-0.5,5),(1,1.7,7),(2,3,9)")
		var v, count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from information_schema.columns where table_schema=database() and table_name='jobs' and lower(column_type)='tinyint(1)'").Scan(&count))
		require.Equal(t, 2, count)
		for _, q := range []string{"update jobs set v=0 where id=2", "delete from jobs where id=2", "delete from jobs"} {
			exec("begin")
			exec("savepoint a")
			exec(q)
			exec("rollback to savepoint a")
			exec("commit")
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*), sum(v) from jobs").Scan(&count, &v))
			require.Equal(t, 3, count)
			require.Equal(t, 4, v)
		}

		exec("create table boundaries(id int primary key, b tinyint(1))")
		exec("insert into boundaries values(1,0.49999999999999999),(2,127.499999999999999),(3,-128.499999999999999),(4,-0.49999999999999999)")
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from boundaries where (id in (1,4) and b=0) or (id=2 and b=127) or (id=3 and b=-128)").Scan(&count))
		require.Equal(t, 4, count)

		var diagnostic *mysql.MySQLError
		exec("update boundaries set b=128 where id=99")
		exec("update boundaries set b=cast(-128.5 as double) where id=99")
		for _, q := range []string{"update boundaries set b=128 where id=1", "update boundaries set b=-128.5 where id=1",
			"update boundaries set b=cast(-128.5 as double) where id=1",
			"update boundaries set b=cast(-128.5 as float) where id=1"} {
			_, err = conn.ExecContext(ctx, q)
			require.ErrorAs(t, err, &diagnostic)
			require.Equal(t, uint16(1264), diagnostic.Number)
			require.Equal(t, "22003", string(diagnostic.SQLState[:]))
		}
		require.NoError(t, conn.QueryRowContext(ctx, "select b from boundaries where id=1").Scan(&v))
		require.Zero(t, v)
		err = conn.QueryRowContext(ctx, "select regexp_like(concat('a',char(10),'b'), '^b$', 'm')").Scan(&v)
		require.ErrorAs(t, err, &diagnostic)
		require.Equal(t, uint16(3995), diagnostic.Number)
		require.NoError(t, conn.QueryRowContext(ctx, "select regexp_like(concat('a',convert(char(10) using utf8mb4),'b'), '^b$', 'm')").Scan(&v))
		require.Equal(t, 1, v)

		// The third reader must still be able to claim the unreturned row.
		for i, want := range []int{1, 2, 3} {
			tx, err := db.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer tx.Rollback()
			q := "select id from " + database + ".jobs order by id limit 1 for update skip locked"
			require.NoError(t, tx.QueryRowContext(ctx, q).Scan(&v))
			require.Equal(t, want, v, "reader %d", i)
		}
	})
}
