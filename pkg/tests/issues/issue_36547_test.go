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

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue36547UnpartitionedUpdateAffectedRows(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()

		cn := testutils.RequireCN(t, cluster, 0)
		port := cn.GetServiceConfig().CN.Frontend.Port
		open := func(foundRows bool) *sql.DB {
			t.Helper()
			dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?clientFoundRows=%t", port, foundRows)
			return testutils.OpenMySQL(t, dsn)
		}
		conn := open(false)
		defer conn.Close()
		db := testutils.GetDatabaseName(t)
		testutils.RequireExec(t, ctx, conn, "create database `"+db+"`")
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			testutils.RequireExec(t, cleanupCtx, conn, "drop database `"+db+"`")
		}()

		table := "`" + db + "`.t"
		testutils.RequireExec(t, ctx, conn, "create table "+table+" (id int primary key, v int not null)")
		// With table statistics, unfiltered UPDATEs exceed the 10 MiB S3
		// write estimate at 300 bytes per input row. This needs no write-path
		// override or repeated DML to reach the threshold.
		const n int64 = 65536
		testutils.RequireExec(t, ctx, conn, fmt.Sprintf(
			"insert into %s select result, 0 from generate_series(1,%d) g", table, n))
		testutils.RequireExec(t, ctx, conn, "analyze table "+table)

		assertAffected := func(db *sql.DB, clause string, want int64) {
			t.Helper()
			result, err := db.ExecContext(ctx, "update "+table+" set "+clause)
			require.NoError(t, err)
			got, err := result.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, want, got, clause)
		}
		assertAffected(conn, "v = 1", n)
		const updateHalf = "v = if(id % 2 = 0, 2, v)"
		assertAffected(conn, updateHalf, n/2)
		assertAffected(conn, updateHalf, 0)
		assertAffected(conn, "v = 2 where id = 0", 0)
		assertAffected(conn, "v = 3 where id = 1", 1)

		foundConn := open(true)
		defer foundConn.Close()
		assertAffected(foundConn, "v = v", n)

		var count, correct int64
		require.NoError(t, conn.QueryRowContext(ctx,
			"select count(*), count(case when v = case when id = 1 then 3 when id % 2 = 0 then 2 else 1 end then 1 end) from "+table,
		).Scan(&count, &correct))
		require.Equal(t, n, count)
		require.Equal(t, n, correct)
	})
}
