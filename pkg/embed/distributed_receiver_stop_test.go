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

func TestDistributedCorrelatedAggregateAfterEarlyStop(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		connections := make([]*sql.Conn, 0, 2)
		for i := range 2 {
			cn, err := cluster.GetCNService(i)
			require.NoError(t, err)
			db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?readTimeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			defer db.Close()
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()
			connections = append(connections, conn)
		}
		admin := connections[0]
		_, err := admin.ExecContext(ctx, "create database qa_remote_receiver_stop")
		require.NoError(t, err)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cleanupCancel()
			_, err := admin.ExecContext(cleanupCtx, "drop database qa_remote_receiver_stop")
			require.NoError(t, err)
		}()
		for _, statement := range []string{
			"create table qa_remote_receiver_stop.o(k int)",
			"create table qa_remote_receiver_stop.i(k int, v int)",
			"create table qa_remote_receiver_stop.a(k int)",
			"insert into qa_remote_receiver_stop.o values (1),(2),(3),(4),(null)",
			"insert into qa_remote_receiver_stop.i values (1,7),(2,7),(3,8),(4,null)",
			"insert into qa_remote_receiver_stop.a values (1),(2),(2),(3),(6)",
		} {
			_, err := admin.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		for _, conn := range connections {
			_, err := conn.ExecContext(ctx, "use qa_remote_receiver_stop")
			require.NoError(t, err)
			for _, mode := range []int{2, 3} {
				_, err = conn.ExecContext(ctx, fmt.Sprintf("set session optimizer_hints='execType=%d'", mode))
				require.NoError(t, err)
				for range 5 {
					var value sql.NullInt64
					err = conn.QueryRowContext(ctx, `select (select min(v) from i where i.k < o.k)
						from o join a on true where o.k = 1 and a.k = 3`).Scan(&value)
					require.NoError(t, err)
					require.False(t, value.Valid)
				}
				var count int64
				err = conn.QueryRowContext(ctx, `select (select count(*) from i where i.k < o.k)
					from o join a on true where o.k = 1 and a.k = 3`).Scan(&count)
				require.NoError(t, err)
				require.Zero(t, count)
				var scalar int64
				err = conn.QueryRowContext(ctx, `select (select v from i where i.k < o.k)
					from o join a on true where o.k = 3 and a.k = 3`).Scan(&scalar)
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.EqualValues(t, 1242, mysqlErr.Number)
				rows, err := conn.QueryContext(ctx, `select o.k, (select min(v) from i where i.k < o.k)
					from o join a on true where (o.k = 1 or o.k = 3) and a.k = 2 order by o.k`)
				require.NoError(t, err)
				defer rows.Close()
				type resultRow struct {
					key   int
					value sql.NullInt64
				}
				var got []resultRow
				for rows.Next() {
					var item resultRow
					require.NoError(t, rows.Scan(&item.key, &item.value))
					got = append(got, item)
				}
				require.NoError(t, rows.Err())
				require.NoError(t, rows.Close())
				require.Len(t, got, 4)
				require.Equal(t, []int{1, 1, 3, 3}, []int{got[0].key, got[1].key, got[2].key, got[3].key})
				require.False(t, got[0].value.Valid)
				require.False(t, got[1].value.Valid)
				require.Equal(t, sql.NullInt64{Int64: 7, Valid: true}, got[2].value)
				require.Equal(t, got[2].value, got[3].value)
			}
		}
	})
}
