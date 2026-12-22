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
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestFoundRowsCTASPropagation(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		db.SetMaxIdleConns(0)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()

		const dbName = "found_rows_ctas_test"
		_, err = db.ExecContext(ctx, "drop database if exists "+dbName)
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, "create database "+dbName)
		require.NoError(t, err)
		defer func() {
			_, _ = db.ExecContext(ctx, "drop database if exists "+dbName)
		}()

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, "use "+dbName)
		require.NoError(t, err)

		_, err = conn.ExecContext(ctx, "create table src (id int primary key)")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "insert into src values (1), (2), (3), (4), (5), (6)")
		require.NoError(t, err)

		// 1. Top-level CTAS observes preceding 3-row SELECT and preserves caller's count.
		var count int
		func() {
			rows, err := conn.QueryContext(ctx, "select id from src where id <= 3 order by id")
			require.NoError(t, err)
			defer rows.Close()
			for rows.Next() {
				count++
			}
			require.NoError(t, rows.Err())
		}()
		require.Equal(t, 3, count)

		_, err = conn.ExecContext(ctx, "create table saved as select found_rows() as n")
		require.NoError(t, err)
		var callerAfter uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select found_rows()").Scan(&callerAfter))
		require.EqualValues(t, 3, callerAfter)
		var saved uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select n from saved").Scan(&saved))
		require.EqualValues(t, 3, saved)

		// 2. Multi-row CTAS preserves caller's SQL_CALC_FOUND_ROWS count (6) instead of child row count (2).
		var first int
		require.NoError(t, conn.QueryRowContext(ctx, "select sql_calc_found_rows id from src order by id limit 1").Scan(&first))
		require.Equal(t, 1, first)
		_, err = conn.ExecContext(ctx, "create table saved_multi as select found_rows() as n, id from src where id <= 2 order by id")
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select found_rows()").Scan(&callerAfter))
		require.EqualValues(t, 6, callerAfter)
		var pairs [][2]uint64
		func() {
			rows, err := conn.QueryContext(ctx, "select n, id from saved_multi order by id")
			require.NoError(t, err)
			defer rows.Close()
			for rows.Next() {
				var n, id uint64
				require.NoError(t, rows.Scan(&n, &id))
				pairs = append(pairs, [2]uint64{n, id})
			}
			require.NoError(t, rows.Err())
		}()
		require.Equal(t, [][2]uint64{{6, 1}, {6, 2}}, pairs)

		// 3. Stored-procedure CTAS observes procedure-private count and preserves it through CALL.
		_, err = conn.ExecContext(ctx,
			"create procedure proc_ctas() 'begin select sql_calc_found_rows id from src where id <= 4 order by id limit 1; create table proc_saved as select found_rows() as n; set @in_proc_after = found_rows(); end'")
		require.NoError(t, err)
		var procRow int
		require.NoError(t, conn.QueryRowContext(ctx, "call proc_ctas()").Scan(&procRow))
		require.Equal(t, 1, procRow)
		var inProc, callerAfterProc uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select @in_proc_after, found_rows()").Scan(&inProc, &callerAfterProc))
		require.EqualValues(t, 4, inProc)
		require.EqualValues(t, 4, callerAfterProc)
		var procSaved uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select n from proc_saved").Scan(&procSaved))
		require.EqualValues(t, 4, procSaved)
	})
}
