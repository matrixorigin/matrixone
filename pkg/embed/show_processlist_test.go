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
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestShowProcessListMySQLLayout(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		peer, err := db.Conn(ctx)
		require.NoError(t, err)
		defer peer.Close()
		observer, err := db.Conn(ctx)
		require.NoError(t, err)
		defer observer.Close()

		var peerID uint64
		require.NoError(t, peer.QueryRowContext(ctx, "select connection_id()").Scan(&peerID))
		require.Positive(t, peerID)
		var viewID uint64
		require.NoError(t, observer.QueryRowContext(ctx, fmt.Sprintf(
			"select id from information_schema.processlist where conn_id = %d", peerID)).Scan(&viewID))
		require.Equal(t, peerID, viewID)

		query := "select sleep(45) + 0, '" + strings.Repeat("界", 1200) + "'"
		queryCtx, cancelQuery := context.WithCancel(ctx)
		done := make(chan error, 1)
		defer func() {
			cancelQuery()
			<-done
		}()
		go func() {
			var slept int
			var value string
			done <- peer.QueryRowContext(queryCtx, query).Scan(&slept, &value)
			close(done)
		}()

		// Observe the active statement via the legacy table function before testing SHOW.
		probe := fmt.Sprintf("select info from processlist() p where conn_id = %d", peerID)
		require.Eventually(t, func() bool {
			var info string
			return observer.QueryRowContext(ctx, probe).Scan(&info) == nil && strings.HasPrefix(info, "select sleep(45) + 0, '")
		}, 10*time.Second, 20*time.Millisecond)

		var shownID uint64
		for _, tc := range []struct {
			stmt string
			info string
		}{
			{stmt: "show processlist", info: string([]rune(query)[:100])},
			{stmt: "show full processlist", info: query},
		} {
			t.Run(tc.stmt, func(t *testing.T) {
				rows := readShowProcessListRows(t, ctx, observer, tc.stmt)
				require.Contains(t, rows, peerID)
				row := rows[peerID]
				require.NotEmpty(t, row.user)
				require.Contains(t, row.host, "127.0.0.1:")
				shownID = row.id
				require.Equal(t, "Query", row.command)
				require.False(t, row.db.Valid)
				require.Equal(t, sql.NullString{String: tc.info, Valid: true}, row.info)
				require.GreaterOrEqual(t, row.seconds, int64(0))
			})
		}
		if t.Failed() {
			return
		}

		_, err = observer.ExecContext(ctx, fmt.Sprintf("kill query %d", shownID))
		require.NoError(t, err)
		select {
		case err := <-done:
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.Equal(t, uint16(1317), mysqlErr.Number)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}

		var sameID uint64
		require.NoError(t, peer.QueryRowContext(ctx, "select connection_id()").Scan(&sameID))
		require.Equal(t, peerID, sameID)
		_, err = peer.ExecContext(ctx, "use information_schema")
		require.NoError(t, err)
		// The OK packet can arrive before the server finishes the client command.
		idleCtx, cancelIdle := context.WithTimeout(ctx, 5*time.Second)
		defer cancelIdle()
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			rows := readShowProcessListRows(check, idleCtx, observer, "show full processlist")
			require.Contains(check, rows, peerID)
			row := rows[peerID]
			require.Equal(check, "Sleep", row.command)
			require.Equal(check, sql.NullString{String: "information_schema", Valid: true}, row.db)
			require.False(check, row.info.Valid)
			require.GreaterOrEqual(check, row.seconds, int64(0))
		}, 5*time.Second, 20*time.Millisecond)
		cancelIdle()

		_, err = observer.ExecContext(ctx, fmt.Sprintf("kill %d", shownID))
		require.NoError(t, err)
		require.Error(t, peer.QueryRowContext(ctx, "select 1").Scan(new(int)))
		require.NoError(t, ctx.Err())
	})
}

type showProcessListRow struct {
	id                  uint64
	user, host, command string
	db, info            sql.NullString
	seconds             int64
}

func readShowProcessListRows(t interface {
	require.TestingT
	Helper()
}, ctx context.Context, observer *sql.Conn, stmt string) map[uint64]showProcessListRow {
	t.Helper()
	rows, err := observer.QueryContext(ctx, stmt)
	require.NoError(t, err)
	defer rows.Close()
	names, err := rows.Columns()
	require.NoError(t, err)
	require.Equal(t, []string{"Id", "User", "Host", "db", "Command", "Time", "State", "Info"}, names)
	columns, err := rows.ColumnTypes()
	require.NoError(t, err)
	require.Equal(t, "BIGINT", columns[0].DatabaseTypeName())
	require.Equal(t, "INT", columns[5].DatabaseTypeName())

	result := make(map[uint64]showProcessListRow)
	for rows.Next() {
		var row showProcessListRow
		var state sql.NullString
		require.NoError(t, rows.Scan(&row.id, &row.user, &row.host, &row.db, &row.command, &row.seconds, &state, &row.info))
		require.Positive(t, row.id)
		require.NotContains(t, result, row.id)
		result[row.id] = row
	}
	require.NoError(t, rows.Err())
	return result
}

func TestShowProcessListTenantIsolation(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		systemDB, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer systemDB.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		sys, err := systemDB.Conn(ctx)
		require.NoError(t, err)
		defer sys.Close()

		_, err = sys.ExecContext(ctx, "create account processlist_scope admin_name 'admin' identified by 'processlist-test'")
		require.NoError(t, err)
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			_, err := sys.ExecContext(cleanup, "drop account processlist_scope")
			require.NoError(t, err)
		}()
		tenantDB, err := sql.Open("mysql", fmt.Sprintf("processlist_scope#admin#accountadmin:processlist-test@tcp(127.0.0.1:%d)/", port))
		require.NoError(t, err)
		defer tenantDB.Close()
		tenant, err := tenantDB.Conn(ctx)
		require.NoError(t, err)
		defer tenant.Close()

		var sysID, tenantID uint64
		require.NoError(t, sys.QueryRowContext(ctx, "select connection_id()").Scan(&sysID))
		require.NoError(t, tenant.QueryRowContext(ctx, "select connection_id()").Scan(&tenantID))
		require.NotEqual(t, sysID, tenantID)
		for _, stmt := range []string{"show processlist", "show full processlist"} {
			t.Run(stmt, func(t *testing.T) {
				require.Contains(t, readShowProcessListRows(t, ctx, sys, stmt), tenantID)
				visible := readShowProcessListRows(t, ctx, tenant, stmt)
				require.Contains(t, visible, tenantID)
				require.NotContains(t, visible, sysID)
			})
		}
	})
}
