//go:build integration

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

package frontend_test

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
)

func TestMySQLTextQueryMultiStatements(t *testing.T) {
	runNativeViewSchemaCluster(t, func(cn embed.ServiceOperator, _ cnservice.Service) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		port := strconv.FormatInt(cn.GetServiceConfig().CN.Frontend.Port, 10)
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
				cfg := mysql.NewConfig()
				cfg.User, cfg.Passwd = "dump", "111"
				cfg.Net, cfg.Addr = "tcp", net.JoinHostPort("127.0.0.1", port)
				cfg.MultiStatements = enabled
				db, err := sql.Open("mysql", cfg.FormatDSN())
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, db.Close()) })
				conn, err := db.Conn(ctx)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, conn.Close()) })

				if enabled {
					testNegotiatedTextQueryResults(t, ctx, conn)
					return
				}

				value := func(query string) int {
					t.Helper()
					var out int
					require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&out))
					return out
				}
				_, err = conn.ExecContext(ctx, "set @admission_marker = 0")
				require.NoError(t, err)

				var initialMode string
				require.NoError(t, conn.QueryRowContext(ctx, "select @@session.sql_mode").Scan(&initialMode))

				const rejectedBatch = "set @admission_marker = 1; select 1"
				const modeBatch = "set session sql_mode = 'ANSI_QUOTES'; select 1"
				for _, query := range []string{rejectedBatch, modeBatch} {
					_, err := conn.ExecContext(ctx, query)
					var mysqlErr *mysql.MySQLError
					require.ErrorAs(t, err, &mysqlErr)
					require.EqualValues(t, 1064, mysqlErr.Number)
					require.Equal(t, "42000", string(mysqlErr.SQLState[:]))
				}
				require.Zero(t, value("select @admission_marker"))
				var mode string
				require.NoError(t, conn.QueryRowContext(ctx, "select @@session.sql_mode").Scan(&mode))
				require.Equal(t, initialMode, mode)
				require.Equal(t, 1, value("select 1 /* ; */;"))

				stmt, err := conn.PrepareContext(ctx, "select cast(? as signed)")
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, stmt.Close()) })
				var bound int
				require.NoError(t, stmt.QueryRowContext(ctx, 7).Scan(&bound))
				require.Equal(t, 7, bound)
			})
		}
	})
}

func testNegotiatedTextQueryResults(t *testing.T, ctx context.Context, conn *sql.Conn) {
	t.Helper()
	rows, err := conn.QueryContext(ctx, "select 1; select 2")
	require.NoError(t, err)
	defer rows.Close()
	for _, want := range []int{1, 2} {
		var got int
		require.True(t, rows.Next())
		require.NoError(t, rows.Scan(&got))
		require.Equal(t, want, got)
		require.False(t, rows.Next())
		require.Equal(t, want == 1, rows.NextResultSet())
		require.NoError(t, rows.Err())
	}
	_, err = conn.ExecContext(ctx, "select 3 into @multi_a; select 4 into @multi_b")
	require.NoError(t, err)
	var a, b int
	require.NoError(t, conn.QueryRowContext(ctx, "select @multi_a, @multi_b").Scan(&a, &b))
	require.Equal(t, 3, a)
	require.Equal(t, 4, b)
}
