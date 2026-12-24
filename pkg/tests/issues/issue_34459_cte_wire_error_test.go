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

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// TestIssue34459RecursiveCTEWireError verifies the client-visible contract
// through MatrixOne's real MySQL frontend. The internal moerr code remains
// ErrCheckRecursiveLevel, while the wire packet must use MySQL errno 3636 and
// SQLSTATE HY000.
func TestIssue34459RecursiveCTEWireError(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()

		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf(
			"dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		var originalDepth int64
		require.NoError(t, conn.QueryRowContext(ctx,
			"select @@session.cte_max_recursion_depth").Scan(&originalDepth))
		defer func() {
			restoreCtx, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			if _, err := conn.ExecContext(restoreCtx,
				fmt.Sprintf("set session cte_max_recursion_depth = %d", originalDepth)); err != nil {
				t.Errorf("restore cte_max_recursion_depth: %v", err)
			}
		}()

		// 4.2-dev counts the final empty iteration toward the recursion limit.
		_, err = conn.ExecContext(ctx, "set session cte_max_recursion_depth = 2")
		require.NoError(t, err)

		var maxN int64
		require.NoError(t, conn.QueryRowContext(ctx, `
			with recursive r(n) as (
				select 1
				union all
				select n + 1 from r where n < 2
			)
			select max(n) from r`).Scan(&maxN))
		require.Equal(t, int64(2), maxN,
			"one productive recursive level and its terminating iteration fit the configured limit")

		err = conn.QueryRowContext(ctx, `
			with recursive r(n) as (
				select 1
				union all
				select n + 1 from r where n < 4
			)
			select max(n) from r`).Scan(&maxN)
		require.Error(t, err)
		var wireErr *mysql.MySQLError
		require.ErrorAs(t, err, &wireErr,
			"the recursion limit must surface as a typed MySQL protocol error")
		require.Equal(t, uint16(3636), wireErr.Number)
		require.Equal(t, "HY000", string(wireErr.SQLState[:]))
		require.Contains(t, wireErr.Message, "recursive level out of range")

		var one int64
		require.NoError(t, conn.QueryRowContext(ctx, "select 1").Scan(&one))
		require.Equal(t, int64(1), one,
			"the same protocol connection remains usable after the error")
	})
}
