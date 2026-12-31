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

package sqlintegration

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

// SHOW ACCOUNTS does not count temporary tables. It counts a permanent table with
// a name like that of a temporary one.
func TestShowAccountsCountsTables(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
		defer cancel()
		cn := testutils.RequireCN(t, cluster, 0)
		db := testutils.OpenCN(t, cn)
		defer db.Close()
		const schema = "show_accounts_counts"
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		conn := testutils.RequireConn(t, ctx, db)
		defer conn.Close()
		tables := func() (count int) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, "show accounts like 'sys'")
			require.NoError(t, err)
			defer rows.Close()
			columns, err := rows.Columns()
			require.NoError(t, err)
			values, dest := make([]sql.RawBytes, len(columns)), make([]any, len(columns))
			for i := range values {
				dest[i] = &values[i]
				if columns[i] == "tbl_count" {
					dest[i] = &count
				}
			}
			require.Equal(t, "account_name", columns[0])
			require.Contains(t, columns, "tbl_count")
			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(dest...))
			require.Equal(t, "sys", string(values[0]))
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
			return count
		}

		testutils.RequireExec(t, ctx, conn, "create database "+schema)
		start := tables()
		testutils.RequireExec(t, ctx, conn, "create table "+schema+".t (a int)")
		testutils.RequireExec(t, ctx, conn, "create view "+schema+".v as select * from "+schema+".t")
		require.Equal(t, start+2, tables())
		testutils.RequireExec(t, ctx, conn, "create temporary table "+schema+".tmp (a int primary key, b int, key(b))")
		require.Equal(t, start+2, tables())
		// Now the names do not tell the kinds of the tables.
		name := "__mo_tmp_" + strings.Repeat("a", 32) + "_t"
		testutils.RequireExec(t, ctx, conn, "create table "+schema+"."+name+" (a int)")
		require.Equal(t, start+3, tables())
	})
}
