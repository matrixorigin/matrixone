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

package dml

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

// ISCP maintains async vector and fulltext indexes with REPLACE into their
// hidden index tables. Those writers publish no affected rows, so they must
// not be held to the user-table REPLACE row-count contract.
func TestReplaceHiddenIndexTableRowCounts(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		affected := func(query string) int64 {
			t.Helper()
			result, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
			n, err := result.RowsAffected()
			require.NoError(t, err, query)
			return n
		}
		database := strings.ToLower(testutils.GetDatabaseName(t))
		quoted := "`" + strings.ReplaceAll(database, "`", "``") + "`"
		affected("create database " + quoted)
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			_, err := conn.ExecContext(cleanup, "drop database "+quoted)
			require.NoError(t, err)
		}()
		affected("use " + quoted)
		affected("create table t(id int primary key, v int, key iv(v))")
		require.EqualValues(t, 2, affected("insert into t values (1,10),(2,20)"))

		var hidden string
		require.NoError(t, conn.QueryRowContext(ctx, `select i.index_table_name from mo_catalog.mo_indexes i
join mo_catalog.mo_tables t on i.table_id=t.rel_id
where t.reldatabase=database() and t.relname='t' and i.name='iv'`).Scan(&hidden))
		hidden = "`" + hidden + "`"
		rows := func(query string) []string {
			t.Helper()
			r, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer func() { require.NoError(t, r.Close()) }()
			var got []string
			for r.Next() {
				var key string
				var pk int
				require.NoError(t, r.Scan(&key, &pk))
				got = append(got, fmt.Sprintf("%s:%d", key, pk))
			}
			require.NoError(t, r.Err())
			return got
		}
		// The hidden table must hold exactly one entry per base row.
		consistent := func(n int) {
			t.Helper()
			entries := rows("select hex(__mo_index_idx_col), __mo_index_pri_col from " + hidden + " order by 2")
			require.Len(t, entries, n)
			require.Equal(t, rows("select hex(serial_full(v, id)), id from t order by id"), entries)
		}
		consistent(2)

		// Replace stored entries with themselves through both input forms.
		require.Zero(t, affected("replace into "+hidden+" values (serial_full(cast(10 as int), cast(1 as int)), 1)"))
		require.Zero(t, affected("replace into "+hidden+" select __mo_index_idx_col, __mo_index_pri_col from "+hidden))
		consistent(2)

		// User targets keep MySQL counts: a replaced row is a delete plus an
		// insert, and a new row is one insert. Index maintenance still follows.
		require.EqualValues(t, 2, affected("replace into t values (1, 11)"))
		require.EqualValues(t, 1, affected("replace into t values (3, 30)"))
		require.EqualValues(t, 2, affected("replace into t select id, v from t where id = 2"))
		consistent(3)
	})
}
