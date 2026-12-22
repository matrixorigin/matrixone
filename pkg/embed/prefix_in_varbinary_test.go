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

func TestPrefixInVarbinarySQL(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, "create database prefix_varbinary_sql")
		require.NoError(t, err)
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := conn.ExecContext(cleanupCtx, "drop database prefix_varbinary_sql")
			require.NoError(t, err)
		}()
		for _, statement := range []string{
			"create table prefix_varbinary_sql.t(id int primary key, k varchar(64), p varbinary(64))",
			"insert into prefix_varbinary_sql.t values " +
				"(1,'abc','a'),(2,'abc',NULL),(3,'az','z'),(4,'zz','z')," +
				"(5,CHAR(0),CHAR(0)),(6,CONCAT(CHAR(0),'xy'),CHAR(0))",
		} {
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}

		queryIDs := func(query string) []int {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			ids := make([]int, 0)
			for rows.Next() {
				var id int
				require.NoError(t, rows.Scan(&id))
				ids = append(ids, id)
			}
			require.NoError(t, rows.Err())
			return ids
		}
		queryBool := func(query string) sql.NullBool {
			t.Helper()
			var value sql.NullBool
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&value), query)
			return value
		}

		t.Run("projection", func(t *testing.T) {
			rows, err := conn.QueryContext(ctx, "select id,prefix_in(k,p),k like concat(cast(p as varchar),'%') from prefix_varbinary_sql.t order by id")
			require.NoError(t, err)
			defer rows.Close()
			got := make(map[int]sql.NullBool)
			oracle := make(map[int]sql.NullBool)
			for rows.Next() {
				var id int
				var value, reference sql.NullBool
				require.NoError(t, rows.Scan(&id, &value, &reference))
				got[id] = value
				oracle[id] = reference
			}
			require.NoError(t, rows.Err())
			want := map[int]sql.NullBool{
				1: {Bool: true, Valid: true},
				2: {},
				3: {Bool: false, Valid: true},
				4: {Bool: true, Valid: true},
				5: {Bool: true, Valid: true},
				6: {Bool: true, Valid: true},
			}
			require.Equal(t, want, oracle)
			require.Equal(t, want, got)
		})
		t.Run("where", func(t *testing.T) {
			require.Equal(t, []int{1, 4, 5, 6}, queryIDs("select id from prefix_varbinary_sql.t where prefix_in(k,p) order by id"))
		})
		t.Run("where_not", func(t *testing.T) {
			require.Equal(t, []int{3}, queryIDs("select id from prefix_varbinary_sql.t where not prefix_in(k,p) order by id"))
		})
		t.Run("is_null", func(t *testing.T) {
			require.Equal(t, []int{2}, queryIDs("select id from prefix_varbinary_sql.t where prefix_in(k,p) is null order by id"))
		})
		t.Run("scalar_nul_candidate", func(t *testing.T) {
			require.Equal(t, []int{5, 6}, queryIDs("select id from prefix_varbinary_sql.t where prefix_in(k,(CHAR(0))) order by id"))
		})
		t.Run("prepared_null_value_rebinding", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "prepare prefix_varbinary_stmt from 'select prefix_in(cast(? as varchar),cast(? as varbinary))'")
			require.NoError(t, err)
			defer func() {
				_, err := conn.ExecContext(context.Background(), "deallocate prepare prefix_varbinary_stmt")
				require.NoError(t, err)
			}()
			_, err = conn.ExecContext(ctx, "set @prefix_lhs='abc'")
			require.NoError(t, err)
			for _, tc := range []struct {
				name  string
				value string
				want  sql.NullBool
			}{
				{name: "null", value: "cast(NULL as varbinary)", want: sql.NullBool{}},
				{name: "match", value: "cast('a' as varbinary)", want: sql.NullBool{Bool: true, Valid: true}},
				{name: "no_match", value: "cast('z' as varbinary)", want: sql.NullBool{Bool: false, Valid: true}},
				{name: "null_again", value: "cast(NULL as varbinary)", want: sql.NullBool{}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					_, err := conn.ExecContext(ctx, "set @prefix_rhs="+tc.value)
					require.NoError(t, err)
					require.Equal(t, tc.want, queryBool("execute prefix_varbinary_stmt using @prefix_lhs,@prefix_rhs"))
				})
			}
		})
	})
}
