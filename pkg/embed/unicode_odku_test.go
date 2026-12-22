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
	"database/sql"
	"fmt"
	"testing"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestUnicodeWeightUniqueIndexODKU(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx := t.Context()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, "%s", query)
		}
		exec("create database unicode_odku_test")
		defer func() {
			_, err := conn.ExecContext(ctx, "drop database unicode_odku_test")
			require.NoError(t, err)
		}()
		exec("use unicode_odku_test")
		exec("create table u (id int primary key, s varchar(30) collate utf8mb4_unicode_ci, n int, unique key uk(s))")
		exec("insert into u values (1, 'Café', 10)")

		// Equivalent spellings must update row 1 via the hidden unique key.
		exec("insert into u values (2, 'CAFE', 20) on duplicate key update n = 21")
		var value string
		var n int
		require.NoError(t, conn.QueryRowContext(ctx, "select s, n from u where id=1").Scan(&value, &n))
		require.Equal(t, "Café", value)
		require.Equal(t, 21, n)

		stmt, err := conn.PrepareContext(ctx, "insert into u values (?, ?, ?) on duplicate key update s = ?, n = ?")
		require.NoError(t, err)
		defer stmt.Close()
		// This update moves the unique key; the original weight is deleted.
		_, err = stmt.ExecContext(ctx, 3, "Cafe\u0301", 30, "Résumé", 31)
		require.NoError(t, err)
		exec("insert into u values (4, 'cafe', 40)")
		_, err = stmt.ExecContext(ctx, 5, "RESUME", 50, "Résumé", 51)
		require.NoError(t, err)

		require.NoError(t, conn.QueryRowContext(ctx, "select s, n from u where id=1").Scan(&value, &n))
		require.Equal(t, "Résumé", value)
		require.Equal(t, 51, n)
		require.NoError(t, conn.QueryRowContext(ctx, "select s, n from u where id=4").Scan(&value, &n))
		require.Equal(t, "cafe", value)
		require.Equal(t, 40, n)
		var total int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from u").Scan(&total))
		require.Equal(t, 2, total)
	})
}
