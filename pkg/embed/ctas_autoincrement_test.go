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
	"database/sql"
	"fmt"
	"testing"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCTASOmitsSourceAutoIncrement(t *testing.T) {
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

		exec := func(t *testing.T, statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		showCreate := func(t *testing.T, table string) string {
			t.Helper()
			var name, ddl string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table "+table).Scan(&name, &ddl))
			return ddl
		}
		idForPayload := func(t *testing.T, table, payload string) int {
			t.Helper()
			var id int
			require.NoError(t, conn.QueryRowContext(ctx, "select id from "+table+" where payload = ?", payload).Scan(&id))
			return id
		}

		exec(t, "create database ctas_auto_increment_test")
		defer exec(t, "drop database ctas_auto_increment_test")
		exec(t, "use ctas_auto_increment_test")
		exec(t, "create table src_with_auto_inc (id int auto_increment primary key, payload varchar(20))")
		exec(t, "insert into src_with_auto_inc(payload) values ('one'), ('two')")
		require.Contains(t, showCreate(t, "src_with_auto_inc"), "AUTO_INCREMENT")

		for _, tc := range []struct {
			name, ddl, drop string
		}{
			{"dst", "create table dst", "drop table dst"},
			{"dst_temp", "create temporary table dst_temp", "drop temporary table dst_temp"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec(t, tc.ddl+" as select id, payload from src_with_auto_inc")
				defer exec(t, tc.drop)
				ddl := showCreate(t, tc.name)
				assert.NotContains(t, ddl, "AUTO_INCREMENT")
				assert.Contains(t, ddl, "`id` int NOT NULL DEFAULT 0")
				require.Equal(t, idForPayload(t, "src_with_auto_inc", "one"), idForPayload(t, tc.name, "one"))
				require.Equal(t, idForPayload(t, "src_with_auto_inc", "two"), idForPayload(t, tc.name, "two"))

				exec(t, "insert into "+tc.name+"(payload) values ('omitted-id')")
				assert.Zero(t, idForPayload(t, tc.name, "omitted-id"))
				exec(t, "insert into "+tc.name+"(id, payload) values (0, 'explicit-zero')")
				assert.Zero(t, idForPayload(t, tc.name, "explicit-zero"))
			})
		}

		t.Run("explicit_default", func(t *testing.T) {
			exec(t, "create table dst_default (id int not null default 42, payload varchar(20)) as select id, payload from src_with_auto_inc")
			assert.Contains(t, showCreate(t, "dst_default"), "`id` int NOT NULL DEFAULT 42")
			exec(t, "insert into dst_default(payload) values ('omitted-id')")
			assert.Equal(t, 42, idForPayload(t, "dst_default", "omitted-id"))
		})

		t.Run("explicit_auto_increment", func(t *testing.T) {
			exec(t, "create table dst_auto (id int auto_increment primary key, payload varchar(20)) as select id, payload from src_with_auto_inc")
			assert.Contains(t, showCreate(t, "dst_auto"), "AUTO_INCREMENT")
			exec(t, "insert into dst_auto(payload) values ('omitted-id')")
			assert.Greater(t, idForPayload(t, "dst_auto", "omitted-id"), idForPayload(t, "src_with_auto_inc", "two"))
		})
		require.Contains(t, showCreate(t, "src_with_auto_inc"), "AUTO_INCREMENT")
	})
}
