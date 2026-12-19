// Copyright 2021 - 2026 Matrix Origin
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

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
)

func TestInformationSchemaTablesAutoIncrementProjection(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 180*time.Second)
		defer cancel()

		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", port))
		require.NoError(t, err)
		defer db.Close()

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		dbName := testutils.GetDatabaseName(t)
		mustExec(t, ctx, conn, fmt.Sprintf("create database `%s`", dbName))
		mustExec(t, ctx, conn, fmt.Sprintf("use `%s`", dbName))
		defer func() {
			mustExec(t, ctx, conn, "use mo_catalog")
			mustExec(t, ctx, conn, fmt.Sprintf("drop database if exists `%s`", dbName))
		}()

		mustExec(t, ctx, conn, "create table t(id bigint auto_increment primary key) auto_increment=10")
		const listing = "select table_name from information_schema.tables where table_schema=database()"
		const counter = "select auto_increment from information_schema.tables where table_schema=database() and table_name='t'"
		query := func(q string) string {
			t.Helper()
			text, err := testutils.QueryText(ctx, conn, q)
			require.NoError(t, err)
			return strings.ToLower(text)
		}
		require.NotContains(t, query("explain verbose "+listing), "internal_auto_increment(")
		require.Contains(t, query("explain verbose "+counter), "internal_auto_increment(")
		require.Equal(t, "10", query(counter))
		require.Equal(t, "t", query(listing+" and auto_increment=10"))
	})
}
