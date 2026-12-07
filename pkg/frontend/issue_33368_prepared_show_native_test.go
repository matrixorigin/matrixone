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
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIssue33368PreparedShowDatabaseRouteNative(t *testing.T) {
	runNativeViewSchemaCluster(t, func(cn embed.ServiceOperator, _ cnservice.Service) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		system := issue3335xSession(t, ctx, cn, "dump:111", "")
		exec := func(db *sql.DB, query string) { issue3335xExec(t, ctx, db, query) }

		exec(system, "create database show_route_source")
		exec(system, "create table show_route_source.pub_t (id int primary key)")
		exec(system, "create table show_route_source.next_t (id int primary key)")
		exec(system, "create account show_route_sub admin_name 'root' identified by '111'")
		exec(system, "create publication show_route_pub database show_route_source table pub_t account show_route_sub")
		const subscriber = "show_route_sub#root#accountadmin:111"
		prep := issue3335xSession(t, ctx, cn, subscriber, "")
		ddl := issue3335xSession(t, ctx, cn, subscriber, "")
		defer func() {
			issue3335xBestEffort(ctx, ddl, "drop database if exists show_route_alias")
			issue3335xBestEffort(ctx, system, "drop publication if exists show_route_pub")
			issue3335xBestEffort(ctx, system, "drop account if exists show_route_sub")
			issue3335xBestEffort(ctx, system, "drop database if exists show_route_source")
		}()

		exec(prep, "create database show_route_home")
		exec(prep, "create database show_route_alias")
		exec(prep, "create table show_route_alias.local_t (id int primary key)")
		exec(prep, "use show_route_home")
		statements := []struct {
			handle string
			query  string
		}{
			{"p_tables", "show tables from show_route_alias"},
			{"p_status", "show table status from show_route_alias"},
			{"p_full", "show full tables from show_route_alias like '%_t'"},
			{"p_where", "show table status from show_route_alias where Name like '%_t'"},
		}
		checkTable := func(rows [][]string, table, query string) {
			t.Helper()
			if assert.Len(t, rows, 1, query) {
				assert.Equal(t, table, rows[0][0], query)
			}
		}
		for _, stmt := range statements {
			exec(prep, "prepare "+stmt.handle+" from '"+strings.ReplaceAll(stmt.query, "'", "''")+"'")
			checkTable(issue3335xRows(t, ctx, prep, "execute "+stmt.handle), "local_t", stmt.query)
		}

		exec(ddl, "drop database show_route_alias")
		for _, stmt := range statements {
			directErr := issue3335xQueryErr(ctx, prep, stmt.query)
			require.Error(t, directErr)
			oldErr := issue3335xQueryErr(ctx, prep, "execute "+stmt.handle)
			assert.EqualError(t, oldErr, directErr.Error(), stmt.query)
		}

		checkRoutes := func(table string) {
			t.Helper()
			for _, stmt := range statements {
				old := issue3335xRows(t, ctx, prep, "execute "+stmt.handle)
				direct := issue3335xRows(t, ctx, prep, stmt.query)
				exec(prep, "prepare fresh from '"+strings.ReplaceAll(stmt.query, "'", "''")+"'")
				fresh := issue3335xRows(t, ctx, prep, "execute fresh")
				exec(prep, "deallocate prepare fresh")
				checkTable(direct, table, stmt.query)
				assert.Equal(t, direct, fresh, "fresh: %s", stmt.query)
				assert.Equal(t, direct, old, "original: %s", stmt.query)
			}
		}
		exec(ddl, "create database show_route_alias from sys publication show_route_pub")
		checkRoutes("pub_t")

		// Changing the table allowlist leaves the subscription database in place.
		exec(system, "alter publication show_route_pub table next_t")
		checkRoutes("next_t")
	})
}
