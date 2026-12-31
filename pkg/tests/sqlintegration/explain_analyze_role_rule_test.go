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

package sqlintegration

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

func TestExplainAnalyzeCarriesRoleRule(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()

		cn := testutils.RequireCN(t, c, 0)
		port := cn.GetServiceConfig().CN.Frontend.Port
		admin := testutils.OpenMySQL(t, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer admin.Close()

		const (
			dbName   = "explain_analyze_role_rule"
			remapDB  = "explain_phyplan_role_remap"
			target   = dbName + ".target"
			source   = dbName + ".authorized_source"
			role     = "explain_analyze_rule_role"
			user     = "explain_analyze_rule_user"
			password = "ExplainAnalyzeRule01"
			query    = "select id from " + target
		)
		defer cleanupSQLIntegration(t, cn,
			"drop user if exists "+user,
			"drop role if exists "+role,
			"drop database if exists "+dbName,
			"drop database if exists "+remapDB,
		)
		testutils.RequireExec(t, ctx, admin, "create database "+dbName)
		testutils.RequireExec(t, ctx, admin, "create table "+target+" (id int)")
		testutils.RequireExec(t, ctx, admin, "create table "+source+" (id int)")
		// The target is empty. The rule supplies one synthetic row from a table
		// the role also has permission to read.
		testutils.RequireExec(t, ctx, admin, "insert into "+source+" values (42)")
		var baseRows int
		require.NoError(t, admin.QueryRowContext(ctx, "select count(*) from "+target).Scan(&baseRows))
		require.Zero(t, baseRows)

		testutils.RequireExec(t, ctx, admin, "create role "+role)
		testutils.RequireExec(t, ctx, admin, "alter role "+role+
			" add rule \"select id from "+source+"\" on table "+target)
		testutils.RequireExec(t, ctx, admin, "create user "+user+" identified by '"+password+"' default role "+role)
		testutils.RequireExec(t, ctx, admin, "grant connect on account * to "+role)
		testutils.RequireExec(t, ctx, admin, "grant select on table "+target+" to "+role)
		testutils.RequireExec(t, ctx, admin, "grant select on table "+source+" to "+role)

		client := testutils.OpenMySQL(t, fmt.Sprintf(
			"sys#%s#%s:%s@tcp(127.0.0.1:%d)/", user, role, password, port))
		defer client.Close()
		conn := testutils.RequireConn(t, ctx, client)
		defer conn.Close()

		// Both statements go through the same connection with no parameters,
		// using the MySQL text protocol.
		readColumn := func(query func() (*sql.Rows, error)) []string {
			t.Helper()
			rows, err := query()
			require.NoError(t, err)
			defer rows.Close()
			var values []string
			for rows.Next() {
				var value string
				require.NoError(t, rows.Scan(&value))
				values = append(values, value)
			}
			require.NoError(t, rows.Err())
			return values
		}
		queryColumn := func(statement string) []string {
			t.Helper()
			return readColumn(func() (*sql.Rows, error) {
				return conn.QueryContext(ctx, statement)
			})
		}
		testutils.RequireExec(t, ctx, conn, "set enable_remap_hint = 1")
		require.Equal(t, []string{"42"}, queryColumn(query))

		plan := strings.Join(queryColumn("explain analyze "+query), "\n")
		require.Contains(t, plan, "Table Scan on "+source)
		require.Contains(t, plan, "Result: outputRows=1")

		testutils.RequireExec(t, ctx, admin, "create database "+remapDB)
		testutils.RequireExec(t, ctx, admin, "create table "+remapDB+".target (id int)")
		testutils.RequireExec(t, ctx, admin, "create table "+remapDB+".authorized_source (id int)")
		testutils.RequireExec(t, ctx, admin, "insert into "+remapDB+".target values (1), (2)")
		testutils.RequireExec(t, ctx, admin, "insert into "+remapDB+".authorized_source values (43)")
		testutils.RequireExec(t, ctx, admin, "grant select on table "+remapDB+".target to "+role)
		testutils.RequireExec(t, ctx, admin, "grant select on table "+remapDB+".authorized_source to "+role)

		testutils.RequireExec(t, ctx, conn, "use "+dbName)
		testutils.RequireExec(t, ctx, conn, fmt.Sprintf(`set remap_rewrites = '{"remapdb":{"%s":"%s"}}'`, dbName, remapDB))
		const remappedQuery = "select id from target"
		require.Equal(t, []string{"43"}, queryColumn(remappedQuery))

		// PHYPLAN ANALYZE executes the same authorized source as the SELECT.
		// The destination target has different rows to expose a missed rule.
		physicalPlan := strings.Join(queryColumn("explain phyplan analyze "+remappedQuery), "\n")
		require.Contains(t, physicalPlan, "DataSource: "+remapDB+".authorized_source[")
		require.NotContains(t, physicalPlan, "DataSource: "+remapDB+".target[")
		require.Contains(t, physicalPlan, "Result: outputRows=1")

		const filtered = remapDB + ".filtered"
		const filteredQuery = "select id from " + filtered
		testutils.RequireExec(t, ctx, admin, "create table "+filtered+" (id int, tenant int)")
		testutils.RequireExec(t, ctx, admin, "insert into "+filtered+" values (7, 1), (8, 2)")
		testutils.RequireExec(t, ctx, admin, "alter role "+role+
			" add rule \"select id from "+filtered+" where tenant = 1\" on table "+filtered)
		testutils.RequireExec(t, ctx, admin, "grant select on table "+filtered+" to "+role)

		assertPlanStats := func(lines []string, count int) {
			t.Helper()
			plan := strings.Join(lines, "\n")
			for _, field := range []string{"inputRows=", "InRows:", "OutRows:", "outcnt=", "InputSize=", "ScanBytes:"} {
				require.NotContains(t, plan, field)
			}
			require.Regexp(t, fmt.Sprintf(`(?m)^ *Result: outputRows=%d$`, count), plan)
		}
		assertAuthorizedStats := func() {
			t.Helper()
			require.Equal(t, []string{"7"}, queryColumn(filteredQuery))
			deniedQuery := filteredQuery + " where id = 8"
			require.Empty(t, queryColumn(deniedQuery))
			for _, prefix := range []string{"explain analyze verbose ", "explain phyplan analyze "} {
				assertPlanStats(queryColumn(prefix+filteredQuery), 1)
				assertPlanStats(queryColumn(prefix+deniedQuery), 0)
			}
		}
		assertAuthorizedStats()
		testutils.RequireExec(t, ctx, admin, "insert into "+filtered+" values (9, 2)")
		assertAuthorizedStats()

		testutils.RequireExec(t, ctx, admin, "insert into "+filtered+" values (10, 1)")
		for _, prefix := range []string{"explain analyze ", "explain phyplan analyze "} {
			func() {
				stmt := testutils.RequirePrepare(t, ctx, conn, prefix+filteredQuery)
				defer stmt.Close()
				// Reuse the handle while the execution-time limit changes.
				for _, tc := range []struct {
					limit string
					rows  int
				}{{"default", 2}, {"1", 1}, {"0", 0}, {"default", 2}} {
					testutils.RequireExec(t, ctx, conn, "set sql_select_limit = "+tc.limit)
					require.Len(t, queryColumn(filteredQuery), tc.rows)
					assertPlanStats(readColumn(func() (*sql.Rows, error) {
						return stmt.QueryContext(ctx)
					}), tc.rows)
				}
			}()
		}

		// The nested correlated SELECT adds dependent plan steps. The
		// reported cardinality must describe the authorized outer result.
		correlatedQuery := "select (select (select o.id)) from " + filtered + " o order by o.id"
		require.Equal(t, []string{"7", "10"}, queryColumn(correlatedQuery))
		for _, prefix := range []string{"explain analyze ", "explain phyplan analyze "} {
			assertPlanStats(queryColumn(prefix+correlatedQuery), 2)
		}

		unrestricted := strings.Join(readColumn(func() (*sql.Rows, error) {
			return admin.QueryContext(ctx, "explain analyze "+filteredQuery)
		}), "\n")
		require.Contains(t, unrestricted, "inputRows=")
	})
}
