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
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func TestFrontendExpressionContextAcrossRequests(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		for _, tc := range []struct {
			name, query string
			want        [][][]string
		}{
			{"LIKE", "show variables where variable_name like 'version_comm%'", [][][]string{{{"version_comment", "MatrixOne"}}}},
			{"ILIKE", "show variables where value ilike '%matrixone%' and variable_name = 'version_comment'", [][][]string{{{"version_comment", "MatrixOne"}}}},
			{"collation", "show collation where Charset = 'utf8mb4' and Collation like '%bin%'", [][][]string{{
				{"utf8mb4_bin", "utf8mb4", "46", "", "Yes", "1", "PAD SPACE"},
			}}},
			{"empty result", "show variables where variable_name like 'system%' and variable_name != 'system_time_zone'", [][][]string{nil}},
			{"JSON NTH_VALUE", `select nth_value(v, json_length(json_extract('{"n":[1]}', '$.n'))) over (order by v) from (select 7 as v) as input`, [][][]string{{{"7"}}}},
			{"JSON EMA", `select ema(v, json_length(json_extract('{"n":[1]}', '$.n'))) over (order by v) from (select 7 as v) as input`, [][][]string{{{"7"}}}},
			{"JSON RANGE frame", `select count(*) over (order by d range between interval json_length(json_extract('{"n":[1]}', '$.n')) day preceding and current row) from (select cast('2024-01-01' as date) as d) as input`, [][][]string{{{"1"}}}},
			{"multi statement", "select 1; show variables where variable_name like 'version_comm%'; select 2; show variables where variable_name like 'version_comm%'", [][][]string{{{"1"}}, {{"version_comment", "MatrixOne"}}, {{"2"}}, {{"version_comment", "MatrixOne"}}}},
			{"nested SET", "set @context_probe = (select 'ok'); show variables where variable_name like 'version_comm%'", [][][]string{{{"version_comment", "MatrixOne"}}}},
			{"staged sql_mode", "set sql_mode=''; show variables where variable_name like 'version_comm%'; set sql_mode=default; show variables where variable_name like 'version_comm%'", [][][]string{{{"version_comment", "MatrixOne"}}, {{"version_comment", "MatrixOne"}}}},
			{"implicit commit", "begin; insert into frontend_context_epoch.seed values (1); truncate table frontend_context_epoch.cleared; show variables where variable_name like 'version_comm%'; rollback; select count(*) from frontend_context_epoch.seed; select count(*) from frontend_context_epoch.cleared", [][][]string{{{"version_comment", "MatrixOne"}}, {{"1"}}, {{"0"}}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if tc.name == "implicit commit" {
					_, err := conn.ExecContext(ctx, "create database frontend_context_epoch")
					require.NoError(t, err)
					defer func() {
						cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
						defer cancel()
						_, err := conn.ExecContext(cleanupCtx, "rollback")
						require.NoError(t, err)
						_, err = conn.ExecContext(cleanupCtx, "drop database frontend_context_epoch")
						require.NoError(t, err)
					}()
					_, err = conn.ExecContext(ctx, "create table frontend_context_epoch.seed (v int)")
					require.NoError(t, err)
					_, err = conn.ExecContext(ctx, "create table frontend_context_epoch.cleared (v int)")
					require.NoError(t, err)
					_, err = conn.ExecContext(ctx, "insert into frontend_context_epoch.cleared values (1)")
					require.NoError(t, err)
				}
				// A completed engine request must not poison the next frontend request.
				var one int
				require.NoError(t, conn.QueryRowContext(ctx, "select 1").Scan(&one))
				require.Equal(t, 1, one)
				rows, err := conn.QueryContext(ctx, tc.query)
				require.NoError(t, err)
				defer rows.Close()
				resultSet := 0
				for {
					columns, err := rows.Columns()
					require.NoError(t, err)
					var got [][]string
					for rows.Next() {
						values := make([]string, len(columns))
						args := make([]any, len(values))
						for i := range values {
							args[i] = &values[i]
						}
						require.NoError(t, rows.Scan(args...))
						got = append(got, values)
					}
					require.NoError(t, rows.Err())
					require.Less(t, resultSet, len(tc.want))
					require.ElementsMatch(t, tc.want[resultSet], got)
					resultSet++
					if !rows.NextResultSet() {
						break
					}
				}
				require.NoError(t, rows.Err())
				require.Equal(t, len(tc.want), resultSet)
			})
		}

		t.Run("JSON defaults", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create database frontend_context_defaults")
			require.NoError(t, err)
			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, err := conn.ExecContext(cleanupCtx, "drop database frontend_context_defaults")
				require.NoError(t, err)
			})

			const defaultExpr = ` default (json_length(json_extract('{"n":[1]}', '$.n')))`
			for _, ddl := range []string{
				"create table frontend_context_defaults.t (id int, v int" + defaultExpr + ")",
				"alter table frontend_context_defaults.t add column w int" + defaultExpr,
				"alter table frontend_context_defaults.t modify column w mediumint" + defaultExpr,
			} {
				var one int
				require.NoError(t, conn.QueryRowContext(ctx, "select 1").Scan(&one))
				_, err := conn.ExecContext(ctx, ddl)
				require.NoError(t, err, ddl)
			}

			_, err = conn.ExecContext(ctx, "insert into frontend_context_defaults.t(id) values (7)")
			require.NoError(t, err)
			var v, w int
			require.NoError(t, conn.QueryRowContext(ctx, "select v, w from frontend_context_defaults.t").Scan(&v, &w))
			require.Equal(t, 1, v)
			require.Equal(t, 1, w)
		})

		t.Run("JSON partition bounds", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create database frontend_context_partitions")
			require.NoError(t, err)
			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, err := conn.ExecContext(cleanupCtx, "drop database frontend_context_partitions")
				require.NoError(t, err)
			})
			for _, ddl := range []string{
				`create table frontend_context_partitions.r (a int) partition by range (a)
					(partition p0 values less than (1), partition p1 values less than (json_length(json_extract('{"n":[1,2]}', '$.n'))))`,
				`alter table frontend_context_partitions.r add partition
					(partition p2 values less than (json_length(json_extract('{"n":[1,2,3]}', '$.n'))))`,
				`create table frontend_context_partitions.l (a int) partition by list (a)
					(partition p0 values in (1), partition p1 values in (json_length(json_extract('{"n":[1,2]}', '$.n'))))`,
			} {
				var one int
				require.NoError(t, conn.QueryRowContext(ctx, "select 1").Scan(&one))
				_, err := conn.ExecContext(ctx, ddl)
				require.NoError(t, err, ddl)
			}
		})

		t.Run("compiler ownership", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create database frontend_context_compile")
			require.NoError(t, err)
			defer func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, rollbackErr := conn.ExecContext(cleanupCtx, "rollback")
				_, dropErr := conn.ExecContext(cleanupCtx, "drop database frontend_context_compile")
				require.NoError(t, rollbackErr)
				require.NoError(t, dropErr)
			}()
			path := filepath.Join(t.TempDir(), "context_rows.csv")
			require.NoError(t, os.WriteFile(path, []byte("first\nsecond\n"), 0600))
			_, err = conn.ExecContext(ctx, "create external table frontend_context_compile.ext(payload varchar(32)) infile{'filepath'="+sqlquote.String(path)+"} fields terminated by ',' lines terminated by '\n'")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "prepare frontend_context_stmt from select count(*) from frontend_context_compile.ext where __mo_filepath like ?")
			require.NoError(t, err)
			defer func() {
				_, err := conn.ExecContext(ctx, "deallocate prepare frontend_context_stmt")
				require.NoError(t, err)
			}()
			for _, tc := range []struct {
				pattern string
				want    int
			}{{"%context_rows.csv", 2}, {"%missing.csv", 0}, {"%context_rows.csv", 2}} {
				_, err = conn.ExecContext(ctx, "set @frontend_context_path="+sqlquote.String(tc.pattern))
				require.NoError(t, err)
				var got int
				require.NoError(t, conn.QueryRowContext(ctx, "execute frontend_context_stmt using @frontend_context_path").Scan(&got))
				require.Equal(t, tc.want, got)
			}
			var comment string
			require.NoError(t, conn.QueryRowContext(ctx, "show variables where variable_name like 'version_comm%'").Scan(new(string), &comment))
			require.Equal(t, "MatrixOne", comment)
			// CREATE VIEW must only describe both definitions; it must execute neither.
			type faultStatus struct {
				PodType string `json:"pod_type"`
				PodID   string `json:"pod_id"`
				Status  string `json:"return_str"`
			}
			readFaultStatus := func() []faultStatus {
				var raw string
				require.NoError(t, conn.QueryRowContext(ctx, "select fault_inject('all.','status_fault_point','')").Scan(&raw))
				var statuses []faultStatus
				require.NoError(t, json.Unmarshal([]byte(raw), &statuses))
				require.NotEmpty(t, statuses)
				return statuses
			}
			originalStatuses := readFaultStatus()
			for _, status := range originalStatuses {
				require.Contains(t, []string{"Fault injection is enabled", "Fault injection is disabled"}, status.Status)
				require.NotEmpty(t, status.PodID)
			}
			defer func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				for _, status := range originalStatuses {
					command := "disable_fault_injection"
					if status.Status == "Fault injection is enabled" {
						command = "enable_fault_injection"
					}
					_, err := conn.ExecContext(cleanupCtx, "select fault_inject("+sqlquote.String(status.PodType+"."+status.PodID)+","+sqlquote.String(command)+",'')")
					if err != nil {
						t.Errorf("restore fault state for %s: %v", status.PodID, err)
					}
				}
			}()
			_, err = conn.ExecContext(ctx, "select fault_inject('all.','disable_fault_injection','')")
			require.NoError(t, err)
			for _, ddl := range []string{"create table frontend_context_compile.source(id int)", "create view frontend_context_compile.projected as select enable_fault_injection() as r,id from frontend_context_compile.source", "create view frontend_context_compile.filtered as select id from frontend_context_compile.source where enable_fault_injection()"} {
				_, err = conn.ExecContext(ctx, ddl)
				require.NoError(t, err)
				statuses := readFaultStatus()
				seen := map[string]bool{}
				for _, status := range statuses {
					seen[status.PodType] = true
					require.Equal(t, "Fault injection is disabled", status.Status, ddl)
				}
				require.True(t, seen["CN"])
				require.True(t, seen["DN"])
			}
		})

		t.Run("meta_scan argument", func(t *testing.T) {
			var previous string
			require.NoError(t, conn.QueryRowContext(ctx, "select @@save_query_result").Scan(&previous))
			defer func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, err := conn.ExecContext(cleanupCtx, "set save_query_result="+sqlquote.String(previous))
				require.NoError(t, err)
			}()
			_, err := conn.ExecContext(ctx, "set save_query_result=on")
			require.NoError(t, err)
			var value int
			require.NoError(t, conn.QueryRowContext(ctx, "/* save_result */ select 42 as value").Scan(&value))
			require.Equal(t, 42, value)
			var id string
			require.NoError(t, conn.QueryRowContext(ctx, "select last_query_id()").Scan(&id))
			var count int
			query := "select count(*) from meta_scan(if(last_query_id() like '%'," + sqlquote.String(id) + "," + sqlquote.String(id) + ")) as m"
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&count))
			require.Equal(t, 1, count)
		})

	})
}

// SHOW PITR reads a system-owned catalog while filtering on the requesting
// tenant. Planning must preserve that read scope through compilation without
// carrying it into the next frontend request.
func TestShowPitrPreservesTenantRouting(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		system, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer system.Close()
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			for _, statement := range []string{"drop account if exists pitr_scope_regression", "drop pitr if exists pitr_scope_sys"} {
				if _, err := system.ExecContext(cleanup, statement); err != nil {
					t.Errorf("%s: %v", statement, err)
				}
			}
		}()
		_, err = system.ExecContext(ctx, "create account pitr_scope_regression admin_name='admin' identified by '111'")
		require.NoError(t, err)
		_, err = system.ExecContext(ctx, "create pitr pitr_scope_sys for cluster range 1 'd'")
		require.NoError(t, err)
		tenant, err := sql.Open("mysql", fmt.Sprintf("pitr_scope_regression#admin#accountadmin:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer tenant.Close()
		conn, err := tenant.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, "create pitr pitr_scope_tenant for account range 2 'd'")
		require.NoError(t, err)
		for _, query := range []string{"show pitr", "show pitr where pitr_name='pitr_scope_tenant'"} {
			func() {
				rows, err := conn.QueryContext(ctx, query)
				require.NoError(t, err, query)
				defer rows.Close()
				var got []string
				for rows.Next() {
					var name, created, modified, level, account, database, table, length, unit, creator string
					require.NoError(t, rows.Scan(&name, &created, &modified, &level, &account, &database, &table, &length, &unit, &creator))
					require.Equal(t, "pitr_scope_regression", creator)
					got = append(got, name+":"+level+":"+account+":"+database+":"+table+":"+length+":"+unit)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, []string{"pitr_scope_tenant:account:pitr_scope_regression:*:*:2:d"}, got)
			}()
			var account string
			require.NoError(t, conn.QueryRowContext(ctx, "select current_account_name()").Scan(&account))
			require.Equal(t, "pitr_scope_regression", account)
			_, err = conn.ExecContext(ctx, "select * from mo_catalog.mo_pitr")
			var sqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &sqlErr)
			require.Equal(t, moerr.ER_NO_SUCH_TABLE, sqlErr.Number)
			require.Contains(t, sqlErr.Message, "mo_pitr", "a later direct query must use the tenant catalog")
		}
	})
}
