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
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEnumSessionPlanDependencies(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		admin, database := openBranchTestDatabase(t, cluster)
		execSQLDB(t, ctx, admin, "create table cache_input(e enum('A') collate utf8mb4_general_ci)")
		execSQLDB(t, ctx, admin, "insert into cache_input values ('A')")

		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		config := mysql.NewConfig()
		config.User, config.Passwd = "dump", "111"
		config.Net, config.Addr = "tcp", fmt.Sprintf("127.0.0.1:%d", cn.GetServiceConfig().CN.Frontend.Port)
		config.DBName, config.MultiStatements = database, true
		db, err := sql.Open("mysql", config.FormatDSN())
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)
		execSQLDB(t, ctx, db, "set session collation_connection='utf8mb4_general_ci'")

		query := func(t *testing.T, statement string) int {
			t.Helper()
			rows, err := db.QueryContext(ctx, statement)
			require.NoError(t, err)
			defer rows.Close()
			var values []int
			for {
				for rows.Next() {
					var value int
					require.NoError(t, rows.Scan(&value))
					values = append(values, value)
				}
				require.NoError(t, rows.Err())
				if !rows.NextResultSet() {
					break
				}
			}
			require.NoError(t, rows.Err())
			require.Len(t, values, 1)
			return values[0]
		}

		direct := "select e=@value from cache_input"
		execSQLDB(t, ctx, db, "set @value='a'")
		require.Equal(t, 1, query(t, direct))
		require.Equal(t, 1, query(t, direct))
		execSQLDB(t, ctx, db, "set @value=binary 'a'")
		require.Equal(t, 0, query(t, direct))
		execSQLDB(t, ctx, db, "set @value='a'")
		require.Equal(t, 1, query(t, direct))

		execSQLDB(t, ctx, db, `prepare enum_cache_stmt from "select e=@value from cache_input"`)
		defer execSQLDB(t, ctx, db, "deallocate prepare enum_cache_stmt")
		execSQLDB(t, ctx, db, "set @value=binary 'a'")
		require.Equal(t, 1, query(t, "execute enum_cache_stmt"), "PREPARE keeps the variable's original text domain")

		// A request can change a variable before a later SELECT is bound.
		statement := "set @value=@source; select e=@value from cache_input"
		execSQLDB(t, ctx, db, "set @source='a'")
		require.Equal(t, 1, query(t, statement))
		execSQLDB(t, ctx, db, "set @source=binary 'a'")
		require.Equal(t, 0, query(t, statement))
		execSQLDB(t, ctx, db, "set @source='a'")
		require.Equal(t, 1, query(t, statement))

		// A scalar query used for assignment must keep its value's domain.
		execSQLDB(t, ctx, db, "set @source=binary 'a'")
		execSQLDB(t, ctx, db, "set @value=(select @source)")
		require.Equal(t, 0, query(t, direct))
		for _, tc := range []struct {
			value string
			want  int
		}{
			{"binary 'a'", 0},
			{"'a'", 1},
			{"1", 1},
		} {
			execSQLDB(t, ctx, db, "set @source="+tc.value)
			execSQLDB(t, ctx, db, "set @value=(select @source from cache_input limit 1)")
			assert.Equal(t, tc.want, query(t, direct), "source %s", tc.value)
		}
		t.Run("scalar query used by comparison", func(t *testing.T) {
			for _, tc := range []struct {
				value string
				want  int
			}{{"binary 'a'", 0}, {"'a'", 1}, {"1", 1}} {
				execSQLDB(t, ctx, db, "set @source="+tc.value)
				assert.Equal(t, tc.want, query(t, "select e=(select @source from cache_input limit 1) from cache_input"), "source %s", tc.value)
			}
		})
		t.Run("ordinary scalar variable comparison", func(t *testing.T) {
			execSQLDB(t, ctx, db, "set @source=1")
			require.Equal(t, 0, query(t, "select 'A'=(select @source from cache_input limit 1) from cache_input"))
		})
		t.Run("variable retains assignment collation", func(t *testing.T) {
			for _, tc := range []struct {
				collation string
				want      int
			}{{"utf8mb4_bin", 0}, {"utf8mb4_general_ci", 1}} {
				execSQLDB(t, ctx, db, "set session collation_connection='"+tc.collation+"'")
				execSQLDB(t, ctx, db, "set @source='a'")
				assert.Equal(t, tc.want, query(t, "select e=@source from cache_input"), tc.collation)
				assert.Equal(t, tc.want, query(t, "select e=(select @source from cache_input limit 1) from cache_input"), tc.collation)
			}
		})
		for _, tc := range []struct {
			before, after string
			want          int
		}{
			{"1", "'1'", 1},
			{"1", "'08'", 0},
			{"1", "'1x'", 1},
			{"1", "'bogus'", 0},
			{"1", "1.4", 1},
			{"1", "1.5", 0},
			{"1", "18446744073709551615", 0},
			{"1.5", "1.04", 0},
			{"'1'", "1", 0},
			{"binary 'a'", "'a'", 0},
			{"'a'", "binary 'a'", 1},
		} {
			t.Run("prepared source "+tc.before+" to "+tc.after, func(t *testing.T) {
				execSQLDB(t, ctx, db, "set @source="+tc.before)
				execSQLDB(t, ctx, db, `prepare enum_copy_stmt from "set @value=(select @source from cache_input limit 1)"`)
				defer execSQLDB(t, ctx, db, "deallocate prepare enum_copy_stmt")
				execSQLDB(t, ctx, db, "set @source="+tc.after)
				execSQLDB(t, ctx, db, "execute enum_copy_stmt")
				assert.Equal(t, tc.want, query(t, direct))
			})
		}
		// Numeric values and numeric strings have different integer conversion
		// rules even though both travel through the scalar query as values.
		execSQLDB(t, ctx, db, "set @source=1")
		execSQLDB(t, ctx, db, `prepare integer_copy from "set @value=(select @source from cache_input limit 1)"`)
		for _, tc := range []struct {
			value string
			want  int
		}{{"1.5", 2}, {"'1.5'", 1}} {
			execSQLDB(t, ctx, db, "set @source="+tc.value)
			execSQLDB(t, ctx, db, "execute integer_copy")
			assert.Equal(t, tc.want, query(t, "select @value"), "prepared integer source %s", tc.value)
		}
		execSQLDB(t, ctx, db, "deallocate prepare integer_copy")
		// A prepared decimal variable retains its numeric domain, but the
		// current value can require a different scale and storage width.
		t.Run("prepared decimal precision", func(t *testing.T) {
			execSQLDB(t, ctx, db, "set @source=1.5")
			execSQLDB(t, ctx, db, `prepare decimal_copy from "set @value=(select @source from cache_input limit 1)"`)
			defer execSQLDB(t, ctx, db, "deallocate prepare decimal_copy")
			for _, tc := range []struct {
				value, predicate string
				want             int
			}{
				{"1.04", "@value=1.04", 1},
				{"'1.04x'", "@value=1.04", 1},
				{"'1e2x'", "@value=100", 1},
				{"'000000000000000000001.04x'", "@value=1.04", 1},
				{"'0.000000000000000001'", "@value=0", 0},
				{"1.00000000000000000001", "@value=1", 0},
				{"'1e-40'", "@value=0", 0},
			} {
				t.Run(tc.value, func(t *testing.T) {
					execSQLDB(t, ctx, db, "set @source="+tc.value)
					execSQLDB(t, ctx, db, "execute decimal_copy")
					assert.Equal(t, tc.want, query(t, "select "+tc.predicate))
				})
			}
		})
		// String consumers observe the original variable value even if its
		// numeric domain was bound at PREPARE time.
		t.Run("prepared variable string context", func(t *testing.T) {
			execSQLDB(t, ctx, db, "set @source=1.5")
			execSQLDB(t, ctx, db, `prepare decimal_text from "select @source, concat(@source, ''), cast(@source as char), @source+0=100"`)
			defer execSQLDB(t, ctx, db, "deallocate prepare decimal_text")
			execSQLDB(t, ctx, db, "set @source='1e2x'")
			var directText, original, castText string
			var numeric int
			require.NoError(t, db.QueryRowContext(ctx, "execute decimal_text").Scan(&directText, &original, &castText, &numeric))
			assert.Equal(t, "1e2x", directText)
			assert.Equal(t, "1e2x", original)
			assert.Equal(t, "1e2x", castText)
			assert.Equal(t, 1, numeric)
		})
		t.Run("prepared variable column assignment", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table variable_assignment(v varchar(8))")
			execSQLDB(t, ctx, db, "set @source=1")
			execSQLDB(t, ctx, db, `prepare variable_insert from "insert into variable_assignment values (@source)"`)
			defer execSQLDB(t, ctx, db, "deallocate prepare variable_insert")
			execSQLDB(t, ctx, db, "set @source='1x'")
			execSQLDB(t, ctx, db, "execute variable_insert")
			var original string
			require.NoError(t, db.QueryRowContext(ctx, "select v from variable_assignment").Scan(&original))
			assert.Equal(t, "1", original, "column assignment uses the prepared numeric domain")
		})
		execSQLDB(t, ctx, db, "set @frozen=1")
		execSQLDB(t, ctx, db, `prepare ordinary_stmt from "select @frozen"`)
		for _, tc := range []struct {
			value string
			want  int
		}{{"'08'", 8}, {"'1x'", 1}, {"1.5", 2}} {
			execSQLDB(t, ctx, db, "set @frozen="+tc.value)
			assert.Equal(t, tc.want, query(t, "execute ordinary_stmt"), "ordinary prepared value %s", tc.value)
		}
		execSQLDB(t, ctx, db, "deallocate prepare ordinary_stmt")
		for _, tc := range []struct {
			setup, name, value string
			want               int
		}{
			{"set @numeric_null=1; set @numeric_null=null", "numeric_null", "'1'", 1},
			{"set @query_null=1; set @query_null=(select null)", "query_null", "'1'", 1},
			{"set @expression_null=1; set @expression_null=if(1,null,null)", "expression_null", "1", 0},
			{"set @coalesce_null=1; set @coalesce_null=coalesce(null,null)", "coalesce_null", "1", 0},
			{"set @case_null=1; set @case_null=case when 1 then null else null end", "case_null", "1", 0},
			{"set @mixed_null=if(1,cast(null as signed),null)", "mixed_null", "'1'", 1},
			{"set @signed_null=cast(null as signed)", "signed_null", "'1'", 1},
			{"set @text_null=cast(null as char)", "text_null", "1", 0},
			{"set @fresh_null=null", "fresh_null", "1", 0},
		} {
			execSQLDB(t, ctx, db, tc.setup)
			execSQLDB(t, ctx, db, `prepare enum_null_stmt from "select e=@`+tc.name+` from cache_input"`)
			execSQLDB(t, ctx, db, "set @"+tc.name+"="+tc.value)
			assert.Equal(t, tc.want, query(t, "execute enum_null_stmt"), "prepared NULL %s", tc.name)
			execSQLDB(t, ctx, db, "deallocate prepare enum_null_stmt")
		}
		execSQLDB(t, ctx, db, "set @nullable=cast(1.25 as decimal(8,2))")
		execSQLDB(t, ctx, db, `prepare nullable_stmt from "select @nullable is null"`)
		execSQLDB(t, ctx, db, "set @nullable=cast(null as decimal(8,2))")
		require.Equal(t, 1, query(t, "execute nullable_stmt"))
		execSQLDB(t, ctx, db, "set @nullable=cast(2.50 as decimal(8,2))")
		require.Equal(t, 0, query(t, "execute nullable_stmt"))
		execSQLDB(t, ctx, db, "deallocate prepare nullable_stmt")

		// The same ordering applies to connection collation changes.
		collationStatement := "set session collation_connection=@next_collation; select e=cast('a' as char) from cache_input"
		execSQLDB(t, ctx, db, "set @next_collation='utf8mb4_general_ci'")
		require.Equal(t, 1, query(t, collationStatement))
		execSQLDB(t, ctx, db, "set @next_collation='utf8mb4_bin'")
		require.Equal(t, 0, query(t, collationStatement))
	})
}
