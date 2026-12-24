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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecimalRoundingScaleMySQL(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(t *testing.T, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		check := func(t *testing.T, query string, want sql.NullString, precision, scale int64, args ...any) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query, args...)
			require.NoError(t, err, query)
			defer rows.Close()
			columns, err := rows.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, columns, 1)
			assert.Equal(t, "DECIMAL", columns[0].DatabaseTypeName(), query)
			p, s, ok := columns[0].DecimalSize()
			assert.True(t, ok, query)
			assert.Equal(t, precision, p, query)
			assert.Equal(t, scale, s, query)
			require.True(t, rows.Next(), query)
			var got sql.NullString
			require.NoError(t, rows.Scan(&got), query)
			assert.Equal(t, want, got, query)
			require.False(t, rows.Next(), query)
			require.NoError(t, rows.Err())
			t.Logf("%s: decimal(%d,%d) = %v", query, p, s, got)
		}
		valid := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
		exec(t, "create database decimal_rounding_scale_test")
		defer exec(t, "drop database decimal_rounding_scale_test")
		exec(t, "use decimal_rounding_scale_test")
		for _, tc := range []struct {
			expression, value string
			precision, scale  int64
		}{
			{"round(cast(9.99 as decimal(3,2)),1)", "10.0", 3, 1},
			{"round(cast(9.99 as decimal(3,2)),0)", "10", 2, 0},
			{"round(cast(995 as decimal(3,0)),-1)", "1000", 4, 0},
			{"round(cast(9.99 as decimal(3,2)),4)", "9.99", 3, 2},
			{"round(cast(999999999999999999.9 as decimal(19,1)),0)", "1000000000000000000", 19, 0},
			{"truncate(cast(9.99 as decimal(3,2)),0)", "9", 1, 0},
			{"truncate(cast(-9.99 as decimal(3,2)),1)", "-9.9", 2, 1},
			{"truncate(cast(99.99 as decimal(4,2)),-1)", "90", 4, 0},
			{"truncate(cast(9.99 as decimal(3,2)),9)", "9.99", 3, 2},
			{"ceil(cast(9.9 as decimal(2,1)))", "10", 2, 0},
			{"ceiling(cast(9.99 as decimal(3,2)),1)", "10.0", 3, 1},
			{"floor(cast(-9.99 as decimal(3,2)),1)", "-10.0", 3, 1},
			{"floor(cast(-9.99 as decimal(3,2)))", "-10", 2, 0},
			{"ceil(cast(1 as decimal(9,0)),-15)", "1000000000000000", 16, 0},
			{"floor(cast(-1 as decimal(30,0)),-35)", "-100000000000000000000000000000000000", 36, 0},
			{"ceil(cast(9999999999999999999 as decimal(19,0)))", "9999999999999999999", 19, 0},
			{"floor(cast(-9223372036854775809 as decimal(19,0)))", "-9223372036854775809", 19, 0},
			{"floor(cast(12323.25 as decimal(20,8)))", "12323", 13, 0},
			{"round(cast(123.45678 as decimal(10,5)),2)", "123.46", 8, 2},
			{"floor(cast(123.45678 as decimal(10,5)))", "123", 6, 0},
			{"ceil(cast(123.45678 as decimal(10,5)))", "124", 6, 0},
			{"round(999999999999999999.9,0)", "1000000000000000000", 19, 0},
			{"ceil(9.9)", "10", 2, 0},
			{"truncate(9.99,0)", "9", 1, 0},
			// Exact BVT expressions in func_math_truncate and decimal_256.
			{"truncate(4.567,2)", "4.56", 3, 2},
			{"truncate(4.567,0)", "4", 1, 0},
			{"truncate(-4.567,2)", "-4.56", 3, 2},
			{"truncate(4.567,1)", "4.5", 2, 1},
			{"truncate(4.567,3)", "4.567", 4, 3},
			{"truncate(-4.567,0)", "-4", 1, 0},
			{"truncate(-4.567,1)", "-4.5", 2, 1},
			{"truncate(0.5,0)", "0", 1, 0},
			{"truncate(-0.5,0)", "0", 1, 0},
			{"truncate(1.999,2)", "1.99", 3, 2},
			{"truncate(-1.999,2)", "-1.99", 3, 2},
			{"truncate(10.123456,3)", "10.123", 5, 3},
			{"truncate(-10.123456,3)", "-10.123", 5, 3},
			{"ceil(cast('12.3412' as decimal(65,4)),2)", "12.35", 64, 2},
			{"floor(cast('-12.3412' as decimal(65,4)),2)", "-12.35", 64, 2},
			{"round(cast('12.3412' as decimal(65,4)),2)", "12.34", 64, 2},
			{"truncate(cast('-12.3412' as decimal(65,4)),2)", "-12.34", 63, 2},
		} {
			t.Run(tc.expression, func(t *testing.T) {
				check(t, "select "+tc.expression, valid(tc.value), tc.precision, tc.scale)
			})
		}
		t.Run("null_and_nonconstant", func(t *testing.T) {
			check(t, "select truncate(cast(null as decimal(10,4)),2)", sql.NullString{}, 8, 2)
			for _, name := range []string{"round", "truncate", "ceil", "floor"} {
				_, err := conn.ExecContext(ctx, "select "+name+"(cast(9.99 as decimal(3,2)),null)")
				require.ErrorContains(t, err, "not const")
			}
			exec(t, "create table digits (x decimal(10,4), d bigint)")
			exec(t, "insert into digits values (9.99,1),(8.99,0)")
			for _, name := range []string{"round", "truncate", "ceil", "floor"} {
				err := func() error {
					rows, err := conn.QueryContext(ctx, "select "+name+"(x,d) from digits")
					if err != nil {
						return err
					}
					defer rows.Close()
					for rows.Next() {
					}
					return rows.Err()
				}()
				require.ErrorContains(t, err, "not const")
			}
		})
		t.Run("ctas", func(t *testing.T) {
			exec(t, "create table rounded as select round(cast(9.99 as decimal(3,2)),0) as r, truncate(cast(9.99 as decimal(3,2)),0) as t, ceil(cast(9.9 as decimal(2,1))) as c, floor(cast(-1 as decimal(30,0)),-35) as f, round(cast(999999999999999999.9 as decimal(19,1)),0) as wide")
			check(t, "select r from rounded", valid("10"), 2, 0)
			check(t, "select t from rounded", valid("9"), 1, 0)
			check(t, "select c from rounded", valid("10"), 2, 0)
			check(t, "select f from rounded", valid("-100000000000000000000000000000000000"), 36, 0)
			check(t, "select wide from rounded", valid("1000000000000000000"), 19, 0)
		})
		t.Run("unspecified_width", func(t *testing.T) {
			exec(t, "create table unsigned_values (u bigint unsigned, d decimal(10,0))")
			exec(t, "insert into unsigned_values values (123456789012,1)")
			for _, tc := range []struct{ expression, want string }{
				{"round(-u,-1)", "-123456789010"},
				{"ceil(-u,-1)", "-123456789010"},
				{"floor(-u,-1)", "-123456789020"},
				{"truncate(-u,-1)", "-123456789010"},
				{"round(-u,2)", "-123456789012"},
				{"truncate(-u,2)", "-123456789012"},
			} {
				t.Run(tc.expression, func(t *testing.T) {
					check(t, "select "+tc.expression+" from unsigned_values", valid(tc.want), 38, 0)
				})
			}
			t.Run("parameter", func(t *testing.T) {
				check(t, "select round(-u,?) from unsigned_values", valid("-123456789010"), 38, 0, int64(-1))
			})
			t.Run("comparison", func(t *testing.T) {
				rows, err := conn.QueryContext(ctx, "select * from unsigned_values where d = round(-u,-1)")
				require.NoError(t, err)
				defer rows.Close()
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			})
			t.Run("ctas_and_copy", func(t *testing.T) {
				exec(t, "create table t2 as select round(-u,-1) as r from unsigned_values")
				check(t, "select r from t2", valid("-123456789010"), 38, 0)
				exec(t, "create table t3 like t2")
				exec(t, "insert into t3 select * from t2")
				check(t, "select r from t3", valid("-123456789010"), 38, 0)
			})
			t.Run("narrow_cast", func(t *testing.T) {
				check(t, "select cast(round(-u,-1) as decimal(19,0)) from unsigned_values", valid("-123456789010"), 19, 0)
				exec(t, "insert into unsigned_values values (18446744073709551615,2)")
				check(t, "select round(-u,-1) from unsigned_values where d = 2", valid("-18446744073709551620"), 38, 0)
				// Explicit DECIMAL CAST clips overflow to the declared bound on
				// 4.2-dev. The ordinary assignment cast must reject the same
				// out-of-range coefficient rather than copy it into a narrower type.
				check(t, "select cast(round(-u,-1) as decimal(19,0)) from unsigned_values where d = 2", valid("-9999999999999999999"), 19, 0)
				exec(t, "create table narrow_rounding (r decimal(19,0))")
				_, err := conn.ExecContext(ctx, "insert into narrow_rounding select round(-u,-1) from unsigned_values where d = 2")
				require.ErrorContains(t, err, "range")
				var count int64
				require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from narrow_rounding").Scan(&count))
				require.Zero(t, count)
			})
		})
		t.Run("coerced_digits", func(t *testing.T) {
			for _, tc := range []struct {
				expression, value string
				precision, scale  int64
			}{
				{"ceil(cast(1 as decimal(9,0)), '-15')", "1000000000000000", 18, 0},
				{"round(cast(9.99 as decimal(3,2)), false)", "10.00", 4, 2},
				{"round(cast(9.99 as decimal(3,2)), cast(0 as int) + cast(0 as int))", "10.00", 4, 2},
				{"truncate(cast(9.99 as decimal(3,2)), '0')", "9.00", 3, 2},
			} {
				t.Run(tc.expression, func(t *testing.T) {
					check(t, "select "+tc.expression, valid(tc.value), tc.precision, tc.scale)
				})
			}
		})
		t.Run("prepared", func(t *testing.T) {
			exec(t, "prepare rounding_stmt from 'select truncate(cast(9.99 as decimal(3,2)), ?)'")
			defer exec(t, "deallocate prepare rounding_stmt")
			exec(t, "set @d=1")
			check(t, "execute rounding_stmt using @d", valid("9.90"), 3, 2)
			exec(t, "set @d=0")
			check(t, "execute rounding_stmt using @d", valid("9.00"), 3, 2)
			for _, tc := range []struct {
				name, value string
				width       int64
			}{
				{"round", "10.00", 4}, {"ceil", "10.00", 18}, {"floor", "9.00", 18},
			} {
				t.Run(tc.name, func(t *testing.T) {
					stmt, err := conn.PrepareContext(ctx, "select "+tc.name+"(cast(9.99 as decimal(3,2)), ?)")
					require.NoError(t, err)
					defer stmt.Close()
					rows, err := stmt.QueryContext(ctx, int64(0))
					require.NoError(t, err)
					defer rows.Close()
					columns, err := rows.ColumnTypes()
					require.NoError(t, err)
					require.Len(t, columns, 1)
					p, s, ok := columns[0].DecimalSize()
					assert.True(t, ok)
					assert.Equal(t, tc.width, p)
					assert.Equal(t, int64(2), s)
					require.True(t, rows.Next())
					var value string
					require.NoError(t, rows.Scan(&value))
					assert.Equal(t, tc.value, value)
					require.False(t, rows.Next())
					require.NoError(t, rows.Err())
				})
			}
		})
	})
}
