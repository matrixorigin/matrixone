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
	"strings"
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
				{"ceil(cast(1 as decimal(9,0)), '-15')", "1000000000000000", 16, 0},
				{"round(cast(9.99 as decimal(3,2)), false)", "10", 2, 0},
				{"round(cast(9.99 as decimal(3,2)), true)", "10.0", 3, 1},
				{"round(cast(9.99 as decimal(3,2)), cast(0 as int) + cast(0 as int))", "10", 2, 0},
				{"truncate(cast(9.99 as decimal(3,2)), '0')", "9", 1, 0},
			} {
				t.Run(tc.expression, func(t *testing.T) {
					check(t, "select "+tc.expression, valid(tc.value), tc.precision, tc.scale)
				})
			}
		})
		checkFitsAdvertisedDomain := func(t *testing.T, query string) (int64, int64, string) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			columns, err := rows.ColumnTypes()
			require.NoError(t, err)
			require.Len(t, columns, 1)
			assert.Equal(t, "DECIMAL", columns[0].DatabaseTypeName(), query)
			p, s, ok := columns[0].DecimalSize()
			require.True(t, ok, query)
			require.True(t, rows.Next(), query)
			var got string
			require.NoError(t, rows.Scan(&got), query)
			require.False(t, rows.Next(), query)
			require.NoError(t, rows.Err())
			unsigned := strings.TrimPrefix(got, "-")
			intPart, fracPart, hasDot := strings.Cut(unsigned, ".")
			if s == 0 {
				assert.False(t, hasDot, "%s: scale 0 returned fractional value %q", query, got)
			} else {
				assert.True(t, hasDot, "%s: scale %d missing decimal point in %q", query, s, got)
				assert.Equal(t, int(s), len(fracPart), "%s: scale %d mismatch in %q", query, s, got)
			}
			intDigits := int64(len(intPart))
			if intPart == "0" && p == s {
				intDigits = 0
			}
			assert.LessOrEqual(t, intDigits, p-s, "%s: value %q exceeds advertised DECIMAL(%d,%d)", query, got, p, s)
			return p, s, got
		}
		const (
			d38Carry    = "999999999999999999999999999999999999.99"
			d38NoCarry  = "999999999999999999999999999999999999.49"
			d38Rounded  = "1000000000000000000000000000000000000"
			d38FloorInt = "999999999999999999999999999999999999"
			d37Carry    = "99999999999999999999999999999999999.99"
			d37Rounded  = "100000000000000000000000000000000000"
			d18Carry    = "9999999999999999.99"
			d18NoCarry  = "9999999999999999.49"
			d18Rounded  = "10000000000000000"
			d18FloorInt = "9999999999999999"
		)
		t.Run("non_carry_controls", func(t *testing.T) {
			exec(t, "create table t38_ctrl (id int, d decimal(38,2), b bool)")
			exec(t, "insert into t38_ctrl values (1, "+d38Carry+", false), (2, "+d38NoCarry+", false)")
			exec(t, "create table t37_ctrl (d decimal(37,2))")
			exec(t, "insert into t37_ctrl values ("+d37Carry+")")

			// Integer digits baseline on both carry and non-carry rows.
			check(t, "select round(d, 0) from t38_ctrl where id = 1", valid(d38Rounded), 37, 0)
			check(t, "select truncate(round(d, 0), 0) from t38_ctrl where id = 1", valid(d38Rounded), 37, 0)
			check(t, "select round(d, 1) from t38_ctrl where id = 1", valid(d38Rounded+".0"), 38, 1)
			check(t, "select round(d, 0) from t38_ctrl where id = 2", valid(d38FloorInt), 37, 0)
			check(t, "select truncate(round(d, 0), 0) from t38_ctrl where id = 2", valid(d38FloorInt), 37, 0)

			// Nearby non-carry controls with FALSE always fit their advertised domain and CTAS round-trip.
			checkFitsAdvertisedDomain(t, "select round(d, false) from t38_ctrl where id = 2")
			checkFitsAdvertisedDomain(t, "select truncate(round(d, false), 0) from t38_ctrl where id = 2")
			checkFitsAdvertisedDomain(t, "select round(d, false) from t37_ctrl")
			checkFitsAdvertisedDomain(t, "select truncate(round(d, false), 0) from t37_ctrl")
			exec(t, "create table t38_nocarry_ctas as select round(d, false) as r, truncate(round(d, false), 0) as tr from t38_ctrl where id = 2")
			exec(t, "create table t38_nocarry_copy like t38_nocarry_ctas")
			exec(t, "insert into t38_nocarry_copy select * from t38_nocarry_ctas")

			// Dynamic BOOL column must be rejected as non-constant at runtime.
			for _, q := range []string{
				"select round(d, b) from t38_ctrl where id = 1",
				"select truncate(round(d, b), 0) from t38_ctrl where id = 1",
			} {
				err := func() error {
					rows, err := conn.QueryContext(ctx, q)
					if err != nil {
						return err
					}
					defer rows.Close()
					for rows.Next() {
					}
					return rows.Err()
				}()
				require.ErrorContains(t, err, "not const", q)
			}
		})
		t.Run("max_precision_boolean_and_coerced_carry", func(t *testing.T) {
			exec(t, "create table t38_carry (id int, d decimal(38,2))")
			exec(t, "insert into t38_carry values (1, "+d38Carry+"), (2, "+d38NoCarry+"), (3, -"+d38Carry+")")
			exec(t, "create table t37_carry (d decimal(37,2))")
			exec(t, "insert into t37_carry values ("+d37Carry+")")
			exec(t, "create table t18_carry (id int, d decimal(18,2))")
			exec(t, "insert into t18_carry values (1, "+d18Carry+"), (2, "+d18NoCarry+")")
			exec(t, "create table t16_carry (d decimal(16,2))")
			exec(t, "insert into t16_carry values (99999999999999.99)")

			for _, tc := range []struct {
				query, value     string
				precision, scale int64
			}{
				{"select round(d, false) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, true) from t38_carry where id = 1", d38Rounded + ".0", 38, 1},
				{"select truncate(round(d, false), 0) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select truncate(round(d, true), 0) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select truncate(d, false) from t38_carry where id = 1", d38FloorInt, 36, 0},
				{"select truncate(d, true) from t38_carry where id = 1", d38FloorInt + ".9", 37, 1},
				{"select ceil(d, false) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select floor(d, false) from t38_carry where id = 3", "-" + d38Rounded, 37, 0},
				{"select round(d, false) from t38_carry where id = 2", d38FloorInt, 37, 0},
				{"select round(d, true) from t38_carry where id = 2", d38FloorInt + ".5", 38, 1},
				{"select truncate(round(d, false), 0) from t38_carry where id = 2", d38FloorInt, 37, 0},
				{"select floor(d, false) from t38_carry where id = 2", d38FloorInt, 37, 0},
				{"select round(d, not true) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, not false) from t38_carry where id = 1", d38Rounded + ".0", 38, 1},
				{"select truncate(round(d, not true), 0) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, 1 = 2) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, cast(false as int)) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, cast(0 as tinyint)) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, cast(0 as smallint)) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, cast(0 as unsigned)) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, '0') from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, '1') from t38_carry where id = 1", d38Rounded + ".0", 38, 1},
				{"select truncate(round(d, '0'), 0) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, 0.0) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, 0e0) from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, x'00') from t38_carry where id = 1", d38Rounded, 37, 0},
				{"select round(d, false) from t37_carry", d37Rounded, 36, 0},
				{"select truncate(round(d, false), 0) from t37_carry", d37Rounded, 36, 0},
				{"select round(d, true) from t37_carry", d37Rounded + ".0", 37, 1},
				{"select round(d, false) from t18_carry where id = 1", d18Rounded, 17, 0},
				{"select round(d, true) from t18_carry where id = 1", d18Rounded + ".0", 18, 1},
				{"select truncate(round(d, false), 0) from t18_carry where id = 1", d18Rounded, 17, 0},
				{"select round(d, false) from t18_carry where id = 2", d18FloorInt, 17, 0},
				{"select round(" + d18Carry + ", false)", d18Rounded, 17, 0},
				{"select round(" + d18Carry + ", true)", d18Rounded + ".0", 18, 1},
				{"select truncate(round(" + d18Carry + ", false), 0)", d18Rounded, 17, 0},
				{"select round(" + d18NoCarry + ", false)", d18FloorInt, 17, 0},
				{"select round(d, false) from t16_carry", "100000000000000", 15, 0},
				{"select truncate(round(d, false), 0) from t16_carry", "100000000000000", 15, 0},
			} {
				t.Run(tc.query, func(t *testing.T) {
					check(t, tc.query, valid(tc.value), tc.precision, tc.scale)
					checkFitsAdvertisedDomain(t, tc.query)
				})
			}

			// CTAS + SHOW CREATE TABLE + LIKE/INSERT round-trip on max-precision carry.
			exec(t, "create table t38_carry_ctas as select id, round(d, false) as r_false, round(d, true) as r_true, truncate(round(d, false), 0) as tr_false, ceil(d, false) as c_false, floor(d, false) as f_false from t38_carry order by id")
			var tblName, createSQL string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table t38_carry_ctas").Scan(&tblName, &createSQL))
			upperDDL := strings.ToUpper(createSQL)
			assert.Contains(t, upperDDL, "DECIMAL(37,0)", createSQL)
			assert.Contains(t, upperDDL, "DECIMAL(38,1)", createSQL)
			assert.NotContains(t, upperDDL, "DECIMAL(36,0)", createSQL)
			assert.NotContains(t, upperDDL, "DECIMAL(38,2)", createSQL)
			exec(t, "create table t38_carry_copy like t38_carry_ctas")
			exec(t, "insert into t38_carry_copy select * from t38_carry_ctas")
			check(t, "select r_false from t38_carry_copy where id = 1", valid(d38Rounded), 37, 0)
			check(t, "select r_true from t38_carry_copy where id = 1", valid(d38Rounded+".0"), 38, 1)
			check(t, "select tr_false from t38_carry_copy where id = 1", valid(d38Rounded), 37, 0)
			check(t, "select c_false from t38_carry_copy where id = 1", valid(d38Rounded), 37, 0)
			check(t, "select f_false from t38_carry_copy where id = 3", valid("-"+d38Rounded), 37, 0)
			check(t, "select r_false from t38_carry_copy where id = 2", valid(d38FloorInt), 37, 0)
			check(t, "select tr_false from t38_carry_copy where id = 2", valid(d38FloorInt), 37, 0)

			exec(t, "create table t18_carry_ctas as select round(d, false) as r_false, truncate(round(d, false), 0) as tr_false from t18_carry where id = 1")
			exec(t, "create table t18_carry_copy like t18_carry_ctas")
			exec(t, "insert into t18_carry_copy select * from t18_carry_ctas")
			check(t, "select r_false from t18_carry_copy", valid(d18Rounded), 17, 0)
			check(t, "select tr_false from t18_carry_copy", valid(d18Rounded), 17, 0)
		})
		t.Run("r4_f1_case_if_coalesce_and_prepared_carry", func(t *testing.T) {
			const (
				d65Carry   = "999999999999999999999999999999999999999999999999999999999999999.99"
				d65NoCarry = "999999999999999999999999999999999999999999999999999999999999999.49"
				d65Rounded = "1000000000000000000000000000000000000000000000000000000000000000"
				d65Floor   = "999999999999999999999999999999999999999999999999999999999999999"
			)
			exec(t, "create table t_r4_38 (id int, d decimal(38,2), b bool)")
			exec(t, "insert into t_r4_38 values (1, "+d38Carry+", false), (2, "+d38NoCarry+", false), (3, -"+d38Carry+", false)")
			exec(t, "create table t_r4_37 (d decimal(37,2))")
			exec(t, "insert into t_r4_37 values ("+d37Carry+")")
			exec(t, "create table t_r4_65 (id int, d decimal(65,2))")
			exec(t, "insert into t_r4_65 values (1, "+d65Carry+"), (2, "+d65NoCarry+")")

			// F1-A: Deterministic CASE / IF / COALESCE / IFNULL / NULLIF (including unreachable 1/0 & column branches).
			for _, tc := range []struct {
				query, value     string
				precision, scale int64
			}{
				{"select round(d, case when true then false else true end) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select truncate(round(d, case when true then false else true end), 0) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, case when true then false else 1 / 0 end) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, case when true then false else b end) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, case when false then 1 / 0 else false end) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, if(true, false, 1 / 0)) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, if(1, false, b)) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, if(false, 1 / 0, false)) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, coalesce(null, false, 1 / 0)) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, coalesce(null, false, b)) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, ifnull(null, false)) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, nullif(0, 1)) from t_r4_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, case when true then false else true end) from t_r4_38 where id = 2", d38FloorInt, 37, 0},
				{"select round(d, case when true then false else true end) from t_r4_37", d37Rounded, 36, 0},
				{"select round(d, case when true then false else 1 / 0 end) from t_r4_65 where id = 1", d65Rounded, 64, 0},
				{"select truncate(round(d, case when true then false else 1 / 0 end), 0) from t_r4_65 where id = 1", d65Rounded, 64, 0},
				{"select round(d, false) from t_r4_65 where id = 2", d65Floor, 64, 0},
			} {
				t.Run(tc.query, func(t *testing.T) {
					check(t, tc.query, valid(tc.value), tc.precision, tc.scale)
					checkFitsAdvertisedDomain(t, tc.query)
				})
			}

			// CTAS + SHOW CREATE TABLE + LIKE/INSERT round-trip for CASE digits.
			exec(t, "create table t_r4_case_ctas as select id, round(d, case when true then false else true end) as r, truncate(round(d, case when true then false else true end), 0) as tr from t_r4_38 where id in (1, 2) order by id")
			var tblName, createSQL string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table t_r4_case_ctas").Scan(&tblName, &createSQL))
			upperDDL := strings.ToUpper(createSQL)
			assert.Contains(t, upperDDL, "DECIMAL(37,0)", createSQL)
			assert.NotContains(t, upperDDL, "DECIMAL(36,0)", createSQL)
			assert.NotContains(t, upperDDL, "DECIMAL(38,2)", createSQL)
			exec(t, "create table t_r4_case_copy like t_r4_case_ctas")
			exec(t, "insert into t_r4_case_copy select * from t_r4_case_ctas")
			check(t, "select r from t_r4_case_copy where id = 1", valid(d38Rounded), 37, 0)
			check(t, "select tr from t_r4_case_copy where id = 1", valid(d38Rounded), 37, 0)
			check(t, "select r from t_r4_case_copy where id = 2", valid(d38FloorInt), 37, 0)

			// F1-B: Prepared CEIL and FLOOR reserve 38 integer digits plus the input scale.
			// A carry to 10^36 fits, but 10^38 still exceeds that domain.
			runPrepared := func(query string, arg any) (int64, int64, string, error) {
				stmt, err := conn.PrepareContext(ctx, query)
				if err != nil {
					return 0, 0, "", err
				}
				defer stmt.Close()
				rows, err := stmt.QueryContext(ctx, arg)
				if err != nil {
					return 0, 0, "", err
				}
				defer rows.Close()
				cols, err := rows.ColumnTypes()
				if err != nil {
					return 0, 0, "", err
				}
				p, s, _ := cols[0].DecimalSize()
				var val string
				if rows.Next() {
					if err := rows.Scan(&val); err != nil {
						return p, s, "", err
					}
				}
				return p, s, val, rows.Err()
			}
			for _, tc := range []struct {
				name  string
				query string
				arg   any
			}{
				{"round_38_carry_0", "select round(d, ?) from t_r4_38 where id = 1", int64(0)},
				{"truncate_round_38_carry_0", "select truncate(round(d, ?), 0) from t_r4_38 where id = 1", int64(0)},
				{"round_38_carry_1", "select round(d, ?) from t_r4_38 where id = 1", int64(1)},
				{"round_38_carry_cast_bool_false", "select round(d, cast(? as bool)) from t_r4_38 where id = 1", false},
				{"truncate_round_38_carry_cast_bool_false", "select truncate(round(d, cast(? as bool)), 0) from t_r4_38 where id = 1", false},
				{"ceil_38_carry_neg38", "select ceil(d, ?) from t_r4_38 where id = 1", int64(-38)},
				{"floor_38_neg_carry_neg38", "select floor(d, ?) from t_r4_38 where id = 3", int64(-38)},
				{"round_65_carry_0", "select round(d, ?) from t_r4_65 where id = 1", int64(0)},
			} {
				t.Run("prepared_overflow_"+tc.name, func(t *testing.T) {
					_, _, _, err := runPrepared(tc.query, tc.arg)
					require.ErrorContains(t, err, "out of range", tc.query)
				})
			}
			for _, tc := range []struct {
				name             string
				query            string
				arg              any
				want             string
				precision, scale int64
			}{
				{"ceil_38_carry_0", "select ceil(d, ?) from t_r4_38 where id = 1", int64(0), d38Rounded + ".00", 40, 2},
				{"floor_38_neg_carry_0", "select floor(d, ?) from t_r4_38 where id = 3", int64(0), "-" + d38Rounded + ".00", 40, 2},
				{"round_38_nocarry_0", "select round(d, ?) from t_r4_38 where id = 2", int64(0), d38FloorInt + ".00", 38, 2},
				{"truncate_round_38_nocarry_0", "select truncate(round(d, ?), 0) from t_r4_38 where id = 2", int64(0), d38FloorInt, 36, 0},
				{"round_38_carry_noop_2", "select round(d, ?) from t_r4_38 where id = 1", int64(2), d38Carry, 38, 2},
				{"round_38_carry_neg37", "select round(d, ?) from t_r4_38 where id = 1", int64(-37), "0.00", 38, 2},
				{"round_37_carry_0", "select round(d, ?) from t_r4_37", int64(0), d37Rounded + ".00", 38, 2},
				{"truncate_round_37_carry_0", "select truncate(round(d, ?), 0) from t_r4_37", int64(0), d37Rounded, 36, 0},
				{"round_65_nocarry_0", "select round(d, ?) from t_r4_65 where id = 2", int64(0), d65Floor + ".00", 65, 2},
			} {
				t.Run("prepared_control_"+tc.name, func(t *testing.T) {
					p, s, val, err := runPrepared(tc.query, tc.arg)
					require.NoError(t, err, tc.query)
					assert.Equal(t, tc.precision, p, tc.query)
					assert.Equal(t, tc.scale, s, tc.query)
					assert.Equal(t, tc.want, val, tc.query)
				})
			}
		})
		t.Run("r4_f2_extreme_negative_digits", func(t *testing.T) {
			const (
				d38Ten37   = "10000000000000000000000000000000000000"
				d38BelowH  = "499999999999999999950000000000000000.00"
				d38Half    = "500000000000000000000000000000000000.00"
				d65Carry   = "999999999999999999999999999999999999999999999999999999999999999.99"
				d65Rounded = "1000000000000000000000000000000000000000000000000000000000000000"
			)
			exec(t, "create table t_f2_38 (id int, d decimal(38,2))")
			exec(t, "insert into t_f2_38 values (1, "+d38Carry+"), (2, "+d38BelowH+"), (3, "+d38Half+"), (4, -"+d38Carry+"), (5, 0)")
			exec(t, "create table t_f2_16 (d decimal(16,2))")
			exec(t, "insert into t_f2_16 values (99999999999999.99)")
			exec(t, "create table t_f2_18 (d decimal(18,2))")
			exec(t, "insert into t_f2_18 values ("+d18Carry+")")
			exec(t, "create table t_f2_65 (d decimal(65,2))")
			exec(t, "insert into t_f2_65 values ("+d65Carry+")")

			for _, tc := range []struct {
				query, value     string
				precision, scale int64
			}{
				{"select round(d, '-36') from t_f2_38 where id = 1", d38Rounded, 38, 0},
				{"select round(d, '-37') from t_f2_38 where id = 1", "0", 38, 0},
				{"select round(d, '-38') from t_f2_38 where id = 1", "0", 38, 0},
				{"select round(d, -36) from t_f2_38 where id = 1", d38Rounded, 38, 0},
				{"select round(d, -37) from t_f2_38 where id = 1", "0", 38, 0},
				{"select round(d, -38) from t_f2_38 where id = 1", "0", 38, 0},
				{"select round(d, -39) from t_f2_38 where id = 1", "0", 38, 0},
				{"select round(d, -9223372036854775808) from t_f2_38 where id = 1", "0", 38, 0},
				{"select round(d, -36) from t_f2_38 where id = 2", "0", 38, 0},
				{"select round(d, -36) from t_f2_38 where id = 3", d38Rounded, 38, 0},
				{"select truncate(d, '-35') from t_f2_38 where id = 1", "900000000000000000000000000000000000", 38, 0},
				{"select truncate(d, '-36') from t_f2_38 where id = 1", "0", 38, 0},
				{"select truncate(d, '-38') from t_f2_38 where id = 1", "0", 38, 0},
				{"select ceil(d, '-36') from t_f2_38 where id = 1", d38Rounded, 37, 0},
				{"select ceil(d, '-37') from t_f2_38 where id = 1", d38Ten37, 38, 0},
				{"select floor(d, '-36') from t_f2_38 where id = 4", "-" + d38Rounded, 37, 0},
				{"select floor(d, '-37') from t_f2_38 where id = 4", "-" + d38Ten37, 38, 0},
				{"select ceil(d, '-38') from t_f2_38 where id = 5", "0", 38, 0},
				{"select floor(d, '-38') from t_f2_38 where id = 5", "0", 38, 0},
				{"select round(d, '-14') from t_f2_16", "100000000000000", 16, 0},
				{"select round(d, '-15') from t_f2_16", "0", 16, 0},
				{"select round(d, '-18') from t_f2_16", "0", 16, 0},
				{"select round(d, '-16') from t_f2_18", d18Rounded, 18, 0},
				{"select round(d, '-17') from t_f2_18", "0", 18, 0},
				{"select round(d, '-18') from t_f2_18", "0", 18, 0},
				{"select round(d, '-63') from t_f2_65", d65Rounded, 65, 0},
				{"select round(d, '-64') from t_f2_65", "0", 65, 0},
				{"select round(d, '-65') from t_f2_65", "0", 65, 0},
			} {
				t.Run(tc.query, func(t *testing.T) {
					check(t, tc.query, valid(tc.value), tc.precision, tc.scale)
					checkFitsAdvertisedDomain(t, tc.query)
				})
			}

			// Directed overflow at -38 / MinInt64 on nonzero rows must fail closed with OutOfRange.
			for _, q := range []string{
				"select ceil(d, '-38') from t_f2_38 where id = 1",
				"select ceil(d, -38) from t_f2_38 where id = 1",
				"select ceil(d, -9223372036854775808) from t_f2_38 where id = 1",
				"select floor(d, '-38') from t_f2_38 where id = 4",
				"select ceil(cast(1 as decimal(38,0)), -38)",
			} {
				err := func() error {
					rows, err := conn.QueryContext(ctx, q)
					if err != nil {
						return err
					}
					defer rows.Close()
					for rows.Next() {
					}
					return rows.Err()
				}()
				require.ErrorContains(t, err, "out of range", q)
			}
		})
		t.Run("r5_binary_flow_wide_decimal256_and_directed_zero", func(t *testing.T) {
			// R4-F1A: Flow-control functions clear IsBin=false on string outputs, matching runtime.
			exec(t, "create table r5_bin_digits (d decimal(3,2))")
			exec(t, "insert into r5_bin_digits values (1.23)")
			var digitsOut int64
			require.NoError(t, conn.QueryRowContext(ctx, "select if(coalesce(x'30', x'31'), 0, 2)").Scan(&digitsOut))
			require.Equal(t, int64(2), digitsOut)

			for _, tc := range []struct {
				query, value     string
				precision, scale int64
			}{
				{"select round(d, if(coalesce(x'30', x'31'), 0, 2)) from r5_bin_digits", "1.23", 3, 2},
				{"select round(d, if(coalesce(x'30', x'31'), 0, 1)) from r5_bin_digits", "1.2", 3, 1},
				{"select round(d, if(case when true then x'30' else x'31' end, 0, 2)) from r5_bin_digits", "1.23", 3, 2},
				{"select round(d, if(if(true, x'30', x'31'), 0, 2)) from r5_bin_digits", "1.23", 3, 2},
				{"select round(d, if(ifnull(null, x'30'), 0, 2)) from r5_bin_digits", "1.23", 3, 2},
				{"select round(d, if(nullif(x'30', x'31'), 0, 2)) from r5_bin_digits", "1.23", 3, 2},
				{"select round(d, coalesce(x'30', x'31')) from r5_bin_digits", "1", 2, 0},
				{"select round(d, x'00') from r5_bin_digits", "1", 2, 0},
				{"select round(d, if(x'30', 0, 2)) from r5_bin_digits", "1", 2, 0},
			} {
				t.Run(tc.query, func(t *testing.T) {
					check(t, tc.query, valid(tc.value), tc.precision, tc.scale)
					checkFitsAdvertisedDomain(t, tc.query)
				})
			}

			exec(t, "create table r5_bin_ctas as select round(d, if(coalesce(x'30', x'31'), 0, 2)) as r_keep, round(d, coalesce(x'30', x'31')) as r_zero from r5_bin_digits")
			var tblName, createSQL string
			require.NoError(t, conn.QueryRowContext(ctx, "show create table r5_bin_ctas").Scan(&tblName, &createSQL))
			upperDDL := strings.ToUpper(createSQL)
			assert.Contains(t, upperDDL, "DECIMAL(3,2)", createSQL)
			assert.Contains(t, upperDDL, "DECIMAL(2,0)", createSQL)
			exec(t, "create table r5_bin_copy like r5_bin_ctas")
			exec(t, "insert into r5_bin_copy select * from r5_bin_ctas")
			check(t, "select r_keep from r5_bin_copy", valid("1.23"), 3, 2)
			check(t, "select r_zero from r5_bin_copy", valid("1"), 2, 0)

			// R4-F1B: Internal Decimal256(76,38) from COALESCE(DECIMAL(38,0), DECIMAL(38,38)) preserves 76-digit physical domain.
			const ten37 = "10000000000000000000000000000000000000"
			wantWideText := ten37 + "." + strings.Repeat("0", 38)
			exec(t, "create table r5_wide (a decimal(38,0), b decimal(38,38))")
			exec(t, "insert into r5_wide values ("+ten37+", 0)")
			for _, tc := range []struct {
				name, query string
				arg         int64
			}{
				{"truncate_0", "select cast(truncate(coalesce(a, b), ?) as char(100)) from r5_wide", 0},
				{"truncate_38", "select cast(truncate(coalesce(a, b), ?) as char(100)) from r5_wide", 38},
				{"round_0", "select cast(round(coalesce(a, b), ?) as char(100)) from r5_wide", 0},
			} {
				t.Run("wide76_"+tc.name, func(t *testing.T) {
					stmt, err := conn.PrepareContext(ctx, tc.query)
					require.NoError(t, err)
					defer stmt.Close()
					var got string
					require.NoError(t, stmt.QueryRowContext(ctx, tc.arg).Scan(&got))
					assert.Equal(t, wantWideText, got)
				})
			}
			var constWide string
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(truncate(coalesce(a, b), 0) as char(100)) from r5_wide").Scan(&constWide))
			assert.Equal(t, ten37, constWide)

			// R4-F2: Sign-aware directed zero determination at MinInt64, -38, and -100, plus exact BVT witness.
			for _, tc := range []struct {
				query            string
				precision, scale int64
			}{
				{"select ceil(cast(-1 as decimal(38,0)), -9223372036854775808)", 38, 0},
				{"select floor(cast(1 as decimal(38,0)), -9223372036854775808)", 38, 0},
				{"select ceil(cast(-1 as decimal(38,0)), -38)", 38, 0},
				{"select floor(cast(1 as decimal(38,0)), -38)", 38, 0},
				{"select ceil(-123.342124124214, -100)", 18, 0},
				{"select floor(123.342124124214, -100)", 18, 0},
				{"select ceil(cast(-1 as decimal(65,0)), -9223372036854775808)", 65, 0},
				{"select floor(cast(1 as decimal(65,0)), -9223372036854775808)", 65, 0},
			} {
				t.Run(tc.query, func(t *testing.T) {
					check(t, tc.query, valid("0"), tc.precision, tc.scale)
					checkFitsAdvertisedDomain(t, tc.query)
				})
			}

			// Exact column name witness for func_math_ceil.result:102-103.
			func() {
				rows, err := conn.QueryContext(ctx, "select ceil(-123.342124124214, -100)")
				require.NoError(t, err)
				defer rows.Close()
				cols, err := rows.Columns()
				require.NoError(t, err)
				require.Equal(t, []string{"ceil(-123.342124124214, -100)"}, cols)
				require.True(t, rows.Next())
				var ceilNegVal string
				require.NoError(t, rows.Scan(&ceilNegVal))
				assert.Equal(t, "0", ceilNegVal)
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			}()

			for _, tc := range []struct {
				query, wantErr string
			}{
				{"select ceil(cast(1 as decimal(38,0)), -9223372036854775808)", "out of range"},
				{"select floor(cast(-1 as decimal(38,0)), -9223372036854775808)", "out of range"},
				{"select floor(-123.342124124214, -100)", "floor(decimal64(18,12),-100)"},
				{"select ceil(123.342124124214, -100)", "ceil(decimal64(18,12),-100)"},
				{"select ceil(cast(1 as decimal(65,0)), -9223372036854775808)", "out of range"},
				{"select floor(cast(-1 as decimal(65,0)), -9223372036854775808)", "out of range"},
			} {
				err := func() error {
					r, err := conn.QueryContext(ctx, tc.query)
					if err != nil {
						return err
					}
					defer r.Close()
					for r.Next() {
					}
					return r.Err()
				}()
				require.ErrorContains(t, err, tc.wantErr, tc.query)
			}
		})
		t.Run("r6_decimal256_intermediate_constant_digits", func(t *testing.T) {
			const (
				d65Carry   = "999999999999999999999999999999999999999999999999999999999999999.99"
				d65NoCarry = "999999999999999999999999999999999999999999999999999999999999999.49"
				d65Rounded = "1000000000000000000000000000000000000000000000000000000000000000"
				d65Floor   = "999999999999999999999999999999999999999999999999999999999999999"
			)
			exec(t, "create table r6_wide_digits_38 (id int, d decimal(38,2))")
			exec(t, "insert into r6_wide_digits_38 values (1, "+d38Carry+"), (2, "+d38NoCarry+")")
			exec(t, "create table r6_wide_digits_37 (d decimal(37,2))")
			exec(t, "insert into r6_wide_digits_37 values ("+d37Carry+")")
			exec(t, "create table r6_wide_digits_65 (id int, d decimal(65,2))")
			exec(t, "insert into r6_wide_digits_65 values (1, "+d65Carry+"), (2, "+d65NoCarry+")")

			for _, tc := range []struct {
				query, value     string
				precision, scale int64
			}{
				{"select round(d, cast(coalesce(cast(0 as decimal(65,0)), cast(1 as decimal(65,0))) as signed)) from r6_wide_digits_38 where id = 1", d38Rounded, 37, 0},
				{"select truncate(round(d, cast(coalesce(cast(0 as decimal(65,0)), cast(1 as decimal(65,0))) as signed)), 0) from r6_wide_digits_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, cast(coalesce(cast(0 as decimal(65,0)), cast(1 as decimal(65,0))) as signed)) from r6_wide_digits_38 where id = 2", d38FloorInt, 37, 0},
				{"select round(d, cast(coalesce(cast(0 as decimal(65,0)), cast(1 as decimal(65,0))) as signed)) from r6_wide_digits_37", d37Rounded, 36, 0},
				{"select round(d, cast(cast(0 as decimal(65,0)) as signed)) from r6_wide_digits_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, cast(cast(1 as decimal(65,0)) as signed)) from r6_wide_digits_38 where id = 1", d38Rounded + ".0", 38, 1},
				{"select round(d, cast(0 as decimal(65,0))) from r6_wide_digits_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, cast(case when true then cast(0 as decimal(65,0)) else cast('bad' as decimal(65,0)) end as signed)) from r6_wide_digits_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, cast(coalesce(cast(null as decimal(65,0)), cast(0 as decimal(65,0)), cast('bad' as decimal(65,0))) as signed)) from r6_wide_digits_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, if(cast(0 as decimal(65,0)), 1, 0)) from r6_wide_digits_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, cast(if(cast(1 as decimal(65,0)), cast(0 as decimal(65,0)), cast('bad' as decimal(65,0))) as signed)) from r6_wide_digits_38 where id = 1", d38Rounded, 37, 0},
				{"select round(d, cast(coalesce(cast(0 as decimal(65,0)), cast(1 as decimal(65,0))) as signed)) from r6_wide_digits_65 where id = 1", d65Rounded, 64, 0},
				{"select round(d, cast(coalesce(cast(0 as decimal(65,0)), cast(1 as decimal(65,0))) as signed)) from r6_wide_digits_65 where id = 2", d65Floor, 64, 0},
			} {
				t.Run(tc.query, func(t *testing.T) {
					check(t, tc.query, valid(tc.value), tc.precision, tc.scale)
					checkFitsAdvertisedDomain(t, tc.query)
				})
			}

			// Control: prepared unknown carry on the same max-precision table still fails closed.
			stmt, err := conn.PrepareContext(ctx, "select round(d, ?) from r6_wide_digits_38 where id = 1")
			require.NoError(t, err)
			defer stmt.Close()
			var dummy string
			err = stmt.QueryRowContext(ctx, int64(0)).Scan(&dummy)
			require.ErrorContains(t, err, "out of range")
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
				{"round", "10.00", 4}, {"ceil", "10.00", 20}, {"floor", "9.00", 20},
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
