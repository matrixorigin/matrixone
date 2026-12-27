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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMySQLRoutineCR2FloatZeroScaleKeys(t *testing.T) {
	withRoutineR2(t, func(a, _ *sql.Conn) {
		routineR2Exec(t, a, "create table t_cr2(id int, v decimal(10,2))")
		routineR2Exec(t, a, "insert into t_cr2 values (1, 1.75)")

		t.Run("procedure_dual_sum_legacy_and_compound_both_orders", func(t *testing.T) {
			// Legacy quoted procedure body, both column orders, with DROP & recreate.
			routineR2Exec(t, a, "create procedure p_cr2_legacy() 'begin select sum(cast(v as float(8,0)) * 4) as z, sum(cast(v as float(8)) * 4) as p from t_cr2; end'")
			routineR2Row(t, a, "call p_cr2_legacy()", "8", "7")
			routineR2Exec(t, a, "drop procedure p_cr2_legacy")
			routineR2Exec(t, a, "create procedure p_cr2_legacy() 'begin select sum(cast(v as float(8)) * 4) as p, sum(cast(v as float(8,0)) * 4) as z from t_cr2; end'")
			routineR2Row(t, a, "call p_cr2_legacy()", "7", "8")
			routineR2Exec(t, a, "drop procedure p_cr2_legacy")

			// Compound BEGIN...END procedure body for FLOAT, DOUBLE, REAL in both orders.
			routineR2Exec(t, a, "create procedure p_cr2_compound() begin "+
				"select sum(cast(v as float(8,0)) * 4) as fz, sum(cast(v as float(8)) * 4) as fp, "+
				"sum(cast(v as double(10,0)) * 4) as dz, sum(cast(v as double(10)) * 4) as dp, "+
				"sum(cast(v as real(10,0)) * 4) as rz, sum(cast(v as real(10)) * 4) as rp from t_cr2; end")
			routineR2Row(t, a, "call p_cr2_compound()", "8", "7", "8", "7", "8", "7")
			routineR2Exec(t, a, "drop procedure p_cr2_compound")
			routineR2Exec(t, a, "create procedure p_cr2_compound() begin "+
				"select sum(cast(v as float(8)) * 4) as fp, sum(cast(v as float(8,0)) * 4) as fz, "+
				"sum(cast(v as double(10)) * 4) as dp, sum(cast(v as double(10,0)) * 4) as dz, "+
				"sum(cast(v as real(10)) * 4) as rp, sum(cast(v as real(10,0)) * 4) as rz from t_cr2; end")
			routineR2Row(t, a, "call p_cr2_compound()", "7", "8", "7", "8", "7", "8")
			routineR2Exec(t, a, "drop procedure p_cr2_compound")
		})

		t.Run("scalar_function_with_outer_group_by", func(t *testing.T) {
			routineR2Exec(t, a, "create function f_cr2_f() returns float(8,0) begin return 1.75; end")
			routineR2Exec(t, a, "create function f_cr2_d() returns double(10,0) begin return 1.75; end")
			routineR2Exec(t, a, "create function f_cr2_r() returns real(10,0) begin return 1.75; end")
			routineR2Row(t, a, "select f_cr2_f() * 4 from t_cr2 group by cast(1.75 as float(8))", "8")
			routineR2Row(t, a, "select f_cr2_d() * 4 from t_cr2 group by cast(1.75 as double(10))", "8")
			routineR2Row(t, a, "select f_cr2_r() * 4 from t_cr2 group by cast(1.75 as real(10))", "8")

			// Drop and recreate with omitted scale against explicit zero-scale GROUP BY.
			routineR2Exec(t, a, "drop function f_cr2_f")
			routineR2Exec(t, a, "create function f_cr2_f() returns float(8) begin return 1.75; end")
			routineR2Row(t, a, "select f_cr2_f() * 4 from t_cr2 group by cast(1.75 as float(8,0))", "7")

			// Same-type GROUP BY still matches cleanly.
			routineR2Row(t, a, "select cast(1.75 as float(8,0)) * 4 from t_cr2 group by cast(1.75 as float(8,0))", "8")
		})

		t.Run("group_by_having_order_by_select_into_and_union", func(t *testing.T) {
			routineR2Exec(t, a, "create procedure p_cr2_grp_having_into(out oz double, out op double) begin "+
				"declare lz double; declare lp double; "+
				"select sum(cast(v as float(8,0)) * 4), sum(cast(v as float(8)) * 4) into lz, lp "+
				"from t_cr2 group by cast(v as float(8,0)), cast(v as float(8)) "+
				"having sum(cast(v as float(8,0)) * 4) = 8 and sum(cast(v as float(8)) * 4) = 7; "+
				"set oz = lz; set op = lp; "+
				"select cast(v as float(8,0)) * 4, cast(v as float(8)) * 4 "+
				"from t_cr2 group by cast(v as float(8)), cast(v as float(8,0)) "+
				"having cast(v as float(8,0)) * 4 = 8 and cast(v as float(8)) * 4 = 7; "+
				"end")
			routineR2Row(t, a, "call p_cr2_grp_having_into(@oz, @op)", "8", "7")
			routineR2Row(t, a, "select @oz, @op", "8", "7")

			// ORDER BY must not collapse CAST(v AS FLOAT(8)) onto CAST(v AS FLOAT(8,0)).
			routineR2Exec(t, a, "create table t_cr2_ord(id int, v decimal(10,2))")
			routineR2Exec(t, a, "insert into t_cr2_ord values (1, 1.75), (2, 1.60)")
			routineR2Exec(t, a, "create procedure p_cr2_order() begin "+
				"select id, cast(v as float(8,0)) * 4, round(cast(v as float(8)) * 4, 1) "+
				"from t_cr2_ord order by cast(v as float(8,0)) desc, cast(v as float(8)) asc limit 1; "+
				"end")
			routineR2Row(t, a, "call p_cr2_order()", "2", "8", "6.4")

			// UNION inside a procedure preserves both distinct branches (8 and 7).
			routineR2Exec(t, a, "create procedure p_cr2_union() begin "+
				"select cast(1.75 as float(8,0)) * 4 as r union select cast(1.75 as float(8)) * 4 as r order by r; "+
				"end")
			rows, err := a.QueryContext(t.Context(), "call p_cr2_union()")
			require.NoError(t, err)
			defer rows.Close()
			var got []string
			for rows.Next() {
				var s string
				require.NoError(t, rows.Scan(&s))
				got = append(got, s)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []string{"7", "8"}, got)
		})

		t.Run("window_functions_both_orders_and_types", func(t *testing.T) {
			routineR2Exec(t, a, "create procedure p_cr2_win() begin "+
				"select sum(cast(v as float(8,0)) * 4) over (order by id) as fz, "+
				"sum(cast(v as float(8)) * 4) over (order by id) as fp, "+
				"sum(cast(v as double(10,0)) * 4) over (order by id) as dz, "+
				"sum(cast(v as double(10)) * 4) over (order by id) as dp, "+
				"sum(cast(v as real(10,0)) * 4) over (order by id) as rz, "+
				"sum(cast(v as real(10)) * 4) over (order by id) as rp from t_cr2; end")
			routineR2Row(t, a, "call p_cr2_win()", "8", "7", "8", "7", "8", "7")
			routineR2Exec(t, a, "drop procedure p_cr2_win")
			routineR2Exec(t, a, "create procedure p_cr2_win() begin "+
				"select sum(cast(v as float(8)) * 4) over (order by id) as fp, "+
				"sum(cast(v as float(8,0)) * 4) over (order by id) as fz, "+
				"sum(cast(v as double(10)) * 4) over (order by id) as dp, "+
				"sum(cast(v as double(10,0)) * 4) over (order by id) as dz, "+
				"sum(cast(v as real(10)) * 4) over (order by id) as rp, "+
				"sum(cast(v as real(10,0)) * 4) over (order by id) as rz from t_cr2; end")
			routineR2Row(t, a, "call p_cr2_win()", "7", "8", "7", "8", "7", "8")
		})
	})
}

func TestMySQLRoutineCR3SemanticKeyNULIsolation(t *testing.T) {
	querySingleBytesAndType := func(t *testing.T, c *sql.Conn, query string) ([]byte, string) {
		t.Helper()
		rows, err := c.QueryContext(t.Context(), query)
		require.NoError(t, err, query)
		defer rows.Close()
		colTypes, err := rows.ColumnTypes()
		require.NoError(t, err, query)
		require.Len(t, colTypes, 1, query)
		require.True(t, rows.Next(), query)
		var raw sql.RawBytes
		require.NoError(t, rows.Scan(&raw), query)
		got := append([]byte(nil), raw...)
		require.False(t, rows.Next(), query)
		require.NoError(t, rows.Err(), query)
		require.False(t, rows.NextResultSet(), query)
		require.NoError(t, rows.Err(), query)
		return got, colTypes[0].DatabaseTypeName()
	}

	withRoutineR2(t, func(a, _ *sql.Conn) {
		const want42 = "cast(1 as float(8, 0))\x00cast(1 as float(8))"
		const want46 = "\x0022\x00" + want42

		t.Run("exact_astra_repro_direct_and_procedure", func(t *testing.T) {
			routineR2Exec(t, a, "set session sql_mode = ''")

			q := `select 'cast(1 as float(8, 0))\0cast(1 as float(8))' as s from (select 1 as id) as t group by cast(1 as float(8,0))`
			got, dbType := querySingleBytesAndType(t, a, q)
			require.Equal(t, []byte(want42), got)
			require.Len(t, got, 42)
			require.NotEqual(t, "FLOAT", dbType)
			require.NotEqual(t, "DOUBLE", dbType)

			// Same SELECT replayed inside a compound stored procedure.
			routineR2Exec(t, a, "create procedure p_cr3_key() begin "+q+"; end")
			gotProc, procType := querySingleBytesAndType(t, a, "call p_cr3_key()")
			require.Equal(t, []byte(want42), gotProc)
			require.Len(t, gotProc, 42)
			require.NotEqual(t, "FLOAT", procType)
			require.NotEqual(t, "DOUBLE", procType)

			// String matching the length-prefixed internal key format also stays distinct.
			qLookalike := `select '\022\0cast(1 as float(8, 0))\0cast(1 as float(8))' as s from (select 1 as id) as t group by cast(1 as float(8,0))`
			gotLookalike, lookType := querySingleBytesAndType(t, a, qLookalike)
			require.Equal(t, []byte(want46), gotLookalike)
			require.Len(t, gotLookalike, 46)
			require.NotEqual(t, "FLOAT", lookType)

			// Controls: omitted-scale FLOAT(8) and NUL-free literal.
			gotCtrl1, _ := querySingleBytesAndType(t, a, `select 'cast(1 as float(8, 0))\0cast(1 as float(8))' as s from (select 1 as id) as t group by cast(1 as float(8))`)
			require.Equal(t, []byte(want42), gotCtrl1)
			gotCtrl2, _ := querySingleBytesAndType(t, a, `select 'cast(1 as float(8, 0))cast(1 as float(8))' as s from (select 1 as id) as t group by cast(1 as float(8,0))`)
			require.Equal(t, []byte("cast(1 as float(8, 0))cast(1 as float(8))"), gotCtrl2)
		})

		t.Run("no_backslash_escapes_mode", func(t *testing.T) {
			routineR2Exec(t, a, "set session sql_mode = 'NO_BACKSLASH_ESCAPES'")
			defer routineR2Exec(t, a, "set session sql_mode = ''")

			// With NO_BACKSLASH_ESCAPES, \0 is two literal bytes (43 bytes total).
			gotEsc, escType := querySingleBytesAndType(t, a, `select 'cast(1 as float(8, 0))\0cast(1 as float(8))' as s from (select 1 as id) as t group by cast(1 as float(8,0))`)
			require.Equal(t, []byte(`cast(1 as float(8, 0))\0cast(1 as float(8))`), gotEsc)
			require.Len(t, gotEsc, 43)
			require.NotEqual(t, "FLOAT", escType)

			// Embedded raw NUL byte under NO_BACKSLASH_ESCAPES still stays isolated from GROUP BY key.
			gotRaw, rawType := querySingleBytesAndType(t, a, "select 'cast(1 as float(8, 0))\x00cast(1 as float(8))' as s from (select 1 as id) as t group by cast(1 as float(8,0))")
			require.Equal(t, []byte(want42), gotRaw)
			require.Len(t, gotRaw, 42)
			require.NotEqual(t, "FLOAT", rawType)
		})

		t.Run("having_order_by_window_and_aggregate_nul_separation", func(t *testing.T) {
			routineR2Exec(t, a, "set session sql_mode = ''")
			routineR2Exec(t, a, "create table t_cr3(id int, v decimal(10,2))")
			routineR2Exec(t, a, "insert into t_cr3 values (1, 1.75)")

			const wantAgg = "sum(cast(t_cr3.v as float(8, 0)) * 4)\x00sum(cast(t_cr3.v as float(8)) * 4)"
			const wantWin = "sum(cast(t_cr3.v as float(8, 0)) * 4) over (order by t_cr3.id range unbounded preceding)\x00sum(cast(t_cr3.v as float(8)) * 4) over (order by t_cr3.id range unbounded preceding)"
			const wantGrp = "cast(t_cr3.v as float(8, 0))\x00cast(t_cr3.v as float(8))"

			routineR2Row(t, a,
				`select sum(cast(v as float(8,0)) * 4) as z, 'sum(cast(t_cr3.v as float(8, 0)) * 4)\0sum(cast(t_cr3.v as float(8)) * 4)' as s `+
					`from t_cr3 having sum(cast(v as float(8,0)) * 4) = 8 and 'sum(cast(t_cr3.v as float(8, 0)) * 4)\0sum(cast(t_cr3.v as float(8)) * 4)' != '8'`,
				"8", wantAgg,
			)

			routineR2Row(t, a,
				`select sum(cast(v as float(8,0)) * 4) over (order by id) as w, `+
					`'sum(cast(t_cr3.v as float(8, 0)) * 4) over (order by t_cr3.id range unbounded preceding)\0sum(cast(t_cr3.v as float(8)) * 4) over (order by t_cr3.id range unbounded preceding)' as s `+
					`from t_cr3`,
				"8", wantWin,
			)

			routineR2Row(t, a,
				`select cast(v as float(8,0)) * 4 as z, 'cast(t_cr3.v as float(8, 0))\0cast(t_cr3.v as float(8))' as s `+
					`from t_cr3 group by cast(v as float(8,0)) order by cast(v as float(8,0)), length('cast(t_cr3.v as float(8, 0))\0cast(t_cr3.v as float(8))')`,
				"8", wantGrp,
			)
		})
	})
}
