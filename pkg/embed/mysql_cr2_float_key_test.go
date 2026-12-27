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
