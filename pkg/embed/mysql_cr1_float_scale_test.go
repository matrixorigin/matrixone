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
)

func TestMySQLRoutineCR1FloatZeroScale(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		t.Run("local_declarations", func(t *testing.T) {
			for _, tc := range []struct {
				name, localType, returnType, expr, want string
			}{
				{"f_loc_f80", "float(8,0)", "double", "x * 4", "8"},
				{"f_loc_fbare", "float", "double", "x * 4", "7"},
				{"f_loc_f8", "float(8)", "double", "x * 4", "7"},
				{"f_loc_f24", "float(24)", "double", "x * 4", "7"},
				{"f_loc_f240", "float(24,0)", "double", "x * 4", "8"},
				{"f_loc_f81", "float(8,1)", "double", "round(x * 4, 1)", "7.2"},
				{"f_loc_d81", "double(8,1)", "double", "x * 4", "7.2"},
				{"f_loc_f82", "float(8,2)", "double", "x * 4", "7"},
				{"f_loc_d100", "double(10,0)", "double", "x * 4", "8"},
				{"f_loc_dp100", "double precision(10,0)", "double", "x * 4", "8"},
				{"f_loc_r100", "real(10,0)", "double", "x * 4", "8"},
				{"f_loc_f80u", "float(8,0) unsigned", "double", "x * 4", "8"},
				{"f_loc_dec0", "decimal(10,0)", "decimal(10,0)", "x * 4", "8"},
				{"f_loc_dec2", "decimal(10,2)", "decimal(10,2)", "x * 4", "7.00"},
			} {
				t.Run(tc.localType, func(t *testing.T) {
					ddl := fmt.Sprintf("create function %s() returns %s begin declare x %s default 1.75; return %s; end",
						tc.name, tc.returnType, tc.localType, tc.expr)
					routineR2Exec(t, a, ddl)
					query := fmt.Sprintf("select %s(), cast(1.75 as %s) * 4", tc.name, tc.localType)
					routineR2Row(t, b, query, tc.want, tc.want)
				})
			}
		})

		t.Run("parameter_declarations", func(t *testing.T) {
			routineR2Exec(t, a, "create table t_float_arg(v float)")
			routineR2Exec(t, a, "insert into t_float_arg values (1.75)")
			for _, ddl := range []string{
				"create function f_arg_f80(p float(8,0)) returns double begin return p * 4; end",
				"create function f_arg_d100(p double(10,0)) returns double begin return p * 4; end",
				"create function f_arg_r100(p real(10,0)) returns double begin return p * 4; end",
				"create function f_arg_f8(p float(8)) returns double begin return p * 4; end",
				"create function f_arg_fbare(p float) returns double begin return p * 4; end",
				"create function f_arg_d81(p double(8,1)) returns double begin return p * 4; end",
			} {
				routineR2Exec(t, a, ddl)
			}
			routineR2Row(t, a, "select f_arg_f80(1.75), f_arg_f80(cast(1.75 as float)), f_arg_d100(1.75), f_arg_r100(1.75)", "8", "8", "8", "8")
			routineR2Row(t, a, "select f_arg_f80(v) from t_float_arg", "8")
			routineR2Row(t, a, "select f_arg_f8(1.75), f_arg_fbare(1.75), f_arg_d81(1.75)", "7", "7", "7.2")
		})

		t.Run("return_and_body_cast_declarations", func(t *testing.T) {
			for _, ddl := range []string{
				"create function f_ret_f80() returns float(8,0) begin return 1.75; end",
				"create function f_ret_d100() returns double(10,0) begin return 1.75; end",
				"create function f_ret_r100() returns real(10,0) begin return 1.75; end",
				"create function f_ret_f80u() returns float(8,0) unsigned begin return 1.75; end",
				"create function f_ret_f8() returns float(8) begin return 1.75; end",
				"create function f_ret_d81() returns double(8,1) begin return 1.75; end",
				"create function f_body_cast() returns double begin return cast(1.75 as float(8,0)) * 4; end",
			} {
				routineR2Exec(t, a, ddl)
			}
			routineR2Row(t, a, "select f_ret_f80(), f_ret_f80() * 4, f_ret_d100(), f_ret_r100(), f_ret_f80u()", "2", "8", "2", "2", "2")
			routineR2Row(t, a, "select f_ret_f8(), f_ret_d81(), f_body_cast()", "1.75", "1.8", "8")
		})

		t.Run("stored_procedure_controls", func(t *testing.T) {
			routineR2Exec(t, a,
				"create procedure p_float_scale("+
					"in pin float(8,0), "+
					"inout pio double(10,0), "+
					"out pout float(8,0), "+
					"out pplain float(8), "+
					"out ppos double(8,1)) "+
					"begin "+
					"declare lx float(8,0) default 1.75; "+
					"declare lp float(8) default 1.75; "+
					"declare ld double(10,0) default 1.75; "+
					"set pout = 1.75; "+
					"set pplain = lp; "+
					"set ppos = 1.75; "+
					"set pio = pio * 4; "+
					"select pin * 4, lx * 4, lp * 4, ld * 4, cast(1.75 as float(8,0)) * 4; "+
					"end",
			)
			routineR2Exec(t, a, "set @pio = 1.75")
			routineR2Row(t, a, "call p_float_scale(1.75, @pio, @pout, @pplain, @ppos)", "8", "8", "7", "8", "8")
			routineR2Row(t, a, "select @pio, @pout, @pplain, @ppos", "8", "2", "1.75", "1.8")
		})
	})
}

func TestMySQLRoutineFloatWidening(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		routineR2Exec(t, a, "create table measurements (v float(8,2))")
		routineR2Exec(t, a, "insert into measurements values (1.75)")
		routineR2Exec(t, a, `create function from_local(p float(8,2)) returns double
			begin declare y double(10,0) default p; return y * 4; end`)
		routineR2Exec(t, a, "create function from_arg(p double(10,0)) returns double return p * 4")
		routineR2Exec(t, a, "create function from_ret(p float(8,2)) returns double(10,0) return p")
		routineR2Row(t, b, `select from_local(v), from_arg(v), from_ret(v) * 4,
			cast(v as double(10,0)) * 4, cast(v as double(10,1)) * 4, cast(v as double) * 4
			from measurements`, "8", "8", "8", "8", "7.2", "7")
	})
}
