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
)

func TestMySQLRoutineCR1FloatZeroScale(t *testing.T) {
	withRoutineR2(t, func(a, _ *sql.Conn) {
		t.Run("local_declarations", func(t *testing.T) {
			for _, tc := range []struct {
				name string
				ddl  string
				q    string
				want string
			}{
				{
					name: "float_8_0_rounds_before_multiply",
					ddl:  "create function f_loc_f80() returns double begin declare x float(8,0) default 1.75; return x * 4; end",
					q:    "select f_loc_f80()",
					want: "8",
				},
				{
					name: "float_bare_omitted_scale",
					ddl:  "create function f_loc_fbare() returns double begin declare x float default 1.75; return x * 4; end",
					q:    "select f_loc_fbare()",
					want: "7",
				},
				{
					name: "float_8_omitted_scale",
					ddl:  "create function f_loc_f8() returns double begin declare x float(8) default 1.75; return x * 4; end",
					q:    "select f_loc_f8()",
					want: "7",
				},
				{
					name: "float_24_omitted_scale",
					ddl:  "create function f_loc_f24() returns double begin declare x float(24) default 1.75; return x * 4; end",
					q:    "select f_loc_f24()",
					want: "7",
				},
				{
					name: "float_24_0_rounds_before_multiply",
					ddl:  "create function f_loc_f240() returns double begin declare x float(24,0) default 1.75; return x * 4; end",
					q:    "select f_loc_f240()",
					want: "8",
				},
				{
					name: "float_8_1_positive_scale",
					ddl:  "create function f_loc_f81() returns double begin declare x float(8,1) default 1.75; return round(x * 4, 1); end",
					q:    "select f_loc_f81()",
					want: "7.2",
				},
				{
					name: "double_8_1_positive_scale",
					ddl:  "create function f_loc_d81() returns double begin declare x double(8,1) default 1.75; return x * 4; end",
					q:    "select f_loc_d81()",
					want: "7.2",
				},
				{
					name: "float_8_2_positive_scale",
					ddl:  "create function f_loc_f82() returns double begin declare x float(8,2) default 1.75; return x * 4; end",
					q:    "select f_loc_f82()",
					want: "7",
				},
				{
					name: "double_10_0_rounds_before_multiply",
					ddl:  "create function f_loc_d100() returns double begin declare x double(10,0) default 1.75; return x * 4; end",
					q:    "select f_loc_d100()",
					want: "8",
				},
				{
					name: "double_precision_10_0_rounds_before_multiply",
					ddl:  "create function f_loc_dp100() returns double begin declare x double precision(10,0) default 1.75; return x * 4; end",
					q:    "select f_loc_dp100()",
					want: "8",
				},
				{
					name: "real_10_0_rounds_before_multiply",
					ddl:  "create function f_loc_r100() returns double begin declare x real(10,0) default 1.75; return x * 4; end",
					q:    "select f_loc_r100()",
					want: "8",
				},
				{
					name: "float_8_0_unsigned_rounds_before_multiply",
					ddl:  "create function f_loc_f80u() returns double begin declare x float(8,0) unsigned default 1.75; return x * 4; end",
					q:    "select f_loc_f80u()",
					want: "8",
				},
				{
					name: "decimal_10_0_control",
					ddl:  "create function f_loc_dec0() returns decimal(10,0) begin declare x decimal(10,0) default 1.75; return x * 4; end",
					q:    "select f_loc_dec0()",
					want: "8",
				},
				{
					name: "decimal_10_2_control",
					ddl:  "create function f_loc_dec2() returns decimal(10,2) begin declare x decimal(10,2) default 1.75; return x * 4; end",
					q:    "select f_loc_dec2()",
					want: "7.00",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					routineR2Exec(t, a, tc.ddl)
					routineR2Row(t, a, tc.q, tc.want)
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
