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

func TestMySQLRoutineR7ScalarMarkers(t *testing.T) {
	withRoutineR2(t, func(a, _ *sql.Conn) {
		for _, q := range []string{
			"create procedure seed6(out o set('','a')) begin set o=1; end",
			"create procedure swap6(out o set('a','')) begin set o=1; end",
			"create procedure pa(in m int, out o set('','a')) begin set o=m; end",
			"create table rev_masks(bits set('a',''))",
			"insert into rev_masks values (2)",
			"prepare q6 from 'select length(?), cast(? as unsigned)'",
			"prepare qs6 from 'set @len_s = length(?)'",
			"prepare qd6 from 'do @len_d := length(?)'",
		} {
			routineR2Exec(t, a, q)
		}
		for _, tc := range []struct{ name, seed, want string }{
			{"label", "call swap6(@s)", "1"},
			{"empty", "call seed6(@s)", "0"},
			{"null", "call pa(null,@s)", "NULL"},
			{"text", "set @s='hello'", "5"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				routineR2Exec(t, a, tc.seed)
				if tc.name == "empty" {
					routineR2Row(t, a, "execute q6 using @s,@s", "0", "1")
				}
				routineR2Exec(t, a, "execute qs6 using @s")
				routineR2Exec(t, a, "execute qd6 using @s")
				routineR2Row(t, a, "select @len_s,@len_d", tc.want, tc.want)
			})
		}
		t.Run("subquery", func(t *testing.T) {
			routineR2Exec(t, a, "call pa(1,@s)")
			routineR2Exec(t, a, "prepare p_set from 'set @x=?, @y=length(?), @c=(select count(*) from rev_masks where bits=?)'")
			routineR2Exec(t, a, "execute p_set using @s,@s,@s")
			routineR2Row(t, a, "select @x,@y,@c", "", "0", "1")
		})
		t.Run("do", func(t *testing.T) {
			routineR2Exec(t, a, "call pa(3,@s)")
			routineR2Exec(t, a, "prepare p_do from 'do @z := ?'")
			routineR2Exec(t, a, "execute p_do using @s")
			routineR2Row(t, a, "select @z", "a")
		})
		t.Run("read_only_preflight", func(t *testing.T) {
			routineR2Exec(t, a, "call seed6(@s)")
			routineR2Exec(t, a, "set @checked=9")
			routineR2Exec(t, a, "prepare check6 from 'do @checked := length(?), (select bits from rev_masks for update)'")
			routineR2Exec(t, a, "start transaction read only")
			defer routineR2Exec(t, a, "rollback")
			routineR2Reject(t, a, "execute check6 using @s", "read only transaction")
			routineR2Row(t, a, "select @checked", "9")
		})
		t.Run("scalar_error", func(t *testing.T) {
			routineR2Exec(t, a, "call seed6(@s)")
			routineR2Exec(t, a, "insert into rev_masks values (1)")
			routineR2Exec(t, a, "prepare err6 from 'do @retry6 := (select length(?) from rev_masks)'")
			routineR2Reject(t, a, "execute err6 using @s", "more than 1 row")
			routineR2Exec(t, a, "delete from rev_masks where cast(bits as unsigned)=1")
			routineR2Exec(t, a, "execute err6 using @s")
			routineR2Row(t, a, "select @retry6", "0")
		})
		t.Run("reexecute", func(t *testing.T) {
			routineR2Exec(t, a, "call seed6(@s)")
			routineR2Exec(t, a, "set @txt='abcd'")
			routineR2Exec(t, a, "prepare multi6 from 'set @t=length(?), @l=length(?), @n=cast(? as unsigned)'")
			routineR2Reject(t, a, "execute multi6 using @txt,@s", "incorrect arguments")
			routineR2Exec(t, a, "execute multi6 using @txt,@s,@s")
			routineR2Row(t, a, "select @t,@l,@n", "4", "0", "1")
		})
	})
}
