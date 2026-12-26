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

func TestMySQLRoutineR6PreparedSets(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		exec := func(q string) { t.Helper(); routineR2Exec(t, a, q) }
		exec("create procedure pa(in m int, out o set('','a')) begin set o=m; end")
		exec("create procedure pb(out o set('a','')) begin set o=1; end")
		exec("create table rev_masks(bits set('a',''))")
		exec("create table other_masks(bits set('b','c'))")
		t.Run("using", func(t *testing.T) {
			routineR2Exec(t, a, "call pa(3,@s)")
			routineR2Exec(t, a, "prepare show_mask from 'select ?, cast(? as unsigned),length(?),?'")
			defer routineR2Exec(t, a, "deallocate prepare show_mask")
			routineR2Exec(t, a, "set @n=7")
			routineR2Row(t, a, "execute show_mask using @s,@s,@s,@n", "a", "3", "1", "7")
			routineR2Exec(t, a, "call pa(1,@s)")
			routineR2Row(t, a, "execute show_mask using @s,@s,@s,@n", "", "1", "0", "7")
			routineR2Exec(t, a, "call pa(null,@s)")
			routineR2Row(t, a, "execute show_mask using @s,@s,@s,@n", "NULL", "NULL", "NULL", "7")
			routineR2Exec(t, a, "set @s='12'")
			routineR2Row(t, a, "execute show_mask using @s,@s,@s,@n", "12", "12", "2", "7")
		})
		t.Run("reversed", func(t *testing.T) {
			routineR2Exec(t, a, "call pa(1,@s)")
			routineR2Exec(t, a, "prepare rev from 'insert into rev_masks values (?)'")
			defer routineR2Exec(t, a, "deallocate prepare rev")
			routineR2Exec(t, a, "execute rev using @s")
			routineR2Row(t, a, "select cast(bits as unsigned) from rev_masks", "2")
		})
		t.Run("disjoint", func(t *testing.T) {
			routineR2Exec(t, a, "call pa(1,@s)")
			routineR2Exec(t, a, "prepare bad_mask from 'insert into other_masks values (?)'")
			defer routineR2Exec(t, a, "deallocate prepare bad_mask")
			routineR2Reject(t, a, "execute bad_mask using @s", "not in set")
			routineR2Row(t, a, "select count(*) from other_masks", "0")
		})
		for _, tc := range []struct{ name, change, want string }{
			{"reordered", "call pb(@s)", "a"}, {"number", "set @s=99", "99"}, {"string", "set @s='hello'", "hello"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				routineR2Exec(t, a, "call pa(2,@s)")
				routineR2Exec(t, a, "prepare direct_mask from 'select @s'")
				defer routineR2Exec(t, a, "deallocate prepare direct_mask")
				routineR2Row(t, a, "execute direct_mask", "a")
				routineR2Exec(t, a, tc.change)
				routineR2Row(t, a, "execute direct_mask", tc.want)
				if tc.name == "number" {
					routineR2Exec(t, a, "set @s='hello'")
					routineR2Row(t, a, "execute direct_mask", "hello")
				}
				routineR2Exec(t, a, "call pa(1,@s)")
				routineR2Row(t, a, "execute direct_mask", "")
			})
		}
		t.Run("procedure_prepare", func(t *testing.T) {
			routineR2Exec(t, a, "call pa(2,@s)")
			routineR2Exec(t, a, "create procedure prep_mask() begin prepare inner_mask from 'select @s'; end")
			routineR2Exec(t, a, "call prep_mask()")
			defer routineR2Exec(t, a, "deallocate prepare inner_mask")
			routineR2Row(t, a, "execute inner_mask", "a")
			routineR2Exec(t, a, "set @s=99")
			routineR2Row(t, a, "execute inner_mask", "99")
		})
		t.Run("undefined", func(t *testing.T) {
			routineR2Exec(t, b, "prepare direct_mask from 'select @s'")
			defer routineR2Exec(t, b, "deallocate prepare direct_mask")
			routineR2Row(t, b, "execute direct_mask", "NULL")
			routineR2Exec(t, b, "call pa(3,@s)")
			routineR2Row(t, b, "execute direct_mask", "a")
		})
	})
}
