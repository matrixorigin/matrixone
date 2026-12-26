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

func TestMySQLRoutineR7PreparedScope(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		const prepare = "prepare inner6 from 'select @s, cast(@s as unsigned)'"
		routineR2Exec(t, a, "create procedure old6(out o set('','a','b')) begin set o=2; end")
		routineR2Exec(t, a, "create procedure new6(out o set('','a')) begin set o=2; end")
		routineR2Exec(t, a, "create procedure prep6() begin "+prepare+"; end")
		routineR2Exec(t, a, "create procedure run6() begin declare s bigint unsigned default 1; execute inner6; end")
		routineR2Exec(t, a, "create procedure other6() begin declare v bigint unsigned default 1; execute inner6; end")
		routineR2Exec(t, a, "create procedure local6() begin declare s bigint unsigned default 1; select s,@s,cast(@s as unsigned); end")

		t.Run("rebind_in_session", func(t *testing.T) {
			routineR2Exec(t, a, "call old6(@s)")
			routineR2Exec(t, a, "call prep6()")
			defer routineR2Exec(t, a, "deallocate prepare inner6")
			routineR2Row(t, a, "call run6()", "a", "2")
			// Change the domain without changing either the label or bitmap.
			routineR2Exec(t, a, "call new6(@s)")
			routineR2Row(t, a, "execute inner6", "a", "2")
			routineR2Row(t, a, "call run6()", "a", "2")
			routineR2Row(t, a, "call other6()", "a", "2")
			routineR2Row(t, a, "select @s, cast(@s as unsigned)", "a", "2")
		})
		t.Run("rebind_in_procedure", func(t *testing.T) {
			routineR2Exec(t, b, "call old6(@s)")
			routineR2Exec(t, b, prepare)
			defer routineR2Exec(t, b, "deallocate prepare inner6")
			routineR2Row(t, b, "call other6()", "a", "2")
			routineR2Exec(t, b, "call new6(@s)")
			routineR2Row(t, b, "call run6()", "a", "2")
			routineR2Row(t, b, "execute inner6", "a", "2")
			routineR2Row(t, b, "call local6()", "1", "a", "2")
			routineR2Row(t, b, "select @s, cast(@s as unsigned)", "a", "2")
		})
	})
}
