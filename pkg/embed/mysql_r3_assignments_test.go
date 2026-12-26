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

func TestMySQLRoutineR3AssignmentWire(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		t.Run("unused_cast", func(t *testing.T) {
			routineR2Reject(t, a, "create function f_bad(x varchar(32)) returns int begin declare j json; set j=x; return 7; end", "unused assignment")
		})
		t.Run("live_cast", func(t *testing.T) {
			routineR2Exec(t, a, "create function f_read(x varchar(32)) returns json begin declare j json; set j=x; return j; end")
			routineR2Row(t, b, "select f_read('42'), f_read(null)", "42", "NULL")
			routineR2Reject(t, b, "select f_read('not-json')", "json")
			routineR2Exec(t, a, "create function f_guard(x varchar(32)) returns json begin declare j json; if x='skip' then return null; end if; set j=x; return j; end")
			routineR2Row(t, b, "select f_guard('skip')", "NULL")
		})
		routineR2Exec(t, a, "create table rt_dep(id int)")
		t.Run("unused_query", func(t *testing.T) {
			routineR2Reject(t, a, "create function f_dep() returns int begin declare n int; select count(*) into n from rt_dep; return 7; end", "unused assignment")
		})
		t.Run("live_query", func(t *testing.T) {
			routineR2Exec(t, a, "create function f_read_dep() returns int begin declare n int; select count(*) into n from rt_dep; return n; end")
			routineR2Exec(t, b, "prepare ps_dep from 'select f_read_dep()'")
			routineR2Row(t, b, "execute ps_dep", "0")
			routineR2Exec(t, a, "drop table rt_dep")
			routineR2Reject(t, b, "execute ps_dep", "rt_dep")
		})
		t.Run("legacy_marker", func(t *testing.T) {
			for _, expr := range []string{"$1", "cast($1 as double)"} {
				routineR2Exec(t, a, "create or replace function legacy_mark(x double) returns double language sql as '/*mo_scalar_routine_v1*/ "+expr+"'")
				routineR2Row(t, b, "select legacy_mark(rand()) is not null", "1")
			}
		})
	})
}
