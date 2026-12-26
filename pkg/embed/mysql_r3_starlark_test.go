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

func TestMySQLRoutineR3StarlarkParent(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		routineR2Exec(t, a, "CREATE PROCEDURE p_child(OUT v INT) BEGIN SET v=9; END")
		t.Run("existing", func(t *testing.T) {
			routineR2Exec(t, a, "SET @sink=5")
			routineR2Exec(t, a, `CREATE PROCEDURE p_star(OUT seen INT) LANGUAGE 'starlark'
'r, err = mo.sql("call p_child(@sink)")
out_seen, err2 = mo.getvar("sink")'`)
			routineR2Exec(t, a, "CALL p_star(@seen)")
			routineR2Row(t, a, "SELECT @seen,@sink", "9", "9")
			routineR2Row(t, b, "SELECT @seen,@sink", "NULL", "NULL")
		})
		t.Run("undefined_and_override", func(t *testing.T) {
			routineR2Exec(t, a, "CREATE PROCEDURE p_bump(INOUT v INT) BEGIN SET v=v+1; END")
			routineR2Exec(t, a, `CREATE PROCEDURE p_fresh(OUT observed INT, OUT latest INT) LANGUAGE 'starlark'
'r, err = mo.sql("call p_child(@fresh)")
if err != None: fail(err)
r, err = mo.sql("call p_bump(@fresh)")
if err != None: fail(err)
out_observed, err = mo.getvar("FRESH")
if err != None: fail(err)
mo.setvar("fresh", out_observed + 1)
out_latest, err = mo.getvar("fresh")'`)
			routineR2Exec(t, a, "CALL p_fresh(@observed,@latest)")
			routineR2Row(t, a, "SELECT @observed,@latest,@fresh", "10", "11", "11")
			routineR2Row(t, b, "SELECT @fresh", "NULL")
		})
		t.Run("rollback", func(t *testing.T) {
			routineR2Exec(t, a, "CREATE TABLE rt_log(k INT)")
			routineR2Exec(t, a, "SET @preserved=5")
			routineR2Exec(t, a, `CREATE PROCEDURE p_fail(OUT bad INT) LANGUAGE 'starlark'
'r, err = mo.sql("insert into rt_log values (1)")
if err != None: fail(err)
r, err = mo.sql("call p_child(@preserved)")
if err != None: fail(err)
mo.setvar("explicit_write", 17)
out_bad = {}'`)
			routineR2Reject(t, a, "CALL p_fail(@bad)", "not a supported starlark type")
			routineR2Row(t, a, "SELECT @preserved,@bad,@explicit_write", "5", "NULL", "17")
			routineR2Row(t, b, "SELECT COUNT(*) FROM rt_log", "0")
		})
	})
}
