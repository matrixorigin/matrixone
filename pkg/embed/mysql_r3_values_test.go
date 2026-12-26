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

func TestMySQLRoutineR3Values(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		exec := func(q string) {
			t.Helper()
			routineR2Exec(t, a, q)
		}
		exec("SET NAMES utf8mb4")
		t.Run("typed_outputs", func(t *testing.T) {
			routineR2Exec(t, a, "CREATE TABLE bytes_t(b VARBINARY(8), d DECIMAL(50,2))")
			routineR2Exec(t, a, "INSERT INTO bytes_t VALUES(X'410042',1.25)")
			routineR2Exec(t, a, `CREATE PROCEDURE p_bytes(OUT o VARBINARY(8), OUT n DECIMAL(50,2))
				BEGIN SELECT b,d INTO o,n FROM bytes_t; END`)
			routineR2Exec(t, a, "CALL p_bytes(@v,@n)")
			routineR2Row(t, a, "SELECT HEX(@v),CHARSET(@v),@v,@n", "410042", "binary", "A\x00B", "1.25")
			routineR2Exec(t, a, "PREPARE ps FROM 'SELECT ?,?'")
			routineR2Row(t, a, "EXECUTE ps USING @v,@n", "A\x00B", "1.25")
			routineR2Exec(t, a, "DEALLOCATE PREPARE ps")
			routineR2Row(t, b, "SELECT @v,@n", "NULL", "NULL")
		})
		exec("CREATE TABLE t_set(s SET('a','b','c'))")
		exec("INSERT INTO t_set VALUES ('a,c')")
		t.Run("set_out", func(t *testing.T) {
			routineR2Exec(t, a, "CREATE PROCEDURE p_set_out(OUT o SET('a','b','c')) BEGIN SELECT s INTO o FROM t_set; END")
			routineR2Exec(t, b, "CALL p_set_out(@o)")
			routineR2Row(t, b, "SELECT @o", "a,c")
		})
		t.Run("set_local", func(t *testing.T) {
			routineR2Exec(t, a, "CREATE PROCEDURE p_set_local() BEGIN DECLARE v SET('a','b','c'); SELECT s INTO v FROM t_set; SELECT v; END")
			routineR2Row(t, b, "CALL p_set_local()", "a,c")
		})
		t.Run("set_inout", func(t *testing.T) {
			routineR2Exec(t, a, `CREATE PROCEDURE p_set_use(INOUT v SET('c','b','a'))
				BEGIN DECLARE v2 SET('a','b','c') DEFAULT v; SET v=v2; SELECT v2,v; END`)
			routineR2Exec(t, b, "SET @s='a,c'")
			routineR2Row(t, b, "CALL p_set_use(@s)", "a,c", "c,a")
			routineR2Row(t, b, "SELECT @s", "c,a")
		})
		t.Run("set_names", func(t *testing.T) {
			routineR2Exec(t, a, "SET @names='old'")
			routineR2Exec(t, a, "CREATE PROCEDURE p_names() BEGIN SET NAMES utf8mb4; END")
			routineR2Reject(t, a, "CALL p_names()", "system variables")
			routineR2Row(t, a, "SELECT @names", "old")
			routineR2Exec(t, a, "CREATE PROCEDURE p_at_names() BEGIN SET @names='explicit'; END")
			routineR2Exec(t, a, "CALL p_at_names()")
			routineR2Row(t, a, "SELECT @names", "explicit")
		})
	})
}
