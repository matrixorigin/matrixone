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

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestMySQLRoutineR2NestedOutputs(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		exec := func(query string) {
			t.Helper()
			routineR2Exec(t, a, query)
		}
		reject := func(query string, errno uint16) {
			t.Helper()
			_, err := a.ExecContext(t.Context(), query)
			var serverErr *mysql.MySQLError
			require.ErrorAs(t, err, &serverErr, query)
			require.Equal(t, errno, serverErr.Number, "%s: %s", query, serverErr.Message)
		}
		exec("CREATE TABLE rt_many(k INT PRIMARY KEY)")
		exec("INSERT INTO rt_many VALUES (1),(2)")
		exec("SET @sink=5")
		exec("CREATE PROCEDURE p_child(OUT o INT) BEGIN SET o=9; END")
		exec(`CREATE PROCEDURE p_parent()
			BEGIN
				DECLARE n INT;
				CALL p_child(@sink);
				SELECT k INTO n FROM rt_many;
			END`)
		reject("CALL p_parent()", 1172)
		routineR2Row(t, a, "SELECT @sink", "5")

		// The first child defines @fresh, which the next child reads as
		// INOUT. These outputs cross two CALL boundaries but only one commit.
		exec("CREATE PROCEDURE p_bump(INOUT v INT) BEGIN SET v=v+1; END")
		exec(`CREATE PROCEDURE p_middle()
			BEGIN
				CALL p_child(@fresh);
				CALL p_bump(@FRESH);
				CALL p_bump(@sink);
			END`)
		exec(`CREATE PROCEDURE p_outer(p_key INT)
			BEGIN
				CALL p_middle();
				SET @observed=@fresh+@sink, @next_value=@observed+1;
				INSERT INTO rt_many VALUES (p_key);
				SELECT @fresh, @sink;
			END`)
		reject("CALL p_outer(1)", 1062)
		// Explicit SET is a session write and survives the failed CALL.
		routineR2Row(t, a, "SELECT @sink, @fresh, @observed, @next_value", "5", "NULL", "16", "17")
		routineR2Row(t, a, "CALL p_outer(3)", "10", "6")
		routineR2Row(t, a, "SELECT @fresh, @sink", "10", "6")
		routineR2Row(t, b, "SELECT COUNT(*) FROM rt_many", "3")
		routineR2Row(t, b, "SELECT @fresh, @sink", "NULL", "NULL")

		exec("CREATE PROCEDURE p_shadow() BEGIN DECLARE sink INT DEFAULT 1; CALL p_child(@sink); SET @read_sink=@sink; SELECT sink,@sink; END")
		routineR2Row(t, a, "CALL p_shadow()", "1", "9")
		routineR2Row(t, a, "SELECT @read_sink,@sink", "9", "9")

		// Later explicit writes to the same name supersede staged outputs.
		exec(`CREATE PROCEDURE p_override()
			BEGIN
				CALL p_child(@sink);
				SET @SINK=@sink+10;
				CALL p_child(@fresh);
				DO @fresh:=@fresh+20;
			END`)
		exec("CALL p_override()")
		routineR2Row(t, a, "SELECT @sink, @fresh", "19", "29")

		exec("CREATE PROCEDURE p_sql(OUT s VARCHAR(40)) BEGIN SET s='SELECT 42'; END")
		exec(`CREATE PROCEDURE p_prepare()
			BEGIN
				CALL p_sql(@stmt_text);
				PREPARE child_stmt FROM @stmt_text;
				EXECUTE child_stmt;
				DEALLOCATE PREPARE child_stmt;
			END`)
		routineR2Row(t, a, "CALL p_prepare()", "42")
	})
}

func TestMySQLRoutineR2NestedStarlark(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		routineR2Exec(t, a, "CREATE PROCEDURE p_seed(OUT n INT) BEGIN SET n=9; END")
		routineR2Exec(t, a, `CREATE PROCEDURE p_star(INOUT n INT,OUT v INT) LANGUAGE 'starlark'
'out_n = n + 1
out_v = 41
mo.setvar("explicit_write", 17)'`)
		routineR2Exec(t, a, `CREATE PROCEDURE p_mixed(IN fail_case INT)
BEGIN
 CALL p_seed(@sink);
 CALL p_seed(@explicit_write);
 CALL p_star(@sink,@extra);
 IF fail_case=1 THEN
  CASE missing_col WHEN 1 THEN SET @dummy=1; END CASE;
 END IF;
 SELECT @sink,@extra,@explicit_write;
END`)
		routineR2Exec(t, a, "SET @sink=5")
		_, err := a.ExecContext(t.Context(), "CALL p_mixed(1)")
		require.ErrorContains(t, err, "missing_col")
		routineR2Row(t, a, "SELECT @sink,@extra,@explicit_write", "5", "NULL", "17")
		routineR2Row(t, a, "CALL p_mixed(0)", "10", "41", "17")
		routineR2Row(t, a, "SELECT @sink,@extra,@explicit_write", "10", "41", "17")
		routineR2Row(t, b, "SELECT @sink,@extra,@explicit_write", "NULL", "NULL", "NULL")
	})
}
