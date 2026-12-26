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
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestMySQLRoutineR2IntoWire(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		routineR2Exec(t, a, "CREATE TABLE rt_values (d DATETIME(6), tm TIME(6), amount DECIMAL(39,2), j JSON, uid UUID, yr YEAR, shade ENUM('red','blue'))")
		const id = "45102fa8-f645-11ee-8c55-0242ac120002"
		routineR2Exec(t, a, "INSERT INTO rt_values VALUES ('2026-01-02 03:04:05.123456','01:02:03.654321',1.25,'42','"+id+"',2026,'blue')")
		t.Run("time_scale", func(t *testing.T) {
			routineR2Exec(t, a, "CREATE PROCEDURE p_fsp(OUT o_dt DATETIME(6),OUT o_tm TIME(6)) BEGIN SELECT d,tm INTO o_dt,o_tm FROM rt_values; SELECT o_dt,o_tm; END")
			want := []string{"2026-01-02 03:04:05.123456", "01:02:03.654321"}
			routineR2Row(t, b, "CALL p_fsp(@dt,@tm)", want...)
			routineR2Row(t, b, "SELECT @dt,@tm", want...)
		})
		t.Run("wide_decimal", func(t *testing.T) {
			routineR2Exec(t, a, "CREATE PROCEDURE p_wide(OUT n DECIMAL(39,2)) BEGIN SELECT amount INTO n FROM rt_values; END")
			routineR2Exec(t, b, "CALL p_wide(@n)")
			routineR2Row(t, b, "SELECT @n", "1.25")
		})
		t.Run("json", func(t *testing.T) {
			routineR2Exec(t, a, "CREATE PROCEDURE p_json(OUT doc JSON) BEGIN SELECT j INTO doc FROM rt_values; END")
			routineR2Exec(t, b, "CALL p_json(@doc)")
			routineR2Row(t, b, "SELECT @doc", "42")
		})
		t.Run("uuid_year_enum", func(t *testing.T) {
			routineR2Exec(t, a, "CREATE PROCEDURE p_types(OUT u UUID,OUT y YEAR,OUT e ENUM('red','blue')) BEGIN SELECT uid,yr,shade INTO u,y,e FROM rt_values; END")
			routineR2Exec(t, b, "CALL p_types(@uid,@yr,@shade)")
			routineR2Row(t, b, "SELECT @uid,@yr,@shade", id, "2026", "blue")
		})
		t.Run("enum_local", func(t *testing.T) {
			routineR2Exec(t, a, `CREATE PROCEDURE p_enum_local(OUT v VARCHAR(8))
				BEGIN
					DECLARE local_shade ENUM('blue','red');
					SELECT shade INTO local_shade FROM rt_values;
					SET v=local_shade;
					SELECT local_shade;
				END`)
			routineR2Row(t, b, "CALL p_enum_local(@copied)", "blue")
			routineR2Row(t, b, "SELECT @copied", "blue")
		})
		t.Run("width_and_conversion_errors", func(t *testing.T) {
			routineR2Exec(t, a, "CREATE PROCEDURE p_width(OUT n INT) BEGIN SELECT * INTO n FROM rt_values WHERE FALSE; END")
			routineR2Exec(t, b, "SET @x=7, @y='ok'")
			_, err := b.ExecContext(t.Context(), "CALL p_width(@x)")
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.Equal(t, uint16(1222), mysqlErr.Number)
			routineR2Exec(t, a, "CREATE PROCEDURE p_narrow(OUT n INT, OUT s VARCHAR(2)) BEGIN SELECT 3,'too wide' INTO n,s; END")
			_, err = b.ExecContext(t.Context(), "CALL p_narrow(@x,@y)")
			require.Error(t, err)
			routineR2Row(t, b, "SELECT @x,@y", "7", "ok")
		})
		// Deliberately call from a different connection with the opposite SQL mode.
		for i, mode := range []string{"", "ANSI_QUOTES", "NO_BACKSLASH_ESCAPES", "ANSI_QUOTES,NO_BACKSLASH_ESCAPES"} {
			t.Run(fmt.Sprintf("mode_%d", i), func(t *testing.T) {
				opposite := []string{"ANSI_QUOTES,NO_BACKSLASH_ESCAPES", "NO_BACKSLASH_ESCAPES", "ANSI_QUOTES", ""}
				routineR2Exec(t, a, "SET sql_mode='"+mode+"'")
				routineR2Exec(t, b, "SET sql_mode='"+opposite[i]+"'")
				path := "a\\\\b"
				if strings.Contains(mode, "NO_BACKSLASH_ESCAPES") {
					path = "a\\b"
				}
				// Exercise byte preservation independently of comparison operators.
				bytesName := fmt.Sprintf("p_bytes_%d", i)
				t.Run("bytes", func(t *testing.T) {
					routineR2Exec(t, a, fmt.Sprintf("CREATE PROCEDURE %s(OUT v VARCHAR(32)) BEGIN SELECT '%s' INTO v; END", bytesName, path))
					routineR2Exec(t, b, "CALL "+bytesName+"(@bytes_out)")
					routineR2Row(t, b, "SELECT HEX(@bytes_out)", "615C62")
				})
				name := fmt.Sprintf("p_path_%d", i)
				routineR2Exec(t, a, fmt.Sprintf("CREATE PROCEDURE %s(OUT v VARCHAR(32),OUT ok_flag INT) BEGIN "+
					"SELECT '%s', 'abc' REGEXP '^a' INTO v,ok_flag FROM rt_values WHERE 'abc' NOT REGEXP 'x' ORDER BY d; "+
					"IF 'abc' REGEXP '^a' THEN SELECT HEX(v),HEX(_binary '%s'); END IF; END", name, path, path))
				routineR2Row(t, b, "CALL "+name+"(@path,@flag)", "615C62", "615C62")
				routineR2Row(t, b, "SELECT HEX(@path),@flag", "615C62", "1")
			})
		}
	})
}
