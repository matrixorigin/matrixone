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

	"github.com/stretchr/testify/require"
)

func TestMySQLRoutineR6LegacyNull(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		var db string
		require.NoError(t, a.QueryRowContext(t.Context(), "select database()").Scan(&db))
		routineR2Exec(t, a, "create table src5(v varchar(32))")
		routineR2Exec(t, a, "insert into src5 values ('not-json')")
		routineR2Exec(t, a, "create function f_nil(x varchar(32)) returns int language sql as 'NULL'")
		routineR2Row(t, b, "select f_nil(v) + 1 from src5", "NULL")
		for _, tc := range []struct{ name, expr string }{
			{"left", db + ".f_nil(x) + (j is null)"},
			{"right", "(j is null) - f_nil(x)"},
			{"nested", "(j is null) * (1 + f_nil(x))"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				name := "f_drop_" + tc.name
				routineR2Exec(t, a, "create function "+name+"(x varchar(32)) returns int begin declare j json; set j=x; return "+tc.expr+"; end")
				routineR2Reject(t, b, "select "+name+"(v) from src5", "untyped null")
			})
		}
		t.Run("rebind", func(t *testing.T) {
			const replace = "create or replace function f_swap(x varchar(32)) returns int language sql as "
			routineR2Exec(t, a, replace+"'1'")
			routineR2Exec(t, a, "create function f_read(x varchar(32)) returns int begin declare n int; select count(*) into n from src5; return f_swap(x)+n; end")
			routineR2Exec(t, b, "prepare p_read from 'select f_read(v) from src5'")
			defer routineR2Exec(t, b, "deallocate prepare p_read")
			routineR2Row(t, b, "execute p_read", "2")
			routineR2Exec(t, a, replace+"'NULL'")
			routineR2Reject(t, b, "execute p_read", "untyped null")
			routineR2Exec(t, a, replace+"'2'")
			routineR2Row(t, b, "execute p_read", "3")
		})
	})
}
