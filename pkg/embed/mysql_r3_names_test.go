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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMySQLRoutineR3StoredNamesWire(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		var db string
		require.NoError(t, a.QueryRowContext(t.Context(), "select database()").Scan(&db))
		routineR2Exec(t, a, "create table ai(id int not null auto_increment primary key, v int)")
		routineR2Exec(t, a, "create function `isnull`(x int) returns bool language sql as '$1 is null'")
		routineR2Exec(t, a, "create function `name_const`(s varchar(20), x int) returns int return x+1")
		routineR2Exec(t, a, "set session sql_auto_is_null=1")
		routineR2Exec(t, a, "insert into ai(v) values(3)")
		for _, predicate := range []string{"`isnull`(id)", db + ".isnull(id)", "`isnull`(id) and v=3", "isnull(id)"} {
			t.Run(predicate, func(t *testing.T) {
				var id int
				err := a.QueryRowContext(t.Context(), "select id from ai where "+predicate).Scan(&id)
				if predicate == "isnull(id)" {
					require.NoError(t, err)
					require.Positive(t, id)
				} else {
					require.ErrorIs(t, err, sql.ErrNoRows)
				}
			})
		}
		for _, call := range []string{"`name_const`", db + ".name_const"} {
			q := "select " + call + "('bogus',7), " + call + "('bogus',7) as chosen, name_const('builtin',7)"
			routineR2Exec(t, a, "prepare q from '"+strings.ReplaceAll(q, "'", "''")+"'")
			for _, query := range []string{q, "execute q"} {
				t.Run(call+"_"+query, func(t *testing.T) {
					rows, err := a.QueryContext(t.Context(), query)
					require.NoError(t, err)
					defer rows.Close()
					cols, err := rows.Columns()
					require.NoError(t, err)
					require.Len(t, cols, 3)
					require.Contains(t, cols[0], "name_const")
					require.Equal(t, []string{"chosen", "builtin"}, cols[1:])
					require.True(t, rows.Next())
					var x, y, z int
					require.NoError(t, rows.Scan(&x, &y, &z))
					require.Equal(t, []int{8, 8, 7}, []int{x, y, z})
					require.False(t, rows.Next())
					require.NoError(t, rows.Err())
				})
			}
			routineR2Exec(t, a, "deallocate prepare q")
		}
	})
}

func TestMySQLRoutineR3StoredValues(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		routineR2Exec(t, a, "create table r3_dup(id int primary key, v int)")
		routineR2Exec(t, a, "insert into r3_dup values (1,2)")
		routineR2Exec(t, a, "create function `values`(x int) returns int return x+10")
		routineR2Exec(t, b, "insert into r3_dup values (1,7) on duplicate key update v=`values`(v)")
		routineR2Row(t, b, "select v from r3_dup", "12")
		routineR2Exec(t, b, "insert into r3_dup values (1,7) on duplicate key update v=values(v)")
		routineR2Row(t, b, "select v from r3_dup", "7")
	})
}
