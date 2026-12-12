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
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestSQLBindingRegressions(t *testing.T) {
	value := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(t *testing.T, stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		rows := func(t *testing.T, stmt string, want ...[]sql.NullString) {
			t.Helper()
			got, err := conn.QueryContext(ctx, stmt)
			require.NoError(t, err, stmt)
			defer got.Close()
			cols, err := got.Columns()
			require.NoError(t, err)
			for _, expected := range want {
				require.True(t, got.Next(), stmt)
				actual := make([]sql.NullString, len(cols))
				dest := make([]any, len(cols))
				for i := range actual {
					dest[i] = &actual[i]
				}
				require.NoError(t, got.Scan(dest...))
				require.Equal(t, expected, actual, stmt)
			}
			require.False(t, got.Next(), stmt)
			require.NoError(t, got.Err(), stmt)
		}
		reject := func(t *testing.T, stmt, message string, code uint16) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.ErrorContains(t, err, message, stmt)
			if code != 0 {
				var sqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &sqlErr)
				require.Equal(t, code, sqlErr.Number, stmt)
			}
		}

		exec(t, "create database issue_34404_34406")
		defer exec(t, "drop database issue_34404_34406")
		exec(t, "use issue_34404_34406")

		t.Run("returning_target_scope", func(t *testing.T) {
			exec(t, "create table mutations(id int primary key, v int)")
			exec(t, "insert into mutations values (1,7),(2,8)")
			for _, tc := range []struct {
				stmt, message string
				code          uint16
			}{
				{"update mutations as x set v=11 where x.id=1 returning mutations.id", "non-target source in RETURNING expression", 20105},
				{"update mutations as x set v=11 where x.id=1 returning mutations.*", "missing FROM-clause entry for table 'mutations'", 20301},
				{"delete from mutations as x where x.id=1 returning mutations.id + 1", "non-target source in RETURNING expression", 20105},
				{"delete from mutations as x where x.id=1 returning mutations.*", "missing FROM-clause entry for table 'mutations'", 20301},
			} {
				reject(t, tc.stmt, tc.message, tc.code)
				rows(t, "select id,v from mutations order by id", []sql.NullString{value("1"), value("7")}, []sql.NullString{value("2"), value("8")})
			}
			rows(t, "update mutations as x set v=11 where x.id=1 returning x.*", []sql.NullString{value("1"), value("11")})
			rows(t, "delete from mutations as x where x.id=1 returning x.id,v", []sql.NullString{value("1"), value("11")})
			rows(t, "update mutations set v=12 returning mutations.id,mutations.v", []sql.NullString{value("2"), value("12")})
			rows(t, "delete from mutations returning mutations.id", []sql.NullString{value("2")})
			rows(t, "select id from mutations")
		})

		t.Run("hash_grouping_set_order", func(t *testing.T) {
			exec(t, "create table rollup_input(b int)")
			exec(t, "insert into rollup_input values (1),(2),(2),(4)")
			exec(t, "set session rollup_algorithm='HASH'")
			ascending := [][]sql.NullString{{value("1")}, {value("2")}, {value("4")}, {{}}}
			for _, grouping := range []string{"b with rollup", "grouping sets ((b),())", "cube(b)"} {
				project := "select b from rollup_input group by " + grouping
				rows(t, project+" order by sum(b),b", ascending...)
				rows(t, project+" order by abs(sum(b)) desc,b", []sql.NullString{{}}, []sql.NullString{value("2")}, []sql.NullString{value("4")}, []sql.NullString{value("1")})
				rows(t, project+" order by count(*) desc,b", []sql.NullString{{}}, []sql.NullString{value("2")}, []sql.NullString{value("1")}, []sql.NullString{value("4")})
			}
			rows(t, "select b,sum(b) as s from rollup_input group by b with rollup order by s,b",
				[]sql.NullString{value("1"), value("1")}, []sql.NullString{value("2"), value("4")}, []sql.NullString{value("4"), value("4")}, []sql.NullString{{}, value("9")})
			exec(t, "set session rollup_algorithm='SORT'")
			rows(t, "select b from rollup_input group by b with rollup order by sum(b),b", ascending...)
		})

		t.Run("regexp_short_string_declaration", func(t *testing.T) {
			for _, storage := range []int{0, 1} {
				table := fmt.Sprintf("strings_%d", storage)
				exec(t, fmt.Sprintf("set session map_short_char_type=%d", storage))
				exec(t, "create table "+table+"(id int primary key, vc varchar(3), ch char(3), txt text)")
				exec(t, "insert into "+table+" values(1,'abc','abc','abc'),(2,null,null,null)")
				suffix := " from " + table + " where id=1"
				for _, col := range []string{"vc", "ch"} {
					cast := "cast(" + col + " as binary)"
					for _, expr := range []string{
						"regexp_like(" + cast + ",'a')", cast + " regexp 'a'", cast + " rlike 'a'",
						"regexp_instr(" + cast + ",'a')", "regexp_substr(" + cast + ",'a')",
						"regexp_replace(" + cast + ",'a','x')",
					} {
						reject(t, "select "+expr+suffix, "Character set 'binary'", 3995)
					}
					reject(t, "prepare p from 'select regexp_like("+cast+",''a'') from "+table+" where id=?'",
						"Character set 'binary'", 3995)
				}
				reject(t, "select regexp_like(cast(vc as binary(3)),'a')"+suffix, "Character set 'binary'", 3995)
				rows(t, "select regexp_like(cast(vc as binary),_binary'a')"+suffix, []sql.NullString{value("1")})
				rows(t, "select regexp_like(cast(txt as binary),'a')"+suffix, []sql.NullString{value("1")})
				rows(t, "select regexp_like(cast(vc as binary),_binary'a') from "+table+" where id=2", []sql.NullString{{}})
			}
		})
	})
}
