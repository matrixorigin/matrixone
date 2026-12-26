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

func TestMySQLRoutineR4BuiltinNames(t *testing.T) {
	withRoutineR2(t, func(a, _ *sql.Conn) {
		var db string
		require.NoError(t, a.QueryRowContext(t.Context(), "select database()").Scan(&db))
		routineR2Exec(t, a, "create function `nextval`(x int) returns int return x+1")
		routineR2Exec(t, a, "create function `json_merge`(x int) returns int return x+1")
		routineR2Exec(t, a, "create table r4(a int)")
		routineR2Exec(t, a, "insert into r4 values (5),(5)")
		for _, name := range []string{"`nextval`", db + ".nextval"} {
			t.Run("set_"+name, func(t *testing.T) {
				routineR2Exec(t, a, "set @n="+name+"(5)")
				routineR2Row(t, a, "select @n", "6")
				// A NULL result is rebound to recover its logical SET type.
				routineR2Exec(t, a, "set @n="+name+"(null)")
				routineR2Row(t, a, "select @n", "NULL")
			})
		}
		t.Run("procedure", func(t *testing.T) {
			routineR2Exec(t, a, "create procedure r4_set(out n int) begin set n=`nextval`(5); end")
			routineR2Exec(t, a, "call r4_set(@result)")
			routineR2Row(t, a, "select @result", "6")
		})
		t.Run("call", func(t *testing.T) {
			routineR2Exec(t, a, "create procedure r4_arg(in n int) begin select n; end")
			routineR2Row(t, a, "call r4_arg("+db+".nextval(5))", "6")
		})
		for _, call := range []string{"`json_merge`(a)", db + ".json_merge(a)"} {
			t.Run(call, func(t *testing.T) {
				routineR2Row(t, a, "select "+call+", count(*) from r4 group by "+call+" order by "+call, "6", "2")
				require.Empty(t, readShowWarnings(t, t.Context(), a))
			})
		}
		t.Run("builtins", func(t *testing.T) {
			routineR2Exec(t, a, "create procedure r4_builtin(out n int) begin set n=nextval('seq'); end")
			routineR2Reject(t, a, "call r4_builtin(@x)", "not allowed in the set expression")
			routineR2Exec(t, a, "select json_merge('[1]','[2]')")
			require.Len(t, readShowWarnings(t, t.Context(), a), 1)
		})
	})
}
