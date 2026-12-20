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

package dml

import (
	"context"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestSelectIntoUserVariablesExecution(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		db, _ := openBranchTestDatabase(t, cluster)
		db.SetMaxOpenConns(1) // SELECT INTO, user variables and warnings share a session.

		execSQLDB(t, ctx, db, "create table select_into_src(id int primary key, payload varbinary(8))")
		execSQLDB(t, ctx, db, "insert into select_into_src values (7,x'00ff'),(8,x'41')")

		checkVariables := func(t *testing.T) {
			t.Helper()
			var id int
			var payload string
			require.NoError(t, db.QueryRowContext(ctx, "select @ci_id, hex(@ci_payload)").Scan(&id, &payload))
			require.Equal(t, 7, id)
			require.Equal(t, "00FF", payload)
		}

		result, err := db.ExecContext(ctx, "select id, payload into @ci_id, @ci_payload from select_into_src where id=7")
		require.NoError(t, err)
		affected, err := result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 1, affected)
		checkVariables(t)

		t.Run("no rows leaves variables intact", func(t *testing.T) {
			result, err := db.ExecContext(ctx, "select id into @ci_id from select_into_src where id=99")
			require.NoError(t, err)
			affected, err := result.RowsAffected()
			require.NoError(t, err)
			require.Zero(t, affected)
			require.Equal(t, []uint16{1329}, mysqlWarningCodes(t, ctx, db))
			checkVariables(t)
		})

		t.Run("expression result types", func(t *testing.T) {
			execSQLDB(t, ctx, db, "set @ci_char_set = char(65)")
			execSQLDB(t, ctx, db, "select char(65) into @ci_char_into")
			var directCharset, setCharset, intoCharset, setHex, intoHex string
			require.NoError(t, db.QueryRowContext(ctx, "select charset(char(65)), charset(@ci_char_set), charset(@ci_char_into), hex(@ci_char_set), hex(@ci_char_into)").
				Scan(&directCharset, &setCharset, &intoCharset, &setHex, &intoHex))
			require.Equal(t, "binary", directCharset)
			require.Equal(t, directCharset, setCharset)
			require.Equal(t, setCharset, intoCharset)
			require.Equal(t, "41", setHex)
			require.Equal(t, setHex, intoHex)

			execSQLDB(t, ctx, db, "set @ci_decimal_set = cast('9007199254740993.01' as decimal(20,2))")
			execSQLDB(t, ctx, db, "select cast('9007199254740993.01' as decimal(20,2)) into @ci_decimal_into")
			var setSum, intoSum string
			require.NoError(t, db.QueryRowContext(ctx, "select @ci_decimal_set + 0.01, @ci_decimal_into + 0.01").Scan(&setSum, &intoSum))
			require.Equal(t, "9007199254740993.02", setSum)
			require.Equal(t, setSum, intoSum)
		})

		for _, tc := range []struct {
			name, query, state string
			code               uint16
		}{
			{"wrong column count", "select id, payload into @ci_id from select_into_src where id=7", "21000", 1222},
			{"multiple rows", "select id into @ci_id from select_into_src", "42000", 1172},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := db.ExecContext(ctx, tc.query)
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, tc.code, mysqlErr.Number)
				require.Equal(t, tc.state, string(mysqlErr.SQLState[:]))
				checkVariables(t)
			})
		}
		for _, tc := range []struct {
			query string
			want  int
		}{
			{"select sql_calc_found_rows id into @ci_id from select_into_src order by id limit 1", 2},
			{"select id into @ci_id from select_into_src where id=7", 1},
			{"select id into @ci_id from select_into_src where id=0", 0},
		} {
			execSQLDB(t, ctx, db, tc.query)
			var found int
			require.NoError(t, db.QueryRowContext(ctx, "select found_rows()").Scan(&found))
			require.Equal(t, tc.want, found, tc.query)
		}
	})
}
