// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestRewriteInitSQL(t *testing.T) {
	r := InitSQLRename{DbName: "db", OldTable: "t", NewTable: "t new",
		Columns: map[string]string{"id": "pk2", "v": "v`2", "inc": "inc2"}}
	for _, tc := range []struct{ name, in, want string }{
		{"reindex", "ALTER TABLE `db`.`t` ALTER REINDEX `idx` ivfflat FORCE_SYNC",
			"ALTER TABLE `db`.`t new` ALTER REINDEX `idx` ivfflat FORCE_SYNC"},
		{"no names", "SELECT 1", "SELECT 1"},
		{"other database", "ALTER TABLE `db2`.`t` ALTER REINDEX `idx` ivfflat FORCE_SYNC",
			"ALTER TABLE `db2`.`t` ALTER REINDEX `idx` ivfflat FORCE_SYNC"},
		{"hidden tables", "INSERT INTO `db`.`__mo_c` (`v`) SELECT (SELECT CAST(`val` AS BIGINT) FROM `db`.`__mo_m` WHERE `key` = 'version'), 1, NULL;",
			"INSERT INTO `db`.`__mo_c` (`v`) SELECT (SELECT CAST(`val` AS BIGINT) FROM `db`.`__mo_m` WHERE `key` = 'version'), 1, NULL;"},
		{"alias columns", "SELECT f.* from `db`.`t` AS `src` CROSS APPLY cagra_create('{}', '{}', `src`.`id`, `src`.`v`, `src`.`inc`, `src`.`other`) AS f",
			"SELECT f.* from `db`.`t new` AS `src` CROSS APPLY cagra_create('{}', '{}', `src`.`pk2`, `src`.`v``2`, `src`.`inc2`, `src`.`other`) AS f"},
		{"unquoted alias without AS", "select s.v from db.t s", "select s.`v``2` from db.`t new` s"},
		{"table qualifier", "select db.t.v, t.id, t.other from db.t", "select db.`t new`.`v``2`, `t new`.`pk2`, `t new`.other from db.`t new`"},
		{"other qualifier", "select x.v from db.u as x", "select x.v from db.u as x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := RewriteInitSQL(tc.in, r, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			_, err = mysql.Parse(context.Background(), got, 1)
			require.NoError(t, err)
		})
	}
}

func TestRewriteInitSQLLiterals(t *testing.T) {
	r := InitSQLRename{DbName: "db", OldTable: "t", NewTable: "t"}
	var seen []string
	literal := func(fn string, arg int, value string) (string, error) {
		seen = append(seen, fn+":"+string(rune('0'+arg))+":"+value)
		if fn == "build" && arg == 1 {
			return strings.ReplaceAll(value, "old", "it's \\new"), nil
		}
		return value, nil
	}
	in := "SELECT * FROM build('a', 'old', lower('x'), 'old') AS f WHERE c = 'old'"
	got, err := RewriteInitSQL(in, r, literal)
	require.NoError(t, err)
	require.Equal(t, "SELECT * FROM build('a', 'it''s \\\\new', lower('x'), 'old') AS f WHERE c = 'old'", got)
	require.Equal(t, []string{"build:0:a", "build:1:old", "lower:0:x", "build:3:old"}, seen)

	stmts, err := mysql.Parse(context.Background(), got, 1)
	require.NoError(t, err)
	require.Len(t, stmts, 1)

	failure := moerr.NewInternalErrorNoCtx("bad literal")
	_, err = RenameInitSQL([]string{in}, r, func(string, int, string) (string, error) { return "", failure })
	require.ErrorIs(t, err, failure)

	got, err = RewriteInitSQL("/* db.t */ SELECT x -- db.t\n FROM db.t", InitSQLRename{DbName: "db", OldTable: "t", NewTable: "u"}, nil)
	require.NoError(t, err)
	require.Equal(t, "/* db.t */ SELECT x -- db.t\n FROM db.`u`", got)
}

func TestInitSQLRenameColumn(t *testing.T) {
	r := InitSQLRename{Columns: map[string]string{"Vec": "v2"}}
	to, ok := r.Column("vec")
	require.True(t, ok)
	require.Equal(t, "v2", to)
	_, ok = r.Column("other")
	require.False(t, ok)
}
