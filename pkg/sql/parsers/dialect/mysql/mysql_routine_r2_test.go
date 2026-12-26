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

package mysql

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func routineReplay(t *testing.T, sql string, want ...string) {
	t.Helper()
	stmt, err := ParseOne(context.Background(), sql, 1)
	require.NoError(t, err, sql)
	defer stmt.Free()
	formatted := tree.String(stmt, dialect.MYSQL)
	for _, fragment := range want {
		require.Contains(t, formatted, fragment)
	}
	replayed, err := ParseOne(context.Background(), formatted, 1)
	require.NoError(t, err, formatted)
	defer replayed.Free()
	require.Equal(t, formatted, tree.String(replayed, dialect.MYSQL))
}

func TestMySQLRoutineR2AssignmentScope(t *testing.T) {
	for _, target := range []string{
		"autocommit", "session autocommit", "local autocommit", "global autocommit", "persist autocommit",
		"@autocommit", "@@autocommit", "@@session.autocommit", "@@local.autocommit", "@@global.autocommit",
		"transaction_read_only", "@@transaction_read_only", "session transaction_read_only",
	} {
		t.Run(target, func(t *testing.T) {
			set := "set " + target + " = 0"
			routineReplay(t, "create function f(autocommit int, transaction_read_only int) returns int begin "+set+"; return autocommit; end", set+";")
		})
	}
}

func TestMySQLRoutineR2CallNames(t *testing.T) {
	for _, name := range []string{
		"reads", "deterministic", "modifies", "return", "`select`", "`one``two`",
		"db.f", "db.abs", "db.trim", "db.reads", "db.`select`", "`d'b`.`f'1`",
	} {
		t.Run(name, func(t *testing.T) {
			routineReplay(t, "create function "+name+"(x int) returns int return x", "function "+name+" (")
			routineReplay(t, "select "+name+"(1)", name+"(1)")
			routineReplay(t, "prepare q from select "+name+"(?)", name+"(?)")
			routineReplay(t, "drop function "+name, "drop function "+name)
		})
	}
}

func TestMySQLRoutineR2ReservedIdentifiers(t *testing.T) {
	routineReplay(t, "create function f_q(`select` int) returns int return `select`", "`select` int", "return `select`")
	routineReplay(t, "create function f() returns int begin declare `from` int; set `from` = 1; return `from`; end", "declare `from` int", "set `from` = 1", "return `from`")
	routineReplay(t, "create procedure `select`(out `where` int) begin select 1 into `where`; end", "procedure `select` (out `where` int)")
	routineReplay(t, "call `select`(@x)", "call `select`(")
	routineReplay(t, "drop procedure `select`", "drop procedure `select`")
}

func TestMySQLRoutineR2DefinerModes(t *testing.T) {
	for _, ddl := range []string{"function f() returns int return 1", "procedure p() begin select 1; end"} {
		t.Run(ddl, func(t *testing.T) {
			const mode = "NO_BACKSLASH_ESCAPES"
			stmt, err := ParseOneWithSQLMode(context.Background(), `create definer = 'a\'@'%' `+ddl, 1, mode)
			require.NoError(t, err)
			defer stmt.Free()
			formatted := tree.String(stmt, dialect.MYSQL)
			require.Contains(t, formatted, `definer = 'a\\'@'%'`)
			replayed, err := ParseOne(context.Background(), formatted, 1)
			require.NoError(t, err, formatted)
			defer replayed.Free()
			back := tree.StringWithOpts(replayed, dialect.MYSQL, tree.WithNoBackslashEscape())
			require.Contains(t, back, `definer = 'a\'@'%'`)
			again, err := ParseOneWithSQLMode(context.Background(), back, 1, mode)
			require.NoError(t, err, back)
			defer again.Free()
			require.Equal(t, formatted, tree.String(again, dialect.MYSQL))
		})
	}
}

func TestMySQLRoutineR2LanguageString(t *testing.T) {
	for _, lang := range []string{"'my lang'", "'my''lang'", "'SQL'", "'select'"} {
		t.Run(lang, func(t *testing.T) {
			routineReplay(t, "create function f() returns int language "+lang+" as 'x'", "language "+lang+" as 'x'")
		})
	}
}

func TestMySQLRoutineR2IntoOutfile(t *testing.T) {
	stmt, err := ParseOne(context.Background(), "select x from t into /* export */ outfile 'routines.csv'", 1)
	require.NoError(t, err)
	defer stmt.Free()
	sel := stmt.(*tree.Select)
	require.NotNil(t, sel.Ep)
	require.True(t, sel.Ep.Outfile)
	require.Equal(t, "routines.csv", sel.Ep.FilePath)
	clause := sel.Select.(*tree.SelectClause)
	require.Empty(t, clause.IntoLocals)
	require.Empty(t, clause.IntoVars)
}
