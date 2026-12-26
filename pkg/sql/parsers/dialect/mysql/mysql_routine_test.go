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

func TestMySQLRoutineRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		fragments []string
	}{
		{"procedure", "create definer='owner'@'%' procedure if not exists db.p(x int, out n int, inout y int) reads sql data comment 'it''s p' language sql not deterministic sql security invoker begin select count(*) into n from t where id >= x; select y; end",
			[]string{"definer = 'owner'@'%' procedure if not exists db.p", "in x int, out n int, inout y int", "language sql", "not deterministic", "reads sql data", "sql security invoker", "comment 'it''s p'", "begin select count(*) into n from t where id >= x; select y; end"}},
		{"as_block", "create or replace procedure p() modifies sql data as begin select 'a;b'; end", []string{"or replace procedure p", "modifies sql data", "begin select 'a;b'; end"}},
		{"legacy_procedure", "create procedure p() language 'sql' 'begin select ''a''; end'", []string{"language 'sql' 'begin select ''a''; end'"}},
		{"function", "create definer=current_user() function if not exists db.f(x int, y int) returns int deterministic no sql begin return x + y; end",
			[]string{"definer = current_user function if not exists db.f", "returns int deterministic no sql", "begin return x + y; end"}},
		{"locals", "create function f(x int) returns int language sql contains sql sql security definer begin declare a,b int; select x, 2 into a,b; if a is null then return 0; elseif b = 0 then return 1; end if; set b = a + b; return b; end",
			[]string{"language sql contains sql sql security definer", "declare a, b int", "into a, b", "return 0;", "return 1;", "set b = a + b;", "return b; end"}},
		{"quoted", "create function f(x varchar(8)) returns int begin declare `a b` int; set `a b` = x regexp 'a'; return `a b`; end", []string{"declare `a b`", "set `a b`", "return `a b`"}},
		{"direct", "create or replace definer=user1@localhost function f() returns varchar(8) comment '' return 'a;''b'",
			[]string{"or replace definer = 'user1'@'localhost' function f", "comment '' return 'a;''b'"}},
		{"legacy_function", "create function f(x int) returns int language sql as '$1 + 1'", []string{"language sql as '$1 + 1'"}},
		{"legacy_python", "create function f() returns int language python import 'abc.py' handler 'abc.f'", []string{"language python import 'abc.py' handler 'abc.f'"}},
		{"drop", "drop function if exists db.f", []string{"drop function if exists db.f"}},
		{"drop_signature", "drop function db.f()", []string{"drop function db.f ()"}},
		{"into_locals", "begin select count(*) into n from t where id >= 2; end", []string{"into n from t"}},
		{"into_user", "select x into @v from t", []string{"into @v from t"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := ParseOne(context.Background(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			sql := tree.String(stmt, dialect.MYSQL)
			for _, fragment := range tc.fragments {
				require.Contains(t, sql, fragment)
			}
			if tc.name == "drop" {
				require.Equal(t, tc.sql, sql)
			}
			again, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err, sql)
			defer again.Free()
			require.Equal(t, sql, tree.String(again, dialect.MYSQL))
		})
	}
}

func TestMySQLRoutineBoundaries(t *testing.T) {
	const block = "BEGIN\n  /* ; */ SELECT 'x;y' INTO n;\n  IF n IS NULL THEN SET n = 'a'; END IF;\nEND"
	const create = "CREATE PROCEDURE p(OUT n VARCHAR(8)) " + block + ";"
	var parser MySQLParser
	stmt, end, err := parser.ParseFirstWithSQLMode(context.Background(), create+" SELECT 2;", 1, "")
	require.NoError(t, err)
	defer stmt.Free()
	require.Equal(t, len(create), end)
	require.Equal(t, block, stmt.(*tree.CreateProcedure).Body)
}

func TestMySQLRoutineKeywords(t *testing.T) {
	for _, word := range []string{"deterministic", "contains", "reads", "modifies", "return"} {
		for _, sql := range []string{
			"create role " + word,
			"create table " + word + " (" + word + " int)",
			"select " + word + " from " + word,
		} {
			stmt, err := ParseOne(context.Background(), sql, 1)
			require.NoError(t, err, sql)
			stmt.Free()
		}
	}
}

func TestMySQLRoutineRejectMalformed(t *testing.T) {
	var parser MySQLParser
	for _, sql := range []string{
		"create or replace procedure if not exists p() begin select 1; end",
		"create or replace function if not exists f() returns int return 42",
		"create function f() returns int begin return ; end",
		"create procedure p() begin return 42; end",
		"create procedure p() reads sql begin select 1; end",
		"create function f() returns int language python return 42",
		"create procedure p() language python begin select 1; end",
		"create function f() returns int invalid sql return 42",
		"create function f() returns int as 'x'",
		"create function f() returns int language python as 'x'",
		"create function f() returns int language 'PYTHON' as 'x'",
		"create task t as begin select 1 into n; end",
		"select 1 into local_name",
		"return 42",
	} {
		_, err := parser.Parse(context.Background(), sql, 1)
		require.Error(t, err, sql)
	}
}
