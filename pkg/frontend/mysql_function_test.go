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

package frontend

import (
	"fmt"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestMySQLRoutineFunctionCatalog(t *testing.T) {
	ctrl := gomock.NewController(t)
	bh := &backgroundExecTest{}
	bh.init()
	defer gostub.StubFunc(&NewBackgroundExec, bh).Reset()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ctx := defines.AttachAccountId(t.Context(), 0)
	dbSQL, err := getSqlForCheckDatabaseByAccount(ctx, "db")
	require.NoError(t, err)
	bh.sql2result[dbSQL] = newMrsForCheckDatabase([][]interface{}{{int64(1)}})
	signature := fmt.Sprintf(checkUdfArgs, "f", "db")
	bh.sql2result[signature] = newMrsForCheckUdfArgs(nil)
	create := func(t *testing.T, sql string) error {
		t.Helper()
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		bh.executedSQLs = nil
		return InitFunction(ses, newTestExecCtx(ctx, ctrl), ses.GetTenantInfo(), stmt.(*tree.CreateFunction))
	}
	const prefix = "create function db.f(x int) returns int "
	t.Run("write_expression", func(t *testing.T) {
		require.NoError(t, create(t, prefix+"sql security invoker comment 'a''b' begin declare y int; select x + 1 into y; if y < 1 then set y = 0; elseif x is null then return 8; end if; return y; end"))
		sql := strings.Join(bh.executedSQLs, "\n")
		for _, part := range []string{"insert into mo_catalog.mo_user_defined_function", "case when", "cast($1 as int)", "select ", "as int)", "INVOKER", "a'b", "commit;"} {
			require.Contains(t, sql, part)
		}
	})
	t.Run("literal_and_cast", func(t *testing.T) {
		require.NoError(t, create(t, "create function db.f(x varchar(10)) returns varchar(20) return concat('x $1', X)"))
		require.Contains(t, strings.Join(bh.executedSQLs, "\n"), "cast(concat('x $1', cast($1 as varchar(10))) as varchar(20))")
	})
	for _, tc := range []struct{ name, sql, reason string }{
		{"discarded_select_on_branch", prefix + "sql security invoker comment 'a''b' begin declare y int; select x + 1 into y; if x < 0 then set y = 0; elseif x is null then return 8; end if; return y; end", "unused assignment"},
		{"unnamed", "create function db.f(int) returns int return 1", "require a name"},
		{"duplicates", prefix + "begin declare X int; return X; end", "duplicate"},
		{"unknown_name", prefix + "return caller_column", "undeclared"},
		{"unknown_target", prefix + "begin set unknown_local = 1; return 2; end", "undeclared"},
		{"external_write", prefix + "begin set @v = 1; return x; end", "local routine variable"},
		{"external_read", prefix + "return @external_value", "external variables"},
		{"missing_return", prefix + "begin if x < 0 then return 1; end if; end", "missing RETURN"},
		{"zero_or_many_rows", prefix + "begin declare y int default 7; select id into y from t; return y; end", "single-row"},
		{"result_set", prefix + "begin select 1; return x; end", "single SELECT INTO"},
		{"loop", prefix + "begin while x > 1 do set x = x - 1; end while; return x; end", "scalar SQL function"},
		{"aggregate", prefix + "return sum(x)", "scalar routine expression"},
		{"expansion", prefix + "begin " + strings.Repeat("set x = x + x; ", 20) + "return x; end", "expansion limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorContains(t, create(t, tc.sql), tc.reason)
			require.Contains(t, bh.executedSQLs, "rollback;")
			require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), "insert into")
		})
	}
	t.Run("overloads", func(t *testing.T) {
		bh.sql2result[signature] = newMrsForCheckUdfArgs([][]interface{}{{`[{"name":"x","type":"int"}]`, int64(17), "$1"}})
		require.NoError(t, create(t, "create or replace function db.f(x int) returns int language sql as '$1 + 1'"))
		require.NoError(t, create(t, "create function if not exists db.f(x int) returns int return 1"))
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), "insert into")
		require.NoError(t, create(t, "create or replace function db.f(x int) returns int return 2"))
		require.Contains(t, strings.Join(bh.executedSQLs, "\n"), "where function_id = 17")
		bh.sql2result[fmt.Sprintf(checkUdfArgs, "f", "db")] = newMrsForCheckUdfArgs([][]interface{}{
			{`[{"name":"x","type":"int"}]`, int64(17), "$1"},
			{`[{"name":"x","type":"varchar"}]`, int64(18), "$1"},
		})
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, "drop function if exists db.f", 1)
		require.NoError(t, err)
		defer stmt.Free()
		require.ErrorContains(t, doDropFunction(ctx, ses, stmt.(*tree.DropFunction), nil), "ambiguous")
		require.NotContains(t, strings.Join(bh.executedSQLs, "\n"), "delete from")
	})
}
