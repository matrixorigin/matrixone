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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

var routineR2Database atomic.Uint64

// One shared cluster, two pinned clients and a fresh database per case.
func withRoutineR2(t *testing.T, fn func(a, b *sql.Conn)) {
	t.Helper()
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?timeout=10s&readTimeout=60s&writeTimeout=60s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		a, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer a.Close()
		b, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer b.Close()
		name := fmt.Sprintf("mysql_r2_%d", routineR2Database.Add(1))
		routineR2Exec(t, a, "create database "+name)
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			_, err := db.ExecContext(ctx, "drop database "+name)
			require.NoError(t, err)
		}()
		routineR2Exec(t, a, "use "+name)
		routineR2Exec(t, b, "use "+name)
		fn(a, b)
	})
}

func routineR2Exec(t *testing.T, c *sql.Conn, query string) {
	t.Helper()
	_, err := c.ExecContext(t.Context(), query)
	require.NoError(t, err, query)
}

func routineR2Row(t *testing.T, c *sql.Conn, query string, want ...string) {
	t.Helper()
	rows, err := c.QueryContext(t.Context(), query)
	require.NoError(t, err, query)
	defer rows.Close()
	require.True(t, rows.Next(), query)
	values := make([]sql.NullString, len(want))
	dest := make([]any, len(want))
	for i := range dest {
		dest[i] = &values[i]
	}
	require.NoError(t, rows.Scan(dest...), query)
	for i, v := range values {
		if want[i] == "NULL" {
			require.False(t, v.Valid, query)
			continue
		}
		require.True(t, v.Valid, query)
		require.Equal(t, want[i], v.String, query)
	}
	require.False(t, rows.Next(), query)
	require.NoError(t, rows.Err(), query)
	require.False(t, rows.NextResultSet(), query)
	require.NoError(t, rows.Err(), query)
}

func routineR2Reject(t *testing.T, c *sql.Conn, query, reason string) {
	t.Helper()
	_, err := c.ExecContext(t.Context(), query)
	var server *mysql.MySQLError
	require.ErrorAs(t, err, &server, query)
	require.Contains(t, strings.ToLower(server.Message), reason, query)
}

func TestMySQLRoutineR2Volatile(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		routineR2Exec(t, a, "create sequence rt_seq increment 1 start 1")
		routineR2Exec(t, a, "create function f_pair(x varchar(32)) returns varchar(80) begin return concat(x, ':', x); end")
		routineR2Exec(t, a, "create function f_unused(x varchar(32)) returns int return 7")
		routineR2Exec(t, a, "create function f_old() returns varchar(32) language sql as 'nextval(''rt_seq'')'")
		routineR2Exec(t, a, "create function f_skip(x varchar(32)) returns varchar(32) language sql as '7'")
		routineR2Exec(t, a, "create function f_branch2(x double) returns double begin if x > 2 then return x; end if; return 0; end")
		routineR2Row(t, a, "select nextval('rt_seq')", "1")
		for _, q := range []string{
			"select f_pair(nextval('rt_seq'))", "select f_unused(nextval('rt_seq'))",
			"select f_pair(f_old())", "select f_pair(f_skip(nextval('rt_seq')))", "select f_pair(f_skip(f_old()))", "select f_branch2(rand())",
			"prepare v from 'select f_pair(nextval(''rt_seq''))'",
			"create function f_default() returns double begin declare r double default rand(); return r-r; end",
			"create function f_set() returns int begin declare r int; set r = nextval('rt_seq'); return 1; end",
			"create function f_indirect() returns int begin declare r varchar(32) default f_old(); return 1; end",
		} {
			t.Run(q, func(t *testing.T) { routineR2Reject(t, a, q, "volatile") })
		}
		routineR2Row(t, a, "select currval('rt_seq')", "1")
		routineR2Row(t, a, "select f_pair('ok'),f_unused('x'),f_branch2(3)", "ok:ok", "7", "3")
		// Legacy SQL expressions retain their original evaluation rules.
		routineR2Row(t, a, "select f_old()", "2")
	})
}

func TestMySQLRoutineR2Scopes(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		routineR2Exec(t, a, "create table t_routine(id int)")
		routineR2Exec(t, a, "insert into t_routine values(1)")
		routineR2Exec(t, a, "create function f_missing_r2() returns int begin declare n int; select id into n; return n; end")
		// GROUP and LIMIT reject the scalar subquery before binding its
		// columns. The binder test exercises the binderless parent itself.
		t.Run("N_F2_group", func(t *testing.T) {
			routineR2Reject(t, a, "select (select 1 from (select 1 as a) s group by f_missing_r2()) from t_routine", "subquery in group by")
			routineR2Reject(t, a, "select f_missing_r2() from t_routine", "id")
		})
		for i, target := range []string{"session autocommit", "local autocommit", "@@session.autocommit", "@@local.autocommit", "@@autocommit", "global autocommit", "@autocommit"} {
			t.Run(target, func(t *testing.T) {
				q := fmt.Sprintf("create function f_scope_%d(autocommit int) returns int begin set %s=0; return autocommit; end", i, target)
				routineR2Reject(t, a, q, "local routine variable")
			})
		}
		routineR2Exec(t, a, "create procedure p_scope_explicit(autocommit int) begin set session autocommit=0; end")
		routineR2Reject(t, a, "call p_scope_explicit(7)", "system variables")
		routineR2Exec(t, a, "create function f_scope_ok(autocommit int) returns int begin set autocommit=2; return autocommit; end")
		routineR2Row(t, a, "select f_scope_ok(7),@@autocommit", "2", "1")
	})
}

func TestMySQLRoutineR2Names(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		var db string
		require.NoError(t, a.QueryRowContext(t.Context(), "select database()").Scan(&db))
		routineR2Exec(t, b, "use mo_catalog")
		// Quoting SERIAL must never fall back to the native encoder.
		t.Run("quoted_serial_missing", func(t *testing.T) {
			routineR2Reject(t, a, "select `serial`(1)", "function or operator 'serial'")
		})
		for _, name := range []string{"`serial`", "reads", "return", "modifies", "deterministic", "\x60quoted f\x60", "\x60trim\x60", "\x60bit_cast\x60", "f_25409", "abs"} {
			t.Run(name, func(t *testing.T) {
				routineR2Exec(t, a, "create function "+name+"(x int) returns int return x + 4")
				if name == "abs" {
					routineR2Row(t, a, "select abs(-3)", "3")
				} else {
					routineR2Row(t, a, "select "+name+"(-3)", "1")
				}
				q := "select " + db + "." + name + "(-3)"
				routineR2Row(t, b, q, "1")
				routineR2Exec(t, b, "prepare q from '"+q+"'")
				routineR2Row(t, b, "execute q", "1")
				routineR2Exec(t, b, "deallocate prepare q")
				routineR2Exec(t, b, "drop function "+db+"."+name)
			})
		}
	})
}

func TestMySQLRoutineR2DefiningDatabase(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		var db string
		require.NoError(t, a.QueryRowContext(t.Context(), "select database()").Scan(&db))
		routineR2Exec(t, a, "create table rt_inner(k int)")
		routineR2Exec(t, a, "insert into rt_inner values (1),(2)")
		routineR2Exec(t, a, "create function f_helper() returns int return 4")
		routineR2Exec(t, a, "create function f_owner() returns int begin declare n int; select count(*) into n from rt_inner; return f_helper()+n; end")
		routineR2Exec(t, b, "use mo_catalog")
		routineR2Exec(t, b, "prepare q from 'with rt_inner as (select 1 as k) select "+db+".f_owner() from rt_inner'")
		routineR2Row(t, b, "execute q", "6")
		routineR2Exec(t, a, "drop function f_helper")
		routineR2Reject(t, b, "execute q", "f_helper")
		routineR2Exec(t, a, "create function f_helper() returns int return 5")
		routineR2Row(t, b, "execute q", "7")
		routineR2Row(t, b, "select database()", "mo_catalog")
	})
}

func TestMySQLRoutineR2CatalogQuotes(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		var db string
		require.NoError(t, a.QueryRowContext(t.Context(), "select database()").Scan(&db))
		const name = "\x60f\"1\x60"
		routineR2Exec(t, a, "create function "+name+"() returns int return 1")
		routineR2Row(t, a, "select "+name+"()", "1")
		routineR2Exec(t, a, "create or replace function "+name+"() returns int return 7")
		routineR2Row(t, b, "select "+db+"."+name+"()", "7")
		routineR2Exec(t, b, "drop function "+db+"."+name)
	})
}

func TestMySQLRoutineR2FixedLength(t *testing.T) {
	withRoutineR2(t, func(a, b *sql.Conn) {
		for _, typ := range []string{"char", "binary"} {
			t.Run(typ, func(t *testing.T) {
				name := "f_r2_" + typ
				routineR2Exec(t, a, "create function "+name+"() returns "+typ+" return 'abcdef'")
				routineR2Row(t, a, "select "+name+"(), length("+name+"())", "a", "1")
				routineR2Exec(t, a, "create or replace function "+name+"(x "+typ+") returns int begin declare y "+typ+" default 'abc'; return length(x)+length(y); end")
				routineR2Row(t, b, "select "+name+"('abcd')", "2")
			})
		}
	})
}
