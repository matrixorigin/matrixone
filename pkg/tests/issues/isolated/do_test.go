// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/stretchr/testify/require"
)

func TestDoExecutionScope(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2))
	if cluster != nil {
		defer func() { require.NoError(t, cluster.Close()) }()
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	exec := func(t *testing.T, statement string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	for i, name := range []string{"do_a", "do_b", "do_c"} {
		exec(t, "create database "+name)
		exec(t, "create table "+name+".t(id int primary key)")
		exec(t, fmt.Sprintf("insert into %s.t values (%d)", name, i+1))
	}
	var connID uint32
	require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&connID))
	view := clusterservice.GetMOCluster(cn.ServiceID())
	queryAddress := func(t *testing.T, serviceID string) string {
		t.Helper()
		var address string
		require.Eventually(t, func() bool {
			view.GetCNService(clusterservice.NewSelector().SelectByServiceID(serviceID), func(service metadata.CNService) bool {
				address = service.QueryAddress
				return false
			})
			return address != ""
		}, 15*time.Second, 100*time.Millisecond)
		return address
	}
	address := queryAddress(t, cn.ServiceID())
	rpc, err := qclient.NewQueryClient(cn.ServiceID(), morpc.Config{})
	require.NoError(t, err)
	defer func() { require.NoError(t, rpc.Close()) }()
	export := func(t *testing.T, connID uint32, allowed bool) *query.MigrateConnFromResponse {
		t.Helper()
		req := rpc.NewRequest(query.CmdMethod_MigrateConnFrom)
		req.MigrateConnFromRequest = &query.MigrateConnFromRequest{
			ConnID:                             connID,
			TempTableMigrationSupported:        true,
			LastInsertIDMigrationSupported:     true,
			PreparedStatementProtocolSupported: true,
		}
		resp, err := rpc.SendMessage(ctx, address, req)
		if resp != nil {
			t.Cleanup(func() { rpc.Release(resp) })
		}
		if !allowed {
			require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer), "export returned %v", err)
			return nil
		}
		require.NoError(t, err)
		require.Len(t, resp.MigrateConnFromResponse.PrepareStmts, 1)
		return resp.MigrateConnFromResponse
	}
	checkExport := func(t *testing.T, allowed bool) {
		t.Helper()
		export(t, connID, allowed)
	}
	check := func(t *testing.T, want int) {
		t.Helper()
		var value, current int
		var database string
		require.NoError(t, conn.QueryRowContext(ctx, "select @x, database(), (select max(id) from t)").Scan(&value, &database, &current))
		require.Equal(t, want, value)
		require.Equal(t, "do_b", database)
		require.Equal(t, 2, current)
	}
	const doSQL = "do @x := (select max(id) from t)"
	for _, tc := range []struct {
		name, hint string
		want       int
	}{
		{"prepare database", "", 1},
		{"prepare remap", `/*+ {"remapdb":{"do_a":"do_c"}} */ `, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec(t, "use do_a")
			exec(t, "set enable_remap_hint=1")
			// Export each handle in isolation. A refusal must leave the
			// original statement usable with its prepare-time binding.
			exec(t, tc.hint+"prepare d from '"+doSQL+"'")
			checkExport(t, tc.hint == "")
			exec(t, "use do_b")
			checkExport(t, false)
			exec(t, "execute d")
			check(t, tc.want)
			exec(t, "deallocate prepare d")

			exec(t, "use do_a")
			exec(t, "set @x=0")
			native, err := conn.PrepareContext(ctx, tc.hint+doSQL)
			require.NoError(t, err)
			defer native.Close()
			checkExport(t, tc.hint == "")
			exec(t, "use do_b")
			checkExport(t, false)
			_, err = native.ExecContext(ctx)
			require.NoError(t, err)
			check(t, tc.want)
		})
	}
	t.Run("procedure variable scope", func(t *testing.T) {
		exec(t, "use do_b")
		exec(t, "create table do_a.scope_values(x int)")
		exec(t, "insert into do_a.scope_values values (9)")
		exec(t, "set @x=7, @a=10, @`a-1`=42, @`a``b`=43")
		const quotedAssignments = "do @v := @`a-1`, @escaped := @`a``b`; do @`begin` := 42;"
		exec(t, `create procedure do_a.p_scope() 'begin
 declare x int default 2;
 declare i int default 0;
 do @direct := @x, @bare := x,
    @r := (select t.x from scope_values as t), @l := (select x from scope_values as t);
 `+quotedAssignments+`
 prepare pd from ''do @bound := ?, @mixed := @x + x'';
 while i < 5 do
 execute pd using @x;
 set i = i + 1;
 end while;
 deallocate prepare pd;
 end'`)
		exec(t, "call do_a.p_scope()")
		var direct, bare, bound, mixed, qualified, local, quoted, escaped, keyword int
		require.NoError(t, conn.QueryRowContext(ctx, "select @direct,@bare,@bound,@mixed,@r,@l,@v,@escaped,@`begin`").
			Scan(&direct, &bare, &bound, &mixed, &qualified, &local, &quoted, &escaped, &keyword))
		require.Equal(t, []int{7, 2, 2, 9, 9, 2, 42, 43, 42},
			[]int{direct, bare, bound, mixed, qualified, local, quoted, escaped, keyword})
	})
	t.Run("procedure session settings and typed execute", func(t *testing.T) {
		exec(t, "use do_b")
		var originalZone string
		require.NoError(t, conn.QueryRowContext(ctx, "select @@global.time_zone").Scan(&originalZone))
		exec(t, "set global time_zone = '+03:00'")
		defer func() {
			_, err := conn.ExecContext(ctx, "set global time_zone = ?", originalZone)
			require.NoError(t, err)
			exec(t, "set session time_zone = default, sql_mode = default")
		}()
		exec(t, "set session time_zone = '+02:00', sql_mode = 'NO_ENGINE_SUBSTITUTION'")
		exec(t, "set @d = '99.00'")
		exec(t, "create table bindings(b bit(64))")
		exec(t, `create procedure p_settings() 'begin
 declare d decimal(10,2) default 5.00;
 do @g := @@global.time_zone, @s := @@session.time_zone, @mode := @@sql_mode, @local_d := d, @session_d := @d;
 prepare pd from ''insert into bindings values (?)'';
 execute pd using @d;
 deallocate prepare pd;
 end'`)
		exec(t, "call p_settings()")
		var globalZone, sessionZone, mode, localValue, sessionValue, bound string
		require.NoError(t, conn.QueryRowContext(ctx, "select @g, @s, @mode, @local_d, @session_d, cast(b as unsigned) from bindings").
			Scan(&globalZone, &sessionZone, &mode, &localValue, &sessionValue, &bound))
		require.Equal(t, "+03:00", globalZone)
		require.Equal(t, "+02:00", sessionZone)
		require.Equal(t, "NO_ENGINE_SUBSTITUTION", mode)
		require.Equal(t, "5.00", localValue)
		require.Equal(t, "99.00", sessionValue)
		require.Equal(t, "5", bound)
	})
	t.Run("procedure DO validates parameters before evaluating expressions", func(t *testing.T) {
		exec(t, "use do_b")
		exec(t, "set @x=7")
		var x int
		for _, body := range []string{
			"do ?",
			"begin do @x := 8, coalesce(?, 1); end",
			"begin if 1 = 1 then do @x := 1, (select ?); end if; end",
			"begin if 1 = 0 then do 0; elseif 1 = 1 then do ?; end if; end",
			"begin case 1 when 1 then do ?; else do 0; end case; end",
			"begin loop do ?; end loop; end",
			"begin while 1 = 1 do do ?; end while; end",
			"begin repeat do ?; until 1 = 1 end repeat; end",
		} {
			t.Run(body, func(t *testing.T) {
				exec(t, "create or replace procedure p_bad() '"+body+"'")
				_, err := conn.ExecContext(ctx, "call p_bad()")
				var sqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &sqlErr)
				require.Equal(t, moerr.ER_PARSE_ERROR, sqlErr.Number)
				require.Contains(t, sqlErr.Message, "parameter markers")
				require.NoError(t, conn.QueryRowContext(ctx, "select @x").Scan(&x))
				require.Equal(t, 7, x)
			})
		}

		exec(t, "set @side=0")
		exec(t, "create procedure p_marker_controls() 'begin do @side := 1; do @x := ''?''; do @side := @side + 1; end'")
		exec(t, "call p_marker_controls()")
		var quoted string
		var sibling int
		require.NoError(t, conn.QueryRowContext(ctx, "select @x, @side").Scan(&quoted, &sibling))
		require.Equal(t, "?", quoted)
		require.Equal(t, 2, sibling)

		exec(t, "set @arg=9")
		exec(t, "prepare pd_marker from 'do @x := ?, @side := @x'")
		exec(t, "execute pd_marker using @arg")
		exec(t, "deallocate prepare pd_marker")
		require.NoError(t, conn.QueryRowContext(ctx, "select @x, @side").Scan(&x, &sibling))
		require.Equal(t, 9, x)
		require.Equal(t, 9, sibling)
	})
	t.Run("procedure DO preserves parsed expressions", func(t *testing.T) {
		exec(t, "use do_b")
		exec(t, "create table quoted_do(a int, `a-1` int)")
		exec(t, "insert into quoted_do values (10,42)")
		exec(t, "create procedure p_quoted() 'begin do @v := (select `a-1` from quoted_do); end'")
		exec(t, "call p_quoted()")
		var value int
		require.NoError(t, conn.QueryRowContext(ctx, "select @v").Scan(&value))
		require.Equal(t, 42, value)

		var mode string
		require.NoError(t, conn.QueryRowContext(ctx, "select @@session.sql_mode").Scan(&mode))
		exec(t, "set session sql_mode='NO_BACKSLASH_ESCAPES'")
		exec(t, `create procedure p_backslash() 'begin do @v := ''a\b''; end'`)
		_, err := conn.ExecContext(ctx, "set session sql_mode = ?", mode)
		require.NoError(t, err)
		exec(t, "call p_backslash()")
		var hex string
		require.NoError(t, conn.QueryRowContext(ctx, "select hex(@v)").Scan(&hex))
		require.Equal(t, "615C62", hex)
	})
	t.Run("procedure string PREPARE uses the stored SQL mode", func(t *testing.T) {
		exec(t, "use do_b")
		var mode string
		require.NoError(t, conn.QueryRowContext(ctx, "select @@session.sql_mode").Scan(&mode))
		defer func() {
			_, err := conn.ExecContext(ctx, "set session sql_mode = ?", mode)
			require.NoError(t, err)
		}()
		exec(t, "SET SESSION sql_mode='NO_BACKSLASH_ESCAPES'")
		exec(t, "SET @v = 'before'")
		exec(t, `CREATE PROCEDURE p_mode() 'begin prepare pd from ''do @v := ''''x\''''''; execute pd; deallocate prepare pd; end'`)
		exec(t, "CALL p_mode()")
		var hex string
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT HEX(@v)").Scan(&hex))
		require.Equal(t, "785C", hex)

		exec(t, "SET SESSION sql_mode=''")
		exec(t, "SET @v = 'before'")
		exec(t, "CALL p_mode()")
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT HEX(@v)").Scan(&hex))
		require.Equal(t, "785C", hex)

		// Reverse-mode comparisons:
		// 1) Stored mode '' rejects `do @v := 'x\'` even when the caller enables NO_BACKSLASH_ESCAPES.
		exec(t, "SET SESSION sql_mode=''")
		exec(t, `CREATE PROCEDURE p_rev_do() 'begin prepare pd_rev from ''do @v := ''''x\\\\''''''; execute pd_rev; deallocate prepare pd_rev; end'`)
		exec(t, "SET SESSION sql_mode='NO_BACKSLASH_ESCAPES'")
		exec(t, "SET @v = 'untouched'")
		_, err := conn.ExecContext(ctx, "CALL p_rev_do()")
		require.Error(t, err)
		var untouched string
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT @v").Scan(&untouched))
		require.Equal(t, "untouched", untouched)

		// 2) Stored mode NO_BACKSLASH_ESCAPES rejects `do @v := 'x\''` even when caller clears sql_mode.
		exec(t, "SET SESSION sql_mode='NO_BACKSLASH_ESCAPES'")
		exec(t, `CREATE PROCEDURE p_rev_do_nobk() 'begin prepare pd_rev_nobk from ''do @v := ''''x\''''''''''; execute pd_rev_nobk; deallocate prepare pd_rev_nobk; end'`)
		exec(t, "SET SESSION sql_mode=''")
		exec(t, "SET @v = 'untouched2'")
		_, err = conn.ExecContext(ctx, "CALL p_rev_do_nobk()")
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT @v").Scan(&untouched))
		require.Equal(t, "untouched2", untouched)

		// 2b) Stored mode NO_BACKSLASH_ESCAPES splits `do @v := 'x\'; do 1 -- '` into two statements;
		// caller mode '' must not accept it as a single DO.
		exec(t, "SET SESSION sql_mode='NO_BACKSLASH_ESCAPES'")
		exec(t, `CREATE PROCEDURE p_rev_do_multi() 'begin prepare pd_rev_multi from ''do @v := ''''x\''''; do 1 -- ''''''; execute pd_rev_multi; deallocate prepare pd_rev_multi; end'`)
		exec(t, "SET SESSION sql_mode=''")
		exec(t, "SET @v = 'untouched3'")
		_, err = conn.ExecContext(ctx, "CALL p_rev_do_multi()")
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT @v").Scan(&untouched))
		require.Equal(t, "untouched3", untouched)

		// 3) Ordinary non-DO handle preserves established caller-mode behavior under NO_BACKSLASH_ESCAPES.
		exec(t, "SET SESSION sql_mode=''")
		exec(t, `CREATE PROCEDURE p_rev_select() 'begin prepare ps_rev from ''select hex(''''x\\\\'''')''; execute ps_rev; deallocate prepare ps_rev; end'`)
		exec(t, "SET SESSION sql_mode='NO_BACKSLASH_ESCAPES'")
		require.NoError(t, conn.QueryRowContext(ctx, "CALL p_rev_select()").Scan(&hex))
		require.Equal(t, "785C", hex)

		// 4) Outside DO, procedure statements preserve existing @var -> local lookup (both when the
		// session variable is unset and when it is set); inside DO, explicit @var reads the session
		// variable while bare names read procedure locals.
		exec(t, "SET SESSION sql_mode=''")
		exec(t, `CREATE PROCEDURE p_select_at_local() 'BEGIN DECLARE loc_only INT DEFAULT 2; SELECT @loc_only; END'`)
		var localVal int
		require.NoError(t, conn.QueryRowContext(ctx, "CALL p_select_at_local()").Scan(&localVal))
		require.Equal(t, 2, localVal)
		exec(t, "SET @loc_only = 7")
		require.NoError(t, conn.QueryRowContext(ctx, "CALL p_select_at_local()").Scan(&localVal))
		require.Equal(t, 2, localVal)
		exec(t, `CREATE PROCEDURE p_do_local_vs_session() 'BEGIN DECLARE loc_only INT DEFAULT 2; DO @do_sess := @loc_only, @do_loc := loc_only; END'`)
		exec(t, "CALL p_do_local_vs_session()")
		var doSess, doLoc int
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT @do_sess, @do_loc").Scan(&doSess, &doLoc))
		require.Equal(t, 7, doSess)
		require.Equal(t, 2, doLoc)

		exec(t, "CREATE TABLE mode_columns(`a-1` INT)")
		exec(t, "INSERT INTO mode_columns VALUES (42)")
		exec(t, "SET SESSION sql_mode='ANSI_QUOTES'")
		exec(t, `CREATE PROCEDURE p_ansi() 'begin prepare pd_ansi from ''do @v := (select "a-1" from mode_columns)''; execute pd_ansi; end'`)
		exec(t, "SET SESSION sql_mode=''")
		exec(t, "CALL p_ansi()")
		var value int
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT @v").Scan(&value))
		require.Equal(t, 42, value)
		exec(t, "SET SESSION sql_mode='ANSI_QUOTES'")
		export(t, connID, false) // The wire snapshot cannot transfer the stored mode binding.
		exec(t, "SET SESSION sql_mode=''")

		// Force the retained handle to rebind after its procedure has returned.
		exec(t, "ALTER TABLE mode_columns ADD COLUMN extra INT")
		exec(t, "UPDATE mode_columns SET `a-1`=43")
		exec(t, "EXECUTE pd_ansi")
		exec(t, "DEALLOCATE PREPARE pd_ansi")
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT @v").Scan(&value))
		require.Equal(t, 43, value)
	})
	t.Run("procedure prepared DO retains runtime numeric mode", func(t *testing.T) {
		exec(t, "use do_b")
		var mode string
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT @@session.sql_mode").Scan(&mode))
		t.Cleanup(func() {
			_, err := conn.ExecContext(ctx, "SET SESSION sql_mode = ?", mode)
			require.NoError(t, err)
		})
		exec(t, "CREATE TABLE mode_data (`s-1` VARCHAR(24))")
		exec(t, "INSERT INTO mode_data VALUES ('1abc')")
		exec(t, "SET SESSION sql_mode='ANSI_QUOTES'")
		exec(t, `CREATE PROCEDURE p_cast() 'begin prepare pc from ''do @v := (select cast("s-1" as double) from mode_data)''; execute pc; end'`)
		exec(t, `CREATE PROCEDURE p_cast_direct() 'begin do @v := (select cast("s-1" as double) from mode_data); end'`)
		assertValue := func(want float64) {
			t.Helper()
			var value float64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT @v").Scan(&value))
			require.Equal(t, want, value)
		}
		assertNativeCaller := func() {
			t.Helper()
			var callerMode string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT @@session.sql_mode").Scan(&callerMode))
			require.Equal(t, "MATRIXONE_NATIVE", callerMode)
			var value float64
			err := conn.QueryRowContext(ctx, "SELECT CAST(`s-1` AS DOUBLE) FROM mode_data").Scan(&value)
			var sqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &sqlErr)
			require.Contains(t, sqlErr.Message, "1abc")
		}

		exec(t, "SET SESSION sql_mode='MATRIXONE_NATIVE'")
		exec(t, "SET @v=0")
		exec(t, "CALL p_cast_direct()")
		assertValue(1)
		assertNativeCaller()
		exec(t, "SET @v=0")
		exec(t, "CALL p_cast()")
		assertValue(1)
		assertNativeCaller()
		exec(t, "SET @v=0")
		exec(t, "EXECUTE pc")
		assertValue(1)
		assertNativeCaller()

		exec(t, "SET SESSION sql_mode=''")
		exec(t, "SET @v=0")
		exec(t, "EXECUTE pc")
		assertValue(1)
		var value float64
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST(`s-1` AS DOUBLE) FROM mode_data").Scan(&value))
		require.Equal(t, float64(1), value)

		exec(t, "SET SESSION sql_mode='MATRIXONE_NATIVE'")
		exec(t, "ALTER TABLE mode_data ADD COLUMN extra INT")
		exec(t, "SET @v=0")
		exec(t, "EXECUTE pc")
		assertValue(1)
		assertNativeCaller()

		exec(t, "INSERT INTO mode_data VALUES ('2abc', 2)")
		exec(t, "SET @v=0")
		_, err := conn.ExecContext(ctx, "EXECUTE pc")
		var sqlErr *mysql.MySQLError
		require.ErrorAs(t, err, &sqlErr)
		require.Equal(t, moerr.ER_SUBQUERY_NO_1_ROW, sqlErr.Number)
		assertValue(0)
		exec(t, "DELETE FROM mode_data WHERE extra=2")
		assertNativeCaller()
		exec(t, "DEALLOCATE PREPARE pc")
	})
	t.Run("procedure prepared DO retains runtime temporal mode", func(t *testing.T) {
		exec(t, "use do_b")
		var mode string
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT @@session.sql_mode").Scan(&mode))
		t.Cleanup(func() {
			_, err := conn.ExecContext(ctx, "SET SESSION sql_mode = ?", mode)
			require.NoError(t, err)
		})
		exec(t, "CREATE TABLE times_src (v VARCHAR(32))")
		exec(t, "INSERT INTO times_src VALUES ('2024-01-02 03:04:05.987654')")
		exec(t, "SET SESSION sql_mode='TIME_TRUNCATE_FRACTIONAL'")
		exec(t, `CREATE PROCEDURE p_time() 'begin prepare pt from ''do @t := (select cast(v as datetime(3)) from times_src)''; execute pt; end'`)
		exec(t, `CREATE PROCEDURE p_time_var() 'begin prepare pt_var from @do_time_sql; execute pt_var; end'`)
		exec(t, `CREATE PROCEDURE p_time_stmt() 'begin prepare pt_stmt from do @t := (select cast(v as datetime(3)) from times_src); execute pt_stmt; end'`)
		exec(t, `CREATE PROCEDURE p_time_direct() 'begin do @t := (select cast(v as datetime(3)) from times_src); end'`)
		exec(t, `CREATE PROCEDURE p_select_var() 'begin prepare ps_var from @sel_time_sql; end'`)
		exec(t, "SET SESSION sql_mode=''")
		exec(t, `CREATE PROCEDURE p_time_empty() 'begin prepare pt_empty from ''do @t := (select cast(v as datetime(3)) from times_src)''; execute pt_empty; end'`)
		exec(t, `CREATE PROCEDURE p_time_var_empty() 'begin prepare pt_var_empty from @do_time_sql; execute pt_var_empty; end'`)
		exec(t, `CREATE PROCEDURE p_time_direct_empty() 'begin do @t := (select cast(v as datetime(3)) from times_src); end'`)
		exec(t, `SET @do_time_sql = 'do @t := (select cast(v as datetime(3)) from times_src)'`)
		exec(t, `SET @sel_time_sql = 'select cast(v as datetime(3)) from times_src'`)
		const callerQuery = "SELECT CAST(v AS DATETIME(3)) FROM times_src"
		assertTime := func(statement, fraction string) {
			t.Helper()
			var value string
			require.NoError(t, conn.QueryRowContext(ctx, statement).Scan(&value), statement)
			require.Equal(t, "2024-01-02 03:04:05."+fraction, value, statement)
		}
		assertDoTime := func(statement, fraction string) {
			t.Helper()
			exec(t, "SET @t = ''")
			exec(t, statement)
			assertTime("SELECT @t", fraction)
		}

		assertDoTime("CALL p_time_direct()", "987")
		assertTime(callerQuery, "988")
		assertDoTime("CALL p_time()", "987")
		assertTime(callerQuery, "988")
		assertDoTime("EXECUTE pt", "987")
		assertTime(callerQuery, "988")
		exec(t, "SET SESSION sql_mode='TIME_TRUNCATE_FRACTIONAL'")
		export(t, connID, false) // Stored-mode DO handle declines migration even when modes match.
		exec(t, "SET SESSION sql_mode=''")
		exec(t, "ALTER TABLE times_src ADD COLUMN extra INT")
		assertDoTime("CALL p_time_direct()", "987")
		assertTime(callerQuery, "988")
		assertDoTime("EXECUTE pt", "987")
		assertTime(callerQuery, "988")
		exec(t, "DEALLOCATE PREPARE pt")

		// Variable-form PREPARE ... FROM @sql inside a procedure classifies DO
		// consistently: retains procedure creation mode across CALL, EXECUTE,
		// schema-change reprepare, and refuses migration even when modes match.
		assertDoTime("CALL p_time_var()", "987")
		assertTime(callerQuery, "988")
		assertDoTime("EXECUTE pt_var", "987")
		assertTime(callerQuery, "988")
		exec(t, "SET SESSION sql_mode='TIME_TRUNCATE_FRACTIONAL'")
		export(t, connID, false) // Stored-mode variable-prepared DO handle declines migration.
		exec(t, "SET SESSION sql_mode=''")
		exec(t, "ALTER TABLE times_src ADD COLUMN extra_var INT")
		assertDoTime("EXECUTE pt_var", "987")
		assertTime(callerQuery, "988")
		exec(t, "DEALLOCATE PREPARE pt_var")

		// Direct PREPARE ... FROM DO ... retains procedure creation mode too.
		assertDoTime("CALL p_time_stmt()", "987")
		assertTime(callerQuery, "988")
		assertDoTime("EXECUTE pt_stmt", "987")
		assertTime(callerQuery, "988")
		exec(t, "SET SESSION sql_mode='TIME_TRUNCATE_FRACTIONAL'")
		export(t, connID, false)
		exec(t, "SET SESSION sql_mode=''")
		exec(t, "ALTER TABLE times_src ADD COLUMN extra_stmt INT")
		assertDoTime("EXECUTE pt_stmt", "987")
		assertTime(callerQuery, "988")
		exec(t, "DEALLOCATE PREPARE pt_stmt")

		// Ordinary non-DO PREPARE ... FROM @sql keeps caller-mode semantics
		// and remains migratable.
		exec(t, "CALL p_select_var()")
		assertTime("EXECUTE ps_var", "988")
		exec(t, "SET SESSION sql_mode='TIME_TRUNCATE_FRACTIONAL'")
		assertTime("EXECUTE ps_var", "987")
		export(t, connID, true)
		exec(t, "DEALLOCATE PREPARE ps_var")

		exec(t, "SET SESSION sql_mode='TIME_TRUNCATE_FRACTIONAL'")
		assertDoTime("CALL p_time_direct_empty()", "988")
		assertTime(callerQuery, "987")
		assertDoTime("CALL p_time_empty()", "988")
		assertDoTime("EXECUTE pt_empty", "988")
		assertTime(callerQuery, "987")
		exec(t, "DEALLOCATE PREPARE pt_empty")
		assertDoTime("CALL p_time_var_empty()", "988")
		assertDoTime("EXECUTE pt_var_empty", "988")
		assertTime(callerQuery, "987")
		exec(t, "DEALLOCATE PREPARE pt_var_empty")
	})
	t.Run("procedure last insert ID", func(t *testing.T) {
		exec(t, "use do_b")
		exec(t, "create table last_id(id int auto_increment primary key) auto_increment=47")
		exec(t, "insert into last_id values (default)")
		exec(t, `create procedure p_last_id() 'begin
 insert into last_id values (default);
 do @id := last_insert_id();
 insert into last_id values (1) on duplicate key update id=1;
 insert into last_id values (1) on duplicate key update id=1;
 do @after_duplicate := last_insert_id();
 end'`)
		exec(t, "call p_last_id()")
		var assigned, afterDuplicate, session, inserted uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select @id, @after_duplicate, last_insert_id(), (select max(id) from last_id)").
			Scan(&assigned, &afterDuplicate, &session, &inserted))
		require.Greater(t, inserted, uint64(47))
		require.Equal(t, inserted, assigned)
		require.Equal(t, inserted, afterDuplicate)
		require.Equal(t, inserted, session)

		exec(t, "create table failed_ids(id int auto_increment primary key, marker int unique) auto_increment=200")
		exec(t, "insert into failed_ids values (1,1)")
		exec(t, "create procedure p_failed_insert() 'begin insert into failed_ids values (default,1); end'")
		_, err := conn.ExecContext(ctx, "call p_failed_insert()")
		require.Error(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select last_insert_id()").Scan(&session))
		require.Equal(t, inserted, session)
	})
	t.Run("procedure", func(t *testing.T) {
		exec(t, "use do_b")
		exec(t, "set @x=0")
		// The scalar subquery must see this procedure's uncommitted insert.
		exec(t, `create procedure do_a.p() 'begin
 do @x := 1, @caller := connection_id();
 insert into t values(7);
 do @x := (select max(id) from t), st_point(1,2);
 prepare pd from ''do @y := ?, @z := ? + @x'';
 execute pd using @x, @x;
 deallocate prepare pd;
 end'`)
		exec(t, "call do_a.p()")
		check(t, 7)
		var y, z, sameConnection int
		require.NoError(t, conn.QueryRowContext(ctx, "select @y,@z,@caller=connection_id()").Scan(&y, &z, &sameConnection))
		require.Equal(t, 7, y)
		require.Equal(t, 14, z)
		require.Equal(t, 1, sameConnection)
	})
	t.Run("execution error", func(t *testing.T) {
		exec(t, "use do_a")
		exec(t, "prepare broken from '"+doSQL+"'")
		defer exec(t, "deallocate prepare broken")
		native, err := conn.PrepareContext(ctx, doSQL)
		require.NoError(t, err)
		defer native.Close()
		exec(t, "use do_b")
		exec(t, "drop table do_a.t")
		exec(t, "set @x=8")
		_, err = conn.ExecContext(ctx, "execute broken")
		require.Error(t, err)
		check(t, 8)
		_, err = native.ExecContext(ctx)
		require.Error(t, err)
		check(t, 8)
	})
	t.Run("database dropped after export", func(t *testing.T) {
		exec(t, "create table if not exists do_a.t(id int primary key)")
		exec(t, "select mo_ctl('cn','synccommit','')")
		login := func(cn embed.ServiceOperator) (*sql.Conn, uint32) {
			t.Helper()
			db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/do_b", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			c, err := db.Conn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, c.Close()) })
			var id uint32
			var maxID int
			require.NoError(t, c.QueryRowContext(ctx, "select connection_id(), (select max(id) from t)").Scan(&id, &maxID))
			require.Equal(t, 2, maxID)
			return c, id
		}
		source, sourceID := login(cn)
		_, err := source.ExecContext(ctx, "use do_a")
		require.NoError(t, err)
		_, err = source.ExecContext(ctx, "prepare d from '"+doSQL+"'")
		require.NoError(t, err)
		snapshot := export(t, sourceID, true)
		require.Equal(t, "do_a", snapshot.DB)
		exec(t, "drop database do_a")
		exec(t, "select mo_ctl('cn','synccommit','')")

		dst, err := cluster.GetCNService(1)
		require.NoError(t, err)
		target, targetID := login(dst)
		req := rpc.NewRequest(query.CmdMethod_MigrateConnTo)
		req.MigrateConnToRequest = &query.MigrateConnToRequest{
			ConnID: targetID, Principal: snapshot.Principal, DB: snapshot.DB,
			LastInsertIDExported: snapshot.LastInsertIDExported, PrepareStmts: snapshot.PrepareStmts,
		}
		resp, err := rpc.SendMessage(ctx, queryAddress(t, dst.ServiceID()), req)
		if resp != nil {
			defer rpc.Release(resp)
		}
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadDB), "import returned %v", err)
		_, err = target.ExecContext(ctx, "execute d")
		require.ErrorContains(t, err, "Unknown prepared statement handler (d)")
	})
}
