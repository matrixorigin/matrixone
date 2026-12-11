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

package sqlintegration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
)

// One existing shared fixture covers the SQL boundary and same-connection
// recovery. This is current-head regression evidence, not historical parity
// or an external rollout/QA acceptance record.
func TestInsertRowAliasSQLContracts(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?clientFoundRows=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		const schema = "insert_row_alias_contract"
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		exec := func(q string, args ...any) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q, args...)
			require.NoError(t, err, q)
		}
		scalar := func(q, want string) {
			t.Helper()
			var got string
			require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&got), q)
			require.Equal(t, want, got, q)
		}
		reject := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			var wire *mysql.MySQLError
			require.ErrorAs(t, err, &wire, q)
			require.Equal(t, uint16(20313), wire.Number, q)
			require.Equal(t, "HY000", string(wire.SQLState[:]), q)
			require.Equal(t, "unsupported DML: row-alias subqueries in on duplicate key update cannot be evaluated before duplicate-key action", wire.Message, q)
		}
		exec("drop database if exists " + schema)
		exec("create database " + schema)
		exec("use " + schema)
		exec("create table keyed(id int primary key, a int not null, b int default 7)")
		exec("insert into keyed values(1,10,20)")
		exec("insert into keyed(b,id,a) values(30,1,40) as n(x,k,y) on duplicate key update a=n.y,b=a+n.x")
		scalar("select concat(a,',',b) from keyed", "40,70")
		exec("insert into keyed set id=1,a=9,b=3 as n on duplicate key update a=n.a,b=n.b")
		scalar("select concat(a,',',b) from keyed", "9,3")
		exec("start transaction")
		exec("insert into keyed values(1,60,70) as n on duplicate key update a=n.a,b=n.b")
		scalar("select concat(a,',',b) from keyed", "60,70")
		exec("rollback")
		scalar("select concat(a,',',b) from keyed", "9,3")
		p, err := conn.PrepareContext(ctx, "insert into keyed(id,a) values(1,?) as n on duplicate key update a=n.a,b=?")
		require.NoError(t, err)
		defer p.Close()
		result, err := p.ExecContext(ctx, int64(9), int64(3))
		require.NoError(t, err)
		affected, err := result.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(1), affected, "no-op duplicate with clientFoundRows")
		scalar("select concat(a,',',b) from keyed", "9,3")
		_, err = p.ExecContext(ctx, nil, int64(99))
		var wire *mysql.MySQLError
		require.ErrorAs(t, err, &wire)
		require.Equal(t, uint16(1048), wire.Number)
		require.Equal(t, "23000", string(wire.SQLState[:]))
		require.Equal(t, "Column 'a' cannot be null", wire.Message)
		scalar("select concat(a,',',b) from keyed", "9,3")
		result, err = p.ExecContext(ctx, int64(13), int64(14))
		require.NoError(t, err)
		affected, err = result.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(2), affected, "changed duplicate")
		scalar("select concat(a,',',b) from keyed", "13,14")
		exec("create table materialized(id int primary key default 1,a int default 7,g int generated always as(a+1) stored)")
		exec("insert into materialized(id,a) values(1,99)")
		exec("insert into materialized values() as n(k,x,y) on duplicate key update a=n.y")
		scalar("select concat(a,',',g) from materialized", "8,9")
		exec("create table no_key(a int,b int)")
		exec("insert into no_key values(1,2) as n on duplicate key update b=n.b+1")
		scalar("select concat(a,',',b) from no_key", "1,2")
		exec("create table no_key_ignore(a int,b int check(b>0))")
		reject("insert ignore into no_key_ignore values(1,10) as n on duplicate key update b=(select n.b)")
		scalar("select count(*) from no_key_ignore", "0")
		exec("insert ignore into no_key_ignore values(1,10),(2,-1),(3,30) as n(X,Y) on duplicate key update b=n.y+1")
		scalar("select group_concat(concat(a,',',b) order by a) from no_key_ignore", "1,10,3,30")
		exec("create table checked(id int primary key,b int check(b>0))")
		exec("create table checked_unique(id int primary key,u int unique,b int check(b>0))")
		exec("insert into checked values(1,10)")
		exec("insert into checked_unique values(1,20,10)")
		exec("insert ignore into checked(b,id) values(4,1),(-1,1) as n(X,K) on duplicate key update id=n.k,b=checked.b+n.x")
		scalar("select concat(id,',',b) from checked", "1,14")
		exec("insert ignore into checked_unique(b,u,id) values(4,20,2),(-1,20,3) as n(X,U,K) on duplicate key update b=checked_unique.b+n.x")
		scalar("select concat(id,',',u,',',b) from checked_unique", "1,20,14")
		exec("create table visible_name(id int primary key,__mo_fake_pk_col int auto_increment,a int)")
		exec("insert into visible_name(id,a) values(1,5)")
		exec("insert into visible_name(id,__mo_fake_pk_col,a) values(1,default,6) as n on duplicate key update a=n.__mo_fake_pk_col")
		scalar("select concat(__mo_fake_pk_col,',',a) from visible_name", "1,2")
		exec("create table multi_auto(id int primary key,a int auto_increment,b int auto_increment,v int)")
		exec("insert into multi_auto(id,v) values(1,1) as n on duplicate key update v=n.v")
		exec("insert into multi_auto values(1,default,default,2) as n on duplicate key update v=n.a+n.b")
		scalar("select concat(a,',',b,',',v) from multi_auto", "1,1,4")
		exec("create table udf_source(y int)")
		exec("insert into udf_source values(10),(20)")
		exec("create function alias_lookup() returns int language sql as 'select y from udf_source'")
		exec("create function alias_nested_lookup() returns int language sql as 'alias_lookup()'")
		exec("create function alias_constant() returns int language sql as '1+1'")
		for _, insert := range []string{
			"insert into keyed(id,a,b) values(1,99,88)",
			"insert into no_key(a,b) values(3,4)",
			"insert ignore into no_key(a,b) values(3,4)",
		} {
			for _, rhs := range []string{"(select y from udf_source)", "alias_lookup()", "alias_nested_lookup()"} {
				reject(insert + " as n on duplicate key update b=" + rhs)
				scalar("select concat(a,',',b) from keyed", "13,14")
				scalar("select count(*) from no_key", "1")
			}
		}
		exec("insert into keyed values(1,99,88) as n on duplicate key update b=alias_constant()")
		scalar("select concat(a,',',b) from keyed", "13,2")
		exec("insert into keyed values(1,99,88) on duplicate key update b=(select max(y) from udf_source)")
		scalar("select concat(a,',',b) from keyed", "13,20")
		exec("insert into keyed values(1,99,88) on duplicate key update b=(select keyed.b + 3)")
		scalar("select concat(a,',',b) from keyed", "13,23")
		// Legacy ODKU must evaluate the scalar subquery only after a conflict.
		const legacyScalarUpdate = "insert into keyed values(2,21,22) on duplicate key update b=(select y from udf_source)"
		exec(legacyScalarUpdate)
		scalar("select concat(a,',',b) from keyed where id=2", "21,22")
		_, err = conn.ExecContext(ctx, legacyScalarUpdate)
		require.ErrorAs(t, err, &wire)
		require.Contains(t, wire.Message, "more than 1 row")
		scalar("select concat(a,',',b) from keyed where id=2", "21,22")
		exec("delete from keyed where id=2")
		exec("insert into keyed values(1,99,88) as n on duplicate key update b=n.b")
		scalar("select concat(a,',',b) from keyed", "13,88")
	})
}

func TestInsertRowAliasRollbackAfterWorkspaceWrites(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		peer, err := db.Conn(ctx)
		require.NoError(t, err)
		defer peer.Close()

		const schema = "odku_workspace_rollback"
		const table = schema + ".writes"
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		defer func() {
			rollbackCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err := conn.ExecContext(rollbackCtx, "rollback")
			require.NoError(t, err)
		}()
		exec := func(conn *sql.Conn, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		type row struct{ id, v int }
		check := func(conn *sql.Conn, where string, want ...row) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, "select id, v from "+table+" where "+where+" order by id")
			require.NoError(t, err)
			defer rows.Close()
			var got []row
			for rows.Next() {
				var r row
				require.NoError(t, rows.Scan(&r.id, &r.v))
				got = append(got, r)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, want, got)
		}

		exec(conn, "create database "+schema)
		exec(conn, "create table "+table+" (id int primary key, v int not null)")
		exec(conn, "create table "+schema+".other_writes (id int primary key)")
		exec(conn, "insert into "+table+" values (1, 10)")
		exec(conn, "set sql_mode = 'STRICT_TRANS_TABLES'")
		var stmt strings.Builder
		stmt.WriteString("insert into " + table + " values ")
		const batchRows = 8193
		wantRows := make([]row, 0, batchRows)
		for id := 1; id <= batchRows; id++ {
			if id != 1 {
				stmt.WriteByte(',')
			}
			fmt.Fprintf(&stmt, "(%d,%d)", id, id+10)
			wantRows = append(wantRows, row{id, id + 10})
		}
		stmt.WriteString(" as n(k,x) on duplicate key update v=n.x")
		prepared, err := conn.PrepareContext(ctx, stmt.String())
		require.NoError(t, err)
		defer prepared.Close()

		var connID, tableID uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&connID))
		require.NoError(t, peer.QueryRowContext(ctx,
			"select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='writes'", schema).Scan(&tableID))
		require.True(t, fault.Enable())
		defer fault.Disable()
		const trigger = objectio.FJ_CNWorkspaceWriteFailed
		const count = "test/row_alias_workspace_write_count"
		const fixtureErr = "test workspace write rejected after staging"
		addFault := func(name, frequency, action string, iarg int64, sarg string) {
			t.Helper()
			require.NoError(t, fault.AddFaultPoint(ctx, name, frequency, action, iarg, sarg, false))
		}
		addFault(objectio.FJ_CNWorkspaceWriteTargetTable, ":::", "echo", int64(tableID), "")
		addFault(count, ":::", "getcount", 0, trigger)
		arm := func(frequency string) {
			t.Helper()
			var txnHex string
			require.NoError(t, peer.QueryRowContext(ctx, "select s.txn_id from mo_sessions() as s where s.conn_id=?", connID).Scan(&txnHex))
			require.NotEmpty(t, txnHex)
			addFault(objectio.FJ_CNWorkspaceWriteTargetTxn, ":::", "echo", 0, txnHex)
			addFault(trigger, frequency, "echo", 0, fixtureErr)
		}
		checkWrites := func(want int64) {
			t.Helper()
			got, _, ok := fault.TriggerFault(count)
			require.True(t, ok)
			require.Equal(t, want, got)
		}

		exec(conn, "begin")
		exec(conn, "insert into "+table+" values (90000, 90)")
		arm("2:2::")

		// Only writes from the selected transaction to the selected table count.
		exec(conn, "insert into "+schema+".other_writes values (1)")
		exec(peer, "insert into "+table+" values (90001, 91)")
		check(peer, "id=90001", row{90001, 91})
		checkWrites(0)
		_, err = conn.ExecContext(ctx, "insert into "+table+
			" values (1, NULL), (2, 12) as n(k,x) on duplicate key update v=n.x")
		var wire *mysql.MySQLError
		require.ErrorAs(t, err, &wire)
		require.Equal(t, uint16(1048), wire.Number)
		checkWrites(0)

		_, err = prepared.ExecContext(ctx)
		require.ErrorAs(t, err, &wire)
		require.Contains(t, wire.Message, fixtureErr)
		checkWrites(2)
		check(conn, "id<=90000", row{1, 10}, row{90000, 90})
		check(peer, "id<=90000", row{1, 10})
		removed, err := fault.RemoveFaultPoint(ctx, trigger)
		require.NoError(t, err)
		require.True(t, removed)
		exec(conn, "rollback")
		check(conn, "id<=90000", row{1, 10})

		exec(conn, "begin")
		// The same prepared handle should succeed with exactly two writes.
		arm("3:3::")
		_, err = prepared.ExecContext(ctx)
		require.NoError(t, err)
		checkWrites(2)
		check(conn, "id<=90000", wantRows...)
		exec(conn, "commit")
		check(peer, "id<=90000", wantRows...)
		check(peer, "id=90001", row{90001, 91})
	})
}
