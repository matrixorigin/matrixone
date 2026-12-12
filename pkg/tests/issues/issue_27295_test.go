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

package issues

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestBulkInsertFirstGeneratedID(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(query string) sql.Result {
			t.Helper()
			res, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
			return res
		}
		lastID := func(conn *sql.Conn) int64 {
			t.Helper()
			var id int64
			require.NoError(t, conn.QueryRowContext(ctx, "select last_insert_id()").Scan(&id))
			return id
		}
		checkID := func(res sql.Result, want int64) {
			t.Helper()
			id, err := res.LastInsertId()
			require.NoError(t, err)
			require.Equal(t, want, id)
			require.Equal(t, want, lastID(conn))
		}
		name := strings.ToLower(testutils.GetDatabaseName(t))
		exec("create database " + name)
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := db.ExecContext(cleanup, "drop database "+name)
			require.NoError(t, err)
		}()
		exec("use " + name)
		exec("create table bulk(id bigint auto_increment primary key, v int)")
		checkID(exec("insert into bulk(v) values (1), (2), (3)"), 1)

		// Reusing one server-prepared statement must report the current batch's ID.
		func() {
			stmt, err := conn.PrepareContext(ctx, "insert into bulk(v) values (?), (?)")
			require.NoError(t, err)
			defer stmt.Close()
			for _, want := range []int64{4, 6} {
				res, err := stmt.ExecContext(ctx, want, want+1)
				require.NoError(t, err)
				checkID(res, want)
			}
		}()
		var count, last int64
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*), max(id) from bulk where id = v").Scan(&count, &last))
		require.Equal(t, int64(7), count)
		require.Equal(t, int64(7), last)

		// A reused COM_QUERY process clears generated IDs before each statement.
		var ids []int64
		require.NoError(t, conn.Raw(func(dc any) error {
			res, err := dc.(driver.ExecerContext).ExecContext(ctx,
				"insert into bulk(v) values (8), (9); insert into bulk values (100,100)", nil)
			if err != nil {
				return err
			}
			ids = res.(mysql.Result).AllLastInsertIds()
			return nil
		}))
		require.Equal(t, []int64{8, 100}, ids)
		require.Equal(t, int64(8), lastID(conn))
		other, err := db.Conn(ctx)
		require.NoError(t, err)
		defer other.Close()
		require.Zero(t, lastID(other))

		internal := testutils.GetSQLExecutor(cn)
		result, err := internal.Exec(ctx, "insert into bulk(v) values (101), (102)", executor.Options{}.WithDatabase(name))
		require.NoError(t, err)
		defer result.Close()
		var first uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select id from bulk where v = 101").Scan(&first))
		require.Equal(t, first, result.LastInsertID)
		require.Equal(t, int64(8), lastID(conn))

		// The first generated candidate can be discarded by IGNORE and ODKU.
		// The client must receive the stored key in either input order.
		for _, variant := range []struct{ prefix, suffix, table string }{
			{prefix: "insert ignore", table: "ignore_id"},
			{prefix: "insert", suffix: " on duplicate key update marker = marker", table: "odku_id"},
		} {
			exec("create table " + variant.table + "(id bigint auto_increment primary key, v int unique, marker int default 0)")
			exec("insert into " + variant.table + "(v) values (1)")
			res := exec(variant.prefix + " into " + variant.table + "(v) values (1), (2)" + variant.suffix)
			var stored int64
			require.NoError(t, conn.QueryRowContext(ctx, "select id from "+variant.table+" where v = 2").Scan(&stored))
			require.Equal(t, int64(3), stored)
			checkID(res, stored)

			res = exec(variant.prefix + " into " + variant.table + "(v) values (3), (4), (1)" + variant.suffix)
			require.NoError(t, conn.QueryRowContext(ctx, "select id from "+variant.table+" where v = 3").Scan(&stored))
			checkID(res, stored)
			// All ignored or unchanged rows leave the session register alone.
			res = exec(variant.prefix + " into " + variant.table + "(v) values (1)" + variant.suffix)
			id, err := res.LastInsertId()
			require.NoError(t, err)
			require.Zero(t, id)
			require.Equal(t, stored, lastID(conn))
			if variant.suffix != "" {
				res = exec("insert into odku_id(v) values (1) on duplicate key update marker = marker + 1")
				id, err = res.LastInsertId()
				require.NoError(t, err)
				require.Equal(t, int64(1), id)
				require.Equal(t, stored, lastID(conn))
			}
			res = exec(variant.prefix + " into " + variant.table + "(id,v) values (null,1),(90,5),(null,6)" + variant.suffix)
			checkID(res, 91)
			res = exec(variant.prefix + " into " + variant.table + "(id,v) values (null,1),(100,7)" + variant.suffix)
			id, err = res.LastInsertId()
			require.NoError(t, err)
			require.Equal(t, int64(100), id)
			require.Equal(t, int64(91), lastID(conn))
		}

		exec("create table repl(id bigint auto_increment primary key,v int unique)")
		checkID(exec("replace into repl(v) values (1),(2)"), 1)
		res := exec("replace into repl(id,v) values (2,3)")
		id, err := res.LastInsertId()
		require.NoError(t, err)
		require.Equal(t, int64(2), id)
		require.Equal(t, int64(1), lastID(conn))
		res = exec("replace into repl(id,v) values (4,4),(9,9)")
		id, err = res.LastInsertId()
		require.NoError(t, err)
		require.Equal(t, int64(9), id)
		require.Equal(t, int64(1), lastID(conn))
	})
}

func TestBulkInsertFirstGeneratedIDMultiCN(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(query string) sql.Result {
			t.Helper()
			res, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
			return res
		}
		name := strings.ToLower(testutils.GetDatabaseName(t))
		exec("create database " + name)
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := db.ExecContext(cleanup, "drop database "+name)
			require.NoError(t, err)
		}()
		exec("use " + name)
		exec("create table source(v bigint primary key)")
		exec("create table target(id bigint auto_increment primary key, v bigint)")
		// One full block per CN is sufficient to distribute the scan and writes.
		exec("insert into source select result from generate_series(1,24576) g")
		exec("select mo_ctl('dn','flush','" + name + ".source')")
		exec("analyze table source")
		cluster := clusterservice.GetMOCluster(cn.ServiceID())
		refresher, ok := cluster.(clusterservice.AuthoritativeRefresher)
		require.True(t, ok)
		require.NoError(t, refresher.Refresh(ctx))
		var cnCount int
		cluster.GetCNService(clusterservice.NewSelector(), func(metadata.CNService) bool { cnCount++; return true })
		require.GreaterOrEqual(t, cnCount, 2)

		oldForce := plan.GetForceScanOnMultiCN()
		plan.SetForceScanOnMultiCN(true)
		defer plan.SetForceScanOnMultiCN(oldForce)
		res := exec("insert into target(v) select v from source")
		wireID, err := res.LastInsertId()
		require.NoError(t, err)
		var sqlID, minID, count, distinct int64
		require.NoError(t, conn.QueryRowContext(ctx, "select last_insert_id()").Scan(&sqlID))
		require.NoError(t, conn.QueryRowContext(ctx, "select min(id), count(*), count(distinct v) from target").Scan(&minID, &count, &distinct))
		require.Positive(t, wireID)
		require.Equal(t, minID, wireID)
		require.Equal(t, minID, sqlID)
		require.Equal(t, int64(24576), count)
		require.Equal(t, count, distinct)

		// A discarded candidate from any scope must not win the statement.
		exec("create table ignored(id bigint auto_increment primary key, v bigint unique)")
		exec("insert into ignored(v) values (1), (8193), (16385)")
		res = exec("insert ignore into ignored(v) select v from source")
		wireID, err = res.LastInsertId()
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select last_insert_id()").Scan(&sqlID))
		require.NoError(t, conn.QueryRowContext(ctx, "select min(id), count(*), count(distinct v) from ignored where v not in (1,8193,16385)").Scan(&minID, &count, &distinct))
		require.Equal(t, int64(24573), count)
		require.Equal(t, count, distinct)
		require.Equal(t, minID, wireID)
		require.Equal(t, minID, sqlID)
	})
}
