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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/stretchr/testify/require"
)

// An account with many tables is not loaded into the catalog cache as a whole.
// Statements must work the same on tables that the cache does not have yet.
func TestLargeAccountLoadsTablesOnDemand(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		open := func(n int, user string) *sql.DB {
			cn, err := c.GetCNService(n)
			require.NoError(t, err)
			db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			t.Cleanup(func() { db.Close() })
			return db
		}
		exec := func(db *sql.DB, q string) {
			t.Helper()
			_, err := db.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		number := func(db *sql.DB, q string) (n int) {
			t.Helper()
			require.NoError(t, db.QueryRowContext(ctx, q).Scan(&n), q)
			return n
		}
		sys := open(0, "dump")
		exec(sys, "create account large36589 admin_name 'admin' identified by '111'")
		defer func() {
			if _, err := sys.ExecContext(context.WithoutCancel(ctx), "drop account if exists large36589"); err != nil {
				t.Error(err)
			}
		}()
		const tenant = "large36589#admin#accountadmin"
		first := open(0, tenant)
		exec(first, "create database d")
		exec(first, "create table d.parent (id int primary key)")
		exec(first, "create table d.child (id int primary key, s varchar(20), p int, key (s), foreign key (p) references d.parent (id))")
		exec(first, "create table d.auto (id int auto_increment primary key, v int)")
		exec(first, "create view d.v as select s from d.child")
		exec(first, "insert into d.parent values (1)")
		exec(first, "insert into d.child values (1, 'one', 1), (2, 'two', 1)")
		account := uint32(number(sys, "select account_id from mo_catalog.mo_account where account_name = 'large36589'"))

		// Only the second CN has a low limit, and this account is new to it.
		cn, err := c.GetCNService(1)
		require.NoError(t, err)
		cc := cn.RawService().(cnservice.Service).GetEngine().(*disttae.Engine).GetLatestCatalogCache()
		whole := cc.MaxWholeAccountTables()
		cc.SetMaxWholeAccountTables(3)
		defer cc.SetMaxWholeAccountTables(whole)
		second := open(1, tenant)
		require.Eventually(t, func() bool {
			var n int
			return second.QueryRowContext(ctx, "select count(*) from d.child").Scan(&n) == nil && n == 2
		}, time.Minute, 50*time.Millisecond)
		pin, ok := cc.TryAcquireAccount(account)
		require.True(t, ok)
		defer pin.Release()
		require.True(t, pin.Partial())
		known := func(table string) bool {
			db := number(sys, fmt.Sprintf("select dat_id from mo_catalog.mo_database where account_id = %d and datname = 'd'", account))
			return cc.GetTableByName(account, uint64(db), table) != nil
		}
		require.True(t, known("child"))
		require.False(t, known("auto"))

		require.Equal(t, 2, number(second, "select id from d.child where s = 'two'"), "uses the index table")
		require.Equal(t, 1, number(second, "select count(*) from d.v where s = 'one'"))
		require.Equal(t, 4, number(second, "select count(*) from information_schema.tables where table_schema = 'd'"))
		_, err = second.ExecContext(ctx, "insert into d.child values (3, 'three', 9)")
		require.Error(t, err, "there is no such parent")
		exec(second, "insert into d.auto (v) values (7)")
		require.Equal(t, 7, number(second, "select v from d.auto"))
		require.ErrorContains(t, second.QueryRowContext(ctx, "select * from d.missing").Scan(new(int)), "missing")
		exec(second, "create table if not exists d.child (x int)")

		// DDL on both CNs, on tables that the second one has and has not used.
		exec(first, "alter table d.child add column extra int default 5")
		exec(first, "alter table d.auto rename to auto2")
		exec(first, "create table d.late (a int)")
		exec(first, "insert into d.late values (42)")
		require.Eventually(t, func() bool {
			var n int
			return second.QueryRowContext(ctx, "select a from d.late").Scan(&n) == nil && n == 42
		}, time.Minute, 50*time.Millisecond)
		require.Equal(t, 10, number(second, "select sum(extra) from d.child"))
		require.Equal(t, 1, number(second, "select count(*) from d.auto2"))
		require.Error(t, second.QueryRowContext(ctx, "select count(*) from d.auto").Scan(new(int)))
		exec(second, "drop table d.late")
		exec(second, "create table d.late (b varchar(10))")
		exec(second, "insert into d.late values ('x')")
		require.Equal(t, 1, number(second, "select count(b) from d.late"))
		exec(second, "drop database d")
		require.Zero(t, number(second, "select count(*) from mo_catalog.mo_tables where reldatabase = 'd'"))
	})
}
