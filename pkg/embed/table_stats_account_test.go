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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/stretchr/testify/require"
)

// The statistics job must describe the tables of an account that this CN does
// not have in its catalog cache, and must not load the account for this.
func TestTableStatsDoesNotLoadAccounts(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn0, err := c.GetCNService(0)
		require.NoError(t, err)
		open := func(user string) *sql.DB {
			db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, cn0.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, err)
			t.Cleanup(func() { db.Close() })
			return db
		}
		exec := func(db *sql.DB, q string) {
			t.Helper()
			_, err := db.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		sys := open("dump")
		exec(sys, "create account stats36589 admin_name 'admin' identified by '111'")
		defer func() {
			if _, err := sys.ExecContext(context.WithoutCancel(ctx), "drop account if exists stats36589"); err != nil {
				t.Error(err)
			}
		}()
		tenant := open("stats36589#admin#accountadmin")
		exec(tenant, "create database d")
		exec(tenant, "create table d.with_key (a int, b int, k varchar(20) primary key)")
		exec(tenant, "create table d.no_key (a int)")
		exec(tenant, "create view d.v as select a from d.no_key")
		var account uint32
		var db uint64
		ids := make(map[string]uint64)
		rows, err := sys.QueryContext(ctx, "select account_id, reldatabase_id, relname, rel_id from mo_catalog.mo_tables where reldatabase = 'd'"+
			" and account_id = (select account_id from mo_catalog.mo_account where account_name = 'stats36589')")
		require.NoError(t, err)
		defer rows.Close()
		for rows.Next() {
			var name string
			var id uint64
			require.NoError(t, rows.Scan(&account, &db, &name, &id))
			ids[name] = id
		}
		require.NoError(t, rows.Err())
		require.Len(t, ids, 3)

		// The tenant used only the first CN.
		cn1, err := c.GetCNService(1)
		require.NoError(t, err)
		eng := cn1.RawService().(cnservice.Service).GetEngine().(*disttae.Engine)
		loaded := func() bool {
			pin, ok := eng.GetLatestCatalogCache().TryAcquireAccount(account)
			if ok {
				pin.Release()
			}
			return ok
		}
		type table struct {
			account, db, id    int64
			name, dbName, kind string
			key                int
		}
		describe := func() (found []table) {
			var to, oldest types.TS
			err := disttae.GetChangedTableList(ctx, "", eng, nil, nil, nil,
				[]timestamp.Timestamp{{PhysicalTime: 1}, {PhysicalTime: 2}}, &to, &oldest, cmd_util.CollectChanged,
				func(account, db, id int64, name, dbName, kind string, key int, _ types.TS) {
					found = append(found, table{account, db, id, name, dbName, kind, key})
				},
				func(_ context.Context, _ txn.TxnMeta, _ *cmd_util.GetChangedTableListReq, resp *cmd_util.GetChangedTableListResp) (func(), error) {
					// Only the first and the last name a table with statistics:
					// the others have a wrong database, a wrong account, and a view.
					resp.AccIds = []uint64{uint64(account), uint64(account), uint64(account) + 1, uint64(account), uint64(account)}
					resp.DatabaseIds = []uint64{db, db + 1, db, db, db}
					resp.TableIds = []uint64{ids["no_key"], ids["with_key"], ids["with_key"], ids["v"], ids["with_key"]}
					return nil, nil
				})
			require.NoError(t, err)
			return found
		}

		// This CN may apply the logtail of the DDL a little later.
		want := []table{
			{int64(account), int64(db), int64(ids["no_key"]), "no_key", "d", "r", -1},
			{int64(account), int64(db), int64(ids["with_key"]), "with_key", "d", "r", 2},
		}
		require.False(t, loaded(), "the account must start out of the cache")
		read := describe()
		for len(read) != len(want) {
			time.Sleep(50 * time.Millisecond)
			read = describe()
		}
		require.False(t, loaded(), "statistics must not load an account")

		pin, err := eng.GetLatestCatalogCache().AcquireAccount(ctx, account)
		require.NoError(t, err)
		defer pin.Release()
		require.Equal(t, describe(), read, "the cache and the catalog tables must agree")
		want[0].key = read[0].key // the hidden key of a table without one
		require.Equal(t, want, read)
	})
}
