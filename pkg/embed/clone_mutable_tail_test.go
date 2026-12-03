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

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Use an exclusive cluster for the restart. The restart is part of the persistence
// oracle: inline rows and deletes must survive WAL recovery like ordinary DML.
func TestDataBranchDatabaseMutableTail(t *testing.T) {
	// Preserve cross-CN coverage with an exclusive fixture. Its data directory
	// survives the restart and is removed after the final Close.
	cluster, err := startBasicCluster(t.Context(), WithCNCount(2), WithDataPath(t.TempDir()))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	beforeRestart, cancelBeforeRestart := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancelBeforeRestart()
	open := func(index int) *sql.DB {
		cn, err := cluster.GetCNService(index)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	source, target := open(0), open(1)
	exec := func(ctx context.Context, db *sql.DB, query string) {
		t.Helper()
		_, err := db.ExecContext(ctx, query)
		require.NoError(t, err, query)
	}
	for _, query := range []string{
		"create database clone_tail_source",
		"create table clone_tail_source.parent (ID int primary key, V varchar(32), key ix_v(V))",
		"create table clone_tail_source.child (id int primary key, parent_id int, foreign key(parent_id) references clone_tail_source.parent(id))",
		"create table clone_tail_source.heap (v varchar(32))",
		"insert into clone_tail_source.parent values (1,'alpha'),(2,'beta'),(3,'gamma')",
		"insert into clone_tail_source.child values (1,1),(2,2),(3,3)",
		"insert into clone_tail_source.heap values ('alpha'),('beta')",
		"create view clone_tail_source.visible as select id,v from clone_tail_source.parent",
		"select mo_ctl('dn','flush','clone_tail_source.parent')",
		"select mo_ctl('dn','flush','clone_tail_source.child')",
		"select mo_ctl('dn','flush','clone_tail_source.heap')",
		"create snapshot clone_tail_snapshot for database clone_tail_source",
		"delete from clone_tail_source.child where id=2",
		"delete from clone_tail_source.parent where id=2",
		"update clone_tail_source.parent set v='changed' where id=1",
		"insert into clone_tail_source.parent values (4,'delta')",
		"insert into clone_tail_source.child values (4,4)",
		"delete from clone_tail_source.heap where v='beta'",
		"insert into clone_tail_source.heap values ('delta')",
		"create snapshot clone_tail_rows_snapshot for database clone_tail_source",
	} {
		exec(beforeRestart, source, query)
	}
	exec(beforeRestart, target, "data branch create database clone_tail_now from clone_tail_source")
	exec(beforeRestart, target, "data branch create database clone_tail_history from clone_tail_source{snapshot='clone_tail_snapshot'}")
	assertRows := func(ctx context.Context, db *sql.DB) {
		t.Helper()
		for _, database := range []string{"clone_tail_now", "clone_tail_history"} {
			func() {
				rows, err := db.QueryContext(ctx, "select t.relname,s.table_name,s.kind,s.level,b.level,s.account_name,s.database_name,"+
					"s.obj_id=b.p_table_id,b.p_table_id=p.rel_id,s.ts=b.clone_ts "+
					"from mo_catalog.mo_tables t join mo_catalog.mo_branch_metadata b on b.table_id=t.rel_id "+
					"join mo_catalog.mo_snapshots s on s.sname=concat('__mo_branch_',t.rel_id) "+
					"join mo_catalog.mo_tables p on p.rel_id=b.p_table_id "+
					"where t.reldatabase=? and t.relname in ('child','heap','parent') order by t.relname", database)
				require.NoError(t, err)
				defer rows.Close()
				var got []string
				for rows.Next() {
					var name, original, kind, snapshotLevel, branchLevel, account, sourceDB string
					var sameParent, resolvesParent, sameTimestamp bool
					require.NoError(t, rows.Scan(&name, &original, &kind, &snapshotLevel, &branchLevel, &account, &sourceDB,
						&sameParent, &resolvesParent, &sameTimestamp))
					require.True(t, sameParent && resolvesParent && sameTimestamp, database+"."+name)
					got = append(got, fmt.Sprintf("%s:%s:%s:%s:%s:%s:%s", name, original, kind, snapshotLevel, branchLevel, account, sourceDB))
				}
				require.NoError(t, rows.Err())
				require.Equal(t, []string{
					"child:child:branch:table:database:sys:clone_tail_source",
					"heap:heap:branch:table:database:sys:clone_tail_source",
					"parent:parent:branch:table:database:sys:clone_tail_source",
				}, got)
			}()
		}
		for _, test := range []struct{ query, want string }{
			{"select group_concat(concat(id,':',v) order by id separator ',') from clone_tail_now.parent", "1:changed,3:gamma,4:delta"},
			{"select group_concat(concat(id,':',parent_id) order by id separator ',') from clone_tail_now.child", "1:1,3:3,4:4"},
			{"select group_concat(v order by id separator ',') from clone_tail_now.visible", "changed,gamma,delta"},
			{"select group_concat(concat(id,':',v) order by id separator ',') from clone_tail_history.parent", "1:alpha,2:beta,3:gamma"},
			{"select group_concat(concat(id,':',parent_id) order by id separator ',') from clone_tail_history.child", "1:1,2:2,3:3"},
			{"select group_concat(v order by v separator ',') from clone_tail_now.heap", "alpha,delta"},
			{"select group_concat(v order by v separator ',') from clone_tail_history.heap", "alpha,beta"},
		} {
			var actual string
			require.NoError(t, db.QueryRowContext(ctx, test.query).Scan(&actual), test.query)
			require.Equal(t, test.want, actual, test.query)
		}
		var id int
		require.NoError(t, db.QueryRowContext(ctx,
			"select id from clone_tail_now.parent force index(ix_v) where v='changed'").Scan(&id))
		require.Equal(t, 1, id)
	}
	assertRows(beforeRestart, source)
	cancelBeforeRestart()
	require.NoError(t, source.Close())
	require.NoError(t, target.Close())
	require.NoError(t, cluster.Close())
	require.NoError(t, cluster.Start())
	source = open(0)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	assertRows(ctx, source)

	// Startup can observe a HAKeeper shard before the restarted CN's write
	// route is usable. Refresh the same cluster snapshot a transaction reads.
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	const routeTimeout = time.Minute
	routeCtx, cancelRoute := context.WithTimeout(ctx, routeTimeout)
	defer cancelRoute()
	topology, err := clusterservice.GetMOClusterWithContext(routeCtx, cn.ServiceID())
	require.NoError(t, err)
	refresher, ok := topology.(clusterservice.AuthoritativeRefresher)
	require.True(t, ok, "embedded CN must support synchronous topology refresh")
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		if !assert.NoError(check, refresher.Refresh(routeCtx)) {
			return
		}
		stores, err := clusterservice.GetAllTNServicesWithContext(routeCtx, topology)
		if assert.NoError(check, err) && assert.Len(check, stores, 1) {
			assert.NotEmpty(check, stores[0].Shards, "CN %s has no reported TN shard", cn.ServiceID())
		}
	}, routeTimeout, 250*time.Millisecond)
	cancelRoute()

	func() {
		tx, err := source.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx, "insert into clone_tail_source.heap values ('prior transaction write')")
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, "data branch create database clone_tail_aborted from clone_tail_source")
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
	}()

	var remains bool
	require.NoError(t, source.QueryRowContext(ctx,
		"select exists(select 1 from mo_catalog.mo_database where datname='clone_tail_aborted')").Scan(&remains))
	require.False(t, remains, "rollback must not publish a partly cloned database")
	require.NoError(t, source.QueryRowContext(ctx,
		"select exists(select 1 from clone_tail_source.heap where v='prior transaction write')").Scan(&remains))
	require.False(t, remains, "clone must not commit earlier writes in an explicit transaction")
	// Mutating the clone must not alter the shared source or its history.
	exec(ctx, source, "update clone_tail_now.parent set v='target-only' where id=1")
	var value string
	require.NoError(t, source.QueryRowContext(ctx, "select v from clone_tail_source.parent where id=1").Scan(&value))
	require.Equal(t, "changed", value)
	require.NoError(t, source.QueryRowContext(ctx, "select v from clone_tail_history.parent where id=1").Scan(&value))
	require.Equal(t, "alpha", value)
	_, err = source.ExecContext(ctx, "insert into clone_tail_now.child values (9,999)")
	require.Error(t, err, "clone-local foreign keys must still reject a missing parent")
	exec(ctx, source, "restore database sys.clone_tail_source{snapshot='clone_tail_rows_snapshot'}")
	var restored string
	require.NoError(t, source.QueryRowContext(ctx,
		"select group_concat(concat(id,':',v) order by id separator ',') from clone_tail_source.parent").Scan(&restored))
	require.Equal(t, "1:changed,3:gamma,4:delta", restored)
	// The catalog's composite key predates later-added columns, so its
	// source and recreated destination have different physical column orders.
	exec(ctx, source, "data branch create table clone_tail_now.catalog_columns from mo_catalog.mo_columns")
	var catalogType, clonedType string
	query := "select concat(hex(atttyp),':',attr_has_generated,':',ifnull(hex(attr_generated),'NULL')) from %s " +
		"where att_database='mo_catalog' and att_relname='mo_tables' and attname='relname'"
	require.NoError(t, source.QueryRowContext(ctx, fmt.Sprintf(query, "mo_catalog.mo_columns")).Scan(&catalogType))
	require.NoError(t, source.QueryRowContext(ctx, fmt.Sprintf(query, "clone_tail_now.catalog_columns")).Scan(&clonedType))
	require.Equal(t, catalogType, clonedType)
}
