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
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	veccache "github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	"github.com/stretchr/testify/require"
)

func TestBranchFulltext2InheritedDeleteAfterCacheClear(t *testing.T) {
	cluster, err := startBasicCluster(t.Context(), WithCNCount(1), WithDataPath(t.TempDir()))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, ok := iscp.GetExecutorRuntime(cn.ServiceID())
		return ok
	}, 30*time.Second, 100*time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	exec := func(query string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, query)
		require.NoError(t, err, query)
	}
	exec("create database branch_fulltext2_delete")
	exec("use branch_fulltext2_delete")
	exec("set experimental_fulltext2_index = 1")
	exec("create table src (id bigint primary key, body text not null, tag int not null)")
	exec("insert into src values (1, 'alpha inherited row', 10), (2, 'beta retained row', 20)")
	exec("create fulltext2 index ft on src(body) include(tag) force_sync")

	// Hold job discovery so the copied INSERT and its DELETE share a range.
	// The executor must stay registered for the branch DDL to drain its seed job.
	func() {
		if fault.Enable() {
			defer fault.Disable()
		}
		remove, err := objectio.InjectCDCExecutor("applyISCPLog")
		require.NoError(t, err)
		defer func() {
			removed, err := remove()
			require.NoError(t, err)
			require.True(t, removed)
		}()

		exec("data branch create table leaf from src")
		exec("begin")
		exec("delete from leaf where id = 1")
		exec("insert into leaf values (3, 'alpha branch new', 30)")
		exec("commit")
	}()
	target := fulltext2CDCTarget(cn.RawService().(cnservice.Service))
	waitFulltext2CDC(t, cluster, target, conn, "leaf", "ft")

	var indexTable string
	require.NoError(t, conn.QueryRowContext(ctx, `select distinct index_table_name from mo_catalog.mo_indexes
		where name = 'ft' and algo_table_type = 'ftv2_index' and table_id =
		(select rel_id from mo_catalog.mo_tables where reldatabase = database() and relname = 'leaf')`).Scan(&indexTable))
	defer veccache.Cache.Remove(indexTable)

	assertMatch := func(ctx context.Context, projection, expected string) {
		t.Helper()
		query := "select id, " + projection + " from leaf where match(body) against('alpha' in boolean mode)"
		rows, err := conn.QueryContext(ctx, query)
		require.NoError(t, err)
		defer rows.Close()
		require.True(t, rows.Next(), query)
		var id int64
		var value string
		require.NoError(t, rows.Scan(&id, &value))
		require.Equal(t, int64(3), id, query)
		require.Equal(t, expected, value, query)
		require.False(t, rows.Next(), query)
		require.NoError(t, rows.Err())
	}

	assertMatch(ctx, "tag", "30")
	assertMatch(ctx, "body", "alpha branch new")
	cancel()
	_, cached := veccache.Cache.IndexMap.Load(indexTable)
	require.True(t, cached)
	veccache.Cache.Remove(indexTable)
	_, cached = veccache.Cache.IndexMap.Load(indexTable)
	require.False(t, cached)

	reloadCtx, cancelReload := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancelReload()
	assertMatch(reloadCtx, "tag", "30")
	assertMatch(reloadCtx, "body", "alpha branch new")
}
