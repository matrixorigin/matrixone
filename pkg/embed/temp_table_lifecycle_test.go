// Copyright 2021-2024 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIndexedTempTablesFollowSessionOwner(t *testing.T) {
	cluster, err := startBasicCluster(t.Context(), WithCNCount(1), WithDataPath(t.TempDir()))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	// Cluster startup has its own lifetime; give the SQL lifecycle checks a
	// full deadline even when a loaded runner takes longer to initialize.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)

	sqlExec := cn.RawService().(cnservice.Service).GetSQLExecutor()
	opts := executor.Options{}.WithAccountID(0)
	res, err := sqlExec.Exec(ctx, "create database temp_lifecycle", opts.WithWaitCommittedLogApplied())
	res.Close()
	require.NoError(t, err)

	dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port)
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	db.SetMaxIdleConns(0)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	var connID uint32
	require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&connID))
	createTables := func() {
		t.Helper()
		for _, statement := range []string{
			"use temp_lifecycle",
			"create temporary table plain (id int primary key)",
			"create temporary table indexed (id int primary key, v int, tag int, unique key inline_idx (v))",
			"create index standalone_idx on indexed (tag)",
			"insert into indexed values (1, 5, 9)",
		} {
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, "%s", statement)
		}
		var id int
		require.NoError(t, conn.QueryRowContext(ctx, "select id from indexed where tag = 9").Scan(&id))
		require.Equal(t, 1, id)
	}
	waitForCatalogCount := func(want int64) {
		t.Helper()
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			queryCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			// Count all physical relations, including index catalog entries.
			result, err := sqlExec.Exec(queryCtx,
				"select count(1) from mo_catalog.mo_tables where reldatabase = 'temp_lifecycle'",
				opts)
			defer result.Close()
			if !assert.NoError(check, err) {
				return
			}
			count := int64(-1)
			result.ReadRows(func(_ int, cols []*vector.Vector) bool {
				count = executor.GetFixedRows[int64](cols[0])[0]
				return false
			})
			assert.Equal(check, want, count)
		}, 15*time.Second, 100*time.Millisecond)
	}

	createTables()
	// The catalog contains both owner tables and both physical index tables.
	waitForCatalogCount(4)

	// The generated physical names collide across these databases. Dropping a
	// physical owner must not unregister the other database's temporary table.
	for _, statement := range []string{
		"create database temp_collision_a_b",
		"create database temp_collision_a",
		"create table temp_collision_a.b_c (id int)",
		"insert into temp_collision_a.b_c values (99)",
		"create temporary table temp_collision_a_b.c (id int)",
		"create temporary table temp_collision_a.b_c (id int)",
		"insert into temp_collision_a.b_c values (22)",
	} {
		_, err := conn.ExecContext(ctx, statement)
		require.NoError(t, err, "%s", statement)
	}
	var physicalName string
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		result, err := sqlExec.Exec(ctx,
			"select relname from mo_catalog.mo_tables where reldatabase = 'temp_collision_a_b'", opts)
		defer result.Close()
		if !assert.NoError(check, err) {
			return
		}
		result.ReadRows(func(rows int, cols []*vector.Vector) bool {
			if rows > 0 {
				physicalName = cols[0].GetStringAt(0)
			}
			return false
		})
		assert.NotEmpty(check, physicalName)
	}, 15*time.Second, 100*time.Millisecond)
	_, err = conn.ExecContext(ctx, "drop table temp_collision_a_b.`"+physicalName+"`")
	require.NoError(t, err)
	var collisionValue int
	require.NoError(t, conn.QueryRowContext(ctx, "select id from temp_collision_a.b_c").Scan(&collisionValue))
	require.Equal(t, 22, collisionValue)
	_, err = conn.ExecContext(ctx, "drop table temp_collision_a.b_c")
	require.NoError(t, err)
	require.NoError(t, conn.QueryRowContext(ctx, "select id from temp_collision_a.b_c").Scan(&collisionValue))
	require.Equal(t, 99, collisionValue)
	for _, statement := range []string{
		"create temporary table temp_collision_a_b.c (id int)",
		"create temporary table temp_collision_a.b_c (id int)",
	} {
		_, err := conn.ExecContext(ctx, statement)
		require.NoError(t, err, "%s", statement)
	}
	queryClient, err := qclient.NewQueryClient(cn.ServiceID(), morpc.Config{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, queryClient.Close()) })
	moCluster := clusterservice.GetMOCluster(cn.ServiceID())
	var queryAddress string
	require.Eventually(t, func() bool {
		moCluster.GetCNService(clusterservice.NewServiceIDSelector(cn.ServiceID()), func(node metadata.CNService) bool {
			queryAddress = node.QueryAddress
			return false
		})
		return queryAddress != ""
	}, 15*time.Second, 100*time.Millisecond)
	req := queryClient.NewRequest(query.CmdMethod_ResetSession)
	req.ResetSessionRequest = &query.ResetSessionRequest{ConnID: connID}
	resp, err := queryClient.SendMessage(ctx, queryAddress, req)
	require.NoError(t, err)
	require.NotNil(t, resp)
	defer queryClient.Release(resp)
	require.True(t, resp.GetResetSessionResponse().GetSuccess())
	waitForCatalogCount(0)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		result, err := sqlExec.Exec(ctx, "select count(1) from mo_catalog.mo_tables "+
			"where reldatabase in ('temp_collision_a_b', 'temp_collision_a') and relname <> 'b_c'", opts)
		defer result.Close()
		if !assert.NoError(check, err) {
			return
		}
		count := int64(-1)
		result.ReadRows(func(_ int, cols []*vector.Vector) bool {
			count = executor.GetFixedRows[int64](cols[0])[0]
			return false
		})
		assert.Zero(check, count)
	}, 15*time.Second, 100*time.Millisecond)
	// The permanent table becomes visible again after reset removes both
	// colliding temporary owners.
	require.NoError(t, conn.QueryRowContext(ctx, "select id from temp_collision_a.b_c").Scan(&collisionValue))
	require.Equal(t, 99, collisionValue)

	var reusedConnID uint32
	require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&reusedConnID))
	require.Equal(t, connID, reusedConnID)
	createTables()
	waitForCatalogCount(4)
	require.NoError(t, conn.Close())
	waitForCatalogCount(0)
}
