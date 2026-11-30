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

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

func TestLockCapacityKeepsOriginalScope(t *testing.T) {
	t.Run("one-range", func(t *testing.T) { testLockCapacity(t, 1, 1, 2) })
	t.Run("small-pool", func(t *testing.T) { testLockCapacity(t, 1, 4, 4) })
	t.Run("row-limit-at-capacity", func(t *testing.T) { testLockCapacity(t, 128, 128, 128) })
}

func testLockCapacity(t *testing.T, rowLimit, keyLimit, capacity int) {
	t.Helper()
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1), embed.WithPreStart(func(s embed.ServiceOperator) {
		if s.ServiceType() == metadata.ServiceType_CN {
			s.Adjust(func(cfg *embed.ServiceConfig) {
				cfg.CN.Frontend.SkipCheckUser = false
				cfg.CN.LockService.MaxLockRowCount = toml.ByteSize(rowLimit)
				cfg.CN.LockService.MaxFixedSliceSize = toml.ByteSize(keyLimit)
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	require.NoError(t, waitSystemBootstrap(ctx, db))
	execSQLRequire(t, ctx, db, "create database capacity_scope")
	execSQLRequire(t, ctx, db, "create table capacity_scope.t (id int primary key)")
	execSQLRequire(t, ctx, db, fmt.Sprintf("insert into capacity_scope.t select result from generate_series(0, %d) g", capacity+1))

	// This key is outside every row requested by the reader. An implicit
	// table-range retry would wait for this transaction.
	blocker, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer blocker.Rollback()
	var id int
	require.NoError(t, blocker.QueryRowContext(ctx, "select id from capacity_scope.t where id = 0 for update").Scan(&id))

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	reader, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer reader.Rollback()
	// NOWAIT keeps the fill operation on exact keys regardless of estimates.
	rows, err := reader.QueryContext(ctx, fmt.Sprintf("select id from capacity_scope.t where id between 1 and %d order by id for share nowait", capacity))
	require.NoError(t, err)
	defer rows.Close()
	for key := 1; key <= capacity; key++ {
		require.True(t, rows.Next(), "missing row %d: %v", key, rows.Err())
		require.NoError(t, rows.Scan(&id))
		require.Equal(t, key, id)
	}
	require.False(t, rows.Next())
	require.NoError(t, rows.Err())

	limitCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	err = reader.QueryRowContext(limitCtx, fmt.Sprintf("select id from capacity_scope.t where id = %d for update", capacity+1)).Scan(&id)
	stop()
	var sqlErr *mysql.MySQLError
	require.ErrorAs(t, err, &sqlErr)
	require.Equal(t, uint16(20707), sqlErr.Number)
	require.Contains(t, sqlErr.Message, "lock bookkeeping capacity")
	require.NoError(t, reader.Rollback())

	// A new transaction on the same connection can now lock a previously
	// retained row while the unrelated holder remains active.
	checkCtx, finish := context.WithTimeout(ctx, 5*time.Second)
	defer finish()
	require.NoError(t, conn.QueryRowContext(checkCtx, "select id from capacity_scope.t where id = 1 for update").Scan(&id))
	require.Equal(t, 1, id)
}
