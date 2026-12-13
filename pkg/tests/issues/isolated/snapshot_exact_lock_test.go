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

	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func startSnapshotLockCluster(t *testing.T, cnCount int, configs ...lockservice.Config) embed.Cluster {
	t.Helper()
	nextCN := 0
	cluster, err := embed.StartTestCluster(embed.WithCNCount(cnCount), embed.WithPreStart(func(s embed.ServiceOperator) {
		if s.ServiceType() == metadata.ServiceType_CN {
			locks := configs[nextCN]
			nextCN++
			s.Adjust(func(cfg *embed.ServiceConfig) {
				cfg.CN.LockService.MaxLockRowCount = locks.MaxLockRowCount
				cfg.CN.LockService.MaxFixedSliceSize = locks.MaxFixedSliceSize
				cfg.CN.LockService.EnableRemoteLocalProxy = locks.EnableRemoteLocalProxy
				cfg.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", cfg.CN.Frontend.Port)
				cfg.CN.Frontend.SkipCheckUser = false
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	return cluster
}

func openSnapshotLockSQL(t *testing.T, cluster embed.Cluster, index int) (*sql.DB, string) {
	t.Helper()
	cn, err := cluster.GetCNService(index)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db, cn.ServiceID()
}

// A different CN can pick a snapshot before the writer's commit is applied.
func waitSnapshotLockCommit(t *testing.T, cluster embed.Cluster, writerIndex, readerIndex int) {
	t.Helper()
	writer, err := cluster.GetCNService(writerIndex)
	require.NoError(t, err)
	reader, err := cluster.GetCNService(readerIndex)
	require.NoError(t, err)

	commit := writer.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
	require.False(t, commit.IsEmpty())
	testutils.WaitLogtailApplied(t, commit, reader)
}

func TestSnapshotSharedReadPreservesExactKeysAcrossLockBatches(t *testing.T) {
	locks := lockservice.Config{MaxLockRowCount: 2, EnableRemoteLocalProxy: true}
	cluster := startSnapshotLockCluster(t, 1, locks, locks)
	owner, ownerID := openSnapshotLockSQL(t, cluster, 0)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	exec := func(stmt string) {
		t.Helper()
		_, err := owner.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	exec("create database shared_read")
	exec("create table shared_read.items (id int primary key, v int)")
	exec("insert into shared_read.items values (1,7)")
	for _, name := range []string{"shared_read_a", "shared_read_gap", "shared_read_m", "shared_read_z"} {
		exec("create snapshot " + name + " for database shared_read")
	}
	var tableID uint64
	require.NoError(t, owner.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables "+
		"where account_id=0 and reldatabase='mo_catalog' and relname='mo_snapshots'").Scan(&tableID))
	service := lockservice.GetLockServiceByServiceID(ownerID)
	bind, err := service.GetLockTableBind(0, tableID)
	require.NoError(t, err)
	require.Equal(t, service.GetServiceID(), bind.ServiceID)

	// Start the second CN after the first owns the catalog lock table.
	require.NoError(t, cluster.StartNewCNService(1))
	reader, _ := openSnapshotLockSQL(t, cluster, 1)
	waitSnapshotLockCommit(t, cluster, 0, 1)

	tx, err := reader.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, "select sname from mo_catalog.mo_snapshots "+
		"where sname in ('shared_read_a','shared_read_m','shared_read_z') order by sname for share")
	require.NoError(t, err)
	defer rows.Close()
	var selected []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		selected = append(selected, name)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Equal(t, []string{"shared_read_a", "shared_read_m", "shared_read_z"}, selected)

	// Probe a single key on the owner. The SQL optimizer can widen an
	// ordinary FOR UPDATE independently of the shared locking read.
	probe := func(name string) error {
		holder := uuid.New()
		defer func() { require.NoError(t, service.Unlock(context.Background(), holder[:], timestamp.Timestamp{})) }()
		packer := types.NewPacker()
		defer packer.Close()
		packer.EncodeStringType([]byte(name))
		_, err := service.Lock(ctx, tableID, [][]byte{packer.Bytes()}, holder[:], lock.LockOptions{
			Mode: lock.LockMode_Exclusive, Granularity: lock.Granularity_Row, LockWaitTimeout: 1,
		}.WithExactRows())
		return err
	}
	require.NoError(t, probe("shared_read_gap"))
	require.ErrorIs(t, probe("shared_read_a"), lockservice.ErrLockTimeout)
	require.ErrorIs(t, probe("shared_read_z"), lockservice.ErrLockTimeout)

	_, err = tx.ExecContext(ctx, "alter table shared_read.items modify column v bigint, algorithm=copy")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	require.NoError(t, probe("shared_read_z"))
}
