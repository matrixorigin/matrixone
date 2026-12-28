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
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func openCopyAlterSQL(t *testing.T, cluster embed.Cluster, index int) (*sql.DB, string) {
	t.Helper()
	cn, err := cluster.GetCNService(index)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db, cn.ServiceID()
}

// A different CN can pick a snapshot before the writer's commit is applied.
func waitCopyAlterCommit(t *testing.T, cluster embed.Cluster, writerIndex, readerIndex int) {
	t.Helper()
	writer, err := cluster.GetCNService(writerIndex)
	require.NoError(t, err)
	reader, err := cluster.GetCNService(readerIndex)
	require.NoError(t, err)

	commit := writer.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
	require.False(t, commit.IsEmpty())
	testutils.WaitLogtailApplied(t, commit, reader)
}

func TestCopyAlterQueuesRemoteMetadataReaders(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1), embed.WithPreStart(func(s embed.ServiceOperator) {
		if s.ServiceType() == metadata.ServiceType_CN {
			s.Adjust(func(cfg *embed.ServiceConfig) {
				cfg.CN.LockService.EnableRemoteLocalProxy = true
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	owner, ownerCN := openCopyAlterSQL(t, cluster, 0)
	var requests sync.WaitGroup
	defer requests.Wait()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for _, sql := range []string{"create database mdl", "create table mdl.t(id int primary key, v int)", "insert into mdl.t values (1,0),(2,0)"} {
		_, err := owner.ExecContext(ctx, sql)
		require.NoError(t, err)
	}
	ls := lockservice.GetLockServiceByServiceID(ownerCN)
	bind, err := ls.GetLockTableBind(0, catalog.MO_TABLES_ID)
	require.NoError(t, err)
	require.Equal(t, ls.GetServiceID(), bind.ServiceID)
	require.NoError(t, cluster.StartNewCNService(1))
	peer, peerCN := openCopyAlterSQL(t, cluster, 1)
	require.True(t, lockservice.GetLockServiceByServiceID(peerCN).GetConfig().EnableRemoteLocalProxy)
	waitCopyAlterCommit(t, cluster, 0, 1)
	tx, err := peer.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "update mdl.t set v=v+1 where id=1")
	require.NoError(t, err)

	waiters := func() int {
		count := 0
		ls.IterLocks(func(table uint64, _ [][]byte, l lockservice.Lock) bool {
			if table == catalog.MO_TABLES_ID && l.GetLockMode() == lock.LockMode_Shared {
				n := 0
				l.IterWaiters(func(lock.WaitTxn) bool { n++; return true })
				count = max(count, n)
			}
			return true
		})
		return count
	}
	start := func(db *sql.DB, sql string) <-chan error {
		done := make(chan error, 1)
		requests.Go(func() {
			_, err := db.ExecContext(ctx, sql)
			done <- err
		})
		return done
	}
	ddl := start(owner, "alter table mdl.t add column extra int default 7, algorithm=copy")
	require.Eventually(t, func() bool { return waiters() == 1 }, 15*time.Second, 10*time.Millisecond)
	later := start(peer, "update mdl.t set v=v+1 where id=2")
	// A completed update before the first holder releases is a failure.
	require.Eventually(t, func() bool { return waiters() == 2 || len(later) != 0 }, 15*time.Second, 10*time.Millisecond)
	require.Equal(t, 2, waiters())
	require.NoError(t, tx.Commit())
	require.NoError(t, <-ddl)
	require.NoError(t, <-later)
	waitCopyAlterCommit(t, cluster, 1, 0)
	var sum, defaults int
	require.NoError(t, owner.QueryRowContext(ctx, "select sum(v),sum(extra) from mdl.t").Scan(&sum, &defaults))
	require.Equal(t, 2, sum)
	require.Equal(t, 14, defaults)
}
