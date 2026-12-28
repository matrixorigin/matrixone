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

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	pblock "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue27040ConcurrentIfNotExistsDatabaseClone(t *testing.T) {
	runAuthenticatedClusterTest(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()

		cn := testutils.RequireCN(t, c, 0)
		port := cn.GetServiceConfig().CN.Frontend.Port
		db := testutils.OpenMySQL(t, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", port))
		defer db.Close()
		// Keep one connection free for catalog assertions and cleanup while the
		// two clone sessions remain pinned to their transactions.
		db.SetMaxOpenConns(3)

		const (
			sourceDatabase = "issue_27040_clone_source"
			otherSource    = "issue_27040_clone_other_source"
			targetDatabase = "issue_27040_clone_target"
		)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			execSQLMaybe(t, cleanupCtx, db, "drop database if exists `"+targetDatabase+"`")
			execSQLMaybe(t, cleanupCtx, db, "drop database if exists `"+sourceDatabase+"`")
			execSQLMaybe(t, cleanupCtx, db, "drop database if exists `"+otherSource+"`")
		}()

		testutils.RequireExec(t, ctx, db, "set role moadmin")
		testutils.RequireExec(t, ctx, db, "create database `"+sourceDatabase+"`")
		testutils.RequireExec(t, ctx, db, "create table `"+sourceDatabase+"`.payload (id int primary key)")
		testutils.RequireExec(t, ctx, db, "insert into `"+sourceDatabase+"`.payload values (1)")
		testutils.RequireExec(t, ctx, db, "create database `"+otherSource+"`")
		testutils.RequireExec(t, ctx, db, "create table `"+otherSource+"`.payload (id int primary key)")
		testutils.RequireExec(t, ctx, db, "insert into `"+otherSource+"`.payload values (2)")

		// Both clones claim the same target database identity. The second
		// transaction must wait on that target key while the first is open.
		var targetCatalogTableID uint64
		require.NoError(t, db.QueryRowContext(ctx,
			"select rel_id from mo_catalog.mo_tables where account_id = 0 and reldatabase = 'mo_catalog' and relname = 'mo_database'",
		).Scan(&targetCatalogTableID))

		first := testutils.RequireConn(t, ctx, db)
		defer first.Close()
		second := testutils.RequireConn(t, ctx, db)
		defer second.Close()
		execConn := func(conn *sql.Conn, statement string) error {
			_, execErr := conn.ExecContext(ctx, statement)
			return execErr
		}
		require.NoError(t, execConn(first, "set role moadmin"))
		require.NoError(t, execConn(second, "set role moadmin"))

		cloneSQL := "create database if not exists `" + targetDatabase + "` clone `" + sourceDatabase + "`"
		otherCloneSQL := "create database if not exists `" + targetDatabase + "` clone `" + otherSource + "`"
		require.NoError(t, execConn(first, "begin"))
		firstOpen := true
		secondDone := make(chan error, 1)
		secondStarted := false
		secondPending := false
		defer func() {
			if firstOpen {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cleanupCancel()
				_, _ = first.ExecContext(cleanupCtx, "rollback")
			}
			if !secondStarted || !secondPending {
				return
			}
			select {
			case <-secondDone:
			case <-time.After(10 * time.Second):
			}
		}()
		require.NoError(t, execConn(first, cloneSQL))

		go func() {
			secondDone <- execConn(second, otherCloneSQL)
		}()
		secondStarted = true
		secondPending = true

		require.Eventually(t, func() bool {
			return clusterHasLockWaiter(c, targetCatalogTableID)
		}, 30*time.Second, 10*time.Millisecond,
			"second clone did not wait for the first clone's target database lock")

		select {
		case cloneErr := <-secondDone:
			secondPending = false
			t.Fatalf("second clone returned before the first transaction committed: %v", cloneErr)
		default:
		}

		require.NoError(t, execConn(first, "commit"))
		firstOpen = false
		select {
		case cloneErr := <-secondDone:
			secondPending = false
			require.NoError(t, cloneErr)
		case <-time.After(30 * time.Second):
			t.Fatal("second clone did not return after the first transaction committed")
		}

		var targetCount int
		require.NoError(t, db.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_database where account_id = 0 and datname = ?", targetDatabase,
		).Scan(&targetCount))
		require.Equal(t, 1, targetCount)
		var payloadCount int
		require.NoError(t, db.QueryRowContext(ctx,
			"select count(*) from `"+targetDatabase+"`.payload",
		).Scan(&payloadCount))
		require.Equal(t, 1, payloadCount)
		var payloadID int
		require.NoError(t, db.QueryRowContext(ctx, "select id from `"+targetDatabase+"`.payload").Scan(&payloadID))
		require.Equal(t, 1, payloadID)

		// IF NOT EXISTS is a target decision even when the source has since
		// disappeared. This must use the RC admission path as well.
		testutils.RequireExec(t, ctx, db, "drop database `"+sourceDatabase+"`")
		testutils.RequireExec(t, ctx, db, cloneSQL)
		require.NoError(t, db.QueryRowContext(ctx,
			"select count(*) from mo_catalog.mo_database where account_id = 0 and datname = ?", targetDatabase,
		).Scan(&targetCount))
		require.Equal(t, 1, targetCount)
	})
}

// The target catalog table can be bound to any CN's lock service. Observe the
// owner across the cluster rather than assuming that the SQL frontend CN owns
// the table binding.
func clusterHasLockWaiter(c embed.Cluster, tableID uint64) bool {
	waiting := false
	c.ForeachServices(func(svc embed.ServiceOperator) bool {
		if svc.ServiceType() != metadata.ServiceType_CN {
			return true
		}
		lockService := lockservice.GetLockServiceByServiceID(svc.ServiceID())
		lockService.IterLocks(func(lockedTableID uint64, _ [][]byte, lock lockservice.Lock) bool {
			if lockedTableID != tableID {
				return true
			}
			lock.IterWaiters(func(_ pblock.WaitTxn) bool {
				waiting = true
				return false
			})
			return !waiting
		})
		return !waiting
	})
	return waiting
}
