// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// A DROP may remain uncommitted while another CN publishes its COPY.
// Their physical histories share a snapshot, but no branch ancestry.
func TestIndependentAlterHistoryDropAndCopy(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		a := openIssue29715DB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		defer a.Close()
		b := openIssue29715DB(t, cn1.GetServiceConfig().CN.Frontend.Port)
		defer b.Close()
		execSQLRequire(t, ctx, a, "create database lineage_scope")
		defer issue29208Cleanup(t, a, "drop database lineage_scope")
		for _, name := range []string{"a", "b"} {
			execSQLRequire(t, ctx, a, "create table lineage_scope."+name+" (id int primary key)")
			execSQLRequire(t, ctx, a, "insert into lineage_scope."+name+" values (42)")
		}
		execSQLRequire(t, ctx, a, "create snapshot lineage_scope_snap for account")
		defer issue29208Cleanup(t, a, "drop snapshot lineage_scope_snap")
		for _, name := range []string{"a", "b"} {
			execSQLRequire(t, ctx, a, "alter table lineage_scope."+name+" add column v int, algorithm=copy")
		}
		syncAuthenticatedClusterCommit(t, ctx, cluster)
		drop, err := a.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer drop.Rollback()
		_, err = drop.ExecContext(ctx, "drop table lineage_scope.a")
		require.NoError(t, err)
		copyCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		txn, err := b.BeginTx(copyCtx, nil)
		require.NoError(t, err)
		defer txn.Rollback()
		_, err = txn.ExecContext(copyCtx, "alter table lineage_scope.b add column w int, algorithm=copy")
		require.NoError(t, err)
		require.NoError(t, txn.Commit())
		// Autocommit uses the exclusive owner gate, but must also scope
		// the metadata lock to the source being replaced.
		execSQLRequire(t, copyCtx, b, "alter table lineage_scope.b modify column w bigint, algorithm=copy")
		require.NoError(t, drop.Commit())
		syncAuthenticatedClusterCommit(t, ctx, cluster)
		for _, name := range []string{"a", "b"} {
			var id int
			require.NoError(t, a.QueryRowContext(ctx, "select id from lineage_scope."+name+" {snapshot='lineage_scope_snap'}").Scan(&id))
			require.Equal(t, 42, id)
		}
	})
}

// A metadata lock holder can advance the waiting ALTER's RC snapshot by
// committing unrelated writes. The COPY and preceding DML must both survive.
func TestAlterCopyPublicationAfterUnrelatedCommit(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		var db [3]*sql.DB
		for i := range db {
			cn, err := cluster.GetCNService(i)
			require.NoError(t, err)
			db[i] = openIssue29715DB(t, cn.GetServiceConfig().CN.Frontend.Port)
			defer db[i].Close()
		}
		holder, copier, observer := db[0], db[1], db[2]
		execSQLRequire(t, ctx, holder, "create database copy_refresh")
		defer issue29208Cleanup(t, holder, "drop database copy_refresh")
		execSQLRequire(t, ctx, holder, "create table copy_refresh.t (id int primary key)")
		execSQLRequire(t, ctx, holder, "insert into copy_refresh.t values (42)")
		execSQLRequire(t, ctx, holder, "create snapshot copy_refresh_snap for database copy_refresh")
		defer issue29208Cleanup(t, holder, "drop snapshot copy_refresh_snap")
		execSQLRequire(t, ctx, holder, "alter table copy_refresh.t add column v int, algorithm=copy")
		execSQLRequire(t, ctx, holder, "create table copy_refresh.audit (id int primary key)")
		syncAuthenticatedClusterCommit(t, ctx, cluster)

		source := currentRelationID(t, ctx, holder, "copy_refresh", "t")
		metadata := currentRelationID(t, ctx, holder, "mo_catalog", "mo_branch_metadata")
		blocker, err := holder.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer blocker.Rollback()
		_, err = blocker.ExecContext(ctx, fmt.Sprintf("select * from mo_catalog.mo_branch_metadata where table_id=%d for update", source))
		require.NoError(t, err)
		_, err = blocker.ExecContext(ctx, "insert into copy_refresh.audit values (1)")
		require.NoError(t, err)

		txn, err := copier.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer txn.Rollback()
		_, err = txn.ExecContext(ctx, "insert into copy_refresh.audit values (2)")
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() {
			_, err := txn.ExecContext(ctx, "alter table copy_refresh.t add column w int default 7 after id, algorithm=copy")
			done <- err
		}()
		require.Eventually(t, func() bool {
			var n int
			err := observer.QueryRowContext(ctx,
				"select count(*) from mo_catalog.mo_locks where table_id=? and lock_wait<>''", fmt.Sprint(metadata)).Scan(&n)
			return err == nil && n > 0
		}, 15*time.Second, 20*time.Millisecond, "COPY must be waiting for the source lineage row")
		require.NoError(t, blocker.Commit())
		require.NoError(t, <-done)
		require.NoError(t, txn.Commit())
		syncAuthenticatedClusterCommit(t, ctx, cluster)

		var value int
		require.NoError(t, observer.QueryRowContext(ctx, "select w from copy_refresh.t where id=42").Scan(&value))
		require.Equal(t, 7, value)
		require.NoError(t, observer.QueryRowContext(ctx, "select count(*) from copy_refresh.audit").Scan(&value))
		require.Equal(t, 2, value)
		require.NoError(t, observer.QueryRowContext(ctx, "select id from copy_refresh.t {snapshot='copy_refresh_snap'}").Scan(&value))
		require.Equal(t, 42, value)
	})
}
