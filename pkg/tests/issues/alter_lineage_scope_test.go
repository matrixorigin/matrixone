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
