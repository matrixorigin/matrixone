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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/stretchr/testify/require"
)

func TestIssue29208HistoricalDatabaseSnapshotKeepsLineage(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn0, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cn1, err := cluster.GetCNService(1)
		require.NoError(t, err)
		sys := openIssue277xxDB(t, cn0.GetServiceConfig().CN.Frontend.Port)
		t.Cleanup(func() { sys.Close() })
		for _, mode := range []string{"explicit", "autocommit"} {
			t.Run(mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				root := sys
				var worker *sql.DB
				if mode == "explicit" {
					const account = "issue29208_historical_owner"
					root = issue29208Tenant(t, ctx, sys, cn0, cn0, account)
					worker = issue29208OpenTenant(t, account, cn1)
				} else {
					worker = openIssue277xxDB(t, cn1.GetServiceConfig().CN.Frontend.Port)
					defer worker.Close()
				}
				base := "issue29208_base_" + mode
				history := "issue29208_history_" + mode
				recovered := "issue29208_recovered_" + mode
				snapshot := "issue29208_only_history_" + mode
				execSQLRequire(t, ctx, root, "create database "+base)
				defer issue29208Cleanup(t, root, "drop database "+base)
				execSQLRequire(t, ctx, root, "create database "+history)
				execSQLRequire(t, ctx, root, "create table "+base+".source(id int primary key, v int)")
				execSQLRequire(t, ctx, root, "insert into "+base+".source values (1,7)")
				execSQLRequire(t, ctx, root, "data branch create table "+history+".prior from "+base+".source")
				execSQLRequire(t, ctx, root, "update "+history+".prior set v=8 where id=1")
				if mode == "autocommit" {
					// The snapshot will be younger than this generation, but its
					// branch still needs the earlier edge to reach the fork.
					execSQLRequire(t, ctx, root, "alter table "+base+".source modify column v int default 10, algorithm=copy")
				}
				execSQLRequire(t, ctx, root, "create snapshot "+snapshot+" for database "+history)
				defer issue29208Cleanup(t, root, "drop snapshot if exists "+snapshot)
				execSQLRequire(t, ctx, root, "drop database "+history)
				execSQLRequire(t, ctx, root, "insert into "+base+".source values (2,9)")
				issue29208Visible(t, cn0, cn1)

				alter := "/* cloud_nonuser */ alter table " + base + ".source modify column v int default 11, algorithm=copy"
				if mode == "explicit" {
					txn, err := worker.BeginTx(ctx, nil)
					require.NoError(t, err)
					defer txn.Rollback()
					_, err = txn.ExecContext(ctx, alter)
					require.NoError(t, err)
					require.NoError(t, txn.Commit())
				} else {
					execSQLRequire(t, ctx, worker, alter)
				}
				issue29208Visible(t, cn1, cn0)

				// Dropping an independent snapshot runs lineage compaction while
				// the remote database snapshot is the sole historical owner.
				execSQLRequire(t, ctx, root, "create table "+base+".control(id int primary key)")
				control := "issue29208_control_" + mode
				execSQLRequire(t, ctx, root, "create snapshot "+control+" for table "+base+" control")
				execSQLRequire(t, ctx, root, "drop snapshot "+control)

				execSQLRequire(t, ctx, root,
					"data branch create database "+recovered+" from "+history+" {snapshot='"+snapshot+"'}")
				defer issue29208Cleanup(t, root, "drop database if exists "+recovered)
				execSQLRequire(t, ctx, root, "data branch diff "+recovered+".prior against "+base+".source output count")
				execSQLRequire(t, ctx, root, "data branch merge "+recovered+".prior into "+base+".source")
				for _, row := range []struct{ id, value int }{{1, 8}, {2, 9}} {
					var value int
					require.NoError(t, root.QueryRowContext(ctx, "select v from "+base+".source where id=?", row.id).Scan(&value))
					require.Equal(t, row.value, value)
				}
				var replacementID uint64
				require.NoError(t, root.QueryRowContext(ctx,
					"select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='source'", base).Scan(&replacementID))
				execSQLRequire(t, ctx, root, "drop database "+recovered)
				execSQLRequire(t, ctx, root, "drop snapshot "+snapshot)
				var name string
				require.ErrorIs(t, sys.QueryRowContext(ctx,
					"select sname from mo_catalog.mo_snapshots where sname=?", databranchutils.BranchSnapshotName(replacementID)).Scan(&name), sql.ErrNoRows)
			})
		}
	})
}
