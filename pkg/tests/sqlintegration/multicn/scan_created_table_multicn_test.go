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

package multicn

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/stretchr/testify/require"
)

func TestTxnCreatedScanTwoCN(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithDataPath(t.TempDir()), embed.WithCNCount(2),
		embed.WithPreStart(func(svc embed.ServiceOperator) {
			if svc.ServiceType() == metadata.ServiceType_CN {
				svc.Adjust(func(cfg *embed.ServiceConfig) {
					cfg.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", cfg.CN.Frontend.Port)
				})
			}
		}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	oldForce := plan.GetForceScanOnMultiCN()
	t.Cleanup(func() { plan.SetForceScanOnMultiCN(oldForce) })

	var cns [2]embed.ServiceOperator
	var conns [2]*sql.Conn
	for i := range cns {
		cn, err := cluster.GetCNService(i)
		require.NoError(t, err)
		cns[i] = cn
		inventory := clusterservice.GetMOCluster(cn.ServiceID())
		refresher, ok := inventory.(clusterservice.AuthoritativeRefresher)
		require.True(t, ok)
		require.Eventually(t, func() bool {
			if refresher.Refresh(ctx) != nil {
				return false
			}
			workers := 0
			inventory.GetCNService(clusterservice.NewSelector(), func(metadata.CNService) bool {
				workers++
				return true
			})
			return workers == len(cns)
		}, 30*time.Second, 100*time.Millisecond, "CN %d must discover both scan workers", i)

		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(%s)/", cn.GetServiceConfig().CN.SQLAddress))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		conns[i] = conn
	}

	exec := func(t *testing.T, session interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	}, statement string) {
		t.Helper()
		_, err := session.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	query := func(t *testing.T, session testutils.SQLTextQueryer, statement string) string {
		t.Helper()
		got, err := testutils.QueryText(ctx, session, statement)
		require.NoError(t, err, statement)
		return got
	}
	// A commit only advances the writer CN's local minimum snapshot. Before
	// reading on its peer, wait for that CN to apply the committed logtail.
	waitForPeer := func(t *testing.T, writer int) {
		t.Helper()
		frontier := cns[writer].RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
		require.False(t, frontier.IsEmpty())
		testutils.WaitLogtailApplied(t, frontier, cns[1-writer])
	}

	const schema = "txn_created_scan"
	exec(t, conns[0], "create database "+schema)
	waitForPeer(t, 0)
	for _, conn := range conns {
		exec(t, conn, "use "+schema)
		exec(t, conn, "set session enable_explain_scheduling=1")
		exec(t, conn, "set experimental_hnsw_index=1")
	}

	for _, flush := range []bool{false, true} {
		t.Run(fmt.Sprintf("flush_%t", flush), func(t *testing.T) {
			plan.SetForceScanOnMultiCN(false)
			original := fmt.Sprintf("copy_vectors_%t", flush)
			exec(t, conns[0], "create table "+original+"(id bigint primary key, embedding vecf32(3))")
			exec(t, conns[0], "insert into "+original+" values(1,'[1,0,0]'),(2,'[0,1,0]'),(3,'[-1,0,0]')")
			if flush {
				exec(t, conns[0], "select mo_ctl('dn','flush','"+schema+"."+original+"')")
			}
			waitForPeer(t, 0)
			plan.SetForceScanOnMultiCN(true)
			// Both coordinators scan the same original object. In the flushed
			// case at least one starts with an object assigned to its peer.
			for i, conn := range conns {
				peer := conns[1-i]
				commit := i == 1
				name := fmt.Sprintf("fresh_%t_%d", flush, i)
				t.Run(fmt.Sprintf("new_table/commit_%t", commit), func(t *testing.T) {
					tx, err := conn.BeginTx(ctx, nil)
					require.NoError(t, err)
					defer tx.Rollback()
					exec(t, tx, "create table "+name+"(id bigint primary key)")
					insert := "insert into " + name + " values(1),(2),(3)"
					if flush {
						withForcedScanWorkspaceFlush(t, func() { exec(t, tx, insert) })
						rowID, err := types.ParseRowIdFromString(query(t, tx, "select __mo_rowid from "+name+" where id=1"))
						require.NoError(t, err)
						object := objectio.BuildObjectNameWithObjectID(rowID.BorrowObjectID()).String()
						fs := cns[i].RawService().(cnservice.Service).GetEngine().(*disttae.Engine).FS()
						_, err = fs.StatFile(ctx, object)
						require.NoError(t, err, "new table insert must spill before commit")
					} else {
						exec(t, tx, insert)
					}
					scan := "select id from " + name + " order by id"
					require.Contains(t, query(t, tx, "explain analyze "+scan), "reason=force-one-cn local-only=true")
					require.Equal(t, "1\n2\n3", query(t, tx, scan))
					if commit {
						require.NoError(t, tx.Commit())
						waitForPeer(t, i)
						require.Equal(t, "1\n2\n3", query(t, peer, scan))
					} else {
						require.NoError(t, tx.Rollback())
						require.Equal(t, "0", query(t, peer, "select count(*) from mo_catalog.mo_tables where reldatabase='"+schema+"' and relname='"+name+"'"))
					}
				})

				t.Run(fmt.Sprintf("pending_dml/cn%d", i), func(t *testing.T) {
					tx, err := conn.BeginTx(ctx, nil)
					require.NoError(t, err)
					defer tx.Rollback()
					exec(t, tx, "insert into "+original+" values(4,'[2,0,0]')")
					scan := "select id from " + original + " order by id"
					physical := query(t, tx, "explain analyze "+scan)
					require.Contains(t, physical, "reason=multi-cn-scan local-only=false")
					require.Contains(t, physical, cns[1-i].ServiceID())
					require.Equal(t, "1\n2\n3\n4", query(t, tx, scan))
					require.NoError(t, tx.Rollback())
				})

				t.Run(fmt.Sprintf("copy_alter/commit_%t", commit), func(t *testing.T) {
					tx, err := conn.BeginTx(ctx, nil)
					require.NoError(t, err)
					defer tx.Rollback()
					exec(t, tx, "alter table "+original+" algorithm=copy, add column note int default 17")
					// COPY mode does not accept ADD INDEX on this branch. Build
					// from the still-uncommitted replacement in the same transaction.
					exec(t, tx, "create index h_embedding using hnsw on "+original+"(embedding) op_type 'vector_l2_ops'")
					scan := "select concat(id,':',note) from " + original + " order by id"
					require.Contains(t, query(t, tx, "explain analyze "+scan), "reason=force-one-cn local-only=true")
					require.Equal(t, "1:17\n2:17\n3:17", query(t, tx, scan))
					meta := query(t, tx, "select index_table_name from mo_catalog.mo_indexes where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase='"+schema+"' and relname='"+original+"') and algo_table_type='"+catalog.Hnsw_TblType_Metadata+"'")
					require.NotEmpty(t, meta)
					require.NotContains(t, meta, "\n")
					// Verify the index persisted a file, then read every indexed
					// key through the committed search below.
					require.Equal(t, "1", query(t, tx, "select count(*) from `"+strings.ReplaceAll(meta, "`", "``")+"` where "+catalog.Hnsw_TblCol_Metadata_Filesize+">0"))
					search := "select id from " + original + " order by l2_distance(embedding,'[1,0,0]') limit 3 by rank with option 'mode=post'"
					require.Equal(t, "1\n2\n3", query(t, tx, search))
					if commit {
						require.NoError(t, tx.Commit())
						waitForPeer(t, i)
						require.Equal(t, "1:17\n2:17\n3:17", query(t, peer, scan))
						require.Contains(t, query(t, peer, "explain analyze "+search), "Table Function on hnsw_search")
						require.Equal(t, "1\n2\n3", query(t, peer, search))
					} else {
						require.NoError(t, tx.Rollback())
						require.Equal(t, "0", query(t, peer, "select count(*) from mo_catalog.mo_columns where att_database='"+schema+"' and att_relname='"+original+"' and attname='note'"))
						require.Equal(t, "1\n2\n3", query(t, peer, "select id from "+original+" order by id"))
					}
				})
			}
		})
	}
}

func withForcedScanWorkspaceFlush(t *testing.T, fn func()) {
	t.Helper()
	if fault.Enable() {
		defer fault.Disable()
	}
	remove, err := objectio.SimpleInject(objectio.FJ_CNWorkspaceForceFlush)
	require.NoError(t, err)
	defer remove()
	fn()
}
