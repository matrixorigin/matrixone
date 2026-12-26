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

package isolated

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue29699DropImmediatelyAfterAsyncIndexCreate(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2), embed.WithDataPath(t.TempDir()), embed.WithPreStart(func(op embed.ServiceOperator) {
		if op.ServiceType() == metadata.ServiceType_CN {
			op.Adjust(func(cfg *embed.ServiceConfig) {
				cfg.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", cfg.CN.Frontend.Port)
				// A missed daemon claim during startup otherwise costs another
				// ten-second poll interval on both CNs. Keep real task assignment.
				cfg.CN.TaskRunner.FetchInterval.Duration = time.Second
				// The test uses TCP. An existing path suppresses the Unix
				// listener, whose socket path under t.TempDir can be too long.
				cfg.CN.Frontend.UnixSocketAddress = os.DevNull
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)

	var cns [2]embed.ServiceOperator
	for i := range cns {
		cns[i], err = cluster.GetCNService(i)
		require.NoError(t, err)
	}
	var runnerIndex int
	var runtime *iscp.ISCPTaskExecutor
	require.Eventually(t, func() bool {
		for i, cn := range cns {
			if exec, ok := iscp.GetExecutorRuntime(cn.ServiceID()); ok {
				runnerIndex, runtime = i, exec
				return true
			}
		}
		return false
	}, 45*time.Second, 100*time.Millisecond, "ISCP runtime did not start")

	// Pause drains and unregisters the runtime while keeping the daemon-task
	// assignment. This recreates the registry state of the startup gap.
	require.NoError(t, runtime.Pause())
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	writerDB, runnerID := openSnapshotLockSQL(t, cluster, runnerIndex)
	dropperIndex := 1 - runnerIndex
	dropper, dropperID := openSnapshotLockSQL(t, cluster, dropperIndex)
	writer, err := writerDB.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writer.Close()) })
	for _, stmt := range []string{
		"set experimental_fulltext2_index=1",
		"set experimental_ivf_index=1",
		"set experimental_hnsw_index=1",
	} {
		_, err := writer.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}

	writerTxn := cns[runnerIndex].RawService().(cnservice.Service).GetTxnClient()
	jobCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	for _, tc := range []struct {
		name, table, rows, index, drop, jobName string
		keepTable                               bool
	}{
		{
			name:      "drop_index",
			table:     "docs(id int primary key, body varchar(200))",
			rows:      "(1,'hello world'),(2,'another document')",
			index:     "create fulltext2 index ft on docs(body) with parser ngram",
			drop:      "drop index ft on issue29699_drop_index.docs",
			jobName:   "index_ft",
			keepTable: true,
		},
		{
			name:      "alter_drop_index",
			table:     "docs(id int primary key, body varchar(200))",
			rows:      "(1,'hello world'),(2,'another document')",
			index:     "create fulltext2 index ft on docs(body) with parser ngram",
			drop:      "alter table issue29699_alter_drop_index.docs drop index ft",
			jobName:   "index_ft",
			keepTable: true,
		},
		{
			name:    "drop_table",
			table:   "docs(id bigint primary key, v vecf64(2))",
			rows:    "(1,'[1,0]'),(2,'[2,0]'),(3,'[3,0]')",
			index:   "create index vi using ivfflat on docs(v) lists=4 op_type 'vector_l2_ops' async",
			drop:    "drop table issue29699_drop_table.docs",
			jobName: "index_vi",
		},
		{
			name:    "drop_database",
			table:   "docs(id bigint primary key, v vecf64(2))",
			rows:    "(1,'[1,0]'),(2,'[2,0]'),(3,'[3,0]')",
			index:   "create index hx using hnsw on docs(v) op_type 'vector_l2_ops' m=8 ef_construction=64 ef_search=64 async",
			drop:    "drop database issue29699_drop_database",
			jobName: "index_hx",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := "issue29699_" + tc.name
			for _, stmt := range []string{
				"create database " + schema,
				"use " + schema,
				"create table " + tc.table,
				"insert into docs values " + tc.rows,
				tc.index,
			} {
				_, err := writer.ExecContext(ctx, stmt)
				require.NoError(t, err, stmt)
			}
			testutils.WaitLogtailApplied(t, writerTxn.GetLatestCommitTS(), cns[dropperIndex])

			job := &iscp.JobID{DBName: schema, TableName: "docs", JobName: tc.jobName}
			accountID, tableID, jobID, exists, dropped, err := iscp.LookupJobLog(jobCtx, dropperID, nil, job)
			require.NoError(t, err)
			require.True(t, exists)
			require.False(t, dropped)
			key := iscp.NewJobRuntimeKey(accountID, tableID, job.JobName, jobID)

			assigned, err := iscp.GetTaskRunner(ctx, dropperID, nil)
			require.NoError(t, err)
			require.Equal(t, runnerID, assigned, "DROP must route the drain to the other CN")
			_, published := iscp.GetExecutorRuntime(assigned)
			require.False(t, published)
			t.Cleanup(func() { iscp.RemoveCNJobFence(assigned, key) })
			_, err = dropper.ExecContext(ctx, tc.drop)
			require.NoError(t, err, tc.drop)
			_, published = iscp.GetExecutorRuntime(assigned)
			require.False(t, published, "DROP must complete before the runner publishes a runtime")
			require.True(t, iscp.RenewCNJobFence(assigned, key, iscp.RollbackFenceTTL()),
				"DROP must fence the job on the assigned CN")

			var rows int
			if tc.keepTable {
				require.NoError(t, dropper.QueryRowContext(ctx, "select count(*) from "+schema+".docs").Scan(&rows))
				require.Equal(t, 2, rows)
				query := "select count(*) from mo_catalog.mo_indexes where name='ft' and table_id in " +
					"(select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='docs')"
				require.NoError(t, dropper.QueryRowContext(ctx, query, schema).Scan(&rows))
			} else if tc.name == "drop_table" {
				query := "select count(*) from mo_catalog.mo_tables where reldatabase=? and relname='docs'"
				require.NoError(t, dropper.QueryRowContext(ctx, query, schema).Scan(&rows))
			} else {
				query := "select count(*) from mo_catalog.mo_database where datname=?"
				require.NoError(t, dropper.QueryRowContext(ctx, query, schema).Scan(&rows))
			}
			require.Zero(t, rows)
		})
	}
}
