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

package iscp_test

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestFulltext2TailAfterRebuild(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn := testutils.RequireCN(t, cluster, 0)
	service := cn.RawService().(cnservice.Service)
	eng, txns := service.GetEngine(), service.GetTxnClient()
	ctx, cancel := context.WithTimeout(defines.AttachAccountId(t.Context(), 0), 2*time.Minute)
	defer cancel()
	db := testutils.OpenCN(t, cn)
	defer db.Close()
	conn := testutils.RequireConn(t, ctx, db)
	defer conn.Close()

	// Drive claims ourselves so the scheduler cannot consume the fixture.
	var owner *iscp.ISCPTaskExecutor
	require.Eventually(t, func() bool {
		var ok bool
		owner, ok = iscp.GetExecutorRuntime(cn.ServiceID())
		return ok
	}, 30*time.Second, 100*time.Millisecond)
	require.NoError(t, owner.Pause())
	defer func() { require.NoError(t, owner.Resume()) }()
	exec := func(stmt string) {
		t.Helper()
		testutils.RequireExec(t, ctx, conn, stmt)
	}
	exec("create database ft2_retire")
	defer exec("drop database if exists ft2_retire")
	exec("use ft2_retire")
	exec("set experimental_fulltext2_index=1")
	exec("create table docs(id bigint primary key, body text, fulltext2 ft(body))")
	exec("insert into docs values (1,'obsolete')")
	var tableID, oldID uint64
	var oldWatermark string
	require.NoError(t, conn.QueryRowContext(ctx, `select table_id,job_id,watermark from mo_catalog.mo_iscp_log
        where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase='ft2_retire' and relname='docs')
        and job_name='index_ft' and drop_at is null`).Scan(&tableID, &oldID, &oldWatermark))
	indexTable := func(kind string) string {
		t.Helper()
		var name string
		require.NoError(t, conn.QueryRowContext(ctx, "select index_table_name from mo_catalog.mo_indexes where table_id=? and name='ft' and algo_table_type=?", tableID, kind).Scan(&name))
		return name
	}
	store, meta := indexTable("ftv2_index"), indexTable("ftv2_meta")
	claim := func(jobID, prev uint64) error {
		return iscp.FlushJobStatusOnIterationState(ctx, cn.ServiceID(), eng, txns, 0, tableID, []string{"index_ft"}, []uint64{jobID},
			[]uint64{prev + 1}, []*iscp.JobStatus{{Stage: iscp.JobStage_Running}}, nil, iscp.ISCPJobState_Running, []uint64{prev})
	}
	collect := func(jobID uint64, body string) func() error {
		t.Helper()
		consumer, err := iscp.NewFulltext2TailForTest(ctx, cn.ServiceID(), eng, txns, "ft2_retire", store, meta, body)
		require.NoError(t, err)
		status := &iscp.JobStatus{Stage: iscp.JobStage_Running, LSN: 1, To: types.TimestampToTS(txns.GetLatestCommitTS())}
		r := iscp.NewDataRetriever(ctx, 0, tableID, "index_ft", jobID, status, 1, iscp.ISCPDataType_Tail)
		return func() error {
			defer r.Close()
			errs := make(chan error, 1)
			iscp.RunFulltext2(consumer, ctx, errs, r)
			close(errs)
			return <-errs
		}
	}
	tailRows := func() int {
		t.Helper()
		var n int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from "+sqlquote.QualifiedIdent("ft2_retire", store)+" where index_id='cdc_tail' and tag=1").Scan(&n))
		return n
	}

	require.NoError(t, claim(oldID, 0))
	stale := collect(oldID, "obsolete")
	exec("update docs set body='rebuilt' where id=1")
	exec("alter table docs alter reindex ft fulltext2 force_sync")
	require.ErrorContains(t, stale(), "iscp update watermark affected 0 rows")
	require.Zero(t, tailRows(), "the failed watermark CAS must roll back the tail INSERT")
	require.ErrorContains(t, claim(oldID, 1), "iscp flush status affected 0 rows")
	var count int
	require.NoError(t, conn.QueryRowContext(ctx, `select count(*) from mo_catalog.mo_iscp_log
        where table_id=? and job_id=? and drop_at is not null and job_state=2
        and json_extract(job_status,'$.LSN')=1 and watermark=?`, tableID, oldID, oldWatermark).Scan(&count))
	require.Equal(t, 1, count)

	// The successor can commit once. A delayed writer with that same LSN
	// must lose after Running has been cleared, even though drop_at is NULL.
	exec("update docs set body='successor' where id=1")
	require.NoError(t, claim(oldID+1, 0))
	require.NoError(t, collect(oldID+1, "successor")())
	committed := tailRows()
	require.Positive(t, committed)
	require.ErrorContains(t, collect(oldID+1, "obsolete")(), "iscp update watermark affected 0 rows")
	require.Equal(t, committed, tailRows())
}
