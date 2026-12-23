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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
)

// Hold an empty snapshot on CN 0 until CN 1 has committed a newer image.
// Drive the two iterations directly so neither a lease timeout nor the
// scheduler's choice of executor affects the interleaving.
func TestFulltextCloneSnapshotTakeover(t *testing.T) {
	cluster := startPrivateMultiCNCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	var services [2]cnservice.Service
	var conns [2]*sql.Conn
	for i := range services {
		cn, err := cluster.GetCNService(i)
		require.NoError(t, err)
		services[i] = cn.RawService().(cnservice.Service)
		conn, err := openStarCountClient(t, cn).Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		conns[i] = conn
	}
	var owner *iscp.ISCPTaskExecutor
	require.Eventually(t, func() bool {
		for _, svc := range services {
			if e, ok := iscp.GetExecutorRuntime(svc.ID()); ok {
				owner = e
				return true
			}
		}
		return false
	}, time.Minute, 100*time.Millisecond)
	require.NoError(t, owner.Pause())
	defer func() { require.NoError(t, owner.Resume()) }()
	exec := func(stmt string) {
		t.Helper()
		_, err := conns[0].ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	exec("create database ft_takeover")
	for _, conn := range conns {
		_, err := conn.ExecContext(ctx, "use ft_takeover")
		require.NoError(t, err)
	}
	exec("create table src(id int primary key, body text, fulltext fx(body) async)")
	exec("create table leaf clone src")
	var tableID, jobID, lsn uint64
	var name, hidden string
	var stage int
	require.NoError(t, conns[0].QueryRowContext(ctx, `select j.table_id,j.job_id,j.job_name,json_extract(j.job_status,'$.LSN'),json_extract(j.job_status,'$.Stage'),i.index_table_name
		from mo_catalog.mo_iscp_log j join mo_catalog.mo_tables t on t.rel_id=j.table_id
		join mo_catalog.mo_indexes i on i.table_id=t.rel_id
		where j.drop_at is null and t.reldatabase=database() and t.relname='leaf' and i.name='fx'`).Scan(&tableID, &jobID, &name, &lsn, &stage, &hidden))
	run := func(node int, version uint64, runtime *iscp.ISCPTaskExecutor) error {
		svc := services[node]
		iter := iscp.NewIterationContext(0, tableID, []string{name}, []uint64{jobID}, []uint64{version}, types.TS{}, types.TS{})
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		return iscp.ExecuteIterationWithRuntime(ctx, runtime, svc.ID(), svc.GetEngine(), svc.GetTxnClient(), iter, mp)
	}
	if stage == int(iscp.JobStage_Init) {
		lsn++
		require.NoError(t, run(0, lsn, nil))
	}
	if fault.Enable() {
		defer fault.Disable()
	}
	const hold = objectio.FJ_ISCPCancelAfterRegisterConsumer
	const waiting = "ft-clone-waiters"
	require.NoError(t, fault.AddFaultPoint(ctx, waiting, ":::", "getwaiters", 0, hold, false))
	defer fault.RemoveFaultPoint(context.Background(), waiting)
	require.NoError(t, fault.AddFaultPoint(ctx, hold, "1:1::", "wait", 0, "", false))
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- run(0, lsn+1, &iscp.ISCPTaskExecutor{})
	}()
	defer func() {
		// Release and join the old worker even on a failed assertion.
		_, _ = fault.RemoveFaultPoint(context.Background(), hold)
		<-done
	}()
	require.Eventually(t, func() bool {
		n, _, _ := fault.TriggerFault(waiting)
		return n == 1
	}, 20*time.Second, 20*time.Millisecond)
	exec("insert into leaf values(1,'delta topic')")
	frontier := services[0].GetTxnClient().GetLatestCommitTS()
	_, err := services[1].GetTxnClient().WaitLogTailAppliedAt(ctx, frontier)
	require.NoError(t, err)
	require.NoError(t, run(1, lsn+2, nil))
	const progress = `select watermark from mo_catalog.mo_iscp_log where table_id=? and job_id=? and drop_at is null and job_state=3 and json_extract(job_status,'$.ErrorCode')=0`
	var watermark string
	require.NoError(t, conns[1].QueryRowContext(ctx, progress, tableID, jobID).Scan(&watermark))
	require.NotEqual(t, "0-0", watermark)
	_, err = fault.RemoveFaultPoint(ctx, hold)
	require.NoError(t, err)
	select {
	case staleErr := <-done:
		if staleErr != nil {
			require.ErrorContains(t, staleErr, "iscp status compare-and-swap lost")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, conn := range conns {
		var current string
		require.NoError(t, conn.QueryRowContext(ctx, progress, tableID, jobID).Scan(&current))
		require.Equal(t, watermark, current)
		require.Equal(t, []string{"__DocLen", "delta", "topic"}, starCountQuery(t, ctx, conn, "select word from `"+hidden+"` order by word"))
		require.Equal(t, []string{"1"}, starCountQuery(t, ctx, conn, "select id from leaf where match(body) against('delta' in boolean mode)"))
	}
}
