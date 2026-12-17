// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package iscp_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

type interceptOutput struct {
	executor.SQLExecutor
	query  string
	before func()
	hits   int
}

func (s *interceptOutput) Exec(ctx context.Context, query string, opts executor.Options) (executor.Result, error) {
	if query == s.query {
		s.hits++
		if s.before != nil {
			s.before()
		}
	}
	return s.SQLExecutor.Exec(ctx, query, opts)
}

// Run a real FT2 snapshot with an open SI output transaction, and write the
// heartbeat, takeover and cancellation from separate task-service transactions.
func TestFulltext2OutputHeartbeatAndLeaseTransitions(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(1), embed.WithPreStart(func(s embed.ServiceOperator) {
		if s.ServiceType() == metadata.ServiceType_CN {
			s.Adjust(func(cfg *embed.ServiceConfig) {
				cfg.CN.Frontend.SkipCheckUser = false
				cfg.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", cfg.CN.Frontend.Port)
			})
		}
	}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	service := cn.RawService().(cnservice.Service)
	cnID := cn.ServiceID()
	var rt *iscp.ISCPTaskExecutor
	require.Eventually(t, func() bool {
		var ok bool
		rt, ok = iscp.GetExecutorRuntime(cnID)
		return ok && rt.IsRunning()
	}, time.Minute, 100*time.Millisecond)
	// Drive the production iteration and terminal status CAS explicitly.
	// With the local runner stopped, there is no ActiveRoutine cancellation
	// to hide a missing durable fence.
	require.NoError(t, service.GetTaskRunner().Stop())
	tasks, ok := service.GetTaskService()
	require.True(t, ok)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	daemons, err := tasks.QueryDaemonTask(ctx, taskservice.WithTaskType(taskservice.EQ, "ISCP"))
	require.NoError(t, err)
	require.Len(t, daemons, 1)
	owner := daemons[0]
	require.Equal(t, cnID, owner.TaskRunner)

	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := conn.ExecContext(ctx, query, args...)
		require.NoError(t, err, query)
	}
	execInternal := func(query string) {
		t.Helper()
		result, err := service.GetSQLExecutor().Exec(ctx, query, executor.Options{}.WithWaitCommittedLogApplied())
		result.Close()
		require.NoError(t, err, query)
	}
	exec("create database iscp_lease")
	exec("use iscp_lease")
	exec("set experimental_fulltext2_index = 1")
	exec("create table src (id bigint primary key, body varchar(64))")
	exec("insert into src values (1, 'old text')")
	exec("create fulltext2 index ft on src (body)")
	exec("delete from src where id = 1")

	var tableID, jobID uint64
	require.NoError(t, conn.QueryRowContext(ctx,
		"select table_id, job_id from mo_catalog.mo_iscp_log where job_name = 'index_ft' and drop_at is null").Scan(&tableID, &jobID))
	cfg := fulltext2.TableConfig{DbName: "iscp_lease"}
	for kind, dest := range map[string]*string{"ftv2_index": &cfg.IndexTable, "ftv2_meta": &cfg.MetadataTable} {
		require.NoError(t, conn.QueryRowContext(ctx,
			"select index_table_name from mo_catalog.mo_indexes where table_id = ? and name = 'ft' and algo_table_type = ?", tableID, kind).Scan(dest))
	}

	readStorage := func() (rows int, chunk int64) {
		t.Helper()
		query := "select count(*), coalesce(max(chunk_id), 0) from " + sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable)
		require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&rows, &chunk))
		return
	}
	run := func(expectedHits int, before func()) (watermark string, state int8) {
		t.Helper()
		execInternal(fmt.Sprintf("update mo_catalog.mo_iscp_log set watermark = '0-0' where table_id = %d and job_id = %d", tableID, jobID))
		var lsn uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select cast(json_extract(job_status, '$.LSN') as unsigned) "+
			"from mo_catalog.mo_iscp_log where table_id = ? and job_id = ?", tableID, jobID).Scan(&lsn))
		runtime := moruntime.ServiceRuntime(cnID)
		hook := &interceptOutput{SQLExecutor: service.GetSQLExecutor(), query: fulltext2.NextTailChunkIdSql(cfg), before: before}
		runtime.SetGlobalVariables(moruntime.InternalSQLExecutor, hook)
		defer runtime.SetGlobalVariables(moruntime.InternalSQLExecutor, hook.SQLExecutor)
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		iter := iscp.NewIterationContext(0, tableID, []string{"index_ft"}, []uint64{jobID}, []uint64{lsn + 1}, types.TS{}, types.TS{})
		require.NoError(t, iscp.ExecuteIterationWithRuntime(ctx, rt, cnID, service.GetEngine(), service.GetTxnClient(), iter, mp))
		require.Equal(t, expectedHits, hook.hits)
		var currentLSN uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select watermark, job_state, cast(json_extract(job_status, '$.LSN') as unsigned) "+
			"from mo_catalog.mo_iscp_log where table_id = ? and job_id = ?", tableID, jobID).Scan(&watermark, &state, &currentLSN))
		require.Equal(t, lsn+uint64(expectedHits), currentLSN)
		return
	}
	watermark, state := run(1, func() {
		// Make the renewal a real row change even at timestamp-second precision.
		execInternal(fmt.Sprintf("update mo_task.sys_daemon_task set last_heartbeat = now() - interval 3 second where task_id = %d", owner.ID))
		require.NoError(t, tasks.HeartbeatDaemonTask(ctx, owner))
	})
	require.Equal(t, iscp.ISCPJobState_Completed, state)
	require.NotEqual(t, "0-0", watermark)
	rows, chunk := readStorage()
	require.Equal(t, 1, rows)
	require.Positive(t, chunk)
	var marker int
	require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from "+sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable)+
		" where index_id = 'cdc_tail' and tag = 1").Scan(&marker))
	require.Equal(t, 1, marker)

	watermark, state = run(1, func() {
		successor := owner
		successor.TaskRunner = "test-successor"
		successor.LastRun = time.Now()
		successor.LastHeartbeat = successor.LastRun
		affected, err := tasks.UpdateDaemonTask(ctx, []task.DaemonTask{successor},
			taskservice.WithTaskRunnerCond(taskservice.EQ, owner.TaskRunner))
		require.NoError(t, err)
		require.Equal(t, 1, affected)
		require.Error(t, tasks.HeartbeatDaemonTask(ctx, owner))
	})
	require.Equal(t, iscp.ISCPJobState_Completed, state)
	require.Equal(t, "0-0", watermark)
	gotRows, gotChunk := readStorage()
	require.Equal(t, rows, gotRows)
	require.Equal(t, chunk, gotChunk, "the stale output writer must leave the old marker intact")

	owner.LastHeartbeat = time.Now()
	affected, err := tasks.UpdateDaemonTask(ctx, []task.DaemonTask{owner},
		taskservice.WithTaskRunnerCond(taskservice.EQ, "test-successor"))
	require.NoError(t, err)
	require.Equal(t, 1, affected)

	setStatus := func(previous, next task.TaskStatus) {
		t.Helper()
		affected, err := tasks.UpdateDaemonTaskStatus(ctx, owner.ID, next, time.Now(), time.Time{},
			taskservice.WithTaskStatusCond(previous),
			taskservice.WithTaskRunnerCond(taskservice.EQ, owner.TaskRunner))
		require.NoError(t, err)
		require.Equal(t, 1, affected)
	}

	setStatus(task.TaskStatus_Running, task.TaskStatus_CancelRequested)
	watermark, state = run(0, nil)
	require.Equal(t, iscp.ISCPJobState_Completed, state)
	require.Equal(t, "0-0", watermark)
	gotRows, gotChunk = readStorage()
	require.Equal(t, rows, gotRows)
	require.Equal(t, chunk, gotChunk)

	// Reopen the test lease and then cancel it while the output snapshot is
	// open. Both status updates go through the status-only storage path.
	setStatus(task.TaskStatus_CancelRequested, task.TaskStatus_Running)
	watermark, state = run(1, func() {
		setStatus(task.TaskStatus_Running, task.TaskStatus_CancelRequested)
		setStatus(task.TaskStatus_CancelRequested, task.TaskStatus_Canceled)
	})
	require.Equal(t, iscp.ISCPJobState_Completed, state)
	require.Equal(t, "0-0", watermark)
	gotRows, gotChunk = readStorage()
	require.Equal(t, rows, gotRows)
	require.Equal(t, chunk, gotChunk, "terminal cancellation must leave the old marker intact")

}
