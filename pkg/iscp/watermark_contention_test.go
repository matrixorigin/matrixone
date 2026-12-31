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
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

type watermarkSQLProbe struct {
	executor.SQLExecutor
	held, resume chan struct{}
	once         sync.Once
}

func (p *watermarkSQLProbe) Exec(ctx context.Context, statement string, opts executor.Options) (executor.Result, error) {
	if opts.Txn() == nil || opts.Txn().TxnOptions().SessionID != "flush watermark for all tables" {
		return p.SQLExecutor.Exec(ctx, statement, opts)
	}
	// A private copy of the catalog row layout keeps the live daemon from
	// consuming these synthetic scheduler jobs. SQL compilation and row locking
	// still use the real service executor and the production statement options.
	statement = strings.ReplaceAll(statement, "mo_catalog.mo_iscp_log", "watermark_contention.jobs")
	result, err := p.SQLExecutor.Exec(ctx, statement, opts)
	if err == nil && result.AffectedRows == 1 && strings.Contains(statement, "AND table_id = 3 ") {
		p.once.Do(func() {
			close(p.held)
			select {
			case <-p.resume:
			case <-ctx.Done():
			}
		})
	}
	return result, err
}

// Retirement holds the second row while the publisher commits the first.
// FastFail must yield the second row without undoing the first commit.
func TestWatermarkBatchYieldsToRetirement(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(defines.AttachAccountId(context.Background(), 0), 30*time.Second)
	defer cancel()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	peer, err := cluster.GetCNService(1)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", peer.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	_, err = db.ExecContext(ctx, "create database watermark_contention")
	require.NoError(t, err)
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cleanupCancel()
		if _, err := db.ExecContext(cleanupCtx, "drop database watermark_contention"); err != nil {
			t.Errorf("drop watermark contention database: %v", err)
		}
	}()
	for _, statement := range []string{
		"create table watermark_contention.jobs(account_id int unsigned,table_id bigint unsigned,job_name varchar(100),job_id bigint unsigned,job_state int,watermark varchar(100),job_status json,drop_at timestamp null,primary key(account_id,table_id,job_name,job_id))",
		`insert into watermark_contention.jobs values(1,3,'first',1,3,'1-0','{"LSN":5,"Stage":1}',null),(1,4,'second',1,3,'1-0','{"LSN":5,"Stage":1}',null)`,
	} {
		_, err = db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	t.Run("legacy status", func(t *testing.T) {
		_, err := db.ExecContext(ctx, `insert into watermark_contention.jobs values
			(1,5,'legacy',1,3,'1-0','{"Stage":1,"ErrorCode":42,"Other":"retained"}',null),
			(1,5,'legacy',2,3,'1-0','{"Stage":1}',now()),
			(1,5,'legacy',3,2,'1-0','{"Stage":1}',null),
			(1,5,'legacy',4,3,'1-0','{"LSN":0,"Stage":0}',null)`)
		require.NoError(t, err)
		advance := func(jobID, expected uint64, want int64) {
			t.Helper()
			statement := cdc.CDCSQLBuilder.ISCPLogAdvanceWatermarkSQL(
				1, 5, "legacy", jobID, types.BuildTS(2, 0), expected)
			result, err := db.ExecContext(ctx, strings.Replace(statement, "mo_catalog.mo_iscp_log", "watermark_contention.jobs", 1))
			require.NoError(t, err)
			rows, err := result.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, want, rows, "job %d, expected LSN %d", jobID, expected)
		}
		advance(1, 5, 0)
		advance(1, 0, 1)
		advance(1, 0, 0)
		advance(2, 0, 0)
		advance(3, 0, 0)
		advance(4, 0, 1)
		for id, want := range []string{
			`{"LSN":1,"Stage":1,"ErrorCode":42,"Other":"retained"}`,
			`{"Stage":1}`, `{"Stage":1}`, `{"LSN":1,"Stage":0}`,
		} {
			var status, watermark string
			err := db.QueryRowContext(ctx, "select job_status,watermark from watermark_contention.jobs where table_id=5 and job_id=?", id+1).Scan(&status, &watermark)
			require.NoError(t, err)
			require.JSONEq(t, want, status)
			require.Equal(t, []string{"2-0", "1-0", "1-0", "2-0"}[id], watermark)
		}
	})
	service := cn.RawService().(cnservice.Service)
	peerService := peer.RawService().(cnservice.Service)
	// Cross-CN sessions do not share a commit frontier. Fence each handoff
	// before creating the reader's transaction, using this test's own budget.
	syncCommit := func(reader, writer cnservice.Service) {
		t.Helper()
		commitTS := writer.GetTxnClient().GetLatestCommitTS()
		require.False(t, commitTS.IsEmpty())
		snapshot, err := reader.GetTxnClient().WaitLogTailAppliedAt(ctx, commitTS)
		require.NoError(t, err)
		require.True(t, snapshot.Greater(commitTS))
	}
	syncCommit(service, peerService)
	rt := moruntime.ServiceRuntime(cn.ServiceID())
	original, ok := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	require.True(t, ok)
	probe := &watermarkSQLProbe{SQLExecutor: original.(executor.SQLExecutor), held: make(chan struct{}), resume: make(chan struct{})}
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, probe)
	t.Cleanup(func() { rt.SetGlobalVariables(moruntime.InternalSQLExecutor, original) })
	var resumeOnce sync.Once
	resume := func() { resumeOnce.Do(func() { close(probe.resume) }) }
	defer resume()
	flush, persisted := iscp.NewWatermarkBatchForTest(ctx, cn.ServiceID(), service.GetEngine(), service.GetTxnClient())
	flushed := make(chan struct{})
	var flushErr error
	go func() { flushErr = flush(); close(flushed) }()
	defer func() { cancel(); resume(); <-flushed }()
	select {
	case <-probe.held:
	case <-flushed:
		t.Fatalf("publisher exited before acquiring its first row: %v", flushErr)
	case <-ctx.Done():
		t.Fatal("publisher did not acquire its first row", ctx.Err())
	}
	retirement, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer retirement.Rollback()
	result, err := retirement.ExecContext(ctx, "update watermark_contention.jobs set drop_at=now() where account_id=1 and table_id=4 and job_name='second' and job_id=1")
	require.NoError(t, err)
	affected, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), affected)
	resume()
	<-flushed
	require.ErrorContains(t, flushErr, "wait policy is fast fail")
	want := []types.TS{types.BuildTS(2, 0), types.BuildTS(1, 0)}
	require.Equal(t, want, persisted())
	result, err = retirement.ExecContext(ctx, "update watermark_contention.jobs set drop_at=now() where account_id=1 and table_id=3 and job_name='first' and job_id=1")
	require.NoError(t, err, "retirement must acquire the row released by the publisher")
	affected, err = result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), affected)
	require.NoError(t, retirement.Commit())
	syncCommit(peerService, service)
	checkRows := func() {
		t.Helper()
		var rows int
		err := db.QueryRowContext(ctx, `select count(*) from watermark_contention.jobs where
			(table_id=3 and watermark='2-0' and cast(json_extract(job_status,'$.LSN') as unsigned)=6 and drop_at is not null) or
			(table_id=4 and watermark='1-0' and cast(json_extract(job_status,'$.LSN') as unsigned)=5 and drop_at is not null)`).Scan(&rows)
		require.NoError(t, err)
		require.Equal(t, 2, rows)
	}
	checkRows()
	// The local job has not seen retirement yet. Its retry must not write
	// through the retired catalog row or lose the first job's progress.
	syncCommit(service, peerService)
	require.NoError(t, flush())
	require.Equal(t, want, persisted())
	syncCommit(peerService, service)
	checkRows()
}
