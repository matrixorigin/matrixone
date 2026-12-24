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

package cdc

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	"github.com/stretchr/testify/require"
)

type errorOnlyWatermarkExecutor struct {
	key              WatermarkKey
	watermark        string
	initial          string
	concurrent       string
	errMsg           string
	rowExists        bool
	dropAfterRead    bool
	updateErr        error
	updateStatements []string
}

func (m *errorOnlyWatermarkExecutor) Exec(_ context.Context, query string, _ ie.SessionOverrideOptions) error {
	m.updateStatements = append(m.updateStatements, query)
	if !strings.HasPrefix(query, "UPDATE `mo_catalog`.`mo_cdc_watermark` SET watermark=") {
		return moerr.NewInternalErrorNoCtx("unexpected SQL in error-only watermark test")
	}
	if m.updateErr != nil {
		return m.updateErr
	}
	if m.dropAfterRead {
		m.rowExists = false
	} else if m.concurrent != "" {
		m.watermark = m.concurrent
	} else if m.watermark == "" {
		m.watermark = m.initial
	}
	return nil
}

func (m *errorOnlyWatermarkExecutor) Query(_ context.Context, _ string, _ ie.SessionOverrideOptions) ie.InternalExecResult {
	result := &InternalExecResultForTest{resultSet: &MysqlResultSetForTest{}}
	if m.rowExists {
		result.resultSet.Data = [][]interface{}{{
			strconv.FormatUint(m.key.AccountId, 10), m.key.TaskId,
			m.key.DBName, m.key.TableName, m.watermark,
		}}
	}
	return result
}

func (m *errorOnlyWatermarkExecutor) ApplySessionOverride(ie.SessionOverrideOptions) {}

func TestSnapshotCommitErrorSurvivesCatalogFailure(t *testing.T) {
	ctx := t.Context()
	u := NewCDCWatermarkUpdater(t.Name(), &retryableMockExecutor{failRemaining: 1})
	u.Start()
	defer u.Stop()
	key := WatermarkKey{AccountId: 1, TaskId: "task", DBName: "db", TableName: "t"}
	unknown := &snapshotCommitError{cause: moerr.NewRPCTimeout(ctx), end: types.BuildTS(100, 0)}
	retryable, classified := ClassifyRetryableError(unknown)
	require.True(t, classified)
	require.False(t, retryable)
	require.ErrorContains(t, u.UpdateWatermarkErrMsg(ctx, &key, unknown.Error(), &ErrorContext{}), "mock exec failure")
	u.UnmarkTaskPaused(key.TaskId)
	u.ForgetTaskErrors(2, key.TaskId)
	u.ForgetTaskErrors(1, "other")
	require.True(t, u.HasUnresolvedSnapshot(key))
	u.ForgetTaskErrors(1, key.TaskId)
	require.False(t, u.HasUnresolvedSnapshot(key))
}

func TestWatermarkUpdaterInitializesErrorOnlyRow(t *testing.T) {
	key := WatermarkKey{AccountId: 1, TaskId: "task'1", DBName: "db'1", TableName: "t'1"}
	initial := types.BuildTS(37, 4)
	other := types.BuildTS(22, 2)
	updateErr := moerr.NewInternalErrorNoCtx("injected update failure")
	for _, tc := range []struct {
		name       string
		concurrent string
		drop       bool
		err        error
		want       types.TS
		wantErr    error
	}{
		{name: "initialize", want: initial},
		{name: "concurrent_initializer_wins", concurrent: other.ToString(), want: other},
		{name: "deleted_after_read", drop: true, wantErr: ErrNoWatermarkFound},
		{name: "update_fails", err: updateErr, wantErr: updateErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &errorOnlyWatermarkExecutor{
				key: key, initial: initial.ToString(), concurrent: tc.concurrent,
				errMsg: "retryable table error", rowExists: true, dropAfterRead: tc.drop, updateErr: tc.err,
			}
			u := NewCDCWatermarkUpdater(t.Name(), exec)
			job := NewGetOrAddCommittedWMJob(context.Background(), &key, &initial)
			u.onJobs(job)
			result := job.GetResult()
			if tc.wantErr != nil {
				require.ErrorIs(t, result.Err, tc.wantErr)
				_, err := u.GetFromCache(context.Background(), &key)
				require.ErrorIs(t, err, ErrNoWatermarkFound)
			} else {
				require.NoError(t, result.Err)
				require.Equal(t, tc.want, result.Res)
				got, err := u.GetFromCache(context.Background(), &key)
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			}
			require.Equal(t, "retryable table error", exec.errMsg)
			require.Len(t, exec.updateStatements, 1)
			require.Contains(t, exec.updateStatements[0], "watermark IS NULL OR watermark = ''")
			require.Contains(t, exec.updateStatements[0], "db_name = 'db''1'")
		})
	}
}

func TestWatermarkUpdaterErrorOnlyReadAndMalformedCheckpoint(t *testing.T) {
	key := WatermarkKey{AccountId: 1, TaskId: "task", DBName: "db", TableName: "tbl"}
	exec := &errorOnlyWatermarkExecutor{key: key, rowExists: true}
	u := NewCDCWatermarkUpdater(t.Name(), exec)
	u.readKeysBuffer[key] = WatermarkResult{}
	_, err := u.execReadWM()
	require.NoError(t, err)
	require.True(t, u.readKeysBuffer[key].uninitialized)
	require.Empty(t, exec.updateStatements, "an error-only read must not invent a checkpoint")

	exec.watermark = "not-a-timestamp"
	initial := types.BuildTS(37, 4)
	job := NewGetOrAddCommittedWMJob(t.Context(), &key, &initial)
	flush := NewCommittingWMJob(t.Context())
	other := key
	other.TableName = "healthy"
	flush.Key = &other
	u.onJobs(job, flush)
	require.ErrorContains(t, job.GetResult().Err, "invalid CDC watermark")
	require.NoError(t, flush.GetResult().Err)
	require.Empty(t, exec.updateStatements)
}

// The initial SELECT finds only an error-only row. The other keys use the
// normal checkpoint executor, including the durable readback after Remove.
type mixedInitializationExecutor struct {
	*checkpointDropExecutor
	other errorOnlyWatermarkExecutor
}

func (e *mixedInitializationExecutor) Query(ctx context.Context, sql string, opts ie.SessionOverrideOptions) ie.InternalExecResult {
	if strings.Contains(sql, "'other'") {
		return e.other.Query(ctx, sql, opts)
	}
	return e.checkpointDropExecutor.Query(ctx, sql, opts)
}

func (e *mixedInitializationExecutor) Exec(ctx context.Context, sql string, opts ie.SessionOverrideOptions) error {
	if strings.HasPrefix(sql, "UPDATE ") {
		return e.other.Exec(ctx, sql, opts)
	}
	return e.checkpointDropExecutor.Exec(ctx, sql, opts)
}

func TestWatermarkUpdaterMixedInitialization(t *testing.T) {
	ctx := t.Context()
	key := WatermarkKey{AccountId: 2, TaskId: "live", DBName: "db", TableName: "tbl"}
	other, fresh := key, key
	other.TaskId, fresh.TaskId = "other", "fresh"
	old, latest := types.BuildTS(10, 1), types.BuildTS(30, 1)
	exec := &mixedInitializationExecutor{
		checkpointDropExecutor: &checkpointDropExecutor{mockSQLExecutor: initMockSQLExecutorForWatermarkUpdater(t)},
		other:                  errorOnlyWatermarkExecutor{key: other, rowExists: true, dropAfterRead: true},
	}
	u := NewCDCWatermarkUpdater(t.Name(), exec)
	// Seed synchronously, then hand the worker to the queue. Never run two
	// onJobs callbacks concurrently on the same updater.
	seed := NewGetOrAddCommittedWMJob(ctx, &key, &old)
	u.onJobs(seed)
	require.NoError(t, seed.GetResult().Err)
	u.queue.Start()
	defer u.queue.Stop()
	require.NoError(t, u.UpdateWatermarkOnly(ctx, &key, &latest))
	u.MarkTaskPausing(key.TaskId)
	dropped := NewGetOrAddCommittedWMJob(ctx, &other, &old)
	duplicate := NewGetOrAddCommittedWMJob(ctx, &other, &old)
	add := NewGetOrAddCommittedWMJob(ctx, &fresh, &old)
	u.customized.scheduleJob = func(flush *UpdaterJob) error {
		u.onJobs(dropped, add, duplicate, flush)
		return nil
	}
	require.NoError(t, u.RemoveCachedWM(ctx, &key))
	u.customized.scheduleJob = u.scheduleJob
	u.MarkTaskPaused(key.TaskId)
	require.NoError(t, u.ForceFlushTask(ctx, key.TaskId))
	require.ErrorIs(t, dropped.GetResult().Err, ErrNoWatermarkFound)
	require.ErrorIs(t, duplicate.GetResult().Err, ErrNoWatermarkFound)
	require.Len(t, exec.other.updateStatements, 1)
	row, err := exec.GetTableDataByPK("mo_catalog", "mo_cdc_watermark", []string{"2", "live", "db", "tbl"})
	require.NoError(t, err)
	require.Equal(t, latest.ToString(), row[4])
	require.NoError(t, add.GetResult().Err)
	require.Equal(t, old, add.GetResult().Res)
}

func TestWatermarkUpdaterMalformedRowIsLocal(t *testing.T) {
	ctx := t.Context()
	other := WatermarkKey{AccountId: 2, TaskId: "other", DBName: "db", TableName: "tbl"}
	fresh := other
	fresh.TaskId = "live"
	old := types.BuildTS(10, 1)
	exec := &mixedInitializationExecutor{
		checkpointDropExecutor: &checkpointDropExecutor{mockSQLExecutor: initMockSQLExecutorForWatermarkUpdater(t)},
		other:                  errorOnlyWatermarkExecutor{key: other, rowExists: true, watermark: "bad"},
	}
	u := NewCDCWatermarkUpdater(t.Name(), exec)
	malformed := NewGetOrAddCommittedWMJob(ctx, &other, &old)
	healthy := NewGetOrAddCommittedWMJob(ctx, &fresh, &old)
	u.onJobs(malformed, healthy)
	require.ErrorContains(t, malformed.GetResult().Err, "invalid CDC watermark")
	require.NoError(t, healthy.GetResult().Err)
	require.Equal(t, old, healthy.GetResult().Res)
}
