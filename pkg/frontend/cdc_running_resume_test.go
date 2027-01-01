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

package frontend

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// RESUME of a Running task installs a new daemon generation before the
// executor clears table errors in place. A PAUSE that wins before the status
// returns to Running must still checkpoint sink commits the running readers
// already confirmed; otherwise the next RESUME replays visible UPDATEs (#34554).
func TestRunningResumeThenPauseCheckpointsConfirmedCommit(t *testing.T) {
	ctx := t.Context()
	claim := task.DaemonTask{
		ID: 12, TaskRunner: "cn", LastRun: time.UnixMicro(42), TaskStatus: task.TaskStatus_Running,
	}
	store := taskservice.NewMemTaskStorage()
	service := taskservice.NewTaskService(runtime.DefaultRuntime(), store)
	defer service.Close()
	_, err := store.AddDaemonTask(ctx, claim)
	require.NoError(t, err)

	catalog := &claimLossWatermarkCatalog{ownerGeneration: 42, watermark: "100-0"}
	updater := cdc.NewCDCWatermarkUpdater(t.Name(), catalog, cdc.WithCronJobInterval(time.Hour))
	require.NoError(t, updater.Start(ctx))
	defer updater.Stop()
	ar := cdc.NewCdcActiveRoutine()
	exec := &CDCTaskExecutor{
		ie: &cdcCatalogStateExecutor{}, watermarkUpdater: updater, taskService: service,
		stateMachine: NewExecutorStateMachine(), holdCh: make(chan int, 1), activeRoutine: ar,
		spec: &task.CreateCdcDetails{TaskId: "task", TaskName: "task", Accounts: []*task.Account{{Id: 1}}},
	}
	require.NoError(t, exec.stateMachine.Transition(TransitionStart))
	require.NoError(t, exec.stateMachine.Transition(TransitionStartSuccess))
	exec.UpdateDaemonTaskClaim(claim)
	owner := exec.currentDaemonClaimFence()

	key := &cdc.WatermarkKey{AccountId: 1, TaskId: "task", DBName: "src", TableName: "ev"}
	from, sourceGeneration, err := updater.ClaimWatermarkOwner(ctx, key, owner)
	require.NoError(t, err)
	to := types.BuildTS(200, 0)
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	// The sink takes over the database below; until then this cleanup owns
	// it, so a failed setup assertion cannot leak it.
	sinkOwnsDB := false
	defer func() {
		if !sinkOwnsDB {
			assert.NoError(t, db.Close())
		}
	}()
	target, err := newExecutorWithDB(ctx, db)
	require.NoError(t, err)
	sink := cdc.NewMysqlSinker2(target, 1, "task", &cdc.DbTableInfo{}, updater, nil, ar)
	sinkOwnsDB = true
	go sink.Run(ctx, ar)
	defer func() {
		mock.ExpectClose()
		sink.Close()
		assert.NoError(t, mock.ExpectationsWereMet())
	}()
	txn := cdc.NewTransactionManager(sink, updater, 1, "task", "src", "ev")
	txn.SetOwnerFence(owner)
	txn.SetWatermarkGeneration(sourceGeneration)
	mock.ExpectBegin()
	require.NoError(t, txn.BeginTransaction(ctx, from, to))
	mock.ExpectCommit()
	require.NoError(t, txn.CommitTransaction(ctx))
	cached, err := updater.GetFromCache(ctx, key)
	require.NoError(t, err)
	require.Equal(t, to, cached)

	setStatus := func(status, expected task.TaskStatus) {
		n, err := store.UpdateDaemonTaskStatus(ctx, claim.ID, status, time.Now(), time.Time{},
			taskservice.WithTaskStatusCond(expected))
		require.NoError(t, err)
		require.Equal(t, 1, n)
	}
	// Same order as taskservice resumeTask.Handle: durable generation CAS,
	// claim publication, executor Resume, then a PAUSE before promotion.
	setStatus(task.TaskStatus_ResumeRequested, task.TaskStatus_Running)
	resumed := claim
	resumed.TaskStatus = task.TaskStatus_ResumeRequested
	resumed.LastRun = time.UnixMicro(43)
	n, err := service.UpdateDaemonTask(ctx, []task.DaemonTask{resumed},
		taskservice.WithTaskStatusCond(task.TaskStatus_ResumeRequested), taskservice.WithLastRun(claim.LastRun))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	exec.UpdateDaemonTaskClaim(resumed)
	require.Same(t, owner, exec.currentDaemonClaimFence(), "running pipelines keep their fence")
	require.NoError(t, exec.Resume())
	require.Same(t, ar, exec.currentActiveRoutine())
	setStatus(task.TaskStatus_PauseRequested, task.TaskStatus_ResumeRequested)
	require.NoError(t, exec.Pause())

	catalog.mu.Lock()
	durable := catalog.watermark
	catalog.mu.Unlock()
	require.Equal(t, to.ToString(), durable)
}

func TestResumeClaimFenceAdoptionRequiresRunningExecutor(t *testing.T) {
	claim := task.DaemonTask{
		ID: 12, TaskRunner: "cn", LastRun: time.UnixMicro(42), TaskStatus: task.TaskStatus_Running,
	}
	resumed := claim
	resumed.TaskStatus = task.TaskStatus_ResumeRequested
	resumed.LastRun = time.UnixMicro(43)
	restarted := resumed
	restarted.TaskStatus = task.TaskStatus_RestartRequested
	otherRunner := resumed
	otherRunner.TaskRunner = "other"

	newExecutor := func(t *testing.T, running bool) *CDCTaskExecutor {
		service := taskservice.NewTaskService(runtime.DefaultRuntime(), taskservice.NewMemTaskStorage())
		t.Cleanup(func() { _ = service.Close() })
		exec := &CDCTaskExecutor{taskService: service, stateMachine: NewExecutorStateMachine()}
		if running {
			require.NoError(t, exec.stateMachine.Transition(TransitionStart))
			require.NoError(t, exec.stateMachine.Transition(TransitionStartSuccess))
		}
		exec.UpdateDaemonTaskClaim(claim)
		return exec
	}
	for _, tc := range []struct {
		name    string
		running bool
		next    task.DaemonTask
		adopted bool
	}{
		{name: "running resume", running: true, next: resumed, adopted: true},
		{name: "stopped resume", next: resumed},
		{name: "running restart", running: true, next: restarted},
		{name: "other runner", running: true, next: otherRunner},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := newExecutor(t, tc.running)
			owner := exec.currentDaemonClaimFence()
			exec.UpdateDaemonTaskClaim(tc.next)
			if !tc.adopted {
				require.NotSame(t, owner, exec.currentDaemonClaimFence())
				require.Equal(t, uint64(43), exec.currentDaemonClaimFence().GenerationToken())
				return
			}
			require.Same(t, owner, exec.currentDaemonClaimFence())
			// A replacement generation started after the adoption (for example
			// because the executor failed first) receives the durable token.
			exec.renewDaemonClaimFenceForReplacement()
			renewed := exec.currentDaemonClaimFence()
			require.NotSame(t, owner, renewed)
			require.Equal(t, uint64(43), renewed.GenerationToken())
			exec.renewDaemonClaimFenceForReplacement()
			require.Same(t, renewed, exec.currentDaemonClaimFence())
		})
	}
}

// newExecutorWithDB builds a sink executor over db. The package-level
// connection factory is swapped only for this call and restored by defer,
// even if NewExecutor panics.
func newExecutorWithDB(ctx context.Context, db *sql.DB) (*cdc.Executor, error) {
	openDB := cdc.OpenDbConn
	defer func() { cdc.OpenDbConn = openDB }()
	cdc.OpenDbConn = func(context.Context, string, string, string, int, string) (*sql.DB, error) { return db, nil }
	return cdc.NewExecutor(ctx, "", "", "", 0, 0, 0, "", false)
}
