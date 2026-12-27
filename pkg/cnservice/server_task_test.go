// Copyright 2024 Matrix Origin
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

package cnservice

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

var _ logservice.CNHAKeeperClient = new(testHAKClient)

type testHAKClient struct {
	cfg        *Config
	closeErr   error
	clusterErr error
	closed     int
	heartbeat  pb.CNStoreHeartbeat
}

func (client *testHAKClient) Close() error {
	client.closed++
	return client.closeErr
}

func (client *testHAKClient) AllocateID(ctx context.Context) (uint64, error) {
	//TODO implement me
	panic("implement me")
}

func (client *testHAKClient) AllocateIDByKey(ctx context.Context, key string) (uint64, error) {
	//TODO implement me
	panic("implement me")
}

func (client *testHAKClient) AllocateIDByKeyWithBatch(ctx context.Context, key string, batch uint64) (uint64, error) {
	//TODO implement me
	panic("implement me")
}

func (client *testHAKClient) GetClusterDetails(ctx context.Context) (pb.ClusterDetails, error) {
	return pb.ClusterDetails{}, client.clusterErr
}

func (client *testHAKClient) GetClusterState(ctx context.Context) (pb.CheckerState, error) {
	cs := pb.CheckerState{
		CNState: pb.CNState{
			Stores: make(map[string]pb.CNStoreInfo),
		},
	}
	return cs, nil
}

func (client *testHAKClient) CheckLogServiceHealth(ctx context.Context) error {
	//TODO implement me
	panic("implement me")
}

func (client *testHAKClient) GetBackupData(ctx context.Context) ([]byte, error) {
	//TODO implement me
	panic("implement me")
}

func (*testHAKClient) UpdateGCReader(context.Context, pb.GCReaderUpdate) error { return nil }

func (client *testHAKClient) SendCNHeartbeat(ctx context.Context, hb pb.CNStoreHeartbeat) (pb.CommandBatch, error) {
	client.heartbeat = hb
	return pb.CommandBatch{}, moerr.NewInternalErrorNoCtx("return_err")
}

func (client *testHAKClient) UpdateNonVotingReplicaNum(ctx context.Context, num uint64) error {
	//TODO implement me
	panic("implement me")
}

func (client *testHAKClient) UpdateNonVotingLocality(ctx context.Context, locality pb.Locality) error {
	//TODO implement me
	panic("implement me")
}

var _ taskservice.TaskRunner = new(testRunner)

type testRunner struct {
	stopErr   error
	stopped   int
	executors map[task.TaskCode]taskservice.TaskExecutor
}

func (runner *testRunner) ID() string {
	//TODO implement me
	panic("implement me")
}

func (runner *testRunner) Start() error {
	//TODO implement me
	panic("implement me")
}

func (runner *testRunner) Stop() error {
	runner.stopped++
	return runner.stopErr
}

func (runner *testRunner) Parallelism() int {
	//TODO implement me
	panic("implement me")
}

func (runner *testRunner) RegisterExecutor(code task.TaskCode, executor taskservice.TaskExecutor) {
	if runner.executors == nil {
		runner.executors = make(map[task.TaskCode]taskservice.TaskExecutor)
	}
	runner.executors[code] = executor
	if code == task.TaskCode_MergeObject {
		tsk := &task.AsyncTask{}
		_ = executor(context.Background(), tsk)
	}
}

func (runner *testRunner) GetExecutor(code task.TaskCode) taskservice.TaskExecutor {
	return runner.executors[code]
}

func (runner *testRunner) Attach(ctx context.Context, taskID uint64, routine taskservice.ActiveRoutine) error {
	//TODO implement me
	panic("implement me")
}

var _ taskservice.TaskServiceHolder = new(testHolder)

type testHolder struct {
	ts       taskservice.TaskService
	closeErr error
	closed   int
}

func (holder *testHolder) Close() error {
	holder.closed++
	return holder.closeErr
}

func (holder *testHolder) Get() (taskservice.TaskService, bool) {
	return holder.ts, true
}

func (holder *testHolder) Create(command pb.CreateTaskService) error {
	//TODO implement me
	panic("implement me")
}

func TestStopTaskReportsRunnerAndHolderFailures(t *testing.T) {
	holderErr := errors.New("holder close failed")
	runnerErr := errors.New("runner stop failed")
	holder := &testHolder{closeErr: holderErr}
	runner := &testRunner{stopErr: runnerErr}
	sv := &service{logger: zap.NewNop()}
	sv.task.holder = holder
	sv.task.runner = runner

	err := closeCNServiceSteps(sv.stopTaskRunner, sv.closeTaskHolder)
	assert.ErrorIs(t, err, holderErr)
	assert.ErrorIs(t, err, runnerErr)
	assert.Equal(t, 1, holder.closed)
	assert.Equal(t, 1, runner.stopped)
}

type storageUsingStopRunner struct {
	*testRunner
	holder *testHolder
}

func (r *storageUsingStopRunner) Stop() error {
	if r.holder.closed != 0 {
		return moerr.NewInternalErrorNoCtx("task storage closed before runner drained")
	}
	return r.testRunner.Stop()
}

func TestStopTaskKeepsStorageOpenUntilRunnerDrains(t *testing.T) {
	holder := &testHolder{}
	runner := &storageUsingStopRunner{testRunner: &testRunner{}, holder: holder}
	sv := &service{logger: zap.NewNop()}
	sv.task.holder = holder
	sv.task.runner = runner
	require.NoError(t, closeCNServiceSteps(sv.stopTaskRunner, sv.closeTaskHolder))
	require.Equal(t, 1, holder.closed)
	require.Equal(t, 1, runner.stopped)
}

type crossDrainingRunner struct {
	*testRunner
	started, otherCanceled chan struct{}
}

func (r *crossDrainingRunner) Stop() error {
	close(r.started)
	<-r.otherCanceled
	return nil
}

func TestStopTaskOwnersSignalsBothBeforeWaiting(t *testing.T) {
	sv := &service{logger: zap.NewNop(), stopper: stopper.NewStopper(t.Name())}
	runner := &crossDrainingRunner{testRunner: &testRunner{}, started: make(chan struct{}), otherCanceled: make(chan struct{})}
	sv.task.runner = runner
	sv.task.runnerReady.Store(true)
	entered := make(chan struct{})
	require.NoError(t, sv.stopper.RunTask(func(ctx context.Context) {
		close(entered)
		<-ctx.Done()
		close(runner.otherCanceled)
		<-runner.started
	}))
	<-entered
	done := make(chan error, 1)
	go func() { done <- sv.stopTaskOwners() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("task owners were not canceled before waiting for each other")
	}
	require.False(t, sv.task.runnerReady.Load())
}

var _ taskservice.TaskService = new(testTS)

type testTS struct {
	cronTasks []task.TaskMetadata
	cronExprs []string
}

func (ts *testTS) Close() error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) CreateAsyncTask(ctx context.Context, metadata task.TaskMetadata) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) CreateBatch(ctx context.Context, metadata []task.TaskMetadata) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) CreateCronTask(ctx context.Context, metadata task.TaskMetadata, cronExpr string) error {
	ts.cronTasks = append(ts.cronTasks, metadata)
	ts.cronExprs = append(ts.cronExprs, cronExpr)
	return nil
}

func (ts *testTS) Allocate(ctx context.Context, value task.AsyncTask, taskRunner string) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) Complete(ctx context.Context, taskRunner string, task task.AsyncTask, result task.ExecuteResult) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) Heartbeat(ctx context.Context, task task.AsyncTask) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) QueryAsyncTask(ctx context.Context, condition ...taskservice.Condition) ([]task.AsyncTask, error) {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) QueryCronTask(ctx context.Context, condition ...taskservice.Condition) ([]task.CronTask, error) {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) CreateDaemonTask(ctx context.Context, value task.TaskMetadata, details *task.Details) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) QueryDaemonTask(ctx context.Context, conds ...taskservice.Condition) ([]task.DaemonTask, error) {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) UpdateDaemonTask(ctx context.Context, tasks []task.DaemonTask, cond ...taskservice.Condition) (int, error) {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) UpdateDaemonTaskStatus(
	ctx context.Context,
	taskID uint64,
	status task.TaskStatus,
	updateAt time.Time,
	endAt time.Time,
	cond ...taskservice.Condition,
) (int, error) {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) HeartbeatDaemonTask(ctx context.Context, task task.DaemonTask) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) StartScheduleCronTask() {
}

func (ts *testTS) StartScheduleSQLTask() {
}

func (ts *testTS) StopScheduleCronTask() {
}

func (ts *testTS) StopScheduleSQLTask() {
}

func (ts *testTS) TruncateCompletedTasks(ctx context.Context) error {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) GetStorage() taskservice.TaskStorage {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) AddCDCTask(ctx context.Context, metadata task.TaskMetadata, details *task.Details, f func(context.Context, taskservice.SqlExecutor) (int, error)) (int, error) {
	//TODO implement me
	panic("implement me")
}

func (ts *testTS) UpdateOwnedCDCTask(context.Context, taskservice.CDCTaskOwner, taskservice.CDCTaskTransition, func(context.Context, taskservice.SqlExecutor) error) error {
	panic("implement me")
}

func (ts *testTS) UpdateCDCTask(ctx context.Context, status task.TaskStatus, f func(context.Context, task.TaskStatus, map[taskservice.CDCTaskKey]struct{}, taskservice.SqlExecutor) (int, error), condition ...taskservice.Condition) (int, error) {
	//TODO implement me
	panic("implement me")
}

func Test_canClaimDaemonTask(t *testing.T) {
	conf := &Config{}
	client := &testHAKClient{
		cfg: conf,
	}

	run := &testRunner{}

	sv := &service{
		cfg:             conf,
		_hakeeperClient: client,
	}
	sv.task.runner = run

	ret := sv.canClaimDaemonTask("abc")
	assert.False(t, ret)
}

func Test_registerExecutorsLocked(t *testing.T) {
	conf := &Config{}
	client := &testHAKClient{
		cfg: conf,
	}

	run := &testRunner{}

	exec := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		if strings.HasPrefix(sql, "select mo_ctl") {
			return executor.Result{}, moerr.NewInternalErrorNoCtx("return error")
		}
		return executor.Result{}, nil
	})

	sv := &service{
		cfg:             conf,
		_hakeeperClient: client,
		sqlExecutor:     exec,
		logger:          zap.NewNop(),
	}
	sv.task.runner = run

	ts := &testTS{}

	sv.task.holder = &testHolder{
		ts: ts,
	}

	sv.registerExecutorsLocked()
	require.Nil(t, run.GetExecutor(task.TaskCode_ISCPExecutor), "unsupported storage must not claim ISCP")
	require.Nil(t, run.GetExecutor(task.TaskCode_InitCdc), "unsupported storage must not claim CDC")
	require.NotNil(t, run.GetExecutor(task.TaskCode_DataBranchLineageGC))
	require.Len(t, ts.cronTasks, 1)
	assert.Equal(t, task.TaskCode_DataBranchLineageGC, ts.cronTasks[0].Executor)
	assert.Equal(t, "data_branch_lineage_gc", ts.cronTasks[0].ID)
	assert.Equal(t, "0 */5 * * * *", ts.cronExprs[0])

	compatible := &testRunner{}
	sv.task.runner = compatible
	sv.task.taskLeaseInCatalog = true
	sv.registerExecutorsLocked()
	require.NotNil(t, compatible.GetExecutor(task.TaskCode_ISCPExecutor))
	require.NotNil(t, compatible.GetExecutor(task.TaskCode_InitCdc))
}
