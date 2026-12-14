// Copyright 2022 Matrix Origin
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

package task

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type recordingAllocateTaskService struct {
	taskservice.TaskService
	err     error
	runners []string
}

func TestSQLTaskAllocationFailureLogsAreBounded(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	serviceID := "sql-task-allocation-log-test"
	runtime.SetupServiceBasedRuntime(serviceID, runtime.NewRuntime(metadata.ServiceType_LOG, serviceID, zap.New(core)))
	store := &recordingAllocateTaskService{err: errors.New("injected allocation failure")}
	pool := newCNPoolWithCNState(pb.CNState{Stores: map[string]pb.CNStoreInfo{"cn1": {}}})
	beforeFailures := testutil.ToFloat64(v2.SQLTaskAllocationFailureCounter)
	for id := uint64(1); id <= 100; id++ {
		allocateTask(serviceID, store, task.AsyncTask{
			ID: id,
			Metadata: task.TaskMetadata{
				ID:       "sql-task-test",
				Executor: task.TaskCode_SQLTask,
			},
		}, pool)
	}
	require.Len(t, store.runners, 100)
	require.LessOrEqual(t, logs.FilterMessage("failed to allocate task").Len(), 3)
	require.GreaterOrEqual(t, testutil.ToFloat64(v2.SQLTaskAllocationFailureCounter)-beforeFailures, float64(100))

	// Non-SQL task diagnostics keep their existing behavior.
	before := logs.FilterMessage("failed to allocate task").Len()
	allocateTask(serviceID, store, task.AsyncTask{ID: 101, Metadata: task.TaskMetadata{Executor: task.TaskCode_TestOnly}}, pool)
	require.Equal(t, before+1, logs.FilterMessage("failed to allocate task").Len())

	store.err = nil
	for id := uint64(102); id < 202; id++ {
		allocateTask(serviceID, store, task.AsyncTask{ID: id, Metadata: task.TaskMetadata{Executor: task.TaskCode_SQLTask}}, pool)
	}
	require.Len(t, store.runners, 201)
	require.LessOrEqual(t, logs.FilterMessage("task allocated").Len(), 3)
}

func (s *recordingAllocateTaskService) Allocate(
	_ context.Context,
	_ task.AsyncTask,
	taskRunner string,
) error {
	s.runners = append(s.runners, taskRunner)
	return s.err
}

func TestMain(m *testing.M) {
	logutil.SetupMOLogger(&logutil.LogConfig{
		Level:  "debug",
		Format: "console",
	})

	runtime.SetupServiceBasedRuntime("", runtime.NewRuntime(metadata.ServiceType_LOG, "test", logutil.GetGlobalLogger()))
	m.Run()
}

func TestGetExpiredTasks(t *testing.T) {
	cases := []struct {
		tasks     []task.AsyncTask
		workingCN pb.CNState

		expected map[uint64]struct{}
	}{
		{
			tasks:     nil,
			workingCN: pb.CNState{},

			expected: nil,
		},
		{
			// CN running task 1 is expired.
			tasks: []task.AsyncTask{
				{ID: 1, TaskRunner: "a", LastHeartbeat: time.Now().UnixMilli()},
				{ID: 2, TaskRunner: "b", LastHeartbeat: time.Now().UnixMilli()},
			},
			workingCN: pb.CNState{Stores: map[string]pb.CNStoreInfo{"b": {}}},

			expected: map[uint64]struct{}{1: {}},
		},
		{
			// Heartbeat of task 1 is expired.
			tasks: []task.AsyncTask{
				{ID: 1, TaskRunner: "a", LastHeartbeat: time.Now().Add(-taskSchedulerDefaultTimeout - 1).UnixMilli()},
				{ID: 2, TaskRunner: "b", LastHeartbeat: time.Now().UnixMilli()},
			},
			workingCN: pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}, "b": {}}},

			expected: map[uint64]struct{}{1: {}},
		},
	}

	for _, c := range cases {
		results := getExpiredTasks(c.tasks, newCNPoolWithCNState(c.workingCN))
		for _, asyncTask := range results {
			_, ok := c.expected[asyncTask.ID]
			assert.True(t, ok)
		}
	}
}

func TestGetCNOrderedMap(t *testing.T) {
	cases := []struct {
		tasks     []task.AsyncTask
		workingCN pb.CNState

		expected *cnPool
	}{
		{
			tasks:     nil,
			workingCN: pb.CNState{},

			expected: newCNPool(),
		},
		{
			tasks: []task.AsyncTask{
				{TaskRunner: "a", LastHeartbeat: time.Now().UnixMilli()},
				{TaskRunner: "b", LastHeartbeat: time.Now().UnixMilli()},
				{TaskRunner: "b", LastHeartbeat: time.Now().UnixMilli()}},
			workingCN: pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}, "b": {}}},

			expected: &cnPool{
				freq:     map[string]uint32{"a": 1, "b": 2},
				sortedCN: []cnStore{{uuid: "a", info: pb.CNStoreInfo{}}, {uuid: "b", info: pb.CNStoreInfo{}}},
			},
		},
		{
			tasks: []task.AsyncTask{
				{TaskRunner: "a", LastHeartbeat: time.Now().UnixMilli()},
				{TaskRunner: "b", LastHeartbeat: time.Now().UnixMilli()},
				{TaskRunner: "a", LastHeartbeat: time.Now().UnixMilli()},
				{TaskRunner: "a", LastHeartbeat: time.Now().UnixMilli()}},
			workingCN: pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}, "b": {}}},

			expected: &cnPool{
				freq:     map[string]uint32{"a": 3, "b": 1},
				sortedCN: []cnStore{{uuid: "b", info: pb.CNStoreInfo{}}, {uuid: "a", info: pb.CNStoreInfo{}}},
			},
		},
	}

	for _, c := range cases {
		pool := newCNPoolWithCNState(c.workingCN)
		getExpiredTasks(c.tasks, pool)
		assert.Equal(t, c.expected, pool)
	}
}

func TestScheduleCreatedTasks(t *testing.T) {
	service := newTestTaskService(t)
	scheduler := NewScheduler("", func() taskservice.TaskService { return service }, hakeeper.Config{})
	cnState := pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}}}
	currentTick := uint64(0)

	// Schedule empty task
	scheduler.Schedule(cnState, currentTick)

	// Create Task 1
	assert.NoError(t, service.CreateAsyncTask(context.Background(), task.TaskMetadata{ID: "1"}))
	query, err := service.QueryAsyncTask(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, task.TaskStatus_Created, query[0].Status)

	// Schedule Task 1
	scheduler.Schedule(cnState, currentTick)

	query, err = service.QueryAsyncTask(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, "a", query[0].TaskRunner)
	assert.Equal(t, task.TaskStatus_Running, query[0].Status)

	// Create Task 2
	assert.NoError(t, service.CreateAsyncTask(context.Background(), task.TaskMetadata{ID: "2"}))
	query, err = service.QueryAsyncTask(context.Background(),
		taskservice.WithTaskStatusCond(task.TaskStatus_Created))
	assert.NoError(t, err)
	assert.Equal(t, 1, len(query))
	assert.NotNil(t, query[0].Status)

	// Add CNStore "b"
	cnState = pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}, "b": {}}}

	// Schedule Task 2
	scheduler.Schedule(cnState, currentTick)

	query, err = service.QueryAsyncTask(context.Background(), taskservice.WithTaskRunnerCond(taskservice.EQ, "b"))
	assert.NoError(t, err)
	assert.NotNil(t, query)
	assert.Equal(t, task.TaskStatus_Running, query[0].Status)
}

func TestScheduleCreatedTasksBalancesBatchAcrossCNs(t *testing.T) {
	service := newTestTaskService(t)
	scheduler := NewScheduler("", func() taskservice.TaskService { return service }, hakeeper.Config{})

	require.NoError(t, service.CreateAsyncTask(context.Background(), task.TaskMetadata{ID: "existing"}))
	scheduler.Schedule(pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}}}, 0)

	require.NoError(t, service.CreateBatch(context.Background(), []task.TaskMetadata{
		{ID: "new-1"},
		{ID: "new-2"},
		{ID: "new-3"},
	}))
	scheduler.Schedule(pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}, "b": {}}}, 0)

	tasks, err := service.QueryAsyncTask(context.Background(),
		taskservice.WithTaskStatusCond(task.TaskStatus_Running))
	require.NoError(t, err)
	counts := make(map[string]int)
	for _, asyncTask := range tasks {
		counts[asyncTask.TaskRunner]++
	}
	assert.Equal(t, 2, counts["a"])
	assert.Equal(t, 2, counts["b"])
}

func TestScheduleGlobalCatalogTasksRequireFullCatalog(t *testing.T) {
	ctx := t.Context()
	service := newTestTaskService(t)
	s := NewScheduler("", func() taskservice.TaskService { return service }, hakeeper.Config{})
	state := pb.CNState{Stores: make(map[string]pb.CNStoreInfo)}
	state.Update(pb.CNStoreHeartbeat{UUID: "lazy"}, 1)
	labels := map[string]metadata.LabelList{"account": {Labels: []string{"metrics"}}}
	state.UpdateLabel(pb.CNStoreLabel{UUID: "lazy", Labels: labels})
	require.NoError(t, service.CreateBatch(ctx, []task.TaskMetadata{
		{ID: "stats", Executor: task.TaskCode_MOTableStats},
		{ID: "usage", Executor: task.TaskCode_MetricStorageUsage},
		{ID: "tagged", Executor: task.TaskCode_MetricStorageUsage, Options: task.TaskOptions{Labels: map[string]string{"account": "metrics"}}},
		{ID: "lineage", Executor: task.TaskCode_DataBranchLineageGC},
		{ID: "indexes", Executor: task.TaskCode_IndexUpdateTaskExecutor},
		{ID: "ordinary"},
	}))
	s.Schedule(state, 1)
	pending, err := service.QueryAsyncTask(ctx, taskservice.WithTaskStatusCond(task.TaskStatus_Created))
	require.NoError(t, err)
	require.Len(t, pending, 5)

	state.Update(pb.CNStoreHeartbeat{UUID: "full", FullCatalogSubscription: true}, 2)
	s.Schedule(state, 2)
	pending, err = service.QueryAsyncTask(ctx, taskservice.WithTaskStatusCond(task.TaskStatus_Created))
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, "tagged", pending[0].Metadata.ID)
	state.UpdateLabel(pb.CNStoreLabel{UUID: "full", Labels: labels})
	s.Schedule(state, 3)
	running, err := service.QueryAsyncTask(ctx, taskservice.WithTaskStatusCond(task.TaskStatus_Running))
	require.NoError(t, err)
	owners := make(map[string]string)
	for _, job := range running {
		owners[job.Metadata.ID] = job.TaskRunner
	}
	require.Equal(t, map[string]string{
		"stats": "full", "usage": "full", "tagged": "full",
		"lineage": "full", "indexes": "full", "ordinary": "lazy",
	}, owners)
}

func TestScheduleCreatedTasksBalancesFilteredBatch(t *testing.T) {
	service := newTestTaskService(t)
	scheduler := NewScheduler("", func() taskservice.TaskService { return service }, hakeeper.Config{})
	store := func(label string, cpu uint64) pb.CNStoreInfo {
		return pb.CNStoreInfo{
			Labels: map[string]metadata.LabelList{
				"group": {Labels: []string{label}},
			},
			Resource: pb.Resource{CPUTotal: cpu, MemTotal: 200},
		}
	}

	require.NoError(t, service.CreateAsyncTask(context.Background(), task.TaskMetadata{ID: "existing"}))
	scheduler.Schedule(pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": store("etl", 2)}}, 0)

	options := task.TaskOptions{
		Labels:   map[string]string{"group": "etl"},
		Resource: &task.Resource{CPU: 2, Memory: 200},
	}
	require.NoError(t, service.CreateBatch(context.Background(), []task.TaskMetadata{
		{ID: "new-1", Options: options},
		{ID: "new-2", Options: options},
		{ID: "new-3", Options: options},
	}))
	scheduler.Schedule(pb.CNState{Stores: map[string]pb.CNStoreInfo{
		"a": store("etl", 2),
		"b": store("etl", 2),
		"c": store("etl", 1),
		"d": store("other", 2),
	}}, 0)

	tasks, err := service.QueryAsyncTask(context.Background(),
		taskservice.WithTaskStatusCond(task.TaskStatus_Running))
	require.NoError(t, err)
	counts := make(map[string]int)
	for _, asyncTask := range tasks {
		counts[asyncTask.TaskRunner]++
	}
	assert.Equal(t, 2, counts["a"])
	assert.Equal(t, 2, counts["b"])
	assert.Zero(t, counts["c"])
	assert.Zero(t, counts["d"])
}

func TestAllocateTaskUpdatesLoadOnlyOnSuccess(t *testing.T) {
	pool := newCNPoolWithCNState(pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}, "b": {}}})
	storeA, ok := pool.getStore("a")
	require.True(t, ok)
	pool.set(storeA, 1)

	service := &recordingAllocateTaskService{err: errors.New("injected allocation failure")}
	allocateTask("", service, task.AsyncTask{Metadata: task.TaskMetadata{ID: "failed"}}, pool)
	assert.Equal(t, []string{"b"}, service.runners)
	assert.Equal(t, uint32(0), pool.getFreq("b"))

	service.err = nil
	allocateTask("", service, task.AsyncTask{Metadata: task.TaskMetadata{ID: "succeeded"}}, pool)
	assert.Equal(t, []string{"b", "b"}, service.runners)
	assert.Equal(t, uint32(1), pool.getFreq("b"))
}

func TestReallocateExpiredTasks(t *testing.T) {
	service := newTestTaskService(t)
	scheduler := NewScheduler("", func() taskservice.TaskService { return service }, hakeeper.Config{})
	cnState := pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}}}
	currentTick := expiredTick - 1

	// Create Task 1
	assert.NoError(t, service.CreateAsyncTask(context.Background(), task.TaskMetadata{ID: "1"}))
	query, err := service.QueryAsyncTask(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, task.TaskStatus_Created, query[0].Status)

	// Schedule Task 1 on "a"
	scheduler.Schedule(cnState, currentTick)

	query, err = service.QueryAsyncTask(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, 1, len(query))
	assert.Equal(t, "a", query[0].TaskRunner)
	assert.Equal(t, task.TaskStatus_Running, query[0].Status)

	// Make CNStore "a" expired
	cnState = pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}}}
	currentTick = expiredTick + 1

	// Re-schedule Task 1
	// Since no other CN available, task 1 remains on CN "a"
	scheduler.Schedule(cnState, currentTick)

	query, err = service.QueryAsyncTask(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, 0, len(query))
}

func TestAllocTasksWithLabels(t *testing.T) {
	service := newTestTaskService(t)
	scheduler := NewScheduler("", func() taskservice.TaskService { return service }, hakeeper.Config{})
	cnState := pb.CNState{Stores: map[string]pb.CNStoreInfo{
		"a": {Labels: map[string]metadata.LabelList{"k1": {Labels: []string{"v1"}}}},
		"b": {Labels: map[string]metadata.LabelList{"k1": {Labels: []string{"v2"}}}},
	}}
	currentTick := expiredTick - 1

	// Create Task 1
	assert.NoError(t, service.CreateAsyncTask(context.Background(), task.TaskMetadata{ID: "1", Options: task.TaskOptions{Labels: map[string]string{"k1": "v1"}}}))
	query, err := service.QueryAsyncTask(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, task.TaskStatus_Created, query[0].Status)

	// Schedule Task 1 on "a"
	scheduler.Schedule(cnState, currentTick)

	query, err = service.QueryAsyncTask(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, 1, len(query))
	assert.Equal(t, "a", query[0].TaskRunner)
	assert.Equal(t, task.TaskStatus_Running, query[0].Status)

	// Make CNStore "a" expired
	cnState = pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}}}
	currentTick = expiredTick + 1

	// Re-schedule Task 1
	// Since no other CN available, task 1 remains on CN "a"
	scheduler.Schedule(cnState, currentTick)

	query, err = service.QueryAsyncTask(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, 0, len(query))
}

func TestAllocTasksWithMemoryOrCPU(t *testing.T) {
	service := newTestTaskService(t)
	scheduler := NewScheduler("", func() taskservice.TaskService { return service }, hakeeper.Config{})
	cnState := pb.CNState{Stores: map[string]pb.CNStoreInfo{
		"a": {Resource: pb.Resource{CPUTotal: 1, MemTotal: 200}},
		"b": {Resource: pb.Resource{CPUTotal: 1, MemTotal: 100}},
	}}
	currentTick := expiredTick - 1

	// Create Task 1
	assert.NoError(t, service.CreateAsyncTask(context.Background(), task.TaskMetadata{ID: "1",
		Options: task.TaskOptions{Resource: &task.Resource{CPU: 1, Memory: 150}}}))
	query, err := service.QueryAsyncTask(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, task.TaskStatus_Created, query[0].Status)

	// Schedule Task 1 on "a"
	scheduler.Schedule(cnState, currentTick)

	query, err = service.QueryAsyncTask(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, 1, len(query))
	assert.Equal(t, "a", query[0].TaskRunner)
	assert.Equal(t, task.TaskStatus_Running, query[0].Status)

	// Make CNStore "a" expired
	cnState = pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}}}
	currentTick = expiredTick + 1

	// Re-schedule Task 1
	// Since no other CN available, task 1 remains on CN "a"
	scheduler.Schedule(cnState, currentTick)

	query, err = service.QueryAsyncTask(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, 0, len(query))
}

func newTestTaskService(t *testing.T) taskservice.TaskService {
	t.Helper()
	service := taskservice.NewTaskService(runtime.DefaultRuntime(), taskservice.NewMemTaskStorage())
	t.Cleanup(func() {
		assert.NoError(t, service.Close())
	})
	return service
}

func TestNilGetter(t *testing.T) {
	s := NewScheduler("", func() taskservice.TaskService { return nil }, hakeeper.Config{})
	s.(*scheduler).completeTasks(nil)
}
