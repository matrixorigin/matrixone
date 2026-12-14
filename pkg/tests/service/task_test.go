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

package service

import (
	"context"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// System tasks share the same table. Observe only the task this test created.
func createAndWaitForAssignment(t *testing.T, ctx context.Context, ts taskservice.TaskService, id string) task.AsyncTask {
	t.Helper()
	require.NoError(t, ts.CreateAsyncTask(ctx, task.TaskMetadata{ID: id, Executor: task.TaskCode_TestOnly}))
	for {
		tasks, err := ts.QueryAsyncTask(ctx, taskservice.WithTaskMetadataId(taskservice.EQ, id))
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		if tasks[0].Status == task.TaskStatus_Running {
			require.NotEmpty(t, tasks[0].TaskRunner)
			return tasks[0]
		}
		select {
		case <-ctx.Done():
			t.Fatalf("task %s was not assigned", id)
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func TestTaskServiceCanCreate(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	// initialize cluster
	c, err := NewCluster(ctx, t, DefaultOptions().
		WithCNServiceNum(1).
		WithCNShardNum(1).
		WithTNServiceNum(1).
		WithTNShardNum(1).
		WithLogServiceNum(3).
		WithLogShardNum(1))
	require.NoError(t, err)

	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())

	t.Log("cluster log svcs length:", len(c.(*testCluster).log.svcs))

	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()
	c.WaitCNStoreTaskServiceCreatedIndexed(ctx, 0)
	c.WaitTNStoreTaskServiceCreatedIndexed(ctx, 0)
	c.WaitLogStoreTaskServiceCreatedIndexed(ctx, 0)
	c.WaitLogStoreTaskServiceCreatedIndexed(ctx, 1)
	c.WaitLogStoreTaskServiceCreatedIndexed(ctx, 2)
}

func TestTaskSchedulerCanAllocateTask(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	opt := DefaultOptions()
	// initialize cluster
	c, err := NewCluster(ctx, t, opt)
	require.NoError(t, err)

	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())

	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()

	c.WaitCNStoreTaskServiceCreatedIndexed(ctx, 0)
	indexed, err := c.GetCNServiceIndexed(0)
	require.NoError(t, err)
	taskService, ok := indexed.GetTaskService()
	require.True(t, ok)

	indexed.GetTaskRunner().RegisterExecutor(task.TaskCode_TestOnly, func(ctx context.Context, _ task.Task) error {
		<-ctx.Done()
		return ctx.Err()
	})
	assigned := createAndWaitForAssignment(t, ctx, taskService, "allocation")
	require.Equal(t, indexed.ID(), assigned.TaskRunner)
}

func TestTaskSchedulerAfterCNShutdown(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
	}

	c, err := NewCluster(t.Context(), t, DefaultOptions().WithCNServiceNum(2))
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close()) }()
	require.NoError(t, c.Start())

	ctx, cancel := context.WithTimeout(t.Context(), defaultTestTimeout)
	defer cancel()
	// Allocation marks the row Running before the runner fetches it.
	// Observe the executor itself and tie its exit to the same invocation.
	type execution struct {
		id     uint64
		runner string
		done   chan error
	}
	started := make(chan execution, 2)
	var peers [2]CNService
	for i := range peers {
		c.WaitCNStoreTaskServiceCreatedIndexed(ctx, i)
		peers[i], err = c.GetCNServiceIndexed(i)
		require.NoError(t, err)
		runner := peers[i].ID()
		peers[i].GetTaskRunner().RegisterExecutor(task.TaskCode_TestOnly, func(runCtx context.Context, job task.Task) error {
			run := execution{job.GetID(), runner, make(chan error, 1)}
			select {
			case started <- run:
			case <-runCtx.Done():
				return runCtx.Err()
			}
			<-runCtx.Done()
			run.done <- runCtx.Err()
			return runCtx.Err()
		})
	}

	createAndWait := func(ts taskservice.TaskService, id string) execution {
		t.Helper()
		assigned := createAndWaitForAssignment(t, ctx, ts, id)
		var run execution
		select {
		case run = <-started:
		case <-ctx.Done():
			t.Fatalf("executor did not start for task %d on %s", assigned.ID, assigned.TaskRunner)
		}
		require.Equal(t, assigned.ID, run.id)
		require.Equal(t, assigned.TaskRunner, run.runner)
		select {
		case err := <-run.done:
			t.Fatalf("task %d exited before shutdown: %v", run.id, err)
		default:
		}
		return run
	}

	ts, ok := peers[0].GetTaskService()
	require.True(t, ok)
	first := createAndWait(ts, "before-shutdown")
	survivor := peers[0]
	if first.runner == peers[0].ID() {
		survivor = peers[1]
	} else {
		require.Equal(t, peers[1].ID(), first.runner)
	}
	require.NoError(t, c.CloseCNService(first.runner))
	select {
	case err := <-first.done:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatalf("executor for task %d did not exit on CN shutdown", first.id)
	}
	ts, ok = survivor.GetTaskService()
	require.True(t, ok)

	// The survivor may still use the stopped CN as its SQL endpoint.
	// Failed reads trigger asynchronous refresh. Only a successful empty
	// result proves HAKeeper has completed and truncated this exact task.
	for {
		tasks, err := ts.QueryAsyncTask(ctx, taskservice.WithTaskIDCond(taskservice.EQ, first.id))
		if err == nil {
			if len(tasks) == 0 {
				break
			}
			require.Equal(t, first.runner, tasks[0].TaskRunner)
		}
		select {
		case <-ctx.Done():
			require.NoError(t, err, "querying expired task %d", first.id)
			t.Fatalf("task %d did not expire", first.id)
		case <-time.After(time.Second):
		}
	}
	next := createAndWait(ts, "after-shutdown")
	require.Equal(t, survivor.ID(), next.runner)
}

func TestTaskRunner(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	ch := make(chan uint64)
	taskExecutor := func(ctx context.Context, job task.Task) error {
		select {
		case ch <- job.GetID():
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	cnSvcNum := 1
	opt := DefaultOptions().
		WithCNServiceNum(cnSvcNum)

	// initialize cluster
	c, err := NewCluster(ctx, t, opt.WithLogLevel(zap.DebugLevel))
	require.NoError(t, err)

	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())

	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()

	c.WaitCNStoreTaskServiceCreatedIndexed(ctx, 0)
	indexed, err := c.GetCNServiceIndexed(0)
	require.NoError(t, err)

	indexed.GetTaskRunner().RegisterExecutor(task.TaskCode_TestOnly, taskExecutor)

	taskService, ok := indexed.GetTaskService()
	require.True(t, ok)

	assigned := createAndWaitForAssignment(t, ctx, taskService, "runner")
	select {
	case <-ctx.Done():
		t.Fatalf("executor did not start for task %d", assigned.ID)
	case id := <-ch:
		require.Equal(t, assigned.ID, id)
	}
}

func TestCronTask(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	opt := DefaultOptions()
	// initialize cluster
	c, err := NewCluster(ctx, t, opt.WithLogLevel(zap.DebugLevel))
	require.NoError(t, err)

	ch := make(chan int)
	taskExecutor := func(ctx context.Context, task task.Task) error {
		t.Logf("task %d is running", task.GetID())
		select {
		case ch <- int(task.GetID()):
		case <-ctx.Done():
			return nil
		}
		return nil
	}

	// close the cluster
	defer func(c Cluster) {
		require.NoError(t, c.Close())
	}(c)
	// start the cluster
	require.NoError(t, c.Start())

	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()

	c.WaitCNStoreTaskServiceCreatedIndexed(ctx, 0)
	indexed, err := c.GetCNServiceIndexed(0)
	require.NoError(t, err)

	indexed.GetTaskRunner().RegisterExecutor(task.TaskCode_TestOnly, taskExecutor)

	taskService, ok := indexed.GetTaskService()
	require.True(t, ok)

	require.NoError(t, taskService.CreateCronTask(context.TODO(),
		task.TaskMetadata{
			ID:       "a",
			Executor: task.TaskCode_TestOnly,
		},
		"*/1 * * * * *", // every 1 second
	))

	waitChannelFull(t, ctx, ch, 3)
}

func waitChannelFull(t *testing.T, ctx context.Context, ch chan int, expected int) {
	i := 0
	received := make([]int, 0, expected)
	for {
		select {
		case <-ctx.Done():
			assert.FailNow(t, "cron task not repeated enough")
		case c := <-ch:
			received = append(received, c)
			if len(received) == expected {
				t.Logf("received %d numbers", expected)
				return
			}
		default:
			t.Logf("iteration: %d", i)
			time.Sleep(time.Second)
			i++
		}
	}
}
