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

func waitTaskScheduled(t *testing.T, ctx context.Context, taskService taskservice.TaskService) string {
	i := 0
	for {
		select {
		case <-ctx.Done():
			assert.FailNow(t, "task not allocated")
		default:
			t.Logf("iteration: %d", i)
			tasks, err := taskService.QueryAsyncTask(context.TODO(),
				taskservice.WithTaskIDDesc())
			require.NoError(t, err)

			if len(tasks) != 0 && tasks[0].TaskRunner != "" {
				t.Logf("task %d allocated on %s", tasks[0].ID, tasks[0].TaskRunner)
				t.Logf("num task: %d", len(tasks))
				return tasks[0].TaskRunner
			}
			time.Sleep(300 * time.Millisecond)
			i++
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

	i := 0
	for {
		select {
		case <-ctx.Done():
			require.FailNow(t, "failed to query tasks")
		default:
		}
		t.Logf("iter %d", i)
		tasks, err := taskService.QueryAsyncTask(ctx)
		require.NoError(t, err)
		if len(tasks) == 0 {
			time.Sleep(time.Second)
			i++
			continue
		}
		require.Equal(t, 1, len(tasks))
		t.Logf("task status: %s", tasks[0].Status)
		break
	}

	waitTaskScheduled(t, ctx, taskService)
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
	// Keep tasks running until their runner stops. Cleanup must also work
	// when a CN closes before its executor has started.
	hold := func(ctx context.Context, _ task.Task) error {
		<-ctx.Done()
		return ctx.Err()
	}
	var peers [2]CNService
	for i := range peers {
		c.WaitCNStoreTaskServiceCreatedIndexed(ctx, i)
		peers[i], err = c.GetCNServiceIndexed(i)
		require.NoError(t, err)
		peers[i].GetTaskRunner().RegisterExecutor(task.TaskCode_TestOnly, hold)
	}

	createAndWait := func(ts taskservice.TaskService, id string) task.AsyncTask {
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

	ts, ok := peers[0].GetTaskService()
	require.True(t, ok)
	first := createAndWait(ts, "before-shutdown")
	survivor := peers[0]
	if first.TaskRunner == peers[0].ID() {
		survivor = peers[1]
	} else {
		require.Equal(t, peers[1].ID(), first.TaskRunner)
	}
	require.NoError(t, c.CloseCNService(first.TaskRunner))
	ts, ok = survivor.GetTaskService()
	require.True(t, ok)

	// HAKeeper completes and truncates expired tasks. A different running
	// task (for example a system task) cannot prove that this one expired.
	for {
		tasks, err := ts.QueryAsyncTask(ctx, taskservice.WithTaskIDCond(taskservice.EQ, first.ID))
		require.NoError(t, err)
		if len(tasks) == 0 {
			break
		}
		require.Equal(t, first.TaskRunner, tasks[0].TaskRunner)
		select {
		case <-ctx.Done():
			t.Fatalf("task %d did not expire", first.ID)
		case <-time.After(time.Second):
		}
	}
	next := createAndWait(ts, "after-shutdown")
	require.Equal(t, survivor.ID(), next.TaskRunner)
}

func TestTaskRunner(t *testing.T) {
	defer leaktest.AfterTest(t)()
	if testing.Short() {
		t.Skip("skipping in short mode.")
		return
	}
	ctx := context.Background()

	ch := make(chan int)
	taskExecutor := func(_ context.Context, task task.Task) error {
		t.Logf("task %d is running", task.GetID())
		ch <- int(task.GetID())
		return nil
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

	err = taskService.CreateAsyncTask(context.TODO(), task.TaskMetadata{ID: "a", Executor: task.TaskCode_TestOnly})
	require.NoError(t, err)

	waitTaskScheduled(t, ctx, taskService)

	select {
	case <-ctx.Done():
		assert.FailNow(t, "task not running")
	case i := <-ch:
		t.Logf("task %d is completed", i)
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
