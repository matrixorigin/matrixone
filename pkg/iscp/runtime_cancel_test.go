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

package iscp

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/stretchr/testify/require"
)

func newRuntimeTestExecutor() *ISCPTaskExecutor {
	return &ISCPTaskExecutor{
		fencedJobs:       make(map[JobRuntimeKey]JobFence),
		runningConsumers: make(map[JobRuntimeKey]map[uint64]*RunningJobConsumer),
		option:           fillDefaultOption(nil),
		ctx:              context.Background(),
		tables:           newISCPTableTree(),
	}
}

func TestGetExecutorRuntimeRequiresExactCN(t *testing.T) {
	exec := newRuntimeTestExecutor()
	RegisterExecutorRuntime("runner-cn", exec)
	defer UnregisterExecutorRuntime("runner-cn", exec)

	found, ok := GetExecutorRuntime("ddl-cn")
	require.False(t, ok)
	require.Nil(t, found)

	found, ok = GetExecutorRuntime("runner-cn")
	require.True(t, ok)
	require.Same(t, exec, found)
}

func TestCancelAndDrainJobConsumerFencesAndWaitsForRunningConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec := newRuntimeTestExecutor()
		key := NewJobRuntimeKey(1, 2, "index_idx01", 7)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		consumerCtx, consumerCancel := context.WithCancel(context.Background())
		retrieverCanceled := make(chan error, 1)

		h, ok := exec.RegisterRunningConsumer(key, 7, 11, consumerCancel, func(err error) {
			retrieverCanceled <- err
		})
		require.True(t, ok)

		cancelObserved := make(chan struct{})
		release := make(chan struct{})
		exited := make(chan struct{})
		drainDone := make(chan error, 1)
		releaseConsumer := sync.OnceFunc(func() { close(release) })
		received := false
		defer func() {
			releaseConsumer()
			consumerCancel()
			cancel()
			<-exited
			if !received {
				<-drainDone
			}
		}()

		go func() {
			defer close(exited)
			<-consumerCtx.Done()
			close(cancelObserved)
			<-release
			exec.UnregisterRunningConsumer(h)
		}()
		go func() {
			drainDone <- exec.CancelAndDrainJobConsumer(
				ctx, key.AccountID, key.TableID, key.JobName, key.JobID)
		}()

		select {
		case <-cancelObserved:
		case <-ctx.Done():
			t.Fatal("consumer cancellation was not observed")
		}

		synctest.Wait()
		var err error
		select {
		case err = <-drainDone:
			received = true
			t.Error("drain returned before consumer unregister")
		default:
		}

		releaseConsumer()
		if !received {
			select {
			case err = <-drainDone:
				received = true
			case <-ctx.Done():
				t.Fatal("drain did not finish after release")
			}
		}
		select {
		case <-exited:
		case <-ctx.Done():
			t.Fatal("consumer did not exit")
		}

		require.NoError(t, err)
		require.True(t, exec.IsJobFenced(key))
		select {
		case cancelErr := <-retrieverCanceled:
			require.ErrorContains(t, cancelErr, "iscp job consumer canceled")
		default:
			t.Fatal("retriever cancellation was not observed")
		}
	})
}

func TestRegisterRunningConsumerRejectsFencedJob(t *testing.T) {
	exec := newRuntimeTestExecutor()
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)

	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), key.AccountID, key.TableID, key.JobName, key.JobID))
	_, ok := exec.RegisterRunningConsumer(key, 1, 1, func() {}, nil)

	require.False(t, ok)
}

func TestCNJobFenceSurvivesExecutorGenerationReplacement(t *testing.T) {
	const runnerCN = "generation-runner-cn"
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	first := newRuntimeTestExecutor()
	first.cnUUID = runnerCN
	second := newRuntimeTestExecutor()
	second.cnUUID = runnerCN
	RegisterExecutorRuntime(runnerCN, first)

	require.NoError(t, first.CancelAndDrainJobConsumer(
		context.Background(),
		key.AccountID,
		key.TableID,
		key.JobName,
		key.JobID,
	))
	UnregisterExecutorRuntime(runnerCN, first)
	RegisterExecutorRuntime(runnerCN, second)
	defer func() {
		second.RemoveJobFence(key)
		UnregisterExecutorRuntime(runnerCN, second)
	}()
	_, ok := second.RegisterRunningConsumer(key, key.JobID, 1, func() {}, nil)
	require.False(t, ok, "replacement generation must inherit the CN fence")

	second.RemoveJobFence(key)
	handle, ok := second.RegisterRunningConsumer(key, key.JobID, 2, func() {}, nil)
	require.True(t, ok)
	second.UnregisterRunningConsumer(handle)
}

func TestCNJobFenceDoesNotCrossRunnerBoundary(t *testing.T) {
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	first := newRuntimeTestExecutor()
	first.cnUUID = "runner-a"
	second := newRuntimeTestExecutor()
	second.cnUUID = "runner-b"
	RegisterExecutorRuntime(first.cnUUID, first)
	RegisterExecutorRuntime(second.cnUUID, second)
	defer func() {
		first.RemoveJobFence(key)
		UnregisterExecutorRuntime(first.cnUUID, first)
		UnregisterExecutorRuntime(second.cnUUID, second)
	}()

	require.NoError(t, first.CancelAndDrainJobConsumer(
		context.Background(),
		key.AccountID,
		key.TableID,
		key.JobName,
		key.JobID,
	))
	handle, ok := second.RegisterRunningConsumer(key, key.JobID, 1, func() {}, nil)
	require.True(t, ok)
	second.UnregisterRunningConsumer(handle)
}

func TestRenewJobFenceCannotResurrectRemovedCNFence(t *testing.T) {
	const runnerCN = "late-renew-runner-cn"
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	first := newRuntimeTestExecutor()
	first.cnUUID = runnerCN
	second := newRuntimeTestExecutor()
	second.cnUUID = runnerCN
	RegisterExecutorRuntime(runnerCN, first)
	defer func() {
		first.RemoveJobFence(key)
		second.RemoveJobFence(key)
		UnregisterExecutorRuntime(runnerCN, first)
		UnregisterExecutorRuntime(runnerCN, second)
	}()

	require.NoError(t, first.CancelAndDrainJobConsumer(
		context.Background(),
		key.AccountID,
		key.TableID,
		key.JobName,
		key.JobID,
	))
	UnregisterExecutorRuntime(runnerCN, first)
	RegisterExecutorRuntime(runnerCN, second)
	RemoveCNJobFence(runnerCN, key)

	// A stale executor pointer may retain its old local copy after generation
	// replacement. Once the CN fence is removed, that old generation must not
	// use the retained copy to recreate state in the current generation.
	require.True(t, first.IsJobFenced(key))
	require.False(t, second.IsJobFenced(key))
	require.False(t, first.RenewJobFence(key, time.Minute))
	require.False(t, RenewCNJobFence(runnerCN, key, time.Minute))

	UnregisterExecutorRuntime(runnerCN, second)
	RegisterExecutorRuntime(runnerCN, first)
	require.False(t, first.IsJobFenced(key),
		"republishing an old executor must reconcile its local map with the removed CN fence")
}

func TestExpiredJobFenceIsClearedWhenChecked(t *testing.T) {
	exec := newRuntimeTestExecutor()
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	exec.fencedJobs[key] = JobFence{ExpireAt: time.Now().Add(-time.Second)}

	require.False(t, exec.IsJobFenced(key))

	exec.runtimeMu.Lock()
	_, exists := exec.fencedJobs[key]
	exec.runtimeMu.Unlock()
	require.False(t, exists)

	_, ok := exec.RegisterRunningConsumer(key, 1, 1, func() {}, nil)
	require.True(t, ok)
}

func TestRollbackFenceTTLCanBeInjected(t *testing.T) {
	require.True(t, fault.Enable())
	defer fault.Disable()
	require.NoError(t, fault.AddFaultPoint(context.Background(), objectio.FJ_ISCPCancelRollbackFenceTTL, ":::", "echo", 2, "", false))
	defer func() {
		_, _ = fault.RemoveFaultPoint(context.Background(), objectio.FJ_ISCPCancelRollbackFenceTTL)
	}()

	exec := newRuntimeTestExecutor()
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), key.AccountID, key.TableID, key.JobName, key.JobID))

	exec.runtimeMu.Lock()
	fence := exec.fencedJobs[key]
	exec.runtimeMu.Unlock()
	require.WithinDuration(t, time.Now().Add(2*time.Second), fence.ExpireAt, 500*time.Millisecond)
}

func TestCancelAndDrainJobConsumerOnlyCancelsMatchingJob(t *testing.T) {
	exec := newRuntimeTestExecutor()
	key1 := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	key2 := NewJobRuntimeKey(1, 2, "index_idx02", 2)
	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	h1, ok := exec.RegisterRunningConsumer(key1, 1, 1, cancel1, nil)
	require.True(t, ok)
	_, ok = exec.RegisterRunningConsumer(key2, 2, 1, cancel2, nil)
	require.True(t, ok)
	go func() {
		<-ctx1.Done()
		exec.UnregisterRunningConsumer(h1)
	}()

	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), key1.AccountID, key1.TableID, key1.JobName, key1.JobID))

	select {
	case <-ctx2.Done():
		t.Fatal("non-matching job was canceled")
	default:
	}
	exec.runtimeMu.Lock()
	_, stillRunning := exec.runningConsumers[key2.consumerGroupKey()][uint64(2)]
	exec.runtimeMu.Unlock()
	require.True(t, stillRunning)
}

func TestFilterFencedIterationRemovesOnlyFencedJobs(t *testing.T) {
	exec := newRuntimeTestExecutor()
	iter := NewIterationContext(
		1,
		2,
		[]string{"index_idx01", "index_idx02"},
		[]uint64{10, 20},
		[]uint64{100, 200},
		types.BuildTS(1, 0),
		types.BuildTS(2, 0),
	)
	iter.stages = []int8{JobStage_Init, JobStage_Running}
	iter.indexJob = true
	iter.budget = iterationRowBudget{target: 123, jobType: TriggerType_Default, captured: true}
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), 1, 2, "index_idx01", 10))

	filtered := exec.filterFencedIteration(iter)

	require.NotNil(t, filtered)
	require.Equal(t, []string{"index_idx02"}, filtered.jobNames)
	require.Equal(t, []uint64{20}, filtered.jobIDs)
	require.Equal(t, []uint64{200}, filtered.lsn)
	require.Equal(t, []int8{JobStage_Running}, filtered.stages)
	require.True(t, filtered.indexJob)
	require.Equal(t, iter.budget, filtered.budget)
	require.True(t, filtered.fromTS.EQ(&iter.fromTS))
	require.True(t, filtered.toTS.EQ(&iter.toTS))
}

func TestFilterFencedIterationDropsAllJobs(t *testing.T) {
	exec := newRuntimeTestExecutor()
	iter := NewIterationContext(
		1,
		2,
		[]string{"index_idx01"},
		[]uint64{10},
		[]uint64{100},
		types.BuildTS(1, 0),
		types.BuildTS(2, 0),
	)
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), 1, 2, "index_idx01", 10))

	require.Nil(t, exec.filterFencedIteration(iter))
}

func TestTableEntryGetCandidateSkipsFencedJob(t *testing.T) {
	exec := newRuntimeTestExecutor()
	table := NewTableEntry(exec, 1, 10, 2, "db", "tbl")
	spec := &JobSpec{TriggerSpec: TriggerSpec{JobType: TriggerType_Default}}
	table.jobs[JobKey{JobName: "index_idx01", JobID: 1}] = NewJobEntry(table, "index_idx01", spec, 1, types.BuildTS(1, 0), ISCPJobState_Completed, 0)
	table.jobs[JobKey{JobName: "index_idx02", JobID: 2}] = NewJobEntry(table, "index_idx02", spec, 2, types.BuildTS(1, 0), ISCPJobState_Completed, 0)
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), 1, 2, "index_idx01", 1))

	iters, _ := table.getCandidate()

	require.Len(t, iters, 1)
	require.Equal(t, []string{"index_idx02"}, iters[0].jobNames)
}

func TestTableEntryGetCandidateDoesNotSkipRecreatedSameNameJob(t *testing.T) {
	exec := newRuntimeTestExecutor()
	table := NewTableEntry(exec, 1, 10, 2, "db", "tbl")
	spec := &JobSpec{TriggerSpec: TriggerSpec{JobType: TriggerType_Default}}
	table.jobs[JobKey{JobName: "index_idx01", JobID: 1}] = NewJobEntry(table, "index_idx01", spec, 1, types.BuildTS(1, 0), ISCPJobState_Completed, 0)
	table.jobs[JobKey{JobName: "index_idx01", JobID: 2}] = NewJobEntry(table, "index_idx01", spec, 2, types.BuildTS(1, 0), ISCPJobState_Completed, 0)
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), 1, 2, "index_idx01", 1))

	iters, _ := table.getCandidate()

	require.Len(t, iters, 1)
	require.Equal(t, []uint64{2}, iters[0].jobIDs)
}

func TestTableEntryGetCandidateClearsExpiredRollbackFence(t *testing.T) {
	exec := newRuntimeTestExecutor()
	table := NewTableEntry(exec, 1, 10, 2, "db", "tbl")
	spec := &JobSpec{TriggerSpec: TriggerSpec{JobType: TriggerType_Default}}
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	table.jobs[JobKey{JobName: key.JobName, JobID: key.JobID}] = NewJobEntry(table, key.JobName, spec, key.JobID, types.BuildTS(1, 0), ISCPJobState_Completed, 0)
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), key.AccountID, key.TableID, key.JobName, key.JobID))
	exec.runtimeMu.Lock()
	exec.fencedJobs[key] = JobFence{ExpireAt: time.Now().Add(-time.Second)}
	exec.runtimeMu.Unlock()

	iters, _ := table.getCandidate()

	require.Len(t, iters, 1)
	require.Equal(t, []string{key.JobName}, iters[0].jobNames)
	require.False(t, exec.IsJobFenced(key))
}

func TestRemoveTableJobFencesOnlyClearsMatchingTable(t *testing.T) {
	exec := newRuntimeTestExecutor()
	key1 := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	key2 := NewJobRuntimeKey(1, 2, "index_idx01", 2)
	keyOtherTable := NewJobRuntimeKey(1, 3, "index_idx01", 1)
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), key1.AccountID, key1.TableID, key1.JobName, key1.JobID))
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), key2.AccountID, key2.TableID, key2.JobName, key2.JobID))
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), keyOtherTable.AccountID, keyOtherTable.TableID, keyOtherTable.JobName, keyOtherTable.JobID))

	exec.RemoveTableJobFences(1, 2)

	require.False(t, exec.IsJobFenced(key1))
	require.False(t, exec.IsJobFenced(key2))
	require.True(t, exec.IsJobFenced(keyOtherTable))
}

func TestAddOrUpdateJobDropAtClearsGenerationFence(t *testing.T) {
	exec := newRuntimeTestExecutor()
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	table := NewTableEntry(exec, key.AccountID, 1, key.TableID, "db", "tbl")
	exec.setTable(table)
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), key.AccountID, key.TableID, key.JobName, key.JobID))
	require.True(t, exec.IsJobFenced(key))

	err := exec.addOrUpdateJob(
		key.AccountID,
		key.TableID,
		key.JobName,
		key.JobID,
		ISCPJobState_Completed,
		types.BuildTS(1, 0).ToString(),
		mustEncodeRuntimeJobSpec(t),
		encodeJSONRows(t, []string{mustMarshalJobStatus(t, 1, JobStage_Running)})[0],
		types.Timestamp(time.Now().UnixNano()),
		false,
	)

	require.NoError(t, err)
	require.False(t, exec.IsJobFenced(key))
	iters, _ := table.getCandidate()
	require.Empty(t, iters)
}

func TestAddOrUpdateJobNormalizesZeroTimestampDropAt(t *testing.T) {
	exec := newRuntimeTestExecutor()
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	table := NewTableEntry(exec, key.AccountID, 1, key.TableID, "db", "tbl")
	exec.setTable(table)

	err := exec.addOrUpdateJob(
		key.AccountID,
		key.TableID,
		key.JobName,
		key.JobID,
		ISCPJobState_Completed,
		types.BuildTS(1, 0).ToString(),
		mustEncodeRuntimeJobSpec(t),
		encodeJSONRows(t, []string{mustMarshalJobStatus(t, 1, JobStage_Running)})[0],
		types.ZeroTimestamp,
		false,
	)

	require.NoError(t, err)
	job := table.jobs[JobKey{JobName: key.JobName, JobID: key.JobID}]
	require.NotNil(t, job)
	require.Equal(t, types.TimestampMinValue, job.dropAt)
	iters, _ := table.getCandidate()
	require.Empty(t, iters)
	require.True(t, table.gcInMemoryJob(0))
}

func TestAddOrUpdateJobPreservesExistingDropAtSemantics(t *testing.T) {
	for _, tc := range []struct {
		name   string
		dropAt types.Timestamp
	}{
		{name: "null sentinel stays active", dropAt: 0},
		{name: "normal drop time is preserved", dropAt: types.TimestampMinValue + types.Timestamp(types.MicroSecsPerSec)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := newRuntimeTestExecutor()
			key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
			table := NewTableEntry(exec, key.AccountID, 1, key.TableID, "db", "tbl")
			exec.setTable(table)

			err := exec.addOrUpdateJob(
				key.AccountID,
				key.TableID,
				key.JobName,
				key.JobID,
				ISCPJobState_Completed,
				types.BuildTS(1, 0).ToString(),
				mustEncodeRuntimeJobSpec(t),
				encodeJSONRows(t, []string{mustMarshalJobStatus(t, 1, JobStage_Running)})[0],
				tc.dropAt,
				false,
			)

			require.NoError(t, err)
			job := table.jobs[JobKey{JobName: key.JobName, JobID: key.JobID}]
			require.NotNil(t, job)
			require.Equal(t, tc.dropAt, job.dropAt)
		})
	}
}

func TestAddOrUpdateJobDropAtPreservesFenceOnParseFailure(t *testing.T) {
	exec := newRuntimeTestExecutor()
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	table := NewTableEntry(exec, key.AccountID, 1, key.TableID, "db", "tbl")
	spec := &JobSpec{TriggerSpec: TriggerSpec{JobType: TriggerType_Default}}
	table.jobs[JobKey{JobName: key.JobName, JobID: key.JobID}] = NewJobEntry(table, key.JobName, spec, key.JobID, types.BuildTS(1, 0), ISCPJobState_Completed, 0)
	exec.setTable(table)
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), key.AccountID, key.TableID, key.JobName, key.JobID))

	err := exec.addOrUpdateJob(
		key.AccountID,
		key.TableID,
		key.JobName,
		key.JobID,
		ISCPJobState_Completed,
		types.BuildTS(1, 0).ToString(),
		[]byte("bad-json"),
		encodeJSONRows(t, []string{mustMarshalJobStatus(t, 1, JobStage_Running)})[0],
		types.Timestamp(time.Now().UnixNano()),
		false,
	)

	require.NoError(t, err, "malformed jobs are isolated rather than aborting replay")
	require.True(t, exec.IsJobFenced(key))
	iters, _ := table.getCandidate()
	require.Empty(t, iters)
}

func TestAddOrUpdateJobDropAtClearsGenerationFenceWhenTableIsAbsent(t *testing.T) {
	exec := newRuntimeTestExecutor()
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	require.NoError(t, exec.CancelAndDrainJobConsumer(context.Background(), key.AccountID, key.TableID, key.JobName, key.JobID))
	require.True(t, exec.IsJobFenced(key))

	err := exec.addOrUpdateJob(
		key.AccountID,
		key.TableID,
		key.JobName,
		key.JobID,
		ISCPJobState_Completed,
		types.BuildTS(1, 0).ToString(),
		mustEncodeRuntimeJobSpec(t),
		encodeJSONRows(t, []string{mustMarshalJobStatus(t, 1, JobStage_Running)})[0],
		types.Timestamp(time.Now().UnixNano()),
		false,
	)

	require.NoError(t, err)
	require.False(t, exec.IsJobFenced(key))
}

func TestCancelAndDrainJobConsumerHonorsCallerContext(t *testing.T) {
	exec := newRuntimeTestExecutor()
	key := NewJobRuntimeKey(1, 2, "index_idx01", 1)
	consumerCancelCalled := make(chan struct{})
	_, ok := exec.RegisterRunningConsumer(key, 1, 1, func() { close(consumerCancelCalled) }, nil)
	require.True(t, ok)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := exec.CancelAndDrainJobConsumer(ctx, key.AccountID, key.TableID, key.JobName, key.JobID)

	require.True(t, errors.Is(err, context.Canceled))
	<-consumerCancelCalled
}

func mustEncodeRuntimeJobSpec(t *testing.T) []byte {
	t.Helper()
	spec, err := MarshalJobSpec(&JobSpec{
		ConsumerInfo: ConsumerInfo{
			SrcTable:  TableInfo{DBID: 1, TableID: 2, DBName: "db", TableName: "tbl"},
			IndexName: "idx01",
		},
	})
	require.NoError(t, err)
	return encodeJSONRows(t, []string{spec})[0]
}

func TestCNJobFenceDrainsPublishedReplacementBeforeReturning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const cn = "drain-published-replacement"
		key := NewJobRuntimeKey(1, 2, "index_replaced", 7)
		old, current, next := newRuntimeTestExecutor(), newRuntimeTestExecutor(), newRuntimeTestExecutor()
		old.cnUUID, current.cnUUID, next.cnUUID = cn, cn, cn
		defer func() {
			RemoveCNJobFence(cn, key)
			UnregisterExecutorRuntime(cn, current)
			UnregisterExecutorRuntime(cn, next)
		}()
		RegisterExecutorRuntime(cn, old)
		RegisterExecutorRuntime(cn, current)
		UnregisterExecutorRuntime(cn, old)
		consumer, cancel := context.WithCancel(t.Context())
		defer cancel()
		h, ok := current.RegisterRunningConsumer(key, key.JobID, 1, cancel, nil)
		require.True(t, ok)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		done := make(chan error, 1)
		go func() {
			done <- old.CancelAndDrainJobConsumer(ctx, key.AccountID, key.TableID, key.JobName, key.JobID)
		}()
		synctest.Wait()
		require.ErrorIs(t, consumer.Err(), context.Canceled)
		select {
		case <-done:
			t.Fatal("drain returned before the replacement consumer exited")
		default:
		}
		// Registration must be able to proceed while the drain waits, and a
		// later generation must inherit the fence before admitting consumers.
		RegisterExecutorRuntime(cn, next)
		_, ok = next.RegisterRunningConsumer(key, key.JobID, 2, func() {}, nil)
		require.False(t, ok)
		current.UnregisterRunningConsumer(h)
		require.NoError(t, <-done)
		old.RemoveJobFence(key)
		require.False(t, next.IsJobFenced(key))
		require.False(t, old.RenewJobFence(key, time.Minute))
	})
}
