// Copyright 2021 - 2022 Matrix Origin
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

package logservice

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lni/dragonboat/v4"
	"github.com/lni/goutils/leaktest"
	"github.com/lni/vfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/bootstrap"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/checkers/tnservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
)

func TestIDAllocatorDefaultState(t *testing.T) {
	alloc := newIDAllocator()
	assert.Equal(t, uint64(0), alloc.Capacity())
	v, ok := alloc.Next()
	assert.False(t, ok)
	assert.Equal(t, uint64(0), v)
}

func TestNextHAKeeperCheckIntervalUsesFastBootstrapInterval(t *testing.T) {
	s := &store{
		cfg: Config{
			HAKeeperCheckInterval: toml.Duration{Duration: 3 * time.Second},
		},
	}

	require.Equal(t, 3*time.Second, s.nextHAKeeperCheckInterval(nil))
	require.Equal(t, bootstrapHAKeeperCheckInterval, s.nextHAKeeperCheckInterval(&pb.CheckerState{
		State: pb.HAKeeperBootstrapping,
	}))
	require.Equal(t, bootstrapHAKeeperCheckInterval, s.nextHAKeeperCheckInterval(&pb.CheckerState{
		State: pb.HAKeeperBootstrapCommandsReceived,
	}))
	require.Equal(t, 3*time.Second, s.nextHAKeeperCheckInterval(&pb.CheckerState{
		State: pb.HAKeeperRunning,
	}))
	require.Equal(t, 3*time.Second, s.nextHAKeeperCheckInterval(&pb.CheckerState{
		State: pb.HAKeeperCreated,
	}))
}

func TestHAKeeperCheckTickerPreservesPeriodicSchedule(t *testing.T) {
	s := &store{cfg: Config{
		HAKeeperCheckInterval: toml.Duration{Duration: 3 * time.Second},
	}}
	interval := bootstrapHAKeeperCheckInterval
	var resets []time.Duration
	reset := func(next time.Duration) { resets = append(resets, next) }
	// A ticker retains its next scheduled tick while the synchronous checker
	// runs. A reset at check completion would discard that tick and charge the
	// check's execution time again, even when the configured cadence is unchanged.
	for _, tc := range []struct {
		state *pb.CheckerState
		want  []time.Duration
	}{
		{&pb.CheckerState{State: pb.HAKeeperBootstrapping}, nil},
		{&pb.CheckerState{State: pb.HAKeeperBootstrapCommandsReceived}, nil},
		{&pb.CheckerState{State: pb.HAKeeperRunning}, []time.Duration{3 * time.Second}},
		{&pb.CheckerState{State: pb.HAKeeperRunning}, []time.Duration{3 * time.Second}},
		{nil, []time.Duration{3 * time.Second}},
		{&pb.CheckerState{State: pb.HAKeeperBootstrapping}, []time.Duration{3 * time.Second, bootstrapHAKeeperCheckInterval}},
	} {
		interval = s.updateHAKeeperCheckTicker(reset, interval, tc.state)
		require.Equal(t, tc.want, resets)
	}
}

func TestBootstrapCheckWindowUsesConfiguredInterval(t *testing.T) {
	fast := &store{cfg: Config{
		HAKeeperCheckInterval: toml.Duration{Duration: bootstrapHAKeeperCheckInterval},
	}}
	require.Equal(t, checkBootstrapCycles*bootstrapHAKeeperCheckInterval, fast.bootstrapCheckWindow())

	defaultInterval := &store{cfg: Config{
		HAKeeperCheckInterval: toml.Duration{Duration: 3 * time.Second},
	}}
	require.Equal(t, checkBootstrapCycles*3*time.Second, defaultInterval.bootstrapCheckWindow())
}

func TestBootstrapCheckWindowRejectsInvalidInterval(t *testing.T) {
	for _, interval := range []time.Duration{0, -time.Second, time.Duration(1<<63 - 1)} {
		t.Run(interval.String(), func(t *testing.T) {
			s := &store{cfg: Config{
				HAKeeperCheckInterval: toml.Duration{Duration: interval},
			}}
			require.Panics(t, func() { s.bootstrapCheckWindow() })
		})
	}
}

func bootstrapCheckTestState(complete, recoveryPending bool) *pb.CheckerState {
	state := &pb.CheckerState{
		State:                     pb.HAKeeperBootstrapCommandsReceived,
		LogServiceRecoveryPending: recoveryPending,
		ClusterInfo: pb.ClusterInfo{
			LogShards: []metadata.LogShardRecord{{
				ShardID:          1,
				NumberOfReplicas: 1,
			}},
		},
	}
	if complete {
		state.LogState.Shards = map[uint64]pb.LogShardInfo{
			1: {ShardID: 1, Replicas: map[uint64]string{1: "log-1", 2: "log-2"}},
		}
	}
	return state
}

func TestCheckBootstrapDeadlineBoundaries(t *testing.T) {
	start := time.Unix(100, 0)
	deadline := start.Add(checkBootstrapCycles * 3 * time.Second)
	for _, tc := range []struct {
		name        string
		now         time.Time
		state       *pb.CheckerState
		wantCalls   int
		wantSuccess bool
	}{
		{name: "incomplete before deadline", now: deadline.Add(-time.Nanosecond), state: bootstrapCheckTestState(false, false)},
		{name: "incomplete at deadline", now: deadline, state: bootstrapCheckTestState(false, false), wantCalls: 1},
		{name: "incomplete after deadline", now: deadline.Add(time.Nanosecond), state: bootstrapCheckTestState(false, false), wantCalls: 1},
		{name: "complete at deadline", now: deadline, state: bootstrapCheckTestState(true, false), wantCalls: 1, wantSuccess: true},
		{name: "recovery pending after deadline", now: deadline.Add(time.Second), state: bootstrapCheckTestState(true, true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &store{
				cfg:                    Config{HAKeeperCheckInterval: toml.Duration{Duration: 3 * time.Second}},
				bootstrapMgr:           bootstrap.NewBootstrapManager(tc.state.ClusterInfo),
				bootstrapCheckDeadline: deadline,
			}
			var calls []bool
			injected := moerr.NewInternalErrorNoCtx("stop after deadline assertion")
			err := s.checkBootstrapWithSetterAt(tc.now, tc.state, func(success bool) error {
				calls = append(calls, success)
				return injected
			})
			require.Len(t, calls, tc.wantCalls)
			if tc.wantCalls > 0 {
				require.ErrorIs(t, err, injected)
				require.Equal(t, tc.wantSuccess, calls[0])
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCheckBootstrapDeadlineIncludesSlowCheckCost(t *testing.T) {
	start := time.Unix(100, 0)
	deadline := start.Add(checkBootstrapCycles * 3 * time.Second)
	for _, checkCost := range []time.Duration{0, 200 * time.Millisecond} {
		t.Run(checkCost.String(), func(t *testing.T) {
			state := bootstrapCheckTestState(false, false)
			s := &store{
				cfg:                    Config{HAKeeperCheckInterval: toml.Duration{Duration: 3 * time.Second}},
				bootstrapMgr:           bootstrap.NewBootstrapManager(state.ClusterInfo),
				bootstrapCheckDeadline: deadline,
			}
			var calls []bool
			setter := func(success bool) error {
				calls = append(calls, success)
				return moerr.NewInternalErrorNoCtx("stop after deadline assertion")
			}
			// The first check starts before the deadline. Its synchronous cost is
			// then charged to the same absolute deadline instead of extending it.
			if checkCost > 0 {
				s.checkBootstrapWithSetterAt(deadline.Add(-checkCost), state, setter)
				require.Empty(t, calls)
			}
			s.checkBootstrapWithSetterAt(deadline, state, setter)
			require.Equal(t, []bool{false}, calls)
		})
	}
}

func TestCheckBootstrapLeaderTakeoverInitializesDeadlineOnce(t *testing.T) {
	start := time.Unix(100, 0)
	state := bootstrapCheckTestState(false, false)
	s := &store{
		cfg:          Config{HAKeeperCheckInterval: toml.Duration{Duration: 3 * time.Second}},
		bootstrapMgr: bootstrap.NewBootstrapManager(state.ClusterInfo),
	}
	var calls []bool
	setter := func(success bool) error {
		calls = append(calls, success)
		return moerr.NewInternalErrorNoCtx("stop after deadline assertion")
	}
	s.checkBootstrapWithSetterAt(start, state, setter)
	wantDeadline := start.Add(checkBootstrapCycles * 3 * time.Second)
	require.Equal(t, wantDeadline, s.bootstrapCheckDeadline)
	s.checkBootstrapWithSetterAt(start.Add(time.Second), state, setter)
	require.Empty(t, calls)
	require.Equal(t, wantDeadline, s.bootstrapCheckDeadline)
	s.checkBootstrapWithSetterAt(wantDeadline, state, setter)
	require.Equal(t, []bool{false}, calls)
}

func TestIDAllocatorCapacity(t *testing.T) {
	tests := []struct {
		next     uint64
		last     uint64
		capacity uint64
	}{
		{1, 1, 1},
		{2, 1, 0},
		{1, 2, 2},
		{100, 200, 101},
	}

	for _, tt := range tests {
		alloc := idAllocator{nextID: tt.next, lastID: tt.last}
		assert.Equal(t, tt.capacity, alloc.Capacity())
	}
}

func TestIDAllocatorSet(t *testing.T) {
	alloc := idAllocator{nextID: 100, lastID: 200}
	alloc.Set(hakeeper.K8SIDRangeEnd, hakeeper.K8SIDRangeEnd+100)
	assert.Equal(t, hakeeper.K8SIDRangeEnd, alloc.nextID)
	assert.Equal(t, hakeeper.K8SIDRangeEnd+100, alloc.lastID)
}

func TestIDAllocatorDiscardsCachedRangeOnlyDuringRecovery(t *testing.T) {
	alloc := idAllocator{nextID: hakeeper.K8SIDRangeEnd + 10, lastID: hakeeper.K8SIDRangeEnd + 100}
	alloc.discardForRestoreGeneration(0)
	assert.Equal(t, hakeeper.K8SIDRangeEnd+10, alloc.nextID)
	assert.Equal(t, hakeeper.K8SIDRangeEnd+100, alloc.lastID)

	alloc.discardForRestoreGeneration(1)
	assert.Equal(t, uint64(1), alloc.nextID)
	assert.Equal(t, uint64(0), alloc.lastID)
	assert.Zero(t, alloc.Capacity())
	assert.Equal(t, uint64(1), alloc.restoreGenerationSeen)

	alloc.Set(hakeeper.K8SIDRangeEnd+200, hakeeper.K8SIDRangeEnd+300)
	alloc.discardForRestoreGeneration(1)
	assert.Equal(t, hakeeper.K8SIDRangeEnd+200, alloc.nextID)
	alloc.discardForRestoreGeneration(2)
	assert.Zero(t, alloc.Capacity())
	assert.Equal(t, uint64(2), alloc.restoreGenerationSeen)
}

func TestIDAllocatorRejectInvalidSetInput(t *testing.T) {
	alloc := idAllocator{nextID: 100, lastID: 200}
	defer func() {
		if r := recover(); r == nil {
			t.Fatalf("failed to trigger panic")
		}
	}()
	alloc.Set(300, 400)
}

func TestIDAllocatorNext(t *testing.T) {
	tests := []struct {
		next     uint64
		last     uint64
		capacity uint64
	}{
		{1, 1, 1},
		{2, 1, 0},
		{1, 2, 2},
		{100, 200, 101},
	}

	for _, tt := range tests {
		expected := tt.next
		alloc := idAllocator{nextID: tt.next, lastID: tt.last}
		for {
			hasID := alloc.Capacity() != 0
			v, ok := alloc.Next()
			assert.Equal(t, hasID, ok)
			if hasID {
				assert.Equal(t, expected, v)
				expected++
			} else {
				assert.Equal(t, uint64(0), v)
				break
			}
		}
	}
}

func TestHandleBootstrapFailure(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatalf("failed to trigger panic")
		}
	}()
	s := store{}
	s.handleBootstrapFailure()
}

func TestCheckBootstrapRetriesSetBootstrapStateFailure(t *testing.T) {
	s := &store{cfg: Config{
		HAKeeperCheckInterval: toml.Duration{Duration: time.Second},
	}}
	s.startBootstrapCheckBudget()
	state := &pb.CheckerState{
		State: pb.HAKeeperBootstrapCommandsReceived,
		ClusterInfo: pb.ClusterInfo{
			LogShards: []metadata.LogShardRecord{{
				ShardID:          1,
				NumberOfReplicas: 1,
			}},
		},
		LogState: pb.LogState{
			Shards: map[uint64]pb.LogShardInfo{
				1: {
					ShardID:  1,
					Replicas: map[uint64]string{1: "log-1"},
				},
			},
		},
	}

	calls := 0
	deadline := s.bootstrapCheckDeadline
	err := s.checkBootstrapWithSetter(state, func(success bool) error {
		calls++
		require.True(t, success)
		return moerr.NewInternalErrorNoCtx("injected bootstrap state timeout")
	})
	require.Error(t, err)

	require.Equal(t, 1, calls)
	require.Equal(t, deadline, s.bootstrapCheckDeadline)
	err = s.checkBootstrapWithSetter(state, func(success bool) error {
		calls++
		require.True(t, success)
		return moerr.NewInternalErrorNoCtx("injected bootstrap state timeout")
	})
	require.Error(t, err)
	require.Equal(t, 2, calls)
	require.Equal(t, deadline, s.bootstrapCheckDeadline)
}

func TestCheckBootstrapWaitsForReplicatedLogServiceRecovery(t *testing.T) {
	s := &store{cfg: Config{
		HAKeeperCheckInterval: toml.Duration{Duration: time.Second},
	}}
	s.startBootstrapCheckBudget()
	state := &pb.CheckerState{
		State:                     pb.HAKeeperBootstrapCommandsReceived,
		LogServiceRecoveryPending: true,
		ClusterInfo: pb.ClusterInfo{
			LogShards: []metadata.LogShardRecord{{
				ShardID:          1,
				NumberOfReplicas: 1,
			}},
		},
		LogState: pb.LogState{
			Shards: map[uint64]pb.LogShardInfo{
				1: {
					ShardID:  1,
					Replicas: map[uint64]string{1: "log-1"},
				},
			},
		},
	}

	calls := 0
	s.checkBootstrapWithSetter(state, func(bool) error {
		calls++
		return nil
	})
	require.Equal(t, 0, calls)
	require.False(t, s.bootstrapCheckDeadline.IsZero())
}

func runHAKeeperStoreTest(t *testing.T, startLogReplica bool, fn func(*testing.T, *store)) {
	runHAKeeperStoreTestWithWorkers(t, startLogReplica, true, fn)
}

func runManualHAKeeperStoreTest(t *testing.T, startLogReplica bool, fn func(*testing.T, *store)) {
	runHAKeeperStoreTestWithWorkers(t, startLogReplica, false, fn)
}

func runHAKeeperStoreTestWithWorkers(
	t *testing.T,
	startLogReplica bool,
	workers bool,
	fn func(*testing.T, *store),
) {
	defer leaktest.AfterTest(t)()
	var cfg Config
	genCfg := func() Config {
		cfg = getStoreTestConfig()
		cfg.DisableWorkers = !workers
		return cfg
	}
	defer vfs.ReportLeakedFD(cfg.FS, t)
	store, err := getTestStore(genCfg, startLogReplica, nil)
	assert.NoError(t, err)
	defer func() {
		assert.NoError(t, store.close())
	}()
	peers := make(map[uint64]dragonboat.Target)
	peers[1] = store.id()
	assert.NoError(t, store.startHAKeeperReplica(1, peers, false))
	fn(t, store)
}

// Manual bootstrap and task scheduling must share one driver. Tests of the
// scheduling ticker start only that ticker explicitly.
func runManualHakeeperTaskServiceTest(
	t *testing.T,
	cnStoreTimeout time.Duration,
	fn func(*testing.T, *store, taskservice.TaskService),
) {
	t.Helper()
	defer leaktest.AfterTest(t)()
	var cfg Config
	genCfg := func() Config {
		cfg = getStoreTestConfig()
		cfg.DisableWorkers = true
		cfg.HAKeeperConfig.CNStoreTimeout.Duration = cnStoreTimeout
		return cfg
	}
	defer func() { vfs.ReportLeakedFD(cfg.FS, t) }()

	taskService := taskservice.NewTaskService(runtime.DefaultRuntime(), taskservice.NewMemTaskStorage())
	defer func() {
		require.NoError(t, taskService.Close())
	}()

	store, err := getTestStore(genCfg, false, taskService)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, store.close())
	}()
	peers := map[uint64]dragonboat.Target{1: store.id()}
	require.NoError(t, store.startHAKeeperReplica(1, peers, false))
	fn(t, store, taskService)
}

func runHAKeeperClusterTest(t *testing.T, fn func(*testing.T, []*Service)) {
	runtime.RunTest(
		"",
		func(rt runtime.Runtime) {
			defer leaktest.AfterTest(t)()
			cfg1 := DefaultConfig()
			cfg1.UUID = uuid.New().String()
			cfg1.FS = vfs.NewStrictMem()
			cfg1.DeploymentID = 1
			cfg1.RTTMillisecond = 5
			cfg1.DataDir = "data-1"
			cfg1.LogServicePort = 9002
			cfg1.RaftPort = 9000
			cfg1.GossipPort = 9001
			cfg1.GossipSeedAddresses = []string{"127.0.0.1:9011", "127.0.0.1:9021", "127.0.0.1:9031"}
			cfg1.DisableWorkers = true
			cfg1.HAKeeperConfig.TickPerSecond = 10
			cfg1.HAKeeperConfig.LogStoreTimeout.Duration = 5 * time.Second
			cfg1.HAKeeperConfig.TNStoreTimeout.Duration = 10 * time.Second
			cfg1.HAKeeperConfig.CNStoreTimeout.Duration = 5 * time.Second
			cfg2 := DefaultConfig()
			cfg2.UUID = uuid.New().String()
			cfg2.FS = vfs.NewStrictMem()
			cfg2.DeploymentID = 1
			cfg2.RTTMillisecond = 5
			cfg2.DataDir = "data-2"
			cfg2.LogServicePort = 9012
			cfg2.RaftPort = 9010
			cfg2.GossipPort = 9011
			cfg2.GossipSeedAddresses = []string{"127.0.0.1:9001", "127.0.0.1:9021", "127.0.0.1:9031"}
			cfg2.DisableWorkers = true
			cfg2.HAKeeperConfig.TickPerSecond = 10
			cfg2.HAKeeperConfig.LogStoreTimeout.Duration = 5 * time.Second
			cfg2.HAKeeperConfig.TNStoreTimeout.Duration = 10 * time.Second
			cfg2.HAKeeperConfig.CNStoreTimeout.Duration = 5 * time.Second
			cfg3 := DefaultConfig()
			cfg3.UUID = uuid.New().String()
			cfg3.FS = vfs.NewStrictMem()
			cfg3.DeploymentID = 1
			cfg3.RTTMillisecond = 5
			cfg3.DataDir = "data-3"
			cfg3.LogServicePort = 9022
			cfg3.RaftPort = 9020
			cfg3.GossipPort = 9021
			cfg3.GossipSeedAddresses = []string{"127.0.0.1:9001", "127.0.0.1:9011", "127.0.0.1:9031"}
			cfg3.DisableWorkers = true
			cfg3.HAKeeperConfig.TickPerSecond = 10
			cfg3.HAKeeperConfig.LogStoreTimeout.Duration = 5 * time.Second
			cfg3.HAKeeperConfig.TNStoreTimeout.Duration = 10 * time.Second
			cfg3.HAKeeperConfig.CNStoreTimeout.Duration = 5 * time.Second
			cfg4 := DefaultConfig()
			cfg4.UUID = uuid.New().String()
			cfg4.FS = vfs.NewStrictMem()
			cfg4.DeploymentID = 1
			cfg4.RTTMillisecond = 5
			cfg4.DataDir = "data-4"
			cfg4.LogServicePort = 9032
			cfg4.RaftPort = 9030
			cfg4.GossipPort = 9031
			cfg4.GossipSeedAddresses = []string{"127.0.0.1:9001", "127.0.0.1:9011", "127.0.0.1:9021"}
			cfg4.DisableWorkers = true
			cfg4.HAKeeperConfig.TickPerSecond = 10
			cfg4.HAKeeperConfig.LogStoreTimeout.Duration = 5 * time.Second
			cfg4.HAKeeperConfig.TNStoreTimeout.Duration = 10 * time.Second
			cfg4.HAKeeperConfig.CNStoreTimeout.Duration = 5 * time.Second

			runtime.SetupServiceBasedRuntime(cfg1.UUID, rt)
			runtime.SetupServiceBasedRuntime(cfg2.UUID, rt)
			runtime.SetupServiceBasedRuntime(cfg3.UUID, rt)
			runtime.SetupServiceBasedRuntime(cfg4.UUID, rt)

			service1, err := NewService(cfg1,
				newFS(),
				nil,
				WithBackendFilter(func(msg morpc.Message, backendAddr string) bool {
					return true
				}),
			)
			require.NoError(t, err)
			defer func() {
				assert.NoError(t, service1.Close())
			}()
			service2, err := NewService(cfg2,
				newFS(),
				nil,
				WithBackendFilter(func(msg morpc.Message, backendAddr string) bool {
					return true
				}),
			)
			require.NoError(t, err)
			defer func() {
				assert.NoError(t, service2.Close())
			}()
			service3, err := NewService(cfg3,
				newFS(),
				nil,
				WithBackendFilter(func(msg morpc.Message, backendAddr string) bool {
					return true
				}),
			)
			require.NoError(t, err)
			defer func() {
				assert.NoError(t, service3.Close())
			}()
			service4, err := NewService(cfg4,
				newFS(),
				nil,
				WithBackendFilter(func(msg morpc.Message, backendAddr string) bool {
					return true
				}),
			)
			require.NoError(t, err)
			defer func() {
				assert.NoError(t, service4.Close())
			}()

			peers := make(map[uint64]dragonboat.Target)
			peers[1] = service1.ID()
			peers[2] = service2.ID()
			peers[3] = service3.ID()
			assert.NoError(t, service1.store.startHAKeeperReplica(1, peers, false))
			assert.NoError(t, service2.store.startHAKeeperReplica(2, peers, false))
			assert.NoError(t, service3.store.startHAKeeperReplica(3, peers, false))
			fn(t, []*Service{service1, service2, service3, service4})
		},
	)
}

func TestHAKeeperCanBootstrapAndRepairShards(t *testing.T) {
	fn := func(t *testing.T, services []*Service) {
		// bootstrap the cluster, 1 TN 1 Log shard, Log and HAKeeper have
		// 3 replicas
		hakeeperDefaultTimeout = 10 * time.Second

		store1 := services[0].store
		state, err := store1.getCheckerState()
		require.NoError(t, err)
		assert.Equal(t, pb.HAKeeperCreated, state.State)
		nextIDByKey := map[string]uint64{"a": 1, "b": 2}
		require.NoError(t, store1.setInitialClusterInfo(
			1,
			1,
			3,
			hakeeper.K8SIDRangeEnd+10,
			nextIDByKey,
			nil,
		))
		state, err = store1.getCheckerState()
		require.NoError(t, err)
		assert.Equal(t, pb.HAKeeperBootstrapping, state.State)
		assert.Equal(t, hakeeper.K8SIDRangeEnd+10, state.NextId)
		assert.Equal(t, nextIDByKey, state.NextIDByKey)

		sendHeartbeat := func(ss []*Service) {
			for _, s := range ss {
				done := false
				for i := 0; i < 10; i++ {
					m := s.store.getHeartbeatMessage()
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					_, err := s.store.addLogStoreHeartbeat(ctx, m)
					if err == dragonboat.ErrTimeout {
						time.Sleep(100 * time.Millisecond)
					} else {
						if err == nil {
							done = true
							break
						} else {
							t.Fatalf("failed to add heartbeat %v", err)
						}
					}
				}
				if !done {
					t.Fatalf("failed to add heartbeat after 10 retries")
				}
			}
		}
		sendHeartbeat(services[:3])

		// fake a TN store
		tnMsg := pb.TNStoreHeartbeat{
			UUID:   uuid.New().String(),
			Shards: make([]pb.TNShardInfo, 0),
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, err = services[0].store.addTNStoreHeartbeat(ctx, tnMsg)
		require.NoError(t, err)

		// find out the leader HAKeeper store as we need the term value
		var term uint64
		var leaderStore *store
		for _, s := range services[:3] {
			isLeader, curTerm, err := s.store.isLeaderHAKeeper()
			require.NoError(t, err)
			if isLeader {
				term = curTerm
				leaderStore = s.store
				break
			}
		}
		require.NotNil(t, leaderStore)
		require.True(t, term > 0)

		// bootstrap the cluster
		state, err = leaderStore.getCheckerState()
		require.NoError(t, err)
		leaderStore.bootstrap(term, state)

		state, err = leaderStore.getCheckerState()
		require.NoError(t, err)
		assert.Equal(t, pb.HAKeeperBootstrapCommandsReceived, state.State)
		assert.False(t, leaderStore.bootstrapCheckDeadline.IsZero())
		require.NotNil(t, leaderStore.bootstrapMgr)
		assert.False(t, leaderStore.bootstrapMgr.CheckBootstrap(state.LogState))

		// get and apply all bootstrap schedule commands
		for _, s := range services[:3] {
			cb, err := s.store.getCommandBatch(ctx, s.store.id())
			require.NoError(t, err)
			if len(cb.Commands) > 0 {
				s.handleStartReplica(cb.Commands[0])
			}
		}

		// check bootstrap can be completed
		for i := 0; i < 100; i++ {
			sendHeartbeat(services[:3])
			state, err = leaderStore.getCheckerState()
			require.NoError(t, err)
			leaderStore.checkBootstrap(state)

			state, err = leaderStore.getCheckerState()
			require.NoError(t, err)
			if state.State != pb.HAKeeperRunning {
				// FIXME: why wait here?
				time.Sleep(50 * time.Millisecond)
			} else {
				break
			}
			if i == 99 {
				t.Fatalf("failed to complete bootstrap")
			}
		}

		// get the TN bootstrap command, it contains TN shard and replica ID
		cb, err := leaderStore.getCommandBatch(ctx, tnMsg.UUID)
		require.NoError(t, err)
		require.Equal(t, 1, len(cb.Commands))
		cmd := cb.Commands[0]
		assert.True(t, cmd.Bootstrapping)
		assert.Equal(t, pb.TNService, cmd.ServiceType)
		tnShardInfo := pb.TNShardInfo{
			ShardID:   cmd.ConfigChange.Replica.ShardID,
			ReplicaID: cmd.ConfigChange.Replica.ReplicaID,
		}
		tnMsg.Shards = append(tnMsg.Shards, tnShardInfo)
		// as if TN is running
		_, err = services[0].store.addTNStoreHeartbeat(ctx, tnMsg)
		require.NoError(t, err)
		// fake a free TN store
		tnMsg2 := pb.TNStoreHeartbeat{
			UUID:   uuid.New().String(),
			Shards: make([]pb.TNShardInfo, 0),
		}
		_, err = services[0].store.addTNStoreHeartbeat(ctx, tnMsg2)
		require.NoError(t, err)

		// stop store 1
		require.NoError(t, services[0].Close())
		// no service.Close can be repeatedly called
		services[0].store = nil
		services = services[1:]

		// wait for HAKeeper to repair the Log & HAKeeper shards
		tnRepaired := false
		for i := 0; i < 5000; i++ {
			testLogger.Debug(fmt.Sprintf("iteration %d", i))
			tn := func() (bool, error) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				m := services[0].store.getHeartbeatMessage()
				if cb, err := services[0].store.addLogStoreHeartbeat(ctx, m); err != nil {
					return false, err
				} else {
					services[0].handleCommands(cb.Commands)
				}
				m = services[1].store.getHeartbeatMessage()
				if cb, err := services[1].store.addLogStoreHeartbeat(ctx, m); err != nil {
					return false, err
				} else {
					services[1].handleCommands(cb.Commands)
				}
				m = services[2].store.getHeartbeatMessage()
				if cb, err := services[0].store.addLogStoreHeartbeat(ctx, m); err != nil {
					return false, err
				} else {
					services[2].handleCommands(cb.Commands)
				}
				if _, err := services[0].store.addTNStoreHeartbeat(ctx, tnMsg2); err != nil {
					return false, err
				}

				for _, s := range services {
					if hasShard(s.store, 0) {
						s.store.hakeeperTick()
						s.store.hakeeperCheck()
					}

					cb, err = services[0].store.getCommandBatch(ctx, tnMsg2.UUID)
					if err != nil {
						return false, err
					}
					if len(cb.Commands) > 0 {
						cmd := cb.Commands[0]
						if cmd.ServiceType == pb.TNService {
							if cmd.ConfigChange != nil && cmd.ConfigChange.Replica.ShardID == tnShardInfo.ShardID &&
								cmd.ConfigChange.Replica.ReplicaID > tnShardInfo.ReplicaID {
								tnRepaired = true
							}
						}
					}
				}

				logRepaired := true
				for _, s := range services {
					if !hasShard(s.store, 0) || !hasShard(s.store, 1) {
						logRepaired = false
						break
					}
				}
				testLogger.Debug(fmt.Sprintf("dnRepaired %t, logRepaired %t", tnRepaired, logRepaired))
				if !logRepaired || !tnRepaired {
					return false, nil
				} else {
					testLogger.Debug(fmt.Sprintf("repair completed, i: %d", i))
					return true, nil
				}
			}
			completed, err := tn()
			if err != nil && err != dragonboat.ErrTimeout &&
				err != dragonboat.ErrInvalidDeadline && err != dragonboat.ErrTimeoutTooSmall {
				t.Fatalf("unexpected error %v", err)
			}
			if completed {
				for _, s := range services[:3] {
					_ = s.task.holder.Close()
				}
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("failed to repair shards")
	}
	runHAKeeperClusterTest(t, fn)
}

func TestRestoreIDWatermarksFromNonLeader(t *testing.T) {
	fn := func(t *testing.T, services []*Service) {
		stores := make([]*store, 0, 3)
		for _, service := range services[:3] {
			stores = append(stores, service.store)
		}

		applied, err := stores[0].setInitialClusterInfoWithRecoveryResult(
			1,
			1,
			3,
			hakeeper.K8SIDRangeEnd+10,
			map[string]uint64{"existing": 10},
			nil,
			true,
		)
		require.NoError(t, err)
		require.True(t, applied)

		var nonLeader *store
		require.Eventually(t, func() bool {
			for _, store := range stores {
				isLeader, _, err := store.isLeaderHAKeeper()
				if err == nil && !isLeader {
					nonLeader = store
					return true
				}
			}
			return false
		}, 10*time.Second, 20*time.Millisecond)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, nonLeader.restoreIDWatermarks(
			ctx,
			hakeeper.K8SIDRangeEnd+100,
			map[string]uint64{"existing": 5, "restored": 20},
			true,
		))

		for _, store := range stores {
			require.Eventually(t, func() bool {
				state, err := store.getCheckerState()
				return err == nil &&
					state.NextId == hakeeper.K8SIDRangeEnd+100 &&
					state.NextIDByKey["existing"] == 10 &&
					state.NextIDByKey["restored"] == 20 &&
					state.LogServiceRecoveryPending &&
					state.LogServiceRecoveryPrepared &&
					state.IDWatermarkRestoreGeneration > 0
			}, 10*time.Second, 20*time.Millisecond)
		}

		require.NoError(t, nonLeader.completeLogServiceRecovery(ctx))
		for _, store := range stores {
			require.Eventually(t, func() bool {
				state, err := store.getCheckerState()
				return err == nil && !state.LogServiceRecoveryPending &&
					state.LogServiceRecoveryCompleted
			}, 10*time.Second, 20*time.Millisecond)
		}
	}
	runHAKeeperClusterTest(t, fn)
}

func TestGetCheckerStateFromLeader(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		// Wait for election readiness, not for the getter's assertions to pass.
		require.Eventually(t, func() bool {
			isLeader, _, err := store.isLeaderHAKeeper()
			return err == nil && isLeader
		}, 10*time.Second, 20*time.Millisecond)

		state, leaderTerm := store.getCheckerStateFromLeader()
		require.NotNil(t, state)
		require.Equal(t, pb.HAKeeperCreated, state.State)
		require.Positive(t, leaderTerm)

		// Fence the local identity while keeping the real Raft state readable.
		// Independent leadership observations need not have equal terms.
		replicaID := atomic.SwapUint64(&store.haKeeperReplicaID, 0)
		defer atomic.StoreUint64(&store.haKeeperReplicaID, replicaID)
		isLeader, _, err := store.isLeaderHAKeeper()
		require.NoError(t, err)
		require.False(t, isLeader)
		state, term := store.getCheckerStateFromLeader()
		require.Nil(t, state)
		require.GreaterOrEqual(t, term, leaderTerm)
	}

	runManualHAKeeperStoreTest(t, false, fn)
}

func TestHAKeeperCheckConfirmsStoppedLegacyCNSessions(t *testing.T) {
	runManualHAKeeperStoreTest(t, false, func(t *testing.T, s *store) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.NoError(t, s.setInitialClusterInfo(1, 1, 1, hakeeper.K8SIDRangeEnd+10, nil, nil))
		session := s.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
		for _, state := range []pb.HAKeeperState{pb.HAKeeperBootstrapCommandsReceived, pb.HAKeeperRunning} {
			_, err := s.propose(ctx, session, hakeeper.GetSetStateCmd(state))
			require.NoError(t, err)
		}
		const legacy = "legacy-cn"
		_, err := s.addCNStoreHeartbeat(ctx, pb.CNStoreHeartbeat{UUID: legacy})
		require.NoError(t, err)
		require.NoError(t, s.deleteCNStore(ctx, pb.DeleteCNStore{StoreID: legacy}))

		require.NotNil(t, s.hakeeperCheck())
		details, err := s.getClusterDetails(ctx)
		require.NoError(t, err)
		require.True(t, details.CNDeletionSessionsUnresolved)

		// The manual store has no background checker. Drive the same proposal
		// that an elected replica makes with the stopped-upgrade setting.
		s.cfg.ConfirmStoppedLegacyCNSessions = true
		require.NotNil(t, s.hakeeperCheck())
		state, err := s.getCheckerState()
		require.NoError(t, err)
		require.True(t, state.StoppedLegacyCNSessionsConfirmed)
		details, err = s.getClusterDetails(ctx)
		require.NoError(t, err)
		require.False(t, details.CNDeletionSessionsUnresolved)
		require.Len(t, details.DeletedStores, 1)
		require.Equal(t, pb.CNSQLSessionLegacyRetired, details.DeletedStores[0].CNDeletionSessionEvidence.State)
	})
}

func TestHAKeeperCheckReadsBackCommittedLegacyCNConfirmation(t *testing.T) {
	defer leaktest.AfterTest(t)()
	logger, logs := captureLogger()
	var cfg Config
	s, err := newLogStoreWithRetry(func() Config {
		cfg = getStoreTestConfig()
		cfg.DisableWorkers = true
		cfg.ConfirmStoppedLegacyCNSessions = true
		return cfg
	}, func() taskservice.TaskService { return nil }, nil,
		runtime.NewRuntime(metadata.ServiceType_LOG, t.Name(), logger), newFS())
	require.NoError(t, err)
	defer vfs.ReportLeakedFD(cfg.FS, t)
	defer func() { require.NoError(t, s.close()) }()
	require.NoError(t, s.startHAKeeperReplica(1, map[uint64]dragonboat.Target{1: s.id()}, false))
	require.NoError(t, s.setInitialClusterInfo(1, 1, 1, hakeeper.K8SIDRangeEnd+10, nil, nil))

	ctx, cancel := context.WithTimeout(t.Context(), testIOTimeout)
	defer cancel()
	session := s.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	for _, state := range []pb.HAKeeperState{pb.HAKeeperBootstrapCommandsReceived, pb.HAKeeperRunning} {
		_, err := s.propose(ctx, session, hakeeper.GetSetStateCmd(state))
		require.NoError(t, err)
	}

	// Commit outside the checker to reproduce the persisted state after a
	// lost proposal response, without having to time a network fault.
	_, err = s.propose(ctx, session, hakeeper.GetConfirmStoppedLegacyCNSessionsCmd())
	require.NoError(t, err)
	const message = "stopped legacy CN session confirmation verified"
	require.Zero(t, logs.FilterMessage(message).Len())

	state := s.hakeeperCheck()
	require.NotNil(t, state)
	require.True(t, state.StoppedLegacyCNSessionsConfirmed)
	entry := logs.FilterMessage(message).All()
	require.Len(t, entry, 1)
	require.Equal(t, cfg.DeploymentID, entry[0].ContextMap()["deployment_id"])

	state = s.hakeeperCheck()
	require.NotNil(t, state)
	require.True(t, state.StoppedLegacyCNSessionsConfirmed)
	require.Equal(t, 1, logs.FilterMessage(message).Len())
}

func TestGetCheckerState(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		state, err := store.getCheckerState()
		require.NoError(t, err)
		assert.Equal(t, pb.HAKeeperCreated, state.State)
	}
	runHAKeeperStoreTest(t, false, fn)
}

func TestSetInitialClusterInfo(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		// Keep background ID preallocation out of the exact watermark assertions.
		store.tickerStopper.Stop()
		state, err := store.getCheckerState()
		require.NoError(t, err)
		assert.Equal(t, pb.HAKeeperCreated, state.State)
		nextIDByKey := map[string]uint64{"a": 1, "b": 2}
		applied, err := store.setInitialClusterInfoWithResult(
			1,
			1,
			1,
			hakeeper.K8SIDRangeEnd+10,
			nextIDByKey,
			nil,
		)
		require.NoError(t, err)
		assert.True(t, applied)
		require.Len(t, store.hakeeperCheckWakeup, 1)
		<-store.hakeeperCheckWakeup
		state, err = store.getCheckerState()
		require.NoError(t, err)
		assert.Equal(t, pb.HAKeeperBootstrapping, state.State)
		assert.Equal(t, hakeeper.K8SIDRangeEnd+10, state.NextId)
		assert.Equal(t, nextIDByKey, state.NextIDByKey)

		applied, err = store.setInitialClusterInfoWithResult(
			1,
			1,
			1,
			hakeeper.K8SIDRangeEnd+50,
			map[string]uint64{"a": 10, "b": 1},
			nil,
		)
		require.NoError(t, err)
		assert.False(t, applied)
		require.Empty(t, store.hakeeperCheckWakeup)
		state, err = store.getCheckerState()
		require.NoError(t, err)
		assert.Equal(t, pb.HAKeeperBootstrapping, state.State)
		assert.Equal(t, hakeeper.K8SIDRangeEnd+10, state.NextId)
		assert.Equal(t, nextIDByKey, state.NextIDByKey)

		err = store.restoreIDWatermarks(
			context.Background(),
			hakeeper.K8SIDRangeEnd+50,
			map[string]uint64{"a": 10, "b": 1, "c": 3},
			false,
		)
		require.ErrorContains(t, err, "without initial recovery intent")
		state, err = store.getCheckerState()
		require.NoError(t, err)
		assert.Equal(t, hakeeper.K8SIDRangeEnd+10, state.NextId)
		assert.Equal(t, uint64(1), state.NextIDByKey["a"])
		assert.Equal(t, uint64(2), state.NextIDByKey["b"])
		assert.Zero(t, state.NextIDByKey["c"])
	}
	runManualHAKeeperStoreTest(t, false, fn)
}

func TestRestoreIDWatermarksRejectsLateLogServiceRecovery(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		// This test drives the state transitions itself. Join the background
		// checker before initialization so its ID preallocation cannot change
		// the watermark used to verify that rejected recovery has no effect.
		store.tickerStopper.Stop()
		require.NoError(t, store.setInitialClusterInfo(
			1, 1, 1, hakeeper.K8SIDRangeEnd+10, nil, nil))

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		session := store.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
		_, err := store.propose(ctx, session,
			hakeeper.GetSetStateCmd(pb.HAKeeperBootstrapCommandsReceived))
		require.NoError(t, err)
		_, err = store.propose(ctx, session, hakeeper.GetSetStateCmd(pb.HAKeeperRunning))
		require.NoError(t, err)

		err = store.restoreIDWatermarks(
			ctx, hakeeper.K8SIDRangeEnd+100, map[string]uint64{"restored": 20}, true)
		require.ErrorContains(t, err, "HAKeeperRunning")
		state, err := store.getCheckerState()
		require.NoError(t, err)
		require.Equal(t, hakeeper.K8SIDRangeEnd+10, state.NextId)
		require.Empty(t, state.NextIDByKey)
		require.False(t, state.LogServiceRecoveryPending)
	}
	runManualHAKeeperStoreTest(t, false, fn)
}

func TestCNAllocateIDRejectsUninitializedHAKeeper(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := store.cnAllocateID(ctx, pb.CNAllocateID{Batch: 1})
		require.ErrorContains(t, err, "not ready for ID allocation")
	}
	runHAKeeperStoreTest(t, false, fn)
}

func TestHAKeeperBootstrapErrorUsesConfiguredCadence(t *testing.T) {
	runManualHAKeeperStoreTest(t, false, func(t *testing.T, s *store) {
		require.NoError(t, s.setInitialClusterInfo(1, 1, 1, hakeeper.K8SIDRangeEnd+10, nil, nil))
		// No LogStore heartbeat: bootstrap cannot place its replica yet. Exercise
		// the real checker result consumed by the ticker, not a synthetic nil.
		state := s.hakeeperCheck()
		require.Nil(t, state)
		require.Equal(t, s.cfg.HAKeeperCheckInterval.Duration, s.nextHAKeeperCheckInterval(state))

		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		_, err := s.addLogStoreHeartbeat(ctx, s.getHeartbeatMessage())
		require.NoError(t, err)
		state = s.hakeeperCheck()
		require.NotNil(t, state)
		require.Equal(t, pb.HAKeeperBootstrapping, state.State)
		require.Equal(t, bootstrapHAKeeperCheckInterval, s.nextHAKeeperCheckInterval(state))
		actual, err := s.getCheckerState()
		require.NoError(t, err)
		require.Equal(t, pb.HAKeeperBootstrapCommandsReceived, actual.State)
		projected, err := s.readCheckerState(ctx, &hakeeper.StateQuery{StateOnly: true})
		require.NoError(t, err)
		require.Equal(t, &pb.CheckerState{State: actual.State}, projected)
		// Cancellation before admission must reject both full and projected reads.
		// Keep this deadline valid independently of the earlier heartbeat/read
		// budget, including a pause before either cancellation assertion.
		cancelDeadline := time.Now().Add(24 * time.Hour)
		if deadline, ok := t.Deadline(); ok {
			cancelDeadline = deadline.Add(time.Minute)
		}
		canceled, stop := context.WithDeadline(context.Background(), cancelDeadline)
		defer stop()
		stop()
		withoutDeadline, cancelWithoutDeadline := context.WithCancel(context.Background())
		cancelWithoutDeadline()
		expired, expire := context.WithDeadline(ctx, time.Now().Add(-time.Second))
		defer expire()
		for _, query := range []*hakeeper.StateQuery{{}, {StateOnly: true}} {
			state, readErr := s.readCheckerState(canceled, query)
			require.ErrorIs(t, readErr, dragonboat.ErrCanceled)
			require.Equal(t, &pb.CheckerState{}, state)
			state, readErr = s.readCheckerState(withoutDeadline, query)
			require.ErrorIs(t, readErr, dragonboat.ErrDeadlineNotSet)
			require.Equal(t, &pb.CheckerState{}, state)
			// Deadline validation precedes Raft admission and is deterministic.
			state, readErr = s.readCheckerState(expired, query)
			require.ErrorIs(t, readErr, dragonboat.ErrInvalidDeadline)
			require.Equal(t, &pb.CheckerState{}, state)
		}

	})
}

func TestFailedBootstrap(t *testing.T) {
	testBootstrap(t, true, false)
}

func TestBootstrap(t *testing.T) {
	testBootstrap(t, false, false)
}

func TestBootstrapWaitsForRemoteWALRecovery(t *testing.T) {
	testBootstrap(t, false, true)
}

func TestRecoveryBootstrapDefersTNUntilCompletion(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		const nextID = hakeeper.K8SIDRangeEnd + 10
		nextIDByKey := map[string]uint64{"restored": 20}
		applied, err := store.setInitialClusterInfoWithRecoveryResult(
			1,
			1,
			1,
			nextID,
			nextIDByKey,
			nil,
			true,
		)
		require.NoError(t, err)
		require.True(t, applied)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, store.restoreIDWatermarks(ctx, nextID, nextIDByKey, true))
		_, err = store.addLogStoreHeartbeat(ctx, store.getHeartbeatMessage())
		require.NoError(t, err)

		tnMsg := pb.TNStoreHeartbeat{
			UUID:   uuid.New().String(),
			Shards: make([]pb.TNShardInfo, 0),
		}
		_, err = store.addTNStoreHeartbeat(ctx, tnMsg)
		require.NoError(t, err)

		_, term, err := store.isLeaderHAKeeper()
		require.NoError(t, err)
		state, err := store.getCheckerState()
		require.NoError(t, err)
		require.True(t, state.LogServiceRecoveryPending)
		require.True(t, state.LogServiceRecoveryPrepared)
		store.bootstrap(term, state)

		cb, err := store.getCommandBatch(ctx, tnMsg.UUID)
		require.NoError(t, err)
		require.Empty(t, cb.Commands, "TN must not start before recovered WAL is durable")

		cb, err = store.getCommandBatch(ctx, store.id())
		require.NoError(t, err)
		require.Len(t, cb.Commands, 1)
		require.Equal(t, pb.LogService, cb.Commands[0].ServiceType)
		require.True(t, cb.Commands[0].Bootstrapping)
		(&Service{store: store}).handleStartReplica(cb.Commands[0])

		require.Eventually(t, func() bool {
			_, err = store.addLogStoreHeartbeat(ctx, store.getHeartbeatMessage())
			if err != nil {
				return false
			}
			state, err = store.getCheckerState()
			return err == nil && store.bootstrapMgr.CheckBootstrap(state.LogState)
		}, 10*time.Second, 20*time.Millisecond)

		store.checkBootstrap(state)
		state, err = store.getCheckerState()
		require.NoError(t, err)
		require.Equal(t, pb.HAKeeperBootstrapCommandsReceived, state.State)

		require.NoError(t, store.completeLogServiceRecovery(ctx))
		require.Eventually(t, func() bool {
			state, err = store.getCheckerState()
			if err != nil {
				return false
			}
			store.checkBootstrap(state)
			state, err = store.getCheckerState()
			return err == nil && state.State == pb.HAKeeperRunning
		}, 10*time.Second, 20*time.Millisecond)

		_, term, err = store.isLeaderHAKeeper()
		require.NoError(t, err)
		state, err = store.getCheckerState()
		require.NoError(t, err)
		tnservice.InitCheckState(store.cfg.UUID)
		store.healthCheck(term, state)
		cb, err = store.getCommandBatch(ctx, tnMsg.UUID)
		require.NoError(t, err)
		require.Len(t, cb.Commands, 1)
		require.Equal(t, pb.TNService, cb.Commands[0].ServiceType)
		require.False(t, cb.Commands[0].Bootstrapping)
	}
	runManualHAKeeperStoreTest(t, false, fn)
}

func testBootstrap(t *testing.T, fail bool, remoteRecoveryPending bool) {
	fn := func(t *testing.T, store *store) {
		state, err := store.getCheckerState()
		require.NoError(t, err)
		assert.Equal(t, pb.HAKeeperCreated, state.State)
		nextIDByKey := map[string]uint64{"a": 1, "b": 2}
		require.NoError(t, store.setInitialClusterInfo(
			1,
			1,
			1,
			hakeeper.K8SIDRangeEnd+10,
			nextIDByKey,
			nil,
		))
		state, err = store.getCheckerState()
		require.NoError(t, err)
		assert.Equal(t, pb.HAKeeperBootstrapping, state.State)
		assert.Equal(t, hakeeper.K8SIDRangeEnd+10, state.NextId)
		assert.Equal(t, nextIDByKey, state.NextIDByKey)
		m := store.getHeartbeatMessage()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err = store.addLogStoreHeartbeat(ctx, m)
		assert.NoError(t, err)

		tnMsg := pb.TNStoreHeartbeat{
			UUID:   uuid.New().String(),
			Shards: make([]pb.TNShardInfo, 0),
		}
		_, err = store.addTNStoreHeartbeat(ctx, tnMsg)
		assert.NoError(t, err)

		_, term, err := store.isLeaderHAKeeper()
		require.NoError(t, err)

		state, err = store.getCheckerState()
		require.NoError(t, err)
		bootstrapCommandsAdded := false
		store.bootstrapCommandsAdded = func() {
			bootstrapCommandsAdded = true
		}
		store.bootstrap(term, state)

		state, err = store.getCheckerState()
		require.NoError(t, err)
		assert.Equal(t, pb.HAKeeperBootstrapCommandsReceived, state.State)
		assert.True(t, bootstrapCommandsAdded)
		assert.False(t, store.bootstrapCheckDeadline.IsZero())
		require.NotNil(t, store.bootstrapMgr)
		assert.False(t, store.bootstrapMgr.CheckBootstrap(state.LogState))

		if fail {
			// Drive the elapsed-time check through its explicit-time seam rather
			// than mutating the production-owned deadline.
			expired := time.Now().Add(store.bootstrapCheckWindow())
			require.NoError(t, store.checkBootstrapWithSetterAt(expired, state, store.setBootstrapState))

			state, err = store.getCheckerState()
			require.NoError(t, err)
			assert.Equal(t, pb.HAKeeperBootstrapFailed, state.State)
		} else {
			cb, err := store.getCommandBatch(ctx, tnMsg.UUID)
			require.NoError(t, err)
			require.Equal(t, 1, len(cb.Commands))
			assert.True(t, cb.Commands[0].Bootstrapping)
			assert.Equal(t, pb.TNService, cb.Commands[0].ServiceType)
			assert.True(t, cb.Commands[0].ConfigChange.Replica.ReplicaID > 0)

			cb, err = store.getCommandBatch(ctx, store.id())
			require.NoError(t, err)
			require.Equal(t, 1, len(cb.Commands))
			assert.True(t, cb.Commands[0].Bootstrapping)
			service := &Service{store: store}
			service.handleStartReplica(cb.Commands[0])
			if remoteRecoveryPending {
				_, err = store.addLogStoreHeartbeat(ctx, pb.LogStoreHeartbeat{
					UUID: "remote-recovery-coordinator",
					ConfigData: &pb.ConfigData{Content: map[string]*pb.ConfigItem{
						pb.WALRecoveryStatusConfigKey: {
							CurrentValue: walRecoveryStatusPending,
						},
					}},
				})
				require.NoError(t, err)
			}

			for i := 0; i < 100; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				m := store.getHeartbeatMessage()
				_, err = store.addLogStoreHeartbeat(ctx, m)
				assert.NoError(t, err)

				state, err = store.getCheckerState()
				require.NoError(t, err)
				if remoteRecoveryPending && store.bootstrapMgr.CheckBootstrap(state.LogState) {
					store.checkBootstrap(state)
					state, err = store.getCheckerState()
					require.NoError(t, err)
					assert.Equal(t, pb.HAKeeperBootstrapCommandsReceived, state.State)

					_, err = store.addLogStoreHeartbeat(ctx, pb.LogStoreHeartbeat{
						UUID: "remote-recovery-coordinator",
						ConfigData: &pb.ConfigData{Content: map[string]*pb.ConfigItem{
							pb.WALRecoveryStatusConfigKey: {
								CurrentValue: walRecoveryStatusComplete,
							},
						}},
					})
					require.NoError(t, err)
					remoteRecoveryPending = false
					continue
				}
				store.checkBootstrap(state)

				state, err = store.getCheckerState()
				require.NoError(t, err)
				if state.State != pb.HAKeeperRunning {
					time.Sleep(50 * time.Millisecond)
				} else {
					return
				}
				if i == 99 {
					t.Fatalf("failed to complete bootstrap")
				}
			}
		}
	}
	runManualHAKeeperStoreTest(t, false, fn)
}

func TestTaskSchedulerCanScheduleTasksToCNs(t *testing.T) {
	fn := func(t *testing.T, store *store, taskService taskservice.TaskService) {
		proceedHAKeeperToRunning(t, store)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var state *pb.CheckerState
		var err error

		cnUUID1 := uuid.New().String()
		cnMsg1 := pb.CNStoreHeartbeat{UUID: cnUUID1}
		_, err = store.addCNStoreHeartbeat(ctx, cnMsg1)
		assert.NoError(t, err)
		err = taskService.CreateAsyncTask(ctx, task.TaskMetadata{ID: "a"})
		assert.NoError(t, err)
		state, err = store.getCheckerState()
		require.NoError(t, err)
		tasks, err := taskService.QueryAsyncTask(ctx, taskservice.WithTaskRunnerCond(taskservice.EQ, cnUUID1))
		assert.NoError(t, err)
		assert.Equal(t, 0, len(tasks))
		store.taskSchedule(state)
		// update state
		state, err = store.getCheckerState()
		require.NoError(t, err)
		store.taskSchedule(state)
		tasks, err = taskService.QueryAsyncTask(ctx, taskservice.WithTaskRunnerCond(taskservice.EQ, cnUUID1))
		assert.NoError(t, err)
		assert.Equal(t, 1, len(tasks))

		cnUUID2 := uuid.New().String()
		cnMsg2 := pb.CNStoreHeartbeat{UUID: cnUUID2}
		_, err = store.addCNStoreHeartbeat(ctx, cnMsg2)
		assert.NoError(t, err)
		err = taskService.CreateAsyncTask(ctx, task.TaskMetadata{ID: "b"})
		assert.NoError(t, err)
		state, err = store.getCheckerState()
		require.NoError(t, err)
		tasks, err = taskService.QueryAsyncTask(ctx, taskservice.WithTaskRunnerCond(taskservice.EQ, cnUUID2))
		assert.NoError(t, err)
		assert.Equal(t, 0, len(tasks))
		store.taskSchedule(state)
		tasks, err = taskService.QueryAsyncTask(ctx, taskservice.WithTaskRunnerCond(taskservice.EQ, cnUUID2))
		assert.NoError(t, err)
		assert.Equal(t, 1, len(tasks))
	}
	// This case drives bootstrap and scheduling explicitly; a background
	// HAKeeper check would race with bootstrap and mutate scheduler state.
	runManualHakeeperTaskServiceTest(t, 5*time.Second, fn)
}

func TestTaskSchedulerCanReScheduleExpiredTasks(t *testing.T) {
	runManualHakeeperTaskServiceTest(t, time.Second, func(t *testing.T, store *store, ts taskservice.TaskService) {
		proceedHAKeeperToRunning(t, store)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		checkerState := func() *pb.CheckerState {
			state, err := store.getCheckerState()
			require.NoError(t, err)
			return state
		}
		heartbeat := func(cn string) {
			_, err := store.addCNStoreHeartbeat(ctx, pb.CNStoreHeartbeat{UUID: cn})
			require.NoError(t, err)
		}
		query := func(id string) []task.AsyncTask {
			tasks, err := ts.QueryAsyncTask(ctx, taskservice.WithTaskMetadataId(taskservice.EQ, id))
			require.NoError(t, err)
			return tasks
		}
		assertRunning := func(id, runner string) {
			t.Helper()
			tasks := query(id)
			require.Len(t, tasks, 1)
			require.Equal(t, task.TaskStatus_Running, tasks[0].Status)
			require.Equal(t, runner, tasks[0].TaskRunner)
		}
		tick := func() {
			// Propose through Raft, with errors visible to the test, instead of
			// waiting for a wall-clock worker to advance the logical clock.
			session := store.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
			_, err := store.propose(ctx, session, hakeeper.GetTickCmd())
			require.NoError(t, err)
		}
		store.taskSchedule(checkerState()) // Register the task-table user.
		require.Equal(t, pb.TaskSchedulerRunning, checkerState().TaskSchedulerState)

		// No eligible CN: scheduling must retain the unassigned task.
		require.NoError(t, ts.CreateAsyncTask(ctx, task.TaskMetadata{ID: "a"}))
		store.taskSchedule(checkerState())
		tasks := query("a")
		require.Len(t, tasks, 1)
		require.Equal(t, task.TaskStatus_Created, tasks[0].Status)
		require.Empty(t, tasks[0].TaskRunner)

		heartbeat("cn-1")
		startTick := checkerState().Tick
		store.taskSchedule(checkerState())
		assertRunning("a", "cn-1")

		// At the exact expiration boundary cn-1 is still alive (strict >).
		expirationTicks := uint64(store.cfg.HAKeeperConfig.CNStoreTimeout.Duration/time.Second) *
			uint64(store.cfg.HAKeeperConfig.TickPerSecond)
		require.Positive(t, expirationTicks)
		for i := uint64(0); i < expirationTicks; i++ {
			tick()
		}
		require.Equal(t, startTick+expirationTicks, checkerState().Tick)
		heartbeat("cn-2")
		require.NoError(t, ts.CreateAsyncTask(ctx, task.TaskMetadata{ID: "b"}))
		store.taskSchedule(checkerState())
		assertRunning("a", "cn-1")
		assertRunning("b", "cn-2")

		// One tick later, only the expired runner's task is completed and
		// truncated. The live runner's task must survive the same pass.
		tick()
		require.Equal(t, startTick+expirationTicks+1, checkerState().Tick)
		heartbeat("cn-2")
		store.taskSchedule(checkerState())
		require.Empty(t, query("a"))
		assertRunning("b", "cn-2")
		store.taskSchedule(checkerState())
		require.Empty(t, query("a"))
		assertRunning("b", "cn-2")

		// A returning CN becomes eligible again without reviving its old task.
		heartbeat("cn-1")
		require.NoError(t, ts.CreateAsyncTask(ctx, task.TaskMetadata{ID: "c"}))
		store.taskSchedule(checkerState())
		assertRunning("c", "cn-1")
		assertRunning("b", "cn-2")
		require.Empty(t, query("a"))
	})
}

func TestGetTaskTableUserFromEnv(t *testing.T) {
	t.Setenv(moAdminUser, "root")
	user, ok := getTaskTableUserFromEnv()
	require.False(t, ok)
	require.Equal(t, pb.TaskTableUser{}, user)

	t.Setenv(moAdminPassword, "")
	user, ok = getTaskTableUserFromEnv()
	require.False(t, ok)
	require.Equal(t, pb.TaskTableUser{}, user)

	t.Setenv(moAdminPassword, "root")
	user, ok = getTaskTableUserFromEnv()
	require.True(t, ok)
	require.Equal(t, pb.TaskTableUser{Username: "root", Password: "root"}, user)
}
