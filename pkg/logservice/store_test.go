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
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/util/toml"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/lni/dragonboat/v4"
	"github.com/lni/goutils/leaktest"
	"github.com/lni/vfs"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/checkers/util"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestMain(m *testing.M) {
	logutil.SetupMOLogger(&logutil.LogConfig{
		Level:  "info",
		Format: "console",
	})

	runtime.SetupServiceBasedRuntime("", runtime.NewRuntime(metadata.ServiceType_LOG, "test", logutil.GetGlobalLogger()))
	m.Run()
}

var (
	testIOTimeout = 5 * time.Second
)

func TestNodeHostConfig(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DeploymentID = 1234
	cfg.DataDir = "lalala"
	nhConfig := getNodeHostConfig(cfg, nil)
	assert.Equal(t, cfg.DeploymentID, nhConfig.DeploymentID)
	assert.Equal(t, cfg.DataDir, nhConfig.NodeHostDir)
	assert.True(t, nhConfig.AddressByNodeHostID)
}

func TestCommandDeliveryTargetsReadyFiltersExpiredStores(t *testing.T) {
	store := &store{cfg: DefaultConfig()}
	store.cfg.HAKeeperConfig.TickPerSecond = 1
	store.cfg.HAKeeperConfig.CNStoreTimeout = toml.Duration{Duration: 10 * time.Second}
	store.cfg.HAKeeperConfig.TNStoreTimeout = toml.Duration{Duration: 10 * time.Second}
	state := &pb.CheckerState{
		Tick: 20,
		CNState: pb.CNState{Stores: map[string]pb.CNStoreInfo{
			"cn-live": {Tick: 20},
			"cn-dead": {Tick: 1},
		}},
		TNState: pb.TNState{Stores: map[string]pb.TNStoreInfo{
			"tn-live": {Tick: 20},
			"tn-dead": {Tick: 1},
		}},
	}

	delivery := hakeeper.CommandDeliveryState{
		CNReady: map[string]bool{"cn-live": true},
		TNReady: map[string]bool{"tn-live": true},
	}
	require.True(t, store.commandDeliveryTargetsReady(delivery, state))

	delivery.CNReady["cn-live"] = false
	require.False(t, store.commandDeliveryTargetsReady(delivery, state))
	delivery.CNReady["cn-live"] = true
	delivery.TNReady["tn-live"] = false
	require.False(t, store.commandDeliveryTargetsReady(delivery, state))
}

func TestCommandDeliveryLogStoresReadyFiltersExpiredStores(t *testing.T) {
	store := &store{cfg: DefaultConfig()}
	store.cfg.HAKeeperConfig.TickPerSecond = 1
	store.cfg.HAKeeperConfig.LogStoreTimeout = toml.Duration{Duration: 10 * time.Second}
	state := &pb.CheckerState{
		Tick: 20,
		LogState: pb.LogState{Stores: map[string]pb.LogStoreInfo{
			"log-live": {
				Tick:                     20,
				CommandDeliverySupported: true,
			},
			"log-dead": {Tick: 1},
		}},
	}

	require.True(t, store.commandDeliveryLogStoresReady(state))
	live := state.LogState.Stores["log-live"]
	live.CommandDeliverySupported = false
	state.LogState.Stores["log-live"] = live
	require.False(t, store.commandDeliveryLogStoresReady(state))
}

func TestViewMetadataAdmissionLogStoresReadyWithProtocolChecksCurrentMembers(t *testing.T) {
	store := &store{cfg: DefaultConfig()}
	state := &pb.CheckerState{
		Tick: 100,
		LogState: pb.LogState{
			Shards: map[uint64]pb.LogShardInfo{
				hakeeper.DefaultHAKeeperShardID: {
					Replicas:          map[uint64]string{1: "voting"},
					NonVotingReplicas: map[uint64]string{2: "non-voting"},
				},
			},
			Stores: map[string]pb.LogStoreInfo{
				// These records are expired, but both UUIDs remain current
				// HAKeeper members and therefore still receive Raft entries.
				"voting": {
					Tick:                                     1,
					ViewMetadataAdmissionSupported:           true,
					ViewMetadataAdmissionProtocolV3Supported: false,
				},
				"non-voting": {
					Tick:                                     1,
					ViewMetadataAdmissionSupported:           true,
					ViewMetadataAdmissionProtocolV3Supported: false,
				},
				// A stale record that is no longer in the shard must not block
				// activation, regardless of its heartbeat or capabilities.
				"historical": {Tick: 1},
			},
		},
	}
	require.False(t, store.viewMetadataAdmissionLogStoresReadyWithProtocol(state, true))

	voting := state.LogState.Stores["voting"]
	voting.ViewMetadataAdmissionProtocolV3Supported = true
	state.LogState.Stores["voting"] = voting
	nonVoting := state.LogState.Stores["non-voting"]
	nonVoting.ViewMetadataAdmissionProtocolV3Supported = true
	state.LogState.Stores["non-voting"] = nonVoting
	require.True(t, store.viewMetadataAdmissionLogStoresReadyWithProtocol(state, true))

	// The same membership check also requires the legacy admission capability.
	nonVoting.ViewMetadataAdmissionSupported = false
	state.LogState.Stores["non-voting"] = nonVoting
	require.False(t, store.viewMetadataAdmissionLogStoresReadyWithProtocol(state, false))

	delete(state.LogState.Shards[hakeeper.DefaultHAKeeperShardID].Replicas, 1)
	delete(state.LogState.Shards[hakeeper.DefaultHAKeeperShardID].NonVotingReplicas, 2)
	state.LogState.Shards[hakeeper.DefaultHAKeeperShardID] = pb.LogShardInfo{
		Replicas: map[uint64]string{1: "historical"},
	}
	require.False(t, store.viewMetadataAdmissionLogStoresReadyWithProtocol(state, true),
		"a current member without a heartbeat must block activation")
	delete(state.LogState.Shards[hakeeper.DefaultHAKeeperShardID].Replicas, 1)
	state.LogState.Shards[hakeeper.DefaultHAKeeperShardID] = pb.LogShardInfo{
		Replicas: map[uint64]string{1: "voting"},
	}
	delete(state.LogState.Stores, "historical")
	require.True(t, store.viewMetadataAdmissionLogStoresReadyWithProtocol(state, true),
		"a stale non-member record must not participate in the gate")
}

func TestRaftConfig(t *testing.T) {
	cfg := getRaftConfig(1, 1)
	assert.True(t, cfg.CheckQuorum)
	assert.True(t, cfg.OrderedConfigChange)
}

func getStoreTestConfig() Config {
	cfg := DefaultConfig()
	cfg.UUID = uuid.New().String()
	cfg.RTTMillisecond = 10
	cfg.RaftAddress = getTestRaftAddress()
	cfg.GossipPort = getTestGossipPort()
	testGossipAddress := getTestGossipAddress(cfg.GossipPort)
	dummyGossipSeedAddress := getDummyGossipSeedAddress()
	cfg.GossipSeedAddresses = []string{testGossipAddress, dummyGossipSeedAddress}
	cfg.LogServicePort = getTestServicePort()
	cfg.DeploymentID = 1
	cfg.FS = vfs.NewStrictMem()
	cfg.UseTeeLogDB = false

	runtime.RunTest(
		"",
		func(rt runtime.Runtime) {
			runtime.SetupServiceBasedRuntime(cfg.UUID, rt)
		},
	)
	return cfg
}

func TestStoreCanBeCreatedAndClosed(t *testing.T) {
	defer leaktest.AfterTest(t)()
	var cfg Config
	genCfg := func() Config {
		cfg = getStoreTestConfig()
		return cfg
	}
	defer vfs.ReportLeakedFD(cfg.FS, t)
	store, err := newLogStoreWithRetry(
		genCfg,
		nil,
		nil,
		runtime.DefaultRuntime(),
		nil,
	)
	assert.NoError(t, err)
	runtime.DefaultRuntime().Logger().Info("1")
	defer func() {
		assert.NoError(t, store.close())
	}()
	runtime.DefaultRuntime().Logger().Info("2")
}

func TestNewStoreRetry(t *testing.T) {
	defer leaktest.AfterTest(t)()
	cfg0 := getStoreTestConfig()
	genCfg0 := func() Config {
		return cfg0
	}
	defer vfs.ReportLeakedFD(cfg0.FS, t)
	store0, err := newLogStoreWithRetry(
		genCfg0,
		nil,
		nil,
		runtime.DefaultRuntime(),
		nil,
	)
	assert.NoError(t, err)
	defer func() {
		assert.NoError(t, store0.close())
	}()

	var cfg Config
	first := true
	genCfg := func() Config {
		if first {
			first = false
			return cfg0
		} else {
			cfg = getStoreTestConfig()
			return cfg
		}
	}
	defer vfs.ReportLeakedFD(cfg.FS, t)
	store1, err := newLogStoreWithRetry(
		genCfg,
		nil,
		nil,
		runtime.DefaultRuntime(),
		nil,
	)
	assert.NoError(t, err)
	assert.NoError(t, store1.close())
}

func getTestStore(genCfg func() Config, startLogReplica bool, taskService taskservice.TaskService) (*store, error) {
	store, err := newLogStoreWithRetry(
		genCfg,
		func() taskservice.TaskService { return taskService },
		nil,
		runtime.DefaultRuntime(),
		newFS(),
	)
	if err != nil {
		return nil, err
	}
	if startLogReplica {
		peers := make(map[uint64]dragonboat.Target)
		peers[2] = store.nh.ID()
		if err := store.startReplica(1, 2, peers, false); err != nil {
			store.close()
			return nil, err
		}
	}
	return store, nil
}

func TestHAKeeperCanBeStarted(t *testing.T) {
	defer leaktest.AfterTest(t)()
	var cfg Config
	genCfg := func() Config {
		cfg = getStoreTestConfig()
		return cfg
	}
	defer vfs.ReportLeakedFD(cfg.FS, t)
	store, err := newLogStoreWithRetry(
		genCfg,
		nil,
		nil,
		runtime.DefaultRuntime(),
		nil,
	)
	assert.NoError(t, err)
	peers := make(map[uint64]dragonboat.Target)
	peers[2] = store.nh.ID()
	assert.NoError(t, store.startHAKeeperReplica(2, peers, false))
	defer func() {
		assert.NoError(t, store.close())
	}()
	mustHaveReplica(t, store, hakeeper.DefaultHAKeeperShardID, 2)
}

func TestStateMachineCanBeStarted(t *testing.T) {
	defer leaktest.AfterTest(t)()
	var cfg Config
	genCfg := func() Config {
		cfg = getStoreTestConfig()
		return cfg
	}
	defer vfs.ReportLeakedFD(cfg.FS, t)
	store, err := getTestStore(genCfg, true, nil)
	assert.NoError(t, err)
	defer func() {
		assert.NoError(t, store.close())
	}()
	mustHaveReplica(t, store, 1, 2)
}

func TestReplicaCanBeStopped(t *testing.T) {
	defer leaktest.AfterTest(t)()
	var cfg Config
	genCfg := func() Config {
		cfg = getStoreTestConfig()
		return cfg
	}
	defer vfs.ReportLeakedFD(cfg.FS, t)
	store, err := getTestStore(genCfg, true, nil)
	assert.NoError(t, err)
	defer func() {
		assert.NoError(t, store.close())
	}()
	mustHaveReplica(t, store, 1, 2)
	require.NoError(t, store.stopReplica(1, 2))
	assert.False(t, hasReplica(store, 1, 2))
}

func runStoreTest(t *testing.T, fn func(*testing.T, *store)) {
	defer leaktest.AfterTest(t)()
	var cfg Config
	genCfg := func() Config {
		cfg = getStoreTestConfig()
		return cfg
	}
	defer vfs.ReportLeakedFD(cfg.FS, t)
	store, err := getTestStore(genCfg, true, nil)
	assert.NoError(t, err)
	defer func() {
		assert.NoError(t, store.close())
	}()
	fn(t, store)
}

func getTestUserEntry() []byte {
	cmd := make([]byte, headerSize+8+8)
	binaryEnc.PutUint32(cmd, uint32(pb.UserEntryUpdate))
	binaryEnc.PutUint64(cmd[headerSize:], 100)
	binaryEnc.PutUint64(cmd[headerSize+8:], 1234567890)
	return cmd
}

func TestGetOrExtendLease(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		assert.NoError(t, store.getOrExtendTNLease(ctx, 1, 100))
	}
	runStoreTest(t, fn)
}

func TestAppendLog(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		assert.NoError(t, store.getOrExtendTNLease(ctx, 1, 100))
		cmd := getTestUserEntry()
		lsn, err := store.append(ctx, 1, cmd)
		assert.NoError(t, err)
		assert.Equal(t, uint64(4), lsn)
	}
	runStoreTest(t, fn)
}

func TestStoreTsoUpdate(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		v1, err := store.tsoUpdate(ctx, 100)
		require.NoError(t, err)
		assert.Equal(t, uint64(1), v1)
		v2, err := store.tsoUpdate(ctx, 1000)
		require.NoError(t, err)
		assert.Equal(t, uint64(101), v2)
	}
	runStoreTest(t, fn)
}

func TestTruncateLog(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		assert.NoError(t, store.getOrExtendTNLease(ctx, 1, 100))
		cmd := getTestUserEntry()
		_, err := store.append(ctx, 1, cmd)
		assert.NoError(t, err)
		assert.NoError(t, store.truncateLog(ctx, 1, 4))
		err = store.truncateLog(ctx, 1, 3)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidTruncateLsn))
	}
	runStoreTest(t, fn)
}

func TestTruncateLogRejectsFutureWithoutHidingLaterAppend(t *testing.T) {
	runStoreTest(t, func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		require.NoError(t, store.getOrExtendTNLease(ctx, 1, 100))
		cmd := getTestUserEntry()
		first, err := store.append(ctx, 1, cmd)
		require.NoError(t, err)
		err = store.truncateLog(ctx, 1, first+100)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidTruncateLsn))
		second, err := store.append(ctx, 1, cmd)
		require.NoError(t, err)
		truncated, err := store.getTruncatedLsn(ctx, 1)
		require.NoError(t, err)
		assert.Zero(t, truncated)
		entries, _, err := store.queryLog(ctx, 1, first, math.MaxUint64)
		require.NoError(t, err)
		require.NotEmpty(t, entries)
		assert.Equal(t, second, entries[len(entries)-1].Lsn)
		assert.Equal(t, cmd, entries[len(entries)-1].Data)
	})
}

func TestGetTruncatedIndex(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		index, err := store.getTruncatedLsn(ctx, 1)
		assert.Equal(t, uint64(0), index)
		assert.NoError(t, err)
		assert.NoError(t, store.getOrExtendTNLease(ctx, 1, 100))
		cmd := getTestUserEntry()
		_, err = store.append(ctx, 1, cmd)
		assert.NoError(t, err)
		assert.NoError(t, store.truncateLog(ctx, 1, 4))
		index, err = store.getTruncatedLsn(ctx, 1)
		assert.Equal(t, uint64(4), index)
		assert.NoError(t, err)
	}
	runStoreTest(t, fn)
}

func TestQueryLog(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		assert.NoError(t, store.getOrExtendTNLease(ctx, 1, 100))
		cmd := getTestUserEntry()
		_, err := store.append(ctx, 1, cmd)
		assert.NoError(t, err)
		entries, lsn, err := store.queryLog(ctx, 1, 4, math.MaxUint64)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(entries))
		assert.Equal(t, uint64(4), lsn)
		assert.Equal(t, entries[0].Data, cmd)
		// leaseholder ID update cmd at entry index 3
		entries, lsn, err = store.queryLog(ctx, 1, 3, math.MaxUint64)
		assert.NoError(t, err)
		assert.Equal(t, 2, len(entries))
		assert.Equal(t, uint64(3), lsn)
		assert.Equal(t, cmd, entries[1].Data)
		assert.Equal(t, pb.LeaseUpdate, entries[0].Type)
		assert.Equal(t, pb.UserRecord, entries[1].Type)

		// size limited
		_, err = store.append(ctx, 1, cmd)
		assert.NoError(t, err)
		entries, lsn, err = store.queryLog(ctx, 1, 4, 1)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(entries))
		assert.Equal(t, uint64(5), lsn)
		assert.Equal(t, entries[0].Data, cmd)
		// more log available
		entries, lsn, err = store.queryLog(ctx, 1, 5, 1)
		assert.NoError(t, err)
		assert.Equal(t, 1, len(entries))
		assert.Equal(t, uint64(5), lsn)
		assert.Equal(t, entries[0].Data, cmd)
	}
	runStoreTest(t, fn)
}

func proceedHAKeeperToRunning(t *testing.T, store *store) {
	t.Helper()
	require.True(t, store.cfg.DisableWorkers, "manual bootstrap requires exclusive HAKeeper ownership")
	state, err := store.getCheckerState()
	require.NoError(t, err)
	require.Equal(t, pb.HAKeeperCreated, state.State)

	nextIDByKey := map[string]uint64{"a": 1, "b": 2}
	require.NoError(t, store.setInitialClusterInfo(
		1, 1, 1, hakeeper.K8SIDRangeEnd+10, nextIDByKey, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = store.addLogStoreHeartbeat(ctx, store.getHeartbeatMessage())
	require.NoError(t, err)
	state, err = store.getCheckerState()
	require.NoError(t, err)
	require.Equal(t, pb.HAKeeperBootstrapping, state.State)
	require.Equal(t, hakeeper.K8SIDRangeEnd+10, state.NextId)
	require.Equal(t, nextIDByKey, state.NextIDByKey)

	isLeader, term, err := store.isLeaderHAKeeper()
	require.NoError(t, err)
	require.True(t, isLeader)
	require.NoError(t, store.bootstrap(term, state))
	state, err = store.getCheckerState()
	require.NoError(t, err)
	require.Equal(t, pb.HAKeeperBootstrapCommandsReceived, state.State)
	require.False(t, store.bootstrapCheckDeadline.IsZero())
	require.NotNil(t, store.bootstrapMgr)
	require.False(t, store.bootstrapMgr.CheckBootstrap(state.LogState))

	cmd, err := store.getCommandBatch(ctx, store.id())
	require.NoError(t, err)
	require.Len(t, cmd.Commands, 1)
	require.True(t, cmd.Commands[0].Bootstrapping)
	// Start the real replica; wait only for its asynchronous Raft readiness.
	service := &Service{store: store}
	service.handleStartReplica(cmd.Commands[0])
	require.Eventually(t, func() bool {
		_, err = store.addLogStoreHeartbeat(ctx, store.getHeartbeatMessage())
		require.NoError(t, err)
		state, err = store.getCheckerState()
		require.NoError(t, err)
		require.NoError(t, store.checkBootstrap(state))
		state, err = store.getCheckerState()
		require.NoError(t, err)
		return state.State == pb.HAKeeperRunning
	}, 10*time.Second, 10*time.Millisecond)
}

// test if the tickerForTaskSchedule can push forward these routine
func TestTickerForTaskSchedule(t *testing.T) {
	fn := func(t *testing.T, store *store, taskService taskservice.TaskService) {

		tickerCxt, tickerCancel := context.WithCancel(context.Background())
		tickerDone := make(chan struct{})
		defer func() {
			tickerCancel()
			<-tickerDone
		}()

		//do task schedule background
		go func() {
			defer close(tickerDone)
			store.tickerForTaskSchedule(
				tickerCxt,
				time.Millisecond*10,
				store.getCheckerStateFromLeader,
			)
		}()

		// making hakeeper state proceeds to running before test task schedule
		proceedHAKeeperToRunning(t, store)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		err := taskService.CreateAsyncTask(ctx, task.TaskMetadata{ID: "1234"})
		assert.NoError(t, err)

		cnUUID := uuid.New().String()
		cmd := pb.CNStoreHeartbeat{UUID: cnUUID}
		_, err = store.addCNStoreHeartbeat(ctx, cmd)
		assert.NoError(t, err)

		ticker := time.NewTicker(time.Millisecond * 100)
		defer ticker.Stop()
		timeout := time.NewTimer(time.Second * 10)
		defer timeout.Stop()

		for {
			select {
			case <-ticker.C:
				tasks, err := taskService.QueryAsyncTask(ctx, taskservice.WithTaskRunnerCond(taskservice.EQ, cnUUID))
				assert.NoError(t, err)
				if len(tasks) == 1 {
					return
				}

			case <-timeout.C:
				panic("task schedule timeout")
			}
		}

	}

	// Bootstrap is driven explicitly below. Keep the production HAKeeper
	// worker disabled so it cannot concurrently advance the same state machine
	// and ID allocator while this test is preparing the task-scheduling state.
	runManualHakeeperTaskServiceTest(t, 5*time.Second, fn)
}

func TestStoreCloseWaitsForTaskScheduleTicker(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce atomic.Bool
	var releaseOnce sync.Once
	releaseTicker := func() {
		releaseOnce.Do(func() { close(release) })
	}

	store := &store{
		cfg: Config{
			HAKeeperCheckInterval: toml.Duration{Duration: time.Millisecond},
		},
		stopper:       stopper.NewStopper("log-store-test"),
		tickerStopper: stopper.NewStopper("hakeeper-ticker-test"),
	}
	defer store.stopper.Stop()
	defer store.tickerStopper.Stop()
	defer releaseTicker()

	require.NoError(t, store.startTaskScheduleTicker(func() (*pb.CheckerState, uint64) {
		if enteredOnce.CompareAndSwap(false, true) {
			close(entered)
		}
		<-release
		return nil, 0
	}))

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("task schedule ticker did not enter checker state lookup")
	}

	closeResult := make(chan error, 1)
	go func() {
		closeResult <- store.close()
	}()

	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	probeTicker := time.NewTicker(time.Millisecond)
	defer probeTicker.Stop()
	for {
		err := store.tickerStopper.RunNamedTask(
			"close-admission-probe",
			func(context.Context) {},
		)
		if err != nil {
			require.ErrorIs(t, err, stopper.ErrUnavailable)
			break
		}
		select {
		case <-probeTicker.C:
		case <-deadline.C:
			t.Fatal("store close did not stop ticker task admission")
		}
	}

	select {
	case err := <-closeResult:
		require.NoError(t, err)
		t.Fatal("store close returned while task schedule ticker was still running")
	default:
	}

	releaseTicker()
	select {
	case err := <-closeResult:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("store close did not return after task schedule ticker exited")
	}
}

func TestHAKeeperTick(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		assert.NoError(t, store.startHAKeeperReplica(1, peers, false))
		store.hakeeperTick()
	}
	runStoreTest(t, fn)
}

func TestAddScheduleCommands(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		require.NoError(t, store.startHAKeeperReplica(1, peers, false))
		var term uint64
		require.Eventually(t, func() bool {
			leader, currentTerm, err := store.isLeaderHAKeeper()
			if err != nil || !leader || currentTerm == 0 {
				return false
			}
			term = currentTerm
			return true
		}, 5*time.Second, 10*time.Millisecond)
		// Exercise queue admission after the leader has published its policy.
		store.hakeeperTick()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		state, err := store.readCheckerState(ctx, &hakeeper.StateQuery{Scheduling: true})
		require.NoError(t, err)
		require.Equal(t, term, state.LogStoreTimeoutPolicyTerm)
		sc1 := pb.ScheduleCommand{
			UUID: "uuid1",
			ConfigChange: &pb.ConfigChange{
				Replica: pb.Replica{
					ShardID: 1,
				},
			},
		}
		sc2 := pb.ScheduleCommand{
			UUID:        "uuid2",
			ServiceType: pb.TNService,
			ConfigChange: &pb.ConfigChange{
				ChangeType: pb.StartReplica,
				Replica: pb.Replica{
					ShardID: 2,
				},
			},
		}
		sc3 := pb.ScheduleCommand{
			UUID: "uuid1",
			ConfigChange: &pb.ConfigChange{
				Replica: pb.Replica{
					ShardID: 3,
				},
			},
		}
		wakeup := make(chan struct{}, 1)
		store.tnWakeup = wakeup
		cmds := []pb.ScheduleCommand{sc1, sc2, sc3}
		canceled, stop := context.WithCancel(ctx)
		stop()
		require.Error(t, store.addScheduleCommands(canceled, term, cmds))
		require.Empty(t, wakeup)
		require.NoError(t, store.addScheduleCommands(ctx, term, cmds))
		require.Len(t, wakeup, 1)
		cb, err := store.getCommandBatch(ctx, "uuid1")
		require.NoError(t, err)
		assert.Equal(t, []pb.ScheduleCommand{sc1, sc3}, cb.Commands)
		cb, err = store.getCommandBatch(ctx, "uuid2")
		require.NoError(t, err)
		assert.Equal(t, []pb.ScheduleCommand{sc2}, cb.Commands)
	}
	runStoreTest(t, fn)
}

func TestGetHeartbeatMessage(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		assert.NoError(t, store.startReplica(10, 1, peers, false))
		assert.NoError(t, store.startHAKeeperReplica(1, peers, false))

		for i := 0; i < 5000; i++ {
			m := store.getHeartbeatMessage()
			if len(m.Replicas) != 3 {
				time.Sleep(time.Millisecond)
			} else {
				return
			}
		}
		t.Fatalf("failed to get all replicas details from heartbeat message")
	}
	runStoreTest(t, fn)
}

func TestAddHeartbeat(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		require.NoError(t, store.startHAKeeperReplica(1, peers, false))
		// Startup is asynchronous. Establish applied readiness separately from
		// the independent one-second budget for each heartbeat below.
		func() {
			ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
			defer cancel()
			ready, err := store.waitHAKeeperLeaderReady(ctx, testIOTimeout)
			require.NoError(t, err)
			require.True(t, ready)
			_, err = store.getCheckerStateWithContext(ctx)
			require.NoError(t, err)
		}()

		m := store.getHeartbeatMessage()
		func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := store.addLogStoreHeartbeat(ctx, m)
			require.NoError(t, err)
		}()

		cnMsg := pb.CNStoreHeartbeat{
			UUID:           store.id(),
			ServiceAddress: "cn-service",
		}
		func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := store.addCNStoreHeartbeat(ctx, cnMsg)
			require.NoError(t, err)
		}()

		tnMsg := pb.TNStoreHeartbeat{
			UUID:   store.id(),
			Shards: make([]pb.TNShardInfo, 0),
		}
		tnMsg.Shards = append(tnMsg.Shards, pb.TNShardInfo{ShardID: 2, ReplicaID: 3})
		func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := store.addTNStoreHeartbeat(ctx, tnMsg)
			require.NoError(t, err)
		}()

		proxyMsg := pb.ProxyHeartbeat{
			UUID:          store.id(),
			ListenAddress: "proxy-listen",
		}
		func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := store.addProxyHeartbeat(ctx, proxyMsg)
			require.NoError(t, err)
		}()

		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		state, err := store.getCheckerStateWithContext(ctx)
		require.NoError(t, err)
		logInfo, ok := state.LogState.Stores[m.UUID]
		require.True(t, ok)
		assert.Equal(t, m.ServiceAddress, logInfo.ServiceAddress)
		assert.Equal(t, m.RaftAddress, logInfo.RaftAddress)
		assert.Equal(t, m.GossipAddress, logInfo.GossipAddress)
		assert.Equal(t, m.StoreIncarnation, logInfo.StoreIncarnation)
		require.Len(t, logInfo.Replicas, len(m.Replicas))
		for i := range m.Replicas {
			// Protobuf round trips normalize empty maps to nil.
			assert.True(t, proto.Equal(&m.Replicas[i], &logInfo.Replicas[i]), "replica %d", i)
		}
		cnInfo, ok := state.CNState.Stores[cnMsg.UUID]
		require.True(t, ok)
		assert.Equal(t, cnMsg.ServiceAddress, cnInfo.ServiceAddress)
		assert.Equal(t, metadata.WorkState_Working, cnInfo.WorkState)
		tnInfo, ok := state.TNState.Stores[tnMsg.UUID]
		require.True(t, ok)
		assert.Equal(t, tnMsg.Shards, tnInfo.Shards)
		proxyInfo, ok := state.ProxyState.Stores[proxyMsg.UUID]
		require.True(t, ok)
		assert.Equal(t, proxyMsg.UUID, proxyInfo.UUID)
		assert.Equal(t, proxyMsg.ListenAddress, proxyInfo.ListenAddress)
	}
	runStoreTest(t, fn)
}

func TestAddReplicaRejectedForInvalidCCI(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		err := store.addReplica(1, 100, uuid.New().String(), 0)
		assert.Equal(t, dragonboat.ErrRejected, err)
	}
	runStoreTest(t, fn)
}

func TestAddNonVotingReplicaRejectedForInvalidCCI(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		err := store.addNonVotingReplica(1, 100, uuid.New().String(), 0)
		assert.Equal(t, dragonboat.ErrRejected, err)
	}
	runStoreTest(t, fn)
}

func TestAddReplica(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		for {
			_, _, ok, err := store.nh.GetLeaderID(1)
			require.NoError(t, err)
			if ok {
				break
			}
			time.Sleep(time.Millisecond)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		m, err := store.nh.SyncGetShardMembership(ctx, 1)
		require.NoError(t, err)
		err = store.addReplica(1, 100, uuid.New().String(), m.ConfigChangeID)
		assert.NoError(t, err)
		hb := store.getHeartbeatMessage()
		assert.Equal(t, 2, len(hb.Replicas[0].Replicas))
	}
	runStoreTest(t, fn)
}

func TestAddNonVotingReplica(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		for {
			_, _, ok, err := store.nh.GetLeaderID(1)
			require.NoError(t, err)
			if ok {
				break
			}
			time.Sleep(time.Millisecond)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		m, err := store.nh.SyncGetShardMembership(ctx, 1)
		require.NoError(t, err)
		err = store.addNonVotingReplica(1, 100, uuid.New().String(), m.ConfigChangeID)
		assert.NoError(t, err)
		hb := store.getHeartbeatMessage()
		assert.Equal(t, 1, len(hb.Replicas[0].Replicas))
		assert.Equal(t, 1, len(hb.Replicas[0].NonVotingReplicas))
	}
	runStoreTest(t, fn)
}

func getTestStores() (*store, *store, error) {
	cfg1 := DefaultConfig()
	cfg1.UUID = uuid.NewString()
	cfg1.FS = vfs.NewStrictMem()
	cfg1.DeploymentID = 1
	cfg1.RTTMillisecond = 5
	cfg1.DataDir = "data-1"
	cfg1.LogServicePort = 9001
	cfg1.RaftPort = 9002
	cfg1.GossipPort = 9011
	cfg1.GossipSeedAddresses = []string{"127.0.0.1:9011", "127.0.0.1:9012"}
	store1, err := newLogStore(cfg1, nil, nil, runtime.DefaultRuntime(), nil)
	if err != nil {
		return nil, nil, err
	}
	cfg2 := DefaultConfig()
	cfg2.UUID = uuid.NewString()
	cfg2.FS = vfs.NewStrictMem()
	cfg2.DeploymentID = 1
	cfg2.RTTMillisecond = 5
	cfg2.DataDir = "data-1"
	cfg2.LogServicePort = 9006
	cfg2.RaftPort = 9007
	cfg2.GossipPort = 9012
	cfg2.GossipSeedAddresses = []string{"127.0.0.1:9011", "127.0.0.1:9012"}
	store2, err := newLogStore(cfg2, nil, nil, runtime.DefaultRuntime(), nil)
	if err != nil {
		return nil, nil, err
	}

	peers1 := make(map[uint64]dragonboat.Target)
	peers1[1] = store1.nh.ID()
	peers1[2] = store2.nh.ID()
	if err := store1.startReplica(1, 1, peers1, false); err != nil {
		return nil, nil, err
	}
	peers2 := make(map[uint64]dragonboat.Target)
	peers2[1] = store1.nh.ID()
	peers2[2] = store2.nh.ID()
	if err := store2.startReplica(1, 2, peers2, false); err != nil {
		return nil, nil, err
	}

	for i := 0; i <= 30000; i++ {
		leaderID, _, ok, err := store1.nh.GetLeaderID(1)
		if err != nil {
			return nil, nil, err
		}
		if ok && leaderID == 1 {
			break
		}
		if ok && leaderID != 1 {
			if err := store1.requestLeaderTransfer(1, 1); err != nil {
				runtime.DefaultRuntime().Logger().Error("failed to transfer leader")
			}
		}
		time.Sleep(time.Millisecond)
		if i == 30000 {
			panic("failed to have leader elected in 30 seconds")
		}
	}
	return store1, store2, nil
}

func TestRemoveReplica(t *testing.T) {
	store1, store2, err := getTestStores()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, store1.close())
		require.NoError(t, store2.close())
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for {
		m, err := store1.nh.SyncGetShardMembership(ctx, 1)
		if err == dragonboat.ErrShardNotReady {
			time.Sleep(time.Millisecond)
			continue
		}
		require.NoError(t, err)
		require.NoError(t, store1.removeReplica(1, 2, m.ConfigChangeID))
		return
	}
}

func TestStopReplicaCanResetHAKeeperReplicaID(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		assert.NoError(t, store.startHAKeeperReplica(1, peers, false))
		assert.Equal(t, uint64(1), atomic.LoadUint64(&store.haKeeperReplicaID))
		assert.NoError(t, store.stopReplica(hakeeper.DefaultHAKeeperShardID, 1))
		assert.Equal(t, uint64(0), atomic.LoadUint64(&store.haKeeperReplicaID))
	}
	runStoreTest(t, fn)
}

func TestHAKeeperTickerSurvivesReplicaRestart(t *testing.T) {
	for _, nonVoting := range []bool{false, true} {
		t.Run(fmt.Sprintf("non-voting=%t", nonVoting), func(t *testing.T) {
			defer leaktest.AfterTest(t)()
			logger, logs := captureLogger()
			var cfg Config
			genCfg := func() Config {
				cfg = getStoreTestConfig()
				return cfg
			}
			defer func() { vfs.ReportLeakedFD(cfg.FS, t) }()
			s, err := newLogStoreWithRetry(genCfg, func() taskservice.TaskService { return nil }, nil,
				runtime.NewRuntime(metadata.ServiceType_LOG, "test", logger), nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, s.close()) }()
			// Concurrent admissions before any local HAKeeper replica exists
			// must still create exactly one store-owned driver.
			var wg sync.WaitGroup
			errs := make(chan error, 8)
			for i := 0; i < cap(errs); i++ {
				wg.Go(func() { errs <- s.startHAKeeperTicker() })
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}
			start := s.startHAKeeperReplica
			if nonVoting {
				start = s.startHAKeeperNonVotingReplica
			}
			members := map[uint64]dragonboat.Target{1: s.id()}
			if nonVoting {
				members = nil // Non-voting replicas join an existing membership.
			}
			require.NoError(t, start(1, members, nonVoting))
			for generation := 0; generation < 2; generation++ {
				if !nonVoting {
					// The same store-owned ticker must still advance the replicated
					// clock after the replica has been stopped and resumed.
					var initialTick uint64
					require.Eventually(t, func() bool {
						state, err := s.getCheckerState()
						if err != nil {
							return false
						}
						initialTick = state.Tick
						return true
					}, 10*time.Second, 10*time.Millisecond)
					require.Eventually(t, func() bool {
						state, err := s.getCheckerState()
						return err == nil && state.Tick > initialTick
					}, 10*time.Second, 10*time.Millisecond)
				}
				if generation == 0 {
					require.NoError(t, s.stopReplica(hakeeper.DefaultHAKeeperShardID, 1))
					require.Zero(t, atomic.LoadUint64(&s.haKeeperReplicaID))
					// Dragonboat offloads stopped replicas asynchronously. Only
					// ErrShardAlreadyExist is a readiness condition for resuming.
					require.Eventually(t, func() bool {
						err := start(1, nil, false)
						if err == dragonboat.ErrShardAlreadyExist {
							return false
						}
						require.NoError(t, err)
						return true
					}, 10*time.Second, 10*time.Millisecond)
				}
			}
			// Join every admitted worker before counting entries, including
			// a worker whose goroutine had not yet been scheduled at shutdown.
			s.tickerStopper.Stop()
			require.Equal(t, 1, logs.FilterMessage("HAKeeper ticker started").Len())
		})
	}
}

func TestHAKeeperTickerRejectsStartupAfterShutdown(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("disabled=%t", disabled), func(t *testing.T) {
			s := &store{tickerStopper: stopper.NewStopper("test-hakeeper-admission")}
			s.cfg.DisableWorkers = disabled
			s.tickerStopper.Stop()
			var wg sync.WaitGroup
			errs := make(chan error, 8)
			for i := 0; i < cap(errs); i++ {
				wg.Go(func() { errs <- s.startHAKeeperTicker() })
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				if disabled {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, stopper.ErrUnavailable)
				}
			}
		})
	}
}

func hasShard(s *store, shardID uint64) bool {
	hb := s.getHeartbeatMessage()
	for _, info := range hb.Replicas {
		if info.ShardID == shardID {
			return true
		}
	}
	return false
}

func hasReplica(s *store, shardID uint64, replicaID uint64) bool {
	hb := s.getHeartbeatMessage()
	for _, info := range hb.Replicas {
		if info.ShardID == shardID {
			for r := range info.Replicas {
				if r == replicaID {
					return true
				}
			}
		}
	}
	return false
}

func hasNonVotingReplica(s *store, shardID uint64, replicaID uint64) bool {
	hb := s.getHeartbeatMessage()
	for _, info := range hb.Replicas {
		if info.ShardID == shardID {
			for r := range info.NonVotingReplicas {
				if r == replicaID {
					return true
				}
			}
		}
	}
	return false
}

func mustHaveReplica(t *testing.T,
	s *store, shardID uint64, replicaID uint64) {
	for i := 0; i < 100; i++ {
		if hasReplica(s, shardID, replicaID) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("failed to locate the replica")
}

func mustHaveNonVotingReplica(t *testing.T,
	s *store, shardID uint64, replicaID uint64) {
	for i := 0; i < 100; i++ {
		if hasNonVotingReplica(s, shardID, replicaID) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("failed to locate the replica")
}

func TestUpdateCNLabel(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		assert.NoError(t, store.startHAKeeperReplica(1, peers, false))

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		uuid := "uuid1"
		label := pb.CNStoreLabel{
			UUID: uuid,
			Labels: map[string]metadata.LabelList{
				"account": {Labels: []string{"a", "b"}},
				"role":    {Labels: []string{"1", "2"}},
			},
		}
		err := store.updateCNLabel(ctx, label)
		assert.EqualError(t, err, fmt.Sprintf("internal error: CN [%s] does not exist", uuid))

		// begin heartbeat to add CN store.
		hb := pb.CNStoreHeartbeat{
			UUID: uuid,
		}
		_, err = store.addCNStoreHeartbeat(ctx, hb)
		assert.NoError(t, err)

		label = pb.CNStoreLabel{
			UUID: uuid,
			Labels: map[string]metadata.LabelList{
				"account": {Labels: []string{"a", "b"}},
				"role":    {Labels: []string{"1", "2"}},
			},
		}
		err = store.updateCNLabel(ctx, label)
		assert.NoError(t, err)

		state, err := store.getCheckerState()
		assert.NoError(t, err)
		assert.NotEmpty(t, state)
		info, ok1 := state.CNState.Stores[uuid]
		assert.True(t, ok1)
		labels1, ok2 := info.Labels["account"]
		assert.True(t, ok2)
		assert.Equal(t, labels1.Labels, []string{"a", "b"})
		labels2, ok3 := info.Labels["role"]
		assert.True(t, ok3)
		assert.Equal(t, labels2.Labels, []string{"1", "2"})

		label = pb.CNStoreLabel{
			UUID: uuid,
			Labels: map[string]metadata.LabelList{
				"account": {Labels: []string{"a", "b"}},
			},
		}
		err = store.updateCNLabel(ctx, label)
		assert.NoError(t, err)

		state, err = store.getCheckerState()
		assert.NoError(t, err)
		assert.NotEmpty(t, state)
		info, ok1 = state.CNState.Stores[uuid]
		assert.True(t, ok1)
		labels1, ok2 = info.Labels["account"]
		assert.True(t, ok2)
		assert.Equal(t, labels1.Labels, []string{"a", "b"})
		_, ok3 = info.Labels["role"]
		assert.False(t, ok3)

		// The preflight read belongs to the mutation's caller budget too.
		// An unknown CN distinguishes a detached read (missing-CN error or
		// successful no-op deletion) from rejection of the expired request.
		expired, cancelExpired := context.WithDeadline(context.Background(), time.Unix(1, 0))
		defer cancelExpired()
		for _, tc := range []struct {
			name string
			run  func(context.Context) error
		}{
			{"label", func(ctx context.Context) error {
				return store.updateCNLabel(ctx, pb.CNStoreLabel{UUID: "missing-cn"})
			}},
			{"work_state", func(ctx context.Context) error {
				return store.updateCNWorkState(ctx, pb.CNWorkState{UUID: "missing-cn"})
			}},
			{"patch", func(ctx context.Context) error {
				return store.patchCNStore(ctx, pb.CNStateLabel{UUID: "missing-cn"})
			}},
			{"delete", func(ctx context.Context) error {
				return store.deleteCNStore(ctx, pb.DeleteCNStore{StoreID: "missing-cn"})
			}},
		} {
			t.Run("expired_"+tc.name, func(t *testing.T) {
				require.ErrorIs(t, tc.run(expired), dragonboat.ErrInvalidDeadline)
			})
		}
	}
	runStoreTest(t, fn)
}

func TestUpdateCNWorkState(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		assert.NoError(t, store.startHAKeeperReplica(1, peers, false))

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		uuid := "uuid1"
		workState := pb.CNWorkState{
			UUID:  uuid,
			State: metadata.WorkState_Working,
		}
		err := store.updateCNWorkState(ctx, workState)
		assert.EqualError(t, err, fmt.Sprintf("internal error: CN [%s] does not exist", uuid))

		// begin heartbeat to add CN store.
		hb := pb.CNStoreHeartbeat{
			UUID: uuid,
		}
		_, err = store.addCNStoreHeartbeat(ctx, hb)
		assert.NoError(t, err)

		err = store.updateCNWorkState(ctx, workState)
		assert.NoError(t, err)

		state, err := store.getCheckerState()
		assert.NoError(t, err)
		assert.NotEmpty(t, state)
		info, ok1 := state.CNState.Stores[uuid]
		assert.True(t, ok1)
		assert.Equal(t, metadata.WorkState_Working, info.WorkState)

		workState = pb.CNWorkState{
			UUID:  uuid,
			State: metadata.WorkState_Draining,
		}
		err = store.updateCNWorkState(ctx, workState)
		assert.NoError(t, err)

		state, err = store.getCheckerState()
		assert.NoError(t, err)
		assert.NotEmpty(t, state)
		info, ok1 = state.CNState.Stores[uuid]
		assert.True(t, ok1)
		assert.Equal(t, metadata.WorkState_Draining, info.WorkState)

		workState = pb.CNWorkState{
			UUID:  uuid,
			State: metadata.WorkState_Working,
		}
		err = store.updateCNWorkState(ctx, workState)
		assert.NoError(t, err)

		state, err = store.getCheckerState()
		assert.NoError(t, err)
		assert.NotEmpty(t, state)
		info, ok1 = state.CNState.Stores[uuid]
		assert.True(t, ok1)
		assert.Equal(t, metadata.WorkState_Working, info.WorkState)
	}
	runStoreTest(t, fn)
}

func TestPatchCNStore(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		assert.NoError(t, store.startHAKeeperReplica(1, peers, false))

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		uuid := "uuid1"
		stateLabel := pb.CNStateLabel{
			UUID:  uuid,
			State: metadata.WorkState_Working,
			Labels: map[string]metadata.LabelList{
				"account": {Labels: []string{"a", "b"}},
				"role":    {Labels: []string{"1", "2"}},
			},
		}
		err := store.patchCNStore(ctx, stateLabel)
		assert.EqualError(t, err, fmt.Sprintf("internal error: CN [%s] does not exist", uuid))

		// begin heartbeat to add CN store.
		hb := pb.CNStoreHeartbeat{
			UUID: uuid,
		}
		_, err = store.addCNStoreHeartbeat(ctx, hb)
		assert.NoError(t, err)

		err = store.patchCNStore(ctx, stateLabel)
		assert.NoError(t, err)

		state, err := store.getCheckerState()
		assert.NoError(t, err)
		assert.NotEmpty(t, state)
		info, ok1 := state.CNState.Stores[uuid]
		assert.True(t, ok1)
		assert.Equal(t, metadata.WorkState_Working, info.WorkState)
		labels1, ok2 := info.Labels["account"]
		assert.True(t, ok2)
		assert.Equal(t, labels1.Labels, []string{"a", "b"})
		labels2, ok3 := info.Labels["role"]
		assert.True(t, ok3)
		assert.Equal(t, labels2.Labels, []string{"1", "2"})

		stateLabel = pb.CNStateLabel{
			UUID:  uuid,
			State: metadata.WorkState_Draining,
		}
		err = store.patchCNStore(ctx, stateLabel)
		assert.NoError(t, err)

		state, err = store.getCheckerState()
		assert.NoError(t, err)
		assert.NotEmpty(t, state)
		info, ok1 = state.CNState.Stores[uuid]
		assert.True(t, ok1)
		assert.Equal(t, metadata.WorkState_Draining, info.WorkState)
		labels1, ok2 = info.Labels["account"]
		assert.True(t, ok2)
		assert.Equal(t, labels1.Labels, []string{"a", "b"})
		labels2, ok3 = info.Labels["role"]
		assert.True(t, ok3)
		assert.Equal(t, labels2.Labels, []string{"1", "2"})

		stateLabel = pb.CNStateLabel{
			UUID: uuid,
			Labels: map[string]metadata.LabelList{
				"account": {Labels: []string{"a", "b"}},
			},
		}
		err = store.patchCNStore(ctx, stateLabel)
		assert.NoError(t, err)

		state, err = store.getCheckerState()
		assert.NoError(t, err)
		assert.NotEmpty(t, state)
		info, ok1 = state.CNState.Stores[uuid]
		assert.True(t, ok1)
		assert.Equal(t, metadata.WorkState_Working, info.WorkState)
		labels1, ok2 = info.Labels["account"]
		assert.True(t, ok2)
		assert.Equal(t, labels1.Labels, []string{"a", "b"})
		_, ok3 = info.Labels["role"]
		assert.False(t, ok3)
	}
	runStoreTest(t, fn)
}

func TestDeleteCNStore(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		assert.NoError(t, store.startHAKeeperReplica(1, peers, false))

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		uuid := "uuid1"
		hb := pb.CNStoreHeartbeat{
			UUID: uuid,
		}
		_, err := store.addCNStoreHeartbeat(ctx, hb)
		assert.NoError(t, err)
		state, err := store.getCheckerState()
		assert.NoError(t, err)
		assert.NotEmpty(t, state)
		assert.Equal(t, 1, len(state.CNState.Stores))
		_, ok := state.CNState.Stores[uuid]
		assert.Equal(t, true, ok)

		cnStore := pb.DeleteCNStore{
			StoreID: uuid,
		}
		err = store.deleteCNStore(ctx, cnStore)
		assert.NoError(t, err)

		state, err = store.getCheckerState()
		assert.NoError(t, err)
		assert.NotEmpty(t, state)
		assert.NoError(t, err)
		assert.NotEmpty(t, state)
		assert.Equal(t, 0, len(state.CNState.Stores))
	}
	runStoreTest(t, fn)
}

func TestManagedHAKeeperClient_UpdateNonVotingReplicaNum(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		assert.NoError(t, store.startHAKeeperReplica(1, peers, false))

		ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
		defer cancel()
		var num uint64 = 5
		err := store.updateNonVotingReplicaNum(ctx, num)
		assert.NoError(t, err)

		state, err := store.getCheckerState()
		assert.NoError(t, err)
		assert.Equal(t, num, state.NonVotingReplicaNum)
	}
	runStoreTest(t, fn)
}

func TestManagedHAKeeperClient_UpdateNonVotingLocality(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		assert.NoError(t, store.startHAKeeperReplica(1, peers, false))

		ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
		defer cancel()
		locality := pb.Locality{
			Value: map[string]string{
				"k1": "v1",
				"k2": "v2",
			},
		}
		err := store.updateNonVotingLocality(ctx, locality)
		assert.NoError(t, err)

		state, err := store.getCheckerState()
		assert.NoError(t, err)
		assert.Equal(t, locality, state.NonVotingLocality)
	}
	runStoreTest(t, fn)
}

func TestGetLatestLsn(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		index, err := store.getLatestLsn(ctx, 1)
		assert.Equal(t, uint64(0), index)
		assert.NoError(t, err)
		assert.NoError(t, store.getOrExtendTNLease(ctx, 1, 100))
		cmd := getTestUserEntry()
		_, err = store.append(ctx, 1, cmd)
		assert.NoError(t, err)
		index, err = store.getLatestLsn(ctx, 1)
		assert.Equal(t, uint64(4), index)
		assert.NoError(t, err)
	}
	runStoreTest(t, fn)
}

func TestRequiredLsn(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		assert.NoError(t, store.getOrExtendTNLease(ctx, 1, 100))
		cmd := getTestUserEntry()
		func() {
			ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout*5)
			defer cancel()
			for i := 0; i < 10; i++ {
				_, err := store.append(ctx, 1, cmd)
				assert.NoError(t, err)
			}
		}()
		assert.NoError(t, store.setRequiredLsn(ctx, 1, 8))
		lsn, err := store.getRequiredLsn(ctx, 1)
		assert.NoError(t, err)
		assert.Equal(t, uint64(8), lsn)

		assert.NoError(t, store.setRequiredLsn(ctx, 1, 800))
		lsn, err = store.getRequiredLsn(ctx, 1)
		assert.NoError(t, err)
		assert.Equal(t, uint64(800), lsn)
	}
	runStoreTest(t, fn)
}

func TestWaitHAKeeperLeaderReady(t *testing.T) {
	runStoreTest(t, func(t *testing.T, store *store) {
		// runStoreTest closes the real NodeHost before test cleanups run.
		t.Cleanup(func() {
			ready, err := store.waitHAKeeperLeaderReady(context.Background(), 0)
			require.ErrorIs(t, err, dragonboat.ErrClosed)
			require.False(t, ready)
		})
		// A missing local shard is an error, not an election to wait for.
		ready, err := store.waitHAKeeperLeaderReady(context.Background(), 0)
		require.ErrorIs(t, err, dragonboat.ErrShardNotFound)
		require.False(t, ready)
		// State assertions retain the same missing-shard failure as full reads.
		func() {
			ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
			defer cancel()
			for _, query := range []*hakeeper.StateQuery{{}, {StateOnly: true}} {
				state, err := store.readCheckerState(ctx, query)
				require.ErrorIs(t, err, dragonboat.ErrShardNotFound)
				require.Equal(t, &pb.CheckerState{}, state)
			}
		}()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		ready, err = store.waitHAKeeperLeaderReady(ctx, 0)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, ready)

		peers := map[uint64]dragonboat.Target{1: store.id()}
		require.NoError(t, store.startHAKeeperReplica(1, peers, false))
		ctx, cancel = context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		ready, err = store.waitHAKeeperLeaderReady(ctx, testIOTimeout)
		require.NoError(t, err)
		require.True(t, ready)
		// Once elected, a zero wait budget still observes the ready leader.
		ready, err = store.waitHAKeeperLeaderReady(ctx, 0)
		require.NoError(t, err)
		require.True(t, ready)
	})
}

func TestWaitHAKeeperLeaderReadyWithoutQuorum(t *testing.T) {
	runStoreTest(t, func(t *testing.T, s *store) {
		// Only one of three members runs: no scheduling timing can elect it.
		peers := map[uint64]dragonboat.Target{1: s.id(), 2: uuid.NewString(), 3: uuid.NewString()}
		require.NoError(t, s.startHAKeeperReplica(1, peers, false))
		ready, err := s.waitHAKeeperLeaderReady(context.Background(), time.Millisecond)
		require.NoError(t, err)
		require.False(t, ready)
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		defer cancel()
		ready, err = s.waitHAKeeperLeaderReady(ctx, testIOTimeout)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.False(t, ready)
	})
}

func TestGetLeaderID(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		assert.NoError(t, store.getOrExtendTNLease(ctx, 1, 100))
		leaderID, err := store.leaderID(1)
		assert.NoError(t, err)
		assert.Equal(t, uint64(2), leaderID)
	}
	runStoreTest(t, fn)
}

func TestRequiredLsnResetRejectsOldLeaderBeforeNewClaim(t *testing.T) {
	store1, store2, err := getTestStores()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, store1.close())
		require.NoError(t, store2.close())
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	leaderID, term, err := store1.leaderState(1)
	require.NoError(t, err)
	require.Equal(t, uint64(1), leaderID)
	require.NoError(t, store1.claimRequiredLsn(ctx, 1, 0, 0, 11, term, leaderID))
	require.NoError(t, store1.setRequiredLsnIfCurrent(ctx, 1, 100, 0, 1, 11))
	var lastTransfer time.Time
	require.Eventually(t, func() bool {
		id, currentTerm, leaderErr := store2.leaderState(1)
		if leaderErr == nil && id == 2 && currentTerm > term {
			return true
		}
		if time.Since(lastTransfer) >= time.Second {
			if leaderID, _, err := store1.leaderState(1); err == nil && leaderID == 1 {
				_ = store1.requestLeaderTransfer(1, 2)
			}
			lastTransfer = time.Now()
		}
		return false
	}, 20*time.Second, 10*time.Millisecond)
	// The old owner and revision still match: only the new Raft term may
	// reject this reset before the new DataSync worker claims an owner.
	require.Error(t, store2.setRequiredLsnIfCurrent(ctx, 1, 0, 100, 2, 11))
	// A proposal admitted before the leader changed can reach apply after the
	// RPC precheck. Exercise the committed-entry fence directly as well.
	session := store2.nh.GetNoOPSession(1)
	result, err := store2.propose(ctx, session, getSetRequiredLsnIfCurrentCmd(0, 100, 2, 11))
	require.NoError(t, err)
	require.NotZero(t, result.Value)
	result, err = store2.propose(ctx, session, getClaimRequiredLsnCmd(100, 2, 12, term, leaderID))
	require.NoError(t, err)
	require.NotZero(t, result.Value)
	state, err := store2.getRequiredLsnState(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(100), state.lsn)
	require.Equal(t, uint64(2), state.revision)
	newLeaderID, newTerm, err := store2.leaderState(1)
	require.NoError(t, err)
	require.Equal(t, uint64(2), newLeaderID)
	require.Greater(t, newTerm, term)
	require.NoError(t, store2.claimRequiredLsn(ctx, 1, 100, 2, 22, newTerm, newLeaderID))
	require.NoError(t, store2.setRequiredLsnIfCurrent(ctx, 1, 0, 100, 3, 22))
	state, err = store2.getRequiredLsnState(ctx, 1)
	require.NoError(t, err)
	require.Zero(t, state.lsn)
	require.Equal(t, uint64(4), state.revision)
}

func TestRequiredLsnTermAfterSnapshotAndRestart(t *testing.T) {
	defer leaktest.AfterTest(t)()
	cfg := getStoreTestConfig()
	cfg.FS = vfs.Default
	cfg.DataDir = t.TempDir()
	cfg.SnapshotExportDir = t.TempDir()
	genCfg := func() Config { return cfg }
	store, err := getTestStore(genCfg, true, nil)
	require.NoError(t, err)
	defer func() {
		if store != nil {
			require.NoError(t, store.close())
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var leader, term uint64
	waitForLeader := func() {
		require.Eventually(t, func() bool {
			var err error
			leader, term, err = store.leaderState(1)
			return err == nil && leader == 2 && term != 0
		}, testIOTimeout, 10*time.Millisecond)
	}
	waitForLeader()
	require.NoError(t, store.claimRequiredLsn(ctx, 1, 0, 0, 11, term, leader))
	snapshotIndex, err := store.nh.SyncRequestSnapshot(ctx, 1, dragonboat.SnapshotOption{})
	require.NoError(t, err)
	require.NoError(t, store.setRequiredLsnIfCurrent(ctx, 1, 100, 0, 1, 11))
	lastIndex, err := store.getLatestLsn(ctx, 1)
	require.NoError(t, err)
	require.Greater(t, lastIndex, snapshotIndex)
	require.NoError(t, store.close())
	store = nil

	store, err = getTestStore(genCfg, false, nil)
	require.NoError(t, err)
	require.NoError(t, store.startReplica(1, 2, nil, false))
	waitForLeader()
	state, err := store.getRequiredLsnState(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(100), state.lsn)
	require.Equal(t, uint64(2), state.revision)
	require.Equal(t, uint64(11), state.owner)
	// The saved owner belongs to the earlier term; a new leader must claim it.
	require.NoError(t, store.claimRequiredLsn(ctx, 1, 100, 2, 22, term, leader))
	require.NoError(t, store.setRequiredLsnIfCurrent(ctx, 1, 0, 100, 3, 22))
}

func TestAddLogShard(t *testing.T) {
	fn := func(t *testing.T, store *store) {
		peers := make(map[uint64]dragonboat.Target)
		peers[1] = store.id()
		assert.NoError(t, store.startHAKeeperReplica(1, peers, false))

		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()

		assert.NoError(t, store.addLogShard(ctx, pb.AddLogShard{
			ShardID: 1,
		}))
		state, err := store.getCheckerState()
		assert.NoError(t, err)
		assert.Equal(t, 1, len(state.LogState.Shards))
	}
	runStoreTest(t, fn)
}

func TestCheckHealth(t *testing.T) {
	defer leaktest.AfterTest(t)()

	checkFn := func(startHAKeeper, heartbeat, tickTimeout, ok bool) func(*testing.T, *store) {
		return func(t *testing.T, store *store) {
			store.cfg.HAKeeperConfig.LogStoreTimeout = toml.Duration{Duration: time.Second * 2}
			if startHAKeeper {
				peers := make(map[uint64]dragonboat.Target)
				peers[1] = store.id()
				assert.NoError(t, store.startHAKeeperReplica(1, peers, false))
				store.hakeeperTick()
				if heartbeat {
					ctx, cancel := context.WithTimeout(context.Background(), time.Second*2)
					defer cancel()
					_, err := store.addLogStoreHeartbeat(ctx, store.getHeartbeatMessage())
					assert.NoError(t, err)
				}
				if tickTimeout {
					for i := 0; i < 30; i++ {
						store.hakeeperTick()
					}
				}
			}

			if !ok {
				require.Error(t, store.checkHealth(1))
				return
			}
			require.Eventually(t, func() bool {
				return store.checkHealth(1) == nil
			}, time.Second, 10*time.Millisecond)
		}
	}

	t.Run("hakeeper not start", func(t *testing.T) {
		var cfg Config
		genCfg := func() Config {
			cfg = getStoreTestConfig()
			return cfg
		}
		defer vfs.ReportLeakedFD(cfg.FS, t)
		store, err := getTestStore(genCfg, false, nil)
		assert.NoError(t, err)
		defer func() {
			assert.NoError(t, store.close())
		}()
		checkFn(false, true, false, false)(t, store)
	})

	t.Run("log store no heartbeat", func(t *testing.T) {
		var cfg Config
		genCfg := func() Config {
			cfg = getStoreTestConfig()
			return cfg
		}
		defer vfs.ReportLeakedFD(cfg.FS, t)
		store, err := getTestStore(genCfg, false, nil)
		assert.NoError(t, err)
		defer func() {
			assert.NoError(t, store.close())
		}()
		checkFn(true, false, false, false)(t, store)
	})

	t.Run("tick timeout", func(t *testing.T) {
		var cfg Config
		genCfg := func() Config {
			cfg = getStoreTestConfig()
			return cfg
		}
		defer vfs.ReportLeakedFD(cfg.FS, t)
		store, err := getTestStore(genCfg, false, nil)
		assert.NoError(t, err)
		defer func() {
			assert.NoError(t, store.close())
		}()
		checkFn(true, true, true, false)(t, store)
	})

	t.Run("replica not start", func(t *testing.T) {
		var cfg Config
		genCfg := func() Config {
			cfg = getStoreTestConfig()
			return cfg
		}
		defer vfs.ReportLeakedFD(cfg.FS, t)
		store, err := getTestStore(genCfg, false, nil)
		assert.NoError(t, err)
		defer func() {
			assert.NoError(t, store.close())
		}()
		checkFn(true, true, false, false)(t, store)
	})

	t.Run("ok", func(t *testing.T) {
		runStoreTest(t, checkFn(true, true, false, true))
	})
}

func TestQueryLogLsn(t *testing.T) {
	orig := defaultLogDBMaxLogFileSize
	defaultLogDBMaxLogFileSize = 500
	defaultArchiverEnabled = true
	defer func() {
		defaultArchiverEnabled = false
		defaultLogDBMaxLogFileSize = orig
	}()
	fn := func(t *testing.T, store *store) {
		ctx, cancel := context.WithTimeout(context.Background(), testIOTimeout)
		defer cancel()
		for i := 0; i < 50; i++ {
			data := make([]byte, 8)
			cmd := getTestAppendCmd(100, data)
			lsn, err := store.append(ctx, 1, cmd)
			assert.NoError(t, err)
			assert.Equal(t, uint64(3+i), lsn)
		}
		searchTime := time.Now()
		for i := 0; i < 50; i++ {
			data := make([]byte, 8)
			cmd := getTestAppendCmd(100, data)
			lsn, err := store.append(ctx, 1, cmd)
			assert.NoError(t, err)
			assert.Equal(t, uint64(53+i), lsn)
		}

		_, err := store.queryLogLsn(ctx, 1, time.Now())
		assert.Error(t, err)

		lsn, err := store.getLatestLsn(ctx, 1)
		assert.NoError(t, err)
		t.Logf("lastest lsn is: %d", lsn)

		opts := dragonboat.SnapshotOption{
			OverrideCompactionOverhead: true,
			CompactionIndex:            lsn - 1,
		}
		_, err = store.nh.SyncRequestSnapshot(ctx, 1, opts)
		assert.NoError(t, err)

		timeout := time.NewTimer(time.Second * 5)
		defer timeout.Stop()
		tick := time.NewTicker(time.Millisecond * 10)
		defer tick.Stop()
		var readLsn uint64
	FOR:
		for {
			select {
			case <-timeout.C:
				panic("the lsn is not valid")

			case <-tick.C:
				lsn, err := store.queryLogLsn(ctx, 1, searchTime)
				if err == nil && lsn > 0 {
					t.Logf("lsn is %d", lsn)
					readLsn = lsn
					break FOR
				}
			}
		}

		records, lsn, err1 := store.queryLog(ctx, 1, readLsn-10, math.MaxUint64)
		assert.NoError(t, err1)
		assert.Equal(t, readLsn-10, lsn)
		require.NotEqual(t, 0, len(records))
	}
	runStoreTest(t, fn)
}

// stubCommittedMembershipFromGossip keeps routing-only fixtures focused on
// which endpoints are queried. Real committed membership is covered by the
// service restart and RPC tests.
func stubCommittedMembershipFromGossip(t *testing.T) {
	t.Helper()
	original := getCommittedShardMembershipFn
	t.Cleanup(func() { getCommittedShardMembershipFn = original })
	getCommittedShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, error) {
		members, epoch, ok, err := getShardMembershipFn(ctx, sid, address, shardID)
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			return nil, 0, dragonboat.ErrShardNotFound
		}
		return members, epoch, nil
	}
}

func TestCheckZombieReplicas_EmptyMembership(t *testing.T) {
	originalGossip, originalCommitted := getShardMembershipFn, getCommittedShardMembershipFn
	t.Cleanup(func() {
		getShardMembershipFn, getCommittedShardMembershipFn = originalGossip, originalCommitted
	})
	// A peer can serve a committed configuration even while its gossip view is empty.
	getShardMembershipFn = func(context.Context, string, string, uint64) (map[uint64]string, uint64, bool, error) {
		return map[uint64]string{}, 0, true, nil
	}
	peers := []string{"peer-1", "peer-2"}
	l := &store{runtime: runtime.DefaultRuntime()}
	l.cfg.HAKeeperClientConfig.ServiceAddresses = peers
	shards := []metadata.LogShard{{LogShardRecord: metadata.LogShardRecord{ShardID: 1}, ReplicaID: 11}}
	for _, tc := range []struct {
		name    string
		members map[uint64]string
		err     error
		removed bool
	}{
		{name: "no other reply", err: context.DeadlineExceeded},
		{name: "still a member", members: map[uint64]string{11: "local"}},
		{name: "removed", members: map[uint64]string{12: "other"}, removed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var queried []string
			getCommittedShardMembershipFn = func(_ context.Context, _, address string, _ uint64) (map[uint64]string, uint64, error) {
				queried = append(queried, address)
				if address == peers[0] {
					// Even a nonzero epoch cannot turn an empty reply into proof of removal.
					return map[uint64]string{}, 3, nil
				}
				return tc.members, 4, tc.err
			}
			zombies := l.checkZombieReplicas(t.Context(), shards, nil, nil)
			require.Equal(t, peers, queried)
			if tc.removed {
				require.Equal(t, startupAbsence{epoch: 4}, zombies[zombieKey{1, 11}])
			} else {
				require.Empty(t, zombies)
			}
		})
	}
}

func TestCheckZombieReplicas_ReplicaPresent(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	// Stub getShardMembership to report that replicaID 7 is a live member of shard 3.
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		assert.Equal(t, uint64(3), shardID)
		return map[uint64]string{7: "127.0.0.1:1"}, 1, true, nil
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"127.0.0.1:1"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	assert.Empty(t, zombies)
}

// The requests to the other log nodes must use the certificate of this node.
func TestCheckZombieReplicas_BackendOptions(t *testing.T) {
	defer leaktest.AfterTest(t)()
	orig, origCommitted := getShardMembershipFn, getCommittedShardMembershipFn
	defer func() { getShardMembershipFn, getCommittedShardMembershipFn = orig, origCommitted }()
	options := make(map[string]int)
	getShardMembershipFn = func(ctx context.Context, _, _ string, _ uint64) (map[uint64]string, uint64, bool, error) {
		options["gossip"] = len(GetBackendOptions(ctx))
		return map[uint64]string{7: "127.0.0.1:1"}, 1, true, nil
	}
	getCommittedShardMembershipFn = func(ctx context.Context, _, _ string, _ uint64) (map[uint64]string, uint64, error) {
		options["committed"] = len(GetBackendOptions(ctx))
		return map[uint64]string{7: "uuid-1"}, 1, nil
	}

	l := &store{runtime: runtime.DefaultRuntime(), cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"127.0.0.1:1"},
			BackendOptions:   []morpc.BackendOption{morpc.WithBackendSecurity(nil)},
		},
	}}
	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	assert.Empty(t, l.checkZombieReplicas(context.Background(), shards, nil, nil))
	assert.Equal(t, map[string]int{"gossip": 1, "committed": 1}, options)
}

func TestCheckZombieReplicas_ReplicaAbsent(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		// Membership contains replicaID 8 and 9; local metadata claims 7.
		return map[uint64]string{8: "127.0.0.1:2", 9: "127.0.0.1:3"}, 1, true, nil
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"127.0.0.1:1"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	_, ok := zombies[zombieKey{shardID: 3, replicaID: 7}]
	assert.True(t, ok)
	assert.Len(t, zombies, 1)
}

func TestCheckZombieReplicas_RPCFails(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		return nil, 1, false, moerr.NewInternalErrorNoCtx("boom")
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"127.0.0.1:1"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	assert.Empty(t, zombies, "RPC failure must fall back to not-a-zombie")
}

func TestCheckZombieReplicas_ShardUnknown(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		return nil, 1, false, nil
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"127.0.0.1:1"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	assert.Empty(t, zombies, "unknown shard must fall back to not-a-zombie")
}

func TestCheckZombieReplicas_NoAddresses(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	called := false
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		called = true
		return nil, 1, false, nil
	}

	l := &store{cfg: Config{
		UUID:                 "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	assert.Empty(t, zombies)
	assert.False(t, called, "should not call getShardMembership when no address is configured")
}

func TestCheckZombieReplicas_DiscoveryOnlyVerifiesCommittedMembership(t *testing.T) {
	defer leaktest.AfterTest(t)()
	origMembership := getShardMembershipFn
	defer func() { getShardMembershipFn = origMembership }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		assert.Equal(t, "10.0.0.2:32001", address)
		return nil, 1, false, nil
	}
	origCommitted := getCommittedShardMembershipFn
	defer func() { getCommittedShardMembershipFn = origCommitted }()
	getCommittedShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, error) {
		assert.Equal(t, "10.0.0.2:32001", address)
		switch shardID {
		case hakeeper.DefaultHAKeeperShardID:
			return map[uint64]string{8: "store-2"}, 12, nil
		case 3:
			// HAKeeper's last heartbeat omits 17, but Raft committed its ADD.
			return map[uint64]string{17: "uuid-1", 18: "store-2", 19: "uuid-1"}, 22, nil
		case 4:
			return map[uint64]string{27: "uuid-1"}, 9, nil
		}
		t.Fatalf("unexpected shard %d", shardID)
		return nil, 0, nil
	}
	origState := getHAKeeperStateForZombieCheckFn
	defer func() { getHAKeeperStateForZombieCheckFn = origState }()
	getHAKeeperStateForZombieCheckFn = func(
		ctx context.Context,
		sid string,
		cfg HAKeeperClientConfig,
	) (pb.CheckerState, error) {
		assert.Equal(t, "uuid-1", sid)
		assert.Equal(t, "10.0.0.100:32001", cfg.DiscoveryAddress)
		return pb.CheckerState{LogState: pb.LogState{Stores: map[string]pb.LogStoreInfo{
			"store-2": {ServiceAddress: "10.0.0.2:32001"},
		}, Shards: map[uint64]pb.LogShardInfo{
			hakeeper.DefaultHAKeeperShardID: {
				ShardID:  hakeeper.DefaultHAKeeperShardID,
				Epoch:    12,
				Replicas: map[uint64]string{8: "store-2"},
			},
			3: {
				ShardID:  3,
				Epoch:    21,
				Replicas: map[uint64]string{18: "store-2"},
			},
			4: {
				ShardID:  4,
				Epoch:    9,
				Replicas: map[uint64]string{27: "uuid-1"},
			},
		}}}, nil
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			DiscoveryAddress: "10.0.0.100:32001",
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{
		{
			LogShardRecord: metadata.LogShardRecord{ShardID: hakeeper.DefaultHAKeeperShardID},
			ReplicaID:      7,
		},
		{
			LogShardRecord: metadata.LogShardRecord{ShardID: 3},
			ReplicaID:      17,
		},
		{
			LogShardRecord: metadata.LogShardRecord{ShardID: 4},
			ReplicaID:      27,
		},
		{
			LogShardRecord: metadata.LogShardRecord{ShardID: 3},
			ReplicaID:      19,
			NonVoting:      true,
		},
	}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	assert.Equal(t, map[zombieKey]startupAbsence{
		{shardID: hakeeper.DefaultHAKeeperShardID, replicaID: 7}: {epoch: 12},
	}, zombies)
}

func TestCheckZombieReplicas_PartialGossipWithoutQuorumKeepsReplica(t *testing.T) {
	defer leaktest.AfterTest(t)()
	originalGossip := getShardMembershipFn
	t.Cleanup(func() { getShardMembershipFn = originalGossip })
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		return map[uint64]string{8: "10.0.0.2:32001"}, 1, true, nil
	}
	originalCommitted := getCommittedShardMembershipFn
	t.Cleanup(func() { getCommittedShardMembershipFn = originalCommitted })
	getCommittedShardMembershipFn = func(context.Context, string, string, uint64) (map[uint64]string, uint64, error) {
		return nil, 0, context.DeadlineExceeded
	}
	l := &store{cfg: Config{
		UUID:                 "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{ServiceAddresses: []string{"10.0.0.1:32001", "10.0.0.2:32001"}},
	}}
	l.runtime = runtime.DefaultRuntime()
	shards := []metadata.LogShard{{LogShardRecord: metadata.LogShardRecord{ShardID: 3}, ReplicaID: 7}}
	require.Empty(t, l.checkZombieReplicas(context.Background(), shards, nil, nil))
}

func TestCheckZombieReplicas_BlackholedPeerDefersWithinBudget(t *testing.T) {
	defer leaktest.AfterTest(t)()
	originalTimeout := zombieSelfCheckTimeout
	t.Cleanup(func() { zombieSelfCheckTimeout = originalTimeout })
	zombieSelfCheckTimeout = 200 * time.Millisecond
	originalGossip := getShardMembershipFn
	t.Cleanup(func() { getShardMembershipFn = originalGossip })
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		if address == "10.0.0.1:32001" {
			return map[uint64]string{8: "10.0.0.2:32001"}, 1, true, nil
		}
		<-ctx.Done()
		return nil, 0, false, ctx.Err()
	}
	originalCommitted := getCommittedShardMembershipFn
	t.Cleanup(func() { getCommittedShardMembershipFn = originalCommitted })
	getCommittedShardMembershipFn = func(context.Context, string, string, uint64) (map[uint64]string, uint64, error) {
		return nil, 0, context.DeadlineExceeded
	}
	l := &store{cfg: Config{
		UUID:                 "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{ServiceAddresses: []string{"10.0.0.1:32001", "10.0.0.2:32001"}},
	}}
	l.runtime = runtime.DefaultRuntime()
	shards := []metadata.LogShard{{LogShardRecord: metadata.LogShardRecord{ShardID: 3}, ReplicaID: 7}}
	started := time.Now()
	require.Empty(t, l.checkZombieReplicas(context.Background(), shards, nil, nil))
	require.Less(t, time.Since(started), time.Second)
}

func TestCheckZombieReplicas_DiscoveryFailurePreservesColdStart(t *testing.T) {
	defer leaktest.AfterTest(t)()
	origTimeout := zombieSelfCheckTimeout
	defer func() { zombieSelfCheckTimeout = origTimeout }()
	zombieSelfCheckTimeout = 10 * time.Millisecond
	origState := getHAKeeperStateForZombieCheckFn
	defer func() { getHAKeeperStateForZombieCheckFn = origState }()
	getHAKeeperStateForZombieCheckFn = func(
		ctx context.Context,
		_ string,
		_ HAKeeperClientConfig,
	) (pb.CheckerState, error) {
		<-ctx.Done()
		return pb.CheckerState{}, ctx.Err()
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			DiscoveryAddress: "10.0.0.100:32001",
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: hakeeper.DefaultHAKeeperShardID},
		ReplicaID:      7,
	}}
	started := time.Now()
	assert.Empty(t, l.checkZombieReplicas(context.Background(), shards, nil, nil),
		"no HAKeeper leader is expected during a whole-cluster cold start")
	assert.Less(t, time.Since(started), time.Second,
		"an unavailable discovery/HAKeeper path must not block local recovery")
}

func TestCheckZombieReplicas_DiscoveryOnlyWithoutPeerPreservesReplica(t *testing.T) {
	origState := getHAKeeperStateForZombieCheckFn
	t.Cleanup(func() { getHAKeeperStateForZombieCheckFn = origState })
	getHAKeeperStateForZombieCheckFn = func(context.Context, string, HAKeeperClientConfig) (pb.CheckerState, error) {
		return pb.CheckerState{LogState: pb.LogState{Shards: map[uint64]pb.LogShardInfo{
			3: {ShardID: 3, Epoch: 5, Replicas: map[uint64]string{9: "other"}},
		}}}, nil
	}
	shards := []metadata.LogShard{
		{
			LogShardRecord: metadata.LogShardRecord{ShardID: 3},
			ReplicaID:      7,
		},
	}
	l := &store{cfg: Config{HAKeeperClientConfig: HAKeeperClientConfig{DiscoveryAddress: "10.0.0.100:32001"}}}
	l.runtime = runtime.DefaultRuntime()
	assert.Empty(t, l.checkZombieReplicas(context.Background(), shards, nil, nil),
		"an old heartbeat without a reachable shard peer cannot prove removal")
}

// TestCheckZombieReplicas_SkipsSelfAddress guards against the first pitfall
// flagged in #24300 review: the pre-revision code probed the first configured
// address, which may be the local logservice listener. startReplicas runs
// before the RPC server is up, so probing self always fails. We must drop
// self addresses before dialing.
func TestCheckZombieReplicas_SkipsSelfAddress(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	var probed []string
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		probed = append(probed, address)
		return map[uint64]string{8: "10.0.0.2:32001", 9: "10.0.0.3:32001"}, 1, true, nil
	}
	getCommittedShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, error) {
		return map[uint64]string{8: "store-2", 9: "store-3"}, 1, nil
	}

	l := &store{cfg: Config{
		UUID:                 "uuid-1",
		ServiceHost:          "10.0.0.1",
		ServiceListenAddress: "0.0.0.0:32001",
		ServiceAddress:       "10.0.0.1:32001",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"10.0.0.1:32001", "10.0.0.2:32001"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	_, isZombie := zombies[zombieKey{shardID: 3, replicaID: 7}]
	assert.True(t, isZombie, "the committed membership excludes the old replica")
	assert.Equal(t, []string{"10.0.0.2:32001"}, probed,
		"self address must be filtered out before dialing")
}

// An unanswered seed must not prevent a later peer from supplying a committed
// membership read.
func TestCheckZombieReplicas_FallsThroughAddresses(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	var probed []string
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		probed = append(probed, address)
		switch address {
		case "10.0.0.1:32001":
			return nil, 1, false, moerr.NewInternalErrorNoCtx("rpc failed")
		case "10.0.0.2:32001":
			return nil, 1, false, nil // peer doesn't know the shard
		case "10.0.0.3:32001":
			return map[uint64]string{8: "10.0.0.3:32001"}, 1, true, nil // absent in this view
		}
		t.Fatalf("unexpected address %q", address)
		return nil, 1, false, nil
	}
	getCommittedShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, error) {
		if address == "10.0.0.3:32001" {
			return map[uint64]string{8: "store-3"}, 1, nil
		}
		return nil, 0, context.DeadlineExceeded
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"10.0.0.1:32001", "10.0.0.2:32001", "10.0.0.3:32001"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	_, isZombie := zombies[zombieKey{shardID: 3, replicaID: 7}]
	assert.True(t, isZombie,
		"the later peer supplies a quorum-backed absence")
	assert.Equal(t, []string{"10.0.0.1:32001", "10.0.0.2:32001", "10.0.0.3:32001"}, probed,
		"probe every seed until one committed answer succeeds")
}

func TestCheckZombieReplicas_SeedDiscoversVoterServiceAddress(t *testing.T) {
	const seed = "10.0.0.1:32001"
	const voter = "10.0.0.8:32001"
	originalGossip := getShardMembershipFn
	t.Cleanup(func() { getShardMembershipFn = originalGossip })
	getShardMembershipFn = getShardMembership
	originalQuery := queryShardInfoRawFn
	t.Cleanup(func() { queryShardInfoRawFn = originalQuery })
	queryShardInfoRawFn = func(_ context.Context, _, address string, shardID uint64, _, _ bool) (pb.ShardInfoQueryResult, bool, error) {
		assert.Equal(t, uint64(3), shardID)
		assert.Contains(t, []string{seed, voter}, address)
		return pb.ShardInfoQueryResult{ShardID: shardID, Epoch: 5, Replicas: map[uint64]pb.ReplicaInfo{
			8: {UUID: "store-8", ServiceAddress: voter},
		}}, true, nil
	}
	originalCommitted := getCommittedShardMembershipFn
	t.Cleanup(func() { getCommittedShardMembershipFn = originalCommitted })
	var probed []string
	getCommittedShardMembershipFn = func(_ context.Context, _, address string, _ uint64) (map[uint64]string, uint64, error) {
		probed = append(probed, address)
		if address == seed {
			return nil, 0, dragonboat.ErrShardNotFound
		}
		assert.Equal(t, voter, address, "the voter UUID is not a dialable address")
		return map[uint64]string{8: "store-8"}, 5, nil
	}
	l := &store{cfg: Config{HAKeeperClientConfig: HAKeeperClientConfig{ServiceAddresses: []string{seed}}}}
	l.runtime = runtime.DefaultRuntime()
	shards := []metadata.LogShard{{LogShardRecord: metadata.LogShardRecord{ShardID: 3}, ReplicaID: 7}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	assert.Contains(t, zombies, zombieKey{shardID: 3, replicaID: 7})
	assert.Equal(t, []string{seed, voter}, probed)
}

// A quorum-backed answer is sufficient; later gossip views cannot improve it.
func TestCheckZombieReplicas_StopsAfterCommittedAnswer(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	var probed []string
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		probed = append(probed, address)
		return map[uint64]string{8: "10.0.0.1:32001", 9: "10.0.0.2:32001"}, 1, true, nil
	}
	getCommittedShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, error) {
		return map[uint64]string{8: "store-1", 9: "store-2"}, 1, nil
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"10.0.0.1:32001", "10.0.0.2:32001", "10.0.0.3:32001"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	assert.Contains(t, zombies, zombieKey{shardID: 3, replicaID: 7})
	assert.Equal(t, []string{"10.0.0.1:32001"}, probed)
}

// A stale gossip view that omits a recently added voter cannot override the
// membership committed by Raft.
func TestCheckZombieReplicas_StaleGossipCannotOverrideCommittedMember(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		switch address {
		case "10.0.0.1:32001":
			// This peer has not yet observed the ADD; replica 7 is absent.
			return map[uint64]string{8: "10.0.0.2:32001"}, 1, true, nil
		case "10.0.0.2:32001":
			// This peer has observed the ADD and lists replica 7.
			return map[uint64]string{7: "10.0.0.1:32001", 8: "10.0.0.2:32001"}, 1, true, nil
		}
		t.Fatalf("unexpected address %q", address)
		return nil, 1, false, nil
	}
	getCommittedShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, error) {
		return map[uint64]string{7: "store-1", 8: "store-2"}, 1, nil
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"10.0.0.1:32001", "10.0.0.2:32001"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	assert.Empty(t, zombies, "committed membership retains the voter")
}

// The committed membership excludes an old voter after a successful REMOVE.
func TestCheckZombieReplicas_CommittedAbsenceClassifies(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		return map[uint64]string{8: "10.0.0.8:1", 9: "10.0.0.9:1"}, 1, true, nil
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"10.0.0.1:32001", "10.0.0.2:32001", "10.0.0.3:32001"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	_, isZombie := zombies[zombieKey{shardID: 3, replicaID: 7}]
	assert.True(t, isZombie, "the quorum-backed membership excludes the replica")
}

// A lone non-voter does not compete for this store's shard slot, so startup
// can preserve it without querying membership. Competing local records are
// checked using the quorum-backed reply, which includes both voting roles.
func TestCheckZombieReplicas_NonVotingIsNotChecked(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	called := false
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		called = true
		return map[uint64]string{8: "10.0.0.8:1"}, 1, true, nil
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"10.0.0.1:32001"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
		NonVoting:      true,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	assert.Empty(t, zombies, "non-voting replicas must not be classified as zombies")
	assert.False(t, called,
		"non-voting replicas must be skipped before any membership RPC is issued")
}

func TestCheckZombieReplicas_CompetingLiveNonVoter(t *testing.T) {
	originalGossip := getShardMembershipFn
	t.Cleanup(func() { getShardMembershipFn = originalGossip })
	getShardMembershipFn = func(context.Context, string, string, uint64) (map[uint64]string, uint64, bool, error) {
		return map[uint64]string{2: "10.0.0.2:32001"}, 5, true, nil
	}
	originalCommitted := getCommittedShardMembershipFn
	t.Cleanup(func() { getCommittedShardMembershipFn = originalCommitted })
	getCommittedShardMembershipFn = func(context.Context, string, string, uint64) (map[uint64]string, uint64, error) {
		// Replica 3 is an obsolete voter; replica 4 is the current non-voter.
		return map[uint64]string{2: "other", 4: "local"}, 5, nil
	}
	l := &store{cfg: Config{HAKeeperClientConfig: HAKeeperClientConfig{
		ServiceAddresses: []string{"10.0.0.2:32001"},
	}}}
	l.runtime = runtime.DefaultRuntime()
	shards := []metadata.LogShard{
		{LogShardRecord: metadata.LogShardRecord{ShardID: 3}, ReplicaID: 3},
		{LogShardRecord: metadata.LogShardRecord{ShardID: 3}, ReplicaID: 4, NonVoting: true},
	}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	assert.Contains(t, zombies, zombieKey{shardID: 3, replicaID: 3})
	assert.NotContains(t, zombies, zombieKey{shardID: 3, replicaID: 4})
}

func TestCheckZombieReplicas_ProbesLaterPeerAfterTimeoutError(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	var probed []string
	var firstDeadline time.Time
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		probed = append(probed, address)
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		if address == "10.0.0.1:32001" {
			firstDeadline = deadline
			return nil, 0, false, context.DeadlineExceeded
		}
		require.True(t, deadline.After(firstDeadline),
			"the next peer receives the remaining gossip budget")
		return map[uint64]string{7: "uuid-1"}, 1, true, nil
	}
	getCommittedShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, error) {
		if address == "10.0.0.1:32001" {
			return nil, 0, context.DeadlineExceeded
		}
		return map[uint64]string{7: "uuid-1"}, 1, nil
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"10.0.0.1:32001", "10.0.0.2:32001"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	origTimeout := zombieSelfCheckTimeout
	defer func() { zombieSelfCheckTimeout = origTimeout }()
	zombieSelfCheckTimeout = 2 * time.Second

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(context.Background(), shards, nil, nil)
	assert.Empty(t, zombies)
	assert.Equal(t, []string{"10.0.0.1:32001", "10.0.0.2:32001"}, probed,
		"per-peer deadlines must leave time to probe the next address before the startup budget expires")
}

func TestCheckZombieReplicas_StopsWhenParentContextCanceled(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var probed []string
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		probed = append(probed, address)
		cancel()
		return nil, 1, false, ctx.Err()
	}
	getCommittedShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, error) {
		return nil, 0, ctx.Err()
	}

	l := &store{cfg: Config{
		UUID: "uuid-1",
		HAKeeperClientConfig: HAKeeperClientConfig{
			ServiceAddresses: []string{"10.0.0.1:32001", "10.0.0.2:32001"},
		},
	}}
	l.runtime = runtime.DefaultRuntime()

	shards := []metadata.LogShard{{
		LogShardRecord: metadata.LogShardRecord{ShardID: 3},
		ReplicaID:      7,
	}}
	zombies := l.checkZombieReplicas(ctx, shards, nil, nil)
	assert.Empty(t, zombies)
	assert.Equal(t, []string{"10.0.0.1:32001"}, probed,
		"the self-check must stop when its parent context is canceled")
}

func TestStartReplicas_SkipsZombie(t *testing.T) {
	stubCommittedMembershipFromGossip(t)
	defer leaktest.AfterTest(t)()
	cfg := getStoreTestConfig()
	defer vfs.ReportLeakedFD(cfg.FS, t)

	store, err := getTestStore(func() Config { return cfg }, false, nil)
	require.NoError(t, err)
	defer func() { assert.NoError(t, store.close()) }()

	// Bootstrap replica 2 to create persisted raft state, then stop it.
	peers := make(map[uint64]dragonboat.Target)
	peers[2] = store.nh.ID()
	require.NoError(t, store.startReplica(1, 2, peers, false))
	require.NoError(t, store.stopReplica(1, 2))

	// Wait briefly to ensure the stop completes and state is fully persisted.
	time.Sleep(100 * time.Millisecond)

	// Clear and re-add metadata for both replicas.
	store.removeMetadata(1, 2)
	store.addMetadata(1, 2, false)
	store.addMetadata(1, 99, false)

	// Stub two distinct members that agree replica 99 is absent.
	orig := getShardMembershipFn
	defer func() { getShardMembershipFn = orig }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		return map[uint64]string{2: "127.0.0.1:1", 3: "127.0.0.1:2"}, 1, true, nil
	}

	// Configure a service address so checkZombieReplicas actually queries.
	// Use an address distinct from the store's own listener so it is not
	// filtered as self.
	store.cfg.HAKeeperClientConfig.ServiceAddresses = []string{"10.255.255.1:32001"}

	require.NoError(t, store.startReplicas(context.Background()))

	info := store.nh.GetNodeHostInfo(dragonboat.DefaultNodeHostInfoOption)
	started := map[zombieKey]bool{}
	for _, li := range info.LogInfo {
		started[zombieKey{shardID: li.ShardID, replicaID: li.ReplicaID}] = true
	}
	assert.True(t, started[zombieKey{shardID: 1, replicaID: 2}], "legit replica must be started")
	assert.False(t, started[zombieKey{shardID: 1, replicaID: 99}], "zombie replica must be skipped")
}

func TestHAKeeperCheckWakeupCoalescesAfterShutdown(t *testing.T) {
	l := &store{
		hakeeperCheckWakeup: make(chan struct{}, 1),
		tickerStopper:       stopper.NewStopper("check-wakeup"),
		stopper:             stopper.NewStopper("store-wakeup"),
	}
	// Notification does not depend on a started worker and does not create one.
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 100 {
				l.notifyHAKeeperCheck()
			}
		})
	}
	wg.Wait()
	require.Len(t, l.hakeeperCheckWakeup, 1)
	require.NoError(t, l.close())
	l.notifyHAKeeperCheck()
	<-l.hakeeperCheckWakeup
	l.notifyHAKeeperCheck()
	require.Len(t, l.hakeeperCheckWakeup, 1)
	// A disabled or partially initialized store also cannot block a producer.
	(&store{}).notifyHAKeeperCheck()
}

// checkWakeupGate observes the existing checker owner without another driver.
type checkWakeupGate struct {
	entered chan struct{}
	release <-chan struct{}
	calls   int
}

func (g *checkWakeupGate) Check(_ util.IDAllocator, _ pb.CheckerState, _ bool) []pb.ScheduleCommand {
	g.calls++
	if g.calls <= 2 {
		g.entered <- struct{}{}
	}
	if g.calls == 1 {
		<-g.release
	}
	return nil
}

func TestHAKeeperCheckWakeupRechecksDuringActiveCheck(t *testing.T) {
	runManualHAKeeperStoreTest(t, false, func(t *testing.T, l *store) {
		proceedHAKeeperToRunning(t, l)
		l.hakeeperTick()
		l.cfg.HAKeeperCheckInterval.Duration = time.Hour
		l.cfg.HAKeeperTickInterval.Duration = time.Hour
		release := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		gate := &checkWakeupGate{entered: make(chan struct{}, 2), release: release}
		l.checker = gate
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); l.ticker(ctx) }()
		defer func() { cancel(); unblock(); <-done }()
		wait := func() {
			t.Helper()
			select {
			case <-gate.entered:
			case <-time.After(30 * time.Second):
				t.Fatal("existing checker did not consume state-change notification")
			}
		}
		// Manual initial configuration queued a notification before worker startup.
		wait()
		for range 100 {
			l.notifyHAKeeperCheck()
		}
		require.Len(t, l.hakeeperCheckWakeup, 1)
		unblock()
		// A hint received while the owner is executing must survive for a next pass.
		wait()
		cancel()
		<-done
		require.GreaterOrEqual(t, gate.calls, 2)
	})
}

func TestAppendHeartbeatReplicas(t *testing.T) {
	st := &store{runtime: runtime.DefaultRuntime()}
	ready := []dragonboat.ShardInfo{
		{ShardID: 9, ReplicaID: 2, ConfigChangeIndex: 11, LeaderID: 2, Term: 4, NonVotingNodes: map[uint64]string{7: "nonvoting"}, IsNonVoting: true},
		{ShardID: 3, ReplicaID: 1, ConfigChangeIndex: 12, LeaderID: 1, Term: 5, Nodes: map[uint64]string{1: "voting"}},
	}
	pending := dragonboat.ShardInfo{ShardID: 7, Pending: true}
	for _, tc := range []struct {
		name   string
		shards []dragonboat.ShardInfo
		want   []pb.LogReplicaInfo
	}{
		{name: "empty", want: []pb.LogReplicaInfo{}},
		{name: "pending", shards: []dragonboat.ShardInfo{pending}, want: []pb.LogReplicaInfo{}},
		{name: "one ready among pending", shards: []dragonboat.ShardInfo{pending, ready[1], pending}, want: []pb.LogReplicaInfo{
			{LogShardInfo: pb.LogShardInfo{ShardID: 3, Replicas: map[uint64]string{1: "voting"}, Epoch: 12, LeaderID: 1, Term: 5}, ReplicaID: 1},
		}},
		{name: "mixed", shards: []dragonboat.ShardInfo{ready[0], pending, ready[1]}, want: []pb.LogReplicaInfo{
			{LogShardInfo: pb.LogShardInfo{ShardID: 9, Replicas: map[uint64]string{}, NonVotingReplicas: map[uint64]string{7: "nonvoting"}, Epoch: 11, LeaderID: 2, Term: 4}, ReplicaID: 2, IsNonVoting: true},
			{LogShardInfo: pb.LogShardInfo{ShardID: 3, Replicas: map[uint64]string{1: "voting"}, Epoch: 12, LeaderID: 1, Term: 5}, ReplicaID: 1},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := st.appendHeartbeatReplicas(make([]pb.LogReplicaInfo, 0), tc.shards)
			require.NotNil(t, got)
			require.Equal(t, tc.want, got)
			require.Equal(t, len(tc.want), cap(got))
			gotWire, err := (&pb.LogStoreHeartbeat{Replicas: got}).Marshal()
			require.NoError(t, err)
			wantWire, err := (&pb.LogStoreHeartbeat{Replicas: tc.want}).Marshal()
			require.NoError(t, err)
			require.Equal(t, wantWire, gotWire)
			var decoded pb.LogStoreHeartbeat
			require.NoError(t, decoded.Unmarshal(gotWire))
			require.Len(t, decoded.Replicas, len(tc.want))
			for i := range decoded.Replicas {
				require.Equal(t, tc.want[i].ShardID, decoded.Replicas[i].ShardID)
			}
		})
	}
	require.Panics(t, func() {
		st.appendHeartbeatReplicas(make([]pb.LogReplicaInfo, 0), []dragonboat.ShardInfo{{ShardID: 8}})
	})
	core, logs := observer.New(zap.InfoLevel)
	observed := &store{runtime: runtime.NewRuntime(metadata.ServiceType_LOG, "test", zap.New(core))}
	require.Panics(t, func() {
		observed.appendHeartbeatReplicas(make([]pb.LogReplicaInfo, 0), []dragonboat.ShardInfo{ready[0], pending, {ShardID: 8}})
	})
	require.Len(t, logs.FilterMessageSnippet("shard 7 is pending").All(), 1)

}
