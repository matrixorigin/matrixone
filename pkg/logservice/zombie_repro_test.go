// Copyright 2021 - 2026 Matrix Origin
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

// Reproduction of the HAKeeper zombie-replica scenario described in
// https://github.com/matrixorigin/matrixone/issues/24203.
//
// The reproduction builds a 3-node HAKeeper cluster, removes replica 3 from
// shard 0 via a raft ConfChange committed on the survivors, then restarts
// service 3 from its own persistent data dir. At that point service 3's
// local metadata still lists (shard=0, replicaID=3) even though the cluster
// has dropped it. That is the zombie starting condition.
//
// Two knobs control the test:
//   - useRealSelfCheck = false  -> disables the self-check by stubbing
//     getShardMembershipFn to return "unknown", exercising the pre-fix behavior.
//   - useRealSelfCheck = true   -> uses the real getShardMembership RPC against
//     the surviving services, exercising the fix.

import (
	"context"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lni/dragonboat/v4"
	"github.com/lni/goutils/leaktest"
	"github.com/lni/vfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
)

// buildZombieCluster starts three log-services (service1, service2, service3)
// sharing the same HAKeeper shard (shard=0, replicas {1, 2, 3}). Each listener
// uses a distinct port probed by the package test allocator.
// All three services register runtimes backed by `zlog` so the caller can
// observe log messages from any of them.
func buildZombieCluster(t *testing.T, zlog *zap.Logger) (
	svc1, svc2, svc3 *Service,
	cfg1, cfg2, cfg3 Config,
) {
	return buildZombieClusterWithReplicaIDs(t, zlog, [3]uint64{1, 2, 3})
}

func buildZombieClusterWithReplicaIDs(t *testing.T, zlog *zap.Logger, replicaIDs [3]uint64) (
	svc1, svc2, svc3 *Service,
	cfg1, cfg2, cfg3 Config,
) {
	t.Helper()

	newCfg := func(dataDir string, gossipPort int, seeds []string) Config {
		c := DefaultConfig()
		c.UUID = uuid.New().String()
		c.FS = vfs.NewStrictMem()
		c.DeploymentID = 1
		c.RTTMillisecond = 5
		c.DataDir = dataDir
		c.LogServicePort = getTestServicePort()
		c.RaftPort = getAvailablePort()
		c.GossipPort = gossipPort
		c.GossipSeedAddresses = seeds
		c.DisableWorkers = true
		c.HAKeeperConfig.TickPerSecond = 10
		c.HAKeeperConfig.LogStoreTimeout.Duration = 5 * time.Second
		c.HAKeeperConfig.TNStoreTimeout.Duration = 10 * time.Second
		c.HAKeeperConfig.CNStoreTimeout.Duration = 5 * time.Second
		// HAKeeperClientConfig is used by checkZombieReplicas to issue
		// GetShardInfo RPCs. Point it at all three peers so the real RPC can
		// round-trip in the with-fix scenario.
		return c
	}
	g1, g2, g3 := getTestGossipPort(), getTestGossipPort(), getTestGossipPort()
	seeds := []string{getTestGossipAddress(g1), getTestGossipAddress(g2), getTestGossipAddress(g3)}
	cfg1 = newCfg("data-z1", g1, seeds)
	cfg2 = newCfg("data-z2", g2, seeds)
	cfg3 = newCfg("data-z3", g3, seeds)

	serviceAddrs := []string{
		cfg1.LogServiceServiceAddr(),
		cfg2.LogServiceServiceAddr(),
		cfg3.LogServiceServiceAddr(),
	}
	cfg1.HAKeeperClientConfig.ServiceAddresses = serviceAddrs
	cfg2.HAKeeperClientConfig.ServiceAddresses = serviceAddrs
	cfg3.HAKeeperClientConfig.ServiceAddresses = serviceAddrs

	mkSvc := func(c Config) *Service {
		rt := runtime.NewRuntime(metadata.ServiceType_LOG, c.UUID, zlog)
		runtime.SetupServiceBasedRuntime(c.UUID, rt)
		t.Cleanup(func() { runtime.CompareAndDeleteServiceBasedRuntime(c.UUID, rt) })
		s, err := NewService(c,
			newFS(),
			nil,
			WithBackendFilter(func(msg morpc.Message, backendAddr string) bool { return true }),
			WithRuntime(rt),
		)
		require.NoError(t, err)
		// Close is idempotent. Cover setup failures before the caller takes over.
		t.Cleanup(func() { assert.NoError(t, s.Close()) })
		return s
	}
	svc1 = mkSvc(cfg1)
	svc2 = mkSvc(cfg2)
	svc3 = mkSvc(cfg3)

	peers := map[uint64]dragonboat.Target{
		replicaIDs[0]: svc1.ID(),
		replicaIDs[1]: svc2.ID(),
		replicaIDs[2]: svc3.ID(),
	}
	require.NoError(t, svc1.store.startHAKeeperReplica(replicaIDs[0], peers, false))
	require.NoError(t, svc2.store.startHAKeeperReplica(replicaIDs[1], peers, false))
	require.NoError(t, svc3.store.startHAKeeperReplica(replicaIDs[2], peers, false))
	return
}

func TestColdRestartKeepsWALReplicas(t *testing.T) {
	defer leaktest.AfterTest(t)()
	logger, _ := captureLogger()
	a, b, c, ca, cb, cc := buildZombieCluster(t, logger)
	services := []*Service{a, b, c}
	configs := []Config{ca, cb, cc}
	defer func() {
		for i, s := range services {
			if s != nil {
				assert.NoError(t, s.Close())
			}
			vfs.ReportLeakedFD(configs[i].FS, t)
		}
	}()
	members := map[uint64]dragonboat.Target{11: a.ID(), 12: b.ID(), 13: c.ID()}
	for i, s := range services {
		require.NoError(t, s.store.startReplica(1, uint64(11+i), members, false))
	}
	waitForWAL := func() {
		t.Helper()
		waitForRecovery(t, t.Context(), "three WAL voters and a common leader", 12*time.Second, raftAttemptTimeout, func(ctx context.Context) bool {
			var leader uint64
			for i, s := range services {
				id, _, ok, err := s.store.nh.GetLeaderID(1)
				if err != nil || !ok || id == 0 || (i != 0 && id != leader) {
					return false
				}
				leader = id
				view, err := s.store.nh.SyncGetShardMembership(ctx, 1)
				if err != nil || !maps.Equal(view.Nodes, members) {
					return false
				}
			}
			return true
		})
	}
	waitForWAL()
	for i, s := range services {
		require.NoError(t, s.Close())
		services[i] = nil
	}

	// Reopen all three original stores concurrently, without waiting for any
	// peer's registry to catch up before another store checks its membership.
	var wg sync.WaitGroup
	errs := make([]error, len(configs))
	for i, cfg := range configs {
		wg.Go(func() {
			services[i], errs[i] = NewService(cfg, newFS(), nil, WithRuntime(runtime.ServiceRuntime(cfg.UUID)))
		})
	}
	wg.Wait()
	for i, s := range services {
		require.NoError(t, errs[i])
		require.False(t, s.store.isSkippedZombie(0, uint64(1+i)))
		require.False(t, s.store.isSkippedZombie(1, uint64(11+i)))
		require.True(t, s.store.localReplicaPresentWithRole(1, uint64(11+i), false))
	}
	waitForWAL()
}

func TestHAKeeperColdRestartWithHistoricalReplicas(t *testing.T) {
	defer leaktest.AfterTest(t)()
	logger, _ := captureLogger()
	ids := [3]uint64{101, 102, 103}
	s1, s2, s3, c1, c2, c3 := buildZombieClusterWithReplicaIDs(t, logger, ids)
	initial := []*Service{s1, s2, s3}
	closed := make([]bool, len(initial))
	defer func() {
		for i, s := range initial {
			if !closed[i] {
				assert.NoError(t, s.Close())
			}
		}
	}()
	waitLeader(t, []*store{s1.store, s2.store, s3.store}, 10*time.Second)

	for _, pair := range []struct {
		service *Service
		oldIDs  []uint64
		current uint64
	}{
		{s1, []uint64{1, 51}, ids[0]},
		{s2, []uint64{2}, ids[1]},
	} {
		pair.service.store.removeMetadata(0, pair.current)
		for _, old := range pair.oldIDs {
			pair.service.store.addMetadata(0, old, false)
		}
		pair.service.store.addMetadata(0, pair.current, false)
	}
	require.NoError(t, s1.Close())
	closed[0] = true
	require.NoError(t, s2.Close())
	closed[1] = true
	require.NoError(t, s3.Close())
	closed[2] = true

	// All peers are unavailable when each constructor checks membership.
	original := getShardMembershipFn
	t.Cleanup(func() { getShardMembershipFn = original })
	getShardMembershipFn = func(context.Context, string, string, uint64) (map[uint64]string, uint64, bool, error) {
		return nil, 1, false, nil
	}
	r1 := restartService3(t, c1, logger)
	defer func() { assert.NoError(t, r1.Close()) }()
	r2 := restartService3(t, c2, logger)
	defer func() { assert.NoError(t, r2.Close()) }()
	r3 := restartService3(t, c3, logger)
	defer func() { assert.NoError(t, r3.Close()) }()
	for i, s := range []*Service{r1, r2, r3} {
		assert.Equal(t, ids[i], atomic.LoadUint64(&s.store.haKeeperReplicaID))
	}
	waitLeader(t, []*store{r1.store, r2.store, r3.store}, 10*time.Second)
	// Node 3 has no stale initial-ID record, but bootstrap must still leave
	// its persisted replacement running.
	bootstrapCfg := c3
	bootstrapCfg.BootstrapConfig.BootstrapCluster = true
	bootstrapCfg.BootstrapConfig.InitHAKeeperMembers = []string{"3:" + c3.UUID}
	require.NoError(t, r3.BootstrapHAKeeper(context.Background(), bootstrapCfg))
	assert.Equal(t, ids[2], atomic.LoadUint64(&r3.store.haKeeperReplicaID))
}

// transferLeaderTo requests that `target` become the leader for shard 0,
// retrying until it succeeds or the test deadline is hit.
func transferLeaderTo(t *testing.T, s *store, targetReplicaID uint64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		leaderID, _, ok, err := s.nh.GetLeaderID(hakeeper.DefaultHAKeeperShardID)
		if err == nil && ok && leaderID == targetReplicaID {
			return
		}
		_ = s.nh.RequestLeaderTransfer(hakeeper.DefaultHAKeeperShardID, targetReplicaID)
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("failed to transfer leader to replica=%d within deadline", targetReplicaID)
}

// waitLeader blocks until any of the given stores reports an elected leader
// for the HAKeeper shard (shard=0), or fails the test after timeout.
func waitLeader(t *testing.T, stores []*store, timeout time.Duration) uint64 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, s := range stores {
			leaderID, _, ok, err := s.nh.GetLeaderID(hakeeper.DefaultHAKeeperShardID)
			if err == nil && ok && leaderID != 0 {
				return leaderID
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no HAKeeper leader elected within %s", timeout)
	return 0
}

// commitRemoveReplica tells any surviving store to commit a REMOVE ConfChange
// for (shardID=0, replicaID). This simulates `L/Remove` on the cluster level
// without going through HAKeeper scheduler; the result is the same ConfChange
// in the raft log.
//
// The call retries on ErrShardNotReady / ErrRejected because the Delete
// ConfChange may race with a leader election in progress after svc3 was
// stopped. We assert within a time budget rather than on the first try.
func commitRemoveReplica(t *testing.T, s *store, replicaID uint64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		m, err := s.nh.SyncGetShardMembership(ctx, hakeeper.DefaultHAKeeperShardID)
		cancel()
		if err != nil {
			lastErr = err
			time.Sleep(100 * time.Millisecond)
			continue
		}
		ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
		err = s.nh.SyncRequestDeleteReplica(
			ctx2, hakeeper.DefaultHAKeeperShardID, replicaID, m.ConfigChangeID)
		cancel2()
		if err == nil {
			return
		}
		lastErr = err
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("failed to commit REMOVE within deadline: %v", lastErr)
}

// waitMembershipExcludesReplica waits for the gossip-backed membership view
// consumed by the zombie self-check, rather than sleeping for an assumed
// propagation interval.
func waitMembershipExcludesReplica(
	t *testing.T,
	address string,
	replicaID uint64,
) map[uint64]string {
	t.Helper()

	var members map[uint64]string
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()

		current, _, ok, err := getShardMembership(
			ctx,
			"",
			address,
			hakeeper.DefaultHAKeeperShardID,
		)
		if err != nil || !ok {
			return false
		}
		if _, present := current[replicaID]; present {
			return false
		}
		members = current
		return true
	}, 5*time.Second, 50*time.Millisecond)
	return members
}

// captureLogger returns a zap logger whose entries are recorded in the
// returned observer; mount it on a runtime via runtime.SetupServiceBasedRuntime
// to capture all runtime logs.
func captureLogger() (*zap.Logger, *observer.ObservedLogs) {
	core, logs := observer.New(zapcore.DebugLevel)
	return zap.New(core), logs
}

func countLogs(logs *observer.ObservedLogs, needle string) int {
	n := 0
	for _, e := range logs.All() {
		if strings.Contains(e.Message, needle) {
			n++
		}
	}
	return n
}

// restartService3 simulates the pod coming back up after shutdown. Its data
// dir (cfg3.FS + cfg3.DataDir) is preserved so loadMetadata reads the stale
// (shard=0, replicaID=3) record. NewService -> loadMetadata -> startReplicas
// is the exact path the real pod takes.
func restartService3(t *testing.T, cfg3 Config, zlog *zap.Logger) *Service {
	t.Helper()
	rt := runtime.NewRuntime(metadata.ServiceType_LOG, cfg3.UUID, zlog)
	runtime.SetupServiceBasedRuntime(cfg3.UUID, rt)
	s, err := NewService(cfg3,
		newFS(),
		nil,
		WithBackendFilter(func(msg morpc.Message, backendAddr string) bool { return true }),
		WithRuntime(rt),
	)
	require.NoError(t, err)
	return s
}

func publishHAKeeperMembership(t *testing.T, s *store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := s.addLogStoreHeartbeat(ctx, s.getHeartbeatMessage())
	require.NoError(t, err)
}

// TestZombieRepro_WithFix exercises the full scenario using the real
// GetShardInfo RPC. Expectation: on restart service3 detects via the
// self-check that its replicaID is not in cluster membership, skips
// StartReplica for shard 0, and logs the skip message.
func TestZombieRepro_WithFix(t *testing.T) {
	// Capture all zap logs emitted via runtime.Logger().
	obsLogger, logs := captureLogger()
	_ = logs // reserved for log-based assertion if runtimes are ever unified

	defer leaktest.AfterTest(t)()
	svc1, svc2, svc3, cfg1, cfg2, cfg3 := buildZombieCluster(t, obsLogger)

	waitLeader(t, []*store{svc1.store, svc2.store, svc3.store}, 10*time.Second)
	// Pin leader to replica 1 so we can deterministically drive REMOVE after
	// stopping svc3.
	transferLeaderTo(t, svc1.store, 1)

	// Stop service3 -- simulates pod going down.
	// Close() stops all replicas AND the nodehost. We need the DataDir/FS to
	// survive for the restart, which is fine because cfg3.FS is a separate
	// in-memory FS we still hold a reference to.
	require.NoError(t, svc3.Close())

	// Now commit REMOVE(shardID=0, replicaID=3) via the leader. Service3 is
	// already down so only survivors {1, 2} apply this ConfChange to their
	// membership.
	commitRemoveReplica(t, svc1.store, 3)

	// Wait for the exact gossip-backed membership view used by the self-check.
	members := waitMembershipExcludesReplica(t, cfg1.LogServiceServiceAddr(), 3)
	t.Logf("post-REMOVE membership: %v", members)
	waitMembershipExcludesReplica(t, cfg2.LogServiceServiceAddr(), 3)

	// A single configured seed must discover the other surviving voter before
	// classifying the persisted replica as removed.
	cfg3.HAKeeperClientConfig.ServiceAddresses = []string{cfg1.LogServiceServiceAddr()}
	t.Logf("cfg3.HAKeeperClientConfig.ServiceAddresses = %v", cfg3.HAKeeperClientConfig.ServiceAddresses)

	// Now restart service3 (same DataDir, same FS). This walks through
	// loadMetadata (reads stale record with replicaID=3) then startReplicas
	// (which invokes checkZombieReplicas).
	svc3b := restartService3(t, cfg3, obsLogger)
	defer func() {
		assert.NoError(t, svc3b.Close())
		assert.NoError(t, svc1.Close())
		assert.NoError(t, svc2.Close())
	}()

	// Expectation (with fix): the self-check identifies replicaID=3 as a
	// zombie and startReplicas() skips it.
	// Observable signals:
	// 1. haKeeperReplicaID was NOT set to 3 (startHAKeeperReplica sets it
	//    atomically; remaining 0 proves startHAKeeperReplica was skipped).
	// 2. nh.GetNodeHostInfo.LogInfo does not contain (shard=0, replica=3)
	//    because nh.StartReplica was never called for the zombie.
	// 3. Unlike the without-fix run, svc3b does NOT spam preVote/no-leader
	//    traffic. But that is harder to assert without log capture; the
	//    other two are sufficient.
	haReplicaID := atomic.LoadUint64(&svc3b.store.haKeeperReplicaID)
	assert.Equal(t, uint64(0), haReplicaID,
		"haKeeperReplicaID must remain unset because startHAKeeperReplica was skipped")

	// ShardInfoList enumerates the replicas actually being driven by
	// dragonboat on this NodeHost (i.e. state machine is running). We
	// assert the zombie replica is NOT in this list.
	info := svc3b.store.nh.GetNodeHostInfo(dragonboat.NodeHostInfoOption{SkipLogInfo: true})
	for _, si := range info.ShardInfoList {
		if si.ShardID == hakeeper.DefaultHAKeeperShardID && si.ReplicaID == 3 {
			t.Fatalf("zombie replica (shard=0, replica=3) must NOT be an active shard after fix")
		}
	}

	// Symmetrically, svc3b does not participate in raft at all for shard 0,
	// so GetLeaderID returns ok=false -- proving the pod is clean and
	// waiting rather than spinning.
	_, _, ok2, _ := svc3b.store.nh.GetLeaderID(hakeeper.DefaultHAKeeperShardID)
	assert.False(t, ok2,
		"svc3b has no running replica for shard 0 so GetLeaderID must be ok=false")
}

// TestZombieRepro_DiscoveryOnly exercises the production configuration from
// #27803: the restarting store has only a discovery address, while the two
// surviving HAKeeper voters have already removed its persisted replica ID.
// The self-check must resolve the HAKeeper leader through discovery and use
// its replicated CheckerState, never a random proxy-selected gossip answer.
func TestZombieRepro_DiscoveryOnly(t *testing.T) {
	obsLogger, _ := captureLogger()

	defer leaktest.AfterTest(t)()
	svc1, svc2, svc3, cfg1, _, cfg3 := buildZombieCluster(t, obsLogger)

	waitLeader(t, []*store{svc1.store, svc2.store, svc3.store}, 10*time.Second)
	transferLeaderTo(t, svc1.store, 1)
	require.NoError(t, svc3.Close())
	commitRemoveReplica(t, svc1.store, 3)
	waitMembershipExcludesReplica(t, cfg1.LogServiceServiceAddr(), 3)

	// Workers are disabled in this deterministic fixture, so publish one
	// heartbeat explicitly. HAKeeper's replicated LogState now contains the
	// exact post-REMOVE membership its scheduler uses in production.
	publishHAKeeperMembership(t, svc1.store)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	state, err := svc1.store.getCheckerStateWithContext(ctx)
	cancel()
	require.NoError(t, err)
	shard, ok := state.LogState.Shards[hakeeper.DefaultHAKeeperShardID]
	require.True(t, ok)
	require.NotZero(t, shard.Epoch)
	_, stalePresent := shard.Replicas[3]
	require.False(t, stalePresent)

	// A live LogService endpoint stands in for the discovery reverse proxy: the
	// wire protocol is identical, and connectByReverseProxy first asks it for
	// the current HAKeeper leader before issuing GET_CLUSTER_STATE.
	cfg3.HAKeeperClientConfig.ServiceAddresses = nil
	cfg3.HAKeeperClientConfig.DiscoveryAddress = cfg1.LogServiceServiceAddr()
	svc3b := restartService3(t, cfg3, obsLogger)
	defer func() {
		assert.NoError(t, svc3b.Close())
		assert.NoError(t, svc1.Close())
		assert.NoError(t, svc2.Close())
	}()

	assert.True(t, svc3b.store.isSkippedZombie(hakeeper.DefaultHAKeeperShardID, 3))
	assert.Zero(t, atomic.LoadUint64(&svc3b.store.haKeeperReplicaID))
	info := svc3b.store.nh.GetNodeHostInfo(dragonboat.NodeHostInfoOption{SkipLogInfo: true})
	for _, si := range info.ShardInfoList {
		if si.ShardID == hakeeper.DefaultHAKeeperShardID && si.ReplicaID == 3 {
			t.Fatalf("discovery-only restart resurrected removed replica (shard=0, replica=3)")
		}
	}
}

// TestZombieRepro_WithoutFix disables the self-check via getShardMembershipFn
// and exercises the pre-fix behavior. Expectation: startReplicas() happily
// starts replicaID=3 again as an active shard even though it is no longer in
// the cluster membership.
func TestZombieRepro_WithoutFix(t *testing.T) {
	obsLogger, logs := captureLogger()

	defer leaktest.AfterTest(t)()
	svc1, svc2, svc3, cfg1, _, cfg3 := buildZombieCluster(t, obsLogger)

	waitLeader(t, []*store{svc1.store, svc2.store, svc3.store}, 10*time.Second)
	transferLeaderTo(t, svc1.store, 1)

	require.NoError(t, svc3.Close())
	commitRemoveReplica(t, svc1.store, 3)
	waitMembershipExcludesReplica(t, cfg1.LogServiceServiceAddr(), 3)

	// Disable the self-check: stub getShardMembershipFn to behave as if no peer
	// is reachable (this is what the pre-fix code path is equivalent to --
	// it never queried membership at all, so "I assume everything is fine"
	// is the pre-fix behavior).
	origFn := getShardMembershipFn
	defer func() { getShardMembershipFn = origFn }()
	getShardMembershipFn = func(ctx context.Context, sid, address string, shardID uint64) (map[uint64]string, uint64, bool, error) {
		return nil, 1, false, nil // shard unknown -> fallback = not a zombie
	}
	originalCommitted := getCommittedShardMembershipFn
	defer func() { getCommittedShardMembershipFn = originalCommitted }()
	getCommittedShardMembershipFn = func(context.Context, string, string, uint64) (map[uint64]string, uint64, error) {
		return nil, 0, dragonboat.ErrShardNotFound
	}

	svc3b := restartService3(t, cfg3, obsLogger)
	defer func() {
		assert.NoError(t, svc3b.Close())
		assert.NoError(t, svc1.Close())
		assert.NoError(t, svc2.Close())
	}()

	// Expectation (without fix): startHAKeeperReplica WAS called for
	// replicaID=3, so haKeeperReplicaID is set and the replica is in
	// GetNodeHostInfo.LogInfo. No "skip starting zombie replica" log line.
	skipCount := countLogs(logs, "skip starting zombie replica")
	assert.Equal(t, 0, skipCount, "without fix there should be no zombie-skip log")

	haReplicaID := atomic.LoadUint64(&svc3b.store.haKeeperReplicaID)
	assert.Equal(t, uint64(3), haReplicaID,
		"without fix, startHAKeeperReplica sets haKeeperReplicaID to the stale replicaID")

	info := svc3b.store.nh.GetNodeHostInfo(dragonboat.NodeHostInfoOption{SkipLogInfo: true})
	found := false
	for _, si := range info.ShardInfoList {
		if si.ShardID == hakeeper.DefaultHAKeeperShardID && si.ReplicaID == 3 {
			found = true
			break
		}
	}
	assert.True(t, found, "without fix, zombie replica (shard=0, replica=3) IS an active shard")
}
