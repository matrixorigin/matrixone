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

package logservice

import (
	"context"
	"fmt"
	"maps"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
	"github.com/lni/vfs"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/stretchr/testify/require"
)

// Run readiness probes synchronously so a failed phase cannot leave a probe
// running during service cleanup.
func waitForRecovery(t *testing.T, parent context.Context, phase string, timeout, interval time.Duration, probe func(context.Context) error) {
	t.Helper()
	phaseCtx, stop := context.WithTimeout(parent, timeout)
	defer stop()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var lastErr error
	for {
		if err := phaseCtx.Err(); err != nil {
			t.Fatalf("%s: %v; last observation: %v", phase, err, lastErr)
		}
		lastErr = probe(phaseCtx)
		if lastErr == nil {
			return
		}
		select {
		case <-phaseCtx.Done():
			t.Fatalf("%s: %v; last observation: %v", phase, phaseCtx.Err(), lastErr)
		case <-ticker.C:
		}
	}
}

func waitForRecoveryPeers(t *testing.T, ctx context.Context, timeout time.Duration, a, b *Service) {
	t.Helper()
	waitForRecovery(t, ctx, "discover both Raft peers", timeout, 30*time.Millisecond, func(context.Context) error {
		for _, pair := range [2][2]*Service{{a, b}, {b, a}} {
			local, peer := pair[0], pair[1]
			registry, ok := local.store.nh.GetNodeHostRegistry()
			if !ok {
				return fmt.Errorf("store %s has no registry", local.ID())
			}
			meta, ok := registry.GetMeta(peer.ID())
			if !ok || string(meta) != peer.cfg.LogServiceServiceAddr() {
				return fmt.Errorf("store %s has not discovered %s", local.ID(), peer.ID())
			}
		}
		return nil
	})
}

// A real disk-backed three-store Raft group. The retired store never returns:
// a surviving store must reopen its existing replica from an actual command.
func TestRecoverExistingReplicaWithoutRetiredStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	wait := func(phase string, timeout, interval time.Duration, probe func(context.Context) error) {
		t.Helper()
		waitForRecovery(t, ctx, phase, timeout, interval, probe)
	}
	var configs [3]Config
	var services [3]*Service
	members := make(map[uint64]string)
	seeds := make([]string, 0, len(configs))
	for i := range configs {
		configs[i] = getServiceTestConfig()
		useTestRPCSocket(t, &configs[i])
		// Keep election timeouts above the scheduling delays seen in a race suite.
		configs[i].RTTMillisecond = 100
		configs[i].DataDir = t.TempDir()
		configs[i].SnapshotExportDir = filepath.Join(configs[i].DataDir, "exported-snapshot")
		configs[i].FS = vfs.Default
		configs[i].LogDBDisablePrealloc = true
		configs[i].RPC.MaxMessageSize = DefaultConfig().RPC.MaxMessageSize
		seeds = append(seeds, getTestGossipAddress(configs[i].GossipPort))
		members[uint64(i+1)] = configs[i].UUID
	}
	for i := range configs {
		configs[i].GossipSeedAddresses = seeds
		configs[i].HAKeeperClientConfig.ServiceAddresses = nil
		for j := range configs {
			configs[i].HAKeeperClientConfig.ServiceAddresses = append(configs[i].HAKeeperClientConfig.ServiceAddresses, configs[j].LogServiceServiceAddr())
		}
	}
	open := func(i int) {
		t.Helper()
		s, err := NewService(configs[i], newFS(), nil)
		require.NoError(t, err)
		services[i] = s
	}
	connect := func(s *Service) LogHAKeeperClient {
		t.Helper()
		var client LogHAKeeperClient
		wait("connect to HAKeeper for "+s.ID(), 10*time.Second, 50*time.Millisecond, func(phaseCtx context.Context) error {
			attempt, stop := context.WithTimeout(phaseCtx, time.Second)
			candidate, err := NewLogHAKeeperClient(attempt, s.ID(), configs[2].GetHAKeeperClientConfig())
			stop()
			if err != nil {
				return err
			}
			t.Cleanup(func() { require.NoError(t, candidate.Close()) })
			client = candidate
			return nil
		})
		return client
	}
	for i := range configs {
		open(i)
		t.Cleanup(func() {
			if services[i] != nil {
				require.NoError(t, services[i].Close())
			}
		})
	}
	// The two initial voters need each other's Raft addresses before election.
	waitForRecoveryPeers(t, ctx, 10*time.Second, services[0], services[1])
	initialMembers := map[uint64]string{1: members[1], 2: members[2]}
	for i := 0; i < 2; i++ {
		require.NoError(t, services[i].store.startHAKeeperReplica(uint64(i+1), initialMembers, false))
	}
	readMembership := func(s *Service, shard uint64, expected map[uint64]string) *dragonboat.Membership {
		t.Helper()
		var membership *dragonboat.Membership
		phase := fmt.Sprintf("membership of shard %d on %s (want %v)", shard, s.ID(), expected)
		wait(phase, 12*time.Second, 30*time.Millisecond, func(phaseCtx context.Context) error {
			attempt, stop := context.WithTimeout(phaseCtx, time.Second)
			observed, err := s.store.nh.SyncGetShardMembership(attempt, shard)
			stop()
			if err != nil {
				if membership != nil {
					return fmt.Errorf("last members %v at config %d; read failed: %w", membership.Nodes, membership.ConfigChangeID, err)
				}
				return err
			}
			membership = observed
			if !maps.Equal(observed.Nodes, expected) {
				return fmt.Errorf("observed members %v at config %d", observed.Nodes, observed.ConfigChangeID)
			}
			return nil
		})
		return membership
	}
	// C is a previously joined voter, so this also exercises the released
	// branch's ordinary join=true restart path as a regression control.
	initial := readMembership(services[0], 0, initialMembers)
	require.NoError(t, services[0].store.nh.SyncRequestAddReplica(ctx, 0, 3, services[2].ID(), initial.ConfigChangeID))
	require.NoError(t, services[2].store.startHAKeeperReplica(3, nil, true))
	a, b, c := services[0], services[1], services[2]
	readMembership(c, 0, members)
	for i := range services {
		require.NoError(t, services[i].store.startReplica(1, uint64(i+1), members, false))
	}
	readMembership(a, 1, members)
	client := connect(c)
	// Before installing test commands, wait for a stable leader and committed
	// reports from all data voters. A successful client connection alone does
	// not imply that the first heartbeat can be committed.
	wait("initial committed data heartbeats", 12*time.Second, 50*time.Millisecond, func(phaseCtx context.Context) error {
		for _, service := range services {
			attempt, stop := context.WithTimeout(phaseCtx, time.Second)
			_, err := client.SendLogHeartbeat(attempt, service.store.getHeartbeatMessage())
			stop()
			if err != nil {
				return fmt.Errorf("heartbeat from %s: %w", service.ID(), err)
			}
		}
		attempt, stop := context.WithTimeout(phaseCtx, time.Second)
		state, err := client.GetClusterState(attempt)
		stop()
		if err != nil {
			return err
		}
		if !maps.Equal(members, state.LogState.Shards[1].Replicas) {
			return fmt.Errorf("unexpected data membership: %v", state.LogState.Shards[1].Replicas)
		}
		for id, uuid := range members {
			found := false
			for _, replica := range state.LogState.Stores[uuid].Replicas {
				if replica.ShardID == 1 && replica.ReplicaID == id && !replica.IsNonVoting {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("missing data voter %d on %s", id, uuid)
			}
		}
		return nil
	})
	old, err := a.store.nh.SyncPropose(ctx, a.store.nh.GetNoOPSession(1), getTestUserEntry())
	require.NoError(t, err)

	// A Start delivered while HAKeeper has quorum must still be able to restore
	// that quorum if a second voter goes away before command execution.
	require.NoError(t, c.store.stopReplica(0, 3))
	c.store.removeMetadata(0, 3)
	require.NoError(t, c.Close())
	services[2] = nil
	open(2)
	c = services[2]
	require.True(t, c.store.nh.HasNodeInfo(0, 3))
	require.Equal(t, int64(-1), c.store.getReplicaID(0))
	c.haClient = client
	controlStart := pb.ScheduleCommand{UUID: c.ID(), ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{ChangeType: pb.StartReplica, Replica: pb.Replica{ShardID: 0, ReplicaID: 3, UUID: c.ID()}}}
	readLeaderTerm := func() uint64 {
		t.Helper()
		var term uint64
		wait("find a HAKeeper leader", 10*time.Second, 30*time.Millisecond, func(context.Context) error {
			for _, service := range services {
				if service == nil {
					continue
				}
				leader, current, err := service.store.isLeaderHAKeeper()
				if err == nil && leader {
					term = current
					return nil
				}
			}
			return fmt.Errorf("neither surviving store reports the HAKeeper leader")
		})
		return term
	}
	term := readLeaderTerm()
	_, err = a.store.nh.SyncPropose(ctx, a.store.nh.GetNoOPSession(0), hakeeper.GetUpdateCommandsCmd(term, []pb.ScheduleCommand{controlStart}))
	require.NoError(t, err)
	batch, err := client.SendLogHeartbeat(ctx, c.store.getHeartbeatMessage())
	require.NoError(t, err)
	require.Len(t, batch.Commands, 1)
	require.Positive(t, batch.Commands[0].ConfigChange.Replica.Epoch)
	controlStart.ConfigChange.Replica.Epoch = batch.Commands[0].ConfigChange.Replica.Epoch
	require.Equal(t, []pb.ScheduleCommand{controlStart}, batch.Commands)
	require.NoError(t, b.Close())
	services[1] = nil
	attempt, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	_, err = a.store.nh.SyncGetShardMembership(attempt, 0)
	stop()
	require.Error(t, err, "one control voter cannot authorize its own recovery")
	c.handleCommands(batch.Commands)
	readMembership(c, 0, members)
	_, err = c.haClient.SendLogHeartbeat(ctx, c.store.getHeartbeatMessage())
	require.NoError(t, err, "the restored control quorum must accept replicated writes")

	// Preserve C's Dragonboat files while modeling missing MO replica metadata.
	require.NoError(t, c.store.stopReplica(1, 3))
	c.store.removeMetadata(1, 3)
	require.NoError(t, c.Close())
	services[2] = nil
	open(2)
	c = services[2]
	require.True(t, c.store.nh.HasNodeInfo(1, 3))
	_, _, _, err = c.store.nh.GetLeaderID(1)
	require.ErrorIs(t, err, dragonboat.ErrShardNotFound)
	attempt, stop = context.WithTimeout(ctx, 500*time.Millisecond)
	_, err = a.store.nh.SyncPropose(attempt, a.store.nh.GetNoOPSession(1), getTestUserEntry())
	stop()
	require.Error(t, err, "one surviving data voter must not commit")
	readMembership(c, 0, members)
	c.haClient = connect(c)
	_, err = c.haClient.SendLogHeartbeat(ctx, c.store.getHeartbeatMessage())
	require.NoError(t, err)
	start := pb.ScheduleCommand{UUID: c.ID(), ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{ChangeType: pb.StartReplica, Replica: pb.Replica{ShardID: 1, ReplicaID: 3, UUID: c.ID()}}}
	shutdown := pb.ScheduleCommand{UUID: c.ID(), ServiceType: pb.LogService, ShutdownStore: &pb.ShutdownStore{StoreID: c.ID()}}
	term = readLeaderTerm()
	_, err = a.store.nh.SyncPropose(ctx, a.store.nh.GetNoOPSession(0), hakeeper.GetUpdateCommandsCmd(term, []pb.ScheduleCommand{shutdown, start}))
	require.NoError(t, err)
	batch, err = c.haClient.SendLogHeartbeat(ctx, c.store.getHeartbeatMessage())
	require.NoError(t, err)
	require.Len(t, batch.Commands, 2)
	require.Positive(t, batch.Commands[1].ConfigChange.Replica.Epoch)
	start.ConfigChange.Replica.Epoch = batch.Commands[1].ConfigChange.Replica.Epoch
	require.Equal(t, []pb.ScheduleCommand{shutdown, start}, batch.Commands)
	c.handleCommands(batch.Commands)
	readMembership(c, 1, members)
	var next uint64
	wait("write after data quorum recovery", 10*time.Second, 30*time.Millisecond, func(phaseCtx context.Context) error {
		attempt, stop := context.WithTimeout(phaseCtx, 500*time.Millisecond)
		result, err := a.store.nh.SyncPropose(attempt, a.store.nh.GetNoOPSession(1), getTestUserEntry())
		stop()
		if err != nil {
			return err
		}
		next = result.Value
		if next <= old.Value {
			return fmt.Errorf("write index %d has not advanced past %d", next, old.Value)
		}
		return nil
	})
	wait("recovered voter catches up", 10*time.Second, 30*time.Millisecond, func(phaseCtx context.Context) error {
		attempt, stop := context.WithTimeout(phaseCtx, 300*time.Millisecond)
		lsn, err := c.store.getLatestLsn(attempt, 1)
		stop()
		if err != nil {
			return err
		}
		if lsn < next {
			return fmt.Errorf("LSN %d has not reached %d", lsn, next)
		}
		return nil
	})

}

func TestNonVotingStartReopensDisk(t *testing.T) {
	cfg := getServiceTestConfig()
	useTestRPCSocket(t, &cfg)
	cfg.DataDir = t.TempDir()
	cfg.SnapshotExportDir = filepath.Join(cfg.DataDir, "exported-snapshot")
	cfg.FS = vfs.Default
	cfg.LogDBDisablePrealloc = true
	var service *Service
	// Another process can claim the probed gossip port before the initial
	// bind. Reopen the successful address exactly once to catch leaked listeners.
	open := func(maxAttempts int) {
		t.Helper()
		for attempt := 1; ; attempt++ {
			var err error
			service, err = NewService(cfg, newFS(), nil)
			// Memberlist formats the bind error without wrapping the errno.
			if err == nil || attempt >= maxAttempts ||
				!strings.Contains(err.Error(), cfg.GossipListenAddr()+": bind: address already in use") {
				require.NoError(t, err)
				return
			}
			cfg.GossipPort = getTestGossipPort()
			cfg.GossipSeedAddresses[0] = getTestGossipAddress(cfg.GossipPort)
		}
	}
	t.Cleanup(func() {
		if service != nil {
			require.NoError(t, service.Close())
		}
	})
	open(3)
	start := pb.ScheduleCommand{UUID: service.ID(), ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{ChangeType: pb.StartNonVotingReplica,
			Replica: pb.Replica{UUID: service.ID(), ShardID: 1, ReplicaID: 2}}}
	service.handleCommands([]pb.ScheduleCommand{start})
	require.True(t, service.store.nh.HasNodeInfo(1, 2))
	require.NoError(t, service.store.stopReplica(1, 2))
	service.store.removeMetadata(1, 2)
	serviceID := service.ID()
	require.NoError(t, service.Close())
	service = nil

	open(1)
	require.Equal(t, serviceID, service.ID(), "restart must retain the original service identity")
	require.True(t, service.store.nh.HasNodeInfo(1, 2), "the original Raft bootstrap must remain on disk")
	service.handleCommands([]pb.ScheduleCommand{start})
	_, err := service.store.nh.GetNodeUser(1)
	require.ErrorIs(t, err, dragonboat.ErrShardNotFound, "an old Start cannot reopen an orphaned bootstrap")
	start.ConfigChange.Replica.Epoch = 1 // Simulate a confirmed heartbeat reply for the same non-voter.
	service.handleCommands([]pb.ScheduleCommand{start})
	var found bool
	for _, local := range service.store.nh.GetNodeHostInfo(dragonboat.NodeHostInfoOption{SkipLogInfo: true}).ShardInfoList {
		found = found || (local.ShardID == 1 && local.ReplicaID == 2)
	}
	require.True(t, found, "the non-voter must reopen its original Raft state")
	shards := service.store.getShards()
	require.Len(t, shards, 1)
	require.Equal(t, uint64(1), shards[0].ShardID)
	require.Equal(t, uint64(2), shards[0].ReplicaID)
	require.True(t, shards[0].NonVoting)
}

func TestInitialLogBootstrapReopensBeforeMetadataWasSaved(t *testing.T) {
	cfg := getServiceTestConfig()
	useTestRPCSocket(t, &cfg)
	cfg.DataDir = t.TempDir()
	cfg.SnapshotExportDir = filepath.Join(cfg.DataDir, "exported")
	cfg.FS = vfs.Default
	cfg.LogDBDisablePrealloc = true
	cfg.HAKeeperClientConfig.ServiceAddresses = nil

	var service *Service
	open := func() {
		t.Helper()
		var err error
		service, err = NewService(cfg, newFS(), nil)
		require.NoError(t, err)
	}
	open()
	t.Cleanup(func() {
		if service != nil {
			require.NoError(t, service.Close())
		}
	})

	const (
		phaseTimeout = 30 * time.Second
		control      = hakeeper.DefaultHAKeeperShardID
		shard        = uint64(1)
		replica      = uint64(2)
	)
	require.NoError(t, service.store.startHAKeeperReplica(1, map[uint64]string{1: cfg.UUID}, false))
	var term uint64
	hasLeader := func() bool {
		leader, observed, valid, err := service.store.nh.GetLeaderID(control)
		term = observed
		return err == nil && valid && leader == 1
	}
	require.Eventually(t, hasLeader, phaseTimeout, 25*time.Millisecond)
	// Give each operation its own budget. Reopening the on-disk store
	// must not use up the time available for the recovery assertions.
	propose := func(shardID uint64, command []byte) uint64 {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), phaseTimeout)
		defer cancel()
		session := service.store.nh.GetNoOPSession(shardID)
		result, err := service.store.propose(ctx, session, command)
		require.NoError(t, err, "propose on shard %d", shardID)
		return result.Value
	}
	initial := hakeeper.GetInitialClusterRequestCmd(1, 1, 1, 100, nil, nil)
	require.Equal(t, uint64(pb.HAKeeperCreated), propose(control, initial))

	members := map[uint64]string{replica: cfg.UUID}
	start := pb.ScheduleCommand{
		UUID: cfg.UUID, ServiceType: pb.LogService, Bootstrapping: true,
		ConfigChange: &pb.ConfigChange{
			ChangeType: pb.StartReplica, InitialMembers: members,
			Replica: pb.Replica{UUID: cfg.UUID, ShardID: shard, ReplicaID: replica},
		},
	}
	propose(control, hakeeper.GetUpdateCommandsCmd(term, []pb.ScheduleCommand{start}))

	// Leave the files produced by Dragonboat before openDataReplica can
	// save the new replica in MatrixOne's metadata.
	require.NoError(t, service.store.nh.StartReplica(members, false, newStateMachine, getRaftConfig(shard, replica)))
	require.Equal(t, int64(-1), service.store.getReplicaID(shard))
	require.NoError(t, service.Close())
	service = nil
	open()
	require.Eventually(t, hasLeader, phaseTimeout, 25*time.Millisecond)
	require.True(t, service.store.nh.HasNodeInfo(shard, replica))
	require.Equal(t, int64(-1), service.store.getReplicaID(shard))

	refuses := func(command pb.ScheduleCommand) {
		t.Helper()
		service.handleCommands([]pb.ScheduleCommand{command})
		_, err := service.store.nh.GetNodeUser(shard)
		require.ErrorIs(t, err, dragonboat.ErrShardNotFound)
		require.Equal(t, int64(-1), service.store.getReplicaID(shard))
	}
	ordinary := start
	ordinary.Bootstrapping = false
	refuses(ordinary)

	wrong := start
	change := *start.ConfigChange
	wrong.ConfigChange = &change
	change.InitialMembers = map[uint64]string{replica: "different-store"}
	refuses(wrong)
	// Dragonboat validates the complete set even when the recipient matches.
	change.InitialMembers = map[uint64]string{replica: cfg.UUID, 3: cfg.UUID}
	refuses(wrong)

	key := zombieKey{shardID: shard, replicaID: replica}
	markAbsent := func(epoch uint64) {
		service.store.mu.Lock()
		service.store.mu.skippedZombies[key] = startupAbsence{epoch: epoch}
		service.store.mu.Unlock()
	}
	threeVoters := map[uint64]string{1: "first", replica: cfg.UUID, 3: "third"}
	markAbsent(1)
	require.True(t, service.store.canStartScheduledReplica(start.ConfigChange.Replica, false, true, threeVoters))
	markAbsent(2)
	require.False(t, service.store.canStartScheduledReplica(start.ConfigChange.Replica, false, true, threeVoters))
	markAbsent(8)
	refuses(start)
	service.store.mu.Lock()
	delete(service.store.mu.skippedZombies, key)
	service.store.mu.Unlock()

	dialCtx, cancelDial := context.WithTimeout(t.Context(), phaseTimeout)
	client, err := NewLogHAKeeperClient(dialCtx, cfg.UUID, HAKeeperClientConfig{
		ServiceAddresses: []string{cfg.LogServiceServiceAddr()},
	})
	cancelDial()
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()
	heartbeat := func() pb.CommandBatch {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), phaseTimeout)
		defer cancel()
		batch, err := client.SendLogHeartbeat(ctx, service.store.getHeartbeatMessage())
		require.NoError(t, err)
		return batch
	}
	batch := heartbeat()
	require.Equal(t, []pb.ScheduleCommand{start}, batch.Commands)
	service.handleCommands(batch.Commands)
	require.Equal(t, int64(replica), service.store.getReplicaID(shard))

	require.Eventually(t, func() bool {
		leader, _, valid, err := service.store.nh.GetLeaderID(shard)
		return err == nil && valid && leader == replica
	}, phaseTimeout, 25*time.Millisecond, "the recovered data shard must elect a leader")
	propose(shard, getTestUserEntry())
	batch = heartbeat()
	require.Empty(t, batch.Commands, "the retained Start is acknowledged by the recovered replica")
}

func TestInitialHAKeeperOrphanRestoresQuorum(t *testing.T) {
	const (
		shard        = hakeeper.DefaultHAKeeperShardID
		phaseTimeout = 60 * time.Second
	)
	var configs [3]Config
	var services [3]*Service
	members := make(map[uint64]string, len(configs))
	var seeds, bootstrap, addresses [3]string
	for i := range configs {
		cfg := getServiceTestConfig()
		useTestRPCSocket(t, &cfg)
		cfg.DataDir = t.TempDir()
		cfg.SnapshotExportDir = filepath.Join(cfg.DataDir, "exported")
		cfg.FS = vfs.Default
		// Leave election headroom for disk and scheduling delays under -race.
		cfg.RTTMillisecond = 200
		cfg.LogDBDisablePrealloc = true
		configs[i] = cfg
		id := uint64(i + 1)
		members[id] = cfg.UUID
		seeds[i] = getTestGossipAddress(cfg.GossipPort)
		addresses[i] = cfg.LogServiceServiceAddr()
		bootstrap[i] = fmt.Sprintf("%d:%s", id, cfg.UUID)
	}
	for i := range configs {
		cfg := &configs[i]
		cfg.GossipSeedAddresses = seeds[:]
		cfg.HAKeeperClientConfig.ServiceAddresses = addresses[:]
		cfg.BootstrapConfig.BootstrapCluster = true
		cfg.BootstrapConfig.InitHAKeeperMembers = bootstrap[:]
		cfg.BootstrapConfig.NumOfLogShards = 1
		cfg.BootstrapConfig.NumOfTNShards = 1
		cfg.BootstrapConfig.NumOfLogShardReplicas = 3
	}

	open := func(i int) {
		t.Helper()
		s, err := NewService(configs[i], newFS(), nil)
		require.NoError(t, err)
		services[i] = s
	}
	closeStore := func(i int) {
		t.Helper()
		if s := services[i]; s != nil {
			services[i] = nil
			require.NoError(t, s.Close())
		}
	}
	for i := range configs {
		open(i)
		t.Cleanup(func() { closeStore(i) })
	}

	readMembership := func(i int) *dragonboat.Membership {
		t.Helper()
		nh := services[i].store.nh
		var membership *dragonboat.Membership
		phase := fmt.Sprintf("read HAKeeper membership from voter %d", i+1)
		waitForRecovery(t, t.Context(), phase, phaseTimeout, 30*time.Millisecond, func(ctx context.Context) error {
			leader, _, ok, err := nh.GetLeaderID(shard)
			if err != nil {
				return err
			}
			if !ok || leader == 0 {
				return fmt.Errorf("no elected leader")
			}
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			membership, err = nh.SyncGetShardMembership(attempt, shard)
			return err
		})
		return membership
	}
	waitForRecoveryPeers(t, t.Context(), phaseTimeout, services[0], services[1])
	require.NoError(t, services[0].store.startHAKeeperReplica(1, members, false))
	require.NoError(t, services[1].store.startHAKeeperReplica(2, members, false))
	require.Equal(t, members, readMembership(1).Nodes)

	// Dragonboat persists its bootstrap before MatrixOne writes its metadata.
	native := services[2].store.nh
	require.NoError(t, native.StartReplica(members, false, hakeeper.NewStateMachine, getRaftConfig(shard, 3)))
	require.True(t, native.HasNodeInfo(shard, 3))
	require.Equal(t, int64(-1), services[2].store.getReplicaID(shard))
	// Both voters must restart at their original Raft addresses. Check that
	// Close released each listener, then hold its port while the other voter
	// shuts down or recovers. Only Dragonboat serves Raft traffic.
	pause := func(i int) func() {
		t.Helper()
		closeStore(i)
		port, err := net.Listen("tcp4", configs[i].RaftAddress)
		require.NoError(t, err)
		t.Cleanup(func() {
			if port != nil {
				require.NoError(t, port.Close())
			}
		})
		return func() {
			t.Helper()
			require.NoError(t, port.Close())
			port = nil
			open(i)
		}
	}
	restartThird := pause(2)
	restartFirst := pause(0)

	prefix := pb.ShardInfoQueryResult{ShardID: shard, Epoch: 2, Replicas: map[uint64]pb.ReplicaInfo{
		1: {UUID: members[1]}, 2: {UUID: members[2]},
	}}
	var retired pb.ShardInfoQueryResult
	originalQuery := queryShardInfoRawFn
	t.Cleanup(func() { queryShardInfoRawFn = originalQuery })
	queryShardInfoRawFn = func(ctx context.Context, sid, address string, shardID uint64, includeExpired, excludeHardDown bool) (pb.ShardInfoQueryResult, bool, error) {
		if sid != configs[2].UUID || shardID != shard {
			return originalQuery(ctx, sid, address, shardID, includeExpired, excludeHardDown)
		}
		switch address {
		case addresses[1]:
			return prefix, true, nil
		case addresses[0]:
			return retired, retired.Epoch != 0, nil
		}
		return pb.ShardInfoQueryResult{}, false, nil
	}
	bootstrapStore := func() {
		t.Helper()
		s := services[2]
		require.True(t, s.store.nh.HasNodeInfo(shard, 3))
		require.Equal(t, int64(-1), s.store.getReplicaID(shard))
		ctx, cancel := context.WithTimeout(t.Context(), phaseTimeout)
		defer cancel()
		require.NoError(t, s.BootstrapHAKeeper(ctx, configs[2]))
	}
	restartThird()
	waitForRecoveryPeers(t, t.Context(), phaseTimeout, services[1], services[2])
	bootstrapStore()
	require.Equal(t, int64(3), services[2].store.getReplicaID(shard), "the valid voter must reopen")
	require.Equal(t, members, readMembership(1).Nodes)

	// A newer peer view proves retirement even when another peer has a prefix.
	restartFirst()
	waitForRecoveryPeers(t, t.Context(), phaseTimeout, services[0], services[1])
	services[2].store.removeMetadata(shard, 3)
	closeStore(2)
	require.Equal(t, members, readMembership(1).Nodes)
	commitRemoveReplica(t, services[1].store, 3)
	membership := readMembership(1)
	require.NotContains(t, membership.Nodes, uint64(3))
	require.Greater(t, membership.ConfigChangeID, uint64(len(members)))
	retired = pb.ShardInfoQueryResult{ShardID: shard, Epoch: membership.ConfigChangeID, Replicas: map[uint64]pb.ReplicaInfo{
		1: {UUID: membership.Nodes[1]}, 2: {UUID: membership.Nodes[2]},
	}}
	// The retired store has been offline while other test processes may have
	// claimed its old Raft port. The first restart above already checks recovery
	// at the original address; this one checks that retirement survives restart.
	configs[2].RaftAddress = getTestRaftAddress()
	open(2)
	bootstrapStore()
	_, err := services[2].store.nh.GetNodeUser(shard)
	require.ErrorIs(t, err, dragonboat.ErrShardNotFound)
	require.Equal(t, int64(-1), services[2].store.getReplicaID(shard))
}
