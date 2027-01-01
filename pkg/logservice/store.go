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
	"errors"
	"fmt"
	"maps"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/lni/dragonboat/v4"
	cli "github.com/lni/dragonboat/v4/client"
	"github.com/lni/dragonboat/v4/config"
	"github.com/lni/dragonboat/v4/plugin/tan"
	"github.com/lni/dragonboat/v4/plugin/tee"
	"github.com/lni/dragonboat/v4/raftpb"
	sm "github.com/lni/dragonboat/v4/statemachine"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/bootstrap"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/checkers"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/task"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
)

type storeMeta struct {
	serviceAddress string
}

func (l *storeMeta) marshal() []byte {
	return []byte(l.serviceAddress)
}

func (l *storeMeta) unmarshal(data []byte) {
	l.serviceAddress = string(data)
}

func isUserUpdate(cmd []byte) bool {
	return parseCmdTag(cmd) == pb.UserEntryUpdate
}

func isSetLeaseHolderUpdate(cmd []byte) bool {
	return parseCmdTag(cmd) == pb.LeaseHolderIDUpdate
}

func getNodeHostConfig(cfg Config, fs fileservice.FileService) config.NodeHostConfig {
	meta := storeMeta{
		serviceAddress: cfg.LogServiceServiceAddr(),
	}
	if cfg.GossipProbeInterval.Duration == 0 {
		panic("cfg.GossipProbeInterval.Duration is 0")
	}
	logdb := config.GetTinyMemLogDBConfig()
	logdb.KVWriteBufferSize = cfg.LogDBBufferSize
	logdbFactory := (config.LogDBFactory)(nil)
	logdbFactory = tan.Factory
	logdb.MaxLogFileSize = cfg.LogDBMaxLogFileSize
	logdb.DisablePrealloc = cfg.LogDBDisablePrealloc
	if cfg.UseTeeLogDB {
		logutil.Warn("using tee based logdb backed by pebble and tan, for testing purposes only")
		logdbFactory = tee.TanPebbleLogDBFactory
	}
	c := config.NodeHostConfig{
		DeploymentID:        cfg.DeploymentID,
		NodeHostID:          cfg.UUID,
		NodeHostDir:         cfg.DataDir,
		RTTMillisecond:      cfg.RTTMillisecond,
		AddressByNodeHostID: true,
		RaftAddress:         cfg.RaftServiceAddr(),
		ListenAddress:       cfg.RaftListenAddr(),
		Expert: config.ExpertConfig{
			FS:           cfg.FS,
			LogDBFactory: logdbFactory,
			// FIXME: dragonboat need to be updated to make this field a first class
			// citizen
			TestGossipProbeInterval: cfg.GossipProbeInterval.Duration,
			LogDB:                   logdb,
			ExplicitHostname:        cfg.ExplicitHostname,
			MembershipImmovable:     cfg.MembershipImmovable,
		},
		Gossip: config.GossipConfig{
			BindAddress:      cfg.GossipListenAddr(),
			AdvertiseAddress: cfg.GossipServiceAddr(),
			Seed:             cfg.GossipSeedAddresses,
			Meta:             meta.marshal(),
			CanUseSelfAsSeed: cfg.GossipAllowSelfAsSeed,
		},
	}
	if cfg.ArchiveLogEnabled {
		c.Expert.ArchiveIO = newArchiveIO(cfg.FS, fs)
	}
	return c
}

func getRaftConfig(shardID uint64, replicaID uint64) config.Config {
	return config.Config{
		ShardID:             shardID,
		ReplicaID:           replicaID,
		CheckQuorum:         true,
		PreVote:             true,
		ElectionRTT:         10,
		HeartbeatRTT:        1,
		OrderedConfigChange: true,
	}
}

// store manages log shards including the HAKeeper shard on each node.
type store struct {
	cfg               Config
	nh                *dragonboat.NodeHost
	haKeeperReplicaID uint64
	checker           hakeeper.Checker
	alloc             hakeeper.IDAllocator
	stopper           *stopper.Stopper
	tickerStopper     *stopper.Stopper
	runtime           runtime.Runtime

	bootstrapCheckCycles uint64
	bootstrapMgr         *bootstrap.Manager

	taskScheduler hakeeper.TaskScheduler

	mu struct {
		sync.Mutex
		metadata metadata.LogStore
		// skippedZombies records the newest absence observed at startup for
		// each skipped local replica. Keep it while this store is open so a
		// delayed Start cannot undo a Kill that leaves Raft files behind.
		skippedZombies map[zombieKey]startupAbsence
	}
	shardSnapshotInfo shardSnapshotInfo
	snapshotMgr       *snapshotManager

	// onReplicaChanged is a called when the replicas on the store changes.
	onReplicaChanged func(shardID uint64, replicaID uint64, typ ChangeType)
}

func newLogStore(cfg Config,
	taskServiceGetter func() taskservice.TaskService,
	onReplicaChanged func(shardID uint64, replicaID uint64, typ ChangeType),
	rt runtime.Runtime,
	fs fileservice.FileService,
) (*store, error) {
	nh, err := dragonboat.NewNodeHost(getNodeHostConfig(cfg, fs))
	if err != nil {
		return nil, err
	}
	hakeeperConfig := cfg.GetHAKeeperConfig()
	rt.SubLogger(runtime.SystemInit).Info("HAKeeper Timeout Configs",
		zap.Int64("LogStoreTimeout", int64(hakeeperConfig.LogStoreTimeout)),
		zap.Int64("DNStoreTimeout", int64(hakeeperConfig.TNStoreTimeout)),
		zap.Int64("CNStoreTimeout", int64(hakeeperConfig.CNStoreTimeout)),
	)
	ls := &store{
		cfg:           cfg,
		nh:            nh,
		checker:       checkers.NewCoordinator(cfg.UUID, hakeeperConfig),
		taskScheduler: task.NewScheduler(cfg.UUID, taskServiceGetter, hakeeperConfig),
		alloc:         newIDAllocator(),
		stopper:       stopper.NewStopper("log-store"),
		tickerStopper: stopper.NewStopper("hakeeper-ticker"),
		runtime:       rt,

		shardSnapshotInfo: newShardSnapshotInfo(),
		snapshotMgr:       newSnapshotManager(&cfg),
		onReplicaChanged:  onReplicaChanged,
	}
	ls.mu.metadata = metadata.LogStore{UUID: cfg.UUID}
	if err := ls.stopper.RunNamedTask("truncation-worker", func(ctx context.Context) {
		rt.SubLogger(runtime.SystemInit).Info("logservice truncation worker started")
		ls.truncationWorker(ctx)
	}); err != nil {
		return nil, err
	}
	return ls, nil
}

// newLogStoreWithRetry mainly used in tests which create new log store.
// If an error occurred and the error is syscall.EADDRINUSE, retry to
// create a new log store instance.
func newLogStoreWithRetry(
	genCfg func() Config,
	taskServiceGetter func() taskservice.TaskService,
	onReplicaChanged func(shardID uint64, replicaID uint64, typ ChangeType),
	rt runtime.Runtime,
	fs fileservice.FileService,
) (*store, error) {
	for {
		s, err := newLogStore(genCfg(), taskServiceGetter, onReplicaChanged, rt, fs)
		if err != nil {
			if strings.Contains(err.Error(), "address already in use") {
				continue
			}
			return nil, err
		}
		return s, nil
	}
}

func (l *store) close() error {
	l.tickerStopper.Stop()
	l.stopper.Stop()
	if l.nh != nil {
		l.nh.Close()
	}
	return nil
}

func (l *store) id() string {
	return l.nh.ID()
}

// zombieKey identifies a locally-persisted (shardID, replicaID) tuple
// that may no longer be a member of the cluster.
type zombieKey struct {
	shardID   uint64
	replicaID uint64
}

// getShardMembershipFn is overridable in tests. Production code uses the real
// getShardMembership RPC defined in shardinfo.go.
//
// Unlike GetShardInfo, getShardMembership does not require the queried peer
// to know the current leader — a crucial property for the zombie self-check,
// since the failure mode that produces zombies is exactly the one where
// HAKeeper has no elected leader.
var getShardMembershipFn = getShardMembership

// getCommittedShardMembershipFn is overridable in tests. A successful reply is
// a linearizable Raft membership read, unlike the gossip view above.
var getCommittedShardMembershipFn = getCommittedShardMembership

type startupAbsence struct {
	epoch uint64
	// genesisPrefixOnly applies to the configured HAKeeper voter with a
	// retained Raft record and no MatrixOne replica metadata.
	genesisPrefixOnly bool
}

var zombieSelfCheckTimeout = 2 * time.Second

// checkZombieReplicas queries live shard membership for each locally-known
// voting (shardID, replicaID) pair and returns the set of pairs whose
// replicaID is no longer present in the cluster's membership map.
//
// Non-voting replicas are deliberately not checked. The gossip-backed
// registry that feeds the membership RPC only carries voting nodes
// (dragonboat's ShardView.Nodes is populated from Membership.Addresses and
// omits NonVotings and Witnesses), so a zombie check driven by that view
// cannot distinguish a removed non-voting replica from a legitimate one
// that simply does not appear in ShardView.Nodes. Skipping non-voting
// replicas here is safe because a non-voting zombie cannot block raft
// quorum — the cascading "no HAKeeper leader -> no L/Kill" failure that
// motivated this fix is specific to voting members. Non-voting zombies
// remain subject to HAKeeper's existing checkZombie cleanup path.
//
// For each voting record the probe iterates every configured concrete service
// address, skipping addresses that resolve to this store's own logservice
// listener — probing self is useless because startReplicas runs before the RPC
// server has started. DiscoveryAddress-only deployments skip this check because
// a reverse proxy address cannot establish unanimity across concrete peers.
//
// Every peer's gossip-backed membership view is eventually consistent, so a
// single authoritative reply is not enough: a stale peer could either hide a
// real zombie (it still lists the removed replica) or falsely flag a
// freshly-added replica (it has not yet learned of the ADD). To be robust
// against both, the classification rule is unanimous-absence: probe every
// reachable peer, and mark the replica as a zombie only when at least one
// peer answered authoritatively AND every authoritative reply reports the
// replicaID as absent. If any reachable peer still lists the replica, we
// defer to that peer and treat the replica as legitimate — HAKeeper's
// existing L/Kill path is still free to clean it up later via the normal
// recovery flow.
//
// Unanimous absence across the peers that answered is still not proof for a
// replica with local MatrixOne metadata: a single stale gossip reply plus an
// unreachable peer would satisfy it. Such a persisted replica is skipped only
// when a quorum-backed Raft membership read from a peer confirms that the
// replica is no longer a member. If no peer can serve that read (no quorum,
// older peer, or budget exhausted), the replica is kept and HAKeeper remains
// responsible for cleanup. Records listed in bare have Raft files but no
// MatrixOne metadata; they keep the gossip-only classification.
//
// The check is best-effort: if no peer answers authoritatively (RPC
// failure, address is self, or every peer reports "shard unknown"), the
// shard is treated as "not a zombie" so legitimate cold-start scenarios
// are not blocked. The whole sweep is bounded by zombieSelfCheckTimeout;
// if the budget expires, any replicas not already classified are treated as
// not-a-zombie and normal startup continues.
func (l *store) checkZombieReplicas(
	ctx context.Context, shards []metadata.LogShard, bare map[zombieKey]struct{},
) map[zombieKey]startupAbsence {
	zombies := make(map[zombieKey]startupAbsence)
	if len(shards) == 0 {
		return zombies
	}

	addresses := l.zombieCheckAddresses()
	if len(addresses) == 0 {
		return zombies
	}

	var initial map[uint64]string
	if l.cfg.BootstrapConfig.BootstrapCluster && l.getReplicaID(hakeeper.DefaultHAKeeperShardID) == -1 {
		initial, _ = l.cfg.GetInitHAKeeperMembers()
	}
	logger := l.runtime.Logger()
	ctx, cancel := context.WithTimeout(ctx, zombieSelfCheckTimeout)
	defer cancel()
	for _, rec := range shards {
		if ctx.Err() != nil {
			return zombies
		}
		if rec.NonVoting {
			continue
		}
		var authoritative, presentReplies int
		var absence startupAbsence
		owner, configured := initial[rec.ReplicaID]
		absence.genesisPrefixOnly = rec.ShardID == hakeeper.DefaultHAKeeperShardID && configured && owner == l.cfg.UUID
		for _, address := range addresses {
			if ctx.Err() != nil {
				return zombies
			}
			members, epoch, ok, err := getShardMembershipFn(ctx, l.cfg.UUID, address, rec.ShardID)
			if err != nil {
				logger.Warn("zombie self-check: getShardMembership failed",
					zap.String("address", address),
					zap.Uint64("shardID", rec.ShardID),
					zap.Uint64("replicaID", rec.ReplicaID),
					zap.Error(err))
				continue
			}
			if !ok {
				continue
			}
			authoritative++
			absence.epoch = max(absence.epoch, epoch)
			if _, present := members[rec.ReplicaID]; present {
				presentReplies++
			}
			absence.genesisPrefixOnly = absence.genesisPrefixOnly &&
				pb.IsInitialMembershipPrefix(initial, members, nil, epoch)
		}
		if authoritative == 0 || presentReplies != 0 {
			continue
		}
		key := zombieKey{shardID: rec.ShardID, replicaID: rec.ReplicaID}
		if _, ok := bare[key]; !ok {
			var removed bool
			if absence, removed = l.confirmRemoval(ctx, addresses, rec, absence); !removed {
				logger.Warn("zombie self-check: keep persisted replica, removal not confirmed by Raft membership",
					zap.Uint64("shardID", rec.ShardID),
					zap.Uint64("replicaID", rec.ReplicaID))
				continue
			}
		}
		zombies[key] = absence
	}
	return zombies
}

// confirmRemoval asks peers for a quorum-backed Raft membership read. The
// first successful reply decides. Errors, including loss of quorum, leave the
// removal unconfirmed.
func (l *store) confirmRemoval(
	ctx context.Context,
	addresses []string,
	rec metadata.LogShard,
	absence startupAbsence,
) (startupAbsence, bool) {
	for _, address := range addresses {
		if ctx.Err() != nil {
			return absence, false
		}
		members, epoch, err := getCommittedShardMembershipFn(ctx, l.cfg.UUID, address, rec.ShardID)
		if err != nil {
			l.runtime.Logger().Warn("zombie self-check: committed membership read failed",
				zap.String("address", address),
				zap.Uint64("shardID", rec.ShardID),
				zap.Uint64("replicaID", rec.ReplicaID),
				zap.Error(err))
			continue
		}
		if _, present := members[rec.ReplicaID]; present {
			return absence, false
		}
		absence.epoch = max(absence.epoch, epoch)
		return absence, true
	}
	return absence, false
}

// zombieCheckAddresses returns the ordered list of concrete peer addresses to
// probe during the zombie self-check. DiscoveryAddress is deliberately not
// used here: it may be a reverse proxy that randomly selects one backend, and
// a single backend's gossip view cannot satisfy the unanimous-absence rule.
// Entries that resolve to the local logservice listener are filtered out —
// probing self cannot produce a useful answer because the RPC server has not
// been started yet at this point.
func (l *store) zombieCheckAddresses() []string {
	selfAddrs := map[string]struct{}{
		l.cfg.LogServiceListenAddr():  {},
		l.cfg.LogServiceServiceAddr(): {},
	}
	delete(selfAddrs, "")

	var addresses []string
	seen := make(map[string]struct{})
	add := func(a string) {
		if a == "" {
			return
		}
		if _, isSelf := selfAddrs[a]; isSelf {
			return
		}
		if _, dup := seen[a]; dup {
			return
		}
		seen[a] = struct{}{}
		addresses = append(addresses, a)
	}

	for _, a := range l.cfg.HAKeeperClientConfig.ServiceAddresses {
		add(a)
	}
	return addresses
}

// isSkippedZombie reports whether startReplicas's membership self-check
// already classified (shardID, replicaID) as a zombie and chose not to
// start it. Used by bootstrap paths to honor the same decision rather
// than re-starting a replica we have deemed removed.
func (l *store) isSkippedZombie(shardID, replicaID uint64) bool {
	_, skipped := l.skippedZombie(shardID, replicaID)
	return skipped
}

func (l *store) skippedZombie(shardID, replicaID uint64) (startupAbsence, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	absence, skipped := l.mu.skippedZombies[zombieKey{shardID: shardID, replicaID: replicaID}]
	return absence, skipped
}

func (l *store) canBootstrapHAKeeper(replicaID uint64, members map[uint64]string) bool {
	key := zombieKey{shardID: hakeeper.DefaultHAKeeperShardID, replicaID: replicaID}
	l.mu.Lock()
	defer l.mu.Unlock()
	absence, skipped := l.mu.skippedZombies[key]
	if !skipped {
		return true
	}
	if !absence.genesisPrefixOnly {
		return false
	}

	initial, err := l.cfg.GetInitHAKeeperMembers()
	if err != nil || members[replicaID] != l.id() || !maps.Equal(initial, members) {
		return false
	}
	if registry, ok := l.nh.GetNodeHostRegistry(); ok {
		if shard, ok := registry.GetShardInfo(key.shardID); ok && shard.ConfigChangeIndex >= absence.epoch {
			if shard.Nodes[replicaID] != l.id() &&
				!pb.IsInitialMembershipPrefix(members, shard.Nodes, shard.NonVotingNodes, shard.ConfigChangeIndex) {
				return false
			}
		}
	}
	// Keep the absence epoch for scheduled Starts. Only the startup caller
	// may try the original bootstrap once; Dragonboat validates the complete
	// configured map against the retained files.
	absence.genesisPrefixOnly = false
	l.mu.skippedZombies[key] = absence
	return true
}

// A newer local gossip view can correct a stale startup observation. Older
// views must not let a delayed Start reopen the skipped replica.
func (l *store) canStartScheduledReplica(replica pb.Replica, nonVoting, persisted bool, initialMembers map[uint64]string) bool {
	shardID, replicaID := replica.ShardID, replica.ReplicaID
	absence, skipped := l.skippedZombie(shardID, replicaID)
	epoch := absence.epoch
	initialSize := uint64(len(initialMembers))
	if !skipped && replica.Epoch == 0 && initialSize == 0 {
		if !persisted {
			return true
		}
		// Released Starts carry no membership epoch. Dragonboat may
		// retain bootstrap data after MO removes its replica record.
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, record := range l.mu.metadata.Shards {
			if record.ShardID == shardID && record.ReplicaID == replicaID && record.NonVoting == nonVoting {
				return true
			}
		}
		return false
	}

	// A committed heartbeat can confirm an orphan even after quorum is lost.
	// If local gossip already knows a later configuration, honor that view.
	// A non-voter can be present at an index where it was absent as a voter.
	initialConfirmed := initialSize != 0
	if skipped && initialConfirmed {
		// Dragonboat applies the initial AddNode entries in replica ID order.
		rank := uint64(1)
		for id := range initialMembers {
			if id < replicaID {
				rank++
			}
		}
		initialConfirmed = epoch < rank
	}
	confirmed := initialConfirmed || replica.Epoch > epoch ||
		nonVoting && replica.Epoch != 0 && replica.Epoch == epoch
	registry, ok := l.nh.GetNodeHostRegistry()
	if !ok {
		return confirmed
	}
	shard, ok := registry.GetShardInfo(shardID)
	if !ok || shard.ConfigChangeIndex < replica.Epoch ||
		shard.ConfigChangeIndex < epoch || shard.ConfigChangeIndex == epoch && !nonVoting {
		return confirmed
	}
	if shard.ConfigChangeIndex < initialSize {
		return pb.IsInitialMembershipPrefix(initialMembers, shard.Nodes, shard.NonVotingNodes, shard.ConfigChangeIndex) &&
			(confirmed || shard.Nodes[replicaID] == l.id())
	}
	members := shard.Nodes
	if nonVoting {
		members = shard.NonVotingNodes
	}
	return members[replicaID] == l.id()
}

func (l *store) startReplicas(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	shards := l.getShards()
	probes := append([]metadata.LogShard(nil), shards...)
	local := make(map[zombieKey]struct{}, len(shards))
	for _, rec := range shards {
		local[zombieKey{shardID: rec.ShardID, replicaID: rec.ReplicaID}] = struct{}{}
	}
	// Kill and stale cleanup can leave bootstrap records behind. Include
	// their voting membership in the existing bounded startup check.
	bare := make(map[zombieKey]struct{})
	for _, node := range l.nh.GetNodeHostInfo(dragonboat.DefaultNodeHostInfoOption).LogInfo {
		key := zombieKey{shardID: node.ShardID, replicaID: node.ReplicaID}
		if _, ok := local[key]; !ok {
			bare[key] = struct{}{}
			probes = append(probes, metadata.LogShard{
				LogShardRecord: metadata.LogShardRecord{ShardID: node.ShardID}, ReplicaID: node.ReplicaID,
			})
		}
	}
	zombies := l.checkZombieReplicas(ctx, probes, bare)
	if err := ctx.Err(); err != nil {
		return err
	}
	// A store cannot run two replicas of one shard, whatever their roles.
	// A replacement leaves the old record behind until cleanup, and without
	// a quorum its removal cannot be confirmed. HAKeeper never adds a store
	// that is already a member, so the replica started last on this store is
	// the current one. Records are appended when a replica first starts and
	// are never reordered. Replica IDs are not a valid order: each HAKeeper
	// leader allocates from its own cached range, so a replacement can get a
	// smaller ID than the replica it replaces.
	newest := make(map[uint64]uint64)
	for _, rec := range shards {
		newest[rec.ShardID] = rec.ReplicaID
	}
	for _, rec := range shards {
		key := zombieKey{shardID: rec.ShardID, replicaID: rec.ReplicaID}
		if _, zombie := zombies[key]; !zombie && rec.ReplicaID != newest[rec.ShardID] {
			l.runtime.Logger().Warn("skip superseded replica during restart",
				zap.Uint64("shardID", rec.ShardID),
				zap.Uint64("replicaID", rec.ReplicaID),
				zap.Uint64("newestReplicaID", newest[rec.ShardID]))
			// No later membership epoch can make an older ID valid again.
			zombies[key] = startupAbsence{epoch: math.MaxUint64}
		}
	}
	l.mu.Lock()
	l.mu.skippedZombies = zombies
	l.mu.Unlock()

	for _, rec := range shards {
		if _, isZombie := zombies[zombieKey{shardID: rec.ShardID, replicaID: rec.ReplicaID}]; isZombie {
			l.runtime.Logger().Warn(
				"skip starting zombie replica, waiting for HAKeeper to re-add",
				zap.Uint64("shardID", rec.ShardID),
				zap.Uint64("replicaID", rec.ReplicaID))
			continue
		}
		if rec.ShardID == hakeeper.DefaultHAKeeperShardID {
			if !rec.NonVoting {
				if err := l.startHAKeeperReplica(rec.ReplicaID, nil, false); err != nil {
					return err
				}
			} else {
				if err := l.startHAKeeperNonVotingReplica(rec.ReplicaID, nil, false); err != nil {
					return err
				}
			}
		} else {
			if !rec.NonVoting {
				if err := l.startReplica(rec.ShardID, rec.ReplicaID, nil, false); err != nil {
					return err
				}
			} else {
				if err := l.startNonVotingReplica(rec.ShardID, rec.ReplicaID, nil, false); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (l *store) startHAKeeperReplica(replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join bool) error {
	raftConfig := getRaftConfig(hakeeper.DefaultHAKeeperShardID, replicaID)
	if err := l.nh.StartReplica(initialReplicas,
		join, hakeeper.NewStateMachine, raftConfig); err != nil {
		return err
	}
	l.addMetadata(hakeeper.DefaultHAKeeperShardID, replicaID, false)
	atomic.StoreUint64(&l.haKeeperReplicaID, replicaID)
	if !l.cfg.DisableWorkers {
		if err := l.tickerStopper.RunNamedTask("hakeeper-ticker", func(ctx context.Context) {
			l.runtime.SubLogger(runtime.SystemInit).Info("HAKeeper ticker started")
			l.ticker(ctx)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (l *store) startHAKeeperNonVotingReplica(replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join bool) error {
	raftConfig := getRaftConfig(hakeeper.DefaultHAKeeperShardID, replicaID)
	raftConfig.IsNonVoting = true
	if err := l.nh.StartReplica(initialReplicas,
		join, hakeeper.NewStateMachine, raftConfig); err != nil {
		return err
	}
	l.addMetadata(hakeeper.DefaultHAKeeperShardID, replicaID, true)
	atomic.StoreUint64(&l.haKeeperReplicaID, replicaID)
	if !l.cfg.DisableWorkers {
		if err := l.tickerStopper.RunNamedTask("hakeeper-ticker", func(ctx context.Context) {
			l.runtime.SubLogger(runtime.SystemInit).Info("HAKeeper ticker started")
			l.ticker(ctx)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (l *store) startReplica(shardID uint64, replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join bool) error {
	return l.startDataReplica(shardID, replicaID, initialReplicas, join, false)
}

func (l *store) startNonVotingReplica(shardID uint64, replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join bool) error {
	return l.startDataReplica(shardID, replicaID, initialReplicas, join, true)
}

func (l *store) startDataReplica(shardID, replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join, nonVoting bool) error {
	if shardID == hakeeper.DefaultHAKeeperShardID {
		return moerr.NewInvalidInputNoCtxf("shardID %d does not match DefaultHAKeeperShardID %d", shardID, hakeeper.DefaultHAKeeperShardID)
	}
	if err := l.openDataReplica(shardID, replicaID, initialReplicas, join, nonVoting); err != nil {
		return err
	}
	if l.onReplicaChanged != nil {
		l.onReplicaChanged(shardID, replicaID, AddReplica)
	}
	return nil
}

func (l *store) openDataReplica(shardID, replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join, nonVoting bool) error {
	// Publish the NodeHost claim and metadata together with respect to stale
	// replica cleanup. The external replica callback runs after unlocking.
	l.mu.Lock()
	defer l.mu.Unlock()
	cfg := getRaftConfig(shardID, replicaID)
	cfg.IsNonVoting = nonVoting
	if err := l.snapshotMgr.Init(shardID, replicaID); err != nil {
		return err
	}
	if err := l.nh.StartReplica(initialReplicas, join, newStateMachine, cfg); err != nil {
		return err
	}
	l.addMetadataLocked(shardID, replicaID, nonVoting)
	return nil
}

func (l *store) stopReplica(shardID uint64, replicaID uint64) error {
	if shardID == hakeeper.DefaultHAKeeperShardID {
		defer func() {
			atomic.StoreUint64(&l.haKeeperReplicaID, 0)
		}()
	}
	if err := l.nh.StopReplica(shardID, replicaID); err != nil {
		return err
	}
	if l.onReplicaChanged != nil {
		l.onReplicaChanged(shardID, replicaID, DelReplica)
	}
	return nil
}

func (l *store) requestLeaderTransfer(shardID uint64, targetReplicaID uint64) error {
	return l.nh.RequestLeaderTransfer(shardID, targetReplicaID)
}

func (l *store) addReplica(shardID uint64, replicaID uint64,
	target dragonboat.Target, cci uint64) error {
	// Set timeout to a little bigger value to prevent Timeout Error and
	// returns a dragonboat.ErrRejected at last, in which case, it will take
	// longer time to finish this operation.
	ctx, cancel := context.WithTimeoutCause(context.Background(), time.Second*5, moerr.CauseAddReplica)
	defer cancel()
	err := l.retryShardRequest(ctx, false, func() error {
		return l.nh.SyncRequestAddReplica(ctx, shardID, replicaID, target, cci)
	})
	return moerr.AttachCause(ctx, err)
}

func (l *store) addNonVotingReplica(
	shardID uint64,
	replicaID uint64,
	target dragonboat.Target,
	cci uint64,
) error {
	ctx, cancel := context.WithTimeoutCause(context.Background(), time.Second*5, moerr.CauseAddNonVotingReplica)
	defer cancel()
	err := l.retryShardRequest(ctx, false, func() error {
		return l.nh.SyncRequestAddNonVoting(ctx, shardID, replicaID, target, cci)
	})
	return moerr.AttachCause(ctx, err)
}

func (l *store) removeReplica(shardID uint64, replicaID uint64, cci uint64) error {
	ctx, cancel := context.WithTimeoutCause(context.Background(), time.Second, moerr.CauseRemoveReplica)
	defer cancel()
	err := l.retryShardRequest(ctx, false, func() error {
		return l.nh.SyncRequestDeleteReplica(ctx, shardID, replicaID, cci)
	})
	if err != nil {
		return moerr.AttachCause(ctx, err)
	}
	l.removeMetadata(shardID, replicaID)
	if l.onReplicaChanged != nil {
		l.onReplicaChanged(shardID, replicaID, DelReplica)
	}
	return nil
}

func (l *store) addLogShard(ctx context.Context, addLogShard pb.AddLogShard) error {
	cmd := hakeeper.GetAddLogShardCmd(addLogShard)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if _, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("failed to propose add log shard",
			zap.Uint64("shard ID", addLogShard.ShardID),
			zap.Error(err),
		)
		return handleNotHAKeeperError(ctx, err)
	}
	return nil
}

func (l *store) checkHealth(shardID uint64) error {
	opts := dragonboat.NodeHostInfoOption{
		SkipLogInfo: true,
	}
	nhi := l.nh.GetNodeHostInfo(opts)
	for _, ci := range nhi.ShardInfoList {
		if ci.ShardID == shardID {
			if ci.Pending {
				return moerr.NewInternalErrorNoCtxf("shard %d is pending on store %s",
					shardID, l.cfg.UUID)
			}
			break
		}
	}
	cs, err := l.getCheckerState()
	if err != nil {
		return err
	}
	storeInfo, ok := cs.LogState.Stores[l.cfg.UUID]
	if ok {
		if storeInfo.Tick >= cs.Tick {
			return nil
		}
		if (cs.Tick-storeInfo.Tick)*uint64(l.cfg.HAKeeperTickInterval.Duration) >
			uint64(l.cfg.HAKeeperConfig.LogStoreTimeout.Duration) {
			return moerr.NewInternalErrorNoCtxf("log store %s of shard %d expired",
				l.cfg.UUID, shardID)
		} else {
			return nil
		}
	} else {
		return moerr.NewInternalErrorNoCtxf("shard %d not started on store %s",
			shardID, l.cfg.UUID)
	}
}

// Match Dragonboat's in-flight error classification between attempts.
func shardContextError(ctx context.Context) error {
	switch ctx.Err() {
	case context.Canceled:
		return dragonboat.ErrCanceled
	case context.DeadlineExceeded:
		return dragonboat.ErrTimeout
	}
	return nil
}

// Only proposals retry ErrSystemBusy. A completed operation wins over a
// concurrent cancellation, which must never turn success into a retry.
func (l *store) retryShardRequest(ctx context.Context, retryBusy bool, request func() error) error {
	for attempt := 1; ; attempt++ {
		err := request()
		if err == nil {
			return nil
		}
		if attempt > 1 && errors.Is(err, dragonboat.ErrTimeoutTooSmall) {
			return dragonboat.ErrTimeout
		}
		retry := errors.Is(err, dragonboat.ErrShardNotReady) ||
			(retryBusy && errors.Is(err, dragonboat.ErrSystemBusy))
		if !retry {
			return err
		}

		delay := time.Duration(max(1, l.cfg.RTTMillisecond/2)) * time.Millisecond
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		// The timer and cancellation can become ready together.
		if err := shardContextError(ctx); err != nil {
			return err
		}
	}
}

func (l *store) propose(ctx context.Context,
	session *cli.Session, cmd []byte) (sm.Result, error) {
	var result sm.Result
	err := l.retryShardRequest(ctx, true, func() error {
		var err error
		result, err = l.nh.SyncPropose(ctx, session, cmd)
		return err
	})
	if err != nil {
		return sm.Result{}, err
	}
	return result, nil
}

func (l *store) read(ctx context.Context,
	shardID uint64, query interface{}) (interface{}, error) {
	var result any
	err := l.retryShardRequest(ctx, false, func() error {
		var err error
		result, err = l.nh.SyncRead(ctx, shardID, query)
		return err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (l *store) getOrExtendTNLease(ctx context.Context,
	shardID uint64, tnID uint64) error {
	return l.proposeTNLease(ctx, shardID, getSetLeaseHolderCmd(tnID))
}

func (l *store) proposeTNLease(ctx context.Context, shardID uint64, cmd []byte) error {
	session := l.nh.GetNoOPSession(shardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		return err
	}
	if len(result.Data) > 0 {
		return moerr.NewNotLeaseHolder(ctx, binaryEnc.Uint64(result.Data))
	}
	return nil
}

func (l *store) truncateLog(ctx context.Context,
	shardID uint64, index Lsn) error {
	session := l.nh.GetNoOPSession(shardID)
	cmd := getSetTruncatedLsnCmd(index)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		l.runtime.Logger().Error("propose truncate log cmd failed", zap.Error(err))
		return err
	}
	if result.Value > 0 {
		l.runtime.Logger().Error(fmt.Sprintf("shardID %d already truncated to index %d", shardID, result.Value))
		return moerr.NewInvalidTruncateLsn(ctx, shardID, result.Value)
	}
	return nil
}

func (l *store) append(ctx context.Context,
	shardID uint64, cmd []byte) (Lsn, error) {
	session := l.nh.GetNoOPSession(shardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		l.runtime.Logger().Error("propose failed", zap.Error(err))
		return 0, err
	}
	if len(result.Data) > 0 {
		l.runtime.Logger().Error("not current lease holder", zap.Uint64("data", binaryEnc.Uint64(result.Data)))
		return 0, moerr.NewNotLeaseHolder(ctx, binaryEnc.Uint64(result.Data))
	}
	if result.Value == 0 {
		panic(moerr.NewInvalidState(ctx, "unexpected Lsn value"))
	}
	return result.Value, nil
}

func (l *store) getTruncatedLsn(ctx context.Context,
	shardID uint64) (uint64, error) {
	v, err := l.read(ctx, shardID, truncatedLsnQuery{})
	if err != nil {
		return 0, err
	}
	return v.(uint64), nil
}

func (l *store) tsoUpdate(ctx context.Context, count uint64) (uint64, error) {
	cmd := getTsoUpdateCmd(count)
	session := l.nh.GetNoOPSession(firstLogShardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		l.runtime.Logger().Error("failed to propose tso updat", zap.Error(err))
		return 0, err
	}
	return result.Value, nil
}

func handleNotHAKeeperError(ctx context.Context, err error) error {
	if err == nil {
		return err
	}
	if errors.Is(err, dragonboat.ErrShardNotFound) {
		return moerr.NewNoHAKeeper(ctx)
	}
	return err
}

func (l *store) addLogStoreHeartbeat(ctx context.Context,
	hb pb.LogStoreHeartbeat) (pb.CommandBatch, error) {
	data := MustMarshal(&hb)
	cmd := hakeeper.GetLogStoreHeartbeatCmd(data)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("propose failed", zap.Error(err))
		return pb.CommandBatch{}, handleNotHAKeeperError(ctx, err)
	} else {
		var cb pb.CommandBatch
		MustUnmarshal(&cb, result.Data)
		return cb, nil
	}
}

func (l *store) addCNStoreHeartbeat(ctx context.Context,
	hb pb.CNStoreHeartbeat) (pb.CommandBatch, error) {
	data := MustMarshal(&hb)
	cmd := hakeeper.GetCNStoreHeartbeatCmd(data)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("propose failed", zap.Error(err))
		return pb.CommandBatch{}, handleNotHAKeeperError(ctx, err)
	} else {
		var cb pb.CommandBatch
		MustUnmarshal(&cb, result.Data)
		return cb, nil
	}
}

func (l *store) cnAllocateID(ctx context.Context,
	req pb.CNAllocateID) (uint64, error) {
	cmd := hakeeper.GetAllocateIDCmd(req)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		l.runtime.Logger().Error("propose get id failed", zap.Error(err))
		return 0, err
	}
	if len(result.Data) != 0 {
		return 0, moerr.NewInternalError(ctx, string(result.Data))
	}
	if result.Value == 0 {
		return 0, moerr.NewInternalError(ctx, "HAKeeper is not ready for ID allocation")
	}
	return result.Value, nil
}

func (l *store) addTNStoreHeartbeat(ctx context.Context,
	hb pb.TNStoreHeartbeat) (pb.CommandBatch, error) {
	data := MustMarshal(&hb)
	cmd := hakeeper.GetTNStoreHeartbeatCmd(data)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("propose failed", zap.Error(err))
		return pb.CommandBatch{}, handleNotHAKeeperError(ctx, err)
	} else {
		var cb pb.CommandBatch
		MustUnmarshal(&cb, result.Data)
		return cb, nil
	}
}

func (l *store) getCommandBatch(ctx context.Context,
	uuid string) (pb.CommandBatch, error) {
	v, err := l.read(ctx,
		hakeeper.DefaultHAKeeperShardID, &hakeeper.ScheduleCommandQuery{UUID: uuid})
	if err != nil {
		return pb.CommandBatch{}, handleNotHAKeeperError(ctx, err)
	}
	return *(v.(*pb.CommandBatch)), nil
}

func (l *store) getClusterDetails(ctx context.Context) (pb.ClusterDetails, error) {
	v, err := l.read(ctx,
		hakeeper.DefaultHAKeeperShardID, &hakeeper.ClusterDetailsQuery{Cfg: l.cfg.GetHAKeeperConfig()})
	if err != nil {
		return pb.ClusterDetails{}, handleNotHAKeeperError(ctx, err)
	}
	return *(v.(*pb.ClusterDetails)), nil
}

func (l *store) addScheduleCommands(ctx context.Context,
	term uint64, cmds []pb.ScheduleCommand) error {
	cmd := hakeeper.GetUpdateCommandsCmd(term, cmds)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		return handleNotHAKeeperError(ctx, err)
	}
	if len(result.Data) != 0 {
		return moerr.NewInternalError(ctx,
			"HAKeeper rejected schedule commands while recovery ID watermarks are pending")
	}
	return nil
}

// CN mutations share one caller budget for the quorum read and proposal.
func (l *store) cnStoreExists(ctx context.Context, id string) (bool, error) {
	state, err := l.getCheckerStateWithContext(ctx)
	if err != nil {
		return false, err
	}
	// A successful read can race cancellation. Do not start a write in that case.
	if err := shardContextError(ctx); err != nil {
		return false, err
	}
	_, ok := state.CNState.Stores[id]
	return ok, nil
}

func (l *store) updateCNLabel(ctx context.Context, label pb.CNStoreLabel) error {
	exists, err := l.cnStoreExists(ctx, label.UUID)
	if err != nil {
		return err
	}
	if !exists {
		return moerr.NewInternalErrorf(ctx, "CN [%s] does not exist", label.UUID)
	}
	cmd := hakeeper.GetUpdateCNLabelCmd(label)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("failed to propose CN label",
			zap.String("label", label.String()),
			zap.Error(err))
		return handleNotHAKeeperError(ctx, err)
	} else {
		var cb pb.CommandBatch
		MustUnmarshal(&cb, result.Data)
		return nil
	}
}

func (l *store) updateCNWorkState(ctx context.Context, workState pb.CNWorkState) error {
	exists, err := l.cnStoreExists(ctx, workState.UUID)
	if err != nil {
		return err
	}
	if !exists {
		return moerr.NewInternalErrorf(ctx, "CN [%s] does not exist", workState.UUID)
	}
	cmd := hakeeper.GetUpdateCNWorkStateCmd(workState)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("failed to propose CN work state",
			zap.String("cn", workState.UUID),
			zap.Error(err))
		return handleNotHAKeeperError(ctx, err)
	} else {
		var cb pb.CommandBatch
		MustUnmarshal(&cb, result.Data)
		return nil
	}
}

func (l *store) patchCNStore(ctx context.Context, stateLabel pb.CNStateLabel) error {
	exists, err := l.cnStoreExists(ctx, stateLabel.UUID)
	if err != nil {
		return err
	}
	if !exists {
		return moerr.NewInternalErrorf(ctx, "CN [%s] does not exist", stateLabel.UUID)
	}
	cmd := hakeeper.GetPatchCNStoreCmd(stateLabel)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("failed to propose CN patch store",
			zap.String("cn", stateLabel.UUID),
			zap.Error(err))
		return handleNotHAKeeperError(ctx, err)
	} else {
		var cb pb.CommandBatch
		MustUnmarshal(&cb, result.Data)
		return nil
	}
}

func (l *store) deleteCNStore(ctx context.Context, cnStore pb.DeleteCNStore) error {
	exists, err := l.cnStoreExists(ctx, cnStore.StoreID)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	cmd := hakeeper.GetDeleteCNStoreCmd(cnStore)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("failed to propose delete CN store",
			zap.String("cn", cnStore.StoreID),
			zap.Error(err))
		return handleNotHAKeeperError(ctx, err)
	} else {
		var cb pb.CommandBatch
		MustUnmarshal(&cb, result.Data)
		return nil
	}
}

func (l *store) addProxyHeartbeat(ctx context.Context, hb pb.ProxyHeartbeat) (pb.CommandBatch, error) {
	data := MustMarshal(&hb)
	cmd := hakeeper.GetProxyHeartbeatCmd(data)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("propose failed", zap.Error(err))
		return pb.CommandBatch{}, handleNotHAKeeperError(ctx, err)
	} else {
		var cb pb.CommandBatch
		MustUnmarshal(&cb, result.Data)
		return cb, nil
	}
}

func (l *store) updateNonVotingReplicaNum(ctx context.Context, num uint64) error {
	cmd := hakeeper.GetUpdateNonVotingReplicaNumCmd(num)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if _, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("failed to propose update non-voting-replica-num",
			zap.Uint64("num", num),
			zap.Error(err))
		return handleNotHAKeeperError(ctx, err)
	}
	return nil
}

func (l *store) updateNonVotingLocality(ctx context.Context, locality pb.Locality) error {
	cmd := hakeeper.GetUpdateNonVotingLocality(locality)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if _, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("failed to propose update non-voting-locality",
			zap.Any("locality", locality),
			zap.Error(err))
		return handleNotHAKeeperError(ctx, err)
	}
	return nil
}

func (l *store) getLatestLsn(ctx context.Context, shardID uint64) (uint64, error) {
	v, err := l.read(ctx, shardID, indexQuery{})
	if err != nil {
		return 0, err
	}
	return v.(uint64), nil
}

func (l *store) setRequiredLsn(ctx context.Context, shardID uint64, lsn Lsn) error {
	session := l.nh.GetNoOPSession(shardID)
	cmd := getSetRequiredLsnCmd(lsn)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		l.runtime.Logger().Error("propose set required lsn cmd failed", zap.Error(err))
		return err
	}
	if result.Value > 0 {
		l.runtime.Logger().Warn(fmt.Sprintf("shardID %d already set required to lsn %d", shardID, result.Value))
	}
	return nil
}

func (l *store) getRequiredLsn(ctx context.Context, shardID uint64) (uint64, error) {
	v, err := l.read(ctx, shardID, requiredLsnQuery{})
	if err != nil {
		return 0, err
	}
	return v.(uint64), nil
}

func (l *store) decodeCmd(ctx context.Context, e raftpb.Entry) []byte {
	if e.Type == raftpb.ApplicationEntry {
		panic(moerr.NewInvalidState(ctx, "unexpected entry type"))
	}
	if e.Type == raftpb.EncodedEntry {
		if e.Cmd[0] != 0 {
			panic(moerr.NewInvalidState(ctx, "unexpected cmd header"))
		}
		return e.Cmd[1:]
	}
	panic(moerr.NewInvalidState(ctx, "invalid cmd"))
}

func isRaftInternalEntry(e raftpb.Entry) bool {
	if len(e.Cmd) == 0 {
		return true
	}
	return e.Type == raftpb.ConfigChangeEntry || e.Type == raftpb.MetadataEntry
}

func (l *store) markEntries(ctx context.Context,
	view logReadView, entries []raftpb.Entry) ([]pb.LogRecord, error) {
	if len(entries) == 0 {
		return []pb.LogRecord{}, nil
	}
	result := make([]pb.LogRecord, 0, len(entries))
	leaseHolder := view.initialLease
	for _, e := range entries {
		if isRaftInternalEntry(e) {
			// raft internal stuff
			result = append(result, LogRecord{
				Type: pb.Internal,
				Lsn:  e.Index,
			})
			continue
		}
		cmd := l.decodeCmd(ctx, e)
		if isSetLeaseHolderUpdate(cmd) {
			if lease, ok := view.leaseChanges[e.Index]; ok {
				leaseHolder = lease
			}
			result = append(result, LogRecord{
				Type: pb.LeaseUpdate,
				Lsn:  e.Index,
			})
			continue
		}
		if isUserUpdate(cmd) {
			// Raft retains user proposals even when the state machine rejects
			// them. Keep their physical position without exposing WAL payloads.
			if leaseHolder != 0 && parseLeaseHolderID(cmd) != leaseHolder {
				result = append(result, LogRecord{Type: pb.LeaseRejected, Lsn: e.Index})
				continue
			}
			result = append(result, LogRecord{
				Data: cmd,
				Type: pb.UserRecord,
				Lsn:  e.Index,
			})
		}
	}
	return result, nil
}

func getNextIndex(entries []raftpb.Entry, firstIndex Lsn, lastIndex Lsn) Lsn {
	if len(entries) == 0 {
		return firstIndex
	}
	lastResultIndex := entries[len(entries)-1].Index
	if lastResultIndex+1 < lastIndex {
		return lastResultIndex + 1
	}
	return firstIndex
}

func (l *store) queryLog(ctx context.Context, shardID uint64,
	firstIndex Lsn, maxSize uint64) ([]LogRecord, Lsn, error) {
	v, err := l.read(ctx, shardID, logReadQuery{firstIndex: firstIndex})
	if err != nil {
		return nil, 0, err
	}
	view := v.(logReadView)
	// FIXME: check whether lastIndex >= firstIndex
	rs, err := l.nh.QueryRaftLog(shardID, firstIndex, view.index+1, maxSize)
	if err != nil {
		l.runtime.Logger().Error("QueryRaftLog failed", zap.Error(err))
		return nil, 0, err
	}
	select {
	case v := <-rs.ResultC():
		if v.Completed() {
			entries, logRange := v.RaftLogs()
			next := getNextIndex(entries, firstIndex, logRange.LastIndex)
			results, err := l.markEntries(ctx, view, entries)
			if err != nil {
				l.runtime.Logger().Error("markEntries failed", zap.Error(err))
				return nil, 0, err
			}
			return results, next, nil
		} else if v.RequestOutOfRange() {
			// FIXME: add more details to the log, what is the available range
			l.runtime.Logger().Error("OutOfRange query found")
			return nil, 0, dragonboat.ErrInvalidRange
		}
		panic(moerr.NewInvalidState(ctx, "unexpected rs state"))
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}
}

func (l *store) queryLogLsn(ctx context.Context, shardID uint64, ts time.Time) (Lsn, error) {
	rs, err := l.nh.QueryLogLsn(shardID, ts)
	if err != nil {
		l.runtime.Logger().Error("QueryLogLsn failed", zap.Error(err))
		return 0, err
	}
	select {
	case v := <-rs.ResultC():
		if v.Completed() {
			_, logRange := v.RaftLogs()
			return logRange.FirstIndex, nil
		} else if v.RequestOutOfRange() {
			l.runtime.Logger().Error("OutOfRange query found, could not find the Lsn")
			return 0, dragonboat.ErrInvalidRange
		}
		panic(moerr.NewInvalidState(ctx, "unexpected rs state"))
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

type checkerStateGetter func() (*pb.CheckerState, uint64)

func (l *store) tickerForTaskSchedule(
	ctx context.Context,
	duration time.Duration,
	getCheckerState checkerStateGetter,
) {
	ticker := time.NewTicker(duration)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			state, _ := getCheckerState()
			if state != nil && state.State == pb.HAKeeperRunning {
				l.taskSchedule(state)
			}

		case <-ctx.Done():
			return
		}

		// l.taskSchedule could be blocking a long time, this extra select
		// can give a chance immediately to check the ctx status when it resumes.
		select {
		case <-ctx.Done():
			return
		default:
			// nothing to do
		}
	}

}

// startTaskScheduleTicker keeps task scheduling independent from the HAKeeper
// tick loop while making tickerStopper own and join it before NodeHost.Close.
func (l *store) startTaskScheduleTicker(
	getCheckerState checkerStateGetter,
) error {
	return l.tickerStopper.RunNamedTask(
		"hakeeper-task-scheduler",
		func(ctx context.Context) {
			l.tickerForTaskSchedule(
				ctx,
				l.cfg.HAKeeperCheckInterval.Duration,
				getCheckerState,
			)
		},
	)
}

func (l *store) ticker(ctx context.Context) {
	if l.cfg.HAKeeperTickInterval.Duration == 0 {
		panic("invalid HAKeeperTickInterval")
	}
	l.runtime.Logger().Info("Hakeeper interval configs",
		zap.Int64("HAKeeperTickInterval", int64(l.cfg.HAKeeperTickInterval.Duration)),
		zap.Int64("HAKeeperCheckInterval", int64(l.cfg.HAKeeperCheckInterval.Duration)))
	ticker := time.NewTicker(l.cfg.HAKeeperTickInterval.Duration)
	defer ticker.Stop()
	if l.cfg.HAKeeperCheckInterval.Duration == 0 {
		panic("invalid HAKeeperCheckInterval")
	}
	defer func() {
		l.runtime.Logger().Info("HAKeeper ticker stopped")
	}()
	haTicker := time.NewTicker(l.cfg.HAKeeperCheckInterval.Duration)
	defer haTicker.Stop()

	// moving task schedule from the ticker normal routine to a
	// separate goroutine can avoid the hakeeper's health check and tick update
	// operations being blocked by task schedule, or the tick will be skipped and
	// can not correctly estimate the time passing.
	if err := l.startTaskScheduleTicker(l.getCheckerStateFromLeader); err != nil {
		return
	}

	for {
		select {
		case <-ticker.C:
			l.hakeeperTick()
		case <-haTicker.C:
			l.hakeeperCheck()
		case <-ctx.Done():
			return
		}

		select {
		case <-ctx.Done():
			return
		default:
		}
	}
}

func (l *store) isLeaderHAKeeper() (bool, uint64, error) {
	leaderID, term, ok, err := l.nh.GetLeaderID(hakeeper.DefaultHAKeeperShardID)
	if err != nil {
		return false, 0, err
	}
	replicaID := atomic.LoadUint64(&l.haKeeperReplicaID)
	return ok && replicaID != 0 && leaderID == replicaID, term, nil
}

// TODO: add test for this
func (l *store) hakeeperTick() {
	isLeader, _, err := l.isLeaderHAKeeper()
	if err != nil {
		l.runtime.Logger().Error("failed to get HAKeeper Leader ID", zap.Error(err))
		return
	}

	if isLeader {
		cmd := hakeeper.GetTickCmd()
		ctx, cancel := context.WithTimeoutCause(context.Background(), hakeeperDefaultTimeout, moerr.CauseHakeeperTick)
		defer cancel()
		session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
		if _, err := l.propose(ctx, session, cmd); err != nil {
			err = moerr.AttachCause(ctx, err)
			l.runtime.Logger().Error("propose tick failed", zap.Error(err))
			return
		}
	}
}

func (l *store) getHeartbeatMessage() pb.LogStoreHeartbeat {
	m := pb.LogStoreHeartbeat{
		UUID:           l.id(),
		RaftAddress:    l.cfg.RaftServiceAddr(),
		ServiceAddress: l.cfg.LogServiceServiceAddr(),
		GossipAddress:  l.cfg.GossipServiceAddr(),
		Replicas:       make([]pb.LogReplicaInfo, 0),
		Locality:       l.cfg.getLocality(),
	}
	opts := dragonboat.NodeHostInfoOption{
		SkipLogInfo: true,
	}
	nhi := l.nh.GetNodeHostInfo(opts)
	for _, ci := range nhi.ShardInfoList {
		if ci.Pending {
			l.runtime.Logger().Info(fmt.Sprintf("shard %d is pending, not included into the heartbeat",
				ci.ShardID))
			continue
		}
		if ci.ConfigChangeIndex == 0 {
			panic("ci.ConfigChangeIndex is 0")
		}
		replicaInfo := pb.LogReplicaInfo{
			LogShardInfo: pb.LogShardInfo{
				ShardID:  ci.ShardID,
				Replicas: ci.Nodes,
				// NonVotingReplicas are the non-voting replicas.
				NonVotingReplicas: ci.NonVotingNodes,
				Epoch:             ci.ConfigChangeIndex,
				LeaderID:          ci.LeaderID,
				Term:              ci.Term,
			},
			ReplicaID: ci.ReplicaID,
			// the non-voting role is only known to replica itself.
			IsNonVoting: ci.IsNonVoting,
		}
		// FIXME: why we need this?
		if replicaInfo.Replicas == nil {
			replicaInfo.Replicas = make(map[uint64]dragonboat.Target)
		}
		m.Replicas = append(m.Replicas, replicaInfo)
	}
	return m
}

// leaderID returns the leader ID of the specified shard.
func (l *store) leaderID(shardID uint64) (uint64, error) {
	leaderID, _, ok, err := l.nh.GetLeaderID(shardID)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	return leaderID, nil
}
