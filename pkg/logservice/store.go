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
	"sort"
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
	"github.com/matrixorigin/matrixone/pkg/defines"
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
	catalogExecutor catalogExecutor

	cfg                    Config
	nh                     *dragonboat.NodeHost
	haKeeperReplicaID      uint64
	commandDeliveryEnabled atomic.Bool
	checker                hakeeper.Checker
	alloc                  hakeeper.IDAllocator
	stopper                *stopper.Stopper
	tickerStopper          *stopper.Stopper
	runtime                runtime.Runtime

	// The ticker (and its task scheduler) lives until store.close, including
	// across local HAKeeper replica stop/start and voting-role changes.
	hakeeperTickerOnce  sync.Once
	hakeeperTickerErr   error
	hakeeperCheckWakeup chan struct{}

	bootstrapCheckDeadline time.Time
	bootstrapCheckTerm     uint64
	bootstrapMgr           *bootstrap.Manager
	lastBootstrapLogTime   time.Time
	bootstrapCommandsAdded func()
	tnWakeup               chan<- struct{}

	taskScheduler hakeeper.TaskScheduler

	mu struct {
		sync.Mutex
		metadata metadata.LogStore
		// skippedZombies is the set of (shardID, replicaID) pairs that
		// startReplicas decided not to start because cluster membership no
		// longer listed them or a newer local replica ID superseded them.
		// BootstrapHAKeeper must honor the same decision.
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
		cfg:                 cfg,
		nh:                  nh,
		checker:             checkers.NewCoordinator(cfg.UUID, hakeeperConfig),
		taskScheduler:       task.NewScheduler(cfg.UUID, taskServiceGetter, hakeeperConfig),
		alloc:               newIDAllocator(),
		stopper:             stopper.NewStopper("log-store"),
		tickerStopper:       stopper.NewStopper("hakeeper-ticker"),
		hakeeperCheckWakeup: make(chan struct{}, 1),
		runtime:             rt,

		shardSnapshotInfo: newShardSnapshotInfo(),
		snapshotMgr:       newSnapshotManager(&cfg),
		onReplicaChanged:  onReplicaChanged,
	}
	ls.mu.metadata = metadata.LogStore{UUID: cfg.UUID}
	if err := ls.loadCatalogExecutor(); err != nil {
		nh.Close()
		return nil, err
	}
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

type startupAbsence struct {
	epoch             uint64
	genesisPrefixOnly bool
	retired           bool
}

// getShardMembershipFn is overridable in tests. Production code uses the real
// getShardMembership RPC defined in shardinfo.go.
//
// Unlike GetShardInfo, getShardMembership does not require the queried peer
// to know the current leader — a crucial property for the zombie self-check,
// since the failure mode that produces zombies is exactly the one where
// HAKeeper has no elected leader.
var getShardMembershipFn = getShardMembership

// getCommittedShardMembershipFn is overridable in tests. A successful reply
// is a linearizable Raft membership read, unlike the gossip discovery view.
var getCommittedShardMembershipFn = getCommittedShardMembership

var getHAKeeperStateForZombieCheckFn = getHAKeeperStateForZombieCheck

var zombieSelfCheckTimeout = 2 * time.Second

func getHAKeeperStateForZombieCheck(
	ctx context.Context,
	sid string,
	cfg HAKeeperClientConfig,
) (pb.CheckerState, error) {
	client, err := NewClusterHAKeeperClient(ctx, sid, cfg)
	if err != nil {
		return pb.CheckerState{}, err
	}
	defer func() {
		if closeErr := client.Close(); closeErr != nil {
			logutil.Warn("failed to close HAKeeper client after zombie self-check",
				zap.Error(closeErr))
		}
	}()
	return client.GetClusterState(ctx)
}

// checkZombieReplicas queries live shard membership for locally-known voters
// and for non-voters that compete with another local record for a data shard.
// Gossip only lists voters, but the quorum-backed data-shard reply includes
// both roles. A lone non-voter need not block startup on a quorum read.
//
// Gossip provides candidate peer addresses, while a linearizable membership
// read determines whether a local replica was removed. Discovery-only
// deployments use HAKeeper state only to find candidate service addresses;
// its asynchronously reported shard membership cannot prove removal. If no
// quorum-backed answer is available, preserve the local replica for recovery.
func (l *store) checkZombieReplicas(
	ctx context.Context,
	shards []metadata.LogShard,
	initial map[uint64]string,
	bare map[zombieKey]struct{},
) map[zombieKey]startupAbsence {
	zombies := make(map[zombieKey]startupAbsence)
	if len(shards) == 0 {
		return zombies
	}
	localCount := make(map[uint64]int)
	for _, rec := range shards {
		localCount[rec.ShardID]++
	}
	ctx = addBackendOptions(ctx, l.cfg.HAKeeperClientConfig.BackendOptions)
	ctx, cancel := context.WithTimeout(ctx, zombieSelfCheckTimeout)
	defer cancel()
	addresses := l.zombieCheckAddresses()
	selfAddrs := map[string]struct{}{
		l.cfg.LogServiceListenAddr():  {},
		l.cfg.LogServiceServiceAddr(): {},
	}
	delete(selfAddrs, "")
	if len(addresses) == 0 {
		if l.cfg.HAKeeperClientConfig.DiscoveryAddress == "" {
			return zombies
		}
		stateCtx, cancelState := context.WithTimeoutCause(ctx, zombieSelfCheckTimeout/2, moerr.CauseGetCheckerState)
		state, err := getHAKeeperStateForZombieCheckFn(stateCtx, l.cfg.UUID, l.cfg.GetHAKeeperClientConfig())
		if err != nil {
			l.runtime.Logger().Warn("zombie self-check: get HAKeeper state failed",
				zap.Error(moerr.AttachCause(stateCtx, err)))
			cancelState()
			return zombies
		}
		cancelState()
		// The leader's LogState can lag a committed ADD. Use its store list
		// only as a set of RPC endpoints, then verify each shard through Raft.
		seen := make(map[string]struct{}, len(state.LogState.Stores))
		for _, store := range state.LogState.Stores {
			address := store.ServiceAddress
			if address == "" {
				continue
			}
			if _, self := selfAddrs[address]; self {
				continue
			}
			if _, duplicate := seen[address]; !duplicate {
				seen[address] = struct{}{}
				addresses = append(addresses, address)
			}
		}
		sort.Strings(addresses)
	}
	for _, rec := range shards {
		if ctx.Err() != nil {
			break
		}
		if rec.NonVoting && (rec.ShardID == hakeeper.DefaultHAKeeperShardID || localCount[rec.ShardID] < 2) {
			continue
		}
		key := zombieKey{rec.ShardID, rec.ReplicaID}
		_, orphan := bare[key]
		pending := append([]string(nil), addresses...)
		queued := make(map[string]struct{}, len(pending))
		for _, address := range pending {
			queued[address] = struct{}{}
		}
		for i := 0; i < len(pending) && ctx.Err() == nil; i++ {
			address := pending[i]
			deadline, _ := ctx.Deadline()
			remaining := time.Until(deadline)
			if remaining <= 0 {
				break
			}
			// Gossip supplies candidate addresses only. Matching gossip views
			// can all lag a newly committed voter ADD.
			gossipBudget := min(500*time.Millisecond,
				remaining/time.Duration(2*(len(pending)-i)))
			if gossipBudget <= 0 {
				break
			}
			probeCtx, cancelProbe := context.WithTimeout(ctx, gossipBudget)
			members, _, ok, err := getShardMembershipFn(probeCtx, l.cfg.UUID, address, rec.ShardID)
			cancelProbe()
			if err != nil {
				l.runtime.Logger().Warn("zombie self-check: getShardMembership failed",
					zap.String("address", address),
					zap.Uint64("shardID", rec.ShardID),
					zap.Uint64("replicaID", rec.ReplicaID),
					zap.Error(err))
			} else if ok {
				var discovered []string
				for _, memberAddress := range members {
					if memberAddress == "" {
						continue
					}
					if _, self := selfAddrs[memberAddress]; self {
						continue
					}
					if _, seen := queued[memberAddress]; !seen {
						queued[memberAddress] = struct{}{}
						discovered = append(discovered, memberAddress)
					}
				}
				sort.Strings(discovered)
				pending = append(pending, discovered...)
			}
			remaining = time.Until(deadline)
			if remaining <= 0 {
				break
			}
			committedBudget := remaining / time.Duration(len(pending)-i)
			if committedBudget <= 0 {
				break
			}
			probeCtx, cancelProbe = context.WithTimeout(ctx, committedBudget)
			committed, epoch, err := getCommittedShardMembershipFn(
				probeCtx, l.cfg.UUID, address, rec.ShardID)
			cancelProbe()
			if err != nil || len(committed) == 0 {
				// Neither an unavailable quorum nor an empty reply proves removal.
				// Let the next peer supply a committed configuration.
				continue
			}
			owner, present := committed[rec.ReplicaID]
			if !present || orphan && owner != l.id() {
				zombies[key] = startupAbsence{
					epoch: epoch,
					genesisPrefixOnly: orphan &&
						rec.ShardID == hakeeper.DefaultHAKeeperShardID &&
						pb.IsInitialMembershipPrefix(initial, committed, nil, epoch),
				}
			}
			break
		}
	}
	return zombies
}

// zombieCheckAddresses returns concrete configured service addresses as seeds.
// The local listener is excluded because the RPC server has not started yet.
// Discovery-only deployments obtain service-address candidates from HAKeeper
// state, then confirm removal through a shard peer's Raft membership.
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

func (l *store) canBootstrapHAKeeper(replicaID uint64, members map[uint64]string) bool {
	key := zombieKey{shardID: hakeeper.DefaultHAKeeperShardID, replicaID: replicaID}
	l.mu.Lock()
	defer l.mu.Unlock()
	absence, skipped := l.mu.skippedZombies[key]
	if skipped && (absence.retired || !absence.genesisPrefixOnly) {
		return false
	}
	for _, rec := range l.mu.metadata.Shards {
		if rec.ShardID == key.shardID && rec.ReplicaID == key.replicaID {
			return !skipped && !rec.Retiring
		}
	}
	if !l.nh.HasNodeInfo(key.shardID, key.replicaID) {
		return !skipped
	}
	initial, err := l.cfg.GetInitHAKeeperMembers()
	if err != nil || members[replicaID] != l.id() || !maps.Equal(initial, members) {
		return false
	}
	if registry, ok := l.nh.GetNodeHostRegistry(); ok {
		if shard, ok := registry.GetShardInfo(key.shardID); ok && shard.ConfigChangeIndex != 0 && shard.ConfigChangeIndex >= absence.epoch {
			if shard.Nodes[replicaID] != l.id() &&
				!pb.IsInitialMembershipPrefix(members, shard.Nodes, shard.NonVotingNodes, shard.ConfigChangeIndex) {
				return false
			}
		}
	}
	// Only startup can attempt the original bootstrap against this absence.
	// Keep the epoch for validation of subsequent scheduled Starts.
	if skipped {
		absence.genesisPrefixOnly = false
		l.mu.skippedZombies[key] = absence
	}
	return true
}

func (l *store) canStartScheduledReplica(replica pb.Replica, nonVoting, persisted bool, initialMembers map[uint64]string) bool {
	shardID, replicaID := replica.ShardID, replica.ReplicaID
	l.mu.Lock()
	absence, skipped := l.mu.skippedZombies[zombieKey{shardID, replicaID}]
	recordKnown := false
	for _, rec := range l.mu.metadata.Shards {
		if rec.ShardID == shardID && rec.ReplicaID == replicaID {
			if rec.Retiring || rec.NonVoting != nonVoting {
				l.mu.Unlock()
				return false
			}
			recordKnown = true
			break
		}
	}
	l.mu.Unlock()
	if absence.retired {
		return false
	}
	epoch := absence.epoch
	initialSize := uint64(len(initialMembers))
	if !skipped && replica.Epoch == 0 && initialSize == 0 {
		return !persisted || recordKnown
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
	if initialSize != 0 && !persisted &&
		!pb.IsInitialMembership(initialMembers, shard.Nodes, shard.NonVotingNodes, shard.ConfigChangeIndex) {
		// Opening native data and creating a fresh Raft genesis are different.
		// A later configuration can authorize a join, not the old genesis.
		return false
	}
	members := shard.Nodes
	if nonVoting {
		members = shard.NonVotingNodes
	}
	return members[replicaID] == l.id()
}

func (l *store) localReplicaPresentWithRole(shardID, replicaID uint64, nonVoting bool) bool {
	nhi := l.nh.GetNodeHostInfo(dragonboat.NodeHostInfoOption{SkipLogInfo: true})
	for _, replica := range nhi.ShardInfoList {
		if replica.ShardID == shardID && replica.ReplicaID == replicaID &&
			replica.IsNonVoting == nonVoting {
			return true
		}
	}
	return false
}

func (l *store) startReplicas(ctx context.Context) error {
	l.mu.Lock()
	shards := make([]metadata.LogShard, 0, len(l.mu.metadata.Shards))
	shards = append(shards, l.mu.metadata.Shards...)
	l.mu.Unlock()

	checkShards := shards
	var orphanInitial map[uint64]string
	bare := make(map[zombieKey]struct{})
	if l.catalogExecutor.enabled {
		// The maintenance cutover restores admitted HAKeeper metadata before
		// a quorum exists. Asking that quorum whether its own replicas are
		// zombies creates a restart dependency cycle. Data shards retain the
		// normal remote zombie check; HAKeeper uses the durable local permit.
		checkShards = make([]metadata.LogShard, 0, len(shards))
		for _, shard := range shards {
			if shard.ShardID == hakeeper.DefaultHAKeeperShardID {
				if err := l.recoverCatalogReplica(shard.ReplicaID, shard.NonVoting); err != nil {
					return err
				}
			} else {
				checkShards = append(checkShards, shard)
			}
		}
	}
	if !l.catalogExecutor.enabled {
		if replicaID, bootstrapping := l.cfg.Bootstrapping(); bootstrapping {
			found := false
			for _, shard := range checkShards {
				if shard.ShardID == hakeeper.DefaultHAKeeperShardID && shard.ReplicaID == replicaID {
					found = true
					break
				}
			}
			if !found {
				// The initial ID may remain in bootstrap config after L/Kill has
				// removed it from local metadata. Check it before bootstrap can
				// replay its old Dragonboat files; do not persist this candidate.
				candidate := metadata.LogShard{
					LogShardRecord: metadata.LogShardRecord{ShardID: hakeeper.DefaultHAKeeperShardID},
					ReplicaID:      replicaID,
				}
				// Give the bootstrap decision the first share of the bounded
				// startup check, ahead of unrelated data-shard replicas.
				checkShards = append([]metadata.LogShard{candidate}, checkShards...)
				if l.nh.HasNodeInfo(candidate.ShardID, replicaID) {
					orphanInitial, _ = l.cfg.GetInitHAKeeperMembers()
					bare[zombieKey{candidate.ShardID, replicaID}] = struct{}{}
				}
			}
		}
	}
	// Native bootstrap records survive a crash before metadata is written
	// and may also survive removal. Observe membership before using them
	// to reopen a data replica via a scheduled Start.
	known := make(map[zombieKey]struct{}, len(checkShards))
	for _, rec := range checkShards {
		known[zombieKey{rec.ShardID, rec.ReplicaID}] = struct{}{}
	}
	for _, native := range l.nh.GetNodeHostInfo(dragonboat.DefaultNodeHostInfoOption).LogInfo {
		if native.ShardID == hakeeper.DefaultHAKeeperShardID {
			continue
		}
		key := zombieKey{native.ShardID, native.ReplicaID}
		if _, ok := known[key]; !ok {
			bare[key] = struct{}{}
			checkShards = append(checkShards, metadata.LogShard{
				LogShardRecord: metadata.LogShardRecord{ShardID: native.ShardID}, ReplicaID: native.ReplicaID,
			})
		}
	}
	// A durable retirement marker already decides startup. Avoid waiting on
	// HAKeeper membership for a replica that must only be cleaned up.
	checkable := make([]metadata.LogShard, 0, len(checkShards))
	for _, shard := range checkShards {
		if !shard.Retiring {
			checkable = append(checkable, shard)
		}
	}
	zombies := l.checkZombieReplicas(ctx, checkable, orphanInitial, bare)
	if err := ctx.Err(); err != nil {
		return err
	}
	// A retiring replica is already fenced by durable local metadata. It
	// must also be blocked from the configured initial HAKeeper bootstrap
	// path, which consults skippedZombies after startReplicas returns.
	for _, rec := range shards {
		if rec.Retiring {
			zombies[zombieKey{shardID: rec.ShardID, replicaID: rec.ReplicaID}] = startupAbsence{retired: true}
		}
	}
	superseded := make(map[zombieKey]struct{})
	if !l.catalogExecutor.enabled {
		// Local metadata records every successful start. When old HAKeeper
		// replicas survive an unclean removal, a cold cluster cannot answer
		// the membership probe. Replica IDs are allocated monotonically by
		// HAKeeper, so resume the newest locally persisted candidate and
		// suppress older ones, including the initial bootstrap ID.
		var newest uint64
		for _, rec := range shards {
			if rec.ShardID != hakeeper.DefaultHAKeeperShardID {
				continue
			}
			if _, zombie := zombies[zombieKey{shardID: rec.ShardID, replicaID: rec.ReplicaID}]; !zombie && rec.ReplicaID > newest {
				newest = rec.ReplicaID
			}
		}
		if newest != 0 {
			for _, rec := range shards {
				if rec.ShardID == hakeeper.DefaultHAKeeperShardID && rec.ReplicaID != newest {
					key := zombieKey{shardID: rec.ShardID, replicaID: rec.ReplicaID}
					zombies[key] = startupAbsence{retired: true}
					superseded[key] = struct{}{}
				}
			}
		}
	}
	// A LogStore cannot run two replicas of one shard, even if their roles
	// differ. A replacement can leave old metadata until cleanup finishes.
	// Without quorum, choose the newest locally persisted ID; the checker
	// allocates replacement IDs monotonically after membership ADD.
	newestDataReplica := make(map[uint64]uint64)
	for _, rec := range shards {
		key := zombieKey{shardID: rec.ShardID, replicaID: rec.ReplicaID}
		if rec.ShardID == hakeeper.DefaultHAKeeperShardID || rec.Retiring {
			continue
		}
		if _, zombie := zombies[key]; !zombie && rec.ReplicaID > newestDataReplica[rec.ShardID] {
			newestDataReplica[rec.ShardID] = rec.ReplicaID
		}
	}
	for _, rec := range shards {
		if rec.ShardID == hakeeper.DefaultHAKeeperShardID || rec.Retiring {
			continue
		}
		if newest := newestDataReplica[rec.ShardID]; newest != 0 && rec.ReplicaID != newest {
			key := zombieKey{shardID: rec.ShardID, replicaID: rec.ReplicaID}
			zombies[key] = startupAbsence{retired: true}
			superseded[key] = struct{}{}
		}
	}
	l.mu.Lock()
	l.mu.skippedZombies = zombies
	l.mu.Unlock()

	for _, rec := range shards {
		if rec.Retiring {
			// The durable retirement marker owns retry after a crash. Never
			// start this replica again while its exports still need cleanup.
			continue
		}
		if _, isZombie := zombies[zombieKey{shardID: rec.ShardID, replicaID: rec.ReplicaID}]; isZombie {
			if _, isSuperseded := superseded[zombieKey{shardID: rec.ShardID, replicaID: rec.ReplicaID}]; isSuperseded {
				l.runtime.Logger().Warn("skip superseded replica during restart",
					zap.Uint64("shardID", rec.ShardID),
					zap.Uint64("replicaID", rec.ReplicaID))
				continue
			}
			l.runtime.Logger().Warn(
				"skip starting zombie replica, waiting for HAKeeper to re-add",
				zap.Uint64("shardID", rec.ShardID),
				zap.Uint64("replicaID", rec.ReplicaID))
			continue
		}
		if rec.ShardID == hakeeper.DefaultHAKeeperShardID {
			if l.catalogExecutor.enabled {
				// Already restored before data-shard checks above.
				continue
			}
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
	if l.catalogExecutor.enabled {
		return catalogExecutionError()
	}
	return l.startHAKeeperReplicaRaw(replicaID, initialReplicas, join)
}

func (l *store) startHAKeeperReplicaRaw(replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join bool) error {
	raftConfig := getRaftConfig(hakeeper.DefaultHAKeeperShardID, replicaID)
	if err := l.nh.StartReplica(initialReplicas,
		join, hakeeper.NewStateMachine, raftConfig); err != nil {
		return err
	}
	l.addMetadata(hakeeper.DefaultHAKeeperShardID, replicaID, false)
	atomic.StoreUint64(&l.haKeeperReplicaID, replicaID)
	return l.startHAKeeperTicker()
}

func (l *store) startHAKeeperNonVotingReplica(replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join bool) error {
	if l.catalogExecutor.enabled {
		return catalogExecutionError()
	}
	return l.startHAKeeperNonVotingReplicaRaw(replicaID, initialReplicas, join)
}

func (l *store) startHAKeeperNonVotingReplicaRaw(replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join bool) error {
	raftConfig := getRaftConfig(hakeeper.DefaultHAKeeperShardID, replicaID)
	raftConfig.IsNonVoting = true
	if err := l.nh.StartReplica(initialReplicas,
		join, hakeeper.NewStateMachine, raftConfig); err != nil {
		return err
	}
	l.addMetadata(hakeeper.DefaultHAKeeperShardID, replicaID, true)
	atomic.StoreUint64(&l.haKeeperReplicaID, replicaID)
	return l.startHAKeeperTicker()
}

func (l *store) startHAKeeperTicker() error {
	if l.cfg.DisableWorkers {
		return nil
	}
	// StopReplica only removes the local Raft replica. Starting it again must
	// reuse the existing driver; two checkers would share the allocator and
	// bootstrap state, and two task tickers could schedule the same tasks.
	l.hakeeperTickerOnce.Do(func() {
		l.hakeeperTickerErr = l.tickerStopper.RunNamedTask("hakeeper-ticker", func(ctx context.Context) {
			l.runtime.SubLogger(runtime.SystemInit).Info("HAKeeper ticker started")
			l.ticker(ctx)
		})
	})
	// Stopper admission fails only after shutdown has begun, which is terminal
	// for this store. All concurrent callers must observe that same failure.
	return l.hakeeperTickerErr
}

func (l *store) startReplica(shardID, replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join bool) error {
	return l.startDataReplica(shardID, replicaID, initialReplicas, join, false)
}

func (l *store) startNonVotingReplica(shardID, replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join bool) error {
	return l.startDataReplica(shardID, replicaID, initialReplicas, join, true)
}

func (l *store) startDataReplica(shardID, replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join, nonVoting bool) error {
	if shardID == hakeeper.DefaultHAKeeperShardID {
		return moerr.NewInvalidInputNoCtxf("shardID %d is reserved for HAKeeper", shardID)
	}
	l.mu.Lock()
	err := l.openDataReplicaLocked(shardID, replicaID, initialReplicas, join, nonVoting)
	l.mu.Unlock()
	if err == nil && l.onReplicaChanged != nil {
		l.onReplicaChanged(shardID, replicaID, AddReplica)
	}
	return err
}

func (l *store) openDataReplicaLocked(shardID, replicaID uint64,
	initialReplicas map[uint64]dragonboat.Target, join, nonVoting bool) error {
	if l.mu.skippedZombies[zombieKey{shardID, replicaID}].retired {
		return dragonboat.ErrShardNotFound
	}
	for _, rec := range l.mu.metadata.Shards {
		if rec.ShardID == shardID && rec.ReplicaID == replicaID && rec.Retiring {
			return dragonboat.ErrShardNotFound
		}
	}
	// store.mu keeps new exports out while we recover abandoned files.
	// An unresolved export may still belong to the previous worker. Let
	// Dragonboat confirm that worker has stopped before scheduling its cleanup.
	if !l.snapshotMgr.HasUnresolvedExport(shardID, replicaID) {
		if err := l.snapshotMgr.ReconcileInterruptedExport(shardID, replicaID); err != nil {
			return err
		}
	}
	cfg := getRaftConfig(shardID, replicaID)
	cfg.IsNonVoting = nonVoting
	if err := l.snapshotMgr.Init(shardID, replicaID); err != nil {
		return err
	}
	if err := l.nh.StartReplica(initialReplicas, join, newStateMachine, cfg); err != nil {
		return err
	}
	l.snapshotMgr.MarkPreviousReplicaStopped(shardID, replicaID)
	l.addMetadataLocked(shardID, replicaID, nonVoting)
	delete(l.mu.skippedZombies, zombieKey{shardID, replicaID})
	return nil
}

func (l *store) stopReplica(shardID uint64, replicaID uint64) error {
	if shardID == hakeeper.DefaultHAKeeperShardID && l.catalogExecutor.enabled {
		return catalogExecutionError()
	}
	return l.stopReplicaRaw(shardID, replicaID)
}

func (l *store) stopReplicaRaw(shardID uint64, replicaID uint64) error {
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
	if shardID == hakeeper.DefaultHAKeeperShardID && l.catalogExecutor.enabled {
		return catalogExecutionError()
	}
	// Set timeout to a little bigger value to prevent Timeout Error and
	// returns a dragonboat.ErrRejected at last, in which case, it will take
	// longer time to finish this operation.
	ctx, cancel := context.WithTimeoutCause(context.Background(), time.Second*5, moerr.CauseAddReplica)
	defer cancel()
	count := 0
	for {
		count++
		if err := l.nh.SyncRequestAddReplica(ctx, shardID, replicaID, target, cci); err != nil {
			err = moerr.AttachCause(ctx, err)
			if errors.Is(err, dragonboat.ErrShardNotReady) {
				l.retryWait()
				continue
			}
			if errors.Is(err, dragonboat.ErrTimeoutTooSmall) && count > 1 {
				return dragonboat.ErrTimeout
			}
			return err
		}
		return nil
	}
}

func (l *store) addNonVotingReplica(
	shardID uint64,
	replicaID uint64,
	target dragonboat.Target,
	cci uint64,
) error {
	if shardID == hakeeper.DefaultHAKeeperShardID && l.catalogExecutor.enabled {
		return catalogExecutionError()
	}
	ctx, cancel := context.WithTimeoutCause(context.Background(), time.Second*5, moerr.CauseAddNonVotingReplica)
	defer cancel()
	count := 0
	for {
		count++
		if err := l.nh.SyncRequestAddNonVoting(ctx, shardID, replicaID, target, cci); err != nil {
			err = moerr.AttachCause(ctx, err)
			if errors.Is(err, dragonboat.ErrShardNotReady) {
				l.retryWait()
				continue
			}
			if errors.Is(err, dragonboat.ErrTimeoutTooSmall) && count > 1 {
				return dragonboat.ErrTimeout
			}
			return err
		}
		return nil
	}
}

func (l *store) removeReplica(shardID uint64, replicaID uint64, cci uint64) error {
	if shardID == hakeeper.DefaultHAKeeperShardID && l.catalogExecutor.enabled {
		return catalogExecutionError()
	}
	ctx, cancel := context.WithTimeoutCause(context.Background(), time.Second, moerr.CauseRemoveReplica)
	defer cancel()
	count := 0
	for {
		count++
		if err := l.nh.SyncRequestDeleteReplica(ctx, shardID, replicaID, cci); err != nil {
			err = moerr.AttachCause(ctx, err)
			if errors.Is(err, dragonboat.ErrShardNotReady) {
				l.retryWait()
				continue
			}
			// FIXME: internally handle dragonboat.ErrTimeoutTooSmall
			if errors.Is(err, dragonboat.ErrTimeoutTooSmall) && count > 1 {
				return dragonboat.ErrTimeout
			}
			return err
		}
		l.removeMetadata(shardID, replicaID)
		if l.onReplicaChanged != nil {
			l.onReplicaChanged(shardID, replicaID, DelReplica)
		}
		return nil
	}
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
	shardFound := false
	for _, ci := range nhi.ShardInfoList {
		if ci.ShardID == shardID {
			shardFound = true
			if ci.Pending {
				return moerr.NewInternalErrorNoCtxf("shard %d is pending on store %s",
					shardID, l.cfg.UUID)
			}
			break
		}
	}
	if !shardFound {
		return moerr.NewInternalErrorNoCtxf("shard %d not started on store %s",
			shardID, l.cfg.UUID)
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

func (l *store) retryWait() {
	if l.nh.NodeHostConfig().RTTMillisecond == 1 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(time.Duration(l.nh.NodeHostConfig().RTTMillisecond/2) * time.Millisecond)
}

func (l *store) propose(ctx context.Context,
	session *cli.Session, cmd []byte) (sm.Result, error) {
	count := 0
	for {
		if err := ctx.Err(); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return sm.Result{}, dragonboat.ErrTimeout
			}
			return sm.Result{}, err
		}
		count++
		result, err := l.nh.SyncPropose(ctx, session, cmd)
		if err != nil {
			if errors.Is(err, dragonboat.ErrShardNotReady) ||
				errors.Is(err, dragonboat.ErrSystemBusy) {
				wait := time.Duration(l.nh.NodeHostConfig().RTTMillisecond/2) * time.Millisecond
				if l.nh.NodeHostConfig().RTTMillisecond == 1 {
					wait += time.Millisecond
				}
				timer := time.NewTimer(wait)
				select {
				case <-ctx.Done():
					timer.Stop()
					if errors.Is(ctx.Err(), context.DeadlineExceeded) {
						return sm.Result{}, dragonboat.ErrTimeout
					}
					return sm.Result{}, ctx.Err()
				case <-timer.C:
				}
				continue
			}
			if errors.Is(err, dragonboat.ErrTimeoutTooSmall) && count > 1 {
				return sm.Result{}, dragonboat.ErrTimeout
			}
			return sm.Result{}, err
		}
		return result, nil
	}
}

func (l *store) read(ctx context.Context,
	shardID uint64, query interface{}) (interface{}, error) {
	count := 0
	for {
		// Preserve Dragonboat's cancellation error while refusing a request
		// canceled before admission (including a retry of an unready shard).
		if ctx.Err() == context.Canceled {
			// Keep the driver's missing/expired-deadline error precedence.
			if deadline, ok := ctx.Deadline(); ok && time.Now().Before(deadline) {
				return nil, dragonboat.ErrCanceled
			}
		}
		count++
		result, err := l.nh.SyncRead(ctx, shardID, query)
		if err != nil {
			if errors.Is(err, dragonboat.ErrShardNotReady) {
				l.retryWait()
				continue
			}
			if errors.Is(err, dragonboat.ErrTimeoutTooSmall) && count > 1 {
				return nil, dragonboat.ErrTimeout
			}
			return nil, err
		}
		return result, nil
	}
}

func (l *store) getOrExtendTNLease(ctx context.Context,
	shardID uint64, tnID uint64) error {
	session := l.nh.GetNoOPSession(shardID)
	cmd := getSetLeaseHolderCmd(tnID)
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
	shardID uint64, index Lsn, tnID ...uint64) error {
	session := l.nh.GetNoOPSession(shardID)
	cmd := getSetTruncatedLsnCmd(index, tnID...)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		l.runtime.Logger().Error("propose truncate log cmd failed", zap.Error(err))
		return err
	}
	if len(result.Data) > 0 {
		return moerr.NewNotLeaseHolder(ctx, binaryEnc.Uint64(result.Data))
	}
	if result.Value > 0 {
		l.runtime.Logger().Error(fmt.Sprintf("shardID %d rejected truncate index %d at boundary %d", shardID, index, result.Value))
		return moerr.NewInvalidTruncateLsn(ctx, shardID, result.Value)
	}
	return nil
}

func (l *store) truncateWAL(ctx context.Context, shardID uint64, psn, checkpointedDSN Lsn, tnID ...uint64) error {
	session := l.nh.GetNoOPSession(shardID)
	result, err := l.propose(ctx, session, getWALTruncateCmd(psn, checkpointedDSN, tnID...))
	if err != nil {
		return err
	}
	if len(result.Data) > 0 {
		return moerr.NewNotLeaseHolder(ctx, binaryEnc.Uint64(result.Data))
	}
	if result.Value != 0 {
		return moerr.NewInvalidTruncateLsn(ctx, shardID, result.Value)
	}
	return nil
}

func (l *store) getWALTruncate(ctx context.Context, shardID uint64) (walTruncateState, error) {
	v, err := l.read(ctx, shardID, walTruncateStateQuery{})
	if err != nil {
		return walTruncateState{}, err
	}
	return v.(walTruncateState), nil
}

func (l *store) append(ctx context.Context,
	shardID uint64, cmd []byte, walRequest ...bool) (Lsn, error) {
	wal := len(walRequest) != 0 && walRequest[0]
	if wal {
		// A proposal may already have committed when this deadline expires.
		// WAL callers retry the same logical DSN and replay reconcile duplicates.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 7*time.Second)
		defer cancel()
	}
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
	cmd := hakeeper.GetGuardedLogStoreHeartbeatCmd(data)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("propose failed", zap.Error(err))
		return pb.CommandBatch{}, handleNotHAKeeperError(ctx, err)
	} else {
		var cb pb.CommandBatch
		MustUnmarshal(&cb, result.Data)
		if result.Value == hakeeper.HeartbeatCheckNeeded {
			l.notifyHAKeeperCheck()
		}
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
		if result.Value == hakeeper.HeartbeatCheckNeeded {
			l.notifyHAKeeperCheck()
		}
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
		if result.Value == hakeeper.HeartbeatCheckNeeded {
			l.notifyHAKeeperCheck()
		}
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

func (l *store) getCommandDeliveryState(ctx context.Context) (hakeeper.CommandDeliveryState, error) {
	v, err := l.read(ctx, hakeeper.DefaultHAKeeperShardID,
		&hakeeper.CommandDeliveryStateQuery{})
	if err != nil {
		return hakeeper.CommandDeliveryState{}, handleNotHAKeeperError(ctx, err)
	}
	return v.(hakeeper.CommandDeliveryState), nil
}

func (l *store) getViewMetadataAdmissionState(
	ctx context.Context,
) (hakeeper.ViewMetadataAdmissionState, error) {
	v, err := l.read(ctx, hakeeper.DefaultHAKeeperShardID,
		&hakeeper.ViewMetadataAdmissionStateQuery{})
	if err != nil {
		return hakeeper.ViewMetadataAdmissionState{}, handleNotHAKeeperError(ctx, err)
	}
	return v.(hakeeper.ViewMetadataAdmissionState), nil
}

func (l *store) viewMetadataAdmissionLogStoresReadyWithProtocol(
	state *pb.CheckerState,
	requireProtocolV3 bool,
) bool {
	if state == nil {
		return false
	}
	shard, ok := state.LogState.Shards[hakeeper.DefaultHAKeeperShardID]
	if !ok || len(shard.Replicas) == 0 {
		return false
	}
	check := func(uuid string) bool {
		info, ok := state.LogState.Stores[uuid]
		if !ok || !info.ViewMetadataAdmissionSupported {
			return false
		}
		return !requireProtocolV3 || info.ViewMetadataAdmissionProtocolV3Supported
	}
	// A Store record can outlive membership, but every current voting and
	// non-voting HAKeeper member is still a Raft recipient. Heartbeat expiry is
	// therefore not a capability exemption: an old member must advertise V3
	// before a protocol-bearing entry can be proposed.
	for _, uuid := range shard.Replicas {
		if !check(uuid) {
			return false
		}
	}
	for _, uuid := range shard.NonVotingReplicas {
		if !check(uuid) {
			return false
		}
	}
	return true
}

func (l *store) tryEnableViewMetadataAdmission(
	ctx context.Context,
	state *pb.CheckerState,
) (bool, error) {
	admission, err := l.getViewMetadataAdmissionState(ctx)
	if err != nil {
		return false, err
	}
	// A downgraded LogStore must not continue driving admission after the
	// cluster has committed a floor it cannot understand. Treat the state as
	// not ready and leave the durable barrier untouched until a compatible
	// binary takes over.
	if admission.RequiredProtocolVersion > uint64(defines.MORPCLatestVersion) {
		return false, nil
	}
	if admission.Enabled && !admission.Pending &&
		!admission.PersistedExpressionProtocolActivationPending &&
		admission.RequiredProtocolVersion >= uint64(defines.MORPCLatestVersion) {
		return true, nil
	}
	if state == nil {
		state, err = l.getCheckerStateWithContext(ctx)
		if err != nil {
			return false, err
		}
	}
	shard, ok := state.LogState.Shards[hakeeper.DefaultHAKeeperShardID]
	if !ok || len(shard.Replicas) == 0 {
		return false, nil
	}
	resetBarrier := admission.Preparing &&
		(admission.LogReady == nil || admission.CNReady == nil || admission.ProxyReady == nil)
	ready := func(uuid string) bool {
		if admission.Preparing && !resetBarrier {
			return admission.LogReady[uuid]
		}
		store, ok := state.LogState.Stores[uuid]
		return ok && store.ViewMetadataAdmissionSupported
	}
	for _, uuid := range shard.Replicas {
		if !ready(uuid) {
			return false, nil
		}
	}
	for _, uuid := range shard.NonVotingReplicas {
		if !ready(uuid) {
			return false, nil
		}
	}
	if !admission.Preparing && !admission.Enabled {
		if !admission.HAKeeperAdmissionReady ||
			!l.viewMetadataAdmissionLogStoresReadyWithProtocol(state, true) {
			return false, nil
		}
		cfg := l.cfg.GetHAKeeperConfig()
		cfg.Fill()
		requiredProtocol := admission.RequiredProtocolVersion
		if requiredProtocol < uint64(defines.MORPCLatestVersion) {
			requiredProtocol = uint64(defines.MORPCLatestVersion)
		}
		hasLiveCN := false
		for _, info := range state.CNState.Stores {
			if !cfg.CNStoreExpired(info.Tick, state.Tick) {
				hasLiveCN = true
				if info.PersistedExpressionProtocolVersion < requiredProtocol {
					return false, nil
				}
			}
		}
		if !hasLiveCN {
			return false, nil
		}
	}
	cmd := hakeeper.GetEnableViewMetadataAdmissionCmd()
	if !admission.Preparing && !admission.Enabled {
		requiredProtocol := admission.RequiredProtocolVersion
		if requiredProtocol < uint64(defines.MORPCLatestVersion) {
			requiredProtocol = uint64(defines.MORPCLatestVersion)
		}
		cmd = hakeeper.GetEnableViewMetadataAdmissionCmdForConfigWithProtocol(
			l.cfg.GetHAKeeperConfig(), requiredProtocol)
	} else if admission.Preparing {
		// The protocol-bearing tag is reserved for the initial floor commit and
		// later monotonic raises. Phase-two admission reconciliation remains on
		// the legacy tag after the floor is durable.
		cmd = hakeeper.GetEnableViewMetadataAdmissionCmdForConfig(
			l.cfg.GetHAKeeperConfig())
	} else if admission.Enabled {
		if admission.Pending {
			// A pending generation drain can only make progress through the
			// legacy reconciliation entry, which expires abandoned targets. The
			// protocol-bearing entry deliberately remains fail-closed while the
			// durable pending bit is set.
			cmd = hakeeper.GetEnableViewMetadataAdmissionCmdForConfig(
				l.cfg.GetHAKeeperConfig())
		} else if admission.PersistedExpressionProtocolActivationPending ||
			admission.RequiredProtocolVersion < uint64(defines.MORPCLatestVersion) {
			if !l.viewMetadataAdmissionLogStoresReadyWithProtocol(state, true) {
				return false, nil
			}
			cmd = hakeeper.GetEnableViewMetadataAdmissionCmdForConfigWithProtocol(
				l.cfg.GetHAKeeperConfig(), uint64(defines.MORPCLatestVersion))
		} else {
			cmd = hakeeper.GetEnableViewMetadataAdmissionCmdForConfig(
				l.cfg.GetHAKeeperConfig())
		}
	}
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		return false, handleNotHAKeeperError(ctx, err)
	}
	return result.Value == 1, nil
}

func (l *store) commandDeliveryTargetsReady(
	delivery hakeeper.CommandDeliveryState,
	state *pb.CheckerState,
) bool {
	cfg := l.cfg.GetHAKeeperConfig()
	cfg.Fill()
	for uuid, info := range state.CNState.Stores {
		if !cfg.CNStoreExpired(info.Tick, state.Tick) && !delivery.CNReady[uuid] {
			return false
		}
	}
	for uuid, info := range state.TNState.Stores {
		if !cfg.TNStoreExpired(info.Tick, state.Tick) && !delivery.TNReady[uuid] {
			return false
		}
	}
	return true
}

func (l *store) commandDeliveryLogStoresReady(state *pb.CheckerState) bool {
	cfg := l.cfg.GetHAKeeperConfig()
	cfg.Fill()
	for _, info := range state.LogState.Stores {
		if !cfg.LogStoreExpired(info.Tick, state.Tick) &&
			!info.CommandDeliverySupported {
			return false
		}
	}
	return true
}

func (l *store) tryEnableCommandDelivery(
	ctx context.Context,
	state *pb.CheckerState,
) (bool, error) {
	if l.commandDeliveryEnabled.Load() {
		return true, nil
	}
	delivery, err := l.getCommandDeliveryState(ctx)
	if err != nil {
		return false, err
	}
	if delivery.Enabled {
		l.commandDeliveryEnabled.Store(true)
		return true, nil
	}
	// Phase one is proposed only after the leader has observed support from
	// every current HAKeeper voter/non-voter, every live LogStore that can be
	// admitted, and every current CN/TN command target, and only after all earlier
	// HAKeeper admissions have completed. An old replica cannot decode the new
	// update tag, and an old service would otherwise consume a command
	// destructively. The committed phase-one barrier then discards these possibly
	// divergent pre-upgrade observations on every replica.
	if state == nil {
		state, err = l.getCheckerStateWithContext(ctx)
		if err != nil {
			return false, err
		}
	}
	shard, ok := state.LogState.Shards[hakeeper.DefaultHAKeeperShardID]
	if !ok || len(shard.Replicas) == 0 {
		return false, nil
	}
	resetServiceBarrier := delivery.Preparing &&
		(delivery.Ready == nil || delivery.CNReady == nil || delivery.TNReady == nil)
	cfg := l.cfg.GetHAKeeperConfig()
	cfg.Fill()
	allMembers := func(replicas map[uint64]string, predicate func(string) bool) bool {
		for _, uuid := range replicas {
			if !predicate(uuid) {
				return false
			}
		}
		return true
	}
	ready := func(uuid string) bool {
		if delivery.Preparing && !resetServiceBarrier {
			return delivery.Ready[uuid]
		}
		store, ok := state.LogState.Stores[uuid]
		return ok && store.CommandDeliverySupported
	}
	if !allMembers(shard.Replicas, ready) || !allMembers(shard.NonVotingReplicas, ready) {
		return false, nil
	}
	if !delivery.Preparing && !delivery.HAKeeperAdmissionReady {
		return false, nil
	}
	if delivery.Preparing && !resetServiceBarrier {
		if !l.commandDeliveryTargetsReady(delivery, state) {
			return false, nil
		}
	} else {
		if !l.commandDeliveryLogStoresReady(state) {
			return false, nil
		}
		for _, info := range state.CNState.Stores {
			if !cfg.CNStoreExpired(info.Tick, state.Tick) && !info.CommandDeliveryAckSupported {
				return false, nil
			}
		}
		for _, info := range state.TNState.Stores {
			if !cfg.TNStoreExpired(info.Tick, state.Tick) && !info.CommandDeliveryAckSupported {
				return false, nil
			}
		}
	}
	cmd := hakeeper.GetEnableCommandDeliveryCmd()
	if delivery.Preparing && !resetServiceBarrier {
		cmd = hakeeper.GetEnableCommandDeliveryCmdForConfig(l.cfg.GetHAKeeperConfig())
	}
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		return false, handleNotHAKeeperError(ctx, err)
	}
	enabled := result.Value == 1
	if enabled {
		l.commandDeliveryEnabled.Store(true)
	}
	return enabled, nil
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
	downTime := time.Now().UnixNano()
	for i := range cmds {
		if cmds[i].DeleteCNStore != nil {
			cmds[i].DeleteCNStore.DownTime = downTime
		}
	}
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
	l.notifyTNStart(cmds)
	return nil
}

// A successful proposal can still contain obsolete commands. Only hint
// the TN to fetch current work through its usual heartbeat and ack path.
func (l *store) notifyTNStart(cmds []pb.ScheduleCommand) {
	if l.tnWakeup == nil {
		return
	}
	for i := range cmds {
		cmd := &cmds[i]
		if cmd.ServiceType == pb.TNService && cmd.ConfigChange != nil && cmd.ConfigChange.ChangeType == pb.StartReplica {
			select {
			case l.tnWakeup <- struct{}{}:
			default:
			}
			return
		}
	}
}

func (l *store) updateCNLabel(ctx context.Context, label pb.CNStoreLabel) error {
	state, err := l.getCheckerStateWithContext(ctx)
	if err != nil {
		return err
	}
	if _, ok := state.CNState.Stores[label.UUID]; !ok {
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
	state, err := l.getCheckerStateWithContext(ctx)
	if err != nil {
		return err
	}
	if _, ok := state.CNState.Stores[workState.UUID]; !ok {
		return moerr.NewInternalErrorf(ctx, "CN [%s] does not exist", workState.UUID)
	}
	cmd := hakeeper.GetUpdateCNWorkStateCmd(workState)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("failed to propose CN work state",
			zap.String("state", state.String()),
			zap.Error(err))
		return handleNotHAKeeperError(ctx, err)
	} else {
		var cb pb.CommandBatch
		MustUnmarshal(&cb, result.Data)
		return nil
	}
}

func (l *store) patchCNStore(ctx context.Context, stateLabel pb.CNStateLabel) error {
	state, err := l.getCheckerStateWithContext(ctx)
	if err != nil {
		return err
	}
	if _, ok := state.CNState.Stores[stateLabel.UUID]; !ok {
		return moerr.NewInternalErrorf(ctx, "CN [%s] does not exist", stateLabel.UUID)
	}
	cmd := hakeeper.GetPatchCNStoreCmd(stateLabel)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("failed to propose CN patch store",
			zap.String("state", state.String()),
			zap.Error(err))
		return handleNotHAKeeperError(ctx, err)
	} else {
		var cb pb.CommandBatch
		MustUnmarshal(&cb, result.Data)
		return nil
	}
}

func (l *store) deleteCNStore(ctx context.Context, cnStore pb.DeleteCNStore) error {
	state, err := l.getCheckerStateWithContext(ctx)
	if err != nil {
		return err
	}
	if _, ok := state.CNState.Stores[cnStore.StoreID]; !ok && cnStore.FencedGCGeneration == 0 {
		return nil
	}
	cnStore.DownTime = time.Now().UnixNano()
	cmd := hakeeper.GetDeleteCNStoreCmd(cnStore)
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	if result, err := l.propose(ctx, session, cmd); err != nil {
		l.runtime.Logger().Error("failed to propose delete CN store",
			zap.String("state", state.String()),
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
	if len(result.Data) != 0 || result.Value > 0 {
		return moerr.NewInternalErrorf(ctx,
			"required LSN update rejected for shard %d at %d", shardID, result.Value)
	}
	return nil
}

func (l *store) setRequiredLsnIfCurrent(
	ctx context.Context, shardID uint64, lsn, expectedLsn, revision, owner Lsn,
) error {
	leaderID, term, ok, err := l.nh.GetLeaderID(shardID)
	if err != nil {
		return err
	}
	state, err := l.getRequiredLsnState(ctx, shardID)
	if err != nil {
		return err
	}
	if !ok || state.term == 0 || leaderID != state.leaderID || term != state.term {
		return moerr.NewInternalError(ctx, "required LSN owner is from an older leader term")
	}
	session := l.nh.GetNoOPSession(shardID)
	result, err := l.propose(ctx, session,
		getSetRequiredLsnIfCurrentCmd(lsn, expectedLsn, revision, owner))
	if err != nil {
		return err
	}
	if result.Value != 0 {
		return moerr.NewInternalError(ctx, "required LSN revision conflict")
	}
	return nil
}

func (l *store) claimRequiredLsn(
	ctx context.Context, shardID, expectedLsn, revision, owner, leaderTerm, leaderID uint64,
) error {
	currentLeader, currentTerm, ok, err := l.nh.GetLeaderID(shardID)
	if err != nil {
		return err
	}
	if !ok || currentLeader != leaderID || currentTerm != leaderTerm {
		return moerr.NewInternalError(ctx, "required LSN claim is not from the current leader term")
	}
	session := l.nh.GetNoOPSession(shardID)
	result, err := l.propose(ctx, session,
		getClaimRequiredLsnCmd(expectedLsn, revision, owner, leaderTerm, leaderID))
	if err != nil {
		return err
	}
	if result.Value != 0 {
		return moerr.NewInternalError(ctx, "required LSN claim conflict")
	}
	return nil
}

func (l *store) getRequiredLsnState(ctx context.Context, shardID uint64) (requiredLsnState, error) {
	v, err := l.read(ctx, shardID, requiredLsnStateQuery{})
	if err != nil {
		return requiredLsnState{}, err
	}
	return v.(requiredLsnState), nil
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
	entries []raftpb.Entry, entryState userEntryState) ([]pb.LogRecord, error) {
	if len(entries) == 0 {
		return []pb.LogRecord{}, nil
	}
	lease := entryState.lease
	transition := 0
	result := make([]pb.LogRecord, 0)
	for _, e := range entries {
		for transition < len(entryState.transitions) && entryState.transitions[transition].index < e.Index {
			lease = entryState.transitions[transition].holder
			transition++
		}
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
			result = append(result, LogRecord{
				Type: pb.LeaseUpdate,
				Lsn:  e.Index,
			})
			continue
		}
		if isUserUpdate(cmd) {
			recordType := pb.UserRecord
			if lease != 0 && (parseLeaseHolderID(cmd) != lease ||
				(lease == walRecoveryLeaseHolderID &&
					(e.Index <= entryState.recoveryBaseLSN || e.Index > entryState.recoveryLastLSN))) {
				recordType = pb.LeaseRejected
			}
			result = append(result, LogRecord{
				Data: cmd,
				Type: recordType,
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

// high priority test
// FIXME: add a test that queries the log with LeaseUpdate, LeaseRejected
// entries, no matter what is the firstLsn specified in queryLog(), returned
// results should make sense
func (l *store) queryLog(ctx context.Context, shardID uint64,
	firstIndex Lsn, maxSize uint64) ([]LogRecord, Lsn, error) {
	v, err := l.read(ctx, shardID, indexQuery{})
	if err != nil {
		return nil, 0, err
	}
	lastIndex := v.(uint64)
	// FIXME: check whether lastIndex >= firstIndex
	rs, err := l.nh.QueryRaftLog(shardID, firstIndex, lastIndex+1, maxSize)
	if err != nil {
		l.runtime.Logger().Error("QueryRaftLog failed", zap.Error(err))
		return nil, 0, err
	}
	select {
	case v := <-rs.ResultC():
		if v.Completed() {
			entries, logRange := v.RaftLogs()
			next := getNextIndex(entries, firstIndex, logRange.LastIndex)
			if len(entries) == 0 {
				return []LogRecord{}, next, nil
			}
			stateValue, err := l.read(ctx, shardID, userEntryStateQuery{
				first: entries[0].Index, last: entries[len(entries)-1].Index,
			})
			if err != nil {
				return nil, 0, err
			}
			entryState := stateValue.(userEntryState)
			if entries[0].Index <= entryState.truncatedLSN {
				return nil, 0, dragonboat.ErrInvalidRange
			}
			results, err := l.markEntries(ctx, entries, entryState)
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

// Committed bootstrap/readiness changes may need work before the next health
// tick. Coalesce hints; the existing checker remains the only execution owner.
// The channel is never closed, so late proposals during shutdown are harmless.
func (l *store) notifyHAKeeperCheck() {
	select {
	case l.hakeeperCheckWakeup <- struct{}{}:
	default:
	}
}

func (l *store) ticker(ctx context.Context) {
	if l.cfg.HAKeeperTickInterval.Duration <= 0 {
		panic("invalid HAKeeperTickInterval")
	}
	l.runtime.Logger().Info("Hakeeper interval configs",
		zap.Int64("HAKeeperTickInterval", int64(l.cfg.HAKeeperTickInterval.Duration)),
		zap.Int64("HAKeeperCheckInterval", int64(l.cfg.HAKeeperCheckInterval.Duration)))
	ticker := time.NewTicker(l.cfg.HAKeeperTickInterval.Duration)
	defer ticker.Stop()
	if l.cfg.HAKeeperCheckInterval.Duration <= 0 {
		panic("invalid HAKeeperCheckInterval")
	}
	defer func() {
		l.runtime.Logger().Info("HAKeeper ticker stopped")
	}()
	// Probe once quickly so a newly elected leader can bootstrap without
	// waiting for the normal health-check interval. Subsequent follower/error
	// polls use the configured interval, while explicit bootstrap states use
	// the fast interval.
	initialCheckInterval := l.cfg.HAKeeperCheckInterval.Duration
	if initialCheckInterval > bootstrapHAKeeperCheckInterval {
		initialCheckInterval = bootstrapHAKeeperCheckInterval
	}
	haTicker := time.NewTicker(initialCheckInterval)
	defer haTicker.Stop()
	checkInterval := initialCheckInterval
	check := func() {
		state := l.hakeeperCheck()
		checkInterval = l.updateHAKeeperCheckTicker(haTicker.Reset, checkInterval, state)
	}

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
			check()
		case <-l.hakeeperCheckWakeup:
			check()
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

func (l *store) waitHAKeeperLeaderReady(ctx context.Context, maxWait time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, moerr.AttachCause(ctx, err)
	}
	leaderID, _, ok, err := l.nh.GetLeaderID(hakeeper.DefaultHAKeeperShardID)
	if err != nil {
		return false, err
	}
	if ok && leaderID != 0 {
		return true, nil
	}
	if maxWait <= 0 {
		return false, nil
	}

	ticker := time.NewTicker(time.Millisecond * 20)
	defer ticker.Stop()
	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return false, moerr.AttachCause(ctx, ctx.Err())
		case <-timer.C:
			return false, nil
		case <-ticker.C:
		}
		leaderID, _, ok, err := l.nh.GetLeaderID(hakeeper.DefaultHAKeeperShardID)
		if err != nil {
			return false, err
		}
		if ok && leaderID != 0 {
			return true, nil
		}
	}
}

// TODO: add test for this
func (l *store) hakeeperTick() {
	isLeader, term, err := l.isLeaderHAKeeper()
	if err != nil {
		l.runtime.Logger().Error("failed to get HAKeeper Leader ID", zap.Error(err))
		return
	}

	if isLeader {
		cfg := l.cfg.GetHAKeeperConfig()
		cfg.Fill()
		cmd := hakeeper.GetTickCmdWithLogStorePolicy(term, cfg.LogStoreTimeoutTicks())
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
	startResult := l.catalogStartHeartbeat()
	m := pb.LogStoreHeartbeat{
		UUID:                                     l.id(),
		RaftAddress:                              l.cfg.RaftServiceAddr(),
		ServiceAddress:                           l.cfg.LogServiceServiceAddr(),
		GossipAddress:                            l.cfg.GossipServiceAddr(),
		StoreIncarnation:                         l.getStoreIncarnation(),
		Replicas:                                 make([]pb.LogReplicaInfo, 0),
		Locality:                                 l.cfg.getLocality(),
		CommandDeliverySupported:                 true,
		ViewMetadataAdmissionSupported:           true,
		ViewMetadataAdmissionProtocolV3Supported: true,
	}
	if l.catalogExecutor.enabled {
		m.CatalogMetadataCapabilities = l.catalogExecutorCapabilities()
		m.CatalogMetadataStartResult = startResult
	}
	opts := dragonboat.NodeHostInfoOption{
		SkipLogInfo: true,
	}
	nhi := l.nh.GetNodeHostInfo(opts)
	m.Replicas = l.appendHeartbeatReplicas(m.Replicas, nhi.ShardInfoList)
	return m
}

// appendHeartbeatReplicas builds the replica list from one NodeHost snapshot.
func (l *store) appendHeartbeatReplicas(replicas []pb.LogReplicaInfo, shards []dragonboat.ShardInfo) []pb.LogReplicaInfo {
	for i, ci := range shards {
		if ci.Pending {
			l.runtime.Logger().Info(fmt.Sprintf("shard %d is pending, not included into the heartbeat",
				ci.ShardID))
			continue
		}
		if ci.ConfigChangeIndex == 0 {
			panic("ci.ConfigChangeIndex is 0")
		}
		if len(replicas) == 0 {
			// Earlier shards were pending; reserve only the ready replicas.
			ready := 1
			for _, shard := range shards[i+1:] {
				if !shard.Pending {
					ready++
				}
			}
			replicas = make([]pb.LogReplicaInfo, 0, ready)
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
		replicas = append(replicas, replicaInfo)
	}
	return replicas
}

// leaderID returns the leader ID of the specified shard.
func (l *store) leaderID(shardID uint64) (uint64, error) {
	leaderID, _, err := l.leaderState(shardID)
	return leaderID, err
}

func (l *store) leaderState(shardID uint64) (uint64, uint64, error) {
	leaderID, term, ok, err := l.nh.GetLeaderID(shardID)
	if err != nil {
		return 0, 0, err
	}
	if !ok {
		return 0, 0, nil
	}
	return leaderID, term, nil
}
