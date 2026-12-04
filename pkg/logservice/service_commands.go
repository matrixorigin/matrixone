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
	"reflect"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
)

func (s *Service) handleCommands(cmds []pb.ScheduleCommand) {
	for _, cmd := range cmds {
		s.runtime.Logger().Info(fmt.Sprintf("%s applying cmd: %s", s.ID(), cmd.LogString()))
		if cmd.GetConfigChange() != nil {
			if cmd.ConfigChange.Replica.ShardID == hakeeper.DefaultHAKeeperShardID && s.store.catalogExecutor.enabled {
				if err := s.store.executeCatalogCommand(cmd); err != nil {
					s.runtime.Logger().Error("catalog metadata command rejected", zap.Error(err))
				}
				continue
			}
			s.runtime.Logger().Debug("applying schedule command:", zap.String("command", cmd.LogString()))
			switch cmd.ConfigChange.ChangeType {
			case pb.AddReplica:
				s.handleAddReplica(cmd)
			case pb.AddNonVotingReplica:
				s.handleAddNonVotingReplica(cmd)
			case pb.RemoveReplica:
				s.handleRemoveReplica(cmd)
			case pb.RemoveNonVotingReplica:
				s.handleRemoveReplica(cmd)
			case pb.StartReplica, pb.StartNonVotingReplica:
				s.handleStartReplica(cmd)
			case pb.StopReplica:
				s.handleStopReplica(cmd)
			case pb.StopNonVotingReplica:
				s.handleStopReplica(cmd)
			case pb.KillZombie:
				s.handleKillZombie(cmd)
			default:
				panic(fmt.Sprintf("unknown config change cmd type %d", cmd.ConfigChange.ChangeType))
			}
		} else if cmd.GetShutdownStore() != nil {
			// Ignore historical cluster-wide shutdowns and process the remaining commands.
			continue
		} else if cmd.GetCreateTaskService() != nil {
			s.createTaskService(cmd.CreateTaskService)
			s.createSQLLogger(cmd.CreateTaskService)
		} else if cmd.GetAddLogShard() != nil {
			s.handleAddLogShard(cmd)
		} else if cmd.GetBootstrapShard() != nil {
			s.handleBootstrapShard(cmd)
		} else {
			panic(fmt.Sprintf("unknown schedule command type: %+v", cmd))
		}
	}
}

func (s *Service) handleAddReplica(cmd pb.ScheduleCommand) {
	shardID := cmd.ConfigChange.Replica.ShardID
	replicaID := cmd.ConfigChange.Replica.ReplicaID
	epoch := cmd.ConfigChange.Replica.Epoch
	target := cmd.ConfigChange.Replica.UUID
	if err := s.store.addReplica(shardID, replicaID, target, epoch); err != nil {
		s.runtime.Logger().Error("failed to add replica", zap.Error(err))
	}
}

func (s *Service) handleAddNonVotingReplica(cmd pb.ScheduleCommand) {
	shardID := cmd.ConfigChange.Replica.ShardID
	replicaID := cmd.ConfigChange.Replica.ReplicaID
	epoch := cmd.ConfigChange.Replica.Epoch
	target := cmd.ConfigChange.Replica.UUID
	if err := s.store.addNonVotingReplica(shardID, replicaID, target, epoch); err != nil {
		s.runtime.Logger().Error("failed to add non-voting replica", zap.Error(err))
	}
}

func (s *Service) handleRemoveReplica(cmd pb.ScheduleCommand) {
	shardID := cmd.ConfigChange.Replica.ShardID
	replicaID := cmd.ConfigChange.Replica.ReplicaID
	epoch := cmd.ConfigChange.Replica.Epoch
	if err := s.store.removeReplica(shardID, replicaID, epoch); err != nil {
		s.runtime.Logger().Error("failed to remove replica", zap.Error(err))
	}
}

func (s *Service) handleStartReplica(cmd pb.ScheduleCommand) {
	change := cmd.ConfigChange
	shardID, replicaID := change.Replica.ShardID, change.Replica.ReplicaID
	nonVoting := change.ChangeType == pb.StartNonVotingReplica
	if s.store.localReplicaPresentWithRole(shardID, replicaID, nonVoting) {
		return
	}
	if cmd.UUID != s.ID() || change.Replica.UUID != s.ID() ||
		(len(change.InitialMembers) > 0 && (nonVoting || change.InitialMembers[replicaID] != s.ID())) {
		return
	}
	persisted := s.store.nh.HasNodeInfo(shardID, replicaID)
	var initialMembers map[uint64]string
	if cmd.Bootstrapping && cmd.ServiceType == pb.LogService && !nonVoting &&
		shardID != hakeeper.DefaultHAKeeperShardID && replicaID != 0 &&
		cmd.UUID == s.ID() && change.Replica.UUID == cmd.UUID && change.InitialMembers[replicaID] == cmd.UUID {
		initialMembers = change.InitialMembers
	}
	if !s.store.canStartScheduledReplica(change.Replica, nonVoting, persisted, initialMembers) {
		s.store.runtime.Logger().Warn("ignoring Start without current replica membership",
			zap.Uint64("shardID", shardID), zap.Uint64("replicaID", replicaID))
		return
	}
	join := len(change.InitialMembers) == 0 && !persisted
	var err error
	switch {
	case shardID == hakeeper.DefaultHAKeeperShardID && nonVoting:
		err = s.store.startHAKeeperNonVotingReplica(replicaID, change.InitialMembers, join)
	case shardID == hakeeper.DefaultHAKeeperShardID:
		err = s.store.startHAKeeperReplica(replicaID, change.InitialMembers, join)
	case nonVoting:
		err = s.store.startNonVotingReplica(shardID, replicaID, change.InitialMembers, join)
	default:
		err = s.store.startReplica(shardID, replicaID, change.InitialMembers, join)
	}
	if err != nil {
		s.store.runtime.Logger().Error("failed to start replica",
			zap.Uint64("shardID", shardID), zap.Uint64("replicaID", replicaID),
			zap.Bool("non-voting", nonVoting), zap.Error(err))
	}
}

func (s *Service) handleStopReplica(cmd pb.ScheduleCommand) {
	shardID := cmd.ConfigChange.Replica.ShardID
	replicaID := cmd.ConfigChange.Replica.ReplicaID
	if err := s.store.stopReplica(shardID, replicaID); err != nil {
		s.runtime.Logger().Error("failed to stop replica", zap.Error(err))
	}
}

func (s *Service) handleKillZombie(cmd pb.ScheduleCommand) {
	shardID := cmd.ConfigChange.Replica.ShardID
	replicaID := cmd.ConfigChange.Replica.ReplicaID
	s.store.markReplicaRetiring(shardID, replicaID)
	if err := s.store.stopReplica(shardID, replicaID); err != nil {
		if s.store.localReplicaPresent(shardID, replicaID) {
			s.runtime.Logger().Error("failed to stop zombie replica", zap.Error(err))
			return
		}
	}
	if err := s.store.snapshotMgr.RemoveReplica(shardID, replicaID); err != nil {
		if errors.Is(err, errSnapshotExportPending) {
			s.runtime.Logger().Warn("defer zombie exported snapshot cleanup until restart",
				zap.Uint64("shardID", shardID), zap.Uint64("replicaID", replicaID))
		} else {
			s.runtime.Logger().Error("failed to remove zombie exported snapshots", zap.Error(err))
		}
		return
	}
	s.store.removeMetadata(shardID, replicaID)
}

func (s *Service) heartbeatWorker(ctx context.Context) {
	// TODO: check tick interval
	if s.cfg.HeartbeatInterval.Duration == 0 {
		panic("invalid heartbeat interval")
	}
	defer func() {
		s.runtime.Logger().Info("heartbeat worker stopped")
	}()
	ticker := time.NewTicker(s.cfg.HeartbeatInterval.Duration)
	defer ticker.Stop()
	ctx, span := trace.Start(ctx, "heartbeatWorker")
	defer span.End()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.heartbeatC:
			s.heartbeat(ctx)
		case <-ticker.C:
			s.heartbeat(ctx)
			// I'd call this an ugly hack to just workaround select's
			// policy of randomly picking a ready channel from the case list.
			select {
			case <-ctx.Done():
				return
			default:
			}
		}
	}
}

func (s *Service) requestHeartbeat() {
	if s.heartbeatC == nil {
		return
	}
	select {
	case s.heartbeatC <- struct{}{}:
	default:
	}
}

func (s *Service) checkReplicaHealth(ctx context.Context) {
	details, err := s.store.getClusterDetails(ctx)
	if err != nil {
		s.runtime.Logger().Error("failed to get cluster details",
			zap.Error(err))
		return
	}
	var tnShardID uint64
	for _, tnStore := range details.TNStores {
		for _, shard := range tnStore.Shards {
			tnShardID = shard.ShardID
		}
	}
	if tnShardID == 0 {
		s.runtime.Logger().Error("failed to get tn shard ID",
			zap.Uint64("shardID", tnShardID))
		return
	}
	// A TN shard and its backing Log shard have distinct IDs. The only
	// supported TN shard is backed by the first Log shard.
	if err := s.store.checkHealth(firstLogShardID); err != nil {
		s.runtime.Logger().Error("failed to check health", zap.Error(err))
		v2.LogServiceReplicaHealthGauge.Set(0)
	} else {
		v2.LogServiceReplicaHealthGauge.Set(1)
	}
}

func (s *Service) heartbeat(ctx context.Context) {
	start := time.Now()
	defer func() {
		v2.LogHeartbeatHistogram.Observe(time.Since(start).Seconds())
	}()
	ctx2, cancel := context.WithTimeoutCause(ctx, 3*time.Second, moerr.CauseLogServiceHeartbeat)
	defer cancel()

	if s.haClient == nil {
		if reflect.DeepEqual(s.cfg.HAKeeperClientConfig, HAKeeperClientConfig{}) {
			panic("empty HAKeeper client config")
		}
		cc, err := NewLogHAKeeperClient(ctx2, s.cfg.UUID, s.cfg.GetHAKeeperClientConfig())
		if err != nil {
			err = moerr.AttachCause(ctx2, err)
			s.runtime.Logger().Error("failed to create HAKeeper client", zap.Error(err))
			return
		}
		s.haClient = cc
	}

	hb := s.store.getHeartbeatMessage()
	hb.TaskServiceCreated = s.taskServiceCreated()
	hb.ConfigData = s.config.GetData()
	s.addWALRecoveryStatus(&hb)

	cb, err := s.haClient.SendLogHeartbeat(ctx2, hb)
	if err != nil {
		err = moerr.AttachCause(ctx2, err)
		v2.LogHeartbeatFailureCounter.Inc()
		v2.LogServiceReplicaHealthGauge.Set(0)
		s.runtime.Logger().Error("failed to send log service heartbeat", zap.Error(err))
		return
	}

	// check the logService TN replica's health on this store.
	// NB: do the health checking after heartbeat
	s.checkReplicaHealth(ctx2)

	s.config.DecrCount()

	s.handleCommands(cb.Commands)
}
