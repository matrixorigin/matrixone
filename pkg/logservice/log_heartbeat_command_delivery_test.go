// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logservice

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/operator"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/stretchr/testify/require"
)

func recordStartShardMembership(t *testing.T, ctx context.Context, s *Service, target string, replicaIDs ...uint64) pb.LogShardInfo {
	t.Helper()
	const peer = "log-start-membership-peer"
	shard := pb.LogShardInfo{
		ShardID:  80,
		Epoch:    1,
		Replicas: map[uint64]string{1: peer},
	}
	for _, replicaID := range replicaIDs {
		shard.Replicas[replicaID] = target
	}
	peerHeartbeat := pb.LogStoreHeartbeat{
		UUID:             peer,
		StoreIncarnation: "membership-peer-disk",
		Replicas:         []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: 1}},
	}
	response := s.handleLogHeartbeat(ctx, pb.Request{Method: pb.LOG_HEARTBEAT, LogHeartbeat: &peerHeartbeat})
	require.Equal(t, uint32(moerr.Ok), response.ErrorCode)
	return shard
}

func TestLogHeartbeatRedeliversUnacknowledgedReplicaStart(t *testing.T) {
	runServiceTest(t, true, true, func(t *testing.T, s *Service) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		activateCommandDelivery(t, ctx, s)
		hb := s.store.getHeartbeatMessage()
		hb.UUID = "log-command-loss"
		req := pb.Request{Method: pb.LOG_HEARTBEAT, LogHeartbeat: &hb}
		registered := s.handleLogHeartbeat(ctx, req)
		require.Equal(t, uint32(moerr.Ok), registered.ErrorCode)
		shard := recordStartShardMembership(t, ctx, s, hb.UUID, 10)
		state, err := s.store.getCheckerStateWithContext(ctx)
		require.NoError(t, err)
		commands := operator.NewController().Dispatch(
			[]*operator.Operator{operator.CreateStartReplica("retry", hb.UUID, 80, 10)},
			state.LogState, state.TNState, state.CNState, state.ProxyState)
		require.Len(t, commands, 1)
		command := commands[0]
		require.False(t, command.Bootstrapping)
		require.NoError(t, s.store.addScheduleCommands(ctx, 1, commands))
		first := s.handleLogHeartbeat(ctx, req)
		require.Equal(t, uint32(moerr.Ok), first.ErrorCode)
		delivered := command
		confirmed := *command.ConfigChange
		confirmed.Replica.Epoch = shard.Epoch
		delivered.ConfigChange = &confirmed
		require.Equal(t, []pb.ScheduleCommand{delivered}, first.CommandBatch.Commands)
		require.True(t, ScheduleCommandBatchHasStableIDs(*first.CommandBatch))
		// Simulate loss of the committed heartbeat's RPC response. The store
		// never sees the command, and its next heartbeat has no ack to send.
		second := s.handleLogHeartbeat(ctx, req)
		require.Equal(t, uint32(moerr.Ok), second.ErrorCode)
		require.Equal(t, first.CommandBatch.Commands, second.CommandBatch.Commands)
		require.Equal(t, first.CommandBatch.CommandIDs, second.CommandBatch.CommandIDs)
		stored, err := s.store.getCommandBatch(ctx, command.UUID)
		require.NoError(t, err)
		require.Equal(t, []pb.ScheduleCommand{command}, stored.Commands)
		// The same replica ID in the wrong voting role is not completion.
		hb.Replicas = append(hb.Replicas, pb.LogReplicaInfo{
			LogShardInfo: shard,
			ReplicaID:    10, IsNonVoting: true,
		})
		wrongRole := s.handleLogHeartbeat(ctx, pb.Request{Method: pb.LOG_HEARTBEAT, LogHeartbeat: &hb})
		require.Equal(t, []pb.ScheduleCommand{delivered}, wrongRole.CommandBatch.Commands)
		hb.Replicas[len(hb.Replicas)-1].IsNonVoting = false
		completed := s.handleLogHeartbeat(ctx, pb.Request{Method: pb.LOG_HEARTBEAT, LogHeartbeat: &hb})
		require.Empty(t, completed.CommandBatch.Commands)
		stored, err = s.store.getCommandBatch(ctx, command.UUID)
		require.NoError(t, err)
		require.Empty(t, stored.Commands)
	})
}

func TestLaterStopCancelsOnlyMatchingPendingLogStart(t *testing.T) {
	runServiceTest(t, true, true, func(t *testing.T, s *Service) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		activateCommandDelivery(t, ctx, s)
		hb := s.store.getHeartbeatMessage()
		hb.UUID = "log-start-stop"
		req := pb.Request{Method: pb.LOG_HEARTBEAT, LogHeartbeat: &hb}
		require.Equal(t, uint32(moerr.Ok), s.handleLogHeartbeat(ctx, req).ErrorCode)
		shard := recordStartShardMembership(t, ctx, s, hb.UUID, 10, 11)
		start10 := pb.ScheduleCommand{
			UUID: hb.UUID, ServiceType: pb.LogService,
			ConfigChange: &pb.ConfigChange{
				ChangeType: pb.StartReplica,
				Replica:    pb.Replica{UUID: hb.UUID, ShardID: 80, ReplicaID: 10},
			},
		}
		start11 := start10
		start11.ConfigChange = &pb.ConfigChange{
			ChangeType: pb.StartReplica,
			Replica:    pb.Replica{UUID: hb.UUID, ShardID: 80, ReplicaID: 11},
		}
		require.NoError(t, s.store.addScheduleCommands(ctx, 1, []pb.ScheduleCommand{start10, start11}))
		first := s.handleLogHeartbeat(ctx, req)
		delivered10, delivered11 := start10, start11
		change10, change11 := *start10.ConfigChange, *start11.ConfigChange
		change10.Replica.Epoch, change11.Replica.Epoch = shard.Epoch, shard.Epoch
		delivered10.ConfigChange, delivered11.ConfigChange = &change10, &change11
		require.Equal(t, []pb.ScheduleCommand{delivered10, delivered11}, first.CommandBatch.Commands)
		require.True(t, ScheduleCommandBatchHasStableIDs(*first.CommandBatch))
		stop10 := pb.ScheduleCommand{
			UUID: hb.UUID, ServiceType: pb.LogService,
			ConfigChange: &pb.ConfigChange{
				ChangeType: pb.StopReplica,
				Replica:    pb.Replica{UUID: hb.UUID, ShardID: 80, ReplicaID: 10},
			},
		}
		require.NoError(t, s.store.addScheduleCommands(ctx, 1, []pb.ScheduleCommand{stop10}))
		second := s.handleLogHeartbeat(ctx, req)
		require.Equal(t, []pb.ScheduleCommand{delivered11, stop10}, second.CommandBatch.Commands)
		require.Equal(t, first.CommandBatch.CommandIDs[1], second.CommandBatch.CommandIDs[0])
	})
}
