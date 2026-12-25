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

package hakeeper

import (
	"fmt"
	"testing"

	sm "github.com/lni/dragonboat/v4/statemachine"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

func TestHAKeeperPolicyTickEncoding(t *testing.T) {
	hb := pb.LogStoreHeartbeat{UUID: "a"}
	data, err := hb.Marshal()
	require.NoError(t, err)
	heartbeat := GetGuardedLogStoreHeartbeatCmd(data)
	require.Equal(t, pb.GuardedLogHeartbeatUpdate, parseCmdTag(heartbeat))
	require.Equal(t, data, heartbeat[headerSize:])
	cmd := GetTickCmdWithLogStorePolicy(2, 19)
	require.Equal(t, pb.TickUpdate, parseCmdTag(cmd))
	require.Equal(t, uint64(2), binaryEnc.Uint64(cmd[headerSize:]))
	require.Equal(t, uint64(19), binaryEnc.Uint64(cmd[headerSize+8:]))
	for n := headerSize + 1; n < len(cmd); n++ {
		s := NewStateMachine(0, 1)
		_, err := s.Update(sm.Entry{Index: 1, Cmd: cmd[:n]})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "length %d: %v", n, err)
	}
	s := NewStateMachine(0, 1)
	_, err = s.Update(sm.Entry{Index: 1, Cmd: GetTickCmdWithLogStorePolicy(0, 19)})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
}

func TestHAKeeperPolicyTickSurvivesRecoveryAndRejectsStaleTerms(t *testing.T) {
	s := NewStateMachine(0, 1).(*stateMachine)
	apply := func(cmd []byte) sm.Result {
		t.Helper()
		result, err := s.Update(sm.Entry{Index: s.state.Index + 1, Cmd: cmd})
		require.NoError(t, err)
		return result
	}
	// A released tick advances time without inventing an expiry policy.
	apply(getHeartbeatCmd(nil, pb.TickUpdate))
	require.Equal(t, uint64(1), s.state.Tick)
	require.Zero(t, s.state.LogStoreTimeoutPolicyTerm)
	result := apply(GetTickCmdWithLogStorePolicy(2, 20))
	require.Zero(t, result.Value)
	require.Equal(t, uint64(2), s.state.LogStoreTimeoutPolicyTerm)
	require.Equal(t, uint64(20), s.state.LogStoreTimeoutPolicyTicks)
	// Older and conflicting same-term proposals still tick, but cannot change
	// the policy already selected for the newer leader's term.
	apply(GetTickCmdWithLogStorePolicy(1, 50))
	apply(GetTickCmdWithLogStorePolicy(2, 50))
	require.Equal(t, uint64(4), s.state.Tick)
	require.Equal(t, uint64(20), s.state.LogStoreTimeoutPolicyTicks)
	s = runtimeRestore(t, s)
	state, err := s.Lookup(&StateQuery{})
	require.NoError(t, err)
	require.Equal(t, uint64(2), state.(*pb.CheckerState).LogStoreTimeoutPolicyTerm)
	require.Equal(t, uint64(20), state.(*pb.CheckerState).LogStoreTimeoutPolicyTicks)
	apply(getHeartbeatCmd(nil, pb.TickUpdate))
	require.Equal(t, uint64(20), s.state.LogStoreTimeoutPolicyTicks)
	apply(GetTickCmdWithLogStorePolicy(3, 0))
	require.Equal(t, uint64(3), s.state.LogStoreTimeoutPolicyTerm)
	require.Zero(t, s.state.LogStoreTimeoutPolicyTicks)

	pending := pb.ScheduleCommand{UUID: "a", ServiceType: pb.LogService, CreateTaskService: &pb.CreateTaskService{TaskDatabase: "pending"}}
	apply(GetUpdateCommandsCmd(3, []pb.ScheduleCommand{pending}))
	apply(GetUpdateCommandsCmd(2, []pb.ScheduleCommand{{UUID: "b", ServiceType: pb.LogService}}))
	require.Equal(t, []pb.ScheduleCommand{pending}, s.state.ScheduleCommands["a"].Commands)
	require.NotContains(t, s.state.ScheduleCommands, "b")
}

func TestGuardedHeartbeatRetainsCapabilityBlockedAdmission(t *testing.T) {
	s := NewStateMachine(0, 1).(*stateMachine)
	s.state.CommandDeliveryEnabled = true
	installMembershipPolicy(t, s, 100)
	shard := pb.LogShardInfo{ShardID: DefaultHAKeeperShardID, Epoch: 7, Replicas: map[uint64]string{1: "a", 2: "b", 3: "c"}}
	s.state.ClusterInfo.LogShards = []metadata.LogShardRecord{{ShardID: shard.ShardID, NumberOfReplicas: 3}}
	s.state.NonVotingReplicaNum = 1
	reportA := pb.LogReplicaInfo{LogShardInfo: shard, ReplicaID: 1}
	unhappyHeartbeat(t, s, pb.LogStoreHeartbeat{UUID: "a", Replicas: []pb.LogReplicaInfo{reportA}, CommandDeliverySupported: true})
	unhappyHeartbeat(t, s, pb.LogStoreHeartbeat{UUID: "d"})
	add := pb.ScheduleCommand{UUID: "a", ServiceType: pb.LogService, ConfigChange: &pb.ConfigChange{
		ChangeType: pb.AddNonVotingReplica, Replica: pb.Replica{UUID: "d", ShardID: DefaultHAKeeperShardID, ReplicaID: 4, Epoch: 7},
	}}
	other := pb.ScheduleCommand{UUID: "a", ServiceType: pb.LogService, CreateTaskService: &pb.CreateTaskService{TaskDatabase: "task"}}
	unhappyQueue(t, s, add, other)
	queued := s.state.ScheduleCommands["a"]
	require.False(t, s.logMembershipDeliverable("a", add))
	hb := pb.LogStoreHeartbeat{UUID: "a", Replicas: []pb.LogReplicaInfo{reportA}, CommandDeliverySupported: true}
	got := membershipHeartbeat(t, s, hb, true)
	require.Equal(t, []pb.ScheduleCommand{other}, got.Commands)
	require.Equal(t, queued.CommandIDs[1:], got.CommandIDs)
	pending := s.state.ScheduleCommands["a"]
	require.Equal(t, []pb.ScheduleCommand{add}, pending.Commands)
	require.Equal(t, queued.CommandIDs[:1], pending.CommandIDs)

	// Once the target understands the protocol and a voting majority reports,
	// the retained command remains deliverable without a new scheduling round.
	unhappyHeartbeat(t, s, pb.LogStoreHeartbeat{UUID: "d", CommandDeliverySupported: true})
	unhappyHeartbeat(t, s, pb.LogStoreHeartbeat{UUID: "b", Replicas: []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: 2}}, CommandDeliverySupported: true})
	got = membershipHeartbeat(t, s, hb, true)
	require.Equal(t, []pb.ScheduleCommand{add}, got.Commands)
	require.Equal(t, queued.CommandIDs[:1], got.CommandIDs)
}

func TestGuardedHeartbeatBeforeCommittedPolicy(t *testing.T) {
	for _, acknowledged := range []bool{false, true} {
		for _, withdrawn := range []bool{false, true} {
			t.Run(fmt.Sprintf("ack=%t/withdrawn=%t", acknowledged, withdrawn), func(t *testing.T) {
				s := NewStateMachine(0, 1).(*stateMachine)
				s.state.CommandDeliveryEnabled = acknowledged
				shard := pb.LogShardInfo{ShardID: 1, Epoch: 7, Replicas: map[uint64]string{1: "a", 2: "b", 3: "c"}}
				s.state.ClusterInfo.LogShards = []metadata.LogShardRecord{{ShardID: 1, NumberOfReplicas: 3}}
				unhappyHeartbeat(t, s, pb.LogStoreHeartbeat{UUID: "b", Replicas: []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: 2}}, CommandDeliverySupported: true})
				for range 2 {
					_, err := s.Update(sm.Entry{Index: s.state.Index + 1, Cmd: getHeartbeatCmd(nil, pb.TickUpdate)})
					require.NoError(t, err)
				}
				otherShard := pb.LogShardInfo{ShardID: 2, Epoch: 3, Replicas: map[uint64]string{11: "a"}}
				aReports := []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: 1}, {LogShardInfo: otherShard, ReplicaID: 11}}
				unhappyHeartbeat(t, s, pb.LogStoreHeartbeat{UUID: "a", Replicas: aReports, CommandDeliverySupported: true})
				unhappyHeartbeat(t, s, pb.LogStoreHeartbeat{UUID: "c", Replicas: []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: 3}}, CommandDeliverySupported: true})
				remove := pb.ScheduleCommand{UUID: "a", ServiceType: pb.LogService, ConfigChange: &pb.ConfigChange{
					ChangeType: pb.RemoveReplica, Replica: pb.Replica{UUID: "b", ShardID: 1, ReplicaID: 2, Epoch: 7},
				}}
				other := pb.ScheduleCommand{UUID: "a", ServiceType: pb.LogService,
					CreateTaskService: &pb.CreateTaskService{TaskDatabase: "unrelated"}}
				unhappyQueue(t, s, remove, other)
				queued := s.state.ScheduleCommands["a"]
				if withdrawn {
					unhappyHeartbeat(t, s, pb.LogStoreHeartbeat{UUID: "b", Replicas: []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: 2}}, CommandDeliverySupported: true})
					unhappyHeartbeat(t, s, pb.LogStoreHeartbeat{UUID: "c", CommandDeliverySupported: true})
				}
				hb := pb.LogStoreHeartbeat{UUID: "a", Replicas: aReports, CommandDeliverySupported: true}
				got := membershipHeartbeat(t, s, hb, true)
				require.Equal(t, []pb.ScheduleCommand{other}, got.Commands)
				pending := s.state.ScheduleCommands["a"]
				require.Equal(t, []pb.ScheduleCommand{remove}, pending.Commands)
				if acknowledged {
					require.Equal(t, queued.CommandIDs[1:], got.CommandIDs)
					require.Equal(t, queued.CommandIDs[:1], pending.CommandIDs)
				}
				// The held command and its identity survive snapshot recovery and
				// are rechecked only after a replicated timeout is available.
				s = runtimeRestore(t, s)
				require.Empty(t, membershipHeartbeat(t, s, hb, true).Commands)
				installMembershipPolicy(t, s, 1)
				got = membershipHeartbeat(t, s, hb, true)
				if withdrawn {
					require.Empty(t, got.Commands)
				} else {
					require.Equal(t, []pb.ScheduleCommand{remove}, got.Commands)
					if acknowledged {
						require.Equal(t, queued.CommandIDs[:1], got.CommandIDs)
					}
				}
				require.NotContains(t, s.state.ScheduleCommands, "a")
			})
		}
	}
}

func TestLogHeartbeatMembershipPolicyPreservesHistoricalReplay(t *testing.T) {
	for _, tc := range []struct {
		name       string
		guarded    bool
		policy     bool
		timeout    uint64
		tick       uint64
		wantRemove bool
	}{
		{"released heartbeat", false, false, 0, 3, true},
		{"before policy, age is unknown", true, false, 0, 3, false},
		{"zero timeout is guarded", true, true, 0, 1, false},
		{"expiry boundary", true, true, 2, 2, true},
		{"past expiry", true, true, 2, 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewStateMachine(0, 1).(*stateMachine)
			s.state.ClusterInfo.LogShards = []metadata.LogShardRecord{{ShardID: 1, NumberOfReplicas: 2}}
			if tc.policy {
				installMembershipPolicy(t, s, tc.timeout)
			}
			shard := pb.LogShardInfo{ShardID: 1, Epoch: 7, Replicas: map[uint64]string{1: "a", 2: "b", 3: "c"}}
			report := func(uuid string, id uint64) pb.LogStoreHeartbeat {
				return pb.LogStoreHeartbeat{UUID: uuid, Replicas: []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: id}}}
			}
			unhappyHeartbeat(t, s, report("a", 1))
			unhappyHeartbeat(t, s, report("c", 3))
			remove := pb.ScheduleCommand{UUID: "a", ServiceType: pb.LogService, ConfigChange: &pb.ConfigChange{ChangeType: pb.RemoveReplica, Replica: pb.Replica{UUID: "b", ShardID: 1, ReplicaID: 2, Epoch: 7}}}
			unhappyQueue(t, s, remove)
			s.state.Tick += tc.tick
			s = runtimeRestore(t, s)
			hb := report("a", 1)
			got := membershipHeartbeat(t, s, hb, tc.guarded)
			if tc.wantRemove {
				require.Equal(t, []pb.ScheduleCommand{remove}, got.Commands)
			} else {
				require.Empty(t, got.Commands)
			}
		})
	}
}

func TestLogHeartbeatMembershipGuardPrecedesCatalogReservation(t *testing.T) {
	for _, guarded := range []bool{false, true} {
		t.Run(fmt.Sprintf("guarded=%t", guarded), func(t *testing.T) {
			s := catalogRuntimeFixture(t)
			add := unhappyCommand(pb.AddReplica, 2, "new-log")
			unhappyQueue(t, s, add)
			s = runtimeRestore(t, s)
			hb := unhappyLogHeartbeat(s, "inc")
			if guarded {
				installMembershipPolicy(t, s, 5)
			}
			got := membershipHeartbeat(t, s, hb, guarded)
			reservation := s.state.CatalogMetadataBarrier.Arbitration.Reservation
			if guarded {
				require.Empty(t, got.Commands)
				require.Nil(t, reservation)
				return
			}
			require.Len(t, got.Commands, 1)
			require.NotNil(t, reservation)
			require.Equal(t, reservation.Token, got.Commands[0].CatalogMetadataMembership.Token)
			// A previously issued token remains owned, but an unsafe reoffer is
			// filtered. The periodic reconciler retains its existing retry contract.
			unhappyQueue(t, s, add)
			installMembershipPolicy(t, s, 5)
			got = membershipHeartbeat(t, s, hb, true)
			require.Empty(t, got.Commands)
			require.Equal(t, reservation.Token, s.state.CatalogMetadataBarrier.Arbitration.Reservation.Token)
		})
	}
}

func membershipHeartbeat(t *testing.T, s *stateMachine, hb pb.LogStoreHeartbeat, guarded bool) pb.CommandBatch {
	t.Helper()
	data, err := hb.Marshal()
	require.NoError(t, err)
	cmd := getHeartbeatCmd(data, pb.LogHeartbeatUpdate)
	if guarded {
		cmd = GetGuardedLogStoreHeartbeatCmd(data)
	}
	result, err := s.Update(sm.Entry{Index: s.state.Index + 1, Cmd: cmd})
	require.NoError(t, err)
	var batch pb.CommandBatch
	require.NoError(t, batch.Unmarshal(result.Data))
	return batch
}

func installMembershipPolicy(t *testing.T, s *stateMachine, timeout uint64) {
	t.Helper()
	_, err := s.Update(sm.Entry{Index: s.state.Index + 1, Cmd: GetTickCmdWithLogStorePolicy(s.state.Term+1, timeout)})
	require.NoError(t, err)
}
func TestGuardedMembershipRechecksQueuedVoterRemoval(t *testing.T) {
	for _, tc := range []struct {
		name     string
		bReturns bool
		cReports bool
		deliver  bool
	}{
		{name: "unchanged quorum", cReports: true, deliver: true},
		{name: "lost current majority"},
		{name: "lost projected majority", bReturns: true},
		{name: "original removal no longer needed", bReturns: true, cReports: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewStateMachine(0, 1).(*stateMachine)
			shard := pb.LogShardInfo{ShardID: 1, Epoch: 7, Replicas: map[uint64]string{1: "a", 2: "b", 3: "c"}}
			s.state.ClusterInfo.LogShards = []metadata.LogShardRecord{{ShardID: 1, NumberOfReplicas: 3}}
			s.state.CommandDeliveryEnabled = true
			installMembershipPolicy(t, s, 1)
			heartbeat := func(uuid string, id uint64) pb.CommandBatch {
				t.Helper()
				hb := pb.LogStoreHeartbeat{UUID: uuid, CommandDeliverySupported: true}
				if id != 0 {
					hb.Replicas = []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: id}}
				}
				return membershipHeartbeat(t, s, hb, true)
			}
			heartbeat("b", 2)
			for range 2 {
				_, err := s.Update(sm.Entry{Index: s.state.Index + 1, Cmd: GetTickCmd()})
				require.NoError(t, err)
			}
			heartbeat("a", 1)
			heartbeat("c", 3)
			remove := pb.ScheduleCommand{UUID: "a", ServiceType: pb.LogService,
				ConfigChange: &pb.ConfigChange{ChangeType: pb.RemoveReplica,
					Replica: pb.Replica{ShardID: 1, ReplicaID: 2, UUID: "b", Epoch: 7}}}
			require.True(t, s.logMembershipDeliverable("a", remove), "the original decision was valid")
			sibling := pb.ScheduleCommand{UUID: "a", ServiceType: pb.LogService,
				CreateTaskService: &pb.CreateTaskService{TaskDatabase: "independent"}}
			unhappyQueue(t, s, remove, sibling)
			if tc.bReturns {
				heartbeat("b", 2)
			}
			if !tc.cReports {
				heartbeat("c", 0)
			}
			queued := s.state.ScheduleCommands["a"]
			batch := heartbeat("a", 1)
			if tc.deliver {
				require.Equal(t, queued, batch)
			} else {
				require.Equal(t, []pb.ScheduleCommand{sibling}, batch.Commands, "queued pressure cannot authorize an unsafe voter removal")
				require.Equal(t, queued.CommandIDs[1:], batch.CommandIDs)
			}
		})
	}
}

// The RSM revalidates a removal with the checker's repair rule. A member whose
// store never registered must be removable once the store timeout passes.
func TestGuardedMembershipRemovesNeverRegisteredMember(t *testing.T) {
	s := NewStateMachine(0, 1).(*stateMachine)
	shard := pb.LogShardInfo{ShardID: 1, Epoch: 7, Replicas: map[uint64]string{1: "a", 2: "b", 3: "c"}}
	s.state.ClusterInfo.LogShards = []metadata.LogShardRecord{{ShardID: 1, NumberOfReplicas: 3}}
	s.state.CommandDeliveryEnabled = true
	installMembershipPolicy(t, s, 2)
	report := func() {
		t.Helper()
		for _, member := range []struct {
			uuid string
			id   uint64
		}{{"a", 1}, {"c", 3}} {
			membershipHeartbeat(t, s, pb.LogStoreHeartbeat{UUID: member.uuid, CommandDeliverySupported: true,
				Replicas: []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: member.id}}}, true)
		}
	}
	remove := pb.ScheduleCommand{UUID: "a", ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{ChangeType: pb.RemoveReplica,
			Replica: pb.Replica{ShardID: 1, ReplicaID: 2, UUID: "b", Epoch: 7}}}

	report()
	require.False(t, s.logMembershipDeliverable("a", remove), "a member may still be starting within the store timeout")
	for range 3 {
		_, err := s.Update(sm.Entry{Index: s.state.Index + 1, Cmd: GetTickCmd()})
		require.NoError(t, err)
	}
	report()
	_, registered := s.state.LogState.Stores["b"]
	require.False(t, registered)
	require.True(t, s.logMembershipDeliverable("a", remove))
}

func TestRejectedRemovalRetainsLostResponseStart(t *testing.T) {
	for _, returning := range []bool{false, true} {
		t.Run(fmt.Sprintf("target-returning=%t", returning), func(t *testing.T) {
			s := NewStateMachine(0, 1).(*stateMachine)
			s.state.CommandDeliveryEnabled = true
			installMembershipPolicy(t, s, 1)
			shard := pb.LogShardInfo{ShardID: 1, Epoch: 7, Replicas: map[uint64]string{1: "a", 2: "b", 3: "c"}}
			s.state.ClusterInfo.LogShards = []metadata.LogShardRecord{{ShardID: 1, NumberOfReplicas: 3}}
			heartbeat := func(uuid string, id uint64) pb.CommandBatch {
				t.Helper()
				hb := pb.LogStoreHeartbeat{UUID: uuid, CommandDeliverySupported: true}
				if uuid == "b" {
					hb.StoreIncarnation = "original-disk"
				}
				if id != 0 {
					hb.Replicas = []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: id}}
				}
				return membershipHeartbeat(t, s, hb, true)
			}
			heartbeat("a", 1)
			heartbeat("b", 0)
			heartbeat("c", 3)
			start := pb.ScheduleCommand{UUID: "b", ServiceType: pb.LogService,
				ConfigChange: &pb.ConfigChange{ChangeType: pb.StartReplica,
					Replica: pb.Replica{UUID: "b", ShardID: 1, ReplicaID: 2, Epoch: 7}}}
			unhappyQueue(t, s, start)
			first := heartbeat("b", 0)
			require.Equal(t, []pb.ScheduleCommand{start}, first.Commands)
			require.Len(t, first.CommandIDs, 1)
			// The committed heartbeat response is lost before the disk starts b.
			for range 2 {
				_, err := s.Update(sm.Entry{Index: s.state.Index + 1, Cmd: GetTickCmd()})
				require.NoError(t, err)
			}
			heartbeat("a", 1)
			heartbeat("c", 3)
			remove := pb.ScheduleCommand{UUID: "a", ServiceType: pb.LogService,
				ConfigChange: &pb.ConfigChange{ChangeType: pb.RemoveReplica,
					Replica: pb.Replica{UUID: "b", ShardID: 1, ReplicaID: 2, Epoch: 7}}}
			require.True(t, s.logMembershipDeliverable("a", remove))
			unhappyQueue(t, s, remove)
			s = runtimeRestore(t, s)
			if returning {
				retry := heartbeat("b", 0)
				require.Equal(t, first.Commands, retry.Commands)
				require.Equal(t, first.CommandIDs, retry.CommandIDs)
				require.Empty(t, heartbeat("a", 1).Commands, "the removal is stale after b returns")
				require.Equal(t, []pb.ScheduleCommand{start}, s.state.ScheduleCommands["b"].Commands)
			} else {
				require.Equal(t, []pb.ScheduleCommand{remove}, heartbeat("a", 1).Commands)
				pending := s.state.ScheduleCommands["b"]
				require.Equal(t, []pb.ScheduleCommand{start}, pending.Commands,
					"a delivered removal does not prove that its response arrived")
				require.Equal(t, first.CommandIDs, pending.CommandIDs)
				// The removal response is lost; b returns with its original disk.
				retry := heartbeat("b", 0)
				require.Equal(t, first.Commands, retry.Commands)
				require.Equal(t, first.CommandIDs, retry.CommandIDs)
				require.Empty(t, heartbeat("a", 1).Commands, "the removal is stale after b returns")
			}
		})
	}
}

func TestDeliveredStopSuppressesSameBatchStart(t *testing.T) {
	s := NewStateMachine(0, 1).(*stateMachine)
	s.state.CommandDeliveryEnabled = true
	s.state.LogState.Shards[1] = pb.LogShardInfo{ShardID: 1, Epoch: 7,
		Replicas: map[uint64]string{2: "b"}}
	hb := pb.LogStoreHeartbeat{UUID: "b", StoreIncarnation: "disk-1", CommandDeliverySupported: true}
	membershipHeartbeat(t, s, hb, true)
	start := pb.ScheduleCommand{UUID: "b", ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{ChangeType: pb.StartReplica,
			Replica: pb.Replica{UUID: "b", ShardID: 1, ReplicaID: 2, Epoch: 7}}}
	stop := pb.ScheduleCommand{UUID: "b", ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{ChangeType: pb.StopReplica,
			Replica: pb.Replica{UUID: "b", ShardID: 1, ReplicaID: 2, Epoch: 7}}}
	unhappyQueue(t, s, start, stop)
	delivered := membershipHeartbeat(t, s, hb, true)
	require.Equal(t, []pb.ScheduleCommand{stop}, delivered.Commands)
	require.Len(t, delivered.CommandIDs, 1)
	require.NotContains(t, s.state.ScheduleCommands, "b")
	require.Empty(t, s.state.LogState.Shards[1].ReplicaStoreIncarnations,
		"the suppressed Start must not bind a disk incarnation")
}

func TestDeliveredRemovalSuppressesSameBatchStart(t *testing.T) {
	s := NewStateMachine(0, 1).(*stateMachine)
	s.state.CommandDeliveryEnabled = true
	s.state.LogState.Shards[1] = pb.LogShardInfo{ShardID: 1, Epoch: 7,
		Replicas: map[uint64]string{2: "b"}}
	hb := pb.LogStoreHeartbeat{UUID: "b", StoreIncarnation: "disk-1", CommandDeliverySupported: true}
	membershipHeartbeat(t, s, hb, false)
	start := pb.ScheduleCommand{UUID: "b", ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{ChangeType: pb.StartReplica,
			Replica: pb.Replica{UUID: "b", ShardID: 1, ReplicaID: 2, Epoch: 7}}}
	remove := pb.ScheduleCommand{UUID: "b", ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{ChangeType: pb.RemoveReplica,
			Replica: pb.Replica{UUID: "b", ShardID: 1, ReplicaID: 2, Epoch: 7}}}
	unhappyQueue(t, s, start, remove)
	require.Equal(t, []pb.ScheduleCommand{start, remove}, s.state.ScheduleCommands["b"].Commands,
		"the removal must retain Start until delivery")
	delivered := membershipHeartbeat(t, s, hb, false)
	require.Equal(t, []pb.ScheduleCommand{remove}, delivered.Commands)
	require.Len(t, delivered.CommandIDs, 1)
	require.Equal(t, []pb.ScheduleCommand{start}, s.state.ScheduleCommands["b"].Commands,
		"a delivered removal must not erase an unconfirmed Start")
	require.Empty(t, s.state.LogState.Shards[1].ReplicaStoreIncarnations,
		"the suppressed Start must not bind a disk incarnation")
}

func TestObservedRemovalRetiresOnlyMatchingStart(t *testing.T) {
	for _, startType := range []pb.ConfigChangeType{pb.StartReplica, pb.StartNonVotingReplica} {
		t.Run(startType.String(), func(t *testing.T) {
			s := NewStateMachine(0, 1).(*stateMachine)
			s.state.CommandDeliveryEnabled = true
			shard := pb.LogShardInfo{ShardID: 1, Epoch: 7,
				Replicas: map[uint64]string{1: "a"}}
			if startType == pb.StartReplica {
				shard.Replicas[2] = "b"
			} else {
				shard.NonVotingReplicas = map[uint64]string{2: "b"}
			}
			s.state.LogState.Shards[1] = shard
			start := pb.ScheduleCommand{UUID: "b", ServiceType: pb.LogService,
				ConfigChange: &pb.ConfigChange{ChangeType: startType,
					Replica: pb.Replica{UUID: "b", ShardID: 1, ReplicaID: 2, Epoch: 7}}}
			independent := pb.ScheduleCommand{UUID: "b", ServiceType: pb.LogService,
				CreateTaskService: &pb.CreateTaskService{TaskDatabase: "independent"}}
			unhappyQueue(t, s, start, independent)
			siblingID := s.state.ScheduleCommands["b"].CommandIDs[1]

			// A surviving voter reports the committed configuration without b.
			observed := pb.LogShardInfo{ShardID: 1, Epoch: 8,
				Replicas: map[uint64]string{1: "a"}}
			membershipHeartbeat(t, s, pb.LogStoreHeartbeat{UUID: "a",
				Replicas:                 []pb.LogReplicaInfo{{LogShardInfo: observed, ReplicaID: 1}},
				CommandDeliverySupported: true}, false)
			pending := s.state.ScheduleCommands["b"]
			require.Equal(t, []pb.ScheduleCommand{independent}, pending.Commands)
			require.Equal(t, []pb.ScheduleCommandID{siblingID}, pending.CommandIDs)
		})
	}
}
