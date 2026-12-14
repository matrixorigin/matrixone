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

package hakeeper

import (
	"bytes"
	"encoding/hex"
	"strconv"
	"testing"
	"time"

	sm "github.com/lni/dragonboat/v4/statemachine"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/stretchr/testify/require"
)

func TestCNDeletionSessionEvidence(t *testing.T) {
	const id = "cn"
	start := pb.CNStoreHeartbeat{UUID: id, ViewMetadataAdmissionSupported: true, ViewMetadataAdmissionGeneration: 1}
	next := start
	next.ViewMetadataAdmissionGeneration = 2
	finish := start
	finish.SQLSessionsDrained = true
	finishNext := next
	finishNext.SQLSessionsDrained = true

	for _, tc := range []struct {
		name       string
		heartbeats []pb.CNStoreHeartbeat
		generation uint64
		state      pb.CNSQLSessionState
	}{
		{"ordinary unready heartbeat", []pb.CNStoreHeartbeat{start}, 1, pb.CNSQLSessionTracked},
		{"duplicate final", []pb.CNStoreHeartbeat{start, finish, finish}, 1, pb.CNSQLSessionDrained},
		{"ordinary heartbeat revokes final", []pb.CNStoreHeartbeat{start, finish, start}, 1, pb.CNSQLSessionTracked},
		{"late final leaves replacement tracked", []pb.CNStoreHeartbeat{start, finish, next, finish}, 2, pb.CNSQLSessionTracked},
		{"final attests only to replacement", []pb.CNStoreHeartbeat{start, next, finishNext}, 2, pb.CNSQLSessionDrained},
		{"both generations drained", []pb.CNStoreHeartbeat{start, finish, next, finishNext}, 2, pb.CNSQLSessionDrained},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rsm := NewStateMachine(0, 1).(*stateMachine)
			for _, hb := range tc.heartbeats {
				applyCNDeletionHeartbeat(t, rsm, hb)
			}
			deleteCNForSessionEvidence(t, rsm, id)
			deleted := projectedCNDeletions(t, rsm)
			require.Len(t, deleted, 1)
			require.Equal(t, id, deleted[0].UUID)
			require.Equal(t, &pb.CNDeletionSessionEvidence{Generation: tc.generation, State: tc.state},
				deleted[0].CNDeletionSessionEvidence)
		})
	}

	t.Run("invalid final never updates registration", func(t *testing.T) {
		rsm := NewStateMachine(0, 1).(*stateMachine)
		applyCNDeletionHeartbeat(t, rsm, finish)
		require.Empty(t, rsm.state.CNState.Stores)

		applyCNDeletionHeartbeat(t, rsm, start)
		current := rsm.state.CNState.Stores[id]
		for _, invalidate := range []func(*pb.CNStoreHeartbeat){
			func(hb *pb.CNStoreHeartbeat) { hb.UUID = "" },
			func(hb *pb.CNStoreHeartbeat) { hb.ViewMetadataAdmissionGeneration = 0 },
			func(hb *pb.CNStoreHeartbeat) { hb.ViewMetadataAdmissionGeneration = 2 },
			func(hb *pb.CNStoreHeartbeat) { hb.ViewMetadataIngressReady = true },
			func(hb *pb.CNStoreHeartbeat) { hb.ViewMetadataAdmissionSupported = false },
		} {
			hb := finish
			hb.QueryAddress = "changed"
			invalidate(&hb)
			applyCNDeletionHeartbeat(t, rsm, hb)
			require.Equal(t, map[string]pb.CNStoreInfo{id: current}, rsm.state.CNState.Stores)
		}

		deleteCNForSessionEvidence(t, rsm, id)
		applyCNDeletionHeartbeat(t, rsm, finish)
		require.Empty(t, rsm.state.CNState.Stores)
		require.Len(t, projectedCNDeletions(t, rsm), 1)
	})

	t.Run("admission rejects stale ordinary heartbeat before recording its generation", func(t *testing.T) {
		rsm := NewStateMachine(0, 1).(*stateMachine)
		rsm.state.ViewMetadataAdmissionPreparing = true
		applyCNDeletionHeartbeat(t, rsm, next)
		applyCNDeletionHeartbeat(t, rsm, start)
		applyCNDeletionHeartbeat(t, rsm, finishNext)
		deleteCNForSessionEvidence(t, rsm, id)
		deleted := projectedCNDeletions(t, rsm)
		require.Len(t, deleted, 1)
		require.Equal(t, &pb.CNDeletionSessionEvidence{Generation: 2, State: pb.CNSQLSessionDrained},
			deleted[0].CNDeletionSessionEvidence)
	})
}

func TestCNReplacementRetainsUndrainedSessionOwner(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	predecessor := pb.CNStoreHeartbeat{
		UUID: "cn", ViewMetadataAdmissionSupported: true, ViewMetadataAdmissionGeneration: 1,
	}
	replacement := predecessor
	replacement.ViewMetadataAdmissionGeneration = 2
	applyCNDeletionHeartbeat(t, rsm, predecessor)
	applyCNDeletionHeartbeat(t, rsm, replacement)
	require.Empty(t, projectedCNDeletions(t, rsm))
	require.Equal(t, []pb.CNDeletionSessionOwner{{UUID: predecessor.UUID, Generation: 1}},
		rsm.state.CNDeletionSessionOwners)
	require.True(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved)

	// Neither a final heartbeat from the displaced generation nor a drain
	// of the replacement can establish retirement of the predecessor.
	lateFinal := predecessor
	lateFinal.SQLSessionsDrained = true
	applyCNDeletionHeartbeat(t, rsm, lateFinal)
	replacement.SQLSessionsDrained = true
	applyCNDeletionHeartbeat(t, rsm, replacement)
	deleteCNForSessionEvidence(t, rsm, replacement.UUID)
	rsm = recoverCNDeletionSnapshot(t, rsm)
	require.False(t, rsm.state.CNDeletionSessionsUnknown)
	require.True(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved)

	applyCNDeletionHeartbeat(t, rsm, predecessor)
	require.False(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved)
	applyCNDeletionHeartbeat(t, rsm, lateFinal)
	deleteCNForSessionEvidence(t, rsm, predecessor.UUID)
	require.Empty(t, rsm.state.CNDeletionSessionOwners)
	require.False(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved)
}

func TestCNDeletionSessionEvidenceSnapshot(t *testing.T) {
	t.Run("drained registration and deletion survive snapshots", func(t *testing.T) {
		rsm := NewStateMachine(0, 1).(*stateMachine)
		hb := pb.CNStoreHeartbeat{
			UUID: "drained-cn", ViewMetadataAdmissionSupported: true, ViewMetadataAdmissionGeneration: 13,
		}
		applyCNDeletionHeartbeat(t, rsm, hb)
		hb.SQLSessionsDrained = true
		applyCNDeletionHeartbeat(t, rsm, hb)

		rsm = recoverCNDeletionSnapshot(t, rsm)
		deleteCNForSessionEvidence(t, rsm, hb.UUID)
		rsm = recoverCNDeletionSnapshot(t, rsm)
		deleted := projectedCNDeletions(t, rsm)
		require.Len(t, deleted, 1)
		require.Equal(t, hb.UUID, deleted[0].UUID)
		require.Equal(t, &pb.CNDeletionSessionEvidence{Generation: 13, State: pb.CNSQLSessionDrained},
			deleted[0].CNDeletionSessionEvidence)
	})

	t.Run("legacy registrations cannot attest to earlier generations", func(t *testing.T) {
		// Legacy HAKeeperRSMState wire fixture with CNState.Stores["old-cn"]
		// at generation 5 and one CN tombstone for "dead-cn".
		legacy, err := hex.DecodeString("520f0a0d0a066f6c642d636e1203a0010582010d0a07646561642d636e1202434e")
		require.NoError(t, err)
		rsm := NewStateMachine(0, 1).(*stateMachine)
		require.NoError(t, rsm.RecoverFromSnapshot(bytes.NewReader(legacy), nil, nil))
		require.Equal(t, pb.CNSQLSessionUnknown, rsm.state.CNState.Stores["old-cn"].SQLSessionState)
		require.Equal(t, uint64(5), rsm.state.CNState.Stores["old-cn"].ViewMetadataAdmissionGeneration)

		hb := pb.CNStoreHeartbeat{
			UUID: "old-cn", ViewMetadataAdmissionSupported: true, ViewMetadataAdmissionGeneration: 5,
		}
		applyCNDeletionHeartbeat(t, rsm, hb)
		hb.SQLSessionsDrained = true
		applyCNDeletionHeartbeat(t, rsm, hb)
		deleteCNForSessionEvidence(t, rsm, hb.UUID)
		deleted := projectedCNDeletions(t, rsm)
		require.Len(t, deleted, 2)
		require.Equal(t, "dead-cn", deleted[0].UUID)
		require.Nil(t, deleted[0].CNDeletionSessionEvidence)
		require.Equal(t, hb.UUID, deleted[1].UUID)
		require.Equal(t, &pb.CNDeletionSessionEvidence{Generation: 5, State: pb.CNSQLSessionUnresolved},
			deleted[1].CNDeletionSessionEvidence)
	})
}

func TestCNDeletionSessionEvidenceOutlivesHistory(t *testing.T) {
	const id = "retired"
	const day = int64(24 * time.Hour)
	rsm := NewStateMachine(0, 1).(*stateMachine)
	heartbeat := pb.CNStoreHeartbeat{
		UUID: id, ViewMetadataAdmissionSupported: true, ViewMetadataAdmissionGeneration: 4,
	}
	applyCNDeletionHeartbeat(t, rsm, heartbeat)
	rsm.handleDeleteCNCmd(id, day)
	rsm.handleDeleteCNCmd("absent-cn", 8*day)
	require.Len(t, projectedCNDeletions(t, rsm), 1, "history includes the exact seven-day boundary")
	rsm.handleDeleteCNCmd("absent-cn", 8*day+1)
	require.Empty(t, projectedCNDeletions(t, rsm))

	rsm = recoverCNDeletionSnapshot(t, rsm)
	require.True(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved)
	applyCNDeletionHeartbeat(t, rsm, heartbeat)
	require.False(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved,
		"the same generation can contribute a live session inventory")
	heartbeat.SQLSessionsDrained = true
	applyCNDeletionHeartbeat(t, rsm, heartbeat)
	rsm.handleDeleteCNCmd(id, 9*day)
	require.Empty(t, rsm.state.CNDeletionSessionOwners)
	require.False(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved)
}

func TestCNDeletionSessionEvidenceFailsClosedWithoutIdentity(t *testing.T) {
	t.Run("legacy expiry survives snapshot", func(t *testing.T) {
		rsm := NewStateMachine(0, 1).(*stateMachine)
		rsm.state.DeletedStores = []pb.DeletedStore{{UUID: "legacy", StoreType: "CN", DownTime: 1}}
		rsm.handleDeleteCNCmd("absent-cn", int64(8*24*time.Hour))
		require.Empty(t, projectedCNDeletions(t, rsm))
		rsm = recoverCNDeletionSnapshot(t, rsm)
		require.True(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved)
	})

	t.Run("duplicates fit but overflow cannot forget an owner", func(t *testing.T) {
		rsm := NewStateMachine(0, 1).(*stateMachine)
		tracked := pb.CNStoreInfo{ViewMetadataAdmissionGeneration: 1, SQLSessionState: pb.CNSQLSessionTracked}
		for i := 0; i < maxCNDeletionSessionOwners; i++ {
			rsm.recordDepartedCNSessions(strconv.Itoa(i), tracked)
		}
		rsm.recordDepartedCNSessions("0", tracked)
		require.False(t, rsm.state.CNDeletionSessionsUnknown)
		require.Len(t, rsm.state.CNDeletionSessionOwners, maxCNDeletionSessionOwners)
		rsm.recordDepartedCNSessions("overflow", tracked)
		require.Empty(t, rsm.state.CNDeletionSessionOwners)
		rsm = recoverCNDeletionSnapshot(t, rsm)
		require.True(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved)
		rsm.state.State = pb.HAKeeperRunning
		result, err := rsm.Update(sm.Entry{Index: rsm.state.Index + 1, Cmd: GetConfirmStoppedLegacyCNSessionsCmd()})
		require.NoError(t, err)
		require.EqualValues(t, 1, result.Value)
		require.True(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved)
	})
}

func TestCNDeletionSessionEvidenceAfterStoppedUpgrade(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.State = pb.HAKeeperRunning
	legacy := pb.CNStoreHeartbeat{UUID: "legacy"}
	applyCNDeletionHeartbeat(t, rsm, legacy)
	deleteCNForSessionEvidence(t, rsm, legacy.UUID)
	require.True(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved)

	current := pb.CNStoreHeartbeat{UUID: "modern", ViewMetadataAdmissionSupported: true, ViewMetadataAdmissionGeneration: 1}
	applyCNDeletionHeartbeat(t, rsm, current)
	deleteCNForSessionEvidence(t, rsm, current.UUID)
	confirm := func() uint64 {
		result, err := rsm.Update(sm.Entry{Index: rsm.state.Index + 1, Cmd: GetConfirmStoppedLegacyCNSessionsCmd()})
		require.NoError(t, err)
		return result.Value
	}
	require.EqualValues(t, 1, confirm())
	rsm = recoverCNDeletionSnapshot(t, rsm)
	require.Zero(t, confirm(), "confirmation is consumed across snapshot recovery")
	require.True(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved,
		"a missing modern generation must still prevent cleanup")

	applyCNDeletionHeartbeat(t, rsm, current)
	current.SQLSessionsDrained = true
	applyCNDeletionHeartbeat(t, rsm, current)
	deleteCNForSessionEvidence(t, rsm, current.UUID)
	require.False(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved)
	applyCNDeletionHeartbeat(t, rsm, legacy)
	require.Zero(t, confirm())
	require.True(t, rsm.handleClusterDetailsQuery(Config{}).CNDeletionSessionsUnresolved,
		"legacy traffic after confirmation invalidates the stopped-upgrade assumption")
}

func applyCNDeletionHeartbeat(t *testing.T, rsm *stateMachine, hb pb.CNStoreHeartbeat) {
	t.Helper()
	data, err := hb.Marshal()
	require.NoError(t, err)
	_, err = rsm.Update(sm.Entry{Index: rsm.state.Index + 1, Cmd: GetCNStoreHeartbeatCmd(data)})
	require.NoError(t, err)
}

func deleteCNForSessionEvidence(t *testing.T, rsm *stateMachine, id string) {
	t.Helper()
	_, err := rsm.Update(sm.Entry{Index: rsm.state.Index + 1, Cmd: GetDeleteCNStoreCmd(pb.DeleteCNStore{StoreID: id})})
	require.NoError(t, err)
	require.NotContains(t, rsm.state.CNState.Stores, id)
}

func projectedCNDeletions(t *testing.T, rsm *stateMachine) []pb.DeletedStore {
	t.Helper()
	result, err := rsm.Lookup(&ClusterDetailsQuery{})
	require.NoError(t, err)
	data, err := result.(*pb.ClusterDetails).Marshal()
	require.NoError(t, err)
	var response pb.ClusterDetails
	require.NoError(t, response.Unmarshal(data))
	return response.DeletedStores
}

func recoverCNDeletionSnapshot(t *testing.T, from *stateMachine) *stateMachine {
	t.Helper()
	var snapshot bytes.Buffer
	require.NoError(t, from.SaveSnapshot(&snapshot, nil, nil))
	rsm := NewStateMachine(0, 2).(*stateMachine)
	require.NoError(t, rsm.RecoverFromSnapshot(&snapshot, nil, nil))
	return rsm
}
