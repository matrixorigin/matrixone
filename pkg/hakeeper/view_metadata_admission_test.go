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
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	sm "github.com/lni/dragonboat/v4/statemachine"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
)

func updateViewMetadataCN(
	t *testing.T,
	rsm *stateMachine,
	hb pb.CNStoreHeartbeat,
) pb.CommandBatch {
	t.Helper()
	data, err := hb.Marshal()
	require.NoError(t, err)
	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetCNStoreHeartbeatCmd(data),
	})
	require.NoError(t, err)
	var batch pb.CommandBatch
	require.NoError(t, batch.Unmarshal(result.Data))
	return batch
}

func updateViewMetadataProxy(
	t *testing.T,
	rsm *stateMachine,
	hb pb.ProxyHeartbeat,
) pb.CommandBatch {
	t.Helper()
	data, err := hb.Marshal()
	require.NoError(t, err)
	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetProxyHeartbeatCmd(data),
	})
	require.NoError(t, err)
	var batch pb.CommandBatch
	require.NoError(t, batch.Unmarshal(result.Data))
	return batch
}

func updateViewMetadataLog(t *testing.T, rsm *stateMachine, uuid string) {
	t.Helper()
	data, err := (&pb.LogStoreHeartbeat{
		UUID:                           uuid,
		ViewMetadataAdmissionSupported: true,
	}).Marshal()
	require.NoError(t, err)
	_, err = rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetLogStoreHeartbeatCmd(data),
	})
	require.NoError(t, err)
}

func updateViewMetadataLogWithProtocol(
	t *testing.T,
	rsm *stateMachine,
	uuid string,
	protocolV3 bool,
) {
	t.Helper()
	data, err := (&pb.LogStoreHeartbeat{
		UUID:                                     uuid,
		ViewMetadataAdmissionSupported:           true,
		ViewMetadataAdmissionProtocolV3Supported: protocolV3,
	}).Marshal()
	require.NoError(t, err)
	_, err = rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetLogStoreHeartbeatCmd(data),
	})
	require.NoError(t, err)
}

func TestViewMetadataAdmissionActivationUsesPostBarrierAcks(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.LogState.Shards[DefaultHAKeeperShardID] = pb.LogShardInfo{
		Replicas: map[uint64]string{1: "log-1"},
	}
	updateViewMetadataLog(t, rsm, "log-1")
	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 10,
		ViewMetadataIngressReady:        true,
	})
	updateViewMetadataProxy(t, rsm, pb.ProxyHeartbeat{
		UUID:                            "proxy-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 20,
	})

	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmd(),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), result.Value)
	require.True(t, rsm.state.ViewMetadataAdmissionPreparing)
	require.Equal(t, uint64(1), rsm.state.ViewMetadataAdmissionEpoch)
	require.True(t, rsm.state.ViewMetadataRevalidationRequired)
	require.Empty(t, rsm.state.ViewMetadataAdmissionLogReady)
	require.Empty(t, rsm.state.ViewMetadataAdmissionCNReady)
	require.Empty(t, rsm.state.ViewMetadataAdmissionProxyReady)
	require.True(t, rsm.state.CNState.Stores["cn-1"].ViewMetadataAdmissionReady,
		"pre-barrier services remain active during preparation")

	// Pre-barrier observations were discarded. Phase two cannot commit until
	// every participant acknowledges epoch 1 after the replicated barrier and
	// one CN confirms the durable catalog fence.
	result, err = rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfig(Config{}),
	})
	require.NoError(t, err)
	require.Zero(t, result.Value)

	updateViewMetadataLog(t, rsm, "log-1")
	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 10,
		ViewMetadataObservedEpoch:       1,
		ViewMetadataCatalogFencedEpoch:  1,
		ViewMetadataIngressReady:        true,
	})
	updateViewMetadataProxy(t, rsm, pb.ProxyHeartbeat{
		UUID:                            "proxy-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 20,
		ViewMetadataObservedEpoch:       1,
	})
	result, err = rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfig(Config{}),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), result.Value)
	require.True(t, rsm.state.ViewMetadataAdmissionEnabled)
	require.False(t, rsm.state.ViewMetadataAdmissionPreparing)
	require.True(t, rsm.state.CNState.Stores["cn-1"].ViewMetadataAdmissionReady)
	require.True(t, rsm.state.ProxyState.Stores["proxy-1"].ViewMetadataAdmissionReady)
}

func TestPersistedExpressionProtocolActivationStartsBarrier(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.LogState.Shards[DefaultHAKeeperShardID] = pb.LogShardInfo{
		Replicas: map[uint64]string{1: "log-1"},
	}
	updateViewMetadataLogWithProtocol(t, rsm, "log-1", true)
	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                               "cn-1",
		ViewMetadataAdmissionSupported:     true,
		ViewMetadataAdmissionGeneration:    10,
		ViewMetadataIngressReady:           true,
		PersistedExpressionProtocolVersion: uint64(defines.MORPCLatestVersion),
	})
	updateViewMetadataProxy(t, rsm, pb.ProxyHeartbeat{
		UUID:                            "proxy-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 20,
	})
	cfg := Config{TickPerSecond: 1, CNStoreTimeout: 10 * time.Second, ProxyStoreTimeout: 10 * time.Second}
	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfigWithProtocol(cfg, uint64(defines.MORPCLatestVersion)),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), result.Value)
	require.True(t, rsm.state.ViewMetadataAdmissionPreparing)
	require.Equal(t, uint64(1), rsm.state.ViewMetadataAdmissionEpoch)
	require.Equal(t, uint64(defines.MORPCLatestVersion), rsm.state.PersistedExpressionRequiredProtocolVersion)

	updateViewMetadataLogWithProtocol(t, rsm, "log-1", true)
	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                               "cn-1",
		ViewMetadataAdmissionSupported:     true,
		ViewMetadataAdmissionGeneration:    10,
		ViewMetadataObservedEpoch:          1,
		ViewMetadataCatalogFencedEpoch:     1,
		ViewMetadataIngressReady:           true,
		PersistedExpressionProtocolVersion: uint64(defines.MORPCLatestVersion),
	})
	updateViewMetadataProxy(t, rsm, pb.ProxyHeartbeat{
		UUID:                            "proxy-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 20,
		ViewMetadataObservedEpoch:       1,
	})
	result, err = rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfig(cfg),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), result.Value)
	require.True(t, rsm.state.ViewMetadataAdmissionEnabled)
}

func TestPersistedExpressionProtocolPendingSnapshotClosesOnlyAuthoring(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 2
	rsm.state.ViewMetadataRevalidationRequired = true
	rsm.state.ViewMetadataCatalogFencedEpoch = 2
	rsm.state.LogState.Shards[DefaultHAKeeperShardID] = pb.LogShardInfo{
		Replicas: map[uint64]string{1: "log-1"},
	}
	updateViewMetadataLogWithProtocol(t, rsm, "log-1", true)
	rsm.state.CNState.Stores["cn-low"] = pb.CNStoreInfo{
		Tick:                            10,
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 1,
		ViewMetadataObservedEpoch:       2,
		ViewMetadataCatalogFencedEpoch:  2,
		ViewMetadataAdmissionReady:      true,
		ViewMetadataIngressReady:        true,
	}
	rsm.state.CNState.Stores["cn-ready"] = pb.CNStoreInfo{
		Tick:                               10,
		ViewMetadataAdmissionSupported:     true,
		ViewMetadataAdmissionGeneration:    1,
		ViewMetadataObservedEpoch:          2,
		ViewMetadataCatalogFencedEpoch:     2,
		ViewMetadataAdmissionReady:         true,
		ViewMetadataIngressReady:           true,
		PersistedExpressionProtocolVersion: uint64(defines.MORPCLatestVersion),
	}
	cfg := Config{TickPerSecond: 1, CNStoreTimeout: 10 * time.Second}
	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd: GetEnableViewMetadataAdmissionCmdForConfigWithProtocol(
			cfg, uint64(defines.MORPCLatestVersion)),
	})
	require.NoError(t, err)
	require.Zero(t, result.Value)
	require.True(t, rsm.state.PersistedExpressionProtocolActivationPending)
	require.False(t, rsm.state.CNState.Stores["cn-low"].ViewMetadataAdmissionReady)

	// The upgraded CN may still read/revalidate existing metadata while the
	// decoder floor is durable, but the CN-facing snapshot must not let it
	// publish the new authoring floor before the new epoch starts.
	ready := rsm.viewMetadataAdmissionSnapshot("cn-ready", false)
	require.True(t, ready.Ready)
	require.True(t, ready.Admitted)
	require.True(t, ready.PersistedExpressionProtocolActivationPending)
	low := rsm.viewMetadataAdmissionSnapshot("cn-low", false)
	require.False(t, low.Ready)
	require.False(t, low.Admitted)
	require.True(t, low.PersistedExpressionProtocolActivationPending)
	details := rsm.handleClusterDetailsQuery(cfg)
	require.NotNil(t, details.ViewMetadataAdmission)
	require.True(t, details.ViewMetadataAdmission.PersistedExpressionProtocolActivationPending)
}

func TestViewMetadataAdmissionFloorRejectsLegacyCNAndLogReplica(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 4
	rsm.state.ViewMetadataCatalogFencedEpoch = 4
	rsm.state.PersistedExpressionRequiredProtocolVersion = uint64(defines.MORPCLatestVersion)
	rsm.state.LogState.Shards[DefaultHAKeeperShardID] = pb.LogShardInfo{
		Replicas: map[uint64]string{1: "log-1"},
	}
	updateViewMetadataLogWithProtocol(t, rsm, "log-1", true)

	// An old CN can still send the lifecycle heartbeat, but its zero capability
	// must not be admitted or marked ready after the durable floor is raised.
	batch := updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "legacy-cn",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 7,
		ViewMetadataObservedEpoch:       4,
		ViewMetadataCatalogFencedEpoch:  4,
		ViewMetadataIngressReady:        true,
	})
	require.False(t, batch.ViewMetadataAdmission.Admitted)
	require.False(t, batch.ViewMetadataAdmission.Ready)
	require.False(t, rsm.state.CNState.Stores["legacy-cn"].ViewMetadataAdmissionReady)

	// A late LogStore join must understand the protocol-bearing admission
	// payload before its
	// replica can be added to the HAKeeper RSM. The old admission bit alone is
	// not enough once the floor is active.
	command := pb.ScheduleCommand{
		UUID:        "legacy-log",
		ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{
			ChangeType: pb.AddReplica,
			Replica:    pb.Replica{UUID: "legacy-log", ShardID: DefaultHAKeeperShardID},
		},
	}
	require.False(t, rsm.logScheduleCommandDeliverable(command))
	updateViewMetadataLogWithProtocol(t, rsm, "legacy-log", true)
	require.True(t, rsm.logScheduleCommandDeliverable(command))
}

func TestViewMetadataAdmissionDeAdmitsLowerGenerationAfterFloor(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 4
	rsm.state.PersistedExpressionRequiredProtocolVersion = uint64(defines.MORPCLatestVersion)
	rsm.state.CNState.Stores["cn-1"] = pb.CNStoreInfo{
		ViewMetadataAdmissionSupported:     true,
		ViewMetadataAdmissionGeneration:    9,
		ViewMetadataAdmissionReady:         true,
		ViewMetadataIngressReady:           true,
		PersistedExpressionProtocolVersion: uint64(defines.MORPCLatestVersion),
	}
	accepted := updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 8,
		ViewMetadataIngressReady:        true,
	})
	require.Equal(t, uint64(9), accepted.ViewMetadataAdmission.Generation)
	require.False(t, rsm.state.CNState.Stores["cn-1"].ViewMetadataAdmissionReady)

	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                               "cn-1",
		ViewMetadataAdmissionSupported:     true,
		ViewMetadataAdmissionGeneration:    10,
		ViewMetadataObservedEpoch:          5,
		ViewMetadataCatalogFencedEpoch:     5,
		ViewMetadataIngressReady:           true,
		PersistedExpressionProtocolVersion: uint64(defines.MORPCLatestVersion),
	})
	require.Equal(t, uint64(5), rsm.state.ViewMetadataAdmissionEpoch)
	require.Equal(t, uint64(9), rsm.state.ViewMetadataAdmissionCNTargets["cn-1"])
	require.False(t, rsm.state.CNState.Stores["cn-1"].ViewMetadataAdmissionReady,
		"a newer generation must not bypass the previous owner's drain target")
}

func TestViewMetadataAdmissionRecordsFloorBeforeLiveCNUpgrade(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 2
	rsm.state.ViewMetadataRevalidationRequired = true
	rsm.state.ViewMetadataCatalogFencedEpoch = 2
	rsm.state.LogState.Shards[DefaultHAKeeperShardID] = pb.LogShardInfo{
		Replicas: map[uint64]string{1: "log-1"},
	}
	updateViewMetadataLogWithProtocol(t, rsm, "log-1", true)
	rsm.state.CNState.Stores["cn-1"] = pb.CNStoreInfo{
		Tick:                            10,
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 1,
		ViewMetadataObservedEpoch:       2,
		ViewMetadataCatalogFencedEpoch:  2,
		ViewMetadataAdmissionReady:      true,
		ViewMetadataIngressReady:        true,
	}
	cfg := Config{TickPerSecond: 1, CNStoreTimeout: 10 * time.Second, ProxyStoreTimeout: 10 * time.Second}
	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfigWithProtocol(cfg, uint64(defines.MORPCLatestVersion)),
	})
	require.NoError(t, err)
	require.Zero(t, result.Value)
	require.Equal(t, uint64(defines.MORPCLatestVersion),
		rsm.state.PersistedExpressionRequiredProtocolVersion,
		"the rejected tag is already in the log, so its decoder floor must be durable")
	require.True(t, rsm.state.PersistedExpressionProtocolActivationPending)
	require.False(t, rsm.state.CNState.Stores["cn-1"].ViewMetadataAdmissionReady,
		"a lower-capability CN must be withdrawn as soon as the decoder floor is recorded")
	joining := pb.ScheduleCommand{
		UUID:        "joining-log",
		ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{
			ChangeType: pb.AddReplica,
			Replica: pb.Replica{
				UUID:    "joining-log",
				ShardID: DefaultHAKeeperShardID,
			},
		},
	}
	rsm.state.LogState.Stores["joining-log"] = pb.LogStoreInfo{
		CommandDeliverySupported:                 true,
		ViewMetadataAdmissionSupported:           true,
		ViewMetadataAdmissionProtocolV3Supported: false,
	}
	require.False(t, rsm.logScheduleCommandDeliverable(joining),
		"a lower-capability LogStore must be fenced even before admission enters preparing")

	buf := bytes.NewBuffer(nil)
	require.NoError(t, rsm.SaveSnapshot(buf, nil, nil))
	recovered := NewStateMachine(0, 2).(*stateMachine)
	require.NoError(t, recovered.RecoverFromSnapshot(bytes.NewReader(buf.Bytes()), nil, nil))
	require.Equal(t, uint64(defines.MORPCLatestVersion),
		recovered.state.PersistedExpressionRequiredProtocolVersion)
	require.True(t, recovered.state.PersistedExpressionProtocolActivationPending)
	require.False(t, recovered.logScheduleCommandDeliverable(joining),
		"snapshot recovery must preserve the decoder admission fence")

	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                               "cn-1",
		ViewMetadataAdmissionSupported:     true,
		ViewMetadataAdmissionGeneration:    1,
		ViewMetadataObservedEpoch:          2,
		ViewMetadataCatalogFencedEpoch:     2,
		ViewMetadataIngressReady:           true,
		PersistedExpressionProtocolVersion: uint64(defines.MORPCLatestVersion),
	})
	result, err = rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfigWithProtocol(cfg, uint64(defines.MORPCLatestVersion)),
	})
	require.NoError(t, err)
	require.Zero(t, result.Value)
	require.Equal(t, uint64(defines.MORPCLatestVersion), rsm.state.PersistedExpressionRequiredProtocolVersion)
	require.False(t, rsm.state.PersistedExpressionProtocolActivationPending)
	require.Equal(t, uint64(3), rsm.state.ViewMetadataAdmissionEpoch)
	require.Zero(t, rsm.state.ViewMetadataCatalogFencedEpoch)
	require.True(t, rsm.state.ViewMetadataRevalidationRequired,
		"raising the floor must start a fresh admission epoch")

	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                               "cn-1",
		ViewMetadataAdmissionSupported:     true,
		ViewMetadataAdmissionGeneration:    1,
		ViewMetadataObservedEpoch:          3,
		ViewMetadataCatalogFencedEpoch:     3,
		ViewMetadataIngressReady:           true,
		PersistedExpressionProtocolVersion: uint64(defines.MORPCLatestVersion),
	})
	result, err = rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfig(cfg),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), result.Value)
	require.True(t, rsm.state.CNState.Stores["cn-1"].ViewMetadataAdmissionReady)
}

func TestPersistedExpressionProtocolActivationBeforeIngressAfterRecovery(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 1
	rsm.state.ViewMetadataCatalogFencedEpoch = 1
	rsm.state.LogState.Shards[DefaultHAKeeperShardID] = pb.LogShardInfo{Replicas: map[uint64]string{1: "log-1"}}
	updateViewMetadataLogWithProtocol(t, rsm, "log-1", true)
	heartbeat := pb.CNStoreHeartbeat{
		UUID: "cn-1", ViewMetadataAdmissionSupported: true,
		ViewMetadataAdmissionGeneration: 1, ViewMetadataObservedEpoch: 1,
		ViewMetadataCatalogFencedEpoch:     1,
		ViewMetadataRefreshSupported:       true,
		PersistedExpressionProtocolVersion: uint64(defines.MORPCLatestVersion),
	}
	updateViewMetadataCN(t, rsm, heartbeat)
	// An old snapshot can contain pending even though this CN is admitted.
	rsm.state.ViewMetadataAdmissionPending = true
	rsm.state.PersistedExpressionRequiredProtocolVersion = uint64(defines.MORPCLatestVersion)
	rsm.state.PersistedExpressionProtocolActivationPending = true
	buf := bytes.NewBuffer(nil)
	require.NoError(t, rsm.SaveSnapshot(buf, nil, nil))
	recovered := NewStateMachine(0, 2).(*stateMachine)
	require.NoError(t, recovered.RecoverFromSnapshot(bytes.NewReader(buf.Bytes()), nil, nil))
	cfg := Config{TickPerSecond: 1, CNStoreTimeout: 10 * time.Second, ProxyStoreTimeout: 10 * time.Second}
	apply := func(cmd []byte) sm.Result {
		result, err := recovered.Update(sm.Entry{Index: recovered.state.Index + 1, Cmd: cmd})
		require.NoError(t, err)
		return result
	}
	apply(GetEnableViewMetadataAdmissionCmdForConfig(cfg))
	require.False(t, recovered.state.ViewMetadataAdmissionPending)
	require.False(t, recovered.viewMetadataAdmissionSnapshot("cn-1", false).Ready)
	apply(GetEnableViewMetadataAdmissionCmdForConfigWithProtocol(cfg, uint64(defines.MORPCLatestVersion)))
	require.False(t, recovered.state.PersistedExpressionProtocolActivationPending)
	require.Equal(t, uint64(2), recovered.state.ViewMetadataAdmissionEpoch)
	require.Zero(t, recovered.state.ViewMetadataCatalogFencedEpoch)
	stale := updateViewMetadataCN(t, recovered, heartbeat)
	require.False(t, stale.ViewMetadataAdmission.Admitted)
	heartbeat.ViewMetadataObservedEpoch = 2
	heartbeat.ViewMetadataCatalogFencedEpoch = 2
	fenced := updateViewMetadataCN(t, recovered, heartbeat)
	require.True(t, fenced.ViewMetadataAdmission.Admitted)
	require.False(t, fenced.ViewMetadataAdmission.Ready)
	require.False(t, fenced.ViewMetadataAdmission.PersistedExpressionProtocolActivationPending)
	heartbeat.ViewMetadataIngressReady = true
	ready := updateViewMetadataCN(t, recovered, heartbeat)
	require.True(t, ready.ViewMetadataAdmission.Ready)
}

func TestPersistedExpressionProtocolActivationRevokesStaleLowerCN(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.Tick = 100
	rsm.state.LogState.Shards[DefaultHAKeeperShardID] = pb.LogShardInfo{
		Replicas: map[uint64]string{1: "log-1"},
	}
	updateViewMetadataLogWithProtocol(t, rsm, "log-1", true)
	// This CN was routable before the floor transition, but its last heartbeat
	// is both expired and incapable of proving the new persisted-expression
	// contract. It must be withdrawn in the same RSM entry that starts the
	// protocol barrier; cluster-service uses this bit directly for routing.
	rsm.state.CNState.Stores["stale-cn"] = pb.CNStoreInfo{
		Tick:                            1,
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 7,
		ViewMetadataAdmissionReady:      true,
		ViewMetadataIngressReady:        true,
	}
	cfg := Config{TickPerSecond: 1, CNStoreTimeout: 10 * time.Second}
	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfigWithProtocol(cfg, uint64(defines.MORPCLatestVersion)),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), result.Value)
	require.True(t, rsm.state.ViewMetadataAdmissionPreparing)
	require.False(t, rsm.state.CNState.Stores["stale-cn"].ViewMetadataAdmissionReady)
	details := rsm.handleClusterDetailsQuery(cfg)
	require.Len(t, details.CNStores, 1)
	require.Equal(t, "stale-cn", details.CNStores[0].UUID)
	require.Equal(t, pb.TimeoutState, details.CNStores[0].State)
	require.False(t, details.CNStores[0].ViewMetadataAdmissionReady,
		"internal discovery must not grant public routing admission")
}

func TestPersistedExpressionProtocolRaiseKeepsOldGenerationDrainTarget(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.Tick = 100
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 3
	rsm.state.ViewMetadataRevalidationRequired = true
	rsm.state.ViewMetadataCatalogFencedEpoch = 3
	rsm.state.PersistedExpressionRequiredProtocolVersion = uint64(defines.MORPCVersion72)
	rsm.state.LogState.Shards[DefaultHAKeeperShardID] = pb.LogShardInfo{
		Replicas: map[uint64]string{1: "log-1"},
	}
	updateViewMetadataLogWithProtocol(t, rsm, "log-1", true)
	rsm.state.CNState.Stores["cn-1"] = pb.CNStoreInfo{
		Tick:                               1,
		ViewMetadataAdmissionSupported:     true,
		ViewMetadataAdmissionGeneration:    10,
		ViewMetadataAdmissionReady:         true,
		ViewMetadataIngressReady:           true,
		PersistedExpressionProtocolVersion: uint64(defines.MORPCVersion72),
	}
	// The old generation is expired, so it cannot block committing the raise,
	// but a newer process must still not replace its drain target. This keeps
	// the generation handoff safety rule independent of the protocol floor.
	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd: GetEnableViewMetadataAdmissionCmdForConfigWithProtocol(
			Config{TickPerSecond: 1, CNStoreTimeout: 10 * time.Second},
			uint64(defines.MORPCVersion72+1),
		),
	})
	require.NoError(t, err)
	require.Zero(t, result.Value)
	require.Equal(t, uint64(defines.MORPCVersion72+1),
		rsm.state.PersistedExpressionRequiredProtocolVersion)
	require.False(t, rsm.state.CNState.Stores["cn-1"].ViewMetadataAdmissionReady)

	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                               "cn-1",
		ViewMetadataAdmissionSupported:     true,
		ViewMetadataAdmissionGeneration:    11,
		ViewMetadataObservedEpoch:          rsm.state.ViewMetadataAdmissionEpoch,
		ViewMetadataIngressReady:           true,
		PersistedExpressionProtocolVersion: uint64(defines.MORPCVersion72 + 1),
	})
	require.Equal(t, uint64(10), rsm.state.ViewMetadataAdmissionCNTargets["cn-1"])
	require.False(t, rsm.state.CNState.Stores["cn-1"].ViewMetadataAdmissionReady)
}

type admissionInventoryClient struct {
	details pb.ClusterDetails // Immutable snapshot; cluster refresh may read it concurrently.
}

func (c *admissionInventoryClient) GetClusterDetails(ctx context.Context) (pb.ClusterDetails, error) {
	return c.details, ctx.Err()
}

func TestViewMetadataAdmissionPreparingKeepsRegisteredOwners(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.LogState.Shards[DefaultHAKeeperShardID] = pb.LogShardInfo{
		Replicas: map[uint64]string{1: "log-1"},
	}
	updateViewMetadataLog(t, rsm, "log-1")
	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:           "legacy-cn",
		ServiceAddress: "legacy-pipeline",
	})
	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "pending-cn",
		ServiceAddress:                  "pending-pipeline",
		LockServiceAddress:              "pending-lock",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 2,
	})

	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmd(),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), result.Value)
	require.True(t, rsm.state.CNState.Stores["legacy-cn"].ViewMetadataAdmissionReady)
	require.False(t, rsm.state.CNState.Stores["pending-cn"].ViewMetadataAdmissionReady)

	details := rsm.handleClusterDetailsQuery(Config{})
	require.Len(t, details.CNStores, 2)
	require.False(t, rsm.state.CNState.Stores["pending-cn"].ViewMetadataAdmissionSupported)
	runtime.SetupServiceBasedRuntime(t.Name(), runtime.DefaultRuntime())
	cluster := clusterservice.NewMOCluster(t.Name(), &admissionInventoryClient{details: *details}, time.Hour)
	t.Cleanup(cluster.Close)
	require.NoError(t, cluster.(clusterservice.AuthoritativeRefresher).Refresh(context.Background()))
	var raw []string
	require.NoError(t, clusterservice.GetCNServiceRawWithContext(context.Background(), cluster,
		clusterservice.NewSelectAll(), func(cn metadata.CNService) bool {
			raw = append(raw, cn.ServiceID)
			if cn.ServiceID == "pending-cn" {
				require.Equal(t, "pending-lock", cn.LockServiceAddress)
				require.Equal(t, uint64(2), cn.ViewMetadataAdmissionGeneration)
			}
			return true
		}))
	require.ElementsMatch(t, []string{"legacy-cn", "pending-cn"}, raw)
	var public []string
	collectPublic := func(cn metadata.CNService) bool {
		public = append(public, cn.ServiceID)
		return true
	}
	cluster.GetCNService(clusterservice.NewSelectAll(), collectPublic)
	require.Equal(t, []string{"legacy-cn"}, public)
	public = nil
	cluster.GetCNServiceWithoutWorkingState(clusterservice.NewSelectAll(), collectPublic)
	require.Equal(t, []string{"legacy-cn"}, public)
	public = nil
	require.NoError(t, clusterservice.GetCNServiceWithoutWorkingStateWithContext(context.Background(),
		cluster, clusterservice.NewSelectAll(), collectPublic))
	require.Equal(t, []string{"legacy-cn"}, public)

	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID: "pending-cn", LockServiceAddress: "pending-lock",
		ViewMetadataAdmissionSupported: true, ViewMetadataAdmissionGeneration: 2,
	})
	require.Len(t, rsm.handleClusterDetailsQuery(Config{}).CNStores, 2)
	require.False(t, rsm.state.CNState.Stores["pending-cn"].ViewMetadataAdmissionReady)
	_, err = rsm.Update(sm.Entry{Index: rsm.state.Index + 1,
		Cmd: GetDeleteCNStoreCmd(pb.DeleteCNStore{StoreID: "pending-cn"})})
	require.NoError(t, err)
	details = rsm.handleClusterDetailsQuery(Config{})
	require.Len(t, details.CNStores, 1)
	require.Equal(t, "legacy-cn", details.CNStores[0].UUID, "real deletion must still remove the owner")
}

func TestViewMetadataAdmissionRejectsStaleGeneration(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 3
	rsm.state.ViewMetadataRevalidationRequired = true
	rsm.state.ViewMetadataCatalogFencedEpoch = 3

	batch := updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ServiceAddress:                  "new-address",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 12,
		ViewMetadataObservedEpoch:       3,
		ViewMetadataIngressReady:        true,
	})
	require.Equal(t, uint64(12), batch.ViewMetadataAdmission.Generation)
	require.True(t, batch.ViewMetadataAdmission.Ready)

	batch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ServiceAddress:                  "stale-address",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 11,
		ViewMetadataObservedEpoch:       3,
	})
	require.Equal(t, uint64(12), batch.ViewMetadataAdmission.Generation)
	require.Equal(t, "new-address", rsm.state.CNState.Stores["cn-1"].ServiceAddress)
	require.Equal(t, uint64(12),
		rsm.state.CNState.Stores["cn-1"].ViewMetadataAdmissionGeneration)
}

func TestViewMetadataAdmissionAllowsGenerationRollbackBeforeActivation(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.Tick = 3
	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ServiceAddress:                  "new-cn",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 12,
	})
	updateViewMetadataProxy(t, rsm, pb.ProxyHeartbeat{
		UUID:                            "proxy-1",
		ListenAddress:                   "new-proxy",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 13,
	})

	rsm.state.Tick = 7
	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:           "cn-1",
		ServiceAddress: "rolled-back-cn",
	})
	updateViewMetadataProxy(t, rsm, pb.ProxyHeartbeat{
		UUID:          "proxy-1",
		ListenAddress: "rolled-back-proxy",
	})

	cn := rsm.state.CNState.Stores["cn-1"]
	require.Equal(t, uint64(0), cn.ViewMetadataAdmissionGeneration)
	require.Equal(t, uint64(7), cn.Tick)
	require.Equal(t, "rolled-back-cn", cn.ServiceAddress)
	proxy := rsm.state.ProxyState.Stores["proxy-1"]
	require.Equal(t, uint64(0), proxy.ViewMetadataAdmissionGeneration)
	require.Equal(t, uint64(7), proxy.Tick)
	require.Equal(t, "rolled-back-proxy", proxy.ListenAddress)
}

func TestViewMetadataAdmissionReplacementKeepsOldGenerationUntilTimeout(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.Tick = 10
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 3
	rsm.state.ViewMetadataRevalidationRequired = true
	rsm.state.ViewMetadataCatalogFencedEpoch = 3
	rsm.state.CNState.Stores["cn-1"] = pb.CNStoreInfo{
		Tick:                            10,
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 10,
		ViewMetadataObservedEpoch:       3,
		ViewMetadataAdmissionReady:      true,
		ViewMetadataIngressReady:        true,
	}
	rsm.state.ProxyState.Stores["proxy-1"] = pb.ProxyStore{
		UUID:                            "proxy-1",
		Tick:                            10,
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 20,
		ViewMetadataObservedEpoch:       3,
		ViewMetadataAdmissionReady:      true,
	}

	rsm.state.Tick = 11
	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 11,
		ViewMetadataObservedEpoch:       3,
		ViewMetadataIngressReady:        true,
		ViewMetadataRefreshSupported:    true,
	})
	updateViewMetadataProxy(t, rsm, pb.ProxyHeartbeat{
		UUID:                            "proxy-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 21,
		ViewMetadataObservedEpoch:       3,
	})
	require.Equal(t, uint64(10), rsm.state.ViewMetadataAdmissionCNTargets["cn-1"])
	require.Equal(t, uint64(10), rsm.state.ViewMetadataAdmissionCNTargetTicks["cn-1"])
	require.Equal(t, uint64(20), rsm.state.ViewMetadataAdmissionProxyTargets["proxy-1"])
	require.Equal(t, uint64(10), rsm.state.ViewMetadataAdmissionProxyTargetTicks["proxy-1"])

	otherBatch := updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-2",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 30,
		ViewMetadataObservedEpoch:       3,
		ViewMetadataRefreshSupported:    true,
	})
	require.True(t, otherBatch.ViewMetadataAdmission.Admitted,
		"a stale replaced-generation target must not block another UUID")
	require.False(t, otherBatch.ViewMetadataAdmission.Ready)
	require.True(t, rsm.state.ViewMetadataAdmissionPending)
	cnBatch := updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 11,
		ViewMetadataObservedEpoch:       3,
		ViewMetadataIngressReady:        true,
		ViewMetadataRefreshSupported:    true,
	})
	require.False(t, cnBatch.ViewMetadataAdmission.Admitted,
		"the replacement must remain fenced until its own old generation expires")

	// Rejected heartbeats from the replaced processes receive the authoritative
	// generation but cannot refresh their captured target ticks.
	rsm.state.Tick = 12
	cnBatch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 10,
	})
	proxyBatch := updateViewMetadataProxy(t, rsm, pb.ProxyHeartbeat{
		UUID:                            "proxy-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 20,
	})
	require.Equal(t, uint64(11), cnBatch.ViewMetadataAdmission.Generation)
	require.Equal(t, uint64(21), proxyBatch.ViewMetadataAdmission.Generation)
	require.Equal(t, uint64(10), rsm.state.ViewMetadataAdmissionCNTargetTicks["cn-1"])
	require.Equal(t, uint64(10), rsm.state.ViewMetadataAdmissionProxyTargetTicks["proxy-1"])

	// A third overlapping process extends the revocation deadline to the latest
	// replaced owner without forgetting the still-unexpired oldest generation.
	rsm.state.Tick = 13
	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 12,
		ViewMetadataObservedEpoch:       3,
		ViewMetadataIngressReady:        true,
		ViewMetadataRefreshSupported:    true,
	})
	require.Equal(t, uint64(10), rsm.state.ViewMetadataAdmissionCNTargets["cn-1"])
	require.Equal(t, uint64(11), rsm.state.ViewMetadataAdmissionCNTargetTicks["cn-1"])
	rsm.state.Tick = 14
	cnBatch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 11,
	})
	require.Equal(t, uint64(12), cnBatch.ViewMetadataAdmission.Generation)
	require.Equal(t, uint64(11), rsm.state.ViewMetadataAdmissionCNTargetTicks["cn-1"])

	cfg := Config{
		TickPerSecond:     1,
		CNStoreTimeout:    5 * time.Second,
		ProxyStoreTimeout: 5 * time.Second,
	}
	rsm.state.Tick = 16
	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfig(cfg),
	})
	require.NoError(t, err)
	require.Zero(t, result.Value)
	require.True(t, rsm.state.ViewMetadataAdmissionPending)

	rsm.state.Tick = 17
	result, err = rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfig(cfg),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), result.Value)
	require.False(t, rsm.state.ViewMetadataAdmissionPending)
	require.True(t, rsm.state.CNState.Stores["cn-1"].ViewMetadataAdmissionReady)
	require.True(t, rsm.state.ProxyState.Stores["proxy-1"].ViewMetadataAdmissionReady)
	otherBatch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID: "cn-2", ViewMetadataAdmissionSupported: true,
		ViewMetadataAdmissionGeneration: 30, ViewMetadataObservedEpoch: 3,
		ViewMetadataIngressReady: true, ViewMetadataRefreshSupported: true,
	})
	require.True(t, otherBatch.ViewMetadataAdmission.Ready)
}

func TestViewMetadataAdmissionCleanRestartSkipsOldGenerationTimeout(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.Tick = 10
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 3
	rsm.state.ViewMetadataRevalidationRequired = true
	rsm.state.ViewMetadataCatalogFencedEpoch = 3

	old := pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 10,
		ViewMetadataObservedEpoch:       3,
		ViewMetadataCatalogFencedEpoch:  3,
		ViewMetadataIngressReady:        true,
	}
	batch := updateViewMetadataCN(t, rsm, old)
	require.True(t, batch.ViewMetadataAdmission.Ready)

	// A graceful shutdown publishes its ingress withdrawal before exiting.
	// This distinguishes it from a crashed or partitioned old generation,
	// which must continue to fence its replacement until store timeout.
	old.ViewMetadataIngressReady = false
	batch = updateViewMetadataCN(t, rsm, old)
	require.False(t, batch.ViewMetadataAdmission.Ready)
	require.False(t, rsm.state.CNState.Stores[old.UUID].ViewMetadataAdmissionReady)

	rsm.state.Tick = 11
	batch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            old.UUID,
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 11,
		ViewMetadataObservedEpoch:       3,
		ViewMetadataCatalogFencedEpoch:  3,
		ViewMetadataRefreshSupported:    true,
	})
	require.True(t, batch.ViewMetadataAdmission.Admitted,
		"a clean restart must not wait for the old generation's store timeout")
	require.Empty(t, rsm.state.ViewMetadataAdmissionCNTargets)
}

func TestViewMetadataAdmissionPreparingWaitsForReplacedGenerationTimeout(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.Tick = 5
	rsm.state.ViewMetadataAdmissionPreparing = true
	rsm.state.ViewMetadataAdmissionEpoch = 1
	rsm.state.ViewMetadataRevalidationRequired = true
	rsm.state.ViewMetadataCatalogFencedEpoch = 1
	rsm.state.LogState.Shards[DefaultHAKeeperShardID] = pb.LogShardInfo{
		Replicas: map[uint64]string{1: "log-1"},
	}
	rsm.state.ViewMetadataAdmissionLogReady = map[string]bool{"log-1": true}
	rsm.state.ViewMetadataAdmissionCNReady = map[string]bool{"cn-1": true}
	rsm.state.ViewMetadataAdmissionProxyReady = make(map[string]bool)
	rsm.state.CNState.Stores["cn-1"] = pb.CNStoreInfo{
		Tick:                            5,
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 2,
		ViewMetadataObservedEpoch:       1,
		ViewMetadataCatalogFencedEpoch:  1,
		ViewMetadataIngressReady:        true,
	}
	rsm.state.ViewMetadataAdmissionCNTargets = map[string]uint64{"cn-1": 1}
	rsm.state.ViewMetadataAdmissionCNTargetTicks = map[string]uint64{"cn-1": 1}

	cfg := Config{TickPerSecond: 1, CNStoreTimeout: 10 * time.Second}
	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfig(cfg),
	})
	require.NoError(t, err)
	require.Zero(t, result.Value)
	require.True(t, rsm.state.ViewMetadataAdmissionPreparing)

	rsm.state.Tick = 12
	result, err = rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd:   GetEnableViewMetadataAdmissionCmdForConfig(cfg),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), result.Value)
	require.True(t, rsm.state.ViewMetadataAdmissionEnabled)
}

func TestLifecycleUnawareJoinAdvancesEpochBeforeAdmission(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 7
	rsm.state.ViewMetadataCatalogFencedEpoch = 7
	rsm.state.CNState.Stores["active-cn"] = pb.CNStoreInfo{
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 1,
		ViewMetadataObservedEpoch:       7,
		ViewMetadataAdmissionReady:      true,
		ViewMetadataIngressReady:        true,
	}
	rsm.state.ProxyState.Stores["active-proxy"] = pb.ProxyStore{
		UUID:                            "active-proxy",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 2,
		ViewMetadataObservedEpoch:       7,
		ViewMetadataAdmissionReady:      true,
	}

	batch := updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "joining-cn",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 3,
		ViewMetadataObservedEpoch:       7,
		ViewMetadataRefreshSupported:    false,
	})
	require.Equal(t, uint64(8), rsm.state.ViewMetadataAdmissionEpoch)
	require.True(t, rsm.state.ViewMetadataRevalidationRequired)
	require.False(t, batch.ViewMetadataAdmission.Ready)
	require.Equal(t, uint64(1), rsm.state.ViewMetadataAdmissionCNTargets["active-cn"])
	require.Equal(t, uint64(2), rsm.state.ViewMetadataAdmissionProxyTargets["active-proxy"])

	batch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "joining-cn",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 3,
		ViewMetadataObservedEpoch:       8,
		ViewMetadataCatalogFencedEpoch:  8,
	})
	require.False(t, batch.ViewMetadataAdmission.Admitted,
		"a joining CN must wait until all captured old-epoch targets have drained")

	updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "active-cn",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 1,
		ViewMetadataObservedEpoch:       8,
		ViewMetadataCatalogFencedEpoch:  8,
		ViewMetadataIngressReady:        true,
	})
	updateViewMetadataProxy(t, rsm, pb.ProxyHeartbeat{
		UUID:                            "active-proxy",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 2,
		ViewMetadataObservedEpoch:       8,
	})
	batch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "joining-cn",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 3,
		ViewMetadataObservedEpoch:       8,
	})
	require.True(t, batch.ViewMetadataAdmission.Admitted)
	require.False(t, batch.ViewMetadataAdmission.Ready)
	batch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "joining-cn",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 3,
		ViewMetadataObservedEpoch:       8,
		ViewMetadataIngressReady:        true,
	})
	require.True(t, batch.ViewMetadataAdmission.Ready)
	require.False(t, rsm.state.ViewMetadataAdmissionPending)
}

func TestViewMetadataAdmissionNewEpochRecoversLegacyTargetTicks(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 4
	rsm.state.ViewMetadataAdmissionCNTargets = map[string]uint64{"cn-1": 7}
	rsm.state.ViewMetadataAdmissionProxyTargets = map[string]uint64{"proxy-1": 8}
	rsm.state.CNState.Stores["cn-1"] = pb.CNStoreInfo{
		Tick:                            41,
		ViewMetadataAdmissionGeneration: 7,
	}
	rsm.state.ProxyState.Stores["proxy-1"] = pb.ProxyStore{
		UUID:                            "proxy-1",
		Tick:                            42,
		ViewMetadataAdmissionGeneration: 8,
	}

	rsm.startViewMetadataRequiredEpoch()
	require.Equal(t, uint64(41), rsm.state.ViewMetadataAdmissionCNTargetTicks["cn-1"])
	require.Equal(t, uint64(42), rsm.state.ViewMetadataAdmissionProxyTargetTicks["proxy-1"])
}

func TestLifecycleCapableJoinKeepsCurrentEpoch(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 7
	rsm.state.ViewMetadataCatalogFencedEpoch = 7

	batch := updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "joining-cn",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 3,
		ViewMetadataObservedEpoch:       7,
		ViewMetadataRefreshSupported:    true,
	})
	require.Equal(t, uint64(7), rsm.state.ViewMetadataAdmissionEpoch)
	require.False(t, rsm.state.ViewMetadataRevalidationRequired)
	require.True(t, batch.ViewMetadataAdmission.Admitted)
	require.False(t, batch.ViewMetadataAdmission.Ready)
	batch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "joining-cn",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 3,
		ViewMetadataObservedEpoch:       7,
		ViewMetadataRefreshSupported:    true,
		ViewMetadataIngressReady:        true,
	})
	require.True(t, batch.ViewMetadataAdmission.Ready)
	require.False(t, rsm.state.ViewMetadataAdmissionPending)
}

func TestCNAdmissionDoesNotPublishBeforeIngressIsPrepared(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 3
	rsm.state.ViewMetadataCatalogFencedEpoch = 3

	batch := updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "starting-cn",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 9,
		ViewMetadataObservedEpoch:       3,
		ViewMetadataRefreshSupported:    true,
	})
	require.True(t, batch.ViewMetadataAdmission.Admitted,
		"admission must let the CN finish starting its listeners")
	require.False(t, batch.ViewMetadataAdmission.Ready,
		"a CN paused after admission must not be routable")
	require.False(t, rsm.state.CNState.Stores["starting-cn"].ViewMetadataAdmissionReady)
	require.False(t, rsm.state.ViewMetadataAdmissionPending)

	batch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID: "starting-cn", ViewMetadataAdmissionSupported: true,
		ViewMetadataAdmissionGeneration: 9, ViewMetadataObservedEpoch: 3,
		ViewMetadataRefreshSupported: true,
	})
	require.True(t, batch.ViewMetadataAdmission.Admitted)
	require.False(t, batch.ViewMetadataAdmission.Ready)
	require.False(t, rsm.state.ViewMetadataAdmissionPending)

	batch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "starting-cn",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 9,
		ViewMetadataObservedEpoch:       3,
		ViewMetadataRefreshSupported:    true,
		ViewMetadataIngressReady:        true,
	})
	require.True(t, batch.ViewMetadataAdmission.Ready)
	require.True(t, rsm.state.CNState.Stores["starting-cn"].ViewMetadataAdmissionReady)
	batch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID: "starting-cn", ViewMetadataAdmissionSupported: true,
		ViewMetadataAdmissionGeneration: 9, ViewMetadataObservedEpoch: 3,
		ViewMetadataRefreshSupported: true,
	})
	require.True(t, batch.ViewMetadataAdmission.Admitted)
	require.False(t, batch.ViewMetadataAdmission.Ready)
	require.False(t, rsm.state.ViewMetadataAdmissionPending)
}

func TestViewMetadataAdmissionRejectsStaleCatalogFence(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 5
	rsm.state.ViewMetadataRevalidationRequired = true

	batch := updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 3,
		ViewMetadataObservedEpoch:       4,
		ViewMetadataCatalogFencedEpoch:  4,
	})
	require.Zero(t, rsm.state.ViewMetadataCatalogFencedEpoch)
	require.False(t, batch.ViewMetadataAdmission.Ready)

	batch = updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
		UUID:                            "cn-1",
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 3,
		ViewMetadataObservedEpoch:       5,
		ViewMetadataCatalogFencedEpoch:  5,
		ViewMetadataIngressReady:        true,
	})
	require.Equal(t, uint64(5), rsm.state.ViewMetadataCatalogFencedEpoch)
	require.True(t, batch.ViewMetadataAdmission.Ready)
}

func TestClusterDetailsKeepsRegisteredPendingButHidesLegacyIngress(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 1
	rsm.state.CNState.Stores["legacy"] = pb.CNStoreInfo{}
	rsm.state.CNState.Stores["pending"] = pb.CNStoreInfo{
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 2,
	}
	rsm.state.CNState.Stores["ready"] = pb.CNStoreInfo{
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 3,
		ViewMetadataObservedEpoch:       1,
		ViewMetadataAdmissionReady:      true,
		ViewMetadataIngressReady:        true,
	}

	details := rsm.handleClusterDetailsQuery(Config{})
	require.Len(t, details.CNStores, 2)
	byID := make(map[string]pb.CNStore, len(details.CNStores))
	for _, store := range details.CNStores {
		byID[store.UUID] = store
	}
	require.Contains(t, byID, "pending")
	require.False(t, byID["pending"].ViewMetadataAdmissionReady)
	require.Contains(t, byID, "ready")
	require.NotContains(t, byID, "legacy")

}

func TestViewMetadataAdmissionSnapshotRoundTripAndOldSnapshotFailClosed(t *testing.T) {
	source := NewStateMachine(0, 1).(*stateMachine)
	source.state.ViewMetadataAdmissionEnabled = true
	source.state.ViewMetadataAdmissionEpoch = 9
	source.state.ViewMetadataRevalidationRequired = true
	source.state.ViewMetadataCatalogFencedEpoch = 9
	source.state.ViewMetadataAdmissionPending = true
	source.state.PersistedExpressionRequiredProtocolVersion = 72
	source.state.ViewMetadataAdmissionCNTargets = map[string]uint64{"cn-1": 7}
	source.state.ViewMetadataAdmissionProxyTargets = map[string]uint64{"proxy-1": 8}
	source.state.ViewMetadataAdmissionCNTargetTicks = map[string]uint64{"cn-1": 70}
	source.state.ViewMetadataAdmissionProxyTargetTicks = map[string]uint64{"proxy-1": 80}

	buf := bytes.NewBuffer(nil)
	require.NoError(t, source.SaveSnapshot(buf, nil, nil))
	snapshotBytes := append([]byte(nil), buf.Bytes()...)
	var legacyDecoder pb.HAKeeperRSMState
	require.Error(t, legacyDecoder.Unmarshal(snapshotBytes))
	recovered := NewStateMachine(0, 2).(*stateMachine)
	require.NoError(t, recovered.RecoverFromSnapshot(bytes.NewReader(snapshotBytes), nil, nil))
	require.True(t, recovered.state.ViewMetadataAdmissionEnabled)
	require.Equal(t, uint64(9), recovered.state.ViewMetadataAdmissionEpoch)
	require.True(t, recovered.state.ViewMetadataRevalidationRequired)
	require.True(t, recovered.state.ViewMetadataAdmissionPending)
	require.Equal(t, uint64(72), recovered.state.PersistedExpressionRequiredProtocolVersion)
	require.Equal(t, map[string]uint64{"cn-1": 7},
		recovered.state.ViewMetadataAdmissionCNTargets)
	require.Equal(t, map[string]uint64{"proxy-1": 8},
		recovered.state.ViewMetadataAdmissionProxyTargets)
	require.Equal(t, map[string]uint64{"cn-1": 70},
		recovered.state.ViewMetadataAdmissionCNTargetTicks)
	require.Equal(t, map[string]uint64{"proxy-1": 80},
		recovered.state.ViewMetadataAdmissionProxyTargetTicks)
	legacy := pb.NewRSMState()
	legacyBytes, err := legacy.Marshal()
	require.NoError(t, err)
	var rawDecoder pb.HAKeeperRSMState
	require.NoError(t, rawDecoder.Unmarshal(legacyBytes))
	recovered.state.ViewMetadataAdmissionEnabled = true
	recovered.state.ViewMetadataAdmissionEpoch = 99
	recovered.state.ViewMetadataAdmissionPending = true
	require.NoError(t, recovered.RecoverFromSnapshot(bytes.NewReader(legacyBytes), nil, nil))
	require.False(t, recovered.state.ViewMetadataAdmissionEnabled)
	require.Zero(t, recovered.state.ViewMetadataAdmissionEpoch)
	require.False(t, recovered.state.ViewMetadataAdmissionPending)
	// Snapshot recovery is authoritative. An old raw snapshot has no floor and
	// therefore recovers to zero even when the destination object was reused;
	// the floor is replayed by the independent activation entry.
	require.Zero(t, recovered.state.PersistedExpressionRequiredProtocolVersion)
	fresh := NewStateMachine(0, 3).(*stateMachine)
	require.NoError(t, fresh.RecoverFromSnapshot(bytes.NewReader(legacyBytes), nil, nil))
	require.Equal(t, fresh.state.PersistedExpressionRequiredProtocolVersion,
		recovered.state.PersistedExpressionRequiredProtocolVersion)
}

func TestHAKeeperSnapshotEnvelopeRejectsInvalidPayloadWithoutMutation(t *testing.T) {
	source := NewStateMachine(0, 1).(*stateMachine)
	source.state.PersistedExpressionRequiredProtocolVersion = uint64(defines.MORPCLatestVersion)
	buf := bytes.NewBuffer(nil)
	require.NoError(t, source.SaveSnapshot(buf, nil, nil))
	snapshotBytes := append([]byte(nil), buf.Bytes()...)

	for _, input := range [][]byte{
		snapshotBytes[:len(hakeeperSnapshotMagic)],
		append(append([]byte(nil), hakeeperSnapshotMagic...), 0x00),
	} {
		destination := NewStateMachine(0, 2).(*stateMachine)
		destination.state.Index = 123
		destination.state.PersistedExpressionRequiredProtocolVersion = 99
		err := destination.RecoverFromSnapshot(bytes.NewReader(input), nil, nil)
		require.Error(t, err)
		require.Equal(t, uint64(123), destination.state.Index)
		require.Equal(t, uint64(99), destination.state.PersistedExpressionRequiredProtocolVersion)
	}
}

func TestViewMetadataAdmissionFencesLateHAKeeperMember(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionEnabled = true
	command := pb.ScheduleCommand{
		UUID:        "joining-log",
		ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{
			ChangeType: pb.AddReplica,
			Replica: pb.Replica{
				UUID:    "joining-log",
				ShardID: DefaultHAKeeperShardID,
			},
		},
	}
	_, err := rsm.Update(sm.Entry{
		Index: 10,
		Cmd:   GetUpdateCommandsCmd(1, []pb.ScheduleCommand{command}),
	})
	require.NoError(t, err)

	heartbeat := func(admissionSupported bool) pb.CommandBatch {
		t.Helper()
		data, marshalErr := (&pb.LogStoreHeartbeat{
			UUID:                           "joining-log",
			CommandDeliverySupported:       true,
			ViewMetadataAdmissionSupported: admissionSupported,
		}).Marshal()
		require.NoError(t, marshalErr)
		result, updateErr := rsm.Update(sm.Entry{
			Index: rsm.state.Index + 1,
			Cmd:   GetLogStoreHeartbeatCmd(data),
		})
		require.NoError(t, updateErr)
		var batch pb.CommandBatch
		require.NoError(t, batch.Unmarshal(result.Data))
		return batch
	}
	require.Empty(t, heartbeat(false).Commands)
	require.Equal(t, []pb.ScheduleCommand{command}, heartbeat(true).Commands)
}

func TestViewMetadataAdmissionReconciliationExpiresAbandonedGeneration(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.Tick = 20
	rsm.state.ViewMetadataAdmissionEnabled = true
	rsm.state.ViewMetadataAdmissionEpoch = 4
	rsm.state.ViewMetadataRevalidationRequired = true
	rsm.state.ViewMetadataCatalogFencedEpoch = 4
	rsm.state.ViewMetadataAdmissionPending = true
	rsm.state.CNState.Stores["abandoned-cn"] = pb.CNStoreInfo{
		Tick:                            1,
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 9,
	}
	rsm.state.ProxyState.Stores["abandoned-proxy"] = pb.ProxyStore{
		UUID:                            "abandoned-proxy",
		Tick:                            1,
		ViewMetadataAdmissionSupported:  true,
		ViewMetadataAdmissionGeneration: 10,
	}
	rsm.state.ViewMetadataAdmissionCNTargets = map[string]uint64{"abandoned-cn": 9}
	rsm.state.ViewMetadataAdmissionProxyTargets = map[string]uint64{"abandoned-proxy": 10}
	rsm.state.ViewMetadataAdmissionCNTargetTicks = map[string]uint64{"abandoned-cn": 1}
	rsm.state.ViewMetadataAdmissionProxyTargetTicks = map[string]uint64{"abandoned-proxy": 1}

	result, err := rsm.Update(sm.Entry{
		Index: rsm.state.Index + 1,
		Cmd: GetEnableViewMetadataAdmissionCmdForConfig(Config{
			TickPerSecond:     1,
			CNStoreTimeout:    10 * time.Second,
			ProxyStoreTimeout: 10 * time.Second,
		}),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), result.Value)
	require.False(t, rsm.state.ViewMetadataAdmissionPending)
	require.False(t,
		rsm.state.CNState.Stores["abandoned-cn"].ViewMetadataAdmissionReady)
	require.False(t,
		rsm.state.ProxyState.Stores["abandoned-proxy"].ViewMetadataAdmissionReady)
	require.Empty(t, rsm.state.ViewMetadataAdmissionCNTargets)
	require.Empty(t, rsm.state.ViewMetadataAdmissionProxyTargets)
	require.Empty(t, rsm.state.ViewMetadataAdmissionCNTargetTicks)
	require.Empty(t, rsm.state.ViewMetadataAdmissionProxyTargetTicks)
}

func TestViewMetadataAdmissionDeletionPrunesHistoricalMembership(t *testing.T) {
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.ViewMetadataAdmissionPreparing = true
	rsm.state.ViewMetadataAdmissionEpoch = 3
	rsm.state.ViewMetadataAdmissionCNReady = make(map[string]bool)
	rsm.state.ViewMetadataAdmissionProxyReady = make(map[string]bool)
	rsm.state.ViewMetadataAdmissionCNTargets = make(map[string]uint64)
	rsm.state.ViewMetadataAdmissionProxyTargets = make(map[string]uint64)
	rsm.state.ViewMetadataAdmissionCNTargetTicks = make(map[string]uint64)
	rsm.state.ViewMetadataAdmissionProxyTargetTicks = make(map[string]uint64)

	for i := range 64 {
		cnID := fmt.Sprintf("cn-%d", i)
		proxyID := fmt.Sprintf("proxy-%d", i)
		generation := uint64(i + 1)
		updateViewMetadataCN(t, rsm, pb.CNStoreHeartbeat{
			UUID:                            cnID,
			ViewMetadataAdmissionSupported:  true,
			ViewMetadataAdmissionGeneration: generation,
			ViewMetadataObservedEpoch:       3,
		})
		updateViewMetadataProxy(t, rsm, pb.ProxyHeartbeat{
			UUID:                            proxyID,
			ViewMetadataAdmissionSupported:  true,
			ViewMetadataAdmissionGeneration: generation,
			ViewMetadataObservedEpoch:       3,
		})
		rsm.state.ViewMetadataAdmissionCNTargets[cnID] = generation
		rsm.state.ViewMetadataAdmissionProxyTargets[proxyID] = generation
		rsm.state.ViewMetadataAdmissionCNTargetTicks[cnID] = generation
		rsm.state.ViewMetadataAdmissionProxyTargetTicks[proxyID] = generation

		rsm.handleDeleteCNCmd(cnID)
		rsm.handleDeleteProxyCmd(proxyID)
		require.Empty(t, rsm.state.CNState.Stores)
		require.Empty(t, rsm.state.ProxyState.Stores)
		require.Empty(t, rsm.state.ViewMetadataAdmissionCNReady)
		require.Empty(t, rsm.state.ViewMetadataAdmissionProxyReady)
		require.Empty(t, rsm.state.ViewMetadataAdmissionCNTargets)
		require.Empty(t, rsm.state.ViewMetadataAdmissionProxyTargets)
		require.Empty(t, rsm.state.ViewMetadataAdmissionCNTargetTicks)
		require.Empty(t, rsm.state.ViewMetadataAdmissionProxyTargetTicks)
	}

	buf := bytes.NewBuffer(nil)
	require.NoError(t, rsm.SaveSnapshot(buf, nil, nil))
	recovered := NewStateMachine(0, 2).(*stateMachine)
	require.NoError(t, recovered.RecoverFromSnapshot(buf, nil, nil))
	require.Empty(t, recovered.state.ViewMetadataAdmissionCNReady)
	require.Empty(t, recovered.state.ViewMetadataAdmissionProxyReady)
	require.Empty(t, recovered.state.ViewMetadataAdmissionCNTargets)
	require.Empty(t, recovered.state.ViewMetadataAdmissionProxyTargets)
	require.Empty(t, recovered.state.ViewMetadataAdmissionCNTargetTicks)
	require.Empty(t, recovered.state.ViewMetadataAdmissionProxyTargetTicks)
}

// A proxy that was replaced must be known to be gone before the next one routes.
// It is, at once, if it withdrew.
func TestProxyAdmissionAfterWithdrawal(t *testing.T) {
	for _, withdraw := range []bool{false, true} {
		t.Run(fmt.Sprintf("withdraw=%v", withdraw), func(t *testing.T) {
			rsm := NewStateMachine(0, 1).(*stateMachine)
			rsm.state.ViewMetadataAdmissionEnabled = true
			rsm.state.ViewMetadataAdmissionEpoch = 1
			rsm.state.ViewMetadataCatalogFencedEpoch = 1
			heartbeat := func(generation, epoch uint64, supported bool) *pb.ViewMetadataAdmission {
				return updateViewMetadataProxy(t, rsm, pb.ProxyHeartbeat{
					UUID:                            "proxy-1",
					ViewMetadataAdmissionSupported:  supported,
					ViewMetadataAdmissionGeneration: generation,
					ViewMetadataObservedEpoch:       epoch,
				}).ViewMetadataAdmission
			}
			require.True(t, heartbeat(20, 1, true).Ready)
			if withdraw {
				require.Nil(t, heartbeat(20, 1, false))
				require.False(t, rsm.state.ProxyState.Stores["proxy-1"].ViewMetadataAdmissionReady)
				require.Empty(t, rsm.handleClusterDetailsQuery(Config{}).ProxyStores)
			}
			require.False(t, heartbeat(21, 0, true).Ready)
			require.Equal(t, withdraw, heartbeat(21, 1, true).Ready)
			// A late withdrawal does not affect the new proxy.
			heartbeat(20, 1, false)
			require.Equal(t, withdraw, heartbeat(21, 1, true).Ready)
		})
	}
}
