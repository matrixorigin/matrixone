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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/checkers/util"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/operator"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	logutil.SetupMOLogger(&logutil.LogConfig{
		Level:  "info",
		Format: "console",
	})

	runtime.SetupServiceBasedRuntime("", runtime.NewRuntime(metadata.ServiceType_LOG, "test", logutil.GetGlobalLogger()))
	m.Run()
}

var expiredTick = uint64(hakeeper.DefaultLogStoreTimeout / time.Second * hakeeper.DefaultTickPerSecond)

func threeReplicaCluster() pb.ClusterInfo {
	return pb.ClusterInfo{LogShards: []metadata.LogShardRecord{{ShardID: 1, NumberOfReplicas: 3}}}
}

// Build a fresh membership for each heartbeat. Store reports can disagree
// with the authoritative shard and must not alias its maps.
func reportedShard(nonVoting int) pb.LogShardInfo {
	shard := pb.LogShardInfo{ShardID: 1, Epoch: 1, Replicas: map[uint64]string{1: "a", 2: "b", 3: "c"}}
	if nonVoting > 0 {
		shard.NonVotingReplicas = make(map[uint64]string, nonVoting)
		for i, store := range []string{"d", "e", "f", "g"}[:nonVoting] {
			shard.NonVotingReplicas[uint64(i+4)] = store
		}
	}
	return shard
}

func electedShard(id uint64, nonVoting int) pb.LogShardInfo {
	shard := reportedShard(nonVoting)
	shard.ShardID = id
	shard.Term = 1
	shard.LeaderID = 1
	return shard
}

func report(tick, replicaID uint64, shard pb.LogShardInfo) pb.LogStoreInfo {
	return pb.LogStoreInfo{Tick: tick, Replicas: []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: replicaID}}}
}

func TestCheck(t *testing.T) {
	cases := []struct {
		desc                string
		cluster             pb.ClusterInfo
		logState            pb.LogState
		users               pb.TaskTableUser
		removing            map[uint64][]uint64
		adding              map[uint64][]uint64
		currentTick         uint64
		nonVotingReplicaNum uint64
		idStartFrom         uint64
		expected            []*operator.Operator
		standbyEnabled      bool
	}{
		// for normal replicas
		{
			desc:    "normal case",
			cluster: threeReplicaCluster(),
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: electedShard(1, 0)},
				Stores: map[string]pb.LogStoreInfo{
					"a": report(0, 1, electedShard(1, 0)),
					"b": report(0, 2, electedShard(1, 0)),
					"c": report(0, 3, electedShard(1, 0)),
				},
			},
			removing:    nil,
			adding:      nil,
			currentTick: 0,
			expected:    nil,
		},
		{
			desc:    "store \"a\" expired",
			cluster: threeReplicaCluster(),
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: electedShard(1, 0)},
				Stores: map[string]pb.LogStoreInfo{
					"a": report(0, 1, electedShard(1, 0)),
					"b": report(expiredTick+1, 2, electedShard(1, 0)),
					"c": report(expiredTick+1, 3, electedShard(1, 0)),
					"d": {
						Tick: expiredTick + 1,
					},
				},
			},
			removing:    nil,
			adding:      nil,
			currentTick: expiredTick + 1,
			expected: []*operator.Operator{
				operator.NewOperator("", 1, 1,
					operator.RemoveLogService{
						Target: "b",
						Replica: operator.Replica{
							UUID:      "a",
							ShardID:   1,
							ReplicaID: 1,
							Epoch:     1},
					}),
			},
		},
		{
			desc:    "shard 1 has only 2 replicas, which expected as 3",
			cluster: threeReplicaCluster(),
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: {
					ShardID:  1,
					Replicas: map[uint64]string{1: "a", 2: "b"},
					Epoch:    1,
					LeaderID: 1,
					Term:     1,
				}},
				Stores: map[string]pb.LogStoreInfo{"a": report(0, 1, electedShard(1, 0)),
					"b": report(0, 2, electedShard(1, 0)),
					"c": {Tick: 0, Replicas: []pb.LogReplicaInfo{}},
				},
			},
			idStartFrom: 3,
			removing:    nil,
			adding:      nil,
			currentTick: 0,
			expected: []*operator.Operator{operator.NewOperator("adding 1:4(at epoch 1) to c", 1,
				1, operator.AddLogService{
					Target: "a",
					Replica: operator.Replica{
						UUID:      "c",
						ShardID:   1,
						ReplicaID: 4,
						Epoch:     1,
					},
				})},
		},
		{
			desc:    "replica 3 on store c is not started",
			cluster: threeReplicaCluster(),
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: electedShard(1, 0)},
				Stores: map[string]pb.LogStoreInfo{"a": report(0, 1, electedShard(1, 0)),
					"b": report(0, 2, electedShard(1, 0)),
					"c": {
						Tick:     0,
						Replicas: []pb.LogReplicaInfo{}},
				},
			},
			removing:    nil,
			adding:      nil,
			currentTick: 0,
			expected: []*operator.Operator{operator.NewOperator("", 1,
				1, operator.StartLogService{
					Replica: operator.Replica{
						UUID:      "c",
						ShardID:   1,
						ReplicaID: 3},
				})},
		},
		{
			desc:    "store \"a\" expired and is processing",
			cluster: threeReplicaCluster(),
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: electedShard(1, 0)},
				Stores: map[string]pb.LogStoreInfo{"a": report(0, 1, electedShard(1, 0)),
					"b": report(expiredTick+1, 2, electedShard(1, 0)),
					"c": report(expiredTick+1, 3, electedShard(1, 0)),
				},
			},
			removing:    map[uint64][]uint64{1: {1}},
			adding:      nil,
			currentTick: expiredTick + 1,
			expected:    []*operator.Operator{},
		},
		{
			desc: "no more stores but need to create task service",
			cluster: pb.ClusterInfo{
				TNShards: []metadata.TNShardRecord{{
					ShardID:    1,
					LogShardID: 1,
				}},
				LogShards: []metadata.LogShardRecord{{
					ShardID:          1,
					NumberOfReplicas: 3,
				}},
			},
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: electedShard(1, 0)},
				Stores: map[string]pb.LogStoreInfo{
					"a": {
						Tick: 0,
						Replicas: []pb.LogReplicaInfo{{
							LogShardInfo: electedShard(1, 0),
							ReplicaID:    1,
						}},
						TaskServiceCreated: true,
					},
					"b": {
						Tick: expiredTick + 1,
						Replicas: []pb.LogReplicaInfo{{
							LogShardInfo: electedShard(1, 0),
						}},
						TaskServiceCreated: true,
					},
					"c": {
						Tick: expiredTick + 1,
						Replicas: []pb.LogReplicaInfo{{
							LogShardInfo: electedShard(1, 0),
						}},
						TaskServiceCreated: false,
					},
				},
			},
			users:       pb.TaskTableUser{Username: "abc"},
			removing:    nil,
			adding:      nil,
			currentTick: 0,
			expected: []*operator.Operator{operator.NewOperator("", 1,
				1, operator.CreateTaskService{
					StoreID:  "c",
					TaskUser: pb.TaskTableUser{Username: "abc"},
				})},
		},
		{
			desc: "bootstrapping for the shard that has no replicas",
			cluster: pb.ClusterInfo{
				TNShards: []metadata.TNShardRecord{{
					ShardID:    1,
					LogShardID: 1,
				}},
				LogShards: []metadata.LogShardRecord{{
					ShardID:          1,
					NumberOfReplicas: 3,
				}},
			},
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: {
					ShardID:  1,
					Replicas: map[uint64]string{},
				}},
				Stores: map[string]pb.LogStoreInfo{
					"a": {
						Tick:               expiredTick + 1,
						Replicas:           []pb.LogReplicaInfo{},
						TaskServiceCreated: true,
					},
					"b": {
						Tick:               expiredTick + 1,
						Replicas:           []pb.LogReplicaInfo{},
						TaskServiceCreated: true,
					},
					"c": {
						Tick:               expiredTick + 1,
						Replicas:           []pb.LogReplicaInfo{},
						TaskServiceCreated: true,
					},
				},
			},
			removing:    nil,
			adding:      nil,
			currentTick: 0,
			expected: []*operator.Operator{
				operator.NewOperator("", 1,
					1, operator.BootstrapShard{
						UUID:      "a",
						ShardID:   1,
						ReplicaID: 1,
						InitialMembers: map[uint64]string{
							1: "a",
							2: "b",
							3: "c",
						},
						Join: false,
					},
				),
				operator.NewOperator("", 1,
					1, operator.BootstrapShard{
						UUID:      "b",
						ShardID:   1,
						ReplicaID: 2,
						InitialMembers: map[uint64]string{
							1: "a",
							2: "b",
							3: "c",
						},
						Join: false,
					},
				),
				operator.NewOperator("", 1,
					1, operator.BootstrapShard{
						UUID:      "c",
						ShardID:   1,
						ReplicaID: 3,
						InitialMembers: map[uint64]string{
							1: "a",
							2: "b",
							3: "c",
						},
						Join: false,
					},
				),
			},
		},
		{
			desc:           "add new shard",
			standbyEnabled: true,
			cluster: pb.ClusterInfo{
				TNShards: []metadata.TNShardRecord{{
					ShardID:    2,
					LogShardID: 1,
				}},
				LogShards: []metadata.LogShardRecord{
					{
						ShardID:          0,
						NumberOfReplicas: 3,
					},
					{
						ShardID:          1,
						NumberOfReplicas: 3,
					},
				},
			},
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{
					0: electedShard(0, 0),
					1: electedShard(1, 0),
				},
				Stores: map[string]pb.LogStoreInfo{
					"a": {
						Tick: expiredTick + 2,
						Replicas: []pb.LogReplicaInfo{
							{
								LogShardInfo: electedShard(0, 0),
								ReplicaID:    1,
							},
							{
								LogShardInfo: electedShard(1, 0),
								ReplicaID:    1,
							},
						},
						TaskServiceCreated: true,
					},
					"b": {
						Tick: expiredTick + 1,
						Replicas: []pb.LogReplicaInfo{
							{
								LogShardInfo: electedShard(0, 0),
								ReplicaID:    2,
							},
							{
								LogShardInfo: electedShard(1, 0),
								ReplicaID:    2,
							},
						},
						TaskServiceCreated: true,
					},
					"c": {
						Tick: expiredTick + 1,
						Replicas: []pb.LogReplicaInfo{
							{
								LogShardInfo: electedShard(0, 0),
								ReplicaID:    3,
							},
							{
								LogShardInfo: electedShard(1, 0),
								ReplicaID:    3,
							},
						},
						TaskServiceCreated: true,
					},
				},
			},
			removing:    nil,
			adding:      nil,
			currentTick: 0,
			expected: []*operator.Operator{
				operator.NewOperator("", 1,
					1, operator.AddLogShard{
						UUID:    "a",
						ShardID: 2,
					},
				),
			},
		},
		// for non-voting replicas
		{
			desc:                "shard 1 has no non-voting replicas, which expected as 1",
			cluster:             threeReplicaCluster(),
			nonVotingReplicaNum: 1,
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: electedShard(1, 0)},
				Stores: map[string]pb.LogStoreInfo{
					"a": report(0, 1, electedShard(1, 0)),
					"b": report(0, 2, electedShard(1, 0)),
					"c": report(0, 3, electedShard(1, 0)),
					"d": {
						Tick:     0,
						Replicas: []pb.LogReplicaInfo{},
					},
				},
			},
			idStartFrom: 3,
			removing:    nil,
			adding:      nil,
			currentTick: 0,
			expected: []*operator.Operator{operator.NewOperator("adding 1:4(at epoch 1) to c", 1,
				1, operator.AddNonVotingLogService{
					Target: "a",
					Replica: operator.Replica{
						UUID:      "d",
						ShardID:   1,
						ReplicaID: 4,
						Epoch:     1,
					},
				}),
			},
		},
		{
			desc:                "shard 1 has only 2 non-voting replicas, which expected as 3",
			cluster:             threeReplicaCluster(),
			nonVotingReplicaNum: 3,
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: electedShard(1, 2)},
				Stores: map[string]pb.LogStoreInfo{
					"a": report(0, 1, electedShard(1, 2)),
					"b": report(0, 2, electedShard(1, 2)),
					"c": report(0, 3, electedShard(1, 2)),
					"d": report(0, 4, electedShard(1, 2)),
					"e": report(0, 5, electedShard(1, 2)),
					"f": {
						Tick:     0,
						Replicas: []pb.LogReplicaInfo{},
					},
				},
			},
			idStartFrom: 5,
			removing:    nil,
			adding:      nil,
			currentTick: 0,
			expected: []*operator.Operator{operator.NewOperator("adding 1:4(at epoch 1) to c", 1,
				1, operator.AddNonVotingLogService{
					Target: "a",
					Replica: operator.Replica{
						UUID:      "f",
						ShardID:   1,
						ReplicaID: 6,
						Epoch:     1,
					},
				}),
			},
		},
		{
			desc:                "store d expired",
			cluster:             threeReplicaCluster(),
			nonVotingReplicaNum: 3,
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: electedShard(1, 3)},
				Stores: map[string]pb.LogStoreInfo{
					"a": report(expiredTick+1, 1, electedShard(1, 3)),
					"b": report(expiredTick+1, 2, electedShard(1, 3)),
					"c": report(expiredTick+1, 3, electedShard(1, 3)),
					"d": report(0, 4, electedShard(1, 3)),
					"e": report(expiredTick+1, 5, electedShard(1, 3)),
					"f": report(expiredTick+1, 6, electedShard(1, 3)),
				},
			},
			removing:    nil,
			adding:      nil,
			currentTick: expiredTick + 1,
			expected: []*operator.Operator{
				operator.NewOperator("", 1, 1,
					operator.RemoveNonVotingLogService{
						Target: "a",
						Replica: operator.Replica{
							UUID:      "d",
							ShardID:   1,
							ReplicaID: 4,
							Epoch:     1,
						},
					}),
			},
		},
		{
			desc:                "replica 6 on store f is not started",
			cluster:             threeReplicaCluster(),
			nonVotingReplicaNum: 3,
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: electedShard(1, 3)},
				Stores: map[string]pb.LogStoreInfo{
					"a": report(0, 1, electedShard(1, 3)),
					"b": report(0, 2, electedShard(1, 3)),
					"c": report(0, 3, electedShard(1, 3)),
					"d": report(0, 3, electedShard(1, 3)),
					"e": report(0, 3, electedShard(1, 3)),
					"f": {
						Tick:     0,
						Replicas: []pb.LogReplicaInfo{},
					},
				},
			},
			removing:    nil,
			adding:      nil,
			currentTick: 0,
			expected: []*operator.Operator{operator.NewOperator("", 1,
				1, operator.StartNonVotingLogService{
					Replica: operator.Replica{
						UUID:      "f",
						ShardID:   1,
						ReplicaID: 6},
				}),
			},
		},
		{
			desc:                "store f expired and is processing",
			cluster:             threeReplicaCluster(),
			nonVotingReplicaNum: 3,
			logState: pb.LogState{
				Shards: map[uint64]pb.LogShardInfo{1: electedShard(1, 3)},
				Stores: map[string]pb.LogStoreInfo{
					"a": report(expiredTick+1, 1, electedShard(1, 3)),
					"b": report(expiredTick+1, 2, electedShard(1, 3)),
					"c": report(expiredTick+1, 3, electedShard(1, 3)),
					"d": report(expiredTick+1, 4, electedShard(1, 3)),
					"e": report(expiredTick+1, 5, electedShard(1, 3)),
					"f": report(0, 6, electedShard(1, 3)),
				},
			},
			removing:    map[uint64][]uint64{1: {6}},
			adding:      nil,
			currentTick: expiredTick + 1,
			expected:    []*operator.Operator{},
		},
	}

	for _, c := range cases {
		t.Run(c.desc, func(t *testing.T) {
			alloc := util.NewTestIDAllocator(c.idStartFrom)
			cfg := hakeeper.Config{}
			cfg.Fill()
			executing := operator.ExecutingReplicas{
				Adding:   c.adding,
				Removing: c.removing,
			}
			lc := NewLogServiceChecker(
				hakeeper.NewCheckerCommonFields(
					"",
					cfg,
					alloc,
					c.cluster,
					c.users,
					c.currentTick,
				),
				c.logState,
				pb.TNState{},
				executing,
				executing,
				c.nonVotingReplicaNum,
				pb.Locality{},
				c.standbyEnabled,
			)
			operators := lc.Check()

			require.Len(t, operators, len(c.expected))
			for j, op := range operators {
				require.Len(t, op.OpSteps(), len(c.expected[j].OpSteps()))
				for k, step := range op.OpSteps() {
					assert.Equal(t, c.expected[j].OpSteps()[k], step)
				}
			}
		})
	}
}

// An initial member whose store never registers has no heartbeat to expire.
// It must still be replaced after the store timeout, like a store that stopped.
func TestCheckerReplacesNeverRegisteredMember(t *testing.T) {
	cfg := hakeeper.Config{}
	cfg.Fill()
	timeout := uint64(cfg.LogStoreTimeout/time.Second) * uint64(cfg.TickPerSecond)
	shard := pb.LogShardInfo{ShardID: 0, Epoch: 3, Replicas: map[uint64]string{1: "a", 2: "b", 3: "c"}}
	cluster := pb.ClusterInfo{LogShards: []metadata.LogShardRecord{{ShardID: 0, NumberOfReplicas: 3}}}
	check := func(tick uint64, shard pb.LogShardInfo) []*operator.Operator {
		state := pb.LogState{Shards: map[uint64]pb.LogShardInfo{0: shard}, Stores: map[string]pb.LogStoreInfo{
			// "d" is the replacement store; "b" never registered.
			"d": {Tick: tick},
		}}
		for id, uuid := range shard.Replicas {
			if uuid != "b" {
				state.Stores[uuid] = pb.LogStoreInfo{Tick: tick, Replicas: []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: id}}}
			}
		}
		fields := hakeeper.NewCheckerCommonFields("", cfg, util.NewTestIDAllocator(10), cluster, pb.TaskTableUser{}, tick)
		return NewLogServiceChecker(fields, state, pb.TNState{}, operator.ExecutingReplicas{},
			operator.ExecutingReplicas{}, 0, pb.Locality{}, false).Check()
	}

	for _, op := range check(timeout, shard) {
		for _, step := range op.OpSteps() {
			_, removing := step.(operator.RemoveLogService)
			assert.False(t, removing, "a member may still be starting within the store timeout")
		}
	}

	ops := check(timeout+1, shard)
	if assert.Len(t, ops, 1) {
		remove, ok := ops[0].OpSteps()[0].(operator.RemoveLogService)
		if assert.True(t, ok) {
			assert.Equal(t, "b", remove.UUID)
			assert.Equal(t, uint64(2), remove.ReplicaID)
		}
	}

	delete(shard.Replicas, 2)
	shard.Epoch++
	ops = check(timeout+2, shard)
	if assert.Len(t, ops, 1) {
		add, ok := ops[0].OpSteps()[0].(operator.AddLogService)
		if assert.True(t, ok) {
			assert.Equal(t, "d", add.UUID)
		}
	}
}
