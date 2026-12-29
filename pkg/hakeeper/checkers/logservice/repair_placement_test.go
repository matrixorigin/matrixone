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

	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/checkers/util"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/operator"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

func TestRepairAvoidsDuplicateVoterTargets(t *testing.T) {
	const shardID = uint64(1)
	cluster := pb.ClusterInfo{LogShards: []metadata.LogShardRecord{{
		ShardID: shardID, NumberOfReplicas: 3,
	}}}
	shard := pb.LogShardInfo{
		ShardID: shardID, Replicas: map[uint64]string{1: "a"},
		Epoch: 3, LeaderID: 1, Term: 3,
	}
	state := pb.LogState{
		Shards: map[uint64]pb.LogShardInfo{shardID: shard},
		Stores: map[string]pb.LogStoreInfo{
			"a": {Tick: 0, Replicas: []pb.LogReplicaInfo{{LogShardInfo: shard, ReplicaID: 1}}},
			"b": {Tick: 0},
			"c": {Tick: 0},
		},
	}
	cfg := hakeeper.Config{}
	cfg.Fill()
	checker := NewLogServiceChecker(
		hakeeper.NewCheckerCommonFields("", cfg, util.NewTestIDAllocator(10), cluster,
			pb.TaskTableUser{}, 0),
		state, pb.TNState{}, operator.ExecutingReplicas{}, operator.ExecutingReplicas{},
		0, pb.Locality{}, false,
	)
	ops := checker.Check()
	seen := make(map[string]bool)
	for _, op := range ops {
		for _, step := range op.OpSteps() {
			if add, ok := step.(operator.AddLogService); ok {
				require.False(t, seen[add.UUID], "duplicate voter target %s", add.UUID)
				seen[add.UUID] = true
			}
		}
	}
	require.Equal(t, map[string]bool{"b": true, "c": true}, seen)
}
