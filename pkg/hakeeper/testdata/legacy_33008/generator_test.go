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
	"os"
	"path/filepath"
	"testing"

	sm "github.com/lni/dragonboat/v4/statemachine"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/stretchr/testify/require"
)

// TestQA33008ExportLegacyPending emits bytes using the actual v4.2.9 code.
func TestQA33008ExportLegacyPending(t *testing.T) {
	dir := os.Getenv("QA33008_FIXTURE_DIR")
	require.NotEmpty(t, dir)
	require.NoError(t, os.MkdirAll(dir, 0700))
	rsm := NewStateMachine(0, 1).(*stateMachine)
	rsm.state.LogState.Stores["store-a"] = pb.LogStoreInfo{}
	rsm.state.LogState.Shards[1] = pb.LogShardInfo{ShardID: 1, Replicas: map[uint64]string{11: "store-a"}}
	shutdown := pb.ScheduleCommand{UUID: "store-a", ServiceType: pb.LogService,
		ShutdownStore: &pb.ShutdownStore{StoreID: "store-a"}}
	start := pb.ScheduleCommand{UUID: "store-a", ServiceType: pb.LogService,
		ConfigChange: &pb.ConfigChange{ChangeType: pb.StartReplica,
			Replica: pb.Replica{UUID: "store-a", ShardID: 1, ReplicaID: 11}}}
	command := GetUpdateCommandsCmd(1, []pb.ScheduleCommand{shutdown, start})
	var before bytes.Buffer
	require.NoError(t, rsm.SaveSnapshot(&before, nil, nil))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "before.snapshot"), before.Bytes(), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "committed-tail.bin"), command, 0600))
	_, err := rsm.Update(sm.Entry{Index: 12, Cmd: command})
	require.NoError(t, err)
	value, err := rsm.Lookup(&ScheduleCommandQuery{UUID: "store-a"})
	require.NoError(t, err)
	require.Equal(t, []pb.ScheduleCommand{shutdown, start}, value.(*pb.CommandBatch).Commands)
	var after bytes.Buffer
	require.NoError(t, rsm.SaveSnapshot(&after, nil, nil))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pending.snapshot"), after.Bytes(), 0600))
	t.Logf("v4.2.9 legacy snapshot and tail bytes written: before=%d tail=%d pending=%d",
		before.Len(), len(command), after.Len())
}
