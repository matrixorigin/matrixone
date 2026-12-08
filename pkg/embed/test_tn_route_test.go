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

package embed

import (
	"context"
	"testing"

	logservicepb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

func TestCheckTNRoute(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*logservicepb.CheckerState, *metadata.TNService)
		want   string
	}{
		{name: "fresh assigned route"},
		{name: "previous heartbeat", change: func(s *logservicepb.CheckerState, _ *metadata.TNService) {
			store := s.TNState.Stores["tn"]
			store.Tick = 42
			s.TNState.Stores["tn"] = store
		}, want: "fresh heartbeat"},
		{name: "missing route", change: func(_ *logservicepb.CheckerState, r *metadata.TNService) {
			r.Shards = nil
		}, want: "incomplete shard reports"},
		{name: "reassigned before TN catches up", change: func(s *logservicepb.CheckerState, _ *metadata.TNService) {
			s.TNWALAssignments[1] = logservicepb.TNWALAssignment{ReplicaID: 10, Epoch: 2}
		}, want: "assigned replica 10"},
		{name: "CN still routes old replica", change: func(s *logservicepb.CheckerState, _ *metadata.TNService) {
			s.TNWALAssignments[1] = logservicepb.TNWALAssignment{ReplicaID: 10, Epoch: 2}
			store := s.TNState.Stores["tn"]
			store.Shards[0].ReplicaID = 10
			s.TNState.Stores["tn"] = store
		}, want: "assigned replica 10"},
		{name: "missing WAL assignment", change: func(s *logservicepb.CheckerState, _ *metadata.TNService) {
			delete(s.TNWALAssignments, 1)
		}, want: "no WAL assignment"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := logservicepb.CheckerState{
				State:            logservicepb.HAKeeperRunning,
				ClusterInfo:      logservicepb.ClusterInfo{TNShards: []metadata.TNShardRecord{{ShardID: 2, LogShardID: 1}}},
				TNState:          logservicepb.TNState{Stores: map[string]logservicepb.TNStoreInfo{"tn": {Tick: 43, Shards: []logservicepb.TNShardInfo{{ShardID: 2, ReplicaID: 9}}}}},
				TNWALAssignments: map[uint64]logservicepb.TNWALAssignment{1: {ReplicaID: 9, Epoch: 1}},
			}
			route := metadata.TNService{ServiceID: "tn", Shards: []metadata.TNShard{{TNShardRecord: metadata.TNShardRecord{ShardID: 2}, ReplicaID: 9}}}
			if tc.change != nil {
				tc.change(&state, &route)
			}
			err := checkTNRoute(state, route, 42)
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
}

func TestWaitTestTNRouteCanceled(t *testing.T) {
	require.Error(t, WaitTestTNRoute(nil, nil))
	require.Error(t, WaitTestTNRoute(context.Background(), nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, WaitTestTNRoute(ctx, nil), context.Canceled)
}
