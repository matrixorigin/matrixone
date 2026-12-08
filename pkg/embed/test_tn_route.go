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
	"errors"
	"slices"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logservicepb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
)

// WaitTestTNRoute waits for a fresh, assigned TN route in a single-TN test
// cluster. Call it after startup, with a context bounded by the caller.
func WaitTestTNRoute(ctx context.Context, cn ServiceOperator) (err error) {
	if ctx == nil {
		return moerr.NewInvalidInputNoCtx("TN route wait requires a context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if cn == nil {
		return moerr.NewInvalidInput(ctx, "TN route wait requires a CN")
	}
	client, err := logservice.NewCNHAKeeperClient(ctx, cn.ServiceID(), cn.GetServiceConfig().HAKeeperClient)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, client.Close()) }()

	initial, err := client.GetClusterState(ctx)
	if err != nil {
		return err
	}
	topology, err := clusterservice.GetMOClusterWithContext(ctx, cn.ServiceID())
	if err != nil {
		return err
	}
	refresher, ok := topology.(clusterservice.AuthoritativeRefresher)
	if !ok {
		return moerr.NewInternalErrorNoCtx("embedded CN does not support synchronous topology refresh")
	}
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err = refresher.Refresh(ctx); err == nil {
			var stores []metadata.TNService
			stores, err = clusterservice.GetAllTNServicesWithContext(ctx, topology)
			if err == nil && len(stores) != 1 {
				err = moerr.NewInternalErrorNoCtxf("expected one TN route, got %d", len(stores))
			}
			if err == nil {
				var state logservicepb.CheckerState
				state, err = client.GetClusterState(ctx)
				if err == nil {
					err = checkTNRoute(state, stores[0], initial.Tick)
				}
			}
		}
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

func checkTNRoute(state logservicepb.CheckerState, route metadata.TNService, after uint64) error {
	store, ok := state.TNState.Stores[route.ServiceID]
	if state.State != logservicepb.HAKeeperRunning || !ok || store.Tick <= after {
		return moerr.NewInternalErrorNoCtxf("TN %s has not reported a fresh heartbeat", route.ServiceID)
	}
	if len(state.ClusterInfo.TNShards) == 0 || len(route.Shards) != len(state.ClusterInfo.TNShards) || len(store.Shards) != len(route.Shards) {
		return moerr.NewInternalErrorNoCtxf("TN %s has incomplete shard reports", route.ServiceID)
	}
	for _, shard := range state.ClusterInfo.TNShards {
		assignment := state.TNWALAssignments[shard.LogShardID]
		if assignment.Epoch == 0 || assignment.ReplicaID == 0 {
			return moerr.NewInternalErrorNoCtxf("TN shard %d has no WAL assignment", shard.ShardID)
		}
		reported := slices.ContainsFunc(store.Shards, func(s logservicepb.TNShardInfo) bool {
			return s.ShardID == shard.ShardID && s.ReplicaID == assignment.ReplicaID
		})
		routed := slices.ContainsFunc(route.Shards, func(s metadata.TNShard) bool {
			return s.ShardID == shard.ShardID && s.ReplicaID == assignment.ReplicaID
		})
		if !reported || !routed {
			return moerr.NewInternalErrorNoCtxf("TN shard %d does not report and route assigned replica %d", shard.ShardID, assignment.ReplicaID)
		}
	}
	return nil
}
