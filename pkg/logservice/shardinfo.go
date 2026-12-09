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
	"reflect"
	"sync"
	"time"

	"github.com/lni/dragonboat/v4"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
)

type ShardInfo struct {
	// ReplicaID is the ID of the replica recommended to use
	ReplicaID uint64
	// Replicas is a map of replica ID to their service addresses
	Replicas map[uint64]string
}

const getShardInfoCheckerStateTimeout = 100 * time.Millisecond

var getCheckerStateForShardInfo = func(ctx context.Context, l *store) (*pb.CheckerState, error) {
	return l.getCheckerStateWithContext(ctx)
}

// GetShardInfo is to be invoked when querying ShardInfo on a Log Service node.
// address is usually the reverse proxy that randomly redirect the request to
// a known Log Service node.
//
// Entries without a resolved ServiceAddress (gossip has delivered the
// membership entry but not yet the owning store's metadata) are stripped
// from the returned Replicas map. The leader-known filter likewise treats
// a leader entry with an empty ServiceAddress as "leader unknown" and
// returns ok=false. Callers that dial Replicas[id] therefore only ever
// see addresses that are at least potentially reachable, matching the
// behavior before Service.getShardInfo stopped filtering on meta presence.
func GetShardInfo(
	sid string,
	address string,
	shardID uint64,
	excludeHardDownReplicaAddresses ...bool,
) (ShardInfo, bool, error) {
	excludeHardDown := true
	if len(excludeHardDownReplicaAddresses) > 0 {
		excludeHardDown = excludeHardDownReplicaAddresses[0]
	}
	return getShardInfoWithContext(context.Background(), sid, address, shardID, excludeHardDown)
}

// getShardInfoWithContext lets client discovery observe its caller's deadline.
// The exported helper retains its historical independent one-second budget.
func getShardInfoWithContext(
	ctx context.Context, sid, address string, shardID uint64, excludeHardDown bool,
) (ShardInfo, bool, error) {
	si, ok, err := queryShardInfoRawFn(ctx, sid, address, shardID, false, excludeHardDown)
	if err != nil || !ok {
		return ShardInfo{}, false, err
	}
	result, ready := routableShardInfo(si)
	return result, ready, nil
}

// routableShardInfo applies the shared discovery policy to a raw gossip view.
// Addresses are routing hints; the client still verifies shard availability.
func routableShardInfo(si pb.ShardInfoQueryResult) (ShardInfo, bool) {
	if si.LeaderID == 0 {
		return ShardInfo{}, false
	}
	leader, present := si.Replicas[si.LeaderID]
	if !present || leader.ServiceAddress == "" {
		// When the leader entry is absent from Replicas because the
		// server-side filter dropped it (hard-down / left), fall back to
		// the surviving replica addresses so reverse-proxy callers can
		// connect through a follower during the stale-leader window.
		if !present {
			result := ShardInfo{
				Replicas: make(map[uint64]string),
			}
			for replicaID, info := range si.Replicas {
				if info.ServiceAddress == "" {
					continue
				}
				if result.ReplicaID == 0 {
					result.ReplicaID = replicaID
				}
				result.Replicas[replicaID] = info.ServiceAddress
			}
			if result.ReplicaID != 0 {
				return result, true
			}
		}
		// leader address is unknown, and no surviving replicas to fall back to
		return ShardInfo{}, false
	}
	result := ShardInfo{
		ReplicaID: si.LeaderID,
		Replicas:  make(map[uint64]string),
	}
	for replicaID, info := range si.Replicas {
		if info.ServiceAddress == "" {
			continue
		}
		result.Replicas[replicaID] = info.ServiceAddress
	}
	return result, true
}

// queryShardInfoRawFn is overridable in tests. Production uses the real RPC.
var queryShardInfoRawFn = queryShardInfoRaw

// getShardMembership returns replica IDs and their service addresses from the
// queried peer's gossip view. Unlike GetShardInfo it does NOT require an elected
// leader: as long as the peer's gossip registry knows the shard, ok=true is
// returned with whatever members the peer has on file. This is the form the
// zombie self-check needs, because the scenario that produces zombies is
// exactly the one where HAKeeper has no leader.
func getShardMembership(
	ctx context.Context,
	sid string,
	address string,
	shardID uint64,
) (map[uint64]string, uint64, bool, error) {
	si, ok, err := queryShardInfoRawFn(ctx, sid, address, shardID, true, false)
	if err != nil || !ok {
		return nil, 0, false, err
	}
	members := make(map[uint64]string, len(si.Replicas))
	for replicaID, info := range si.Replicas {
		// Gossip is only used to discover RPC peers. Replica UUIDs identify
		// members but cannot be dialed as service addresses.
		members[replicaID] = info.ServiceAddress
	}
	return members, si.Epoch, true, nil
}

// getCommittedShardMembership asks a running peer for a linearizable Raft
// membership read. Data-shard replies include voters and non-voters; HAKeeper
// replies retain the voting-only bootstrap contract. An unavailable quorum
// is unknown, never proof that a locally persisted replica was removed.
func getCommittedShardMembership(
	ctx context.Context,
	sid string,
	address string,
	shardID uint64,
) (map[uint64]string, uint64, error) {
	si, ok, err := queryShardInfoRPC(ctx, sid, address, shardID,
		pb.GET_COMMITTED_SHARD_MEMBERSHIP, false, false)
	if err != nil {
		return nil, 0, err
	}
	if !ok || si.Epoch == 0 {
		return nil, 0, dragonboat.ErrShardNotFound
	}
	members := make(map[uint64]string, len(si.Replicas))
	for replicaID, info := range si.Replicas {
		members[replicaID] = info.UUID
	}
	return members, si.Epoch, nil
}

// queryShardInfoRaw issues the GET_SHARD_INFO RPC and returns the raw response
// without applying the leader-known filter. ok=false means the queried peer
// has no record of the shard in its gossip registry.
func queryShardInfoRaw(
	ctx context.Context,
	sid string,
	address string,
	shardID uint64,
	includeExpiredReplicaAddresses bool,
	excludeHardDownReplicaAddresses bool,
) (pb.ShardInfoQueryResult, bool, error) {
	return queryShardInfoRPC(ctx, sid, address, shardID, pb.GET_SHARD_INFO,
		includeExpiredReplicaAddresses, excludeHardDownReplicaAddresses)
}

func queryShardInfoRPC(
	ctx context.Context,
	sid string,
	address string,
	shardID uint64,
	method pb.MethodType,
	includeExpiredReplicaAddresses bool,
	excludeHardDownReplicaAddresses bool,
) (result pb.ShardInfoQueryResult, found bool, resultErr error) {
	respPool := &sync.Pool{}
	respPool.New = func() interface{} {
		return &RPCResponse{pool: respPool}
	}
	ctx, cancel := context.WithTimeoutCause(ctx, time.Second, moerr.CauseGetShardInfo)
	defer cancel()
	operation := "GetShardInfo"
	if method == pb.GET_COMMITTED_SHARD_MEMBERSHIP {
		operation = "GetCommittedShardMembership"
	}
	cc, err := getRPCClient(
		ctx,
		sid,
		address,
		respPool,
		defaultMaxMessageSize,
		false,
		time.Second*10,
		operation,
	)
	if err != nil {
		return pb.ShardInfoQueryResult{}, false, err
	}
	defer func() {
		closeShardInfoClient(ctx, cc.Close)
		if resultErr != nil && ctx.Err() != nil {
			resultErr = ctx.Err()
		}
	}()
	ctx, span := trace.Debug(ctx, operation)
	defer span.End()
	req := pb.Request{
		Method: method,
		LogRequest: pb.LogRequest{
			ShardID:                         shardID,
			IncludeExpiredReplicaAddresses:  includeExpiredReplicaAddresses,
			ExcludeHardDownReplicaAddresses: excludeHardDownReplicaAddresses,
		},
	}
	rpcReq := &RPCRequest{
		Request: req,
	}
	future, err := cc.Send(ctx, address, rpcReq)
	if err != nil {
		return pb.ShardInfoQueryResult{}, false, moerr.AttachCause(ctx, err)
	}
	defer future.Close()
	msg, err := future.Get()
	if err != nil {
		return pb.ShardInfoQueryResult{}, false, err
	}
	response, ok := msg.(*RPCResponse)
	if !ok {
		panic("unexpected response type")
	}
	resp := response.Response
	defer response.Release()
	err = toError(ctx, resp)
	if err != nil {
		return pb.ShardInfoQueryResult{}, false, err
	}
	if resp.ShardInfo == nil {
		return pb.ShardInfoQueryResult{}, false, nil
	}
	si := *resp.ShardInfo
	if reflect.DeepEqual(si, pb.ShardInfoQueryResult{}) {
		return pb.ShardInfoQueryResult{}, false, nil
	}
	return si, true, nil
}

func (s *Service) getShardInfo(
	ctx context.Context,
	shardID uint64,
	includeExpiredReplicaAddresses bool,
	excludeHardDownReplicaAddresses bool,
) (pb.ShardInfoQueryResult, bool) {
	r, ok := s.store.nh.GetNodeHostRegistry()
	if !ok {
		panic(moerr.NewInvalidStateNoCtx("gossip registry not enabled"))
	}
	shard, ok := r.GetShardInfo(shardID)
	if !ok {
		return pb.ShardInfoQueryResult{}, false
	}
	result := pb.ShardInfoQueryResult{
		ShardID:  shard.ShardID,
		Epoch:    shard.ConfigChangeIndex,
		LeaderID: shard.LeaderID,
		Term:     shard.Term,
		Replicas: make(map[uint64]pb.ReplicaInfo),
	}
	expiredState := s.getExpiredLogStoreState(ctx, includeExpiredReplicaAddresses)
	for nodeID, uuid := range shard.Nodes {
		if excludeHardDownReplicaAddresses && isHardDownReplica(r, uuid) {
			continue
		}
		if !includeExpiredReplicaAddresses &&
			isExpiredLogStoreInState(s.cfg.GetHAKeeperConfig(), expiredState, uuid) {
			continue
		}
		replica := pb.ReplicaInfo{UUID: uuid}
		if data, ok := r.GetMeta(uuid); ok {
			var md storeMeta
			md.unmarshal(data)
			replica.ServiceAddress = md.serviceAddress
		}
		// Preserve membership entries even if gossip has not carried their
		// service metadata yet. Startup uses available addresses as probe
		// candidates and lets a quorum-backed Raft read decide removal.
		// Other callers already handle an empty ServiceAddress.
		result.Replicas[nodeID] = replica
	}
	return result, true
}

func isHardDownReplica(r dragonboat.INodeHostRegistry, uuid string) bool {
	state, _, ok := r.GetNodeHostState(uuid)
	if !ok {
		return false
	}
	return state == dragonboat.NodeHostStateDead ||
		state == dragonboat.NodeHostStateLeft
}

func (s *Service) getExpiredLogStoreState(
	ctx context.Context,
	includeExpiredReplicaAddresses bool,
) *pb.CheckerState {
	if includeExpiredReplicaAddresses {
		return nil
	}
	ctx, cancel := context.WithTimeoutCause(
		ctx,
		getShardInfoCheckerStateTimeout,
		moerr.CauseGetCheckerState,
	)
	defer cancel()
	state, err := getCheckerStateForShardInfo(ctx, s.store)
	if err != nil {
		return nil
	}
	return state
}

func isExpiredLogStoreInState(cfg hakeeper.Config, state *pb.CheckerState, uuid string) bool {
	if state == nil || state.Tick == 0 {
		return false
	}
	storeInfo, ok := state.LogState.Stores[uuid]
	if !ok {
		return false
	}
	return cfg.LogStoreExpired(storeInfo.Tick, state.Tick)
}

// closeShardInfoClient waits for transport cleanup within the caller's budget.
func closeShardInfoClient(ctx context.Context, closeClient func() error) {
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		if err := closeClient(); err != nil {
			logutil.Error("failed to close client", zap.Error(err))
		}
	}()
	select {
	case <-closed:
	case <-ctx.Done():
	}
}
