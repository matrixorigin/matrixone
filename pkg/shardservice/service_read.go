// Copyright 2021-2024 Matrix Origin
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

package shardservice

import (
	"context"
	"errors"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/shard"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/version"
)

func hasVersionedPrepareParamMetadata(param pb.ReadParam) bool {
	for _, isBin := range param.Process.PrepareParams.IsBin {
		if isBin {
			return true
		}
	}
	for _, binaryString := range param.Process.PrepareParams.IsBinaryString {
		if binaryString {
			return true
		}
	}
	return false
}

func requiresVersionedShardRead(param pb.ReadParam) (bool, error) {
	if hasVersionedPrepareParamMetadata(param) {
		return true, nil
	}
	required, err := planpb.RequiresMORPCVersion23StringProvenance(param.ReaderBuildParam.Expr)
	if err != nil || required {
		return required, err
	}
	for _, expr := range param.RangesParam.Exprs {
		required, err = planpb.RequiresMORPCVersion23StringProvenance(expr)
		if err != nil || required {
			return required, err
		}
	}
	return false, nil
}

func (s *service) validateRemoteReadCompatibility(
	ctx context.Context,
	shard pb.TableShard,
	param pb.ReadParam,
) error {
	required, err := requiresVersionedShardRead(param)
	if err != nil {
		return err
	}
	if !required {
		return nil
	}

	target := shard.Replicas[0].CN
	found := false
	compatible := false
	err = clusterservice.GetCNServiceWithoutWorkingStateWithContext(
		ctx,
		s.remote.cluster,
		clusterservice.NewServiceIDSelector(target),
		func(cn metadata.CNService) bool {
			found = true
			compatible = cn.CommitID == version.CommitID
			return false
		},
	)
	if err != nil {
		return err
	}
	if found && compatible {
		return nil
	}
	return moerr.NewInternalErrorf(
		ctx,
		"cannot send versioned execution metadata to shard replica %s with an incompatible or unknown commit",
		target,
	)
}

// locateShards returns a read cache that holds the shards to read. A miss runs
// an internal query and an RPC, and may wait for the shard to be created. None
// of that is the reader's own work, so the whole lookup is its wait.
func (s *service) locateShards(
	ctx context.Context,
	tableID uint64,
	shardID uint64,
) (*readCache, error) {
	wait := fileservice.ReadWaitTrackerFromContext(ctx)
	defer wait.Stop(wait.Start())

	for {
		cache, err := s.getShards(tableID)
		if err != nil {
			return nil, err
		}
		if shardID == 0 ||
			cache.hasShard(tableID, shardID) {
			return cache, nil
		}

		// remove old read cache
		s.removeReadCache(tableID)

		// shards updated, create new allocated
		s.createC <- tableID

		// wait shard created
		err = s.waitShardCreated(
			ctx,
			tableID,
			shardID,
		)
		if err != nil {
			return nil, err
		}
	}
}

// Read reports the time it blocks to the read wait tracker of ctx: the shard
// lookup, the RPCs, and the wait for a local replica's log. The rest is work of
// the caller: req.Apply decodes the result, and a local replica reads and
// encodes it here. The storage reads of a local replica report their own waits.
func (s *service) Read(
	ctx context.Context,
	req ReadRequest,
	opts ReadOptions,
) error {
	wait := fileservice.ReadWaitTrackerFromContext(ctx)
	fn := func() (bool, error) {
		cache, err := s.locateShards(ctx, req.TableID, opts.shardID)
		if err != nil {
			return false, err
		}

		selected := newSlice()
		defer selected.close()

		cache.selectReplicas(
			req.TableID,
			func(
				metadata pb.ShardsMetadata,
				shard pb.TableShard,
				replica pb.ShardReplica,
			) bool {
				if opts.filter(metadata, shard, replica) {
					shard.Replicas = []pb.ShardReplica{replica}
					selected.values = append(selected.values, shard)
				}
				return true
			},
		)

		futures := newFutureSlice()
		defer futures.close()

		local := 0
		remote := 0
		remoteShards := make([]int, 0, len(selected.values))
		for i := range selected.values {
			shard := &selected.values[i]
			if s.isLocalReplica(shard.Replicas[0]) {
				selected.local = append(selected.local, i)
				local++
				continue
			}

			remote++
			remoteShards = append(remoteShards, i)
			if opts.adjust != nil {
				opts.adjust(shard)
			}
			if e := s.validateRemoteReadCompatibility(ctx, *shard, req.Param); e != nil {
				return false, e
			}
		}

		for _, i := range remoteShards {
			shard := selected.values[i]
			request := s.newReadRequest(
				shard,
				req.Method,
				req.Param,
				opts.readAt,
			)
			// Sending waits for a connection, or for room in its send queue.
			start := wait.Start()
			f, e := s.remote.client.AsyncSend(ctx, request)
			wait.Stop(start)
			if e != nil {
				s.maybeRemoveReadCache(req.TableID, e)
				if i == 0 {
					return true, e
				}

				err = errors.Join(err, e)
				continue
			}
			futures.values = append(futures.values, f)
		}

		v2.ReplicaLocalReadCounter.Add(float64(local))
		v2.ReplicaRemoteReadCounter.Add(float64(remote))

		var buffer *morpc.Buffer
		for _, i := range selected.local {
			if opts.adjust != nil {
				opts.adjust(&selected.values[i])
			}

			if buffer == nil {
				buffer = morpc.NewBuffer()
				defer buffer.Close()
			}

			v, e := s.doRead(
				ctx,
				selected.values[i],
				opts.readAt,
				req.Method,
				req.Param,
				buffer,
			)
			if e == nil {
				req.Apply(v)
				continue
			}
			s.maybeRemoveReadCache(req.TableID, e)
			err = errors.Join(err, e)
			continue
		}

		var resp *pb.Response
		for _, f := range futures.values {
			start := wait.Start()
			v, e := f.Get()
			wait.Stop(start)
			if e == nil {
				resp = v.(*pb.Response)
				resp, e = s.unwrapError(resp, e)
			}
			if e == nil {
				req.Apply(resp.ShardRead.Payload)
				s.remote.pool.ReleaseResponse(resp)
			} else {
				s.maybeRemoveReadCache(req.TableID, e)
				err = errors.Join(err, e)
			}

			f.Close()
		}
		return false, err
	}

	for {
		canRetry, err := fn()
		if err == nil {
			return nil
		}
		if !canRetry {
			return err
		}
	}
}

func (s *service) doRead(
	ctx context.Context,
	shard pb.TableShard,
	readAt timestamp.Timestamp,
	method int,
	param pb.ReadParam,
	buffer *morpc.Buffer,
) ([]byte, error) {
	if err := s.validReplica(
		shard,
		shard.Replicas[0],
	); err != nil {
		return nil, err
	}

	wait := fileservice.ReadWaitTrackerFromContext(ctx)
	start := wait.Start()
	err := s.storage.WaitLogAppliedAt(
		ctx,
		readAt,
	)
	wait.Stop(start)
	if err != nil {
		return nil, err
	}

	return s.storage.Read(
		ctx,
		shard,
		method,
		param,
		readAt,
		buffer,
	)
}
