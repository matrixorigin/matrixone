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

package logservice

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
	"github.com/lni/goutils/leaktest"
	"github.com/lni/vfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

func TestThreeVoterGetWALTruncateRetriesBlackholedPeer(t *testing.T) {
	defer leaktest.AfterTest(t)()
	logger, _ := captureLogger()
	s1, s2, s3, _, _, _ := buildZombieCluster(t, logger)
	services := []*Service{s1, s2, s3}
	for _, s := range services {
		defer vfs.ReportLeakedFD(s.cfg.FS, t)
		defer func() { assert.NoError(t, s.Close()) }()
	}
	peers := map[uint64]dragonboat.Target{1: s1.ID(), 2: s2.ID(), 3: s3.ID()}
	for i, service := range services {
		require.NoError(t, service.store.startReplica(1, uint64(i+1), peers, false))
	}

	// Advertise the leader through a proxy which still serves discovery and
	// CONNECT after it stops responding to GET_TRUNCATE.
	var view pb.ShardInfoQueryResult
	require.Eventually(t, func() bool {
		var ok bool
		var err error
		view, ok, err = queryShardInfoRaw(t.Context(), s1.ID(), s1.cfg.LogServiceServiceAddr(), 1, false, true)
		routes, ready := routableShardInfo(view)
		return err == nil && ok && ready && routes.ReplicaID == view.LeaderID && len(routes.Replicas) == len(peers)
	}, 15*time.Second, 20*time.Millisecond)
	leader := services[view.LeaderID-1]
	proxyCfg := getServiceTestConfig()
	useRecoveryRPCSocket(t, &proxyCfg)
	address := proxyCfg.LogServiceServiceAddr()
	advertised := view.Replicas[view.LeaderID]
	advertised.ServiceAddress = address
	view.Replicas[view.LeaderID] = advertised
	var drop atomic.Bool
	var dropped atomic.Int32
	codec := morpc.NewMessageCodec(s1.ID(), func() morpc.Message { return &RPCRequest{} },
		morpc.WithCodecEnableChecksum(), morpc.WithCodecMaxBodySize(defaultMaxMessageSize))
	proxy, err := morpc.NewRPCServer("wal-read-proxy", address, codec)
	require.NoError(t, err)
	defer func() { assert.NoError(t, proxy.Close()) }()
	proxy.RegisterRequestHandler(func(ctx context.Context, msg morpc.RPCMessage, _ uint64, session morpc.ClientSession) error {
		req := msg.Message.(*RPCRequest)
		resp := getResponse(req.Request)
		if req.Method == pb.GET_SHARD_INFO {
			resp.ShardInfo = &view
		} else {
			resp, _ = leader.handle(ctx, req.Request, req.payload)
			if req.Method == pb.GET_TRUNCATE && drop.Load() {
				dropped.Add(1)
				return nil
			}
		}
		resp.RequestID = req.RequestID
		return session.Write(ctx, &RPCResponse{Response: resp})
	})
	require.NoError(t, proxy.Start())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := ClientConfig{LogShardID: 1, TNReplicaID: 100, DiscoveryAddress: address}
	reader, err := NewClient(ctx, s1.ID(), cfg)
	require.NoError(t, err)
	defer func() { assert.NoError(t, reader.Close()) }()
	psn, err := reader.Append(ctx, reader.GetLogRecord(8))
	require.NoError(t, err)
	const dsn = Lsn(42)
	require.NoError(t, reader.TruncateWAL(ctx, psn, dsn))
	require.NoError(t, reader.UpdateLeaseholderID(ctx, 922))
	drop.Store(true)

	readCtx, stop := context.WithTimeout(ctx, 2*defaultLogServiceReadAttemptTimeout+3*time.Second)
	defer stop()
	gotPSN, gotDSN, err := reader.GetWALTruncate(readCtx)
	require.NoError(t, err)
	require.Equal(t, psn, gotPSN)
	require.Equal(t, dsn, gotDSN)
	require.EqualValues(t, 1, dropped.Load(), "retry must reach a healthy voter")
	holder, err := leader.store.read(ctx, cfg.LogShardID, leaseHolderIDQuery{})
	require.NoError(t, err)
	require.EqualValues(t, 922, holder, "read failover must not restore the old TN lease")
	gotPSN, err = reader.GetTruncatedLsn(ctx)
	require.NoError(t, err)
	require.Equal(t, psn, gotPSN)
	require.EqualValues(t, 1, dropped.Load(), "subsequent reads reuse the healthy connection")

	// A fresh connection still prefers the leader. Its short caller deadline
	// must win over the per-attempt timeout.
	fresh, err := NewClient(ctx, s1.ID(), cfg)
	require.NoError(t, err)
	defer func() { assert.NoError(t, fresh.Close()) }()
	shortCtx, shortCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer shortCancel()
	_, _, err = fresh.GetWALTruncate(shortCtx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
