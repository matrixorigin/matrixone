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
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/lni/dragonboat/v4"
	"github.com/lni/goutils/leaktest"
	"github.com/lni/vfs"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testLogger = logutil.GetGlobalLogger().Named("logservice-test")

func TestReleaseOrphanRPCResponse(t *testing.T) {
	pool := &sync.Pool{}
	response := &RPCResponse{
		payload: []byte("payload"),
		pool:    pool,
	}

	releaseOrphanRPCResponse(response)
	require.Nil(t, response.payload)
}

func TestClientConfigIsValidated(t *testing.T) {
	cfg := ClientConfig{}
	cc, err := NewClient(context.TODO(), "", cfg)
	assert.Nil(t, cc)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrBadConfig))
}

func TestClientCanBeReset(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		client := c.(*managedClient)
		client.resetClient()
		assert.Nil(t, client.client)
	}
	RunClientTest(t, false, nil, fn)
}

func TestPrepareClient(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		client := c.(*managedClient)
		assert.NoError(t, client.prepareClient(ctx))
		client.resetClient()
		assert.Nil(t, client.client)
		assert.NoError(t, client.prepareClient(ctx))
		assert.NotNil(t, client.client)
	}
	RunClientTest(t, false, nil, fn)
}

func TestLogShardNotFoundErrorIsConsideredAsTempError(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		require.NoError(t, s.store.stopReplica(1, 2))
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := c.GetTSOTimestamp(ctx, 100)
		assert.True(t, isTempError(err))
		client := c.(*managedClient)
		assert.True(t, client.isRetryableError(err))
	}
	RunClientTest(t, false, nil, fn)
}

func TestClientCanBeCreated(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
	}
	RunClientTest(t, false, nil, fn)
	RunClientTest(t, true, nil, fn)
}

func TestClientCanBeConnectedByReverseProxy(t *testing.T) {
	defer leaktest.AfterTest(t)()
	var cfg Config
	genCfg := func() Config {
		cfg = getServiceTestConfig()
		return cfg
	}
	defer vfs.ReportLeakedFD(cfg.FS, t)
	service, err := NewServiceWithRetry(
		genCfg,
		newFS(),
		nil,
		WithBackendFilter(func(msg morpc.Message, backendAddr string) bool {
			return true
		}),
	)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, service.Close())
	}()

	init := make(map[uint64]string)
	init[2] = service.ID()
	assert.NoError(t, service.store.startReplica(1, 2, init, false))

	svcAddress := cfg.LogServiceServiceAddr()
	scfg := ClientConfig{
		LogShardID:       1,
		TNReplicaID:      2,
		ServiceAddresses: []string{"localhost:53032"}, // unreachable
		DiscoveryAddress: svcAddress,
	}

	done := false
	for i := 0; i < 1000; i++ {
		si, ok, err := GetShardInfo("", svcAddress, 1)
		if err != nil || !ok {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		done = true
		require.NoError(t, err)
		assert.True(t, ok)
		assert.Equal(t, uint64(2), si.ReplicaID)
		addr, ok := si.Replicas[si.ReplicaID]
		assert.True(t, ok)
		assert.Equal(t, svcAddress, addr)
		break
	}
	if !done {
		t.Fatalf("failed to get shard info")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := NewClient(ctx, "", scfg)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, c.Close())
	}()
}

func TestLogServiceAddressesPreservesConfiguredTargets(t *testing.T) {
	targets := []string{"one", "two", "three"}
	addresses, err := logServiceAddresses(context.Background(), "", ClientConfig{ServiceAddresses: targets})
	require.NoError(t, err)
	require.ElementsMatch(t, targets, addresses)
	addresses[0] = "changed"
	require.Equal(t, []string{"one", "two", "three"}, targets)
}

func TestGetWALTruncateRetriesSlowHealthyPeer(t *testing.T) {
	RunClientTest(t, false, nil, func(t *testing.T, s *Service, cfg ClientConfig, healthy Client) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		psn, err := healthy.Append(ctx, healthy.GetLogRecord(8))
		require.NoError(t, err)
		require.NoError(t, healthy.TruncateWAL(ctx, psn, 42))

		var closeMu sync.Mutex
		var closed int
		pool := &sync.Pool{}
		pool.New = func() any { return &RPCRequest{pool: pool} }
		broken := &readErrorRPCClient{
			closeTrackingRPCClient: closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed},
			err:                    dragonboat.ErrShardNotFound,
		}
		address := s.cfg.LogServiceServiceAddr()
		cfg.DiscoveryAddress = ""
		cfg.ServiceAddresses = []string{"failed", address}
		reader := &managedClient{
			sid:    s.ID(),
			cfg:    cfg,
			client: &client{cfg: cfg, addr: "failed", client: broken, pool: pool},
		}
		defer func() { require.NoError(t, reader.Close()) }()
		original := connectToLogServiceAddressFn
		t.Cleanup(func() { connectToLogServiceAddressFn = original })
		var connections atomic.Int32
		var leaseClaims atomic.Int32
		connectToLogServiceAddressFn = func(attempt context.Context, sid, addr string, cfg ClientConfig, mode connectLeaseMode) (*client, error) {
			if mode != preserveLease {
				leaseClaims.Add(1)
			}
			if addr == "failed" {
				return nil, errors.New("peer unavailable")
			}
			connections.Add(1)
			timer := time.NewTimer(1300 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-attempt.Done():
				return nil, attempt.Err()
			case <-timer.C:
				return connectToLogServiceAddress(attempt, sid, addr, cfg, mode)
			}
		}
		readCtx, stop := context.WithTimeout(ctx, 2200*time.Millisecond)
		defer stop()
		gotPSN, gotDSN, err := reader.GetWALTruncate(readCtx)
		require.NoError(t, err)
		require.Equal(t, psn, gotPSN)
		require.EqualValues(t, 42, gotDSN)
		gotPSN, err = reader.GetTruncatedLsn(readCtx)
		require.NoError(t, err)
		require.Equal(t, psn, gotPSN)
		require.EqualValues(t, 1, connections.Load(), "the successful connection is reused")
		require.Zero(t, leaseClaims.Load(), "read retries must not acquire the TN lease")
		_, err = reader.Append(ctx, reader.GetLogRecord(8))
		require.NoError(t, err, "the current holder can write through the reused connection")
	})
}

func TestReadRetryDoesNotReacquireTransferredLease(t *testing.T) {
	RunClientTest(t, false, nil, func(t *testing.T, s *Service, cfg ClientConfig, user Client) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		psn, err := user.Append(ctx, user.GetLogRecord(8))
		require.NoError(t, err)
		require.NoError(t, user.TruncateWAL(ctx, psn, 42))
		require.NoError(t, user.UpdateLeaseholderID(ctx, 922))

		managed := user.(*managedClient)
		defer replaceWithFailedRead(t, managed)()
		gotPSN, gotDSN, err := user.GetWALTruncate(ctx)
		require.NoError(t, err)
		require.Equal(t, psn, gotPSN)
		require.EqualValues(t, 42, gotDSN)
		require.False(t, managed.client.cfg.ReadOnly)
		require.Equal(t, cfg.TNReplicaID, managed.client.cfg.TNReplicaID)

		// A rejected write clears the managed transport. A subsequent operation
		// must reconnect without silently making the old TN the leaseholder.
		oldRecord := user.GetLogRecord(4)
		for i := 0; i < 2; i++ {
			_, err = user.Append(ctx, oldRecord)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotLeaseHolder), "append %d: %v", i, err)
		}
		_, err = managed.AppendWAL(ctx, oldRecord)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotLeaseHolder), "append WAL: %v", err)
		err = user.Truncate(ctx, psn)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotLeaseHolder), "truncate: %v", err)
		err = user.TruncateWAL(ctx, psn, 42)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotLeaseHolder), "truncate WAL: %v", err)
		gotPSN, gotDSN, err = user.GetWALTruncate(ctx)
		require.NoError(t, err, "a read after transport reset must reconnect without acquiring the lease")
		require.Equal(t, psn, gotPSN)
		require.EqualValues(t, 42, gotDSN)
		holder, err := s.store.read(ctx, cfg.LogShardID, leaseHolderIDQuery{})
		require.NoError(t, err)
		require.EqualValues(t, 922, holder)
		currentCfg := cfg
		currentCfg.TNReplicaID = 922
		current, err := NewClient(ctx, s.ID(), currentCfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, current.Close()) }()
		_, err = current.Append(ctx, current.GetLogRecord(4))
		require.NoError(t, err, "the new holder can still append")
	})
}

func TestReadOnlyRetryPreservesPermissions(t *testing.T) {
	RunClientTest(t, true, nil, func(t *testing.T, s *Service, cfg ClientConfig, user Client) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.NoError(t, s.store.getOrExtendTNLease(ctx, cfg.LogShardID, 922))
		managed := user.(*managedClient)
		defer replaceWithFailedRead(t, managed)()
		_, _, err := user.GetWALTruncate(ctx)
		require.NoError(t, err)
		require.True(t, managed.client.cfg.ReadOnly)
		_, err = user.Append(ctx, user.GetLogRecord(4))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "read-only append: %v", err)
		holder, err := s.store.read(ctx, cfg.LogShardID, leaseHolderIDQuery{})
		require.NoError(t, err)
		require.EqualValues(t, 922, holder)
	})
}

func TestStandbyRetryDoesNotReacquireTransferredLease(t *testing.T) {
	RunClientTest(t, false, nil, func(t *testing.T, s *Service, cfg ClientConfig, _ Client) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cfg.TNReplicaID = 0
		standby, err := NewStandbyClient(ctx, s.ID(), cfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, standby.Close()) }()
		_, err = standby.Append(ctx, standby.GetLogRecord(4))
		require.NoError(t, err, "the initial standby lease permits writes")
		require.NoError(t, standby.UpdateLeaseholderID(ctx, 922))
		managed := standby.(*managedClient)
		defer replaceWithFailedRead(t, managed)()
		_, _, err = standby.GetWALTruncate(ctx)
		require.NoError(t, err)
		for i := 0; i < 2; i++ {
			_, err = standby.Append(ctx, standby.GetLogRecord(4))
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotLeaseHolder), "standby append %d: %v", i, err)
		}
		holder, err := s.store.read(ctx, cfg.LogShardID, leaseHolderIDQuery{})
		require.NoError(t, err)
		require.EqualValues(t, 922, holder)
	})
}

// replaceWithFailedRead forces only the first RPC to fail; subsequent retries
// use the real connector and service.
func replaceWithFailedRead(t *testing.T, managed *managedClient) func() {
	t.Helper()
	previous := managed.client
	var closeMu sync.Mutex
	var closed int
	pool := &sync.Pool{}
	pool.New = func() any { return &RPCRequest{pool: pool} }
	managed.client = &client{cfg: managed.cfg, addr: "failed", pool: pool, client: &readErrorRPCClient{
		closeTrackingRPCClient: closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed},
		err:                    dragonboat.ErrShardNotFound,
	}}
	return func() {
		require.NoError(t, previous.close())
		require.Eventually(t, func() bool {
			closeMu.Lock()
			defer closeMu.Unlock()
			return closed == 1
		}, time.Second, time.Millisecond)
	}
}

func TestReadRetryWaitsForReadBeforeSelectingPeer(t *testing.T) {
	original := connectToLogServiceAddressFn
	t.Cleanup(func() { connectToLogServiceAddressFn = original })
	var closeMu sync.Mutex
	var aClosed, bClosed int
	aConn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &aClosed}
	bConn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &bClosed}
	aReading := make(chan struct{})
	connectToLogServiceAddressFn = func(ctx context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		if addr == "A" {
			return &client{addr: addr, client: aConn}, nil
		}
		select {
		case <-aReading:
			return &client{addr: addr, client: bConn}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	reader := &managedClient{
		cfg:    ClientConfig{ServiceAddresses: []string{"A", "B"}},
		client: &client{addr: "A", client: aConn},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var aReads atomic.Int32
	result, err := reader.readWithRetry(ctx, func(cc *client, attempt context.Context) (logReadResult, error) {
		if cc.addr == "B" {
			return logReadResult{lsn: 42, dsn: 7}, nil
		}
		if aReads.Add(1) == 1 {
			return logReadResult{}, dragonboat.ErrShardNotFound
		}
		close(aReading)
		<-attempt.Done()
		return logReadResult{}, attempt.Err()
	})
	require.NoError(t, err)
	require.Equal(t, logReadResult{lsn: 42, dsn: 7}, result)
	require.Equal(t, "B", reader.client.addr)
	require.Eventually(t, func() bool {
		closeMu.Lock()
		defer closeMu.Unlock()
		return aClosed == 2 && bClosed == 0
	}, time.Second, 10*time.Millisecond, "the original and losing connections must close")
	require.NoError(t, reader.Close())
	closeMu.Lock()
	closedWinner := bClosed
	closeMu.Unlock()
	require.Equal(t, 1, closedWinner, "the winning connection remains owned by the client")
}

func TestReadRetryKeepsFailuresAcrossDiscoveryViews(t *testing.T) {
	originalConnect, originalQuery := connectToLogServiceAddressFn, queryShardInfoRawFn
	t.Cleanup(func() {
		connectToLogServiceAddressFn = originalConnect
		queryShardInfoRawFn = originalQuery
	})
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	var aConnects atomic.Int32
	connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		if addr == "A" {
			aConnects.Add(1)
		}
		return &client{addr: addr, client: conn}, nil
	}
	var views atomic.Int32
	queryShardInfoRawFn = func(context.Context, string, string, uint64, bool, bool) (pb.ShardInfoQueryResult, bool, error) {
		if views.Add(1) == 1 {
			return pb.ShardInfoQueryResult{LeaderID: 2, Replicas: map[uint64]pb.ReplicaInfo{
				2: {ServiceAddress: "B"},
			}}, true, nil
		}
		return pb.ShardInfoQueryResult{LeaderID: 1, Replicas: map[uint64]pb.ReplicaInfo{
			1: {ServiceAddress: "A"}, 3: {ServiceAddress: "C"},
		}}, true, nil
	}
	reader := &managedClient{
		cfg:    ClientConfig{DiscoveryAddress: "seed"},
		client: &client{addr: "A", client: conn},
	}
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	result, err := reader.readWithRetry(ctx, func(cc *client, _ context.Context) (logReadResult, error) {
		if cc.addr == "C" {
			return logReadResult{lsn: 42}, nil
		}
		return logReadResult{}, dragonboat.ErrShardNotFound
	})
	require.NoError(t, err)
	require.EqualValues(t, 42, result.lsn)
	require.Equal(t, "C", reader.client.addr)
	require.Zero(t, aConnects.Load(), "the returning failed peer must not precede untried C")
	require.GreaterOrEqual(t, views.Load(), int32(2))
}

func TestReadRetryUsesOnlyReachablePeer(t *testing.T) {
	for _, tc := range []struct {
		name       string
		addresses  []string
		initialErr error
	}{
		{"single peer", []string{"A"}, dragonboat.ErrShardNotFound},
		{"offline alternative", []string{"A", "offline"}, dragonboat.ErrShardNotFound},
		{"closed initial peer", []string{"A"}, dragonboat.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := connectToLogServiceAddressFn
			t.Cleanup(func() { connectToLogServiceAddressFn = original })
			var closeMu sync.Mutex
			var closed int
			conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
			connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
				if addr == "offline" {
					return nil, errors.New("peer unavailable")
				}
				return &client{addr: addr, client: conn}, nil
			}
			reader := &managedClient{
				cfg:    ClientConfig{ServiceAddresses: tc.addresses},
				client: &client{addr: "A", client: conn},
			}
			defer func() { require.NoError(t, reader.Close()) }()
			var reads atomic.Int32
			result, err := reader.readWithRetry(t.Context(), func(_ *client, _ context.Context) (logReadResult, error) {
				if reads.Add(1) == 1 {
					return logReadResult{}, tc.initialErr
				}
				return logReadResult{lsn: 42}, nil
			})
			require.NoError(t, err)
			require.EqualValues(t, 42, result.lsn)
			require.Equal(t, "A", reader.client.addr)
			require.EqualValues(t, 2, reads.Load())
		})
	}
}

func TestReadRetryReturnsDefinitiveReadError(t *testing.T) {
	originalConnect, originalQuery := connectToLogServiceAddressFn, queryShardInfoRawFn
	t.Cleanup(func() {
		connectToLogServiceAddressFn = originalConnect
		queryShardInfoRawFn = originalQuery
	})
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		return &client{addr: addr, client: conn}, nil
	}
	queryShardInfoRawFn = func(context.Context, string, string, uint64, bool, bool) (pb.ShardInfoQueryResult, bool, error) {
		return pb.ShardInfoQueryResult{LeaderID: 2, Replicas: map[uint64]pb.ReplicaInfo{
			2: {ServiceAddress: "B"}, 3: {ServiceAddress: "C"},
		}}, true, nil
	}
	reader := &managedClient{
		cfg:    ClientConfig{DiscoveryAddress: "seed"},
		client: &client{addr: "A", client: conn},
	}
	defer func() { require.NoError(t, reader.Close()) }()
	permanent := errors.New("invalid read")
	var bReads atomic.Int32
	_, err := reader.readWithRetry(t.Context(), func(cc *client, _ context.Context) (logReadResult, error) {
		switch cc.addr {
		case "B":
			bReads.Add(1)
			return logReadResult{}, dragonboat.ErrShardNotFound
		case "C":
			return logReadResult{}, permanent
		default:
			return logReadResult{}, dragonboat.ErrShardNotFound
		}
	})
	require.ErrorIs(t, err, permanent)
	require.EqualValues(t, 1, bReads.Load())
	require.Nil(t, reader.client)
}

func TestReadRetryKeepsHealthyPeerAfterOtherPeerCloses(t *testing.T) {
	original := connectToLogServiceAddressFn
	t.Cleanup(func() { connectToLogServiceAddressFn = original })
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	otherFailed := make(chan struct{})
	connectToLogServiceAddressFn = func(ctx context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		if addr == "B" {
			select {
			case <-otherFailed:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return &client{addr: addr, client: conn}, nil
	}
	reader := &managedClient{
		cfg:    ClientConfig{ServiceAddresses: []string{"A", "B"}},
		client: &client{addr: "A", client: conn},
	}
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var aReads atomic.Int32
	result, err := reader.readWithRetry(ctx, func(cc *client, attempt context.Context) (logReadResult, error) {
		if cc.addr == "B" {
			timer := time.NewTimer(50 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-attempt.Done():
				return logReadResult{}, attempt.Err()
			case <-timer.C:
				return logReadResult{lsn: 42}, nil
			}
		}
		if aReads.Add(1) == 1 {
			return logReadResult{}, dragonboat.ErrShardNotFound
		}
		close(otherFailed)
		return logReadResult{}, dragonboat.ErrClosed
	})
	require.NoError(t, err)
	require.EqualValues(t, 42, result.lsn)
	require.Equal(t, "B", reader.client.addr)
}

func TestReadRetryDoesNotStartAfterCancellation(t *testing.T) {
	var closeMu sync.Mutex
	var closed int
	reader := &managedClient{client: &client{
		addr:   "A",
		client: &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed},
	}}
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	called := false
	_, err := reader.readWithRetry(ctx, func(_ *client, _ context.Context) (logReadResult, error) {
		called = true
		return logReadResult{}, nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, called)
}

func TestReadRetryDoesNotWaitForUntriedBlackhole(t *testing.T) {
	originalConnect, originalQuery := connectToLogServiceAddressFn, queryShardInfoRawFn
	t.Cleanup(func() {
		connectToLogServiceAddressFn = originalConnect
		queryShardInfoRawFn = originalQuery
	})
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	blackholeStarted, blackholeStopped := make(chan struct{}), make(chan struct{})
	connectToLogServiceAddressFn = func(ctx context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		switch addr {
		case "A":
			return nil, errors.New("peer unavailable")
		case "C":
			close(blackholeStarted)
			<-ctx.Done()
			close(blackholeStopped)
			return nil, ctx.Err()
		default:
			return &client{addr: addr, client: conn}, nil
		}
	}
	var views atomic.Int32
	queryShardInfoRawFn = func(context.Context, string, string, uint64, bool, bool) (pb.ShardInfoQueryResult, bool, error) {
		if views.Add(1) == 1 {
			return pb.ShardInfoQueryResult{LeaderID: 2, Replicas: map[uint64]pb.ReplicaInfo{
				2: {ServiceAddress: "B"},
			}}, true, nil
		}
		return pb.ShardInfoQueryResult{LeaderID: 1, Replicas: map[uint64]pb.ReplicaInfo{
			1: {ServiceAddress: "A"}, 2: {ServiceAddress: "B"}, 3: {ServiceAddress: "C"},
		}}, true, nil
	}
	reader := &managedClient{
		cfg:    ClientConfig{DiscoveryAddress: "seed"},
		client: &client{addr: "A", client: conn},
	}
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var bReads atomic.Int32
	result, err := reader.readWithRetry(ctx, func(cc *client, _ context.Context) (logReadResult, error) {
		if cc.addr == "B" && bReads.Add(1) >= 2 {
			return logReadResult{lsn: 42}, nil
		}
		return logReadResult{}, dragonboat.ErrShardNotFound
	})
	require.NoError(t, err)
	require.EqualValues(t, 42, result.lsn)
	require.Equal(t, "B", reader.client.addr)
	select {
	case <-blackholeStarted:
	default:
		t.Fatal("untried peer was not attempted")
	}
	select {
	case <-blackholeStopped:
	case <-time.After(time.Second):
		t.Fatal("losing connection attempt was not stopped")
	}
}

func TestReadRetryCancellationClosesInFlightPeers(t *testing.T) {
	original := connectToLogServiceAddressFn
	t.Cleanup(func() { connectToLogServiceAddressFn = original })
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	reading := make(chan struct{}, 1)
	connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		return &client{addr: addr, client: conn}, nil
	}
	reader := &managedClient{
		cfg:    ClientConfig{ServiceAddresses: []string{"A", "B"}},
		client: &client{addr: "A", client: conn},
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var attempts atomic.Int32
	done := make(chan error, 1)
	go func() {
		_, err := reader.readWithRetry(ctx, func(_ *client, attempt context.Context) (logReadResult, error) {
			if attempts.Add(1) == 1 {
				return logReadResult{}, dragonboat.ErrShardNotFound
			}
			select {
			case reading <- struct{}{}:
			default:
			}
			<-attempt.Done()
			return logReadResult{}, attempt.Err()
		})
		done <- err
	}()
	select {
	case <-reading:
	case <-time.After(3 * time.Second):
		t.Fatal("retry read did not start")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("retry did not stop after cancellation")
	}
	require.Nil(t, reader.client)
	require.Eventually(t, func() bool {
		closeMu.Lock()
		defer closeMu.Unlock()
		return closed == 2
	}, time.Second, 10*time.Millisecond, "the original and in-flight connections must close")
}

func TestReadRetryCancellationClosesLateSuccess(t *testing.T) {
	original := connectToLogServiceAddressFn
	t.Cleanup(func() { connectToLogServiceAddressFn = original })
	var mu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &mu, closeCount: &closed}
	connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		return &client{addr: addr, client: conn}, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	result := make(chan logReadRound, 1)
	go func() {
		managed := &managedClient{}
		result <- managed.readFromPeers(ctx, []string{"peer"}, nil, make(chan struct{}, 1),
			func(_ *client, _ context.Context) (logReadResult, error) {
				close(started)
				<-release // A completed RPC can race caller cancellation.
				return logReadResult{lsn: 42}, nil
			})
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("read did not start")
	}
	cancel()
	select {
	case round := <-result:
		require.ErrorIs(t, round.err, context.Canceled)
		require.Nil(t, round.winner.client)
	case <-time.After(time.Second):
		t.Fatal("read waited for the canceled attempt")
	}
	unblock()
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return closed == 1
	}, time.Second, time.Millisecond)
}

func TestClientCreationFallsBackFromUnreachableReplicaAddress(t *testing.T) {
	defer leaktest.AfterTest(t)()
	var cfg Config
	genCfg := func() Config {
		cfg = getServiceTestConfig()
		return cfg
	}
	defer vfs.ReportLeakedFD(cfg.FS, t)
	service, err := NewServiceWithRetry(
		genCfg,
		newFS(),
		nil,
		WithBackendFilter(func(msg morpc.Message, backendAddr string) bool {
			return true
		}),
	)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, service.Close())
	}()

	init := make(map[uint64]string)
	init[2] = service.ID()
	require.NoError(t, service.store.startReplica(1, 2, init, false))

	hangingAddress, cleanup := startHangingTCPServer(t)
	defer cleanup()

	scfg := ClientConfig{
		LogShardID:     1,
		TNReplicaID:    2,
		MaxMessageSize: defaultMaxMessageSize,
	}

	origFallbackDelay := logServiceConnectFallbackDelay
	logServiceConnectFallbackDelay = 50 * time.Millisecond
	defer func() { logServiceConnectFallbackDelay = origFallbackDelay }()

	// CONNECT proposes the TN lease, so replica startup must finish before
	// measuring address fallback rather than Raft election.
	readyCtx, cancelReady := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelReady()
	readyClient, err := connectToLogServiceAddress(readyCtx, "", cfg.LogServiceServiceAddr(), scfg, acquireLease)
	cancelReady()
	require.NoError(t, err)
	require.NotNil(t, readyClient)
	require.NoError(t, readyClient.close())

	timeout := 5 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	start := time.Now()
	c, err := connectToLogServiceAddresses(ctx, "", []string{
		hangingAddress,
		cfg.LogServiceServiceAddr(),
	}, scfg, acquireLease)
	elapsed := time.Since(start)

	require.NoError(t, err)
	require.NotNil(t, c)
	defer func() {
		assert.NoError(t, c.close())
	}()
	assert.Less(t, elapsed, time.Second)
}

func TestReadRetryDoesNotWaitForFailedClientClose(t *testing.T) {
	original := connectToLogServiceAddressFn
	t.Cleanup(func() { connectToLogServiceAddressFn = original })
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	blocked, unblock := newReadBlockingCloseClient(t, &closeMu, &closed)
	connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		return &client{addr: addr, client: conn}, nil
	}
	reader := &managedClient{
		cfg:    ClientConfig{ServiceAddresses: []string{"B"}},
		client: &client{addr: "A", client: blocked},
	}
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := reader.readWithRetry(ctx, func(cc *client, _ context.Context) (logReadResult, error) {
			if cc.addr == "A" {
				return logReadResult{}, dragonboat.ErrShardNotFound
			}
			return logReadResult{lsn: 42}, nil
		})
		done <- err
	}()
	select {
	case <-blocked.started:
	case <-time.After(time.Second):
		t.Fatal("failed client cleanup did not start")
	}
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("healthy read waited for failed client cleanup")
	}
	unblock()
	select {
	case <-blocked.done:
	case <-time.After(time.Second):
		t.Fatal("failed client cleanup did not complete")
	}
}

func TestReadRetryWaitsForOnlyReachablePeerToClose(t *testing.T) {
	original := connectToLogServiceAddressFn
	t.Cleanup(func() { connectToLogServiceAddressFn = original })
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	blocked, unblock := newReadBlockingCloseClient(t, &closeMu, &closed)
	offlineTried := make(chan struct{}, 1)
	connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		if addr == "offline" {
			select {
			case offlineTried <- struct{}{}:
			default:
			}
			return nil, errors.New("peer unavailable")
		}
		return &client{addr: addr, client: conn}, nil
	}
	reader := &managedClient{
		cfg:    ClientConfig{ServiceAddresses: []string{"A", "offline"}},
		client: &client{addr: "A", client: blocked},
	}
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var reads atomic.Int32
	done := make(chan error, 1)
	go func() {
		_, err := reader.readWithRetry(ctx, func(_ *client, _ context.Context) (logReadResult, error) {
			if reads.Add(1) == 1 {
				return logReadResult{}, dragonboat.ErrShardNotFound
			}
			return logReadResult{lsn: 42}, nil
		})
		done <- err
	}()
	select {
	case <-offlineTried:
	case <-time.After(time.Second):
		t.Fatal("offline peer was not attempted")
	}
	unblock()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("recovered peer was not retried")
	}
	require.Equal(t, "A", reader.client.addr)
}

func TestReadRetryKeepsClosingPeerAfterOtherReadError(t *testing.T) {
	for _, peerErr := range []error{dragonboat.ErrClosed, dragonboat.ErrInvalidRange} {
		t.Run(peerErr.Error(), func(t *testing.T) {
			original := connectToLogServiceAddressFn
			t.Cleanup(func() { connectToLogServiceAddressFn = original })
			var closeMu sync.Mutex
			var closed int
			conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
			blocked, unblock := newReadBlockingCloseClient(t, &closeMu, &closed)
			bRead := make(chan struct{}, 1)
			connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
				return &client{addr: addr, client: conn}, nil
			}
			reader := &managedClient{
				cfg:    ClientConfig{ServiceAddresses: []string{"A", "B"}},
				client: &client{addr: "A", client: blocked},
			}
			defer func() { require.NoError(t, reader.Close()) }()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			var aReads atomic.Int32
			done := make(chan error, 1)
			go func() {
				_, err := reader.readWithRetry(ctx, func(cc *client, _ context.Context) (logReadResult, error) {
					if cc.addr == "A" {
						if aReads.Add(1) == 1 {
							return logReadResult{}, dragonboat.ErrShardNotFound
						}
						return logReadResult{lsn: 42}, nil
					}
					select {
					case bRead <- struct{}{}:
					default:
					}
					return logReadResult{}, peerErr
				})
				done <- err
			}()
			select {
			case <-bRead:
			case <-time.After(time.Second):
				t.Fatal("B was not attempted while A was closing")
			}
			select {
			case err := <-done:
				t.Fatalf("read stopped before A could finish closing: %v", err)
			case <-time.After(150 * time.Millisecond):
			}
			unblock()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(time.Second):
				t.Fatal("A was not retried after closing")
			}
			require.Equal(t, "A", reader.client.addr)
		})
	}
}

func TestReadRetryReturnsRememberedErrorAfterClose(t *testing.T) {
	original := connectToLogServiceAddressFn
	t.Cleanup(func() { connectToLogServiceAddressFn = original })
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	blocked, unblock := newReadBlockingCloseClient(t, &closeMu, &closed)
	bRead := make(chan struct{})
	permanent := errors.New("invalid read")
	var bConnects atomic.Int32
	connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		if addr == "B" {
			if bConnects.Add(1) == 1 {
				return &client{addr: addr, client: conn}, nil
			}
		}
		return nil, errors.New("peer unavailable")
	}
	reader := &managedClient{
		cfg:    ClientConfig{ServiceAddresses: []string{"A", "B"}},
		client: &client{addr: "A", client: blocked},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := reader.readWithRetry(ctx, func(cc *client, _ context.Context) (logReadResult, error) {
			if cc.addr == "A" {
				return logReadResult{}, dragonboat.ErrShardNotFound
			}
			close(bRead)
			return logReadResult{}, permanent
		})
		done <- err
	}()
	select {
	case <-bRead:
	case <-time.After(time.Second):
		t.Fatal("B did not return its read error")
	}
	select {
	case err := <-done:
		t.Fatalf("read stopped before A could finish closing: %v", err)
	case <-time.After(3 * logServiceReadRetryDelay):
	}
	require.EqualValues(t, 1, bConnects.Load(), "a definitive peer error must not be retried")
	unblock()
	select {
	case err := <-done:
		require.ErrorIs(t, err, permanent)
	case <-time.After(time.Second):
		t.Fatal("read did not return the remembered error")
	}
	require.Nil(t, reader.client)
}

func TestReadRetryReconsidersPeerWhenCloseFinishes(t *testing.T) {
	original := connectToLogServiceAddressFn
	t.Cleanup(func() { connectToLogServiceAddressFn = original })
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	blocked, unblock := newReadBlockingCloseClient(t, &closeMu, &closed)
	bStarted, bStopped := make(chan struct{}), make(chan struct{})
	connectToLogServiceAddressFn = func(ctx context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		if addr == "B" {
			close(bStarted)
			<-ctx.Done()
			close(bStopped)
			return nil, ctx.Err()
		}
		return &client{addr: addr, client: conn}, nil
	}
	reader := &managedClient{
		cfg:    ClientConfig{ServiceAddresses: []string{"A", "B"}},
		client: &client{addr: "A", client: blocked},
	}
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var reads atomic.Int32
	done := make(chan error, 1)
	go func() {
		_, err := reader.readWithRetry(ctx, func(_ *client, _ context.Context) (logReadResult, error) {
			if reads.Add(1) == 1 {
				return logReadResult{}, dragonboat.ErrShardNotFound
			}
			return logReadResult{lsn: 42}, nil
		})
		done <- err
	}()
	select {
	case <-bStarted:
	case <-time.After(time.Second):
		t.Fatal("B was not attempted while A was closing")
	}
	unblock()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("A was not reconsidered while B was still in flight")
	}
	require.Equal(t, "A", reader.client.addr)
	select {
	case <-bStopped:
	case <-time.After(time.Second):
		t.Fatal("losing connection attempt did not stop")
	}
}

func TestReadRetryDoesNotWaitForLosingPeerClose(t *testing.T) {
	originalConnect, originalQuery := connectToLogServiceAddressFn, queryShardInfoRawFn
	t.Cleanup(func() {
		connectToLogServiceAddressFn = originalConnect
		queryShardInfoRawFn = originalQuery
	})
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	blocked, unblock := newReadBlockingCloseClient(t, &closeMu, &closed)
	connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		if addr == "B" {
			return &client{addr: addr, client: blocked}, nil
		}
		return &client{addr: addr, client: conn}, nil
	}
	queryShardInfoRawFn = func(context.Context, string, string, uint64, bool, bool) (pb.ShardInfoQueryResult, bool, error) {
		return pb.ShardInfoQueryResult{LeaderID: 2, Replicas: map[uint64]pb.ReplicaInfo{
			2: {ServiceAddress: "B"}, 3: {ServiceAddress: "C"},
		}}, true, nil
	}
	reader := &managedClient{
		cfg:    ClientConfig{DiscoveryAddress: "seed"},
		client: &client{addr: "A", client: conn},
	}
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := reader.readWithRetry(ctx, func(cc *client, attempt context.Context) (logReadResult, error) {
			if cc.addr == "C" {
				select {
				case <-blocked.started:
					return logReadResult{lsn: 42}, nil
				case <-attempt.Done():
					return logReadResult{}, attempt.Err()
				}
			}
			return logReadResult{}, dragonboat.ErrShardNotFound
		})
		done <- err
	}()
	select {
	case <-blocked.started:
	case <-time.After(time.Second):
		t.Fatal("losing peer cleanup did not start")
	}
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("healthy read waited for losing peer cleanup")
	}
	unblock()
	select {
	case <-blocked.done:
	case <-time.After(time.Second):
		t.Fatal("losing peer cleanup did not complete")
	}
}

func TestReadRetryWaitsForCleanupBeforeAnotherRound(t *testing.T) {
	original := connectToLogServiceAddressFn
	t.Cleanup(func() { connectToLogServiceAddressFn = original })
	var closeMu sync.Mutex
	var closed int
	initial := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	blocked, unblock := newReadBlockingCloseClient(t, &closeMu, &closed)
	var connects atomic.Int32
	connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		if connects.Add(1) > 1 {
			return nil, errors.New("unexpected overlapping retry")
		}
		return &client{addr: addr, client: blocked}, nil
	}
	reader := &managedClient{
		cfg:    ClientConfig{ServiceAddresses: []string{"B"}},
		client: &client{addr: "A", client: initial},
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := reader.readWithRetry(ctx, func(_ *client, _ context.Context) (logReadResult, error) {
			return logReadResult{}, dragonboat.ErrShardNotFound
		})
		done <- err
	}()
	select {
	case <-blocked.started:
	case <-time.After(time.Second):
		t.Fatal("peer cleanup did not start")
	}
	time.Sleep(3 * logServiceReadRetryDelay)
	require.EqualValues(t, 1, connects.Load(), "the next retry must wait for cleanup")
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("cancellation waited for peer cleanup")
	}
	unblock()
	select {
	case <-blocked.done:
	case <-time.After(time.Second):
		t.Fatal("peer cleanup did not complete")
	}
}

func TestReadRetryRevisitsPeerWhileAnotherCloses(t *testing.T) {
	originalConnect, originalQuery := connectToLogServiceAddressFn, queryShardInfoRawFn
	t.Cleanup(func() {
		connectToLogServiceAddressFn = originalConnect
		queryShardInfoRawFn = originalQuery
	})
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	blocked, unblock := newReadBlockingCloseClient(t, &closeMu, &closed)
	var bConnects, cReads atomic.Int32
	connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		if addr == "B" {
			if bConnects.Add(1) > 1 {
				return nil, errors.New("peer B is still closing")
			}
			return &client{addr: addr, client: blocked}, nil
		}
		return &client{addr: addr, client: conn}, nil
	}
	queryShardInfoRawFn = func(context.Context, string, string, uint64, bool, bool) (pb.ShardInfoQueryResult, bool, error) {
		return pb.ShardInfoQueryResult{LeaderID: 2, Replicas: map[uint64]pb.ReplicaInfo{
			2: {ServiceAddress: "B"}, 3: {ServiceAddress: "C"},
		}}, true, nil
	}
	reader := &managedClient{
		cfg:    ClientConfig{DiscoveryAddress: "seed"},
		client: &client{addr: "A", client: conn},
	}
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result, err := reader.readWithRetry(ctx, func(cc *client, _ context.Context) (logReadResult, error) {
		if cc.addr == "C" && cReads.Add(1) == 2 {
			return logReadResult{lsn: 42}, nil
		}
		return logReadResult{}, dragonboat.ErrShardNotFound
	})
	require.NoError(t, err)
	require.EqualValues(t, 42, result.lsn)
	require.EqualValues(t, 1, bConnects.Load(), "B must not reconnect while closing")
	require.EqualValues(t, 2, cReads.Load(), "C must be retried while B is closing")
	select {
	case <-blocked.started:
	default:
		t.Fatal("B did not start closing")
	}
	unblock()
	select {
	case <-blocked.done:
	case <-time.After(time.Second):
		t.Fatal("B cleanup did not complete")
	}
}

func TestNewClientWithNoTargets(t *testing.T) {
	c, err := newClient(context.Background(), "", ClientConfig{}, acquireLease)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrLogServiceNotReady))
	require.Nil(t, c)
}

func TestConnectToLogServiceAddressesReturnsLastError(t *testing.T) {
	origAttemptTimeout := logServiceConnectAttemptTimeout
	origFallbackDelay := logServiceConnectFallbackDelay
	logServiceConnectAttemptTimeout = 50 * time.Millisecond
	logServiceConnectFallbackDelay = time.Millisecond
	defer func() {
		logServiceConnectAttemptTimeout = origAttemptTimeout
		logServiceConnectFallbackDelay = origFallbackDelay
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	c, err := connectToLogServiceAddresses(ctx, "", []string{
		"127.0.0.1:1",
		"127.0.0.1:2",
	}, ClientConfig{MaxMessageSize: defaultMaxMessageSize}, acquireLease)
	require.Error(t, err)
	require.Nil(t, c)
}

func TestConnectToLogServiceAddressesReturnsContextError(t *testing.T) {
	hangingAddress, cleanup := startHangingTCPServer(t)
	defer cleanup()

	origAttemptTimeout := logServiceConnectAttemptTimeout
	origFallbackDelay := logServiceConnectFallbackDelay
	logServiceConnectAttemptTimeout = time.Second
	logServiceConnectFallbackDelay = time.Second
	defer func() {
		logServiceConnectAttemptTimeout = origAttemptTimeout
		logServiceConnectFallbackDelay = origFallbackDelay
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	c, err := connectToLogServiceAddresses(
		ctx,
		"",
		[]string{hangingAddress},
		ClientConfig{MaxMessageSize: defaultMaxMessageSize},
		acquireLease,
	)
	require.Error(t, err)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, c)
}

func TestShardInfoReplicaAddressesKeepsLeaderFirst(t *testing.T) {
	addresses := shardInfoReplicaAddresses(ShardInfo{
		ReplicaID: 2,
		Replicas: map[uint64]string{
			1: "replica-1",
			2: "leader",
			3: "replica-3",
		},
	})
	require.Len(t, addresses, 3)
	assert.Equal(t, "leader", addresses[0])
	assert.ElementsMatch(t, []string{"leader", "replica-1", "replica-3"}, addresses)
}

func TestConnectToLogServiceAddressesClosesSuccessfulLosers(t *testing.T) {
	origConnect := connectToLogServiceAddressFn
	origFallbackDelay := logServiceConnectFallbackDelay
	logServiceConnectFallbackDelay = time.Millisecond
	defer func() {
		connectToLogServiceAddressFn = origConnect
		logServiceConnectFallbackDelay = origFallbackDelay
	}()

	called := make(chan string, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() {
		releaseOnce.Do(func() { close(release) })
	}
	ctx, cancel := context.WithCancel(context.Background())
	closeCount := 0
	var closeMu sync.Mutex
	finished := make(chan struct{})
	defer func() {
		releaseAll()
		cancel()
		select {
		case <-finished:
		case <-time.After(2 * time.Second):
			t.Error("timed out waiting for connection attempts to finish")
			<-finished
		}
	}()

	connectToLogServiceAddressFn = func(
		ctx context.Context,
		sid string,
		addr string,
		cfg ClientConfig,
		_ connectLeaseMode,
	) (*client, error) {
		called <- addr
		select {
		case <-release:
		case <-ctx.Done():
			select {
			case <-release:
			default:
				return nil, ctx.Err()
			}
		}
		return &client{
			client: &closeTrackingRPCClient{
				closeMu:    &closeMu,
				closeCount: &closeCount,
			},
		}, nil
	}

	done := make(chan *client, 1)
	errs := make(chan error, 1)
	go func() {
		defer close(finished)
		c, err := connectToLogServiceAddresses(
			ctx,
			"",
			[]string{"first", "second"},
			ClientConfig{},
			acquireLease,
		)
		if err != nil {
			errs <- err
			return
		}
		done <- c
	}()

	calledAddresses := []string{
		readCalledAddress(t, called),
		readCalledAddress(t, called),
	}
	assert.ElementsMatch(t, []string{"first", "second"}, calledAddresses)
	releaseAll()

	var c *client
	select {
	case c = <-done:
	case err := <-errs:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for connection result")
	}
	require.NotNil(t, c)

	require.Eventually(t, func() bool {
		closeMu.Lock()
		defer closeMu.Unlock()
		return closeCount == 1
	}, time.Second, 10*time.Millisecond)

	require.NoError(t, c.close())
	closeMu.Lock()
	assert.Equal(t, 2, closeCount)
	closeMu.Unlock()
}

func TestConnectToLogServiceAddressesDoesNotWaitForLoserClose(t *testing.T) {
	originalConnect, originalDelay := connectToLogServiceAddressFn, logServiceConnectFallbackDelay
	t.Cleanup(func() {
		connectToLogServiceAddressFn = originalConnect
		logServiceConnectFallbackDelay = originalDelay
	})
	logServiceConnectFallbackDelay = 10 * time.Millisecond
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	blocked, unblock := newReadBlockingCloseClient(t, &closeMu, &closed)
	connectToLogServiceAddressFn = func(ctx context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		if addr == "blocked" {
			<-ctx.Done()
			_ = blocked.Close()
			return nil, ctx.Err()
		}
		return &client{addr: addr, client: conn}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	c, err := connectToLogServiceAddresses(ctx, "", []string{"blocked", "healthy"}, ClientConfig{}, acquireLease)
	require.NoError(t, err)
	require.Equal(t, "healthy", c.addr)
	select {
	case <-blocked.started:
	case <-time.After(time.Second):
		t.Fatal("losing connection cleanup did not start")
	}
	unblock()
	select {
	case <-blocked.done:
	case <-time.After(time.Second):
		t.Fatal("losing connection cleanup did not complete")
	}
	require.NoError(t, c.close())
}

func TestSpeculativeClientsCloseIndependently(t *testing.T) {
	for _, operation := range []string{"connect", "read"} {
		t.Run(operation, func(t *testing.T) {
			original, delay := connectToLogServiceAddressFn, logServiceConnectFallbackDelay
			defer func() { connectToLogServiceAddressFn, logServiceConnectFallbackDelay = original, delay }()
			logServiceConnectFallbackDelay = time.Millisecond
			var mu sync.Mutex
			var closed int
			first, releaseFirst := newReadBlockingCloseClient(t, &mu, &closed)
			second, releaseSecond := newReadBlockingCloseClient(t, &mu, &closed)
			winner := &closeTrackingRPCClient{closeMu: &mu, closeCount: &closed}
			clients := map[string]*client{
				"first":  {addr: "first", client: first},
				"second": {addr: "second", client: second},
				"winner": {addr: "winner", client: winner},
			}
			gates := map[string]chan struct{}{
				"first": make(chan struct{}), "second": make(chan struct{}), "winner": make(chan struct{}),
			}
			defer func() {
				for _, gate := range gates {
					select {
					case <-gate:
					default:
						close(gate)
					}
				}
			}()
			started := make(chan string, len(clients))
			connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
				if operation == "connect" {
					started <- addr
					<-gates[addr]
				}
				return clients[addr], nil
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			result := make(chan *client, 1)
			go func() {
				if operation == "connect" {
					c, _ := connectToLogServiceAddresses(ctx, "", []string{"first", "second", "winner"}, ClientConfig{}, acquireLease)
					result <- c
					return
				}
				managed := &managedClient{}
				round := managed.readFromPeers(ctx, []string{"first", "second", "winner"}, nil, make(chan struct{}, 1),
					func(c *client, _ context.Context) (logReadResult, error) {
						started <- c.addr
						<-gates[c.addr]
						return logReadResult{lsn: 42}, nil
					})
				result <- round.winner.client
			}()
			for range len(clients) {
				readCalledAddress(t, started)
			}
			// Success can race cancellation after a winner is selected.
			close(gates["winner"])
			var selected *client
			select {
			case selected = <-result:
			case <-ctx.Done():
				t.Fatal("winner was not returned")
			}
			require.Same(t, clients["winner"], selected)
			close(gates["first"])
			select {
			case <-first.started:
			case <-ctx.Done():
				t.Fatal("first loser did not start closing")
			}
			close(gates["second"])
			select {
			case <-second.started:
			case <-ctx.Done():
				t.Fatal("second loser was blocked by the first close")
			}
			releaseSecond()
			releaseFirst()
			for _, done := range []<-chan struct{}{second.done, first.done} {
				select {
				case <-done:
				case <-ctx.Done():
					t.Fatal("loser close did not complete")
				}
			}
			mu.Lock()
			closedBeforeWinner := closed
			mu.Unlock()
			require.Equal(t, 2, closedBeforeWinner, "only losing clients must be closed")
			require.NoError(t, selected.close())
			mu.Lock()
			closedAfterWinner := closed
			mu.Unlock()
			require.Equal(t, 3, closedAfterWinner)
		})
	}
}

func TestFailedHandshakeCleanupDoesNotBlockHealthyPeer(t *testing.T) {
	for _, operation := range []string{"connect", "read"} {
		t.Run(operation, func(t *testing.T) {
			original := connectToLogServiceAddressFn
			defer func() { connectToLogServiceAddressFn = original }()
			var mu sync.Mutex
			var closed int
			blocked, unblock := newReadBlockingCloseClient(t, &mu, &closed)
			healthy := &closeTrackingRPCClient{closeMu: &mu, closeCount: &closed}
			connectToLogServiceAddressFn = func(_ context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
				if addr == "failed" {
					return &client{addr: addr, client: blocked}, errors.New("handshake failed")
				}
				return &client{addr: addr, client: healthy}, nil
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			var selected *client
			if operation == "connect" {
				var err error
				selected, err = connectToLogServiceAddresses(ctx, "", []string{"failed", "healthy"}, ClientConfig{}, acquireLease)
				require.NoError(t, err)
			} else {
				managed := &managedClient{}
				round := managed.readFromPeers(ctx, []string{"failed", "healthy"}, nil, make(chan struct{}, 1),
					func(_ *client, _ context.Context) (logReadResult, error) { return logReadResult{lsn: 42}, nil })
				require.Len(t, round.failures, 1)
				select {
				case <-round.failures[0].closed:
					t.Fatal("failed peer was reported closed before its transport closed")
				default:
				}
				selected = round.winner.client
			}
			require.NotNil(t, selected)
			require.Equal(t, "healthy", selected.addr)
			select {
			case <-blocked.started:
			case <-ctx.Done():
				t.Fatal("failed transport did not start closing")
			}
			unblock()
			select {
			case <-blocked.done:
			case <-ctx.Done():
				t.Fatal("failed transport did not finish closing")
			}
			require.NoError(t, selected.close())
			mu.Lock()
			count := closed
			mu.Unlock()
			require.Equal(t, 2, count)
		})
	}
}

func TestFailedHandshakeReturnsOwnedTransport(t *testing.T) {
	RunClientTest(t, false, nil, func(t *testing.T, s *Service, cfg ClientConfig, _ Client) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		cfg.LogShardID = 999
		partial, err := connectToLogServiceAddress(ctx, s.ID(), s.cfg.LogServiceServiceAddr(), cfg, preserveLease)
		require.Error(t, err)
		require.NotNil(t, partial, "the caller owns the transport after the handshake fails")
		require.NoError(t, partial.close())
	})
}

func TestConnectToLogServiceAddressesHedgesWithinShortDeadline(t *testing.T) {
	original := connectToLogServiceAddressFn
	t.Cleanup(func() { connectToLogServiceAddressFn = original })
	var closeMu sync.Mutex
	var closed int
	conn := &closeTrackingRPCClient{closeMu: &closeMu, closeCount: &closed}
	connectToLogServiceAddressFn = func(ctx context.Context, _, addr string, _ ClientConfig, _ connectLeaseMode) (*client, error) {
		if addr == "blocked" {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return &client{addr: addr, client: conn}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	c, err := connectToLogServiceAddresses(ctx, "", []string{"blocked", "healthy"}, ClientConfig{}, acquireLease)
	require.NoError(t, err)
	require.Equal(t, "healthy", c.addr)
	require.NoError(t, c.close())
}

func TestStopConnectFallbackTimer(t *testing.T) {
	stopConnectFallbackTimer(nil)

	timer := time.NewTimer(time.Hour)
	stopConnectFallbackTimer(timer)

	expired := time.NewTimer(time.Nanosecond)
	time.Sleep(time.Millisecond)
	stopConnectFallbackTimer(expired)
}

func readCalledAddress(t *testing.T, called <-chan string) string {
	t.Helper()
	select {
	case addr := <-called:
		return addr
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for connection attempt")
	}
	return ""
}

type closeTrackingRPCClient struct {
	closeMu    *sync.Mutex
	closeCount *int
}

type readErrorRPCClient struct {
	closeTrackingRPCClient
	err error
}

type readBlockingCloseClient struct {
	closeTrackingRPCClient
	started chan struct{}
	release chan struct{}
	done    chan struct{}
}

func newReadBlockingCloseClient(t *testing.T, mu *sync.Mutex, count *int) (*readBlockingCloseClient, func()) {
	t.Helper()
	blocked := &readBlockingCloseClient{
		closeTrackingRPCClient: closeTrackingRPCClient{closeMu: mu, closeCount: count},
		started:                make(chan struct{}), release: make(chan struct{}), done: make(chan struct{}),
	}
	var release sync.Once
	unblock := func() { release.Do(func() { close(blocked.release) }) }
	t.Cleanup(unblock)
	return blocked, unblock
}

func (c *readBlockingCloseClient) Close() error {
	close(c.started)
	<-c.release
	err := c.closeTrackingRPCClient.Close()
	close(c.done)
	return err
}

func (c *readErrorRPCClient) Send(context.Context, string, morpc.Message) (*morpc.Future, error) {
	return nil, c.err
}

func (c *closeTrackingRPCClient) Send(context.Context, string, morpc.Message) (*morpc.Future, error) {
	return nil, errors.New("unexpected send")
}

func (c *closeTrackingRPCClient) NewStream(context.Context, string, bool) (morpc.Stream, error) {
	return nil, errors.New("unexpected stream")
}

func (c *closeTrackingRPCClient) Ping(context.Context, string) error {
	return errors.New("unexpected ping")
}

func (c *closeTrackingRPCClient) Close() error {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	*c.closeCount++
	return nil
}

func (c *closeTrackingRPCClient) CloseBackend() error {
	return nil
}

// The proxy keeps forwarding requests but drops responses after CONNECT has
// succeeded. This models a blackholed established connection: APPEND may
// commit even though its caller cannot learn the result.
func startDroppingResponseProxy(t *testing.T, target string) (string, *atomic.Bool, func()) {
	t.Helper()
	address, drop, cleanup, _ := startDroppingResponseProxyWithDial(t, target, net.DialTimeout)
	return address, drop, cleanup
}

func startDroppingResponseProxyWithDial(
	t *testing.T,
	target string,
	dial func(string, string, time.Duration) (net.Conn, error),
) (string, *atomic.Bool, func(), <-chan struct{}) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var drop atomic.Bool
	var wg sync.WaitGroup
	var mu sync.Mutex
	connections := make(map[net.Conn]struct{})
	registrationClosed := make(chan struct{})
	closing := false
	register := func(clientConn, serverConn net.Conn) bool {
		mu.Lock()
		defer mu.Unlock()
		if closing {
			return false
		}
		connections[clientConn] = struct{}{}
		connections[serverConn] = struct{}{}
		return true
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			clientConn, err := listener.Accept()
			if err != nil {
				return
			}
			serverConn, err := dial("tcp", target, time.Second)
			if err != nil {
				clientConn.Close()
				continue
			}
			if !register(clientConn, serverConn) {
				clientConn.Close()
				serverConn.Close()
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() {
					mu.Lock()
					delete(connections, clientConn)
					delete(connections, serverConn)
					mu.Unlock()
				}()
				defer clientConn.Close()
				defer serverConn.Close()
				forwardDone := make(chan struct{})
				go func() {
					_, _ = io.Copy(serverConn, clientConn)
					close(forwardDone)
				}()
				buf := make([]byte, 64*1024)
				for {
					n, err := serverConn.Read(buf)
					if err != nil {
						break
					}
					if !drop.Load() {
						if _, err := clientConn.Write(buf[:n]); err != nil {
							break
						}
					}
				}
				clientConn.Close()
				serverConn.Close()
				<-forwardDone
			}()
		}
	}()
	cleanup := func() {
		listener.Close()
		mu.Lock()
		closing = true
		close(registrationClosed)
		for conn := range connections {
			conn.Close()
		}
		mu.Unlock()
		wg.Wait()
	}
	return listener.Addr().String(), &drop, cleanup, registrationClosed
}

func TestDroppingResponseProxyCleanupClosesLateDial(t *testing.T) {
	proxyConn, peerConn := net.Pipe()
	dialEntered := make(chan struct{})
	releaseDial := make(chan struct{})
	address, _, cleanup, registrationClosed := startDroppingResponseProxyWithDial(
		t, "unused",
		func(network, address string, timeout time.Duration) (net.Conn, error) {
			close(dialEntered)
			<-releaseDial
			return proxyConn, nil
		})
	var cleanupOnce sync.Once
	doCleanup := func() { cleanupOnce.Do(cleanup) }
	defer doCleanup()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDial) }) }
	defer release()
	defer proxyConn.Close()
	defer peerConn.Close()

	clientConn, err := net.DialTimeout("tcp", address, time.Second)
	require.NoError(t, err)
	defer clientConn.Close()
	select {
	case <-dialEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not start dialing the target")
	}
	cleanupDone := make(chan struct{})
	go func() {
		doCleanup()
		close(cleanupDone)
	}()
	select {
	case <-registrationClosed:
	case <-time.After(5 * time.Second):
		t.Fatal("proxy cleanup did not close connection registration")
	}
	release()
	select {
	case <-cleanupDone:
	case <-time.After(5 * time.Second):
		t.Fatal("proxy cleanup did not close the late dial connection")
	}
}

func TestReadRetriesBlackholedEstablishedConnection(t *testing.T) {
	RunClientTest(t, false, nil, func(t *testing.T, s *Service, cfg ClientConfig, healthy Client) {
		address, drop, cleanup := startDroppingResponseProxy(t, s.cfg.LogServiceServiceAddr())
		defer cleanup()
		cfg.ServiceAddresses = []string{address}
		cfg.DiscoveryAddress = ""
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		throughProxy, err := NewClient(ctx, s.ID(), cfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, throughProxy.Close()) }()

		record := healthy.GetLogRecord(8)
		copy(record.Data[12:], "read1234")
		lsn, err := healthy.Append(ctx, record)
		require.NoError(t, err)
		_, _, err = throughProxy.Read(ctx, lsn, 1<<20)
		require.NoError(t, err, "the established connection is healthy before isolation")

		throughProxy.(*managedClient).cfg.ServiceAddresses = []string{s.cfg.LogServiceServiceAddr()}
		drop.Store(true)
		started := time.Now()
		records, _, err := throughProxy.Read(ctx, lsn, 1<<20)
		require.NoError(t, err)
		require.Less(t, time.Since(started), 3*defaultLogServiceReadAttemptTimeout)
		require.NoError(t, ctx.Err())
		found := false
		for _, got := range records {
			if got.Lsn == lsn {
				require.Equal(t, record.Data, got.Data)
				found = true
			}
		}
		require.True(t, found, "the acknowledged record must be returned after failover")
	})
}

func TestGetTruncatedLsnRetriesBlackholedEstablishedConnection(t *testing.T) {
	RunClientTest(t, false, nil, func(t *testing.T, s *Service, cfg ClientConfig, healthy Client) {
		address, drop, cleanup := startDroppingResponseProxy(t, s.cfg.LogServiceServiceAddr())
		defer cleanup()
		cfg.ServiceAddresses = []string{address}
		cfg.DiscoveryAddress = ""
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		throughProxy, err := NewClient(ctx, s.ID(), cfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, throughProxy.Close()) }()

		record := healthy.GetLogRecord(8)
		lsn, err := healthy.Append(ctx, record)
		require.NoError(t, err)
		require.NoError(t, healthy.Truncate(ctx, lsn))
		expected, err := healthy.GetTruncatedLsn(ctx)
		require.NoError(t, err)
		initial, err := throughProxy.GetTruncatedLsn(ctx)
		require.NoError(t, err)
		require.Equal(t, expected, initial, "the established connection is healthy before isolation")

		throughProxy.(*managedClient).cfg.ServiceAddresses = []string{s.cfg.LogServiceServiceAddr()}
		drop.Store(true)
		started := time.Now()
		got, err := throughProxy.GetTruncatedLsn(ctx)
		require.NoError(t, err)
		require.Equal(t, expected, got)
		require.Less(t, time.Since(started), 3*defaultLogServiceReadAttemptTimeout)
		require.NoError(t, ctx.Err())

		// A short caller deadline must end a blackholed request without
		// turning the child-attempt retry into an unbounded loop.
		drop.Store(false)
		cfg.ServiceAddresses = []string{address}
		shortClient, err := NewClient(ctx, s.ID(), cfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, shortClient.Close()) }()
		_, err = shortClient.GetTruncatedLsn(ctx)
		require.NoError(t, err)
		drop.Store(true)
		shortCtx, shortCancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer shortCancel()
		_, err = shortClient.GetTruncatedLsn(shortCtx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestAppendBlackholedResponseReturnsUnknownBeforeCallerDeadline(t *testing.T) {
	RunClientTest(t, false, nil, func(t *testing.T, s *Service, cfg ClientConfig, healthy Client) {
		address, drop, cleanup := startDroppingResponseProxy(t, s.cfg.LogServiceServiceAddr())
		defer cleanup()
		cfg.ServiceAddresses = []string{address}
		cfg.DiscoveryAddress = ""
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		throughProxy, err := NewClient(ctx, s.ID(), cfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, throughProxy.Close()) }()
		// After the unknown result, the next request may choose a live address.
		throughProxy.(*managedClient).cfg.ServiceAddresses = []string{s.cfg.LogServiceServiceAddr()}
		drop.Store(true)

		record := throughProxy.GetLogRecord(8)
		copy(record.Data[12:], "first123")
		started := time.Now()
		_, err = throughProxy.Append(ctx, record)
		require.Error(t, err)
		// The socket can first finish an idle read window and then one full
		// request window. Both together must leave room to reconcile before
		// the outer attempt deadline.
		require.Less(t, time.Since(started), 3*defaultLogServiceBackendReadTimeout)
		require.NoError(t, ctx.Err(), "the outer attempt still has time to reconcile")

		records, _, err := healthy.Read(ctx, 1, 1<<20)
		require.NoError(t, err)
		committed := 0
		for _, got := range records {
			if bytes.Equal(got.Data, record.Data) {
				committed++
			}
		}
		require.Equal(t, 1, committed, "the client must not silently replay an ambiguous Append")

		next := throughProxy.GetLogRecord(8)
		copy(next.Data[12:], "next4567")
		_, err = throughProxy.Append(ctx, next)
		require.NoError(t, err)
	})
}

func startHangingTCPServer(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() {
					assert.NoError(t, conn.Close())
				}()
				<-done
			}()
		}
	}()

	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			assert.NoError(t, ln.Close())
			close(done)
			wg.Wait()
		})
	}
	return ln.Addr().String(), cleanup
}

func TestClientGetTSOTimestamp(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		v, err := c.GetTSOTimestamp(ctx, 100)
		require.NoError(t, err)
		assert.Equal(t, uint64(1), v)

		v, err = c.GetTSOTimestamp(ctx, 1000)
		require.NoError(t, err)
		assert.Equal(t, uint64(101), v)

		v, err = c.GetTSOTimestamp(ctx, 100)
		require.NoError(t, err)
		assert.Equal(t, uint64(1101), v)
	}
	RunClientTest(t, false, nil, fn)
}

func TestClientUpdateLeaseholderID(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		rec := c.GetLogRecord(16)
		rand.Read(rec.Payload())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*2)
		defer cancel()
		lsn, err := c.Append(ctx, rec)
		require.NoError(t, err)
		assert.Equal(t, uint64(4), lsn)
		firstLSN := lsn

		var newLeaseholderID uint64 = 922
		err = c.UpdateLeaseholderID(ctx, newLeaseholderID)
		require.NoError(t, err)

		_, err = c.Append(ctx, rec)
		require.Error(t, err)

		c.(*managedClient).cfg.TNReplicaID = newLeaseholderID
		rec = c.GetLogRecord(16)
		lsn, err = c.Append(ctx, rec)
		require.NoError(t, err)
		assert.Greater(t, lsn, firstLSN)
	}
	RunClientTest(t, false, nil, fn)
}

func TestClientAppend(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		rec := c.GetLogRecord(16)
		rand.Read(rec.Payload())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		lsn, err := c.Append(ctx, rec)
		require.NoError(t, err)
		assert.Equal(t, uint64(4), lsn)

		lsn, err = c.Append(ctx, rec)
		require.NoError(t, err)
		assert.Equal(t, uint64(5), lsn)

		walClient, err := NewClient(ctx, s.ID(), cfg)
		require.NoError(t, err)
		defer walClient.Close()
		lsn, err = walClient.(*managedClient).AppendWAL(ctx, rec)
		require.NoError(t, err)
		assert.Greater(t, lsn, uint64(5))
	}
	RunClientTest(t, false, nil, fn)
}

// FIXME: actually enforce allowed allocation
func TestClientAppendAlloc(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		rec := c.GetLogRecord(16)
		rand.Read(rec.Payload())
		ac := testing.AllocsPerRun(1000, func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
			defer cancel()
			_, err := c.Append(ctx, rec)
			require.NoError(t, err)
		})
		testLogger.Info(fmt.Sprintf("ac: %f", ac))
	}
	RunClientTest(t, false, nil, fn)
}

func TestClientRead(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		rec := c.GetLogRecord(16)
		rand.Read(rec.Payload())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		lsn, err := c.Append(ctx, rec)
		require.NoError(t, err)
		assert.Equal(t, uint64(4), lsn)

		rec2 := c.GetLogRecord(16)
		rand.Read(rec2.Payload())
		lsn, err = c.Append(ctx, rec2)
		require.NoError(t, err)
		assert.Equal(t, uint64(5), lsn)

		// FIXME: returned records should contain correct Index value
		recs, lsn, err := c.Read(ctx, 4, math.MaxUint64)
		require.NoError(t, err)
		assert.Equal(t, uint64(4), lsn)
		require.Equal(t, 2, len(recs))
		assert.Equal(t, rec.Data, recs[0].Data)
		assert.Equal(t, rec2.Data, recs[1].Data)

		_, _, err = c.Read(ctx, 6, math.MaxUint64)
		assert.True(t, errors.Is(err, dragonboat.ErrInvalidRange))
	}
	RunClientTest(t, false, nil, fn)
}

func TestClientReadLsn(t *testing.T) {
	orig := defaultLogDBMaxLogFileSize
	defaultLogDBMaxLogFileSize = 500
	defaultArchiverEnabled = true
	defer func() {
		defaultArchiverEnabled = false
		defaultLogDBMaxLogFileSize = orig
	}()
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()
		var lsn uint64
		for i := 0; i < 50; i++ {
			rec := c.GetLogRecord(16)
			n, err := rand.Read(rec.Payload())
			assert.Equal(t, n, 16)
			assert.NoError(t, err)
			lsn, err = c.Append(ctx, rec)
			require.NoError(t, err)
			assert.Equal(t, uint64(4+i), lsn)
		}
		searchTime := time.Now()
		for i := 0; i < 50; i++ {
			rec := c.GetLogRecord(16)
			n, err := rand.Read(rec.Payload())
			assert.Equal(t, n, 16)
			assert.NoError(t, err)
			lsn, err = c.Append(ctx, rec)
			require.NoError(t, err)
			assert.Equal(t, uint64(54+i), lsn)
		}

		// cannot read lsn by the ts
		readLsn, err := c.ReadLsn(ctx, time.Now())
		require.Error(t, err)
		assert.Equal(t, uint64(0), readLsn)

		opts := dragonboat.SnapshotOption{
			OverrideCompactionOverhead: true,
			CompactionIndex:            lsn - 1,
		}
		_, err = s.store.nh.SyncRequestSnapshot(ctx, 1, opts)
		assert.NoError(t, err)

		timeout := time.NewTimer(time.Second * 5)
		defer timeout.Stop()
		tick := time.NewTicker(time.Millisecond * 10)
		defer tick.Stop()
	FOR:
		for {
			select {
			case <-timeout.C:
				panic("the lsn is not valid")

			case <-tick.C:
				lsn, err = c.ReadLsn(ctx, searchTime)
				if err == nil && lsn != 0 {
					t.Logf("lsn is %d", lsn)
					break FOR
				}
			}
		}

		ents, lsn1, err := c.Read(ctx, lsn-10, math.MaxUint64)
		require.NoError(t, err)
		require.NotEqual(t, 0, len(ents))
		require.Equal(t, lsn-10, lsn1)
	}
	RunClientTest(t, false, nil, fn)
}

func TestClientTruncate(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		rec := c.GetLogRecord(16)
		rand.Read(rec.Payload())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		lsn, err := c.Append(ctx, rec)
		require.NoError(t, err)
		assert.Equal(t, uint64(4), lsn)

		require.NoError(t, c.Truncate(ctx, 4))
		lsn, err = c.GetTruncatedLsn(ctx)
		assert.NoError(t, err)
		assert.Equal(t, Lsn(4), lsn)

		err = c.Truncate(ctx, 3)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidTruncateLsn))
	}
	RunClientTest(t, false, nil, fn)
}

func TestReadOnlyClientRejectWriteRequests(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		rec := c.GetLogRecord(16)
		rand.Read(rec.Payload())
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := c.Append(ctx, rec)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
		err = c.Truncate(ctx, 4)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))

		psn, dsn, err := c.GetWALTruncate(ctx)
		require.NoError(t, err)
		writeCfg := cfg
		writeCfg.ReadOnly = false
		writer, err := NewClient(ctx, "", writeCfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, writer.Close()) }()
		lsn, err := writer.Append(ctx, rec)
		require.NoError(t, err)
		err = c.TruncateWAL(ctx, lsn, dsn+1)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
		gotPSN, gotDSN, err := c.GetWALTruncate(ctx)
		require.NoError(t, err)
		require.Equal(t, psn, gotPSN)
		require.Equal(t, dsn, gotDSN)
	}
	RunClientTest(t, true, nil, fn)
}

func TestClientSendWithMsgSize(t *testing.T) {
	cFn := func(readOnly bool, svcAddress ...string) ClientConfig {
		var addr string
		if len(svcAddress) > 0 {
			addr = svcAddress[0]
		}
		return ClientConfig{
			ReadOnly:         readOnly,
			LogShardID:       1,
			TNReplicaID:      2,
			ServiceAddresses: []string{addr},
			MaxMessageSize:   getTestServerMaxMsgSize(),
		}
	}

	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		rec := c.GetLogRecord(getTestServerMaxMsgSize() + 80)
		rand.Read(rec.Payload())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		// client only writes message whose size less than 190
		_, err := c.Append(ctx, rec)
		require.Error(t, err)
	}
	RunClientTest(t, false, cFn, fn)
}

func TestServerReceiveWithMsgSize(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		rec := c.GetLogRecord(16)
		rand.Read(rec.Payload())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := c.Append(ctx, rec)
		require.NoError(t, err)

		rec = c.GetLogRecord(defaultMaxMessageSize + 20)
		rand.Read(rec.Payload())
		ctx, cancel = context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err = c.Append(ctx, rec)
		require.Error(t, err)
	}
	RunClientTest(t, false, nil, fn)
}

func TestClientGetLatestLsn(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		rec := c.GetLogRecord(16)
		rand.Read(rec.Payload())
		appendFn := func(j int) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
			defer cancel()
			lsn, err := c.Append(ctx, rec)
			require.NoError(t, err)
			assert.Equal(t, uint64(4+j), lsn)
		}
		for i := 0; i < 10; i++ {
			appendFn(i)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
		defer cancel()
		lsn, err := c.GetLatestLsn(ctx)
		assert.NoError(t, err)
		assert.Equal(t, Lsn(13), lsn)
	}
	RunClientTest(t, false, nil, fn)
}

func TestClientRequiredLsn(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		rec := c.GetLogRecord(16)
		rand.Read(rec.Payload())
		appendFn := func(j int) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
			defer cancel()
			lsn, err := c.Append(ctx, rec)
			require.NoError(t, err)
			assert.Equal(t, uint64(4+j), lsn)
		}
		for i := 0; i < 10; i++ {
			appendFn(i)
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
		defer cancel()
		require.NoError(t, c.SetRequiredLsn(ctx, 8))
		lsn, err := c.GetRequiredLsn(ctx)
		assert.NoError(t, err)
		assert.Equal(t, Lsn(8), lsn)

		err = c.SetRequiredLsn(ctx, 100)
		assert.NoError(t, err)
		lsn, err = c.GetRequiredLsn(ctx)
		assert.NoError(t, err)
		assert.Equal(t, Lsn(100), lsn)
	}
	RunClientTest(t, false, nil, fn)
}

func TestClientConditionalRequiredLsnReset(t *testing.T) {
	RunClientTest(t, false, nil, func(t *testing.T, _ *Service, _ ClientConfig, c Client) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		leaderID, term, err := c.(StandbyClient).GetLeaderState(ctx)
		require.NoError(t, err)
		require.NotZero(t, leaderID)
		require.NotZero(t, term)
		require.NoError(t, c.SetRequiredLsn(ctx, 100))
		lsn, revision, owner, err := c.GetRequiredLsnState(ctx)
		require.NoError(t, err)
		require.Equal(t, Lsn(100), lsn)
		require.Zero(t, owner)
		require.NoError(t, c.ClaimRequiredLsn(ctx, lsn, revision, 11, term, leaderID))
		require.NoError(t, c.SetRequiredLsnIfCurrent(ctx, 0, 100, revision+1, 11))
		lsn, revision, owner, err = c.GetRequiredLsnState(ctx)
		require.NoError(t, err)
		require.Zero(t, lsn)
		require.Equal(t, uint64(11), owner)
		require.NoError(t, c.ClaimRequiredLsn(ctx, 0, revision, 22, term, leaderID))
		require.Error(t, c.SetRequiredLsnIfCurrent(ctx, 500, 0, revision, 11))
		require.NoError(t, c.SetRequiredLsnIfCurrent(ctx, 1, 0, revision+1, 22))
		require.Error(t, c.SetRequiredLsn(ctx, 500))
		got, err := c.GetRequiredLsn(ctx)
		require.NoError(t, err)
		require.Equal(t, Lsn(1), got)
	})
}

func TestManagedLSNOperationsLeaveIsolatedEstablishedConnection(t *testing.T) {
	RunClientTest(t, false, nil, func(t *testing.T, _ *Service, cfg ClientConfig, _ Client) {
		operations := []struct {
			name string
			call func(context.Context, Client) error
		}{
			{"latest", func(ctx context.Context, c Client) error {
				_, err := c.GetLatestLsn(ctx)
				return err
			}},
			{"required", func(ctx context.Context, c Client) error {
				_, err := c.GetRequiredLsn(ctx)
				return err
			}},
			{"set required", func(ctx context.Context, c Client) error {
				return c.SetRequiredLsn(ctx, 100)
			}},
		}
		// The group joins all proxy/client lifetimes before the shared
		// logservice is closed by RunClientTest.
		t.Run("operations", func(t *testing.T) {
			for _, operation := range operations {
				t.Run(operation.name, func(t *testing.T) {
					t.Parallel()
					address, drop, cleanup := startDroppingResponseProxy(t, cfg.ServiceAddresses[0])
					defer cleanup()
					proxyCfg := cfg
					proxyCfg.ServiceAddresses = []string{address}
					ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
					defer cancel()
					client, err := NewClient(ctx, "", proxyCfg)
					require.NoError(t, err)
					defer client.Close()
					_, err = client.GetRequiredLsn(ctx)
					require.NoError(t, err)
					drop.Store(true)
					client.(*managedClient).cfg.ServiceAddresses = cfg.ServiceAddresses
					start := time.Now()
					require.NoError(t, operation.call(ctx, client))
					require.Less(t, time.Since(start), 15*time.Second)
					require.NoError(t, ctx.Err())
				})
			}
		})
	})
}

func TestClientGetLeaderID(t *testing.T) {
	fn := func(t *testing.T, s *Service, cfg ClientConfig, c Client) {
		sc := c.(StandbyClient)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
		defer cancel()
		leaderID, err := sc.GetLeaderID(ctx) // return the max index
		assert.NoError(t, err)
		assert.Equal(t, uint64(2), leaderID)
		stateLeaderID, term, err := sc.GetLeaderState(ctx)
		assert.NoError(t, err)
		assert.Equal(t, leaderID, stateLeaderID)
		assert.NotZero(t, term)
	}
	RunClientTest(t, false, nil, fn)
}
