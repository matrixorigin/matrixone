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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/lni/dragonboat/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

func TestNewClientDiscoveryHonorsContextCancellation(t *testing.T) {
	for _, tc := range []struct {
		name string
		tls  bool
	}{
		{name: "silent RPC"},
		{name: "silent TLS handshake", tls: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testNewClientDiscoveryCancellation(t, tc.tls)
		})
	}
}

func testNewClientDiscoveryCancellation(t *testing.T, useTLS bool) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	stop := make(chan struct{})
	t.Cleanup(func() {
		close(stop)
		listener.Close()
	})
	accepted := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			close(accepted)
			<-stop
			conn.Close()
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if useTLS {
		ctx = SetBackendOptions(ctx, morpc.WithBackendGoettyOptions(goetty.WithSessionTLS(&tls.Config{
			// The peer never sends a certificate; only handshake cancellation is tested.
			InsecureSkipVerify: true,
		})))
	}
	type result struct {
		client Client
		err    error
	}
	resultCh := make(chan result, 1)
	go func() {
		client, err := NewClient(ctx, "", ClientConfig{
			LogShardID: 1, TNReplicaID: 1,
			DiscoveryAddress: listener.Addr().String(),
		})
		resultCh <- result{client: client, err: err}
	}()
	select {
	case <-accepted:
	case got := <-resultCh:
		if got.client != nil {
			got.client.Close()
		}
		t.Fatalf("discovery returned before the stalled connection was accepted: %v", got.err)
	case <-time.After(3 * time.Second):
		t.Fatal("discovery did not connect to the stalled listener")
	}
	start := time.Now()
	cancel()
	select {
	case got := <-resultCh:
		if got.client != nil {
			defer got.client.Close()
		}
		require.True(t, errors.Is(got.err, context.Canceled), "got %v", got.err)
		require.Less(t, time.Since(start), 300*time.Millisecond)
	case <-time.After(300 * time.Millisecond):
		t.Fatal("discovery did not stop promptly after cancellation")
	}
}

func TestShardDiscoveryHonorsCancellationDuringReconnect(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	certificate := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, certificate, certificate, &key.PublicKey, key)
	require.NoError(t, err)
	setup, cancelSetup := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelSetup()
	setupDeadline, _ := setup.Deadline()
	listen := func() *net.TCPListener {
		listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		require.NoError(t, err)
		t.Cleanup(func() { listener.Close() })
		require.NoError(t, listener.SetDeadline(setupDeadline))
		return listener
	}
	accept := func(listener *net.TCPListener) *net.TCPConn {
		conn, err := listener.AcceptTCP()
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		require.NoError(t, conn.SetReadDeadline(setupDeadline))
		return conn
	}
	serverTLS := &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	acceptTLS := func(listener *net.TCPListener) *tls.Conn {
		conn := tls.Server(accept(listener), serverTLS)
		require.NoError(t, conn.HandshakeContext(setup))
		return conn
	}
	queryPeer, idlePeer := listen(), listen()
	queryAddress := queryPeer.Addr().String()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx = SetBackendOptions(ctx,
		morpc.WithBackendConnectTimeout(10*time.Second),
		morpc.WithBackendGoettyOptions(goetty.WithSessionTLS(&tls.Config{
			// The ephemeral certificate is only used by this loopback test.
			InsecureSkipVerify: true,
		})))
	// Both backends belong to discovery's client. Keeping the query on one
	// connection lets the other reconnect without failing the pending RPC.
	ctx = SetClientOptions(ctx, morpc.WithClientInitBackends(
		[]string{queryAddress, idlePeer.Addr().String()}, []int{1, 1},
	))
	returned := make(chan struct{})
	var discoveryErr error
	t.Cleanup(func() {
		select {
		case <-returned:
		case <-time.After(5 * time.Second):
			t.Error("discovery did not exit after closing the test connections")
		}
	})
	go func() {
		defer close(returned)
		_, _, discoveryErr = getShardInfoWithContext(ctx, "", queryAddress, 1, true)
	}()

	query := acceptTLS(queryPeer)
	idle := acceptTLS(idlePeer)
	var firstByte [1]byte
	_, err = query.Read(firstByte[:])
	require.NoError(t, err, "discovery must send its request before the idle connection drops")
	require.NoError(t, idle.NetConn().Close())
	stalled := accept(idlePeer)
	_, err = stalled.Read(firstByte[:])
	require.NoError(t, err, "the reconnect must start its TLS handshake")
	select {
	case <-returned:
		t.Fatalf("discovery returned before cancellation: %v", discoveryErr)
	default:
	}

	cancel()
	select {
	case <-returned:
		require.ErrorIs(t, discoveryErr, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("discovery waited for the stalled reconnect after cancellation")
	}
}

func TestGetShardInfo(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		testServiceAddress := s.cfg.LogServiceServiceAddr()
		done := false
		for i := 0; i < 1000; i++ {
			si, ok, err := GetShardInfo("", testServiceAddress, 1)
			if err != nil || !ok {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			done = true
			require.NoError(t, err)
			assert.True(t, ok)
			assert.Equal(t, uint64(1), si.ReplicaID)
			addr, ok := si.Replicas[si.ReplicaID]
			assert.True(t, ok)
			assert.Equal(t, testServiceAddress, addr)
			break
		}
		if !done {
			t.Fatalf("failed to get shard info")
		}
		_, ok, err := GetShardInfo("", testServiceAddress, 2)
		require.Equal(t, dragonboat.ErrShardNotFound, err)
		assert.False(t, ok)
	}
	runServiceTest(t, false, true, fn)
}

// TestGetShardInfo_LeaderAddressEmptyReturnsNotReady guards the discovery
// semantics of GetShardInfo after Service.getShardInfo was changed to keep
// membership entries whose owning store's gossip metadata has not yet been
// delivered (ServiceAddress == ""). The membership self-check needs those
// entries in the raw response so the ID set is authoritative, but
// GetShardInfo's callers must
// still see "leader unknown" in that state — otherwise they would dial an
// empty leader address.
func TestGetShardInfo_LeaderAddressEmptyReturnsNotReady(t *testing.T) {
	orig := queryShardInfoRawFn
	defer func() { queryShardInfoRawFn = orig }()
	queryShardInfoRawFn = func(
		ctx context.Context,
		sid string,
		address string,
		shardID uint64,
		includeExpiredReplicaAddresses bool,
		excludeHardDownReplicaAddresses bool,
	) (pb.ShardInfoQueryResult, bool, error) {
		assert.False(t, includeExpiredReplicaAddresses)
		assert.True(t, excludeHardDownReplicaAddresses)
		return pb.ShardInfoQueryResult{
			ShardID:  shardID,
			LeaderID: 1,
			Replicas: map[uint64]pb.ReplicaInfo{
				1: {UUID: "uuid-1", ServiceAddress: ""}, // leader's meta not propagated yet
				2: {UUID: "uuid-2", ServiceAddress: "10.0.0.2:1"},
			},
		}, true, nil
	}

	_, ok, err := GetShardInfo("", "doesnt-matter", 3)
	require.NoError(t, err)
	assert.False(t, ok,
		"leader entry without a resolved address must be treated as leader-unknown")
}

func TestGetShardInfo_NoLeaderReturnsNotReady(t *testing.T) {
	orig := queryShardInfoRawFn
	defer func() { queryShardInfoRawFn = orig }()
	queryShardInfoRawFn = func(
		ctx context.Context,
		sid string,
		address string,
		shardID uint64,
		includeExpiredReplicaAddresses bool,
		excludeHardDownReplicaAddresses bool,
	) (pb.ShardInfoQueryResult, bool, error) {
		assert.False(t, includeExpiredReplicaAddresses)
		assert.True(t, excludeHardDownReplicaAddresses)
		return pb.ShardInfoQueryResult{
			ShardID:  shardID,
			LeaderID: 0,
			Replicas: map[uint64]pb.ReplicaInfo{
				1: {UUID: "uuid-1", ServiceAddress: "10.0.0.1:1"},
				2: {UUID: "uuid-2", ServiceAddress: "10.0.0.2:1"},
			},
		}, true, nil
	}

	_, ok, err := GetShardInfo("", "doesnt-matter", 3)
	require.NoError(t, err)
	assert.False(t, ok, "LeaderID == 0 means no or unknown leader")
}

// TestGetShardInfo_OmitsUnreachableFollowers makes sure address-less
// follower entries do not leak into the addresses GetShardInfo's callers
// iterate to reach the raft shard.
func TestGetShardInfo_OmitsUnreachableFollowers(t *testing.T) {
	orig := queryShardInfoRawFn
	defer func() { queryShardInfoRawFn = orig }()
	queryShardInfoRawFn = func(
		ctx context.Context,
		sid string,
		address string,
		shardID uint64,
		includeExpiredReplicaAddresses bool,
		excludeHardDownReplicaAddresses bool,
	) (pb.ShardInfoQueryResult, bool, error) {
		assert.False(t, includeExpiredReplicaAddresses)
		assert.True(t, excludeHardDownReplicaAddresses)
		return pb.ShardInfoQueryResult{
			ShardID:  shardID,
			LeaderID: 1,
			Replicas: map[uint64]pb.ReplicaInfo{
				1: {UUID: "uuid-1", ServiceAddress: "10.0.0.1:1"},
				2: {UUID: "uuid-2", ServiceAddress: ""}, // follower meta not propagated
				3: {UUID: "uuid-3", ServiceAddress: "10.0.0.3:1"},
			},
		}, true, nil
	}

	info, ok, err := GetShardInfo("", "doesnt-matter", 3)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "10.0.0.1:1", info.Replicas[1])
	assert.Equal(t, "10.0.0.3:1", info.Replicas[3])
	_, follower2Present := info.Replicas[2]
	assert.False(t, follower2Present,
		"follower entry without a resolved address must be omitted from Replicas")
}

func TestGetShardInfoExcludesHardDownReplicaAddressesByDefault(t *testing.T) {
	orig := queryShardInfoRawFn
	defer func() { queryShardInfoRawFn = orig }()
	queryShardInfoRawFn = func(
		ctx context.Context,
		sid string,
		address string,
		shardID uint64,
		includeExpiredReplicaAddresses bool,
		excludeHardDownReplicaAddresses bool,
	) (pb.ShardInfoQueryResult, bool, error) {
		assert.False(t, includeExpiredReplicaAddresses)
		assert.True(t, excludeHardDownReplicaAddresses)
		return pb.ShardInfoQueryResult{
			ShardID:  shardID,
			LeaderID: 1,
			Replicas: map[uint64]pb.ReplicaInfo{
				1: {UUID: "uuid-1", ServiceAddress: "10.0.0.1:1"},
			},
		}, true, nil
	}

	info, ok, err := GetShardInfo("", "doesnt-matter", 3)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "10.0.0.1:1", info.Replicas[1])
}

func TestGetShardInfoDoesNotDropTransientLeaderCandidate(t *testing.T) {
	orig := queryShardInfoRawFn
	defer func() { queryShardInfoRawFn = orig }()
	queryShardInfoRawFn = func(
		ctx context.Context,
		sid string,
		address string,
		shardID uint64,
		includeExpiredReplicaAddresses bool,
		excludeHardDownReplicaAddresses bool,
	) (pb.ShardInfoQueryResult, bool, error) {
		assert.False(t, includeExpiredReplicaAddresses)
		assert.True(t, excludeHardDownReplicaAddresses)
		return pb.ShardInfoQueryResult{
			ShardID:  shardID,
			LeaderID: 1,
			Replicas: map[uint64]pb.ReplicaInfo{
				1: {UUID: "suspect-leader", ServiceAddress: "10.0.0.1:1"},
				2: {UUID: "alive-follower", ServiceAddress: "10.0.0.2:1"},
			},
		}, true, nil
	}

	info, ok, err := GetShardInfo("", "doesnt-matter", 3)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, uint64(1), info.ReplicaID)
	assert.Equal(t, "10.0.0.1:1", info.Replicas[1])
}

func TestGetShardInfoCanDisableHardDownReplicaAddressFiltering(t *testing.T) {
	orig := queryShardInfoRawFn
	defer func() { queryShardInfoRawFn = orig }()
	queryShardInfoRawFn = func(
		ctx context.Context,
		sid string,
		address string,
		shardID uint64,
		includeExpiredReplicaAddresses bool,
		excludeHardDownReplicaAddresses bool,
	) (pb.ShardInfoQueryResult, bool, error) {
		assert.False(t, includeExpiredReplicaAddresses)
		assert.False(t, excludeHardDownReplicaAddresses)
		return pb.ShardInfoQueryResult{
			ShardID:  shardID,
			LeaderID: 1,
			Replicas: map[uint64]pb.ReplicaInfo{
				1: {UUID: "uuid-1", ServiceAddress: "10.0.0.1:1"},
			},
		}, true, nil
	}

	info, ok, err := GetShardInfo("", "doesnt-matter", 3, false)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "10.0.0.1:1", info.Replicas[1])
}

// TestGetShardInfo_StaleDeadLeaderFallsBackToSurvivingFollowers reproduces the
// stale-leader window: gossip still reports the old leader id while memberlist
// has already marked that node hard-down. The server-side filter drops the dead
// leader from Replicas, so GetShardInfo must fall back to the surviving
// follower addresses instead of returning ok=false.
func TestGetShardInfo_StaleDeadLeaderFallsBackToSurvivingFollowers(t *testing.T) {
	orig := queryShardInfoRawFn
	defer func() { queryShardInfoRawFn = orig }()
	queryShardInfoRawFn = func(
		ctx context.Context,
		sid string,
		address string,
		shardID uint64,
		includeExpiredReplicaAddresses bool,
		excludeHardDownReplicaAddresses bool,
	) (pb.ShardInfoQueryResult, bool, error) {
		assert.False(t, includeExpiredReplicaAddresses)
		assert.True(t, excludeHardDownReplicaAddresses)
		return pb.ShardInfoQueryResult{
			ShardID:  shardID,
			LeaderID: 1, // stale leader — hard-down, filtered out server-side
			Replicas: map[uint64]pb.ReplicaInfo{
				// replica 1 (leader) is absent because the server dropped it
				2: {UUID: "uuid-2", ServiceAddress: "10.0.0.2:1"},
				3: {UUID: "uuid-3", ServiceAddress: "10.0.0.3:1"},
			},
		}, true, nil
	}

	info, ok, err := GetShardInfo("", "doesnt-matter", 3)
	require.NoError(t, err)
	require.True(t, ok, "stale dead leader with live followers must return ok=true")
	assert.NotZero(t, info.ReplicaID)
	assert.Equal(t, "10.0.0.2:1", info.Replicas[2])
	assert.Equal(t, "10.0.0.3:1", info.Replicas[3])
	// The stale leader must not appear.
	_, leaderPresent := info.Replicas[1]
	assert.False(t, leaderPresent)
}

func TestGetShardInfo_StaleExpiredLeaderFallsBackToSurvivingFollowers(t *testing.T) {
	orig := queryShardInfoRawFn
	defer func() { queryShardInfoRawFn = orig }()
	queryShardInfoRawFn = func(
		ctx context.Context,
		sid string,
		address string,
		shardID uint64,
		includeExpiredReplicaAddresses bool,
		excludeHardDownReplicaAddresses bool,
	) (pb.ShardInfoQueryResult, bool, error) {
		assert.False(t, includeExpiredReplicaAddresses)
		assert.True(t, excludeHardDownReplicaAddresses)
		return pb.ShardInfoQueryResult{
			ShardID:  shardID,
			LeaderID: 1, // stale leader, filtered out by HAKeeper expiry
			Replicas: map[uint64]pb.ReplicaInfo{
				2: {UUID: "uuid-2", ServiceAddress: "10.0.0.2:1"},
			},
		}, true, nil
	}

	info, ok, err := GetShardInfo("", "doesnt-matter", 3)
	require.NoError(t, err)
	require.True(t, ok, "stale expired leader with live followers must return ok=true")
	assert.Equal(t, "10.0.0.2:1", info.Replicas[2])
	_, leaderPresent := info.Replicas[1]
	assert.False(t, leaderPresent)
}

func TestGetShardMembership_EmptyReply(t *testing.T) {
	original := queryShardInfoRawFn
	t.Cleanup(func() { queryShardInfoRawFn = original })
	view := pb.ShardInfoQueryResult{ShardID: 1, Epoch: 3, Replicas: map[uint64]pb.ReplicaInfo{}}
	queryShardInfoRawFn = func(context.Context, string, string, uint64, bool, bool) (pb.ShardInfoQueryResult, bool, error) {
		return view, true, nil
	}
	members, epoch, ok, err := getShardMembership(t.Context(), "", "peer", 1)
	require.NoError(t, err)
	require.False(t, ok)
	require.Zero(t, epoch)
	require.Empty(t, members)

	// A member without a resolved service address is still a known member.
	view.Replicas[11] = pb.ReplicaInfo{UUID: "store"}
	members, epoch, ok, err = getShardMembership(t.Context(), "", "peer", 1)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, view.Epoch, epoch)
	require.Equal(t, map[uint64]string{11: ""}, members)
}

func TestGetShardMembership_IncludesExpiredReplicaAddresses(t *testing.T) {
	orig := queryShardInfoRawFn
	defer func() { queryShardInfoRawFn = orig }()
	queryShardInfoRawFn = func(
		ctx context.Context,
		sid string,
		address string,
		shardID uint64,
		includeExpiredReplicaAddresses bool,
		excludeHardDownReplicaAddresses bool,
	) (pb.ShardInfoQueryResult, bool, error) {
		assert.True(t, includeExpiredReplicaAddresses)
		assert.False(t, excludeHardDownReplicaAddresses)
		return pb.ShardInfoQueryResult{
			ShardID: shardID, Epoch: 7,
			Replicas: map[uint64]pb.ReplicaInfo{
				1: {UUID: "uuid-1", ServiceAddress: "10.0.0.1:1"},
				2: {UUID: "uuid-2", ServiceAddress: "10.0.0.2:1"},
			},
		}, true, nil
	}

	members, epoch, ok, err := getShardMembership(context.Background(), "", "doesnt-matter", 3)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(7), epoch)
	assert.Equal(t, "10.0.0.1:1", members[1])
	assert.Equal(t, "10.0.0.2:1", members[2])
}

func TestServiceGetShardInfoOmitsExpiredReplicasByDefault(t *testing.T) {
	orig := getCheckerStateForShardInfo
	defer func() { getCheckerStateForShardInfo = orig }()

	runServiceTest(t, false, true, func(t *testing.T, s *Service) {
		var info pb.ShardInfoQueryResult
		var ok bool
		for i := 0; i < 1000; i++ {
			info, ok = s.getShardInfo(context.Background(), 1, true, true)
			if ok {
				if _, present := info.Replicas[1]; present {
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		require.True(t, ok)
		_, present := info.Replicas[1]
		require.True(t, present)

		getCheckerStateForShardInfo = func(ctx context.Context, l *store) (*pb.CheckerState, error) {
			return &pb.CheckerState{
				Tick: 100000,
				LogState: pb.LogState{
					Stores: map[string]pb.LogStoreInfo{
						s.ID(): {Tick: 0},
					},
				},
			}, nil
		}

		info, ok = s.getShardInfo(context.Background(), 1, false, true)
		require.True(t, ok)
		assert.Empty(t, info.Replicas, "default discovery should omit known-expired replicas")

		info, ok = s.getShardInfo(context.Background(), 1, true, true)
		require.True(t, ok)
		replica, ok := info.Replicas[1]
		require.True(t, ok)
		assert.Equal(t, s.cfg.LogServiceServiceAddr(), replica.ServiceAddress)
	})
}

func TestIsHardDownReplica(t *testing.T) {
	registry := &testNodeHostRegistry{
		states: map[string]string{
			"alive":   dragonboat.NodeHostStateAlive,
			"suspect": dragonboat.NodeHostStateSuspect,
			"dead":    dragonboat.NodeHostStateDead,
			"left":    dragonboat.NodeHostStateLeft,
			"unknown": dragonboat.NodeHostStateUnknown,
		},
	}

	assert.False(t, isHardDownReplica(registry, "alive"))
	assert.False(t, isHardDownReplica(registry, "suspect"))
	assert.True(t, isHardDownReplica(registry, "dead"))
	assert.True(t, isHardDownReplica(registry, "left"))
	assert.False(t, isHardDownReplica(registry, "unknown"))
	assert.False(t, isHardDownReplica(registry, "missing"))
}

type testNodeHostRegistry struct {
	states map[string]string
}

func (r *testNodeHostRegistry) NumOfShards() int {
	return 0
}

func (r *testNodeHostRegistry) GetMeta(string) ([]byte, bool) {
	return nil, false
}

func (r *testNodeHostRegistry) GetNodeHostState(nhID string) (string, time.Time, bool) {
	state, ok := r.states[nhID]
	return state, time.Time{}, ok
}

func (r *testNodeHostRegistry) GetShardInfo(uint64) (dragonboat.ShardView, bool) {
	return dragonboat.ShardView{}, false
}

func TestIsExpiredLogStoreInState(t *testing.T) {
	cfg := hakeeper.Config{
		TickPerSecond:   10,
		LogStoreTimeout: 5 * time.Second,
	}
	state := &pb.CheckerState{
		Tick: 100,
		LogState: pb.LogState{
			Stores: map[string]pb.LogStoreInfo{
				"expired": {Tick: 49},
				"live":    {Tick: 50},
			},
		},
	}

	assert.True(t, isExpiredLogStoreInState(cfg, state, "expired"))
	assert.False(t, isExpiredLogStoreInState(cfg, state, "live"))
	assert.False(t, isExpiredLogStoreInState(cfg, state, "unknown"))
	assert.False(t, isExpiredLogStoreInState(cfg, nil, "expired"))
}

func TestGetExpiredLogStoreStateFailsOpenBeforeGetShardInfoDeadline(t *testing.T) {
	orig := getCheckerStateForShardInfo
	defer func() { getCheckerStateForShardInfo = orig }()

	deadlineC := make(chan time.Duration, 1)
	getCheckerStateForShardInfo = func(ctx context.Context, l *store) (*pb.CheckerState, error) {
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		deadlineC <- time.Until(deadline)
		<-ctx.Done()
		return nil, ctx.Err()
	}

	ctx, cancel := context.WithTimeoutCause(
		context.Background(),
		time.Second,
		moerr.CauseGetShardInfo,
	)
	defer cancel()

	start := time.Now()
	state := (&Service{store: &store{}}).getExpiredLogStoreState(ctx, false)
	elapsed := time.Since(start)

	require.Nil(t, state)
	assert.Less(t, elapsed, 500*time.Millisecond)
	assert.LessOrEqual(t, <-deadlineC, getShardInfoCheckerStateTimeout)
}
