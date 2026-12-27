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
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/lni/dragonboat/v4"
	"github.com/lni/goutils/leaktest"
	"github.com/lni/vfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
)

func TestHAKeeperClientConfigIsValidated(t *testing.T) {
	cfg := HAKeeperClientConfig{}
	cc1, err := NewCNHAKeeperClient(context.TODO(), "", cfg)
	assert.Nil(t, cc1)
	assert.Error(t, err)
	cc2, err := NewTNHAKeeperClient(context.TODO(), "", cfg)
	assert.Nil(t, cc2)
	assert.Error(t, err)
	cc3, err := NewLogHAKeeperClient(context.TODO(), "", cfg)
	assert.Nil(t, cc3)
	assert.Error(t, err)
}

func TestHAKeeperClientConstructorsRejectContextWithoutDeadline(t *testing.T) {
	original := newHAKeeperClientFunc
	newHAKeeperClientFunc = func(
		context.Context,
		string,
		HAKeeperClientConfig,
	) (*hakeeperClient, error) {
		t.Fatal("constructor must not dial without a context deadline")
		return nil, nil
	}
	defer func() {
		newHAKeeperClientFunc = original
	}()

	cfg := HAKeeperClientConfig{}
	tests := []struct {
		name string
		fn   func(context.Context, string, HAKeeperClientConfig) (any, error)
	}{
		{
			name: "cluster",
			fn: func(ctx context.Context, sid string, cfg HAKeeperClientConfig) (any, error) {
				return NewClusterHAKeeperClient(ctx, sid, cfg)
			},
		},
		{
			name: "cn",
			fn: func(ctx context.Context, sid string, cfg HAKeeperClientConfig) (any, error) {
				return NewCNHAKeeperClient(ctx, sid, cfg)
			},
		},
		{
			name: "tn",
			fn: func(ctx context.Context, sid string, cfg HAKeeperClientConfig) (any, error) {
				return NewTNHAKeeperClient(ctx, sid, cfg)
			},
		},
		{
			name: "log",
			fn: func(ctx context.Context, sid string, cfg HAKeeperClientConfig) (any, error) {
				return NewLogHAKeeperClient(ctx, sid, cfg)
			},
		},
		{
			name: "proxy",
			fn: func(ctx context.Context, sid string, cfg HAKeeperClientConfig) (any, error) {
				return NewProxyHAKeeperClient(ctx, sid, cfg)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := tt.fn(context.TODO(), "", cfg)
			require.Nil(t, c)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
		})
	}
}

func TestHAKeeperClientsCanBeCreated(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c1, err := NewCNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		assert.NoError(t, c1.Close())
		c2, err := NewTNHAKeeperClient(ctx, "", cfg)
		assert.NoError(t, err)
		assert.NoError(t, c2.Close())
		c3, err := NewLogHAKeeperClient(ctx, "", cfg)
		assert.NoError(t, err)
		assert.NoError(t, c3.Close())
	}
	runServiceTest(t, true, true, fn)
}

func TestAllocateIDByKeyWithRequestID(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		proceedHAKeeperToRunning(t, s.store)
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		client, err := NewCNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, client.Close())
		}()

		managed := client.(*managedHAKeeperClient)
		firstID, err := managed.AllocateIDByKeyWithRequestID(ctx, "bootstrap", 1, "cn-1")
		require.NoError(t, err)
		secondID, err := managed.AllocateIDByKeyWithRequestID(ctx, "bootstrap", 1, "cn-1")
		require.NoError(t, err)
		require.Equal(t, firstID, secondID)
	}
	runServiceTest(t, true, true, fn)
}

func TestHAKeeperClientMethodsRejectContextWithoutDeadline(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		cnClient, err := NewCNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, cnClient.Close())
		}()
		tnClient, err := NewTNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, tnClient.Close())
		}()
		logClient, err := NewLogHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, logClient.Close())
		}()
		proxyClient, err := NewProxyHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, proxyClient.Close())
		}()

		tests := []struct {
			name string
			fn   func(context.Context) error
		}{
			{
				name: "CheckLogServiceHealth",
				fn:   cnClient.CheckLogServiceHealth,
			},
			{
				name: "GetClusterDetails",
				fn: func(ctx context.Context) error {
					_, err := cnClient.GetClusterDetails(ctx)
					return err
				},
			},
			{
				name: "GetClusterState",
				fn: func(ctx context.Context) error {
					_, err := cnClient.GetClusterState(ctx)
					return err
				},
			},
			{
				name: "AllocateID",
				fn: func(ctx context.Context) error {
					_, err := cnClient.AllocateID(ctx)
					return err
				},
			},
			{
				name: "AllocateIDByKey",
				fn: func(ctx context.Context) error {
					_, err := cnClient.AllocateIDByKey(ctx, "test-key")
					return err
				},
			},
			{
				name: "AllocateIDByKeyWithBatch",
				fn: func(ctx context.Context) error {
					_, err := cnClient.AllocateIDByKeyWithBatch(ctx, "test-key-batch", 2)
					return err
				},
			},
			{
				name: "SendCNHeartbeat",
				fn: func(ctx context.Context) error {
					_, err := cnClient.SendCNHeartbeat(ctx, pb.CNStoreHeartbeat{})
					return err
				},
			},
			{
				name: "UpdateNonVotingReplicaNum",
				fn: func(ctx context.Context) error {
					return cnClient.UpdateNonVotingReplicaNum(ctx, 1)
				},
			},
			{
				name: "UpdateNonVotingLocality",
				fn: func(ctx context.Context) error {
					return cnClient.UpdateNonVotingLocality(ctx, pb.Locality{})
				},
			},
			{
				name: "GetBackupData",
				fn: func(ctx context.Context) error {
					_, err := cnClient.GetBackupData(ctx)
					return err
				},
			},
			{
				name: "SendTNHeartbeat",
				fn: func(ctx context.Context) error {
					_, err := tnClient.SendTNHeartbeat(ctx, pb.TNStoreHeartbeat{})
					return err
				},
			},
			{
				name: "SendLogHeartbeat",
				fn: func(ctx context.Context) error {
					_, err := logClient.SendLogHeartbeat(ctx, pb.LogStoreHeartbeat{})
					return err
				},
			},
			{
				name: "GetCNState",
				fn: func(ctx context.Context) error {
					_, err := proxyClient.GetCNState(ctx)
					return err
				},
			},
			{
				name: "UpdateCNLabel",
				fn: func(ctx context.Context) error {
					return proxyClient.UpdateCNLabel(ctx, pb.CNStoreLabel{})
				},
			},
			{
				name: "UpdateCNWorkState",
				fn: func(ctx context.Context) error {
					return proxyClient.UpdateCNWorkState(ctx, pb.CNWorkState{})
				},
			},
			{
				name: "PatchCNStore",
				fn: func(ctx context.Context) error {
					return proxyClient.PatchCNStore(ctx, pb.CNStateLabel{})
				},
			},
			{
				name: "DeleteCNStore",
				fn: func(ctx context.Context) error {
					return proxyClient.DeleteCNStore(ctx, pb.DeleteCNStore{})
				},
			},
			{
				name: "SendProxyHeartbeat",
				fn: func(ctx context.Context) error {
					_, err := proxyClient.SendProxyHeartbeat(ctx, pb.ProxyHeartbeat{})
					return err
				},
			},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				require.NotPanics(t, func() {
					err := tt.fn(context.Background())
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
				})
			})
		}
	}
	runServiceTest(t, true, true, fn)
}

func TestHAKeeperClientsCanBeCreatedWithRetry(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		c := NewLogHAKeeperClientWithRetry(context.Background(), "", cfg)
		assert.NoError(t, c.Close())
	}
	runServiceTest(t, true, true, fn)
}

func TestHAKeeperClientCanNotConnectToNonHAKeeperNode(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := NewCNHAKeeperClient(ctx, "", cfg)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoHAKeeper))
		_, err = NewTNHAKeeperClient(ctx, "", cfg)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoHAKeeper))
		_, err = NewLogHAKeeperClient(ctx, "", cfg)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoHAKeeper))
	}
	runServiceTest(t, false, true, fn)
}

func TestHAKeeperClientConnectByReverseProxy(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		testServiceAddress := s.cfg.LogServiceServiceAddr()
		done := false
		for i := 0; i < 1000; i++ {
			si, ok, err := GetShardInfo("", testServiceAddress, hakeeper.DefaultHAKeeperShardID)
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
		// now shard info can be queried
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{"localhost:53033"}, // obvious not reachable
			DiscoveryAddress: testServiceAddress,
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		c, err := NewLogHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c.Close())
		}()

		hb := s.store.getHeartbeatMessage()
		cb, err := c.SendLogHeartbeat(ctx, hb)
		require.NoError(t, err)
		assert.Equal(t, 0, len(cb.Commands))

		sc := pb.ScheduleCommand{
			UUID:        s.ID(),
			ServiceType: pb.TNService,
			ShutdownStore: &pb.ShutdownStore{
				StoreID: "hello world",
			},
		}
		require.NoError(t, s.store.addScheduleCommands(ctx, 0, []pb.ScheduleCommand{sc}))
		cb, err = c.SendLogHeartbeat(ctx, hb)
		require.NoError(t, err)
		require.Equal(t, 1, len(cb.Commands))
		require.Equal(t, sc, cb.Commands[0])
	}
	runServiceTest(t, true, true, fn)
}

func TestHAKeeperClientSendCNHeartbeat(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c1, err := NewCNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c1.Close())
		}()

		// should be transparently handled
		cc := c1.(*managedHAKeeperClient)
		assert.NoError(t, cc.mu.client.close())
		cc.mu.client = nil

		hb := pb.CNStoreHeartbeat{
			UUID:           s.ID(),
			ServiceAddress: "addr1",
			CommitID:       "c123",
		}
		_, err = c1.SendCNHeartbeat(ctx, hb)
		require.NoError(t, err)

		c2, err := NewTNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c2.Close())
		}()

		// should be transparently handled
		cc = c2.(*managedHAKeeperClient)
		assert.NoError(t, cc.mu.client.close())
		cc.mu.client = nil

		hb2 := pb.TNStoreHeartbeat{
			UUID:                 s.ID(),
			ServiceAddress:       "addr2",
			LogtailServerAddress: "addr3",
		}
		cb, err := c2.SendTNHeartbeat(ctx, hb2)
		require.NoError(t, err)
		assert.Equal(t, 0, len(cb.Commands))

		// should be transparently handled
		cc = c1.(*managedHAKeeperClient)
		assert.NoError(t, cc.mu.client.close())
		cc.mu.client = nil

		cd, err := c1.GetClusterDetails(ctx)
		require.NoError(t, err)
		cn := pb.CNStore{
			UUID:           s.ID(),
			ServiceAddress: "addr1",
			WorkState:      metadata.WorkState_Working,
			UpTime:         cd.CNStores[0].UpTime,
			CommitID:       hb.CommitID,
		}
		tn := pb.TNStore{
			UUID:                 s.ID(),
			ServiceAddress:       "addr2",
			LogtailServerAddress: "addr3",
		}
		assert.Equal(t, []pb.CNStore{cn}, cd.CNStores)
		assert.Equal(t, []pb.TNStore{tn}, cd.TNStores)
	}
	runServiceTest(t, true, true, fn)
}

func TestGCReaderRegistrationRPC(t *testing.T) {
	runServiceTest(t, true, true, func(t *testing.T, s *Service) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		c, err := NewCNHAKeeperClient(ctx, "", HAKeeperClientConfig{ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()}})
		require.NoError(t, err)
		defer func() { require.NoError(t, c.Close()) }()
		details, err := c.GetClusterDetails(ctx)
		require.NoError(t, err)
		require.NotNil(t, details.GCReaders)
		r := pb.GCReader{CNID: s.ID(), Generation: uuid.NewString(), QueryAddress: "query"}
		reg := pb.GCReaderUpdate{Action: pb.RegisterGCReader, Reader: r, Revision: details.GCReaders.Revision}
		require.NoError(t, c.UpdateGCReader(ctx, reg))
		details, err = c.GetClusterDetails(ctx)
		require.NoError(t, err)
		require.Equal(t, r, details.GCReaders.Readers[r.Generation])
		require.NoError(t, c.UpdateGCReader(ctx, pb.GCReaderUpdate{Action: pb.DrainGCReader, Reader: r}))
		require.ErrorIs(t, c.UpdateGCReader(ctx, reg), ErrGCReaderRegistryChanged)
		require.Error(t, c.UpdateGCReader(ctx, pb.GCReaderUpdate{}))
	})
}

func TestHAKeeperClientSendTNHeartbeat(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c, err := NewTNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c.Close())
		}()
		hb := pb.TNStoreHeartbeat{
			UUID: s.ID(),
		}
		cb, err := c.SendTNHeartbeat(ctx, hb)
		require.NoError(t, err)
		assert.Equal(t, 0, len(cb.Commands))

		sc := pb.ScheduleCommand{
			UUID:        s.ID(),
			ServiceType: pb.TNService,
			ShutdownStore: &pb.ShutdownStore{
				StoreID: "hello world",
			},
		}
		require.NoError(t, s.store.addScheduleCommands(ctx, 0, []pb.ScheduleCommand{sc}))
		cb, err = c.SendTNHeartbeat(ctx, hb)
		require.NoError(t, err)
		require.Equal(t, 1, len(cb.Commands))
		require.Equal(t, sc, cb.Commands[0])
	}
	runServiceTest(t, true, true, fn)
}

func TestHAKeeperClientSendLogHeartbeat(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c, err := NewLogHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c.Close())
		}()

		// should be transparently handled
		cc := c.(*managedHAKeeperClient)
		assert.NoError(t, cc.mu.client.close())
		cc.mu.client = nil

		hb := s.store.getHeartbeatMessage()
		cb, err := c.SendLogHeartbeat(ctx, hb)
		require.NoError(t, err)
		assert.Equal(t, 0, len(cb.Commands))

		sc := pb.ScheduleCommand{
			UUID:        s.ID(),
			ServiceType: pb.TNService,
			ShutdownStore: &pb.ShutdownStore{
				StoreID: "hello world",
			},
		}
		require.NoError(t, s.store.addScheduleCommands(ctx, 0, []pb.ScheduleCommand{sc}))
		cb, err = c.SendLogHeartbeat(ctx, hb)
		require.NoError(t, err)
		require.Equal(t, 1, len(cb.Commands))
		require.Equal(t, sc, cb.Commands[0])
	}
	runServiceTest(t, true, true, fn)
}

func testNotHAKeeperErrorIsHandled(t *testing.T, fn func(*testing.T, *managedHAKeeperClient)) {
	defer leaktest.AfterTest(t)()
	cfg1 := DefaultConfig()
	cfg1.UUID = uuid.New().String()
	cfg1.FS = vfs.NewStrictMem()
	cfg1.DeploymentID = 1
	cfg1.RTTMillisecond = 5
	cfg1.DataDir = "data-1"
	cfg1.LogServicePort = 9002
	cfg1.RaftPort = 9000
	cfg1.GossipPort = 9001
	cfg1.GossipSeedAddresses = []string{"127.0.0.1:9011"}
	cfg1.DisableWorkers = true
	cfg2 := DefaultConfig()
	cfg2.UUID = uuid.New().String()
	cfg2.FS = vfs.NewStrictMem()
	cfg2.DeploymentID = 1
	cfg2.RTTMillisecond = 5
	cfg2.DataDir = "data-2"
	cfg2.LogServicePort = 9012
	cfg2.RaftPort = 9010
	cfg2.GossipPort = 9011
	cfg2.GossipSeedAddresses = []string{"127.0.0.1:9001"}
	cfg2.DisableWorkers = true

	rt := runtime.ServiceRuntime("")
	runtime.SetupServiceBasedRuntime("", rt)
	runtime.SetupServiceBasedRuntime(cfg1.UUID, rt)
	runtime.SetupServiceBasedRuntime(cfg2.UUID, rt)

	service1, err := NewService(cfg1,
		newFS(),
		nil,
		WithBackendFilter(func(msg morpc.Message, backendAddr string) bool {
			return true
		}),
	)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, service1.Close())
	}()
	service2, err := NewService(cfg2,
		newFS(),
		nil,
		WithBackendFilter(func(msg morpc.Message, backendAddr string) bool {
			return true
		}),
	)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, service2.Close())
	}()
	// service2 is HAKeeper
	peers := make(map[uint64]dragonboat.Target)
	peers[1] = service2.ID()
	assert.NoError(t, service2.store.startHAKeeperReplica(1, peers, false))
	// manually construct a HAKeeper client that is connected to service1
	pool := &sync.Pool{}
	pool.New = func() interface{} {
		return &RPCRequest{pool: pool}
	}
	respPool := &sync.Pool{}
	respPool.New = func() interface{} {
		return &RPCResponse{pool: respPool}
	}
	cfg := HAKeeperClientConfig{
		ServiceAddresses: []string{cfg1.LogServiceServiceAddr(), cfg2.LogServiceServiceAddr()},
	}
	c := &hakeeperClient{
		cfg:      cfg,
		pool:     pool,
		respPool: respPool,
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	cc, err := getRPCClient(
		ctx,
		"",
		cfg1.LogServiceServiceAddr(),
		c.respPool,
		defaultMaxMessageSize,
		false,
		0,
	)
	require.NoError(t, err)
	c.addr = cfg1.LogServiceServiceAddr()
	c.client = cc
	client := &managedHAKeeperClient{cfg: cfg}
	client.mu.client = c
	defer func() {
		require.NoError(t, client.Close())
	}()
	fn(t, client)
}

func TestGetClusterDetailsWhenNotConnectedToHAKeeper(t *testing.T) {
	fn := func(t *testing.T, c *managedHAKeeperClient) {
		oldc := c.mu.client
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := c.GetClusterDetails(ctx)
		require.NoError(t, err)
		require.True(t, oldc != c.mu.client)
	}
	testNotHAKeeperErrorIsHandled(t, fn)
}

func TestSendCNHeartbeatWhenNotConnectedToHAKeeper(t *testing.T) {
	fn := func(t *testing.T, c *managedHAKeeperClient) {
		oldc := c.mu.client
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := c.SendCNHeartbeat(ctx, pb.CNStoreHeartbeat{})
		require.NoError(t, err)
		require.True(t, oldc != c.mu.client)
	}
	testNotHAKeeperErrorIsHandled(t, fn)
}

func TestSendTNHeartbeatWhenNotConnectedToHAKeeper(t *testing.T) {
	fn := func(t *testing.T, c *managedHAKeeperClient) {
		oldc := c.mu.client
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := c.SendTNHeartbeat(ctx, pb.TNStoreHeartbeat{})
		require.NoError(t, err)
		require.True(t, oldc != c.mu.client)
	}
	testNotHAKeeperErrorIsHandled(t, fn)
}

func TestSendLogHeartbeatWhenNotConnectedToHAKeeper(t *testing.T) {
	fn := func(t *testing.T, c *managedHAKeeperClient) {
		oldc := c.mu.client
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := c.SendLogHeartbeat(ctx, pb.LogStoreHeartbeat{})
		require.NoError(t, err)
		require.True(t, oldc != c.mu.client)
	}
	testNotHAKeeperErrorIsHandled(t, fn)
}

func TestHAKeeperClientUpdateCNLabel(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c1, err := NewProxyHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		c2, err := NewCNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c1.Close())
			assert.NoError(t, c2.Close())
		}()

		label := pb.CNStoreLabel{
			UUID: s.ID(),
			Labels: map[string]metadata.LabelList{
				"account": {Labels: []string{"a", "b"}},
				"role":    {Labels: []string{"1", "2"}},
			},
		}
		err = c1.UpdateCNLabel(ctx, label)
		require.Error(t, err)

		hb := pb.CNStoreHeartbeat{
			UUID:           s.ID(),
			ServiceAddress: "addr1",
		}
		_, err = c2.SendCNHeartbeat(ctx, hb)
		require.NoError(t, err)

		label = pb.CNStoreLabel{
			UUID: s.ID(),
			Labels: map[string]metadata.LabelList{
				"account": {Labels: []string{"a", "b"}},
				"role":    {Labels: []string{"1", "2"}},
			},
		}
		err = c1.UpdateCNLabel(ctx, label)
		require.NoError(t, err)

		state, err := c1.GetClusterState(ctx)
		info, ok1 := state.CNState.Stores[s.ID()]
		assert.True(t, ok1)
		labels1, ok2 := info.Labels["account"]
		assert.True(t, ok2)
		assert.Equal(t, labels1.Labels, []string{"a", "b"})
		labels2, ok3 := info.Labels["role"]
		assert.True(t, ok3)
		assert.Equal(t, labels2.Labels, []string{"1", "2"})
		require.NoError(t, err)

		label = pb.CNStoreLabel{
			UUID: s.ID(),
			Labels: map[string]metadata.LabelList{
				"account": {Labels: []string{"a", "b"}},
			},
		}
		err = c1.UpdateCNLabel(ctx, label)
		require.NoError(t, err)

		state, err = c1.GetClusterState(ctx)
		require.NoError(t, err)
		info, ok1 = state.CNState.Stores[s.ID()]
		assert.True(t, ok1)
		labels1, ok2 = info.Labels["account"]
		assert.True(t, ok2)
		assert.Equal(t, labels1.Labels, []string{"a", "b"})
		_, ok3 = info.Labels["role"]
		assert.False(t, ok3)
	}
	runServiceTest(t, true, true, fn)
}

func TestAllocateIDError(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c, err := NewCNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c.Close())
		}()
		// inject bad address to make the client fail
		inner := c.(*managedHAKeeperClient)
		inner.mu.client.addr = "127.0.0.1:12345"

		_, err = c.AllocateID(ctx)
		require.Error(t, err)
	}
	runServiceTest(t, true, true, fn)
}

func TestAllocateBatchIDError(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c, err := NewCNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c.Close())
		}()
		// inject bad address to make the client fail
		inner := c.(*managedHAKeeperClient)
		inner.mu.client.addr = "127.0.0.1:12345"

		_, err = c.AllocateIDByKeyWithBatch(ctx, "x", 2)
		require.Error(t, err)
	}
	runServiceTest(t, true, true, fn)
}

func TestNormalizeHAKeeperClientError(t *testing.T) {
	ctx := context.Background()

	err := normalizeHAKeeperClientError(ctx, io.EOF)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF))

	err = normalizeHAKeeperClientError(ctx, net.ErrClosed)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF))

	err = normalizeHAKeeperClientError(ctx, context.DeadlineExceeded)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestPrepareClientLockedNormalizesInitialConnectionError(t *testing.T) {
	original := newHAKeeperClientFunc
	newHAKeeperClientFunc = func(
		context.Context,
		string,
		HAKeeperClientConfig,
	) (*hakeeperClient, error) {
		return nil, net.ErrClosed
	}
	defer func() {
		newHAKeeperClientFunc = original
	}()

	c := &managedHAKeeperClient{}
	_, err := c.getPreparedClient(context.Background())
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF))
}

func TestNewManagedHAKeeperClientNormalizesInitialConnectionError(t *testing.T) {
	original := newHAKeeperClientFunc
	newHAKeeperClientFunc = func(
		context.Context,
		string,
		HAKeeperClientConfig,
	) (*hakeeperClient, error) {
		return nil, net.ErrClosed
	}
	defer func() {
		newHAKeeperClientFunc = original
	}()

	_, err := newManagedHAKeeperClient(context.Background(), "", HAKeeperClientConfig{})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF))
}

func TestHAKeeperClientRetryableError(t *testing.T) {
	c := &managedHAKeeperClient{}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"eof", io.EOF, true},
		{"unexpected_eof", io.ErrUnexpectedEOF, true},
		{"typed_unexpected_eof", moerr.NewUnexpectedEOF(context.Background(), io.EOF.Error()), true},
		{"native_reset", syscall.ECONNRESET, true},
		{"wrapped_reset", fmt.Errorf("transport: %w", &net.OpError{Op: "read", Net: "tcp4", Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET}}), true},
		{"backend_create_timeout", morpc.ErrBackendCreateTimeout, false},
		{"wrapped_backend_create_timeout", fmt.Errorf("backend: %w", morpc.ErrBackendCreateTimeout), false},
		{"typed_backend_closed", moerr.NewBackendClosedNoCtx(), true},
		{"typed_backend_cannot_connect", moerr.NewBackendCannotConnectNoCtx(), true},
		{"typed_reset", moerr.NewConnectionResetNoCtx(), true},
		{"wrapped_typed_reset", fmt.Errorf("transport: %w", moerr.NewConnectionResetNoCtx()), true},
		{"terminal_closed", moerr.NewClientClosedNoCtx(), false},
		{"no_available_backend", moerr.NewNoAvailableBackendNoCtx(), false},
		{"reset_text", errors.New("connection reset by peer"), false},
		{"broken_pipe", &net.OpError{Op: "write", Net: "tcp4", Err: syscall.EPIPE}, false},
		{"canceled", context.Canceled, false},
		{"canceled_with_reset", errors.Join(context.Canceled, syscall.ECONNRESET), false},
		{"deadline", context.DeadlineExceeded, false},
		{"application", moerr.NewInvalidInputNoCtx("permanent error"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, c.isRetryableError(tc.err))
		})
	}
}

func TestAllocateIDRetriesPrepareClientError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"closed", net.ErrClosed},
		{"wrapped_reset", &net.OpError{Op: "read", Net: "tcp4", Err: syscall.ECONNRESET}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			originalNew := newHAKeeperClientFunc
			originalSend := sendCNAllocateIDFunc
			defer func() {
				newHAKeeperClientFunc = originalNew
				sendCNAllocateIDFunc = originalSend
			}()

			attempts := 0
			newHAKeeperClientFunc = func(
				context.Context,
				string,
				HAKeeperClientConfig,
			) (*hakeeperClient, error) {
				attempts++
				if attempts == 1 {
					return nil, tc.err
				}
				return &hakeeperClient{}, nil
			}

			sendCalls := 0
			sendCNAllocateIDFunc = func(
				_ *hakeeperClient,
				_ context.Context,
				key string,
				batch uint64,
			) (uint64, error) {
				sendCalls++
				require.Empty(t, key)
				require.Equal(t, uint64(2), batch)
				return 42, nil
			}

			c := &managedHAKeeperClient{
				cfg: HAKeeperClientConfig{AllocateIDBatch: 2},
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			firstID, err := c.AllocateID(ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(42), firstID)
			require.Equal(t, 2, attempts)
			require.Equal(t, 1, sendCalls)
		})
	}
}

func TestAllocateIDRetriesPrepareClientErrorUntilContextDone(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"closed", net.ErrClosed},
		{"wrapped_reset", &net.OpError{Op: "read", Net: "tcp4", Err: syscall.ECONNRESET}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				originalNew := newHAKeeperClientFunc
				originalRetryInterval := hakeeperClientRetryInterval
				defer func() {
					newHAKeeperClientFunc = originalNew
					hakeeperClientRetryInterval = originalRetryInterval
				}()

				attempts := 0
				newHAKeeperClientFunc = func(
					context.Context,
					string,
					HAKeeperClientConfig,
				) (*hakeeperClient, error) {
					attempts++
					return nil, tc.err
				}
				hakeeperClientRetryInterval = 20 * time.Millisecond

				c := &managedHAKeeperClient{
					cfg: HAKeeperClientConfig{AllocateIDBatch: 2},
				}
				ctx, cancel := context.WithTimeout(context.Background(), 55*time.Millisecond)
				defer cancel()

				_, err := c.AllocateID(ctx)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, 3, attempts)
			})
		})
	}
}

func TestAllocateIDRetriesTransportSendError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"eof", io.EOF},
		{"native_reset", syscall.ECONNRESET},
		{"wrapped_reset", &net.OpError{Op: "read", Net: "tcp4", Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET}}},
		{"typed_backend_closed", moerr.NewBackendClosedNoCtx()},
		{"typed_backend_cannot_connect", moerr.NewBackendCannotConnectNoCtx()},
		{"typed_reset", moerr.NewConnectionResetNoCtx()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			originalNew := newHAKeeperClientFunc
			originalSend := sendCNAllocateIDFunc
			originalRetryInterval := hakeeperClientRetryInterval
			defer func() {
				newHAKeeperClientFunc = originalNew
				sendCNAllocateIDFunc = originalSend
				hakeeperClientRetryInterval = originalRetryInterval
			}()

			hakeeperClientRetryInterval = 0
			attempts := 0
			clients := []*hakeeperClient{{}, {}}
			newHAKeeperClientFunc = func(
				context.Context,
				string,
				HAKeeperClientConfig,
			) (*hakeeperClient, error) {
				client := clients[attempts]
				attempts++
				return client, nil
			}

			sendCalls := 0
			sendCNAllocateIDFunc = func(
				client *hakeeperClient,
				_ context.Context,
				key string,
				batch uint64,
			) (uint64, error) {
				sendCalls++
				require.Empty(t, key)
				require.Equal(t, uint64(2), batch)
				require.Same(t, clients[sendCalls-1], client)
				if sendCalls == 1 {
					return 0, tc.err
				}
				return 42, nil
			}

			c := &managedHAKeeperClient{
				cfg: HAKeeperClientConfig{AllocateIDBatch: 2},
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			firstID, err := c.AllocateID(ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(42), firstID)
			require.Equal(t, 2, attempts)
			require.Equal(t, 2, sendCalls)
		})
	}
}

func TestAllocateIDResetStopsOnCancellation(t *testing.T) {
	for _, phase := range []string{"during_send", "canceled_entry", "expired_entry"} {
		t.Run(phase, func(t *testing.T) {
			originalNew, originalSend, originalInterval := newHAKeeperClientFunc, sendCNAllocateIDFunc, hakeeperClientRetryInterval
			defer func() {
				newHAKeeperClientFunc, sendCNAllocateIDFunc, hakeeperClientRetryInterval = originalNew, originalSend, originalInterval
			}()
			deadline := time.Now().Add(time.Second)
			if phase == "expired_entry" {
				deadline = time.Unix(1, 0)
			}
			ctx, cancel := context.WithDeadline(context.Background(), deadline)
			defer cancel()
			if phase == "canceled_entry" {
				cancel()
			}
			hakeeperClientRetryInterval = time.Hour
			created, sent := 0, 0
			newHAKeeperClientFunc = func(context.Context, string, HAKeeperClientConfig) (*hakeeperClient, error) {
				created++
				return &hakeeperClient{}, nil
			}
			sendCNAllocateIDFunc = func(_ *hakeeperClient, _ context.Context, _ string, _ uint64) (uint64, error) {
				sent++
				if phase == "during_send" {
					cancel()
				}
				return 0, &net.OpError{Op: "read", Net: "tcp4", Err: syscall.ECONNRESET}
			}
			c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
			_, err := c.AllocateID(ctx)
			require.ErrorIs(t, err, ctx.Err())
			if phase == "during_send" {
				require.Equal(t, 1, created)
				require.Equal(t, 1, sent)
			} else {
				require.Zero(t, created)
				require.Zero(t, sent)
			}
			require.Nil(t, c.mu.client)
		})
	}
}

func TestAllocateIDByKeyWithRequestIDRetriesLostResponse(t *testing.T) {
	originalNew := newHAKeeperClientFunc
	originalSend := sendCNAllocateIDWithRequestIDFunc
	originalRetryInterval := hakeeperClientRetryInterval
	defer func() {
		newHAKeeperClientFunc = originalNew
		sendCNAllocateIDWithRequestIDFunc = originalSend
		hakeeperClientRetryInterval = originalRetryInterval
	}()

	hakeeperClientRetryInterval = 0
	newHAKeeperClientFunc = func(
		context.Context,
		string,
		HAKeeperClientConfig,
	) (*hakeeperClient, error) {
		return &hakeeperClient{}, nil
	}

	attempts := 0
	sendCNAllocateIDWithRequestIDFunc = func(
		_ *hakeeperClient,
		_ context.Context,
		key string,
		batch uint64,
		requestID string,
	) (uint64, error) {
		attempts++
		require.Equal(t, "bootstrap", key)
		require.Equal(t, uint64(1), batch)
		require.Equal(t, "cn-1", requestID)
		if attempts == 1 {
			// The allocation was committed, but the reply did not reach the CN.
			return 0, io.ErrUnexpectedEOF
		}
		return 1, nil
	}

	c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	id, err := c.AllocateIDByKeyWithRequestID(ctx, "bootstrap", 1, "cn-1")
	require.NoError(t, err)
	require.Equal(t, uint64(1), id)
	require.Equal(t, 2, attempts)
}

func TestAllocateIDByKeyWithRequestIDRejectsInvalidInputBeforeRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	c := &managedHAKeeperClient{}

	tests := []struct {
		name      string
		ctx       context.Context
		key       string
		batchSize uint64
		requestID string
		errCode   uint16
	}{
		{
			name:      "context without deadline",
			ctx:       context.Background(),
			key:       "bootstrap",
			batchSize: 1,
			requestID: "cn-1",
			errCode:   moerr.ErrInvalidInput,
		},
		{
			name:      "empty key",
			ctx:       ctx,
			batchSize: 1,
			requestID: "cn-1",
			errCode:   moerr.ErrInternal,
		},
		{
			name:      "batch is not one",
			ctx:       ctx,
			key:       "bootstrap",
			batchSize: 2,
			requestID: "cn-1",
			errCode:   moerr.ErrInvalidInput,
		},
		{
			name:      "empty request ID",
			ctx:       ctx,
			key:       "bootstrap",
			batchSize: 1,
			errCode:   moerr.ErrInvalidInput,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := c.AllocateIDByKeyWithRequestID(tt.ctx, tt.key, tt.batchSize, tt.requestID)
			require.True(t, moerr.IsMoErrCode(err, tt.errCode))
			require.Nil(t, c.mu.client)
		})
	}
}

func TestAllocateIDByKeyWithRequestIDRetriesPrepareClientError(t *testing.T) {
	originalNew := newHAKeeperClientFunc
	originalSend := sendCNAllocateIDWithRequestIDFunc
	originalRetryInterval := hakeeperClientRetryInterval
	defer func() {
		newHAKeeperClientFunc = originalNew
		sendCNAllocateIDWithRequestIDFunc = originalSend
		hakeeperClientRetryInterval = originalRetryInterval
	}()

	hakeeperClientRetryInterval = 0
	newCalls := 0
	newHAKeeperClientFunc = func(
		context.Context,
		string,
		HAKeeperClientConfig,
	) (*hakeeperClient, error) {
		newCalls++
		if newCalls == 1 {
			return nil, io.ErrUnexpectedEOF
		}
		return &hakeeperClient{}, nil
	}

	sendCalls := 0
	sendCNAllocateIDWithRequestIDFunc = func(
		_ *hakeeperClient,
		_ context.Context,
		_ string,
		_ uint64,
		_ string,
	) (uint64, error) {
		sendCalls++
		return 42, nil
	}

	c := &managedHAKeeperClient{}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	id, err := c.AllocateIDByKeyWithRequestID(ctx, "bootstrap", 1, "cn-1")
	require.NoError(t, err)
	require.Equal(t, uint64(42), id)
	require.Equal(t, 2, newCalls)
	require.Equal(t, 1, sendCalls)
}

func TestAllocateIDByKeyWithRequestIDReturnsNonRetryableSendError(t *testing.T) {
	originalSend := sendCNAllocateIDWithRequestIDFunc
	defer func() {
		sendCNAllocateIDWithRequestIDFunc = originalSend
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	sendErr := moerr.NewInternalError(ctx, "send failed")
	sendCNAllocateIDWithRequestIDFunc = func(
		_ *hakeeperClient,
		_ context.Context,
		_ string,
		_ uint64,
		_ string,
	) (uint64, error) {
		return 0, sendErr
	}

	c := &managedHAKeeperClient{}
	c.mu.client = &hakeeperClient{}
	_, err := c.AllocateIDByKeyWithRequestID(ctx, "bootstrap", 1, "cn-1")
	require.ErrorIs(t, err, sendErr)
	require.Nil(t, c.mu.client)
}

func TestAllocateBatchIDRetriesPrepareClientError(t *testing.T) {
	originalNew := newHAKeeperClientFunc
	originalSend := sendCNAllocateIDFunc
	defer func() {
		newHAKeeperClientFunc = originalNew
		sendCNAllocateIDFunc = originalSend
	}()

	attempts := 0
	newHAKeeperClientFunc = func(
		context.Context,
		string,
		HAKeeperClientConfig,
	) (*hakeeperClient, error) {
		attempts++
		if attempts == 1 {
			return nil, net.ErrClosed
		}
		return &hakeeperClient{}, nil
	}

	sendCalls := 0
	sendCNAllocateIDFunc = func(
		_ *hakeeperClient,
		_ context.Context,
		key string,
		batch uint64,
	) (uint64, error) {
		sendCalls++
		require.Equal(t, "x", key)
		require.Equal(t, uint64(2), batch)
		return 100, nil
	}

	c := &managedHAKeeperClient{
		cfg: HAKeeperClientConfig{AllocateIDBatch: 2},
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	firstID, err := c.AllocateIDByKeyWithBatch(ctx, "x", 2)
	require.NoError(t, err)
	require.Equal(t, uint64(100), firstID)
	require.Equal(t, 2, attempts)
	require.Equal(t, 1, sendCalls)
}

func TestAllocateBatchIDRetriesPrepareClientErrorUntilContextDone(t *testing.T) {
	// The retry interval and the deadline run on synctest's fake clock, so a
	// slow runner cannot use up the deadline before the second attempt.
	synctest.Test(t, func(t *testing.T) {
		originalNew := newHAKeeperClientFunc
		originalRetryInterval := hakeeperClientRetryInterval
		defer func() {
			newHAKeeperClientFunc = originalNew
			hakeeperClientRetryInterval = originalRetryInterval
		}()

		attempts := 0
		newHAKeeperClientFunc = func(
			context.Context,
			string,
			HAKeeperClientConfig,
		) (*hakeeperClient, error) {
			attempts++
			return nil, net.ErrClosed
		}
		hakeeperClientRetryInterval = 20 * time.Millisecond

		c := &managedHAKeeperClient{
			cfg: HAKeeperClientConfig{AllocateIDBatch: 2},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 55*time.Millisecond)
		defer cancel()

		_, err := c.AllocateIDByKeyWithBatch(ctx, "x", 2)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.GreaterOrEqual(t, attempts, 2)
		require.Less(t, attempts, 10)
	})
}

func TestAllocateBatchIDRetriesTransportSendError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"eof", io.EOF},
		{"native_reset", syscall.ECONNRESET},
		{"wrapped_reset", &net.OpError{Op: "read", Net: "tcp4", Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET}}},
		{"typed_backend_closed", moerr.NewBackendClosedNoCtx()},
		{"typed_backend_cannot_connect", moerr.NewBackendCannotConnectNoCtx()},
		{"typed_reset", moerr.NewConnectionResetNoCtx()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			originalNew := newHAKeeperClientFunc
			originalSend := sendCNAllocateIDFunc
			originalRetryInterval := hakeeperClientRetryInterval
			defer func() {
				newHAKeeperClientFunc = originalNew
				sendCNAllocateIDFunc = originalSend
				hakeeperClientRetryInterval = originalRetryInterval
			}()

			hakeeperClientRetryInterval = 0
			attempts := 0
			clients := []*hakeeperClient{{}, {}}
			newHAKeeperClientFunc = func(
				context.Context,
				string,
				HAKeeperClientConfig,
			) (*hakeeperClient, error) {
				client := clients[attempts]
				attempts++
				return client, nil
			}

			sendCalls := 0
			sendCNAllocateIDFunc = func(
				client *hakeeperClient,
				_ context.Context,
				key string,
				batch uint64,
			) (uint64, error) {
				sendCalls++
				require.Equal(t, "x", key)
				require.Equal(t, uint64(2), batch)
				require.Same(t, clients[sendCalls-1], client)
				if sendCalls == 1 {
					return 0, tc.err
				}
				return 100, nil
			}

			c := &managedHAKeeperClient{
				cfg: HAKeeperClientConfig{AllocateIDBatch: 2},
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			firstID, err := c.AllocateIDByKeyWithBatch(ctx, "x", 2)
			require.NoError(t, err)
			require.Equal(t, uint64(100), firstID)
			require.Equal(t, 2, attempts)
			require.Equal(t, 2, sendCalls)
		})
	}
}

func TestAllocateBatchIDKeepsClientOnTimeoutOrCancellation(t *testing.T) {
	originalSend := sendCNAllocateIDFunc
	defer func() {
		sendCNAllocateIDFunc = originalSend
	}()

	tests := []struct {
		name string
		err  error
	}{
		{name: "canceled", err: context.Canceled},
		{name: "deadline exceeded", err: context.DeadlineExceeded},
		{name: "raft timeout", err: toError(t.Context(), pb.Response{ErrorCode: uint32(moerr.ErrDragonboatTimeout)})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &hakeeperClient{}
			sendCalls := 0
			sendCNAllocateIDFunc = func(
				actualClient *hakeeperClient,
				_ context.Context,
				key string,
				batch uint64,
			) (uint64, error) {
				sendCalls++
				require.Same(t, client, actualClient)
				require.Equal(t, "x", key)
				require.Equal(t, uint64(2), batch)
				if sendCalls == 1 {
					return 0, tt.err
				}
				return 100, nil
			}

			c := &managedHAKeeperClient{
				cfg: HAKeeperClientConfig{AllocateIDBatch: 2},
			}
			c.mu.client = client
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			_, err := c.AllocateIDByKeyWithBatch(ctx, "x", 2)
			require.ErrorIs(t, err, tt.err)
			require.Same(t, client, c.mu.client,
				"a request timeout or cancellation must not close the shared client")

			firstID, err := c.AllocateIDByKeyWithBatch(ctx, "x", 2)
			require.NoError(t, err)
			require.Equal(t, uint64(100), firstID)
			require.Equal(t, 2, sendCalls)
		})
	}
}

func TestAllocateIDConsumesEntireBatch(t *testing.T) {
	originalSend := sendCNAllocateIDFunc
	defer func() {
		sendCNAllocateIDFunc = originalSend
	}()

	tests := []struct {
		name        string
		key         string
		allocateIDs func(context.Context, *managedHAKeeperClient) ([]uint64, error)
	}{
		{
			name: "shared",
			allocateIDs: func(ctx context.Context, c *managedHAKeeperClient) ([]uint64, error) {
				ids := make([]uint64, 0, 3)
				for range 3 {
					id, err := c.AllocateID(ctx)
					if err != nil {
						return nil, err
					}
					ids = append(ids, id)
				}
				return ids, nil
			},
		},
		{
			name: "keyed",
			key:  "key",
			allocateIDs: func(ctx context.Context, c *managedHAKeeperClient) ([]uint64, error) {
				ids := make([]uint64, 0, 3)
				for range 3 {
					id, err := c.AllocateIDByKeyWithBatch(ctx, "key", 3)
					if err != nil {
						return nil, err
					}
					ids = append(ids, id)
				}
				return ids, nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sendCalls := 0
			sendCNAllocateIDFunc = func(
				_ *hakeeperClient,
				_ context.Context,
				key string,
				batch uint64,
			) (uint64, error) {
				sendCalls++
				require.Equal(t, tt.key, key)
				require.Equal(t, uint64(3), batch)
				return uint64((sendCalls-1)*3 + 1), nil
			}

			c := &managedHAKeeperClient{
				cfg: HAKeeperClientConfig{AllocateIDBatch: 3},
			}
			c.mu.client = &hakeeperClient{}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			ids, err := tt.allocateIDs(ctx, c)
			require.NoError(t, err)
			require.Equal(t, []uint64{1, 2, 3}, ids)
			require.Equal(t, 1, sendCalls)
		})
	}
}

func TestAllocateBatchOneIDsRemainUniqueAcrossClients(t *testing.T) {
	originalSend := sendCNAllocateIDFunc
	defer func() {
		sendCNAllocateIDFunc = originalSend
	}()

	nextID := uint64(1)
	sendCalls := 0
	sendCNAllocateIDFunc = func(
		_ *hakeeperClient,
		_ context.Context,
		key string,
		batch uint64,
	) (uint64, error) {
		require.Equal(t, "locker", key)
		require.Equal(t, uint64(1), batch)
		sendCalls++
		firstID := nextID
		nextID += batch
		return firstID, nil
	}

	newClient := func() *managedHAKeeperClient {
		c := &managedHAKeeperClient{}
		c.mu.client = &hakeeperClient{}
		return c
	}
	clientA := newClient()
	clientB := newClient()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	a1, err := clientA.AllocateIDByKeyWithBatch(ctx, "locker", 1)
	require.NoError(t, err)
	a2, err := clientA.AllocateIDByKeyWithBatch(ctx, "locker", 1)
	require.NoError(t, err)
	b1, err := clientB.AllocateIDByKeyWithBatch(ctx, "locker", 1)
	require.NoError(t, err)

	require.Equal(t, []uint64{1, 2, 3}, []uint64{a1, a2, b1})
	require.Equal(t, 3, sendCalls)
}

func TestAllocateIDByKeyRejectsZeroBatchBeforeRPC(t *testing.T) {
	originalSend := sendCNAllocateIDFunc
	defer func() {
		sendCNAllocateIDFunc = originalSend
	}()

	sendCalls := 0
	sendCNAllocateIDFunc = func(
		_ *hakeeperClient,
		_ context.Context,
		_ string,
		_ uint64,
	) (uint64, error) {
		sendCalls++
		return 1, nil
	}

	c := &managedHAKeeperClient{}
	c.mu.client = &hakeeperClient{}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	_, err := c.AllocateIDByKeyWithBatch(ctx, "key", 0)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput))
	require.Equal(t, 0, sendCalls)
}

func TestHAKeeperClientUpdateCNWorkState(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c1, err := NewProxyHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		c2, err := NewCNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c1.Close())
			assert.NoError(t, c2.Close())
		}()

		workState := pb.CNWorkState{
			UUID:  s.ID(),
			State: metadata.WorkState_Unknown,
		}
		err = c1.UpdateCNWorkState(ctx, workState)
		require.Error(t, err)

		hb := pb.CNStoreHeartbeat{
			UUID:           s.ID(),
			ServiceAddress: "addr1",
		}
		_, err = c2.SendCNHeartbeat(ctx, hb)
		require.NoError(t, err)

		workState = pb.CNWorkState{
			UUID:  s.ID(),
			State: metadata.WorkState_Working,
		}
		err = c1.UpdateCNWorkState(ctx, workState)
		require.NoError(t, err)

		state, err := c1.GetClusterState(ctx)
		require.NoError(t, err)
		info, ok1 := state.CNState.Stores[s.ID()]
		assert.True(t, ok1)
		require.Equal(t, metadata.WorkState_Working, info.WorkState)

		workState = pb.CNWorkState{
			UUID:  s.ID(),
			State: metadata.WorkState_Draining,
		}
		err = c1.UpdateCNWorkState(ctx, workState)
		require.NoError(t, err)

		state, err = c1.GetClusterState(ctx)
		require.NoError(t, err)
		info, ok1 = state.CNState.Stores[s.ID()]
		assert.True(t, ok1)
		require.Equal(t, metadata.WorkState_Draining, info.WorkState)

		workState = pb.CNWorkState{
			UUID:  s.ID(),
			State: metadata.WorkState_Working,
		}
		err = c1.UpdateCNWorkState(ctx, workState)
		require.NoError(t, err)

		state, err = c1.GetClusterState(ctx)
		require.NoError(t, err)
		info, ok1 = state.CNState.Stores[s.ID()]
		assert.True(t, ok1)
		require.Equal(t, metadata.WorkState_Working, info.WorkState)
	}
	runServiceTest(t, true, true, fn)
}

func TestHAKeeperClientPatchCNStore(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c1, err := NewProxyHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		c2, err := NewCNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c1.Close())
			assert.NoError(t, c2.Close())
		}()

		stateLabel := pb.CNStateLabel{
			UUID:  s.ID(),
			State: metadata.WorkState_Unknown,
			Labels: map[string]metadata.LabelList{
				"account": {Labels: []string{"a", "b"}},
				"role":    {Labels: []string{"1", "2"}},
			},
		}
		err = c1.PatchCNStore(ctx, stateLabel)
		require.Error(t, err)

		hb := pb.CNStoreHeartbeat{
			UUID:           s.ID(),
			ServiceAddress: "addr1",
		}
		_, err = c2.SendCNHeartbeat(ctx, hb)
		require.NoError(t, err)

		stateLabel = pb.CNStateLabel{
			UUID:  s.ID(),
			State: metadata.WorkState_Working,
			Labels: map[string]metadata.LabelList{
				"account": {Labels: []string{"a", "b"}},
				"role":    {Labels: []string{"1", "2"}},
			},
		}
		err = c1.PatchCNStore(ctx, stateLabel)
		require.NoError(t, err)

		state, err := c1.GetClusterState(ctx)
		require.NoError(t, err)
		info, ok1 := state.CNState.Stores[s.ID()]
		assert.True(t, ok1)
		require.Equal(t, metadata.WorkState_Working, info.WorkState)
		labels1, ok2 := info.Labels["account"]
		assert.True(t, ok2)
		assert.Equal(t, labels1.Labels, []string{"a", "b"})
		labels2, ok3 := info.Labels["role"]
		assert.True(t, ok3)
		assert.Equal(t, labels2.Labels, []string{"1", "2"})

		stateLabel = pb.CNStateLabel{
			UUID:  s.ID(),
			State: metadata.WorkState_Draining,
		}
		err = c1.PatchCNStore(ctx, stateLabel)
		require.NoError(t, err)

		state, err = c1.GetClusterState(ctx)
		require.NoError(t, err)
		info, ok1 = state.CNState.Stores[s.ID()]
		assert.True(t, ok1)
		require.Equal(t, metadata.WorkState_Draining, info.WorkState)
		labels1, ok2 = info.Labels["account"]
		assert.True(t, ok2)
		labels2, ok3 = info.Labels["role"]
		assert.True(t, ok3)
		assert.Equal(t, labels2.Labels, []string{"1", "2"})

		stateLabel = pb.CNStateLabel{
			UUID: s.ID(),
			Labels: map[string]metadata.LabelList{
				"account": {Labels: []string{"a", "b"}},
			},
		}
		err = c1.PatchCNStore(ctx, stateLabel)
		require.NoError(t, err)

		state, err = c1.GetClusterState(ctx)
		require.NoError(t, err)
		info, ok1 = state.CNState.Stores[s.ID()]
		assert.True(t, ok1)
		require.Equal(t, metadata.WorkState_Working, info.WorkState)
		labels1, ok2 = info.Labels["account"]
		assert.True(t, ok2)
		assert.Equal(t, labels1.Labels, []string{"a", "b"})
		labels2, ok3 = info.Labels["role"]
		assert.False(t, ok3)
	}
	runServiceTest(t, true, true, fn)
}

func TestHAKeeperClientDeleteCNStore(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c1, err := NewProxyHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		c2, err := NewCNHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c1.Close())
			assert.NoError(t, c2.Close())
		}()

		hb := pb.CNStoreHeartbeat{
			UUID:           s.ID(),
			ServiceAddress: "addr1",
		}
		_, err = c2.SendCNHeartbeat(ctx, hb)
		require.NoError(t, err)
		state, err := c1.GetClusterState(ctx)
		require.NoError(t, err)
		_, ok := state.CNState.Stores[s.ID()]
		assert.True(t, ok)

		cnStore := pb.DeleteCNStore{
			StoreID: s.ID(),
		}
		err = c1.DeleteCNStore(ctx, cnStore)
		require.NoError(t, err)

		state, err = c1.GetClusterState(ctx)
		require.NoError(t, err)
		_, ok = state.CNState.Stores[s.ID()]
		assert.False(t, ok)
	}
	runServiceTest(t, true, true, fn)
}

func TestHAKeeperClientSendProxyHeartbeat(t *testing.T) {
	fn := func(t *testing.T, s *Service) {
		cfg := HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c1, err := NewProxyHAKeeperClient(ctx, "", cfg)
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, c1.Close())
		}()

		hb := pb.ProxyHeartbeat{
			UUID:          s.ID(),
			ListenAddress: "addr1",
		}
		cb, err := c1.SendProxyHeartbeat(ctx, hb)
		require.NoError(t, err)
		assert.Equal(t, 0, len(cb.Commands))

		cd, err := c1.GetClusterDetails(ctx)
		require.NoError(t, err)
		p := pb.ProxyStore{
			UUID:          s.ID(),
			ListenAddress: "addr1",
		}
		assert.Equal(t, []pb.ProxyStore{p}, cd.ProxyStores)
	}
	runServiceTest(t, true, true, fn)
}

func TestHAKeeperClientCheckLogServiceHealth(t *testing.T) {
	t.Run("no tn stores", func(t *testing.T) {
		fn := func(t *testing.T, s *Service) {
			cfg := HAKeeperClientConfig{
				ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			c, err := NewClusterHAKeeperClient(ctx, "", cfg)
			require.NoError(t, err)
			defer func() {
				assert.NoError(t, c.Close())
			}()
			err = c.CheckLogServiceHealth(ctx)
			require.NoError(t, err)
		}
		runServiceTest(t, true, true, fn)
	})

	t.Run("ok", func(t *testing.T) {
		fn := func(t *testing.T, s *Service) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			req := pb.Request{
				Method: pb.TN_HEARTBEAT,
				TNHeartbeat: &pb.TNStoreHeartbeat{
					UUID: "uuid1",
					Shards: []pb.TNShardInfo{
						{
							ShardID:   1,
							ReplicaID: 100,
						},
					},
				},
			}
			resp := s.handleTNHeartbeat(ctx, req)
			assert.Equal(t, uint32(moerr.Ok), resp.ErrorCode)

			req = pb.Request{
				Method: pb.LOG_HEARTBEAT,
				LogHeartbeat: &pb.LogStoreHeartbeat{
					UUID: s.ID(),
					Replicas: []pb.LogReplicaInfo{
						{
							LogShardInfo: pb.LogShardInfo{
								ShardID: 1,
								Replicas: map[uint64]string{
									100: "uuid1",
								},
							},
						},
					},
				},
			}
			s.handleLogHeartbeat(ctx, req)
			assert.Equal(t, uint32(moerr.Ok), resp.ErrorCode)

			cfg := HAKeeperClientConfig{
				ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
			}
			c, err := NewClusterHAKeeperClient(ctx, "", cfg)
			require.NoError(t, err)
			defer func() {
				assert.NoError(t, c.Close())
			}()
			err = c.CheckLogServiceHealth(ctx)
			require.NoError(t, err)
		}
		runServiceTest(t, true, true, fn)
	})
}

func Test_NewLogHAKeeperClientWithRetry(t *testing.T) {
	original := newHAKeeperClientFunc
	attempted := make(chan struct{}, 2)
	newHAKeeperClientFunc = func(
		context.Context,
		string,
		HAKeeperClientConfig,
	) (*hakeeperClient, error) {
		attempted <- struct{}{}
		return nil, moerr.NewInternalErrorNoCtx("injected creation failure")
	}
	defer func() {
		newHAKeeperClientFunc = original
	}()

	ctx, cancel := context.WithCancel(context.Background())
	cfg := HAKeeperClientConfig{
		DiscoveryAddress: "unused",
	}
	done := make(chan ClusterHAKeeperClient, 1)
	go func() {
		done <- NewLogHAKeeperClientWithRetry(ctx, "", cfg)
	}()

	for i := 0; i < 2; i++ {
		select {
		case <-attempted:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "HAKeeper client retry was not attempted")
		}
	}
	cancel()

	select {
	case client := <-done:
		require.Nil(t, client)
	case <-time.After(time.Second):
		require.FailNow(t, "retry backoff did not observe context cancellation")
	}
}

func TestAllocateIDRejectsInvalidBatchWithoutCaching(t *testing.T) {
	old := sendCNAllocateIDFunc
	defer func() { sendCNAllocateIDFunc = old }()
	c := &managedHAKeeperClient{cfg: HAKeeperClientConfig{AllocateIDBatch: 2}}
	c.mu.client = &hakeeperClient{}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for _, first := range []uint64{0, ^uint64(0), 42} {
		sendCNAllocateIDFunc = func(*hakeeperClient, context.Context, string, uint64) (uint64, error) {
			return first, nil
		}
		id, err := c.AllocateID(ctx)
		if first == 42 {
			require.NoError(t, err)
			require.Equal(t, first, id)
		} else {
			require.Error(t, err)
			require.Zero(t, id)
		}
	}
}

func TestAllocateIDCancellationDuringWrite(t *testing.T) {
	runServiceTest(t, true, true, func(t *testing.T, s *Service) {
		proceedHAKeeperToRunning(t, s.store)
		entered, release := make(chan struct{}), make(chan struct{})
		block := sync.OnceFunc(func() {
			close(entered)
			<-release
		})
		filter := morpc.WithBackendFilter(func(msg morpc.Message, _ string) bool {
			if r, ok := msg.(*RPCRequest); ok && r.Method == pb.CN_ALLOCATE_ID {
				block()
			}
			return true
		})
		ctx, stop := context.WithTimeout(t.Context(), testIOTimeout)
		defer stop()
		c, err := NewCNHAKeeperClient(SetBackendOptions(ctx, filter), "", HAKeeperClientConfig{
			ServiceAddresses: []string{s.cfg.LogServiceServiceAddr()},
		})
		require.NoError(t, err)
		defer func() { assert.NoError(t, c.Close()) }()
		resume := sync.OnceFunc(func() { close(release) })
		defer resume()

		call, cancel := context.WithCancel(ctx)
		defer cancel()
		done := make(chan error, 1)
		go func() { _, err := c.AllocateIDByKey(call, "key"); done <- err }()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("allocation did not reach the writer")
		}
		cancel()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-ctx.Done():
			t.Fatal("allocation waited for the writer after cancellation")
		}
		resume()
		id, err := c.AllocateIDByKey(ctx, "key")
		require.NoError(t, err)
		require.Positive(t, id)
	})
}
