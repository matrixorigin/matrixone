// Copyright 2021 - 2023 Matrix Origin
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

package tnservice

import (
	"fmt"
	"net"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/util/address"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestService_NewPortStrategy(t *testing.T) {
	s := &store{cfg: &Config{}}
	assert.False(t, s.newPortStrategy())
	s.cfg.PortBase = 1000
	assert.True(t, s.newPortStrategy())
}

func TestService_RegisterServices(t *testing.T) {
	listenHost := "0.0.0.0"
	serviceHost := "127.0.0.1"
	port1 := 1000
	port2 := 2000

	s := &store{
		cfg: &Config{
			ListenAddress:  fmt.Sprintf("%s:%d", listenHost, port1),
			ServiceAddress: fmt.Sprintf("%s:%d", serviceHost, port1),
			LogtailServer: struct {
				ListenAddress              string        `toml:"listen-address"`
				ServiceAddress             string        `toml:"service-address"`
				RpcMaxMessageSize          toml.ByteSize `toml:"rpc-max-message-size"`
				RpcEnableChecksum          bool          `toml:"rpc-enable-checksum" user_setting:"advanced"`
				LogtailRPCStreamPoisonTime toml.Duration `toml:"logtail-rpc-stream-poison-time"`
				LogtailCollectInterval     toml.Duration `toml:"logtail-collect-interval"`
				LogtailResponseSendTimeout toml.Duration `toml:"logtail-response-send-timeout"`
				PullWorkerPoolSize         toml.ByteSize `toml:"pull-worker-pool-size"`
			}(struct {
				ListenAddress              string
				ServiceAddress             string
				RpcMaxMessageSize          toml.ByteSize
				RpcEnableChecksum          bool
				LogtailRPCStreamPoisonTime toml.Duration
				LogtailCollectInterval     toml.Duration
				LogtailResponseSendTimeout toml.Duration
				PullWorkerPoolSize         toml.ByteSize
			}{
				ListenAddress:  fmt.Sprintf("%s:%d", listenHost, port1+1),
				ServiceAddress: fmt.Sprintf("%s:%d", serviceHost, port1+1),
			}),
			LockService: lockservice.Config{
				ListenAddress:  fmt.Sprintf("%s:%d", listenHost, port1+2),
				ServiceAddress: fmt.Sprintf("%s:%d", serviceHost, port1+2),
			},
		},
		addressMgr: address.NewAddressManager(serviceHost, port2),
	}

	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port1), s.txnServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port1), s.txnServiceListenAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port1+1), s.logtailServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port1+1), s.logtailServiceListenAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port1+2), s.lockServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port1+2), s.lockServiceListenAddr())

	s.cfg.PortBase = port2
	s.registerServices()
	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port2), s.txnServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port2), s.txnServiceListenAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port2+1), s.logtailServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port2+1), s.logtailServiceListenAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port2+2), s.lockServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port2+2), s.lockServiceListenAddr())
}

func TestService_RegisterServicesIPv6(t *testing.T) {
	const serviceHost = "2001:db8::1"
	s := &store{
		cfg:        &Config{PortBase: 2000},
		addressMgr: address.NewAddressManager(serviceHost, 2000),
	}
	s.registerServices()

	for _, tc := range []struct {
		name        string
		slot        PortSlot
		serviceAddr func() string
		listenAddr  func() string
	}{
		{name: "txn", slot: TxnService, serviceAddr: s.txnServiceServiceAddr, listenAddr: s.txnServiceListenAddr},
		{name: "logtail", slot: LogtailService, serviceAddr: s.logtailServiceServiceAddr, listenAddr: s.logtailServiceListenAddr},
		{name: "lock", slot: LockService, serviceAddr: s.lockServiceServiceAddr, listenAddr: s.lockServiceListenAddr},
		{name: "query", slot: QueryService, serviceAddr: s.queryServiceServiceAddr, listenAddr: s.queryServiceListenAddr},
		{name: "shard", slot: ShardService, serviceAddr: s.shardServiceServiceAddr, listenAddr: s.shardServiceListenAddr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host, servicePort, err := net.SplitHostPort(tc.serviceAddr())
			require.NoError(t, err)
			assert.Equal(t, serviceHost, host)
			assert.Equal(t, fmt.Sprintf("%d", s.addressMgr.Register(int(tc.slot))), servicePort)

			listenHost, listenPort, err := net.SplitHostPort(tc.listenAddr())
			require.NoError(t, err)
			assert.Equal(t, "0.0.0.0", listenHost)
			assert.Equal(t, servicePort, listenPort)
		})
	}
}
