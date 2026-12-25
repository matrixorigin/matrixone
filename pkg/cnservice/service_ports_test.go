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

package cnservice

import (
	"fmt"
	"net"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/util/address"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestService_NewPortStrategy(t *testing.T) {
	s := &service{cfg: &Config{}}
	assert.False(t, s.newPortStrategy())
	s.cfg.PortBase = 1000
	assert.True(t, s.newPortStrategy())
}

func TestService_RegisterServices(t *testing.T) {
	listenHost := "0.0.0.0"
	serviceHost := "127.0.0.1"
	port1 := 1000
	port2 := 2000

	s := &service{
		cfg: &Config{
			ListenAddress:  fmt.Sprintf("%s:%d", listenHost, port1),
			ServiceAddress: fmt.Sprintf("%s:%d", serviceHost, port1),
			LockService: lockservice.Config{
				ListenAddress:  fmt.Sprintf("%s:%d", listenHost, port1+1),
				ServiceAddress: fmt.Sprintf("%s:%d", serviceHost, port1+1),
			},
			QueryServiceConfig: queryservice.Config{
				Address: address.Address{
					ListenAddress:  fmt.Sprintf("%s:%d", listenHost, port1+3),
					ServiceAddress: fmt.Sprintf("%s:%d", serviceHost, port1+3),
				},
			},
		},
		addressMgr: address.NewAddressManager(serviceHost, port2),
	}

	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port1), s.pipelineServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port1), s.pipelineServiceListenAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port1+1), s.lockServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port1+1), s.lockServiceListenAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port1+3), s.queryServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port1+3), s.queryServiceListenAddr())

	s.cfg.PortBase = port2
	s.registerServices()
	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port2), s.pipelineServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port2), s.pipelineServiceListenAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port2+1), s.lockServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port2+1), s.lockServiceListenAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", serviceHost, port2+2), s.queryServiceServiceAddr())
	assert.Equal(t, fmt.Sprintf("%s:%d", listenHost, port2+2), s.queryServiceListenAddr())
}

func TestService_RegisterServicesIPv6(t *testing.T) {
	const serviceHost = "2001:db8::1"
	s := &service{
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
		{name: "pipeline", slot: PipelineService, serviceAddr: s.pipelineServiceServiceAddr, listenAddr: s.pipelineServiceListenAddr},
		{name: "lock", slot: LockService, serviceAddr: s.lockServiceServiceAddr, listenAddr: s.lockServiceListenAddr},
		{name: "query", slot: QueryService, serviceAddr: s.queryServiceServiceAddr, listenAddr: s.queryServiceListenAddr},
		{name: "gossip", slot: Gossip, serviceAddr: s.gossipServiceAddr, listenAddr: s.gossipListenAddr},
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

func TestDefaultCnConfigQueryServiceAddress(t *testing.T) {
	for _, tc := range []struct {
		name, listen, service, want string
	}{
		{name: "hostless listener", listen: ":19998", want: "cn.example:19998"},
		{name: "bracketed listener", listen: "[::]:19998", want: "cn.example:19998"},
		{name: "explicit service address and port", listen: "0.0.0.0:19998", service: "[::1]:20001", want: "cn.example:20001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{
				ServiceAddress: "cn.example:6002",
				QueryServiceConfig: queryservice.Config{Address: address.Address{
					ListenAddress:  tc.listen,
					ServiceAddress: tc.service,
				}},
			}
			cfg.SetDefaultValue()
			assert.Equal(t, tc.listen, cfg.QueryServiceConfig.Address.ListenAddress)
			assert.Equal(t, tc.want, cfg.QueryServiceConfig.Address.ServiceAddress)
		})
	}
}

func TestDefaultCnConfig(t *testing.T) {
	cfg := Config{}
	cfg.SetDefaultValue()
}
