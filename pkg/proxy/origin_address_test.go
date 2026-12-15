// Copyright 2026 Matrix Origin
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

package proxy

import (
	"net"
	"testing"

	"github.com/fagongzi/goetty/v2"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/frontend"
)

type originAddressTestAddr string

func (a originAddressTestAddr) Network() string { return "tcp" }
func (a originAddressTestAddr) String() string  { return string(a) }

type originAddressTestConn struct {
	net.Conn
	remote net.Addr
}

func (c *originAddressTestConn) RemoteAddr() net.Addr { return c.remote }

func TestNewClientConnOriginAddressValidation(t *testing.T) {
	tests := []struct {
		name          string
		remote        string
		key           string
		clientAddress string
		port          uint16
	}{
		{name: "ipv4", remote: "127.0.0.1:12345", key: "127.0.0.1", clientAddress: "127.0.0.1:12345", port: 12345},
		{name: "ipv4-mapped", remote: "[::ffff:127.0.0.1]:65535", key: "::ffff:127.0.0.1", clientAddress: "127.0.0.1:65535", port: 65535},
		{name: "ipv6", remote: "[2001:db8::1]:0", key: "2001:db8::1", clientAddress: "[2001:db8::1]:0", port: 0},
		{name: "ipv6-scoped", remote: "[fe80::1%eth0]:443", key: "fe80::1%eth0", clientAddress: "[fe80::1]:443", port: 443},
		{name: "ipv6-link-local-without-zone", remote: "[fe80::1]:443", clientAddress: "[fe80::1]:443", port: 443},
		{name: "overflow-port", remote: "127.0.0.1:65536"},
		{name: "negative-port", remote: "127.0.0.1:-1"},
		{name: "missing-port", remote: "127.0.0.1:"},
		{name: "nonnumeric-port", remote: "127.0.0.1:notaport"},
		{name: "hostname", remote: "localhost:3306"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			local, peer := net.Pipe()
			defer local.Close()
			defer peer.Close()
			conn := &originAddressTestConn{Conn: local, remote: originAddressTestAddr(tc.remote)}
			session := goetty.NewIOSession(
				goetty.WithSessionConn(1, conn),
				goetty.WithSessionCodec(WithProxyProtocolCodec(frontend.NewSqlCodec())),
			)
			defer session.Close()
			cc, err := newClientConn(t.Context(), &Config{}, runtime.DefaultRuntime().Logger(), newCounterSet(),
				session, nil, nil, nil, nil, nil, nil, nil,
				withClientConnAllocator(frontend.NewLeakCheckAllocator()))
			require.NoError(t, err)
			defer cc.Close()
			info := cc.(*clientConn).clientInfo
			require.Equal(t, tc.key, info.originKey())
			require.Equal(t, tc.clientAddress, info.clientAddress())
			require.Equal(t, tc.port, info.originPort)
		})
	}
}
