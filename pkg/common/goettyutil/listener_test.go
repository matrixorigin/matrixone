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

package goettyutil

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestListenAddressCompatibility(t *testing.T) {
	for _, tc := range []struct{ address, network, endpoint string }{
		{"127.0.0.1:0", "tcp4", "127.0.0.1:0"},
		{"tcp://localhost:9000", "tcp", "localhost:9000"},
		{"tcp6://[::1]:9000", "tcp6", "[::1]:9000"},
		{"unix:///var/run/mo.sock", "unix", "/var/run/mo.sock"},
	} {
		network, endpoint, err := parseListenAddress(tc.address)
		require.NoError(t, err)
		require.Equal(t, tc.network, network)
		require.Equal(t, tc.endpoint, endpoint)
	}
	_, err := Listen("tcp://[invalid")
	require.Error(t, err)
}

func TestListenReservesAddress(t *testing.T) {
	listener, err := Listen("tcp4://127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, listener.Close()) })
	if other, err := net.Listen("tcp4", listener.Addr().String()); err == nil {
		_ = other.Close()
		t.Fatal("address was not reserved")
	}
}
