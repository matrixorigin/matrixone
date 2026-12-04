// Copyright 2021 - 2024 Matrix Origin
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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/stretchr/testify/require"
)

func TestTunnelDeliver_Deliver(t *testing.T) {
	logger := runtime.DefaultRuntime().Logger()
	queue := make(chan transferRequest, 2)
	manager := newConnManager()
	deliver := newTunnelDeliver(queue, logger, manager)
	source := &CNServer{uuid: "cn", hash: "tenant"}

	deliver.deliver(transferRequest{})
	require.Empty(t, queue)

	makeRequest := func(tun *tunnel) transferRequest {
		tun.mu.sc = &mockServerConn{cn: source}
		manager.connect(source, tun)
		return transferRequest{
			tunnel: tun, source: source.uuid, typ: transferByRebalance,
			sequence: manager.conns[source.hash].cnTunnels[source.uuid][tun].sequence,
		}
	}
	tun := &tunnel{cc: &clientConn{connID: 12}}
	request := makeRequest(tun)
	deliver.deliver(request)
	require.Empty(t, queue)

	tun.mu.started = true
	func() {
		tun.mu.Lock()
		defer tun.mu.Unlock()
		returned := make(chan struct{})
		go func() {
			deliver.deliver(request)
			close(returned)
		}()
		select {
		case <-returned:
			require.Empty(t, queue)
		case <-time.After(3 * time.Second):
			t.Fatal("delivery waited for a busy tunnel")
		}
	}()
	deliver.deliver(request)
	deliver.deliver(request)
	require.Len(t, queue, 1)

	second := makeRequest(&tunnel{cc: &clientConn{connID: 13}})
	second.tunnel.mu.started = true
	deliver.deliver(second)
	require.Len(t, queue, 2)

	third := makeRequest(&tunnel{cc: &clientConn{connID: 14}})
	third.tunnel.mu.started = true
	deliver.deliver(third)
	require.Len(t, queue, 2)
	require.False(t, third.tunnel.mu.inTransfer, "a full queue must release admission")
	require.Equal(t, request, <-queue)
	deliver.deliver(third)
	require.Len(t, queue, 2)
	require.Equal(t, second, <-queue)
	require.Equal(t, third, <-queue)
}
