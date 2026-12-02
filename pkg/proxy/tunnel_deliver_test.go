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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTunnelDeliver_Deliver(t *testing.T) {
	rt := runtime.DefaultRuntime()
	logger := rt.Logger()

	queue := make(chan *tunnel, 10)
	deliver := newTunnelDeliver(queue, logger)

	// a nil tunnel
	deliver.Deliver(nil, transferByRebalance)
	assert.Equal(t, 0, deliver.Count())

	tun1 := &tunnel{cc: &clientConn{connID: 12}}
	deliver.Deliver(tun1, transferByRebalance)
	assert.Equal(t, 0, deliver.Count())

	startTunnel := func(tun *tunnel) {
		tun.mu.Lock()
		defer tun.mu.Unlock()
		tun.mu.started = true
	}

	// start the tunnel
	startTunnel(tun1)
	func() {
		tun1.mu.Lock()
		defer tun1.mu.Unlock()
		returned := make(chan struct{})
		go func() {
			deliver.Deliver(tun1, transferByRebalance)
			close(returned)
		}()
		select {
		case <-returned:
			assert.Empty(t, queue)
		case <-time.After(3 * time.Second):
			t.Fatal("delivery waited for a busy tunnel")
		}
	}()
	deliver.Deliver(tun1, transferByRebalance)
	assert.Equal(t, 1, deliver.Count())

	// deliver again, but cannot deliver it.
	deliver.Deliver(tun1, transferByRebalance)
	assert.Equal(t, 1, deliver.Count())

	for i := 0; i < 15; i++ {
		tun := &tunnel{cc: &clientConn{connID: uint32(20 + i)}}
		startTunnel(tun)
		deliver.Deliver(tun, transferByRebalance)
		if i < 9 {
			assert.Equal(t, i+2, deliver.Count())
		} else {
			assert.Equal(t, 10, deliver.Count())
		}
	}
}

func TestTunnelDeliverBusyScalingRetainsIntent(t *testing.T) {
	rt := runtime.DefaultRuntime()
	tun := newTunnel(t.Context(), rt.Logger(), newCounterSet(), withRebalancePolicy(RebalancePolicyPassive))
	tun.cc = &clientConn{connID: 1}
	tun.mu.started = true
	queue := make(chan *tunnel, 1)
	deliver := newTunnelDeliver(queue, rt.Logger())

	tun.mu.Lock()
	returned := make(chan struct{})
	go func() {
		deliver.Deliver(tun, transferByScaling)
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(3 * time.Second):
		tun.mu.Unlock()
		t.Fatal("scaling delivery blocked on a busy tunnel")
	}
	require.True(t, tun.transferIntent.Load())
	require.Empty(t, queue)
	tun.mu.Unlock()

	// Once discovery forgets this source there may be no later scaling pass.
	// The intent survives until a response boundary or tunnel close.
	require.True(t, tun.transferIntent.Load())
	require.NoError(t, tun.Close())
	require.False(t, tun.transferIntent.Load())
	tun.setTransferIntentForType(true, transferByScaling)
	require.False(t, tun.transferIntent.Load(), "closed tunnel cannot regain scaling intent")
}
