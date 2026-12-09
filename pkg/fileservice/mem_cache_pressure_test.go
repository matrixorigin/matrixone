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

package fileservice

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMemoryCachePressureTargetLockFreeWhenInactiveAndActive(t *testing.T) {
	clearMemoryCachePressureTargetForTest()
	defer clearMemoryCachePressureTargetForTest()

	// Inactive steady state must not acquire memCachePressureMu.
	memCachePressureMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		target, active := memoryCachePressureTarget(1000)
		require.False(t, active)
		require.Zero(t, target)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		memCachePressureMu.Unlock()
		t.Fatal("inactive memoryCachePressureTarget blocked on memCachePressureMu")
	}
	memCachePressureMu.Unlock()

	// Active steady state must also be lock-free.
	SetMemoryCachePressureTargetPercentByOwner(t.Name(), 40, time.Now().Add(time.Minute))
	memCachePressureMu.Lock()
	doneActive := make(chan struct{})
	go func() {
		defer close(doneActive)
		target, active := memoryCachePressureTarget(1000)
		require.True(t, active)
		require.Equal(t, int64(400), target)
	}()
	select {
	case <-doneActive:
	case <-time.After(5 * time.Second):
		memCachePressureMu.Unlock()
		t.Fatal("active memoryCachePressureTarget blocked on memCachePressureMu")
	}
	memCachePressureMu.Unlock()

	// Expired deadline falls back to recompute and clears the effective snapshot.
	ClearMemoryCachePressureTargetByOwner(t.Name())
	SetMemoryCachePressureTargetPercentByOwner(t.Name(), 40, time.Now().Add(5*time.Millisecond))
	require.Eventually(t, func() bool {
		_, active := memoryCachePressureTarget(1000)
		return !active
	}, time.Second, 2*time.Millisecond)
	require.Nil(t, memCachePressureEffective.Load())
}
