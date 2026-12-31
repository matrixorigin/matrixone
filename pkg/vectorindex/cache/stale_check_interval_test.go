// Copyright 2022 Matrix Origin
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

package cache

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStaleCheckInterval(t *testing.T) {
	c := NewVectorIndexCache()
	defer c.Destroy()
	for i := 1; i <= 4; i++ {
		require.Equal(t, i == 4, c.shouldCheckStale())
	}
	require.True(t, c.SetStaleCheckInterval(time.Second))
	require.Equal(t, time.Second, c.tickInterval())
	require.True(t, c.shouldCheckStale())
	c.Once()
	require.True(t, c.SetStaleCheckInterval(0))
	require.Equal(t, VectorIndexCacheTTL/2, c.tickInterval())
	require.True(t, c.SetStaleCheckInterval(time.Millisecond))
	require.Equal(t, time.Second, c.tickInterval())
	c.Destroy()
	require.False(t, c.SetStaleCheckInterval(2*time.Second))
	require.Equal(t, time.Second, c.tickInterval())
}

type staleCheckProbe struct{ MockSearch }

func (*staleCheckProbe) IsStale() (bool, error) { return true, nil }

func TestStaleCheckIntervalRearmsLiveTicker(t *testing.T) {
	c := NewVectorIndexCache()
	c.Once()
	defer c.Destroy()
	entry := newVectorIndexSearch(&staleCheckProbe{})
	require.NoError(t, entry.Load(nil))
	c.IndexMap.Store("warm", entry)
	require.True(t, c.SetStaleCheckInterval(time.Second))
	require.Eventually(t, entry.stale.Load, 5*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool {
		_, ok := c.IndexMap.Load("warm")
		return !ok
	}, 5*time.Second, 20*time.Millisecond)
}

type configurableStaleProbe struct {
	MockSearch
	stale     atomic.Bool
	err       error
	destroyed atomic.Int32
}

func (p *configurableStaleProbe) IsStale() (bool, error) {
	return p.stale.Load(), p.err
}

func (p *configurableStaleProbe) Destroy() {
	p.destroyed.Add(1)
}

func TestCheckStaleTransientErrorKeepsCachedEntry(t *testing.T) {
	c := NewVectorIndexCache()
	defer c.Destroy()

	transientProbe := &configurableStaleProbe{err: errors.New("rpc timeout")}
	transientProbe.stale.Store(false)
	transientEntry := newVectorIndexSearch(transientProbe)
	require.NoError(t, transientEntry.Load(nil))
	c.IndexMap.Store("transient", transientEntry)

	droppedProbe := &configurableStaleProbe{err: errors.New("no such table")}
	droppedProbe.stale.Store(true)
	droppedEntry := newVectorIndexSearch(droppedProbe)
	require.NoError(t, droppedEntry.Load(nil))
	c.IndexMap.Store("dropped", droppedEntry)

	c.checkStale()
	require.False(t, transientEntry.stale.Load(), "transient IsStale error must not mark entry stale")
	require.True(t, droppedEntry.stale.Load(), "dropped relation IsStale error must mark entry stale")

	c.HouseKeeping()
	_, ok := c.IndexMap.Load("transient")
	require.True(t, ok, "transient IsStale error must keep cached entry alive across HouseKeeping")
	require.Equal(t, int32(0), transientProbe.destroyed.Load())

	_, ok = c.IndexMap.Load("dropped")
	require.False(t, ok, "dropped relation must be evicted on HouseKeeping")
	require.Equal(t, int32(1), droppedProbe.destroyed.Load())
}
