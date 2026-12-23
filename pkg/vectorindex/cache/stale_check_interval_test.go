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
