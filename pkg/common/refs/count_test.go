// Copyright 2021 Matrix Origin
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

package refs

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCount(t *testing.T) {
	var c Count
	require.False(t, c.TryRetain())
	require.False(t, c.TryRelease())
	require.Zero(t, c.Load())
	require.Panics(t, c.Retain)

	c.Store(1)
	c.Retain()
	require.True(t, c.TryRetain())
	c.Add(2)
	require.Equal(t, int32(5), c.Load())
	require.False(t, c.Release())
	require.False(t, c.TryRelease())
	require.False(t, c.Release())
	require.False(t, c.TryRelease())
	require.True(t, c.Release())
	require.Panics(t, func() { c.Release() })

	c.Store(1)
	require.True(t, c.TryRelease())
	require.False(t, c.TryRelease())
	require.Zero(t, c.Load())
}

// Exactly one of the concurrent releases is the last.
func TestCountConcurrent(t *testing.T) {
	const workers = 16
	for _, release := range []func(*Count) bool{(*Count).Release, (*Count).TryRelease} {
		var c Count
		c.Store(1)
		var last atomic.Int32
		var wg sync.WaitGroup
		for range workers {
			c.Retain()
			wg.Go(func() {
				for range 1000 {
					if c.TryRetain() && release(&c) {
						last.Add(1)
					}
				}
				if release(&c) {
					last.Add(1)
				}
			})
		}
		if release(&c) {
			last.Add(1)
		}
		wg.Wait()
		require.Equal(t, int32(1), last.Load())
		require.Zero(t, c.Load())
		require.False(t, c.TryRetain())
	}
}

func TestLockedCount(t *testing.T) {
	var c LockedCount
	require.False(t, c.TryRelease())
	require.Panics(t, func() { c.Release() })
	require.Equal(t, LockedCount(0), c)
	c.Retain()
	c.Retain()
	c.Retain()
	require.False(t, c.Release())
	require.False(t, c.TryRelease())
	require.True(t, c.TryRelease())
	c.Retain()
	require.True(t, c.Release())
}

func TestKeyedCount(t *testing.T) {
	m := make(KeyedCount[string])
	require.True(t, m.Release("a"))
	m.Retain("a")
	m.Retain("a")
	m.Retain("b")
	require.False(t, m.Release("a"))
	require.Equal(t, KeyedCount[string]{"a": 1, "b": 1}, m)
	require.True(t, m.Release("a"))
	require.True(t, m.Release("a"))
	require.Equal(t, KeyedCount[string]{"b": 1}, m)
}
