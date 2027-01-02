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

package malloc

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestCacheMmapIndependentBlocks(t *testing.T) {
	page := os.Getpagesize()
	if page > 32<<10 {
		t.Skip("two pages exceed the cache mapping batch")
	}
	f := NewFixedSizeMmapAllocator(uint64(page))
	unmap := func(d Deallocator) {
		t.Helper()
		d.Deallocate()
		require.Len(t, f.buffer1, 1)
		require.NoError(t, rawMunmap(<-f.buffer1))
	}
	first, releaseFirst, err := f.Allocate(compactCacheBacking, uint64(page))
	require.NoError(t, err)
	n := len(f.buffer2)
	require.Positive(t, n)
	require.LessOrEqual(t, (n+1)*page, 64<<10)
	require.Equal(t, page, cap(first))
	first[0] = 1

	// An ordinary allocation can take a spare. The first block must be
	// releasable without invalidating its neighbor, and vice versa.
	next, release, err := f.Allocate(NoHints, uint64(page))
	require.NoError(t, err)
	require.Len(t, f.buffer2, n-1)
	require.Zero(t, next[0])
	next[0] = 2
	require.Equal(t, byte(1), first[0])
	require.ErrorIs(t, rawMunmap(first[:page-1:page-1]), unix.EINVAL)
	unmap(releaseFirst)
	require.Equal(t, byte(2), next[0])
	unmap(release)
	for range n - 1 {
		_, release, err := f.Allocate(NoHints, uint64(page))
		require.NoError(t, err)
		unmap(release)
	}
	require.Empty(t, f.buffer2)
}

func TestCacheMmapSingleBlock(t *testing.T) {
	page := uint64(os.Getpagesize())
	for _, tc := range []struct {
		size  uint64
		hints Hints
	}{
		{page, NoHints},
		{page, compactCacheBacking | DoNotReuse},
		{page / 2, compactCacheBacking},
		{64 << 10, compactCacheBacking},
	} {
		f := NewFixedSizeMmapAllocator(tc.size)
		data, err := f.newMapping(tc.hints)
		require.NoError(t, err)
		require.Empty(t, f.buffer2)
		require.NoError(t, rawMunmap(data))
	}
}
