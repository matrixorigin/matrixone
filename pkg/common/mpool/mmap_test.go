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

package mpool

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/stretchr/testify/require"
)

func liveMappings() int {
	n, _ := MappedRegions()
	return n
}

// cleanupOnce returns release as a function that runs it once, at the latest
// when the test ends, so that a failed assertion leaks nothing.
func cleanupOnce(t *testing.T, release func()) func() {
	release = sync.OnceFunc(release)
	t.Cleanup(release)
	return release
}

func TestMmapMunmap(t *testing.T) {
	mp := MustNew("mmap")
	defer DeleteMPool(mp)
	base, mappings := mp.CurrNB(), liveMappings()

	size := os.Getpagesize() + 1
	bs, err := mp.Mmap(size)
	require.NoError(t, err)
	require.Len(t, bs, size)
	require.Equal(t, base+int64(size), mp.CurrNB())
	require.Equal(t, mappings+1, liveMappings())
	_, bytes := MappedRegions()
	require.GreaterOrEqual(t, bytes, int64(size))
	for i := range bs {
		require.Zero(t, bs[i])
	}
	bs[size-1] = 1

	// A mapping is not an allocation: Free, Grow and ReallocZero refuse it,
	// leaving it mapped and charged.
	require.Panics(t, func() { mp.Free(bs) })
	_, err = mp.Grow(bs, 2*size, true)
	require.Error(t, err)
	_, err = mp.ReallocZero(bs, 2*size, true)
	require.Error(t, err)
	require.Equal(t, base+int64(size), mp.CurrNB())

	mp.Munmap(bs[:1])
	require.Equal(t, base, mp.CurrNB())
	require.Equal(t, mappings, liveMappings())

	// Nor is an allocation a mapping, and a mapping is unmapped once.
	require.Panics(t, func() { mp.Munmap(bs) })
	alloc, err := mp.Alloc(size, true)
	require.NoError(t, err)
	require.Panics(t, func() { mp.Munmap(alloc) })
	mp.Free(alloc)
	require.Equal(t, base, mp.CurrNB())

	_, err = mp.Mmap(0)
	require.Error(t, err)
	_, err = mp.Mmap(-1)
	require.Error(t, err)
}

func TestMmapSliceHugePages(t *testing.T) {
	huge := HugePageSize()
	if huge == 0 {
		t.Skip("no transparent huge pages on this host")
	}
	mp := MustNew("mmap-huge")
	defer DeleteMPool(mp)

	cells, err := MmapSlice[[2]uint64](int(2*huge/16), mp)
	require.NoError(t, err)
	defer MunmapSlice(mp, cells)
	start := reflect.ValueOf(cells).Pointer()
	require.Zero(t, start%uintptr(huge))
	cells[len(cells)-1][1] = 7

	// The kernel records the advice on the mapping itself.
	smaps, err := os.ReadFile("/proc/self/smaps")
	require.NoError(t, err)
	found := false
	for _, entry := range strings.Split(string(smaps), "\n") {
		if strings.HasPrefix(entry, fmt.Sprintf("%x-", start)) {
			found = true
		}
		if found && strings.HasPrefix(entry, "VmFlags:") {
			require.Contains(t, strings.Fields(entry), "hg")
			return
		}
	}
	t.Fatalf("mapping at %#x not found in smaps", start)
}

func TestMmapAccounted(t *testing.T) {
	registry, account := newTestAllocationAccount(t, 1<<20, 4)
	mp := MustNew("mmap-accounted")
	defer DeleteMPool(mp)

	bs, err := MmapSliceAccounted[uint64](1024, mp, account, testAllocationOwner, testAllocationSite)
	require.NoError(t, err)
	require.Equal(t, uint64(8192), account.Snapshot().Used)
	require.Equal(t, uint64(1), registry.LiveAllocationMetadata())

	// Over the account's limit: nothing is mapped or charged.
	_, err = mp.MmapAccounted(1<<20, account, testAllocationOwner, testAllocationSite)
	require.Error(t, err)
	require.Equal(t, uint64(8192), account.Snapshot().Used)
	require.Equal(t, uint64(1), registry.LiveAllocationMetadata())

	MunmapSlice(mp, bs)
	require.Zero(t, account.Snapshot().Used)
	require.Zero(t, registry.LiveAllocationMetadata())
	finalizeTestAllocationAccount(t, registry, account)
}

func TestMmapThroughAccountView(t *testing.T) {
	registry, account := newTestAllocationAccount(t, 1<<20, 4)
	mp := MustNew("mmap-view")
	defer DeleteMPool(mp)
	view, err := mp.WithAccount(account, testAllocationOwner, testAllocationSite, AllocationCapacityClassDefault)
	require.NoError(t, err)

	bs, err := view.Mmap(4096)
	require.NoError(t, err)
	require.Equal(t, uint64(4096), account.Snapshot().Used)
	mp.Munmap(bs)
	require.Zero(t, account.Snapshot().Used)
	finalizeTestAllocationAccount(t, registry, account)
}

func TestMmapNoLockTeardownUnmaps(t *testing.T) {
	mappings := liveMappings()
	mp := MustNewNoLock("mmap-nolock")
	bs, err := mp.Mmap(4096)
	require.NoError(t, err)
	require.Equal(t, mappings+1, liveMappings())
	DeleteMPool(mp)
	require.Equal(t, mappings, liveMappings())
	require.Panics(t, func() { mp.Munmap(bs) })
}

// A reserved mapping takes nothing from a pool or the global cap, and the two
// kinds of mapping cannot be released as each other.
func TestMmapReserved(t *testing.T) {
	mp := MustNewNoLock("mmap-reserved")
	deletePool := cleanupOnce(t, func() { DeleteMPool(mp) })
	mappings, used := liveMappings(), globalOffHeapUsed.Load()
	const n = 1 << 18 // 2 MiB
	words, err := MmapReserved[uint64](n)
	require.NoError(t, err)
	unmap := cleanupOnce(t, func() { MunmapReserved(words[:1]) })
	require.Len(t, words, n)
	require.Equal(t, n, cap(words))
	if huge := HugePageSize(); huge > 0 && huge <= 8*n {
		require.Zero(t, reflect.ValueOf(words).Pointer()%uintptr(huge))
	}
	for _, w := range words {
		require.Zero(t, w)
	}
	words[n-1] = 1
	require.Equal(t, mappings+1, liveMappings())
	require.Equal(t, used, globalOffHeapUsed.Load())
	require.Panics(t, func() { MunmapSlice(mp, words) })
	require.Panics(t, func() { MunmapReserved(words[1:]) })
	require.Equal(t, mappings+1, liveMappings(), "a refused release changes nothing")

	pooled, err := MmapSlice[uint64](n, mp)
	require.NoError(t, err)
	require.Panics(t, func() { MunmapReserved(pooled) })
	// The teardown of a pool unmaps its own regions only.
	deletePool()
	require.Equal(t, mappings+1, liveMappings())
	require.EqualValues(t, 1, words[n-1])

	unmap()
	require.Equal(t, mappings, liveMappings())
	require.Panics(t, func() { MunmapReserved(words) })
	MunmapReserved[uint64](nil)
	none, err := MmapReserved[uint64](0)
	require.NoError(t, err)
	require.Nil(t, none)
	_, err = MmapReserved[uint64](-1)
	require.Error(t, err)
}

// A wrong release is reported outside the registry's lock, which the reporter
// may need.
func TestMunmapReportsUnlocked(t *testing.T) {
	reports := 0
	previous := errutil.GetReportErrorFunc()
	t.Cleanup(func() { errutil.SetErrorReporter(previous) })
	errutil.SetErrorReporter(func(context.Context, error, int) {
		reports++
		MappedRegions()
	})
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		MunmapReserved(make([]byte, 1))
	}()
	select {
	case r := <-done:
		require.NotNil(t, r)
		require.Equal(t, 1, reports)
	case <-time.After(10 * time.Second):
		t.Fatal("the report waits for the registry's lock")
	}
}
