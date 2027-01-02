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
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
)

// Concurrent updates, reads, deletes and evictions of a MemCache over its own allocator's
// buffers never let a reader see a buffer freed or reused for another key: each key's bytes
// carry its own pattern, checked on every hit. A retain after the last release or a second
// release panics in Bytes. Once flushed, the cache holds and reserves nothing.
func TestMemCacheConcurrentBufferLifetime(t *testing.T) {
	for _, notify := range []bool{false, true} {
		t.Run(fmt.Sprintf("callbacks=%v", notify), func(t *testing.T) {
			ctx := context.Background()
			var callbacks *CacheCallbacks
			if notify {
				noop := func(fscache.CacheKey, fscache.Data) {}
				callbacks = &CacheCallbacks{PostSet: []CacheCallbackFunc{noop}, PostEvict: []CacheCallbackFunc{noop}, PostGet: []CacheCallbackFunc{noop}}
			}
			cache := NewMemCache(fscache.ConstCapacity(256<<10), callbacks, nil, "")
			defer cache.Close(ctx)

			const paths, keys = 8, 64
			size := func(k int) int { return 512 + k*37 }
			pattern := func(p, k int) byte { return byte(p*keys + k + 1) }
			var hits atomic.Int64
			var wg sync.WaitGroup
			errs := make(chan error, 1)
			report := func(err error) {
				select {
				case errs <- err:
				default:
				}
			}
			for g := 0; g < 16; g++ {
				wg.Add(1)
				go func(seed int64) {
					defer wg.Done()
					r := rand.New(rand.NewSource(seed))
					for i := 0; i < 4000; i++ {
						p, k := r.Intn(paths), r.Intn(keys)
						path := fmt.Sprintf("p%d", p)
						switch op := r.Intn(20); {
						case op < 8:
							data := cache.AllocateCacheData(ctx, size(k))
							b := data.Bytes()
							for j := range b {
								b[j] = pattern(p, k)
							}
							vec := &IOVector{FilePath: path, Entries: []IOEntry{{Offset: int64(k), Size: int64(size(k)), CachedData: data}}}
							if err := cache.Update(ctx, vec, false); err != nil {
								report(err)
								return
							}
							vec.Release()
						case op < 18:
							vec := &IOVector{FilePath: path, Entries: []IOEntry{{Offset: int64(k), Size: int64(size(k))}}}
							if err := cache.Read(ctx, vec); err != nil {
								report(err)
								return
							}
							if vec.Entries[0].done {
								hits.Add(1)
								b := vec.Entries[0].CachedData.Bytes()
								if len(b) != size(k) {
									report(fmt.Errorf("%s/%d: %d bytes, want %d", path, k, len(b), size(k)))
								}
								for j := range b {
									if b[j] != pattern(p, k) {
										report(fmt.Errorf("%s/%d: byte %d is %d, want %d", path, k, j, b[j], pattern(p, k)))
										break
									}
								}
							}
							vec.Release()
						case op == 18:
							if err := cache.DeletePaths(ctx, []string{path}); err != nil {
								report(err)
								return
							}
						default:
							cache.EvictToTarget(ctx, int64(r.Intn(256<<10)))
						}
					}
				}(int64(g))
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}
			require.Greater(t, hits.Load(), int64(1000), "reads hit cached buffers")
			cache.Flush(ctx)
			require.Zero(t, cache.cache.Used())
			require.Zero(t, cache.reservedBytes.Load(), "every reservation was committed or released")
		})
	}
}

// Reserved data is charged in Used ahead of Set, claimed without double-counting when
// cached, and returned to Used if released without being cached.
func TestMemCacheReservationAccountsInUsedAndClaimsOnSet(t *testing.T) {
	ctx := context.Background()
	cache := NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "")
	defer cache.Close(ctx)

	reserved := cache.AllocateCacheData(ctx, 3)
	backing := reserved.(*Bytes).BackingSize()
	require.Equal(t, backing, reserved.(*Bytes).CacheReservationBytes())
	require.Equal(t, backing, cache.cache.Used())
	require.Equal(t, backing, cache.reservedBytes.Load())

	_, err := cache.cache.Set(ctx, fscache.CacheKey{Path: "reserved", Sz: 3}, reserved, fscache.ReadVersion{})
	require.NoError(t, err)
	require.Zero(t, reserved.(*Bytes).CacheReservationBytes(), "caching claims the reservation")
	require.Equal(t, backing, cache.cache.Used(), "claiming does not double-count Used")
	require.Zero(t, cache.reservedBytes.Load())
	reserved.Release()

	// Uninserted reserved data returns its bytes to Used once released (with DoNotReuse).
	uninserted := cache.AllocateCacheDataWithHint(ctx, 3, malloc.DoNotReuse)
	require.Equal(t, 2*backing, cache.cache.Used())
	uninserted.Release()
	require.Equal(t, backing, cache.cache.Used())
	require.Zero(t, cache.reservedBytes.Load())
}

func TestMemCacheEvictedBacking(t *testing.T) {
	for _, tc := range []struct {
		name               string
		oldHints, newHints malloc.Hints
		pin                bool
		reuse              bool
	}{
		{name: "exclusive", reuse: true},
		{name: "retained by callback", pin: true},
		{name: "old forbids reuse", oldHints: malloc.DoNotReuse},
		{name: "new forbids reuse", newHints: malloc.DoNotReuse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			const capacity = 64
			var held fscache.Data
			c := NewMemCache(fscache.ConstCapacity(capacity), &CacheCallbacks{
				PostEvict: []CacheCallbackFunc{func(_ fscache.CacheKey, data fscache.Data) {
					require.Equal(t, "first", string(data.Bytes()))
					if tc.pin {
						data.Retain()
						held = data
					}
				}},
			}, nil, "")
			defer c.Close(ctx)
			// Give every underlying allocation a distinct address.
			c.allocator = newBytesAllocator(malloc.NewClassAllocator(malloc.NewFixedSizeMakeAllocator))
			first := c.AllocateCacheDataWithHint(ctx, capacity, tc.oldHints)
			addr := &first.Bytes()[0]
			copy(first.Bytes(), "first")
			first.Slice(5)
			inserted, err := c.cache.Set(ctx, fscache.CacheKey{Path: "a", Sz: 5}, first, fscache.ReadVersion{})
			first.Release()
			require.NoError(t, err)
			require.True(t, inserted)

			func() {
				next := c.AllocateCacheDataWithHint(ctx, capacity-1, tc.newHints)
				defer next.Release()
				require.NotSame(t, first, next)
				require.Equal(t, tc.reuse, addr == &next.Bytes()[0])
				require.Equal(t, make([]byte, capacity-1), next.Bytes())
				require.Equal(t, int64(capacity), c.cache.Used())
				require.Equal(t, int64(capacity), c.reservedBytes.Load())
				if tc.pin {
					require.Same(t, first, held)
					require.Equal(t, int64(2*capacity), c.backingBytes.Load())
					copy(next.Bytes(), "next")
					require.Equal(t, "first", string(held.Bytes()))
					held.Release()
				}
				require.Equal(t, int64(capacity), c.backingBytes.Load())
				require.Panics(t, first.Retain)
			}()
			c.Flush(ctx)
			require.Zero(t, c.cache.Used())
			require.Zero(t, c.reservedBytes.Load())
			require.Zero(t, c.backingBytes.Load())
		})
	}
}

func TestMemCacheUpdateRejectedForeignBytes(t *testing.T) {
	ctx := t.Context()
	c := NewMemCache(fscache.ConstCapacity(1), nil, nil, "")
	defer c.Close(ctx)
	transient := &limitedReadAllocator{successes: 1}
	c.uncachedAllocator.allocator = transient

	source := NewBytes([]byte("oversized"))
	defer source.Release()
	v := &IOVector{FilePath: "foreign", Entries: []IOEntry{{Size: source.Size(), CachedData: source}}}
	require.NoError(t, c.Update(ctx, v, false))
	require.Zero(t, transient.calls)
	require.Zero(t, c.cache.Used())
	require.Equal(t, "oversized", string(source.Bytes()))

	// Reads still need a buffer even when the cache cannot admit it.
	data := c.CopyToCacheData(ctx, source.Bytes())
	require.Equal(t, source.Bytes(), data.Bytes())
	require.False(t, c.cacheAdmissionAllowed(data))
	data.Release()
	require.Equal(t, 1, transient.releases)
}

// The caller retains its own mutable buffer. Only the cache-owned copy is
// charged to this cache, including while a reader pins it after deletion.
func TestMemCacheUpdateForeignBytesLifetime(t *testing.T) {
	ctx := t.Context()
	const size = 4096
	c := NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "")
	defer c.Close(ctx)
	source := DefaultCacheDataAllocator().AllocateCacheData(ctx, size)
	defer source.Release()
	copy(source.Bytes(), "original")
	input := &IOVector{FilePath: "foreign", Entries: []IOEntry{{Size: size, CachedData: source}}}
	require.NoError(t, c.Update(ctx, input, false))
	copy(source.Bytes(), "modified")

	func() {
		read := &IOVector{FilePath: input.FilePath, Entries: []IOEntry{{Size: size}}}
		require.NoError(t, c.Read(ctx, read))
		defer read.Release()
		data := read.Entries[0].CachedData
		require.NotNil(t, data)
		require.Same(t, c.allocator.owner, data.(fscache.DataOwnership).CacheDataOwner())
		require.Equal(t, "original", string(data.Bytes()[:8]))
		charge := int64(c.BackingSize(size))
		require.Equal(t, charge, c.cache.Used())
		require.Zero(t, c.reservedBytes.Load())

		require.NoError(t, c.DeletePaths(ctx, []string{input.FilePath}))
		require.Zero(t, c.cache.Used())
		require.Equal(t, charge, c.backingBytes.Load())
		require.Equal(t, "original", string(data.Bytes()[:8]))
	}()
	require.Zero(t, c.backingBytes.Load())
}

// Run with -benchtime=30000x to exercise eviction and a fitting working set.
func BenchmarkMemCacheUpdateForeignBytes(b *testing.B) {
	const size = 4096
	ctx := b.Context()
	for _, mib := range []int64{32, 256} {
		b.Run(fmt.Sprintf("%dMiB", mib), func(b *testing.B) {
			c := NewMemCache(fscache.ConstCapacity(mib<<20), nil, nil, "")
			defer c.Close(ctx)
			paths := make([]string, 1024)
			for i := range paths {
				paths[i] = fmt.Sprintf("dir/item-%04d", i)
			}
			var seq atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					n := seq.Add(1)
					data := DefaultCacheDataAllocator().AllocateCacheData(ctx, size)
					v := IOVector{FilePath: paths[n%1024], Entries: []IOEntry{{
						Offset: int64(n) * size, Size: size, CachedData: data,
					}}}
					err := c.Update(ctx, &v, false)
					data.Release()
					if err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
		})
	}
}
