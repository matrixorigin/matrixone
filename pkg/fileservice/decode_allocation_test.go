// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package fileservice

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/fileservice/s3fifo"
	"github.com/stretchr/testify/require"
)

// A read that skips memory-cache writes decodes into a transient buffer: no cache admits it,
// its own included, and it holds no cache capacity. An ordinary read's decoded data is
// admitted only by its own cache.
func TestSkipMemoryCacheWritesDecodesTransient(t *testing.T) {
	ctx := context.Background()
	first := NewMemCache(fscache.ConstCapacity(4096), nil, nil, "")
	second := NewMemCache(fscache.ConstCapacity(4096), nil, nil, "")
	t.Cleanup(func() { first.Close(ctx); second.Close(ctx) })
	for _, policy := range []Policy{0, SkipMemoryCacheWrites} {
		func() {
			v := &IOVector{FilePath: "value", Policy: policy, Entries: []IOEntry{{Size: 3, ToCacheData: CacheOriginalData}}}
			defer v.Release()
			require.NoError(t, first.Read(ctx, v))
			require.NoError(t, decodeEntryBytes(ctx, v, []byte("abc"), first))
			require.Equal(t, "abc", string(v.Entries[0].CachedData.Bytes()))
			require.NoError(t, first.Update(ctx, v, false))
			if policy.Any(SkipMemoryCacheWrites) {
				require.Zero(t, first.cache.Used())
				require.Zero(t, first.backingBytes.Load())
			} else {
				require.Positive(t, first.cache.Used())
			}
		}()
		first.Flush(ctx)
	}
}

// Once the cache is full, a missed value the cache has seen no more often than the value it
// would displace decodes into a transient allocation and is not cached; seen more often, it
// decodes into the cache and takes that value's place.
func TestMemCacheDecodesUnadmittedMissTransiently(t *testing.T) {
	ctx := context.Background()
	backing := int64(DefaultCacheDataAllocator().BackingSize(3))
	cache := NewMemCache(fscache.ConstCapacity(3*backing), nil, nil, "")
	t.Cleanup(func() { cache.Close(ctx) })
	read := func(path string) (cached bool) {
		v := &IOVector{FilePath: path, Entries: []IOEntry{{Size: 3, ToCacheData: CacheOriginalData}}}
		defer v.Release()
		require.NoError(t, cache.Read(ctx, v))
		if !v.Entries[0].done {
			require.NoError(t, decodeEntryBytes(ctx, v, []byte("abc"), cache))
			require.NoError(t, cache.Update(ctx, v, false))
		}
		_, cached = cache.cache.(*s3fifo.DataCache).CurrentSeq(fscache.CacheKey{Path: path, Sz: 3, Representation: rawCacheFormat})
		return cached
	}
	for _, path := range []string{"a", "b", "c"} {
		require.True(t, read(path), "room for %s", path)
		require.True(t, read(path))
	}
	require.Equal(t, 3*backing, cache.cache.Used())
	require.False(t, read("d"), "seen less often than the residents")
	require.False(t, read("d"), "a tie")
	require.Equal(t, 3*backing, cache.backingBytes.Load(), "the transient decodes hold no cache memory")
	require.True(t, read("d"), "seen more often")
	require.Equal(t, 3*backing, cache.cache.Used())
}
