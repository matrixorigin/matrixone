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

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

// RecentCache keeps the data that one goroutine read last, up to a number of
// bytes. It is for a goroutine that looks up neighbors one by one: they are in
// the same few blocks, which a full memory cache does not take in, because it
// prefers data that is read more often. It is not safe for concurrent use.
type RecentCache struct {
	capacity int64
	size     int64
	entries  []recentEntry // oldest first
}

type recentEntry struct {
	key  fscache.CacheKey
	data fscache.Data
}

var _ IOVectorCache = new(RecentCache)

func NewRecentCache(capacity int64) *RecentCache {
	return &RecentCache{capacity: capacity}
}

type recentCacheKey struct{}

// WithRecentCache makes the reads of blocks with ctx use the cache.
func WithRecentCache(ctx context.Context, cache *RecentCache) context.Context {
	return context.WithValue(ctx, recentCacheKey{}, cache)
}

// CachesFromContext returns the cache of WithRecentCache for IOVector.Caches.
func CachesFromContext(ctx context.Context) []IOVectorCache {
	if cache, ok := ctx.Value(recentCacheKey{}).(*RecentCache); ok {
		return []IOVectorCache{cache}
	}
	return nil
}

func (c *RecentCache) visit(vector *IOVector, cacheOnly bool, fn func(*IOEntry, fscache.CacheKey)) error {
	path, err := vector.cachePath()
	if err != nil {
		return err
	}
	file := cleanObjectPath(path.File)
	for i := range vector.Entries {
		entry := &vector.Entries[i]
		if entry.streams() || entry.admitCachedData != nil {
			continue
		}
		if key, ok := vector.cacheKeyClean(file, i, cacheOnly); ok {
			fn(entry, key)
		}
	}
	return nil
}

func (c *RecentCache) Read(_ context.Context, vector *IOVector) error {
	return c.visit(vector, false, func(entry *IOEntry, key fscache.CacheKey) {
		if entry.done {
			return
		}
		for i := len(c.entries) - 1; i >= 0; i-- {
			if c.entries[i].key == key {
				entry.CachedData = c.entries[i].data
				entry.CachedData.Retain()
				entry.done, entry.fromCache = true, c
				return
			}
		}
	})
}

func (c *RecentCache) Update(_ context.Context, vector *IOVector, _ bool) error {
	return c.visit(vector, true, func(entry *IOEntry, key fscache.CacheKey) {
		if entry.CachedData == nil || entry.fromCache == c || entry.CachedData.Capacity() > c.capacity {
			return
		}
		entry.CachedData.Retain()
		c.entries = append(c.entries, recentEntry{key, entry.CachedData})
		c.size += entry.CachedData.Capacity()
		c.shrink(c.capacity)
	})
}

// shrink drops the oldest entries until the others have at most size bytes.
func (c *RecentCache) shrink(size int64) {
	n := 0
	for ; c.size > size; n++ {
		c.size -= c.entries[n].data.Capacity()
		c.entries[n].data.Release()
	}
	kept := copy(c.entries, c.entries[n:])
	clear(c.entries[kept:])
	c.entries = c.entries[:kept]
}

func (c *RecentCache) Flush(context.Context) { c.shrink(0) }

func (c *RecentCache) DeletePaths(context.Context, []string) error {
	c.shrink(0)
	return nil
}

func (c *RecentCache) Evict(_ context.Context, done chan int64) {
	c.shrink(0)
	if done != nil {
		done <- 0
	}
}

func (c *RecentCache) Close(context.Context) { c.shrink(0) }
