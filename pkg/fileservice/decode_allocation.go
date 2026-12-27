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

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

type cacheAllocationMode uint8

const (
	cacheAllocationNormal cacheAllocationMode = iota
	cacheAllocationTransient
)

type transientDecodeAllocator struct{ cache *MemCache }

func (a *transientDecodeAllocator) AllocateCacheData(ctx context.Context, size int) fscache.Data {
	return a.AllocateCacheDataWithHint(ctx, size, malloc.NoHints)
}

func (a *transientDecodeAllocator) AllocateCacheDataWithHint(_ context.Context, size int, hints malloc.Hints) fscache.Data {
	data := a.cache.uncachedAllocator.allocateCacheBytes(size, hints)
	data.cacheAdmissionOwner = a.cache.allocator.owner
	return data
}

func (a *transientDecodeAllocator) CopyToCacheData(ctx context.Context, raw []byte) fscache.Data {
	data := a.AllocateCacheDataWithHint(ctx, len(raw), malloc.NoClear)
	copy(data.Bytes(), raw)
	return data
}

func (a *transientDecodeAllocator) BackingSize(size int) int {
	return a.cache.uncachedAllocator.BackingSize(size)
}

func (i *IOEntry) allocatorForDecode(fallback CacheDataAllocator) CacheDataAllocator {
	if i.cacheAdmissionOwner != nil {
		if i.cacheAllocationMode == cacheAllocationTransient {
			return &i.cacheAdmissionOwner.transientDecoder
		}
	}
	return fallback
}

func (i *IOVector) resetCacheAdmission() {
	for idx := range i.Entries {
		entry := &i.Entries[idx]
		entry.cacheAdmissionOwner = nil
		entry.cacheAllocationMode = cacheAllocationNormal
	}
}

// cacheAdmitter is a cache that tells whether a missed value is worth putting into cache memory.
type cacheAdmitter interface {
	Admits(key fscache.CacheKey, size int64) bool
}

func (m *MemCache) prepareDecodeAllocation(v *IOVector) {
	if v.Policy.Any(SkipMemoryCacheWrites) {
		m.setDecodeAllocation(v, cacheAllocationTransient)
		return
	}
	m.admitDecodes(v)
}

// admitDecodes makes each entry of v not done that the cache would not admit decode into a
// transient allocation: once the cache is full, a value the cache has seen no more often than
// the value it would displace would only be allocated in the cache and evicted again.
func (m *MemCache) admitDecodes(v *IOVector) {
	admitter, ok := m.cache.(cacheAdmitter)
	if !ok {
		return
	}
	path, err := v.parsedFilePath()
	if err != nil {
		return
	}
	path.File = cleanObjectPath(path.File)
	for idx := range v.Entries {
		entry := &v.Entries[idx]
		if entry.done || entry.streams() {
			continue
		}
		size := entry.CachedDataSize
		if size <= 0 {
			size = entry.Size
		}
		key, eligible := v.cacheKeyClean(path.File, idx, true)
		if !eligible || size > 0 && !admitter.Admits(key, int64(m.BackingSize(int(size)))) {
			entry.cacheAdmissionOwner = m
			entry.cacheAllocationMode = cacheAllocationTransient
		}
	}
}

// setDecodeAllocation makes the entries of v not done allocate their decoded data under mode.
func (m *MemCache) setDecodeAllocation(v *IOVector, mode cacheAllocationMode) {
	for idx := range v.Entries {
		entry := &v.Entries[idx]
		if !entry.done {
			entryMode := mode
			if entry.ToCacheData.Decode != nil && !cacheableFormat(entry.ToCacheData.Format) {
				entryMode = cacheAllocationTransient
			}
			if entryMode != cacheAllocationNormal {
				entry.cacheAdmissionOwner = m
				entry.cacheAllocationMode = entryMode
			}
		}
	}
}
