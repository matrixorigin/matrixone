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

type nonEvictingDecodeAllocator struct{ cache *MemCache }

func (a *nonEvictingDecodeAllocator) AllocateCacheData(ctx context.Context, size int) fscache.Data {
	return a.AllocateCacheDataWithHint(ctx, size, malloc.NoHints)
}

func (a *nonEvictingDecodeAllocator) AllocateCacheDataWithHint(ctx context.Context, size int, hints malloc.Hints) fscache.Data {
	m := a.cache
	if m.cannotReserveWithoutEviction(int64(size)) {
		return m.transientDecoder.AllocateCacheDataWithHint(ctx, size, hints)
	}
	backing := m.BackingSize(size)
	m.capacityMu.Lock()
	_, pressure := memoryCachePressureTarget(m.cache.Capacity())
	if !m.isClosed() && !pressure && m.backingBytes.Load() <= m.cache.Capacity() {
		if data := m.reuseReservedCacheData(size, backing, hints); data != nil {
			m.capacityMu.Unlock()
			return data
		}
		if int64(backing) <= m.cache.Capacity()-m.backingBytes.Load() &&
			int64(backing) <= m.cache.Capacity()-m.cache.Used()-m.reservedBytes.Load() {
			m.reservedBytes.Add(int64(backing))
			m.backingBytes.Add(int64(backing))
			reservation := &memoryCacheReservation{cache: m, bytes: int64(backing)}
			m.capacityMu.Unlock()
			data, err := m.allocator.tryAllocateCacheBytes(size, hints)
			if err != nil {
				reservation.release()
				panic(err)
			}
			data.reservation = reservation
			return data
		}
	}
	m.capacityMu.Unlock()
	return m.transientDecoder.AllocateCacheDataWithHint(ctx, size, hints)
}

func (a *nonEvictingDecodeAllocator) CopyToCacheData(ctx context.Context, raw []byte) fscache.Data {
	data := a.AllocateCacheDataWithHint(ctx, len(raw), malloc.NoClear)
	copy(data.Bytes(), raw)
	return data
}

func (a *nonEvictingDecodeAllocator) BackingSize(size int) int { return a.cache.BackingSize(size) }

// This is a negative hint, never an admission grant. Pending reservations may
// include reusable idle buffers or an active fill another read can join. When
// there are none, a known full cache needs no allocator/pressure locks or fill
// coordination: this read will remain transient. Concurrent release may make
// this conservative; actual allocation still validates and reserves capacity.
func (m *MemCache) cannotReserveWithoutEviction(size int64) bool {
	return size <= 0 || m.isClosed() ||
		(m.reservedBytes.Load() == 0 && size > m.cache.Capacity()-m.backingBytes.Load())
}

// Called under capacityMu by conditional cache publication. The backing charge
// also covers this fill, so it must fit without releasing any resident buffer.
func (m *MemCache) nonEvictingPublicationAllowed() bool {
	return !m.isClosed() && m.backingBytes.Load() <= m.cache.Capacity()
}

func (i *IOEntry) allocatorForDecode(fallback CacheDataAllocator) CacheDataAllocator {
	if i.decodeAllocator != nil {
		return i.decodeAllocator
	}
	return fallback
}

// A late scan may reuse shared data only while its caller pins a write-once
// object. Otherwise go straight to storage and keep the decode transient.
func (i *IOVector) prepareFileRead(memory *MemCache) (storageOnly bool) {
	policy := i.Policy
	storageOnly = policy&(MemoryCacheNoEvict|PinnedObjectLifetime) == MemoryCacheNoEvict || cachePathHasAlias(i.FilePath)
	if storageOnly {
		policy |= SkipMemoryCacheWrites
	}
	i.prepareDecodeAllocation(memory, policy)
	return storageOnly
}

func (i *IOVector) prepareDecodeAllocation(memory *MemCache, policy Policy) {
	for idx := range i.Entries {
		entry := &i.Entries[idx]
		entry.decodeAllocator = nil
		if memory == nil || entry.done || entry.ToCacheData.Decode == nil {
			continue
		}
		switch {
		case policy.Any(SkipMemoryCacheWrites) || !cacheableFormat(entry.ToCacheData.Format):
			entry.decodeAllocator = &memory.transientDecoder
		case policy.Any(MemoryCacheNoEvict):
			entry.decodeAllocator = &memory.nonEvictingDecoder
		}
	}
}
