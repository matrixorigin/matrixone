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
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// Prefetch asks the CPU to start loading the cache line at each address, so
// that a later load of it finds it in cache. It is a hint only: it reads and
// changes nothing, never faults, and code is correct without it.
//
// Every address must point into live memory of mp: allocated (Alloc,
// MakeSlice and their kin) or mapped (Mmap). Prefetching anything else, the
// Go heap in particular, is an error. The rule is about ownership, not
// safety: a prefetch is worth its cost only on memory whose layout and
// lifetime the caller controls, and confining it to the caller's own pool
// keeps every use auditable against the memory's owner.
//
// Checking every address on every call would cost more than the prefetch
// saves, so the rule is enforced only while CheckPrefetch is on (tests turn
// it on); then an address outside mp's live memory panics.
func (mp *MPool) Prefetch(addrs []uintptr) {
	if len(addrs) == 0 {
		return
	}
	if prefetchChecked.Load() {
		mp.checkPrefetch(addrs)
	}
	prefetchAddrs(&addrs[0], len(addrs))
}

var prefetchChecked atomic.Bool

// CheckPrefetch turns on, or off, the check that every address given to
// Prefetch is in the live memory of the pool it is given to, and returns the
// previous setting. The check walks the pool's registries on every call: it
// is for tests, not production.
func CheckPrefetch(on bool) (was bool) {
	return prefetchChecked.Swap(on)
}

func (mp *MPool) checkPrefetch(addrs []uintptr) {
	if mp == nil {
		panic(moerr.NewInternalErrorNoCtx("prefetch without a mpool"))
	}
	ranges := mp.liveRanges()
	for _, addr := range addrs {
		inside := false
		for _, r := range ranges {
			if addr >= r[0] && addr < r[1] {
				inside = true
				break
			}
		}
		if !inside {
			panic(moerr.NewInternalErrorNoCtxf(
				"prefetch of %#x, which is not live memory of mpool %s", addr, mp.tag))
		}
	}
}

// liveRanges returns the [start, end) address ranges of mp's live
// allocations and mappings.
func (mp *MPool) liveRanges() (ranges [][2]uintptr) {
	add := func(start uintptr, size int64) {
		ranges = append(ranges, [2]uintptr{start, start + uintptr(size)})
	}
	if mp.noLock {
		// The owner's own maps: Prefetch runs on the owner's goroutine.
		for ptr, hdr := range mp.ptrs {
			add(uintptr(ptr), int64(hdr.allocSz))
		}
		for ptr, meta := range mp.accountedPtrs {
			add(uintptr(ptr), int64(meta.hdr.allocSz))
		}
	} else {
		for i := range globalPtrShards {
			shard := &globalPtrShards[i]
			shard.mu.Lock()
			for ptr, reg := range shard.m {
				if reg.owner.id == mp.id {
					add(uintptr(ptr), int64(reg.allocSz))
				}
			}
			for ptr, meta := range shard.accounted {
				if meta.hdr.poolId == mp.id {
					add(uintptr(ptr), int64(meta.hdr.allocSz))
				}
			}
			shard.mu.Unlock()
		}
	}
	mappedRegions.Lock()
	for ptr, region := range mappedRegions.m {
		if region.pool.id == mp.id {
			add(uintptr(ptr), region.size)
		}
	}
	mappedRegions.Unlock()
	return ranges
}
