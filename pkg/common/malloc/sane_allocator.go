// Copyright 2024 Matrix Origin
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
	"runtime"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/prometheus/client_golang/prometheus"
)

/*
#include <stdlib.h>
*/
import "C"

// SimpleCAllocator is the MPool's allocator: a thin wrapper of the native
// allocator's malloc, calloc, realloc and free, with usage metrics.
type SimpleCAllocator struct {
	allocateBytesCounter   prometheus.Counter
	inuseBytesGauge        prometheus.Gauge
	allocateObjectsCounter prometheus.Counter
	inuseObjectsGauge      prometheus.Gauge
	// absoluteInuseGauge publishes instantaneous in-use bytes (not deltas). Nil disables reporting.
	absoluteInuseGauge prometheus.Gauge

	allocateBytes   *ShardedCounter[uint64, atomic.Uint64, *atomic.Uint64]
	inuseBytes      *ShardedCounter[int64, atomic.Int64, *atomic.Int64]
	allocateObjects *ShardedCounter[uint64, atomic.Uint64, *atomic.Uint64]
	inuseObjects    *ShardedCounter[int64, atomic.Int64, *atomic.Int64]
	updating        atomic.Bool
	// currentInuse mirrors allocator in-use bytes and feeds absoluteInuseGauge.
	currentInuse atomic.Int64

	// freedSinceTrim counts bytes freed since the last trim. Only the update
	// callback touches it, so frees pay nothing for trimming.
	freedSinceTrim uint64
	trim           func()
}

// trimFreedBytes is how many bytes must be freed before the update callback
// asks the native allocator to return its free pages. glibc keeps freed pages
// in its arenas; the OS then reports them as used, and execution admission,
// which samples available memory, rejects work for memory that is idle.
const trimFreedBytes = 64 << 20

func NewSimpleCAllocator(
	allocateBytesCounter prometheus.Counter,
	inuseBytesGauge prometheus.Gauge,
	allocateObjectsCounter prometheus.Counter,
	inuseObjectsGauge prometheus.Gauge,
	absoluteInuseGauge prometheus.Gauge,
) *SimpleCAllocator {
	return &SimpleCAllocator{
		allocateBytesCounter:   allocateBytesCounter,
		inuseBytesGauge:        inuseBytesGauge,
		allocateObjectsCounter: allocateObjectsCounter,
		inuseObjectsGauge:      inuseObjectsGauge,
		absoluteInuseGauge:     absoluteInuseGauge,
		allocateBytes:          NewShardedCounter[uint64, atomic.Uint64](runtime.GOMAXPROCS(0)),
		inuseBytes:             NewShardedCounter[int64, atomic.Int64](runtime.GOMAXPROCS(0)),
		allocateObjects:        NewShardedCounter[uint64, atomic.Uint64](runtime.GOMAXPROCS(0)),
		inuseObjects:           NewShardedCounter[int64, atomic.Int64](runtime.GOMAXPROCS(0)),
		trim:                   nativeTrim,
	}
}

// Malloc does not clear the memory.
func (sca *SimpleCAllocator) Malloc(size uint64) ([]byte, error) {
	return sca.allocate(size, false)
}

// Allocate returns zeroed memory.
func (sca *SimpleCAllocator) Allocate(size uint64) ([]byte, error) {
	return sca.allocate(size, true)
}

func (sca *SimpleCAllocator) allocate(size uint64, clearMemory bool) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	var ptr unsafe.Pointer
	if clearMemory {
		ptr = nativeCalloc(size)
	} else {
		ptr = nativeMalloc(size)
	}
	if ptr == nil {
		return nil, moerr.NewOOMNoCtx()
	}
	sca.allocateBytes.Add(size)
	sca.inuseBytes.Add(int64(size))
	sca.currentInuse.Add(int64(size))
	sca.allocateObjects.Add(1)
	sca.inuseObjects.Add(1)
	sca.triggerUpdate()
	return unsafe.Slice((*byte)(ptr), size), nil
}

// ReallocZero resizes an allocation whose stable backing size is oldSize and
// zeros bytes beyond old's logical length. old may be a reduced-capacity view;
// allocator provenance must never be inferred from that mutable view.
func (sca *SimpleCAllocator) ReallocZero(old []byte, oldSize, size uint64) ([]byte, error) {
	oldLength := uint64(len(old))

	if oldSize == 0 {
		if oldLength != 0 || cap(old) != 0 {
			return old, moerr.NewInternalErrorNoCtx(
				"non-empty allocation has zero recorded size",
			)
		}
		if size == 0 {
			return nil, nil
		}
		return sca.Allocate(size)
	}
	oldptr := unsafe.Pointer(unsafe.SliceData(old))
	if oldptr == nil {
		return old, moerr.NewInternalErrorNoCtx(
			"recorded allocation has nil base pointer",
		)
	}
	if oldLength > oldSize || uint64(cap(old)) > oldSize {
		return old, moerr.NewInternalErrorNoCtxf(
			"allocation view exceeds recorded size, len %d, cap %d, recorded %d",
			oldLength,
			cap(old),
			oldSize,
		)
	}

	if size == 0 {
		nativeFree(oldptr)
		sca.recordReallocation(oldSize, 0)
		sca.inuseObjects.Add(-1)
		sca.triggerUpdate()
		return nil, nil
	}

	ptr := nativeRealloc(oldptr, size)
	if ptr == nil {
		return old, moerr.NewOOMNoCtx()
	}
	slice := unsafe.Slice((*byte)(ptr), size)
	if size > oldLength {
		clear(slice[oldLength:])
	}
	sca.recordReallocation(oldSize, size)
	sca.triggerUpdate()
	return slice, nil
}

func (sca *SimpleCAllocator) Deallocate(slice []byte, size uint64) {
	if cap(slice) == 0 {
		// free(nil) is a no-op.
		if size != 0 {
			panic(moerr.NewInternalErrorNoCtxf("deallocate size mismatch, expected %d, got 0", size))
		}
		return
	}

	if cap(slice) != int(size) {
		panic(moerr.NewInternalErrorNoCtxf("deallocate size mismatch, expected %d, got %d", size, cap(slice)))
	}

	nativeFree(unsafe.Pointer(unsafe.SliceData(slice)))

	sca.inuseBytes.Add(-int64(size))
	sca.currentInuse.Add(-int64(size))
	sca.inuseObjects.Add(-1)
	sca.triggerUpdate()
}

func (sca *SimpleCAllocator) recordReallocation(oldSize, newSize uint64) {
	if newSize > oldSize {
		delta := newSize - oldSize
		sca.allocateBytes.Add(delta)
		sca.inuseBytes.Add(int64(delta))
		sca.currentInuse.Add(int64(delta))
	} else if newSize < oldSize {
		delta := oldSize - newSize
		sca.inuseBytes.Add(-int64(delta))
		sca.currentInuse.Add(-int64(delta))
	}
}

func maxIntValue() int {
	return int(^uint(0) >> 1)
}

func (sca *SimpleCAllocator) triggerUpdate() {
	const simpleCAllocatorUpdateWindow = time.Second
	if sca.updating.CompareAndSwap(false, true) {
		time.AfterFunc(simpleCAllocatorUpdateWindow, func() {
			var allocated uint64
			sca.allocateBytes.Each(func(v *atomic.Uint64) {
				allocated += v.Swap(0)
			})
			if sca.allocateBytesCounter != nil {
				sca.allocateBytesCounter.Add(float64(allocated))
			}

			var inuseDelta int64
			sca.inuseBytes.Each(func(v *atomic.Int64) {
				inuseDelta += v.Swap(0)
			})
			if sca.inuseBytesGauge != nil {
				sca.inuseBytesGauge.Add(float64(inuseDelta))
			}

			if sca.allocateObjectsCounter != nil {
				var n uint64
				sca.allocateObjects.Each(func(v *atomic.Uint64) {
					n += v.Swap(0)
				})
				sca.allocateObjectsCounter.Add(float64(n))
			}

			if sca.inuseObjectsGauge != nil {
				var n int64
				sca.inuseObjects.Each(func(v *atomic.Int64) {
					n += v.Swap(0)
				})
				sca.inuseObjectsGauge.Add(float64(n))
			}

			// In-use bytes change by what was allocated minus what was freed.
			if freed := int64(allocated) - inuseDelta; freed > 0 {
				sca.freedSinceTrim += uint64(freed)
			}
			if sca.freedSinceTrim >= trimFreedBytes {
				sca.freedSinceTrim = 0
				sca.trim()
			}

			// absolute off-heap in-use across all mpools sharing this allocator
			if sca.absoluteInuseGauge != nil {
				sca.absoluteInuseGauge.Set(float64(sca.currentInuse.Load()))
			}

			sca.updating.Store(false)
		})
	}
}
