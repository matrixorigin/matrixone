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

package docfilter

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// MemoryAdmission is the narrow physical-memory contract used by CN resource
// throttlers. It intentionally matches rscthrottler.RSCThrottler without
// coupling filter ownership to the CN service implementation.
type MemoryAdmission interface {
	Acquire(int64) (int64, bool)
	Release(int64) int64
}

// MemoryAdmissionError means the local CN could not prove enough physical
// headroom for the filter's build/reconstruction peak. Callers must surface or
// retry the query; silently disabling a prefilter can change Top-K results.
type MemoryAdmissionError struct {
	Requested int64
}

func (e *MemoryAdmissionError) Error() string {
	return fmt.Sprintf(
		"docfilter: physical-memory admission denied for %d bytes",
		e.Requested,
	)
}

// AdmissionForService resolves the production CN throttler at the allocation
// site. Tests and non-CN processes legitimately return nil and retain the
// ordinary Build/New behavior.
func AdmissionForService(service string) MemoryAdmission {
	rt := moruntime.ServiceRuntime(service)
	if rt == nil {
		return nil
	}
	value, ok := rt.GetGlobalVariables(moruntime.CNMemoryThrottler)
	if !ok {
		return nil
	}
	admission, _ := value.(MemoryAdmission)
	return admission
}

// AcquireMemory reserves bytes with admission for an allocation outside a filter (a
// search's working memory); the returned release, nil when nothing was reserved, gives
// it back. A refusal is a *MemoryAdmissionError.
func AcquireMemory(admission MemoryAdmission, bytes int64) (func(), error) {
	return acquireMemory(admission, bytes)
}

func acquireMemory(admission MemoryAdmission, bytes int64) (func(), error) {
	if admission == nil || bytes <= 0 {
		return nil, nil
	}
	if _, ok := admission.Acquire(bytes); !ok {
		return nil, &MemoryAdmissionError{Requested: bytes}
	}
	// Keep the reservation until a current RSS sample can take over accounting
	// for any allocation that remains resident after its logical owner releases
	// it. This applies equally to producer scratch/payload memory and to
	// consumer-side reconstructed filters; centralizing the handoff here keeps
	// every success and rollback path on the same release contract.
	return func() {
		refreshBeforeRelease(admission)
		admission.Release(bytes)
	}, nil
}

// refreshBeforeRelease closes the gap between dropping a forward-looking
// reservation and the next admission observing the allocation (or allocator-
// retained pages after Free) in RSS. The production throttler exposes these
// optional methods; the narrow base interface keeps tests and non-CN callers
// independent of its implementation.
func refreshBeforeRelease(admission MemoryAdmission) {
	type refreshDecider interface {
		ShouldRefreshBeforeRelease() bool
	}
	type forceRefresher interface {
		ForceRefresh()
	}

	decider, hasDecider := admission.(refreshDecider)
	if hasDecider && !decider.ShouldRefreshBeforeRelease() {
		return
	}
	if refresher, ok := admission.(forceRefresher); ok {
		refresher.ForceRefresh()
	}
}

// cbitmapBuildPeakUpperBound covers the largest dense representation the
// router may select. Serialization writes directly into the final Go payload,
// so the peak is one live C object plus that payload, with no intermediate C
// serialization buffer.
func cbitmapBuildPeakUpperBound(maxBits uint64) int64 {
	const cbitmapObjectBytes = uint64(3 * 8)
	bitmapBytes := ((maxBits + 63) / 64) * 8
	// While serializing, the live C object and the final tagged Go payload
	// coexist. There is no intermediate C serialization buffer.
	const serializedHeaderBytes = uint64(2 * 8)
	return int64(
		cbitmapObjectBytes + bitmapBytes +
			1 + serializedHeaderBytes + bitmapBytes,
	)
}

func sorted64BuildPeakUpperBound(v *vector.Vector) (int64, bool) {
	return sorted64BuildPeakUpperBoundForCount(integerValueCountUpperBound(v))
}

func sorted64BuildPeakUpperBoundForCount(count uint64) (int64, bool) {
	// Tagged construction uses one aligned scratch word before the canonical
	// [count][values] payload and shifts left in the same allocation.
	if count > uint64((math.MaxInt64/8)-2) {
		return 0, false
	}
	return int64((count + 2) * 8), true
}

func buildAllocationBytes(v *vector.Vector) (int64, bool) {
	if v == nil {
		return 0, false
	}
	if SupportsBitset(*v.GetType()) {
		valueRange, ok := integerValueRange(v)
		if !ok {
			return 0, false
		}
		sortedBytes, ok := sorted64BuildPeakUpperBoundForCount(valueRange.count)
		if !ok {
			return 0, false
		}
		bitCap := cbitmapBitCapForCount(valueRange.count)
		if bitCap == 0 || valueRange.count == 0 {
			return sortedBytes, true
		}
		base := uint64(0)
		if CbitmapUseOffset {
			base = valueRange.min
		}
		span := valueRange.max - base
		if span >= bitCap {
			return sortedBytes, true
		}
		return cbitmapBuildPeakUpperBound(span + 1), true
	}
	cBytes, ok := bloomfilter.EstimateCBloomFilterMemoryBytes(
		int64(v.Length()), bloomFpProbability)
	if !ok || cBytes > (math.MaxInt64-1)/2 {
		return 0, false
	}
	// The live C bloom and the final tagged Go payload coexist during marshal.
	return cBytes*2 + 1, true
}

func reconstructAllocationBytes(tag byte, payload []byte) (int64, bool) {
	switch tag {
	case TagSorted64:
		// The payload itself is the live filter and remains Go-owned.
		// Charge the consumer CN for the serialized payload size: these
		// bytes become long-lived reader state and would otherwise
		// accumulate outside the throttler across many concurrent remote
		// sparse filters.
		if len(payload) > math.MaxInt64-1 {
			return 0, false
		}
		return int64(len(payload)), true
	case TagCbitmap:
		// The wire payload remains reachable through FilterHint while the
		// reconstructed C object is live. The C object has one additional
		// uint64 header word: payload + (payload + 8).
		if uint64(len(payload)) > uint64((math.MaxInt64-8)/2) {
			return 0, false
		}
		return int64(len(payload))*2 + 8, true
	case TagBloom:
		// Unmarshal copies the complete wire payload into C-owned memory while
		// the transported bytes remain live in FilterHint.
		if uint64(len(payload)) > uint64(math.MaxInt64/2) {
			return 0, false
		}
		return int64(len(payload)) * 2, true
	case TagCRoaring:
		return croaringLoadBytes(payload)
	case TagPagedBitmap:
		return pagedBitmapLoadBytes(payload)
	default:
		return 0, false
	}
}

// Bytes CRoaring may allocate while it loads a portable roaring64: per container,
// its struct, allocator slack on its data, a slot in the container array, an ART
// leaf, its share of ART inner nodes (pools grown by realloc) and of the temporary
// 32-bit bitmap; plus a fixed part for the bitmap and the empty pools.
const (
	croaringLoadContainerBytes = uint64(384)
	croaringLoadFixedBytes     = uint64(64 << 10)
)

// croaringLoadBytes bounds the memory of loading payload, a portable roaring64:
// the retained payload, a copy of the container data, and per-container and fixed
// overheads.
func croaringLoadBytes(payload []byte) (int64, bool) {
	containers, ok := croaringContainerCount(payload)
	if !ok {
		return 0, false
	}
	n := uint64(len(payload))
	if n > uint64(math.MaxInt64)/(2*croaringLoadContainerBytes) {
		return 0, false
	}
	return int64(2*n + containers*croaringLoadContainerBytes + croaringLoadFixedBytes), true
}

// croaringContainerCount returns the number of containers of a portable roaring64,
// or false when the payload is not one.
func croaringContainerCount(payload []byte) (uint64, bool) {
	const (
		serialCookie      = 12347
		serialCookieNoRun = 12346
		noOffsetThreshold = 4
		arrayMaxCard      = 4096
		bitsetBytes       = 8192
	)
	pos := uint64(0)
	n := uint64(len(payload))
	take := func(k uint64) (uint64, bool) {
		if k > n-pos {
			return 0, false
		}
		start := pos
		pos += k
		return start, true
	}
	at, ok := take(8)
	if !ok {
		return 0, false
	}
	buckets := binary.LittleEndian.Uint64(payload[at:])
	if buckets > math.MaxUint32 {
		return 0, false
	}
	containers := uint64(0)
	for range buckets {
		if _, ok = take(4); !ok {
			return 0, false
		}
		if at, ok = take(4); !ok {
			return 0, false
		}
		cookie := binary.LittleEndian.Uint32(payload[at:])
		hasRun := cookie&0xFFFF == serialCookie
		var size uint64
		switch {
		case hasRun:
			size = uint64(cookie>>16) + 1
		case cookie == serialCookieNoRun:
			if at, ok = take(4); !ok {
				return 0, false
			}
			sz := int32(binary.LittleEndian.Uint32(payload[at:]))
			if sz < 0 || sz > 1<<16 {
				return 0, false
			}
			size = uint64(sz)
		default:
			return 0, false
		}
		runs := uint64(0)
		if hasRun {
			if runs, ok = take((size + 7) / 8); !ok {
				return 0, false
			}
		}
		keyCards, ok := take(4 * size)
		if !ok {
			return 0, false
		}
		if !hasRun || size >= noOffsetThreshold {
			if _, ok = take(4 * size); !ok {
				return 0, false
			}
		}
		for k := uint64(0); k < size; k++ {
			card := uint64(binary.LittleEndian.Uint16(payload[keyCards+4*k+2:])) + 1
			switch {
			case hasRun && payload[runs+k/8]&(1<<(k%8)) != 0:
				if at, ok = take(2); !ok {
					return 0, false
				}
				_, ok = take(4 * uint64(binary.LittleEndian.Uint16(payload[at:])))
			case card > arrayMaxCard:
				_, ok = take(bitsetBytes)
			default:
				_, ok = take(2 * card)
			}
			if !ok {
				return 0, false
			}
		}
		containers += size
	}
	return containers, true
}

type sharedMemoryRelease struct {
	refs    refs.Count
	release func()
}

func newSharedMemoryRelease(release func()) *sharedMemoryRelease {
	if release == nil {
		return nil
	}
	lease := &sharedMemoryRelease{release: release}
	lease.refs.Store(1)
	return lease
}

func (l *sharedMemoryRelease) share() {
	if l != nil {
		l.refs.Add(1)
	}
}

// tryShare adds a reference unless the last one is already released; a nil lease has no
// reference to take.
func (l *sharedMemoryRelease) tryShare() bool {
	return l == nil || l.refs.TryRetain()
}

func (l *sharedMemoryRelease) free() {
	if l != nil && l.refs.TryRelease() {
		l.release()
		l.release = nil
	}
}
