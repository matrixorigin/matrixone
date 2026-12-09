// Copyright 2022 Matrix Origin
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

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

// Bytes is a reference-counted byte buffer, optionally backed by an
// allocator. Misuse is detected and panics: use after the last Release,
// releasing more times than retained, and retaining an already-released
// object are all programming errors.
type Bytes struct {
	bytes       []byte
	deallocator malloc.Deallocator
	owner       *fscache.DataOwner
	reservation cacheDataReservation
	// doNotReuse preserves malloc.DoNotReuse across the MemCache's internal
	// pending-allocation pool. Such callers require Release to return the
	// allocation to the underlying allocator immediately.
	doNotReuse bool
	// cacheAdmissionOwner identifies a cache that deliberately allocated this
	// as a transient read buffer because it could not reserve cache capacity.
	cacheAdmissionOwner *fscache.DataOwner
	refs                refs.Count
	// frame keeps a few bytes of the content inline, around bytes: the content
	// is frame[:frameHead], then bytes, then frame[frameHead:frameHead+frameTail].
	// A cache entry whose payload is a power of two plus a small header then
	// takes an allocation of exactly the payload's size, without another
	// allocation for the header. frameTag is the framer's, and kept with it.
	frame     [BytesFrameSize]byte
	frameHead uint8
	frameTail uint8
	frameTag  uint8
}

// BytesFrameSize is the most content bytes a Bytes keeps inline.
const BytesFrameSize = 48

// SetBytesFrame frames data, a Bytes just allocated and filled, with head
// before and tail after its bytes, kept inline, and tags it. It reports false,
// changing nothing, when data is not a Bytes, is already framed or the frame
// does not fit.
func SetBytesFrame(data fscache.Data, head, tail []byte, tag uint8) bool {
	b, ok := data.(*Bytes)
	if !ok || b.framed() || len(head)+len(tail) > BytesFrameSize {
		return false
	}
	copy(b.frame[:], head)
	copy(b.frame[len(head):], tail)
	b.frameHead, b.frameTail, b.frameTag = uint8(len(head)), uint8(len(tail)), tag
	return true
}

// SetBytesFrameTag changes the tag of framed data before it is shared.
func SetBytesFrameTag(data fscache.Data, tag uint8) bool {
	b, ok := data.(*Bytes)
	if !ok || !b.framed() {
		return false
	}
	b.frameTag = tag
	return true
}

// BytesFrame returns the parts of framed data without copying: head and tail
// are the inline frame and body the allocation. They stay valid while data is
// retained and must not be written.
func BytesFrame(data fscache.Data) (head, body, tail []byte, tag uint8, ok bool) {
	b, isBytes := data.(*Bytes)
	if !isBytes || !b.framed() {
		return nil, nil, nil, 0, false
	}
	if b.refs.Load() <= 0 {
		panic("Bytes.BytesFrame: use after free")
	}
	head = b.frame[:b.frameHead:b.frameHead]
	tail = b.frame[b.frameHead : b.frameHead+b.frameTail : b.frameHead+b.frameTail]
	return head, b.bytes, tail, b.frameTag, true
}

func (b *Bytes) framed() bool {
	return b.frameHead+b.frameTail > 0
}

func (b *Bytes) frameLen() int {
	return int(b.frameHead) + int(b.frameTail)
}

func (b *Bytes) clearFrame() {
	b.frameHead, b.frameTail, b.frameTag = 0, 0, 0
}

// cacheDataReservation accounts for a buffer that has been allocated for a
// cache but is not yet retained by the FIFO. The buffer owns the reservation
// until it is committed by cache insertion or released with the allocation.
type cacheDataReservation interface {
	// claim hands the reserved bytes to a cache entry and returns them; zero
	// once claimed or released.
	claim() int64
	release()
	// pendingBytes returns the bytes reserved and not yet claimed or released.
	pendingBytes() int64
}

func NewBytes(data []byte) *Bytes {
	b := &Bytes{
		bytes: data,
	}
	b.refs.Store(1)
	return b
}

func (b *Bytes) Size() int64 {
	if b.refs.Load() <= 0 {
		panic("Bytes.Size: use after free")
	}
	return int64(len(b.bytes) + b.frameLen())
}

func (b *Bytes) Capacity() int64 {
	if b.refs.Load() <= 0 {
		panic("Bytes.Capacity: use after free")
	}
	return int64(cap(b.bytes) + b.frameLen())
}

func (b *Bytes) Bytes() []byte {
	if b.refs.Load() <= 0 {
		panic("Bytes.Bytes: use after free")
	}
	if b.framed() {
		// A copy: the content is not contiguous. Readers that know the frame
		// use BytesFrame.
		head, body, tail, _, _ := BytesFrame(b)
		buf := make([]byte, 0, len(head)+len(body)+len(tail))
		return append(append(append(buf, head...), body...), tail...)
	}
	return b.bytes
}

func (b *Bytes) Slice(length int) fscache.Data {
	if b.refs.Load() <= 0 {
		panic("Bytes.Slice: use after free")
	}
	if b.framed() {
		if length == len(b.bytes)+b.frameLen() {
			return b
		}
		// A shorter range of framed content gets storage of its own.
		return NewBytes(b.Bytes()[:length])
	}
	b.bytes = b.bytes[:length]
	return b
}

// Retain increments the reference count. It refuses to resurrect a released
// object, so a Release that wins the 1 -> 0 transition is final.
func (b *Bytes) Retain() {
	b.refs.Retain()
}

// Release decrements the reference count. The caller that drops the count to
// zero deallocates; further Release or Retain calls panic.
func (b *Bytes) Release() {
	if !b.refs.Release() {
		return
	}
	// Last reference: no other goroutine may legally touch b anymore
	// (Retain from zero panics), so plain writes are safe here.
	if reservation, ok := b.reservation.(recyclableCacheDataReservation); ok &&
		!b.doNotReuse && reservation.recycle(b) {
		return
	}
	b.releaseAllocation()
}

// releaseAllocation returns the native allocation and drops any pending cache
// reservation. It is called on the ordinary final Release path and when a
// MemCache drains an idle pending allocation at an explicit reclaim boundary.
// The latter owns a Bytes with refs already at zero.
func (b *Bytes) releaseAllocation() {
	b.bytes = nil
	b.clearFrame()
	if b.deallocator != nil {
		b.deallocator.Deallocate()
		b.deallocator = nil
	}
	if b.reservation != nil {
		b.reservation.release()
		b.reservation = nil
	}
}

var _ fscache.DataOwnership = (*Bytes)(nil)
var _ fscache.DataCacheReservation = (*Bytes)(nil)
var _ fscache.DataCacheAdmission = (*Bytes)(nil)

// CacheReservationBytes returns the cache bytes b holds reserved and unclaimed.
func (b *Bytes) CacheReservationBytes() int64 {
	if b.reservation == nil {
		return 0
	}
	return b.reservation.pendingBytes()
}

// ClaimCacheReservation hands b's reserved bytes to the cache entry b is set
// as, and returns them.
func (b *Bytes) ClaimCacheReservation() int64 {
	if b.reservation == nil {
		return 0
	}
	return b.reservation.claim()
}

// CacheAdmissionAllowed reports whether this data can enter the destination
// cache. A transient buffer must remain owned by the read and never turn into
// an unaccounted cache allocation.
func (b *Bytes) CacheAdmissionAllowed(owner *fscache.DataOwner) bool {
	return b.cacheAdmissionOwner != owner
}

func (b *Bytes) CacheDataOwner() *fscache.DataOwner {
	return b.owner
}

func (b *Bytes) RehomeCacheData(copyData func([]byte) fscache.Data) fscache.Data {
	if head, body, tail, tag, ok := BytesFrame(b); ok {
		data := copyData(body)
		if SetBytesFrame(data, head, tail, tag) {
			return data
		}
		data.Release()
	}
	return copyData(b.Bytes())
}

type bytesAllocator struct {
	allocator malloc.Allocator
	owner     *fscache.DataOwner
}

var _ CacheDataAllocator = new(bytesAllocator)

func newBytesAllocator(allocator malloc.Allocator) *bytesAllocator {
	return &bytesAllocator{
		allocator: allocator,
		owner:     new(fscache.DataOwner),
	}
}

func (b *bytesAllocator) allocateCacheData(size int, hints malloc.Hints) fscache.Data {
	return b.allocateCacheBytes(size, hints)
}

func (b *bytesAllocator) allocateCacheBytes(size int, hints malloc.Hints) *Bytes {
	bytes, err := b.tryAllocateCacheBytes(size, hints)
	if err != nil {
		panic(err)
	}
	return bytes
}

func (b *bytesAllocator) tryAllocateCacheBytes(size int, hints malloc.Hints) (*Bytes, error) {
	slice, dec, err := b.allocator.Allocate(uint64(size), hints)
	if err != nil {
		return nil, err
	}
	bytes := &Bytes{
		bytes:       slice,
		deallocator: dec,
		owner:       b.owner,
		doNotReuse:  hints&malloc.DoNotReuse != 0,
	}
	bytes.refs.Store(1)
	return bytes, nil
}

func (b *bytesAllocator) AllocateCacheData(ctx context.Context, size int) fscache.Data {
	return b.allocateCacheData(size, malloc.NoHints)
}

func (b *bytesAllocator) AllocateCacheDataWithHint(ctx context.Context, size int, hints malloc.Hints) fscache.Data {
	return b.allocateCacheData(size, hints)
}

func (b *bytesAllocator) CopyToCacheData(ctx context.Context, data []byte) fscache.Data {
	ret := b.allocateCacheData(len(data), malloc.NoClear)
	copy(ret.Bytes(), data)
	return ret
}

func (b *bytesAllocator) BackingSize(size int) int {
	backingSize, err := malloc.BackingSize(b.allocator, uint64(size))
	if err != nil {
		panic(err)
	}
	if uint64(int(backingSize)) != backingSize {
		panic("cache backing size overflows int")
	}
	return int(backingSize)
}
