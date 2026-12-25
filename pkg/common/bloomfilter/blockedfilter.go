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

package bloomfilter

import (
	"math/bits"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// blockedFilterBitsPerKey is the size a blocked filter keeps per key. Block
// counts are powers of two, so a filter holds 10 to 20 bits per key: about 1%
// of absent keys pass at 10 bits per key, and 0.2% at 15.
const blockedFilterBitsPerKey = 10

// maxBlockedFilterKeys bounds the sizing arithmetic well below overflow.
const maxBlockedFilterKeys = 1 << 40

// blockedFilterBlockBytes is the size of a block: eight 32-bit words.
const blockedFilterBlockBytes = 32

// blockedFilterSalt holds odd multipliers that pick a bit in each word of a
// block (as in Parquet's split-block filter).
var blockedFilterSalt = [8]uint32{
	0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d,
	0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
}

// BlockedFilter is a split-block bloom filter over integer keys. The bitmap
// is an array of 256-bit blocks of eight 32-bit words. A key selects one block
// by its hash and sets one bit in each word, so a probe reads a single block,
// in one cache line, and on arm64 and amd64 checks it with SIMD.
//
// Keys are hashed by value after widening to 64 bits (sign-extending 1, 2 and
// 4 byte keys), so build and probe vectors must have the same type. The block
// count is a power of two and a key's block is the low bits of its hash, so
// the filter can shrink to the keys it actually holds once they are all added
// (Shrink). It exists in one process only, with no serialized form, and its
// blocks live outside the Go heap until Free.
//
// Adding is not safe for concurrent use. Testing is, once adding has stopped.
type BlockedFilter struct {
	blocks  [][8]uint32
	dealloc malloc.Deallocator
}

func blockedFilterBlocks(keys int64) uint64 {
	const blockBits = blockedFilterBlockBytes * 8
	keys = max(keys, 1)
	return nextPow2((uint64(keys)*blockedFilterBitsPerKey + blockBits - 1) / blockBits)
}

// blockedFilterRequest is the allocation NewBlockedFilter requests for keys
// expected keys: the blocks alone, a power of two, which a size-class
// allocator backs with a class of exactly that size. The allocator decides
// the alignment; the mmap classes are page aligned, keeping every block in
// one cache line, and any other alignment only makes a probe slower.
func blockedFilterRequest(keys int64) (uint64, bool) {
	if keys > maxBlockedFilterKeys {
		return 0, false
	}
	return blockedFilterBlocks(keys) * blockedFilterBlockBytes, true
}

// BlockedFilterBytes returns the memory NewBlockedFilter allocates for keys
// expected keys: the allocator's backing for the request, which is what a
// caller must admit. ok is false when keys is too large to size or the
// allocator cannot state its backing size.
func BlockedFilterBytes(keys int64) (bytes uint64, ok bool) {
	request, ok := blockedFilterRequest(keys)
	if !ok {
		return 0, false
	}
	backing, err := malloc.BackingSize(malloc.GetDefault(nil), request)
	if err != nil {
		return 0, false
	}
	return backing, true
}

// NewBlockedFilter allocates an empty filter sized for keys expected keys. It
// returns false when keys is too large or the allocation fails.
func NewBlockedFilter(keys int64) (*BlockedFilter, bool) {
	size, ok := blockedFilterRequest(keys)
	if !ok {
		return nil, false
	}
	buf, dealloc, err := malloc.GetDefault(nil).Allocate(size, malloc.NoHints)
	if err != nil || uint64(len(buf)) < size {
		if dealloc != nil {
			dealloc.Deallocate()
		}
		return nil, false
	}
	return &BlockedFilter{
		blocks:  util.UnsafeSliceCastToLength[[8]uint32](buf, int(blockedFilterBlocks(keys))),
		dealloc: dealloc,
	}, true
}

// Free releases the filter, which must no longer be in use.
func (f *BlockedFilter) Free() {
	if f != nil && f.dealloc != nil {
		f.blocks = nil
		f.dealloc.Deallocate()
		f.dealloc = nil
	}
}

// Bytes returns the size of the blocks in use, which Shrink reduces.
func (f *BlockedFilter) Bytes() uint64 {
	return uint64(len(f.blocks)) * blockedFilterBlockBytes
}

// Shrink folds the filter to the size NewBlockedFilter(keys) would have
// allocated, if that is smaller: block i + j*n is OR-ed into block i. The
// result equals the filter that adding the same keys at that size would have
// built. The allocation is kept.
func (f *BlockedFilter) Shrink(keys int64) {
	n := blockedFilterBlocks(keys)
	if n >= uint64(len(f.blocks)) {
		return
	}
	dst := f.blocks[:n]
	for from := n; from < uint64(len(f.blocks)); from += n {
		src := f.blocks[from : from+n]
		for i := range dst {
			for j := range dst[i] {
				dst[i][j] |= src[i][j]
			}
		}
	}
	f.blocks = dst
}

// Storage returns the filter's whole allocation, what Shrink cut off included,
// for a caller that replaces the filter with a structure of its own. The first
// write to it ends the filter: from then on nothing may test it. The memory
// stays the filter's, until Free.
func (f *BlockedFilter) Storage() []byte {
	blocks := f.blocks[:cap(f.blocks)]
	return util.UnsafeSliceCast[byte](blocks)
}

// FalsePositiveRate returns the fraction of absent keys the filter passes.
// An absent key picks a block and one bit in each of its eight words, all
// uniformly, so it passes a block with the product of the words' fill
// fractions; the rate is the mean over blocks. It reads the whole filter.
func (f *BlockedFilter) FalsePositiveRate() float64 {
	if len(f.blocks) == 0 {
		return 0
	}
	var sum float64
	for i := range f.blocks {
		p := 1.0
		for _, word := range f.blocks[i] {
			p *= float64(bits.OnesCount32(word)) / 32
		}
		sum += p
	}
	return sum / float64(len(f.blocks))
}

// AddVector adds the non-NULL values of an integer vector. It returns false,
// adding nothing, for any other vector.
func (f *BlockedFilter) AddVector(v *vector.Vector) bool {
	keys, nulls, n, ok := blockedFilterInput(v)
	if !ok {
		return false
	}
	if n > 0 {
		switch v.GetType().TypeSize() {
		case 1:
			blockedFilterAdd(f.blocks, blockedFilterKeys[int8](keys, n), nulls)
		case 2:
			blockedFilterAdd(f.blocks, blockedFilterKeys[int16](keys, n), nulls)
		case 4:
			blockedFilterAdd(f.blocks, blockedFilterKeys[int32](keys, n), nulls)
		case 8:
			blockedFilterAdd(f.blocks, blockedFilterKeys[int64](keys, n), nulls)
		default:
			return false
		}
	}
	return true
}

// blockedFilterAddChunk is how many keys a striped add sorts by stripe at a
// time: a whole 8192-row batch. Each stripe lock then covers about 128 keys;
// with 1024-key chunks, 16 keys per lock, 10 writers filling a 16 MiB filter
// took as long as with one mutex, as the locks' cache lines moved between
// cores.
const blockedFilterAddChunk = 8192

// blockedFilterStripes is how many stripes BlockedFilterLocks splits a filter
// into: contiguous ranges of blocks, each with its own lock.
const blockedFilterStripes = 64

// BlockedFilterLocks lets several goroutines add to one filter at the same
// time (AddVectorStriped). Each lock guards one stripe of the blocks, and sits
// in a cache line of its own, so writers on different stripes share nothing.
type BlockedFilterLocks struct {
	stripes [blockedFilterStripes]struct {
		sync.Mutex
		_ [56]byte
	}
}

// BlockedFilterLocksBytes is the size of a BlockedFilterLocks: a 64-byte
// cache line per stripe.
const BlockedFilterLocksBytes = blockedFilterStripes * 64

// BlockedFilterScratch is one writer's working memory for AddVectorStriped:
// a chunk of hashed keys, and the same hashes sorted by stripe. It is too
// large for the writer's stack (a goroutine stack that grows to hold it is
// copied, and again after each time the runtime shrinks it), so each writer
// keeps one for all its adds and the caller accounts for it.
type BlockedFilterScratch struct {
	hashes, sorted [blockedFilterAddChunk]uint64
}

// BlockedFilterScratchBytes is the size of a BlockedFilterScratch.
const BlockedFilterScratchBytes = 2 * blockedFilterAddChunk * 8

// AddVectorStriped is AddVector for a filter that other goroutines fill at the
// same time, each with AddVectorStriped, the same locks and a scratch of its
// own. It sets the same bits as AddVector. Tests of the filter must happen
// after every add, ordered by the caller's synchronization, as for AddVector.
func (f *BlockedFilter) AddVectorStriped(v *vector.Vector, locks *BlockedFilterLocks, scratch *BlockedFilterScratch) bool {
	keys, nulls, n, ok := blockedFilterInput(v)
	if !ok {
		return false
	}
	if n > 0 {
		switch v.GetType().TypeSize() {
		case 1:
			blockedFilterAddStriped(f.blocks, blockedFilterKeys[int8](keys, n), nulls, locks, scratch)
		case 2:
			blockedFilterAddStriped(f.blocks, blockedFilterKeys[int16](keys, n), nulls, locks, scratch)
		case 4:
			blockedFilterAddStriped(f.blocks, blockedFilterKeys[int32](keys, n), nulls, locks, scratch)
		case 8:
			blockedFilterAddStriped(f.blocks, blockedFilterKeys[int64](keys, n), nulls, locks, scratch)
		default:
			return false
		}
	}
	return true
}

// blockedFilterAddStriped hashes a chunk of keys, sorts the hashes by stripe
// (a counting sort) and adds each stripe's hashes under its lock, with the
// same vector loop AddVector uses. A writer holds one lock at a time and
// passes over the stripes others hold, so writers seldom wait. Atomic ORs
// would need no lock, but cost about 6x the vector add per key even with one
// writer (eight ordered atomics per key on arm64): more than a shared mutex
// loses to waiting.
func blockedFilterAddStriped[T blockedFilterInt](blocks [][8]uint32, keys []T, nulls []uint64, locks *BlockedFilterLocks, scratch *BlockedFilterScratch) {
	hashes, sorted := &scratch.hashes, &scratch.sorted
	mask := uint64(len(blocks) - 1)
	// A stripe is a run of len(blocks)/64 blocks, or one block in a smaller
	// filter.
	shift := max(bits.TrailingZeros64(uint64(len(blocks)))-bits.TrailingZeros64(blockedFilterStripes), 0)
	for base := 0; base < len(keys); base += blockedFilterAddChunk {
		chunk := keys[base:min(base+blockedFilterAddChunk, len(keys))]
		n := 0
		var start [blockedFilterStripes + 1]int
		for i, k := range chunk {
			if blockedFilterNull(nulls, base+i) {
				continue
			}
			h := blockedFilterHash(uint64(int64(k)))
			hashes[n] = h
			n++
			start[((h>>32)&mask)>>shift+1]++
		}
		for s := 1; s <= blockedFilterStripes; s++ {
			start[s] += start[s-1]
		}
		next := start
		for _, h := range hashes[:n] {
			s := ((h >> 32) & mask) >> shift
			sorted[next[s]] = h
			next[s]++
		}
		var pending uint64
		for s := range blockedFilterStripes {
			if start[s] != start[s+1] {
				pending |= 1 << s
			}
		}
		// Writers see the stripes in the same order: skip a stripe another
		// writer holds and come back to it, rather than queue behind it.
		// Wait only when every stripe left is held.
		for pending != 0 {
			waited := pending
			for m := pending; m != 0; m &= m - 1 {
				s := bits.TrailingZeros64(m)
				if locks.stripes[s].TryLock() {
					blockedFilterAddHashes(blocks, sorted[start[s]:start[s+1]])
					locks.stripes[s].Unlock()
					pending &^= 1 << s
				}
			}
			if pending == waited {
				s := bits.TrailingZeros64(pending)
				locks.stripes[s].Lock()
				blockedFilterAddHashes(blocks, sorted[start[s]:start[s+1]])
				locks.stripes[s].Unlock()
				pending &^= 1 << s
			}
		}
	}
}

// blockedFilterAddHashesScalar is the portable loop that sets the bits of
// hashed keys.
func blockedFilterAddHashesScalar(blocks [][8]uint32, hashes []uint64) {
	mask := uint64(len(blocks) - 1)
	for _, h := range hashes {
		b := &blocks[(h>>32)&mask]
		h32 := uint32(h)
		for j := range b {
			b[j] |= 1 << ((h32 * blockedFilterSalt[j]) >> 27)
		}
	}
}

// TestFixedVectorInto writes, for each row of an integer vector, 1 to result
// if the value may have been added and 0 if it was not or is NULL. It
// returns false, writing nothing, for any other vector or a short result.
func (f *BlockedFilter) TestFixedVectorInto(v *vector.Vector, result []uint8) bool {
	keys, nulls, n, ok := blockedFilterInput(v)
	if !ok || len(result) < v.Length() {
		return false
	}
	result = result[:v.Length()]
	switch {
	case v.IsConstNull():
		clear(result)
	case n > 0:
		out := result[:n]
		switch v.GetType().TypeSize() {
		case 1:
			blockedFilterTest(f.blocks, blockedFilterKeys[int8](keys, n), out)
		case 2:
			blockedFilterTest(f.blocks, blockedFilterKeys[int16](keys, n), out)
		case 4:
			blockedFilterTest(f.blocks, blockedFilterKeys[int32](keys, n), out)
		case 8:
			blockedFilterTest(f.blocks, blockedFilterKeys[int64](keys, n), out)
		default:
			return false
		}
		for w, word := range nulls {
			for ; word != 0; word &= word - 1 {
				if i := w*64 + bits.TrailingZeros64(word); i < n {
					out[i] = 0
				}
			}
		}
		if v.IsConst() {
			for i := range result {
				result[i] = result[0]
			}
		}
	}
	return true
}

// blockedFilterInt is a key as hashed: integers of each width, signed so
// that they widen by sign extension.
type blockedFilterInt interface {
	~int8 | ~int16 | ~int32 | ~int64
}

func blockedFilterKeys[T blockedFilterInt](data []byte, n int) []T {
	return util.UnsafeSliceCastToLength[T](data, n)
}

// blockedFilterHash is murmur3's 64-bit finalizer: a bijection that spreads
// dense integer keys. The high half picks the block, the low half the bits.
func blockedFilterHash(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

// blockedFilterNull reports whether row i is NULL in a bitmap of nulls.
func blockedFilterNull(nulls []uint64, i int) bool {
	return i/64 < len(nulls) && nulls[i/64]>>(i%64)&1 != 0
}

// blockedFilterAddScalar is the portable add loop.
func blockedFilterAddScalar[T blockedFilterInt](blocks [][8]uint32, keys []T, nulls []uint64) {
	mask := uint64(len(blocks) - 1)
	for i, k := range keys {
		if blockedFilterNull(nulls, i) {
			continue
		}
		h := blockedFilterHash(uint64(int64(k)))
		b := &blocks[(h>>32)&mask]
		h32 := uint32(h)
		for j := range b {
			b[j] |= 1 << ((h32 * blockedFilterSalt[j]) >> 27)
		}
	}
}

// blockedFilterProbeChunk is how many rows a probe dedupes and hashes at a
// time, in scratch on the stack.
const blockedFilterProbeChunk = 1024

// blockedFilterTest writes each key's membership to result in passes over
// chunks of rows: a branchless pass keeps one copy of each run of equal keys
// (a sorted scan repeats a key once per row of its group), a pass hashes the
// copies, a pass tests their blocks and a last pass copies each answer back
// over its run. Without a data-dependent branch between them, the block loads
// of many keys are in flight at once; skipping repeats with a branch per row
// mispredicts at every run boundary and drains them (measured 6.2 vs 3.6 ns
// per row against a 32 MiB filter, on 10 threads). Keys that seldom repeat
// (an unsorted column) do not repay the extra passes, so once a chunk finds
// more than half of its keys distinct, the rest are tested in one pass.
//
// After an edit, check with go tool objdump that the first pass's loop still
// starts at a multiple of 8 bytes: Apple cores run it 12 to 18% slower if not.
func blockedFilterTest[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	var hashes [blockedFilterProbeChunk]uint64
	var run [blockedFilterProbeChunk]uint16
	var found [blockedFilterProbeChunk]uint8
	result = result[:len(keys)]
	for len(keys) > 0 {
		chunk := keys[:min(len(keys), blockedFilterProbeChunk)]
		out := result[:len(chunk)]
		n, prev := 0, ^chunk[0]
		for i, k := range chunk {
			hashes[n] = uint64(int64(k))
			next := 0
			if k != prev {
				next = 1
			}
			n += next
			run[i] = uint16(n - 1)
			prev = k
		}
		for i, k := range hashes[:n] {
			hashes[i] = blockedFilterHash(k)
		}
		blockedFilterTestHashes(blocks, hashes[:n], found[:n])
		for i, r := range run[:len(chunk)] {
			out[i] = found[r]
		}
		keys, result = keys[len(chunk):], result[len(chunk):]
		if n*2 > len(chunk) {
			blockedFilterTestKeys(blocks, keys, result)
			return
		}
	}
}

// blockedFilterTestKeysScalar is the portable one-pass probe.
func blockedFilterTestKeysScalar[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	mask := uint64(len(blocks) - 1)
	result = result[:len(keys)]
	for i, k := range keys {
		h := blockedFilterHash(uint64(int64(k)))
		result[i] = blockedFilterTestBlockScalar(&blocks[(h>>32)&mask], uint32(h))
	}
}

// blockedFilterTestBlockScalar returns 1 if all eight bits of h32 are set in b.
func blockedFilterTestBlockScalar(b *[8]uint32, h32 uint32) uint8 {
	var missing uint32
	for j := range b {
		missing |= ^b[j] & (1 << ((h32 * blockedFilterSalt[j]) >> 27))
	}
	if missing == 0 {
		return 1
	}
	return 0
}

// blockedFilterTestHashesScalar is the portable block test: found[i] is 1 if
// every bit of hashes[i] is set in its block.
func blockedFilterTestHashesScalar(blocks [][8]uint32, hashes []uint64, found []uint8) {
	mask := uint64(len(blocks) - 1)
	found = found[:len(hashes)]
	for i, h := range hashes {
		found[i] = blockedFilterTestBlockScalar(&blocks[(h>>32)&mask], uint32(h))
	}
}

// blockedFilterInput returns the physical keys of v (one for a constant), the
// words of its null bitmap that cover them, and their count.
func blockedFilterInput(v *vector.Vector) (keys []byte, nulls []uint64, n int, ok bool) {
	if v == nil || !v.GetType().Oid.IsInteger() {
		return nil, nil, 0, false
	}
	n, isConst := vecPhysCount(v)
	if n == 0 {
		return nil, nil, 0, true
	}
	data := v.GetData()
	if len(data) < n*v.GetType().TypeSize() {
		return nil, nil, 0, false
	}
	if !isConst {
		nulls = v.GetNulls().GetBitmap().WordsCovering(n)
	}
	return data, nulls, n, true
}
