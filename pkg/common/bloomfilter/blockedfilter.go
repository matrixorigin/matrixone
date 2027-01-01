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
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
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
	blocks [][8]uint32
	// The blocks come from mapHugeBlocks when mapped is set, and otherwise
	// from the allocator behind dealloc.
	mapped  bool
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
// caller must admit. A filter that NewHugeBlockedFilter maps takes the request
// alone, which is never more. ok is false when keys is too large to size or
// the allocator cannot state its backing size.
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

// NewHugeBlockedFilter is NewBlockedFilter for a statement that asked for huge
// pages. Keys hit random blocks, so in a large filter nearly every add and
// probe misses the TLB on ordinary pages. Blocks that fill whole huge pages
// are mapped on them. A smaller filter, a host without huge pages and a
// mapping that the OS refuses get NewBlockedFilter's allocation. Either way the
// caller must have admitted BlockedFilterBytes: no pool is charged.
func NewHugeBlockedFilter(keys int64) (*BlockedFilter, bool) {
	if _, ok := blockedFilterRequest(keys); !ok {
		return nil, false
	}
	if n := int(blockedFilterBlocks(keys)); mpool.FillsHugePages[[8]uint32](n) {
		if blocks, err := mapHugeBlocks(n); err == nil {
			return &BlockedFilter{blocks: blocks, mapped: true}, true
		}
	}
	return NewBlockedFilter(keys)
}

// mapHugeBlocks is a variable so that tests can refuse the mapping.
var mapHugeBlocks = mpool.MmapReserved[[8]uint32]

// Free releases the filter, which must no longer be in use. The blocks of a
// mapped filter are unmapped at once: a late read faults.
func (f *BlockedFilter) Free() {
	if f == nil {
		return
	}
	if f.mapped {
		mpool.MunmapReserved(f.blocks)
		f.blocks, f.mapped = nil, false
	}
	if f.dealloc != nil {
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

// A writer accumulates hashes across input batches. A short batch can touch
// almost as many stripes as it has keys. Waiting for a full stripe buffer
// amortizes the lock and the transfer of its cache line across many keys.
const (
	blockedFilterStripes      = 64
	BlockedFilterScratchBytes = 128 << 10
	// One uint64 per stripe holds the number of buffered hashes.
	blockedFilterStripeKeys = BlockedFilterScratchBytes/(8*blockedFilterStripes) - 1
)

// BlockedFilterLocks guards contiguous ranges of filter blocks. Keep the
// mutexes a cache line apart so independent stripes do not share a line.
type BlockedFilterLocks struct {
	stripes [blockedFilterStripes]struct {
		sync.Mutex
		_ [56]byte
	}
}

// BlockedFilterLocksBytes is the size of a BlockedFilterLocks.
const BlockedFilterLocksBytes = blockedFilterStripes * 64

// BlockedFilterScratch buffers one writer's hashes for one filter. It owns
// no input vectors. Each concurrent writer needs its own zeroed scratch and
// must Flush before the filter is read or the scratch is reused.
type BlockedFilterScratch struct {
	used   [blockedFilterStripes]uint64
	hashes [blockedFilterStripes][blockedFilterStripeKeys]uint64
}

// AddVectorStriped is AddVector for concurrent writers with shared locks
// and private scratch. It drains even a partial batch before returning.
func (f *BlockedFilter) AddVectorStriped(v *vector.Vector, locks *BlockedFilterLocks, scratch *BlockedFilterScratch) bool {
	if !scratch.AddVector(f, v, locks) {
		return false
	}
	scratch.Flush(f, locks)
	return true
}

// AddVector buffers the non-NULL keys of v, adding full buffers to f under
// the stripe locks. All calls through Flush must use the same f and locks.
func (scratch *BlockedFilterScratch) AddVector(f *BlockedFilter, v *vector.Vector, locks *BlockedFilterLocks) bool {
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

// blockedFilterAddStriped puts each hash directly into its stripe's
// buffer. Writers take only one lock at a time, in the order their buffers
// fill, without sorting the batch or visiting empty stripes.
func blockedFilterAddStriped[T blockedFilterInt](blocks [][8]uint32, keys []T, nulls []uint64, locks *BlockedFilterLocks, scratch *BlockedFilterScratch) {
	mask := uint64(len(blocks) - 1)
	// Filters with fewer blocks than stripes use one stripe per block.
	shift := max(bits.TrailingZeros64(uint64(len(blocks)))-bits.TrailingZeros64(blockedFilterStripes), 0)
	m1, m2 := blockedFilterHashMul[0], blockedFilterHashMul[1]
	for i, k := range keys {
		if blockedFilterNull(nulls, i) {
			continue
		}
		h := blockedFilterHashWith(uint64(int64(k)), m1, m2)
		s := ((h >> 32) & mask) >> shift
		n := scratch.used[s]
		scratch.hashes[s][n] = h
		scratch.used[s] = n + 1
		if n+1 == blockedFilterStripeKeys {
			scratch.flushStripe(blocks, locks, s)
		}
	}
}

// Flush adds the writer's remaining hashes to f. Other writers may still
// be adding to the same filter.
func (scratch *BlockedFilterScratch) Flush(f *BlockedFilter, locks *BlockedFilterLocks) {
	for s := range scratch.used {
		if scratch.used[s] != 0 {
			scratch.flushStripe(f.blocks, locks, uint64(s))
		}
	}
}

func (scratch *BlockedFilterScratch) flushStripe(blocks [][8]uint32, locks *BlockedFilterLocks, s uint64) {
	hashes := scratch.hashes[s][:scratch.used[s]]
	mu := &locks.stripes[s]
	mu.Lock()
	blockedFilterAddHashes(blocks, hashes)
	mu.Unlock()
	scratch.used[s] = 0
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

// TestSelectedInto tests only the requested rows of a flat integer vector.
// Each answer is at the rank of its row in rows. On false the caller must
// discard the result and use the ordinary full-vector path.
func (f *BlockedFilter) TestSelectedInto(v *vector.Vector, rows []int64, result []uint8) bool {
	if v == nil || v.IsConst() || v.IsDict() || len(rows) > len(result) {
		return false
	}
	data, nulls, n, ok := blockedFilterInput(v)
	if !ok || n == 0 && len(rows) != 0 {
		return false
	}
	if len(rows) == 0 {
		return true
	}
	switch v.GetType().TypeSize() {
	case 1:
		ok = blockedFilterSelected(f.blocks, blockedFilterKeys[int8](data, n), rows, result)
	case 2:
		ok = blockedFilterSelected(f.blocks, blockedFilterKeys[int16](data, n), rows, result)
	case 4:
		ok = blockedFilterSelected(f.blocks, blockedFilterKeys[int32](data, n), rows, result)
	case 8:
		ok = blockedFilterSelected(f.blocks, blockedFilterKeys[int64](data, n), rows, result)
	default:
		return false
	}
	if ok && len(nulls) != 0 {
		for i, row := range rows {
			if blockedFilterNull(nulls, int(row)) {
				result[i] = 0
			}
		}
	}
	return ok
}

// Gather a small chunk on the stack for the same SIMD probes as a dense
// vector. Sparse selections seldom leave long runs of repeated keys.
func blockedFilterSelected[T blockedFilterInt](blocks [][8]uint32, keys []T, rows []int64, result []uint8) bool {
	var chunk [256]T
	for len(rows) != 0 {
		n := min(len(rows), len(chunk))
		for i, row := range rows[:n] {
			if uint64(row) >= uint64(len(keys)) {
				return false
			}
			chunk[i] = keys[row]
		}
		blockedFilterTestKeys(blocks, chunk[:n], result[:n])
		rows, result = rows[n:], result[n:]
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
	return blockedFilterHashWith(x, blockedFilterMul1, blockedFilterMul2)
}

const (
	blockedFilterMul1 = 0xff51afd7ed558ccd
	blockedFilterMul2 = 0xc4ceb9fe1a85ec53
)

// Copying the multipliers into locals before a loop lets arm64 keep them
// in registers instead of synthesizing both constants for every key.
var blockedFilterHashMul = [2]uint64{blockedFilterMul1, blockedFilterMul2}

func blockedFilterHashWith(x, m1, m2 uint64) uint64 {
	x ^= x >> 33
	x *= m1
	x ^= x >> 33
	x *= m2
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

// For short batches, clearing a full chunk of stack scratch (11 KiB
// for int64) can cost more than the probe itself.
const (
	blockedFilterShortProbe = 64
	blockedFilterProbeChunk = 1024
)

// blockedFilterTest writes each key's membership to result in passes over
// chunks of rows: a branchless pass keeps one copy of each run of equal keys
// (a sorted scan repeats a key once per row of its group), a pass hashes the
// copies and tests their blocks, and a last pass copies each answer back
// over its run. Without a data-dependent branch between them, the block loads
// of many keys are in flight at once; skipping repeats with a branch per row
// mispredicts at every run boundary and drains them (measured 6.2 vs 3.6 ns
// per row against a 32 MiB filter, on 10 threads). Keys that seldom repeat
// (an unsorted column) do not repay the extra passes. As before, switch to
// direct probes after compacting a chunk with more runs than repeats.
//
// After an edit, check with go tool objdump that the first pass's loop still
// starts at a multiple of 8 bytes: Apple cores run it 12 to 18% slower if not.
func blockedFilterTest[T blockedFilterInt](blocks [][8]uint32, keys []T, result []uint8) {
	// Probe tiny batches directly, including a constant's one physical
	// key. With small scratch, runs pay off earlier for scalar probes
	// than for SIMD on ARM64.
	if len(keys) < blockedFilterMinRunBatch {
		blockedFilterTestKeys(blocks, keys, result)
		return
	}

	var distinct []T
	var run []uint16
	var found []uint8
	if len(keys) <= blockedFilterShortProbe {
		var d [blockedFilterShortProbe]T
		var r [blockedFilterShortProbe]uint16
		var f [blockedFilterShortProbe]uint8
		distinct, run, found = d[:], r[:], f[:]
	} else {
		var d [blockedFilterProbeChunk]T
		var r [blockedFilterProbeChunk]uint16
		var f [blockedFilterProbeChunk]uint8
		distinct, run, found = d[:], r[:], f[:]
	}
	result = result[:len(keys)]
	for len(keys) > 0 {
		chunk := keys[:min(len(keys), len(run))]
		run = run[:len(chunk)]
		// Run numbers start at zero. Compare four adjacent pairs at a
		// time so their loads and comparisons can overlap.
		r, prev := 0, chunk[0]
		i := 0
		for ; i <= len(chunk)-4; i += 4 {
			a, b, c, d := chunk[i], chunk[i+1], chunk[i+2], chunk[i+3]
			r0 := blockedFilterRecordRun(distinct, r, prev, a)
			r1 := blockedFilterRecordRun(distinct, r0, a, b)
			r2 := blockedFilterRecordRun(distinct, r1, b, c)
			r = blockedFilterRecordRun(distinct, r2, c, d)
			run[i], run[i+1], run[i+2], run[i+3] = uint16(r0), uint16(r1), uint16(r2), uint16(r)
			prev = d
		}
		for ; i < len(chunk); i++ {
			k := chunk[i]
			r = blockedFilterRecordRun(distinct, r, prev, k)
			run[i] = uint16(r)
			prev = k
		}
		n := r + 1
		blockedFilterTestKeys(blocks, distinct[:n], found[:n])
		blockedFilterExpandRuns(run, found, result[:len(chunk)])
		keys, result = keys[len(chunk):], result[len(chunk):]
		if n*2 > len(chunk) {
			blockedFilterTestKeys(blocks, keys, result)
			return
		}
	}
}

// Repeated stores to the same run always write the same key. The index
// advances at most once per row, so it never exceeds the current row.
func blockedFilterRecordRun[T blockedFilterInt](distinct []T, r int, prev, k T) int {
	if k != prev {
		r++
	}
	distinct[r] = k
	return r
}

func blockedFilterExpandRunsScalar(run []uint16, found, out []uint8) {
	out = out[:len(run)]
	for i, r := range run {
		out[i] = found[r]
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
	// Check the eight words independently so the scalar probe can overlap
	// their mask calculations with the block loads.
	miss := func(j int) uint32 {
		return ^b[j] & (1 << ((h32 * blockedFilterSalt[j]) >> 27))
	}
	missing := miss(0) | miss(1) | miss(2) | miss(3) | miss(4) | miss(5) | miss(6) | miss(7)
	// A single return lets the compiler select the result without a
	// hard-to-predict branch when about half the keys pass.
	var hit uint8
	if missing == 0 {
		hit = 1
	}
	return hit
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
