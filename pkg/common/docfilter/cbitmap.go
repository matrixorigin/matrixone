// Copyright 2021 Matrix Origin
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
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// TagCbitmap marks a payload serialized by the dense cbitmap filter, alongside
// TagBloom / TagCRoaring / TagSorted64 in the shared reader-side transport.
const TagCbitmap byte = 3

// MaxCbitmapBits caps the dense bitset size. A dense bitmap is indexed by the
// doc_id value, so its size is O(max value), not O(count) — only viable when
// the max id is bounded. Above this the caller falls back to Sorted64.
//
// 2^29 bits = 64 MiB is a hard per-filter ceiling, not the ordinary selection
// threshold. BuildCbitmapBytes additionally caps the dense representation by
// the sparse representation's 8-bytes-per-key cost. Dense data such as 10M
// sequential IDs therefore uses about 1.25 MiB, while a handful of far-apart
// IDs never allocates a large bitmap merely because it fits the hard ceiling.
const MaxCbitmapBits = uint64(1) << 29

// CbitmapFeasible reports whether a max doc_id value is small enough that a
// dense cbitmap is worthwhile (vs the sorted exact filter). This is the
// value-indexed (offset-off) bound; with CbitmapUseOffset the actual build
// gates on the value SPAN (max-min), which is never larger.
func CbitmapFeasible(maxVal uint64) bool {
	// Written as maxVal < MaxCbitmapBits (not maxVal+1 <= MaxCbitmapBits) so that
	// maxVal == math.MaxUint64 — what a negative/maxed integer PK zero-extends to
	// — does not wrap maxVal+1 to 0 and wrongly report a 2^64-wide range as
	// feasible. Equivalent to "nbits = maxVal+1 fits within MaxCbitmapBits".
	return maxVal < MaxCbitmapBits
}

// BuildIntegerFilter builds the best exact filter for an integer doc_id
// vector and returns the tag byte to prepend + the serialized payload: a dense
// cbitmap when the id range is bounded (fastest), else an exact sorted uint64
// set whose memory is linear and Go-owned. TagCRoaring remains readable for
// rolling-upgrade compatibility but is no longer produced for new filters.
func BuildIntegerFilter(v *vector.Vector) (byte, []byte, error) {
	if integerValueCountUpperBound(v) == 0 {
		data, err := BuildSorted64Bytes(v)
		return TagSorted64, data, err
	}
	if data, ok, err := BuildCbitmapBytes(v); err != nil {
		return 0, nil, err
	} else if ok {
		return TagCbitmap, data, nil
	}
	data, err := BuildSorted64Bytes(v)
	if err != nil {
		return 0, nil, err
	}
	return TagSorted64, data, nil
}

func buildTaggedIntegerFilter(v *vector.Vector) ([]byte, error) {
	if integerValueCountUpperBound(v) != 0 {
		if data, ok, err := buildTaggedCbitmapBytes(v); err != nil {
			return nil, err
		} else if ok {
			return data, nil
		}
	}
	return buildSorted64TaggedBytes(v)
}

// CbitmapFilter is a dense bitset over the integer keys [base, base+nbits). It
// lives in one native buffer in its wire layout, [base][nbits][words...] as
// little-endian words, which is also the MO_MEMBERSHIP_CBITMAP layout C reads.
// Shared readers refcount it; the last Free releases the buffer.
type CbitmapFilter struct {
	buf           []byte
	words         []uint64
	base, nbits   uint64
	dealloc       malloc.Deallocator
	refcnt        refs.Count
	memoryRelease func()
}

const cbitmapHeaderBytes = 16

// cbitmapPayloadBytes is the wire (and native) size of a bitset of nbits.
func cbitmapPayloadBytes(nbits uint64) (int, bool) {
	words := nbits/64 + min(nbits%64, 1)
	if words > (math.MaxInt-cbitmapHeaderBytes)/8 {
		return 0, false
	}
	return cbitmapHeaderBytes + int(words)*8, true
}

// newCbitmapFilter allocates an empty native bitset.
func newCbitmapFilter(base, nbits uint64, release func()) (*CbitmapFilter, error) {
	size, ok := cbitmapPayloadBytes(nbits)
	if !ok || (nbits != 0 && base > math.MaxUint64-(nbits-1)) {
		return nil, moerr.NewInternalErrorNoCtx("cbitmap: range too large")
	}
	buf, dealloc, err := allocNative(size)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint64(buf, base)
	binary.LittleEndian.PutUint64(buf[8:], nbits)
	f := &CbitmapFilter{buf: buf, words: nativeWords(buf[cbitmapHeaderBytes:]),
		base: base, nbits: nbits, dealloc: dealloc, memoryRelease: release}
	f.refcnt.Store(1)
	return f, nil
}

// set adds key, which must lie in [base, base+nbits).
func (f *CbitmapFilter) set(key uint64) {
	off := key - f.base
	f.words[off>>6] |= 1 << (off & 63)
}

func (f *CbitmapFilter) contains(key uint64) bool {
	// key - base wraps for a key below base, so one compare checks the span.
	off := key - f.base
	return off < f.nbits && f.words[off>>6]&(1<<(off&63)) != 0
}

// CbitmapUseOffset, when true, bases the dense bitset at min(values) so its size
// is the value SPAN (max-min) rather than the max value. This lets high-but-
// narrow id sets — recent rows of a large table, BETWEEN ranges, or
// signed/negative PKs (which zero-extend to huge uint64) — stay within
// MaxCbitmapBits instead of falling back to the sparse exact form. On by
// default: it strictly shrinks the bitset (size = span, never larger than the
// value-indexed layout)
// at no probe cost (BenchmarkTestVectorOffset: identical probe time), so a
// bounded-span set uses the fast dense path even when its absolute ids are
// large. The base is carried in the serialized payload, so the reader is
// agnostic to this flag (a payload built with it on is probed correctly either
// way).
var CbitmapUseOffset = true

// BuildCbitmapBytes builds a dense bitset from an integer doc_id vector and
// returns its serialization (no tag). ok=false means the id range is too large
// for a dense bitmap (caller should use Sorted64 instead).
func BuildCbitmapBytes(v *vector.Vector) (data []byte, ok bool, err error) {
	return buildCbitmapBytesCapMode(v, cbitmapBitCap(v), CbitmapUseOffset, false)
}

func buildTaggedCbitmapBytes(v *vector.Vector) (data []byte, ok bool, err error) {
	return buildCbitmapBytesCapMode(v, cbitmapBitCap(v), CbitmapUseOffset, true)
}

// integerValueCountUpperBound is exact except for duplicates, which only make
// the bound conservative. Constant vectors have one physical value regardless
// of their logical row count.
//
// The count is derived by scanning only [0, v.Length()) so stale null bits that
// SetLength preserves beyond the logical length cannot shrink the estimate and
// cause BuildSorted64Bytes (or any other downstream allocation sized from this
// bound) to under-allocate and panic.
func integerValueCountUpperBound(v *vector.Vector) uint64 {
	if v == nil || v.Length() == 0 || v.IsConstNull() {
		return 0
	}
	if v.IsConst() {
		return 1
	}
	length := uint64(v.Length())
	nullCount := v.GetNulls().GetBitmap().CountRange(0, length)
	return uint64(v.Length() - nullCount)
}

func cbitmapBitCap(v *vector.Vector) uint64 {
	return cbitmapBitCapForCount(integerValueCountUpperBound(v))
}

func cbitmapBitCapForCount(count uint64) uint64 {
	// Sorted64 needs one uint64 header plus one uint64 per value; cbitmap needs
	// two header words plus its bitmap words. Select dense only when its
	// serialized representation is no larger than Sorted64.
	if count <= 1 {
		return 0
	}
	if count-1 >= MaxCbitmapBits/64 {
		return MaxCbitmapBits
	}
	return min(MaxCbitmapBits, (count-1)*64)
}

type integerRange struct {
	min   uint64
	max   uint64
	count uint64
}

func integerValueRange(v *vector.Vector) (integerRange, bool) {
	if v == nil || !SupportsBitset(*v.GetType()) {
		return integerRange{}, false
	}
	physicalRows := v.Length()
	if v.IsConst() {
		if v.IsConstNull() || physicalRows == 0 {
			physicalRows = 0
		} else {
			physicalRows = 1
		}
	}
	var result integerRange
	for i := 0; i < physicalRows; i++ {
		if v.IsNull(uint64(i)) {
			continue
		}
		value := rawIntToUint64(v.GetRawBytesAt(i))
		if result.count == 0 {
			result.min, result.max = value, value
		} else {
			result.min = min(result.min, value)
			result.max = max(result.max, value)
		}
		result.count++
	}
	return result, true
}

// buildCbitmapBytesCap is BuildCbitmapBytes with an explicit bit cap and offset
// flag. Production callers use BuildCbitmapBytes (MaxCbitmapBits +
// CbitmapUseOffset); benchmarks pass these explicitly to measure each variant.
func buildCbitmapBytesCap(v *vector.Vector, maxBits uint64, useOffset bool) (data []byte, ok bool, err error) {
	return buildCbitmapBytesCapMode(v, maxBits, useOffset, false)
}

// cbitmapSpan is the base and bit count of a bitset over rng; ok=false when
// the span reaches maxBits. An empty range is an empty bitset.
func cbitmapSpan(rng integerRange, maxBits uint64, useOffset bool) (base, nbits uint64, ok bool) {
	if rng.count == 0 {
		return 0, 0, true
	}
	if useOffset {
		base = rng.min
	}
	span := rng.max - base
	if span >= maxBits {
		return 0, 0, false
	}
	return base, span + 1, true
}

func buildCbitmapBytesCapMode(
	v *vector.Vector,
	maxBits uint64,
	useOffset bool,
	tagged bool,
) (data []byte, ok bool, err error) {
	rng, ok := integerValueRange(v)
	if !ok {
		return nil, false, moerr.NewInternalErrorNoCtx("cbitmap: invalid build input")
	}
	base, nbits, ok := cbitmapSpan(rng, maxBits, useOffset)
	if !ok {
		// The ONLY outcome that means "use the sparse exact form": ok=false, no error.
		return nil, false, nil
	}
	size, sizeOK := cbitmapPayloadBytes(nbits)
	if !sizeOK {
		return nil, false, moerr.NewInternalErrorNoCtx("cbitmap: build out of memory")
	}
	offset := 0
	if tagged {
		offset = 1
	}
	data = make([]byte, size+offset)
	if tagged {
		data[0] = TagCbitmap
	}
	payload := data[offset:]
	binary.LittleEndian.PutUint64(payload, base)
	binary.LittleEndian.PutUint64(payload[8:], nbits)
	bitmap := payload[cbitmapHeaderBytes:]
	eachIntegerKey(v, func(k uint64) {
		off := k - base
		bitmap[off>>3] |= 1 << (off & 7)
	})
	return data, true, nil
}

// NewCbitmapFilter reconstructs a dense bitset from its payload (no tag
// prefix) into a native buffer. The header must agree exactly with the length:
// nbits == 0 has no words, else ceil(nbits/64) words.
func NewCbitmapFilter(data []byte) (*CbitmapFilter, error) {
	if len(data) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("cbitmap: empty payload")
	}
	if len(data) < cbitmapHeaderBytes || (len(data)-cbitmapHeaderBytes)%8 != 0 {
		return nil, moerr.NewInternalErrorNoCtx("cbitmap: deserialize failed")
	}
	base := binary.LittleEndian.Uint64(data)
	nbits := binary.LittleEndian.Uint64(data[8:])
	nwords := uint64(len(data)-cbitmapHeaderBytes) / 8
	if nbits == 0 {
		if nwords != 0 {
			return nil, moerr.NewInternalErrorNoCtx("cbitmap: deserialize failed")
		}
	} else if nwords == 0 || nbits > nwords*64 || nbits <= (nwords-1)*64 {
		return nil, moerr.NewInternalErrorNoCtx("cbitmap: deserialize failed")
	}
	f, err := newCbitmapFilter(base, nbits, nil)
	if err != nil {
		return nil, err
	}
	copy(f.buf, data)
	return f, nil
}

func (f *CbitmapFilter) testKeys(keys []uint64, res []uint8) {
	base, nbits, words := f.base, f.nbits, f.words
	for i, k := range keys {
		off := k - base
		if off < nbits && words[off>>6]&(1<<(off&63)) != 0 {
			res[i] = 1
		}
	}
}

// Test reports whether the raw fixed bytes of a single doc_id are present.
func (f *CbitmapFilter) Test(data []byte) bool {
	if !f.Valid() {
		return false
	}
	return f.contains(rawIntToUint64(data))
}

// TestVector tests every row of an integer doc_id vector.
func (f *CbitmapFilter) TestVector(v *vector.Vector, cb func(bool, bool, int)) []uint8 {
	if !f.Valid() {
		return nil
	}
	return probeIntegers(f, v, cb)
}

// Valid reports whether the filter is usable.
func (f *CbitmapFilter) Valid() bool {
	return f != nil && f.buf != nil
}

// SharePointer adds a reference and returns the same filter.
func (f *CbitmapFilter) SharePointer() *CbitmapFilter {
	f.refcnt.Add(1)
	return f
}

// Share implements MembershipFilter (refcounted; returns the same buffer).
func (f *CbitmapFilter) Share() MembershipFilter { return f.SharePointer() }

// Free drops one reference; the buffer is released by the last.
func (f *CbitmapFilter) Free() {
	if f != nil && f.buf != nil {
		if f.refcnt.TryRelease() {
			f.dealloc.Deallocate()
			f.buf, f.words, f.dealloc = nil, nil, nil
			if f.memoryRelease != nil {
				f.memoryRelease()
				f.memoryRelease = nil
			}
		}
	}
}

// Exact is true: a bitset has no false positives.
func (f *CbitmapFilter) Exact() bool { return true }

// CBytes returns the native buffer for the C search bridge.
func (f *CbitmapFilter) CBytes() []byte { return f.buf }

// CKind reports the cbitmap structure tag.
func (f *CbitmapFilter) CKind() byte { return TagCbitmap }
