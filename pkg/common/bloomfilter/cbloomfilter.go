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

package bloomfilter

import (
	"encoding/binary"
	"math"
	"math/bits"
	"math/rand/v2"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/zeebo/xxh3"
)

// CBloomFilter is a bloom filter kept in one native (malloc'd, off the Go heap)
// buffer in its wire layout, so the same bytes are what Marshal sends and what C
// readers (the usearch filtered search) test, with no conversion:
//
//	[0:4]   magic "XXBF"
//	[4:8]   k, the number of probes (u32)
//	[8:16]  nbits, a power of two (or 0)
//	[16:24] seed
//	[24:]   the bit words; the buffer is 32 + ceil(nbits/8) bytes
//
// A key hashes with seeded XXH3-128: a 1, 2 or 4 byte key is first sign-extended
// to an int64, so equal integers of different widths hash alike; any other key
// hashes as its bytes. Probe i is bit fmix64(low + i*high) & (nbits-1) (bloomProbe).
type CBloomFilter struct {
	buf     []byte
	words   []uint64
	k       int
	mask    uint64
	seed    uint64
	dealloc malloc.Deallocator
	refcnt  refs.Count
}

// MAX_K_SEED is the maximum number of hash functions allowed.
const MAX_K_SEED = 64

const (
	bloomMagic      = "XXBF"
	bloomHeaderSize = 24
	// bloomWireOverhead is the header plus the trailing word slot the C
	// layout always carried; the wire length is bloomWireOverhead + nbyte.
	bloomWireOverhead = 32
)

// nextPow2 returns the next power of 2 greater than or equal to v.
// If v is 0, it returns 0. If the next power of 2 overflows uint64, it also returns 0.
func nextPow2(v uint64) uint64 {
	if v == 0 {
		return 0
	}
	v--
	v |= v >> 1
	v |= v >> 2
	v |= v >> 4
	v |= v >> 8
	v |= v >> 16
	v |= v >> 32
	v++
	return v
}

func ComputeMemAndHashCountC(rowCount int64, probability float64) (uint64, uint32) {
	// This is a heuristic to keep k small for performance reasons.
	// It may result in a higher false positive rate than the given probability.
	k := uint32(1)
	if rowCount < 10001 {
		k = 1
	} else if rowCount < 10_0001 {
		k = 1
	} else if rowCount < 100_0001 {
		k = 1
	} else if rowCount < 1000_0001 {
		k = 2
	} else if rowCount < 1_0000_0001 {
		k = 3
	} else if rowCount < 10_0000_0001 {
		k = 3
	} else if rowCount < 100_0000_0001 {
		k = 3
	} else {
		panic("unsupport rowCount")
	}
	k *= 3

	if probability <= 0 {
		probability = 0.001
	}
	m_float := -float64(k) * float64(rowCount) / math.Log(1-math.Pow(probability, 1.0/float64(k)))
	//m_float := -float64(rowCount) * math.Log(probability) / (math.Ln2 * math.Ln2)
	m := uint64(m_float)

	m = nextPow2(m)
	if m == 0 && m_float > 0 {
		// This means nextPow2 overflowed. Use the max power of 2.
		m = 1 << 63
	}

	return m, k
}

// EstimateCBloomFilterMemoryBytes returns the exact native allocation made by
// NewCBloomFilterWithProbability for the given cardinality. Callers use it for
// physical-memory admission before building. ok=false means the size cannot be
// represented safely or the cardinality is outside ComputeMemAndHashCountC's
// supported domain.
func EstimateCBloomFilterMemoryBytes(rowCount int64, probability float64) (bytes int64, ok bool) {
	// ComputeMemAndHashCountC currently supports cardinalities below this bound
	// and panics above it. Admission must fail closed rather than panic.
	if rowCount >= 1_000_000_001 {
		return 0, false
	}
	if rowCount <= 0 {
		rowCount = 2
	}
	nbits, _ := ComputeMemAndHashCountC(rowCount, probability)
	bitmapBytes := (nbits + 7) / 8
	if bitmapBytes > math.MaxInt64-bloomWireOverhead {
		return 0, false
	}
	return int64(bloomWireOverhead + bitmapBytes), true
}

// NewCBloomFilterWithProbability creates a new CBloomFilter with optimal parameters
// derived from the expected number of elements (rowcnt) and the desired false positive probability.
func NewCBloomFilterWithProbability(rowcnt int64, probability float64) *CBloomFilter {
	if rowcnt <= 0 {
		rowcnt = 2
	}
	nbit, k := ComputeMemAndHashCountC(rowcnt, probability)
	return NewCBloomFilter(nbit, k)
}

// NewCBloomFilter creates a new CBloomFilter with the given number of bits
// (rounded up to a power of two) and number of hash functions (k), and a random seed.
func NewCBloomFilter(nbits uint64, k uint32) *CBloomFilter {
	return NewCBloomFilterWithSeed(nbits, k, rand.Uint64())
}

// NewCBloomFilterWithSeed creates a new CBloomFilter with the given number of
// bits (rounded up to a power of two), number of hash functions (k), and seed.
func NewCBloomFilterWithSeed(nbits uint64, k uint32, seed uint64) *CBloomFilter {
	if k > MAX_K_SEED {
		panic("CBloomFilter: k exceeds MAX_K_SEED")
	}
	nbits = nextPow2(nbits)
	bf := &CBloomFilter{}
	if err := bf.alloc(bloomWireOverhead + int((nbits+7)/8)); err != nil {
		panic(err)
	}
	copy(bf.buf, bloomMagic)
	binary.LittleEndian.PutUint32(bf.buf[4:], k)
	binary.LittleEndian.PutUint64(bf.buf[8:], nbits)
	binary.LittleEndian.PutUint64(bf.buf[16:], seed)
	bf.bind()
	return bf
}

// alloc gets a zeroed native buffer of n bytes.
func (bf *CBloomFilter) alloc(n int) error {
	buf, dealloc, err := malloc.GetDefault(nil).Allocate(uint64(n), malloc.NoHints)
	if err != nil {
		return err
	}
	if buf == nil {
		return moerr.NewInternalErrorNoCtx("CBloomFilter: out of memory")
	}
	bf.buf, bf.dealloc = buf[:n], dealloc
	bf.refcnt.Store(1)
	return nil
}

// bind caches the header fields and the word view of buf.
func (bf *CBloomFilter) bind() {
	bf.k = int(binary.LittleEndian.Uint32(bf.buf[4:]))
	nbits := binary.LittleEndian.Uint64(bf.buf[8:])
	bf.mask = nbits - 1
	bf.seed = binary.LittleEndian.Uint64(bf.buf[16:])
	w := bf.buf[bloomHeaderSize:]
	bf.words = types.DecodeSlice[uint64](w[:len(w)/8*8])
}

func (bf *CBloomFilter) nbits() uint64 { return bf.mask + 1 }

// Bytes returns the native buffer: the wire layout above, in memory off the Go
// heap, for a C reader. It is valid until the last Free.
func (bf *CBloomFilter) Bytes() []byte {
	if bf == nil {
		return nil
	}
	return bf.buf
}

// Free decrements the reference count and releases the buffer when it reaches zero.
func (bf *CBloomFilter) Free() {
	if bf != nil && bf.buf != nil {
		if bf.refcnt.TryRelease() {
			bf.dealloc.Deallocate()
			bf.buf, bf.words, bf.dealloc = nil, nil, nil
		}
	}
}

// SharePointer increments the reference count and returns the same filter.
func (bf *CBloomFilter) SharePointer() *CBloomFilter {
	bf.refcnt.Add(1)
	return bf
}

// Valid reports whether the filter holds a buffer.
func (bf *CBloomFilter) Valid() bool {
	return bf != nil && bf.buf != nil
}

// Exact is false: a bloom filter has false positives.
func (bf *CBloomFilter) Exact() bool { return false }

func hash64(x, seed uint64) xxh3.Uint128 {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], x)
	return xxh3.Hash128Seed(b[:], seed)
}

// bloomHash is the key hash; see CBloomFilter.
func bloomHash(key []byte, seed uint64) xxh3.Uint128 {
	switch len(key) {
	case 1:
		return hash64(uint64(int64(int8(key[0]))), seed)
	case 2:
		return hash64(uint64(int64(int16(binary.LittleEndian.Uint16(key)))), seed)
	case 4:
		return hash64(uint64(int64(int32(binary.LittleEndian.Uint32(key)))), seed)
	default:
		return xxh3.Hash128Seed(key, seed)
	}
}

// bloomProbe returns the position of probe i of hash h before masking: the murmur3 fmix64
// finalizer of low + i*high, so that hashes with close low and high halves probe
// unrelated bits.
func bloomProbe(h xxh3.Uint128, i int) uint64 {
	x := h.Lo + uint64(i)*h.Hi
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

func (bf *CBloomFilter) testHash(h xxh3.Uint128) bool {
	if bf.mask == math.MaxUint64 { // nbits == 0
		return false
	}
	for i := 0; i < bf.k; i++ {
		p := bloomProbe(h, i) & bf.mask
		if bf.words[p>>6]&(1<<(p&63)) == 0 {
			return false
		}
	}
	return true
}

func (bf *CBloomFilter) addHash(h xxh3.Uint128) {
	if bf.mask == math.MaxUint64 {
		return
	}
	for i := 0; i < bf.k; i++ {
		p := bloomProbe(h, i) & bf.mask
		bf.words[p>>6] |= 1 << (p & 63)
	}
}

// testAndAddHash reports whether every probe bit was already set, then sets them.
func (bf *CBloomFilter) testAndAddHash(h xxh3.Uint128) bool {
	if bf.mask == math.MaxUint64 {
		return false
	}
	all := true
	for i := 0; i < bf.k; i++ {
		p := bloomProbe(h, i) & bf.mask
		bit := uint64(1) << (p & 63)
		if bf.words[p>>6]&bit == 0 {
			all = false
			bf.words[p>>6] |= bit
		}
	}
	return all
}

// Add adds a key to the bloom filter.
func (bf *CBloomFilter) Add(data []byte) {
	if bf == nil || bf.buf == nil || data == nil {
		return
	}
	bf.addHash(bloomHash(data, bf.seed))
}

// Test reports whether a key may be in the bloom filter.
func (bf *CBloomFilter) Test(data []byte) bool {
	if bf == nil || bf.buf == nil || data == nil {
		return false
	}
	return bf.testHash(bloomHash(data, bf.seed))
}

// TestAndAdd tests a key and then adds it, returning the test result.
func (bf *CBloomFilter) TestAndAdd(data []byte) bool {
	if bf == nil || bf.buf == nil || data == nil {
		return false
	}
	return bf.testAndAddHash(bloomHash(data, bf.seed))
}

// Marshal serializes the bloom filter into a byte slice.
func (bf *CBloomFilter) Marshal() ([]byte, error) {
	return bf.marshal(0, false)
}

// MarshalWithPrefix serializes the bloom filter with one leading tag byte.
func (bf *CBloomFilter) MarshalWithPrefix(prefix byte) ([]byte, error) {
	return bf.marshal(prefix, true)
}

func (bf *CBloomFilter) marshal(prefix byte, prefixed bool) ([]byte, error) {
	if bf == nil || bf.buf == nil {
		return nil, moerr.NewInternalErrorNoCtx("CBloomFilter.Marshal: CBloomFilter is nil or freed")
	}
	if !prefixed {
		return append([]byte(nil), bf.buf...), nil
	}
	data := make([]byte, len(bf.buf)+1)
	data[0] = prefix
	copy(data[1:], bf.buf)
	return data, nil
}

// Unmarshal reconstructs the bloom filter from a byte slice. The payload is
// validated before any probe trusts it: the magic, a nonzero power-of-two
// nbits, and a length that covers the bitmap.
func (bf *CBloomFilter) Unmarshal(data []byte) error {
	if bf.buf != nil {
		return moerr.NewInternalErrorNoCtx("CBloomFilter:Unmarshal filter is not empty")
	}
	if len(data) == 0 {
		return moerr.NewInternalErrorNoCtx("Invalid bloomfilter data: empty slice")
	}
	if len(data) < bloomWireOverhead || string(data[:4]) != bloomMagic {
		return moerr.NewInternalErrorNoCtx("Failed to unmarshal bloomfilter")
	}
	nbits := binary.LittleEndian.Uint64(data[8:])
	if nbits == 0 || bits.OnesCount64(nbits) != 1 ||
		uint64(len(data)-bloomWireOverhead) < (nbits+7)/8 {
		return moerr.NewInternalErrorNoCtx("Failed to unmarshal bloomfilter")
	}
	if binary.LittleEndian.Uint32(data[4:]) > MAX_K_SEED {
		return moerr.NewInternalErrorNoCtx("Failed to unmarshal bloomfilter")
	}
	if err := bf.alloc(bloomWireOverhead + int((nbits+7)/8)); err != nil {
		return err
	}
	copy(bf.buf, data)
	bf.bind()
	return nil
}

// TestAndAddVector tests and adds all elements in the vector to the bloom filter.
// It invokes the callback function for all elements in the vector.
func (bf *CBloomFilter) TestAndAddVector(v *vector.Vector, callBack func(bool, bool, int)) {
	if bf == nil || bf.buf == nil {
		return
	}
	if v.IsConstNull() {
		emitConstNull(v, callBack)
		return
	}
	nitem, isConst := vecPhysCount(v)
	if nitem == 0 {
		return
	}
	res := make([]uint8, nitem)
	bf.eachKey(v, nitem, isConst, func(i int, h xxh3.Uint128) {
		if bf.testAndAddHash(h) {
			res[i] = 1
		}
	})
	broadcastAddResults(v, res, isConst, callBack)
}

// TestVector tests all elements in the vector against the bloom filter.
// It invokes the callback function for all elements in the vector.
func (bf *CBloomFilter) TestVector(v *vector.Vector, callBack func(bool, bool, int)) []uint8 {
	if bf == nil || bf.buf == nil {
		return nil
	}
	if v.IsConstNull() {
		return emitConstNull(v, callBack)
	}
	nitem, isConst := vecPhysCount(v)
	if nitem == 0 {
		return make([]uint8, v.Length())
	}
	res := make([]uint8, nitem)
	bf.eachKey(v, nitem, isConst, func(i int, h xxh3.Uint128) {
		if bf.testHash(h) {
			res[i] = 1
		}
	})
	return broadcastResults(v, res, isConst, callBack)
}

// AddVector adds all elements in the vector to the bloom filter.
func (bf *CBloomFilter) AddVector(v *vector.Vector) {
	if bf == nil || bf.buf == nil || v.IsConstNull() {
		return
	}
	nitem, isConst := vecPhysCount(v)
	if nitem == 0 {
		return
	}
	bf.eachKey(v, nitem, isConst, func(_ int, h xxh3.Uint128) { bf.addHash(h) })
}

// eachKey hashes the first nitem physical rows of v, skipping NULLs (a constant
// has no per-row NULLs). The key width is resolved once for the vector.
func (bf *CBloomFilter) eachKey(v *vector.Vector, nitem int, isConst bool, fn func(int, xxh3.Uint128)) {
	var nulls interface{ Contains(uint64) bool }
	if !isConst && v.GetNulls().Any() {
		nulls = v.GetNulls()
	}
	seed := bf.seed
	if !v.GetType().IsFixedLen() {
		vs, area := vector.MustVarlenaRawData(v)
		nitem = min(nitem, len(vs))
		for i := 0; i < nitem; i++ {
			if nulls == nil || !nulls.Contains(uint64(i)) {
				fn(i, bloomHash(vs[i].GetByteSlice(area), seed))
			}
		}
		return
	}
	data := v.GetData()
	sz := v.GetType().TypeSize()
	nitem = min(nitem, len(data)/sz)
	for i := 0; i < nitem; i++ {
		if nulls != nil && nulls.Contains(uint64(i)) {
			continue
		}
		key := data[i*sz : i*sz+sz]
		var h xxh3.Uint128
		switch sz {
		case 1:
			h = hash64(uint64(int64(int8(key[0]))), seed)
		case 2:
			h = hash64(uint64(int64(int16(binary.LittleEndian.Uint16(key)))), seed)
		case 4:
			h = hash64(uint64(int64(int32(binary.LittleEndian.Uint32(key)))), seed)
		default:
			h = xxh3.Hash128Seed(key, seed)
		}
		fn(i, h)
	}
}

// A CONSTANT vector stores a single physical value (or none, for const-null) but reports a
// logical Length() equal to the row count. Passing the logical length to C over the 1-element
// (or empty) physical buffer causes out-of-range reads — false negatives — or a panic on the
// empty const-null buffer (#25621). These helpers make every method process only the physical
// element(s) and broadcast the single result across all logical rows.

// vecPhysCount returns the number of PHYSICAL elements to feed to C (1 for a non-null constant,
// 0 for a const-null, v.Length() otherwise) and whether v is a constant vector.
func vecPhysCount(v *vector.Vector) (nitem int, isConst bool) {
	if v.IsConst() {
		// A zero-logical-length constant still retains its single physical value (e.g.
		// NewConstFixed(...) then the public SetLength(0) on a reused/shrunk vector), but
		// it has no rows to process. Return 0 so every helper stays a no-op — preserving
		// the original `if v.Length() == 0 { return }` contract — instead of feeding the
		// retained value to C and mutating the filter for a logically empty input.
		if v.IsConstNull() || v.Length() == 0 {
			return 0, true
		}
		return 1, true
	}
	return v.Length(), false
}

// emitConstNull reports every logical row of a const-null vector as NULL with a not-present (0)
// result and returns the all-zero logical-length result slice.
func emitConstNull(v *vector.Vector, callBack func(bool, bool, int)) []uint8 {
	n := v.Length()
	if callBack != nil {
		for j := 0; j < n; j++ {
			callBack(false, true, j)
		}
	}
	return make([]uint8, n)
}

// broadcastResults expands physResults to a logical-length result slice and invokes callBack
// once per logical row. For a constant every row shares physResults[0] and is never NULL;
// otherwise row j uses physResults[j] and its own null bit.
func broadcastResults(v *vector.Vector, physResults []uint8, isConst bool, callBack func(bool, bool, int)) []uint8 {
	n := v.Length()
	if !isConst {
		if callBack != nil {
			nulls := v.GetNulls()
			for j := 0; j < n; j++ {
				callBack(physResults[j] != 0, nulls.Contains(uint64(j)), j)
			}
		}
		return physResults
	}
	out := make([]uint8, n)
	r := physResults[0]
	for j := 0; j < n; j++ {
		out[j] = r
	}
	if callBack != nil {
		for j := 0; j < n; j++ {
			callBack(r != 0, false, j)
		}
	}
	return out
}

// broadcastAddResults maps physical test-AND-add results onto logical rows.
// Unlike broadcastResults it is STATE-AWARE for a constant vector: test-and-add
// is stateful, so the single physical value is tested+added once (row 0's
// pre-insert result), and every subsequent logical row now observes the
// just-inserted value and reports present (true). Broadcasting row 0's
// pre-insert result to all rows (as the read-only broadcastResults does) would
// wrongly report repeated logical values as new to a dedup callback and make
// constant and flat representations of the same rows observably different.
func broadcastAddResults(v *vector.Vector, physResults []uint8, isConst bool, callBack func(bool, bool, int)) {
	if callBack == nil {
		return
	}
	n := v.Length()
	if !isConst {
		nulls := v.GetNulls()
		for j := 0; j < n; j++ {
			callBack(physResults[j] != 0, nulls.Contains(uint64(j)), j)
		}
		return
	}
	// Constant, non-null: row 0 carries the pre-insert result; after it inserts
	// the value, rows 1..n-1 always observe it (bloom filters have no false
	// negatives), so they report present.
	for j := 0; j < n; j++ {
		present := j > 0 || physResults[0] != 0
		callBack(present, false, j)
	}
}

// Merge merges another bloom filter into this one (bf becomes bf OR other).
// The nbits, seed, and k MUST be the same for both bloom filters.
func (bf *CBloomFilter) Merge(other *CBloomFilter) error {
	if bf == nil || bf.buf == nil {
		return moerr.NewInternalErrorNoCtx("CBloomFilter:Merge called on a nil or invalid bloom filter")
	}
	if other == nil || other.buf == nil {
		return moerr.NewInternalErrorNoCtx("CBloomFilter:Merge called with a nil or invalid 'other' bloom filter")
	}
	code := 0
	switch {
	case bf.mask != other.mask:
		code = 1
	case bf.seed != other.seed:
		code = 2
	case bf.k != other.k:
		code = 3
	}
	if code != 0 {
		return moerr.NewInternalErrorNoCtxf("failed to merge bloom filters, error code: %d", code)
	}
	for i := range bf.words {
		bf.words[i] |= other.words[i]
	}
	return nil
}

func (bf *CBloomFilter) GetNbits() uint64 {
	if bf == nil || bf.buf == nil {
		return 0
	}
	return bf.nbits()
}

func (bf *CBloomFilter) GetSeed() uint64 {
	if bf == nil || bf.buf == nil {
		return 0
	}
	return bf.seed
}

func (bf *CBloomFilter) GetK() uint32 {
	if bf == nil || bf.buf == nil {
		return 0
	}
	return uint32(bf.k)
}

// TryShare adds a reference unless the last one is already released, and reports whether
// it did. Unlike SharePointer it is safe against a concurrent last Free.
func (bf *CBloomFilter) TryShare() bool {
	return bf != nil && bf.refcnt.TryRetain()
}

// MarshaledSize returns the length of Marshal, without the prefix of MarshalWithPrefix.
func (bf *CBloomFilter) MarshaledSize() (int64, error) {
	if bf == nil || bf.buf == nil {
		return 0, moerr.NewInternalErrorNoCtx("CBloomFilter.MarshaledSize: CBloomFilter is nil or freed")
	}
	return int64(len(bf.buf)), nil
}

// HashVector appends the hashes of the non-NULL keys of v under seed to dst, two words
// per key (the low and high halves), and returns it.
func HashVector(seed uint64, v *vector.Vector, dst []uint64) []uint64 {
	if v.IsConstNull() {
		return dst
	}
	nitem, isConst := vecPhysCount(v)
	if nitem == 0 {
		return dst
	}
	keyed := CBloomFilter{seed: seed}
	keyed.eachKey(v, nitem, isConst, func(_ int, h xxh3.Uint128) {
		dst = append(dst, h.Lo, h.Hi)
	})
	return dst
}

// AddHashes adds the keys whose hashes HashVector wrote under the filter's seed.
func (bf *CBloomFilter) AddHashes(hashes []uint64) {
	if bf == nil || bf.buf == nil {
		return
	}
	for i := 0; i+1 < len(hashes); i += 2 {
		bf.addHash(xxh3.Uint128{Lo: hashes[i], Hi: hashes[i+1]})
	}
}

// ComputeNearestMemAndHashCountC is ComputeMemAndHashCountC with the bit count rounded to
// the nearest power of two, not up, and returns the filter's memory bytes; the false
// positive rate is then at most about twice probability. ok is false outside the
// supported cardinalities.
func ComputeNearestMemAndHashCountC(rowCount int64, probability float64) (nbits uint64, k uint32, bytes int64, ok bool) {
	if rowCount <= 0 || rowCount >= 1_000_000_001 {
		return 0, 0, 0, false
	}
	nbits, k = ComputeMemAndHashCountC(rowCount, probability)
	if probability <= 0 {
		probability = 0.001
	}
	need := -float64(k) * float64(rowCount) / math.Log(1-math.Pow(probability, 1.0/float64(k)))
	if nbits > 64 && float64(nbits/2)*math.Sqrt2 >= need {
		nbits /= 2
	}
	return nbits, k, int64(bloomWireOverhead + (nbits+7)/8), true
}

// ComputeMemForHashCountC returns the bits, rounded up to a power of two, and the hash
// count of a bloom filter of rowCount keys whose false positive rate is at most
// probability, using the optimal hash count but at most maxK, and the filter's memory
// bytes. ok is false outside the supported cardinalities or a probability outside (0, 1).
func ComputeMemForHashCountC(rowCount int64, probability float64, maxK uint32) (nbits uint64, k uint32, bytes int64, ok bool) {
	if rowCount <= 0 || rowCount >= 1_000_000_001 || !(probability > 0 && probability < 1) {
		return 0, 0, 0, false
	}
	optimal := math.Round(-math.Log(probability) / math.Ln2)
	k = uint32(min(max(optimal, 1), float64(min(maxK, MAX_K_SEED))))
	bits := -float64(k) * float64(rowCount) / math.Log1p(-math.Pow(probability, 1/float64(k)))
	nbits = nextPow2(uint64(math.Ceil(bits)))
	return nbits, k, int64(bloomWireOverhead + (nbits+7)/8), true
}
