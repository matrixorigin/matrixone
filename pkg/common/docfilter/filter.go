// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package docfilter

import (
	"math"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// bloomFpProbability is the false-positive rate for the CBloomFilter fallback
// (used for non-integer PKs). Matches the previous fulltext/IVF values.
const bloomFpProbability = 0.001

// bloomMemberFalsePositives is the false positives a bloom filter may expect over its
// probe rows, as a share of its keys; bloomMaxHashes is its most hash functions.
const (
	bloomMemberFalsePositives = 0.001
	bloomMaxHashes            = 4
)

// MembershipFilter is the primary-key membership PROBE contract (fulltext calls
// the PK doc_id). Its method set is the consumer interface
// engine.MembershipFilter (Test/TestVector/Valid/Exact/Free) plus Share — so a
// value can be stored directly in engine.FilterHint.BF without this package
// importing engine (a pkg/common -> pkg/vm/engine layering inversion). The
// consumer half is kept compatible with engine.MembershipFilter by a
// compile-time assertion in package disttae; that shared method set's single
// source of truth lives in engine.
//
// This is intentionally free of any cgo/unsafe detail: a general filter
// filter implementation only needs to probe. The C-bridge methods live on the
// separate CFilter contract below, which the cgo search bridge type-asserts.
//
// Callers obtain one via New (from tagged bytes produced by Build) and never
// need to know which concrete structure (cbitmap / Sorted64 / bloom) backs it.
type MembershipFilter interface {
	// Test reports whether the raw fixed bytes of a single key may be present.
	Test(data []byte) bool
	// TestVector tests every row of a key vector, invoking cb(exist, isnull, row).
	TestVector(v *vector.Vector, cb func(bool, bool, int)) []uint8
	// Valid reports whether the filter is usable.
	Valid() bool
	// Exact reports whether membership is exact (a set, no false positives)
	// rather than approximate (a bloom filter).
	Exact() bool
	// Free releases resources / drops one share.
	Free()
	// Share returns a filter for one parallel reader (refcount or per-reader wrapper).
	Share() MembershipFilter
}

// CFilter is the C-search ADAPTER contract: a MembershipFilter whose probe
// structure is one native buffer laid out as cgo/membership.h reads it. The
// vector-index search bridges (pkg/vectorindex/usearchex, pkg/cuvs) take only
// such filters, through CMembershipOf, and test each key against the buffer
// directly.
type CFilter interface {
	MembershipFilter
	// CBytes returns the native buffer C borrows (off the Go heap, valid until
	// the last Free), or nil when the filter has none.
	CBytes() []byte
	// CKind reports the structure tag (TagBloom / TagCbitmap / TagSorted64),
	// telling the bridge which C membership test to dispatch.
	CKind() byte
}

// CMembership is the C view of a membership filter, mo_membership_t in
// cgo/membership.h: the handle and structure tag a C membership test dispatches
// on. A nil Handle is no membership.
type CMembership struct {
	Handle unsafe.Pointer
	Kind   byte
}

// CExactMembershipOf is CMembershipOf for a consumer that needs an exact membership
// (the cuVS filter mask): a native *CbitmapFilter or *Sorted64Filter. A bloom
// filter is an error there.
func CExactMembershipOf(f MembershipFilter) (CMembership, error) {
	m, err := CMembershipOf(f)
	if err != nil {
		return CMembership{}, err
	}
	if m.Handle != nil && m.Kind == TagBloom {
		return CMembership{}, moerr.NewInternalErrorNoCtx("docfilter: an exact membership is required, not a bloom filter")
	}
	return m, nil
}

// CMembershipOf returns the C view of f for a C or C++ consumer (usearch, cuVS); a nil
// f is no membership. Only a membership in native memory is accepted: a
// *CbitmapFilter, a *Sorted64Filter built by NewForC, or a bloom filter. A
// Sorted64Filter aliasing Go bytes (reconstructed from the wire) is an error,
// as is an invalid filter: passing it as no membership would return rows the
// filter excludes.
func CMembershipOf(f MembershipFilter) (CMembership, error) {
	if f == nil {
		return CMembership{}, nil
	}
	if !f.Valid() {
		return CMembership{}, moerr.NewInternalErrorNoCtx("docfilter: invalid (non-nil) membership filter")
	}
	cf, ok := f.(CFilter)
	if !ok {
		return CMembership{}, moerr.NewInternalErrorNoCtxf("docfilter: membership filter %T is not built in native memory", f)
	}
	buf := cf.CBytes()
	if len(buf) == 0 {
		return CMembership{}, moerr.NewInternalErrorNoCtxf("docfilter: membership filter %T is not built in native memory", f)
	}
	return CMembership{Handle: unsafe.Pointer(unsafe.SliceData(buf)), Kind: cf.CKind()}, nil
}

var (
	_ MembershipFilter = (*CbitmapFilter)(nil)
	_ MembershipFilter = (*cbloomFilter)(nil)
	_ MembershipFilter = (*Sorted64Filter)(nil)
	// The filters C can read satisfy the C-search bridge adapter.
	_ CFilter = (*CbitmapFilter)(nil)
	_ CFilter = (*cbloomFilter)(nil)
	_ CFilter = (*Sorted64Filter)(nil)
)

// Build serializes the best doc_id filter for the whole vector and returns the
// tagged bytes: an exact set (cbitmap for a cost-effective integer-id range,
// else Sorted64) for integer PKs, or a CBloomFilter for non-integer PKs.
// Callers just transport the bytes; New reconstructs the right filter from the tag.
func Build(v *vector.Vector) ([]byte, error) {
	return BuildWithMemoryAdmission(v, nil)
}

// BuildWithMemoryAdmission is Build with CN-wide peak-memory admission at the
// allocation site. A denied reservation is an error because silently omitting
// an exact prefilter can change Top-K results.
func BuildWithMemoryAdmission(
	v *vector.Vector,
	admission MemoryAdmission,
) ([]byte, error) {
	bytes, ok := buildAllocationBytes(v)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx(
			"docfilter: invalid filter allocation size")
	}
	release, err := acquireMemory(admission, bytes)
	if err != nil {
		return nil, err
	}
	if release != nil {
		defer release()
	}
	if SupportsBitset(*v.GetType()) {
		return buildTaggedIntegerFilter(v)
	}
	return buildTaggedBloomBytes(v)
}

// New reconstructs a MembershipFilter from the tagged bytes produced by Build.
func New(data []byte) (MembershipFilter, error) {
	return NewWithMemoryAdmission(data, nil)
}

// NewWithMemoryAdmission is New with one shared lease covering the retained
// wire payload and any reconstructed allocation. The last shared reader frees
// the filter, refreshes RSS, and then releases the reservation.
func NewWithMemoryAdmission(
	data []byte,
	admission MemoryAdmission,
) (MembershipFilter, error) {
	if len(data) <= 1 {
		return nil, moerr.NewInternalErrorNoCtx("docfilter: empty filter payload")
	}
	tag, payload := data[0], data[1:]
	switch tag {
	case TagCbitmap, TagSorted64, TagBloom, TagPagedBitmap:
	default:
		return nil, moerr.NewInternalErrorNoCtx("docfilter: unknown filter tag")
	}
	bytes, ok := reconstructAllocationBytes(tag, payload)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("docfilter: invalid filter allocation size")
	}
	release, err := acquireMemory(admission, bytes)
	if err != nil {
		return nil, err
	}
	owned := false
	defer func() {
		if !owned && release != nil {
			release()
		}
	}()
	switch tag {
	case TagCbitmap:
		f, err := NewCbitmapFilter(payload)
		if err != nil {
			return nil, err
		}
		f.memoryRelease = release
		owned = true
		return f, nil
	case TagSorted64:
		f, err := NewSorted64Filter(payload)
		if err != nil {
			return nil, err
		}
		f.memoryRelease = release
		owned = true
		return f, nil
	case TagPagedBitmap:
		f, err := NewCPagedBitmapFilter(payload)
		if err != nil {
			return nil, err
		}
		f.memoryRelease = release
		owned = true
		return f, nil
	case TagBloom:
		bf := &bloomfilter.CBloomFilter{}
		if err := bf.Unmarshal(payload); err != nil {
			return nil, err
		}
		owned = true
		return &cbloomFilter{bf: bf, memory: newSharedMemoryRelease(release)}, nil
	default:
		return nil, moerr.NewInternalErrorNoCtx("docfilter: unknown filter tag")
	}
}

func buildTaggedBloomBytes(v *vector.Vector) ([]byte, error) {
	return buildBloomBytesMode(v, true)
}

func buildBloomBytesMode(v *vector.Vector, tagged bool) ([]byte, error) {
	bf := bloomfilter.NewCBloomFilterWithProbability(int64(v.Length()), bloomFpProbability)
	defer bf.Free()
	bf.AddVector(v)
	if tagged {
		return bf.MarshalWithPrefix(TagBloom)
	}
	return bf.Marshal()
}

// cbloomFilter adapts *bloomfilter.CBloomFilter to MembershipFilter (the non-integer
// PK fallback), so New can return it behind the interface like the bitsets.
type cbloomFilter struct {
	bf     *bloomfilter.CBloomFilter
	memory *sharedMemoryRelease
}

func (f *cbloomFilter) Test(data []byte) bool {
	return f != nil && f.bf != nil && f.bf.Test(data)
}

func (f *cbloomFilter) TestVector(v *vector.Vector, cb func(bool, bool, int)) []uint8 {
	if f == nil || f.bf == nil {
		return nil
	}
	return f.bf.TestVector(v, cb)
}

func (f *cbloomFilter) Valid() bool {
	return f != nil && f.bf != nil && f.bf.Valid()
}

// Exact is false: a bloom filter is approximate (has false positives).
func (f *cbloomFilter) Exact() bool { return false }

// CBytes returns the bloom filter's native buffer for the C search bridge.
func (f *cbloomFilter) CBytes() []byte {
	if f == nil || f.bf == nil {
		return nil
	}
	return f.bf.Bytes()
}

// CKind reports the bloom structure tag.
func (f *cbloomFilter) CKind() byte { return TagBloom }

// Free drops one reference; the C bloom filter and its memory are released when the
// last is freed.
func (f *cbloomFilter) Free() {
	if f != nil && f.bf.Valid() {
		f.bf.Free()
		f.memory.free()
	}
}

// Share returns f with one more reference.
func (f *cbloomFilter) Share() MembershipFilter {
	f.memory.share()
	f.bf.SharePointer()
	return f
}

// The bloom filter constructors; they panic when the native allocation fails.
var (
	newBloom         = bloomfilter.NewCBloomFilter
	newBloomWithSeed = bloomfilter.NewCBloomFilterWithSeed
)

// bloomShape returns the bits, hash count and memory bytes of a bloom filter of keys keys
// tested against probeRows rows (0: unknown). Its false positive rate is
// bloomFpProbability, or lower so that the probe rows expect at most
// bloomMemberFalsePositives × keys false positives: a few keys among many rows would
// otherwise pass fewer members than false positives.
func bloomShape(keys, probeRows uint64) (nbits uint64, k uint32, bytes int64, ok bool) {
	if keys > math.MaxInt64 {
		return 0, 0, 0, false
	}
	n := int64(max(keys, 2))
	if p := bloomMemberFalsePositives * float64(n) / float64(probeRows); probeRows > 0 && p < bloomFpProbability {
		return bloomfilter.ComputeMemForHashCountC(n, p, bloomMaxHashes)
	}
	return bloomfilter.ComputeNearestMemAndHashCountC(n, bloomFpProbability)
}

// NewBloom builds an approximate membership of the keys visit yields, sized for count
// keys tested against probeRows rows (bloomShape). Its memory is reserved with admission
// until the last Free.
func NewBloom(visit VectorVisitor, count, probeRows uint64, admission MemoryAdmission) (MembershipFilter, error) {
	nbits, k, bytes, ok := bloomShape(count, probeRows)
	if !ok {
		return nil, moerr.NewInvalidInputNoCtx("docfilter: invalid bloom size")
	}
	release, err := acquireMemory(admission, bytes)
	if err != nil {
		return nil, err
	}
	owned := false
	defer func() {
		if !owned && release != nil {
			release()
		}
	}()
	bf := newBloom(nbits, k)
	if err = visit(func(v *vector.Vector) error { bf.AddVector(v); return nil }); err != nil {
		bf.Free()
		return nil, err
	}
	owned = true
	return &cbloomFilter{bf: bf, memory: newSharedMemoryRelease(release)}, nil
}

// BloomKeys collects the hashes of keys of any type under one seed; parts with the same
// seed merge by their hashes, and Build adds them all to one bloom filter sized for them.
type BloomKeys struct {
	seed      uint64
	probeRows uint64
	admission MemoryAdmission
	parts     [][]uint64
	releases  []func()
	keys      uint64
}

// bloomHashChunkWords is the words of one chunk of hashes, 64 KiB; a larger batch gets a
// chunk of its own, rounded to whole 8 KiB pages so its allocation is what is reserved.
const (
	bloomHashChunkWords = 8 << 10
	bloomHashPageWords  = 1 << 10
)

// NewBloomKeys returns an empty collection of keys hashed with seed, for a bloom filter
// tested against probeRows rows (0: unknown), whose memory is reserved with admission.
func NewBloomKeys(seed, probeRows uint64, admission MemoryAdmission) *BloomKeys {
	return &BloomKeys{seed: seed, probeRows: probeRows, admission: admission}
}

// Add adds the hashes of the non-NULL keys of v. A constant adds one hash for all its
// rows; every row counts as a key.
func (b *BloomKeys) Add(v *vector.Vector) error {
	keys, stored := nonNullKeys(v)
	if keys == 0 {
		return nil
	}
	need := 2 * stored
	if len(b.parts) == 0 || cap(b.parts[len(b.parts)-1])-len(b.parts[len(b.parts)-1]) < need {
		words := max(need, bloomHashChunkWords)
		words = (words + bloomHashPageWords - 1) / bloomHashPageWords * bloomHashPageWords
		release, err := acquireMemory(b.admission, int64(words)*8)
		if err != nil {
			return err
		}
		if release != nil {
			b.releases = append(b.releases, release)
		}
		b.parts = append(b.parts, make([]uint64, 0, words))
	}
	cur := &b.parts[len(b.parts)-1]
	*cur = bloomfilter.HashVector(b.seed, v, *cur)
	b.keys += uint64(keys)
	return nil
}

// nonNullKeys returns the non-NULL keys of v and the hashes HashVector stores for them:
// one for a non-null constant.
func nonNullKeys(v *vector.Vector) (keys, stored int) {
	if v.IsConst() {
		if v.IsConstNull() || v.Length() == 0 {
			return 0, 0
		}
		return v.Length(), 1
	}
	keys = v.Length() - v.GetNulls().Count()
	return keys, keys
}

// Keys returns the number of keys added, duplicates included.
func (b *BloomKeys) Keys() uint64 {
	return b.keys
}

// Merge moves the hashes of others into b.
func (b *BloomKeys) Merge(others ...*BloomKeys) error {
	for _, o := range others {
		if o.seed != b.seed {
			return moerr.NewInternalErrorNoCtx("docfilter: bloom keys with different seeds")
		}
		b.parts = append(b.parts, o.parts...)
		b.releases = append(b.releases, o.releases...)
		b.keys += o.keys
		o.parts, o.releases, o.keys = nil, nil, 0
	}
	return nil
}

// Build returns a bloom filter of the keys sized for their number and the probe rows
// (bloomShape), and that number,
// duplicates included; it frees the hashes and returns nil with no keys.
func (b *BloomKeys) Build() (MembershipFilter, uint64, error) {
	defer b.Free()
	count := b.Keys()
	if count == 0 {
		return nil, 0, nil
	}
	nbits, k, bytes, ok := bloomShape(count, b.probeRows)
	if !ok {
		return nil, 0, moerr.NewInvalidInputNoCtx("docfilter: invalid bloom size")
	}
	release, err := acquireMemory(b.admission, bytes)
	if err != nil {
		return nil, 0, err
	}
	owned := false
	defer func() {
		if !owned && release != nil {
			release()
		}
	}()
	bf := newBloomWithSeed(nbits, k, b.seed)
	for _, p := range b.parts {
		bf.AddHashes(p)
	}
	owned = true
	return &cbloomFilter{bf: bf, memory: newSharedMemoryRelease(release)}, count, nil
}

// Free releases the hashes and their reservation.
func (b *BloomKeys) Free() {
	if b == nil {
		return
	}
	b.parts, b.keys = nil, 0
	for _, r := range b.releases {
		r()
	}
	b.releases = nil
}

// TryShare returns a new reference to f, or nil when f is nil or already released.
func TryShare(f MembershipFilter) MembershipFilter {
	switch t := f.(type) {
	case nil:
		return nil
	case *CbitmapFilter:
		if t.refcnt.TryRetain() {
			return t
		}
		return nil
	case *Sorted64Filter:
		if t.refcnt.TryRetain() {
			return t
		}
		return nil
	case *CPagedBitmapFilter:
		if t.refcnt.TryRetain() {
			return t
		}
		return nil
	case *cbloomFilter:
		// The admission lease is taken first: a concurrent last Free releases the bloom
		// before its lease, so a lease taken here outlives the bloom check below.
		if t == nil || !t.memory.tryShare() {
			return nil
		}
		if !t.bf.TryShare() {
			t.memory.free()
			return nil
		}
		return t
	}
	if !f.Valid() {
		return nil
	}
	return f.Share()
}

// MarshaledSize returns the length of Marshal(f).
func MarshaledSize(f MembershipFilter) (int64, error) {
	switch t := f.(type) {
	case *CbitmapFilter:
		if !t.Valid() {
			return 0, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		return int64(len(t.buf)) + 1, nil
	case *Sorted64Filter:
		if !t.Valid() {
			return 0, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		return int64(len(t.data)) + 1, nil
	case *CPagedBitmapFilter:
		return t.taggedSize()
	case *cbloomFilter:
		if !t.Valid() {
			return 0, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		n, err := t.bf.MarshaledSize()
		return n + 1, err
	default:
		return 0, moerr.NewInternalErrorNoCtxf("docfilter: cannot serialize membership filter %T", f)
	}
}

// MarshalWithMemoryAdmission is Marshal with the bytes reserved through admission before
// they are allocated. release returns the reservation once the bytes are no longer held;
// it is nil when nothing was reserved.
func MarshalWithMemoryAdmission(f MembershipFilter, admission MemoryAdmission) (data []byte, release func(), err error) {
	size, err := MarshaledSize(f)
	if err != nil {
		return nil, nil, err
	}
	if release, err = acquireMemory(admission, size); err != nil {
		return nil, nil, err
	}
	if data, err = Marshal(f); err != nil {
		if release != nil {
			release()
		}
		return nil, nil, err
	}
	return data, release, nil
}

// Marshal serializes f as the tagged bytes New reconstructs. A cbitmap, sorted64, paged
// bitmap or bloom filter keeps its own structure. The bytes are a Go copy of the filter;
// serializing allocates no native memory.
func Marshal(f MembershipFilter) ([]byte, error) {
	switch t := f.(type) {
	case *CbitmapFilter:
		if !t.Valid() {
			return nil, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		return append([]byte{TagCbitmap}, t.buf...), nil
	case *Sorted64Filter:
		if !t.Valid() {
			return nil, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		return append([]byte{TagSorted64}, t.data...), nil
	case *CPagedBitmapFilter:
		return t.taggedBytes()
	case *cbloomFilter:
		if !t.Valid() {
			return nil, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		return t.bf.MarshalWithPrefix(TagBloom)
	default:
		return nil, moerr.NewInternalErrorNoCtxf("docfilter: cannot serialize membership filter %T", f)
	}
}
