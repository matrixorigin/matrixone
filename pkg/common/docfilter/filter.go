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
	"slices"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// bloomFpProbability is the false-positive rate for the CBloomFilter fallback
// (used for non-integer PKs). Matches the previous fulltext/IVF values.
const bloomFpProbability = 0.001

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

// CFilter is the C-search ADAPTER contract: a MembershipFilter that can also
// expose an opaque probe pointer + structure tag for cgo. The vector-index search
// bridges (pkg/vectorindex/usearchex, pkg/cuvs) take only filters built in C
// memory, through CMembershipOf, and test each key against the structure
// directly.
type CFilter interface {
	MembershipFilter
	// CHandle returns the opaque pointer C borrows: a native handle, or the
	// Go-owned payload of a Sorted64Filter.
	CHandle() unsafe.Pointer
	// CKind reports the structure tag (TagBloom / TagCRoaring / TagCbitmap /
	// TagSorted64), telling the bridge which C membership test to dispatch.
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
// (the cuVS filter mask): a *CbitmapFilter, *CRoaringFilter or *CSorted64Filter. A C
// bloom filter is an error there too.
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
// f is no membership. Only a membership in C memory is accepted: a *CbitmapFilter,
// *CRoaringFilter or *CSorted64Filter (NewForC), or a C bloom filter. A Go-owned
// Sorted64Filter is an error, as is an invalid filter: passing it as no membership
// would return rows the filter excludes.
func CMembershipOf(f MembershipFilter) (CMembership, error) {
	if f == nil {
		return CMembership{}, nil
	}
	if !f.Valid() {
		return CMembership{}, moerr.NewInternalErrorNoCtx("docfilter: invalid (non-nil) membership filter")
	}
	var cf CFilter
	switch t := f.(type) {
	case *CbitmapFilter:
		cf = t
	case *CRoaringFilter:
		cf = t
	case *CSorted64Filter:
		cf = t
	case *CPagedBitmapFilter:
		cf = t
	case *cbloomFilter:
		cf = t
	default:
		return CMembership{}, moerr.NewInternalErrorNoCtxf("docfilter: membership filter %T is not built in C memory", f)
	}
	handle := cf.CHandle()
	if handle == nil {
		return CMembership{}, moerr.NewInternalErrorNoCtx("docfilter: membership filter has nil handle")
	}
	return CMembership{Handle: handle, Kind: cf.CKind()}, nil
}

var (
	_ MembershipFilter = (*CbitmapFilter)(nil)
	_ MembershipFilter = (*CRoaringFilter)(nil)
	_ MembershipFilter = (*cbloomFilter)(nil)
	_ MembershipFilter = (*Sorted64Filter)(nil)
	// Every concrete filter also satisfies the C-search bridge adapter.
	_ CFilter = (*CbitmapFilter)(nil)
	_ CFilter = (*CRoaringFilter)(nil)
	_ CFilter = (*cbloomFilter)(nil)
	_ CFilter = (*Sorted64Filter)(nil)
)

// Build serializes the best doc_id filter for the whole vector and returns the
// tagged bytes: an exact set (cbitmap for a cost-effective integer-id range,
// else Sorted64) for integer PKs, or a CBloomFilter for non-integer PKs. Dense
// integer and bloom probes read the column buffer directly in C. Callers just
// transport the bytes; New reconstructs the right filter from the tag.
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
	case TagCbitmap, TagCRoaring, TagSorted64, TagBloom, TagPagedBitmap:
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
	case TagCRoaring:
		f, err := NewCRoaringFilter(payload)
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

// CHandle returns the underlying C bloomfilter_t* for the cgo search bridge.
func (f *cbloomFilter) CHandle() unsafe.Pointer {
	if f == nil || f.bf == nil {
		return nil
	}
	return unsafe.Pointer(f.bf.Ptr())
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

// NewBloom builds an approximate membership of the keys visit yields, sized for count
// keys. Its memory is reserved with admission until the last Free.
func NewBloom(visit VectorVisitor, count uint64, admission MemoryAdmission) (MembershipFilter, error) {
	if count > math.MaxInt64 {
		return nil, moerr.NewInvalidInputNoCtx("docfilter: invalid bloom size")
	}
	bytes, ok := bloomfilter.EstimateCBloomFilterMemoryBytes(int64(count), bloomFpProbability)
	if !ok {
		return nil, moerr.NewInvalidInputNoCtx("docfilter: invalid bloom size")
	}
	release, err := acquireMemory(admission, bytes)
	if err != nil {
		return nil, err
	}
	bf := bloomfilter.NewCBloomFilterWithProbability(int64(count), bloomFpProbability)
	if err = visit(func(v *vector.Vector) error { bf.AddVector(v); return nil }); err != nil {
		bf.Free()
		if release != nil {
			release()
		}
		return nil, err
	}
	return &cbloomFilter{bf: bf, memory: newSharedMemoryRelease(release)}, nil
}

// BloomKeys collects the hashes of keys of any type under one seed; parts with the same
// seed merge by their hashes, and Build adds them all to one bloom filter sized for them.
type BloomKeys struct {
	seed      uint64
	admission MemoryAdmission
	parts     [][]uint64
	releases  []func()
}

// NewBloomKeys returns an empty collection of keys hashed with seed, whose memory is
// reserved with admission.
func NewBloomKeys(seed uint64, admission MemoryAdmission) *BloomKeys {
	return &BloomKeys{seed: seed, admission: admission, parts: [][]uint64{nil}}
}

// Add adds the hashes of the non-NULL keys of v.
func (b *BloomKeys) Add(v *vector.Vector) error {
	cur := &b.parts[len(b.parts)-1]
	need := 2 * v.Length()
	if free := cap(*cur) - len(*cur); free < need {
		grow := max(cap(*cur), need)
		release, err := acquireMemory(b.admission, int64(grow)*8)
		if err != nil {
			return err
		}
		if release != nil {
			b.releases = append(b.releases, release)
		}
		*cur = slices.Grow(*cur, grow)
	}
	*cur = bloomfilter.HashVector(b.seed, v, *cur)
	return nil
}

// Keys returns the number of keys added, duplicates included.
func (b *BloomKeys) Keys() uint64 {
	var n uint64
	for _, p := range b.parts {
		n += uint64(len(p) / 2)
	}
	return n
}

// Merge moves the hashes of others into b.
func (b *BloomKeys) Merge(others ...*BloomKeys) error {
	for _, o := range others {
		if o.seed != b.seed {
			return moerr.NewInternalErrorNoCtx("docfilter: bloom keys with different seeds")
		}
		b.parts = append(b.parts, o.parts...)
		b.releases = append(b.releases, o.releases...)
		o.parts, o.releases = nil, nil
	}
	return nil
}

// Build returns a bloom filter of the keys sized for their number, and that number,
// duplicates included; it frees the hashes and returns nil with no keys.
func (b *BloomKeys) Build() (MembershipFilter, uint64, error) {
	defer b.Free()
	count := b.Keys()
	if count == 0 {
		return nil, 0, nil
	}
	if count > math.MaxInt64 {
		return nil, 0, moerr.NewInvalidInputNoCtx("docfilter: invalid bloom size")
	}
	nbits, k, bytes, ok := bloomfilter.ComputeNearestMemAndHashCountC(int64(count), bloomFpProbability)
	if !ok {
		return nil, 0, moerr.NewInvalidInputNoCtx("docfilter: invalid bloom size")
	}
	release, err := acquireMemory(b.admission, bytes)
	if err != nil {
		return nil, 0, err
	}
	bf := bloomfilter.NewCBloomFilterWithSeed(nbits, k, b.seed)
	for _, p := range b.parts {
		bf.AddHashes(p)
	}
	return &cbloomFilter{bf: bf, memory: newSharedMemoryRelease(release)}, count, nil
}

// Free releases the hashes and their reservation.
func (b *BloomKeys) Free() {
	if b == nil {
		return
	}
	b.parts = nil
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
	case *CRoaringFilter:
		if t.refcnt.TryRetain() {
			return t
		}
		return nil
	case *CSorted64Filter:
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
		return t.taggedSize()
	case *CRoaringFilter:
		return t.taggedSize()
	case *CSorted64Filter:
		return t.taggedSize()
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

// Marshal serializes f as the tagged bytes New reconstructs. A cbitmap, CRoaring,
// sorted64, paged bitmap or bloom filter keeps its own structure. The bytes are a Go
// copy of the filter; serializing allocates no C memory.
func Marshal(f MembershipFilter) ([]byte, error) {
	switch t := f.(type) {
	case *CbitmapFilter:
		return t.taggedBytes()
	case *CRoaringFilter:
		return t.taggedBytes()
	case *CSorted64Filter:
		return t.taggedBytes()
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
