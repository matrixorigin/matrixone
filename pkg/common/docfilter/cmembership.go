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

/*
#include <stdlib.h>
#include "../../../cgo/cbitmap.h"
#include "../../../cgo/croaring.h"
#include "../../../cgo/sorted64.h"
#include "../../../cgo/membership.h"
static void *mo_pbitmap_new(void) {
  void *out = NULL;
  if (mo_pbitmap_create(&out) != MO_CBITMAP_OK) return NULL;
  return out;
}
static void *mo_cbitmap_create_keys(uint64_t base, uint64_t nbits) {
  void *out = NULL;
  if (mo_cbitmap_create(base, nbits, &out) != MO_CBITMAP_OK) return NULL;
  return out;
}
typedef struct {
  uint64_t *out;
  size_t cap;
  size_t n;
} mo_membership_keys_t;
static bool mo_membership_keys_visit(uint64_t key, void *state) {
  mo_membership_keys_t *s = (mo_membership_keys_t *)state;
  if (s->out) {
    if (s->n == s->cap) return false;
    s->out[s->n] = key;
  }
  s->n++;
  return true;
}
// Copies up to cap keys into out, or counts them when out is NULL. Returns
// SIZE_MAX for a kind other than cbitmap, CRoaring or sorted64.
static size_t mo_membership_keys(const void *filter, int kind, uint64_t *out,
                                 size_t cap) {
  mo_membership_t m = {filter, kind};
  mo_membership_keys_t s = {out, cap, 0};
  if (!mo_membership_foreach_key(&m, mo_membership_keys_visit, &s)) return SIZE_MAX;
  return s.n;
}
*/
import "C"

import (
	"context"
	"math"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// NewForCKeys builds one exact native set from the complete payload. Global
// cardinality/range choose the representation once; no whole-build Vector or
// per-row cgo call is needed. The caller owns a payload reference until return.
func NewForCKeys(ctx context.Context, keys *keycodec.KeyPayload, admission MemoryAdmission) (MembershipFilter, error) {
	if keys == nil {
		return nil, moerr.NewInvalidInputNoCtx("docfilter: missing runtime keys")
	}
	if keys.ChunkCount() == 1 {
		var filter MembershipFilter
		err := keys.Visit(ctx, func(v *vector.Vector) (err error) { filter, err = NewForC(v, admission); return err })
		return filter, err
	}
	visit := func(fn func(*vector.Vector) error) error { return keys.Visit(ctx, fn) }
	return newForCChunks(visit, keys.Rows(), 0, admission)
}

// VectorVisitor calls fn on each key vector of a key set, stopping at its first error.
type VectorVisitor func(fn func(*vector.Vector) error) error

// NewForCVectors builds the exact native set of the integer keys of vecs, which may
// repeat keys and hold NULLs. distinct is the number of distinct non-NULL keys; it
// chooses the representation as NewForCKeys chooses it for that many unique keys.
func NewForCVectors(ctx context.Context, vecs []*vector.Vector, distinct uint64, admission MemoryAdmission) (MembershipFilter, error) {
	rows := uint64(0)
	for _, v := range vecs {
		_, _, _, nitem, _, _ := vecFixedArgs(v)
		rows += uint64(nitem)
	}
	visit := func(fn func(*vector.Vector) error) error {
		for _, v := range vecs {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := fn(v); err != nil {
				return err
			}
		}
		return nil
	}
	return newForCChunks(visit, rows, distinct, admission)
}

// newForCChunks builds the exact native set of the integer keys visit yields. rows is
// the number of physical rows; distinct, when non-zero, replaces the counted non-NULL
// values in choosing the representation.
func newForCChunks(visit VectorVisitor, rows, distinct uint64, admission MemoryAdmission) (MembershipFilter, error) {
	var rng integerRange
	err := visit(func(v *vector.Vector) error {
		r, ok := integerValueRange(v)
		if !ok {
			return moerr.NewInvalidInputNoCtx("docfilter: C membership needs integer keys")
		}
		if r.count == 0 {
			return nil
		}
		if rng.count == 0 {
			rng = r
			return nil
		}
		rng.count += r.count
		rng.min = min(rng.min, r.min)
		rng.max = max(rng.max, r.max)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if distinct != 0 && rng.count != 0 {
		rng.count = min(rng.count, distinct)
	}
	base := uint64(0)
	if CbitmapUseOffset {
		base = rng.min
	}
	if bitCap := cbitmapBitCapForCount(rng.count); rng.count != 0 && bitCap != 0 && rng.max-base < bitCap {
		span := rng.max - base + 1
		release, err := acquireMemory(admission, int64(3*8+((span+63)/64)*8))
		if err != nil {
			return nil, err
		}
		ptr := C.mo_cbitmap_create_keys(C.uint64_t(base), C.uint64_t(span))
		if ptr == nil {
			if release != nil {
				release()
			}
			return nil, moerr.NewInternalErrorNoCtx("cbitmap: allocation failed")
		}
		filter := newCbitmapFilter(ptr, release)
		err = visit(func(v *vector.Vector) error {
			data, length, width, nitem, nulls, nullLen := vecFixedArgs(v)
			status := C.mo_cbitmap_add_fixed(ptr, data, length, width, nitem, nulls, nullLen)
			if status != C.MO_CBITMAP_OK {
				return moerr.NewInternalErrorNoCtxf("cbitmap: chunk add failed with status %d", int(status))
			}
			return nil
		})
		if err != nil {
			filter.Free()
			return nil, err
		}
		return filter, nil
	}
	roaringBytes, roaringOK := croaringBuildUpperBound(rng)
	sortedBytes, sortedOK := csorted64BuildUpperBound(rng.count)
	allocBytes, allocOK := csorted64BuildUpperBound(rows)
	if !sortedOK || !allocOK {
		return nil, moerr.NewInvalidInputNoCtx("docfilter: membership size overflow")
	}
	if roaringOK && roaringBytes < sortedBytes {
		release, err := acquireMemory(admission, roaringBytes)
		if err != nil {
			return nil, err
		}
		ptr := C.mo_croaring_create()
		if ptr == nil {
			if release != nil {
				release()
			}
			return nil, moerr.NewInternalErrorNoCtx("croaring: allocation failed")
		}
		filter := newCRoaringFilter(ptr, release)
		err = visit(func(v *vector.Vector) error {
			data, length, width, nitem, nulls, nullLen := vecFixedArgs(v)
			if !bool(C.mo_croaring_add_fixed(ptr, data, length, width, nitem, nulls, nullLen)) {
				return moerr.NewInternalErrorNoCtx("croaring: chunk add failed")
			}
			return nil
		})
		if err != nil {
			filter.Free()
			return nil, err
		}
		C.mo_croaring_run_optimize(ptr)
		return filter, nil
	}
	release, err := acquireMemory(admission, allocBytes)
	if err != nil {
		return nil, err
	}
	ptr := C.mo_sorted64_create(C.size_t(rows))
	if ptr == nil {
		if release != nil {
			release()
		}
		return nil, moerr.NewInternalErrorNoCtx("sorted64: allocation failed")
	}
	filter := newCSorted64Filter(ptr, release)
	err = visit(func(v *vector.Vector) error {
		data, length, width, nitem, nulls, nullLen := vecFixedArgs(v)
		if !bool(C.mo_sorted64_add_fixed(ptr, C.size_t(rows), data, length, width, nitem, nulls, nullLen)) {
			return moerr.NewInternalErrorNoCtx("sorted64: chunk add failed")
		}
		return nil
	})
	if err != nil {
		filter.Free()
		return nil, err
	}
	C.mo_sorted64_finalize(ptr)
	return filter, nil
}

// Bytes a C-built roaring64 may allocate: per container (struct, array header, ART
// nodes, allocator overhead; measured at most 96) and per key (2 in an array
// container, doubled for array growth while building).
const (
	croaringContainerBytes = uint64(128)
	croaringKeyBytes       = uint64(4)
	croaringFixedBytes     = uint64(1 << 10)
	croaringContainerBits  = 16
)

// NewForC builds the exact membership of an integer key vector in C memory, for a
// consumer that tests it from C or C++ (usearch, cuVS). A cbitmap when its span
// bitmap is eligible, else whichever of a CRoaring bitmap and a C sorted64 array is
// estimated smaller. The estimate is reserved with admission before the build and
// released when the filter is freed.
func NewForC(v *vector.Vector, admission MemoryAdmission) (MembershipFilter, error) {
	rng, ok := integerValueRange(v)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("docfilter: C membership needs integer keys")
	}
	data, dataLen, elemsz, nitem, nullPtr, nullLen := vecFixedArgs(v)

	base := uint64(0)
	if CbitmapUseOffset {
		base = rng.min
	}
	if bitCap := cbitmapBitCapForCount(rng.count); bitCap != 0 && rng.count != 0 && rng.max-base < bitCap {
		span := rng.max - base + 1
		release, err := acquireMemory(admission, int64(3*8+((span+63)/64)*8))
		if err != nil {
			return nil, err
		}
		off := C.int(0)
		if CbitmapUseOffset {
			off = 1
		}
		var f unsafe.Pointer
		if status := C.mo_cbitmap_build_fixed(data, dataLen, elemsz, nitem, nullPtr, nullLen,
			C.uint64_t(bitCap), off, &f); status != C.MO_CBITMAP_OK {
			if release != nil {
				release()
			}
			return nil, moerr.NewInternalErrorNoCtxf("cbitmap: build failed with status %d", int(status))
		}
		return newCbitmapFilter(f, release), nil
	}

	roaringBytes, roaringOK := croaringBuildUpperBound(rng)
	sortedBytes, sortedOK := csorted64BuildUpperBound(uint64(nitem))
	if !sortedOK {
		return nil, moerr.NewInternalErrorNoCtx("docfilter: membership size overflow")
	}
	if roaringOK && roaringBytes < sortedBytes {
		release, err := acquireMemory(admission, roaringBytes)
		if err != nil {
			return nil, err
		}
		r := C.mo_croaring_create()
		if r == nil || (data != nil && !bool(C.mo_croaring_add_fixed(r, data, dataLen, elemsz, nitem, nullPtr, nullLen))) {
			if r != nil {
				C.mo_croaring_free(r)
			}
			if release != nil {
				release()
			}
			return nil, moerr.NewInternalErrorNoCtx("croaring: build failed")
		}
		C.mo_croaring_run_optimize(r)
		return newCRoaringFilter(r, release), nil
	}
	release, err := acquireMemory(admission, sortedBytes)
	if err != nil {
		return nil, err
	}
	p := C.mo_sorted64_build_fixed(data, dataLen, elemsz, nitem, nullPtr, nullLen)
	if p == nil {
		if release != nil {
			release()
		}
		return nil, moerr.NewInternalErrorNoCtx("sorted64: build failed")
	}
	return newCSorted64Filter(p, release), nil
}

// ExactKeyCount returns the number of keys of a *CbitmapFilter, *CRoaringFilter or
// *CSorted64Filter.
func ExactKeyCount(f MembershipFilter) (uint64, error) {
	m, err := CExactMembershipOf(f)
	if err != nil {
		return 0, err
	}
	if m.Handle == nil {
		return 0, moerr.NewInternalErrorNoCtx("docfilter: no membership")
	}
	cm := C.mo_membership_t{filter: m.Handle, kind: C.int(m.Kind)}
	n := uint64(C.mo_membership_count(&cm))
	if n == math.MaxUint64 {
		return 0, moerr.NewInternalErrorNoCtxf("docfilter: membership kind %d has no key count", m.Kind)
	}
	return n, nil
}

// CExactMembershipKeys returns the keys of a *CbitmapFilter, *CRoaringFilter or
// *CSorted64Filter in ascending order, read from C by the iteration that C consumers
// use (mo_membership_foreach_key). A nil, bloom or Go-owned filter is an error.
func CExactMembershipKeys(f MembershipFilter) ([]uint64, error) {
	m, err := CExactMembershipOf(f)
	if err != nil {
		return nil, err
	}
	if m.Handle == nil {
		return nil, moerr.NewInternalErrorNoCtx("docfilter: no membership")
	}
	n := C.mo_membership_keys(m.Handle, C.int(m.Kind), nil, 0)
	if n == C.size_t(math.MaxUint) {
		return nil, moerr.NewInternalErrorNoCtxf("docfilter: membership kind %d has no key iteration", m.Kind)
	}
	keys := make([]uint64, int(n))
	if n == 0 {
		return keys, nil
	}
	got := C.mo_membership_keys(m.Handle, C.int(m.Kind), (*C.uint64_t)(unsafe.Pointer(&keys[0])), n)
	if got != n {
		return nil, moerr.NewInternalErrorNoCtx("docfilter: membership changed while reading its keys")
	}
	return keys, nil
}

// croaringBuildUpperBound bounds the C memory of a roaring64 over rng: containers
// are the 2^16-value chunks between min and max, at most one per key.
func croaringBuildUpperBound(rng integerRange) (int64, bool) {
	containers := rng.count
	if rng.count != 0 {
		containers = min(containers, (rng.max>>croaringContainerBits)-(rng.min>>croaringContainerBits)+1)
	}
	if containers > (math.MaxInt64/2)/croaringContainerBytes || rng.count > (math.MaxInt64/2)/croaringKeyBytes {
		return 0, false
	}
	return int64(containers*croaringContainerBytes + rng.count*croaringKeyBytes + croaringFixedBytes), true
}

// csorted64BuildUpperBound is the C allocation of mo_sorted64_build_fixed over rows
// physical rows: the count word and one word per row.
func csorted64BuildUpperBound(rows uint64) (int64, bool) {
	if rows > uint64(math.MaxInt64/8)-1 {
		return 0, false
	}
	return int64((rows + 1) * 8), true
}

var _ CFilter = (*CSorted64Filter)(nil)

// CSorted64Filter is a sorted64 membership whose [count][sorted uint64 keys] payload
// is C memory (mo_sorted64_build_fixed), for C and C++ consumers. It is refcounted
// like CbitmapFilter; the payload and its admission are released by the last Free.
type CSorted64Filter struct {
	ptr           *C.uint64_t
	refcnt        refs.Count
	memoryRelease func()
}

func newCSorted64Filter(ptr *C.uint64_t, release func()) *CSorted64Filter {
	f := &CSorted64Filter{ptr: ptr, memoryRelease: release}
	f.refcnt.Store(1)
	return f
}

// Test reports whether the raw fixed bytes of a single key are present.
func (f *CSorted64Filter) Test(data []byte) bool {
	if f == nil || f.ptr == nil {
		return false
	}
	return bool(C.mo_sorted64_contains(unsafe.Pointer(f.ptr), C.uint64_t(rawIntToUint64(data))))
}

// TestVector tests every row of an integer key vector in one cgo call.
func (f *CSorted64Filter) TestVector(v *vector.Vector, cb func(bool, bool, int)) []uint8 {
	if f == nil || f.ptr == nil {
		return nil
	}
	length := v.Length()
	res := make([]uint8, length)
	if length == 0 {
		return res
	}
	data, dataLen, elemsz, nitem, nullPtr, nullLen := vecFixedArgs(v)
	if data != nil {
		C.mo_sorted64_test_fixed(unsafe.Pointer(f.ptr), data, dataLen, elemsz, nitem, nullPtr, nullLen, unsafe.Pointer(&res[0]))
	}
	finalizeVecResults(v, res, cb)
	return res
}

// Valid reports whether the filter is usable.
func (f *CSorted64Filter) Valid() bool { return f != nil && f.ptr != nil }

// Share implements MembershipFilter (refcounted; returns the same C payload).
func (f *CSorted64Filter) Share() MembershipFilter {
	f.refcnt.Add(1)
	return f
}

// Free drops one reference; the C payload is released when the last is freed.
func (f *CSorted64Filter) Free() {
	if f != nil && f.ptr != nil {
		if f.refcnt.TryRelease() {
			C.mo_sorted64_free(f.ptr)
			f.ptr = nil
			if f.memoryRelease != nil {
				f.memoryRelease()
				f.memoryRelease = nil
			}
		}
	}
}

// Exact is true: a sorted key set has no false positives.
func (f *CSorted64Filter) Exact() bool { return true }

// CHandle returns the C payload for the cgo search bridge.
func (f *CSorted64Filter) CHandle() unsafe.Pointer { return unsafe.Pointer(f.ptr) }

// CKind reports the sorted64 structure tag.
func (f *CSorted64Filter) CKind() byte { return TagSorted64 }

// taggedBytes returns the TagSorted64 payload of the set: the tag, then its C
// [count][sorted uint64 keys] words.
func (f *CSorted64Filter) taggedBytes() ([]byte, error) {
	if f == nil || f.ptr == nil {
		return nil, moerr.NewInternalErrorNoCtx("sorted64: invalid filter")
	}
	count := uint64(*f.ptr)
	if count > uint64(math.MaxInt64/8)-2 {
		return nil, moerr.NewInternalErrorNoCtx("sorted64: invalid count")
	}
	n := int((count + 1) * 8)
	data := make([]byte, 1+n)
	data[0] = TagSorted64
	copy(data[1:], unsafe.Slice((*byte)(unsafe.Pointer(f.ptr)), n))
	return data, nil
}

const pagedBitmapPageBytes = int64(1) << (C.MO_PBITMAP_PAGE_BITS - 3)

// croaringPageOverheadBytes is a CRoaring container's bytes besides its keys.
const croaringPageOverheadBytes = 96

// PagedBitmap collects integer keys in 2^16-bit pages, allocated when a key first
// falls in them, so the key range is not needed up front. Before each add it reserves,
// with admission, the most its pages may grow to, and after it keeps only what its pages
// use, until Free.
type PagedBitmap struct {
	ptr       unsafe.Pointer
	admission MemoryAdmission
	reserved  int64
}

// NewPagedBitmap returns an empty paged bitmap.
func NewPagedBitmap(admission MemoryAdmission) (*PagedBitmap, error) {
	ptr := C.mo_pbitmap_new()
	if ptr == nil {
		return nil, moerr.NewInternalErrorNoCtx("paged bitmap: allocation failed")
	}
	return &PagedBitmap{ptr: ptr, admission: admission}, nil
}

// Add adds the non-NULL keys of an integer vector. It reports sparse, keeping the
// keys added before, when the pages would exceed 8 bytes per key added.
func (p *PagedBitmap) Add(v *vector.Vector) (sparse bool, err error) {
	if !SupportsBitset(*v.GetType()) {
		return false, moerr.NewInvalidInputNoCtx("paged bitmap: needs integer keys")
	}
	data, length, width, nitem, nulls, nullLen := vecFixedArgs(v)
	// The sparse limit bounds the pages by 8 bytes per key added, at least
	// MO_PBITMAP_MIN_BYTES.
	bound := max(8*(int64(C.mo_pbitmap_added(p.ptr))+int64(nitem)), int64(C.MO_PBITMAP_MIN_BYTES))
	if err := p.reserve(bound - p.reserved); err != nil {
		return false, err
	}
	status := C.mo_pbitmap_add_fixed(p.ptr, data, length, width, nitem, nulls, nullLen)
	p.settle()
	switch status {
	case C.MO_CBITMAP_OK:
		return false, nil
	case C.MO_PBITMAP_SPARSE:
		return true, nil
	default:
		return false, moerr.NewInternalErrorNoCtxf("paged bitmap: add failed with status %d", int(status))
	}
}

func (p *PagedBitmap) reserve(bytes int64) error {
	if bytes <= 0 {
		return nil
	}
	if p.admission != nil {
		if _, ok := p.admission.Acquire(bytes); !ok {
			return &MemoryAdmissionError{Requested: bytes}
		}
	}
	p.reserved += bytes
	return nil
}

func (p *PagedBitmap) unreserve(bytes int64) {
	if bytes <= 0 {
		return
	}
	if p.admission != nil {
		refreshBeforeRelease(p.admission)
		p.admission.Release(bytes)
	}
	p.reserved -= bytes
}

// pageBytes is the memory of the pages.
func (p *PagedBitmap) pageBytes() int64 {
	return int64(C.mo_pbitmap_pages(p.ptr)) * pagedBitmapPageBytes
}

// settle releases the reservation the pages do not use.
func (p *PagedBitmap) settle() {
	p.unreserve(p.reserved - p.pageBytes())
}

// Count returns the number of keys.
func (p *PagedBitmap) Count() uint64 {
	return uint64(C.mo_pbitmap_count(p.ptr))
}

// Keys returns the keys in ascending order as a uint64 vector over C memory, reserved
// with admission, and the function that frees it.
func (p *PagedBitmap) Keys() (*vector.Vector, func(), error) {
	n := p.Count()
	if n == 0 {
		return vector.NewVec(types.T_uint64.ToType(), nil), func() {}, nil
	}
	release, err := acquireMemory(p.admission, int64(n)*8)
	if err != nil {
		return nil, nil, err
	}
	buf := (*C.uint64_t)(C.malloc(C.size_t(n) * 8))
	free := func() {
		C.free(unsafe.Pointer(buf))
		if release != nil {
			release()
		}
	}
	if buf == nil {
		free()
		return nil, nil, moerr.NewInternalErrorNoCtx("paged bitmap: key allocation failed")
	}
	if got := C.mo_pbitmap_keys(p.ptr, buf, C.size_t(n)); uint64(got) != n {
		free()
		return nil, nil, moerr.NewInternalErrorNoCtx("paged bitmap: key copy failed")
	}
	data := unsafe.Slice((*byte)(unsafe.Pointer(buf)), int(n)*8)
	return vector.NewVecWithData(types.T_uint64.ToType(), int(n), data, nil, nil), free, nil
}

// Build returns the exact membership of the keys and their number: a cbitmap when its
// span bitmap is no larger than a sorted64 array; else the pages themselves when they
// are no larger than a CRoaring bitmap or a sorted64 array; else the smaller of those,
// filled from the pages in ascending order. A bitmap without keys returns a nil filter.
func (p *PagedBitmap) Build(ctx context.Context, admission MemoryAdmission) (MembershipFilter, uint64, error) {
	var lo, hi C.uint64_t
	if !C.mo_pbitmap_range(p.ptr, &lo, &hi) {
		return nil, 0, nil
	}
	count := p.Count()
	base := uint64(0)
	if CbitmapUseOffset {
		base = uint64(lo) &^ 63
	}
	if bitCap := cbitmapBitCapForCount(count); bitCap != 0 && uint64(hi)-base < bitCap {
		span := uint64(hi) - base + 1
		release, err := acquireMemory(admission, int64(3*8+((span+63)/64)*8))
		if err != nil {
			return nil, 0, err
		}
		ptr := C.mo_cbitmap_create_keys(C.uint64_t(base), C.uint64_t(span))
		if ptr == nil {
			if release != nil {
				release()
			}
			return nil, 0, moerr.NewInternalErrorNoCtx("cbitmap: allocation failed")
		}
		filter := newCbitmapFilter(ptr, release)
		if status := C.mo_pbitmap_or_into(p.ptr, ptr); status != C.MO_CBITMAP_OK {
			filter.Free()
			return nil, 0, moerr.NewInternalErrorNoCtxf("paged bitmap: or failed with status %d", int(status))
		}
		return filter, count, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	rng := integerRange{min: uint64(lo), max: uint64(hi), count: count}
	roaringBytes, roaringOK := croaringBuildUpperBound(rng)
	sortedBytes, sortedOK := csorted64BuildUpperBound(count)
	if !sortedOK {
		return nil, 0, moerr.NewInvalidInputNoCtx("docfilter: membership size overflow")
	}
	// A CRoaring bitmap holds about 2 bytes per key (array containers) or a page-sized
	// bitmap container per dense page; keep the pages when they are no larger.
	roaringActual := min(int64(count)*2, p.pageBytes()) + int64(C.mo_pbitmap_pages(p.ptr))*croaringPageOverheadBytes
	if pages := p.pageBytes(); pages <= sortedBytes && pages <= roaringActual {
		return p.membership(), count, nil
	}
	if roaringOK && roaringBytes < sortedBytes {
		release, err := acquireMemory(admission, roaringBytes)
		if err != nil {
			return nil, 0, err
		}
		ptr := C.mo_croaring_create()
		if ptr == nil {
			if release != nil {
				release()
			}
			return nil, 0, moerr.NewInternalErrorNoCtx("croaring: allocation failed")
		}
		filter := newCRoaringFilter(ptr, release)
		if !C.mo_pbitmap_emit(p.ptr, ptr, nil, 0) {
			filter.Free()
			return nil, 0, moerr.NewInternalErrorNoCtx("paged bitmap: croaring add failed")
		}
		C.mo_croaring_run_optimize(ptr)
		return filter, count, nil
	}
	release, err := acquireMemory(admission, sortedBytes)
	if err != nil {
		return nil, 0, err
	}
	ptr := C.mo_sorted64_create(C.size_t(count))
	if ptr == nil {
		if release != nil {
			release()
		}
		return nil, 0, moerr.NewInternalErrorNoCtx("sorted64: allocation failed")
	}
	filter := newCSorted64Filter(ptr, release)
	if !C.mo_pbitmap_emit(p.ptr, nil, ptr, C.size_t(count)) {
		filter.Free()
		return nil, 0, moerr.NewInternalErrorNoCtx("paged bitmap: sorted64 add failed")
	}
	C.mo_sorted64_finalize(ptr)
	return filter, count, nil
}

// Merge ORs the pages of other into p, reserving them before it allocates the pages p
// lacks, and frees other.
func (p *PagedBitmap) Merge(other *PagedBitmap) error {
	defer other.Free()
	if err := p.reserve(other.pageBytes()); err != nil {
		return err
	}
	status := C.mo_pbitmap_merge(p.ptr, other.ptr)
	p.settle()
	if status != C.MO_CBITMAP_OK {
		return moerr.NewInternalErrorNoCtxf("paged bitmap: merge failed with status %d", int(status))
	}
	return nil
}

// membership hands the pages, and their reservation, to an exact membership; p is
// then empty.
func (p *PagedBitmap) membership() *CPagedBitmapFilter {
	admission, reserved := p.admission, p.reserved
	f := newCPagedBitmapFilter(p.ptr, func() {
		if admission != nil && reserved > 0 {
			refreshBeforeRelease(admission)
			admission.Release(reserved)
		}
	})
	p.ptr, p.reserved = nil, 0
	return f
}

// Free releases the pages and their reservation.
func (p *PagedBitmap) Free() {
	if p == nil || p.ptr == nil {
		return
	}
	C.mo_pbitmap_free(p.ptr)
	p.ptr = nil
	p.unreserve(p.reserved)
}

// TagPagedBitmap marks a paged bitmap payload; it matches MO_MEMBERSHIP_PBITMAP.
const TagPagedBitmap byte = 5

// CPagedBitmapFilter is a paged bitmap used as an exact membership in C memory, for
// a key span too wide for a cbitmap. It is refcounted like CbitmapFilter; the pages and
// their admission are released by the last Free.
type CPagedBitmapFilter struct {
	ptr           unsafe.Pointer
	refcnt        refs.Count
	memoryRelease func()
}

func newCPagedBitmapFilter(ptr unsafe.Pointer, release func()) *CPagedBitmapFilter {
	f := &CPagedBitmapFilter{ptr: ptr, memoryRelease: release}
	f.refcnt.Store(1)
	return f
}

// Test reports whether the raw fixed bytes of a single key are present.
func (f *CPagedBitmapFilter) Test(data []byte) bool {
	if f == nil || f.ptr == nil {
		return false
	}
	return bool(C.mo_pbitmap_contains(f.ptr, C.uint64_t(rawIntToUint64(data))))
}

// TestVector tests every row of an integer key vector in one cgo call.
func (f *CPagedBitmapFilter) TestVector(v *vector.Vector, cb func(bool, bool, int)) []uint8 {
	if f == nil || f.ptr == nil {
		return nil
	}
	length := v.Length()
	res := make([]uint8, length)
	if length == 0 {
		return res
	}
	data, dataLen, elemsz, nitem, nullPtr, nullLen := vecFixedArgs(v)
	if data != nil {
		C.mo_pbitmap_test_fixed(f.ptr, data, dataLen, elemsz, nitem, nullPtr, nullLen, unsafe.Pointer(&res[0]))
	}
	finalizeVecResults(v, res, cb)
	return res
}

// Valid reports whether the filter is usable.
func (f *CPagedBitmapFilter) Valid() bool { return f != nil && f.ptr != nil }

// Share returns f with one more reference.
func (f *CPagedBitmapFilter) Share() MembershipFilter {
	f.refcnt.Add(1)
	return f
}

// Free drops one reference; the pages are released when the last is freed.
func (f *CPagedBitmapFilter) Free() {
	if f != nil && f.ptr != nil && f.refcnt.TryRelease() {
		C.mo_pbitmap_free(f.ptr)
		f.ptr = nil
		if f.memoryRelease != nil {
			f.memoryRelease()
			f.memoryRelease = nil
		}
	}
}

// Exact is true: a paged bitmap has no false positives.
func (f *CPagedBitmapFilter) Exact() bool { return true }

// CHandle returns the paged bitmap handle for the cgo search bridge.
func (f *CPagedBitmapFilter) CHandle() unsafe.Pointer { return f.ptr }

// CKind reports the paged bitmap tag.
func (f *CPagedBitmapFilter) CKind() byte { return TagPagedBitmap }

// taggedBytes returns the tag, then the serialized pages.
func (f *CPagedBitmapFilter) taggedBytes() ([]byte, error) {
	if f == nil || f.ptr == nil {
		return nil, moerr.NewInternalErrorNoCtx("paged bitmap: invalid filter")
	}
	var n C.size_t
	buf := C.mo_pbitmap_serialize(f.ptr, &n)
	if buf == nil {
		return nil, moerr.NewInternalErrorNoCtx("paged bitmap: serialize failed")
	}
	defer C.free(unsafe.Pointer(buf))
	data := make([]byte, 1+int(n))
	data[0] = TagPagedBitmap
	copy(data[1:], unsafe.Slice((*byte)(unsafe.Pointer(buf)), int(n)))
	return data, nil
}

// NewCPagedBitmapFilter rebuilds a paged bitmap from its serialized pages.
func NewCPagedBitmapFilter(payload []byte) (*CPagedBitmapFilter, error) {
	if len(payload) == 0 {
		return nil, moerr.NewInvalidInputNoCtx("paged bitmap: empty payload")
	}
	var ptr unsafe.Pointer
	if status := C.mo_pbitmap_deserialize(unsafe.Pointer(&payload[0]), C.size_t(len(payload)), &ptr); status != C.MO_CBITMAP_OK {
		return nil, moerr.NewInvalidInputNoCtxf("paged bitmap: invalid payload (status %d)", int(status))
	}
	return newCPagedBitmapFilter(ptr, nil), nil
}

// pagedBitmapLoadBytes is the C memory a payload rebuilds: its pages and the page table.
func pagedBitmapLoadBytes(payload []byte) (int64, bool) {
	if uint64(len(payload)) > uint64(math.MaxInt64/2) {
		return 0, false
	}
	return int64(len(payload)) * 2, true
}

var _ CFilter = (*CPagedBitmapFilter)(nil)
