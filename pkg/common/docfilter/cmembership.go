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

/*
// The paged bitmap is C (cgo/pbitmap.c), linked from libmo with its dependencies.
#cgo LDFLAGS: -L${SRCDIR}/../../../cgo -Wl,-rpath,${SRCDIR}/../../../cgo -lmo -lm
#cgo LDFLAGS: -L${SRCDIR}/../../../thirdparties/install/lib -Wl,-rpath,${SRCDIR}/../../../thirdparties/install/lib -lusearch_c
#include <stdlib.h>
#include "../../../cgo/pbitmap.h"
static void *mo_pbitmap_new(void) {
  void *out = NULL;
  if (mo_pbitmap_create(&out, 0, 0) != MO_PBITMAP_OK) return NULL;
  return out;
}
*/
import "C"

import (
	"context"
	"math"
	"math/bits"
	"slices"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// NewForCKeys builds one exact native membership from the complete payload,
// for a consumer that tests it from C or C++ (usearch, cuVS). Global
// cardinality/range choose the representation once; no whole-build Vector is
// needed. The caller owns a payload reference until return.
func NewForCKeys(ctx context.Context, keys *keycodec.KeyPayload, admission MemoryAdmission) (MembershipFilter, error) {
	if keys == nil {
		return nil, moerr.NewInvalidInputNoCtx("docfilter: missing runtime keys")
	}
	if keys.ChunkCount() == 1 {
		var filter MembershipFilter
		err := keys.Visit(ctx, func(v *vector.Vector) (err error) { filter, err = NewForC(v, admission); return err })
		return filter, err
	}
	var rng integerRange
	err := keys.Visit(ctx, func(v *vector.Vector) error {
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
	return buildNativeMembership(rng, keys.Rows(), func(fn func(*vector.Vector)) error {
		return keys.Visit(ctx, func(v *vector.Vector) error { fn(v); return nil })
	}, admission)
}

// NewForC builds the exact membership of an integer key vector in native
// memory, for a consumer that tests it from C or C++ (usearch, cuVS): a
// cbitmap when its span bitmap is eligible, else a sorted64 array. The size is
// reserved with admission before the build and released when the filter is
// freed.
func NewForC(v *vector.Vector, admission MemoryAdmission) (MembershipFilter, error) {
	rng, ok := integerValueRange(v)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("docfilter: C membership needs integer keys")
	}
	return buildNativeMembership(rng, rng.count, func(fn func(*vector.Vector)) error {
		fn(v)
		return nil
	}, admission)
}

// buildNativeMembership builds the cbitmap or sorted64 of the keys visit
// yields, which span rng and number at most rows.
func buildNativeMembership(rng integerRange, rows uint64, visit func(func(*vector.Vector)) error, admission MemoryAdmission) (MembershipFilter, error) {
	if base, nbits, ok := cbitmapSpan(rng, cbitmapBitCapForCount(rng.count), CbitmapUseOffset); ok && rng.count != 0 {
		size, ok := cbitmapPayloadBytes(nbits)
		if !ok {
			return nil, moerr.NewInternalErrorNoCtx("docfilter: membership size overflow")
		}
		release, err := acquireMemory(admission, int64(size))
		if err != nil {
			return nil, err
		}
		f, err := newCbitmapFilter(base, nbits, release)
		if err != nil {
			if release != nil {
				release()
			}
			return nil, err
		}
		if err = visit(func(v *vector.Vector) { eachIntegerKey(v, f.set) }); err != nil {
			f.Free()
			return nil, err
		}
		return f, nil
	}
	sortedBytes, ok := csorted64BuildUpperBound(rows)
	if !ok {
		return nil, moerr.NewInvalidInputNoCtx("docfilter: membership size overflow")
	}
	release, err := acquireMemory(admission, sortedBytes)
	if err != nil {
		return nil, err
	}
	f, err := newNativeSorted64Filter(rows, release)
	if err != nil {
		if release != nil {
			release()
		}
		return nil, err
	}
	words := nativeWords(f.data)
	n := 0
	err = visit(func(v *vector.Vector) {
		eachIntegerKey(v, func(k uint64) {
			if uint64(n) < rows {
				words[1+n] = k
				n++
			}
		})
	})
	if err != nil {
		f.Free()
		return nil, err
	}
	f.finish(n)
	return f, nil
}

// csorted64BuildUpperBound is the native allocation of a sorted64 membership
// over rows physical rows: the count word and one word per row.
func csorted64BuildUpperBound(rows uint64) (int64, bool) {
	if rows > uint64(math.MaxInt64/8)-1 {
		return 0, false
	}
	return int64((rows + 1) * 8), true
}

// VectorVisitor calls fn on each key vector of a key set, stopping at its first error.
type VectorVisitor func(fn func(*vector.Vector) error) error

// NewForCVectors builds the exact native set of the integer keys of vecs, which may
// repeat keys and hold NULLs. distinct, when non-zero, is the number of distinct
// non-NULL keys; it chooses the representation as for that many unique keys.
func NewForCVectors(ctx context.Context, vecs []*vector.Vector, distinct uint64, admission MemoryAdmission) (MembershipFilter, error) {
	var rng integerRange
	rows := uint64(0)
	for _, v := range vecs {
		r, ok := integerValueRange(v)
		if !ok {
			return nil, moerr.NewInvalidInputNoCtx("docfilter: C membership needs integer keys")
		}
		if r.count == 0 {
			continue
		}
		rows += r.count
		if rng.count == 0 {
			rng = r
			continue
		}
		rng.count += r.count
		rng.min = min(rng.min, r.min)
		rng.max = max(rng.max, r.max)
	}
	if distinct != 0 && rng.count != 0 {
		rng.count = min(rng.count, distinct)
	}
	return buildNativeMembership(rng, rows, func(fn func(*vector.Vector)) error {
		for _, v := range vecs {
			if err := ctx.Err(); err != nil {
				return err
			}
			fn(v)
		}
		return nil
	}, admission)
}

// ExactKeyCount returns the number of keys of a *CbitmapFilter, *Sorted64Filter or
// *CPagedBitmapFilter.
func ExactKeyCount(f MembershipFilter) (uint64, error) {
	switch t := f.(type) {
	case *CbitmapFilter:
		if !t.Valid() {
			return 0, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		n := uint64(0)
		for _, w := range t.words {
			n += uint64(bits.OnesCount64(w))
		}
		return n, nil
	case *Sorted64Filter:
		if !t.Valid() {
			return 0, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		return uint64(t.cardinality()), nil
	case *CPagedBitmapFilter:
		if !t.Valid() {
			return 0, moerr.NewInternalErrorNoCtx("docfilter: invalid membership filter")
		}
		return t.count(), nil
	default:
		return 0, moerr.NewInternalErrorNoCtxf("docfilter: membership %T has no key count", f)
	}
}

// vecFixedArgs returns the C arguments for the physical elements of v: 1 for a non-null
// constant, 0 for a const-null or an empty constant, v.Length() otherwise, with the null
// words covering every row.
func vecFixedArgs(v *vector.Vector) (data unsafe.Pointer, dataLen C.size_t, elemsz C.size_t, nitem C.size_t, nullPtr unsafe.Pointer, nullLen C.size_t) {
	fixed := v.GetData()
	elemsz = C.size_t(v.GetType().TypeSize())
	isConst := v.IsConst()
	if isConst {
		if v.IsConstNull() || v.Length() == 0 {
			nitem = 0
		} else {
			nitem = 1
		}
	} else {
		nitem = C.size_t(v.Length())
	}
	if len(fixed) > 0 && nitem > 0 {
		data = unsafe.Pointer(&fixed[0])
		dataLen = C.size_t(len(fixed))
	}
	if words := v.GetNulls().GetBitmap().WordsCovering(int(nitem)); words != nil && !isConst {
		nullPtr = unsafe.Pointer(&words[0])
		nullLen = C.size_t((uint64(nitem) + 7) / 8)
	}
	return
}

const pagedBitmapPageBytes = int64(1) << (C.MO_PBITMAP_PAGE_BITS - 3)

// PagedBitmap collects integer keys without knowing their range (cgo/pbitmap.h): a page
// of 2^MO_PBITMAP_PAGE_BITS keys holds 16-bit offsets, or a bitmap from
// 1/MO_PBITMAP_SPARSE_RATIO of their keys, and pages with few keys keep them as 8-byte keys. Each call that allocates
// reserves, with admission, a budget beyond the memory held, and keeps only what it
// holds after, until Free.
type PagedBitmap struct {
	ptr       unsafe.Pointer
	admission MemoryAdmission
	reserved  int64
	finished  bool // finished, or finalized, since the last Add
}

// NewPagedBitmap returns an empty paged bitmap.
func NewPagedBitmap(admission MemoryAdmission) (*PagedBitmap, error) {
	ptr := C.mo_pbitmap_new()
	if ptr == nil {
		return nil, moerr.NewInternalErrorNoCtx("paged bitmap: allocation failed")
	}
	return &PagedBitmap{ptr: ptr, admission: admission}, nil
}

type vectorIntoTester interface {
	testVectorInto(v *vector.Vector, res []uint8, cb func(bool, bool, int)) []uint8
}

// TestVectorInto returns f.TestVector(v, nil); an exact C membership writes it into
// buf when buf holds the rows.
func TestVectorInto(f MembershipFilter, v *vector.Vector, buf []uint8) []uint8 {
	t, ok := f.(vectorIntoTester)
	if !ok || !f.Valid() {
		return f.TestVector(v, nil)
	}
	n := v.Length()
	if cap(buf) < n {
		buf = make([]uint8, n)
	}
	return t.testVectorInto(v, buf[:n], nil)
}

// pagedBitmapStepBytes is the budget beyond the memory held of a call's first try.
const pagedBitmapStepBytes = int64(64 << 10)

// withBudget runs call with a budget beyond the memory held, reserved with admission,
// until it no longer stops for memory.
func (p *PagedBitmap) withBudget(call func(budget C.uint64_t) C.int) error {
	return p.withBudgetStep(pagedBitmapStepBytes, call)
}

// withBudgetStep is withBudget with a first step of step bytes beyond the memory held;
// each stop reserves at least what it asked for and doubles the step, so a call that
// keeps allocating repeats a bounded number of times.
func (p *PagedBitmap) withBudgetStep(step int64, call func(budget C.uint64_t) C.int) error {
	need := int64(0)
	for {
		budget := max(p.bytes()+step, need)
		if err := p.reserve(budget - p.reserved); err != nil {
			p.settle()
			return err
		}
		status := call(C.uint64_t(budget))
		p.settle()
		switch status {
		case C.MO_PBITMAP_OK:
			return nil
		case C.MO_PBITMAP_BUDGET:
			need = int64(C.mo_pbitmap_need(p.ptr))
			step *= 2
		default:
			return moerr.NewInternalErrorNoCtxf("paged bitmap: failed with status %d", int(status))
		}
	}
}

// Add adds the non-NULL keys of an integer vector.
func (p *PagedBitmap) Add(v *vector.Vector) error {
	if !SupportsBitset(*v.GetType()) {
		return moerr.NewInvalidInputNoCtx("paged bitmap: needs integer keys")
	}
	data, length, width, nitem, nulls, nullLen := vecFixedArgs(v)
	next := C.size_t(0)
	p.finished = false
	return p.withBudget(func(budget C.uint64_t) C.int {
		status := C.mo_pbitmap_add_fixed_from(p.ptr, data, length, width, nitem, nulls, nullLen, next, budget)
		next = C.mo_pbitmap_next(p.ptr)
		return status
	})
}

// Finish readies the keys for a merge; adding after it is allowed.
func (p *PagedBitmap) Finish() error {
	return p.finish()
}

// finish readies the bitmap for a merge, in its collector's own pipeline.
func (p *PagedBitmap) finish() error {
	if p.finished {
		return nil
	}
	err := p.withBudget(func(budget C.uint64_t) C.int {
		return C.mo_pbitmap_finish(p.ptr, budget)
	})
	p.finished = err == nil
	return err
}

// finalize makes the bitmap readable: it sorts the keys that have no page of their own.
func (p *PagedBitmap) finalize() error {
	err := p.withBudget(func(budget C.uint64_t) C.int {
		return C.mo_pbitmap_finalize(p.ptr, budget)
	})
	p.finished = p.finished || err == nil
	return err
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

// bytes is the C memory held.
func (p *PagedBitmap) bytes() int64 {
	return int64(C.mo_pbitmap_bytes(p.ptr))
}

// settle releases the reservation the pages do not use.
func (p *PagedBitmap) settle() {
	p.unreserve(p.reserved - p.bytes())
}

// Count returns the number of keys.
func (p *PagedBitmap) count() uint64 {
	return uint64(C.mo_pbitmap_count(p.ptr))
}

// Build returns the exact membership of the keys and their number: a cbitmap when its
// span bitmap is no larger than a sorted64 array, else the paged bitmap itself. A
// bitmap without keys returns a nil filter.
func (p *PagedBitmap) Build(ctx context.Context, admission MemoryAdmission) (MembershipFilter, uint64, error) {
	var lo, hi C.uint64_t
	if !C.mo_pbitmap_range(p.ptr, &lo, &hi) {
		return nil, 0, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if err := p.finalize(); err != nil {
		return nil, 0, err
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	count := p.count()
	base := uint64(0)
	if CbitmapUseOffset {
		base = uint64(lo) &^ 63
	}
	if bitCap := cbitmapBitCapForCount(count); bitCap != 0 && uint64(hi)-base < bitCap {
		span := uint64(hi) - base + 1
		size, ok := cbitmapPayloadBytes(span)
		if !ok {
			return nil, 0, moerr.NewInternalErrorNoCtx("cbitmap: range too large")
		}
		release, err := acquireMemory(admission, int64(size))
		if err != nil {
			return nil, 0, err
		}
		filter, err := newCbitmapFilter(base, span, release)
		if err != nil {
			if release != nil {
				release()
			}
			return nil, 0, err
		}
		if status := C.mo_pbitmap_or_words(p.ptr, C.uint64_t(base), C.uint64_t(span),
			(*C.uint64_t)(unsafe.Pointer(&filter.words[0]))); status != C.MO_PBITMAP_OK {
			filter.Free()
			return nil, 0, moerr.NewInternalErrorNoCtxf("paged bitmap: or failed with status %d", int(status))
		}
		return filter, count, nil
	}
	return p.membership(), count, nil
}

// Merge adds the keys of others to p in one pass, reserving what p allocates, and
// frees others. Each of others is finished first, as its collector does in its own
// pipeline.
func (p *PagedBitmap) Merge(others ...*PagedBitmap) error {
	defer func() {
		for _, o := range others {
			o.Free()
		}
	}()
	if len(others) == 0 {
		return nil
	}
	others = slices.DeleteFunc(others, func(o *PagedBitmap) bool { return o == nil || o.ptr == nil })
	if len(others) == 0 {
		return nil
	}
	for _, o := range append(others, p) {
		if err := o.finish(); err != nil {
			return err
		}
	}
	srcs := (*[1 << 30]unsafe.Pointer)(C.malloc(C.size_t(len(others)) * C.size_t(unsafe.Sizeof(unsafe.Pointer(nil)))))[:len(others):len(others)]
	defer C.free(unsafe.Pointer(&srcs[0]))
	// A merge adds at most what the others hold.
	step := pagedBitmapStepBytes
	for i, o := range others {
		srcs[i] = o.ptr
		step += o.bytes()
	}
	return p.withBudgetStep(step, func(budget C.uint64_t) C.int {
		return C.mo_pbitmap_merge_all(p.ptr, &srcs[0], C.size_t(len(srcs)), budget)
	})
}

// membership hands the finalized bitmap, and its reservation, to an exact membership;
// p is then empty.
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

// Free releases the bitmap and its reservation.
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
	return f.testVectorInto(v, make([]uint8, v.Length()), cb)
}

func (f *CPagedBitmapFilter) testVectorInto(v *vector.Vector, res []uint8, cb func(bool, bool, int)) []uint8 {
	if len(res) == 0 {
		return res
	}
	data, dataLen, elemsz, nitem, nullPtr, nullLen := vecFixedArgs(v)
	if data == nil {
		clear(res)
	} else {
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

// CBytes returns a view whose data pointer is the paged bitmap handle, for the C search
// bridge; C reads the set through cgo/pbitmap.h, not as a flat buffer.
func (f *CPagedBitmapFilter) CBytes() []byte {
	if f == nil || f.ptr == nil {
		return nil
	}
	return unsafe.Slice((*byte)(f.ptr), 1)
}

// CKind reports the paged bitmap tag.
func (f *CPagedBitmapFilter) CKind() byte { return TagPagedBitmap }

// taggedBytes returns the tag, then the serialized pages, written straight into the Go
// buffer so serializing allocates no C memory.
// taggedSize returns the length of taggedBytes.
func (f *CPagedBitmapFilter) taggedSize() (int64, error) {
	if f == nil || f.ptr == nil {
		return 0, moerr.NewInternalErrorNoCtx("paged bitmap: invalid filter")
	}
	return int64(C.mo_pbitmap_serialized_size(f.ptr)) + 1, nil
}

func (f *CPagedBitmapFilter) taggedBytes() ([]byte, error) {
	if f == nil || f.ptr == nil {
		return nil, moerr.NewInternalErrorNoCtx("paged bitmap: invalid filter")
	}
	n := C.mo_pbitmap_serialized_size(f.ptr)
	data := make([]byte, 1+int(n))
	data[0] = TagPagedBitmap
	if !bool(C.mo_pbitmap_serialize_into(f.ptr, (*C.uint8_t)(unsafe.Pointer(&data[1])), n)) {
		return nil, moerr.NewInternalErrorNoCtx("paged bitmap: serialize failed")
	}
	return data, nil
}

// NewCPagedBitmapFilter loads a paged bitmap from its bytes: one copy in C memory, which
// its reads use where it lies.
func NewCPagedBitmapFilter(payload []byte) (*CPagedBitmapFilter, error) {
	if len(payload) == 0 {
		return nil, moerr.NewInvalidInputNoCtx("paged bitmap: empty payload")
	}
	var ptr unsafe.Pointer
	if status := C.mo_pbitmap_load(unsafe.Pointer(&payload[0]), C.size_t(len(payload)), &ptr); status != C.MO_PBITMAP_OK {
		return nil, moerr.NewInvalidInputNoCtxf("paged bitmap: invalid payload (status %d)", int(status))
	}
	return newCPagedBitmapFilter(ptr, nil), nil
}

// pagedBitmapLoadBytes is the retained payload, its copy in C memory and the set's
// header.
func pagedBitmapLoadBytes(payload []byte) (int64, bool) {
	if uint64(len(payload)) > uint64(math.MaxInt64/2)-pagedBitmapHeaderBytes {
		return 0, false
	}
	return int64(len(payload))*2 + pagedBitmapHeaderBytes, true
}

// pagedBitmapHeaderBytes bounds the C header of a loaded set.
const pagedBitmapHeaderBytes = 1 << 10

var _ CFilter = (*CPagedBitmapFilter)(nil)

// count returns the number of keys.
func (f *CPagedBitmapFilter) count() uint64 {
	return uint64(C.mo_pbitmap_count(f.ptr))
}
