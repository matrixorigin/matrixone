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

/*
#include <stdlib.h>
#include "../../../cgo/croaring.h"
*/
import "C"

import (
	"runtime"
	"unsafe"

	_ "github.com/matrixorigin/matrixone/cgo"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// TagCRoaring marks a legacy payload serialized by the CRoaring (C, roaring64)
// filter. New producers use TagCbitmap or TagSorted64 for integer PKs, but the
// reader keeps this portable format for rolling-upgrade compatibility.
const TagCRoaring byte = 2

// CRoaringFilter wraps a C roaring64_bitmap_t (via cgo/croaring) and
// implements engine.MembershipFilter. It uses CBloomFilter-style refcounting so the
// same C bitmap can be shared across parallel readers and freed exactly once.
type CRoaringFilter struct {
	ptr           unsafe.Pointer
	refcnt        refs.Count
	memoryRelease func()
}

func newCRoaringFilter(ptr unsafe.Pointer, release func()) *CRoaringFilter {
	f := &CRoaringFilter{ptr: ptr, memoryRelease: release}
	f.refcnt.Store(1)
	return f
}

// vecFixedArgs extracts the (data ptr, byte len, elemsz, nitem, nullmap ptr,
// nullmap len) that the C *_fixed entry points expect, mirroring
// cbloomfilter's fixed-vector path.
// vecFixedArgs returns the C args for the PHYSICAL elements of v. A CONSTANT vector stores a
// single physical value (or none, for const-null) but reports a logical Length() equal to the
// row count; feeding the logical length over the 1-element (or empty) buffer causes
// out-of-range reads (#25621). nitem is therefore the physical element count: 1 for a non-null
// constant, 0 for a const-null, v.Length() otherwise. Callers broadcast the single result to
// all logical rows.
func vecFixedArgs(v *vector.Vector) (data unsafe.Pointer, dataLen C.size_t, elemsz C.size_t, nitem C.size_t, nullPtr unsafe.Pointer, nullLen C.size_t) {
	fixed := v.GetData()
	elemsz = C.size_t(v.GetType().TypeSize())
	isConst := v.IsConst()
	if isConst {
		// A zero-logical-length constant retains its physical value (SetLength(0) on a
		// reused/shrunk vector) but has no rows: treat it as empty so build/test stay
		// no-ops instead of inserting/probing the retained value.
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
	// A non-null constant has no per-row nulls; a const-null produces no physical element.
	// Only report the nullmap bytes actually needed for the logical nitem — the
	// underlying bitmap may be larger (vector.SetLength preserves bits beyond the
	// logical length), but C callers iterate [0, nitem) and should never read past
	// the logical range.
	// The bitmap ends at its highest null, so it can be shorter than nitem
	// bits; C tests the bit of every row, so pass words covering every row.
	if words := v.GetNulls().GetBitmap().WordsCovering(int(nitem)); words != nil && !isConst {
		nullPtr = unsafe.Pointer(&words[0])
		nullLen = C.size_t((uint64(nitem) + 7) / 8)
	}
	return
}

// finalizeVecResults expands a TestVector result to all logical rows and invokes cb per row.
// For a CONSTANT vector only res[0] was filled by C (one physical element), so it is broadcast
// to every row (const-null stays all-zero, every row NULL). For a regular vector res is already
// per-row (#25621).
//
// A zero-length vector is safe to return immediately: both callers (CbitmapFilter.TestVector,
// CRoaringFilter.TestVector) already return early for length==0, but this guard makes the
// function self-sufficient so a future caller that skips that check cannot panic on res[0]
// for a zero-length non-null constant.
func finalizeVecResults(v *vector.Vector, res []uint8, cb func(bool, bool, int)) {
	length := v.Length()
	if length == 0 {
		return
	}
	if v.IsConst() {
		r := uint8(0)
		if !v.IsConstNull() {
			r = res[0]
		}
		for i := 0; i < length; i++ {
			res[i] = r
		}
		if cb != nil {
			isNull := v.IsConstNull()
			for i := 0; i < length; i++ {
				cb(res[i] != 0, isNull, i)
			}
		}
		return
	}
	if cb != nil {
		nulls := v.GetNulls()
		for i := 0; i < length; i++ {
			cb(res[i] != 0, nulls.Contains(uint64(i)), i)
		}
	}
}

// BuildCRoaringBytes builds a roaring64 bitset from an integer doc_id vector
// (read directly in C) and returns its portable serialization (no tag prefix).
func BuildCRoaringBytes(v *vector.Vector) ([]byte, error) {
	return buildCRoaringBytes(v, false)
}

// buildCRoaringBytes builds a roaring64 bitset; when runOpt is true it adds a
// run_optimize pass that converts consecutive runs to run-length containers —
// far smaller for clustered/contiguous id sets (e.g. a BETWEEN range or
// sequential PKs), at the cost of an extra pass over the containers.
func buildCRoaringBytes(v *vector.Vector, runOpt bool) ([]byte, error) {
	r := C.mo_croaring_create()
	if r == nil {
		return nil, moerr.NewInternalErrorNoCtx("croaring: create failed")
	}
	defer C.mo_croaring_free(r)

	data, dataLen, elemsz, nitem, nullPtr, nullLen := vecFixedArgs(v)
	if data != nil {
		if !bool(C.mo_croaring_add_fixed(r, data, dataLen, elemsz, nitem, nullPtr, nullLen)) {
			return nil, moerr.NewInternalErrorNoCtx("croaring: add failed")
		}
	}
	if runOpt {
		C.mo_croaring_run_optimize(r)
	}

	clen := C.mo_croaring_serialized_size(r)
	if clen == 0 || uint64(clen) > uint64(^uint(0)>>1) {
		return nil, moerr.NewInternalErrorNoCtx("croaring: serialize failed")
	}
	serialized := make([]byte, int(clen))
	if !bool(C.mo_croaring_serialize_into(
		r, (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(serialized))), clen)) {
		return nil, moerr.NewInternalErrorNoCtx("croaring: serialize failed")
	}
	runtime.KeepAlive(serialized)
	return serialized, nil
}

// NewCRoaringFilter deserializes a portable roaring64 payload (no tag prefix).
func NewCRoaringFilter(data []byte) (*CRoaringFilter, error) {
	if len(data) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("croaring: empty payload")
	}
	ptr := C.mo_croaring_deserialize((*C.uint8_t)(unsafe.Pointer(&data[0])), C.size_t(len(data)))
	if ptr == nil {
		return nil, moerr.NewInternalErrorNoCtx("croaring: deserialize failed")
	}
	return newCRoaringFilter(ptr, nil), nil
}

// Test reports whether the raw fixed bytes of a single doc_id are present.
func (f *CRoaringFilter) Test(data []byte) bool {
	if f == nil || f.ptr == nil {
		return false
	}
	return bool(C.mo_croaring_contains(f.ptr, C.uint64_t(rawIntToUint64(data))))
}

// TestVector tests every row of an integer doc_id vector in one cgo call.
func (f *CRoaringFilter) TestVector(v *vector.Vector, cb func(bool, bool, int)) []uint8 {
	if f == nil || f.ptr == nil {
		return nil
	}
	return f.testVectorInto(v, make([]uint8, v.Length()), cb)
}

func (f *CRoaringFilter) testVectorInto(v *vector.Vector, res []uint8, cb func(bool, bool, int)) []uint8 {
	if len(res) == 0 {
		return res
	}
	data, dataLen, elemsz, nitem, nullPtr, nullLen := vecFixedArgs(v)
	if data == nil {
		clear(res)
	} else {
		C.mo_croaring_test_fixed(f.ptr, data, dataLen, elemsz, nitem, nullPtr, nullLen, unsafe.Pointer(&res[0]))
	}
	finalizeVecResults(v, res, cb)
	return res
}

// Valid reports whether the filter is usable.
func (f *CRoaringFilter) Valid() bool {
	return f != nil && f.ptr != nil
}

// SharePointer increments the refcount and returns the same filter, so each
// parallel reader holds a share and the C bitmap is freed exactly once.
func (f *CRoaringFilter) SharePointer() *CRoaringFilter {
	f.refcnt.Add(1)
	return f
}

// Share implements MembershipFilter (refcounted; returns the same C bitmap).
func (f *CRoaringFilter) Share() MembershipFilter {
	return f.SharePointer()
}

// Free drops one reference; the C bitmap is released when the last is freed.
func (f *CRoaringFilter) Free() {
	if f != nil && f.ptr != nil {
		if f.refcnt.TryRelease() {
			C.mo_croaring_free(f.ptr)
			f.ptr = nil
			if f.memoryRelease != nil {
				f.memoryRelease()
				f.memoryRelease = nil
			}
		}
	}
}

// Exact is true: a roaring bitset is an exact membership test (no false positives).
func (f *CRoaringFilter) Exact() bool { return true }

// CHandle returns the underlying C roaring64 handle for the cgo search bridge.
func (f *CRoaringFilter) CHandle() unsafe.Pointer { return f.ptr }

// CKind reports the roaring64 structure tag.
func (f *CRoaringFilter) CKind() byte { return TagCRoaring }

// taggedBytes returns the TagCRoaring payload of the bitset.
// taggedSize returns the length of taggedBytes.
func (f *CRoaringFilter) taggedSize() (int64, error) {
	if f == nil || f.ptr == nil {
		return 0, moerr.NewInternalErrorNoCtx("croaring: invalid filter")
	}
	return int64(C.mo_croaring_serialized_size(f.ptr)) + 1, nil
}

func (f *CRoaringFilter) taggedBytes() ([]byte, error) {
	if f == nil || f.ptr == nil {
		return nil, moerr.NewInternalErrorNoCtx("croaring: invalid filter")
	}
	clen := C.mo_croaring_serialized_size(f.ptr)
	if clen == 0 || uint64(clen) > uint64(^uint(0)>>1)-1 {
		return nil, moerr.NewInternalErrorNoCtx("croaring: serialize failed")
	}
	data := make([]byte, int(clen)+1)
	data[0] = TagCRoaring
	if !bool(C.mo_croaring_serialize_into(f.ptr, (*C.uint8_t)(unsafe.Pointer(&data[1])), clen)) {
		return nil, moerr.NewInternalErrorNoCtx("croaring: serialize failed")
	}
	return data, nil
}
