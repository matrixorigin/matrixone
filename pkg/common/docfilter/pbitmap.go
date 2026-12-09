// Copyright 2026 Matrix Origin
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
#include "../../../cgo/cbitmap.h"
static void *mo_pbitmap_new(void) {
  void *out = NULL;
  if (mo_pbitmap_create(&out) != MO_CBITMAP_OK) return NULL;
  return out;
}
static void *mo_pbitmap_cbitmap(uint64_t base, uint64_t nbits) {
  void *out = NULL;
  if (mo_cbitmap_create(base, nbits, &out) != MO_CBITMAP_OK) return NULL;
  return out;
}
*/
import "C"

import (
	"context"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

const pagedBitmapPageBytes = int64(1) << (C.MO_PBITMAP_PAGE_BITS - 3)

// PagedBitmap collects integer keys in 2^16-bit pages, allocated when a key first
// falls in them, so the key range is not needed up front. Its pages are reserved with
// admission as they are allocated, until Free.
type PagedBitmap struct {
	ptr       unsafe.Pointer
	admission MemoryAdmission
	charged   int64
	releases  []func()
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
	status := C.mo_pbitmap_add_fixed(p.ptr, data, length, width, nitem, nulls, nullLen)
	if err := p.charge(); err != nil {
		return false, err
	}
	switch status {
	case C.MO_CBITMAP_OK:
		return false, nil
	case C.MO_PBITMAP_SPARSE:
		return true, nil
	default:
		return false, moerr.NewInternalErrorNoCtxf("paged bitmap: add failed with status %d", int(status))
	}
}

func (p *PagedBitmap) charge() error {
	bytes := int64(C.mo_pbitmap_pages(p.ptr))*pagedBitmapPageBytes - p.charged
	if bytes <= 0 {
		return nil
	}
	release, err := acquireMemory(p.admission, bytes)
	if err != nil {
		return err
	}
	if release != nil {
		p.releases = append(p.releases, release)
	}
	p.charged += bytes
	return nil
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
// span bitmap is no larger than a sorted64 array, else the CRoaring or sorted64 set of
// NewForCVectors. A bitmap without keys returns a nil filter.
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
		ptr := C.mo_pbitmap_cbitmap(C.uint64_t(base), C.uint64_t(span))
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
	keys, free, err := p.Keys()
	if err != nil {
		return nil, 0, err
	}
	defer free()
	filter, err := NewForCVectors(ctx, []*vector.Vector{keys}, count, admission)
	if err != nil {
		return nil, 0, err
	}
	return filter, count, nil
}

// Free releases the pages and their reservation.
func (p *PagedBitmap) Free() {
	if p == nil || p.ptr == nil {
		return
	}
	C.mo_pbitmap_free(p.ptr)
	p.ptr = nil
	for _, release := range p.releases {
		release()
	}
	p.releases, p.charged = nil, 0
}
