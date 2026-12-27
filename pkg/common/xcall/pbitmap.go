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

package xcall

import "github.com/matrixorigin/matrixone/pkg/common/moerr"

// pbitmapAPI mirrors cgo/xcall/pbitmap.c. The SDK owns the table for its
// lifetime. Both sizes and the status codes are checked when binding it.
type pbitmapAPI struct {
	create, free, add, next, need, finish, merge, finalize               uintptr
	bytes, count, bounds, orWords, contains, test, size, serialize, load uintptr
}

type fixedKeys struct {
	bytes, width, rows, nullBytes uint64
}

func bindPBitmap(symbol, tableSize, fixedSize uintptr) *pbitmapAPI {
	api := (*pbitmapAPI)(cptr(callC(symbol, Int(tableSize), Int(fixedSize))))
	if !api.complete() {
		return nil
	}
	return api
}

func (a *pbitmapAPI) complete() bool {
	return a != nil && a.create != 0 && a.free != 0 && a.add != 0 && a.next != 0 &&
		a.need != 0 && a.finish != 0 && a.merge != 0 && a.finalize != 0 && a.bytes != 0 &&
		a.count != 0 && a.bounds != 0 && a.orWords != 0 && a.contains != 0 &&
		a.test != 0 && a.size != 0 && a.serialize != 0 && a.load != 0
}

func errNoPBitmap() error {
	return moerr.NewInternalErrorNoCtx("xcall: the loaded SDK has no compatible XCPBitmap_V1")
}

func pagedAPI() (*pbitmapAPI, error) {
	f, err := loadedSDK()
	if err != nil {
		return nil, err
	}
	if f.pbitmap == nil {
		return nil, errNoPBitmap()
	}
	return f.pbitmap, nil
}

// PBitmap is an owning handle to a native paged bitmap. Free it once,
// after the last reader (including usearch) has finished.
type PBitmap struct {
	api *pbitmapAPI
	ptr *[1]byte
}

const (
	PBitmapOK     = 0
	PBitmapBudget = 5
)

// NewPBitmap creates an empty collector with the library defaults.
func NewPBitmap() (*PBitmap, error) {
	api, err := pagedAPI()
	if err != nil {
		return nil, err
	}
	var ptr *[1]byte
	if int32(callC(api.create, Ptr(&ptr), Int(0), Int(0))) != PBitmapOK {
		return nil, moerr.NewInternalErrorNoCtx("paged bitmap: allocation failed")
	}
	return &PBitmap{api, ptr}, nil
}

// LoadPBitmap validates and copies a serialized membership into native memory.
func LoadPBitmap(data []byte) (*PBitmap, error) {
	api, err := pagedAPI()
	if err != nil {
		return nil, err
	}
	var ptr *[1]byte
	status := int32(callC(api.load, Arg{p: sliceData(data)}, Int(len(data)), Ptr(&ptr)))
	if status != PBitmapOK {
		return nil, moerr.NewInvalidInputNoCtxf("paged bitmap: invalid payload (status %d)", status)
	}
	return &PBitmap{api, ptr}, nil
}

func (p *PBitmap) Free() {
	callC(p.api.free, Ptr(p.ptr))
	p.ptr = nil
}

// CBytes borrows a one-byte view of the opaque handle for the C membership reader.
func (p *PBitmap) CBytes() []byte { return p.ptr[:] }

func (p *PBitmap) Bytes() int64  { return int64(callC(p.api.bytes, Ptr(p.ptr))) }
func (p *PBitmap) Need() int64   { return int64(callC(p.api.need, Ptr(p.ptr))) }
func (p *PBitmap) Count() uint64 { return uint64(callC(p.api.count, Ptr(p.ptr))) }

func (p *PBitmap) Range() (lo, hi uint64, ok bool) {
	ok = uint8(callC(p.api.bounds, Ptr(p.ptr), Ptr(&lo), Ptr(&hi))) != 0
	return
}

// AddFixed resumes at start after a budget stop. Only scalar metadata is
// passed in the descriptor, so its buffers may reside on the Go heap.
func (p *PBitmap) AddFixed(data []byte, width, rows int, nulls []uint64, start, budget uint64) (uint64, int32) {
	v := fixedKeys{uint64(len(data)), uint64(width), uint64(rows), uint64(len(nulls)) * 8}
	rc := callC(p.api.add, Ptr(p.ptr), Ptr(&v), Arg{p: sliceData(data)}, Arg{p: sliceData(nulls)}, Int(start), Int(budget))
	return uint64(callC(p.api.next, Ptr(p.ptr))), int32(rc)
}

func (p *PBitmap) Finish(budget uint64) int32 {
	return int32(callC(p.api.finish, Ptr(p.ptr), Int(budget)))
}

func (p *PBitmap) Finalize(budget uint64) int32 {
	return int32(callC(p.api.finalize, Ptr(p.ptr), Int(budget)))
}

// PBitmapSource holds only the native address for pbitmap_merge_all's array.
// The caller keeps the source alive until the last budget retry returns.
type PBitmapSource struct{ ptr *[1]byte }

func (p *PBitmap) Source() PBitmapSource { return PBitmapSource{p.ptr} }

func (p *PBitmap) Merge(srcs []PBitmapSource, budget uint64) int32 {
	return int32(callC(p.api.merge, Ptr(p.ptr), Arg{p: sliceData(srcs)}, Int(len(srcs)), Int(budget)))
}

func (p *PBitmap) OrWords(base, span uint64, words []uint64) int32 {
	if span > uint64(len(words))*64 {
		panic("xcall: short bitmap destination")
	}
	return int32(callC(p.api.orWords, Ptr(p.ptr), Int(base), Int(span), Arg{p: sliceData(words)}))
}

func (p *PBitmap) Contains(key uint64) bool {
	return uint8(callC(p.api.contains, Ptr(p.ptr), Int(key))) != 0
}

// TestFixed writes one result byte per physical row.
func (p *PBitmap) TestFixed(data []byte, width int, nulls []uint64, dst []byte) {
	v := fixedKeys{uint64(len(data)), uint64(width), uint64(len(dst)), uint64(len(nulls)) * 8}
	callC(p.api.test, Ptr(p.ptr), Ptr(&v), Arg{p: sliceData(data)}, Arg{p: sliceData(nulls)}, Arg{p: sliceData(dst)})
}

func (p *PBitmap) SerializedSize() int {
	return int(callC(p.api.size, Ptr(p.ptr)))
}

func (p *PBitmap) SerializeInto(dst []byte) bool {
	return uint8(callC(p.api.serialize, Ptr(p.ptr), Arg{p: sliceData(dst)}, Int(len(dst)))) != 0
}
