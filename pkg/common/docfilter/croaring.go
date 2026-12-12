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
	"bytes"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// TagCRoaring marks a legacy payload: a roaring64 bitmap in the portable
// serialization shared by CRoaring and the Go roaring library. New producers
// use TagCbitmap or TagSorted64 for integer PKs, but the reader keeps this
// format for rolling-upgrade compatibility.
const TagCRoaring byte = 2

// CRoaringFilter is a roaring64 bitmap (pure Go) read from a legacy payload. It
// is probed from Go only: the vector-index search bridges take cbitmap and
// sorted64 memberships, which NewForC builds. Shares refcount one bitmap.
type CRoaringFilter struct {
	bm            *roaring64.Bitmap
	refcnt        refs.Count
	memoryRelease func()
}

// BuildCRoaringBytes builds a roaring64 bitmap of an integer doc_id vector and
// returns its portable serialization (no tag prefix).
func BuildCRoaringBytes(v *vector.Vector) ([]byte, error) {
	return buildCRoaringBytes(v, false)
}

func buildCRoaringBytes(v *vector.Vector, runOpt bool) ([]byte, error) {
	if v == nil || !SupportsBitset(*v.GetType()) {
		return nil, moerr.NewInternalErrorNoCtx("croaring: integer vector required")
	}
	bm := roaring64.New()
	eachIntegerKey(v, bm.Add)
	if runOpt {
		bm.RunOptimize()
	}
	var out bytes.Buffer
	out.Grow(int(bm.GetSerializedSizeInBytes()))
	if _, err := bm.WriteTo(&out); err != nil {
		return nil, moerr.NewInternalErrorNoCtxf("croaring: serialize failed: %v", err)
	}
	return out.Bytes(), nil
}

// NewCRoaringFilter deserializes a portable roaring64 payload (no tag prefix).
func NewCRoaringFilter(data []byte) (*CRoaringFilter, error) {
	if len(data) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("croaring: empty payload")
	}
	bm := roaring64.New()
	n, err := bm.ReadFrom(bytes.NewReader(data))
	if err != nil || n != int64(len(data)) {
		return nil, moerr.NewInternalErrorNoCtx("croaring: deserialize failed")
	}
	f := &CRoaringFilter{bm: bm}
	f.refcnt.Store(1)
	return f, nil
}

func (f *CRoaringFilter) testKeys(keys []uint64, res []uint8) {
	for i, k := range keys {
		if f.bm.Contains(k) {
			res[i] = 1
		}
	}
}

// Test reports whether the raw fixed bytes of a single doc_id are present.
func (f *CRoaringFilter) Test(data []byte) bool {
	if !f.Valid() {
		return false
	}
	return f.bm.Contains(rawIntToUint64(data))
}

// TestVector tests every row of an integer doc_id vector.
func (f *CRoaringFilter) TestVector(v *vector.Vector, cb func(bool, bool, int)) []uint8 {
	if !f.Valid() {
		return nil
	}
	return probeIntegers(f, v, cb)
}

// Valid reports whether the filter is usable.
func (f *CRoaringFilter) Valid() bool { return f != nil && f.bm != nil }

// SharePointer adds a reference and returns the same filter.
func (f *CRoaringFilter) SharePointer() *CRoaringFilter {
	f.refcnt.Add(1)
	return f
}

// Share implements MembershipFilter (refcounted; returns the same bitmap).
func (f *CRoaringFilter) Share() MembershipFilter { return f.SharePointer() }

// Free drops one reference; the last releases the bitmap and its admission.
func (f *CRoaringFilter) Free() {
	if f != nil && f.bm != nil {
		if f.refcnt.TryRelease() {
			f.bm = nil
			if f.memoryRelease != nil {
				f.memoryRelease()
				f.memoryRelease = nil
			}
		}
	}
}

// Exact is true: a bitmap has no false positives.
func (f *CRoaringFilter) Exact() bool { return true }
