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

package objectio

import (
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

const (
	BitmapBitsInPool = BlockMaxRows
	BitmapPoolSize   = 64
)

func BitmapPoolReport() string {
	return fmt.Sprintf(
		"Runtime-State-BitmapPool-Report: [%d/%d]",
		BitmapPool.InUseCount(),
		BitmapPoolSize,
	)
}

// bitmapMP backs objectio's bitmap handles: the pooled reusable bitmaps,
// which live as long as the process, and the bitmaps Release frees.
var bitmapMP = mpool.MustNew("objectio_bitmap")

var BitmapPool = fileservice.NewPool(
	BitmapPoolSize,
	func() *bitmap.Bitmap {
		var bm bitmap.Bitmap
		if err := bm.InitWithSize(BitmapBitsInPool, bitmapMP); err != nil {
			panic(err)
		}
		return &bm
	},
	func(bm *bitmap.Bitmap) {
		bm.Clear()
	},
	// A Get that finds no free slot allocates a bitmap outside the pool;
	// its Put must return the words to bitmapMP.
	func(bm *bitmap.Bitmap) {
		bm.Free()
	},
)

var NullBitmap Bitmap

type Bitmap struct {
	bm  *bitmap.Bitmap
	put func()
	idx int
}

func (r *Bitmap) Idx() int {
	return r.idx
}

// Release returns a reusable bitmap to BitmapPool and frees any other. Every
// handle from GetReusableBitmap or GetNoReuseBitmap is released exactly once.
func (r *Bitmap) Release() {
	if r.put != nil {
		r.put()
		r.put = nil
	} else if r.bm != nil {
		r.bm.Free()
	}
	r.bm = nil
	r.idx = 0
}

func (r *Bitmap) OrBitmap(o *bitmap.Bitmap) {
	if o.IsEmpty() {
		return
	}
	if !r.IsValid() {
		logutil.Fatal("invalid bitmap")
	}
	r.PreExtend(int(o.Len()))
	r.bm.Or(o)
}

func (r *Bitmap) Reusable() bool {
	return r.put != nil
}

func (r *Bitmap) Bitmap() *bitmap.Bitmap {
	return r.bm
}

func (r *Bitmap) Or(o Bitmap) {
	if o.IsEmpty() {
		return
	}
	if !r.IsValid() {
		logutil.Fatal("invalid bitmap")
	}
	r.PreExtend(int(o.bm.Len()))
	r.bm.Or(o.bm)
}

func (r *Bitmap) Add(i uint64) {
	if r == nil || r.bm == nil {
		logutil.Fatal("invalid bitmap")
	}
	r.PreExtend(int(i) + 1)
	r.bm.Add(i)
}

func (r *Bitmap) PreExtend(nbits int) {
	if r.bm.Len() >= int64(nbits) {
		return
	}
	if r.put != nil {
		logutil.Warn(
			"Bitmap-COW",
			zap.Int("nbits", nbits),
		)
		nbm := new(bitmap.Bitmap)
		if err := nbm.InitWithSize(int64(nbits), bitmapMP); err != nil {
			panic(err)
		}
		nbm.Or(r.bm)
		r.Release()
		r.bm = nbm
		return
	}

	if err := r.bm.TryExpandWithSize(nbits); err != nil {
		panic(err)
	}
}

func (r *Bitmap) ToI64Array(out *[]int64) []int64 {
	if r.IsEmpty() {
		return nil
	}
	return r.bm.ToI64Array(out)
}

func (r *Bitmap) ToArray() []uint64 {
	if r.IsEmpty() {
		return nil
	}
	return r.bm.ToArray()
}

func (r *Bitmap) IsEmpty() bool {
	return r.bm == nil || r.bm.IsEmpty()
}

func (r *Bitmap) Clear() {
	if r.bm != nil {
		r.bm.Clear()
	}
}

func (r *Bitmap) Count() int {
	if r.bm == nil {
		return 0
	}
	return r.bm.Count()
}

func (r *Bitmap) Contains(i uint64) bool {
	if r.bm == nil {
		return false
	}
	return r.bm.Contains(i)
}

func (r *Bitmap) IsValid() bool {
	return r != nil && r.bm != nil
}

func GetReusableBitmap() Bitmap {
	var bm *bitmap.Bitmap
	put := BitmapPool.Get(&bm)
	return Bitmap{
		bm:  bm,
		put: put.Put,
		idx: put.Idx(),
	}
}

// GetSearchBitmap returns a reusable bitmap for a storage search result over
// rows rows (at most BitmapBitsInPool), cleared. ReleaseSearchBitmap returns
// it. A search runs once per block read; the pool saves an allocation and a
// free of the words each time.
func GetSearchBitmap(rows int) (Bitmap, error) {
	if rows > BitmapBitsInPool {
		bm := GetNoReuseBitmap()
		return bm, bm.bm.InitWithSize(int64(rows), bitmapMP)
	}
	bm := GetReusableBitmap()
	// The pool's words cover BitmapBitsInPool rows: this reuses them.
	return bm, bm.bm.InitWithSize(int64(rows), bm.bm.MPool())
}

// ReleaseSearchBitmap releases a bitmap from GetSearchBitmap. A pooled one
// gets back the pool's length first, so the pool's other users (delete masks)
// find the bitmap they expect.
func ReleaseSearchBitmap(bm *Bitmap) {
	if bm.put != nil && bm.bm.Len() != BitmapBitsInPool {
		if err := bm.bm.InitWithSize(BitmapBitsInPool, bm.bm.MPool()); err != nil {
			// Cannot fail: the words already cover the pool's length. Drop
			// the bitmap from the pool rather than return a short one.
			bm.bm.Free()
			bm.put = nil
		}
	}
	bm.Release()
}

// GetNoReuseBitmap returns an empty bitmap that Release frees.
func GetNoReuseBitmap() Bitmap {
	bm := new(bitmap.Bitmap)
	bm.Init(bitmapMP)
	return Bitmap{bm: bm}
}
