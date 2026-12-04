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

package types

import (
	"bytes"
	"math/bits"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
)

const (
	VarlenaInlineSize = 23
	VarlenaSize       = 24
	VarlenaBigHdr     = 0xffffffff
	MaxCharLen        = 255
	MaxTinyTextLen    = 255
	// The TEXT-family limits are byte limits in the MySQL type system.  Keep
	// them distinct in the plan so the protocol can expose the same declared
	// capacity to clients (not just the common TEXT limit).
	MaxMediumTextLen = 16777215
	MaxLongTextLen   = 2147483647
	MaxBinaryLen     = 255
	MaxEnumLen       = 65535
	MaxBitLen        = 64
	MaxBlobLen       = 67108864 // 64 MB
	MaxStringSize    = 65535    // 64 KB
	MaxVarcharLen    = MaxStringSize
	MaxVarBinaryLen  = MaxStringSize
)

func (v *Varlena) UnsafePtr() unsafe.Pointer {
	return unsafe.Pointer(&v[0])
}

func (v *Varlena) ByteSlice() []byte {
	svlen := (*v)[0]
	ptr := unsafe.Add(unsafe.Pointer(&v[0]), 1)
	return unsafe.Slice((*byte)(ptr), svlen)
}

func (v *Varlena) U32Slice() []uint32 {
	ptr := (*uint32)(v.UnsafePtr())
	return unsafe.Slice(ptr, 6)
}

func (v *Varlena) OffsetLen() (uint32, uint32) {
	s := v.U32Slice()
	return s[1], s[2]
}

func (v *Varlena) SetOffsetLen(voff, vlen uint32) {
	s := v.U32Slice()
	s[0] = VarlenaBigHdr
	s[1] = voff
	s[2] = vlen
}

// do not use this function, will be deleted in the future
// use BuildVarlenaFromVarlena or BuildVarlenaFromByteSlice instead
func BuildVarlena(bs []byte, area []byte, m *mpool.MPool) (Varlena, []byte, error) {
	var err error
	var v Varlena
	vlen := len(bs)
	if vlen <= VarlenaInlineSize {
		v[0] = byte(vlen)
		copy(v[1:1+vlen], bs)
		return v, area, nil
	} else {
		voff := len(area)
		if voff+vlen < cap(area) || m == nil {
			area = append(area, bs...)
		} else {
			area, err = m.Grow2(area, bs, voff+vlen, false)
			if err != nil {
				return v, nil, err
			}
		}
		v.SetOffsetLen(uint32(voff), uint32(vlen))
		return v, area, nil
	}
}

func (v *Varlena) IsSmall() bool {
	return (*v)[0] <= VarlenaInlineSize
}

// InlinePrefixUint64 reads the first eight inline bytes as a big-endian key.
// Short inline values are zero-padded.
func (v *Varlena) InlinePrefixUint64() uint64 {
	return bits.ReverseBytes64(*(*uint64)(unsafe.Add(unsafe.Pointer(&v[0]), 1)))
}

// PrefixUint64 reads the first eight bytes of a valid varlena as a big-endian key.
func (v *Varlena) PrefixUint64(area []byte) uint64 {
	if v.IsSmall() {
		return v.InlinePrefixUint64()
	}
	offset, _ := v.OffsetLen()
	return bits.ReverseBytes64(*(*uint64)(unsafe.Pointer(&area[offset])))
}

// For short slice, this one will return a slice stored internal
// in the varlena.   Caller must ensure that v has a longer life
// span than the returned byte slice.
//
// Main user of Varlena is vector.  v that comes from vector.Data
// will be fine.
func (v *Varlena) GetByteSlice(area []byte) []byte {
	svlen := (*v)[0]
	if svlen <= VarlenaInlineSize {
		return v.ByteSlice()
	}
	voff, vlen := v.OffsetLen()
	return area[voff : voff+vlen]
}

// GetArray Returns []T from Varlena. If the Varlena size is less than Inline size,
// it returns the value from the Varlena header.
// Else, it returns the value from the area.
func GetArray[T ArrayElement](v *Varlena, area []byte) []T {
	svlen := (*v)[0]
	if svlen <= VarlenaInlineSize {
		return BytesToArray[T](v.ByteSlice())
	}
	voff, vlen := v.OffsetLen()
	return BytesToArray[T](area[voff : voff+vlen])
}

// See the lifespan comment above.
func (v *Varlena) UnsafeGetString(area []byte) string {
	return util.UnsafeBytesToString(v.GetByteSlice(area))
}

func (v *Varlena) GetString(area []byte) string {
	return string(v.GetByteSlice(area))
}

func (v *Varlena) Reset() {
	var vzero Varlena
	*v = vzero
}

func PrefixCompare(lhs, rhs []byte) int {
	if len(lhs) > len(rhs) {
		lhs = lhs[:len(rhs)]
	}

	return bytes.Compare(lhs, rhs)
}
