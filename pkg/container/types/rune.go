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

package types

import (
	"encoding/binary"
	"unicode/utf8"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// RuneX types (T_rune1 .. T_rune4) are fixed-width strings of at most X
// Unicode code points, stored as [X]uint32. A code point of 0 ends the
// string: every slot after the first 0 is 0, and the all-zero value is the
// empty string. They back CHAR(N) / VARCHAR(N) columns with N <= 4; see
// docs/design/20261204-rune-types.md.
//
// Code point order is UTF-8 byte order and 0 sorts first, so comparing the
// slots as unsigned integers, left to right, orders RuneX values exactly as
// the bytewise comparison of their UTF-8 text.
//
// Type.Width is the declared N. Type.Scale records the declared kind
// (RuneKindChar or RuneKindVarchar), which decides how the column is shown
// and whether trailing spaces are kept.

type Rune1 [1]uint32
type Rune2 [2]uint32
type Rune3 [3]uint32
type Rune4 [4]uint32

// RuneT is the set of RuneX Go types.
type RuneT interface {
	Rune1 | Rune2 | Rune3 | Rune4
}

// MaxRuneLen is the largest X of a RuneX type.
const MaxRuneLen = 4

const (
	// RuneKindChar is the Type.Scale of a RuneX that stands for CHAR(N):
	// trailing spaces are not stored (PAD SPACE).
	RuneKindChar int32 = 0
	// RuneKindVarchar is the Type.Scale of a RuneX that stands for
	// VARCHAR(N): the value is stored as written.
	RuneKindVarchar int32 = 1
)

// RuneOidForLen returns the RuneX type id that holds n code points.
func RuneOidForLen(n int32) (T, bool) {
	switch n {
	case 1:
		return T_rune1, true
	case 2:
		return T_rune2, true
	case 3:
		return T_rune3, true
	case 4:
		return T_rune4, true
	}
	return 0, false
}

// RuneLen returns X for a RuneX type id and 0 for any other type.
func (t T) RuneLen() int {
	if !t.IsRune() {
		return 0
	}
	return t.TypeLen() / 4
}

// NewRuneType returns the RuneX type that stores CHAR(n) (varchar false) or
// VARCHAR(n) (varchar true), 1 <= n <= MaxRuneLen, in charset.
func NewRuneType(n int32, varchar bool, charset uint8) (Type, bool) {
	oid, ok := RuneOidForLen(n)
	if !ok {
		return Type{}, false
	}
	kind := RuneKindChar
	if varchar {
		kind = RuneKindVarchar
	}
	typ := New(oid, n, kind)
	typ.Charset = charset
	return typ, true
}

// IsRuneVarchar reports whether a RuneX type stands for VARCHAR(N).
func (t Type) IsRuneVarchar() bool {
	return t.Scale == RuneKindVarchar
}

// RuneStringType returns the CHAR(N) / VARCHAR(N) type a RuneX type stands
// for: the type its values take when promoted to a string.
func (t Type) RuneStringType() Type {
	oid := T_char
	if t.IsRuneVarchar() {
		oid = T_varchar
	}
	typ := New(oid, t.Width, 0)
	typ.Charset = t.Charset
	typ.CollationVersion = t.CollationVersion
	return typ
}

// RuneStorageType returns the RuneX type that stores the string type t: a
// CHAR(N) or VARCHAR(N), 1 <= N <= MaxRuneLen, whose collation compares and
// hashes equal values bytewise (legacy, utf8mb4_bin, utf8mb4_general_ci).
// RuneX equality and hashing are bytewise on the code points, so a Unicode
// collation or the binary charset keeps its string type.
func (t Type) RuneStorageType() (Type, bool) {
	if t.Oid != T_char && t.Oid != T_varchar {
		return Type{}, false
	}
	if t.Charset != CharsetLegacy && t.Charset != CharsetUTF8MB4Bin && t.Charset != CharsetUTF8 {
		return Type{}, false
	}
	typ, ok := NewRuneType(t.Width, t.Oid == T_varchar, t.Charset)
	if !ok {
		return Type{}, false
	}
	typ.CollationVersion = t.CollationVersion
	return typ, true
}

// runeSlots views the slots of a RuneX value.
func runeSlots[R RuneT](v *R) []uint32 {
	return unsafe.Slice((*uint32)(unsafe.Pointer(v)), unsafe.Sizeof(*v)/4)
}

// PackRunes stores the UTF-8 text s into dst, a value's slots. For a CHAR
// value (keepTrailingSpaces false) trailing spaces are dropped first. It
// fails when s is not valid UTF-8, holds a NUL (which would end the string)
// or has more code points than dst holds; dst is undefined then.
func PackRunes(dst []uint32, s []byte, keepTrailingSpaces bool) error {
	if !keepTrailingSpaces {
		end := len(s)
		for end > 0 && s[end-1] == ' ' {
			end--
		}
		s = s[:end]
	}
	n := 0
	for len(s) > 0 {
		r, size := utf8.DecodeRune(s)
		if r == utf8.RuneError && size <= 1 {
			return moerr.NewInvalidInputNoCtxf("invalid utf8 string %q", s)
		}
		if r == 0 {
			return moerr.NewInvalidInputNoCtx("a NUL character cannot be stored in a CHAR or VARCHAR of 4 or fewer characters")
		}
		if n == len(dst) {
			return moerr.NewInvalidInputNoCtxf("Src length %v is larger than Dest length %v",
				n+utf8.RuneCount(s), len(dst))
		}
		dst[n] = uint32(r)
		n++
		s = s[size:]
	}
	clear(dst[n:])
	return nil
}

// RunesLen returns the number of code points in a value's slots.
func RunesLen(r []uint32) int {
	for i, c := range r {
		if c == 0 {
			return i
		}
	}
	return len(r)
}

// AppendRunesUTF8 appends the UTF-8 text of a value's slots to buf.
func AppendRunesUTF8(buf []byte, r []uint32) []byte {
	for _, c := range r {
		if c == 0 {
			break
		}
		buf = utf8.AppendRune(buf, rune(c))
	}
	return buf
}

// CompareRunes compares two values' slots, which may have different lengths:
// missing slots of the shorter one read as 0.
func CompareRunes(a, b []uint32) int {
	n := max(len(a), len(b))
	for i := 0; i < n; i++ {
		var x, y uint32
		if i < len(a) {
			x = a[i]
		}
		if i < len(b) {
			y = b[i]
		}
		if x != y {
			if x < y {
				return -1
			}
			return 1
		}
		if x == 0 {
			return 0
		}
	}
	return 0
}

// ParseRune packs the UTF-8 text s into a RuneX value; see PackRunes.
func ParseRune[R RuneT](s []byte, keepTrailingSpaces bool) (R, error) {
	var v R
	err := PackRunes(runeSlots(&v), s, keepTrailingSpaces)
	return v, err
}

// RuneToBytes appends the UTF-8 text of v to buf.
func RuneToBytes[R RuneT](buf []byte, v R) []byte {
	return AppendRunesUTF8(buf, runeSlots(&v))
}

// RuneCompare orders two values of one RuneX type.
func RuneCompare[R RuneT](a, b R) int {
	x, y := runeSlots(&a), runeSlots(&b)
	for i := range x {
		if x[i] != y[i] {
			if x[i] < y[i] {
				return -1
			}
			return 1
		}
		if x[i] == 0 {
			return 0
		}
	}
	return 0
}

// RuneAscCompare and RuneDescCompare are RuneCompare for sorting.
func RuneAscCompare[R RuneT](a, b R) int  { return RuneCompare(a, b) }
func RuneDescCompare[R RuneT](a, b R) int { return RuneCompare(b, a) }

func (r Rune1) String() string { return string(RuneToBytes(nil, r)) }
func (r Rune2) String() string { return string(RuneToBytes(nil, r)) }
func (r Rune3) String() string { return string(RuneToBytes(nil, r)) }
func (r Rune4) String() string { return string(RuneToBytes(nil, r)) }

// runeOrderKey is an order-preserving float64 of a value's slots, for
// statistics: the first two code points (21 bits each) are exact, the rest
// is dropped.
func runeOrderKey(r []uint32) float64 {
	var k uint64
	for i := 0; i < 2; i++ {
		k <<= 21
		if i < len(r) {
			k |= uint64(r[i] & (1<<21 - 1))
		}
	}
	return float64(k)
}

// rawCompareRunes compares two raw RuneX values, which may come from types
// of different X. It reads the bytes directly, so they need no alignment.
func rawCompareRunes(a, b []byte, _, _ int32) int {
	n := max(len(a), len(b))
	for i := 0; i+4 <= n; i += 4 {
		var x, y uint32
		if i+4 <= len(a) {
			x = binary.LittleEndian.Uint32(a[i:])
		}
		if i+4 <= len(b) {
			y = binary.LittleEndian.Uint32(b[i:])
		}
		if x != y {
			if x < y {
				return -1
			}
			return 1
		}
		if x == 0 {
			return 0
		}
	}
	return 0
}

// AppendRawRuneUTF8 appends the UTF-8 text of a RuneX value of any X, given
// as its raw bytes (X code-point slots in native byte order), to buf.
func AppendRawRuneUTF8(buf, raw []byte) []byte {
	for i := 0; i+4 <= len(raw); i += 4 {
		c := binary.NativeEndian.Uint32(raw[i:])
		if c == 0 {
			break
		}
		buf = utf8.AppendRune(buf, rune(c))
	}
	return buf
}

// AppendRuneValueUTF8 appends the UTF-8 text of v to buf when v is a RuneX
// value, and reports whether it was.
func AppendRuneValueUTF8(buf []byte, v any) ([]byte, bool) {
	switch r := v.(type) {
	case Rune1:
		return RuneToBytes(buf, r), true
	case Rune2:
		return RuneToBytes(buf, r), true
	case Rune3:
		return RuneToBytes(buf, r), true
	case Rune4:
		return RuneToBytes(buf, r), true
	}
	return buf, false
}

// DeclaredType returns the type DDL declared for a column stored as t: the
// CHAR(N) / VARCHAR(N) a RuneX stands for, and t itself for any other type.
// Metadata (DESCRIBE, information_schema) describes a column by it.
func (t Type) DeclaredType() Type {
	if t.Oid.IsRune() {
		return t.RuneStringType()
	}
	return t
}
