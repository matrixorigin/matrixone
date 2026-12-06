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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// RuneX types (T_rune1 .. T_rune4) are fixed-width strings of at most X
// Unicode code points, stored as [X]rune (int32). A slot holds its code
// point as is ('a' is 0x61, NUL is 0). RuneFill (-1), no code point, fills the
// slots after the last one: every slot after the first RuneFill is
// RuneFill, and the all-RuneFill value is the empty string. So a RuneX holds
// any text of at most X code points, NUL included. They back CHAR(N) /
// VARCHAR(N) columns with N <= 4; see docs/design/20261204-rune-types.md.
//
// RuneFill is -1 and every code point (at most 0x10FFFF) is nonnegative, so
// the end of a string sorts before every code point, NUL included. Code
// point order is UTF-8 byte order, so comparing the slots, left to right,
// orders RuneX values exactly as the bytewise comparison of their UTF-8 text ("" < "\x00" < "a" < "a\x00" < "ab").
//
// The all-zero value is not the empty string but X NULs: whatever makes a
// RuneX value from memory it did not pack must write RuneFill (see
// AppendEmptyRune).
//
// Type.Width is the declared N. Type.Scale records the declared kind
// (RuneKindChar or RuneKindVarchar), which decides how the column is shown
// and whether trailing spaces are kept.

type Rune1 [1]rune
type Rune2 [2]rune
type Rune3 [3]rune
type Rune4 [4]rune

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

// PackRunes stores the UTF-8 text s into dst, a value's slots. For a CHAR
// value (keepTrailingSpaces false) trailing spaces are dropped first. It
// fails when s is not valid UTF-8 or has more code points than dst holds;
// dst is undefined then.
func PackRunes(dst []rune, s []byte, keepTrailingSpaces bool) error {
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
		if n == len(dst) {
			return moerr.NewInvalidInputNoCtxf("Src length %v is larger than Dest length %v",
				n+utf8.RuneCount(s), len(dst))
		}
		dst[n] = r
		n++
		s = s[size:]
	}
	fillRunes(dst[n:])
	return nil
}

// RuneFill fills the slots of a RuneX value after its last code point. It is
// no code point and sorts before every one. Its raw bytes are 0xFF.
const RuneFill rune = -1

func fillRunes(r []rune) {
	for i := range r {
		r[i] = RuneFill
	}
}

// AppendEmptyRune appends n bytes, the raw value of the empty string in a
// RuneX of n/4 slots, to buf.
func AppendEmptyRune(buf []byte, n int) []byte {
	for i := 0; i < n; i++ {
		buf = append(buf, 0xFF)
	}
	return buf
}

// RunesLen returns the number of code points in a value's slots.
func RunesLen(r []rune) int {
	for i, c := range r {
		if c == RuneFill {
			return i
		}
	}
	return len(r)
}

// AppendRunesUTF8 appends the UTF-8 text of a value's slots to buf.
func AppendRunesUTF8(buf []byte, r []rune) []byte {
	for _, c := range r {
		if c == RuneFill {
			break
		}
		buf = utf8.AppendRune(buf, c)
	}
	return buf
}

// CompareRunes compares two values' slots, which may have different lengths:
// missing slots of the shorter one read as RuneFill.
func CompareRunes(a, b []rune) int {
	n := max(len(a), len(b))
	for i := 0; i < n; i++ {
		x, y := RuneFill, RuneFill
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
		if x == RuneFill {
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
		if x[i] == RuneFill {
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
// statistics: the first two slots are exact, the rest is dropped. Each slot
// becomes 21 bits, RuneFill 0 and a code point c (at most 0x10FFFF) c + 1.
func runeOrderKey(r []rune) float64 {
	var k uint64
	for i := 0; i < 2; i++ {
		k <<= 21
		if i < len(r) {
			k |= uint64(r[i]+1) & (1<<21 - 1)
		}
	}
	return float64(k)
}

// rawCompareRunes compares two raw RuneX values, which may come from types
// of different X. It reads the bytes directly, so they need no alignment.
func rawCompareRunes(a, b []byte, _, _ int32) int {
	n := max(len(a), len(b))
	for i := 0; i+4 <= n; i += 4 {
		x, y := RuneFill, RuneFill
		if i+4 <= len(a) {
			x = rune(binary.LittleEndian.Uint32(a[i:]))
		}
		if i+4 <= len(b) {
			y = rune(binary.LittleEndian.Uint32(b[i:]))
		}
		if x != y {
			if x < y {
				return -1
			}
			return 1
		}
		if x == RuneFill {
			return 0
		}
	}
	return 0
}

// AppendRawRuneUTF8 appends the UTF-8 text of a RuneX value of any X, given
// as its raw bytes (X code-point slots in native byte order), to buf.
func AppendRawRuneUTF8(buf, raw []byte) []byte {
	for i := 0; i+4 <= len(raw); i += 4 {
		c := rune(binary.NativeEndian.Uint32(raw[i:]))
		if c == RuneFill {
			break
		}
		buf = utf8.AppendRune(buf, c)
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
