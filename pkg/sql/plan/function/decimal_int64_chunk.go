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

package function

import (
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// DecimalInt64Chunk applies op (PLUS, MINUS or MULTI) to decimal
// coefficients held as int64, row i of x and y giving row i of dst. The
// operands share a scale for PLUS and MINUS; MULTI's result scale is the sum
// of theirs, so no row is rescaled. xm and ym are -1 for a row-aligned
// operand and 0 for a one-element constant.
//
// It is the fast path of a decimal expression whose declared type may be
// wider: every result is checked, and the return value is nonzero when any
// row's exact result does not fit int64, in which case dst is unspecified
// and the caller evaluates those rows in the declared types instead.
func DecimalInt64Chunk(op int32, x, y, dst []int64, xm, ym int) uint64 {
	// Separate loops per operand shape: indexing through the masks keeps
	// bounds checks and an AND in the loop, a third of its cost.
	switch {
	case xm != 0 && ym != 0:
		return int64ChunkVV(op, x, y, dst)
	case ym == 0 && xm != 0:
		return int64ChunkVC(op, x, y[0], dst)
	case xm == 0 && ym != 0:
		if op == MINUS {
			return int64ChunkCV(x[0], y, dst)
		}
		// PLUS and MULTI commute.
		return int64ChunkVC(op, y, x[0], dst)
	default: // two constants
		if len(dst) == 0 {
			return 0
		}
		bad := int64ChunkVC(op, x[:1], y[0], dst[:1])
		for i := 1; i < len(dst); i++ {
			dst[i] = dst[0]
		}
		return bad
	}
}

// mulFits returns the low word of a*b, and nonzero when the product does
// not fit int64: that is when its signed high word (the unsigned one, less b
// when a is negative and less a when b is) is not the low word's sign
// extension.
func mulFits(a, b int64) (int64, uint64) {
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	hi -= uint64(a>>63) & uint64(b)
	hi -= uint64(b>>63) & uint64(a)
	return int64(lo), hi ^ uint64(int64(lo)>>63)
}

func int64ChunkVV(op int32, x, y, dst []int64) uint64 {
	// Size the operands here so the compiler can prove the loop indexes
	// are in bounds even when this function is not inlined.
	x, y = x[:len(dst)], y[:len(dst)]
	var bad uint64
	switch op {
	case PLUS:
		for i := range dst {
			a, b := x[i], y[i]
			t := a + b
			bad |= uint64((a ^ t) & (b ^ t))
			dst[i] = t
		}
		return bad >> 63
	case MINUS:
		for i := range dst {
			a, b := x[i], y[i]
			t := a - b
			bad |= uint64((a ^ b) & (a ^ t))
			dst[i] = t
		}
		return bad >> 63
	case MULTI:
		// Combine four overflow flags per iteration. Keep the stores in
		// row order, including when dst aliases an operand.
		i := 0
		for ; i <= len(dst)-4; i += 4 {
			var b0, b1, b2, b3 uint64
			dst[i], b0 = mulFits(x[i], y[i])
			dst[i+1], b1 = mulFits(x[i+1], y[i+1])
			dst[i+2], b2 = mulFits(x[i+2], y[i+2])
			dst[i+3], b3 = mulFits(x[i+3], y[i+3])
			bad |= b0 | b1 | b2 | b3
		}
		for ; i < len(dst); i++ {
			t, b := mulFits(x[i], y[i])
			bad |= b
			dst[i] = t
		}
		return bad
	}
	return 1
}

// DecimalInt64MulDictChunk multiplies x by the coefficients indexed by
// codes. As in DecimalInt64Chunk, a nonzero result requires replay in the
// declared types. The read-only table must be separate from dst.
func DecimalInt64MulDictChunk(x []int64, table *[256]int64, codes []uint8, dst []int64) uint64 {
	x, codes = x[:len(dst)], codes[:len(dst)]
	var bad uint64
	// Combine four overflow flags per iteration. Keep the stores in
	// row order, including when dst aliases x.
	i := 0
	for ; i <= len(dst)-4; i += 4 {
		var b0, b1, b2, b3 uint64
		dst[i], b0 = mulFits(x[i], table[codes[i]])
		dst[i+1], b1 = mulFits(x[i+1], table[codes[i+1]])
		dst[i+2], b2 = mulFits(x[i+2], table[codes[i+2]])
		dst[i+3], b3 = mulFits(x[i+3], table[codes[i+3]])
		bad |= b0 | b1 | b2 | b3
	}
	for ; i < len(dst); i++ {
		t, b := mulFits(x[i], table[codes[i]])
		bad |= b
		dst[i] = t
	}
	return bad
}

func int64ChunkVC(op int32, x []int64, b int64, dst []int64) uint64 {
	x = x[:len(dst)]
	var bad uint64
	switch op {
	case PLUS:
		for i := range dst {
			a := x[i]
			t := a + b
			bad |= uint64((a ^ t) & (b ^ t))
			dst[i] = t
		}
		return bad >> 63
	case MINUS:
		for i := range dst {
			a := x[i]
			t := a - b
			bad |= uint64((a ^ b) & (a ^ t))
			dst[i] = t
		}
		return bad >> 63
	case MULTI:
		for i := range dst {
			t, o := mulFits(x[i], b)
			bad |= o
			dst[i] = t
		}
		return bad
	}
	return 1
}

// int64ChunkCV is a - y[i], the one shape that does not commute.
func int64ChunkCV(a int64, y, dst []int64) uint64 {
	y = y[:len(dst)]
	var bad uint64
	for i := range dst {
		b := y[i]
		t := a - b
		bad |= uint64((a ^ b) & (a ^ t))
		dst[i] = t
	}
	return bad >> 63
}

// WidenInt64Chunk stores src, decimal coefficients at out's scale, at rows
// offset.. of out, a Decimal64, Decimal128 or Decimal256 vector, sign
// extending each to out's representation. It reports false, writing nothing,
// for any other type.
func WidenInt64Chunk(src []int64, out *vector.Vector, offset int) bool {
	switch out.GetType().Oid {
	case types.T_decimal64:
		dst := vector.MustFixedColNoTypeCheck[types.Decimal64](out)[offset : offset+len(src)]
		for i, v := range src {
			dst[i] = types.Decimal64(v)
		}
	case types.T_decimal128:
		dst := vector.MustFixedColNoTypeCheck[types.Decimal128](out)[offset : offset+len(src)]
		for i, v := range src {
			dst[i] = types.Decimal128{B0_63: uint64(v), B64_127: uint64(v >> 63)}
		}
	case types.T_decimal256:
		dst := vector.MustFixedColNoTypeCheck[types.Decimal256](out)[offset : offset+len(src)]
		for i, v := range src {
			e := uint64(v >> 63)
			dst[i] = types.Decimal256{B0_63: uint64(v), B64_127: e, B128_191: e, B192_255: e}
		}
	default:
		return false
	}
	return true
}

// NarrowDecimal128Chunk stores the coefficients of src in dst, which has
// src's length, and reports whether every one fits int64: whether each
// value's high word is the sign extension of its low word. When it reports
// false, dst is unspecified.
func NarrowDecimal128Chunk(src []types.Decimal128, dst []int64) bool {
	var bad uint64
	src = src[:len(dst)]
	for i := range dst {
		v := src[i]
		lo := int64(v.B0_63)
		bad |= v.B64_127 ^ uint64(lo>>63)
		dst[i] = lo
	}
	return bad == 0
}

// NarrowDecimal256Chunk is NarrowDecimal128Chunk for Decimal256 values.
func NarrowDecimal256Chunk(src []types.Decimal256, dst []int64) bool {
	var bad uint64
	src = src[:len(dst)]
	for i := range dst {
		v := src[i]
		lo := int64(v.B0_63)
		e := uint64(lo >> 63)
		bad |= (v.B64_127 ^ e) | (v.B128_191 ^ e) | (v.B192_255 ^ e)
		dst[i] = lo
	}
	return bad == 0
}
