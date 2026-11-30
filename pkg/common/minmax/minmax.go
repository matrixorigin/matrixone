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

// Package minmax finds the smallest and largest value of a column.
//
// The kernels are SIMD when the build enables GOEXPERIMENT=simd, as make build
// does: NEON on arm64 and AVX2, which is assumed to be present, on amd64. Other
// builds, and columns too short to gain from a kernel, use the scalar loops.
//
// The package has no cgo dependency, so it can be tested and measured with a
// plain Go toolchain:
//
//	go test ./pkg/common/minmax
//	GOEXPERIMENT=simd go test -bench . ./pkg/common/minmax   # GOAMD64=v3 on amd64
package minmax

import "math/bits"

//go:generate go run mkminmax.go

// IntegerT is every type that orders like its integer representation,
// including the temporal and enum types built on integers.
type IntegerT interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64
}

// FloatT is every native floating-point type.
type FloatT interface {
	~float32 | ~float64
}

// Integer returns the min and max of col, which is not empty.
func Integer[T IntegerT](col []T) (lo, hi T) {
	if lo, hi, ok := integerSIMD(col); ok {
		return lo, hi
	}
	return integerScalar(col)
}

// Float widens the bounds lo and hi with the values of col. NaN is skipped. The
// bounds of no values are lo = +Inf and hi = -Inf. When +0 and -0 tie for a
// bound either may be returned.
func Float[T FloatT](col []T, lo, hi T) (T, T) {
	if lo, hi, ok := floatSIMD(col, lo, hi); ok {
		return lo, hi
	}
	return floatScalar(col, lo, hi)
}

// IntegerValid is Integer over the valid rows of col: row r is valid when bit
// r%64 of valid[r/64] is set. valid has a bit for every row, and no bit set at
// or beyond len(col). ok is false when no row is valid.
func IntegerValid[T IntegerT](col []T, valid []uint64) (lo, hi T, ok bool) {
	for i, w := range valid {
		if w != 0 {
			lo = col[64*i+bits.TrailingZeros64(w)]
			lo, hi = integerValid(col, valid, lo, lo)
			return lo, hi, true
		}
	}
	return
}

// FloatValid is Float over the valid rows of col, as IntegerValid describes.
func FloatValid[T FloatT](col []T, valid []uint64, lo, hi T) (T, T) {
	n := len(col) / 64
	if lo, hi, ok := floatValidSIMD(col[:64*n], valid[:n], lo, hi); ok {
		return floatValidScalar(col[64*n:], valid[n:], lo, hi)
	}
	return floatValidScalar(col, valid, lo, hi)
}

// integerValid widens lo and hi, which are the same valid row of col.
func integerValid[T IntegerT](col []T, valid []uint64, lo, hi T) (T, T) {
	n := len(col) / 64
	if lo, hi, ok := integerValidSIMD(col[:64*n], valid[:n], lo, hi); ok {
		return integerValidScalar(col[64*n:], valid[n:], lo, hi)
	}
	return integerValidScalar(col, valid, lo, hi)
}

// The scalar loops scan whole words without NULLs as a column, and visit the
// set bits of the others.

func integerValidScalar[T IntegerT](col []T, valid []uint64, lo, hi T) (T, T) {
	if narrow[T]() {
		return integerValidScalarWide(col, valid, lo, hi)
	}
	for _, w := range valid {
		rows := col[:min(64, len(col))]
		col = col[len(rows):]
		if bits.OnesCount64(w) == len(rows) {
			l, h := integerScalar(rows)
			lo, hi = min(lo, l), max(hi, h)
			continue
		}
		for ; w != 0; w &= w - 1 {
			value := rows[bits.TrailingZeros64(w)]
			lo, hi = min(lo, value), max(hi, value)
		}
	}
	return lo, hi
}

func floatValidScalar[T FloatT](col []T, valid []uint64, lo, hi T) (T, T) {
	for _, w := range valid {
		rows := col[:min(64, len(col))]
		col = col[len(rows):]
		if bits.OnesCount64(w) == len(rows) {
			lo, hi = floatScalar(rows, lo, hi)
			continue
		}
		for ; w != 0; w &= w - 1 {
			value := rows[bits.TrailingZeros64(w)]
			if value < lo {
				lo = value
			}
			if value > hi {
				hi = value
			}
		}
	}
	return lo, hi
}

// integerScalar uses two accumulators, each taking a pair of values, to shorten
// the serial min/max dependency.
func integerScalar[T IntegerT](col []T) (T, T) {
	if narrow[T]() {
		return integerScalarWide(col)
	}
	lo0, hi0 := col[0], col[0]
	lo1, hi1 := lo0, hi0
	for ; len(col) >= 4; col = col[4:] {
		a, b, c, d := col[0], col[1], col[2], col[3]
		lo0, hi0 = min(lo0, min(a, b)), max(hi0, max(a, b))
		lo1, hi1 = min(lo1, min(c, d)), max(hi1, max(c, d))
	}
	for _, value := range col {
		lo0, hi0 = min(lo0, value), max(hi0, value)
	}
	return min(lo0, lo1), max(hi0, hi1)
}

// narrow reports whether T is one byte wide. Go compiles min and max of a
// one-byte integer to branches, as amd64 has no 8-bit conditional move, and
// random bytes mispredict them; the Wide loops compare int32 copies instead,
// whose order is the same.
func narrow[T IntegerT]() bool {
	// 256 truncates to 0 only in a one-byte T; the compiler folds this.
	var x uint16 = 256
	return T(x) == 0
}

// integerScalarWide is integerScalar on int32 copies of the values.
func integerScalarWide[T IntegerT](col []T) (T, T) {
	lo0, hi0 := int32(col[0]), int32(col[0])
	lo1, hi1 := lo0, hi0
	for ; len(col) >= 4; col = col[4:] {
		a, b, c, d := int32(col[0]), int32(col[1]), int32(col[2]), int32(col[3])
		lo0, hi0 = min(lo0, min(a, b)), max(hi0, max(a, b))
		lo1, hi1 = min(lo1, min(c, d)), max(hi1, max(c, d))
	}
	for _, value := range col {
		lo0, hi0 = min(lo0, int32(value)), max(hi0, int32(value))
	}
	return T(min(lo0, lo1)), T(max(hi0, hi1))
}

// integerValidScalarWide is integerValidScalar on int32 copies of the values.
func integerValidScalarWide[T IntegerT](col []T, valid []uint64, lo, hi T) (T, T) {
	l32, h32 := int32(lo), int32(hi)
	for _, w := range valid {
		rows := col[:min(64, len(col))]
		col = col[len(rows):]
		if bits.OnesCount64(w) == len(rows) {
			l, h := integerScalarWide(rows)
			l32, h32 = min(l32, int32(l)), max(h32, int32(h))
			continue
		}
		for ; w != 0; w &= w - 1 {
			value := int32(rows[bits.TrailingZeros64(w)])
			l32, h32 = min(l32, value), max(h32, value)
		}
	}
	return T(l32), T(h32)
}

// floatScalar relies on comparisons with NaN being false, so that NaN never
// replaces an accumulator; the builtin min and max would propagate it.
func floatScalar[T FloatT](col []T, lo, hi T) (T, T) {
	lo0, lo1, lo2, lo3 := lo, lo, lo, lo
	hi0, hi1, hi2, hi3 := hi, hi, hi, hi
	for len(col) >= 4 {
		a, b, c, d := col[0], col[1], col[2], col[3]
		if a < lo0 {
			lo0 = a
		}
		if a > hi0 {
			hi0 = a
		}
		if b < lo1 {
			lo1 = b
		}
		if b > hi1 {
			hi1 = b
		}
		if c < lo2 {
			lo2 = c
		}
		if c > hi2 {
			hi2 = c
		}
		if d < lo3 {
			lo3 = d
		}
		if d > hi3 {
			hi3 = d
		}
		col = col[4:]
	}
	lo, hi = lo0, hi0
	for _, l := range [...]T{lo1, lo2, lo3} {
		if l < lo {
			lo = l
		}
	}
	for _, h := range [...]T{hi1, hi2, hi3} {
		if h > hi {
			hi = h
		}
	}
	for _, value := range col {
		if value < lo {
			lo = value
		}
		if value > hi {
			hi = value
		}
	}
	return lo, hi
}
