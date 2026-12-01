//go:build (amd64 || arm64) && go1.27 && goexperiment.simd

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

package minmax

import (
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/util"
)

// integerSIMD runs the kernel of T's representation. ok is false when col is
// too short for the kernel.
func integerSIMD[T IntegerT](col []T) (lo, hi T, ok bool) {
	var zero T
	signed := zero-1 < zero
	switch util.UnsafeSizeOf[T]() {
	case 1:
		if signed {
			l, h, ok := int8SIMD(util.UnsafeSliceCast[int8](col))
			return T(l), T(h), ok
		}
		l, h, ok := uint8SIMD(util.UnsafeSliceCast[uint8](col))
		return T(l), T(h), ok
	case 2:
		if signed {
			l, h, ok := int16SIMD(util.UnsafeSliceCast[int16](col))
			return T(l), T(h), ok
		}
		l, h, ok := uint16SIMD(util.UnsafeSliceCast[uint16](col))
		return T(l), T(h), ok
	case 4:
		if signed {
			l, h, ok := int32SIMD(util.UnsafeSliceCast[int32](col))
			return T(l), T(h), ok
		}
		l, h, ok := uint32SIMD(util.UnsafeSliceCast[uint32](col))
		return T(l), T(h), ok
	default:
		if signed {
			l, h, ok := int64SIMD(util.UnsafeSliceCast[int64](col))
			return T(l), T(h), ok
		}
		l, h, ok := uint64SIMD(util.UnsafeSliceCast[uint64](col))
		return T(l), T(h), ok
	}
}

func floatSIMD[T FloatT](col []T, lo, hi T) (T, T, bool) {
	if util.UnsafeSizeOf[T]() == 4 {
		l, h, ok := float32SIMD(util.UnsafeSliceCast[float32](col), float32(lo), float32(hi))
		return T(l), T(h), ok
	}
	l, h, ok := float64SIMD(util.UnsafeSliceCast[float64](col), float64(lo), float64(hi))
	return T(l), T(h), ok
}

// integerValidSIMD widens lo and hi, which are the same valid row of the
// column, with the valid rows of col. col has 64 rows per word of valid. ok is
// false when col is empty.
func integerValidSIMD[T IntegerT](col []T, valid []uint64, lo, hi T) (_, _ T, ok bool) {
	if len(valid) == 0 {
		return
	}
	signed := ^T(0) < 0
	switch util.UnsafeSizeOf[T]() {
	case 1:
		if signed {
			l, h := int8ValidSIMD(util.UnsafeSliceCast[int8](col), valid, int8(lo), int8(hi))
			return T(l), T(h), true
		}
		l, h := uint8ValidSIMD(util.UnsafeSliceCast[uint8](col), valid, uint8(lo), uint8(hi))
		return T(l), T(h), true
	case 2:
		if signed {
			l, h := int16ValidSIMD(util.UnsafeSliceCast[int16](col), valid, int16(lo), int16(hi))
			return T(l), T(h), true
		}
		l, h := uint16ValidSIMD(util.UnsafeSliceCast[uint16](col), valid, uint16(lo), uint16(hi))
		return T(l), T(h), true
	case 4:
		if signed {
			l, h := int32ValidSIMD(util.UnsafeSliceCast[int32](col), valid, int32(lo), int32(hi))
			return T(l), T(h), true
		}
		l, h := uint32ValidSIMD(util.UnsafeSliceCast[uint32](col), valid, uint32(lo), uint32(hi))
		return T(l), T(h), true
	default:
		if signed {
			l, h := int64ValidSIMD(util.UnsafeSliceCast[int64](col), valid, int64(lo), int64(hi))
			return T(l), T(h), true
		}
		l, h := uint64ValidSIMD(util.UnsafeSliceCast[uint64](col), valid, uint64(lo), uint64(hi))
		return T(l), T(h), true
	}
}

func floatValidSIMD[T FloatT](col []T, valid []uint64, lo, hi T) (_, _ T, ok bool) {
	if len(valid) == 0 {
		return
	}
	below := scalarBelow64
	if util.UnsafeSizeOf[T]() == 4 {
		below = scalarBelow32
	}
	if below > 0 && mostlyNull(valid, len(col)*below/100) {
		// The scalar loop is faster on a mostly NULL column.
		return
	}
	if util.UnsafeSizeOf[T]() == 4 {
		l, h := float32ValidSIMD(util.UnsafeSliceCast[float32](col), valid, float32(lo), float32(hi))
		return T(l), T(h), true
	}
	l, h := float64ValidSIMD(util.UnsafeSliceCast[float64](col), valid, float64(lo), float64(hi))
	return T(l), T(h), true
}

// mostlyNull reports whether valid has fewer than need rows set. It stops
// counting once there are enough, so a dense column costs a few words.
func mostlyNull(valid []uint64, need int) bool {
	rows := 0
	for ; len(valid) >= 4; valid = valid[4:] {
		rows += bits.OnesCount64(valid[0]) + bits.OnesCount64(valid[1]) +
			bits.OnesCount64(valid[2]) + bits.OnesCount64(valid[3])
		if rows >= need {
			return false
		}
	}
	for _, w := range valid {
		rows += bits.OnesCount64(w)
	}
	return rows < need
}
