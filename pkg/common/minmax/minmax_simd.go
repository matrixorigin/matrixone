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

import "unsafe"

// integerSIMD runs the kernel of T's representation. ok is false when col is
// too short for the kernel.
func integerSIMD[T IntegerT](col []T) (lo, hi T, ok bool) {
	var zero T
	signed := zero-1 < zero
	switch unsafe.Sizeof(zero) {
	case 1:
		if signed {
			l, h, ok := int8SIMD(cast[int8](col))
			return T(l), T(h), ok
		}
		l, h, ok := uint8SIMD(cast[uint8](col))
		return T(l), T(h), ok
	case 2:
		if signed {
			l, h, ok := int16SIMD(cast[int16](col))
			return T(l), T(h), ok
		}
		l, h, ok := uint16SIMD(cast[uint16](col))
		return T(l), T(h), ok
	case 4:
		if signed {
			l, h, ok := int32SIMD(cast[int32](col))
			return T(l), T(h), ok
		}
		l, h, ok := uint32SIMD(cast[uint32](col))
		return T(l), T(h), ok
	default:
		if signed {
			l, h, ok := int64SIMD(cast[int64](col))
			return T(l), T(h), ok
		}
		l, h, ok := uint64SIMD(cast[uint64](col))
		return T(l), T(h), ok
	}
}

func floatSIMD[T FloatT](col []T, lo, hi T) (T, T, bool) {
	if unsafe.Sizeof(lo) == 4 {
		l, h, ok := float32SIMD(cast[float32](col), float32(lo), float32(hi))
		return T(l), T(h), ok
	}
	l, h, ok := float64SIMD(cast[float64](col), float64(lo), float64(hi))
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
	switch unsafe.Sizeof(lo) {
	case 1:
		if signed {
			l, h := int8ValidSIMD(cast[int8](col), valid, int8(lo), int8(hi))
			return T(l), T(h), true
		}
		l, h := uint8ValidSIMD(cast[uint8](col), valid, uint8(lo), uint8(hi))
		return T(l), T(h), true
	case 2:
		if signed {
			l, h := int16ValidSIMD(cast[int16](col), valid, int16(lo), int16(hi))
			return T(l), T(h), true
		}
		l, h := uint16ValidSIMD(cast[uint16](col), valid, uint16(lo), uint16(hi))
		return T(l), T(h), true
	case 4:
		if signed {
			l, h := int32ValidSIMD(cast[int32](col), valid, int32(lo), int32(hi))
			return T(l), T(h), true
		}
		l, h := uint32ValidSIMD(cast[uint32](col), valid, uint32(lo), uint32(hi))
		return T(l), T(h), true
	default:
		if signed {
			l, h := int64ValidSIMD(cast[int64](col), valid, int64(lo), int64(hi))
			return T(l), T(h), true
		}
		l, h := uint64ValidSIMD(cast[uint64](col), valid, uint64(lo), uint64(hi))
		return T(l), T(h), true
	}
}

func floatValidSIMD[T FloatT](col []T, valid []uint64, lo, hi T) (_, _ T, ok bool) {
	if len(valid) == 0 {
		return
	}
	if unsafe.Sizeof(lo) == 4 {
		l, h := float32ValidSIMD(cast[float32](col), valid, float32(lo), float32(hi))
		return T(l), T(h), true
	}
	l, h := float64ValidSIMD(cast[float64](col), valid, float64(lo), float64(hi))
	return T(l), T(h), true
}

// cast views col as its underlying type; From and To have the same size.
func cast[To, From any](col []From) []To {
	return unsafe.Slice((*To)(unsafe.Pointer(unsafe.SliceData(col))), len(col))
}
