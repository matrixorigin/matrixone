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
	"encoding/binary"
	"math"
	"math/bits"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/util"
)

// The differential tests compare Integer, Float, IntegerValid and FloatValid,
// whichever kernels the build has, with plain loops, on random lengths, valid
// masks and bit patterns. FuzzMinMax does the same on fuzzer input.

func refInteger[T IntegerT](col []T, valid []uint64) (lo, hi T, ok bool) {
	for row, v := range col {
		if valid != nil && valid[row/64]>>(row%64)&1 == 0 {
			continue
		}
		if !ok || v < lo {
			lo = v
		}
		if !ok || v > hi {
			hi = v
		}
		ok = true
	}
	return
}

func refFloat[T FloatT](col []T, valid []uint64, lo, hi T) (T, T) {
	for row, v := range col {
		if valid != nil && valid[row/64]>>(row%64)&1 == 0 || v != v {
			continue
		}
		if v < lo {
			lo = v
		}
		if v > hi {
			hi = v
		}
	}
	return lo, hi
}

// sameFloat reports whether a and b are the same bound. +0 and -0 tie, as
// Float documents.
func sameFloat[T FloatT](a, b T) bool {
	return a == b || a != a && b != b
}

// intBits is the T of the low bits of x.
func intBits[T IntegerT](x uint64) T { return T(x) }

// floatBits is the T whose bits are the low bits of x.
func floatBits[T FloatT](x uint64) T {
	if util.UnsafeSizeOf[T]() == 4 {
		return T(math.Float32frombits(uint32(x)))
	}
	return T(math.Float64frombits(x))
}

// randomMask sets an exact random number of rows per word, or whole runs, and
// no bit at or beyond n.
func randomMask(r *rand.Rand, n int) []uint64 {
	valid := make([]uint64, (n+63)/64)
	for w := range valid {
		switch r.Intn(4) {
		case 0:
			valid[w] = 0
		case 1:
			valid[w] = math.MaxUint64
		case 2:
			lo, hi := r.Intn(64), r.Intn(65)
			for b := lo; b < hi; b++ {
				valid[w] |= 1 << uint(b)
			}
		default:
			k := r.Intn(65)
			for bits.OnesCount64(valid[w]) < k {
				valid[w] |= 1 << uint(r.Intn(64))
			}
		}
	}
	if n%64 != 0 {
		valid[len(valid)-1] &= 1<<uint(n%64) - 1
	}
	return valid
}

func randomInts[T IntegerT](r *rand.Rand, n int, extremes []T) []T {
	col := make([]T, n)
	for i := range col {
		if r.Intn(8) == 0 {
			col[i] = extremes[r.Intn(len(extremes))]
		} else {
			col[i] = intBits[T](r.Uint64())
		}
	}
	return col
}

func randomFloats[T FloatT](r *rand.Rand, n int, specials []T) []T {
	col := make([]T, n)
	for i := range col {
		switch r.Intn(4) {
		case 0:
			col[i] = specials[r.Intn(len(specials))]
		case 1:
			col[i] = floatBits[T](r.Uint64()) // any NaN, subnormal or sign
		default:
			col[i] = T(r.NormFloat64() * 1e3)
		}
	}
	return col
}

func checkInteger[T IntegerT](t *testing.T, col []T, valid []uint64) {
	t.Helper()
	if len(col) > 0 {
		wl, wh, _ := refInteger(col, nil)
		if gl, gh := Integer(col); gl != wl || gh != wh {
			t.Fatalf("Integer %T n=%d: got %v, %v, want %v, %v", col, len(col), gl, gh, wl, wh)
		}
	}
	wl, wh, wok := refInteger(col, valid)
	gl, gh, gok := IntegerValid(col, valid)
	if gok != wok || wok && (gl != wl || gh != wh) {
		t.Fatalf("IntegerValid %T n=%d: got %v, %v, %v, want %v, %v, %v, valid %x",
			col, len(col), gl, gh, gok, wl, wh, wok, valid)
	}
}

func checkFloat[T FloatT](t *testing.T, col []T, valid []uint64, lo, hi T) {
	t.Helper()
	wl, wh := refFloat(col, nil, lo, hi)
	if gl, gh := Float(col, lo, hi); !sameFloat(gl, wl) || !sameFloat(gh, wh) {
		t.Fatalf("Float %T n=%d from %v, %v: got %v, %v, want %v, %v", col, len(col), lo, hi, gl, gh, wl, wh)
	}
	wl, wh = refFloat(col, valid, lo, hi)
	if gl, gh := FloatValid(col, valid, lo, hi); !sameFloat(gl, wl) || !sameFloat(gh, wh) {
		t.Fatalf("FloatValid %T n=%d from %v, %v: got %v, %v, want %v, %v, valid %x",
			col, len(col), lo, hi, gl, gh, wl, wh, valid)
	}
}

func diffInteger[T IntegerT](t *testing.T, extremes ...T) {
	r := rand.New(rand.NewSource(33463))
	for range 300 {
		n := r.Intn(700)
		checkInteger(t, randomInts(r, n, extremes), randomMask(r, n))
	}
}

func diffFloat[T FloatT](t *testing.T, specials ...T) {
	r := rand.New(rand.NewSource(33463))
	inf := T(math.Inf(1))
	for range 300 {
		n := r.Intn(700)
		col, valid := randomFloats(r, n, specials), randomMask(r, n)
		checkFloat(t, col, valid, inf, -inf)
		a, b := T(r.NormFloat64()), T(r.NormFloat64())
		checkFloat(t, col, valid, min(a, b), max(a, b))
	}
}

func TestIntegerDifferential(t *testing.T) {
	diffInteger[int8](t, math.MinInt8, math.MaxInt8, 0, -1)
	diffInteger[int16](t, math.MinInt16, math.MaxInt16, 0, -1)
	diffInteger[int32](t, math.MinInt32, math.MaxInt32, 0, -1)
	diffInteger[int64](t, math.MinInt64, math.MaxInt64, 0, -1)
	diffInteger[uint8](t, 0, math.MaxUint8, 1<<7)
	diffInteger[uint16](t, 0, math.MaxUint16, 1<<15)
	diffInteger[uint32](t, 0, math.MaxUint32, 1<<31)
	diffInteger[uint64](t, 0, math.MaxUint64, 1<<63)
	diffInteger[date](t, math.MinInt32, math.MaxInt32, 0)
}

func TestFloatDifferential(t *testing.T) {
	diffFloat(t, float32(math.NaN()), math.Float32frombits(0xffc00001), math.Float32frombits(0x7f800001),
		float32(math.Copysign(0, -1)), 0, float32(math.Inf(1)), float32(math.Inf(-1)),
		math.MaxFloat32, -math.MaxFloat32, math.SmallestNonzeroFloat32, -math.SmallestNonzeroFloat32)
	diffFloat(t, math.NaN(), math.Float64frombits(0xfff8000000000001), math.Float64frombits(0x7ff0000000000001),
		math.Copysign(0, -1), 0, math.Inf(1), math.Inf(-1),
		math.MaxFloat64, -math.MaxFloat64, math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64)
}

// fuzzColumn splits data into a column of T, made by of from each element's
// little-endian bytes, and a valid mask over it. The low bits of full make
// every even and every odd word all valid, which mask bytes seldom do by
// chance.
func fuzzColumn[T IntegerT | FloatT](data []byte, full uint8, of func(uint64) T) ([]T, []uint64) {
	size := int(util.UnsafeSizeOf[T]())
	n := len(data) / (size + 1) // one mask byte per 8 rows is plenty
	col := make([]T, n)
	for i := range col {
		var buf [8]byte
		copy(buf[:], data[i*size:(i+1)*size])
		col[i] = of(binary.LittleEndian.Uint64(buf[:]))
	}
	masks := data[n*size:]
	valid := make([]uint64, (n+63)/64)
	for row := range n {
		if full>>(row/64%2)&1 == 1 || len(masks) > 0 && masks[row/8%len(masks)]>>(row%8)&1 == 1 {
			valid[row/64] |= 1 << (row % 64)
		}
	}
	return col, valid
}

func FuzzMinMax(f *testing.F) {
	f.Add(uint8(0), []byte{1, 2, 3, 0xff})
	f.Add(uint8(8), make([]byte, 600))
	f.Add(uint8(9), []byte{0, 0, 0xc0, 0x7f, 0, 0, 0x80, 0xff, 0xff})
	seed := make([]byte, 2000)
	rand.New(rand.NewSource(1)).Read(seed)
	for k := range uint8(40) { // each type with each value of full
		f.Add(k, seed)
	}
	f.Fuzz(func(t *testing.T, kind uint8, data []byte) {
		full := kind / 10
		switch kind % 10 {
		case 0:
			col, valid := fuzzColumn(data, full, intBits[int8])
			checkInteger(t, col, valid)
		case 1:
			col, valid := fuzzColumn(data, full, intBits[int16])
			checkInteger(t, col, valid)
		case 2:
			col, valid := fuzzColumn(data, full, intBits[int32])
			checkInteger(t, col, valid)
		case 3:
			col, valid := fuzzColumn(data, full, intBits[int64])
			checkInteger(t, col, valid)
		case 4:
			col, valid := fuzzColumn(data, full, intBits[uint8])
			checkInteger(t, col, valid)
		case 5:
			col, valid := fuzzColumn(data, full, intBits[uint16])
			checkInteger(t, col, valid)
		case 6:
			col, valid := fuzzColumn(data, full, intBits[uint32])
			checkInteger(t, col, valid)
		case 7:
			col, valid := fuzzColumn(data, full, intBits[uint64])
			checkInteger(t, col, valid)
		case 8:
			col, valid := fuzzColumn(data, full, floatBits[float32])
			checkFloat(t, col, valid, float32(math.Inf(1)), float32(math.Inf(-1)))
		case 9:
			col, valid := fuzzColumn(data, full, floatBits[float64])
			checkFloat(t, col, valid, math.Inf(1), math.Inf(-1))
		}
	})
}
