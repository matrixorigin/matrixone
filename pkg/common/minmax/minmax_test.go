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
	"fmt"
	"math"
	"math/rand"
	"testing"
)

// longest covers every tail of the widest loop, 4 vectors of 32 int8.
const longest = 2*4*32 + 33

type date int32

func TestInteger(t *testing.T) {
	testInteger[int8](t, math.MinInt8, math.MaxInt8)
	testInteger[int16](t, math.MinInt16, math.MaxInt16)
	testInteger[int32](t, math.MinInt32, math.MaxInt32)
	testInteger[int64](t, math.MinInt64, math.MaxInt64)
	testInteger[uint8](t, 0, math.MaxUint8)
	testInteger[uint16](t, 0, math.MaxUint16)
	testInteger[uint32](t, 0, math.MaxUint32)
	testInteger[uint64](t, 0, math.MaxUint64)
	testInteger[date](t, math.MinInt32, math.MaxInt32)
}

func testInteger[T IntegerT](t *testing.T, lowest, highest T) {
	t.Run(fmt.Sprintf("%T", lowest), func(t *testing.T) {
		r := rand.New(rand.NewSource(1))
		check := func(col []T) {
			t.Helper()
			wantLo, wantHi := col[0], col[0]
			for _, v := range col {
				wantLo, wantHi = min(wantLo, v), max(wantHi, v)
			}
			if lo, hi := Integer(col); lo != wantLo || hi != wantHi {
				t.Fatalf("n=%d: got %v, %v, want %v, %v in %v", len(col), lo, hi, wantLo, wantHi, col)
			}
		}
		// A column of one value, with a single smaller and larger value at each
		// position: every lane of every load must reach the result. The rows
		// around the column hold extremes that must not.
		mid := lowest/2 + highest/2
		for n := 1; n <= longest; n++ {
			buf := make([]T, n+2)
			for i := range buf {
				buf[i] = mid
			}
			buf[0], buf[n+1] = lowest, highest
			col := buf[1 : n+1 : n+1]
			check(col)
			for i := range col {
				col[i] = lowest
				check(col)
				col[i] = highest
				check(col)
				col[i] = mid - 1
				check(col)
				col[i] = mid + 1
				check(col)
				col[i] = mid
			}
			for i := range col {
				col[i] = T(r.Uint64())
			}
			check(col)
		}
		for _, same := range []T{lowest, highest, 0, mid} {
			col := make([]T, 100)
			for i := range col {
				col[i] = same
			}
			check(col)
		}
	})
}

func TestFloat(t *testing.T) {
	testFloat[float32](t)
	testFloat[float64](t)
}

func testFloat[T FloatT](t *testing.T) {
	inf, nan := T(math.Inf(1)), T(math.NaN())
	t.Run(fmt.Sprintf("%T", inf), func(t *testing.T) {
		r := rand.New(rand.NewSource(1))
		check := func(col []T, fromLo, fromHi T) {
			t.Helper()
			wantLo, wantHi := fromLo, fromHi
			for _, v := range col {
				if v < wantLo {
					wantLo = v
				}
				if v > wantHi {
					wantHi = v
				}
			}
			// == equates +0 and -0; a NaN bound fails.
			if lo, hi := Float(col, fromLo, fromHi); lo != wantLo || hi != wantHi {
				t.Fatalf("n=%d: got %v, %v, want %v, %v in %v", len(col), lo, hi, wantLo, wantHi, col)
			}
		}
		for n := 0; n <= longest; n++ {
			buf := make([]T, n+2)
			buf[0], buf[n+1] = -inf, inf
			col := buf[1 : n+1 : n+1]
			fill := func(f func(i int) T) {
				for i := range col {
					col[i] = f(i)
				}
				check(col, inf, -inf)
				check(col, -1, 1)   // bounds that already cover some values
				check(col, -10, 10) // and all of them
			}
			fill(func(int) T { return nan })
			fill(func(int) T { return inf })
			fill(func(int) T { return -inf })
			fill(func(i int) T { return T(math.Copysign(0, float64(i%2)-1)) })
			fill(func(int) T { return T(r.NormFloat64()) })
			fill(func(int) T {
				if r.Intn(2) == 0 {
					return nan
				}
				return T(r.NormFloat64())
			})
			// One number among NaN, and one NaN, infinity or extreme among
			// numbers, at each position.
			for at := range col {
				fill(func(i int) T {
					if i == at {
						return 5
					}
					return nan
				})
				for _, x := range []T{nan, -nan, inf, -inf, 7, -7} {
					fill(func(i int) T {
						if i == at {
							return x
						}
						return 0.5
					})
				}
			}
		}
	})
}

func BenchmarkMinMax(b *testing.B) {
	for _, n := range []int{8, 16, 32, 64, 128, 1024, 8192} {
		benchInteger[int8](b, n)
		benchInteger[int16](b, n)
		benchInteger[int32](b, n)
		benchInteger[int64](b, n)
		benchInteger[uint8](b, n)
		benchInteger[uint16](b, n)
		benchInteger[uint32](b, n)
		benchInteger[uint64](b, n)
		benchFloat[float32](b, n)
		benchFloat[float64](b, n)
	}
}

// Each benchmark runs the scalar loop too, so that one SIMD build compares both.

func benchInteger[T IntegerT](b *testing.B, n int) {
	r := rand.New(rand.NewSource(1))
	col := make([]T, n)
	for i := range col {
		col[i] = T(r.Uint64())
	}
	var lo, hi T
	b.Run(fmt.Sprintf("%T/%d/scalar", lo, n), func(b *testing.B) {
		for b.Loop() {
			lo, hi = integerScalar(col)
		}
	})
	b.Run(fmt.Sprintf("%T/%d/default", lo, n), func(b *testing.B) {
		for b.Loop() {
			lo, hi = Integer(col)
		}
	})
	_, _ = lo, hi
}

func benchFloat[T FloatT](b *testing.B, n int) {
	r := rand.New(rand.NewSource(1))
	col := make([]T, n)
	for i := range col {
		col[i] = T(r.NormFloat64())
	}
	inf := T(math.Inf(1))
	var lo, hi T
	b.Run(fmt.Sprintf("%T/%d/scalar", lo, n), func(b *testing.B) {
		for b.Loop() {
			lo, hi = floatScalar(col, inf, -inf)
		}
	})
	b.Run(fmt.Sprintf("%T/%d/default", lo, n), func(b *testing.B) {
		for b.Loop() {
			lo, hi = Float(col, inf, -inf)
		}
	})
	_, _ = lo, hi
}
