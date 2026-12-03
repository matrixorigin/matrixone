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
		check := func(col []T, wantLo, wantHi T) {
			if lo, hi := Integer(col); lo != wantLo || hi != wantHi {
				// The helper runs for every lane; register it only when reporting a failure.
				t.Helper()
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
			check(col, mid, mid)
			for i := range col {
				for _, value := range []T{lowest, highest, mid - 1, mid + 1} {
					col[i] = value
					wantLo, wantHi := value, value
					if n > 1 {
						wantLo, wantHi = min(mid, value), max(mid, value)
					}
					check(col, wantLo, wantHi)
				}
				col[i] = mid
			}
			for i := range col {
				col[i] = T(r.Uint64())
			}
			wantLo, wantHi := col[0], col[0]
			for _, value := range col {
				wantLo, wantHi = min(wantLo, value), max(wantHi, value)
			}
			check(col, wantLo, wantHi)
		}
		for _, same := range []T{lowest, highest, 0, mid} {
			col := make([]T, 100)
			for i := range col {
				col[i] = same
			}
			check(col, same, same)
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
		check := func(col []T) {
			refLo, refHi := inf, -inf
			for _, v := range col {
				if v < refLo {
					refLo = v
				}
				if v > refHi {
					refHi = v
				}
			}
			for _, from := range []T{inf, -1, -10} {
				wantLo, wantHi := from, -from
				if refLo < wantLo {
					wantLo = refLo
				}
				if refHi > wantHi {
					wantHi = refHi
				}
				// == equates +0 and -0; a NaN bound fails.
				if lo, hi := Float(col, from, -from); lo != wantLo || hi != wantHi {
					t.Helper()
					t.Fatalf("n=%d, bounds=%v,%v: got %v, %v, want %v, %v in %v", len(col), from, -from, lo, hi, wantLo, wantHi, col)
				}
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
				check(col)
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
			// One number among NaNs at each position. Reuse the same buffer
			// while restoring its original contents between cases.
			for i := range col {
				col[i] = nan
			}
			for at := range col {
				col[at] = 5
				check(col)
				col[at] = nan
			}
			// One NaN, infinity or extreme among numbers at each position.
			for i := range col {
				col[i] = 0.5
			}
			for at := range col {
				for _, x := range []T{nan, -nan, inf, -inf, 7, -7} {
					col[at] = x
					check(col)
				}
				col[at] = 0.5
			}
		}
	})
}

// masks are the null patterns of the Valid tests: whether row r is valid.
var masks = map[string]func(r *rand.Rand, row int) bool{
	"all":          func(*rand.Rand, int) bool { return true },
	"none":         func(*rand.Rand, int) bool { return false },
	"one null":     func(_ *rand.Rand, row int) bool { return row != 5 },
	"mixed words":  func(r *rand.Rand, row int) bool { return row/64%3 == 0 || row/64%3 == 1 && r.Intn(2) == 0 },
	"null words":   func(r *rand.Rand, row int) bool { return row/64%2 == 1 && r.Intn(10) != 0 },
	"mostly valid": func(r *rand.Rand, _ int) bool { return r.Intn(20) != 0 },
	"half":         func(r *rand.Rand, _ int) bool { return r.Intn(2) == 0 },
	"mostly null":  func(r *rand.Rand, _ int) bool { return r.Intn(20) == 0 },
	// About 13 valid rows a word: both sides of the visit thresholds.
	"sparse words": func(r *rand.Rand, _ int) bool { return r.Intn(5) == 0 },
}

func validBits(n int, valid func(row int) bool) []uint64 {
	words := make([]uint64, (n+63)/64)
	for row := range n {
		if valid(row) {
			words[row/64] |= 1 << (row % 64)
		}
	}
	return words
}

var validSizes = []int{1, 2, 63, 64, 65, 127, 128, 129, 192, 200, 320, 450}

func TestIntegerValid(t *testing.T) {
	testIntegerValid[int8](t, math.MinInt8, math.MaxInt8)
	testIntegerValid[int16](t, math.MinInt16, math.MaxInt16)
	testIntegerValid[int32](t, math.MinInt32, math.MaxInt32)
	testIntegerValid[int64](t, math.MinInt64, math.MaxInt64)
	testIntegerValid[uint8](t, 0, math.MaxUint8)
	testIntegerValid[uint16](t, 0, math.MaxUint16)
	testIntegerValid[uint32](t, 0, math.MaxUint32)
	testIntegerValid[uint64](t, 0, math.MaxUint64)
	testIntegerValid[date](t, math.MinInt32, math.MaxInt32)
}

func testIntegerValid[T IntegerT](t *testing.T, lowest, highest T) {
	t.Run(fmt.Sprintf("%T", lowest), func(t *testing.T) {
		r := rand.New(rand.NewSource(1))
		check := func(col []T, valid []uint64) {
			var wantLo, wantHi T
			wantOK := false
			for row, v := range col {
				if valid[row/64]>>(row%64)&1 == 0 {
					continue
				}
				if !wantOK {
					wantLo, wantHi, wantOK = v, v, true
				}
				wantLo, wantHi = min(wantLo, v), max(wantHi, v)
			}
			lo, hi, ok := IntegerValid(col, valid)
			if ok != wantOK || lo != wantLo || hi != wantHi {
				t.Helper()
				t.Fatalf("n=%d: got %v, %v, %v, want %v, %v, %v, valid %x in %v",
					len(col), lo, hi, ok, wantLo, wantHi, wantOK, valid, col)
			}
		}
		mid := lowest/2 + highest/2
		for _, n := range validSizes {
			for _, mask := range masks {
				valid := validBits(n, func(row int) bool { return mask(r, row) })
				// Each row in turn is the smallest or largest, valid or not. The
				// other NULL rows are extreme too.
				col := make([]T, n)
				for row := range col {
					col[row] = mid
					if valid[row/64]>>(row%64)&1 == 0 {
						col[row] = []T{lowest, highest}[r.Intn(2)]
					}
				}
				check(col, valid)
				for row := range col {
					was := col[row]
					for _, x := range []T{mid - 1, mid + 1, lowest, highest} {
						col[row] = x
						check(col, valid)
					}
					col[row] = was
				}
				for row := range col {
					col[row] = T(r.Uint64())
				}
				check(col, valid)
			}
		}
	})
}

func TestFloatValid(t *testing.T) {
	testFloatValid[float32](t)
	testFloatValid[float64](t)
}

func testFloatValid[T FloatT](t *testing.T) {
	inf, nan := T(math.Inf(1)), T(math.NaN())
	t.Run(fmt.Sprintf("%T", inf), func(t *testing.T) {
		r := rand.New(rand.NewSource(1))
		check := func(col []T, valid []uint64) {
			refLo, refHi := inf, -inf
			for row, v := range col {
				if valid[row/64]>>(row%64)&1 == 0 {
					continue
				}
				if v < refLo {
					refLo = v
				}
				if v > refHi {
					refHi = v
				}
			}
			for _, from := range []T{inf, -1, -10} {
				wantLo, wantHi := from, -from
				if refLo < wantLo {
					wantLo = refLo
				}
				if refHi > wantHi {
					wantHi = refHi
				}
				if lo, hi := FloatValid(col, valid, from, -from); lo != wantLo || hi != wantHi {
					t.Helper()
					t.Fatalf("n=%d: got %v, %v, want %v, %v, valid %x in %v", len(col), lo, hi, wantLo, wantHi, valid, col)
				}
			}
		}
		for _, n := range validSizes {
			for _, mask := range masks {
				valid := validBits(n, func(row int) bool { return mask(r, row) })
				for _, fill := range []T{0.5, nan} {
					col := make([]T, n)
					for row := range col {
						col[row] = fill
						if valid[row/64]>>(row%64)&1 == 0 {
							col[row] = []T{inf, -inf, nan}[r.Intn(3)]
						}
					}
					check(col, valid)
					for row := range col {
						was := col[row]
						for _, x := range []T{nan, inf, -inf, 7, -7} {
							col[row] = x
							check(col, valid)
						}
						col[row] = was
					}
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

// BenchmarkValid has one block of rows, of which the given percentage is NULL
// at random places. 0% has a single NULL.
func BenchmarkValid(b *testing.B) {
	for _, percent := range []int{0, 1, 10, 50, 80, 90, 95, 99} {
		benchIntegerValid[int8](b, percent)
		benchIntegerValid[int16](b, percent)
		benchIntegerValid[int32](b, percent)
		benchIntegerValid[int64](b, percent)
		benchIntegerValid[uint64](b, percent)
		benchFloatValid[float32](b, percent)
		benchFloatValid[float64](b, percent)
	}
}

func randomValid(n, percent int) []uint64 {
	r := rand.New(rand.NewSource(2))
	return validBits(n, func(row int) bool { return row != 1 && r.Intn(100) >= percent })
}

func benchIntegerValid[T IntegerT](b *testing.B, percent int) {
	r := rand.New(rand.NewSource(1))
	col := make([]T, 8192)
	for i := range col {
		col[i] = T(r.Uint64())
	}
	valid := randomValid(len(col), percent)
	var lo, hi T
	b.Run(fmt.Sprintf("%T/%d%%/scalar", lo, percent), func(b *testing.B) {
		for b.Loop() {
			lo, hi = integerValidScalar(col, valid, col[0], col[0])
		}
	})
	b.Run(fmt.Sprintf("%T/%d%%/default", lo, percent), func(b *testing.B) {
		for b.Loop() {
			lo, hi, _ = IntegerValid(col, valid)
		}
	})
	_, _ = lo, hi
}

func benchFloatValid[T FloatT](b *testing.B, percent int) {
	r := rand.New(rand.NewSource(1))
	col := make([]T, 8192)
	for i := range col {
		col[i] = T(r.NormFloat64())
	}
	valid := randomValid(len(col), percent)
	inf := T(math.Inf(1))
	var lo, hi T
	b.Run(fmt.Sprintf("%T/%d%%/scalar", lo, percent), func(b *testing.B) {
		for b.Loop() {
			lo, hi = floatValidScalar(col, valid, inf, -inf)
		}
	})
	b.Run(fmt.Sprintf("%T/%d%%/default", lo, percent), func(b *testing.B) {
		for b.Loop() {
			lo, hi = FloatValid(col, valid, inf, -inf)
		}
	})
	_, _ = lo, hi
}
