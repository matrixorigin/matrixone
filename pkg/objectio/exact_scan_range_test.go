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

package objectio

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestExactScanRangeMatchesRowByRow checks one to four comparisons of one column
// with constants, which may run as one range check, against a row-by-row
// reference: every type, bounds at the limits of the type, NULLs, constant
// columns, and input selections on both sides of the sparse threshold.
func TestExactScanRangeMatchesRowByRow(t *testing.T) {
	testExactRange[int8, int8, uint8](t, types.T_int8)
	testExactRange[int16, int16, uint16](t, types.T_int16)
	testExactRange[int32, int32, uint32](t, types.T_int32)
	testExactRange[int64, int64, uint64](t, types.T_int64)
	testExactRange[types.Date, int32, uint32](t, types.T_date)
	testExactRange[types.Decimal64, int64, uint64](t, types.T_decimal64)
	testExactRange[uint8, uint8, uint8](t, types.T_uint8)
	testExactRange[uint16, uint16, uint16](t, types.T_uint16)
	testExactRange[uint32, uint32, uint32](t, types.T_uint32)
	testExactRange[uint64, uint64, uint64](t, types.T_uint64)
}

func testExactRange[T, C exactOrdered, U exactUnsigned](t *testing.T, oid types.T) {
	t.Run(oid.String(), func(t *testing.T) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		least, most := exactLimits[C]()
		require.Less(t, least, most)
		require.Equal(t, least, most+1) // wraps around
		// Few enough values that rows meet the bounds often.
		near := []C{least, least + 1, least + 2, most - 2, most - 1, most, 0, 1, 2, 50, 51, 52}
		rng := rand.New(rand.NewPCG(3, uint64(oid)))
		pick := func() C { return near[rng.IntN(len(near))] }

		const n = 64*9 + 37
		ranges, empty := 0, 0
		for range 2000 {
			vec := vector.NewVec(oid.ToType(), mp)
			constant := rng.IntN(10) == 0
			if constant {
				var err error
				vec.Free(mp)
				vec, err = vector.NewConstFixed(oid.ToType(), T(pick()), n, mp)
				require.NoError(t, err)
			} else {
				withNulls := rng.IntN(2) == 0
				for range n {
					require.NoError(t, vector.AppendFixed(vec, T(pick()), withNulls && rng.IntN(8) == 0, mp))
				}
			}
			ps := make([]ExactScanPredicate, 1+rng.IntN(4))
			for i := range ps {
				ps[i] = ExactScanPredicate{Type: oid.ToType(), Op: ExactScanOp(rng.IntN(int(ExactScanGE) + 1)), Value: uint64(pick())}
			}
			if lo, hi, ok := exactRange[C](ps); ok {
				ranges++
				if lo > hi {
					empty++
				}
			}

			words := make([]uint64, (n+63)/64)
			for i := range n {
				if rng.IntN(64) < []int{64, 32, 16, 8, 1, 0}[(i/64)%6] {
					words[i/64] |= 1 << (i % 64)
				}
			}
			want := make([]uint64, len(words))
			for i := range n {
				keep := words[i/64]>>(i%64)&1 == 1 && !vec.IsNull(uint64(i))
				value := C(vector.GetFixedAtNoTypeCheck[T](vec, i))
				for _, p := range ps {
					keep = keep && exactCompare(value, C(p.Value), p.Op)
				}
				if keep {
					want[i/64] |= 1 << (i % 64)
				}
			}
			filter := NewExactScanFilter(ps)
			require.Len(t, filter.steps, 1)
			gap := slices.ContainsFunc(ps, func(p ExactScanPredicate) bool { return p.Op == ExactScanNE })
			// A bound that no value passes, such as > 127, decides also with a gap.
			if step := &filter.steps[0]; !step.none {
				require.Equal(t, len(ps) > 1 && !gap, step.isRange, "%v", ps)
			}
			andExactOrdered[T, C, U](vec, &filter.steps[0], words, n)
			require.Equal(t, want, words, "%v constant=%v", ps, constant)
			vec.Free(mp)
		}
		require.Greater(t, ranges, 500)
		require.Greater(t, empty, 100)
		require.Greater(t, ranges-empty, 100)
		require.Zero(t, mp.CurrNB())
	})
}

// BenchmarkExactScanRange costs a date range over a flat column, by the share of
// the rows it keeps, from all rows and from 16 of every 64.
func BenchmarkExactScanRange(b *testing.B) {
	const n = 8192
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	date := types.T_date.ToType()
	vec := vector.NewVec(date, mp)
	defer vec.Free(mp)
	rng := rand.New(rand.NewPCG(1, 2))
	for range n {
		if err := vector.AppendFixed(vec, types.Date(rng.IntN(2526)), false, mp); err != nil {
			b.Fatal(err)
		}
	}
	// 0 days: the first bound alone removes every row.
	for _, days := range []uint64{0, 30, 90, 365, 2526} {
		for _, input := range []uint64{^uint64(0), 0x1111111111111111} {
			b.Run(fmt.Sprintf("days%d/input%x", days, input&0xf), func(b *testing.B) {
				first := (2526 - days) / 2
				if days == 0 {
					first = 3000
				}
				state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{
					{Type: date, Op: ExactScanGE, Value: first},
					{Type: date, Op: ExactScanLT, Value: first + max(days, 30)},
				}))
				defer state.Close()
				state.views = []vector.Vector{*vec}
				defer func() { state.views = nil }()
				var rows []uint64
				for i := range uint64(n) {
					if input>>(i%64)&1 == 1 {
						rows = append(rows, i)
					}
				}
				var selection bitmap.Bitmap
				if err := selection.InitWithSize(n, mp); err != nil {
					b.Fatal(err)
				}
				defer selection.Free()
				selection.AddMany(rows)
				for b.Loop() {
					state.selectRows(&selection, n)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/n, "ns/row")
			})
		}
	}
}

// BenchmarkExactScanRangeTypes costs a range over the other widths, and over
// blocks that end inside a word.
func BenchmarkExactScanRangeTypes(b *testing.B) {
	benchExactRange[int8](b, types.T_int8, 8192)
	benchExactRange[int16](b, types.T_int16, 8192)
	benchExactRange[int64](b, types.T_int64, 8192)
	benchExactRange[types.Decimal64](b, types.T_decimal64, 8192)
	benchExactRange[uint64](b, types.T_uint64, 8192)
	for _, n := range []int{1, 4, 8, 16, 32, 63, 64, 100} {
		benchExactRange[int32](b, types.T_int32, n)
	}
}

func benchExactRange[T exactOrdered](b *testing.B, oid types.T, n int) {
	b.Run(fmt.Sprintf("%v/%d", oid, n), func(b *testing.B) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		vec := vector.NewVec(oid.ToType(), mp)
		defer vec.Free(mp)
		rng := rand.New(rand.NewPCG(1, 2))
		for range n {
			if err := vector.AppendFixed(vec, T(rng.IntN(100)), false, mp); err != nil {
				b.Fatal(err)
			}
		}
		state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{
			{Type: oid.ToType(), Op: ExactScanGE, Value: 30},
			{Type: oid.ToType(), Op: ExactScanLT, Value: 60},
		}))
		defer state.Close()
		state.views = []vector.Vector{*vec}
		defer func() { state.views = nil }()
		for b.Loop() {
			state.selectRows(nil, n)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/row")
	})
}

// BenchmarkExactScanNulls costs comparisons of a column that is NULL in seven of
// eight rows, where the value stored for a NULL passes the first of them.
func BenchmarkExactScanNulls(b *testing.B) {
	const n = 8192
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typ := types.T_int32.ToType()
	vec := vector.NewVec(typ, mp)
	defer vec.Free(mp)
	for i := range n {
		value := int32(i) // a value, seldom below 100
		if i%8 != 7 {
			value = 0
		}
		if err := vector.AppendFixed(vec, value, i%8 != 7, mp); err != nil {
			b.Fatal(err)
		}
	}
	// AppendFixed leaves the slot of a NULL as it was.
	for i, values := 0, vector.MustFixedColNoTypeCheck[int32](vec); i < n; i++ {
		if i%8 != 7 {
			values[i] = 0
		}
	}
	for name, ps := range map[string][]ExactScanPredicate{
		"range":  {{Type: typ, Op: ExactScanLT, Value: 100}, {Type: typ, Op: ExactScanGE, Value: 0}},
		"gap":    {{Type: typ, Op: ExactScanLT, Value: 100}, {Type: typ, Op: ExactScanNE, Value: 5}},
		"3 gaps": {{Type: typ, Op: ExactScanLT, Value: 100}, {Type: typ, Op: ExactScanNE, Value: 5}, {Type: typ, Op: ExactScanNE, Value: 7}, {Type: typ, Op: ExactScanNE, Value: 8}},
	} {
		b.Run(name, func(b *testing.B) {
			state := NewExactScanState(NewExactScanFilter(ps))
			defer state.Close()
			state.views = []vector.Vector{*vec}
			defer func() { state.views = nil }()
			for b.Loop() {
				state.selectRows(nil, n)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/n, "ns/row")
		})
	}
}
