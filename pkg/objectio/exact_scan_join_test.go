// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestExactScanJoinsBounds: bounds of one column run in the pass of the first
// one, whatever stands between them; everything else keeps its place.
func TestExactScanJoinsBounds(t *testing.T) {
	i32, char := types.T_int32.ToType(), types.T_char.ToType()
	cmp := func(column int, op ExactScanOp, value uint64) ExactScanPredicate {
		return ExactScanPredicate{Column: column, Type: i32, Op: op, Value: value}
	}
	in := ExactScanPredicate{Column: 3, Type: char, Op: ExactScanIn, Values: [][]byte{[]byte("x")}}
	columns := ExactScanPredicate{Column: 0, Type: i32, Op: ExactScanLT, Compare: true, Against: 1}
	for _, tc := range []struct {
		name string
		ps   []ExactScanPredicate
		want string
	}{
		// TPC-H Q6 at SF100: discount BETWEEN, shipdate <, quantity <, shipdate >=.
		{"Q6", []ExactScanPredicate{cmp(0, ExactScanGE, 5), cmp(0, ExactScanLE, 7), cmp(1, ExactScanLT, 90), cmp(2, ExactScanLT, 24), cmp(1, ExactScanGE, 30)},
			"0:5-7 1:30-89 2 "},
		{"more than two", []ExactScanPredicate{cmp(0, ExactScanGT, 5), cmp(1, ExactScanLT, 9), cmp(0, ExactScanLT, 90), in, cmp(0, ExactScanGE, 20), cmp(0, ExactScanLE, 80)},
			"0:20-80 1 3 "},
		{"two columns in turn", []ExactScanPredicate{cmp(0, ExactScanGT, 5), cmp(1, ExactScanGT, 6), cmp(0, ExactScanLT, 90), cmp(1, ExactScanLT, 80)},
			"0:6-89 1:7-79 "},
		{"equal bounds", []ExactScanPredicate{cmp(0, ExactScanGE, 5), cmp(1, ExactScanLT, 9), cmp(0, ExactScanLE, 5)}, "0:5-5 1 "},
		{"nothing passes", []ExactScanPredicate{cmp(0, ExactScanGT, 5), cmp(1, ExactScanLT, 9), cmp(0, ExactScanLT, 3)}, "0:none 1 "},
		{"a gap later stays", []ExactScanPredicate{cmp(0, ExactScanGT, 5), cmp(1, ExactScanLT, 9), cmp(0, ExactScanNE, 7), cmp(0, ExactScanLT, 90)}, "0 1 0:2 "},
		{"a gap first", []ExactScanPredicate{cmp(0, ExactScanNE, 7), cmp(1, ExactScanLT, 9), cmp(0, ExactScanLT, 90)}, "0 1 0 "},
		{"a gap in the first run", []ExactScanPredicate{cmp(0, ExactScanGT, 5), cmp(0, ExactScanNE, 7), cmp(1, ExactScanLT, 9), cmp(0, ExactScanLT, 90)}, "0:2 1 0 "},
		{"another column's gap", []ExactScanPredicate{cmp(0, ExactScanGT, 0), cmp(1, ExactScanGT, 0), cmp(1, ExactScanLT, 129), cmp(0, ExactScanLT, 90), cmp(1, ExactScanNE, 5)}, "0:1-89 1:1-128 1 "},
		{"columns compared", []ExactScanPredicate{columns, cmp(0, ExactScanLT, 90), columns, cmp(0, ExactScanGT, 5)}, "0 0:6-89 0 "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filter := NewExactScanFilter(tc.ps)
			got, total := "", 0
			for i := range filter.steps {
				step := &filter.steps[i]
				total += len(step.ps)
				got += fmt.Sprint(step.ps[0].Column)
				switch {
				case step.none:
					got += ":none"
				case step.isRange:
					got += fmt.Sprintf(":%d-%d", step.lo, step.lo+step.span)
				case len(step.ps) > 1:
					got += fmt.Sprintf(":%d", len(step.ps))
				}
				got += " "
			}
			require.Equal(t, tc.want, got)
			require.Equal(t, len(tc.ps), total)
			require.Len(t, filter.predicates, len(tc.ps))
		})
	}
}

// exactPasses returns how often steps go over the rows of plain columns.
func exactPasses(steps []exactStep) (n int) {
	for i := range steps {
		if steps[i].isRange {
			n++
		} else {
			n += len(steps[i].ps)
		}
	}
	return n
}

// joinTestColumn returns n values below 12, plain, coded, constant or with NULLs.
func joinTestColumn(t testing.TB, rng *rand.Rand, typ types.Type, n int, mp *mpool.MPool) *vector.Vector {
	t.Helper()
	kind := rng.IntN(5)
	if kind == 0 {
		vec, err := vector.NewConstFixed(typ, int64(rng.IntN(12)), n, mp)
		require.NoError(t, err)
		return vec
	}
	vec := vector.NewVec(typ, mp)
	for range n {
		require.NoError(t, vector.AppendFixed(vec, int64(rng.IntN(12)), kind == 1 && rng.IntN(6) == 0, mp))
	}
	if kind != 2 {
		return vec
	}
	coded := vector.NewVec(typ, mp)
	ok, err := vector.EncodeDict(coded, vec, mp)
	require.NoError(t, err)
	require.True(t, ok)
	vec.Free(mp)
	return coded
}

// TestExactScanJoinedBoundsMatchRowByRow compares filters over three columns, with
// up to eight conditions in any order, with a test of every row.
func TestExactScanJoinedBoundsMatchRowByRow(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	rng := rand.New(rand.NewPCG(5, 6))
	i64 := types.T_int64.ToType()
	const n = 64*10 + 21 // enough for a dictionary of 12 values
	joined, some := 0, 0
	for range 3000 {
		vecs := make([]*vector.Vector, 3)
		views := make([]vector.Vector, len(vecs))
		for i := range vecs {
			vecs[i] = joinTestColumn(t, rng, i64, n, mp)
			views[i] = *vecs[i]
		}
		ps := make([]ExactScanPredicate, 1+rng.IntN(8))
		for i := range ps {
			op := []ExactScanOp{ExactScanEQ, ExactScanNE, ExactScanLT, ExactScanLE, ExactScanGT, ExactScanGE, ExactScanLE, ExactScanGE}[rng.IntN(8)]
			// Mostly wide bounds, so that rows are left.
			value := rng.IntN(12)
			switch op {
			case ExactScanLT, ExactScanLE:
				value = 6 + rng.IntN(6)
			case ExactScanGT, ExactScanGE:
				value = rng.IntN(6)
			}
			ps[i] = ExactScanPredicate{Column: rng.IntN(3), Type: i64, Op: op, Value: uint64(value)}
		}
		filter := NewExactScanFilter(ps)
		// Never more passes over the rows than with neighbors alone.
		var neighbors []exactStep
		for rest := ps; len(rest) > 0; {
			step := exactStep{ps: exactConstRun(rest)}
			rest = rest[len(step.ps):]
			if len(step.ps) > 1 {
				step.setRange()
			}
			neighbors = append(neighbors, step)
		}
		if len(filter.steps) < len(neighbors) {
			joined++
			require.Less(t, exactPasses(filter.steps), exactPasses(neighbors), "%v", ps)
		} else {
			require.Equal(t, neighbors, filter.steps, "%v", ps)
		}
		state := NewExactScanState(filter)
		state.views = views
		kept, count := state.selectRows(nil, n)
		some += min(count, 1)
		want := 0
		for row := range n {
			keep := true
			for _, p := range ps {
				vec := vecs[p.Column]
				keep = keep && !vec.IsNull(uint64(row)) &&
					exactCompare(vector.GetFixedAtNoTypeCheck[int64](vec, row), int64(p.Value), p.Op)
			}
			if keep {
				want++
			}
			require.Equal(t, keep, kept.Contains(uint64(row)), "row %d of %v", row, ps)
		}
		require.Equal(t, want, count)
		state.views = nil
		state.Close()
		for _, vec := range vecs {
			vec.Free(mp)
		}
	}
	require.Greater(t, joined, 1000)
	require.Greater(t, some, 1000)
	require.Zero(t, mp.CurrNB())
}

// BenchmarkExactScanSeparatedBounds costs two bounds of a date column with a
// condition on another column between them, by the share of the rows that the
// first bound and that condition keep.
func BenchmarkExactScanSeparatedBounds(b *testing.B) {
	const n = 8192
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	date, i64 := types.T_date.ToType(), types.T_int64.ToType()
	dates, other := vector.NewVec(date, mp), vector.NewVec(i64, mp)
	defer dates.Free(mp)
	defer other.Free(mp)
	rng := rand.New(rand.NewPCG(1, 2))
	for range n {
		require.NoError(b, vector.AppendFixed(dates, types.Date(rng.IntN(1000)), false, mp))
		require.NoError(b, vector.AppendFixed(other, int64(rng.IntN(1000)), false, mp))
	}
	for _, first := range []uint64{0, 1, 20, 500, 1000} {
		for _, between := range []uint64{0, 1, 20, 500, 1000} {
			for _, input := range []uint64{^uint64(0), 0x0100000001000000} {
				b.Run(fmt.Sprintf("first=%d/between=%d/input=%x", first, between, input&0xf), func(b *testing.B) {
					state := NewExactScanState(NewExactScanFilter([]ExactScanPredicate{
						{Column: 0, Type: date, Op: ExactScanLT, Value: first},
						{Column: 1, Type: i64, Op: ExactScanLT, Value: between},
						{Column: 0, Type: date, Op: ExactScanGE, Value: first / 2},
					}))
					defer state.Close()
					state.views = []vector.Vector{*dates, *other}
					defer func() { state.views = nil }()
					var selection bitmap.Bitmap
					require.NoError(b, selection.InitWithSize(n, mp))
					defer selection.Free()
					for i := range uint64(n) {
						if input>>(i%64)&1 == 1 {
							selection.Add(i)
						}
					}
					for b.Loop() {
						state.selectRows(&selection, n)
					}
				})
			}
		}
	}
}

// BenchmarkNewExactScanFilter costs the set-up of a scan's filter.
func BenchmarkNewExactScanFilter(b *testing.B) {
	i32 := types.T_int32.ToType()
	// Bounds of 512 columns, each with a condition on another column after its
	// first one.
	many := make([]int, 0, 3*512)
	for i := range 512 {
		many = append(many, 2*i, 2*i+1)
	}
	for i := range 512 {
		many = append(many, 2*i)
	}
	for _, tc := range []struct {
		name    string
		columns []int
	}{{"one", []int{0}}, {"apart", []int{0, 0, 1, 2, 1}}, {"none to join", []int{0, 1, 2, 3}}, {"many", many}} {
		b.Run(tc.name, func(b *testing.B) {
			var ps []ExactScanPredicate
			for i, c := range tc.columns {
				ps = append(ps, ExactScanPredicate{Column: c, Type: i32, Op: []ExactScanOp{ExactScanLT, ExactScanGE}[i%2], Value: 9})
			}
			b.ReportAllocs()
			for b.Loop() {
				NewExactScanFilter(ps)
			}
		})
	}
}
