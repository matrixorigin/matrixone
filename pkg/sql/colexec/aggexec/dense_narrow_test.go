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

package aggexec

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// narrowFiller is the fast path each decimal SUM/AVG executor with a dense
// small state tries before its general loop.
type narrowFiller interface {
	batchFillNarrow(offset int, groups []uint64, vec *vector.Vector) (bool, error)
}

// narrowFillerOf returns the kernel that runs exec's decimal SUM or AVG.
func narrowFillerOf(t *testing.T, exec AggFuncExec, isSum bool) narrowFiller {
	g, ok := exec.(*groupAggExec)
	require.True(t, ok, "%T runs no definition", exec)
	ae := &g.aggExec
	fast := g.def.Name != "sum_avg_decimal"
	switch g.argTypes[0].Oid {
	case types.T_decimal64:
		if fast {
			return &sumDecimal64FastExec{aggExec: ae, isSum: isSum}
		}
		return &sumAvgDecExec[types.Decimal64, types.Decimal256]{aggExec: ae, isSum: isSum}
	case types.T_decimal128:
		if fast {
			return &sumDecimal128FastExec{aggExec: ae, isSum: isSum, overflowCheck: g.argTypes[0].Width > 28}
		}
		return &sumAvgDecExec[types.Decimal128, types.Decimal256]{aggExec: ae, isSum: isSum}
	case types.T_decimal256:
		return &sumAvgDecExec[types.Decimal256, types.Decimal256]{aggExec: ae, isSum: isSum}
	}
	t.Fatalf("no narrow path for %s", g.argTypes[0])
	return nil
}

func int128Big(lo, hi uint64) *big.Int {
	v := new(big.Int).SetUint64(hi)
	v.Lsh(v, 64)
	v.Or(v, new(big.Int).SetUint64(lo))
	if int64(hi) < 0 {
		v.Sub(v, new(big.Int).Lsh(big.NewInt(1), 128))
	}
	return v
}

// TestNarrowDenseKernel checks each row loop against exact big.Int sums, and
// that it fails exactly when a value or a lane's running sum leaves int64.
func TestNarrowDenseKernel(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	for _, rows := range []int{0, 1, 2, 3, 255, 256} {
		for _, groupCount := range []int{1, 4, 16} {
			for _, constant := range []bool{false, true} {
				t.Run(fmt.Sprintf("rows=%d/groups=%d/const=%t", rows, groupCount, constant), func(t *testing.T) {
					const offset = 3
					groups := make([]uint64, rows)
					n := rows + offset
					if constant {
						n = 1
					}
					vals := make([]int64, n)
					for i := range vals {
						vals[i] = r.Int63n(2_000_000_000) - 1_000_000_000
					}
					for i := range groups {
						groups[i] = uint64(r.Intn(groupCount + 1)) // 0 is GroupNotMatched
					}
					constMask := -1
					if constant {
						constMask = 0
					}
					want := make([]*big.Int, groupCount+1)
					wantCnt := make([]int64, groupCount+1)
					for g := range want {
						want[g] = new(big.Int)
					}
					for i, g := range groups {
						want[g].Add(want[g], big.NewInt(vals[(offset+i)&constMask]))
						wantCnt[g]++
					}

					d64 := make([]types.Decimal64, len(vals))
					d128 := make([]types.Decimal128, len(vals))
					d256 := make([]types.Decimal256, len(vals))
					for i, v := range vals {
						d64[i] = types.Decimal64(v)
						d128[i] = types.Decimal128FromInt64(v)
						d256[i] = types.Decimal256FromInt64(v)
					}
					var a, b, c narrowDense
					require.True(t, a.addDecimal64(groups, d64, offset, constMask))
					require.True(t, b.addDecimal128(groups, d128, offset, constMask))
					require.True(t, c.addDecimal256(groups, d256, offset, constMask))
					var counts narrowDense
					counts.countRows(groups)
					for g := 1; g <= groupCount; g++ {
						for _, d := range []*narrowDense{&a, &b, &c} {
							lo, hi, cnt := d.total(g)
							require.Zero(t, want[g].Cmp(int128Big(lo, hi)), "group %d", g)
							require.Equal(t, wantCnt[g], cnt, "group %d", g)
						}
						require.Equal(t, wantCnt[g], counts.cnt[0][g]+counts.cnt[1][g])
					}
				})
			}
		}
	}

	// A lane overflows only after both lanes reach MaxInt64/2: two rows per
	// lane of MaxInt64/2+1 overflow, one row per lane does not, and the two
	// lanes' total still fits 128 bits.
	half := int64(math.MaxInt64/2 + 1)
	for _, test := range []struct {
		vals []int64
		ok   bool
	}{
		{vals: []int64{half, half}, ok: true},
		{vals: []int64{half, half, half, half}, ok: false},
		{vals: []int64{-half, -half, -half, -half}, ok: true}, // exactly MinInt64 per lane
		{vals: []int64{-half, -half, -half, -half, -1, -1}, ok: false},
		{vals: []int64{math.MaxInt64, 0, 1}, ok: false},
		{vals: []int64{math.MaxInt64, 0, 1, 0, -1}, ok: false}, // checked per add, not at the end
	} {
		groups := make([]uint64, len(test.vals))
		d64 := make([]types.Decimal64, len(test.vals))
		d128 := make([]types.Decimal128, len(test.vals))
		d256 := make([]types.Decimal256, len(test.vals))
		for i, v := range test.vals {
			groups[i] = 1
			d64[i] = types.Decimal64(v)
			d128[i] = types.Decimal128FromInt64(v)
			d256[i] = types.Decimal256FromInt64(v)
		}
		var a, b, c narrowDense
		require.Equal(t, test.ok, a.addDecimal64(groups, d64, 0, -1), "%v", test.vals)
		require.Equal(t, test.ok, b.addDecimal128(groups, d128, 0, -1), "%v", test.vals)
		require.Equal(t, test.ok, c.addDecimal256(groups, d256, 0, -1), "%v", test.vals)
	}

	// A value outside int64 fails the call even in GroupNotMatched's slot and
	// even when its low word alone would sum without overflow.
	for row := 0; row < 3; row++ {
		groups := []uint64{1, 0, 1}
		d128 := []types.Decimal128{{B0_63: 1}, {B0_63: 2}, {B0_63: 3}}
		d128[row] = types.Decimal128{B0_63: 5, B64_127: 1} // 2^64 + 5
		var b narrowDense
		require.False(t, b.addDecimal128(groups, d128, 0, -1), "row %d", row)
		for word := 1; word < 4; word++ {
			d256 := []types.Decimal256{{B0_63: 1}, {B0_63: 2}, {B0_63: 3}}
			switch word {
			case 1:
				d256[row].B64_127 = 1
			case 2:
				d256[row].B128_191 = 1
			case 3:
				d256[row].B192_255 = math.MaxUint64 // negative, but low word positive
			}
			var c narrowDense
			require.False(t, c.addDecimal256(groups, d256, 0, -1), "row %d word %d", row, word)
		}
	}
}

// TestNarrowDenseMatchesFill runs BatchFill on executors small enough for the
// narrow path and compares their state with row-at-a-time Fill, the
// executors' reference behavior. Each case also asserts whether the narrow
// path itself accepts the call, so the comparison covers the fast path and,
// where values or sums leave int64, the general path after its bail-out.
func TestNarrowDenseMatchesFill(t *testing.T) {
	half := int64(math.MaxInt64/2 + 1)
	type valueSet struct {
		name   string
		value  func(row int) *big.Int
		narrow bool
	}
	small := valueSet{name: "small", narrow: true, value: func(row int) *big.Int {
		return big.NewInt(int64(row*7919%2001) - 1000)
	}}
	sumOverflow := valueSet{name: "sum-overflow", value: func(row int) *big.Int {
		return big.NewInt(half)
	}}
	wide := valueSet{name: "wide", value: func(row int) *big.Int {
		v := new(big.Int).Lsh(big.NewInt(1), 70)
		return v.Add(v, big.NewInt(int64(row)))
	}}
	for _, test := range []struct {
		param types.Type
		sets  []valueSet
	}{
		{param: types.New(types.T_decimal64, 15, 2), sets: []valueSet{small}},
		{param: types.New(types.T_decimal64, 18, 2), sets: []valueSet{small, sumOverflow}},
		{param: types.New(types.T_decimal128, 16, 2), sets: []valueSet{small}},
		{param: types.New(types.T_decimal128, 31, 4), sets: []valueSet{small, sumOverflow, wide}},
		{param: types.New(types.T_decimal128, 38, 2), sets: []valueSet{small, sumOverflow, wide}},
		{param: types.New(types.T_decimal256, 47, 6), sets: []valueSet{small, sumOverflow, wide}},
	} {
		for _, set := range test.sets {
			for _, groupCount := range []int{1, 4, 16, 17, 300} {
				for _, isSum := range []bool{true, false} {
					for _, constant := range []bool{false, true} {
						name := fmt.Sprintf("%s/%s/groups=%d/sum=%t/const=%t", test.param, set.name, groupCount, isSum, constant)
						t.Run(name, func(t *testing.T) {
							testNarrowDenseMatchesFill(t, test.param, set.value, set.narrow && groupCount <= narrowDenseGroups, groupCount, isSum, constant)
						})
					}
				}
			}
		}
	}
}

func testNarrowDenseMatchesFill(
	t *testing.T, param types.Type, value func(int) *big.Int, wantNarrow bool,
	groupCount int, isSum, constant bool,
) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	const offset, rows = 1, 257
	decimal := func(v *big.Int) any {
		var arg any
		var err error
		switch param.Oid {
		case types.T_decimal64:
			arg = types.Decimal64(v.Int64())
		case types.T_decimal128:
			arg, err = types.ParseDecimal128(v.String(), 38, 0)
		default:
			arg, err = types.ParseDecimal256(v.String(), 65, 0)
		}
		require.NoError(t, err)
		return arg
	}
	var vec *vector.Vector
	if constant {
		var err error
		switch arg := decimal(value(0)).(type) {
		case types.Decimal64:
			vec, err = vector.NewConstFixed(param, arg, offset+rows, mp)
		case types.Decimal128:
			vec, err = vector.NewConstFixed(param, arg, offset+rows, mp)
		case types.Decimal256:
			vec, err = vector.NewConstFixed(param, arg, offset+rows, mp)
		}
		require.NoError(t, err)
	} else {
		vec = vector.NewVec(param, mp)
		for row := 0; row < offset+rows; row++ {
			require.NoError(t, vector.AppendAny(vec, decimal(value(row)), false, mp))
		}
	}
	t.Cleanup(func() { vec.Free(mp) })
	groups := make([]uint64, rows)
	for i := range groups {
		if i%13 != 5 {
			groups[i] = uint64((i*31)%groupCount + 1)
		}
	}
	id := AggIdOfAvg
	if isSum {
		id = AggIdOfSum
	}
	newExec := func() AggFuncExec {
		exec := makeSumAvgExec(mp, isSum, id, false, param)
		t.Cleanup(exec.Free)
		require.NoError(t, exec.GroupGrow(groupCount))
		return exec
	}
	probe := newExec()
	narrow := narrowFillerOf(t, probe, isSum)
	taken, _ := narrow.batchFillNarrow(offset, groups, vec)
	require.Equal(t, wantNarrow, taken)

	scalar, batch := newExec(), newExec()
	var scalarErr error
	for i, group := range groups {
		if group != GroupNotMatched {
			if scalarErr = scalar.Fill(int(group-1), offset+i, []*vector.Vector{vec}); scalarErr != nil {
				break
			}
		}
	}
	execs := []AggFuncExec{batch}
	errs := []error{batch.BatchFill(offset, groups, []*vector.Vector{vec})}
	// The same call given its rows' counts, as the group operator gives them
	// to the aggregates of a few groups.
	var counts [RowCountSlots]int64
	counted := CountGroupRows(&counts, groups)
	if counted {
		// A Decimal128 SUM sums its vector in Decimal128 and takes no counts.
		countedExec := newExec()
		if filler, ok := countedExec.(RowCountFiller); ok {
			execs = append(execs, countedExec)
			errs = append(errs, filler.BatchFillCounted(offset, groups, []*vector.Vector{vec}, &counts))
		}
	}
	// The same values given as int64, when they fit: BatchFillInt64 must
	// leave the state Fill does, on its dense path and on its per-row one.
	vals := make([]int64, offset+rows)
	fits := !constant
	for row := range vals {
		v := value(row)
		fits = fits && v.IsInt64()
		vals[row] = v.Int64()
	}
	if fits {
		int64Exec := newExec()
		filler, ok := int64Exec.(Int64DecimalFiller)
		require.True(t, ok, "%T takes no int64 input", int64Exec)
		require.Equal(t, groupCount <= narrowDenseGroups, filler.PrefersInt64Input())
		execs = append(execs, int64Exec)
		errs = append(errs, filler.BatchFillInt64(offset, groups, vals, nil))
		if counted {
			countedExec := newExec()
			execs = append(execs, countedExec)
			errs = append(errs, countedExec.(Int64DecimalFiller).BatchFillInt64(offset, groups, vals, &counts))
		}
	}
	var want bytes.Buffer
	if scalarErr == nil {
		require.NoError(t, scalar.SaveIntermediateResultOfChunk(0, &want))
	}
	for i, exec := range execs {
		if scalarErr != nil {
			require.Error(t, errs[i], "%T", exec)
			continue
		}
		require.NoError(t, errs[i])
		var got bytes.Buffer
		require.NoError(t, exec.SaveIntermediateResultOfChunk(0, &got))
		require.Equal(t, want.Bytes(), got.Bytes(), "exec %d", i)
	}
}

// TestNarrowDenseCountStar compares COUNT(*)'s dense path with Fill.
func TestNarrowDenseCountStar(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	for _, groupCount := range []int{1, 4, 16, 17} {
		groups := make([]uint64, 255)
		for i := range groups {
			if i%13 != 5 {
				groups[i] = uint64((i*31)%groupCount + 1)
			}
		}
		scalar := newCountStarExec(mp, AggIdOfCountStar, false, []types.Type{types.T_int64.ToType()})
		batch := newCountStarExec(mp, AggIdOfCountStar, false, []types.Type{types.T_int64.ToType()})
		counted := newCountStarExec(mp, AggIdOfCountStar, false, []types.Type{types.T_int64.ToType()})
		for _, exec := range []AggFuncExec{scalar, batch, counted} {
			require.NoError(t, exec.GroupGrow(groupCount))
		}
		for i, group := range groups {
			if group != GroupNotMatched {
				require.NoError(t, scalar.Fill(int(group-1), i, nil))
			}
		}
		require.NoError(t, batch.BatchFill(0, groups, nil))
		var counts [RowCountSlots]int64
		require.True(t, CountGroupRows(&counts, groups))
		require.NoError(t, counted.(RowCountFiller).BatchFillCounted(0, groups, nil, &counts))
		var want bytes.Buffer
		require.NoError(t, scalar.SaveIntermediateResultOfChunk(0, &want))
		for _, exec := range []AggFuncExec{batch, counted} {
			var got bytes.Buffer
			require.NoError(t, exec.SaveIntermediateResultOfChunk(0, &got))
			require.Equal(t, want.Bytes(), got.Bytes(), "groups=%d %p", groupCount, exec)
		}
		scalar.Free()
		batch.Free()
		counted.Free()
	}
}

// TestCountColumnCounted: COUNT(col) given the row counts returns what its
// own BatchFill returns, for a column with and without NULLs, a constant and
// a constant NULL, over a few groups and over more than counts serve.
func TestCountColumnCounted(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	typ := types.T_int64.ToType()
	// A count of NULL rows (AggIdOfCountNullRows) takes no row counts: it
	// must add nothing for a batch without NULLs, as its BatchFill does.
	for _, aggID := range []int64{AggIdOfCountStar, AggIdOfCountColumn, AggIdOfCountNullRows} {
		newExec := newCountColumnExec
		if aggID == AggIdOfCountStar {
			newExec = newCountStarExec
		}
		exec := newExec(mp, aggID, false, []types.Type{typ})
		require.Equal(t, aggID != AggIdOfCountNullRows, TakesRowCounts(exec), "agg=%d", aggID)
		exec.Free()
	}
	for _, aggID := range []int64{AggIdOfCountColumn, AggIdOfCountNullRows} {
		for _, groupCount := range []int{1, 4, 16, 17} {
			for _, mode := range []string{"plain", "nulls", "constant", "const-null"} {
				groups := make([]uint64, 255)
				for i := range groups {
					if i%13 != 5 {
						groups[i] = uint64((i*31)%groupCount + 1)
					}
				}
				var vec *vector.Vector
				switch mode {
				case "constant":
					var err error
					vec, err = vector.NewConstFixed(typ, int64(7), len(groups), mp)
					require.NoError(t, err)
				case "const-null":
					vec = vector.NewConstNull(typ, len(groups), mp)
				default:
					vec = vector.NewVec(typ, mp)
					for i := range groups {
						require.NoError(t, vector.AppendFixed(vec, int64(i), mode == "nulls" && i%7 == 0, mp))
					}
				}
				batch := newCountColumnExec(mp, aggID, false, []types.Type{typ})
				counted := newCountColumnExec(mp, aggID, false, []types.Type{typ})
				for _, exec := range []AggFuncExec{batch, counted} {
					require.NoError(t, exec.GroupGrow(groupCount))
				}
				vecs := []*vector.Vector{vec}
				require.NoError(t, batch.BatchFill(0, groups, vecs))
				var counts [RowCountSlots]int64
				require.True(t, CountGroupRows(&counts, groups))
				require.NoError(t, counted.(RowCountFiller).BatchFillCounted(0, groups, vecs, &counts))
				var want, got bytes.Buffer
				require.NoError(t, batch.SaveIntermediateResultOfChunk(0, &want))
				require.NoError(t, counted.SaveIntermediateResultOfChunk(0, &got))
				require.Equal(t, want.Bytes(), got.Bytes(), "agg=%d groups=%d %s", aggID, groupCount, mode)
				batch.Free()
				counted.Free()
				vec.Free(mp)
			}
		}
	}
}

// TestNarrowDenseSumOnly checks the four-lane sum the counted fills use
// against exact totals: whenever it succeeds its totals are exact, and it
// fails rather than wrap.
func TestNarrowDenseSumOnly(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	half := int64(math.MaxInt64/2 + 1)
	gens := map[string]func() int64{
		"small": func() int64 { return r.Int63n(2_000_000_000) - 1_000_000_000 },
		"huge": func() int64 {
			return []int64{half, -half, math.MaxInt64, math.MinInt64, 1, -1}[r.Intn(6)]
		},
	}
	for name, gen := range gens {
		for _, rows := range []int{0, 1, 3, 4, 5, 7, 8, 255, 256} {
			for _, groupCount := range []int{1, 2, 4, 16} {
				for _, constant := range []bool{false, true} {
					offset := rows % 3
					vals := make([]types.Decimal64, max(offset+rows, 1))
					for i := range vals {
						vals[i] = types.Decimal64(gen())
					}
					constMask := -1
					if constant {
						vals = vals[:1]
						constMask = 0
						offset = 0
					}
					groups := make([]uint64, rows)
					for i := range groups {
						groups[i] = uint64(r.Intn(groupCount + 1))
					}
					var counts [RowCountSlots]int64
					require.True(t, CountGroupRows(&counts, groups))
					var d narrowDense
					if !d.fillDecimal64(groups, vals, offset, constMask, &counts) {
						continue
					}
					for g := 1; g <= groupCount; g++ {
						want, cnt := new(big.Int), int64(0)
						for i, grp := range groups {
							if int(grp) == g {
								want.Add(want, big.NewInt(int64(vals[(offset+i)&constMask])))
								cnt++
							}
						}
						lo, hi, count := d.total(g)
						require.Zero(t, want.Cmp(int128Big(lo, hi)), "%s rows=%d groups=%d const=%v g=%d", name, rows, groupCount, constant, g)
						require.Equal(t, cnt, count)
					}
				}
			}
		}
	}
	// A lane that overflows fails the call: rows 0 and 4 share lane 0.
	groups := []uint64{1, 1, 1, 1, 1}
	vals := []types.Decimal64{types.Decimal64(half), 0, 0, 0, types.Decimal64(half)}
	var d narrowDense
	require.False(t, d.sumDecimal64(groups, vals, 0, -1))
	// Spread over lanes, the same values are exact.
	d = narrowDense{}
	require.True(t, d.sumDecimal64(groups[:4], []types.Decimal64{types.Decimal64(half), types.Decimal64(half), 0, 0}, 0, -1))
	lo, hi, _ := d.total(1)
	require.Zero(t, new(big.Int).Lsh(big.NewInt(1), 63).Cmp(int128Big(lo, hi)))
}

func TestCountGroupRows(t *testing.T) {
	var counts [RowCountSlots]int64
	require.True(t, CountGroupRows(&counts, []uint64{0, 1, 1, 31, 2, 1, 0}))
	want := [RowCountSlots]int64{0: 2, 1: 3, 2: 1, 31: 1}
	require.Equal(t, want, counts)
	require.True(t, CountGroupRows(&counts, nil))
	require.Equal(t, [RowCountSlots]int64{}, counts)
	require.False(t, CountGroupRows(&counts, []uint64{1, RowCountSlots}))
	require.False(t, CountGroupRows(&counts, []uint64{1, 2, 3, 1 << 40}))
}
