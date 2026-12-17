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
	"cmp"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// fixedComparisonOps are the six comparison functions with their meaning as
// a three-way order, and their result when an argument is NaN: IEEE 754
// orders NaN with nothing, so only <> holds.
var fixedComparisonOps = []struct {
	name    string
	fn      executeLogicOfOverload
	holds   func(order int) bool
	withNaN bool
}{
	{"=", equalFn, func(c int) bool { return c == 0 }, false},
	{"<>", notEqualFn, func(c int) bool { return c != 0 }, true},
	{"<", lessThanFn, func(c int) bool { return c < 0 }, false},
	{"<=", lessEqualFn, func(c int) bool { return c <= 0 }, false},
	{">", greatThanFn, func(c int) bool { return c > 0 }, false},
	{">=", greatEqualFn, func(c int) bool { return c >= 0 }, false},
}

// TestFixedComparisonsMatchTheirOrder compares every pair of boundary values
// of each fixed type with the six operators, in every argument shape: two
// columns (the typed loop), with NULLs on either side, a constant on either
// side (the column-against-constant loop), both constant and a NULL constant
// (the generic path), no rows, and a prefix of the columns. The oracle is cmp.Compare plus NaN's IEEE rule.
func TestFixedComparisonsMatchTheirOrder(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	checkFixedComparisons(t, proc, types.T_bit.ToType(), []uint64{0, 1, math.MaxUint64 - 1, math.MaxUint64})
	checkFixedComparisons(t, proc, types.T_int8.ToType(), []int8{math.MinInt8, -1, 0, 1, math.MaxInt8})
	checkFixedComparisons(t, proc, types.T_int16.ToType(), []int16{math.MinInt16, -1, 0, 1, math.MaxInt16})
	checkFixedComparisons(t, proc, types.T_int32.ToType(), []int32{math.MinInt32, -1, 0, 1, math.MaxInt32})
	checkFixedComparisons(t, proc, types.T_int64.ToType(), []int64{math.MinInt64, -1, 0, 1, math.MaxInt64})
	checkFixedComparisons(t, proc, types.T_uint8.ToType(), []uint8{0, 1, math.MaxUint8 - 1, math.MaxUint8})
	checkFixedComparisons(t, proc, types.T_uint16.ToType(), []uint16{0, 1, math.MaxUint16 - 1, math.MaxUint16})
	checkFixedComparisons(t, proc, types.T_uint32.ToType(), []uint32{0, 1, math.MaxUint32 - 1, math.MaxUint32})
	checkFixedComparisons(t, proc, types.T_uint64.ToType(), []uint64{0, 1, math.MaxUint64 - 1, math.MaxUint64})
	nan32, nan64 := float32(math.NaN()), math.NaN()
	checkFixedComparisons(t, proc, types.T_float32.ToType(),
		[]float32{float32(math.Inf(-1)), -1.5, float32(math.Copysign(0, -1)), 0, 1.5, math.MaxFloat32, float32(math.Inf(1)), nan32})
	checkFixedComparisons(t, proc, types.T_float64.ToType(),
		[]float64{math.Inf(-1), -1.5, math.Copysign(0, -1), 0, math.SmallestNonzeroFloat64, 1.5, math.Inf(1), nan64})
	checkFixedComparisons(t, proc, types.T_date.ToType(), []types.Date{math.MinInt32, -1, 0, 1, 738000, math.MaxInt32})
	checkFixedComparisons(t, proc, types.T_datetime.ToType(), []types.Datetime{math.MinInt64, -1, 0, 1, math.MaxInt64})
	checkFixedComparisons(t, proc, types.T_time.ToType(), []types.Time{math.MinInt64, -1, 0, 1, math.MaxInt64})
	checkFixedComparisons(t, proc, types.T_timestamp.ToType(), []types.Timestamp{math.MinInt64, -1, 0, 1, math.MaxInt64})
	checkFixedComparisons(t, proc, types.T_year.ToType(), []types.MoYear{math.MinInt16, 0, 1901, 2155, math.MaxInt16})
}

func checkFixedComparisons[T fixedCompareT](t *testing.T, proc *process.Process, typ types.Type, values []T) {
	// Every ordered pair of values, so each operator sees <, = and >.
	left, right := make([]T, 0, len(values)*len(values)), make([]T, 0, len(values)*len(values))
	for _, a := range values {
		for _, b := range values {
			left, right = append(left, a), append(right, b)
		}
	}
	rows := len(left)
	every := func(f func(i int) bool) []bool {
		out := make([]bool, rows)
		for i := range out {
			out[i] = f(i)
		}
		return out
	}
	scenarios := []struct {
		name                    string
		leftNulls, rightNulls   []bool
		leftConst, rightConst   bool
		length                  int
		leftValues, rightValues []T
	}{
		{name: "columns", length: rows},
		{name: "left NULLs", leftNulls: every(func(i int) bool { return i%3 == 0 }), length: rows},
		{name: "right NULLs", rightNulls: every(func(i int) bool { return i%2 == 0 }), length: rows},
		{name: "both NULLs", leftNulls: every(func(i int) bool { return i%3 == 0 }),
			rightNulls: every(func(i int) bool { return i%2 == 0 }), length: rows},
		{name: "left constant", leftConst: true, rightNulls: every(func(i int) bool { return i%2 == 0 }), length: rows},
		{name: "right constant", rightConst: true, leftNulls: every(func(i int) bool { return i%3 == 0 }), length: rows},
		{name: "both constant", leftConst: true, rightConst: true, length: rows},
		{name: "NULL constant", leftConst: true, leftNulls: every(func(int) bool { return true }), length: rows},
		{name: "prefix", leftNulls: every(func(i int) bool { return i%3 == 0 }), length: rows - 1},
		{name: "left constant prefix", leftConst: true, rightNulls: every(func(i int) bool { return i%3 == 1 }), length: rows - 1},
		{name: "empty", leftValues: []T{}, rightValues: []T{}},
	}
	for _, op := range fixedComparisonOps {
		for _, sc := range scenarios {
			lv, rv := left, right
			if sc.leftValues != nil {
				lv, rv = sc.leftValues, sc.rightValues
			}
			want, wantNulls := make([]bool, sc.length), make([]bool, sc.length)
			for i := range want {
				li, ri := i, i
				if sc.leftConst {
					li = 0
				}
				if sc.rightConst {
					ri = 0
				}
				if (sc.leftNulls != nil && sc.leftNulls[li]) || (sc.rightNulls != nil && sc.rightNulls[ri]) {
					wantNulls[i] = true
					continue
				}
				a, b := lv[li], rv[ri]
				if math.IsNaN(float64(a)) || math.IsNaN(float64(b)) {
					want[i] = op.withNaN
				} else {
					want[i] = op.holds(cmp.Compare(a, b))
				}
			}
			lin, rin := NewFunctionTestInput(typ, lv, sc.leftNulls), NewFunctionTestInput(typ, rv, sc.rightNulls)
			lin.isConst, rin.isConst = sc.leftConst, sc.rightConst
			func() {
				fc := NewFunctionTestCase(proc, []FunctionTestInput{lin, rin},
					NewFunctionTestResult(types.T_bool.ToType(), false, want, wantNulls), op.fn)
				defer fc.Free()
				fc.fnLength = sc.length
				// The second run reuses the result vector and its NULLs.
				for range 2 {
					ok, info := fc.Run()
					require.True(t, ok, "%s %s %s: %s", typ, op.name, sc.name, info)
				}
			}()
		}
	}
}

// TestCompareFixedColumnsLeavesConstantsToTheGenericPath: the typed loop
// takes two columns only, and leaves the result untouched otherwise.
func TestCompareFixedColumnsLeavesConstantsToTheGenericPath(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	mp := proc.Mp()
	column := func(values ...int32) *vector.Vector {
		vec := vector.NewVec(types.T_int32.ToType(), mp)
		for _, v := range values {
			require.NoError(t, vector.AppendFixed(vec, v, false, mp))
		}
		return vec
	}
	left, right := column(1, 2, 3), column(3, 2, 1)
	defer left.Free(mp)
	defer right.Free(mp)
	constant, err := vector.NewConstFixed(types.T_int32.ToType(), int32(2), 3, mp)
	require.NoError(t, err)
	defer constant.Free(mp)

	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), mp)
	defer result.Free()
	rs := vector.MustFunctionResult[bool](result)
	require.NoError(t, result.PreExtendAndReset(3))
	require.True(t, compareFixedColumns(([]*vector.Vector{left, right}), rs, 3, lessThanRows[int32]))
	require.Equal(t, []bool{true, false, false}, vector.MustFixedColNoTypeCheck[bool](result.GetResultVector()))

	for _, parameters := range [][]*vector.Vector{{constant, right}, {left, constant}, {constant, constant}} {
		require.NoError(t, result.PreExtendAndReset(3))
		before := append([]bool(nil), vector.MustFixedColNoTypeCheck[bool](result.GetResultVector())...)
		require.False(t, compareFixedColumns(parameters, rs, 3, lessThanRows[int32]))
		require.Equal(t, before, vector.MustFixedColNoTypeCheck[bool](result.GetResultVector()))
	}
}

// TestCompareFixedColumnConstShapes: the column-against-constant loop takes
// exactly one constant that is not NULL, on either side, mirroring the
// operator for a constant on the left, and leaves the result untouched
// otherwise.
func TestCompareFixedColumnConstShapes(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	mp := proc.Mp()
	column := vector.NewVec(types.T_int32.ToType(), mp)
	defer column.Free(mp)
	for _, v := range []int32{1, 2, 3} {
		require.NoError(t, vector.AppendFixed(column, v, false, mp))
	}
	constant, err := vector.NewConstFixed(types.T_int32.ToType(), int32(2), 3, mp)
	require.NoError(t, err)
	defer constant.Free(mp)
	null := vector.NewConstNull(types.T_int32.ToType(), 3, mp)
	defer null.Free(mp)

	result := vector.NewFunctionResultWrapper(types.T_bool.ToType(), mp)
	defer result.Free()
	rs := vector.MustFunctionResult[bool](result)
	got := func() []bool { return vector.MustFixedColNoTypeCheck[bool](result.GetResultVector()) }
	require.NoError(t, result.PreExtendAndReset(3))
	require.True(t, compareFixedColumnConst([]*vector.Vector{column, constant}, rs, 3, lessThanConstRows[int32], greatThanConstRows[int32]))
	require.Equal(t, []bool{true, false, false}, got(), "x < 2")
	require.NoError(t, result.PreExtendAndReset(3))
	require.True(t, compareFixedColumnConst([]*vector.Vector{constant, column}, rs, 3, lessThanConstRows[int32], greatThanConstRows[int32]))
	require.Equal(t, []bool{false, false, true}, got(), "2 < x")

	for _, parameters := range [][]*vector.Vector{{column, column}, {constant, constant}, {null, column}, {column, null}} {
		require.NoError(t, result.PreExtendAndReset(3))
		before := append([]bool(nil), got()...)
		require.False(t, compareFixedColumnConst(parameters, rs, 3, lessThanConstRows[int32], greatThanConstRows[int32]))
		require.Equal(t, before, got())
	}
}

// TestFixedComparisonsKeepDict: a borrowed DICT column, charged to an
// account too small to flatten it, compares through its codes in every
// shape the typed loops take (a constant on either side, a flat or DICT
// column on either side), gives what the flat column gives, and stays
// DICT.
func TestFixedComparisonsKeepDict(t *testing.T) {
	const n = 8192
	for _, tc := range []struct {
		name  string
		typ   types.Type
		value func(i int) any
	}{
		{"int64", types.T_int64.ToType(), func(i int) any { return int64(i%7) - 3 }},
		{"int32", types.T_int32.ToType(), func(i int) any { return int32(i%7) * 1000 }},
		{"float64", types.T_float64.ToType(), func(i int) any { return float64(i%7) / 2 }},
		{"date", types.T_date.ToType(), func(i int) any { return types.Date(730000 + i%7) }},
	} {
		for _, nullable := range []bool{false, true} {
			t.Run(tc.name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				defer proc.Free()
				mp := proc.Mp()
				src := vector.NewVec(tc.typ, mp)
				defer src.Free(mp)
				other := vector.NewVec(tc.typ, mp)
				defer other.Free(mp)
				for i := 0; i < n; i++ {
					null := nullable && i%11 == 3
					require.NoError(t, vector.AppendAny(src, tc.value(i), null, mp))
					require.NoError(t, vector.AppendAny(other, tc.value(i/3), nullable && i%13 == 5, mp))
				}
				encoded := vector.NewVec(tc.typ, mp)
				defer encoded.Free(mp)
				ok, err := vector.EncodeDict(encoded, src, mp)
				require.NoError(t, err)
				require.True(t, ok)
				bs, err := encoded.MarshalBinary()
				require.NoError(t, err)
				var borrowed vector.Vector
				require.NoError(t, borrowed.UnmarshalBinary(bs))
				reg, err := mpool.NewAllocationAccountRegistry(1, 64)
				require.NoError(t, err)
				acct, err := reg.Open(16 << 10)
				require.NoError(t, err)
				q, err := mp.WithAccount(acct, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
				require.NoError(t, err)
				borrowed.ChargeFlattenTo(q)
				constant := constOf(t, proc, src, n)
				defer constant.Free(mp)
				for _, op := range fixedComparisonOps {
					for _, pair := range [][4]*vector.Vector{
						{src, constant, &borrowed, constant},
						{constant, src, constant, &borrowed},
						{src, other, &borrowed, other},
						{other, src, other, &borrowed},
						{src, src, &borrowed, encoded},
					} {
						want := evalBool(t, proc, op.fn, pair[:2], n)
						require.Equal(t, want, evalBool(t, proc, op.fn, pair[2:], n), op.name)
						require.True(t, borrowed.IsDict(), op.name)
					}
				}
				acct.Seal()
				_, err = reg.Finalize(acct)
				require.NoError(t, err)
			})
		}
	}
}
