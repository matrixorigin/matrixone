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

package aggexec

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// A narrow sum state is an in-memory form only. Its oracle is the same
// executor made wide before its first row: given the same calls, the two must
// flush the same results and write byte-identical intermediate and spill
// states, whether the narrow sums stay narrow, overflow int64 in the middle
// of a call, or meet a value that does not fit int64.

const narrowTestGroups = 2*AggBatchSize + 1000

type narrowTestCase struct {
	name  string
	param types.Type
	// value returns row i's unscaled value; null reports a NULL row.
	value func(r *rand.Rand, i int) (lo, hi uint64, null bool)
	// staysNarrow reports whether every chunk must stay narrow.
	staysNarrow bool
}

func narrowTestCases() []narrowTestCase {
	small := func(r *rand.Rand, i int) (uint64, uint64, bool) {
		v := r.Int63n(2_000_000) - 1_000_000
		return uint64(v), uint64(v >> 63), i%97 == 0
	}
	// Close to the largest DECIMAL64 value: a hot group's sum leaves int64
	// after about ten of its rows (narrowTestGroupIDs), in the middle of a call.
	large := func(r *rand.Rand, i int) (uint64, uint64, bool) {
		v := int64(999_999_999_999_999_999) - r.Int63n(1<<40)
		if i%7 == 0 {
			v = -v
		}
		return uint64(v), uint64(v >> 63), false
	}
	var cases []narrowTestCase
	for _, p := range []types.Type{types.New(types.T_decimal64, 18, 2), types.New(types.T_decimal128, 38, 4)} {
		cases = append(cases,
			narrowTestCase{name: p.String() + "/fits", param: p, value: small, staysNarrow: true},
			narrowTestCase{name: p.String() + "/overflows", param: p, value: large})
	}
	// A Decimal128 value beyond int64 widens the state by itself.
	wideValue := func(r *rand.Rand, i int) (uint64, uint64, bool) {
		if i == 3000 {
			return 5, 1, false // 2^64 + 5
		}
		return small(r, i)
	}
	cases = append(cases, narrowTestCase{
		name: "decimal128/wide-value", param: types.New(types.T_decimal128, 38, 4), value: wideValue})
	return cases
}

func narrowTestInput(t *testing.T, mp *mpool.MPool, tc narrowTestCase, rows int) *vector.Vector {
	r := rand.New(rand.NewSource(1))
	vec := vector.NewVec(tc.param, mp)
	for i := range rows {
		lo, hi, null := tc.value(r, i)
		var err error
		switch tc.param.Oid {
		case types.T_decimal64:
			err = vector.AppendFixed(vec, types.Decimal64(lo), null, mp)
		case types.T_decimal128:
			err = vector.AppendFixed(vec, types.Decimal128{B0_63: lo, B64_127: hi}, null, mp)
		}
		require.NoError(t, err)
	}
	return vec
}

func narrowTestGroupIDs(rows int) []uint64 {
	r := rand.New(rand.NewSource(2))
	groups := make([]uint64, rows)
	for i := range groups {
		switch {
		case i%101 == 0:
			groups[i] = GroupNotMatched
		case i%4 == 0:
			groups[i] = uint64(i%8) + 1 // a few hot groups
		default:
			groups[i] = uint64(r.Intn(narrowTestGroups)) + 1
		}
	}
	return groups
}

// narrowTestExec is a group aggregate whose state can be widened.
type narrowTestExec interface {
	GroupAggFuncExec
	widenIfNarrow() error
}

func newNarrowTestExec(t *testing.T, mp *mpool.MPool, id int64, param types.Type, wide bool) narrowTestExec {
	exec, err := MakeGroupAgg(mp, id, false, nil, nil, param)
	require.NoError(t, err)
	SyncAggregatorsToChunkSize([]AggFuncExec{exec}, AggBatchSize)
	require.NoError(t, exec.GroupGrow(narrowTestGroups))
	n, ok := exec.(narrowTestExec)
	require.True(t, ok, "%T", exec)
	if wide {
		require.NoError(t, n.widenIfNarrow())
	}
	return n
}

func narrowTestChunks(t *testing.T, exec AggFuncExec) []aggState {
	if e, ok := exec.(*groupAggExec); ok {
		return e.state
	}
	t.Fatalf("unexpected executor %T", exec)
	return nil
}

func encodedFlush(t *testing.T, exec AggFuncExec) []byte {
	vecs, err := exec.Flush()
	require.NoError(t, err)
	var out bytes.Buffer
	for _, v := range vecs {
		b, err := v.MarshalBinary()
		require.NoError(t, err)
		out.Write(b)
		v.Free(v.MPool())
	}
	return out.Bytes()
}

func TestNarrowSumStateMatchesWideState(t *testing.T) {
	const rows = 40_000
	for _, tc := range narrowTestCases() {
		for _, id := range []int64{AggIdOfSum, AggIdOfAvg} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, id), func(t *testing.T) {
				mp := mpool.MustNewZero()
				defer func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) }()
				input := narrowTestInput(t, mp, tc, rows)
				defer input.Free(mp)
				groups := narrowTestGroupIDs(rows)

				narrow := newNarrowTestExec(t, mp, id, tc.param, false)
				defer narrow.Free()
				wide := newNarrowTestExec(t, mp, id, tc.param, true)
				defer wide.Free()
				for _, chunk := range narrowTestChunks(t, narrow) {
					require.True(t, isNarrow(chunk.vecs[0]), "a decimal sum starts narrow")
				}

				// Calls of the group operator's size, and one single row.
				fill := func(exec AggFuncExec) {
					for start := 0; start < rows; start += 256 {
						end := min(start+256, rows)
						require.NoError(t, exec.BatchFill(start, groups[start:end], []*vector.Vector{input}))
					}
				}
				fill(narrow)
				fill(wide)

				narrowed := false
				for _, chunk := range narrowTestChunks(t, narrow) {
					narrowed = narrowed || isNarrow(chunk.vecs[0])
				}
				if tc.staysNarrow {
					for _, chunk := range narrowTestChunks(t, narrow) {
						require.True(t, isNarrow(chunk.vecs[0]))
					}
				} else {
					require.False(t, narrowed, "a sum beyond int64 widens every chunk")
				}

				// The intermediate and spill encodings and the partial columns
				// are unchanged.
				flags := make([][]uint8, len(narrowTestChunks(t, wide)))
				for i, chunk := range narrowTestChunks(t, wide) {
					flags[i] = bytes.Repeat([]byte{1}, int(chunk.length))
					flags[i][0] = 0
				}
				encode := func(exec narrowTestExec) (all []byte, chunk [][]byte, spill []byte) {
					var a, s bytes.Buffer
					require.NoError(t, exec.SaveIntermediateResult(int64(narrowTestGroups), flags, &a))
					chunk = partialBytes(t, exec, 1, mp)
					require.NoError(t, exec.SaveSpillIntermediateRows(2, []int64{0, 7, 999}, &s))
					return a.Bytes(), chunk, s.Bytes()
				}
				na, nc, ns := encode(narrow)
				wa, wc, ws := encode(wide)
				require.Equal(t, wa, na)
				require.Equal(t, wc, nc)
				require.Equal(t, ws, ns)
				if tc.staysNarrow {
					// Writing reads a wire view; the state itself stays narrow.
					require.True(t, isNarrow(narrowTestChunks(t, narrow)[1].vecs[0]))
				}

				// The partial columns are of the declared state types, and a
				// loaded state flushes as the wide one does.
				require.Equal(t, wide.PartialTypes(), narrow.PartialTypes())
				cols := partialColumns(t, narrow, 1, mp)
				for i, col := range cols {
					require.Equal(t, narrow.PartialTypes()[i], *col.GetType())
				}
				decoded := newNarrowTestExec(t, mp, id, tc.param, false)
				defer decoded.Free()
				require.NoError(t, decoded.LoadPartial(cols, mp))
				freeVecs(cols, mp)
				for _, chunk := range narrowTestChunks(t, decoded) {
					require.False(t, isNarrow(chunk.vecs[0]), "decoded chunks keep the wire type")
				}
				respilled := newNarrowTestExec(t, mp, id, tc.param, false)
				defer respilled.Free()
				require.NoError(t, respilled.UnmarshalSpillFromReader(bytes.NewReader(ns), mp))
				var again bytes.Buffer
				require.NoError(t, respilled.SaveSpillIntermediateRows(0, []int64{0, 1, 2}, &again))
				require.Equal(t, ws, again.Bytes())

				require.Equal(t, encodedFlush(t, wide), encodedFlush(t, narrow))
			})
		}
	}
}

// A narrow state merges into a narrow one, and a single-row Fill after
// narrow calls widens the state first: both end where the wide state does.
func TestNarrowSumStateMergeAndRowFill(t *testing.T) {
	const rows = 20_000
	for _, tc := range narrowTestCases() {
		for _, id := range []int64{AggIdOfSum, AggIdOfAvg} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, id), func(t *testing.T) {
				mp := mpool.MustNewZero()
				defer func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) }()
				input := narrowTestInput(t, mp, tc, rows)
				defer input.Free(mp)
				groups := narrowTestGroupIDs(rows)
				vecs := []*vector.Vector{input}

				wide := newNarrowTestExec(t, mp, id, tc.param, true)
				defer wide.Free()
				require.NoError(t, wide.BatchFill(0, groups, vecs))

				left := newNarrowTestExec(t, mp, id, tc.param, false)
				defer left.Free()
				right := newNarrowTestExec(t, mp, id, tc.param, false)
				defer right.Free()
				half := rows / 2
				require.NoError(t, left.BatchFill(0, groups[:half-1], vecs))
				// One row through Fill, between two narrow calls.
				if g := groups[half-1]; g != GroupNotMatched {
					require.NoError(t, left.Fill(int(g-1), half-1, vecs))
				}
				require.NoError(t, right.BatchFill(half, groups[half:], vecs))
				identity := make([]uint64, narrowTestGroups)
				for i := range identity {
					identity[i] = uint64(i) + 1
				}
				require.NoError(t, left.BatchMerge(right, 0, identity))
				require.Equal(t, encodedFlush(t, wide), encodedFlush(t, left))
			})
		}
	}
}

// The wire scratch is charged to the aggregate's allocation account like its
// chunks, and released with them.
func TestNarrowSumStateReleasesItsAccount(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()); mpool.DeleteMPool(mp) }()
	_, account, allocation := newTestAggregateAllocation(t)
	param := types.New(types.T_decimal128, 38, 4)
	exec, err := MakeGroupAgg(mp, AggIdOfSum, false, allocation, nil, param)
	require.NoError(t, err)
	SyncAggregatorsToChunkSize([]AggFuncExec{exec}, AggBatchSize)
	require.NoError(t, exec.GroupGrow(narrowTestGroups))
	input := narrowTestInput(t, mp, narrowTestCases()[2], 1000)
	defer input.Free(mp)
	require.NoError(t, exec.BatchFill(0, narrowTestGroupIDs(1000), []*vector.Vector{input}))
	require.True(t, isNarrow(narrowTestChunks(t, exec)[0].vecs[0]))
	var spill bytes.Buffer
	before := account.Snapshot().Used
	require.NoError(t, exec.SaveSpillIntermediateRows(0, []int64{0, 1}, &spill))
	require.NotNil(t, exec.(*groupAggExec).wireScratch)
	require.Greater(t, account.Snapshot().Used, before, "the scratch is charged")
	exec.Free()
	require.NoError(t, exec.ClearAllocationAccount(allocation))
	require.Zero(t, account.Snapshot().Used)
}

// A batch fill of one row keeps a narrow state narrow: the group operator
// fills in slices of hashmap.UnitLimit rows, so most batches end in one.
func TestNarrowSumStateOneRowBatchStaysNarrow(t *testing.T) {
	for _, tc := range []struct {
		name  string
		id    int64
		param types.Type
	}{
		{"sum/decimal64", AggIdOfSum, types.New(types.T_decimal64, 15, 2)},
		{"avg/decimal64", AggIdOfAvg, types.New(types.T_decimal64, 15, 2)},
		{"sum/decimal128", AggIdOfSum, types.New(types.T_decimal128, 20, 2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			exec, err := MakeAgg(mp, tc.id, false, tc.param)
			require.NoError(t, err)
			ae := &exec.(*groupAggExec).aggExec
			require.True(t, ae.narrowState)
			input := vector.NewVec(tc.param, mp)
			defer func() {
				input.Free(mp)
				exec.Free()
				require.Zero(t, mp.CurrNB())
			}()
			for _, v := range []int64{100, 250, 700} {
				if tc.param.Oid == types.T_decimal64 {
					require.NoError(t, vector.AppendFixed(input, types.Decimal64(v), false, mp))
				} else {
					require.NoError(t, vector.AppendFixed(input, types.Decimal128{B0_63: uint64(v)}, false, mp))
				}
			}
			require.NoError(t, exec.GroupGrow(1000))
			require.NoError(t, exec.BatchFill(0, []uint64{1, 500}, []*vector.Vector{input}))
			require.NoError(t, exec.BatchFill(2, []uint64{1}, []*vector.Vector{input}))
			require.NoError(t, exec.BatchFill(2, []uint64{GroupNotMatched}, []*vector.Vector{input}))
			require.True(t, ae.narrowState, "a one-row fill widened the state")

			vecs, err := exec.Flush()
			require.NoError(t, err)
			defer func() {
				for _, v := range vecs {
					v.Free(mp)
				}
			}()
			got := vecs[0]
			require.Equal(t, 1000, got.Length())
			// Group 1 sums 1.00+7.00 over two rows, group 500 is 2.50.
			first, last := "8.00", "2.50"
			if tc.id == AggIdOfAvg {
				first = "4.00"
			}
			require.Contains(t, got.RowToString(0), first)
			require.Contains(t, got.RowToString(499), last)
			require.True(t, got.IsNull(1))
		})
	}
}

// The argument is a non-NULL coefficient at the declared expression scale.
// Compare every chunk with an executor that starts wide, including when the
// first overflow occurs after a prefix of already committed additions.
func TestGroupedDecimalInt64Argument(t *testing.T) {
	const off = 2
	param := types.New(types.T_decimal128, 38, 4)
	for _, tc := range []struct {
		name                   string
		first, delta           int64
		widenBefore, wideAfter bool
	}{
		{"fits", -75, 12, false, false},
		{"overflow", 1<<63 - 1, 1, false, true},
		{"underflow", -1 << 63, -1, false, true},
		{"widen between evaluation and fill", 12, -7, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer func() { require.Zero(t, mp.CurrNB()) }()
			want := newNarrowTestExec(t, mp, AggIdOfSum, param, true)
			defer want.Free()
			got := newNarrowTestExec(t, mp, AggIdOfSum, param, false)
			defer got.Free()
			f := got.(Int64DecimalFiller)
			require.True(t, f.PrefersInt64Input())
			if tc.widenBefore {
				require.NoError(t, got.widenIfNarrow())
			}
			groups := []uint64{AggBatchSize + 1, GroupNotMatched, 1, narrowTestGroups, AggBatchSize + 1, 1, narrowTestGroups}
			vals := []int64{123, 456, tc.first, 999, -73, 19, tc.delta, 15, -19}
			v := vector.NewVec(param, mp)
			defer v.Free(mp)
			for _, x := range vals {
				require.NoError(t, vector.AppendFixed(v, types.Decimal128{B0_63: uint64(x), B64_127: uint64(x >> 63)}, false, mp))
			}
			require.NoError(t, want.BatchFill(off, groups, []*vector.Vector{v}))
			require.NoError(t, f.BatchFillInt64(off, groups, vals, nil))
			require.Equal(t, !tc.wideAfter, f.PrefersInt64Input())
			for i := range narrowTestChunks(t, got) {
				require.Equal(t, partialBytes(t, want, i, mp), partialBytes(t, got, i, mp))
			}
			require.Equal(t, encodedFlush(t, want), encodedFlush(t, got))
		})
	}
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	avg := newNarrowTestExec(t, mp, AggIdOfAvg, param, false)
	defer avg.Free()
	require.False(t, avg.(Int64DecimalFiller).PrefersInt64Input())
}

// Group growth and a spill reset can change the chunk count after the
// argument has been evaluated. Neither should widen a sum that still fits.
func TestGroupedDecimalInt64StateChanges(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	newSum := func(n int) *groupAggExec {
		sum, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, types.New(types.T_decimal128, 38, 4))
		require.NoError(t, err)
		SyncAggregatorsToChunkSize([]AggFuncExec{sum}, AggBatchSize)
		require.NoError(t, sum.GroupGrow(n))
		return sum.(*groupAggExec)
	}
	const before = 64 * AggBatchSize
	sum := newSum(before)
	defer sum.Free()
	require.True(t, sum.PrefersInt64Input())
	vals := []int64{-32, 123, 456}
	require.NoError(t, sum.BatchFillInt64(0, []uint64{before}, vals, nil))
	require.NoError(t, sum.GroupGrow(1))
	require.False(t, sum.PrefersInt64Input())
	require.NoError(t, sum.BatchFillInt64(1, []uint64{before, before + 1}, vals, nil))
	check := func(s *groupAggExec, i int, want int64) {
		v := s.state[i/AggBatchSize].vecs[0]
		require.True(t, isNarrow(v))
		require.False(t, v.IsNull(uint64(i%AggBatchSize)))
		require.Equal(t, want, vector.GetFixedAtWithTypeCheck[int64](v, i%AggBatchSize))
	}
	check(sum, before-1, 91)
	check(sum, before, 456)

	// A retry retains the evaluated coefficients but starts a new executor.
	retry := newSum(33)
	defer retry.Free()
	require.False(t, retry.PrefersInt64Input())
	require.NoError(t, retry.BatchFillInt64(0, []uint64{33, 1, 33}, vals, nil))
	check(retry, 0, 123)
	check(retry, 32, 424)
}
