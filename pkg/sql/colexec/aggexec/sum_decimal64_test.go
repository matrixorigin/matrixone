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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// TestGroupSumDecimal64Selection: the group operator's SUM over a Decimal64
// whose result is a Decimal128 runs on the count-free executor; DISTINCT, a
// result that needs Decimal256, AVG, and every other caller keep theirs.
// sumDecimal64Exec is the executor of the definition the group operator
// uses for SUM over DECIMAL64 and INT64 (groupSum128Def).
type sumDecimal64Exec = groupAggExec

func newSumDecimal64Exec(mp *mpool.MPool, aggID int64, param types.Type) *sumDecimal64Exec {
	exec, err := newGroupAggExec(mp, aggID, sum128Def[int64](param), false)
	if err != nil {
		panic(err)
	}
	return exec
}

func TestGroupSumDecimal64Selection(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	narrow, wide := types.New(types.T_decimal64, 15, 2), types.New(types.T_decimal64, 18, 2)
	for _, tc := range []struct {
		name     string
		aggID    int64
		distinct bool
		typ      types.Type
		want     bool
	}{
		{"sum", AggIdOfSum, false, narrow, true},
		{"sum distinct", AggIdOfSum, true, narrow, false},
		{"sum with a Decimal256 result", AggIdOfSum, false, wide, false},
		{"avg", AggIdOfAvg, false, narrow, false},
	} {
		exec, err := MakeGroupAgg(mp, tc.aggID, tc.distinct, nil, nil, tc.typ)
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.want, defName(exec) == "sum128", tc.name)
		exec.Free()
	}
	// A window takes rows back out of its frame and keeps a count for that.
	exec, err := MakeAgg(mp, AggIdOfSum, false, narrow)
	require.NoError(t, err)
	requireKernel(t, exec, "sum_decimal64_fast", types.T_decimal128)
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

// TestSumDecimal64MatchesFastExec checks the count-free SUM against the
// executor it replaces: the same fills, a merge of a second partial state,
// and a save and reload must give the same sums and the same NULL groups. It
// crosses:
//   - the column: no NULLs, a NULL every third row, one row in 97, every
//     row, a constant, and a constant NULL;
//   - the number of groups: one, a few, more than the rows of most batches,
//     so that some groups see no value, and two state chunks;
//   - the batch size: around four rows and around the 64 rows of a bitmap
//     word;
//   - the order of the groups: mixed, runs of six rows, which the four rows
//     taken at a time straddle, and runs of forty;
//   - unmatched rows, present or not, and the offset of the batch into the
//     column, off and on a word boundary.
func TestSumDecimal64MatchesFastExec(t *testing.T) {
	groupCounts := []int{1, 3, 300, AggBatchSize + 9}
	rowCounts := []int{0, 1, 3, 4, 5, 63, 64, 65, 257, 1000}
	type unmatchedOffset struct {
		unmatched bool
		offset    int
	}
	unmatchedOffsets := []unmatchedOffset{{false, 5}, {false, 64}, {true, 5}, {true, 64}}
	if testing.Short() {
		groupCounts = []int{1, 300, AggBatchSize + 9}
		rowCounts = []int{0, 3, 4, 5, 63, 64, 65, 257, 1000}
		unmatchedOffsets = []unmatchedOffset{{false, 5}, {true, 64}}
	}
	for _, mode := range []string{"plain", "nullable", "sparse", "all nulls", "constant", "null"} {
		for _, groupCount := range groupCounts {
			for _, rows := range rowCounts {
				for _, order := range []string{"mixed", "runs", "long runs"} {
					if rows <= 1 && order != "mixed" {
						// Zero or one keyed row has no ordering dimension. Keep every
						// offset because BulkFill/Fill still read rows+offset values.
						continue
					}
					for _, tc := range unmatchedOffsets {
						name := fmt.Sprintf("%s/groups=%d/rows=%d/%s/unmatched=%t/offset=%d", mode, groupCount, rows, order, tc.unmatched, tc.offset)
						t.Run(name, func(t *testing.T) {
							t.Parallel()
							checkSumDecimal64(t, mode, groupCount, rows, order, tc.unmatched, tc.offset)
						})
					}
				}
			}
		}
	}
}

func checkSumDecimal64(t *testing.T, mode string, groupCount, rows int, order string, unmatched bool, offset int) {
	mp := mpool.MustNewZero()
	typ := types.New(types.T_decimal64, 15, 2)
	var vec *vector.Vector
	switch mode {
	case "null":
		vec = vector.NewConstNull(typ, rows+offset, mp)
	case "constant":
		var err error
		negative := int64(-12345)
		vec, err = vector.NewConstFixed(typ, types.Decimal64(negative), rows+offset, mp)
		require.NoError(t, err)
	default:
		vec = vector.NewVec(typ, mp)
		values := make([]types.Decimal64, rows+offset)
		for row := range values {
			// Both signs, up to the 15 digits of the column.
			values[row] = types.Decimal64(int64(row*7919%2001-1000) * 499_999_999_999)
		}
		require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
		// Row 0 is a value except where every row is NULL.
		every := map[string]int{"nullable": 3, "sparse": 97, "all nulls": 1}[mode]
		for row := min(every-1, 1); every > 0 && row < rows+offset; row += every {
			vec.GetNulls().Add(uint64(row))
		}
	}
	groups := make([]uint64, rows)
	for i := range groups {
		switch {
		case unmatched && i%11 == 5:
			groups[i] = GroupNotMatched
		case order == "runs":
			groups[i] = uint64((i/6)%groupCount) + 1
		case order == "long runs":
			groups[i] = uint64((i/40)%groupCount) + 1
		case i%7 == 0:
			groups[i] = 1
		default:
			groups[i] = uint64((i*31)%groupCount) + 1
		}
	}
	all := make([]uint64, groupCount)
	for i := range all {
		all[i] = uint64(i) + 1
	}

	// run does the same work on one kind of executor and returns its results.
	run := func(newExec func() AggFuncExec) []*vector.Vector {
		inputs := []*vector.Vector{vec}
		exec := newExec()
		require.NoError(t, exec.GroupGrow(groupCount))
		// As an operator fills: in parts, here of 100 rows and then of 3, so
		// that later parts meet groups with and without a value.
		for start, step := 0, 100; start < rows; start += step {
			if start >= rows/2 {
				step = 3
			}
			end := min(start+step, rows)
			require.NoError(t, exec.BatchFill(offset+start, groups[start:end], inputs))
		}
		// The whole column into the last group, and single rows into the first.
		require.NoError(t, exec.BulkFill(groupCount-1, inputs))
		for row := 0; row < min(rows+offset, 9); row++ {
			require.NoError(t, exec.Fill(0, row, inputs))
		}
		// A second partial state that leaves most groups without a value.
		partial := newExec()
		require.NoError(t, partial.GroupGrow(groupCount))
		require.NoError(t, partial.BatchFill(offset, groups[:rows/3], inputs))
		require.NoError(t, exec.BatchMerge(partial, 0, all))
		// Its upper half again, into the lower groups.
		require.NoError(t, exec.BatchMerge(partial, groupCount/2, all[:groupCount-groupCount/2]))
		require.NoError(t, exec.BatchMerge(partial, 0, []uint64{uint64(groupCount-1) + 1}))
		partial.Free()

		// Save every group and reload it into a fresh executor.
		flags := [][]uint8{}
		for left := groupCount; left > 0; left -= AggBatchSize {
			chunk := make([]uint8, min(left, AggBatchSize))
			for i := range chunk {
				chunk[i] = 1
			}
			flags = append(flags, chunk)
		}
		var saved bytes.Buffer
		require.NoError(t, exec.SaveIntermediateResult(int64(groupCount), flags, &saved))
		exec.Free()
		restored := newExec()
		require.NoError(t, restored.UnmarshalFromReader(bytes.NewReader(saved.Bytes()), mp))
		results, err := restored.Flush()
		require.NoError(t, err)
		restored.Free()
		return results
	}
	got := run(func() AggFuncExec { return newSumDecimal64Exec(mp, AggIdOfSum, typ) })
	want := run(func() AggFuncExec { return newSumDecimal64FastExec(mp, true, AggIdOfSum, false, typ) })

	name := []any{mode, groupCount, rows, order, unmatched, offset}
	require.Equal(t, len(want), len(got), "%v", name)
	group := 0
	for chunk := range want {
		require.Equal(t, *want[chunk].GetType(), *got[chunk].GetType(), "%v", name)
		require.Equal(t, want[chunk].Length(), got[chunk].Length(), "%v", name)
		wantSums := vector.MustFixedColNoTypeCheck[types.Decimal128](want[chunk])
		gotSums := vector.MustFixedColNoTypeCheck[types.Decimal128](got[chunk])
		for i := range wantSums {
			null := want[chunk].IsNull(uint64(i))
			require.Equal(t, null, got[chunk].IsNull(uint64(i)), "%v, group %d", name, group)
			if !null {
				require.Equal(t, wantSums[i], gotSums[i], "%v, group %d", name, group)
			}
			group++
		}
		want[chunk].Free(mp)
		got[chunk].Free(mp)
	}
	require.Equal(t, groupCount, group, "%v", name)
	vec.Free(mp)
	require.Zero(t, mp.CurrNB(), "%v", name)
	mpool.DeleteMPool(mp)
}

// TestSumDecimal64MarksLateGroups: a group is NULL until a row gives it a
// value, whichever batch that row comes in and wherever the group sits in
// the words of the state's NULLs; a group that only gets NULL rows stays
// NULL.
func TestSumDecimal64MarksLateGroups(t *testing.T) {
	const groupCount = 130
	for _, late := range []uint64{1, 64, 65, 130} {
		for _, lateRows := range []int{1, 70} {
			mp := mpool.MustNewZero()
			typ := types.New(types.T_decimal64, 15, 2)
			// Row i has value i+1; the rows of the group that stays NULL are NULL.
			const rows = 4 * groupCount
			vec := vector.NewVec(typ, mp)
			values := make([]types.Decimal64, rows+lateRows)
			for i := range values {
				values[i] = types.Decimal64(i + 1)
			}
			require.NoError(t, vector.AppendFixedList(vec, values, nil, mp))
			stays := late%groupCount + 1
			first := make([]uint64, rows)
			want := make([]int64, groupCount+1)
			for i := range first {
				first[i] = uint64(i%groupCount) + 1
				switch first[i] {
				case late:
					first[i] = GroupNotMatched
				case stays:
					vec.GetNulls().Add(uint64(i))
				default:
					want[first[i]] += int64(i + 1)
				}
			}
			second := make([]uint64, lateRows)
			for i := range second {
				second[i] = late
				want[late] += int64(rows + i + 1)
			}

			exec := newSumDecimal64Exec(mp, AggIdOfSum, typ)
			require.NoError(t, exec.GroupGrow(groupCount))
			inputs := []*vector.Vector{vec}
			require.NoError(t, exec.BatchFill(0, first, inputs))
			require.NoError(t, exec.BatchFill(rows, second, inputs))
			results, err := exec.Flush()
			require.NoError(t, err)
			require.Len(t, results, 1)
			sums := vector.MustFixedColNoTypeCheck[types.Decimal128](results[0])
			for group := uint64(1); group <= groupCount; group++ {
				name := []any{late, lateRows, group}
				require.Equal(t, group == stays, results[0].IsNull(group-1), "%v", name)
				if group != stays {
					require.Equal(t, types.Decimal128{B0_63: uint64(want[group])}, sums[group-1], "%v", name)
				}
			}
			results[0].Free(mp)
			exec.Free()
			vec.Free(mp)
			require.Zero(t, mp.CurrNB())
			mpool.DeleteMPool(mp)
		}
	}
}

// sumDecimal64Of returns an executor with one group per value; a zero value
// leaves its group without a row, so NULL.
func sumDecimal64Of(t *testing.T, mp *mpool.MPool, values ...int64) *sumDecimal64Exec {
	typ := types.New(types.T_decimal64, 15, 2)
	exec := newSumDecimal64Exec(mp, AggIdOfSum, typ)
	require.NoError(t, exec.GroupGrow(len(values)))
	vec := vector.NewVec(typ, mp)
	defer vec.Free(mp)
	groups := make([]uint64, len(values))
	for i, v := range values {
		require.NoError(t, vector.AppendFixed(vec, types.Decimal64(v), false, mp))
		if v != 0 {
			groups[i] = uint64(i + 1)
		}
	}
	require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{vec}))
	return exec
}

// requireSumDecimal64Result: the result holds exactly these groups, a zero
// for a NULL group, and has NULL marks for no other row.
func requireSumDecimal64Result(t *testing.T, mp *mpool.MPool, exec *sumDecimal64Exec, want ...int64) {
	results, err := exec.Flush()
	require.NoError(t, err)
	group := 0
	for _, result := range results {
		sums := vector.MustFixedColNoTypeCheck[types.Decimal128](result)
		nullGroups := 0
		for i, sum := range sums {
			require.Equal(t, want[group] == 0, result.IsNull(uint64(i)), "group %d", group)
			if want[group] == 0 {
				nullGroups++
			} else {
				require.Equal(t, types.Decimal128{B0_63: uint64(want[group])}, sum, "group %d", group)
			}
			group++
		}
		require.Equal(t, nullGroups, result.NullCount())
		require.Equal(t, nullGroups > 0, result.HasNull())
		require.Equal(t, nullGroups, result.GetNulls().Count())
		result.Free(mp)
	}
	require.Equal(t, len(want), group)
}

// TestSumDecimal64PublishesItsRowsOnly: a state chunk marks every row of its
// capacity NULL, for the groups still to come. The result carries none of
// those marks: it has a NULL for each group without a value and no other.
func TestSumDecimal64PublishesItsRowsOnly(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, values := range [][]int64{
		{5, 7},
		{5, 0, 7},
		{0},
		{0, 0, 0},
	} {
		exec := sumDecimal64Of(t, mp, values...)
		requireSumDecimal64Result(t, mp, exec, values...)
		exec.Free()
	}

	// Two chunks, the second one short and with a NULL group.
	values := make([]int64, AggBatchSize+5)
	for i := range values {
		values[i] = int64(i + 1)
	}
	values[AggBatchSize+2] = 0
	exec := sumDecimal64Of(t, mp, values...)
	requireSumDecimal64Result(t, mp, exec, values...)
	exec.Free()

	require.Zero(t, mp.CurrNB())
	mpool.DeleteMPool(mp)
}

// TestSumDecimal64PartialCarriesItsRowsOnly: the partial result of a chunk
// holds the chunk's groups and their NULLs, not the marks of the rows the
// chunk has not grown into; the chunk keeps those, so a group that comes
// later still starts NULL. The partial merges as the state it was taken from.
func TestSumDecimal64PartialCarriesItsRowsOnly(t *testing.T) {
	mp := mpool.MustNewZero()

	partialOf := func(values ...int64) []byte {
		exec := sumDecimal64Of(t, mp, values...)
		defer exec.Free()
		var partial bytes.Buffer
		require.NoError(t, exec.SaveIntermediateResultOfChunk(0, &partial))
		return partial.Bytes()
	}
	// Without a NULL group the partial has no NULLs at all, and with one it
	// grows by the few bytes that mark three rows, not by a chunk's worth.
	populated := partialOf(5, 6, 7)
	withNull := partialOf(5, 0, 7)
	require.Less(t, len(populated), 160)
	require.Greater(t, len(withNull), len(populated))
	require.Less(t, len(withNull), len(populated)+64)

	source := sumDecimal64Of(t, mp, 5, 0, 7)
	var partial bytes.Buffer
	require.NoError(t, source.SaveIntermediateResultOfChunk(0, &partial))
	// The source is unchanged by the save: its next groups start NULL.
	require.NoError(t, source.GroupGrow(2))
	requireSumDecimal64Result(t, mp, source, 5, 0, 7, 0, 0)
	source.Free()

	typ := types.New(types.T_decimal64, 15, 2)
	restored := newSumDecimal64Exec(mp, AggIdOfSum, typ)
	require.NoError(t, restored.UnmarshalFromReader(bytes.NewReader(partial.Bytes()), mp))
	require.Equal(t, 3, restored.GetNumGroups())

	// A value onto a value, a NULL onto a NULL, a value onto a NULL, and a
	// NULL onto a value; the last group gets nothing.
	target := sumDecimal64Of(t, mp, 100, 0, 0, 200, 0)
	require.NoError(t, target.BatchMerge(restored, 0, []uint64{1, 2, 3}))
	require.NoError(t, target.BatchMerge(restored, 1, []uint64{4}))
	requireSumDecimal64Result(t, mp, target, 105, 0, 7, 200, 0)
	target.Free()

	// The restored state is a result of its own, too.
	requireSumDecimal64Result(t, mp, restored, 5, 0, 7)
	restored.Free()

	require.Zero(t, mp.CurrNB())
	mpool.DeleteMPool(mp)
}
