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
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func TestCountBatchDenseState(t *testing.T) {
	for _, mode := range []string{"star", "column", "nullable", "constant", "null"} {
		t.Run(mode, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() {
				defer mpool.DeleteMPool(mp)
				require.Zero(t, mp.CurrNB())
			})
			typ := types.T_int64.ToType()
			var exec AggFuncExec
			if mode == "star" {
				exec = newCountStarExec(mp, AggIdOfCountStar, false, []types.Type{typ})
			} else {
				exec = newCountColumnExec(mp, AggIdOfCountColumn, false, []types.Type{typ})
			}
			t.Cleanup(exec.Free)
			count := 2*AggBatchSize + 1
			require.NoError(t, exec.GroupGrow(count))
			groups := []uint64{0, 1, AggBatchSize, AggBatchSize + 1, 1, AggBatchSize + 1, uint64(count)}
			for group := uint64(2); group <= 257; group++ {
				groups = append(groups, group)
			}
			// Revisit cached groups after the 255th local group, including a
			// NULL/skip in the fallback and another destination chunk.
			groups = append(groups, 0, 1, AggBatchSize+1, 1)
			rows := len(groups) + 2
			var vec *vector.Vector
			if mode == "null" {
				vec = vector.NewConstNull(typ, rows, mp)
			} else {
				vec = vector.NewVec(typ, mp)
			}
			t.Cleanup(func() { vec.Free(mp) })
			if mode != "null" {
				require.NoError(t, vector.AppendFixedList(vec, make([]int64, rows), nil, mp))
				if mode == "nullable" {
					vec.GetNulls().Add(3, uint64(rows-2))
				}
				if mode == "constant" {
					vec.ToConst()
					vec.SetLength(rows)
				}
			}
			// Preserve existing int64 addition at the wrap boundary as well as
			// chunk/offset/skip handling. Expected counts do not use BatchFill.
			var state *aggExec
			switch typed := exec.(type) {
			case *countStarExec:
				state = &typed.aggExec
			case *countColumnExec:
				state = &typed.aggExec
			}
			chunkArr[int64](state.state[0].vecs[0])[0] = math.MaxInt64
			want := make([]int64, count)
			want[0] = math.MaxInt64
			for range 2 {
				require.NoError(t, exec.BatchFill(2, nil, []*vector.Vector{vec}))
				require.NoError(t, exec.BatchFill(2, groups, []*vector.Vector{vec}))
				for i, group := range groups {
					if group != 0 && (mode == "star" || !vec.IsNull(uint64(i+2))) {
						want[group-1]++
					}
				}
			}
			results, err := exec.Flush()
			for _, result := range results {
				t.Cleanup(func() { result.Free(result.MPool()) })
			}
			require.NoError(t, err)
			start := 0
			for _, result := range results {
				got := vector.MustFixedColNoTypeCheck[int64](result)
				require.Equal(t, want[start:start+len(got)], got)
				require.False(t, result.HasNull())
				start += len(got)
			}
			require.Equal(t, count, start)
		})
	}
}

// TestCountFillMatchesRowCount checks BatchFill and BulkFill of COUNT(*) and
// COUNT(col) against a count made row by row. It crosses:
//   - the number of groups: around the size that counts through local
//     tables, one chunk, and two chunks;
//   - the batch size: around four rows, around the smallest batch that counts
//     four rows at a time, around the 64 rows of a bitmap word, and just past
//     the rows one set of tables can hold, which only a state that counts
//     through the tables is given (TestCountFillTablesRestartBeforeWrapping
//     has the batches long enough to wrap a counter);
//   - the column's NULLs: none, every third row, one row in 97, a constant,
//     and a constant NULL;
//   - the order of the groups: mixed, in runs of six rows, which the four
//     rows taken at a time straddle, or in runs of forty rows;
//   - unmatched rows, present or not, and the offset of the batch into the
//     column, off and on a word boundary.
func TestCountFillMatchesRowCount(t *testing.T) {
	type unmatchedOffset struct {
		unmatched bool
		offset    int
	}
	unmatchedOffsets := []unmatchedOffset{{false, 5}, {false, 64}, {true, 5}, {true, 64}}
	if testing.Short() {
		unmatchedOffsets = []unmatchedOffset{{false, 5}, {true, 64}}
	}
	for _, mode := range []string{
		"star", "column", "nullable", "sparse", "constant", "null",
		"column/nulls", "nullable/nulls", "sparse/nulls", "constant/nulls", "null/nulls",
	} {
		for _, groupCount := range []int{1, 2, countTableGroups, countTableGroups + 1, 300, AggBatchSize + 9} {
			for _, rows := range []int{
				0, 1, 3, 4, 5, countMinRows - 1, countMinRows, countMinRows + 1, 63, 64, 65, 257,
				countTableRows + 3,
			} {
				// Only the local tables split a batch at countTableRows
				// rows: a batch past it runs where they count, a state of
				// few groups and a column that is not a constant NULL.
				if rows > countTableRows && (groupCount > countTableGroups || mode == "null" || strings.HasSuffix(mode, "/nulls")) {
					continue
				}
				for _, order := range []string{"mixed", "runs", "long runs"} {
					for _, tc := range unmatchedOffsets {
						name := fmt.Sprintf("%s/groups=%d/rows=%d/%s/unmatched=%t/offset=%d", mode, groupCount, rows, order, tc.unmatched, tc.offset)
						t.Run(name, func(t *testing.T) {
							t.Parallel()
							checkCountFill(t, mode, groupCount, rows, order, tc.unmatched, tc.offset)
						})
					}
				}
			}
		}
	}
}

// TestCountFillTablesRestartBeforeWrapping fills batches long enough to wrap
// a uint16 counter of the local tables if they did not restart every
// countTableRows rows. Each takes a different way into the tables: COUNT(*)
// and COUNT(col) without NULLs over two groups in mixed order, whose rows
// reach them four at a time, and COUNT(col) with a NULL in 97 rows, whose
// words without NULLs reach them whatever the groups, over one group and over
// the most groups they take.
func TestCountFillTablesRestartBeforeWrapping(t *testing.T) {
	for _, tc := range []struct {
		mode   string
		groups int
	}{{"star", 2}, {"column", 2}, {"sparse", 1}, {"sparse", countTableGroups}} {
		checkCountFill(t, tc.mode, tc.groups, 5*countTableRows+3, "mixed", false, 5)
	}
}

func checkCountFill(t *testing.T, mode string, groupCount, rows int, order string, unmatched bool, offset int) {
	mp, deletePool := newCountTestPool(t)
	defer deletePool()
	typ := types.T_int64.ToType()
	name := mode
	// A "/nulls" mode counts the NULL rows of a shared COUNT instead.
	mode, nullRows := strings.CutSuffix(mode, "/nulls")
	var exec AggFuncExec
	switch {
	case mode == "star":
		exec = newCountStarExec(mp, AggIdOfCountStar, false, []types.Type{typ})
	case nullRows:
		exec = newCountColumnExec(mp, AggIdOfCountNullRows, false, []types.Type{typ})
	default:
		exec = newCountColumnExec(mp, AggIdOfCountColumn, false, []types.Type{typ})
	}
	// counts reports whether a row counts.
	counts := func(vec *vector.Vector, row int) bool {
		return mode == "star" || nullRows == vec.IsNull(uint64(row))
	}
	defer exec.Free()
	require.NoError(t, exec.GroupGrow(groupCount))
	var vec *vector.Vector
	defer freeCountVector(mp, &vec)
	// The column goes on past the batch, so that a bitmap word reaches past
	// the batch's rows.
	length := rows + offset + 67
	switch mode {
	case "null":
		vec = vector.NewConstNull(typ, length, mp)
	case "constant":
		var err error
		vec, err = vector.NewConstFixed(typ, int64(7), length, mp)
		require.NoError(t, err)
	default:
		vec = vector.NewVec(typ, mp)
		require.NoError(t, vector.AppendFixedList(vec, make([]int64, length), nil, mp))
		every := map[string]int{"nullable": 3, "sparse": 97}[mode]
		for row := 1; every > 0 && row < length; row += every {
			vec.GetNulls().Add(uint64(row))
		}
	}
	groups := make([]uint64, rows)
	want := make([]int64, groupCount)
	for i := range groups {
		var group uint64
		switch {
		case unmatched && i%11 == 5:
			group = GroupNotMatched
		case order == "runs":
			group = uint64((i/6)%groupCount) + 1
		case order == "long runs":
			group = uint64((i/40)%groupCount) + 1
		case i%7 == 0:
			group = 1
		default:
			group = uint64((i*31)%groupCount) + 1
		}
		groups[i] = group
		if group != GroupNotMatched && counts(vec, i+offset) {
			want[group-1]++
		}
	}
	require.NoError(t, exec.BatchFill(offset, groups, []*vector.Vector{vec}))
	// BulkFill counts the whole column into the last group.
	require.NoError(t, exec.BulkFill(groupCount-1, []*vector.Vector{vec}))
	for row := range length {
		if counts(vec, row) {
			want[groupCount-1]++
		}
	}
	results, err := exec.Flush()
	defer freeCountResults(results)
	require.NoError(t, err)
	got := make([]int64, 0, groupCount)
	for _, result := range results {
		got = append(got, vector.MustFixedColNoTypeCheck[int64](result)...)
		require.False(t, result.HasNull())
	}
	require.Equal(t, want, got, "%s, %d groups, %d rows, %s, unmatched %v, offset %d",
		name, groupCount, rows, order, unmatched, offset)
}

// newCountTestPool returns a pool and the function that deletes it, for the
// caller to defer at once: a failing require leaves through the deferred
// calls too. The frees of what the caller allocates from the pool are
// deferred after it, so they run first; unless the test failed, the pool
// must then be empty.
func newCountTestPool(t *testing.T) (*mpool.MPool, func()) {
	mp := mpool.MustNewZero()
	return mp, func() {
		if n := mp.CurrNB(); n != 0 && !t.Failed() {
			t.Errorf("%d bytes left in the pool", n)
		}
		mpool.DeleteMPool(mp)
	}
}

// freeCountVector frees *vec when it was made: it is deferred before the
// vector is, so that a failing require while it is built frees it too.
func freeCountVector(mp *mpool.MPool, vec **vector.Vector) {
	if *vec != nil {
		(*vec).Free(mp)
	}
}

func freeCountResults(results []*vector.Vector) {
	for _, result := range results {
		result.Free(result.MPool())
	}
}

// TestCountBulkFillShortenedVector checks that BulkFill of COUNT(col) counts
// only the rows a vector still has. SetLength shortens a vector and leaves
// the NULLs of the rows it drops in the bitmap, as LIMIT does. BatchFill of
// the same rows into one group is the control, and so is the vector before
// it is shortened.
func TestCountBulkFillShortenedVector(t *testing.T) {
	const rows = 200
	for _, every := range []int{0, 1, 2, 3, 97} {
		// The lengths cross the 64 rows of a bitmap word.
		for _, length := range []int{rows, rows - 1, 129, 128, 65, 64, 63, 2, 1, 0} {
			checkCountShortenedVector(t, rows, every, length)
		}
	}
}

func checkCountShortenedVector(t *testing.T, rows, every, length int) {
	mp, deletePool := newCountTestPool(t)
	defer deletePool()
	typ := types.T_int64.ToType()
	vec := vector.NewVec(typ, mp)
	defer vec.Free(mp)
	require.NoError(t, vector.AppendFixedList(vec, make([]int64, rows), nil, mp))
	// Row 0 is never NULL, so a shortened vector keeps a row to count.
	for row := 1; every > 0 && row < rows; row += every {
		vec.GetNulls().Add(uint64(row))
	}
	vec.SetLength(length)
	var want int64
	for row := range length {
		if !vec.IsNull(uint64(row)) {
			want++
		}
	}
	groups := make([]uint64, length)
	for i := range groups {
		groups[i] = 1
	}
	nulls := int64(length) - want
	got := countColumnOneGroupAllFills(t, mp, vec, groups)
	require.Equal(t, []int64{want, want, nulls, nulls}, got,
		"BulkFill and BatchFill of COUNT and of its NULL rows, a NULL every %d rows, %d of %d rows", every, length, rows)
}

// countColumnOneGroupAllFills returns COUNT(col) of vec into one group,
// filled in bulk and by batch, then the NULL rows counted for a shared COUNT
// the same two ways.
func countColumnOneGroupAllFills(t *testing.T, mp *mpool.MPool, vec *vector.Vector, groups []uint64) []int64 {
	got := make([]int64, 0, 4)
	for _, id := range []int64{AggIdOfCountColumn, AggIdOfCountNullRows} {
		got = append(got, countColumnOneGroup(t, mp, id, vec, groups, true), countColumnOneGroup(t, mp, id, vec, groups, false))
	}
	return got
}

// countColumnOneGroup returns COUNT(col) of vec into one group, or with
// AggIdOfCountNullRows its NULL rows, filled in bulk or by batch with
// groups.
func countColumnOneGroup(t *testing.T, mp *mpool.MPool, id int64, vec *vector.Vector, groups []uint64, bulk bool) int64 {
	exec := newCountColumnExec(mp, id, false, []types.Type{*vec.GetType()})
	defer exec.Free()
	require.NoError(t, exec.GroupGrow(1))
	if bulk {
		require.NoError(t, exec.BulkFill(0, []*vector.Vector{vec}))
	} else {
		require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{vec}))
	}
	results, err := exec.Flush()
	defer freeCountResults(results)
	require.NoError(t, err)
	require.Len(t, results, 1)
	return vector.MustFixedColNoTypeCheck[int64](results[0])[0]
}

// TestCountConstantVectorWithStaleNulls checks that COUNT(col) reads a
// constant vector's nullness from the vector, not from its bitmap. A vector
// shortened to one row, made constant and lengthened again keeps the NULLs of
// the rows it dropped in the bitmap, while each of its rows has the one value
// that is not NULL. A constant built clean and a constant NULL are the
// controls. The row counts cross the smallest batch that counts four rows at
// a time and the 64 rows of a bitmap word.
func TestCountConstantVectorWithStaleNulls(t *testing.T) {
	for _, kind := range []string{"stale", "clean", "null"} {
		for _, rows := range []int{1, 3, countMinRows, 65, 200} {
			checkCountConstant(t, kind, rows)
		}
	}
}

func checkCountConstant(t *testing.T, kind string, rows int) {
	typ := types.T_int64.ToType()
	mp, deletePool := newCountTestPool(t)
	defer deletePool()
	var vec *vector.Vector
	defer freeCountVector(mp, &vec)
	want := int64(rows)
	switch kind {
	case "stale":
		vec = vector.NewVec(typ, mp)
		require.NoError(t, vector.AppendFixedList(vec, make([]int64, 200), nil, mp))
		vec.GetNulls().AddRange(1, 200)
		vec.SetLength(1)
		vec.ToConst()
		vec.SetLength(rows)
		require.False(t, vec.IsConstNull())
		require.True(t, vec.HasNull())
	case "clean":
		var err error
		vec, err = vector.NewConstFixed(typ, int64(7), rows, mp)
		require.NoError(t, err)
	default:
		vec = vector.NewConstNull(typ, rows, mp)
		want = 0
	}
	groups := make([]uint64, rows)
	for i := range groups {
		groups[i] = 1
	}
	nulls := int64(rows) - want
	got := countColumnOneGroupAllFills(t, mp, vec, groups)
	require.Equal(t, []int64{want, want, nulls, nulls}, got,
		"BulkFill and BatchFill of COUNT and of its NULL rows, %s constant, %d rows", kind, rows)
}
