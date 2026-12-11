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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// sumArgTypes are the arguments whose group SUM runs on sum64Exec or
// sum128Exec, with a value for each row: small integers over their range,
// INT64 near ±2^62 and UINT64 above 2^63, whose sums need 128 bits, and
// floats whose sums are exact, so that any order of adding gives the same.
var sumArgTypes = []struct {
	typ   types.Type
	value func(row int) any
	wide  bool // sum128Exec
}{
	{types.T_int8.ToType(), func(row int) any { return int8(row%201 - 100) }, false},
	{types.T_int16.ToType(), func(row int) any { return int16(row*7919%60001 - 30000) }, false},
	{types.T_year.ToType(), func(row int) any { return types.MoYear(1900 + row%200) }, false},
	{types.T_uint8.ToType(), func(row int) any { return uint8(row % 251) }, false},
	{types.T_uint16.ToType(), func(row int) any { return uint16(row * 7919 % 65521) }, false},
	{types.T_uint32.ToType(), func(row int) any { return uint32(row) * 2654435761 }, false},
	{types.T_float32.ToType(), func(row int) any { return float32(row%1000)/4 - 100 }, false},
	{types.T_float64.ToType(), func(row int) any { return float64(row*7919%100003)/8 - 6000 }, false},
	{types.T_int32.ToType(), func(row int) any { return int32(uint32(row) * 2654435761) }, true},
	{types.T_int64.ToType(), func(row int) any { return int64(1)<<62 - int64(row%3)<<62 + int64(row) }, true},
	{types.T_uint64.ToType(), func(row int) any { return uint64(1)<<63 + uint64(row)*0x9E3779B97F4A7C15>>1 }, true},
	{types.New(types.T_decimal64, 15, 2), func(row int) any { return types.Decimal64(int64(row*7919%100003) - 50000) }, true},
}

// sumBatch is a batch of rows and the group of each, 0 for none.
type sumBatch struct {
	vec    *vector.Vector
	groups []uint64
}

// sumInput builds batches of rows over groups: rows of a random group, runs
// of 32 rows of one group, or the groups in order; mode adds NULLs every 7th
// row or every 100th (so that some 64-row words have none), makes every row
// NULL, or makes the column a constant.
func sumInput(t *testing.T, mp *mpool.MPool, typ types.Type, value func(int) any, groups, rows int, order, mode string) []sumBatch {
	var batches []sumBatch
	seed := uint64(7)
	for start := 0; start < rows; start += AggBatchSize {
		n := min(AggBatchSize, rows-start)
		var vec *vector.Vector
		switch mode {
		case "constant":
			vec = vector.NewVec(typ, mp)
			require.NoError(t, vector.AppendAny(vec, value(start), false, mp))
			vec.ToConst()
			vec.SetLength(n)
		case "const-null":
			vec = vector.NewConstNull(typ, n, mp)
		default:
			vec = vector.NewVec(typ, mp)
			for i := range n {
				row := start + i
				isNull := mode == "nulls" && row%7 == 0 || mode == "sparse" && row%100 == 0 || mode == "all-null"
				// A NULL row keeps a value, as one may after a filter, so
				// that a loop adding it gives a wrong sum.
				if err := vector.AppendAny(vec, value(row), false, mp); err != nil {
					t.Fatal(err)
				}
				if isNull {
					vec.SetNull(uint64(i))
				}
			}
		}
		ids := make([]uint64, n)
		for i := range ids {
			row := start + i
			seed = seed*6364136223846793005 + 1442695040888963407
			group := int(seed>>33) % groups
			switch order {
			case "runs":
				group = row / 32 % groups
			case "sorted":
				group = row * groups / rows
			}
			if row%13 != 5 { // every 13th row matches no group
				ids[i] = uint64(group) + 1
			}
		}
		batches = append(batches, sumBatch{vec, ids})
	}
	return batches
}

func fillSum(t *testing.T, exec AggFuncExec, batches []sumBatch) {
	for _, b := range batches {
		require.NoError(t, exec.BatchFill(0, b.groups, []*vector.Vector{b.vec}))
	}
}

// requireSameSum flushes both executors and requires the same rows.
func requireSameSum(t *testing.T, mp *mpool.MPool, got, want AggFuncExec) {
	gotVecs, err := got.Flush()
	require.NoError(t, err)
	wantVecs, err := want.Flush()
	require.NoError(t, err)
	var gotRows, wantRows []string
	for _, vecs := range []struct {
		from []*vector.Vector
		to   *[]string
	}{{gotVecs, &gotRows}, {wantVecs, &wantRows}} {
		for _, vec := range vecs.from {
			for i := range vec.Length() {
				*vecs.to = append(*vecs.to, vec.RowToString(i))
			}
			vec.Free(mp)
		}
	}
	require.Equal(t, wantRows, gotRows)
}

// TestGroupSumMatchesTheCountingExecutor: the group operator's SUM over
// integers and floats returns what the executor makeAgg builds returns, for
// every argument type and input shape, filled at once or merged from two
// halves.
func TestGroupSumMatchesTheCountingExecutor(t *testing.T) {
	groupCounts := []int{1, 2, 4, 16, 17, 300, AggBatchSize + 808}
	if testing.Short() {
		// Keep a small state, the local-table boundary, and two state chunks.
		groupCounts = []int{1, 300, AggBatchSize + 808}
	}
	for _, arg := range sumArgTypes {
		for _, groups := range groupCounts {
			for _, order := range []string{"random", "runs", "sorted"} {
				for _, mode := range []string{"plain", "nulls", "sparse", "all-null", "constant", "const-null"} {
					name := fmt.Sprintf("%s/groups=%d/%s/%s", arg.typ.String(), groups, order, mode)
					t.Run(name, func(t *testing.T) {
						t.Parallel()
						mp := mpool.MustNewZero()
						// Two batches are sufficient to compare whole execution with a
						// two-sided BatchMerge; the third repeated batch adds no oracle.
						rows := max(2*AggBatchSize, 2*groups)
						batches := sumInput(t, mp, arg.typ, arg.value, groups, rows, order, mode)
						require.GreaterOrEqual(t, len(batches), 2)
						make2 := func() (AggFuncExec, AggFuncExec) {
							got, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, arg.typ)
							require.NoError(t, err)
							if arg.wide {
								require.IsType(t, newGroupSum128Exec(mp, AggIdOfSum, arg.typ), got)
							} else {
								require.IsType(t, newGroupSum64Exec(mp, AggIdOfSum, arg.typ), got)
							}
							want, err := MakeAgg(mp, AggIdOfSum, false, arg.typ)
							require.NoError(t, err)
							require.NoError(t, got.GroupGrow(groups))
							require.NoError(t, want.GroupGrow(groups))
							return got, want
						}

						got, want := make2()
						fillSum(t, got, batches)
						fillSum(t, want, batches)
						requireSameSum(t, mp, got, want)
						got.Free()
						want.Free()

						// Two halves, the second merged into the first, against
						// the whole.
						got, want = make2()
						other, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, arg.typ)
						require.NoError(t, err)
						require.NoError(t, other.GroupGrow(groups))
						half := len(batches) / 2
						fillSum(t, got, batches[:half])
						fillSum(t, other, batches[half:])
						for start := 0; start < groups; start += AggBatchSize {
							ids := make([]uint64, min(AggBatchSize, groups-start))
							for i := range ids {
								ids[i] = uint64(start+i) + 1
							}
							require.NoError(t, got.(GroupAggFuncExec).BatchMerge(other, start, ids))
						}
						fillSum(t, want, batches)
						requireSameSum(t, mp, got, want)
						got.Free()
						want.Free()
						other.Free()
						for _, b := range batches {
							b.vec.Free(mp)
						}
						require.Zero(t, mp.CurrNB())
					})
				}
			}
		}
	}
}

// TestGroupSumRowAndBulkFills: Fill and BulkFill, which a scalar SUM uses,
// add as BatchFill does.
func TestGroupSumRowAndBulkFills(t *testing.T) {
	for _, arg := range sumArgTypes {
		t.Run(arg.typ.String(), func(t *testing.T) {
			mp := mpool.MustNewZero()
			batches := sumInput(t, mp, arg.typ, arg.value, 3, 2*AggBatchSize, "random", "nulls")
			got, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, arg.typ)
			require.NoError(t, err)
			want, err := MakeAgg(mp, AggIdOfSum, false, arg.typ)
			require.NoError(t, err)
			require.NoError(t, got.GroupGrow(3))
			require.NoError(t, want.GroupGrow(3))
			for _, b := range batches {
				vectors := []*vector.Vector{b.vec}
				// Group 0 in bulk, the others row by row.
				require.NoError(t, got.BulkFill(0, vectors))
				require.NoError(t, want.BulkFill(0, vectors))
				for row, group := range b.groups {
					if group > 1 {
						require.NoError(t, got.Fill(int(group-1), row, vectors))
						require.NoError(t, want.Fill(int(group-1), row, vectors))
					}
				}
				b.vec.Free(mp)
			}
			requireSameSum(t, mp, got, want)
			got.Free()
			want.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

// TestGroupSumPartialRoundTrip: a chunk's partial result restores into the
// same sums, NULL groups included.
func TestGroupSumPartialRoundTrip(t *testing.T) {
	for _, arg := range sumArgTypes {
		t.Run(arg.typ.String(), func(t *testing.T) {
			mp := mpool.MustNewZero()
			batches := sumInput(t, mp, arg.typ, arg.value, 40, AggBatchSize, "random", "nulls")
			source, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, arg.typ)
			require.NoError(t, err)
			require.NoError(t, source.GroupGrow(41)) // group 41 has no row
			fillSum(t, source, batches)
			var partial bytes.Buffer
			require.NoError(t, source.SaveIntermediateResultOfChunk(0, &partial))
			restored, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, arg.typ)
			require.NoError(t, err)
			require.NoError(t, restored.UnmarshalFromReader(bytes.NewReader(partial.Bytes()), mp))
			requireSameSum(t, mp, restored, source)
			for _, b := range batches {
				b.vec.Free(mp)
			}
			source.Free()
			restored.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

// TestGroupSumOutOfRange: an integer sum that leaves its 64 bits fails as it
// does on the executor makeAgg builds, whichever way it is added; a float sum
// reaches an infinity.
func TestGroupSumOutOfRange(t *testing.T) {
	for _, tc := range []struct {
		typ   types.Type
		start func(*vector.Vector)
		value any
		err   string
	}{
		{types.T_int16.ToType(), func(v *vector.Vector) {
			vector.MustFixedColNoTypeCheck[int64](v)[0] = math.MaxInt64 - 5
		}, int16(10), "(9223372036854775802 + 10)"},
		{types.T_int8.ToType(), func(v *vector.Vector) {
			vector.MustFixedColNoTypeCheck[int64](v)[0] = math.MinInt64 + 5
		}, int8(-10), "(-9223372036854775803 + -10)"},
		{types.T_uint32.ToType(), func(v *vector.Vector) {
			vector.MustFixedColNoTypeCheck[uint64](v)[0] = math.MaxUint64 - 5
		}, uint32(10), "(18446744073709551610 + 10)"},
		{types.T_float64.ToType(), func(v *vector.Vector) {
			vector.MustFixedColNoTypeCheck[float64](v)[0] = math.MaxFloat64
		}, math.MaxFloat64, ""},
	} {
		for _, fill := range []string{"row", "bulk", "batch", "runs", "chunks", "merge"} {
			t.Run(tc.typ.String()+"/"+fill, func(t *testing.T) {
				mp := mpool.MustNewZero()
				exec, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, tc.typ)
				require.NoError(t, err)
				groups := 2
				if fill == "chunks" {
					groups = AggBatchSize + 1
				}
				require.NoError(t, exec.GroupGrow(groups))
				base, ok := exec.(interface{ singleGroupReuseState() (*aggExec, bool) }).singleGroupReuseState()
				require.True(t, ok)
				state := base.state[0].vecs[0]
				tc.start(state)
				state.UnsetNull(0)

				vec := vector.NewVec(tc.typ, mp)
				for range 8 {
					require.NoError(t, vector.AppendAny(vec, tc.value, false, mp))
				}
				vectors := []*vector.Vector{vec}
				ones := []uint64{1, 1, 1, 1, 1, 1, 1, 1}
				switch fill {
				case "row":
					err = exec.Fill(0, 0, vectors)
				case "bulk":
					err = exec.BulkFill(0, vectors)
				case "batch":
					err = exec.BatchFill(0, []uint64{2, 1, 2, 1, 2, 1, 2, 1}, vectors)
				case "runs", "chunks":
					err = exec.BatchFill(0, ones, vectors)
				case "merge":
					other, merr := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, tc.typ)
					require.NoError(t, merr)
					require.NoError(t, other.GroupGrow(1))
					require.NoError(t, other.BatchFill(0, ones, vectors))
					err = exec.(GroupAggFuncExec).BatchMerge(other, 0, []uint64{1})
					other.Free()
				}
				vec.Free(mp)
				if tc.err == "" {
					require.NoError(t, err)
					results, ferr := exec.Flush()
					require.NoError(t, ferr)
					require.True(t, math.IsInf(vector.MustFixedColNoTypeCheck[float64](results[0])[0], 1))
					for _, r := range results {
						r.Free(mp)
					}
				} else {
					require.ErrorContains(t, err, "out of range")
					if fill == "row" {
						require.ErrorContains(t, err, tc.err)
					}
				}
				exec.Free()
				require.Zero(t, mp.CurrNB())
			})
		}
	}
}

// TestGroupSumFillAddsAGroupOnce: a fill fails when a group's sum and the
// fill's rows of that group leave 64 bits together, as on the executor
// makeAgg builds, which adds a fill's rows of a group in one add. Rows that
// cancel within the fill therefore do not fail beside a sum that one of them
// alone would push out, in whatever order the groups of the fill come, and
// rows that do not cancel still fail, with the sum before the fill and the
// fill's own sum for the group in the error.
func TestGroupSumFillAddsAGroupOnce(t *testing.T) {
	const high, low = int64(math.MaxInt64 - 5), int64(math.MinInt64 + 5)
	for _, tc := range []struct {
		name  string
		start int64
		rows  []int16 // of group 1, each followed by a zero for group 2
		err   string
	}{
		{"cancel near the maximum", high, []int16{10, -10}, ""},
		{"cancel near the minimum", low, []int16{-10, 10}, ""},
		{"cancel after several rows", high, []int16{3, 3, 3, -9, 5, -5}, ""},
		{"reach the maximum", high, []int16{10, -5}, ""},
		{"reach the minimum", low, []int16{-10, 5}, ""},
		{"pass the maximum", high, []int16{10, -4}, "(9223372036854775802 + 6)"},
		{"pass the minimum", low, []int16{-10, 4}, "(-9223372036854775803 + -6)"},
		{"pass the maximum without wrapping back", high, []int16{10, 10}, "(9223372036854775802 + 20)"},
	} {
		for _, fill := range []string{"runs", "nulls", "chunks", "chunks with nulls"} {
			t.Run(tc.name+"/"+fill, func(t *testing.T) {
				mp := mpool.MustNewZero()
				typ := types.T_int16.ToType()
				exec, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, typ)
				require.NoError(t, err)
				groups := 2
				if fill == "chunks" || fill == "chunks with nulls" {
					groups = AggBatchSize + 1
				}
				require.NoError(t, exec.GroupGrow(groups))
				base, ok := exec.(interface{ singleGroupReuseState() (*aggExec, bool) }).singleGroupReuseState()
				require.True(t, ok)
				state := base.state[0].vecs[0]
				vector.MustFixedColNoTypeCheck[int64](state)[0] = tc.start
				state.UnsetNull(0)

				// Group 1 and group 2 alternate, so no two rows of a group
				// follow each other. A NULL row of group 1 comes first where
				// the fill has NULLs.
				vec := vector.NewVec(typ, mp)
				var ids []uint64
				sum := tc.start
				if fill == "nulls" || fill == "chunks with nulls" {
					require.NoError(t, vector.AppendAny(vec, int16(0), true, mp))
					ids = append(ids, 1)
				}
				for _, v := range tc.rows {
					require.NoError(t, vector.AppendAny(vec, v, false, mp))
					require.NoError(t, vector.AppendAny(vec, int16(0), false, mp))
					ids = append(ids, 1, 2)
					sum += int64(v)
				}
				err = exec.BatchFill(0, ids, []*vector.Vector{vec})
				vec.Free(mp)
				if tc.err != "" {
					require.ErrorContains(t, err, "out of range")
					require.ErrorContains(t, err, tc.err)
				} else {
					require.NoError(t, err)
					results, ferr := exec.Flush()
					require.NoError(t, ferr)
					sums := vector.MustFixedColNoTypeCheck[int64](results[0])
					require.Equal(t, sum, sums[0])
					require.Equal(t, int64(0), sums[1])
					require.False(t, results[0].IsNull(0))
					require.False(t, results[0].IsNull(1))
					for _, r := range results {
						r.Free(mp)
					}
				}
				exec.Free()
				require.Zero(t, mp.CurrNB())
			})
		}
	}

	// An unsigned sum only grows, so a fill that wraps it has left 64 bits.
	t.Run("unsigned", func(t *testing.T) {
		mp := mpool.MustNewZero()
		typ := types.T_uint32.ToType()
		exec, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, typ)
		require.NoError(t, err)
		require.NoError(t, exec.GroupGrow(2))
		base, ok := exec.(interface{ singleGroupReuseState() (*aggExec, bool) }).singleGroupReuseState()
		require.True(t, ok)
		state := base.state[0].vecs[0]
		vector.MustFixedColNoTypeCheck[uint64](state)[0] = math.MaxUint64 - 5
		state.UnsetNull(0)
		vec := vector.NewVec(typ, mp)
		for _, v := range []uint32{4, 0, 4, 0} {
			require.NoError(t, vector.AppendAny(vec, v, false, mp))
		}
		err = exec.BatchFill(0, []uint64{1, 2, 1, 2}, []*vector.Vector{vec})
		vec.Free(mp)
		require.ErrorContains(t, err, "(18446744073709551610 + 8)")
		exec.Free()
		require.Zero(t, mp.CurrNB())
	})
}

// TestGroupSumRangeFill: the fill of a range of rows that rollup reuses a
// single group with adds those rows and no others.
func TestGroupSumRangeFill(t *testing.T) {
	for _, arg := range sumArgTypes {
		for _, mode := range []string{"plain", "nulls", "constant"} {
			t.Run(arg.typ.String()+"/"+mode, func(t *testing.T) {
				mp := mpool.MustNewZero()
				batches := sumInput(t, mp, arg.typ, arg.value, 1, 1000, "random", mode)
				vec := batches[0].vec
				got, err := MakeGroupAgg(mp, AggIdOfSum, false, nil, nil, arg.typ)
				require.NoError(t, err)
				want, err := MakeAgg(mp, AggIdOfSum, false, arg.typ)
				require.NoError(t, err)
				require.NoError(t, got.GroupGrow(1))
				require.NoError(t, want.GroupGrow(1))
				ranged := got.(interface {
					bulkFillSingleGroupRange(int, int, []*vector.Vector) error
				})
				require.NoError(t, ranged.bulkFillSingleGroupRange(100, 300, []*vector.Vector{vec}))
				window, err := vec.WindowByLogicalRows(100, 400)
				require.NoError(t, err)
				require.NoError(t, want.BulkFill(0, []*vector.Vector{window}))
				window.Free(mp)
				requireSameSum(t, mp, got, want)
				vec.Free(mp)
				got.Free()
				want.Free()
				require.Zero(t, mp.CurrNB())
			})
		}
	}
}

// sumLocal64 gives sumRuns' sums for any order of groups, unmatched rows and
// tail, and leaves the sums untouched when a value is outside its bound.
func TestSumLocal64MatchesSumRuns(t *testing.T) {
	seed := uint64(7)
	next := func() uint64 {
		seed = seed*6364136223846793005 + 1442695040888963407
		return seed >> 33
	}
	for _, groupsN := range []int{1, 4, 16} {
		for _, rows := range []int{1, 3, 4, 7, 256, 1001} {
			for _, runs := range []bool{false, true} {
				groups := make([]uint64, rows)
				vals := make([]int64, rows)
				vals32 := make([]int32, rows)
				for i := range groups {
					g := next() % uint64(groupsN+1) // 0 is GroupNotMatched
					if runs && i > 0 && next()%4 != 0 {
						g = groups[i-1]
					}
					groups[i] = g
					v := int64(next()%(1<<49)) - 1<<48
					if i%5 == 0 {
						v = 1<<sumRuns64Bits - 1 - int64(next()%3)
					}
					if i%7 == 0 {
						v = -1 << sumRuns64Bits
					}
					vals[i], vals32[i] = v, int32(v)
				}
				want := make([]types.Decimal128, groupsN)
				sumRuns(want, groups, vals)
				got := make([]types.Decimal128, groupsN)
				require.True(t, sumLocal64(got, groups, vals))
				require.Equal(t, want, got, "groups=%d rows=%d runs=%v", groupsN, rows, runs)

				want32 := make([]types.Decimal128, groupsN)
				sumRuns(want32, groups, vals32)
				got32 := make([]types.Decimal128, groupsN)
				require.True(t, sumLocal64(got32, groups, vals32))
				require.Equal(t, want32, got32)

				for _, bad := range []int64{1 << sumRuns64Bits, -1<<sumRuns64Bits - 1, math.MaxInt64, math.MinInt64} {
					vals[rows-1] = bad
					untouched := make([]types.Decimal128, groupsN)
					require.False(t, sumLocal64(untouched, groups, vals))
					require.Equal(t, make([]types.Decimal128, groupsN), untouched)
					// sumRunsAny still sums it, through sumRuns.
					want := make([]types.Decimal128, groupsN)
					sumRuns(want, groups, vals)
					got := make([]types.Decimal128, groupsN)
					sumRunsAny(got, groups, vals)
					require.Equal(t, want, got)
				}
			}
		}
	}
}
