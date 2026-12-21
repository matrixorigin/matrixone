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

package mergeorder

import (
	"cmp"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
)

type mergeTestRow struct {
	key     int64
	null    bool
	text    string
	id      int32
	segment int64
}

// compareMergeTestRows is ORDER BY key DESC, text: NULL keys come last.
func compareMergeTestRows(a, b mergeTestRow) int {
	if a.null != b.null {
		if a.null {
			return 1
		}
		return -1
	}
	if !a.null {
		if r := cmp.Compare(b.key, a.key); r != 0 {
			return r
		}
	}
	return cmp.Compare(a.text, b.text)
}

// TestMergeRandomRuns merges sorted runs of random lengths, with NULL and equal
// keys, long and short strings and a constant column, and compares the order
// and the rows with those of a sort of all rows.
func TestMergeRandomRuns(t *testing.T) {
	for _, runs := range []int{2, 3, 5, 8, 31, 32, 33, 100} {
		for _, distinct := range []int64{1, 40, 1 << 40} {
			for _, clustered := range []bool{false, true} {
				t.Run(fmt.Sprintf("runs=%d/distinct=%d/clustered=%v", runs, distinct, clustered), func(t *testing.T) {
					testMergeRandomRuns(t, runs, distinct, clustered)
				})
			}
		}
	}
}

func testMergeRandomRuns(t *testing.T, runs int, distinct int64, clustered bool) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	mp := proc.Mp()
	rng := rand.New(rand.NewSource(int64(runs)*31 + distinct))
	all := make([]mergeTestRow, 0, runs*400)
	input := make([]*batch.Batch, runs)
	for run := range input {
		rows := make([]mergeTestRow, 1+rng.Intn(400))
		for i := range rows {
			row := mergeTestRow{key: rng.Int63n(distinct), null: rng.Intn(20) == 0, id: int32(len(all) + i), segment: int64(run)}
			if clustered {
				row.key += int64(run) * distinct
			}
			row.text = fmt.Sprintf("t%d", rng.Intn(5))
			if rng.Intn(2) == 0 {
				row.text += " and more than an inlined string holds"
			}
			rows[i] = row
		}
		slices.SortFunc(rows, compareMergeTestRows)
		all = append(all, rows...)

		bat := batch.NewWithSize(4)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
		for _, row := range rows {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], row.id, false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], row.key, row.null, mp))
			require.NoError(t, vector.AppendBytes(bat.Vecs[2], []byte(row.text), false, mp))
		}
		var err error
		bat.Vecs[3], err = vector.NewConstFixed(types.T_int64.ToType(), int64(run), len(rows), mp)
		require.NoError(t, err)
		bat.SetRowCount(len(rows))
		input[run] = bat
	}

	op := &MergeOrder{OrderBySpecs: []*plan.OrderBySpec{
		{Expr: newExpression(1, types.T_int64), Flag: pbplan.OrderBySpec_DESC},
		{Expr: newExpression(2, types.T_varchar)},
	}}
	op.AppendChild(colexec.NewMockOperator().WithBatchs(input))
	require.NoError(t, op.Prepare(proc))
	var got []mergeTestRow
	for {
		result, err := vm.Exec(op, proc)
		require.NoError(t, err)
		if bat := result.Batch; bat != nil {
			for i := range bat.RowCount() {
				row := mergeTestRow{
					id:      vector.GetFixedAtNoTypeCheck[int32](bat.Vecs[0], i),
					null:    bat.Vecs[1].IsNull(uint64(i)),
					text:    string(bat.Vecs[2].GetBytesAt(i)),
					segment: vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[3], i),
				}
				if !row.null {
					row.key = vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[1], i)
				}
				got = append(got, row)
			}
		}
		if result.Status == vm.ExecStop {
			break
		}
	}
	require.Len(t, got, len(all))
	require.True(t, slices.IsSortedFunc(got, compareMergeTestRows))
	// Rows that compare equal may come in any order: compare as sets.
	byID := func(a, b mergeTestRow) int { return cmp.Compare(a.id, b.id) }
	slices.SortFunc(got, byID)
	slices.SortFunc(all, byID)
	for i := range all {
		if all[i].null {
			all[i].key = 0
		}
	}
	require.Equal(t, all, got)

	op.Children[0].Free(proc, false, nil)
	op.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, mp.CurrNB())
}

// TestMergeWideRowsStopsAtOutputLimit merges two runs of wide rows. The output
// must be cut at the row that reaches maxBatchSizeToSend: a larger batch
// exceeds the memory budget.
func TestMergeWideRowsStopsAtOutputLimit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		budget    int64
		runs      [2][]int64
		megabytes []int // of each blob of the row with that key
		constant  bool  // the blobs of a run are constant vectors
		want      [][]int64
	}{{
		name:      "short ranges",
		budget:    200 << 20,
		runs:      [2][]int64{{0, 1, 4}, {2, 3, 5}},
		megabytes: []int{2, 2, 6, 6, 11, 0},
		want:      [][]int64{{0, 1, 2, 3}, {4, 5}},
	}, {
		name:      "long range with a narrow first row",
		budget:    184 << 20,
		runs:      [2][]int64{{0, 1, 11}, {2, 3, 4, 5, 6, 7, 8, 9, 10}},
		megabytes: []int{4, 4, 0, 2, 3, 3, 7, 0, 0, 0, 0, 0},
		want:      [][]int64{{0, 1, 2, 3, 4, 5}, {6, 7, 8, 9, 10, 11}},
	}, {
		name:      "strings shared by the rows of a run",
		budget:    120 << 20,
		runs:      [2][]int64{{0, 1, 4}, {2, 3, 5}},
		megabytes: []int{7, 7, 1, 1, 7, 1},
		constant:  true,
		want:      [][]int64{{0, 1, 2, 3}, {4, 5}},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, mergeWideRows(t, tc.budget, tc.runs, tc.megabytes, tc.constant))
		})
	}
}

// mergeWideRows merges runs of rows with a key and four blobs and returns the
// keys of each output batch.
func mergeWideRows(t *testing.T, budget int64, runs [2][]int64, megabytes []int, constant bool) [][]int64 {
	const blobs = 4
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	mp := proc.Mp()
	op := &MergeOrder{
		OrderBySpecs:   []*plan.OrderBySpec{{Expr: newExpression(0, types.T_int64)}},
		SpillThreshold: 512 << 20,
	}
	state := installMergeOrderTestAllocation(t, op, proc, uint64(budget))
	payload := make([]byte, slices.Max(megabytes)<<20)
	input := make([]*batch.Batch, 0, len(runs))
	for _, keys := range runs {
		bat := batch.NewWithSize(1 + blobs)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixedList(bat.Vecs[0], keys, nil, mp))
		for i := 1; i <= blobs; i++ {
			if constant {
				vec, err := vector.NewConstBytes(types.T_blob.ToType(), payload[:megabytes[keys[0]]<<20], len(keys), mp)
				require.NoError(t, err)
				bat.Vecs[i] = vec
				continue
			}
			bat.Vecs[i] = vector.NewVec(types.T_blob.ToType(), mp)
			for _, key := range keys {
				require.NoError(t, vector.AppendBytes(bat.Vecs[i], payload[:megabytes[key]<<20], false, mp))
			}
		}
		bat.SetRowCount(len(keys))
		input = append(input, bat)
	}
	op.AppendChild(colexec.NewMockOperator().WithBatchs(input))
	require.NoError(t, op.Prepare(proc))
	var batches [][]int64
	for {
		result, err := vm.Exec(op, proc)
		require.NoError(t, err)
		if bat := result.Batch; bat != nil && bat.RowCount() > 0 {
			keys := slices.Clone(vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0]))
			for row, key := range keys {
				for i := 1; i <= blobs; i++ {
					require.Len(t, bat.Vecs[i].GetBytesAt(row), megabytes[key]<<20)
				}
			}
			batches = append(batches, keys)
		}
		if result.Status == vm.ExecStop {
			break
		}
	}
	require.False(t, op.ctr.spilling)

	op.Children[0].Free(proc, false, nil)
	op.Free(proc, false, nil)
	finalizeMergeOrderTestAllocation(t, op, state)
	proc.Free()
	require.Zero(t, mp.CurrNB())
	return batches
}

// TestFitIsOutputSize checks that fit returns the Size of the batch the rows
// are copied to, for NULL, inlined, long and constant strings, and that it
// stops with the row that reaches the limit.
func TestFitIsOutputSize(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	mp := proc.Mp()
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
	const rows = 60
	long := make([]byte, 100)
	for i := range rows {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32(i), i%7 == 0, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], long[:i], i%5 == 0, mp))
	}
	var err error
	bat.Vecs[2], err = vector.NewConstBytes(types.T_varchar.ToType(), long, rows, mp)
	require.NoError(t, err)
	bat.SetRowCount(rows)

	merger := newRunMerger(&container{
		batchList: []*batch.Batch{bat, nil}, indexList: []int64{0, -1},
	})
	taken, size := merger.fit(0, rows, maxBatchSizeToSend)
	require.Equal(t, rows, taken)
	merger.pick(0, taken, size)
	out := batch.NewWithSize(3)
	for i := range out.Vecs {
		out.Vecs[i] = vector.NewVec(*bat.Vecs[i].GetType(), mp)
	}
	require.NoError(t, merger.flush(out, mp))
	require.Equal(t, out.Size(), size)
	require.Zero(t, merger.pendingBytes)

	// The first row takes 4 + 24 + 24 + 100 bytes.
	for room, want := range map[int]int{0: 1, 1: 1, 152: 1, 153: 2} {
		taken, _ = merger.fit(0, rows, room)
		require.Equal(t, want, taken, room)
	}
	fixed := &runMerger{fixedBytes: 10}
	for room, want := range map[int]int{0: 1, 1: 1, 10: 1, 11: 2, 1000: rows} {
		taken, size = fixed.fit(0, rows, room)
		require.Equal(t, want, taken, room)
		require.Equal(t, 10*want, size)
	}

	out.Clean(mp)
	bat.Clean(mp)
	proc.Free()
	require.Zero(t, mp.CurrNB())
}
