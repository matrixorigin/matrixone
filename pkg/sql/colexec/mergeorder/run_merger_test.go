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
