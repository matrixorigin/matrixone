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

package group

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestGroupDirectIndexGivesHashTableResults(t *testing.T) {
	const rows = aggBatchSize
	clustered := func(batch, row int) int64 { return int64(batch*rows+row) / 4 * 3 }
	sparse := func(batch, row int) int64 { return int64(batch*rows+row) << 32 }
	// The first sparse chunk outgrows the index, partway through the batch.
	clusteredThenSparse := func(batch, row int) int64 {
		if row < rows/2 {
			return clustered(batch, row)
		}
		return sparse(batch, row)
	}
	for _, tc := range []struct {
		name    string
		notNull bool
		keys    []func(batch, row int) int64
		// rows counted while the keys were still in the direct index
		directRows int64
	}{
		{"clustered NOT NULL keys stay direct", true,
			[]func(int, int) int64{clustered, clustered, clustered}, 3 * rows},
		{"sparse NOT NULL keys move to the hash table", true,
			[]func(int, int) int64{clustered, clustered, sparse}, 2 * rows},
		{"keys move to the hash table within a batch", true,
			[]func(int, int) int64{clustered, clusteredThenSparse, clustered}, rows + rows/2},
		{"nullable keys use the hash table", false,
			[]func(int, int) int64{clustered, clustered, clustered}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			want := map[int64]int64{}
			inputs := make([]*batch.Batch, 0, len(tc.keys)+1)
			for b, key := range tc.keys {
				values := make([]int64, rows)
				for row := range values {
					values[row] = key(b, row)
					want[values[row]]++
				}
				input := batch.NewWithSize(1)
				input.Vecs[0] = testutil.MakeInt64Vector(values, nil, proc.Mp())
				input.SetRowCount(rows)
				inputs = append(inputs, input)
			}
			key := colExpr(0, types.T_int64)
			key.Typ.NotNullable = tc.notNull
			g := newGroupOp(proc, []*plan.Expr{key},
				[]aggexec.AggFuncExecExpression{countStarAgg()})
			g.AppendChild(colexec.NewMockOperator().WithBatchs(
				append(inputs, batch.EmptyBatch)))
			require.NoError(t, g.Prepare(proc))

			got := map[int64]int64{}
			for _, result := range collectBatches(t, g, proc) {
				keys := vector.MustFixedColNoTypeCheck[int64](result.Vecs[0])
				counts := vector.MustFixedColNoTypeCheck[int64](result.Vecs[1])
				for row, key := range keys {
					got[key] += counts[row]
				}
			}
			require.Equal(t, want, got)
			require.Equal(t, tc.directRows,
				g.OpAnalyzer.GetOpStats().ExtraStats["GroupDirectIndexRows"])
			g.Free(proc, false, nil)
			for _, input := range inputs {
				input.Clean(proc.Mp())
			}
		})
	}
}
