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

package group

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// PartialStateTypes must describe the state columns a partial Group really
// writes after its keys, also when the operator derives AVG from SUM and
// COUNT or shares one count of rows among the counts of NOT NULL columns.
func TestPartialStateTypesMatchPartialGroup(t *testing.T) {
	testutil.SetupAutoIncrService("")
	for _, tc := range []struct {
		name string
		aggs []aggexec.AggFuncExecExpression
	}{
		{"count", []aggexec.AggFuncExecExpression{derivedAvgAgg(aggexec.AggIdOfCountColumn, 2)}},
		{"count and avg of one column", []aggexec.AggFuncExecExpression{
			derivedAvgAgg(aggexec.AggIdOfCountColumn, 2), derivedAvgAgg(aggexec.AggIdOfAvg, 2)}},
		{"counts of not null columns", []aggexec.AggFuncExecExpression{
			derivedAvgAggOf(aggexec.AggIdOfCountColumn, 1, true), derivedAvgAggOf(aggexec.AggIdOfCountColumn, 2, true)}},
		{"counts of nullable columns", []aggexec.AggFuncExecExpression{
			derivedAvgAggOf(aggexec.AggIdOfCountColumn, 1, false), derivedAvgAggOf(aggexec.AggIdOfCountColumn, 2, false)}},
		{"avgs and counts", []aggexec.AggFuncExecExpression{
			derivedAvgAgg(aggexec.AggIdOfAvg, 2), derivedAvgAgg(aggexec.AggIdOfSum, 1),
			derivedAvgAgg(aggexec.AggIdOfAvg, 1), derivedAvgAgg(aggexec.AggIdOfCountStar, 1),
			derivedAvgAgg(aggexec.AggIdOfCountColumn, 1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			typs, ok, err := PartialStateTypes(proc.Mp(), tc.aggs)
			require.NoError(t, err)
			require.True(t, ok)

			groupBy := []*plan.Expr{colExpr(0, types.T_int32)}
			partial := newGroupOp(proc, groupBy, tc.aggs)
			partial.NeedEval = false
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{derivedAvgInput(t, proc, 0, 100)})
			partial.AppendChild(child)
			require.NoError(t, partial.Prepare(proc))
			defer child.Free(proc, false, nil)
			defer partial.Free(proc, false, nil)
			out := collectBatches(t, partial, proc)
			require.NotEmpty(t, out)
			for _, bat := range out {
				if bat.RowCount() == 0 {
					continue
				}
				states := bat.Vecs[len(groupBy):]
				require.Len(t, states, len(typs))
				for i, vec := range states {
					require.Equal(t, typs[i].Oid, vec.GetType().Oid, "state column %d", i)
				}
			}
		})
	}
}
