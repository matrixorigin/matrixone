// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func TestGroupUsesReducedHashKeyAndKeepsFullOutput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 1, 2}, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeInt32Vector([]int32{10, 11, 20}, nil, proc.Mp())
	input.SetRowCount(3)

	g := newGroupOp(proc,
		[]*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_int32)},
		[]aggexec.AggFuncExecExpression{countStarAgg()})
	g.GroupByHashKey = []int32{0}
	g.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	require.NoError(t, g.Prepare(proc))
	finals := collectBatches(t, g, proc)
	require.Len(t, finals, 1)
	require.Equal(t, 2, finals[0].RowCount())
	require.Len(t, finals[0].Vecs, 3)
	require.Equal(t, []int32{1, 2}, vector.MustFixedColNoTypeCheck[int32](finals[0].Vecs[0]))
	require.Equal(t, []int32{10, 20}, vector.MustFixedColNoTypeCheck[int32](finals[0].Vecs[1]))
	require.Equal(t, []int64{2, 1}, vector.MustFixedColNoTypeCheck[int64](finals[0].Vecs[2]))
	g.Free(proc, false, nil)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestGroupRejectsInvalidReducedHashKey(t *testing.T) {
	tests := []struct {
		name          string
		hashKey       []int32
		groupingFlags []bool
	}{
		{name: "not a strict subset", hashKey: []int32{0, 1, 2}},
		{name: "not ordered", hashKey: []int32{1, 0}},
		{name: "out of range", hashKey: []int32{3}},
		{name: "invalid grouping flags", hashKey: []int32{0}, groupingFlags: []bool{true, false}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			g := newGroupOp(proc,
				[]*plan.Expr{
					colExpr(0, types.T_int32), colExpr(1, types.T_int32), colExpr(2, types.T_int32),
				}, nil)
			g.GroupByHashKey = test.hashKey
			g.GroupingFlag = test.groupingFlags
			require.Error(t, g.Prepare(proc))
			g.Free(proc, true, nil)
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestMergeGroupUsesReducedHashKey(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	makeInput := func(payload int32) *batch.Batch {
		input := batch.NewWithSize(2)
		input.Vecs[0] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
		input.Vecs[1] = testutil.MakeInt32Vector([]int32{payload}, nil, proc.Mp())
		input.SetRowCount(1)
		return input
	}

	partials := make([]*batch.Batch, 0, 2)
	for _, payload := range []int32{10, 11} {
		input := makeInput(payload)
		partial := newGroupOp(proc,
			[]*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_int32)},
			[]aggexec.AggFuncExecExpression{countStarAgg()})
		partial.NeedEval = false
		partial.GroupByHashKey = []int32{0}
		partial.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
		require.NoError(t, partial.Prepare(proc))
		outputs := collectBatches(t, partial, proc)
		require.Len(t, outputs, 1)
		partials = append(partials, cloneBatch(t, proc, outputs[0]))
		partial.Free(proc, false, nil)
		input.Clean(proc.Mp())
	}

	merge := newMergeGroupOp([]aggexec.AggFuncExecExpression{countStarAgg()})
	merge.GroupByHashKey = []int32{0}
	merge.AppendChild(colexec.NewMockOperator().WithBatchs(partials))
	require.NoError(t, merge.Prepare(proc))
	finals := collectBatches(t, merge, proc)
	require.Len(t, finals, 1)
	require.Equal(t, 1, finals[0].RowCount())
	require.Equal(t, int32(1), vector.MustFixedColNoTypeCheck[int32](finals[0].Vecs[0])[0])
	require.Equal(t, int32(10), vector.MustFixedColNoTypeCheck[int32](finals[0].Vecs[1])[0])
	require.Equal(t, int64(2), vector.MustFixedColNoTypeCheck[int64](finals[0].Vecs[2])[0])
	merge.Free(proc, false, nil)
	for _, partial := range partials {
		partial.Clean(proc.Mp())
	}
	require.Zero(t, proc.Mp().CurrNB())
}

func TestGroupSpillReloadUsesReducedHashKey(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	const groups = 8192
	keys := make([]int32, groups*2)
	payloads := make([]int32, groups*2)
	for i := range groups {
		keys[i], keys[i+groups] = int32(i), int32(i)
		payloads[i], payloads[i+groups] = int32(i), int32(i+groups)
	}
	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeInt32Vector(payloads, nil, proc.Mp())
	input.SetRowCount(len(keys))

	g := newGroupOp(proc,
		[]*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_int32)},
		[]aggexec.AggFuncExecExpression{countStarAgg()})
	g.GroupByHashKey = []int32{0}
	g.SpillMem = 4096
	g.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	require.NoError(t, g.Prepare(proc))

	rows := 0
	for {
		result, err := vm.Exec(g, proc)
		require.NoError(t, err)
		if result.Status == vm.ExecStop || result.Batch == nil {
			break
		}
		rows += result.Batch.RowCount()
		for _, count := range vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[2]) {
			require.Equal(t, int64(2), count)
		}
	}
	require.Equal(t, groups, rows)
	require.Positive(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillReloadRecords"])
	g.Free(proc, false, nil)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestReducedHashKeyWithGroupingSet(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	input := batch.NewWithSize(3)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{10, 20}, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	input.Vecs[2] = testutil.MakeInt32Vector([]int32{1, 1}, nil, proc.Mp())
	input.SetRowCount(2)
	groups := []*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_int32), colExpr(2, types.T_int32)}
	for _, expr := range groups {
		expr.Typ.NotNullable = true
	}
	g := newGroupOp(proc, groups, []aggexec.AggFuncExecExpression{countStarAgg()})
	g.GroupByHashKey = []int32{0, 2}
	g.GroupingFlag = []bool{false, true, true}
	g.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	require.NoError(t, g.Prepare(proc))
	out := collectBatches(t, g, proc)
	require.Len(t, out, 1)
	require.Equal(t, 1, out[0].RowCount())
	require.Equal(t, int32(1), vector.MustFixedColNoTypeCheck[int32](out[0].Vecs[1])[0])
	require.Equal(t, int64(2), vector.MustFixedColNoTypeCheck[int64](out[0].Vecs[3])[0])
	require.True(t, out[0].Vecs[0].GetGrouping().Contains(0))
	g.Free(proc, false, nil)
	require.Zero(t, proc.Mp().CurrNB())
}
