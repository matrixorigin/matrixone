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

package hashjoin

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/internal/testbatch"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

// nullListAntiCase is x NOT IN (list) as a left ANTI join whose list key may
// be NULL; build holds the list, probe is the outer side.
func nullListAntiCase(t *testing.T, list []int32, listNulls []uint64, probe vm.Operator) joinTestCase {
	typ := types.T_int32.ToType()
	conditions := [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}}
	tc := newTestCase(t, []types.Type{typ}, []colexec.ResultPos{colexec.NewResultPos(0, 0)}, conditions)
	tc.arg.JoinType = plan.Node_ANTI
	tc.arg.NonEqCond = nil
	tc.arg.NullAwareList = true
	tc.barg.TrackNullKeys = true
	build := batch.NewWithSize(1)
	build.Vecs[0] = testutil.MakeInt32Vector(list, listNulls, tc.proc.Mp())
	build.SetRowCount(len(list))
	resetHashBuildChildrenWithBatch(tc.barg, build)
	freeTestChildren(tc.arg)
	tc.arg.Children = nil
	tc.arg.AppendChild(probe)
	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.NoError(t, tc.barg.Prepare(tc.proc))
	res, err := vm.Exec(tc.barg, tc.proc)
	require.NoError(t, err)
	require.Nil(t, res.Batch)
	return tc
}

func freeNullListAntiCase(tc joinTestCase, probe vm.Operator) {
	tc.arg.Free(tc.proc, false, nil)
	freeTestChildren(tc.arg)
	tc.barg.Free(tc.proc, false, nil)
	freeTestChildren(tc.barg)
	probe.Free(tc.proc, false, nil)
	tc.proc.Free()
	tc.cancel()
}

// A probe batch whose rows are all dropped returns an empty batch, not the
// end of the join; the end comes only with the input's end.
func TestNullListDropsRowsButNotTheEnd(t *testing.T) {
	for _, tc := range []struct {
		name  string
		nulls []uint64
		want  []int // rows per returned batch
	}{
		{"list has a NULL key", []uint64{1}, []int{0, 0}},
		{"list without NULL", nil, []int{2, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			probe := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
				makeInt32Batch(proc, []int32{2, 3}), makeInt32Batch(proc, []int32{4, 5}),
			})
			c := nullListAntiCase(t, []int32{1, 0}, tc.nulls, probe)
			defer func() { freeNullListAntiCase(c, probe); proc.Free() }()
			for _, rows := range tc.want {
				res, err := vm.Exec(c.arg, c.proc)
				require.NoError(t, err)
				require.NotNil(t, res.Batch)
				require.Equal(t, rows, res.Batch.RowCount())
			}
			res, err := vm.Exec(c.arg, c.proc)
			require.NoError(t, err)
			require.Nil(t, res.Batch)
		})
	}
}

// A recursive round marker passes untouched after a dropped batch.
func TestNullListPassesRecursiveMarker(t *testing.T) {
	proc := testutil.NewProcess(t)
	marker := testbatch.Mixed(proc.Mp())
	marker.SetLast()
	probe := &recursiveHashJoinProbe{MockOperator: colexec.NewMockOperator().
		WithBatchs([]*batch.Batch{makeInt32Batch(proc, []int32{2, 3}), marker})}
	c := nullListAntiCase(t, []int32{1, 0}, []uint64{1}, probe)
	defer func() { freeNullListAntiCase(c, probe); proc.Free() }()
	res, err := vm.Exec(c.arg, c.proc)
	require.NoError(t, err)
	require.NotNil(t, res.Batch)
	require.Zero(t, res.Batch.RowCount())
	res, err = vm.Exec(c.arg, c.proc)
	require.NoError(t, err)
	require.Same(t, marker, res.Batch)
}

// A cancel ends a join that drops every row.
func TestNullListSeesCancel(t *testing.T) {
	proc := testutil.NewProcess(t)
	probe := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		makeInt32Batch(proc, []int32{2, 3}), makeInt32Batch(proc, []int32{4, 5}),
	})
	c := nullListAntiCase(t, []int32{1, 0}, []uint64{1}, probe)
	defer func() { freeNullListAntiCase(c, probe); proc.Free() }()
	res, err := vm.Exec(c.arg, c.proc)
	require.NoError(t, err)
	require.Zero(t, res.Batch.RowCount())
	ctx, cancel := context.WithCancel(c.proc.Ctx)
	c.proc.Ctx = ctx
	cancel()
	_, err = vm.Exec(c.arg, c.proc)
	require.ErrorIs(t, err, context.Canceled)
}
