// Copyright 2021 Matrix Origin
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

package projection

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const (
	Rows = 10 // default rows
)

// add unit tests for cases
type projectionTestCase struct {
	arg   *Projection
	types []types.Type
	proc  *process.Process
}

func makeTestCases(t *testing.T) []projectionTestCase {
	return []projectionTestCase{
		{
			proc: testutil.NewProcessWithMPool(t, "", mpool.MustNewZero()),
			types: []types.Type{
				types.T_int8.ToType(),
			},
			arg: &Projection{
				ProjectList: []*plan.Expr{
					{
						Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}},
						Typ: plan.Type{
							Id: int32(types.T_int8),
						},
					},
				},
				OperatorBase: vm.OperatorBase{
					OperatorInfo: vm.OperatorInfo{
						Idx:     0,
						IsFirst: false,
						IsLast:  false,
					},
				},
			},
		},
	}
}

func TestString(t *testing.T) {
	buf := new(bytes.Buffer)
	for _, tc := range makeTestCases(t) {
		tc.arg.String(buf)
	}
}

func TestPrepare(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
	}
}

func TestProjection(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		nb0 := tc.proc.Mp().CurrNB()
		op := resetChildren(tc.arg, tc.proc.Mp())
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, _ = vm.Exec(tc.arg, tc.proc)

		tc.arg.Reset(tc.proc, false, nil)
		op.Free(tc.proc, false, nil)

		op = resetChildren(tc.arg, tc.proc.Mp())
		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, _ = vm.Exec(tc.arg, tc.proc)
		tc.arg.Free(tc.proc, false, nil)
		op.Free(tc.proc, false, nil)
		tc.proc.Free()
		nb1 := tc.proc.Mp().CurrNB()
		require.Equal(t, nb0, nb1)
	}
}

func resetChildren(arg *Projection, m *mpool.MPool) *colexec.MockOperator {
	bat := colexec.MakeMockBatchs(m)
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
	arg.Children = nil
	arg.AppendChild(op)
	return op
}

func TestIntegerAssignment15345ProjectionRowOffsets(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	source, target := types.T_int64.ToType(), types.T_uint8.ToType()
	fn, err := function.GetFunctionByName(proc.Ctx, "cast_ignore", []types.Type{source, target})
	require.NoError(t, err)
	targetType := plan.Type{Id: int32(target.Oid)}
	arg := &Projection{ProjectList: []*plan.Expr{{
		Typ: targetType,
		Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: "cast_ignore"}, Args: []*plan.Expr{
			{Typ: plan.Type{Id: int32(source.Oid)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}},
			{Typ: targetType, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
		}}},
	}}}
	defer arg.Free(proc, false, nil)
	for range 2 {
		warnings := process.NewWarningDiagnosticBatch(8, true, process.NewWarningDiagnosticBudget(4096))
		proc.SetWarningDiagnosticBatch(warnings)
		func() {
			defer warnings.Discard()
			first, second := batch.NewWithSize(1), batch.NewWithSize(1)
			for _, bat := range []*batch.Batch{first, second} {
				bat.Vecs[0] = vector.NewVec(source)
				for _, v := range []int64{1, 300} {
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], v, false, proc.Mp()))
				}
				bat.SetRowCount(2)
			}
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second})
			defer child.Free(proc, false, nil)
			arg.Children = nil
			arg.AppendChild(child)
			require.NoError(t, arg.Prepare(proc))
			for range 2 {
				r, err := arg.Call(proc)
				require.NoError(t, err)
				require.Equal(t, []uint8{1, 255}, vector.MustFixedColWithTypeCheck[uint8](r.Batch.Vecs[0]))
			}
			total, records, budget, charge, _ := warnings.Take()
			defer budget.Release(charge)
			require.EqualValues(t, 2, total)
			require.Len(t, records, 2)
			for i, row := range []int{2, 4} {
				require.Contains(t, records[i].Message, fmt.Sprintf("at row %d", row))
			}
			require.Zero(t, proc.WarningRowOffset)
			arg.Reset(proc, false, nil)
		}()
	}
}
