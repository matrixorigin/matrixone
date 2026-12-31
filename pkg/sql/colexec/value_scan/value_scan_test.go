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

package value_scan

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

// add unit tests for cases
type valueScanTestCase struct {
	arg  *ValueScan
	proc *process.Process
}

func makeTestCases(t *testing.T) []valueScanTestCase {
	return []valueScanTestCase{
		{
			proc: testutil.NewProcessWithMPool(t, "", mpool.MustNewZero()),
			arg: &ValueScan{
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

func TestValueScan(t *testing.T) {
	for _, tc := range makeTestCases(t) {
		resetBatchs(tc.arg, tc.proc.Mp())
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, _ = vm.Exec(tc.arg, tc.proc)

		tc.arg.Reset(tc.proc, false, nil)

		resetBatchs(tc.arg, tc.proc.Mp())
		err = tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		_, _ = vm.Exec(tc.arg, tc.proc)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
	}
}

func resetBatchs(arg *ValueScan, m *mpool.MPool) {
	bat := colexec.MakeMockBatchs(m)
	arg.Batchs = append(arg.Batchs, bat)
}

func TestGenSubBatchFromOriginBatch(t *testing.T) {
	testCases := []struct {
		name      string
		types     []types.Type
		batchSize int
		expected  int
	}{
		{"BatchSize8191", []types.Type{types.T_int32.ToType()}, 8191, 8191},
		{"BatchSize8192", []types.Type{types.T_int32.ToType()}, 8192, 8192},
		{"BatchSize8193", []types.Type{types.T_int32.ToType()}, 8193, 8193},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
			vs := &ValueScan{
				Batchs: make([]*batch.Batch, 2),
			}

			// Create a mock batch with the specified size
			bat := testutil.NewBatch(tc.types, false, tc.batchSize, proc.Mp())
			vs.Batchs[0] = bat

			// Generate sub-batch
			rowCnt := 0
			curValue := int32(0)
			for {
				subBatch, err := vs.genSubBatchFromOriginBatch(proc)
				require.NoError(t, err)
				if subBatch == nil {
					break
				}
				require.LessOrEqual(t, subBatch.RowCount(), oneBatchMaxRow)
				rowCnt += subBatch.RowCount()
				for i := 0; i < subBatch.RowCount(); i++ {
					vec := subBatch.GetVector(0)
					v := vector.GetFixedAtNoTypeCheck[int32](vec, i)
					require.Equal(t, curValue, v)
					curValue++
				}
			}
			require.Equal(t, rowCnt, tc.expected)
		})
	}
}

func TestIntegerAssignment15345ValuesRowOrder(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	source, target := types.T_int64.ToType(), types.T_uint8.ToType()
	fn, err := function.GetFunctionByName(proc.Ctx, "cast_ignore", []types.Type{source, target})
	require.NoError(t, err)
	targetType := plan.Type{Id: int32(target.Oid)}
	cast := func(row int32) *plan.RowsetExpr {
		return &plan.RowsetExpr{RowPos: row, Expr: &plan.Expr{Typ: targetType, Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: "cast_ignore"},
			Args: []*plan.Expr{
				{Typ: plan.Type{Id: int32(source.Oid)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 300}}}},
				{Typ: targetType, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
			},
		}}}}
	}
	bat := batch.NewWithSize(2)
	for i := range bat.Vecs {
		bat.Vecs[i] = vector.NewVec(target)
		for range 3 {
			require.NoError(t, vector.AppendFixed(bat.Vecs[i], uint8(1), false, proc.Mp()))
		}
	}
	bat.SetRowCount(3)
	arg := &ValueScan{NodeType: plan.Node_VALUE_SCAN, ColCount: 2, Batchs: []*batch.Batch{bat, nil},
		RowsetData: &plan.RowsetData{Cols: []*plan.ColData{
			{Data: []*plan.RowsetExpr{cast(0), cast(2)}},
			{Data: []*plan.RowsetExpr{cast(1), cast(2)}},
		}},
	}
	defer arg.Free(proc, false, nil)
	warnings := process.NewWarningDiagnosticBatch(3, true, process.NewWarningDiagnosticBudget(4096))
	proc.SetWarningDiagnosticBatch(warnings)
	defer warnings.Discard()
	proc.WarningRowOffset = 99
	require.NoError(t, arg.Prepare(proc))
	require.EqualValues(t, 99, proc.WarningRowOffset)
	require.Equal(t, []uint8{255, 1, 255}, vector.MustFixedColWithTypeCheck[uint8](bat.Vecs[0]))
	require.Equal(t, []uint8{1, 255, 255}, vector.MustFixedColWithTypeCheck[uint8](bat.Vecs[1]))
	total, records, budget, charge, _ := warnings.Take()
	defer budget.Release(charge)
	require.EqualValues(t, 4, total)
	require.Len(t, records, 3)
	for i, row := range []int{1, 2, 3} {
		require.Contains(t, records[i].Message, fmt.Sprintf("at row %d", row))
	}
}
