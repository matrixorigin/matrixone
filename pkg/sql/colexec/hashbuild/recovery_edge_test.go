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

package hashbuild

import (
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestRecoveryArithmeticAndProjectionRejectInvalidShapes(t *testing.T) {
	_, err := recoveryCheckedAdd(math.MaxUint64, 1)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	value, err := recoveryCheckedAdd(1, 2)
	require.NoError(t, err)
	require.Equal(t, uint64(3), value)
	_, err = recoveryCheckedMul(math.MaxUint64, 2)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	value, err = recoveryCheckedMul(0, math.MaxUint64)
	require.NoError(t, err)
	require.Zero(t, value)
	value, err = roundRecoveryCapacity(0)
	require.NoError(t, err)
	require.Zero(t, value)
	_, err = roundRecoveryCapacity(math.MaxUint64)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	value, err = roundRecoveryCapacity(1)
	require.NoError(t, err)
	require.Equal(t, recoveryCapacityQuantum, value)

	for _, projection := range []recoveryBatchProjection{
		{},
		{maxRows: -1},
		{maxRows: 1, columns: -1},
		{maxRows: math.MaxInt, columns: math.MaxInt, rowBytes: math.MaxUint64},
	} {
		_, err = spillRecoveryPeak(projection)
		require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	}
	peak, err := spillRecoveryPeak(recoveryBatchProjection{
		maxRows: 1, columns: 1, rowBytes: 1,
	})
	require.NoError(t, err)
	require.Positive(t, peak)

	builder := &HashmapBuilder{}
	_, err = builder.projectRetainedRecovery(nil)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	empty := batch.NewWithSize(0)
	_, err = builder.projectRetainedRecovery(empty)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	empty.SetRowCount(1)
	projection, err := builder.projectRetainedRecovery(empty)
	require.NoError(t, err)
	require.Equal(t, 1, projection.maxRows)
	require.Zero(t, projection.rowBytes)

	withNil := batch.NewWithSize(1)
	withNil.SetRowCount(1)
	_, err = builder.projectRetainedRecovery(withNil)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
}

func TestSpillRecoveryBoundsSkewWithoutFlattening(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB()) }()
	flat := vector.NewVec(types.T_varchar.ToType(), mp)
	defer flat.Free(mp)
	for i := range 1024 {
		value := []byte("inline")
		if i == 511 {
			value = make([]byte, 128<<10)
		}
		require.NoError(t, vector.AppendBytes(flat, value, false, mp))
	}
	require.Equal(t, uint64(128<<10), maxExternalValueBytes(flat))
	dict := vector.NewVec(types.T_varchar.ToType(), mp)
	defer dict.Free(mp)
	ok, err := vector.EncodeDict(dict, flat, mp)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(128<<10), maxExternalValueBytes(dict))
	require.True(t, dict.IsDict())
	flat.SetNull(511)
	require.Zero(t, maxExternalValueBytes(flat))
}

func TestSerializedRuntimeFilterBoundsNullAndAreaModes(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	keys := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(keys,
		make([]byte, types.VarlenaInlineSize+9), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(keys, nil, true, proc.Mp()))

	area, maxRow, err := serializedRuntimeFilterBounds(
		proc, []*vector.Vector{keys}, []int{0}, 2, false)
	require.NoError(t, err)
	require.Positive(t, area)
	require.Positive(t, maxRow)
	fullArea, fullMaxRow, err := serializedRuntimeFilterBounds(
		proc, []*vector.Vector{keys}, []int{0}, 2, true)
	require.NoError(t, err)
	require.GreaterOrEqual(t, fullArea, area)
	require.GreaterOrEqual(t, fullMaxRow, maxRow)

	keys.Free(proc.Mp())
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestExpressionRecoveryInvalidAndLeafMatrix(t *testing.T) {
	_, err := expressionRecoveryBytes(nil, nil, 1, false)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	_, err = expressionRecoveryBytes(nil, []*plan.Expr{{}}, -1, false)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	_, err = expressionVectorPeak(nil, nil, 1, false)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	_, err = expressionVectorPeak(nil, &plan.Expr{}, -1, false)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	_, _, err = expressionTreePeakWithSelection(nil, nil, 1, false)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	_, _, err = expressionTreePeakWithSelection(nil, &plan.Expr{}, 1, false)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)

	column := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}},
	}
	total, output, err := expressionTreePeakWithSelection(nil, column, 10, false)
	require.NoError(t, err)
	require.Zero(t, total)
	require.Zero(t, output)
	functionWithoutBody := &plan.Expr{Expr: &plan.Expr_F{}}
	_, _, err = expressionTreePeakWithSelection(nil, functionWithoutBody, 1, false)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	param := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}
	_, _, err = expressionTreePeakWithSelection(nil, param, 1, false)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)

	literal := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{}},
	}
	peak, err := expressionVectorPeak(nil, literal, 10, true)
	require.NoError(t, err)
	require.Positive(t, peak)
	peak, err = expressionTypePeak(plan.Type{Id: int32(types.T_varchar), Width: 1}, 2)
	require.NoError(t, err)
	require.Positive(t, peak)
	peak, err = expressionTypePeak(plan.Type{Id: int32(types.T_array_float32), Width: 2}, 2)
	require.NoError(t, err)
	require.Positive(t, peak)
	target := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen},
		Expr: &plan.Expr_T{T: &plan.TargetType{}},
	}
	one, err := expressionVectorPeak(nil, target, 1, false)
	require.NoError(t, err)
	many, err := expressionVectorPeak(nil, target, 8192, false)
	require.NoError(t, err)
	require.Equal(t, one, many, "a CAST type token is one constant NULL, not a batch of strings")

	require.Nil(t, nodeFunctionArgs(column))
	require.Nil(t, nodeFunctionArgs(functionWithoutBody))
	require.False(t, expressionChildMayReceivePartialSelection(-1, 1, false))
	require.True(t, expressionChildMayReceivePartialSelection(function.IFF, 1, false))
	require.False(t, expressionChildMayReceivePartialSelection(function.IFF, 0, false))
	require.True(t, expressionChildMayReceivePartialSelection(function.COALESCE, 0, true))

	value, err := expressionAllocationCapacityUpperBound(0)
	require.NoError(t, err)
	require.Zero(t, value)
	value, err = expressionAllocationCapacityUpperBound(uint64(mpool.CapLimit))
	require.NoError(t, err)
	require.Equal(t, uint64(mpool.CapLimit), value)
	_, err = expressionFixedWidthPeak(math.MaxUint64, 2)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	_, err = expressionVarlenaWidthPeak(math.MaxUint64, 2)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	_, _, _, err = serialExpressionPackerBounds(nil)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	_, _, _, err = serialExpressionPackerBounds(&plan.Function{Args: []*plan.Expr{nil}})
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
}
