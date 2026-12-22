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

package colexec

import (
	"bytes"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func byteRoundTripColumn(typ types.Type) *plan.Expr {
	return &plan.Expr{Typ: typ.PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
}

func byteRoundTripLiteral(typ types.Type, value []byte, isNull bool) *plan.Expr {
	literal := &plan.Literal{Isnull: isNull}
	if !isNull {
		literal.Value = &plan.Literal_Sval{Sval: string(value)}
	}
	return &plan.Expr{Typ: typ.PlanType(), Expr: &plan.Expr_Lit{Lit: literal}}
}

func byteRoundTripExpression(t testing.TB, proc *process.Process, issue string, source *plan.Expr) *plan.Expr {
	t.Helper()
	if issue == "hex" {
		return bindTestFunction(t, proc, "unhex", bindTestFunction(t, proc, "hex", source))
	}
	return bindTestFunction(t, proc, "uuid_to_bin", bindTestFunction(t, proc, "bin_to_uuid", source))
}

func byteRoundTripBatch(t testing.TB, proc *process.Process, typ types.Type, values [][]byte, nulls []bool) *batch.Batch {
	t.Helper()
	input := batch.NewWithSize(1)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	input.Vecs[0] = vector.NewVec(typ, proc.Mp())
	for row, value := range values {
		isNull := nulls != nil && nulls[row]
		require.NoError(t, vector.AppendBytes(input.Vecs[0], value, isNull, proc.Mp()))
	}
	input.SetRowCount(len(values))
	return input
}

func requireByteRoundTripResults(t *testing.T, result *vector.Vector, values [][]byte, nulls []bool, selected []bool) {
	t.Helper()
	require.Equal(t, len(values), result.Length())
	for row, want := range values {
		isNull := (nulls != nil && nulls[row]) || (selected != nil && !selected[row])
		require.Equal(t, isNull, result.IsNull(uint64(row)), "row %d", row)
		if !isNull {
			require.Equal(t, want, result.GetBytesAt(row), "row %d", row)
		}
	}
}

type countingByteRoundTripExecutor struct {
	delegate ExpressionExecutor
	calls    int
}

func (e *countingByteRoundTripExecutor) Eval(proc *process.Process, batches []*batch.Batch, selection *bitmap.Bitmap) (*vector.Vector, error) {
	e.calls++
	return e.delegate.Eval(proc, batches, selection)
}
func (e *countingByteRoundTripExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, selection *bitmap.Bitmap) (*vector.Vector, error) {
	e.calls++
	return e.delegate.EvalWithoutResultReusing(proc, batches, selection)
}
func (e *countingByteRoundTripExecutor) ResetForNextQuery() { e.delegate.ResetForNextQuery() }
func (e *countingByteRoundTripExecutor) Free()              { e.delegate.Free() }
func (e *countingByteRoundTripExecutor) IsColumnExpr() bool { return e.delegate.IsColumnExpr() }
func (e *countingByteRoundTripExecutor) TypeName() string   { return "counting byte round trip source" }

func TestByteRoundTripExecutionPath(t *testing.T) {
	for _, issue := range []string{"hex", "uuid"} {
		t.Run(issue, func(t *testing.T) {
			proc := testutil.NewProcess(t, testutil.WithFileService(nil))
			checkExpressionStorageAfterCleanup(t, proc)
			typ := types.New(types.T_binary, 4096, 0)
			expression := byteRoundTripExpression(t, proc, issue, byteRoundTripColumn(typ))
			inner := expression.GetF().Args[0].GetF()
			fid, overload := function.DecodeOverloadID(inner.Func.Obj)
			require.Zero(t, overload)
			if issue == "hex" {
				require.Equal(t, int32(function.HEX), fid)
			} else {
				require.Equal(t, int32(function.BIN_TO_UUID), fid)
			}
			fid, overload = function.DecodeOverloadID(expression.GetF().Func.Obj)
			require.Zero(t, overload)
			if issue == "hex" {
				require.Equal(t, int32(function.UNHEX), fid)
			} else {
				require.Equal(t, int32(function.UUID_TO_BIN), fid)
			}

			executor, err := NewExpressionExecutor(proc, expression)
			require.NoError(t, err)
			t.Cleanup(executor.Free)
			root, ok := executor.(*FunctionExpressionExecutor)
			require.True(t, ok)
			// The baseline has the inner formatter here. The optimized executor
			// must consume the original column directly, not merely rename a node.
			require.IsType(t, &ColumnExpressionExecutor{}, root.parameterExecutor[0])

			counter := &countingByteRoundTripExecutor{delegate: root.parameterExecutor[0]}
			root.parameterExecutor[0] = counter
			value := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
			if issue == "hex" {
				value = append(value, 0xff, 0x00)
			}
			input := byteRoundTripBatch(t, proc, typ, [][]byte{value, value, value}, nil)
			result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			requireByteRoundTripResults(t, result, [][]byte{value, value, value}, nil, nil)
			require.Equal(t, 1, counter.calls)
			result, err = executor.Eval(proc, []*batch.Batch{input}, boolSelection([]bool{true, false, true}))
			require.NoError(t, err)
			requireByteRoundTripResults(t, result, [][]byte{value, value, value}, nil, []bool{true, false, true})
			require.Equal(t, 2, counter.calls)
			executor.ResetForNextQuery()
			_, err = executor.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.Equal(t, 3, counter.calls)
		})
	}
}

func TestByteRoundTripRefusesUnsupportedShapes(t *testing.T) {
	proc := testutil.NewProcess(t, testutil.WithFileService(nil))
	checkExpressionStorageAfterCleanup(t, proc)
	binary := types.New(types.T_binary, 32, 0)
	integerLiteral := &plan.Expr{Typ: types.T_int64.ToType().PlanType(), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}}}
	tests := []struct {
		name       string
		expression *plan.Expr
	}{
		{"hex_text", byteRoundTripExpression(t, proc, "hex", byteRoundTripColumn(types.T_varchar.ToType()))},
		{"hex_numeric", byteRoundTripExpression(t, proc, "hex", byteRoundTripColumn(types.T_int64.ToType()))},
		{"hex_not_direct", bindTestFunction(t, proc, "unhex", bindTestFunction(t, proc, "lower", bindTestFunction(t, proc, "hex", byteRoundTripColumn(binary))))},
		{"uuid_inner_swap", bindTestFunction(t, proc, "uuid_to_bin", bindTestFunction(t, proc, "bin_to_uuid", byteRoundTripColumn(binary), integerLiteral))},
		{"uuid_outer_swap", bindTestFunction(t, proc, "uuid_to_bin", bindTestFunction(t, proc, "bin_to_uuid", byteRoundTripColumn(binary)), integerLiteral)},
		{"uuid_both_swap", bindTestFunction(t, proc, "uuid_to_bin", bindTestFunction(t, proc, "bin_to_uuid", byteRoundTripColumn(binary), integerLiteral), integerLiteral)},
		{"uuid_not_direct", bindTestFunction(t, proc, "uuid_to_bin", bindTestFunction(t, proc, "lower", bindTestFunction(t, proc, "bin_to_uuid", byteRoundTripColumn(binary))))},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			executor, err := NewExpressionExecutor(proc, test.expression)
			require.NoError(t, err)
			t.Cleanup(executor.Free)
			root := executor.(*FunctionExpressionExecutor)
			require.IsType(t, &FunctionExpressionExecutor{}, root.parameterExecutor[0])
		})
	}
}

func TestByteRoundTripValuesNullsSelectionAndMetadata(t *testing.T) {
	for _, issue := range []string{"hex", "uuid"} {
		t.Run(issue, func(t *testing.T) {
			proc := testutil.NewProcess(t, testutil.WithFileService(nil))
			checkExpressionStorageAfterCleanup(t, proc)
			typ := types.New(types.T_binary, 4096, 0)
			values := [][]byte{{}, {0, 0xff}, bytes.Repeat([]byte{0x5a}, 4096), {4}, {5}}
			if issue == "uuid" {
				values = [][]byte{
					{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
					{15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0},
					{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1},
					{2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2},
					{3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3},
				}
			}
			// Keep the 4096-byte HEX row non-NULL; row 3 is a separate selected NULL.
			nulls := []bool{false, false, false, true, false}
			input := byteRoundTripBatch(t, proc, typ, values, nulls)
			expression := byteRoundTripExpression(t, proc, issue, byteRoundTripColumn(typ))
			executor, err := NewExpressionExecutor(proc, expression)
			require.NoError(t, err)
			t.Cleanup(executor.Free)
			expectedType, err := types.TypeFromPlan(expression.Typ)
			require.NoError(t, err)
			probe := &process.WarningProbe{}
			previousSink := proc.WarningSink
			proc.WarningSink = probe
			t.Cleanup(func() { proc.WarningSink = previousSink })
			result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.Equal(t, expectedType, *result.GetType())
			requireByteRoundTripResults(t, result, values, nulls, nil)
			selected := []bool{true, false, true, true, true}
			result, err = executor.Eval(proc, []*batch.Batch{input}, boolSelection(selected))
			require.NoError(t, err)
			require.Equal(t, expectedType, *result.GetType())
			requireByteRoundTripResults(t, result, values, nulls, selected)
			require.False(t, probe.Warned())
		})
	}
}

func TestByteRoundTripConstantsAndOwnership(t *testing.T) {
	for _, issue := range []string{"hex", "uuid"} {
		t.Run(issue, func(t *testing.T) {
			proc := testutil.NewProcess(t, testutil.WithFileService(nil))
			checkExpressionStorageAfterCleanup(t, proc)
			typ := types.New(types.T_binary, 32, 0)
			value := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
			for _, isNull := range []bool{false, true} {
				func() {
					expression := byteRoundTripExpression(t, proc, issue, byteRoundTripLiteral(typ, value, isNull))
					executor, err := NewExpressionExecutor(proc, expression)
					require.NoError(t, err)
					defer executor.Free()
					input := batch.NewWithSize(0)
					input.SetRowCount(4)
					result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
					require.NoError(t, err)
					require.True(t, result.IsConst())
					require.Equal(t, 4, result.Length())
					require.Equal(t, isNull, result.IsNull(3))
					if !isNull {
						require.Equal(t, value, result.GetBytesAt(3))
					}
					executor.ResetForNextQuery()
					_, err = executor.Eval(proc, []*batch.Batch{input}, nil)
					require.NoError(t, err)
				}()
			}

			func() {
				input := byteRoundTripBatch(t, proc, typ, [][]byte{value}, nil)
				expression := byteRoundTripExpression(t, proc, issue, byteRoundTripColumn(typ))
				executor, err := NewExpressionExecutor(proc, expression)
				require.NoError(t, err)
				defer executor.Free()
				result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
				require.NoError(t, err)
				require.Equal(t, value, result.GetBytesAt(0))
				mutated := bytes.Repeat([]byte{0xa5}, len(value))
				require.NoError(t, vector.SetBytesAt(input.Vecs[0], 0, mutated, proc.Mp()))
				require.Equal(t, value, result.GetBytesAt(0), "the result must not alias the input")
			}()

			func() {
				input := byteRoundTripBatch(t, proc, typ, [][]byte{value}, nil)
				expression := byteRoundTripExpression(t, proc, issue, byteRoundTripColumn(typ))
				executor, err := NewExpressionExecutor(proc, expression)
				require.NoError(t, err)
				owned, err := executor.EvalWithoutResultReusing(proc, []*batch.Batch{input}, nil)
				require.NoError(t, err)
				defer owned.Free(proc.Mp())
				executor.Free()
				mutated := bytes.Repeat([]byte{0xa5}, len(value))
				require.NoError(t, vector.SetBytesAt(input.Vecs[0], 0, mutated, proc.Mp()))
				require.Equal(t, value, owned.GetBytesAt(0))
			}()
		})
	}
}

func TestHexByteRoundTripOwnedLongValueSurvivesSourceFree(t *testing.T) {
	proc := testutil.NewProcess(t, testutil.WithFileService(nil))
	checkExpressionStorageAfterCleanup(t, proc)
	typ := types.New(types.T_binary, 4096, 0)
	value := bytes.Repeat([]byte{0x5a}, 4096)
	input := batch.NewWithSize(1)
	input.Vecs[0] = vector.NewVec(typ, proc.Mp())
	inputFreed := false
	defer func() {
		if !inputFreed {
			input.Clean(proc.Mp())
		}
	}()
	require.NoError(t, vector.AppendBytes(input.Vecs[0], value, false, proc.Mp()))
	input.SetRowCount(1)

	expression := byteRoundTripExpression(t, proc, "hex", byteRoundTripColumn(typ))
	executor, err := NewExpressionExecutor(proc, expression)
	require.NoError(t, err)
	executorFreed := false
	defer func() {
		if !executorFreed {
			executor.Free()
		}
	}()
	owned, err := executor.EvalWithoutResultReusing(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	defer owned.Free(proc.Mp())

	executor.Free()
	executorFreed = true
	require.NoError(t, vector.SetBytesAt(input.Vecs[0], 0, bytes.Repeat([]byte{0xa5}, len(value)), proc.Mp()))
	input.Clean(proc.Mp())
	inputFreed = true
	require.Equal(t, value, owned.GetBytesAt(0))
}

func TestUUIDByteRoundTripInvalidLengthSelectionAndRecovery(t *testing.T) {
	proc := testutil.NewProcess(t, testutil.WithFileService(nil))
	checkExpressionStorageAfterCleanup(t, proc)
	typ := types.New(types.T_binary, 32, 0)
	valid := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	values := [][]byte{valid, valid[:15], valid}
	input := byteRoundTripBatch(t, proc, typ, values, nil)
	expression := byteRoundTripExpression(t, proc, "uuid", byteRoundTripColumn(typ))
	executor, err := NewExpressionExecutor(proc, expression)
	require.NoError(t, err)
	t.Cleanup(executor.Free)
	result, err := executor.Eval(proc, []*batch.Batch{input}, boolSelection([]bool{true, false, true}))
	require.NoError(t, err)
	requireByteRoundTripResults(t, result, values, nil, []bool{true, false, true})
	_, err = executor.Eval(proc, []*batch.Batch{input}, nil)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg))
	require.ErrorContains(t, err, "bin_to_uuid")
	result, err = executor.Eval(proc, []*batch.Batch{input}, boolSelection([]bool{true, false, true}))
	require.NoError(t, err)
	requireByteRoundTripResults(t, result, values, nil, []bool{true, false, true})

	constant := byteRoundTripExpression(t, proc, "uuid", byteRoundTripLiteral(typ, valid[:15], false))
	constantExecutor, err := NewExpressionExecutor(proc, constant)
	require.NoError(t, err)
	t.Cleanup(constantExecutor.Free)
	_, err = constantExecutor.Eval(proc, nil, nil)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg))
}

func BenchmarkByteRoundTrip(b *testing.B) {
	for _, issue := range []string{"hex", "uuid"} {
		for _, optimized := range []bool{true, false} {
			name := issue + "_control"
			if optimized {
				name = issue + "_target"
			}
			b.Run(name, func(b *testing.B) {
				proc := testutil.NewProcess(b, testutil.WithFileService(nil))
				typ := types.New(types.T_binary, 4096, 0)
				rows, width := 1024, 4096
				if issue == "uuid" {
					rows, width = 8192, 16
				}
				value := bytes.Repeat([]byte{0x5a}, width)
				values := make([][]byte, rows)
				for row := range values {
					values[row] = value
				}
				input := byteRoundTripBatch(b, proc, typ, values, nil)
				column := byteRoundTripColumn(typ)
				expression := byteRoundTripExpression(b, proc, issue, column)
				if !optimized {
					expression = bindTestFunction(b, proc, "concat", column, byteRoundTripLiteral(typ, []byte{}, false))
				}
				executor, err := NewExpressionExecutor(proc, expression)
				require.NoError(b, err)
				b.Cleanup(executor.Free)
				b.SetBytes(int64(rows * width))
				b.ReportAllocs()
				b.ResetTimer()
				for iteration := 0; iteration < b.N; iteration++ {
					result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
					if err != nil {
						b.Fatal(err)
					}
					if result.Length() != rows || !bytes.Equal(result.GetBytesAt(rows-1), value) {
						b.Fatal("incorrect benchmark result")
					}
				}
			})
		}
	}
}
