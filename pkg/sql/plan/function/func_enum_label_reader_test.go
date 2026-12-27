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

package function

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func labelCall(t *testing.T, id int32, overload int32, args ...*plan.Expr) Execution {
	fid := EncodeOverloadID(id, overload)
	function, err := GetFunctionById(t.Context(), fid)
	require.NoError(t, err)
	execution, err := function.GetPlanExecution(&plan.Function{Func: &plan.ObjectRef{Obj: fid}, Args: args})
	require.NoError(t, err)
	return execution
}

func runLabels(proc *process.Process, eval executeLogicOfOverload, inputs ...FunctionTestInput) ([]string, error) {
	testCase := NewFunctionTestCase(proc, inputs, NewFunctionTestResult(types.T_varchar.ToType(), false, nil, nil), eval)
	defer testCase.Free()
	result, err := testCase.DebugRun()
	if err != nil {
		return nil, err
	}
	labels := make([]string, result.Length())
	for i := range labels {
		labels[i] = "NULL"
		if !result.IsNull(uint64(i)) {
			labels[i] = result.GetStringAt(i)
		}
	}
	return labels, nil
}

func textLiteral(value string) *plan.Expr {
	return &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: value}}}}
}

// TestLabelReader checks the execution for a definition that is a literal in the
// plan against the functions, which decode the definition for every call.
func TestLabelReader(t *testing.T) {
	proc := testutil.NewProcess(t)
	text, enum, number, integer := types.T_varchar.ToType(), types.T_enum.ToType(), types.T_uint64.ToType(), types.T_int64.ToType()
	column := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}

	for _, test := range []struct {
		definition string
		encoding   int64
		members    int
	}{{"red,,green", 0, 3}, {"3#3:red0:5:green", 1, 3}, {"2#1:x3:y,z", 1, 2}, {"", 0, 0}, {"red", 7, 1}, {"red", -1, 1}, {"2#9:red", 1, 1}, {"2#3:redxxxx", 1, 1}} {
		for ordinal := range test.members + 2 {
			for _, rows := range []int{1, 3} {
				encoding := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: test.encoding}}}}
				execution := labelCall(t, CAST_INDEX_TO_VALUE, 1, textLiteral(test.definition), column, encoding)
				values := make([]types.Enum, rows)
				values[rows-1] = types.Enum(ordinal)
				for call := range 3 {
					isNull := make([]bool, rows)
					isNull[rows-1] = call == 2
					inputs := []FunctionTestInput{
						NewFunctionTestConstInput(text, slices.Repeat([]string{test.definition}, rows), nil),
						NewFunctionTestInput(enum, values, isNull),
						NewFunctionTestConstInput(integer, slices.Repeat([]int64{test.encoding}, rows), nil),
					}
					got, gotErr := runLabels(proc, execution.Eval, inputs...)
					want, wantErr := runLabels(proc, castTaggedEnumIndexToValue, inputs...)
					require.Equal(t, wantErr, gotErr, "%v %d", test, ordinal)
					require.Equal(t, want, got, "%v %d", test, ordinal)
				}
			}
		}
	}

	for _, definition := range []string{"a,b,c", ",", "gr\u00fcn,rot", "", "a,a"} {
		execution := labelCall(t, CAST_INDEX_TO_SET_VALUE, 0, textLiteral(definition), column)
		for bits := range uint64(9) {
			for _, isNull := range []bool{false, true} {
				inputs := []FunctionTestInput{
					NewFunctionTestConstInput(text, []string{definition, definition}, nil),
					NewFunctionTestInput(number, []uint64{0, bits}, []bool{isNull, isNull}),
				}
				got, gotErr := runLabels(proc, execution.Eval, inputs...)
				want, wantErr := runLabels(proc, CastSetIndexToValue, inputs...)
				require.Equal(t, wantErr, gotErr, "%q %d", definition, bits)
				require.Equal(t, want, got, "%q %d", definition, bits)
			}
		}
	}

	// Without a literal the functions themselves run.
	for _, definition := range []*plan.Expr{column, {Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}} {
		require.Nil(t, newLabelReader(&plan.Function{Func: &plan.ObjectRef{Obj: EncodeOverloadID(CAST_INDEX_TO_VALUE, 0)}, Args: []*plan.Expr{definition, column}}))
	}
}
