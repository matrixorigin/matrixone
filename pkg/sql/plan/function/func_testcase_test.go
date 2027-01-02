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

package function

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func newScalarTestProcess(t testing.TB) *process.Process {
	t.Helper()
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB())
		require.Zero(t, mp.OnHeapCurrNB())
	})

	// Cleanup runs in reverse order, so the balance check follows Free.
	proc := process.NewTopProcess(context.Background(), mp, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	t.Cleanup(proc.Free)
	return proc
}

func (fc FunctionTestCase) WithSelectList(selection *FunctionSelectList) FunctionTestCase {
	original := fc.fn
	fc.fn = func(v []*vector.Vector, r vector.FunctionResultWrapper, p *process.Process, n int, _ *FunctionSelectList) error {
		return original(v, r, p, n, selection)
	}
	return fc
}

func (fc *FunctionTestCase) Free() {
	for _, v := range fc.parameters {
		v.Free(fc.proc.Mp())
	}
	fc.parameters = nil
	fc.result.Free()
}

func (fc *FunctionTestCase) RunAndFree() (bool, string) {
	defer fc.Free()
	return fc.Run()
}

type functionCase struct {
	info   string
	inputs []FunctionTestInput
	expect FunctionTestResult
}

func newFunctionCase(name string, want FunctionTestResult, inputs ...FunctionTestInput) functionCase {
	return functionCase{info: name, inputs: inputs, expect: want}
}

// Column helpers take zero-based NULL row indexes. Keep parameterized types
// (e.g. DECIMAL with a non-default scale) on the full constructors.
func columnNulls(size int, rows []int) []bool {
	if len(rows) == 0 {
		return nil
	}
	mask := make([]bool, size)
	for _, row := range rows {
		mask[row] = true
	}
	return mask
}

func inputColumn[T any](oid types.T, values []T, nullRows ...int) FunctionTestInput {
	return NewFunctionTestInput(oid.ToType(), values, columnNulls(len(values), nullRows))
}

func constColumn[T any](oid types.T, values []T, nullRows ...int) FunctionTestInput {
	return NewFunctionTestConstInput(oid.ToType(), values, columnNulls(len(values), nullRows))
}

func constValue[T any](oid types.T, value T) FunctionTestInput {
	return constColumn(oid, []T{value})
}

func wantColumn[T any](oid types.T, values []T, nullRows ...int) FunctionTestResult {
	return NewFunctionTestResult(oid.ToType(), false, values, columnNulls(len(values), nullRows))
}

func varcharCol(values ...string) FunctionTestInput {
	return inputColumn(types.T_varchar, values)
}

func geometryCol(values ...string) FunctionTestInput {
	return inputColumn(types.T_geometry, values)
}

func int64Col(values ...int64) FunctionTestInput {
	return inputColumn(types.T_int64, values)
}

func (tc functionCase) check(t *testing.T, proc *process.Process, fn fEvalFn) {
	t.Helper()
	fc := NewFunctionTestCase(proc, tc.inputs, tc.expect, fn)
	ok, info := fc.RunAndFree()
	require.True(t, ok, "%s: %s", tc.info, info)
}

func requireFunction(t *testing.T, proc *process.Process, fn fEvalFn, want FunctionTestResult, inputs ...FunctionTestInput) {
	t.Helper()
	newFunctionCase(t.Name(), want, inputs...).check(t, proc, fn)
}

func requireFunctionError(t *testing.T, proc *process.Process, fn fEvalFn, oid types.T, inputs ...FunctionTestInput) error {
	t.Helper()
	fc := NewFunctionTestCase(proc, inputs, FunctionTestResult{typ: oid.ToType()}, fn)
	defer fc.Free()
	require.NoError(t, fc.result.PreExtendAndReset(fc.fnLength))
	_, err := fc.DebugRun()
	require.Error(t, err)
	return err
}

func runFunctionCases(t *testing.T, fn fEvalFn, cases []functionCase) {
	t.Helper()
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range cases {
		t.Run(tc.info, func(t *testing.T) {
			tc.check(t, proc, fn)
		})
	}
}

func benchmarkFunctionCases(b *testing.B, fn fEvalFn, cases []functionCase) {
	proc := testutil.NewProcess(b)
	defer proc.Free()
	for _, tc := range cases {
		b.Run(tc.info, func(b *testing.B) {
			fc := NewFunctionTestCase(proc, tc.inputs, tc.expect, fn)
			defer fc.Free()
			ok, info := fc.Run()
			require.True(b, ok, info)
			for b.Loop() {
				if err := fc.result.PreExtendAndReset(fc.fnLength); err != nil {
					b.Fatal(err)
				}
				err := fn(fc.parameters, fc.result, proc, fc.fnLength, nil)
				if (err != nil) != tc.expect.wantErr {
					b.Fatalf("want error %t, got %v", tc.expect.wantErr, err)
				}
			}
		})
	}
}

func TestFunctionTestCaseChecksEveryRow(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	tp := types.T_int64.ToType()
	inputs := []FunctionTestInput{
		NewFunctionTestConstInput(tp, []int64{3}, nil),
		NewFunctionTestInput(tp, []int64{4, 5}, nil),
	}
	for _, tc := range []struct {
		name    string
		want    []int64
		nulls   []bool
		failure string
	}{
		{"broadcast", []int64{7, 8}, nil, ""},
		{"wrong second value", []int64{7, 9}, nil, "row 2 expected 9, got 8"},
		{"unexpected non-null", []int64{7, 0}, []bool{false, true}, "row 2 expected NULL, got 8"},
		{"short expectation", []int64{7}, nil, "expected vector length 1 differs from input length 2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := proc.Mp().CurrNB()
			fc := NewFunctionTestCase(proc, inputs, NewFunctionTestResult(tp, false, tc.want, tc.nulls), plusFn)
			ok, info := fc.RunAndFree()
			require.Equal(t, before, proc.Mp().CurrNB(), "fixture must release its vectors even when comparison fails")
			require.Equal(t, tc.failure == "", ok, "%s", info)
			if !ok {
				require.Contains(t, info, tc.failure)
			}
		})
	}

	t.Run("error after writing matching rows", func(t *testing.T) {
		fn := func(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, n int, sel *FunctionSelectList) error {
			if err := plusFn(args, result, proc, n, sel); err != nil {
				return err
			}
			return context.Canceled
		}
		before := proc.Mp().CurrNB()
		fc := NewFunctionTestCase(proc, inputs, wantColumn(types.T_int64, []int64{7, 8}), fn)
		ok, info := fc.RunAndFree()
		require.False(t, ok)
		require.Contains(t, info, context.Canceled.Error())
		require.Equal(t, before, proc.Mp().CurrNB())
	})
}
