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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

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

func runFunctionCases(t *testing.T, fn fEvalFn, cases []tcTemp) {
	t.Helper()
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range cases {
		t.Run(tc.info, func(t *testing.T) {
			fc := NewFunctionTestCase(proc, tc.inputs, tc.expect, fn)
			ok, info := fc.RunAndFree()
			require.True(t, ok, "%s", info)
		})
	}
}

func benchmarkFunctionCases(b *testing.B, fn fEvalFn, cases []tcTemp) {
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
			fc := NewFunctionTestCase(proc, inputs, NewFunctionTestResult(tp, false, tc.want, tc.nulls), plusFn)
			ok, info := fc.RunAndFree()
			require.Equal(t, tc.failure == "", ok, info)
			if !ok {
				require.Contains(t, info, tc.failure)
			}
		})
	}
}
