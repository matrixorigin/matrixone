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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestJsonContainsConstantPathCache(t *testing.T) {
	op := newOpBuiltInJsonContains()
	proc := testutil.NewProcess(t)
	checkFunction(t, proc, op.jsonContains,
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 0, 0}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"k":1}`, `{"k":2}`, `{"k":1}`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`, `1`, `2`}, nil),
		NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$.k"}, nil),
	)
}

func TestJsonContainsDynamicPathAndNull(t *testing.T) {
	op := newOpBuiltInJsonContains()
	proc := testutil.NewProcess(t)
	checkFunction(t, proc, op.jsonContains,
		NewFunctionTestResult(types.T_int64.ToType(), false, []int64{1, 0, 1}, []bool{false, true, false}),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`{"k":1,"a":2}`, `{"k":1,"a":2}`, `{"k":1,"a":2}`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{`1`, `1`, `2`}, nil),
		NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.k", "", "$.a"}, []bool{false, true, false}),
	)
}

func TestJsonContainsInvalidPath(t *testing.T) {
	for _, test := range []struct {
		name  string
		paths FunctionTestInput
		rows  int
	}{
		{
			name:  "constant path",
			paths: NewFunctionTestConstInput(types.T_varchar.ToType(), []string{"$["}, nil),
			rows:  1,
		},
		{
			name:  "dynamic path after a valid row",
			paths: NewFunctionTestInput(types.T_varchar.ToType(), []string{"$.k", "$["}, nil),
			rows:  2,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			op := newOpBuiltInJsonContains()
			proc := testutil.NewProcess(t)
			targets := make([]string, test.rows)
			candidates := make([]string, test.rows)
			for i := range targets {
				targets[i] = `{"k":1}`
				candidates[i] = `1`
			}
			checkFunction(t, proc, op.jsonContains,
				NewFunctionTestResult(types.T_int64.ToType(), true, make([]int64, test.rows), nil),
				NewFunctionTestInput(types.T_varchar.ToType(), targets, nil),
				NewFunctionTestInput(types.T_varchar.ToType(), candidates, nil),
				test.paths,
			)
		})
	}
}
