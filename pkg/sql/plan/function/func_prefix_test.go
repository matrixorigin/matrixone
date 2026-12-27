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

package function

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestPrefixEq(t *testing.T) {
	tcs := []scalarCase{
		namedCase("& test prefix_eq",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, true, true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa12", "bb22", "aa33", "aa44"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
		),
		namedCase("& test prefix_eq with null",
			NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, false, true}, []bool{false, false, true, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"aa12", "bb22", "aa33", "aa44"}, []bool{false, false, true, false}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
		),
		namedCase("& test prefix_eq with empty prefix",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, true, true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa12", "bb22", "cc33", "dd44"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{""}, nil),
		),
		namedCase("& test prefix_eq with single char prefix",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, false, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"a1", "a2", "b3", "b4"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"a"}, nil),
		),
		namedCase("& test prefix_eq all no match",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"xx11", "yy22", "zz33", "ww44"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
		),
		namedCase("& test prefix_eq with exact match",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa", "bb", "cc", "dd"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
		),
	}

	proc := testutil.NewProcess(t)
	for _, tc := range tcs {
		checkNamedFunction(t, proc, PrefixEq, tc.info, tc.expect, tc.inputs...)
	}
}

func TestPrefixIn(t *testing.T) {
	tcs := []scalarCase{
		namedCase("& test prefix_in",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa12", "ab23", "bb34"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa", "bb", "ss"}, nil),
		),
		namedCase("& test prefix_in propagates null when no non-null candidate matches",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, false}, []bool{false, true, true}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa12", "ab23", "bb34"}, []bool{false, false, true}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa", "bb", "ss"}, []bool{false, false, true}),
		),
		namedCase("& test prefix_in with multiple prefixes match",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, true, true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"abc123", "def456", "abx789", "defx000"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"ab", "def"}, nil),
		),
		namedCase("& test prefix_in no match",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"xyz", "uvw", "rst", "opq"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa", "bb", "cc"}, nil),
		),
		namedCase("& test prefix_in with single prefix",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, false, true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"a123", "b456", "a789"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"a"}, nil),
		),
		namedCase("& test prefix_in returns null for unmatched values with null needles",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, true, false}, []bool{true, false, true}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa12", "bb34", "cc56"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa", "bb", ""}, []bool{true, false, true}),
		),
		namedCase("& test prefix_in returns null with only null needles",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false}, []bool{true, true}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa12", "bb34"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{""}, []bool{true}),
		),
	}

	proc := testutil.NewProcess(t)
	for _, tc := range tcs {
		checkNamedFunction(t, proc, newImplPrefixIn().doPrefixIn, tc.info, tc.expect, tc.inputs...)
	}
}

func TestPrefixBetween(t *testing.T) {
	tcs := []scalarCase{
		namedCase("& test prefix_between",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, true, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa11", "aa22", "bb22", "ss34"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"kk"}, nil),
		),
		namedCase("& test prefix_between with null",
			NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, true, false}, []bool{false, true, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"aa11", "aa22", "bb22", "ss34"}, []bool{false, true, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"kk"}, nil),
		),
		namedCase("& test prefix_between with equal bounds",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, false, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa11", "aa22", "bb22", "ss34"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
		),
		namedCase("& test prefix_between all out of range",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"zz11", "zz22", "zz33", "zz44"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"mm"}, nil),
		),
		namedCase("& test prefix_between all in range",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, true, true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"mm11", "mm22", "mm33", "mm44"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"zz"}, nil),
		),
	}

	proc := testutil.NewProcess(t)
	for _, tc := range tcs {
		checkNamedFunction(t, proc, PrefixBetween, tc.info, tc.expect, tc.inputs...)
	}
}

func TestPrefixInRange(t *testing.T) {
	tcs := []scalarCase{
		namedCase("& test prefix_in_range []",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, true, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa11", "aa22", "bb22", "ss34"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"kk"}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{0}, nil),
		),
		namedCase("& test prefix_in_range [] with null",
			NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{true, false, true, false}, []bool{false, true, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"aa11", "aa22", "bb22", "ss34"}, []bool{false, true, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"kk"}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{0}, nil),
		),
		namedCase("& test prefix_in_range ()",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, true, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa11", "aa22", "bb22", "ss34"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"kk"}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{3}, nil),
		),
		namedCase("& test prefix_in_range () with null",
			NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{false, false, true, false}, []bool{false, true, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"aa11", "aa22", "bb22", "ss34"}, []bool{false, true, false, false}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"kk"}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{3}, nil),
		),
		namedCase("& test prefix_in_range (] flag=1",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, true, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa11", "aa22", "bb22", "ss34"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"kk"}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{1}, nil),
		),
		namedCase("& test prefix_in_range [) flag=2",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, true, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa11", "aa22", "bb22", "ss34"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"kk"}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{2}, nil),
		),
		namedCase("& test prefix_in_range with equal bounds",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, false, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa11", "aa22", "bb22", "ss34"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{0}, nil),
		),
	}

	proc := testutil.NewProcess(t)
	for _, tc := range tcs {
		checkNamedFunction(t, proc, PrefixInRange, tc.info, tc.expect, tc.inputs...)
	}
}

func TestPrefixEqEmptyInput(t *testing.T) {
	tcs := []scalarCase{
		namedCase("& test prefix_eq all nulls",
			NewFunctionTestResult(types.T_bool.ToType(), false,
				[]bool{false, false, false, false}, []bool{true, true, true, true}),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{"aa12", "bb22", "cc33", "dd44"}, []bool{true, true, true, true}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
		),
	}

	proc := testutil.NewProcess(t)
	for _, tc := range tcs {
		checkNamedFunction(t, proc, PrefixEq, tc.info, tc.expect, tc.inputs...)
	}
}

func TestPrefixInAdvanced(t *testing.T) {
	tcs := []scalarCase{
		namedCase("& test prefix_in with overlapping prefixes",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, true, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"abc", "abcd", "abcde", "xyz"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"abc", "abcd"}, nil),
		),
		namedCase("& test prefix_in multiple nulls",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, true}, []bool{true, true, false}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa12", "bb22", "cc33"}, []bool{true, true, false}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa", "bb", "cc"}, nil),
		),
		namedCase("& test prefix_in with empty prefix set",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa12", "bb22", "cc33"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{}, []bool{}),
		),
	}

	proc := testutil.NewProcess(t)
	for _, tc := range tcs {
		checkNamedFunction(t, proc, newImplPrefixIn().doPrefixIn, tc.info, tc.expect, tc.inputs...)
	}
}

func TestPrefixBetweenReversed(t *testing.T) {
	tcs := []scalarCase{
		namedCase("& test prefix_between reversed bounds",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa11", "mm22", "zz33", "ss34"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"zz"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
		),
	}

	proc := testutil.NewProcess(t)
	for _, tc := range tcs {
		checkNamedFunction(t, proc, PrefixBetween, tc.info, tc.expect, tc.inputs...)
	}
}

func TestPrefixInRangeAdvanced(t *testing.T) {
	tcs := []scalarCase{
		namedCase("& test prefix_in_range reversed bounds with flag=0",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, false, false}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"mm11", "mm22", "mm33"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"zz"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{0}, nil),
		),
		namedCase("& test prefix_in_range all match with flag=2",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{true, true, true}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"mm11", "mm22", "mm33"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"zz"}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{2}, nil),
		),
		namedCase("& test prefix_in_range with multiple nulls",
			NewFunctionTestResult(types.T_bool.ToType(), false, []bool{false, true, false}, []bool{true, false, true}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"aa11", "bb22", "cc33"}, []bool{true, false, true}),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"a"}, nil),
			NewFunctionTestInput(types.T_varchar.ToType(), []string{"c"}, nil),
			NewFunctionTestInput(types.T_uint8.ToType(), []uint8{0}, nil),
		),
	}

	proc := testutil.NewProcess(t)
	for _, tc := range tcs {
		checkNamedFunction(t, proc, PrefixInRange, tc.info, tc.expect, tc.inputs...)
	}
}
