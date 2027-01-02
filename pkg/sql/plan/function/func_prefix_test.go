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
	tcs := []functionCase{
		newFunctionCase("prefix_eq",
			wantColumn(types.T_bool, []bool{true, false, true, true}),
			varcharCol("aa12", "bb22", "aa33", "aa44"),
			varcharCol("aa")),
		newFunctionCase("prefix_eq with null",
			wantColumn(types.T_bool, []bool{true, false, false, true}, 2),
			inputColumn(types.T_varchar, []string{"aa12", "bb22", "aa33", "aa44"}, 2),
			varcharCol("aa")),
		newFunctionCase("prefix_eq with empty prefix",
			wantColumn(types.T_bool, []bool{true, true, true, true}),
			varcharCol("aa12", "bb22", "cc33", "dd44"),
			varcharCol("")),
		newFunctionCase("prefix_eq with single char prefix",
			wantColumn(types.T_bool, []bool{true, true, false, false}),
			varcharCol("a1", "a2", "b3", "b4"),
			varcharCol("a")),
		newFunctionCase("prefix_eq all no match",
			wantColumn(types.T_bool, []bool{false, false, false, false}),
			varcharCol("xx11", "yy22", "zz33", "ww44"),
			varcharCol("aa")),
		newFunctionCase("prefix_eq with exact match",
			wantColumn(types.T_bool, []bool{true, false, false, false}),
			varcharCol("aa", "bb", "cc", "dd"),
			varcharCol("aa")),
	}

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range tcs {
		tc.check(t, proc, PrefixEq)
	}
}

func TestPrefixIn(t *testing.T) {
	tcs := []functionCase{
		newFunctionCase("prefix_in", wantColumn(types.T_bool, []bool{true, false, true}),
			varcharCol("aa12", "ab23", "bb34"),
			varcharCol("aa", "bb", "ss")),
		newFunctionCase("prefix_in propagates null when no non-null candidate matches",
			wantColumn(types.T_bool, []bool{true, false, false}, 1, 2),
			inputColumn(types.T_varchar, []string{"aa12", "ab23", "bb34"}, 2),
			inputColumn(types.T_varchar, []string{"aa", "bb", "ss"}, 2)),
		newFunctionCase("prefix_in with multiple prefixes match",
			wantColumn(types.T_bool, []bool{true, true, true, true}),
			varcharCol("abc123", "def456", "abx789", "defx000"),
			varcharCol("ab", "def")),
		newFunctionCase("prefix_in no match",
			wantColumn(types.T_bool, []bool{false, false, false, false}),
			varcharCol("xyz", "uvw", "rst", "opq"),
			varcharCol("aa", "bb", "cc")),
		newFunctionCase("prefix_in with single prefix",
			wantColumn(types.T_bool, []bool{true, false, true}),
			varcharCol("a123", "b456", "a789"),
			varcharCol("a")),
	}

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range tcs {
		tc.check(t, proc, newImplPrefixIn().doPrefixIn)
	}
}

func TestPrefixBetween(t *testing.T) {
	tcs := []functionCase{
		newFunctionCase("prefix_between",
			wantColumn(types.T_bool, []bool{true, true, true, false}),
			varcharCol("aa11", "aa22", "bb22", "ss34"),
			varcharCol("aa"),
			varcharCol("kk")),
		newFunctionCase("prefix_between with null",
			wantColumn(types.T_bool, []bool{true, false, true, false}, 1),
			inputColumn(types.T_varchar, []string{"aa11", "aa22", "bb22", "ss34"}, 1),
			varcharCol("aa"),
			varcharCol("kk")),
		newFunctionCase("prefix_between with equal bounds",
			wantColumn(types.T_bool, []bool{true, true, false, false}),
			varcharCol("aa11", "aa22", "bb22", "ss34"),
			varcharCol("aa"),
			varcharCol("aa")),
		newFunctionCase("prefix_between all out of range",
			wantColumn(types.T_bool, []bool{false, false, false, false}),
			varcharCol("zz11", "zz22", "zz33", "zz44"),
			varcharCol("aa"),
			varcharCol("mm")),
		newFunctionCase("prefix_between all in range",
			wantColumn(types.T_bool, []bool{true, true, true, true}),
			varcharCol("mm11", "mm22", "mm33", "mm44"),
			varcharCol("aa"),
			varcharCol("zz")),
	}

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range tcs {
		tc.check(t, proc, PrefixBetween)
	}
}

func TestPrefixInRange(t *testing.T) {
	tcs := []functionCase{
		newFunctionCase("prefix_in_range []",
			wantColumn(types.T_bool, []bool{true, true, true, false}),
			varcharCol("aa11", "aa22", "bb22", "ss34"),
			varcharCol("aa"),
			varcharCol("kk"),
			inputColumn(types.T_uint8, []uint8{0})),
		newFunctionCase("prefix_in_range [] with null",
			wantColumn(types.T_bool, []bool{true, false, true, false}, 1),
			inputColumn(types.T_varchar, []string{"aa11", "aa22", "bb22", "ss34"}, 1),
			varcharCol("aa"),
			varcharCol("kk"),
			inputColumn(types.T_uint8, []uint8{0})),
		newFunctionCase("prefix_in_range ()",
			wantColumn(types.T_bool, []bool{false, false, true, false}),
			varcharCol("aa11", "aa22", "bb22", "ss34"),
			varcharCol("aa"),
			varcharCol("kk"),
			inputColumn(types.T_uint8, []uint8{3})),
		newFunctionCase("prefix_in_range () with null",
			wantColumn(types.T_bool, []bool{false, false, true, false}, 1),
			inputColumn(types.T_varchar, []string{"aa11", "aa22", "bb22", "ss34"}, 1),
			varcharCol("aa"),
			varcharCol("kk"),
			inputColumn(types.T_uint8, []uint8{3})),
		newFunctionCase("prefix_in_range (] flag=1",
			wantColumn(types.T_bool, []bool{false, false, true, false}),
			varcharCol("aa11", "aa22", "bb22", "ss34"),
			varcharCol("aa"),
			varcharCol("kk"),
			inputColumn(types.T_uint8, []uint8{1})),
		newFunctionCase("prefix_in_range [) flag=2",
			wantColumn(types.T_bool, []bool{true, true, true, false}),
			varcharCol("aa11", "aa22", "bb22", "ss34"),
			varcharCol("aa"),
			varcharCol("kk"),
			inputColumn(types.T_uint8, []uint8{2})),
		newFunctionCase("prefix_in_range with equal bounds",
			wantColumn(types.T_bool, []bool{true, true, false, false}),
			varcharCol("aa11", "aa22", "bb22", "ss34"),
			varcharCol("aa"),
			varcharCol("aa"),
			inputColumn(types.T_uint8, []uint8{0})),
	}

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range tcs {
		tc.check(t, proc, PrefixInRange)
	}
}

func TestPrefixEqEmptyInput(t *testing.T) {
	tcs := []functionCase{
		newFunctionCase("prefix_eq all nulls",
			wantColumn(types.T_bool, []bool{false, false, false, false}, 0, 1, 2, 3),
			inputColumn(types.T_varchar, []string{"aa12", "bb22", "cc33", "dd44"}, 0, 1, 2, 3),
			varcharCol("aa")),
	}

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range tcs {
		tc.check(t, proc, PrefixEq)
	}
}

func TestPrefixInAdvanced(t *testing.T) {
	tcs := []functionCase{
		newFunctionCase("prefix_in with overlapping prefixes",
			wantColumn(types.T_bool, []bool{true, true, true, false}),
			varcharCol("abc", "abcd", "abcde", "xyz"),
			varcharCol("abc", "abcd")),
		newFunctionCase("prefix_in multiple nulls",
			wantColumn(types.T_bool, []bool{false, false, true}, 0, 1),
			inputColumn(types.T_varchar, []string{"aa12", "bb22", "cc33"}, 0, 1),
			varcharCol("aa", "bb", "cc")),
		newFunctionCase("prefix_in with empty prefix set",
			wantColumn(types.T_bool, []bool{false, false, false}),
			varcharCol("aa12", "bb22", "cc33"),
			NewFunctionTestInput(types.T_varchar.ToType(),
				[]string{}, []bool{})),
	}

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range tcs {
		tc.check(t, proc, newImplPrefixIn().doPrefixIn)
	}
}

func TestPrefixBetweenReversed(t *testing.T) {
	tcs := []functionCase{
		newFunctionCase("prefix_between reversed bounds",
			wantColumn(types.T_bool, []bool{false, false, false, false}),
			varcharCol("aa11", "mm22", "zz33", "ss34"),
			varcharCol("zz"),
			varcharCol("aa")),
	}

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range tcs {
		tc.check(t, proc, PrefixBetween)
	}
}

func TestPrefixInRangeAdvanced(t *testing.T) {
	tcs := []functionCase{
		newFunctionCase("prefix_in_range reversed bounds with flag=0",
			wantColumn(types.T_bool, []bool{false, false, false}),
			varcharCol("mm11", "mm22", "mm33"),
			varcharCol("zz"),
			varcharCol("aa"),
			inputColumn(types.T_uint8, []uint8{0})),
		newFunctionCase("prefix_in_range all match with flag=2",
			wantColumn(types.T_bool, []bool{true, true, true}),
			varcharCol("mm11", "mm22", "mm33"),
			varcharCol("aa"),
			varcharCol("zz"),
			inputColumn(types.T_uint8, []uint8{2})),
		newFunctionCase("prefix_in_range with multiple nulls",
			wantColumn(types.T_bool, []bool{false, true, false}, 0, 2),
			inputColumn(types.T_varchar, []string{"aa11", "bb22", "cc33"}, 0, 2),
			varcharCol("a"),
			varcharCol("c"),
			inputColumn(types.T_uint8, []uint8{0})),
	}

	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, tc := range tcs {
		tc.check(t, proc, PrefixInRange)
	}
}

func TestPrefixInRangeRowFlags(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	newFunctionCase("NULL and invalid flags do not affect adjacent rows",
		wantColumn(types.T_bool, []bool{false, true, false, false, true}, 0),
		varcharCol("a1", "a2", "a3", "b1", "b2"),
		varcharCol("a"), varcharCol("b"),
		inputColumn(types.T_uint8, []uint8{0, 0, 1, 4, 1}, 0)).check(t, proc, PrefixInRange)
}

func TestPrefixRangeRowBounds(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	want := wantColumn(types.T_bool, []bool{false, true, false, false, false}, 2, 4)
	values := constValue(types.T_varchar, "a1")
	lower := inputColumn(types.T_varchar, []string{"z", "a", "a", "a", "a"}, 2)
	upper := inputColumn(types.T_varchar, []string{"b", "b", "b", "0", "b"}, 4)
	newFunctionCase("prefix_between with varying bounds", want, values, lower, upper).check(t, proc, PrefixBetween)
	newFunctionCase("prefix_in_range with varying bounds", want, values, lower, upper,
		inputColumn(types.T_uint8, []uint8{0})).check(t, proc, PrefixInRange)
}
