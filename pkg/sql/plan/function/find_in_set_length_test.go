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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// MySQL finds nothing in a list with fewer bytes than the searched string,
// even where the collation makes a member equal to it.
func TestFindInSetListShorterThanString(t *testing.T) {
	text := types.T_varchar.ToType()
	unicodeText := types.T_varchar.ToType()
	unicodeText.Charset = types.CharsetUTF8MB4UnicodeCI
	needles := []string{"é", "é", "é", "é", "e", "É", "éé", "éé"}
	lists := []string{"e", "è", "e,x", "x,e", "é", "é", "ee,", "ee,x"}
	want := []uint64{0, 1, 1, 2, 1, 1, 0, 1}
	for name, typ := range map[string]types.Type{"general_ci": text, "unicode_ci": unicodeText} {
		t.Run(name, func(t *testing.T) {
			tc := NewFunctionTestCase(testutil.NewProcess(t), []FunctionTestInput{
				NewFunctionTestInput(typ, needles, nil),
				NewFunctionTestInput(typ, lists, nil),
			}, NewFunctionTestResult(types.T_uint64.ToType(), false, want, nil), FindInSet)
			ok, info := tc.RunAndFree()
			require.True(t, ok, info)
		})
		t.Run(name+" constant list", func(t *testing.T) {
			tc := NewFunctionTestCase(testutil.NewProcess(t), []FunctionTestInput{
				NewFunctionTestInput(typ, []string{"é", "e", "", "E"}, []bool{false, false, true, false}),
				NewFunctionTestConstInput(typ, []string{"e"}, nil),
			}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{0, 1, 0, 1}, []bool{false, false, true, false}), FindInSet)
			ok, info := tc.RunAndFree()
			require.True(t, ok, info)
		})
	}
}

// The index built for a long constant list must apply the same rule.
func TestFindInSetIndexedListShorterThanString(t *testing.T) {
	text := types.T_varchar.ToType()
	list := []byte("e")
	for _, indexed := range []bool{false, true} {
		proc := testutil.NewProcess(t)
		state := &findInSetConstantListState{workThreshold: 1024}
		if indexed {
			var err error
			state.indexed, err = prepareFindInSetConstantList(proc, list, likeFoldModeFor(text.Charset), text, true)
			require.NoError(t, err)
		}
		tc := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(text, []string{"é", "e", "E"}, nil),
			NewFunctionTestConstInput(text, []string{string(list)}, nil),
		}, NewFunctionTestResult(types.T_uint64.ToType(), false, []uint64{0, 1, 1}, nil),
			func(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
				return findInSetResultWithState[uint64](ivecs, result, proc, length, func(v uint64) uint64 { return v }, state)
			})
		ok, info := tc.RunAndFree()
		require.True(t, ok, info)
	}
}
