// Copyright 2027 Matrix Origin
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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func newJQTestProcess(t *testing.T) *process.Process {
	t.Helper()
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		proc.Free()
		require.Zero(t, mp.CurrNB())
		require.Zero(t, mp.OnHeapCurrNB())
	})
	return proc
}

func TestJSONResultWriteFailure(t *testing.T) {
	proc := newJQTestProcess(t)

	// Only the middle result exceeds the output pool. Ignoring its failure
	// would move the last row into its position.
	docs := varcharCol("1", `"`+strings.Repeat("x", mpool.MB)+`"`, "3")
	filter := constValue(types.T_varchar, ".")
	for _, tc := range []struct {
		name string
		fn   fEvalFn
		args []FunctionTestInput
		last string
	}{
		{"jq", newOpBuiltInJq().jq, []FunctionTestInput{docs, filter}, "3"},
		{"try_jq", newOpBuiltInJq().tryJq, []FunctionTestInput{docs, varcharCol(".", ".", ".")}, "3"},
		{"json_row", newOpBuiltInJsonRow().jsonRow, []FunctionTestInput{docs}, `["3"]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typ := types.T_varchar.ToType()
			c := NewFunctionTestCase(proc, tc.args, NewFunctionTestResult(typ, false, nil, nil), tc.fn)
			defer c.Free()
			mp, err := mpool.NewMPool(t.Name(), mpool.MB, mpool.NoFixed)
			require.NoError(t, err)
			defer mpool.DeleteMPool(mp)
			out := vector.NewFunctionResultWrapper(typ, mp)
			defer out.Free()

			require.NoError(t, out.PreExtendAndReset(3))
			err = tc.fn(c.parameters, out, proc, 3, nil)
			require.True(t, mpool.IsMPoolCapacityFailure(err), "got %v", err)

			// Reuse the same encoders after the early return.
			require.NoError(t, out.PreExtendAndReset(3))
			mask := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, false, true}}
			require.NoError(t, tc.fn(c.parameters, out, proc, 3, mask))
			v := out.GetResultVector()
			require.Equal(t, 3, v.Length())
			require.True(t, v.IsNull(1))
			require.Equal(t, tc.last, v.GetStringAt(2))
		})
	}
}

func TestTryJQRows(t *testing.T) {
	v := types.T_varchar
	docs := varcharCol("1", "2", "3")
	nulls := wantColumn(v, []string{"", "", ""}, 0, 1, 2)
	proc := newJQTestProcess(t)
	fn := newOpBuiltInJq().tryJq
	for _, tc := range []functionCase{
		newFunctionCase("invalid constant filter", nulls, docs, constValue(v, "[")),
		newFunctionCase("NULL document", nulls, constColumn(v, []string{""}, 0), docs),
		newFunctionCase("NULL filter", nulls, docs, constColumn(v, []string{""}, 0)),
		newFunctionCase("discard partial output", wantColumn(v, []string{"1", "", "3"}, 1),
			docs, varcharCol(".", `., error("stop")`, ".")),
		newFunctionCase("varying filters", wantColumn(v, []string{"1", "", "2"}, 1),
			constValue(v, "1"), varcharCol(".", "[", ".+1")),
	} {
		t.Run(tc.info, func(t *testing.T) {
			tc.check(t, proc, fn)
		})
	}
}

func TestJQConstantRows(t *testing.T) {
	proc := newJQTestProcess(t)
	fn := newOpBuiltInJq().jq
	c := NewFunctionTestCase(proc, []FunctionTestInput{
		constValue(types.T_varchar, "1"), constValue(types.T_varchar, "."),
	}, NewFunctionTestResult(types.T_varchar.ToType(), false, nil, nil), fn)
	defer c.Free()

	mask := &FunctionSelectList{AnyNull: true, SelectList: []bool{false, true, true}}
	require.NoError(t, c.result.PreExtendAndReset(3))
	require.NoError(t, fn(c.parameters, c.result, proc, 3, mask))
	v := c.result.GetResultVector()
	require.Equal(t, 3, v.Length())
	require.True(t, v.IsNull(0))
	require.Equal(t, "1", v.GetStringAt(1))
	require.Equal(t, "1", v.GetStringAt(2))
}
