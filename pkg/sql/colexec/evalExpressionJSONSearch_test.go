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

package colexec

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestJSONSearchExecutorArgumentOrder(t *testing.T) {
	proc := testutil.NewProcess(t, testutil.WithFileService(nil))
	checkExpressionStorageAfterCleanup(t, proc)
	input := batch.NewWithSize(6)
	defer input.Clean(proc.Mp())
	input.SetRowCount(4)
	const malformed = "not JSON"
	input.Vecs[0] = testutil.MakeVarcharVector([]string{"", "{\"a\":\"x\"}", "{\"a\":\"x\"}", malformed}, []uint64{0}, proc.Mp())
	input.Vecs[1] = testutil.MakeVarcharVector([]string{"one", "", "one", "one"}, []uint64{1}, proc.Mp())
	input.Vecs[2] = testutil.MakeVarcharVector([]string{"bad", "", "$.a", "bad"}, []uint64{1}, proc.Mp())
	input.Vecs[3] = testutil.MakeVarcharVector([]string{malformed, malformed, "\"$.a\"", malformed}, nil, proc.Mp())
	input.Vecs[4] = testutil.MakeVarcharVector([]string{malformed, malformed, "\"x\"", malformed}, nil, proc.Mp())
	input.Vecs[5] = testutil.MakeVarcharVector([]string{malformed, "\"one\"", "\"one\"", malformed}, nil, proc.Mp())

	textType := types.T_varchar.ToType().PlanType()
	column := func(pos int32) *plan.Expr {
		return &plan.Expr{Typ: textType, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
	}
	literal := func(value string, null bool) *plan.Expr {
		return &plan.Expr{Typ: textType, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: null, Value: &plan.Literal_Sval{Sval: value}}}}
	}
	computedText := func(pos int32) *plan.Expr {
		cast := bindTestCast(t, proc, 1, column(pos), types.T_json.ToType())
		return bindTestFunction(t, proc, "json_unquote", cast)
	}
	document, mode, path := column(0), column(1), column(2)
	escape := literal("", true)
	term := literal("x", false)
	matchingPath := "\"$.a\""

	for _, tc := range []struct {
		name      string
		args      []*plan.Expr
		selection []bool
		want      []string
		wantError string
	}{
		{"NULL document masks computed mode", []*plan.Expr{document, computedText(5), term, escape, path}, []bool{true, false, true, false}, []string{"", "", matchingPath, ""}, ""},
		{"NULL mode masks computed path", []*plan.Expr{document, mode, term, escape, computedText(3)}, []bool{true, true, true, false}, []string{"", "", matchingPath, ""}, ""},
		{"NULL path masks computed pattern", []*plan.Expr{document, literal("one", false), computedText(4), escape, path}, []bool{true, true, true, false}, []string{"", "", matchingPath, ""}, ""},
		{"all rows removed by path", []*plan.Expr{document, literal("one", false), computedText(4), escape, path, computedText(3)}, []bool{true, true, false, false}, []string{"", "", "", ""}, ""},
		{"invalid earlier path wins", []*plan.Expr{document, literal("one", false), computedText(4), escape, literal("bad", false), computedText(3)}, []bool{false, true, false, false}, nil, "invalid json path 'bad'"},
		{"invalid document wins", []*plan.Expr{document, computedText(5), term}, []bool{false, false, false, true}, nil, "invalid JSON document"},
		{"invalid mode wins", []*plan.Expr{document, literal("bad", false), computedText(4)}, []bool{false, true, false, false}, nil, "Incorrect arguments to json_search"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor, err := NewExpressionExecutor(proc, bindTestFunction(t, proc, "json_search", tc.args...))
			require.NoError(t, err)
			t.Cleanup(executor.Free)
			for range 2 {
				result, err := executor.Eval(proc, []*batch.Batch{input}, boolSelection(tc.selection))
				if tc.wantError != "" {
					require.ErrorContains(t, err, tc.wantError)
				} else {
					require.NoError(t, err)
					require.Equal(t, len(tc.want), result.Length())
					for row, path := range tc.want {
						require.Equal(t, path == "", result.IsNull(uint64(row)), "row %d", row)
						if path != "" {
							require.Equal(t, path, types.DecodeJson(result.GetBytesAt(row)).String(), "row %d", row)
						}
					}
				}
				executor.ResetForNextQuery()
			}
		})
	}
}

func TestJSONSearchPrefixUsesExpressionAccount(t *testing.T) {
	proc, allocation, _ := dependentTestAllocation(t)
	input := batch.NewWithSize(5)
	defer input.Clean(proc.Mp())
	input.SetRowCount(1)
	args := make([]*plan.Expr, 0, 5)
	for i, value := range []string{"{}", "one", "invalid JSON", "!", "$" + strings.Repeat(".a", 65536)} {
		input.Vecs[i] = testutil.MakeVarcharVector([]string{value}, nil, proc.Mp())
		args = append(args, &plan.Expr{Typ: types.T_varchar.ToType().PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: int32(i)}}})
	}
	// The prefix must reject the path before the malformed computed term runs.
	args[2] = bindTestFunction(t, proc, "json_unquote", bindTestCast(t, proc, 1, args[2], types.T_json.ToType()))
	args[3] = &plan.Expr{Typ: types.T_varchar.ToType().PlanType(), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
	executor, err := NewExpressionExecutorWithAllocation(proc, bindTestFunction(t, proc, "json_search", args...), allocation)
	require.NoError(t, err)
	defer executor.Free()
	_, err = executor.Eval(proc, []*batch.Batch{input}, nil)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	executor.ResetForNextQuery()
	input.Vecs[0].GetNulls().Add(0)
	ctx, cancel := context.WithCancel(proc.Ctx)
	cancel()
	proc.Ctx = ctx
	_, err = executor.Eval(proc, []*batch.Batch{input}, nil)
	require.ErrorIs(t, err, context.Canceled)
}
