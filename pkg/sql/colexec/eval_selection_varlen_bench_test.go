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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// varlenSelectionPattern selects about num/den of rows rows in a fixed
// pseudo-random pattern; den == 0 selects every row (nil).
func varlenSelectionPattern(rows, num, den int) []bool {
	if den == 0 {
		return nil
	}
	bools := make([]bool, rows)
	x := uint32(12345)
	for i := range bools {
		x = x*1103515245 + 12345
		bools[i] = int((x>>16)%uint32(den)) < num
	}
	return bools
}

// BenchmarkEvalSelectionVarlen evaluates string functions over one 8192-row
// varchar batch under a selection. Values of 16 bytes are inline; 64- and
// 256-byte values live in the vector's area, which a selected-row evaluation
// gathers from and scatters to. length() has a varchar argument and a fixed
// result; upper() and concat() also have a varchar result.
func BenchmarkEvalSelectionVarlen(b *testing.B) {
	const rows = 8192
	proc := testutil.NewProcess(b)
	defer proc.Free()

	col := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_varchar), Width: 65535},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}},
	}
	exprs := []struct {
		name string
		expr func() *plan.Expr
	}{
		{"length", func() *plan.Expr { return bindTestFunction(b, proc, "length", col) }},
		{"upper", func() *plan.Expr { return bindTestFunction(b, proc, "upper", col) }},
		{"concat", func() *plan.Expr { return bindTestFunction(b, proc, "concat", col, col) }},
	}
	masks := []struct {
		name     string
		num, den int
	}{{"all", 0, 0}, {"ninety", 9, 10}, {"half", 1, 2}, {"tenth", 1, 10}}
	for _, width := range []int{16, 64, 256} {
		input := batch.NewWithSize(1)
		vec := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
		for i := 0; i < rows; i++ {
			value := append(bytes.Repeat([]byte{byte('a' + i%26)}, width-8), fmt.Sprintf("%08d", i)...)
			require.NoError(b, vector.AppendBytes(vec, value, i%7 == 0, proc.Mp()))
		}
		input.Vecs[0] = vec
		input.SetRowCount(rows)
		batches := []*batch.Batch{input}
		for _, e := range exprs {
			for _, m := range masks {
				b.Run(fmt.Sprintf("%s/w%d/%s", e.name, width, m.name), func(b *testing.B) {
					sel := boolSelection(varlenSelectionPattern(rows, m.num, m.den))
					b.Cleanup(sel.Free)
					executor, err := NewExpressionExecutor(proc, e.expr())
					require.NoError(b, err)
					defer executor.Free()
					result, err := executor.Eval(proc, batches, sel)
					require.NoError(b, err)
					require.Equal(b, rows, result.Length())
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						if _, err = executor.Eval(proc, batches, sel); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
		input.Clean(proc.Mp())
	}
}
