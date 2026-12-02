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
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// A selected-row evaluation of a string function gathers its varchar
// arguments by borrowing their area and scatters a varchar result by taking
// the compact result's area. Each row it selects must equal the full
// evaluation's row, and the others must be NULL. The same executors evaluate
// a series of batches of different sizes and string widths, so the reused
// scratch storage is checked too, and expressions nest so a borrowed argument
// can itself be a scattered result.
func TestEvalSelectionVarlenMatchesFullEvaluation(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	col := func(pos int32) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varchar), Width: 65535},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}},
		}
	}
	exprs := map[string]func() *plan.Expr{
		"length": func() *plan.Expr { return bindTestFunction(t, proc, "length", col(0)) },
		"upper":  func() *plan.Expr { return bindTestFunction(t, proc, "upper", col(0)) },
		"concat": func() *plan.Expr { return bindTestFunction(t, proc, "concat", col(0), col(1)) },
		"nested": func() *plan.Expr {
			return bindTestFunction(t, proc, "concat",
				bindTestFunction(t, proc, "upper", col(1)),
				bindTestFunction(t, proc, "lower", bindTestFunction(t, proc, "concat", col(0), col(0))))
		},
	}
	r := rand.New(rand.NewSource(3))
	for name, build := range exprs {
		selected, err := NewExpressionExecutor(proc, build())
		require.NoError(t, err)
		full, err := NewExpressionExecutor(proc, build())
		require.NoError(t, err)
		for iter := 0; iter < 40; iter++ {
			rows := 1 + r.Intn(3000)
			input := batch.NewWithSize(2)
			for c := range input.Vecs {
				vec := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
				for i := 0; i < rows; i++ {
					value := bytes.Repeat([]byte{byte('a' + (i+c)%26)}, r.Intn(5)*15)
					value = append(value, fmt.Sprintf("-%d", i)...)
					require.NoError(t, vector.AppendBytes(vec, value, r.Intn(6) == 0, proc.Mp()))
				}
				input.Vecs[c] = vec
			}
			input.SetRowCount(rows)
			batches := []*batch.Batch{input}
			bools := make([]bool, rows)
			every := []int{2, 3, 10, 64}[iter%4]
			for i := range bools {
				bools[i] = r.Intn(every) == 0
			}
			sel := boolSelection(bools)
			want, err := full.Eval(proc, batches, nil)
			require.NoError(t, err)
			got, err := selected.Eval(proc, batches, sel)
			require.NoError(t, err)
			msg := fmt.Sprintf("%s iter %d rows %d", name, iter, rows)
			require.Equal(t, rows, got.Length(), msg)
			for i := 0; i < rows; i++ {
				if !bools[i] {
					require.True(t, got.IsNull(uint64(i)), "%s row %d unselected", msg, i)
					continue
				}
				require.Equal(t, want.IsNull(uint64(i)), got.IsNull(uint64(i)), "%s row %d", msg, i)
				if !want.IsNull(uint64(i)) {
					require.Equal(t, want.GetRawBytesAt(i), got.GetRawBytesAt(i), "%s row %d", msg, i)
				}
			}
			sel.Free()
			input.Clean(proc.Mp())
		}
		selected.Free()
		full.Free()
	}
}
