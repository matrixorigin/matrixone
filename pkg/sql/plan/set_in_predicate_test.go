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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestSetMixedInComparisonDomains(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	raw := &Expr{
		Typ:  planpb.Type{Id: int32(types.T_uint64), Enumvalues: ",x,y"},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}},
	}
	display, err := makeEnumOrSetDisplayValue(proc.Ctx, raw)
	require.NoError(t, err)

	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = vector.NewVec(types.T_uint64.ToType(), proc.Mp())
	// Bitmaps 0 and 1 both display as the empty label. Bitmap 2 supplies
	// a text-only match, and bitmap 4 matches neither candidate.
	bitmaps := []uint64{0, 1, 2, 4, 0}
	for i, bitmap := range bitmaps {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], bitmap, i == len(bitmaps)-1, proc.Mp()))
	}
	input.SetRowCount(len(bitmaps))

	for _, tc := range []struct {
		op   string
		want []bool
	}{
		{"in", []bool{false, true, true, false}},
		{"not_in", []bool{true, false, false, true}},
	} {
		t.Run(tc.op, func(t *testing.T) {
			list := &Expr{Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*Expr{
				makePlan2Int64ConstExprWithType(1),
				makePlan2StringConstExprWithType("x"),
			}}}}
			expr := mustBindFunction(t, proc.Ctx, tc.op, []*Expr{DeepCopyExpr(display), list})
			result, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{input})
			require.NoError(t, err)
			defer free()

			require.Equal(t, len(bitmaps), result.Length())
			for i, want := range tc.want {
				require.False(t, result.IsNull(uint64(i)), "bitmap %d", bitmaps[i])
				require.Equal(t, want, vector.GetFixedAtWithTypeCheck[bool](result, i), "bitmap %d", bitmaps[i])
			}
			require.True(t, result.IsNull(uint64(len(bitmaps)-1)))
		})
	}
}

func TestSetMixedNotInScanFilter(t *testing.T) {
	ctx := enumNumericMockContext(t, planpb.Type{Id: int32(types.T_int32)},
		planpb.Type{Id: int32(types.T_uint64), Enumvalues: "a,b,c"})
	q := buildPlanForEnumNumericQuery(t, ctx,
		"select val from single_idx_t where val in (1,2,3) and val not in (1,'a,b')")
	var filter *Expr
	for _, node := range q.Nodes {
		if node.NodeType == planpb.Node_TABLE_SCAN {
			filter = colexec.RewriteFilterExprList(node.FilterList)
			break
		}
	}
	require.NotNil(t, filter)

	proc := ctx.GetProcess()
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = vector.NewVec(types.T_uint64.ToType(), proc.Mp())
	for _, bitmap := range []uint64{1, 2, 3} {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], bitmap, false, proc.Mp()))
	}
	input.SetRowCount(3)
	result, free, err := colexec.GetReadonlyResultFromExpression(proc, filter, []*batch.Batch{input})
	require.NoError(t, err)
	defer free()

	// The bitmap excludes 1 and the label excludes 3. Only 2 survives.
	for i, want := range []bool{false, true, false} {
		require.False(t, result.IsNull(uint64(i)))
		require.Equal(t, want, vector.GetFixedAtWithTypeCheck[bool](result, i), "bitmap %d", i+1)
	}
}
