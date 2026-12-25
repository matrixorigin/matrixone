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

package table_scan

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// betweenTestExpr is column 0 BETWEEN low AND high; a nil bound is NULL.
func betweenTestExpr(t *testing.T, low, high *int32) *pbplan.Expr {
	t.Helper()
	intType := types.T_int32.ToType()
	expr := lateTestCompare(t, ">=", 0, 0)
	fn, err := function.GetFunctionByName(t.Context(), "between", []types.Type{intType, intType, intType})
	require.NoError(t, err)
	call := expr.GetF()
	call.Func = &pbplan.ObjectRef{ObjName: "between", Obj: fn.GetEncodedOverloadID()}
	call.Args = call.Args[:1]
	for _, bound := range []*int32{low, high} {
		lit := &pbplan.Literal{Isnull: bound == nil}
		if bound != nil {
			lit.Value = &pbplan.Literal_I32Val{I32Val: *bound}
		}
		call.Args = append(call.Args, &pbplan.Expr{Typ: plan.MakePlan2Type(&intType), Expr: &pbplan.Expr_Lit{Lit: lit}})
	}
	return expr
}

// A scan with one BETWEEN and a string column selects the rows with the exact
// program, but the reader reads and copies them as for any other filter: it
// gets no exact program. One scan reads blocks of every form and size, and
// each keeps the rows, in the form, that the filter expression keeps.
func TestOneBetweenBesideStringsSelectsLikeItsExpression(t *testing.T) {
	intType, strType := types.T_int32.ToType(), types.New(types.T_varchar, 20, 0)
	at := func(v int32) *int32 { return &v }
	for _, tc := range []struct {
		name      string
		low, high *int32
		exact     bool
	}{
		{"some rows", at(10), at(40), true},
		{"one value", at(7), at(7), true},
		{"every row", at(-1), at(1000), true},
		{"no row", at(500), at(600), true},
		{"swapped bounds", at(40), at(10), true},
		{"widest range", at(-1 << 31), at(1<<31 - 1), true},
		{"NULL as lower bound", nil, at(40), false},
		{"NULL as upper bound", at(10), nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProc(t)
			mp := proc.Mp()
			scan := &TableScan{
				Attrs:            []string{"a", "s"},
				Types:            []pbplan.Type{plan.MakePlan2Type(&intType), plan.MakePlan2Type(&strType)},
				FilterExprs:      []*pbplan.Expr{betweenTestExpr(t, tc.low, tc.high)},
				OutputAllocation: mp,
			}
			require.NoError(t, scan.Prepare(proc))
			require.Equal(t, tc.exact, scan.ctr.between != nil)
			require.NotNil(t, scan.ctr.readerFilter)
			require.NotNil(t, scan.ctr.readerFilter.Select)
			require.Nil(t, scan.ctr.readerFilter.Exact, "the reader reads the block as for any other filter")

			check := func(form string, keys *vector.Vector) {
				rows := keys.Length()
				bat := batch.NewWithSize(2)
				bat.Vecs[0], bat.Vecs[1] = keys, vector.NewConstNull(strType, rows, mp)
				bat.SetRowCount(rows)
				got, err := scan.selectReaderFilter(proc, bat, []int{0, 1})
				require.NoError(t, err)
				want, err := scan.selectPredicateMask(proc, bat, []int{0, 1})
				require.NoError(t, err)
				at := fmt.Sprintf("%s, %d rows", form, rows)
				require.Equal(t, rows, bat.RowCount(), at)
				require.Equal(t, want.All, got.All, at)
				require.Equal(t, want.Count(rows), got.Count(rows), at)
				require.Nil(t, got.Sels, at)
				if want.All {
					require.Nil(t, got.Mask, at)
				} else {
					require.Equal(t, int64(rows), got.Mask.Len(), at)
					require.Equal(t, want.RowList(nil), got.RowList(nil), at)
				}
				if tc.exact && !got.All {
					require.NotSame(t, want.Mask, got.Mask, at)
					scan.ctr.readerFilter.PublishSelection = true
					got, err = scan.selectReaderFilter(proc, bat, []int{0, 1})
					scan.ctr.readerFilter.PublishSelection = false
					require.NoError(t, err)
					require.Same(t, want.Mask, got.Mask, "a reader that publishes keeps the expression")
				}
				bat.Clean(mp)
			}
			for _, rows := range []int{8192, 1, 63, 64, 65, 5000, 8191} {
				for _, nulls := range []int{0, 1, 3} { // every nulls-th value is NULL
					flat := vector.NewVec(intType, mp)
					for i := range rows {
						require.NoError(t, vector.AppendFixed(flat, int32(i*37%101), nulls > 0 && i%nulls == 0, mp))
					}
					coded := vector.NewVec(intType, mp)
					ok, err := vector.EncodeDict(coded, flat, mp)
					require.NoError(t, err)
					if ok {
						check(fmt.Sprintf("dictionary, NULLs %d", nulls), coded)
					} else {
						coded.Free(mp)
						require.False(t, rows == 8192 && nulls != 1, "a block of 101 values has a dictionary")
					}
					check(fmt.Sprintf("flat, NULLs %d", nulls), flat)
				}
				for _, value := range []int32{7, 90} {
					constant, err := vector.NewConstFixed(intType, value, rows, mp)
					require.NoError(t, err)
					check(fmt.Sprintf("constant %d", value), constant)
				}
				check("constant NULL", vector.NewConstNull(intType, rows, mp))
			}
			scan.Free(proc, false, nil)
			require.Nil(t, scan.ctr.between)
			proc.Free()
			require.Zero(t, proc.GetMPool().CurrNB())
		})
	}
}
