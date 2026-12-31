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

package filter

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// rowsOf renders every column of bat's logical rows, reading through a
// selection when present.
func rowsOf(bat *batch.Batch) [][]string {
	physical := make([]int, bat.RowCount())
	for i := range physical {
		physical[i] = i
	}
	if bat.HasSelection() {
		for i, row := range bat.SelectionRows(nil) {
			physical[i] = int(row)
		}
	}
	out := make([][]string, len(physical))
	for i, row := range physical {
		for _, vec := range bat.Vecs {
			out[i] = append(out[i], vec.RowToString(row))
		}
	}
	return out
}

// runFilter drains the filter and returns every output batch's rows.
func runFilter(t *testing.T, arg *Filter, proc *process.Process, selected bool) ([][][]string, bool) {
	sawSelection := false
	var all [][][]string
	for {
		res, err := vm.Exec(arg, proc)
		require.NoError(t, err)
		if res.Batch == nil {
			break
		}
		if res.Batch.HasSelection() {
			sawSelection = true
			require.True(t, selected, "a compacting filter must not publish a selection")
			require.Equal(t, res.Batch.Selection().Count(), res.Batch.RowCount())
			require.Equal(t, res.Batch.Vecs[0].Length(), res.Batch.PhysicalRowCount())
		}
		all = append(all, rowsOf(res.Batch))
	}
	return all, sawSelection
}

func TestFilterSelectionOutputMatchesCompactedOutput(t *testing.T) {
	for i, tc := range makeTestCases(t) {
		resetChildren(tc.arg, tc.proc)
		require.NoError(t, tc.arg.Prepare(tc.proc))
		tc.arg.SetSelectionOutput(false)
		want, _ := runFilter(t, tc.arg, tc.proc, false)
		tc.arg.Reset(tc.proc, false, nil)

		resetChildren(tc.arg, tc.proc)
		require.NoError(t, tc.arg.Prepare(tc.proc))
		tc.arg.SetSelectionOutput(true)
		// Whether a batch is published selected or compacted depends on its
		// density (TestFilterKeepsOnlyDenseSelection); the rows do not.
		got, _ := runFilter(t, tc.arg, tc.proc, true)
		require.Equal(t, want, got, "case %d", i)
		require.True(t, tc.arg.ctr.selection.view.HoldsSelectionMemory(), "case %d", i)
		tc.arg.Reset(tc.proc, false, nil)
		// Reset returns the view's selection words to the pool.
		require.False(t, tc.arg.ctr.selection.view.HoldsSelectionMemory(), "case %d", i)

		for _, child := range tc.arg.Children {
			child.Reset(tc.proc, false, nil)
			child.Free(tc.proc, false, nil)
		}
		tc.arg.Reset(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	}
}

// A selected input is filtered on its selected rows only, and a compacting
// filter returns exactly those surviving rows as flat data.
func TestFilterSelectedInput(t *testing.T) {
	for _, output := range []bool{false, true} {
		tc := makeTestCases(t)[0] // a > 10
		proc := tc.proc
		source := MakeFilterMockBatchs(proc.Mp())
		physicalRows := source.RowCount()
		var selection bitmap.Bitmap
		selection.Init(bitmapTestMP)
		mustBitmapOK(selection.InitWithSize(int64(physicalRows), bitmapTestMP))
		var selectedRows []int
		for row := 0; row < physicalRows; row += 3 {
			selection.Add(uint64(row))
			selectedRows = append(selectedRows, row)
		}
		var wantRows [][]string
		flat := rowsOf(source)
		values := vector.MustFixedColNoTypeCheck[int32](source.Vecs[0])
		for _, row := range selectedRows {
			if values[row] > 10 {
				wantRows = append(wantRows, flat[row])
			}
		}
		source.SetSelection(&selection)
		removed := 0
		tc.arg.OnRowsRemoved = func(_ *process.Process, n int) { removed += n }
		tc.arg.Children = nil
		tc.arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{source}))
		require.NoError(t, tc.arg.Prepare(proc))
		tc.arg.SetSelectionOutput(output)

		got, sawSelection := runFilter(t, tc.arg, proc, output)
		require.Len(t, got, 1)
		require.Equal(t, wantRows, got[0])
		require.Equal(t, len(selectedRows)-len(wantRows), removed)
		// At most a third of the rows survive: compacted even when the
		// parent accepts a selection.
		require.False(t, sawSelection)
		// The input's vectors and selection are not modified.
		require.Equal(t, physicalRows, source.Vecs[0].Length())

		for _, child := range tc.arg.Children {
			child.Reset(proc, false, nil)
			child.Free(proc, false, nil)
		}
		tc.arg.Reset(proc, false, nil)
		tc.arg.Free(proc, false, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}
}

// vm.Prepare configures the edge: a filter under a filter publishes a
// selection, the root filter compacts.
func TestFilterSelectionEdgeConfiguration(t *testing.T) {
	cases := makeTestCases(t)
	parent, child := cases[0].arg, cases[1].arg
	proc := cases[0].proc
	resetChildren(child, proc)
	parent.Children = nil
	parent.AppendChild(child)
	require.NoError(t, vm.Prepare(parent, proc))
	require.True(t, child.ctr.selection.output)
	require.False(t, parent.ctr.selection.output)
	vm.ConfigureSelectionEdges(parent)
	require.True(t, child.ctr.selection.output)
	require.False(t, parent.ctr.selection.output)
	for {
		res, err := vm.Exec(parent, proc)
		require.NoError(t, err)
		if res.Batch == nil {
			break
		}
		require.False(t, res.Batch.HasSelection())
	}
	for _, c := range child.Children {
		c.Reset(proc, false, nil)
		c.Free(proc, false, nil)
	}
	child.Reset(proc, false, nil)
	child.Free(proc, false, nil)
	parent.Reset(proc, false, nil)
	parent.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

// The view's selection is memory charged to the filter's account: the
// account cannot be set or cleared while the view still holds its words.
func TestFilterAccountGuardsSelectionMemory(t *testing.T) {
	mp := mpool.MustNewZero()
	registry, err := mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	account, err := registry.Open(1 << 20)
	require.NoError(t, err)

	arg := &Filter{}
	_, err = arg.ctr.selection.view.OwnSelection(mp, 64)
	require.NoError(t, err)
	if arg.ActivatesAllocationAccountLifecycle() {
		require.ErrorIs(t, arg.SetAllocationAccount(account), mpool.ErrAllocationAccountInvariant)
	}
	arg.ctr.account = account
	require.ErrorIs(t, arg.ClearAllocationAccount(account), mpool.ErrAllocationAccountLive)

	arg.ctr.selection.view.FreeSelection()
	require.NoError(t, arg.ClearAllocationAccount(account))
	require.Zero(t, mp.CurrNB())
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
}

// boolLit is a constant BOOL filter condition; null makes it NULL.
func boolLit(v, null bool) *plan.Expr {
	return &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: null, Value: &plan.Literal_Bval{Bval: v}}},
	}
}

// A constant condition keeps every row or none, on the compacting path, the
// selection path, and after a partial predicate.
func TestFilterConstantConditions(t *testing.T) {
	for _, tc := range []struct {
		name  string
		konst *plan.Expr
		keep  bool
	}{{"true", boolLit(true, false), true}, {"false", boolLit(false, false), false}, {"null", boolLit(false, true), false}} {
		for _, output := range []bool{false, true} {
			for _, afterPartial := range []bool{false, true} {
				base := makeTestCases(t)[0] // a > 10
				arg, proc := base.arg, base.proc
				exprs := []*plan.Expr{tc.konst}
				if afterPartial {
					exprs = []*plan.Expr{arg.FilterExprs[0], tc.konst}
				}
				arg.FilterExprs = exprs
				resetChildren(arg, proc)
				require.NoError(t, arg.Prepare(proc))
				arg.SetSelectionOutput(output)
				got, _ := runFilter(t, arg, proc, output)
				rows := 0
				for _, b := range got {
					rows += len(b)
				}
				switch {
				case !tc.keep:
					require.Zero(t, rows, "%s output=%v after=%v", tc.name, output, afterPartial)
				case afterPartial:
					require.Positive(t, rows)
				default:
					mock := MakeFilterMockBatchs(proc.Mp())
					require.Equal(t, 2*mock.RowCount(), rows) // two input batches
					mock.Clean(proc.Mp())
				}
				for _, child := range arg.Children {
					child.Reset(proc, false, nil)
					child.Free(proc, false, nil)
				}
				arg.Reset(proc, false, nil)
				arg.Free(proc, false, nil)
				proc.Free()
			}
		}
	}
}

// A filter whose parent accepts a selection publishes one only when it is
// dense (batch.KeepSelection); a sparse result is compacted. Both give the
// same rows.
func TestFilterKeepsOnlyDenseSelection(t *testing.T) {
	for _, tc := range []struct {
		rows      int
		selection bool
	}{
		{rows: 200, selection: true}, // a > 10 keeps 190 of 200
		{rows: 20, selection: false}, // a > 10 keeps 10 of 20
	} {
		c := makeTestCases(t)[0] // a > 10
		proc := c.proc
		values := make([]int32, tc.rows)
		for i := range values {
			values[i] = int32(i + 1)
		}
		source := batch.NewWithSize(1)
		source.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixedList(source.Vecs[0], values, nil, proc.Mp()))
		source.SetRowCount(tc.rows)
		c.arg.Children = nil
		c.arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{source}))
		require.NoError(t, c.arg.Prepare(proc))
		c.arg.SetSelectionOutput(true)
		got, sawSelection := runFilter(t, c.arg, proc, true)
		require.Equal(t, tc.selection, sawSelection, "rows=%d", tc.rows)
		require.Len(t, got, 1)
		require.Len(t, got[0], tc.rows-10)
		require.Equal(t, []string{"11"}, got[0][0])
		for _, child := range c.arg.Children {
			child.Reset(proc, false, nil)
			child.Free(proc, false, nil)
		}
		c.arg.Reset(proc, false, nil)
		c.arg.Free(proc, false, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}
}
