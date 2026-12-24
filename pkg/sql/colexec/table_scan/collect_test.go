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
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/filter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// sizedReader returns batches of the given sizes with rows (n, "row n"), n
// counting up; every seventh string is NULL. It must not be read after its end.
type sizedReader struct {
	onRead func(left int)
	lateMaterializationTestReader
	sizes []int
	row   int64
	width int // extra bytes in each string
	ended bool

	lastWidth int // width of the last batch, if not 0
}

func (r *sizedReader) Read(_ context.Context, _ []string, _ *pbplan.Expr, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	if len(r.sizes) == 0 {
		if r.ended {
			return false, errors.New("read after the end")
		}
		r.ended = true
		return true, nil
	}
	size := r.sizes[0]
	r.sizes = r.sizes[1:]
	if r.onRead != nil {
		r.onRead(len(r.sizes))
	}
	if len(r.sizes) == 0 && r.lastWidth > 0 {
		r.width = r.lastWidth
	}
	for range size {
		if err := vector.AppendFixed(out.Vecs[0], r.row, false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendBytes(out.Vecs[1], []byte(rowText(r.row, r.width)), r.row%7 == 0, mp); err != nil {
			return false, err
		}
		r.row++
	}
	out.SetRowCount(size)
	return false, nil
}

func rowText(row int64, width int) string { return fmt.Sprintf("row %0*d", 20+width, row) }

func newCollectScan(proc *process.Process, sizes []int, width int) *TableScan {
	scan := NewArgument()
	number, text := types.T_int64.ToType(), types.T_varchar.ToType()
	scan.Attrs = []string{"n", "s"}
	scan.Types = []pbplan.Type{plan.MakePlan2Type(&number), plan.MakePlan2Type(&text)}
	scan.Types[1].Width = 100
	scan.Reader = &sizedReader{sizes: slices.Clone(sizes), width: width}
	return scan
}

// bindAccount gives the scan a memory account with this limit. The returned
// function checks that nothing is left on it.
func bindAccount(t *testing.T, proc *process.Process, scan *TableScan, limit uint64) (closeAccount func()) {
	t.Helper()
	registry, err := mpool.NewAllocationAccountRegistry(1, 4096)
	require.NoError(t, err)
	account, err := registry.Open(limit)
	require.NoError(t, err)
	mp, err := proc.Mp().WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	scan.OutputAllocation = mp
	require.NoError(t, scan.SetAllocationAccount(account))
	return func() {
		t.Helper()
		require.Zero(t, account.Snapshot().Used)
		_, _, err := registry.CompleteTerminal(account)
		require.NoError(t, err)
	}
}

// readCollected runs the scan to its end, checks every row and returns the
// sizes of its batches.
func readCollected(t *testing.T, proc *process.Process, scan *TableScan, width int) (sizes []int) {
	t.Helper()
	next := int64(0)
	for {
		result, err := vm.Exec(scan, proc)
		require.NoError(t, err)
		if result.Batch == nil {
			return sizes
		}
		bat := result.Batch
		numbers := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
		require.Len(t, numbers, bat.RowCount())
		require.Equal(t, bat.RowCount(), bat.Vecs[1].Length())
		for i, n := range numbers {
			require.Equal(t, next, n)
			require.Equal(t, n%7 == 0, bat.Vecs[1].IsNull(uint64(i)))
			if n%7 != 0 {
				require.Equal(t, rowText(n, width), bat.Vecs[1].GetStringAt(i))
			}
			next++
		}
		sizes = append(sizes, bat.RowCount())
	}
}

func repeat(size, n int) []int { return slices.Repeat([]int{size}, n) }

func TestScanCollectsSmallBatches(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sizes     []int
		width     int
		forbidden bool
		want      []int
	}{
		{name: "one batch at the end", sizes: repeat(5, 10), want: []int{50}},
		{name: "not allowed", sizes: repeat(5, 3), forbidden: true, want: repeat(5, 3)},
		{name: "large batches pass", sizes: []int{100, 65, 8192}, want: []int{100, 65, 8192}},
		{name: "collected rows go first", sizes: []int{3, 4, 100, 5, 6}, want: []int{7, 100, 11}},
		{name: "large batch at the end", sizes: []int{3, 100}, want: []int{3, 100}},
		{name: "full at 8192 rows", sizes: repeat(64, 130), want: []int{8192, 128}},
		{name: "never above 8192 rows", sizes: repeat(60, 140), want: []int{8160, 240}},
		{name: "full by size", sizes: repeat(64, 6), width: 64 << 10, want: []int{192, 192}},
		{name: "empty batches", sizes: []int{0, 2, 0, 3, 0}, want: []int{5}},
		{name: "nothing", sizes: nil, want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			scan := newCollectScan(proc, tc.sizes, tc.width)
			closeAccount := bindAccount(t, proc, scan, 8<<30)
			require.NoError(t, scan.Prepare(proc))
			// Twice: the second execution starts afresh.
			for range 2 {
				scan.SetMayHoldRows(!tc.forbidden)
				require.Equal(t, tc.want, readCollected(t, proc, scan, tc.width))
				scan.Reset(proc, false, nil)
				scan.Reader = &sizedReader{sizes: slices.Clone(tc.sizes), width: tc.width}
				require.NoError(t, scan.Prepare(proc))
			}
			scan.Free(proc, false, nil)
			scan.Release()
			closeAccount()
			proc.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestScanCollectsRandomBatches(t *testing.T) {
	rnd := rand.New(rand.NewPCG(7, 8))
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	defer proc.Free()
	for range 100 {
		sizes, rows := make([]int, 1+rnd.IntN(300)), 0
		for i := range sizes {
			sizes[i] = rnd.IntN(66)
			if rnd.IntN(40) == 0 {
				sizes[i] = rnd.IntN(8193)
			}
			rows += sizes[i]
		}
		scan := newCollectScan(proc, sizes, 0)
		closeAccount := bindAccount(t, proc, scan, 4<<30)
		require.NoError(t, scan.Prepare(proc))
		scan.SetMayHoldRows(true)
		got := 0
		for _, size := range readCollected(t, proc, scan, 0) {
			require.LessOrEqual(t, size, collectRows)
			got += size
		}
		require.Equal(t, rows, got)
		// Stopping after the first batch must not keep the collected rows.
		scan.Reset(proc, false, nil)
		scan.Reader = &sizedReader{sizes: sizes}
		require.NoError(t, scan.Prepare(proc))
		scan.SetMayHoldRows(true)
		_, err := vm.Exec(scan, proc)
		require.NoError(t, err)
		scan.Reset(proc, true, nil)
		scan.Free(proc, true, nil)
		scan.Release()
		closeAccount()
	}
	require.Zero(t, mp.CurrNB())
}

// Nothing counts the memory of a scan without an account, and text has no
// declared width: such scans hold nothing.
func TestScanHoldsOnlyCountedNarrowRows(t *testing.T) {
	for _, tc := range []struct {
		name          string
		oid           types.T
		width         int32
		account, held bool
	}{
		{"account and narrow", types.T_varchar, 100, true, true},
		{"no account", types.T_varchar, 100, false, false},
		{"text", types.T_text, 0, true, false},
		{"wide", types.T_varchar, 1000, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			scan := newCollectScan(proc, repeat(2, 5), 0)
			scan.Types[1].Id, scan.Types[1].Width = int32(tc.oid), tc.width
			closeAccount := func() {}
			if tc.account {
				closeAccount = bindAccount(t, proc, scan, 4<<30)
			}
			require.NoError(t, scan.Prepare(proc))
			scan.SetMayHoldRows(true)
			want := repeat(2, 5)
			if tc.held {
				want = []int{10}
			}
			require.Equal(t, want, readCollected(t, proc, scan, 0))
			scan.Reset(proc, false, nil)
			scan.Free(proc, false, nil)
			scan.Release()
			closeAccount()
		})
	}
}

// A parent may only let the scan hold rows back if it reads all of them before it
// returns one, and if the result is the same whatever the batches are.
func TestScanMayHoldRowsBelow(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	column := func(oid types.T) *pbplan.Expr {
		typ := oid.ToType()
		return &pbplan.Expr{Typ: plan.MakePlan2Type(&typ), Expr: &pbplan.Expr_Col{Col: &pbplan.ColRef{}}}
	}
	call := func(name string, args ...*pbplan.Expr) *pbplan.Expr {
		expr, err := plan.BindFuncExprImplByPlanExpr(proc.Ctx, name, args)
		require.NoError(t, err)
		return expr
	}
	number := column(types.T_int64)
	small := column(types.T_int32)
	positive := call("between", small, plan.MakePlan2Int32ConstExprWithType(1), plan.MakePlan2Int32ConstExprWithType(9))
	text := column(types.T_varchar)
	firstRow, large := call("prefix_eq", text, text), call(">", call("length", call("space", number)), number)

	t.Run("group", func(t *testing.T) {
		agg := func(id int64, distinct bool, args ...*pbplan.Expr) aggexec.AggFuncExecExpression {
			return aggexec.MakeAggFunctionExpression(id, distinct, args, nil)
		}
		count := agg(aggexec.AggIdOfCountColumn, false, number)
		for _, tc := range []struct {
			name string
			set  func(*group.Group)
			want bool
		}{
			{"count", func(g *group.Group) { g.Aggs = append(g.Aggs, count) }, true},
			{"sum of decimals", func(g *group.Group) {
				g.Aggs = append(g.Aggs, count, agg(aggexec.AggIdOfSum, false, column(types.T_decimal128)))
			}, true},
			// [1e308], [1e308, -1e308] is 1e308, but infinite as one batch.
			{"sum of floats", func(g *group.Group) {
				g.Aggs = append(g.Aggs, count, agg(aggexec.AggIdOfSum, false, column(types.T_float64)))
			}, false},
			{"sum of integers", func(g *group.Group) { g.Aggs = append(g.Aggs, agg(aggexec.AggIdOfSum, false, number)) }, false},
			{"too many calls together", func(g *group.Group) {
				for range 65 {
					g.Aggs = append(g.Aggs, agg(aggexec.AggIdOfCountColumn, false, positive))
				}
			}, false},
			{"distinct", func(g *group.Group) { g.Aggs = append(g.Aggs, agg(aggexec.AggIdOfCountColumn, true, number)) }, false},
			{"max", func(g *group.Group) { g.Aggs = append(g.Aggs, agg(aggexec.AggIdOfMax, false, number)) }, false},
			{"rand", func(g *group.Group) {
				g.Aggs = append(g.Aggs, agg(aggexec.AggIdOfCountColumn, false, call("rand")))
			}, false},
			// The prefix comes from the first row of each batch.
			{"first row", func(g *group.Group) {
				g.Aggs = append(g.Aggs, agg(aggexec.AggIdOfCountColumn, false, firstRow))
			}, false},
			{"large strings", func(g *group.Group) {
				g.Aggs = append(g.Aggs, agg(aggexec.AggIdOfCountColumn, false, large))
			}, false},
			{"group by", func(g *group.Group) { g.Aggs, g.GroupBy = append(g.Aggs, count), []*pbplan.Expr{number} }, false},
			{"no aggregate", func(*group.Group) {}, false},
		} {
			g := group.NewArgument()
			tc.set(g)
			require.Equal(t, tc.want, g.ReadsWholeInput(0), tc.name)
			g.Release()
		}
	})

	passes := func(op vm.Operator, set func(bool)) bool {
		scan := newCollectScan(proc, nil, 0)
		defer scan.Release()
		op.GetOperatorBase().AppendChild(scan)
		set(true)
		allowed := scan.ctr.collect.allowed
		set(false)
		require.False(t, scan.ctr.collect.allowed)
		return allowed
	}
	t.Run("filter", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			exprs []*pbplan.Expr
			want  bool
		}{
			{"one", []*pbplan.Expr{positive}, true},
			{"two", []*pbplan.Expr{positive, positive}, true},
			// Each may fail on a row of its own: that is no error in two batches.
			{"two that can fail", []*pbplan.Expr{call(">", call("*", number, number), number), call(">", call("+", number, number), number)}, false},
			{"first row", []*pbplan.Expr{firstRow}, false},
			{"large strings", []*pbplan.Expr{large}, false},
			{"rand", []*pbplan.Expr{call(">", call("rand"), plan.MakePlan2Float64ConstExprWithType(0.5))}, false},
		} {
			restrict := filter.NewArgument()
			restrict.FilterExprs = tc.exprs
			require.NoError(t, restrict.Prepare(proc))
			require.Equal(t, tc.want, passes(restrict, restrict.SetMayHoldRows), tc.name)
			restrict.Free(proc, false, nil)
			restrict.Release()
		}
	})
	t.Run("projection", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			expr *pbplan.Expr
			sets int
			want bool
		}{
			{"column", number, 0, true},
			{"grouping sets", number, 1, false},
			{"first row", firstRow, 0, false},
			{"large strings", large, 0, false},
		} {
			project := projection.NewArgument()
			project.ProjectList, project.GroupingSetCount = []*pbplan.Expr{number, tc.expr}, tc.sets
			require.Equal(t, tc.want, passes(project, project.SetMayHoldRows), tc.name)
			project.Release()
		}
	})
	t.Run("scan", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			set  func(scan *TableScan, exprs []*pbplan.Expr)
		}{
			{"filter", func(scan *TableScan, exprs []*pbplan.Expr) { scan.FilterExprs = exprs }},
			{"runtime filter", func(scan *TableScan, exprs []*pbplan.Expr) { scan.RuntimeFilterExprs = exprs }},
			{"projection", func(scan *TableScan, exprs []*pbplan.Expr) { scan.ProjectList = exprs }},
		} {
			for _, expr := range []*pbplan.Expr{positive, firstRow, large} {
				scan := newCollectScan(proc, nil, 0)
				tc.set(scan, []*pbplan.Expr{expr})
				scan.SetMayHoldRows(true)
				require.Equal(t, expr == positive, scan.ctr.collect.allowed, "%s: %s", tc.name, expr)
				scan.Release()
			}
		}
	})
	t.Run("join", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			set  func(*hashjoin.HashJoin)
			want bool
		}{
			{"inner", func(*hashjoin.HashJoin) {}, true},
			{"right semi", func(j *hashjoin.HashJoin) { j.JoinType, j.IsRightJoin = pbplan.Node_SEMI, true }, false},
			{"left", func(j *hashjoin.HashJoin) { j.JoinType = pbplan.Node_LEFT }, false},
			{"other condition", func(j *hashjoin.HashJoin) { j.NonEqCond = positive }, false},
			{"text key", func(j *hashjoin.HashJoin) { j.EqConds[0] = []*pbplan.Expr{text} }, false},
			{"computed key", func(j *hashjoin.HashJoin) { j.EqConds[0] = []*pbplan.Expr{positive} }, false},
			{"wide build side", func(j *hashjoin.HashJoin) { j.RightTypes = []types.Type{types.T_text.ToType()} }, false},
		} {
			join := hashjoin.NewArgument()
			join.JoinType, join.EqConds = pbplan.Node_INNER, [][]*pbplan.Expr{{number}, {number}}
			tc.set(join)
			require.Equal(t, tc.want, passes(join, join.SetMayHoldRows), tc.name)
			join.Release()
		}
		// Each join adds its columns, so the batches of the upper ones get larger.
		scan := newCollectScan(proc, nil, 0)
		lower, restrict, upper := hashjoin.NewArgument(), filter.NewArgument(), hashjoin.NewArgument()
		for _, join := range []*hashjoin.HashJoin{lower, upper} {
			join.JoinType, join.EqConds = pbplan.Node_INNER, [][]*pbplan.Expr{{number}, {number}}
		}
		lower.AppendChild(scan)
		restrict.AppendChild(lower)
		upper.AppendChild(restrict)
		scan.SetMayHoldRows(true)
		upper.SetMayHoldRows(true)
		require.False(t, scan.ctr.collect.allowed)
		restrict.SetMayHoldRows(true)
		require.True(t, scan.ctr.collect.allowed)
		for _, op := range []vm.Operator{upper, restrict, lower, scan} {
			op.Release()
		}
	})
	t.Run("limit", func(t *testing.T) {
		scan := newCollectScan(proc, nil, 0)
		defer scan.Release()
		first := limit.NewArgument().WithLimit(plan.MakePlan2Uint64ConstExprWithType(1))
		defer first.Release()
		first.AppendChild(scan)
		scan.SetMayHoldRows(true)
		require.True(t, scan.ctr.collect.allowed)
		require.NoError(t, vm.Prepare(first, proc))
		require.False(t, scan.ctr.collect.allowed)
		first.Free(proc, false, nil)
		scan.Free(proc, false, nil)
	})
}

// The share counts what a growing buffer really takes, and its copy.
func TestScanHoldsNoMoreThanItsShare(t *testing.T) {
	for _, columns := range []int{1, 32, 125, 250} {
		proc := testutil.NewProcess(t)
		scan := newCollectScan(proc, nil, 0)
		const limit = 270 << 20
		closeAccount := bindAccount(t, proc, scan, limit)
		mp := scan.OutputAllocation
		c := &collectState{threads: 1, allowed: true}
		buf := batch.NewWithSize(columns)
		for i := range buf.Vecs {
			buf.Vecs[i] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			require.NoError(t, vector.AppendFixedList(buf.Vecs[i], []int64{1, 2, 3, 4, 5, 6, 7, 8}, nil, proc.Mp()))
		}
		buf.SetRowCount(8)
		added := 0
		for c.fits(buf, added*8) && added < 1024 {
			most, ok := c.sizeWith(buf)
			require.True(t, ok)
			if most > limit/collectShare {
				break
			}
			ok, err := c.add(buf, mp)
			require.NoError(t, err)
			require.True(t, ok)
			require.LessOrEqual(t, mp.ViewAccount().Snapshot().Used, most)
			require.LessOrEqual(t, mp.ViewAccount().Snapshot().Peak, uint64(limit/collectShare))
			added++
		}
		require.Positive(t, added)
		c.free()
		buf.Clean(proc.Mp())
		scan.Release()
		closeAccount()
		proc.Free()
	}
}

// A filter leaves the strings of the dropped rows in the batch, but only those of its
// rows are copied. What sizeWith says must hold for both, as a buffer that has to
// become larger can end up smaller: it grows in other steps from twice its size on.
func TestScanSizeCountsOnlyStringsOfItsRows(t *testing.T) {
	const limit = 265 << 20
	type part struct {
		batches, rows, dropped, width int
		nulls                         bool
		columns                       int // instead of the three of strings: numbers
	}
	// Strings of width, width/2 and 8 bytes; short ones are stored in the row itself.
	run := func(t *testing.T, parts []part) (sizes []uint64) {
		proc := testutil.NewProcess(t)
		scan := newCollectScan(proc, nil, 0)
		closeAccount := bindAccount(t, proc, scan, limit)
		mp := scan.OutputAllocation
		c := &collectState{threads: 1, allowed: true}
		var most uint64
		for _, p := range parts {
			buf := batch.NewWithSize(3)
			if p.columns > 0 {
				buf = batch.NewWithSize(p.columns)
				for i := range buf.Vecs {
					buf.Vecs[i] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
					for row := range p.rows + p.dropped {
						require.NoError(t, vector.AppendFixed(buf.Vecs[i], int32(row), p.nulls && row == 0, proc.Mp()))
					}
				}
			}
			for i, width := range []int{p.width, p.width / 2, 8} {
				if p.columns > 0 {
					break
				}
				buf.Vecs[i] = vector.NewVec(types.New(types.T_varchar, 1024, 0), proc.Mp())
				for row := range p.rows + p.dropped {
					require.NoError(t, vector.AppendBytes(buf.Vecs[i], make([]byte, width), p.nulls && row%9 == 8, proc.Mp()))
				}
			}
			buf.SetRowCount(p.rows + p.dropped)
			if p.dropped > 0 {
				sels := make([]int64, p.rows)
				for i := range sels {
					sels[i] = int64(i)
				}
				for _, vec := range buf.Vecs {
					require.NoError(t, vec.ShrinkByRows(sels, proc.Mp()))
				}
				buf.SetRowCount(p.rows)
			}
			for range p.batches {
				held := 0
				if c.pending != nil {
					held = c.pending.RowCount()
				}
				if held+p.rows > collectRows {
					break
				}
				require.True(t, c.fits(buf, held))
				size, ok := c.sizeWith(buf)
				require.True(t, ok)
				ok, err := c.add(buf, mp)
				require.NoError(t, err)
				require.True(t, ok)
				most = max(most, size)
				sizes = append(sizes, size)
				require.LessOrEqual(t, mp.ViewAccount().Snapshot().Peak, most)
			}
			buf.Clean(proc.Mp())
		}
		c.free()
		scan.Release()
		closeAccount()
		proc.Free()
		return sizes
	}

	check := func(parts []part) {
		filtered := run(t, parts)
		compact := slices.Clone(parts)
		for i := range compact {
			compact[i].dropped = 0
		}
		require.Equal(t, run(t, compact), filtered)
	}

	// With the string of the dropped row the estimate was below the share of this
	// limit, and the memory taken was above it.
	check([]part{
		{batches: 116, rows: 64, width: 8},
		{batches: 1, rows: 64, width: 1024},
		{batches: 1, rows: 64, dropped: 1, width: 1024},
	})

	// The first NULL comes late, and the null bitmaps grow with the last batch: the
	// old and the new one of a column exist together.
	run(t, []part{
		{batches: 126, rows: 64, columns: 30}, {batches: 2, rows: 64, columns: 30, nulls: true},
	})

	rng := rand.New(rand.NewPCG(1, 2))
	for range 50 {
		parts := make([]part, 1+rng.IntN(12))
		for i := range parts {
			parts[i] = part{
				batches: 1 + rng.IntN(20), rows: 1 + rng.IntN(collectSmallRows),
				dropped: rng.IntN(200), width: rng.IntN(1024), nulls: rng.IntN(2) == 0,
			}
		}
		check(parts)
	}
}

// scanWithLimit runs a scan whose last batch has strings of lastWidth bytes on
// an account with this limit.
func scanWithLimit(t *testing.T, sizes []int, width, lastWidth int, limit uint64, collect bool) (rows int, collected int64, err error) {
	t.Helper()
	pool := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", pool)
	registry, err := mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	account, err := registry.Open(limit)
	require.NoError(t, err)
	mp, err := pool.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	scan := newCollectScan(proc, sizes, width)
	scan.Reader.(*sizedReader).lastWidth = lastWidth
	scan.Types[1].Width = int32(20 + max(width, lastWidth))
	scan.OutputAllocation = mp
	require.NoError(t, scan.SetAllocationAccount(account))
	require.NoError(t, scan.Prepare(proc))
	scan.SetMayHoldRows(collect)
	require.Equal(t, uint64(1), scan.ctr.collect.threads)
	for {
		var result vm.CallResult
		if result, err = vm.Exec(scan, proc); err != nil || result.Batch == nil {
			break
		}
		rows += result.Batch.RowCount()
	}
	collected = scan.ctr.collect.collected
	scan.Reset(proc, err != nil, err)
	scan.Free(proc, err != nil, err)
	scan.Release()
	require.Zero(t, account.Snapshot().Used)
	_, _, closeErr := registry.CompleteTerminal(account)
	require.NoError(t, closeErr)
	proc.Free()
	return rows, collected, err
}

// Collecting must not make a scan fail that would have had enough memory without
// it: the smallest limit that is enough is the same. The operators above need larger
// buffers for larger batches, which this does not cover.
func TestScanCollectsWithinTheMemoryLimit(t *testing.T) {
	for _, c := range []struct {
		name             string
		sizes            []int
		width, lastWidth int
		holds            bool // rows are held under a large limit
	}{
		{"small limit", append(repeat(40, 100), 2000), 200, 200, true},
		{"last read takes most of a large limit", append(repeat(8, 100), 4000), 20, 40000, false},
		{"no large batch", repeat(40, 400), 200, 200, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			total := 0
			for _, size := range c.sizes {
				total += size
			}
			run := func(limit uint64, collect bool) (int64, error) {
				rows, collected, err := scanWithLimit(t, c.sizes, c.width, c.lastWidth, limit, collect)
				if err == nil {
					require.Equal(t, total, rows)
				}
				return collected, err
			}
			low, high := uint64(1<<10), uint64(1<<30) // fails, enough
			for high-low > 1 {
				limit := low + (high-low)/2
				if _, err := run(limit, false); err != nil {
					low = limit
				} else {
					high = limit
				}
			}
			_, err := run(high, true)
			require.NoError(t, err)
			collected, err := run(4<<30, true)
			require.NoError(t, err)
			require.Equal(t, c.holds, collected > 0)
		})
	}
}

// While other statements use more than half of the CN's memory, a scan hands on
// what it holds and holds nothing more.
func TestScanCollectsOnlyWhileTheCNHasMemory(t *testing.T) {
	const limit = 1 << 30
	proc := testutil.NewProcess(t)
	budget := process.MustNewExecutionResourceBudget(limit, limit)
	own, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer own.Close()
	other, err := budget.OpenGeneration(2)
	require.NoError(t, err)
	defer other.Close()
	require.NoError(t, proc.SetExecutionResourceBudgetForTesting(own))
	registry, err := mpool.NewAllocationAccountRegistry(1, 128)
	require.NoError(t, err)
	account, err := registry.Open(limit)
	require.NoError(t, err)
	mp, err := proc.Mp().WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)

	scan := newCollectScan(proc, repeat(1, 100), 10)
	scan.Reader.(*sizedReader).onRead = func(left int) {
		switch left {
		case 60: // while the 40th block is read
			require.NoError(t, other.AcquireAllocationCapacity(limit/2+1))
		case 30: // while the 70th block is read
			other.ReleaseAllocationCapacity(limit/2 + 1)
		}
	}
	scan.OutputAllocation = mp
	require.NoError(t, scan.SetAllocationAccount(account))
	require.NoError(t, scan.Prepare(proc))
	scan.SetMayHoldRows(true)
	want := append(append([]int{39}, repeat(1, 30)...), 31)
	require.Equal(t, want, readCollected(t, proc, scan, 10))
	scan.Reset(proc, false, nil)
	scan.Free(proc, false, nil)
	scan.Release()
	require.Zero(t, account.Snapshot().Used)
}

// A shuffle takes the keys of the groups that HAVING dropped after each batch, so
// a scan with that step holds nothing.
func TestScanWithGroupHavingHoldsNothing(t *testing.T) {
	proc := testutil.NewProcess(t)
	scan := newCollectScan(proc, repeat(2, 5), 0)
	scan.GroupHaving = &GroupHaving{}
	closeAccount := bindAccount(t, proc, scan, 4<<30)
	require.NoError(t, scan.Prepare(proc))
	scan.SetMayHoldRows(true)
	require.Equal(t, repeat(2, 5), readCollected(t, proc, scan, 0))
	scan.Reset(proc, false, nil)
	scan.Free(proc, false, nil)
	scan.Release()
	closeAccount()
}
