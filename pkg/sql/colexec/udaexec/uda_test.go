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

package udaexec

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

var (
	tInt = types.T_int64.ToType()
	tStr = types.T_varchar.ToType()
)

func col(t types.Type, i int) *plan.Expr {
	return &plan.Expr{
		Typ:  plan.Type{Id: int32(t.Oid), Width: t.Width, Scale: t.Scale},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: int32(i)}},
	}
}

func call(t *testing.T, name string, args ...*plan.Expr) *plan.Expr {
	e, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), name, args)
	require.NoError(t, err)
	return e
}

func lit(t types.Type, v any) *plan.Expr {
	l := &plan.Literal{}
	switch x := v.(type) {
	case int64:
		l.Value = &plan.Literal_I64Val{I64Val: x}
	case string:
		l.Value = &plan.Literal_Sval{Sval: x}
	}
	return &plan.Expr{Typ: plan.Type{Id: int32(t.Oid), Width: t.Width}, Expr: &plan.Expr_Lit{Lit: l}}
}

func planType(t types.Type) *plan.Type {
	return &plan.Type{Id: int32(t.Oid), Width: t.Width, Scale: t.Scale}
}

// concatAgg concatenates its argument in row order: the result shows any
// change of order. Without combine it runs a group's rows one at a time.
func concatAgg(t *testing.T, combine bool) *plan.UdaDefinition {
	def := &plan.UdaDefinition{
		Name:       "concat_agg",
		StateTypes: []*plan.Type{planType(tStr)},
		Initcond:   []*plan.Expr{lit(tStr, "")},
		Sfunc:      []*plan.Expr{call(t, "concat", col(tStr, 0), col(tStr, 1))},
	}
	if combine {
		def.Combinefunc = []*plan.Expr{call(t, "concat", col(tStr, 0), col(tStr, 1))}
	}
	return def
}

// strictSum is SUM: a strict SFUNC without INITCOND takes a group's first
// non-NULL argument as its state, so a group of NULLs sums to NULL.
// Without combine, a group's rows run one at a time.
func strictSum(t *testing.T, combine bool) *plan.UdaDefinition {
	def := &plan.UdaDefinition{
		Name:        "strict_sum",
		StateTypes:  []*plan.Type{planType(tInt)},
		Sfunc:       []*plan.Expr{call(t, "+", col(tInt, 0), col(tInt, 1))},
		SfuncStrict: true,
	}
	if combine {
		def.Combinefunc = []*plan.Expr{call(t, "+", col(tInt, 0), col(tInt, 1))}
		def.CombinefuncStrict = true
	}
	return def
}

// sumCount keeps two state columns, a varlena one after a fixed one, and
// a FINALFUNC: the result is the sum of the lengths plus the row count.
func sumCount(t *testing.T) *plan.UdaDefinition {
	return &plan.UdaDefinition{
		Name:       "sum_count",
		StateTypes: []*plan.Type{planType(tInt), planType(tStr)},
		Initcond:   []*plan.Expr{lit(tInt, int64(0)), lit(tStr, "")},
		Sfunc: []*plan.Expr{
			call(t, "+", col(tInt, 0), lit(tInt, int64(1))),
			call(t, "concat", col(tStr, 1), col(tStr, 2)),
		},
		Combinefunc: []*plan.Expr{
			call(t, "+", col(tInt, 0), col(tInt, 2)),
			call(t, "concat", col(tStr, 1), col(tStr, 3)),
		},
		Finalfunc: call(t, "+", col(tInt, 0), call(t, "length", col(tStr, 1))),
	}
}

func encodeDef(t *testing.T, def *plan.UdaDefinition) []byte {
	b, err := def.Marshal()
	require.NoError(t, err)
	return b
}

// encode is the configuration of a call of def: its first argCount
// arguments are def's, and order, if any, sorts each group's rows.
func encode(t *testing.T, def *plan.UdaDefinition, argCount int, order ...*plan.AggregateOrderKey) []byte {
	encoded, err := def.Marshal()
	require.NoError(t, err)
	call := &plan.UdaConfig{Definition: encoded, Order: order}
	if len(order) != 0 {
		call.ArgCount = uint32(argCount)
	}
	b, err := call.Marshal()
	require.NoError(t, err)
	return b
}

type harness struct {
	t     *testing.T
	proc  *process.Process
	mp    *mpool.MPool
	prog  *Program
	cfg   []byte
	args  []types.Type
	alloc *aggexec.AllocationAccount
}

func newHarness(t *testing.T, def *plan.UdaDefinition, args ...types.Type) *harness {
	return newOrderedHarness(t, def, len(args), nil, args...)
}

// newOrderedHarness is a harness of a call of def with ORDER BY order,
// whose first argCount arguments are def's, then the keys that are not one
// of them.
func newOrderedHarness(t *testing.T, def *plan.UdaDefinition, argCount int, order []*plan.AggregateOrderKey, args ...types.Type) *harness {
	proc := testutil.NewProcess(t)
	cfg := encode(t, def, argCount, order...)
	prog, err := New(proc, cfg, nil)
	require.NoError(t, err)
	t.Cleanup(prog.Free)
	return &harness{t: t, proc: proc, mp: mpool.MustNewZero(), prog: prog, cfg: cfg, args: args}
}

// execOf is an executor of another definition, for its traits.
func (h *harness) execOf(def *plan.UdaDefinition, groups int) aggexec.GroupAggFuncExec {
	other := newHarness(h.t, def, h.args...)
	return other.exec(groups)
}

func (h *harness) exec(groups int) aggexec.GroupAggFuncExec {
	exec, err := aggexec.MakeDefinedGroupAgg(h.mp, h.prog.Definition, aggexec.AggIdOfUda,
		false, false, h.alloc, h.cfg, h.args...)
	require.NoError(h.t, err)
	h.t.Cleanup(exec.Free)
	require.NoError(h.t, exec.GroupGrow(groups))
	return exec
}

// fill feeds rows to exec in units of UnitLimit, as the group operator does.
func (h *harness) fill(exec aggexec.GroupAggFuncExec, groups []uint64, args []*vector.Vector) {
	for offset := 0; offset < len(groups); offset += hashmap.UnitLimit {
		unit := groups[offset:min(offset+hashmap.UnitLimit, len(groups))]
		if h.alloc != nil {
			require.NoError(h.t, exec.PreflightBatchFill(offset, unit, args))
		}
		require.NoError(h.t, exec.BatchFill(offset, unit, args))
	}
}

func (h *harness) flush(exec aggexec.GroupAggFuncExec) []any {
	vecs, err := exec.Flush()
	require.NoError(h.t, err)
	var out []any
	for _, v := range vecs {
		for i := range v.Length() {
			switch {
			case v.IsNull(uint64(i)):
				out = append(out, nil)
			case v.GetType().Oid == types.T_int64:
				out = append(out, vector.GetFixedAtNoTypeCheck[int64](v, i))
			default:
				out = append(out, v.GetStringAt(i))
			}
		}
		v.Free(v.MPool())
	}
	return out
}

func strVec(t *testing.T, mp *mpool.MPool, vals []string) *vector.Vector {
	v := vector.NewVec(tStr, mp)
	for _, s := range vals {
		require.NoError(t, vector.AppendBytes(v, []byte(s), false, mp))
	}
	return v
}

func intVec(t *testing.T, mp *mpool.MPool, vals []*int64) *vector.Vector {
	v := vector.NewVec(tInt, mp)
	for _, x := range vals {
		if x == nil {
			require.NoError(t, vector.AppendFixed(v, int64(0), true, mp))
		} else {
			require.NoError(t, vector.AppendFixed(v, *x, false, mp))
		}
	}
	return v
}

// distributions of rows over groups: every row its own group (m = 1), one
// group (m = the unit), and a skewed mix.
func distributions(rows, groups int) map[string][]uint64 {
	r := rand.New(rand.NewPCG(1, 2))
	own := make([]uint64, rows)
	one := make([]uint64, rows)
	mixed := make([]uint64, rows)
	for i := range rows {
		own[i] = uint64(i%groups + 1)
		one[i] = 1
		if r.IntN(3) == 0 {
			mixed[i] = 1
		} else {
			mixed[i] = uint64(r.IntN(groups) + 1)
		}
		if r.IntN(17) == 0 {
			mixed[i] = aggexec.GroupNotMatched
		}
	}
	return map[string][]uint64{"own": own, "one": one, "mixed": mixed}
}

func TestConcatAgainstOracle(t *testing.T) {
	const rows, groups = 1000, 300
	vals := make([]string, rows)
	for i := range vals {
		vals[i] = fmt.Sprintf("<%d>", i)
	}
	for _, combine := range []bool{true, false} {
		for _, withAlloc := range []bool{false, true} {
			for name, gs := range distributions(rows, groups) {
				t.Run(fmt.Sprintf("%s/combine=%v/alloc=%v", name, combine, withAlloc), func(t *testing.T) {
					h := newHarness(t, concatAgg(t, combine), tStr)
					if withAlloc {
						h.alloc = testAllocation(t)
					}
					want := make([]any, groups)
					for g := range want {
						want[g] = ""
					}
					for i, g := range gs {
						if g != aggexec.GroupNotMatched {
							want[g-1] = want[g-1].(string) + vals[i]
						}
					}
					arg := strVec(t, h.mp, vals)
					defer arg.Free(h.mp)
					exec := h.exec(groups)
					h.fill(exec, gs, []*vector.Vector{arg})
					require.Equal(t, want, h.flush(exec))
				})
			}
		}
	}
}

func testAllocation(t *testing.T) *aggexec.AllocationAccount {
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.Open(64 << 20)
	require.NoError(t, err)
	allocation, err := aggexec.NewAllocationAccount(account, 1, aggexec.AllocationAccountSites{
		VectorData: 1, VectorArea: 2, ArgumentCount: 5, ArgumentArena: 6,
	})
	require.NoError(t, err)
	return allocation
}

func TestMergeKeepsOrder(t *testing.T) {
	const rows, groups = 600, 5
	vals := make([]string, rows)
	gs := make([]uint64, rows)
	for i := range vals {
		vals[i] = fmt.Sprintf("<%d>", i)
		gs[i] = uint64(i%groups + 1)
	}
	for _, withAlloc := range []bool{false, true} {
		t.Run(fmt.Sprintf("alloc=%v", withAlloc), func(t *testing.T) {
			mergeKeepsOrder(t, vals, gs, groups, withAlloc)
		})
	}
}

func mergeKeepsOrder(t *testing.T, vals []string, gs []uint64, groups int, withAlloc bool) {
	rows := len(vals)
	h := newHarness(t, concatAgg(t, true), tStr)
	if withAlloc {
		h.alloc = testAllocation(t)
	}
	arg := strVec(t, h.mp, vals)
	defer arg.Free(h.mp)
	// Two partial states, of the first and the second half of the rows.
	first, second := h.exec(groups), h.exec(groups)
	h.fill(first, gs[:rows/2], []*vector.Vector{arg})
	secondHalf := make([]uint64, rows)
	copy(secondHalf[rows/2:], gs[rows/2:])
	h.fill(second, secondHalf, []*vector.Vector{arg})

	// Every group of second merges into group 1 of the result, in order,
	// after first's groups merge into theirs.
	dst := h.exec(groups)
	ids := make([]uint64, groups)
	for g := range ids {
		ids[g] = uint64(g + 1)
	}
	merge := func(src aggexec.GroupAggFuncExec, groups []uint64) {
		if withAlloc {
			require.NoError(t, dst.PreflightBatchMerge(src, 0, groups))
		}
		require.NoError(t, dst.BatchMerge(src, 0, groups))
	}
	merge(first, ids)
	all := make([]uint64, groups)
	for g := range all {
		all[g] = 1
	}
	merge(second, all)

	want := make([]any, groups)
	for g := range want {
		want[g] = ""
	}
	for i := 0; i < rows/2; i++ {
		want[gs[i]-1] = want[gs[i]-1].(string) + vals[i]
	}
	for g := range groups {
		for i := rows / 2; i < rows; i++ {
			if int(gs[i]) == g+1 {
				want[0] = want[0].(string) + vals[i]
			}
		}
	}
	require.Equal(t, want, h.flush(dst))
}

// TestBufferedRows fills past bufferRows, so Step's buffer is evaluated
// both when full and when read; rows a destination keeps reach their groups
// before what merges into them.
func TestBufferedRows(t *testing.T) {
	const rows, groups = 2*bufferRows + 300, 7
	vals := make([]string, rows)
	gs := make([]uint64, rows)
	want := make([]string, groups)
	for i := range vals {
		vals[i] = fmt.Sprintf("<%d>", i)
		gs[i] = uint64(i%groups + 1)
	}
	h := newHarness(t, concatAgg(t, true), tStr)
	arg := strVec(t, h.mp, vals)
	defer arg.Free(h.mp)
	src, dst := h.exec(groups), h.exec(groups)
	// dst keeps rows/2 % bufferRows of its rows when src merges.
	h.fill(dst, gs[:rows/2], []*vector.Vector{arg})
	half := make([]uint64, rows)
	copy(half[rows/2:], gs[rows/2:])
	h.fill(src, half, []*vector.Vector{arg})
	for i := range vals {
		want[gs[i]-1] += vals[i]
	}
	ids := make([]uint64, groups)
	for g := range ids {
		ids[g] = uint64(g + 1)
	}
	require.NoError(t, dst.BatchMerge(src, 0, ids))
	got := h.flush(dst)
	require.Len(t, got, groups)
	for g := range groups {
		require.Equal(t, want[g], got[g], "group %d", g+1)
	}
}

func TestStrictSum(t *testing.T) {
	const rows, groups = 900, 40
	r := rand.New(rand.NewPCG(3, 4))
	vals := make([]*int64, rows)
	for i := range vals {
		if r.IntN(4) != 0 {
			x := int64(r.IntN(1000))
			vals[i] = &x
		}
	}
	for name, gs := range distributions(rows, groups) {
		for _, combine := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/combine=%v", name, combine), func(t *testing.T) {
				h := newHarness(t, strictSum(t, combine), tInt)
				// The last group gets no row: its SUM is NULL.
				want := make([]any, groups+1)
				for i, g := range gs {
					if g == aggexec.GroupNotMatched || vals[i] == nil {
						continue
					}
					if want[g-1] == nil {
						want[g-1] = int64(0)
					}
					want[g-1] = want[g-1].(int64) + *vals[i]
				}
				arg := intVec(t, h.mp, vals)
				defer arg.Free(h.mp)
				exec := h.exec(groups + 1)
				h.fill(exec, gs, []*vector.Vector{arg})
				require.Equal(t, want, h.flush(exec))
			})
		}
	}
}

// A SFUNC whose result is a constant makes every reached group that
// constant; an untouched group keeps its NULL INITCOND.
func TestConstantSfunc(t *testing.T) {
	def := &plan.UdaDefinition{
		Name:       "seven",
		StateTypes: []*plan.Type{planType(tInt)},
		Sfunc:      []*plan.Expr{lit(tInt, int64(7))},
	}
	h := newHarness(t, def, tInt)
	arg := intVec(t, h.mp, []*int64{nil, nil, nil})
	defer arg.Free(h.mp)
	exec := h.exec(3)
	h.fill(exec, []uint64{1, 2, 1}, []*vector.Vector{arg})
	require.Equal(t, []any{int64(7), int64(7), nil}, h.flush(exec))
}

// Reset readies the program for another execution: it gives the same
// result. An executor's buffered rows count in its size.
func TestResetAndSize(t *testing.T) {
	vals := []string{"a", "b", "c"}
	h := newHarness(t, concatAgg(t, true), tStr)
	arg := strVec(t, h.mp, vals)
	defer arg.Free(h.mp)
	for range 2 {
		exec := h.exec(2)
		empty := exec.Size()
		h.fill(exec, []uint64{1, 2, 1}, []*vector.Vector{arg})
		require.Greater(t, exec.Size(), empty)
		require.Equal(t, []any{"ac", "b"}, h.flush(exec))
		h.prog.Reset(h.proc)
	}
}

// Under an allocation account, a varlena state reserves its growth before
// each Step instead of buffering rows; a fixed-size one still buffers.
func TestRuntimeAllocationAccount(t *testing.T) {
	h := newHarness(t, concatAgg(t, true), tStr)
	def, err := h.prog.Definition([]types.Type{tStr})
	require.NoError(t, err)
	rows := def.Runtime.(*rowBuffer)
	require.NoError(t, rows.SetAllocationAccount(testAllocation(t)))
	require.True(t, rows.reserved)
	rows.ClearAllocationAccount()
	require.False(t, rows.reserved)
	h = newHarness(t, strictSum(t, true), tInt)
	def, err = h.prog.Definition([]types.Type{tInt})
	require.NoError(t, err)
	require.NoError(t, def.Runtime.SetAllocationAccount(testAllocation(t)))
	require.False(t, def.Runtime.(*rowBuffer).reserved)
}

func TestFinalAndUntouchedGroups(t *testing.T) {
	const rows, groups = 700, 50
	vals := make([]string, rows)
	for i := range vals {
		vals[i] = fmt.Sprint(i % 13)
	}
	for name, gs := range distributions(rows, groups) {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, sumCount(t), tStr)
			h.alloc = testAllocation(t)
			// An untouched group's state is the INITCOND: 0 + length('').
			want := make([]any, groups+1)
			for g := range want {
				want[g] = int64(0)
			}
			for i, g := range gs {
				if g != aggexec.GroupNotMatched {
					want[g-1] = want[g-1].(int64) + 1 + int64(len(vals[i]))
				}
			}
			arg := strVec(t, h.mp, vals)
			defer arg.Free(h.mp)
			exec := h.exec(groups + 1)
			h.fill(exec, gs, []*vector.Vector{arg})
			require.Equal(t, want, h.flush(exec))
		})
	}
}

func TestWithoutCombineDoesNotMerge(t *testing.T) {
	h := newHarness(t, concatAgg(t, false), tStr)
	a, b := h.exec(1), h.exec(1)
	require.ErrorContains(t, aggexec.MergeError(a), "no combine function")
	require.ErrorContains(t, a.BatchMerge(b, 0, []uint64{1}), "no combine function")
	require.NoError(t, aggexec.MergeError(h.execOf(concatAgg(t, true), 1)))
}

// An executor whose runtime buffers rows does not reuse its state as a
// single group: the buffered rows are not in it.
func TestNoSingleGroupReuse(t *testing.T) {
	h := newHarness(t, strictSum(t, false), tInt)
	require.False(t, aggexec.SupportsSingleGroupReuse([]aggexec.GroupAggFuncExec{h.exec(1)}))
}

// A group that takes many rows one at a time rewrites its pending state in
// place: the pending area keeps about its live bytes, not every value it
// held.
func TestPendingStaysCompact(t *testing.T) {
	const rows, width = 1200, 1000
	vals := make([]string, rows)
	for i := range vals {
		vals[i] = strings.Repeat(string(rune('a'+i%26)), width)
	}
	h := newHarness(t, concatAgg(t, false), tStr)
	arg := strVec(t, h.mp, vals)
	defer arg.Free(h.mp)
	exec := h.exec(1)
	gs := make([]uint64, rows)
	for i := range gs {
		gs[i] = 1
	}
	h.fill(exec, gs, []*vector.Vector{arg})
	require.Less(t, cap(h.prog.pending.vecs[0].GetArea()), 16<<20)
	got := h.flush(exec)
	require.Equal(t, []any{strings.Join(vals, "")}, got)
}

func TestTraitsOfCall(t *testing.T) {
	for _, combine := range []bool{true, false} {
		cfg := &plan.AggregateConfig{Kind: &plan.AggregateConfig_Uda{
			Uda: &plan.UdaConfig{Definition: encodeDef(t, concatAgg(t, combine))}}}
		traits := aggexec.TraitsOfCall(aggexec.AggIdOfUda, cfg)
		require.Equal(t, !combine, traits.SingleStage)
		require.Equal(t, !combine, traits.OrderSensitive)
		require.Equal(t, aggexec.EmptyResultUnsupported, traits.EmptyResult)
	}
}

// TestReserveBeforeGrow reserves for rows of groups the executor has not
// grown yet, as the group operator does for new keys.
func TestReserveBeforeGrow(t *testing.T) {
	h := newHarness(t, concatAgg(t, true), tStr)
	h.alloc = testAllocation(t)
	arg := strVec(t, h.mp, []string{"a-long-value-0", "b-long-value-1", "c-long-value-2", "d-long-value-3"})
	defer arg.Free(h.mp)
	exec := h.exec(0)
	// The operator makes room for the new groups, then reserves.
	require.NoError(t, exec.PreAllocateGroups(3))
	args := []*vector.Vector{arg}
	require.NoError(t, exec.PreflightBatchFill(0, []uint64{1, 2}, args))
	require.NoError(t, exec.GroupGrow(2))
	require.NoError(t, exec.BatchFill(0, []uint64{1, 2}, args))
	groups := []uint64{2, 3, 3}
	require.NoError(t, exec.PreflightBatchFill(1, groups, args))
	require.NoError(t, exec.GroupGrow(1))
	require.NoError(t, exec.BatchFill(1, groups, args))
	require.Equal(t, []any{"a-long-value-0", "b-long-value-1b-long-value-1", "c-long-value-2d-long-value-3"}, h.flush(exec))
}

// orderedOracle is, for each group, the concatenation of its rows' values
// sorted by key, NULL keys first ascending and last descending, then by
// value ascending: ORDER BY k [DESC], v.
func orderedOracle(vals []string, keys []*int64, gs []uint64, groups int, desc bool) []any {
	type row struct {
		val string
		key *int64
	}
	byGroup := make([][]row, groups)
	for i, g := range gs {
		if g != aggexec.GroupNotMatched {
			byGroup[g-1] = append(byGroup[g-1], row{vals[i], keys[i]})
		}
	}
	want := make([]any, groups)
	for g, rows := range byGroup {
		slices.SortFunc(rows, func(a, b row) int {
			var c int
			switch {
			case a.key == nil && b.key == nil:
				return cmp.Compare(a.val, b.val)
			case a.key == nil:
				c = -1
			case b.key == nil:
				c = 1
			default:
				c = cmp.Compare(*a.key, *b.key)
			}
			if desc {
				c = -c
			}
			if c == 0 {
				c = cmp.Compare(a.val, b.val)
			}
			return c
		})
		s := ""
		for _, r := range rows {
			s += r.val
		}
		want[g] = s
	}
	return want
}

// orderedInput is rows distinct values and their keys, one in seven NULL,
// in shuffled order.
func orderedInput(rows int) ([]string, []*int64) {
	r := rand.New(rand.NewPCG(3, 4))
	vals := make([]string, rows)
	keys := make([]*int64, rows)
	for i, k := range r.Perm(rows) {
		vals[i] = fmt.Sprintf("<%d>", k)
		if k%7 != 0 {
			x := int64(k)
			keys[i] = &x
		}
	}
	return vals, keys
}

// TestOrderedAgainstOracle: concat_agg(v ORDER BY k), with and without a
// COMBINEFUNC, takes each group's rows in key order whatever order they
// arrive in. NULL keys follow ORDER BY's default placement, and a group of
// more than a unit of rows is stepped a unit at a time.
func TestOrderedAgainstOracle(t *testing.T) {
	const rows, groups = 3000, 300
	vals, keys := orderedInput(rows)
	dists := distributions(rows, groups)
	for _, combine := range []bool{true, false} {
		for _, desc := range []bool{false, true} {
			for name, gs := range dists {
				t.Run(fmt.Sprintf("%s/combine=%v/desc=%v", name, combine, desc), func(t *testing.T) {
					flag := plan.OrderBySpec_ASC
					if desc {
						flag = plan.OrderBySpec_DESC
					}
					h := newOrderedHarness(t, concatAgg(t, combine), 1, []*plan.AggregateOrderKey{
						{ArgIndex: 1, Flag: uint32(flag)}, {ArgIndex: 0}}, tStr, tInt)
					arg, key := strVec(t, h.mp, vals), intVec(t, h.mp, keys)
					defer arg.Free(h.mp)
					defer key.Free(h.mp)
					exec := h.exec(groups)
					h.fill(exec, gs, []*vector.Vector{arg, key})
					require.Equal(t, orderedOracle(vals, keys, gs, groups, desc), h.flush(exec))
				})
			}
		}
	}
}

// TestOrderedMerge: partial states of an ordered call merge though the
// aggregate has no COMBINEFUNC, and the merged group takes all its rows in
// key order.
func TestOrderedMerge(t *testing.T) {
	const rows, groups = 1000, 50
	vals, keys := orderedInput(rows)
	gs := distributions(rows, groups)["mixed"]
	h := newOrderedHarness(t, concatAgg(t, false), 1, []*plan.AggregateOrderKey{
		{ArgIndex: 1, Flag: uint32(plan.OrderBySpec_ASC | plan.OrderBySpec_NULLS_LAST)}, {ArgIndex: 0}}, tStr, tInt)
	arg, key := strVec(t, h.mp, vals), intVec(t, h.mp, keys)
	defer arg.Free(h.mp)
	defer key.Free(h.mp)
	half := rows / 2
	a, b := h.exec(groups), h.exec(groups)
	require.NoError(t, aggexec.MergeError(a))
	args := []*vector.Vector{arg, key}
	h.fill(a, gs[:half], args)
	for offset := half; offset < rows; offset += hashmap.UnitLimit {
		unit := gs[offset:min(offset+hashmap.UnitLimit, rows)]
		require.NoError(t, b.BatchFill(offset, unit, args))
	}
	all := make([]uint64, groups)
	for g := range all {
		all[g] = uint64(g + 1)
	}
	require.NoError(t, a.BatchMerge(b, 0, all))
	// NULLS LAST ascending: the oracle's descending order of negated keys.
	neg := make([]*int64, rows)
	for i, k := range keys {
		if k != nil {
			x := -*k
			neg[i] = &x
		}
	}
	require.Equal(t, orderedOracle(vals, neg, gs, groups, true), h.flush(a))
}

// TestOrderedByArgument: ORDER BY one of the aggregate's own arguments
// (concat_agg(v ORDER BY 1)) sorts by it, with no hidden key.
func TestOrderedByArgument(t *testing.T) {
	h := newOrderedHarness(t, concatAgg(t, false), 1,
		[]*plan.AggregateOrderKey{{ArgIndex: 0, Flag: uint32(plan.OrderBySpec_DESC)}}, tStr)
	arg := strVec(t, h.mp, []string{"b", "d", "a", "c", "e"})
	defer arg.Free(h.mp)
	exec := h.exec(2)
	h.fill(exec, []uint64{1, 2, 1, 2, 1}, []*vector.Vector{arg})
	require.Equal(t, []any{"eba", "dc"}, h.flush(exec))
}

func TestOrderedTraits(t *testing.T) {
	cfg := &plan.AggregateConfig{Kind: &plan.AggregateConfig_Uda{Uda: &plan.UdaConfig{
		Definition: encodeDef(t, concatAgg(t, false)),
		ArgCount:   1,
		Order:      []*plan.AggregateOrderKey{{ArgIndex: 1}},
	}}}
	traits := aggexec.TraitsOfCall(aggexec.AggIdOfUda, cfg)
	require.False(t, traits.SingleStage)
	require.False(t, traits.OrderSensitive)
}

// TestOrderedInvalidConfig: a configuration whose keys or argument count
// do not fit the call fails to build.
func TestOrderedInvalidConfig(t *testing.T) {
	proc := testutil.NewProcess(t)
	for name, c := range map[string]struct {
		argCount int
		key      *plan.AggregateOrderKey
	}{
		"key past the arguments":   {1, &plan.AggregateOrderKey{ArgIndex: 2}},
		"args past the call":       {3, &plan.AggregateOrderKey{ArgIndex: 1}},
		"ascending and descending": {1, &plan.AggregateOrderKey{ArgIndex: 1, Flag: uint32(plan.OrderBySpec_ASC | plan.OrderBySpec_DESC)}},
	} {
		t.Run(name, func(t *testing.T) {
			prog, err := New(proc, encode(t, concatAgg(t, false), c.argCount, c.key), nil)
			if err == nil {
				defer prog.Free()
				_, err = prog.Definition([]types.Type{tStr, tInt})
			}
			require.Error(t, err)
		})
	}
}

// slidingConcat is concatAgg with a moving definition whose MINVFUNC takes
// the leaving value off the front of the state, and cannot take a "z" off
// (NULL), which makes the window recompute its frame.
func slidingConcat(t *testing.T) *plan.UdaDefinition {
	def := concatAgg(t, false)
	def.Moving = &plan.UdaDefinition{
		Name:       def.Name,
		StateTypes: []*plan.Type{planType(tStr)},
		Initcond:   []*plan.Expr{lit(tStr, "")},
		Sfunc:      []*plan.Expr{call(t, "concat", col(tStr, 0), col(tStr, 1))},
		Invfunc: []*plan.Expr{call(t, "iff", call(t, "=", col(tStr, 1), lit(tStr, "z")),
			&plan.Expr{Typ: *planType(tStr), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}},
			call(t, "substring", col(tStr, 0), call(t, "+", call(t, "length", col(tStr, 1)), lit(tInt, int64(1)))))},
	}
	return def
}

// slidingSum is strictSum with a strict moving definition: MINVFUNC
// subtracts, a NULL argument is skipped, and a frame of none sums to NULL.
func slidingSum(t *testing.T) *plan.UdaDefinition {
	def := strictSum(t, false)
	def.Moving = &plan.UdaDefinition{
		Name:          def.Name,
		StateTypes:    []*plan.Type{planType(tInt)},
		Sfunc:         []*plan.Expr{call(t, "+", col(tInt, 0), col(tInt, 1))},
		SfuncStrict:   true,
		Invfunc:       []*plan.Expr{call(t, "-", col(tInt, 0), col(tInt, 1))},
		InvfuncStrict: true,
	}
	return def
}

// slide evaluates the call over ROWS BETWEEN width-1 PRECEDING AND CURRENT
// ROW of n rows as the window operator does: one executor of the moving
// definition slides, and its state is copied to each output row's group.
func (h *harness) slide(args []*vector.Vector, n, width int) []any {
	newExec := func(groups int) aggexec.GroupAggFuncExec {
		exec, err := aggexec.MakeDefinedGroupAgg(h.mp, h.prog.MovingDefinition, aggexec.AggIdOfUda,
			false, false, h.alloc, h.cfg, h.args...)
		require.NoError(h.t, err)
		require.NoError(h.t, exec.GroupGrow(groups))
		return exec
	}
	out := newExec(n)
	defer out.Free()
	running := newExec(1)
	defer func() { running.Free() }()
	require.True(h.t, aggexec.SupportsWindowSliding(running))
	require.True(h.t, aggexec.MergePreservesSource(out))
	left, right := 0, 0
	for j := range n {
		l, r := max(0, j-width+1), j+1
		for row := left; row < l; row++ {
			err := aggexec.RemoveWindowRow(running, row, args)
			if errors.Is(err, aggexec.ErrWindowRecompute) {
				running.Free()
				running = newExec(1)
				right = l
				break
			}
			require.NoError(h.t, err)
		}
		for row := max(right, l); row < r; row++ {
			require.NoError(h.t, aggexec.AddWindowRow(running, row, args))
		}
		left, right = l, r
		group := []uint64{uint64(j + 1)}
		if h.alloc != nil {
			require.NoError(h.t, out.PreflightBatchMerge(running, 0, group))
		}
		require.NoError(h.t, out.BatchMerge(running, 0, group))
	}
	return h.flush(out)
}

func TestMovingConcat(t *testing.T) {
	vals := []string{"a", "bc", "z", "d", "", "ef", "z", "z", "g", "h", "ij", "k"}
	for _, withAlloc := range []bool{false, true} {
		for _, width := range []int{1, 2, 3, 5, len(vals) + 1} {
			h := newHarness(t, slidingConcat(t), tStr)
			require.True(t, h.prog.HasMoving())
			if withAlloc {
				h.alloc = testAllocation(t)
			}
			arg := strVec(t, h.mp, vals)
			got := h.slide([]*vector.Vector{arg}, len(vals), width)
			arg.Free(h.mp)
			want := make([]any, len(vals))
			for j := range vals {
				want[j] = strings.Join(vals[max(0, j-width+1):j+1], "")
			}
			require.Equal(t, want, got, "width %d alloc %v", width, withAlloc)
		}
	}
}

func TestMovingStrictSum(t *testing.T) {
	v := func(x int64) *int64 { return &x }
	vals := []*int64{nil, v(1), nil, nil, v(2), v(-3), nil, nil, nil, v(4), v(5)}
	for _, width := range []int{1, 2, 3, 4} {
		h := newHarness(t, slidingSum(t), tInt)
		arg := intVec(t, h.mp, vals)
		got := h.slide([]*vector.Vector{arg}, len(vals), width)
		arg.Free(h.mp)
		want := make([]any, len(vals))
		for j := range vals {
			var sum *int64
			for _, x := range vals[max(0, j-width+1) : j+1] {
				if x != nil {
					sum = v(*x + func() int64 {
						if sum == nil {
							return 0
						}
						return *sum
					}())
				}
			}
			if sum != nil {
				want[j] = *sum
			}
		}
		require.Equal(t, want, got, "width %d", width)
	}
}

func TestMovingNotForOrderedCall(t *testing.T) {
	h := newOrderedHarness(t, slidingConcat(t), 1,
		[]*plan.AggregateOrderKey{{ArgIndex: 0}}, tStr)
	require.False(t, h.prog.HasMoving())
	require.False(t, newHarness(t, concatAgg(t, false), tStr).prog.HasMoving())
}

func TestMovingInvalidDefinition(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, mutate := range []func(*plan.UdaDefinition){
		func(d *plan.UdaDefinition) { d.Moving.Invfunc = nil },
		func(d *plan.UdaDefinition) { d.Moving.Combinefunc = d.Moving.Sfunc },
		func(d *plan.UdaDefinition) { d.Moving.Moving = &plan.UdaDefinition{} },
	} {
		def := slidingConcat(t)
		mutate(def)
		_, err := New(proc, encode(t, def, 1), nil)
		require.ErrorContains(t, err, "invalid moving definition")
	}
}

// stickySum is a strict moving aggregate whose state (sum, count) takes a
// NULL sum from a 0: a strict MSFUNC then leaves the state alone, and a
// strict MINVFUNC cannot take a row out of it, so the frame is recomputed.
func stickySum(t *testing.T) *plan.UdaDefinition {
	null := &plan.Expr{Typ: *planType(tInt), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
	def := slidingSum(t)
	def.Moving = &plan.UdaDefinition{
		Name:       def.Name,
		StateTypes: []*plan.Type{planType(tInt), planType(tInt)},
		Initcond:   []*plan.Expr{lit(tInt, int64(0)), lit(tInt, int64(0))},
		Sfunc: []*plan.Expr{
			call(t, "iff", call(t, "=", col(tInt, 2), lit(tInt, int64(0))), null, call(t, "+", col(tInt, 0), col(tInt, 2))),
			call(t, "+", col(tInt, 1), lit(tInt, int64(1))),
		},
		SfuncStrict: true,
		Invfunc: []*plan.Expr{
			call(t, "-", col(tInt, 0), col(tInt, 2)),
			call(t, "-", col(tInt, 1), lit(tInt, int64(1))),
		},
		InvfuncStrict: true,
		Finalfunc:     col(tInt, 0),
	}
	return def
}

func TestMovingStrictNullState(t *testing.T) {
	v := func(x int64) *int64 { return &x }
	vals := []*int64{v(1), v(2), v(0), v(3), nil, v(4), v(5), v(0), v(0), v(6), v(7), v(8)}
	for _, width := range []int{1, 2, 3, 5} {
		h := newHarness(t, stickySum(t), tInt)
		arg := intVec(t, h.mp, vals)
		got := h.slide([]*vector.Vector{arg}, len(vals), width)
		arg.Free(h.mp)
		want := make([]any, len(vals))
		for j := range vals {
			// A fresh evaluation of the frame.
			sum, null := int64(0), false
			for _, x := range vals[max(0, j-width+1) : j+1] {
				switch {
				case x == nil || null:
				case *x == 0:
					null = true
				default:
					sum += *x
				}
			}
			if !null {
				want[j] = sum
			}
		}
		require.Equal(t, want, got, "width %d", width)
	}
}

func TestMovingSfuncNull(t *testing.T) {
	def := slidingSum(t)
	// MSFUNC returns NULL for a 2.
	def.Moving.Sfunc = []*plan.Expr{call(t, "iff", call(t, "=", col(tInt, 1), lit(tInt, int64(2))),
		&plan.Expr{Typ: *planType(tInt), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}},
		call(t, "+", col(tInt, 0), col(tInt, 1)))}
	h := newHarness(t, def, tInt)
	v := func(x int64) *int64 { return &x }
	arg := intVec(t, h.mp, []*int64{v(1), v(2)})
	defer arg.Free(h.mp)
	exec, err := aggexec.MakeDefinedGroupAgg(h.mp, h.prog.MovingDefinition, aggexec.AggIdOfUda,
		false, false, nil, h.cfg, h.args...)
	require.NoError(t, err)
	defer exec.Free()
	require.NoError(t, exec.GroupGrow(1))
	args := []*vector.Vector{arg}
	require.NoError(t, aggexec.AddWindowRow(exec, 0, args))
	require.ErrorContains(t, aggexec.AddWindowRow(exec, 1, args), "MSFUNC of aggregate strict_sum returned NULL")
}

// TestWindowPrefixSnapshotSyncs: a running window copies the prefix state
// of a UDA, whose Fill keeps rows until it syncs them.
func TestWindowPrefixSnapshotSyncs(t *testing.T) {
	h := newHarness(t, strictSum(t, true), tInt)
	v := func(x int64) *int64 { return &x }
	arg := intVec(t, h.mp, []*int64{v(3), v(4)})
	defer arg.Free(h.mp)
	src, dst := h.exec(1), h.exec(2)
	require.True(t, aggexec.SupportsWindowPrefixSnapshot(src))
	for row := range 2 {
		require.NoError(t, src.Fill(0, row, []*vector.Vector{arg}))
		require.NoError(t, aggexec.SnapshotWindowPrefix(dst, src, row, 0))
	}
	require.Equal(t, []any{int64(3), int64(7)}, h.flush(dst))
}
