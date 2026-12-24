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
	"fmt"
	"math/bits"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// dictInList returns a literal list of typ; a nil member is NULL.
func dictInList(t testing.TB, proc *process.Process, typ types.Type, members ...any) *plan.Expr {
	t.Helper()
	list := vector.NewVec(typ, proc.Mp())
	defer list.Free(proc.Mp())
	for _, m := range members {
		switch v := m.(type) {
		case nil:
			require.NoError(t, vector.AppendAny(list, nil, true, proc.Mp()))
		case string:
			require.NoError(t, vector.AppendBytes(list, []byte(v), false, proc.Mp()))
		case int64:
			require.NoError(t, vector.AppendFixed(list, v, false, proc.Mp()))
		default:
			t.Fatalf("list member %v", m)
		}
	}
	data, err := list.MarshalBinary()
	require.NoError(t, err)
	return &plan.Expr{Typ: typ.PlanType(), Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Len: int32(len(members)), Data: data}}}
}

// TestInOnDictMatchesFlat: IN and NOT IN with a literal list test each used
// dictionary entry once and give the rows of the FLAT evaluation.
func TestInOnDictMatchesFlat(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	const rows = 4096
	varchar, char, i64 := types.T_varchar.ToType(), types.New(types.T_char, 10, 0), types.T_int64.ToType()
	shortVarchar, shortChar := types.New(types.T_varchar, 2, 0), types.New(types.T_char, 2, 0)
	asLong := make([]any, rows)
	for i := range asLong {
		asLong[i] = fmt.Sprintf("Brand#%d", 3*i)
	}
	for _, tc := range []struct {
		name    string
		typ     types.Type
		members []any
	}{
		{"some", varchar, []any{"Brand#3", "Brand#7", "other"}},
		{"none", varchar, []any{"x", "y"}},
		{"one", varchar, []any{"Brand#3"}},
		{"twice", varchar, []any{"Brand#3", "Brand#3"}},
		{"with NULL", varchar, []any{"Brand#3", nil}},
		{"only NULL", varchar, []any{nil, nil}},
		{"empty", varchar, nil},
		{"as long as the rows", varchar, asLong},
		{"CHAR with trailing spaces", char, []any{"Brand#3  ", "Brand#7"}},
		{"short and empty", shortVarchar, []any{"", "3", "zz"}},
		{"short without empty", shortVarchar, []any{"3", "k"}},
		{"short and empty CHAR", shortChar, []any{"", "3 "}},
		{"only empty", shortChar, []any{""}},
		{"integers", i64, []any{int64(3), int64(7)}},
		{"integers with NULL", i64, []any{int64(3), nil}},
	} {
		for _, name := range []string{"in", "not_in"} {
			t.Run(tc.name+" "+name, func(t *testing.T) {
				flat, coded := dictBenchBatch(t, proc, tc.typ, rows, 25)
				defer func() { flat.Clean(proc.Mp()); coded.Clean(proc.Mp()) }()
				expr := bindTestFunction(t, proc, name, dictEvalCol(0, tc.typ), dictInList(t, proc, tc.typ, tc.members...))
				fx, err := NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				defer fx.Free()
				dx, err := NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				defer dx.Free()
				for range 2 {
					want, err := fx.Eval(proc, []*batch.Batch{flat}, nil)
					require.NoError(t, err)
					got, err := dx.Eval(proc, []*batch.Batch{coded}, nil)
					require.NoError(t, err)
					requireSameRows(t, want, got, tc.name)
					require.NotNil(t, dx.(*FunctionExpressionExecutor).dictEval.result, "evaluated per entry")
					require.True(t, coded.Vecs[0].IsDict(), "the column stays coded")
				}
			})
		}
	}
}

// TestInOnDictLeavesSmallBatches: a batch of few rows, or of fewer than two
// rows per entry of the dictionary, is looked up row by row, with the same
// result.
func TestInOnDictLeavesSmallBatches(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	typ := types.T_varchar.ToType()
	expr := bindTestFunction(t, proc, "in", dictEvalCol(0, typ), dictInList(t, proc, typ, "Brand#0", "Brand#7"))
	for _, tc := range []struct {
		rows, ndv int
		perEntry  bool
	}{{1, 1, false}, {63, 2, false}, {64, 2, true}, {64, 32, true}, {64, 33, false}, {256, 160, false}, {320, 160, true}} {
		flat, coded := dictBenchFewRows(t, proc, typ, tc.rows, tc.ndv)
		fx, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		dx, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		want, err := fx.Eval(proc, []*batch.Batch{flat}, nil)
		require.NoError(t, err)
		got, err := dx.Eval(proc, []*batch.Batch{coded}, nil)
		require.NoError(t, err)
		requireSameRows(t, want, got, fmt.Sprint(tc))
		require.Equal(t, tc.perEntry, dx.(*FunctionExpressionExecutor).dictEval.result != nil, fmt.Sprint(tc))
		fx.Free()
		dx.Free()
		flat.Clean(proc.Mp())
		coded.Clean(proc.Mp())
	}
}

// TestInOnPartOfDict: the rows use only some entries of the dictionary. IN
// gives the rows of the FLAT evaluation, or an error when a budget is too
// small, and then the right rows with a larger one.
func TestInOnPartOfDict(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	i64, varchar := types.T_int64.ToType(), types.T_varchar.ToType()
	for _, tc := range []struct {
		typ     types.Type
		members []any
	}{
		{i64, []any{int64(3), int64(7), int64(150), int64(1000)}},
		{varchar, []any{"Brand#3", "Brand#7", "Brand#150", "other"}},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			flat, coded := dictBenchFewRows(t, proc, tc.typ, 320, 160)
			defer func() { flat.Clean(proc.Mp()); coded.Clean(proc.Mp()) }()
			expr := bindTestFunction(t, proc, "in", dictEvalCol(0, tc.typ), dictInList(t, proc, tc.typ, tc.members...))
			fx, err := NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer fx.Free()
			want, err := fx.Eval(proc, []*batch.Batch{flat}, nil)
			require.NoError(t, err)

			used := make(map[uint8]struct{})
			for _, c := range coded.Vecs[0].DictCodes() {
				used[c] = struct{}{}
			}
			require.Less(t, len(used), coded.Vecs[0].DictLen(), "some entries are in no row")

			// eval reports whether the budget was large enough.
			evalFailed := 0
			eval := func(limit uint64) bool {
				registry, err := mpool.NewAllocationAccountRegistry(1, 64)
				require.NoError(t, err)
				account, err := registry.Open(limit)
				require.NoError(t, err)
				defer func() {
					require.Zero(t, account.Seal().Used)
					_, err := registry.Finalize(account)
					require.NoError(t, err)
				}()
				budget, err := proc.Mp().WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
				require.NoError(t, err)
				dx, err := NewExpressionExecutorWithAllocation(proc, expr, budget)
				if err != nil {
					require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
					return false
				}
				defer dx.Free()
				got, err := dx.Eval(proc, []*batch.Batch{coded}, nil)
				if err != nil {
					require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
					evalFailed++
					return false
				}
				requireSameRows(t, want, got, tc.typ.String())
				require.NotNil(t, dx.(*FunctionExpressionExecutor).dictEval.result, "evaluated per entry")
				return true
			}
			limit := uint64(64)
			for limit < 1<<20 && !eval(limit) {
				limit += 64
			}
			require.Positive(t, evalFailed)
			require.Less(t, limit, uint64(1<<20))
		})
	}
}

// TestOnDictSharesLongStrings: when the rows use some of the entries only, a
// condition reads their strings in the dictionary instead of copying them.
func TestOnDictSharesLongStrings(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	mp := proc.Mp()
	const rows, kept, size = 8192, 64, 32 << 10
	typ := types.T_text.ToType()
	long := strings.Repeat("x", size)
	all := vector.NewVec(typ, mp)
	defer all.Free(mp)
	var keep bitmap.Bitmap
	require.NoError(t, keep.InitWithSize(rows, mp))
	defer keep.Free()
	for i := range rows {
		// The last value is in no kept row.
		value := []string{"a", "b"}[i%2]
		switch {
		case i == 1:
			value = long
		case i == rows-1:
			value = "unused"
		}
		require.NoError(t, vector.AppendBytes(all, []byte(value), false, mp))
		if i < kept {
			keep.Add(uint64(i))
		}
	}
	dict, coded := vector.NewVec(typ, mp), batch.NewWithSize(1)
	defer dict.Free(mp)
	ok, err := vector.EncodeDict(dict, all, mp)
	require.NoError(t, err)
	require.True(t, ok)
	coded.Vecs[0] = vector.NewVec(typ, mp)
	defer coded.Clean(mp)
	ok, err = vector.CopyDictByMask(coded.Vecs[0], dict, &keep, mp)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 4, coded.Vecs[0].DictLen())
	coded.SetRowCount(kept)

	for name, expr := range map[string]*plan.Expr{
		"<>":     bindTestFunction(t, proc, "<>", dictEvalCol(0, typ), dictEvalStr("b")),
		"in":     bindTestFunction(t, proc, "in", dictEvalCol(0, typ), dictInList(t, proc, typ, "a", long)),
		"not_in": bindTestFunction(t, proc, "not_in", dictEvalCol(0, typ), dictInList(t, proc, typ, "b", "unused")),
	} {
		x, err := NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		for range 2 {
			before := mp.CurrNB()
			got, err := x.Eval(proc, []*batch.Batch{coded}, nil)
			require.NoError(t, err)
			require.Less(t, mp.CurrNB()-before, int64(size), name)
			require.Equal(t, 3, bits.OnesCount64(x.(*FunctionExpressionExecutor).dictEval.used[0]), name)
			for i, value := range vector.MustFixedColNoTypeCheck[bool](got) {
				require.Equal(t, i%2 == 0 || i == 1, value, "%s: row %d", name, i)
			}
		}
		x.Free()
	}
}

// BenchmarkInOnDict evaluates IN with a literal list over a DICT column.
func BenchmarkInOnDict(b *testing.B) {
	proc := testutil.NewProcess(b)
	defer proc.Free()
	for _, typ := range []types.Type{types.New(types.T_char, 10, 0), types.New(types.T_varchar, 2, 0), types.T_int64.ToType()} {
		for _, shape := range []struct{ rows, ndv, list int }{
			{1, 160, 3}, {8, 160, 3}, {64, 160, 3}, {64, 2, 3}, {256, 160, 3}, {64, 1, 3}, {64, 32, 3}, {128, 64, 3}, {512, 160, 3}, {256, 5, 3}, {1023, 20, 3}, {1024, 20, 3},
			{8192, 2, 3}, {8192, 25, 2}, {8192, 25, 3}, {8192, 25, 12}, {8192, 25, 4000}, {8192, 160, 3},
		} {
			b.Run(fmt.Sprintf("%s/rows=%d/ndv=%d/list=%d", typ.Oid, shape.rows, shape.ndv, shape.list), func(b *testing.B) {
				build := dictBenchBatch
				if shape.ndv > vector.DictEntryLimit(shape.rows) {
					build = dictBenchFewRows
				}
				// A reader that flattens a coded column does it once: give every
				// evaluation a column nobody has read yet.
				inputs := make([][]*batch.Batch, 64)
				release := func() {
					for _, in := range inputs {
						if in != nil {
							in[0].Clean(proc.Mp())
						}
					}
				}
				defer release()
				flat, first := build(b, proc, typ, shape.rows, shape.ndv)
				defer func() { flat.Clean(proc.Mp()); first.Clean(proc.Mp()) }()
				var all bitmap.Bitmap
				require.NoError(b, all.InitWithSize(int64(shape.rows), proc.Mp()))
				defer all.Free()
				for i := range shape.rows {
					all.Add(uint64(i))
				}
				refill := func() {
					release()
					for k := range inputs {
						coded := batch.NewWithSize(1)
						coded.Vecs[0] = vector.NewVec(typ, proc.Mp())
						ok, err := vector.CopyDictByMask(coded.Vecs[0], first.Vecs[0], &all, proc.Mp())
						require.NoError(b, err)
						require.True(b, ok)
						coded.SetRowCount(shape.rows)
						inputs[k] = []*batch.Batch{coded}
					}
				}
				members := make([]any, shape.list)
				for i := range members {
					members[i] = int64(7 * i)
					if typ.IsVarlen() {
						members[i] = dictBenchString(typ, 7*i%1000)
					}
				}
				ex, err := NewExpressionExecutor(proc, bindTestFunction(b, proc, "in", dictEvalCol(0, typ), dictInList(b, proc, typ, members...)))
				require.NoError(b, err)
				defer ex.Free()
				refill()
				b.ResetTimer()
				for i := range b.N {
					k := i % len(inputs)
					if k == 0 && !inputs[0][0].Vecs[0].IsDict() {
						b.StopTimer()
						refill()
						b.StartTimer()
					}
					input := inputs[k]
					if _, err = ex.Eval(proc, input, nil); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
