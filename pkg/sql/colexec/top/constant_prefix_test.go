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

package top

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
)

func newTopConstantPrefixCase(t *testing.T, typ types.Type, limit int64) testCase {
	first := newExpression(0)
	first.Typ = typ.PlanType()
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{typ, types.T_int64.ToType()}, limit,
		[]*plan.OrderBySpec{{Expr: first}, {Expr: newTypedInt64Expression(1)}})
	tc.arg.OrderedOutput = true
	return tc
}

func newTopConstantPrefixBatch(
	t *testing.T,
	tc testCase,
	typ types.Type,
	prefix any,
	keys []int64,
) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(2)
	var err error
	switch value := prefix.(type) {
	case nil:
		bat.Vecs[0] = vector.NewConstNull(typ, len(keys), tc.proc.Mp())
	case string:
		bat.Vecs[0], err = vector.NewConstBytes(typ, []byte(value), len(keys), tc.proc.Mp())
	case int64:
		bat.Vecs[0], err = vector.NewConstFixed(typ, value, len(keys), tc.proc.Mp())
	default:
		t.Fatalf("unsupported constant prefix %T", prefix)
	}
	require.NoError(t, err)
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
	require.NoError(t, vector.AppendFixedList(bat.Vecs[1], keys, nil, tc.proc.Mp()))
	bat.SetRowCount(len(keys))
	return bat
}

func topConstantPrefixValue(typ types.Type, low bool) any {
	if typ.Oid == types.T_varchar {
		if low {
			return "a"
		}
		return "b"
	}
	if low {
		return int64(0)
	}
	return int64(1)
}

func TestTopConstantOrderPrefixComparator(t *testing.T) {
	typ := types.T_varchar.ToType()
	tc := newTopConstantPrefixCase(t, typ, 1)
	t.Cleanup(func() {
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})
	require.NoError(t, tc.arg.Prepare(tc.proc))
	build := func(prefix string, keys []int64) {
		bat := newTopConstantPrefixBatch(t, tc, typ, prefix, keys)
		defer bat.Clean(tc.proc.Mp())
		require.NoError(t, tc.arg.ctr.build(tc.arg, bat, tc.proc, tc.arg.OpAnalyzer))
	}

	build("same", []int64{2, 1, 3})
	require.Equal(t, 1, tc.arg.ctr.cmpsStart)
	require.Len(t, tc.arg.ctr.cmps, 2)

	calls := 0
	compare := tc.arg.ctr.cmps[0]
	tc.arg.ctr.cmps[0] = func(a vector.SQLColumn, i int64, b vector.SQLColumn, j int64) int {
		calls++
		return compare(a, i, b, j)
	}
	build("same", []int64{4, 0, 5})
	require.Equal(t, 1, tc.arg.ctr.cmpsStart)
	// One comparison against retained row zero proves the whole second batch.
	// No candidate-row comparison visits the long string prefix.
	require.Equal(t, 1, calls)

	build("different", []int64{6, 7})
	require.Zero(t, tc.arg.ctr.cmpsStart)
	require.Greater(t, calls, 2)

	// Returning to the original value cannot restore the prefix: retained rows
	// now include the different value and every comparison uses the full keys.
	calls = 0
	build("same", []int64{8, 9})
	require.Zero(t, tc.arg.ctr.cmpsStart)
	require.Positive(t, calls)

	tc.arg.Reset(tc.proc, false, nil)
	require.Zero(t, tc.arg.ctr.cmpsStart)
	require.NoError(t, tc.arg.Prepare(tc.proc))
	build("reused", []int64{2, 1})
	require.Equal(t, 1, tc.arg.ctr.cmpsStart)

	// A volatile expression can produce a flat batch after a constant one.
	// The new batch must restore the full comparator before any row is read.
	bat := newTopConstantPrefixBatch(t, tc, typ, "reused", []int64{3, 0})
	defer bat.Clean(tc.proc.Mp())
	bat.Vecs[0].Free(tc.proc.Mp())
	bat.Vecs[0] = vector.NewVec(typ, tc.proc.Mp())
	for range bat.RowCount() {
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte("reused"), false, tc.proc.Mp()))
	}
	require.NoError(t, tc.arg.ctr.build(tc.arg, bat, tc.proc, tc.arg.OpAnalyzer))
	require.Zero(t, tc.arg.ctr.cmpsStart)
}

func TestTopConstantOrderPrefixChangingBatchesAndModes(t *testing.T) {
	for _, mode := range []string{"fixed", "resident", "spill", "migrate"} {
		t.Run(mode, func(t *testing.T) {
			typ := types.T_varchar.ToType()
			if mode == "fixed" {
				typ = types.T_int64.ToType()
			}
			tc := newTopConstantPrefixCase(t, typ, 3)
			t.Cleanup(func() {
				tc.arg.Free(tc.proc, false, nil)
				tc.proc.Free()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})
			for generation := range 2 {
				func() {
					require.NoError(t, tc.arg.Prepare(tc.proc))
					switch mode {
					case "spill":
						tc.arg.ctr.spilling = true
					case "migrate":
						tc.arg.ctr.residentByteLimit = 1
					}
					lowFirst := generation == 1
					firstLow := topConstantPrefixValue(typ, lowFirst)
					laterLow := topConstantPrefixValue(typ, !lowFirst)
					batches := []*batch.Batch{
						newTopConstantPrefixBatch(t, tc, typ, firstLow, []int64{1, 4}),
						newTopConstantPrefixBatch(t, tc, typ, laterLow, []int64{5, 2}),
						newTopConstantPrefixBatch(t, tc, typ, laterLow, []int64{0, 3}),
					}
					child := resetChildren(tc.arg, batches)
					defer child.Free(tc.proc, false, nil)
					defer tc.arg.Reset(tc.proc, false, nil)

					var got []int64
					for {
						result, err := vm.Exec(tc.arg, tc.proc)
						require.NoError(t, err)
						if result.Batch == nil {
							break
						}
						got = append(got, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[1])...)
					}
					if generation == 0 {
						require.Equal(t, []int64{0, 2, 3}, got)
					} else {
						require.Equal(t, []int64{1, 4, 0}, got)
					}
					require.Zero(t, tc.arg.ctr.cmpsStart)
					require.Equal(t, mode == "spill" || mode == "migrate", tc.arg.ctr.spilling)
				}()
			}
		})
	}
}

func TestTopConstantOrderPrefixNullAndNonTransitiveKeys(t *testing.T) {
	for _, test := range []struct {
		typ  types.Type
		want int
	}{
		{typ: types.T_varchar.ToType(), want: 1},
		{typ: types.T_json.ToType(), want: 0},
		{typ: types.T_array_float64.ToType(), want: 0},
	} {
		t.Run(test.typ.Oid.String(), func(t *testing.T) {
			tc := newTopConstantPrefixCase(t, test.typ, 1)
			tc.arg.Fs[0].Flag = plan.OrderBySpec_DESC | plan.OrderBySpec_NULLS_LAST
			t.Cleanup(func() {
				tc.arg.Free(tc.proc, false, nil)
				tc.proc.Free()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})
			require.NoError(t, tc.arg.Prepare(tc.proc))
			bat := newTopConstantPrefixBatch(t, tc, test.typ, nil, []int64{2, 1})
			defer bat.Clean(tc.proc.Mp())
			require.NoError(t, tc.arg.ctr.build(tc.arg, bat, tc.proc, tc.arg.OpAnalyzer))
			require.Equal(t, test.want, tc.arg.ctr.cmpsStart)
		})
	}
}

func requireTopActiveComparatorMatchesFull(t *testing.T, tc testCase, rows int) {
	t.Helper()
	ctr := &tc.arg.ctr
	require.Positive(t, ctr.bat.RowCount())
	for row := 0; row < rows; row++ {
		for retained := 0; retained < ctr.bat.RowCount(); retained++ {
			want := ctr.cmps.Compare(ctr.inputKeys, int64(row), ctr.retainedKeys, int64(retained))
			got := ctr.compareInput(int64(row), int64(retained))
			require.Equal(t, want, got, "input row %d, retained row %d", row, retained)
		}
	}
}

func TestTopConstantOrderPrefixPartialShorteningAndCollation(t *testing.T) {
	t.Run("partial shortening", func(t *testing.T) {
		typ := types.T_varchar.ToType()
		tc := newTestCase(t, mpool.MustNewZero(), []types.Type{typ, typ, types.T_int64.ToType()}, 2,
			[]*plan.OrderBySpec{
				{Expr: newTypedVarcharExpression(0)},
				{Expr: newTypedVarcharExpression(1)},
				{Expr: newTypedInt64Expression(2)},
			})
		tc.arg.OrderedOutput = true
		t.Cleanup(func() {
			tc.arg.Free(tc.proc, false, nil)
			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
		require.NoError(t, tc.arg.Prepare(tc.proc))

		build := func(first, second string, keys []int64, wantStart int) {
			bat := batch.NewWithSize(3)
			defer bat.Clean(tc.proc.Mp())
			var err error
			bat.Vecs[0], err = vector.NewConstBytes(typ, []byte(first), len(keys), tc.proc.Mp())
			require.NoError(t, err)
			bat.Vecs[1], err = vector.NewConstBytes(typ, []byte(second), len(keys), tc.proc.Mp())
			require.NoError(t, err)
			bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
			require.NoError(t, vector.AppendFixedList(bat.Vecs[2], keys, nil, tc.proc.Mp()))
			bat.SetRowCount(len(keys))
			require.NoError(t, tc.arg.ctr.build(tc.arg, bat, tc.proc, tc.arg.OpAnalyzer))
			require.Equal(t, wantStart, tc.arg.ctr.cmpsStart)
			requireTopActiveComparatorMatchesFull(t, tc, len(keys))
		}

		build("a", "x", []int64{3, 1}, 2)
		build("a", "y", []int64{2, 0}, 1)
		build("b", "y", []int64{4, 5}, 0)
	})

	t.Run("collation equivalent", func(t *testing.T) {
		typ := types.T_varchar.ToType()
		tc := newTopConstantPrefixCase(t, typ, 2)
		t.Cleanup(func() {
			tc.arg.Free(tc.proc, false, nil)
			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
		require.NoError(t, tc.arg.Prepare(tc.proc))

		build := func(prefix string, keys []int64) {
			bat := newTopConstantPrefixBatch(t, tc, typ, prefix, keys)
			defer bat.Clean(tc.proc.Mp())
			require.NoError(t, tc.arg.ctr.build(tc.arg, bat, tc.proc, tc.arg.OpAnalyzer))
			requireTopActiveComparatorMatchesFull(t, tc, len(keys))
		}

		build("Fixed", []int64{2, 1})
		require.Equal(t, 1, tc.arg.ctr.cmpsStart)
		// These bytes differ, but the varchar collation compares them equally.
		build("fixed", []int64{3, 0})
		require.Equal(t, 1, tc.arg.ctr.cmpsStart)
	})
}

func TestTopConstantOrderPrefixKeepsLastComparator(t *testing.T) {
	t.Run("all constant", func(t *testing.T) {
		typ := types.T_varchar.ToType()
		tc := newTopConstantPrefixCase(t, typ, 1)
		t.Cleanup(func() {
			tc.arg.Free(tc.proc, false, nil)
			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
		require.NoError(t, tc.arg.Prepare(tc.proc))
		bat := newTopConstantPrefixBatch(t, tc, typ, "same", []int64{2, 1})
		defer bat.Clean(tc.proc.Mp())
		second, err := vector.NewConstFixed(types.T_int64.ToType(), int64(7), bat.RowCount(), tc.proc.Mp())
		require.NoError(t, err)
		bat.Vecs[1].Free(tc.proc.Mp())
		bat.Vecs[1] = second
		require.NoError(t, tc.arg.ctr.build(tc.arg, bat, tc.proc, tc.arg.OpAnalyzer))
		require.Equal(t, 1, tc.arg.ctr.cmpsStart)
		require.Len(t, tc.arg.ctr.cmps, 2)
	})

	t.Run("single key", func(t *testing.T) {
		typ := types.T_varchar.ToType()
		expr := newTypedVarcharExpression(0)
		tc := newTestCase(t, mpool.MustNewZero(), []types.Type{typ}, 1,
			[]*plan.OrderBySpec{{Expr: expr}})
		t.Cleanup(func() {
			tc.arg.Free(tc.proc, false, nil)
			tc.proc.Free()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
		require.NoError(t, tc.arg.Prepare(tc.proc))
		bat := batch.NewWithSize(1)
		defer bat.Clean(tc.proc.Mp())
		var err error
		bat.Vecs[0], err = vector.NewConstBytes(typ, []byte("same"), 2, tc.proc.Mp())
		require.NoError(t, err)
		bat.SetRowCount(2)
		require.NoError(t, tc.arg.ctr.build(tc.arg, bat, tc.proc, tc.arg.OpAnalyzer))
		require.Zero(t, tc.arg.ctr.cmpsStart)
	})
}
