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
	"math/rand"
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

const dictEvalRows = 4096

func dictEvalCol(pos int32, typ types.Type) *plan.Expr {
	return &plan.Expr{Typ: typ.PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
}

func dictEvalI64(v int64) *plan.Expr {
	return &plan.Expr{Typ: types.T_int64.ToType().PlanType(), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: v}}}}
}

func dictEvalStr(s string) *plan.Expr {
	return &plan.Expr{Typ: types.T_varchar.ToType().PlanType(), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: s}}}}
}

// dictEvalBatches returns a FLAT batch and the same rows with each column
// DICT: col 0 varchar (short and long strings, all numeric), col 1 int64,
// col 2 varchar holding one non-numeric value, only in rows keep leaves out.
func dictEvalBatches(t *testing.T, proc *process.Process, keep *bitmap.Bitmap) (flat, coded *batch.Batch) {
	mp := proc.Mp()
	r := rand.New(rand.NewSource(61))
	strs := []string{"1", "22", "333", strings.Repeat("0", 29) + "4", "-5", "0"}
	full := batch.NewWithSize(3)
	full.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	full.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	full.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
	for i := 0; i < dictEvalRows; i++ {
		require.NoError(t, vector.AppendBytes(full.Vecs[0], []byte(strs[r.Intn(len(strs))]), false, mp))
		require.NoError(t, vector.AppendFixed(full.Vecs[1], int64(r.Intn(9)*1000-4000), false, mp))
		s := fmt.Sprint(r.Intn(7))
		if !keep.Contains(uint64(i)) {
			s = "not a number"
		}
		require.NoError(t, vector.AppendBytes(full.Vecs[2], []byte(s), false, mp))
	}
	full.SetRowCount(dictEvalRows)
	flat, coded = batch.NewWithSize(3), batch.NewWithSize(3)
	for col, v := range full.Vecs {
		dict := vector.NewVec(*v.GetType(), mp)
		ok, err := vector.EncodeDict(dict, v, mp)
		require.NoError(t, err)
		require.True(t, ok)
		// The scan's form: the kept rows' codes and the whole dictionary.
		coded.Vecs[col] = vector.NewVec(*v.GetType(), mp)
		ok, err = vector.CopyDictByMask(coded.Vecs[col], dict, keep, mp)
		require.NoError(t, err)
		require.True(t, ok)
		dict.Free(mp)
		flat.Vecs[col] = vector.NewVec(*v.GetType(), mp)
		require.NoError(t, flat.Vecs[col].UnionByMask(v, keep, mp))
	}
	full.Clean(mp)
	flat.SetRowCount(flat.Vecs[0].Length())
	coded.SetRowCount(coded.Vecs[0].Length())
	return flat, coded
}

func requireSameRows(t *testing.T, want, got *vector.Vector, name string) {
	t.Helper()
	require.Equal(t, want.Length(), got.Length(), name)
	require.Equal(t, want.GetType().Oid, got.GetType().Oid, name)
	for i := 0; i < want.Length(); i++ {
		require.Equal(t, want.IsNull(uint64(i)), got.IsNull(uint64(i)), "%s row %d", name, i)
		if !want.IsNull(uint64(i)) {
			require.Equal(t, want.GetRawBytesAt(i), got.GetRawBytesAt(i), "%s row %d", name, i)
		}
	}
}

// TestEvalOnDictMatchesFlat: a function whose only row-aligned argument is a
// DICT column is evaluated once per entry the rows use and gives the rows
// of the FLAT evaluation, for fixed and varlen results; the column stays
// coded; an entry no row uses is not evaluated; a cast that keeps row-level
// diagnostics, and a function of two columns, read the DICT column row by
// row (the compatibility path, which may flatten it), with the same result.
func TestEvalOnDictMatchesFlat(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	var keep bitmap.Bitmap
	require.NoError(t, keep.InitWithSize(dictEvalRows, proc.Mp()))
	t.Cleanup(keep.Free)
	for i := 0; i < dictEvalRows; i++ {
		if i%13 != 5 {
			keep.Add(uint64(i))
		}
	}
	str, i64 := types.T_varchar.ToType(), types.T_int64.ToType()
	exprs := map[string]struct {
		expr   *plan.Expr
		perRow bool
	}{
		"length": {expr: bindTestFunction(t, proc, "length", dictEvalCol(0, str))},
		"concat": {expr: bindTestFunction(t, proc, "concat", dictEvalCol(0, str), dictEvalStr("-suffix-that-is-long-enough"))},
		"equal":  {expr: bindTestFunction(t, proc, "=", dictEvalCol(0, str), dictEvalStr("22"))},
		"plus":   {expr: bindTestFunction(t, proc, "+", dictEvalCol(1, i64), dictEvalI64(7))},
		"square": {expr: bindTestFunction(t, proc, "*", dictEvalCol(1, i64), dictEvalCol(1, i64))},
		// A string-to-number cast keeps row-level diagnostics: row by row.
		"cast of unused": {expr: bindTestCast(t, proc, 0, dictEvalCol(2, str), i64), perRow: true},
		"length of some": {expr: bindTestFunction(t, proc, "length", dictEvalCol(2, str))},
		"two columns":    {expr: bindTestFunction(t, proc, "+", dictEvalCol(1, i64), bindTestCast(t, proc, 0, dictEvalCol(0, str), i64)), perRow: true},
	}
	for name, tc := range exprs {
		// A row-by-row reader may flatten the columns: fresh ones per case.
		flat, coded := dictEvalBatches(t, proc, &keep)
		for generation := 0; generation < 2; generation++ {
			fx, err := NewExpressionExecutor(proc, tc.expr)
			require.NoError(t, err)
			dx, err := NewExpressionExecutor(proc, tc.expr)
			require.NoError(t, err)
			want, err := fx.Eval(proc, []*batch.Batch{flat}, nil)
			require.NoError(t, err, name)
			got, err := dx.Eval(proc, []*batch.Batch{coded}, nil)
			require.NoError(t, err, name)
			requireSameRows(t, want, got, name)
			if fn, ok := dx.(*FunctionExpressionExecutor); ok && !tc.perRow {
				require.NotNil(t, fn.dictEval.result, "%s is evaluated per entry", name)
				// Column 2's dictionary holds an entry no kept row uses:
				// only the used entries are evaluated.
				require.Equal(t, name == "length of some", fn.dictEval.used != [4]uint64{}, name)
				require.Nil(t, fn.dictEval.entries, name)
			}
			if !tc.perRow {
				for col, v := range coded.Vecs {
					require.True(t, v.IsDict(), "%s: column %d stays coded", name, col)
				}
			}
			dx.ResetForNextQuery()
			fx.Free()
			dx.Free()
		}
		flat.Clean(proc.Mp())
		coded.Clean(proc.Mp())
	}
}

// TestDecimalChainReadsDict: the chain reads DICT leaves through their
// dictionaries, evaluating 1 - l_discount and 1 + l_tax per entry, and gives
// the generic result of the FLAT rows; the leaves stay coded.
func TestDecimalChainReadsDict(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	mp := proc.Mp()
	ex, err := newTestDecimalAggregateExecutor(proc, decimalChargeTestPlan(t, proc))
	require.NoError(t, err)
	t.Cleanup(ex.Free)
	chain, ok := ex.(*decimalChainExecutor)
	require.True(t, ok)
	require.NotNil(t, chain.narrow)

	r := rand.New(rand.NewSource(67))
	const rows = 5*decimalChainRows + 9
	flat, coded := batch.NewWithSize(3), batch.NewWithSize(3)
	t.Cleanup(func() { flat.Clean(mp); coded.Clean(mp) })
	typ := types.New(types.T_decimal64, 15, 2)
	for col := range 3 {
		flat.Vecs[col] = vector.NewVec(typ, mp)
		for row := 0; row < rows; row++ {
			v := int64(r.Intn(10_000_000)) - 5_000_000
			if col > 0 {
				v = int64(r.Intn(11)) // l_discount, l_tax: 0.00 .. 0.10
			}
			require.NoError(t, vector.AppendFixed(flat.Vecs[col], types.Decimal64(v), false, mp))
		}
		coded.Vecs[col] = flat.Vecs[col]
		if col > 0 {
			coded.Vecs[col] = vector.NewVec(typ, mp)
			ok, err := vector.EncodeDict(coded.Vecs[col], flat.Vecs[col], mp)
			require.NoError(t, err)
			require.True(t, ok)
		}
	}
	flat.SetRowCount(rows)
	coded.SetRowCount(rows)
	// coded shares column 0 with flat: free it once (cleanups run last first).
	t.Cleanup(func() { coded.Vecs[0] = nil })

	for generation := 0; generation < 2; generation++ {
		want, err := chain.root.Eval(proc, []*batch.Batch{flat}, nil)
		require.NoError(t, err)
		wantVals := append([]types.Decimal256(nil), vector.MustFixedColNoTypeCheck[types.Decimal256](want)...)
		vals, ok, err := chain.EvalNarrow(proc, []*batch.Batch{coded})
		require.NoError(t, err)
		require.True(t, ok)
		require.Len(t, vals, rows)
		require.True(t, chain.dictProducts)
		for i, v := range vals {
			require.Equal(t, uint64(v), wantVals[i].B0_63)
		}
		got, err := ex.Eval(proc, []*batch.Batch{coded}, nil)
		require.NoError(t, err)
		require.Equal(t, wantVals, vector.MustFixedColNoTypeCheck[types.Decimal256](got))
		require.True(t, coded.Vecs[1].IsDict() && coded.Vecs[2].IsDict(), "the leaves stay coded")
		for i := range chain.nodes {
			require.Nil(t, chain.nodes[i].dictCodes, "per-entry results do not outlive the evaluation")
		}
		// A later batch can change the representation of just one
		// operand. The first product still has a dictionary, but the
		// second transform now needs the ordinary row evaluator.
		mixed := batch.NewWithSize(3)
		mixed.Vecs[0], mixed.Vecs[1], mixed.Vecs[2] = flat.Vecs[0], coded.Vecs[1], flat.Vecs[2]
		mixed.SetRowCount(rows)
		for _, input := range []*batch.Batch{mixed, flat} {
			got, err = ex.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.False(t, chain.dictProducts)
			require.Equal(t, wantVals, vector.MustFixedColNoTypeCheck[types.Decimal256](got))
		}
		ex.ResetForNextQuery()
	}
}

// TestDecimalChainFallbackLeavesDictOnce: a chunk whose exact result does
// not fit int64 takes the declared path, which flattens the DICT leaves in
// place and frees their codes. The chunks after it must not read the codes
// the int64 path borrowed: with freed memory poisoned, the result still
// equals the generic one, and the leaves end FLAT.
func TestDecimalChainFallbackLeavesDictOnce(t *testing.T) {
	mpool.EnableDebugPoisonOnFree()
	t.Cleanup(mpool.DisableDebugPoisonOnFree)
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	mp := proc.Mp()
	ex, err := newTestDecimalAggregateExecutor(proc, decimalChargeTestPlan(t, proc))
	require.NoError(t, err)
	t.Cleanup(ex.Free)
	chain, ok := ex.(*decimalChainExecutor)
	require.True(t, ok)
	require.NotNil(t, chain.narrow)

	for _, overflowRow := range []int{0, 2*decimalChainRows + 7, 5 * decimalChainRows, 5*decimalChainRows + 8} {
		t.Run(fmt.Sprint("overflow at row ", overflowRow), func(t *testing.T) {
			r := rand.New(rand.NewSource(71))
			const rows = 5*decimalChainRows + 9
			typ := types.New(types.T_decimal64, 15, 2)
			flat, coded := batch.NewWithSize(3), batch.NewWithSize(3)
			defer func() { coded.Vecs[0] = nil; flat.Clean(mp); coded.Clean(mp) }()
			for col := range 3 {
				flat.Vecs[col] = vector.NewVec(typ, mp)
				for row := 0; row < rows; row++ {
					v := int64(r.Intn(10_000_000)) - 5_000_000
					if col > 0 {
						v = int64(r.Intn(11))
					}
					if row == overflowRow {
						// 9999999999999.99 * (1 - 0.00) * (1 + 0.10) has a
						// coefficient past int64 at the result's scale.
						v = []int64{999_999_999_999_999, 0, 10}[col]
						if row == rows-1 {
							// Only the first product overflows. The second
							// multiplies it by zero, but replay is still required.
							v = []int64{999_999_999_999_999, -999_999_999_999_999, -100}[col]
						}
					}
					require.NoError(t, vector.AppendFixed(flat.Vecs[col], types.Decimal64(v), false, mp))
				}
				coded.Vecs[col] = flat.Vecs[col]
				if col > 0 {
					coded.Vecs[col] = vector.NewVec(typ, mp)
					ok, err := vector.EncodeDict(coded.Vecs[col], flat.Vecs[col], mp)
					require.NoError(t, err)
					require.True(t, ok)
				}
			}
			flat.SetRowCount(rows)
			coded.SetRowCount(rows)

			want, err := chain.root.Eval(proc, []*batch.Batch{flat}, nil)
			require.NoError(t, err)
			wantVals := append([]types.Decimal256(nil), vector.MustFixedColNoTypeCheck[types.Decimal256](want)...)
			_, ok, err := chain.EvalNarrow(proc, []*batch.Batch{coded})
			require.NoError(t, err)
			require.False(t, ok, "the int64 path refuses the whole input")
			require.True(t, coded.Vecs[1].IsDict() && coded.Vecs[2].IsDict(), "a refused int64 evaluation leaves the leaves coded")
			got, err := ex.Eval(proc, []*batch.Batch{coded}, nil)
			require.NoError(t, err)
			require.Equal(t, wantVals, vector.MustFixedColNoTypeCheck[types.Decimal256](got))
			require.False(t, coded.Vecs[1].IsDict() || coded.Vecs[2].IsDict(), "the declared path reads the leaves FLAT")
			for i := range chain.inputs {
				require.Nil(t, chain.inputs[i].dictCodes)
			}
			for i := range chain.nodes {
				require.Nil(t, chain.nodes[i].dictCodes)
			}
			ex.ResetForNextQuery()
		})
	}
}

// A bare dictionary leaf can be on either side. Different dictionaries
// still require gathering, and a NULL must take the generic evaluator.
func TestDecimalChainDictProduct(t *testing.T) {
	p := testutil.NewProcess(t)
	mp := p.Mp()
	t.Cleanup(func() { require.Zero(t, mp.CurrNB()) })
	typ := types.New(types.T_decimal64, 15, 2)
	expr := bindTestFunction(t, p, "*", dictEvalCol(0, typ), dictEvalCol(1, typ))
	ex, err := newTestDecimalAggregateExecutor(p, expr)
	require.NoError(t, err)
	t.Cleanup(ex.Free)
	chain := ex.(*decimalChainExecutor)
	const n = decimalChainRows + 3
	flat, coded := batch.NewWithSize(2), batch.NewWithSize(2)
	t.Cleanup(func() { flat.Clean(mp); coded.Clean(mp) })
	for col := range 2 {
		flat.Vecs[col] = vector.NewVec(typ, mp)
		coded.Vecs[col] = vector.NewVec(typ, mp)
		for i := range n {
			v := int64(i%(col+3)) - 2
			require.NoError(t, vector.AppendFixed(flat.Vecs[col], types.Decimal64(v), false, mp))
		}
		ok, err := vector.EncodeDict(coded.Vecs[col], flat.Vecs[col], mp)
		require.NoError(t, err)
		require.True(t, ok)
	}
	flat.SetRowCount(n)
	coded.SetRowCount(n)
	for _, side := range []int{0, 1, -1} {
		input := batch.NewWithSize(2)
		copy(input.Vecs, coded.Vecs)
		if side >= 0 {
			input.Vecs[side] = flat.Vecs[side]
		}
		input.SetRowCount(n)
		vals, ok, err := chain.EvalNarrow(p, []*batch.Batch{input})
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, side >= 0, chain.dictProducts)
		require.Len(t, vals, n)
		for i, v := range vals {
			require.Equal(t, int64((i%3-2)*(i%4-2)), v)
		}
	}
	flat.Vecs[1].GetNulls().Add(n - 1)
	input := batch.NewWithSize(2)
	input.Vecs[0], input.Vecs[1] = coded.Vecs[0], flat.Vecs[1]
	input.SetRowCount(n)
	_, ok, err := chain.EvalNarrow(p, []*batch.Batch{input})
	require.NoError(t, err)
	require.False(t, ok)
	out, err := chain.Eval(p, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.True(t, out.IsNull(n-1))
}
