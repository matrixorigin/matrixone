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
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// dictBenchString is value v of a string column of typ: "" or one or two
// bytes for a column of width 2, "Brand#v" otherwise.
func dictBenchString(typ types.Type, v int) string {
	switch {
	case typ.Width != 2:
		return fmt.Sprintf("Brand#%d", v)
	case v == 0:
		return ""
	}
	return strconv.FormatInt(int64(v), 36)
}

// dictBenchBatch returns rows rows of ndv values as a FLAT and as a DICT
// column of typ, a string type or BIGINT; every value is used.
func dictBenchBatch(t testing.TB, proc *process.Process, typ types.Type, rows, ndv int) (flat, coded *batch.Batch) {
	t.Helper()
	mp := proc.Mp()
	r := rand.New(rand.NewSource(int64(rows*1000 + ndv)))
	flat, coded = batch.NewWithSize(1), batch.NewWithSize(1)
	flat.Vecs[0], coded.Vecs[0] = vector.NewVec(typ, mp), vector.NewVec(typ, mp)
	for i := 0; i < rows; i++ {
		v := i
		if i >= ndv {
			v = r.Intn(ndv)
		}
		if typ.IsVarlen() {
			require.NoError(t, vector.AppendBytes(flat.Vecs[0], []byte(dictBenchString(typ, v)), false, mp))
		} else {
			require.NoError(t, vector.AppendFixed(flat.Vecs[0], int64(v), false, mp))
		}
	}
	ok, err := vector.EncodeDict(coded.Vecs[0], flat.Vecs[0], mp)
	require.NoError(t, err)
	require.True(t, ok)
	flat.SetRowCount(rows)
	coded.SetRowCount(rows)
	return flat, coded
}

// dictBenchFewRows keeps rows of the 8192 rows of ndv values as a scan that
// drops the others does: their codes and the whole dictionary.
func dictBenchFewRows(t testing.TB, proc *process.Process, typ types.Type, rows, ndv int) (flat, coded *batch.Batch) {
	t.Helper()
	mp := proc.Mp()
	allFlat, allCoded := dictBenchBatch(t, proc, typ, 8192, ndv)
	defer func() { allFlat.Clean(mp); allCoded.Clean(mp) }()
	var keep bitmap.Bitmap
	require.NoError(t, keep.InitWithSize(8192, mp))
	defer keep.Free()
	for i := range rows {
		keep.Add(uint64(i * (8192 / rows)))
	}
	flat, coded = batch.NewWithSize(1), batch.NewWithSize(1)
	flat.Vecs[0], coded.Vecs[0] = vector.NewVec(typ, mp), vector.NewVec(typ, mp)
	require.NoError(t, flat.Vecs[0].UnionByMask(allFlat.Vecs[0], &keep, mp))
	ok, err := vector.CopyDictByMask(coded.Vecs[0], allCoded.Vecs[0], &keep, mp)
	require.NoError(t, err)
	require.True(t, ok)
	flat.SetRowCount(rows)
	coded.SetRowCount(rows)
	return flat, coded
}

// TestBoolOnDictMatchesFlat: a condition on a DICT column gives each row the
// result of its entry, for one to many entries, when some entries are not
// used, and when some results are NULL.
func TestBoolOnDictMatchesFlat(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	mp := proc.Mp()
	i64 := types.T_int64.ToType()
	for _, ndv := range []int{1, 2, 63, 64, 65, 160} {
		for _, skip := range []int{0, 1, 3} {
			t.Run(fmt.Sprintf("ndv=%d skip=%d", ndv, skip), func(t *testing.T) {
				flat, coded := dictBenchBatch(t, proc, i64, 8192, ndv)
				defer func() { flat.Clean(mp); coded.Clean(mp) }()
				if skip > 0 && ndv > skip {
					// Drop the rows of every skip-th value; its entry stays.
					var keep bitmap.Bitmap
					require.NoError(t, keep.InitWithSize(8192, mp))
					defer keep.Free()
					for i, v := range vector.MustFixedColNoTypeCheck[int64](flat.Vecs[0]) {
						if v%int64(skip+1) != 0 {
							keep.Add(uint64(i))
						}
					}
					f, c := vector.NewVec(i64, mp), vector.NewVec(i64, mp)
					require.NoError(t, f.UnionByMask(flat.Vecs[0], &keep, mp))
					ok, err := vector.CopyDictByMask(c, coded.Vecs[0], &keep, mp)
					require.NoError(t, err)
					require.True(t, ok)
					flat.Vecs[0].Free(mp)
					coded.Vecs[0].Free(mp)
					flat.Vecs[0], coded.Vecs[0] = f, c
					flat.SetRowCount(f.Length())
					coded.SetRowCount(c.Length())
				}
				for name, expr := range map[string]*plan.Expr{
					"equal":   bindTestFunction(t, proc, "=", dictEvalCol(0, i64), dictEvalI64(1)),
					"less":    bindTestFunction(t, proc, "<", dictEvalCol(0, i64), dictEvalI64(int64(ndv/2))),
					"between": bindTestFunction(t, proc, "between", dictEvalCol(0, i64), dictEvalI64(1), dictEvalI64(40)),
					// x % 0 is NULL in a query: a NULL result per entry.
					"null": bindTestFunction(t, proc, "=", bindTestFunction(t, proc, "%", dictEvalI64(7), dictEvalCol(0, i64)), dictEvalI64(1)),
				} {
					fx, err := NewExpressionExecutor(proc, expr)
					require.NoError(t, err)
					dx, err := NewExpressionExecutor(proc, expr)
					require.NoError(t, err)
					for range 2 {
						want, err := fx.Eval(proc, []*batch.Batch{flat}, nil)
						require.NoError(t, err, name)
						got, err := dx.Eval(proc, []*batch.Batch{coded}, nil)
						require.NoError(t, err, name)
						requireSameRows(t, want, got, name)
						require.True(t, coded.Vecs[0].IsDict(), name)
					}
					fx.Free()
					dx.Free()
				}
			})
		}
	}
}

// TestBoolOnDictSizesAndShortStrings: the same around the batch size at which
// the marking of used entries changes, and for short and empty strings.
func TestBoolOnDictSizesAndShortStrings(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(proc.Free)
	for _, typ := range []types.Type{types.New(types.T_varchar, 2, 0), types.New(types.T_char, 2, 0), types.New(types.T_char, 10, 0)} {
		for _, rows := range []int{1, 2, 64, 1024, 4095, 4096, 4097, 8192} {
			for _, ndv := range []int{1, 2, 160} {
				build := dictBenchBatch
				if ndv > vector.DictEntryLimit(rows) {
					build = dictBenchFewRows
				}
				flat, coded := build(t, proc, typ, rows, ndv)
				for _, value := range []int{0, 1} {
					for _, op := range []string{"=", "<>", "<"} {
						name := fmt.Sprintf("%s rows=%d ndv=%d %s %d", typ.String(), rows, ndv, op, value)
						expr := bindTestFunction(t, proc, op, dictEvalCol(0, typ), dictEvalStr(dictBenchString(typ, value)))
						fx, err := NewExpressionExecutor(proc, expr)
						require.NoError(t, err)
						dx, err := NewExpressionExecutor(proc, expr)
						require.NoError(t, err)
						want, err := fx.Eval(proc, []*batch.Batch{flat}, nil)
						require.NoError(t, err, name)
						got, err := dx.Eval(proc, []*batch.Batch{coded}, nil)
						require.NoError(t, err, name)
						requireSameRows(t, want, got, name)
						fx.Free()
						dx.Free()
					}
				}
				flat.Clean(proc.Mp())
				coded.Clean(proc.Mp())
			}
		}
	}
}

// BenchmarkEvalOnDict evaluates conditions and value expressions over a DICT
// column.
func BenchmarkEvalOnDict(b *testing.B) {
	proc := testutil.NewProcess(b)
	defer proc.Free()
	i64, char, short := types.T_int64.ToType(), types.New(types.T_char, 10, 0), types.New(types.T_varchar, 2, 0)
	for _, shape := range []struct{ rows, ndv int }{
		{1, 160}, {8, 160}, {64, 160}, {64, 2}, {256, 160}, {64, 1}, {256, 5}, {1023, 20}, {1024, 20}, {1024, 160}, {4095, 2}, {4096, 2}, {4095, 20}, {4096, 20}, {4095, 80}, {4096, 80}, {8192, 2}, {8192, 50}, {8192, 160},
	} {
		for _, kind := range []string{"int =", "char =", "short =", "int +", "length"} {
			b.Run(fmt.Sprintf("%s/rows=%d/ndv=%d", kind, shape.rows, shape.ndv), func(b *testing.B) {
				typ, expr := i64, (*plan.Expr)(nil)
				switch kind {
				case "int =":
					expr = bindTestFunction(b, proc, "=", dictEvalCol(0, i64), dictEvalI64(15))
				case "int +":
					expr = bindTestFunction(b, proc, "+", dictEvalCol(0, i64), dictEvalI64(15))
				case "char =":
					typ, expr = char, bindTestFunction(b, proc, "=", dictEvalCol(0, char), dictEvalStr("Brand#1"))
				case "short =":
					typ, expr = short, bindTestFunction(b, proc, "=", dictEvalCol(0, short), dictEvalStr("1"))
				case "length":
					typ, expr = char, bindTestFunction(b, proc, "length", dictEvalCol(0, char))
				}
				build := dictBenchBatch
				if shape.ndv > vector.DictEntryLimit(shape.rows) {
					build = dictBenchFewRows
				}
				flat, coded := build(b, proc, typ, shape.rows, shape.ndv)
				defer func() { flat.Clean(proc.Mp()); coded.Clean(proc.Mp()) }()
				ex, err := NewExpressionExecutor(proc, expr)
				require.NoError(b, err)
				defer ex.Free()
				input := []*batch.Batch{coded}
				b.ResetTimer()
				for range b.N {
					if _, err = ex.Eval(proc, input, nil); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
