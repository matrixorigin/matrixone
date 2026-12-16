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

package table_function

import (
	"context"
	"math"
	"sort"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

var udtfInt = types.T_int64.ToType()

func udtfCol(i int) *plan.Expr {
	return &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int64), Width: 64},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: int32(i)}},
	}
}

func udtfCall(t *testing.T, name string, args ...*plan.Expr) *plan.Expr {
	e, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), name, args)
	require.NoError(t, err)
	return e
}

func udtfLit(v *int64) *plan.Expr {
	l := &plan.Literal{Isnull: v == nil}
	if v != nil {
		l.Value = &plan.Literal_I64Val{I64Val: *v}
	}
	return &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64), Width: 64}, Expr: &plan.Expr_Lit{Lit: l}}
}

func i64(v int64) *int64 { return &v }

// seriesDef is my_series(lo, hi) returning n: the state is (cur, hi), and
// NEXTFUNC is (cur <= hi, cur, cur + 1, hi).
func seriesDef(t *testing.T, strict bool) *plan.UdtfDefinition {
	pt := plan.Type{Id: int32(types.T_int64), Width: 64}
	return &plan.UdtfDefinition{
		Name:       "d.my_series",
		StateTypes: []*plan.Type{&pt, &pt},
		Columns:    []string{"N"},
		Nextfunc: []*plan.Expr{
			udtfCall(t, "<=", udtfCol(0), udtfCol(1)),
			udtfCol(0),
			udtfCall(t, "+", udtfCol(0), udtfLit(i64(1))),
			udtfCol(1),
		},
		NextfuncStrict: strict,
	}
}

// countdownDef is countdown(x) returning n, with INITFUNC abs(x): the state
// is x, and NEXTFUNC is (x > 0, x, x - 1).
func countdownDef(t *testing.T, strict bool) *plan.UdtfDefinition {
	pt := plan.Type{Id: int32(types.T_int64), Width: 64}
	return &plan.UdtfDefinition{
		Name:           "d.countdown",
		StateTypes:     []*plan.Type{&pt},
		Columns:        []string{"n"},
		Initfunc:       []*plan.Expr{udtfCall(t, "abs", udtfCol(0))},
		InitfuncStrict: strict,
		Nextfunc: []*plan.Expr{
			udtfCall(t, ">", udtfCol(0), udtfLit(i64(0))),
			udtfCol(0),
			udtfCall(t, "-", udtfCol(0), udtfLit(i64(1))),
		},
	}
}

func newUdtf(t *testing.T, def *plan.UdtfDefinition, attrs []string, args ...*plan.Expr) *TableFunction {
	param, err := def.Marshal()
	require.NoError(t, err)
	tf := &TableFunction{FuncName: plan2.UdtfFunctionName, Args: args, Attrs: attrs, Params: param}
	for range attrs {
		tf.Rets = append(tf.Rets, &plan.ColDef{Typ: plan.Type{Id: int32(types.T_int64), Width: 64}})
	}
	return tf
}

// drain runs a source table function to its end and returns its rows'
// first column, and the number of batches.
func drain(t *testing.T, tf *TableFunction, proc *process.Process) (rows []int64, count, batches int) {
	for {
		res, err := tf.Call(proc)
		require.NoError(t, err)
		if res.Batch == nil || res.Batch.IsDone() {
			return rows, count, batches
		}
		batches++
		count += res.Batch.RowCount()
		if len(res.Batch.Vecs) > 0 {
			rows = append(rows, vector.MustFixedColWithTypeCheck[int64](res.Batch.Vecs[0])...)
		}
	}
}

func TestUdtfStandalone(t *testing.T) {
	proc := testutil.NewProc(t)
	before := proc.Mp().CurrNB()

	tf := newUdtf(t, seriesDef(t, false), []string{"n"}, udtfLit(i64(1)), udtfLit(i64(3)))
	require.NoError(t, tf.Prepare(proc))
	rows, _, _ := drain(t, tf, proc)
	require.Equal(t, []int64{1, 2, 3}, rows)

	// A rerun of the operator starts over.
	tf.Reset(proc, false, nil)
	require.NoError(t, tf.Prepare(proc))
	rows, _, _ = drain(t, tf, proc)
	require.Equal(t, []int64{1, 2, 3}, rows)
	tf.Free(proc, false, nil)
	require.Equal(t, before, proc.Mp().CurrNB())
}

func TestUdtfManyBatches(t *testing.T) {
	proc := testutil.NewProc(t)
	before := proc.Mp().CurrNB()
	const n = 20000
	tf := newUdtf(t, seriesDef(t, false), []string{"n"}, udtfLit(i64(1)), udtfLit(i64(n)))
	require.NoError(t, tf.Prepare(proc))
	rows, _, batches := drain(t, tf, proc)
	require.Len(t, rows, n)
	require.Equal(t, 3, batches, "an invocation fills a batch before it returns one")
	for i, v := range rows {
		require.Equal(t, int64(i+1), v)
	}
	tf.Free(proc, false, nil)
	require.Equal(t, before, proc.Mp().CurrNB())
}

// The query may read none of the columns (count(*)): the rows still count.
func TestUdtfNoColumns(t *testing.T) {
	proc := testutil.NewProc(t)
	tf := newUdtf(t, seriesDef(t, false), nil, udtfLit(i64(5)), udtfLit(i64(9)))
	require.NoError(t, tf.Prepare(proc))
	_, count, _ := drain(t, tf, proc)
	require.Equal(t, 5, count)
	tf.Free(proc, false, nil)
}

func TestUdtfStrict(t *testing.T) {
	for _, c := range []struct {
		name string
		def  *plan.UdtfDefinition
		args []*plan.Expr
		want []int64
	}{
		// A NULL `more` ends the invocation, strict or not.
		{"series hi NULL", seriesDef(t, false), []*plan.Expr{udtfLit(i64(1)), udtfLit(nil)}, nil},
		{"strict series hi NULL", seriesDef(t, true), []*plan.Expr{udtfLit(i64(1)), udtfLit(nil)}, nil},
		{"countdown", countdownDef(t, true), []*plan.Expr{udtfLit(i64(-3))}, []int64{3, 2, 1}},
		// A strict INITFUNC yields no rows for a NULL argument.
		{"strict countdown NULL", countdownDef(t, true), []*plan.Expr{udtfLit(nil)}, nil},
		{"countdown NULL", countdownDef(t, false), []*plan.Expr{udtfLit(nil)}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			proc := testutil.NewProc(t)
			tf := newUdtf(t, c.def, []string{"n"}, c.args...)
			require.NoError(t, tf.Prepare(proc))
			rows, _, _ := drain(t, tf, proc)
			require.Equal(t, c.want, rows)
			tf.Free(proc, false, nil)
		})
	}
}

// Under APPLY each left row starts an invocation of its own.
func TestUdtfApply(t *testing.T) {
	proc := testutil.NewProc(t)
	before := proc.Mp().CurrNB()
	tf := newUdtf(t, seriesDef(t, false), []string{"n"}, udtfCol(0), udtfCol(1))
	require.NoError(t, tf.ApplyPrepare(proc))

	left := batch.NewWithSize(2)
	left.Vecs[0] = testutil.NewInt64Vector(4, udtfInt, proc.Mp(), false, nil, []int64{1, 5, 7, 2})
	left.Vecs[1] = testutil.NewInt64Vector(4, udtfInt, proc.Mp(), false, []bool{false, false, true, false}, []int64{2, 4, 0, 3})
	left.SetRowCount(4)
	require.NoError(t, tf.ApplyArgsEval(left, proc))
	want := [][]int64{{1, 2}, nil, nil, {2, 3}}
	for i := range want {
		require.NoError(t, tf.ApplyStart(i, proc, tf.OpAnalyzer))
		var got []int64
		for {
			res, err := tf.ApplyCall(proc)
			require.NoError(t, err)
			if res.Batch.IsDone() {
				break
			}
			got = append(got, vector.MustFixedColWithTypeCheck[int64](res.Batch.Vecs[0])...)
		}
		require.Equal(t, want[i], got, "left row %d", i)
	}
	require.NoError(t, tf.ApplyEnd(proc))
	left.Clean(proc.Mp())
	tf.Free(proc, false, nil)
	require.Equal(t, before, proc.Mp().CurrNB())
}

func TestUdtfInvalidDefinition(t *testing.T) {
	proc := testutil.NewProc(t)
	before := proc.Mp().CurrNB()

	def := seriesDef(t, false)
	def.Nextfunc = def.Nextfunc[:3]
	tf := newUdtf(t, def, []string{"n"}, udtfLit(i64(1)), udtfLit(i64(2)))
	require.ErrorContains(t, tf.Prepare(proc), "invalid definition")
	tf.Free(proc, false, nil)

	// A column the definition does not have.
	tf = newUdtf(t, seriesDef(t, false), []string{"m"}, udtfLit(i64(1)), udtfLit(i64(2)))
	require.ErrorContains(t, tf.Prepare(proc), "has no column m")
	tf.Free(proc, false, nil)

	tf = newUdtf(t, seriesDef(t, false), []string{"n"}, udtfLit(i64(1)), udtfLit(i64(2)))
	tf.Params = []byte("not a definition")
	require.Error(t, tf.Prepare(proc))
	tf.Free(proc, false, nil)
	require.Equal(t, before, proc.Mp().CurrNB())
}

// A canceled query stops an invocation between rows.
func TestUdtfCancel(t *testing.T) {
	proc := testutil.NewProc(t)
	ctx, cancel := context.WithCancel(proc.Ctx)
	proc.Ctx = ctx
	tf := newUdtf(t, seriesDef(t, false), []string{"n"}, udtfLit(i64(1)), udtfLit(i64(1<<40)))
	require.NoError(t, tf.Prepare(proc))
	res, err := tf.Call(proc)
	require.NoError(t, err)
	require.Equal(t, 8192, res.Batch.RowCount())
	cancel()
	_, err = tf.Call(proc)
	require.ErrorIs(t, err, context.Canceled)
	tf.Free(proc, true, err)
}

// A LIMIT the planner pushed down stops the NEXTFUNC calls: each row of
// the output is one call, so no batch is filled past the cap.
func TestUdtfLimit(t *testing.T) {
	proc := testutil.NewProc(t)
	before := proc.Mp().CurrNB()
	limit := func(n uint64) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_uint64)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: n}}}}
	}
	for _, c := range []struct {
		limit         uint64
		rows, batches int
	}{{3, 3, 1}, {8192 + 5, 8192 + 5, 2}, {0, 0, 0}} {
		tf := newUdtf(t, seriesDef(t, false), []string{"n"}, udtfLit(i64(1)), udtfLit(i64(1<<62)))
		tf.Limit = limit(c.limit)
		require.NoError(t, tf.Prepare(proc))
		rows, count, batches := drain(t, tf, proc)
		require.Equal(t, c.rows, count, "limit %d", c.limit)
		require.Equal(t, c.batches, batches, "limit %d", c.limit)
		if c.rows > 0 {
			require.Equal(t, int64(c.rows), rows[len(rows)-1])
		}
		// A rerun evaluates the cap again.
		tf.Reset(proc, false, nil)
		require.NoError(t, tf.Prepare(proc))
		_, count, _ = drain(t, tf, proc)
		require.Equal(t, c.rows, count, "rerun, limit %d", c.limit)
		tf.Free(proc, false, nil)
	}
	require.Equal(t, before, proc.Mp().CurrNB())
}

// A batch start runs the invocations of every input row in lockstep. Rows
// with a strict NULL drop out without stopping the others.
func TestUdtfBatchStrict(t *testing.T) {
	type out struct{ src, n int64 }
	for _, c := range []struct {
		name string
		def  *plan.UdtfDefinition
		cols [][]int64
		null [][]bool
		want []out
	}{
		// countdown(x): INITFUNC abs, strict; NEXTFUNC (x > 0, x, x - 1).
		{"strict initfunc", countdownDef(t, true),
			[][]int64{{-3, 0, 2, 1}}, [][]bool{{false, true, false, false}},
			[]out{{0, 1}, {0, 2}, {0, 3}, {2, 1}, {2, 2}, {3, 1}}},
		// series(lo, hi), strict NEXTFUNC: a NULL hi ends that invocation.
		{"strict nextfunc", seriesDef(t, true),
			[][]int64{{1, 5, 7}, {3, 0, 8}}, [][]bool{nil, {false, true, false}},
			[]out{{0, 1}, {0, 2}, {0, 3}, {2, 7}, {2, 8}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			proc := testutil.NewProc(t)
			before := proc.Mp().CurrNB()
			rows := len(c.cols[0])
			var args []*plan.Expr
			left := batch.NewWithSize(len(c.cols))
			for i, col := range c.cols {
				args = append(args, udtfCol(i))
				left.Vecs[i] = testutil.NewInt64Vector(rows, udtfInt, proc.Mp(), false, c.null[i], col)
			}
			left.SetRowCount(rows)
			tf := newUdtf(t, c.def, []string{"n"}, args...)
			require.NoError(t, tf.ApplyPrepare(proc))
			require.True(t, tf.ApplyBatch())
			require.NoError(t, tf.ApplyArgsEval(left, proc))
			require.NoError(t, tf.ApplyBatchStart(left, proc))
			var got []out
			for {
				b, src, err := tf.ApplyBatchCall(proc)
				require.NoError(t, err)
				if b == nil {
					break
				}
				require.Len(t, src, b.RowCount())
				for i, n := range vector.MustFixedColWithTypeCheck[int64](b.Vecs[0]) {
					got = append(got, out{src[i], n})
				}
			}
			// Invocations interleave; each keeps its own order.
			sort.Slice(got, func(i, j int) bool {
				return got[i].src < got[j].src || got[i].src == got[j].src && got[i].n < got[j].n
			})
			require.Equal(t, c.want, got)
			left.Clean(proc.Mp())
			tf.Free(proc, false, nil)
			require.Equal(t, before, proc.Mp().CurrNB())
		})
	}
}

// runUdtfBatch starts series(lo, hi) for the rows of los and his in one
// batch and runs it to its end. It returns the (input row, n) rows, and
// checks that nothing leaks.
func runUdtfBatch(t *testing.T, los, his []int64) ([][2]int64, error) {
	proc := testutil.NewProc(t)
	before := proc.Mp().CurrNB()
	rows := len(los)
	left := batch.NewWithSize(2)
	left.Vecs[0] = testutil.NewInt64Vector(rows, udtfInt, proc.Mp(), false, nil, los)
	left.Vecs[1] = testutil.NewInt64Vector(rows, udtfInt, proc.Mp(), false, nil, his)
	left.SetRowCount(rows)
	tf := newUdtf(t, seriesDef(t, false), []string{"n"}, udtfCol(0), udtfCol(1))
	defer func() {
		left.Clean(proc.Mp())
		tf.Free(proc, false, nil)
		require.Equal(t, before, proc.Mp().CurrNB())
	}()
	require.NoError(t, tf.ApplyPrepare(proc))
	require.True(t, tf.ApplyBatch())
	require.NoError(t, tf.ApplyArgsEval(left, proc))
	require.NoError(t, tf.ApplyBatchStart(left, proc))
	var got [][2]int64
	for {
		b, src, err := tf.ApplyBatchCall(proc)
		if err != nil {
			return nil, err
		}
		if b == nil {
			break
		}
		for i, n := range vector.MustFixedColWithTypeCheck[int64](b.Vecs[0]) {
			got = append(got, [2]int64{src[i], n})
		}
	}
	sort.Slice(got, func(i, j int) bool {
		return got[i][0] < got[j][0] || got[i][0] == got[j][0] && got[i][1] < got[j][1]
	})
	return got, nil
}

// An invocation that ends evaluates neither its row nor its next state, so
// it cannot fail because another invocation of the batch goes on: the
// result of a batch is the results of its rows run alone.
func TestUdtfBatchEndedNotEvaluated(t *testing.T) {
	const top = math.MaxInt64
	// series(top-1, top-1) yields top-1; its next round ends it at cur =
	// top, where cur + 1 would overflow. series(1, 5) still goes on then.
	alone, err := runUdtfBatch(t, []int64{top - 1}, []int64{top - 1})
	require.NoError(t, err)
	require.Equal(t, [][2]int64{{0, top - 1}}, alone)
	other, err := runUdtfBatch(t, []int64{1}, []int64{5})
	require.NoError(t, err)
	require.Len(t, other, 5)

	mixed, err := runUdtfBatch(t, []int64{top - 1, 1}, []int64{top - 1, 5})
	require.NoError(t, err)
	want := [][2]int64{{0, top - 1}}
	for n := int64(1); n <= 5; n++ {
		want = append(want, [2]int64{1, n})
	}
	require.Equal(t, want, mixed)

	// Control: an invocation that goes on at cur = top still evaluates its
	// next state and fails, mixed or alone.
	_, err = runUdtfBatch(t, []int64{top}, []int64{top})
	require.Error(t, err)
	_, err = runUdtfBatch(t, []int64{top, 1}, []int64{top, 5})
	require.Error(t, err)
}
