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

package window

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

var totalDecimal = types.New(types.T_decimal128, 38, 2)

func totalWindow(ids ...int64) *Window {
	arg := &Window{SharedTotal: true}
	for _, id := range ids {
		spec := makeAggWindowSpec("sum")
		spec.GetW().Frame.Type = plan.FrameClause_RANGE
		spec.GetW().Frame.End = &plan.FrameBound{Type: plan.FrameBound_CURRENT_ROW}
		arg.WinSpecList = append(arg.WinSpecList, spec)
		arg.Aggs = append(arg.Aggs, aggexec.MakeAggFunctionExpression(
			id, false, []*plan.Expr{newColExprWithType(0, totalDecimal)}, nil))
	}
	return arg
}

func totalInput(t testing.TB, mp *mpool.MPool, start, rows int) []*batch.Batch {
	var bats []*batch.Batch
	for rows > 0 {
		n := min(rows, colexec.DefaultBatchSize)
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(totalDecimal, mp)
		for i := range n {
			v := start + i
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.Decimal128{B0_63: uint64(v)}, v%7 == 0, mp))
		}
		bat.SetRowCount(n)
		bats = append(bats, bat)
		start, rows = start+n, rows-n
	}
	return bats
}

type totalResult struct {
	rows   int
	values [][]types.Decimal128 // distinct consecutive values of each result
	counts []int64
	err    error
}

// totalSum reads a SUM(DECIMAL128), whose result is a DECIMAL256.
func totalSum(vec *vector.Vector, row int) types.Decimal128 {
	sum := vector.MustFixedColWithTypeCheck[types.Decimal256](vec)[row]
	return types.Decimal128{B0_63: sum.B0_63, B64_127: sum.B64_127}
}

// runTotalWorker drains one worker. Columns: the input, SUM, MAX, COUNT.
func runTotalWorker(arg *Window, proc *process.Process) (res totalResult) {
	if res.err = arg.Prepare(proc); res.err != nil {
		return res
	}
	for {
		result, err := arg.Call(proc)
		if err != nil || result.Batch == nil {
			res.err = err
			return res
		}
		n := result.Batch.RowCount()
		res.rows += n
		for row := range n {
			res.values = append(res.values, []types.Decimal128{
				totalSum(result.Batch.Vecs[1], row),
				vector.GetFixedAtNoTypeCheck[types.Decimal128](result.Batch.Vecs[2], row),
			})
			res.counts = append(res.counts, vector.GetFixedAtNoTypeCheck[int64](result.Batch.Vecs[3], row))
		}
	}
}

func TestSharedTotalMatchesOneWorker(t *testing.T) {
	// Worker 1 has no rows, worker 2 more than one output batch.
	sizes := []int{100, 0, 3*colexec.DefaultBatchSize + 5, 1}
	var sum, count uint64
	total := 0
	for _, n := range sizes {
		total += n
	}
	for v := range total {
		if v%7 != 0 {
			sum, count = sum+uint64(v), count+1
		}
	}
	want := []types.Decimal128{{B0_63: sum}, {B0_63: uint64(total - 1)}}
	require.NotZero(t, (total-1)%7)

	exchange := NewTotalExchange(len(sizes))
	results := make([]totalResult, len(sizes))
	var wg sync.WaitGroup
	start := 0
	for i, n := range sizes {
		mp := mpool.MustNewZero()
		proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
		child := colexec.NewMockOperator().WithBatchs(totalInput(t, mp, start, n))
		start += n
		arg := totalWindow(aggexec.AggIdOfSum, aggexec.AggIdOfMax, aggexec.AggIdOfCountColumn)
		require.True(t, CanShareTotal(arg.WinSpecList, arg.Aggs))
		arg.Total = exchange
		arg.AppendChild(child)
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = runTotalWorker(arg, proc)
		}()
		t.Cleanup(func() {
			arg.Free(proc, false, nil)
			child.Free(proc, false, nil)
			proc.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
	wg.Wait()
	for i, n := range sizes {
		require.NoError(t, results[i].err)
		require.Equal(t, n, results[i].rows)
		for row := range n {
			require.Equal(t, want, results[i].values[row])
			require.Equal(t, int64(count), results[i].counts[row])
		}
	}
}

// A worker that fails or is reset before publishing releases the others.
func TestSharedTotalReleasesWaitingWorkers(t *testing.T) {
	failure := errors.New("worker failed")
	for name, stop := range map[string]func(*Window, *process.Process, context.CancelFunc){
		"failed sibling":   func(w *Window, p *process.Process, _ context.CancelFunc) { w.Reset(p, true, failure) },
		"canceled process": func(_ *Window, _ *process.Process, cancel context.CancelFunc) { cancel() },
	} {
		t.Run(name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			ctx, cancel := context.WithCancel(proc.Ctx)
			defer cancel()
			proc.Ctx = ctx
			exchange := NewTotalExchange(2)
			child := colexec.NewMockOperator().WithBatchs(totalInput(t, mp, 1, 10))
			waiting, sibling := totalWindow(aggexec.AggIdOfSum), totalWindow(aggexec.AggIdOfSum)
			waiting.Total, sibling.Total = exchange, exchange
			waiting.AppendChild(child)
			done := make(chan totalResult, 1)
			go func() { done <- runTotalWorker(waiting, proc) }()
			require.Eventually(t, func() bool {
				exchange.mu.Lock()
				defer exchange.mu.Unlock()
				return len(exchange.partials) == 1
			}, 10*time.Second, time.Millisecond)
			stop(sibling, proc, cancel)
			select {
			case res := <-done:
				require.Error(t, res.err)
				require.Zero(t, res.rows)
			case <-time.After(10 * time.Second):
				t.Fatal("worker still waits for the total")
			}
			waiting.Free(proc, true, failure)
			child.Free(proc, true, failure)
			proc.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

// integerTotalWindow computes MIN and MAX, which have no kernel for a whole
// group, over an INT column.
func integerTotalWindow() *Window {
	arg := totalWindow(aggexec.AggIdOfMin, aggexec.AggIdOfMax)
	for i, id := range []int64{aggexec.AggIdOfMin, aggexec.AggIdOfMax} {
		arg.Aggs[i] = aggexec.MakeAggFunctionExpression(
			id, false, []*plan.Expr{newColExprWithType(0, types.T_int32.ToType())}, nil)
	}
	return arg
}

func integerInput(tb testing.TB, mp *mpool.MPool, values []int32) []*batch.Batch {
	var bats []*batch.Batch
	for start := 0; start < len(values); start += colexec.DefaultBatchSize {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		for _, v := range values[start:min(len(values), start+colexec.DefaultBatchSize)] {
			require.NoError(tb, vector.AppendFixed(bat.Vecs[0], v, v == 0, mp)) // 0 is NULL
		}
		bat.SetRowCount(bat.Vecs[0].Length())
		bats = append(bats, bat)
	}
	return bats
}

// MIN and MAX over several chunks, with the extremes in different workers, in
// the first and last rows and next to a chunk border, and one worker of NULLs.
func TestSharedTotalMinMaxOverSeveralChunks(t *testing.T) {
	const rows = 3*colexec.DefaultBatchSize + 17
	inputs := make([][]int32, 3)
	for i := range inputs {
		inputs[i] = make([]int32, rows)
		if i == 2 {
			continue
		}
		for row := range inputs[i] {
			inputs[i][row] = int32(row%1000 + 10)
		}
	}
	inputs[0][colexec.DefaultBatchSize] = -7
	inputs[0][0] = 5000
	inputs[1][rows-1] = 6000

	exchange := NewTotalExchange(len(inputs))
	var wg sync.WaitGroup
	for _, values := range inputs {
		mp := mpool.MustNewZero()
		proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
		child := colexec.NewMockOperator().WithBatchs(integerInput(t, mp, values))
		arg := integerTotalWindow()
		require.True(t, CanShareTotal(arg.WinSpecList, arg.Aggs))
		arg.Total = exchange
		arg.AppendChild(child)
		wg.Go(func() {
			read, err := 0, arg.Prepare(proc)
			for err == nil {
				result, callErr := arg.Call(proc)
				if err = callErr; err != nil || result.Batch == nil {
					break
				}
				for row := range result.Batch.RowCount() {
					lowest := vector.GetFixedAtNoTypeCheck[int32](result.Batch.Vecs[1], row)
					highest := vector.GetFixedAtNoTypeCheck[int32](result.Batch.Vecs[2], row)
					if lowest != -7 || highest != 6000 {
						t.Errorf("row %d: min %d, max %d", row, lowest, highest)
						return
					}
				}
				read += result.Batch.RowCount()
			}
			if err != nil || read != rows {
				t.Error(read, err)
			}
		})
		t.Cleanup(func() {
			arg.Free(proc, false, nil)
			child.Free(proc, false, nil)
			proc.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
	wg.Wait()
}

// cancelAfterPolls is canceled by the given poll of Done.
type cancelAfterPolls struct {
	context.Context
	polls, limit int
	done         chan struct{}
}

func (c *cancelAfterPolls) Done() <-chan struct{} {
	if c.polls++; c.polls == c.limit {
		close(c.done)
	}
	return c.done
}

func (c *cancelAfterPolls) Err() error {
	if c.polls >= c.limit {
		return context.Canceled
	}
	return nil
}

// A worker notices a cancellation between two of its input batches, and does
// not publish a total of some of them.
func TestSharedTotalCanceledWhileAggregating(t *testing.T) {
	for name, newWindow := range map[string]func() *Window{
		"group kernel":    func() *Window { return totalWindow(aggexec.AggIdOfSum) },
		"no group kernel": integerTotalWindow,
	} {
		t.Run(name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			arg := newWindow()
			arg.Total = NewTotalExchange(1)
			require.NoError(t, arg.Prepare(proc))
			const chunks = 5
			var input []*batch.Batch
			if name == "group kernel" {
				input = totalInput(t, mp, 1, chunks*colexec.DefaultBatchSize)
			} else {
				values := make([]int32, chunks*colexec.DefaultBatchSize)
				for i := range values {
					values[i] = int32(i + 1)
				}
				input = integerInput(t, mp, values)
			}

			ctx := &cancelAfterPolls{Context: proc.Ctx, limit: 3, done: make(chan struct{})}
			parent := proc.Ctx
			proc.Ctx = ctx
			var err error
			added := 0
			for _, bat := range input {
				if err == nil {
					if err = arg.ctr.appendTotalInput(arg, proc, bat); err == nil {
						added++
					}
				}
				bat.Clean(mp)
			}
			require.Error(t, err)
			require.Less(t, added, chunks, "it stops at the batch where it was canceled")
			require.Len(t, arg.ctr.total.chunks, added)
			require.Empty(t, arg.Total.partials)

			proc.Ctx = parent
			arg.Free(proc, true, err)
			proc.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

// The last worker merges. If it fails, the others get its error and not a total.
func TestTotalExchangeFailedMergeReleasesWaitingWorkers(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	failure := errors.New("merge failed")
	exchange := NewTotalExchange(2)
	all, err := exchange.publish([][]byte{{1}})
	require.NoError(t, err)
	require.Nil(t, all)
	all, err = exchange.publish([][]byte{{2}})
	require.NoError(t, err)
	require.Len(t, all, 2)
	_, err = exchange.publish([][]byte{{3}})
	require.ErrorContains(t, err, "more states than workers")
	exchange.abort(failure)
	exchange.finish([][]byte{{4}}) // too late
	totals, err := exchange.wait(proc)
	require.ErrorIs(t, err, failure)
	require.Nil(t, totals)
	_, err = exchange.publish([][]byte{{3}})
	require.ErrorIs(t, err, failure)
}

func TestCanShareTotalRejects(t *testing.T) {
	col := []*plan.Expr{newColExprWithType(0, totalDecimal)}
	float := []*plan.Expr{newColExprWithType(0, types.T_float64.ToType())}
	for name, change := range map[string]func(*Window){
		"partition": func(w *Window) { w.WinSpecList[0].GetW().PartitionBy = col },
		"order":     func(w *Window) { w.WinSpecList[0].GetW().OrderBy = []*plan.OrderBySpec{{Expr: col[0]}} },
		"rows to current": func(w *Window) {
			w.WinSpecList[0].GetW().Frame.Type = plan.FrameClause_ROWS
		},
		"distinct": func(w *Window) {
			w.Aggs[0] = aggexec.MakeAggFunctionExpression(aggexec.AggIdOfSum, true, col, nil)
		},
		"float sum": func(w *Window) {
			w.Aggs[0] = aggexec.MakeAggFunctionExpression(aggexec.AggIdOfSum, false, float, nil)
		},
		"other aggregate": func(w *Window) {
			w.Aggs[0] = aggexec.MakeAggFunctionExpression(aggexec.AggIdOfBitmapOr, false, col, nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := totalWindow(aggexec.AggIdOfSum)
			require.True(t, CanShareTotal(w.WinSpecList, w.Aggs))
			change(w)
			require.False(t, CanShareTotal(w.WinSpecList, w.Aggs))
		})
	}
}

// BenchmarkSharedTotal computes SUM(DECIMAL) OVER (), or MIN and MAX of an INT,
// with one window over all rows, and with ten that each read a tenth of them and
// exchange their totals.
func BenchmarkSharedTotal(b *testing.B) {
	for _, sum := range []bool{true, false} {
		for _, rows := range []int{10, 1000, 100_000, 3_000_000} {
			for _, workers := range []int{1, 10} {
				b.Run(fmt.Sprintf("sum=%v/rows=%d/workers=%d", sum, rows, workers), func(b *testing.B) {
					procs := make([]*process.Process, workers)
					inputs := make([][]*batch.Batch, workers)
					for i := range procs {
						mp := mpool.MustNewZero()
						procs[i] = testutil.NewProcessWithOwnedMPool(b, "", mp)
						if sum {
							inputs[i] = totalInput(b, mp, i*rows/workers, rows/workers)
							continue
						}
						values := make([]int32, rows/workers)
						for row := range values {
							values[row] = int32(row*7919%1_000_003 + 1)
						}
						inputs[i] = integerInput(b, mp, values)
					}
					b.ReportAllocs()
					for b.Loop() {
						exchange := NewTotalExchange(workers)
						var wg sync.WaitGroup
						for i, proc := range procs {
							wg.Go(func() {
								arg := integerTotalWindow()
								if sum {
									arg = totalWindow(aggexec.AggIdOfSum)
								}
								if workers > 1 {
									arg.Total = exchange
								}
								arg.AppendChild(colexec.NewMockOperator().WithBatchs(inputs[i]))
								read, err := 0, arg.Prepare(proc)
								for err == nil {
									result, callErr := arg.Call(proc)
									if err = callErr; err != nil || result.Batch == nil {
										break
									}
									read += result.Batch.RowCount()
								}
								if err != nil || read != rows/workers {
									b.Error(read, err)
								}
								arg.Free(proc, false, nil)
							})
						}
						wg.Wait()
					}
					b.StopTimer()
					for i, proc := range procs {
						for _, bat := range inputs[i] {
							bat.Clean(proc.Mp())
						}
						proc.Free()
					}
				})
			}
		}
	}
}

// A worker emits its input batches in order, each once, with the total, and
// releases each kept copy once the consumer asks for the next batch.
func TestSharedTotalStreamsKeptBatches(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	const rows = 4*colexec.DefaultBatchSize + 3
	input := totalInput(t, mp, 0, rows)
	var sum uint64
	for v := range rows {
		if v%7 != 0 {
			sum += uint64(v)
		}
	}
	child := colexec.NewMockOperator().WithBatchs(input)
	arg := totalWindow(aggexec.AggIdOfSum)
	arg.Total = NewTotalExchange(1)
	arg.AppendChild(child)
	require.NoError(t, arg.Prepare(proc))

	next, batches := 0, 0
	for {
		result, err := arg.Call(proc)
		require.NoError(t, err)
		require.Equal(t, batches, arg.ctr.total.freed, "the batches before the one returned are released")
		if result.Batch == nil {
			break
		}
		batches++
		bat := result.Batch
		require.Len(t, bat.Vecs, 2)
		for row := range bat.RowCount() {
			require.Equal(t, next%7 == 0, bat.Vecs[0].IsNull(uint64(row)))
			if next%7 != 0 {
				require.Equal(t, uint64(next), vector.GetFixedAtNoTypeCheck[types.Decimal128](bat.Vecs[0], row).B0_63)
			}
			require.Equal(t, types.Decimal128{B0_63: sum}, totalSum(bat.Vecs[1], row))
			next++
		}
	}
	require.Equal(t, rows, next)
	require.Equal(t, len(input), batches)

	arg.Free(proc, false, nil)
	child.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, mp.CurrNB())
}

// totalColumnBatch makes a one-column batch of totalDecimal from vec.
func totalColumnBatch(vec *vector.Vector) *batch.Batch {
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(vec.Length())
	return bat
}

func totalFlat(t testing.TB, mp *mpool.MPool, values ...uint64) *batch.Batch {
	vec := vector.NewVec(totalDecimal, mp)
	for _, v := range values {
		require.NoError(t, vector.AppendFixed(vec, types.Decimal128{B0_63: v}, false, mp))
	}
	return totalColumnBatch(vec)
}

// A child may send a CONSTANT column after a FLAT one or the other way round,
// as a spilled LEFT JOIN worker does with its NULL rows. The argument of every
// batch is summed as that batch has it.
func TestSharedTotalArgumentRepresentationChanges(t *testing.T) {
	constNull := func(t testing.TB, mp *mpool.MPool) *batch.Batch {
		return totalColumnBatch(vector.NewConstNull(totalDecimal, 2, mp))
	}
	constThree := func(t testing.TB, mp *mpool.MPool) *batch.Batch {
		vec, err := vector.NewConstFixed(totalDecimal, types.Decimal128{B0_63: 3}, 2, mp)
		require.NoError(t, err)
		return totalColumnBatch(vec)
	}
	flat := func(t testing.TB, mp *mpool.MPool) *batch.Batch { return totalFlat(t, mp, 2, 5) }
	for _, tc := range []struct {
		name  string
		input []func(testing.TB, *mpool.MPool) *batch.Batch
		sum   uint64
	}{
		{"const-null then flat", []func(testing.TB, *mpool.MPool) *batch.Batch{constNull, flat}, 7},
		{"flat then const-null", []func(testing.TB, *mpool.MPool) *batch.Batch{flat, constNull}, 7},
		{"const then flat", []func(testing.TB, *mpool.MPool) *batch.Batch{constThree, flat}, 13},
		{"flat then const then flat", []func(testing.TB, *mpool.MPool) *batch.Batch{flat, constThree, flat}, 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			input := make([]*batch.Batch, 0, len(tc.input))
			rows := 0
			for _, build := range tc.input {
				bat := build(t, mp)
				rows += bat.RowCount()
				input = append(input, bat)
			}
			child := colexec.NewMockOperator().WithBatchs(input)
			arg := totalWindow(aggexec.AggIdOfSum)
			arg.Total = NewTotalExchange(1)
			arg.AppendChild(child)
			require.NoError(t, arg.Prepare(proc))
			got := 0
			for {
				result, err := arg.Call(proc)
				require.NoError(t, err)
				if result.Batch == nil {
					break
				}
				for row := range result.Batch.RowCount() {
					require.Equal(t, types.Decimal128{B0_63: tc.sum}, totalSum(result.Batch.Vecs[1], row))
					got++
				}
			}
			require.Equal(t, rows, got)
			arg.Free(proc, false, nil)
			child.Free(proc, false, nil)
			proc.Free()
			require.Zero(t, mp.CurrNB())
		})
	}
}

// evalAggVector reuses its argument vector across batches only while it is
// FLAT: a union into a kept CONSTANT one would read every row as the first.
func TestEvalAggVectorAfterConstantBatch(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	arg := totalWindow(aggexec.AggIdOfSum)
	require.NoError(t, arg.Prepare(proc))
	constant := totalColumnBatch(vector.NewConstNull(totalDecimal, 2, mp))
	flat := totalFlat(t, mp, 2, 5)
	require.NoError(t, arg.ctr.evalAggVector(constant, proc))
	require.True(t, arg.ctr.aggVecs[0].Vec[0].IsConstNull())
	require.NoError(t, arg.ctr.evalAggVector(flat, proc))
	vec := arg.ctr.aggVecs[0].Vec[0]
	require.False(t, vec.IsConst())
	require.Equal(t, 2, vec.Length())
	require.Equal(t, []types.Decimal128{{B0_63: 2}, {B0_63: 5}}, vector.MustFixedColWithTypeCheck[types.Decimal128](vec))
	require.NoError(t, arg.ctr.evalAggVector(constant, proc))
	require.Equal(t, 2, arg.ctr.aggVecs[0].Vec[0].Length())

	arg.Free(proc, false, nil)
	constant.Clean(mp)
	flat.Clean(mp)
	proc.Free()
	require.Zero(t, mp.CurrNB())
}

// Every kept chunk charges its headers, and the directory its capacity, to the
// statement budget. A rejected chunk keeps and charges nothing, and freeing
// the operator returns the rest.
func TestSharedTotalChargesKeptChunkHeaders(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	arg := totalWindow(aggexec.AggIdOfSum)
	arg.Total = NewTotalExchange(1)
	require.NoError(t, arg.Prepare(proc))
	_, generation := openTightBudget(t, arg, proc, 1<<30)
	ctr := &arg.ctr

	bat := totalFlat(t, mp, 1, 2, 3)
	defer bat.Clean(mp)
	headers := totalChunkHeaders(bat)
	require.NotZero(t, headers)
	for range 3 {
		before := generation.Used()
		require.NoError(t, ctr.appendTotalInput(arg, proc, bat))
		require.GreaterOrEqual(t, generation.Used()-before, headers)
	}
	require.Equal(t, headers, ctr.total.chunkHeaders)
	require.Len(t, ctr.total.chunks, 3)
	require.Equal(t, 4, cap(ctr.total.chunks), "the fourth chunk needs no directory growth")

	// Leave room for everything but the fourth chunk's headers.
	spare := generation.Cap() - generation.Used() - headers + 1
	require.NoError(t, generation.AcquireAllocationCapacity(spare))
	before := generation.Used()
	err := ctr.keepTotalChunk(proc, bat)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	require.Len(t, ctr.total.chunks, 3)
	require.Equal(t, before, generation.Used(), "a rejected chunk holds no charge")
	generation.ReleaseAllocationCapacity(spare)

	require.NoError(t, ctr.keepTotalChunk(proc, bat))
	ctr.freeTotal(proc)
	require.Nil(t, ctr.total.chunks)
	arg.Free(proc, false, nil)
	require.Zero(t, generation.Used())
}
