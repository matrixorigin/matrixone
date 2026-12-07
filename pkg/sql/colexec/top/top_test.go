// Copyright 2021 Matrix Origin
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
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	Rows          = 10     // default rows
	BenchmarkRows = 100000 // default rows for benchmark
)

// add unit tests for cases
type testCase struct {
	arg   *Top
	types []types.Type
	proc  *process.Process
}

type cancelOnDoneCheckContext struct {
	context.Context
	remaining int
	done      chan struct{}
}

type shortTopSpillWriter struct{}

func (shortTopSpillWriter) Write(value []byte) (int, error) {
	return len(value) - 1, nil
}

func (shortTopSpillWriter) Flush() error { return nil }

func (shortTopSpillWriter) Free() {}

func newCancelOnDoneCheckContext(parent context.Context, checks int) *cancelOnDoneCheckContext {
	return &cancelOnDoneCheckContext{
		Context:   parent,
		remaining: checks,
		done:      make(chan struct{}),
	}
}

func (ctx *cancelOnDoneCheckContext) Done() <-chan struct{} {
	if ctx.remaining > 0 {
		ctx.remaining--
		if ctx.remaining == 0 {
			close(ctx.done)
		}
	}
	return ctx.done
}

func (ctx *cancelOnDoneCheckContext) Err() error {
	select {
	case <-ctx.done:
		return context.Canceled
	default:
		return nil
	}
}

func genTestCases(t *testing.T) []testCase {
	return []testCase{
		newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int8.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}}),
		newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int8.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 2}}),
		newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int8.ToType(), types.T_int64.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: 2}, {Expr: newExpression(1), Flag: 0}}),
	}
}

func TestString(t *testing.T) {
	buf := new(bytes.Buffer)
	for _, tc := range genTestCases(t) {
		tc.arg.String(buf)
	}
}

func TestPrepare(t *testing.T) {
	for _, tc := range genTestCases(t) {
		err := tc.arg.Prepare(tc.proc)
		require.NoError(t, err)
		tc.arg.Free(tc.proc, false, nil)
	}
}

func TestTopPrepareSpillBoundary(t *testing.T) {
	tests := []struct {
		name          string
		limit         int64
		orderedOutput bool
		wantSpill     bool
	}{
		{
			name:  "resident threshold remains resident",
			limit: int64(topSpillThreshold),
		},
		{
			name:          "ordered threshold remains resident",
			limit:         int64(topSpillThreshold),
			orderedOutput: true,
		},
		{
			name:      "above threshold spills",
			limit:     int64(topSpillThreshold + 1),
			wantSpill: true,
		},
		{
			name:          "ordered above threshold spills",
			limit:         int64(topSpillThreshold + 1),
			orderedOutput: true,
			wantSpill:     true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tc := newTestCase(
				t,
				mpool.MustNewZero(),
				[]types.Type{types.T_int64.ToType()},
				test.limit,
				[]*plan.OrderBySpec{{Expr: newExpression(0)}},
			)
			if test.orderedOutput {
				tc.arg.WithOrderedOutput()
			}
			t.Cleanup(func() {
				tc.arg.Free(tc.proc, false, nil)
				tc.proc.Free()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})

			require.NoError(t, tc.arg.Prepare(tc.proc))
			require.Equal(t, test.wantSpill, tc.arg.ctr.spilling)
		})
	}
}

func TestTop(t *testing.T) {
	expected := [][]int8{{0, 0, 1}, {9, 9, 8}, {9, 9, 8}}
	for i, tc := range genTestCases(t) {
		t.Cleanup(func() {
			tc.arg.Free(tc.proc, false, nil)
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
		for range 2 {
			func() {
				bats := []*batch.Batch{
					newBatch(tc.types, tc.proc, Rows),
					newBatch(tc.types, tc.proc, Rows),
					batch.EmptyBatch,
				}
				child := resetChildren(tc.arg, bats)
				defer child.Free(tc.proc, false, nil)
				defer tc.arg.Reset(tc.proc, false, nil)
				require.NoError(t, tc.arg.Prepare(tc.proc))
				result, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				require.NotNil(t, result.Batch)
				require.Equal(t, len(expected[i]), result.Batch.RowCount())
				require.Len(t, result.Batch.Vecs, len(tc.types))
				require.Equal(t, types.T_int8, result.Batch.Vecs[0].GetType().Oid)
				require.Equal(t, expected[i], vector.MustFixedColWithTypeCheck[int8](result.Batch.Vecs[0]))
				if len(tc.types) == 2 {
					expectedSecond := make([]int64, len(expected[i]))
					for j, value := range expected[i] {
						expectedSecond[j] = int64(value)
					}
					require.Equal(t, types.T_int64, result.Batch.Vecs[1].GetType().Oid)
					require.Equal(t, expectedSecond, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))
				}
			}()
		}
	}
}

func TestTopMultiKeyThresholdAndReset(t *testing.T) {
	for _, mode := range []string{"fixed", "resident", "spill", "migrate"} {
		for _, ordered := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/ordered=%t", mode, ordered), func(t *testing.T) {
				first, second := newExpression(0), newExpression(1)
				first.Typ = plan.Type{Id: int32(types.T_int64), NotNullable: true}
				second.Typ = first.Typ
				typs := []types.Type{types.T_int64.ToType(), types.T_int64.ToType()}
				if mode != "fixed" {
					typs = append(typs, types.T_varchar.ToType())
				}
				tc := newTestCase(t, mpool.MustNewZero(), typs, 2,
					[]*plan.OrderBySpec{
						{Expr: first, Flag: plan.OrderBySpec_DESC},
						{Expr: second, Flag: plan.OrderBySpec_DESC},
						{Expr: first},
					})
				tc.arg.TopValueTag = 42
				tc.arg.OrderedOutput = ordered
				tc.proc.SetMessageBoard(message.NewMessageBoard())
				t.Cleanup(func() {
					tc.arg.Free(tc.proc, false, nil)
					tc.proc.Free()
					require.Zero(t, tc.proc.Mp().CurrNB())
				})
				receiver := message.NewMessageReceiver([]int32{42}, message.AddrBroadCastOnCurrentCN(), tc.proc.GetMessageBoard())
				for generation := range 2 {
					func() {
						require.NoError(t, tc.arg.Prepare(tc.proc))
						if mode == "spill" {
							tc.arg.ctr.spilling = true
						}
						if mode == "migrate" {
							tc.arg.ctr.residentByteLimit = 512
						}
						child := colexec.NewMockOperator()
						defer child.Free(tc.proc, false, nil)
						tc.arg.Children = nil
						tc.arg.AppendChild(child)
						base := int64(5 - generation*4)
						for i, row := range [][2]int64{{base, 1}, {base, 2}, {base, 9}, {base + 1, 1}} {
							bat := batch.NewWithSize(len(typs))
							child.WithBatchs([]*batch.Batch{bat})
							for col, value := range row {
								bat.Vecs[col] = vector.NewVec(typs[col], tc.proc.Mp())
								require.NoError(t, vector.AppendFixed(bat.Vecs[col], value, false, tc.proc.Mp()))
							}
							if mode != "fixed" {
								width := 32
								if mode == "migrate" && i == 2 {
									width = 2048
								}
								bat.Vecs[2] = vector.NewVec(typs[2], tc.proc.Mp())
								require.NoError(t, vector.AppendBytes(bat.Vecs[2], bytes.Repeat([]byte("x"), width), false, tc.proc.Mp()))
							}
							bat.SetRowCount(1)
						}
						child.WithBatchCallback(func(i int) {
							msgs, _, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
							require.NoError(t, err)
							if i == 2 {
								require.Len(t, msgs, 1, "满 K 后才可发布阈值")
								zm := msgs[0].(message.TopValueMessage).TopValueZM
								require.Equal(t, base, types.DecodeInt64(zm.GetMaxBuf()))
							} else {
								require.Empty(t, msgs, "K 未满或首键阈值未变时不能发布新阈值")
							}
							if mode == "migrate" && i == 2 {
								require.True(t, tc.arg.ctr.boundedResident)
								require.False(t, tc.arg.ctr.spilling)
							}
							if mode == "migrate" && i == 3 {
								ctr := &tc.arg.ctr
								require.True(t, ctr.spilling)
								require.Positive(t, ctr.spillOffset)
								// The secondary-key replacement happened after migration.
								// The retained batch now holds one column per key.
								require.Len(t, ctr.bat.Vecs, len(ctr.poses))
								require.Equal(t, keyPositions(len(ctr.poses)), ctr.batPoses)
							}
						})
						var keys, secondary []int64
						for {
							result, err := vm.Exec(tc.arg, tc.proc)
							require.NoError(t, err)
							if result.Batch == nil {
								break
							}
							keys = append(keys, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0])...)
							secondary = append(secondary, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[1])...)
						}
						require.Equal(t, []int64{base + 1, base}, keys)
						require.Equal(t, []int64{1, 9}, secondary)
						require.Equal(t, mode == "spill" || mode == "migrate", tc.arg.ctr.spilling)
						tc.arg.Reset(tc.proc, false, nil)
						require.Nil(t, tc.arg.ctr.topValueZM)
					}()
				}
			})
		}
	}
}

func TestTopKeepsColumnLayoutAcrossTypedNullBatches(t *testing.T) {
	for _, test := range []struct {
		name      string
		nullFirst bool
	}{
		{name: "ordinary then typed null"},
		{name: "typed null then ordinary", nullFirst: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			tc := newTestCase(
				t,
				mpool.MustNewZero(),
				[]types.Type{types.T_int64.ToType()},
				2,
				[]*plan.OrderBySpec{{Expr: newTypedInt64Expression(0), Flag: plan.OrderBySpec_DESC}},
			)
			batches := []*batch.Batch{
				newTopInt64Batch(t, tc.proc, test.nullFirst),
				newTopInt64Batch(t, tc.proc, !test.nullFirst),
				batch.EmptyBatch,
			}
			inputVecs := []*vector.Vector{batches[0].Vecs[0], batches[1].Vecs[0]}
			child := resetChildren(tc.arg, batches)
			t.Cleanup(func() {
				child.Free(tc.proc, false, nil)
				tc.arg.Free(tc.proc, false, nil)
				tc.proc.Free()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})

			require.NoError(t, tc.arg.Prepare(tc.proc))
			result, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			require.NotNil(t, result.Batch)
			require.Len(t, result.Batch.Vecs, 1)
			require.Equal(t, 2, result.Batch.RowCount())
			require.Equal(t, types.T_int64, result.Batch.Vecs[0].GetType().Oid)
			require.Equal(t, []int64{2, 0}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))
			require.False(t, result.Batch.Vecs[0].GetNulls().Contains(0))
			require.True(t, result.Batch.Vecs[0].GetNulls().Contains(1))
			for i := range inputVecs {
				require.Same(t, inputVecs[i], batches[i].Vecs[0])
				require.Equal(t, types.T_int64, inputVecs[i].GetType().Oid)
			}
			require.Equal(t, test.nullFirst, inputVecs[0].IsConstNull())
			require.Equal(t, !test.nullFirst, inputVecs[1].IsConstNull())
		})
	}
}

func TestTopTypedNullLayoutK1ReplacementAndEOF(t *testing.T) {
	tc := newTestCase(
		t,
		mpool.MustNewZero(),
		[]types.Type{types.T_int64.ToType()},
		1,
		[]*plan.OrderBySpec{{Expr: newTypedInt64Expression(0), Flag: plan.OrderBySpec_DESC}},
	)
	batches := []*batch.Batch{
		newTopInt64ValueBatch(t, tc.proc, 1, false),
		newTopInt64ValueBatch(t, tc.proc, 0, true),
		newTopInt64ValueBatch(t, tc.proc, 2, false),
		batch.EmptyBatch,
	}
	child := resetChildren(tc.arg, batches)
	t.Cleanup(func() {
		child.Free(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	require.NoError(t, tc.arg.Prepare(tc.proc))
	var got []int64
	for {
		result, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			break
		}
		require.Len(t, result.Batch.Vecs, 1)
		got = append(got, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])...)
	}
	require.Equal(t, []int64{2}, got)
}

func TestTopTypedNullColumnLayoutResetAndReuse(t *testing.T) {
	tc := newTestCase(
		t,
		mpool.MustNewZero(),
		[]types.Type{types.T_int64.ToType()},
		2,
		[]*plan.OrderBySpec{{Expr: newTypedInt64Expression(0), Flag: plan.OrderBySpec_DESC}},
	)
	var child *colexec.MockOperator
	t.Cleanup(func() {
		if child != nil {
			child.Free(tc.proc, false, nil)
		}
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	for _, nullFirst := range []bool{false, true} {
		if child != nil {
			child.Free(tc.proc, false, nil)
			tc.arg.Reset(tc.proc, false, nil)
		}
		batches := []*batch.Batch{
			newTopInt64Batch(t, tc.proc, nullFirst),
			newTopInt64Batch(t, tc.proc, !nullFirst),
			batch.EmptyBatch,
		}
		child = resetChildren(tc.arg, batches)
		require.NoError(t, tc.arg.Prepare(tc.proc))
		result, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		require.NotNil(t, result.Batch)
		require.Len(t, result.Batch.Vecs, 1)
		require.Equal(t, 2, result.Batch.RowCount())
		require.Equal(t, []int64{2, 0}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))
		require.True(t, result.Batch.Vecs[0].GetNulls().Contains(1))
	}
}

func TestTopFreesExecutorsAfterPartialOrderEvalError(t *testing.T) {
	tc := newTestCase(
		t,
		mpool.MustNewZero(),
		[]types.Type{types.T_int64.ToType()},
		2,
		[]*plan.OrderBySpec{
			{Expr: newTypedInt64Expression(0)},
			{Expr: newTypedInt64Expression(0)},
		},
	)
	batches := []*batch.Batch{newTopInt64Batch(t, tc.proc, true), batch.EmptyBatch}
	child := resetChildren(tc.arg, batches)
	t.Cleanup(func() {
		child.Free(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})
	require.NoError(t, tc.arg.Prepare(tc.proc))

	tc.arg.ctr.executorsForOrderColumn[1].Free()
	tc.arg.ctr.executorsForOrderColumn[1] = topErrorExpressionExecutor{err: context.Canceled}
	_, err := vm.Exec(tc.arg, tc.proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, tc.arg.ctr.bat)
	require.Len(t, tc.arg.ctr.poses, 1)
}

type topErrorExpressionExecutor struct{ err error }

func (e topErrorExpressionExecutor) Eval(*process.Process, []*batch.Batch, *bitmap.Bitmap) (*vector.Vector, error) {
	return nil, e.err
}

func (e topErrorExpressionExecutor) EvalWithoutResultReusing(*process.Process, []*batch.Batch, *bitmap.Bitmap) (*vector.Vector, error) {
	return nil, e.err
}

func (topErrorExpressionExecutor) ResetForNextQuery() {}

func (topErrorExpressionExecutor) Free() {}

func (topErrorExpressionExecutor) IsColumnExpr() bool { return false }

func (topErrorExpressionExecutor) TypeName() string { return "top test error" }

func TestTopKeepsTypedNullColumnLayoutForResidentVarlena(t *testing.T) {
	tc := newTestCase(
		t,
		mpool.MustNewZero(),
		[]types.Type{types.T_varchar.ToType()},
		2,
		[]*plan.OrderBySpec{{Expr: newTypedVarcharExpression(0), Flag: plan.OrderBySpec_DESC}},
	)
	tc.arg.ctr.residentByteLimit = 1 << 20
	batches := []*batch.Batch{
		newTopVarcharBatch(t, tc.proc, false),
		newTopVarcharBatch(t, tc.proc, true),
		batch.EmptyBatch,
	}
	inputVecs := []*vector.Vector{batches[0].Vecs[0], batches[1].Vecs[0]}
	child := resetChildren(tc.arg, batches)
	t.Cleanup(func() {
		child.Free(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.False(t, tc.arg.ctr.spilling)
	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Len(t, result.Batch.Vecs, 1)
	require.Equal(t, 2, result.Batch.RowCount())
	require.Equal(t, types.T_varchar, result.Batch.Vecs[0].GetType().Oid)
	require.Equal(t, "b", string(result.Batch.Vecs[0].GetBytesAt(0)))
	require.False(t, result.Batch.Vecs[0].GetNulls().Contains(0))
	require.True(t, result.Batch.Vecs[0].GetNulls().Contains(1))
	require.True(t, tc.arg.ctr.boundedResident)
	for i := range inputVecs {
		require.Same(t, inputVecs[i], batches[i].Vecs[0])
		require.Equal(t, types.T_varchar, inputVecs[i].GetType().Oid)
	}
}

func TestTopKeepsTypedNullColumnLayoutAcrossResidentSpillMigration(t *testing.T) {
	tc := newTestCase(
		t,
		mpool.MustNewZero(),
		[]types.Type{types.T_varchar.ToType()},
		2,
		[]*plan.OrderBySpec{{Expr: newTypedVarcharExpression(0), Flag: plan.OrderBySpec_DESC}},
	)
	// One varchar row fits, while admitting the typed-NULL second row forces
	// the bounded resident heap to migrate to spill.
	tc.arg.ctr.residentByteLimit = 32
	batches := []*batch.Batch{
		newTopVarcharBatch(t, tc.proc, false),
		newTopVarcharBatch(t, tc.proc, true),
		batch.EmptyBatch,
	}
	inputVecs := []*vector.Vector{batches[0].Vecs[0], batches[1].Vecs[0]}
	child := resetChildren(tc.arg, batches)
	t.Cleanup(func() {
		child.Free(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.False(t, tc.arg.ctr.spilling)
	var values []string
	var nulls []bool
	for {
		result, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			break
		}
		require.Len(t, result.Batch.Vecs, 1)
		require.Equal(t, types.T_varchar, result.Batch.Vecs[0].GetType().Oid)
		for row := 0; row < result.Batch.RowCount(); row++ {
			isNull := result.Batch.Vecs[0].GetNulls().Contains(uint64(row))
			nulls = append(nulls, isNull)
			if !isNull {
				values = append(values, string(result.Batch.Vecs[0].GetBytesAt(row)))
			}
		}
	}
	require.True(t, tc.arg.ctr.spilling)
	require.Positive(t, tc.arg.ctr.spillOffset)
	require.Equal(t, []string{"b"}, values)
	require.Equal(t, []bool{false, true}, nulls)
	for i := range inputVecs {
		require.Same(t, inputVecs[i], batches[i].Vecs[0])
		require.Equal(t, types.T_varchar, inputVecs[i].GetType().Oid)
	}
}

func TestTopKeepsColumnAndComputedKeySlotsAcrossTypedNullBatches(t *testing.T) {
	tc := newTestCase(
		t,
		mpool.MustNewZero(),
		[]types.Type{types.T_int64.ToType()},
		2,
		[]*plan.OrderBySpec{{Expr: newTypedInt64Expression(0)}},
	)
	computed, err := plan2.BindFuncExprImplByPlanExpr(
		tc.proc.Ctx,
		"+",
		[]*plan.Expr{newTypedInt64Expression(0), plan2.MakePlan2Int64ConstExprWithType(1)},
	)
	require.NoError(t, err)
	tc.arg.Fs = []*plan.OrderBySpec{
		{Expr: computed, Flag: plan.OrderBySpec_DESC},
		{Expr: newTypedInt64Expression(0)},
	}
	batches := []*batch.Batch{
		newTopInt64Batch(t, tc.proc, false),
		newTopInt64Batch(t, tc.proc, true),
		batch.EmptyBatch,
	}
	child := resetChildren(tc.arg, batches)
	t.Cleanup(func() {
		child.Free(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	require.NoError(t, tc.arg.Prepare(tc.proc))
	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Len(t, result.Batch.Vecs, 1)
	require.Equal(t, 2, result.Batch.RowCount())
	require.Equal(t, []int64{2, 0}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))
	require.True(t, result.Batch.Vecs[0].GetNulls().Contains(1))
}

func TestTopKeepsTypedNullColumnLayoutInSpillMode(t *testing.T) {
	tc := newTestCase(
		t,
		mpool.MustNewZero(),
		[]types.Type{types.T_int64.ToType()},
		int64(topSpillThreshold+1),
		[]*plan.OrderBySpec{{Expr: newTypedInt64Expression(0), Flag: plan.OrderBySpec_DESC}},
	)
	batches := []*batch.Batch{
		newTopInt64Batch(t, tc.proc, false),
		newTopInt64Batch(t, tc.proc, true),
		batch.EmptyBatch,
	}
	child := resetChildren(tc.arg, batches)
	t.Cleanup(func() {
		child.Free(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.True(t, tc.arg.ctr.spilling)
	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Len(t, result.Batch.Vecs, 1)
	require.Equal(t, 2, result.Batch.RowCount())
	require.Equal(t, []int64{2, 0}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))
	require.True(t, result.Batch.Vecs[0].GetNulls().Contains(1))
}

func newTopInt64Batch(t *testing.T, proc *process.Process, null bool) *batch.Batch {
	return newTopInt64ValueBatch(t, proc, 2, null)
}

func newTopInt64ValueBatch(t *testing.T, proc *process.Process, value int64, null bool) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(1)
	var vec *vector.Vector
	if null {
		vec = vector.NewConstNull(types.T_int64.ToType(), 1, proc.Mp())
	} else {
		vec = vector.NewVec(types.T_int64.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixedList(vec, []int64{value}, nil, proc.Mp()))
	}
	bat.Vecs[0] = vec
	bat.SetRowCount(1)
	return bat
}

func newTypedInt64Expression(pos int32) *plan.Expr {
	expr := newExpression(pos)
	expr.Typ = types.T_int64.ToType().PlanType()
	return expr
}

func newTypedVarcharExpression(pos int32) *plan.Expr {
	expr := newExpression(pos)
	expr.Typ = types.T_varchar.ToType().PlanType()
	return expr
}

func newTopVarcharBatch(t *testing.T, proc *process.Process, null bool) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(1)
	if null {
		bat.Vecs[0] = vector.NewConstNull(types.T_varchar.ToType(), 1, proc.Mp())
	} else {
		bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte("b"), false, proc.Mp()))
	}
	bat.SetRowCount(1)
	return bat
}

func TestTopCopiesNullVarlenaRow(t *testing.T) {
	tc := newTestCase(
		t,
		mpool.MustNewZero(),
		[]types.Type{types.T_int64.ToType(), types.T_varchar.ToType()},
		1,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}},
	)
	err := tc.arg.Prepare(tc.proc)
	require.NoError(t, err)

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
	err = vector.AppendFixedList(bat.Vecs[0], []int64{2, 1}, nil, tc.proc.Mp())
	require.NoError(t, err)

	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), tc.proc.Mp())
	err = vector.AppendBytes(bat.Vecs[1], []byte("seed"), false, tc.proc.Mp())
	require.NoError(t, err)
	err = vector.AppendBytes(bat.Vecs[1], nil, true, tc.proc.Mp())
	require.NoError(t, err)
	ws := vector.MustFixedColNoTypeCheck[types.Varlena](bat.Vecs[1])
	ws[1].SetOffsetLen(25, 8)
	bat.SetRowCount(2)

	resetChildren(tc.arg, []*batch.Batch{bat, batch.EmptyBatch})
	result, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, int64(1), vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])[0])
	require.True(t, result.Batch.Vecs[1].GetNulls().Contains(0))

	tc.arg.Free(tc.proc, false, nil)
	tc.arg.GetChildren(0).Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
}

func TestTopOrdersFloatNaNLastAndUsesSecondaryKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		flag plan.OrderBySpec_OrderByFlag
		want []int64
	}{
		{
			name: "ascending",
			want: []int64{10, 20, 1},
		},
		{
			name: "descending",
			flag: plan.OrderBySpec_DESC,
			want: []int64{20, 10, 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testCase := newTestCase(
				t,
				mpool.MustNewZero(),
				[]types.Type{types.T_float64.ToType(), types.T_int64.ToType()},
				3,
				[]*plan.OrderBySpec{
					{Expr: newExpression(0), Flag: tc.flag},
					{Expr: newExpression(1)},
				},
			)
			require.NoError(t, testCase.arg.Prepare(testCase.proc))

			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(types.T_float64.ToType(), testCase.proc.Mp())
			for _, value := range []float64{
				math.Float64frombits(0x7ff8000000000002), 1, -1,
				math.Float64frombits(0x7ff8000000000001),
			} {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, false, testCase.proc.Mp()))
			}
			bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), testCase.proc.Mp())
			require.NoError(t, vector.AppendFixedList(bat.Vecs[1], []int64{2, 20, 10, 1}, nil, testCase.proc.Mp()))
			bat.SetRowCount(4)
			resetChildren(testCase.arg, []*batch.Batch{bat, batch.EmptyBatch})

			result, err := vm.Exec(testCase.arg, testCase.proc)
			require.NoError(t, err)
			require.NotNil(t, result.Batch)
			got := vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1])
			require.Equal(t, tc.want, got)

			testCase.arg.Free(testCase.proc, false, nil)
			testCase.arg.GetChildren(0).Free(testCase.proc, false, nil)
			testCase.proc.Free()
			require.Zero(t, testCase.proc.Mp().CurrNB())
		})
	}
}

func TestTopUniqueOrderPrefixes(t *testing.T) {
	for _, order := range []struct {
		name string
		flag plan.OrderBySpec_OrderByFlag
		want []int64
	}{
		{"ascending", 0, []int64{1, 2, 5, 7, 3, 4, 6, 8}},
		{"descending", plan.OrderBySpec_DESC, []int64{8, 6, 4, 3, 7, 5, 2, 1}},
	} {
		for _, limit := range []int64{3, 6, 9} {
			t.Run(fmt.Sprintf("%s/limit=%d", order.name, limit), func(t *testing.T) {
				mp := mpool.MustNewZero()
				t.Cleanup(func() { mpool.DeleteMPool(mp) })
				tc := newTestCase(t, mp,
					[]types.Type{types.T_int64.ToType(), types.T_int64.ToType()}, limit,
					[]*plan.OrderBySpec{
						{Expr: newExpression(0), Flag: order.flag},
						{Expr: newExpression(1), Flag: order.flag},
					})
				t.Cleanup(func() {
					tc.arg.Free(tc.proc, false, nil)
					if len(tc.arg.Children) > 0 {
						tc.arg.GetChildren(0).Free(tc.proc, false, nil)
					}
					tc.proc.Free()
					require.Zero(t, tc.proc.Mp().CurrNB())
					require.Zero(t, tc.proc.Mp().OnHeapCurrNB())
				})
				require.NoError(t, tc.arg.Prepare(tc.proc))

				bats := []*batch.Batch{batch.NewWithSize(2), batch.NewWithSize(2)}
				resetChildren(tc.arg, bats)
				for i, ids := range [][]int64{{7, 2, 8, 3}, {5, 1, 6, 4}} {
					bat := bats[i]
					bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
					bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
					require.NoError(t, vector.AppendFixedList(bat.Vecs[0], []int64{1, 1, 2, 2}, nil, tc.proc.Mp()))
					require.NoError(t, vector.AppendFixedList(bat.Vecs[1], ids, nil, tc.proc.Mp()))
					bat.SetRowCount(len(ids))
				}

				// 分页边界位于重复首键内部；后到的行必须参与选取。
				// 唯一次级键使不同 K 的结果都是同一个全序的前缀。
				result, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				require.NotNil(t, result.Batch)
				require.Len(t, result.Batch.Vecs, 2)
				want := order.want[:min(int(limit), len(order.want))]
				require.Equal(t, len(want), result.Batch.RowCount())
				require.Equal(t, want, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))
			})
		}
	}
}

func TestTopSpill(t *testing.T) {
	limit := int64(topSpillThreshold + 1000)
	const batchRows = 8192
	for _, config := range []struct {
		name  string
		types []types.Type
		flags []plan.OrderBySpec_OrderByFlag
		desc  bool
	}{
		{"ascending", []types.Type{types.T_int64.ToType()}, []plan.OrderBySpec_OrderByFlag{0}, false},
		{"descending", []types.Type{types.T_int64.ToType()}, []plan.OrderBySpec_OrderByFlag{plan.OrderBySpec_DESC}, true},
		{"multiple_keys", []types.Type{types.T_int64.ToType(), types.T_int32.ToType()}, []plan.OrderBySpec_OrderByFlag{0, plan.OrderBySpec_DESC}, false},
	} {
		t.Run(config.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			t.Cleanup(func() { mpool.DeleteMPool(mp) })
			specs := make([]*plan.OrderBySpec, len(config.flags))
			for column, flag := range config.flags {
				specs[column] = &plan.OrderBySpec{Expr: newExpression(int32(column)), Flag: flag}
			}
			tc := newTestCase(t, mp, config.types, limit, specs)
			t.Cleanup(func() {
				tc.arg.Free(tc.proc, false, nil)
				require.Zero(t, mp.CurrNB())
			})
			for range 2 {
				func() {
					input := []*batch.Batch{
						newBatch(config.types, tc.proc, batchRows),
						newBatch(config.types, tc.proc, batchRows),
						newBatch(config.types, tc.proc, batchRows),
						batch.EmptyBatch,
					}
					child := resetChildren(tc.arg, input)
					defer child.Free(tc.proc, false, nil)
					defer tc.arg.Reset(tc.proc, false, nil)
					require.NoError(t, tc.arg.Prepare(tc.proc))
					require.True(t, tc.arg.ctr.spilling)
					totalRows := 0
					for {
						result, err := vm.Exec(tc.arg, tc.proc)
						require.NoError(t, err)
						if result.Batch == nil || result.Status == vm.ExecStop {
							break
						}
						require.Len(t, result.Batch.Vecs, len(config.types))
						require.Equal(t, types.T_int64, result.Batch.Vecs[0].GetType().Oid)
						keys := vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])
						for row, key := range keys {
							// Three identical 0..8191 inputs contribute three rows per key.
							want := int64((totalRows + row) / 3)
							if config.desc {
								want = batchRows - 1 - want
							}
							require.Equal(t, want, key)
							if len(config.types) == 2 {
								require.Equal(t, types.T_int32, result.Batch.Vecs[1].GetType().Oid)
								require.Equal(t, int32(want), vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[1])[row])
							}
						}
						totalRows += result.Batch.RowCount()
					}
					require.Equal(t, int(limit), totalRows)
				}()
			}
		})
	}
}

func TestTopSpillOutputUsesRowAndByteBounds(t *testing.T) {
	testTopSpillOutputUsesRowAndByteBounds(t, int(topSpillThreshold+1), false)
}

func TestTopOrderedOutputUsesSpillRowAndByteBounds(t *testing.T) {
	testTopSpillOutputUsesRowAndByteBounds(t, 37, true)
}

func TestTopCompatibleVarlenOutputUsesSpillRowAndByteBounds(t *testing.T) {
	testTopSpillOutputUsesRowAndByteBounds(t, 37, false)
}

func TestTopSmallLimitPayloadExceedsAllocationCeiling(t *testing.T) {
	previous := mpool.CapLimit
	mpool.CapLimit = 1 << 20
	t.Cleanup(func() { mpool.CapLimit = previous })
	// Each input and output batch fits, but the 8192 winning payloads do not
	// fit in one vector. This must succeed without an OrderedOutput plan hint.
	testTopSpillOutputUsesRowAndByteBounds(t, 8192, false)
}

func testTopSpillOutputUsesRowAndByteBounds(t *testing.T, limit int, orderedOutput bool) {
	t.Helper()
	const (
		payloadBytes = 200
		batchRows    = 128
		outputBytes  = 8 * 1024
	)
	inputRows := limit + 257
	tc := newTestCase(
		t,
		mpool.MustNewZero(),
		[]types.Type{types.T_int64.ToType(), types.T_varchar.ToType()},
		int64(limit),
		[]*plan.OrderBySpec{{Expr: newExpression(0)}},
	)
	if orderedOutput {
		tc.arg.WithOrderedOutput()
	}
	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.Equal(t, uint64(limit) > topSpillThreshold, tc.arg.ctr.spilling)
	tc.arg.ctr.evalSpillOutputBytes = outputBytes
	// Force actual resident pressure independently of output reconstruction.
	tc.arg.ctr.residentByteLimit = outputBytes / 2

	input := make([]*batch.Batch, 0, (inputRows+batchRows-1)/batchRows+1)
	for highest := inputRows; highest > 0; {
		rows := min(batchRows, highest)
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), tc.proc.Mp())
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), tc.proc.Mp())
		for i := range rows {
			key := int64(highest - i)
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], key, false, tc.proc.Mp()))
			payload := bytes.Repeat([]byte{byte('a' + key%26)}, payloadBytes+int(key%7))
			require.NoError(t, vector.AppendBytes(bat.Vecs[1], payload, false, tc.proc.Mp()))
		}
		bat.SetRowCount(rows)
		input = append(input, bat)
		highest -= rows
	}
	input = append(input, batch.EmptyBatch)
	resetChildren(tc.arg, input)

	got := make([]int64, 0, limit)
	outputBatches := 0
	for {
		result, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			break
		}
		outputBatches++
		require.LessOrEqual(t, uint64(result.Batch.Size()), uint64(outputBytes))
		for _, vec := range result.Batch.Vecs {
			require.Less(t, int64(vec.Allocated()), mpool.MaxAllocationSize())
		}
		keys := vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0])
		got = append(got, keys...)
		for row := range result.Batch.RowCount() {
			require.GreaterOrEqual(t, len(result.Batch.Vecs[1].GetBytesAt(row)), payloadBytes)
		}
	}
	require.Greater(t, outputBatches, 1)
	require.Len(t, got, limit)
	for i, key := range got {
		require.Equal(t, int64(i+1), key)
	}

	tc.arg.Free(tc.proc, false, nil)
	tc.arg.GetChildren(0).Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Zero(t, tc.proc.Mp().CurrNB())
}

func TestTopSpillEvalHonorsCancellationAfterInput(t *testing.T) {
	limit := int64(topSpillThreshold + 1)
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, limit,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}})
	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.True(t, tc.arg.ctr.spilling)

	baseCtx := tc.proc.Ctx
	ctx, cancel := context.WithCancel(tc.proc.Ctx)
	tc.proc.Ctx = ctx
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newBatch(tc.types, tc.proc, 8192),
		newBatch(tc.types, tc.proc, 8192),
		newBatch(tc.types, tc.proc, 8192),
	}).WithEndOfDataCallback(cancel)
	tc.arg.AppendChild(child)

	t.Cleanup(func() {
		tc.proc.Ctx = baseCtx
		tc.arg.Free(tc.proc, false, nil)
		child.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	result, err := vm.Exec(tc.arg, tc.proc)
	require.NotNil(t, tc.arg.ctr.spillFile)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)

	tc.arg.Reset(tc.proc, true, context.Canceled)
	require.Nil(t, tc.arg.ctr.spillFile)
	require.False(t, tc.arg.ctr.spillOrdered)
	child.Free(tc.proc, true, context.Canceled)

	tc.proc.Ctx = baseCtx
	require.NoError(t, tc.arg.Prepare(tc.proc))
	child = colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		newBatch(tc.types, tc.proc, 4),
	})
	tc.arg.Children = nil
	tc.arg.AppendChild(child)

	var outputRows int
	for {
		result, execErr := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, execErr)
		if result.Status == vm.ExecStop || result.Batch == nil {
			break
		}
		outputRows += result.Batch.RowCount()
	}
	require.Equal(t, 4, outputRows)
}

func TestTopSpillWriteHonorsCancellationAfterInputBatch(t *testing.T) {
	limit := int64(topSpillThreshold + 1)
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, limit,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}})
	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.True(t, tc.arg.ctr.spilling)

	baseCtx := tc.proc.Ctx
	ctx, cancel := context.WithCancel(baseCtx)
	tc.proc.Ctx = ctx
	child := colexec.NewMockOperator().
		WithBatchs([]*batch.Batch{newBatch(tc.types, tc.proc, 32)}).
		WithBatchCallback(func(int) { cancel() })
	tc.arg.AppendChild(child)

	t.Cleanup(func() {
		tc.proc.Ctx = baseCtx
		tc.arg.Free(tc.proc, true, context.Canceled)
		child.Free(tc.proc, true, context.Canceled)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	result, err := vm.Exec(tc.arg, tc.proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)
	require.Nil(t, tc.arg.ctr.spillFile)
	require.Zero(t, tc.arg.ctr.spillOffset)
}

func TestTopSpillBatchCancellationBeforeWrite(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	baseCtx := proc.Ctx
	arg := &Top{}
	arg.ctr.n = 1
	src := newBatch([]types.Type{types.T_int64.ToType()}, proc, 32)
	analyzer := process.NewAnalyzer(0, false, false, "top-cancel-write")

	t.Cleanup(func() {
		proc.Ctx = baseCtx
		arg.Free(proc, true, context.Canceled)
		src.Clean(proc.Mp())
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	// The entry check passes. Cancellation is then observed after
	// sizing and file admission but before the first streamed byte.
	proc.Ctx = newCancelOnDoneCheckContext(baseCtx, 2)
	_, err := arg.ctr.spillBatch(src, 0, proc, analyzer)
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, arg.ctr.spillFile)
	info, statErr := arg.ctr.spillFile.Stat()
	require.NoError(t, statErr)
	require.Zero(t, info.Size())
	require.Zero(t, arg.ctr.spillOffset)
}

func TestTopSpillBatchRejectsShortWrite(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &Top{}
	arg.ctr.n = 1
	arg.ctr.spillWriter = shortTopSpillWriter{}
	src := newBatch([]types.Type{types.T_int64.ToType()}, proc, 1)
	_, err := arg.ctr.spillBatch(
		src,
		0,
		proc,
		process.NewAnalyzer(0, false, false, "top-short-write"),
	)
	require.ErrorIs(t, err, io.ErrShortWrite)
	require.Zero(t, arg.ctr.spillOffset)

	arg.Free(proc, true, err)
	src.Clean(proc.Mp())
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestTopSpillBatchCancellationAfterWrite(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	baseCtx := proc.Ctx
	arg := &Top{}
	arg.ctr.n = 1
	src := newBatch([]types.Type{types.T_int64.ToType()}, proc, 32)
	analyzer := process.NewAnalyzer(0, false, false, "top-cancel-after-write")

	t.Cleanup(func() {
		proc.Ctx = baseCtx
		arg.Free(proc, true, context.Canceled)
		src.Clean(proc.Mp())
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	// Entry and pre-write checks pass. The post-encode boundary observes
	// cancellation before a row reference or heap state is published.
	proc.Ctx = newCancelOnDoneCheckContext(baseCtx, 3)
	_, err := arg.ctr.spillBatch(src, 0, proc, analyzer)
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, arg.ctr.spillFile)
	require.Positive(t, arg.ctr.spillOffset)
	require.Empty(t, arg.ctr.rowRefs)
}

func TestTopSpillEvalCancellationCheckpoints(t *testing.T) {
	tests := []struct {
		name          string
		cancelAtCheck int
	}{
		{name: "before evaluation", cancelAtCheck: 1},
		{name: "before spill read", cancelAtCheck: 2},
		{name: "before result publish", cancelAtCheck: 3},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			arg := &Top{}
			arg.ctr.n = 1
			analyzer := process.NewAnalyzer(0, false, false, "top-cancel-eval")
			src := newBatch([]types.Type{types.T_int64.ToType()}, proc, 1)
			record, err := arg.ctr.spillBatch(src, 0, proc, analyzer)
			require.NoError(t, err)
			arg.ctr.sels = []int64{0}
			arg.ctr.rowRefs = []rowRef{{
				offset:      record.offset,
				size:        record.size,
				rowIdx:      0,
				outputBytes: uint64(types.T_int64.ToType().TypeSize()),
			}}
			arg.ctr.spillOrdered = true
			src.Clean(proc.Mp())
			baseCtx := proc.Ctx

			t.Cleanup(func() {
				proc.Ctx = baseCtx
				arg.Free(proc, true, context.Canceled)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})

			proc.Ctx = newCancelOnDoneCheckContext(baseCtx, test.cancelAtCheck)
			var result vm.CallResult
			done, err := arg.ctr.evalSpill(1, 1, proc, &result)
			require.ErrorIs(t, err, context.Canceled)
			require.False(t, done)
			require.Nil(t, result.Batch)
			require.Nil(t, arg.ctr.spillOutBat)
		})
	}
}

func TestTopSpillHeapCancellationCheckpoint(t *testing.T) {
	limit := int64(topSpillThreshold + 1)
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, limit,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}})
	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.True(t, tc.arg.ctr.spilling)

	src := newBatch(tc.types, tc.proc, limit)
	tc.arg.ctr.n = len(src.Vecs)
	require.NoError(t, tc.arg.ctr.build(tc.arg, src, tc.proc, tc.arg.OpAnalyzer))
	src.Clean(tc.proc.Mp())
	require.Greater(t, len(tc.arg.ctr.sels), evalSpillChunkSize)
	originalRefs := len(tc.arg.ctr.sels)
	baseCtx := tc.proc.Ctx

	t.Cleanup(func() {
		tc.proc.Ctx = baseCtx
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})

	// Entry and i=0 pass; cancellation is observed at i=8192 after a
	// partially completed heap-to-order transfer.
	tc.proc.Ctx = newCancelOnDoneCheckContext(baseCtx, 3)
	var result vm.CallResult
	done, err := tc.arg.ctr.evalSpill(uint64(limit), tc.arg.ctr.n, tc.proc, &result)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, done)
	require.Nil(t, result.Batch)
	require.Len(t, tc.arg.ctr.sels, originalRefs-evalSpillChunkSize)
	require.Len(t, tc.arg.ctr.rowRefs, originalRefs)

	tc.arg.Reset(tc.proc, true, context.Canceled)
	require.Nil(t, tc.arg.ctr.spillFile)
	require.False(t, tc.arg.ctr.spillOrdered)
}

func TestTopSpillInsufficientRows(t *testing.T) {
	limit := int64(topSpillThreshold + 1000)
	batchRows := 4096

	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, limit,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}})

	err := tc.arg.Prepare(tc.proc)
	require.NoError(t, err)

	inputBats := []*batch.Batch{
		newBatch(tc.types, tc.proc, int64(batchRows)),
		newBatch(tc.types, tc.proc, int64(batchRows)),
		batch.EmptyBatch,
	}
	resetChildren(tc.arg, inputBats)

	var totalRows int
	for {
		result, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			break
		}
		totalRows += result.Batch.RowCount()
	}
	require.Equal(t, batchRows*2, totalRows)

	tc.arg.Free(tc.proc, false, nil)
	tc.arg.GetChildren(0).Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
}

func TestTopSpillMaxUint64LimitReturnsAllRows(t *testing.T) {
	batchRows := 7
	tc := newTestCase(t, mpool.MustNewZero(), []types.Type{types.T_int64.ToType()}, 1,
		[]*plan.OrderBySpec{{Expr: newExpression(0), Flag: 0}})
	tc.arg.Limit = plan2.MakePlan2Uint64ConstExprWithType(^uint64(0))

	err := tc.arg.Prepare(tc.proc)
	require.NoError(t, err)
	require.True(t, tc.arg.ctr.spilling)

	inputBats := []*batch.Batch{
		newBatch(tc.types, tc.proc, int64(batchRows)),
		batch.EmptyBatch,
	}
	resetChildren(tc.arg, inputBats)

	var totalRows int
	for {
		result, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			break
		}
		totalRows += result.Batch.RowCount()
	}
	require.Equal(t, batchRows, totalRows)

	tc.arg.Free(tc.proc, false, nil)
	tc.arg.GetChildren(0).Free(tc.proc, false, nil)
	tc.proc.Free()
	require.Equal(t, int64(0), tc.proc.Mp().CurrNB())
}

func BenchmarkTop(b *testing.B) {
	tcs := make([]testCase, 0, 2)
	for _, flag := range []plan.OrderBySpec_OrderByFlag{0, 2} {
		mp := mpool.MustNewZero()
		b.Cleanup(func() { mpool.DeleteMPool(mp) })
		tc := newTestCase(b, mp, []types.Type{types.T_int8.ToType()}, 3, []*plan.OrderBySpec{{Expr: newExpression(0), Flag: flag}})
		b.Cleanup(func() {
			tc.arg.Free(tc.proc, false, nil)
			require.Zero(b, tc.proc.Mp().CurrNB())
			require.Zero(b, tc.proc.Mp().OnHeapCurrNB())
		})
		tcs = append(tcs, tc)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for direction, tc := range tcs {
			func() {
				bats := []*batch.Batch{nil, nil, batch.EmptyBatch}
				var child *colexec.MockOperator
				defer func() {
					tc.arg.Reset(tc.proc, false, nil)
					if child == nil {
						for _, bat := range bats {
							if bat != nil && bat != batch.EmptyBatch {
								bat.Clean(tc.proc.Mp())
							}
						}
					} else {
						child.Free(tc.proc, false, nil)
					}
					require.Zero(b, tc.proc.Mp().CurrNB())
					// Reset retains the scalar uint64 LIMIT executor until Free.
					require.Equal(b, int64(8), tc.proc.Mp().OnHeapCurrNB())
				}()
				bats[0] = newBatch(tc.types, tc.proc, BenchmarkRows)
				bats[1] = newBatch(tc.types, tc.proc, BenchmarkRows)
				child = resetChildren(tc.arg, bats)
				require.NoError(b, tc.arg.Prepare(tc.proc))
				var values []int8
				stopped := false
				for calls := 0; calls < 4; calls++ {
					result, err := vm.Exec(tc.arg, tc.proc)
					require.NoError(b, err)
					if result.Batch != nil {
						require.Len(b, result.Batch.Vecs, 1)
						require.Equal(b, types.T_int8, result.Batch.Vecs[0].GetType().Oid)
						require.Zero(b, result.Batch.Vecs[0].GetNulls().Count())
						values = append(values, vector.MustFixedColNoTypeCheck[int8](result.Batch.Vecs[0])...)
					}
					if result.Status == vm.ExecStop {
						stopped = true
						break
					}
				}
				require.True(b, stopped)
				want := []int8{-128, 127}[direction]
				require.Equal(b, []int8{want, want, want}, values)
			}()
		}
	}
}

func newTestCase(t testing.TB, m *mpool.MPool, ts []types.Type, limit int64, fs []*plan.OrderBySpec) testCase {
	return testCase{
		types: ts,
		proc:  testutil.NewProcessWithMPool(t, "", m),
		arg: &Top{
			Fs:    fs,
			Limit: plan2.MakePlan2Uint64ConstExprWithType(uint64(limit)),
		},
	}
}

func newExpression(pos int32) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				ColPos: pos,
			},
		},
		Typ: plan.Type{},
	}
}

// create a new block based on the type information
func newBatch(ts []types.Type, proc *process.Process, rows int64) *batch.Batch {
	return testutil.NewBatch(ts, false, int(rows), proc.Mp())
}

func resetChildren(arg *Top, bats []*batch.Batch) *colexec.MockOperator {
	op := colexec.NewMockOperator().WithBatchs(bats)
	arg.Children = nil
	arg.AppendChild(op)
	return op
}

// A column that is not a key needs no order: GEOMETRY32 payloads and keys work.
func TestTopGeometry32(t *testing.T) {
	typs := []types.Type{types.T_int64.ToType(), types.T_geometry32.ToType()}
	for _, key := range []int32{0, 1} {
		mp := mpool.MustNewZero()
		expr := newExpression(key)
		expr.Typ = plan.Type{Id: int32(typs[key].Oid), NotNullable: true}
		tc := newTestCase(t, mp, typs, 2, []*plan.OrderBySpec{{Expr: expr}})
		child := colexec.NewMockOperator()
		tc.arg.Children = nil
		tc.arg.AppendChild(child)
		for _, row := range []int64{3, 1, 2} {
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(typs[0], tc.proc.Mp())
			bat.Vecs[1] = vector.NewVec(typs[1], tc.proc.Mp())
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], row, false, tc.proc.Mp()))
			require.NoError(t, vector.AppendBytes(bat.Vecs[1], bytes.Repeat([]byte{byte(row)}, 40), false, tc.proc.Mp()))
			bat.SetRowCount(1)
			child.WithBatchs([]*batch.Batch{bat})
		}
		require.NoError(t, tc.arg.Prepare(tc.proc))
		var got []int64
		for {
			result, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			if result.Batch == nil {
				break
			}
			got = append(got, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0])...)
		}
		require.Equal(t, []int64{1, 2}, got)
		tc.arg.Free(tc.proc, false, nil)
		child.Free(tc.proc, false, nil)
		tc.proc.Free()
		require.Zero(t, mp.CurrNB())
	}
}
