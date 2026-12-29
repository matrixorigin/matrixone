// Copyright 2024 Matrix Origin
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

package group

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/internal/testbatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/projection"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/shuffle"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type groupConcatWarningSession struct {
	total    uint64
	codes    []uint16
	messages []string
}

func (s *groupConcatWarningSession) GetTempTable(string, string) (string, bool) { return "", false }
func (s *groupConcatWarningSession) AddTempTable(string, string, string)        {}
func (s *groupConcatWarningSession) RemoveTempTable(string, string)             {}
func (s *groupConcatWarningSession) RemoveTempTableByRealName(string)           {}
func (s *groupConcatWarningSession) GetSqlModeNoAutoValueOnZero() (bool, bool)  { return false, false }
func (s *groupConcatWarningSession) AppendWarningDiagnostic(code uint16, msg string) {
	s.AppendWarningBatch(1, []uint16{code}, []string{msg})
}
func (s *groupConcatWarningSession) AppendWarningBatch(
	total uint64,
	codes []uint16,
	messages []string,
) {
	s.total += total
	s.codes = append(s.codes, codes...)
	s.messages = append(s.messages, messages...)
}

// mock batch schema: (a int32, b uuid, c varchar, d json, e datetime)
// col 0 = a int32

func colExpr(pos int32, t types.T) *plan.Expr {
	return plan.NewColExpr(plan.Type{Id: int32(t)}, 0, pos, "")
}

func colExprWithType(pos int32, typ types.Type) *plan.Expr {
	return plan.NewColExpr(plan.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale, Charset: uint32(typ.Charset)}, 0, pos, "")
}

func sumAgg(pos int32) aggexec.AggFuncExecExpression {
	e, _ := function.GetFunctionByName(context.Background(), "sum", []types.Type{types.T_int32.ToType()})
	return aggexec.MakeAggFunctionExpression(e.GetEncodedOverloadID(), false, []*plan.Expr{colExpr(pos, types.T_int32)}, nil)
}

func avgAgg(pos int32) aggexec.AggFuncExecExpression {
	e, _ := function.GetFunctionByName(context.Background(), "avg", []types.Type{types.T_int32.ToType()})
	return aggexec.MakeAggFunctionExpression(e.GetEncodedOverloadID(), false, []*plan.Expr{colExpr(pos, types.T_int32)}, nil)
}

func countStarAgg() aggexec.AggFuncExecExpression {
	return aggexec.MakeAggFunctionExpression(aggexec.AggIdOfCountStar, false, []*plan.Expr{colExpr(0, types.T_int32)}, nil)
}

func countDistinctAgg(pos int32) aggexec.AggFuncExecExpression {
	return aggexec.MakeAggFunctionExpression(
		aggexec.AggIdOfCountColumn,
		true,
		[]*plan.Expr{colExpr(pos, types.T_int32)},
		nil,
	)
}

func countStarLiteralAgg() aggexec.AggFuncExecExpression {
	return aggexec.MakeAggFunctionExpression(
		aggexec.AggIdOfCountStar,
		false,
		[]*plan.Expr{plan.NewLiteralExpr(
			plan.Type{Id: int32(types.T_int64), NotNullable: true},
			&plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}},
		)},
		nil,
	)
}

func countPreparedParamAgg() aggexec.AggFuncExecExpression {
	return aggexec.MakeAggFunctionExpression(
		aggexec.AggIdOfCountColumn,
		false,
		[]*plan.Expr{{
			Typ:  plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
		}},
		nil,
	)
}

func minPreparedParamAgg() aggexec.AggFuncExecExpression {
	return aggexec.MakeAggFunctionExpression(
		aggexec.AggIdOfMin,
		false,
		[]*plan.Expr{{
			Typ:  plan.Type{Id: int32(types.T_text)},
			Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
		}},
		nil,
	)
}

func minTextColumnAgg(pos int32) aggexec.AggFuncExecExpression {
	return aggexec.MakeAggFunctionExpression(
		aggexec.AggIdOfMin,
		false,
		[]*plan.Expr{colExpr(pos, types.T_text)},
		nil,
	)
}

func orderedGroupConcatAgg(distinct bool) aggexec.AggFuncExecExpression {
	config := []byte{2}
	config = binary.BigEndian.AppendUint32(config, 1)
	config = binary.BigEndian.AppendUint32(config, 1)
	config = append(config, 1)
	config = binary.BigEndian.AppendUint32(config, 1)
	config = binary.BigEndian.AppendUint32(config, 1)
	config = append(config, '|')
	return aggexec.MakeAggFunctionExpression(
		aggexec.AggIdOfGroupConcat,
		distinct,
		[]*plan.Expr{colExpr(1, types.T_varchar), colExpr(2, types.T_int64)},
		aggexec.EncodeGroupConcatOrderedConfig(config, math.MaxUint64),
	)
}

func orderedPercentileAgg(id int64, valueCol int32, percentile []byte, descending bool) aggexec.AggFuncExecExpression {
	return aggexec.MakeAggFunctionExpression(
		id,
		false,
		[]*plan.Expr{colExpr(valueCol, types.T_int64)},
		aggexec.EncodeOrderedPercentileConfig(percentile, descending),
	)
}

func newGroupOp(proc *process.Process, groupBy []*plan.Expr, aggs []aggexec.AggFuncExecExpression) *Group {
	g := NewArgument()
	g.GroupBy = groupBy
	g.Aggs = aggs
	g.NeedEval = true
	g.OperatorBase = vm.OperatorBase{
		OperatorInfo: vm.OperatorInfo{Idx: 0, IsFirst: false, IsLast: false},
	}
	return g
}

func newMergeGroupOp(aggs []aggexec.AggFuncExecExpression) *MergeGroup {
	mg := NewArgumentMergeGroup()
	mg.Aggs = aggs
	mg.OperatorBase = vm.OperatorBase{
		OperatorInfo: vm.OperatorInfo{Idx: 0, IsFirst: false, IsLast: false},
	}
	return mg
}

// newMergeGroupOf builds the MergeGroup that takes partial's results. Like
// compile, it gives the MergeGroup the partial's hash mode.
func newMergeGroupOf(partial *Group, aggs []aggexec.AggFuncExecExpression) *MergeGroup {
	mg := newMergeGroupOp(aggs)
	mg.PartialHashMode, mg.PartialKeyNullable = partial.PartialHashMode()
	return mg
}

func TestGroupConcatFinalResultReportsWarning(t *testing.T) {
	proc := testutil.NewProcess(t)
	session := &groupConcatWarningSession{}
	proc.Session = session

	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeVarcharVector(
		[]string{"aa", "bb", "cc"}, nil, proc.Mp())
	input.SetRowCount(3)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	g := newGroupOp(proc, nil, []aggexec.AggFuncExecExpression{
		aggexec.MakeAggFunctionExpression(
			aggexec.AggIdOfGroupConcat,
			false,
			[]*plan.Expr{colExpr(0, types.T_varchar)},
			aggexec.EncodeGroupConcatConfig("", 5),
		),
		aggexec.MakeAggFunctionExpression(
			aggexec.AggIdOfGroupConcat,
			false,
			[]*plan.Expr{colExpr(0, types.T_varchar)},
			aggexec.EncodeGroupConcatConfig("|", 5),
		),
	})
	g.AppendChild(child)
	t.Cleanup(func() {
		g.Free(proc, false, nil)
		child.Free(proc, false, nil)
		proc.Free()
	})

	require.NoError(t, g.Prepare(proc))
	outputs := collectBatches(t, g, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, "aabbc", outputs[0].Vecs[0].GetStringAt(0))
	require.Equal(t, "aa|bb", outputs[0].Vecs[1].GetStringAt(0))
	require.Equal(t, uint64(2), session.total)
	require.Equal(t, []uint16{
		moerr.ER_CUT_VALUE_GROUP_CONCAT,
		moerr.ER_CUT_VALUE_GROUP_CONCAT,
	}, session.codes)
	require.Equal(t, []string{
		"Row 3 was cut by GROUP_CONCAT()",
		"Row 3 was cut by GROUP_CONCAT()",
	}, session.messages)
}

func TestGroupedGroupConcatWarningsAccumulateRowsWithinFinalization(t *testing.T) {
	proc := testutil.NewProcess(t)
	session := &groupConcatWarningSession{}
	proc.Session = session

	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.MakeVarcharVector(
		[]string{"aa", "bb", "cc", "aa", "bb", "cc"}, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeInt32Vector(
		[]int32{1, 1, 1, 2, 2, 2}, nil, proc.Mp())
	input.SetRowCount(6)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	g := newGroupOp(
		proc,
		[]*plan.Expr{colExpr(1, types.T_int32)},
		[]aggexec.AggFuncExecExpression{
			aggexec.MakeAggFunctionExpression(
				aggexec.AggIdOfGroupConcat,
				false,
				[]*plan.Expr{colExpr(0, types.T_varchar)},
				aggexec.EncodeGroupConcatConfig("", 5),
			),
		},
	)
	g.AppendChild(child)
	t.Cleanup(func() {
		g.Free(proc, false, nil)
		child.Free(proc, false, nil)
		proc.Free()
	})

	require.NoError(t, g.Prepare(proc))
	outputs := collectBatches(t, g, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, 2, outputs[0].RowCount())
	require.Equal(t, uint64(2), session.total)
	require.ElementsMatch(t, []string{
		"Row 3 was cut by GROUP_CONCAT()",
		"Row 6 was cut by GROUP_CONCAT()",
	}, session.messages)
}

func TestSharedAggExpressionsPrepareConcurrently(t *testing.T) {
	groupProc := testutil.NewProcess(t)
	mergeProc := testutil.NewProcess(t)
	sharedAggs := []aggexec.AggFuncExecExpression{minPreparedParamAgg()}
	group := newGroupOp(groupProc, nil, sharedAggs)
	merge := newMergeGroupOp(sharedAggs)
	t.Cleanup(func() {
		group.Free(groupProc, true, nil)
		merge.Free(mergeProc, true, nil)
		require.Zero(t, groupProc.Mp().CurrNB())
		require.Zero(t, mergeProc.Mp().CurrNB())
		groupProc.Free()
		mergeProc.Free()
	})

	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	prepare := func(op vm.Operator, proc *process.Process) {
		defer wg.Done()
		<-start
		for range 100 {
			if err := op.Prepare(proc); err != nil {
				errs <- err
				return
			}
		}
	}

	wg.Add(2)
	go prepare(group, groupProc)
	go prepare(merge, mergeProc)
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

type cancelOnDoneCheckContext struct {
	context.Context
	remaining int
	done      chan struct{}
}

type cancelAfterWriteWriter struct {
	cancel context.CancelFunc
	writes int
}

type countingShortWriter struct {
	writes int
}

type cancelAfterNErrChecksContext struct {
	context.Context
	remaining int
	done      chan struct{}
}

func newCancelAfterNErrChecksContext(checks int) *cancelAfterNErrChecksContext {
	return &cancelAfterNErrChecksContext{
		Context:   context.Background(),
		remaining: checks,
		done:      make(chan struct{}),
	}
}

func (ctx *cancelAfterNErrChecksContext) Done() <-chan struct{} {
	return ctx.done
}

func (ctx *cancelAfterNErrChecksContext) Err() error {
	if ctx.remaining > 0 {
		ctx.remaining--
		if ctx.remaining == 0 {
			close(ctx.done)
		}
	}
	select {
	case <-ctx.done:
		return context.Canceled
	default:
		return nil
	}
}

func (w *countingShortWriter) Write(value []byte) (int, error) {
	w.writes++
	if len(value) == 0 {
		return 0, nil
	}
	return len(value) - 1, nil
}

func TestGroupSpillWriterDoesNotRetryFailedFlush(t *testing.T) {
	proc := testutil.NewProcess(t)
	target := &countingShortWriter{}
	w, err := newGroupSpillWriter(&container{mp: proc.Mp()}, target, context.Background(), nil)
	require.NoError(t, err)
	require.NoError(t, w.ensureBuffer())
	require.NoError(t, w.buffer.Resize(1))
	w.buffer.Bytes()[0] = 1

	require.ErrorIs(t, w.Flush(), io.ErrShortWrite)
	require.ErrorIs(t, w.Flush(), io.ErrShortWrite)
	require.Equal(t, 1, target.writes)
	w.Free()
	proc.Free()
}

func TestGroupSpillReaderRewindsLogicalReadAheadPosition(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	content := bytes.Repeat([]byte("0123456789abcdef"), 4096)
	file, err := os.CreateTemp(t.TempDir(), "group-spill-reader-*")
	require.NoError(t, err)
	defer file.Close()
	_, err = file.Write(content)
	require.NoError(t, err)
	_, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)

	reader, err := newGroupSpillReader(
		&container{mp: proc.Mp()}, file, context.Background())
	require.NoError(t, err)
	defer reader.Free()

	first := make([]byte, 37)
	_, err = io.ReadFull(reader, first)
	require.NoError(t, err)
	require.Equal(t, content[:37], first)
	require.Equal(t, int64(37), reader.Position())

	require.NoError(t, reader.Rewind(11))
	replayed := make([]byte, 43)
	_, err = io.ReadFull(reader, replayed)
	require.NoError(t, err)
	require.Equal(t, content[11:54], replayed)
	require.Equal(t, int64(54), reader.Position())

	dropped, err := reader.DisableReadAheadAndRewind(0)
	require.NoError(t, err)
	require.True(t, dropped)
	require.True(t, reader.disabled)
	direct := make([]byte, 23)
	_, err = io.ReadFull(reader, direct)
	require.NoError(t, err)
	require.Equal(t, content[:23], direct)
}

func TestGroupSpillSaveArgCodecObservesCancellationWithinOneGroup(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	const rows = 2048
	groups := make([]int32, rows)
	values := make([]string, rows)
	orderKeys := make([]int64, rows)
	for i := range rows {
		groups[i] = 1
		values[i] = fmt.Sprintf("%04d-%s", i, strings.Repeat("x", 48))
		orderKeys[i] = int64(rows - i)
	}
	input := batch.NewWithSize(3)
	input.Vecs[0] = testutil.MakeInt32Vector(groups, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeVarcharVector(values, nil, proc.Mp())
	input.Vecs[2] = testutil.MakeInt64Vector(orderKeys, nil, proc.Mp())
	input.SetRowCount(rows)
	defer input.Clean(proc.Mp())

	g := newGroupOp(
		proc,
		[]*plan.Expr{colExpr(0, types.T_int32)},
		[]aggexec.AggFuncExecExpression{orderedGroupConcatAgg(false)},
	)
	require.NoError(t, g.Prepare(proc))
	defer g.Free(proc, false, nil)
	_, err := g.buildOneBatch(proc, input)
	require.NoError(t, err)
	require.Len(t, g.ctr.aggList, 1)
	codec := g.ctr.aggList[0]

	ctx, cancel := context.WithCancel(context.Background())
	target := &cancelAfterWriteWriter{cancel: cancel}
	writer, err := newGroupSpillWriter(&g.ctr, target, ctx, nil)
	require.NoError(t, err)
	err = codec.SaveSpillIntermediateRows(0, []int64{0}, writer)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, target.writes)
	writer.Free()

	var encoded bytes.Buffer
	require.NoError(t, codec.SaveSpillIntermediateRows(
		0, []int64{0}, &encoded))
	file, err := os.CreateTemp(t.TempDir(), "group-spill-cancel-read-*")
	require.NoError(t, err)
	defer file.Close()
	_, err = file.Write(encoded.Bytes())
	require.NoError(t, err)
	_, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)

	targetAggs, err := g.ctr.makeSpillAggList(g.Aggs)
	require.NoError(t, err)
	require.Len(t, targetAggs, 1)
	defer targetAggs[0].Free()
	readerCtx := newCancelAfterNErrChecksContext(64)
	reader, err := newGroupSpillReader(&g.ctr, file, readerCtx)
	require.NoError(t, err)
	defer reader.Free()
	err = targetAggs[0].UnmarshalSpillFromReader(reader, g.ctr.mp)
	require.ErrorIs(t, err, context.Canceled)
}

func (w *cancelAfterWriteWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == 1 {
		w.cancel()
	}
	return len(p), nil
}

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

func resetChildren(g *Group, proc *process.Process) {
	// Vector memory is off-heap: release the replaced child's input batch.
	for _, child := range g.Children {
		child.Free(proc, false, nil)
	}
	bat := testbatch.Mixed(proc.Mp())
	op := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
	g.Children = nil
	g.AppendChild(op)
}

// freeChildren releases the mock children's input batches; vector memory is
// off-heap, so they count toward the process pool.
func freeChildren(g *Group, proc *process.Process) {
	for _, child := range g.Children {
		child.Free(proc, false, nil)
	}
}

func collectBatches(t *testing.T, op vm.Operator, proc *process.Process) []*batch.Batch {
	t.Helper()

	var result []*batch.Batch
	for {
		ret, err := vm.Exec(op, proc)
		require.NoError(t, err)
		if ret.Status == vm.ExecStop || ret.Batch == nil {
			return result
		}
		result = append(result, ret.Batch)
	}
}

// collectSortRollupBatches copies each result before asking the streaming
// operator for the next one. SortRollup owns the batch returned by Call and
// reclaims it at the next call, just like the production output callback does
// after it has synchronously consumed the batch.
func collectSortRollupBatches(t *testing.T, op vm.Operator, proc *process.Process) []*batch.Batch {
	t.Helper()

	var result []*batch.Batch
	for {
		ret, err := vm.Exec(op, proc)
		require.NoError(t, err)
		if ret.Status == vm.ExecStop || ret.Batch == nil {
			return result
		}
		result = append(result, cloneBatch(t, proc, ret.Batch))
	}
}

func cloneBatch(t *testing.T, proc *process.Process, bat *batch.Batch) *batch.Batch {
	t.Helper()

	cloned, err := bat.Dup(proc.Mp())
	require.NoError(t, err)
	return cloned
}

func buildPartialH0Batch(t *testing.T, proc *process.Process, values []int32) *batch.Batch {
	t.Helper()

	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
	input.SetRowCount(len(values))
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	partial := newGroupOp(proc, nil, []aggexec.AggFuncExecExpression{countStarAgg()})
	partial.NeedEval = false
	partial.AppendChild(child)
	defer func() {
		partial.Free(proc, false, nil)
		child.Free(proc, false, nil)
	}()

	require.NoError(t, partial.Prepare(proc))
	batches := collectBatches(t, partial, proc)
	require.Len(t, batches, 1)
	return cloneBatch(t, proc, batches[0])
}

type preparedPartialSpec struct {
	rows    int
	allNull bool
	value   string
}

func buildPreparedMinPartial(
	t *testing.T,
	proc *process.Process,
	spec preparedPartialSpec,
) *batch.Batch {
	return buildPreparedPartial(t, proc, spec,
		[]aggexec.AggFuncExecExpression{minPreparedParamAgg()})
}

func buildPreparedPartial(
	t *testing.T,
	proc *process.Process,
	spec preparedPartialSpec,
	aggs []aggexec.AggFuncExecExpression,
) *batch.Batch {
	t.Helper()

	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	defer params.Free(proc.Mp())
	value := spec.value
	if value == "" {
		value = "5"
	}
	require.NoError(t, vector.AppendBytes(params, []byte(value), spec.allNull, proc.Mp()))
	proc.SetPrepareParams(params)
	defer proc.SetPrepareParams(nil)

	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector(make([]int32, spec.rows), nil, proc.Mp())
	input.SetRowCount(spec.rows)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	defer child.Free(proc, false, nil)

	partial := newGroupOp(proc, nil, aggs)
	partial.NeedEval = false
	partial.AppendChild(child)
	defer partial.Free(proc, false, nil)

	require.NoError(t, partial.Prepare(proc))
	partials := collectBatches(t, partial, proc)
	require.Len(t, partials, 1)
	return cloneBatch(t, proc, partials[0])
}

func setGroupProtocolVersionForTest(t *testing.T, proc *process.Process, version int64) {
	t.Helper()
	rt := moruntime.ServiceRuntime(proc.GetService())
	previous, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	require.True(t, ok)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, version)
	t.Cleanup(func() {
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, previous)
	})
}

func mergePreparedMinPartial(
	t *testing.T,
	proc *process.Process,
	partial *batch.Batch,
) *batch.Batch {
	return mergePreparedPartial(t, proc, partial,
		[]aggexec.AggFuncExecExpression{minPreparedParamAgg()})
}

func mergePreparedPartial(
	t *testing.T,
	proc *process.Process,
	partial *batch.Batch,
	aggs []aggexec.AggFuncExecExpression,
) *batch.Batch {
	t.Helper()
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{partial})
	t.Cleanup(func() { child.Free(proc, false, nil) })
	merge := newMergeGroupOp(aggs)
	merge.AppendChild(child)
	t.Cleanup(func() { merge.Free(proc, false, nil) })
	require.NoError(t, merge.Prepare(proc))
	outputs := collectBatches(t, merge, proc)
	require.Len(t, outputs, 1)
	return outputs[0]
}

func TestMergeGroupPreservesHeterogeneousPartialProvenance(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	setGroupProtocolVersionForTest(t, proc, defines.MORPCVersion18)

	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{0, 1}, nil, proc.Mp())
	input.Vecs[1] = vector.NewVec(types.T_text.ToType(), proc.Mp())
	for range 2 {
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte("5"), false, proc.Mp()))
	}
	input.SetRowCount(2)

	partial := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)},
		[]aggexec.AggFuncExecExpression{minTextColumnAgg(1)})
	partial.NeedEval = false
	partial.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	require.NoError(t, partial.Prepare(proc))
	partials := collectBatches(t, partial, proc)
	require.Len(t, partials, 1)
	partialBatch := cloneBatch(t, proc, partials[0])
	partial.Free(proc, false, nil)
	input.Clean(proc.Mp())

	merge := newMergeGroupOf(partial, []aggexec.AggFuncExecExpression{minTextColumnAgg(1)})
	merge.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{partialBatch}))
	require.NoError(t, merge.Prepare(proc))
	outputs := collectBatches(t, merge, proc)
	require.Len(t, outputs, 1)
	keys := vector.MustFixedColNoTypeCheck[int32](outputs[0].Vecs[0])
	require.Len(t, keys, 2)
	for row := range keys {
		require.Equal(t, "5", outputs[0].Vecs[1].GetStringAt(row))
	}
	merge.Free(proc, false, nil)
	partialBatch.Clean(proc.Mp())
	require.Zero(t, proc.Mp().CurrNB())
}

// A partial's aggregate states follow its group keys as columns; MergeGroup
// rejects a partial that lacks them.
func TestMergeGroupRejectsPartialWithoutStateColumns(t *testing.T) {
	for _, stripped := range []bool{false, true} {
		t.Run(fmt.Sprintf("stripped=%t", stripped), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			t.Cleanup(func() {
				require.Zero(t, proc.Mp().CurrNB())
				proc.Free()
			})
			partial := buildPreparedMinPartial(t, proc, preparedPartialSpec{rows: 1})
			if !stripped {
				output := mergePreparedMinPartial(t, proc, partial)
				require.Equal(t, "5", output.Vecs[0].GetStringAt(0))
				return
			}
			require.Len(t, partial.Vecs, 1)
			partial.Vecs[0].Free(proc.Mp())
			partial.Vecs = partial.Vecs[:0]
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{partial})
			t.Cleanup(func() { child.Free(proc, false, nil) })
			merge := newMergeGroupOp([]aggexec.AggFuncExecExpression{minPreparedParamAgg()})
			merge.AppendChild(child)
			t.Cleanup(func() { merge.Free(proc, true, nil) })
			require.NoError(t, merge.Prepare(proc))
			result, err := vm.Exec(merge, proc)
			require.Nil(t, result.Batch)
			require.ErrorContains(t, err, "lacks its aggregate state columns")
		})
	}
}

func TestOrdinaryGroupPartialKeepsLegacyWireFormat(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(func() {
		require.Zero(t, proc.Mp().CurrNB())
		proc.Free()
	})
	setGroupProtocolVersionForTest(t, proc, defines.MORPCVersion10)
	legacy := buildPartialH0Batch(t, proc, []int32{1, 2})
	t.Cleanup(func() { legacy.Clean(proc.Mp()) })
	moruntime.ServiceRuntime(proc.GetService()).SetGlobalVariables(
		moruntime.MOProtocolVersion, defines.MORPCVersion12)
	current := buildPartialH0Batch(t, proc, []int32{1, 2})
	t.Cleanup(func() { current.Clean(proc.Mp()) })

	require.Len(t, current.Vecs, len(legacy.Vecs))
	for i := range legacy.Vecs {
		want, err := legacy.Vecs[i].MarshalBinary()
		require.NoError(t, err)
		got, err := current.Vecs[i].MarshalBinary()
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestPartialMergeFollowsAllAggregateStates(t *testing.T) {
	tests := []struct {
		name     string
		aggs     []aggexec.AggFuncExecExpression
		minIndex int
	}{
		{
			name: "preserving aggregate first",
			aggs: []aggexec.AggFuncExecExpression{
				minPreparedParamAgg(), countStarAgg(),
			},
			minIndex: 0,
		},
		{
			name: "preserving aggregate last",
			aggs: []aggexec.AggFuncExecExpression{
				countStarAgg(), minPreparedParamAgg(),
			},
			minIndex: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			t.Cleanup(func() {
				require.Zero(t, proc.Mp().CurrNB())
				proc.Free()
			})
			partial := buildPreparedPartial(t, proc, preparedPartialSpec{
				rows: 2,
			}, tc.aggs)
			output := mergePreparedPartial(t, proc, partial, tc.aggs)

			require.Equal(t, "5", output.Vecs[tc.minIndex].GetStringAt(0))
			countIndex := 1 - tc.minIndex
			require.Equal(t, int64(2),
				vector.MustFixedColNoTypeCheck[int64](output.Vecs[countIndex])[0])
		})
	}
}

// buildPartialGroupBatches returns the partials of sources, and the (freed)
// Group that produced them, for newMergeGroupOf.
func buildPartialGroupBatches(t *testing.T, proc *process.Process, sources []*batch.Batch, forceGroupTypesNotNull bool) ([]*batch.Batch, *Group) {
	t.Helper()

	groupBy := []*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_int32)}
	partialBatches := make([]*batch.Batch, 0, len(sources))
	var producer *Group
	for _, source := range sources {
		partial := newGroupOp(proc, groupBy, []aggexec.AggFuncExecExpression{countStarAgg()})
		partial.NeedEval = false
		partial.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{source}))
		require.NoError(t, partial.Prepare(proc))
		rawPartialBatches := collectBatches(t, partial, proc)
		require.Len(t, rawPartialBatches, 1)
		for _, bat := range rawPartialBatches {
			cloned := cloneBatch(t, proc, bat)
			if forceGroupTypesNotNull {
				cloned.Vecs[0].GetType().SetNotNull(true)
				cloned.Vecs[1].GetType().SetNotNull(true)
			}
			partialBatches = append(partialBatches, cloned)
		}
		partial.Free(proc, false, nil)
		producer = partial
	}
	return partialBatches, producer
}

func assertMergedTicketCounts(t *testing.T, finals []*batch.Batch, wantNull, wantNonNull int64) {
	t.Helper()

	var nullCount, nonNullCount int64
	totalRows := 0
	for _, final := range finals {
		if final == nil || final.RowCount() == 0 || len(final.Vecs) == 0 {
			continue
		}
		require.Len(t, final.Vecs, 3)

		tickets := vector.MustFixedColNoTypeCheck[int32](final.Vecs[0])
		customers := vector.MustFixedColNoTypeCheck[int32](final.Vecs[1])
		counts := vector.MustFixedColNoTypeCheck[int64](final.Vecs[2])
		totalRows += final.RowCount()

		for i := 0; i < final.RowCount(); i++ {
			require.Equal(t, int32(1), tickets[i])
			if final.Vecs[1].GetNulls().Contains(uint64(i)) {
				nullCount = counts[i]
				continue
			}
			require.Equal(t, int32(10), customers[i])
			nonNullCount = counts[i]
		}
	}

	require.Equal(t, 2, totalRows)
	require.Equal(t, wantNull, nullCount)
	require.Equal(t, wantNonNull, nonNullCount)
}

func TestGroupString(t *testing.T) {
	proc := testutil.NewProcess(t)
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, []aggexec.AggFuncExecExpression{sumAgg(0)})
	buf := new(bytes.Buffer)
	g.String(buf)
	require.NotEmpty(t, buf.String())
}

func TestGroupPrepare(t *testing.T) {
	proc := testutil.NewProcess(t)
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, []aggexec.AggFuncExecExpression{sumAgg(0)})
	resetChildren(g, proc)
	require.NoError(t, g.Prepare(proc))
	g.Free(proc, false, nil)
}

// TestGroupByWithSum: GROUP BY a, SUM(a) — two distinct rows → two groups.
func TestGroupByWithSum(t *testing.T) {
	proc := testutil.NewProcess(t)
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, []aggexec.AggFuncExecExpression{sumAgg(0)})
	resetChildren(g, proc)
	require.NoError(t, g.Prepare(proc))

	var rowCount, execCalls int
	for {
		result, err := vm.Exec(g, proc)
		require.NoError(t, err)
		execCalls++
		if result.Status == vm.ExecStop || result.Batch == nil {
			break
		}
		rowCount += result.Batch.RowCount()
	}
	// mock batch has 2 rows with distinct values (1, 1000) → 2 groups
	require.Equal(t, 2, rowCount)
	require.Equal(t, execCalls, g.OpAnalyzer.GetOpStats().CallNum)

	g.Free(proc, false, nil)
	// Vector memory is off-heap: the mock child's input batch counts too.
	for _, child := range g.Children {
		child.Free(proc, false, nil)
	}
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestSortRollupProducesNullRolledKeysAndAggregates(t *testing.T) {
	proc := testutil.NewProcess(t)

	first := batch.NewWithSize(3)
	first.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 1}, nil, proc.Mp())
	first.Vecs[1] = testutil.MakeInt32Vector([]int32{10, 20}, nil, proc.Mp())
	first.Vecs[2] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	first.SetRowCount(2)
	second := batch.NewWithSize(3)
	second.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2, 2}, nil, proc.Mp())
	second.Vecs[1] = testutil.MakeInt32Vector([]int32{20, 10, 20}, nil, proc.Mp())
	second.Vecs[2] = testutil.MakeInt32Vector([]int32{3, 4, 5}, nil, proc.Mp())
	second.SetRowCount(3)

	g := newGroupOp(proc,
		[]*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_int32)},
		[]aggexec.AggFuncExecExpression{sumAgg(2)})
	g.SortRollup = true
	g.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second}))
	require.NoError(t, g.Prepare(proc))
	results := collectSortRollupBatches(t, g, proc)

	type resultKey struct {
		a, b         int32
		aRoll, bRoll bool
	}
	actual := make(map[resultKey]types.Decimal128)
	for _, result := range results {
		for row := 0; row < result.RowCount(); row++ {
			// Input keys are never NULL, so a NULL key is a rolled-up key.
			key := resultKey{
				aRoll: result.Vecs[0].IsNull(uint64(row)),
				bRoll: result.Vecs[1].IsNull(uint64(row)),
			}
			if !key.aRoll {
				key.a = vector.GetFixedAtNoTypeCheck[int32](result.Vecs[0], row)
			}
			if !key.bRoll {
				key.b = vector.GetFixedAtNoTypeCheck[int32](result.Vecs[1], row)
			}
			actual[key] = vector.GetFixedAtNoTypeCheck[types.Decimal128](result.Vecs[2], row)
		}
	}

	want := map[resultKey]types.Decimal128{
		{a: 1, b: 10}:              types.Decimal128FromInt64(1),
		{a: 1, b: 20}:              types.Decimal128FromInt64(5),
		{a: 2, b: 10}:              types.Decimal128FromInt64(4),
		{a: 2, b: 20}:              types.Decimal128FromInt64(5),
		{a: 1, bRoll: true}:        types.Decimal128FromInt64(6),
		{a: 2, bRoll: true}:        types.Decimal128FromInt64(9),
		{aRoll: true, bRoll: true}: types.Decimal128FromInt64(15),
	}
	require.Equal(t, want, actual)
	for _, result := range results {
		result.Clean(proc.Mp())
	}

	g.Free(proc, false, nil)
	proc.Free()
	freeChildren(g, proc)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestSortRollupEmptyInputAndNullRow(t *testing.T) {
	for _, name := range []string{"immediate-eof", "empty-batch", "source-null-row"} {
		t.Run(name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			child := colexec.NewMockOperator()
			g := newGroupOp(proc,
				[]*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_int32)},
				[]aggexec.AggFuncExecExpression{countStarAgg(), sumAgg(2)})
			g.SortRollup = true
			g.AppendChild(child)
			t.Cleanup(func() {
				g.Free(proc, false, nil)
				child.Free(proc, false, nil)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			if name != "immediate-eof" {
				var values []int32
				var nullRows []uint64
				if name == "source-null-row" {
					values = []int32{0}
					nullRows = []uint64{0}
				}
				input := batch.NewWithSize(3)
				for i := range input.Vecs {
					input.Vecs[i] = testutil.MakeInt32Vector(values, nullRows, proc.Mp())
				}
				input.SetRowCount(len(values))
				child.WithBatchs([]*batch.Batch{input})
			}

			require.NoError(t, g.Prepare(proc))
			results := collectSortRollupBatches(t, g, proc)
			for _, result := range results {
				t.Cleanup(func() { result.Clean(proc.Mp()) })
			}
			if name != "source-null-row" {
				require.Empty(t, results, "ROLLUP must not synthesize a group from empty input")
				return
			}
			// One real NULL row contributes detail, subtotal and grand total.
			// NULL keys must not be confused with having observed no input.
			require.Len(t, results, 1)
			result := results[0]
			require.Equal(t, 3, result.RowCount())
			counts := vector.MustFixedColNoTypeCheck[int64](result.Vecs[2])
			for row := 0; row < result.RowCount(); row++ {
				require.Equal(t, int64(1), counts[row])
				// Source and rolled-up keys are both plain NULLs now.
				require.True(t, result.Vecs[3].IsNull(uint64(row)))
				require.True(t, result.Vecs[0].IsNull(uint64(row)))
				require.True(t, result.Vecs[1].IsNull(uint64(row)))
			}
		})
	}
}

type sortRollupYieldInput struct {
	*colexec.MockOperator
	yieldNext bool
}

func (input *sortRollupYieldInput) Call(proc *process.Process) (vm.CallResult, error) {
	if input.yieldNext {
		input.yieldNext = false
		return vm.CallResult{Status: vm.ExecYield}, nil
	}
	input.yieldNext = true
	return input.MockOperator.Call(proc)
}

func TestSortRollupPropagatesChildYield(t *testing.T) {
	proc := testutil.NewProcess(t)
	child := &sortRollupYieldInput{MockOperator: colexec.NewMockOperator(), yieldNext: true}
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)},
		[]aggexec.AggFuncExecExpression{countStarAgg()})
	g.SortRollup = true
	g.AppendChild(child)
	t.Cleanup(func() {
		g.Free(proc, false, nil)
		child.Free(proc, false, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	// Sorted batches, with a continuation yield before each batch and EOF.
	// The last yield also exercises preservation of buffered detail output.
	for _, key := range []int32{1, 2} {
		input := batch.NewWithSize(1)
		input.Vecs[0] = testutil.MakeInt32Vector([]int32{key}, nil, proc.Mp())
		input.SetRowCount(1)
		child.WithBatchs([]*batch.Batch{input})
	}
	require.NoError(t, g.Prepare(proc))
	yields := 0
	actual := make(map[int32]int64)
	var total int64
	for calls := 0; ; calls++ {
		require.Less(t, calls, 8, "yielding child must eventually reach EOF")
		result, err := vm.Exec(g, proc)
		require.NoError(t, err)
		if result.Status == vm.ExecYield {
			yields++
			require.Nil(t, result.Batch)
			require.False(t, g.ctr.inputDone, "yield is not EOF")
			continue
		}
		if result.Batch == nil {
			break
		}
		keys := vector.MustFixedColNoTypeCheck[int32](result.Batch.Vecs[0])
		counts := vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[1])
		for row := 0; row < result.Batch.RowCount(); row++ {
			if result.Batch.Vecs[0].IsNull(uint64(row)) {
				require.Zero(t, total, "grand total must be published exactly once")
				total = counts[row]
			} else {
				_, duplicate := actual[keys[row]]
				require.False(t, duplicate)
				actual[keys[row]] = counts[row]
			}
		}
	}
	require.Equal(t, 3, yields)
	require.Equal(t, map[int32]int64{1: 1, 2: 1}, actual)
	require.Equal(t, int64(2), total)
}

func TestSortRollupDoesNotPublishAfterEOFCancellation(t *testing.T) {
	proc := testutil.NewProcess(t)
	baseCtx := proc.Ctx
	ctx, cancel := context.WithCancel(baseCtx)
	proc.Ctx = ctx

	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{7}, nil, proc.Mp())
	input.SetRowCount(1)
	child := colexec.NewMockOperator().
		WithBatchs([]*batch.Batch{input}).
		WithEndOfDataCallback(cancel)
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)},
		[]aggexec.AggFuncExecExpression{countStarAgg()})
	g.SortRollup = true
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))

	t.Cleanup(func() {
		proc.Ctx = baseCtx
		if g.ctr.mp != nil {
			g.Free(proc, true, context.Canceled)
		}
		child.Free(proc, true, context.Canceled)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	result, err := vm.Exec(g, proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch,
		"EOF cancellation must not publish a finalized rollup batch")

	// Cancellation must release the first generation before the operator is
	// reused for a fresh statement.
	g.Reset(proc, true, context.Canceled)
	child.Free(proc, true, context.Canceled)
	g.Children = nil
	proc.Ctx = baseCtx

	fresh := batch.NewWithSize(1)
	fresh.Vecs[0] = testutil.MakeInt32Vector([]int32{8}, nil, proc.Mp())
	fresh.SetRowCount(1)
	child = colexec.NewMockOperator().WithBatchs([]*batch.Batch{fresh})
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))
	results := collectSortRollupBatches(t, g, proc)
	require.Len(t, results, 1)
	require.Equal(t, 2, results[0].RowCount())
	for _, result := range results {
		result.Clean(proc.Mp())
	}
}

func TestSortRollupStreamsMultipleOutputBatches(t *testing.T) {
	for _, fast := range []bool{true, false} {
		name := "forced-fallback-min"
		aggs := []aggexec.AggFuncExecExpression{countStarAgg()}
		if fast {
			name = "reuse"
		} else {
			aggs = append(aggs, aggexec.MakeAggFunctionExpression(
				aggexec.AggIdOfMin, false, []*plan.Expr{colExpr(0, types.T_int32)}, nil))
		}
		t.Run(name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			const rows = aggBatchSize + 1
			values := make([]int32, rows)
			for i := range values {
				values[i] = int32(i)
			}

			input := batch.NewWithSize(1)
			input.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
			input.SetRowCount(rows)
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
			g := newGroupOp(proc,
				[]*plan.Expr{colExpr(0, types.T_int32)},
				aggs)
			g.SortRollup = true
			g.AppendChild(child)
			t.Cleanup(func() {
				g.Free(proc, false, nil)
				child.Free(proc, false, nil)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			require.NoError(t, g.Prepare(proc))
			require.True(t, g.ctr.sortRollup.reuseSingleGroup)
			if !fast {
				g.ctr.sortRollup.reuseSingleGroup = false
			}
			results := collectSortRollupBatches(t, g, proc)
			require.Greater(t, len(results), 1,
				"streaming rollup must publish a full batch before EOF")

			var outputRows int
			var grandTotal int64
			for _, result := range results {
				outputRows += result.RowCount()
				counts := vector.MustFixedColNoTypeCheck[int64](result.Vecs[1])
				for row := 0; row < result.RowCount(); row++ {
					if result.Vecs[0].IsNull(uint64(row)) {
						grandTotal = counts[row]
					}
				}
			}
			require.Equal(t, rows+1, outputRows)
			require.Equal(t, int64(rows), grandTotal)

			for _, result := range results {
				result.Clean(proc.Mp())
			}
		})
	}
}

func TestSortRollupDoesNotRepeatCrossBatchBoundary(t *testing.T) {
	for _, fast := range []bool{true, false} {
		name := "forced-fallback-min"
		aggs := []aggexec.AggFuncExecExpression{countStarAgg()}
		if fast {
			name = "reuse"
		} else {
			aggs = append(aggs, aggexec.MakeAggFunctionExpression(
				aggexec.AggIdOfMin, false, []*plan.Expr{colExpr(0, types.T_int32)}, nil))
		}
		t.Run(name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			const firstRows = aggBatchSize

			firstValues := make([]int32, firstRows)
			for i := range firstValues {
				firstValues[i] = int32(i)
			}
			first := batch.NewWithSize(1)
			first.Vecs[0] = testutil.MakeInt32Vector(firstValues, nil, proc.Mp())
			first.SetRowCount(firstRows)
			second := batch.NewWithSize(1)
			second.Vecs[0] = testutil.MakeInt32Vector([]int32{firstRows}, nil, proc.Mp())
			second.SetRowCount(1)

			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{first, second})
			g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)},
				aggs)
			g.SortRollup = true
			g.AppendChild(child)
			t.Cleanup(func() {
				g.Free(proc, false, nil)
				child.Free(proc, false, nil)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			require.NoError(t, g.Prepare(proc))
			require.True(t, g.ctr.sortRollup.reuseSingleGroup)
			if !fast {
				g.ctr.sortRollup.reuseSingleGroup = false
			}
			results := collectSortRollupBatches(t, g, proc)

			detailCounts := make(map[int32]int64, firstRows+1)
			var grandTotal int64
			for _, result := range results {
				keys := vector.MustFixedColNoTypeCheck[int32](result.Vecs[0])
				counts := vector.MustFixedColNoTypeCheck[int64](result.Vecs[1])
				for row := 0; row < result.RowCount(); row++ {
					if result.Vecs[0].IsNull(uint64(row)) {
						grandTotal = counts[row]
					} else {
						detailCounts[keys[row]]++
						require.Equal(t, int64(1), counts[row],
							"a cross-batch boundary must close each detail group once")
					}
				}
			}
			require.Len(t, detailCounts, firstRows+1)
			require.Equal(t, int64(firstRows+1), grandTotal)
			for _, result := range results {
				result.Clean(proc.Mp())
			}
		})
	}
}

func TestSortRollupReclaimsPublishedOutputBatches(t *testing.T) {
	// Initialize the shared runtime before parallel subtests create processes.
	testutil.SetupAutoIncrService("")
	for _, fast := range []bool{true, false} {
		name := "forced-fallback-min"
		aggs := []aggexec.AggFuncExecExpression{countStarAgg()}
		if fast {
			name = "reuse"
		} else {
			aggs = append(aggs, aggexec.MakeAggFunctionExpression(
				aggexec.AggIdOfMin, false, []*plan.Expr{colExpr(0, types.T_int32)}, nil))
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			measurePeak := func(rows int) int64 {
				proc := testutil.NewProcess(t)
				values := make([]int32, rows)
				for i := range values {
					values[i] = int32(i)
				}
				input := batch.NewWithSize(1)
				input.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
				input.SetRowCount(rows)
				child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
				g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)},
					aggs)
				g.SortRollup = true
				g.AppendChild(child)
				defer func() {
					g.Free(proc, false, nil)
					child.Free(proc, false, nil)
					proc.Free()
					require.Zero(t, proc.Mp().CurrNB())
				}()
				require.NoError(t, g.Prepare(proc))
				require.True(t, g.ctr.sortRollup.reuseSingleGroup)
				if !fast {
					g.ctr.sortRollup.reuseSingleGroup = false
				}

				var peak int64
				for {
					result, err := vm.Exec(g, proc)
					require.NoError(t, err)
					if result.Batch != nil {
						if used := g.ctr.mp.CurrNB(); used > peak {
							peak = used
						}
					}
					if result.Status == vm.ExecStop || result.Batch == nil {
						break
					}
					// Deliberately do not clean result.Batch. The next Call must reclaim
					// the synchronously consumed batch on behalf of the pipeline.
				}
				return peak
			}

			smallPeak := measurePeak(aggBatchSize + 1)
			largePeak := measurePeak(8*aggBatchSize + 1)
			require.Positive(t, smallPeak)
			require.LessOrEqual(t, largePeak, smallPeak*2,
				"published output batches must not accumulate linearly")
		})
	}
}

func TestSortRollupRejectsUnprovenFloat32Equality(t *testing.T) {
	proc := testutil.NewProcess(t)
	floatType := types.New(types.T_float32, 5, 2)

	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.NewFloat32Vector(
		3, floatType, proc.Mp(), false, nil,
		[]float32{1.230, 1.234, 1.236})
	input.Vecs[1] = testutil.MakeInt32Vector([]int32{1, 1, 1}, nil, proc.Mp())
	input.SetRowCount(3)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	g := newGroupOp(proc,
		[]*plan.Expr{colExprWithType(0, floatType)},
		[]aggexec.AggFuncExecExpression{countStarAgg()})
	g.SortRollup = true
	g.AppendChild(child)
	require.Error(t, g.Prepare(proc))

	g.Free(proc, false, nil)
	child.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestSortRollupCapacityFailureCleansUp(t *testing.T) {
	proc := testutil.NewProcess(t)
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
	input.SetRowCount(1)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	g := newGroupOp(proc,
		[]*plan.Expr{colExpr(0, types.T_int32)},
		[]aggexec.AggFuncExecExpression{countStarAgg()})
	g.SortRollup = true
	// A tiny explicit resident-state limit must fail before output is exposed.
	g.SpillMem = 1
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))
	_, err := vm.Exec(g, proc)
	require.Error(t, err)

	g.Free(proc, true, err)
	child.Free(proc, true, err)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestSortRollupCapacityUsesByteThreshold(t *testing.T) {
	proc := testutil.NewProcess(t)

	const rows = 2048
	values := make([]int32, rows)
	for i := range values {
		values[i] = int32(i)
	}
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
	input.SetRowCount(rows)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, nil)
	g.SortRollup = true
	// 10K selects the real byte limit. The key/output vectors for the 2048
	// distinct rows exceed this limit even though the aggregate state streams.
	g.SpillMem = 10 << 10
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))
	require.Equal(t, int64(10<<10), g.ctr.spillMem)
	_, err := vm.Exec(g, proc)
	require.Error(t, err)

	g.Free(proc, true, err)
	child.Free(proc, true, err)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestSortRollupAutoCapacityHasMinimum(t *testing.T) {
	proc := testutil.NewProcess(t)
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, nil)
	g.SortRollup = true
	// Zero means auto configuration. Keep this assertion at the contract
	// boundary rather than depending on the host's total memory.
	require.NoError(t, g.Prepare(proc))
	require.GreaterOrEqual(t, g.ctr.spillMem, int64(128<<20))

	g.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestSortRollupPrepareFailureCanResetAndPrepare(t *testing.T) {
	proc := testutil.NewProcess(t)
	var badChild, goodChild *colexec.MockOperator
	g := NewArgument()
	t.Cleanup(func() {
		g.Free(proc, false, nil)
		if badChild != nil {
			badChild.Free(proc, false, nil)
		}
		if goodChild != nil {
			goodChild.Free(proc, false, nil)
		}
		proc.Free()
	})

	floatType := types.New(types.T_float32, 5, 2)
	badInput := batch.NewWithSize(1)
	badInput.Vecs[0] = testutil.NewFloat32Vector(
		1, floatType, proc.Mp(), false, nil, []float32{1.25})
	badInput.SetRowCount(1)
	badChild = colexec.NewMockOperator().WithBatchs([]*batch.Batch{badInput})
	g.GroupBy = []*plan.Expr{colExprWithType(0, floatType)}
	g.Aggs = []aggexec.AggFuncExecExpression{countStarAgg()}
	g.NeedEval = true
	g.SortRollup = true
	g.AppendChild(badChild)
	require.Error(t, g.Prepare(proc))

	// A failed init must release the first execution's container so the same
	// operator can be reset and prepared for a later statement.
	g.Reset(proc, true, nil)
	g.Children = nil
	goodInput := batch.NewWithSize(1)
	goodInput.Vecs[0] = testutil.MakeInt32Vector([]int32{7}, nil, proc.Mp())
	goodInput.SetRowCount(1)
	goodChild = colexec.NewMockOperator().WithBatchs([]*batch.Batch{goodInput})
	g.GroupBy = []*plan.Expr{colExpr(0, types.T_int32)}
	g.AppendChild(goodChild)
	require.NoError(t, g.Prepare(proc))
	results := collectSortRollupBatches(t, g, proc)
	require.Len(t, results, 1)
	require.Equal(t, 2, results[0].RowCount())
	for _, result := range results {
		result.Clean(proc.Mp())
	}
}

// TestGroupNoGroupBy: no GROUP BY, just COUNT(*) → single row result.
func TestGroupNoGroupBy(t *testing.T) {
	proc := testutil.NewProcess(t)
	g := newGroupOp(proc, nil, []aggexec.AggFuncExecExpression{countStarAgg()})
	resetChildren(g, proc)
	require.NoError(t, g.Prepare(proc))

	var rowCount int
	for {
		result, err := vm.Exec(g, proc)
		require.NoError(t, err)
		if result.Status == vm.ExecStop || result.Batch == nil {
			break
		}
		rowCount += result.Batch.RowCount()
	}
	require.Equal(t, 1, rowCount)

	g.Free(proc, false, nil)
	// Vector memory is off-heap: the mock child's input batch counts too.
	for _, child := range g.Children {
		child.Free(proc, false, nil)
	}
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestGroupNoGroupByCountStarConsumesCompressedRowCount(t *testing.T) {
	proc := testutil.NewProcess(t)
	const rows = colexec.DefaultBatchSize * 1024
	input := batch.NewWithSize(0)
	input.SetRowCount(rows)

	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	g := newGroupOp(proc, nil, []aggexec.AggFuncExecExpression{countStarLiteralAgg()})
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))

	results := collectBatches(t, g, proc)
	require.Len(t, results, 1)
	require.Equal(t, int64(rows),
		vector.MustFixedColNoTypeCheck[int64](results[0].Vecs[0])[0])

	g.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestPreparedCountParamUsesInputRowCount(t *testing.T) {
	proc := testutil.NewProcess(t)
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("x"), false, proc.Mp()))
	proc.SetPrepareParams(params)

	makeInput := func(rows int) *batch.Batch {
		input := batch.NewWithSize(1)
		input.Vecs[0] = testutil.MakeInt32Vector(make([]int32, rows), nil, proc.Mp())
		input.SetRowCount(rows)
		return input
	}
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{makeInput(3), makeInput(2)})
	g := newGroupOp(proc, nil, []aggexec.AggFuncExecExpression{countPreparedParamAgg()})
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))

	results := collectBatches(t, g, proc)
	require.Len(t, results, 1)
	require.Len(t, results[0].Vecs, 1)
	require.Equal(t, int64(5), vector.MustFixedColNoTypeCheck[int64](results[0].Vecs[0])[0])

	g.Free(proc, false, nil)
	child.Free(proc, false, nil)
	proc.SetPrepareParams(nil)
	params.Free(proc.Mp())
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestGroupUsesReducedHashKeyAndKeepsFullOutput(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 1, 2}, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeInt32Vector([]int32{10, 11, 20}, nil, proc.Mp())
	input.SetRowCount(3)

	g := newGroupOp(proc,
		[]*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_int32)},
		[]aggexec.AggFuncExecExpression{countStarAgg()})
	g.GroupByHashKey = []int32{0}
	g.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	require.NoError(t, g.Prepare(proc))
	finals := collectBatches(t, g, proc)
	require.Len(t, finals, 1)
	require.Equal(t, 2, finals[0].RowCount())
	require.Len(t, finals[0].Vecs, 3)
	require.Equal(t, []int32{1, 2}, vector.MustFixedColNoTypeCheck[int32](finals[0].Vecs[0]))
	require.Equal(t, []int32{10, 20}, vector.MustFixedColNoTypeCheck[int32](finals[0].Vecs[1]))
	require.Equal(t, []int64{2, 1}, vector.MustFixedColNoTypeCheck[int64](finals[0].Vecs[2]))
	g.Free(proc, false, nil)
	freeChildren(g, proc)
	require.Zero(t, proc.Mp().CurrNB())
}

func BenchmarkGroupPhysicalHashKey(b *testing.B) {
	const (
		rows   = 8192
		groups = rows / 2
	)

	keys := make([]int32, rows)
	wide := make([]string, rows)
	padding := strings.Repeat("x", 96)
	for i := range rows {
		key := i % groups
		keys[i] = int32(key)
		wide[i] = fmt.Sprintf("%08d-%s", key, padding)
	}

	for _, test := range []struct {
		name    string
		hashKey []int32
	}{
		{name: "full-logical-key"},
		{name: "integer-primary-key", hashKey: []int32{0}},
	} {
		b.Run(test.name, func(b *testing.B) {
			proc := testutil.NewProcess(b)
			defer proc.Free()
			b.ReportAllocs()
			b.SetBytes(rows)

			for b.Loop() {
				b.StopTimer()
				input := batch.NewWithSize(5)
				input.Vecs[0] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
				for i := 1; i < len(input.Vecs); i++ {
					input.Vecs[i] = testutil.MakeVarcharVector(wide, nil, proc.Mp())
				}
				input.SetRowCount(rows)

				groupBy := []*plan.Expr{colExpr(0, types.T_int32)}
				for i := int32(1); i < 5; i++ {
					groupBy = append(groupBy, colExpr(i, types.T_varchar))
				}
				g := newGroupOp(proc, groupBy, []aggexec.AggFuncExecExpression{countStarAgg()})
				g.GroupByHashKey = test.hashKey
				g.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
				b.StartTimer()

				if err := g.Prepare(proc); err != nil {
					b.Fatal(err)
				}
				outputRows := 0
				for {
					result, err := vm.Exec(g, proc)
					if err != nil {
						b.Fatal(err)
					}
					if result.Status == vm.ExecStop || result.Batch == nil {
						break
					}
					outputRows += result.Batch.RowCount()
				}
				if outputRows != groups {
					b.Fatalf("unexpected group count: got %d, want %d", outputRows, groups)
				}

				b.StopTimer()
				g.Free(proc, false, nil)
				if allocated := proc.Mp().CurrNB(); allocated != 0 {
					b.Fatalf("group leaked %d bytes", allocated)
				}
				b.StartTimer()
			}
		})
	}
}

// BenchmarkGroupAccountedPhysicalHashKey is kept separate from the historical
// resident benchmark so local gates can compare a production-accounted Group
// against an unaccounted baseline without running both modes in one process.
func BenchmarkGroupAccountedPhysicalHashKey(b *testing.B) {
	const (
		rows   = 8192
		groups = rows / 2
	)

	keys := make([]int32, rows)
	wide := make([]string, rows)
	padding := strings.Repeat("x", 96)
	for i := range rows {
		key := i % groups
		keys[i] = int32(key)
		wide[i] = fmt.Sprintf("%08d-%s", key, padding)
	}

	for _, test := range []struct {
		name    string
		hashKey []int32
	}{
		{name: "full-logical-key"},
		{name: "integer-primary-key", hashKey: []int32{0}},
	} {
		b.Run("accounted/"+test.name, func(b *testing.B) {
			proc := testutil.NewProcess(b)
			defer proc.Free()
			b.ReportAllocs()
			b.SetBytes(rows)

			var generation *process.ExecutionResourceGeneration
			for b.Loop() {
				b.StopTimer()
				input := batch.NewWithSize(5)
				input.Vecs[0] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
				for i := 1; i < len(input.Vecs); i++ {
					input.Vecs[i] = testutil.MakeVarcharVector(wide, nil, proc.Mp())
				}
				input.SetRowCount(rows)

				groupBy := []*plan.Expr{colExpr(0, types.T_int32)}
				for i := int32(1); i < 5; i++ {
					groupBy = append(groupBy, colExpr(i, types.T_varchar))
				}
				g := newGroupOp(proc, groupBy,
					[]aggexec.AggFuncExecExpression{countStarAgg()})
				g.GroupByHashKey = test.hashKey
				g.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
				allocation := installGroupTestAllocation(b, g, proc, 1<<30, generation)
				generation = allocation.generation
				b.StartTimer()

				if err := g.Prepare(proc); err != nil {
					b.Fatal(err)
				}
				outputRows := 0
				for {
					result, err := vm.Exec(g, proc)
					if err != nil {
						b.Fatal(err)
					}
					if result.Status == vm.ExecStop || result.Batch == nil {
						break
					}
					outputRows += result.Batch.RowCount()
				}
				if outputRows != groups {
					b.Fatalf("unexpected group count: got %d, want %d", outputRows, groups)
				}

				b.StopTimer()
				g.Free(proc, false, nil)
				finalizeGroupTestAllocation(b, g, allocation)
				g.GetChildren(0).Free(proc, false, nil)
				if allocated := proc.Mp().CurrNB(); allocated != 0 {
					b.Fatalf("group leaked %d bytes", allocated)
				}
				b.StartTimer()
			}
		})
	}
}

func TestH0NeverRequestsGenericGroupSpill(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer func() {
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}()

	for _, tc := range []struct {
		name      string
		spillMem  int64
		allocated int
	}{
		{
			name:     "group count debug threshold",
			spillMem: 256,
		},
		{
			name:      "byte threshold",
			spillMem:  10 << 10,
			allocated: 16 << 10,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctr := container{
				mp:       proc.Mp(),
				mtyp:     H0,
				spillMem: tc.spillMem,
			}
			analyzer := process.NewAnalyzer(0, false, false, "group")

			var retained []byte
			if tc.allocated > 0 {
				var err error
				retained, err = proc.Mp().Alloc(tc.allocated, false)
				require.NoError(t, err)
				defer proc.Mp().Free(retained)
			}

			wantMem := ctr.memUsed()
			require.False(t, ctr.needSpill(analyzer))
			require.Equal(t, wantMem, analyzer.GetOpStats().MemorySize)
		})
	}
}

func TestGroupRejectsInvalidReducedHashKey(t *testing.T) {
	tests := []struct {
		name          string
		hashKey       []int32
		groupingFlags []bool
		dynamic       bool
	}{
		{name: "not a strict subset", hashKey: []int32{0, 1, 2}},
		{name: "not ordered", hashKey: []int32{1, 0}},
		{name: "out of range", hashKey: []int32{3}},
		{name: "grouping set", hashKey: []int32{0}, groupingFlags: []bool{true, false, true}},
		{name: "dynamic grouping set", hashKey: []int32{0}, dynamic: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			g := newGroupOp(proc,
				[]*plan.Expr{
					colExpr(0, types.T_int32), colExpr(1, types.T_int32), colExpr(2, types.T_int32),
				}, nil)
			g.GroupByHashKey = test.hashKey
			g.GroupingFlag = test.groupingFlags
			g.DynamicGrouping = test.dynamic
			require.Error(t, g.Prepare(proc))
			g.Free(proc, true, nil)
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestGroupDynamicGroupingForcesNullableKeys(t *testing.T) {
	proc := testutil.NewProcess(t)
	g := newGroupOp(proc, []*plan.Expr{
		colExpr(0, types.T_varchar), colExpr(1, types.T_varchar), colExpr(2, types.T_int64),
	}, nil)
	g.DynamicGrouping = true
	require.NoError(t, g.Prepare(proc))
	require.Equal(t, int32(HStr), g.ctr.mtyp)
	require.True(t, g.ctr.keyNullable)

	g.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestGroupConsumesReusableGroupingSetProjectionBatches(t *testing.T) {
	proc := testutil.NewProcess(t)
	input := batch.NewWithSize(3)
	input.Vecs[0] = testutil.MakeVarcharVector([]string{"a", "b"}, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeVarcharVector([]string{"x", "y"}, nil, proc.Mp())
	input.Vecs[2] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	input.SetRowCount(2)

	expand := projection.NewArgument()
	expand.ProjectList = []*plan.Expr{
		colExpr(0, types.T_varchar), colExpr(1, types.T_varchar),
		colExpr(2, types.T_int32), {
			Typ:  plan.Type{Id: int32(types.T_bool), NotNullable: true},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Bval{Bval: false}}},
		}, {
			Typ:  plan.Type{Id: int32(types.T_int64), NotNullable: true},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}},
		},
	}
	expand.GroupingSetCount = 3
	expand.GroupingFlags = []bool{true, true, true, false, false, false}
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	expand.AppendChild(child)
	require.NoError(t, expand.Prepare(proc))

	g := newGroupOp(proc, []*plan.Expr{
		colExpr(0, types.T_varchar), colExpr(1, types.T_varchar), colExpr(4, types.T_int64),
	}, []aggexec.AggFuncExecExpression{sumAgg(2)})
	g.NeedEval = false
	g.DynamicGrouping = true
	g.AppendChild(expand)
	require.NoError(t, g.Prepare(proc))
	partialOutputs := collectBatches(t, g, proc)
	partials := make([]*batch.Batch, len(partialOutputs))
	for i := range partialOutputs {
		partials[i] = cloneBatch(t, proc, partialOutputs[i])
	}

	g.Free(proc, false, nil)
	expand.Free(proc, false, nil)
	child.Free(proc, false, nil)

	mergeChild := colexec.NewMockOperator().WithBatchs(partials)
	merge := newMergeGroupOf(g, []aggexec.AggFuncExecExpression{sumAgg(2)})
	merge.GroupingAware = true
	merge.AppendChild(mergeChild)
	require.NoError(t, merge.Prepare(proc))
	outputs := collectBatches(t, merge, proc)
	rows := 0
	setCounts := map[int64]int{}
	for _, output := range outputs {
		rows += output.RowCount()
		for _, setID := range vector.MustFixedColNoTypeCheck[int64](output.Vecs[2]) {
			setCounts[setID]++
		}
	}
	require.Equal(t, 5, rows)
	require.Equal(t, map[int64]int{0: 2, 1: 2, 2: 1}, setCounts)

	merge.Free(proc, false, nil)
	mergeChild.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestGroupPreservesEmptyGroupingSetAcrossPartialMerge(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(func() {
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	child := colexec.NewMockOperator()
	t.Cleanup(func() { child.Free(proc, false, nil) })
	expand := projection.NewArgument()
	t.Cleanup(func() { expand.Free(proc, false, nil) })
	expand.ProjectList = []*plan.Expr{
		colExpr(0, types.T_varchar), colExpr(1, types.T_int32), {
			Typ:  plan.Type{Id: int32(types.T_bool), NotNullable: true},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Bval{Bval: false}}},
		}, {
			Typ:  plan.Type{Id: int32(types.T_int64), NotNullable: true},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}},
		},
	}
	expand.GroupingSetCount = 2
	expand.GroupingFlags = []bool{true, false}
	expand.AppendChild(child)
	require.NoError(t, expand.Prepare(proc))

	aggs := []aggexec.AggFuncExecExpression{countStarAgg(), sumAgg(1)}
	partialGroup := newGroupOp(proc, []*plan.Expr{
		colExpr(0, types.T_varchar), colExpr(3, types.T_int64),
	}, aggs)
	partialGroup.NeedEval = false
	partialGroup.DynamicGrouping = true
	t.Cleanup(func() { partialGroup.Free(proc, false, nil) })
	partialGroup.AppendChild(expand)
	require.NoError(t, partialGroup.Prepare(proc))
	partialOutputs := collectBatches(t, partialGroup, proc)
	require.Len(t, partialOutputs, 1)
	// Multiple empty CN partitions must merge to one empty aggregate state.
	partials := []*batch.Batch{
		cloneBatch(t, proc, partialOutputs[0]),
		cloneBatch(t, proc, partialOutputs[0]),
	}
	partialsOwned := true
	t.Cleanup(func() {
		if partialsOwned {
			for _, partial := range partials {
				partial.Clean(proc.Mp())
			}
		}
	})
	// Mix a local partial with a remote partial: both must merge into the
	// single empty grouping-set identity.
	var wire bytes.Buffer
	_, err := partials[1].MarshalBinaryWithBuffer(&wire, true)
	require.NoError(t, err)
	partials[1].Clean(proc.Mp())
	partials[1] = batch.NewWithSize(0)
	require.NoError(t, partials[1].UnmarshalBinaryWithAnyMp(wire.Bytes(), proc.Mp()))

	mergeChild := colexec.NewMockOperator().WithBatchs(partials)
	t.Cleanup(func() { mergeChild.Free(proc, false, nil) })
	partialsOwned = false
	merge := newMergeGroupOf(partialGroup, aggs)
	t.Cleanup(func() { merge.Free(proc, false, nil) })
	merge.GroupingAware = true
	merge.EmptyGroupingSetIDs = []int64{1}
	merge.GroupByTypes = []types.Type{
		*partials[0].Vecs[0].GetType(), *partials[0].Vecs[1].GetType(),
	}
	merge.AppendChild(mergeChild)
	require.NoError(t, merge.Prepare(proc))
	outputs := collectBatches(t, merge, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, 1, outputs[0].RowCount())
	require.True(t, outputs[0].Vecs[0].IsNull(0))
	require.Equal(t, int64(1), vector.GetFixedAtNoTypeCheck[int64](outputs[0].Vecs[1], 0))
	require.Equal(t, int64(0), vector.GetFixedAtNoTypeCheck[int64](outputs[0].Vecs[2], 0))
	require.True(t, outputs[0].Vecs[3].IsNull(0))

}

func TestGroupCreatesLegacyEmptyGroupingSet(t *testing.T) {
	proc := testutil.NewProcess(t)
	child := colexec.NewMockOperator()
	group := newGroupOp(proc, []*plan.Expr{
		colExpr(0, types.T_varchar), colExpr(1, types.T_int32),
	}, []aggexec.AggFuncExecExpression{countStarAgg(), sumAgg(1)})
	group.GroupingFlag = []bool{false, false}
	group.AppendChild(child)
	require.NoError(t, group.Prepare(proc))

	outputs := collectBatches(t, group, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, 1, outputs[0].RowCount())
	require.True(t, outputs[0].Vecs[0].IsNull(0))
	require.True(t, outputs[0].Vecs[1].IsNull(0))
	require.Equal(t, int64(0), vector.GetFixedAtNoTypeCheck[int64](outputs[0].Vecs[2], 0))
	require.True(t, outputs[0].Vecs[3].IsNull(0))

	group.Free(proc, false, nil)
	child.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeGroupCreatesEmptyGroupingSetsWithoutPartials(t *testing.T) {
	proc := testutil.NewProcess(t)
	child := colexec.NewMockOperator()
	aggs := []aggexec.AggFuncExecExpression{countStarAgg(), sumAgg(1)}
	merge := newMergeGroupOp(aggs)
	merge.GroupingAware = true
	merge.EmptyGroupingSetIDs = []int64{1, 2}
	merge.GroupByTypes = []types.Type{types.T_varchar.ToType(), types.T_int64.ToType()}
	merge.AppendChild(child)
	require.NoError(t, merge.Prepare(proc))

	assertOutput := func() {
		outputs := collectBatches(t, merge, proc)
		require.Len(t, outputs, 1)
		require.Equal(t, 2, outputs[0].RowCount())
		for row := 0; row < outputs[0].RowCount(); row++ {
			require.True(t, outputs[0].Vecs[0].IsNull(uint64(row)))
			require.Equal(t, int64(0), vector.GetFixedAtNoTypeCheck[int64](outputs[0].Vecs[2], row))
			require.True(t, outputs[0].Vecs[3].IsNull(uint64(row)))
		}
		require.Equal(t, []int64{1, 2}, vector.MustFixedColNoTypeCheck[int64](outputs[0].Vecs[1]))
	}
	assertOutput()

	merge.Reset(proc, false, nil)
	child.Reset(proc, false, nil)
	require.NoError(t, merge.Prepare(proc))
	assertOutput()

	merge.Free(proc, false, nil)
	child.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeGroupCreatesLegacyEmptyGroupingSetWithoutPartials(t *testing.T) {
	proc := testutil.NewProcess(t)
	child := colexec.NewMockOperator()
	merge := newMergeGroupOp(
		[]aggexec.AggFuncExecExpression{countStarAgg(), sumAgg(1)})
	merge.GroupingAware = true
	merge.EmptyGroupingSet = true
	merge.GroupByTypes = []types.Type{types.T_varchar.ToType(), types.T_int32.ToType()}
	merge.AppendChild(child)
	require.NoError(t, merge.Prepare(proc))

	outputs := collectBatches(t, merge, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, 1, outputs[0].RowCount())
	require.True(t, outputs[0].Vecs[0].IsNull(0))
	require.True(t, outputs[0].Vecs[1].IsNull(0))
	require.Equal(t, int64(0), vector.GetFixedAtNoTypeCheck[int64](outputs[0].Vecs[2], 0))
	require.True(t, outputs[0].Vecs[3].IsNull(0))

	merge.Free(proc, false, nil)
	child.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeGroupDoesNotCreateOrdinaryEmptyKeyedGroup(t *testing.T) {
	proc := testutil.NewProcess(t)
	child := colexec.NewMockOperator()
	merge := newMergeGroupOp([]aggexec.AggFuncExecExpression{countStarAgg()})
	merge.GroupingAware = true
	merge.AppendChild(child)
	require.NoError(t, merge.Prepare(proc))
	require.Empty(t, collectBatches(t, merge, proc))

	merge.Free(proc, false, nil)
	child.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeGroupRejectsMalformedEmptyGroupingSetMetadata(t *testing.T) {
	for _, test := range []struct {
		name     string
		aware    bool
		ids      []int64
		types    []types.Type
		wantText string
	}{
		{
			name: "not grouping aware", ids: []int64{1},
			types:    []types.Type{types.T_int32.ToType(), types.T_int64.ToType()},
			wantText: "invalid empty grouping-set merge metadata",
		},
		{
			name: "duplicate ids", aware: true, ids: []int64{1, 1},
			types:    []types.Type{types.T_int32.ToType(), types.T_int64.ToType()},
			wantText: "strictly increasing",
		},
		{
			name: "wrong set id type", aware: true, ids: []int64{1},
			types:    []types.Type{types.T_int32.ToType(), types.T_uint64.ToType()},
			wantText: "invalid empty grouping-set merge metadata",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			merge := newMergeGroupOp(nil)
			merge.GroupingAware = test.aware
			merge.EmptyGroupingSetIDs = test.ids
			merge.GroupByTypes = test.types
			err := merge.Prepare(proc)
			require.ErrorContains(t, err, test.wantText)
			merge.Free(proc, true, err)
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestMergeGroupUsesDeclaredGroupingDomainAcrossPartialBatches(t *testing.T) {
	proc := testutil.NewProcess(t)

	var producer *Group
	makePartial := func(key *vector.Vector, setID int64, value int32) *batch.Batch {
		input := batch.NewWithSize(4)
		input.Vecs[0] = key
		input.Vecs[1] = testutil.MakeInt32Vector([]int32{value}, nil, proc.Mp())
		input.Vecs[2] = testutil.MakeBoolVector([]bool{false}, nil, proc.Mp())
		input.Vecs[3] = testutil.MakeInt64Vector([]int64{setID}, nil, proc.Mp())
		input.SetRowCount(1)

		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
		partialGroup := newGroupOp(proc, []*plan.Expr{
			colExprWithType(0, *key.GetType()), colExpr(3, types.T_int64),
		}, []aggexec.AggFuncExecExpression{sumAgg(1)})
		partialGroup.NeedEval = false
		partialGroup.DynamicGrouping = true
		partialGroup.AppendChild(child)
		require.NoError(t, partialGroup.Prepare(proc))
		outputs := collectBatches(t, partialGroup, proc)
		require.Len(t, outputs, 1)
		partial := cloneBatch(t, proc, outputs[0])
		partialGroup.Free(proc, false, nil)
		child.Free(proc, false, nil)
		producer = partialGroup
		return partial
	}

	// Keep the key type identical to the group-by expression type; a
	// rolled-up key is a plain NULL constant of that type.
	keyType := types.T_varchar.ToType()
	activeKey := vector.NewVec(keyType, proc.Mp())
	require.NoError(t, vector.AppendBytes(activeKey, []byte("active"), false, proc.Mp()))
	active := makePartial(activeKey, 0, 2)
	rolled := makePartial(vector.NewConstNull(keyType, 1, proc.Mp()), 1, 3)

	mergeChild := colexec.NewMockOperator().WithBatchs(
		[]*batch.Batch{active, rolled})
	merge := newMergeGroupOf(producer, []aggexec.AggFuncExecExpression{sumAgg(2)})
	merge.GroupingAware = true
	merge.AppendChild(mergeChild)
	require.NoError(t, merge.Prepare(proc))
	outputs := collectBatches(t, merge, proc)
	rows := 0
	for _, output := range outputs {
		rows += output.RowCount()
	}
	require.Equal(t, 2, rows)

	merge.Free(proc, false, nil)
	mergeChild.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeGroupUsesReducedHashKey(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	makeInput := func(payload int32) *batch.Batch {
		input := batch.NewWithSize(4)
		input.Vecs[0] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
		input.Vecs[1] = testutil.MakeInt32Vector([]int32{payload}, nil, proc.Mp())
		input.Vecs[2] = testutil.MakeInt32Vector([]int32{2}, nil, proc.Mp())
		input.Vecs[3] = testutil.MakeInt32Vector([]int32{3}, nil, proc.Mp())
		input.SetRowCount(1)
		return input
	}

	partials := make([]*batch.Batch, 0, 2)
	var producer *Group
	for _, payload := range []int32{10, 11} {
		input := makeInput(payload)
		partial := newGroupOp(proc,
			[]*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_int32), colExpr(2, types.T_int32), colExpr(3, types.T_int32)},
			[]aggexec.AggFuncExecExpression{countStarAgg()})
		partial.NeedEval = false
		partial.GroupByHashKey = []int32{0, 2, 3}
		partial.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
		require.NoError(t, partial.Prepare(proc))
		outputs := collectBatches(t, partial, proc)
		require.Len(t, outputs, 1)
		partials = append(partials, cloneBatch(t, proc, outputs[0]))
		partial.Free(proc, false, nil)
		input.Clean(proc.Mp())
		producer = partial
	}

	merge := newMergeGroupOf(producer, []aggexec.AggFuncExecExpression{countStarAgg()})
	merge.GroupByHashKey = []int32{0, 2, 3}
	merge.AppendChild(colexec.NewMockOperator().WithBatchs(partials))
	require.NoError(t, merge.Prepare(proc))
	finals := collectBatches(t, merge, proc)
	require.Len(t, finals, 1)
	require.Equal(t, 1, finals[0].RowCount())
	require.Equal(t, int32(1), vector.MustFixedColNoTypeCheck[int32](finals[0].Vecs[0])[0])
	require.Equal(t, int32(10), vector.MustFixedColNoTypeCheck[int32](finals[0].Vecs[1])[0])
	require.Equal(t, int64(2), vector.MustFixedColNoTypeCheck[int64](finals[0].Vecs[4])[0])
	merge.Free(proc, false, nil)
	for _, partial := range partials {
		partial.Clean(proc.Mp())
	}
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeGroupDeduplicatesCountDistinctAcrossPartialGroups(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	var producer *Group
	buildPartial := func(groups, values []int32, nulls []uint64) *batch.Batch {
		input := batch.NewWithSize(2)
		input.Vecs[0] = testutil.MakeInt32Vector(groups, nil, proc.Mp())
		input.Vecs[1] = testutil.MakeInt32Vector(values, nulls, proc.Mp())
		input.SetRowCount(len(groups))
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
		partial := newGroupOp(
			proc,
			[]*plan.Expr{colExpr(0, types.T_int32)},
			[]aggexec.AggFuncExecExpression{countDistinctAgg(1)},
		)
		partial.NeedEval = false
		partial.AppendChild(child)
		require.NoError(t, partial.Prepare(proc))
		outputs := collectBatches(t, partial, proc)
		require.Len(t, outputs, 1)
		result := cloneBatch(t, proc, outputs[0])
		partial.Free(proc, false, nil)
		child.Free(proc, false, nil)
		producer = partial
		return result
	}

	partials := []*batch.Batch{
		buildPartial([]int32{1, 1, 2, 3}, []int32{1, 2, 7, 0}, []uint64{3}),
		buildPartial([]int32{1, 1, 2, 2, 3}, []int32{2, 3, 7, 8, 0}, []uint64{4}),
	}
	child := colexec.NewMockOperator().WithBatchs(partials)
	merge := newMergeGroupOf(producer, []aggexec.AggFuncExecExpression{countDistinctAgg(1)})
	merge.AppendChild(child)
	require.NoError(t, merge.Prepare(proc))
	finals := collectBatches(t, merge, proc)
	require.Len(t, finals, 1)
	require.Equal(t, []int32{1, 2, 3}, vector.MustFixedColNoTypeCheck[int32](finals[0].Vecs[0]))
	require.Equal(t, []int64{3, 2, 0}, vector.MustFixedColNoTypeCheck[int64](finals[0].Vecs[1]))

	merge.Free(proc, false, nil)
	child.Free(proc, false, nil)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestGroupSpillReloadUsesReducedHashKey(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// Cross the explicit 64-group spill threshold; larger inputs repeat the same reduced-key oracle.
	const groups = 65
	keys := make([]int32, groups*2)
	payloads := make([]int32, groups*2)
	for i := range groups {
		keys[i], keys[i+groups] = int32(i), int32(i)
		payloads[i], payloads[i+groups] = int32(i), int32(i+groups)
	}
	input := batch.NewWithSize(4)
	input.Vecs[0] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeInt32Vector(payloads, nil, proc.Mp())
	input.Vecs[2] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
	input.Vecs[3] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
	input.SetRowCount(len(keys))

	g := newGroupOp(proc,
		[]*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_int32), colExpr(2, types.T_int32), colExpr(3, types.T_int32)},
		[]aggexec.AggFuncExecExpression{countStarAgg()})
	g.GroupByHashKey = []int32{0, 2, 3}
	g.SpillMem = 64
	g.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	require.NoError(t, g.Prepare(proc))

	rows := 0
	for {
		result, err := vm.Exec(g, proc)
		require.NoError(t, err)
		if result.Status == vm.ExecStop || result.Batch == nil {
			break
		}
		rows += result.Batch.RowCount()
		for _, count := range vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[4]) {
			require.Equal(t, int64(2), count)
		}
	}
	require.Equal(t, groups, rows)
	require.Positive(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillReloadRecords"])
	g.Free(proc, false, nil)
	freeChildren(g, proc)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestGroupedOrderedPercentileSpill(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	const (
		groupCount   = 8192
		rowsPerGroup = 2
	)
	keys := make([]int32, groupCount*rowsPerGroup)
	groupCopies := make([]int32, len(keys))
	values := make([]int64, len(keys))
	for group := 0; group < groupCount; group++ {
		for row := 0; row < rowsPerGroup; row++ {
			idx := group*rowsPerGroup + row
			keys[idx] = int32(group)
			groupCopies[idx] = 0
			values[idx] = int64(row)
		}
	}

	input := batch.NewWithSize(3)
	input.Vecs[0] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeInt64Vector(values, nil, proc.Mp())
	input.Vecs[2] = testutil.MakeInt32Vector(groupCopies, nil, proc.Mp())
	input.SetRowCount(len(keys))
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	g := newGroupOp(
		proc,
		[]*plan.Expr{colExpr(0, types.T_int32), colExpr(2, types.T_int32)},
		[]aggexec.AggFuncExecExpression{
			orderedPercentileAgg(aggexec.AggIdOfPercentileCont, 1, []byte("0.5"), false),
		},
	)
	g.GroupByHashKey = []int32{0}
	// Keep the threshold below the group/hash working set so the generic
	// spill/reload path is exercised while retaining all percentile values.
	g.SpillMem = 4096
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))
	defer func() {
		g.Free(proc, false, nil)
		child.Free(proc, false, nil)
	}()

	seen := make(map[int32]float64, groupCount)
	for {
		result, err := vm.Exec(g, proc)
		require.NoError(t, err)
		if result.Status == vm.ExecStop || result.Batch == nil {
			break
		}
		output := result.Batch
		if output.IsEmpty() {
			continue
		}
		keysOut := vector.MustFixedColNoTypeCheck[int32](output.Vecs[0])
		valuesOut := vector.MustFixedColNoTypeCheck[float64](output.Vecs[2])
		for i, key := range keysOut {
			seen[key] = valuesOut[i]
		}
	}
	require.Len(t, seen, groupCount)
	for key, value := range seen {
		require.Equal(t, float64(rowsPerGroup-1)/2, value, "group %d", key)
	}
	require.Positive(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillReloadRecords"])
}

func TestDistinctGroupConcatUsesConfiguredSpillThreshold(t *testing.T) {
	var ctr container
	ctr.setSpillMem(123, 2)
	require.Equal(t, int64(123), ctr.spillMem)
	require.False(t, ctr.autoSpill)

	ctr.setSpillMem(0, 0)
	threshold := ctr.spillMem
	require.GreaterOrEqual(t, threshold, colexec.AutoSpillTarget(0))
	require.True(t, ctr.autoSpill)

	ctr.setSpillMem(0, 3)
	require.Equal(t, threshold/3, ctr.spillMem)
	require.True(t, ctr.autoSpill)

	// A final merge registers as a single lane. Recomputing its target
	// must not give it the entire trigger shared with the two partials.
	gen, err := process.MustNewExecutionResourceBudget(1<<60, 1<<60).OpenGeneration(1)
	require.NoError(t, err)
	defer gen.Close()
	ctr.budget, ctr.mtyp = gen, H8
	require.NoError(t, ctr.ensureMemoryGrowthParticipant(1))
	defer ctr.releaseMemoryGrowthParticipant()
	require.Equal(t, threshold/3, ctr.spillMem)
}

func TestH0OrderedGroupConcatSpillsIndependently(t *testing.T) {
	proc := testutil.NewProcess(t)

	const rows = 512
	values := make([]string, rows)
	orderKeys := make([]int64, rows)
	for i := range rows {
		values[i] = fmt.Sprintf("%04d-%s", i, strings.Repeat("x", 256))
		orderKeys[i] = int64(rows - i)
	}
	input := batch.NewWithSize(3)
	input.Vecs[0] = testutil.MakeInt32Vector(make([]int32, rows), nil, proc.Mp())
	input.Vecs[1] = testutil.MakeVarcharVector(values, nil, proc.Mp())
	input.Vecs[2] = testutil.MakeInt64Vector(orderKeys, nil, proc.Mp())
	input.SetRowCount(rows)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	g := newGroupOp(proc, nil, []aggexec.AggFuncExecExpression{orderedGroupConcatAgg(false)})
	// ConfigureGroupConcatH0Spill clamps this to its independent run-size floor.
	g.SpillMem = 1
	g.AppendChild(child)
	allocation := installGroupTestAllocation(t, g, proc, 128<<20)
	t.Cleanup(func() {
		g.Free(proc, false, nil)
		require.Zero(t, allocation.account.Snapshot().Used)
		finalizeGroupTestAllocation(t, g, allocation)
		child.Free(proc, false, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	require.NoError(t, g.Prepare(proc))
	outputs := collectBatches(t, g, proc)
	require.Len(t, outputs, 1)
	parts := strings.Split(string(outputs[0].Vecs[0].GetBytesAt(0)), "|")
	require.Len(t, parts, rows)
	require.Equal(t, values[rows-1], parts[0])
	require.Equal(t, values[0], parts[rows-1])
	require.Positive(t, g.OpAnalyzer.GetOpStats().SpillRows)
	require.Positive(t, g.OpAnalyzer.GetOpStats().SpillSize)
	require.Zero(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillWriteCalls"])
}

func TestH0OrderedPercentileSpillsIndependently(t *testing.T) {
	proc := testutil.NewProcess(t)

	const rows = 20001
	values := make([]int64, rows)
	for i := range values {
		values[i] = int64(rows - i - 1)
	}
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt64Vector(values, nil, proc.Mp())
	input.SetRowCount(rows)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	g := newGroupOp(proc, nil, []aggexec.AggFuncExecExpression{
		orderedPercentileAgg(aggexec.AggIdOfPercentileCont, 0, []byte("0.5"), false),
		orderedPercentileAgg(aggexec.AggIdOfPercentileDisc, 0, []byte("0.95"), true),
	})
	g.SpillMem = 1
	g.AppendChild(child)
	allocation := installGroupTestAllocation(t, g, proc, 128<<20)
	t.Cleanup(func() {
		g.Free(proc, false, nil)
		require.Zero(t, allocation.account.Snapshot().Used)
		finalizeGroupTestAllocation(t, g, allocation)
		child.Free(proc, false, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	require.NoError(t, g.Prepare(proc))
	outputs := collectBatches(t, g, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, 10000.0, vector.GetFixedAtNoTypeCheck[float64](outputs[0].Vecs[0], 0))
	require.Equal(t, int64(1000), vector.GetFixedAtNoTypeCheck[int64](outputs[0].Vecs[1], 0))
	require.Positive(t, g.OpAnalyzer.GetOpStats().SpillRows)
	require.Positive(t, g.OpAnalyzer.GetOpStats().SpillSize)
	require.Zero(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillWriteCalls"])
}

func TestSingleHotGroupOrderedPercentileSpillsAfterHashSpillLimit(t *testing.T) {
	proc := testutil.NewProcess(t)

	const rows = 20001
	keys := make([]int32, rows)
	values := make([]int64, rows)
	for i := range values {
		values[i] = int64(rows - i - 1)
	}
	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeInt64Vector(values, nil, proc.Mp())
	input.SetRowCount(rows)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	g := newGroupOp(
		proc,
		[]*plan.Expr{colExpr(0, types.T_int32)},
		[]aggexec.AggFuncExecExpression{
			orderedPercentileAgg(aggexec.AggIdOfPercentileCont, 1, []byte("0.5"), false),
		},
	)
	g.SpillMem = 1
	g.AppendChild(child)
	allocation := installGroupTestAllocation(t, g, proc, 128<<20)
	t.Cleanup(func() {
		g.Free(proc, false, nil)
		require.Zero(t, allocation.account.Snapshot().Used)
		finalizeGroupTestAllocation(t, g, allocation)
		child.Free(proc, false, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	require.NoError(t, g.Prepare(proc))
	outputs := collectBatches(t, g, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, int32(0), vector.GetFixedAtNoTypeCheck[int32](outputs[0].Vecs[0], 0))
	require.Equal(t, 10000.0, vector.GetFixedAtNoTypeCheck[float64](outputs[0].Vecs[1], 0))
	require.Positive(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillMaxLevel"])
	require.Positive(t, g.OpAnalyzer.GetOpStats().SpillRows)
}

func TestGroupSpillReloadKeepsPreallocationBounded(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	const rows = 65536
	values := make([]int32, rows)
	for i := range values {
		values[i] = int32(i)
	}
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
	input.SetRowCount(rows)

	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, []aggexec.AggFuncExecExpression{countStarAgg()})
	// Values below 10K are interpreted as a group-count spill threshold.
	// One large input batch therefore establishes a 65,536-group high-water
	// mark, while each of the 32 reload buckets is only about 2K groups.
	g.SpillMem = 4096
	g.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}))
	require.NoError(t, g.Prepare(proc))

	var outputRows int
	for {
		result, err := vm.Exec(g, proc)
		require.NoError(t, err)
		if result.Status == vm.ExecStop || result.Batch == nil {
			break
		}
		outputRows += result.Batch.RowCount()
	}

	require.Equal(t, rows, outputRows)
	require.Equal(t, uint64(rows), g.ctr.spillHashPreAllocSize)
	extra := g.OpAnalyzer.GetOpStats().ExtraStats
	require.Positive(t, extra["GroupSpillWriteCalls"])
	require.Positive(t, extra["GroupSpillWriteNanos"])
	require.Positive(t, extra["GroupSpillSerializedBytes"])
	require.Positive(t, extra["GroupSpillAggChunkHeadersOmitted"])
	require.Positive(t, extra["GroupSpillReloadBuckets"])
	require.Positive(t, extra["GroupSpillReloadRecords"])
	require.Positive(t, extra["GroupSpillAggExecReuseRecords"])
	require.Equal(t, int64(rows), extra["GroupSpillReloadRows"])
	require.Equal(t, int64(rows), extra["GroupSpillMaxGroups"])
	require.Greater(t, extra["GroupSpillPreallocRows"], int64(aggHtPreAllocSize))
	require.Positive(t, extra["GroupSpillReloadNanos"])
	require.Equal(t, int64(1), extra["GroupHashBuildGrowthBatches"])
	require.Positive(t, extra["GroupHashBuildGrowthBytes"])
	// The unaccounted compatibility execution still reuses scratch/read-ahead
	// until terminal cleanup so repeated spill waves do not add GC churn.
	require.NotZero(t, cap(g.ctr.spillHashCodes))
	require.NotZero(t, cap(g.ctr.spillFlagFlat))
	require.NotZero(t, cap(g.ctr.spillBucketRows))
	require.NotNil(t, g.ctr.spillReader)
	require.NotNil(t, g.ctr.spillReader.buffer)
	require.NotZero(t, g.ctr.spillReader.buffer.Cap())
	g.Free(proc, false, nil)
	freeChildren(g, proc)
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestGroupSpillPartitionFanoutFollowsStateShape(t *testing.T) {
	ctr := container{}
	require.Equal(t, spillDistinctNumBuckets, ctr.spillPartitionCount())

	ctr.aggList = make([]aggexec.GroupAggFuncExec, 1)
	require.Equal(t, spillNumBuckets, ctr.spillPartitionCount())
}

func TestGroupSpillPartitionFanoutStaysStableAcrossWaves(t *testing.T) {
	ctr := container{
		// Aggregate state is released between spill waves, but an active bucket
		// set remains authoritative for the record format of that spill pass.
		currentSpillBkt: make([]*spillBucket, spillNumBuckets),
	}
	hashes := []uint64{0, 1, 1 << 32, ^uint64(0)}
	original := append([]uint64(nil), hashes...)
	ctr.computeBucketIndex(hashes, 2)

	multiplier := uint64(0x9e3779b97f4a7c15) + 2*2
	for i := range hashes {
		require.Equal(t,
			(original[i]*multiplier)>>(64-spillMaskBits),
			hashes[i],
		)
	}
}

func TestGroupSpillReloadHonorsCancellationAfterInput(t *testing.T) {
	proc := testutil.NewProcess(t)

	const rows = 65536
	values := make([]int32, rows)
	for i := range values {
		values[i] = int32(i)
	}
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
	input.SetRowCount(rows)

	ctx, cancel := context.WithCancel(proc.Ctx)
	proc.Ctx = ctx
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}).WithEndOfDataCallback(cancel)
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, []aggexec.AggFuncExecExpression{countStarAgg()})
	g.SpillMem = 4096
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))

	t.Cleanup(func() {
		g.Free(proc, true, context.Canceled)
		child.Free(proc, true, context.Canceled)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	result, err := vm.Exec(g, proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)
	require.Zero(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillReloadBuckets"])
}

func TestGroupSpillWriteHonorsCancellationAfterInputBatch(t *testing.T) {
	proc := testutil.NewProcess(t)
	baseCtx := proc.Ctx
	ctx, cancel := context.WithCancel(baseCtx)
	proc.Ctx = ctx

	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{4, 1, 3, 2}, nil, proc.Mp())
	input.SetRowCount(4)
	child := colexec.NewMockOperator().
		WithBatchs([]*batch.Batch{input}).
		WithBatchCallback(func(int) { cancel() })
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, []aggexec.AggFuncExecExpression{countStarAgg()})
	g.SpillMem = 1
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))

	t.Cleanup(func() {
		proc.Ctx = baseCtx
		g.Free(proc, true, context.Canceled)
		child.Free(proc, true, context.Canceled)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	result, err := vm.Exec(g, proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)
	require.Zero(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillRecords"])
	require.Nil(t, g.ctr.currentSpillBkt)
}

func TestGroupStreamingDoesNotPublishAfterInputCancellation(t *testing.T) {
	proc := testutil.NewProcess(t)
	baseCtx := proc.Ctx
	ctx, cancel := context.WithCancel(baseCtx)
	proc.Ctx = ctx

	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{4, 1, 3, 2}, nil, proc.Mp())
	input.SetRowCount(4)
	child := colexec.NewMockOperator().
		WithBatchs([]*batch.Batch{input}).
		WithBatchCallback(func(int) { cancel() })
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, []aggexec.AggFuncExecExpression{countStarAgg()})
	g.NeedEval = false
	g.SpillMem = 1
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))

	t.Cleanup(func() {
		proc.Ctx = baseCtx
		g.Free(proc, true, context.Canceled)
		child.Free(proc, true, context.Canceled)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	result, err := vm.Exec(g, proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)
	require.Equal(t, vm.Eval, g.ctr.state)
	require.Zero(t, g.ctr.currBatchIdx)
	require.NotEmpty(t, g.ctr.groupByBatches)
	require.Len(t, g.ctr.groupByBatches[0].Vecs, 1, "no aggregate state columns are appended")

	g.Reset(proc, true, context.Canceled)
	require.Nil(t, g.ctr.mp)
	child.Free(proc, true, context.Canceled)

	proc.Ctx = baseCtx
	fresh := batch.NewWithSize(1)
	fresh.Vecs[0] = testutil.MakeInt32Vector([]int32{8, 5, 7, 6}, nil, proc.Mp())
	fresh.SetRowCount(4)
	child = colexec.NewMockOperator().WithBatchs([]*batch.Batch{fresh})
	g.Children = nil
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))

	freshResult, err := vm.Exec(g, proc)
	require.NoError(t, err)
	require.NotNil(t, freshResult.Batch)
	require.Equal(t, 4, freshResult.Batch.RowCount())

	end, err := vm.Exec(g, proc)
	require.NoError(t, err)
	require.Nil(t, end.Batch)
}

func TestGroupSpillWriteStopsAtBucketBoundary(t *testing.T) {
	proc := testutil.NewProcess(t)
	baseCtx := proc.Ctx
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, []aggexec.AggFuncExecExpression{countStarAgg()})
	g.SpillMem = 1
	require.NoError(t, g.Prepare(proc))

	const rows = 1024
	values := make([]int32, rows)
	for i := range values {
		values[i] = int32(i)
	}
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
	input.SetRowCount(rows)
	cleaned := false
	t.Cleanup(func() {
		if cleaned {
			return
		}
		proc.Ctx = baseCtx
		g.Free(proc, true, context.Canceled)
		input.Clean(proc.Mp())
		proc.Free()
	})
	needSpill, err := g.buildOneBatch(proc, input)
	require.NoError(t, err)
	require.True(t, needSpill)

	hashCodes := make([]uint64, g.ctr.hr.Hash.GroupCount())
	hashCodes = g.ctr.hr.Hash.FillGroupHashes(hashCodes)
	g.ctr.computeBucketIndex(hashCodes, 1)
	usedBuckets := make(map[int]struct{})
	firstBucket := spillNumBuckets
	for _, hashCode := range hashCodes {
		bucketIndex := int(hashCode & (spillNumBuckets - 1))
		usedBuckets[bucketIndex] = struct{}{}
		firstBucket = min(firstBucket, bucketIndex)
	}
	require.Greater(t, len(usedBuckets), 1)

	g.ctr.currentSpillBkt = make([]*spillBucket, spillNumBuckets)
	for i := range g.ctr.currentSpillBkt {
		g.ctr.currentSpillBkt[i] = &spillBucket{lv: 1, name: fmt.Sprintf("cancel-boundary-%d", i)}
	}
	file, err := os.CreateTemp(t.TempDir(), "group-cancel-boundary-*")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(baseCtx)
	writer := &cancelAfterWriteWriter{cancel: cancel}
	g.ctr.currentSpillBkt[firstBucket].file = file
	g.ctr.currentSpillBkt[firstBucket].writer = bufio.NewWriterSize(writer, 1)
	proc.Ctx = ctx

	_, _, err = g.ctr.spillDataToDisk(proc, g.OpAnalyzer, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Positive(t, writer.writes)
	require.Equal(t, int64(1), g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillRecords"])

	proc.Ctx = baseCtx
	g.Free(proc, true, context.Canceled)
	input.Clean(proc.Mp())
	proc.Free()
	cleaned = true
	require.Zero(t, proc.Mp().CurrNB())
}

func TestGroupSpillWriteStopsAfterLastBucket(t *testing.T) {
	proc := testutil.NewProcess(t)
	baseCtx := proc.Ctx
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, []aggexec.AggFuncExecExpression{countStarAgg()})
	g.SpillMem = 1
	require.NoError(t, g.Prepare(proc))

	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
	input.SetRowCount(1)
	t.Cleanup(func() {
		proc.Ctx = baseCtx
		if g.ctr.mp != nil {
			g.Free(proc, true, context.Canceled)
		}
		input.Clean(proc.Mp())
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	needSpill, err := g.buildOneBatch(proc, input)
	require.NoError(t, err)
	require.True(t, needSpill)
	hashCodes := make([]uint64, g.ctr.hr.Hash.GroupCount())
	hashCodes = g.ctr.hr.Hash.FillGroupHashes(hashCodes)
	g.ctr.computeBucketIndex(hashCodes, 1)
	require.Len(t, hashCodes, 1)
	bucketIndex := int(hashCodes[0] & (spillNumBuckets - 1))

	g.ctr.currentSpillBkt = make([]*spillBucket, spillNumBuckets)
	for i := range g.ctr.currentSpillBkt {
		g.ctr.currentSpillBkt[i] = &spillBucket{lv: 1, name: fmt.Sprintf("cancel-last-%d", i)}
	}
	file, err := os.CreateTemp(t.TempDir(), "group-cancel-last-*")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(baseCtx)
	writer := &cancelAfterWriteWriter{cancel: cancel}
	g.ctr.currentSpillBkt[bucketIndex].file = file
	g.ctr.currentSpillBkt[bucketIndex].writer = bufio.NewWriterSize(writer, 1)
	proc.Ctx = ctx

	_, _, err = g.ctr.spillDataToDisk(proc, g.OpAnalyzer, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Positive(t, writer.writes)
	require.Equal(t, int64(1), g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillRecords"])
}

func TestGroupSpillReloadCancellationCleansAndReuses(t *testing.T) {
	const (
		cancelAtLoadEntry = iota
		cancelDuringBucketTransfer
		cancelAfterBucketTransfer
		cancelAfterFirstRecord
	)

	proc := testutil.NewProcess(t)
	baseCtx := proc.Ctx

	// Trigger the explicit 4096-group threshold while retaining all 32 buckets.
	const rows = 4097
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, []aggexec.AggFuncExecExpression{countStarAgg()})
	g.SpillMem = 4096
	var spillFiles []*os.File
	var child *colexec.MockOperator
	var nonEmptyBuckets int
	installSpillInput := func(cancelPoint int) {
		values := make([]int32, rows)
		for i := range values {
			values[i] = int32(i)
		}
		input := batch.NewWithSize(1)
		input.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
		input.SetRowCount(rows)
		spillFiles = nil
		nonEmptyBuckets = 0
		child = colexec.NewMockOperator().WithBatchs([]*batch.Batch{input}).WithEndOfDataCallback(func() {
			for _, bkt := range g.ctr.currentSpillBkt {
				if bkt.file != nil {
					spillFiles = append(spillFiles, bkt.file)
				}
				if bkt.cnt > 0 {
					nonEmptyBuckets++
				}
			}
			checksAfterEOF := 3 // EOF boundary, final empty spill, load entry.
			switch cancelPoint {
			case cancelDuringBucketTransfer:
				// Pass the first bucket-flush check and cancel before the second.
				checksAfterEOF = 5
			case cancelAfterBucketTransfer:
				checksAfterEOF = nonEmptyBuckets + 4
			case cancelAfterFirstRecord:
				// Also pass every bucket flush, the post-transfer boundary, and
				// the first record checkpoint; cancel before the second record.
				checksAfterEOF = nonEmptyBuckets + 6
			}
			proc.Ctx = newCancelOnDoneCheckContext(baseCtx, checksAfterEOF)
		})
		g.Children = nil
		g.AppendChild(child)
	}
	installSpillInput(cancelAtLoadEntry)
	require.NoError(t, g.Prepare(proc))

	t.Cleanup(func() {
		proc.Ctx = baseCtx
		g.Free(proc, false, nil)
		child.Free(proc, false, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	// Cancel exactly at loadSpilledData entry. Current buckets have not
	// transferred yet and Reset remains their sole cleanup owner.
	result, err := g.Call(proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)
	require.Zero(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillReloadBuckets"])
	require.NotEmpty(t, g.ctr.currentSpillBkt)
	require.NotEmpty(t, spillFiles)
	entryFiles := append([]*os.File(nil), spillFiles...)

	g.Reset(proc, true, context.Canceled)
	for _, file := range entryFiles {
		_, statErr := file.Stat()
		require.Error(t, statErr)
	}
	child.Free(proc, true, context.Canceled)

	proc.Ctx = baseCtx
	installSpillInput(cancelDuringBucketTransfer)
	require.NoError(t, g.Prepare(proc))

	// One bucket has transferred to spillBkts; all remaining bucket files stay
	// uniquely owned by currentSpillBkt.
	result, err = g.Call(proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)
	require.Equal(t, spillNumBuckets, nonEmptyBuckets)
	require.NotNil(t, g.ctr.spillBkts)
	require.Equal(t, 1, len(g.ctr.spillBkts))
	require.NotNil(t, g.ctr.currentSpillBkt)
	transferredSlots := 0
	for _, bkt := range g.ctr.currentSpillBkt {
		if bkt == nil {
			transferredSlots++
		}
	}
	require.Equal(t, 1, transferredSlots)

	transferFiles := append([]*os.File(nil), spillFiles...)
	g.Reset(proc, true, context.Canceled)
	for _, file := range transferFiles {
		_, statErr := file.Stat()
		require.Error(t, statErr)
	}
	child.Free(proc, true, context.Canceled)

	proc.Ctx = baseCtx
	installSpillInput(cancelAfterBucketTransfer)
	require.NoError(t, g.Prepare(proc))

	// All buckets have transferred to spillBkts, but cancellation is observed
	// before a bucket is popped for reload.
	result, err = g.Call(proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)
	require.Nil(t, g.ctr.currentSpillBkt)
	require.NotNil(t, g.ctr.spillBkts)
	require.Equal(t, nonEmptyBuckets, len(g.ctr.spillBkts))
	require.Zero(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillReloadBuckets"])

	postTransferFiles := append([]*os.File(nil), spillFiles...)
	g.Reset(proc, true, context.Canceled)
	for _, file := range postTransferFiles {
		_, statErr := file.Stat()
		require.Error(t, statErr)
	}
	child.Free(proc, true, context.Canceled)

	proc.Ctx = baseCtx
	installSpillInput(cancelAfterFirstRecord)
	require.NoError(t, g.Prepare(proc))

	// After EOF: pass the phase boundaries and every bucket ownership transfer,
	// then process one record and cancel at the next per-record checkpoint.
	result, err = g.Call(proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)
	require.Positive(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillReloadRecords"])
	require.NotEmpty(t, spillFiles)
	require.NotNil(t, g.ctr.spillBkts)
	require.Positive(t, len(g.ctr.spillBkts))

	g.Reset(proc, true, context.Canceled)
	require.Nil(t, g.ctr.mp)
	require.Nil(t, g.ctr.aggList)
	require.Nil(t, g.ctr.spillAggList)
	require.Nil(t, g.ctr.currentSpillBkt)
	for _, file := range spillFiles {
		_, statErr := file.Stat()
		require.Error(t, statErr)
	}
	child.Free(proc, true, context.Canceled)

	proc.Ctx = baseCtx
	fresh := batch.NewWithSize(1)
	fresh.Vecs[0] = testutil.MakeInt32Vector([]int32{4, 1, 3, 2}, nil, proc.Mp())
	fresh.SetRowCount(4)
	child = colexec.NewMockOperator().WithBatchs([]*batch.Batch{fresh})
	g.Children = nil
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))

	var outputRows int
	for _, output := range collectBatches(t, g, proc) {
		outputRows += output.RowCount()
	}
	require.Equal(t, 4, outputRows)
}

func TestGroupedOrderedGroupConcatComposesWithGenericSpill(t *testing.T) {
	for _, distinct := range []bool{false, true} {
		for _, accounted := range []bool{false, true} {
			t.Run(fmt.Sprintf("distinct=%t/accounted=%t", distinct, accounted), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				defer proc.Free()

				const rows = 512
				groups := make([]int32, rows)
				values := make([]string, rows)
				orderKeys := make([]int64, rows)
				for i := range rows {
					groups[i] = int32(i % 3)
					values[i] = fmt.Sprintf("%04d-%s", i, strings.Repeat("x", 256))
					orderKeys[i] = int64(rows - i)
				}
				makeInput := func(start, end int) *batch.Batch {
					input := batch.NewWithSize(3)
					input.Vecs[0] = testutil.MakeInt32Vector(
						groups[start:end], nil, proc.Mp())
					input.Vecs[1] = testutil.MakeVarcharVector(
						values[start:end], nil, proc.Mp())
					input.Vecs[2] = testutil.MakeInt64Vector(
						orderKeys[start:end], nil, proc.Mp())
					input.SetRowCount(end - start)
					return input
				}
				first, second := makeInput(0, rows/2), makeInput(rows/2, rows)

				g := newGroupOp(
					proc,
					[]*plan.Expr{colExpr(0, types.T_int32)},
					[]aggexec.AggFuncExecExpression{orderedGroupConcatAgg(distinct), countStarAgg()},
				)
				// Values below 10K use the deterministic group-count spill
				// threshold. Spill a multi-group resident set, while every
				// partitioned bucket can finish below the same threshold.
				g.SpillMem = 2
				g.AppendChild(colexec.NewMockOperator().WithBatchs(
					[]*batch.Batch{first, second}))
				var allocation groupTestAllocation
				if accounted {
					allocation = installGroupTestAllocation(t, g, proc, 128<<20)
				}
				require.NoError(t, g.Prepare(proc))

				seenValues := 0
				seenKeys := make(map[int32]struct{}, 3)
				totalCount := int64(0)
				resultBatches := 0
				for {
					result, err := vm.Exec(g, proc)
					require.NoError(t, err)
					if result.Status == vm.ExecStop || result.Batch == nil {
						break
					}
					if len(result.Batch.Vecs) < 3 {
						continue
					}
					resultBatches++
					resultKeys := vector.MustFixedColNoTypeCheck[int32](result.Batch.Vecs[0])
					groupCounts := vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[2])
					for row, count := range groupCounts {
						seenKeys[resultKeys[row]] = struct{}{}
						totalCount += count
						parts := strings.Split(
							string(result.Batch.Vecs[1].GetBytesAt(row)), "|")
						require.Equal(t, int(count), len(parts))
						for i := 1; i < len(parts); i++ {
							require.Less(t, parts[i], parts[i-1])
						}
						seenValues += len(parts)
					}
				}
				require.Positive(t, resultBatches)
				require.Len(t, seenKeys, 3)
				require.Equal(t, int64(rows), totalCount)
				require.Equal(t, rows, seenValues)

				extra := g.OpAnalyzer.GetOpStats().ExtraStats
				require.Positive(t, extra["GroupSpillRecords"])
				require.Positive(t, extra["GroupSpillReloadRecords"])
				g.Free(proc, false, nil)
				if accounted {
					require.Zero(t, allocation.account.Snapshot().Used)
					require.Zero(t, allocation.generation.Snapshot().SpillDiskUsed)
					require.Zero(t, allocation.generation.Snapshot().SpillFDUsed)
					finalizeGroupTestAllocation(t, g, allocation)
				}
				freeChildren(g, proc)
				require.Zero(t, proc.Mp().CurrNB())
			})
		}
	}
}

func TestSpillReloadPreallocationRespectsByteLimit(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	const requested = uint64(1 << 20)
	ctr := container{
		mp:                    proc.Mp(),
		mtyp:                  H8,
		spillMem:              1 << 20,
		spillHashPreAllocSize: requested,
	}
	got := ctr.boundedSpillReloadPreAlloc(int64(requested))
	require.Less(t, got, requested)
	require.LessOrEqual(t,
		hashtable.Int64HashMapInitialAllocationBytes()+hashtable.EstimateInt64HashMapSize(got),
		uint64(ctr.spillMem))

	// The sub-10K test mode is a group-count threshold rather than a byte
	// budget, but the proven high-water cap still applies.
	ctr.spillMem = 4096
	ctr.spillHashPreAllocSize = 2048
	require.Equal(t, uint64(2048), ctr.boundedSpillReloadPreAlloc(8192))
}

// TestGroupResetAndReuse: verify Reset allows the operator to be reused correctly.
func TestGroupResetAndReuse(t *testing.T) {
	proc := testutil.NewProcess(t)
	g := newGroupOp(proc,
		[]*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_uuid)},
		[]aggexec.AggFuncExecExpression{sumAgg(0)})
	g.GroupByHashKey = []int32{0}

	for i := 0; i < 2; i++ {
		resetChildren(g, proc)
		require.NoError(t, g.Prepare(proc))
		for {
			result, err := vm.Exec(g, proc)
			require.NoError(t, err)
			if result.Status == vm.ExecStop || result.Batch == nil {
				break
			}
		}
		g.Reset(proc, false, nil)
	}

	g.Free(proc, false, nil)
	// Vector memory is off-heap: the mock child's input batch counts too.
	for _, child := range g.Children {
		child.Free(proc, false, nil)
	}
	proc.Free()
	require.Equal(t, int64(0), proc.Mp().CurrNB())
}

func TestMergeGroupPreservesLateNullableGroupKeys(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	first := batch.NewWithSize(2)
	first.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 1}, nil, proc.Mp())
	first.Vecs[1] = testutil.MakeInt32Vector([]int32{10, 10}, nil, proc.Mp())
	first.SetRowCount(2)

	second := batch.NewWithSize(2)
	second.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 1}, nil, proc.Mp())
	second.Vecs[1] = testutil.MakeInt32Vector([]int32{0, 0}, []uint64{0, 1}, proc.Mp())
	second.SetRowCount(2)

	partialBatches, producer := buildPartialGroupBatches(t, proc, []*batch.Batch{first, second}, true)

	merge := newMergeGroupOf(producer, []aggexec.AggFuncExecExpression{countStarAgg()})
	merge.AppendChild(colexec.NewMockOperator().WithBatchs(partialBatches))
	require.NoError(t, merge.Prepare(proc))
	finalBatches := collectBatches(t, merge, proc)
	require.Len(t, finalBatches, 1)
	require.Equal(t, len(finalBatches)+1, merge.OpAnalyzer.GetOpStats().CallNum)
	assertMergedTicketCounts(t, finalBatches, 2, 2)
	merge.Free(proc, false, nil)
}

func TestGroupHashWidthUsesGlobalNullability(t *testing.T) {
	proc := testutil.NewProcess(t)
	groupBy := []*plan.Expr{
		colExpr(0, types.T_int16),
		colExpr(1, types.T_int16),
		colExpr(2, types.T_int16),
		colExpr(3, types.T_int8),
	}
	for i := 0; i < len(groupBy)-1; i++ {
		groupBy[i].Typ.NotNullable = true
	}

	g := newGroupOp(proc, groupBy, nil)
	require.NoError(t, g.Prepare(proc))
	require.True(t, g.ctr.keyNullable)
	require.Equal(t, int32(11), g.ctr.keyWidth)
	require.Equal(t, int32(HStr), g.ctr.mtyp)

	g.Free(proc, false, nil)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

func TestGroupCompositeShortCharKeysPreserveFieldBoundaries(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	charType := types.New(types.T_char, 2, 0)
	input := batch.NewWithSize(2)
	input.Vecs[0] = vector.NewVec(charType, proc.Mp())
	input.Vecs[1] = vector.NewVec(charType, proc.Mp())
	require.NoError(t, vector.AppendBytes(input.Vecs[0], []byte("a "), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(input.Vecs[0], []byte("ab"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte("bc"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte("c "), false, proc.Mp()))
	input.SetRowCount(2)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	groupBy := []*plan.Expr{
		{Typ: plan.Type{Id: int32(types.T_char), Width: 2}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}},
		{Typ: plan.Type{Id: int32(types.T_char), Width: 2}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}},
	}
	g := newGroupOp(proc, groupBy, nil)
	g.AppendChild(child)
	require.NoError(t, g.Prepare(proc))
	require.Equal(t, int32(HStr), g.ctr.mtyp)
	outputs := collectBatches(t, g, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, 2, outputs[0].RowCount(),
		"CHAR canonicalization must not merge distinct composite fields")
	g.Free(proc, false, nil)
	child.Free(proc, false, nil)
}

func TestGroupDuplicateInputDoesNotOverallocateAggregateState(t *testing.T) {
	proc := testutil.NewProcess(t)
	makeInput := func(rows int) *batch.Batch {
		keys := make([]string, rows)
		values := make([]string, rows)
		for i := range rows {
			keys[i] = strings.Repeat("wide-key-", 32)
			values[i] = "same-value"
		}
		input := batch.NewWithSize(2)
		input.Vecs[0] = testutil.MakeVarcharVector(keys, nil, proc.Mp())
		input.Vecs[1] = testutil.MakeVarcharVector(values, nil, proc.Mp())
		input.SetRowCount(rows)
		return input
	}
	first := makeInput(1)
	duplicates := makeInput(2 * hashmap.UnitLimit)

	g := newGroupOp(
		proc,
		[]*plan.Expr{colExpr(0, types.T_varchar)},
		[]aggexec.AggFuncExecExpression{aggexec.MakeAggFunctionExpression(
			aggexec.AggIdOfJsonArrayAgg,
			true,
			[]*plan.Expr{colExpr(1, types.T_varchar)},
			nil,
		)},
	)
	t.Cleanup(func() {
		g.Free(proc, false, nil)
		first.Clean(proc.Mp())
		duplicates.Clean(proc.Mp())
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	require.NoError(t, g.Prepare(proc))
	needSpill, err := g.buildOneBatch(proc, first)
	require.NoError(t, err)
	require.False(t, needSpill)
	require.Equal(t, uint64(1), g.ctr.hr.Hash.GroupCount())
	beforeAggSize := g.ctr.aggList[0].Size()

	needSpill, err = g.buildOneBatch(proc, duplicates)
	require.NoError(t, err)
	require.False(t, needSpill)
	require.Equal(t, uint64(1), g.ctr.hr.Hash.GroupCount())
	require.Equal(t, beforeAggSize, g.ctr.aggList[0].Size())
	require.Nil(t, g.ctr.groupByStandby)
	result, err := g.ctr.aggList[0].Flush()
	require.NoError(t, err)
	require.Len(t, result, 1)
	json, err := types.DecodeJson(result[0].GetBytesAt(0)).MarshalJSON()
	require.NoError(t, err)
	require.JSONEq(t, `["same-value"]`, string(json))
	result[0].Free(g.ctr.mp)
}

func TestMergeGroupRejectsHashMetadataIncompatibleWithVectors(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	// The partials have no aggregates, so they are their key columns.
	makePartial := func(vectors ...*vector.Vector) *batch.Batch {
		partial := batch.NewWithSize(len(vectors))
		copy(partial.Vecs, vectors)
		partial.SetRowCount(vectors[0].Length())
		return partial
	}
	tests := []struct {
		name    string
		partial *batch.Batch
		want    string
	}{
		{
			name: "H8 physical key is wider than its slot",
			partial: makePartial(
				testutil.MakeInt64Vector([]int64{1}, nil, proc.Mp()),
				testutil.MakeInt64Vector([]int64{2}, nil, proc.Mp()),
			),
			want: "H8 hash key width exceeds 8 bytes",
		},
		{
			name: "non-nullable mode receives NULL",
			partial: makePartial(
				testutil.MakeInt32Vector([]int32{0}, []uint64{0}, proc.Mp()),
			),
			want: "marks keys non-nullable",
		},
		{
			name: "non-nullable mode receives const NULL",
			partial: makePartial(
				vector.NewConstNull(types.T_int32.ToType(), 1, proc.Mp()),
			),
			want: "marks keys non-nullable",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			merge := newMergeGroupOp(nil)
			merge.PartialHashMode = H8
			t.Cleanup(func() {
				merge.Free(proc, true, nil)
				test.partial.Clean(proc.Mp())
			})
			require.NoError(t, merge.Prepare(proc))
			_, err := merge.buildOneBatch(proc, test.partial)
			require.ErrorContains(t, err, test.want)
			require.True(t, merge.ctr.hr.IsEmpty())
			require.False(t, merge.ctr.mergePartialMetadataSet)
			require.Empty(t, merge.ctr.groupByBatches)
		})
	}
	require.Zero(t, proc.Mp().CurrNB())
}

func TestMergeGroupAcceptsNotNullableGroupingPartial(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(func() {
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	input.SetRowCount(2)
	groupBy := colExpr(0, types.T_int32)
	groupBy.Typ.NotNullable = true
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	t.Cleanup(func() { child.Free(proc, false, nil) })
	partialGroup := newGroupOp(
		proc,
		[]*plan.Expr{groupBy},
		[]aggexec.AggFuncExecExpression{countStarAgg()},
	)
	partialGroup.NeedEval = false
	partialGroup.GroupingFlag = []bool{false}
	t.Cleanup(func() { partialGroup.Free(proc, false, nil) })
	partialGroup.AppendChild(child)
	require.NoError(t, partialGroup.Prepare(proc))
	// The rolled-up key is a NULL constant, so it must hash as nullable even
	// though the source column is declared NOT NULL.
	require.True(t, partialGroup.ctr.keyNullable)
	partialOutputs := collectBatches(t, partialGroup, proc)
	require.Len(t, partialOutputs, 1)
	partial := cloneBatch(t, proc, partialOutputs[0])
	t.Cleanup(func() {
		if partial != nil {
			partial.Clean(proc.Mp())
		}
	})
	// Exercise the actual cross-CN representation, including the aggregate
	// state columns.
	var wire bytes.Buffer
	_, err := partial.MarshalBinaryWithBuffer(&wire, true)
	require.NoError(t, err)
	remotePartial := batch.NewWithSize(0)
	t.Cleanup(func() {
		if remotePartial != nil {
			remotePartial.Clean(proc.Mp())
		}
	})
	require.NoError(t, remotePartial.UnmarshalBinaryWithAnyMp(wire.Bytes(), proc.Mp()))
	partial.Clean(proc.Mp())
	partial = remotePartial
	remotePartial = nil
	require.True(t, partial.Vecs[0].GetNulls().Contains(0))
	require.True(t, partial.Vecs[0].IsNull(0))

	mergeChild := colexec.NewMockOperator().WithBatchs([]*batch.Batch{partial})
	t.Cleanup(func() { mergeChild.Free(proc, false, nil) })
	partial = nil
	merge := newMergeGroupOf(partialGroup, []aggexec.AggFuncExecExpression{countStarAgg()})
	t.Cleanup(func() { merge.Free(proc, false, nil) })
	merge.AppendChild(mergeChild)
	require.NoError(t, merge.Prepare(proc))
	outputs := collectBatches(t, merge, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, 1, outputs[0].RowCount())
	require.Equal(t, int64(2), vector.GetFixedAtNoTypeCheck[int64](outputs[0].Vecs[1], 0))
}

func TestMergeGroupH0SkipsGenericSpillAndReuses(t *testing.T) {
	proc := testutil.NewProcess(t)
	merge := newMergeGroupOp([]aggexec.AggFuncExecExpression{countStarAgg()})
	var child *colexec.MockOperator
	t.Cleanup(func() {
		merge.Free(proc, false, nil)
		if child != nil {
			child.Free(proc, false, nil)
		}
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	run := func(values [][]int32, want int64) {
		partials := make([]*batch.Batch, 0, len(values))
		for _, input := range values {
			partials = append(partials, buildPartialH0Batch(t, proc, input))
		}

		child = colexec.NewMockOperator().WithBatchs(partials)
		merge.Children = nil
		merge.SpillMem = 256
		merge.AppendChild(child)
		require.NoError(t, merge.Prepare(proc))

		outputs := collectBatches(t, merge, proc)
		require.Len(t, outputs, 1)
		require.Len(t, outputs[0].Vecs, 1)
		require.Equal(t, want, vector.MustFixedColNoTypeCheck[int64](outputs[0].Vecs[0])[0])
		require.Equal(t, int32(H0), merge.ctr.mtyp)
		require.True(t, merge.ctr.hr.IsEmpty())
		extra := merge.OpAnalyzer.GetOpStats().ExtraStats
		require.Zero(t, extra["GroupSpillWriteCalls"])
		require.Zero(t, extra["GroupSpillBucketsCreated"])
		require.Zero(t, extra["GroupSpillReloadBuckets"])

		merge.Reset(proc, false, nil)
		require.Nil(t, merge.ctr.mp)
		child.Free(proc, false, nil)
		child = nil
	}

	// Multiple partial groups prove the real Group -> MergeGroup H0 hand-off.
	run([][]int32{{1, 2}, {3}}, 3)
	// Reset must leave no old H0 state in the next generation.
	run([][]int32{{4}, {5, 6}}, 3)
}

func TestMergeGroupAccountedOrderedPercentileSpillModes(t *testing.T) {
	// Initialize the shared runtime before parallel subtests create processes.
	testutil.SetupAutoIncrService("")
	for _, mode := range []int32{H0, H8, HStr} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			t.Parallel()
			proc := testutil.NewProcess(t)
			const rows, groups, producers = 8192, 64, 3
			var groupBy []*plan.Expr
			valueCol := int32(0)
			if mode != H0 {
				keyType := types.T_int32
				if mode == HStr {
					keyType = types.T_varchar
				}
				groupBy = []*plan.Expr{colExpr(0, keyType)}
				valueCol = 1
			}
			aggs := []aggexec.AggFuncExecExpression{
				orderedPercentileAgg(aggexec.AggIdOfPercentileCont, valueCol, []byte("0.5"), false),
				orderedPercentileAgg(aggexec.AggIdOfPercentileDisc, valueCol, []byte("0.95"), true),
			}
			var generation *process.ExecutionResourceGeneration
			var partials []*batch.Batch
			var lastPartial *Group
			for producer := 0; producer < producers; producer++ {
				input := batch.NewWithSize(int(valueCol) + 1)
				values := make([]int64, rows)
				for i := range values {
					values[i] = int64(producer*rows + i)
				}
				input.Vecs[valueCol] = testutil.MakeInt64Vector(values, nil, proc.Mp())
				if mode == H8 {
					keys := make([]int32, rows)
					for i := range keys {
						keys[i] = int32(i % groups)
					}
					input.Vecs[0] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
				} else if mode == HStr {
					keys := make([]string, rows)
					for i := range keys {
						keys[i] = fmt.Sprintf("percentile-key-%02d", i%groups)
					}
					input.Vecs[0] = testutil.MakeVarcharVector(keys, nil, proc.Mp())
				}
				input.SetRowCount(rows)
				child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
				partial := newGroupOp(proc, groupBy, aggs)
				partial.NeedEval = false
				partial.SpillMem = 536870912
				partial.AppendChild(child)
				allocation := installGroupTestAllocation(t, partial, proc, 128<<20, generation)
				generation = allocation.generation
				require.NoError(t, partial.Prepare(proc))
				for _, bat := range collectBatches(t, partial, proc) {
					partials = append(partials, cloneBatch(t, proc, bat))
				}
				partial.Free(proc, false, nil)
				lastPartial = partial
				require.NoError(t, partial.ctr.clearAllocationAccount(allocation.account))
				// Dup retains the allocation owner for transported key vectors.
				// Finalize the producer account after the merge child frees them.
				t.Cleanup(func() {
					require.Zero(t, allocation.account.Snapshot().Used)
					finalizeGroupTestAllocation(t, partial, allocation)
				})
				child.Free(proc, false, nil)
			}
			child := colexec.NewMockOperator().WithBatchs(partials)
			merge := newMergeGroupOf(lastPartial, aggs)
			merge.SpillMem = 1
			merge.AppendChild(child)
			allocation := installGroupTestAllocation(t, merge, proc, 128<<20, generation)
			t.Cleanup(func() {
				merge.Free(proc, false, nil)
				child.Free(proc, false, nil)
				require.Zero(t, allocation.account.Snapshot().Used)
				finalizeGroupTestAllocation(t, merge, allocation)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			require.NoError(t, merge.Prepare(proc))
			seen := make(map[int32]bool)
			for {
				result, err := vm.Exec(merge, proc)
				require.NoError(t, err)
				if result.Status == vm.ExecStop || result.Batch == nil {
					break
				}
				bat := result.Batch
				for row := 0; row < bat.RowCount(); row++ {
					if mode == H0 {
						require.Equal(t, 12287.5, vector.GetFixedAtNoTypeCheck[float64](bat.Vecs[0], row))
						require.Equal(t, int64(1228), vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[1], row))
						seen[0] = true
					} else {
						var key int32
						if mode == H8 {
							key = vector.GetFixedAtNoTypeCheck[int32](bat.Vecs[0], row)
						} else {
							_, err := fmt.Sscanf(string(bat.Vecs[0].GetBytesAt(row)), "percentile-key-%d", &key)
							require.NoError(t, err)
						}
						require.False(t, seen[key])
						seen[key] = true
						require.Equal(t, float64(key)+12256, vector.GetFixedAtNoTypeCheck[float64](bat.Vecs[1], row))
						require.Equal(t, int64(key)+1216, vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[2], row))
					}
				}
			}
			extra := merge.OpAnalyzer.GetOpStats().ExtraStats
			if mode == H0 {
				require.Len(t, seen, 1)
				require.Zero(t, extra["GroupSpillWriteCalls"])
				require.Positive(t, merge.OpAnalyzer.GetOpStats().SpillRows)
				require.Positive(t, merge.OpAnalyzer.GetOpStats().SpillSize)
			} else {
				require.Len(t, seen, groups)
				require.Positive(t, extra["GroupSpillWriteCalls"])
			}
		})
	}
}

func TestMergeGroupUsesIncomingGroupedModeForMedian(t *testing.T) {
	proc := testutil.NewProcess(t)
	t.Cleanup(func() {
		proc.Free()
	})

	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeInt64Vector([]int64{10, 20}, nil, proc.Mp())
	input.SetRowCount(2)
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	partialGroup := newGroupOp(proc,
		[]*plan.Expr{colExpr(0, types.T_int32)},
		[]aggexec.AggFuncExecExpression{aggexec.MakeAggFunctionExpression(
			aggexec.AggIdOfMedian,
			false,
			[]*plan.Expr{colExpr(1, types.T_int64)},
			nil,
		)},
	)
	partialGroup.NeedEval = false
	partialGroup.AppendChild(child)
	require.NoError(t, partialGroup.Prepare(proc))
	partials := collectBatches(t, partialGroup, proc)
	require.NotEmpty(t, partials)
	partial := cloneBatch(t, proc, partials[0])
	partialGroup.Free(proc, false, nil)
	child.Free(proc, false, nil)

	mergeChild := colexec.NewMockOperator().WithBatchs([]*batch.Batch{partial})
	merge := newMergeGroupOf(partialGroup, []aggexec.AggFuncExecExpression{aggexec.MakeAggFunctionExpression(
		aggexec.AggIdOfMedian,
		false,
		[]*plan.Expr{colExpr(1, types.T_int64)},
		nil,
	)})
	merge.AppendChild(mergeChild)
	allocation := installGroupTestAllocation(t, merge, proc, 64<<20)
	mergeFreed := false
	mergeChildFreed := false
	allocationFinalized := false
	t.Cleanup(func() {
		if !mergeFreed {
			merge.Free(proc, false, nil)
		}
		if !mergeChildFreed {
			mergeChild.Free(proc, false, nil)
		}
		if !allocationFinalized {
			require.Zero(t, allocation.account.Snapshot().Used)
			finalizeGroupTestAllocation(t, merge, allocation)
		}
		require.Zero(t, proc.Mp().CurrNB())
	})
	require.NoError(t, merge.Prepare(proc))
	outputs := collectBatches(t, merge, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, 2, outputs[0].RowCount())
	require.Len(t, outputs[0].Vecs, 2)
	require.Equal(t, []int32{1, 2}, vector.MustFixedColNoTypeCheck[int32](outputs[0].Vecs[0]))
	require.Equal(t, []float64{10, 20}, vector.MustFixedColNoTypeCheck[float64](outputs[0].Vecs[1]))
	require.Equal(t, int32(H8), merge.ctr.mtyp)
	merge.Free(proc, false, nil)
	mergeFreed = true
	mergeChild.Free(proc, false, nil)
	mergeChildFreed = true
	require.Zero(t, allocation.account.Snapshot().Used)
	finalizeGroupTestAllocation(t, merge, allocation)
	allocationFinalized = true
}

func TestMergeGroupHonorsCancellationAfterInput(t *testing.T) {
	proc := testutil.NewProcess(t)
	baseCtx := proc.Ctx
	partial := batch.NewWithSize(1)
	partial.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2, 3}, nil, proc.Mp())
	partial.SetRowCount(3)

	ctx, cancel := context.WithCancel(proc.Ctx)
	proc.Ctx = ctx
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{partial}).WithEndOfDataCallback(cancel)
	merge := newMergeGroupOp(nil)
	merge.PartialHashMode = H8
	merge.AppendChild(child)
	require.NoError(t, merge.Prepare(proc))

	t.Cleanup(func() {
		proc.Ctx = baseCtx
		merge.Free(proc, false, nil)
		child.Free(proc, false, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	result, err := vm.Exec(merge, proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)

	merge.Reset(proc, true, context.Canceled)
	require.Nil(t, merge.ctr.mp)
	child.Free(proc, true, context.Canceled)

	proc.Ctx = baseCtx
	freshPartial := batch.NewWithSize(1)
	freshPartial.Vecs[0] = testutil.MakeInt32Vector([]int32{3, 1, 2}, nil, proc.Mp())
	freshPartial.SetRowCount(3)
	child = colexec.NewMockOperator().WithBatchs([]*batch.Batch{freshPartial})
	merge.Children = nil
	merge.AppendChild(child)
	require.NoError(t, merge.Prepare(proc))

	outputs := collectBatches(t, merge, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, 3, outputs[0].RowCount())
}

func TestMergeGroupSpillWriteHonorsCancellationAfterInputBatch(t *testing.T) {
	proc := testutil.NewProcess(t)
	baseCtx := proc.Ctx
	partial := batch.NewWithSize(1)
	partial.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2, 3}, nil, proc.Mp())
	partial.SetRowCount(3)

	ctx, cancel := context.WithCancel(baseCtx)
	proc.Ctx = ctx
	child := colexec.NewMockOperator().
		WithBatchs([]*batch.Batch{partial}).
		WithBatchCallback(func(int) { cancel() })
	merge := newMergeGroupOp(nil)
	merge.PartialHashMode = H8
	merge.SpillMem = 1
	merge.AppendChild(child)
	require.NoError(t, merge.Prepare(proc))

	t.Cleanup(func() {
		proc.Ctx = baseCtx
		merge.Free(proc, true, context.Canceled)
		child.Free(proc, true, context.Canceled)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	result, err := vm.Exec(merge, proc)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result.Batch)
	require.Zero(t, merge.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillRecords"])
	require.Nil(t, merge.ctr.currentSpillBkt)
}

func TestMergeGroupFreesSpillAggListAfterBatchMerge(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	first := batch.NewWithSize(2)
	first.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 1}, nil, proc.Mp())
	first.Vecs[1] = testutil.MakeInt32Vector([]int32{10, 10}, nil, proc.Mp())
	first.SetRowCount(2)

	second := batch.NewWithSize(2)
	second.Vecs[0] = testutil.MakeInt32Vector([]int32{2, 2}, nil, proc.Mp())
	second.Vecs[1] = testutil.MakeInt32Vector([]int32{20, 20}, nil, proc.Mp())
	second.SetRowCount(2)

	partialBatches, producer := buildPartialGroupBatches(t, proc, []*batch.Batch{first, second}, false)

	merge := newMergeGroupOf(producer, []aggexec.AggFuncExecExpression{countStarAgg()})
	require.NoError(t, merge.Prepare(proc))
	defer merge.Free(proc, false, nil)

	for _, partial := range partialBatches {
		_, err := merge.buildOneBatch(proc, partial)
		require.NoError(t, err)
		require.Nil(t, merge.ctr.spillAggList)
	}
}

// Each state column holds one row per group, as the keys do; MergeGroup
// rejects a partial whose state columns disagree with its keys.
func TestMergeGroupRejectsStateColumnRowCountMismatch(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	makeSource := func(keys []int32) *batch.Batch {
		source := batch.NewWithSize(2)
		source.Vecs[0] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
		source.Vecs[1] = testutil.MakeInt32Vector(keys, nil, proc.Mp())
		source.SetRowCount(len(keys))
		return source
	}
	threeRows := makeSource([]int32{1, 2, 3})
	twoRows := makeSource([]int32{4, 5})
	partials, producer := buildPartialGroupBatches(
		t, proc, []*batch.Batch{threeRows, twoRows}, false)
	threeRows.Clean(proc.Mp())
	twoRows.Clean(proc.Mp())
	require.Len(t, partials, 2)
	require.Len(t, partials[0].Vecs, 3)

	partials[0].Vecs[2], partials[1].Vecs[2] = partials[1].Vecs[2], partials[0].Vecs[2]
	merge := newMergeGroupOf(producer, []aggexec.AggFuncExecExpression{countStarAgg()})
	require.NoError(t, merge.Prepare(proc))
	_, err := merge.buildOneBatch(proc, partials[0])
	require.ErrorContains(t, err, "invalid merge-group partial column 2 length")
	merge.Free(proc, true, err)
	for _, partial := range partials {
		partial.Clean(proc.Mp())
	}
	require.Zero(t, proc.Mp().CurrNB())
}

// An H0 partial is one row of aggregate states and no group keys.
func TestMergeGroupRejectsMalformedH0Partial(t *testing.T) {
	for _, test := range []struct {
		name   string
		mangle func(t *testing.T, proc *process.Process, partial *batch.Batch)
	}{
		{
			name: "two rows",
			mangle: func(t *testing.T, proc *process.Process, partial *batch.Batch) {
				state := partial.Vecs[0]
				require.NoError(t, state.UnionOne(state, 0, proc.Mp()))
				partial.SetRowCount(2)
			},
		},
		{
			name: "group key",
			mangle: func(t *testing.T, proc *process.Process, partial *batch.Batch) {
				key := testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
				partial.Vecs = append([]*vector.Vector{key}, partial.Vecs...)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()

			partial := buildPartialH0Batch(t, proc, []int32{1, 2})
			require.Len(t, partial.Vecs, 1)
			test.mangle(t, proc, partial)

			merge := newMergeGroupOp([]aggexec.AggFuncExecExpression{countStarAgg()})
			require.NoError(t, merge.Prepare(proc))
			_, err := merge.buildOneBatch(proc, partial)
			require.ErrorContains(t, err, "H0 partial must be one row without group columns")
			require.False(t, merge.ctr.mergePartialMetadataSet)
			merge.Free(proc, true, err)
			partial.Clean(proc.Mp())
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestValidateDecodedAggregateGroupCount(t *testing.T) {
	mp := mpool.MustNewZero()
	exec, err := aggexec.MakeGroupAgg(mp, aggexec.AggIdOfCountStar, false, nil, nil)
	require.NoError(t, err)
	require.NoError(t, exec.GroupGrow(2))
	require.NoError(t, validateDecodedAggregateGroupCount(exec, 2))
	require.ErrorContains(t,
		validateDecodedAggregateGroupCount(exec, 3),
		"row count 2 does not match record row count 3")
	exec.Free()
	require.Zero(t, mp.CurrNB())
}

func TestFreeAggListPartial(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	aggList := make([]aggexec.GroupAggFuncExec, 3)
	for i := 0; i < 3; i++ {
		agg, err := aggexec.MakeGroupAgg(
			proc.Mp(), aggexec.AggIdOfCountStar, false, nil, nil,
			types.T_int64.ToType())
		require.NoError(t, err)
		aggList[i] = agg
	}

	freeAggListPartial(aggList, 2)
	freeAggListPartial(aggList, 3)
}

func TestFreeAggList(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	aggList := make([]aggexec.GroupAggFuncExec, 2)
	for i := 0; i < 2; i++ {
		agg, err := aggexec.MakeGroupAgg(
			proc.Mp(), aggexec.AggIdOfCountStar, false, nil, nil,
			types.T_int64.ToType())
		require.NoError(t, err)
		aggList[i] = agg
	}

	freeAggList(aggList)
}

func TestFreeAggListPartialWithNilEntries(t *testing.T) {
	aggList := make([]aggexec.GroupAggFuncExec, 3)

	freeAggListPartial(aggList, 3)
	freeAggList(aggList)
}

func TestMakeAggListFreesPartialOnCreationError(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	ctr := &container{mp: proc.Mp()}
	_, err := ctr.makeAggList([]aggexec.AggFuncExecExpression{
		countStarAgg(),
		aggexec.MakeAggFunctionExpression(-1, false, []*plan.Expr{colExpr(0, types.T_int32)}, nil),
	})
	require.Error(t, err)
}

func TestMakeAggListFreesPartialOnExtraConfigError(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	ctr := &container{mp: proc.Mp()}
	_, err := ctr.makeAggList([]aggexec.AggFuncExecExpression{
		countStarAgg(),
		aggexec.MakeAggFunctionExpression(
			aggexec.AggIdOfMin,
			false,
			[]*plan.Expr{colExpr(0, types.T_int32)},
			[]byte("bad-config"),
		),
	})
	require.Error(t, err)
}

func TestRemoteDistinctFloatLegacyStateKeepsLegacyWireAfterGateAdvance(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Ctx = context.WithValue(proc.Ctx, defines.RemoteRunContext{}, true)
	rt := moruntime.ServiceRuntime(proc.GetService())
	previous, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	require.True(t, ok)
	t.Cleanup(func() {
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, previous)
		proc.Free()
	})

	countDistinctTuple := func() aggexec.AggFuncExecExpression {
		return aggexec.MakeAggFunctionExpression(
			aggexec.AggIdOfCountColumn,
			true,
			[]*plan.Expr{
				colExpr(0, types.T_float64),
				colExpr(1, types.T_varchar),
			},
			nil,
		)
	}

	// Admit the state while the remote peer is still pre-v79. The two NaNs
	// must remain distinct in the legacy producer's in-memory state.
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion78)
	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.NewFloat64Vector(
		2, types.T_float64.ToType(), proc.Mp(), false, nil,
		[]float64{
			math.Float64frombits(0x7ff8000000000001),
			math.Float64frombits(0x7ff8000000000002),
		})
	input.Vecs[1] = testutil.MakeVarcharVector([]string{"a", "a"}, nil, proc.Mp())
	input.SetRowCount(2)
	partial := newGroupOp(proc, nil, []aggexec.AggFuncExecExpression{countDistinctTuple()})
	partial.NeedEval = false
	require.NoError(t, partial.Prepare(proc))
	_, err := partial.buildOneBatch(proc, input)
	require.NoError(t, err)

	// Do not emit while the state is admitted. Advance the capability gate
	// before calling the partial-output boundary so this exercises a prepared
	// Group whose legacy state is drained under the newer protocol.
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion79)
	partialResult, _, err := partial.getNextIntermediateResult(proc)
	require.NoError(t, err)
	require.NotNil(t, partialResult.Batch)
	partialBatch := cloneBatch(t, proc, partialResult.Batch)
	partial.Free(proc, false, nil)
	input.Clean(proc.Mp())

	// The capability gate advances before the prepared partial is emitted to
	// the receiver. The output must retain legacy framing so the v79 receiver
	// canonicalizes the legacy FLOAT member instead of trusting it as modern.
	mergeChild := colexec.NewMockOperator().WithBatchs([]*batch.Batch{partialBatch})
	merge := newMergeGroupOp([]aggexec.AggFuncExecExpression{countDistinctTuple()})
	merge.AppendChild(mergeChild)
	require.NoError(t, merge.Prepare(proc))
	outputs := collectBatches(t, merge, proc)
	require.Len(t, outputs, 1)
	require.Equal(t, int64(1),
		vector.MustFixedColNoTypeCheck[int64](outputs[0].Vecs[0])[0])
	merge.Free(proc, false, nil)
	mergeChild.Free(proc, false, nil)
	require.Zero(t, proc.Mp().CurrNB())
}

func TestJSONMinMaxGroupAndMergeGroupPhysicalSpillReload(t *testing.T) {
	proc := testutil.NewProcess(t)
	aggs := []aggexec.AggFuncExecExpression{
		aggexec.MakeAggFunctionExpression(aggexec.AggIdOfMin, false, []*plan.Expr{colExpr(1, types.T_json)}, nil),
		aggexec.MakeAggFunctionExpression(aggexec.AggIdOfMax, false, []*plan.Expr{colExpr(1, types.T_json)}, nil),
	}
	encode := func(value int64) []byte {
		bj, err := bytejson.CreateByteJSONWithCheck(value)
		require.NoError(t, err)
		raw, err := bj.Marshal()
		require.NoError(t, err)
		return raw
	}
	var partials []*batch.Batch
	t.Cleanup(func() {
		for _, partial := range partials {
			partial.Clean(proc.Mp())
		}
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	var producer *Group
	for _, value := range []int64{1, 256} {
		input := batch.NewWithSize(2)
		input.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
		input.Vecs[1] = vector.NewVec(types.T_json.ToType(), proc.Mp())
		for key := int32(0); key < 64; key++ {
			require.NoError(t, vector.AppendFixed(input.Vecs[0], key, false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(input.Vecs[1], encode(value), false, proc.Mp()))
		}
		input.SetRowCount(64)
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
		g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, aggs)
		g.NeedEval = false
		g.SpillMem = 2
		g.AppendChild(child)
		require.NoError(t, g.Prepare(proc))
		for {
			result, err := vm.Exec(g, proc)
			require.NoError(t, err)
			if result.Status == vm.ExecStop || result.Batch == nil {
				break
			}
			partials = append(partials, cloneBatch(t, proc, result.Batch))
		}
		// Partial groups emit encoded states instead of writing finalized spill files.
		g.Free(proc, false, nil)
		child.Free(proc, false, nil)
		producer = g
	}
	child := colexec.NewMockOperator().WithBatchs(partials)
	mg := newMergeGroupOf(producer, aggs)
	mg.SpillMem = 2
	mg.AppendChild(child)
	t.Cleanup(func() { mg.Free(proc, false, nil) })
	require.NoError(t, mg.Prepare(proc))
	seen := make(map[int32]bool)
	for {
		result, err := vm.Exec(mg, proc)
		require.NoError(t, err)
		if result.Status == vm.ExecStop || result.Batch == nil {
			break
		}
		for row := 0; row < result.Batch.RowCount(); row++ {
			key := vector.MustFixedColNoTypeCheck[int32](result.Batch.Vecs[0])[row]
			require.False(t, seen[key])
			seen[key] = true
			require.Equal(t, encode(1), result.Batch.Vecs[1].GetBytesAt(row))
			require.Equal(t, encode(256), result.Batch.Vecs[2].GetBytesAt(row))
		}
	}
	require.Len(t, seen, 64)
	require.Positive(t, mg.OpAnalyzer.GetOpStats().SpillRows, "mergegroup must physically spill")
}

func TestJSONMinMaxFinalGroupPhysicalSpillReload(t *testing.T) {
	proc := testutil.NewProcess(t)
	inputs := make([]*batch.Batch, 0, 2)
	for _, value := range []int64{1, 256} {
		input := batch.NewWithSize(2)
		input.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
		input.Vecs[1] = vector.NewVec(types.T_json.ToType(), proc.Mp())
		bj, err := bytejson.CreateByteJSONWithCheck(value)
		require.NoError(t, err)
		raw, err := bj.Marshal()
		require.NoError(t, err)
		for key := int32(0); key < 64; key++ {
			require.NoError(t, vector.AppendFixed(input.Vecs[0], key, false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(input.Vecs[1], raw, false, proc.Mp()))
		}
		input.SetRowCount(64)
		inputs = append(inputs, input)
	}
	aggs := []aggexec.AggFuncExecExpression{aggexec.MakeAggFunctionExpression(aggexec.AggIdOfMin, false, []*plan.Expr{colExpr(1, types.T_json)}, nil), aggexec.MakeAggFunctionExpression(aggexec.AggIdOfMax, false, []*plan.Expr{colExpr(1, types.T_json)}, nil)}
	child := colexec.NewMockOperator().WithBatchs(inputs)
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32)}, aggs)
	g.SpillMem = 2
	g.AppendChild(child)
	t.Cleanup(func() {
		g.Free(proc, false, nil)
		child.Free(proc, false, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	require.NoError(t, g.Prepare(proc))
	seen := make(map[int32]bool)
	for {
		result, err := vm.Exec(g, proc)
		require.NoError(t, err)
		if result.Status == vm.ExecStop || result.Batch == nil {
			break
		}
		for row := 0; row < result.Batch.RowCount(); row++ {
			key := vector.MustFixedColNoTypeCheck[int32](result.Batch.Vecs[0])[row]
			require.False(t, seen[key])
			seen[key] = true
			minJSON, err := types.DecodeJson(result.Batch.Vecs[1].GetBytesAt(row)).MarshalJSON()
			require.NoError(t, err)
			require.Equal(t, "1", string(minJSON))
			maxJSON, err := types.DecodeJson(result.Batch.Vecs[2].GetBytesAt(row)).MarshalJSON()
			require.NoError(t, err)
			require.Equal(t, "256", string(maxJSON))
		}
	}
	require.Len(t, seen, 64)
	require.Positive(t, g.OpAnalyzer.GetOpStats().SpillRows, "final group must physically spill")
}

// TestGroupJointGroupingFlagsPreserveStorageTruthOnActiveArms pins the D6
// joint activation contract at the operator seam (review repair, finding 1):
// the rollup replacement nulls every flag-false group-by vector, so an arm
// whose visible display key is active but whose hidden storage sibling is
// flag-false loses the storage truth on EVERY active group. The planner side
// must therefore activate both slots together; this test records the operator
// consequence of each flag shape: joint activation keeps both key vectors
// real, an inactive arm nulls both, and a display-only activation nulls the
// storage sibling (the pre-fix symptom the planner repair removes).
func TestGroupJointGroupingFlagsPreserveStorageTruthOnActiveArms(t *testing.T) {
	for _, tc := range []struct {
		name            string
		flags           []bool
		wantRows        int
		wantStorageKept bool
	}{
		{name: "joint active display and storage keep truth", flags: []bool{true, true}, wantRows: 3, wantStorageKept: true},
		{name: "inactive arm nulls both key vectors", flags: []bool{false, false}, wantRows: 1, wantStorageKept: false},
		{name: "display-only activation nulls the storage sibling", flags: []bool{true, false}, wantRows: 2, wantStorageKept: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			input := batch.NewWithSize(3)
			input.Vecs[0] = testutil.MakeVarcharVector([]string{"a", "a", "b"}, nil, proc.Mp())
			input.Vecs[1] = testutil.MakeInt32Vector([]int32{1, 2, 2}, nil, proc.Mp())
			input.Vecs[2] = testutil.MakeInt32Vector([]int32{1, 1, 1}, nil, proc.Mp())
			input.SetRowCount(3)

			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
			partial := newGroupOp(proc, []*plan.Expr{
				colExpr(0, types.T_varchar), colExpr(1, types.T_int32),
			}, []aggexec.AggFuncExecExpression{sumAgg(2)})
			partial.NeedEval = false
			partial.GroupingFlag = tc.flags
			partial.AppendChild(child)
			require.NoError(t, partial.Prepare(proc))
			partialOutputs := collectBatches(t, partial, proc)
			partials := make([]*batch.Batch, len(partialOutputs))
			for i := range partialOutputs {
				partials[i] = cloneBatch(t, proc, partialOutputs[i])
			}

			partial.Free(proc, false, nil)
			child.Free(proc, false, nil)

			mergeChild := colexec.NewMockOperator().WithBatchs(partials)
			merge := newMergeGroupOf(partial, []aggexec.AggFuncExecExpression{sumAgg(2)})
			merge.GroupingAware = true
			merge.AppendChild(mergeChild)
			require.NoError(t, merge.Prepare(proc))
			outputs := collectBatches(t, merge, proc)

			rows := 0
			storageNulls := 0
			for _, output := range outputs {
				rows += output.RowCount()
				wrapper := vector.GenerateFunctionFixedTypeParameter[int32](output.Vecs[1])
				for row := uint64(0); row < uint64(output.RowCount()); row++ {
					_, isNull := wrapper.GetValue(row)
					if isNull {
						storageNulls++
					}
				}
			}
			require.Equal(t, tc.wantRows, rows)
			if tc.wantStorageKept {
				require.Zero(t, storageNulls,
					"an activated arm keeps the storage sibling's truth on every group")
			} else {
				require.Equal(t, rows, storageNulls,
					"every flag-false storage slot is a rollup NULL on every arm")
			}

			merge.Free(proc, false, nil)
			mergeChild.Free(proc, false, nil)
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

func TestGroupDecimalAggregateArgumentFusion(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	narrow := types.New(types.T_decimal64, 15, 2)
	wide := types.New(types.T_decimal128, 15, 2)
	call := func(name string, args ...*plan.Expr) *plan.Expr {
		ts := make([]types.Type, len(args))
		for i, arg := range args {
			ts[i] = types.MustTypeFromPlan(arg.Typ)
		}
		f, err := function.GetFunctionByName(proc.Ctx, name, ts)
		require.NoError(t, err)
		return &plan.Expr{Typ: f.GetReturnType().PlanType(), Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: name, Obj: f.GetEncodedOverloadID()}, Args: args}}}
	}
	cast := func(col int32) *plan.Expr {
		e := call("cast", colExprWithType(col, narrow), &plan.Expr{Typ: wide.PlanType(), Expr: &plan.Expr_T{T: &plan.TargetType{}}})
		e.Typ = wide.PlanType()
		return e
	}
	one := &plan.Expr{Typ: types.New(types.T_decimal128, 19, 0).PlanType(), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Decimal128Val{Decimal128Val: &plan.Decimal128{A: 1}}}}}
	revenue := call("*", cast(0), call("-", one, cast(1)))
	widen := func(source *plan.Expr) *plan.Expr {
		typ := types.New(types.T_decimal256, source.Typ.Width, source.Typ.Scale)
		e := call("cast", source, &plan.Expr{Typ: typ.PlanType(), Expr: &plan.Expr_T{T: &plan.TargetType{}}})
		e.Typ = typ.PlanType()
		return e
	}
	charge := call("*", widen(revenue), widen(call("+", one, cast(2))))
	plus, minus := call("+", cast(0), cast(1)), call("-", cast(0), cast(1))
	makeSum := func(arg *plan.Expr) aggexec.AggFuncExecExpression {
		f, err := function.GetFunctionByName(proc.Ctx, "sum", []types.Type{types.MustTypeFromPlan(arg.Typ)})
		require.NoError(t, err)
		return aggexec.MakeAggFunctionExpression(f.GetEncodedOverloadID(), false, []*plan.Expr{arg}, nil)
	}
	sum, err := function.GetFunctionByName(proc.Ctx, "sum", []types.Type{types.MustTypeFromPlan(revenue.Typ)})
	require.NoError(t, err)
	g := newGroupOp(proc, nil, []aggexec.AggFuncExecExpression{
		aggexec.MakeAggFunctionExpression(sum.GetEncodedOverloadID(), false, []*plan.Expr{revenue}, nil), countStarLiteralAgg(), makeSum(charge), makeSum(plus), makeSum(minus),
	})
	child := colexec.NewMockOperator()
	g.AppendChild(child)
	defer func() { g.Free(proc, false, nil); child.Free(proc, false, nil); require.Zero(t, proc.Mp().CurrNB()) }()
	input := batch.NewWithSize(3)
	for i, values := range [][]types.Decimal64{{10000, 20000, 30000}, {5, 10, 20}, {8, 8, 8}} {
		input.Vecs[i] = vector.NewVec(narrow, proc.Mp())
		require.NoError(t, vector.AppendFixedList(input.Vecs[i], values, nil, proc.Mp()))
	}
	input.SetRowCount(3)
	child.WithBatchs([]*batch.Batch{input})
	require.NoError(t, g.Prepare(proc))
	// revenue is also part of charge: one executor evaluates it for both.
	require.NotNil(t, g.ctr.aggArgShared)
	require.Equal(t, "memo expression", g.ctr.aggArgEvaluate[0].Executor[0].TypeName())
	require.IsType(t, &colexec.FixedVectorExpressionExecutor{}, g.ctr.aggArgEvaluate[1].Executor[0])
	require.Equal(t, "bounded decimal arithmetic", g.ctr.aggArgEvaluate[2].Executor[0].TypeName())
	require.Equal(t, "bounded decimal arithmetic", g.ctr.aggArgEvaluate[3].Executor[0].TypeName())
	require.Equal(t, "bounded decimal arithmetic", g.ctr.aggArgEvaluate[4].Executor[0].TypeName())
	results := collectBatches(t, g, proc)
	require.Len(t, results, 1)
	// Every SUM took its argument as int64, without a decimal vector.
	for _, i := range []int{0, 2, 3, 4} {
		require.NotNil(t, g.ctr.aggArgInt64[i], "aggregate %d", i)
		require.Nil(t, g.ctr.aggArgEvaluate[i].Vec[0], "aggregate %d", i)
	}
	// SUM uses its existing Decimal256 carrier; the fused argument remains Decimal128.
	require.Equal(t, types.T_decimal128, g.ctr.aggArgEvaluate[0].Typ[0].Oid)
	sumResult := results[0].Vecs[0]
	require.Equal(t, types.T_decimal256, sumResult.GetType().Oid)
	require.Equal(t, int32(4), sumResult.GetType().Scale)
	require.Equal(t, "515.0000", vector.GetFixedAtWithTypeCheck[types.Decimal256](sumResult, 0).Format(4))
	require.Equal(t, int64(3), vector.GetFixedAtNoTypeCheck[int64](results[0].Vecs[1], 0))
	require.Equal(t, "556.200000", vector.GetFixedAtNoTypeCheck[types.Decimal256](results[0].Vecs[2], 0).Format(6))
	require.Equal(t, "600.35", vector.GetFixedAtNoTypeCheck[types.Decimal128](results[0].Vecs[3], 0).Format(2))
	require.Equal(t, "599.65", vector.GetFixedAtNoTypeCheck[types.Decimal128](results[0].Vecs[4], 0).Format(2))
	t.Run("multiple chunks", func(t *testing.T) {
		testGroupMultiChunkRevenue(t, makeSum(revenue))
	})
}

// Force the same revenue argument through several chunks of group state.
// The last batch revisits existing groups while the state is narrow.
func testGroupMultiChunkRevenue(t *testing.T, sum aggexec.AggFuncExecExpression) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	op := newGroupOp(proc, []*plan.Expr{colExpr(2, types.T_int32)}, []aggexec.AggFuncExecExpression{sum})
	child := colexec.NewMockOperator()
	op.AppendChild(child)
	defer func() { op.Free(proc, false, nil); child.Free(proc, false, nil); require.Zero(t, proc.Mp().CurrNB()) }()
	for _, start := range []int{0, aggBatchSize, 0} {
		b := batch.NewWithSize(3)
		child.WithBatchs([]*batch.Batch{b})
		b.Vecs[0] = vector.NewVec(types.New(types.T_decimal64, 15, 2), proc.Mp())
		b.Vecs[1] = vector.NewVec(types.New(types.T_decimal64, 15, 2), proc.Mp())
		b.Vecs[2] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
		for i := range aggBatchSize {
			require.NoError(t, vector.AppendFixed(b.Vecs[0], types.Decimal64(10000), false, proc.Mp()))
			require.NoError(t, vector.AppendFixed(b.Vecs[1], types.Decimal64(5), false, proc.Mp()))
			require.NoError(t, vector.AppendFixed(b.Vecs[2], int32(start+i), false, proc.Mp()))
		}
		b.SetRowCount(aggBatchSize)
	}
	require.NoError(t, op.Prepare(proc))
	seen := make(map[int32]bool)
	for {
		result, err := vm.Exec(op, proc)
		require.NoError(t, err)
		if result.Batch == nil || result.Status == vm.ExecStop {
			break
		}
		keys, sums := result.Batch.Vecs[0], result.Batch.Vecs[1]
		require.Equal(t, int32(4), sums.GetType().Scale)
		for i := range result.Batch.RowCount() {
			key := vector.GetFixedAtWithTypeCheck[int32](keys, i)
			require.False(t, seen[key])
			seen[key] = true
			expected := "95.0000"
			if key < aggBatchSize {
				expected = "190.0000"
			}
			require.Equal(t, expected, vector.GetFixedAtWithTypeCheck[types.Decimal256](sums, i).Format(4))
		}
	}
	require.Len(t, seen, 2*aggBatchSize)
	require.NotNil(t, op.ctr.aggArgInt64[0])
	require.Nil(t, op.ctr.aggArgEvaluate[0].Vec[0])
}

func TestGroupShuffleHashReload(t *testing.T) {
	t.Run("wide first", func(t *testing.T) { checkGroupShuffleHashReload(t, 65, 3, 130) })
	t.Run("narrow first", func(t *testing.T) { checkGroupShuffleHashReload(t, 3, 65, 0) })
}

func checkGroupShuffleHashReload(t *testing.T, first, second, reused int) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetStringShuffleHashAlgorithm(process.StringShuffleHashComplete)
	makeInput := func(n int) *batch.Batch {
		b := batch.NewWithSize(1)
		b.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
		for i := range n {
			key := fmt.Sprintf("%096d", i)
			if i < 2 {
				key = ""
			}
			require.NoError(t, vector.AppendBytes(b.Vecs[0], []byte(key), i == 0, proc.Mp()))
		}
		b.SetRowCount(n)
		return b
	}
	// Both orders have the same multiset. Only the wide-first order should
	// pay for hash transport, including after spilling the first 65 groups.
	input := []*batch.Batch{makeInput(first), makeInput(second), makeInput(65)}
	inputBytes := input[0].Size() + input[1].Size() + input[2].Size()
	child := colexec.NewMockOperator().WithBatchs(input)
	s := shuffle.NewArgument()
	s.BucketNum = 1
	s.ShuffleType = int32(plan.ShuffleType_Hash)
	s.GroupInputCols = 1
	s.SetShufflePool(shuffle.NewShufflePool(1, 1, false))
	s.AppendChild(child)
	g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_varchar)}, []aggexec.AggFuncExecExpression{countStarAgg()})
	g.SpillMem = 64
	g.AppendChild(s)
	require.NoError(t, vm.Prepare(g, proc))
	got := make(map[string]int64)
	for {
		r, err := vm.Exec(g, proc)
		require.NoError(t, err)
		if r.Batch == nil || r.Status == vm.ExecStop {
			break
		}
		for i, n := range vector.MustFixedColNoTypeCheck[int64](r.Batch.Vecs[1]) {
			k := string(r.Batch.Vecs[0].GetBytesAt(i))
			if r.Batch.Vecs[0].IsNull(uint64(i)) {
				k = "NULL"
			}
			require.NotContains(t, got, k)
			got[k] = n
		}
	}
	require.Len(t, got, 65)
	require.Equal(t, int64(3), got["NULL"])
	require.Equal(t, int64(3), got[""])
	require.Equal(t, int64(3), got[fmt.Sprintf("%096d", 2)])
	for i := 3; i < 65; i++ {
		require.Equal(t, int64(2), got[fmt.Sprintf("%096d", i)])
	}
	stats := g.OpAnalyzer.GetOpStats().ExtraStats
	require.EqualValues(t, reused, stats["GroupReusedHashRows"])
	require.EqualValues(t, inputBytes+8*reused, s.OpAnalyzer.GetOpStats().OutputSize)
	require.Positive(t, stats["GroupSpillReloadRecords"])
	s.Reset(proc, false, nil)
	g.Free(proc, false, nil)
	s.Free(proc, false, nil)
	child.Free(proc, false, nil)
	require.Zero(t, proc.Mp().CurrNB())
}
