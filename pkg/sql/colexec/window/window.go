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

package window

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/udaexec"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sort"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/mergeorder"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/window/ewm"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "window"

// The EWM dispatch's staged-row layout factors (bytes): this file is this
// package's allocation-owner for physical size/layout accounting (the
// repository's unsafe allowlist covers it), so the EWM dispatch file itself
// stays unsafe-free and reads these values for its staging budget.
var (
	ewmRowSize = int(unsafe.Sizeof(ewm.Row{}))
	ewmKeySize = int(unsafe.Sizeof(ewm.KeyVal{}))
)

// The Go header sizes a kept OVER () total chunk is charged for: its batch,
// and per column a vector plus the slot that points at it. They live here for
// the same reason as the EWM factors above.
const (
	batchHeaderSize  = uint64(unsafe.Sizeof(batch.Batch{}))
	vectorHeaderSize = uint64(unsafe.Sizeof(vector.Vector{}) + unsafe.Sizeof((*vector.Vector)(nil)))
)

// A Window call can spend a long time inside one frame evaluation, especially
// for running frames whose aggregate work is quadratic in the partition size.
// Keep the cancellation polling overhead bounded while still allowing KILL
// QUERY / KILL CONNECTION to interrupt that work promptly.
const cancellationCheckInterval = 1024

func checkCanceled(proc *process.Process, iteration int) error {
	if iteration&(cancellationCheckInterval-1) != 0 {
		return nil
	}
	if err, canceled := vm.CancelCheck(proc); canceled {
		return err
	}
	return nil
}

func (window *Window) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": window")
}

func (window *Window) OpType() vm.OpType {
	return vm.Window
}

func (window *Window) Prepare(proc *process.Process) (err error) {
	window.ctr.cleanOutput(proc)
	window.ctr.resetRowNumber()
	// Retire reusable materialized input before entering a streaming generation
	// or admitting copies under an account, including unaccounted reuse.
	if window.ctr.bat != nil && (window.ctr.allocation.Account != nil || window.canStreamRowNumber()) {
		window.Free(proc, false, nil)
	}

	if window.OpAnalyzer == nil {
		window.OpAnalyzer = process.NewAnalyzer(window.GetIdx(), window.IsFirst, window.IsLast, "window")
	} else {
		window.OpAnalyzer.Reset()
	}

	ctr := &window.ctr

	// Runtime frames belong to one Prepare generation. Build them off to the
	// side and publish only after the rest of Prepare succeeds, so neither a
	// bound-evaluation error nor a later setup error exposes partial state.
	ctr.runtimeFrames = nil
	runtimeFrames := make([]*plan.FrameClause, len(window.WinSpecList))
	for i, expr := range window.WinSpecList {
		if expr == nil || expr.GetW() == nil {
			continue
		}
		runtimeFrames[i], err = materializeWindowFrame(proc, expr.GetW().Frame)
		if err != nil {
			return err
		}
	}

	if len(ctr.aggVecs) == 0 {
		exprMP, err := ctr.expressionMP(proc)
		if err != nil {
			return err
		}
		ctr.aggVecs = make([]colexec.ExprEvalVector, len(window.Aggs))
		for i, ag := range window.Aggs {
			expressions := ag.GetArgExpressions()
			if ctr.aggVecs[i], err = colexec.MakeEvalVectorWithAllocation(proc, expressions, exprMP); err != nil {
				return err
			}
		}
	}

	if err = ctr.prepareUdas(window, proc); err != nil {
		return err
	}

	w := window.WinSpecList[0].Expr.(*plan.Expr_W).W
	if len(w.PartitionBy) == 0 || window.PartitionTopN {
		ctr.status = receiveAll
	}

	ctr.runtimeFrames = runtimeFrames
	ctr.streamRowNumber = window.canStreamRowNumber()
	return nil
}

func materializeWindowFrame(proc *process.Process, planned *plan.FrameClause) (*plan.FrameClause, error) {
	if planned == nil {
		return nil, nil
	}

	runtimeFrame := &plan.FrameClause{Type: planned.Type}
	var err error
	if planned.Type == plan.FrameClause_ROWS || planned.Type == plan.FrameClause_RANGE {
		runtimeFrame.Start, err = materializeWindowBound(proc, planned.Start, planned.Type)
		if err != nil {
			return nil, err
		}
		runtimeFrame.End, err = materializeWindowBound(proc, planned.End, planned.Type)
		if err != nil {
			return nil, err
		}
		return runtimeFrame, nil
	}

	runtimeFrame.Start = cloneFrameBound(planned.Start)
	runtimeFrame.End = cloneFrameBound(planned.End)
	return runtimeFrame, nil
}

func cloneFrameBound(planned *plan.FrameBound) *plan.FrameBound {
	if planned == nil {
		return nil
	}
	return &plan.FrameBound{
		Type:      planned.Type,
		UnBounded: planned.UnBounded,
		Val:       planned.Val,
	}
}

func materializeWindowBound(
	proc *process.Process,
	planned *plan.FrameBound,
	frameType plan.FrameClause_FrameType,
) (*plan.FrameBound, error) {
	runtimeBound := cloneFrameBound(planned)
	if planned == nil || planned.Val == nil || planned.Val.GetLit() != nil {
		return runtimeBound, nil
	}
	if frameType == plan.FrameClause_RANGE && planned.Val.GetList() != nil {
		value, err := materializeWindowInterval(proc, planned.Val)
		if err != nil {
			return nil, err
		}
		runtimeBound.Val = value
		return runtimeBound, nil
	}
	if frameType == plan.FrameClause_RANGE && planned.Val.GetVec() != nil {
		_, err := decimal256RangeOffset(planned.Val, planned.Val.Typ)
		return runtimeBound, err
	}
	if proc == nil || proc.GetPrepareParams() == nil {
		return nil, moerr.NewInvalidInputNoCtx("window frame bound parameter is missing")
	}

	executor, err := colexec.NewExpressionExecutor(proc, planned.Val)
	if err != nil {
		return nil, err
	}
	defer executor.Free()

	vec, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		return nil, err
	}
	if vec == nil || vec.Length() != 1 {
		return nil, moerr.NewInvalidInput(proc.Ctx, "window frame bound must evaluate to exactly one value")
	}
	if vec.IsNull(0) {
		return nil, moerr.NewInvalidInput(proc.Ctx, "window frame bound cannot be NULL")
	}
	if frameType == plan.FrameClause_ROWS && vec.GetType().Oid != types.T_uint64 {
		return nil, moerr.NewInvalidInputf(
			proc.Ctx,
			"window frame bound must evaluate to uint64, got %s",
			vec.GetType().String(),
		)
	}
	if frameType == plan.FrameClause_RANGE {
		if err = validateRangeFrameBound(proc.Ctx, vec); err != nil {
			return nil, err
		}
	}
	if vec.GetType().Oid == types.T_decimal256 {
		data, err := vec.MarshalBinary()
		if err != nil {
			return nil, err
		}
		runtimeBound.Val = &plan.Expr{Typ: planned.Val.Typ, Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{
			Len: 1, Data: data,
		}}}
		return runtimeBound, nil
	}

	runtimeBound.Val = &plan.Expr{
		Typ:  planned.Val.Typ,
		Expr: &plan.Expr_Lit{Lit: rule.GetConstantValue(vec, false, 0, rule.ExprStringSource(planned.Val, proc))},
	}
	return runtimeBound, nil
}

func validateRangeFrameBound(ctx context.Context, vec *vector.Vector) error {
	valid := true
	switch vec.GetType().Oid {
	case types.T_bit, types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
	case types.T_int8:
		valid = vector.MustFixedColWithTypeCheck[int8](vec)[0] >= 0
	case types.T_int16:
		valid = vector.MustFixedColWithTypeCheck[int16](vec)[0] >= 0
	case types.T_int32:
		valid = vector.MustFixedColWithTypeCheck[int32](vec)[0] >= 0
	case types.T_int64:
		valid = vector.MustFixedColWithTypeCheck[int64](vec)[0] >= 0
	case types.T_float32:
		value := vector.MustFixedColWithTypeCheck[float32](vec)[0]
		valid = value >= 0 && !math.IsInf(float64(value), 0) && !math.IsNaN(float64(value))
	case types.T_float64:
		value := vector.MustFixedColWithTypeCheck[float64](vec)[0]
		valid = value >= 0 && !math.IsInf(value, 0) && !math.IsNaN(value)
	case types.T_decimal64:
		valid = !vector.MustFixedColWithTypeCheck[types.Decimal64](vec)[0].Sign()
	case types.T_decimal128:
		valid = !vector.MustFixedColWithTypeCheck[types.Decimal128](vec)[0].Sign()
	case types.T_decimal256:
		valid = !vector.MustFixedColWithTypeCheck[types.Decimal256](vec)[0].Sign()
	default:
		return moerr.NewInvalidInputf(
			ctx,
			"window RANGE frame bound must be numeric, got %s",
			vec.GetType().String(),
		)
	}
	if !valid {
		return moerr.NewInvalidInput(ctx, "window RANGE frame bound must be a finite non-negative numeric value")
	}
	return nil
}

func (ctr *container) frameAt(idx int, planned *plan.FrameClause) *plan.FrameClause {
	if idx >= 0 && idx < len(ctr.runtimeFrames) && ctr.runtimeFrames[idx] != nil {
		return ctr.runtimeFrames[idx]
	}
	return planned
}

// decimal256RangeOffset borrows a bounded singleton encoding and returns its
// coefficient by value. It neither retains the vector nor allocates in the
// row-search path. The payload is owned by the immutable plan/runtime frame.
func decimal256RangeOffset(expr *plan.Expr, orderType plan.Type) (types.Decimal256, error) {
	var zero types.Decimal256
	literal := expr.GetVec()
	// Non-NULL fixed singleton: type, class, length, three length prefixes,
	// 32 coefficient bytes and sorted flag. Reject unbounded bitmap/area data
	// before unmarshalling on every row.
	if literal == nil || literal.Len != 1 || len(literal.Data) != types.TSize+50 ||
		expr.Typ.Id != int32(types.T_decimal256) || orderType.Id != int32(types.T_decimal256) || expr.Typ.Scale != orderType.Scale ||
		expr.Typ.Width != orderType.Width {
		return zero, moerr.NewInvalidInputNoCtx("invalid Decimal256 window RANGE bound")
	}
	var value vector.Vector
	if err := value.UnmarshalBinary(literal.Data); err != nil {
		return zero, err
	}
	typ := value.GetType()
	if typ.Oid != types.T_decimal256 || typ.Width != orderType.Width || typ.Scale != orderType.Scale ||
		value.Length() != 1 || value.IsNull(0) || len(value.GetData()) != 32 || len(value.GetArea()) != 0 {
		return zero, moerr.NewInvalidInputNoCtx("invalid Decimal256 window RANGE bound")
	}
	offset := vector.GetFixedAtNoTypeCheck[types.Decimal256](&value, 0)
	if offset.Sign() {
		return zero, moerr.NewInvalidInputNoCtx("window RANGE frame bound must be a finite non-negative numeric value")
	}
	return offset, nil
}

// appendInput owns the materialized input independently of the child. With a
// Window account bound, every retained data/area/null/grouping allocation is
// copied through Window's accounted view (an off-heap copy); without one, the
// legacy copy policy is retained.
func (ctr *container) appendInput(proc *process.Process, input *batch.Batch) error {
	mp, err := ctr.allocation.MP(proc)
	if err != nil {
		return err
	}
	ctr.bat, err = ctr.bat.AppendWithCopy(proc.Ctx, mp, input)
	return err
}

func (window *Window) Call(proc *process.Process) (callResult vm.CallResult, callErr error) {
	ctr := &window.ctr
	defer func() {
		if callErr != nil {
			ctr.freeSlidingDistinct(proc)
			ctr.freeAggregateStates(proc)
		}
		callErr = hashbuild.TerminalBudgetErrorForOperator(proc.Ctx, "window", callErr)
	}()

	analyzer := window.OpAnalyzer

	var err error
	// A returned batch is valid through the caller's processing of it. Once the
	// next Call begins, release its borrowed input windows and owned result
	// vector before reusing any operator state.
	ctr.cleanOutput(proc)
	if ctr.streamRowNumber {
		result, err := window.callRowNumber(proc)
		if err != nil {
			ctr.resetRowNumber()
		}
		return result, err
	}

	for {
		if err, canceled := vm.CancelCheck(proc); canceled {
			return vm.CancelResult, err
		}
		switch ctr.status {
		case receiveAll:
			for {
				result, err := vm.ChildrenCall(window.GetChildren(0), proc, analyzer)
				if err != nil {
					return result, err
				}
				if result.Status == vm.ExecYield {
					return result, nil
				}
				if result.Batch == nil {
					if window.Total != nil {
						ctr.status = share
					} else if ctr.bat != nil && !ctr.bat.IsEmpty() {
						ctr.status = eval
					} else {
						ctr.status = done
					}
					break
				}
				if result.Batch.IsEmpty() {
					continue
				}
				if window.Total != nil {
					err = ctr.appendTotalInput(window, proc, result.Batch)
				} else {
					err = ctr.appendInput(proc, result.Batch)
				}
				if err != nil {
					return result, err
				}
			}
		case share:
			if err = ctr.shareTotals(window, proc); err != nil {
				return vm.NewCallResult(), err
			}
			ctr.status = emitTotal
		case emitTotal:
			result := vm.NewCallResult()
			if result.Batch, err = ctr.emitTotal(proc, analyzer); err != nil {
				return result, err
			}
			if result.Batch == nil {
				ctr.status = done
				continue
			}
			result.Status = vm.ExecNext
			return result, nil
		case receive:
			result, err := vm.ChildrenCall(window.GetChildren(0), proc, analyzer)
			if err != nil {
				return result, err
			}
			if result.Status == vm.ExecYield {
				return result, nil
			}
			if result.Batch == nil {
				ctr.status = done
			} else if result.Batch.IsEmpty() {
				continue
			} else {
				ctr.status = eval
				if ctr.bat != nil {
					ctr.bat.CleanOnlyData()
				}
				err = ctr.appendInput(proc, result.Batch)
				if err != nil {
					return result, err
				}
			}
		case eval:
			result := vm.NewCallResult()
			// A new materialized input batch starts a new aggregate generation.
			// Normally the previous generation is released after its last chunk;
			// this also closes reuse after an interrupted or failed generation.
			ctr.freeLocalRankIndex()
			ctr.freeRunningAgg()
			ctr.freeSlidingDistinct(proc)
			ctr.freeFullPartitionResults(proc)
			ctr.freeAggregateStates(proc)
			if len(window.WinSpecList) > 1 {
				ctr.aggregateStates = make([]windowAggregateState, len(window.WinSpecList))
			}
			// The civil-order index describes this generation's row range; the
			// next generation reuses the accumulated batch's storage vectors,
			// so an entry kept across generations could answer a cache lookup
			// with the previous partition's stale spans. Clear it here, with
			// the other generation-scoped state.
			ctr.clearCivilOrder()
			ctr.freeIndicatorState(proc)
			ctr.freeEwmState()
			if err = ctr.evalAggVector(ctr.bat, proc); err != nil {
				return result, err
			}
			for i := range window.WinSpecList {
				if err = ctr.validateLagLeadOffsets(i, window, proc); err != nil {
					return result, err
				}
			}
			if err = ctr.validateIndicatorPeriods(0, window, proc); err != nil {
				return result, err
			}

			// Compatible expressions share this materialized and sorted partition.
			// Keep the materialized and sorted logical partition, then evaluate it
			// lazily in bounded output chunks. A LIMIT consumer can stop after the
			// first chunk without forcing the remaining frame calculations.
			ctr.clearSortState()
			w := window.WinSpecList[0]
			if window.PartitionTopN {
				window.Fs = makePartitionTopNOrderBy(w)
			} else {
				window.Fs = makeOrderBy(w)
			}
			if window.Fs != nil {
				if len(ctr.orderVecs) == 0 {
					exprMP, err := ctr.expressionMP(proc)
					if err != nil {
						return result, err
					}
					ctr.orderVecs = make([]colexec.ExprEvalVector, len(window.Fs))
					for j := range ctr.orderVecs {
						ctr.orderVecs[j], err = colexec.MakeEvalVectorWithAllocation(proc, []*plan.Expr{window.Fs[j].Expr}, exprMP)
						if err != nil {
							return result, err
						}
					}
				}

				if _, err = ctr.processOrder(0, window, ctr.bat, proc); err != nil {
					return result, err
				}
			}
			ctr.emitOffset = 0
			ctr.status = emit

		case emit:
			result := vm.NewCallResult()
			start := ctr.emitOffset
			end := min(start+colexec.DefaultBatchSize, ctr.bat.RowCount())
			var singleResult [1]*vector.Vector
			vecs := singleResult[:]
			if len(window.WinSpecList) > 1 {
				vecs = make([]*vector.Vector, len(window.WinSpecList))
			}
			for i := range vecs {
				vecs[i], err = ctr.processFusedFuncRange(i, window, proc, analyzer, start, end)
				if err != nil {
					break
				}
			}
			if err == nil {
				result.Batch, err = ctr.makeResultBatch(start, end, vecs...)
			}
			if err != nil {
				for _, vec := range vecs {
					if vec != nil {
						ctr.allocation.FreeVector(proc, vec)
					}
				}
				return result, err
			}

			ctr.emitOffset = end
			if end == ctr.bat.RowCount() {
				if len(window.WinSpecList[0].Expr.(*plan.Expr_W).W.PartitionBy) == 0 {
					ctr.status = done
				} else {
					ctr.status = receive
				}
			}

			result.Status = vm.ExecNext
			return result, nil
		case done:
			result := vm.NewCallResult()
			result.Status = vm.ExecStop
			return result, nil
		}
	}
}

func (ctr *container) makeResultBatch(start, end int, vecs ...*vector.Vector) (*batch.Batch, error) {
	for _, vec := range vecs {
		if vec == nil || vec.Length() != end-start {
			return nil, moerr.NewInternalErrorNoCtx("window result length does not match output chunk")
		}
	}
	rBat, err := ctr.bat.Window(start, end)
	if err != nil {
		return nil, err
	}
	ctr.rBatWindowCols = len(rBat.Vecs)
	rBat.Vecs = append(rBat.Vecs, vecs...)
	rBat.SetRowCount(end - start)
	ctr.rBat = rBat
	return rBat, nil
}

func (ctr *container) processFusedFuncRange(idx int, ap *Window, proc *process.Process,
	analyzer process.Analyzer, start, end int) (*vector.Vector, error) {
	if len(ctr.aggregateStates) == 0 {
		return ctr.processFuncRange(idx, ap, proc, analyzer, start, end)
	}
	ctr.windowAggregateState = ctr.aggregateStates[idx]
	defer func() {
		ctr.aggregateStates[idx] = ctr.windowAggregateState
		ctr.windowAggregateState = windowAggregateState{}
	}()
	return ctr.processFuncRange(idx, ap, proc, analyzer, start, end)
}

// processFunc retains the full-range helper used by focused cancellation
// tests. Production Call uses processFuncRange with bounded output ranges.
func (ctr *container) processFunc(idx int, ap *Window, proc *process.Process, analyzer process.Analyzer) error {
	vec, err := ctr.processFuncRange(idx, ap, proc, analyzer, 0, ctr.bat.RowCount())
	if vec != nil {
		ctr.allocation.FreeVector(proc, vec)
	}
	return err
}

func (ctr *container) processFuncRange(
	idx int,
	ap *Window,
	proc *process.Process,
	analyzer process.Analyzer,
	outputStart int,
	outputEnd int,
) (*vector.Vector, error) {
	if outputStart < 0 || outputEnd <= outputStart || outputEnd > ctr.bat.RowCount() {
		return nil, moerr.NewInternalErrorNoCtx("invalid window output range")
	}

	w := ap.WinSpecList[idx].Expr.(*plan.Expr_W).W
	funcName := w.Name
	var (
		vec *vector.Vector
		err error
	)
	switch {
	case function.GetFunctionIsWinIndicatorFunByName(funcName):
		// Technical-indicator kernels (issue #29949) are per-partition
		// sequential-state machines: they borrow the value-function
		// materialization and emit from a cached, incrementally advanced
		// prefix (docs/design/technical_indicator_window_kernels.md 5.2).
		vec, err = ctr.processIndicatorFuncRange(idx, ap, proc, outputStart, outputEnd)
	case function.GetFunctionIsWinEwmFunByName(funcName):
		// The ewm window statistics own a dedicated resumable dispatch:
		// whole peer groups, exactly-once merges, per-partition accounts
		// and the bounded in-loop cancellation contract (§9).
		vec, err = ctr.processEwmFuncRange(idx, ap, proc, funcName, outputStart, outputEnd)
	case function.GetFunctionIsWinValueFunByName(funcName):
		// Value window functions use direct source-row lookup and therefore can
		// materialize only the rows requested by this output chunk.
		vec, err = ctr.processValueFuncRange(idx, ap, proc, outputStart, outputEnd)
	case function.GetFunctionIsWinOrderFunByName(funcName):
		// Rank-family functions are derived directly from the sorted peer
		// boundaries. This avoids building one aggregate group per input row.
		vec, err = ctr.processOrderFuncRange(idx, ap, proc, outputStart, outputEnd)
	default:
		vec, err = ctr.processAggregateFuncRange(idx, ap, proc, outputStart, outputEnd)
	}
	if err != nil {
		return nil, err
	}
	if ctr.localRank != nil && ctr.localRank.end <= outputEnd {
		// Completed partition state must not compete with the next input copy.
		ctr.freeLocalRankIndex()
	}
	analyzer.Alloc(int64(vec.Size()))
	return vec, nil
}

func (ctr *container) makeAggregateExecutor(
	idx int,
	ap *Window,
	proc *process.Process,
	groupCount int,
) error {
	ctr.freeAggFun()
	ctr.batAggs = make([]aggexec.AggFuncExec, len(ap.Aggs))
	exec, err := ctr.newAggregateExecutor(idx, ap, proc, groupCount)
	if err != nil {
		ctr.batAggs = nil
		return err
	}
	ctr.batAggs[idx] = exec
	return nil
}

// mergeOne folds group src of from into output group dst of aggregate idx;
// from may be that aggregate's own executor.
func (ctr *container) mergeOne(idx int, from aggexec.AggFuncExec, dst, src int) error {
	ctr.mergeGroup[0] = uint64(dst + 1)
	return ctr.batAggs[idx].BatchMerge(from, src, ctr.mergeGroup[:])
}

func (ctr *container) newAggregateExecutor(
	idx int,
	ap *Window,
	proc *process.Process,
	groupCount int,
) (aggexec.AggFuncExec, error) {
	ag := ap.Aggs[idx]
	// Derive one argument type per aggregate argument so multi-argument
	// window aggregates (for example json_objectagg) match Group's contract.
	argExprs := ag.GetArgExpressions()
	argTypes := make([]types.Type, len(argExprs))
	for j, arg := range argExprs {
		argTypes[j] = types.MustTypeFromPlan(arg.Typ)
	}

	var exec aggexec.AggFuncExec
	var err error
	if idx < len(ctr.udas) && ctr.udas[idx] != nil {
		factory := ctr.udas[idx].Definition
		if ctr.udas[idx].HasMoving() && ctr.slidingFrame(idx, ap) {
			factory = ctr.udas[idx].MovingDefinition
		}
		exec, err = aggexec.MakeDefinedGroupAgg(proc.Mp(), factory,
			ag.GetAggID(), ag.IsDistinct(), false, nil, nil, argTypes...)
	} else {
		exec, err = aggexec.MakeAgg(proc.Mp(), ag.GetAggID(), ag.IsDistinct(), argTypes...)
	}
	if err != nil {
		return nil, err
	}
	if err = ctr.allocation.BindAggregate(exec); err != nil {
		exec.Free()
		return nil, err
	}
	aggexec.ConfigureGroupConcatWarningRetention(
		exec, process.WarningDiagnosticRetentionLimitForProcess(proc))
	aggexec.ConfigureGroupConcatWarningBudget(
		exec, process.WarningDiagnosticBudgetForProcess(proc))
	aggexec.ConfigureGroupConcatTimeZone(exec, proc.Base.SessionInfo.TimeZone)
	succeeded := false
	defer func() {
		if !succeeded {
			exec.Free()
		}
	}()
	if config := ag.GetExtraConfig(); config != nil {
		if err = exec.Configure(config); err != nil {
			return nil, err
		}
	}
	aggexec.ConfigureOrderedPercentileSpill(
		exec,
		colexec.ResolveSpillThreshold(ap.SpillThreshold),
		proc.Ctx,
		func() (*os.File, error) {
			spillFS, spillErr := proc.GetSpillFileService()
			if spillErr != nil {
				return nil, spillErr
			}
			id, _ := uuid.NewV7()
			return spillFS.CreateAndRemoveFile(
				proc.Ctx,
				fmt.Sprintf("window_ordered_percentile_run_%s", id.String()),
			)
		},
		func(bytes, rows, retainedMemory int64) {
			ap.OpAnalyzer.Spill(bytes)
			ap.OpAnalyzer.SpillRows(rows)
			ap.OpAnalyzer.SetMemUsed(retainedMemory)
		},
	)
	if err = aggexec.GrowWindowGroups(exec, groupCount); err != nil {
		return nil, err
	}
	succeeded = true
	return exec, nil
}

// slidingFrame reports whether aggregate idx's frame is one whose start
// moves, which a sliding aggregate maintains.
func (ctr *container) slidingFrame(idx int, ap *Window) bool {
	w := ap.WinSpecList[idx].Expr.(*plan.Expr_W).W
	frame := ctr.frameAt(idx, w.Frame)
	return boundedSlidingRowsFrame(frame) || boundedSlidingRangeFrame(frame, ctr.orderVecs)
}

// prepareUdas makes the program of each user-defined aggregate of
// window.Aggs, in proc.
func (ctr *container) prepareUdas(window *Window, proc *process.Process) error {
	ctr.freeUdas()
	for i, ag := range window.Aggs {
		if ag.GetAggID() != aggexec.AggIdOfUda {
			continue
		}
		mp, err := ctr.expressionMP(proc)
		if err != nil {
			return err
		}
		if ctr.udas == nil {
			ctr.udas = make([]*udaexec.Program, len(window.Aggs))
		}
		if ctr.udas[i], err = udaexec.New(proc, ag.GetExtraConfig(), mp); err != nil {
			return err
		}
	}
	return nil
}

func (ctr *container) processAggregateFuncRange(
	idx int,
	ap *Window,
	proc *process.Process,
	outputStart int,
	outputEnd int,
) (*vector.Vector, error) {
	_, mpErr := ctr.allocation.MP(proc)
	if mpErr != nil {
		return nil, mpErr
	}
	w := ap.WinSpecList[idx].Expr.(*plan.Expr_W).W
	frame := ctr.frameAt(idx, w.Frame)
	wholeFrame := fullPartitionWindowFrame(frame) ||
		(cumulativeRangeWindowFrame(frame) && len(w.OrderBy) == 0 && len(ctr.orderVecs) == 0)
	if wholeFrame && aggexec.TraitsOf(ap.Aggs[idx].GetAggID()).WindowMode.EvaluatesFullPartition() {
		return ctr.processFullPartitionRange(
			idx, ap, proc, outputStart, outputEnd)
	}

	// Only the local scalar DISTINCT protocol uses the active-key table.
	// RANGE frames that can select disjoint civil-time spans continue below.
	ag := ap.Aggs[idx]
	prefixRows := cumulativeRowsFrame(frame, ctr.ps, ctr.bat.RowCount())
	if ag.IsDistinct() && len(ag.GetArgExpressions()) == 1 && ag.GetExtraConfig() == nil &&
		(frame.Type == plan.FrameClause_ROWS && frame.Start != nil && !frame.Start.UnBounded && !prefixRows ||
			boundedSlidingRangeFrame(frame, ctr.orderVecs)) {
		switch ag.GetAggID() {
		case aggexec.AggIdOfCountColumn, aggexec.AggIdOfSum, aggexec.AggIdOfAvg:
			return ctr.processSlidingDistinctRange(idx, ap, proc, outputStart, outputEnd, frame)
		}
	}

	if err := ctr.makeAggregateExecutor(idx, ap, proc, outputEnd-outputStart); err != nil {
		return nil, err
	}
	defer ctr.freeAggFun()

	if cumulativeRangeWindowFrame(frame) && singleWindowPartition(ctr.ps) && len(ctr.os) > 0 &&
		cumulativePartitionUsesRunning(0, ctr.bat.RowCount()) &&
		aggexec.SupportsWindowPrefixSnapshot(ctr.batAggs[idx]) {
		monotonic, err := ctr.windowPrefixOrderMonotonic(proc)
		if err != nil {
			return nil, err
		}
		if monotonic {
			return ctr.processSlidingAggregateFuncRange(idx, ap, proc, outputStart, outputEnd, frame, true)
		}
	}
	if prefixRows && aggexec.MergePreservesSource(ctr.batAggs[idx]) {
		return ctr.processCumulativeAggregateFuncRange(idx, ap, proc, outputStart, outputEnd)
	}
	if (boundedSlidingRowsFrame(frame) || boundedSlidingRangeFrame(frame, ctr.orderVecs)) &&
		aggexec.MergePreservesSource(ctr.batAggs[idx]) &&
		aggexec.SupportsWindowSliding(ctr.batAggs[idx]) {
		return ctr.processSlidingAggregateFuncRange(idx, ap, proc, outputStart, outputEnd, frame, false)
	}

	fill, err := aggexec.BindWindowFill(ctr.batAggs[idx], ctr.aggVecs[idx].Vec)
	if err != nil {
		return nil, err
	}

	n := ctr.bat.RowCount()
	for j := outputStart; j < outputEnd; j++ {
		if err := checkCanceled(proc, j-outputStart); err != nil {
			return nil, err
		}

		partitionStart, partitionEnd := 0, n
		if ctr.ps != nil {
			partitionStart, partitionEnd = buildPartitionInterval(ctr.ps, j, n)
		}

		left, right, selection, err := ctr.buildIntervalRows(
			proc, j, partitionStart, partitionEnd, frame)
		if err != nil {
			return nil, err
		}
		if selection == nil && (right < partitionStart || left > partitionEnd || left >= right) {
			continue
		}
		left = max(left, partitionStart)
		right = min(right, partitionEnd)

		group := j - outputStart
		if selection == nil {
			for k := left; k < right; k++ {
				if err = checkCanceled(proc, k-left); err != nil {
					return nil, err
				}
				if err = fill(group, k); err != nil {
					return nil, err
				}
			}
		} else {
			iteration := 0
			for _, span := range selection.spans {
				for frameRow := span.start; frameRow < span.end; frameRow++ {
					if err = checkCanceled(proc, iteration); err != nil {
						return nil, err
					}
					iteration++
					if err = fill(group, frameRow); err != nil {
						return nil, err
					}
				}
			}
		}
	}

	vecs, err := aggexec.FlushWithContext(proc.Ctx, ctr.batAggs[idx])
	if err != nil {
		return nil, err
	}
	// groupCount is bounded by DefaultBatchSize (the aggregate chunk size),
	// so this is normally the zero-copy one-vector path. Keep the merge for
	// defensive compatibility with aggregate implementations that split early.
	vec, err := aggexec.MergeSplitResult(vecs)
	if err != nil {
		return nil, err
	}
	aggexec.ReportGroupConcatWarnings(ctr.batAggs[idx], proc.GetWarningSink())
	// Aggregate state initializes its physical capacity as NULL. Keep only
	// logical-row nulls so downstream HasNull checks do not see an unused tail.
	nulls.RemoveRange(vec.GetNulls(), uint64(vec.Length()), math.MaxUint64)
	return vec, nil
}

func fullPartitionWindowFrame(frame *plan.FrameClause) bool {
	return frame != nil && frame.Start != nil && frame.End != nil &&
		frame.Start.Type == plan.FrameBound_PRECEDING && frame.Start.UnBounded &&
		frame.End.Type == plan.FrameBound_FOLLOWING && frame.End.UnBounded
}

func cumulativeRangeWindowFrame(frame *plan.FrameClause) bool {
	return frame != nil && frame.Type == plan.FrameClause_RANGE && frame.Start != nil && frame.End != nil &&
		frame.Start.Type == plan.FrameBound_PRECEDING && frame.Start.UnBounded &&
		frame.End.Type == plan.FrameBound_CURRENT_ROW && !frame.End.UnBounded
}

func singleWindowPartition(partitions []int64) bool {
	return len(partitions) == 0 || len(partitions) == 1 && partitions[0] == 0
}

// A single TIMESTAMP order key may select disjoint civil-time spans at a DST
// fold. Reuse the existing generation-scoped index to prove monotonicity.
// Multi-key order and constant vectors do not use the civil-time selector.
func (ctr *container) windowPrefixOrderMonotonic(proc *process.Process) (bool, error) {
	order := ctr.orderVecs
	if len(order) != 1 || len(order[0].Vec) != 1 || order[0].Vec[0] == nil ||
		order[0].Vec[0].GetType().Oid != types.T_timestamp || order[0].Vec[0].IsConst() {
		return true, nil
	}
	index, err := ctr.timestampCivilOrderIndex(proc, windowSessionLocation(proc), 0,
		ctr.bat.RowCount(), order[0].Vec[0], ctr.rangeDescending())
	if err != nil {
		return false, err
	}
	return !index.hasFold, nil
}

// processFullPartitionRange evaluates each partition once and broadcasts its
// result. Ordinary aggregates evaluate only partitions needed by the requested
// output range, preserving LIMIT/error behavior and amortizing setup over small
// partitions. Aggregates whose window mode is WindowAllPartitions (the
// ordered-set aggregates) evaluate every partition at once.
func (ctr *container) processFullPartitionRange(
	idx int,
	ap *Window,
	proc *process.Process,
	outputStart int,
	outputEnd int,
) (_ *vector.Vector, retErr error) {
	vecMP, mpErr := ctr.allocation.MP(proc)
	if mpErr != nil {
		return nil, mpErr
	}
	n := ctr.bat.RowCount()
	eager := aggexec.TraitsOf(ap.Aggs[idx].GetAggID()).WindowMode == aggexec.WindowAllPartitions
	if outputStart != ctr.fullPartitionNextRow {
		ctr.freeFullPartitionResults(proc)
		return nil, moerr.NewInternalErrorNoCtx("full-partition window output is not sequential")
	}
	defer func() {
		if retErr != nil {
			ctr.freeFullPartitionResults(proc)
		}
	}()

	var result *vector.Vector
	defer func() {
		if retErr != nil && result != nil {
			ctr.allocation.FreeVector(proc, result)
		}
	}()
	for row := outputStart; row < outputEnd; {
		group := ctr.fullPartition
		start := 0
		if len(ctr.ps) > 0 {
			if group >= len(ctr.ps) {
				return nil, moerr.NewInternalErrorNoCtx("full-partition window cache exhausted")
			}
			start = int(ctr.ps[group])
		}
		end := partitionEnd(ctr.ps, group, n)
		if start < 0 || end <= start || end > n || row < start || row >= end {
			return nil, moerr.NewInternalErrorNoCtx("invalid full-partition window interval")
		}
		if ctr.fullPartitionResults == nil {
			var err error
			ctr.fullPartitionResults, err = ctr.evaluateFullPartitions(idx, ap, proc, group, outputEnd, eager)
			if err != nil {
				return nil, err
			}
		}
		if result == nil {
			var err error
			result, err = ctr.allocation.NewVector(proc, *ctr.fullPartitionResults.GetType())
			if err != nil {
				return nil, err
			}
		}
		visibleEnd := min(end, outputEnd)
		if err := result.UnionMulti(
			ctr.fullPartitionResults, int64(ctr.fullPartitionResultIndex), visibleEnd-row, vecMP); err != nil {
			return nil, err
		}
		row = visibleEnd
		if row == end {
			ctr.fullPartitionResultIndex++
			if ctr.fullPartitionResultIndex == ctr.fullPartitionResults.Length() {
				ctr.allocation.FreeVector(proc, ctr.fullPartitionResults)
				ctr.fullPartitionResults = nil
				ctr.fullPartitionResultIndex = 0
			}
			ctr.fullPartition++
		}
	}
	ctr.fullPartitionNextRow = outputEnd
	if outputEnd == n {
		ctr.freeFullPartitionResults(proc)
	}
	return result, nil
}

func (ctr *container) evaluateFullPartitions(
	idx int, ap *Window, proc *process.Process, firstPartition, outputEnd int, eager bool,
) (*vector.Vector, error) {
	_, mpErr := ctr.allocation.MP(proc)
	if mpErr != nil {
		return nil, mpErr
	}
	groups := 1
	if len(ctr.ps) > 0 {
		if eager {
			firstPartition = 0
			groups = len(ctr.ps)
		} else {
			lastPartition := firstPartition + 1
			for lastPartition < len(ctr.ps) && ctr.ps[lastPartition] < int64(outputEnd) {
				lastPartition++
			}
			groups = lastPartition - firstPartition
		}
	}
	if err := ctr.makeAggregateExecutor(idx, ap, proc, groups); err != nil {
		return nil, err
	}
	defer ctr.freeAggFun()
	for group := 0; group < groups; group++ {
		partition := firstPartition + group
		start := 0
		if len(ctr.ps) > 0 {
			start = int(ctr.ps[partition])
		}
		end := partitionEnd(ctr.ps, partition, ctr.bat.RowCount())
		if start < 0 || end <= start || end > ctr.bat.RowCount() {
			return nil, moerr.NewInternalErrorNoCtx("invalid full-partition window interval")
		}
		for row := start; row < end; row++ {
			if err := checkCanceled(proc, row-start); err != nil {
				return nil, err
			}
			if err := ctr.batAggs[idx].Fill(group, row, ctr.aggVecs[idx].Vec); err != nil {
				return nil, err
			}
		}
	}
	vecs, err := aggexec.FlushWithContext(proc.Ctx, ctr.batAggs[idx])
	if err != nil {
		return nil, err
	}
	result, err := aggexec.MergeSplitResult(vecs)
	if err != nil {
		return nil, err
	}
	if result.Length() != groups {
		ctr.allocation.FreeVector(proc, result)
		return nil, moerr.NewInternalErrorNoCtx("full-partition aggregate result count mismatch")
	}
	return result, nil
}

// cumulativeRowsFrame reports whether every frame in the materialized batch
// starts at its partition boundary and ends at the current row. A finite
// PRECEDING bound is equivalent to UNBOUNDED PRECEDING when it covers the
// largest runtime partition.
func cumulativeRowsFrame(frame *plan.FrameClause, partitions []int64, rowCount int) bool {
	if frame == nil || frame.Type != plan.FrameClause_ROWS ||
		frame.Start == nil || frame.End == nil ||
		frame.Start.Type != plan.FrameBound_PRECEDING ||
		frame.End.Type != plan.FrameBound_CURRENT_ROW || frame.End.UnBounded {
		return false
	}
	if frame.Start.UnBounded {
		return true
	}
	if frame.Start.Val == nil || frame.Start.Val.GetLit() == nil {
		return false
	}
	bound, ok := frame.Start.Val.GetLit().Value.(*plan.Literal_U64Val)
	if !ok {
		return false
	}

	maxPartitionRows, ok := largestPartitionSize(partitions, rowCount)
	if !ok {
		return false
	}
	if maxPartitionRows <= 1 {
		return true
	}
	return bound.U64Val >= uint64(maxPartitionRows-1)
}

// boundedSlidingRowsFrame recognizes the finite ROWS shape whose left and
// right edges each advance monotonically by one row. Aggregates that expose an
// exact inverse can evaluate it with one add and one remove per output row.
func boundedSlidingRowsFrame(frame *plan.FrameClause) bool {
	if frame == nil || frame.Type != plan.FrameClause_ROWS ||
		frame.Start == nil || frame.End == nil ||
		frame.Start.Type != plan.FrameBound_PRECEDING || frame.Start.UnBounded ||
		frame.End.Type != plan.FrameBound_CURRENT_ROW || frame.End.UnBounded ||
		frame.Start.Val == nil || frame.Start.Val.GetLit() == nil {
		return false
	}
	_, ok := frame.Start.Val.GetLit().Value.(*plan.Literal_U64Val)
	return ok
}

// boundedSlidingRangeFrame recognizes a contiguous, finite RANGE frame whose
// boundaries move monotonically. NULL interval arithmetic can also produce
// empty frames. Floating-point keys stay on the ordinary evaluator because NaN
// ordering is not suitable for inverse aggregation. Non-NULL TIMESTAMP offsets
// stay there too: civil frames can be disjoint across a daylight-saving fold.
func boundedSlidingRangeFrame(frame *plan.FrameClause, orderVecs []colexec.ExprEvalVector) bool {
	if frame == nil || frame.Type != plan.FrameClause_RANGE ||
		frame.Start == nil || frame.End == nil ||
		len(orderVecs) != 1 || len(orderVecs[0].Vec) != 1 || orderVecs[0].Vec[0] == nil ||
		!finiteRangeStart(frame.Start) || !finiteRangeEnd(frame.End) {
		return false
	}

	switch orderVecs[0].Vec[0].GetType().Oid {
	case types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_decimal64, types.T_decimal128,
		types.T_date, types.T_datetime, types.T_time:
		return true
	case types.T_timestamp:
		// NULL arithmetic produces peer-only or empty frames without civil
		// time calculations, so these frames cannot cross a DST fold.
		return hasNullIntervalBound(frame)
	default:
		return false
	}
}

func finiteRangeStart(bound *plan.FrameBound) bool {
	switch bound.Type {
	case plan.FrameBound_CURRENT_ROW:
		return !bound.UnBounded
	case plan.FrameBound_PRECEDING:
		return !bound.UnBounded && bound.Val != nil
	default:
		return false
	}
}

func finiteRangeEnd(bound *plan.FrameBound) bool {
	switch bound.Type {
	case plan.FrameBound_CURRENT_ROW:
		return !bound.UnBounded
	case plan.FrameBound_FOLLOWING:
		return !bound.UnBounded && bound.Val != nil
	default:
		return false
	}
}

func largestPartitionSize(partitions []int64, rowCount int) (int, bool) {
	if rowCount < 0 {
		return 0, false
	}
	if len(partitions) == 0 {
		return rowCount, true
	}
	if partitions[0] != 0 {
		return 0, false
	}

	maxRows := 0
	for i, start := range partitions {
		end := int64(rowCount)
		if i+1 < len(partitions) {
			end = partitions[i+1]
		}
		if start < 0 || end <= start || end > int64(rowCount) {
			return 0, false
		}
		maxRows = max(maxRows, int(end-start))
	}
	return maxRows, true
}

func partitionEnd(partitions []int64, partition int, rowCount int) int {
	if len(partitions) == 0 || partition+1 >= len(partitions) {
		return rowCount
	}
	return int(partitions[partition+1])
}

// cumulativePartitionUsesRunning compares the prefix Fill calls saved by a
// running aggregate with the AggBatchSize physical state chunk initialized for
// that partition. Small partitions use output-local state; large partitions
// may need one running state. Evaluating this per partition avoids both
// allocation churn on high-cardinality inputs and quadratic work in mixed
// inputs that contain a few large partitions.
func cumulativePartitionUsesRunning(start, end int) bool {
	rows := end - start
	if rows <= 1 {
		return false
	}
	savedFills := uint64(rows) * uint64(rows-1) / 2
	return savedFills > uint64(aggexec.AggBatchSize)
}

// processCumulativeAggregateFuncRange reuses unflushed output-group states
// where possible. Large partitions crossing output chunks retain a separate
// running state; neither path repeatedly evaluates the entire prefix.
func (ctr *container) processCumulativeAggregateFuncRange(
	idx int,
	ap *Window,
	proc *process.Process,
	outputStart int,
	outputEnd int,
) (_ *vector.Vector, retErr error) {
	_, mpErr := ctr.allocation.MP(proc)
	if mpErr != nil {
		return nil, mpErr
	}
	if outputStart != ctr.runningNextRow {
		ctr.freeRunningAgg()
		return nil, moerr.NewInternalErrorNoCtx("cumulative window output is not sequential")
	}
	defer func() {
		if retErr != nil {
			ctr.freeRunningAgg()
		}
	}()

	n := ctr.bat.RowCount()
	currentPartitionStart := 0
	if len(ctr.ps) > 0 {
		currentPartitionStart = int(ctr.ps[ctr.runningPartition])
	}
	currentPartitionEnd := partitionEnd(ctr.ps, ctr.runningPartition, n)
	_, resultType := ctr.batAggs[idx].TypesInfo()
	// Fixed-width, non-DISTINCT states can be copied between different groups
	// of this source-preserving executor. Varlen states may grow an area shared
	// with the source group, while DISTINCT may retain/consume saved arguments.
	reuseOutputPrefix := !resultType.IsVarlen() && !ctr.batAggs[idx].IsDistinct()
	for j := outputStart; j < outputEnd; j++ {
		if err := checkCanceled(proc, j-outputStart); err != nil {
			return nil, err
		}
		if j == currentPartitionEnd {
			if ctr.runningAgg != nil {
				ctr.runningAgg.Free()
				ctr.runningAgg = nil
			}
			ctr.runningPartition++
			currentPartitionStart = j
			currentPartitionEnd = partitionEnd(ctr.ps, ctr.runningPartition, n)
		}

		group := j - outputStart
		partitionFitsOutput := currentPartitionStart >= outputStart && currentPartitionEnd <= outputEnd
		if cumulativePartitionUsesRunning(currentPartitionStart, currentPartitionEnd) &&
			!(reuseOutputPrefix && partitionFitsOutput) {
			if ctr.runningAgg == nil {
				ctr.runningAgg, retErr = ctr.newAggregateExecutor(idx, ap, proc, 1)
				if retErr != nil {
					return nil, retErr
				}
			}
			if err := ctr.runningAgg.Fill(0, j, ctr.aggVecs[idx].Vec); err != nil {
				return nil, err
			}
			if err := ctr.mergeOne(idx, ctr.runningAgg, group, 0); err != nil {
				return nil, err
			}
		} else {
			first := currentPartitionStart
			if j-currentPartitionStart > 1 && group > 0 && reuseOutputPrefix {
				// The previous output group still owns its unflushed prefix state.
				// One Merge replaces at least two repeated Fill calls, without a
				// separate running-state allocation. At a chunk/partition boundary
				// reconstruct the first prefix through the original evaluator.
				if err := ctr.mergeOne(idx, ctr.batAggs[idx], group, group-1); err != nil {
					return nil, err
				}
				first = j
			}
			for k := first; k <= j; k++ {
				if err := checkCanceled(proc, k-first); err != nil {
					return nil, err
				}
				if err := ctr.batAggs[idx].Fill(group, k, ctr.aggVecs[idx].Vec); err != nil {
					return nil, err
				}
			}
		}
		ctr.runningNextRow = j + 1
	}

	vecs, err := aggexec.FlushWithContext(proc.Ctx, ctr.batAggs[idx])
	if err != nil {
		return nil, err
	}
	vec, err := aggexec.MergeSplitResult(vecs)
	if err != nil {
		return nil, err
	}
	aggexec.ReportGroupConcatWarnings(ctr.batAggs[idx], proc.GetWarningSink())
	nulls.RemoveRange(vec.GetNulls(), uint64(vec.Length()), math.MaxUint64)
	if outputEnd == n {
		ctr.freeRunningAgg()
	}
	return vec, nil
}

// processSlidingAggregateFuncRange retains one aggregate for a bounded ROWS or
// RANGE frame. Each boundary change adds the new right edge and removes the
// expired left edge, reducing bounded SUM/AVG evaluation from O(N*W) to O(N).
// RANGE peers share boundaries, so their binary searches and state changes are
// performed once per peer group rather than once per output row.
func (ctr *container) processSlidingAggregateFuncRange(
	idx int,
	ap *Window,
	proc *process.Process,
	outputStart int,
	outputEnd int,
	frame *plan.FrameClause,
	prefix bool,
) (_ *vector.Vector, retErr error) {
	_, mpErr := ctr.allocation.MP(proc)
	if mpErr != nil {
		return nil, mpErr
	}
	if outputStart != ctr.runningNextRow {
		ctr.freeRunningAgg()
		return nil, moerr.NewInternalErrorNoCtx("sliding window output is not sequential")
	}
	defer func() {
		if retErr != nil {
			ctr.freeRunningAgg()
		}
	}()

	if ctr.runningAgg == nil {
		ctr.runningAgg, retErr = ctr.newAggregateExecutor(idx, ap, proc, 1)
		if retErr != nil {
			return nil, retErr
		}
		if !prefix && !aggexec.SupportsWindowSliding(ctr.runningAgg) {
			return nil, moerr.NewInternalErrorNoCtx("running aggregate does not support sliding windows")
		}
	}

	n := ctr.bat.RowCount()
	partitionStart := 0
	if len(ctr.ps) > 0 {
		partitionStart = int(ctr.ps[ctr.runningPartition])
	}
	currentPartitionEnd := partitionEnd(ctr.ps, ctr.runningPartition, n)
	edgeWork := 0
	for j := outputStart; j < outputEnd; j++ {
		if err := checkCanceled(proc, j-outputStart); err != nil {
			return nil, err
		}
		if j == currentPartitionEnd {
			ctr.runningAgg.Free()
			ctr.runningAgg, retErr = ctr.newAggregateExecutor(idx, ap, proc, 1)
			if retErr != nil {
				return nil, retErr
			}
			ctr.runningPartition++
			partitionStart = j
			currentPartitionEnd = partitionEnd(ctr.ps, ctr.runningPartition, n)
			ctr.runningLeft = partitionStart
			ctr.runningRight = partitionStart
			ctr.runningPeerEnd = partitionStart
		}

		if frame.Type != plan.FrameClause_RANGE || j >= ctr.runningPeerEnd {
			left, right, err := ctr.buildInterval(proc, j, partitionStart, currentPartitionEnd, frame)
			if err != nil {
				return nil, err
			}
			left = max(left, partitionStart)
			right = min(right, currentPartitionEnd)
			if left < ctr.runningLeft || right < ctr.runningRight || left > right {
				return nil, moerr.NewInternalErrorNoCtx("invalid sliding window interval")
			}

			// Empty frames and gaps contain no rows to add or remove. Only
			// remove rows that belonged to the old interval, and add rows that
			// belong to the new one; never apply an inverse to an unadded row.
			for row := ctr.runningLeft; row < min(left, ctr.runningRight); row++ {
				if err = checkCanceled(proc, edgeWork); err != nil {
					return nil, err
				}
				edgeWork++
				err = aggexec.RemoveWindowRow(ctr.runningAgg, row, ctr.aggVecs[idx].Vec)
				if errors.Is(err, aggexec.ErrWindowRecompute) {
					// The aggregate cannot take the row out: start the
					// frame over, adding its rows below.
					ctr.runningAgg.Free()
					if ctr.runningAgg, err = ctr.newAggregateExecutor(idx, ap, proc, 1); err != nil {
						return nil, err
					}
					ctr.runningRight = left
					break
				}
				if err != nil {
					return nil, err
				}
			}
			for row := max(ctr.runningRight, left); row < right; row++ {
				if err = checkCanceled(proc, edgeWork); err != nil {
					return nil, err
				}
				edgeWork++
				if prefix {
					err = ctr.runningAgg.Fill(0, row, ctr.aggVecs[idx].Vec)
				} else {
					err = aggexec.AddWindowRow(ctr.runningAgg, row, ctr.aggVecs[idx].Vec)
				}
				if err != nil {
					return nil, err
				}
			}
			ctr.runningLeft = left
			ctr.runningRight = right
			if frame.Type == plan.FrameClause_RANGE {
				_, ctr.runningPeerEnd = buildPeerInterval(ctr.os, j, partitionStart, currentPartitionEnd)
				if ctr.runningPeerEnd <= j {
					return nil, moerr.NewInternalErrorNoCtx("invalid sliding window peer interval")
				}
			}
		}
		var err error
		if prefix {
			err = aggexec.SnapshotWindowPrefix(ctr.batAggs[idx], ctr.runningAgg, j-outputStart, 0)
		} else {
			err = ctr.mergeOne(idx, ctr.runningAgg, j-outputStart, 0)
		}
		if err != nil {
			return nil, err
		}
		ctr.runningNextRow = j + 1
	}

	vecs, err := aggexec.FlushWithContext(proc.Ctx, ctr.batAggs[idx])
	if err != nil {
		return nil, err
	}
	vec, err := aggexec.MergeSplitResult(vecs)
	if err != nil {
		return nil, err
	}
	aggexec.ReportGroupConcatWarnings(ctr.batAggs[idx], proc.GetWarningSink())
	nulls.RemoveRange(vec.GetNulls(), uint64(vec.Length()), math.MaxUint64)
	if outputEnd == n {
		ctr.freeRunningAgg()
	}
	return vec, nil
}

func (ctr *container) processOrderFuncRange(
	idx int,
	ap *Window,
	proc *process.Process,
	outputStart int,
	outputEnd int,
) (*vector.Vector, error) {
	vecMP, mpErr := ctr.allocation.MP(proc)
	if mpErr != nil {
		return nil, mpErr
	}
	n := ctr.bat.RowCount()
	funcName := ap.WinSpecList[idx].Expr.(*plan.Expr_W).W.Name
	if funcName == "row_number" {
		if err := checkCanceled(proc, 0); err != nil {
			return nil, err
		}
		count := outputEnd - outputStart
		vec, err := ctr.allocation.NewVector(proc, types.T_uint64.ToType())
		if err != nil {
			return nil, err
		}
		if err = vec.PreExtend(count, vecMP); err != nil {
			ctr.allocation.FreeVector(proc, vec)
			return nil, err
		}
		vec.SetLength(count)
		values := vector.MustFixedColNoTypeCheck[uint64](vec)
		for j := outputStart; j < outputEnd; j++ {
			if err := checkCanceled(proc, j-outputStart); err != nil {
				ctr.allocation.FreeVector(proc, vec)
				return nil, err
			}
			partitionStart := 0
			if ctr.ps != nil {
				partitionStart, _ = buildPartitionInterval(ctr.ps, j, n)
			}
			values[j-outputStart] = uint64(j - partitionStart + 1)
		}
		return vec, nil
	}

	// The remaining ranking implementations build one eight-byte value per output row
	// before copying into its owned vector. Include that simultaneous scratch.
	scratch := uint64(outputEnd-outputStart) * 8
	if err := ctr.allocation.ReserveMetadata(proc, scratch); err != nil {
		return nil, err
	}
	defer ctr.allocation.ReleaseMetadata(scratch)

	if funcName == "percent_rank" || funcName == "cume_dist" {
		values := make([]float64, outputEnd-outputStart)
		peerIndex, peerStart, peerEnd := peerInterval(ctr.os, outputStart, n)
		for j := outputStart; j < outputEnd; j++ {
			if err := checkCanceled(proc, j-outputStart); err != nil {
				return nil, err
			}
			for j >= peerEnd {
				peerIndex++
				peerStart = peerEnd
				peerEnd = n
				if peerIndex+1 < len(ctr.os) {
					peerEnd = int(ctr.os[peerIndex+1])
				}
			}
			if funcName == "percent_rank" {
				if n > 1 {
					values[j-outputStart] = float64(peerStart) / float64(n-1)
				}
			} else {
				values[j-outputStart] = float64(peerEnd) / float64(n)
			}
		}
		vec, err := ctr.allocation.NewVector(proc, types.T_float64.ToType())
		if err != nil {
			return nil, err
		}
		if err := vector.AppendFixedList(vec, values, nil, vecMP); err != nil {
			ctr.allocation.FreeVector(proc, vec)
			return nil, err
		}
		return vec, nil
	}
	switch funcName {
	case "ntile":
		values := make([]int64, outputEnd-outputStart)
		bucketCount, err := ctr.ntileBucketCount(idx)
		if err != nil {
			return nil, err
		}
		for j := outputStart; j < outputEnd; j++ {
			if err := checkCanceled(proc, j-outputStart); err != nil {
				return nil, err
			}
			values[j-outputStart] = ntileBucket(int64(j), int64(n), bucketCount)
		}
		vec, err := ctr.allocation.NewVector(proc, types.T_int64.ToType())
		if err != nil {
			return nil, err
		}
		if err := vector.AppendFixedList(vec, values, nil, vecMP); err != nil {
			ctr.allocation.FreeVector(proc, vec)
			return nil, err
		}
		return vec, nil
	case "rank", "dense_rank":
		values := make([]uint64, outputEnd-outputStart)
		peerIndex, peerStart, peerEnd := peerInterval(ctr.os, outputStart, n)
		for j := outputStart; j < outputEnd; j++ {
			if err := checkCanceled(proc, j-outputStart); err != nil {
				return nil, err
			}
			for j >= peerEnd {
				peerIndex++
				peerStart = peerEnd
				peerEnd = n
				if peerIndex+1 < len(ctr.os) {
					peerEnd = int(ctr.os[peerIndex+1])
				}
			}
			partitionStart := 0
			if ctr.ps != nil {
				partitionStart, _ = buildPartitionInterval(ctr.ps, j, n)
			}
			if funcName == "rank" {
				values[j-outputStart] = uint64(peerStart - partitionStart + 1)
			} else {
				partitionPeerIndex, _, _ := peerInterval(ctr.os, partitionStart, n)
				values[j-outputStart] = uint64(peerIndex - partitionPeerIndex + 1)
			}
		}
		vec, err := ctr.allocation.NewVector(proc, types.T_uint64.ToType())
		if err != nil {
			return nil, err
		}
		if err := vector.AppendFixedList(vec, values, nil, vecMP); err != nil {
			ctr.allocation.FreeVector(proc, vec)
			return nil, err
		}
		return vec, nil
	default:
		return nil, moerr.NewInternalErrorNoCtxf("unsupported order window function: %s", funcName)
	}
}

func peerInterval(boundaries []int64, row int, rowCount int) (index, start, end int) {
	if len(boundaries) == 0 {
		return 0, 0, rowCount
	}
	lo, hi := 0, len(boundaries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if boundaries[mid] <= int64(row) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	index = max(0, lo-1)
	start = int(boundaries[index])
	end = rowCount
	if index+1 < len(boundaries) {
		end = int(boundaries[index+1])
	}
	return index, start, end
}

func (ctr *container) ntileBucketCount(idx int) (int64, error) {
	if idx >= len(ctr.aggVecs) || len(ctr.aggVecs[idx].Vec) == 0 {
		return 1, nil
	}
	vec := ctr.aggVecs[idx].Vec[0]
	if vec.Length() == 0 {
		return 1, nil
	}
	if vec.IsNull(0) {
		return 0, moerr.NewInvalidInputNoCtx("ntile bucket count cannot be NULL")
	}
	bucketCount, ok := getInt64FromVec(vec, 0)
	if !ok {
		return 0, moerr.NewInternalErrorNoCtx("ntile bucket count must be integer type")
	}
	if bucketCount <= 0 {
		return 0, moerr.NewInvalidInputNoCtx("ntile bucket count must be positive")
	}
	return bucketCount, nil
}

func ntileBucket(row, rowCount, bucketCount int64) int64 {
	regularSize := rowCount / bucketCount
	largerBuckets := rowCount % bucketCount
	largerSize := regularSize + 1
	largerRows := largerBuckets * largerSize
	if row < largerRows {
		return row/largerSize + 1
	}
	// When there are more buckets than rows, every emitted row belongs to
	// one of the larger buckets and the division below is unreachable.
	return largerBuckets + (row-largerRows)/regularSize + 1
}

// processValueFunc handles WIN_VALUE functions (lag/lead/first_value/last_value/nth_value)
// by directly computing results via index lookup, avoiding O(n²) frame materialization.
func (ctr *container) processValueFunc(idx int, ap *Window, proc *process.Process) (result *vector.Vector, err error) {
	return ctr.processValueFuncRange(idx, ap, proc, 0, ctr.bat.RowCount())
}

// validateLagLeadOffsets checks the complete evaluated offset vector before
// the first output chunk is emitted. Literal offsets are rejected by the
// binder; this pass covers prepared parameters and row-dependent expressions.
func (ctr *container) validateLagLeadOffsets(idx int, ap *Window, proc *process.Process) error {
	w := ap.WinSpecList[idx].Expr.(*plan.Expr_W).W
	if (w.Name != "lag" && w.Name != "lead") ||
		idx >= len(ctr.aggVecs) || len(ctr.aggVecs[idx].Vec) < 2 {
		return nil
	}

	offsetVec := ctr.aggVecs[idx].Vec[1]
	rows := offsetVec.Length()
	if offsetVec.IsConst() && rows > 1 {
		rows = 1
	}
	for row := 0; row < rows; row++ {
		if err := checkCanceled(proc, row); err != nil {
			return err
		}
		if _, err := getLagLeadOffsetFromVec(proc.Ctx, w.Name, offsetVec, row); err != nil {
			return err
		}
	}
	return nil
}

func (ctr *container) processValueFuncRange(
	idx int,
	ap *Window,
	proc *process.Process,
	outputStart int,
	outputEnd int,
) (result *vector.Vector, err error) {
	vecMP, mpErr := ctr.allocation.MP(proc)
	if mpErr != nil {
		return nil, mpErr
	}
	n := ctr.bat.RowCount()
	w := ap.WinSpecList[idx].Expr.(*plan.Expr_W).W
	funcName := w.Name

	// aggVecs already evaluated by caller (eval case in Call)
	srcVec := ctr.aggVecs[idx].Vec[0] // the expression column
	retType := types.MustTypeFromPlan(w.WindowFunc.Typ)
	localResult, err := ctr.allocation.NewVector(proc, retType)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil && localResult != nil {
			ctr.allocation.FreeVector(proc, localResult)
			result = nil
		}
	}()

	switch funcName {
	case "lag":
		var offsetVec *vector.Vector
		constOffset := int64(1)
		if len(ctr.aggVecs[idx].Vec) >= 2 {
			offsetVec = ctr.aggVecs[idx].Vec[1]
			if offsetVec.IsConst() {
				constOffset, err = getLagLeadOffsetFromVec(proc.Ctx, funcName, offsetVec, 0)
				if err != nil {
					return nil, err
				}
			}
		}
		var defaultVec *vector.Vector
		if len(ctr.aggVecs[idx].Vec) >= 3 {
			defaultVec = ctr.aggVecs[idx].Vec[2]
		}
		for j := outputStart; j < outputEnd; j++ {
			if err = checkCanceled(proc, j-outputStart); err != nil {
				return nil, err
			}
			offset := constOffset
			if offsetVec != nil && !offsetVec.IsConst() {
				offset, err = getLagLeadOffsetFromVec(proc.Ctx, funcName, offsetVec, j)
				if err != nil {
					return nil, err
				}
			}
			start, _ := 0, n
			if ctr.ps != nil {
				start, _ = buildPartitionInterval(ctr.ps, j, n)
			}
			if offset > int64(j-start) {
				if err := appendDefaultOrNull(localResult, defaultVec, j, vecMP); err != nil {
					return nil, err
				}
			} else {
				srcRow := j - int(offset)
				if err := localResult.UnionOne(srcVec, int64(srcRow), vecMP); err != nil {
					return nil, err
				}
			}
		}

	case "lead":
		var offsetVec *vector.Vector
		constOffset := int64(1)
		if len(ctr.aggVecs[idx].Vec) >= 2 {
			offsetVec = ctr.aggVecs[idx].Vec[1]
			if offsetVec.IsConst() {
				constOffset, err = getLagLeadOffsetFromVec(proc.Ctx, funcName, offsetVec, 0)
				if err != nil {
					return nil, err
				}
			}
		}
		var defaultVec *vector.Vector
		if len(ctr.aggVecs[idx].Vec) >= 3 {
			defaultVec = ctr.aggVecs[idx].Vec[2]
		}
		for j := outputStart; j < outputEnd; j++ {
			if err = checkCanceled(proc, j-outputStart); err != nil {
				return nil, err
			}
			offset := constOffset
			if offsetVec != nil && !offsetVec.IsConst() {
				offset, err = getLagLeadOffsetFromVec(proc.Ctx, funcName, offsetVec, j)
				if err != nil {
					return nil, err
				}
			}
			_, end := 0, n
			if ctr.ps != nil {
				_, end = buildPartitionInterval(ctr.ps, j, n)
			}
			if offset >= int64(end-j) {
				if err := appendDefaultOrNull(localResult, defaultVec, j, vecMP); err != nil {
					return nil, err
				}
			} else {
				srcRow := j + int(offset)
				if err := localResult.UnionOne(srcVec, int64(srcRow), vecMP); err != nil {
					return nil, err
				}
			}
		}

	case "first_value":
		for j := outputStart; j < outputEnd; j++ {
			if err = checkCanceled(proc, j-outputStart); err != nil {
				return nil, err
			}
			start, end := 0, n
			if ctr.ps != nil {
				start, end = buildPartitionInterval(ctr.ps, j, n)
			}
			left, right, selection, err := ctr.buildIntervalRows(proc, j, start, end, ctr.frameAt(idx, w.Frame))
			if err != nil {
				return nil, err
			}
			if left < start {
				left = start
			}
			if right > end {
				right = end
			}
			if selection != nil {
				if len(selection.spans) == 0 {
					if err := vector.AppendAny(localResult, nil, true, vecMP); err != nil {
						return nil, err
					}
				} else if err := localResult.UnionOne(srcVec, int64(selection.spans[0].start), vecMP); err != nil {
					return nil, err
				}
				continue
			}
			if left >= right {
				if err := vector.AppendAny(localResult, nil, true, vecMP); err != nil {
					return nil, err
				}
			} else {
				if err := localResult.UnionOne(srcVec, int64(left), vecMP); err != nil {
					return nil, err
				}
			}
		}

	case "last_value":
		for j := outputStart; j < outputEnd; j++ {
			if err = checkCanceled(proc, j-outputStart); err != nil {
				return nil, err
			}
			start, end := 0, n
			if ctr.ps != nil {
				start, end = buildPartitionInterval(ctr.ps, j, n)
			}
			left, right, selection, err := ctr.buildIntervalRows(proc, j, start, end, ctr.frameAt(idx, w.Frame))
			if err != nil {
				return nil, err
			}
			if left < start {
				left = start
			}
			if right > end {
				right = end
			}
			if selection != nil {
				if len(selection.spans) == 0 {
					if err := vector.AppendAny(localResult, nil, true, vecMP); err != nil {
						return nil, err
					}
				} else if err := localResult.UnionOne(srcVec, int64(selection.spans[len(selection.spans)-1].end-1), vecMP); err != nil {
					return nil, err
				}
				continue
			}
			if left >= right {
				if err := vector.AppendAny(localResult, nil, true, vecMP); err != nil {
					return nil, err
				}
			} else {
				if err := localResult.UnionOne(srcVec, int64(right-1), vecMP); err != nil {
					return nil, err
				}
			}
		}

	case "nth_value":
		// nth_value(expr, n): n is the second argument, must be >= 1
		var nthVec *vector.Vector
		nativeMarker := false
		if fn := w.WindowFunc.GetF(); fn != nil && len(fn.Args) > 1 {
			nativeMarker = isNativeNthValueMarker(proc.GetPrepareParamsStringSource(), fn.Args[1])
		}
		constNth, constOK := int64(1), true
		if len(ctr.aggVecs[idx].Vec) >= 2 {
			nthVec = ctr.aggVecs[idx].Vec[1]
			if nthVec.IsConst() {
				constNth, constOK, err = getNthValueOffsetFromVec(proc.Ctx, nthVec, 0, nativeMarker)
				if err != nil {
					return nil, err
				}
			}
		}
		for j := outputStart; j < outputEnd; j++ {
			if err = checkCanceled(proc, j-outputStart); err != nil {
				return nil, err
			}
			nthVal, ok := constNth, constOK
			if nthVec != nil && !nthVec.IsConst() {
				nthVal, ok, err = getNthValueOffsetFromVec(proc.Ctx, nthVec, j, nativeMarker)
				if err != nil {
					return nil, err
				}
			}
			if !ok {
				if err := vector.AppendAny(localResult, nil, true, vecMP); err != nil {
					return nil, err
				}
				continue
			}
			start, end := 0, n
			if ctr.ps != nil {
				start, end = buildPartitionInterval(ctr.ps, j, n)
			}
			left, right, selection, err := ctr.buildIntervalRows(proc, j, start, end, ctr.frameAt(idx, w.Frame))
			if err != nil {
				return nil, err
			}
			if left < start {
				left = start
			}
			if right > end {
				right = end
			}
			if selection != nil {
				frameRow, ok := selection.nth(int(nthVal))
				if !ok {
					if err := vector.AppendAny(localResult, nil, true, vecMP); err != nil {
						return nil, err
					}
				} else if err := localResult.UnionOne(srcVec, int64(frameRow), vecMP); err != nil {
					return nil, err
				}
				continue
			}
			if left >= right || nthVal > int64(right-left) {
				if err := vector.AppendAny(localResult, nil, true, vecMP); err != nil {
					return nil, err
				}
			} else {
				targetRow := left + int(nthVal) - 1
				if err := localResult.UnionOne(srcVec, int64(targetRow), vecMP); err != nil {
					return nil, err
				}
			}
		}

	case "mrank":
		// 1-based ascending competition rank of the current non-NULL value
		// among the last N physical rows of the row's partition (#29947).
		if len(ctr.aggVecs[idx].Vec) < 2 {
			return nil, moerr.NewInternalErrorNoCtxf("mrank requires a row count argument")
		}
		nVec := ctr.aggVecs[idx].Vec[1]
		for j := outputStart; j < outputEnd; j++ {
			if err = checkCanceled(proc, j-outputStart); err != nil {
				return nil, err
			}
			nRow := localRankRow(nVec, j)
			if nVec.Length() == 0 || nVec.IsNull(uint64(nRow)) {
				return nil, moerr.NewInvalidInput(proc.Ctx, "mrank row count must be a non-NULL integer")
			}
			// A constant width slot evaluates to a one-physical-row vector:
			// read through the row mapping, never the logical row index. The
			// width validates in its source integer domain: an unsigned
			// magnitude above MaxInt64 is a valid positive width that simply
			// covers the partition prefix (clamped below), not an error.
			width, widthOk := localRankWidthFromVec(nVec, nRow)
			if !widthOk {
				return nil, moerr.NewInvalidInput(proc.Ctx, "mrank row count must be positive")
			}
			if width > math.MaxInt64 {
				width = math.MaxInt64
			}
			start, end := 0, n
			if ctr.ps != nil {
				start, end = buildPartitionInterval(ctr.ps, j, n)
			}
			var indexed *localRankIndex
			if nVec.IsConst() {
				indexed, err = ctr.rankIndex(proc, srcVec, start, end, j, width, outputEnd)
				if err != nil {
					return nil, err
				}
			}
			var count uint64
			if indexed != nil {
				count = indexed.advance(j)
			}
			isNull := localRankValueIsNull(srcVec, j)
			if !isNull && indexed == nil {
				frameStart := j - int(width-1)
				if frameStart < start {
					frameStart = start
				}
				count, err = countLessInRankRange(proc, srcVec, frameStart, j+1, j)
				if err != nil {
					return nil, err
				}
			}
			if err := ctr.appendLocalRankResult(proc, localResult, count+1, isNull); err != nil {
				return nil, err
			}
		}

	case "cumrank":
		// Cumulative competition rank from the partition start through the
		// current row (#29947).
		for j := outputStart; j < outputEnd; j++ {
			if err = checkCanceled(proc, j-outputStart); err != nil {
				return nil, err
			}
			start, end := 0, n
			if ctr.ps != nil {
				start, end = buildPartitionInterval(ctr.ps, j, n)
			}
			indexed, err := ctr.rankIndex(proc, srcVec, start, end, j, 0, outputEnd)
			if err != nil {
				return nil, err
			}
			var count uint64
			if indexed != nil {
				count = indexed.advance(j)
			}
			isNull := localRankValueIsNull(srcVec, j)
			if !isNull && indexed == nil {
				count, err = countLessInRankRange(proc, srcVec, start, j+1, j)
			}
			if err != nil {
				return nil, err
			}
			if err := ctr.appendLocalRankResult(proc, localResult, count+1, isNull); err != nil {
				return nil, err
			}
		}

	case "tmrank":
		// Time-bounded trailing competition rank over RANGE-interval
		// membership within the row's partition (#29947). The width is the
		// published (count, unit) pair the D18 adapter materializes per
		// execution; a null-marked normalized count is the D15 NULL-arithmetic
		// window whose membership the shared resolver computes key-
		// dependently (D17). Membership resolves at partition-stable bounds
		// through the ordinary RANGE machinery (one civil-order index per
		// partition), and the trailing intersection below confines every
		// resolved span to rows at or before the current row, unlike a
		// complete RANGE CURRENT ROW.
		if len(ctr.aggVecs[idx].Vec) < 3 {
			return nil, moerr.NewInternalErrorNoCtxf("tmrank requires a value and an INTERVAL width")
		}
		fn := w.WindowFunc.GetF()
		if len(fn.Args) != 3 {
			return nil, moerr.NewInternalErrorNoCtxf("tmrank requires a value and an INTERVAL width")
		}
		materialized, materializeErr := MaterializeLocalRankWindowInterval(proc, fn.Args[1], fn.Args[2])
		if materializeErr != nil {
			return nil, materializeErr
		}
		rowFrame := tmRankFrame(materialized)
		for j := outputStart; j < outputEnd; j++ {
			if err = checkCanceled(proc, j-outputStart); err != nil {
				return nil, err
			}
			start, end := 0, n
			if ctr.ps != nil {
				start, end = buildPartitionInterval(ctr.ps, j, n)
			}
			// Membership resolves at PARTITION-STABLE bounds, the same call
			// shape every ordinary RANGE aggregate uses: the civil-order
			// index's cache key includes the row-range end, so a per-row end
			// would rebuild the whole-prefix index once per row. The trailing
			// cutoff below intersects every resolved span with k <= j after
			// the resolution, so no row after the current row ever ranks.
			frameEnd := j + 1
			left, right, selection, err := ctr.buildIntervalRows(proc, j, start, end, rowFrame)
			if err != nil {
				return nil, err
			}
			if localRankValueIsNull(srcVec, j) {
				if err := vector.AppendAny(localResult, nil, true, vecMP); err != nil {
					return nil, err
				}
				continue
			}
			var count uint64
			if selection != nil {
				for _, span := range selection.spans {
					// The fold machinery resolves in civil order and can emit
					// spans containing later peers of an equal instant; clip
					// every span to the trailing cutoff before counting.
					if span.start >= frameEnd || span.end <= start {
						continue
					}
					spanEnd := span.end
					if spanEnd > frameEnd {
						spanEnd = frameEnd
					}
					c, cErr := countLessInRankRange(proc, srcVec, span.start, spanEnd, j)
					if cErr != nil {
						return nil, cErr
					}
					count += c
				}
			} else {
				if left < start {
					left = start
				}
				if right > frameEnd {
					right = frameEnd
				}
				if left >= right {
					// Empty frame: the shared resolver's non-NULL-key
					// NULL-arithmetic branch (an empty window mirrors the
					// aggregate-over-empty-frame semantics with a NULL rank).
					if err := vector.AppendAny(localResult, nil, true, vecMP); err != nil {
						return nil, err
					}
					continue
				}
				c, cErr := countLessInRankRange(proc, srcVec, left, right, j)
				if cErr != nil {
					return nil, cErr
				}
				count = c
			}
			if err := vector.AppendAny(localResult, count+1, false, vecMP); err != nil {
				return nil, err
			}
		}

	default:
		err = moerr.NewInternalErrorNoCtxf("unsupported value window function: %s", funcName)
		return nil, err
	}

	return localResult, nil
}

// An unrelated COM_STMT marker must not authorize integer text from a
// user variable or an explicit cast.
func isNativeNthValueMarker(source types.StringSource, expr *plan.Expr) bool {
	if source != types.StringSourceCOMStmt {
		return false
	}
	for expr != nil {
		if expr.GetP() != nil {
			return true
		}
		fn := expr.GetF()
		if fn == nil || fn.GetFunc().GetObjName() != "cast" || fn.GetSyntaxExplicitCast() || len(fn.Args) == 0 {
			return false
		}
		expr = fn.Args[0]
	}
	return false
}

func getNthValueOffsetFromVec(
	ctx context.Context,
	vec *vector.Vector,
	row int,
	nativeMarker bool,
) (int64, bool, error) {
	if vec.Length() == 0 || vec.IsNull(uint64(row)) {
		// Dynamic NULL is a NULL result for this execution, not a type error.
		return 0, false, nil
	}
	value, ok := getInt64FromVec(vec, row)
	if !ok && nativeMarker && vec.GetType().Oid.IsMySQLString() {
		// Only the native marker occurrence owns the integer-text exception. SQL
		// EXECUTE strings, user variables, and ordinary expressions stay rejected.
		parsed, err := strconv.ParseInt(strings.TrimSpace(vec.GetStringAt(row)), 10, 64)
		if err == nil {
			value, ok = parsed, true
		}
	}
	if !ok || value < 1 {
		// Strings, fractions, zero, negative values, and out-of-range integers
		// are not valid NTH_VALUE offsets.
		return 0, false, moerr.NewWrongArguments(ctx, "nth_value")
	}
	return value, true, nil
}

// getInt64FromVec extracts an int64 value from a vector at the given row.
// Returns (value, false) if the value is NULL, out of range, or the type is unsupported.
func getInt64FromVec(vec *vector.Vector, row int) (int64, bool) {
	if vec.Length() == 0 || vec.IsNull(uint64(row)) {
		return 0, false
	}
	switch vec.GetType().Oid {
	case types.T_int8:
		return int64(vector.MustFixedColNoTypeCheck[int8](vec)[row]), true
	case types.T_int16:
		return int64(vector.MustFixedColNoTypeCheck[int16](vec)[row]), true
	case types.T_int32:
		return int64(vector.MustFixedColNoTypeCheck[int32](vec)[row]), true
	case types.T_int64:
		return vector.MustFixedColNoTypeCheck[int64](vec)[row], true
	case types.T_uint8:
		return int64(vector.MustFixedColNoTypeCheck[uint8](vec)[row]), true
	case types.T_uint16:
		return int64(vector.MustFixedColNoTypeCheck[uint16](vec)[row]), true
	case types.T_uint32:
		return int64(vector.MustFixedColNoTypeCheck[uint32](vec)[row]), true
	case types.T_uint64:
		v := vector.MustFixedColNoTypeCheck[uint64](vec)[row]
		if v > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	default:
		return 0, false
	}
}

func getLagLeadOffsetFromVec(ctx context.Context, name string, vec *vector.Vector, row int) (int64, error) {
	if vec.IsConst() {
		row = 0
	}
	offset, ok := getInt64FromVec(vec, row)
	if !ok || offset < 0 {
		return 0, moerr.NewWrongArguments(ctx, name)
	}
	return offset, nil
}

// appendDefaultOrNull appends the default value (if provided) or NULL to the result vector.
func appendDefaultOrNull(result *vector.Vector, defaultVec *vector.Vector, rowIdx int, mp *mpool.MPool) error {
	if defaultVec == nil {
		return vector.AppendAny(result, nil, true, mp)
	}
	// Default value vector: use row 0 for const, or rowIdx for non-const
	srcRow := int64(0)
	if !defaultVec.IsConst() {
		srcRow = int64(rowIdx)
	}
	return result.UnionOne(defaultVec, srcRow, mp)
}

func (ctr *container) buildInterval(proc *process.Process, rowIdx, start, end int, frame *plan.FrameClause) (int, int, error) {
	left, right, _, err := ctr.buildIntervalBounds(proc, rowIdx, start, end, frame)
	return left, right, err
}

func (ctr *container) buildIntervalBounds(proc *process.Process, rowIdx, start, end int, frame *plan.FrameClause) (left, right int, arithmeticNull bool, err error) {
	// FrameClause_ROWS
	if frame.Type == plan.FrameClause_ROWS {
		start, end = ctr.buildRowsInterval(rowIdx, start, end, frame)
		return start, end, false, nil
	}

	if len(ctr.orderVecs) == 0 {
		return start, end, false, nil
	}

	// FrameClause_Range
	return ctr.buildRangeIntervalWithLocation(windowSessionLocation(proc), rowIdx, start, end, frame)
}

// buildIntervalRows retains the fast contiguous interval representation for
// ordinary RANGE frames. A TIMESTAMP frame whose session-civil bounds cross a
// fall-back fold instead returns its qualifying spans in window order: local
// civil membership can then be split into multiple instant-sorted spans.
func (ctr *container) buildIntervalRows(
	proc *process.Process,
	rowIdx, start, end int,
	frame *plan.FrameClause,
) (left, right int, selection *timestampRangeSelection, err error) {
	left, right, arithmeticNull, err := ctr.buildIntervalBounds(proc, rowIdx, start, end, frame)
	if err != nil || arithmeticNull || frame.Type != plan.FrameClause_RANGE || len(ctr.orderVecs) != 1 {
		return left, right, nil, err
	}

	vec := ctr.orderVecs[len(ctr.orderVecs)-1].Vec[0]
	loc := windowSessionLocation(proc)
	selection, err = ctr.timestampRangeSelection(proc, loc, rowIdx, start, end, vec, frame)
	return left, right, selection, err
}

func (ctr *container) timestampRangeSelection(
	proc *process.Process,
	loc *time.Location,
	rowIdx, start, end int,
	vec *vector.Vector,
	frame *plan.FrameClause,
) (*timestampRangeSelection, error) {
	// A const vector stores one physical value for all logical rows. It cannot
	// cross a timezone transition, so the ordinary RANGE path already has the
	// complete peer interval and fold indexing must not address it by logical
	// row position.
	if vec.GetType().Oid != types.T_timestamp || vec.IsConst() || vec.GetNulls().Contains(uint64(rowIdx)) || hasNullIntervalBound(frame) {
		return nil, nil
	}
	index, err := ctr.timestampCivilOrderIndex(proc, loc, start, end, vec, ctr.rangeDescending())
	if err != nil || !index.hasFold {
		return nil, err
	}

	desc := ctr.rangeDescending()
	startBoundary, hasStart, err := timestampRangeCivilBoundary(loc, vec, rowIdx, frame.Start, desc)
	if err != nil {
		return nil, err
	}
	endBoundary, hasEnd, err := timestampRangeCivilBoundary(loc, vec, rowIdx, frame.End, desc)
	if err != nil {
		return nil, err
	}

	// RANGE bounds are expressed in ORDER BY direction. Convert finite bounds
	// into the natural civil-time order used for membership; an unbounded side
	// remains open. This matters at a fall-back fold, where (for example)
	// UNBOUNDED PRECEDING ... CURRENT ROW is not necessarily an instant prefix.
	var low, high types.Datetime
	hasLow, hasHigh := false, false
	if hasStart && hasEnd {
		low, high = startBoundary, endBoundary
		if low > high {
			low, high = high, low
		}
		hasLow, hasHigh = true, true
	} else if hasStart {
		if desc {
			high, hasHigh = startBoundary, true
		} else {
			low, hasLow = startBoundary, true
		}
	} else if hasEnd {
		if desc {
			low, hasLow = endBoundary, true
		} else {
			high, hasHigh = endBoundary, true
		}
	}

	if !hasLow && !hasHigh {
		return nil, nil
	}

	selection := &timestampRangeSelection{}
	if ctr.allocation.Account != nil {
		oldCapacity := cap(ctr.civilSelection.spans)
		spans, err := colexec.GrowAnalyticSlice(ctr.civilSelection.spans, len(index.spans)+2, proc, &ctr.allocation)
		if err != nil {
			return nil, err
		}
		ctr.civilMetadata += uint64(cap(spans)-oldCapacity) * uint64(unsafe.Sizeof(timestampCivilOrderSpan{}))
		ctr.civilSelection.spans = spans[:0]
		selection = &ctr.civilSelection
	}
	// The civil spans deliberately omit NULL order keys. A NULL peer can still
	// belong to a frame with an unbounded side: it is included only when that
	// side reaches the NULL end of the already sorted window order.
	nullsLast := ctr.rangeNullsLast()
	if frame.Start.UnBounded && !nullsLast && index.nullPrefixEnd > start {
		selection.spans = append(selection.spans, timestampCivilOrderSpan{start: start, end: index.nullPrefixEnd})
	}
	for _, span := range index.spans {
		left, right := timestampCivilSpanBounds(vec, loc, span, desc, low, hasLow, high, hasHigh)
		if left < right {
			selection.spans = append(selection.spans, timestampCivilOrderSpan{start: left, end: right})
		}
	}
	if frame.End.UnBounded && nullsLast && index.nullSuffixStart < end {
		selection.spans = append(selection.spans, timestampCivilOrderSpan{start: index.nullSuffixStart, end: end})
	}
	return selection, nil
}

func (ctr *container) rangeDescending() bool {
	return len(ctr.desc) > 0 && ctr.desc[len(ctr.desc)-1]
}

func (ctr *container) rangeNullsLast() bool {
	return len(ctr.nullsLast) > 0 && ctr.nullsLast[len(ctr.nullsLast)-1]
}

func (ctr *container) timestampCivilOrderIndex(
	proc *process.Process,
	loc *time.Location,
	start, end int,
	vec *vector.Vector,
	desc bool,
) (*timestampCivilOrderIndex, error) {
	key := timestampCivilOrderKey{vec: vec, loc: loc, start: start, end: end, desc: desc}
	if index, ok := ctr.timestampCivilOrder[key]; ok {
		return index, nil
	}
	// Bound each map entry, including its share of map growth, and the index
	// object before publishing either. Span backing is admitted as it grows.
	if ctr.allocation.Account != nil {
		size := 2*uint64(unsafe.Sizeof(key)+unsafe.Sizeof(uintptr(0))) + uint64(unsafe.Sizeof(timestampCivilOrderIndex{})) + 128
		if err := ctr.allocation.ReserveMetadata(proc, size); err != nil {
			return nil, err
		}
		ctr.civilMetadata += size
	}
	if ctr.timestampCivilOrder == nil {
		ctr.timestampCivilOrder = make(map[timestampCivilOrderKey]*timestampCivilOrderIndex)
	}

	index := &timestampCivilOrderIndex{nullPrefixEnd: start, nullSuffixStart: end}
	col := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)
	// A sparse vector can cross a fall-back transition without its sampled
	// civil values reversing (01:00 EDT followed by 01:30 EST, for example).
	// Find transitions from the instant range itself rather than inferring them
	// solely from adjacent samples.
	var firstTimestamp, lastTimestamp types.Timestamp
	haveFirst, haveLast := false, false
	for i := start; i < end; i++ {
		if err := checkCanceled(proc, i-start); err != nil {
			return nil, err
		}
		if vec.GetNulls().Contains(uint64(i)) {
			continue
		}
		index.nullPrefixEnd = i
		if col[i] == types.ZeroTimestamp {
			continue
		}
		firstTimestamp, haveFirst = col[i], true
		break
	}
	for i := end - 1; i >= start; i-- {
		if err := checkCanceled(proc, end-1-i); err != nil {
			return nil, err
		}
		if vec.GetNulls().Contains(uint64(i)) {
			continue
		}
		index.nullSuffixStart = i + 1
		if col[i] == types.ZeroTimestamp {
			continue
		}
		lastTimestamp, haveLast = col[i], true
		break
	}
	foldTransitions, err := timestampCivilFoldTransitions(proc, loc, firstTimestamp, lastTimestamp, haveFirst && haveLast, &ctr.allocation)
	if err != nil {
		return nil, err
	}
	defer ctr.allocation.ReleaseMetadata(uint64(cap(foldTransitions)) * uint64(unsafe.Sizeof(types.Timestamp(0))))
	index.hasFold = len(foldTransitions) != 0

	var previous types.Datetime
	var previousTimestamp types.Timestamp
	var previousOffset types.Datetime
	havePrevious := false
	spanStart := -1
	transition := 0
	if desc {
		transition = len(foldTransitions) - 1
	}
	for i := start; i < end; i++ {
		if err := checkCanceled(proc, i-start); err != nil {
			return nil, err
		}
		if vec.GetNulls().Contains(uint64(i)) {
			if spanStart >= 0 {
				if err = ctr.appendCivilSpan(proc, index, spanStart, i); err != nil {
					return nil, err
				}
				spanStart = -1
			}
			havePrevious = false
			continue
		}
		civil := col[i].ToDatetime(loc)
		if spanStart < 0 {
			spanStart = i
		}
		// Keep a sampled offset proof alongside the ZoneBounds-derived
		// transition list. ZoneBounds handles sparse and recurring transitions,
		// while an actual offset decrease between adjacent materialized rows is
		// an independent, no-extra-scan confirmation that this input crosses a
		// fold. In particular, it must not be lost when the civil samples happen
		// to increase or compare equal on opposite sides of the repeated hour.
		offset := civil - types.Datetime(col[i])
		crossedFold := false
		if havePrevious {
			if !desc {
				for transition < len(foldTransitions) && previousTimestamp < foldTransitions[transition] && col[i] >= foldTransitions[transition] {
					crossedFold = true
					transition++
				}
			} else {
				for transition >= 0 && previousTimestamp >= foldTransitions[transition] && col[i] < foldTransitions[transition] {
					crossedFold = true
					transition--
				}
			}
			if (!desc && offset < previousOffset) || (desc && offset > previousOffset) {
				crossedFold = true
				index.hasFold = true
			}
		}
		civilReversed := havePrevious && ((!desc && civil < previous) || (desc && civil > previous))
		if civilReversed {
			index.hasFold = true
		}
		if havePrevious && (crossedFold || civilReversed) {
			if err = ctr.appendCivilSpan(proc, index, spanStart, i); err != nil {
				return nil, err
			}
			spanStart = i
		}
		previous, previousTimestamp, previousOffset, havePrevious = civil, col[i], offset, true
	}
	if spanStart >= 0 {
		if err = ctr.appendCivilSpan(proc, index, spanStart, end); err != nil {
			return nil, err
		}
	}
	ctr.timestampCivilOrder[key] = index
	return index, nil
}

func (ctr *container) appendCivilSpan(proc *process.Process, index *timestampCivilOrderIndex, start, end int) error {
	if ctr.allocation.Account == nil {
		index.spans = append(index.spans, timestampCivilOrderSpan{start: start, end: end})
		return nil
	}
	oldCapacity, position := cap(index.spans), len(index.spans)
	spans, err := colexec.GrowAnalyticSlice(index.spans, position+1, proc, &ctr.allocation)
	if err != nil {
		return err
	}
	ctr.civilMetadata += uint64(cap(spans)-oldCapacity) * uint64(unsafe.Sizeof(timestampCivilOrderSpan{}))
	index.spans = spans
	index.spans[position] = timestampCivilOrderSpan{start: start, end: end}
	return nil
}

// timestampCivilFoldTransitions returns every UTC-offset decrease in the
// instant range. ZoneBounds follows a location's recurring rules, so this
// remains correct for sparse inputs and for ranges beyond its explicit zone
// transition table.
func timestampCivilFoldTransitions(
	proc *process.Process,
	loc *time.Location,
	minTimestamp, maxTimestamp types.Timestamp,
	haveTimestamp bool,
	allocation *colexec.AnalyticAllocation,
) (transitions []types.Timestamp, err error) {
	defer func() {
		if err != nil {
			allocation.ReleaseMetadata(uint64(cap(transitions)) * uint64(unsafe.Sizeof(types.Timestamp(0))))
			transitions = nil
		}
	}()
	if !haveTimestamp || loc == nil || minTimestamp == types.ZeroTimestamp || maxTimestamp == types.ZeroTimestamp {
		return nil, nil
	}
	if minTimestamp > maxTimestamp {
		minTimestamp, maxTimestamp = maxTimestamp, minTimestamp
	}
	probe := time.UnixMicro(int64(minTimestamp) - int64(types.UnixToTimestamp(0))).In(loc)
	maxInstant := time.UnixMicro(int64(maxTimestamp) - int64(types.UnixToTimestamp(0)))
	for i := 0; ; i++ {
		if err := checkCanceled(proc, i); err != nil {
			return transitions, err
		}
		_, next := probe.ZoneBounds()
		if next.IsZero() || next.After(maxInstant) {
			break
		}
		_, beforeOffset := time.UnixMicro(next.UnixMicro() - 1).In(loc).Zone()
		_, afterOffset := next.In(loc).Zone()
		if afterOffset < beforeOffset {
			position := len(transitions)
			transitions, err = colexec.GrowAnalyticSlice(transitions, position+1, proc, allocation)
			if err != nil {
				return transitions, err
			}
			transitions[position] = types.UnixMicroToTimestamp(next.UnixMicro())
		}
		if !next.After(probe) {
			break
		}
		probe = next.In(loc)
	}
	return transitions, nil
}

func (selection *timestampRangeSelection) nth(n int) (int, bool) {
	for _, span := range selection.spans {
		if n <= span.end-span.start {
			return span.start + n - 1, true
		}
		n -= span.end - span.start
	}
	return 0, false
}

func timestampCivilSpanBounds(
	vec *vector.Vector,
	loc *time.Location,
	span timestampCivilOrderSpan,
	desc bool,
	low types.Datetime,
	hasLow bool,
	high types.Datetime,
	hasHigh bool,
) (int, int) {
	col := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)
	left, right := span.start, span.end
	if !desc {
		if hasLow {
			left = timestampCivilLowerBound(col, loc, span.start, span.end, low)
		}
		if hasHigh {
			right = timestampCivilUpperBound(col, loc, left, span.end, high)
		}
		return left, right
	}
	if hasHigh {
		left = timestampCivilDescendingLowerBound(col, loc, span.start, span.end, high)
	}
	if hasLow {
		right = timestampCivilDescendingUpperBound(col, loc, left, span.end, low)
	}
	return left, right
}

func timestampCivilLowerBound(col []types.Timestamp, loc *time.Location, left, right int, target types.Datetime) int {
	for left < right {
		mid := left + (right-left)/2
		if col[mid].ToDatetime(loc) < target {
			left = mid + 1
		} else {
			right = mid
		}
	}
	return left
}

func timestampCivilUpperBound(col []types.Timestamp, loc *time.Location, left, right int, target types.Datetime) int {
	for left < right {
		mid := left + (right-left)/2
		if col[mid].ToDatetime(loc) <= target {
			left = mid + 1
		} else {
			right = mid
		}
	}
	return left
}

func timestampCivilDescendingLowerBound(col []types.Timestamp, loc *time.Location, left, right int, target types.Datetime) int {
	for left < right {
		mid := left + (right-left)/2
		if col[mid].ToDatetime(loc) > target {
			left = mid + 1
		} else {
			right = mid
		}
	}
	return left
}

func timestampCivilDescendingUpperBound(col []types.Timestamp, loc *time.Location, left, right int, target types.Datetime) int {
	for left < right {
		mid := left + (right-left)/2
		if col[mid].ToDatetime(loc) >= target {
			left = mid + 1
		} else {
			right = mid
		}
	}
	return left
}

func timestampRangeCivilBoundary(
	loc *time.Location,
	vec *vector.Vector,
	rowIdx int,
	bound *plan.FrameBound,
	desc bool,
) (types.Datetime, bool, error) {
	if bound.UnBounded {
		return 0, false, nil
	}
	current := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)[rowIdx].ToDatetime(loc)
	if bound.Type == plan.FrameBound_CURRENT_ROW {
		return current, true, nil
	}

	diff := bound.Val.Expr.(*plan.Expr_List).List.List[0].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
	unit := bound.Val.Expr.(*plan.Expr_List).List.List[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
	add := bound.Type == plan.FrameBound_FOLLOWING
	if desc {
		add = !add
	}
	if add {
		result, err := doDatetimeAdd(current, diff, unit)
		return result, true, err
	}
	result, err := doDatetimeSub(current, diff, unit)
	return result, true, err
}

func windowSessionLocation(proc *process.Process) *time.Location {
	if proc != nil {
		if sessionInfo := proc.GetSessionInfo(); sessionInfo != nil && sessionInfo.TimeZone != nil {
			return sessionInfo.TimeZone
		}
	}
	return time.Local
}

func (ctr *container) buildRowsInterval(rowIdx int, start, end int, frame *plan.FrameClause) (int, int) {
	partitionStart, partitionEnd := start, end
	switch frame.Start.Type {
	case plan.FrameBound_CURRENT_ROW:
		start = rowIdx
	case plan.FrameBound_PRECEDING:
		if !frame.Start.UnBounded {
			pre := frame.Start.Val.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U64Val).U64Val
			if pre >= uint64(rowIdx-partitionStart) {
				start = partitionStart
			} else {
				start = rowIdx - int(pre)
			}
		}
	case plan.FrameBound_FOLLOWING:
		fol := frame.Start.Val.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U64Val).U64Val
		if fol >= uint64(partitionEnd-rowIdx) {
			start = partitionEnd
		} else {
			start = rowIdx + int(fol)
		}
	}

	switch frame.End.Type {
	case plan.FrameBound_CURRENT_ROW:
		end = rowIdx + 1
	case plan.FrameBound_PRECEDING:
		pre := frame.End.Val.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U64Val).U64Val
		if pre >= uint64(rowIdx-partitionStart+1) {
			end = partitionStart
		} else {
			end = rowIdx - int(pre) + 1
		}
	case plan.FrameBound_FOLLOWING:
		if !frame.End.UnBounded {
			fol := frame.End.Val.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U64Val).U64Val
			if fol >= uint64(partitionEnd-rowIdx) {
				end = partitionEnd
			} else {
				end = rowIdx + int(fol) + 1
			}
		}
	}
	return start, end
}

func (ctr *container) buildRangeInterval(rowIdx int, start, end int, frame *plan.FrameClause) (int, int, error) {
	left, right, _, err := ctr.buildRangeIntervalWithLocation(time.Local, rowIdx, start, end, frame)
	return left, right, err
}

func (ctr *container) buildRangeIntervalWithLocation(loc *time.Location, rowIdx int, start, end int, frame *plan.FrameClause) (left, right int, arithmeticNull bool, err error) {
	if hasNullIntervalBound(frame) {
		vec := ctr.orderVecs[len(ctr.orderVecs)-1].Vec[0]
		// NULL current keys still form their ordinary peer group. Only a
		// non-NULL temporal key has NULL interval arithmetic and an empty frame.
		if !vec.IsConstNull() && !vec.GetNulls().Contains(uint64(rowIdx)) {
			return rowIdx, rowIdx, true, nil
		}
	}
	var desc bool
	if len(ctr.desc) > 0 {
		desc = ctr.desc[len(ctr.desc)-1]
	}
	switch frame.Start.Type {
	case plan.FrameBound_CURRENT_ROW:
		if len(ctr.os) > 0 || end-start <= 1 {
			start, _ = buildPeerInterval(ctr.os, rowIdx, start, end)
		} else {
			start, err = searchLeftWithLocation(loc, start, end, rowIdx, ctr.orderVecs[len(ctr.orderVecs)-1].Vec[0], nil, false, desc)
			if err != nil {
				return start, end, false, err
			}
		}
	case plan.FrameBound_PRECEDING:
		if !frame.Start.UnBounded {
			start, err = searchLeftBound(loc, start, end, rowIdx, ctr.orderVecs[len(ctr.orderVecs)-1].Vec[0], frame.Start.Val, false, desc, &arithmeticNull)
			if err != nil {
				return start, end, false, err
			}
		}
	case plan.FrameBound_FOLLOWING:
		start, err = searchLeftWithLocation(loc, start, end, rowIdx, ctr.orderVecs[len(ctr.orderVecs)-1].Vec[0], frame.Start.Val, true, desc)
		if err != nil {
			return start, end, false, err
		}
	}

	switch frame.End.Type {
	case plan.FrameBound_CURRENT_ROW:
		if len(ctr.os) > 0 || end-start <= 1 {
			_, end = buildPeerInterval(ctr.os, rowIdx, start, end)
		} else {
			end, err = searchRightWithLocation(loc, start, end, rowIdx, ctr.orderVecs[len(ctr.orderVecs)-1].Vec[0], nil, false, desc)
			if err != nil {
				return start, end, false, err
			}
		}
	case plan.FrameBound_PRECEDING:
		end, err = searchRightWithLocation(loc, start, end, rowIdx, ctr.orderVecs[len(ctr.orderVecs)-1].Vec[0], frame.End.Val, true, desc)
		if err != nil {
			return start, end, false, err
		}
	case plan.FrameBound_FOLLOWING:
		if !frame.End.UnBounded {
			end, err = searchRightWithLocation(loc, start, end, rowIdx, ctr.orderVecs[len(ctr.orderVecs)-1].Vec[0], frame.End.Val, false, desc)
			if err != nil {
				return start, end, false, err
			}
		}
	}
	if arithmeticNull {
		// Once the end bound has been validated, anchor the empty frame at
		// the start of the non-NULL segment so subsequent frames slide forward.
		return start, start, true, nil
	}
	return start, end, false, nil
}

// buildPeerInterval returns the peer group containing rowIdx. orderBoundaries
// contains the first row of every peer group in the sorted window input.
func buildPeerInterval(orderBoundaries []int64, rowIdx, start, end int) (int, int) {
	low, high := 0, len(orderBoundaries)
	for low < high {
		mid := low + (high-low)/2
		if orderBoundaries[mid] <= int64(rowIdx) {
			low = mid + 1
		} else {
			high = mid
		}
	}

	peerStart, peerEnd := start, end
	if low > 0 && int(orderBoundaries[low-1]) > peerStart {
		peerStart = int(orderBoundaries[low-1])
	}
	if low < len(orderBoundaries) && int(orderBoundaries[low]) < peerEnd {
		peerEnd = int(orderBoundaries[low])
	}
	return peerStart, peerEnd
}

func buildPartitionInterval(ps []int64, j int, l int) (int, int) {
	left, right := 0, 0
	for i, p := range ps {
		if p > int64(j) {
			right = int(p)
			if i == 0 {
				left = 0
			} else {
				left = int(ps[i-1])
			}
			break
		}
	}
	if right == 0 {
		return int(ps[len(ps)-1]), l
	}
	return left, right
}

func (ctr *container) evalAggVector(bat *batch.Batch, proc *process.Process) (err error) {
	vecMP, mpErr := ctr.allocation.MP(proc)
	if mpErr != nil {
		return mpErr
	}
	input := []*batch.Batch{bat}

	for i := range ctr.aggVecs {
		for j := range ctr.aggVecs[i].Executor {
			vec, err := ctr.aggVecs[i].Executor[j].Eval(proc, input, nil)
			if err != nil {
				return err
			}
			// CleanOnlyData keeps a CONSTANT vector constant, and a union into
			// it would read every row as its first: keep only a FLAT one.
			kept := ctr.aggVecs[i].Vec[j]
			if kept != nil && kept.IsConst() {
				ctr.allocation.FreeVector(proc, kept)
				ctr.aggVecs[i].Vec[j], kept = nil, nil
			}
			if kept != nil {
				kept.CleanOnlyData()
				if err = kept.UnionBatch(vec, 0, vec.Length(), nil, vecMP); err != nil {
					return err
				}
			} else {
				ctr.aggVecs[i].Vec[j], err = vec.Dup(vecMP)
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func makeArgFs(window *Window) {
	window.ctr.desc = make([]bool, len(window.Fs))
	window.ctr.nullsLast = make([]bool, len(window.Fs))
	for i, f := range window.Fs {
		window.ctr.desc[i] = f.Flag&plan.OrderBySpec_DESC != 0
		if f.Flag&plan.OrderBySpec_NULLS_FIRST != 0 {
			window.ctr.nullsLast[i] = false
		} else if f.Flag&plan.OrderBySpec_NULLS_LAST != 0 {
			window.ctr.nullsLast[i] = true
		} else {
			window.ctr.nullsLast[i] = window.ctr.desc[i]
		}
	}
}

func makeOrderBy(expr *plan.Expr) []*plan.OrderBySpec {
	w := expr.Expr.(*plan.Expr_W).W
	if len(w.PartitionBy) == 0 && len(w.OrderBy) == 0 {
		return nil
	}
	return w.OrderBy
}

func makePartitionTopNOrderBy(expr *plan.Expr) []*plan.OrderBySpec {
	w := expr.Expr.(*plan.Expr_W).W
	orderBy := make([]*plan.OrderBySpec, 0, len(w.PartitionBy)+len(w.OrderBy))
	for _, partitionExpr := range w.PartitionBy {
		orderBy = append(orderBy, &plan.OrderBySpec{
			Expr: partitionExpr,
			Flag: plan.OrderBySpec_INTERNAL,
		})
	}
	return append(orderBy, w.OrderBy...)
}

func (ctr *container) evalOrderVector(bat *batch.Batch, proc *process.Process) (err error) {
	vecMP, mpErr := ctr.allocation.MP(proc)
	if mpErr != nil {
		return mpErr
	}
	// Eval reuses ctr.orderVecs' backing vectors by replacing their data below.
	// Fold detection is derived from that data, so entries keyed by a vector
	// pointer must never survive into the next materialized input batch.
	ctr.clearCivilOrder()
	input := []*batch.Batch{bat}

	for i := range ctr.orderVecs {
		for j := range ctr.orderVecs[i].Executor {
			vec, err := ctr.orderVecs[i].Executor[j].Eval(proc, input, nil)
			if err != nil {
				return err
			}
			// The plan expression owns the SQL comparison domain. Storage and
			// spill materialization may preserve the string payload while
			// dropping collation metadata; restore the semantic type on the
			// window-owned copy before sorting or forming peer partitions.
			var semanticType types.Type
			if j < len(ctr.orderVecs[i].Typ) {
				semanticType = ctr.orderVecs[i].Typ[j]
			}

			owned := ctr.orderVecs[i].Vec[j]
			if owned != nil && !owned.IsConst() && !vec.IsConst() {
				owned.CleanOnlyData()
				if err = owned.UnionBatch(vec, 0, vec.Length(), nil, vecMP); err != nil {
					return err
				}
			} else {
				// UnionBatch appends into a flat vector; preserve constant
				// representation and acquire the replacement before freeing old data.
				next, err := vec.Dup(vecMP)
				if err != nil {
					return err
				}
				if owned != nil {
					ctr.allocation.FreeVector(proc, owned)
				}
				ctr.orderVecs[i].Vec[j] = next
			}
			if semanticType.Oid != types.T_any {
				ctr.orderVecs[i].Vec[j].SetType(semanticType)
			}
		}
	}
	return nil
}

func (ctr *container) processOrder(idx int, ap *Window, bat *batch.Batch, proc *process.Process) (bool, error) {
	vecMP, mpErr := ctr.allocation.MP(proc)
	if mpErr != nil {
		return false, mpErr
	}
	makeArgFs(ap)
	ctr.clearSortState()

	if err := ctr.evalOrderVector(bat, proc); err != nil {
		return false, err
	}
	w := ap.WinSpecList[idx].Expr.(*plan.Expr_W).W

	hasOrderValues := false
	sortSize := int64(bat.Size())
	for i := range ctr.aggVecs {
		for _, vec := range ctr.aggVecs[i].Vec {
			if vec != nil && !vec.IsConst() {
				sortSize += int64(vec.Size())
			}
		}
	}
	for i := range ctr.orderVecs {
		for _, vec := range ctr.orderVecs[i].Vec {
			if vec != nil && !vec.IsConst() {
				hasOrderValues = true
				sortSize += int64(vec.Size())
			}
		}
	}

	externalSorted := false
	if hasOrderValues && bat.RowCount() > 1 && sortSize > colexec.ResolveSpillThreshold(ap.SpillThreshold) {
		var (
			sortSpecs    []*plan.OrderBySpec
			orderCols    []*vector.Vector
			orderRefs    [][2]int
			extraAggVecs []*vector.Vector
			extraRefs    [][2]int
		)
		if len(ctr.orderVecs) != len(ap.Fs) {
			return false, moerr.NewInternalErrorNoCtx("window order vector count mismatch")
		}
		for i := range ctr.orderVecs {
			if len(ctr.orderVecs[i].Vec) != 1 || ctr.orderVecs[i].Vec[0] == nil {
				return false, moerr.NewInternalErrorNoCtx("window order vector is missing")
			}
			// Constant keys cannot change row order. Keep their private copies
			// out of batch cloning and spilling, which materialize carry columns.
			if ctr.orderVecs[i].Vec[0].IsConst() {
				continue
			}
			sortSpecs = append(sortSpecs, ap.Fs[i])
			orderCols = append(orderCols, ctr.orderVecs[i].Vec[0])
			orderRefs = append(orderRefs, [2]int{i, 0})
		}
		for i := range ctr.aggVecs {
			for j, vec := range ctr.aggVecs[i].Vec {
				if vec == nil || vec.IsConst() {
					continue
				}
				extraAggVecs = append(extraAggVecs, vec)
				extraRefs = append(extraRefs, [2]int{i, j})
			}
		}

		inputConsumed := func() {
			// The sorter has copied every row into sorter-owned resident or spill
			// state. Release the materialized source and the carried expression
			// vectors before final merge collection so the sorted partition does
			// not overlap a second full copy of the same window payload.
			if ctr.bat == bat {
				ctr.allocation.CleanBatch(proc, bat)
				ctr.bat = nil
			}
			for _, ref := range orderRefs {
				vec := ctr.orderVecs[ref[0]].Vec[ref[1]]
				if vec != nil {
					ctr.allocation.FreeVector(proc, vec)
					ctr.orderVecs[ref[0]].Vec[ref[1]] = nil
				}
			}
			for _, ref := range extraRefs {
				vec := ctr.aggVecs[ref[0]].Vec[ref[1]]
				if vec != nil {
					ctr.allocation.FreeVector(proc, vec)
					ctr.aggVecs[ref[0]].Vec[ref[1]] = nil
				}
			}
		}

		sortMP, err := ctr.allocation.MP(proc)
		if err != nil {
			return false, err
		}
		sorted, sortedOrderVecs, sortedAggVecs, err := mergeorder.SortBatchWithPrecomputedOrderAndRelease(
			proc,
			bat,
			sortSpecs,
			ap.SpillThreshold,
			ap.OpAnalyzer,
			orderCols,
			extraAggVecs,
			inputConsumed,
			sortMP,
		)
		if err != nil {
			return false, err
		}
		if len(sortedOrderVecs) != len(orderRefs) || len(sortedAggVecs) != len(extraRefs) {
			for _, vec := range sortedOrderVecs {
				if vec != nil {
					ctr.allocation.FreeVector(proc, vec)
				}
			}
			for _, vec := range sortedAggVecs {
				if vec != nil {
					ctr.allocation.FreeVector(proc, vec)
				}
			}
			ctr.allocation.CleanBatch(proc, sorted)
			return false, moerr.NewInternalErrorNoCtx("window sorted vector count mismatch")
		}
		ctr.bat = sorted
		bat = sorted
		// Keep the values evaluated before sorting. Re-evaluating either the order
		// expressions or the window arguments would duplicate work and change the
		// result of volatile expressions.
		for k, ref := range orderRefs {
			ctr.orderVecs[ref[0]].Vec[ref[1]] = sortedOrderVecs[k]
		}
		for k, ref := range extraRefs {
			ctr.aggVecs[ref[0]].Vec[ref[1]] = sortedAggVecs[k]
		}
		externalSorted = true
	}

	if bat.RowCount() < 2 {
		return false, nil
	}

	ovec := ctr.orderVecs[0].Vec[0]
	partitionKeyCount := 0
	if ap.PartitionTopN {
		// PartitionTopN coalesces input partitions, so its order-vector prefix
		// contains identity partition keys followed by SQL ORDER BY keys.
		partitionKeyCount = len(w.PartitionBy)
	}

	rowCount := bat.RowCount()
	// Accounted generations reserve the exact backing capacities before the
	// sort. ps/os share one directory; partition boundaries need their own copy.
	partitionCapacity := 16
	if ctr.allocation.Account != nil {
		partitionCapacity = rowCount
		size := uint64(rowCount) * 17 // permutation, shared peer directory, bool scratch
		if partitionKeyCount > 0 {
			size += uint64(rowCount) * 8
		}
		for _, order := range ctr.orderVecs {
			if len(order.Vec) > 0 && order.Vec[0].GetType().Oid == types.T_json {
				// The native JSON sorter retains one decoded descriptor and
				// validation flags per physical row (the JSON payload is borrowed).
				size += uint64(rowCount) * 64
				break
			}
		}
		if err := ctr.allocation.ReserveMetadata(proc, size); err != nil {
			return false, err
		}
		ctr.sortMetadata = size
		if partitionKeyCount > 0 {
			ctr.ps = make([]int64, 0, rowCount)
		}
	}
	ctr.sels = make([]int64, rowCount)
	for i := 0; i < rowCount; i++ {
		if err := checkCanceled(proc, i); err != nil {
			return false, err
		}
		ctr.sels[i] = int64(i)
	}

	// skip sort for const vector
	if !externalSorted && !ovec.IsConst() {
		if err := checkCanceled(proc, 0); err != nil {
			return false, err
		}
		nullCnt := ovec.GetNulls().Count()
		if nullCnt < ovec.Length() {
			if partitionKeyCount > 0 {
				sort.Sort(ctr.desc[0], ctr.nullsLast[0], nullCnt > 0, ctr.sels, ovec)
			} else {
				sort.SortForSQLOrder(ctr.desc[0], ctr.nullsLast[0], nullCnt > 0, ctr.sels, ovec)
			}
		}
		if err := checkCanceled(proc, 0); err != nil {
			return false, err
		}
	}

	ps := make([]int64, 0, partitionCapacity)
	ds := make([]bool, len(ctr.sels))
	var jsonOrderScratch sort.JSONOrderScratch

	i, j := 1, len(ctr.orderVecs)
	for ; i < j; i++ {
		if err := checkCanceled(proc, 0); err != nil {
			return false, err
		}
		desc := ctr.desc[i]
		nullsLast := ctr.nullsLast[i]
		if i <= partitionKeyCount {
			ps = partition.Partition(ctr.sels, ds, ps, ovec)
		} else {
			ps = partition.PartitionForOrder(ctr.sels, ds, ps, ovec)
		}
		vec := ctr.orderVecs[i].Vec[0]
		var scratch *sort.JSONOrderScratch
		nullCnt := vec.GetNulls().Count()
		if i >= partitionKeyCount && !vec.IsConst() && vec.GetType().Oid == types.T_json && nullCnt < vec.Length() {
			jsonOrderScratch.Prepare(ctr.sels, vec)
			scratch = &jsonOrderScratch
		}
		// skip sort for const vector
		if !externalSorted && !vec.IsConst() {
			if nullCnt < vec.Length() {
				for group, groupCount := 0, len(ps); group < groupCount; group++ {
					if err := checkCanceled(proc, group); err != nil {
						return false, err
					}
					start := ps[group]
					end := int64(len(ctr.sels))
					if group < groupCount-1 {
						end = ps[group+1]
					}
					if i < partitionKeyCount {
						sort.Sort(desc, nullsLast, nullCnt > 0, ctr.sels[start:end], vec)
					} else {
						sort.SortForSQLOrderWithScratch(desc, nullsLast, nullCnt > 0, ctr.sels[start:end], vec, scratch)
					}
				}
			}
		}
		if err := checkCanceled(proc, 0); err != nil {
			return false, err
		}
		ovec = vec
		if i == partitionKeyCount {
			ctr.ps = append(ctr.ps, ps...)
		}
	}

	if ap.PartitionTopN && partitionKeyCount == i {
		ps = partition.Partition(ctr.sels, ds, ps, ovec)
		ctr.ps = append(ctr.ps, ps...)
	}

	if len(w.OrderBy) > 0 {
		ctr.os = partition.PartitionForOrder(ctr.sels, ds, ps, ovec)
	} else {
		ctr.os = nil
	}

	var scratch vector.PermutationScratch
	defer scratch.Free()
	if err := bat.PermuteWithPoolScratch(ctr.sels, vecMP, &scratch); err != nil {
		return false, err
	}

	// shuffle agg vector
	for k := idx; k < len(ctr.aggVecs); k++ {
		for v := range ctr.aggVecs[k].Vec {
			if ctr.aggVecs[k].Vec[v] != nil && !ctr.aggVecs[k].Vec[v].IsConst() {
				if err := scratch.Permute(ctr.aggVecs[k].Vec[v], ctr.sels, vecMP); err != nil {
					return false, err
				}
			}
		}
	}

	t := len(ctr.orderVecs) - 1
	if len(ctr.orderVecs[t].Vec) > 0 {
		if err := scratch.Permute(ctr.orderVecs[t].Vec[0], ctr.sels, vecMP); err != nil {
			return false, err
		}
	}

	return false, nil
}

func searchLeft(start, end, rowIdx int, vec *vector.Vector, expr *plan.Expr, plus bool, desc bool) (int, error) {
	return searchLeftWithLocation(time.Local, start, end, rowIdx, vec, expr, plus, desc)
}

func searchLeftWithLocation(loc *time.Location, start, end, rowIdx int, vec *vector.Vector, expr *plan.Expr, plus bool, desc bool) (int, error) {
	return searchLeftBound(loc, start, end, rowIdx, vec, expr, plus, desc, nil)
}

// A bounded PRECEDING frame start can request the arithmetic NULL result
// alongside the lower insertion point used by the ordinary search callers.
func searchLeftBound(loc *time.Location, start, end, rowIdx int, vec *vector.Vector, expr *plan.Expr, plus bool, desc bool, arithmeticNull *bool) (int, error) {
	if start >= end {
		return start, nil
	}
	if vec.IsConstNull() {
		return start, nil
	}
	if vec.GetNulls().Contains(uint64(rowIdx)) {
		// NULL order-key rows are peers; find the start of the NULL peer group
		left := rowIdx
		for left > start && vec.GetNulls().Contains(uint64(left-1)) {
			left--
		}
		return left, nil
	}

	// Confine the binary search to the non-NULL data range within [start, end).
	// When NULLs sort last, the raw-value array is not monotonically sorted
	// (e.g. [1,2,4,0,0]), so binary search must operate on the non-NULL subrange only.
	for start < end && vec.GetNulls().Contains(uint64(start)) {
		start++
	}
	for end > start && vec.GetNulls().Contains(uint64(end-1)) {
		end--
	}
	// A const vector stores one physical value, while the search bounds are
	// logical rows. Evaluate the one physical row and project its boundary back
	// to this logical interval instead of indexing the scalar column by mid.
	if vec.IsConst() && (start != 0 || end != 1 || rowIdx != 0) {
		boundary, err := searchLeftBound(loc, 0, 1, 0, vec, expr, plus, desc, arithmeticNull)
		if err != nil || boundary == 0 {
			return start, err
		}
		return end, nil
	}

	// For DESC, swap the arithmetic direction.
	if desc {
		plus = !plus
	}
	if vec.GetType().Oid == types.T_decimal256 {
		return searchDecimal256Range(start, end, rowIdx, vec, expr, plus, desc, false)
	}

	var left int
	// typeswitch:partial RANGE bound arithmetic supports only float32 and float64 among floating-point types.
	switch vec.GetType().Oid {
	case types.T_bit:
		col := vector.MustFixedColNoTypeCheck[uint64](vec)
		cmpl := genericGreater[uint64]
		if desc {
			cmpl = genericLess[uint64]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[uint64], cmpl)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U64Val).U64Val
			bound, aboveDomain, ok := uint64RangeBound(col[rowIdx], c, !plus)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			left = genericSearchLeft(start, end-1, col, bound, genericEqual[uint64], cmpl)
		}
	case types.T_int8:
		col := vector.MustFixedColNoTypeCheck[int8](vec)
		cmpl := genericGreater[int8]
		if desc {
			cmpl = genericLess[int8]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[int8], cmpl)
		} else {
			c, err := signedRangeOffsetValue(expr)
			if err != nil {
				return left, err
			}
			bound, aboveDomain, ok := signedNarrowRangeBound(int64(col[rowIdx]), c, -128, 127, !plus)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			left = genericSearchLeft(start, end-1, col, int8(bound), genericEqual[int8], cmpl)
		}
	case types.T_int16:
		col := vector.MustFixedColNoTypeCheck[int16](vec)
		cmpl := genericGreater[int16]
		if desc {
			cmpl = genericLess[int16]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[int16], cmpl)
		} else {
			c, err := signedRangeOffsetValue(expr)
			if err != nil {
				return left, err
			}
			bound, aboveDomain, ok := signedNarrowRangeBound(int64(col[rowIdx]), c, -32768, 32767, !plus)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			left = genericSearchLeft(start, end-1, col, int16(bound), genericEqual[int16], cmpl)
		}
	case types.T_int32:
		col := vector.MustFixedColNoTypeCheck[int32](vec)
		cmpl := genericGreater[int32]
		if desc {
			cmpl = genericLess[int32]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[int32], cmpl)
		} else {
			c, err := signedRangeOffsetValue(expr)
			if err != nil {
				return left, err
			}
			bound, aboveDomain, ok := signedNarrowRangeBound(int64(col[rowIdx]), c, int64(math.MinInt32), int64(math.MaxInt32), !plus)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			left = genericSearchLeft(start, end-1, col, int32(bound), genericEqual[int32], cmpl)
		}
	case types.T_int64:
		col := vector.MustFixedColNoTypeCheck[int64](vec)
		cmpl := genericGreater[int64]
		if desc {
			cmpl = genericLess[int64]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[int64], cmpl)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			bound, aboveDomain, ok := signedRangeBound(col[rowIdx], c, !plus)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			left = genericSearchLeft(start, end-1, col, bound, genericEqual[int64], cmpl)
		}
	case types.T_uint8:
		col := vector.MustFixedColNoTypeCheck[uint8](vec)
		cmpl := genericGreater[uint8]
		if desc {
			cmpl = genericLess[uint8]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[uint8], cmpl)
		} else {
			c := uint8(expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U8Val).U8Val)
			bound, aboveDomain, ok := unsignedRangeBound(col[rowIdx], c, !plus)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			left = genericSearchLeft(start, end-1, col, bound, genericEqual[uint8], cmpl)
		}
	case types.T_uint16:
		col := vector.MustFixedColNoTypeCheck[uint16](vec)
		cmpl := genericGreater[uint16]
		if desc {
			cmpl = genericLess[uint16]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[uint16], cmpl)
		} else {
			c := uint16(expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U16Val).U16Val)
			bound, aboveDomain, ok := unsignedRangeBound(col[rowIdx], c, !plus)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			left = genericSearchLeft(start, end-1, col, bound, genericEqual[uint16], cmpl)
		}
	case types.T_uint32:
		col := vector.MustFixedColNoTypeCheck[uint32](vec)
		cmpl := genericGreater[uint32]
		if desc {
			cmpl = genericLess[uint32]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[uint32], cmpl)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U32Val).U32Val
			bound, aboveDomain, ok := unsignedRangeBound(col[rowIdx], c, !plus)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			left = genericSearchLeft(start, end-1, col, bound, genericEqual[uint32], cmpl)
		}
	case types.T_uint64:
		col := vector.MustFixedColNoTypeCheck[uint64](vec)
		cmpl := genericGreater[uint64]
		if desc {
			cmpl = genericLess[uint64]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[uint64], cmpl)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U64Val).U64Val
			bound, aboveDomain, ok := uint64RangeBound(col[rowIdx], c, !plus)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			left = genericSearchLeft(start, end-1, col, bound, genericEqual[uint64], cmpl)
		}
	case types.T_float32:
		col := vector.MustFixedColNoTypeCheck[float32](vec)
		cmpl := float32OrderAscGreater
		if desc {
			cmpl = float32OrderDescGreater
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], float32OrderEqual, cmpl)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_Fval).Fval
			if plus {
				left = genericSearchLeft(start, end-1, col, col[rowIdx]+c, float32OrderEqual, cmpl)
			} else {
				left = genericSearchLeft(start, end-1, col, col[rowIdx]-c, float32OrderEqual, cmpl)
			}
		}
	case types.T_float64:
		col := vector.MustFixedColNoTypeCheck[float64](vec)
		cmpl := float64OrderAscGreater
		if desc {
			cmpl = float64OrderDescGreater
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], float64OrderEqual, cmpl)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_Dval).Dval
			if plus {
				left = genericSearchLeft(start, end-1, col, col[rowIdx]+c, float64OrderEqual, cmpl)
			} else {
				left = genericSearchLeft(start, end-1, col, col[rowIdx]-c, float64OrderEqual, cmpl)
			}
		}
	case types.T_decimal64:
		col := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
		cmpl := decimal64Greater
		if desc {
			cmpl = decimal64Less
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], decimal64Equal, cmpl)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_Decimal64Val).Decimal64Val.A
			if plus {
				fol, err := col[rowIdx].Add64(types.Decimal64(c))
				if err != nil {
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, decimal64Equal, cmpl)
			} else {
				fol, err := col[rowIdx].Sub64(types.Decimal64(c))
				if err != nil {
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, decimal64Equal, cmpl)
			}
		}
	case types.T_decimal128:
		col := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
		cmpl := decimal128Greater
		if desc {
			cmpl = decimal128Less
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], decimal128Equal, cmpl)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_Decimal128Val).Decimal128Val
			if plus {
				fol, err := col[rowIdx].Add128(types.Decimal128{B0_63: uint64(c.A), B64_127: uint64(c.B)})
				if err != nil {
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, decimal128Equal, cmpl)
			} else {
				fol, err := col[rowIdx].Sub128(types.Decimal128{B0_63: uint64(c.A), B64_127: uint64(c.B)})
				if err != nil {
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, decimal128Equal, cmpl)
			}
		}
	case types.T_date:
		col := vector.MustFixedColNoTypeCheck[types.Date](vec)
		cmpl := genericGreater[types.Date]
		if desc {
			cmpl = genericLess[types.Date]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[types.Date], cmpl)
		} else {
			diff := expr.Expr.(*plan.Expr_List).List.List[0].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			unit := expr.Expr.(*plan.Expr_List).List.List[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			if plus {
				fol, err := doDateAdd(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, true, diff, desc), nil
					}
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, genericEqual[types.Date], cmpl)
			} else {
				fol, err := doDateSub(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						if arithmeticNull != nil && !desc {
							*arithmeticNull = temporalPrecedingOutsideMySQLDomain(col[rowIdx].ToDatetime(), diff, types.IntervalType(unit))
						}
						return temporalRangeIntervalOverflowBoundary(start, end, false, diff, desc), nil
					}
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, genericEqual[types.Date], cmpl)
			}
		}
	case types.T_datetime:
		col := vector.MustFixedColNoTypeCheck[types.Datetime](vec)
		cmpl := genericGreater[types.Datetime]
		if desc {
			cmpl = genericLess[types.Datetime]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[types.Datetime], cmpl)
		} else {
			diff := expr.Expr.(*plan.Expr_List).List.List[0].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			unit := expr.Expr.(*plan.Expr_List).List.List[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			if plus {
				fol, err := doDatetimeAdd(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, true, diff, desc), nil
					}
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, genericEqual[types.Datetime], cmpl)
			} else {
				fol, err := doDatetimeSub(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						if arithmeticNull != nil && !desc {
							*arithmeticNull = temporalPrecedingOutsideMySQLDomain(col[rowIdx], diff, types.IntervalType(unit))
						}
						return temporalRangeIntervalOverflowBoundary(start, end, false, diff, desc), nil
					}
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, genericEqual[types.Datetime], cmpl)
			}
		}
	case types.T_time:
		col := vector.MustFixedColNoTypeCheck[types.Time](vec)
		cmpl := genericGreater[types.Time]
		if desc {
			cmpl = genericLess[types.Time]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[types.Time], cmpl)
		} else {
			diff := expr.Expr.(*plan.Expr_List).List.List[0].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			unit := expr.Expr.(*plan.Expr_List).List.List[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			if plus {
				fol, err := doTimeAdd(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, true, diff, desc), nil
					}
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, genericEqual[types.Time], cmpl)
			} else {
				fol, err := doTimeSub(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, false, diff, desc), nil
					}
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, genericEqual[types.Time], cmpl)
			}
		}
	case types.T_timestamp:
		col := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)
		cmpl := genericGreater[types.Timestamp]
		if desc {
			cmpl = genericLess[types.Timestamp]
		}
		if expr == nil {
			left = genericSearchLeft(start, end-1, col, col[rowIdx], genericEqual[types.Timestamp], cmpl)
		} else {
			diff := expr.Expr.(*plan.Expr_List).List.List[0].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			unit := expr.Expr.(*plan.Expr_List).List.List[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			if plus {
				fol, err := doTimestampAdd(loc, col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, true, diff, desc), nil
					}
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, genericEqual[types.Timestamp], cmpl)
			} else {
				fol, err := doTimestampSub(loc, col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						if arithmeticNull != nil && !desc {
							*arithmeticNull = temporalPrecedingOutsideMySQLDomain(col[rowIdx].ToDatetime(loc), diff, types.IntervalType(unit))
						}
						return temporalRangeIntervalOverflowBoundary(start, end, false, diff, desc), nil
					}
					return left, err
				}
				left = genericSearchLeft(start, end-1, col, fol, genericEqual[types.Timestamp], cmpl)
			}
		}
	default:
		return left, moerr.NewInternalErrorNoCtxf("unsupported type %v for RANGE frame in window function", vec.GetType().Oid)
	}
	return left, nil
}

func doDateSub(start types.Date, diff int64, unit int64) (types.Date, error) {
	err := types.JudgeIntervalNumOverflow(diff, types.IntervalType(unit))
	if err != nil {
		return 0, err
	}
	if !temporalRangeIntervalConversionOK(diff, types.IntervalType(unit)) {
		return 0, moerr.NewOutOfRangeNoCtx("date", "")
	}
	if !temporalRangeCalendarIntervalInDomain(start.ToDatetime(), diff, types.IntervalType(unit), true) {
		return 0, moerr.NewOutOfRangeNoCtx("date", "")
	}
	if diff == math.MinInt64 {
		return 0, moerr.NewOutOfRangeNoCtx("date", "")
	}
	dt, success := start.ToDatetime().AddInterval(-diff, types.IntervalType(unit), types.DateType)
	if success {
		return dt.ToDate(), nil
	} else {
		return 0, moerr.NewOutOfRangeNoCtx("date", "")
	}
}

func doTimeSub(start types.Time, diff int64, unit int64) (types.Time, error) {
	err := types.JudgeIntervalNumOverflow(diff, types.IntervalType(unit))
	if err != nil {
		return 0, err
	}
	if !temporalRangeIntervalConversionOK(diff, types.IntervalType(unit)) {
		return 0, moerr.NewOutOfRangeNoCtx("time", "")
	}
	if types.IntervalType(unit) == types.MicroSecond {
		t, ok := checkedTimeMicrosecondInterval(start, diff, true)
		if !ok {
			return 0, moerr.NewOutOfRangeNoCtx("time", "")
		}
		return t, nil
	}
	t, success := start.AddInterval(-diff, types.IntervalType(unit))
	if success {
		return t, nil
	} else {
		return 0, moerr.NewOutOfRangeNoCtx("time", "")
	}
}

func doDatetimeSub(start types.Datetime, diff int64, unit int64) (types.Datetime, error) {
	err := types.JudgeIntervalNumOverflow(diff, types.IntervalType(unit))
	if err != nil {
		return 0, err
	}
	if !temporalRangeIntervalConversionOK(diff, types.IntervalType(unit)) {
		return 0, moerr.NewOutOfRangeNoCtx("datetime", "")
	}
	if !temporalRangeCalendarIntervalInDomain(start, diff, types.IntervalType(unit), true) {
		return 0, moerr.NewOutOfRangeNoCtx("datetime", "")
	}
	if diff == math.MinInt64 {
		return 0, moerr.NewOutOfRangeNoCtx("datetime", "")
	}
	dt, success := start.AddInterval(-diff, types.IntervalType(unit), types.DateTimeType)
	if success {
		return dt, nil
	} else {
		return 0, moerr.NewOutOfRangeNoCtx("datetime", "")
	}
}

func doTimestampSub(loc *time.Location, start types.Timestamp, diff int64, unit int64) (types.Timestamp, error) {
	err := types.JudgeIntervalNumOverflow(diff, types.IntervalType(unit))
	if err != nil {
		return 0, err
	}
	if !temporalRangeIntervalConversionOK(diff, types.IntervalType(unit)) {
		return 0, moerr.NewOutOfRangeNoCtx("timestamp", "")
	}
	if !temporalRangeCalendarIntervalInDomain(start.ToDatetime(loc), diff, types.IntervalType(unit), true) {
		return 0, moerr.NewOutOfRangeNoCtx("timestamp", "")
	}
	if diff == math.MinInt64 {
		return 0, moerr.NewOutOfRangeNoCtx("timestamp", "")
	}
	dt, success := start.ToDatetime(loc).AddInterval(-diff, types.IntervalType(unit), types.DateTimeType)
	if success {
		return timestampRangeBoundary(dt, loc), nil
	} else {
		return 0, moerr.NewOutOfRangeNoCtx("timestamp", "")
	}
}

// timestampRangeBoundary resolves a session-civil frame boundary back to a
// timestamp instant. Go maps nonexistent civil times in a DST gap to one side
// of the transition; clamp that result to the transition instant so RANGE uses
// the first valid local time after the gap, matching MySQL semantics.
func timestampRangeBoundary(civil types.Datetime, loc *time.Location) types.Timestamp {
	boundary := civil.ToTimestamp(loc)
	roundTrip := boundary.ToDatetime(loc)
	if roundTrip == civil {
		return boundary
	}

	instant := time.UnixMicro(
		int64(boundary) - int64(types.UnixToTimestamp(0))).In(loc)
	transitionStart, transitionEnd := instant.ZoneBounds()
	if roundTrip < civil && !transitionEnd.IsZero() {
		return types.UnixMicroToTimestamp(transitionEnd.UnixMicro())
	}
	if roundTrip > civil && !transitionStart.IsZero() {
		return types.UnixMicroToTimestamp(transitionStart.UnixMicro())
	}
	return boundary
}

func searchRight(start, end, rowIdx int, vec *vector.Vector, expr *plan.Expr, sub bool, desc bool) (int, error) {
	return searchRightWithLocation(time.Local, start, end, rowIdx, vec, expr, sub, desc)
}

func searchRightWithLocation(loc *time.Location, start, end, rowIdx int, vec *vector.Vector, expr *plan.Expr, sub bool, desc bool) (int, error) {
	if start >= end {
		return start, nil
	}
	if vec.IsConstNull() {
		return end, nil
	}
	if vec.GetNulls().Contains(uint64(rowIdx)) {
		// NULL order-key rows are peers; find the end of the NULL peer group (exclusive)
		right := rowIdx + 1
		for right < end && vec.GetNulls().Contains(uint64(right)) {
			right++
		}
		return right, nil
	}

	// Confine the binary search to the non-NULL data range within [start, end).
	// When NULLs sort last, the raw-value array is not monotonically sorted,
	// so binary search must operate on the non-NULL subrange only.
	// Trim the suffix first: a narrowed interval containing only trailing
	// NULLs must retain its left insertion boundary for an empty frame.
	for end > start && vec.GetNulls().Contains(uint64(end-1)) {
		end--
	}
	for start < end && vec.GetNulls().Contains(uint64(start)) {
		start++
	}
	if start >= end {
		return start, nil
	}
	// See searchLeftWithLocation: resolve scalar storage against one physical
	// row, then preserve the result's logical interval boundary.
	if vec.IsConst() && (start != 0 || end != 1 || rowIdx != 0) {
		boundary, err := searchRightWithLocation(loc, 0, 1, 0, vec, expr, sub, desc)
		if err != nil || boundary == 0 {
			return start, err
		}
		return end, nil
	}

	// For DESC, swap the arithmetic direction.
	if desc {
		sub = !sub
	}
	if vec.GetType().Oid == types.T_decimal256 {
		return searchDecimal256Range(start, end, rowIdx, vec, expr, !sub, desc, true)
	}

	var right int
	switch vec.GetType().Oid {
	case types.T_bit:
		col := vector.MustFixedColNoTypeCheck[uint64](vec)
		cmpl := genericGreater[uint64]
		if desc {
			cmpl = genericLess[uint64]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[uint64])
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U64Val).U64Val
			bound, aboveDomain, ok := uint64RangeBound(col[rowIdx], c, sub)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			right = genericSearchRight(start, end-1, col, bound, genericEqual[uint64], cmpl)
		}
	case types.T_int8:
		col := vector.MustFixedColNoTypeCheck[int8](vec)
		cmpl := genericGreater[int8]
		if desc {
			cmpl = genericLess[int8]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[int8])
		} else {
			c, err := signedRangeOffsetValue(expr)
			if err != nil {
				return right, err
			}
			bound, aboveDomain, ok := signedNarrowRangeBound(int64(col[rowIdx]), c, -128, 127, sub)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			right = genericSearchRight(start, end-1, col, int8(bound), genericEqual[int8], cmpl)
		}
	case types.T_int16:
		col := vector.MustFixedColNoTypeCheck[int16](vec)
		cmpl := genericGreater[int16]
		if desc {
			cmpl = genericLess[int16]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[int16])
		} else {
			c, err := signedRangeOffsetValue(expr)
			if err != nil {
				return right, err
			}
			bound, aboveDomain, ok := signedNarrowRangeBound(int64(col[rowIdx]), c, -32768, 32767, sub)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			right = genericSearchRight(start, end-1, col, int16(bound), genericEqual[int16], cmpl)
		}
	case types.T_int32:
		col := vector.MustFixedColNoTypeCheck[int32](vec)
		cmpl := genericGreater[int32]
		if desc {
			cmpl = genericLess[int32]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[int32])
		} else {
			c, err := signedRangeOffsetValue(expr)
			if err != nil {
				return right, err
			}
			bound, aboveDomain, ok := signedNarrowRangeBound(int64(col[rowIdx]), c, int64(math.MinInt32), int64(math.MaxInt32), sub)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			right = genericSearchRight(start, end-1, col, int32(bound), genericEqual[int32], cmpl)
		}
	case types.T_int64:
		col := vector.MustFixedColNoTypeCheck[int64](vec)
		cmpl := genericGreater[int64]
		if desc {
			cmpl = genericLess[int64]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[int64])
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			bound, aboveDomain, ok := signedRangeBound(col[rowIdx], c, sub)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			right = genericSearchRight(start, end-1, col, bound, genericEqual[int64], cmpl)
		}
	case types.T_uint8:
		col := vector.MustFixedColNoTypeCheck[uint8](vec)
		cmpl := genericGreater[uint8]
		if desc {
			cmpl = genericLess[uint8]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[uint8])
		} else {
			c := uint8(expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U8Val).U8Val)
			bound, aboveDomain, ok := unsignedRangeBound(col[rowIdx], c, sub)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			right = genericSearchRight(start, end-1, col, bound, genericEqual[uint8], cmpl)
		}
	case types.T_uint16:
		col := vector.MustFixedColNoTypeCheck[uint16](vec)
		cmpl := genericGreater[uint16]
		if desc {
			cmpl = genericLess[uint16]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[uint16])
		} else {
			c := uint16(expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U16Val).U16Val)
			bound, aboveDomain, ok := unsignedRangeBound(col[rowIdx], c, sub)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			right = genericSearchRight(start, end-1, col, bound, genericEqual[uint16], cmpl)
		}
	case types.T_uint32:
		col := vector.MustFixedColNoTypeCheck[uint32](vec)
		cmpl := genericGreater[uint32]
		if desc {
			cmpl = genericLess[uint32]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[uint32])
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U32Val).U32Val
			bound, aboveDomain, ok := unsignedRangeBound(col[rowIdx], c, sub)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			right = genericSearchRight(start, end-1, col, bound, genericEqual[uint32], cmpl)
		}
	case types.T_uint64:
		col := vector.MustFixedColNoTypeCheck[uint64](vec)
		cmpl := genericGreater[uint64]
		if desc {
			cmpl = genericLess[uint64]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[uint64])
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_U64Val).U64Val
			bound, aboveDomain, ok := uint64RangeBound(col[rowIdx], c, sub)
			if !ok {
				return outOfDomainRangeBoundary(start, end, aboveDomain, desc), nil
			}
			right = genericSearchRight(start, end-1, col, bound, genericEqual[uint64], cmpl)
		}
	case types.T_float32:
		col := vector.MustFixedColNoTypeCheck[float32](vec)
		cmpl := float32OrderAscGreater
		if desc {
			cmpl = float32OrderDescGreater
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], float32OrderEqual)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_Fval).Fval
			if sub {
				right = genericSearchRight(start, end-1, col, col[rowIdx]-c, float32OrderEqual, cmpl)
			} else {
				right = genericSearchRight(start, end-1, col, col[rowIdx]+c, float32OrderEqual, cmpl)
			}
		}
	case types.T_float64:
		col := vector.MustFixedColNoTypeCheck[float64](vec)
		cmpl := float64OrderAscGreater
		if desc {
			cmpl = float64OrderDescGreater
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], float64OrderEqual)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_Dval).Dval
			if sub {
				right = genericSearchRight(start, end-1, col, col[rowIdx]-c, float64OrderEqual, cmpl)
			} else {
				right = genericSearchRight(start, end-1, col, col[rowIdx]+c, float64OrderEqual, cmpl)
			}
		}
	case types.T_decimal64:
		col := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
		cmpl := decimal64Greater
		if desc {
			cmpl = decimal64Less
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], decimal64Equal)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_Decimal64Val).Decimal64Val.A
			if sub {
				fol, err := col[rowIdx].Sub64(types.Decimal64(c))
				if err != nil {
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, decimal64Equal, cmpl)
			} else {
				fol, err := col[rowIdx].Add64(types.Decimal64(c))
				if err != nil {
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, decimal64Equal, cmpl)
			}
		}
	case types.T_decimal128:
		col := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
		cmpl := decimal128Greater
		if desc {
			cmpl = decimal128Less
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], decimal128Equal)
		} else {
			c := expr.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_Decimal128Val).Decimal128Val
			if sub {
				fol, err := col[rowIdx].Sub128(types.Decimal128{B0_63: uint64(c.A), B64_127: uint64(c.B)})
				if err != nil {
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, decimal128Equal, cmpl)
			} else {
				fol, err := col[rowIdx].Add128(types.Decimal128{B0_63: uint64(c.A), B64_127: uint64(c.B)})
				if err != nil {
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, decimal128Equal, cmpl)
			}
		}
	case types.T_date:
		col := vector.MustFixedColNoTypeCheck[types.Date](vec)
		cmpl := genericGreater[types.Date]
		if desc {
			cmpl = genericLess[types.Date]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[types.Date])
		} else {
			diff := expr.Expr.(*plan.Expr_List).List.List[0].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			unit := expr.Expr.(*plan.Expr_List).List.List[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			if sub {
				fol, err := doDateSub(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, false, diff, desc), nil
					}
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, genericEqual[types.Date], cmpl)
			} else {
				fol, err := doDateAdd(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, true, diff, desc), nil
					}
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, genericEqual[types.Date], cmpl)
			}
		}
	case types.T_datetime:
		col := vector.MustFixedColNoTypeCheck[types.Datetime](vec)
		cmpl := genericGreater[types.Datetime]
		if desc {
			cmpl = genericLess[types.Datetime]
		}
		i := start
		for ; i < end; i++ {
			if !vec.GetNulls().Contains(uint64(i)) {
				break
			}
		}
		for j := start; j < i; j++ {
			col[j] = col[i]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[types.Datetime])
		} else {
			diff := expr.Expr.(*plan.Expr_List).List.List[0].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			unit := expr.Expr.(*plan.Expr_List).List.List[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			if sub {
				fol, err := doDatetimeSub(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, false, diff, desc), nil
					}
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, genericEqual[types.Datetime], cmpl)
			} else {
				fol, err := doDatetimeAdd(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, true, diff, desc), nil
					}
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, genericEqual[types.Datetime], cmpl)
			}
		}
	case types.T_time:
		col := vector.MustFixedColNoTypeCheck[types.Time](vec)
		cmpl := genericGreater[types.Time]
		if desc {
			cmpl = genericLess[types.Time]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[types.Time])
		} else {
			diff := expr.Expr.(*plan.Expr_List).List.List[0].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			unit := expr.Expr.(*plan.Expr_List).List.List[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			if sub {
				fol, err := doTimeSub(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, false, diff, desc), nil
					}
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, genericEqual[types.Time], cmpl)
			} else {
				fol, err := doTimeAdd(col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, true, diff, desc), nil
					}
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, genericEqual[types.Time], cmpl)
			}
		}
	case types.T_timestamp:
		col := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)
		cmpl := genericGreater[types.Timestamp]
		if desc {
			cmpl = genericLess[types.Timestamp]
		}
		if expr == nil {
			right = genericSearchEqualRight(rowIdx, end-1, col, col[rowIdx], genericEqual[types.Timestamp])
		} else {
			diff := expr.Expr.(*plan.Expr_List).List.List[0].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			unit := expr.Expr.(*plan.Expr_List).List.List[1].Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_I64Val).I64Val
			if sub {
				fol, err := doTimestampSub(loc, col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, false, diff, desc), nil
					}
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, genericEqual[types.Timestamp], cmpl)
			} else {
				fol, err := doTimestampAdd(loc, col[rowIdx], diff, unit)
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrOutOfRange) {
						return temporalRangeIntervalOverflowBoundary(start, end, true, diff, desc), nil
					}
					return right, err
				}
				right = genericSearchRight(start, end-1, col, fol, genericEqual[types.Timestamp], cmpl)
			}
		}
	default:
		return right, moerr.NewInternalErrorNoCtxf("unsupported type %v for RANGE frame in window function", vec.GetType().Oid)
	}
	// genericSearchRight returns high in [start-1, end-1]. When all values > target,
	// high = start-1, so right+1 = start (correct exclusive upper bound).
	return right + 1, nil
}

type unsignedRangeInteger interface {
	~uint8 | ~uint16 | ~uint32 | ~uint64
}

// unsignedRangeBound computes a finite RANGE search key without allowing
// unsigned arithmetic to wrap into the opposite end of the type domain.
// aboveDomain distinguishes addition overflow from subtraction underflow.
func unsignedRangeBound[T unsignedRangeInteger](value, offset T, subtract bool) (bound T, aboveDomain bool, ok bool) {
	if subtract {
		if value < offset {
			return 0, false, false
		}
		return value - offset, false, true
	}
	if value > ^T(0)-offset {
		return 0, true, false
	}
	return value + offset, false, true
}

func uint64RangeBound(value, offset uint64, subtract bool) (bound uint64, aboveDomain bool, ok bool) {
	return unsignedRangeBound(value, offset, subtract)
}

type signedRangeInteger interface {
	~int8 | ~int16 | ~int32 | ~int64
}

// signedRangeOffset accepts both the widened literal emitted for narrow
// signed keys and literals from plans produced before RANGE bounds used the
// int64 arithmetic domain.
func signedRangeOffsetValue(expr *plan.Expr) (int64, error) {
	lit, ok := expr.Expr.(*plan.Expr_Lit)
	if !ok || lit.Lit == nil {
		return 0, moerr.NewInternalErrorNoCtx("invalid signed RANGE bound literal")
	}
	switch value := lit.Lit.Value.(type) {
	case *plan.Literal_I8Val:
		return int64(value.I8Val), nil
	case *plan.Literal_I16Val:
		return int64(value.I16Val), nil
	case *plan.Literal_I32Val:
		return int64(value.I32Val), nil
	case *plan.Literal_I64Val:
		return value.I64Val, nil
	default:
		return 0, moerr.NewInternalErrorNoCtxf("unsupported signed RANGE bound literal %T", lit.Lit.Value)
	}
}

// signedRangeBound computes a finite RANGE search key without allowing signed
// arithmetic to wrap into the opposite end of the type domain. aboveDomain
// distinguishes overflow above the maximum from underflow below the minimum.
func signedRangeBound[T signedRangeInteger](value, offset T, subtract bool) (bound T, aboveDomain bool, ok bool) {
	if subtract {
		bound = value - offset
		if (offset > 0 && bound > value) || (offset < 0 && bound < value) {
			return 0, offset < 0, false
		}
		return bound, false, true
	}

	bound = value + offset
	if (offset > 0 && bound < value) || (offset < 0 && bound > value) {
		return 0, offset > 0, false
	}
	return bound, false, true
}

// signedNarrowRangeBound computes in int64 and only returns a narrow value
// after proving it belongs to the physical ORDER BY type's domain.
func signedNarrowRangeBound(value, offset, minValue, maxValue int64, subtract bool) (int64, bool, bool) {
	bound, aboveDomain, ok := signedRangeBound(value, offset, subtract)
	if !ok {
		return 0, aboveDomain, false
	}
	if bound < minValue {
		return 0, false, false
	}
	if bound > maxValue {
		return 0, true, false
	}
	return bound, false, true
}

// outOfDomainRangeBoundary maps a conceptual search key outside a numeric type
// domain to its insertion boundary in the current SQL sort direction.
func outOfDomainRangeBoundary(start, end int, aboveDomain, desc bool) int {
	if aboveDomain != desc {
		return end
	}
	return start
}

// temporalRangeOverflowBoundary maps a temporal search key outside the type
// domain to the insertion point it would have if that key were representable.
// A key above the domain sorts after every ASC value and before every DESC
// value; a key below the domain does the opposite.
func temporalRangeOverflowBoundary(start, end int, aboveDomain, desc bool) int {
	if aboveDomain != desc {
		return end
	}
	return start
}

// temporalRangeIntervalOverflowBoundary derives the side of a temporal-domain
// overflow from the effective signed arithmetic. A negative interval reverses
// the operation, so add/sub alone cannot identify the insertion point.
func temporalRangeIntervalOverflowBoundary(start, end int, add bool, diff int64, desc bool) int {
	aboveDomain := add
	if diff < 0 {
		aboveDomain = !aboveDomain
	}
	return temporalRangeOverflowBoundary(start, end, aboveDomain, desc)
}

// checkedMicrosecondArithmetic performs signed microsecond arithmetic without
// allowing an int64 wrap to masquerade as an in-domain temporal value.
func checkedMicrosecondArithmetic(start, diff int64, subtract bool) (int64, bool) {
	if subtract {
		if (diff > 0 && start < math.MinInt64+diff) || (diff < 0 && start > math.MaxInt64+diff) {
			return 0, false
		}
		return start - diff, true
	}
	if (diff > 0 && start > math.MaxInt64-diff) || (diff < 0 && start < math.MinInt64-diff) {
		return 0, false
	}
	return start + diff, true
}

// temporalRangeFixedUnitMicros gives the conversion factor for fixed offsets.
// Calendar units have no fixed microsecond conversion.
func temporalRangeFixedUnitMicros(unit types.IntervalType) int64 {
	switch unit {
	case types.MicroSecond:
		return 1
	case types.Second:
		return types.MicroSecsPerSec
	case types.Minute:
		return types.MicroSecsPerSec * types.SecsPerMinute
	case types.Hour:
		return types.MicroSecsPerSec * types.SecsPerHour
	case types.Day:
		return types.MicroSecsPerSec * types.SecsPerDay
	case types.Week:
		return types.MicroSecsPerSec * types.SecsPerWeek
	default:
		return 0
	}
}

// temporalRangeIntervalConversionOK prevents accepted fixed-unit offsets from
// wrapping while AddInterval converts them to microseconds.
func temporalRangeIntervalConversionOK(diff int64, unit types.IntervalType) bool {
	multiplier := temporalRangeFixedUnitMicros(unit)
	return multiplier == 0 || (diff <= math.MaxInt64/multiplier && diff >= math.MinInt64/multiplier)
}

// MySQL can compare temporary year-zero frame bounds even though MatrixOne
// dates start at year one. A positive subtraction beyond that extra year
// produces NULL, so the current row has an empty frame.
func temporalPrecedingOutsideMySQLDomain(civil types.Datetime, diff int64, unit types.IntervalType) bool {
	if diff <= 0 {
		return false
	}
	if civil == types.ZeroDatetime {
		// Subtracting a positive interval from a stored all-zero date yields NULL.
		return true
	}
	if multiplier := temporalRangeFixedUnitMicros(unit); multiplier != 0 {
		const yearZeroMicros = 366 * types.SecsPerDay * types.MicroSecsPerSec
		return diff > (int64(civil)+yearZeroMicros)/multiplier
	}

	var monthsPerUnit int64
	switch unit {
	case types.Month, types.Year_Month:
		monthsPerUnit = 1
	case types.Quarter:
		monthsPerUnit = 3
	case types.Year:
		monthsPerUnit = 12
	default:
		return false
	}
	year, month, _, _ := civil.ToDate().Calendar(true)
	months := 12*int64(year) + int64(month) - 1
	return diff > months/monthsPerUnit
}

// temporalRangeCalendarIntervalInDomain evaluates calendar arithmetic in the
// wide representation used by AddDateTime before that function narrows the
// result year to int32. A wrapped year is a valid-looking but incorrect RANGE
// search key, so calendar bounds outside the temporal domain must follow the
// same out-of-domain path as fixed-duration bounds.
func temporalRangeCalendarIntervalInDomain(start types.Datetime, diff int64, unit types.IntervalType, subtract bool) bool {
	if subtract {
		if diff == math.MinInt64 {
			return false
		}
		diff = -diff
	}

	year, month, _, _ := start.ToDate().Calendar(true)
	boundaryYear := int64(year)
	boundaryMonth := int64(month)
	var yearDelta, monthDelta int64
	switch unit {
	case types.Month, types.Year_Month:
		yearDelta = diff / 12
		monthDelta = diff % 12
	case types.Quarter:
		if diff > math.MaxInt64/3 || diff < math.MinInt64/3 {
			return false
		}
		months := diff * 3
		yearDelta = months / 12
		monthDelta = months % 12
	case types.Year:
		yearDelta = diff
	default:
		return true
	}
	if (yearDelta > 0 && boundaryYear > math.MaxInt64-yearDelta) ||
		(yearDelta < 0 && boundaryYear < math.MinInt64-yearDelta) {
		return false
	}
	boundaryYear += yearDelta
	boundaryMonth += monthDelta

	if boundaryMonth <= 0 {
		boundaryYear--
	} else if boundaryMonth > 12 {
		boundaryYear++
	}
	return boundaryYear >= int64(types.MinDatetimeYear) && boundaryYear <= int64(types.MaxDatetimeYear)
}

func checkedTimeMicrosecondInterval(start types.Time, diff int64, subtract bool) (types.Time, bool) {
	result, ok := checkedMicrosecondArithmetic(int64(start), diff, subtract)
	if !ok {
		return 0, false
	}
	return types.Time(result).AddInterval(0, types.MicroSecond)
}

func doDateAdd(start types.Date, diff int64, unit int64) (types.Date, error) {
	err := types.JudgeIntervalNumOverflow(diff, types.IntervalType(unit))
	if err != nil {
		return 0, err
	}
	if !temporalRangeIntervalConversionOK(diff, types.IntervalType(unit)) {
		return 0, moerr.NewOutOfRangeNoCtx("date", "")
	}
	if !temporalRangeCalendarIntervalInDomain(start.ToDatetime(), diff, types.IntervalType(unit), false) {
		return 0, moerr.NewOutOfRangeNoCtx("date", "")
	}
	dt, success := start.ToDatetime().AddInterval(diff, types.IntervalType(unit), types.DateType)
	if success {
		return dt.ToDate(), nil
	} else {
		return 0, moerr.NewOutOfRangeNoCtx("date", "")
	}
}

func doTimeAdd(start types.Time, diff int64, unit int64) (types.Time, error) {
	err := types.JudgeIntervalNumOverflow(diff, types.IntervalType(unit))
	if err != nil {
		return 0, err
	}
	if !temporalRangeIntervalConversionOK(diff, types.IntervalType(unit)) {
		return 0, moerr.NewOutOfRangeNoCtx("time", "")
	}
	if types.IntervalType(unit) == types.MicroSecond {
		t, ok := checkedTimeMicrosecondInterval(start, diff, false)
		if !ok {
			return 0, moerr.NewOutOfRangeNoCtx("time", "")
		}
		return t, nil
	}
	t, success := start.AddInterval(diff, types.IntervalType(unit))
	if success {
		return t, nil
	} else {
		return 0, moerr.NewOutOfRangeNoCtx("time", "")
	}
}

func doDatetimeAdd(start types.Datetime, diff int64, unit int64) (types.Datetime, error) {
	err := types.JudgeIntervalNumOverflow(diff, types.IntervalType(unit))
	if err != nil {
		return 0, err
	}
	if !temporalRangeIntervalConversionOK(diff, types.IntervalType(unit)) {
		return 0, moerr.NewOutOfRangeNoCtx("datetime", "")
	}
	if !temporalRangeCalendarIntervalInDomain(start, diff, types.IntervalType(unit), false) {
		return 0, moerr.NewOutOfRangeNoCtx("datetime", "")
	}
	dt, success := start.AddInterval(diff, types.IntervalType(unit), types.DateTimeType)
	if success {
		return dt, nil
	} else {
		return 0, moerr.NewOutOfRangeNoCtx("datetime", "")
	}
}

func doTimestampAdd(loc *time.Location, start types.Timestamp, diff int64, unit int64) (types.Timestamp, error) {
	err := types.JudgeIntervalNumOverflow(diff, types.IntervalType(unit))
	if err != nil {
		return 0, err
	}
	if !temporalRangeIntervalConversionOK(diff, types.IntervalType(unit)) {
		return 0, moerr.NewOutOfRangeNoCtx("timestamp", "")
	}
	if !temporalRangeCalendarIntervalInDomain(start.ToDatetime(loc), diff, types.IntervalType(unit), false) {
		return 0, moerr.NewOutOfRangeNoCtx("timestamp", "")
	}
	dt, success := start.ToDatetime(loc).AddInterval(diff, types.IntervalType(unit), types.DateTimeType)
	if success {
		return timestampRangeBoundary(dt, loc), nil
	} else {
		return 0, moerr.NewOutOfRangeNoCtx("timestamp", "")
	}
}

func genericSearchLeft[T any](low, high int, nums []T, target T, equal func(a, b T) bool, greater func(a, b T) bool) int {
	for low <= high {
		mid := low + (high-low)/2
		if equal(nums[mid], target) {
			high = mid - 1
		} else if greater(nums[mid], target) {
			high = mid - 1
		} else {
			low = mid + 1
		}
	}
	return low
}

func genericSearchRight[T any](low, high int, nums []T, target T, equal func(a, b T) bool, greater func(a, b T) bool) int {
	for low <= high {
		mid := low + (high-low)/2
		if equal(nums[mid], target) {
			low = mid + 1
		} else if greater(nums[mid], target) {
			high = mid - 1
		} else {
			low = mid + 1
		}
	}
	return high
}

func genericSearchEqualRight[T any](low, high int, nums []T, target T, equal func(a, b T) bool) int {
	i := low + 1
	for ; i <= high; i++ {
		if !equal(nums[i], target) {
			break
		}
	}
	return i - 1
}

func genericEqual[T types.OrderedT](a, b T) bool {
	return a == b
}

func genericGreater[T types.OrderedT](a, b T) bool {
	return a > b
}

func genericLess[T types.OrderedT](a, b T) bool {
	return a < b
}

// The RANGE binary searches operate on vectors sorted with the SQL ORDER BY
// relation. Native float comparisons do not provide the peer/equality and
// boundary behavior required for NaNs, so keep the search predicates aligned
// with the sort relation for both directions.
func float32OrderEqual(a, b float32) bool {
	return types.Float32OrderAscCompare(a, b) == 0
}

func float32OrderAscGreater(a, b float32) bool {
	return types.Float32OrderAscCompare(a, b) > 0
}

func float32OrderDescGreater(a, b float32) bool {
	return types.Float32OrderDescCompare(a, b) > 0
}

func float64OrderEqual(a, b float64) bool {
	return types.Float64OrderAscCompare(a, b) == 0
}

func float64OrderAscGreater(a, b float64) bool {
	return types.Float64OrderAscCompare(a, b) > 0
}

func float64OrderDescGreater(a, b float64) bool {
	return types.Float64OrderDescCompare(a, b) > 0
}

func decimal64Equal(a, b types.Decimal64) bool {
	return a.Compare(b) == 0
}

func decimal64Greater(a, b types.Decimal64) bool {
	return a.Compare(b) == 1
}

func decimal64Less(a, b types.Decimal64) bool {
	return a.Compare(b) == -1
}

// searchDecimal256Range returns an insertion boundary in [start,end]. Arithmetic
// overflow is outside the physical coefficient domain, not a wrapped search key.
func searchDecimal256Range(start, end, rowIdx int, vec *vector.Vector, expr *plan.Expr, add, desc, right bool) (int, error) {
	col := vector.MustFixedColNoTypeCheck[types.Decimal256](vec)
	boundary := col[rowIdx]
	if expr != nil {
		typ := vec.GetType()
		offset, err := decimal256RangeOffset(expr, plan.Type{
			Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale,
		})
		if err != nil {
			return 0, err
		}
		if add {
			boundary, err = boundary.Add256(offset)
		} else {
			boundary, err = boundary.Sub256(offset)
		}
		if err != nil {
			return outOfDomainRangeBoundary(start, end, add, desc), nil
		}
	}
	greater := decimal256Greater
	if desc {
		greater = decimal256Less
	}
	if right {
		if expr == nil {
			return genericSearchEqualRight(rowIdx, end-1, col, boundary, decimal256Equal) + 1, nil
		}
		return genericSearchRight(start, end-1, col, boundary, decimal256Equal, greater) + 1, nil
	}
	return genericSearchLeft(start, end-1, col, boundary, decimal256Equal, greater), nil
}

func decimal256Equal(a, b types.Decimal256) bool   { return a.Compare(b) == 0 }
func decimal256Greater(a, b types.Decimal256) bool { return a.Compare(b) > 0 }
func decimal256Less(a, b types.Decimal256) bool    { return a.Compare(b) < 0 }

func decimal128Equal(a, b types.Decimal128) bool {
	return a.Compare(b) == 0
}

func decimal128Greater(a, b types.Decimal128) bool {
	return a.Compare(b) == 1
}

func decimal128Less(a, b types.Decimal128) bool {
	return a.Compare(b) == -1
}
