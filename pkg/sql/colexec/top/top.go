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
	"container/heap"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/spillutil"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/topsites"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const opName = "top"

const (
	topResidentRecoveryTarget = uint64(evalSpillChunkBytes / 2)
	topRecoveryMinimum        = uint64(topSpillWriteBufferSize * 2)
	topSpillRowReferenceSize  = uint64(32)
)

func topRecoveryAdd(left, right uint64) uint64 {
	if right > math.MaxUint64-left {
		return math.MaxUint64
	}
	return left + right
}

func topRecoveryMul(left, right uint64) uint64 {
	if left != 0 && right > math.MaxUint64/left {
		return math.MaxUint64
	}
	return left * right
}

// topSpillRecoveryTarget is the bounded resident state needed to choose and
// later reload winners: order keys, one int64 selector, and one row reference
// per winner, including replacement overlap. Large limits may exceed the
// ordinary in-memory window, so cap the up-front floor and let spill keep the
// remaining payload on disk.
func topSpillRecoveryTarget(limit uint64, fs []*plan.OrderBySpec) uint64 {
	width := uint64(8) + topSpillRowReferenceSize
	for _, spec := range fs {
		if spec == nil || spec.Expr == nil {
			continue
		}
		size := spec.Expr.Typ.Id
		typeSize := types.T(size).TypeLen()
		if typeSize <= 0 {
			typeSize = types.VarlenaSize
		}
		width = topRecoveryAdd(width, uint64(typeSize)+1)
	}
	target := topRecoveryMul(topRecoveryMul(limit, width), 2)
	target = max(target, topRecoveryMinimum)
	return min(target, topResidentRecoveryTarget)
}

func (ctr *container) recoveryTargetShare(target uint64) uint64 {
	if ctr == nil || ctr.budget == nil {
		return target
	}
	workers := max(1, system.GoMaxProcs())
	share := ctr.budget.Snapshot().Cap / uint64(workers)
	if share == 0 {
		share = ctr.budget.Snapshot().Cap
	}
	return min(target, share)
}

func (top *Top) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": top([")
	for i, f := range top.Fs {
		if i > 0 {
			buf.WriteString(", ")
		}
		buf.WriteString(f.String())
	}
	fmt.Fprintf(buf, "], %v)", top.Limit)
}

func (top *Top) OpType() vm.OpType {
	return vm.Top
}

func growTopSlice[T any](
	values []T,
	length int,
	proc *process.Process,
	allocation *spillutil.SpillAllocationAccount,
	site mpool.AllocationSite,
) ([]T, error) {
	if length < len(values) || proc == nil {
		return values, mpool.ErrAllocationAccountInvalid
	}
	if length <= cap(values) {
		return values[:length], nil
	}
	if allocation != nil {
		grown, err := spillutil.GrowAccountedSlice(
			values,
			length,
			proc.Mp(),
			allocation,
			site,
		)
		if err != nil {
			// Callers assign the returned slice back to its owning field. Failed
			// growth leaves the old allocation live and owned until Reset/Free.
			return values, err
		}
		return grown, nil
	}
	values = slices.Grow(values, length-len(values))
	return values[:length], nil
}

func (top *Top) Prepare(proc *process.Process) (err error) {
	if top.OpAnalyzer == nil {
		top.OpAnalyzer = process.NewAnalyzer(top.GetIdx(), top.IsFirst, top.IsLast, "top")
	} else {
		top.OpAnalyzer.Reset()
	}

	if top.ctr.allocationAccount != nil {
		top.ctr.budget, err = proc.GetExecutionResourceBudget()
		if err != nil {
			return err
		}
		if err = top.ctr.installRecoveryCapacity(); err != nil {
			return err
		}
	}

	if err = top.ctr.ensureBufMP(proc); err != nil {
		return err
	}
	if err = top.ctr.allocationViews(top.ctr.bufMP); err != nil {
		return err
	}
	// limit executor
	if top.ctr.limitExecutor == nil {
		top.ctr.limitExecutor, err = colexec.NewExpressionExecutorWithAllocation(
			proc,
			top.Limit,
			top.ctr.expressionAllocation,
		)
		if err != nil {
			return err
		}
	}
	vec, err := top.ctr.limitExecutor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		return err
	}
	top.ctr.limit = vector.MustFixedColWithTypeCheck[uint64](vec)[0]
	top.ctr.spilling = top.ctr.limit > topSpillThreshold
	if top.ctr.limit > 0 && top.ctr.recoveryCapacity != nil {
		target := min(topResidentRecoveryTarget,
			topRecoveryMul(top.ctr.residentWindow(), 2))
		if top.ctr.spilling {
			target = topSpillRecoveryTarget(top.ctr.limit, top.Fs)
		}
		target = top.ctr.recoveryTargetShare(target)
		if err = top.ctr.ensureRecoveryCapacity(target); err != nil {
			if !errors.Is(err, process.ErrExecutionResourceAdmission) {
				return err
			}
			if top.ctr.spilling {
				// A large LIMIT does not require the full spill floor when the
				// actual input is small. Start resident with the minimum floor;
				// the build path remains bounded by live memory admission.
				top.ctr.spilling = false
				target = topRecoveryMinimum
			} else {
				// A small LIMIT whose resident overlap cannot be admitted uses
				// the existing bounded key and row-reference spill path.
				top.ctr.spilling = true
				target = topSpillRecoveryTarget(top.ctr.limit, top.Fs)
			}
			if err = top.ctr.ensureRecoveryCapacity(top.ctr.recoveryTargetShare(target)); err != nil {
				return err
			}
		}
	}

	initialSelections := int(min(top.ctr.limit, uint64(1024)))
	if initialSelections > 0 {
		top.ctr.sels, err = growTopSlice(
			top.ctr.sels,
			initialSelections,
			proc,
			top.ctr.spillAllocation,
			topsites.TopSelections,
		)
		if err != nil {
			return err
		}
		top.ctr.sels = top.ctr.sels[:0]
	}
	top.ctr.poses = make([]int32, 0, len(top.Fs))

	if len(top.ctr.executorsForOrderColumn) != len(top.Fs) {
		top.ctr.executorsForOrderColumn = make([]colexec.ExpressionExecutor, len(top.Fs))
		for i := range top.ctr.executorsForOrderColumn {
			top.ctr.executorsForOrderColumn[i], err = colexec.NewExpressionExecutorWithAllocation(
				proc,
				top.Fs[i].Expr,
				top.ctr.expressionAllocation,
			)
			if err != nil {
				return err
			}
		}
	}

	typ := top.Fs[0].Expr.Typ
	if top.TopValueTag > 0 {
		top.ctr.desc = top.Fs[0].Flag&plan.OrderBySpec_DESC != 0
		top.ctr.topValueZM = objectio.NewZM(types.T(typ.Id), typ.Scale)
	}

	// OrderedOutput is a topology contract, not a storage policy. Both eval
	// paths produce sorted rows; build selects resident or spill from actual
	// input and resource admission.
	return nil
}

func (top *Top) Call(
	proc *process.Process,
) (vm.CallResult, error) {
	analyzer := top.OpAnalyzer

	if top.ctr.limit == 0 {
		result := vm.NewCallResult()
		result.Status = vm.ExecStop
		return result, nil
	}

	if top.ctr.state == vm.Build {
		for {
			result, err := vm.ChildrenCall(top.GetChildren(0), proc, analyzer)
			if err != nil {
				return result, err
			}
			bat := result.Batch

			if bat == nil {
				// The child may cancel the process while returning EOF, after this
				// Top invocation has passed vm.Exec's entry cancellation check.
				if err, canceled := vm.CancelCheck(proc); canceled {
					return vm.CancelResult, err
				}
				top.ctr.state = vm.Eval
				break
			}
			if bat.IsEmpty() {
				continue
			}

			//because ctr.build will change input batch(append new Vector)
			if top.ctr.buildBat == nil {
				top.ctr.n = len(bat.Vecs)
				top.ctr.buildBat = batch.NewWithSize(top.ctr.n)
			} else {
				top.ctr.buildBat.Vecs = top.ctr.buildBat.Vecs[:len(bat.Vecs)]
			}
			top.ctr.buildBat.Recursive = bat.Recursive
			top.ctr.buildBat.ShuffleIDX = bat.ShuffleIDX
			if len(bat.ExtraBuf()) > 0 {
				return result, moerr.NewInternalError(proc.Ctx, "top build should not have extra buffers")
			}
			copy(top.ctr.buildBat.Vecs, bat.Vecs)
			top.ctr.buildBat.SetRowCount(bat.RowCount())

			err = top.ctr.build(top, top.ctr.buildBat, proc, analyzer)
			if err != nil {
				if _, canceled := vm.CancelCheck(proc); canceled {
					return vm.CancelResult, err
				}
				return result, hashbuild.TerminalBudgetErrorForOperator(
					proc.Ctx, "top", err)
			}
			if top.TopValueTag > 0 && top.updateTopValueZM() {
				message.SendMessage(message.TopValueMessage{TopValueZM: top.ctr.topValueZM, Tag: top.TopValueTag}, proc.GetMessageBoard())
			}
		}
	}

	result := vm.NewCallResult()
	if top.ctr.state == vm.Eval {
		if top.ctr.bat == nil && !top.ctr.spillOrdered {
			top.ctr.state = vm.End
			return result, nil
		}
		done, err := top.ctr.eval(top.ctr.limit, top.ctr.n, proc, &result)
		if err != nil {
			return result, hashbuild.TerminalBudgetErrorForOperator(
				proc.Ctx, "top", err)
		}
		if err = top.ctr.trimRecoveryCapacity(); err != nil {
			return result, hashbuild.TerminalBudgetErrorForOperator(
				proc.Ctx, "top", err)
		}
		if done {
			top.ctr.state = vm.End
		}
		return result, nil
	}

	if top.ctr.state == vm.End {
		return vm.CancelResult, nil
	}

	panic("bug")
}

func (ctr *container) build(ap *Top, bat *batch.Batch, proc *process.Process, analyzer process.Analyzer) error {
	ctr.poses = ctr.poses[:0]
	for i := range ap.Fs {
		vec, err := ctr.executorsForOrderColumn[i].Eval(proc, []*batch.Batch{bat}, nil)
		if err != nil {
			return err
		}
		// A column expression may return a cached typed-NULL vector, so its
		// logical slot must come from the plan rather than pointer identity.
		if col := ap.Fs[i].Expr.GetCol(); col != nil {
			pos := int(col.ColPos)
			ctr.poses = append(ctr.poses, col.ColPos)
			bat.Vecs[pos] = vec
		} else {
			ctr.poses = append(ctr.poses, int32(len(bat.Vecs)))
			bat.Vecs = append(bat.Vecs, vec)
		}
	}

	if len(ctr.cmps) == 0 {
		// A large LIMIT is only an upper bound. Avoid setting up spill for a
		// batch smaller than its write buffer, or when spill cannot admit that
		// batch. Larger inputs can use the existing bulk spill path immediately.
		if ctr.limit > topSpillThreshold && ctr.spilling && ctr.budget != nil {
			size := bat.Size()
			if size < topSpillWriteBufferSize {
				ctr.spilling = false
			} else {
				disk, fds, err := ctr.budget.AvailableSpillResources()
				if err != nil {
					return err
				}
				if fds == 0 || disk < topRecoveryAdd(uint64(size), topSpillWriteBufferSize) {
					ctr.spilling = false
				}
			}
		}
		// Types can prove the fixed-width fast path. Everything else uses
		// actual winner-byte admission, not unconditional full-input spilling.
		if !ctr.spilling {
			window := uint64(evalSpillChunkBytes / 4)
			if ctr.limit > topSpillThreshold {
				var err error
				window, err = ctr.budgetedResidentWindow()
				if err != nil {
					return err
				}
			}
			ctr.boundedResident = !ctr.fixedResidentFits(bat, window)
		}
		if ctr.bat == nil {
			// The retained rows are created with, and grown through, the
			// retained pool.
			retainedMP, err := ctr.retainedMP(proc)
			if err != nil {
				return err
			}
			ctr.batMP = retainedMP
			if ctr.spilling {
				ctr.bat = batch.NewWithSize(len(ctr.poses))
				for idx, pos := range ctr.poses {
					ctr.bat.Vecs[idx] = vector.NewVec(*bat.Vecs[pos].GetType(), retainedMP)
				}
			} else {
				ctr.bat = batch.NewWithSize(len(bat.Vecs))
				for i, vec := range bat.Vecs {
					ctr.bat.Vecs[i] = vector.NewVec(*vec.GetType(), retainedMP)
				}
			}
		}

		if ctr.spilling {
			ctr.batPoses = keyPositions(len(ctr.poses))
		} else {
			ctr.batPoses = slices.Clone(ctr.poses)
		}
		for i, pos := range ctr.poses {
			desc, nullsLast := colexec.OrderFlags(ap.Fs[i].Flag)
			cmp, err := vector.NewSQLCompare(*bat.Vecs[pos].GetType(), desc, nullsLast)
			if err != nil {
				return err
			}
			ctr.cmps = append(ctr.cmps, cmp)
		}
		ctr.setRetainedKeys()
	} else if ctr.limit > topSpillThreshold && !ctr.spilling && !ctr.boundedResident && ctr.budget != nil {
		// The fixed-width proof used the budget at the first batch. Refresh it
		// before processing another batch, since other operators can consume
		// that headroom while this Top is running.
		ctr.residentBytes = topRecoveryAdd(uint64(ctr.bat.Size()), topRecoveryMul(uint64(len(ctr.sels)), 8))
		window, err := ctr.budgetedResidentWindow()
		if err != nil {
			return err
		}
		ctr.boundedResident = !ctr.fixedResidentFits(bat, window)
	}
	ctr.setInputKeys(bat)
	ctr.setComparatorStart(bat)

	start, err := ctr.verifiedBatchSuffix(bat, proc)
	if err != nil {
		return err
	}
	if ctr.spilling {
		return ctr.processBatchSpillFrom(ap.ctr.limit, bat, start, proc, analyzer)
	}
	if ctr.boundedResident {
		return ctr.processBatchResident(bat, start, proc, analyzer)
	}
	return ctr.processBatch(ap.ctr.limit, bat, start, proc)
}

func (ctr *container) fixedResidentFits(bat *batch.Batch, window uint64) bool {
	if ctr.limit > 0 {
		window /= ctr.limit
	}
	if ctr.limit > topSpillThreshold {
		// Each retained row also owns one int64 selection.
		if window < 8 {
			return false
		}
		window -= 8
	}
	for _, vec := range bat.Vecs {
		size := vec.GetType().TypeSize()
		if size <= 0 || !vec.GetType().Oid.IsFixedLen() || uint64(size)+1 > window {
			return false
		}
		window -= uint64(size) + 1
	}
	return true
}

// keyPositions are the batch columns of n ORDER BY keys when the batch holds
// exactly the keys.
func keyPositions(n int) []int32 {
	poses := make([]int32, n)
	for i := range poses {
		poses[i] = int32(i)
	}
	return poses
}

// setComparatorStart proves which leading ORDER BY comparisons are zero for
// every row in bat and every retained row. A constant vector proves only this
// batch; comparison with retained row zero extends the proof to the retained
// rows covered by earlier passes. cmpsStart never grows after rows are retained,
// and a later non-constant or different batch shortens it before any row
// comparison. Keep the last comparator, including when every key is constant.
// JSON and array equality need not be transitive, so row zero cannot represent
// their retained rows.
func (ctr *container) setComparatorStart(bat *batch.Batch) {
	limit := max(0, len(ctr.cmps)-1)
	retainedRows := 0
	if ctr.bat != nil {
		retainedRows = ctr.bat.RowCount()
	}
	if retainedRows > 0 {
		limit = min(limit, ctr.cmpsStart)
	}

	start := 0
	for start < limit {
		vec := bat.Vecs[ctr.poses[start]]
		oid := vec.GetType().Oid
		if !vec.IsConst() || oid.IsArray() || oid == types.T_json {
			break
		}
		if retainedRows > 0 && ctr.cmps[start](
			ctr.inputKeys[start], 0, ctr.retainedKeys[start], 0,
		) != 0 {
			break
		}
		start++
	}
	ctr.cmpsStart = start
}

// verifiedBatchSuffix discards a prefix only after proving the whole batch is
// ordered opposite to the query. Every discarded row then has at least limit
// rows in the suffix that compare no worse. The input remains in its original
// order, including when the resident path later migrates to spill.
func (ctr *container) verifiedBatchSuffix(bat *batch.Batch, proc *process.Process) (int, error) {
	rows := bat.RowCount()
	if ctr.limit == 0 || ctr.limit >= uint64(rows) {
		return 0, nil
	}
	for _, pos := range ctr.poses {
		vec := bat.Vecs[pos]
		// Float-array and JSON numeric comparisons are not transitive for all
		// values. Keep these keys on the ordinary path.
		if vec.GetType().Oid.IsArray() || vec.GetType().Oid == types.T_json {
			return 0, nil
		}
	}
	// Avoid a verification pass when the sample shows no progress beyond the
	// first limit rows. This only selects the ordinary path; later rows may
	// still improve the heap and must be processed there.
	middle := rows / 2
	if uint64(middle) < ctr.limit ||
		ctr.compareInputRows(int64(middle), int64(ctr.limit-1)) >= 0 ||
		ctr.compareInputRows(int64(rows-1), int64(middle)) > 0 {
		return 0, nil
	}
	if err, canceled := vm.CancelCheck(proc); canceled {
		return 0, err
	}
	for row := 1; row < rows; row++ {
		if row%evalSpillChunkSize == 0 {
			if err, canceled := vm.CancelCheck(proc); canceled {
				return 0, err
			}
		}
		if ctr.compareInputRows(int64(row-1), int64(row)) < 0 {
			return 0, nil
		}
	}
	return rows - int(ctr.limit), nil
}

func (ctr *container) residentWindow() uint64 {
	window := uint64(evalSpillChunkBytes / 4)
	if ctr.residentByteLimit != 0 {
		window = min(window, ctr.residentByteLimit)
	}
	return min(window, uint64(mpool.MaxAllocationSize()/8))
}

// budgetedResidentWindow limits growth using the same query, CN, and account
// budgets that admit the physical allocations. Leave room for vector growth,
// compaction, and migration; each actual allocation still uses live admission.
func (ctr *container) budgetedResidentWindow() (uint64, error) {
	window := ctr.residentWindow()
	if ctr.limit <= topSpillThreshold {
		return window, nil
	}
	available, err := ctr.availableRecoveryMemory()
	if err != nil {
		return 0, err
	}
	return min(window, topRecoveryAdd(ctr.residentBytes, available)/4), nil
}

func (ctr *container) availableRecoveryMemory() (uint64, error) {
	if ctr.budget == nil || ctr.allocationAccount == nil || ctr.recoveryCapacity == nil {
		return math.MaxUint64, nil
	}
	available, err := ctr.budget.AvailableMemory()
	if err != nil {
		return 0, err
	}
	capacity, borrowed := ctr.recoveryCapacity.Snapshot()
	account := ctr.allocationAccount.Snapshot()
	if borrowed > capacity || account.Used > account.Limit {
		return 0, mpool.ErrAllocationAccountInvariant
	}
	available = min(topRecoveryAdd(available, capacity-borrowed), account.Limit-account.Used)
	return available, nil
}

// growResidentWindow admits overlap capacity only when spill resources cannot
// hold the current data. The larger target amortizes growth; if it cannot be
// admitted, try only what the next row requires.
func (ctr *container) growResidentWindow(window, required, spillBytes uint64) (uint64, error) {
	if ctr.limit <= topSpillThreshold || ctr.budget == nil || ctr.recoveryCapacity == nil ||
		ctr.allocationAccount == nil || required > ctr.residentWindow() {
		return window, nil
	}
	disk, fds, err := ctr.budget.AvailableSpillResources()
	if err != nil {
		return 0, err
	}
	if fds > 0 && disk >= spillBytes {
		return window, nil
	}
	_, borrowed := ctr.recoveryCapacity.Snapshot()
	account := ctr.allocationAccount.Snapshot()
	if account.Used > account.Limit {
		return 0, mpool.ErrAllocationAccountInvariant
	}
	available := account.Limit - account.Used
	targetWindow := min(ctr.residentWindow(), max(required, topRecoveryMul(window, 2)))
	for {
		overlap := topRecoveryMul(targetWindow, 2)
		if overlap <= available {
			err := ctr.ensureRecoveryCapacity(topRecoveryAdd(borrowed, overlap))
			if err == nil {
				return targetWindow, nil
			}
			if !errors.Is(err, process.ErrExecutionResourceAdmission) {
				return 0, err
			}
		}
		if targetWindow == required {
			return window, nil
		}
		targetWindow = required
	}
}

// shouldCompactResident bounds the copying work by the replacement history
// that compaction discards. The pending row must fit after compaction, and the
// live rows must be at most twice the estimated discarded history.
func shouldCompactResident(resident, live, pending, window uint64) bool {
	if live > resident || live > window || pending > window-live {
		return false
	}
	return resident-live >= live/2+live%2
}

// compactResident preserves row positions (and hence the heap). Admit the new
// allocation while the old one is still owned, and publish only after all
// columns have copied successfully. UnionBatch copies live varlen values only.
func (ctr *container) compactResident(proc *process.Process) error {
	retainedMP, err := ctr.retainedMP(proc)
	if err != nil {
		return err
	}
	next := batch.NewWithSize(len(ctr.bat.Vecs))
	defer func() {
		if next != nil {
			next.Clean(retainedMP)
		}
	}()
	for i, vec := range ctr.bat.Vecs {
		next.Vecs[i] = vector.NewVec(*vec.GetType(), retainedMP)
	}
	for i := range next.Vecs {
		if err := next.Vecs[i].UnionBatch(ctr.bat.Vecs[i], 0, ctr.bat.RowCount(), nil, retainedMP); err != nil {
			return err
		}
	}
	next.SetRowCount(ctr.bat.RowCount())
	ctr.bat.Clean(ctr.batPool(proc))
	ctr.bat, next = next, nil
	ctr.batMP = retainedMP
	ctr.setRetainedKeys()
	return nil
}

// startResidentSpill transfers only surviving rows. The pending input row has
// not been mutated or consumed, so the caller resumes it exactly once. On any
// failure the query aborts and Reset/Free still owns all published resources.
func (ctr *container) startResidentSpill(proc *process.Process, analyzer process.Analyzer) error {
	retainedMP, err := ctr.retainedMP(proc)
	if err != nil {
		return err
	}
	keys := batch.NewWithSize(len(ctr.poses))
	defer func() {
		if keys != nil {
			keys.Clean(retainedMP)
		}
	}()
	for i, pos := range ctr.poses {
		keys.Vecs[i] = vector.NewVec(*ctr.bat.Vecs[pos].GetType(), retainedMP)
	}
	rows := ctr.bat.RowCount()
	if rows > 0 {
		record, err := ctr.spillBatch(ctr.bat, 0, proc, analyzer)
		if err != nil {
			return err
		}
		ctr.rowRefs, err = growTopSlice(ctr.rowRefs, rows, proc, ctr.spillAllocation, topsites.TopRowReferences)
		if err != nil {
			return err
		}
		for i, pos := range ctr.poses {
			if err := keys.Vecs[i].UnionBatch(ctr.bat.Vecs[pos], 0, rows, nil, retainedMP); err != nil {
				return err
			}
		}
		for i := range rows {
			width, err := spillOutputRowBytes(ctr.bat, ctr.n, i)
			if err != nil {
				return err
			}
			ctr.rowRefs[i] = rowRef{offset: record.offset, size: record.size, rowIdx: int64(i), outputBytes: width}
		}
	}
	keys.SetRowCount(rows)
	ctr.bat.Clean(ctr.batPool(proc))
	ctr.bat, keys = keys, nil
	ctr.batMP = retainedMP
	ctr.batPoses = keyPositions(len(ctr.poses))
	ctr.setRetainedKeys()
	ctr.spilling = true
	ctr.residentBytes = 0
	return nil
}

func (ctr *container) processBatchResident(bat *batch.Batch, start int, proc *process.Process, analyzer process.Analyzer) error {
	retainedMP, err := ctr.retainedMP(proc)
	if err != nil {
		return err
	}
	window, err := ctr.budgetedResidentWindow()
	if err != nil {
		return err
	}
	full := uint64(len(ctr.sels)) == ctr.limit
	for row := start; row < bat.RowCount(); row++ {
		if full {
			// Reject contiguous losers with only the comparison hot path. Keep
			// cancellation outside that loop but bound each scan segment.
			if err, canceled := vm.CancelCheck(proc); canceled {
				return err
			}
			end := min(row+evalSpillChunkSize, bat.RowCount())
			for row < end && ctr.compareInput(int64(row), ctr.sels[0]) >= 0 {
				row++
			}
			if row == end {
				row-- // the outer loop advances to the next unchecked row
				continue
			}
		}
		if err, canceled := vm.CancelCheck(proc); canceled {
			return err
		}
		width, err := spillOutputRowBytes(bat, len(bat.Vecs), row)
		if err != nil {
			return err
		}
		if ctr.limit > topSpillThreshold {
			width = topRecoveryAdd(width, 8)
		}
		if width > window || ctr.residentBytes > window-width {
			live := ctr.residentBytes
			if full {
				live = 0
				for i := 0; i < ctr.bat.RowCount(); i++ {
					n, err := spillOutputRowBytes(ctr.bat, len(ctr.bat.Vecs), i)
					if err != nil {
						return err
					}
					if ctr.limit > topSpillThreshold {
						n = topRecoveryAdd(n, 8)
					}
					live += n
				}
			}
			compacted := false
			if shouldCompactResident(ctr.residentBytes, live, width, window) {
				if err := ctr.compactResident(proc); err != nil {
					if !mpool.IsRetryableAllocationCapacity(err) {
						return err
					}
					// The old batch is still owned; try growth or spill below.
				} else {
					ctr.residentBytes = live
					compacted = true
				}
			}
			if !compacted {
				required := topRecoveryAdd(ctr.residentBytes, width)
				window, err = ctr.growResidentWindow(window, required, topRecoveryAdd(live, width))
				if err != nil {
					return err
				}
				if required > window {
					if err := ctr.startResidentSpill(proc, analyzer); err != nil {
						return err
					}
					return ctr.processBatchSpillFrom(ctr.limit, bat, row, proc, analyzer)
				}
			}
		}
		if !full {
			position := len(ctr.sels)
			ctr.sels, err = growTopSlice(ctr.sels, position+1, proc, ctr.spillAllocation, topsites.TopSelections)
			if err != nil {
				return err
			}
			for i, vec := range ctr.bat.Vecs {
				if err := vec.UnionOne(bat.Vecs[i], int64(row), retainedMP); err != nil {
					return err
				}
			}
			ctr.sels[position] = int64(position)
			ctr.bat.AddRowCount(1)
			if uint64(len(ctr.sels)) == ctr.limit {
				heap.Init(ctr)
				full = true
			}
		} else {
			for i, vec := range ctr.bat.Vecs {
				if err := vec.Copy(bat.Vecs[i], ctr.sels[0], int64(row), retainedMP); err != nil {
					return err
				}
			}
			heap.Fix(ctr, 0)
		}
		ctr.residentBytes += width
	}
	return nil
}

func (ctr *container) processBatch(limit uint64, bat *batch.Batch, start int, proc *process.Process) error {
	retainedMP, err := ctr.retainedMP(proc)
	if err != nil {
		return err
	}
	rowCount := bat.RowCount()
	processCount := colexec.TopRowsToFill(limit, len(ctr.sels), rowCount-start)

	if processCount > 0 {
		if processCount > math.MaxInt-len(ctr.sels) {
			return moerr.NewInvalidInputNoCtx("top selection count exceeds platform limit")
		}
		baseSel := int64(len(ctr.sels))
		var err error
		ctr.sels, err = growTopSlice(
			ctr.sels,
			len(ctr.sels)+processCount,
			proc,
			ctr.spillAllocation,
			topsites.TopSelections,
		)
		if err != nil {
			return err
		}
		for j, vec := range ctr.bat.Vecs {
			if err := vec.UnionBatch(
				bat.Vecs[j],
				int64(start),
				processCount,
				nil,
				retainedMP,
			); err != nil {
				return err
			}
		}
		for i := range processCount {
			ctr.sels[int(baseSel)+i] = baseSel + int64(i)
		}
		ctr.bat.AddRowCount(processCount)

		if uint64(len(ctr.sels)) == limit {
			heap.Init(ctr)
		}
	}

	if start+processCount == rowCount {
		return nil
	}

	// bat is still have items
	for i, j := start+processCount, rowCount; i < j; i++ {
		rowIdx := int64(i)
		if ctr.compareInput(rowIdx, ctr.sels[0]) < 0 {
			for i, vec := range ctr.bat.Vecs {
				if err := vec.Copy(bat.Vecs[i], ctr.sels[0], rowIdx, retainedMP); err != nil {
					return err
				}
			}
			heap.Fix(ctr, 0)
		}
	}
	return nil
}

const topSpillWriteBufferSize = 64 << 10

func (ctr *container) ensureSpillWriter(proc *process.Process) error {
	if ctr.spillWriter != nil {
		return nil
	}
	if proc == nil || ctr.spillFile != nil || ctr.spillFDToken != nil ||
		ctr.spillDiskToken != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	if ctr.allocationAccount != nil && ctr.budget == nil {
		return mpool.ErrAllocationAccountInvariant
	}
	spillFS, err := proc.GetSpillFileService()
	if err != nil {
		return err
	}

	var fdToken *process.ExecutionSpillFDReservation
	var diskToken *process.ExecutionSpillDiskReservation
	if ctr.budget != nil {
		fdToken, err = ctr.budget.ReserveSpillFD(1)
		if err != nil {
			return err
		}
		diskToken, err = ctr.budget.ReserveSpillDisk(0)
		if err != nil {
			fdToken.Release()
			return err
		}
	}
	file, err := spillFS.CreateAndRemoveFile(
		proc.Ctx,
		fmt.Sprintf("top_%s", uuid.NewString()),
	)
	if err != nil {
		if diskToken != nil {
			diskToken.Release()
		}
		if fdToken != nil {
			fdToken.Release()
		}
		return err
	}
	writer, err := spillutil.NewAccountedWriter(
		proc.Ctx,
		proc.Mp(),
		ctr.allocationAccount,
		mpool.AllocationOwnerTop,
		topsites.TopSpillWriteBuffer,
		spillutil.NewDiskReservationWriter(file, diskToken),
		topSpillWriteBufferSize,
	)
	if err != nil {
		_ = file.Close()
		if diskToken != nil {
			diskToken.Release()
		}
		if fdToken != nil {
			fdToken.Release()
		}
		return err
	}
	ctr.spillFile = file
	ctr.spillWriter = writer
	ctr.spillFDToken = fdToken
	ctr.spillDiskToken = diskToken
	return nil
}

func (ctr *container) flushSpillWriter() error {
	if ctr.spillWriter == nil {
		return nil
	}
	writer := ctr.spillWriter
	ctr.spillWriter = nil
	if err := writer.Flush(); err != nil {
		writer.Free()
		return err
	}
	writer.Free()
	return nil
}

func (ctr *container) spillBatch(
	bat *batch.Batch,
	start int,
	proc *process.Process,
	analyzer process.Analyzer,
) (spillRecordRef, error) {
	if err, canceled := vm.CancelCheck(proc); canceled {
		return spillRecordRef{}, err
	}
	if bat == nil || ctr.n < 0 || ctr.n > len(bat.Vecs) {
		return spillRecordRef{}, moerr.NewInvalidInputNoCtx("invalid top spill batch")
	}
	if len(bat.ExtraBuf()) != 0 {
		return spillRecordRef{}, moerr.NewInvalidInputNoCtx("top spill batch has extra buffers")
	}

	// Serialize only original columns. The appended order expressions are
	// retained in the bounded key batch and never duplicated on disk.
	var origBat batch.Batch
	origBat.Vecs = bat.Vecs[:ctr.n]
	origBat.Recursive = bat.Recursive
	origBat.ShuffleIDX = bat.ShuffleIDX
	origBat.SetRowCount(bat.RowCount())
	writeBat := &origBat
	if start != 0 || bat == ctr.bat {
		// Retained winners may have dead payloads; an input suffix must not
		// write the prefix that was already transferred. The window is only
		// borrowed for this synchronous write.
		window, err := origBat.Window(start, origBat.RowCount())
		if err != nil {
			return spillRecordRef{}, err
		}
		defer window.FreeWindow()
		window.Recursive = origBat.Recursive
		window.ShuffleIDX = origBat.ShuffleIDX
		writeBat = window
	}
	payloadSize, err := writeBat.MarshalBinarySize()
	if err != nil {
		return spillRecordRef{}, err
	}
	if payloadSize <= 0 || uint64(payloadSize) > math.MaxInt64 ||
		ctr.spillOffset > math.MaxInt64-int64(payloadSize) {
		return spillRecordRef{}, moerr.NewInvalidInputNoCtx("top spill payload exceeds format")
	}
	if err = ctr.ensureSpillWriter(proc); err != nil {
		return spillRecordRef{}, err
	}
	if err, canceled := vm.CancelCheck(proc); canceled {
		return spillRecordRef{}, err
	}
	offset := ctr.spillOffset
	if err = writeBat.MarshalBinaryTo(ctr.spillWriter); err != nil {
		return spillRecordRef{}, err
	}
	ctr.spillOffset += int64(payloadSize)
	if err, canceled := vm.CancelCheck(proc); canceled {
		return spillRecordRef{}, err
	}
	if analyzer != nil {
		analyzer.Spill(int64(payloadSize))
		analyzer.SpillRows(int64(writeBat.RowCount()))
	}
	return spillRecordRef{offset: offset, size: int64(payloadSize)}, nil
}

func (ctr *container) processBatchSpillFrom(limit uint64, bat *batch.Batch, start int, proc *process.Process, analyzer process.Analyzer) error {
	// A complete loser batch must not create a spill file or consume disk.
	var record spillRecordRef
	recordStart := start
	retainedMP, err := ctr.retainedMP(proc)
	if err != nil {
		return err
	}

	rowCount := bat.RowCount()
	processCount := colexec.TopRowsToFill(limit, len(ctr.sels), rowCount-start)

	if processCount > 0 {
		record, err = ctr.spillBatch(bat, start, proc, analyzer)
		if err != nil {
			return err
		}
		if processCount > math.MaxInt-len(ctr.sels) {
			return moerr.NewInvalidInputNoCtx("top selection count exceeds platform limit")
		}
		baseSel := len(ctr.sels)
		newLength := baseSel + processCount
		ctr.sels, err = growTopSlice(
			ctr.sels,
			newLength,
			proc,
			ctr.spillAllocation,
			topsites.TopSelections,
		)
		if err != nil {
			return err
		}
		ctr.rowRefs, err = growTopSlice(
			ctr.rowRefs,
			newLength,
			proc,
			ctr.spillAllocation,
			topsites.TopRowReferences,
		)
		if err != nil {
			return err
		}
		for idx, pos := range ctr.poses {
			if err := ctr.bat.Vecs[idx].UnionBatch(
				bat.Vecs[pos],
				int64(start),
				processCount,
				nil,
				retainedMP,
			); err != nil {
				return err
			}
		}
		for i := range processCount {
			outputBytes, err := spillOutputRowBytes(bat, ctr.n, start+i)
			if err != nil {
				return err
			}
			position := baseSel + i
			ctr.sels[position] = int64(position)
			ctr.rowRefs[position] = rowRef{
				offset:      record.offset,
				size:        record.size,
				rowIdx:      int64(i),
				outputBytes: outputBytes,
			}
		}
		ctr.bat.AddRowCount(processCount)

		if uint64(len(ctr.sels)) == limit {
			heap.Init(ctr)
		}
	}

	if start+processCount == rowCount {
		return nil
	}

	// heap is full, compare and replace
	for i, j := start+processCount, rowCount; i < j; i++ {
		rowIdx := int64(i)
		if ctr.compareInput(rowIdx, ctr.sels[0]) < 0 {
			if record.size == 0 {
				// Nothing before the first replacement needs a disk reference.
				recordStart = i
				record, err = ctr.spillBatch(bat, recordStart, proc, analyzer)
				if err != nil {
					return err
				}
			}
			outputBytes, err := spillOutputRowBytes(bat, ctr.n, i)
			if err != nil {
				return err
			}
			for idx, vec := range ctr.bat.Vecs {
				if err := vec.Copy(bat.Vecs[ctr.poses[idx]], ctr.sels[0], rowIdx, retainedMP); err != nil {
					return err
				}
			}
			ctr.rowRefs[ctr.sels[0]] = rowRef{
				offset:      record.offset,
				size:        record.size,
				rowIdx:      int64(i - recordStart),
				outputBytes: outputBytes,
			}
			heap.Fix(ctr, 0)
		}
	}
	return nil
}

func spillOutputRowBytes(bat *batch.Batch, columnCount, row int) (uint64, error) {
	if bat == nil || columnCount < 0 || columnCount > len(bat.Vecs) ||
		row < 0 || row >= bat.RowCount() {
		return 0, moerr.NewInternalErrorNoCtx("invalid top spill output row")
	}
	var total uint64
	for col := 0; col < columnCount; col++ {
		vec := bat.Vecs[col]
		if vec == nil || vec.GetType() == nil {
			return 0, moerr.NewInternalErrorNoCtx("invalid top spill output vector")
		}
		rowBytes := uint64(vec.GetType().TypeSize())
		if vec.GetType().IsVarlen() && !vec.IsNull(uint64(row)) {
			rowBytes += uint64(len(vec.GetBytesAt(row)))
		}
		if rowBytes > math.MaxUint64-total {
			return 0, moerr.NewInvalidInputNoCtx("top spill output row size overflows")
		}
		total += rowBytes
	}
	return total, nil
}

func (ctr *container) eval(limit uint64, n int, proc *process.Process, result *vm.CallResult) (bool, error) {
	if ctr.spilling {
		return ctr.evalSpill(limit, n, proc, result)
	}
	err := ctr.evalInMemory(limit, n, proc, result)
	return true, err
}

func (ctr *container) evalInMemory(limit uint64, n int, proc *process.Process, result *vm.CallResult) error {
	if uint64(len(ctr.sels)) < limit {
		heap.Init(ctr)
	}
	ordered := ctr.sels[:len(ctr.sels)]
	for range len(ordered) {
		heap.Pop(ctr)
	}
	ctr.sels = ordered
	retainedMP, err := ctr.retainedMP(proc)
	if err != nil {
		return err
	}
	if err := ctr.bat.Permute(ctr.sels, retainedMP); err != nil {
		return err
	}
	ctr.releaseSelectionState(proc)
	for i := n; i < len(ctr.bat.Vecs); i++ {
		ctr.bat.Vecs[i].Free(ctr.batPool(proc))
	}
	ctr.bat.Vecs = ctr.bat.Vecs[:n]
	result.Batch = ctr.bat
	return nil
}

const (
	evalSpillChunkSize  = 8192
	evalSpillChunkBytes = 64 * mpool.MB
)

func (ctr *container) nextSpillOutputChunkEnd(start int) (int, error) {
	if start < 0 || start >= len(ctr.sels) {
		return start, moerr.NewInternalErrorNoCtx("invalid top spill output cursor")
	}
	byteLimit := uint64(evalSpillChunkBytes)
	if ctr.evalSpillOutputBytes != 0 {
		byteLimit = ctr.evalSpillOutputBytes
	}
	available, err := ctr.availableRecoveryMemory()
	if err != nil {
		return start, err
	}
	byteLimit = min(byteLimit, available/4)
	// Leave growth/overlap slack under the actual allocator ceiling as well as
	// the ordinary logical output window. A single oversized row still gets the
	// existing resource/representation error instead of splitting a SQL row.
	byteLimit = min(byteLimit, uint64(mpool.MaxAllocationSize()/4))
	endLimit := min(start+evalSpillChunkSize, len(ctr.sels))
	end := start
	var outputBytes uint64
	for end < endLimit {
		selection := ctr.sels[end]
		if selection < 0 || selection >= int64(len(ctr.rowRefs)) {
			return start, moerr.NewInternalErrorNoCtx("invalid top spill row reference")
		}
		rowBytes := ctr.rowRefs[selection].outputBytes
		if rowBytes > math.MaxUint64-outputBytes {
			return start, moerr.NewInvalidInputNoCtx("top spill output batch size overflows")
		}
		// One individually valid row must make progress even when it is larger
		// than the normal batch budget. Subsequent rows wait for the next call.
		if end > start && outputBytes+rowBytes > byteLimit {
			break
		}
		outputBytes += rowBytes
		end++
		if outputBytes >= byteLimit {
			break
		}
	}
	return end, nil
}

func (ctr *container) evalSpill(limit uint64, n int, proc *process.Process, result *vm.CallResult) (bool, error) {
	if err, canceled := vm.CancelCheck(proc); canceled {
		return false, err
	}
	if err := ctr.flushSpillWriter(); err != nil {
		return false, err
	}

	// First call: flush all published records, then reuse the heap's own
	// backing as the final ascending selection order. heap.Pop stores each
	// removed root in the vacated suffix, so no second data-scaled slice is
	// needed for ordered references.
	if !ctr.spillOrdered {
		if uint64(len(ctr.sels)) < limit {
			heap.Init(ctr)
		}
		ordered := ctr.sels[:len(ctr.sels)]
		for i := range len(ordered) {
			if i%evalSpillChunkSize == 0 {
				if err, canceled := vm.CancelCheck(proc); canceled {
					return false, err
				}
			}
			heap.Pop(ctr)
		}
		ctr.sels = ordered
		ctr.spillOrdered = true
		ctr.evalCursor = 0
		if ctr.bat != nil {
			ctr.bat.Clean(ctr.batPool(proc))
			ctr.bat = nil
		}
	}

	// Free previous chunk's output batch.
	if ctr.spillOutBat != nil {
		ctr.spillOutBat.Clean(ctr.spillOutPool(proc))
		ctr.spillOutBat = nil
	}

	if ctr.evalCursor >= len(ctr.sels) {
		ctr.releaseSelectionState(proc)
		return true, ctr.closeSpillFile()
	}
	if ctr.spillFile == nil {
		return false, moerr.NewInternalErrorNoCtx("top spill file is unavailable")
	}

	chunkStart := ctr.evalCursor
	chunkEnd, err := ctr.nextSpillOutputChunkEnd(chunkStart)
	if err != nil {
		return false, err
	}
	chunkSize := chunkEnd - chunkStart

	type batchRow struct {
		chunkPos int
		rowIdx   int64
	}
	// The map and its value slices are bounded by evalSpillChunkSize,
	// independently of total input batch count.
	batchRows := make(map[spillRecordRef][]batchRow)
	for i, selection := range ctr.sels[chunkStart:chunkEnd] {
		if selection < 0 || selection >= int64(len(ctr.rowRefs)) {
			return false, moerr.NewInternalErrorNoCtx("invalid top spill row reference")
		}
		ref := ctr.rowRefs[selection]
		if ref.offset < 0 || ref.size <= 0 || ref.offset > ctr.spillOffset-ref.size {
			return false, moerr.NewInternalErrorNoCtx("invalid top spill record reference")
		}
		record := spillRecordRef{offset: ref.offset, size: ref.size}
		batchRows[record] = append(batchRows[record], batchRow{
			chunkPos: i,
			rowIdx:   ref.rowIdx,
		})
	}

	outputBat := batch.NewWithSize(n)
	outputTransferred := false
	// outPool is the pool the output vectors are created with.
	outPool := proc.Mp()
	defer func() {
		if !outputTransferred {
			outputBat.Clean(outPool)
		}
	}()

	reuseBat := batch.NewWithSize(0)
	decodedMP := proc.Mp()
	if ctr.spillAllocation != nil {
		var err error
		if decodedMP, err = ctr.spillAllocation.DecodedMP(proc.Mp()); err != nil {
			return false, err
		}
	}
	outputMP, err := ctr.outputMP(proc)
	if err != nil {
		return false, err
	}
	outPool = outputMP
	defer reuseBat.Clean(decodedMP)

	outputInitialized := false
	for record, rows := range batchRows {
		if err, canceled := vm.CancelCheck(proc); canceled {
			return false, err
		}
		reuseBat.CleanOnlyData()
		reader := io.NewSectionReader(ctr.spillFile, record.offset, record.size)
		if err := reuseBat.UnmarshalSizedFrom(
			reader,
			record.size,
			decodedMP,
		); err != nil {
			return false, err
		}
		if err := reuseBat.CheckLength(); err != nil {
			return false, moerr.NewInvalidInputNoCtx(
				"top spill vector length does not match row count",
			)
		}
		if len(reuseBat.Vecs) != n {
			return false, moerr.NewInternalErrorNoCtx("top spill column count mismatch")
		}

		if !outputInitialized {
			for i := 0; i < n; i++ {
				outputBat.Vecs[i] = vector.NewVec(*reuseBat.Vecs[i].GetType(), outputMP)
				if err := outputBat.Vecs[i].PreExtend(chunkSize, outputMP); err != nil {
					return false, err
				}
				if err := outputBat.Vecs[i].PreExtendNulls(chunkSize, outputMP); err != nil {
					return false, err
				}
				outputBat.Vecs[i].SetLength(chunkSize)
				// The output is capacity-reserved but no logical row has been
				// written yet. Marking the slots null makes Copy's row-level
				// provenance decision independent of the reserved length.
				outputBat.Vecs[i].SetAllNulls(chunkSize)
			}
			outputInitialized = true
		}

		for _, r := range rows {
			if r.rowIdx < 0 || r.rowIdx >= int64(reuseBat.RowCount()) {
				return false, moerr.NewInternalErrorNoCtx("top spill row index out of range")
			}
			for col := 0; col < n; col++ {
				if err := outputBat.Vecs[col].Copy(reuseBat.Vecs[col], int64(r.chunkPos), r.rowIdx, outputMP); err != nil {
					return false, err
				}
			}
		}
	}

	if err, canceled := vm.CancelCheck(proc); canceled {
		return false, err
	}
	outputBat.SetRowCount(chunkSize)
	ctr.evalCursor = chunkEnd
	done := ctr.evalCursor >= len(ctr.sels)
	if done {
		ctr.releaseSelectionState(proc)
		if err := ctr.closeSpillFile(); err != nil {
			return false, err
		}
	}
	ctr.spillOutBat = outputBat
	ctr.spillOutMP = outputMP
	outputTransferred = true
	result.Batch = outputBat
	return done, nil
}

func (ctr *container) releaseSelectionState(proc *process.Process) {
	if ctr.allocationAccount != nil && proc != nil {
		spillutil.FreeAccountedSlice(ctr.sels, proc.Mp())
		spillutil.FreeAccountedSlice(ctr.rowRefs, proc.Mp())
	}
	ctr.sels = nil
	ctr.rowRefs = nil
}

func (top *Top) updateTopValueZM() bool {
	v, ok := top.getTopValue()
	if !ok {
		return false
	}
	zm := top.ctr.topValueZM
	if !zm.IsInited() {
		index.UpdateZM(zm, v)
		return true
	}
	newZM := objectio.NewZM(zm.GetType(), zm.GetScale())
	index.UpdateZM(newZM, v)
	if top.ctr.desc && newZM.CompareMax(zm) > 0 {
		top.ctr.topValueZM = newZM
		return true
	}
	if !top.ctr.desc && newZM.CompareMin(zm) < 0 {
		top.ctr.topValueZM = newZM
		return true
	}
	return false
}

func (top *Top) getTopValue() ([]byte, bool) {
	// not enough items in the heap.
	if uint64(len(top.ctr.sels)) < top.ctr.limit {
		return nil, false
	}
	x := int(top.ctr.sels[0])
	ctr := &top.ctr
	vec := ctr.bat.Vecs[ctr.batPoses[0]]
	if vec.IsNull(uint64(x)) {
		// A NULL heap root has no comparable key, and its raw slot bytes
		// are not a pruning bound. Publish nothing and let every reader
		// fail open to the unpruned exact scan.
		return nil, false
	}
	oid := vec.GetType().Oid
	if !vector.SupportsAny(oid) {
		return nil, false
	}
	// the value's raw bytes: a copy for a fixed-size type, the vector's
	// bytes for a varlena one
	return vector.RawFromValue(oid, vector.GetAny(vec, x, false)), true
}
