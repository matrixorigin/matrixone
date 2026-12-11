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

package odkuoverlay

import (
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type updateOutcome uint8

const (
	updateUnchanged updateOutcome = iota
	updateChanged
	updateRejected
)

func (o updateOutcome) affectedRows(countFoundRows bool) uint64 {
	if o == updateChanged {
		return 2
	}
	if o == updateUnchanged && countFoundRows {
		return 1
	}
	return 0
}

func (op *OdkuOverlay) Prepare(proc *process.Process) error {
	if op.OpAnalyzer == nil {
		op.OpAnalyzer = process.NewAnalyzer(op.GetIdx(), op.IsFirst, op.IsLast, opName)
	} else {
		op.OpAnalyzer.Reset()
	}
	if op.Ctx == nil || op.Ctx.BaseTableDef == nil {
		return moerr.NewInternalError(proc.Ctx, "odku overlay missing context")
	}

	mp, err := op.stateMP(proc)
	if err != nil {
		return err
	}
	op.ctr.retainedMP = mp

	if op.Reader != nil {
		op.ctr.reader = op.Reader
	} else {
		op.ctr.reader, err = NewEngineTableReader(op.Engine, op.Ctx, op.TxnOffset)
		if err != nil {
			return err
		}
	}

	// Build base non-rowid column types (0..M-1).
	nonRowIDCount := len(op.Ctx.BaseTableDef.Cols) - 1
	baseTypes := make([]types.Type, nonRowIDCount)
	for i := 0; i < nonRowIDCount; i++ {
		baseTypes[i], err = types.TypeFromPlan(op.Ctx.BaseTableDef.Cols[i].Typ)
		if err != nil {
			return err
		}
	}

	// Build output batch types matching Node_ODKU_OVERLAY.ProjectList layout.
	outLen := op.outputColumnCount()
	op.ctr.outTypes = make([]types.Type, outLen)
	for i := 0; i < nonRowIDCount; i++ {
		op.ctr.outTypes[i] = baseTypes[i]
	}
	rowIDTyp, err := types.TypeFromPlan(op.Ctx.BaseTableDef.Cols[op.Ctx.BaseRowidColPos].Typ)
	if err != nil {
		return err
	}
	op.ctr.outTypes[op.Ctx.OrigRowidOutCol] = rowIDTyp
	op.ctr.outTypes[op.Ctx.AffectedRowsWeightOutCol] = types.T_uint64.ToType()
	op.ctr.outTypes[op.Ctx.PhysicalChangedOutCol] = types.T_bool.ToType()
	for i, baseCol := range op.Ctx.OrigCaptureBaseCols {
		op.ctr.outTypes[op.Ctx.OrigCaptureOutCols[i]] = baseTypes[baseCol]
	}
	for _, u := range op.Ctx.UniqueIndexes {
		lookupPos := u.TableDef.Name2ColIndex[u.LookupColName]
		priPos := u.TableDef.Name2ColIndex[catalog.IndexTablePrimaryColName]
		uRowIDPos := u.TableDef.Name2ColIndex[catalog.Row_ID]
		lookupTyp, tErr := types.TypeFromPlan(u.TableDef.Cols[lookupPos].Typ)
		if tErr != nil {
			return tErr
		}
		priTyp, tErr := types.TypeFromPlan(u.TableDef.Cols[priPos].Typ)
		if tErr != nil {
			return tErr
		}
		op.ctr.outTypes[u.InsIdxKeyOutCol] = lookupTyp
		op.ctr.outTypes[u.InsIdxPriOutCol] = priTyp
		if u.NeedsOldRowid {
			uRowIDTyp, tErr := types.TypeFromPlan(u.TableDef.Cols[uRowIDPos].Typ)
			if tErr != nil {
				return tErr
			}
			op.ctr.outTypes[u.OldIdxRowidOutCol] = uRowIDTyp
			op.ctr.outTypes[u.OldIdxDelKeyOutCol] = lookupTyp
		}
	}

	// Allocate owned single-row workBat once on retainedMP.
	if op.ctr.workBat == nil {
		op.ctr.workBatOwnedVecs = make([]*vector.Vector, nonRowIDCount)
		op.ctr.workBat = batch.NewWithSize(nonRowIDCount)
		for i, typ := range baseTypes {
			v := vector.NewVec(typ, mp)
			op.ctr.workBatOwnedVecs[i] = v
			op.ctr.workBat.Vecs[i] = v
		}
		op.ctr.workBat.SetRowCount(1)
	}

	if err := op.prepareExecutors(proc); err != nil {
		return err
	}

	op.ctr.store = newRowStore(mp, baseTypes, len(op.Ctx.UniqueIndexes))
	op.ctr.state = stateDrainInput
	op.ctr.curInBat = nil
	op.ctr.curRowIdx = 0
	op.ctr.updateSuspended = false
	op.ctr.pendingTargetSlot = -1
	op.ctr.emitSlotIdx = 0
	op.ctr.oldUKResolved = false
	op.ctr.odkuSummary = process.ODKUResultSummary{}
	return nil
}

func (op *OdkuOverlay) outputColumnCount() int {
	maxPos := int(op.Ctx.PhysicalChangedOutCol)
	if int(op.Ctx.OrigRowidOutCol) > maxPos {
		maxPos = int(op.Ctx.OrigRowidOutCol)
	}
	if int(op.Ctx.AffectedRowsWeightOutCol) > maxPos {
		maxPos = int(op.Ctx.AffectedRowsWeightOutCol)
	}
	for _, pos := range op.Ctx.OrigCaptureOutCols {
		if int(pos) > maxPos {
			maxPos = int(pos)
		}
	}
	for _, u := range op.Ctx.UniqueIndexes {
		for _, pos := range []int32{u.InsIdxKeyOutCol, u.InsIdxPriOutCol, u.OldIdxRowidOutCol, u.OldIdxDelKeyOutCol} {
			if int(pos) > maxPos {
				maxPos = int(pos)
			}
		}
	}
	return maxPos + 1
}

func (op *OdkuOverlay) prepareExecutors(proc *process.Process) error {
	var err error
	if !op.Ctx.IsFakePk {
		if op.ctr.inputPkExec == nil && op.Ctx.InputPkIdentityExpr != nil {
			op.ctr.inputPkExec, err = colexec.NewExpressionExecutor(proc, op.Ctx.InputPkIdentityExpr)
			if err != nil {
				return err
			}
		}
		if op.ctr.basePkExec == nil && op.Ctx.BasePkIdentityExpr != nil {
			op.ctr.basePkExec, err = colexec.NewExpressionExecutor(proc, op.Ctx.BasePkIdentityExpr)
			if err != nil {
				return err
			}
		}
	}
	if len(op.ctr.ukInputExecs) == 0 && len(op.Ctx.UniqueIndexes) > 0 {
		op.ctr.ukInputExecs = make([]colexec.ExpressionExecutor, len(op.Ctx.UniqueIndexes))
		op.ctr.ukCurrentExecs = make([]colexec.ExpressionExecutor, len(op.Ctx.UniqueIndexes))
		for i, u := range op.Ctx.UniqueIndexes {
			if u.InputKeyExpr != nil {
				op.ctr.ukInputExecs[i], err = colexec.NewExpressionExecutor(proc, u.InputKeyExpr)
				if err != nil {
					return err
				}
			}
			if u.CurrentKeyExpr != nil {
				op.ctr.ukCurrentExecs[i], err = colexec.NewExpressionExecutor(proc, u.CurrentKeyExpr)
				if err != nil {
					return err
				}
			}
		}
	}
	if op.UpdateExpressions == nil && len(op.ctr.updateExecs) == 0 && len(op.Ctx.UpdateColExprList) > 0 {
		op.ctr.updateExecs = make([]colexec.ExpressionExecutor, len(op.Ctx.UpdateColExprList))
		for i, expr := range op.Ctx.UpdateColExprList {
			op.ctr.updateExecs[i], err = colexec.NewExpressionExecutor(proc, expr)
			if err != nil {
				return err
			}
		}
	}
	if len(op.ctr.rowCheckExecs) == 0 && len(op.Ctx.UpdateRowChecks) > 0 {
		op.ctr.rowCheckExecs = make([]colexec.ExpressionExecutor, len(op.Ctx.UpdateRowChecks))
		for i, expr := range op.Ctx.UpdateRowChecks {
			op.ctr.rowCheckExecs[i], err = colexec.NewExpressionExecutor(proc, expr)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (op *OdkuOverlay) Reset(proc *process.Process, _ bool, _ error) {
	// Strict curInBat borrow discipline: never Clean a borrowed upstream batch.
	op.ctr.curInBat = nil
	op.ctr.curRowIdx = 0
	op.ctr.updateSuspended = false
	op.ctr.pendingTargetSlot = -1
	op.ctr.state = stateDrainInput
	op.ctr.emitSlotIdx = 0
	op.ctr.oldUKResolved = false
	op.ctr.odkuSummary = process.ODKUResultSummary{}

	// Restore immutable workBatOwnedVecs and release ALL retainedMP-owned
	// buffers on Reset so prepared statement reuse (Reset -> ClearAllocationAccount)
	// leaves zero live allocations on the statement AllocationAccount.
	op.restoreWorkBatOwnedVecs()

	mp := op.ctr.retainedMP
	if mp == nil && proc != nil {
		mp = proc.Mp()
	}
	if op.ctr.store != nil {
		op.ctr.store.free()
		op.ctr.store = nil
	}
	if op.ctr.workBat != nil {
		for i, v := range op.ctr.workBatOwnedVecs {
			if v != nil {
				v.Free(mp)
				op.ctr.workBatOwnedVecs[i] = nil
			}
		}
		op.ctr.workBatOwnedVecs = nil
		op.ctr.workBat = nil
	}
	if op.ctr.rbat != nil {
		op.ctr.rbat.Clean(mp)
		op.ctr.rbat = nil
	}
	for _, ex := range op.ctr.ukInputExecs {
		if ex != nil {
			ex.ResetForNextQuery()
		}
	}
	for _, ex := range op.ctr.ukCurrentExecs {
		if ex != nil {
			ex.ResetForNextQuery()
		}
	}
	for _, ex := range op.ctr.updateExecs {
		if ex != nil {
			ex.ResetForNextQuery()
		}
	}
	for _, ex := range op.ctr.rowCheckExecs {
		if ex != nil {
			ex.ResetForNextQuery()
		}
	}
	if op.ctr.inputPkExec != nil {
		op.ctr.inputPkExec.ResetForNextQuery()
	}
	if op.ctr.basePkExec != nil {
		op.ctr.basePkExec.ResetForNextQuery()
	}
}

func (op *OdkuOverlay) Free(proc *process.Process, pipelineFailed bool, err error) {
	op.Reset(proc, pipelineFailed, err)
	mp := op.ctr.retainedMP
	if mp == nil && proc != nil {
		mp = proc.Mp()
	}
	if op.ctr.inRowBat != nil {
		op.ctr.inRowBat.Clean(proc.Mp())
		op.ctr.inRowBat = nil
		op.ctr.inRowCfs = nil
	}
	if op.ctr.workBat != nil {
		op.restoreWorkBatOwnedVecs()
		for i, v := range op.ctr.workBatOwnedVecs {
			if v != nil {
				v.Free(mp)
				op.ctr.workBatOwnedVecs[i] = nil
			}
		}
		op.ctr.workBatOwnedVecs = nil
		op.ctr.workBat = nil
	}
	if op.ctr.rbat != nil {
		op.ctr.rbat.Clean(mp)
		op.ctr.rbat = nil
	}
	if op.ctr.inputPkExec != nil {
		op.ctr.inputPkExec.Free()
		op.ctr.inputPkExec = nil
	}
	if op.ctr.basePkExec != nil {
		op.ctr.basePkExec.Free()
		op.ctr.basePkExec = nil
	}
	for i, ex := range op.ctr.ukInputExecs {
		if ex != nil {
			ex.Free()
			op.ctr.ukInputExecs[i] = nil
		}
	}
	op.ctr.ukInputExecs = nil
	for i, ex := range op.ctr.ukCurrentExecs {
		if ex != nil {
			ex.Free()
			op.ctr.ukCurrentExecs[i] = nil
		}
	}
	op.ctr.ukCurrentExecs = nil
	for i, ex := range op.ctr.updateExecs {
		if ex != nil {
			ex.Free()
			op.ctr.updateExecs[i] = nil
		}
	}
	op.ctr.updateExecs = nil
	for i, ex := range op.ctr.rowCheckExecs {
		if ex != nil {
			ex.Free()
			op.ctr.rowCheckExecs[i] = nil
		}
	}
	op.ctr.rowCheckExecs = nil
	op.ctr.retainedMP = nil
	op.ctr.reader = nil
}

func (op *OdkuOverlay) restoreWorkBatOwnedVecs() {
	if op.ctr.workBat == nil || len(op.ctr.workBatOwnedVecs) == 0 {
		return
	}
	for i, v := range op.ctr.workBatOwnedVecs {
		if i < len(op.ctr.workBat.Vecs) {
			op.ctr.workBat.Vecs[i] = v
		}
	}
}

func (op *OdkuOverlay) Call(proc *process.Process) (vm.CallResult, error) {
	analyzer := op.OpAnalyzer
	result := vm.NewCallResult()

	for {
		switch op.ctr.state {
		case stateDrainInput:
			if err := proc.Ctx.Err(); err != nil {
				return vm.CancelResult, err
			}
			// While suspended on ExecYield, NEVER pull from upstream: curInBat is borrowed!
			if op.ctr.curInBat == nil {
				childRes, err := vm.ChildrenCall(op.GetChildren(0), proc, analyzer)
				if err != nil {
					return childRes, err
				}
				if childRes.Status == vm.ExecYield {
					return vm.CallResult{Status: vm.ExecYield}, nil
				}
				if childRes.Batch == nil {
					op.ctr.state = stateEmitRows
					continue
				}
				if childRes.Batch.IsEmpty() {
					continue
				}
				op.ctr.curInBat = childRes.Batch
				op.ctr.curRowIdx = 0
			}

			yielded, err := op.processCurrentInputBatch(proc)
			if err != nil {
				op.ctr.curInBat = nil
				return vm.CancelResult, err
			}
			if yielded {
				return vm.CallResult{Status: vm.ExecYield}, nil
			}
			// Finished consuming curInBat: release borrow without freeing.
			op.ctr.curInBat = nil
			op.ctr.curRowIdx = 0

		case stateEmitRows:
			if !op.ctr.oldUKResolved {
				if err := op.resolveOldUKRowIDs(proc); err != nil {
					return vm.CancelResult, err
				}
				op.ctr.oldUKResolved = true
			}
			bat, done, err := op.emitNextBatch(proc)
			if err != nil {
				return vm.CancelResult, err
			}
			if done {
				op.flushODKUResult(proc)
				op.ctr.state = stateDone
				result.Batch = nil
				result.Status = vm.ExecStop
				return result, nil
			}
			result.Batch = bat
			result.Status = vm.ExecNext
			return result, nil

		case stateDone:
			result.Batch = nil
			result.Status = vm.ExecStop
			return result, nil
		}
	}
}

func (op *OdkuOverlay) ensureInRowBat(proc *process.Process, src *batch.Batch) error {
	if op.ctr.inRowBat == nil {
		op.ctr.inRowBat, op.ctr.inRowCfs = colexec.NewJoinBatch(src, proc.Mp())
		return nil
	}
	if len(op.ctr.inRowBat.Vecs) != len(src.Vecs) {
		op.ctr.inRowBat.Clean(proc.Mp())
		op.ctr.inRowBat, op.ctr.inRowCfs = colexec.NewJoinBatch(src, proc.Mp())
	}
	return nil
}

func (op *OdkuOverlay) processCurrentInputBatch(proc *process.Process) (bool, error) {
	inBat := op.ctr.curInBat
	if err := op.ensureInRowBat(proc, inBat); err != nil {
		return false, err
	}

	rc := inBat.RowCount()
	for op.ctr.curRowIdx < rc {
		row := op.ctr.curRowIdx
		if !op.ctr.updateSuspended {
			if err := colexec.SetJoinBatchValues(op.ctr.inRowBat, inBat, int64(row), 1, op.ctr.inRowCfs); err != nil {
				return false, err
			}
			targetSlot, err := op.arbitrateInputRow(proc)
			if err != nil {
				return false, err
			}
			if targetSlot < 0 {
				if err := op.applyPureInsert(proc, inBat, row); err != nil {
					return false, err
				}
				op.ctr.curRowIdx++
				continue
			}
			op.ctr.pendingTargetSlot = targetSlot
		}

		yielded, err := op.applyUpdateAction(proc, inBat, row, op.ctr.pendingTargetSlot)
		if err != nil {
			op.ctr.updateSuspended = false
			op.ctr.pendingTargetSlot = -1
			return false, err
		}
		if yielded {
			op.ctr.updateSuspended = true
			return true, nil
		}
		op.ctr.updateSuspended = false
		op.ctr.pendingTargetSlot = -1
		op.ctr.curRowIdx++
	}
	return false, nil
}

// arbitrateInputRow resolves the single conflict target (INV-2: real PK first,
// then inputArbitrationUKs in tableDef.Indexes order). Returns -1 for pure INSERT.
func (op *OdkuOverlay) arbitrateInputRow(proc *process.Process) (int32, error) {
	rs := op.ctr.store

	// 1. Real primary key first (!isFakePK).
	if !op.Ctx.IsFakePk {
		pkVec, err := op.evalInputPK(proc)
		if err != nil {
			return -1, err
		}
		if pkCanonical, ok := canonicalKeyBytes(pkVec, 0); ok {
			if slot, exists := rs.pkOverlay[pkCanonical]; exists {
				return slot, nil
			}
			if _, missed := rs.pkMissCache[pkCanonical]; !missed {
				slot, found, err := op.loadBaseRowByPK(proc, pkVec, pkCanonical)
				if err != nil {
					return -1, err
				}
				if found {
					return slot, nil
				}
				rs.pkMissCache[pkCanonical] = struct{}{}
			}
		}
	}

	// 2. Input arbitration secondary UNIQUE indexes in tableDef.Indexes order.
	for u, idx := range op.Ctx.UniqueIndexes {
		if !idx.IsInputArbitration {
			continue
		}
		keyVec, err := op.ctr.ukInputExecs[u].Eval(proc, []*batch.Batch{op.ctr.inRowBat}, nil)
		if err != nil {
			return -1, err
		}
		ukCanonical, ok := canonicalKeyBytes(keyVec, 0)
		if !ok {
			continue // NULL never conflicts in SQL UNIQUE
		}
		if entry, exists := rs.ukOverlays[u][ukCanonical]; exists {
			if entry.kind == ukStateOccupied {
				return entry.slot, nil
			}
			// ukStateReleased: freed by an earlier UPDATE in this statement!
			continue
		}
		if _, missed := rs.ukMissCache[u][ukCanonical]; missed {
			continue
		}

		entries, err := op.ctr.reader.LookupUKByKey(
			proc.Ctx, proc, op.ctr.retainedMP, u, keyVec, ukCanonical, idx.PointLookupEligible,
		)
		if err != nil {
			return -1, err
		}
		if len(entries) == 0 {
			rs.ukMissCache[u][ukCanonical] = struct{}{}
			continue
		}
		freeEntries := func() {
			for i := range entries {
				entries[i].Free(op.ctr.retainedMP)
			}
		}
		if len(entries) > 1 {
			n := len(entries)
			freeEntries()
			return -1, moerr.NewInternalErrorf(proc.Ctx, "odku overlay unique index %s returned %d rows for key", idx.IndexName, n)
		}
		ownerPKVec := entries[0].OwnerPKVec
		ownerPKCanonical, ok := canonicalKeyBytes(ownerPKVec, 0)
		if !ok {
			freeEntries()
			return -1, moerr.NewInternalErrorf(proc.Ctx, "odku overlay unique index %s returned NULL owner pk", idx.IndexName)
		}
		// If this owner row is already in rowStore, its UK state is authoritative in ukOverlays[u];
		// if it had still owned ukCanonical, ukOverlays[u] would have had ukStateOccupied.
		if _, loaded := rs.pkOverlay[ownerPKCanonical]; loaded {
			freeEntries()
			continue
		}
		origUKRowID := entries[0].RowID
		slot, found, err := op.loadBaseRowByPK(proc, ownerPKVec, ownerPKCanonical)
		freeEntries()
		if err != nil {
			return -1, err
		}
		if !found {
			return -1, moerr.NewInternalErrorf(proc.Ctx, "odku overlay unique index %s points to missing base row", idx.IndexName)
		}
		// Cache the exact old UK row_id we just read to avoid an extra pre-emit lookup.
		rs.slots[slot].hasOrigUKRow[u] = true
		rs.slots[slot].origUKRowID[u] = origUKRowID
		return slot, nil
	}

	return -1, nil
}

func (op *OdkuOverlay) evalInputPK(proc *process.Process) (*vector.Vector, error) {
	if op.ctr.inputPkExec != nil {
		return op.ctr.inputPkExec.Eval(proc, []*batch.Batch{op.ctr.inRowBat}, nil)
	}
	if op.Ctx.InputPkCol != nil {
		return op.ctr.inRowBat.Vecs[op.Ctx.InputPkCol.ColPos], nil
	}
	return op.ctr.inRowBat.Vecs[op.Ctx.InputBaseCols[op.Ctx.BasePkColPos].ColPos], nil
}

func (op *OdkuOverlay) loadBaseRowByPK(
	proc *process.Process,
	pkVec *vector.Vector,
	pkCanonical string,
) (int32, bool, error) {
	rows, err := op.ctr.reader.LookupBaseByPK(
		proc.Ctx, proc, op.ctr.retainedMP, pkVec, pkCanonical, op.Ctx.BasePkPointLookupEligible,
	)
	if err != nil {
		return -1, false, err
	}
	if len(rows) == 0 {
		return -1, false, nil
	}
	defer func() {
		for i := range rows {
			rows[i].Free(op.ctr.retainedMP)
		}
	}()
	if len(rows) > 1 {
		return -1, false, moerr.NewInternalErrorf(proc.Ctx, "odku overlay base table returned %d rows for primary key", len(rows))
	}

	rs := op.ctr.store
	slot, err := rs.appendRow(rows[0].Values, 0, true, rows[0].RowID, pkCanonical, 0)
	if err != nil {
		return -1, false, err
	}
	rs.pkOverlay[pkCanonical] = slot

	// Populate initial maintained UK keys for this loaded base row.
	if err := rs.loadSlotIntoWorkBat(slot, op.ctr.workBat, op.ctr.workBatOwnedVecs); err != nil {
		return -1, false, err
	}
	for u := range op.Ctx.UniqueIndexes {
		keyVec, err := op.ctr.ukCurrentExecs[u].Eval(proc, []*batch.Batch{op.ctr.workBat}, nil)
		if err != nil {
			return -1, false, err
		}
		if ukCanonical, ok := canonicalKeyBytes(keyVec, 0); ok {
			if err := rs.setSlotInitialUK(slot, u, keyVec, 0, ukCanonical); err != nil {
				return -1, false, err
			}
		}
	}
	return slot, true, nil
}

func (op *OdkuOverlay) applyPureInsert(proc *process.Process, inBat *batch.Batch, row int) error {
	rs := op.ctr.store
	nonRowIDCount := len(op.Ctx.InputBaseCols)
	srcVecs := make([]*vector.Vector, nonRowIDCount)
	for i, ref := range op.Ctx.InputBaseCols {
		srcVecs[i] = op.ctr.inRowBat.Vecs[ref.ColPos]
	}

	var basePKCanonical string
	if !op.Ctx.IsFakePk {
		pkVec, err := op.evalInputPK(proc)
		if err != nil {
			return err
		}
		basePKCanonical, _ = canonicalKeyBytes(pkVec, 0)
	} else {
		basePKCanonical, _ = canonicalKeyBytes(srcVecs[op.Ctx.BasePkColPos], 0)
	}

	slot, err := rs.appendRow(srcVecs, 0, false, types.Rowid{}, basePKCanonical, 1)
	if err != nil {
		return err
	}
	if basePKCanonical != "" {
		rs.pkOverlay[basePKCanonical] = slot
		delete(rs.pkMissCache, basePKCanonical)
	}

	// Compute and publish all maintained unique keys for this newly inserted row.
	if err := rs.loadSlotIntoWorkBat(slot, op.ctr.workBat, op.ctr.workBatOwnedVecs); err != nil {
		return err
	}
	for u := range op.Ctx.UniqueIndexes {
		keyVec, err := op.ctr.ukCurrentExecs[u].Eval(proc, []*batch.Batch{op.ctr.workBat}, nil)
		if err != nil {
			return err
		}
		if ukCanonical, ok := canonicalKeyBytes(keyVec, 0); ok {
			if err := rs.setSlotNewInsertUK(slot, u, keyVec, 0, ukCanonical); err != nil {
				return err
			}
			delete(rs.ukMissCache[u], ukCanonical)
		}
	}

	op.recordODKUInsertAction(inBat, row)
	return nil
}

func (op *OdkuOverlay) applyUpdateAction(
	proc *process.Process,
	inBat *batch.Batch,
	row int,
	targetSlot int32,
) (bool, error) {
	rs := op.ctr.store
	if !op.ctr.updateSuspended {
		if err := rs.loadSlotIntoWorkBat(targetSlot, op.ctr.workBat, op.ctr.workBatOwnedVecs); err != nil {
			return false, err
		}
	}
	// Restore owned vectors unconditionally on every exit path (INV-3).
	defer op.restoreWorkBatOwnedVecs()

	if op.UpdateExpressions != nil {
		vals, err := op.UpdateExpressions(proc, op.ctr.workBat, op.ctr.inRowBat)
		if err != nil {
			return false, err
		}
		if vals == nil {
			// ExecYield: no partial state published; curInBat remains borrowed.
			return true, nil
		}
		if len(vals) != len(op.Ctx.UpdateColIdxList) {
			return false, moerr.NewInternalError(proc.Ctx, "odku overlay assignment result count mismatch")
		}
		for i, vec := range vals {
			op.ctr.workBat.Vecs[op.Ctx.UpdateColIdxList[i]] = vec
		}
	} else {
		for i, ex := range op.ctr.updateExecs {
			vec, err := ex.Eval(proc, []*batch.Batch{op.ctr.workBat, op.ctr.inRowBat}, nil)
			if err != nil {
				return false, err
			}
			op.ctr.workBat.Vecs[op.Ctx.UpdateColIdxList[i]] = vec
		}
	}

	// Enforce NOT NULL on updated columns (strict mode; IGNORE coercion already ran).
	if !op.Ctx.IsInsertIgnore {
		for _, colIdx := range op.Ctx.UpdateNotNullColIdxList {
			if op.ctr.workBat.Vecs[colIdx].IsNull(0) {
				colName := op.Ctx.BaseTableDef.Cols[colIdx].Name
				return false, moerr.NewBadNullError(proc.Ctx, colName)
			}
		}
	}

	// Determine whether any tracked non-auto-update column actually changed.
	changed := false
	for _, colIdx := range op.Ctx.UpdateCheckColIdxList {
		if !odkuValuesEqualAt(rs.curVecs[colIdx], int(targetSlot), op.ctr.workBat.Vecs[colIdx], 0) {
			changed = true
			break
		}
	}
	if !changed {
		// Unchanged (no-op) UPDATE: do not fire ON UPDATE columns or mutate rowStore.
		rs.slots[targetSlot].affectedRowsWeight += updateUnchanged.affectedRows(op.Ctx.CountFoundRows)
		op.recordODKUUpdateAction(inBat, row, targetSlot, updateUnchanged)
		return false, nil
	}

	// Evaluate CHECK constraints on proposed image (strict asserts via error;
	// IGNORE emits warning and returns false).
	for _, checkExec := range op.ctr.rowCheckExecs {
		val, err := checkExec.Eval(proc, []*batch.Batch{op.ctr.workBat}, nil)
		if err != nil {
			return false, err
		}
		if !val.IsNull(0) && !vector.GetFixedAtNoTypeCheck[bool](val, 0) {
			return false, nil // updateRejected: no state mutation, affectedRows += 0
		}
	}

	// Validate post-UPDATE uniqueness across ALL maintained secondary UNIQUE indexes
	// BEFORE committing ANY state (atomic commit/rollback per INV-2 & INV-3).
	type proposedUK struct {
		present   bool
		canonical string
		vec       *vector.Vector
	}
	proposed := make([]proposedUK, len(op.Ctx.UniqueIndexes))
	defer func() {
		for i := range proposed {
			if proposed[i].vec != nil {
				proposed[i].vec.Free(op.ctr.retainedMP)
			}
		}
	}()

	slotMeta := &rs.slots[targetSlot]
	for u, idx := range op.Ctx.UniqueIndexes {
		keyVec, err := op.ctr.ukCurrentExecs[u].Eval(proc, []*batch.Batch{op.ctr.workBat}, nil)
		if err != nil {
			return false, err
		}
		ukCanonical, ok := canonicalKeyBytes(keyVec, 0)
		if !ok {
			proposed[u] = proposedUK{present: false}
			continue
		}
		clonedKey, err := cloneSingleRowVec(keyVec, 0, op.ctr.retainedMP)
		if err != nil {
			return false, err
		}
		proposed[u] = proposedUK{present: true, canonical: ukCanonical, vec: clonedKey}

		// No uniqueness conflict possible if this slot already owns this exact key.
		if slotMeta.curUK[u].present && slotMeta.curUK[u].canonical == ukCanonical {
			continue
		}

		conflict, err := op.ukOwnedByAnotherRow(proc, u, clonedKey, ukCanonical, targetSlot)
		if err != nil {
			return false, err
		}
		if conflict {
			if err := op.handlePostUpdateDuplicate(proc, idx, clonedKey); err != nil {
				return false, err
			}
			// INSERT IGNORE: warning already flushed; reject UPDATE cleanly without mutation.
			return false, nil
		}
	}

	// Commit updated row image & all UK overlay transitions atomically.
	if err := rs.updateSlotFromWorkBat(targetSlot, op.ctr.workBat); err != nil {
		return false, err
	}
	for u := range op.Ctx.UniqueIndexes {
		if err := rs.updateSlotUK(targetSlot, u, proposed[u].vec, proposed[u].canonical, proposed[u].present); err != nil {
			return false, err
		}
		if proposed[u].present {
			delete(rs.ukMissCache[u], proposed[u].canonical)
		}
	}
	slotMeta.anyActionChanged = true
	slotMeta.affectedRowsWeight += updateChanged.affectedRows(op.Ctx.CountFoundRows)
	op.recordODKUUpdateAction(inBat, row, targetSlot, updateChanged)
	return false, nil
}

func (op *OdkuOverlay) ukOwnedByAnotherRow(
	proc *process.Process,
	u int,
	keyVec *vector.Vector,
	ukCanonical string,
	selfSlot int32,
) (bool, error) {
	rs := op.ctr.store
	if entry, exists := rs.ukOverlays[u][ukCanonical]; exists {
		if entry.kind == ukStateOccupied {
			return entry.slot != selfSlot, nil
		}
		// ukStateReleased: freed earlier in this statement!
		return false, nil
	}
	if _, missed := rs.ukMissCache[u][ukCanonical]; missed {
		return false, nil
	}
	idx := op.Ctx.UniqueIndexes[u]
	entries, err := op.ctr.reader.LookupUKByKey(
		proc.Ctx, proc, op.ctr.retainedMP, u, keyVec, ukCanonical, idx.PointLookupEligible,
	)
	if err != nil {
		return false, err
	}
	if len(entries) == 0 {
		rs.ukMissCache[u][ukCanonical] = struct{}{}
		return false, nil
	}
	defer func() {
		for i := range entries {
			entries[i].Free(op.ctr.retainedMP)
		}
	}()

	selfPK := rs.slots[selfSlot].basePKCanonical
	for _, e := range entries {
		ownerPK, ok := canonicalKeyBytes(e.OwnerPKVec, 0)
		if !ok {
			continue
		}
		if ownerPK == selfPK {
			continue
		}
		// If ownerPK is already in rowStore, its live UK state is tracked in ukOverlays[u];
		// reaching here means that slot already released ukCanonical!
		if _, loaded := rs.pkOverlay[ownerPK]; loaded {
			continue
		}
		return true, nil
	}
	return false, nil
}

func (op *OdkuOverlay) handlePostUpdateDuplicate(
	proc *process.Process,
	idx *plan.OdkuOverlayUniqueIndex,
	keyVec *vector.Vector,
) error {
	var rowStr string
	var err error
	if len(idx.DiagnosticExprs) > 0 {
		rowStr, err = colexec.FormatDedupKeyFromRow(proc, idx.DiagnosticExprs, op.ctr.workBat, 0)
	} else {
		rowStr, err = colexec.FormatDedupKey(keyVec, 0, idx.KeyTypes)
	}
	if err != nil {
		if !op.Ctx.IsInsertIgnore {
			return err
		}
		var warnings process.WarningAccumulator
		warnings.SetWarningRetentionForProcess(proc)
		defer warnings.Reset()
		warnings.AddCount()
		warnings.Flush(proc)
		return nil
	}
	if !op.Ctx.IsInsertIgnore {
		return moerr.NewDuplicateEntry(proc.Ctx, rowStr, idx.IndexName)
	}
	var warnings process.WarningAccumulator
	warnings.SetWarningRetentionForProcess(proc)
	defer warnings.Reset()
	if warnings.NeedsDiagnostic() {
		warnings.Add(moerr.ER_DUP_ENTRY, moerr.FormatDuplicateEntry(rowStr, idx.IndexName))
	} else {
		warnings.AddCount()
	}
	warnings.Flush(proc)
	return nil
}

// resolveOldUKRowIDs verifies exact cardinality 1 and owner_pk == target_pk
// for every maintained UK whose old non-NULL entry must be deleted (INV-5).
func (op *OdkuOverlay) resolveOldUKRowIDs(proc *process.Process) error {
	rs := op.ctr.store
	for sIdx := range rs.slots {
		s := &rs.slots[sIdx]
		if !s.hasOrigRowID || !op.slotPhysicalChanged(int32(sIdx)) {
			continue
		}
		for u, idx := range op.Ctx.UniqueIndexes {
			if !idx.NeedsOldRowid {
				continue
			}
			origKey := s.origUK[u]
			curKey := s.curUK[u]
			if !origKey.present {
				continue
			}
			if curKey.present && curKey.canonical == origKey.canonical {
				continue // UK unchanged; no delete/insert needed
			}
			if s.hasOrigUKRow[u] {
				continue
			}
			entries, err := op.ctr.reader.LookupUKByKey(
				proc.Ctx, proc, op.ctr.retainedMP, u, origKey.rawVec, origKey.canonical, idx.PointLookupEligible,
			)
			if err != nil {
				return err
			}
			var foundRowID types.Rowid
			matchCount := 0
			for _, e := range entries {
				ownerPK, ok := canonicalKeyBytes(e.OwnerPKVec, 0)
				if ok && ownerPK == s.basePKCanonical {
					foundRowID = e.RowID
					matchCount++
				}
				e.Free(op.ctr.retainedMP)
			}
			if matchCount != 1 {
				return moerr.NewInternalErrorf(
					proc.Ctx,
					"odku overlay old unique index %s entry resolution expected 1 owner match, got %d",
					idx.IndexName, matchCount,
				)
			}
			s.hasOrigUKRow[u] = true
			s.origUKRowID[u] = foundRowID
		}
	}
	return nil
}

func (op *OdkuOverlay) slotPhysicalChanged(slot int32) bool {
	rs := op.ctr.store
	s := &rs.slots[slot]
	if !s.hasOrigRowID {
		return true
	}
	if !s.anyActionChanged {
		return false
	}
	for c := range rs.baseTypes {
		if !odkuValuesEqualAt(s.origSnapshot[c], 0, rs.curVecs[c], int(slot)) {
			return true
		}
	}
	return false
}

func (op *OdkuOverlay) emitNextBatch(proc *process.Process) (*batch.Batch, bool, error) {
	rs := op.ctr.store
	total := rs.numSlots()
	if op.ctr.emitSlotIdx >= total {
		return nil, true, nil
	}

	mp := op.ctr.retainedMP
	if op.ctr.rbat == nil {
		op.ctr.rbat = batch.NewWithSize(len(op.ctr.outTypes))
		for i, typ := range op.ctr.outTypes {
			op.ctr.rbat.Vecs[i] = vector.NewVec(typ, mp)
		}
	} else {
		op.ctr.rbat.CleanOnlyData()
	}
	rbat := op.ctr.rbat

	end := op.ctr.emitSlotIdx + colexec.DefaultBatchSize
	if end > total {
		end = total
	}
	nonRowIDCount := len(rs.baseTypes)
	basePkPos := op.Ctx.BasePkColPos

	for slot := op.ctr.emitSlotIdx; slot < end; slot++ {
		s := &rs.slots[slot]
		physChanged := op.slotPhysicalChanged(slot)

		// 0..M-1: finalBaseCols
		for c := 0; c < nonRowIDCount; c++ {
			if err := rbat.Vecs[c].UnionOne(rs.curVecs[c], int64(slot), mp); err != nil {
				return nil, false, err
			}
		}
		// origRowID
		if s.hasOrigRowID {
			if err := vector.AppendFixed(rbat.Vecs[op.Ctx.OrigRowidOutCol], s.origRowID, false, mp); err != nil {
				return nil, false, err
			}
		} else {
			if err := rbat.Vecs[op.Ctx.OrigRowidOutCol].UnionNull(mp); err != nil {
				return nil, false, err
			}
		}
		// affectedRowsWeight & physicalChanged
		if err := vector.AppendFixed(rbat.Vecs[op.Ctx.AffectedRowsWeightOutCol], s.affectedRowsWeight, false, mp); err != nil {
			return nil, false, err
		}
		if err := vector.AppendFixed(rbat.Vecs[op.Ctx.PhysicalChangedOutCol], physChanged, false, mp); err != nil {
			return nil, false, err
		}
		// origCaptureCols (NULL on pure INSERT)
		for i, baseCol := range op.Ctx.OrigCaptureBaseCols {
			outPos := op.Ctx.OrigCaptureOutCols[i]
			if s.hasOrigRowID {
				if err := rbat.Vecs[outPos].UnionOne(s.origSnapshot[baseCol], 0, mp); err != nil {
					return nil, false, err
				}
			} else {
				if err := rbat.Vecs[outPos].UnionNull(mp); err != nil {
					return nil, false, err
				}
			}
		}
		// Maintained unique index columns
		for u, idx := range op.Ctx.UniqueIndexes {
			origKey := s.origUK[u]
			curKey := s.curUK[u]
			ukChanged := !s.hasOrigRowID ||
				(origKey.present != curKey.present) ||
				(origKey.present && curKey.present && origKey.canonical != curKey.canonical)

			if ukChanged && curKey.present && physChanged {
				if err := rbat.Vecs[idx.InsIdxKeyOutCol].UnionOne(curKey.rawVec, 0, mp); err != nil {
					return nil, false, err
				}
				if err := rbat.Vecs[idx.InsIdxPriOutCol].UnionOne(rs.curVecs[basePkPos], int64(slot), mp); err != nil {
					return nil, false, err
				}
			} else {
				if err := rbat.Vecs[idx.InsIdxKeyOutCol].UnionNull(mp); err != nil {
					return nil, false, err
				}
				if err := rbat.Vecs[idx.InsIdxPriOutCol].UnionNull(mp); err != nil {
					return nil, false, err
				}
			}

			if idx.NeedsOldRowid {
				if s.hasOrigRowID && ukChanged && origKey.present && physChanged {
					if err := vector.AppendFixed(rbat.Vecs[idx.OldIdxRowidOutCol], s.origUKRowID[u], false, mp); err != nil {
						return nil, false, err
					}
					if err := rbat.Vecs[idx.OldIdxDelKeyOutCol].UnionOne(origKey.rawVec, 0, mp); err != nil {
						return nil, false, err
					}
				} else {
					if err := rbat.Vecs[idx.OldIdxRowidOutCol].UnionNull(mp); err != nil {
						return nil, false, err
					}
					if err := rbat.Vecs[idx.OldIdxDelKeyOutCol].UnionNull(mp); err != nil {
						return nil, false, err
					}
				}
			}
		}
	}

	rbat.SetRowCount(int(end - op.ctr.emitSlotIdx))
	op.ctr.emitSlotIdx = end
	return rbat, false, nil
}

func odkuUint64At(vec *vector.Vector, row int) (uint64, bool) {
	if vec == nil || row < 0 || row >= vec.Length() || vec.IsNull(uint64(row)) {
		return 0, false
	}
	switch vec.GetType().Oid {
	case types.T_int8:
		return uint64(vector.GetFixedAtNoTypeCheck[int8](vec, row)), true
	case types.T_int16:
		return uint64(vector.GetFixedAtNoTypeCheck[int16](vec, row)), true
	case types.T_int32:
		return uint64(vector.GetFixedAtNoTypeCheck[int32](vec, row)), true
	case types.T_int64:
		return uint64(vector.GetFixedAtNoTypeCheck[int64](vec, row)), true
	case types.T_uint8:
		return uint64(vector.GetFixedAtNoTypeCheck[uint8](vec, row)), true
	case types.T_uint16:
		return uint64(vector.GetFixedAtNoTypeCheck[uint16](vec, row)), true
	case types.T_uint32:
		return uint64(vector.GetFixedAtNoTypeCheck[uint32](vec, row)), true
	case types.T_uint64:
		return vector.GetFixedAtNoTypeCheck[uint64](vec, row), true
	default:
		return 0, false
	}
}

func (op *OdkuOverlay) recordODKUInsertAction(inBat *batch.Batch, row int) {
	if op.Ctx.OdkuGeneratedCol == nil || op.Ctx.OdkuOrdinalCol == nil || op.Ctx.OdkuGeneratedAutoIncrCol == nil {
		return
	}
	ordVec := inBat.Vecs[op.Ctx.OdkuOrdinalCol.ColPos]
	if ordVec == nil || ordVec.GetType().Oid != types.T_uint64 {
		return
	}
	ordinal, ok := odkuUint64At(ordVec, row)
	if !ok {
		return
	}
	id, ok := odkuUint64At(inBat.Vecs[op.Ctx.OdkuGeneratedAutoIncrCol.ColPos], row)
	if !ok {
		return
	}
	genVec := inBat.Vecs[op.Ctx.OdkuGeneratedCol.ColPos]
	if genVec != nil && !genVec.IsNull(uint64(row)) && vector.GetFixedAtNoTypeCheck[bool](genVec, row) {
		op.ctr.odkuSummary.RecordGenerated(ordinal, id)
	}
	op.ctr.odkuSummary.RecordAction(ordinal, id, true)
}

func (op *OdkuOverlay) recordODKUUpdateAction(inBat *batch.Batch, row int, targetSlot int32, outcome updateOutcome) {
	if outcome == updateRejected || op.Ctx.OdkuOrdinalCol == nil || op.Ctx.BaseAutoIncrColPos < 0 {
		return
	}
	ordVec := inBat.Vecs[op.Ctx.OdkuOrdinalCol.ColPos]
	if ordVec == nil || ordVec.GetType().Oid != types.T_uint64 {
		return
	}
	ordinal, ok := odkuUint64At(ordVec, row)
	if !ok {
		return
	}
	id, ok := odkuUint64At(op.ctr.store.curVecs[op.Ctx.BaseAutoIncrColPos], int(targetSlot))
	if !ok {
		return
	}
	op.ctr.odkuSummary.RecordAction(ordinal, id, outcome == updateChanged)
}

func (op *OdkuOverlay) flushODKUResult(proc *process.Process) {
	if !op.ctr.odkuSummary.HasGenerated && !op.ctr.odkuSummary.HasAction && !op.ctr.odkuSummary.HasSuccessfulAction {
		return
	}
	proc.MergeODKUResultSummary(op.ctr.odkuSummary)
	op.ctr.odkuSummary = process.ODKUResultSummary{}
}
