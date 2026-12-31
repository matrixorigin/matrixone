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

// Package updateunique admits whole DML rows across unique constraints.
package updateunique

import (
	"bytes"
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Key identifies the input columns for one constraint. SnapshotHit is a
// boolean for single-owner keys or an INT64 count when the same normalized
// key can match multiple stored rows. Both include participating owners.
type Key struct {
	Original, Current, Proposed, SnapshotHit int
	WarningName                              string
	WarningTypes                             []plan.Type
}

// Value identifies one current/proposed value pair selected by admission.
type Value struct{ Current, Proposed int }

// Check identifies a candidate column that must satisfy the normal write
// constraints for each accepted row.
type Check struct {
	Column  int
	Name    string
	NotNull bool
}

// For INSERT IGNORE, RowID == -1 identifies an ordered stream with all
// snapshot conflicts removed. Only Proposed key positions are used.
//
// REPLACE needs every input key, even those of a row subsequently
// replaced on another key. KeepLast marks final owners before snapshot
// probes. Losing rows still probe storage to delete their old conflicts.
//
// For UPDATE, UpdateUnique appends an accepted boolean to each input row. The producer
// supplies original and current keys for every participant, including rows
// whose Active flag is false. Only active rows can change key ownership.
//
// It first consumes the complete input and initializes all owners. It then
// decides all rows before publishing output, so a late child or allocation
// error cannot expose partial decisions. The replay uses a bounded source and
// the decision vector and key ledgers are charged to the statement account.
type UpdateUnique struct {
	RowID, Active      int
	KeepLast           bool
	MatchStart         int
	WarningOrdinal     int32
	Keys               []Key
	Values             []Value
	Checks             []Check
	RejectZeroTemporal bool
	SpillConfig        materialized.SpillConfig

	account *mpool.AllocationAccount
	alloc   *updateKeyLedgerAllocations
	ctr     container
	vm.OperatorBase
}

type container struct {
	source            *materialized.Source
	ledgers           []*updateKeyLedger
	decisions         *vector.Vector
	output            *batch.Batch
	outputReservation materialized.Reservation
	position          int
	offset            int64
	prepared          bool
	decided           bool
	done              bool
}

var _ vm.Operator = (*UpdateUnique)(nil)

func (op *UpdateUnique) GetOperatorBase() *vm.OperatorBase { return &op.OperatorBase }
func (op *UpdateUnique) OpType() vm.OpType                 { return vm.UpdateUnique }
func (op *UpdateUnique) TypeName() string                  { return "update_unique" }
func (op *UpdateUnique) String(buf *bytes.Buffer)          { buf.WriteString("update_unique") }
func (op *UpdateUnique) Release()                          {}
func (op *UpdateUnique) SetRejectZeroTemporal(reject bool) { op.RejectZeroTemporal = reject }
func (op *UpdateUnique) ExecProjection(_ *process.Process, input *batch.Batch) (*batch.Batch, error) {
	return input, nil
}

func (op *UpdateUnique) SetAllocationAccount(account *mpool.AllocationAccount) error {
	if account == nil || account.Handle() == 0 {
		return mpool.ErrAllocationAccountInvalid
	}
	if op.account != nil && op.account != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if op.account == account {
		return nil
	}
	alloc, err := newUpdateKeyLedgerAllocations(account)
	if err != nil {
		return err
	}
	op.account, op.alloc = account, alloc
	return nil
}

func (op *UpdateUnique) ClearAllocationAccount(account *mpool.AllocationAccount) error {
	if op.account == nil {
		return nil
	}
	if op.account != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if op.ctr.source != nil || len(op.ctr.ledgers) != 0 || op.ctr.decisions != nil || op.ctr.output != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	op.account, op.alloc = nil, nil
	return nil
}

func (op *UpdateUnique) Prepare(proc *process.Process) error {
	if op.alloc == nil || op.ctr.prepared {
		return mpool.ErrAllocationAccountInvalid
	}
	if op.OpAnalyzer == nil {
		op.OpAnalyzer = process.NewAnalyzer(op.GetIdx(), op.IsFirst, op.IsLast, "update_unique")
	} else {
		op.OpAnalyzer.Reset()
	}
	if op.MatchStart != 0 && (op.MatchStart < 0 || op.RowID >= 0 || op.KeepLast ||
		len(op.Keys) != 1 || op.Keys[0].Proposed < op.MatchStart || len(op.Values) != 0 || len(op.Checks) != 0) {
		return moerr.NewInternalErrorNoCtx("invalid match projection")
	}
	if op.KeepLast && (op.RowID >= 0 || len(op.Keys) == 0 || len(op.Values) != 0 || len(op.Checks) != 0) {
		return moerr.NewInternalErrorNoCtx("invalid REPLACE admission context")
	}
	if len(op.Keys) == 0 {
		op.ctr.prepared = true
		return nil
	}
	newLedger := newInsertKeyLedger
	if op.KeepLast {
		newLedger = newOwnerKeyLedger
	} else if op.RowID >= 0 {
		newLedger = newUpdateKeyLedger
	}
	if op.RowID >= 0 || op.KeepLast {
		op.ctr.source = materialized.NewSource(2)
		if err := op.ctr.source.Begin(proc.Mp(), op.SpillConfig); err != nil {
			op.cleanup(proc)
			return err
		}
		var err error
		op.ctr.decisions, err = vector.NewOffHeapVecWithTypeAndAllocation(types.T_bool.ToType(), op.alloc.vector)
		if err != nil {
			op.cleanup(proc)
			return err
		}
	}
	for range op.Keys {
		ledger, err := newLedger(proc.Mp(), op.alloc)
		if err != nil {
			op.cleanup(proc)
			return err
		}
		op.ctr.ledgers = append(op.ctr.ledgers, ledger)
	}
	op.ctr.prepared = true
	return nil
}

func (op *UpdateUnique) Call(proc *process.Process) (vm.CallResult, error) {
	if !op.ctr.prepared {
		return vm.CancelResult, moerr.NewInternalErrorNoCtx("update unique operator is not prepared")
	}
	op.cleanOutput(proc)
	if op.ctr.done {
		return vm.CallResult{Status: vm.ExecStop}, nil
	}
	if op.ctr.source == nil {
		return op.callStreaming(proc)
	}
	if !op.ctr.decided {
		if err := op.collectAndDecide(proc); err != nil {
			op.cleanup(proc)
			return vm.CancelResult, err
		}
	}
	bat, reservation, end, err := op.ctr.source.Next(proc.Ctx, 1, op.ctr.position)
	if err != nil {
		op.cleanup(proc)
		return vm.CancelResult, err
	}
	if end {
		op.ctr.source.ReleaseReader(1)
		op.ctr.source.Close()
		op.ctr.source = nil
		op.ctr.decisions.Free(proc.Mp())
		op.ctr.decisions = nil
		op.ctr.done = true
		return vm.CallResult{Status: vm.ExecStop}, nil
	}
	op.ctr.position++
	op.ctr.output = bat
	op.ctr.outputReservation = reservation
	accepted, err := vector.NewOffHeapVecWithTypeAndAllocation(types.T_bool.ToType(), op.alloc.vector)
	if err == nil {
		err = accepted.UnionBatch(op.ctr.decisions, op.ctr.offset, bat.RowCount(), nil, proc.Mp())
	}
	if err != nil {
		if accepted != nil {
			accepted.Free(proc.Mp())
		}
		op.cleanup(proc)
		return vm.CancelResult, err
	}
	op.ctr.offset += int64(bat.RowCount())
	if err = op.appendSelection(proc, bat, accepted); err != nil {
		op.cleanup(proc)
		return vm.CancelResult, err
	}
	return vm.CallResult{Batch: bat, Status: vm.ExecNext}, nil
}

// Inserts and updates without key transitions need no owner replay.
func (op *UpdateUnique) callStreaming(proc *process.Process) (vm.CallResult, error) {
	input, err := vm.ChildrenCall(op.GetChildren(0), proc, op.OpAnalyzer)
	if err != nil {
		return vm.CancelResult, err
	}
	if input.Batch == nil {
		if err = context.Cause(proc.Ctx); err != nil {
			return vm.CancelResult, err
		}
		op.ctr.done = true
		return input, nil
	}
	if input.Batch.Last() {
		return vm.CancelResult, moerr.NewInternalErrorNoCtx("unexpected recursive batch in update unique")
	}
	if input.Batch.IsEmpty() {
		return input, nil
	}
	if op.MatchStart != 0 {
		input.Batch, err = op.uniqueMatches(proc, input.Batch)
		if err != nil {
			return vm.CancelResult, err
		}
		return input, nil
	}
	if op.RowID < 0 {
		if input.Batch, err = op.admitInserts(proc, input.Batch); err != nil {
			return vm.CancelResult, err
		}
		return input, nil
	}
	if err = op.validate(input.Batch); err != nil {
		return vm.CancelResult, err
	}
	active := input.Batch.Vecs[op.Active]
	for row := 0; row < input.Batch.RowCount(); row++ {
		if row%256 == 0 {
			if err = context.Cause(proc.Ctx); err != nil {
				return vm.CancelResult, err
			}
		}
		if input.Batch.Vecs[op.RowID].IsNull(uint64(row)) {
			return vm.CancelResult, moerr.NewInternalErrorNoCtx("null repeated UPDATE participant")
		}
		if active.IsNull(uint64(row)) {
			return vm.CancelResult, moerr.NewInternalErrorNoCtx("null repeated UPDATE activity")
		}
	}
	if err = op.validateChecks(proc, input.Batch, active, 0); err != nil {
		return vm.CancelResult, err
	}
	bat, err := input.Batch.Dup(proc.Mp())
	if err != nil {
		return vm.CancelResult, err
	}
	accepted, err := vector.NewOffHeapVecWithTypeAndAllocation(types.T_bool.ToType(), op.alloc.vector)
	if err == nil {
		err = accepted.UnionBatch(active, 0, bat.RowCount(), nil, proc.Mp())
	}
	if err != nil {
		if accepted != nil {
			accepted.Free(proc.Mp())
		}
		bat.Clean(proc.Mp())
		return vm.CancelResult, err
	}
	if err = op.appendSelection(proc, bat, accepted); err != nil {
		bat.Clean(proc.Mp())
		return vm.CancelResult, err
	}
	op.ctr.output = bat
	return vm.CallResult{Batch: bat, Status: vm.ExecNext}, nil
}

// Multiple inputs can match the same physical row, even on different
// constraints. Keep the first match and treat later ones as unmatched
// outer-join rows. A missing match never reserves a key. Only a batch
// containing an actual duplicate needs a writable copy.
func (op *UpdateUnique) uniqueMatches(proc *process.Process, bat *batch.Batch) (*batch.Batch, error) {
	pos := op.Keys[0].Proposed
	if pos >= len(bat.Vecs) || bat.Vecs[pos] == nil || bat.Vecs[pos].GetType().Oid != types.T_Rowid || bat.Vecs[pos].Length() != bat.RowCount() {
		return nil, moerr.NewInternalErrorNoCtx("invalid match row ID")
	}
	key := bat.Vecs[pos]
	if key.AllNull() {
		return bat, nil
	}
	ledger := op.ctr.ledgers[0]
	out := bat
	err := ledger.visitGroups(proc.Ctx, key, bat.RowCount(), func(start int, seen uint64, groups []uint64, nonnull []int64) error {
		if ledger.keys.GroupCount()-seen == uint64(len(groups)) {
			return nil
		}
		for i, group := range groups {
			if nonnull[i] == 0 || group == 0 {
				continue
			}
			if group > seen {
				seen = group
				continue
			}
			if out == bat {
				var err error
				out, err = op.newOutput(bat)
				if err != nil {
					return err
				}
				if err = bat.CloneTo(out, proc.Mp()); err != nil {
					op.ctr.output = nil // CloneTo cleaned the partial batch.
					return err
				}
				for _, col := range out.Vecs[op.MatchStart:] {
					col.SetSorted(false)
					if err = col.PreExtendNulls(bat.RowCount(), proc.Mp()); err != nil {
						return err
					}
				}
			}
			for _, col := range out.Vecs[op.MatchStart:] {
				col.SetNull(uint64(start + i))
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (op *UpdateUnique) appendSelection(proc *process.Process, bat *batch.Batch, accepted *vector.Vector) error {
	if len(bat.Attrs) == len(bat.Vecs) {
		bat.Attrs = append(bat.Attrs, "__mo_update_accepted")
	}
	bat.Vecs = append(bat.Vecs, accepted)
	for _, pair := range op.Values {
		current, proposed := bat.Vecs[pair.Current], bat.Vecs[pair.Proposed]
		value, selectErr := vector.NewOffHeapVecWithTypeAndAllocation(*current.GetType(), op.alloc.vector)
		if selectErr == nil {
			for row := 0; row < bat.RowCount(); row++ {
				if row%256 == 0 {
					if selectErr = context.Cause(proc.Ctx); selectErr != nil {
						break
					}
				}
				selected := current
				if vector.GetFixedAtNoTypeCheck[bool](accepted, row) {
					selected = proposed
				}
				if selectErr = value.UnionOne(selected, int64(row), proc.Mp()); selectErr != nil {
					break
				}
			}
		}
		if selectErr != nil {
			if value != nil {
				value.Free(proc.Mp())
			}
			return selectErr
		}
		if len(bat.Attrs) == len(bat.Vecs) {
			bat.Attrs = append(bat.Attrs, "__mo_update_value")
		}
		bat.Vecs = append(bat.Vecs, value)
	}
	return nil
}

func (op *UpdateUnique) collectAndDecide(proc *process.Process) error {
	for {
		if err := context.Cause(proc.Ctx); err != nil {
			return err
		}
		input, err := vm.ChildrenCall(op.GetChildren(0), proc, op.OpAnalyzer)
		if err != nil {
			return err
		}
		if input.Batch == nil {
			break
		}
		if input.Batch.Last() {
			return moerr.NewInternalErrorNoCtx("unexpected recursive batch in update unique")
		}
		if input.Batch.IsEmpty() {
			continue
		}
		if err = op.validate(input.Batch); err != nil {
			return err
		}
		if err = op.collectBatch(proc, input.Batch); err != nil {
			return err
		}
		if err = op.ctr.source.Append(proc.Ctx, input.Batch); err != nil {
			return err
		}
	}
	// The child can observe cancellation and return a clean end of input.
	// Never replay the partial stream as a completed set of decisions.
	if err := context.Cause(proc.Ctx); err != nil {
		return err
	}
	op.ctr.source.Finish(nil)
	// REPLACE has already recorded all displacements while collecting.
	if !op.KeepLast {
		if err := op.decideUpdates(proc); err != nil {
			return err
		}
	}
	op.ctr.source.ReleaseReader(0)
	for _, ledger := range op.ctr.ledgers {
		ledger.close(proc.Mp())
	}
	op.ctr.ledgers = nil
	op.ctr.decided = true
	return nil
}

func (op *UpdateUnique) decideUpdates(proc *process.Process) error {
	for pos := 0; ; pos++ {
		bat, reservation, end, err := op.ctr.source.Next(proc.Ctx, 0, pos)
		if err != nil || end {
			return err
		}
		err = op.decideBatch(proc, bat)
		bat.Clean(proc.Mp())
		if reservation != nil {
			reservation.Release()
		}
		if err != nil {
			return err
		}
	}
}

func (op *UpdateUnique) collectBatch(proc *process.Process, bat *batch.Batch) error {
	if op.KeepLast {
		accepted := op.ctr.decisions
		offset := accepted.Length()
		if err := vector.AppendMultiFixed(accepted, true, false, bat.RowCount(), proc.Mp()); err != nil {
			return err
		}
		for i, key := range op.Keys {
			if err := op.ctr.ledgers[i].replace(proc.Ctx, proc.Mp(), bat.Vecs[key.Proposed], offset, accepted); err != nil {
				return err
			}
		}
		return nil
	}
	for row := 0; row < bat.RowCount(); row++ {
		if row%256 == 0 {
			if err := context.Cause(proc.Ctx); err != nil {
				return err
			}
		}
		idVec := bat.Vecs[op.RowID]
		if idVec.IsNull(uint64(row)) {
			return moerr.NewInternalErrorNoCtx("null repeated UPDATE participant")
		}
		for i, key := range op.Keys {
			vecs := bat.Vecs
			counted := vecs[key.SnapshotHit].GetType().Oid == types.T_int64
			if err := op.ctr.ledgers[i].addParticipant(proc.Mp(), vecs[key.Original], vecs[key.Current], row, counted); err != nil {
				return err
			}
		}
	}
	return nil
}

func (op *UpdateUnique) decideBatch(proc *process.Process, bat *batch.Batch) error {
	candidates := make([]updateKeyCandidate, len(op.Keys))
	offset := op.ctr.decisions.Length()
	for row := 0; row < bat.RowCount(); row++ {
		if row%256 == 0 {
			if err := context.Cause(proc.Ctx); err != nil {
				return err
			}
		}
		active := bat.Vecs[op.Active]
		if active.IsNull(uint64(row)) {
			return moerr.NewInternalErrorNoCtx("null repeated UPDATE activity")
		}
		accepted := false
		if vector.GetFixedAtNoTypeCheck[bool](active, row) {
			for i, key := range op.Keys {
				hit := bat.Vecs[key.SnapshotHit]
				if hit.IsNull(uint64(row)) {
					return moerr.NewInternalErrorNoCtx("null repeated UPDATE snapshot hit")
				}
				var hits int64
				if hit.GetType().Oid == types.T_int64 {
					hits = vector.GetFixedAtNoTypeCheck[int64](hit, row)
				} else if vector.GetFixedAtNoTypeCheck[bool](hit, row) {
					hits = 1
				}
				candidates[i] = updateKeyCandidate{
					ledger: op.ctr.ledgers[i], current: bat.Vecs[key.Current], proposed: bat.Vecs[key.Proposed],
					row: row, snapshotHits: hits,
				}
			}
			var err error
			accepted, err = op.acceptKeys(proc, candidates, bat, row)
			if err != nil {
				return err
			}
		}
		if err := vector.AppendFixed(op.ctr.decisions, accepted, false, proc.Mp()); err != nil {
			return err
		}
	}
	return op.validateChecks(proc, bat, op.ctr.decisions, offset)
}

func (op *UpdateUnique) acceptKeys(proc *process.Process, candidates []updateKeyCandidate, bat *batch.Batch, row int) (bool, error) {
	warnings := proc.GetWarningDiagnosticBatch()
	if warnings == nil || proc.Base == nil || !proc.GetStmtProfile().GetStatementIgnore() {
		return acceptUpdateKeys(proc.Mp(), candidates)
	}
	return acceptUpdateKeysWithWarning(proc.Mp(), candidates, func(i int) {
		key := op.Keys[i]
		candidate := candidates[i]
		colexec.RecordDuplicateWarning(warnings, candidate.proposed, candidate.row, key.WarningName, key.WarningTypes, colexec.WarningRowOrdinal(bat, row, op.WarningOrdinal)...)
	})
}

func (op *UpdateUnique) validateChecks(proc *process.Process, bat *batch.Batch, accepted *vector.Vector, offset int) error {
	for _, check := range op.Checks {
		if err := colexec.CheckZeroTemporal(proc.Ctx, bat.Vecs[check.Column], accepted, offset, op.RejectZeroTemporal); err != nil {
			return err
		}
	}
	for _, check := range op.Checks {
		if check.NotNull {
			if err := colexec.CheckNotNull(proc.Ctx, bat.Vecs[check.Column], accepted, offset, check.Name); err != nil {
				return err
			}
		}
	}
	return nil
}

func (op *UpdateUnique) validate(bat *batch.Batch) error {
	check := func(pos int, oid types.T) bool {
		return pos >= 0 && pos < len(bat.Vecs) && bat.Vecs[pos] != nil &&
			(oid == types.T_any || bat.Vecs[pos].GetType().Oid == oid) && bat.Vecs[pos].Length() >= bat.RowCount()
	}
	if op.KeepLast {
		for _, key := range op.Keys {
			if !check(key.Proposed, types.T_any) {
				return moerr.NewInternalErrorNoCtx("invalid REPLACE key column")
			}
		}
		return nil
	}
	if !check(op.RowID, types.T_Rowid) || !check(op.Active, types.T_bool) {
		return moerr.NewInternalErrorNoCtx("invalid repeated UPDATE participant columns")
	}
	for _, key := range op.Keys {
		if !check(key.Original, types.T_any) || !check(key.Current, types.T_any) ||
			!check(key.Proposed, types.T_any) || (!check(key.SnapshotHit, types.T_bool) && !check(key.SnapshotHit, types.T_int64)) {
			return moerr.NewInternalErrorNoCtx("invalid repeated UPDATE key columns")
		}
	}
	for _, pair := range op.Values {
		if !check(pair.Current, types.T_any) || !check(pair.Proposed, types.T_any) ||
			!bat.Vecs[pair.Current].GetType().Eq(*bat.Vecs[pair.Proposed].GetType()) {
			return moerr.NewInternalErrorNoCtx("invalid repeated UPDATE value columns")
		}
	}
	for _, column := range op.Checks {
		if !check(column.Column, types.T_any) {
			return moerr.NewInternalErrorNoCtx("invalid repeated UPDATE constraint column")
		}
	}
	return nil
}

func (op *UpdateUnique) cleanOutput(proc *process.Process) {
	if op.ctr.output != nil {
		op.ctr.output.Clean(proc.Mp())
		op.ctr.output = nil
	}
	if op.ctr.outputReservation != nil {
		op.ctr.outputReservation.Release()
		op.ctr.outputReservation = nil
	}
}

func (op *UpdateUnique) cleanup(proc *process.Process) {
	op.cleanOutput(proc)
	if op.ctr.source != nil {
		op.ctr.source.Close()
	}
	if op.ctr.decisions != nil {
		op.ctr.decisions.Free(proc.Mp())
	}
	for _, ledger := range op.ctr.ledgers {
		ledger.close(proc.Mp())
	}
	op.ctr = container{}
}

func (op *UpdateUnique) Reset(proc *process.Process, _ bool, _ error) { op.cleanup(proc) }
func (op *UpdateUnique) Free(proc *process.Process, _ bool, _ error)  { op.cleanup(proc) }

// INSERT IGNORE has no previous owners to release. Snapshot conflicts have
// already been removed, so only keys of earlier accepted rows need to survive
// between batches. No replay or decision vector is needed.
func (op *UpdateUnique) admitInserts(proc *process.Process, bat *batch.Batch) (*batch.Batch, error) {
	candidates := make([]updateKeyCandidate, len(op.Keys))
	for i, k := range op.Keys {
		if k.Proposed < 0 || k.Proposed >= len(bat.Vecs) {
			return nil, moerr.NewInternalErrorNoCtx("invalid INSERT IGNORE key column")
		}
		candidates[i] = updateKeyCandidate{ledger: op.ctr.ledgers[i], proposed: bat.Vecs[k.Proposed]}
	}
	sels := vector.GetSels()
	defer vector.PutSels(sels)
	for row := 0; row < bat.RowCount(); row++ {
		if row%256 == 0 {
			if err := context.Cause(proc.Ctx); err != nil {
				return nil, err
			}
		}
		for i := range candidates {
			candidates[i].row = row
		}
		ok, err := op.acceptKeys(proc, candidates, bat, row)
		if err != nil {
			return nil, err
		}
		if ok {
			sels = append(sels, int64(row))
		}
	}
	switch len(sels) {
	case 0:
		return batch.EmptyBatch, nil
	case bat.RowCount():
		return bat, nil
	}
	// A projection can reuse the same vector in multiple slots. Never shrink
	// the borrowed child batch in place.
	out, err := op.newOutput(bat)
	if err != nil {
		return nil, err
	}
	if err := out.Union(bat, sels, proc.Mp()); err != nil {
		return nil, err
	}
	return out, nil
}

func (op *UpdateUnique) newOutput(bat *batch.Batch) (*batch.Batch, error) {
	out := batch.NewWithSize(len(bat.Vecs))
	op.ctr.output = out
	out.Attrs = bat.Attrs
	for i, v := range bat.Vecs {
		col, err := vector.NewOffHeapVecWithTypeAndAllocation(*v.GetType(), op.alloc.vector)
		if err != nil {
			return nil, err
		}
		out.Vecs[i] = col
	}
	return out, nil
}
