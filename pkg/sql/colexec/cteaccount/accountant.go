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

// Package cteaccount accounts for batches retained by recursive CTE
// operators. Batch metadata and shared buffers make this deliberately
// approximate: it is an OOM circuit breaker, not byte-exact billing.
package cteaccount

import (
	"context"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type Accountant struct {
	budget      *process.CTEMemoryBudget
	reservation *process.CTEMemoryReservation
	retained    uint64
}

type Replacement struct {
	accountant    *Accountant
	ctx           context.Context
	base          uint64
	originalTotal uint64
	active        bool
}

// Bind connects one operator owner to the statement budget. Existing reusable
// cache slots are admitted into a new statement generation at their actual
// allocated size.
func (a *Accountant) Bind(proc *process.Process, cached []*batch.Batch) error {
	budget := proc.GetCTEMemoryBudget()
	if a.reservation != nil && a.budget == budget {
		return nil
	}
	a.Release()
	retained, ok := batchesAllocated(cached)
	if !ok {
		return process.ErrCTEMemoryBudgetInvalid
	}
	reservation, err := budget.Reserve(proc.Ctx, retained)
	if err != nil {
		return err
	}
	a.budget = budget
	a.reservation = reservation
	a.retained = retained
	return nil
}

// BeginReplacement performs admission before copying src into a retained
// cache slot. The source logical payload is added to the current charge because
// the existing slot must remain intact until the replacement commits.
func (a *Accountant) BeginReplacement(ctx context.Context, old, src *batch.Batch) (*Replacement, error) {
	return a.begin(ctx, old, batchLogicalPayload(src))
}

// begin admits estimate more bytes while the old slot is still charged.
func (a *Accountant) begin(ctx context.Context, old *batch.Batch, estimate uint64) (*Replacement, error) {
	if a.reservation == nil {
		return nil, process.ErrCTEMemoryReservationInactive
	}
	oldBytes := batchAllocated(old)
	if oldBytes > a.retained {
		return nil, process.ErrCTEMemoryBudgetInvalid
	}
	base := a.retained - oldBytes
	target, ok := checkedAdd(a.retained, estimate)
	if !ok {
		return nil, process.ErrCTEMemoryBudgetInvalid
	}
	txn := &Replacement{
		accountant:    a,
		ctx:           ctx,
		base:          base,
		originalTotal: a.retained,
		active:        true,
	}
	if target > a.retained {
		if err := a.reservation.Resize(ctx, target); err != nil {
			return nil, err
		}
	}
	return txn, nil
}

// Commit reconciles the estimate to the allocation retained by cached.
func (r *Replacement) Commit(cached *batch.Batch) error {
	if !r.active || r.accountant == nil || r.accountant.reservation == nil {
		return process.ErrCTEMemoryReservationInactive
	}
	target, ok := checkedAdd(r.base, batchAllocated(cached))
	if !ok {
		return process.ErrCTEMemoryBudgetInvalid
	}
	if err := r.accountant.reservation.Resize(r.ctx, target); err != nil {
		return err
	}
	r.accountant.retained = target
	r.active = false
	return nil
}

// Rollback is used when the old cache slot is still intact.
func (r *Replacement) Rollback() {
	if !r.active || r.accountant == nil || r.accountant.reservation == nil {
		return
	}
	_ = r.accountant.reservation.Resize(r.ctx, r.originalTotal)
	r.accountant.retained = r.originalTotal
	r.active = false
}

// Discard is used after a failed copy or reconcile has made the old slot
// unusable and the caller has fully cleaned that slot.
func (r *Replacement) Discard() {
	if !r.active || r.accountant == nil || r.accountant.reservation == nil {
		return
	}
	_ = r.accountant.reservation.Resize(r.ctx, r.base)
	r.accountant.retained = r.base
	r.active = false
}

func (a *Accountant) Release() {
	if a.reservation != nil {
		a.reservation.Release()
	}
	a.budget = nil
	a.reservation = nil
	a.retained = 0
}

func (a *Accountant) Retained() uint64 {
	return a.retained
}

func batchLogicalPayload(bat *batch.Batch) uint64 {
	if bat == nil || bat.Last() {
		return 0
	}
	size := bat.Size()
	if size <= 0 {
		return 0
	}
	return uint64(size)
}

// selectedPayload estimates the payload of the selected rows of bat.
func selectedPayload(bat *batch.Batch, selectedRows *bitmap.Bitmap) uint64 {
	payload := batchLogicalPayload(bat)
	if selectedRows == nil || bat.RowCount() == 0 {
		return payload
	}
	return uint64(float64(payload) * float64(selectedRows.Count()) / float64(bat.RowCount()))
}

func batchAllocated(bat *batch.Batch) uint64 {
	if bat == nil || bat.Last() {
		return 0
	}
	allocated := bat.Allocated()
	if allocated <= 0 {
		return 0
	}
	return uint64(allocated)
}

func batchesAllocated(bats []*batch.Batch) (uint64, bool) {
	var total uint64
	for _, bat := range bats {
		var ok bool
		total, ok = checkedAdd(total, batchAllocated(bat))
		if !ok {
			return 0, false
		}
	}
	return total, true
}

func checkedAdd(left, right uint64) (uint64, bool) {
	if right > math.MaxUint64-left {
		return 0, false
	}
	return left + right, true
}

// AppendRows adds the selected rows of src to the batch in a cache slot. After
// an error the slot is empty.
func (a *Accountant) AppendRows(proc *process.Process, analyzer process.Analyzer, cached []*batch.Batch, index int, src *batch.Batch, selectedRows *bitmap.Bitmap) error {
	dst := cached[index]
	replacement, err := a.begin(proc.Ctx, dst, selectedPayload(src, selectedRows))
	if err != nil {
		return err
	}
	before := dst.Allocated()
	if err = dst.UnionByMask(src, selectedRows, proc.Mp()); err == nil {
		err = replacement.Commit(dst)
	}
	if err != nil {
		dst.Clean(proc.Mp())
		cached[index] = nil
		replacement.Discard()
		return err
	}
	if grown := dst.Allocated() - before; grown > 0 {
		analyzer.Alloc(int64(grown))
	}
	return nil
}

// copyRows copies the selected rows of src, or all of them when selectedRows is
// nil. The copy takes the memory of the rows it has, not that of src.
func copyRows(src *batch.Batch, selectedRows *bitmap.Bitmap, mp *mpool.MPool) (*batch.Batch, error) {
	if selectedRows == nil {
		return src.Dup(mp)
	}
	dst := batch.NewWithTypes(src.Types(), mp)
	dst.Recursive, dst.ShuffleIDX = src.Recursive, src.ShuffleIDX
	if err := dst.UnionByMask(src, selectedRows, mp); err != nil {
		dst.Clean(mp)
		return nil, err
	}
	return dst, nil
}

// CacheBatch replaces a retained CTE cache slot while preserving memory accounting.
// A nil selectedRows disables filtering; an empty bitmap retains no rows.
func (a *Accountant) CacheBatch(proc *process.Process, analyzer process.Analyzer, freeBats *[]*batch.Batch, index int, src *batch.Batch, selectedRows *bitmap.Bitmap) (*batch.Batch, error) {
	var cached *batch.Batch
	if index < len(*freeBats) {
		cached = (*freeBats)[index]
	}
	replacement, err := a.begin(proc.Ctx, cached, selectedPayload(src, selectedRows))
	if err != nil {
		return nil, err
	}

	if index == len(*freeBats) {
		appBat, err := copyRows(src, selectedRows, proc.Mp())
		if err != nil {
			replacement.Rollback()
			return nil, err
		}
		if err = replacement.Commit(appBat); err != nil {
			appBat.Clean(proc.Mp())
			replacement.Discard()
			return nil, err
		}
		analyzer.Alloc(int64(appBat.Size()))
		*freeBats = append(*freeBats, appBat)
		return appBat, nil
	}

	if !src.Last() && sameBatchSchema(cached, src) {
		cached.CleanOnlyData()
		appBat, err := cached, error(nil)
		if selectedRows != nil {
			err = cached.UnionByMask(src, selectedRows, proc.Mp())
		} else if appBat, err = cached.AppendWithCopy(proc.Ctx, proc.Mp(), src); err == nil {
			appBat.SetRowCount(src.RowCount())
		}
		if err != nil {
			cached.Clean(proc.Mp())
			(*freeBats)[index] = nil
			replacement.Discard()
			return nil, err
		}
		appBat.Recursive = src.Recursive
		appBat.ShuffleIDX = src.ShuffleIDX
		if err = replacement.Commit(appBat); err != nil {
			appBat.Clean(proc.Mp())
			(*freeBats)[index] = nil
			replacement.Discard()
			return nil, err
		}
		return appBat, nil
	}

	// A reused slot may have a different schema after Reset.
	appBat, err := copyRows(src, selectedRows, proc.Mp())
	if err != nil {
		replacement.Rollback()
		return nil, err
	}
	if err = replacement.Commit(appBat); err != nil {
		appBat.Clean(proc.Mp())
		replacement.Rollback()
		return nil, err
	}
	analyzer.Alloc(int64(appBat.Size()))
	if cached != nil {
		cached.Clean(proc.Mp())
	}
	(*freeBats)[index] = appBat
	return appBat, nil
}

func sameBatchSchema(left, right *batch.Batch) bool {
	if left == nil || right == nil || len(left.Vecs) != len(right.Vecs) {
		return false
	}
	for i := range left.Vecs {
		if left.Vecs[i] == nil || right.Vecs[i] == nil ||
			!left.Vecs[i].GetType().Eq(*right.Vecs[i].GetType()) {
			return false
		}
	}
	return true
}
