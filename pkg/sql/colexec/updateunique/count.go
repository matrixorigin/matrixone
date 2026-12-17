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

package updateunique

import (
	"bytes"
	"context"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type CountMode uint8

const (
	SumWeights CountMode = iota
	CountRows
	CountNonNull
	CountDistinctRowIDs
)

// Count observes one DML stage on its sole local producer. The
// callback records a provisional count in the current compilation attempt;
// it runs once after successful input EOF, never on reset or failure.
type Count struct {
	Mode    CountMode
	Column  int
	Publish func(uint64)
	// Observe is optional for CountRows. It borrows the ordered source
	// column for this call only, before projection can drop it.
	Observe func(*vector.Vector) error
	Self    *IgnoreSelfReferences

	total    uint64
	finished bool
	account  *mpool.AllocationAccount
	rowIDs   *hashmap.StrHashMap
	iter     hashmap.Iterator
	vm.OperatorBase
}

var _ vm.Operator = (*Count)(nil)

func (op *Count) GetOperatorBase() *vm.OperatorBase { return &op.OperatorBase }
func (op *Count) OpType() vm.OpType                 { return vm.UpdateCount }
func (op *Count) TypeName() string                  { return "update_count" }
func (op *Count) String(buf *bytes.Buffer)          { buf.WriteString("update_count") }
func (op *Count) Release()                          {}
func (op *Count) ExecProjection(_ *process.Process, input *batch.Batch) (*batch.Batch, error) {
	return input, nil
}

func (op *Count) ActivatesAllocationAccountLifecycle() bool {
	return op.Mode == CountDistinctRowIDs || op.Self != nil
}

func (op *Count) SetAllocationAccount(account *mpool.AllocationAccount) error {
	if !op.ActivatesAllocationAccountLifecycle() {
		return nil
	}
	if account == nil || account.Handle() == 0 {
		return mpool.ErrAllocationAccountInvalid
	}
	if op.account != nil && op.account != account {
		return mpool.ErrAllocationAccountMismatch
	}
	op.account = account
	return nil
}

func (op *Count) ClearAllocationAccount(account *mpool.AllocationAccount) error {
	if op.account != nil && op.account != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if op.rowIDs != nil || op.Self != nil && op.Self.sets != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	op.account = nil
	return nil
}

func (op *Count) Prepare(_ *process.Process) error {
	if op.Publish == nil || op.Column < 0 || op.Mode > CountDistinctRowIDs {
		return moerr.NewInternalErrorNoCtx("invalid DML count owner")
	}
	if op.Self != nil && (op.Mode != CountRows || op.Observe != nil || op.Self.ForeignKeys < 0 || op.Self.ExternalForeignKeys < 0 || op.Self.Observe == nil) {
		return moerr.NewInternalErrorNoCtx("invalid INSERT IGNORE self reference owner")
	}
	if op.ActivatesAllocationAccountLifecycle() && op.account == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	if op.OpAnalyzer == nil {
		op.OpAnalyzer = process.NewAnalyzer(op.GetIdx(), op.IsFirst, op.IsLast, "update_count")
	} else {
		op.OpAnalyzer.Reset()
	}
	return nil
}

func (op *Count) Call(proc *process.Process) (vm.CallResult, error) {
	if op.finished {
		return vm.CallResult{Status: vm.ExecStop}, nil
	}
	input, err := vm.ChildrenCall(op.GetChildren(0), proc, op.OpAnalyzer)
	if err != nil {
		return vm.CancelResult, err
	}
	if input.Batch == nil {
		if err = context.Cause(proc.Ctx); err != nil {
			return vm.CancelResult, err
		}
		op.finished = true
		op.Publish(op.total)
		return input, nil
	}
	if input.Batch.Last() {
		return vm.CancelResult, moerr.NewInternalErrorNoCtx("unexpected recursive batch in update count")
	}
	if input.Batch.IsEmpty() {
		return input, nil
	}
	if op.Mode != SumWeights {
		if op.Self != nil {
			input.Batch, err = op.Self.filter(proc, op.account, input.Batch, op.Column)
			if err != nil {
				return vm.CancelResult, err
			}
		}
		n := input.Batch.RowCount()
		if op.Observe != nil {
			if op.Column >= len(input.Batch.Vecs) || input.Batch.Vecs[op.Column] == nil || input.Batch.Vecs[op.Column].Length() != n {
				return vm.CancelResult, moerr.NewInternalErrorNoCtx("invalid DML ordinal column")
			}
			if err := op.Observe(input.Batch.Vecs[op.Column]); err != nil {
				return vm.CancelResult, err
			}
		}
		if op.Mode != CountRows {
			if op.Column >= len(input.Batch.Vecs) || input.Batch.Vecs[op.Column] == nil ||
				input.Batch.Vecs[op.Column].Length() != n {
				return vm.CancelResult, moerr.NewInternalErrorNoCtx("invalid DML count column")
			}
			v := input.Batch.Vecs[op.Column]
			n -= v.GetNulls().Count()
			if v.IsConstNull() || n == 0 {
				return input, nil
			}
			if op.Mode == CountDistinctRowIDs {
				if err = op.countRowIDs(proc, v); err != nil {
					return vm.CancelResult, err
				}
				return input, nil
			}
		}
		if n < 0 || uint64(n) > math.MaxUint64-op.total {
			return vm.CancelResult, moerr.NewInternalErrorNoCtx("DML source count overflow")
		}
		op.total += uint64(n)
		return input, nil
	}
	if op.Column >= len(input.Batch.Vecs) || input.Batch.Vecs[op.Column] == nil ||
		input.Batch.Vecs[op.Column].GetType().Oid != types.T_uint64 || input.Batch.Vecs[op.Column].Length() < input.Batch.RowCount() {
		return vm.CancelResult, moerr.NewInternalErrorNoCtx("invalid repeated UPDATE count column")
	}
	counts := input.Batch.Vecs[op.Column]
	for i := 0; i < input.Batch.RowCount(); i++ {
		if i%1024 == 0 {
			if err = context.Cause(proc.Ctx); err != nil {
				return vm.CancelResult, err
			}
		}
		if counts.IsNull(uint64(i)) {
			return vm.CancelResult, moerr.NewInternalErrorNoCtx("null repeated UPDATE count")
		}
		count := vector.GetFixedAtNoTypeCheck[uint64](counts, i)
		if count > math.MaxUint64-op.total {
			return vm.CancelResult, moerr.NewInternalErrorNoCtx("repeated UPDATE count overflow")
		}
		op.total += count
	}
	return input, nil
}

// The conflict join can repeat an old row even across batches. Charge the
// set and iterator to this statement, and exclude unmatched (NULL) rows.
func (op *Count) countRowIDs(proc *process.Process, ids *vector.Vector) error {
	if ids.GetType().Oid != types.T_Rowid {
		return moerr.NewInternalErrorNoCtx("invalid REPLACE old row ID type")
	}
	if op.rowIDs == nil {
		alloc, err := newUpdateKeyLedgerAllocations(op.account)
		if err != nil {
			return err
		}
		op.rowIDs, err = hashmap.NewStrHashMapWithAllocations(false, proc.Mp(), alloc.hash, alloc.iterator)
		if err != nil {
			return err
		}
		op.iter = op.rowIDs.NewIterator()
	}
	for start := 0; start < ids.Length(); start += hashmap.UnitLimit {
		if err := context.Cause(proc.Ctx); err != nil {
			return err
		}
		n := min(hashmap.UnitLimit, ids.Length()-start)
		if _, _, err := op.iter.Insert(start, n, []*vector.Vector{ids}); err != nil {
			return err
		}
	}
	op.total = op.rowIDs.GroupCount()
	return nil
}

func (op *Count) Reset(proc *process.Process, _ bool, _ error) {
	if op.Self != nil {
		op.Self.reset(proc)
	}
	if op.rowIDs != nil {
		hashmap.IteratorClearOwner(op.iter)
		op.rowIDs.Free()
		op.rowIDs, op.iter = nil, nil
	}
	op.total, op.finished = 0, false
}

func (op *Count) Free(proc *process.Process, failed bool, err error) {
	op.Reset(proc, failed, err)
}
