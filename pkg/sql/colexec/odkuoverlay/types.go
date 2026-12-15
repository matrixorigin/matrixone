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
	"bytes"
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	opName                                              = "odku_overlay"
	odkuOverlayAllocationSiteState mpool.AllocationSite = 10
)

// BaseStorageRow represents a single committed (or same-txn workspace) row
// read from the target base table.
type BaseStorageRow struct {
	RowID  types.Rowid
	Values []*vector.Vector // one 1-row owned vector per base non-rowid column (0..M-1)
}

// Free releases all owned column vectors in the storage row.
func (r *BaseStorageRow) Free(mp *mpool.MPool) {
	if r == nil {
		return
	}
	for i, v := range r.Values {
		if v != nil {
			v.Free(mp)
			r.Values[i] = nil
		}
	}
	r.Values = nil
}

// UKStorageEntry represents a single entry read from a hidden secondary UNIQUE
// index table: (indexed key bytes, owner base PK vector of length 1, index rowid).
type UKStorageEntry struct {
	KeyBytes   string
	OwnerPKVec *vector.Vector // length-1 owned vector of base PK type
	RowID      types.Rowid
}

// Free releases the owned OwnerPKVec.
func (e *UKStorageEntry) Free(mp *mpool.MPool) {
	if e != nil && e.OwnerPKVec != nil {
		e.OwnerPKVec.Free(mp)
		e.OwnerPKVec = nil
	}
}

// TableReader abstracts point/scan storage probes for OdkuOverlay so production
// reads from disttae with TxnOffset and unit tests can inject deterministic fixtures.
type TableReader interface {
	// LookupBaseByPK looks up rows matching the single non-NULL key at pkVec[0].
	// Returns owned BaseStorageRows allocated from mp (caller frees).
	LookupBaseByPK(
		ctx context.Context,
		proc *process.Process,
		mp *mpool.MPool,
		pkVec *vector.Vector,
		canonicalKey string,
		pointEligible bool,
	) ([]BaseStorageRow, error)

	// LookupUKByKey looks up entries in maintained unique index uIdx matching
	// the single non-NULL key at keyVec[0]. Returns owned UKStorageEntries (caller frees).
	LookupUKByKey(
		ctx context.Context,
		proc *process.Process,
		mp *mpool.MPool,
		uIdx int,
		keyVec *vector.Vector,
		canonicalKey string,
		pointEligible bool,
	) ([]UKStorageEntry, error)
}

// OdkuOverlay is a coordinator-local unary operator that executes
// INSERT [IGNORE] ... ON DUPLICATE KEY UPDATE statements modifying secondary
// UNIQUE keys strictly sequentially against an in-memory rowStore and per-UK
// overlay maps, then emits finalized base + unique-index rows for MULTI_UPDATE.
type OdkuOverlay struct {
	vm.OperatorBase

	Ctx       *plan.OdkuOverlayCtx
	Engine    engine.Engine
	TxnOffset int
	Reader    TableReader

	// UpdateExpressions evaluates correlated-subquery UPDATE assignments via
	// dependent.OdkuOverlayKernel. Returning (nil, nil) signals ExecYield.
	UpdateExpressions func(*process.Process, *batch.Batch, *batch.Batch) ([]*vector.Vector, error)

	allocationAccount *mpool.AllocationAccount
	stateAllocation   *mpool.AccountBinding
	ctr               container
}

var _ vm.Operator = (*OdkuOverlay)(nil)

func NewArgument() *OdkuOverlay {
	return &OdkuOverlay{}
}

func (op *OdkuOverlay) GetOperatorBase() *vm.OperatorBase {
	return &op.OperatorBase
}

func (op *OdkuOverlay) OpType() vm.OpType {
	return vm.OdkuOverlay
}

func (op *OdkuOverlay) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
}

func (op *OdkuOverlay) SetAllocationAccount(account *mpool.AllocationAccount) error {
	if account == nil {
		return nil
	}
	if op.allocationAccount == account {
		return nil
	}
	binding, err := mpool.NewAccountBinding(account, mpool.AllocationOwnerDML, odkuOverlayAllocationSiteState)
	if err != nil {
		return err
	}
	op.allocationAccount = account
	op.stateAllocation = binding
	return nil
}

func (op *OdkuOverlay) ClearAllocationAccount(_ *mpool.AllocationAccount) error {
	op.allocationAccount = nil
	op.stateAllocation = nil
	return nil
}

func (op *OdkuOverlay) stateMP(proc *process.Process) (*mpool.MPool, error) {
	if op.stateAllocation != nil {
		return op.stateAllocation.MP(proc.Mp())
	}
	return proc.Mp(), nil
}

func (op *OdkuOverlay) Release() {
	op.Ctx = nil
	op.Engine = nil
	op.Reader = nil
	op.UpdateExpressions = nil
	op.allocationAccount = nil
}

type execState uint8

const (
	stateDrainInput execState = iota
	stateEmitRows
	stateDone
)

type container struct {
	state execState

	retainedMP *mpool.MPool
	reader     TableReader
	store      *rowStore

	// Input borrow state (strictly borrowed across ExecYield; never Clean!).
	curInBat  *batch.Batch
	curRowIdx int
	inRowBat  *batch.Batch
	inRowCfs  []func(*vector.Vector, *vector.Vector, int64, int) error

	// Suspended dependent-update state when UpdateExpressions yields.
	updateSuspended   bool
	pendingTargetSlot int32

	// Owned single-row workBat for Env B / Env C evaluation.
	// workBatOwnedVecs[j] is allocated once on retainedMP and ALWAYS restored
	// into workBat.Vecs[j] via defer before updater close or batch clean.
	workBat          *batch.Batch
	workBatOwnedVecs []*vector.Vector

	// Compiled expression executors.
	inputPkExec    colexec.ExpressionExecutor
	basePkExec     colexec.ExpressionExecutor
	ukInputExecs   []colexec.ExpressionExecutor
	ukCurrentExecs []colexec.ExpressionExecutor
	updateExecs    []colexec.ExpressionExecutor
	rowCheckExecs  []colexec.ExpressionExecutor

	// Statement-local ODKU LAST_INSERT_ID() summary (flushed only on terminal EOF).
	odkuSummary process.ODKUResultSummary

	// Emit cursor and reusable output batch.
	emitSlotIdx   int32
	oldUKResolved bool
	rbat          *batch.Batch
	outTypes      []types.Type
}
