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
	"io"
	"os"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/spillutil"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/topsites"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(Top)

var _ interface {
	SetAllocationAccount(*mpool.AllocationAccount) error
	ClearAllocationAccount(*mpool.AllocationAccount) error
} = new(Top)

const topSpillThreshold uint64 = 8192 * 2

type rowRef struct {
	offset      int64
	size        int64
	rowIdx      int64
	outputBytes uint64
}

type spillRecordRef struct {
	offset int64
	size   int64
}

type spillWriteFlusher interface {
	io.Writer
	Flush() error
	Free()
}

type container struct {
	// bufMP is the operator's own pool: retained rows, spill output and the
	// accounted views all come from it.
	bufMP *mpool.MPool
	// batMP is the pool ctr.bat was created with.
	batMP *mpool.MPool
	// spillOutMP is the pool spill output batches are created with.
	spillOutMP *mpool.MPool
	n          int // result vector number
	state      vm.CtrState
	sels       []int64
	poses      []int32            // the input column of each ORDER BY key
	batPoses   []int32            // the column of bat of each ORDER BY key
	cmps       vector.SQLCompares // the order of each ORDER BY key
	cmpsStart  int                // leading keys proven equal for every compared row

	// The ORDER BY columns of the batch being processed and of bat.
	inputKeys, retainedKeys []vector.SQLColumn

	limit         uint64
	limitExecutor colexec.ExpressionExecutor

	executorsForOrderColumn []colexec.ExpressionExecutor
	desc                    bool
	topValueZM              objectio.ZoneMap
	bat                     *batch.Batch
	buildBat                *batch.Batch //temp batch, do not need free or reset

	allocationAccount *mpool.AllocationAccount
	// Accounted views of allocationViewPool, built on first use because the
	// account is bound before the operator knows its process pool.
	allocationViewPool     *mpool.MPool
	retainedAllocation     *mpool.MPool
	expressionAllocation   *mpool.MPool
	outputAllocation       *mpool.MPool
	spillAllocation        *spillutil.SpillAllocationAccount
	budget                 *process.ExecutionResourceGeneration
	recoveryCapacity       *process.ExecutionRecoveryCapacity
	recoveryCapacityClass  mpool.AllocationCapacityClass
	recoveryCapacityActive bool
	recoveryCapacityFloor  uint64

	spilling          bool
	boundedResident   bool   // actual schema needs byte admission and reclamation
	residentBytes     uint64 // logical bytes including dead replacement history
	residentByteLimit uint64 // zero uses the production window; instance test seam
	spillFile         *os.File
	spillWriter       spillWriteFlusher
	spillOffset       int64
	spillFDToken      *process.ExecutionSpillFDReservation
	spillDiskToken    *process.ExecutionSpillDiskReservation
	rowRefs           []rowRef

	// streaming eval state for spill mode
	spillOrdered bool         // sels backing contains the final ascending order
	evalCursor   int          // next row index to output in sels
	spillOutBat  *batch.Batch // current chunk output batch, freed on next call
	// evalSpillOutputBytes overrides the production byte ceiling in focused
	// tests. Zero selects evalSpillChunkBytes.
	evalSpillOutputBytes uint64
}

type Top struct {
	Limit         *plan.Expr
	TopValueTag   int32
	OrderedOutput bool
	ctr           container
	Fs            []*plan.OrderBySpec

	vm.OperatorBase
}

func (top *Top) GetOperatorBase() *vm.OperatorBase {
	return &top.OperatorBase
}

func init() {
	reuse.CreatePool(
		func() *Top {
			return &Top{}
		},
		func(a *Top) {
			*a = Top{}
		},
		reuse.DefaultOptions[Top]().
			WithEnableChecker(),
	)
}

func (top Top) TypeName() string {
	return opName
}

func NewArgument() *Top {
	return reuse.Alloc[Top](nil)
}

func (top *Top) WithLimit(limit *plan.Expr) *Top {
	top.Limit = limit
	return top
}

func (top *Top) WithFs(fs []*plan.OrderBySpec) *Top {
	top.Fs = fs
	return top
}

func (top *Top) WithOrderedOutput() *Top {
	top.OrderedOutput = true
	return top
}

func (top *Top) Release() {
	if top != nil {
		reuse.Free(top, nil)
	}
}

func (top *Top) Reset(proc *process.Process, pipelineFailed bool, err error) {
	top.ctr.reset(proc)
}

func (top *Top) Free(proc *process.Process, pipelineFailed bool, err error) {
	top.ctr.free(proc)
}

func (top *Top) SetAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if top == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	return top.ctr.setAllocationAccount(account)
}

func (top *Top) ClearAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if top == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	return top.ctr.clearAllocationAccount(account)
}

func (ctr *container) setAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if ctr == nil || account == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	if ctr.allocationAccount != nil {
		if ctr.allocationAccount == account {
			return nil
		}
		return mpool.ErrAllocationAccountMismatch
	}
	if ctr.bat != nil || ctr.spillOutBat != nil || ctr.limitExecutor != nil ||
		len(ctr.executorsForOrderColumn) != 0 || len(ctr.sels) != 0 ||
		len(ctr.rowRefs) != 0 || ctr.spillFile != nil || ctr.spillWriter != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	recoveryCapacity := process.NewExecutionRecoveryCapacitySlot()
	recoveryClass, err := account.RegisterCapacityController(recoveryCapacity)
	if err != nil {
		return err
	}
	rollbackRecovery := func(cause error) error {
		_ = account.UnregisterCapacityController(recoveryClass, recoveryCapacity)
		return cause
	}
	spill, err := spillutil.NewSpillAllocationAccountWithCapacityClass(
		account,
		mpool.AllocationOwnerTop,
		recoveryClass,
	)
	if err != nil {
		return rollbackRecovery(err)
	}
	ctr.allocationAccount = account
	ctr.allocationViewPool = nil
	ctr.retainedAllocation = nil
	ctr.expressionAllocation = nil
	ctr.outputAllocation = nil
	ctr.spillAllocation = spill
	ctr.recoveryCapacity = recoveryCapacity
	ctr.recoveryCapacityClass = recoveryClass
	return nil
}

func (ctr *container) clearAllocationAccount(
	account *mpool.AllocationAccount,
) error {
	if ctr == nil || ctr.allocationAccount == nil {
		return nil
	}
	if ctr.allocationAccount != account {
		return mpool.ErrAllocationAccountMismatch
	}
	if ctr.bat != nil || ctr.spillOutBat != nil || ctr.limitExecutor != nil ||
		len(ctr.executorsForOrderColumn) != 0 || len(ctr.sels) != 0 ||
		len(ctr.rowRefs) != 0 || ctr.spillFile != nil || ctr.spillWriter != nil ||
		ctr.spillFDToken != nil || ctr.spillDiskToken != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	if err := ctr.clearRecoveryCapacity(account); err != nil {
		return err
	}
	ctr.allocationAccount = nil
	ctr.allocationViewPool = nil
	ctr.retainedAllocation = nil
	ctr.expressionAllocation = nil
	ctr.outputAllocation = nil
	ctr.spillAllocation = nil
	ctr.budget = nil
	return nil
}

// allocationViews builds the accounted views of mp the bound account charges
// through. It is a no-op when no account is bound or the views already view mp.
func (ctr *container) allocationViews(mp *mpool.MPool) error {
	if ctr.allocationAccount == nil || mp == nil ||
		(ctr.allocationViewPool == mp && ctr.retainedAllocation != nil) {
		return nil
	}
	expression, err := mp.WithAccount(
		ctr.allocationAccount,
		mpool.AllocationOwnerTop,
		topsites.TopExpressionData,
		mpool.AllocationCapacityClassDefault,
	)
	if err != nil {
		return err
	}
	retained, err := mp.WithAccount(
		ctr.allocationAccount,
		mpool.AllocationOwnerTop,
		topsites.TopRetainedData,
		ctr.recoveryCapacityClass,
	)
	if err != nil {
		return err
	}
	output, err := mp.WithAccount(
		ctr.allocationAccount,
		mpool.AllocationOwnerTop,
		topsites.TopOutputData,
		ctr.recoveryCapacityClass,
	)
	if err != nil {
		return err
	}
	ctr.allocationViewPool = mp
	ctr.expressionAllocation = expression
	ctr.retainedAllocation = retained
	ctr.outputAllocation = output
	return nil
}

// batPool returns the pool ctr.bat was created with (proc's pool when none).
func (ctr *container) batPool(proc *process.Process) *mpool.MPool {
	if ctr.batMP != nil {
		return ctr.batMP
	}
	return proc.Mp()
}

// spillOutPool returns the pool spill output batches are created with.
func (ctr *container) spillOutPool(proc *process.Process) *mpool.MPool {
	if ctr.spillOutMP != nil {
		return ctr.spillOutMP
	}
	if mp, err := ctr.outputMP(proc); err == nil {
		return mp
	}
	return proc.Mp()
}

// ensureBufMP creates the operator's own pool.
func (ctr *container) ensureBufMP(proc *process.Process) (err error) {
	if ctr.bufMP == nil {
		ctr.bufMP, err = colexec.NewOperatorMPool(proc, "top")
	}
	return err
}

// retainedMP returns the pool retained Top state allocates from: the retained
// view of the operator's own pool, or the own pool when no account is bound.
func (ctr *container) retainedMP(proc *process.Process) (*mpool.MPool, error) {
	if err := ctr.ensureBufMP(proc); err != nil {
		return nil, err
	}
	if ctr.allocationAccount == nil {
		return ctr.bufMP, nil
	}
	if err := ctr.allocationViews(ctr.bufMP); err != nil {
		return nil, err
	}
	return ctr.retainedAllocation, nil
}

// outputMP returns the pool spill output batches allocate from.
func (ctr *container) outputMP(proc *process.Process) (*mpool.MPool, error) {
	if err := ctr.ensureBufMP(proc); err != nil {
		return nil, err
	}
	if ctr.allocationAccount == nil {
		return ctr.bufMP, nil
	}
	if err := ctr.allocationViews(ctr.bufMP); err != nil {
		return nil, err
	}
	return ctr.outputAllocation, nil
}

func (ctr *container) installRecoveryCapacity() error {
	if ctr == nil || ctr.budget == nil || ctr.recoveryCapacity == nil ||
		ctr.recoveryCapacityClass == mpool.AllocationCapacityClassDefault {
		return mpool.ErrAllocationAccountInvalid
	}
	if ctr.recoveryCapacityActive {
		return nil
	}
	if err := ctr.recoveryCapacity.Activate(ctr.budget); err != nil {
		return err
	}
	ctr.recoveryCapacityActive = true
	return nil
}

func (ctr *container) ensureRecoveryCapacity(target uint64) error {
	if ctr == nil || ctr.recoveryCapacity == nil || target == 0 {
		return nil
	}
	if target <= ctr.recoveryCapacityFloor {
		return nil
	}
	if err := ctr.recoveryCapacity.EnsureCapacity(target); err != nil {
		return err
	}
	ctr.recoveryCapacityFloor = target
	return nil
}

func (ctr *container) releaseRecoveryCapacity() error {
	if ctr == nil || ctr.recoveryCapacity == nil || !ctr.recoveryCapacityActive {
		return nil
	}
	if err := ctr.recoveryCapacity.Close(); err != nil {
		return err
	}
	ctr.recoveryCapacityActive = false
	ctr.recoveryCapacityFloor = 0
	return nil
}

func (ctr *container) trimRecoveryCapacity() error {
	if ctr == nil || ctr.recoveryCapacity == nil || !ctr.recoveryCapacityActive {
		return nil
	}
	capacity, err := ctr.recoveryCapacity.TrimUnusedCapacity()
	if err != nil {
		return err
	}
	ctr.recoveryCapacityFloor = capacity
	return nil
}

func (ctr *container) clearRecoveryCapacity(
	account *mpool.AllocationAccount,
) error {
	if ctr == nil || ctr.recoveryCapacity == nil {
		return nil
	}
	if account == nil || account != ctr.allocationAccount ||
		ctr.recoveryCapacityClass == mpool.AllocationCapacityClassDefault {
		return mpool.ErrAllocationAccountInvariant
	}
	if err := ctr.releaseRecoveryCapacity(); err != nil {
		return err
	}
	capacity := ctr.recoveryCapacity
	class := ctr.recoveryCapacityClass
	if err := account.UnregisterCapacityController(class, capacity); err != nil {
		return err
	}
	ctr.recoveryCapacity = nil
	ctr.recoveryCapacityClass = mpool.AllocationCapacityClassDefault
	return nil
}

func (ctr *container) reset(proc *process.Process) {
	if ctr.bat != nil {
		ctr.bat.Clean(ctr.batPool(proc))
		ctr.bat, ctr.batMP = nil, nil
	}
	if ctr.spillOutBat != nil {
		ctr.spillOutBat.Clean(ctr.spillOutPool(proc))
		ctr.spillOutBat, ctr.spillOutMP = nil, nil
	}
	ctr.cleanupSpill(proc)

	ctr.n = 0
	ctr.state = 0
	ctr.poses = nil
	ctr.batPoses = nil
	ctr.inputKeys, ctr.retainedKeys = nil, nil
	ctr.cmps = nil
	ctr.cmpsStart = 0
	ctr.limit = 0
	if ctr.limitExecutor != nil {
		if ctr.allocationAccount != nil {
			ctr.limitExecutor.Free()
			ctr.limitExecutor = nil
		} else {
			ctr.limitExecutor.ResetForNextQuery()
		}
	}
	for i, executor := range ctr.executorsForOrderColumn {
		if executor != nil {
			if ctr.allocationAccount != nil {
				executor.Free()
				ctr.executorsForOrderColumn[i] = nil
			} else {
				executor.ResetForNextQuery()
			}
		}
	}
	if ctr.allocationAccount != nil {
		ctr.executorsForOrderColumn = nil
	}
	ctr.desc = false
	ctr.topValueZM = nil
	ctr.buildBat = nil
	ctr.budget = nil
	_ = ctr.releaseRecoveryCapacity()
}

func (ctr *container) free(proc *process.Process) {
	if ctr.bat != nil {
		ctr.bat.Clean(ctr.batPool(proc))
		ctr.bat, ctr.batMP = nil, nil
	}
	if ctr.spillOutBat != nil {
		ctr.spillOutBat.Clean(ctr.spillOutPool(proc))
		ctr.spillOutBat, ctr.spillOutMP = nil, nil
	}
	ctr.cleanupSpill(proc)
	for i, executor := range ctr.executorsForOrderColumn {
		if executor != nil {
			executor.Free()
			ctr.executorsForOrderColumn[i] = nil
		}
	}
	ctr.executorsForOrderColumn = nil
	if ctr.limitExecutor != nil {
		ctr.limitExecutor.Free()
		ctr.limitExecutor = nil
	}
	ctr.buildBat = nil
	ctr.poses = nil
	ctr.batPoses = nil
	ctr.inputKeys, ctr.retainedKeys = nil, nil
	ctr.cmps = nil
	ctr.cmpsStart = 0
	ctr.budget = nil
	_ = ctr.releaseRecoveryCapacity()
	// Views of the deleted pool are rebuilt on the next pool.
	ctr.allocationViewPool = nil
	colexec.FreeOperatorMPool(&ctr.bufMP)
}

func (ctr *container) cleanupSpill(proc *process.Process) {
	if ctr.spillWriter != nil {
		ctr.spillWriter.Free()
		ctr.spillWriter = nil
	}
	_ = ctr.closeSpillFile()
	if ctr.allocationAccount != nil && proc != nil {
		spillutil.FreeAccountedSlice(ctr.sels, proc.Mp())
		spillutil.FreeAccountedSlice(ctr.rowRefs, proc.Mp())
	}
	ctr.sels = nil
	ctr.rowRefs = nil
	ctr.spilling = false
	ctr.boundedResident = false
	ctr.residentBytes = 0
	ctr.spillOffset = 0
	ctr.spillOrdered = false
	ctr.evalCursor = 0
}

func (ctr *container) closeSpillFile() error {
	var err error
	if ctr.spillFile != nil {
		err = ctr.spillFile.Close()
		ctr.spillFile = nil
	}
	if ctr.spillDiskToken != nil {
		ctr.spillDiskToken.Release()
		ctr.spillDiskToken = nil
	}
	if ctr.spillFDToken != nil {
		ctr.spillFDToken.Release()
		ctr.spillFDToken = nil
	}
	return err
}

// setInputKeys makes the ORDER BY columns of bat.
func (ctr *container) setInputKeys(bat *batch.Batch) {
	ctr.inputKeys = appendKeys(ctr.inputKeys[:0], bat, ctr.poses)
}

// setRetainedKeys makes the ORDER BY columns of ctr.bat.
func (ctr *container) setRetainedKeys() {
	ctr.retainedKeys = appendKeys(ctr.retainedKeys[:0], ctr.bat, ctr.batPoses)
}

func appendKeys(keys []vector.SQLColumn, bat *batch.Batch, poses []int32) []vector.SQLColumn {
	for _, pos := range poses {
		keys = append(keys, vector.NewSQLColumn(bat.Vecs[pos]))
	}
	return keys
}

// compareRetained orders two retained rows by the ORDER BY keys.
func (ctr *container) compareRetained(i, j int64) int {
	start := ctr.cmpsStart
	return ctr.cmps[start:].Compare(ctr.retainedKeys[start:], i, ctr.retainedKeys[start:], j)
}

// compareInput orders an input row against a retained one.
func (ctr *container) compareInput(row, retained int64) int {
	start := ctr.cmpsStart
	return ctr.cmps[start:].Compare(ctr.inputKeys[start:], row, ctr.retainedKeys[start:], retained)
}

// compareInputRows orders two input rows.
func (ctr *container) compareInputRows(i, j int64) int {
	start := ctr.cmpsStart
	return ctr.cmps[start:].Compare(ctr.inputKeys[start:], i, ctr.inputKeys[start:], j)
}

func (ctr *container) Len() int {
	return len(ctr.sels)
}

func (ctr *container) Less(i, j int) bool {
	return ctr.compareRetained(ctr.sels[i], ctr.sels[j]) > 0
}

func (ctr *container) Swap(i, j int) {
	ctr.sels[i], ctr.sels[j] = ctr.sels[j], ctr.sels[i]
}

func (ctr *container) Push(x interface{}) {
	ctr.sels = append(ctr.sels, x.(int64))
}

func (ctr *container) Pop() interface{} {
	n := len(ctr.sels) - 1
	x := ctr.sels[n]
	ctr.sels = ctr.sels[:n]
	return x
}
