// Copyright 2023 Matrix Origin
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

package lockop

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/trace"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

var (
	retryError                 = moerr.NewTxnNeedRetryNoCtx()
	retryWithDefChangedError   = moerr.NewTxnNeedRetryWithDefChangedNoCtx()
	defaultWaitTimeOnRetryLock = time.Second
	// Keep backend/CN-restart retries bounded so abnormal txns fail instead of
	// holding CN resources for hours while the outer statement context is still alive.
	defaultMaxWaitTimeOnRetryBackendLock = 10 * time.Second
	lockRetryMemoryBackoff               = 5 * time.Second
	lockRetryHighMemoryPercent           = uint64(80)
	lockRetryCriticalMemoryPercent       = uint64(90)
	getLockRetryMemoryPressureLevel      = defaultLockRetryMemoryPressureLevel
	lockRetryHighMemorySlots             = make(chan struct{}, 16)
)

const opName = "lock_op"

func (lockOp *LockOp) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": lock-op(")
	n := len(lockOp.targets) - 1
	for idx, target := range lockOp.targets {
		buf.WriteString(fmt.Sprintf("%d-%d-%d",
			target.tableID,
			target.primaryColumnIndexInBatch,
			target.refreshTimestampIndexInBatch))
		if idx < n {
			buf.WriteString(",")
		}
	}
	buf.WriteString(")")
}

func (lockOp *LockOp) OpType() vm.OpType {
	return vm.LockOp
}

func (lockOp *LockOp) Prepare(proc *process.Process) error {
	if lockOp.NoWait {
		txnOp := proc.GetTxnOperator()
		if txnOp == nil || !txnOp.Txn().IsPessimistic() {
			return moerr.NewNotSupported(proc.Ctx, "NOWAIT requires pessimistic transactions")
		}
		if proc.GetLockService() == nil {
			return moerr.NewNotSupported(proc.Ctx, "NOWAIT requires lock service")
		}
		if len(lockOp.targets) != 1 {
			return moerr.NewNotSupported(proc.Ctx, "NOWAIT requires a single lock target")
		}
		for _, target := range lockOp.targets {
			if !target.requireExactRows || target.lockTable || target.lockTableAtTheEnd {
				return moerr.NewNotSupported(proc.Ctx, "NOWAIT requires exact row lock targets")
			}
		}
	}
	if lockOp.OpAnalyzer == nil {
		lockOp.OpAnalyzer = process.NewAnalyzer(lockOp.GetIdx(), lockOp.IsFirst, lockOp.IsLast, "lock_op")
	} else {
		lockOp.OpAnalyzer.Reset()
	}

	if len(lockOp.ctr.fetchers) == 0 {
		lockOp.logger = getLogger(proc.GetService())
		lockOp.ctr.fetchers = make([]FetchLockRowsFunc, 0, len(lockOp.targets))
		for idx := range lockOp.targets {
			lockOp.ctr.fetchers = append(lockOp.ctr.fetchers,
				GetFetchRowsFunc(lockOp.targets[idx].primaryColumnType))
		}
	}
	if len(lockOp.ctr.relations) == 0 {
		lockOp.ctr.relations = make([]engine.Relation, len(lockOp.targets))
	}
	for i, target := range lockOp.targets {
		if target.objRef == nil {
			continue
		}
		if lockOp.ctr.relations[i] == nil {
			rel, err := colexec.GetRelAndPartitionRelsByObjRef(proc.Ctx, proc, lockOp.engine, target.objRef)
			if err != nil {
				return err
			}
			lockOp.ctr.relations[i] = rel
		} else if err := lockOp.ctr.relations[i].Reset(proc.GetTxnOperator()); err != nil {
			return err
		}
	}
	if lockOp.ctr.parker == nil {
		lockOp.ctr.parker = types.NewPacker()
	} else {
		lockOp.ctr.parker.Reset()
	}
	return nil
}

// Call the lock op is used to add locks into lockservice of the Table operated by the
// current transaction under a pessimistic transaction.
//
// In RC's transaction mode, after successful locking, if an accessed data is found to be
// concurrently modified by other transactions, a Timestamp column will be put on the output
// vectors for querying the latest data, and subsequent op needs to check this column to check
// whether the latest data needs to be read.
func (lockOp *LockOp) Call(proc *process.Process) (vm.CallResult, error) {
	txnOp := proc.GetTxnOperator()
	if txnOp == nil || !txnOp.Txn().IsPessimistic() {
		if lockOp.NoWait {
			return vm.CallResult{}, moerr.NewNotSupported(proc.Ctx, "NOWAIT requires pessimistic transactions")
		}
		return vm.Exec(lockOp.GetChildren(0), proc)
	}
	if lockOp.NoWait {
		if proc.GetLockService() == nil {
			return vm.CallResult{}, moerr.NewNotSupported(proc.Ctx, "NOWAIT requires lock service")
		}
		return callNoWait(proc, lockOp)
	}

	// for the case like `select for update`, need to lock whole batches before send it to next operator
	// currently, this is implemented by blocking a output operator below, instead of calling func callBlocking
	return callNonBlocking(proc, lockOp)
}

// callNoWait collects all candidate batches for a single-target NOWAIT scan
// up to MaxLockRowCount before issuing one atomic FastFail row-lock request.
// Rejecting overflow before Dup or Lock guarantees single-attempt exact-row
// atomicity (zero partial user-row grants or premature point upgrades on
// direct conflict or overflow) with bounded memory. Grants already acquired by
// an earlier statement, catalog metadata pre-lock (lockMeta), or an earlier RC
// snapshot-refresh attempt (ErrTxnNeedRetry) remain transaction-owned in
// activeTxn until COMMIT or ROLLBACK (matching upstream/main without a per-key
// unlock ledger or row-level unlock RPC).
func callNoWait(
	proc *process.Process,
	lockOp *LockOp,
) (vm.CallResult, error) {
	lockOp.cleanNoWaitOutput(proc)
	analyzer := lockOp.OpAnalyzer

	if !lockOp.ctr.noWaitCollected {
		lockOp.ctr.noWaitCollected = true
		maxRows := int(proc.GetLockService().GetConfig().MaxLockRowCount)
		for {
			result, err := vm.ChildrenCall(lockOp.GetChildren(0), proc, analyzer)
			if err != nil {
				lockOp.cleanNoWaitBatches(proc)
				return result, err
			}
			if result.Batch == nil {
				break
			}
			if result.Batch.IsEmpty() {
				continue
			}
			rowCount := int64(result.Batch.RowCount())
			if maxRows > 0 && lockOp.ctr.lockCount+rowCount > int64(maxRows) {
				lockOp.cleanNoWaitBatches(proc)
				return vm.CallResult{}, moerr.NewNotSupportedf(
					proc.Ctx,
					"NOWAIT cannot lock more than %d rows atomically",
					maxRows,
				)
			}
			dup, err := result.Batch.Dup(proc.Mp())
			if err != nil {
				lockOp.cleanNoWaitBatches(proc)
				return result, err
			}
			lockOp.ctr.noWaitBatches = append(lockOp.ctr.noWaitBatches, dup)
			lockOp.ctr.lockCount += rowCount
		}

		if len(lockOp.ctr.noWaitBatches) == 0 {
			if lockOp.ctr.retryError == nil {
				if err := lockTalbeIfLockCountIsZero(proc, lockOp); err != nil {
					return vm.CallResult{}, err
				}
			}
			return vm.CallResult{Batch: nil, Status: vm.ExecStop}, lockOp.ctr.retryError
		}

		var err error
		if len(lockOp.ctr.noWaitBatches) == 1 {
			err = performLock(lockOp.ctr.noWaitBatches[0], proc, lockOp, analyzer, -1)
		} else {
			var lockBat *batch.Batch
			lockBat, err = combineNoWaitLockBatches(proc, lockOp.targets, lockOp.ctr.noWaitBatches)
			if err == nil {
				defer lockBat.Clean(proc.Mp())
				err = performLock(lockBat, proc, lockOp, analyzer, -1)
				if err == nil {
					err = distributeNoWaitRefreshTS(proc, lockOp.targets, lockBat, lockOp.ctr.noWaitBatches)
				}
			}
		}
		if err != nil {
			lockOp.cleanNoWaitBatches(proc)
			return vm.CallResult{}, err
		}
		if lockOp.ctr.retryError != nil {
			retryErr := lockOp.ctr.retryError
			lockOp.cleanNoWaitBatches(proc)
			return vm.CallResult{}, retryErr
		}
	}

	if lockOp.ctr.noWaitNextIdx >= len(lockOp.ctr.noWaitBatches) {
		lockOp.ctr.noWaitBatches = nil
		lockOp.ctr.noWaitNextIdx = 0
		return vm.CallResult{Batch: nil, Status: vm.ExecStop}, nil
	}

	bat := lockOp.ctr.noWaitBatches[lockOp.ctr.noWaitNextIdx]
	lockOp.ctr.noWaitBatches[lockOp.ctr.noWaitNextIdx] = nil
	lockOp.ctr.noWaitNextIdx++
	lockOp.ctr.noWaitOutput = bat
	return vm.CallResult{Batch: bat, Status: vm.ExecNext}, nil
}

func combineNoWaitLockBatches(
	proc *process.Process,
	targets []lockTarget,
	batches []*batch.Batch,
) (*batch.Batch, error) {
	maxVecs := 0
	totalRows := 0
	for _, b := range batches {
		if len(b.Vecs) > maxVecs {
			maxVecs = len(b.Vecs)
		}
		totalRows += b.RowCount()
	}
	combined := batch.NewWithSize(maxVecs)
	mp := proc.Mp()

	copyCol := func(colIdx int32) error {
		if colIdx < 0 || int(colIdx) >= maxVecs || combined.GetVector(colIdx) != nil {
			return nil
		}
		src0 := batches[0].GetVector(colIdx)
		if src0 == nil {
			return nil
		}
		dst := vector.NewOffHeapVecWithType(*src0.GetType())
		for _, b := range batches {
			if err := dst.UnionBatch(b.GetVector(colIdx), 0, b.RowCount(), nil, mp); err != nil {
				dst.Free(mp)
				return err
			}
		}
		combined.SetVector(colIdx, dst)
		return nil
	}

	for _, target := range targets {
		for _, col := range [2]int32{target.primaryColumnIndexInBatch, target.partitionColumnIndexInBatch} {
			if err := copyCol(col); err != nil {
				combined.Clean(mp)
				return nil, err
			}
		}
		if idx := target.refreshTimestampIndexInBatch; idx >= 0 && int(idx) < maxVecs && combined.GetVector(idx) == nil {
			if src := batches[0].GetVector(idx); src != nil {
				combined.SetVector(idx, vector.NewOffHeapVecWithType(*src.GetType()))
			}
		}
	}
	combined.SetRowCount(totalRows)
	return combined, nil
}

func distributeNoWaitRefreshTS(
	proc *process.Process,
	targets []lockTarget,
	combined *batch.Batch,
	batches []*batch.Batch,
) error {
	if proc.Base.TxnClient == nil || !proc.Base.TxnClient.RefreshExpressionEnabled() {
		return nil
	}
	seen := make(map[int32]struct{}, len(targets))
	for _, target := range targets {
		idx := target.refreshTimestampIndexInBatch
		if idx < 0 {
			continue
		}
		if _, dup := seen[idx]; dup {
			continue
		}
		seen[idx] = struct{}{}
		src := combined.GetVector(idx)
		if src == nil || src.Length() == 0 {
			continue
		}
		offset := 0
		for _, b := range batches {
			n := b.RowCount()
			if err := b.GetVector(idx).UnionBatch(src, int64(offset), n, nil, proc.Mp()); err != nil {
				return err
			}
			offset += n
		}
	}
	return nil
}

func (lockOp *LockOp) cleanNoWaitOutput(proc *process.Process) {
	if lockOp.ctr.noWaitOutput != nil {
		if proc != nil {
			lockOp.ctr.noWaitOutput.Clean(proc.Mp())
		}
		lockOp.ctr.noWaitOutput = nil
	}
}

func (lockOp *LockOp) cleanNoWaitBatches(proc *process.Process) {
	lockOp.cleanNoWaitOutput(proc)
	for i := lockOp.ctr.noWaitNextIdx; i < len(lockOp.ctr.noWaitBatches); i++ {
		if lockOp.ctr.noWaitBatches[i] != nil {
			if proc != nil {
				lockOp.ctr.noWaitBatches[i].Clean(proc.Mp())
			}
			lockOp.ctr.noWaitBatches[i] = nil
		}
	}
	lockOp.ctr.noWaitBatches = nil
	lockOp.ctr.noWaitNextIdx = 0
	lockOp.ctr.noWaitCollected = false
}

func callNonBlocking(
	proc *process.Process,
	lockOp *LockOp) (vm.CallResult, error) {
	analyzer := lockOp.OpAnalyzer

	for {
		result, err := vm.ChildrenCall(lockOp.GetChildren(0), proc, analyzer)
		if err != nil {
			return result, err
		}

		if result.Batch == nil {
			if lockOp.ctr.retryError == nil {
				if err := lockTalbeIfLockCountIsZero(proc, lockOp); err != nil {
					return result, err
				}
			}
			return result, lockOp.ctr.retryError
		}
		if !result.Batch.IsEmpty() {
			lockOp.ctr.lockCount += int64(result.Batch.RowCount())
			if lockOp.SkipLocked {
				if err := lockAvailableRows(result.Batch, proc, lockOp, analyzer); err != nil {
					return result, err
				}
				if result.Batch.IsEmpty() {
					continue
				}
			} else if err := performLock(result.Batch, proc, lockOp, analyzer, -1); err != nil {
				return result, err
			}
		}

		if lockOp.ctr.retryError == nil {
			return result, nil
		}
		// Finish acquiring the remaining locks before retrying, but do not
		// forward batches from the outdated snapshot. An early-stopping parent
		// such as LIMIT may otherwise never call us again to observe the error.
	}
}

// A fast-fail batch cannot identify which keys it acquired. Probe one
// exact row at a time, preserving row order and propagating all other errors.
func lockAvailableRows(bat *batch.Batch, proc *process.Process, op *LockOp, analyzer process.Analyzer) error {
	if len(op.targets) != 1 || !op.targets[0].requireExactRows || op.targets[0].lockTable {
		return moerr.NewNotSupported(proc.Ctx, "SKIP LOCKED requires exact row locks")
	}
	target := op.targets[0]
	pk := target.primaryColumnIndexInBatch
	refresh := target.refreshTimestampIndexInBatch
	// The refresh vector starts empty and performLock appends only for
	// successful rows. Window only the input key, never that output vector.
	one := batch.NewWithSize(len(bat.Vecs))
	one.SetRowCount(1)
	if refresh >= 0 {
		one.SetVector(refresh, bat.GetVector(refresh))
	}
	keep := make([]int64, 0, bat.RowCount())
	for i := 0; i < bat.RowCount(); i++ {
		key, err := bat.GetVector(pk).Window(i, i+1)
		if err != nil {
			return err
		}
		one.SetVector(pk, key)
		err = performLock(one, proc, op, analyzer, 0)
		key.Free(proc.Mp())
		if moerr.IsMoErrCode(err, moerr.ErrLockConflict) {
			continue
		}
		if err != nil {
			return err
		}
		keep = append(keep, int64(i))
	}
	if len(keep) != bat.RowCount() {
		seen := make(map[*vector.Vector]bool, len(bat.Vecs))
		for idx, v := range bat.Vecs {
			if int32(idx) != refresh && v != nil && !seen[v] {
				v.Shrink(keep, false)
				seen[v] = true
			}
		}
		bat.SetRowCount(len(keep))
	}
	return nil
}

func mergeableLockTargets(left, right lockTarget) bool {
	return left.mode == lock.LockMode_Shared && right.mode == lock.LockMode_Shared &&
		left.tableID == right.tableID &&
		left.primaryColumnType == right.primaryColumnType && left.filter == nil && right.filter == nil &&
		!left.lockTable && !right.lockTable && left.lockRows == nil && right.lockRows == nil &&
		left.changeDef == right.changeDef &&
		left.partitionColumnIndexInBatch == right.partitionColumnIndexInBatch &&
		left.refreshTimestampIndexInBatch == right.refreshTimestampIndexInBatch
}

func (lockOp *LockOp) hasNewVersionInRangeForTargets(group []int, observation *resource.LockReadObservation) hasNewVersionInRangeFunc {
	return func(
		proc *process.Process,
		_ engine.Relation,
		analyzer process.Analyzer,
		tableID uint64,
		eng engine.Engine,
		bat *batch.Batch,
		_ int32,
		_ int32,
		from timestamp.Timestamp,
		to timestamp.Timestamp,
	) (bool, error) {
		opts := LockOptions{hasNewVersionInRangeFunc: lockOp.ctr.hasNewVersionInRange, lockRead: observation}
		for _, groupIdx := range group {
			groupTarget := lockOp.targets[groupIdx]
			changed, err := opts.checkPKVersions(
				proc,
				lockOp.ctr.relations[groupIdx],
				analyzer,
				tableID,
				eng,
				bat,
				groupTarget.primaryColumnIndexInBatch,
				groupTarget.partitionColumnIndexInBatch,
				from,
				to,
			)
			if err != nil || changed {
				return changed, err
			}
		}
		return false, nil
	}
}

// if input vec is not allnull and has null, return a copy vector without null value
func getVec(proc *process.Process, vec *vector.Vector) (*vector.Vector, error) {
	if vec.HasNull() {
		nulls := vec.GetNulls()
		newVec := vector.NewOffHeapVecWithType(*vec.GetType())
		for i := 0; i < vec.Length(); i++ {
			if !nulls.Contains(uint64(i)) {
				if err := vector.AppendBytes(newVec, nil, true, proc.Mp()); err != nil {
					newVec.Free(proc.GetMPool())
					return nil, err
				}
				if err := newVec.Copy(vec, int64(newVec.Length()-1), int64(i), proc.GetMPool()); err != nil {
					newVec.Free(proc.GetMPool())
					return nil, err
				}
			}
		}
		return newVec, nil
	}
	return vec, nil
}

func performLock(
	bat *batch.Batch,
	proc *process.Process,
	lockOp *LockOp,
	analyzer process.Analyzer,
	targetIdx int,
) error {
	needRetry := false
	consumed := make([]bool, len(lockOp.targets))
	for idx, target := range lockOp.targets {
		if consumed[idx] {
			continue
		}
		if targetIdx != -1 && targetIdx != idx {
			continue
		}
		group := []int{idx}
		// Shared targets must remain independent row locks. Combining them into
		// a full range lock can require lockservice to merge ranges that are
		// already held by multiple foreign-key validation transactions.
		if targetIdx == -1 && target.mode != lock.LockMode_Shared &&
			target.filter == nil && !target.lockTable && target.lockRows == nil {
			for next := idx + 1; next < len(lockOp.targets); next++ {
				candidate := lockOp.targets[next]
				if !mergeableLockTargets(target, candidate) {
					continue
				}
				group = append(group, next)
				consumed[next] = true
			}
		}
		primaryIdx := idx
		if len(group) > 1 {
			primaryIdx = -1
			for _, groupIdx := range group {
				vec := bat.GetVector(lockOp.targets[groupIdx].primaryColumnIndexInBatch)
				if vec != nil && !vec.AllNull() {
					primaryIdx = groupIdx
					break
				}
			}
			if primaryIdx == -1 {
				continue
			}
		}
		target = lockOp.targets[primaryIdx]
		if proc.GetTxnOperator().LockSkipped(target.tableID, target.mode) {
			if lockOp.NoWait {
				return moerr.NewNotSupported(proc.Ctx, "NOWAIT cannot bypass physical lock admission")
			}
			if _, marked := defines.QueryPublicationSourcePublisher(proc.Ctx); marked && target.requireExactRows {
				return moerr.NewInternalError(proc.Ctx, "query publication publisher lock was skipped")
			}
			continue
		}
		lockOp.logger.Debug("lock",
			zap.Uint64("table", target.tableID),
			zap.Bool("filter", target.filter != nil),
			zap.Int32("filter-col", target.filterColIndexInBatch),
			zap.Int32("primary-index", target.primaryColumnIndexInBatch))
		var filterCols []int32
		// For partitioned tables, filter is not nil
		// no function call AddLockTargetWithPartition to set target.filter, so next code is unused
		/* 		if target.filter != nil {
			srcVec := bat.GetVector(target.filterColIndexInBatch)
			vec, err := getVec(proc, srcVec)
			if err != nil {
				return err
			}
			filterCols = vector.MustFixedColWithTypeCheck[int32](vec)
			if srcVec != vec {
				vec.Free(proc.GetMPool())
			}
			for _, value := range filterCols {
				// has Illegal Partition index
				if value == -1 {
					return moerr.NewInvalidInput(proc.Ctx, "Table has no partition for value from column_list")
				}
			}
		} */
		fetchRows := lockOp.ctr.fetchers[primaryIdx]
		// Multiple targets in one physical lock namespace cannot be locked
		// incrementally without making the result depend on target and input-batch
		// order. Use one full-domain range lock for the group. This keeps the
		// operator streaming and bounds memory independently of input size.
		lockTable := target.lockTable || len(group) > 1
		lockReadRoot := resource.LockReadRootFromContext(proc.Ctx)
		var observation *resource.LockReadObservation
		if lockReadRoot != nil {
			observation = &resource.LockReadObservation{}
		}
		hasNewVersionInRangeFunc := lockOp.ctr.hasNewVersionInRange
		if len(group) > 1 {
			hasNewVersionInRangeFunc = lockOp.hasNewVersionInRangeForTargets(group, observation)
		}
		opts := DefaultLockOptions(lockOp.ctr.parker)
		opts.forShare = target.forShare
		opts.requireExactRows = target.requireExactRows
		opts.skipLocked = lockOp.SkipLocked
		opts.noWait = lockOp.NoWait
		locked, defChanged, refreshTS, err := doLock(
			proc.Ctx,
			lockOp.engine,
			analyzer,
			lockOp.ctr.relations[primaryIdx],
			target.tableID,
			proc,
			bat,
			target.primaryColumnIndexInBatch,
			target.primaryColumnType,
			target.partitionColumnIndexInBatch,
			opts.withLockRead(lockReadRoot, observation).
				WithLockMode(target.mode).
				WithFetchLockRowsFunc(fetchRows).
				WithMaxBytesPerLock(int(proc.GetLockService().GetConfig().MaxLockRowCount)).
				WithFilterRows(target.filter, filterCols).
				WithLockTable(lockTable, target.changeDef).
				WithHasNewVersionInRangeFunc(hasNewVersionInRangeFunc),
		)
		if lockOp.logger.Enabled(zap.DebugLevel) {
			lockOp.logger.Debug("lock result",
				zap.Uint64("table", target.tableID),
				zap.Bool("locked", locked),
				zap.Int32("primary-index", target.primaryColumnIndexInBatch),
				zap.String("refresh-ts", refreshTS.DebugString()),
				zap.Error(err))
		}
		if err != nil {
			return err
		}
		if !locked {
			continue
		}

		// refreshTS is last commit ts + 1, because we need see the committed data.
		if proc.Base.TxnClient.RefreshExpressionEnabled() &&
			target.refreshTimestampIndexInBatch != -1 {
			priVec := bat.GetVector(target.primaryColumnIndexInBatch)
			vec := bat.GetVector(target.refreshTimestampIndexInBatch)
			ts := types.BuildTS(refreshTS.PhysicalTime, refreshTS.LogicalTime)
			n := priVec.Length()
			for i := 0; i < n; i++ {
				vector.AppendFixed(vec, ts, false, proc.Mp())
			}
			continue
		}

		// if need to retry, do not return the retry error immediately, first try to get all
		// the locks to avoid another conflict when retrying
		if !needRetry && !refreshTS.IsEmpty() {
			needRetry = true
		}
		if !lockOp.ctr.defChanged {
			lockOp.ctr.defChanged = defChanged
		}
	}
	// when a transaction needs to operate on many data, there may be multiple conflicts on the
	// data, and if you go to retry every time a conflict occurs, you will also encounter conflicts
	// when you retry. We need to return the conflict after all the locks have been added successfully,
	// so that the retry will definitely succeed because all the locks have been put.
	if needRetry && lockOp.ctr.retryError == nil {
		lockOp.ctr.retryError = retryError
	}
	if lockOp.ctr.defChanged {
		lockOp.ctr.retryError = retryWithDefChangedError
	}
	return nil
}

// LockTable lock table, all rows in the table will be locked, and wait current txn
// closed.
func LockTable(
	eng engine.Engine,
	proc *process.Process,
	tableID uint64,
	pkType types.Type,
	changeDef bool) error {
	return LockTableWithContext(proc.Ctx, eng, proc, tableID, pkType, changeDef)
}

// LockTableWithContext locks a table using the caller-owned statement context.
// Self-handled statements do not build a pipeline, so proc.Ctx may still refer
// to an already-finished pipeline from the preceding statement.
func LockTableWithContext(
	ctx context.Context,
	eng engine.Engine,
	proc *process.Process,
	tableID uint64,
	pkType types.Type,
	changeDef bool) error {
	return lockTableWithModeAndContext(
		ctx, eng, proc, tableID, pkType, lock.LockMode_Exclusive, changeDef, true, false)
}

// LockTableWithModeAndContext uses the current statement context for
// frontend statements that do not create an execution pipeline.
func LockTableWithModeAndContext(ctx context.Context, eng engine.Engine, proc *process.Process, tableID uint64, pkType types.Type, mode lock.LockMode, changeDef bool) error {
	return lockTableWithModeAndContext(ctx, eng, proc, tableID, pkType, mode, changeDef, true, false)
}

// LockTableWithMode locks all rows in a table with the specified lock mode.
func LockTableWithMode(
	eng engine.Engine,
	proc *process.Process,
	tableID uint64,
	pkType types.Type,
	mode lock.LockMode,
	changeDef bool) error {
	return lockTableWithModeAndContext(proc.Ctx, eng, proc, tableID, pkType, mode, changeDef, true, false)
}

// LockTableForTarget preserves the read policy when estimates upgrade row
// locks to a pre-pipeline table lock.
func LockTableForTarget(eng engine.Engine, proc *process.Process, target *pbplan.LockTarget) error {
	return lockTableWithModeAndContext(proc.Ctx, eng, proc, target.TableId,
		plan.MakeTypeByPlan2Type(target.PrimaryColTyp), target.Mode, false, true, target.ForShare)
}

func lockTableWithModeAndContext(
	ctx context.Context,
	eng engine.Engine,
	proc *process.Process,
	tableID uint64,
	pkType types.Type,
	mode lock.LockMode,
	changeDef bool,
	retryOnRefresh, forShare bool) error {
	txnOp := proc.GetTxnOperator()
	if !txnOp.Txn().IsPessimistic() {
		return nil
	}
	parker := types.NewPacker()
	defer parker.Close()

	stats := statistic.StatsInfoFromContext(ctx)
	analyzer := process.NewTempAnalyzer()
	defer func() {
		waitLockTime := analyzer.GetOpStats().GetMetricByKey(process.OpWaitLockTime)
		stats.AddPreRunOnceWaitLockDuration(waitLockTime)
		stats.AddScopePrepareS3Request(statistic.S3Request{
			List:      analyzer.GetOpStats().S3List,
			Head:      analyzer.GetOpStats().S3Head,
			Put:       analyzer.GetOpStats().S3Put,
			Get:       analyzer.GetOpStats().S3Get,
			Delete:    analyzer.GetOpStats().S3Delete,
			DeleteMul: analyzer.GetOpStats().S3DeleteMul,
		})
	}()

	opts := DefaultLockOptions(parker).
		withLockRead(resource.LockReadRootFromContext(ctx), nil).
		WithLockMode(mode).
		WithLockTable(true, changeDef).
		WithFetchLockRowsFunc(GetFetchRowsFunc(pkType))
	opts.forShare = forShare
	_, defChanged, refreshTS, err := doLock(
		ctx,
		eng,
		analyzer,
		nil,
		tableID,
		proc,
		nil,
		0,
		pkType,
		-1,
		opts)
	if err != nil {
		return err
	}

	// If the returned timestamp is not empty, we should return a retry error,
	if !refreshTS.IsEmpty() {
		if !defChanged {
			if !retryOnRefresh {
				return nil
			}
			return retryError
		}
		return retryWithDefChangedError
	}
	return nil
}

// LockTableForSnapshotRefreshWithContext holds the graph gate while allowing
// the caller to advance its RC snapshot after a concurrent table commit.
func LockTableForSnapshotRefreshWithContext(
	ctx context.Context, eng engine.Engine, proc *process.Process,
	tableID uint64, pkType types.Type, mode lock.LockMode, changeDef bool,
) error {
	return lockTableWithModeAndContext(ctx, eng, proc, tableID, pkType, mode, changeDef, false, false)
}

// LockRows locks rows for the lifetime of the current transaction. When the
// query context opts in, pre-pipeline acquisitions contribute to its diagnostic.
// Exact row locks are sent in batches within the configured request limit.
func LockRows(
	eng engine.Engine,
	proc *process.Process,
	rel engine.Relation,
	tableID uint64,
	bat *batch.Batch,
	idx int32,
	pkType types.Type,
	lockMode lock.LockMode,
	sharding lock.Sharding,
	group uint32,
	exactRows bool,
) error {
	return lockRowsWithContext(proc.Ctx, eng, proc, rel, tableID, bat, idx, pkType,
		lockMode, sharding, group, exactRows, true)
}

// LockCatalogRowsWithContext acquires exact row locks in the default SQL lock
// group. The caller validates catalog state under the locks it acquires.
func LockCatalogRowsWithContext(
	ctx context.Context,
	eng engine.Engine,
	proc *process.Process,
	rel engine.Relation,
	bat *batch.Batch,
	pkType types.Type,
	mode lock.LockMode,
) error {
	return lockRowsWithContext(ctx, eng, proc, rel, rel.GetTableID(ctx), bat, 0, pkType,
		mode, lock.Sharding_None, 0, true, false)
}

func lockRowsWithContext(
	ctx context.Context,
	eng engine.Engine,
	proc *process.Process,
	rel engine.Relation,
	tableID uint64,
	bat *batch.Batch,
	idx int32,
	pkType types.Type,
	lockMode lock.LockMode,
	sharding lock.Sharding,
	group uint32,
	exactRows, retryOnRefresh bool,
) error {
	txnOp := proc.GetTxnOperator()
	if !txnOp.Txn().IsPessimistic() {
		return nil
	}

	if faultInjected, _ := objectio.LogCNNeedRetryErrorInjected(
		rel.GetTableDef(ctx).DbName, rel.GetTableName(),
	); faultInjected {
		return retryWithDefChangedError
	}

	parker := types.NewPacker()
	defer parker.Close()

	stats := statistic.StatsInfoFromContext(ctx)
	analyzer := process.NewTempAnalyzer()
	defer func() {
		waitLockTime := analyzer.GetOpStats().GetMetricByKey(process.OpWaitLockTime)
		stats.AddPreRunOnceWaitLockDuration(waitLockTime)
		stats.AddScopePrepareS3Request(statistic.S3Request{
			List:      analyzer.GetOpStats().S3List,
			Head:      analyzer.GetOpStats().S3Head,
			Put:       analyzer.GetOpStats().S3Put,
			Get:       analyzer.GetOpStats().S3Get,
			Delete:    analyzer.GetOpStats().S3Delete,
			DeleteMul: analyzer.GetOpStats().S3DeleteMul,
		})
	}()

	opts := DefaultLockOptions(parker).
		withLockRead(resource.LockReadRootFromContext(ctx), nil).
		WithLockTable(false, false).
		WithLockSharding(sharding).
		WithLockMode(lockMode).
		WithLockGroup(group).
		WithFetchLockRowsFunc(GetFetchRowsFunc(pkType))
	opts.requireExactRows = exactRows
	// The SI publisher check belongs to the account row selected by the
	// lock operator. Direct catalog name prelocks share its context, but
	// hold encoded database/table names, not the publisher's account ID.
	opts.catalogNameLock = tableID == catalog.MO_TABLES_ID || tableID == catalog.MO_DATABASE_ID
	_, defChanged, refreshTS, err := doLock(
		ctx,
		eng,
		analyzer,
		rel,
		tableID,
		proc,
		bat,
		idx,
		pkType,
		-1,
		opts)
	if err != nil {
		return err
	}
	// If the returned timestamp is not empty, we should return a retry error,
	if !refreshTS.IsEmpty() {
		if defChanged {
			return retryWithDefChangedError
		}
		if retryOnRefresh {
			return retryError
		}
	}
	return nil
}

// doLockExactRowBatches keeps the input batch's lock budget and accumulates
// the refresh required by all key windows. The transaction owns the acquired
// locks, including when a later batch requires a retry or fails.
func doLockExactRowBatches(
	ctx context.Context,
	eng engine.Engine,
	analyzer process.Analyzer,
	rel engine.Relation,
	tableID uint64,
	proc *process.Process,
	bat *batch.Batch,
	idx int32,
	pkType types.Type,
	partitionIdx int32,
	opts LockOptions,
) (bool, bool, timestamp.Timestamp, error) {
	opts.lockWaitDeadline = lockRequestDeadline(proc, proc.GetTxnOperator())
	if opts.lockReadRoot != nil {
		if opts.lockRead == nil {
			opts.lockRead = &resource.LockReadObservation{}
		}
		defer opts.lockReadRoot.MergeLockRead(opts.lockRead)
		opts.lockReadRoot = nil
	}
	lockWindow := func(start, end int) (bool, bool, timestamp.Timestamp, error) {
		keys := batch.NewWithSize(len(bat.Vecs))
		defer keys.Clean(proc.Mp())
		// The version check uses the primary key and its partition column.
		for _, col := range [2]int32{idx, partitionIdx} {
			if col < 0 || keys.GetVector(col) != nil || bat.GetVector(col) == nil {
				continue
			}
			window, err := bat.GetVector(col).Window(start, end)
			if err != nil {
				return false, false, timestamp.Timestamp{}, err
			}
			keys.SetVector(col, window)
		}
		keys.SetRowCount(end - start)
		windowOpts := opts
		if opts.filter != nil {
			windowOpts.filter = func(row int, cols []int32) bool { return opts.filter(start+row, cols) }
		}
		return doLock(ctx, eng, analyzer, rel, tableID, proc, keys, idx, pkType, partitionIdx, windowOpts)
	}

	var locked, defChanged bool
	var refreshTS timestamp.Timestamp
	n := bat.GetVector(idx).Length()
	for start := 0; start < n; start += opts.maxCountPerLock {
		partLocked, partChanged, ts, err := lockWindow(start, min(start+opts.maxCountPerLock, n))
		if err != nil {
			return false, false, timestamp.Timestamp{}, err
		}
		locked = locked || partLocked
		defChanged = defChanged || partChanged
		if refreshTS.Less(ts) {
			refreshTS = ts
		}
	}
	return locked, defChanged, refreshTS, nil
}

// BypassLocalProxy keeps every promotable reader visible to the owner.
// Catalog maintenance also pins the owner route across statements.
func BypassLocalProxy(txnOp client.TxnOperator, forShare bool) bool {
	return forShare || txnOp.TxnOptions().CatalogMaintenance()
}

// doLock locks a set of data so that no other transaction can modify it.
// The data is described by the primary key. When the returned timestamp.IsEmpty
// is false, it means there is a conflict with other transactions and the data to
// be manipulated has been modified, you need to get the latest data at timestamp.
func doLock(
	ctx context.Context,
	eng engine.Engine,
	analyzer process.Analyzer,
	rel engine.Relation,
	tableID uint64,
	proc *process.Process,
	bat *batch.Batch,
	idx int32,
	pkType types.Type,
	partitionIdx int32,
	opts LockOptions,
) (bool, bool, timestamp.Timestamp, error) {
	txnOp := proc.GetTxnOperator()
	txnClient := proc.Base.TxnClient
	lockService := proc.GetLockService()

	txn := txnOp.Txn()
	if !txn.IsPessimistic() {
		if opts.noWait {
			return false, false, timestamp.Timestamp{}, moerr.NewNotSupported(ctx, "NOWAIT requires pessimistic transactions")
		}
		return false, false, timestamp.Timestamp{}, nil
	}

	publisher, sourceDDL := defines.QueryPublicationSourcePublisher(ctx)
	checkPublisher := sourceDDL && !opts.catalogNameLock && !txn.IsRCIsolation() && opts.requireExactRows && opts.mode == lock.LockMode_Shared
	if checkPublisher && !isPublisherPointLock(bat, idx, pkType, partitionIdx, opts, publisher) {
		return false, false, timestamp.Timestamp{}, moerr.NewInternalError(ctx, "invalid query publication publisher lock")
	}

	if opts.maxCountPerLock == 0 {
		opts.maxCountPerLock = int(lockService.GetConfig().MaxLockRowCount)
	}
	if opts.requireExactRows && !opts.lockTable && bat != nil && opts.maxCountPerLock > 0 {
		if keys := bat.GetVector(idx); keys != nil && keys.Length() > opts.maxCountPerLock {
			if opts.noWait {
				return false, false, timestamp.Timestamp{}, moerr.NewNotSupportedf(
					ctx,
					"NOWAIT cannot lock more than %d rows atomically",
					opts.maxCountPerLock,
				)
			}
			return doLockExactRowBatches(ctx, eng, analyzer, rel, tableID, proc, bat, idx, pkType, partitionIdx, opts)
		}
	}

	if runtime.InTesting(proc.GetService()) {
		tc := runtime.MustGetTestingContext(proc.GetService())
		tc.GetBeforeLockFunc()(txnOp.Txn().ID, tableID)
	}

	seq := txnOp.NextSequence()
	startAt := time.Now()
	trace.GetService(proc.GetService()).AddTxnDurationAction(
		txnOp,
		client.LockEvent,
		seq,
		tableID,
		0,
		nil)

	// in this case:
	// create table t1 (a int primary key, b int ,c int, unique key(b,c));
	// insert into t1 values (1,1,null);
	// update t1 set b = b+1 where a = 1;
	//    here MO will use 't1 left join hidden_tbl' to fetch the PK in hidden table to lock,
	//    but the result will be ConstNull vector
	var vec *vector.Vector
	if bat != nil {
		vec = bat.GetVector(idx)
	}

	var err error
	if vec != nil && vec.AllNull() {
		return false, false, timestamp.Timestamp{}, nil
	}
	if vec != nil {
		inputVec := vec
		if vec, err = getVec(proc, inputVec); err != nil {
			return false, false, timestamp.Timestamp{}, err
		}
		if vec != inputVec {
			defer vec.Free(proc.GetMPool())
		}
	}

	fetchFunc := opts.fetchFunc
	if fetchFunc == nil {
		fetchFunc = GetFetchRowsFunc(pkType)
	}

	has, rows, g := fetchFunc(
		vec,
		opts.parker,
		pkType,
		opts.maxCountPerLock,
		opts.lockTable,
		opts.filter,
		opts.filterCols)
	if checkPublisher && (!has || len(rows) != 1) {
		return false, false, timestamp.Timestamp{}, moerr.NewInternalError(ctx, "query publication publisher lock did not select one key")
	}
	if !has {
		return false, false, timestamp.Timestamp{}, nil
	}

	// An internal catalog statement with a bounded key set must never acquire
	// a covering range, even if an unexpected plan asks for a table lock.
	if g != lock.Granularity_Row {
		if opts.noWait {
			return false, false, timestamp.Timestamp{}, moerr.NewNotSupported(ctx, "NOWAIT requires exact row lock targets")
		}
		if opts.requireExactRows {
			return false, false, timestamp.Timestamp{}, moerr.NewLockNeedUpgradeNoCtx()
		}
	}

	if g == lock.Granularity_Row && len(rows) > 1 {
		rows = dedupLockRows(rows)
	}

	options := lock.LockOptions{
		Granularity:      g,
		Policy:           proc.GetWaitPolicy(),
		Mode:             opts.mode,
		TableDefChanged:  opts.changeDef,
		Sharding:         opts.sharding,
		Group:            opts.group,
		SnapShotTs:       txnOp.CreateTS(),
		BypassLocalProxy: BypassLocalProxy(txnOp, opts.forShare) || opts.noWait || opts.skipLocked,
	}
	if opts.skipLocked || opts.noWait {
		options.Policy = lock.WaitPolicy_FastFail
	}
	if opts.requireExactRows {
		options = options.WithExactRows()
	}
	if txn.Mirror {
		options.ForwardTo = txn.LockService
		if options.ForwardTo == "" {
			panic("forward to empty lock service")
		}
	} else {
		// FIXME: in launch model, multi-cn will use same process level runtime. So lockservice will be wrong.
		if txn.LockService != lockService.GetServiceID() {
			lockService = lockservice.GetLockServiceByServiceID(txn.LockService)
		}
	}

	// An exact locking read can issue several requests under one deadline.
	options.LockWaitDeadline = opts.lockWaitDeadline
	if options.LockWaitDeadline == 0 {
		options.LockWaitDeadline = lockRequestDeadline(proc, txnOp)
	}
	options, err = refreshLockWaitOptions(options)
	if err != nil {
		return false, false, timestamp.Timestamp{}, err
	}

	start := time.Now()
	key := txnOp.AddWaitLock(tableID, rows, options)
	defer txnOp.RemoveWaitLock(key)

	table := tableID
	if opts.sharding == lock.Sharding_ByRow {
		table = lockservice.ShardingByRow(rows[0])
	}

	if opts.lockReadRoot != nil {
		if opts.lockRead == nil {
			opts.lockRead = &resource.LockReadObservation{}
		}
		defer opts.lockReadRoot.MergeLockRead(opts.lockRead)
	}
	lockCtx := resource.ContextWithLockReadAcquisition(ctx, opts.lockRead)
	acquisitionStart := opts.lockRead.Start()
	result, err := lockWithRetry(
		lockCtx,
		lockService,
		table,
		rows,
		txn.ID,
		options,
		txnOp,
		fetchFunc,
		vec,
		opts,
		pkType,
	)
	opts.lockRead.Finish(lockCtx, resource.LockReadAcquisition, acquisitionStart, err)
	opts.lockRead.ObserveAcquisitionConflict(result.HasConflict, err)
	if err != nil {
		// Only a direct, settled lock conflict translates to MySQL ER_LOCK_NOWAIT (3572).
		// Joined/wrapped errors, bind changes, fences, transport errors, cancellations,
		// timeouts, and deadlocks retain their original error identity.
		if opts.noWait && moerr.IsMoErrCode(err, moerr.ErrLockConflict) {
			return false, false, timestamp.Timestamp{}, moerr.NewLockNowait(ctx)
		}
		return false, false, timestamp.Timestamp{}, err
	}

	// Record lock waiting time
	analyzeLockWaitTime(analyzer, start)

	if runtime.InTesting(proc.GetService()) {
		tc := runtime.MustGetTestingContext(proc.GetService())
		tc.GetAdjustLockResultFunc()(txn.ID, tableID, &result)
	}

	if len(result.ConflictKey) > 0 {
		trace.GetService(proc.GetService()).AddTxnActionInfo(
			txnOp,
			client.LockEvent,
			seq,
			tableID,
			func(writer trace.Writer) {
				writer.WriteHex(result.ConflictKey)
				writer.WriteString(":")
				writer.WriteHex(result.ConflictTxn)
				writer.WriteString("/")
				writer.WriteUint(uint64(result.Waiters))
				if len(result.PrevWaiter) > 0 {
					writer.WriteString("/")
					writer.WriteHex(result.PrevWaiter)
				}
			},
		)
	}

	trace.GetService(proc.GetService()).AddTxnDurationAction(
		txnOp,
		client.LockEvent,
		seq,
		tableID,
		time.Since(startAt),
		nil)

	// add bind locks
	if err = txnOp.AddLockTable(result.LockedOn); err != nil {
		return false, false, timestamp.Timestamp{}, err
	}

	snapshotTS := txnOp.Txn().SnapshotTS
	// if has no conflict, lockedTS means the latest commit ts of this table
	lockedTS := result.Timestamp

	if checkPublisher {
		err := opts.checkQueryPublicationPublisher(
			ctx, proc, analyzer, tableID, eng, bat, idx, snapshotTS, lockedTS)
		return err == nil, false, timestamp.Timestamp{}, err
	}

	// Normal path: NewLockAdd=true, no conflict - original check
	if result.NewLockAdd &&
		!result.HasConflict &&
		snapshotTS.LessEq(lockedTS) &&
		txnOp.Txn().IsRCIsolation() {

		start = time.Now()
		newSnapshotTS, err := waitLockReadLogtail(ctx, txnClient, lockedTS, opts.lockRead)
		if err != nil {
			return false, false, timestamp.Timestamp{}, err
		}
		analyzeLockWaitTime(analyzer, start)

		changed, err := opts.checkPKVersions(proc, rel, analyzer, tableID, eng, bat, idx, partitionIdx, snapshotTS, newSnapshotTS)
		if err != nil {
			return false, false, timestamp.Timestamp{}, err
		}

		if changed {
			trace.GetService(proc.GetService()).TxnNoConflictChanged(
				proc.GetTxnOperator(),
				tableID,
				lockedTS,
				newSnapshotTS)
			if err := txnOp.UpdateSnapshot(ctx, newSnapshotTS); err != nil {
				return false, false, timestamp.Timestamp{}, err
			}
			return true, false, newSnapshotTS, nil
		}
	}

	// CRITICAL FIX for low-frequency anomalous cases:
	//
	// The lock service can return stale/incorrect flags in certain scenarios:
	// 1. NewLockAdd=false when it should be true: Remote lock failed with network timeout
	//    but txn.lockAdded() was still called (lock_table_remote.go:119). Retry succeeds
	//    with NewLockAdd=false because the lock was already "added" for cleanup.
	// 2. HasPrevCommit=false when it should be true: Lock service doesn't have accurate
	//    commit status due to network partitions.
	//
	// Detection strategy:
	// - Case A (!NewLockAdd && !HasConflict): Could be normal reentrant lock OR
	//   failed-then-retried. We can't distinguish, so we check defensively.
	// - Case B (HasConflict && !HasPrevCommit): Could be legitimate "conflict aborted"
	//   OR stale commit status. We check defensively.
	//
	// Performance: These checks are cheap (in-memory logtail lookup) and only run
	// in the already-rare cases above. Normal path (NewLockAdd=true) is unchanged.
	//
	needsExtraCheck := false

	if !result.NewLockAdd && !result.HasConflict {
		// Case A: reentrant lock without conflict
		// This includes both normal reentrant locks and failed-then-retried locks.
		// We check defensively since we can't distinguish them.
		needsExtraCheck = true
	} else if result.HasConflict && !result.HasPrevCommit {
		// Case B: conflict but no prev commit
		// Could be legitimate (conflict aborted) or stale (commit not yet visible).
		// We check defensively since we can't distinguish them.
		needsExtraCheck = true
	}

	if needsExtraCheck && snapshotTS.LessEq(lockedTS) && txnOp.Txn().IsRCIsolation() {
		start = time.Now()
		newSnapshotTS, err := waitLockReadLogtail(ctx, txnClient, lockedTS, opts.lockRead)
		if err != nil {
			return false, false, timestamp.Timestamp{}, err
		}
		analyzeLockWaitTime(analyzer, start)

		changed, err := opts.checkPKVersions(proc, rel, analyzer, tableID, eng, bat, idx, partitionIdx, snapshotTS, newSnapshotTS)
		if err != nil {
			return false, false, timestamp.Timestamp{}, err
		}

		if changed {
			trace.GetService(proc.GetService()).TxnConflictChanged(
				proc.GetTxnOperator(),
				tableID,
				newSnapshotTS)
			if err := txnOp.UpdateSnapshot(ctx, newSnapshotTS); err != nil {
				return false, false, timestamp.Timestamp{}, err
			}
			return true, result.TableDefChanged, newSnapshotTS, nil
		}
	}

	// No conflict or conflict with all prev txn aborted - can proceed
	if !result.HasConflict || !result.HasPrevCommit {
		return true, false, timestamp.Timestamp{}, nil
	}

	// lockedTS < snapshotTS means snapshot is already ahead
	if lockedTS.Less(snapshotTS) {
		return true, false, timestamp.Timestamp{}, nil
	}

	// SI isolation with conflict - not supported
	if !txnOp.Txn().IsRCIsolation() {
		return false, false, timestamp.Timestamp{}, moerr.NewTxnWWConflict(ctx, tableID, "SI not support retry")
	}

	// HasConflict=true, HasPrevCommit=true, RC isolation - check hasNewVersionInRange
	start = time.Now()
	newSnapshotTS, err := waitLockReadLogtail(ctx, txnClient, lockedTS, opts.lockRead)
	if err != nil {
		return false, false, timestamp.Timestamp{}, err
	}
	analyzeLockWaitTime(analyzer, start)

	changed, err := opts.checkPKVersions(proc, rel, analyzer, tableID, eng, bat, idx, partitionIdx, snapshotTS, newSnapshotTS)
	if err != nil {
		return false, false, timestamp.Timestamp{}, err
	}

	if changed {
		trace.GetService(proc.GetService()).TxnConflictChanged(
			proc.GetTxnOperator(),
			tableID,
			newSnapshotTS)
		if err := txnOp.UpdateSnapshot(ctx, newSnapshotTS); err != nil {
			return false, false, timestamp.Timestamp{}, err
		}
		return true, result.TableDefChanged, newSnapshotTS, nil
	}

	// Target rows were NOT modified, forward snapshot and continue
	newTS := result.Timestamp.Next()
	trace.GetService(proc.GetService()).TxnConflictChanged(
		proc.GetTxnOperator(),
		tableID,
		newTS)
	if err := txnOp.UpdateSnapshot(ctx, newTS); err != nil {
		return false, false, timestamp.Timestamp{}, err
	}
	return true, result.TableDefChanged, newTS, nil
}

type lockRetryState struct {
	backendRetryDeadline time.Time
	forwardBindBackoff   time.Duration
	pressure             lockRetryMemoryPressureLevel
}

func lockWaitTimeout(proc *process.Process, txnOp client.TxnOperator) time.Duration {
	txnTimeout := client.LockWaitTimeoutFromTxn(txnOp)
	var explicitProcessTimeout bool
	// Background/internal execution may carry a per-execution value in the
	// process or txn options while its resolver only exposes compiled global
	// defaults. Prefer the caller-owned budget in that case. Frontend execution
	// keeps resolver-first semantics so SET SESSION and statement overrides are
	// observed even after a transaction has started.
	if proc != nil && proc.Base != nil && !proc.Base.IsFrontend {
		if proc.GetSessionInfo() != nil {
			explicitProcessTimeout = proc.GetSessionInfo().LockWaitTimeoutSet
			if seconds := proc.GetSessionInfo().LockWaitTimeout; seconds > 0 {
				return time.Duration(seconds) * time.Second
			}
		}
		if !explicitProcessTimeout && txnTimeout > 0 {
			return txnTimeout
		}
	}
	if proc != nil && proc.GetResolveVariableFunc() != nil {
		if v, err := proc.GetResolveVariableFunc()("lock_wait_timeout", true, false); err == nil {
			switch n := v.(type) {
			case int64:
				if n > 0 {
					return time.Duration(n) * time.Second
				}
			case int:
				if n > 0 {
					return time.Duration(n) * time.Second
				}
			case uint64:
				if n > 0 {
					return time.Duration(n) * time.Second
				}
			}
		}
	}
	if proc != nil && proc.GetSessionInfo() != nil {
		if seconds := proc.GetSessionInfo().LockWaitTimeout; seconds > 0 {
			return time.Duration(seconds) * time.Second
		}
	}
	if explicitProcessTimeout {
		// Explicit zero means "clear this execution's override", not
		// "wait forever". Use the shared product fallback when no resolver is
		// installed. This also matches the positive legacy value serialized for
		// old pipeline peers that do not understand LockWaitTimeoutSet.
		return time.Duration(defines.DefaultLockWaitTimeoutSeconds) * time.Second
	}
	return txnTimeout
}

func lockRequestDeadline(proc *process.Process, txnOp client.TxnOperator) int64 {
	if wait := lockWaitTimeout(proc, txnOp); wait > 0 {
		return time.Now().Add(wait).UnixNano()
	}
	return 0
}

func refreshLockWaitOptions(options lock.LockOptions) (lock.LockOptions, error) {
	if options.LockWaitDeadline <= 0 {
		return options, nil
	}
	remaining := time.Until(time.Unix(0, options.LockWaitDeadline))
	if remaining <= 0 {
		return options, lockservice.ErrLockTimeout
	}
	options.LockWaitTimeout = int64(math.Ceil(remaining.Seconds()))
	if options.LockWaitTimeout <= 0 {
		options.LockWaitTimeout = 1
	}
	return options, nil
}

func lockWithRetry(
	ctx context.Context,
	lockService lockservice.LockService,
	tableID uint64,
	rows [][]byte,
	txnID []byte,
	options lock.LockOptions,
	txnOp client.TxnOperator,
	fetchFunc FetchLockRowsFunc,
	vec *vector.Vector,
	opts LockOptions,
	pkType types.Type,
) (lock.Result, error) {
	var result lock.Result
	var err error
	retryState := lockRetryState{}
	var bindChanged error

	options, err = refreshLockWaitOptions(options)
	if err != nil {
		return result, err
	}
	if opts.noWait {
		result, err = LockWithMayUpgrade(ctx, lockService, tableID, rows, txnID, options, fetchFunc, vec, opts, pkType)
		if err == lockservice.ErrLockTableOwnerChanged && ctx.Err() == nil && !txnOp.HasLockTable(tableID) {
			options, err = refreshLockWaitOptions(options)
			if err != nil {
				return result, err
			}
			result, err = lockService.Lock(ctx, tableID, rows, txnID, options)
		}
		return result, getLockRetryExitError(ctx, err, nil, options)
	}
	result, err = LockWithMayUpgrade(ctx, lockService, tableID, rows, txnID, options, fetchFunc, vec, opts, pkType)
	for canRetryLock(ctx, tableID, txnOp, err, &retryState, options.LockWaitDeadline) {
		if moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) {
			bindChanged = err
		}
		options, err = refreshLockWaitOptions(options)
		if err != nil {
			return result, err
		}
		attemptCtx := ctx
		if !retryState.backendRetryDeadline.IsZero() {
			attemptCtx = morpc.WithBackendWaitDeadline(ctx, retryState.backendRetryDeadline)
		}
		result, err = lockService.Lock(attemptCtx, tableID, rows, txnID, options)
	}
	return result, getLockRetryExitError(ctx, err, bindChanged, options)
}

func LockWithMayUpgrade(
	ctx context.Context,
	lockService lockservice.LockService,
	tableID uint64,
	rows [][]byte,
	txnID []byte,
	options lock.LockOptions,
	fetchFunc FetchLockRowsFunc,
	vec *vector.Vector,
	opts LockOptions,
	pkType types.Type,
) (lock.Result, error) {
	var err error
	options, err = refreshLockWaitOptions(options)
	if err != nil {
		return lock.Result{}, err
	}
	result, err := lockService.Lock(ctx, tableID, rows, txnID, options)
	if !moerr.IsMoErrCode(err, moerr.ErrLockNeedUpgrade) || opts.requireExactRows {
		return result, err
	}

	// if return ErrLockNeedUpgrade, manually upgrade the lock and retry
	logutil.Infof("Trying to upgrade lock level due to too many row level locks for txn %s", txnID)
	opts = opts.WithLockTable(true, false)
	_, nrows, ng := fetchFunc(
		vec,
		opts.parker,
		pkType,
		opts.maxCountPerLock,
		opts.lockTable,
		opts.filter,
		opts.filterCols,
	)
	options.Granularity = ng
	options, err = refreshLockWaitOptions(options)
	if err != nil {
		return lock.Result{}, err
	}
	return lockService.Lock(ctx, tableID, nrows, txnID, options)
}

func canRetryLock(
	ctx context.Context,
	table uint64,
	txn client.TxnOperator,
	err error,
	retryState *lockRetryState,
	lockWaitDeadline int64,
) bool {
	if ctx.Err() != nil || !isRetryLockError(err) || moerr.IsLockTableBindChangedForFencedTxn(err) {
		return false
	}
	if !shouldBypassHeldLockTableCheck(err) &&
		txn.HasLockTable(table) {
		// Once this CN already recorded the lock table, backend availability errors
		// or bind changes should fail fast and let whole-txn rollback tear the txn
		// down. Continuing to retry here only extends the lifetime of an already
		// broken explicit txn.
		return false
	}

	wait, ok := getRetryWaitDuration(err, retryState)
	if !ok {
		logLockRetryStop(err, table, txn, *retryState)
		return false
	}
	if moerr.IsMoErrCode(err, moerr.ErrForwardBindBusy) && lockWaitDeadline > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.Unix(0, lockWaitDeadline))
		defer cancel()
	}
	return waitToRetryLock(ctx, wait, retryState)
}

func waitToRetryLock(ctx context.Context, wait time.Duration, retryState *lockRetryState) bool {
	if retryState.pressure == lockRetryMemoryPressureHigh {
		if !retryState.backendRetryDeadline.IsZero() {
			remaining := time.Until(retryState.backendRetryDeadline)
			if remaining <= 0 {
				return false
			}
			deadlineTimer := time.NewTimer(remaining)
			defer deadlineTimer.Stop()
			select {
			case lockRetryHighMemorySlots <- struct{}{}:
				defer func() { <-lockRetryHighMemorySlots }()
			case <-ctx.Done():
				return false
			case <-deadlineTimer.C:
				return false
			}

			remaining = time.Until(retryState.backendRetryDeadline)
			if remaining <= 0 {
				return false
			}
			if remaining < wait {
				wait = remaining
			}
		} else {
			select {
			case lockRetryHighMemorySlots <- struct{}{}:
				defer func() { <-lockRetryHighMemorySlots }()
			case <-ctx.Done():
				return false
			}
		}
	}

	if wait <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		// Honor cancellation that races with timer delivery so we stop retrying a
		// txn that is already doomed to exit.
		return ctx.Err() == nil
	}
}

func getRetryWaitDuration(err error, retryState *lockRetryState) (time.Duration, bool) {
	retryState.pressure = lockRetryMemoryPressureNormal
	if defaultMaxWaitTimeOnRetryBackendLock <= 0 {
		return 0, false
	}

	now := time.Now()
	if isBoundedRetryLockError(err) && retryState.backendRetryDeadline.IsZero() {
		retryState.backendRetryDeadline = now.Add(defaultMaxWaitTimeOnRetryBackendLock)
		// The rejected request has a new owner. Try it once without
		// waiting for backend recovery. The same deadline bounds all retries.
		if err == lockservice.ErrLockTableOwnerChanged {
			return 0, true
		}
	}
	if retryState.backendRetryDeadline.IsZero() {
		return defaultWaitTimeOnRetryLock, true
	}
	if !retryState.backendRetryDeadline.After(now) {
		return 0, false
	}

	remaining := time.Until(retryState.backendRetryDeadline)
	retryState.pressure = getLockRetryMemoryPressureLevel()
	switch retryState.pressure {
	case lockRetryMemoryPressureCritical:
		return 0, false
	case lockRetryMemoryPressureHigh:
		if remaining < lockRetryMemoryBackoff {
			return remaining, true
		}
		return lockRetryMemoryBackoff, true
	}
	wait := defaultWaitTimeOnRetryLock
	if moerr.IsMoErrCode(err, moerr.ErrForwardBindBusy) && wait > 0 {
		// A short cold burst can clear long before the normal backend retry
		// interval. Back off to that interval if the coordinator stays busy.
		backoff := max(20*time.Millisecond, 2*retryState.forwardBindBackoff)
		retryState.forwardBindBackoff = min(wait, backoff)
		if backoff < wait {
			wait = min(wait, backoff+rand.N(backoff/2))
		}
	}
	return min(remaining, wait), true
}

func getLockRetryExitError(ctx context.Context, err, bindChanged error, options lock.LockOptions) error {
	if err == nil {
		return nil
	}
	ctxErr := ctx.Err()
	busy := moerr.IsMoErrCode(err, moerr.ErrForwardBindBusy)
	if busy && ctxErr == nil {
		if _, waitErr := refreshLockWaitOptions(options); waitErr != nil {
			return waitErr
		}
	}
	if ctxErr != nil && (busy || moerr.IsMoErrCode(err, moerr.ErrLockTableNotFound)) {
		err = ctxErr
	}
	if bindChanged != nil && (busy || (ctxErr != nil && errors.Is(err, ctxErr)) ||
		moerr.IsMoErrCode(err, moerr.ErrLockTableBindLookupTimeout)) {
		// The retry ended before the known stale binding could be reconciled.
		return bindChanged
	}
	return err
}

func isRetryLockError(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrLockTableNotFound) ||
		isBoundedRetryLockError(err)
}

func shouldBypassHeldLockTableCheck(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrRetryForCNRollingRestart) ||
		moerr.IsMoErrCode(err, moerr.ErrForwardBindBusy)
}

func isBoundedRetryLockError(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) ||
		shouldBypassHeldLockTableCheck(err) ||
		moerr.IsMoErrCode(err, moerr.ErrBackendClosed) ||
		moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect) ||
		moerr.IsMoErrCode(err, moerr.ErrNoAvailableBackend)
}

type lockRetryMemoryPressureLevel int

const (
	lockRetryMemoryPressureNormal lockRetryMemoryPressureLevel = iota
	lockRetryMemoryPressureHigh
	lockRetryMemoryPressureCritical
)

func defaultLockRetryMemoryPressureLevel() lockRetryMemoryPressureLevel {
	total := system.MemoryTotal()
	if total == 0 {
		return lockRetryMemoryPressureNormal
	}
	used := system.MemoryUsedForPressure()
	if used >= total*lockRetryCriticalMemoryPercent/100 {
		return lockRetryMemoryPressureCritical
	}
	if used >= total*lockRetryHighMemoryPercent/100 {
		return lockRetryMemoryPressureHigh
	}
	return lockRetryMemoryPressureNormal
}

func logLockRetryStop(
	err error,
	table uint64,
	txn client.TxnOperator,
	retryState lockRetryState,
) {
	fields := []zap.Field{
		zap.Uint64("table-id", table),
		zap.Error(err),
		zap.Duration("retry-budget", defaultMaxWaitTimeOnRetryBackendLock),
	}
	if txn != nil {
		fields = append(fields, zap.String("txn-id", hex.EncodeToString(txn.Txn().ID)))
	}
	if defaultMaxWaitTimeOnRetryBackendLock <= 0 || retryState.backendRetryDeadline.IsZero() {
		logutil.Warn("lock retry disabled by non-positive backend retry budget", fields...)
		return
	}
	fields = append(fields, zap.Time("retry-deadline", retryState.backendRetryDeadline))
	if retryState.pressure == lockRetryMemoryPressureCritical {
		logutil.Warn("lock retry stopped under memory pressure", fields...)
		return
	}
	logutil.Warn("lock retry budget exhausted for backend availability error", fields...)
}

// DefaultLockOptions create a default lock operation. The parker is used to
// encode primary key into lock row.
func DefaultLockOptions(parker *types.Packer) LockOptions {
	return LockOptions{
		mode:            lock.LockMode_Exclusive,
		lockTable:       false,
		maxCountPerLock: 0,
		parker:          parker,
	}
}

// WithLockSharding set lock sharding
func (opts LockOptions) WithLockSharding(sharding lock.Sharding) LockOptions {
	opts.sharding = sharding
	return opts
}

// WithLockGroup set lock group
func (opts LockOptions) WithLockGroup(group uint32) LockOptions {
	opts.group = group
	return opts
}

// WithLockMode set lock mode, Exclusive or Shared
func (opts LockOptions) WithLockMode(mode lock.LockMode) LockOptions {
	opts.mode = mode
	return opts
}

// WithLockTable set lock all table
func (opts LockOptions) WithLockTable(lockTable, changeDef bool) LockOptions {
	opts.lockTable = lockTable
	opts.changeDef = changeDef
	return opts
}

// WithMaxBytesPerLock every lock operation, will add some lock rows into
// lockservice. If very many rows of data are added at once, this can result
// in an excessive memory footprint. This value limits the amount of lock memory
// that can be allocated per lock operation, and if it is exceeded, it will be
// converted to a range lock.
func (opts LockOptions) WithMaxBytesPerLock(maxBytesPerLock int) LockOptions {
	opts.maxCountPerLock = maxBytesPerLock
	return opts
}

// WithFetchLockRowsFunc set the primary key into lock rows conversion function.
func (opts LockOptions) WithFetchLockRowsFunc(fetchFunc FetchLockRowsFunc) LockOptions {
	opts.fetchFunc = fetchFunc
	return opts
}

// WithFilterRows set filter rows, filterCols used to rowsFilter func
func (opts LockOptions) WithFilterRows(
	filter RowsFilter,
	filterCols []int32) LockOptions {
	opts.filter = filter
	opts.filterCols = filterCols
	return opts
}

// WithHasNewVersionInRangeFunc setup hasNewVersionInRange func
func (opts LockOptions) WithHasNewVersionInRangeFunc(fn hasNewVersionInRangeFunc) LockOptions {
	opts.hasNewVersionInRangeFunc = fn
	return opts
}

// NewArgument create new lock op argument.
func NewArgumentByEngine(engine engine.Engine) *LockOp {
	lock := reuse.Alloc[LockOp](nil)
	lock.engine = engine
	return lock
}

// AddLockTarget add lock targets
func (lockOp *LockOp) CopyToPipelineTarget() []*pipeline.LockTarget {
	targets := make([]*pipeline.LockTarget, len(lockOp.targets))
	for i, target := range lockOp.targets {
		targets[i] = &pipeline.LockTarget{
			TableId:              target.tableID,
			PrimaryColIdxInBat:   target.primaryColumnIndexInBatch,
			PrimaryColTyp:        plan.MakePlan2Type(&target.primaryColumnType),
			RefreshTsIdxInBat:    target.refreshTimestampIndexInBatch,
			FilterColIdxInBat:    target.filterColIndexInBatch,
			LockTable:            target.lockTable,
			ChangeDef:            target.changeDef,
			Mode:                 target.mode,
			LockRows:             plan.DeepCopyExpr(target.lockRows),
			LockTableAtTheEnd:    target.lockTableAtTheEnd,
			RequireExactRows:     target.requireExactRows,
			ForShare:             target.forShare,
			ObjRef:               plan.DeepCopyObjectRef(target.objRef),
			PartitionColIdxInBat: target.partitionColumnIndexInBatch,
		}
	}
	return targets
}

// CopyTargetsFrom creates a deep copy of targets from another LockOp.
// This is used by dupOperator to avoid sharing targets slice during parallel execution.
func (lockOp *LockOp) CopyTargetsFrom(src *LockOp) {
	lockOp.SkipLocked = src.SkipLocked
	lockOp.NoWait = src.NoWait
	if len(src.targets) == 0 {
		lockOp.targets = nil
		return
	}
	lockOp.targets = make([]lockTarget, len(src.targets))
	for i, t := range src.targets {
		lockOp.targets[i] = lockTarget{
			tableID:                      t.tableID,
			objRef:                       plan.DeepCopyObjectRef(t.objRef),
			primaryColumnIndexInBatch:    t.primaryColumnIndexInBatch,
			refreshTimestampIndexInBatch: t.refreshTimestampIndexInBatch,
			primaryColumnType:            t.primaryColumnType,
			partitionColumnIndexInBatch:  t.partitionColumnIndexInBatch,
			filter:                       t.filter, // function pointer, safe to copy
			filterColIndexInBatch:        t.filterColIndexInBatch,
			lockTable:                    t.lockTable,
			changeDef:                    t.changeDef,
			mode:                         t.mode,
			lockRows:                     plan.DeepCopyExpr(t.lockRows),
			lockTableAtTheEnd:            t.lockTableAtTheEnd,
			requireExactRows:             t.requireExactRows,
			forShare:                     t.forShare,
		}
	}
}

// AddLockTarget add lock target, LockMode_Exclusive will used
func (lockOp *LockOp) AddLockTarget(
	tableID uint64,
	objRef *plan.ObjectRef,
	primaryColumnIndexInBatch int32,
	primaryColumnType types.Type,
	partitionColIndexInBatch int32,
	refreshTimestampIndexInBatch int32,
	lockRows *plan.Expr,
	lockTableAtTheEnd bool) *LockOp {
	return lockOp.AddLockTargetWithMode(
		tableID,
		objRef,
		lock.LockMode_Exclusive,
		primaryColumnIndexInBatch,
		primaryColumnType,
		partitionColIndexInBatch,
		refreshTimestampIndexInBatch,
		lockRows,
		lockTableAtTheEnd)
}

// MarkForShare marks one target, without changing FK locks on the same table.
func (lockOp *LockOp) MarkForShare(index int) {
	lockOp.targets[index].forShare = true
}

// RequireExactRows confines locks for this target to individual keys.
func (lockOp *LockOp) RequireExactRows(tableID uint64) {
	for i := range lockOp.targets {
		if lockOp.targets[i].tableID == tableID {
			lockOp.targets[i].requireExactRows = true
		}
	}
}

// AddLockTargetWithMode add lock target with lock mode
func (lockOp *LockOp) AddLockTargetWithMode(
	tableID uint64,
	objRef *plan.ObjectRef,
	mode lock.LockMode,
	primaryColumnIndexInBatch int32,
	primaryColumnType types.Type,
	partitionColIndexInBatch int32,
	refreshTimestampIndexInBatch int32,
	lockRows *plan.Expr,
	lockTableAtTheEnd bool) *LockOp {
	lockOp.targets = append(lockOp.targets, lockTarget{
		tableID:                      tableID,
		objRef:                       objRef,
		primaryColumnIndexInBatch:    primaryColumnIndexInBatch,
		primaryColumnType:            primaryColumnType,
		refreshTimestampIndexInBatch: refreshTimestampIndexInBatch,
		mode:                         mode,
		lockRows:                     lockRows,
		lockTableAtTheEnd:            lockTableAtTheEnd,
		partitionColumnIndexInBatch:  partitionColIndexInBatch,
	})
	return lockOp
}

func (lockOp *LockOp) GetLockRowsExpressions() []*plan.Expr {
	exprs := make([]*plan.Expr, 0, len(lockOp.targets))
	for i := range lockOp.targets {
		if lockOp.targets[i].lockRows != nil {
			exprs = append(exprs, lockOp.targets[i].lockRows)
		}
	}
	return exprs
}

func (lockOp *LockOp) RewriteLockRowsExpressions(rewrite func(*plan.Expr) (*plan.Expr, bool, error)) (bool, error) {
	folded := false
	targets := make([]lockTarget, len(lockOp.targets))
	copy(targets, lockOp.targets)
	for i := range targets {
		if targets[i].lockRows == nil {
			continue
		}
		expr, exprFolded, err := rewrite(targets[i].lockRows)
		if err != nil {
			return false, err
		}
		if exprFolded {
			targets[i].lockRows = expr
			folded = true
		}
	}
	if folded {
		lockOp.targets = targets
	}
	return folded, nil
}

// LockTable lock all table, used for delete, truncate and drop table
func (lockOp *LockOp) LockTable(
	tableID uint64,
	changeDef bool) *LockOp {
	return lockOp.LockTableWithMode(
		tableID,
		lock.LockMode_Exclusive,
		changeDef)
}

// LockTableWithMode is similar to LockTable, but with specify
// lock mode
func (lockOp *LockOp) LockTableWithMode(
	tableID uint64,
	mode lock.LockMode,
	changeDef bool) *LockOp {
	for idx := range lockOp.targets {
		if lockOp.targets[idx].tableID == tableID {
			lockOp.targets[idx].lockTable = true
			lockOp.targets[idx].changeDef = changeDef
			lockOp.targets[idx].mode = mode
			break
		}
	}
	return lockOp
}

// AddLockTargetWithPartition add lock targets for partition tables. Our partitioned table implementation
// has each partition as a separate table. So when modifying data, these rows may belong to different
// partitions. For lock op does not care about the logic of data and partition mapping calculation, the
// caller needs to tell the lock op.
//
// tableIDs: the set of ids of the sub-tables of the partition to which the data of the current operation is
// attributed after calculation.
//
// partitionTableIDMappingInBatch: the ID index of the sub-table corresponding to the data. Index of tableIDs
func (lockOp *LockOp) AddLockTargetWithPartition(
	tableIDs []uint64,
	primaryColumnIndexInBatch int32,
	primaryColumnType types.Type,
	refreshTimestampIndexInBatch int32,
	lockRows *plan.Expr,
	lockTableAtTheEnd bool,
	partitionTableIDMappingInBatch int32) *LockOp {
	return lockOp.AddLockTargetWithPartitionAndMode(
		tableIDs,
		lock.LockMode_Exclusive,
		primaryColumnIndexInBatch,
		primaryColumnType,
		refreshTimestampIndexInBatch,
		lockRows,
		lockTableAtTheEnd,
		partitionTableIDMappingInBatch)
}

// AddLockTargetWithPartitionAndMode is similar to AddLockTargetWithPartition, but you can specify
// the lock mode
func (lockOp *LockOp) AddLockTargetWithPartitionAndMode(
	tableIDs []uint64,
	mode lock.LockMode,
	primaryColumnIndexInBatch int32,
	primaryColumnType types.Type,
	refreshTimestampIndexInBatch int32,
	lockRows *plan.Expr,
	lockTableAtTheEnd bool,
	partitionTableIDMappingInBatch int32) *LockOp {
	if len(tableIDs) == 0 {
		panic("invalid partition table ids")
	}

	// only one partition table, process as normal table
	if len(tableIDs) == 1 {
		return lockOp.AddLockTarget(tableIDs[0],
			nil,
			primaryColumnIndexInBatch,
			primaryColumnType,
			-1,
			refreshTimestampIndexInBatch,
			lockRows,
			lockTableAtTheEnd,
		)
	}

	for _, tableID := range tableIDs {
		lockOp.targets = append(lockOp.targets, lockTarget{
			tableID:                      tableID,
			primaryColumnIndexInBatch:    primaryColumnIndexInBatch,
			primaryColumnType:            primaryColumnType,
			refreshTimestampIndexInBatch: refreshTimestampIndexInBatch,
			filter:                       getRowsFilter(tableID, tableIDs),
			filterColIndexInBatch:        partitionTableIDMappingInBatch,
			mode:                         mode,
			lockRows:                     lockRows,
			lockTableAtTheEnd:            lockTableAtTheEnd,
		})
	}
	return lockOp
}

func (lockOp *LockOp) Reset(proc *process.Process, pipelineFailed bool, err error) {
	lockOp.cleanNoWaitBatches(proc)
	lockOp.resetParker()
	lockOp.ctr.retryError = nil
	lockOp.ctr.defChanged = false
	lockOp.ctr.lockCount = 0
}

// Free free mem
func (lockOp *LockOp) Free(proc *process.Process, pipelineFailed bool, err error) {
	lockOp.cleanNoWaitBatches(proc)
	lockOp.cleanParker()
	lockOp.ctr.relations = nil
}

func (lockOp *LockOp) ExecProjection(proc *process.Process, input *batch.Batch) (*batch.Batch, error) {
	return input, nil
}

func (lockOp *LockOp) resetParker() {
	if lockOp.ctr.parker != nil {
		lockOp.ctr.parker.Reset()
	}
}

func (lockOp *LockOp) cleanParker() {
	if lockOp.ctr.parker != nil {
		lockOp.ctr.parker.Close()
		lockOp.ctr.parker = nil
	}
}

func dedupLockRows(rows [][]byte) [][]byte {
	if len(rows) <= 1 {
		return rows
	}
	slices.SortFunc(rows, func(a, b []byte) int {
		return bytes.Compare(a, b)
	})
	deduped := rows[:1]
	for i := 1; i < len(rows); i++ {
		if !bytes.Equal(rows[i], rows[i-1]) {
			deduped = append(deduped, rows[i])
		}
	}
	return deduped
}

func getRowsFilter(
	tableID uint64,
	partitionTables []uint64) RowsFilter {
	return func(
		row int,
		filterCols []int32) bool {
		return partitionTables[filterCols[row]] == tableID
	}
}

func (opts LockOptions) withLockRead(root *resource.Root, observation *resource.LockReadObservation) LockOptions {
	opts.lockReadRoot = root
	opts.lockRead = observation
	return opts
}

func isPublisherPointLock(bat *batch.Batch, idx int32, pkType types.Type, partitionIdx int32, opts LockOptions, publisher uint32) bool {
	if opts.lockTable || opts.changeDef || opts.filter != nil || partitionIdx != -1 ||
		opts.sharding != lock.Sharding_None || pkType.Oid != types.T_int32 ||
		bat == nil || bat.RowCount() != 1 || idx < 0 || int(idx) >= len(bat.Vecs) {
		return false
	}
	vec := bat.GetVector(idx)
	return vec != nil && vec.GetType().Oid == types.T_int32 && vec.Length() == 1 &&
		!vec.IsNull(0) && uint32(vector.GetFixedAtWithTypeCheck[int32](vec, 0)) == publisher
}

func (opts LockOptions) checkQueryPublicationPublisher(
	ctx context.Context,
	proc *process.Process,
	analyzer process.Analyzer,
	tableID uint64,
	eng engine.Engine,
	bat *batch.Batch,
	idx int32,
	snapshot, locked timestamp.Timestamp,
) error {
	if locked.IsEmpty() {
		return moerr.NewTxnWWConflict(ctx, tableID, "missing publisher lock timestamp")
	}
	// The owner reports its table watermark for a new or reentrant lock and
	// the key's commit watermark after a wait. A visible version at the SI
	// snapshot is allowed. No writer can commit on this key while we hold it.
	from := snapshot.Next()
	if locked.Less(from) {
		return nil
	}
	txnClient := proc.Base.TxnClient
	if txnClient == nil {
		return moerr.NewTxnWWConflict(ctx, tableID, "missing publisher logtail frontier")
	}
	start := time.Now()
	applied, err := waitLockReadLogtail(ctx, txnClient, locked, opts.lockRead)
	analyzeLockWaitTime(analyzer, start)
	if err != nil {
		return err
	}
	// WaitLogTailAppliedAt returns the first timestamp after the applied
	// frontier. Use only the bound observed at the lock owner for the probe.
	if !locked.Less(applied) {
		return moerr.NewTxnWWConflict(ctx, tableID, "publisher logtail frontier did not cover the lock timestamp")
	}
	dbName, tableName, relation, err := eng.GetRelationById(proc.Ctx, proc.GetTxnOperator(), tableID)
	if err != nil {
		return err
	}
	if relation == nil || dbName != catalog.MO_CATALOG || tableName != catalog.MOAccountTable {
		return moerr.NewInternalError(ctx, "invalid query publication publisher relation")
	}
	changed, err := opts.checkPKVersions(proc, relation, analyzer, tableID, eng, bat, idx, -1, from, locked)
	if err != nil {
		return err
	}
	if changed {
		return moerr.NewTxnWWConflict(ctx, tableID, "query publication publisher changed after the SI snapshot")
	}
	return nil
}

func waitLockReadLogtail(ctx context.Context, txnClient client.TxnClient, target timestamp.Timestamp, observation *resource.LockReadObservation) (timestamp.Timestamp, error) {
	start := observation.Start()
	ts, err := txnClient.WaitLogTailAppliedAt(ctx, target)
	observation.Finish(ctx, resource.LockReadLogtail, start, err)
	return ts, err
}

func (opts LockOptions) checkPKVersions(
	proc *process.Process,
	rel engine.Relation,
	analyzer process.Analyzer,
	tableID uint64,
	eng engine.Engine,
	bat *batch.Batch,
	idx int32,
	partitionIdx int32,
	from, to timestamp.Timestamp,
) (bool, error) {
	if opts.hasNewVersionInRangeFunc != nil {
		return opts.hasNewVersionInRangeFunc(proc, rel, analyzer, tableID, eng, bat, idx, partitionIdx, from, to)
	}

	return hasNewVersionInRange(proc, rel, analyzer, tableID, eng, bat, idx, partitionIdx, from, to, opts.lockRead)
}

// [from, to].
// 1. if has a mvcc record <= from, return false, means no changed
// 2. otherwise return true, changed
func hasNewVersionInRange(
	proc *process.Process,
	rel engine.Relation,
	analyzer process.Analyzer,
	tableID uint64,
	eng engine.Engine,
	bat *batch.Batch,
	idx int32,
	partitionIdx int32,
	from, to timestamp.Timestamp,
	observation *resource.LockReadObservation,
) (bool, error) {
	if bat == nil {
		return false, nil
	}

	if rel == nil {
		var err error
		txnOp := proc.GetTxnOperator()
		_, _, rel, err = eng.GetRelationById(proc.Ctx, txnOp, tableID)
		if err != nil {
			if strings.Contains(err.Error(), "can not find table by id") {
				return false, nil
			}
			return false, err
		}
	}

	crs := analyzer.GetOpCounterSet()
	newCtx := perfcounter.AttachS3RequestKey(proc.Ctx, crs)
	newCtx = resource.ContextWithLockReadPK(newCtx, observation)

	fromTS := types.BuildTS(from.PhysicalTime, from.LogicalTime)
	toTS := types.BuildTS(to.PhysicalTime, to.LogicalTime)

	changed, err := process.MeasureFilesystemWait(analyzer, func() (bool, error) {
		start := observation.Start()
		changed, err := rel.PrimaryKeysMayBeModified(newCtx, fromTS, toTS, bat, idx, partitionIdx)
		observation.Finish(newCtx, resource.LockReadPKCheck, start, err)
		return changed, err
	})

	return changed, err
}

func analyzeLockWaitTime(analyzer process.Analyzer, start time.Time) {
	if analyzer != nil {
		process.StopAnalyzerWait(analyzer, start, resource.WaitLock)
		analyzer.AddWaitLockTime(start)
	}
}

func lockTalbeIfLockCountIsZero(
	proc *process.Process,
	lockOp *LockOp,
) error {
	ctr := lockOp.ctr
	if ctr.lockCount != 0 {
		return nil
	}
	for idx := 0; idx < len(lockOp.targets); idx++ {
		target := lockOp.targets[idx]
		if target.lockRows != nil {
			err := lockTargetWithRows(proc, lockOp, idx, target)
			if err != nil {
				return err
			}
		} else {
			if !target.lockTableAtTheEnd {
				continue
			}
			if target.requireExactRows {
				return moerr.NewLockNeedUpgradeNoCtx()
			}
			err := lockTableWithModeAndContext(proc.Ctx, lockOp.engine, proc, target.tableID,
				target.primaryColumnType, target.mode, false, true, target.forShare)
			if err != nil {
				return err
			}
		}
	}
	ctr.lockCount = 1

	return nil
}

func lockTargetWithRows(
	proc *process.Process,
	lockOp *LockOp,
	idx int,
	target lockTarget,
) error {
	vec, free, err := colexec.GetReadonlyResultFromNoColumnExpression(proc, target.lockRows)
	if err != nil {
		return err
	}
	defer free()

	bat := batch.NewWithSize(int(target.primaryColumnIndexInBatch) + 1)
	bat.Vecs[target.primaryColumnIndexInBatch] = vec
	bat.SetRowCount(vec.Length())

	return performLock(bat, proc, lockOp, lockOp.OpAnalyzer, idx)
}
