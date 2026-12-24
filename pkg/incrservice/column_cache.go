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

package incrservice

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"go.uber.org/zap"
	"golang.org/x/exp/constraints"
)

var (
	maxRetryTimes = 2
)

type columnCache struct {
	sync.RWMutex
	logger        *log.MOLogger
	col           AutoColumn
	epochKnown    bool
	cfg           Config
	ranges        *ranges
	allocator     valueAllocator
	allocation    *allocationAttempt
	pending       *pendingAllocation
	overflow      bool
	terminal      bool
	terminalValue uint64
	terminalTS    timestamp.Timestamp
	// hasIssued and lastIssued prove the highest value actually handed to an
	// insert by this cache. Allocation and manual high-water updates do not
	// advance this marker.
	hasIssued  bool
	lastIssued uint64
	// For the load scenario, if the machine is good enough, there will be very many goroutines to
	// concurrently fetch the value of the self-increasing column, which will immediately trigger
	// the cache of the self-increasing column to be insufficient and thus go to the store to allocate
	// a new cache, which causes the load to block all due to this allocation being slow. The idea of
	// our optimization here is to reduce the number of allocations as much as possible, add an atomic
	// counter, check how many concurrent requests are waiting when allocating (of course this is
	// imprecise, but it doesn't matter), and then allocate more than one at a time.
	concurrencyApply atomic.Uint64
	allocateCount    atomic.Uint64
	committed        bool
	retired          bool
	// Only demand batches use this gate. It is independent of cache lifecycle locks.
	demandTurn  chan struct{}
	transferred bool
}

// Closing done publishes an immutable result to every waiter on this attempt.
type allocationAttempt struct {
	done chan struct{}
	err  error
}

func newAllocationAttempt() *allocationAttempt {
	return &allocationAttempt{done: make(chan struct{})}
}

func newColumnCache(
	sid string,
	col AutoColumn,
	cfg Config,
	committed bool,
	allocator valueAllocator,
) *columnCache {
	item := &columnCache{
		logger:    getLogger(sid).Named("incrservice"),
		col:       col,
		cfg:       cfg,
		allocator: allocator,
		overflow:  col.Offset == math.MaxUint64,
		ranges:    &ranges{step: col.Step, values: make([]uint64, 0, 1)},
		committed: committed,
	}
	if col.onDemand {
		item.demandTurn = make(chan struct{}, 1)
	}
	return item
}

// The caller holds the column lock and supplies either a transferred range
// or an independent statement checkpoint. Neither copy shares mutable locks.
func (col *columnCache) copyWithRangesLocked(metadata AutoColumn, ranges *ranges) *columnCache {
	copy := &columnCache{
		logger:        col.logger,
		col:           metadata,
		epochKnown:    col.epochKnown,
		cfg:           col.cfg,
		ranges:        ranges,
		allocator:     col.allocator,
		overflow:      col.overflow,
		terminal:      col.terminal,
		terminalValue: col.terminalValue,
		terminalTS:    col.terminalTS,
		committed:     col.committed,
		hasIssued:     col.hasIssued,
		lastIssued:    col.lastIssued,
	}
	if metadata.onDemand {
		copy.demandTurn = make(chan struct{}, 1)
	}
	return copy
}

func (col *columnCache) reserve(ctx context.Context, tableID uint64, txnOp client.TxnOperator) error {
	if col.col.onDemand {
		return nil
	}
	col.Lock()
	if col.pending != nil {
		defer col.Unlock()
		return col.waitPrevAllocatingLocked(ctx)
	}
	attempt := col.preAllocateLocked(ctx, tableID, col.cfg.CountPerAllocate, txnOp)
	col.Unlock()
	// No DML can use this column yet. Consume its first completion even if the
	// worker already cleared allocating, or a fast epoch rejection is lost.
	if attempt != nil {
		// The cold-cache builder owns the public grant. Always collect the
		// result for publication, even if all statement waiters have left.
		var canceled <-chan struct{}
		if txnOp != nil {
			canceled = ctx.Done()
		}
		select {
		case <-attempt.done:
			return attempt.err
		case <-canceled:
			return ctx.Err()
		}
	}
	return nil
}

func (col *columnCache) current(ctx context.Context) (uint64, error) {
	col.Lock()
	defer col.Unlock()
	if err := col.waitPrevAllocatingLocked(ctx); err != nil {
		return 0, err
	}
	if col.transferred {
		return 0, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if v := col.ranges.current(); v != 0 {
		return v, nil
	}
	if col.terminal {
		return col.terminalValue, nil
	}
	return 0, nil
}

func (col *columnCache) insertAutoValues(
	ctx context.Context,
	tableID uint64,
	vec *vector.Vector,
	rows int,
	txnOp client.TxnOperator) (GeneratedIDs, error) {
	switch vec.GetType().Oid {
	case types.T_int8:
		return insertAutoValues[int8](
			ctx,
			tableID,
			vec,
			rows,
			math.MaxInt8,
			col,
			func(v uint64) error {
				if v == 0 {
					v = math.MaxInt8 + 1
				}
				return moerr.NewOutOfRangef(
					ctx,
					"tinyint",
					"value %v",
					v)
			},
			txnOp)
	case types.T_int16:
		return insertAutoValues[int16](
			ctx,
			tableID,
			vec,
			rows,
			math.MaxInt16,
			col,
			func(v uint64) error {
				if v == 0 {
					v = math.MaxInt16 + 1
				}
				return moerr.NewOutOfRangef(
					ctx,
					"smallint",
					"value %v",
					v)
			},
			txnOp)
	case types.T_int32:
		return insertAutoValues[int32](
			ctx,
			tableID,
			vec, rows,
			math.MaxInt32,
			col,
			func(v uint64) error {
				if v == 0 {
					v = math.MaxInt32 + 1
				}
				return moerr.NewOutOfRangef(
					ctx,
					"int",
					"value %v",
					v)
			},
			txnOp)
	case types.T_int64:
		return insertAutoValues[int64](
			ctx,
			tableID,
			vec,
			rows,
			math.MaxInt64,
			col,
			func(v uint64) error {
				if v == 0 {
					v = math.MaxInt64 + 1
				}
				return moerr.NewOutOfRangef(
					ctx,
					"bigint",
					"value %v",
					v)
			},
			txnOp)
	case types.T_uint8:
		return insertAutoValues[uint8](
			ctx,
			tableID,
			vec,
			rows,
			math.MaxUint8,
			col,
			func(v uint64) error {
				if v == 0 {
					v = math.MaxUint8 + 1
				}
				return moerr.NewOutOfRangef(
					ctx,
					"tinyint unsigned",
					"value %v",
					v)
			},
			txnOp)
	case types.T_uint16:
		return insertAutoValues[uint16](
			ctx,
			tableID,
			vec,
			rows,
			math.MaxUint16,
			col,
			func(v uint64) error {
				if v == 0 {
					v = math.MaxUint16 + 1
				}
				return moerr.NewOutOfRangef(
					ctx,
					"smallint unsigned",
					"value %v",
					v)
			},
			txnOp)
	case types.T_uint32:
		return insertAutoValues[uint32](
			ctx,
			tableID,
			vec,
			rows,
			math.MaxUint32,
			col,
			func(v uint64) error {
				if v == 0 {
					v = math.MaxUint32 + 1
				}
				return moerr.NewOutOfRangef(
					ctx,
					"int unsigned",
					"value %v",
					v)
			},
			txnOp)
	case types.T_uint64:
		return insertAutoValues[uint64](
			ctx,
			tableID,
			vec,
			rows,
			math.MaxUint64,
			col,
			func(v uint64) error {
				return moerr.NewOutOfRange(
					ctx,
					"bigint unsigned",
					"auto_incrment column constant value overflows bigint unsigned",
				)
			},
			txnOp)
	default:
		return GeneratedIDs{}, moerr.NewInvalidInputf(ctx, "invalid auto_increment type '%v'", vec.GetType().Oid)
	}
}

func (col *columnCache) excludeManualValues(ctx context.Context, manuals *roaring64.Bitmap, skipped *ranges) (bool, error) {
	col.Lock()
	defer col.Unlock()
	if err := col.waitPrevAllocatingLocked(ctx); err != nil {
		return false, err
	}
	if col.transferred {
		return false, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}

	it := manuals.Iterator()
	var maxValue uint64
	for it.HasNext() {
		maxValue = it.Next()
		col.ranges.setManual(maxValue, skipped)
	}
	// Publish the exclusive floor before another refill can start. The store
	// may still grant a block covering maxValue before UpdateMinValue runs.
	col.ranges.manualFloor = max(col.ranges.manualFloor, maxValue)
	covered := !col.ranges.empty() || col.terminal && col.terminalValue >= maxValue
	if col.terminal && maxValue >= col.terminalValue || maxValue == math.MaxUint64 {
		col.terminal = false
		col.terminalValue = 0
		col.terminalTS = timestamp.Timestamp{}
		col.overflow = true
	}
	return !covered, nil
}

func (col *columnCache) persistManualValue(ctx context.Context, tableID, value uint64, txnOp client.TxnOperator) error {
	return col.allocator.updateMinValue(col.allocationContext(ctx, txnOp), tableID, col.col.ColName, value, txnOp)
}

func (col *columnCache) applyAutoValues(
	ctx context.Context,
	tableID uint64,
	rows int,
	skipped *ranges,
	filter func(i int) bool,
	apply func(int, uint64, timestamp.Timestamp) error,
	txnOp client.TxnOperator) error {
	cul := col.concurrencyApply.Load()
	col.concurrencyApply.Add(1)
	col.Lock()
	defer col.Unlock()

	if err := col.waitPrevAllocatingLocked(ctx); err != nil {
		return err
	}
	if col.transferred {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}

	wait := func() (bool, error) {
		if col.overflow {
			return true, nil
		}

		if col.ranges.empty() && !col.terminal {
			if err := col.allocateLocked(ctx, tableID, rows, cul, txnOp); err != nil {
				return false, err
			}
			if col.ranges.empty() && !col.terminal && !col.overflow {
				// This block was fully covered by a concurrent manual floor.
				return false, moerr.NewTxnNeedRetry(ctx)
			}
		}
		return col.overflow, nil
	}
	for i := 0; i < rows; i++ {
		if filter(i) {
			continue
		}
		if skipped != nil &&
			skipped.left() > 0 {
			value := skipped.current()
			if err := apply(i, value, skipped.oldestAllocateAt()); err != nil {
				return err
			}
			skipped.next()
			col.recordIssuedLocked(value)
			continue
		}
		overflow, err := wait()
		if err != nil {
			return err
		}
		if overflow {
			return apply(i, 0, timestamp.Timestamp{})
		}
		allocatedAt := col.oldestAllocateAtLocked()
		value := col.ranges.next()
		if value == 0 && col.terminal {
			value = col.terminalValue
			col.terminal = false
			col.terminalValue = 0
			col.terminalTS = timestamp.Timestamp{}
			col.overflow = true
		}
		if err := apply(i, value, allocatedAt); err != nil {
			return err
		}
		col.recordIssuedLocked(value)
	}
	return nil
}

func (col *columnCache) recordIssuedLocked(value uint64) {
	if value == 0 {
		return
	}
	col.hasIssued = true
	if value > col.lastIssued {
		col.lastIssued = value
	}
}

// Public allocations run in independent transactions, including background
// refills whose context no longer carries the caller's catalog snapshot.
func (col *columnCache) allocationContext(ctx context.Context, txnOp client.TxnOperator) context.Context {
	if txnOp != nil || (!col.epochKnown && col.col.epoch == 0) {
		return ctx
	}
	return WithAutoIncrementEpoch(ctx, col.col.epoch, nil)
}

func (col *columnCache) preAllocate(
	ctx context.Context,
	tableID uint64,
	count int,
	txnOp client.TxnOperator) {
	if col.col.onDemand {
		return
	}
	col.Lock()
	defer col.Unlock()
	col.preAllocateLocked(ctx, tableID, count, txnOp)
}

func (col *columnCache) preAllocateLocked(ctx context.Context, tableID uint64, count int, txnOp client.TxnOperator) *allocationAttempt {
	if col.allocation != nil {
		return col.allocation
	}
	if col.retired || col.pending != nil || col.overflow || col.terminal || col.ranges.left() >= count {
		return nil
	}
	attempt := newAllocationAttempt()
	col.allocation = attempt
	if col.cfg.CountPerAllocate > count {
		count = col.cfg.CountPerAllocate
	}
	col.Unlock()
	err := col.allocator.asyncAllocate(
		col.allocationContext(ctx, txnOp),
		tableID,
		col.col.ColName,
		count,
		txnOp,
		func(from, to uint64, lastAllocateAt timestamp.Timestamp, err error) {
			if err == nil {
				col.applyAllocate(from, to, lastAllocateAt, err)
			} else {
				col.applyAllocate(0, 0, timestamp.Timestamp{}, err)
			}
		})
	col.Lock()
	if err != nil {
		_, durable := errors.AsType[*pendingAllocation](err)
		if txnOp == nil && ctx.Err() != nil && !durable && errors.Is(err, context.Cause(ctx)) {
			// Admission failed before any range could commit. Wake live
			// waiters so one can submit again on its own context.
			err = nil
		}
		col.applyAllocateLocked(0, 0, timestamp.Timestamp{}, err)
	}
	return attempt
}

func (col *columnCache) allocateLocked(
	ctx context.Context,
	tableID uint64,
	count int,
	beforeApplyCount uint64,
	txnOp client.TxnOperator) error {
	if err := col.waitPrevAllocatingLocked(ctx); err != nil {
		return err
	}
	if col.retired {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}

	col.allocation = newAllocationAttempt()
	if col.cfg.CountPerAllocate > count {
		count = col.cfg.CountPerAllocate
	}
	n := int(col.concurrencyApply.Load() - beforeApplyCount)
	if n == 0 {
		n = 1
	}

	var from, to uint64
	var allocateAt timestamp.Timestamp
	var err error
	ctx = col.allocationContext(ctx, txnOp)
	for i := 0; i < maxRetryTimes; i++ {
		col.Unlock()
		from, to, allocateAt, err = col.allocator.allocate(
			ctx,
			tableID,
			col.col.ColName,
			count*n,
			txnOp)
		col.Lock()
		col.allocateCount.Add(1)
		if col.retired {
			err = moerr.NewTxnNeedRetryWithDefChanged(ctx)
			break
		}
		if err == nil && to > from && to <= col.ranges.manualFloor {
			// The manual writer may still be persisting the floor, or may
			// have canceled before reaching the store. Advance it before
			// requesting another block. The attempt excludes other refills
			// and manual range mutations while this SQL runs.
			floor := col.ranges.manualFloor
			col.Unlock()
			err = col.persistManualValue(ctx, tableID, floor, txnOp)
			col.Lock()
			if err != nil && txnOp == nil && ctx.Err() != nil {
				// The floor remains installed. A live waiter can retry
				// persistence without inheriting this caller's cancellation.
				col.applyAllocateLocked(0, 0, timestamp.Timestamp{}, nil)
				return context.Cause(ctx)
			}
			if err == nil {
				continue
			}
		}
		_, pending := errors.AsType[*pendingAllocation](err)
		if err == nil || pending || ctx.Err() != nil || (!moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) && !moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict)) {
			break
		}

		col.logger.Error("allocator increment value failed",
			zap.Error(err),
			zap.Uint64("table", col.col.TableID),
			zap.String("col", col.col.ColName))
	}
	if err != nil {
		from, to, allocateAt = 0, 0, timestamp.Timestamp{}
		_, durable := errors.AsType[*pendingAllocation](err)
		if txnOp == nil && ctx.Err() != nil && !durable && errors.Is(err, context.Cause(ctx)) {
			col.applyAllocateLocked(0, 0, timestamp.Timestamp{}, nil)
			return err
		}
	}
	col.applyAllocateLocked(from, to, allocateAt, err)
	if err == nil && ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return err
}

func (col *columnCache) retryAllocation(allocate func() error) error {
	var err error
	for range maxRetryTimes {
		err = allocate()
		col.allocateCount.Add(1)
		if err == nil {
			return nil
		}
		col.logger.Error("allocator increment value failed", zap.Error(err), zap.Uint64("table", col.col.TableID), zap.String("col", col.col.ColName))
		// Only a known abort is safe to retry. Never replay an uncertain commit.
		if !moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) && !moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict) {
			break
		}
	}
	return err
}

func (col *columnCache) allocateDemand(ctx context.Context, tableID uint64, plan func(uint64, uint64) (uint64, error), txnOp client.TxnOperator) (timestamp.Timestamp, error) {
	var ts timestamp.Timestamp
	err := col.retryAllocation(func() error {
		var err error
		ts, err = col.allocator.allocateBatch(col.allocationContext(ctx, txnOp), tableID, col.col.ColName, plan, txnOp)
		return err
	})
	return ts, err
}

func (col *columnCache) maybeAllocate(ctx context.Context, tableID uint64, txnOp client.TxnOperator) error {
	if col.col.onDemand {
		return nil
	}
	col.Lock()
	committed := col.committed
	low := col.ranges.left() <= col.cfg.LowCapacity && !col.terminal
	retired := col.retired
	col.Unlock()
	if low && committed && !retired {
		col.preAllocate(ctx,
			tableID,
			col.cfg.CountPerAllocate,
			txnOp)
	}
	return nil
}

func (col *columnCache) retire() {
	col.Lock()
	col.retired = true
	col.Unlock()
}

func (col *columnCache) applyAllocate(
	from uint64,
	to uint64,
	allocateAt timestamp.Timestamp,
	err error) {
	col.Lock()
	defer col.Unlock()

	col.applyAllocateLocked(from, to, allocateAt, err)
}

func (col *columnCache) applyAllocateLocked(
	from uint64,
	to uint64,
	allocateAt timestamp.Timestamp,
	err error) {
	if err != nil {
		if grant, ok := errors.AsType[*pendingAllocation](err); ok {
			col.pending = grant
		}
	}

	// A wrapped exclusive upper bound means the allocation reached the end of
	// uint64. Keep its final value separately because max+step is not representable.
	if from == math.MaxUint64 && to == math.MaxUint64 {
		col.terminal = false
		col.terminalValue = 0
		col.terminalTS = timestamp.Timestamp{}
		col.overflow = true
	} else if to < from {
		terminalValue := to - col.col.Step
		if from < terminalValue {
			col.ranges.addWithTimestamp(from, terminalValue, allocateAt)
		}
		if terminalValue > col.ranges.manualFloor {
			col.terminal = true
			col.terminalValue = terminalValue
			col.terminalTS = allocateAt
		} else {
			col.overflow = true
		}
	} else if to > from {
		col.ranges.addWithTimestamp(from, to, allocateAt)
	}
	col.allocation.err = err
	close(col.allocation.done)
	col.allocation = nil
}

func (col *columnCache) oldestAllocateAtLocked() timestamp.Timestamp {
	if !col.ranges.empty() {
		return col.ranges.oldestAllocateAt()
	}
	return col.terminalTS
}

func (col *columnCache) waitPrevAllocatingLocked(ctx context.Context) error {
	for {
		if attempt := col.allocation; attempt != nil {
			col.Unlock()
			select {
			case <-ctx.Done():
				col.Lock()
				return ctx.Err()
			case <-attempt.done:
				col.Lock()
				if attempt.err != nil {
					return attempt.err
				}
			}
			continue
		}
		grant := col.pending
		if grant == nil {
			return ctx.Err()
		}
		// Retry only visibility. The reservation is already durable, so
		// a canceled waiter leaves it for another live caller to reconcile.
		col.allocation = newAllocationAttempt()
		col.Unlock()
		err := grant.await(ctx)
		col.Lock()
		if ctx.Err() != nil && err != nil {
			col.applyAllocateLocked(0, 0, timestamp.Timestamp{}, nil)
			return ctx.Err()
		}
		if err != nil {
			col.applyAllocateLocked(0, 0, timestamp.Timestamp{}, err)
			return err
		}
		col.pending = nil
		col.applyAllocateLocked(grant.from, grant.to, grant.CommitTS, nil)
	}
}

func (col *columnCache) close() error {
	return nil
}

func insertAutoValues[T constraints.Integer](
	ctx context.Context,
	tableID uint64,
	vec *vector.Vector,
	rows int,
	max T,
	col *columnCache,
	outOfRangeError func(v uint64) error,
	txnOp client.TxnOperator) (GeneratedIDs, error) {
	// all values are filled after insert
	defer func() {
		vec.SetNulls(nil)
		col.maybeAllocate(ctx, tableID, txnOp)
	}()

	vs := vector.MustFixedColWithTypeCheck[T](vec)
	autoCount := vec.GetNulls().Count()
	var generated GeneratedIDs
	var oldest timestamp.Timestamp
	apply := func(i int, v uint64, allocatedAt timestamp.Timestamp) error {
		if v > uint64(max) || v == 0 {
			return outOfRangeError(v)
		}
		vs[i] = T(v)
		if generated.First == 0 {
			generated.First = v
			oldest = allocatedAt
		} else if allocatedAt.Less(oldest) {
			oldest = allocatedAt
		}
		generated.Last = v
		return nil
	}
	if col.col.onDemand {
		if err := insertDemandValues(ctx, tableID, vs[:rows], vec.GetNulls(), uint64(max), col, apply, outOfRangeError, txnOp); err != nil {
			return GeneratedIDs{}, err
		}
		if !col.col.isInternal {
			generated.recordAllocation(col.col.ColIndex, oldest)
		}
		return generated, nil
	}

	// has manual values, we reuse skipped auto values, and update cache max value to store
	var skipped *ranges
	if autoCount < rows {
		skipped = &ranges{step: col.col.Step}
		manuals := roaring64.NewBitmap()
		for i, v := range vs {
			// A NULL slot can still contain a stale value in the backing vector.
			if !nulls.Contains(vec.GetNulls(), uint64(i)) && v > 0 {
				manuals.Add(uint64(v))
			}
		}
		if !manuals.IsEmpty() {
			persist, err := col.excludeManualValues(ctx, manuals, skipped)
			if err != nil {
				return GeneratedIDs{}, err
			}
			if persist {
				if err := col.persistManualValue(ctx, tableID, manuals.Maximum(), txnOp); err != nil {
					return GeneratedIDs{}, err
				}
			}
		}
	}
	// A clone reads the durable offset immediately after an explicit insert.
	// Finish refilling an exhausted range before returning from this write.
	col.preAllocate(ctx, tableID, rows, txnOp)
	err := col.applyAutoValues(
		ctx,
		tableID,
		rows,
		skipped,
		func(i int) bool {
			filter := autoCount < rows &&
				!nulls.Contains(vec.GetNulls(), uint64(i))
			if filter && skipped != nil {
				skipped.updateTo(uint64(vs[i]))
			}
			return filter
		},
		apply,
		txnOp)
	if err != nil {
		return GeneratedIDs{}, err
	}
	if !col.col.isInternal {
		generated.recordAllocation(col.col.ColIndex, oldest)
	}
	return generated, nil
}

// Demand allocations have no speculative suffix. Serialize manual minimum
// updates with generated batches and plan mixed rows from the locked durable
// offset, excluding future explicit IDs without skipping their row-order effects.
func insertDemandValues[T constraints.Integer](
	ctx context.Context,
	tableID uint64,
	vs []T,
	nsp *nulls.Nulls,
	limit uint64,
	col *columnCache,
	apply func(int, uint64, timestamp.Timestamp) error,
	outOfRangeError func(uint64) error,
	txnOp client.TxnOperator,
) error {
	select {
	case col.demandTurn <- struct{}{}:
		defer func() { <-col.demandTurn }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := col.checkDemand(ctx); err != nil {
		return err
	}

	autoCount := nsp.Count()
	if autoCount == 0 {
		var minimum T
		for _, v := range vs {
			minimum = max(minimum, v)
		}
		if minimum > 0 {
			return col.persistManualValue(ctx, tableID, uint64(minimum), txnOp)
		}
		return nil
	}
	if autoCount == len(vs) {
		// Validate the entire range against the locked offset before persisting it.
		var first, stride uint64
		plan := func(offset, step uint64) (uint64, error) {
			if step == 0 {
				return 0, moerr.NewInvalidState(ctx, "zero auto-increment step")
			}
			if offset > limit || uint64(autoCount) > (limit-offset)/step {
				// Report the first rejected candidate, without consuming the
				// valid prefix or advancing the counter on a failed batch.
				if offset < limit {
					offset += (limit - offset) / step * step
				}
				if offset > math.MaxUint64-step {
					return 0, outOfRangeError(0)
				}
				return 0, outOfRangeError(offset + step)
			}
			first, stride = offset+step, step
			return offset + uint64(autoCount)*step, nil
		}
		ts, err := col.allocateDemand(ctx, tableID, plan, txnOp)
		if err != nil {
			return err
		}
		col.Lock()
		defer col.Unlock()
		for i, v := 0, first; i < autoCount; i, v = i+1, v+stride {
			if err := apply(i, v, ts); err != nil {
				return err
			}
			col.recordIssuedLocked(v)
		}
		return nil
	}

	// The allocator can continue after the caller cancels and frees its
	// vector. Copy the input, and publish generated IDs only after the
	// store commits the plan (which it may recompute on a retry).
	type row struct {
		value uint64
		auto  bool
	}
	rows := make([]row, len(vs))
	manuals := roaring64.NewBitmap()
	for i, v := range vs {
		if nulls.Contains(nsp, uint64(i)) {
			rows[i].auto = true
		} else if v > 0 {
			rows[i].value = uint64(v)
			manuals.Add(uint64(v))
		}
	}
	generated := make([]uint64, autoCount)
	plan := func(offset, step uint64) (uint64, error) {
		if step == 0 {
			return 0, moerr.NewInvalidState(ctx, "zero auto-increment step")
		}
		next := 0
		for _, row := range rows {
			if !row.auto {
				offset = max(offset, row.value)
				continue
			}
			for {
				if offset > math.MaxUint64-step {
					return 0, outOfRangeError(0)
				}
				offset += step
				if offset > limit {
					return 0, outOfRangeError(offset)
				}
				if !manuals.Contains(offset) {
					break
				}
			}
			generated[next] = offset
			next++
		}
		return offset, nil
	}
	ts, err := col.allocateDemand(ctx, tableID, plan, txnOp)
	if err != nil {
		return err
	}
	col.Lock()
	defer col.Unlock()
	next := 0
	for i, row := range rows {
		if row.auto {
			if err := apply(i, generated[next], ts); err != nil {
				return err
			}
			col.recordIssuedLocked(generated[next])
			next++
		}
	}
	return nil
}

func (col *columnCache) checkDemand(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	col.RLock()
	defer col.RUnlock()
	if col.retired {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return nil
}
