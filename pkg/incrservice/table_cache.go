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
	"sync"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

// A build publishes one outcome to all callers waiting for the same
// reservation. Its owner writes the result before closing ready.
type tableCacheBuild struct {
	ready chan struct{}
	cache incrTableCache
	err   error
	// Public admission owns this metadata read until a reservation starts.
	readCancel        context.CancelFunc
	waiters           int
	allocationWaiters int
	allocating        bool
}

func (b *tableCacheBuild) wait(ctx context.Context, shutdown <-chan struct{}) error {
	select {
	case <-b.ready:
		if err := ctx.Err(); err != nil {
			return err
		}
		return b.err
	case <-ctx.Done():
		return ctx.Err()
	case <-shutdown:
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
}

// The caller holds the lock protecting the current cache. A successful
// build can be invalidated before a waiter resumes.
func (b *tableCacheBuild) acquireLocked(ctx context.Context, current incrTableCache) (incrTableCache, error) {
	if current == nil || current != b.cache {
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	current.acquire()
	return current, nil
}

type tableCache struct {
	logger             *log.MOLogger
	tableID            uint64
	epochID            uint32
	metadataEpochFloor uint32
	cols               []AutoColumn
	// Number of columns with usable grants. After publication writers hold
	// both service.mu (admission) and c.mu (metadata). Readers hold either.
	reserved int

	lifecycle struct {
		sync.Mutex
		users   int
		retired bool
		closed  bool
	}

	mu struct {
		sync.RWMutex
		committed bool
		txnOp     client.TxnOperator
		cols      map[string]*columnCache
	}
}

func newTableCache(
	ctx context.Context,
	sid string,
	tableID uint64,
	epoch uint32,
	cols []AutoColumn,
	cfg Config,
	allocator valueAllocator,
	txnOp client.TxnOperator,
	committed bool) (incrTableCache, error) {
	normalized := append([]AutoColumn(nil), cols...)
	for i := range normalized {
		normalized[i].ColName = sqlcompat.ToLower(normalized[i].ColName)
		normalized[i].catalogName = sqlcompat.ToLower(normalized[i].catalogName)
		normalized[i].epoch = epoch
	}
	c := &tableCache{
		logger:             getLogger(sid).Named("incrservice"),
		tableID:            tableID,
		epochID:            epoch,
		metadataEpochFloor: epoch,
		cols:               normalized,
	}
	c.mu.cols = make(map[string]*columnCache, len(cols))
	c.mu.txnOp = txnOp
	c.mu.committed = committed
	for _, col := range normalized {
		if _, exists := c.mu.cols[col.ColName]; exists {
			c.retire()
			return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		cc := newColumnCache(sid, col, cfg, committed, allocator)
		cc.epochKnown = true
		c.mu.cols[col.ColName] = cc
	}
	var err error
	c.reserved, err = c.reserveColumns(ctx, txnOp)
	if err != nil {
		_, pending := errors.AsType[*pendingAllocation](err)
		if !committed || (c.reserved == 0 && !pending) {
			c.retire()
			return nil, err
		}
	}
	return c, err
}

// Each public column commits independently. On failure, retry only the
// missing suffix before allowing a single row to consume any of the grants.
func (c *tableCache) reserveColumns(ctx context.Context, txnOp client.TxnOperator) (int, error) {
	for i := c.reserved; i < len(c.cols); i++ {
		col := c.mu.cols[c.cols[i].ColName]
		if err := col.reserve(ctx, c.tableID, txnOp); err != nil {
			return i, err
		}
	}
	return len(c.cols), nil
}

func (c *tableCache) commit() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mu.committed {
		panic("commit already committed cache")
	}
	c.mu.committed = true
	c.mu.txnOp = nil
	for _, col := range c.mu.cols {
		col.Lock()
		col.committed = true
		col.Unlock()
	}
}

func (c *tableCache) getTxn() client.TxnOperator {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mu.txnOp
}

func (c *tableCache) applyRenamesToCols(ops []renameColumnOp) (updated []AutoColumn, alreadyApplied bool, matched bool) {
	finalByIndex := make(map[int]string, len(ops))
	for _, op := range ops {
		finalByIndex[op.colIndex] = op.newName
	}
	allFinal := true
	for colIndex, finalName := range finalByIndex {
		found := false
		for _, col := range c.cols {
			if (colIndex < 0 || col.ColIndex == colIndex) && sameColumnName(col.ColName, finalName) && sameColumnName(col.sqlName(), finalName) {
				found = true
				break
			}
		}
		if !found {
			allFinal = false
			break
		}
	}
	updated = append([]AutoColumn(nil), c.cols...)
	matched = true
	for _, op := range ops {
		if !op.resolveKeys(updated, true) {
			matched = false
			break
		}
	}
	if allFinal && (!matched || equalAutoColumnNames(c.cols, updated)) {
		return nil, true, true
	}
	return updated, false, matched
}

func equalAutoColumnNames(a, b []AutoColumn) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !sameColumnName(a[i].ColName, b[i].ColName) || !sameColumnName(a[i].sqlName(), b[i].sqlName()) {
			return false
		}
	}
	return true
}

// cloneWithRenames builds a brand-new immutable tableCache with updated column
// names and transfers unused cached ranges out of the old columnCaches while
// marking them retired and transferred. Neither c.cols, c.mu.cols, nor any
// columnCache.col.ColName is mutated in-place.
//
// Returns (cloned, keepExisting):
//   - keepExisting == true: c already reflects the final column names; caller keeps c.
//   - cloned != nil: caller replaces c with cloned and retires c.
//   - cloned == nil && !keepExisting: c cannot be safely cloned (partial/in-flight
//     reservation or mismatched columns); caller evicts and retires c to force reload.
func (c *tableCache) cloneWithRenames(ops []renameColumnOp) (*tableCache, bool) {
	if len(ops) == 0 {
		return nil, true
	}
	newAutoCols, alreadyApplied, matched := c.applyRenamesToCols(ops)
	epoch := c.epochID
	for _, op := range ops {
		if op.epoch != nil {
			epoch = *op.epoch
		}
	}
	if alreadyApplied {
		if epoch == c.epochID {
			return nil, true
		}
		newAutoCols = append([]AutoColumn(nil), c.cols...)
	}
	if !matched {
		return nil, false
	}

	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.reserved < len(c.cols) {
		return nil, false
	}
	oldCols := make([]*columnCache, len(c.cols))
	seen := make(map[*columnCache]struct{}, len(c.cols))
	names := make(map[string]struct{}, len(c.cols))
	for i, col := range c.cols {
		cc := c.mu.cols[col.ColName]
		if cc == nil || cc.col.ColIndex != col.ColIndex {
			return nil, false
		}
		if _, duplicate := seen[cc]; duplicate {
			return nil, false
		}
		if _, duplicate := names[newAutoCols[i].ColName]; duplicate {
			return nil, false
		}
		seen[cc] = struct{}{}
		names[newAutoCols[i].ColName] = struct{}{}
		oldCols[i] = cc
	}
	for i, cc := range oldCols {
		cc.Lock()
		if cc.retired || cc.allocation != nil || cc.pending != nil {
			for j := i; j >= 0; j-- {
				oldCols[j].Unlock()
			}
			return nil, false
		}
	}

	cloned := &tableCache{
		logger:             c.logger,
		tableID:            c.tableID,
		epochID:            epoch,
		metadataEpochFloor: c.metadataEpochFloor,
		cols:               newAutoCols,
		reserved:           c.reserved,
	}
	cloned.mu.committed = c.mu.committed
	cloned.mu.txnOp = c.mu.txnOp
	cloned.mu.cols = make(map[string]*columnCache, len(newAutoCols))
	for i, oldCC := range oldCols {
		newCol := oldCC.col
		newCol.ColName = newAutoCols[i].ColName
		newCol.catalogName = newAutoCols[i].catalogName
		newCol.epoch = epoch
		newAutoCols[i].epoch = epoch
		newCC := &columnCache{
			logger:        oldCC.logger,
			col:           newCol,
			epochKnown:    oldCC.epochKnown,
			cfg:           oldCC.cfg,
			ranges:        oldCC.ranges,
			allocator:     oldCC.allocator,
			overflow:      oldCC.overflow,
			terminal:      oldCC.terminal,
			terminalValue: oldCC.terminalValue,
			terminalTS:    oldCC.terminalTS,
			committed:     oldCC.committed,
			hasIssued:     oldCC.hasIssued,
			lastIssued:    oldCC.lastIssued,
		}
		if newCol.onDemand {
			newCC.demandTurn = make(chan struct{}, 1)
		}
		oldCC.ranges = &ranges{step: oldCC.col.Step}
		oldCC.terminal = false
		oldCC.terminalValue = 0
		oldCC.terminalTS = timestamp.Timestamp{}
		oldCC.retired = true
		oldCC.transferred = true
		oldCC.Unlock()
		cloned.mu.cols[newCol.ColName] = newCC
	}
	return cloned, false
}

func (c *tableCache) getLastAllocateTS(ctx context.Context, colName string) (timestamp.Timestamp, error) {
	// DML supplies the catalog name, which may differ from the durable
	// allocator key in rows created before ordinal-based renaming.
	for _, col := range c.cols {
		if sameColumnName(col.sqlName(), colName) {
			colName = col.ColName
			break
		}
	}
	cc := c.getColumnCache(colName)
	if cc == nil {
		return timestamp.Timestamp{}, moerr.NewInternalErrorf(ctx, "missing auto-increment column cache %q", colName)
	}
	cc.RLock()
	transferred := cc.transferred
	ts := cc.oldestAllocateAtLocked()
	cc.RUnlock()
	if transferred {
		return timestamp.Timestamp{}, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	// Log a warning if the allocation timestamp is empty, which may cause PrimaryKeysMayBeUpserted
	// to scan a very large time range and impact performance.
	if ts.IsEmpty() && c.logger.Enabled(zap.DebugLevel) {
		c.logger.Debug("auto-increment getLastAllocateTS: returning empty timestamp",
			zap.Uint64("table-id", c.tableID),
			zap.String("col-name", colName))
	}
	return ts, nil
}

func (c *tableCache) insertAutoValues(
	ctx context.Context,
	tableID uint64,
	vecs []*vector.Vector,
	rows int,
	estimate int64,
) (GeneratedIDs, error) {
	var generated GeneratedIDs
	txnOp := c.getTxn()
	for _, col := range c.cols {
		cc := c.getColumnCache(col.ColName)
		if cc == nil {
			panic("column cache should not be nil, " + col.ColName)
		}

		if estimate > int64(cc.cfg.CountPerAllocate) {
			cc.preAllocate(ctx, tableID, int(estimate), txnOp)
		}

		vec := vecs[col.ColIndex]
		ids, err := cc.insertAutoValues(ctx, tableID, vec, rows, txnOp)
		if err != nil {
			return GeneratedIDs{}, err
		}
		for index, ts := range ids.AllocationTimestamps {
			generated.recordAllocation(index, ts)
		}
		if generated.First == 0 && !col.isInternal {
			// Keep the generated IDs from the first visible auto-increment
			// column that generates values. isInternal comes from table
			// metadata so a visible column named __mo_fake_pk_col can still
			// publish its IDs, and allocator-owned fake keys never do (#29903).
			generated.First, generated.Last = ids.First, ids.Last
		}
	}
	return generated, nil
}

func (c *tableCache) currentValue(
	ctx context.Context,
	tableID uint64,
	targetCol string) (uint64, error) {
	for i, col := range c.cols {
		if sameColumnName(col.ColName, targetCol) {
			c.mu.RLock()
			reserved := i < c.reserved
			cc := c.mu.cols[col.ColName]
			c.mu.RUnlock()
			if !reserved {
				if col.Offset == ^uint64(0) {
					return 0, nil
				}
				return getNext(col.Offset, 1, int(col.Step)), nil
			}
			if cc == nil {
				panic("column cache should not be nil, " + col.ColName)
			}
			return cc.current(ctx)
		}
	}
	return 0, nil
}

func (c *tableCache) table() uint64 {
	return c.tableID
}

func (c *tableCache) epoch() uint32 {
	return c.epochID
}

func (c *tableCache) acquire() {
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	c.lifecycle.users++
}

func (c *tableCache) release() {
	c.lifecycle.Lock()
	c.lifecycle.users--
	closeNow := c.lifecycle.retired && c.lifecycle.users == 0 && !c.lifecycle.closed
	if closeNow {
		c.lifecycle.closed = true
	}
	c.lifecycle.Unlock()
	if closeNow {
		_ = c.close()
	}
}

func (c *tableCache) retire() {
	c.mu.RLock()
	for _, col := range c.mu.cols {
		col.retire()
	}
	c.mu.RUnlock()

	c.lifecycle.Lock()
	c.lifecycle.retired = true
	closeNow := c.lifecycle.users == 0 && !c.lifecycle.closed
	if closeNow {
		c.lifecycle.closed = true
	}
	c.lifecycle.Unlock()
	if closeNow {
		_ = c.close()
	}
}

func (c *tableCache) columns() []AutoColumn {
	return c.cols
}

func (c *tableCache) getColumnCache(col string) *columnCache {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if cc := c.mu.cols[sqlcompat.ToLower(col)]; cc != nil {
		return cc
	}
	for name, cc := range c.mu.cols {
		if sameColumnName(name, col) {
			return cc
		}
	}
	return nil
}

func (c *tableCache) close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, cc := range c.mu.cols {
		if err := cc.close(); err != nil {
			return err
		}
	}
	return nil
}

func (c *tableCache) adjust(
	ctx context.Context,
	cols []AutoColumn) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for idx := range c.cols[:c.reserved] {
		if c.cols[idx].onDemand {
			// No speculative range to carry across a reset. Preserve the durable offset.
			continue
		}
		v, err := c.mu.cols[c.cols[idx].ColName].current(ctx)
		if err != nil {
			return err
		}
		if v > 0 {
			cols[idx].Offset = v - 1
		}
	}
	return nil
}
