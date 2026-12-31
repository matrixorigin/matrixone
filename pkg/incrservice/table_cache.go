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
	"math"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"go.uber.org/zap"
)

type tableCache struct {
	sid     string
	tableID uint64
	epochID uint32
	cols    []AutoColumn

	lifecycle struct {
		sync.Mutex
		users   refs.LockedCount
		retired bool
		closed  bool
		// idleSweeps counts the sweeps since the last use.
		idleSweeps int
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
	c := &tableCache{
		sid:     sid,
		tableID: tableID,
		epochID: epoch,
		cols:    cols,
	}
	c.mu.cols = make(map[string]*columnCache, 1)
	c.mu.txnOp = txnOp
	c.mu.committed = committed
	for _, col := range cols {
		cc, err := newColumnCache(
			ctx,
			sid,
			tableID,
			col,
			cfg,
			committed,
			allocator,
			txnOp,
		)
		if err != nil {
			for _, created := range c.mu.cols {
				created.retire()
				_ = created.close()
			}
			return nil, err
		}
		c.mu.cols[col.ColName] = cc
	}
	return c, nil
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

func (c *tableCache) columnAt(colIndex int) *columnCache {
	for _, col := range c.cols {
		if col.ColIndex == colIndex {
			return c.getColumnCache(col.ColName)
		}
	}
	return nil
}

func (c *tableCache) getLastAllocateTS(ctx context.Context, colIndex int) (timestamp.Timestamp, error) {
	cc := c.columnAt(colIndex)
	if cc == nil {
		return timestamp.Timestamp{}, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	cc.RLock()
	ts := cc.oldestAllocateAtLocked()
	unknown := cc.cfg.demandOnly && ts.IsEmpty() && (!cc.ranges.empty() || cc.terminal)
	cc.RUnlock()
	if unknown {
		return timestamp.Timestamp{}, moerr.NewInternalError(ctx, "AUTO_INCREMENT range has no allocation timestamp")
	}
	// Log a warning if the allocation timestamp is empty, which may cause PrimaryKeysMayBeUpserted
	// to scan a very large time range and impact performance.
	if ts.IsEmpty() && getLogger(c.sid).Enabled(zap.DebugLevel) {
		getLogger(c.sid).Named("incrservice").Debug("auto-increment getLastAllocateTS: returning empty timestamp",
			zap.Uint64("table-id", c.tableID),
			zap.Int("col-index", colIndex))
	}
	return ts, nil
}

func (c *tableCache) insertAutoValues(
	ctx context.Context,
	tableID uint64,
	vecs []*vector.Vector,
	rows int,
	estimate int64,
) (uint64, error) {
	lastInsert := uint64(0)
	txnOp := c.getTxn()
	for _, col := range c.cols {
		cc := c.getColumnCache(col.ColName)
		if cc == nil {
			panic("column cache should not be nil, " + col.ColName)
		}

		if estimate > int64(cc.cfg.CountPerAllocate) && !cc.adaptiveVisiblePrefetch() {
			// Planner bounds are speculative and may be billions of rows.
			// Do not size reservations from the estimate. The column cache
			// applies configured policy and bounded observed demand. Default
			// visible columns defer to the vector's actual automatic demand;
			// a fixed speculative request would block its adaptive prefetch.
			cc.preAllocate(ctx, tableID, cc.cfg.CountPerAllocate, txnOp, false)
		}

		vec := vecs[col.ColIndex]
		if v, err := cc.insertAutoValues(ctx, tableID, vec, rows, txnOp); err != nil {
			return 0, err
		} else if lastInsert == 0 && !col.isInternal {
			// A statement may carry more than one auto-increment cache. Keep
			// the first generated value for the statement-level protocol result.
			//
			// Only a user-visible column's value may become LAST_INSERT_ID. The
			// allocator-owned hidden fake primary key MO appends to a table with
			// no user primary key -- the hidden fulltext/vector index tables among
			// them -- also generates here, but its value must never surface as the
			// statement result (#29903). isInternal is authoritative hidden-fake-PK
			// ownership from the table definition, not a SQL-visible column name,
			// so a user column that happens to be named __mo_fake_pk_col still
			// publishes, and a mixed table that generates only the hidden key (its
			// user auto column was given an explicit value) publishes nothing.
			lastInsert = v
		}
	}
	return lastInsert, nil
}

func (c *tableCache) currentValue(
	ctx context.Context,
	tableID uint64,
	colIndex int,
	store IncrValueStore) (uint64, error) {
	cc := c.columnAt(colIndex)
	if cc == nil {
		return 0, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	value, err := cc.current(ctx)
	if err != nil || value != 0 || !cc.cfg.demandOnly {
		return value, err
	}
	// The allocator row keeps its storage name when the SQL column is renamed.
	offset, step, err := store.GetColumnValue(ctx, tableID, cc.col.ColName, c.getTxn())
	if err != nil {
		return 0, err
	}
	if step == 0 || offset > math.MaxUint64-step {
		return 0, moerr.NewOutOfRange(ctx, "AUTO_INCREMENT", "no next value is representable")
	}
	return offset + step, nil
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
	c.lifecycle.users.Retain()
	c.lifecycle.idleSweeps = 0
}

// sweepIdle reports whether nobody has used the cache for some sweeps. The caller
// holds the lock under which users find the cache.
//
// Dropping a cache loses the values that it reserved. Only the hidden primary key
// can afford that: a small visible column would soon run out of values.
func (c *tableCache) sweepIdle() bool {
	for _, col := range c.cols {
		if !col.isInternal {
			return false
		}
	}
	// The lock is only busy while the cache is in use, maybe for long.
	if !c.mu.TryRLock() {
		return false
	}
	committed := c.mu.committed
	c.mu.RUnlock()
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	if !committed || c.lifecycle.users > 0 {
		return false
	}
	c.lifecycle.idleSweeps++
	return c.lifecycle.idleSweeps >= idleCacheSweeps
}

func (c *tableCache) release() {
	c.lifecycle.Lock()
	last := c.lifecycle.users.TryRelease()
	closeNow := last && c.lifecycle.retired && !c.lifecycle.closed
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
	return c.mu.cols[col]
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
	for idx := range c.cols {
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
