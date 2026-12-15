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
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

// A build publishes one outcome to all callers waiting for the same
// reservation. Its owner writes the result before closing ready.
type tableCacheBuild struct {
	ready chan struct{}
	cache incrTableCache
	err   error
}

func (b *tableCacheBuild) wait(ctx context.Context) error {
	select {
	case <-b.ready:
		if err := ctx.Err(); err != nil {
			return err
		}
		return b.err
	case <-ctx.Done():
		return ctx.Err()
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
	logger  *log.MOLogger
	tableID uint64
	epochID uint32
	cols    []AutoColumn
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
	c := &tableCache{
		logger:  getLogger(sid).Named("incrservice"),
		tableID: tableID,
		epochID: epoch,
		cols:    cols,
	}
	c.mu.cols = make(map[string]*columnCache, len(cols))
	c.mu.txnOp = txnOp
	c.mu.committed = committed
	for _, col := range cols {
		col.epoch = epoch
		c.mu.cols[col.ColName] = newColumnCache(sid, col, cfg, committed, allocator)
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

func (c *tableCache) getLastAllocateTS(_ context.Context, colName string) (timestamp.Timestamp, error) {
	cc := c.getColumnCache(colName)
	if cc == nil {
		panic("column cache should not be nil, " + colName)
	}
	cc.RLock()
	ts := cc.oldestAllocateAtLocked()
	cc.RUnlock()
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
) (uint64, error) {
	lastInsert := uint64(0)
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
	targetCol string) (uint64, error) {
	for i, col := range c.cols {
		if col.ColName == targetCol {
			c.mu.RLock()
			reserved := i < c.reserved
			cc := c.mu.cols[col.ColName]
			c.mu.RUnlock()
			if !reserved {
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
	for idx := range c.cols[:c.reserved] {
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
