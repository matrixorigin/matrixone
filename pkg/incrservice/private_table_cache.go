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

package incrservice

import (
	"context"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

// lazyPrivateTableCache keeps an ALTER reset transaction-private without
// reserving an allocation range until that same transaction actually needs an
// auto value. This preserves ALTER-only next-value semantics while still
// making ALTER followed by INSERT in one transaction observe the reset.
type lazyPrivateTableCache struct {
	tableID  uint64
	build    func(context.Context, []AutoColumn) (incrTableCache, error)
	publish  func(*lazyPrivateTableCache)
	readback func(context.Context) ([]AutoColumn, error)
	shutdown <-chan struct{}

	lifecycle struct {
		sync.Mutex
		users   int
		retired bool
		closed  bool
	}
	mu struct {
		sync.Mutex
		cols      []AutoColumn
		renameOps []renameColumnOp
		cache     incrTableCache
		build     *tableCacheBuild
		refresh   bool
	}
}

func newLazyPrivateTableCache(
	tableID uint64,
	cols []AutoColumn,
	build func(context.Context, []AutoColumn) (incrTableCache, error),
) incrTableCache {
	cloned := append([]AutoColumn(nil), cols...)
	for i := range cloned {
		cloned[i].ColName = sqlcompat.ToLower(cloned[i].ColName)
		cloned[i].catalogName = sqlcompat.ToLower(cloned[i].catalogName)
	}
	c := &lazyPrivateTableCache{
		tableID: tableID,
		build:   build,
	}
	c.mu.cols = cloned
	return c
}

func (c *lazyPrivateTableCache) load(ctx context.Context) (incrTableCache, error) {
	c.mu.Lock()
	c.lifecycle.Lock()
	retired := c.lifecycle.retired
	c.lifecycle.Unlock()
	if retired {
		c.mu.Unlock()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if c.mu.cache != nil {
		cache := c.mu.cache
		cache.acquire()
		c.mu.Unlock()
		return cache, nil
	}
	if c.mu.build != nil {
		build := c.mu.build
		c.mu.Unlock()
		if err := build.wait(ctx, c.shutdown); err != nil {
			return nil, err
		}
		// A reset can retire this cache after ready closes.
		c.mu.Lock()
		defer c.mu.Unlock()
		return build.acquireLocked(ctx, c.mu.cache)
	}
	build := &tableCacheBuild{ready: make(chan struct{})}
	c.mu.build = build
	buildCols := append([]AutoColumn(nil), c.mu.cols...)
	renameStart := len(c.mu.renameOps)
	refresh := c.mu.refresh
	c.mu.Unlock()

	var cache incrTableCache
	var err error
	if refresh {
		err = c.refreshOffsets(ctx, buildCols)
	}
	if err == nil {
		cache, err = c.build(ctx, buildCols)
	}

	var obsolete incrTableCache
	c.mu.Lock()
	c.lifecycle.Lock()
	retired = c.lifecycle.retired
	c.lifecycle.Unlock()
	if err == nil && !retired && len(c.mu.renameOps) > renameStart {
		if tc, ok := cache.(*tableCache); ok {
			cloned, keep := tc.cloneWithRenames(c.mu.renameOps[renameStart:])
			if !keep {
				obsolete = cache
				if cloned != nil {
					cache = cloned
				} else {
					cache = nil
					c.mu.refresh = true
					err = moerr.NewTxnNeedRetryWithDefChanged(ctx)
				}
			}
		}
	}
	if err == nil && !retired {
		c.mu.cache = cache
		c.mu.refresh = false
		build.cache = cache
		cache.acquire()
	} else if err != nil {
		build.err = err
	} else {
		build.err = moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	c.mu.build = nil
	close(build.ready)
	c.mu.Unlock()
	if obsolete != nil {
		obsolete.retire()
	}
	if err != nil {
		return nil, err
	}
	if retired {
		cache.retire()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if c.publish != nil {
		c.publish(c)
	}
	return cache, nil
}

func (c *lazyPrivateTableCache) table() uint64 { return c.tableID }
func (c *lazyPrivateTableCache) epoch() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.mu.cols) != 0 {
		return c.mu.cols[0].epoch
	}
	return 0
}
func (c *lazyPrivateTableCache) columns() []AutoColumn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]AutoColumn(nil), c.mu.cols...)
}

// A failed range transfer abandons the cached suffix. Refresh its offset
// from the private transaction before metadata reads or the replacement build.
func (c *lazyPrivateTableCache) refreshOffsets(ctx context.Context, cols []AutoColumn) error {
	if c.readback == nil {
		return nil
	}
	durable, err := c.readback(ctx)
	if err != nil {
		return err
	}
	for i := range cols {
		found := false
		for _, col := range durable {
			if col.ColIndex == cols[i].ColIndex {
				cols[i].Offset = col.Offset
				found = true
				break
			}
		}
		if !found {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
	}
	return nil
}

func (c *lazyPrivateTableCache) metadataColumns(ctx context.Context) ([]AutoColumn, error) {
	c.mu.Lock()
	cols := append([]AutoColumn(nil), c.mu.cols...)
	refresh := c.mu.refresh
	c.mu.Unlock()
	if refresh {
		if err := c.refreshOffsets(ctx, cols); err != nil {
			return nil, err
		}
	}
	return cols, nil
}

func (c *lazyPrivateTableCache) renameColumn(op renameColumnOp) (incrTableCache, bool) {
	op.oldName = sqlcompat.ToLower(op.oldName)
	op.newName = sqlcompat.ToLower(op.newName)
	c.mu.Lock()
	defer c.mu.Unlock()
	updated := append([]AutoColumn(nil), c.mu.cols...)
	// The durable rename already succeeded for this transaction's slot.
	// Use the slot even if a previous failed transfer left stale names.
	if !op.resolveKeys(updated, false) {
		c.mu.refresh = true
	}
	for i := range updated {
		if op.epoch != nil {
			updated[i].epoch = *op.epoch
		}
	}
	c.mu.cols = updated
	c.mu.renameOps = append(c.mu.renameOps, op)
	if c.mu.cache == nil {
		return nil, false
	}
	old := c.mu.cache
	if tc, ok := old.(*tableCache); ok {
		cloned, keep := tc.cloneWithRenames([]renameColumnOp{op})
		if keep {
			return nil, false
		}
		c.mu.cache = nil
		c.mu.refresh = cloned == nil
		if cloned != nil {
			c.mu.cache = cloned
		}
		return old, true
	}
	c.mu.cache = nil
	c.mu.refresh = true
	return old, true
}
func (c *lazyPrivateTableCache) acquire() {
	c.lifecycle.Lock()
	c.lifecycle.users++
	c.lifecycle.Unlock()
}
func (c *lazyPrivateTableCache) release() {
	c.lifecycle.Lock()
	c.lifecycle.users--
	c.lifecycle.Unlock()
}

// detach seals the lazy wrapper and transfers ownership of the built
// cache to the caller. It never starts a build or waits for one to finish.
func (c *lazyPrivateTableCache) detach() incrTableCache {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lifecycle.Lock()
	c.lifecycle.retired = true
	c.lifecycle.closed = true
	c.lifecycle.Unlock()
	cache := c.mu.cache
	c.mu.cache = nil
	return cache
}

func (c *lazyPrivateTableCache) retire() {
	if cache := c.detach(); cache != nil {
		cache.retire()
	}
}
func (c *lazyPrivateTableCache) commit() { panic("private reset cache cannot be committed") }
func (c *lazyPrivateTableCache) insertAutoValues(ctx context.Context, tableID uint64, vecs []*vector.Vector, rows int, estimate int64) (GeneratedIDs, error) {
	cache, err := c.load(ctx)
	if err != nil {
		return GeneratedIDs{}, err
	}
	defer cache.release()
	return cache.insertAutoValues(ctx, tableID, vecs, rows, estimate)
}
func (c *lazyPrivateTableCache) acquireBuiltCache() incrTableCache {
	c.mu.Lock()
	cache := c.mu.cache
	if cache != nil {
		cache.acquire()
	}
	c.mu.Unlock()
	return cache
}

// acquireBuiltForReclaim joins only an already-built, live cache from the
// requested epoch. It never starts or waits for a build; the caller still
// checks every target column for active or pending allocations.
func (c *lazyPrivateTableCache) acquireBuiltForReclaim(epoch uint32) *tableCache {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	if c.lifecycle.retired || c.lifecycle.closed || c.mu.build != nil || c.mu.refresh ||
		len(c.mu.cols) == 0 || c.mu.cols[0].epoch != epoch {
		return nil
	}
	cache, ok := c.mu.cache.(*tableCache)
	if !ok || cache.epoch() != epoch {
		return nil
	}
	cache.acquire()
	return cache
}
func (c *lazyPrivateTableCache) currentValue(ctx context.Context, tableID uint64, col string) (uint64, error) {
	c.mu.Lock()
	cache := c.mu.cache
	if cache == nil {
		c.mu.Unlock()
		cols, err := c.metadataColumns(ctx)
		if err != nil {
			return 0, err
		}
		return nextColumnValue(cols, col), nil
	}
	cache.acquire()
	c.mu.Unlock()
	defer cache.release()
	return cache.currentValue(ctx, tableID, col)
}
func (c *lazyPrivateTableCache) getLastAllocateTS(ctx context.Context, colName string) (timestamp.Timestamp, error) {
	cache, err := c.load(ctx)
	if err != nil {
		return timestamp.Timestamp{}, err
	}
	defer cache.release()
	return cache.getLastAllocateTS(ctx, colName)
}
func (c *lazyPrivateTableCache) adjust(ctx context.Context, cols []AutoColumn) error {
	cache := c.acquireBuiltCache()
	if cache == nil {
		// GetColumns already read the reset offset in this transaction.
		// Building the old table's cache would reserve an unused block.
		return nil
	}
	defer cache.release()
	return cache.adjust(ctx, cols)
}
func (c *lazyPrivateTableCache) close() error {
	c.retire()
	return nil
}
