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

package catalog

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"golang.org/x/sync/singleflight"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// TableSource reads the definition and the objects of tables from storage.
type TableSource interface {
	// LoadTable builds the entry of a table and does not add it to the catalog.
	// The name can be empty. A table that does not exist is ExpectedEOB.
	LoadTable(ctx context.Context, db *DBEntry, account uint32, name string, id uint64) (*TableEntry, error)
	// TableVersion returns the schema version of a table in a snapshot.
	TableVersion(ctx context.Context, db *DBEntry, account uint32, name string, id uint64, snapshot types.TS) (uint32, error)
	// TableIDs returns the IDs of all tables.
	TableIDs(ctx context.Context) (*roaring64.Bitmap, error)
}

type tableOpener struct {
	source TableSource
	loads  singleflight.Group

	// unloading is held to unload tables, and shared by KeepTables.
	unloading sync.RWMutex
	unloaded  atomic.Bool

	// A load serves all callers that wait for it, so no caller owns it. It
	// belongs to the catalog, and ends when it is done or in StopLoading.
	ctx     context.Context
	stop    context.CancelCauseFunc
	mu      sync.Mutex // orders running.Add before running.Wait
	running sync.WaitGroup
}

// ErrCatalogClosed is returned for tables that are not open after StopLoading.
var ErrCatalogClosed = moerr.NewInternalErrorNoCtx("the catalog is closed")

// SetTableSource is called once, before the catalog is used. After it,
// StopLoading must be called before the source is closed.
func (catalog *Catalog) SetTableSource(source TableSource) {
	catalog.opener.source = source
	catalog.opener.ctx, catalog.opener.stop = context.WithCancelCause(context.Background())
}

// StopLoading cancels all loads of tables, waits until they returned, and lets
// no other one start. Tables that are open can still be used.
func (catalog *Catalog) StopLoading() {
	opener := &catalog.opener
	if opener.source == nil {
		return
	}
	opener.mu.Lock()
	opener.stop(ErrCatalogClosed)
	opener.mu.Unlock()
	opener.running.Wait()
}

// load runs f as work of the catalog.
func (o *tableOpener) load(f func(ctx context.Context) error) error {
	o.mu.Lock()
	if o.ctx.Err() != nil {
		o.mu.Unlock()
		return context.Cause(o.ctx)
	}
	o.running.Add(1)
	o.mu.Unlock()
	defer o.running.Done()
	err := f(o.ctx)
	if err != nil && o.ctx.Err() != nil {
		return context.Cause(o.ctx)
	}
	return err
}

// unloadedTable is the number of pins of an entry that is not in the catalog
// any more. Such an entry cannot be pinned again.
const unloadedTable = -1

// tryPin keeps the entry in the catalog until Unpin. It returns false if the
// entry was unloaded.
func (entry *TableEntry) tryPin() bool {
	for {
		pins := entry.pins.Load()
		if pins == unloadedTable {
			return false
		}
		if entry.pins.CompareAndSwap(pins, pins+1) {
			return true
		}
	}
}

// Unpin releases one pin.
func (entry *TableEntry) Unpin() {
	if entry.pins.Add(-1) < 0 {
		panic("table " + strconv.FormatUint(entry.ID, 10) + " is unpinned more often than pinned")
	}
}

// PinTable returns the entry of an open table with a pin, or ExpectedEOB. It
// does no I/O.
func (e *DBEntry) PinTable(id uint64) (*TableEntry, error) {
	table, err := e.GetTableEntryByID(id)
	if err != nil {
		return nil, err
	}
	if !table.tryPin() {
		return nil, moerr.GetOkExpectedEOB()
	}
	return table, nil
}

// OpenTable returns the entry of a table with a pin, and loads it if it is not
// in the catalog. The name only makes the load faster and can be empty.
//
// A loaded entry has only the newest schema. If the snapshot is older than the
// load, OpenTable checks that the schema is the same in that snapshot, and
// returns a retryable error otherwise. An empty snapshot needs no check.
//
// If ctx ends first, OpenTable returns its cause. A load that is running goes on
// for the other callers.
//
// OpenTable can read from storage, so it must not be called in the ordered part
// of a commit.
func (catalog *Catalog) OpenTable(
	ctx context.Context, db *DBEntry, account uint32, name string, id uint64, snapshot types.TS,
) (*TableEntry, error) {
	for {
		table, err := db.PinTable(id)
		if err == nil {
			if err = catalog.checkSnapshot(ctx, table, snapshot); err != nil {
				table.Unpin()
				return nil, err
			}
			return table, nil
		}
		if !moerr.IsMoErrCode(err, moerr.OkExpectedEOB) || catalog.opener.source == nil {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		load := catalog.opener.loads.DoChan(strconv.FormatUint(id, 10), func() (any, error) {
			if table, err := db.PinTable(id); err == nil {
				table.Unpin()
				return nil, nil
			}
			return nil, catalog.opener.load(func(ctx context.Context) error {
				table, err := catalog.opener.source.LoadTable(ctx, db, account, name, id)
				if err != nil {
					return err
				}
				return db.publishLoadedTable(table)
			})
		})
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case result := <-load:
			if result.Err != nil {
				return nil, result.Err
			}
		}
	}
}

func (catalog *Catalog) checkSnapshot(ctx context.Context, table *TableEntry, snapshot types.TS) error {
	floor := table.floor.Load()
	if floor == nil || snapshot.IsEmpty() || snapshot.GE(floor) {
		return nil
	}
	// The version at the floor is the oldest one in the chain.
	oldest := table.oldestSchema()
	version, err := catalog.opener.source.TableVersion(ctx, table.db, oldest.AcInfo.TenantID, oldest.Name, table.ID, snapshot)
	if err != nil {
		return err
	}
	if version != oldest.Version {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	// Every change of the schema increments the version, so there was none
	// after the snapshot. Remember this for other old snapshots.
	for floor != nil && snapshot.LT(floor) && !table.floor.CompareAndSwap(floor, &snapshot) {
		floor = table.floor.Load()
	}
	return nil
}

func (entry *TableEntry) oldestSchema() (schema *Schema) {
	entry.RLock()
	defer entry.RUnlock()
	entry.LoopChainLocked(func(node *MVCCNode[*TableMVCCNode]) bool {
		schema = node.BaseNode.Schema
		return true
	})
	return schema
}

func (e *DBEntry) publishLoadedTable(table *TableEntry) error {
	e.Lock()
	err := e.AddEntryLocked(table, nil, true)
	e.Unlock()
	if err != nil {
		return err
	}
	if notifier := e.catalog.getMergeNotifier(); notifier != nil {
		notifier.OnCreateTableCommit(ToMergeTable(table))
	}
	return nil
}

// KeepTables stops the unloading of tables until release is called. It is for
// code that visits all open tables with changes since some checkpoint.
func (catalog *Catalog) KeepTables() (release func()) {
	catalog.opener.unloading.RLock()
	return catalog.opener.unloading.RUnlock
}

// HasUnloadedTables tells if tables were unloaded since the start. Then a visit
// of the catalog does not see all tables.
func (catalog *Catalog) HasUnloadedTables() bool {
	return catalog.opener.unloaded.Load()
}

// TableLookup tells which tables exist, open or not. It is for work on many
// tables: it reads the IDs of all tables once, when the first one is not open.
// It must be used only for tables that were created before it.
type TableLookup struct {
	catalog *Catalog
	ids     *roaring64.Bitmap
}

func (catalog *Catalog) NewTableLookup() *TableLookup {
	return &TableLookup{catalog: catalog}
}

// Get returns the entry of the table if it is open. An open table may be dropped.
// If it is not open, exists tells if there is such a table.
func (l *TableLookup) Get(ctx context.Context, db *DBEntry, id uint64) (table *TableEntry, exists bool, err error) {
	if table, err = db.GetTableEntryByID(id); err == nil {
		return table, true, nil
	}
	if !moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		return nil, false, err
	}
	// Without unloading, all tables are open.
	if !l.catalog.HasUnloadedTables() {
		return nil, false, nil
	}
	if l.ids == nil {
		if l.ids, err = l.catalog.opener.source.TableIDs(ctx); err != nil {
			return nil, false, err
		}
	}
	return nil, l.ids.Contains(id), nil
}

// UnloadTable removes the entry of a table from the catalog, but not the table.
// It returns false if the table is pinned or always open. The caller must know
// that everything in the entry is also in finished checkpoints.
func (e *DBEntry) UnloadTable(table *TableEntry) bool {
	if e.isSys && table.ID <= pkgcatalog.MO_RESERVED_MAX {
		return false
	}
	e.catalog.opener.unloading.Lock()
	defer e.catalog.opener.unloading.Unlock()
	e.Lock()
	defer e.Unlock()
	node := e.entries[table.ID]
	if node == nil || node.GetPayload() != table || !table.pins.CompareAndSwap(0, unloadedTable) {
		return false
	}
	// Set this first: who does not find the entry must know that it may exist.
	e.catalog.opener.unloaded.Store(true)
	e.removeEntryLocked(table, node)
	return true
}
