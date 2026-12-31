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
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
)

// TableSource reads the definition and the objects of tables from storage.
type TableSource interface {
	// LoadTable builds the entry of a table and does not add it to the catalog.
	// The name can be empty. A table that does not exist is ExpectedEOB.
	LoadTable(ctx context.Context, db *DBEntry, account uint32, name string, id uint64) (*TableEntry, error)
	// TableVersion returns the schema version of a table in a snapshot.
	TableVersion(ctx context.Context, db *DBEntry, account uint32, name string, id uint64, snapshot types.TS) (uint32, error)
	// TableID returns the ID of the table with the name, or ExpectedEOB.
	TableID(ctx context.Context, db *DBEntry, account uint32, name string) (uint64, error)
	// TableIDs returns the IDs of all tables.
	TableIDs(ctx context.Context) (*roaring64.Bitmap, error)
	// LoadDatabase builds the entry of a database and does not add it to the
	// catalog. A database that does not exist is ExpectedEOB.
	LoadDatabase(ctx context.Context, id uint64) (*DBEntry, error)
	// DatabaseID returns the ID of the database with the name, or ExpectedEOB.
	DatabaseID(ctx context.Context, account uint32, name string) (uint64, error)
	// Databases returns the IDs of all databases with their accounts.
	Databases(ctx context.Context) (map[uint64]uint32, error)
}

type tableOpener struct {
	source TableSource
	loads  singleflight.Group

	// unloading is held to unload tables, and shared by KeepTables.
	unloading sync.RWMutex
	unloaded  atomic.Bool

	// dmlPrepares has the latestKnownDMLPrepare of unloaded tables, the only
	// value of an entry that is not in a checkpoint. Tables share the slots, so
	// it can be too late. Then a reset of AUTO_INCREMENT retries once more.
	dmlPrepares struct {
		sync.Mutex
		slots [4096]types.TS
	}

	// A load serves all callers that wait for it, so no caller owns it. It
	// belongs to the catalog, and ends when it is done or in StopLoading.
	ctx     context.Context
	stop    context.CancelCauseFunc
	mu      sync.Mutex // orders running.Add before running.Wait
	running sync.WaitGroup
}

func (o *tableOpener) rememberDML(table *TableEntry) {
	ts := table.GetLatestKnownDMLPrepare()
	o.dmlPrepares.Lock()
	defer o.dmlPrepares.Unlock()
	if slot := &o.dmlPrepares.slots[table.ID%uint64(len(o.dmlPrepares.slots))]; slot.LT(&ts) {
		*slot = ts
	}
}

func (o *tableOpener) recallDML(table *TableEntry) {
	o.dmlPrepares.Lock()
	ts := o.dmlPrepares.slots[table.ID%uint64(len(o.dmlPrepares.slots))]
	o.dmlPrepares.Unlock()
	if !ts.IsEmpty() {
		table.RecordKnownDMLPrepare(ts)
	}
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

// loadOnce runs f as work of the catalog, once for all callers that use the same
// key at the same time. It returns the cause of ctx if ctx ends first.
func (o *tableOpener) loadOnce(ctx context.Context, key string, f func(ctx context.Context) error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	load := o.loads.DoChan(key, func() (any, error) { return nil, o.load(f) })
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case result := <-load:
		return result.Err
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
// in the catalog. The caller must have a pin of the database. The name only makes the load faster and can be empty.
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
		if err = catalog.opener.loadOnce(ctx, strconv.FormatUint(id, 10), func(ctx context.Context) error {
			if _, err := db.GetTableEntryByID(id); err == nil {
				return nil
			}
			// The load can go on after its callers have released their pins.
			if !db.tryPin() {
				return moerr.NewInternalErrorf(ctx, "database %d was unloaded", db.ID)
			}
			defer db.Unpin()
			table, err := catalog.opener.source.LoadTable(ctx, db, account, name, id)
			if err != nil {
				return err
			}
			// The entry is there already if a try to unload it was given up.
			if err = db.publishLoadedTable(table); moerr.IsMoErrCode(err, moerr.OkExpectedDup) {
				return nil
			}
			return err
		}); err != nil {
			return nil, err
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
	e.catalog.opener.recallDML(table)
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

// HasUnloadedTables tells if tables or databases were unloaded since the start.
// Then a visit of the catalog does not see all tables.
func (catalog *Catalog) HasUnloadedTables() bool {
	return catalog.opener.unloaded.Load()
}

// TableLookup tells which tables and databases exist, open or not. It is for work
// on many of them: it reads the IDs of all once, when the first one is not open.
// It must be used only for those that were created before it.
type TableLookup struct {
	catalog   *Catalog
	ids       *roaring64.Bitmap
	databases map[uint64]uint32
}

func (catalog *Catalog) NewTableLookup() *TableLookup {
	return &TableLookup{catalog: catalog}
}

// Get returns the entry of the table if it is open. An open table may be dropped.
// If it is not open, exists tells if there is such a table.
func (l *TableLookup) Get(ctx context.Context, dbID, id uint64) (table *TableEntry, exists bool, err error) {
	if _, exists, err = l.Account(ctx, dbID); err != nil || !exists {
		return nil, false, err
	}
	if db, err := l.catalog.GetDatabaseByID(dbID); err == nil {
		if table, err = db.GetTableEntryByID(id); err == nil {
			return table, true, nil
		}
		if !moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			return nil, false, err
		}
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

// Account returns the account of a database. An open database may be dropped.
func (l *TableLookup) Account(ctx context.Context, dbID uint64) (account uint32, exists bool, err error) {
	if db, err := l.catalog.GetDatabaseByID(dbID); err == nil {
		return db.GetTenantID(), true, nil
	}
	if !l.catalog.HasUnloadedTables() {
		return 0, false, nil
	}
	if l.databases == nil {
		if l.databases, err = l.catalog.opener.source.Databases(ctx); err != nil {
			return 0, false, err
		}
	}
	account, exists = l.databases[dbID]
	return account, exists, nil
}

// IsTableOpen tells if the catalog has the entry of the table. It does not load it.
func (catalog *Catalog) IsTableOpen(databaseID, id uint64) bool {
	db, err := catalog.GetDatabaseByID(databaseID)
	if err != nil {
		return false
	}
	_, err = db.GetTableEntryByID(id)
	return err == nil
}

// OpenTableByName is OpenTable for a table that is known by its name.
func (catalog *Catalog) OpenTableByName(
	ctx context.Context, db *DBEntry, account uint32, name string, snapshot types.TS,
) (*TableEntry, error) {
	if catalog.opener.source == nil {
		return nil, moerr.GetOkExpectedEOB()
	}
	id, err := catalog.opener.source.TableID(ctx, db, account, name)
	if err != nil {
		return nil, err
	}
	return catalog.OpenTable(ctx, db, account, name, id, snapshot)
}

// CanUnload is false for tables that are pinned or always open, and for tables
// with changes that are not in mo_tables.
func (entry *TableEntry) CanUnload() bool {
	if entry.db.isSys && entry.ID <= pkgcatalog.MO_RESERVED_MAX || entry.pins.Load() != 0 {
		return false
	}
	entry.RLock()
	defer entry.RUnlock()
	return entry.GetLatestNodeLocked().IsCommitted() && !entry.HasDropCommittedLocked()
}

// MergeIdle tells if the merge scheduler checked the table after its last change.
func (entry *TableEntry) MergeIdle() bool { return entry.mergeIdle.Load() }

// UnloadStats is the result of UnloadTables.
type UnloadStats struct {
	Unloaded, Freed int
	Changed         int // not unloaded: changes that are not in a checkpoint
	Unchecked       int // not unloaded: the merge scheduler must check them first
}

// UnloadTables removes entries of the candidates from the catalog, but not the
// tables, until their estimated memory is at least size. Not all candidates can be
// unloaded. The caller must have cleared the used mark of the candidates before
// this call.
//
// changed is called once and returns all tables with a change that is not in a
// finished checkpoint, or nil if that is not known. A transaction has a pin until
// its change is in the logtail. So a change that this tree misses belongs to a
// transaction that still has its pin, or that has set the used mark since.
func (catalog *Catalog) UnloadTables(candidates []*TableEntry, size int, changed func() *model.Tree) (stats UnloadStats) {
	opener, notifier := &catalog.opener, catalog.getMergeNotifier()
	if !opener.unloading.TryLock() {
		return
	}
	defer opener.unloading.Unlock()
	tree := changed()
	if tree == nil {
		return
	}
	for _, table := range candidates {
		if stats.Freed >= size {
			break
		}
		if tree.HasTable(table.ID) || !table.CanUnload() || table.hasUnresolvedDML() {
			stats.Changed++
			continue
		}
		if notifier != nil && !table.mergeIdle.Load() {
			// It has changes that were not checked for merges.
			notifier.OnTableNeedsCheck(ToMergeTable(table))
			stats.Unchecked++
			continue
		}
		tableSize := table.MemorySize()
		if table.db.unloadTable(table, func() bool {
			return !table.used.Load() && (notifier == nil || table.mergeIdle.Load())
		}) {
			stats.Unloaded++
			stats.Freed += tableSize
		}
	}
	return
}

// UnloadTable removes the entry of a table from the catalog, but not the table.
// It returns false if the table is pinned or always open. The caller must know
// that everything in the entry is also in finished checkpoints.
func (e *DBEntry) UnloadTable(table *TableEntry) bool {
	e.catalog.opener.unloading.Lock()
	defer e.catalog.opener.unloading.Unlock()
	return e.unloadTable(table, func() bool { return true })
}

// unloadTable asks ok when no one can take a pin any more.
func (e *DBEntry) unloadTable(table *TableEntry, ok func() bool) bool {
	if e.isSys && table.ID <= pkgcatalog.MO_RESERVED_MAX {
		return false
	}
	removed := func() bool {
		e.Lock()
		defer e.Unlock()
		node := e.entries[table.ID]
		if node == nil || node.GetPayload() != table || !ok() || !table.pins.CompareAndSwap(0, unloadedEntry) {
			return false
		}
		if !ok() {
			table.pins.Store(0)
			return false
		}
		e.catalog.opener.rememberDML(table)
		// Set this first: who does not find the entry must know that it may exist.
		e.catalog.opener.unloaded.Store(true)
		e.removeEntryLocked(table, node)
		return true
	}()
	if notifier := e.catalog.getMergeNotifier(); removed && notifier != nil {
		notifier.OnUnloadTable(ToMergeTable(table))
	}
	return removed
}
