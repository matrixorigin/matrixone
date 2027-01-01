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
	"sync/atomic"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
)

// pinCount keeps an entry in the catalog while someone uses it.
type pinCount struct {
	pins atomic.Int64
	// used is set when a pin is released, and cleared to find entries that are
	// not used. See Catalog.UnloadTables.
	used atomic.Bool
}

// unloadedEntry is the number of pins of an entry that is not in the catalog
// any more. Such an entry cannot be pinned again.
const unloadedEntry = -1

// tryPin keeps the entry in the catalog until Unpin. It returns false if the
// entry was unloaded.
func (p *pinCount) tryPin() bool {
	for {
		pins := p.pins.Load()
		if pins == unloadedEntry {
			return false
		}
		if p.pins.CompareAndSwap(pins, pins+1) {
			return true
		}
	}
}

// Unpin releases one pin.
func (p *pinCount) Unpin() {
	// Set it first: who sees no pin must see that the entry was used.
	if !p.used.Load() {
		p.used.Store(true)
	}
	p.unpinUnused()
}

// unpinUnused is Unpin after a use that did not change the entry, and that does
// not count for cache replacement.
func (p *pinCount) unpinUnused() {
	if p.pins.Add(-1) < 0 {
		panic("a catalog entry is unpinned more often than pinned")
	}
}

// ClearUsed tells if the entry was used since the last call.
func (p *pinCount) ClearUsed() bool {
	return p.used.Load() && p.used.Swap(false)
}

// OpenDatabase returns the entry of a database with a pin, and loads it if it is
// not in the catalog. A database that does not exist is ExpectedEOB.
//
// A database with an open table stays in the catalog, so a pin of the table is
// enough after the table was opened. OpenDatabase can read from storage, so it
// must not be called in the ordered part of a commit for a database without pin.
func (catalog *Catalog) OpenDatabase(ctx context.Context, id uint64) (*DBEntry, error) {
	for {
		db, err := catalog.GetDatabaseByID(id)
		if err == nil && db.tryPin() {
			return db, nil
		}
		// Without unloading, all databases are in the catalog. If it is there but has
		// no pin, it is being unloaded.
		if catalog.opener.source == nil || err != nil && !catalog.HasUnloadedTables() {
			return nil, moerr.GetOkExpectedEOB()
		}
		if err = catalog.opener.loadOnce(ctx, "database "+strconv.FormatUint(id, 10), func(ctx context.Context) error {
			if _, err := catalog.GetDatabaseByID(id); err == nil {
				return nil
			}
			db, err := catalog.opener.source.LoadDatabase(ctx, id)
			if err != nil {
				return err
			}
			catalog.Lock()
			defer catalog.Unlock()
			return catalog.AddEntryLocked(db, nil, true)
		}); err != nil {
			return nil, err
		}
	}
}

// OpenDatabaseByName is OpenDatabase for a database that is known by its name.
func (catalog *Catalog) OpenDatabaseByName(ctx context.Context, account uint32, name string) (*DBEntry, error) {
	if catalog.opener.source == nil || !catalog.HasUnloadedTables() {
		return nil, moerr.GetOkExpectedEOB()
	}
	id, err := catalog.opener.source.DatabaseID(ctx, account, name)
	if err != nil {
		return nil, err
	}
	return catalog.OpenDatabase(ctx, id)
}

// MemorySize estimates the memory of the entry without its tables.
func (e *DBEntry) MemorySize() int {
	e.RLock()
	defer e.RUnlock()
	return 1<<10 + len(e.createSql) + 72*e.mapSize
}

// UnloadDatabases removes entries of the candidates from the catalog, but not the
// databases, until their estimated memory is at least size. It skips databases that
// have open tables. The caller must have cleared the used mark of the candidates.
//
// Everything in an entry is in the row in mo_database, which every reader sees as
// soon as the transaction that created it has released its pin.
func (catalog *Catalog) UnloadDatabases(candidates []*DBEntry, size int) (unloaded int) {
	for _, db := range candidates {
		if size <= 0 {
			break
		}
		if catalog.unloadDatabase(db) {
			unloaded++
			size -= db.MemorySize()
		}
	}
	return unloaded
}

func (catalog *Catalog) unloadDatabase(db *DBEntry) bool {
	if db.isSys || db.pins.Load() != 0 || db.used.Load() {
		return false
	}
	catalog.Lock()
	defer catalog.Unlock()
	if node := catalog.entries[db.ID]; node == nil || node.GetPayload() != db || !db.pins.CompareAndSwap(0, unloadedEntry) {
		return false
	}
	// No one can add a table any more, because that needs a pin.
	db.RLock()
	idle := len(db.entries) == 0 && !db.used.Load() &&
		db.GetLatestNodeLocked().IsCommitted() && !db.HasDropCommittedLocked()
	db.RUnlock()
	if !idle {
		db.pins.Store(0)
		return false
	}
	// Set this first: who does not find the entry must know that it may exist.
	catalog.opener.unloaded.Store(true)
	catalog.removeEntryLocked(db)
	return true
}

// Database returns the entry of a database in the snapshot of txn, or ExpectedEOB.
// The entry is not added to the catalog.
func (l *TableLoader) Database(ctx context.Context, txn txnif.AsyncTxn, c *Catalog, id uint64) (db *DBEntry, err error) {
	err = l.findDatabase(ctx, txn, c, pkgcatalog.SystemDBAttr_ID, types.EncodeUint64(&id), func(found *DBEntry) { db = found })
	if err == nil && db == nil {
		err = moerr.GetOkExpectedEOB()
	}
	return db, err
}

// DatabaseID returns the ID of the database with the name in the snapshot of txn,
// or ExpectedEOB.
func (l *TableLoader) DatabaseID(ctx context.Context, txn txnif.AsyncTxn, c *Catalog, account uint32, name string) (id uint64, err error) {
	err = l.findDatabase(ctx, txn, c, pkgcatalog.SystemDBAttr_CPKey, tableKeyPrefix(account, name), func(found *DBEntry) { id = found.ID })
	if err == nil && id == 0 {
		err = moerr.GetOkExpectedEOB()
	}
	return id, err
}

// Databases returns the IDs of all databases in the snapshot of txn, with their accounts.
func (l *TableLoader) Databases(ctx context.Context, txn txnif.AsyncTxn, c *Catalog) (map[uint64]uint32, error) {
	accounts := make(map[uint64]uint32)
	err := l.findDatabase(ctx, txn, c, "", nil, func(found *DBEntry) { accounts[found.ID] = found.GetTenantID() })
	return accounts, err
}

// findDatabase visits the databases with a key in a column, or all without a column.
func (l *TableLoader) findDatabase(
	ctx context.Context, txn txnif.AsyncTxn, c *Catalog, column string, key []byte, visit func(*DBEntry),
) error {
	databases, err := l.systemTable(c, pkgcatalog.MO_DATABASE_ID)
	if err != nil {
		return err
	}
	txnNode := &txnbase.TxnMVCCNode{Start: checkpointCatalogTS, Prepare: checkpointCatalogTS, End: checkpointCatalogTS}
	return l.Scan(ctx, databases, txn, nil, column, key, func(rows *batch.BatchWithDeletes, row int) error {
		db, err := c.newCheckpointDatabase(replayBatch{rows, databases.GetLastestSchema(false)}, row, txnNode)
		if err == nil {
			visit(db)
		}
		return err
	})
}
