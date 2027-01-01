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
	"cmp"
	"context"
	"slices"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
)

// ReplayTableLoader builds the entry of a table as of the last checkpoint, and
// does not add it to the catalog. A table that did not exist is ExpectedEOB.
type ReplayTableLoader func(ctx context.Context, db *DBEntry, name string, id uint64) (*TableEntry, error)

// replayTables loads the tables that the log mentions. Only the goroutine that
// applies the log adds them to the catalog, so the order is that of the log.
type replayTables struct {
	ctx     context.Context
	load    ReplayTableLoader
	mu      sync.Mutex
	tables  map[uint64]*replayedTable // also those that did not exist
	pending []*replayedTable          // not in ranges yet
	ranges  [][]*replayedTable
	workers int
}

type replayedTable struct {
	db      *DBEntry
	id      uint64
	name    string // can be empty or out of date
	started bool   // guarded by the mutex of replayTables
	done    chan struct{}
	entry   *TableEntry
	err     error
}

const (
	replayTableLoads = 32
	// A worker keeps the blocks that it read last. It needs less than 10 MB for
	// the blocks of one table.
	replayRecentBytes = 16 << 20
)

// StartReplayTables makes the replay of the log load tables that are not in the
// catalog. From now on, the catalog does not have all tables.
func (catalog *Catalog) StartReplayTables(ctx context.Context, load ReplayTableLoader) {
	catalog.opener.unloaded.Store(true)
	catalog.replayTables = &replayTables{
		ctx: ctx, load: load, tables: make(map[uint64]*replayedTable),
	}
}

// StopReplayTables is called after the log was applied. It returns how many
// tables the log mentioned.
func (catalog *Catalog) StopReplayTables() int {
	replay := catalog.replayTables
	if replay == nil {
		return 0
	}
	catalog.replayTables = nil
	for _, table := range replay.tables {
		<-table.done
	}
	return len(replay.tables)
}

// PrefetchReplayTables starts to load the tables that a transaction changed.
// changed has the tables whose data changed. A table that was only altered or
// dropped is not in it, but in a command.
// It can be called while an earlier part of the log is applied.
func (catalog *Catalog) PrefetchReplayTables(cmds []txnif.TxnCmd, changed *model.Tree) {
	if catalog.replayTables == nil {
		return
	}
	for _, cmd := range cmds {
		if table, ok := cmd.(*EntryCommand[*TableMVCCNode, *TableNode]); ok {
			catalog.prefetchReplayTable(table.ID.DbID, table.ID.TableID, table.mvccNode.BaseNode.Schema.Name)
		}
	}
	if changed == nil {
		return
	}
	for id, record := range changed.Tables {
		catalog.prefetchReplayTable(record.DbID, id, "")
	}
}

func (catalog *Catalog) prefetchReplayTable(dbID, id uint64, name string) {
	// A database that is created later in the log has no table to load.
	if db, err := catalog.GetDatabaseByID(dbID); err == nil {
		if _, err = db.GetTableEntryByID(id); err != nil {
			catalog.replayTables.prefetch(db, name, id)
		}
	}
}

func (r *replayTables) prefetch(db *DBEntry, name string, id uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tables[id] != nil {
		return
	}
	table := &replayedTable{db: db, id: id, name: name, done: make(chan struct{})}
	r.tables[id] = table
	r.pending = append(r.pending, table)
	if r.workers < replayTableLoads {
		r.workers++
		go r.work()
	}
}

// work loads ranges of tables until none is left. The rows of the system tables
// are sorted by account and database, so tables of a range are in the same blocks,
// and different workers read different blocks.
func (r *replayTables) work() {
	recent := fileservice.NewRecentCache(replayRecentBytes)
	defer recent.Close(r.ctx)
	ctx := fileservice.WithRecentCache(r.ctx, recent)
	for {
		tables := r.nextRange()
		if tables == nil {
			return
		}
		for _, table := range tables {
			r.loadOnce(ctx, table, table.name)
		}
	}
}

func (r *replayTables) nextRange() []*replayedTable {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.ranges) == 0 {
		if len(r.pending) == 0 {
			r.workers--
			return nil
		}
		slices.SortFunc(r.pending, func(a, b *replayedTable) int {
			return cmp.Or(
				cmp.Compare(a.db.GetTenantID(), b.db.GetTenantID()), cmp.Compare(a.db.ID, b.db.ID), cmp.Compare(a.id, b.id),
			)
		})
		size := len(r.pending)/(4*replayTableLoads) + 1
		r.ranges = slices.Collect(slices.Chunk(r.pending, size))
		r.pending = nil
	}
	tables := r.ranges[0]
	r.ranges = r.ranges[1:]
	return tables
}

// loadOnce loads the table, or does nothing if someone else does.
func (r *replayTables) loadOnce(ctx context.Context, table *replayedTable, name string) {
	r.mu.Lock()
	started := table.started
	table.started = true
	r.mu.Unlock()
	if started {
		return
	}
	defer close(table.done)
	table.entry, table.err = r.load(ctx, table.db, name, table.id)
}

// get returns the loaded table. It does not wait for the tables before it.
func (r *replayTables) get(db *DBEntry, name string, id uint64) *replayedTable {
	r.mu.Lock()
	table := r.tables[id]
	if table == nil {
		table = &replayedTable{db: db, id: id, done: make(chan struct{})}
		r.tables[id] = table
	}
	r.mu.Unlock()
	r.loadOnce(r.ctx, table, name)
	<-table.done
	return table
}

// GetReplayTable returns a table for a change in the log. It is called only by
// the goroutine that applies the log. ExpectedEOB means that the table did not
// exist at the last checkpoint, and that the log did not create it yet.
func (catalog *Catalog) GetReplayTable(db *DBEntry, name string, id uint64) (*TableEntry, error) {
	entry, err := db.GetTableEntryByID(id)
	if catalog.replayTables == nil || !moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		return entry, err
	}
	table := catalog.replayTables.get(db, name, id)
	if table.err != nil {
		return nil, table.err
	}
	entry, table.entry = table.entry, nil
	if entry == nil {
		// It was added before, and the log dropped it.
		return nil, moerr.GetOkExpectedEOB()
	}
	db.Lock()
	defer db.Unlock()
	return entry, db.AddEntryLocked(entry, nil, true)
}
