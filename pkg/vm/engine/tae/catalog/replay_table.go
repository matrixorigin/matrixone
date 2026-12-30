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
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
)

// ReplayTableLoader builds the entry of a table as of the last checkpoint, and
// does not add it to the catalog. A table that did not exist is ExpectedEOB.
type ReplayTableLoader func(ctx context.Context, db *DBEntry, name string, id uint64) (*TableEntry, error)

// replayTables loads the tables that the log mentions. Only the goroutine that
// applies the log adds them to the catalog, so the order is that of the log.
type replayTables struct {
	ctx    context.Context
	load   ReplayTableLoader
	limit  chan struct{}
	mu     sync.Mutex
	tables map[uint64]*replayedTable // also those that did not exist
}

type replayedTable struct {
	done  chan struct{}
	entry *TableEntry
	err   error
}

const replayTableLoads = 32

// StartReplayTables makes the replay of the log load tables that are not in the
// catalog. From now on, the catalog does not have all tables.
func (catalog *Catalog) StartReplayTables(ctx context.Context, load ReplayTableLoader) {
	catalog.opener.unloaded.Store(true)
	catalog.replayTables = &replayTables{
		ctx: ctx, load: load, limit: make(chan struct{}, replayTableLoads), tables: make(map[uint64]*replayedTable),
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
// It can be called while an earlier part of the log is applied.
func (catalog *Catalog) PrefetchReplayTables(changed *model.Tree) {
	if catalog.replayTables == nil || changed == nil {
		return
	}
	for id, record := range changed.Tables {
		// A database that is created later in the log has no table to load.
		if db, err := catalog.GetDatabaseByID(record.DbID); err == nil {
			if _, err = db.GetTableEntryByID(id); err != nil {
				catalog.replayTables.start(db, "", id)
			}
		}
	}
}

func (r *replayTables) start(db *DBEntry, name string, id uint64) *replayedTable {
	r.mu.Lock()
	defer r.mu.Unlock()
	if table := r.tables[id]; table != nil {
		return table
	}
	table := &replayedTable{done: make(chan struct{})}
	r.tables[id] = table
	go func() {
		defer close(table.done)
		r.limit <- struct{}{}
		defer func() { <-r.limit }()
		table.entry, table.err = r.load(r.ctx, db, name, id)
	}()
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
	table := catalog.replayTables.start(db, name, id)
	<-table.done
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
