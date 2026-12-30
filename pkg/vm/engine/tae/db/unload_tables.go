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

package db

import (
	"bytes"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
)

const unloadTablesInterval = 5 * time.Second

// UnloadTables unloads tables that were not used since the last call, if the
// open tables and databases need more memory than budget. If that is not enough, it
// also unloads databases that were not used and have no open table. It returns the
// estimated memory before that, and how many tables were unloaded.
//
// Only tables that did not change after the last finished checkpoint can be
// unloaded. If there are too few, the next checkpoint makes more of them clean.
func (db *DB) UnloadTables(budget int) (size, unloaded int) {
	start := time.Now()
	var tables []*catalog.TableEntry
	var databases []*catalog.DBEntry
	visitor := &catalog.LoopProcessor{}
	visitor.DatabaseFn = func(database *catalog.DBEntry) error {
		size += database.MemorySize()
		databases = append(databases, database)
		return nil
	}
	visitor.TableFn = func(table *catalog.TableEntry) error {
		size += table.MemorySize()
		tables = append(tables, table)
		return moerr.GetOkStopCurrRecur()
	}
	if err := db.Catalog.RecurLoop(visitor); err != nil || size <= budget {
		return size, 0
	}

	candidates := tables[:0]
	for _, table := range tables {
		if table.CanUnload() && !table.ClearUsed() {
			candidates = append(candidates, table)
		}
	}
	unusedDatabases := databases[:0]
	open := len(databases)
	for _, database := range databases {
		if !database.ClearUsed() {
			unusedDatabases = append(unusedDatabases, database)
		}
	}
	// Leave some room, so that not each call has to unload tables.
	excess := size - budget/10*9
	unloaded, freed := db.Catalog.UnloadTables(candidates, excess, db.changedSinceCheckpoint)
	unloadedDatabases := db.Catalog.UnloadDatabases(unusedDatabases, excess-freed)
	logutil.Info("Catalog-Unload-Tables",
		zap.Int("open", len(tables)),
		zap.Int("size", size),
		zap.Int("budget", budget),
		zap.Int("candidates", len(candidates)),
		zap.Int("unloaded", unloaded),
		zap.Int("freed", freed),
		zap.Int("open-databases", open),
		zap.Int("unloaded-databases", unloadedDatabases),
		zap.Duration("duration", time.Since(start)))
	return size, unloaded
}

// changedSinceCheckpoint returns all tables with changes that are not in the
// finished checkpoints, or nil if that is not known.
func (db *DB) changedSinceCheckpoint() *model.Tree {
	last := db.lastOfCompleteCheckpoints()
	if last == nil {
		return nil
	}
	// A global checkpoint does not include its end.
	from := last.GetEnd()
	if !last.IsGlobal() {
		from = from.Next()
	}
	return db.BGCheckpointRunner.GetDirtyCollector().ChangedTables(from, db.TxnMgr.Now())
}

// lastOfCompleteCheckpoints returns the last finished checkpoint, if the finished
// checkpoints have the whole history of all tables, without a gap, and can be
// merged. Otherwise it returns nil, and all tables must stay open.
func (db *DB) lastOfCompleteCheckpoints() *checkpoint.CheckpointEntry {
	last, chain := db.BGCheckpointRunner.MaxCheckpoint(), db.BGCheckpointRunner.FinishedCheckpoints()
	if last == nil || len(chain) == 0 || !bytes.Equal(chain[len(chain)-1].Location, last.GetLocation()) {
		return nil
	}
	for _, ckp := range chain {
		if ckp.Version <= logtail.CheckpointVersion12 {
			return nil
		}
	}
	return last
}
