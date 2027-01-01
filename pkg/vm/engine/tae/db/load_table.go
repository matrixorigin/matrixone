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
	"context"
	"slices"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"go.uber.org/zap"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/tables"
)

// LoadTable builds the entry of a table that did not change after the last
// finished checkpoint. It does not add the entry to the catalog.
func (db *DB) LoadTable(ctx context.Context, database *catalog.DBEntry, account uint32, name string, id uint64) (*catalog.TableEntry, error) {
	for {
		// Take the checkpoints first: a later change of the table needs its entry.
		checkpoints := db.BGCheckpointRunner.FinishedCheckpoints()
		table, err := db.loadTable(ctx, checkpoints, database, account, name, id)
		// GC can delete the files of checkpoints that a newer one replaced.
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) &&
			!slices.EqualFunc(checkpoints, db.BGCheckpointRunner.FinishedCheckpoints(), func(a, b logtail.CheckpointLocation) bool {
				return bytes.Equal(a.Location, b.Location)
			}) {
			continue
		}
		return table, err
	}
}

func (db *DB) loadTable(
	ctx context.Context, checkpoints []logtail.CheckpointLocation,
	database *catalog.DBEntry, account uint32, name string, id uint64,
) (*catalog.TableEntry, error) {
	txn, err := db.StartTxn(nil)
	if err != nil {
		return nil, err
	}
	defer txn.Rollback(ctx)
	return db.newTableLoader(checkpoints).Load(ctx, txn, database, account, name, id)
}

func (db *DB) newTableLoader(checkpoints []logtail.CheckpointLocation) *catalog.TableLoader {
	return &catalog.TableLoader{
		Scan: tables.ScanSysTableByKey,
		Objects: func(ctx context.Context, table uint64, visit func(int8, objectio.ObjectStats, types.TS, types.TS)) error {
			return logtail.VisitTableInCheckpoints(ctx, checkpoints, table, db.Opts.Fs, visit)
		},
	}
}

// replayTablesOnDemand prepares a start that opens only the tables that the log
// mentions. end is the end of the last checkpoint, and the catalog has the object
// lists of the system tables at that time.
func (db *DB) replayTablesOnDemand(ctx context.Context, replayer *checkpoint.CkpReplayer, end types.TS) error {
	start := time.Now()
	readTxn := db.TxnMgr.OpenOfflineTxn(end)
	if err := replayer.ReplayDatabases(ctx, readTxn, end); err != nil {
		return err
	}
	databases := time.Since(start)
	system, err := db.Catalog.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	if err != nil {
		return err
	}
	moTables, err := system.GetTableEntryByID(pkgcatalog.MO_TABLES_ID)
	if err != nil {
		return err
	}
	maxID, err := tables.SysTableColumnMax(ctx, moTables, readTxn, pkgcatalog.SystemRelAttr_ID)
	if err != nil {
		return err
	}
	db.Catalog.OnReplayTableID(maxID)
	logutil.Info("Replay-Databases",
		zap.Duration("databases-cost", databases),
		zap.Duration("cost", time.Since(start)),
		zap.Uint64("max-table-id", maxID))
	loader := db.newTableLoader(db.BGCheckpointRunner.FinishedCheckpoints())
	db.Catalog.StartReplayTables(ctx, func(ctx context.Context, database *catalog.DBEntry, name string, id uint64) (*catalog.TableEntry, error) {
		if id > maxID {
			return nil, moerr.GetOkExpectedEOB() // The log creates it.
		}
		return loader.Load(ctx, db.TxnMgr.OpenOfflineTxn(end), database, database.GetTenantID(), name, id)
	})
	return nil
}

// TableVersion returns the schema version of a table in a snapshot.
func (db *DB) TableVersion(
	ctx context.Context, database *catalog.DBEntry, account uint32, name string, id uint64, snapshot types.TS,
) (uint32, error) {
	txn, err := db.StartTxnWithStartTSAndSnapshotTS(nil, snapshot)
	if err != nil {
		return 0, err
	}
	defer txn.Rollback(ctx)
	loader := catalog.TableLoader{Scan: tables.ScanSysTableByKey}
	return loader.Version(ctx, txn, database, account, name, id)
}

// TableID returns the ID of the table with the name.
func (db *DB) TableID(ctx context.Context, database *catalog.DBEntry, account uint32, name string) (uint64, error) {
	txn, err := db.StartTxn(nil)
	if err != nil {
		return 0, err
	}
	defer txn.Rollback(ctx)
	loader := catalog.TableLoader{Scan: tables.ScanSysTableByKey}
	return loader.ID(ctx, txn, database, account, name)
}

// TableIDs returns the IDs of all tables.
func (db *DB) TableIDs(ctx context.Context) (*roaring64.Bitmap, error) {
	txn, err := db.StartTxn(nil)
	if err != nil {
		return nil, err
	}
	defer txn.Rollback(ctx)
	system, err := db.Catalog.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	if err != nil {
		return nil, err
	}
	table, err := system.GetTableEntryByID(pkgcatalog.MO_TABLES_ID)
	if err != nil {
		return nil, err
	}
	ids := roaring64.New()
	if err = tables.ScanSysTableColumn(ctx, table, txn, pkgcatalog.SystemRelAttr_ID, func(values *vector.Vector, row int) error {
		ids.Add(vector.GetFixedAtNoTypeCheck[uint64](values, row))
		return nil
	}); err != nil {
		return nil, err
	}
	return ids, nil
}

// LoadDatabase builds the entry of a database, and does not add it to the catalog.
func (db *DB) LoadDatabase(ctx context.Context, id uint64) (*catalog.DBEntry, error) {
	txn, err := db.StartTxn(nil)
	if err != nil {
		return nil, err
	}
	defer txn.Rollback(ctx)
	loader := catalog.TableLoader{Scan: tables.ScanSysTableByKey}
	return loader.Database(ctx, txn, db.Catalog, id)
}

// DatabaseID returns the ID of the database with the name.
func (db *DB) DatabaseID(ctx context.Context, account uint32, name string) (uint64, error) {
	txn, err := db.StartTxn(nil)
	if err != nil {
		return 0, err
	}
	defer txn.Rollback(ctx)
	loader := catalog.TableLoader{Scan: tables.ScanSysTableByKey}
	return loader.DatabaseID(ctx, txn, db.Catalog, account, name)
}

// Databases returns the IDs of all databases with their accounts.
func (db *DB) Databases(ctx context.Context) (map[uint64]uint32, error) {
	txn, err := db.StartTxn(nil)
	if err != nil {
		return nil, err
	}
	defer txn.Rollback(ctx)
	loader := catalog.TableLoader{Scan: tables.ScanSysTableByKey}
	return loader.Databases(ctx, txn, db.Catalog)
}
