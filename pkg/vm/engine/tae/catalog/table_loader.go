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
	"bytes"
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
)

// TableLoader builds the entry of one table from the system tables and from the
// objects in the checkpoints, like a restart does for all tables.
type TableLoader struct {
	// Scan visits the rows of a system table whose primary key begins with prefix.
	Scan func(ctx context.Context, table *TableEntry, txn txnif.AsyncTxn, prefix []byte,
		visit func(*batch.BatchWithDeletes, int) error) error
	// Objects visits the objects of a table in the checkpoints, oldest first.
	Objects func(ctx context.Context, tableID uint64,
		visit func(objectType int8, stats objectio.ObjectStats, create, drop types.TS)) error
}

// find calls visit with the row of the table in mo_tables, or returns ExpectedEOB.
// The rows are sorted by account, database and table name, so it reads little if
// the name is right, and the rows of the database otherwise.
func (l *TableLoader) find(
	ctx context.Context, txn txnif.AsyncTxn, db *DBEntry, account uint32, name string, id uint64,
	visit func(replayBatch, int) error,
) error {
	tables, err := l.systemTable(db.catalog, pkgcatalog.MO_TABLES_ID)
	if err != nil {
		return err
	}
	prefixes := make([][]byte, 0, 3)
	if name != "" {
		prefixes = append(prefixes, tableKeyPrefix(account, db.GetName(), name))
	}
	prefixes = append(prefixes, tableKeyPrefix(account, db.GetName()))
	if db.IsSystemDB() {
		// It has tables of all accounts, and the caller may not know which one.
		prefixes = append(prefixes, nil)
	}
	found := false
	for _, prefix := range prefixes {
		if err = l.Scan(ctx, tables, txn, prefix, func(rows *batch.BatchWithDeletes, row int) error {
			bat := replayBatch{rows, tables.GetLastestSchema(false)}
			if err := requireReplayFields(bat, row, pkgcatalog.SystemRelAttr_ID, pkgcatalog.SystemRelAttr_Name); err != nil {
				return err
			}
			if replayFixed[uint64](bat, pkgcatalog.SystemRelAttr_ID, row) != id {
				return nil
			}
			if found {
				return moerr.NewInternalErrorf(ctx, "table %d has two rows in mo_tables", id)
			}
			found = true
			return visit(bat, row)
		}); err != nil || found {
			return err
		}
	}
	return moerr.GetOkExpectedEOB()
}

func (l *TableLoader) systemTable(c *Catalog, id uint64) (*TableEntry, error) {
	system, err := c.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	if err != nil {
		return nil, err
	}
	return system.GetTableEntryByID(id)
}

// tableKeyPrefix is a prefix of the primary keys of mo_tables and mo_columns.
func tableKeyPrefix(account uint32, names ...string) []byte {
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeUint32(account)
	for _, name := range names {
		packer.EncodeStringType([]byte(name))
	}
	return bytes.Clone(packer.Bytes())
}

// Version returns the schema version of the table in the snapshot of txn, or
// ExpectedEOB.
func (l *TableLoader) Version(
	ctx context.Context, txn txnif.AsyncTxn, db *DBEntry, account uint32, name string, id uint64,
) (version uint32, err error) {
	err = l.find(ctx, txn, db, account, name, id, func(bat replayBatch, row int) error {
		version = replayFixed[uint32](bat, pkgcatalog.SystemRelAttr_Version, row)
		return nil
	})
	return version, err
}

// Load returns the entry of the table in the snapshot of txn, or ExpectedEOB.
// The name can be empty or out of date. The entry is not added to the catalog.
func (l *TableLoader) Load(
	ctx context.Context, txn txnif.AsyncTxn, db *DBEntry, account uint32, name string, id uint64,
) (*TableEntry, error) {
	c := db.catalog
	columns, err := l.systemTable(c, pkgcatalog.MO_COLUMNS_ID)
	if err != nil {
		return nil, err
	}
	var table *replayTable
	if err = l.find(ctx, txn, db, account, name, id, func(bat replayBatch, row int) (err error) {
		table, err = newReplayTable(db, bat, row)
		return err
	}); err != nil {
		return nil, err
	}
	key := tableKeyPrefix(table.schema.AcInfo.TenantID, db.GetName(), table.schema.Name)
	if err = l.Scan(ctx, columns, txn, key, func(rows *batch.BatchWithDeletes, row int) error {
		bat := replayBatch{rows, columns.GetLastestSchema(false)}
		if err := requireReplayFields(bat, row, pkgcatalog.SystemColAttr_RelID); err != nil {
			return err
		}
		if replayFixed[uint64](bat, pkgcatalog.SystemColAttr_RelID, row) != id {
			return nil
		}
		return table.addColumn(bat, row)
	}); err != nil {
		return nil, err
	}
	if err = table.finish(); err != nil {
		return nil, err
	}

	entry := c.newCheckpointTable(db, id, table.schema, &txnbase.TxnMVCCNode{
		Start: checkpointCatalogTS, Prepare: checkpointCatalogTS, End: checkpointCatalogTS,
	})
	if err = l.Objects(ctx, id, func(objectType int8, stats objectio.ObjectStats, create, drop types.TS) {
		c.replayObject(entry, objectType, stats, create, drop)
	}); err != nil {
		return nil, err
	}
	floor := txn.GetStartTS()
	entry.floor.Store(&floor)
	return entry, nil
}
