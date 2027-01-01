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
	// Scan visits the rows of a system table that have the key in a column. For
	// a column of strings the key is a prefix. It reads only columns, or all if
	// there are none. The other vectors are nil.
	Scan func(ctx context.Context, table *TableEntry, txn txnif.AsyncTxn, columns []string, column string, key []byte,
		visit func(*batch.BatchWithDeletes, int) error) error
	// Objects visits the objects of a table in the checkpoints, oldest first.
	Objects func(ctx context.Context, tableID uint64,
		visit func(objectType int8, stats objectio.ObjectStats, create, drop types.TS)) error
}

// The columns of mo_tables and mo_columns that a loaded table needs. The TN does
// not use the others: the CREATE statement, view, partitions, constraints, and the
// comments and expressions of columns. To read one row, a whole block of each
// column is decompressed.
var (
	loadedTableColumns = []string{
		pkgcatalog.SystemRelAttr_ID, pkgcatalog.SystemRelAttr_Name, pkgcatalog.SystemRelAttr_Kind,
		pkgcatalog.SystemRelAttr_Version, pkgcatalog.SystemRelAttr_CatalogVersion,
		pkgcatalog.SystemRelAttr_AccID, pkgcatalog.SystemRelAttr_Owner, pkgcatalog.SystemRelAttr_Creator,
		pkgcatalog.SystemRelAttr_CreateAt, pkgcatalog.SystemRelAttr_ExtraInfo,
		pkgcatalog.SystemRelAttr_Comment, pkgcatalog.SystemRelAttr_Partitioned,
	}
	loadedColumnColumns = []string{
		pkgcatalog.SystemColAttr_RelID, pkgcatalog.SystemColAttr_Name, pkgcatalog.SystemColAttr_Num,
		pkgcatalog.SystemColAttr_Type, pkgcatalog.SystemColAttr_Seqnum, pkgcatalog.SystemColAttr_NullAbility,
		pkgcatalog.SystemColAttr_ConstraintType, pkgcatalog.SystemColAttr_IsHidden,
		pkgcatalog.SystemColAttr_IsClusterBy, pkgcatalog.SystemColAttr_IsAutoIncrement,
	}
)

// find calls visit with the row of the table in mo_tables, or returns ExpectedEOB.
// It looks for the row where it is cheap to find first: by the name, which can be
// missing or out of date, then through the index of mo_tables by logical ID. An
// ALTER TABLE that copies the table gives it a new ID and keeps the logical ID,
// and tables from before the index are not in it. For these it reads the rows of
// the database, which are next to each other. The system database has tables of
// all accounts, so there it reads the ID column of mo_tables.
func (l *TableLoader) find(
	ctx context.Context, txn txnif.AsyncTxn, db *DBEntry, account uint32, name string, id uint64, columns []string,
	visit func(replayBatch, int) error,
) error {
	tables, err := l.systemTable(db.catalog, pkgcatalog.MO_TABLES_ID)
	if err != nil {
		return err
	}
	found := false
	scan := func(column string, key []byte) error {
		return l.Scan(ctx, tables, txn, columns, column, key, func(rows *batch.BatchWithDeletes, row int) error {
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
		})
	}
	if name != "" {
		if err = scan(pkgcatalog.SystemRelAttr_CPKey, tableKeyPrefix(account, db.GetName(), name)); err != nil || found {
			return err
		}
	}
	key, err := l.keyByLogicalID(ctx, txn, db.catalog, id)
	if err != nil {
		return err
	}
	if key != nil {
		if err = scan(pkgcatalog.SystemRelAttr_CPKey, key); err != nil || found {
			return err
		}
	}
	if db.IsSystemDB() {
		err = scan(pkgcatalog.SystemRelAttr_ID, types.EncodeUint64(&id))
	} else {
		err = scan(pkgcatalog.SystemRelAttr_CPKey, tableKeyPrefix(account, db.GetName()))
	}
	if err != nil || found {
		return err
	}
	return moerr.GetOkExpectedEOB()
}

// keyByLogicalID returns the primary key in mo_tables of the table with the
// logical ID, or nil if the index does not have it.
func (l *TableLoader) keyByLogicalID(ctx context.Context, txn txnif.AsyncTxn, c *Catalog, id uint64) (key []byte, err error) {
	index, err := l.systemTable(c, pkgcatalog.MO_TABLES_LOGICAL_ID_INDEX_ID)
	if err != nil {
		return nil, err
	}
	err = l.Scan(ctx, index, txn, nil, pkgcatalog.IndexTableIndexColName, types.EncodeUint64(&id), func(rows *batch.BatchWithDeletes, row int) error {
		key = bytes.Clone(replayBytes(replayBatch{rows, index.GetLastestSchema(false)}, pkgcatalog.IndexTablePrimaryColName, row))
		return nil
	})
	return key, err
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

// ID returns the ID of the table with the name in the snapshot of txn, or ExpectedEOB.
func (l *TableLoader) ID(ctx context.Context, txn txnif.AsyncTxn, db *DBEntry, account uint32, name string) (id uint64, err error) {
	tables, err := l.systemTable(db.catalog, pkgcatalog.MO_TABLES_ID)
	if err != nil {
		return 0, err
	}
	if err = l.Scan(ctx, tables, txn, []string{pkgcatalog.SystemRelAttr_ID}, pkgcatalog.SystemRelAttr_CPKey, tableKeyPrefix(account, db.GetName(), name),
		func(rows *batch.BatchWithDeletes, row int) error {
			id = replayFixed[uint64](replayBatch{rows, tables.GetLastestSchema(false)}, pkgcatalog.SystemRelAttr_ID, row)
			return nil
		}); err != nil {
		return 0, err
	}
	if id == 0 {
		return 0, moerr.GetOkExpectedEOB()
	}
	return id, nil
}

// Version returns the schema version of the table in the snapshot of txn, or
// ExpectedEOB.
func (l *TableLoader) Version(
	ctx context.Context, txn txnif.AsyncTxn, db *DBEntry, account uint32, name string, id uint64,
) (version uint32, err error) {
	columns := []string{pkgcatalog.SystemRelAttr_ID, pkgcatalog.SystemRelAttr_Name, pkgcatalog.SystemRelAttr_Version}
	err = l.find(ctx, txn, db, account, name, id, columns, func(bat replayBatch, row int) error {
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
	if err = l.find(ctx, txn, db, account, name, id, loadedTableColumns, func(bat replayBatch, row int) (err error) {
		table, err = newReplayTable(db, bat, row)
		return err
	}); err != nil {
		return nil, err
	}
	key := tableKeyPrefix(table.schema.AcInfo.TenantID, db.GetName(), table.schema.Name)
	if err = l.Scan(ctx, columns, txn, loadedColumnColumns, pkgcatalog.SystemColAttr_CPKey, key, func(rows *batch.BatchWithDeletes, row int) error {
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
	// Leave out the objects that GCByTS has removed from the other tables. The
	// checkpoints can have the drop of an object apart from its creation.
	gcTS := c.GetGCTS()
	var gone map[objectio.ObjectId]struct{}
	if err = l.Objects(ctx, id, func(objectType int8, stats objectio.ObjectStats, create, drop types.TS) {
		object := *stats.ObjectName().ObjectId()
		if _, ok := gone[object]; ok {
			return
		}
		if drop.IsEmpty() || drop.GE(&gcTS) {
			c.replayObject(entry, objectType, stats, create, drop)
			return
		}
		if gone == nil {
			gone = make(map[objectio.ObjectId]struct{})
		}
		gone[object] = struct{}{}
	}); err != nil {
		return nil, err
	}
	for object := range gone {
		for _, isTombstone := range []bool{false, true} {
			if created, err := entry.GetObjectByID(&object, isTombstone); err == nil {
				if err = entry.RemoveEntry(created); err != nil {
					return nil, err
				}
			}
		}
	}
	floor := txn.GetStartTS()
	entry.floor.Store(&floor)
	return entry, nil
}
