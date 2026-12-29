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

// Load returns the entry of the table that has this ID and name in the snapshot
// of txn, or ExpectedEOB. The entry is not added to the catalog.
func (l *TableLoader) Load(
	ctx context.Context, txn txnif.AsyncTxn, db *DBEntry, account uint32, name string, id uint64,
) (*TableEntry, error) {
	c := db.catalog
	system, err := c.GetDatabaseByID(pkgcatalog.MO_CATALOG_ID)
	if err != nil {
		return nil, err
	}
	tables, err := system.GetTableEntryByID(pkgcatalog.MO_TABLES_ID)
	if err != nil {
		return nil, err
	}
	columns, err := system.GetTableEntryByID(pkgcatalog.MO_COLUMNS_ID)
	if err != nil {
		return nil, err
	}

	// The primary key of mo_tables, and a prefix of the one of mo_columns.
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeUint32(account)
	packer.EncodeStringType([]byte(db.GetName()))
	packer.EncodeStringType([]byte(name))
	key := packer.Bytes()

	var table *replayTable
	if err = l.Scan(ctx, tables, txn, key, func(rows *batch.BatchWithDeletes, row int) (err error) {
		bat := replayBatch{rows, tables.GetLastestSchema(false)}
		if err = requireReplayFields(bat, row, pkgcatalog.SystemRelAttr_ID, pkgcatalog.SystemRelAttr_Name); err != nil {
			return err
		}
		if replayFixed[uint64](bat, pkgcatalog.SystemRelAttr_ID, row) != id {
			return nil
		}
		if table != nil {
			return moerr.NewInternalErrorf(ctx, "table %d has two rows in mo_tables", id)
		}
		table, err = newReplayTable(db, bat, row)
		return err
	}); err != nil {
		return nil, err
	}
	if table == nil {
		return nil, moerr.GetOkExpectedEOB()
	}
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
	return entry, nil
}
