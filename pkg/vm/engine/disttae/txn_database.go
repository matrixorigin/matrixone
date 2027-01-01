// Copyright 2022 Matrix Origin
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

package disttae

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ engine.Database = new(txnDatabase)

func (db *txnDatabase) getTxn() *Transaction {
	return db.op.GetWorkspace().(*Transaction)
}

func (db *txnDatabase) getEng() *Engine {
	return db.op.GetWorkspace().(*Transaction).engine
}

func (db *txnDatabase) GetDatabaseId(ctx context.Context) string {
	return strconv.FormatUint(db.databaseId, 10)
}

func (db *txnDatabase) GetCreateSql(ctx context.Context) string {
	return db.databaseCreateSql
}

func (db *txnDatabase) IsSubscription(ctx context.Context) bool {
	return db.databaseType == catalog.SystemDBTypeSubscription
}

func (db *txnDatabase) Relations(ctx context.Context) ([]string, error) {
	aid, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	sql := fmt.Sprintf(catalog.MoTablesInDBQueryFormat, aid, sqlquote.String(db.databaseName))

	res, err := execReadSql(ctx, db.op, sql, true)
	if err != nil {
		return nil, err
	}

	defer res.Close()

	var rels []string
	for _, b := range res.Batches {
		for i, v := 0, b.Vecs[0]; i < v.Length(); i++ {
			rels = append(rels, v.GetStringAt(i))
		}
	}
	return rels, nil
}

func (db *txnDatabase) relation(ctx context.Context, name string, proc any) (engine.Relation, error) {
	return db.openRelation(ctx, name, proc, nil)
}

// openRelation opens a table. A caller that has already found the table in the
// catalog, at the snapshot of the transaction, passes read, which returns it with
// its definition. It is called only if the transaction has not opened the table.
func (db *txnDatabase) openRelation(ctx context.Context, name string, proc any, read func() (*cache.TableItem, error)) (engine.Relation, error) {
	txn := db.getTxn()
	if _, err := txnIsValid(txn.op); err != nil {
		return nil, err
	}

	p := txn.proc
	if proc != nil {
		p = proc.(*process.Process)
	}

	openSys := db.databaseId == catalog.MO_CATALOG_ID && catalog.IsSystemTableByName(name)
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	if openSys {
		accountId = 0
	}

	key := genTableKey(accountId, name, db.databaseId, db.databaseName)

	// check the table is deleted or not
	if !openSys && txn.tableOps.existAndDeleted(key) {
		logutil.Info("[relation] deleted in txn", zap.String("table", name))
		return nil, nil
	}

	// get relation from the txn created tables cache: created by this txn
	if !openSys {
		if v := txn.tableOps.existAndActive(key); v != nil {
			v.proc.Store(p)
			return v, nil
		}
	}

	rel := txn.getCachedTable(ctx, key)
	if rel != nil {
		rel.origin.proc.Store(p)
		return rel, nil
	}

	if read == nil {
		read = func() (*cache.TableItem, error) { return db.getTableItem(ctx, accountId, name, txn.engine) }
	}
	item, err := read()
	if err != nil {
		return nil, err
	}
	if item == nil {
		return nil, nil
	}

	tbl, err := newTxnTable(
		ctx,
		db,
		*item,
	)
	if err != nil {
		return nil, err
	}

	db.getTxn().tableCache.Store(key, tbl)
	return tbl, nil
}

func (db *txnDatabase) Relation(ctx context.Context, name string, proc any) (engine.Relation, error) {
	rel, err := db.relation(ctx, name, proc)
	if err != nil {
		return nil, err
	}
	if rel == nil {
		err = moerr.NewNoSuchTable(ctx, db.databaseName, name)
		return nil, err
	}
	return rel, nil
}

func (db *txnDatabase) RelationExists(ctx context.Context, name string, proc any) (bool, error) {
	rel, err := db.relation(ctx, name, proc)
	if err != nil {
		return false, err
	}
	return rel != nil, nil
}

func (db *txnDatabase) Delete(ctx context.Context, name string) error {
	db.getTxn().beginCatalogMutation()
	defer db.getTxn().endCatalogMutation()
	return db.deleteTable(ctx, name, nil, false)
}

// An ALTER replaces the catalog row, retaining the logical ID and creation
// metadata. useAlterNote tells TN to apply only the catalog changes.
func (db *txnDatabase) deleteTable(ctx context.Context, name string, original *tableCatalogOwnership, useAlterNote bool) error {
	forAlter := original != nil
	var id uint64
	var colPKs [][]byte
	var packer *types.Packer
	if db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("delete table in snapshot transaction")
	}

	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	txn := db.getTxn()
	putter := txn.engine.packerPool.Get(&packer)
	defer putter.Put()

	// 1. Get id and columns infortmation to prepate delete batch
	rel, err := db.Relation(ctx, name, nil)
	if err != nil {
		return err
	}

	var toDelTbl *txnTable
	switch v := rel.(type) {
	case *txnTable:
		toDelTbl = v
	case *txnTableDelegate:
		toDelTbl = v.origin
	default:
		panic("unknown relation type")
	}

	id = toDelTbl.tableId
	colPKs = getColPks(accountId, db.databaseName, name, toDelTbl.tableDef.Cols, packer)

	var rows dropTableRows
	found := false
	// Fault checks consume a trigger. Carry the decision into the SQL fallback.
	traceRanges := objectio.Debug19524Injected()
	if !forAlter && !traceRanges && txn.tableOps.existAndActive(genTableKey(accountId, name, db.databaseId, db.databaseName)) == nil {
		packer.Reset()
		packer.EncodeUint32(accountId)
		packer.EncodeStringType([]byte(db.databaseName))
		packer.EncodeStringType([]byte(name))
		rows, found, err = db.lookupTableDropRows(ctx, id, packer.Bytes(), colPKs)
		if err != nil {
			return err
		}
	}
	if !found {
		rows, err = db.readTableDropRows(ctx, accountId, name, id, traceRanges, original)
		if err != nil {
			return err
		}
	}
	rowid, rowids := rows.table, rows.columns
	if len(rowids) != len(colPKs) {
		logutil.Error(
			"FIND_TABLE deleteTableError",
			zap.String("bat", stringifySlice(rowids, func(a any) string {
				r := a.(types.Rowid)
				return r.ShortStringEx()
			})),
			zap.String("txn", db.op.Txn().DebugString()),
			zap.Uint64("did", db.databaseId),
			zap.Uint64("tid", rel.GetTableID(ctx)),
			zap.String("workspace", db.getTxn().PPString()))
		panic(fmt.Sprintf("delete table %v-%v failed %v, %v", rel.GetTableID(ctx), rel.GetTableName(), len(rowids), len(colPKs)))
	}

	{ // 2. delete the row from mo_tables

		bat, err := catalog.GenDropTableTuple(rowid, accountId, id, db.databaseId,
			name, db.databaseName, txn.proc.Mp(), packer)
		if err != nil {
			return err
		}
		// WriteBatch copies the rows into the workspace; the batch stays ours.
		defer bat.Clean(txn.proc.Mp())
		bat, err = txn.deleteBatch(bat, catalog.MO_CATALOG_ID, catalog.MO_TABLES_ID, txn.proc.Mp())
		if err != nil {
			return err
		}
		if bat.RowCount() > 0 {
			// the deleted table is not created by this txn
			note := noteForDrop(id, name)
			if useAlterNote {
				note = noteForAlterDel(id, name)
			}
			if _, err := txn.WriteBatch(
				DELETE, note, catalog.System_Account, catalog.MO_CATALOG_ID, catalog.MO_TABLES_ID,
				catalog.MO_CATALOG, catalog.MO_TABLES, bat, catalog.DropTableTupleAttrs, txn.tnStores[0]); err != nil {
				return err
			}
		}
		if !forAlter {
			// An insert batch for mo_tables is cancelled, the dml on this table should be eliminated?
			// The answer for forAlter as true is NO, because later a table with the same tableId will be created.
			// The answer for forAlter as false is YES, because the table is really deleted, which is triggered by delete & truncate
			txn.Lock()
			txn.tablesInVain[id] = txn.statementID
			txn.Unlock()
		}
	}

	{ // 3. delete rows from mo_columns
		// NOTE: mo_columns entry must immediately follow mo_tables entry for TN's ParseEntryList to work correctly.
		// The logical_id index entry is written after mo_columns to maintain this ordering.
		bat, err := catalog.GenDropColumnTuples(rowids, colPKs, txn.proc.Mp())
		if err != nil {
			return err
		}
		defer bat.Clean(txn.proc.Mp())

		bat, err = txn.deleteBatch(bat, catalog.MO_CATALOG_ID, catalog.MO_COLUMNS_ID, txn.proc.Mp())
		if err != nil {
			return err
		}
		if bat.RowCount() > 0 {
			note := noteForDrop(id, name)
			if useAlterNote {
				note = noteForAlterDel(id, name)
			}
			if _, err = txn.WriteBatch(
				DELETE, note, catalog.System_Account, catalog.MO_CATALOG_ID, catalog.MO_COLUMNS_ID,
				catalog.MO_CATALOG, catalog.MO_COLUMNS, bat, catalog.DropColumnTuplesAttrs, txn.tnStores[0]); err != nil {
				return err
			}
		}
	}

	{ // 4. sync logical_id index table after mo_columns delete (only for non-alter operations)
		// This must be after mo_columns to maintain entry ordering for TN's ParseEntryList
		if !forAlter {
			if err := db.syncLogicalIdIndexDelete(ctx, toDelTbl.logicalId); err != nil {
				return err
			}
		}
	}

	// 5. handle map cache
	key := genTableKey(accountId, name, db.databaseId, db.databaseName)
	txn.tableCache.Delete(key)
	txn.tableOps.addDeleteTable(key, txn.statementID, id)
	return nil
}

func (db *txnDatabase) readTableDropRows(ctx context.Context, accountId uint32, name string, id uint64, traceRanges bool, original *tableCatalogOwnership) (dropTableRows, error) {
	// 1.1 table rowid
	columns := catalog.Row_ID
	if original != nil {
		columns += ", " + catalog.SystemRelAttr_Creator + ", " + catalog.SystemRelAttr_CreateAt
	}
	sql := fmt.Sprintf(catalog.MoTablesRowByNameQueryFormat, columns, accountId, sqlquote.String(db.databaseName), sqlquote.String(name))

	rmFault := func() {}

	if traceRanges {
		var err error
		if rmFault, err = objectio.InjectLogRanges(
			ctx,
			catalog.MO_TABLES,
		); err != nil {
			return dropTableRows{}, err
		}
	}
	res, err := execReadSql(ctx, db.op, sql, true)
	rmFault()
	if err != nil {
		return dropTableRows{}, err
	}
	defer res.Close()
	if len(res.Batches) != 1 || res.Batches[0].Vecs[0].Length() != 1 {
		logutil.Error(
			"FIND_TABLE deleteTableError",
			zap.String("bat", stringifySlice(res.Batches, func(a any) string {
				bat := a.(*batch.Batch)
				return batch.MoBatchToString(bat, 10)
			})),
			zap.String("sql", sql),
			zap.String("txn", db.op.Txn().DebugString()),
			zap.Uint64("did", db.databaseId),
			zap.Uint64("tid", id),
			zap.String("workspace", db.getTxn().PPString()))
		panic("delete table failed: query failed")
	}
	vecs := res.Batches[0].Vecs
	rowid := vector.GetFixedAtNoTypeCheck[types.Rowid](vecs[0], 0)
	if original != nil {
		original.creator = vector.GetFixedAtNoTypeCheck[uint32](vecs[1], 0)
		original.createdTime = vector.GetFixedAtNoTypeCheck[types.Timestamp](vecs[2], 0)
	}

	// 1.2 table column rowids
	res, err = execReadSql(ctx, db.op, fmt.Sprintf(catalog.MoColumnsRowidsQueryFormat, accountId, sqlquote.String(db.databaseName), sqlquote.String(name), id), true)
	if err != nil {
		return dropTableRows{}, err
	}
	defer res.Close()
	var rowids []types.Rowid
	for _, b := range res.Batches {
		for i, v := 0, b.Vecs[0]; i < v.Length(); i++ {
			rowids = append(rowids, vector.GetFixedAtNoTypeCheck[types.Rowid](v, i))
		}
	}

	return dropTableRows{table: rowid, columns: rowids}, nil
}

func (db *txnDatabase) Create(ctx context.Context, name string, defs []engine.TableDef) error {
	db.getTxn().beginCatalogMutation()
	defer db.getTxn().endCatalogMutation()
	if db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("create table in snapshot transaction")
	}
	txn := db.getTxn()

	var tableId uint64
	var err error
	value := ctx.Value(defines.TableIDKey{})
	if value != nil {
		tableId = value.(uint64)
	} else {
		tableId, err = txn.allocateID(ctx)
		if err != nil {
			return err
		}
	}
	txn.tableOps.addCreatedInTxn(tableId, txn.statementID)

	logicalId := tableId
	replaceLogicalIdIndex := false
	logicalIdFromCtx := ctx.Value(defines.LogicalIdKey{})
	// Hidden indexes own independent logical IDs even if their CREATE
	// context carries a logical ID from the base table.
	if logicalIdFromCtx != nil && !strings.HasPrefix(name, catalog.IndexTableNamePrefix) {
		logicalId = logicalIdFromCtx.(uint64)
		replaceLogicalIdIndex = true
	}
	ownership := tableCatalogOwnership{creator: defines.GetUserId(ctx), owner: getDDLOwnerRoleId(ctx)}
	return db.createWithID(ctx, name, tableId, logicalId, replaceLogicalIdIndex, defs, false, nil, ownership)
}

type tableCatalogOwnership struct {
	creator     uint32
	owner       uint32
	createdTime types.Timestamp
}

// physicalCopyColumnOrigins binds the COPY proof to the actual catalog sequence
// numbers after GenColumnsFromDefs has finished allocating them.
func physicalCopyColumnOrigins(tableID uint64, columns []catalog.Column, origins map[string]api.CopyColumnIdentity) *api.CopyColumnOrigins {
	result := &api.CopyColumnOrigins{PhysicalId: tableID}
	for _, column := range columns {
		origin, inherited := origins[strings.ToLower(column.Name)]
		if inherited && column.IsHidden == 0 {
			result.Columns = append(result.Columns, &api.CopyColumnOrigin{
				Sequence: uint32(column.Seqnum), OriginalPhysicalId: origin.PhysicalID, OriginalSequence: origin.Sequence,
			})
		}
	}
	if len(result.Columns) == 0 {
		return nil
	}
	slices.SortFunc(result.Columns, func(a, b *api.CopyColumnOrigin) int {
		return int(a.Sequence) - int(b.Sequence)
	})
	return result
}

func (db *txnDatabase) createWithID(
	ctx context.Context,
	name string,
	tableId uint64,
	logicalId uint64,
	replaceLogicalIdIndex bool,
	defs []engine.TableDef,
	useAlterNote bool,
	extra *api.SchemaExtra,
	ownership tableCatalogOwnership,
) error {
	if db.op.IsSnapOp() {
		return moerr.NewInternalErrorNoCtx("create table in snapshot transaction")
	}
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	txn := db.getTxn()
	m, err := txn.workspaceAllocation()
	if err != nil {
		return err
	}

	// 1. inspect and **modify** defs, and construct columns
	cols, err := catalog.GenColumnsFromDefs(accountId, name, db.databaseName, tableId, db.databaseId, defs)
	if err != nil {
		return err
	}
	tbl := new(txnTable)
	tbl.eng = txn.engine

	{ // prepare table information
		// 2.1 prepare basic table information
		tbl.db = db
		tbl.tableName = name
		tbl.tableId = tableId
		tbl.logicalId = logicalId
		tbl.accountId = accountId
		tbl.owner = ownership.owner
		tbl.extraInfo = extra
		if tbl.extraInfo == nil {
			tbl.extraInfo = &api.SchemaExtra{}
		}

		for _, def := range defs {
			switch defVal := def.(type) {
			case *engine.PropertiesDef:
				for _, property := range defVal.Properties {
					if property.ValueFactory != nil {
						property.Value = property.ValueFactory()
					}

					switch strings.ToLower(property.Key) {
					case catalog.SystemRelAttr_Comment:
						tbl.comment = property.Value
					case catalog.SystemRelAttr_Kind:
						tbl.relKind = property.Value
					case catalog.SystemRelAttr_CreateSQL:
						tbl.createSql = property.Value
					case catalog.PropSchemaExtra:
						if extra == nil {
							// Save current FromPublication value before overwriting
							fromPub := tbl.extraInfo.FromPublication
							tbl.extraInfo = api.MustUnmarshalTblExtra([]byte(property.Value))
							// Restore FromPublication if it was set (in case PropFromPublication was processed first)
							if fromPub {
								tbl.extraInfo.FromPublication = true
							}
						}
					case catalog.PropFromPublication:
						// Store from_publication flag in extraInfo for TN to read
						if strings.ToLower(property.Value) == "true" {
							tbl.extraInfo.FromPublication = true
						}
					default:
					}
				}
			case *engine.ViewDef:
				tbl.viewdef = defVal.View
			case *engine.CommentDef:
				tbl.comment = defVal.Comment
			case *engine.PartitionDef:
				tbl.partitioned = defVal.Partitioned
				tbl.partition = defVal.Partition
			case *engine.ConstraintDef:
				tbl.constraint, err = defVal.MarshalBinary()
				if err != nil {
					return err
				}
			case *engine.VersionDef:
				tbl.version = defVal.Version
			}
		}
		tbl.extraInfo.NextColSeqnum = max(tbl.extraInfo.NextColSeqnum, uint32(len(cols)-1))
		// The explicit extra belongs to an internal same-ID catalog rewrite.
		// A private COPY is renamed this way before its first commit too.
		if extra == nil {
			tbl.extraInfo.CopyColumnOrigins = nil
			if origins := api.CopyColumnOriginsForTable(ctx, db.databaseName, name, tableId, logicalId); len(origins) != 0 {
				tbl.extraInfo.CopyColumnOrigins = physicalCopyColumnOrigins(tableId, cols, origins)
			}
		} else if extra.GetCopyColumnOrigins().GetPhysicalId() != tableId {
			tbl.extraInfo.CopyColumnOrigins = nil
		}
		if tbl.extraInfo.BlockMaxRows == 0 {
			tbl.extraInfo.BlockMaxRows = options.DefaultBlockMaxRows
		}
		if tbl.extraInfo.ObjectMaxBlocks == 0 {
			tbl.extraInfo.ObjectMaxBlocks = uint32(options.DefaultBlocksPerObject)
		}
		// 2.2 prepare columns related information
		tbl.primaryIdx = -1
		tbl.primarySeqnum = -1
		for i, col := range cols {
			if col.Name != catalog.Row_ID {
				tbl.extraInfo.NextColSeqnum = max(tbl.extraInfo.NextColSeqnum, uint32(col.Seqnum)+1)
			}
			if col.ConstraintType == catalog.SystemColPKConstraint {
				tbl.primaryIdx = i
				tbl.primarySeqnum = int(col.Seqnum)
			}
		}

		// 2.3 prepare holistic table def
		tbl.defs = defs
		tbl.GetTableDef(ctx) // generate tbl.tableDef
	}

	var packer *types.Packer
	put := db.getEng().packerPool.Get(&packer)
	defer put.Put()
	var compositePk []byte // The logical-ID index keeps its own stable key.
	var tableBatch *batch.Batch
	defer func() {
		if tableBatch != nil {
			tableBatch.Clean(m)
		}
	}()
	{ // 3. Write create table batch, update tbl.rowiod

		db := tbl.db
		if features.IsPartition(tbl.extraInfo.FeatureFlag) {
			tbl.relKind = catalog.SystemPartitionRel
		}
		arg := catalog.Table{
			AccountId:     accountId,
			UserId:        ownership.creator,
			RoleId:        ownership.owner,
			CreatedTime:   ownership.createdTime,
			DatabaseId:    db.databaseId,
			DatabaseName:  db.databaseName,
			TableName:     tbl.tableName,
			TableId:       tbl.tableId,
			Kind:          tbl.relKind,
			Comment:       tbl.comment,
			CreateSql:     tbl.createSql,
			Partitioned:   tbl.partitioned,
			PartitionInfo: tbl.partition,
			Viewdef:       tbl.viewdef,
			Constraint:    tbl.constraint,
			Version:       tbl.version,
			ExtraInfo:     api.MustMarshalTblExtra(tbl.extraInfo),
			LogicalId:     logicalId,
		}
		bat, err := catalog.GenCreateTableTuple(arg, m, packer)
		if err != nil {
			return err
		}
		// The generated tuple is already charged to the workspace.
		// The logical-ID index still needs its own stable key bytes.
		compositePk = bytes.Clone(bat.Vecs[catalog.MO_TABLES_CPKEY_IDX].GetBytesAt(0))

		tableBatch = bat
	}

	{ // 4. Write create column batch
		// NOTE: mo_columns entry must immediately follow mo_tables entry for TN's ParseEntryList to work correctly.
		// The logical_id index entry is written after mo_columns to maintain this ordering.
		bat, err := catalog.GenCreateColumnTuples(cols, m, packer)
		if err != nil {
			return err
		}
		note := noteForCreate(tbl.tableId, tbl.tableName)
		if useAlterNote {
			note = noteForAlterIns(tbl.tableId, tbl.tableName)
		}
		// The group consumes both batches, including on error. No other
		// table's rows may split this pair in TN's CREATE protocol.
		ownedTable := tableBatch
		tableBatch = nil
		if err = txn.adoptCatalogCreate(note, ownedTable, bat); err != nil {
			return err
		}
	}

	{ // 5. Write logical_id index entry (after mo_columns to maintain entry ordering for TN)
		if err = db.syncLogicalIdIndexInsert(ctx, logicalId, compositePk, replaceLogicalIdIndex); err != nil {
			return err
		}
	}

	// 6. handle map cache
	key := genTableKey(accountId, name, db.databaseId, db.databaseName)
	txn.tableOps.addCreateTable(key, txn.statementID, tbl)
	return nil
}

func (db *txnDatabase) loadTableFromStorage(
	ctx context.Context,
	accountID uint32,
	name string,
) (tableitem *cache.TableItem, err error) {
	now := time.Now()
	defer func() {
		if time.Since(now) > time.Second {
			logutil.Info("FIND_TABLE slow loadTableFromStorage",
				zap.Duration("cost", time.Since(now)),
				zap.String("table", name),
				zap.Uint32("accountID", accountID),
				zap.String("database", db.databaseName),
				zap.Uint64("databaseId", db.databaseId),
				zap.Error(err))
		}
	}()
	var (
		ts    = types.TimestampToTS(db.op.SnapshotTS())
		tblid uint64
	)
	// query table
	{
		tblSql := fmt.Sprintf(catalog.MoTablesAllQueryFormat, accountID, sqlquote.String(db.databaseName), sqlquote.String(name))
		var res executor.Result
		res, err = execReadSql(ctx, db.op, tblSql, true)
		if err != nil {
			return
		}
		defer res.Close()
		if len(res.Batches) != 1 {
			return
		}
		if row := res.Batches[0].RowCount(); row != 1 {
			panic(fmt.Sprintf("FIND_TABLE loadTableFromStorage failed: table result row cnt: %v, sql : %s", row, tblSql))
		}
		bat := res.Batches[0]

		if err := fillTsVecForSysTableQueryBatch(bat, ts, res.Mp); err != nil {
			return nil, err
		}
		ids := vector.MustFixedColWithTypeCheck[uint64](bat.GetVector(catalog.MO_TABLES_REL_ID_IDX + cache.MO_OFF))
		tblid = ids[0]
		cache.ParseTablesBatchAnd(bat, func(ti *cache.TableItem) {
			tableitem = ti
		})
	}

	{
		// fresh columns
		colSql := fmt.Sprintf(catalog.MoColumnsAllQueryFormat, accountID, sqlquote.String(db.databaseName), sqlquote.String(name), tblid)
		var res executor.Result
		res, err = execReadSql(ctx, db.op, colSql, true)
		if err != nil {
			return
		}
		defer res.Close()
		if len(res.Batches) == 0 {
			err = moerr.NewParseErrorf(ctx, "FIND_TABLE columns of table %q does not exist, cnt: %v, sql:%v", name, len(res.Batches), colSql)
			return
		}
		bat := res.Batches[0]
		for _, b := range res.Batches[1:] {
			bat, err = bat.Append(ctx, res.Mp, b)
			if err != nil {
				return
			}
		}
		if err := fillTsVecForSysTableQueryBatch(bat, ts, res.Mp); err != nil {
			return nil, err
		}
		cache.ParseColumnsBatchAnd(bat, func(m map[cache.TableItemKey]cache.Columns) {
			if len(m) != 1 {
				panic(fmt.Sprintf("FIND_TABLE loadTableFromStorage failed: columns touch %d tables", len(m)))
			}
			for _, v := range m {
				cache.InitTableItemWithColumns(tableitem, v)
			}
		})
	}
	return tableitem, nil
}

func (db *txnDatabase) getTableItem(
	ctx context.Context,
	accountID uint32,
	name string,
	engine *Engine,
) (*cache.TableItem, error) {
	item := cache.TableItem{
		Name:       name,
		DatabaseId: db.databaseId,
		AccountId:  accountID,
		Ts:         db.op.SnapshotTS(),
	}
	var c *cache.CatalogCache
	var pin cache.AccountPin
	var err error
	if db.databaseId == catalog.MO_CATALOG_ID && catalog.IsSystemTableByName(name) {
		// These are always in the cache, and loading an account reads them.
		c = engine.GetLatestCatalogCache()
	} else if c, pin, err = engine.acquireCatalog(ctx, accountID); err != nil {
		return nil, err
	}
	defer pin.Release()
	complete, err := c.EnsureTable(ctx, pin,
		cache.TableName{DatabaseID: db.databaseId, Database: db.databaseName, Table: name}, item.Ts)
	if err != nil {
		return nil, err
	}
	ok, err := c.GetTableWithSchema(ctx, &item)
	if err != nil {
		return nil, err
	}
	if !ok {
		// A session-owned definition may have committed after this data snapshot.
		// Only the schema is made visible; txn row/object timestamps stay unchanged.
		if defines.IsTempTableName(name) {
			latest := cache.TableItem{
				Name: name, DatabaseId: db.databaseId, DatabaseName: db.databaseName,
				AccountId: accountID, Ts: types.MaxTs().ToTimestamp(),
			}
			found, err := c.GetTableWithSchema(ctx, &latest)
			if err != nil {
				return nil, err
			}
			if found && isSessionTemporaryCatalogItem(
				c, &latest, accountID, db.databaseId, db.databaseName,
			) {
				return &latest, nil
			}
		}
		var tableitem *cache.TableItem
		if !complete {
			v2.CatalogCacheReadStorageCounter.Inc()
			logutil.Info("FIND_TABLE loadTableFromStorage", zap.String("table", name), zap.Uint32("accountID", accountID), zap.String("txn", db.op.Txn().DebugString()), zap.String("cacheTS", c.GetStartTS().ToString()))
			if tableitem, err = db.loadTableFromStorage(ctx, accountID, name); err != nil {
				return nil, err
			}
		}
		if tableitem == nil {
			return nil, nil
		}
		return tableitem, nil
	}
	return &item, nil
}

// syncLogicalIdIndexInsert synchronizes the logical_id index table for INSERT/UPDATE operations
func (db *txnDatabase) syncLogicalIdIndexInsert(
	ctx context.Context,
	logicalId uint64,
	compositePk []byte,
	replaceLogicalIdIndex bool,
) error {
	txn := db.getTxn()
	m, err := txn.workspaceAllocation()
	if err != nil {
		return err
	}

	// A metadata recreation preserves the logical ID, so replace the index row
	// that deleteTable(forAlter=true) deliberately kept.
	if replaceLogicalIdIndex {
		if err := db.syncLogicalIdIndexDelete(ctx, logicalId); err != nil {
			return err
		}
	}

	// Generate and execute INSERT batch for index table
	bat, err := catalog.GenLogicalIdIndexInsertBatch(logicalId, compositePk, m)
	if err != nil {
		return err
	}
	note := fmt.Sprintf("sync logical_id index insert %d", logicalId)
	return txn.adoptCatalogInsert(note, catalog.MO_TABLES_LOGICAL_ID_INDEX_ID, catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME, bat, catalog.LogicalIdIndexInsertAttrs)
}

// syncLogicalIdIndexDelete synchronizes the logical_id index table for DELETE operations
func (db *txnDatabase) syncLogicalIdIndexDelete(
	ctx context.Context,
	logicalId uint64,
) error {
	txn := db.getTxn()
	m := txn.proc.Mp()

	// Query the rowid from index table
	sql := fmt.Sprintf(catalog.LogicalIdIndexRowidQueryFormat,
		catalog.MO_CATALOG, catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME,
		catalog.IndexTableIndexColName, logicalId)

	res, err := execReadSql(ctx, db.op, sql, true)
	if err != nil {
		logutil.Infof("LIDX-DEBUG syncLogicalIdIndexDelete query error: logicalId=%d, err=%v", logicalId, err)
		return err
	}
	defer res.Close()

	if len(res.Batches) == 0 || res.Batches[0].Vecs[0].Length() == 0 {
		return nil
	}

	rowid := vector.GetFixedAtNoTypeCheck[types.Rowid](res.Batches[0].Vecs[0], 0)

	// Generate DELETE batch for index table
	bat, err := catalog.GenLogicalIdIndexDeleteBatch(rowid, logicalId, m)
	if err != nil {
		return err
	}
	// WriteBatch copies the rows into the workspace; the batch stays ours.
	defer bat.Clean(m)

	// Use deleteBatch to filter out rows that were created in this txn (same pattern as deleteTable)
	bat, err = txn.deleteBatch(bat, catalog.MO_CATALOG_ID, catalog.MO_TABLES_LOGICAL_ID_INDEX_ID, txn.proc.Mp())
	if err != nil {
		return err
	}
	if bat.RowCount() > 0 {
		note := fmt.Sprintf("sync logical_id index delete %d", logicalId)
		if _, err = txn.WriteBatch(
			DELETE, note, catalog.System_Account, catalog.MO_CATALOG_ID, catalog.MO_TABLES_LOGICAL_ID_INDEX_ID,
			catalog.MO_CATALOG, catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME, bat, catalog.LogicalIdIndexDeleteAttrs, txn.tnStores[0]); err != nil {
			return err
		}
	}
	return nil
}
