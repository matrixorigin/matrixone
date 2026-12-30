// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package txnimpl

import (
	"context"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"go.uber.org/zap"
)

type txnDB struct {
	store       *txnStore
	tables      map[uint64]*txnTable
	mu          sync.RWMutex
	entry       *catalog.DBEntry
	createEntry txnif.TxnEntry
	dropEntry   txnif.TxnEntry
	idx         int
}

func newTxnDB(store *txnStore, entry *catalog.DBEntry) *txnDB {
	db := &txnDB{
		store:  store,
		tables: make(map[uint64]*txnTable),
		entry:  entry,
	}
	return db
}

func (db *txnDB) SetCreateEntry(e txnif.TxnEntry) (err error) {
	if db.createEntry != nil {
		panic("logic error")
	}
	if err = db.store.IncreateWriteCnt("set create entry"); err != nil {
		return
	}
	db.store.txn.GetMemo().AddCatalogChange()
	db.createEntry = e
	return
}

func (db *txnDB) SetDropEntry(e txnif.TxnEntry) (err error) {
	if db.dropEntry != nil {
		panic("logic error")
	}
	if err = db.store.IncreateWriteCnt("set drop entry"); err != nil {
		return
	}
	db.store.txn.GetMemo().AddCatalogChange()
	db.dropEntry = e
	return nil
}

func (db *txnDB) LogTxnEntry(tableId uint64, entry txnif.TxnEntry, readedObjects, readedTombstone []*model.ID) (err error) {
	table, err := db.getOrSetTable(tableId)
	if err != nil {
		return
	}
	return table.LogTxnEntry(entry, readedObjects, readedTombstone)
}

func (db *txnDB) Close() error {
	var err error
	for id, table := range db.tables {
		closeErr := table.Close()
		err = combineTxnLifecycleErrors(err, closeErr)
		if closeErr == nil {
			delete(db.tables, id)
		}
	}
	db.createEntry = nil
	db.dropEntry = nil
	if len(db.tables) != 0 {
		return err
	}
	db.tables = nil
	return err
}

func (db *txnDB) BatchDedup(id uint64, pk *vector.Vector) (err error) {
	table, err := db.getOrSetTable(id)
	if err != nil {
		return err
	}
	if table.IsDeleted() {
		return moerr.NewNotFoundNoCtx()
	}

	return table.DoBatchDedup(pk)
}

func (db *txnDB) Append(ctx context.Context, id uint64, bat *batch.BatchWithDeletes) error {
	table, err := db.getOrSetTable(id)
	if err != nil {
		return err
	}
	if table.IsDeleted() {
		return moerr.NewNotFoundNoCtx()
	}
	return table.Append(ctx, bat)
}

func (db *txnDB) AddDataFiles(
	ctx context.Context,
	tid uint64,
	stats *vector.Vector) error {
	table, err := db.getOrSetTable(tid)
	if err != nil {
		return err
	}
	if table.IsDeleted() {
		return moerr.NewNotFoundNoCtx()
	}
	return table.AddDataFiles(ctx, stats)
}

func (db *txnDB) RangeDelete(
	id *model.ID, start, end uint32,
	pkVec *vector.Vector, dt handle.DeleteType,
) (err error) {
	table, err := db.getOrSetTable(id.TableID)
	if err != nil {
		return err
	}
	if table.IsDeleted() {
		return moerr.NewNotFoundNoCtx()
	}
	return table.RangeDelete(id, start, end, pkVec, dt)
}

func (db *txnDB) DeleteByPhyAddrKeys(
	id *model.ID, rowIDVec *vector.Vector,
	pkVec *vector.Vector, dt handle.DeleteType,
) (err error) {
	table, err := db.getOrSetTable(id.TableID)
	if err != nil {
		return err
	}
	if table.IsDeleted() {
		return moerr.NewNotFoundNoCtx()
	}
	return table.DeleteByPhyAddrKeys(rowIDVec, pkVec, dt)
}

func (db *txnDB) AddPersistedTombstoneFile(
	id *model.ID,
	stats objectio.ObjectStats,
) (ok bool, err error) {
	table, err := db.getOrSetTable(id.TableID)
	if err != nil {
		return
	}
	if table.IsDeleted() {
		return false, moerr.NewNotFoundNoCtx()
	}
	return table.AddPersistedTombstoneFile(id, stats)
}

func (db *txnDB) GetByFilter(ctx context.Context, tid uint64, filter *handle.Filter) (id *model.ID, offset uint32, err error) {
	table, err := db.getOrSetTable(tid)
	if err != nil {
		return
	}
	if table.IsDeleted() {
		err = moerr.NewNotFoundNoCtx()
		return
	}
	return table.GetByFilter(ctx, filter)
}

func (db *txnDB) GetValue(id *model.ID, row uint32, colIdx uint16, skipCheckDelete bool) (v any, isNull bool, err error) {
	table, err := db.getOrSetTable(id.TableID)
	if err != nil {
		return
	}
	if table.IsDeleted() {
		err = moerr.NewNotFoundNoCtx()
		return
	}
	return table.GetValue(context.Background(), id, row, colIdx, skipCheckDelete)
}

func (db *txnDB) CreateRelation(def any) (relation handle.Relation, err error) {
	if err = db.store.WantWrite("CreateRelation"); err != nil {
		return
	}
	schema := def.(*catalog.Schema)
	var factory catalog.TableDataFactory
	if db.store.catalog.DataFactory != nil {
		factory = db.store.catalog.DataFactory.MakeTableFactory()
	}
	meta, err := db.entry.CreateTableEntry(schema, db.store.txn, factory)
	if err != nil {
		return
	}
	table, err := db.getOrSetTable(meta.GetID())
	if err != nil {
		return
	}
	relation = newRelation(table)
	err = table.SetCreateEntry(meta)
	return
}

func (db *txnDB) CreateRelationWithTableId(tableId uint64, def any) (relation handle.Relation, err error) {
	if err = db.store.WantWrite("CreateRelationWithTableId"); err != nil {
		return
	}
	schema := def.(*catalog.Schema)
	var factory catalog.TableDataFactory
	if db.store.catalog.DataFactory != nil {
		factory = db.store.catalog.DataFactory.MakeTableFactory()
	}
	meta, err := db.entry.CreateTableEntryWithTableId(schema, db.store.txn, factory, tableId)
	if err != nil {
		return
	}
	table, err := db.getOrSetTable(meta.GetID())
	if err != nil {
		return
	}
	relation = newRelation(table)
	err = table.SetCreateEntry(meta)
	return
}

func (db *txnDB) DropRelationByName(name string) (relation handle.Relation, err error) {
	hasNewTxnEntry, meta, err := db.entry.DropTableEntry(name, db.store.txn)
	if err != nil {
		return nil, err
	}
	table, err := db.getOrSetTable(meta.GetID())
	if err != nil {
		return nil, err
	}
	relation = newRelation(table)
	if hasNewTxnEntry {
		err = table.SetDropEntry(meta)
	}
	return
}

func (db *txnDB) DropRelationByID(id uint64) (relation handle.Relation, err error) {
	hasNewTxnEntry, meta, err := db.entry.DropTableEntryByID(id, db.store.txn)
	if err != nil {
		return nil, err
	}
	table, err := db.getOrSetTable(meta.GetID())
	if err != nil {
		return nil, err
	}
	relation = newRelation(table)
	if hasNewTxnEntry {
		err = table.SetDropEntry(meta)
	}
	return
}

func (db *txnDB) UnsafeGetRelation(id uint64) (relation handle.Relation, err error) {
	meta, err := db.entry.GetTableEntryByID(id)
	if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		meta, err = db.store.openTable(db.entry, id, "")
	}
	if err != nil {
		return
	}
	table, err := db.getOrSetTable(meta.GetID())
	if err != nil {
		return
	}
	relation = newRelation(table)
	return
}

func (db *txnDB) GetRelationByName(name string) (relation handle.Relation, err error) {
	meta, err := db.entry.TxnGetTableEntryByName(name, db.store.txn)
	if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		if _, err = db.store.openTable(db.entry, 0, name); err == nil {
			meta, err = db.entry.TxnGetTableEntryByName(name, db.store.txn)
		}
	}
	if err != nil {
		return
	}
	table, err := db.getOrSetTable(meta.GetID())
	if err != nil {
		return
	}
	relation = newRelation(table)
	return
}

func (db *txnDB) GetRelationByID(id uint64) (relation handle.Relation, err error) {
	meta, err := db.entry.TxnGetTableEntryByID(id, db.store.txn)
	if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		if _, err = db.store.openTable(db.entry, id, ""); err == nil {
			meta, err = db.entry.TxnGetTableEntryByID(id, db.store.txn)
		}
	}
	if err != nil {
		return
	}
	table, err := db.getOrSetTable(meta.GetID())
	if err != nil {
		return
	}
	relation = newRelation(table)
	return
}

func (db *txnDB) GetObject(id *model.ID, isTombstone bool) (obj handle.Object, err error) {
	var table *txnTable
	if table, err = db.getOrSetTable(id.TableID); err != nil {
		return
	}
	return table.GetObject(id.ObjectID(), isTombstone)
}

func (db *txnDB) CreateObject(tid uint64, isTombstone bool) (obj handle.Object, err error) {
	if err = db.store.WantWrite("CreateObject"); err != nil {
		return
	}
	var table *txnTable
	if table, err = db.getOrSetTable(tid); err != nil {
		return
	}
	return table.CreateObject(isTombstone)
}

func validateCreateObjectOpt(opt *objectio.CreateObjOpt) error {
	if opt == nil {
		return moerr.NewInvalidInputNoCtx("CreateObjectWithOpt requires non-nil options")
	}
	if opt.Stats == nil {
		return moerr.NewInvalidInputNoCtx("CreateObjectWithOpt requires object stats")
	}
	return nil
}

func (db *txnDB) CreateObjectWithOpt(tid uint64, opt *objectio.CreateObjOpt, isTombstone bool) (obj handle.Object, err error) {
	if err = validateCreateObjectOpt(opt); err != nil {
		return
	}
	if err = db.store.WantWrite("CreateObjectWithOpt"); err != nil {
		return
	}
	var table *txnTable
	if table, err = db.getOrSetTable(tid); err != nil {
		return
	}
	opt.WithIsTombstone(isTombstone)
	return table.CreateObjectWithOpt(opt)
}

func (db *txnDB) CreateNonAppendableObject(tid uint64, opt *objectio.CreateObjOpt, isTombstone bool) (obj handle.Object, err error) {
	if err = db.store.WantWrite("CreateNonAppendableObject"); err != nil {
		return
	}
	var table *txnTable
	if table, err = db.getOrSetTable(tid); err != nil {
		return
	}
	opt.WithIsTombstone(isTombstone)
	return table.CreateNonAppendableObject(opt)
}

func (db *txnDB) UpdateObjectStats(id *model.ID, stats *objectio.ObjectStats, isTombstone bool) error {
	table, err := db.getOrSetTable(id.TableID)
	if err != nil {
		return err
	}
	table.UpdateObjectStats(id, stats, isTombstone)
	return nil
}
func (db *txnDB) getOrSetTable(id uint64) (table *txnTable, err error) {
	db.mu.RLock()
	table = db.tables[id]
	db.mu.RUnlock()
	if table != nil {
		return
	}
	var entry *catalog.TableEntry
	if entry, err = db.store.pinTable(db.entry, id); err != nil {
		return
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	table = db.tables[id]
	if table != nil {
		return
	}
	if db.store.warChecker == nil {
		db.store.warChecker = newWarChecker(db.store.txn, db.store.catalog)
	}
	table, err = newTxnTable(db.store, entry)
	if err != nil {
		return
	}
	table.idx = len(db.tables)
	db.tables[id] = table
	return
}

func (db *txnDB) SoftDeleteObject(id *model.ID, isTombstone bool) (err error) {
	var table *txnTable
	if table, err = db.getOrSetTable(id.TableID); err != nil {
		return
	}
	return table.SoftDeleteObject(id.ObjectID(), isTombstone)
}

func (db *txnDB) SoftDeleteObjectByCN(id *model.ID, isTombstone bool) (err error) {
	var table *txnTable
	if table, err = db.getOrSetTable(id.TableID); err != nil {
		return
	}
	return table.SoftDeleteObjectByCN(id.ObjectID(), isTombstone)
}
func (db *txnDB) NeedRollback() bool {
	return db.createEntry != nil && db.dropEntry != nil
}
func (db *txnDB) ApplyRollback() (err error) {
	// PrepareRollback has already removed the database MVCC node. Applying it
	// again can dereference a detached node when WAL rejects a prepared txn.
	for _, table := range db.tables {
		err = combineTxnLifecycleErrors(err, table.ApplyRollback())
	}
	return
}

func (db *txnDB) ApplyRollbackPendingAppends() (err error) {
	for _, table := range db.tables {
		err = combineTxnLifecycleErrors(err, table.ApplyRollbackPendingAppends())
	}
	return
}

func (db *txnDB) WaitWal() (err error) {
	for _, table := range db.tables {
		table.WaitSynced()
	}
	return
}

func (db *txnDB) ApplyCommit() (err error) {
	now := time.Now()
	if db.createEntry != nil {
		if err = db.createEntry.ApplyCommit(db.store.txn.GetID()); err != nil {
			return
		}
	}
	for _, table := range db.tables {
		if err = table.ApplyCommit(); err != nil {
			break
		}
	}
	if db.dropEntry != nil {
		if err = db.dropEntry.ApplyCommit(db.store.txn.GetID()); err != nil {
			return
		}
	}
	logutil.DoIfDebugEnabled(func() {
		logutil.Debugf("Txn-%X ApplyCommit Takes %s", db.store.txn.GetID(), time.Since(now))
	})
	return
}

func (db *txnDB) Freeze(ctx context.Context) (err error) {
	for _, table := range db.tables {
		if table.NeedRollback() {
			if err = table.PrepareRollback(); err != nil {
				return
			}
			delete(db.tables, table.GetID())
		}
	}
	nowTS := db.store.rt.Now()
	for _, table := range db.tables {
		if err = table.PrePreareTransfer(
			ctx, txnif.FreezePhase, nowTS,
		); err != nil {
			return
		}
	}

	dedupType := db.store.txn.GetDedupType()
	if dedupType.SkipTargetOldCommitted() {
		now := time.Now()
		for _, table := range db.tables {
			if err = table.PrePrepareDedup(
				ctx, false, txnif.FreezePhase, nowTS,
			); err != nil {
				return
			}
			if err = table.PrePrepareDedup(
				ctx, true, txnif.FreezePhase, nowTS,
			); err != nil {
				return
			}
		}
		v2.TxnTNAppendDeduplicateDurationHistogram.Observe(time.Since(now).Seconds())
	}
	for _, table := range db.tables {
		if err = table.FreezeAppend(ctx); err != nil {
			return err
		}
	}
	return
}

func (db *txnDB) approxSize() int {
	size := 0
	for _, tbl := range db.tables {
		size += tbl.approxSize()
	}
	return size
}

func (db *txnDB) PrePrepare(ctx context.Context) (err error) {
	for _, table := range db.tables {
		if err = table.PrePreareTransfer(
			ctx,
			txnif.PrePreparePhase,
			table.store.rt.Now(),
		); err != nil {
			return
		}
		if err = table.ReapplyTransferredTombstones(); err != nil {
			return
		}
	}

	now := time.Now()
	nowTS := db.store.rt.Now()
	for _, table := range db.tables {
		if err = table.PrePrepareDedup(ctx, true, txnif.PrePreparePhase, nowTS); err != nil {
			return
		}
		if err = table.PrePrepareDedup(ctx, false, txnif.PrePreparePhase, nowTS); err != nil {
			return
		}
	}
	duration := time.Since(now)
	v2.TxnTNPrePrepareDeduplicateDurationHistogram.Observe(duration.Seconds())

	if duration > time.Millisecond*500 {
		logutil.Info(
			"SLOW-LOG-PrePrepareDedup",
			zap.String("txn", db.store.txn.String()),
			zap.Duration("duration", duration),
		)
	}

	for _, table := range db.tables {
		if err = table.PrePrepare(ctx); err != nil {
			return
		}
	}
	return
}

func (db *txnDB) PrepareCommit() (err error) {
	now := time.Now()
	if db.createEntry != nil {
		if err = db.createEntry.PrepareCommit(); err != nil {
			return
		}
	}
	for _, table := range db.tables {
		if err = table.PrepareCommit(); err != nil {
			break
		}
	}
	if db.dropEntry != nil {
		if err = db.dropEntry.PrepareCommit(); err != nil {
			return
		}
	}

	logutil.DoIfDebugEnabled(func() {
		logutil.Debugf("Txn-%X PrepareCommit Takes %s", db.store.txn.GetID(), time.Since(now))
	})

	return
}

func (db *txnDB) PreApplyCommit() (err error) {
	for _, table := range db.tables {
		// table.ApplyAppend()
		if err = table.PreApplyCommit(); err != nil {
			return
		}
	}
	return
}

func (db *txnDB) CollectCmd(cmdMgr *commandManager) (err error) {
	if db.createEntry != nil {
		csn := cmdMgr.GetCSN()
		entry := db.createEntry
		cmd, err := entry.MakeCommand(csn)
		if err != nil {
			panic(err)
		}
		cmdMgr.AddCmd(cmd)
	}
	tables := make([]*txnTable, len(db.tables))
	for _, table := range db.tables {
		tables[table.idx] = table
	}
	for _, table := range tables {
		if err = table.CollectCmd(cmdMgr); err != nil {
			return
		}
	}
	if db.dropEntry != nil {
		csn := cmdMgr.GetCSN()
		cmd, err := db.dropEntry.MakeCommand(csn)
		if err != nil {
			panic(err)
		}
		cmdMgr.AddCmd(cmd)
	}
	return
}

func (db *txnDB) AddTxnEntry(entry txnif.TxnEntry) {
	// TODO
}

func (db *txnDB) PrepareRollback() error {
	var err error
	if db.createEntry != nil {
		err = combineTxnLifecycleErrors(err, db.createEntry.PrepareRollback())
	}
	for _, table := range db.tables {
		err = combineTxnLifecycleErrors(err, table.PrepareRollback())
	}
	if db.dropEntry != nil {
		err = combineTxnLifecycleErrors(err, db.dropEntry.PrepareRollback())
	}

	return err
}

func (db *txnDB) CleanUp() {
	for _, tbl := range db.tables {
		tbl.CleanUp()
	}
}

func (db *txnDB) FillInWorkspaceDeletes(id *model.ID, deletes **nulls.Nulls, deleteStartOffset uint64) error {
	table, err := db.getOrSetTable(id.TableID)
	if err != nil {
		return err
	}
	return table.FillInWorkspaceDeletes(id.BlockID, deletes, deleteStartOffset)
}
