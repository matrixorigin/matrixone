// Copyright 2021 Matrix Origin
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

package txnimpl

import (
	"context"
	"fmt"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/moprobe"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/entry"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/wal"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"

	"go.uber.org/zap"
)

var (
	_tracerPool = sync.Pool{
		New: func() any {
			return &txnTracer{}
		},
	}
)

const (
	MaxWalSize = 70 * mpool.MB
)

func getTracer() *txnTracer {
	return _tracerPool.Get().(*txnTracer)
}

func putTracer(tracer *txnTracer) {
	tracer.task = nil
	tracer.state = 0
	_tracerPool.Put(tracer)
}

type txnTracer struct {
	state uint8
	task  *trace.Task
	stamp time.Time
}

func (tracer *txnTracer) Trigger(state uint8) {
	switch state {
	case 0: // start preparing wait
		_, tracer.task = trace.NewTask(context.Background(), "1-PreparingWait")
		tracer.stamp = time.Now()
		tracer.state = 0

	case 1: // end preparing wait and start preparing
		if tracer.task != nil && tracer.state == 0 {
			tracer.task.End()
			v2.TxnPreparingWaitDurationHistogram.Observe(time.Since(tracer.stamp).Seconds())
		}
		_, tracer.task = trace.NewTask(context.Background(), "2-Preparing")
		tracer.stamp = time.Now()
		tracer.state = 1

	case 2: // end preparing and start prepare wal wait
		if tracer.task != nil && tracer.state == 1 {
			tracer.task.End()
			v2.TxnPreparingDurationHistogram.Observe(time.Since(tracer.stamp).Seconds())
		}
		_, tracer.task = trace.NewTask(context.Background(), "3-PrepareWalWait")
		tracer.stamp = time.Now()
		tracer.state = 2

	case 3: // end prepare wal wait and start prepare wal
		if tracer.task != nil && tracer.state == 2 {
			tracer.task.End()
			v2.TxnPrepareWalWaitDurationHistogram.Observe(time.Since(tracer.stamp).Seconds())
		}
		_, tracer.task = trace.NewTask(context.Background(), "4-PrepareWal")
		tracer.stamp = time.Now()
		tracer.state = 3

	case 4: // end prepare wal and start prepared wait
		if tracer.task != nil && tracer.state == 3 {
			tracer.task.End()
			v2.TxnPrepareWalDurationHistogram.Observe(time.Since(tracer.stamp).Seconds())
		}
		_, tracer.task = trace.NewTask(context.Background(), "5-PreparedWait")
		tracer.stamp = time.Now()
		tracer.state = 4

	case 5: // end prepared wait and start prepared
		if tracer.task != nil && tracer.state == 4 {
			tracer.task.End()
			v2.TxnPreparedWaitDurationHistogram.Observe(time.Since(tracer.stamp).Seconds())
		}
		_, tracer.task = trace.NewTask(context.Background(), "6-Prepared")
		tracer.stamp = time.Now()
		tracer.state = 5
	}
}

func (tracer *txnTracer) Stop() {
	if tracer.task != nil && tracer.state == 5 {
		tracer.task.End()
		v2.TxnPreparedDurationHistogram.Observe(time.Since(tracer.stamp).Seconds())
	}
	tracer.task = nil
	tracer.state = 0
}

type txnStore struct {
	ctx context.Context
	txnbase.NoopTxnStore
	mu         sync.RWMutex
	rt         *dbutils.Runtime
	dbs        map[uint64]*txnDB
	driver     wal.Store
	txn        txnif.AsyncTxn
	catalog    *catalog.Catalog
	cmdMgr     *commandManager
	logs       []entry.Entry
	warChecker *warChecker
	writeOps   atomic.Uint32
	tracer     *txnTracer

	transferredTombstoneCleanupDeadline time.Time

	isOffline bool

	// pinned has the tables and databases that stay in the catalog until ReleaseTables.
	pinned []interface{ Unpin() }

	wait struct {
		tailCollect sync.WaitGroup
		cmdMarshal  sync.WaitGroup
	}
}

func (store *txnStore) adoptTransferredTombstoneCleanupDeadline(deadline time.Time) time.Time {
	if deadline.IsZero() {
		deadline = time.Now().Add(transferredTombstoneCleanupTimeout)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.transferredTombstoneCleanupDeadline.IsZero() ||
		deadline.Before(store.transferredTombstoneCleanupDeadline) {
		store.transferredTombstoneCleanupDeadline = deadline
	}
	return store.transferredTombstoneCleanupDeadline
}

var TxnStoreFactory = func(
	ctx context.Context,
	catalog *catalog.Catalog,
	driver wal.Store,
	rt *dbutils.Runtime,
) txnbase.TxnStoreFactory {
	return func() txnif.TxnStore {
		isOffline := false
		return newStore(ctx, catalog, driver, rt, isOffline)
	}
}

func newStore(
	ctx context.Context,
	catalog *catalog.Catalog,
	driver wal.Store,
	rt *dbutils.Runtime,
	isOffline bool,
) *txnStore {
	return &txnStore{
		ctx:       ctx,
		rt:        rt,
		dbs:       make(map[uint64]*txnDB),
		catalog:   catalog,
		cmdMgr:    newCommandManager(driver),
		driver:    driver,
		isOffline: isOffline,
		logs:      make([]entry.Entry, 0),
	}
}

func (store *txnStore) StartTrace() {
	if store.IsReadonly() || store.IsHeartbeat() {
		return
	}
	store.tracer = getTracer()
	store.tracer.Trigger(txnif.TraceStart)
}

func (store *txnStore) EndTrace() {
	if store.tracer == nil {
		return
	}
	tracer := store.tracer
	store.tracer = nil
	tracer.Stop()
	putTracer(tracer)
}

func (store *txnStore) TriggerTrace(state uint8) {
	if store.tracer == nil {
		return
	}
	store.tracer.Trigger(state)
}

func (store *txnStore) GetContext() context.Context    { return store.ctx }
func (store *txnStore) SetContext(ctx context.Context) { store.ctx = ctx }

func (store *txnStore) IsOffline() bool {
	return store.isOffline
}

func (store *txnStore) IsReadonly() bool {
	return store.writeOps.Load() == 0
}

func (store *txnStore) WantWrite(caller string) (err error) {
	if store.IsOffline() {
		return moerr.NewOfflineTxnWriteNoCtx(caller)
	}
	return
}

func (store *txnStore) IncreateWriteCnt(caller string) (err error) {
	if store.IsOffline() {
		return moerr.NewOfflineTxnWriteNoCtx(caller)
	}
	store.writeOps.Add(1)
	return
}

func (store *txnStore) LogTxnEntry(dbId uint64, tableId uint64, entry txnif.TxnEntry, readedObject, readedTombstone []*model.ID) (err error) {
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return
	}
	return db.LogTxnEntry(tableId, entry, readedObject, readedTombstone)
}

// pinTable returns the entry of an open table, which stays in the catalog until
// the end of the transaction. An offline transaction has no end, but then the
// TN only replays, and unloads nothing.
func (store *txnStore) pinTable(db *catalog.DBEntry, id uint64) (*catalog.TableEntry, error) {
	if store.isOffline {
		return db.GetTableEntryByID(id)
	}
	table, err := db.PinTable(id)
	if err != nil {
		return nil, err
	}
	store.unpinLater(table)
	return table, nil
}

func (store *txnStore) unpinLater(entry interface{ Unpin() }) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.pinned = append(store.pinned, entry)
}

// openDatabase returns the entry of a database, which stays in the catalog until
// the end of the transaction.
func (store *txnStore) openDatabase(id uint64) (*catalog.DBEntry, error) {
	store.mu.RLock()
	db := store.dbs[id]
	store.mu.RUnlock()
	if db != nil {
		return db.entry, nil
	}
	if store.isOffline {
		return store.catalog.GetDatabaseByID(id)
	}
	entry, err := store.catalog.OpenDatabase(store.ctx, id)
	if err != nil {
		return nil, err
	}
	store.unpinLater(entry)
	return entry, nil
}

// openDatabaseByName makes the catalog have a database if it exists.
func (store *txnStore) openDatabaseByName(name string) error {
	entry, err := store.catalog.TxnGetDBEntryByName(name, store.txn)
	if err == nil {
		_, err = store.openDatabase(entry.ID)
		return err
	}
	if store.isOffline {
		return nil
	}
	if entry, err = store.catalog.OpenDatabaseByName(store.ctx, store.txn.GetTenantID(), name); err == nil {
		store.unpinLater(entry)
	}
	if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		return nil
	}
	return err
}

// openTable loads a table that is not in the catalog, and pins it for this
// transaction. Requests open their tables before, so this is for other work.
func (store *txnStore) openTable(db *catalog.DBEntry, id uint64, name string) (table *catalog.TableEntry, err error) {
	if store.isOffline || !store.catalog.HasUnloadedTables() {
		return nil, moerr.GetOkExpectedEOB()
	}
	ctx, start := store.ctx, store.txn.GetStartTS()
	if name != "" {
		table, err = store.catalog.OpenTableByName(ctx, db, store.txn.GetTenantID(), name, start)
	} else {
		table, err = store.catalog.OpenTable(ctx, db, db.GetTenantID(), "", id, start)
	}
	if err != nil {
		return nil, err
	}
	store.unpinLater(table)
	return table, nil
}

// ReleaseTables ends the pins of the transaction.
func (store *txnStore) ReleaseTables() {
	store.mu.Lock()
	pinned := store.pinned
	store.pinned = nil
	store.mu.Unlock()
	for _, entry := range pinned {
		entry.Unpin()
	}
}

func (store *txnStore) Close() error {
	var err error
	for id, db := range store.dbs {
		closeErr := db.Close()
		err = combineTxnLifecycleErrors(err, closeErr)
		if closeErr == nil {
			delete(store.dbs, id)
		}
	}
	store.cmdMgr = nil
	store.logs = nil
	store.warChecker = nil
	if len(store.dbs) != 0 {
		return err
	}
	store.dbs = nil
	return err
}

func (store *txnStore) BindTxn(txn txnif.AsyncTxn, offline bool) {
	store.isOffline = offline
	store.txn = txn
}

func (store *txnStore) BatchDedup(dbId, id uint64, pk *vector.Vector) (err error) {
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return err
	}
	// if table.IsDeleted() {
	// 	return txnbase.ErrNotFound
	// }

	return db.BatchDedup(id, pk)
}

func (store *txnStore) Append(ctx context.Context, dbId, id uint64, data *batch.BatchWithDeletes) error {
	if err := store.IncreateWriteCnt("append"); err != nil {
		return err
	}
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return err
	}
	// if db.IsDeleted() {
	// 	return txnbase.ErrNotFound
	// }
	return db.Append(ctx, id, data)
}

func (store *txnStore) AddDataFiles(
	ctx context.Context,
	dbId, tid uint64,
	stats *vector.Vector,
) error {
	if err := store.IncreateWriteCnt("add data files"); err != nil {
		return err
	}
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return err
	}
	return db.AddDataFiles(ctx, tid, stats)
}

func (store *txnStore) RangeDelete(
	id *model.ID, start, end uint32,
	pkVec *vector.Vector, dt handle.DeleteType,
) (err error) {
	if err = store.IncreateWriteCnt("RangeDelete"); err != nil {
		return
	}
	db, err := store.getOrSetDB(id.DbID)
	if err != nil {
		return err
	}
	return db.RangeDelete(id, start, end, pkVec, dt)
}

func (store *txnStore) DeleteByPhyAddrKeys(
	id *model.ID,
	rowIDVec, pkVec *vector.Vector, dt handle.DeleteType,
) (err error) {
	if err = store.IncreateWriteCnt("DeleteByPhyAddrKeys"); err != nil {
		return
	}
	db, err := store.getOrSetDB(id.DbID)
	if err != nil {
		return err
	}
	return db.DeleteByPhyAddrKeys(id, rowIDVec, pkVec, dt)
}

func (store *txnStore) AddPersistedTombstoneFile(
	id *model.ID, stats objectio.ObjectStats,
) (ok bool, err error) {
	if err = store.IncreateWriteCnt("AddPersistedTombstoneFile"); err != nil {
		return
	}

	db, err := store.getOrSetDB(id.DbID)
	if err != nil {
		return
	}
	return db.AddPersistedTombstoneFile(id, stats)
}

func (store *txnStore) GetByFilter(ctx context.Context, dbId, tid uint64, filter *handle.Filter) (id *model.ID, offset uint32, err error) {
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return
	}
	// if table.IsDeleted() {
	// 	err = txnbase.ErrNotFound
	// 	return
	// }
	return db.GetByFilter(ctx, tid, filter)
}

func (store *txnStore) GetValue(id *model.ID, row uint32, colIdx uint16, skipCheckDelete bool) (v any, isNull bool, err error) {
	db, err := store.getOrSetDB(id.DbID)
	if err != nil {
		return
	}
	// if table.IsDeleted() {
	// 	err = txnbase.ErrNotFound
	// 	return
	// }
	return db.GetValue(id, row, colIdx, skipCheckDelete)
}

func (store *txnStore) DatabaseNames() (names []string) {
	it := newDBIt(store.txn, store.catalog)
	for it.Valid() {
		names = append(names, it.GetCurr().GetName())
		it.Next()
	}
	return
}

func (store *txnStore) UseDatabase(name string) (err error) {
	return err
}

func (store *txnStore) UnsafeGetDatabase(id uint64) (h handle.Database, err error) {
	meta, err := store.openDatabase(id)
	if err != nil {
		return
	}
	var db *txnDB
	if db, err = store.getOrSetDB(meta.GetID()); err != nil {
		return
	}
	h = buildDB(db)
	return
}

func (store *txnStore) GetDatabase(name string) (h handle.Database, err error) {
	defer func() {
		if err == moerr.GetOkExpectedEOB() {
			err = moerr.NewBadDBNoCtx(name)
		}
	}()
	if err = store.openDatabaseByName(name); err != nil {
		return
	}
	meta, err := store.catalog.TxnGetDBEntryByName(name, store.txn)
	if err != nil {
		return
	}
	var db *txnDB
	if db, err = store.getOrSetDB(meta.GetID()); err != nil {
		return
	}
	h = buildDB(db)
	return
}

func (store *txnStore) GetDatabaseByID(id uint64) (h handle.Database, err error) {
	if _, err = store.openDatabase(id); err != nil {
		return
	}
	meta, err := store.catalog.TxnGetDBEntryByID(id, store.txn)
	if err != nil {
		return
	}
	var db *txnDB
	if db, err = store.getOrSetDB(meta.GetID()); err != nil {
		return
	}
	h = buildDB(db)
	return
}

func (store *txnStore) CreateDatabase(name, createSql, datTyp string) (h handle.Database, err error) {
	if err = store.WantWrite("CreateDatabase"); err != nil {
		return
	}
	id := store.catalog.NextDB()
	return store.CreateDatabaseWithID(context.Background(), name, createSql, datTyp, id)
}

func (store *txnStore) CreateDatabaseWithID(ctx context.Context, name, createSql, datTyp string, id uint64) (h handle.Database, err error) {
	if err = store.WantWrite("CreateDatabaseWithID"); err != nil {
		return
	}
	meta, err := store.catalog.CreateDBEntryWithID(name, createSql, datTyp, id, store.txn)
	if err != nil {
		return nil, err
	}
	var db *txnDB
	if db, err = store.getOrSetDB(meta.GetID()); err != nil {
		return
	}
	if err = db.SetCreateEntry(meta); err != nil {
		return
	}

	h = buildDB(db)
	return
}

func (store *txnStore) DropDatabase(name string) (h handle.Database, err error) {
	if err = store.WantWrite("DropDatabase"); err != nil {
		return
	}
	if err = store.openDatabaseByName(name); err != nil {
		return
	}
	hasNewEntry, meta, err := store.catalog.DropDBEntryByName(name, store.txn)
	if err != nil {
		return
	}
	db, err := store.getOrSetDB(meta.GetID())
	if err != nil {
		return
	}
	if hasNewEntry {
		if err = db.SetDropEntry(meta); err != nil {
			return
		}
	}
	h = buildDB(db)
	return
}

func (store *txnStore) ObserveTxn(
	visitDatabase func(db any),
	visitTable func(tbl any),
	rotateTable func(aid uint32, dbName, tblName string, dbid, tid uint64, pkSeqnum uint16),
	visitObject func(obj any),
	visitAppend func(bat, schema any, isTombstone bool)) {
	for _, db := range store.dbs {
		if db.createEntry != nil || db.dropEntry != nil {
			visitDatabase(db.entry)
		}
		dbName := db.entry.GetName()
		dbid := db.entry.ID
		for _, tbl := range db.tables {
			schema := tbl.GetLocalSchema(false)
			pkseq := uint16(60001)
			if schema.HasPKOrFakePK() { // view table has no pk or fake pk
				pkseq = schema.GetPrimaryKey().SeqNum
			}
			rotateTable(schema.AcInfo.TenantID,
				dbName, schema.Name,
				dbid, tbl.entry.ID,
				pkseq)
			if tbl.createEntry != nil || tbl.dropEntry != nil {
				visitTable(tbl.entry)
			}
			for _, iTxnEntry := range tbl.txnEntries.entries {
				switch txnEntry := iTxnEntry.(type) {
				case *catalog.ObjectEntry:
					visitObject(txnEntry)
				case *catalog.TableEntry:
					if tbl.createEntry != nil || tbl.dropEntry != nil {
						continue
					}
					visitTable(txnEntry)
				}
			}
			if tbl.dataTable.tableSpace != nil && tbl.dataTable.tableSpace.node != nil {
				anode := tbl.dataTable.tableSpace.node
				visitAppend(anode.data, anode.schema, false)
			}
			if tbl.tombstoneTable != nil && tbl.tombstoneTable.tableSpace != nil && tbl.tombstoneTable.tableSpace.node != nil {
				anode := tbl.tombstoneTable.tableSpace.node
				visitAppend(anode.data, anode.schema, true)
			}
		}
	}
}

func (store *txnStore) WaitEvent(typ int) {
	switch typ {
	case txnif.TailCollecting:
		store.wait.tailCollect.Wait()
	case txnif.WalPreparing:
		store.wait.cmdMarshal.Wait()
	}
}

func (store *txnStore) AddEvent(typ int) {
	switch typ {
	case txnif.TailCollecting:
		store.wait.tailCollect.Add(1)
	case txnif.WalPreparing:
		store.wait.cmdMarshal.Add(1)
	}
}
func (store *txnStore) DoneEvent(typ int) {
	switch typ {
	case txnif.TailCollecting:
		store.wait.tailCollect.Done()
	case txnif.WalPreparing:
		store.wait.cmdMarshal.Done()
	}
}

func (store *txnStore) DropDatabaseByID(id uint64) (h handle.Database, err error) {
	if err = store.WantWrite("DropDatabaseByID"); err != nil {
		return
	}
	if _, err = store.openDatabase(id); err != nil {
		return
	}
	hasNewEntry, meta, err := store.catalog.DropDBEntryByID(id, store.txn)
	if err != nil {
		return
	}
	db, err := store.getOrSetDB(meta.GetID())
	if err != nil {
		return
	}
	if hasNewEntry {
		if err = db.SetDropEntry(meta); err != nil {
			return
		}
	}
	h = buildDB(db)
	return
}

func (store *txnStore) CreateRelation(dbId uint64, def any) (relation handle.Relation, err error) {
	if err = store.WantWrite("CreateRelation"); err != nil {
		return
	}
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return
	}
	return db.CreateRelation(def)
}

func (store *txnStore) CreateRelationWithTableId(dbId uint64, tableId uint64, def any) (relation handle.Relation, err error) {
	if err = store.WantWrite("CreateRelationWithTableId"); err != nil {
		return
	}
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return
	}
	return db.CreateRelationWithTableId(tableId, def)
}

func (store *txnStore) DropRelationByName(dbId uint64, name string) (relation handle.Relation, err error) {
	if err = store.WantWrite("DropRelationByName"); err != nil {
		return
	}
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return nil, err
	}
	return db.DropRelationByName(name)
}

func (store *txnStore) DropRelationByID(dbId uint64, id uint64) (relation handle.Relation, err error) {
	if err = store.WantWrite("DropRelationByID"); err != nil {
		return
	}
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return nil, err
	}
	return db.DropRelationByID(id)
}

func (store *txnStore) UnsafeGetRelation(dbId, id uint64) (relation handle.Relation, err error) {
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return nil, err
	}
	return db.UnsafeGetRelation(id)
}

func (store *txnStore) GetRelationByName(dbId uint64, name string) (relation handle.Relation, err error) {
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return nil, err
	}
	return db.GetRelationByName(name)
}

func (store *txnStore) GetRelationByID(dbId uint64, id uint64) (relation handle.Relation, err error) {
	db, err := store.getOrSetDB(dbId)
	if err != nil {
		return nil, err
	}
	return db.GetRelationByID(id)
}

func (store *txnStore) GetObject(id *model.ID, isTombstone bool) (obj handle.Object, err error) {
	var db *txnDB
	if db, err = store.getOrSetDB(id.DbID); err != nil {
		return
	}
	return db.GetObject(id, isTombstone)
}

func (store *txnStore) CreateObject(dbId, tid uint64, isTombstone bool) (obj handle.Object, err error) {
	if err = store.WantWrite("CreateObject"); err != nil {
		return
	}
	var db *txnDB
	if db, err = store.getOrSetDB(dbId); err != nil {
		return
	}
	return db.CreateObject(tid, isTombstone)
}

func (store *txnStore) CreateObjectWithOpt(dbId, tid uint64, isTombstone bool, opt *objectio.CreateObjOpt) (obj handle.Object, err error) {
	if err = store.WantWrite("CreateObjectWithOpt"); err != nil {
		return
	}
	var db *txnDB
	if db, err = store.getOrSetDB(dbId); err != nil {
		return
	}
	return db.CreateObjectWithOpt(tid, opt, isTombstone)
}

func (store *txnStore) CreateNonAppendableObject(dbId, tid uint64, isTombstone bool, opt *objectio.CreateObjOpt) (obj handle.Object, err error) {
	if err = store.WantWrite("CreateNonAppendableObject"); err != nil {
		return
	}
	var db *txnDB
	if db, err = store.getOrSetDB(dbId); err != nil {
		return
	}
	return db.CreateNonAppendableObject(tid, opt, isTombstone)
}

func (store *txnStore) getOrSetDB(id uint64) (db *txnDB, err error) {
	store.mu.RLock()
	db = store.dbs[id]
	store.mu.RUnlock()
	if db != nil {
		return
	}
	var entry *catalog.DBEntry
	if entry, err = store.openDatabase(id); err != nil {
		return
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	db = store.dbs[id]
	if db != nil {
		return
	}
	db = newTxnDB(store, entry)
	db.idx = len(store.dbs)
	store.dbs[id] = db
	return
}
func (store *txnStore) UpdateObjectStats(id *model.ID, stats *objectio.ObjectStats, isTombstone bool) error {
	if err := store.WantWrite("UpdateObjectStats"); err != nil {
		return err
	}
	db, err := store.getOrSetDB(id.DbID)
	if err != nil {
		return err
	}
	db.UpdateObjectStats(id, stats, isTombstone)
	return nil
}

func (store *txnStore) SoftDeleteObject(isTombstone bool, id *model.ID) (err error) {
	if err = store.WantWrite("SoftDeleteObject"); err != nil {
		return
	}
	var db *txnDB
	if db, err = store.getOrSetDB(id.DbID); err != nil {
		return
	}
	return db.SoftDeleteObject(id, isTombstone)
}

func (store *txnStore) SoftDeleteObjectByCN(isTombstone bool, id *model.ID) (err error) {
	if err = store.WantWrite("SoftDeleteObjectByCN"); err != nil {
		return
	}
	var db *txnDB
	if db, err = store.getOrSetDB(id.DbID); err != nil {
		return
	}
	return db.SoftDeleteObjectByCN(id, isTombstone)
}

func (store *txnStore) ApplyRollback() (err error) {
	// Freeze installs append payload and AppendNodes before queue PrePrepare
	// dedup. A dedup failure therefore has global MVCC entries to roll back even
	// though CollectCmd has not assigned a CSN yet. Catalog entries retain the
	// upstream CSN lifecycle: some are already detached by PrepareRollback and
	// cannot be applied again.
	for _, db := range store.dbs {
		var dbErr error
		if store.cmdMgr.GetCSN() == 0 {
			dbErr = db.ApplyRollbackPendingAppends()
		} else {
			dbErr = db.ApplyRollback()
			dbErr = combineTxnLifecycleErrors(dbErr, db.ApplyRollbackPendingAppends())
		}
		err = combineTxnLifecycleErrors(err, dbErr)
	}
	store.CleanUp()
	return
}

func (store *txnStore) WaitWalAndTail(ctx context.Context) (err error) {
	for _, db := range store.dbs {
		if err = db.WaitWal(); err != nil {
			return
		}
	}
	moprobe.WithRegion(ctx, moprobe.TxnStoreWaitWALFlush, func() {
		for _, e := range store.logs {
			if waitErr := e.WaitDone(); waitErr != nil && err == nil {
				err = waitErr
			}
			e.Free()
		}
	})

	store.WaitEvent(txnif.TailCollecting)
	return
}

func (store *txnStore) ApplyCommit() (err error) {
	for _, db := range store.dbs {
		if err = db.ApplyCommit(); err != nil {
			break
		}
	}
	store.CleanUp()
	return
}

func (store *txnStore) Freeze(ctx context.Context) (err error) {
	started := time.Now()
	defer func() { v2.TxnTNFreezeDurationHistogram.Observe(time.Since(started).Seconds()) }()
	for _, db := range store.dbs {
		if db.NeedRollback() {
			if err = db.PrepareRollback(); err != nil {
				return
			}
			delete(store.dbs, db.entry.GetID())
		}
		if err = db.Freeze(ctx); err != nil {
			return
		}
	}
	return
}

func (store *txnStore) PrePrepare(ctx context.Context) (err error) {
	for _, db := range store.dbs {
		if err = db.PrePrepare(ctx); err != nil {
			return
		}
	}
	approxSize := store.approxSize()
	if approxSize > MaxWalSize {
		return moerr.NewInternalError(
			ctx,
			fmt.Sprintf("txn %x WAL entry approxSize %d is too large, max is %d", store.txn.GetID(), approxSize, MaxWalSize),
		)
	}
	if approxSize > 50*mpool.MB {
		logutil.Warnf("[Large-WAL-Entry]txn %x, WAL entry approxSize %d", store.txn.GetID(), approxSize)
	}
	return
}
func (store *txnStore) approxSize() int {
	size := 0
	for _, db := range store.dbs {
		size += db.approxSize()
	}
	return size
}
func (store *txnStore) PrepareCommit() (err error) {
	if store.warChecker != nil {
		if err = store.warChecker.checkAll(
			store.txn.GetPrepareTS(),
		); err != nil {
			return
		}
	}

	// Sync protection validation for CCPR transactions
	jobID := store.txn.GetSyncProtectionJobID()
	if jobID != "" && store.rt.SyncProtectionValidator != nil {
		prepareTS := store.txn.GetPrepareTS().Physical()
		if err = store.rt.SyncProtectionValidator(jobID, prepareTS); err != nil {
			logutil.Warn("sync protection validation failed",
				zap.String("txn", store.txn.GetID()),
				zap.String("job_id", jobID),
				zap.Int64("prepare_ts", prepareTS),
				zap.Error(err),
			)
			return
		}
		logutil.Debug("sync protection validation succeeded",
			zap.String("txn", store.txn.GetID()),
			zap.String("job_id", jobID),
			zap.Int64("prepare_ts", prepareTS),
		)
	}

	for _, db := range store.dbs {
		if err = db.PrepareCommit(); err != nil {
			break
		}
	}

	return
}

func (store *txnStore) PreApplyCommit() (err error) {
	for _, db := range store.dbs {
		if err = db.PreApplyCommit(); err != nil {
			return
		}
	}
	// logutil.Debugf("Txn-%X PrepareCommit Takes %s", store.txn.GetID(), time.Since(now))
	return
}

func (store *txnStore) PrepareWAL() (err error) {
	if err = store.CollectCmd(); err != nil {
		return
	}

	if store.cmdMgr.GetCSN() == 0 {
		return
	}

	// Apply the record from the command list.
	logEntry, err := store.cmdMgr.ApplyTxnRecord(store)
	if err != nil {
		return err
	}
	if logEntry != nil {
		store.logs = append(store.logs, logEntry)
	}

	t1 := time.Now()
	t2 := time.Now()
	if t2.Sub(t1) > time.Millisecond*500 {
		logutil.Warn(
			"SLOW-LOG",
			zap.String("txn", store.txn.String()),
			zap.Duration("apply-1pc-commit-duration", t2.Sub(t1)),
		)
	}
	return
}

func (store *txnStore) CollectCmd() (err error) {
	dbs := make([]*txnDB, len(store.dbs))
	for _, db := range store.dbs {
		dbs[db.idx] = db
	}
	for _, db := range dbs {
		if err = db.CollectCmd(store.cmdMgr); err != nil {
			return
		}
	}
	return
}

func (store *txnStore) AddTxnEntry(entry txnif.TxnEntry) {
	// TODO
}

func (store *txnStore) PrepareRollback() error {
	var err error
	for _, db := range store.dbs {
		err = combineTxnLifecycleErrors(err, db.PrepareRollback())
	}

	return err
}

func (store *txnStore) GetLSN() uint64 { return store.cmdMgr.lsn }

func (store *txnStore) CleanUp() {
	for _, db := range store.dbs {
		db.CleanUp()
	}
}
func (store *txnStore) FillInWorkspaceDeletes(id *model.ID, deletes **nulls.Nulls, deleteStartOffset uint64) error {
	db, err := store.getOrSetDB(id.DbID)
	if err != nil {
		return err
	}
	return db.FillInWorkspaceDeletes(id, deletes, deleteStartOffset)
}
