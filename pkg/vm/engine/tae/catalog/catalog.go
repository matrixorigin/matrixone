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

package catalog

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/linkedlist"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"go.uber.org/zap"
)

// +--------+---------+----------+----------+------------+
// |   ID   |  Name   | CreateAt | DeleteAt | CommitInfo |
// +--------+---------+----------+----------+------------+
// |(uint64)|(varchar)| (uint64) | (uint64) |  (varchar) |
// +--------+---------+----------+----------+------------+
const (
	SnapshotAttr_TID       = "table_id"
	SnapshotAttr_DBID      = "db_id"
	ObjectAttr_ObjectStats = "object_stats"
	EntryNode_CreateAt     = "create_at"
	EntryNode_DeleteAt     = "delete_at"
)

type DataFactory interface {
	MakeTableFactory() TableDataFactory
	MakeObjectFactory() ObjectDataFactory
}

type Catalog struct {
	DataFactory
	*IDAllocator
	*sync.RWMutex

	usageMemo any
	entries   map[uint64]*linkedlist.GenericDLNode[*DBEntry]
	nameNodes map[string]*nodeList[*DBEntry]
	link      *linkedlist.GenericSortedDList[*DBEntry]
	nodesMu   sync.RWMutex
	gcTS      atomic.Pointer[types.TS] // nil before the first GC

	// A nil pointer means that catalog notifications are detached. Use a
	// pointer to the interface because atomic.Value cannot store nil, while
	// replay/write-mode transitions intentionally clear the notifier.
	mergeNotifier atomic.Pointer[MergeNotifierOnCatalog]

	opener tableOpener

	// replayTables is set only while the log is replayed.
	replayTables *replayTables

	newObjects newAppendableObjects
}

func MockCatalog(dataFactory DataFactory) *Catalog {
	catalog := &Catalog{
		RWMutex:     new(sync.RWMutex),
		IDAllocator: NewIDAllocator(),
		entries:     make(map[uint64]*linkedlist.GenericDLNode[*DBEntry]),
		nameNodes:   make(map[string]*nodeList[*DBEntry]),
		link:        linkedlist.NewGenericSortedDList((*DBEntry).Less),
		DataFactory: dataFactory,
	}
	catalog.InitSystemDB()
	return catalog
}

func OpenCatalog(usageMemo any, dataFactory DataFactory) (*Catalog, error) {
	catalog := &Catalog{
		RWMutex:     new(sync.RWMutex),
		IDAllocator: NewIDAllocator(),
		entries:     make(map[uint64]*linkedlist.GenericDLNode[*DBEntry]),
		nameNodes:   make(map[string]*nodeList[*DBEntry]),
		link:        linkedlist.NewGenericSortedDList((*DBEntry).Less),
		usageMemo:   usageMemo,
		DataFactory: dataFactory,
	}
	catalog.InitSystemDB()
	return catalog, nil
}

//#region Catalog Manipulation

func genDBFullName(tenantID uint32, name string) string {
	if name == pkgcatalog.MO_CATALOG {
		tenantID = 0
	}
	return fmt.Sprintf("%d-%s", tenantID, name)
}

func (catalog *Catalog) SetUsageMemo(memo any) {
	catalog.usageMemo = memo
}

func (catalog *Catalog) GetUsageMemo() any {
	return catalog.usageMemo
}

func (catalog *Catalog) InitSystemDB() {
	sysDB := NewSystemDBEntry(catalog)
	dbTables := NewSystemTableEntry(sysDB, pkgcatalog.MO_DATABASE_ID, SystemDBSchema)
	tableTables := NewSystemTableEntry(sysDB, pkgcatalog.MO_TABLES_ID, SystemTableSchema)
	columnTables := NewSystemTableEntry(sysDB, pkgcatalog.MO_COLUMNS_ID, SystemColumnSchema)

	// Create schema for index table (using definitions from Defines)
	indexTableTables := NewSystemTableEntry(sysDB, pkgcatalog.MO_TABLES_LOGICAL_ID_INDEX_ID, SystemIndexTableSchema)

	var err error
	err = sysDB.AddEntryLocked(dbTables, nil, false)
	if err != nil {
		panic(err)
	}
	if err = sysDB.AddEntryLocked(tableTables, nil, false); err != nil {
		panic(err)
	}
	if err = sysDB.AddEntryLocked(columnTables, nil, false); err != nil {
		panic(err)
	}
	// Add index table
	if err = sysDB.AddEntryLocked(indexTableTables, nil, false); err != nil {
		panic(err)
	}
	if err = catalog.AddEntryLocked(sysDB, nil, false); err != nil {
		panic(err)
	}
}

// GetGCTS returns the time of the last GC. The catalog has no tables and objects
// that were dropped before.
func (catalog *Catalog) GetGCTS() (ts types.TS) {
	if last := catalog.gcTS.Load(); last != nil {
		ts = *last
	}
	return ts
}

func (catalog *Catalog) GCByTS(ctx context.Context, ts types.TS) {
	last := catalog.GetGCTS()
	if ts.LT(&last) {
		logutil.Error(
			"GC-Catalog-Error",
			zap.String("last", last.ToString()),
			zap.String("curr", ts.ToString()),
		)
		return
	}
	if ts.EQ(&last) {
		return
	}

	start := time.Now()

	var (
		err error

		dbCnt, tblCnt, objCnt, tombCnt int
	)

	logutil.Info(
		"GC-Catalog-Start",
		zap.String("last", last.ToString()),
		zap.String("curr", ts.ToString()),
	)
	defer func() {
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
		}
		logger(
			"GC-Catalog-Done",
			zap.String("curr", ts.ToString()),
			zap.Int("db-cnt", dbCnt),
			zap.Int("tbl-cnt", tblCnt),
			zap.Int("obj-cnt", objCnt),
			zap.Int("tomb-cnt", tombCnt),
			zap.Duration("duration", time.Since(start)),
			zap.Error(err),
		)
	}()

	processor := LoopProcessor{}
	processor.DatabaseFn = func(d *DBEntry) error {
		needGC := d.DeleteBefore(ts)
		if needGC {
			catalog.RemoveDBEntry(d)
			dbCnt++
		}
		return nil
	}
	processor.TableFn = func(te *TableEntry) error {
		needGC := te.DeleteBefore(ts)
		if needGC {
			db := te.db
			db.RemoveEntry(te)
			tblCnt++
		}
		return nil
	}
	processor.ObjectFn = func(se *ObjectEntry) error {
		needGC := se.DeleteBefore(ts)
		if needGC {
			tbl := se.table
			tbl.RemoveEntry(se)
			objCnt++
		}
		return nil
	}
	processor.TombstoneFn = func(obj *ObjectEntry) error {
		needGC := obj.DeleteBefore(ts)
		if needGC {
			tbl := obj.table
			tbl.RemoveEntry(obj)
			tombCnt++
		}
		return nil
	}
	if err = catalog.RecurLoop(&processor); err != nil {
		return
	}
	catalog.gcTS.Store(&ts)
}
func (catalog *Catalog) Close() error {
	return nil
}

func (catalog *Catalog) GetItemNodeByIDLocked(id uint64) *linkedlist.GenericDLNode[*DBEntry] {
	return catalog.entries[id]
}

func (catalog *Catalog) GetDatabaseByID(id uint64) (db *DBEntry, err error) {
	catalog.RLock()
	defer catalog.RUnlock()
	node := catalog.entries[id]
	if node == nil {
		err = moerr.GetOkExpectedEOB()
		return
	}
	db = node.GetPayload()
	return
}

func (catalog *Catalog) AddEntryLocked(database *DBEntry, txn txnif.TxnReader, skipDedup bool) error {
	nn := catalog.nameNodes[database.GetFullName()]
	if nn == nil {
		n := catalog.link.Insert(database)
		catalog.entries[database.ID] = n

		nn := newNodeList(catalog.GetItemNodeByIDLocked,
			dbVisibilityFn[*DBEntry],
			&catalog.nodesMu,
			database.name)
		catalog.nameNodes[database.GetFullName()] = nn

		nn.CreateNode(database.ID)
	} else {
		node := nn.GetNode()
		if !skipDedup {
			record := node.GetPayload()
			err := record.PrepareAdd(txn)
			if err != nil {
				return err
			}
		}
		n := catalog.link.Insert(database)
		catalog.entries[database.ID] = n
		nn.CreateNode(database.ID)
	}
	return nil
}

func (catalog *Catalog) TxnGetDBEntryByName(name string, txn txnif.AsyncTxn) (*DBEntry, error) {
	catalog.RLock()
	defer catalog.RUnlock()
	fullName := genDBFullName(txn.GetTenantID(), name)
	node := catalog.nameNodes[fullName]
	if node == nil {
		return nil, moerr.NewBadDBNoCtx(name)
	}
	n, err := node.TxnGetNodeLocked(txn, "")
	if err != nil {
		return nil, err
	}
	return n.GetPayload(), nil
}

func (catalog *Catalog) TxnGetDBEntryByID(id uint64, txn txnif.AsyncTxn) (*DBEntry, error) {
	dbEntry, err := catalog.GetDatabaseByID(id)
	if err != nil {
		return nil, err
	}
	visiable, dropped := dbEntry.GetVisibility(txn)
	if !visiable || dropped {
		return nil, moerr.GetOkExpectedEOB()
	}
	return dbEntry, nil
}

// RemoveDBEntry removes a database entry from the catalog physically, triggered by GC Task
func (catalog *Catalog) RemoveDBEntry(database *DBEntry) error {
	if database.IsSystemDB() {
		logutil.Warnf("system db cannot be removed")
		return moerr.NewTAEErrorNoCtx("not permitted")
	}
	logutil.Info(
		"Catalog-Trace-RM-DB",
		zap.String("db", database.String()),
	)
	catalog.Lock()
	if catalog.entries[database.ID] == nil {
		catalog.Unlock()
		return moerr.NewBadDBNoCtx(database.GetName())
	}
	catalog.removeEntryLocked(database)
	catalog.Unlock()

	// Dropping a database does not mark each child table dropped. Catalog GC
	// therefore bypasses DBEntry.RemoveEntry for those tables. Retire their
	// metrics here after detaching the database, without holding the catalog
	// lock while visiting the child list.
	database.RLock()
	tables := make([]*TableEntry, 0, len(database.entries))
	for _, node := range database.entries {
		tables = append(tables, node.GetPayload())
	}
	database.RUnlock()
	for _, table := range tables {
		table.retireAObjectMetrics()
	}
	return nil
}

func (catalog *Catalog) removeEntryLocked(database *DBEntry) {
	names := catalog.nameNodes[database.GetFullName()]
	names.DeleteNode(database.ID)
	if names.Length() == 0 {
		delete(catalog.nameNodes, database.GetFullName())
	}
	catalog.link.Delete(catalog.entries[database.ID])
	delete(catalog.entries, database.ID)
}

// DropDBEntry attach a drop mvvc node the entry.
func (catalog *Catalog) DropDBEntry(entry *DBEntry, txn txnif.AsyncTxn) (isNewMVCCNode bool, err error) {
	if entry.IsSystemDB() {
		return false, moerr.NewTAEErrorNoCtx("not permitted")
	}
	entry.Lock()
	defer entry.Unlock()
	isNewMVCCNode, err = entry.DropEntryLocked(txn)
	return
}

func (catalog *Catalog) DropDBEntryByName(
	name string,
	txn txnif.AsyncTxn) (isNewMVCCNode bool, deleted *DBEntry, err error) {
	deleted, err = catalog.TxnGetDBEntryByName(name, txn)
	if err != nil {
		return
	}
	isNewMVCCNode, err = catalog.DropDBEntry(deleted, txn)
	return
}

func (catalog *Catalog) DropDBEntryByID(id uint64, txn txnif.AsyncTxn) (isNewMVCCNode bool, deleted *DBEntry, err error) {
	deleted, err = catalog.TxnGetDBEntryByID(id, txn)
	if err != nil {
		return
	}
	isNewMVCCNode, err = catalog.DropDBEntry(deleted, txn)
	return
}

func (catalog *Catalog) CreateDBEntry(name, createSql, datTyp string, txn txnif.AsyncTxn) (*DBEntry, error) {
	id := catalog.NextDB()
	return catalog.CreateDBEntryWithID(name, createSql, datTyp, id, txn)
}

func (catalog *Catalog) CreateDBEntryWithID(
	name, createSql, datTyp string,
	id uint64,
	txn txnif.AsyncTxn,
) (*DBEntry, error) {
	var err error
	catalog.Lock()
	defer catalog.Unlock()
	if _, exist := catalog.entries[id]; exist {
		return nil, moerr.GetOkExpectedDup()
	}
	entry := NewDBEntryWithID(catalog, name, createSql, datTyp, id, txn)
	err = catalog.AddEntryLocked(entry, txn, false)

	return entry, err
}

//#endregion

//#region - Utils for Catalog

func (catalog *Catalog) MakeDBIt(reverse bool) *linkedlist.GenericSortedDListIt[*DBEntry] {
	catalog.RLock()
	defer catalog.RUnlock()
	return linkedlist.NewGenericSortedDListIt(catalog.RWMutex, catalog.link, reverse)
}

func (catalog *Catalog) SimplePPString(level model.PPLevel) string {
	return catalog.PPString(level, 0, "")
}

func (catalog *Catalog) PPString(level model.PPLevel, depth int, prefix string) string {
	var w bytes.Buffer
	cnt := 0
	it := catalog.MakeDBIt(true)
	for ; it.Valid(); it.Next() {
		cnt++
		entry := it.Get().GetPayload()
		_ = w.WriteByte('\n')
		_, _ = w.WriteString(entry.PPString(level, depth+1, ""))
	}

	var w2 bytes.Buffer
	_, _ = w2.WriteString(fmt.Sprintf("CATALOG[CNT=%d]", cnt))
	_, _ = w2.WriteString(w.String())
	return w2.String()
}

func (catalog *Catalog) RecurLoop(processor Processor) (err error) {
	dbIt := catalog.MakeDBIt(true)
	for ; dbIt.Valid(); dbIt.Next() {
		dbEntry := dbIt.Get().GetPayload()
		if err = processor.OnDatabase(dbEntry); err != nil {
			if moerr.IsMoErrCode(err, moerr.OkStopCurrRecur) {
				err = nil
				continue
			}
			break
		}
		if err = dbEntry.RecurLoop(processor); err != nil {
			return
		}
		if err = processor.OnPostDatabase(dbEntry); err != nil {
			break
		}
	}
	if moerr.IsMoErrCode(err, moerr.OkStopCurrRecur) {
		err = nil
	}
	return err
}

// VisitTables is RecurLoop for some tables. It skips tables that no longer
// exist, and does not call the processor for databases.
func (catalog *Catalog) VisitTables(tables *model.Tree, processor Processor) error {
	for _, record := range tables.Tables {
		db, err := catalog.GetDatabaseByID(record.DbID)
		if err == nil {
			var table *TableEntry
			if table, err = db.GetTableEntryByID(record.ID); err == nil {
				err = processor.OnTable(table)
			}
			if err == nil {
				err = table.RecurLoop(processor)
			}
			if err == nil {
				err = processor.OnPostTable(table)
			}
		}
		if err != nil && !moerr.IsMoErrCode(err, moerr.OkExpectedEOB) && !moerr.IsMoErrCode(err, moerr.OkStopCurrRecur) {
			return err
		}
	}
	return nil
}

// MarkRestartSealedObjectBookmarks publishes the restart-time boundary for
// recovered frozen appendable objects before normal write traffic resumes.
func (catalog *Catalog) MarkRestartSealedObjectBookmarks(restartTS types.TS) error {
	processor := &LoopProcessor{
		TableFn: func(table *TableEntry) error {
			table.MarkRestartSealedObjectBookmarks(restartTS)
			return nil
		},
	}
	return catalog.RecurLoop(processor)
}

//#endregion
