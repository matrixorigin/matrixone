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
	"encoding/base64"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/docker/go-units"
	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/linkedlist"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	apipb "github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/data"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/tidwall/btree"
	"go.uber.org/zap"
)

type TableDataFactory = func(meta *TableEntry) data.Table

func tableVisibilityFn[T *TableEntry](n *linkedlist.GenericDLNode[*TableEntry], txn txnif.TxnReader) (visible, dropped bool, name string) {
	table := n.GetPayload()
	visible, dropped, name = table.GetVisibilityAndName(txn)
	return
}

type TableEntry struct {
	*BaseEntryImpl[*TableMVCCNode]
	*TableNode
	Stats     TableCompactStat
	ID        uint64
	db        *DBEntry
	tableData data.Table
	rows      atomic.Uint64
	// createRolledBack is terminal for an uncommitted table creation. It lets
	// merge-notification consumers distinguish rollback from pending registration.
	createRolledBack atomic.Bool

	// pins is the number of users that need the entry in the catalog.
	pins atomic.Int64
	// used is set when a pin is released, and cleared to find tables that are
	// not used. See Catalog.UnloadTables.
	used atomic.Bool
	// mergeIdle is set while the merge scheduler has nothing to do for the table.
	mergeIdle atomic.Bool
	// fromPublication caches TNMergeTable.IsFromPublication: 0 is not known.
	fromPublication atomic.Int32
	// floor is set if the entry was loaded after the restart. The entry has all
	// schema versions since then, but no older ones.
	floor atomic.Pointer[types.TS]

	// latestKnownDMLPrepare is the greatest visibility timestamp of accepted
	// epoch-aware DML. An AUTO_INCREMENT reset uses it to reject a snapshot
	// that did not observe a later durable write.
	latestKnownDMLPrepare atomic.Pointer[types.TS]
	replayedPreparedDML   struct {
		sync.Mutex
		txns map[string]struct{}
	}

	// fullname is format as 'tenantID-tableName', the tenantID prefix is only used 'mo_catalog' database
	fullName string

	dataObjects      *ObjectList
	tombstoneObjects *ObjectList
}

func (entry *TableEntry) RecordKnownDMLPrepare(ts types.TS) {
	for old := entry.latestKnownDMLPrepare.Load(); old == nil || ts.GT(old); old = entry.latestKnownDMLPrepare.Load() {
		candidate := ts
		if entry.latestKnownDMLPrepare.CompareAndSwap(old, &candidate) {
			return
		}
	}
}

func (entry *TableEntry) GetLatestKnownDMLPrepare() types.TS {
	if ts := entry.latestKnownDMLPrepare.Load(); ts != nil {
		return *ts
	}
	return types.TS{}
}

func (entry *TableEntry) RegisterReplayedPreparedDML(txnID string) {
	entry.replayedPreparedDML.Lock()
	defer entry.replayedPreparedDML.Unlock()
	if entry.replayedPreparedDML.txns == nil {
		entry.replayedPreparedDML.txns = make(map[string]struct{})
	}
	entry.replayedPreparedDML.txns[txnID] = struct{}{}
}

func (entry *TableEntry) ResolveReplayedPreparedDML(txnID string, visibilityTS *types.TS) {
	entry.replayedPreparedDML.Lock()
	defer entry.replayedPreparedDML.Unlock()
	if _, ok := entry.replayedPreparedDML.txns[txnID]; !ok {
		return
	}
	if visibilityTS != nil {
		entry.RecordKnownDMLPrepare(*visibilityTS)
	}
	delete(entry.replayedPreparedDML.txns, txnID)
}

func (entry *TableEntry) hasUnresolvedDML() bool {
	entry.replayedPreparedDML.Lock()
	defer entry.replayedPreparedDML.Unlock()
	return len(entry.replayedPreparedDML.txns) > 0
}

// MemorySize estimates the memory of the entry. It was fitted to the live heap
// of empty tables and of tables with one object.
func (entry *TableEntry) MemorySize() int {
	const tableSize, objectSize = 5 << 10, 1 << 10
	return tableSize + objectSize*(entry.dataObjects.loadTree().Len()+entry.tombstoneObjects.loadTree().Len())
}

func (entry *TableEntry) ShouldRetryAutoIncrementAlter(startTS types.TS) bool {
	if entry.hasUnresolvedDML() {
		return true
	}
	latestDML := entry.GetLatestKnownDMLPrepare()
	return latestDML.GT(&startTS)
}

func genTblFullName(tenantID uint32, name string) string {
	if name == pkgcatalog.MO_DATABASE || name == pkgcatalog.MO_TABLES || name == pkgcatalog.MO_COLUMNS {
		tenantID = 0
	}
	return fmt.Sprintf("%d-%s", tenantID, name)
}

func NewTableEntry(db *DBEntry, schema *Schema, txnCtx txnif.AsyncTxn, dataFactory TableDataFactory) *TableEntry {
	id := db.catalog.NextTable()
	return NewTableEntryWithTableId(db, schema, txnCtx, dataFactory, id)
}

func NewTableEntryWithTableId(db *DBEntry, schema *Schema, txnCtx txnif.AsyncTxn, dataFactory TableDataFactory, tableId uint64) *TableEntry {
	if txnCtx != nil {
		// Only in unit test, txnCtx can be nil
		schema.AcInfo.TenantID = txnCtx.GetTenantID()
		schema.AcInfo.UserID, schema.AcInfo.RoleID = txnCtx.GetUserAndRoleID()
	}
	schema.AcInfo.CreateAt = types.CurrentTimestamp()
	e := &TableEntry{
		ID:               tableId,
		BaseEntryImpl:    NewBaseEntry[*TableMVCCNode](),
		db:               db,
		TableNode:        &TableNode{},
		dataObjects:      NewObjectListWithTableID(tableId, false),
		tombstoneObjects: NewObjectListWithTableID(tableId, true),
	}
	e.TableNode.schema.Store(schema)
	if dataFactory != nil {
		e.tableData = dataFactory(e)
	}
	e.CreateWithTxnAndSchema(txnCtx, schema)
	return e
}

func NewSystemTableEntry(db *DBEntry, id uint64, schema *Schema) *TableEntry {
	e := NewReplayTableEntry()
	e.ID = id
	e.dataObjects.SetTableID(id)
	e.tombstoneObjects.SetTableID(id)
	e.db = db

	e.TableNode.schema.Store(schema)
	e.CreateWithTSLocked(types.SystemDBTS,
		&TableMVCCNode{
			Schema:          schema,
			TombstoneSchema: GetTombstoneSchema(schema)})

	if db.catalog.DataFactory != nil {
		e.tableData = db.catalog.DataFactory.MakeTableFactory()(e)
	}
	return e
}

func NewReplayTableEntry() *TableEntry {
	e := &TableEntry{
		BaseEntryImpl:    NewBaseEntry[*TableMVCCNode](),
		dataObjects:      NewObjectList(false),
		tombstoneObjects: NewObjectList(true),
		TableNode:        &TableNode{},
		Stats:            NewTableCompactStatWithRandomMergeTime(),
	}
	return e
}

func MockStaloneTableEntry(id uint64, schema *Schema) *TableEntry {
	node := &TableNode{}
	node.schema.Store(schema)
	e := &TableEntry{
		ID:               id,
		BaseEntryImpl:    NewBaseEntry[*TableMVCCNode](),
		TableNode:        node,
		dataObjects:      NewObjectList(false),
		tombstoneObjects: NewObjectList(true),
	}
	e.dataObjects.SetTableID(id)
	e.tombstoneObjects.SetTableID(id)
	return e
}

// retireAObjectMetrics stops late ObjectList callbacks before removing the
// table's metric children. Both table GC and whole-database GC use this path.
func (entry *TableEntry) retireAObjectMetrics() {
	entry.dataObjects.retireMetrics()
	entry.tombstoneObjects.retireMetrics()
	v2.RemoveTxnAObjectMaxCommitState(entry.ID)
}

func (entry *TableEntry) GetSoftdeleteObjects(dedupedTS, collectTS types.TS) (objs []*ObjectEntry) {
	entry.WaitDataObjectCommitted(collectTS)
	snapshot := entry.MakeDataObjectSnapshot()
	groups := [...]ObjectListGroup{
		ObjectListGroupAppendableDrop,
		ObjectListGroupNonAppendableDrop,
	}
	for _, group := range groups {
		groupIt := snapshot.Group(group)
		for ok := SeekObjectListGroup(&groupIt, group, dedupedTS); ok; ok = groupIt.Next() {
			obj := groupIt.Item()
			if obj.DeletedAt.GT(&collectTS) {
				break
			}
			objs = append(objs, obj)
		}
		groupIt.Release()
	}
	return
}
func (entry *TableEntry) GetID() uint64 { return entry.ID }
func (entry *TableEntry) IsVirtual() bool {
	if !entry.db.IsSystemDB() {
		return false
	}
	name := entry.GetLastestSchemaLocked(false).Name
	return name == pkgcatalog.MO_DATABASE ||
		name == pkgcatalog.MO_TABLES ||
		name == pkgcatalog.MO_COLUMNS
}

func (entry *TableEntry) GetRows() uint64 {
	return entry.rows.Load()
}

func (entry *TableEntry) AddRows(delta uint64) uint64 {
	return entry.rows.Add(delta)
}

func (entry *TableEntry) RemoveRows(delta uint64) uint64 {
	return entry.rows.Add(^(delta - 1))
}
func (entry *TableEntry) GetObjectByID(id *types.Objectid, isTombstone bool) (obj *ObjectEntry, err error) {
	if isTombstone {
		return entry.getTombstoneObjectByID(id)
	} else {
		return entry.getDataObjectByID(id)
	}
}
func (entry *TableEntry) getDataObjectByID(id *types.Objectid) (obj *ObjectEntry, err error) {
	return entry.dataObjects.GetObjectByID(id)
}
func (entry *TableEntry) getTombstoneObjectByID(id *types.Objectid) (obj *ObjectEntry, err error) {
	return entry.tombstoneObjects.GetObjectByID(id)
}

func (entry *TableEntry) UpdateObjectCreateTS(id *types.Objectid, isTombstone bool, ts types.TS) error {
	obj, err := entry.getObjectList(isTombstone).UpdateCreateTS(id, ts)
	if err != nil {
		return err
	}
	if obj.GetObjectData() != nil {
		obj.GetObjectData().UpdateMeta(obj)
	}
	return nil
}

func (entry *TableEntry) MakeTombstoneObjectIt() btree.IterG[*ObjectEntry] {
	return entry.tombstoneObjects.loadTree().Iter()
}

func (entry *TableEntry) MakeTombstoneObjectSnapshot() ObjectListSnapshot {
	return ObjectListSnapshot{trees: entry.tombstoneObjects.loadTrees()}
}

// committed visible object iterator
func (entry *TableEntry) MakeTombstoneVisibleObjectIt(txn txnif.TxnReader) *VisibleCommittedObjectIt {
	return entry.tombstoneObjects.MakeVisibleCommittedObjectIt(txn)
}

func (entry *TableEntry) WaitTombstoneObjectCommitted(ts types.TS) {
	entry.tombstoneObjects.WaitUntilCommitted(ts)
}

func (entry *TableEntry) MakeDataObjectIt() btree.IterG[*ObjectEntry] {
	return entry.dataObjects.loadTree().Iter()
}

func (entry *TableEntry) MakeDataObjectSnapshot() ObjectListSnapshot {
	return ObjectListSnapshot{trees: entry.dataObjects.loadTrees()}
}

func (entry *TableEntry) MakeDataVisibleObjectIt(txn txnif.TxnReader) *VisibleCommittedObjectIt {
	return entry.dataObjects.MakeVisibleCommittedObjectIt(txn)
}

func (entry *TableEntry) WaitDataObjectCommitted(ts types.TS) {
	entry.dataObjects.WaitUntilCommitted(ts)
}

func (entry *TableEntry) MarkRestartSealedObjectBookmarks(restartTS types.TS) {
	entry.dataObjects.MarkRestartSealedPrefix(restartTS)
	entry.tombstoneObjects.MarkRestartSealedPrefix(restartTS)
}

func (entry *TableEntry) IsTableTailFlushed(start, end types.TS) (bool, *ObjectEntry) {
	ready, notFlushed := IsTableTailFlushed(entry, start, end, false)
	if !ready {
		return false, notFlushed
	}
	return IsTableTailFlushed(entry, start, end, true)
}

func IsTableTailFlushed(table *TableEntry, start, end types.TS, isTombstone bool) (bool, *ObjectEntry) {
	var snapshot ObjectListSnapshot
	if isTombstone {
		table.WaitTombstoneObjectCommitted(end)
		snapshot = table.MakeTombstoneObjectSnapshot()
	} else {
		table.WaitDataObjectCommitted(end)
		snapshot = table.MakeDataObjectSnapshot()
	}
	createIt := snapshot.Group(ObjectListGroupAppendableCreate)
	defer createIt.Release()
	if SeekObjectListGroupReverse(&createIt, ObjectListGroupAppendableCreate, end) {
		return false, createIt.Item()
	}
	droppedIt := snapshot.Group(ObjectListGroupAppendableCreateWithDrop)
	defer droppedIt.Release()
	for ok := SeekObjectListGroupReverse(&droppedIt, ObjectListGroupAppendableCreateWithDrop, end); ok; ok = droppedIt.Prev() {
		obj := droppedIt.Item()
		if next := obj.GetNextVersion(); !next.IsCommitted() {
			return false, obj
		}
		if obj.CreatedAt.LT(&start) {
			break
		}
	}

	return true, nil
}

func (entry *TableEntry) CreateObject(
	txn txnif.AsyncTxn,
	opts *objectio.CreateObjOpt,
	dataFactory ObjectDataFactory,
) (created *ObjectEntry, err error) {
	entry.Lock()
	defer entry.Unlock()
	created = NewObjectEntry(entry, txn, *opts.Stats, dataFactory, opts.IsTombstone)
	if !opts.Stats.GetAppendable() {
		if notifier := entry.GetCatalog().getMergeNotifier(); notifier != nil {
			notifier.OnCreateNonAppendObject(ToMergeTable(entry))
		}
	}
	entry.AddEntryLocked(created)
	return
}

func (entry *TableEntry) CreateCommittedObject(
	ts types.TS,
	opts *objectio.CreateObjOpt,
	dataFactory ObjectDataFactory,
) (created *ObjectEntry, err error) {
	entry.Lock()
	defer entry.Unlock()
	created = NewCommittedObjectEntry(entry, ts, *opts.Stats, dataFactory, opts.IsTombstone)
	if !opts.Stats.GetAppendable() {
		if notifier := entry.GetCatalog().getMergeNotifier(); notifier != nil {
			notifier.OnCreateNonAppendObject(ToMergeTable(entry))
		}
	}
	entry.AddEntryLocked(created)
	return
}

func (entry *TableEntry) MakeCommand(id uint32) (cmd txnif.TxnCmd, err error) {
	cmdType := IOET_WALTxnCommand_Table
	entry.RLock()
	defer entry.RUnlock()
	return newTableCmd(id, cmdType, entry), nil
}
func (entry *TableEntry) AddEntryLocked(objectEntry *ObjectEntry) {
	if objectEntry.IsTombstone {
		entry.tombstoneObjects.Set(objectEntry)
	} else {
		entry.dataObjects.Set(objectEntry)
	}
}

func (entry *TableEntry) UpdateReplayEntryTs(objectEntry *ObjectEntry, ts types.TS) *ObjectEntry {
	if objectEntry.IsTombstone {
		return entry.tombstoneObjects.UpdateReplayTs(objectEntry, ts)
	}
	return entry.dataObjects.UpdateReplayTs(objectEntry, ts)
}

func (entry *TableEntry) deleteEntryLocked(objectEntry *ObjectEntry) error {
	if objectEntry.IsTombstone {
		return entry.tombstoneObjects.DeleteAllEntries(objectEntry.ID())
	}
	return entry.dataObjects.DeleteAllEntries(objectEntry.ID())
}

// GetLastestSchemaLocked returns the latest committed schema with entry Not locked
func (entry *TableEntry) GetLastestSchemaLocked(isTombstone bool) *Schema {
	if isTombstone {
		tombstoneSchema := entry.tombstoneSchema.Load()
		if tombstoneSchema == nil {
			entry.tombstoneSchema.Store(GetTombstoneSchema(entry.schema.Load()))
			tombstoneSchema = entry.tombstoneSchema.Load()
		}
		return tombstoneSchema
	}
	return entry.schema.Load()
}

// GetLastestSchema returns the latest committed schema with entry locked
func (entry *TableEntry) GetLastestSchema(isTombstone bool) *Schema {
	entry.RLock()
	defer entry.RUnlock()

	return entry.GetLastestSchemaLocked(isTombstone)
}

// GetVisibleSchema returns the schema visible to the transaction, including its own DDL.
func (entry *TableEntry) GetVisibleSchema(txn txnif.TxnReader, isTombstone bool) *Schema {
	schema, _, _ := entry.getVisibleSchemas(txn, isTombstone, false)
	return schema
}

// GetAppendSchemaAtPrepare returns the authoritative data schema for a WAL
// append at the writer's prepare timestamp, including its own catalog change.
func (entry *TableEntry) GetAppendSchemaAtPrepare(txn txnif.TxnReader) *Schema {
	prepare := txn.GetPrepareTS()
	for {
		var schema *Schema
		var pending txnif.TxnReader
		entry.RLock()
		entry.LoopChainLocked(func(node *MVCCNode[*TableMVCCNode]) bool {
			if node.IsSameTxn(txn) {
				schema = node.BaseNode.Schema
				return false
			}
			if node.IsAborted() {
				return true
			}
			if !node.IsCommitted() {
				if !txn.IsReplay() {
					_, pending = node.NeedWaitCommitting(prepare)
				}
				return pending == nil
			}
			if ts := node.GetPrepare(); ts.GT(&prepare) {
				return true
			}
			if !node.HasDropCommitted() {
				schema = node.BaseNode.Schema
			}
			return false
		})
		entry.RUnlock()
		if pending == nil {
			return schema
		}
		// Earlier prepares can finish in the WAL/apply workers. Release the
		// table lock before waiting so catalog commit or rollback can take it.
		pending.GetTxnState(true)
	}
}

// GetReplayAppendSchemas also returns the writer's committed snapshot schema
// when the replayed transaction has installed its own column change.
func (entry *TableEntry) GetReplayAppendSchemas(txn txnif.TxnReader, isTombstone bool) (current, previous *Schema, fromCheckpoint bool) {
	return entry.getVisibleSchemas(txn, isTombstone, true)
}

func (entry *TableEntry) getVisibleSchemas(txn txnif.TxnReader, isTombstone, replayAppend bool) (current, previous *Schema, fromCheckpoint bool) {
	entry.RLock()
	defer entry.RUnlock()
	node := entry.GetVisibleNodeLocked(txn)
	if node == nil {
		node = entry.sessionTemporarySchemaLocked(txn, txn.IsReplay())
	}
	if node == nil {
		return nil, nil, false
	}
	if isTombstone {
		return node.BaseNode.GetTombstoneSchema(), nil, false
	}
	current = node.BaseNode.Schema
	fromCheckpoint = replayAppend && node.GetEnd() == checkpointCatalogTS
	if !replayAppend || !node.IsSameTxn(txn) || current.Version == 0 || !current.Extra.ColumnChanged {
		return current, nil, fromCheckpoint
	}
	entry.LoopChainLocked(func(node *MVCCNode[*TableMVCCNode]) bool {
		if !node.IsCommitted() || !node.IsVisible(txn) {
			return true
		}
		if !node.HasDropCommitted() && node.BaseNode.Schema.Version == current.Version-1 {
			previous = node.BaseNode.Schema
		}
		return false
	})
	return current, previous, fromCheckpoint
}

// sessionTemporarySchemaLocked allows an independently committed empty schema
// in an older user data transaction. It never changes data visibility or
// substitutes an uncommitted schema or a dropped generation.
// Callers hold entry.RLock.
func (entry *TableEntry) sessionTemporarySchemaLocked(txn txnif.TxnReader, replay bool) *MVCCNode[*TableMVCCNode] {
	node := entry.GetLatestCommittedNodeLocked()
	if node == nil || node.HasDropCommitted() {
		return nil
	}
	schema := node.BaseNode.Schema
	if schema.Relkind != pkgcatalog.SystemTemporaryTable || !defines.IsTempTableName(schema.Name) {
		return nil
	}
	if replay {
		// WAL addresses the already authorized temporary generation by its
		// database and table IDs and does not serialize the writer's tenant.
		prepare := txn.GetPrepareTS()
		if end := node.GetEnd(); !node.IsAborted() && end.LE(&prepare) {
			return node
		}
	} else if owner, ok := txn.(interface{ GetTenantID() uint32 }); ok && schema.AcInfo.TenantID == owner.GetTenantID() {
		return node
	}
	return nil
}

func (entry *TableEntry) GetVersionSchema(ver uint32) *Schema {
	entry.RLock()
	defer entry.RUnlock()
	var ret *Schema
	entry.LoopChainLocked(func(m *MVCCNode[*TableMVCCNode]) bool {
		if cur := m.BaseNode.Schema.Version; cur > ver {
			return true
		} else if cur == ver {
			ret = m.BaseNode.Schema
		}
		return false
	})
	return ret
}

func (entry *TableEntry) GetColDefs() []*ColDef {
	return entry.GetLastestSchemaLocked(false).ColDefs
}

func (entry *TableEntry) GetNameDesc() string {
	return fmt.Sprintf("%d-%s", entry.ID, entry.GetLastestSchema(false).Name)
}

func (entry *TableEntry) GetFullName() string {
	if len(entry.fullName) == 0 {
		schema := entry.GetLastestSchemaLocked(false)
		entry.fullName = genTblFullName(schema.AcInfo.TenantID, schema.Name)
	}
	return entry.fullName
}

func (entry *TableEntry) GetDB() *DBEntry {
	return entry.db
}

func (entry *TableEntry) PPString(level model.PPLevel, depth int, prefix string) string {
	var w bytes.Buffer
	_, _ = w.WriteString(fmt.Sprintf("%s%s%s", strings.Repeat("\t", depth+1), prefix, entry.StringWithLevel(level)))
	if level == model.PPL0 {
		return w.String()
	}
	it := entry.MakeDataObjectIt()
	defer it.Release()
	for it.Next() {
		objectEntry := it.Item()
		_ = w.WriteByte('\n')
		_, _ = w.WriteString(objectEntry.PPString(level, depth+1, prefix))
	}
	if level > model.PPL2 {
		it := entry.MakeTombstoneObjectIt()
		defer it.Release()
		for it.Next() {
			objectEntry := it.Item()
			_ = w.WriteByte('\n')
			_, _ = w.WriteString(objectEntry.PPString(level, depth+1, prefix))
		}
	}
	return w.String()
}

type TableStat struct {
	ObjectCnt int
	Loaded    int
	Rows      int
	OSize     int
	Csize     int
}

func (entry *TableEntry) ShowObjectList(isTombstone bool) string {
	if isTombstone {
		return entry.tombstoneObjects.Show()
	}
	return entry.dataObjects.Show()
}

func (entry *TableEntry) ObjectCnt(isTombstone bool) int {
	if isTombstone {
		return entry.tombstoneObjects.loadTree().Len()
	}
	return entry.dataObjects.loadTree().Len()
}

func (entry *TableEntry) ObjectStats(level model.PPLevel, start, end int, isTombstone bool) (stat TableStat, w bytes.Buffer) {
	var it *VisibleCommittedObjectIt
	readTxn := txnbase.MockTxnReaderWithNow()
	if isTombstone {
		w.WriteString("TOMBSTONES\n")
		it = entry.MakeTombstoneVisibleObjectIt(readTxn)
	} else {
		w.WriteString("DATA\n")
		it = entry.MakeDataVisibleObjectIt(readTxn)
	}

	defer it.Release()
	zonemapKind := ZonemapPrintKindNormal
	if schema := entry.GetLastestSchemaLocked(isTombstone); schema.HasSortKey() && schema.GetSingleSortKey().Name == "__mo_cpkey_col" {
		zonemapKind = ZonemapPrintKindCompose
	}

	if level == model.PPL3 { // some magic, do not ask why
		zonemapKind = ZonemapPrintKindHex
	}

	scanCount := 0
	needCount := end - start
	if needCount < 0 {
		needCount = math.MaxInt
	}

	objEntries := make([]*ObjectEntry, 0)
	for it.Next() {
		objectEntry := it.Item()
		scanCount++
		if scanCount <= start {
			continue
		}
		if needCount <= 0 {
			break
		}
		needCount--
		objEntries = append(objEntries, objectEntry)

		stat.ObjectCnt += 1
		if objectEntry.GetLoaded() {
			stat.Loaded += 1
			stat.Rows += int(objectEntry.Rows())
			stat.OSize += int(objectEntry.OriginSize())
			stat.Csize += int(objectEntry.Size())
		}
	}

	slices.SortFunc(objEntries, func(a, b *ObjectEntry) int {
		zmA := a.SortKeyZoneMap()
		zmB := b.SortKeyZoneMap()
		if !zmA.IsInited() {
			return -1
		}
		if !zmB.IsInited() {
			return 1
		}
		c := zmA.CompareMin(zmB)
		if c != 0 {
			return c
		}
		return zmA.CompareMax(zmB)
	})

	if level > model.PPL0 && level < model.PPL4 {
		for _, objEntry := range objEntries {
			_ = w.WriteByte('\n')
			_, _ = w.WriteString(objEntry.ID().String())
			_, _ = w.WriteString("\n    ")
			_, _ = w.WriteString(objEntry.StatsString(zonemapKind))

			if w.Len() > 8*mpool.MB {
				w.WriteString("\n...(truncated for too long, more than 8 MB)")
				break
			}
		}
		if stat.ObjectCnt > 0 {
			w.WriteByte('\n')
		}
	}

	if level == model.PPL4 {
		for _, objEntry := range objEntries {
			_ = w.WriteByte('\n')
			_, _ = w.WriteString(objEntry.ID().ShortStringEx() + " " + base64.StdEncoding.EncodeToString(objEntry.ObjectStats[:]))
			if w.Len() > 64*mpool.MB {
				w.WriteString("\n...(truncated for too long, more than 64 MB)")
				break
			}
		}
		if stat.ObjectCnt > 0 {
			w.WriteByte('\n')
		}
	}

	return
}

func (entry *TableEntry) ObjectStatsString(level model.PPLevel, start, end int, isTombstone bool) string {
	stat, detail := entry.ObjectStats(level, start, end, isTombstone)

	var avgCsize, avgRow, avgOsize int
	if stat.Loaded > 0 {
		avgRow = stat.Rows / stat.Loaded
		avgOsize = stat.OSize / stat.Loaded
		avgCsize = stat.Csize / stat.Loaded
	}

	summary := fmt.Sprintf(
		"summary: %d objs, %d unloaded, total orignal size:%s, average orignal size:%s, average rows:%d, average compressed size:%s",
		stat.ObjectCnt, stat.ObjectCnt-stat.Loaded,
		units.BytesSize(float64(stat.OSize)), units.BytesSize(float64(avgOsize)),
		avgRow, units.BytesSize(float64(avgCsize)),
	)
	detail.WriteString(summary)
	return detail.String()
}

func (entry *TableEntry) String() string {
	entry.RLock()
	defer entry.RUnlock()
	return entry.StringLocked()
}

func (entry *TableEntry) StringWithLevel(level model.PPLevel) string {
	entry.RLock()
	defer entry.RUnlock()
	return entry.StringLockedWithLevel(level)
}
func (entry *TableEntry) StringLockedWithLevel(level model.PPLevel) string {
	name := entry.GetLastestSchemaLocked(false).Name
	if level <= model.PPL1 {
		return fmt.Sprintf("TBL[%d][name=%s][C@%s,D@%s]",
			entry.ID, name, entry.GetCreatedAtLocked().ToString(), entry.GetDeleteAtLocked().ToString())
	}
	return fmt.Sprintf("TBL%s[name=%s, id=%d]", entry.BaseEntryImpl.StringLocked(), name, entry.ID)
}

func (entry *TableEntry) StringLocked() string {
	return entry.StringLockedWithLevel(model.PPL1)
}

func (entry *TableEntry) GetCatalog() *Catalog { return entry.db.catalog }

func (entry *TableEntry) GetTableData() data.Table { return entry.tableData }

// TryFindLastAppendableObject tries to find a serving appendable object in the tail of the list, specifically determined by time range [now-5min, now]
// Note: It not a big deal to return nil to indicate no object found, because the caller will handle it by creating a new one.
func (entry *TableEntry) TryFindLastAppendableObject(isTombstone bool) (obj *ObjectEntry) {
	var snapshot ObjectListSnapshot
	if isTombstone {
		snapshot = entry.MakeTombstoneObjectSnapshot()
	} else {
		snapshot = entry.MakeDataObjectSnapshot()
	}

	ago := time.Now().Add(-10 * time.Minute).UTC().UnixNano()

	// For Appendable objects:
	// Deleting objects should be ignored, because they have been freezed, which is not valid for appending.
	groupIt := snapshot.Group(ObjectListGroupAppendableCreate)
	defer groupIt.Release()
	if SeekObjectListGroupReverse(&groupIt, ObjectListGroupAppendableCreate, txnif.UncommitTS) {
		obj = groupIt.Item()
	}
	if obj != nil && obj.CreatedAt.Physical() < ago {
		obj = nil
	}
	return obj
}

func (entry *TableEntry) AsCommonID() *model.ID {
	return &model.ID{
		DbID:    entry.GetDB().ID,
		TableID: entry.ID,
	}
}

func (entry *TableEntry) RecurLoop(processor Processor) (err error) {
	defer func() {
		if moerr.IsMoErrCode(err, moerr.OkStopCurrRecur) {
			err = nil
		}
	}()

	// As before, RecurLoop only returns the lastest version of a object entry
	entry.MakeDataObjectSnapshot().VisitAllUnlocked(func(objectEntry *ObjectEntry) bool {
		// exclude C entries having drop intent(category-b)
		if objectEntry.IsCEntry() && objectEntry.HasDCounterpart() {
			return true
		}
		if err = processor.OnObject(objectEntry); err != nil {
			if moerr.IsMoErrCode(err, moerr.OkStopCurrRecur) {
				err = nil
				return true
			}
			return false
		}
		if err = processor.OnPostObject(objectEntry); err != nil {
			return false
		}
		return true
	})
	if err != nil {
		return err
	}

	entry.MakeTombstoneObjectSnapshot().VisitAllUnlocked(func(objectEntry *ObjectEntry) bool {
		if objectEntry.IsCEntry() && objectEntry.HasDCounterpart() {
			return true
		}
		if err = processor.OnTombstone(objectEntry); err != nil {
			if moerr.IsMoErrCode(err, moerr.OkStopCurrRecur) {
				err = nil
				return true
			}
			return false
		}
		if err = processor.OnPostObject(objectEntry); err != nil {
			return false
		}
		return true
	})
	if err != nil {
		return err
	}
	return
}

func (entry *TableEntry) DropObjectEntry(
	id *types.Objectid,
	txn txnif.AsyncTxn,
	isTombstone bool,
) (deleted *ObjectEntry, err error) {
	return entry.dropObjectEntry(id, txn, isTombstone, false)
}

func (entry *TableEntry) DropObjectEntryByCN(
	id *types.Objectid,
	txn txnif.AsyncTxn,
	isTombstone bool,
) (deleted *ObjectEntry, err error) {
	// Mark provenance before publishing the D entry into the object list. A
	// concurrent scanner must never observe a committed CN drop without it.
	return entry.dropObjectEntry(id, txn, isTombstone, true)
}

func (entry *TableEntry) dropObjectEntry(
	id *types.Objectid,
	txn txnif.AsyncTxn,
	isTombstone bool,
	deleteByCN bool,
) (deleted *ObjectEntry, err error) {
	objects := entry.dataObjects
	if isTombstone {
		objects = entry.tombstoneObjects
	}
	obj, isNewNode, err := objects.dropObjectByID(id, txn, deleteByCN)
	if err == nil && isNewNode {
		deleted = obj
	}
	return
}
func (entry *TableEntry) getObjectList(isTombstone bool) *ObjectList {
	if isTombstone {
		return entry.tombstoneObjects
	}
	return entry.dataObjects
}
func (entry *TableEntry) RemoveEntry(objectEntry *ObjectEntry) (err error) {
	logutil.Debug("[Catalog]", zap.String("operation", "remove"),
		zap.Any("operand", objectEntry.String()))
	// objectEntry.Close()
	entry.Lock()
	defer entry.Unlock()
	return entry.deleteEntryLocked(objectEntry)
}

func (entry *TableEntry) PrepareRollback() (err error) {
	entry.RLock()
	t := entry.GetLatestNodeLocked()
	txnID := ""
	if t.Txn != nil {
		txnID = t.Txn.GetID()
	}
	schema := t.BaseNode.Schema
	entry.RUnlock()
	db := entry.GetDB()
	db.Lock()
	journaled, err := db.undoRenameLocked(entry.ID, txnID)
	if err != nil {
		db.Unlock()
		return err
	}
	if !journaled && schema.Extra.OldName != "" {
		fullname := genTblFullName(schema.AcInfo.TenantID, schema.Name)
		db.removeNameIndexLocked(fullname, entry.ID)
	}
	var isEmpty bool
	isEmpty, err = entry.BaseEntryImpl.PrepareRollback()
	if err == nil && journaled {
		delete(db.renameUndo, entry.ID)
	}
	db.Unlock()
	if err != nil {
		return
	}
	if isEmpty {
		err = entry.GetDB().RemoveEntry(entry)
		if err != nil {
			return
		}
		entry.createRolledBack.Store(true)
		if notifier := entry.GetCatalog().getMergeNotifier(); notifier != nil {
			notifier.OnCreateTableRollback(ToMergeTable(entry))
		}
	}
	return
}

/*
s: start
p: prepare
c: commit

	         	    old schema  <- | -> new schema
	        					   |
		  s------------------p-----c         AlterColumn Txn

Append Txn:

	          s------------p----c               Yes
	              s-------------p--------c      Yes
	s-----------------------p---------c         Yes
	           s----------------------p         No, schema at s is not same with schema at p
*/
func (entry *TableEntry) ApplyCommit(id string) (err error) {
	entry.RLock()
	schema := entry.GetLatestNodeLocked().BaseNode.Schema
	evolved := schema.Version > 0 && schema.Extra.ColumnChanged && features.IsSchemaEvolved(schema.Extra.FeatureFlag)
	entry.RUnlock()

	var table data.Table
	if evolved {
		table = entry.GetTableData()
		if table != nil {
			table.LockAppend()
		}
	}
	schema, dropped, err := entry.applySchemaCommit(id, evolved)
	var snapshot ObjectListSnapshot
	if err == nil && evolved {
		// A new-layout appender can only select a carrier after old
		// carriers have been frozen and the candidate lock is released.
		snapshot = entry.MakeDataObjectSnapshot()
		visitAppendableDataObjects(snapshot, func(object data.Object) { object.FreezeAppend() })
	}
	if table != nil {
		table.UnlockAppend()
	}
	if err != nil {
		return err
	}

	if evolved {
		// Sealing can wait on object writers. Candidate selection is
		// already closed on these carriers, so no table lock is needed.
		visitAppendableDataObjects(snapshot, func(object data.Object) {
			if sealable, ok := object.(interface{ SealAppend() }); ok {
				sealable.SealAppend()
			}
		})
	} else {
		if schema.Version > 0 && schema.Extra.ColumnChanged {
			entry.FreezeAppend()
		}
		entry.TableNode.schema.Store(schema)
	}

	// create table commit
	if !dropped {
		if notifier := entry.GetCatalog().getMergeNotifier(); notifier != nil {
			notifier.OnCreateTableCommit(ToMergeTable(entry))
		}
	}

	return
}

func (entry *TableEntry) applySchemaCommit(id string, publishLayout bool) (*Schema, bool, error) {
	db := entry.GetDB()
	db.Lock()
	defer db.Unlock()
	if undo := db.renameUndo[entry.ID]; undo != nil && undo.txnID != id {
		return nil, false, moerr.NewInternalErrorNoCtx("rename commit transaction mismatch")
	}

	entry.Lock()
	defer entry.Unlock()
	latest := entry.GetLatestNodeLocked()
	if err := latest.ApplyCommit(id); err != nil {
		return nil, false, err
	}
	schema := latest.BaseNode.Schema
	if publishLayout {
		// Snapshot readers can bind this MVCC node as soon as entry.mu
		// is released. Publish the matching admission layout first.
		entry.TableNode.schema.Store(schema)
	}
	delete(db.renameUndo, entry.ID)
	return schema, latest.HasDropCommitted(), nil
}

// deprecated: handle column change in CN
// hasColumnChangedSchema checks if add or drop columns on previous schema
func (entry *TableEntry) isColumnChangedInSchemaLocked() bool {
	node := entry.GetLatestNodeLocked()
	toCommitted := node.BaseNode.Schema
	ver := toCommitted.Version
	// skip create table
	if ver == 0 {
		return false
	}
	return toCommitted.Extra.ColumnChanged
}

func (entry *TableEntry) isColumnChangedInSchema() bool {
	entry.RLock()
	defer entry.RUnlock()
	return entry.isColumnChangedInSchemaLocked()
}

func visitAppendableDataObjects(snapshot ObjectListSnapshot, visit func(data.Object)) {
	visitEntry := func(entry *ObjectEntry) bool {
		if object := entry.GetObjectData(); object != nil {
			visit(object)
		}
		return true
	}
	snapshot.ScanGroup(ObjectListGroupAppendableCreate, visitEntry)
	// A pending drop may roll back and put an old carrier back into selection.
	snapshot.ScanGroup(ObjectListGroupAppendableCreateWithDrop, visitEntry)
}

func (entry *TableEntry) FreezeAppend() {
	// deprecated
	obj := entry.TryFindLastAppendableObject(false)
	if obj == nil {
		// nothing to freeze
		return
	}
	obj.GetObjectData().FreezeAppend()
}

// IsActive is coarse API: no consistency check
func (entry *TableEntry) IsActive() bool {
	db := entry.GetDB()
	if !db.IsActive() {
		return false
	}
	return !entry.HasDropCommitted()
}

func (entry *TableEntry) AlterTable(ctx context.Context, txn txnif.TxnReader, req *apipb.AlterTableReq) (isNewNode bool, newSchema *Schema, err error) {
	entry.Lock()
	defer entry.Unlock()
	needWait, txnToWait := entry.NeedWaitCommittingLocked(txn.GetStartTS())
	if needWait {
		entry.Unlock()
		txnToWait.GetTxnState(true)
		entry.Lock()
	}
	err = entry.CheckConflictLocked(txn)
	if err != nil {
		return
	}
	var node *MVCCNode[*TableMVCCNode]
	isNewNode, node = entry.getOrSetUpdateNodeLocked(txn)
	if !isNewNode && node.HasDropIntent() {
		// A delete node may share immutable schemas with the previous MVCC
		// version. Preserve copy-on-write if the same transaction later
		// reaches this internal update path.
		node.BaseNode = node.BaseNode.CloneData()
	}

	newSchema = node.BaseNode.Schema
	if isNewNode {
		extra := apipb.CloneExtra(newSchema.Extra)
		extra.ColumnChanged = false
		extra.DroppedAttrs = nil
		extra.OldName = ""
		newSchema.Extra = extra
	}
	if err = newSchema.ApplyAlterTable(req); err != nil {
		return
	}
	if isNewNode {
		node.BaseNode.Schema.Version += 1
	}
	return
}

func (entry *TableEntry) CreateWithTxnAndSchema(txn txnif.AsyncTxn, schema *Schema) {
	node := &MVCCNode[*TableMVCCNode]{
		EntryMVCCNode: EntryMVCCNode{
			CreatedAt: txnif.UncommitTS,
		},
		TxnMVCCNode: txnbase.NewTxnMVCCNodeWithTxn(txn),
		BaseNode: &TableMVCCNode{
			Schema:          schema,
			TombstoneSchema: GetTombstoneSchema(schema),
		},
	}
	entry.InsertLocked(node)
}

func (entry *TableEntry) GetVisibilityAndName(txn txnif.TxnReader) (visible, dropped bool, name string) {
	for {
		var waitTxn txnif.TxnReader
		visible, dropped, name, waitTxn = entry.tryVisibilityAndName(txn)
		if waitTxn == nil {
			return
		}
		waitTxn.GetTxnState(true)
	}
}

// Namespace callers must release their DB/list locks before waiting and retry
// the current name map, since rollback may remove or replace the old list.
func (entry *TableEntry) tryVisibilityAndName(txn txnif.TxnReader) (visible, dropped bool, name string, waitTxn txnif.TxnReader) {
	entry.RLock()
	defer entry.RUnlock()
	needWait, txnToWait := entry.NeedWaitCommittingLocked(txn.GetStartTS())
	if needWait {
		return false, false, "", txnToWait
	}
	un := entry.GetVisibleNodeLocked(txn)
	if un == nil {
		return
	}
	visible = true
	if un.IsSameTxn(txn) {
		dropped = un.HasDropIntent()
	} else {
		dropped = un.HasDropCommitted()
	}
	name = un.BaseNode.Schema.Name
	return
}

// only for test
func MockTableEntryWithDB(dbEntry *DBEntry, tblId uint64) *TableEntry {
	entry := NewReplayTableEntry()
	entry.TableNode = &TableNode{}
	entry.TableNode.schema.Store(NewEmptySchema("test"))
	entry.TableNode.tombstoneSchema.Store(NewEmptySchema("tombstone"))
	entry.ID = tblId
	entry.db = dbEntry
	entry.dataObjects.SetTableID(tblId)
	entry.tombstoneObjects.SetTableID(tblId)
	return entry
}
