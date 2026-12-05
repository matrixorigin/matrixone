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

package cache

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"strings"
	"sync"

	"github.com/gogo/protobuf/proto"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/sql/util"

	"github.com/tidwall/btree"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
)

func NewCatalog() *CatalogCache {
	cc := &CatalogCache{catalogCacheData: &catalogCacheData{
		tables: &tableCache{
			data:       btree.NewBTreeG(tableItemLess),
			cpkeyIndex: btree.NewBTreeG(tableItemCPKeyLess),
		},
		databases: &databaseCache{
			data:       btree.NewBTreeG(databaseItemLess),
			cpkeyIndex: btree.NewBTreeG(databaseItemCPKeyLess),
		},
		mu: struct {
			sync.Mutex
			start types.TS
			end   types.TS
		}{start: types.MaxTs()},
	}}
	cc.tableQueryProbePool.New = func() any {
		return new(TableItem)
	}
	cc.databaseQueryProbePool.New = func() any {
		return new(DatabaseItem)
	}
	return cc
}

func releaseTableQueryProbe(pool *sync.Pool, probe *TableItem) {
	*probe = TableItem{}
	pool.Put(probe)
}

func releaseDatabaseQueryProbe(pool *sync.Pool, probe *DatabaseItem) {
	*probe = DatabaseItem{}
	pool.Put(probe)
}

func (cc *CatalogCache) UpdateDuration(start types.TS, end types.TS) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	cc.mu.start = start
	cc.mu.end = end
	logutil.Info(
		"catalog.cache.update.start.end",
		zap.String("start", cc.mu.start.ToString()),
		zap.String("end", cc.mu.end.ToString()),
	)
}

func (cc *CatalogCache) UpdateStart(ts types.TS) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if cc.mu.start != types.MaxTs() && ts.GT(&cc.mu.start) {
		cc.mu.start = ts
		logutil.Info(
			"catalog.cache.update.start",
			zap.String("start", cc.mu.start.ToString()),
			zap.String("end", cc.mu.end.ToString()),
		)
	}
}

func (cc *CatalogCache) CanServe(ts types.TS) bool {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return ts.GE(&cc.mu.start) && ts.LE(&cc.mu.end)
}

type GCReport struct {
	TScanItem  int
	TStaleItem int
	TStaleCpk  int
	DScanItem  int
	DStaleItem int
	DStaleCpk  int
}

type catalogGCDeleteKind uint8

const (
	catalogGCDeleteTable catalogGCDeleteKind = iota
	catalogGCDeleteDatabase
)

// deleteCatalogVersions deletes a newest-first group from oldest to newest.
// When the newest collected version is a tombstone, keeping it until all
// superseded live versions are gone prevents concurrent readers from briefly
// observing a dropped database or table as live again.
func deleteCatalogVersions[T any](items []T, deleteItem func(T)) {
	for i := len(items) - 1; i >= 0; i-- {
		deleteItem(items[i])
	}
}

func (cc *CatalogCache) GC(ts timestamp.Timestamp) GCReport {
	cc.gcMu.Lock()
	defer cc.gcMu.Unlock()

	// Stop serving snapshots whose retained history is about to be removed
	// before the first destructive operation. Readers at an older snapshot
	// must fall back to storage rather than interpreting a partially retired
	// cache as an authoritative miss.
	cc.UpdateStart(types.TimestampToTS(ts))

	/*
							GC
		-----------------+--------> ts
		n1: I D     I,D                 all
		n2: I D   I                     first 2
		n3:                I D   I      no
		n4:  I D I          D           first 2
		n5:     I D            I        first 2

		To be GCed in table entries:
		delete all entries with ts < GCts, with one expection:
		if the the largest ts entry among them is a Insert Entry, keep that one.

		To be GCed in cpkIndex:
		delete n1 & n4.
		for every name, if the latest ts entry is a delete entry, delete it.

	*/

	r := GCReport{}
	{ // table cache gc
		var prevAccountId uint32
		var prevName string
		var prevDbId uint64
		deletedCpkey := make([]*TableItem, 0, 16)
		deletedItems := make([]*TableItem, 0, 16)
		seenGroup := false
		seenLargest := false
		cc.tables.data.Scan(func(item *TableItem) bool {
			if !seenGroup || item.AccountId != prevAccountId || item.DatabaseId != prevDbId {
				prevAccountId = item.AccountId
				prevDbId = item.DatabaseId
				prevName = ""
				seenGroup = true
				seenLargest = false
			}

			if item.Name != prevName {
				prevName = item.Name
				seenLargest = false
			}

			if item.Ts.Less(ts) {
				if !seenLargest {
					seenLargest = true
					if item.deleted {
						deletedItems = append(deletedItems, item)
					}
				} else if item.Id > catalog.MO_COLUMNS_ID {
					deletedItems = append(deletedItems, item)
					if !item.deleted {
						deletedCpkey = append(deletedCpkey, item)
					}
				}
			}
			r.TScanItem++
			return true
		})
		r.TStaleItem = len(deletedItems)
		r.TStaleCpk = len(deletedCpkey)
		deleteCatalogVersions(deletedItems, func(item *TableItem) {
			cc.tables.data.Delete(item)
			if cc.gcDeleteObserverForTesting != nil {
				cc.gcDeleteObserverForTesting(catalogGCDeleteTable)
			}
		})
		for _, item := range deletedCpkey {
			cc.tables.cpkeyIndex.Delete(item)
		}
	}
	{ // database cache gc
		var prevAccountId uint32
		var prevName string
		deletedCpkey := make([]*DatabaseItem, 0, 16)
		deletedItems := make([]*DatabaseItem, 0, 16)
		seenGroup := false
		seenLargest := false
		cc.databases.data.Scan(func(item *DatabaseItem) bool {
			if !seenGroup || item.AccountId != prevAccountId || item.Name != prevName {
				prevAccountId = item.AccountId
				prevName = item.Name
				seenGroup = true
				seenLargest = false
			}
			if item.Ts.Less(ts) {
				if !seenLargest {
					seenLargest = true
					if item.deleted {
						deletedItems = append(deletedItems, item)
					}
				} else {
					deletedItems = append(deletedItems, item)
					if !item.deleted {
						deletedCpkey = append(deletedCpkey, item)
					}
				}
			}
			r.DScanItem++
			return true
		})

		r.DStaleItem = len(deletedItems)
		r.DStaleCpk = len(deletedCpkey)
		deleteCatalogVersions(deletedItems, func(item *DatabaseItem) {
			cc.databases.data.Delete(item)
			if cc.gcDeleteObserverForTesting != nil {
				cc.gcDeleteObserverForTesting(catalogGCDeleteDatabase)
			}
		})
		for _, item := range deletedCpkey {
			cc.databases.cpkeyIndex.Delete(item)
		}
	}
	return r
}

func (cc *CatalogCache) Databases(accountId uint32, ts timestamp.Timestamp) []string {
	var rs []string

	key := &DatabaseItem{
		AccountId: accountId,
	}
	mp := make(map[string]struct{})
	cc.ascendDatabases(key, ts, func(item *DatabaseItem) bool {
		if item.AccountId != accountId {
			return false
		}
		if item.Ts.Greater(ts) {
			return true
		}
		if _, ok := mp[item.Name]; !ok {
			mp[item.Name] = struct{}{}
			if !item.deleted {
				rs = append(rs, item.Name)
			}
		}
		return true
	})
	return rs
}

func (cc *CatalogCache) Tables(accountId uint32, databaseId uint64,
	ts timestamp.Timestamp) ([]string, []uint64) {
	var rs []string
	var rids []uint64

	key := &TableItem{
		AccountId:  accountId,
		DatabaseId: databaseId,
	}
	mp := make(map[string]struct{})
	cc.ascendTables(key, ts, func(item *TableItem) bool {
		if item.AccountId != accountId || item.DatabaseId != databaseId {
			return false
		}

		if item.Ts.Greater(ts) {
			return true
		}
		if _, ok := mp[item.Name]; !ok {
			// How does this work?
			// 1. If there are two items in the same txn, non-deleted always comes first.
			// 2. if this item is deleted, the map will block the next item with the same name.
			mp[item.Name] = struct{}{}
			if !item.deleted {
				rs = append(rs, item.Name)
				rids = append(rids, item.Id)
			}
		}
		return true
	})
	return rs, rids
}

// GetTableByIdAndTime's complexicity is O(n), where n is the number of all tables in the database
// Note: if databaseId is 0, it means the database is not specified. will scan all tables under the account
func (cc *CatalogCache) GetTableByIdAndTime(accountID uint32, databaseId, tblId uint64, ts timestamp.Timestamp) *TableItem {
	item, _ := cc.LookupTableByID(accountID, databaseId, tblId, ts)
	return item
}

// LookupTableByID also reports whether the account was readable during this lookup.
func (cc *CatalogCache) LookupTableByID(accountID uint32, databaseId, tblId uint64, ts timestamp.Timestamp) (*TableItem, bool) {
	// Snapshot of the table data:
	// acc dbid tblname ts
	//   0 42 A 5
	//   0 42 A 4
	//   0 42 A 3
	//   0 42 A 2
	//   0 42 A 1
	//   0 42 B 1
	//   0 42 C 2
	//   0 42 C 1
	// given the accountID = 0, databaseId = 42, tblId = 42421, ts = 3
	// we want to find out which table has tblid = 42421 from the three candidates:
	// a. 0 42 A 3
	// b. 0 42 B 1
	// c. 0 42 C 2

	var rel *TableItem

	key := &TableItem{
		AccountId:  accountID,
		DatabaseId: databaseId,
	}

	prevTableName := ""
	prevDbId := databaseId
	visible := cc.ascendTables(key, ts, func(item *TableItem) bool {
		if item.AccountId != accountID {
			return false
		}
		if item.DatabaseId != prevDbId {
			if databaseId > 0 {
				return false
			} else {
				// new database, reset table name check
				// consider tables in different databases that have the same name
				prevDbId = item.DatabaseId
				prevTableName = ""
			}
		}
		if item.Ts.Greater(ts) {
			return true // continue to find older version
		}

		// only check the first existing item visible to the timestamp
		if item.Name != prevTableName {
			// this is the first visible item with brand new name
			if !item.deleted && item.Id == tblId {
				rel = item
				return false
			}
			prevTableName = item.Name
		}

		// no need to check the items with the same name
		return true
	})
	return rel, visible
}

// GetTablesByIdAndTime resolves IDs in one traversal of the name-ordered
// catalog, using the same visibility rules as GetTableByIdAndTime. Results
// retain the input order and duplicates, with nil for IDs not visible at ts.
// A zero databaseID searches all databases in the account.
func (cc *CatalogCache) GetTablesByIdAndTime(accountID uint32, databaseID uint64, ids []uint64, ts timestamp.Timestamp) []*TableItem {
	if len(ids) == 0 {
		return nil
	}
	if len(ids) == 1 {
		return []*TableItem{cc.GetTableByIdAndTime(accountID, databaseID, ids[0], ts)}
	}

	wanted := make(map[uint64]*TableItem, len(ids))
	for _, id := range ids {
		wanted[id] = nil
	}
	remaining := len(wanted)
	prevTableName := ""
	prevDatabaseID := databaseID
	cc.ascendTables(&TableItem{AccountId: accountID, DatabaseId: databaseID}, ts, func(item *TableItem) bool {
		if item.AccountId != accountID {
			return false
		}
		if item.DatabaseId != prevDatabaseID {
			if databaseID != 0 {
				return false
			}
			prevDatabaseID = item.DatabaseId
			prevTableName = ""
		}
		if item.Ts.Greater(ts) {
			return true
		}
		if item.Name == prevTableName {
			return true
		}
		// A visible deletion or a replacement ID hides every older version
		// of the same name, including IDs requested by this batch.
		prevTableName = item.Name
		if !item.deleted {
			if found, requested := wanted[item.Id]; requested && found == nil {
				wanted[item.Id] = item
				remaining--
			}
		}
		return remaining != 0
	})

	items := make([]*TableItem, len(ids))
	for i, id := range ids {
		items[i] = wanted[id]
	}
	return items
}

// GetTableById scans retained catalog versions. A latest DROP tombstone hides
// every older incarnation of that name, so historical rows cannot make a
// dropped or truncated table appear current.
func (cc *CatalogCache) GetTableById(aid uint32, databaseId, tblId uint64) *TableItem {
	return cc.GetTableByIdAndTime(
		aid, databaseId, tblId, types.MaxTs().ToTimestamp())
}

// ReadPlanTableDefByID captures the current planner definition under the same
// guard as column publication. The returned graph is read-only and can outlive
// the lock because catalog publication replaces the graph as a unit.
func (cc *CatalogCache) ReadPlanTableDefByID(accountID uint32, databaseID, tableID uint64) *plan.TableDef {
	cc.tableChange.RLock()
	defer cc.tableChange.RUnlock()
	return cc.GetTableById(accountID, databaseID, tableID).ReadPlanTableDef()
}

// WithTableVersion runs fn only when the current table identity still has the
// expected schema version. The table-change read lock remains held through fn,
// making the version check and the caller's publication one linearizable
// operation with respect to InsertTable, DeleteTable, and setTableItem.
//
// fn must be bounded and must not mutate this CatalogCache.
func (cc *CatalogCache) WithTableVersion(
	aid uint32,
	databaseID uint64,
	tableID uint64,
	expectedVersion uint32,
	fn func(),
) (actualVersion uint32, found bool, matched bool) {
	cc.tableChange.RLock()
	defer cc.tableChange.RUnlock()

	item := cc.GetTableById(aid, databaseID, tableID)
	if item == nil {
		return 0, false, false
	}
	actualVersion = item.Version
	if actualVersion != expectedVersion {
		return actualVersion, true, false
	}
	if fn != nil {
		fn()
	}
	return actualVersion, true, true
}

// GetTableByName's complexity is O(log n) plus the newest item lookup. The
// first item for a name is authoritative; if it is a tombstone, older live
// rows are historical and must remain hidden.
func (cc *CatalogCache) GetTableByName(aid uint32, databaseID uint64, tableName string) *TableItem {
	probe := cc.tableQueryProbePool.Get().(*TableItem)
	*probe = TableItem{
		AccountId:  aid,
		DatabaseId: databaseID,
		Name:       tableName,
		Ts:         types.MaxTs().ToTimestamp(),
	}
	var current *TableItem
	cc.ascendTables(probe, probe.Ts, func(item *TableItem) bool {
		if item.AccountId != aid || item.DatabaseId != databaseID || item.Name != tableName {
			return false
		}
		if !item.deleted {
			current = item
		}
		return false
	})
	releaseTableQueryProbe(&cc.tableQueryProbePool, probe)
	return current
}

func (cc *CatalogCache) GetTable(tbl *TableItem) bool {
	found, _ := cc.LookupTable(tbl)
	return found
}

// LookupTable distinguishes an authoritative miss from a rebuilding projection.
func (cc *CatalogCache) LookupTable(tbl *TableItem) (bool, bool) {
	var find bool

	visible := cc.ascendTables(tbl, tbl.Ts, func(item *TableItem) bool {
		if item.AccountId != tbl.AccountId ||
			item.DatabaseId != tbl.DatabaseId ||
			item.Name != tbl.Name {
			return false
		}

		// just find once
		if !item.deleted {
			find = true
			copyTableItem(tbl, item)
		}
		return false
	})

	return find, visible
}

func (cc *CatalogCache) GetStartTS() types.TS {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return cc.mu.start
}

func (cc *CatalogCache) UpdatePreparedMetadata(bat *batch.Batch) {
	if bat == nil || len(bat.Vecs) <= MO_TIMESTAMP_IDX {
		return
	}
	timestamps := vector.MustFixedColWithTypeCheck[types.TS](bat.GetVector(MO_TIMESTAMP_IDX))
	cc.preparedMetadata.Lock()
	defer cc.preparedMetadata.Unlock()
	for _, ts := range timestamps {
		value := ts.ToTimestamp()
		if value.Greater(cc.preparedMetadata.ts) {
			cc.preparedMetadata.ts = value
		}
	}
}

func (cc *CatalogCache) GetPreparedMetadataTS() timestamp.Timestamp {
	cc.preparedMetadata.RLock()
	defer cc.preparedMetadata.RUnlock()
	return cc.preparedMetadata.ts
}

func (cc *CatalogCache) HasNewerVersion(qry *TableChangeQuery) bool {
	// qry.Ts is the comparison baseline, not the snapshot being read. A
	// matching live identity is sufficient even if GC retired its history.
	// On a miss, a GC or rebuild may also have discarded a DROP tombstone.
	cannotConfirm := func(matched bool) bool {
		return cc.visibility != nil && !cc.visibility.CanReuseVersion(qry.AccountId, qry.Ts, matched)
	}
	dbMatched := qry.DatabaseName == ""
	if qry.DatabaseName != "" {
		var changed bool
		key := cc.databaseQueryProbePool.Get().(*DatabaseItem)
		*key = DatabaseItem{
			AccountId: qry.AccountId,
			Name:      qry.DatabaseName,
			Ts:        types.MaxTs().ToTimestamp(),
		}
		visible := cc.ascendDatabases(key, key.Ts, func(item *DatabaseItem) bool {
			if item.AccountId != qry.AccountId || item.Name != qry.DatabaseName {
				return false
			}
			dbMatched = !item.deleted && item.Id == qry.DatabaseId
			changed = !dbMatched && item.Ts.Greater(qry.Ts)
			return false
		})
		releaseDatabaseQueryProbe(&cc.databaseQueryProbePool, key)
		if !visible || changed {
			return true
		}
	}
	if qry.Name == "" {
		// An unnamed dependency has no identity to compare across a rebuild.
		if (qry.DatabaseId == 0 || qry.DatabaseName == "") && cc.visibility != nil && !cc.visibility.CoversSince(qry.AccountId, qry.Ts) {
			return true
		}
		if qry.DatabaseId == 0 {
			cc.tableChange.RLock()
			latest := cc.tableChange.byAccount[tableChangeBucket(qry.AccountId)]
			cc.tableChange.RUnlock()
			return latest.Greater(qry.Ts) || cannotConfirm(dbMatched)
		}
		// A database-only marker protects the target database identity. The
		// database lookup above already detected deletion/recreation, and table
		// changes inside the same database are unrelated to that dependency.
		return cannotConfirm(dbMatched)
	}

	key := cc.tableQueryProbePool.Get().(*TableItem)
	*key = TableItem{
		AccountId:  qry.AccountId,
		DatabaseId: qry.DatabaseId,
		Name:       qry.Name,
		Ts:         types.MaxTs().ToTimestamp(), // get the latest version
	}
	var same, changed bool
	visible := cc.ascendTables(key, key.Ts, func(item *TableItem) bool {
		if item.AccountId != qry.AccountId || item.DatabaseId != qry.DatabaseId || item.Name != qry.Name {
			return false
		}

		identityChanged := item.deleted || item.Id != qry.TableId || (qry.Owner != nil && item.Owner != *qry.Owner)
		same = !identityChanged && item.Version == qry.Version
		changed = item.Ts.Greater(qry.Ts) && (identityChanged || item.Version > qry.Version)
		return false
	})
	releaseTableQueryProbe(&cc.tableQueryProbePool, key)
	return !visible || changed || cannotConfirm(dbMatched && same)
}

func (cc *CatalogCache) GetDatabase(db *DatabaseItem) bool {
	found, _ := cc.LookupDatabase(db)
	return found
}

func (cc *CatalogCache) LookupDatabase(db *DatabaseItem) (bool, bool) {
	var find bool

	visible := cc.ascendDatabases(db, db.Ts, func(item *DatabaseItem) bool {
		if item.AccountId != db.AccountId || item.Name != db.Name {
			return false
		}

		// just find once
		if !item.deleted {
			find = true
			copyDatabaseItem(db, item)
		}
		return false
	})

	return find, visible
}

func (cc *CatalogCache) DeleteTable(bat *batch.Batch) {
	cc.tableChange.Lock()
	defer cc.tableChange.Unlock()

	cpks := bat.GetVector(MO_OFF + 0)
	timestamps := vector.MustFixedColWithTypeCheck[types.TS](bat.GetVector(MO_TIMESTAMP_IDX))
	for i, ts := range timestamps {
		pk := cpks.GetBytesAt(i)
		cc.tables.cpkeyIndex.Ascend(&TableItem{CPKey: pk, Ts: ts.ToTimestamp()}, func(item *TableItem) bool {
			if !bytes.Equal(item.CPKey, pk) {
				return false
			}
			newItem := &TableItem{
				deleted:    true,
				Id:         item.Id,
				Name:       item.Name,
				CPKey:      append([]byte{}, item.CPKey...),
				AccountId:  item.AccountId,
				DatabaseId: item.DatabaseId,
				Ts:         ts.ToTimestamp(),
			}
			cc.setTableItemLocked(newItem, false)
			return false
		})
	}
}

func (cc *CatalogCache) DeleteDatabase(bat *batch.Batch) {
	cc.tableChange.Lock()
	defer cc.tableChange.Unlock()
	cpks := bat.GetVector(MO_OFF + 0)
	timestamps := vector.MustFixedColWithTypeCheck[types.TS](bat.GetVector(MO_TIMESTAMP_IDX))
	for i, ts := range timestamps {
		pk := cpks.GetBytesAt(i)
		cc.databases.cpkeyIndex.Ascend(&DatabaseItem{CPKey: pk, Ts: ts.ToTimestamp()}, func(item *DatabaseItem) bool {
			if !bytes.Equal(item.CPKey, pk) {
				return false
			}
			newItem := &DatabaseItem{
				deleted:   true,
				Id:        item.Id,
				Name:      item.Name,
				Rowid:     item.Rowid,
				CPKey:     append([]byte{}, item.CPKey...),
				AccountId: item.AccountId,
				Typ:       item.Typ,
				CreateSql: item.CreateSql,
				Ts:        ts.ToTimestamp(),
			}
			cc.setDatabaseVersion(newItem)
			return false
		})
	}
}

func ParseTablesBatchAnd(bat *batch.Batch, f func(*TableItem)) {
	timestamps := vector.MustFixedColWithTypeCheck[types.TS](bat.GetVector(MO_TIMESTAMP_IDX))
	accounts := vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(catalog.MO_TABLES_ACCOUNT_ID_IDX + MO_OFF))
	owners := vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(catalog.MO_TABLES_OWNER_IDX + MO_OFF))
	names := bat.GetVector(catalog.MO_TABLES_REL_NAME_IDX + MO_OFF)
	ids := vector.MustFixedColWithTypeCheck[uint64](bat.GetVector(catalog.MO_TABLES_REL_ID_IDX + MO_OFF))
	databaseIds := vector.MustFixedColWithTypeCheck[uint64](bat.GetVector(catalog.MO_TABLES_RELDATABASE_ID_IDX + MO_OFF))
	databaseNames := bat.GetVector(catalog.MO_TABLES_RELDATABASE_IDX + MO_OFF)
	kinds := bat.GetVector(catalog.MO_TABLES_RELKIND_IDX + MO_OFF)
	comments := bat.GetVector(catalog.MO_TABLES_REL_COMMENT_IDX + MO_OFF)
	createSqls := bat.GetVector(catalog.MO_TABLES_REL_CREATESQL_IDX + MO_OFF)
	viewDefs := bat.GetVector(catalog.MO_TABLES_VIEWDEF_IDX + MO_OFF)
	partitioneds := vector.MustFixedColWithTypeCheck[int8](bat.GetVector(catalog.MO_TABLES_PARTITIONED_IDX + MO_OFF))
	paritions := bat.GetVector(catalog.MO_TABLES_PARTITION_INFO_IDX + MO_OFF)
	constraints := bat.GetVector(catalog.MO_TABLES_CONSTRAINT_IDX + MO_OFF)
	versions := vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(catalog.MO_TABLES_VERSION_IDX + MO_OFF))
	catalogVersions := vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(catalog.MO_TABLES_CATALOG_VERSION_IDX + MO_OFF))
	extraInfos := bat.GetVector(catalog.MO_TABLES_EXTRA_INFO_IDX + MO_OFF)
	pks := bat.GetVector(catalog.MO_TABLES_CPKEY_IDX + MO_OFF)
	logicalIds := vector.MustFixedColWithTypeCheck[uint64](bat.GetVector(catalog.MO_TABLES_LOGICAL_ID_IDX + MO_OFF))
	for i, account := range accounts {
		item := new(TableItem)
		item.Id = ids[i]
		item.Name = names.GetStringAt(i)
		item.AccountId = account
		item.DatabaseId = databaseIds[i]
		item.DatabaseName = databaseNames.GetStringAt(i)
		item.Ts = timestamps[i].ToTimestamp()
		item.Kind = kinds.GetStringAt(i)
		item.ViewDef = viewDefs.GetStringAt(i)
		item.Constraint = append(item.Constraint, constraints.GetBytesAt(i)...)
		item.Comment = comments.GetStringAt(i)
		item.Partitioned = partitioneds[i]
		item.Partition = paritions.GetStringAt(i)
		item.CreateSql = createSqls.GetStringAt(i)
		item.Version = versions[i]
		item.CatalogVersion = catalogVersions[i]
		item.PrimaryIdx = -1
		item.PrimarySeqnum = -1
		item.ClusterByIdx = -1
		item.CPKey = append(item.CPKey, pks.GetBytesAt(i)...)
		item.ExtraInfo = api.MustUnmarshalTblExtra(extraInfos.GetBytesAt(i))
		item.LogicalId = logicalIds[i]
		item.Owner = owners[i]
		f(item)
	}
}

func (cc *CatalogCache) InsertTable(bat *batch.Batch) {
	cc.tableChange.Lock()
	defer cc.tableChange.Unlock()

	ParseTablesBatchAnd(bat, func(item *TableItem) {
		cc.setTableItemLocked(item, true)
	})
}

func (cc *CatalogCache) setTableItem(item *TableItem, updateCPKey bool) {
	cc.tableChange.Lock()
	defer cc.tableChange.Unlock()

	cc.setTableItemLocked(item, updateCPKey)
}

func (cc *CatalogCache) setTableItemLocked(item *TableItem, updateCPKey bool) {
	cc.setTableVersion(item)
	if updateCPKey {
		cc.tables.cpkeyIndex.Set(item)
	}
	bucket := tableChangeBucket(item.AccountId)
	if latest := cc.tableChange.byAccount[bucket]; item.Ts.Greater(latest) {
		cc.tableChange.byAccount[bucket] = item.Ts
	}
}

func tableChangeBucket(accountID uint32) uint32 {
	return accountID % tableChangeBucketCount
}

func ParseColumnsBatchAnd(bat *batch.Batch, f func(map[TableItemKey]Columns)) {
	f(parseColumnsBatch(bat))
}

func parseColumnsBatch(bat *batch.Batch) map[TableItemKey]Columns {
	var tblKey TableItemKey

	mp := make(map[TableItemKey]Columns) // TableItem -> columns
	// get table key info
	timestamps := vector.MustFixedColWithTypeCheck[types.TS](bat.GetVector(MO_TIMESTAMP_IDX))
	accounts := vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(catalog.MO_COLUMNS_ACCOUNT_ID_IDX + MO_OFF))
	databaseIds := vector.MustFixedColWithTypeCheck[uint64](bat.GetVector(catalog.MO_COLUMNS_ATT_DATABASE_ID_IDX + MO_OFF))
	tableNames := bat.GetVector(catalog.MO_COLUMNS_ATT_RELNAME_IDX + MO_OFF)
	tableIds := vector.MustFixedColWithTypeCheck[uint64](bat.GetVector(catalog.MO_COLUMNS_ATT_RELNAME_ID_IDX + MO_OFF))
	// get columns info
	names := bat.GetVector(catalog.MO_COLUMNS_ATTNAME_IDX + MO_OFF)
	comments := bat.GetVector(catalog.MO_COLUMNS_ATT_COMMENT_IDX + MO_OFF)
	isHiddens := vector.MustFixedColWithTypeCheck[int8](bat.GetVector(catalog.MO_COLUMNS_ATT_IS_HIDDEN_IDX + MO_OFF))
	isUnsigneds := vector.MustFixedColWithTypeCheck[int8](bat.GetVector(catalog.MO_COLUMNS_ATT_IS_UNSIGNED_IDX + MO_OFF))
	isAutos := vector.MustFixedColWithTypeCheck[int8](bat.GetVector(catalog.MO_COLUMNS_ATT_IS_AUTO_INCREMENT_IDX + MO_OFF))
	constraintTypes := bat.GetVector(catalog.MO_COLUMNS_ATT_CONSTRAINT_TYPE_IDX + MO_OFF)
	typs := bat.GetVector(catalog.MO_COLUMNS_ATTTYP_IDX + MO_OFF)
	hasDefs := vector.MustFixedColWithTypeCheck[int8](bat.GetVector(catalog.MO_COLUMNS_ATTHASDEF_IDX + MO_OFF))
	defaultExprs := bat.GetVector(catalog.MO_COLUMNS_ATT_DEFAULT_IDX + MO_OFF)
	hasUpdates := vector.MustFixedColWithTypeCheck[int8](bat.GetVector(catalog.MO_COLUMNS_ATT_HAS_UPDATE_IDX + MO_OFF))
	updateExprs := bat.GetVector(catalog.MO_COLUMNS_ATT_UPDATE_IDX + MO_OFF)
	nums := vector.MustFixedColWithTypeCheck[int32](bat.GetVector(catalog.MO_COLUMNS_ATTNUM_IDX + MO_OFF))
	clusters := vector.MustFixedColWithTypeCheck[int8](bat.GetVector(catalog.MO_COLUMNS_ATT_IS_CLUSTERBY + MO_OFF))
	seqnums := vector.MustFixedColWithTypeCheck[uint16](bat.GetVector(catalog.MO_COLUMNS_ATT_SEQNUM_IDX + MO_OFF))
	enumValues := bat.GetVector(catalog.MO_COLUMNS_ATT_ENUM_IDX + MO_OFF)
	hasGenerateds := vector.MustFixedColWithTypeCheck[int8](bat.GetVector(catalog.MO_COLUMNS_ATT_HAS_GENERATED_IDX + MO_OFF))
	generatedExprs := bat.GetVector(catalog.MO_COLUMNS_ATT_GENERATED_IDX + MO_OFF)
	for i, account := range accounts {
		ts := timestamps[i].ToTimestamp()
		tblKey.Name = tableNames.GetStringAt(i)
		tblKey.AccountId = account
		tblKey.DatabaseId = databaseIds[i]
		tblKey.Id = tableIds[i]
		tblKey.Ts.fromTs(&ts)

		col := catalog.Column{
			Num:             nums[i],
			Name:            names.GetStringAt(i),
			Comment:         comments.GetStringAt(i),
			IsHidden:        isHiddens[i],
			IsUnsigned:      isUnsigneds[i],
			IsAutoIncrement: isAutos[i],
			HasDef:          hasDefs[i],
			HasUpdate:       hasUpdates[i],
			HasGenerated:    hasGenerateds[i],
			ConstraintType:  constraintTypes.GetStringAt(i),
			IsClusterBy:     clusters[i],
			Seqnum:          seqnums[i],
			EnumValues:      enumValues.GetStringAt(i),
		}
		col.Typ = append(col.Typ, typs.GetBytesAt(i)...)
		col.UpdateExpr = append(col.UpdateExpr, updateExprs.GetBytesAt(i)...)
		col.DefaultExpr = append(col.DefaultExpr, defaultExprs.GetBytesAt(i)...)
		col.GeneratedExpr = append(col.GeneratedExpr, generatedExprs.GetBytesAt(i)...)
		mp[tblKey] = append(mp[tblKey], col)
	}
	return mp
}

func InitTableItemWithColumns(item *TableItem, cols Columns) {
	if item.schema != nil && item.Constraint == nil {
		item.Constraint = item.ConstraintBytes()
	}
	slices.SortFunc(cols, func(a, b catalog.Column) int { return cmp.Compare(a.Num, b.Num) })
	coldefs := make([]engine.TableDef, 0, len(cols))
	for i, col := range cols {
		if col.ConstraintType == catalog.SystemColPKConstraint {
			item.PrimaryIdx = i
			item.PrimarySeqnum = int(col.Seqnum)
		}
		if col.IsClusterBy == 1 {
			item.ClusterByIdx = i
		}
		coldefs = append(coldefs, genTableDefOfColumn(col))
	}
	item.Defs = buildCanonicalDefs(item, coldefs)
	item.replayClusterKey = deriveReplayClusterKey(item)
	item.schema = newCandidateSchema(item)
	if item.schema != nil {
		item.Defs = nil
		item.Constraint = nil
	}
}

// deriveReplayClusterKey uses the same validation as replay on a minimal view.
func deriveReplayClusterKey(item *TableItem) *readutil.ClusterKeyDescriptor {
	if item.Defs == nil || item.deleted {
		return nil
	}
	hasCluster := false
	for _, def := range item.Defs {
		if a, ok := def.(*engine.AttributeDef); ok && a.Attr.ClusterBy {
			hasCluster = true
			break
		}
	}
	if !hasCluster {
		return nil
	}
	view := &plan.TableDef{TblId: item.Id, Version: item.Version}
	for _, def := range item.Defs {
		switch d := def.(type) {
		case *engine.AttributeDef:
			a := d.Attr
			name := strings.ToLower(a.Name)
			view.Cols = append(view.Cols, &plan.ColDef{Name: name, Hidden: a.IsHidden, ClusterBy: a.ClusterBy, Typ: plan.Type{Id: int32(a.Type.Oid)}, Seqnum: uint32(a.Seqnum)})
			if a.ClusterBy {
				view.ClusterBy = &plan.ClusterByDef{Name: name}
			}
		case *engine.ConstraintDef:
			for _, c := range d.Cts {
				if pk, ok := c.(*engine.PrimaryKeyDef); ok && pk.Pkey != nil {
					view.Pkey = &plan.PrimaryKeyDef{PkeyColName: pk.Pkey.PkeyColName}
				}
			}
		}
	}
	if key, ok := readutil.DeclaredClusterKey(view); ok {
		return &key
	}
	return nil
}

func (cc *CatalogCache) InsertColumns(bat *batch.Batch) {
	cc.tableChange.Lock()
	defer cc.tableChange.Unlock()
	key := new(TableItem)
	for k, cols := range parseColumnsBatch(bat) {
		if item := cc.columnTable(key, k, cols); item != nil {
			cc.setColumnSchemaLocked(item.withColumns(cols))
		}
	}
}

// ReplayColumns applies a snapshot to this cache generation. The caller queues
// live updates until replay finishes; other tenants need not wait for schema construction.
func (cc *CatalogCache) ReplayColumns(ctx context.Context, bat *batch.Batch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := new(TableItem)
	for k, cols := range parseColumnsBatch(bat) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if item := cc.columnTable(key, k, cols); item != nil {
			if err := cc.publishReplaySchema(ctx, item, item.withColumns(cols)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (cc *CatalogCache) columnTable(key *TableItem, k TableItemKey, cols Columns) *TableItem {
	key.Name, key.AccountId, key.DatabaseId, key.Id, key.Ts = k.Name, k.AccountId, k.DatabaseId, k.Id, k.Ts.toTs()
	item, ok := cc.tables.data.Get(key)
	if ok && !item.deleted && item.Id == k.Id {
		return item
	}
	if ok || !cc.columnUpdateLeavesProjectionUnchanged(key, cols) {
		logutil.Errorf("catalog-cache table %v-%v-%v not found when inserting columns", k.AccountId, k.DatabaseId, k.Name)
	}
	return nil
}

func (item *TableItem) withColumns(cols Columns) *TableItem {
	next := *item // Published items are immutable, including for readers holding the old version.
	InitTableItemWithColumns(&next, cols)
	return &next
}

func (cc *CatalogCache) publishReplaySchema(ctx context.Context, old, next *TableItem) error {
	// GC deletes by key, and eviction uses this same lock order. Neither may
	// remove the version between the identity check and the two index writes.
	cc.gcMu.Lock()
	defer cc.gcMu.Unlock()
	cc.tableChange.Lock()
	defer cc.tableChange.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if current, _ := cc.tables.data.Get(old); current != old {
		return moerr.NewInternalErrorf(ctx, "catalog replay: table %d/%d/%s (id %d) changed during schema construction",
			old.AccountId, old.DatabaseId, old.Name, old.Id)
	}
	cc.setColumnSchemaLocked(next)
	return nil
}

func (cc *CatalogCache) setColumnSchemaLocked(item *TableItem) {
	cc.setTableVersion(item)
	cc.tables.cpkeyIndex.Set(item)
}

func (cc *CatalogCache) InsertDatabase(bat *batch.Batch) {
	cc.tableChange.Lock()
	defer cc.tableChange.Unlock()
	ParseDatabaseBatchAnd(bat, func(item *DatabaseItem) {
		cc.setDatabaseVersion(item)
		cc.databases.cpkeyIndex.Set(item)
	})
}

func ParseDatabaseBatchAnd(bat *batch.Batch, f func(*DatabaseItem)) {
	rowids := vector.MustFixedColWithTypeCheck[types.Rowid](bat.GetVector(MO_ROWID_IDX))
	timestamps := vector.MustFixedColWithTypeCheck[types.TS](bat.GetVector(MO_TIMESTAMP_IDX))
	accounts := vector.MustFixedColWithTypeCheck[uint32](bat.GetVector(catalog.MO_DATABASE_ACCOUNT_ID_IDX + MO_OFF))
	names := bat.GetVector(catalog.MO_DATABASE_DAT_NAME_IDX + MO_OFF)
	ids := vector.MustFixedColWithTypeCheck[uint64](bat.GetVector(catalog.MO_DATABASE_DAT_ID_IDX + MO_OFF))
	typs := bat.GetVector(catalog.MO_DATABASE_DAT_TYPE_IDX + MO_OFF)
	createSqls := bat.GetVector(catalog.MO_DATABASE_CREATESQL_IDX + MO_OFF)
	pks := bat.GetVector(catalog.MO_DATABASE_CPKEY_IDX + MO_OFF)
	for i, account := range accounts {
		item := new(DatabaseItem)
		item.Id = ids[i]
		item.Name = names.GetStringAt(i)
		item.AccountId = account
		item.Ts = timestamps[i].ToTimestamp()
		item.Typ = typs.GetStringAt(i)
		item.CreateSql = createSqls.GetStringAt(i)
		copy(item.Rowid[:], rowids[i][:])
		item.CPKey = append(item.CPKey, pks.GetBytesAt(i)...)
		f(item)
	}
}

func genTableDefOfColumn(col catalog.Column) engine.TableDef {
	def, err := decodeColumnAttribute(col)
	if err != nil {
		panic(err)
	}
	return def
}

func decodeColumnAttribute(col catalog.Column) (*engine.AttributeDef, error) {
	var attr engine.Attribute

	attr.Name = col.Name
	attr.ID = uint64(col.Num)
	attr.Alg = compress.Lz4
	attr.Comment = col.Comment
	attr.IsHidden = col.IsHidden == 1
	attr.ClusterBy = col.IsClusterBy == 1
	attr.AutoIncrement = col.IsAutoIncrement == 1
	attr.Seqnum = col.Seqnum
	attr.EnumVlaues = col.EnumValues
	// Call the concrete Unmarshal method rather than types.Decode: passing
	// &attr.Type through the encoding.BinaryUnmarshaler interface forces the
	// whole attr local to escape to the heap. The direct method call avoids
	// the extra standalone allocation per column.
	if err := attr.Type.Unmarshal(col.Typ); err != nil {
		return nil, err
	}
	// att_is_unsigned is a legacy boolean for unsigned integers; for DECIMAL
	// columns it carries the UNSIGNED(bit 0)/ZEROFILL(bit 1) attribute mask.
	if col.IsUnsigned != 0 && attr.Type.Oid.IsDecimal() {
		attr.NumericAttributes = uint8(uint32(col.IsUnsigned) & types.NumericAttributeMask)
	}
	attr.Default = new(plan.Default)
	if col.HasDef == 1 {
		if err := types.Decode(col.DefaultExpr, attr.Default); err != nil {
			return nil, err
		}
	}
	if col.HasUpdate == 1 {
		attr.OnUpdate = new(plan.OnUpdate)
		if err := types.Decode(col.UpdateExpr, attr.OnUpdate); err != nil {
			return nil, err
		}
	}
	if col.HasGenerated == 1 {
		attr.GeneratedCol = new(plan.GeneratedCol)
		if err := types.Decode(col.GeneratedExpr, attr.GeneratedCol); err != nil {
			return nil, err
		}
	}
	if col.ConstraintType == catalog.SystemColPKConstraint {
		attr.Primary = true
	}
	return &engine.AttributeDef{Attr: attr}, nil
}

// projectColumns builds a planner-owned column projection from engine attributes.
func projectColumns(tableName string, coldefs []engine.TableDef) ([]*plan.ColDef, map[string]int32, *plan.ClusterByDef) {
	count := 0
	for _, def := range coldefs {
		if _, ok := def.(*engine.AttributeDef); ok {
			count++
		}
	}
	cols := make([]*plan.ColDef, 0, count)
	colValues := make([]plan.ColDef, count)
	defaults := make([]plan.Default, count)
	var clusterByDef *plan.ClusterByDef
	i := int32(0)
	name2index := make(map[string]int32, count)
	for _, def := range coldefs {
		if attr, ok := def.(*engine.AttributeDef); ok {
			name := strings.ToLower(attr.Attr.Name)
			name2index[name] = i
			col := &colValues[i]
			*col = plan.ColDef{
				ColId:      attr.Attr.ID,
				Name:       name,
				OriginName: attr.Attr.Name,
				Typ: plan.Type{
					Id:                int32(attr.Attr.Type.Oid),
					Width:             attr.Attr.Type.Width,
					Scale:             attr.Attr.Type.Scale,
					AutoIncr:          attr.Attr.AutoIncrement,
					Table:             tableName,
					NotNullable:       attr.Attr.Default != nil && !attr.Attr.Default.NullAbility,
					Enumvalues:        attr.Attr.EnumVlaues,
					Charset:           uint32(attr.Attr.Type.Charset),
					CollationVersion:  uint32(attr.Attr.Type.CollationVersion),
					NumericAttributes: uint32(attr.Attr.NumericAttributes),
				},
				Primary:      attr.Attr.Primary,
				Default:      plan.CopyDefaultInto(&defaults[i], attr.Attr.Default),
				OnUpdate:     cloneOnUpdate(attr.Attr.OnUpdate),
				GeneratedCol: cloneGeneratedCol(attr.Attr.GeneratedCol),
				Comment:      attr.Attr.Comment,
				ClusterBy:    attr.Attr.ClusterBy,
				Hidden:       attr.Attr.IsHidden,
				Seqnum:       uint32(attr.Attr.Seqnum),
			}
			cols = append(cols, col)
			if attr.Attr.ClusterBy {
				clusterByDef = &plan.ClusterByDef{
					Name: name,
				}
			}
			i++
		}
	}

	return cols, name2index, clusterByDef
}

func cloneOnUpdate(v *plan.OnUpdate) *plan.OnUpdate {
	if v == nil {
		return nil
	}
	return proto.Clone(v).(*plan.OnUpdate)
}

func cloneGeneratedCol(v *plan.GeneratedCol) *plan.GeneratedCol {
	if v == nil {
		return nil
	}
	return proto.Clone(v).(*plan.GeneratedCol)
}

func cloneCompoundKeyColumn(cols []*plan.ColDef, name string) *plan.ColDef {
	for _, col := range cols {
		if col.Name == name {
			// The projection constructs fresh scalar metadata. Copy its
			// expression-bearing fields so the key and column own them separately.
			key := *col
			if col.Default != nil {
				key.Default = plan.CopyDefaultInto(new(plan.Default), col.Default)
			}
			key.OnUpdate = cloneOnUpdate(col.OnUpdate)
			key.GeneratedCol = cloneGeneratedCol(col.GeneratedCol)
			return &key
		}
	}
	panic("Unable to find target column from predefined table columns")
}

// buildCanonicalDefs validates persisted metadata before publishing an engine schema.
// It does not construct planner columns or retain planner-owned objects.
func buildCanonicalDefs(item *TableItem, columns []engine.TableDef) []engine.TableDef {
	var constraint *engine.ConstraintDef
	if len(item.Constraint) > 0 {
		constraint = &engine.ConstraintDef{}
		if err := constraint.UnmarshalBinary(item.Constraint); err != nil {
			logutil.Errorf("catalog-cache error: unmarshal table constraint information: %v-%v-%v, err: %v", item.AccountId, item.Id, item.Name, err)
			return nil
		}
	}
	if item.Partitioned > 0 {
		partition := &plan.Partition{}
		if err := partition.Unmarshal([]byte(item.Partition)); err != nil {
			logutil.Errorf("catalog-cache error: unmarshal table partition information: %v-%v-%v, err: %v", item.AccountId, item.Id, item.Name, err)
			return nil
		}
	}
	return append(engineDefsHeader(item, constraint, len(columns)), columns...)
}

func engineDefsHeader(item *TableItem, constraint *engine.ConstraintDef, columnCount int) []engine.TableDef {
	defs := make([]engine.TableDef, 0, columnCount+5)
	if item.Comment != "" {
		defs = append(defs, &engine.CommentDef{Comment: item.Comment})
	}
	if item.ViewDef != "" {
		defs = append(defs, &engine.ViewDef{View: item.ViewDef})
	}
	if constraint != nil {
		defs = append(defs, constraint)
	}
	if item.Partitioned > 0 {
		defs = append(defs, &engine.PartitionDef{Partitioned: item.Partitioned, Partition: item.Partition})
	}
	props := &engine.PropertiesDef{Properties: []engine.Property{
		{Key: catalog.SystemRelAttr_Kind, Value: item.Kind},
		{Key: catalog.PropSchemaExtra, Value: string(api.MustMarshalTblExtra(item.ExtraInfo))},
	}}
	if item.CreateSql != "" {
		props.Properties = append(props.Properties, engine.Property{Key: catalog.SystemRelAttr_CreateSQL, Value: item.CreateSql})
	}
	return append(defs, props)
}

func getTableDef(tblItem *TableItem, coldefs []engine.TableDef) (*plan.TableDef, []engine.TableDef) {
	var defs []*plan.TableDef_DefType
	var properties []*plan.Property
	var TableType string
	var Createsql string
	var viewSql *plan.ViewDef
	var foreignKeys []*plan.ForeignKeyDef
	var primarykey *plan.PrimaryKeyDef
	var indexes []*plan.IndexDef
	var refChildTbls []uint64
	var partition *plan.Partition

	cols, name2index, clusterByDef := projectColumns(tblItem.Name, coldefs)

	if tblItem.Comment != "" {
		properties = append(properties, &plan.Property{
			Key:   catalog.SystemRelAttr_Comment,
			Value: tblItem.Comment,
		})
	}

	if tblItem.ViewDef != "" {
		viewSql = &plan.ViewDef{
			View: tblItem.ViewDef,
		}
	}

	for _, def := range coldefs {
		c, ok := def.(*engine.ConstraintDef)
		if !ok {
			continue
		}
		for _, ct := range c.Cts {
			switch k := ct.(type) {
			case *engine.IndexDef:
				indexes = make([]*plan.IndexDef, len(k.Indexes))
				for i, v := range k.Indexes {
					if v != nil {
						indexes[i] = proto.Clone(v).(*plan.IndexDef)
					}
				}
			case *engine.ForeignKeyDef:
				foreignKeys = make([]*plan.ForeignKeyDef, len(k.Fkeys))
				for i, v := range k.Fkeys {
					if v != nil {
						foreignKeys[i] = proto.Clone(v).(*plan.ForeignKeyDef)
					}
				}
			case *engine.RefChildTableDef:
				refChildTbls = append([]uint64(nil), k.Tables...)
			case *engine.PrimaryKeyDef:
				if k.Pkey != nil {
					primarykey = proto.Clone(k.Pkey).(*plan.PrimaryKeyDef)
				}
			case *engine.StreamConfigsDef:
				for _, v := range k.Configs {
					if v == nil {
						properties = append(properties, nil)
					} else {
						properties = catalog.AppendStreamConfigProperties(properties, []*plan.Property{proto.Clone(v).(*plan.Property)})
					}
				}
			}
		}
	}

	if tblItem.Partitioned > 0 {
		partition = &plan.Partition{}
		err := partition.Unmarshal(([]byte)(tblItem.Partition))
		if err != nil {
			logutil.Errorf("catalog-cache error: unmarshal table partition information: %v-%v-%v, err: %v",
				tblItem.AccountId, tblItem.Id, tblItem.Name, err)
			return nil, nil
		}
	}

	properties = append(properties, &plan.Property{
		Key:   catalog.SystemRelAttr_Kind,
		Value: tblItem.Kind,
	})
	TableType = tblItem.Kind

	if tblItem.CreateSql != "" {
		properties = append(properties, &plan.Property{
			Key:   catalog.SystemRelAttr_CreateSQL,
			Value: tblItem.CreateSql,
		})
		Createsql = tblItem.CreateSql
	}

	if len(properties) > 0 {
		defs = append(defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{
					Properties: properties,
				},
			},
		})
	}

	if primarykey != nil && primarykey.PkeyColName == catalog.CPrimaryKeyColName {
		primarykey.CompPkeyCol = cloneCompoundKeyColumn(cols, catalog.CPrimaryKeyColName)
	}
	if clusterByDef != nil && util.JudgeIsCompositeClusterByColumn(clusterByDef.Name) {
		clusterByDef.CompCbkeyCol = cloneCompoundKeyColumn(cols, clusterByDef.Name)
	}

	checks := make([]*plan.CheckDef, len(tblItem.ExtraInfo.GetChecks()))
	for i, v := range tblItem.ExtraInfo.GetChecks() {
		if v != nil {
			checks[i] = proto.Clone(v).(*plan.CheckDef)
		}
	}

	// IsTemporary is session state, not a projection of the durable marker.
	// The compiler sets it only after resolving a session's temporary alias.
	return &plan.TableDef{
		TblId:            tblItem.Id,
		Name:             tblItem.Name,
		DbName:           tblItem.DatabaseName,
		Cols:             cols,
		Name2ColIndex:    name2index,
		Defs:             defs,
		TableType:        TableType,
		Createsql:        Createsql,
		Pkey:             primarykey,
		ViewSql:          viewSql,
		Fkeys:            foreignKeys,
		RefChildTbls:     refChildTbls,
		ClusterBy:        clusterByDef,
		Indexes:          indexes,
		Version:          tblItem.Version,
		DbId:             tblItem.DatabaseId,
		Partition:        partition,
		FeatureFlag:      tblItem.ExtraInfo.GetFeatureFlag(),
		AutoIncrOffset:   tblItem.ExtraInfo.GetAutoIncrOffset(),
		AutoIncrEpoch:    tblItem.ExtraInfo.GetAutoIncrEpoch(),
		AutoIdCache:      tblItem.ExtraInfo.GetAutoIdCache(),
		DefaultCharset:   tblItem.ExtraInfo.GetDefaultCharset(),
		CollationVersion: tblItem.ExtraInfo.GetCollationVersion(),
		KeyFormat:        tblItem.ExtraInfo.GetKeyFormat(),
		Checks:           checks,
		LogicalId:        tblItem.LogicalId,
	}, coldefs
}

// ReadPlanTableDef returns a read-only planner definition. Published items
// share their immutable graph; legacy items reconstruct it from their definitions.
func (item *TableItem) ReadPlanTableDef() *plan.TableDef {
	if item == nil || item.deleted {
		return nil
	}
	if item.schema != nil {
		return item.schema.planner
	}
	if item.Defs == nil {
		return nil
	}
	def, _ := getTableDef(item, item.Defs)
	return def
}

// ReplayClusterKey copies one schema under the same publication guard as column
// initialization. The caller must have applied the catalog through at before
// dispatching this frame; the cache duration is not that coverage proof.
func (cc *CatalogCache) ReplayClusterKey(account uint32, dbID, tableID uint64, name string, at timestamp.Timestamp) *readutil.ClusterKeyDescriptor {
	if cc == nil || at.IsEmpty() {
		return nil
	}
	cc.tableChange.RLock()
	defer cc.tableChange.RUnlock()
	probe := &TableItem{AccountId: account, DatabaseId: dbID, Name: name, Ts: at}
	var result *readutil.ClusterKeyDescriptor
	cc.tables.data.Ascend(probe, func(item *TableItem) bool {
		if cc.visibility != nil && !cc.visibility.CoversSince(account, at) {
			return false
		}
		if item.AccountId != account || item.DatabaseId != dbID || item.Name != name {
			return false
		}
		if item.deleted || item.Id != tableID {
			return false
		}
		if item.replayClusterKey != nil {
			key := *item.replayClusterKey
			if key.TableID != tableID || key.Version != item.Version {
				return false
			}
			key.Effective = types.TimestampToTS(item.Ts)
			key.Through = types.TimestampToTS(at)
			result = &key
		}
		return false
	})
	return result
}
