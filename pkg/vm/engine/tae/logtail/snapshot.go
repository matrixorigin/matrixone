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

package logtail

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"go.uber.org/zap"

	catalog2 "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/blockio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/compute"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
)

const (
	SnapshotTypeIdx types.Enum = iota
	SnapshotTypeCluster
	SnapshotTypeAccount
	SnapshotTypeDatabase
	SnapshotTypeTable
)

// mo_snapshot's schema
const (
	ColSnapshotId uint16 = iota
	ColSName
	ColTS
	ColLevel
	ColAccountName
	ColDatabaseName
	ColTableName
	ColObjId
)

const (
	TableInfoTypeIdx types.Enum = iota
	SnapshotTidIdx
	AObjectDelIdx
	PitrTidIdx
	IscpTidIdx
)

const MoTablesPK = "mo_tables_pk"

const (
	PitrUnitYear   = "y"
	PitrUnitMonth  = "mo"
	PitrUnitDay    = "d"
	PitrUnitHour   = "h"
	PitrUnitMinute = "m"
)

const (
	PitrLevelCluster  = "cluster"
	PitrLevelAccount  = "account"
	PitrLevelDatabase = "database"
	PitrLevelTable    = "table"
)

// pitr's schema
const (
	ColPitrId uint16 = iota
	ColPitrName
	ColPitrCreateAccount
	ColPitrCreateTime
	ColPitrModifiedTime
	ColPitrLevel
	ColPitrAccountId
	ColPitrAccountName
	ColPitrDatabaseName
	ColPitrTableName
	ColPitrObjId
	ColPitrLength
	ColPitrUnit
)

// iscp schema
const (
	ColIscpAccountId uint16 = iota
	ColIscpTableId
	ColIscpJobName
	ColIscpJobId
	ColIscpJobSpec
	ColIscpJobState
	ColIscpWatermark
	ColIscpJobStatus
	ColIscpCreateAt
	ColIscpDropAt
)

var (
	objectInfoSchemaAttr = []string{
		catalog.ObjectAttr_ObjectStats,
		catalog.EntryNode_CreateAt,
		catalog.EntryNode_DeleteAt,
		catalog2.BlockMeta_DeltaLoc,
		SnapshotAttr_TID,
	}
	objectInfoSchemaTypes = []types.Type{
		types.New(types.T_varchar, types.MaxVarcharLen, 0),
		types.New(types.T_TS, types.MaxVarcharLen, 0),
		types.New(types.T_TS, types.MaxVarcharLen, 0),
		types.New(types.T_varchar, 5000, 0),
		types.New(types.T_uint64, 0, 0),
	}

	tableInfoSchemaAttr = []string{
		catalog2.SystemColAttr_AccID,
		catalog2.SystemRelAttr_DBID,
		SnapshotAttr_TID,
		catalog2.SystemRelAttr_CreateAt,
		catalog.EntryNode_DeleteAt,
		MoTablesPK,
	}

	tableInfoSchemaTypes = []types.Type{
		types.New(types.T_uint32, 0, 0),
		types.New(types.T_uint64, 0, 0),
		types.New(types.T_uint64, 0, 0),
		types.New(types.T_TS, types.MaxVarcharLen, 0),
		types.New(types.T_TS, types.MaxVarcharLen, 0),
		types.New(types.T_varchar, types.MaxVarcharLen, 0),
	}

	snapshotSchemaTypes = []types.Type{
		types.New(types.T_uint64, 0, 0),
		types.New(types.T_varchar, types.MaxVarcharLen, 0),
		types.New(types.T_int64, 0, 0),
		types.New(types.T_enum, 0, 0),
		types.New(types.T_varchar, types.MaxVarcharLen, 0),
		types.New(types.T_varchar, types.MaxVarcharLen, 0),
		types.New(types.T_varchar, types.MaxVarcharLen, 0),
		types.New(types.T_uint64, 0, 0),
	}

	aObjectDelSchemaAttr = []string{
		catalog.EntryNode_DeleteAt,
	}

	aObjectDelSchemaTypes = []types.Type{
		types.New(types.T_TS, types.MaxVarcharLen, 0),
	}
)

// A merge can write multiple numbered files under one segment. Creation
// and retirement must match the full physical object, including its number.
type objectIndex map[objectio.ObjectId]*objectInfo

type objectInfo struct {
	stats    objectio.ObjectStats
	createAt types.TS
	deleteAt types.TS
}

type tableInfo struct {
	accountID uint32
	dbID      uint64
	tid       uint64
	createAt  types.TS
	deleteAt  types.TS
	pk        string
}

var (
	branchOriginCatalogKey   = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.MO_BRANCH_ORIGIN}.ErrString(nil)
	branchMetadataCatalogKey = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.MO_BRANCH_METADATA}.ErrString(nil)
)

func (table *tableInfo) isBranchHistoryCatalog() bool {
	return table.pk == branchOriginCatalogKey || table.pk == branchMetadataCatalogKey
}

// SnapshotInfo represents snapshot information at different levels
// Shared structure for both PITR and Snapshot functionality
type SnapshotInfo struct {
	cluster  []types.TS
	account  map[uint32][]types.TS
	database map[uint64][]types.TS
	tables   map[uint64][]types.TS
}

// PitrInfo is an alias for backward compatibility
type PitrInfo = SnapshotInfo

func NewPitrInfo() *PitrInfo {
	return &PitrInfo{
		cluster:  make([]types.TS, 1),
		account:  make(map[uint32][]types.TS),
		database: make(map[uint64][]types.TS),
		tables:   make(map[uint64][]types.TS),
	}
}

func NewSnapshotInfo() *SnapshotInfo {
	return &SnapshotInfo{
		cluster:  make([]types.TS, 0),
		account:  make(map[uint32][]types.TS),
		database: make(map[uint64][]types.TS),
		tables:   make(map[uint64][]types.TS),
	}
}

func (p *SnapshotInfo) IsEmpty() bool {
	return len(p.cluster) == 0 &&
		len(p.account) == 0 &&
		len(p.database) == 0 &&
		len(p.tables) == 0
}

// GetTS returns the earliest applicable timestamp for PITR usage
// For PITR, we only need the first (earliest) timestamp from each level
func (p *SnapshotInfo) GetTS(
	accountID uint32,
	dbID uint64,
	tableID uint64,
) (ts types.TS) {
	// Get the first cluster timestamp (for PITR)
	if len(p.cluster) > 0 {
		ts = p.cluster[0]
	}

	// Get the first account timestamp
	if accountTSList := p.account[accountID]; len(accountTSList) > 0 {
		accountTS := accountTSList[0]
		if ts.IsEmpty() || accountTS.LT(&ts) {
			ts = accountTS
		}
	}

	// Get the first database timestamp
	if dbTSList := p.database[dbID]; len(dbTSList) > 0 {
		dbTS := dbTSList[0]
		if ts.IsEmpty() || dbTS.LT(&ts) {
			ts = dbTS
		}
	}

	// Get the first table timestamp
	if tableTSList := p.tables[tableID]; len(tableTSList) > 0 {
		tableTS := tableTSList[0]
		if ts.IsEmpty() || tableTS.LT(&ts) {
			ts = tableTS
		}
	}
	return
}

// GetSnapshotsByLevel returns all snapshots for a specific level and object ID
func (p *SnapshotInfo) GetSnapshotsByLevel(level string, objID uint64) []types.TS {
	switch level {
	case PitrLevelCluster:
		return p.cluster
	case PitrLevelAccount:
		return p.account[uint32(objID)]
	case PitrLevelDatabase:
		return p.database[objID]
	case PitrLevelTable:
		return p.tables[objID]
	default:
		return nil
	}
}

func (p *SnapshotInfo) MinTS() (ts types.TS) {
	// find the minimum cluster ts
	for _, clusterTS := range p.cluster {
		if ts.IsEmpty() || clusterTS.LT(&ts) {
			ts = clusterTS
		}
	}

	// find the minimum account ts
	for _, tsList := range p.account {
		for _, accountTS := range tsList {
			if ts.IsEmpty() || accountTS.LT(&ts) {
				ts = accountTS
			}
		}
	}

	// find the minimum database ts
	for _, tsList := range p.database {
		for _, dbTS := range tsList {
			if ts.IsEmpty() || dbTS.LT(&ts) {
				ts = dbTS
			}
		}
	}

	// find the minimum table ts
	for _, tsList := range p.tables {
		for _, tableTS := range tsList {
			if ts.IsEmpty() || tableTS.LT(&ts) {
				ts = tableTS
			}
		}
	}
	return
}

func (p *SnapshotInfo) ToTsList() []types.TS {
	var totalCount int
	totalCount += len(p.cluster)
	for _, tsList := range p.account {
		totalCount += len(tsList)
	}
	for _, tsList := range p.database {
		totalCount += len(tsList)
	}
	for _, tsList := range p.tables {
		totalCount += len(tsList)
	}

	result := make([]types.TS, 0, totalCount)

	// Add cluster timestamps
	result = append(result, p.cluster...)

	// Add account timestamps
	for _, tsList := range p.account {
		result = append(result, tsList...)
	}

	// Add database timestamps
	for _, tsList := range p.database {
		result = append(result, tsList...)
	}

	// Add table timestamps
	for _, tsList := range p.tables {
		result = append(result, tsList...)
	}

	return result
}

// Special table information structure, used to process special tables such as PITR and ISCP
type specialTableInfo struct {
	tid        uint64
	objects    objectIndex
	tombstones objectIndex
}

func (st *specialTableInfo) init() {
	st.objects = make(objectIndex)
	st.tombstones = make(objectIndex)
}

func (st *specialTableInfo) reset() {
	st.objects = nil
	st.tombstones = nil
	st.init()
}

func (st *specialTableInfo) trim() {
	for id, info := range st.objects {
		if !info.deleteAt.IsEmpty() {
			delete(st.objects, id)
		}
	}
	for id, info := range st.tombstones {
		if !info.deleteAt.IsEmpty() {
			delete(st.tombstones, id)
		}
	}
}

func (st *specialTableInfo) getTombstonesStats() []objectio.ObjectStats {
	tombstonesStats := make([]objectio.ObjectStats, 0)
	for _, obj := range st.tombstones {
		tombstonesStats = append(tombstonesStats, obj.stats)
	}
	return tombstonesStats
}

// General object processing functions
func (st *specialTableInfo) processObjects(
	ctx context.Context,
	fs fileservice.FileService,
	idxes []uint16,
	ds *BackupDeltaLocDataSource,
	mp *mpool.MPool,
	processor func(bat *batch.Batch, r int) error,
) error {
	for _, object := range st.objects {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		default:
		}
		location := object.stats.ObjectLocation()
		name := object.stats.ObjectName()
		for i := uint32(0); i < object.stats.BlkCnt(); i++ {
			loc := objectio.BuildLocation(name, location.Extent(), 0, uint16(i))
			blk := objectio.BlockInfo{
				BlockID: *objectio.BuildObjectBlockid(name, uint16(i)),
				MetaLoc: objectio.ObjectLocation(loc),
			}

			bat, _, err := blockio.BlockDataReadBackup(ctx, &blk, ds, idxes, types.TS{}, fs)
			if err != nil {
				return err
			}
			defer bat.Clean(mp)

			for r := 0; r < bat.Vecs[0].Length(); r++ {
				if err := processor(bat, r); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (objects objectIndex) clone() objectIndex {
	cloned := make(objectIndex, len(objects))
	for id, info := range objects {
		if info == nil {
			continue
		}
		copyInfo := *info
		cloned[id] = &copyInfo
	}
	return cloned
}

func (st *specialTableInfo) clone() *specialTableInfo {
	return &specialTableInfo{
		tid:        st.tid,
		objects:    st.objects.clone(),
		tombstones: st.tombstones.clone(),
	}
}

type SnapshotMeta struct {
	sync.RWMutex

	// all objects&tombstones in the mo_snapshots table, because there
	// will be multiple mo_snapshots, so here is a map, the key is tid.
	objects    map[uint64]objectIndex
	tombstones map[uint64]objectIndex

	aobjDelTsMap map[types.TS]struct{} // used for filering out transferred tombstones

	// Appendable mo_tables objects whose retirement has not passed the scan watermark.
	pendingCatalog specialTableInfo
	pitr           specialTableInfo
	iscp           specialTableInfo

	// tables records all the table information of mo, the key is account id,
	// and the map is the mapping of table id and table information.
	//
	// tables is used to facilitate the use of an account id to obtain
	// all table information under the account.
	tables map[uint32]map[uint64]*tableInfo

	// tableIDIndex records all the index information of mo, the key is
	// account id, and the value is the tableInfo
	tableIDIndex map[uint64]*tableInfo

	// tablePKIndex records all the index information of mo, the key is
	// the mo_table pk, and the value is the tableInfo
	tablePKIndex map[string][]*tableInfo

	// the key of snapshotTableIDs is the table id of a snapshot table
	// each account has one dedicated snapshot table
	snapshotTableIDs map[uint64]struct{}
}

func NewSnapshotMeta() *SnapshotMeta {
	meta := &SnapshotMeta{
		objects:          make(map[uint64]objectIndex),
		tombstones:       make(map[uint64]objectIndex),
		aobjDelTsMap:     make(map[types.TS]struct{}),
		tables:           make(map[uint32]map[uint64]*tableInfo),
		tableIDIndex:     make(map[uint64]*tableInfo),
		snapshotTableIDs: make(map[uint64]struct{}),
		tablePKIndex:     make(map[string][]*tableInfo),
	}
	meta.pendingCatalog.init()
	meta.pitr.init()
	meta.iscp.init()
	return meta
}

// ApplyScan publishes the catalog, its pending objects and the snapshot
// indexes together only after the GC window is durable. The cleaner serializes
// writers. Readers may keep using the previous state while the scan does I/O.
func (sm *SnapshotMeta) ApplyScan(rebuild bool, scan func(*SnapshotMeta) error) error {
	var next *SnapshotMeta
	if rebuild {
		next = NewSnapshotMeta()
	} else {
		sm.RLock()
		next = sm.cloneForScanLocked()
		sm.RUnlock()
	}
	if err := scan(next); err != nil {
		return err
	}
	sm.Lock()
	defer sm.Unlock()
	sm.objects, sm.tombstones = next.objects, next.tombstones
	sm.aobjDelTsMap, sm.snapshotTableIDs = next.aobjDelTsMap, next.snapshotTableIDs
	sm.pendingCatalog, sm.pitr, sm.iscp = next.pendingCatalog, next.pitr, next.iscp
	sm.tables, sm.tableIDIndex, sm.tablePKIndex = next.tables, next.tableIDIndex, next.tablePKIndex
	return nil
}

// Copy once per scan window, preserving shared tableInfo pointers across its
// three indexes. A drop applied through the primary key must be visible by ID.
func (sm *SnapshotMeta) cloneForScanLocked() *SnapshotMeta {
	next := &SnapshotMeta{
		objects:          copyObjectsLocked(sm.objects),
		tombstones:       copyObjectsLocked(sm.tombstones),
		aobjDelTsMap:     maps.Clone(sm.aobjDelTsMap),
		snapshotTableIDs: maps.Clone(sm.snapshotTableIDs),
		pendingCatalog:   *sm.pendingCatalog.clone(),
		pitr:             *sm.pitr.clone(),
		iscp:             *sm.iscp.clone(),
		tables:           make(map[uint32]map[uint64]*tableInfo, len(sm.tables)),
		tableIDIndex:     make(map[uint64]*tableInfo, len(sm.tableIDIndex)),
		tablePKIndex:     make(map[string][]*tableInfo, len(sm.tablePKIndex)),
	}
	copies := make(map[*tableInfo]*tableInfo, len(sm.tableIDIndex))
	clone := func(info *tableInfo) *tableInfo {
		if c := copies[info]; c != nil {
			return c
		}
		c := *info
		copies[info] = &c
		return &c
	}
	for account, tables := range sm.tables {
		next.tables[account] = make(map[uint64]*tableInfo, len(tables))
		for id, info := range tables {
			next.tables[account][id] = clone(info)
		}
	}
	for id, info := range sm.tableIDIndex {
		next.tableIDIndex[id] = clone(info)
	}
	for key, history := range sm.tablePKIndex {
		items := make([]*tableInfo, len(history))
		for i, info := range history {
			items[i] = clone(info)
		}
		next.tablePKIndex[key] = items
	}
	return next
}

func copyObjectsLocked(
	objects map[uint64]objectIndex,
) map[uint64]objectIndex {
	newMap := make(map[uint64]objectIndex, len(objects))
	for tid, idx := range objects {
		newMap[tid] = idx.clone()
	}
	return newMap
}

func IsMoTable(tid uint64) bool {
	return tid == catalog2.MO_TABLES_ID
}

type tombstone struct {
	targetID uint64
	rowid    types.Rowid
	pk       string
	ts       types.TS
}

func (sm *SnapshotMeta) updateTableInfo(
	ctx context.Context,
	fs fileservice.FileService,
	data *CKPReader, startts, endts types.TS, compacted bool,
) error {
	// Keep active appendable objects for later appends without a new checkpoint row.
	tObjects := sm.pendingCatalog.objects
	tTombstones := sm.pendingCatalog.tombstones
	// A compacted checkpoint can retain a flushed replacement after the
	// original appendable object has been reclaimed. Incrementals only need
	// the MVCC events, never the replacement rows.
	var baseline specialTableInfo
	var versions catalogVersions
	if compacted {
		versions = make(catalogVersions)
		baseline.init()
	}
	err := data.ForEachRow(ctx, func(
		_ uint32, _, tid uint64, kind int8, stats objectio.ObjectStats, created, dropped types.TS, _ types.Rowid,
	) error {
		if !IsMoTable(tid) {
			return nil
		}
		switch kind {
		case ckputil.ObjectType_Data:
			if stats.GetAppendable() {
				recordCatalogObject(tObjects, stats, created, dropped)
			} else if compacted {
				recordCatalogObject(baseline.objects, stats, created, dropped)
			}
		case ckputil.ObjectType_Tombstone:
			if stats.GetAppendable() {
				recordCatalogObject(tTombstones, stats, created, dropped)
			}
			if compacted {
				recordCatalogObject(baseline.tombstones, stats, created, dropped)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	orderedInfos := make([]*objectInfo, 0, len(tObjects))
	for _, info := range tObjects {
		orderedInfos = append(orderedInfos, info)
	}
	slices.SortFunc(orderedInfos, func(a, b *objectInfo) int {
		return a.createAt.Compare(&b.createAt)
	})

	for _, obj := range orderedInfos {
		if obj.stats.BlkCnt() != 1 {
			logutil.Warn("GC-PANIC-UPDATE-TABLE-P1",
				zap.String("object", obj.stats.ObjectName().String()),
				zap.Uint32("blkCnt", obj.stats.BlkCnt()))
		}
		if !obj.deleteAt.IsEmpty() {
			sm.aobjDelTsMap[obj.deleteAt] = struct{}{}
		}
		objectBat, _, err := ioutil.LoadOneBlock(
			ctx,
			fs,
			obj.stats.ObjectLocation(),
			objectio.SchemaData,
		)
		if err != nil {
			return err
		}
		var cols [len(catalogRowColumns)]*vector.Vector
		for j, idx := range catalogRowColumns {
			cols[j] = objectBat.Vecs[idx]
		}
		creates := vector.MustFixedColWithTypeCheck[types.TS](objectBat.Vecs[len(objectBat.Vecs)-1])
		hasPending := false
		for i, createAt := range creates {
			if createAt.GT(&endts) {
				hasPending = true
				continue
			}
			if createAt.LT(&startts) {
				continue
			}
			if err := sm.applyCatalogRow(cols[:], i, createAt, versions); err != nil {
				return err
			}
		}
		if !hasPending && !obj.deleteAt.IsEmpty() && !obj.deleteAt.GT(&endts) {
			delete(tObjects, *obj.stats.ObjectName().ObjectId())
		}
	}

	deleteRows := make([]tombstone, 0)
	for id, obj := range tTombstones {
		if obj.stats.BlkCnt() != 1 {
			logutil.Warn("GC-PANIC-UPDATE-TABLE-P4",
				zap.String("object", obj.stats.ObjectName().String()),
				zap.Uint32("blk-cnt", obj.stats.BlkCnt()))
		}
		objectBat, _, err := ioutil.LoadOneBlock(
			ctx,
			fs,
			obj.stats.ObjectLocation(),
			objectio.SchemaData,
		)
		if err != nil {
			return err
		}

		commitTSs := vector.MustFixedColWithTypeCheck[types.TS](objectBat.Vecs[len(objectBat.Vecs)-1])
		rowIDs := vector.MustFixedColWithTypeCheck[types.Rowid](objectBat.Vecs[0])
		hasPending := false
		for i, commitTs := range commitTSs {
			if commitTs.GT(&endts) {
				hasPending = true
				continue
			}
			if commitTs.LT(&startts) {
				continue
			}
			if _, ok := sm.aobjDelTsMap[commitTs]; ok {
				continue
			}
			pk, _, _, err := types.DecodeTuple(objectBat.Vecs[1].GetRawBytesAt(i))
			if err != nil {
				return err
			}
			deleteRows = append(deleteRows, tombstone{rowid: rowIDs[i], pk: pk.ErrString(nil), ts: commitTs})
		}
		if !hasPending && !obj.deleteAt.IsEmpty() && !obj.deleteAt.GT(&endts) {
			delete(tTombstones, id)
		}
	}
	slices.SortFunc(deleteRows, func(a, b tombstone) int {
		return a.ts.Compare(&b.ts)
	})

	var visible map[string]*tableInfo
	if compacted {
		visible = make(map[string]*tableInfo)
		if err := sm.restoreFlushedTables(ctx, fs, data.mp, endts, &baseline, deleteRows, visible); err != nil {
			return err
		}
		for pk, queue := range sm.tablePKIndex {
			if len(queue) > 1 {
				versions.boundReusedName(queue, visible[pk], endts)
			}
		}
	}
	for _, row := range deleteRows {
		queue := sm.tablePKIndex[row.pk]
		if len(queue) == 0 {
			if queue != nil {
				logutil.Warn("GC-PANIC-UPDATE-TABLE-P5",
					zap.String("pk", row.pk),
					zap.String("rowid", row.rowid.String()),
					zap.String("commit", row.ts.ToString()),
					zap.String("start", startts.ToString()),
					zap.String("end", endts.ToString()))
			}
			continue
		}
		// A missing delete must not consume the next generation's DROP.
		for compacted && len(queue) > 1 && queue[0].deleteAt.LT(&row.ts) {
			queue = queue[1:]
		}
		table := queue[0]
		if compacted {
			// A tombstone can outlive its target. It cannot remove a later
			// CREATE or the replacement committed by the same ALTER.
			created := versions.createdAt(table)
			if created.IsEmpty() || !created.LT(&row.ts) {
				continue
			}
			if row.targetID != 0 && row.targetID != table.tid {
				continue
			}
			// A visible flushed row survives even if only the previous
			// CREATE remains in the appendable history.
			if visible[row.pk] == table {
				continue
			}
		}
		if !compacted && !table.deleteAt.IsEmpty() && table.deleteAt.GT(&row.ts) {
			logutil.Warn("GC-PANIC-UPDATE-TABLE-P6",
				zap.Uint64("tid", table.tid),
				zap.String("old-delete-at", table.deleteAt.ToString()),
				zap.String("new-delete-at", row.ts.ToString()))
		}
		table.deleteAt = row.ts
		sm.tablePKIndex[row.pk] = queue[1:]
		// Incremental replay can begin with only the DROP of an earlier name.
		if !compacted && len(queue) == 1 {
			if current := sm.tableIDIndex[table.tid]; current != nil && current.pk == table.pk {
				sm.tableIDIndex[table.tid] = table
				sm.tables[table.accountID][table.tid] = table
			}
		}
	}

	for pkIndex, tInfos := range sm.tablePKIndex {
		if compacted && len(tInfos) > 1 {
			// Only the last binding can be live. The ID index retains history.
			sm.tablePKIndex[pkIndex] = tInfos[len(tInfos)-1:]
			continue
		}
		if len(tInfos) > 1 {
			logutil.Warn(
				"GC-PANIC-UPDATE-TABLE-P7",
				zap.String("table", pkIndex),
				zap.Int("len", len(tInfos)),
			)
		}
		if len(tInfos) == 0 {
			continue
		}
		tInfos[0].deleteAt = types.TS{}
	}
	return nil
}

func recordCatalogObject(objects objectIndex, stats objectio.ObjectStats, create, drop types.TS) {
	id := *stats.ObjectName().ObjectId()
	obj := objects[id]
	if obj == nil {
		obj = &objectInfo{}
		objects[id] = obj
	}
	obj.stats = stats
	if !create.IsEmpty() {
		obj.createAt = create
	}
	if !drop.IsEmpty() {
		obj.deleteAt = drop
	}
}

// An immutable mo_tables block can be the last record of a dropped table.
// Read it once, keeping masked and retired rows out of the live name index.
// A visible row supplies the current name even if its CREATE was collected.
func (sm *SnapshotMeta) restoreFlushedTables(
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool, end types.TS, baseline *specialTableInfo,
	deletes []tombstone, visible map[string]*tableInfo,
) error {
	targets := make(map[types.Blockid][]*tombstone)
	for i := range deletes {
		row := &deletes[i]
		// Track pending deletes even when only one CREATE survived.
		visible[row.pk] = nil
		if baseline.objects[*row.rowid.BorrowObjectID()] != nil {
			bid := row.rowid.CloneBlockID()
			targets[bid] = append(targets[bid], row)
		}
	}

	var tombstones []objectio.ObjectStats
	for _, obj := range baseline.tombstones {
		if obj.deleteAt.IsEmpty() {
			tombstones = append(tombstones, obj.stats)
		}
	}
	ds := NewSnapshotDataSource(ctx, fs, end, tombstones)
	history := make(map[uint64]*tableInfo)
	for _, obj := range baseline.objects {
		for block := uint32(0); block < obj.stats.BlkCnt(); block++ {
			bid := obj.stats.ConstructBlockId(uint16(block))
			if err := sm.restoreCatalogBlock(ctx, fs, mp, obj, uint16(block), ds, history, targets[bid], visible); err != nil {
				return err
			}
		}
	}
	for tid, table := range history {
		if sm.tableIDIndex[tid] == nil {
			sm.indexTable(table)
		}
	}
	return nil
}

func (sm *SnapshotMeta) restoreCatalogBlock(
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool, obj *objectInfo, block uint16,
	ds *BackupDeltaLocDataSource, history map[uint64]*tableInfo, deletes []*tombstone, visible map[string]*tableInfo,
) error {
	loc := obj.stats.ObjectLocation()
	loc.SetID(block)
	b, _, err := ioutil.LoadOneBlockWithIndex(ctx, fs, catalogRowColumns[:], loc, objectio.SchemaData)
	if err != nil {
		return err
	}
	defer b.Clean(mp)
	var masked objectio.Bitmap
	if obj.deleteAt.IsEmpty() && len(ds.tombstones) > 0 {
		bid := obj.stats.ConstructBlockId(block)
		masked, err = ds.GetTombstones(ctx, &bid)
		if err != nil {
			return err
		}
		defer masked.Release()
	}
	ids := vector.MustFixedColWithTypeCheck[uint64](b.Vecs[0])
	for _, row := range deletes {
		offset := row.rowid.GetRowOffset()
		if int(offset) >= len(ids) {
			return moerr.NewInternalErrorf(ctx, "invalid mo_tables tombstone offset %d", offset)
		}
		row.targetID = ids[offset]
	}
	for i, tid := range ids {
		// Physical retirement and the checkpoint horizon are upper bounds
		// on visibility. Neither tells us when the original DDL committed.
		until := obj.deleteAt
		if until.IsEmpty() && masked.Contains(uint64(i)) {
			until = ds.ts
		}
		if until.IsEmpty() {
			if err := sm.applyCatalogRow(b.Vecs, i, types.TS{}, nil); err != nil {
				return err
			}
			table := sm.tableIDIndex[tid]
			if _, pending := visible[table.pk]; pending || len(sm.tablePKIndex[table.pk]) > 1 {
				visible[table.pk] = table
			}
			continue
		}
		if sm.tableIDIndex[tid] != nil {
			continue
		}
		if prev := history[tid]; prev != nil && !until.GT(&prev.deleteAt) {
			continue
		}
		table, err := decodeCatalogRow(b.Vecs, i)
		if err != nil {
			return err
		}
		table.deleteAt = until
		history[tid] = table
	}
	return nil
}

var catalogRowColumns = [...]uint16{
	catalog2.MO_TABLES_REL_ID_IDX, catalog2.MO_TABLES_ACCOUNT_ID_IDX, catalog2.MO_TABLES_RELDATABASE_ID_IDX,
	catalog2.MO_TABLES_REL_NAME_IDX, catalog2.MO_TABLES_RELDATABASE_IDX, catalog2.MO_TABLES_CPKEY_IDX,
}

func decodeCatalogRow(cols []*vector.Vector, i int) (*tableInfo, error) {
	tuple, _, _, err := types.DecodeTuple(cols[5].GetRawBytesAt(i))
	if err != nil {
		return nil, err
	}
	return &tableInfo{
		tid:       vector.MustFixedColWithTypeCheck[uint64](cols[0])[i],
		accountID: vector.MustFixedColWithTypeCheck[uint32](cols[1])[i],
		dbID:      vector.MustFixedColWithTypeCheck[uint64](cols[2])[i],
		pk:        tuple.ErrString(nil),
	}, nil
}

func (sm *SnapshotMeta) indexTable(table *tableInfo) {
	if sm.tables[table.accountID] == nil {
		sm.tables[table.accountID] = make(map[uint64]*tableInfo)
	}
	sm.tables[table.accountID][table.tid] = table
	sm.tableIDIndex[table.tid] = table
}

func (sm *SnapshotMeta) unbindTable(table *tableInfo) {
	queue := slices.DeleteFunc(sm.tablePKIndex[table.pk], func(old *tableInfo) bool {
		return old.tid == table.tid
	})
	if len(queue) == 0 {
		delete(sm.tablePKIndex, table.pk)
	} else {
		sm.tablePKIndex[table.pk] = queue
	}
}

// A compacted checkpoint can retain different subsets of CREATEs and
// deletes. For a repeated table ID, only the latest catalog row can still
// be dropped. Keep its timestamp separate from the logical table lifetime
// used by snapshots. Single-version tables need no extra entry.
type catalogVersions map[*tableInfo]types.TS

func (v catalogVersions) createdAt(table *tableInfo) types.TS {
	if ts, ok := v[table]; ok {
		return ts
	}
	return table.createAt
}

// Compaction may retain a CREATE after losing its DROP. Name reuse
// bounds the previous binding's lifetime without discarding snapshot history.
// A visible flushed row owns the name at the checkpoint boundary. Its
// table may predate the previous owner, so sort only historical bindings.
func (v catalogVersions) boundReusedName(queue []*tableInfo, live *tableInfo, end types.TS) {
	history := queue
	if i := slices.Index(queue, live); i >= 0 {
		copy(queue[i:], queue[i+1:])
		queue[len(queue)-1] = live
		history = queue[:len(queue)-1]
	}
	boundary := func(table *tableInfo) types.TS {
		ts := v.createdAt(table)
		if table == live || ts.IsEmpty() {
			return end
		}
		return ts
	}
	slices.SortStableFunc(history, func(a, b *tableInfo) int {
		x, y := boundary(a), boundary(b)
		return x.Compare(&y)
	})
	for i := 1; i < len(queue); i++ {
		queue[i-1].deleteAt = boundary(queue[i])
	}
}

// Repeated CREATEs for one ID and name describe one binding. Enqueuing
// the same pointer for each would require every intermediate delete to survive.
func (v catalogVersions) recordAlter(table *tableInfo, ts types.TS) {
	latest := v.createdAt(table)
	if ts.GT(&latest) {
		latest = ts
	}
	v[table] = latest
	if ts.LT(&table.createAt) {
		table.createAt = ts
	}
}

func (sm *SnapshotMeta) applyCatalogRow(cols []*vector.Vector, i int, createAt types.TS, versions catalogVersions) error {
	table, err := decodeCatalogRow(cols, i)
	if err != nil {
		return err
	}
	tid, account, pk := table.tid, table.accountID, table.pk
	name, dbName := cols[3].GetStringAt(i), cols[4].GetStringAt(i)
	if dbName == catalog2.MO_CATALOG && name == catalog2.MO_SNAPSHOTS {
		sm.snapshotTableIDs[tid] = struct{}{}
		logutil.Info(
			"UpdateSnapTable-P1",
			zap.Uint64("tid", tid),
			zap.Uint32("account", account),
			zap.String("create-at", createAt.ToString()),
		)
	}
	if dbName == catalog2.MO_CATALOG && name == catalog2.MO_PITR {
		if sm.pitr.tid > 0 && sm.pitr.tid != tid {
			logutil.Warn(
				"GC-PANIC-UPDATE-TABLE-P2",
				zap.Uint64("tid", tid),
				zap.Uint64("old-tid", sm.pitr.tid),
			)
			sm.pitr.reset()
		}
		sm.pitr.tid = tid
	}
	if dbName == catalog2.MO_CATALOG && name == catalog2.MO_ISCP_LOG {
		if sm.iscp.tid > 0 && sm.iscp.tid != tid {
			logutil.Warn(
				"GC-PANIC-UPDATE-TABLE-P2-ISCP",
				zap.Uint64("tid", tid),
				zap.Uint64("old-tid", sm.iscp.tid),
			)
			sm.iscp.reset()
		}
		sm.iscp.tid = tid
	}
	tInfo := sm.tables[account][tid]
	if tInfo != nil {
		// A visible immutable row has no DDL timestamp. It supplies the
		// current binding, while the original CREATE bounds snapshot history.
		flushed := createAt.IsEmpty()
		if tInfo.pk == pk && flushed {
			return nil
		}
		if tInfo.pk == pk && versions != nil {
			versions.recordAlter(tInfo, createAt)
			return nil
		}
		if flushed || versions != nil {
			// Compaction may omit either half of a rename. Retire the old
			// binding even without its delete, preserving any new owner.
			sm.unbindTable(tInfo)
			if flushed {
				createAt = tInfo.createAt
			} else {
				versions[table] = createAt
			}
		}
		if tInfo.createAt.GT(&createAt) {
			logutil.Warn("GC-PANIC-UPDATE-TABLE-P3",
				zap.Uint64("tid", tid),
				zap.String("name", pk),
				zap.String("old-create-at", tInfo.createAt.ToString()),
				zap.String("new-create-at", createAt.ToString()))
			tInfo.createAt = createAt
		}
		if tInfo.pk == pk {
			sm.tablePKIndex[pk] = append(sm.tablePKIndex[pk], tInfo)
			return nil
		}
		createAt = tInfo.createAt
	}
	table.createAt = createAt
	sm.indexTable(table)
	sm.tablePKIndex[pk] = append(sm.tablePKIndex[pk], table)
	return nil
}

func collectObjects(
	ctx context.Context,
	objects *map[uint64]objectIndex,
	objects2 *objectIndex,
	objects3 *objectIndex,
	data *CKPReader,
	objType int8,
	collector func(
		*map[uint64]objectIndex,
		*objectIndex,
		*objectIndex,
		uint64,
		objectio.ObjectStats,
		types.TS, types.TS,
	),
) error {
	return data.ForEachRow(
		ctx,
		func(
			account uint32,
			dbid, table uint64,
			objectType int8,
			objectStats objectio.ObjectStats,
			createTS, deleteTS types.TS,
			rowID types.Rowid,
		) error {
			if objectType == objType {
				collector(objects, objects2, objects3, table, objectStats, createTS, deleteTS)
			}
			return nil
		},
	)
}

func (sm *SnapshotMeta) Update(
	ctx context.Context,
	fs fileservice.FileService,
	data *CKPReader,
	startts, endts types.TS,
	taskName string,
) (err error) {
	return sm.update(ctx, fs, data, startts, endts, taskName, false)
}

// UpdateCompacted rebuilds a baseline when the original increments are gone.
func (sm *SnapshotMeta) UpdateCompacted(
	ctx context.Context, fs fileservice.FileService, data *CKPReader, startts, endts types.TS, taskName string,
) error {
	return sm.update(ctx, fs, data, startts, endts, taskName, true)
}

func (sm *SnapshotMeta) update(
	ctx context.Context, fs fileservice.FileService, data *CKPReader, startts, endts types.TS,
	taskName string, compacted bool,
) (err error) {
	sm.Lock()
	defer sm.Unlock()

	start := time.Now()
	defer func() {
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
		}
		logger(
			"GC-SnapshotMeta-Update",
			zap.Error(err),
			zap.Duration("cost", time.Since(start)),
			zap.String("start-ts", startts.ToString()),
			zap.String("end-ts", endts.ToString()),
			zap.String("task", taskName),
		)
	}()

	if err = sm.updateTableInfo(
		ctx,
		fs,
		data,
		startts,
		endts,
		compacted,
	); err != nil {
		return
	}

	if len(sm.snapshotTableIDs) == 0 && sm.pitr.tid == 0 && sm.iscp.tid == 0 {
		return
	}

	collector := func(
		objects1 *map[uint64]objectIndex,
		objects2 *objectIndex,
		objects3 *objectIndex,
		tid uint64,
		stats objectio.ObjectStats,
		createTS types.TS, deleteTS types.TS,
	) {
		mapFun := func(
			objects1 objectIndex,
		) {
			if objects1 == nil {
				objects1 = make(objectIndex)
			}
			id := *stats.ObjectName().ObjectId()
			if objects1[id] == nil {
				objects1[id] = &objectInfo{
					stats:    stats,
					createAt: createTS,
					deleteAt: deleteTS,
				}
				logutil.Info(
					"GC-SnapshotMeta-Update-Collector",
					zap.Uint64("table-id", tid),
					zap.String("object-name", id.String()),
					zap.String("create-at", createTS.ToString()),
					zap.String("task", taskName),
				)

				return
			}
			if !deleteTS.IsEmpty() && objects1[id].deleteAt.IsEmpty() {
				// Snapshot readers and the previous scan may share this entry.
				updated := *objects1[id]
				updated.deleteAt = deleteTS
				objects1[id] = &updated
				logutil.Info(
					"GC-SnapshotMeta-Update-Collector",
					zap.Uint64("table-id", tid),
					zap.String("object-name", id.String()),
					zap.String("delete-at", deleteTS.ToString()),
				)
			}
		}
		if tid == sm.pitr.tid {
			mapFun(*objects2)
		}
		if tid == sm.iscp.tid {
			mapFun(*objects3)
		}
		if _, ok := sm.snapshotTableIDs[tid]; !ok {
			return
		}
		if (*objects1)[tid] == nil {
			(*objects1)[tid] = make(objectIndex)
		}
		mapFun((*objects1)[tid])
	}
	if err = collectObjects(
		ctx,
		&sm.objects,
		&sm.pitr.objects,
		&sm.iscp.objects,
		data,
		ckputil.ObjectType_Data,
		collector,
	); err != nil {
		return err
	}
	if err = collectObjects(
		ctx,
		&sm.tombstones,
		&sm.pitr.tombstones,
		&sm.iscp.tombstones,
		data,
		ckputil.ObjectType_Tombstone,
		collector,
	); err != nil {
		return err
	}

	trimList := func(
		objects map[uint64]objectIndex,
		objects2 objectIndex) {
		for _, objs := range objects {
			for id, info := range objs {
				if !info.deleteAt.IsEmpty() {
					delete(objs, id)
				}
			}
		}
		for id, info := range objects2 {
			if !info.deleteAt.IsEmpty() {
				delete(objects2, id)
			}
		}
	}

	// Cleaning up common objects and tombstones
	trimList(sm.objects, nil)
	trimList(sm.tombstones, nil)

	// Clean up special table objects and tombstones
	sm.pitr.trim()
	sm.iscp.trim()
	return
}

func NewSnapshotDataSource(
	ctx context.Context,
	fs fileservice.FileService,
	ts types.TS,
	stats []objectio.ObjectStats,
) *BackupDeltaLocDataSource {
	ds := make(map[string]*objData)
	return &BackupDeltaLocDataSource{
		ctx:        ctx,
		fs:         fs,
		ts:         ts,
		ds:         ds,
		tombstones: stats,
		needShrink: false,
	}
}

func (sm *SnapshotMeta) GetSnapshot(
	ctx context.Context,
	sid string,
	fs fileservice.FileService,
	mp *mpool.MPool,
	extraClusterTS ...types.TS,
) (*SnapshotInfo, error) {
	var err error

	start := time.Now()
	defer func() {
		logger := logutil.Info
		if err != nil {
			logger = logutil.Error
		}
		logger(
			"GetSnapshot",
			zap.Error(err),
			zap.Duration("cost", time.Since(start)),
		)
	}()

	sm.RLock()
	objects := copyObjectsLocked(sm.objects)
	tombstones := copyObjectsLocked(sm.tombstones)
	sm.RUnlock()
	snapshotInfo := NewSnapshotInfo()
	idxes := []uint16{ColTS, ColLevel, ColObjId}
	colTypes := []types.Type{
		snapshotSchemaTypes[ColTS],
		snapshotSchemaTypes[ColLevel],
		snapshotSchemaTypes[ColObjId],
	}
	for tid, objMap := range objects {
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		default:
		}
		tombstonesStats := make([]objectio.ObjectStats, 0)
		for tombstoneTid, tombstoneMap := range tombstones {
			if tombstoneTid != tid {
				continue
			}
			for _, object := range tombstoneMap {
				tombstonesStats = append(tombstonesStats, object.stats)
			}
			break
		}
		ckpTS := types.BuildTS(time.Now().UTC().UnixNano(), 0)
		ds := NewSnapshotDataSource(ctx, fs, ckpTS, tombstonesStats)
		for _, object := range objMap {
			for i := uint32(0); i < object.stats.BlkCnt(); i++ {
				blk := object.stats.ConstructBlockInfo(uint16(i))
				buildBatch := func() *batch.Batch {
					result := batch.NewWithSize(len(colTypes))
					for i, typ := range colTypes {
						result.Vecs[i] = vector.NewVec(typ)
					}
					return result
				}

				bat := buildBatch()
				defer bat.Clean(mp)
				if bat, _, err = blockio.BlockDataReadBackup(
					ctx, &blk, ds, idxes, types.TS{}, fs,
				); err != nil {
					return nil, err
				}
				tsList := vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0])
				typeList := vector.MustFixedColWithTypeCheck[types.Enum](bat.Vecs[1])
				acctList := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[2])
				for r := 0; r < bat.Vecs[0].Length(); r++ {
					ts := tsList[r]
					snapTs := types.BuildTS(ts, 0)
					objId := acctList[r]
					snapshotType := typeList[r]

					if snapshotType == SnapshotTypeCluster {
						// Cluster snapshot
						snapshotInfo.cluster = append(snapshotInfo.cluster, snapTs)
						logutil.Debug(
							"GetSnapshot-P1",
							zap.String("ts", snapTs.ToString()),
						)
						continue
					}

					// Account snapshot
					if snapshotType == SnapshotTypeAccount {
						id := uint32(objId)
						if snapshotInfo.account[id] == nil {
							snapshotInfo.account[id] = make([]types.TS, 0)
						}
						snapshotInfo.account[id] = append(snapshotInfo.account[id], snapTs)
						// TODO: info to debug
						logutil.Debug(
							"GetSnapshot-P2",
							zap.String("ts", snapTs.ToString()),
							zap.Uint32("account", id),
						)
						continue
					}

					// Database snapshot
					if snapshotType == SnapshotTypeDatabase {
						id := objId
						if snapshotInfo.database[id] == nil {
							snapshotInfo.database[id] = make([]types.TS, 0)
						}
						snapshotInfo.database[id] = append(snapshotInfo.database[id], snapTs)
						logutil.Debug(
							"GetSnapshot-P3-Database",
							zap.String("ts", snapTs.ToString()),
							zap.Uint64("database", id),
						)
						continue
					}

					// Table snapshot
					if snapshotType == SnapshotTypeTable {
						id := objId
						if snapshotInfo.tables[id] == nil {
							snapshotInfo.tables[id] = make([]types.TS, 0)
						}
						snapshotInfo.tables[id] = append(snapshotInfo.tables[id], snapTs)
						logutil.Debug(
							"GetSnapshot-P4-Table",
							zap.String("ts", snapTs.ToString()),
							zap.Uint64("table", id),
						)
						continue
					}
				}
			}
		}
	}

	// Add extra cluster-level snapshot timestamps (e.g., for backup protection)
	// Add them before sorting so we only need to sort once
	for _, extraTS := range extraClusterTS {
		if !extraTS.IsEmpty() {
			snapshotInfo.cluster = append(snapshotInfo.cluster, extraTS)
			logutil.Info(
				"GetSnapshot-Add-Extra-Cluster-Snapshot",
				zap.String("ts", extraTS.ToString()),
			)
		}
	}

	// Sort cluster snapshots
	slices.SortFunc(snapshotInfo.cluster, func(a, b types.TS) int {
		return a.Compare(&b)
	})
	logutil.Info(
		"GetSnapshot-P3-Cluster",
		zap.Int("snapshot count", len(snapshotInfo.cluster)),
	)

	// Sort account snapshots
	for accountID, tsList := range snapshotInfo.account {
		slices.SortFunc(tsList, func(a, b types.TS) int {
			return a.Compare(&b)
		})
		snapshotInfo.account[accountID] = tsList
		logutil.Info(
			"GetSnapshot-P3-Account",
			zap.Uint32("account", accountID),
			zap.Int("snapshot count", len(tsList)),
		)
	}

	// Sort database snapshots
	for dbID, tsList := range snapshotInfo.database {
		slices.SortFunc(tsList, func(a, b types.TS) int {
			return a.Compare(&b)
		})
		snapshotInfo.database[dbID] = tsList
		logutil.Info(
			"GetSnapshot-P3-Database",
			zap.Uint64("database", dbID),
			zap.Int("snapshot count", len(tsList)),
		)
	}

	// Sort table snapshots
	for tableID, tsList := range snapshotInfo.tables {
		slices.SortFunc(tsList, func(a, b types.TS) int {
			return a.Compare(&b)
		})
		snapshotInfo.tables[tableID] = tsList
		logutil.Info(
			"GetSnapshot-P3-Table",
			zap.Uint64("table", tableID),
			zap.Int("snapshot count", len(tsList)),
		)
	}

	return snapshotInfo, nil
}

func AddDate(t time.Time, year, month, day int) time.Time {
	targetDate := t.AddDate(year, month, -t.Day()+1)
	targetDay := targetDate.AddDate(0, 1, -1).Day()
	if targetDay > t.Day() {
		targetDay = t.Day()
	}
	targetDate = targetDate.AddDate(0, 0, targetDay-1+day)
	return targetDate
}

func (sm *SnapshotMeta) GetPITR(
	ctx context.Context,
	sid string,
	gcTime time.Time,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (*PitrInfo, error) {
	idxes := []uint16{ColPitrLevel, ColPitrObjId, ColPitrLength, ColPitrUnit}

	sm.RLock()
	pitrClone := sm.pitr.clone()
	sm.RUnlock()

	checkpointTS := types.BuildTS(time.Now().UTC().UnixNano(), 0)
	ds := NewSnapshotDataSource(ctx, fs, checkpointTS, pitrClone.getTombstonesStats())
	pitrInfo := &PitrInfo{
		cluster:  make([]types.TS, 1),
		account:  make(map[uint32][]types.TS),
		database: make(map[uint64][]types.TS),
		tables:   make(map[uint64][]types.TS),
	}

	processor := func(bat *batch.Batch, r int) error {
		objIDList := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[1])
		lengList := vector.MustFixedColWithTypeCheck[uint8](bat.Vecs[2])

		length := lengList[r]
		val := int(length)
		unit := bat.Vecs[3].GetStringAt(r)
		var ts time.Time
		if unit == PitrUnitYear {
			ts = AddDate(gcTime, -val, 0, 0)
		} else if unit == PitrUnitMonth {
			ts = AddDate(gcTime, 0, -val, 0)
		} else if unit == PitrUnitDay {
			ts = gcTime.AddDate(0, 0, -val)
		} else if unit == PitrUnitHour {
			ts = gcTime.Add(-time.Duration(val) * time.Hour)
		} else if unit == PitrUnitMinute {
			ts = gcTime.Add(-time.Duration(val) * time.Minute)
		}

		pitrTS := types.BuildTS(ts.UnixNano(), 0)
		account := objIDList[r]
		level := bat.Vecs[0].GetStringAt(r)
		if level == PitrLevelCluster {
			if !pitrInfo.cluster[0].IsEmpty() {
				logutil.Warn("GC-PANIC-DUP-PIRT-P1",
					zap.String("level", "cluster"),
					zap.String("old", pitrInfo.cluster[0].ToString()),
					zap.String("new", pitrTS.ToString()),
				)
				if pitrInfo.cluster[0].LT(&pitrTS) {
					return nil
				}
			}
			pitrInfo.cluster[0] = pitrTS

		} else if level == PitrLevelAccount {
			id := uint32(account)
			if len(pitrInfo.account[id]) == 0 {
				pitrInfo.account[id] = make([]types.TS, 1)
			}
			p := pitrInfo.account[id][0]
			if !p.IsEmpty() && p.LT(&pitrTS) {
				return nil
			}
			pitrInfo.account[id][0] = pitrTS
		} else if level == PitrLevelDatabase {
			id := uint64(account)
			if len(pitrInfo.database[id]) > 0 {
				p := pitrInfo.database[id][0]
				logutil.Warn("GC-PANIC-DUP-PIRT-P2",
					zap.String("level", "database"),
					zap.Uint64("id", id),
					zap.String("old", p.ToString()),
					zap.String("new", pitrTS.ToString()),
				)
				if !p.IsEmpty() && p.LT(&pitrTS) {
					return nil
				}
			} else {
				pitrInfo.database[id] = make([]types.TS, 1)
			}
			pitrInfo.database[id][0] = pitrTS
		} else if level == PitrLevelTable {
			id := uint64(account)
			if len(pitrInfo.tables[id]) > 0 {
				p := pitrInfo.tables[id][0]
				logutil.Warn("GC-PANIC-DUP-PIRT-P3",
					zap.String("level", "table"),
					zap.Uint64("id", id),
					zap.String("old", p.ToString()),
					zap.String("new", pitrTS.ToString()),
				)
				if !p.IsEmpty() && p.LT(&pitrTS) {
					return nil
				}
			} else {
				pitrInfo.tables[id] = make([]types.TS, 1)
			}
			pitrInfo.tables[id][0] = pitrTS
		}
		logutil.Info(
			"GC-GetPITR",
			zap.String("level", level),
			zap.Uint64("id", account),
			zap.String("ts", pitrTS.ToString()),
		)
		return nil
	}

	err := pitrClone.processObjects(ctx, fs, idxes, ds, mp, processor)
	if err != nil {
		return nil, err
	}
	return pitrInfo, nil
}

func (sm *SnapshotMeta) GetISCP(
	ctx context.Context,
	sid string,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (map[uint64]types.TS, error) {
	idxes := []uint16{ColIscpTableId, ColIscpWatermark, ColIscpDropAt}

	sm.RLock()
	iscpClone := sm.iscp.clone()
	sm.RUnlock()

	checkpointTS := types.BuildTS(time.Now().UTC().UnixNano(), 0)
	ds := NewSnapshotDataSource(ctx, fs, checkpointTS, iscpClone.getTombstonesStats())
	tables := make(map[uint64]types.TS)

	processor := func(bat *batch.Batch, r int) error {
		tableIDList := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[0])
		watermarkList := bat.Vecs[1]
		dropAtList := bat.Vecs[2]

		tableID := tableIDList[r]
		watermark := watermarkList.GetBytesAt(r)
		if !dropAtList.IsNull(uint64(r)) {
			return nil
		}

		var iscpTS types.TS
		if len(watermark) > 0 {
			iscpTS = types.StringToTS(util.UnsafeBytesToString(watermark))
		} else {
			iscpTS = types.TS{}
		}

		// For the same tableID, take the smallest TS
		existingTS := tables[tableID]
		if existingTS.IsEmpty() || iscpTS.LT(&existingTS) {
			tables[tableID] = iscpTS
		}

		logutil.Info(
			"GC-GetISCP",
			zap.Uint64("table", tableID),
			zap.String("watermark", iscpTS.ToString()),
		)
		return nil
	}

	err := iscpClone.processObjects(ctx, fs, idxes, ds, mp, processor)
	if err != nil {
		return nil, err
	}
	return tables, nil
}

func (sm *SnapshotMeta) SetTid(tid uint64) {
	sm.snapshotTableIDs[tid] = struct{}{}
}

func appendSnapshotObjects(
	bat *containers.Batch, tid uint64, objects objectIndex, mp *mpool.MPool,
) error {
	stats := bat.GetVectorByName(catalog.ObjectAttr_ObjectStats).GetDownstreamVector()
	created := bat.GetVectorByName(catalog.EntryNode_CreateAt).GetDownstreamVector()
	deleted := bat.GetVectorByName(catalog.EntryNode_DeleteAt).GetDownstreamVector()
	tids := bat.GetVectorByName(SnapshotAttr_TID).GetDownstreamVector()
	for _, entry := range objects {
		if err := vector.AppendBytes(stats, entry.stats[:], false, mp); err != nil {
			return err
		}
		if err := vector.AppendFixed(created, entry.createAt, false, mp); err != nil {
			return err
		}
		if err := vector.AppendFixed(deleted, entry.deleteAt, false, mp); err != nil {
			return err
		}
		if err := vector.AppendFixed(tids, tid, false, mp); err != nil {
			return err
		}
	}
	return nil
}

// Version 1 tracks pending mo_tables rows. With no pending rows only the
// original data and optional delta blocks are needed. Unversioned snapshots
// certify catalog coverage only when both pending blocks are present.
const catalogSnapshotVersion uint32 = 1

// The caller owns the batches and finishes constructing all of them before
// submitting the first block. A failed append can leave columns uneven.
func writeSnapshotBatches(name string, fs fileservice.FileService, version uint32, batches ...*containers.Batch) (uint32, error) {
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	if err != nil {
		return 0, err
	}
	writer.SetSchemaVersion(version)
	for _, bat := range batches {
		if _, err := writer.WriteWithoutSeqnum(containers.ToCNBatch(bat)); err != nil {
			return 0, err
		}
	}
	if _, err := writer.WriteEnd(context.Background()); err != nil {
		return 0, err
	}
	stats := writer.GetObjectStats()
	return stats.OriginSize(), nil
}

func (sm *SnapshotMeta) SaveMeta(name string, fs fileservice.FileService) (uint32, error) {
	return sm.saveMeta(name, fs, common.DebugAllocator)
}

func (sm *SnapshotMeta) saveMeta(name string, fs fileservice.FileService, mp *mpool.MPool) (uint32, error) {
	newObjectBatch := func() *containers.Batch {
		return containers.BuildBatch(objectInfoSchemaAttr, objectInfoSchemaTypes, containers.Options{Allocator: mp})
	}
	fill := func(
		bat *containers.Batch,
		tables map[uint64]objectIndex,
		pitr, iscp objectIndex,
	) error {
		for tid, objects := range tables {
			if err := appendSnapshotObjects(bat, tid, objects, mp); err != nil {
				return err
			}
		}
		if err := appendSnapshotObjects(bat, sm.pitr.tid, pitr, mp); err != nil {
			return err
		}
		return appendSnapshotObjects(bat, sm.iscp.tid, iscp, mp)
	}

	data := newObjectBatch()
	defer data.Close()
	if err := fill(data, sm.objects, sm.pitr.objects, sm.iscp.objects); err != nil {
		return 0, err
	}
	delta := newObjectBatch()
	defer delta.Close()
	if err := fill(delta, sm.tombstones, sm.pitr.tombstones, sm.iscp.tombstones); err != nil {
		return 0, err
	}

	if len(sm.pendingCatalog.objects) == 0 && len(sm.pendingCatalog.tombstones) == 0 {
		if delta.Length() == 0 {
			return writeSnapshotBatches(name, fs, catalogSnapshotVersion, data)
		}
		return writeSnapshotBatches(name, fs, catalogSnapshotVersion, data, delta)
	}
	pending := newObjectBatch()
	defer pending.Close()
	if err := appendSnapshotObjects(pending, catalog2.MO_TABLES_ID, sm.pendingCatalog.objects, mp); err != nil {
		return 0, err
	}
	pendingDelta := newObjectBatch()
	defer pendingDelta.Close()
	if err := appendSnapshotObjects(pendingDelta, catalog2.MO_TABLES_ID, sm.pendingCatalog.tombstones, mp); err != nil {
		return 0, err
	}
	return writeSnapshotBatches(name, fs, catalogSnapshotVersion, data, delta, pending, pendingDelta)
}

// Resolve column names once per batch, outside the table scan.
type snapshotTableBatch struct {
	*containers.Batch
	accountID, dbID, tid   *vector.Vector
	createAt, deleteAt, pk *vector.Vector
}

func newSnapshotTableBatch(mp *mpool.MPool) *snapshotTableBatch {
	bat := containers.BuildBatch(tableInfoSchemaAttr, tableInfoSchemaTypes, containers.Options{Allocator: mp})
	return &snapshotTableBatch{
		Batch:     bat,
		accountID: bat.GetVectorByName(catalog2.SystemColAttr_AccID).GetDownstreamVector(),
		dbID:      bat.GetVectorByName(catalog2.SystemRelAttr_DBID).GetDownstreamVector(),
		tid:       bat.GetVectorByName(SnapshotAttr_TID).GetDownstreamVector(),
		createAt:  bat.GetVectorByName(catalog2.SystemRelAttr_CreateAt).GetDownstreamVector(),
		deleteAt:  bat.GetVectorByName(catalog.EntryNode_DeleteAt).GetDownstreamVector(),
		pk:        bat.GetVectorByName(MoTablesPK).GetDownstreamVector(),
	}
}

func (cols *snapshotTableBatch) append(table *tableInfo, mp *mpool.MPool) error {
	if err := vector.AppendFixed(cols.accountID, table.accountID, false, mp); err != nil {
		return err
	}
	if err := vector.AppendFixed(cols.dbID, table.dbID, false, mp); err != nil {
		return err
	}
	if err := vector.AppendFixed(cols.tid, table.tid, false, mp); err != nil {
		return err
	}
	if err := vector.AppendFixed(cols.createAt, table.createAt, false, mp); err != nil {
		return err
	}
	if err := vector.AppendFixed(cols.deleteAt, table.deleteAt, false, mp); err != nil {
		return err
	}
	return vector.AppendBytes(cols.pk, []byte(table.pk), false, mp)
}

func (sm *SnapshotMeta) SaveTableInfo(name string, fs fileservice.FileService) (uint32, error) {
	return sm.saveTableInfo(name, fs, common.DebugAllocator)
}

func (sm *SnapshotMeta) saveTableInfo(name string, fs fileservice.FileService, mp *mpool.MPool) (uint32, error) {
	tables := newSnapshotTableBatch(mp)
	defer tables.Close()
	snapshots := newSnapshotTableBatch(mp)
	defer snapshots.Close()
	pitr := newSnapshotTableBatch(mp)
	defer pitr.Close()
	iscp := newSnapshotTableBatch(mp)
	defer iscp.Close()
	var rows int
	for _, account := range sm.tables {
		rows += len(account)
	}
	if rows > 0 {
		for _, v := range tables.Vecs {
			if err := v.GetDownstreamVector().PreExtend(rows, mp); err != nil {
				return 0, err
			}
		}
	}
	for _, entry := range sm.tables {
		for _, table := range entry {
			if err := tables.append(table, mp); err != nil {
				return 0, err
			}
			var special *snapshotTableBatch
			switch table.tid {
			case sm.pitr.tid:
				special = pitr
			case sm.iscp.tid:
				special = iscp
			default:
				if _, ok := sm.snapshotTableIDs[table.tid]; !ok {
					continue
				}
				special = snapshots
			}
			if err := special.append(table, mp); err != nil {
				return 0, err
			}
		}
	}
	deletes := containers.BuildBatch(aObjectDelSchemaAttr, aObjectDelSchemaTypes, containers.Options{Allocator: mp})
	defer deletes.Close()
	deleted := deletes.GetVectorByName(catalog.EntryNode_DeleteAt).GetDownstreamVector()
	for ts := range sm.aobjDelTsMap {
		if err := vector.AppendFixed(deleted, ts, false, mp); err != nil {
			return 0, err
		}
	}
	// Block positions identify the indexes. Only omit trailing empty blocks,
	// retaining block zero even for an explicitly empty table index.
	blocks := []*containers.Batch{tables.Batch, snapshots.Batch, deletes, pitr.Batch, iscp.Batch}
	for len(blocks) > 1 && blocks[len(blocks)-1].Length() == 0 {
		blocks = blocks[:len(blocks)-1]
	}
	return writeSnapshotBatches(name, fs, 0, blocks...)
}

// General special table rebuild functions
func (sm *SnapshotMeta) rebuildSpecialTable(ins *containers.Batch, tableInfo *specialTableInfo, tableName string) {
	sm.Lock()
	defer sm.Unlock()
	insTIDs := vector.MustFixedColWithTypeCheck[uint64](
		ins.GetVectorByName(catalog.SnapshotAttr_TID).GetDownstreamVector())
	if ins.Length() < 1 {
		logutil.Warnf("Rebuild%s unexpected length %d", tableName, ins.Length())
		return
	}
	logutil.Infof("Rebuild %s tid %d", tableName, insTIDs[0])
	for i := 0; i < ins.Length(); i++ {
		tid := insTIDs[i]
		tableInfo.tid = tid
	}
}

func (sm *SnapshotMeta) RebuildTableInfo(ins *containers.Batch) {
	sm.Lock()
	defer sm.Unlock()
	insTIDs := vector.MustFixedColWithTypeCheck[uint64](
		ins.GetVectorByName(catalog.SnapshotAttr_TID).GetDownstreamVector())
	insAccIDs := vector.MustFixedColWithTypeCheck[uint32](
		ins.GetVectorByName(catalog2.SystemColAttr_AccID).GetDownstreamVector())
	insDBIDs := vector.MustFixedColWithTypeCheck[uint64](
		ins.GetVectorByName(catalog2.SystemRelAttr_DBID).GetDownstreamVector())
	insCreateTSs := vector.MustFixedColWithTypeCheck[types.TS](
		ins.GetVectorByName(catalog2.SystemRelAttr_CreateAt).GetDownstreamVector())
	insDeleteTSs := vector.MustFixedColWithTypeCheck[types.TS](
		ins.GetVectorByName(catalog.EntryNode_DeleteAt).GetDownstreamVector())
	for i := 0; i < ins.Length(); i++ {
		tid := insTIDs[i]
		dbid := insDBIDs[i]
		accid := insAccIDs[i]
		createTS := insCreateTSs[i]
		deleteTS := insDeleteTSs[i]
		pk := string(ins.GetVectorByName(MoTablesPK).GetDownstreamVector().GetRawBytesAt(i))
		table := &tableInfo{
			tid:       tid,
			dbID:      dbid,
			accountID: accid,
			createAt:  createTS,
			deleteAt:  deleteTS,
			pk:        pk,
		}
		sm.indexTable(table)
		if !table.deleteAt.IsEmpty() {
			continue
		}
		if len(sm.tablePKIndex[pk]) > 0 {
			logutil.Warn(
				"GC-PANIC-REBUILD-TABLE",
				zap.String("pk", pk),
				zap.Uint64("table", tid))
		}
		sm.tablePKIndex[pk] = make([]*tableInfo, 1)
		sm.tablePKIndex[pk][0] = table
	}
}

func (sm *SnapshotMeta) RebuildTid(ins *containers.Batch) {
	sm.Lock()
	defer sm.Unlock()
	insTIDs := vector.MustFixedColWithTypeCheck[uint64](
		ins.GetVectorByName(catalog.SnapshotAttr_TID).GetDownstreamVector())
	accIDs := vector.MustFixedColWithTypeCheck[uint32](
		ins.GetVectorByName(catalog2.SystemColAttr_AccID).GetDownstreamVector())
	if ins.Length() < 1 {
		logutil.Warnf("RebuildTid unexpected length %d", ins.Length())
		return
	}
	logutil.Infof("RebuildTid tid %d", insTIDs[0])
	for i := 0; i < ins.Length(); i++ {
		tid := insTIDs[i]
		accid := accIDs[i]
		if _, ok := sm.snapshotTableIDs[tid]; !ok {
			sm.snapshotTableIDs[tid] = struct{}{}
			logutil.Info("[RebuildSnapshotTid]", zap.Uint64("tid", tid), zap.Uint32("account id", accid))
		}
	}
}

func (sm *SnapshotMeta) RebuildPitr(ins *containers.Batch) {
	sm.rebuildSpecialTable(ins, &sm.pitr, "Pitr")
}

func (sm *SnapshotMeta) RebuildIscp(ins *containers.Batch) {
	sm.rebuildSpecialTable(ins, &sm.iscp, "Iscp")
}

func (sm *SnapshotMeta) RebuildAObjectDel(ins *containers.Batch) {
	sm.Lock()
	defer sm.Unlock()
	if ins.Length() < 1 {
		logutil.Warnf("RebuildAObjectDel unexpected length %d", ins.Length())
		return
	}
	sm.aobjDelTsMap = make(map[types.TS]struct{})
	commitTsVec := vector.MustFixedColWithTypeCheck[types.TS](ins.GetVectorByName(EntryNode_DeleteAt).GetDownstreamVector())
	for i := 0; i < ins.Length(); i++ {
		commitTs := commitTsVec[i]
		if _, ok := sm.aobjDelTsMap[commitTs]; ok {
			logutil.Warn("RebuildAObjectDel-Exists", zap.Any("commitTs", commitTs))
		}
		sm.aobjDelTsMap[commitTs] = struct{}{}
	}
}

func (objects *objectIndex) forReplay(rows int) objectIndex {
	if len(*objects) == 0 {
		*objects = make(objectIndex, rows)
	}
	return *objects
}

func (sm *SnapshotMeta) Rebuild(
	ins *containers.Batch,
	tables *map[uint64]objectIndex,
	pitr, iscp *objectIndex,
) {
	sm.Lock()
	defer sm.Unlock()

	stats := ins.GetVectorByName(catalog.ObjectAttr_ObjectStats).GetDownstreamVector()
	creates := vector.MustFixedColWithTypeCheck[types.TS](ins.GetVectorByName(catalog.EntryNode_CreateAt).GetDownstreamVector())
	tids := vector.MustFixedColWithTypeCheck[uint64](ins.GetVectorByName(SnapshotAttr_TID).GetDownstreamVector())

	// SaveMeta writes each table together. Size a new index from its run,
	// but reuse it if a table reappears later in the block or on replay.
	for start := 0; start < ins.Length(); {
		tid := tids[start]
		end := start + 1
		for end < ins.Length() && tids[end] == tid {
			end++
		}
		var objects objectIndex
		switch tid {
		case sm.pitr.tid:
			objects = pitr.forReplay(end - start)
		case sm.iscp.tid:
			objects = iscp.forReplay(end - start)
		default:
			if _, ok := sm.snapshotTableIDs[tid]; !ok {
				sm.snapshotTableIDs[tid] = struct{}{}
				logutil.Info("GC-RebuildT-P2", zap.Uint64("tid", tid))
			}
			objects = (*tables)[tid]
			if objects == nil {
				objects = make(objectIndex, end-start)
				(*tables)[tid] = objects
			}
		}

		for i := start; i < end; i++ {
			var stat objectio.ObjectStats
			stat.UnMarshal(stats.GetBytesAt(i))
			id := *stat.ObjectName().ObjectId()
			if objects[id] != nil {
				continue
			}
			obj := &objectInfo{stats: stat, createAt: creates[i]}
			objects[id] = obj
			logutil.Info("GC-Rebuild-Object",
				zap.Uint64("table-id", tid),
				zap.String("object-name", stat.ObjectName().String()),
				zap.String("create-at", creates[i].ToString()))
		}
		start = end
	}
}

type snapshotFile struct {
	reader     *ioutil.BlockReader
	blocks     []objectio.BlockObject
	hasCatalog bool
}

func (sm *SnapshotMeta) ReadMeta(ctx context.Context, name string, fs fileservice.FileService) error {
	file, err := openSnapshot(ctx, name, fs)
	if err != nil {
		return err
	}
	return sm.readSnapshotBlocks(ctx, file)
}

// LoadScanMeta returns a complete scan or nil for a legacy snapshot that
// cannot certify the catalog. Never publish a partially restored table index.
func LoadScanMeta(ctx context.Context, snap, acct string, fs fileservice.FileService) (*SnapshotMeta, error) {
	file, err := openSnapshot(ctx, snap, fs)
	if err != nil || !file.hasCatalog {
		return nil, err
	}
	// Resolve special table IDs before interpreting the snapshot blocks.
	sm := NewSnapshotMeta()
	if err := sm.ReadTableInfo(ctx, acct, fs); err != nil {
		return nil, err
	}
	if err := sm.readSnapshotBlocks(ctx, file); err != nil {
		return nil, err
	}
	return sm, nil
}

func openSnapshot(ctx context.Context, name string, fs fileservice.FileService) (*snapshotFile, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	reader, err := ioutil.NewFileReaderNoCache(fs, name)
	if err != nil {
		return nil, err
	}
	header, err := reader.LoadFileHeader(ctx, common.DebugAllocator)
	if err != nil {
		return nil, err
	}
	version := header.SchemaVersion()
	if version > catalogSnapshotVersion {
		return nil, moerr.NewInternalErrorf(ctx, "unsupported snapshot metadata version %d", version)
	}
	blocks, err := reader.LoadAllBlocks(ctx, common.DebugAllocator)
	if err != nil {
		return nil, err
	}
	if len(blocks) != 1 && len(blocks) != 2 && len(blocks) != 4 {
		return nil, moerr.NewInternalErrorf(ctx, "unexpected snapshot metadata block count %d", len(blocks))
	}
	return &snapshotFile{
		reader:     reader,
		blocks:     blocks,
		hasCatalog: version == catalogSnapshotVersion || len(blocks) == 4,
	}, nil
}

func snapshotColumns() []uint16 {
	idxes := make([]uint16, len(objectInfoSchemaAttr))
	for i := range objectInfoSchemaAttr {
		idxes[i] = uint16(i)
	}
	return idxes
}

// LoadPendingCatalogLocations reads only the pending mo_tables blocks for
// backup. The account index can be large and is not needed to copy these files.
func LoadPendingCatalogLocations(ctx context.Context, name string, fs fileservice.FileService) ([]objectio.Location, bool, error) {
	file, err := openSnapshot(ctx, name, fs)
	if err != nil || !file.hasCatalog {
		return nil, false, err
	}
	if len(file.blocks) < 4 {
		return nil, true, nil
	}
	var pending specialTableInfo
	if err := file.readPendingCatalog(ctx, snapshotColumns(), &pending); err != nil {
		return nil, false, err
	}
	locations := make([]objectio.Location, 0, len(pending.objects)+len(pending.tombstones))
	for _, obj := range pending.objects {
		locations = append(locations, obj.stats.ObjectLocation())
	}
	for _, obj := range pending.tombstones {
		locations = append(locations, obj.stats.ObjectLocation())
	}
	return locations, true, nil
}

func (sm *SnapshotMeta) readSnapshotBlocks(ctx context.Context, file *snapshotFile) error {
	reader, bs := file.reader, file.blocks
	idxes := snapshotColumns()
	for i, block := range bs[:min(2, len(bs))] {
		if block.GetRows() == 0 {
			continue
		}
		mobat, release, err := reader.LoadColumns(ctx, idxes, nil, block.GetID(), common.DebugAllocator)
		if err != nil {
			return err
		}
		defer release()
		bat := containers.NewBatch()
		defer bat.Close()
		for i := range objectInfoSchemaAttr {
			pkgVec := mobat.Vecs[i]
			var vec containers.Vector
			if pkgVec.Length() == 0 {
				vec = containers.MakeVector(objectInfoSchemaTypes[i], common.DebugAllocator)
			} else {
				vec = containers.ToTNVector(pkgVec, common.DebugAllocator)
			}
			bat.AddVector(objectInfoSchemaAttr[i], vec)
		}
		if i == 0 {
			sm.Rebuild(bat, &sm.objects, &sm.pitr.objects, &sm.iscp.objects)
		} else {
			sm.Rebuild(bat, &sm.tombstones, &sm.pitr.tombstones, &sm.iscp.tombstones)
		}
	}
	if len(bs) < 4 {
		if file.hasCatalog {
			sm.Lock()
			clear(sm.pendingCatalog.objects)
			clear(sm.pendingCatalog.tombstones)
			sm.Unlock()
		}
		return nil
	}
	var pending specialTableInfo
	if err := file.readPendingCatalog(ctx, idxes, &pending); err != nil {
		return err
	}
	sm.Lock()
	sm.pendingCatalog = pending
	sm.Unlock()
	return nil
}

func (file *snapshotFile) readPendingCatalog(ctx context.Context, idxes []uint16, pending *specialTableInfo) error {
	var err error
	pending.objects, err = file.readPendingBlock(ctx, idxes, 2)
	if err != nil {
		return err
	}
	pending.tombstones, err = file.readPendingBlock(ctx, idxes, 3)
	return err
}

func (file *snapshotFile) readPendingBlock(ctx context.Context, idxes []uint16, index int) (objectIndex, error) {
	block := file.blocks[index]
	if block.GetRows() == 0 {
		return make(objectIndex), nil
	}
	b, release, err := file.reader.LoadColumns(ctx, idxes, nil, block.GetID(), common.DebugAllocator)
	if err != nil {
		return nil, err
	}
	defer release()
	stats := b.Vecs[slices.Index(objectInfoSchemaAttr, catalog.ObjectAttr_ObjectStats)]
	creates := vector.MustFixedColWithTypeCheck[types.TS](b.Vecs[slices.Index(objectInfoSchemaAttr, catalog.EntryNode_CreateAt)])
	deletes := vector.MustFixedColWithTypeCheck[types.TS](b.Vecs[slices.Index(objectInfoSchemaAttr, catalog.EntryNode_DeleteAt)])
	tids := vector.MustFixedColWithTypeCheck[uint64](b.Vecs[slices.Index(objectInfoSchemaAttr, SnapshotAttr_TID)])
	if len(creates) != len(deletes) || len(creates) != len(tids) || len(creates) != stats.Length() || len(creates) != b.RowCount() {
		return nil, moerr.NewInternalError(ctx, "incomplete pending mo_tables metadata")
	}
	objects := make(objectIndex, len(creates))
	for row, created := range creates {
		raw := stats.GetBytesAt(row)
		if !IsMoTable(tids[row]) || len(raw) != objectio.ObjectStatsLen {
			return nil, moerr.NewInternalError(ctx, "invalid pending mo_tables object stats")
		}
		obj := &objectInfo{createAt: created, deleteAt: deletes[row], stats: objectio.ObjectStats(raw)}
		objects[*obj.stats.ObjectName().ObjectId()] = obj
	}
	return objects, nil
}

func (sm *SnapshotMeta) ReadTableInfo(ctx context.Context, name string, fs fileservice.FileService) error {
	reader, err := ioutil.NewFileReaderNoCache(fs, name)
	if err != nil {
		return err
	}
	bs, err := reader.LoadAllBlocks(ctx, common.DebugAllocator)
	if err != nil {
		return err
	}
	idxes := make([]uint16, len(tableInfoSchemaAttr))
	for i := range tableInfoSchemaAttr {
		idxes[i] = uint16(i)
	}
	for id, block := range bs {
		if block.GetRows() == 0 {
			continue
		}
		var mobat *batch.Batch
		var release func()
		if id == int(AObjectDelIdx) {
			mobat, release, err = reader.LoadColumns(ctx, []uint16{0}, nil, block.GetID(), common.DebugAllocator)
		} else {
			mobat, release, err = reader.LoadColumns(ctx, idxes, nil, block.GetID(), common.DebugAllocator)
		}
		if err != nil {
			return err
		}
		defer release()
		bat := containers.NewBatch()
		defer bat.Close()
		if id == int(AObjectDelIdx) {
			for i := range aObjectDelSchemaAttr {
				pkgVec := mobat.Vecs[i]
				var vec containers.Vector
				if pkgVec.Length() == 0 {
					vec = containers.MakeVector(aObjectDelSchemaTypes[i], common.DebugAllocator)
				} else {
					vec = containers.ToTNVector(pkgVec, common.DebugAllocator)
				}
				bat.AddVector(aObjectDelSchemaAttr[i], vec)
			}
			sm.RebuildAObjectDel(bat)
			continue
		}
		for i := range tableInfoSchemaAttr {
			pkgVec := mobat.Vecs[i]
			var vec containers.Vector
			if pkgVec.Length() == 0 {
				vec = containers.MakeVector(tableInfoSchemaTypes[i], common.DebugAllocator)
			} else {
				vec = containers.ToTNVector(pkgVec, common.DebugAllocator)
			}
			bat.AddVector(tableInfoSchemaAttr[i], vec)
		}

		if id == int(TableInfoTypeIdx) {
			sm.RebuildTableInfo(bat)
		} else if id == int(SnapshotTidIdx) {
			sm.RebuildTid(bat)
		} else if id == int(PitrTidIdx) {
			sm.RebuildPitr(bat)
		} else if id == int(IscpTidIdx) {
			sm.RebuildIscp(bat)
		} else {
			panic("unknown table info type")
		}
	}
	return nil
}

func (sm *SnapshotMeta) InitTableInfo(
	ctx context.Context,
	fs fileservice.FileService,
	data *CKPReader,
	startts, endts types.TS,
) {
	sm.Lock()
	defer sm.Unlock()
	sm.updateTableInfo(ctx, fs, data, startts, endts, false)
}

func (sm *SnapshotMeta) TableInfoString() string {
	sm.RLock()
	defer sm.RUnlock()
	var buf bytes.Buffer
	for accID, tables := range sm.tables {
		buf.WriteString(fmt.Sprintf("accountID: %d\n", accID))
		for tid, table := range tables {
			buf.WriteString(fmt.Sprintf("tableID: %d, create: %s, deleteAt: %s\n",
				tid, table.createAt.ToString(), table.deleteAt.ToString()))
		}
	}
	return buf.String()
}

func (sm *SnapshotMeta) GetSnapshotListLocked(snapshots *SnapshotInfo, tid uint64) []types.TS {
	if sm.tableIDIndex[tid] == nil {
		return nil
	}
	accID := sm.tableIDIndex[tid].accountID
	return snapshots.account[accID]
}

// AccountToTableSnapshots returns a map from table id to its snapshots.
// The snapshots parameter contains all levels of snapshots.
// The pitr is the pitr info.
func (sm *SnapshotMeta) AccountToTableSnapshots(
	snapshots *SnapshotInfo,
	pitr *PitrInfo,
) (
	tableSnapshots map[uint64][]types.TS,
	tablePitrs map[uint64]*types.TS,
) {
	tableSnapshots = make(map[uint64][]types.TS, 100)
	tablePitrs = make(map[uint64]*types.TS, 100)

	// 1. for system tables, flatten all snapshots to tableSnapshots
	var flattenSnapshots []types.TS
	{
		allSnapshots := snapshots.ToTsList()
		flattenSnapshots = compute.SortAndDedup(
			allSnapshots,
			func(a, b *types.TS) bool {
				return a.LT(b)
			},
			func(a, b *types.TS) bool {
				return a.EQ(b)
			},
		)
	}

	// 2. get the pitr.MinTS as the pitr for system tables
	sysPitr := pitr.MinTS()

	tableSnapshots[catalog2.MO_DATABASE_ID] = flattenSnapshots
	tableSnapshots[catalog2.MO_TABLES_ID] = flattenSnapshots
	tableSnapshots[catalog2.MO_COLUMNS_ID] = flattenSnapshots
	tablePitrs[catalog2.MO_DATABASE_ID] = &sysPitr
	tablePitrs[catalog2.MO_TABLES_ID] = &sysPitr
	tablePitrs[catalog2.MO_COLUMNS_ID] = &sysPitr

	// First, collect all table snapshots that should be applied to all tables in the same database
	dbTableSnapshots := make(map[uint64][]types.TS) // dbID -> []types.TS
	for tableID, tableTSList := range snapshots.tables {
		if len(tableTSList) > 0 {
			if info := sm.tableIDIndex[tableID]; info != nil {
				dbID := info.dbID
				if dbTableSnapshots[dbID] == nil {
					dbTableSnapshots[dbID] = make([]types.TS, 0)
				}
				dbTableSnapshots[dbID] = append(dbTableSnapshots[dbID], tableTSList...)
			}
		}
	}

	// Sort and deduplicate database-level table snapshots
	for dbID, tsList := range dbTableSnapshots {
		dbTableSnapshots[dbID] = compute.SortAndDedup(
			tsList,
			func(a, b *types.TS) bool {
				return a.LT(b)
			},
			func(a, b *types.TS) bool {
				return a.EQ(b)
			},
		)
	}

	for tid, info := range sm.tableIDIndex {
		if info.isBranchHistoryCatalog() {
			tableSnapshots[tid] = flattenSnapshots
			tablePitrs[tid] = &sysPitr
			continue
		}
		if catalog2.IsSystemTable(tid) {
			continue
		}

		// Collect all applicable snapshots for this table (table + database + account + cluster)
		var allApplicableSnapshots []types.TS

		// 1. Add table-specific snapshots
		//if tableTSList := snapshots.tables[tid]; len(tableTSList) > 0 {
		//	logutil.Warn("GC-PANIC-DUP-TABLE-SNAP",
		//		zap.String("level", "table"),
		//		zap.Uint64("id", tid),
		//		zap.Int("count", len(tableTSList)),
		//	)
		//	allApplicableSnapshots = append(allApplicableSnapshots, tableTSList...)
		//}

		// 2. Add snapshots from other tables in the same database (if any table in this DB has snapshots)
		if dbTableTSList := dbTableSnapshots[info.dbID]; len(dbTableTSList) > 0 {
			allApplicableSnapshots = append(allApplicableSnapshots, dbTableTSList...)
		}

		// 3. Add database-specific snapshots
		if dbTSList := snapshots.database[info.dbID]; len(dbTSList) > 0 {
			allApplicableSnapshots = append(allApplicableSnapshots, dbTSList...)
		}

		// 4. Add account-specific snapshots
		accountID := info.accountID
		if accountTSList := snapshots.account[accountID]; len(accountTSList) > 0 {
			allApplicableSnapshots = append(allApplicableSnapshots, accountTSList...)
		}

		// 5. Add cluster snapshots
		if clusterTSList := snapshots.cluster; len(clusterTSList) > 0 {
			allApplicableSnapshots = append(allApplicableSnapshots, clusterTSList...)
		}

		// Sort and deduplicate the combined snapshots
		if len(allApplicableSnapshots) > 0 {
			tableSnapshots[tid] = compute.SortAndDedup(
				allApplicableSnapshots,
				func(a, b *types.TS) bool {
					return a.LT(b)
				},
				func(a, b *types.TS) bool {
					return a.EQ(b)
				},
			)
		}

		// get the pitr for the table
		ts := pitr.GetTS(info.accountID, info.dbID, tid)
		tablePitrs[tid] = &ts
	}
	return
}

func (sm *SnapshotMeta) GetPitrByTable(
	pitr *PitrInfo, dbID, tableID uint64,
) *types.TS {
	var accountID uint32
	if tableInfo := sm.tableIDIndex[tableID]; tableInfo != nil {
		accountID = tableInfo.accountID
	}
	ts := pitr.GetTS(accountID, dbID, tableID)
	return &ts
}

func (sm *SnapshotMeta) MergeTableInfo(
	snapshots *SnapshotInfo,
	pitr *PitrInfo,
) error {
	sm.Lock()
	defer sm.Unlock()
	if len(sm.tables) == 0 {
		return nil
	}

	// First, collect all table snapshots that should be applied to all tables in the same database
	dbTableSnapshots := make(map[uint64][]types.TS) // dbID -> []types.TS
	for tableID, tableTSList := range snapshots.tables {
		if len(tableTSList) > 0 {
			if info := sm.tableIDIndex[tableID]; info != nil {
				dbID := info.dbID
				if dbTableSnapshots[dbID] == nil {
					dbTableSnapshots[dbID] = make([]types.TS, 0)
				}
				dbTableSnapshots[dbID] = append(dbTableSnapshots[dbID], tableTSList...)
			}
		}
	}

	// Sort and deduplicate database-level table snapshots
	for dbID, tsList := range dbTableSnapshots {
		dbTableSnapshots[dbID] = compute.SortAndDedup(
			tsList,
			func(a, b *types.TS) bool {
				return a.LT(b)
			},
			func(a, b *types.TS) bool {
				return a.EQ(b)
			},
		)
	}

	var branchSnapshots []types.TS
	var branchPITR types.TS
	branchHistoryLoaded := false
	for accID, tables := range sm.tables {
		for _, table := range tables {
			// Get a list of snapshots available for the table
			// (including snapshots from other tables in the same database)
			var applicableSnapshots []types.TS

			// 1. Add table-specific snapshots
			//if tableSnapshots := snapshots.tables[table.tid]; len(tableSnapshots) > 0 {
			//	applicableSnapshots = append(applicableSnapshots, tableSnapshots...)
			//}

			// 2. Add snapshots from other tables in the same database (if any table in this DB has snapshots)
			if dbTableTSList := dbTableSnapshots[table.dbID]; len(dbTableTSList) > 0 {
				applicableSnapshots = append(applicableSnapshots, dbTableTSList...)
			}

			// 3. Add database-specific snapshots
			if dbSnapshots := snapshots.database[table.dbID]; len(dbSnapshots) > 0 {
				applicableSnapshots = append(applicableSnapshots, dbSnapshots...)
			}

			// 4. Add account-specific snapshots
			if accountSnapshots := snapshots.account[accID]; len(accountSnapshots) > 0 {
				applicableSnapshots = append(applicableSnapshots, accountSnapshots...)
			}

			// 5. Add cluster snapshots
			if clusterSnapshots := snapshots.cluster; len(clusterSnapshots) > 0 {
				applicableSnapshots = append(applicableSnapshots, clusterSnapshots...)
			}
			// Sort and deduplicate the combined snapshots
			if len(applicableSnapshots) > 0 {
				applicableSnapshots = compute.SortAndDedup(
					applicableSnapshots,
					func(a, b *types.TS) bool {
						return a.LT(b)
					},
					func(a, b *types.TS) bool {
						return a.EQ(b)
					},
				)
			}

			ts := sm.GetPitrByTable(pitr, table.dbID, table.tid)
			if table.isBranchHistoryCatalog() {
				// A replaced generation remains readable at tenant snapshot timestamps.
				if !branchHistoryLoaded {
					branchSnapshots = compute.SortAndDedup(snapshots.ToTsList(), (*types.TS).LT, (*types.TS).EQ)
					branchPITR = pitr.MinTS()
					branchHistoryLoaded = true
				}
				applicableSnapshots, ts = branchSnapshots, &branchPITR
			}

			if !table.deleteAt.IsEmpty() &&
				!isSnapshotRefers(table, applicableSnapshots, ts) {
				delete(sm.tables[accID], table.tid)
				delete(sm.tableIDIndex, table.tid)
				if sm.objects[table.tid] != nil {
					delete(sm.objects, table.tid)
				}
			}
		}
	}
	hoursAgo := types.BuildTS(time.Now().UnixNano()-int64(3*time.Hour), 0)
	for key := range sm.aobjDelTsMap {
		if key.LT(&hoursAgo) {
			delete(sm.aobjDelTsMap, key)
		}
	}
	return nil
}

func (sm *SnapshotMeta) GetTableDropAt(tid uint64) (types.TS, bool) {
	sm.RLock()
	defer sm.RUnlock()
	if sm.tableIDIndex[tid] == nil {
		return types.TS{}, false
	}
	return sm.tableIDIndex[tid].deleteAt, true
}

func (sm *SnapshotMeta) GetAccountId(tid uint64) (uint32, bool) {
	sm.RLock()
	defer sm.RUnlock()
	if sm.tableIDIndex[tid] == nil {
		return 0, false
	}
	return sm.tableIDIndex[tid].accountID, true
}

// GetAllTableIDs returns a copy of all table IDs in the snapshot meta
func (sm *SnapshotMeta) GetAllTableIDs() map[uint64]bool {
	sm.RLock()
	defer sm.RUnlock()
	result := make(map[uint64]bool, len(sm.tableIDIndex))
	for tableID := range sm.tableIDIndex {
		result[tableID] = true
	}
	return result
}

// for test
func (sm *SnapshotMeta) GetTablePK(tid uint64) string {
	sm.RLock()
	defer sm.RUnlock()
	return sm.tableIDIndex[tid].pk
}

func (sm *SnapshotMeta) String() string {
	sm.RLock()
	defer sm.RUnlock()
	return fmt.Sprintf("account count: %d, table count: %d, object count: %d",
		len(sm.tables), len(sm.tableIDIndex), len(sm.objects))
}

func isSnapshotRefers(table *tableInfo, snapVec []types.TS, pitr *types.TS) bool {
	if !pitr.IsEmpty() {
		if table.deleteAt.GT(pitr) {
			return true
		}
	}
	if len(snapVec) == 0 {
		return false
	}
	left, right := 0, len(snapVec)-1
	for left <= right {
		mid := left + (right-left)/2
		snapTS := snapVec[mid]
		if snapTS.GE(&table.createAt) && snapTS.LT(&table.deleteAt) {
			common.DoIfDebugEnabled(func() {
				logutil.Debug(
					"isSnapshotRefers",
					zap.String("snap-ts", snapTS.ToString()),
					zap.String("create-ts", table.createAt.ToString()),
					zap.String("drop-ts", table.deleteAt.ToString()),
					zap.Uint64("tid", table.tid),
				)
			})
			return true
		} else if snapTS.LT(&table.createAt) {
			left = mid + 1
		} else {
			right = mid - 1
		}
	}
	return false
}

func ObjectIsSnapshotRefers(
	obj *objectio.ObjectStats,
	pitr, createTS, dropTS *types.TS,
	snapshots []types.TS,
) bool {
	// no snapshot and no pitr
	if len(snapshots) == 0 && (pitr == nil || pitr.IsEmpty()) {
		return false
	}

	// if dropTS is empty, it means the object is not dropped
	if dropTS.IsEmpty() {
		common.DoIfDebugEnabled(func() {
			logutil.Debug(
				"GCJOB-DEBUG-1",
				zap.String("obj", obj.ObjectName().String()),
				zap.String("create-ts", createTS.ToString()),
				zap.String("drop-ts", createTS.ToString()),
			)
		})
		return true
	}

	// if pitr is not empty, and pitr is greater than dropTS, it means the object is not dropped
	if pitr != nil && !pitr.IsEmpty() {
		if dropTS.GT(pitr) {
			common.DoIfDebugEnabled(func() {
				logutil.Debug(
					"GCJOB-PITR-PIN",
					zap.String("name", obj.ObjectName().String()),
					zap.String("pitr", pitr.ToString()),
					zap.String("create-ts", createTS.ToString()),
					zap.String("drop-ts", dropTS.ToString()),
				)
			})
			return true
		}
	}

	left, right := 0, len(snapshots)-1
	for left <= right {
		mid := left + (right-left)/2
		snapTS := snapshots[mid]
		if snapTS.GE(createTS) && snapTS.LT(dropTS) {
			common.DoIfDebugEnabled(func() {
				logutil.Debug(
					"GCJOB-DEBUG-2",
					zap.String("name", obj.ObjectName().String()),
					zap.String("pitr", snapTS.ToString()),
					zap.String("create-ts", createTS.ToString()),
					zap.String("drop-ts", dropTS.ToString()),
				)
			})
			return true
		} else if snapTS.LT(createTS) {
			left = mid + 1
		} else {
			right = mid - 1
		}
	}
	return false
}
