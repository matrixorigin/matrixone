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
	"strconv"
	"strings"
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
	ColKind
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
	accountCatalogKey    = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, "mo_account"}.ErrString(nil)
	sysUniqueIndexPrefix = strings.TrimSuffix(types.Tuple{
		uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.UniqueIndexTableNamePrefix,
	}.ErrString(nil), ")")
	branchOriginCatalogKey   = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.MO_BRANCH_ORIGIN}.ErrString(nil)
	branchMetadataCatalogKey = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.MO_BRANCH_METADATA}.ErrString(nil)
)

func (table *tableInfo) needsAllTenantSnapshots() bool {
	// Restoring a tenant resolves its historical identity in sys.mo_account.
	// Its account_name index has a generated name and GC has no owner mapping.
	// Conservatively retain sys.mo_catalog unique indexes at the same timestamps.
	return table.pk == branchOriginCatalogKey || table.pk == branchMetadataCatalogKey ||
		table.pk == accountCatalogKey || strings.HasPrefix(table.pk, sysUniqueIndexPrefix)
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
	return processHistoryObjects(ctx, st.objects, fs, idxes, ds, mp, processor)
}

// GC and backup share the block reader. Backup keys its objects by the
// complete object ID since one segment can contain several files.
func processHistoryObjects[K comparable](
	ctx context.Context, objects map[K]*objectInfo,
	fs fileservice.FileService, idxes []uint16,
	ds *BackupDeltaLocDataSource, mp *mpool.MPool,
	processor func(bat *batch.Batch, r int) error,
) error {
	for _, object := range objects {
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
			for r := 0; r < bat.Vecs[0].Length(); r++ {
				if err := processor(bat, r); err != nil {
					bat.Clean(mp)
					return err
				}
			}
			bat.Clean(mp)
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

	// Each ID owns one logical lifetime. Names refer only to live IDs.
	tableIDIndex map[uint64]*tableInfo
	liveNames    map[string]uint64
	// During an incremental scan the local indexes contain only changes.
	// A zero ID shadows a removed name in the published catalog.
	base *SnapshotMeta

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
		liveNames:        make(map[string]uint64),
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
		next = sm.stageScanLocked()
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
	if rebuild {
		sm.tables, sm.tableIDIndex, sm.liveNames = next.tables, next.tableIDIndex, next.liveNames
	} else {
		for _, table := range next.tableIDIndex {
			sm.indexTable(table)
		}
		for name, id := range next.liveNames {
			sm.setOwner(name, id)
		}
	}
	return nil
}

// Only the small snapshot-object indexes and pending carriers are copied.
// Table records are immutable during replay. The cleaner serializes writers
// until scan returns, so readers continue to see the last durable window.
func (sm *SnapshotMeta) stageScanLocked() *SnapshotMeta {
	next := NewSnapshotMeta()
	next.base = sm
	next.objects = copyObjectsLocked(sm.objects)
	next.tombstones = copyObjectsLocked(sm.tombstones)
	next.aobjDelTsMap = maps.Clone(sm.aobjDelTsMap)
	next.snapshotTableIDs = maps.Clone(sm.snapshotTableIDs)
	next.pendingCatalog = *sm.pendingCatalog.clone()
	next.pitr = *sm.pitr.clone()
	next.iscp = *sm.iscp.clone()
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

// Catalog inserts and deletes use the same checkpoint interval. Resolve
// storage-only columns from metadata, including the optional abort flag.
func visitCatalogChanges(
	ctx context.Context, fs fileservice.FileService, obj *objectInfo, start, end types.TS,
	columns []uint16, apply func([]*vector.Vector, int, types.TS) error,
) (bool, error) {
	if obj.stats.BlkCnt() != 1 {
		return false, moerr.NewInternalErrorf(ctx, "expected one appendable mo_tables block, got %d", obj.stats.BlkCnt())
	}
	b, _, layout, err := ioutil.LoadOneBlockWithSpecialLayout(ctx, fs, obj.stats.ObjectLocation(), objectio.SchemaData)
	if err != nil {
		return false, err
	}
	defer b.Clean(common.DebugAllocator)
	pos, ok := layout.Resolve(objectio.SEQNUM_COMMITTS)
	if !ok || int(pos) >= len(b.Vecs) || b.Vecs[pos].GetType().Oid != types.T_TS || b.Vecs[pos].HasNull() {
		return false, moerr.NewInternalError(ctx, "invalid mo_tables commit timestamp column")
	}
	commits := b.Vecs[pos]
	var aborts *vector.Vector
	if pos, ok := layout.Resolve(objectio.SEQNUM_ABORT); ok {
		if int(pos) >= len(b.Vecs) || b.Vecs[pos].GetType().Oid != types.T_bool || b.Vecs[pos].Length() != commits.Length() || b.Vecs[pos].HasNull() {
			return false, moerr.NewInternalError(ctx, "invalid mo_tables abort column")
		}
		aborts = b.Vecs[pos]
	}
	projected := make([]*vector.Vector, len(columns))
	for i, idx := range columns {
		if int(idx) >= len(b.Vecs) || b.Vecs[idx].Length() != commits.Length() {
			return false, moerr.NewInternalErrorf(ctx, "invalid mo_tables column %d", idx)
		}
		projected[i] = b.Vecs[idx]
	}
	pending := false
	for i := range commits.Length() {
		if aborts != nil && vector.GetFixedAtNoTypeCheck[bool](aborts, i) {
			continue
		}
		at := vector.GetFixedAtNoTypeCheck[types.TS](commits, i)
		if at.GT(&end) {
			pending = true
		} else if !at.LT(&start) {
			if err := apply(projected, i, at); err != nil {
				return false, err
			}
		}
	}
	return pending, nil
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
	var creates []*tableInfo
	if compacted {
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

	var packer types.Packer
	defer packer.Close()
	addTable := func(cols []*vector.Vector, i int, at types.TS) error {
		table, err := sm.readCatalogRow(&packer, cols, i, at)
		if err != nil {
			return err
		}
		creates = append(creates, table)
		return nil
	}
	for _, obj := range orderedInfos {
		if !obj.deleteAt.IsEmpty() {
			sm.aobjDelTsMap[obj.deleteAt] = struct{}{}
		}
		pending, err := visitCatalogChanges(ctx, fs, obj, startts, endts, catalogRowColumns[:], addTable)
		if err != nil {
			return err
		}
		if !pending && !obj.deleteAt.IsEmpty() && !obj.deleteAt.GT(&endts) {
			delete(tObjects, *obj.stats.ObjectName().ObjectId())
		}
	}
	var deleteRows []tombstone
	addDelete := func(cols []*vector.Vector, i int, at types.TS) error {
		if _, ok := sm.aobjDelTsMap[at]; ok {
			return nil
		}
		pk, err := decodeCatalogKey(cols[1].GetRawBytesAt(i))
		if err != nil {
			return err
		}
		rid := vector.GetFixedAtWithTypeCheck[types.Rowid](cols[0], i)
		deleteRows = append(deleteRows, tombstone{rowid: rid, pk: pk, ts: at})
		return nil
	}
	for id, obj := range tTombstones {
		pending, err := visitCatalogChanges(ctx, fs, obj, startts, endts, objectio.TombstoneSeqnums_CN_Created, addDelete)
		if err != nil {
			return err
		}
		if !pending && !obj.deleteAt.IsEmpty() && !obj.deleteAt.GT(&endts) {
			delete(tTombstones, id)
		}
	}
	var live []*tableInfo
	if compacted {
		if err := sm.restoreFlushedTables(ctx, fs, data.mp, &packer, endts, &baseline, deleteRows, &live); err != nil {
			return err
		}
	}
	sm.replayCatalog(creates, deleteRows)
	// A visible immutable row is authoritative at the checkpoint horizon,
	// even if compaction removed the corresponding appendable CREATE.
	for _, table := range live {
		sm.bindTable(table, endts)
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

// Estimate distinct live tables from the flushed baseline only. Appendable
// history can repeat the same table many times. Tombstones may refer to
// retired objects, so subtracting them deliberately underestimates capacity.
func (st *specialTableInfo) catalogSizeHint() int {
	liveRows := func(objects objectIndex) int64 {
		var rows int64
		for _, obj := range objects {
			if !obj.deleteAt.IsEmpty() {
				continue
			}
			count := int64(obj.stats.Rows())
			if count > int64(obj.stats.BlkCnt())*objectio.BlockMaxRows {
				continue
			}
			rows += count
		}
		return rows
	}
	// Bound speculative allocations even if checkpoint counts are inaccurate.
	const maxHint = 1 << 20
	return int(min(maxHint, max(0, liveRows(st.objects)-liveRows(st.tombstones))))
}

// An immutable mo_tables block can be the last record of a dropped table.
// Read it once, keeping masked and retired rows out of the live name index.
// A visible row supplies the current name even if its CREATE was collected.
func (sm *SnapshotMeta) restoreFlushedTables(
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool, packer *types.Packer, end types.TS, baseline *specialTableInfo,
	deletes []tombstone, live *[]*tableInfo,
) error {
	targets := make(map[types.Blockid][]*tombstone)
	for i := range deletes {
		row := &deletes[i]
		if baseline.objects[*row.rowid.BorrowObjectID()] != nil {
			bid := row.rowid.CloneBlockID()
			targets[bid] = append(targets[bid], row)
		}
	}

	history := make(map[uint64]*tableInfo)
	if n := baseline.catalogSizeHint(); n > 0 && len(sm.tableIDIndex) == 0 && len(sm.liveNames) == 0 {
		sm.tableIDIndex = make(map[uint64]*tableInfo, n)
		sm.liveNames = make(map[string]uint64, n)
		*live = make([]*tableInfo, 0, n)
	}
	err := baseline.visitCatalogBlocks(ctx, fs, end, func(block catalogBlock) error {
		return sm.restoreCatalogBlock(ctx, fs, mp, packer, block, end, history, targets[block.id], live)
	})
	if err != nil {
		return err
	}
	for tid, table := range history {
		if sm.tableIDIndex[tid] == nil {
			sm.indexTable(table)
		}
	}
	return nil
}

func (sm *SnapshotMeta) restoreCatalogBlock(
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool, packer *types.Packer, block catalogBlock,
	end types.TS, history map[uint64]*tableInfo, deletes []*tombstone, live *[]*tableInfo,
) error {
	loc := block.obj.stats.ObjectLocation()
	loc.SetID(block.id.Sequence())
	b, _, err := ioutil.LoadOneBlockWithIndex(ctx, fs, catalogRowColumns[:], loc, objectio.SchemaData)
	if err != nil {
		return err
	}
	defer b.Clean(mp)
	ids := vector.MustFixedColWithTypeCheck[uint64](b.Vecs[0])
	if block.mask.CountRange(uint64(len(ids)), objectio.BlockMaxRows) > 0 {
		return moerr.NewInternalError(ctx, "catalog delete exceeds block row count")
	}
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
		until := block.obj.deleteAt
		if block.mask.Contains(uint64(i)) {
			until = end
		}
		if until.IsEmpty() {
			table, err := sm.readCatalogRow(packer, b.Vecs, i, types.TS{})
			if err != nil {
				return err
			}
			*live = append(*live, table)
			continue
		}
		if sm.tableIDIndex[tid] != nil {
			continue
		}
		if prev := history[tid]; prev != nil && !until.GT(&prev.deleteAt) {
			continue
		}
		table, err := decodeCatalogRow(packer, b.Vecs, i)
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

// Keep the released .acct spelling when it preserves both name boundaries.
// Otherwise retain the catalog key itself. Its uint32 type tag is distinct
// from the opening parenthesis of a text key.
func catalogNameKey(raw []byte, account uint32, db, name []byte) string {
	if bytes.IndexByte(db, ',') >= 0 || bytes.IndexByte(name, ',') >= 0 {
		return string(raw)
	}
	var digits [10]byte // decimal uint32
	id := strconv.AppendUint(digits[:0], uint64(account), 10)
	var b strings.Builder
	b.Grow(len(id) + len(db) + len(name) + len("(,,)"))
	b.WriteByte('(')
	b.Write(id)
	b.WriteByte(',')
	b.Write(db)
	b.WriteByte(',')
	b.Write(name)
	b.WriteByte(')')
	return b.String()
}

func decodeCatalogKey(raw []byte) (string, error) {
	key, _, err := types.UnpackTo(raw, make(types.Tuple, 0, 3), make([]types.T, 0, 3))
	if err != nil {
		return "", err
	}
	if len(key) != 3 {
		return "", moerr.NewInternalErrorNoCtxf("expected 3 fields in mo_tables key, got %d", len(key))
	}
	account, okAccount := key[0].(uint32)
	db, okDB := key[1].([]byte)
	name, okName := key[2].([]byte)
	if !okAccount || !okDB || !okName {
		return "", moerr.NewInternalErrorNoCtx("invalid mo_tables key types")
	}
	return catalogNameKey(raw, account, db, name), nil
}

// Reuse the projected columns only when they reproduce the stored key
// byte for byte. Otherwise the stored tuple remains authoritative.
func catalogRowKey(packer *types.Packer, raw []byte, account uint32, db, name []byte) (string, error) {
	packer.Reset()
	packer.EncodeUint32(account)
	packer.EncodeStringType(db)
	packer.EncodeStringType(name)
	if packer.Err() == nil && bytes.Equal(raw, packer.GetBuf()) {
		return catalogNameKey(raw, account, db, name), nil
	}
	return decodeCatalogKey(raw)
}

func decodeCatalogRow(packer *types.Packer, cols []*vector.Vector, i int) (*tableInfo, error) {
	account := vector.MustFixedColWithTypeCheck[uint32](cols[1])[i]
	pk, err := catalogRowKey(packer, cols[5].GetRawBytesAt(i), account, cols[4].GetBytesAt(i), cols[3].GetBytesAt(i))
	if err != nil {
		return nil, err
	}
	return &tableInfo{
		tid:       vector.MustFixedColWithTypeCheck[uint64](cols[0])[i],
		accountID: account,
		dbID:      vector.MustFixedColWithTypeCheck[uint64](cols[2])[i],
		pk:        pk,
	}, nil
}

func (sm *SnapshotMeta) indexTable(table *tableInfo) {
	if sm.tables[table.accountID] == nil {
		sm.tables[table.accountID] = make(map[uint64]*tableInfo)
	}
	sm.tables[table.accountID][table.tid] = table
	sm.tableIDIndex[table.tid] = table
}

func (sm *SnapshotMeta) lookupTable(id uint64) *tableInfo {
	if table := sm.tableIDIndex[id]; table != nil || sm.base == nil {
		return table
	}
	return sm.base.tableIDIndex[id]
}

func (sm *SnapshotMeta) owner(pk string) uint64 {
	if id, ok := sm.liveNames[pk]; ok || sm.base == nil {
		return id
	}
	return sm.base.liveNames[pk]
}

func (sm *SnapshotMeta) setOwner(pk string, id uint64) {
	if id == 0 && sm.base == nil {
		delete(sm.liveNames, pk)
	} else {
		sm.liveNames[pk] = id
	}
}

// Apply both incremental and compacted DDL in commit order. Deletes at
// the same timestamp close the previous binding before ALTER installs its
// replacement. A surviving physical target wins over a reused name.
func (sm *SnapshotMeta) replayCatalog(creates []*tableInfo, drops []tombstone) {
	slices.SortStableFunc(creates, func(a, b *tableInfo) int { return a.createAt.Compare(&b.createAt) })
	slices.SortFunc(drops, func(a, b tombstone) int { return a.ts.Compare(&b.ts) })
	for _, drop := range drops {
		for len(creates) > 0 && creates[0].createAt.LT(&drop.ts) {
			sm.bindTable(creates[0], creates[0].createAt)
			creates = creates[1:]
		}
		id := sm.owner(drop.pk)
		if id != 0 && (drop.targetID == 0 || drop.targetID == id) {
			sm.retireTable(id, drop.ts)
		}
	}
	for _, table := range creates {
		sm.bindTable(table, table.createAt)
	}
}

func (sm *SnapshotMeta) retireTable(id uint64, at types.TS) {
	old := *sm.lookupTable(id)
	old.deleteAt = at
	sm.indexTable(&old)
	sm.setOwner(old.pk, 0)
}

// Names can move between IDs and an ID can change names. When a DROP
// is missing, reuse bounds the old owner's lifetime. A rename or ALTER
// keeps the original creation time for snapshot protection.
func (sm *SnapshotMeta) bindTable(table *tableInfo, at types.TS) {
	owner := sm.owner(table.pk)
	if owner != 0 && owner != table.tid {
		sm.retireTable(owner, at)
	}
	if old := sm.lookupTable(table.tid); old != nil {
		if old.pk != table.pk && sm.owner(old.pk) == table.tid {
			sm.setOwner(old.pk, 0)
		}
		if table.createAt.IsEmpty() || old.createAt.LT(&table.createAt) {
			table.createAt = old.createAt
		}
		// The flushed copy may already have been replayed from its CREATE.
		if owner == table.tid && *old == *table {
			return
		}
	}
	sm.indexTable(table)
	sm.setOwner(table.pk, table.tid)
}

func (sm *SnapshotMeta) readCatalogRow(packer *types.Packer, cols []*vector.Vector, i int, createAt types.TS) (*tableInfo, error) {
	table, err := decodeCatalogRow(packer, cols, i)
	if err != nil {
		return nil, err
	}
	tid, account := table.tid, table.accountID
	name, dbName := cols[3].UnsafeGetStringAt(i), cols[4].UnsafeGetStringAt(i)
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
	table.createAt = createAt
	return table, nil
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

// DROP ACCOUNT retires the tenant's snapshot, user and role catalogs in
// one transaction. Require that exact generation in the checkpoint. A
// missing table, a catalog replacement or a name reused by another account
// is not evidence that a snapshot can be retired.
type droppedSnapshotCatalog struct {
	owner          uint32
	since, dropped types.TS
}

func (sm *SnapshotMeta) droppedSnapshotCatalogLocked(tid uint64, table *tableInfo) (droppedSnapshotCatalog, bool) {
	var source droppedSnapshotCatalog
	key := func(name string) string {
		return (types.Tuple{table.accountID, catalog2.MO_CATALOG, name}).ErrString(nil)
	}
	if _, ok := sm.snapshotTableIDs[tid]; !ok || table.accountID == catalog2.System_Account ||
		table.deleteAt.IsEmpty() || table.deleteAt == types.MaxTs() || table.tid != tid ||
		sm.tables[table.accountID][tid] != table || table.pk != key(catalog2.MO_SNAPSHOTS) {
		return source, false
	}
	seen := map[string]bool{table.pk: false, key(catalog2.MO_USER): false, key("mo_role"): false}
	for id, t := range sm.tables[table.accountID] {
		if t == nil {
			return source, false
		}
		duplicate, relevant := seen[t.pk]
		if !relevant {
			continue
		}
		if duplicate || t.accountID != table.accountID || t.dbID != catalog2.MO_CATALOG_ID ||
			t.tid != id || sm.tableIDIndex[id] != t || t.createAt.IsEmpty() || t.deleteAt != table.deleteAt {
			return source, false
		}
		seen[t.pk] = true
		if t.createAt.GT(&source.since) {
			source.since = t.createAt
		}
	}
	for _, found := range seen {
		if !found {
			return source, false
		}
	}
	source.owner, source.dropped = table.accountID, table.deleteAt
	return source, true
}

// Classify the entire source, never subtract a timestamp from the merged
// account list. Mixed catalogs must remain readable by subsequent GC passes.
func (src droppedSnapshotCatalog) selfOwnedOnly(
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool,
	objects map[objectio.Segmentid]*objectInfo,
) (bool, error) {
	for _, object := range objects {
		if object.stats.BlkCnt() == 0 {
			return false, nil
		}
		for i := uint32(0); i < object.stats.BlkCnt(); i++ {
			blk := object.stats.ConstructBlockInfo(uint16(i))
			loc := blk.MetaLocation()
			meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
			if err != nil {
				return false, err
			}
			// Legacy blocks may have a hidden commit timestamp instead of kind.
			b := meta.MustDataMeta().GetBlockMeta(uint32(loc.ID()))
			if b.GetMaxSeqnum() < ColKind || b.GetMetaColumnCount() <= ColKind ||
				types.T(b.ColumnMeta(ColKind).DataType()) != types.T_varchar ||
				types.T(b.ColumnMeta(ColSName).DataType()) != types.T_varchar {
				return false, nil
			}
			// Check every physical row. Aborted rows can only veto retirement.
			bat, _, err := ioutil.LoadOneBlockWithIndex(ctx, fs,
				[]uint16{ColTS, ColLevel, ColObjId, ColSName, ColKind}, loc, objectio.SchemaData)
			if err != nil {
				return false, err
			}
			ok := bat.RowCount() > 0 && bat.RowCount() == int(b.GetRows()) && src.onlyUserAccountSnapshots(bat)
			bat.Clean(mp)
			if !ok {
				return false, nil
			}
		}
	}
	return true, nil
}

func (src droppedSnapshotCatalog) onlyUserAccountSnapshots(bat *batch.Batch) bool {
	for i := 0; i < bat.RowCount(); i++ {
		for _, v := range bat.Vecs {
			if v.IsNull(uint64(i)) {
				return false
			}
		}
		ts := types.BuildTS(vector.GetFixedAtWithTypeCheck[int64](bat.Vecs[0], i), 0)
		name := bat.Vecs[3].UnsafeGetStringAt(i)
		// CCPR snapshots also have kind=user.
		if ts.LT(&src.since) || !ts.LT(&src.dropped) ||
			vector.GetFixedAtWithTypeCheck[types.Enum](bat.Vecs[1], i) != SnapshotTypeAccount ||
			vector.GetFixedAtWithTypeCheck[uint64](bat.Vecs[2], i) != uint64(src.owner) ||
			bat.Vecs[4].UnsafeGetStringAt(i) != "user" || name == "" ||
			strings.HasPrefix(strings.ToLower(name), "ccpr_") {
			return false
		}
	}
	return true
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
	dropped := make(map[uint64]droppedSnapshotCatalog)
	for tid := range objects {
		if table := sm.tableIDIndex[tid]; table != nil && !table.deleteAt.IsEmpty() &&
			len(extraClusterTS) == 0 && len(tombstones[tid]) == 0 {
			if source, ok := sm.droppedSnapshotCatalogLocked(tid, table); ok {
				dropped[tid] = source
			}
		}
	}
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
		if source, ok := dropped[tid]; ok && len(objMap) > 0 {
			release, inspectErr := source.selfOwnedOnly(ctx, fs, mp, objMap)
			if inspectErr != nil {
				if err = context.Cause(ctx); err != nil {
					return nil, err
				}
				// Without proof of ownership, keep this source on the normal
				// visibility scan. A failure there still aborts the entire pass.
				logutil.Warn("GC-Snapshot-Catalog-Inspection-Failed",
					zap.Uint32("owner", source.owner), zap.Uint64("tid", tid),
					zap.Error(inspectErr))
			} else if release {
				logutil.Info("GC-Retired-Snapshot-Catalog",
					zap.Uint32("owner", source.owner), zap.Uint64("tid", tid),
					zap.String("dropped", source.dropped.ToString()))
				continue
			}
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

// pitrRangeStart keeps backup selection and GC on the same calendar and
// duration rules. Policy creation can further narrow a table or database range.
func pitrRangeStart(gcTime time.Time, val int, unit string) types.TS {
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

	return types.BuildTS(ts.UnixNano(), 0)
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
		pitrTS := pitrRangeStart(gcTime, val, unit)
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

// Earlier writers used four ordinary blocks or marked a drained catalog
// with schema version 1. New files keep the released data schema and store
// the two catalog indexes in ObjectIO's first auxiliary schema.
const catalogSnapshotVersion uint32 = 1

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
	// Keep the original data and optional delta blocks visible to older readers.
	// Write both auxiliary blocks, even when empty, so an explicitly drained
	// catalog cannot be mistaken for missing recovery information.
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	if err != nil {
		return 0, err
	}
	if _, err = writer.WriteWithoutSeqnum(containers.ToCNBatch(data)); err != nil {
		return 0, err
	}
	if delta.Length() > 0 {
		if _, err = writer.WriteWithoutSeqnum(containers.ToCNBatch(delta)); err != nil {
			return 0, err
		}
	}
	for _, bat := range []*containers.Batch{pending, pendingDelta} {
		if _, _, err = writer.WriteSubBlock(containers.ToCNBatch(bat), objectio.CkpMetaStart); err != nil {
			return 0, err
		}
	}
	if _, err = writer.WriteEnd(context.Background()); err != nil {
		return 0, err
	}
	stats := writer.GetObjectStats()
	return stats.OriginSize(), nil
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

// SaveTableInfo keeps all table IDs in block zero, as required by the released reader.
func (sm *SnapshotMeta) SaveTableInfo(name string, fs fileservice.FileService) (uint32, error) {
	return sm.saveTableInfo(name, fs, common.DebugAllocator, false)
}

// SavePagedTableInfo is opt-in. Released readers reject continuation blocks.
func (sm *SnapshotMeta) SavePagedTableInfo(name string, fs fileservice.FileService) (uint32, error) {
	return sm.saveTableInfo(name, fs, common.DebugAllocator, true)
}

// The first table page is block zero. Blocks 1-4 retain their fixed
// special-index positions. Extra table pages follow the special indexes.
const tablePageRows = 16 * 1024

func (sm *SnapshotMeta) saveTableInfo(name string, fs fileservice.FileService, mp *mpool.MPool, paged bool) (uint32, error) {
	tables := newSnapshotTableBatch(mp)
	defer tables.Close()
	snapshots := newSnapshotTableBatch(mp)
	defer snapshots.Close()
	pitr := newSnapshotTableBatch(mp)
	defer pitr.Close()
	iscp := newSnapshotTableBatch(mp)
	defer iscp.Close()
	for id := range sm.snapshotTableIDs {
		if table := sm.lookupTable(id); table != nil {
			if err := snapshots.append(table, mp); err != nil {
				return 0, err
			}
		}
	}
	for _, special := range []struct {
		id    uint64
		batch *snapshotTableBatch
	}{{sm.pitr.tid, pitr}, {sm.iscp.tid, iscp}} {
		if table := sm.lookupTable(special.id); table != nil {
			if err := special.batch.append(table, mp); err != nil {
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
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	if err != nil {
		return 0, err
	}
	rows := len(sm.tableIDIndex)
	if sm.base != nil {
		rows += len(sm.base.tableIDIndex)
	}
	if paged {
		rows = min(rows, tablePageRows)
	}
	for _, v := range tables.Vecs {
		if err := v.GetDownstreamVector().PreExtend(rows, mp); err != nil {
			return 0, err
		}
	}
	// Always emit the four fixed slots, including empty indexes. Only the
	// opt-in layout can append table data after them.
	indexes := []*containers.Batch{snapshots.Batch, deletes, pitr.Batch, iscp.Batch}
	flush := func() error {
		if _, err := writer.WriteWithoutSeqnum(containers.ToCNBatch(tables.Batch)); err != nil {
			return err
		}
		tables.CleanOnlyData()
		for _, block := range indexes {
			if _, err := writer.WriteWithoutSeqnum(containers.ToCNBatch(block)); err != nil {
				return err
			}
		}
		indexes = nil
		return nil
	}
	appendTable := func(table *tableInfo) error {
		if paged && tables.Length() == tablePageRows {
			if err := flush(); err != nil {
				return err
			}
		}
		return tables.append(table, mp)
	}
	if sm.base != nil {
		for id, table := range sm.base.tableIDIndex {
			if sm.tableIDIndex[id] == nil {
				if err := appendTable(table); err != nil {
					return 0, err
				}
			}
		}
	}
	for _, table := range sm.tableIDIndex {
		if err := appendTable(table); err != nil {
			return 0, err
		}
	}
	if err := flush(); err != nil {
		return 0, err
	}
	if _, err := writer.WriteEnd(context.Background()); err != nil {
		return 0, err
	}
	stats := writer.GetObjectStats()
	return stats.OriginSize(), nil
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
		sm.setOwner(pk, tid)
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
	auxiliary  bool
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
	blocks, subCount, err := reader.LoadAllBlocksWithSubCount(ctx, common.DebugAllocator)
	if err != nil {
		return nil, err
	}
	if len(blocks) != 1 && len(blocks) != 2 && len(blocks) != 4 {
		return nil, moerr.NewInternalErrorf(ctx, "unexpected snapshot metadata block count %d", len(blocks))
	}
	if subCount != 0 && (version != 0 || len(blocks) > 2) {
		return nil, moerr.NewInternalError(ctx, "conflicting catalog metadata")
	}
	return &snapshotFile{
		reader:     reader,
		blocks:     blocks,
		hasCatalog: subCount != 0 || version == catalogSnapshotVersion || len(blocks) == 4,
		auxiliary:  subCount != 0,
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
	if !file.auxiliary && len(file.blocks) < 4 {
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
	if !file.hasCatalog {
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
	pending.init()
	indexes := []objectIndex{pending.objects, pending.tombstones}
	if file.auxiliary {
		batches, release, err := file.reader.LoadSubColumns(ctx, idxes, nil, 0, common.DebugAllocator)
		if release != nil {
			defer release()
		}
		if err != nil {
			return err
		}
		if len(batches) != len(indexes) {
			return moerr.NewInternalError(ctx, "incomplete pending catalog")
		}
		for i, b := range batches {
			if err := restorePendingBlock(ctx, b, indexes[i]); err != nil {
				return err
			}
		}
		return nil
	}
	// Older catalog snapshots carried pending rows after the data blocks.
	if len(file.blocks) == 4 {
		for i, objects := range indexes {
			block := file.blocks[2+i]
			if block.GetRows() == 0 {
				continue
			}
			b, release, err := file.reader.LoadColumns(ctx, idxes, nil, block.GetID(), common.DebugAllocator)
			if err != nil {
				return err
			}
			defer release()
			if err := restorePendingBlock(ctx, b, objects); err != nil {
				return err
			}
		}
	}
	return nil
}

func restorePendingBlock(ctx context.Context, b *batch.Batch, objects objectIndex) error {
	for i, typ := range objectInfoSchemaTypes {
		if b.Vecs[i].GetType().Oid != typ.Oid {
			return moerr.NewInternalErrorf(ctx, "invalid pending catalog column %d", i)
		}
	}
	stats := b.Vecs[slices.Index(objectInfoSchemaAttr, catalog.ObjectAttr_ObjectStats)]
	creates := vector.MustFixedColWithTypeCheck[types.TS](b.Vecs[slices.Index(objectInfoSchemaAttr, catalog.EntryNode_CreateAt)])
	deletes := vector.MustFixedColWithTypeCheck[types.TS](b.Vecs[slices.Index(objectInfoSchemaAttr, catalog.EntryNode_DeleteAt)])
	tids := vector.MustFixedColWithTypeCheck[uint64](b.Vecs[slices.Index(objectInfoSchemaAttr, SnapshotAttr_TID)])
	if len(creates) != len(deletes) || len(creates) != len(tids) || len(creates) != stats.Length() || len(creates) != b.RowCount() {
		return moerr.NewInternalError(ctx, "incomplete pending mo_tables metadata")
	}

	for row, created := range creates {
		raw := stats.GetBytesAt(row)
		if !IsMoTable(tids[row]) || len(raw) != objectio.ObjectStatsLen {
			return moerr.NewInternalError(ctx, "invalid pending mo_tables object stats")
		}
		obj := &objectInfo{createAt: created, deleteAt: deletes[row], stats: objectio.ObjectStats(raw)}
		objects[*obj.stats.ObjectName().ObjectId()] = obj
	}
	return nil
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
		attrs := tableInfoSchemaAttr
		columns := idxes
		rebuild := sm.RebuildTableInfo
		switch types.Enum(id) {
		case SnapshotTidIdx:
			rebuild = sm.RebuildTid
		case AObjectDelIdx:
			attrs = aObjectDelSchemaAttr
			columns = []uint16{0}
			rebuild = sm.RebuildAObjectDel
		case PitrTidIdx:
			rebuild = sm.RebuildPitr
		case IscpTidIdx:
			rebuild = sm.RebuildIscp
		}
		mobat, release, err := reader.LoadColumns(ctx, columns, nil, block.GetID(), common.DebugAllocator)
		if err != nil {
			return err
		}
		bat := containers.NewBatch()
		for i, attr := range attrs {
			bat.AddVector(attr, containers.ToTNVector(mobat.Vecs[i], common.DebugAllocator))
		}
		rebuild(bat)
		bat.Close()
		release()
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
		if info.needsAllTenantSnapshots() {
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

	var catalogSnapshots []types.TS
	var catalogPITR types.TS
	catalogHistoryLoaded := false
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
			if table.needsAllTenantSnapshots() {
				// A replaced generation remains readable at tenant snapshot timestamps.
				if !catalogHistoryLoaded {
					catalogSnapshots = compute.SortAndDedup(snapshots.ToTsList(), (*types.TS).LT, (*types.TS).EQ)
					catalogPITR = pitr.MinTS()
					catalogHistoryLoaded = true
				}
				applicableSnapshots, ts = catalogSnapshots, &catalogPITR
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
