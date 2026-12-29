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
	"sync"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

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
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/blockio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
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

type pitrOwnership struct {
	parentID, logicalID uint64
}

type tableInfo struct {
	owner     pitrOwnership
	accountID uint32
	dbID      uint64
	tid       uint64
	createAt  types.TS
	deleteAt  types.TS
	pk        string
}

var (
	pitrCatalogKey           = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.MO_PITR}.ErrString(nil)
	branchOriginCatalogKey   = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.MO_BRANCH_ORIGIN}.ErrString(nil)
	branchMetadataCatalogKey = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.MO_BRANCH_METADATA}.ErrString(nil)
)

func (table *tableInfo) needsAllTenantSnapshots() bool {
	return table.pk == pitrCatalogKey || table.pk == branchOriginCatalogKey || table.pk == branchMetadataCatalogKey
}

func (table *tableInfo) isDatabaseRestoreCatalog() bool {
	if table.dbID != catalog2.MO_CATALOG_ID {
		return false
	}
	// Database restore reads the database defaults and routines, and validates
	// their identities against the principal catalogs at the same timestamp.
	for _, name := range [...]string{
		catalog2.MO_STORED_PROCEDURE, "mo_user_defined_function", "mo_function_revisions",
		catalog2.MO_USER, "mo_role", "mo_user_grant", catalog2.MODatabaseDefaults,
	} {
		if table.pk == (types.Tuple{table.accountID, catalog2.MO_CATALOG, name}).ErrString(nil) {
			return true
		}
	}
	return false
}

// SnapshotInfo represents snapshot information at different levels
// Shared structure for both PITR and Snapshot functionality
type SnapshotInfo struct {
	cluster  []types.TS
	account  map[uint32][]types.TS
	database map[uint64][]types.TS
	tables   map[uint64][]types.TS

	// Earliest policy version still needed when compacting GC metadata.
	pitrHistoryStart types.TS

	// Database snapshots also protect these dependencies in the account
	// owning the snapshot table, even for a database with no user tables.
	databaseCatalog         map[uint32][]types.TS
	unscopedDatabaseCatalog []types.TS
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
		cluster:         make([]types.TS, 0),
		account:         make(map[uint32][]types.TS),
		database:        make(map[uint64][]types.TS),
		tables:          make(map[uint64][]types.TS),
		databaseCatalog: make(map[uint32][]types.TS),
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

// sortAndDedupTS sorts tss and drops repeated timestamps, in place.
func sortAndDedupTS(tss []types.TS) []types.TS {
	slices.SortFunc(tss, types.TxntsAscCompare)
	return slices.Compact(tss)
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
	tombstonesStats := make([]objectio.ObjectStats, 0, len(st.tombstones))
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

			bat, _, err := blockio.BlockDataReadBackup(ctx, &blk, ds, idxes, types.TS{}, fs, mp)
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

func (idx objectIndex) clone() objectIndex {
	cloned := make(objectIndex, len(idx))
	for id, info := range idx {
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

	// Appendable mo_tables objects with committed rows beyond the scan watermark.
	pendingCatalog specialTableInfo
	pitr           specialTableInfo
	iscp           specialTableInfo

	// tables records all the table information of mo, the key is account id,
	// and the map is the mapping of table id and table information.
	//
	// tables is used to facilitate the use of an account id to obtain
	// all table information under the account.
	tables map[uint32]map[uint64]*tableInfo

	// Each physical ID has one record, retained after DROP until GC can
	// reclaim it. Only live tables own names.
	tableIDIndex map[uint64]*tableInfo
	liveNames    map[string]uint64

	// A private scan records only changes relative to the published catalog.
	// Rebuilds start with no base.
	base   *SnapshotMeta
	staged bool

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
// indexes together on success. The caller must serialize all writers for the
// entire scan. Readers can still use the published catalog during I/O.
// The callback must finish persistence before returning nil and must not
// retain the staged metadata after returning.
func (sm *SnapshotMeta) ApplyScan(rebuild bool, scan func(*SnapshotMeta) error) error {
	var next *SnapshotMeta
	if rebuild {
		next = NewSnapshotMeta()
	} else {
		sm.RLock()
		next = sm.stageScanLocked()
		sm.RUnlock()
	}
	next.staged = true
	if err := scan(next); err != nil {
		return err
	}
	sm.Lock()
	defer sm.Unlock()
	sm.publishLocked(next)
	return nil
}

func (sm *SnapshotMeta) publishLocked(next *SnapshotMeta) {
	sm.objects, sm.tombstones = next.objects, next.tombstones
	sm.aobjDelTsMap, sm.snapshotTableIDs = next.aobjDelTsMap, next.snapshotTableIDs
	sm.pendingCatalog, sm.pitr, sm.iscp = next.pendingCatalog, next.pitr, next.iscp
	if next.base == nil {
		sm.tables, sm.tableIDIndex, sm.liveNames = next.tables, next.tableIDIndex, next.liveNames
	} else {
		for _, table := range next.tableIDIndex {
			sm.indexTable(table)
		}
		for name, id := range next.liveNames {
			sm.setOwner(name, id)
		}
	}
}

// Only the small snapshot-object indexes and pending carriers are copied.
// Table records are immutable during replay. The cleaner serializes writers
// until scan returns, so readers continue to see the last durable window.
func (sm *SnapshotMeta) stageScanLocked() *SnapshotMeta {
	next := NewSnapshotMeta()
	next.base = sm
	next.objects = cloneObjectInfoMaps(sm.objects)
	next.tombstones = cloneObjectInfoMaps(sm.tombstones)
	next.aobjDelTsMap = maps.Clone(sm.aobjDelTsMap)
	next.snapshotTableIDs = maps.Clone(sm.snapshotTableIDs)
	next.pendingCatalog = *sm.pendingCatalog.clone()
	next.pitr = *sm.pitr.clone()
	next.iscp = *sm.iscp.clone()
	return next
}

type snapshotMetaState struct {
	objects          map[uint64]objectIndex
	tombstones       map[uint64]objectIndex
	aobjDelTsMap     map[types.TS]struct{}
	pendingCatalog   specialTableInfo
	pitr             specialTableInfo
	iscp             specialTableInfo
	tables           map[uint32]map[uint64]*tableInfo
	tableIDIndex     map[uint64]*tableInfo
	liveNames        map[string]uint64
	snapshotTableIDs map[uint64]struct{}
}

func cloneObjectInfoMaps(
	objects map[uint64]objectIndex,
) map[uint64]objectIndex {
	cloned := make(map[uint64]objectIndex, len(objects))
	for tid, infos := range objects {
		cloned[tid] = infos.clone()
	}
	return cloned
}

func (sm *SnapshotMeta) cloneStateLocked() snapshotMetaState {
	state := snapshotMetaState{
		objects:          cloneObjectInfoMaps(sm.objects),
		tombstones:       cloneObjectInfoMaps(sm.tombstones),
		aobjDelTsMap:     make(map[types.TS]struct{}, len(sm.aobjDelTsMap)),
		pendingCatalog:   *sm.pendingCatalog.clone(),
		pitr:             *sm.pitr.clone(),
		iscp:             *sm.iscp.clone(),
		tables:           make(map[uint32]map[uint64]*tableInfo, len(sm.tables)),
		tableIDIndex:     make(map[uint64]*tableInfo, len(sm.tableIDIndex)),
		liveNames:        maps.Clone(sm.liveNames),
		snapshotTableIDs: make(map[uint64]struct{}, len(sm.snapshotTableIDs)),
	}
	for ts := range sm.aobjDelTsMap {
		state.aobjDelTsMap[ts] = struct{}{}
	}
	for tid := range sm.snapshotTableIDs {
		state.snapshotTableIDs[tid] = struct{}{}
	}

	tableCopies := make(map[*tableInfo]*tableInfo, len(sm.tableIDIndex))
	cloneTable := func(info *tableInfo) *tableInfo {
		if info == nil {
			return nil
		}
		if copyInfo, ok := tableCopies[info]; ok {
			return copyInfo
		}
		copyInfo := *info
		tableCopies[info] = &copyInfo
		return &copyInfo
	}
	for account, infos := range sm.tables {
		state.tables[account] = make(map[uint64]*tableInfo, len(infos))
		for tid, info := range infos {
			state.tables[account][tid] = cloneTable(info)
		}
	}
	for tid, info := range sm.tableIDIndex {
		state.tableIDIndex[tid] = cloneTable(info)
	}
	return state
}

func (sm *SnapshotMeta) restoreStateLocked(state snapshotMetaState) {
	sm.objects = state.objects
	sm.tombstones = state.tombstones
	sm.aobjDelTsMap = state.aobjDelTsMap
	sm.pendingCatalog = state.pendingCatalog
	sm.pitr = state.pitr
	sm.iscp = state.iscp
	sm.tables = state.tables
	sm.tableIDIndex = state.tableIDIndex
	sm.liveNames = state.liveNames
	sm.snapshotTableIDs = state.snapshotTableIDs
}

// Clone returns a consistent snapshot of all state mutated by Update. Callers
// that span multiple checkpoint consumers can restore it if a later consumer
// fails before the scan commit boundary.
func (sm *SnapshotMeta) Clone() *SnapshotMeta {
	sm.RLock()
	state := sm.cloneStateLocked()
	sm.RUnlock()
	clone := NewSnapshotMeta()
	clone.restoreStateLocked(state)
	return clone
}

// RestoreFrom replaces all mutable snapshot state with a previously captured
// Clone. The source and destination may be used concurrently.
func (sm *SnapshotMeta) RestoreFrom(snapshot *SnapshotMeta) {
	if snapshot == nil || snapshot == sm {
		return
	}
	snapshot.RLock()
	state := snapshot.cloneStateLocked()
	snapshot.RUnlock()
	sm.Lock()
	sm.restoreStateLocked(state)
	sm.Unlock()
}

func copyObjectsLocked(
	objects map[uint64]objectIndex,
) map[uint64]objectIndex {
	newMap := make(map[uint64]objectIndex, len(objects))
	for k, v := range objects {
		newMap[k] = make(objectIndex, len(v))
		for kk, vv := range v {
			newMap[k][kk] = vv
		}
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

// Both mo_tables rows and their tombstones carry per-row MVCC columns.
// Resolve the columns against the loaded batch, including legacy layouts.
func loadCatalogBlock(
	ctx context.Context, fs fileservice.FileService, location objectio.Location,
) (*batch.Batch, []types.TS, []bool, error) {
	b, _, layout, err := ioutil.LoadOneBlockWithSpecialLayout(ctx, fs, location, objectio.SchemaData)
	if err != nil {
		return nil, nil, nil, err
	}
	pos, ok := layout.Resolve(objectio.SEQNUM_COMMITTS)
	if !ok {
		return nil, nil, nil, moerr.NewInternalError(ctx, "mo_tables object has no commit timestamp")
	}
	commits := vector.MustFixedColWithTypeCheck[types.TS](b.Vecs[pos])
	var aborts []bool
	if pos, ok := layout.Resolve(objectio.SEQNUM_ABORT); ok && !b.Vecs[pos].IsConstNull() {
		aborts = vector.MustFixedColWithTypeCheck[bool](b.Vecs[pos])
	}
	return b, commits, aborts, nil
}

// Backup can seek directly to mo_tables. Normal GC already has a reader
// over the full checkpoint. Both feed the same catalog replay path.
func (reader *CKPReader) forEachCatalogObject(ctx context.Context, collect func(objectio.ObjectStats, types.TS, types.TS, bool)) error {
	if reader.withTableID {
		return reader.ConsumeCheckpointWithTableID(ctx, func(_ context.Context, _ fileservice.FileService, obj objectio.ObjectEntry, tombstone bool) error {
			collect(obj.ObjectStats, obj.CreateTime, obj.DeleteTime, tombstone)
			return nil
		})
	}
	return reader.ForEachRow(ctx, func(_ uint32, _, tid uint64, kind int8, stats objectio.ObjectStats, created, dropped types.TS, _ types.Rowid) error {
		if IsMoTable(tid) {
			collect(stats, created, dropped, kind == ckputil.ObjectType_Tombstone)
		}
		return nil
	})
}

func (sm *SnapshotMeta) updateTableInfo(
	ctx context.Context,
	fs fileservice.FileService,
	data *CKPReader, startts, endts types.TS, compacted bool,
) error {
	// Checkpoints carry creation and retirement events, not every append.
	// The file is sealed before it is checkpointed, so it only needs to be
	// revisited while it contains committed rows ahead of the watermark.
	tObjects := sm.pendingCatalog.objects
	tTombstones := sm.pendingCatalog.tombstones
	// A compacted checkpoint can retain a flushed replacement after the
	// original appendable object has been reclaimed. Incrementals only need
	// the MVCC events, never the replacement rows.
	var baseline specialTableInfo
	var inserts []*tableInfo
	if compacted {
		baseline.init()
	}
	collect := func(stats objectio.ObjectStats, created, dropped types.TS, tombstone bool) {
		if tombstone {
			if stats.GetAppendable() {
				recordCatalogObject(tTombstones, stats, created, dropped)
			}
			if compacted {
				recordCatalogObject(baseline.tombstones, stats, created, dropped)
			}
		} else if stats.GetAppendable() {
			recordCatalogObject(tObjects, stats, created, dropped)
		} else if compacted {
			recordCatalogObject(baseline.objects, stats, created, dropped)
		}
	}
	if err := data.forEachCatalogObject(ctx, collect); err != nil {
		return err
	}
	orderedInfos := make([]*objectInfo, 0, len(tObjects))
	for _, info := range tObjects {
		orderedInfos = append(orderedInfos, info)
	}
	slices.SortFunc(orderedInfos, func(a, b *objectInfo) int {
		return a.createAt.Compare(&b.createAt)
	})

	packer := types.NewPacker()
	defer packer.Close()
	for _, obj := range orderedInfos {
		if obj.stats.BlkCnt() != 1 {
			logutil.Warn("GC-PANIC-UPDATE-TABLE-P1",
				zap.String("object", obj.stats.ObjectName().String()),
				zap.Uint32("blkCnt", obj.stats.BlkCnt()))
		}
		if !obj.deleteAt.IsEmpty() {
			sm.aobjDelTsMap[obj.deleteAt] = struct{}{}
		}
		objectBat, creates, aborts, err := loadCatalogBlock(ctx, fs, obj.stats.ObjectLocation())
		if err != nil {
			return err
		}
		var cols [len(catalogRowColumns)]*vector.Vector
		for j, idx := range catalogRowColumns {
			cols[j] = objectBat.Vecs[idx]
		}
		hasPending := false
		for i := range creates {
			if aborts != nil && aborts[i] {
				continue
			}
			createAt := creates[i]
			if createAt.GT(&endts) {
				hasPending = true
				continue
			}
			if createAt.LT(&startts) {
				continue
			}
			table, err := sm.readCatalogRow(packer, cols[:], i, createAt)
			if err != nil {
				return err
			}
			inserts = append(inserts, &table)
		}
		if !hasPending {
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
		objectBat, commitTSs, aborts, err := loadCatalogBlock(ctx, fs, obj.stats.ObjectLocation())
		if err != nil {
			return err
		}
		rowIDs := vector.MustFixedColWithTypeCheck[types.Rowid](objectBat.Vecs[0])
		hasPending := false
		for i := 0; i < len(commitTSs); i++ {
			if aborts != nil && aborts[i] {
				continue
			}
			commitTs := commitTSs[i]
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
			deleteRows = append(deleteRows, tombstone{
				rowid: rowIDs[i],
				pk:    pk.ErrString(nil),
				ts:    commitTs,
			})
		}
		if !hasPending {
			delete(tTombstones, id)
		}
	}
	if compacted {
		return sm.restoreFlushedTables(ctx, fs, data.mp, endts, &baseline, inserts, deleteRows)
	}
	sm.replayCatalog(inserts, deleteRows)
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
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool, end types.TS, baseline *specialTableInfo,
	inserts []*tableInfo, deletes []tombstone,
) error {
	targets := make(map[types.Blockid][]*tombstone)
	targeted := make(map[objectio.ObjectId]bool)
	for i := range deletes {
		row := &deletes[i]
		id := *row.rowid.BorrowObjectID()
		if baseline.objects[id] != nil {
			targeted[id] = true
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
	history := make(map[uint64]*tableInfo)
	packer := types.NewPacker()
	defer packer.Close()
	if n := baseline.catalogSizeHint(); n > 0 && len(sm.tableIDIndex) == 0 && len(sm.liveNames) == 0 {
		sm.tableIDIndex = make(map[uint64]*tableInfo, n)
		sm.liveNames = make(map[string]uint64, n)
	}
	read := func(objects []*objectInfo, masks catalogMasks, onLive func(tableInfo)) error {
		return readCatalogObjects(ctx, fs, mp, objects, func(readCtx context.Context, obj *objectInfo, block uint16, b *batch.Batch) error {
			bid := obj.stats.ConstructBlockId(block)
			return sm.restoreCatalogBlock(readCtx, packer, b, obj, end, masks[*bid.Object()].blocks[block], history, targets[bid], onLive)
		})
	}
	// Resolve historical lifetimes and physical delete targets before DDL.
	// Only objects with visible deletes need masks during this pass.
	objects := make([]*objectInfo, 0, len(baseline.objects))
	var after []*objectInfo
	for _, obj := range baseline.objects {
		objects = append(objects, obj)
	}
	var pending []*tableInfo
	err := withCatalogMasks(ctx, fs, end, objects, tombstones, func(group []*objectInfo, masks catalogMasks) error {
		var before []*objectInfo
		for _, obj := range group {
			id := *obj.stats.ObjectName().ObjectId()
			if targeted[id] || !obj.deleteAt.IsEmpty() || len(masks[id].blocks) > 0 {
				before = append(before, obj)
			} else {
				after = append(after, obj)
			}
		}
		return read(before, masks, func(row tableInfo) { pending = append(pending, &row) })
	})
	if err != nil {
		return err
	}
	for tid, table := range history {
		if sm.lookupTable(tid) == nil {
			sm.indexTable(table)
		}
	}
	sm.replayCatalog(inserts, deletes)
	// Flushed rows establish the final owner even when CREATE was collected.
	for _, row := range pending {
		if !sm.matchesFlushedTable(*row) {
			sm.bindTable(row, end)
		}
	}
	return read(after, nil, func(row tableInfo) { sm.bindFlushedTable(row, end) })
}

func readCatalogObjects(ctx context.Context, fs fileservice.FileService, mp *mpool.MPool, objects []*objectInfo,
	consume func(context.Context, *objectInfo, uint16, *batch.Batch) error,
) error {
	if len(objects) == 0 {
		return ctx.Err()
	}
	// Independent objects can overlap I/O. Apply one block at a time because
	// the catalog indexes, tombstone reader and key packer share replay state.
	var apply sync.Mutex
	reads, readCtx := errgroup.WithContext(ctx)
	reads.SetLimit(4)
	budget := semaphore.NewWeighted(catalogReadBudget)
	for _, obj := range objects {
		if readCtx.Err() != nil {
			break
		}
		reads.Go(func() error {
			if err := readCtx.Err(); err != nil {
				return err
			}
			return readCatalogBlocks(readCtx, fs, mp, &obj.stats, budget, func(block uint16, b *batch.Batch) error {
				apply.Lock()
				defer apply.Unlock()
				if err := readCtx.Err(); err != nil {
					return err
				}
				return consume(readCtx, obj, block, b)
			})
		})
	}
	if err := reads.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

// Share the projected byte budget across readers. A block larger than the
// budget can still make progress, but runs alone.
const catalogReadBudget = 8 << 20

// readCatalogBlocks coalesces adjacent blocks from one object.
func readCatalogBlocks(
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool,
	stats *objectio.ObjectStats, budget *semaphore.Weighted, consume func(uint16, *batch.Batch) error,
) error {
	loc := stats.ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
	if err != nil {
		return err
	}
	// A short checkpoint count would silently omit rows. A long one would
	// index past the end of the object inside the read worker.
	blocks, ok := meta.CheckedDataBlocks(uint16(stats.BlkCnt()))
	if !ok || uint32(len(blocks)) != stats.BlkCnt() {
		return moerr.NewInternalErrorf(ctx, "invalid mo_tables block index for %s (expected %d blocks)", loc.Name().String(), stats.BlkCnt())
	}
	data := meta.MustDataMeta()
	var ids [16]uint16
	for next := 0; next < len(blocks); {
		if err := ctx.Err(); err != nil {
			return err
		}
		group := ids[:0]
		var size int64
		for next < len(blocks) && len(group) < len(ids) {
			block := blocks[next]
			var n int64
			for _, col := range catalogRowColumns {
				if col >= block.GetMetaColumnCount() {
					return moerr.NewInternalErrorf(ctx, "missing mo_tables column %d in %s block %d", col, loc.Name().String(), next)
				}
				n += int64(block.ColumnMeta(col).Location().OriginSize())
			}
			if len(group) > 0 && size+n > catalogReadBudget {
				break
			}
			group = append(group, uint16(next))
			size += n
			next++
		}
		charge := min(size, catalogReadBudget)
		if err := budget.Acquire(ctx, charge); err != nil {
			return err
		}
		batches, err := objectio.ReadBlocksAllColumns(
			ctx, &data, loc.Name().String(), group, catalogRowColumns[:], fileservice.SkipAllCache, fs, mp,
		)
		for i, b := range batches {
			if err == nil {
				err = consume(group[i], b)
			}
			b.Clean(mp)
		}
		budget.Release(charge)
		if err != nil {
			return err
		}
	}
	return nil
}

func (sm *SnapshotMeta) restoreCatalogBlock(
	ctx context.Context, packer *types.Packer, b *batch.Batch, obj *objectInfo, end types.TS, masked objectio.Bitmap,
	history map[uint64]*tableInfo, deletes []*tombstone, onLive func(tableInfo),
) error {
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
			until = end
		}
		if until.IsEmpty() {
			table, err := sm.readCatalogRow(packer, b.Vecs, i, types.TS{})
			if err != nil {
				return err
			}
			onLive(table)
			continue
		}
		if sm.lookupTable(tid) != nil {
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
		history[tid] = &table
	}
	return nil
}

var catalogRowColumns = [...]uint16{
	catalog2.MO_TABLES_REL_ID_IDX, catalog2.MO_TABLES_ACCOUNT_ID_IDX, catalog2.MO_TABLES_RELDATABASE_ID_IDX,
	catalog2.MO_TABLES_REL_NAME_IDX, catalog2.MO_TABLES_RELDATABASE_IDX, catalog2.MO_TABLES_CPKEY_IDX,
	catalog2.MO_TABLES_EXTRA_INFO_IDX, catalog2.MO_TABLES_LOGICAL_ID_IDX,
}

// Reuse the projected columns only when they reproduce the stored key
// byte for byte. Otherwise the stored tuple remains authoritative.
func catalogRowKey(packer *types.Packer, cols []*vector.Vector, i int, account uint32) (string, error) {
	raw := cols[5].GetRawBytesAt(i)
	db, name := cols[4].GetBytesAt(i), cols[3].GetBytesAt(i)
	packer.Reset()
	packer.EncodeUint32(account)
	packer.EncodeStringType(db)
	packer.EncodeStringType(name)
	if packer.Err() == nil && bytes.Equal(raw, packer.GetBuf()) {
		return "(" + strconv.FormatUint(uint64(account), 10) + "," + string(db) + "," + string(name) + ")", nil
	}
	tuple, _, _, err := types.DecodeTuple(raw)
	if err != nil {
		return "", err
	}
	return tuple.ErrString(nil), nil
}

func decodeCatalogRow(packer *types.Packer, cols []*vector.Vector, i int) (tableInfo, error) {
	account := vector.MustFixedColWithTypeCheck[uint32](cols[1])[i]
	pk, err := catalogRowKey(packer, cols, i, account)
	if err != nil {
		return tableInfo{}, err
	}
	parent, err := pitrParent(cols[6], i)
	if err != nil {
		return tableInfo{}, err
	}
	return tableInfo{
		tid:       vector.MustFixedColWithTypeCheck[uint64](cols[0])[i],
		accountID: account,
		dbID:      vector.MustFixedColWithTypeCheck[uint64](cols[2])[i],
		pk:        pk,
		owner:     pitrOwnership{parent, pitrLogicalID(cols[7], i)},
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

// Flushed records lack a DDL timestamp. Compare all other fields,
// including PITR ownership, against the replayed binding.
func (sm *SnapshotMeta) matchesFlushedTable(row tableInfo) bool {
	old := sm.lookupTable(row.tid)
	if old == nil {
		return false
	}
	row.createAt = old.createAt
	return *old == row && sm.owner(row.pk) == row.tid
}

func (sm *SnapshotMeta) bindFlushedTable(row tableInfo, end types.TS) {
	if sm.matchesFlushedTable(row) {
		return
	}
	// Allocate a persistent record only for a new or changed binding.
	table := row
	sm.bindTable(&table, end)
}

// Names can move between IDs and an ID can change names. When a DROP
// is missing, reuse bounds the old owner's lifetime. A rename or ALTER
// keeps the original creation time for snapshot protection.
func (sm *SnapshotMeta) bindTable(table *tableInfo, at types.TS) {
	if id := sm.owner(table.pk); id != 0 && id != table.tid {
		sm.retireTable(id, at)
	}
	if old := sm.lookupTable(table.tid); old != nil {
		if old.pk != table.pk && sm.owner(old.pk) == table.tid {
			sm.setOwner(old.pk, 0)
		}
		if table.createAt.IsEmpty() || old.createAt.LT(&table.createAt) {
			table.createAt = old.createAt
		}
	}
	sm.indexTable(table)
	sm.setOwner(table.pk, table.tid)
}

func (sm *SnapshotMeta) readCatalogRow(
	packer *types.Packer, cols []*vector.Vector, i int, createAt types.TS,
) (tableInfo, error) {
	row, err := decodeCatalogRow(packer, cols, i)
	if err != nil {
		return tableInfo{}, err
	}
	tid, account := row.tid, row.accountID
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
	row.createAt = createAt
	return row, nil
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
	if sm.staged {
		return sm.applyCheckpoint(ctx, fs, data, startts, endts, taskName, compacted)
	}
	// A standalone update is a single-checkpoint transaction.
	next := sm.stageScanLocked()
	if err := next.applyCheckpoint(ctx, fs, data, startts, endts, taskName, compacted); err != nil {
		return err
	}
	sm.publishLocked(next)
	return nil
}

func (sm *SnapshotMeta) applyCheckpoint(
	ctx context.Context, fs fileservice.FileService, data *CKPReader, startts, endts types.TS,
	taskName string, compacted bool,
) (err error) {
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

	if err = sm.updateTableInfo(ctx, fs, data, startts, endts, compacted); err != nil {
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
			if objects1[id].deleteAt.IsEmpty() {
				objects1[id].deleteAt = deleteTS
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
		return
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
		return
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

	// A compaction may remove the last physical copy of a prior PITR
	// binding. Keep the data object until its policy window has passed.
	trimList(nil, sm.pitr.tombstones)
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
	snapshotOwners := make(map[uint64]uint32, len(objects))
	for tid := range objects {
		if table := sm.tableIDIndex[tid]; table != nil {
			snapshotOwners[tid] = table.accountID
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
						result.Vecs[i] = vector.NewVec(typ, mp)
					}
					return result
				}

				bat := buildBatch()
				defer bat.Clean(mp)
				if bat, _, err = blockio.BlockDataReadBackup(
					ctx, &blk, ds, idxes, types.TS{}, fs, mp,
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
						if owner, ok := snapshotOwners[tid]; ok {
							snapshotInfo.databaseCatalog[owner] = append(snapshotInfo.databaseCatalog[owner], snapTs)
						} else {
							// Incomplete historical table indexes do not prove that a
							// still-visible snapshot belongs to a different account.
							snapshotInfo.unscopedDatabaseCatalog = append(snapshotInfo.unscopedDatabaseCatalog, snapTs)
						}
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

// In older catalog blocks the commit timestamp occupies the logical ID slot.
func pitrLogicalID(v *vector.Vector, row int) uint64 {
	if v.GetType().Oid != types.T_uint64 || v.IsNull(uint64(row)) {
		return 0
	}
	return vector.GetFixedAtWithTypeCheck[uint64](v, row)
}

func pitrParent(extra *vector.Vector, row int) (uint64, error) {
	if extra.IsNull(uint64(row)) {
		return 0, nil
	}
	var schema api.SchemaExtra
	if err := schema.Unmarshal(extra.GetBytesAt(row)); err != nil {
		return 0, err
	}
	if features.IsPartition(schema.FeatureFlag) || features.IsIndexTable(schema.FeatureFlag) {
		return schema.ParentTableID, nil
	}
	return 0, nil
}

// Read only the requested system table's ranges. Creation and retirement
// can occur in different checkpoints, or in the same checkpoint.
func (st *specialTableInfo) collectHistory(ctx context.Context, reader *CKPReader, seen *specialTableInfo) error {
	if err := reader.ReadMeta(ctx); err != nil {
		return err
	}
	return reader.ConsumeCheckpointWithTableID(ctx, func(_ context.Context, _ fileservice.FileService, obj objectio.ObjectEntry, tombstone bool) error {
		objects := st.objects
		if tombstone {
			objects = st.tombstones
		}
		// Overlapping checkpoints may repeat an immutable file. Only a
		// retirement can change the visibility of an already known object.
		if seen != nil && !tombstone {
			prior := seen.objects[*obj.ObjectName().ObjectId()]
			if prior != nil && (!prior.deleteAt.IsEmpty() || obj.DeleteTime.IsEmpty()) {
				return nil
			}
		}
		if objects != nil {
			recordCatalogObject(objects, obj.ObjectStats, obj.CreateTime, obj.DeleteTime)
		}
		return nil
	})
}

func pitrParentHistory(ctx context.Context, start types.TS, readers []*CKPReader) (specialTableInfo, error) {
	history := specialTableInfo{objects: make(objectIndex)}
	for _, reader := range readers {
		if err := history.collectHistory(ctx, reader, nil); err != nil {
			return specialTableInfo{}, err
		}
	}
	history.trimPitrHistory(start)
	return history, nil
}

// ReplayPitrParents rebuilds the in-memory ownership edges omitted by the
// GC table cache. Read mo_tables identities and extra_info, including versions
// superseded within the retention window. A physical child never changes
// owners. Reuse the authoritative catalog instead of extending the GC format.
func (sm *SnapshotMeta) ReplayPitrParents(ctx context.Context, fs fileservice.FileService, mp *mpool.MPool, start types.TS, readers []*CKPReader) error {
	history, err := pitrParentHistory(ctx, start, readers)
	if err != nil {
		return err
	}
	parents := make(map[uint64]pitrOwnership)
	ds := NewSnapshotDataSource(ctx, fs, types.BuildTS(time.Now().UnixNano(), 0), nil)
	err = history.processObjects(ctx, fs, []uint16{catalog2.MO_TABLES_REL_ID_IDX, catalog2.MO_TABLES_EXTRA_INFO_IDX, catalog2.MO_TABLES_LOGICAL_ID_IDX}, ds, mp, func(b *batch.Batch, r int) error {
		parent, err := pitrParent(b.Vecs[1], r)
		if err != nil {
			return err
		}
		id, logical := vector.MustFixedColWithTypeCheck[uint64](b.Vecs[0])[r], pitrLogicalID(b.Vecs[2], r)
		if parent != 0 || logical != id {
			parents[id] = pitrOwnership{parent, logical}
		}
		return nil
	})
	if err != nil {
		return err
	}
	sm.Lock()
	defer sm.Unlock()
	for id, parent := range parents {
		if table := sm.lookupTable(id); table != nil {
			table.owner = parent
		}
	}
	return nil
}

type pitrBinding struct {
	objects map[uint64][]types.TS
	start   types.TS
}

func (obj *objectInfo) neededForPitr(start types.TS) bool {
	return obj.deleteAt.IsEmpty() || (!start.IsEmpty() && obj.deleteAt.GT(&start))
}

func (st *specialTableInfo) trimPitrHistory(start types.TS) {
	for id, obj := range st.objects {
		if !obj.neededForPitr(start) {
			delete(st.objects, id)
		}
	}
}

func (sm *SnapshotMeta) GetPITR(
	ctx context.Context,
	sid string,
	gcTime time.Time,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (*PitrInfo, error) {
	sm.RLock()
	pitrClone := sm.pitr.clone()
	sm.RUnlock()

	checkpointTS := types.BuildTS(time.Now().UTC().UnixNano(), 0)
	pitrInfo, bindings, err := pitrClone.visiblePolicies(ctx, fs, mp, gcTime, checkpointTS)
	if err != nil {
		return nil, err
	}
	if len(bindings) != 0 {
		pitrClone.trimPitrHistory(pitrInfo.pitrHistoryStart)
		// Include superseded rows in both live and compacted objects. The
		// normal backup reader still filters aborted writes. Membership and
		// range always come from the visible UUID, never the historical row.
		raw := NewSnapshotDataSource(ctx, fs, checkpointTS, nil)
		err := pitrClone.processObjects(ctx, fs, []uint16{ColPitrId, ColPitrObjId}, raw, mp, func(bat *batch.Batch, r int) error {
			policy := vector.MustFixedColWithTypeCheck[types.Uuid](bat.Vecs[0])[r]
			if binding, ok := bindings[policy]; ok {
				id := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[1])[r]
				if prev := binding.objects[id]; len(prev) == 0 || binding.start.LT(&prev[0]) {
					binding.objects[id] = []types.TS{binding.start}
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return pitrInfo, nil
}

// visiblePolicies is shared by GC and backup so both use the current
// policy UUIDs and retention bounds before opening any superseded objects.
func (st *specialTableInfo) visiblePolicies(
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool, gcTime time.Time, checkpointTS types.TS,
) (*PitrInfo, map[types.Uuid]pitrBinding, error) {
	idxes := []uint16{ColPitrLevel, ColPitrObjId, ColPitrLength, ColPitrUnit, ColPitrId, ColPitrCreateTime}

	// Read visible policies first. A deleted policy must not be resurrected by
	// an old row, even if its name has since been reused.
	live := specialTableInfo{objects: make(objectIndex)}
	for id, obj := range st.objects {
		if obj.deleteAt.IsEmpty() {
			live.objects[id] = obj
		}
	}
	bindings := make(map[types.Uuid]pitrBinding)
	ds := NewSnapshotDataSource(ctx, fs, checkpointTS, st.getTombstonesStats())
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
		if level == PitrLevelDatabase || level == PitrLevelTable {
			policy := vector.MustFixedColWithTypeCheck[types.Uuid](bat.Vecs[4])[r]
			created := vector.MustFixedColWithTypeCheck[int64](bat.Vecs[5])[r]
			pitrTS = types.BuildTS(max(created, pitrTS.Physical()), 0)
			if pitrInfo.pitrHistoryStart.IsEmpty() || pitrTS.LT(&pitrInfo.pitrHistoryStart) {
				pitrInfo.pitrHistoryStart = pitrTS
			}
			dst := pitrInfo.tables
			if level == PitrLevelDatabase {
				dst = pitrInfo.database
			}
			bindings[policy] = pitrBinding{dst, pitrTS}
		}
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

	if err := live.processObjects(ctx, fs, idxes, ds, mp, processor); err != nil {
		return nil, nil, err
	}
	return pitrInfo, bindings, nil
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

// attrVector returns column attr of bat, whose columns are attrs.
func attrVector(bat *batch.BatchWithDeletes, attrs []string, attr string) *vector.Vector {
	return bat.Vecs[slices.Index(attrs, attr)]
}

func appendSnapshotObjects(
	bat *batch.BatchWithDeletes, tid uint64, objects objectIndex, mp *mpool.MPool,
) error {
	stats := attrVector(bat, objectInfoSchemaAttr, catalog.ObjectAttr_ObjectStats)
	created := attrVector(bat, objectInfoSchemaAttr, catalog.EntryNode_CreateAt)
	deleted := attrVector(bat, objectInfoSchemaAttr, catalog.EntryNode_DeleteAt)
	tids := attrVector(bat, objectInfoSchemaAttr, SnapshotAttr_TID)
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
func writeSnapshotBatches(name string, fs fileservice.FileService, version uint32, batches ...*batch.BatchWithDeletes) (uint32, error) {
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	if err != nil {
		return 0, err
	}
	writer.SetSchemaVersion(version)
	for _, bat := range batches {
		if _, err := writer.WriteWithoutSeqnum(bat.AsBatch()); err != nil {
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
	return sm.saveMeta(name, fs, engine.DebugAllocator)
}

func (sm *SnapshotMeta) saveMeta(name string, fs fileservice.FileService, mp *mpool.MPool) (uint32, error) {
	newObjectBatch := func() *batch.BatchWithDeletes {
		return batch.NewBatchWithDeletesTypes(objectInfoSchemaTypes, mp)
	}
	fill := func(
		bat *batch.BatchWithDeletes,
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
	*batch.BatchWithDeletes
	accountID, dbID, tid   *vector.Vector
	createAt, deleteAt, pk *vector.Vector
}

func newSnapshotTableBatch(mp *mpool.MPool) *snapshotTableBatch {
	bat := batch.NewBatchWithDeletesTypes(tableInfoSchemaTypes, mp)
	return &snapshotTableBatch{
		BatchWithDeletes: bat,
		accountID:        attrVector(bat, tableInfoSchemaAttr, catalog2.SystemColAttr_AccID),
		dbID:             attrVector(bat, tableInfoSchemaAttr, catalog2.SystemRelAttr_DBID),
		tid:              attrVector(bat, tableInfoSchemaAttr, SnapshotAttr_TID),
		createAt:         attrVector(bat, tableInfoSchemaAttr, catalog2.SystemRelAttr_CreateAt),
		deleteAt:         attrVector(bat, tableInfoSchemaAttr, catalog.EntryNode_DeleteAt),
		pk:               attrVector(bat, tableInfoSchemaAttr, MoTablesPK),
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
	return sm.saveTableInfo(name, fs, engine.DebugAllocator)
}

// The first table page is block zero. Blocks 1-4 retain their fixed
// special-index positions. Extra table pages follow the special indexes.
const tablePageRows = 16 * 1024

func (sm *SnapshotMeta) saveTableInfo(name string, fs fileservice.FileService, mp *mpool.MPool) (uint32, error) {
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
	deletes := batch.NewBatchWithDeletesTypes(aObjectDelSchemaTypes, mp)
	defer deletes.Close()
	deleted := attrVector(deletes, aObjectDelSchemaAttr, catalog.EntryNode_DeleteAt)
	for ts := range sm.aobjDelTsMap {
		if err := vector.AppendFixed(deleted, ts, false, mp); err != nil {
			return 0, err
		}
	}
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	if err != nil {
		return 0, err
	}
	rowHint := len(sm.tableIDIndex)
	if sm.base != nil {
		rowHint += len(sm.base.tableIDIndex)
	}
	for _, v := range tables.Vecs {
		if err := v.PreExtend(min(rowHint, tablePageRows), mp); err != nil {
			return 0, err
		}
	}
	// A continuation page needs all four index slots, even when empty.
	indexes := []*batch.BatchWithDeletes{snapshots.BatchWithDeletes, deletes, pitr.BatchWithDeletes, iscp.BatchWithDeletes}
	flush := func(last bool) error {
		for last && len(indexes) > 0 && indexes[len(indexes)-1].Length() == 0 {
			indexes = indexes[:len(indexes)-1]
		}
		if _, err := writer.WriteWithoutSeqnum(tables.AsBatch()); err != nil {
			return err
		}
		tables.CleanOnlyData()
		for _, block := range indexes {
			if _, err := writer.WriteWithoutSeqnum(block.AsBatch()); err != nil {
				return err
			}
		}
		indexes = nil
		return nil
	}
	appendTable := func(table *tableInfo) error {
		if tables.Length() == tablePageRows {
			if err := flush(false); err != nil {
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
	if err := flush(true); err != nil {
		return 0, err
	}
	if _, err := writer.WriteEnd(context.Background()); err != nil {
		return 0, err
	}
	stats := writer.GetObjectStats()
	return stats.OriginSize(), nil
}

// General special table rebuild functions
func (sm *SnapshotMeta) rebuildSpecialTable(ins *batch.BatchWithDeletes, tableInfo *specialTableInfo, tableName string) {
	sm.Lock()
	defer sm.Unlock()
	insTIDs := vector.MustFixedColWithTypeCheck[uint64](
		attrVector(ins, tableInfoSchemaAttr, catalog.SnapshotAttr_TID))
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

func (sm *SnapshotMeta) RebuildTableInfo(ins *batch.BatchWithDeletes) {
	sm.Lock()
	defer sm.Unlock()
	insTIDs := vector.MustFixedColWithTypeCheck[uint64](
		attrVector(ins, tableInfoSchemaAttr, catalog.SnapshotAttr_TID))
	insAccIDs := vector.MustFixedColWithTypeCheck[uint32](
		attrVector(ins, tableInfoSchemaAttr, catalog2.SystemColAttr_AccID))
	insDBIDs := vector.MustFixedColWithTypeCheck[uint64](
		attrVector(ins, tableInfoSchemaAttr, catalog2.SystemRelAttr_DBID))
	insCreateTSs := vector.MustFixedColWithTypeCheck[types.TS](
		attrVector(ins, tableInfoSchemaAttr, catalog2.SystemRelAttr_CreateAt))
	insDeleteTSs := vector.MustFixedColWithTypeCheck[types.TS](
		attrVector(ins, tableInfoSchemaAttr, catalog.EntryNode_DeleteAt))
	for i := 0; i < ins.Length(); i++ {
		tid := insTIDs[i]
		dbid := insDBIDs[i]
		accid := insAccIDs[i]
		createTS := insCreateTSs[i]
		deleteTS := insDeleteTSs[i]
		pk := string(attrVector(ins, tableInfoSchemaAttr, MoTablesPK).GetRawBytesAt(i))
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

func (sm *SnapshotMeta) RebuildTid(ins *batch.BatchWithDeletes) {
	sm.Lock()
	defer sm.Unlock()
	insTIDs := vector.MustFixedColWithTypeCheck[uint64](
		attrVector(ins, tableInfoSchemaAttr, catalog.SnapshotAttr_TID))
	accIDs := vector.MustFixedColWithTypeCheck[uint32](
		attrVector(ins, tableInfoSchemaAttr, catalog2.SystemColAttr_AccID))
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

func (sm *SnapshotMeta) RebuildPitr(ins *batch.BatchWithDeletes) {
	sm.rebuildSpecialTable(ins, &sm.pitr, "Pitr")
}

func (sm *SnapshotMeta) RebuildIscp(ins *batch.BatchWithDeletes) {
	sm.rebuildSpecialTable(ins, &sm.iscp, "Iscp")
}

func (sm *SnapshotMeta) RebuildAObjectDel(ins *batch.BatchWithDeletes) {
	sm.Lock()
	defer sm.Unlock()
	if ins.Length() < 1 {
		logutil.Warnf("RebuildAObjectDel unexpected length %d", ins.Length())
		return
	}
	sm.aobjDelTsMap = make(map[types.TS]struct{})
	commitTsVec := vector.MustFixedColWithTypeCheck[types.TS](attrVector(ins, aObjectDelSchemaAttr, EntryNode_DeleteAt))
	for i := 0; i < ins.Length(); i++ {
		commitTs := commitTsVec[i]
		if _, ok := sm.aobjDelTsMap[commitTs]; ok {
			logutil.Warn("RebuildAObjectDel-Exists", zap.Any("commitTs", commitTs))
		}
		sm.aobjDelTsMap[commitTs] = struct{}{}
	}
}

func (idx *objectIndex) forReplay(rows int) objectIndex {
	if len(*idx) == 0 {
		*idx = make(objectIndex, rows)
	}
	return *idx
}

func (sm *SnapshotMeta) Rebuild(
	ins *batch.BatchWithDeletes,
	tables *map[uint64]objectIndex,
	pitr, iscp *objectIndex,
) {
	sm.Lock()
	defer sm.Unlock()

	stats := attrVector(ins, objectInfoSchemaAttr, catalog.ObjectAttr_ObjectStats)
	creates := vector.MustFixedColWithTypeCheck[types.TS](attrVector(ins, objectInfoSchemaAttr, catalog.EntryNode_CreateAt))
	deletes := vector.MustFixedColWithTypeCheck[types.TS](attrVector(ins, objectInfoSchemaAttr, catalog.EntryNode_DeleteAt))
	tids := vector.MustFixedColWithTypeCheck[uint64](attrVector(ins, objectInfoSchemaAttr, SnapshotAttr_TID))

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
			if tid == sm.pitr.tid {
				obj.deleteAt = deletes[i]
			}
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
	header, err := reader.LoadFileHeader(ctx, engine.DebugAllocator)
	if err != nil {
		return nil, err
	}
	version := header.SchemaVersion()
	if version > catalogSnapshotVersion {
		return nil, moerr.NewInternalErrorf(ctx, "unsupported snapshot metadata version %d", version)
	}
	blocks, err := reader.LoadAllBlocks(ctx, engine.DebugAllocator)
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

type GCBackupCheckpoint interface {
	GetStart() types.TS
	GetEnd() types.TS
	IsCompact() bool
	GetVersion() uint32
	GetLocation() objectio.Location
}

// GCBackupHistory separates ownership replay at startup from policy replay
// as the cleaner advances past the saved scan.
type GCBackupHistory struct {
	Parents  []GCBackupCheckpoint
	Policies []GCBackupCheckpoint
}

// LoadGCBackupLocations resolves the dependencies of the copied GC scan.
// Only special table IDs are needed from .acct, not the full table index.
func LoadGCBackupLocations(
	ctx context.Context, snap, acct string, src, dst fileservice.FileService, now time.Time, replay GCBackupHistory,
) ([]objectio.Location, bool, error) {
	file, err := openSnapshot(ctx, snap, dst)
	if err != nil || !file.hasCatalog {
		return nil, false, err
	}
	sm := NewSnapshotMeta()
	if err := sm.readTableInfo(ctx, acct, dst, true); err != nil {
		return nil, false, err
	}
	if err := sm.readSnapshotBlocks(ctx, file); err != nil {
		return nil, false, err
	}
	locations, err := replay.backupLocations(ctx, sm, src, now)
	return locations, err == nil, err
}

// RebuildLocations reconstructs the dependencies of a cleaner starting
// without a committed scan. The first scan can itself be a restart point.
func (replay GCBackupHistory) RebuildLocations(ctx context.Context, src fileservice.FileService, now time.Time) ([]objectio.Location, error) {
	return replay.backupLocations(ctx, NewSnapshotMeta(), src, now)
}

func (replay GCBackupHistory) backupLocations(ctx context.Context, sm *SnapshotMeta, src fileservice.FileService, now time.Time) ([]objectio.Location, error) {
	start, err := sm.prepareBackupPITR(ctx, src, now, replay.Policies)
	if err != nil {
		return nil, err
	}
	var locations []objectio.Location
	add := func(objects objectIndex) {
		for _, obj := range objects {
			locations = append(locations, obj.stats.ObjectLocation())
		}
	}
	for _, special := range []*specialTableInfo{&sm.pendingCatalog, &sm.pitr, &sm.iscp} {
		add(special.objects)
		add(special.tombstones)
	}
	for _, objects := range sm.objects {
		add(objects)
	}
	for _, objects := range sm.tombstones {
		add(objects)
	}
	if !start.IsEmpty() {
		readers := make([]*CKPReader, 0, len(replay.Parents))
		for _, e := range replay.Parents {
			readers = append(readers, NewCKPReaderWithTableID_V2(e.GetVersion(), e.GetLocation(), catalog2.MO_TABLES_ID, engine.CheckpointAllocator, src))
		}
		parents, err := pitrParentHistory(ctx, start, readers)
		if err != nil {
			return nil, err
		}
		add(parents.objects)
	}
	return locations, nil
}

// A saved scan can predate creation of mo_pitr. Discover its ID through
// catalog replay without consuming the saved scan's pending dependencies.
func (sm *SnapshotMeta) prepareBackupPITR(
	ctx context.Context, src fileservice.FileService, now time.Time, entries []GCBackupCheckpoint,
) (types.TS, error) {
	if sm.pitr.tid != 0 {
		return sm.pitr.prepareBackupHistory(ctx, src, now, entries)
	}
	if len(entries) == 0 {
		return types.TS{}, nil
	}
	discovery := NewSnapshotMeta()
	discovery.pendingCatalog = *sm.pendingCatalog.clone()
	for i, entry := range entries {
		reader := NewCKPReaderWithTableID_V2(entry.GetVersion(), entry.GetLocation(), catalog2.MO_TABLES_ID, engine.CheckpointAllocator, src)
		if err := reader.ReadMeta(ctx); err != nil {
			return types.TS{}, err
		}
		if err := discovery.updateTableInfo(ctx, src, reader, entry.GetStart(), entry.GetEnd(), entry.IsCompact()); err != nil {
			return types.TS{}, err
		}
		if discovery.pitr.tid != 0 {
			// The creating checkpoint can already contain policy rows.
			sm.pitr.tid = discovery.pitr.tid
			return sm.pitr.prepareBackupHistory(ctx, src, now, entries[i:])
		}
	}
	return types.TS{}, nil
}

// GC may publish a scan after any checkpoint. Keep files visible at any
// such boundary, but evaluate policies against just that boundary's live set.
func (st *specialTableInfo) prepareBackupHistory(
	ctx context.Context, src fileservice.FileService, now time.Time, entries []GCBackupCheckpoint,
) (types.TS, error) {
	checkpointTS := types.BuildTS(now.UnixNano(), 0)
	policies, _, err := st.visiblePolicies(ctx, src, engine.CheckpointAllocator, now, checkpointTS)
	if err != nil {
		return types.TS{}, err
	}
	start := policies.MinTS()
	if len(entries) == 0 {
		st.trimPitrHistory(policies.pitrHistoryStart)
		return start, nil
	}
	// Track the first boundary where each retired file appeared. If the
	// file was ever live, it is already required by that earlier restart.
	type boundary struct {
		first  int
		cutoff types.TS
	}
	var retired []objectio.ObjectId
	var live, delta specialTableInfo
	live.init()
	delta.init()
	for id, obj := range st.objects {
		if obj.deleteAt.IsEmpty() {
			live.objects[id] = obj
		} else {
			retired = append(retired, id)
		}
	}
	maps.Copy(live.tombstones, st.tombstones)
	history := []boundary{{0, policies.pitrHistoryStart}}
	for _, entry := range entries {
		reader := NewCKPReaderWithTableID_V2(entry.GetVersion(), entry.GetLocation(), st.tid, engine.CheckpointAllocator, src)
		if err := delta.collectHistory(ctx, reader, st); err != nil {
			return types.TS{}, err
		}
		if len(delta.objects) == 0 && len(delta.tombstones) == 0 {
			continue
		}
		first := len(retired)
		for id, obj := range delta.objects {
			if !obj.deleteAt.IsEmpty() && st.objects[id] == nil {
				retired = append(retired, id)
				st.objects[id] = obj
			}
		}
		dataChanged, retiredLive := applyPolicyChanges(live.objects, st.objects, delta.objects)
		masksChanged, _ := applyPolicyChanges(live.tombstones, st.tombstones, delta.tombstones)
		clear(delta.tombstones)
		if !dataChanged && !masksChanged {
			clear(delta.objects)
			continue
		}
		// Additions can only extend retention. A retirement or mask change
		// can invalidate an existing minimum, so reevaluate the live set.
		view := live
		incremental := !retiredLive && !masksChanged
		if incremental {
			view.objects = delta.objects
		}
		current, _, err := view.visiblePolicies(ctx, src, engine.CheckpointAllocator, now, checkpointTS)
		if err != nil {
			return types.TS{}, err
		}
		clear(delta.objects)
		start = earlierPolicyTS(start, current.MinTS())
		historyStart := current.pitrHistoryStart
		if incremental {
			historyStart = earlierPolicyTS(history[len(history)-1].cutoff, current.pitrHistoryStart)
		}
		if historyStart != history[len(history)-1].cutoff {
			history = append(history, boundary{first, historyStart})
		}
	}
	// Only later policies can require history first seen at a given boundary.
	var cutoff types.TS
	for i := len(history) - 1; i >= 0; i-- {
		cutoff = earlierPolicyTS(cutoff, history[i].cutoff)
		for _, id := range retired[history[i].first:] {
			if !st.objects[id].neededForPitr(cutoff) {
				delete(st.objects, id)
			}
		}
		retired = retired[:history[i].first]
	}
	return start, nil
}

func earlierPolicyTS(a, b types.TS) types.TS {
	if a.IsEmpty() || (!b.IsEmpty() && b.LT(&a)) {
		return b
	}
	return a
}

// Retirements remove a file from the live view, not from the backup
// dependencies of earlier restarts. Apply each checkpoint atomically.
func applyPolicyChanges(active, selected, changes objectIndex) (changed, removed bool) {
	for id, obj := range changes {
		if !obj.deleteAt.IsEmpty() {
			if active[id] != nil {
				delete(active, id)
				removed = true
				changed = true
			}
		} else if active[id] == nil {
			active[id], selected[id] = obj, obj
			changed = true
		}
	}
	return changed, removed
}

func (sm *SnapshotMeta) readSnapshotBlocks(ctx context.Context, file *snapshotFile) error {
	reader, bs := file.reader, file.blocks
	idxes := snapshotColumns()
	for i, block := range bs[:min(2, len(bs))] {
		if block.GetRows() == 0 {
			continue
		}
		mobat, release, err := reader.LoadColumns(ctx, idxes, nil, block.GetID(), engine.DebugAllocator)
		if err != nil {
			return err
		}
		defer release()
		bat := batch.NewBatchWithDeletes(0)
		defer bat.Close()
		for i := range objectInfoSchemaAttr {
			pkgVec := mobat.Vecs[i]
			var vec *vector.Vector
			if pkgVec.Length() == 0 {
				vec = vector.NewVec(objectInfoSchemaTypes[i], engine.DebugAllocator)
			} else {
				vec = pkgVec
			}
			bat.AddVector(vec)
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
	objects, err := file.readPendingBlock(ctx, idxes, 2)
	if err != nil {
		return err
	}
	tombstones, err := file.readPendingBlock(ctx, idxes, 3)
	if err != nil {
		return err
	}
	sm.Lock()
	sm.pendingCatalog = specialTableInfo{objects: objects, tombstones: tombstones}
	sm.Unlock()
	return nil
}

func (file *snapshotFile) readPendingBlock(ctx context.Context, idxes []uint16, index int) (objectIndex, error) {
	block := file.blocks[index]
	if block.GetRows() == 0 {
		return make(objectIndex), nil
	}
	b, release, err := file.reader.LoadColumns(ctx, idxes, nil, block.GetID(), engine.DebugAllocator)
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
	return sm.readTableInfo(ctx, name, fs, false)
}

func (sm *SnapshotMeta) readTableInfo(ctx context.Context, name string, fs fileservice.FileService, specialOnly bool) error {
	reader, err := ioutil.NewFileReaderNoCache(fs, name)
	if err != nil {
		return err
	}
	bs, err := reader.LoadAllBlocks(ctx, engine.DebugAllocator)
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
		columns := idxes
		rebuild := sm.RebuildTableInfo
		switch id {
		case int(SnapshotTidIdx):
			rebuild = sm.RebuildTid
		case int(PitrTidIdx):
			rebuild = sm.RebuildPitr
		case int(IscpTidIdx):
			rebuild = sm.RebuildIscp
		default:
			if specialOnly {
				continue
			}
			if id == int(AObjectDelIdx) {
				columns = []uint16{0}
				rebuild = sm.RebuildAObjectDel
			}
		}
		mobat, release, err := reader.LoadColumns(ctx, columns, nil, block.GetID(), engine.DebugAllocator)
		if err != nil {
			return err
		}
		bat := batch.NewBatchWithDeletes(0)
		for _, v := range mobat.Vecs {
			bat.AddVector(v)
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
		flattenSnapshots = sortAndDedupTS(allSnapshots)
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
		dbTableSnapshots[dbID] = sortAndDedupTS(tsList)
	}

	for tid, info := range sm.tableIDIndex {
		// Restores and historical branch creation read these system-owned
		// catalogs at tenant snapshot timestamps, just like mo_tables.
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

		if len(snapshots.databaseCatalog[accountID])+len(snapshots.unscopedDatabaseCatalog) > 0 && info.isDatabaseRestoreCatalog() {
			allApplicableSnapshots = append(allApplicableSnapshots, snapshots.databaseCatalog[accountID]...)
			allApplicableSnapshots = append(allApplicableSnapshots, snapshots.unscopedDatabaseCatalog...)
		}

		// Sort and deduplicate the combined snapshots
		if len(allApplicableSnapshots) > 0 {
			tableSnapshots[tid] = sortAndDedupTS(allApplicableSnapshots)
		}

		// Every active PITR can require historical mo_catalog metadata during
		// restore. Protect all catalog tables with the global PITR lower bound,
		// even when a legacy sys_mo_catalog_pitr row is narrower than another
		// active PITR. Non-catalog tables keep their scoped PITR lookup.
		var ts types.TS
		if info.dbID == catalog2.MO_CATALOG_ID {
			ts = sysPitr
		} else {
			ts = *sm.GetPitrByTable(pitr, info.dbID, tid)
		}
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
	// Legacy table policies used the stable logical ID. A physical index
	// can also inherit its partition's or the partitioned table's policy.
	table := sm.tableIDIndex[tableID]
	for depth := 0; depth <= 2 && table != nil && table.dbID == dbID && table.accountID == accountID; depth++ {
		for _, id := range []uint64{table.tid, table.owner.logicalID} {
			if bounds := pitr.tables[id]; id != 0 && len(bounds) > 0 && (ts.IsEmpty() || bounds[0].LT(&ts)) {
				ts = bounds[0]
			}
		}
		if table.owner.parentID == 0 {
			break
		}
		table = sm.tableIDIndex[table.owner.parentID]
	}
	return &ts
}

func (sm *SnapshotMeta) MergeTableInfo(
	snapshots *SnapshotInfo,
	pitr *PitrInfo,
) error {
	catalogPITR := pitr.MinTS()
	sm.Lock()
	defer sm.Unlock()
	sm.pitr.trimPitrHistory(pitr.pitrHistoryStart)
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
		dbTableSnapshots[dbID] = sortAndDedupTS(tsList)
	}

	var tenantSnapshots []types.TS
	tenantSnapshotsLoaded := false
	for accID, tables := range sm.tables {
		for _, table := range tables {
			if table.deleteAt.IsEmpty() {
				continue
			}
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
			hasDatabaseHistory := !catalogPITR.IsEmpty() ||
				len(snapshots.databaseCatalog[accID])+len(snapshots.unscopedDatabaseCatalog) > 0
			routineCatalog := hasDatabaseHistory && table.isDatabaseRestoreCatalog()
			if routineCatalog {
				applicableSnapshots = append(applicableSnapshots, snapshots.databaseCatalog[accID]...)
				applicableSnapshots = append(applicableSnapshots, snapshots.unscopedDatabaseCatalog...)
			}
			// Sort and deduplicate the combined snapshots
			if len(applicableSnapshots) > 0 {
				applicableSnapshots = sortAndDedupTS(applicableSnapshots)
			}

			ts := sm.GetPitrByTable(pitr, table.dbID, table.tid)
			if table.needsAllTenantSnapshots() {
				// A replaced catalog generation can still be read by a
				// tenant snapshot. Retain its index until that reference ends.
				if !tenantSnapshotsLoaded {
					tenantSnapshots = sortAndDedupTS(snapshots.ToTsList())
					tenantSnapshotsLoaded = true
				}
				applicableSnapshots, ts = tenantSnapshots, &catalogPITR
			} else if routineCatalog {
				// Match the object-retention bound when retaining an old
				// generation of a catalog read by database PITR.
				ts = &catalogPITR
			}
			if !isSnapshotRefers(table, applicableSnapshots, ts) {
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
			logutil.DoIfDebugEnabled(func() {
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
		logutil.DoIfDebugEnabled(func() {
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
			logutil.DoIfDebugEnabled(func() {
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
			logutil.DoIfDebugEnabled(func() {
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
