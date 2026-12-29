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
	"slices"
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
	accountCatalogKey    = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, "mo_account"}.ErrString(nil)
	sysUniqueIndexPrefix = strings.TrimSuffix(types.Tuple{
		uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.UniqueIndexTableNamePrefix,
	}.ErrString(nil), ")")
	pitrCatalogKey           = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.MO_PITR}.ErrString(nil)
	branchOriginCatalogKey   = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.MO_BRANCH_ORIGIN}.ErrString(nil)
	branchMetadataCatalogKey = types.Tuple{uint32(catalog2.System_Account), catalog2.MO_CATALOG, catalog2.MO_BRANCH_METADATA}.ErrString(nil)
)

func (table *tableInfo) needsAllTenantSnapshots() bool {
	// Restoring a tenant resolves its historical identity in sys.mo_account.
	// Its account_name index has a generated name and GC has no owner mapping.
	// Conservatively retain sys.mo_catalog unique indexes at the same timestamps.
	return table.pk == pitrCatalogKey || table.pk == branchOriginCatalogKey || table.pk == branchMetadataCatalogKey ||
		table.pk == accountCatalogKey || strings.HasPrefix(table.pk, sysUniqueIndexPrefix)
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
	objects    map[objectio.Segmentid]*objectInfo
	tombstones map[objectio.Segmentid]*objectInfo
}

func (st *specialTableInfo) init() {
	st.objects = make(map[objectio.Segmentid]*objectInfo)
	st.tombstones = make(map[objectio.Segmentid]*objectInfo)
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

func (st *specialTableInfo) clone() *specialTableInfo {
	clone := &specialTableInfo{
		tid:        st.tid,
		objects:    make(map[objectio.Segmentid]*objectInfo),
		tombstones: make(map[objectio.Segmentid]*objectInfo),
	}
	for id, info := range st.objects {
		clone.objects[id] = &objectInfo{
			stats:    info.stats,
			createAt: info.createAt,
			deleteAt: info.deleteAt,
		}
	}
	for id, info := range st.tombstones {
		clone.tombstones[id] = &objectInfo{
			stats:    info.stats,
			createAt: info.createAt,
			deleteAt: info.deleteAt,
		}
	}
	return clone
}

type SnapshotMeta struct {
	sync.RWMutex

	// all objects&tombstones in the mo_snapshots table, because there
	// will be multiple mo_snapshots, so here is a map, the key is tid.
	objects    map[uint64]map[objectio.Segmentid]*objectInfo
	tombstones map[uint64]map[objectio.Segmentid]*objectInfo

	aobjDelTsMap map[types.TS]struct{} // used for filering out transferred tombstones

	pitr specialTableInfo
	iscp specialTableInfo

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

	// openObjects has the appendable objects of mo_tables that were created in a
	// scanned checkpoint and not dropped yet. All their rows were consumed. A
	// checkpoint has an object only if it was created or dropped in its interval,
	// so it would be too late to consume the rows of the intervals in between
	// when the object is dropped.
	openObjects map[objectio.ObjectNameShort]struct{}
	// laterDrops has the drops in openObjects after the scanned checkpoints.
	laterDrops []tombstone
}

func NewSnapshotMeta() *SnapshotMeta {
	meta := &SnapshotMeta{
		objects:          make(map[uint64]map[objectio.Segmentid]*objectInfo),
		tombstones:       make(map[uint64]map[objectio.Segmentid]*objectInfo),
		aobjDelTsMap:     make(map[types.TS]struct{}),
		tables:           make(map[uint32]map[uint64]*tableInfo),
		tableIDIndex:     make(map[uint64]*tableInfo),
		snapshotTableIDs: make(map[uint64]struct{}),
		tablePKIndex:     make(map[string][]*tableInfo),
		openObjects:      make(map[objectio.ObjectNameShort]struct{}),
	}
	meta.pitr.init()
	meta.iscp.init()
	return meta
}

type snapshotMetaState struct {
	objects          map[uint64]map[objectio.Segmentid]*objectInfo
	tombstones       map[uint64]map[objectio.Segmentid]*objectInfo
	aobjDelTsMap     map[types.TS]struct{}
	pitr             specialTableInfo
	iscp             specialTableInfo
	tables           map[uint32]map[uint64]*tableInfo
	tableIDIndex     map[uint64]*tableInfo
	tablePKIndex     map[string][]*tableInfo
	snapshotTableIDs map[uint64]struct{}
}

func cloneObjectInfoMaps(
	objects map[uint64]map[objectio.Segmentid]*objectInfo,
) map[uint64]map[objectio.Segmentid]*objectInfo {
	cloned := make(map[uint64]map[objectio.Segmentid]*objectInfo, len(objects))
	for tid, infos := range objects {
		cloned[tid] = make(map[objectio.Segmentid]*objectInfo, len(infos))
		for id, info := range infos {
			copyInfo := *info
			cloned[tid][id] = &copyInfo
		}
	}
	return cloned
}

func (sm *SnapshotMeta) cloneStateLocked() snapshotMetaState {
	state := snapshotMetaState{
		objects:          cloneObjectInfoMaps(sm.objects),
		tombstones:       cloneObjectInfoMaps(sm.tombstones),
		aobjDelTsMap:     make(map[types.TS]struct{}, len(sm.aobjDelTsMap)),
		pitr:             *sm.pitr.clone(),
		iscp:             *sm.iscp.clone(),
		tables:           make(map[uint32]map[uint64]*tableInfo, len(sm.tables)),
		tableIDIndex:     make(map[uint64]*tableInfo, len(sm.tableIDIndex)),
		tablePKIndex:     make(map[string][]*tableInfo, len(sm.tablePKIndex)),
		snapshotTableIDs: make(map[uint64]struct{}, len(sm.snapshotTableIDs)),
	}
	for ts := range sm.aobjDelTsMap {
		state.aobjDelTsMap[ts] = struct{}{}
	}
	for tid := range sm.snapshotTableIDs {
		state.snapshotTableIDs[tid] = struct{}{}
	}

	tableCopies := make(map[*tableInfo]*tableInfo)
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
	for pk, infos := range sm.tablePKIndex {
		state.tablePKIndex[pk] = make([]*tableInfo, len(infos))
		for i, info := range infos {
			state.tablePKIndex[pk][i] = cloneTable(info)
		}
	}
	return state
}

func (sm *SnapshotMeta) restoreStateLocked(state snapshotMetaState) {
	sm.objects = state.objects
	sm.tombstones = state.tombstones
	sm.aobjDelTsMap = state.aobjDelTsMap
	sm.pitr = state.pitr
	sm.iscp = state.iscp
	sm.tables = state.tables
	sm.tableIDIndex = state.tableIDIndex
	sm.tablePKIndex = state.tablePKIndex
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
	objects map[uint64]map[objectio.Segmentid]*objectInfo,
) map[uint64]map[objectio.Segmentid]*objectInfo {
	newMap := make(map[uint64]map[objectio.Segmentid]*objectInfo)
	for k, v := range objects {
		newMap[k] = make(map[objectio.Segmentid]*objectInfo)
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
	rowid types.Rowid
	pk    types.Tuple
	ts    types.TS
}

// consumeObjectLocked tells which rows of an appendable object of mo_tables to
// consume with the checkpoint from start to end: all of them, or only the ones in
// the interval, or none because they were consumed before.
//
// The file is complete in the checkpoint in which the object was created, because
// the checkpoint waits until the object is flushed. If GC restarted since then,
// openObjects is lost, and the object can be consumed again in part. Then a dropped
// table may count as not dropped, and its files are kept too long.
func (sm *SnapshotMeta) consumeObjectLocked(obj *objectInfo, start, end types.TS) (all, skip bool) {
	id := *obj.stats.ObjectShortName()
	if obj.createAt.GE(&start) && obj.createAt.LE(&end) {
		if obj.deleteAt.IsEmpty() {
			sm.openObjects[id] = struct{}{}
		}
		return true, false
	}
	_, skip = sm.openObjects[id]
	if !obj.deleteAt.IsEmpty() {
		delete(sm.openObjects, id)
	}
	return false, skip
}

func (sm *SnapshotMeta) updateTableInfo(
	ctx context.Context,
	fs fileservice.FileService,
	data *CKPReader, startts, endts types.TS,
) error {
	var objects map[uint64]map[objectio.Segmentid]*objectInfo
	var tombstones map[uint64]map[objectio.Segmentid]*objectInfo
	objects = make(map[uint64]map[objectio.Segmentid]*objectInfo, 1)
	tombstones = make(map[uint64]map[objectio.Segmentid]*objectInfo, 1)
	objects[catalog2.MO_TABLES_ID] = make(map[objectio.Segmentid]*objectInfo)
	tombstones[catalog2.MO_TABLES_ID] = make(map[objectio.Segmentid]*objectInfo)
	collector := func(
		objects *map[uint64]map[objectio.Segmentid]*objectInfo,
		_ *map[objectio.Segmentid]*objectInfo,
		_ *map[objectio.Segmentid]*objectInfo,
		tid uint64,
		stats objectio.ObjectStats,
		createTS types.TS, deleteTS types.TS,
	) {
		if !IsMoTable(tid) {
			return
		}
		if !stats.GetAppendable() {
			// mo_table only consumes appendable object
			return
		}
		id := stats.ObjectName().SegmentId()
		moTable := (*objects)[tid]

		// dropped object will overwrite the created object, updating the deleteAt
		obj := moTable[id]
		if obj == nil {
			moTable[id] = &objectInfo{
				stats: stats,
			}
		}
		if !createTS.IsEmpty() {
			moTable[id].createAt = createTS
		}
		if !deleteTS.IsEmpty() {
			moTable[id].deleteAt = deleteTS
		}
	}
	if err := collectObjects(ctx, &objects, nil, nil, data, ckputil.ObjectType_Data, collector); err != nil {
		return err
	}
	if err := collectObjects(ctx, &tombstones, nil, nil, data, ckputil.ObjectType_Tombstone, collector); err != nil {
		return err
	}
	tObjects := objects[catalog2.MO_TABLES_ID]
	tTombstones := tombstones[catalog2.MO_TABLES_ID]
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
		all, skip := sm.consumeObjectLocked(obj, startts, endts)
		if skip {
			continue
		}
		location := obj.stats.ObjectLocation()
		objectMeta, err := objectio.FastLoadObjectMeta(ctx, &location, false, fs)
		if err != nil {
			return err
		}
		blockMeta := objectMeta.MustDataMeta().GetBlockMeta(0)
		specialLayout := objectio.ResolveSpecialColumnLayout(blockMeta)
		commitPos, ok := specialLayout.Resolve(objectio.SEQNUM_COMMITTS)
		if !ok {
			return moerr.NewInternalError(ctx, "snapshot table object has no commit timestamp")
		}
		objectBat, _, err := ioutil.LoadOneBlock(
			ctx,
			fs,
			location,
			objectio.SchemaData,
		)
		if err != nil {
			return err
		}
		// 0 is table id
		// 1 is table name
		// 11 is account id
		tids := vector.MustFixedColWithTypeCheck[uint64](objectBat.Vecs[0])
		nameVarlena := vector.MustFixedColWithTypeCheck[types.Varlena](objectBat.Vecs[1])
		nameArea := objectBat.Vecs[1].GetArea()
		dbVarlena := vector.MustFixedColWithTypeCheck[types.Varlena](objectBat.Vecs[2])
		dbArea := objectBat.Vecs[2].GetArea()
		dbs := vector.MustFixedColWithTypeCheck[uint64](objectBat.Vecs[3])
		accounts := vector.MustFixedColWithTypeCheck[uint32](objectBat.Vecs[11])
		creates := vector.MustFixedColWithTypeCheck[types.TS](objectBat.Vecs[commitPos])
		var aborts []bool
		if abortPos, ok := specialLayout.Resolve(objectio.SEQNUM_ABORT); ok {
			abortVec := objectBat.Vecs[abortPos]
			if !abortVec.IsConstNull() {
				aborts = vector.MustFixedColWithTypeCheck[bool](abortVec)
			}
		}
		for i := 0; i < len(tids); i++ {
			if aborts != nil && aborts[i] {
				continue
			}
			createAt := creates[i]
			// A table that is created after the checkpoint is known early. That
			// is harmless.
			if !all && (createAt.LT(&startts) || createAt.GT(&endts)) {
				continue
			}
			name := string(nameVarlena[i].GetByteSlice(nameArea))
			dbName := string(dbVarlena[i].GetByteSlice(dbArea))
			tid := tids[i]
			account := accounts[i]
			db := dbs[i]
			var tuple types.Tuple
			tuple, _, _, err = types.DecodeTuple(
				objectBat.Vecs[catalog2.MO_TABLES_CPKEY_IDX].GetRawBytesAt(i))
			if err != nil {
				return err
			}
			pk := tuple.ErrString(nil)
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
			if sm.tables[account] == nil {
				sm.tables[account] = make(map[uint64]*tableInfo)
			}
			tInfo := sm.tables[account][tid]
			if tInfo != nil {
				if tInfo.createAt.GT(&createAt) {
					logutil.Warn("GC-PANIC-UPDATE-TABLE-P3",
						zap.Uint64("tid", tid),
						zap.String("name", tuple.ErrString(nil)),
						zap.String("old-create-at", tInfo.createAt.ToString()),
						zap.String("new-create-at", createAt.ToString()))
					tInfo.createAt = createAt
				}
				if tInfo.pk == pk {
					sm.tablePKIndex[pk] = append(sm.tablePKIndex[pk], tInfo)
					continue
				}
				createAt = tInfo.createAt
			}
			parent, err := pitrParent(objectBat.Vecs[catalog2.MO_TABLES_EXTRA_INFO_IDX], i)
			if err != nil {
				return err
			}
			tInfo = &tableInfo{
				owner:     pitrOwnership{parent, pitrLogicalID(objectBat.Vecs[catalog2.MO_TABLES_LOGICAL_ID_IDX], i)},
				accountID: account,
				dbID:      db,
				tid:       tid,
				createAt:  createAt,
				pk:        pk,
			}
			sm.tables[account][tid] = tInfo
			sm.tableIDIndex[tid] = tInfo
			if sm.tablePKIndex[pk] == nil {
				sm.tablePKIndex[pk] = make([]*tableInfo, 0)
			}
			sm.tablePKIndex[pk] = append(sm.tablePKIndex[pk], tInfo)
		}
	}

	deleteRows, laterDrops := make([]tombstone, 0), make([]tombstone, 0)
	addDrop := func(row tombstone) {
		if row.ts.GT(&endts) {
			// The table still exists at the end of this checkpoint.
			laterDrops = append(laterDrops, row)
			return
		}
		if _, ok := sm.aobjDelTsMap[row.ts]; ok {
			logutil.Infof("yyyy skip table %v @ %v", row.pk.ErrString(nil), row.ts.ToString())
			return
		}
		deleteRows = append(deleteRows, row)
	}
	for _, row := range sm.laterDrops {
		addDrop(row)
	}
	for _, obj := range tTombstones {
		all, skip := sm.consumeObjectLocked(obj, startts, endts)
		if skip {
			continue
		}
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

		layout, err := loadSpecialColumnLayout(ctx, fs, obj.stats.ObjectLocation())
		if err != nil {
			return err
		}
		commitPos, ok := layout.Resolve(objectio.SEQNUM_COMMITTS)
		if !ok {
			return moerr.NewInternalError(ctx, "snapshot tombstone object has no commit timestamp")
		}
		commitTSs := vector.MustFixedColWithTypeCheck[types.TS](objectBat.Vecs[commitPos])
		var aborts []bool
		if abortPos, ok := layout.Resolve(objectio.SEQNUM_ABORT); ok {
			abortVec := objectBat.Vecs[abortPos]
			if !abortVec.IsConstNull() {
				aborts = vector.MustFixedColWithTypeCheck[bool](abortVec)
			}
		}
		rowIDs := vector.MustFixedColWithTypeCheck[types.Rowid](objectBat.Vecs[0])
		for i := 0; i < len(commitTSs); i++ {
			if aborts != nil && aborts[i] {
				continue
			}
			pk, _, _, _ := types.DecodeTuple(objectBat.Vecs[1].GetRawBytesAt(i))
			commitTs := commitTSs[i]
			if !all && (commitTs.LT(&startts) || commitTs.GT(&endts)) {
				continue
			}
			addDrop(tombstone{
				rowid: rowIDs[i],
				pk:    pk,
				ts:    commitTs,
			})
		}
	}
	sm.laterDrops = laterDrops
	slices.SortFunc(deleteRows, func(a, b tombstone) int {
		return a.ts.Compare(&b.ts)
	})

	for _, delRow := range deleteRows {
		pk := delRow.pk.ErrString(nil)
		if sm.tablePKIndex[pk] == nil {
			continue
		}
		if len(sm.tablePKIndex[pk]) == 0 {
			logutil.Warn("GC-PANIC-UPDATE-TABLE-P5",
				zap.String("pk", delRow.pk.ErrString(nil)),
				zap.String("rowid", delRow.rowid.String()),
				zap.String("commit", delRow.ts.ToString()),
				zap.String("start", startts.ToString()),
				zap.String("end", endts.ToString()))
			continue
		}
		table := sm.tablePKIndex[pk][0]
		if !table.deleteAt.IsEmpty() && table.deleteAt.GT(&delRow.ts) {
			logutil.Warn("GC-PANIC-UPDATE-TABLE-P6",
				zap.Uint64("tid", table.tid),
				zap.String("old-delete-at", table.deleteAt.ToString()),
				zap.String("new-delete-at", delRow.ts.ToString()))
		}
		table.deleteAt = delRow.ts
		sm.tablePKIndex[pk] = sm.tablePKIndex[pk][1:]
		if len(sm.tablePKIndex[pk]) != 0 {
			continue
		}

		if sm.tableIDIndex[table.tid] == nil {
			//In the upgraded cluster, because the inc checkpoint is consumed halfway,
			// there may be no record of the create table entry, only the delete entry
			continue
		}
		if len(sm.tablePKIndex[pk]) == 0 {
			if sm.tableIDIndex[table.tid] != nil && table.pk != sm.tableIDIndex[table.tid].pk {
				continue
			}
		}
		sm.tableIDIndex[table.tid] = table
		sm.tables[table.accountID][table.tid] = table
	}

	for pkIndex, tInfos := range sm.tablePKIndex {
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

func collectObjects(
	ctx context.Context,
	objects *map[uint64]map[objectio.Segmentid]*objectInfo,
	objects2 *map[objectio.Segmentid]*objectInfo,
	objects3 *map[objectio.Segmentid]*objectInfo,
	data *CKPReader,
	objType int8,
	collector func(
		*map[uint64]map[objectio.Segmentid]*objectInfo,
		*map[objectio.Segmentid]*objectInfo,
		*map[objectio.Segmentid]*objectInfo,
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
	sm.Lock()
	defer sm.Unlock()
	previous := sm.cloneStateLocked()
	defer func() {
		if err != nil {
			sm.restoreStateLocked(previous)
		}
	}()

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
	); err != nil {
		return
	}

	if len(sm.snapshotTableIDs) == 0 && sm.pitr.tid == 0 && sm.iscp.tid == 0 {
		return
	}

	collector := func(
		objects1 *map[uint64]map[objectio.Segmentid]*objectInfo,
		objects2 *map[objectio.Segmentid]*objectInfo,
		objects3 *map[objectio.Segmentid]*objectInfo,
		tid uint64,
		stats objectio.ObjectStats,
		createTS types.TS, deleteTS types.TS,
	) {
		mapFun := func(
			objects1 map[objectio.Segmentid]*objectInfo,
		) {
			if objects1 == nil {
				objects1 = make(map[objectio.Segmentid]*objectInfo)
			}
			id := stats.ObjectName().SegmentId()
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
			(*objects1)[tid] = make(map[objectio.Segmentid]*objectInfo)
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
		objects map[uint64]map[objectio.Segmentid]*objectInfo,
		objects2 map[objectio.Segmentid]*objectInfo) {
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
				var bat *batch.Batch
				if bat, _, err = blockio.BlockDataReadBackup(
					ctx, &blk, ds, idxes, types.TS{}, fs, mp,
				); err != nil {
					ds.Close()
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
				bat.Clean(mp)
			}
		}
		ds.Close()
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

// ReplayTableOwners rebuilds the in-memory ownership edges omitted by the
// GC table cache. Read mo_tables identities and extra_info, including versions
// superseded within the retention window. A physical child never changes
// owners. Reuse the authoritative catalog instead of extending the GC format.
func (sm *SnapshotMeta) ReplayTableOwners(
	ctx context.Context, fs fileservice.FileService, mp *mpool.MPool,
	start types.TS, snapshots *SnapshotInfo, readers []*CKPReader,
) error {
	history := make(map[objectio.ObjectId]*objectInfo)
	for _, reader := range readers {
		if err := reader.ReadMeta(ctx); err != nil {
			return err
		}
		err := reader.ConsumeCheckpointWithTableID(ctx, func(_ context.Context, _ fileservice.FileService, obj objectio.ObjectEntry, tombstone bool) error {
			if !tombstone && obj.Extent().End() != 0 {
				id := *obj.ObjectName().ObjectId()
				if history[id] == nil || !obj.DeleteTime.IsEmpty() {
					history[id] = &objectInfo{stats: obj.ObjectStats, createAt: obj.CreateTime, deleteAt: obj.DeleteTime}
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	trimOwnerHistory(history, start, snapshots)
	parents := make(map[uint64]pitrOwnership)
	ds := NewSnapshotDataSource(ctx, fs, types.BuildTS(time.Now().UnixNano(), 0), nil)
	defer ds.Close()
	cols := []uint16{catalog2.MO_TABLES_REL_ID_IDX, catalog2.MO_TABLES_EXTRA_INFO_IDX, catalog2.MO_TABLES_LOGICAL_ID_IDX}
	err := processHistoryObjects(ctx, history, fs, cols, ds, mp, func(b *batch.Batch, r int) error {
		parent, err := pitrParent(b.Vecs[1], r)
		if err != nil {
			return err
		}
		id, logical := vector.MustFixedColWithTypeCheck[uint64](b.Vecs[0])[r], pitrLogicalID(b.Vecs[2], r)
		// Earlier catalog versions can lack one of the two links.
		// Reading such a row last must not erase a known owner.
		if parent != 0 || (logical != 0 && logical != id) {
			prev := parents[id]
			if parent != 0 {
				prev.parentID = parent
			}
			if logical != 0 && logical != id {
				prev.logicalID = logical
			}
			parents[id] = prev
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	sm.Lock()
	defer sm.Unlock()
	for id, parent := range parents {
		if table := sm.tableIDIndex[id]; table != nil {
			table.owner = parent
		}
	}
	return nil
}

// The GC table cache stores physical IDs only. In addition to the PITR
// window, replay just the catalog versions visible at table snapshots.
// Files between two snapshots may already have been collected.
func trimOwnerHistory(history map[objectio.ObjectId]*objectInfo, start types.TS, snapshots *SnapshotInfo) {
	var points []types.TS
	for _, times := range snapshots.tables {
		points = append(points, times...)
	}
	points = sortAndDedupTS(points)
	for id, obj := range history {
		if !obj.deleteAt.IsEmpty() && !ObjectIsSnapshotRefers(&obj.stats, &start, &obj.createAt, &obj.deleteAt, points) {
			delete(history, id)
		}
	}
}

type pitrBinding struct {
	objects map[uint64][]types.TS
	start   types.TS
}

func (st *specialTableInfo) trimPitrHistory(start types.TS) {
	for id, obj := range st.objects {
		if !obj.deleteAt.IsEmpty() && (start.IsEmpty() || !obj.deleteAt.GT(&start)) {
			delete(st.objects, id)
		}
	}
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
	idxes := []uint16{ColPitrLevel, ColPitrObjId, ColPitrLength, ColPitrUnit, ColPitrId, ColPitrCreateTime}

	sm.RLock()
	pitrClone := sm.pitr.clone()
	sm.RUnlock()

	checkpointTS := types.BuildTS(time.Now().UTC().UnixNano(), 0)
	// Read visible policies first. A deleted policy must not be resurrected by
	// an old row, even if its name has since been reused.
	history := specialTableInfo{objects: pitrClone.objects}
	live := specialTableInfo{objects: make(map[objectio.Segmentid]*objectInfo)}
	for id, obj := range history.objects {
		if obj.deleteAt.IsEmpty() {
			live.objects[id] = obj
		}
	}
	bindings := make(map[types.Uuid]pitrBinding)
	ds := NewSnapshotDataSource(ctx, fs, checkpointTS, pitrClone.getTombstonesStats())
	defer ds.Close()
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
		return nil, err
	}
	if len(bindings) != 0 {
		history.trimPitrHistory(pitrInfo.pitrHistoryStart)
		// Include superseded rows in both live and compacted objects. The
		// normal backup reader still filters aborted writes. Membership and
		// range always come from the visible UUID, never the historical row.
		raw := NewSnapshotDataSource(ctx, fs, checkpointTS, nil)
		err := history.processObjects(ctx, fs, []uint16{ColPitrId, ColPitrObjId}, raw, mp, func(bat *batch.Batch, r int) error {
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
	defer ds.Close()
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

func (sm *SnapshotMeta) SaveMeta(name string, fs fileservice.FileService) (uint32, error) {
	if len(sm.objects) == 0 && len(sm.pitr.objects) == 0 && len(sm.iscp.objects) == 0 {
		return 0, nil
	}
	bat := batch.NewBatchWithDeletes(0)
	deltaBat := batch.NewBatchWithDeletes(0)
	for i := range objectInfoSchemaAttr {
		bat.AddVector(vector.NewVec(objectInfoSchemaTypes[i], engine.DebugAllocator))
		deltaBat.AddVector(vector.NewVec(objectInfoSchemaTypes[i], engine.DebugAllocator))
	}
	appendBatForMap := func(
		bat *batch.BatchWithDeletes,
		tid uint64,
		objectMap map[objectio.Segmentid]*objectInfo) {
		for _, entry := range objectMap {
			vector.AppendBytes(
				attrVector(bat, objectInfoSchemaAttr, catalog.ObjectAttr_ObjectStats),
				entry.stats[:], false, engine.DebugAllocator)
			vector.AppendFixed[types.TS](
				attrVector(bat, objectInfoSchemaAttr, catalog.EntryNode_CreateAt),
				entry.createAt, false, engine.DebugAllocator)
			vector.AppendFixed[types.TS](
				attrVector(bat, objectInfoSchemaAttr, catalog.EntryNode_DeleteAt),
				entry.deleteAt, false, engine.DebugAllocator)
			vector.AppendFixed[uint64](
				attrVector(bat, objectInfoSchemaAttr, SnapshotAttr_TID),
				tid, false, engine.DebugAllocator)
		}
	}
	appendBat := func(
		bat *batch.BatchWithDeletes,
		objects map[uint64]map[objectio.Segmentid]*objectInfo) {
		for tid, objectMap := range objects {
			appendBatForMap(bat, tid, objectMap)
		}
	}
	appendSpecialObjects := func(
		bat *batch.BatchWithDeletes,
		pitrTid uint64, pitrObjects map[objectio.Segmentid]*objectInfo,
		iscpTid uint64, iscpObjects map[objectio.Segmentid]*objectInfo) {
		appendBatForMap(bat, pitrTid, pitrObjects)
		appendBatForMap(bat, iscpTid, iscpObjects)
	}
	appendBat(bat, sm.objects)
	appendSpecialObjects(bat, sm.pitr.tid, sm.pitr.objects, sm.iscp.tid, sm.iscp.objects)
	appendBat(deltaBat, sm.tombstones)
	appendSpecialObjects(deltaBat, sm.pitr.tid, sm.pitr.tombstones, sm.iscp.tid, sm.iscp.tombstones)
	defer bat.Close()
	defer deltaBat.Close()
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	if err != nil {
		return 0, err
	}
	if _, err = writer.WriteWithoutSeqnum(bat.AsBatch()); err != nil {
		return 0, err
	}
	if deltaBat.Length() > 0 {
		if _, err = writer.WriteWithoutSeqnum(deltaBat.AsBatch()); err != nil {
			return 0, err
		}
	}

	_, err = writer.WriteEnd(context.Background())
	if err != nil {
		return 0, err
	}
	stats := writer.GetObjectStats()
	size := stats.OriginSize()
	return size, err
}

func (sm *SnapshotMeta) SaveTableInfo(name string, fs fileservice.FileService) (uint32, error) {
	if len(sm.tables) == 0 {
		return 0, nil
	}
	bat := batch.NewBatchWithDeletes(0)
	snapTableBat := batch.NewBatchWithDeletes(0)
	pitrTableBat := batch.NewBatchWithDeletes(0)
	iscpTableBat := batch.NewBatchWithDeletes(0)
	for i := range tableInfoSchemaAttr {
		bat.AddVector(vector.NewVec(tableInfoSchemaTypes[i], engine.DebugAllocator))
		snapTableBat.AddVector(vector.NewVec(tableInfoSchemaTypes[i], engine.DebugAllocator))
		pitrTableBat.AddVector(vector.NewVec(tableInfoSchemaTypes[i], engine.DebugAllocator))
		iscpTableBat.AddVector(vector.NewVec(tableInfoSchemaTypes[i], engine.DebugAllocator))
	}
	appendBat := func(bat *batch.BatchWithDeletes, table *tableInfo) {
		vector.AppendFixed[uint32](
			attrVector(bat, tableInfoSchemaAttr, catalog2.SystemColAttr_AccID),
			table.accountID, false, engine.DebugAllocator)
		vector.AppendFixed[uint64](
			attrVector(bat, tableInfoSchemaAttr, catalog2.SystemRelAttr_DBID),
			table.dbID, false, engine.DebugAllocator)
		vector.AppendFixed[uint64](
			attrVector(bat, tableInfoSchemaAttr, SnapshotAttr_TID),
			table.tid, false, engine.DebugAllocator)
		vector.AppendFixed[types.TS](
			attrVector(bat, tableInfoSchemaAttr, catalog2.SystemRelAttr_CreateAt),
			table.createAt, false, engine.DebugAllocator)
		vector.AppendFixed[types.TS](
			attrVector(bat, tableInfoSchemaAttr, catalog.EntryNode_DeleteAt),
			table.deleteAt, false, engine.DebugAllocator)
		vector.AppendBytes(attrVector(bat, tableInfoSchemaAttr, MoTablesPK),
			[]byte(table.pk), false, engine.DebugAllocator)
	}
	for _, entry := range sm.tables {
		for _, table := range entry {
			appendBat(bat, table)

			if table.tid == sm.pitr.tid {
				appendBat(pitrTableBat, table)
				continue
			}
			if table.tid == sm.iscp.tid {
				appendBat(iscpTableBat, table)
				continue
			}

			if _, ok := sm.snapshotTableIDs[table.tid]; ok {
				appendBat(snapTableBat, table)
			}
		}
	}
	defer bat.Close()
	defer snapTableBat.Close()
	defer pitrTableBat.Close()
	defer iscpTableBat.Close()

	aObjDelTsBat := batch.NewBatchWithDeletes(0)
	for i := range aObjectDelSchemaAttr {
		aObjDelTsBat.AddVector(vector.NewVec(aObjectDelSchemaTypes[i], engine.DebugAllocator))
	}

	for ts := range sm.aobjDelTsMap {
		vector.AppendFixed[types.TS](
			attrVector(aObjDelTsBat, aObjectDelSchemaAttr, catalog.EntryNode_DeleteAt),
			ts, false, engine.DebugAllocator)
	}
	defer aObjDelTsBat.Close()

	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	if err != nil {
		return 0, err
	}
	if _, err = writer.WriteWithoutSeqnum(bat.AsBatch()); err != nil {
		return 0, err
	}
	if _, err = writer.WriteWithoutSeqnum(snapTableBat.AsBatch()); err != nil {
		return 0, err
	}

	if _, err = writer.WriteWithoutSeqnum(aObjDelTsBat.AsBatch()); err != nil {
		return 0, err
	}

	if _, err = writer.WriteWithoutSeqnum(pitrTableBat.AsBatch()); err != nil {
		return 0, err
	}

	if _, err = writer.WriteWithoutSeqnum(iscpTableBat.AsBatch()); err != nil {
		return 0, err
	}

	_, err = writer.WriteEnd(context.Background())
	if err != nil {
		return 0, err
	}
	stats := writer.GetObjectStats()
	size := stats.OriginSize()
	return size, err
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
		if sm.tables[accid] == nil {
			sm.tables[accid] = make(map[uint64]*tableInfo)
		}
		table := &tableInfo{
			tid:       tid,
			dbID:      dbid,
			accountID: accid,
			createAt:  createTS,
			deleteAt:  deleteTS,
			pk:        pk,
		}
		sm.tables[accid][tid] = table
		sm.tableIDIndex[tid] = table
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

func (sm *SnapshotMeta) Rebuild(
	ins *batch.BatchWithDeletes,
	objects *map[uint64]map[objectio.Segmentid]*objectInfo,
	objects2 *map[objectio.Segmentid]*objectInfo,
	objects3 *map[objectio.Segmentid]*objectInfo,
) {
	sm.Lock()
	defer sm.Unlock()
	insCreateTSs := vector.MustFixedColWithTypeCheck[types.TS](attrVector(ins, objectInfoSchemaAttr, catalog.EntryNode_CreateAt))
	insTides := vector.MustFixedColWithTypeCheck[uint64](attrVector(ins, objectInfoSchemaAttr, SnapshotAttr_TID))
	for i := 0; i < ins.Length(); i++ {
		var objectStats objectio.ObjectStats
		buf := attrVector(ins, objectInfoSchemaAttr, catalog.ObjectAttr_ObjectStats).GetValue(i).([]byte)
		objectStats.UnMarshal(buf)
		createTS := insCreateTSs[i]
		tid := insTides[i]
		if tid == sm.pitr.tid {
			if (*objects2)[objectStats.ObjectName().SegmentId()] == nil {
				(*objects2)[objectStats.ObjectName().SegmentId()] = &objectInfo{
					stats:    objectStats,
					createAt: createTS,
					deleteAt: vector.MustFixedColWithTypeCheck[types.TS](attrVector(ins, objectInfoSchemaAttr, catalog.EntryNode_DeleteAt))[i],
				}
				logutil.Info(
					"GC-Rebuild-P1",
					zap.String("object-name", objectStats.ObjectName().String()),
					zap.String("create-at", createTS.ToString()),
				)
			}
			continue
		}
		if tid == sm.iscp.tid {
			if (*objects3)[objectStats.ObjectName().SegmentId()] == nil {
				(*objects3)[objectStats.ObjectName().SegmentId()] = &objectInfo{
					stats:    objectStats,
					createAt: createTS,
				}
				logutil.Info(
					"GC-Rebuild-ISCP-P1",
					zap.String("object-name", objectStats.ObjectName().String()),
					zap.String("create-at", createTS.ToString()),
				)
			}
			continue
		}
		if _, ok := sm.snapshotTableIDs[tid]; !ok {
			sm.snapshotTableIDs[tid] = struct{}{}
			logutil.Info(
				"GC-RebuildT-P2",
				zap.Uint64("tid", tid),
			)
		}
		if (*objects)[tid] == nil {
			(*objects)[tid] = make(map[objectio.Segmentid]*objectInfo)
		}
		if (*objects)[tid][objectStats.ObjectName().SegmentId()] == nil {

			(*objects)[tid][objectStats.ObjectName().SegmentId()] = &objectInfo{
				stats:    objectStats,
				createAt: createTS,
			}
			logutil.Info(
				"GC-Rebuild-P3",
				zap.Uint64("table-id", tid),
				zap.String("object-name", objectStats.ObjectName().String()),
				zap.String("create-at", createTS.ToString()),
			)
			continue
		}
	}
}

func (sm *SnapshotMeta) ReadMeta(ctx context.Context, name string, fs fileservice.FileService) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	default:
	}

	reader, err := ioutil.NewFileReaderNoCache(fs, name)
	if err != nil {
		return err
	}
	bs, err := reader.LoadAllBlocks(ctx, engine.DebugAllocator)
	if err != nil {
		return err
	}
	idxes := make([]uint16, len(objectInfoSchemaAttr))
	for i := range objectInfoSchemaAttr {
		idxes[i] = uint16(i)
	}
	mobat, release, err := reader.LoadColumns(ctx, idxes, nil, bs[0].GetID(), engine.DebugAllocator)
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
	sm.Rebuild(bat, &sm.objects, &sm.pitr.objects, &sm.iscp.objects)

	if len(bs) == 1 {
		return nil
	}

	idxes = make([]uint16, len(objectInfoSchemaAttr))
	for i := range objectInfoSchemaAttr {
		idxes[i] = uint16(i)
	}
	moDeltaBat, releaseDelta, err := reader.LoadColumns(ctx, idxes, nil, bs[1].GetID(), engine.DebugAllocator)
	if err != nil {
		return err
	}
	defer releaseDelta()
	deltaBat := batch.NewBatchWithDeletes(0)
	defer deltaBat.Close()
	for i := range objectInfoSchemaAttr {
		pkgVec := moDeltaBat.Vecs[i]
		var vec *vector.Vector
		if pkgVec.Length() == 0 {
			vec = vector.NewVec(objectInfoSchemaTypes[i], engine.DebugAllocator)
		} else {
			vec = pkgVec
		}
		deltaBat.AddVector(vec)
	}
	sm.Rebuild(deltaBat, &sm.tombstones, &sm.pitr.tombstones, &sm.pitr.tombstones)
	return nil
}

func (sm *SnapshotMeta) ReadTableInfo(ctx context.Context, name string, fs fileservice.FileService) error {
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
		var mobat *batch.Batch
		var release func()
		if id == int(AObjectDelIdx) {
			mobat, release, err = reader.LoadColumns(ctx, []uint16{0}, nil, block.GetID(), engine.DebugAllocator)
		} else {
			mobat, release, err = reader.LoadColumns(ctx, idxes, nil, block.GetID(), engine.DebugAllocator)
		}
		if err != nil {
			return err
		}
		defer release()
		bat := batch.NewBatchWithDeletes(0)
		defer bat.Close()
		if id == int(AObjectDelIdx) {
			for i := range aObjectDelSchemaAttr {
				pkgVec := mobat.Vecs[i]
				var vec *vector.Vector
				if pkgVec.Length() == 0 {
					vec = vector.NewVec(aObjectDelSchemaTypes[i], engine.DebugAllocator)
				} else {
					vec = pkgVec
				}
				bat.AddVector(vec)
			}
			sm.RebuildAObjectDel(bat)
			continue
		}
		for i := range tableInfoSchemaAttr {
			pkgVec := mobat.Vecs[i]
			var vec *vector.Vector
			if pkgVec.Length() == 0 {
				vec = vector.NewVec(tableInfoSchemaTypes[i], engine.DebugAllocator)
			} else {
				vec = pkgVec
			}
			bat.AddVector(vec)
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
	sm.updateTableInfo(ctx, fs, data, startts, endts)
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

// tableSnapshotDBsLocked resolves both physical IDs and stable logical
// IDs. A table snapshot protects its database, including hidden tables.
// The caller holds sm's read or write lock.
func (sm *SnapshotMeta) tableSnapshotDBsLocked(snapshots *SnapshotInfo) map[uint64][]types.TS {
	byDB := make(map[uint64][]types.TS)
	var missing map[uint64][]types.TS
	for id, times := range snapshots.tables {
		if len(times) == 0 {
			continue
		}
		if table := sm.tableIDIndex[id]; table != nil {
			byDB[table.dbID] = append(byDB[table.dbID], times...)
			continue
		}
		if missing == nil {
			missing = make(map[uint64][]types.TS)
		}
		missing[id] = times
	}
	// TRUNCATE and a copying ALTER can outlive the original physical
	// table. Only walk the catalog if direct lookup missed a snapshot.
	if len(missing) != 0 {
		for _, table := range sm.tableIDIndex {
			id := table.owner.logicalID
			if times := missing[id]; id != 0 && len(times) != 0 {
				byDB[table.dbID] = append(byDB[table.dbID], times...)
				// All physical generations of a logical table share the database.
				delete(missing, id)
				if len(missing) == 0 {
					break
				}
			}
		}
	}
	for db, times := range byDB {
		byDB[db] = sortAndDedupTS(times)
	}
	return byDB
}

// TableSnapshots tells which snapshots and which PITR bound protect a table.
type TableSnapshots struct {
	sm        *SnapshotMeta
	snapshots *SnapshotInfo
	pitr      *PitrInfo
	// all snapshots, and the lowest bound of all PITRs, protect system tables.
	all     []types.TS
	minPitr types.TS
	// byDatabase has the snapshots of single tables. They protect all tables in
	// the same database.
	byDatabase map[uint64][]types.TS
	found      map[uint64]tableProtection // tables that were looked up
}

type tableProtection struct {
	snapshots []types.TS
	pitr      *types.TS
}

// TableSnapshots returns a lookup. It is not safe for concurrent use.
func (sm *SnapshotMeta) TableSnapshots(snapshots *SnapshotInfo, pitr *PitrInfo) *TableSnapshots {
	t := &TableSnapshots{
		sm: sm, snapshots: snapshots, pitr: pitr,
		all: sortAndDedupTS(snapshots.ToTsList()), minPitr: pitr.MinTS(),
		found: make(map[uint64]tableProtection),
	}
	sm.RLock()
	defer sm.RUnlock()
	t.byDatabase = sm.tableSnapshotDBsLocked(snapshots)
	return t
}

// Get returns nothing for a table that is not known.
func (t *TableSnapshots) Get(tid uint64) ([]types.TS, *types.TS) {
	p, ok := t.found[tid]
	if !ok {
		p.snapshots, p.pitr = t.get(tid)
		t.found[tid] = p
	}
	return p.snapshots, p.pitr
}

func (t *TableSnapshots) get(tid uint64) ([]types.TS, *types.TS) {
	switch tid {
	case catalog2.MO_DATABASE_ID, catalog2.MO_TABLES_ID, catalog2.MO_COLUMNS_ID:
		return t.all, &t.minPitr
	}
	t.sm.RLock()
	defer t.sm.RUnlock()
	info := t.sm.tableIDIndex[tid]
	if info == nil {
		return nil, nil
	}
	// Restores and historical branch creation read these system-owned
	// catalogs at tenant snapshot timestamps, just like mo_tables.
	if info.needsAllTenantSnapshots() {
		return t.all, &t.minPitr
	}
	if catalog2.IsSystemTable(tid) {
		return nil, nil
	}

	accountID := info.accountID
	applicable := slices.Concat(
		t.byDatabase[info.dbID],
		t.snapshots.database[info.dbID],
		t.snapshots.account[accountID],
		t.snapshots.cluster,
	)
	if len(t.snapshots.databaseCatalog[accountID])+len(t.snapshots.unscopedDatabaseCatalog) > 0 && info.isDatabaseRestoreCatalog() {
		applicable = append(applicable, t.snapshots.databaseCatalog[accountID]...)
		applicable = append(applicable, t.snapshots.unscopedDatabaseCatalog...)
	}
	if len(applicable) > 0 {
		applicable = sortAndDedupTS(applicable)
	}

	// Every active PITR can require historical mo_catalog metadata during
	// restore. Protect all catalog tables with the global PITR lower bound,
	// even when a legacy sys_mo_catalog_pitr row is narrower than another
	// active PITR. Non-catalog tables keep their scoped PITR lookup.
	if info.dbID == catalog2.MO_CATALOG_ID {
		return applicable, &t.minPitr
	}
	return applicable, t.sm.GetPitrByTable(t.pitr, info.dbID, tid)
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

	dbTableSnapshots := sm.tableSnapshotDBsLocked(snapshots)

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
