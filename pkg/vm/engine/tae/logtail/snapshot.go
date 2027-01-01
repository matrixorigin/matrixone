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
	objectInfoSchemaTypes = []types.Type{
		types.New(types.T_varchar, types.MaxVarcharLen, 0),
		types.New(types.T_TS, types.MaxVarcharLen, 0),
		types.New(types.T_TS, types.MaxVarcharLen, 0),
		types.New(types.T_varchar, 5000, 0),
		types.New(types.T_uint64, 0, 0),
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

	aObjectDelSchemaTypes = []types.Type{
		types.New(types.T_TS, types.MaxVarcharLen, 0),
	}
)

type objectInfo struct {
	stats    objectio.ObjectStats
	createAt types.TS
	deleteAt types.TS
}

type catalogObjectIndex map[objectio.ObjectId]*objectInfo

type pendingCatalogInfo struct {
	objects    catalogObjectIndex
	tombstones catalogObjectIndex
}

func (p *pendingCatalogInfo) init() {
	p.objects = make(catalogObjectIndex)
	p.tombstones = make(catalogObjectIndex)
}

func (p pendingCatalogInfo) clone() pendingCatalogInfo {
	clone := pendingCatalogInfo{
		objects:    make(catalogObjectIndex, len(p.objects)),
		tombstones: make(catalogObjectIndex, len(p.tombstones)),
	}
	for id, info := range p.objects {
		copyInfo := *info
		clone.objects[id] = &copyInfo
	}
	for id, info := range p.tombstones {
		copyInfo := *info
		clone.tombstones[id] = &copyInfo
	}
	return clone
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

	// Appendable mo_tables objects with catalog rows beyond the saved GC window.
	pendingCatalog     pendingCatalogInfo
	catalogEnd         types.TS
	catalogProjections map[objectio.ObjectStats]*catalogProjection

	pitr specialTableInfo
	iscp specialTableInfo

	// tables has the dropped tables that a snapshot or PITR may need, and the
	// tables that hold the snapshots, PITRs and ISCP jobs, by account and ID.
	// All other tables are only in mo_tables. See TableSnapshots.
	tables map[uint32]map[uint64]*tableInfo

	// tableIDIndex has the same tables by ID.
	tableIDIndex map[uint64]*tableInfo

	// the key of snapshotTableIDs is the table id of a snapshot table
	// each account has one dedicated snapshot table
	snapshotTableIDs map[uint64]struct{}

	// Pruning changes memory before the next scan replaces the on-disk
	// snapshot metadata. Keep these catalog tables in the GC window until
	// then. A restart recovers the original references from the metadata.
	pendingSnapshotTables map[uint64]bool
}

func NewSnapshotMeta() *SnapshotMeta {
	meta := &SnapshotMeta{
		objects:          make(map[uint64]map[objectio.Segmentid]*objectInfo),
		tombstones:       make(map[uint64]map[objectio.Segmentid]*objectInfo),
		aobjDelTsMap:     make(map[types.TS]struct{}),
		tables:           make(map[uint32]map[uint64]*tableInfo),
		tableIDIndex:     make(map[uint64]*tableInfo),
		snapshotTableIDs: make(map[uint64]struct{}),
	}
	meta.pendingCatalog.init()
	meta.pitr.init()
	meta.iscp.init()
	return meta
}

type snapshotMetaState struct {
	objects               map[uint64]map[objectio.Segmentid]*objectInfo
	tombstones            map[uint64]map[objectio.Segmentid]*objectInfo
	aobjDelTsMap          map[types.TS]struct{}
	pendingCatalog        pendingCatalogInfo
	catalogEnd            types.TS
	pitr                  specialTableInfo
	iscp                  specialTableInfo
	tables                map[uint32]map[uint64]*tableInfo
	tableIDIndex          map[uint64]*tableInfo
	snapshotTableIDs      map[uint64]struct{}
	pendingSnapshotTables map[uint64]bool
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
		objects:               cloneObjectInfoMaps(sm.objects),
		tombstones:            cloneObjectInfoMaps(sm.tombstones),
		aobjDelTsMap:          make(map[types.TS]struct{}, len(sm.aobjDelTsMap)),
		pendingCatalog:        sm.pendingCatalog.clone(),
		catalogEnd:            sm.catalogEnd,
		pitr:                  *sm.pitr.clone(),
		iscp:                  *sm.iscp.clone(),
		tables:                make(map[uint32]map[uint64]*tableInfo, len(sm.tables)),
		tableIDIndex:          make(map[uint64]*tableInfo, len(sm.tableIDIndex)),
		snapshotTableIDs:      make(map[uint64]struct{}, len(sm.snapshotTableIDs)),
		pendingSnapshotTables: maps.Clone(sm.pendingSnapshotTables),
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
	return state
}

func (sm *SnapshotMeta) restoreStateLocked(state snapshotMetaState) {
	sm.objects = state.objects
	sm.tombstones = state.tombstones
	sm.aobjDelTsMap = state.aobjDelTsMap
	sm.pendingCatalog = state.pendingCatalog
	sm.catalogEnd = state.catalogEnd
	sm.catalogProjections = nil
	sm.pitr = state.pitr
	sm.iscp = state.iscp
	sm.tables = state.tables
	sm.tableIDIndex = state.tableIDIndex
	sm.snapshotTableIDs = state.snapshotTableIDs
	sm.pendingSnapshotTables = state.pendingSnapshotTables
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
	closeUnusedCatalogProjections(sm.catalogProjections, nil)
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

func (sm *SnapshotMeta) updateTableInfo(
	ctx context.Context,
	fs fileservice.FileService,
	data *CKPReader, startts, endts types.TS,
) error {
	var current pendingCatalogInfo
	current.init()
	err := data.ForEachRow(ctx, func(
		_ uint32, _, tid uint64, kind int8, stats objectio.ObjectStats, created, dropped types.TS, _ types.Rowid,
	) error {
		if !IsMoTable(tid) || (!stats.GetAppendable() && dropped.IsEmpty()) {
			return nil
		}
		var index catalogObjectIndex
		switch kind {
		case ckputil.ObjectType_Data:
			index = current.objects
		case ckputil.ObjectType_Tombstone:
			index = current.tombstones
		default:
			return nil
		}
		recordCatalogObject(index, stats, created, dropped)
		return nil
	})
	if err != nil {
		return err
	}
	mergePending := func(dst, src catalogObjectIndex) {
		for id, info := range src {
			if !info.stats.GetAppendable() {
				if old := dst[id]; old != nil && !info.deleteAt.IsEmpty() {
					old.deleteAt = info.deleteAt
				}
				continue
			}
			recordCatalogObject(dst, info.stats, info.createAt, info.deleteAt)
		}
	}
	mergePending(sm.pendingCatalog.objects, current.objects)
	mergePending(sm.pendingCatalog.tombstones, current.tombstones)

	// Rows in a pending object are ordered by their own commit boundary,
	// independent of the file or checkpoint in which we see them again.
	scanStart := startts
	if !sm.catalogEnd.IsEmpty() {
		scanStart = sm.catalogEnd.Next()
	}
	orderedObjects := func(index catalogObjectIndex) []*objectInfo {
		ordered := make([]*objectInfo, 0, len(index))
		for _, info := range index {
			ordered = append(ordered, info)
		}
		slices.SortFunc(ordered, func(a, b *objectInfo) int {
			if cmp := a.createAt.Compare(&b.createAt); cmp != 0 {
				return cmp
			}
			return strings.Compare(a.stats.ObjectName().String(), b.stats.ObjectName().String())
		})
		return ordered
	}
	orderedInfos := orderedObjects(sm.pendingCatalog.objects)
	orderedTombstones := orderedObjects(sm.pendingCatalog.tombstones)
	for _, obj := range orderedInfos {
		if !obj.deleteAt.IsEmpty() {
			sm.aobjDelTsMap[obj.deleteAt] = struct{}{}
		}
	}

	// Update owns rollback and releases the projections not reused by this scan.
	previous := sm.catalogProjections
	sm.catalogProjections = make(map[objectio.ObjectStats]*catalogProjection)
	remaining := catalogProjectionBudget
	visit := func(
		info *objectInfo, kind int8, apply func([]*vector.Vector, int, types.TS) error,
	) error {
		index, columns := sm.pendingCatalog.objects, catalogRowColumns[:]
		if kind == ckputil.ObjectType_Tombstone {
			index, columns = sm.pendingCatalog.tombstones, objectio.TombstoneSeqnums_CN_Created
		}
		projection := previous[info.stats]
		fresh := projection == nil
		if fresh {
			var err error
			projection, err = readCatalogProjection(ctx, fs, info.stats, columns)
			if err != nil {
				return err
			}
		}
		pending, err := projection.visit(scanStart, endts, apply)
		if err == nil && pending {
			if fresh && kind == ckputil.ObjectType_Data {
				projection.trimTableRows(sm)
			}
			if size := projection.data.Size(); size <= remaining {
				sm.catalogProjections[info.stats] = projection
				remaining -= size
				return nil
			}
		}
		if fresh {
			projection.close()
		}
		if err == nil && !pending {
			delete(index, *info.stats.ObjectName().ObjectId())
		}
		return err
	}

	deleteRows := make([]tombstone, 0)
	for _, obj := range orderedTombstones {
		err := visit(obj, ckputil.ObjectType_Tombstone,
			func(cols []*vector.Vector, row int, commitTs types.TS) error {
				pk, _, _, err := types.DecodeTuple(cols[1].GetRawBytesAt(row))
				if err != nil {
					return err
				}
				if _, ok := sm.aobjDelTsMap[commitTs]; ok {
					return nil
				}
				deleteRows = append(deleteRows, tombstone{
					rowid: vector.GetFixedAtNoTypeCheck[types.Rowid](cols[0], row),
					pk:    pk,
					ts:    commitTs,
				})
				return nil
			})
		if err != nil {
			return err
		}
	}
	dropped, err := loadDroppedTables(ctx, fs, deleteRows, startts.IsEmpty())
	if err != nil {
		return err
	}

	for _, obj := range orderedInfos {
		err := visit(obj, ckputil.ObjectType_Data,
			func(cols []*vector.Vector, row int, createAt types.TS) error {
				tid := vector.GetFixedAtNoTypeCheck[uint64](cols[0], row)
				// A row that is not older than the last delete of the same table is
				// from an ALTER.
				if table := dropped[tid]; table != nil && createAt.GE(&table.deleteAt) {
					delete(dropped, tid)
				}
				if table := sm.tableIDIndex[tid]; table != nil && !table.deleteAt.IsEmpty() && createAt.GE(&table.deleteAt) {
					sm.removeTableLocked(table)
				}
				if len(cols) == 1 {
					return nil
				}
				account := vector.GetFixedAtNoTypeCheck[uint32](cols[1], row)
				name := cols[3].UnsafeGetStringAt(row)
				dbName := cols[4].UnsafeGetStringAt(row)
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
				if !sm.isSpecialLocked(tid) {
					return nil
				}
				if table := sm.tableIDIndex[tid]; table != nil && table.createAt.LT(&createAt) {
					createAt = table.createAt
				}
				pk, _, _, err := types.DecodeTuple(cols[5].GetRawBytesAt(row))
				if err != nil {
					return err
				}
				parent, err := pitrParent(cols[6], row)
				if err != nil {
					return err
				}
				sm.addTableLocked(&tableInfo{
					owner:     pitrOwnership{parent, pitrLogicalID(cols[7], row)},
					accountID: account,
					dbID:      vector.GetFixedAtNoTypeCheck[uint64](cols[2], row),
					tid:       tid,
					createAt:  createAt,
					pk:        pk.ErrString(nil),
				})
				return nil
			})
		if err != nil {
			return err
		}
	}

	for _, table := range dropped {
		if old := sm.tableIDIndex[table.tid]; old != nil && old.createAt.LT(&table.createAt) {
			table.createAt = old.createAt
		}
		sm.addTableLocked(table)
	}
	if endts.GT(&sm.catalogEnd) {
		sm.catalogEnd = endts
	}
	return nil
}

// addTableLocked replaces a table that has the same ID.
func (sm *SnapshotMeta) addTableLocked(table *tableInfo) {
	if old := sm.tableIDIndex[table.tid]; old != nil {
		sm.removeTableLocked(old)
	}
	if sm.tables[table.accountID] == nil {
		sm.tables[table.accountID] = make(map[uint64]*tableInfo)
	}
	sm.tables[table.accountID][table.tid] = table
	sm.tableIDIndex[table.tid] = table
}

func (sm *SnapshotMeta) removeTableLocked(table *tableInfo) {
	delete(sm.tableIDIndex, table.tid)
	delete(sm.tables[table.accountID], table.tid)
	if len(sm.tables[table.accountID]) == 0 {
		delete(sm.tables, table.accountID)
	}
}

// isSpecialLocked tells if the table holds snapshots, PITRs or ISCP jobs.
func (sm *SnapshotMeta) isSpecialLocked(tid uint64) bool {
	_, ok := sm.snapshotTableIDs[tid]
	return ok || tid == sm.pitr.tid || tid == sm.iscp.tid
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
	previousProjections := sm.catalogProjections
	previous := sm.cloneStateLocked()
	defer func() {
		if err != nil {
			closeUnusedCatalogProjections(sm.catalogProjections, previousProjections)
			sm.restoreStateLocked(previous)
			sm.catalogProjections = previousProjections
			return
		}
		closeUnusedCatalogProjections(previousProjections, sm.catalogProjections)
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
	cols := []uint16{ColTS, ColLevel, ColObjId, ColSName, ColKind}
	for _, object := range objects {
		loc := object.stats.ObjectLocation()
		meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
		if err != nil {
			return false, err
		}
		data := meta.MustDataMeta()
		blocks := data.BlockCount()
		if blocks == 0 || blocks != object.stats.BlkCnt() {
			return false, nil
		}
		name := loc.Name().String()
		for i := uint32(0); i < blocks; i++ {
			// Legacy blocks may have a hidden commit timestamp instead of kind.
			b := data.GetBlockMeta(i)
			if b.GetMaxSeqnum() < ColKind || b.GetMetaColumnCount() <= ColKind ||
				types.T(b.ColumnMeta(ColKind).DataType()) != types.T_varchar ||
				types.T(b.ColumnMeta(ColSName).DataType()) != types.T_varchar {
				return false, nil
			}
			// Check every physical row. Aborted rows can only veto retirement.
			bat, err := objectio.ReadOneBlockAllColumns(ctx, &data, name, i, cols, fileservice.SkipAllCache, fs)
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
	snapshotOwners := make(map[uint64]uint32, len(objects))
	dropped := make(map[uint64]droppedSnapshotCatalog)
	for tid := range objects {
		if table := sm.tableIDIndex[tid]; table != nil {
			snapshotOwners[tid] = table.accountID
			// Leave physical backups and catalogs with pending deletes
			// entirely on the existing visibility path.
			if !table.deleteAt.IsEmpty() && len(extraClusterTS) == 0 && len(tombstones[tid]) == 0 {
				if source, ok := sm.droppedSnapshotCatalogLocked(tid, table); ok {
					dropped[tid] = source
				}
			}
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
		tombstonesStats := make([]objectio.ObjectStats, 0, len(tombstones[tid]))
		for _, object := range tombstones[tid] {
			tombstonesStats = append(tombstonesStats, object.stats)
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

// The GC table cache stores physical IDs only. In addition to the PITR
// window, replay just the catalog versions visible at table snapshots.
// Files between two snapshots may already have been collected.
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
	sm.Lock()
	defer sm.Unlock()
	// A newly registered table may need columns omitted from the cache.
	closeUnusedCatalogProjections(sm.catalogProjections, nil)
	sm.catalogProjections = nil
	sm.snapshotTableIDs[tid] = struct{}{}
}

// SnapshotScanCommitted releases the previous metadata's references only
// after the replacement snapshot, account file and GC window are published.
func (sm *SnapshotMeta) SnapshotScanCommitted() {
	sm.Lock()
	defer sm.Unlock()
	sm.pendingSnapshotTables = nil
}

func (sm *SnapshotMeta) SaveMeta(name string, fs fileservice.FileService) (uint32, error) {
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	if err != nil {
		return 0, err
	}
	writeBlock := func(tombstones bool, objects map[uint64]map[objectio.Segmentid]*objectInfo, pitr, iscp map[objectio.Segmentid]*objectInfo) error {
		bat := batch.NewWithTypes(objectInfoSchemaTypes, engine.DebugAllocator)
		defer bat.Clean(engine.DebugAllocator)
		appendObjects := func(tid uint64, entries map[objectio.Segmentid]*objectInfo) error {
			for _, info := range entries {
				if err := appendGCObject(bat, tid, info); err != nil {
					return err
				}
			}
			return nil
		}
		for tid, entries := range objects {
			if err := appendObjects(tid, entries); err != nil {
				return err
			}
		}
		if err := appendObjects(sm.pitr.tid, pitr); err != nil {
			return err
		}
		if err := appendObjects(sm.iscp.tid, iscp); err != nil {
			return err
		}
		bat.SetRowCount(bat.Vecs[0].Length())
		if tombstones && bat.RowCount() == 0 {
			return nil
		}
		_, err := writer.WriteWithoutSeqnum(bat)
		return err
	}
	if err = writeBlock(false, sm.objects, sm.pitr.objects, sm.iscp.objects); err != nil {
		return 0, err
	}
	if err = writeBlock(true, sm.tombstones, sm.pitr.tombstones, sm.iscp.tombstones); err != nil {
		return 0, err
	}
	if err = writePendingCatalog(writer, sm.pendingCatalog); err != nil {
		return 0, err
	}
	if err = sm.writeTableOwners(writer); err != nil {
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

func appendAccountTable(bat *batch.Batch, table *tableInfo) error {
	mp := engine.DebugAllocator
	if err := vector.AppendFixed(bat.Vecs[0], table.accountID, false, mp); err != nil {
		return err
	}
	if err := vector.AppendFixed(bat.Vecs[1], table.dbID, false, mp); err != nil {
		return err
	}
	if err := vector.AppendFixed(bat.Vecs[2], table.tid, false, mp); err != nil {
		return err
	}
	if err := vector.AppendFixed(bat.Vecs[3], table.createAt, false, mp); err != nil {
		return err
	}
	if err := vector.AppendFixed(bat.Vecs[4], table.deleteAt, false, mp); err != nil {
		return err
	}
	return vector.AppendBytes(bat.Vecs[5], []byte(table.pk), false, mp)
}

func (sm *SnapshotMeta) SaveTableInfo(name string, fs fileservice.FileService) (uint32, error) {
	mp := engine.DebugAllocator
	var blocks [IscpTidIdx + 1]*batch.Batch
	for i := range blocks {
		schema := tableInfoSchemaTypes
		if types.Enum(i) == AObjectDelIdx {
			schema = aObjectDelSchemaTypes
		}
		blocks[i] = batch.NewWithTypes(schema, mp)
		defer blocks[i].Clean(mp)
	}
	tables := blocks[TableInfoTypeIdx]
	if err := tables.PreExtend(mp, len(sm.tableIDIndex)); err != nil {
		return 0, err
	}
	for _, account := range sm.tables {
		for _, table := range account {
			if err := appendAccountTable(tables, table); err != nil {
				return 0, err
			}
		}
	}
	for id := range sm.snapshotTableIDs {
		if table := sm.tableIDIndex[id]; table != nil {
			if err := appendAccountTable(blocks[SnapshotTidIdx], table); err != nil {
				return 0, err
			}
		}
	}
	if table := sm.tableIDIndex[sm.pitr.tid]; table != nil {
		if err := appendAccountTable(blocks[PitrTidIdx], table); err != nil {
			return 0, err
		}
	}
	if table := sm.tableIDIndex[sm.iscp.tid]; table != nil {
		if err := appendAccountTable(blocks[IscpTidIdx], table); err != nil {
			return 0, err
		}
	}
	for ts := range sm.aobjDelTsMap {
		if err := vector.AppendFixed(blocks[AObjectDelIdx].Vecs[0], ts, false, mp); err != nil {
			return 0, err
		}
	}
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	if err != nil {
		return 0, err
	}
	for _, block := range blocks {
		block.SetRowCount(block.Vecs[0].Length())
		if _, err = writer.WriteWithoutSeqnum(block); err != nil {
			return 0, err
		}
	}
	if _, err = writer.WriteEnd(context.Background()); err != nil {
		return 0, err
	}
	stats := writer.GetObjectStats()
	return stats.OriginSize(), nil
}

func (sm *SnapshotMeta) readObjectBlock(ctx context.Context, reader *ioutil.BlockReader, block objectio.BlockObject, tombstones bool) error {
	bat, release, err := reader.LoadColumns(ctx, []uint16{0, 1, 2, 3, 4}, nil, block.GetID(), engine.DebugAllocator)
	if err != nil {
		return err
	}
	defer release()
	defer bat.Clean(engine.DebugAllocator)
	objects, pitr, iscp := sm.objects, sm.pitr.objects, sm.iscp.objects
	if tombstones {
		objects, pitr, iscp = sm.tombstones, sm.pitr.tombstones, sm.iscp.tombstones
	}
	return visitGCObjects(ctx, bat, func(tid uint64, info *objectInfo) error {
		id := info.stats.ObjectName().SegmentId()
		switch tid {
		case sm.pitr.tid:
			pitr[id] = info
		case sm.iscp.tid:
			iscp[id] = info
		default:
			sm.snapshotTableIDs[tid] = struct{}{}
			if objects[tid] == nil {
				objects[tid] = make(map[objectio.Segmentid]*objectInfo)
			}
			objects[tid][id] = info
		}
		return nil
	})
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
	if len(bs) == 0 || len(bs) > 2 {
		return moerr.NewInternalErrorf(ctx, "unexpected snapshot metadata layout: blocks=%d", len(bs))
	}
	pending, err := readPendingCatalog(ctx, reader)
	if err != nil {
		return err
	}
	// Decode all object blocks before installing links in the account index.
	// A read failure must leave the same pair retryable.
	next := NewSnapshotMeta()
	sm.RLock()
	next.pitr.tid, next.iscp.tid = sm.pitr.tid, sm.iscp.tid
	sm.RUnlock()
	for i, block := range bs {
		if err = next.readObjectBlock(ctx, reader, block, i == 1); err != nil {
			return err
		}
	}
	if err = sm.restoreTableOwners(ctx, reader); err != nil {
		return err
	}

	sm.Lock()
	defer sm.Unlock()
	sm.objects, sm.tombstones = next.objects, next.tombstones
	sm.pitr, sm.iscp = next.pitr, next.iscp
	for id := range next.snapshotTableIDs {
		sm.snapshotTableIDs[id] = struct{}{}
	}
	closeUnusedCatalogProjections(sm.catalogProjections, nil)
	// The 4.2.10 account index includes live tables. Validate ownership
	// against that full index before leaving ordinary live rows to mo_tables.
	for id, table := range sm.tableIDIndex {
		if table.deleteAt.IsEmpty() && !sm.isSpecialLocked(id) {
			sm.removeTableLocked(table)
		}
	}
	sm.pendingCatalog = pending
	sm.catalogProjections = nil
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
	// Special indexes always occupy slots 1..4, even when empty. Paged
	// account files continue the rows of block zero after those slots.
	if len(bs) <= int(IscpTidIdx) {
		return moerr.NewInternalErrorf(ctx, "incomplete GC account metadata in %s: got %d blocks", name, len(bs))
	}
	next := NewSnapshotMeta()
	for i, block := range bs {
		kind := TableInfoTypeIdx
		if i <= int(IscpTidIdx) {
			kind = types.Enum(i)
		}
		if err := next.readAccountBlock(ctx, reader, block, kind); err != nil {
			return err
		}
	}
	sm.Lock()
	defer sm.Unlock()
	sm.tables, sm.tableIDIndex = next.tables, next.tableIDIndex
	sm.aobjDelTsMap, sm.snapshotTableIDs = next.aobjDelTsMap, next.snapshotTableIDs
	sm.pitr.tid, sm.iscp.tid = next.pitr.tid, next.iscp.tid
	return nil
}

func (sm *SnapshotMeta) readAccountBlock(ctx context.Context, reader *ioutil.BlockReader, block objectio.BlockObject, kind types.Enum) error {
	schema := tableInfoSchemaTypes
	if kind == AObjectDelIdx {
		schema = aObjectDelSchemaTypes
	}
	if int(block.GetColumnCount()) != len(schema) {
		return moerr.NewInternalErrorf(ctx, "invalid GC account block %d column count", block.GetID())
	}
	if block.GetRows() == 0 {
		return nil
	}
	cols := make([]uint16, len(schema))
	for i := range cols {
		cols[i] = uint16(i)
	}
	bat, release, err := reader.LoadColumns(ctx, cols, nil, block.GetID(), engine.DebugAllocator)
	if err != nil {
		return err
	}
	defer release()
	defer bat.Clean(engine.DebugAllocator)
	for i, v := range bat.Vecs {
		if v.GetType().Oid != schema[i].Oid || v.Length() != int(block.GetRows()) || v.HasNull() {
			return moerr.NewInternalErrorf(ctx, "invalid GC account block %d column %d", block.GetID(), i)
		}
	}
	if kind == AObjectDelIdx {
		for _, at := range vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[0]) {
			sm.aobjDelTsMap[at] = struct{}{}
		}
		return nil
	}
	ids := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[2])
	switch kind {
	case SnapshotTidIdx:
		for _, id := range ids {
			sm.snapshotTableIDs[id] = struct{}{}
		}
	case PitrTidIdx:
		sm.pitr.tid = ids[len(ids)-1]
	case IscpTidIdx:
		sm.iscp.tid = ids[len(ids)-1]
	case TableInfoTypeIdx:
		accounts := vector.MustFixedColWithTypeCheck[uint32](bat.Vecs[0])
		dbs := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[1])
		creates := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[3])
		drops := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[4])
		for i, id := range ids {
			if sm.tableIDIndex[id] != nil {
				return moerr.NewInternalErrorf(ctx, "duplicate GC account table %d", id)
			}
			sm.addTableLocked(&tableInfo{
				tid: id, accountID: accounts[i], dbID: dbs[i],
				createAt: creates[i], deleteAt: drops[i], pk: string(bat.Vecs[5].GetRawBytesAt(i)),
			})
		}
	}
	return nil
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

// GetTableDropAt returns when a table was dropped, and false if it is not one of
// the dropped tables that are kept.
func (sm *SnapshotMeta) GetTableDropAt(tid uint64) (types.TS, bool) {
	sm.RLock()
	defer sm.RUnlock()
	table := sm.tableIDIndex[tid]
	if table == nil || table.deleteAt.IsEmpty() {
		return types.TS{}, false
	}
	return table.deleteAt, true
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
