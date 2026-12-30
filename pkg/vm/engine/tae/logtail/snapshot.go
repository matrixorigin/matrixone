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
	collectObjects(ctx, &objects, nil, nil, data, ckputil.ObjectType_Data, collector)
	collectObjects(ctx, &tombstones, nil, nil, data, ckputil.ObjectType_Tombstone, collector)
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
		objectBat, _, err := ioutil.LoadOneBlock(
			ctx,
			fs,
			obj.stats.ObjectLocation(),
			objectio.SchemaData,
		)
		if err != nil {
			return err
		}
		// 0 is table id
		// 1 is table name
		// 11 is account id
		// len(objectBat.Vecs)-1 is commit ts
		tids := vector.MustFixedColWithTypeCheck[uint64](objectBat.Vecs[0])
		nameVarlena := vector.MustFixedColWithTypeCheck[types.Varlena](objectBat.Vecs[1])
		nameArea := objectBat.Vecs[1].GetArea()
		dbVarlena := vector.MustFixedColWithTypeCheck[types.Varlena](objectBat.Vecs[2])
		dbArea := objectBat.Vecs[2].GetArea()
		dbs := vector.MustFixedColWithTypeCheck[uint64](objectBat.Vecs[3])
		accounts := vector.MustFixedColWithTypeCheck[uint32](objectBat.Vecs[11])
		creates := vector.MustFixedColWithTypeCheck[types.TS](objectBat.Vecs[len(objectBat.Vecs)-1])
		for i := 0; i < len(tids); i++ {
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
			tInfo = &tableInfo{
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

		commitTSs := vector.MustFixedColWithTypeCheck[types.TS](objectBat.Vecs[len(objectBat.Vecs)-1])
		rowIDs := vector.MustFixedColWithTypeCheck[types.Rowid](objectBat.Vecs[0])
		for i := 0; i < len(commitTSs); i++ {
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
) {
	data.ForEachRow(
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
	collectObjects(
		ctx,
		&sm.objects,
		&sm.pitr.objects,
		&sm.iscp.objects,
		data,
		ckputil.ObjectType_Data,
		collector,
	)
	collectObjects(
		ctx,
		&sm.tombstones,
		&sm.pitr.tombstones,
		&sm.iscp.tombstones,
		data,
		ckputil.ObjectType_Tombstone,
		collector,
	)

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

func (sm *SnapshotMeta) SaveMeta(name string, fs fileservice.FileService) (uint32, error) {
	if len(sm.objects) == 0 && len(sm.pitr.objects) == 0 && len(sm.iscp.objects) == 0 {
		return 0, nil
	}
	bat := containers.NewBatch()
	deltaBat := containers.NewBatch()
	for i, attr := range objectInfoSchemaAttr {
		bat.AddVector(attr, containers.MakeVector(objectInfoSchemaTypes[i], common.DebugAllocator))
		deltaBat.AddVector(attr, containers.MakeVector(objectInfoSchemaTypes[i], common.DebugAllocator))
	}
	appendBatForMap := func(
		bat *containers.Batch,
		tid uint64,
		objectMap map[objectio.Segmentid]*objectInfo) {
		for _, entry := range objectMap {
			vector.AppendBytes(
				bat.GetVectorByName(catalog.ObjectAttr_ObjectStats).GetDownstreamVector(),
				entry.stats[:], false, common.DebugAllocator)
			vector.AppendFixed[types.TS](
				bat.GetVectorByName(catalog.EntryNode_CreateAt).GetDownstreamVector(),
				entry.createAt, false, common.DebugAllocator)
			vector.AppendFixed[types.TS](
				bat.GetVectorByName(catalog.EntryNode_DeleteAt).GetDownstreamVector(),
				entry.deleteAt, false, common.DebugAllocator)
			vector.AppendFixed[uint64](
				bat.GetVectorByName(SnapshotAttr_TID).GetDownstreamVector(),
				tid, false, common.DebugAllocator)
		}
	}
	appendBat := func(
		bat *containers.Batch,
		objects map[uint64]map[objectio.Segmentid]*objectInfo) {
		for tid, objectMap := range objects {
			appendBatForMap(bat, tid, objectMap)
		}
	}
	appendSpecialObjects := func(
		bat *containers.Batch,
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
	if _, err = writer.WriteWithoutSeqnum(containers.ToCNBatch(bat)); err != nil {
		return 0, err
	}
	if deltaBat.Length() > 0 {
		if _, err = writer.WriteWithoutSeqnum(containers.ToCNBatch(deltaBat)); err != nil {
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
	bat := containers.NewBatch()
	snapTableBat := containers.NewBatch()
	pitrTableBat := containers.NewBatch()
	iscpTableBat := containers.NewBatch()
	for i, attr := range tableInfoSchemaAttr {
		bat.AddVector(attr, containers.MakeVector(tableInfoSchemaTypes[i], common.DebugAllocator))
		snapTableBat.AddVector(attr, containers.MakeVector(tableInfoSchemaTypes[i], common.DebugAllocator))
		pitrTableBat.AddVector(attr, containers.MakeVector(tableInfoSchemaTypes[i], common.DebugAllocator))
		iscpTableBat.AddVector(attr, containers.MakeVector(tableInfoSchemaTypes[i], common.DebugAllocator))
	}
	appendBat := func(bat *containers.Batch, table *tableInfo) {
		vector.AppendFixed[uint32](
			bat.GetVectorByName(catalog2.SystemColAttr_AccID).GetDownstreamVector(),
			table.accountID, false, common.DebugAllocator)
		vector.AppendFixed[uint64](
			bat.GetVectorByName(catalog2.SystemRelAttr_DBID).GetDownstreamVector(),
			table.dbID, false, common.DebugAllocator)
		vector.AppendFixed[uint64](
			bat.GetVectorByName(SnapshotAttr_TID).GetDownstreamVector(),
			table.tid, false, common.DebugAllocator)
		vector.AppendFixed[types.TS](
			bat.GetVectorByName(catalog2.SystemRelAttr_CreateAt).GetDownstreamVector(),
			table.createAt, false, common.DebugAllocator)
		vector.AppendFixed[types.TS](
			bat.GetVectorByName(catalog.EntryNode_DeleteAt).GetDownstreamVector(),
			table.deleteAt, false, common.DebugAllocator)
		vector.AppendBytes(bat.GetVectorByName(MoTablesPK).GetDownstreamVector(),
			[]byte(table.pk), false, common.DebugAllocator)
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

	aObjDelTsBat := containers.NewBatch()
	for i, attr := range aObjectDelSchemaAttr {
		aObjDelTsBat.AddVector(attr, containers.MakeVector(aObjectDelSchemaTypes[i], common.DebugAllocator))
	}

	for ts := range sm.aobjDelTsMap {
		vector.AppendFixed[types.TS](
			aObjDelTsBat.GetVectorByName(catalog.EntryNode_DeleteAt).GetDownstreamVector(),
			ts, false, common.DebugAllocator)
	}
	defer aObjDelTsBat.Close()

	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, fs)
	if err != nil {
		return 0, err
	}
	if _, err = writer.WriteWithoutSeqnum(containers.ToCNBatch(bat)); err != nil {
		return 0, err
	}
	if _, err = writer.WriteWithoutSeqnum(containers.ToCNBatch(snapTableBat)); err != nil {
		return 0, err
	}

	if _, err = writer.WriteWithoutSeqnum(containers.ToCNBatch(aObjDelTsBat)); err != nil {
		return 0, err
	}

	if _, err = writer.WriteWithoutSeqnum(containers.ToCNBatch(pitrTableBat)); err != nil {
		return 0, err
	}

	if _, err = writer.WriteWithoutSeqnum(containers.ToCNBatch(iscpTableBat)); err != nil {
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

func (sm *SnapshotMeta) Rebuild(
	ins *containers.Batch,
	objects *map[uint64]map[objectio.Segmentid]*objectInfo,
	objects2 *map[objectio.Segmentid]*objectInfo,
	objects3 *map[objectio.Segmentid]*objectInfo,
) {
	sm.Lock()
	defer sm.Unlock()
	insCreateTSs := vector.MustFixedColWithTypeCheck[types.TS](ins.GetVectorByName(catalog.EntryNode_CreateAt).GetDownstreamVector())
	insTides := vector.MustFixedColWithTypeCheck[uint64](ins.GetVectorByName(SnapshotAttr_TID).GetDownstreamVector())
	for i := 0; i < ins.Length(); i++ {
		var objectStats objectio.ObjectStats
		buf := ins.GetVectorByName(catalog.ObjectAttr_ObjectStats).Get(i).([]byte)
		objectStats.UnMarshal(buf)
		createTS := insCreateTSs[i]
		tid := insTides[i]
		if tid == sm.pitr.tid {
			if (*objects2)[objectStats.ObjectName().SegmentId()] == nil {
				(*objects2)[objectStats.ObjectName().SegmentId()] = &objectInfo{
					stats:    objectStats,
					createAt: createTS,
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
	bs, err := reader.LoadAllBlocks(ctx, common.DebugAllocator)
	if err != nil {
		return err
	}
	idxes := make([]uint16, len(objectInfoSchemaAttr))
	for i := range objectInfoSchemaAttr {
		idxes[i] = uint16(i)
	}
	mobat, release, err := reader.LoadColumns(ctx, idxes, nil, bs[0].GetID(), common.DebugAllocator)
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
	sm.Rebuild(bat, &sm.objects, &sm.pitr.objects, &sm.iscp.objects)

	if len(bs) == 1 {
		return nil
	}

	idxes = make([]uint16, len(objectInfoSchemaAttr))
	for i := range objectInfoSchemaAttr {
		idxes[i] = uint16(i)
	}
	moDeltaBat, releaseDelta, err := reader.LoadColumns(ctx, idxes, nil, bs[1].GetID(), common.DebugAllocator)
	if err != nil {
		return err
	}
	defer releaseDelta()
	deltaBat := containers.NewBatch()
	defer deltaBat.Close()
	for i := range objectInfoSchemaAttr {
		pkgVec := moDeltaBat.Vecs[i]
		var vec containers.Vector
		if pkgVec.Length() == 0 {
			vec = containers.MakeVector(objectInfoSchemaTypes[i], common.DebugAllocator)
		} else {
			vec = containers.ToTNVector(pkgVec, common.DebugAllocator)
		}
		deltaBat.AddVector(objectInfoSchemaAttr[i], vec)
	}
	sm.Rebuild(deltaBat, &sm.tombstones, &sm.pitr.tombstones, &sm.pitr.tombstones)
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
