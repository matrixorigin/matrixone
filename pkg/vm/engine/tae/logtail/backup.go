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
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/blockio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/mergesort"
	"go.uber.org/zap"
)

type objData struct {
	stats      *objectio.ObjectStats
	data       []*batch.Batch
	sortKey    uint16
	ckpRow     int
	tid        uint64
	appendable bool
	dataType   objectio.DataMetaType
}

type BackupDeltaLocDataSource struct {
	ctx        context.Context
	fs         fileservice.FileService
	ts         types.TS
	ds         map[string]*objData
	tombstones []objectio.ObjectStats
	needShrink bool
}

func loadSpecialColumnLayout(
	ctx context.Context,
	fs fileservice.FileService,
	location objectio.Location,
) (objectio.SpecialColumnLayout, error) {
	_, layout, err := loadBlockColumnLayout(ctx, fs, location)
	return layout, err
}

func loadBlockColumnLayout(
	ctx context.Context,
	fs fileservice.FileService,
	location objectio.Location,
) ([]uint16, objectio.SpecialColumnLayout, error) {
	objectMeta, err := objectio.FastLoadObjectMeta(ctx, &location, false, fs)
	if err != nil {
		return nil, objectio.SpecialColumnLayout{}, err
	}
	blockMeta := objectMeta.MustDataMeta().GetBlockMeta(uint32(location.ID()))
	return objectio.PersistedColumnSeqnums(blockMeta), objectio.ResolveSpecialColumnLayout(blockMeta), nil
}

func visibleAppendableRows(
	ctx context.Context,
	bat *batch.Batch,
	layout objectio.SpecialColumnLayout,
	ts *types.TS,
	visible *bitmap.Bitmap,
) error {
	commitPos, err := validateBackupTombstoneBatch(ctx, bat, layout)
	if err != nil {
		return err
	}
	commitVec := bat.Vecs[commitPos]
	commitTSs, err := ioutil.ValidateTombstoneCommitTSColumn(
		bat.Vecs[objectio.TombstoneAttr_Rowid_Idx].Length(),
		commitVec,
	)
	if err != nil {
		return moerr.NewInternalErrorf(
			ctx,
			"appendable tombstone has invalid commit timestamp column: %v",
			err,
		)
	}
	var abortVec *vector.Vector
	if abortPos, ok := layout.Resolve(objectio.SEQNUM_ABORT); ok && int(abortPos) < len(bat.Vecs) {
		abortVec = bat.Vecs[abortPos]
	}
	rowCount := bat.Vecs[objectio.TombstoneAttr_Rowid_Idx].Length()
	if err = visible.InitWithSize(int64(rowCount), engine.DebugAllocator); err != nil {
		return err
	}
	for row := range rowCount {
		commitTS := commitTSs.At(row)
		if commitVec.IsNull(uint64(row)) {
			return moerr.NewInternalErrorf(ctx, "appendable tombstone commit timestamp row %d is null", row)
		}
		if abortVec != nil {
			if abortVec.IsNull(uint64(row)) {
				return moerr.NewInternalErrorf(ctx, "appendable tombstone abort row %d is null", row)
			}
			if vector.GetFixedAtNoTypeCheck[bool](abortVec, row) {
				continue
			}
		}
		if ts != nil && commitTS.GT(ts) {
			continue
		}
		visible.Add(uint64(row))
	}
	return nil
}

// removeRowRange removes rows [start, end) of bat.
func removeRowRange(bat *batch.Batch, start, end int) error {
	var rows bitmap.Bitmap
	rows.Init(engine.DebugAllocator)
	defer rows.Free()
	if err := rows.InitWithSize(int64(end), engine.DebugAllocator); err != nil {
		return err
	}
	rows.AddRange(uint64(start), uint64(end))
	return bat.ShrinkByMask(&rows, true, 0, engine.DebugAllocator)
}

func validateBackupTombstoneBatch(
	ctx context.Context,
	bat *batch.Batch,
	layout objectio.SpecialColumnLayout,
) (uint16, error) {
	if bat == nil || len(bat.Vecs) < len(objectio.TombstoneSeqnums_DN_Created) {
		return 0, moerr.NewInternalError(ctx, "appendable tombstone has too few columns")
	}
	if bat.Vecs[objectio.TombstoneAttr_Rowid_Idx] == nil ||
		bat.Vecs[objectio.TombstoneAttr_Rowid_Idx].GetType().Oid != types.T_Rowid {
		return 0, moerr.NewInternalError(ctx, "appendable tombstone has invalid rowid column")
	}
	if bat.Vecs[objectio.TombstoneAttr_PK_Idx] == nil {
		return 0, moerr.NewInternalError(ctx, "appendable tombstone has no primary-key column")
	}

	rows := bat.Vecs[objectio.TombstoneAttr_Rowid_Idx].Length()
	for pos, vec := range bat.Vecs {
		if vec == nil {
			return 0, moerr.NewInternalErrorf(ctx, "appendable tombstone column %d is nil", pos)
		}
		if vec.Length() != rows {
			return 0, moerr.NewInternalErrorf(
				ctx,
				"appendable tombstone column %d has %d rows, expected %d",
				pos,
				vec.Length(),
				rows,
			)
		}
	}

	commitPos, ok := layout.Resolve(objectio.SEQNUM_COMMITTS)
	if !ok || int(commitPos) >= len(bat.Vecs) || int(commitPos) < len(objectio.TombstoneSeqnums_CN_Created) {
		return 0, moerr.NewInternalError(ctx, "appendable tombstone has no commit timestamp")
	}
	commitVec := bat.Vecs[commitPos]
	if commitVec.GetType().Oid != types.T_TS || commitVec.IsConstNull() {
		return 0, moerr.NewInternalError(ctx, "appendable tombstone has invalid commit timestamp column")
	}

	if physicalPos := layout.PhysicalAddr; physicalPos != objectio.InvalidSpecialColumnPosition {
		if int(physicalPos) >= len(bat.Vecs) || bat.Vecs[physicalPos].GetType().Oid != types.T_Rowid {
			return 0, moerr.NewInternalError(ctx, "appendable tombstone has invalid physical rowid column")
		}
	}
	if abortPos, ok := layout.Resolve(objectio.SEQNUM_ABORT); ok {
		if int(abortPos) >= len(bat.Vecs) {
			return 0, moerr.NewInternalError(ctx, "appendable tombstone has invalid abort column")
		}
		abortVec := bat.Vecs[abortPos]
		if abortVec.GetType().Oid != types.T_bool || abortVec.IsConstNull() {
			return 0, moerr.NewInternalError(ctx, "appendable tombstone has invalid abort column")
		}
	}
	return commitPos, nil
}

func NewBackupDeltaLocDataSource(
	ctx context.Context,
	fs fileservice.FileService,
	ts types.TS,
	ds map[string]*objData,
) *BackupDeltaLocDataSource {
	return &BackupDeltaLocDataSource{
		ctx:        ctx,
		fs:         fs,
		ts:         ts,
		ds:         ds,
		needShrink: true,
	}
}

func (d *BackupDeltaLocDataSource) String() string {
	return "BackupDeltaLocDataSource"
}

func (d *BackupDeltaLocDataSource) SetTS(
	ts types.TS,
) {
	d.ts = ts
	if len(d.tombstones) > 0 {
		// Those that were loaded have only the deletes that the old timestamp sees.
		clear(d.ds)
	}
}

func (d *BackupDeltaLocDataSource) Next(
	_ context.Context,
	_ []string,
	_ []types.Type,
	_ []uint16,
	_ int32,
	_ any,
	_ *mpool.MPool,
	_ *batch.Batch,
) (*objectio.BlockInfo, engine.DataState, error) {
	return nil, engine.Persisted, nil
}

// A snapshot scan owns the batches it loaded from object stats. Backup
// rewrites supply their own batches and keep using them after the scan.
func (d *BackupDeltaLocDataSource) Close() {
	if len(d.tombstones) == 0 {
		return
	}
	for key, obj := range d.ds {
		obj.cleanTombstoneBatches()
		delete(d.ds, key)
	}
}

func (o *objData) cleanTombstoneBatches() {
	for _, bat := range o.data {
		bat.Clean(engine.DebugAllocator)
	}
	o.data = nil
}

func (d *BackupDeltaLocDataSource) ApplyTombstones(
	_ context.Context,
	_ *objectio.Blockid,
	_ *bitmap.Bitmap,
	_ engine.TombstoneApplyPolicy,
) error {
	panic("Not Support ApplyTombstones")
}
func (d *BackupDeltaLocDataSource) SetOrderBy(orderby []*plan.OrderBySpec) {
	panic("Not Support order by")
}

func (d *BackupDeltaLocDataSource) GetOrderBy() []*plan.OrderBySpec {
	panic("Not Support order by")
}

func (d *BackupDeltaLocDataSource) SetFilterZM(zm objectio.ZoneMap) {
	panic("Not Support order by")
}

func ForeachTombstoneObject(
	onTombstone func(tombstone *objData) (next bool, err error),
	ds map[string]*objData,
) error {
	for _, d := range ds {
		if d.appendable && d.data[0].Vecs[0].Length() > 0 {
			if next, err := onTombstone(d); !next || err != nil {
				return err
			}
		}
	}
	return nil
}

func buildDS(
	onTombstone func(tombstone objectio.ObjectStats) (next bool, err error),
	ds []objectio.ObjectStats,
) error {
	for _, d := range ds {
		if next, err := onTombstone(d); !next || err != nil {
			return err
		}
	}
	return nil
}

func GetTombstonesByBlockId(
	bid *objectio.Blockid,
	deleteMask *objectio.Bitmap,
	scanOp func(func(tombstone *objData) (bool, error)) error,
	needShrink bool,
) (err error) {

	onTombstone := func(oData *objData) (bool, error) {
		obj := oData.stats
		if !oData.appendable {
			return true, nil
		}
		if !obj.ZMIsEmpty() {
			objZM := obj.SortKeyZoneMap()
			if skip := !objZM.RowidPrefixEq(bid[:]); skip {
				return true, nil
			}
		}

		for idx := 0; idx < int(obj.BlkCnt()); idx++ {
			if idx >= len(oData.data) {
				logutil.Warn("GetTombstonesByBlockId skip tombstone",
					zap.Int("idx", idx),
					zap.Int("len", len(oData.data)),
					zap.Int("blkcnt ", int(obj.BlkCnt())),
					zap.Uint64("tid", oData.tid),
					zap.String("name", obj.ObjectName().String()),
					zap.String("stats", obj.String()))
				return true, nil
			}
			rowids := vector.MustFixedColWithTypeCheck[types.Rowid](oData.data[idx].Vecs[0])
			start, end := ioutil.FindStartEndOfBlockFromSortedRowids(rowids, bid)
			if start == end {
				continue
			}
			for i := start; i < end; i++ {
				row := rowids[i].GetRowOffset()
				deleteMask.Add(uint64(row))
			}

			// Shrink the tombstone batch, Because the rowid in the tombstone is no longer needed after apply,
			// it cannot be written to disk
			if needShrink {
				if err := oData.data[idx].OwnReadOnlyVectors(engine.DebugAllocator); err != nil {
					return false, err
				}
				if err := removeRowRange(oData.data[idx], start, end); err != nil {
					return false, err
				}
			}
		}
		return true, nil
	}

	err = scanOp(onTombstone)
	return err
}

func (d *BackupDeltaLocDataSource) GetTombstones(
	ctx context.Context, bid *objectio.Blockid,
) (deletedRows objectio.Bitmap, err error) {
	// PXU TODO: temp use GetNoReuseBitmap here
	deletedRows = objectio.GetNoReuseBitmap()
	// The visible rows of each appendable tombstone block, reused per block.
	var visible bitmap.Bitmap
	visible.Init(engine.DebugAllocator)
	defer visible.Free()
	if len(d.tombstones) > 0 {
		if err = buildDS(
			func(tombstone objectio.ObjectStats) (ok bool, err error) {
				if !tombstone.ZMIsEmpty() {
					objZM := tombstone.SortKeyZoneMap()
					if skip := !objZM.PrefixEq(bid[:]); skip {
						return true, nil
					}
				}
				name := tombstone.ObjectName()
				if d.ds[name.String()] != nil {
					// It was loaded for another block.
					return true, nil
				}
				logutil.Infof("[GetSnapshot] tombstone object: %v, block count: %d", name.String(), tombstone.BlkCnt())
				data := make([]*batch.Batch, 0, tombstone.BlkCnt())
				defer func() {
					if err != nil {
						(&objData{data: data}).cleanTombstoneBatches()
					}
				}()
				for id := uint32(0); id < tombstone.BlkCnt(); id++ {
					location := tombstone.ObjectLocation()
					location.SetID(uint16(id))
					bat, _, err := ioutil.LoadOneBlock(ctx, d.fs, location, objectio.SchemaData)
					if err != nil {
						return false, err
					}
					if !tombstone.GetCNCreated() {
						layout, err := loadSpecialColumnLayout(ctx, d.fs, location)
						if err != nil {
							bat.Clean(engine.DebugAllocator)
							return false, err
						}
						if err := visibleAppendableRows(ctx, bat, layout, &d.ts, &visible); err != nil {
							bat.Clean(engine.DebugAllocator)
							return false, err
						}
						if visible.Count() != bat.Vecs[0].Length() {
							// The loaded columns reference the cache; shrink owned copies.
							if err := bat.OwnReadOnlyVectors(engine.DebugAllocator); err != nil {
								bat.Clean(engine.DebugAllocator)
								return false, err
							}
							if err := bat.ShrinkByMask(&visible, false, 0, engine.DebugAllocator); err != nil {
								bat.Clean(engine.DebugAllocator)
								return false, err
							}
						}
					}
					data = append(data, bat)
				}
				if len(data) > 0 {
					d.ds[name.String()] = &objData{
						stats:      &tombstone,
						dataType:   objectio.SchemaData,
						sortKey:    uint16(math.MaxUint16),
						data:       data,
						appendable: true,
					}
				}
				return true, nil
			},
			d.tombstones,
		); err != nil {
			deletedRows.Release()
			return
		}
	}
	scanOp := func(onTombstone func(tombstone *objData) (bool, error)) (err error) {
		return ForeachTombstoneObject(onTombstone, d.ds)
	}

	if err = GetTombstonesByBlockId(
		bid,
		&deletedRows,
		scanOp,
		d.needShrink,
	); err != nil {
		deletedRows.Release()
		return
	}
	return
}

func GetCheckpointReader(
	ctx context.Context,
	sid string,
	fs fileservice.FileService,
	location objectio.Location,
	version uint32,
) (*CKPReader, error) {
	select {
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	default:
	}
	reader := NewCKPReader(version, location, engine.CheckpointAllocator, fs)
	if err := reader.ReadMeta(ctx); err != nil {
		return nil, err
	}
	return reader, nil
}

type BackupFiles map[string]*objectio.BackupObject

func (files BackupFiles) Require(loc objectio.Location) {
	name := loc.Name().String()
	if file := files[name]; file != nil {
		file.NeedCopy = true
		return
	}
	files[name] = &objectio.BackupObject{Location: loc, NeedCopy: true}
}

type GCReplayMode uint8

const (
	GCCheckpointOnly GCReplayMode = iota
	GCIncrementalCatalog
	GCCompactedCatalog
)

// VisitGCBackupFiles reports checkpoint and catalog objects that GC replay can
// read after restore. Compact roots need immutable catalog data; later
// incrementals need only appendable catalog objects and checkpoint metadata.
func VisitGCBackupFiles(
	ctx context.Context, fs fileservice.FileService, loc objectio.Location,
	version uint32, mode GCReplayMode, visit func(objectio.Location),
) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if version != CheckpointCurrentVersion {
		return moerr.NewInternalErrorf(
			ctx, "unsupported GC backup checkpoint version %d, want %d", version, CheckpointCurrentVersion,
		)
	}
	visit(loc)
	masked := make(map[objectio.ObjectId]struct {
		location objectio.Location
		deleted  types.TS
	})
	visitCatalogObject := func(stats objectio.ObjectStats, tombstone bool, dropped types.TS) {
		if stats.GetAppendable() {
			visit(stats.ObjectLocation())
			return
		}
		if mode != GCCompactedCatalog {
			return
		}
		if !tombstone {
			visit(stats.ObjectLocation())
			return
		}
		id := *stats.ObjectName().ObjectId()
		entry := masked[id]
		entry.location = stats.ObjectLocation()
		if !dropped.IsEmpty() {
			entry.deleted = dropped
		}
		masked[id] = entry
	}
	meta, release, err := readMetaBatch(ctx, loc, fs)
	if err != nil {
		return err
	}
	defer release()
	for _, stats := range ckputil.ScanObjectStats(meta) {
		if stats.BlkCnt() > 0 {
			visit(stats.ObjectLocation())
		}
	}
	if mode != GCCheckpointOnly {
		data := ckputil.ExportToTableRangesByFilter(meta, catalog.MO_TABLES_ID, ckputil.ObjectType_Data)
		tombstones := ckputil.ExportToTableRangesByFilter(meta, catalog.MO_TABLES_ID, ckputil.ObjectType_Tombstone)
		collect := func(_ context.Context, _ fileservice.FileService, obj objectio.ObjectEntry, tombstone bool) error {
			visitCatalogObject(obj.ObjectStats, tombstone, obj.DeleteTime)
			return nil
		}
		if err := consumeCheckpointWithTableID(ctx, collect, data, tombstones, catalog.MO_TABLES_ID, fs); err != nil {
			return err
		}
	}
	for _, entry := range masked {
		if entry.deleted.IsEmpty() {
			visit(entry.location)
		}
	}
	return nil
}

func addObjectToObjectData(
	stats *objectio.ObjectStats,
	isABlk bool,
	row int, tid uint64,
	blockType objectio.DataMetaType,
	objectsData *map[string]*objData,
) {
	name := stats.ObjectName().String()
	if (*objectsData)[name] != nil {
		panic("object already exists")
	}
	object := &objData{
		stats:      stats,
		appendable: isABlk,
		tid:        tid,
		dataType:   blockType,
		sortKey:    uint16(math.MaxUint16),
	}
	(*objectsData)[name] = object
	(*objectsData)[name].ckpRow = row
}

func trimTombstoneData(
	ctx context.Context,
	fs fileservice.FileService,
	ts types.TS,
	objectsData *map[string]*objData,
) error {
	for name := range *objectsData {
		if !(*objectsData)[name].appendable {
			continue
		}
		if (*objectsData)[name].dataType != objectio.SchemaTombstone {
			panic("Invalid data type")
		}
		location := (*objectsData)[name].stats.ObjectLocation()
		var bat *batch.Batch
		var err error
		var sortKey uint16
		// As long as there is an aBlk to be deleted, isCkpChange must be set to true.
		location.SetID(uint16(0))
		bat, sortKey, err = ioutil.LoadOneBlock(ctx, fs, location, objectio.SchemaData)
		if err != nil {
			return err
		}
		layout, err := loadSpecialColumnLayout(ctx, fs, location)
		if err != nil {
			bat.Clean(engine.DebugAllocator)
			return err
		}
		var visible bitmap.Bitmap
		visible.Init(engine.DebugAllocator)
		err = visibleAppendableRows(ctx, bat, layout, &ts, &visible)
		if err != nil {
			visible.Free()
			bat.Clean(engine.DebugAllocator)
			return err
		}
		if visible.Count() != bat.Vecs[0].Length() {
			// The loaded columns reference the cache; shrink owned copies.
			if err := bat.OwnReadOnlyVectors(engine.DebugAllocator); err != nil {
				visible.Free()
				bat.Clean(engine.DebugAllocator)
				return err
			}
			if err := bat.ShrinkByMask(&visible, false, 0, engine.DebugAllocator); err != nil {
				visible.Free()
				bat.Clean(engine.DebugAllocator)
				return err
			}
		}
		visible.Free()
		canonical, err := canonicalizeBackupTombstone(ctx, bat, layout)
		if err != nil {
			bat.Clean(engine.DebugAllocator)
			return err
		}
		bat = canonical
		(*objectsData)[name].sortKey = sortKey
		(*objectsData)[name].data = make([]*batch.Batch, 0)
		(*objectsData)[name].data = append((*objectsData)[name].data, bat)
	}
	return nil
}

// canonicalizeBackupTombstone converts an appendable tombstone batch to the
// non-appendable TN tombstone layout written into a backup. visibleAppendableRows
// has already removed aborted rows and rows newer than the backup timestamp, so
// physical row addresses and the abort column are no longer needed. The commit
// timestamp must remain because restored TN tombstones use it for visibility.
func canonicalizeBackupTombstone(
	ctx context.Context,
	data *batch.Batch,
	layout objectio.SpecialColumnLayout,
) (*batch.Batch, error) {
	commitPos, err := validateBackupTombstoneBatch(ctx, data, layout)
	if err != nil {
		return nil, err
	}
	result := batch.NewWithSize(len(objectio.TombstoneSeqnums_DN_Created))
	result.Vecs[objectio.TombstoneAttr_Rowid_Idx] = data.Vecs[objectio.TombstoneAttr_Rowid_Idx]
	result.Vecs[objectio.TombstoneAttr_PK_Idx] = data.Vecs[objectio.TombstoneAttr_PK_Idx]
	result.Vecs[objectio.TombstoneAttr_NA_CommitTs_Idx] = data.Vecs[commitPos]

	for pos, vec := range data.Vecs {
		if pos == objectio.TombstoneAttr_Rowid_Idx ||
			pos == objectio.TombstoneAttr_PK_Idx ||
			pos == int(commitPos) {
			continue
		}
		vec.Free(engine.DebugAllocator)
	}
	data.Vecs = nil
	data.SetRowCount(0)
	return formatData(result), nil
}

func appendValToBatch(
	account uint32,
	db, tbl uint64,
	objType int8,
	id objectio.ObjectStats,
	create, delete types.TS,
	encoder *types.Packer,
	dst *batch.Batch,
	mp *mpool.MPool,
) (err error) {
	if err = vector.AppendFixed(
		dst.Vecs[ckputil.TableObjectsAttr_Accout_Idx], account, false, mp,
	); err != nil {
		return
	}
	if err = vector.AppendFixed(
		dst.Vecs[ckputil.TableObjectsAttr_DB_Idx], db, false, mp,
	); err != nil {
		return
	}
	if err = vector.AppendFixed(
		dst.Vecs[ckputil.TableObjectsAttr_Table_Idx], tbl, false, mp,
	); err != nil {
		return
	}
	if err = vector.AppendBytes(
		dst.Vecs[ckputil.TableObjectsAttr_ID_Idx], id[:], false, mp,
	); err != nil {
		return
	}
	if err = vector.AppendFixed(
		dst.Vecs[ckputil.TableObjectsAttr_ObjectType_Idx], objType, false, mp,
	); err != nil {
		return
	}
	encoder.Reset()
	ckputil.EncodeCluser(encoder, tbl, objType, id.ObjectName().ObjectId(), delete.IsEmpty())
	if err = vector.AppendBytes(
		dst.Vecs[ckputil.TableObjectsAttr_Cluster_Idx], encoder.Bytes(), false, mp,
	); err != nil {
		return
	}
	if err = vector.AppendFixed(
		dst.Vecs[ckputil.TableObjectsAttr_CreateTS_Idx], create, false, mp,
	); err != nil {
		return
	}
	if err = vector.AppendFixed(
		dst.Vecs[ckputil.TableObjectsAttr_DeleteTS_Idx], delete, false, mp,
	); err != nil {
		return
	}
	dst.SetRowCount(dst.Vecs[0].Length())
	return
}

// Need to format the loaded batch, otherwise panic may occur when WriteBatch.
func formatData(data *batch.Batch) *batch.Batch {
	if data.Vecs[0].Length() > 0 {
		tmp := batch.NewBatchWithDeletesOf(data)
		data = tmp.AsBatch()
	}
	return data
}

func LoadCheckpointEntriesFromKey(
	ctx context.Context,
	sid string,
	fs fileservice.FileService,
	location objectio.Location,
	version uint32,
	softDeletes *map[string]bool,
	baseTS *types.TS,
) ([]*objectio.BackupObject, *CKPReader, error) {
	locations := make([]*objectio.BackupObject, 0)
	ckpReader, err := GetCheckpointReader(ctx, sid, fs, location, version)
	if err != nil {
		return nil, nil, err
	}

	locations = append(locations, &objectio.BackupObject{
		Location: location,
		NeedCopy: true,
	})

	for _, location = range ckpReader.GetLocations() {
		locations = append(locations, &objectio.BackupObject{
			Location: location,
			NeedCopy: true,
		})
	}

	if err = ckpReader.ForEachRow(
		ctx,
		func(
			account uint32,
			dbid, tid uint64,
			objectType int8,
			objectStats objectio.ObjectStats,
			createAt, deletedAt types.TS,
			rowID types.Rowid,
		) error {
			isAblk := objectStats.GetAppendable()
			if objectStats.Extent().End() == 0 {
				// tn obj is in the batch too
				return nil
			}

			if deletedAt.IsEmpty() && isAblk {
				// no flush, no need to copy
				return nil
			}

			bo := &objectio.BackupObject{
				Location: objectStats.ObjectLocation(),
				CrateTS:  createAt,
				DropTS:   deletedAt,
			}
			// Deleting an immutable object changes its visibility, not its file.
			// Reuse older files from the backup chain even when a later checkpoint
			// records their deletion; GC may already have removed the source.
			// Appendable objects can be persisted after creation, so retain the
			// flush/drop timestamp check for them.
			bo.NeedCopy = baseTS.IsEmpty() || createAt.GE(baseTS) ||
				(isAblk && !deletedAt.IsEmpty() && deletedAt.GE(baseTS))
			locations = append(locations, bo)
			if !deletedAt.IsEmpty() {
				if softDeletes != nil {
					if !(*softDeletes)[objectStats.ObjectName().String()] {
						(*softDeletes)[objectStats.ObjectName().String()] = true
					}
				}
			}
			return nil
		},
	); err != nil {
		return nil, nil, err
	}
	return locations, ckpReader, nil
}

func ReWriteCheckpointAndBlockFromKey(
	ctx context.Context,
	sid string,
	fs, dstFs fileservice.FileService,
	loc objectio.Location,
	lastCkpData *CKPReader,
	version uint32, ts types.TS,
) (location, checkpointLocation objectio.Location, files []string, err error) {
	logutil.Info("[Start]", zap.String("operation", "ReWrite Checkpoint"),
		zap.Any("operand", loc.String()),
		zap.Any("operand", ts.ToString()))
	phaseNumber := 0
	defer func() {
		if err != nil {
			logutil.Error("[DoneWithErr]", zap.String("operation", "ReWrite Checkpoint"),
				zap.Any("error", err),
				zap.Any("phase", phaseNumber),
			)
		}
	}()
	objectsData := make(map[string]*objData, 0)
	tombstonesData := make(map[string]*objData, 0)
	// tombstonesData2 is the tombstone recorded in the last checkpoint,
	// only used when cutting aobject, and does not need to modify itself
	tombstonesData2 := make(map[string]*objData, 0)

	defer func() {
		released := make(map[*objData]struct{})
		cleanup := func(data map[string]*objData) {
			for _, objectData := range data {
				if objectData == nil || objectData.data == nil {
					continue
				}
				if _, ok := released[objectData]; ok {
					continue
				}
				released[objectData] = struct{}{}
				for _, bat := range objectData.data {
					if bat != nil {
						bat.Clean(engine.DebugAllocator)
					}
				}
				objectData.data = nil
			}
		}
		cleanup(objectsData)
		cleanup(tombstonesData)
		cleanup(tombstonesData2)
	}()
	phaseNumber = 1
	// Load checkpoint
	ckpReader, err := GetCheckpointReader(ctx, sid, fs, loc, version)
	if err != nil {
		return nil, nil, nil, err
	}

	phaseNumber = 2
	// Analyze checkpoint to get the object file
	initData := func(
		od *map[string]*objData,
		objectType int8,
		dataType objectio.DataMetaType,
	) error {
		i := 0
		err := ckpReader.ForEachRow(
			ctx,
			func(
				account uint32,
				dbid, tid uint64,
				objectType2 int8,
				stats objectio.ObjectStats,
				createAt, deleteAt types.TS,
				rowID types.Rowid,
			) error {
				if objectType == objectType2 {
					appendable := stats.GetAppendable()
					commitTS := createAt
					if !deleteAt.IsEmpty() {
						commitTS = deleteAt
					}
					if commitTS.LT(&ts) {
						panic(any(fmt.Sprintf("commitTs less than ts: %v-%v", commitTS.ToString(), ts.ToString())))
					}
					if deleteAt.IsEmpty() {
						i++
						return nil
					}
					if createAt.GE(&ts) {
						panic(any(fmt.Sprintf("createAt equal to ts: %v-%v", createAt.ToString(), ts.ToString())))
					}
					addObjectToObjectData(&stats, appendable, i, tid, dataType, od)
					i++
				}
				return nil
			},
		)
		return err
	}

	initData2 := func(
		od *map[string]*objData,
		objectType int8,
		dataType objectio.DataMetaType,
	) error {
		i := 0
		err := lastCkpData.ForEachRow(
			ctx,
			func(
				account uint32,
				dbid, tid uint64,
				objectType2 int8,
				stats objectio.ObjectStats,
				create, deleteAt types.TS,
				rowID types.Rowid,
			) error {
				if objectType2 == objectType {
					appendable := stats.GetAppendable()
					if deleteAt.IsEmpty() {
						i++
						return nil
					}
					if !appendable {
						i++
						return nil
					}
					addObjectToObjectData(&stats, appendable, i, tid, dataType, od)
					i++
				}
				return nil
			},
		)
		return err
	}

	if err = initData(&objectsData, ckputil.ObjectType_Data, objectio.SchemaData); err != nil {
		return nil, nil, nil, err
	}
	if err = initData(&tombstonesData, ckputil.ObjectType_Tombstone, objectio.SchemaTombstone); err != nil {
		return nil, nil, nil, err
	}
	if err = initData2(&tombstonesData2, ckputil.ObjectType_Tombstone, objectio.SchemaTombstone); err != nil {
		return nil, nil, nil, err
	}

	phaseNumber = 3

	// Trim tombstone files based on timestamp
	err = trimTombstoneData(ctx, fs, ts, &tombstonesData)
	if err != nil {
		return nil, nil, nil, err
	}
	// Trim tombstone files based on timestamp
	err = trimTombstoneData(ctx, fs, ts, &tombstonesData2)
	if err != nil {
		return nil, nil, nil, err
	}

	backupPool := dbutils.MakeDefaultSmallPool("backup-vector-pool")
	defer backupPool.Destory()
	insertObjBatch := make(map[uint64][]*objData)

	phaseNumber = 4

	insertBatchFun := func(
		objsData map[string]*objData,
		initData func(*objData, objectio.ObjectName) (*ioutil.BlockWriter, bool, error),
	) error {
		for _, objectData := range objsData {
			if insertObjBatch[objectData.tid] == nil {
				insertObjBatch[objectData.tid] = make([]*objData, 0)
			}
			if !objectData.appendable {
				insertObjBatch[objectData.tid] = append(insertObjBatch[objectData.tid], objectData)
				continue
			}
			objectName := objectData.stats.ObjectName()
			fileNum := uint16(1000) + objectName.Num()
			segment := objectName.SegmentId()
			name := objectio.BuildObjectName(&segment, fileNum)
			writer, isEmpty, err := initData(objectData, name)
			if err != nil {
				return err
			}
			if isEmpty {
				continue
			}

			// For the aBlock that needs to be retained,
			// the corresponding NBlock is generated and inserted into the corresponding batch.
			if len(objectData.data) > 2 {
				panic(any(fmt.Sprintf("objectData.data length > 2: %v - %d",
					objectData.stats.ObjectLocation().String(), len(objectData.data))))
			}

			if objectData.data[0].Vecs[0].Length() == 0 {
				panic(any(fmt.Sprintf("data rows is 0: %v", objectData.stats.ObjectLocation().String())))
			}

			// Sorting rewrites the columns in place; read-only cache columns
			// are copied into the pool the batch is read and freed with.
			if err = objectData.data[0].OwnReadOnlyVectors(engine.DebugAllocator); err != nil {
				return err
			}
			sortData := batch.NewBatchWithDeletesOf(objectData.data[0])

			if objectData.sortKey != math.MaxUint16 {
				_, err = mergesort.SortBlockColumns(sortData.Vecs, int(objectData.sortKey), backupPool)
				if err != nil {
					return err
				}
			}

			objectData.data[0] = sortData.AsBatch()
			_, err = writer.WriteBatch(objectData.data[0])
			if err != nil {
				return err
			}
			blocks, extent, err := writer.Sync(ctx)
			if err != nil {
				return err
			}
			files = append(files, name.String())
			blockLocation := objectio.BuildLocation(name, extent, blocks[0].GetRows(), blocks[0].GetID())
			ss := writer.GetObjectStats()
			objectData.stats = &ss
			objectio.SetObjectStatsLocation(objectData.stats, blockLocation)
			insertObjBatch[objectData.tid] = append(insertObjBatch[objectData.tid], objectData)
		}
		return nil
	}

	// tombstonesData2 is used to merge the source of ds
	dsTombstone := tombstonesData2
	for key, objectData := range tombstonesData {
		if dsTombstone[key] == nil {
			dsTombstone[key] = objectData
		}
	}
	err = insertBatchFun(
		objectsData,
		func(oData *objData, name objectio.ObjectName) (*ioutil.BlockWriter, bool, error) {
			ds := NewBackupDeltaLocDataSource(ctx, fs, ts, dsTombstone)
			blk := oData.stats.ConstructBlockInfo(uint16(0))
			bat, sortKey, err := blockio.BlockDataReadBackup(ctx, &blk, ds, nil, ts, fs, engine.DebugAllocator)
			if err != nil {
				return nil, true, err
			}
			if len(bat.Vecs) == 0 || bat.Vecs[0].Length() == 0 {
				logutil.Info("[Data Empty] ReWrite Checkpoint",
					zap.String("object", oData.stats.ObjectName().String()),
					zap.Uint64("tid", oData.tid))
				bat.Clean(engine.DebugAllocator)
				return nil, true, nil
			}
			sourceLocation := oData.stats.ObjectLocation()
			persistedSeqnums, rawLayout, err := loadBlockColumnLayout(ctx, fs, sourceLocation)
			if err != nil {
				bat.Clean(engine.DebugAllocator)
				return nil, true, err
			}
			if len(persistedSeqnums) != len(bat.Vecs) {
				bat.Clean(engine.DebugAllocator)
				return nil, true, moerr.NewInternalErrorf(
					ctx,
					"backup data object %s column layout mismatch: metadata has %d columns, batch has %d",
					oData.stats.ObjectName().String(),
					len(persistedSeqnums),
					len(bat.Vecs),
				)
			}
			sourceReader, err := objectio.NewObjectReaderWithStr(
				sourceLocation.Name().String(), fs,
				objectio.WithMetaCachePolicyOption(fileservice.SkipFullFilePreloads|fileservice.ExactRead),
			)
			if err != nil {
				bat.Clean(engine.DebugAllocator)
				return nil, true, err
			}
			sourceHeader, err := sourceReader.ReadHeader(ctx, engine.DebugAllocator)
			if err != nil {
				bat.Clean(engine.DebugAllocator)
				return nil, true, err
			}
			userVecs := make([]*vector.Vector, 0, len(bat.Vecs))
			userSeqnums := make([]uint16, 0, len(bat.Vecs))
			for pos, vec := range bat.Vecs {
				seq := persistedSeqnums[pos]
				if rawLayout.IsSpecial(seq) {
					vec.Free(engine.DebugAllocator)
					continue
				}
				userVecs = append(userVecs, vec)
				userSeqnums = append(userSeqnums, seq)
			}
			bat.Vecs = nil
			bat.SetRowCount(0)
			if len(userVecs) == 0 {
				return nil, true, moerr.NewInternalErrorf(
					ctx,
					"backup data object %s has no user columns after stripping special columns",
					oData.stats.ObjectName().String(),
				)
			}
			result := batch.NewWithSize(len(userVecs))
			copy(result.Vecs, userVecs)
			result.SetRowCount(userVecs[0].Length())

			sortKeyIdx := uint16(math.MaxUint16)
			if sortKey != math.MaxUint16 {
				idx := slices.Index(userSeqnums, sortKey)
				if idx < 0 {
					result.Clean(engine.DebugAllocator)
					return nil, true, moerr.NewInternalErrorf(
						ctx,
						"backup data object %s sort key seqnum %d not found in user columns %v",
						oData.stats.ObjectName().String(),
						sortKey,
						userSeqnums,
					)
				}
				sortKeyIdx = uint16(idx)
			}

			writer, err := ioutil.NewBlockWriterNew(dstFs, name, sourceHeader.SchemaVersion(), userSeqnums, false)
			if err != nil {
				result.Clean(engine.DebugAllocator)
				return nil, true, err
			}
			if sortKeyIdx != math.MaxUint16 {
				writer.SetPrimaryKey(sortKeyIdx)
			}

			result = formatData(result)
			oData.sortKey = sortKeyIdx
			oData.data = []*batch.Batch{result}
			return writer, false, nil
		})

	if err != nil {
		return nil, nil, nil, err
	}

	err = insertBatchFun(
		tombstonesData,
		func(oData *objData, name objectio.ObjectName) (*ioutil.BlockWriter, bool, error) {
			if oData.data[0].Vecs[0].Length() == 0 {
				logutil.Info("[Data Empty] ReWrite Checkpoint",
					zap.String("tombstone", oData.stats.ObjectName().String()),
					zap.Uint64("tid", oData.tid))
				return nil, true, nil
			}
			writer, err := ioutil.NewBlockWriterNew(
				dstFs,
				name,
				0,
				objectio.TombstoneSeqnums_DN_Created,
				true,
			)
			if err != nil {
				return nil, true, err
			}
			writer.SetTombstone()
			writer.SetPrimaryKeyWithType(
				uint16(objectio.TombstonePrimaryKeyIdx),
				index.HBF,
				index.ObjectPrefixFn,
				index.BlockPrefixFn,
			)
			return writer, false, nil
		})

	if err != nil {
		return nil, nil, nil, err
	}

	phaseNumber = 5

	dataSinker := ckputil.NewDataSinker(
		engine.CheckpointAllocator, dstFs, ioutil.WithMemorySizeThreshold(DefaultCheckpointSize))
	transferred := false
	defer func() {
		var cleanupErr error
		if !transferred {
			cleanupErr = deletePersistedCheckpointObjects(ctx, dataSinker)
		}
		closeErr := dataSinker.Close()
		err = errors.Join(err, cleanupErr, closeErr)
	}()
	encoder := types.NewPacker()
	defer encoder.Close()
	if len(insertObjBatch) > 0 {
		objectInfoMeta := ckputil.NewObjectListBatch(ckpReader.mp)
		defer objectInfoMeta.Clean(ckpReader.mp)
		tombstoneInfoMeta := ckputil.NewObjectListBatch(ckpReader.mp)
		defer tombstoneInfoMeta.Clean(ckpReader.mp)
		infoInsert := make(map[int]*objData, 0)
		infoInsertTombstone := make(map[int]*objData, 0)
		for tid := range insertObjBatch {
			for i := range insertObjBatch[tid] {
				obj := insertObjBatch[tid][i]
				if obj.dataType == objectio.SchemaData {
					if infoInsert[obj.ckpRow] != nil {
						panic("should not have info insert")
					}
					infoInsert[obj.ckpRow] = obj
				} else {
					if infoInsertTombstone[obj.ckpRow] != nil {
						panic("should not have info insert")
					}
					infoInsertTombstone[obj.ckpRow] = obj
				}
			}

		}

		initCkpBatch := func(objectType int8, newMeta *batch.Batch, insertObjData map[int]*objData) error {
			i := 0
			err := ckpReader.ForEachRow(
				ctx,
				func(
					account uint32,
					dbid, tid uint64,
					objectType2 int8,
					objectStats objectio.ObjectStats,
					create, delete types.TS,
					rowID types.Rowid,
				) error {
					if objectType2 == objectType {
						if err := appendValToBatch(account, dbid, tid, objectType2, objectStats, create, delete, encoder, newMeta, engine.CheckpointAllocator); err != nil {
							return err
						}
						if insertObjData[i] != nil {
							if !insertObjData[i].appendable {
								row := newMeta.RowCount() - 1
								if err := vector.UpdateFixedAt(newMeta.Vecs[ckputil.TableObjectsAttr_DeleteTS_Idx], row, types.TS{}); err != nil {
									return err
								}
							} else {
								if err := appendValToBatch(account, dbid, tid, objectType2, objectStats, create, delete, encoder, newMeta, engine.CheckpointAllocator); err != nil {
									return err
								}
								row := newMeta.RowCount() - 1
								objectio.WithSorted()(insertObjData[i].stats)
								if err := vector.UpdateAny(
									newMeta.Vecs[ckputil.TableObjectsAttr_ID_Idx], row, insertObjData[i].stats[:], false, engine.CheckpointAllocator,
								); err != nil {
									return err
								}
								if err := vector.UpdateFixedAt(newMeta.Vecs[ckputil.TableObjectsAttr_DeleteTS_Idx], row, types.TS{}); err != nil {
									return err
								}
								_, sarg, _ := fault.TriggerFault("back up UT")
								if sarg == "" {
									if err := vector.UpdateFixedAt(newMeta.Vecs[ckputil.TableObjectsAttr_CreateTS_Idx], row, create); err != nil {
										return err
									}
								}
							}
						}
						i++
					}
					return nil
				},
			)
			return err
		}

		if err = initCkpBatch(ckputil.ObjectType_Data, objectInfoMeta, infoInsert); err != nil {
			return nil, nil, nil, err
		}
		if err = initCkpBatch(ckputil.ObjectType_Tombstone, tombstoneInfoMeta, infoInsertTombstone); err != nil {
			return nil, nil, nil, err
		}
		if err = dataSinker.Write(ctx, objectInfoMeta); err != nil {
			return nil, nil, nil, err
		}
		if err = dataSinker.Write(ctx, tombstoneInfoMeta); err != nil {
			return nil, nil, nil, err
		}

	} else {
		dest := ckputil.NewObjectListBatch(ckpReader.mp)
		defer dest.Clean(ckpReader.mp)
		if err = ckpReader.ForEachRow(
			ctx,
			func(
				account uint32,
				dbid, tid uint64,
				objectType int8,
				objectStats objectio.ObjectStats,
				create, delete types.TS,
				rowID types.Rowid,
			) error {
				return appendValToBatch(
					account, dbid, tid, objectType, objectStats, create, delete, encoder, dest, engine.CheckpointAllocator,
				)
			},
		); err != nil {
			return nil, nil, nil, err
		}
		if err = dataSinker.Write(ctx, dest); err != nil {
			return nil, nil, nil, err
		}
	}
	newData := NewCheckpointDataWithSinker(dataSinker, engine.CheckpointAllocator)
	location, checkpointFiles, err := newData.Sync(
		ctx, dstFs,
	)
	if err != nil {
		return nil, nil, nil, err
	}
	logutil.Info("[Done]",
		zap.Any("checkpoint", location.String()),
		zap.String("operation", "ReWrite Checkpoint"),
		zap.Any("new object", checkpointFiles))
	files = append(files, checkpointFiles...)
	files = append(files, location.Name().String())
	transferred = true
	return location, location, files, nil
}
