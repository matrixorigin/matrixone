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

package ioutil

import (
	"context"
	"math"
	"sort"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

func ListTSRangeFiles(
	ctx context.Context,
	dir string,
	fs fileservice.FileService,
) (files []TSRangeFile, err error) {
	var (
		entries []fileservice.DirEntry
	)
	if entries, err = fileservice.SortedList(
		fs.List(ctx, dir),
	); err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.IsDir {
			if file := DecodeTSRangeFile(entry.Name); file.IsValid() {
				files = append(files, file)
			}
		}
	}
	return
}

func ListTSRangeFilesInGCDir(
	ctx context.Context,
	fs fileservice.FileService,
) (files []TSRangeFile, err error) {
	var (
		entries []fileservice.DirEntry
	)
	if entries, err = fileservice.SortedList(
		fs.List(ctx, GetGCDir()),
	); err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.IsDir {
			if file := DecodeTSRangeFile(entry.Name); file.IsValid() {
				files = append(files, file)
			}
		}
	}
	return
}

func IsRowDeleted(
	ctx context.Context,
	ts *types.TS,
	row *types.Rowid,
	getTombstoneFileFn func() (*objectio.ObjectStats, error),
	fs fileservice.FileService,
) (bool, error) {
	var isDeleted bool
	loadedBlkCnt := 0
	onBlockSelectedFn := func(tombstoneObject *objectio.ObjectStats, pos int) (bool, error) {
		if isDeleted {
			return false, nil
		}
		var err error
		var location objectio.ObjectLocation
		tombstoneObject.BlockLocationTo(uint16(pos), objectio.BlockMaxRows, location[:])
		deleted, err := IsRowDeletedByLocation(
			ctx, ts, row, location[:], fs, tombstoneObject.GetCNCreated(),
		)
		if err != nil {
			return false, err
		}
		loadedBlkCnt++
		// if deleted, stop searching
		if deleted {
			isDeleted = true
			return false, nil
		}
		return true, nil
	}

	tombstoneObjectCnt, skipObjectCnt, totalBlkCnt, err := CheckTombstoneFile(
		ctx, row[:], getTombstoneFileFn, onBlockSelectedFn, fs,
	)
	if err != nil {
		return false, err
	}

	v2.TxnReaderEachBLKLoadedTombstoneHistogram.Observe(float64(loadedBlkCnt))
	v2.TxnReaderScannedTotalTombstoneHistogram.Observe(float64(tombstoneObjectCnt))
	if tombstoneObjectCnt > 0 {
		v2.TxnReaderTombstoneZMSelectivityHistogram.Observe(float64(skipObjectCnt) / float64(tombstoneObjectCnt))
	}
	if totalBlkCnt > 0 {
		v2.TxnReaderTombstoneBLSelectivityHistogram.Observe(float64(loadedBlkCnt) / float64(totalBlkCnt))
	}

	return isDeleted, nil
}

func GetTombstonesByBlockId(
	ctx context.Context,
	ts *types.TS,
	blockId *objectio.Blockid,
	getTombstoneFileFn func() (*objectio.ObjectStats, error),
	deletedMask *objectio.Bitmap,
	fs fileservice.FileService,
) (err error) {
	loadedBlkCnt := 0
	onBlockSelectedFn := func(tombstoneObject *objectio.ObjectStats, pos int) (bool, error) {
		var (
			err2     error
			mask     objectio.Bitmap
			location objectio.ObjectLocation
		)
		tombstoneObject.BlockLocationTo(uint16(pos), objectio.BlockMaxRows, location[:])
		if mask, err2 = FillBlockDeleteMask(
			ctx, ts, blockId, location[:], fs, tombstoneObject.GetCNCreated(),
		); err2 != nil {
			return false, err2
		} else {
			deletedMask.Or(mask)
		}
		loadedBlkCnt++
		mask.Release()
		return true, nil
	}

	var (
		tombstoneObjectCnt int
		skipObjectCnt      int
		totalBlkCnt        int
	)

	if tombstoneObjectCnt, skipObjectCnt, totalBlkCnt, err = CheckTombstoneFile(
		ctx, blockId[:], getTombstoneFileFn, onBlockSelectedFn, fs,
	); err != nil {
		return
	}

	if loadedBlkCnt > 0 {
		v2.TxnReaderEachBLKLoadedTombstoneHistogram.Observe(float64(loadedBlkCnt))
	}

	if tombstoneObjectCnt > 0 {
		v2.TxnReaderScannedTotalTombstoneHistogram.Observe(float64(tombstoneObjectCnt))
	}

	if tombstoneObjectCnt > 0 && skipObjectCnt > 0 {
		v2.TxnReaderTombstoneZMSelectivityHistogram.Observe(float64(skipObjectCnt) / float64(tombstoneObjectCnt))
	}
	if totalBlkCnt > 0 && loadedBlkCnt > 0 {
		v2.TxnReaderTombstoneBLSelectivityHistogram.Observe(float64(loadedBlkCnt) / float64(totalBlkCnt))
	}

	return
}

// FindTombstonesOfObject returns the positions in tombstoneObjects that may
// hold tombstones of objectId, as a bitmap allocated from mp that the caller
// frees.
func FindTombstonesOfObject(
	ctx context.Context,
	objectId *objectio.ObjectId,
	tombstoneObjects []objectio.ObjectStats,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (sels bitmap.Bitmap, err error) {
	return findTombstoneOfXXX(ctx, objectId[:], tombstoneObjects, fs, mp)
}

func findTombstoneOfXXX(
	ctx context.Context,
	pattern []byte,
	tombstoneObjects []objectio.ObjectStats,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (sels bitmap.Bitmap, err error) {
	if err = sels.InitWithSize(int64(len(tombstoneObjects)), mp); err != nil {
		return
	}
	defer func() {
		if err != nil {
			sels.Free()
		}
	}()
	var curr int
	getTombstoneFile := func() (*objectio.ObjectStats, error) {
		if curr >= len(tombstoneObjects) {
			return nil, nil
		}
		i := curr
		curr++
		return &tombstoneObjects[i], nil
	}
	onBlockSelectedFn := func(tombstoneObject *objectio.ObjectStats, pos int) (bool, error) {
		sels.Add(uint64(curr - 1))
		return false, nil
	}
	_, _, _, err = CheckTombstoneFile(
		ctx, pattern, getTombstoneFile, onBlockSelectedFn, fs,
	)
	return
}

func CheckTombstoneFile(
	ctx context.Context,
	prefixPattern []byte,
	getTombstoneFileFn func() (*objectio.ObjectStats, error),
	onBlockSelectedFn func(*objectio.ObjectStats, int) (bool, error),
	fs fileservice.FileService,
) (
	tombstoneObjectCnt int,
	skipObjectCnt int,
	totalBlkCnt int,
	err error,
) {
	if getTombstoneFileFn == nil {
		return
	}
	var tombstoneObject *objectio.ObjectStats
	for tombstoneObject, err = getTombstoneFileFn(); err == nil && tombstoneObject != nil; tombstoneObject, err = getTombstoneFileFn() {
		tombstoneObjectCnt++
		tombstoneZM := tombstoneObject.SortKeyZoneMap()
		if !tombstoneZM.RowidPrefixEq(prefixPattern) {
			skipObjectCnt++
			continue
		}
		var objMeta objectio.ObjectMeta
		location := tombstoneObject.ObjectLocation()

		if objMeta, err = objectio.FastLoadObjectMeta(
			ctx, &location, false, fs,
		); err != nil {
			return
		}
		dataMeta := objMeta.MustDataMeta()

		blkCnt := int(dataMeta.BlockCount())
		totalBlkCnt += blkCnt

		startIdx := sort.Search(blkCnt, func(i int) bool {
			return dataMeta.GetBlockMeta(uint32(i)).MustGetColumn(0).ZoneMap().AnyGEByValue(prefixPattern)
		})

		for pos := startIdx; pos < blkCnt; pos++ {
			blkMeta := dataMeta.GetBlockMeta(uint32(pos))
			columnZoneMap := blkMeta.MustGetColumn(0).ZoneMap()
			// block id is the prefixPattern of the rowid and zonemap is min-max of rowid
			// !PrefixEq means there is no rowid of this block in this zonemap, so skip
			if columnZoneMap.RowidPrefixEq(prefixPattern) {
				var goOn bool
				goOn, err = onBlockSelectedFn(tombstoneObject, pos)
				if err != nil {
					return
				}
				if !goOn {
					break
				}
			} else if columnZoneMap.RowidPrefixGT(prefixPattern) {
				// all zone maps are sorted by the rowid
				// if the block id is less than the prefixPattern of the min rowid, skip the rest blocks
				break
			}
		}
	}
	return
}

// CoarseFilterTombstoneObject It is used to filter out tombstone objects that do not contain any deleted data objects.
// This is a coarse filter using ZM, so false positives may occur
func CoarseFilterTombstoneObject(
	ctx context.Context,
	nextDeletedDataObject func() *objectio.ObjectId,
	tombstoneObjects []objectio.ObjectStats,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (filtered []objectio.ObjectStats, err error) {
	var bm bitmap.Bitmap
	if err = bm.InitWithSize(int64(len(tombstoneObjects)), mp); err != nil {
		return
	}
	defer bm.Free()
	var objid *objectio.ObjectId
	for objid = nextDeletedDataObject(); objid != nil; objid = nextDeletedDataObject() {
		b, err := FindTombstonesOfObject(ctx, objid, tombstoneObjects, fs, mp)
		if err != nil {
			return nil, err
		}
		bm.Or(&b)
		b.Free()
	}
	filtered = make([]objectio.ObjectStats, 0, bm.Count())
	itr := bm.Iterator()
	for itr.HasNext() {
		filtered = append(filtered, tombstoneObjects[itr.Next()])
	}

	return
}

func IsRowDeletedByLocation(
	ctx context.Context,
	snapshotTS *types.TS,
	row *objectio.Rowid,
	location objectio.Location,
	fs fileservice.FileService,
	createdByCN bool,
) (deleted bool, err error) {
	var hidden objectio.HiddenColumnSelection
	if !createdByCN {
		hidden = hidden | objectio.HiddenColumnSelection_CommitTS
	}

	attrs := objectio.GetTombstoneAttrs(hidden)
	var data batch.Batch
	data.InitVectors(len(attrs))
	_, release, err := ReadDeletes(ctx, location, fs, createdByCN, &data, nil)
	if err != nil {
		return
	}
	defer release()
	if data.RowCount() == 0 {
		return
	}
	deletes, err := NewTombstoneLookup(&data, createdByCN)
	if err != nil {
		return false, err
	}
	return deletes.IsDeleted(row, snapshotTS), nil
}

// TombstoneLookup borrows a sorted ReadDeletes batch (without the PK column)
// until the caller releases it. Only CN tombstones omit commit timestamps.
type TombstoneLookup struct {
	rows   []types.Rowid
	commit TombstoneCommitTSColumn
	abort  TombstoneAbortColumn
}

func NewTombstoneLookup(data *batch.Batch, createdByCN bool) (TombstoneLookup, error) {
	t := TombstoneLookup{rows: vector.MustFixedColWithTypeCheck[types.Rowid](data.Vecs[0])}
	if createdByCN {
		return t, nil
	}
	var err error
	t.commit, err = ValidateTombstoneCommitTSColumn(len(t.rows), data.Vecs[1])
	if err != nil {
		return TombstoneLookup{}, err
	}
	t.abort, err = ValidateTombstoneAbortColumn(len(t.rows), data.Vecs[2])
	if err != nil {
		return TombstoneLookup{}, err
	}
	return t, nil
}

// IsDeleted seeks the full RowID. Multiple versions can share that ID,
// so an aborted or future delete cannot rule out a visible one.
func (t *TombstoneLookup) IsDeleted(row *types.Rowid, snapshotTS *types.TS) bool {
	if len(t.rows) == 0 || row.LT(&t.rows[0]) || t.rows[len(t.rows)-1].LT(row) {
		return false
	}
	start := sort.Search(len(t.rows), func(i int) bool { return t.rows[i].GE(row) })
	for i := start; i < len(t.rows) && t.rows[i] == *row; i++ {
		if !t.commit.IsPresent() {
			return true
		}
		if t.abort.IsPresent() && t.abort.IsAborted(i) {
			continue
		}
		ts := t.commit.At(i)
		if ts.LE(snapshotTS) {
			return true
		}
	}
	return false
}

func FillBlockDeleteMask(
	ctx context.Context,
	snapshotTS *types.TS,
	blockId *types.Blockid,
	location objectio.Location,
	fs fileservice.FileService,
	createdByCN bool,
) (deleteMask objectio.Bitmap, err error) {
	if location.IsEmpty() {
		return
	}

	var (
		release func()
		meta    objectio.ObjectDataMeta
		hidden  objectio.HiddenColumnSelection
	)

	if !createdByCN {
		hidden = hidden | objectio.HiddenColumnSelection_CommitTS
	}

	attrs := objectio.GetTombstoneAttrs(hidden)
	var persistedDeletes batch.Batch
	persistedDeletes.InitVectors(len(attrs))

	if meta, release, err = ReadDeletes(
		ctx, location, fs, createdByCN, &persistedDeletes, nil,
	); err != nil {
		return
	}
	defer release()

	if createdByCN {
		deleteMask = EvalDeleteMaskFromCNCreatedTombstones(blockId, persistedDeletes.Vecs[0])
	} else {
		deleteMask, err = EvalDeleteMaskFromDNCreatedTombstones(
			persistedDeletes.Vecs[0],
			persistedDeletes.Vecs[1],
			persistedDeletes.Vecs[2],
			meta.GetBlockMeta(uint32(location.ID())),
			snapshotTS,
			blockId,
		)
	}

	return
}

// ReadDeletes will read the pk column if pk type not nil
func ReadDeletes(
	ctx context.Context,
	deltaLoc objectio.Location,
	fs fileservice.FileService,
	isPersistedByCN bool,
	cacheBat *batch.Batch,
	pkType *types.Type,
) (meta objectio.ObjectDataMeta, release func(), err error) {

	var cols []uint16
	var typs []types.Type

	if isPersistedByCN {
		cols = []uint16{objectio.TombstoneAttr_Rowid_SeqNum}
		typs = []types.Type{objectio.RowidType}
	} else {
		cols = []uint16{
			objectio.TombstoneAttr_Rowid_SeqNum,
			objectio.TombstoneAttr_CommitTs_SeqNum,
			objectio.TombstoneAttr_Abort_SeqNum,
		}
		typs = []types.Type{objectio.RowidType, objectio.TSType, types.T_bool.ToType()}
	}

	if pkType != nil {
		cols = append(cols[:1], append([]uint16{objectio.TombstoneAttr_PK_SeqNum}, cols[1:]...)...)
		typs = append(typs[:1], append([]types.Type{*pkType}, typs[1:]...)...)
	}

	meta, release, err = LoadTombstoneColumns(
		objectio.WithoutColumnReadSpec(ctx), cols, typs, fs, deltaLoc, cacheBat, nil, fileservice.Policy(0),
	)
	if err != nil || isPersistedByCN {
		return
	}
	if len(cacheBat.Vecs) < 3 {
		err = moerr.NewInvalidInputNoCtxf(
			"tombstone column count %d is missing commit-ts or abort metadata",
			len(cacheBat.Vecs),
		)
		if release != nil {
			release()
		}
		release = nil
		return
	}
	rowCount := cacheBat.RowCount()
	commitIdx := len(cacheBat.Vecs) - 2
	if _, err = ValidateTombstoneCommitTSColumn(rowCount, cacheBat.Vecs[commitIdx]); err != nil {
		if physicalCommitTS, ok := resolveLegacyBackupCommitTS(
			meta.GetBlockMeta(uint32(deltaLoc.ID())),
			cacheBat.Vecs[commitIdx],
		); ok {
			release()
			cols[commitIdx] = physicalCommitTS
			meta, release, err = LoadTombstoneColumns(
				objectio.WithoutColumnReadSpec(ctx), cols, typs, fs, deltaLoc, cacheBat, nil, fileservice.Policy(0),
			)
			if err != nil {
				return
			}
			rowCount = cacheBat.RowCount()
			_, err = ValidateTombstoneCommitTSColumn(rowCount, cacheBat.Vecs[commitIdx])
		}
		if err != nil {
			if release != nil {
				release()
			}
			release = nil
			return
		}
	}
	if _, err = ValidateTombstoneAbortColumn(rowCount, cacheBat.Vecs[len(cacheBat.Vecs)-1]); err != nil {
		if release != nil {
			release()
		}
		release = nil
	}
	return
}

// resolveLegacyBackupCommitTS recognizes the exact non-appendable tombstone
// layout produced by the v4.1 Backup rewrite. That rewrite used the generic
// object writer, so [rowid, primary-key, commitTS] was persisted with dense
// seqnums [0, 1, 2] and MaxSeqnum 2 instead of declaring commitTS as a special
// column. The v4.1 reader inferred the trailing column by position, so a
// same-version restore still worked; readers with strict special-column
// resolution need this narrow mapping. Keep the rule local to the non-CN
// tombstone reader, because applying it to the general object reader would
// confuse ordinary TS columns with hidden commit metadata.
func resolveLegacyBackupCommitTS(
	block objectio.BlockObject,
	resolvedCommitTS *vector.Vector,
) (uint16, bool) {
	const legacyCommitTSPosition uint16 = 2
	if resolvedCommitTS == nil || !resolvedCommitTS.IsConstNull() ||
		block.BlockHeader().Appendable() ||
		block.GetColumnCount() != 3 ||
		block.GetMetaColumnCount() != 3 ||
		block.GetMaxSeqnum() != legacyCommitTSPosition ||
		block.ColumnMeta(0).DataType() != uint8(types.T_Rowid) ||
		block.ColumnMeta(1).DataType() == uint8(types.T_any) ||
		block.ColumnMeta(legacyCommitTSPosition).DataType() != uint8(types.T_TS) {
		return 0, false
	}
	if _, ok := objectio.ResolveSpecialColumnLayout(block).Resolve(objectio.SEQNUM_COMMITTS); ok {
		return 0, false
	}
	return legacyCommitTSPosition, true
}

// TombstoneCommitTSColumn is a validated commit timestamp column. At preserves
// Vector's constant-broadcast semantics without exposing its one-value backing
// slice to callers that iterate over the full tombstone row count.
type TombstoneCommitTSColumn struct {
	vec *vector.Vector
}

func (c TombstoneCommitTSColumn) IsPresent() bool {
	return c.vec != nil
}

func (c TombstoneCommitTSColumn) At(row int) types.TS {
	return vector.GetFixedAtNoTypeCheck[types.TS](c.vec, row)
}

// ValidateTombstoneCommitTSColumn validates the commit timestamp column before
// any tombstone consumer accesses it by the rowid count. In particular, a
// synthesized const-null vector has the correct logical length but no fixed
// backing value, while a valid non-null const vector has one value that must be
// broadcast to every logical row.
func ValidateTombstoneCommitTSColumn(
	expectedRows int,
	commitTSVec *vector.Vector,
) (TombstoneCommitTSColumn, error) {
	if expectedRows < 0 {
		return TombstoneCommitTSColumn{}, moerr.NewInvalidInputNoCtxf(
			"negative tombstone row count %d", expectedRows,
		)
	}
	if commitTSVec == nil {
		return TombstoneCommitTSColumn{}, moerr.NewInvalidInputNoCtx("tombstone commit-ts column is missing")
	}
	if commitTSVec.GetType().Oid != types.T_TS {
		return TombstoneCommitTSColumn{}, moerr.NewInvalidInputNoCtxf(
			"tombstone commit-ts column has type %s, expected TS",
			commitTSVec.GetType().String(),
		)
	}
	if commitTSVec.IsConstNull() {
		return TombstoneCommitTSColumn{}, moerr.NewInvalidInputNoCtx("tombstone commit-ts column is unavailable")
	}
	if commitTSVec.Length() != expectedRows {
		return TombstoneCommitTSColumn{}, moerr.NewInvalidInputNoCtxf(
			"tombstone commit-ts column has %d rows, expected %d",
			commitTSVec.Length(), expectedRows,
		)
	}
	if commitTSVec.GetNulls().Any() {
		return TombstoneCommitTSColumn{}, moerr.NewInvalidInputNoCtx("tombstone commit-ts column contains null rows")
	}
	typeSize := int(commitTSVec.GetType().TypeSize())
	backingRows := expectedRows
	if commitTSVec.IsConst() && backingRows > 0 {
		backingRows = 1
	}
	if typeSize <= 0 || backingRows > math.MaxInt/typeSize {
		return TombstoneCommitTSColumn{}, moerr.NewInvalidInputNoCtx("tombstone commit-ts backing size overflows")
	}
	requiredBytes := backingRows * typeSize
	if len(commitTSVec.GetData()) < requiredBytes {
		return TombstoneCommitTSColumn{}, moerr.NewInvalidInputNoCtxf(
			"tombstone commit-ts column has %d backing bytes, needs at least %d",
			len(commitTSVec.GetData()), requiredBytes,
		)
	}
	return TombstoneCommitTSColumn{vec: commitTSVec}, nil
}

// TombstoneAbortColumn is the validated abort metadata for a tombstone block.
// A const-null bool column with the block row count is the explicitly supported
// legacy representation for an object written before abort metadata was
// persisted. The object reader synthesizes this marker when the physical
// column is absent.
type TombstoneAbortColumn struct {
	vec *vector.Vector
}

func (c TombstoneAbortColumn) IsPresent() bool {
	return c.vec != nil
}

func (c TombstoneAbortColumn) IsAborted(row int) bool {
	return vector.GetFixedAtNoTypeCheck[bool](c.vec, row)
}

// ValidateTombstoneAbortColumn validates the abort column against the row
// count shared by all tombstone consumers. Only the reader's const-null
// sentinel is treated as the legacy no-abort representation. All other
// malformed layouts are returned as errors instead of being silently treated
// as live rows.
func ValidateTombstoneAbortColumn(
	expectedRows int,
	abortVec *vector.Vector,
) (TombstoneAbortColumn, error) {
	if abortVec == nil {
		return TombstoneAbortColumn{}, nil
	}
	if abortVec.GetType().Oid != types.T_bool {
		return TombstoneAbortColumn{}, moerr.NewInvalidInputNoCtxf(
			"tombstone abort column has type %s, expected bool",
			abortVec.GetType().String(),
		)
	}
	if abortVec.IsConstNull() {
		if abortVec.Length() == expectedRows {
			return TombstoneAbortColumn{}, nil
		}
		return TombstoneAbortColumn{}, moerr.NewInvalidInputNoCtxf(
			"tombstone abort const-null column has %d rows, expected %d",
			abortVec.Length(), expectedRows,
		)
	}
	if abortVec.Length() == 0 {
		return TombstoneAbortColumn{}, moerr.NewInvalidInputNoCtx("tombstone abort column is empty")
	}
	if abortVec.Length() != expectedRows {
		return TombstoneAbortColumn{}, moerr.NewInvalidInputNoCtxf(
			"tombstone abort column has %d rows, expected %d",
			abortVec.Length(), expectedRows,
		)
	}
	for i := 0; i < expectedRows; i++ {
		if abortVec.IsNull(uint64(i)) {
			return TombstoneAbortColumn{}, moerr.NewInvalidInputNoCtxf("tombstone abort row %d is null", i)
		}
	}
	return TombstoneAbortColumn{vec: abortVec}, nil
}

func EvalDeleteMaskFromDNCreatedTombstones(
	deletedRows *vector.Vector,
	commitTSVec *vector.Vector,
	abortVec *vector.Vector,
	meta objectio.BlockObject,
	ts *types.TS,
	blockid *types.Blockid,
) (rows objectio.Bitmap, err error) {
	if deletedRows == nil {
		return
	}
	rowids := vector.MustFixedColWithTypeCheck[types.Rowid](deletedRows)
	tss, err := ValidateTombstoneCommitTSColumn(len(rowids), commitTSVec)
	if err != nil {
		return objectio.NullBitmap, err
	}
	aborts, err := ValidateTombstoneAbortColumn(len(rowids), abortVec)
	if err != nil {
		return objectio.NullBitmap, err
	}
	start, end := FindStartEndOfBlockFromSortedRowids(rowids, blockid)
	if start >= end {
		return
	}

	noTSCheck := false
	if end-start > 10 && !aborts.IsPresent() {
		// fast path is true if the maxTS is less than the snapshotTS
		// this means that all the rows between start and end are visible
		layout := objectio.ResolveSpecialColumnLayout(meta)
		if idx, ok := layout.Resolve(objectio.SEQNUM_COMMITTS); ok {
			noTSCheck = meta.MustGetColumn(idx).ZoneMap().FastLEValue(ts[:], 0)
		}
	}
	rows = objectio.GetReusableBitmap()
	if noTSCheck {
		for i := end - 1; i >= start; i-- {
			row := rowids[i].GetRowOffset()
			rows.Add(uint64(row))
		}
	} else {
		for i := end - 1; i >= start; i-- {
			commitTS := tss.At(i)
			if (aborts.IsPresent() && aborts.IsAborted(i)) || commitTS.GT(ts) {
				continue
			}
			row := rowids[i].GetRowOffset()
			rows.Add(uint64(row))
		}
	}

	return
}

func EvalDeleteMaskFromCNCreatedTombstones(
	bid *types.Blockid,
	deletedRows *vector.Vector,
) (rows objectio.Bitmap) {
	if deletedRows == nil {
		return
	}
	rowids := vector.MustFixedColWithTypeCheck[types.Rowid](deletedRows)

	start, end := FindStartEndOfBlockFromSortedRowids(rowids, bid)
	if start < end {
		rows = objectio.GetReusableBitmap()
	}
	for i := end - 1; i >= start; i-- {
		row := rowids[i].GetRowOffset()
		rows.Add(uint64(row))
	}
	return
}

func FindStartEndOfBlockFromSortedRowids(rowids []types.Rowid, id *types.Blockid) (start int, end int) {
	lowRowid := objectio.NewRowid(id, 0)
	highRowid := objectio.NewRowid(id, math.MaxUint32)
	i, j := 0, len(rowids)
	for i < j {
		m := (i + j) / 2
		// first value >= lowRowid
		if !rowids[m].LT(&lowRowid) {
			j = m
		} else {
			i = m + 1
		}
	}
	start = i

	i, j = 0, len(rowids)
	for i < j {
		m := (i + j) / 2
		// first value > highRowid
		if highRowid.LT(&rowids[m]) {
			j = m
		} else {
			i = m + 1
		}
	}
	end = i
	return
}
