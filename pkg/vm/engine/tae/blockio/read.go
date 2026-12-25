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

package blockio

import (
	"context"
	"slices"
	"time"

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
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"go.uber.org/zap"
)

// ReadDataByFilter only read block data from storage by filter, don't apply deletes.
// Right now, it cannot support filter by physical address column.
// len(columns) == len(colTypes) >= 1 (supports multiple columns for optimization)
//
// The search result is the bitmap out, which the caller owns: it is
// (re)initialized here over the block's rows, and holds the visible matching
// rows on return. Row-selection bitmaps in this file are private scratch:
// they use mp.Base(), so they are never charged to an output allocation view
// (readerOutputMP), as the row lists they replace were not.
func ReadDataByFilter(
	ctx context.Context,
	tableName string,
	info *objectio.BlockInfo,
	ds engine.DataSource,
	columns []uint16,
	colTypes []types.Type,
	ts types.TS,
	searchFunc objectio.ReadFilterSearchFuncType,
	cachedSearch *objectio.ReadFilterSearch,
	cachedSearchSorted bool,
	cacheBat *batch.Batch,
	out *bitmap.Bitmap,
	mp *mpool.MPool,
	fs fileservice.FileService,
	stats *objectio.IndexReaderTopStats,
	policy fileservice.Policy,
) (err error) {
	if cachedSearch != nil {
		cacheBat.FreeColumns(mp)
		var visibilityTS *types.TS
		if info.IsAppendable() {
			visibilityTS = &ts
		}
		if _, err = ioutil.LoadColumnDataBySearch(
			ctx,
			columns[0],
			colTypes[0],
			fs,
			info.MetaLocation(),
			cachedSearch,
			cachedSearchSorted,
			visibilityTS,
			out,
			mp,
			policy,
		); err != nil {
			return
		}
		if stats != nil {
			stats.StorageFilterInputRows += uint64(info.MetaLocation().Rows())
		}
	} else {
		deleteMask, release, readErr := readBlockData(
			ctx,
			columns,
			colTypes,
			-1,
			info,
			ts,
			policy,
			cacheBat,
			mp,
			fs,
		)
		if readErr != nil {
			return readErr
		}
		defer release()
		defer deleteMask.Release()

		rows := 0
		if len(cacheBat.Vecs) > 0 {
			rows = cacheBat.Vecs[0].Length()
		}
		if stats != nil {
			stats.StorageFilterInputRows += uint64(rows)
		}
		pool := mp.Base()
		if owned := out.MPool(); owned != nil {
			pool = owned // out keeps its pool and words
		}
		if err = out.InitWithSize(int64(rows), pool); err != nil {
			return
		}
		searchFunc(cacheBat.Vecs, out)
		if !deleteMask.IsEmpty() {
			out.AndNot(deleteMask.Bitmap())
		}
	}
	if out.IsEmpty() {
		return
	}
	err = ds.ApplyTombstones(objectio.WithoutColumnReadSpec(ctx), &info.BlockID, out, engine.Policy_CheckAll)
	if err == nil && stats != nil {
		stats.StorageFilterOutputRows += uint64(out.Count())
	}
	return
}

// BlockDataRead only read block data from storage, don't apply deletes.
func BlockDataRead(
	ctx context.Context,
	info *objectio.BlockInfo,
	ds engine.DataSource,
	columns []uint16,
	colTypes []types.Type,
	phyAddrColumnPos int,
	ts timestamp.Timestamp,
	filterSeqnums []uint16,
	filterColTypes []types.Type,
	filter objectio.BlockReadFilter,
	orderByLimit *objectio.IndexReaderTopOp,
	policy fileservice.Policy,
	tableName string,
	bat *batch.Batch,
	cacheBat *batch.Batch,
	mp *mpool.MPool,
	fs fileservice.FileService,
) error {
	return blockDataRead(
		ctx,
		info,
		ds,
		columns,
		colTypes,
		phyAddrColumnPos,
		ts,
		filterSeqnums,
		filterColTypes,
		filter,
		orderByLimit,
		policy,
		tableName,
		bat,
		cacheBat,
		mp,
		fs,
		nil,
		nil,
		nil,
	)
}

// BlockDataReadWithFilter applies a residual filter after materializing only
// earlyColumns, then reads the other columns for the surviving rows. Optional
// vector TopN runs after that exact filter and materializes only its bounded
// winners. preFilterRows is the live row count after storage visibility and
// tombstones but before the residual filter.
func BlockDataReadWithFilter(
	ctx context.Context,
	info *objectio.BlockInfo,
	ds engine.DataSource,
	columns []uint16,
	colTypes []types.Type,
	phyAddrColumnPos int,
	ts timestamp.Timestamp,
	filterSeqnums []uint16,
	filterColTypes []types.Type,
	filter objectio.BlockReadFilter,
	orderByLimit *objectio.IndexReaderTopOp,
	policy fileservice.Policy,
	tableName string,
	bat *batch.Batch,
	cacheBat *batch.Batch,
	mp *mpool.MPool,
	fs fileservice.FileService,
	earlyColumns []int,
	applyFilter *engine.ReaderFilterRequest,
) (preFilterRows int, err error) {
	if applyFilter == nil || applyFilter.Apply == nil {
		return 0, moerr.NewInvalidInputNoCtx("nil residual block filter")
	}
	if (applyFilter.Exact != nil || applyFilter.Select != nil) && len(columns) > 0 && len(earlyColumns) == len(columns) {
		// Exact and selection-only filtering may consume the full requested
		// schema without changing its eager scheduling. Legacy Apply-only
		// late materialization still requires a proper subset.
		for i, pos := range earlyColumns {
			if pos != i {
				return 0, moerr.NewInvalidInputNoCtx("invalid complete filter column positions")
			}
		}
	} else if err := validateEarlyColumns(earlyColumns, len(columns)); err != nil {
		return 0, err
	}
	err = blockDataRead(
		ctx,
		info,
		ds,
		columns,
		colTypes,
		phyAddrColumnPos,
		ts,
		filterSeqnums,
		filterColTypes,
		filter,
		orderByLimit,
		policy,
		tableName,
		bat,
		cacheBat,
		mp,
		fs,
		earlyColumns,
		applyFilter,
		&preFilterRows,
	)
	return preFilterRows, err
}

// readerOutputMP is the pool a filtered read allocates through. Output vectors
// carry no allocation account, so a request with an output allocation view
// reads through that view and the produced columns stay charged to it.
func readerOutputMP(mp *mpool.MPool, applyFilter *engine.ReaderFilterRequest) *mpool.MPool {
	if applyFilter != nil && applyFilter.OutputAllocation != nil {
		return applyFilter.OutputAllocation
	}
	return mp
}

func blockDataRead(
	ctx context.Context,
	info *objectio.BlockInfo,
	ds engine.DataSource,
	columns []uint16,
	colTypes []types.Type,
	phyAddrColumnPos int,
	ts timestamp.Timestamp,
	filterSeqnums []uint16,
	filterColTypes []types.Type,
	filter objectio.BlockReadFilter,
	orderByLimit *objectio.IndexReaderTopOp,
	policy fileservice.Policy,
	tableName string,
	bat *batch.Batch,
	cacheBat *batch.Batch,
	mp *mpool.MPool,
	fs fileservice.FileService,
	earlyColumns []int,
	applyFilter *engine.ReaderFilterRequest,
	preFilterRows *int,
) error {
	mp = readerOutputMP(mp, applyFilter)
	if logutil.GetSkip1Logger().Core().Enabled(zap.DebugLevel) {
		logutil.Debugf("read block %s, columns %v, types %v", info.BlockID.String(), columns, colTypes)
	}

	snapshotTS := types.TimestampToTS(ts)

	var (
		// sels is the storage search result: nil without a search, else the
		// visible matching rows of the block.
		sels       *bitmap.Bitmap
		selsHandle objectio.Bitmap
		err        error
	)
	defer objectio.ReleaseSearchBitmap(&selsHandle)

	searchFunc := filter.DecideSearchFunc(info.IsSorted())
	var topStats *objectio.IndexReaderTopStats
	if orderByLimit != nil {
		topStats = orderByLimit.Stats
	}
	if canFuseExactMembershipTopK(
		info,
		filter,
		searchFunc,
		filterSeqnums,
		orderByLimit,
		phyAddrColumnPos,
		len(columns),
		applyFilter,
	) {
		cacheBat.FreeColumns(mp)
		v2.TxnSelReadFilterTotal.Observe(1.0)
		filterRows := 0
		err = blockDataReadWithExactMembershipTopK(
			ctx,
			info,
			ds,
			columns,
			colTypes,
			phyAddrColumnPos,
			filterSeqnums,
			filterColTypes,
			searchFunc,
			filter.CachedMembership,
			orderByLimit,
			policy,
			bat,
			mp,
			fs,
			&filterRows,
		)
		if err == nil && filterRows == 0 {
			v2.TxnSelReadFilterFiltered.Observe(1.0)
		}
		return err
	}

	if searchFunc != nil {
		if orderByLimit != nil && len(cacheBat.Vecs) == 0 {
			// The limit may read the block columns too: size for both reads.
			ensureCacheVectors(cacheBat, max(len(columns), len(filterSeqnums)), info.IsAppendable())
		}
		if selsHandle, err = objectio.GetSearchBitmap(int(info.MetaLocation().Rows())); err != nil {
			return err
		}
		if err = ReadDataByFilter(
			ctx,
			tableName,
			info,
			ds,
			filterSeqnums,
			filterColTypes,
			snapshotTS,
			searchFunc,
			filter.CachedSearch,
			info.IsSorted() && !filter.HasFakePK,
			cacheBat,
			selsHandle.Bitmap(),
			mp,
			fs,
			topStats,
			policy,
		); err != nil {
			return err
		}
		sels = selsHandle.Bitmap()
		v2.TxnSelReadFilterTotal.Observe(1.0)

		if sels.IsEmpty() {
			v2.TxnSelReadFilterFiltered.Observe(1.0)
			return nil
		}
	}

	// The exact loader reads every projected column before it filters, so it
	// runs only when the schedule loads every column up front. A schedule
	// that defers columns keeps the filtered read below, which reads deferred
	// columns only for blocks with surviving rows.
	if applyFilter != nil && applyFilter.Exact != nil && !applyFilter.ExactWholeBlocks && len(earlyColumns) == len(columns) &&
		orderByLimit == nil && !info.IsAppendable() && phyAddrColumnPos < 0 {
		cacheBat.FreeColumns(mp)
		applyFilter.FreeMembership(mp)
		return blockDataReadExactFilter(ctx, info, ds, columns, colTypes, sels, policy, bat, mp, fs, applyFilter, preFilterRows)
	}

	if applyFilter == nil {
		err = BlockDataReadInner(
			ctx,
			info,
			ds,
			columns,
			colTypes,
			phyAddrColumnPos,
			snapshotTS,
			sels,
			orderByLimit,
			policy,
			bat,
			cacheBat,
			mp,
			fs,
		)
	} else {
		err = blockDataReadWithFilter(
			ctx,
			info,
			ds,
			columns,
			colTypes,
			phyAddrColumnPos,
			snapshotTS,
			sels,
			policy,
			bat,
			cacheBat,
			mp,
			fs,
			earlyColumns,
			applyFilter,
			orderByLimit,
			preFilterRows,
		)
	}
	if err != nil {
		return err
	}

	if applyFilter == nil {
		bat.SetRowCount(bat.Vecs[0].Length())
	}
	return nil
}

func canFuseExactMembershipTopK(
	info *objectio.BlockInfo,
	filter objectio.BlockReadFilter,
	searchFunc objectio.ReadFilterSearchFuncType,
	filterColumns []uint16,
	top *objectio.IndexReaderTopOp,
	phyAddrColumnPos int,
	columnCount int,
	applyFilter *engine.ReaderFilterRequest,
) bool {
	if info == nil || info.IsAppendable() || !filter.ExactMembership || filter.HasFakePK ||
		filter.CachedSearch != nil || searchFunc == nil || len(filterColumns) == 0 ||
		top == nil || top.OrderedLimit || top.Desc || !top.Typ.IsArrayRelate() || applyFilter != nil {
		return false
	}
	topColumnPos := int(top.ColPos)
	if topColumnPos < 0 || topColumnPos >= columnCount || topColumnPos == phyAddrColumnPos {
		return false
	}
	for _, column := range filterColumns {
		if column >= objectio.SEQNUM_UPPER {
			return false
		}
	}
	return true
}

func blockDataReadWithExactMembershipTopK(
	ctx context.Context,
	info *objectio.BlockInfo,
	ds engine.DataSource,
	columns []uint16,
	colTypes []types.Type,
	phyAddrColumnPos int,
	filterColumns []uint16,
	filterTypes []types.Type,
	searchFunc objectio.ReadFilterSearchFuncType,
	cachedMembership *objectio.ReadFilterMembership,
	top *objectio.IndexReaderTopOp,
	policy fileservice.Policy,
	output *batch.Batch,
	mp *mpool.MPool,
	fs fileservice.FileService,
	filterRows *int,
) error {
	if ds == nil {
		return moerr.NewInvalidInputNoCtx("nil data source for exact-membership block topn")
	}
	if output == nil || len(columns) != len(colTypes) || len(output.Vecs) < len(columns) {
		return moerr.NewInvalidInputNoCtx("invalid exact-membership block output")
	}
	topColumnPos := int(top.ColPos)
	materializeColumns := make([]uint16, 0, len(columns)-1)
	materializeTypes := make([]types.Type, 0, len(columns)-1)
	materializeDestinations := make([]*vector.Vector, 0, len(columns)-1)
	materializePositions := make([]int, 0, len(columns)-1)
	for position, column := range columns {
		if position == phyAddrColumnPos || position == topColumnPos {
			continue
		}
		if column >= objectio.SEQNUM_UPPER {
			return moerr.NewInvalidInputNoCtxf(
				"unsupported exact-membership output column %d", column,
			)
		}
		materializeColumns = append(materializeColumns, column)
		materializeTypes = append(materializeTypes, colTypes[position])
		materializeDestinations = append(materializeDestinations, output.Vecs[position])
		materializePositions = append(materializePositions, position)
	}

	finalize := func(selected *bitmap.Bitmap) error {
		if top.Stats != nil {
			top.Stats.StorageFilterInputRows += uint64(selected.Len())
		}
		if !selected.IsEmpty() {
			if err := ds.ApplyTombstones(objectio.WithoutColumnReadSpec(ctx), &info.BlockID, selected, engine.Policy_CheckAll); err != nil {
				return err
			}
		}
		if top.Stats != nil {
			top.Stats.StorageFilterOutputRows += uint64(selected.Count())
		}
		if filterRows != nil {
			*filterRows = selected.Count()
		}
		return nil
	}
	var (
		topRows   []int64
		distances []float64
		err       error
	)
	// Only varlen filter columns benefit from skipping a cache snapshot.
	// Fixed-width membership-only reads already avoid that copy and reuse
	// reader-owned offsets in searchFunc; keep them on that existing path.
	// Inspect the actual filter types, not the (varlen) Top-K output column.
	if cachedMembership != nil && slices.ContainsFunc(filterTypes, func(typ types.Type) bool { return typ.IsVarlen() }) {
		topRows, distances, _, err = objectio.ReadBlockByMembershipAndTopN(
			ctx, filterColumns, filterTypes, materializeColumns, materializeTypes,
			materializeDestinations, columns[topColumnPos], colTypes[topColumnPos],
			cachedMembership, info.IsSorted(), finalize, top, fs, info.MetaLocation(), mp, policy,
		)
	} else {
		topRows, distances, _, err = objectio.ReadBlockBySearchAndTopN(
			ctx, filterColumns, filterTypes, materializeColumns, materializeTypes,
			materializeDestinations, columns[topColumnPos], colTypes[topColumnPos],
			func(filterVectors []*vector.Vector, out *bitmap.Bitmap) error {
				searchFunc(filterVectors, out)
				return finalize(out)
			}, top, fs, info.MetaLocation(), mp, policy,
		)
	}
	if err != nil {
		return err
	}
	output.Vecs[topColumnPos].CleanOnlyData()
	if phyAddrColumnPos >= 0 {
		if len(topRows) == 0 {
			output.Vecs[phyAddrColumnPos].CleanOnlyData()
		} else if err = objectio.ConstructRowidColumnToWithSels(
			output.Vecs[phyAddrColumnPos], &info.BlockID, topRows, mp,
		); err != nil {
			return err
		}
	}
	output.SetRowCount(len(topRows))
	if err = appendVectorTopNDistances(output, len(columns), distances, mp); err != nil {
		return err
	}
	for _, position := range materializePositions {
		if output.Vecs[position].Length() != len(topRows) {
			return moerr.NewInvalidStateNoCtxf(
				"exact-membership output column %d has %d rows, expected %d",
				position, output.Vecs[position].Length(), len(topRows),
			)
		}
	}
	return nil
}

func CopyBlockData(
	ctx context.Context,
	location objectio.Location,
	deletes *bitmap.Bitmap,
	seqnums []uint16,
	colTypes []types.Type,
	outputBat *batch.Batch,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (err error) {
	var (
		release  func()
		cacheBat batch.Batch
	)

	cacheBat.InitVectors(len(seqnums))
	if release, _, err = ioutil.LoadColumns(
		ctx, seqnums, colTypes, fs, location, &cacheBat, mp, fileservice.Policy(0),
	); err != nil {
		return
	}
	defer release()

	if err = outputBat.CopyFrom(&cacheBat, mp); err != nil {
		return
	}
	if deletes != nil && !deletes.IsEmpty() {
		err = outputBat.ShrinkByMask(deletes, true, 0, mp)
	}
	return
}

// BlockDataReadBackup loads a block for backup. Columns it has to shrink are
// copied into mp; the others are read-only references to the cache. The
// caller cleans the batch with mp.
func BlockDataReadBackup(
	ctx context.Context,
	info *objectio.BlockInfo,
	ds engine.DataSource,
	idxes []uint16,
	ts types.TS,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (loaded *batch.Batch, sortKey uint16, err error) {
	location := info.MetaLocation()
	requestedColumnCount := len(idxes)
	commitPos, abortPos := -1, -1
	if len(idxes) == 0 {
		var layout objectio.SpecialColumnLayout
		loaded, sortKey, layout, err = ioutil.LoadOneBlockWithSpecialLayout(
			ctx, fs, location, objectio.SchemaData,
		)
		if pos, ok := layout.Resolve(objectio.SEQNUM_COMMITTS); ok {
			commitPos = int(pos)
		}
		if pos, ok := layout.Resolve(objectio.SEQNUM_ABORT); ok {
			abortPos = int(pos)
		}
	} else {
		objectMeta, metaErr := objectio.FastLoadObjectMeta(ctx, &location, false, fs)
		if metaErr != nil {
			err = metaErr
			return
		}
		blockMeta := objectMeta.MustDataMeta().GetBlockMeta(uint32(location.ID()))
		layout := objectio.ResolveSpecialColumnLayout(blockMeta)
		loadIdxes := slices.Clone(idxes)
		if pos, ok := layout.Resolve(objectio.SEQNUM_COMMITTS); ok {
			commitPos = slices.Index(loadIdxes, pos)
			if commitPos < 0 {
				commitPos = len(loadIdxes)
				loadIdxes = append(loadIdxes, pos)
			}
		}
		if pos, ok := layout.Resolve(objectio.SEQNUM_ABORT); ok {
			abortPos = slices.Index(loadIdxes, pos)
			if abortPos < 0 {
				abortPos = len(loadIdxes)
				loadIdxes = append(loadIdxes, pos)
			}
		}
		loaded, sortKey, err = ioutil.LoadOneBlockWithIndex(
			ctx, fs, loadIdxes, location, objectio.SchemaData,
		)
	}
	// read block data from storage specified by meta location
	if err != nil {
		return
	}
	defer func() {
		if err != nil {
			loaded.Clean(mp)
			loaded = nil
			return
		}
		if requestedColumnCount > 0 {
			for i := requestedColumnCount; i < len(loaded.Vecs); i++ {
				loaded.Vecs[i].Free(mp)
				loaded.Vecs[i] = nil
			}
			loaded.Vecs = loaded.Vecs[:requestedColumnCount]
		}
	}()
	tombstones, err := ds.GetTombstones(objectio.WithoutColumnReadSpec(ctx), &info.BlockID)
	if err != nil {
		return
	}
	defer tombstones.Release()
	if commitPos < 0 {
		if !ts.IsEmpty() {
			err = moerr.NewInternalError(ctx, "backup object has no commit timestamp")
			return
		}
		if !tombstones.IsEmpty() {
			logutil.Info("[BlockDataReadBackup Shrink]", zap.String("location", location.String()), zap.Int("rows", tombstones.Count()))
			// The decoded columns reference the cache; shrink owned copies.
			if err = loaded.OwnReadOnlyVectors(mp); err != nil {
				return
			}
			if err = loaded.ShrinkByMask(tombstones.Bitmap(), true, 0, mp); err != nil {
				return
			}
		}
		return
	}

	commitTSs := vector.MustFixedColWithTypeCheck[types.TS](loaded.Vecs[commitPos])
	var aborts []bool
	if abortPos >= 0 {
		abortVec := loaded.Vecs[abortPos]
		if !abortVec.IsConstNull() {
			aborts = vector.MustFixedColWithTypeCheck[bool](abortVec)
		}
	}
	var hidden bitmap.Bitmap
	hidden.Init(mp)
	defer hidden.Free()
	if err = hidden.InitWithSize(int64(len(commitTSs)), mp); err != nil {
		return
	}
	for row, commitTS := range commitTSs {
		if (!ts.IsEmpty() && commitTS.GT(&ts)) ||
			commitTS.Equal(&txnif.UncommitTS) ||
			(aborts != nil && aborts[row]) ||
			tombstones.Contains(uint64(row)) {
			hidden.Add(uint64(row))
		}
	}
	if !hidden.IsEmpty() {
		// The decoded columns reference the cache; shrink owned copies.
		if err = loaded.OwnReadOnlyVectors(mp); err != nil {
			return
		}
		if err = loaded.ShrinkByMask(&hidden, true, 0, mp); err != nil {
			return
		}
		logutil.Info("[BlockDataReadBackup]",
			zap.String("ts", ts.ToString()),
			zap.String("location", location.String()),
			zap.Int("rows", len(commitTSs)-hidden.Count()))
	}
	return
}

func HandleOrderByLimitOnIVFFlatIndex(
	ctx context.Context,
	selectRows *bitmap.Bitmap,
	vecCol *vector.Vector,
	orderByLimit *objectio.IndexReaderTopOp,
) ([]int64, []float64, error) {
	return objectio.TopNVector(ctx, selectRows, vecCol, orderByLimit)
}

func fillOutputBatchBySelectedRows(
	info *objectio.BlockInfo,
	columns []uint16,
	phyAddrColumnPos int,
	outputBat *batch.Batch,
	cacheBat *batch.Batch,
	selectRows *bitmap.Bitmap,
	orderByLimit *objectio.IndexReaderTopOp,
	dists []float64,
	mp *mpool.MPool,
) (err error) {
	// phyAddrColumnPos >= 0 means one of the columns is the physical address column.
	// The physical address column should be generated by blockid + rowid.
	if phyAddrColumnPos >= 0 {
		if selectRows.IsEmpty() {
			outputBat.Vecs[phyAddrColumnPos].CleanOnlyData()
		} else if err = buildRowidColumn(
			info, outputBat.Vecs[phyAddrColumnPos], selectRows, mp,
		); err != nil {
			return err
		}
	}

	// cacheBat contains all loaded columns from storage, and excludes the
	// physical address column. Fill output columns by selected rows.
	loadedColumnPos := 0
	for outputColPos := range columns {
		if outputColPos == phyAddrColumnPos {
			continue
		}
		if orderByLimit != nil && !orderByLimit.OrderedLimit && loadedColumnPos == int(orderByLimit.ColPos) {
			loadedColumnPos++
			continue
		}
		if err = outputBat.Vecs[outputColPos].PreExtendWithArea(
			selectRows.Count(), 0, mp,
		); err != nil {
			return err
		}
		if err = outputBat.Vecs[outputColPos].UnionByMask(
			cacheBat.Vecs[loadedColumnPos], selectRows, mp,
		); err != nil {
			return err
		}
		loadedColumnPos++
	}

	if orderByLimit != nil && !orderByLimit.OrderedLimit {
		if len(outputBat.Vecs) == len(columns) {
			distVec := vector.NewVec(types.T_float64.ToType(), mp)
			if err = vector.AppendFixedList(distVec, dists, nil, mp); err != nil {
				return err
			}
			outputBat.Vecs = append(outputBat.Vecs, distVec)
		} else {
			if err = vector.AppendFixedList(outputBat.Vecs[len(outputBat.Vecs)-1], dists, nil, mp); err != nil {
				return err
			}
		}
	}

	return nil
}

// materializeBlockData copies block columns directly from pinned FileService
// cache entries into the output batch. Cached Vectors remain scoped inside
// ObjectIO. Full non-appendable reads publish private, retained varlen payloads;
// selected/visibility reads keep the existing uniquely owned materialization.
func materializeBlockData(
	ctx context.Context,
	info *objectio.BlockInfo,
	columns []uint16,
	colTypes []types.Type,
	phyAddrColumnPos int,
	selectRows *bitmap.Bitmap,
	visibilityTS *types.TS,
	policy fileservice.Policy,
	outputBat *batch.Batch,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (deleteMask objectio.Bitmap, err error) {
	if len(columns) != len(colTypes) {
		return deleteMask, moerr.NewInvalidInputNoCtxf(
			"block column count %d does not match type count %d",
			len(columns), len(colTypes),
		)
	}
	if phyAddrColumnPos < -1 || phyAddrColumnPos >= len(columns) {
		return deleteMask, moerr.NewInvalidInputNoCtxf(
			"physical address column position %d out of range [0, %d)",
			phyAddrColumnPos, len(columns),
		)
	}
	if len(outputBat.Vecs) < len(columns) {
		return deleteMask, moerr.NewInvalidInputNoCtxf(
			"block output vector count %d is smaller than column count %d",
			len(outputBat.Vecs), len(columns),
		)
	}
	for i := range columns {
		if outputBat.Vecs[i] == nil {
			return deleteMask, moerr.NewInvalidInputNoCtxf("nil output vector for block column %d", columns[i])
		}
	}

	idxes, typs := excludePhyAddrColumn(columns, colTypes, phyAddrColumnPos)
	destinations := outputBat.Vecs[:len(columns)]
	if phyAddrColumnPos >= 0 {
		destinations = make([]*vector.Vector, 0, len(idxes))
		for i := range columns {
			if i != phyAddrColumnPos {
				destinations = append(destinations, outputBat.Vecs[i])
			}
		}
	}

	if selectRows == nil && visibilityTS == nil {
		_, err = ioutil.LoadColumnsDataIntoReadonly(
			ctx, idxes, typs, fs, info.MetaLocation(), destinations, mp, policy,
		)
	} else {
		deleteMask, _, err = ioutil.LoadColumnsDataInto(
			ctx, idxes, typs, fs, info.MetaLocation(), destinations,
			selectRows, visibilityTS, mp, policy,
		)
	}
	if err != nil {
		return
	}

	if phyAddrColumnPos >= 0 {
		if selectRows != nil && selectRows.IsEmpty() {
			outputBat.Vecs[phyAddrColumnPos].CleanOnlyData()
		} else if err = buildRowidColumn(
			info,
			outputBat.Vecs[phyAddrColumnPos],
			selectRows,
			mp,
		); err != nil {
			deleteMask.Release()
			deleteMask = objectio.NullBitmap
		}
	}
	return
}

func validateEarlyColumns(earlyColumns []int, columnCount int) error {
	if len(earlyColumns) == 0 || len(earlyColumns) >= columnCount {
		return moerr.NewInvalidInputNoCtxf(
			"early column count %d must be in [1, %d)",
			len(earlyColumns),
			columnCount,
		)
	}
	previous := -1
	for _, pos := range earlyColumns {
		if pos < 0 || pos >= columnCount {
			return moerr.NewInvalidInputNoCtxf(
				"early column position %d out of range [0, %d)",
				pos,
				columnCount,
			)
		}
		if pos <= previous {
			return moerr.NewInvalidInputNoCtx("early column positions must be sorted and unique")
		}
		previous = pos
	}
	return nil
}

func columnPositionsComplement(earlyColumns []int, columnCount int) []int {
	lateColumns := make([]int, 0, columnCount-len(earlyColumns))
	earlyIdx := 0
	for pos := 0; pos < columnCount; pos++ {
		if earlyIdx < len(earlyColumns) && earlyColumns[earlyIdx] == pos {
			earlyIdx++
			continue
		}
		lateColumns = append(lateColumns, pos)
	}
	return lateColumns
}

func validateLateMaterializationOutput(
	columns []uint16,
	colTypes []types.Type,
	outputBat *batch.Batch,
) error {
	if len(columns) != len(colTypes) {
		return moerr.NewInvalidInputNoCtxf(
			"block column count %d does not match type count %d",
			len(columns),
			len(colTypes),
		)
	}
	if outputBat == nil {
		return moerr.NewInvalidInputNoCtx("nil output batch for late block read")
	}
	if len(outputBat.Vecs) < len(columns) {
		return moerr.NewInvalidInputNoCtxf(
			"block output vector count %d is smaller than column count %d",
			len(outputBat.Vecs),
			len(columns),
		)
	}
	for pos := range columns {
		if outputBat.Vecs[pos] == nil {
			return moerr.NewInvalidInputNoCtxf("nil output vector for block column %d", columns[pos])
		}
	}
	return nil
}

// materializeBlockColumnsAtPositions builds a non-owning batch view over the
// caller's destination vectors. The view never releases those vectors.
func materializeBlockColumnsAtPositions(
	ctx context.Context,
	info *objectio.BlockInfo,
	columns []uint16,
	colTypes []types.Type,
	phyAddrColumnPos int,
	positions []int,
	selectRows *bitmap.Bitmap,
	visibilityTS *types.TS,
	policy fileservice.Policy,
	outputBat *batch.Batch,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (objectio.Bitmap, error) {
	if outputBat == nil {
		return objectio.NullBitmap, moerr.NewInvalidInputNoCtx("nil output batch for block columns")
	}
	if len(positions) == 0 {
		return objectio.NullBitmap, nil
	}
	selectedColumns := make([]uint16, len(positions))
	selectedTypes := make([]types.Type, len(positions))
	selectedOutput := batch.NewWithSize(len(positions))
	selectedPhyAddrPos := -1
	for i, pos := range positions {
		if pos < 0 || pos >= len(columns) || pos >= len(colTypes) || pos >= len(outputBat.Vecs) {
			return objectio.NullBitmap, moerr.NewInvalidInputNoCtxf(
				"block column position %d is out of range",
				pos,
			)
		}
		selectedColumns[i] = columns[pos]
		selectedTypes[i] = colTypes[pos]
		selectedOutput.Vecs[i] = outputBat.Vecs[pos]
		if pos == phyAddrColumnPos {
			selectedPhyAddrPos = i
		}
	}
	return materializeBlockData(
		ctx,
		info,
		selectedColumns,
		selectedTypes,
		selectedPhyAddrPos,
		selectRows,
		visibilityTS,
		policy,
		selectedOutput,
		mp,
		fs,
	)
}

func validateReaderFilterResult(
	result engine.ReaderFilterResult,
	inputRows int,
	outputRows int,
) error {
	if result.All {
		if outputRows != inputRows {
			return moerr.NewInvalidInputNoCtxf(
				"residual filter marked all rows selected but changed row count from %d to %d",
				inputRows,
				outputRows,
			)
		}
		return nil
	}
	if result.Mask != nil {
		if result.Sels != nil {
			return moerr.NewInvalidInputNoCtx("residual filter returned both a row mask and a row list")
		}
		if result.Mask.Len() != int64(inputRows) {
			return moerr.NewInvalidInputNoCtxf(
				"residual filter mask covers %d rows for %d input rows",
				result.Mask.Len(),
				inputRows,
			)
		}
		if count := result.Mask.Count(); count != outputRows {
			return moerr.NewInvalidInputNoCtxf(
				"residual filter returned %d selections for %d output rows",
				count,
				outputRows,
			)
		}
		return nil
	}
	if len(result.Sels) != outputRows {
		return moerr.NewInvalidInputNoCtxf(
			"residual filter returned %d selections for %d output rows",
			len(result.Sels),
			outputRows,
		)
	}
	previous := int64(-1)
	for _, row := range result.Sels {
		if row < 0 || row >= int64(inputRows) {
			return moerr.NewInvalidInputNoCtxf(
				"residual filter row %d out of range [0, %d)",
				row,
				inputRows,
			)
		}
		if row <= previous {
			return moerr.NewInvalidInputNoCtx("residual filter rows must be sorted and unique")
		}
		previous = row
	}
	return nil
}

func blockDataReadWithFilter(
	ctx context.Context,
	info *objectio.BlockInfo,
	ds engine.DataSource,
	columns []uint16,
	colTypes []types.Type,
	phyAddrColumnPos int,
	ts types.TS,
	storageSelectRows *bitmap.Bitmap,
	policy fileservice.Policy,
	outputBat *batch.Batch,
	cacheBat *batch.Batch,
	mp *mpool.MPool,
	fs fileservice.FileService,
	earlyColumns []int,
	applyFilter *engine.ReaderFilterRequest,
	orderByLimit *objectio.IndexReaderTopOp,
	preFilterRows *int,
) (err error) {
	mp = readerOutputMP(mp, applyFilter)
	if err = validateLateMaterializationOutput(columns, colTypes, outputBat); err != nil {
		return err
	}
	cacheBat.FreeColumns(mp)
	stageMembership := phyAddrColumnPos < 0 && orderByLimit == nil && ds != nil && len(outputBat.ExtraBuf()) == 0 &&
		canReadMembership(ctx, info, columns, colTypes, storageSelectRows, earlyColumns, applyFilter)
	if !stageMembership {
		declineMembership(applyFilter, outputBat, mp)
	}
	if storageSelectRows != nil && !storageSelectRows.IsEmpty() &&
		!info.IsAppendable() && orderByLimit != nil && !orderByLimit.OrderedLimit {
		topColPos := int(orderByLimit.ColPos)
		if topColPos >= 0 && topColPos < len(columns) &&
			topColPos != phyAddrColumnPos &&
			!slices.Contains(earlyColumns, phyAddrColumnPos) &&
			!slices.Contains(earlyColumns, topColPos) {
			return blockDataReadWithSelectedFilterTopK(
				ctx,
				info,
				columns,
				colTypes,
				phyAddrColumnPos,
				storageSelectRows,
				policy,
				outputBat,
				mp,
				fs,
				earlyColumns,
				applyFilter,
				orderByLimit,
				preFilterRows,
			)
		}
	}

	var (
		deleteMask       objectio.Bitmap
		physicalRows     *bitmap.Bitmap
		physicalRowCount int
	)
	if storageSelectRows != nil {
		ignoredMask, readErr := materializeBlockColumnsAtPositions(
			ctx,
			info,
			columns,
			colTypes,
			phyAddrColumnPos,
			earlyColumns,
			storageSelectRows,
			nil,
			policy,
			outputBat,
			mp,
			fs,
		)
		ignoredMask.Release()
		if readErr != nil {
			return readErr
		}
		physicalRows = storageSelectRows
	} else {
		if ds == nil {
			return moerr.NewInvalidInputNoCtx("nil data source for late block read")
		}
		tombstones, tombstoneErr := ds.GetTombstones(objectio.WithoutColumnReadSpec(ctx), &info.BlockID)
		if tombstoneErr != nil {
			tombstones.Release()
			return tombstoneErr
		}
		if stageMembership {
			if tombstones.IsEmpty() {
				handled, memberErr := blockDataReadMembership(ctx, info, columns, colTypes, earlyColumns,
					policy, outputBat, mp, fs, applyFilter, preFilterRows)
				if handled || memberErr != nil {
					tombstones.Release()
					return memberErr
				}
			} else {
				declineMembership(applyFilter, outputBat, mp)
			}
		}

		if applyFilter.Exact != nil && applyFilter.ExactWholeBlocks && tombstones.IsEmpty() && len(earlyColumns) == len(columns) &&
			orderByLimit == nil && !info.IsAppendable() && phyAddrColumnPos < 0 {
			defer tombstones.Release()
			return readExactRows(ctx, info, columns, colTypes, nil, policy, outputBat, mp, fs, applyFilter, preFilterRows)
		}

		// Without predicates there is nothing to select on borrowed columns:
		// read the block as a scan without a request does.
		plain := applyFilter.MembershipOnly()
		if !plain && applyFilter.Select != nil && applyFilter.OutputAllocation != nil && !applyFilter.PublishSelection && !info.IsAppendable() && tombstones.IsEmpty() && phyAddrColumnPos < 0 && orderByLimit == nil && len(outputBat.ExtraBuf()) == 0 && scopedOwnedColumns(applyFilter, len(outputBat.Vecs)) {
			defer tombstones.Release()
			return blockDataReadScopedOwned(ctx, info, columns, colTypes, earlyColumns, policy, outputBat, mp, fs, applyFilter, preFilterRows)
		}
		var visibilityTS *types.TS
		if info.IsAppendable() {
			visibilityTS = &ts
		}
		if !plain && applyFilter.Select != nil && applyFilter.OutputAllocation != nil && !info.IsAppendable() && tombstones.IsEmpty() && phyAddrColumnPos < 0 && orderByLimit == nil {
			idxes := make([]uint16, len(earlyColumns))
			typs := make([]types.Type, len(earlyColumns))
			dest := make([]*vector.Vector, len(earlyColumns))
			for i, pos := range earlyColumns {
				idxes[i] = columns[pos]
				typs[i] = colTypes[pos]
				dest[i] = outputBat.Vecs[pos]
			}
			// The request's owner is the lender of every borrowed column: the
			// request pins the cache entries until the output batch is reused.
			_, err = ioutil.LoadColumnsDataIntoBorrowed(ctx, idxes, typs, fs, info.MetaLocation(), dest, mp, policy, applyFilter.BorrowColumns(earlyColumns, len(outputBat.Vecs)), applyFilter.Pins())
		} else {
			deleteMask, err = materializeBlockColumnsAtPositions(
				ctx,
				info,
				columns,
				colTypes,
				phyAddrColumnPos,
				earlyColumns,
				nil,
				visibilityTS,
				policy,
				outputBat,
				mp,
				fs,
			)
		}
		if err != nil {
			tombstones.Release()
			return err
		}
		if !deleteMask.IsValid() {
			deleteMask = tombstones
		} else {
			deleteMask.Or(tombstones)
			tombstones.Release()
		}
		defer deleteMask.Release()

		physicalRowCount = outputBat.Vecs[earlyColumns[0]].Length()
		if !deleteMask.IsEmpty() {
			for _, pos := range earlyColumns {
				if err := outputBat.Vecs[pos].ShrinkByMask(deleteMask.Bitmap(), true, 0, mp); err != nil {
					return err
				}
			}
		}
	}

	liveRows := outputBat.Vecs[earlyColumns[0]].Length()
	outputBat.SetRowCount(liveRows)
	for _, pos := range earlyColumns {
		if outputBat.Vecs[pos].Length() != liveRows {
			return moerr.NewInvalidInputNoCtxf(
				"early column %d has %d rows before filtering, expected %d",
				pos,
				outputBat.Vecs[pos].Length(),
				liveRows,
			)
		}
	}
	if preFilterRows != nil {
		*preFilterRows = liveRows
	}
	if liveRows == 0 {
		return nil
	}

	var filterResult engine.ReaderFilterResult
	selectedOutput := applyFilter.Select != nil && applyFilter.OutputAllocation != nil && !info.IsAppendable() &&
		orderByLimit == nil && phyAddrColumnPos < 0 && len(outputBat.ExtraBuf()) == 0
	if selectedOutput {
		filterResult, err = applyFilter.Select(outputBat, earlyColumns)
		if err != nil {
			return err
		}
		selectedRows := filterResult.Count(liveRows)
		if err = validateReaderFilterResult(filterResult, liveRows, selectedRows); err != nil {
			return err
		}
		// The block's live rows are its physical rows only without deletes or
		// a storage row selection. Then every column can stay a read-only
		// reference to the cache and the batch carries the selection.
		publishSelection := applyFilter.PublishSelection && deleteMask.IsEmpty() &&
			physicalRows == nil
		if !filterResult.All {
			// A dense selection is published; a sparse one is compacted.
			if publishSelection && batch.KeepSelection(selectedRows, liveRows) {
				if err := publishBatchSelection(outputBat, earlyColumns, filterResult, liveRows, applyFilter, mp); err != nil {
					return err
				}
				return loadBorrowedLateColumns(ctx, info, columns, colTypes, earlyColumns, policy, outputBat, mp, fs, applyFilter)
			}
			if err = publishReaderSelection(outputBat, earlyColumns, filterResult, applyFilter, mp); err != nil {
				return err
			}
		} else if publishSelection {
			return loadBorrowedLateColumns(ctx, info, columns, colTypes, earlyColumns, policy, outputBat, mp, fs, applyFilter)
		}
	} else {
		filterResult, err = applyFilter.Apply(outputBat, earlyColumns)
		if err != nil {
			return err
		}
		if err = validateReaderFilterResult(filterResult, liveRows, outputBat.RowCount()); err != nil {
			return err
		}
	}
	for _, pos := range earlyColumns {
		if selectedOutput && applyFilter.ColumnUse(pos, len(outputBat.Vecs)) == engine.ReaderColumnUnused && outputBat.Vecs[pos].Length() == 0 {
			continue
		}
		if outputBat.Vecs[pos].Length() != outputBat.RowCount() {
			return moerr.NewInvalidInputNoCtxf(
				"residual filter left early column %d with %d rows for batch row count %d",
				pos,
				outputBat.Vecs[pos].Length(),
				outputBat.RowCount(),
			)
		}
	}
	if outputBat.RowCount() == 0 {
		return nil
	}

	lateColumns := columnPositionsComplement(earlyColumns, len(columns))
	selectedRowsHook := applyFilter.SelectedRows != nil && orderByLimit == nil && !selectedOutput
	if len(lateColumns) == 0 && orderByLimit == nil && !selectedRowsHook {
		// Every column is read and nothing else needs the physical rows, so
		// do not allocate their bitmaps.
		return nil
	}

	// Map the filter's kept live rows back to physical block rows: deposit
	// them into the live rows' positions. The live rows are the storage
	// selection, the rows the delete mask leaves, or (with neither) the
	// physical rows themselves.
	var (
		keptLive     *bitmap.Bitmap
		keptLiveBuf  bitmap.Bitmap
		liveBase     *bitmap.Bitmap
		liveBaseBuf  bitmap.Bitmap
		physicalBuf  bitmap.Bitmap
		winnersBuf   bitmap.Bitmap
		selectedRows *bitmap.Bitmap // nil: every physical row
	)
	defer keptLiveBuf.Free()
	defer liveBaseBuf.Free()
	defer physicalBuf.Free()
	defer winnersBuf.Free()
	if !filterResult.All {
		if keptLive, err = filterResultMask(filterResult, liveRows, &keptLiveBuf, mp); err != nil {
			return err
		}
	}
	switch {
	case physicalRows != nil:
		liveBase = physicalRows
	case !deleteMask.IsEmpty():
		if err = liveBaseBuf.InitWithSize(int64(physicalRowCount), mp.Base()); err != nil {
			return err
		}
		liveBaseBuf.AddRange(0, uint64(physicalRowCount))
		liveBaseBuf.AndNot(deleteMask.Bitmap())
		liveBase = &liveBaseBuf
	}
	switch {
	case liveBase == nil:
		selectedRows = keptLive
	case keptLive == nil:
		selectedRows = liveBase
	default:
		if err = physicalBuf.InitDeposit(liveBase, keptLive, mp.Base()); err != nil {
			return err
		}
		selectedRows = &physicalBuf
	}

	materializeRows := selectedRows
	if selectedRowsHook {
		lateColumns = slices.DeleteFunc(lateColumns, func(pos int) bool { return pos == phyAddrColumnPos })
	}
	if orderByLimit != nil {
		if orderByLimit.OrderedLimit {
			return moerr.NewInvalidInputNoCtx("filtered block Top-K requires a vector order expression")
		}
		topColPos := int(orderByLimit.ColPos)
		if topColPos < 0 || topColPos >= len(columns) || topColPos == phyAddrColumnPos {
			return moerr.NewInvalidInputNoCtxf(
				"filtered vector topn column position %d is invalid for %d block columns",
				topColPos,
				len(columns),
			)
		}

		topRows, dists, _, topErr := ioutil.LoadColumnDataByTopN(
			ctx,
			columns[topColPos],
			colTypes[topColPos],
			fs,
			info.MetaLocation(),
			selectedRows,
			orderByLimit,
			mp,
			policy,
		)
		if topErr != nil {
			return topErr
		}
		winnerPositions, mapErr := positionsOfSelectedRows(selectedRows, topRows)
		if mapErr != nil {
			return mapErr
		}
		for _, pos := range earlyColumns {
			if pos == topColPos || len(winnerPositions) == 0 {
				outputBat.Vecs[pos].CleanOnlyData()
				continue
			}
			if err := outputBat.Vecs[pos].ShrinkByRows(winnerPositions, mp); err != nil {
				return err
			}
		}
		outputBat.SetRowCount(len(topRows))
		if err = winnersMask(topRows, int(info.MetaLocation().Rows()), &winnersBuf, mp); err != nil {
			return err
		}
		materializeRows = &winnersBuf
		lateColumns = slices.DeleteFunc(lateColumns, func(pos int) bool { return pos == topColPos })
		outputBat.Vecs[topColPos].CleanOnlyData()
		if err = appendVectorTopNDistances(outputBat, len(columns), dists, mp); err != nil {
			return err
		}
	}
	ignoredMask, readErr := materializeBlockColumnsAtPositions(
		ctx,
		info,
		columns,
		colTypes,
		phyAddrColumnPos,
		lateColumns,
		materializeRows,
		nil,
		policy,
		outputBat,
		mp,
		fs,
	)
	ignoredMask.Release()
	if readErr != nil {
		return readErr
	}
	for _, pos := range lateColumns {
		if outputBat.Vecs[pos].Length() != outputBat.RowCount() {
			return moerr.NewInvalidInputNoCtxf(
				"late column %d has %d rows for batch row count %d",
				pos,
				outputBat.Vecs[pos].Length(),
				outputBat.RowCount(),
			)
		}
	}
	if selectedRowsHook {
		err = applyFilter.SelectedRows(info, selectedRows, outputBat)
		outputBat.CleanOnlyData()
		return err
	}
	return nil
}

// blockDataReadWithSelectedFilterTopK handles the IVFFLAT INCLUDE path after
// its centroid-prefix lookup has already produced physical rows and applied
// tombstones. Reading the residual-filter columns and embedding in one scoped
// ObjectIO request avoids opening and pinning the same block twice. The wide
// embedding remains cache-backed; only exact-filter survivors are scored and
// only bounded winners have their scalar columns materialized.
func blockDataReadWithSelectedFilterTopK(
	ctx context.Context,
	info *objectio.BlockInfo,
	columns []uint16,
	colTypes []types.Type,
	phyAddrColumnPos int,
	storageSelectRows *bitmap.Bitmap,
	policy fileservice.Policy,
	outputBat *batch.Batch,
	mp *mpool.MPool,
	fs fileservice.FileService,
	earlyColumns []int,
	applyFilter *engine.ReaderFilterRequest,
	orderByLimit *objectio.IndexReaderTopOp,
	preFilterRows *int,
) error {
	topColPos := int(orderByLimit.ColPos)
	filterColumns := make([]uint16, len(earlyColumns))
	filterTypes := make([]types.Type, len(earlyColumns))
	filterDestinations := make([]*vector.Vector, len(earlyColumns))
	for i, pos := range earlyColumns {
		filterColumns[i] = columns[pos]
		filterTypes[i] = colTypes[pos]
		filterDestinations[i] = outputBat.Vecs[pos]
	}
	lateColumns := columnPositionsComplement(earlyColumns, len(columns))
	lateColumns = slices.DeleteFunc(lateColumns, func(pos int) bool { return pos == topColPos })
	deferredColumns := make([]uint16, 0, len(lateColumns))
	deferredTypes := make([]types.Type, 0, len(lateColumns))
	deferredDestinations := make([]*vector.Vector, 0, len(lateColumns))
	for _, pos := range lateColumns {
		if pos == phyAddrColumnPos {
			continue
		}
		deferredColumns = append(deferredColumns, columns[pos])
		deferredTypes = append(deferredTypes, colTypes[pos])
		deferredDestinations = append(deferredDestinations, outputBat.Vecs[pos])
	}

	var (
		filterResult     engine.ReaderFilterResult
		keptLiveBuf      bitmap.Bitmap
		selectedBuf      bitmap.Bitmap
		selectedRows     *bitmap.Bitmap // the TopN candidates, owned here or by the caller
		filteredRowCount int
	)
	defer keptLiveBuf.Free()
	defer selectedBuf.Free()
	topRows, dists, _, err := ioutil.LoadColumnsDataIntoAndTopN(
		ctx,
		filterColumns,
		filterTypes,
		fs,
		info.MetaLocation(),
		filterDestinations,
		storageSelectRows,
		columns[topColPos],
		colTypes[topColPos],
		deferredColumns,
		deferredTypes,
		deferredDestinations,
		func(selected *bitmap.Bitmap) error {
			liveRows := storageSelectRows.Count()
			outputBat.SetRowCount(liveRows)
			for _, pos := range earlyColumns {
				if outputBat.Vecs[pos].Length() != liveRows {
					return moerr.NewInvalidInputNoCtxf(
						"early column %d has %d rows before filtering, expected %d",
						pos, outputBat.Vecs[pos].Length(), liveRows,
					)
				}
			}
			if preFilterRows != nil {
				*preFilterRows = liveRows
			}

			var filterErr error
			filterResult, filterErr = applyFilter.Apply(outputBat, earlyColumns)
			if filterErr != nil {
				return filterErr
			}
			if filterErr = validateReaderFilterResult(
				filterResult, liveRows, outputBat.RowCount(),
			); filterErr != nil {
				return filterErr
			}
			filteredRowCount = outputBat.RowCount()
			for _, pos := range earlyColumns {
				if outputBat.Vecs[pos].Length() != filteredRowCount {
					return moerr.NewInvalidInputNoCtxf(
						"residual filter left early column %d with %d rows for batch row count %d",
						pos, outputBat.Vecs[pos].Length(), filteredRowCount,
					)
				}
			}
			// selected is cleared: no surviving row leaves it empty.
			if filteredRowCount == 0 {
				return nil
			}
			// selected belongs to the loader and is freed when it returns;
			// selectedRows outlives it for the winner positions below.
			if filterResult.All {
				selectedRows = storageSelectRows
			} else {
				keptLive, maskErr := filterResultMask(filterResult, liveRows, &keptLiveBuf, mp)
				if maskErr != nil {
					return maskErr
				}
				// Deposit the kept live rows into the storage selection's rows.
				if maskErr = selectedBuf.InitDeposit(storageSelectRows, keptLive, mp.Base()); maskErr != nil {
					return maskErr
				}
				selectedRows = &selectedBuf
			}
			selected.Or(selectedRows)
			return nil
		},
		orderByLimit,
		mp,
		policy,
	)
	if err != nil {
		return err
	}
	if filteredRowCount == 0 {
		return nil
	}

	winnerPositions, err := positionsOfSelectedRows(selectedRows, topRows)
	if err != nil {
		return err
	}
	for _, pos := range earlyColumns {
		if len(winnerPositions) == 0 {
			outputBat.Vecs[pos].CleanOnlyData()
			continue
		}
		if err := outputBat.Vecs[pos].ShrinkByRows(winnerPositions, mp); err != nil {
			return err
		}
	}
	outputBat.SetRowCount(len(topRows))
	outputBat.Vecs[topColPos].CleanOnlyData()
	if err = appendVectorTopNDistances(outputBat, len(columns), dists, mp); err != nil {
		return err
	}

	if phyAddrColumnPos >= 0 {
		if err = objectio.ConstructRowidColumnToWithSels(
			outputBat.Vecs[phyAddrColumnPos], &info.BlockID, topRows, mp,
		); err != nil {
			return err
		}
	}
	for _, pos := range lateColumns {
		if outputBat.Vecs[pos].Length() != outputBat.RowCount() {
			return moerr.NewInvalidInputNoCtxf(
				"late column %d has %d rows for batch row count %d",
				pos, outputBat.Vecs[pos].Length(), outputBat.RowCount(),
			)
		}
	}
	return nil
}

// positionsOfSelectedRows returns the position of each of subsetRows (TopN
// winners, ascending) among the rows of selectedRows: its rank. A nil
// selection is the implicit identity map; its result aliases subsetRows.
func positionsOfSelectedRows(selectedRows *bitmap.Bitmap, subsetRows []int64) ([]int64, error) {
	if selectedRows == nil {
		return subsetRows, nil
	}
	positions := make([]int64, 0, len(subsetRows))
	var prev int64 = -1
	rank := 0
	for _, row := range subsetRows {
		if row < 0 || row <= prev || !selectedRows.Contains(uint64(row)) {
			return nil, moerr.NewInvalidStateNoCtxf(
				"vector Top-K row %d is not present in the filtered row set", row)
		}
		// The rank grows by the selected rows in [prev+1, row).
		rank += selectedRows.CountRange(uint64(prev+1), uint64(row))
		positions = append(positions, int64(rank))
		rank++
		prev = row
	}
	return positions, nil
}

// filterResultMask returns a residual filter's kept rows, over liveRows
// input rows, as a bitmap: its Mask, or its Sels set in buf.
func filterResultMask(
	res engine.ReaderFilterResult, liveRows int, buf *bitmap.Bitmap, mp *mpool.MPool,
) (*bitmap.Bitmap, error) {
	if res.Mask != nil {
		return res.Mask, nil
	}
	if err := buf.InitWithRows(int64(liveRows), res.Sels, mp.Base()); err != nil {
		return nil, err
	}
	return buf, nil
}

// winnersMask sets in buf, a bitmap over a block's rows, the TopN winners.
// TopN returns its winners in row order (their order in the candidate
// selection), so the mask visits them in the order of their distances.
func winnersMask(rows []int64, blockRows int, buf *bitmap.Bitmap, mp *mpool.MPool) error {
	for i, row := range rows {
		if row < 0 || row >= int64(blockRows) || i > 0 && row <= rows[i-1] {
			return moerr.NewInvalidStateNoCtxf("vector Top-K winner row %d is out of order or range", row)
		}
	}
	return buf.InitWithRows(int64(blockRows), rows, mp.Base())
}

func appendVectorTopNDistances(
	outputBat *batch.Batch,
	columnCount int,
	dists []float64,
	mp *mpool.MPool,
) error {
	var distVec *vector.Vector
	if len(outputBat.Vecs) == columnCount {
		distVec = vector.NewVec(types.T_float64.ToType(), mp)
		outputBat.Vecs = append(outputBat.Vecs, distVec)
	} else {
		distVec = outputBat.Vecs[columnCount]
		distVec.CleanOnlyData()
	}
	return vector.AppendFixedList(distVec, dists, nil, mp)
}

// BlockDataReadInner only read data,don't apply deletes.
func BlockDataReadInner(
	ctx context.Context,
	info *objectio.BlockInfo,
	ds engine.DataSource,
	columns []uint16,
	colTypes []types.Type,
	phyAddrColumnPos int,
	ts types.TS,
	selectRows *bitmap.Bitmap, // a storage search result: non-nil means already filtered
	orderByLimit *objectio.IndexReaderTopOp,
	policy fileservice.Policy,
	outputBat *batch.Batch,
	cacheBat *batch.Batch,
	mp *mpool.MPool,
	fs fileservice.FileService,
) (err error) {
	// A filter has already applied appendable visibility and tombstones to
	// selectRows. For the common point/range lookup path, copy only those rows
	// while the cache entries are pinned. Vector TopN still needs the complete
	// source Vector and therefore keeps the existing owned-vector path below.
	var rowsBuf bitmap.Bitmap
	defer rowsBuf.Free()
	if selectRows != nil &&
		(orderByLimit == nil || orderByLimit.OrderedLimit) {
		cacheBat.FreeColumns(mp)
		if orderByLimit != nil {
			selectRows, _, err = handleOrderByLimitOnSelectRows(
				ctx,
				selectRows,
				orderByLimit,
				info,
				phyAddrColumnPos,
				nil,
				&rowsBuf,
				mp,
			)
			if err != nil {
				return err
			}
		}
		var ignored objectio.Bitmap
		ignored, err = materializeBlockData(
			ctx,
			info,
			columns,
			colTypes,
			phyAddrColumnPos,
			selectRows,
			nil,
			policy,
			outputBat,
			mp,
			fs,
		)
		ignored.Release()
		return err
	}

	var (
		deleteMask objectio.Bitmap
		release    func()
	)

	// Normal scans must materialize the complete result, but they do not need
	// an intermediate owned copy of each cached varlen column. Read the output
	// columns and appendable commit-ts in one pinned IOVector, copy once into the
	// output batch, then apply the same persisted/in-memory delete masks as the
	// legacy path.
	if orderByLimit == nil {
		cacheBat.FreeColumns(mp)
		if ds == nil {
			return moerr.NewInvalidInputNoCtx("nil data source for full block read")
		}
		tombstones, tombstoneErr := ds.GetTombstones(objectio.WithoutColumnReadSpec(ctx), &info.BlockID)
		if tombstoneErr != nil {
			tombstones.Release()
			return tombstoneErr
		}
		var visibilityTS *types.TS
		if info.IsAppendable() {
			visibilityTS = &ts
		}
		if deleteMask, err = materializeBlockData(
			ctx,
			info,
			columns,
			colTypes,
			phyAddrColumnPos,
			nil,
			visibilityTS,
			policy,
			outputBat,
			mp,
			fs,
		); err != nil {
			tombstones.Release()
			return err
		}
		if !deleteMask.IsValid() {
			deleteMask = tombstones
		} else {
			deleteMask.Or(tombstones)
			tombstones.Release()
		}
		defer deleteMask.Release()

		if !deleteMask.IsEmpty() {
			for i := range columns {
				if err := outputBat.Vecs[i].ShrinkByMask(deleteMask.Bitmap(), true, 0, mp); err != nil {
					return err
				}
			}
		}
		return nil
	}

	// Persisted vector TopN only needs read access to the complete embedding
	// column. Compute distances while that one cache entry is pinned, then copy
	// only the selected rows from the remaining output columns. Appendable
	// blocks keep the legacy path because their visibility columns participate
	// in the same read lifetime.
	if !orderByLimit.OrderedLimit && !info.IsAppendable() {
		topColPos := int(orderByLimit.ColPos)
		if topColPos < 0 || topColPos >= len(columns) || topColPos == phyAddrColumnPos {
			return moerr.NewInvalidInputNoCtxf(
				"vector topn column position %d is invalid for %d block columns",
				topColPos,
				len(columns),
			)
		}

		inputRows := selectRows
		if inputRows == nil {
			if ds == nil {
				return moerr.NewInvalidInputNoCtx("nil data source for vector topn read")
			}
			tombstones, tombstoneErr := ds.GetTombstones(objectio.WithoutColumnReadSpec(ctx), &info.BlockID)
			if tombstoneErr != nil {
				return tombstoneErr
			}
			defer tombstones.Release()
			if inputRows, err = buildTopInputRows(
				int(info.MetaLocation().Rows()), tombstones, &rowsBuf, mp,
			); err != nil {
				return err
			}
		}

		winners, dists, _, err := ioutil.LoadColumnDataByTopN(
			ctx,
			columns[topColPos],
			colTypes[topColPos],
			fs,
			info.MetaLocation(),
			inputRows,
			orderByLimit,
			mp,
			policy,
		)
		if err != nil {
			return err
		}
		return materializeVectorTopNRows(
			ctx,
			info,
			columns,
			colTypes,
			phyAddrColumnPos,
			topColPos,
			winners,
			dists,
			policy,
			outputBat,
			mp,
			fs,
		)
	}

	// read block data from storage specified by meta location
	if deleteMask, release, err = readBlockData(
		ctx,
		columns,
		colTypes,
		phyAddrColumnPos,
		info,
		ts,
		policy,
		cacheBat,
		mp,
		fs,
	); err != nil {
		return
	}
	defer release()
	defer deleteMask.Release()

	// a non-empty selectRows was already filtered by the pk filter
	if selectRows != nil && !selectRows.IsEmpty() {
		var dists []float64

		// The selected-row fast path above already returned when orderByLimit
		// was nil (or is an ordered-limit); this remaining path is vector TopN.
		selectRows, dists, err = handleOrderByLimitOnSelectRows(
			ctx, selectRows, orderByLimit, info, phyAddrColumnPos, cacheBat, &rowsBuf, mp,
		)
		if err != nil {
			return err
		}

		return fillOutputBatchBySelectedRows(
			info,
			columns,
			phyAddrColumnPos,
			outputBat,
			cacheBat,
			selectRows,
			orderByLimit,
			dists,
			mp,
		)
	}

	tombstones, err := ds.GetTombstones(objectio.WithoutColumnReadSpec(ctx), &info.BlockID)
	if err != nil {
		return
	}

	// merge deletes from tombstones
	if !deleteMask.IsValid() {
		deleteMask = tombstones
	} else {
		deleteMask.Or(tombstones)
		tombstones.Release()
	}

	// Note: it always goes here if no filter or the block is not sorted

	if shouldFallbackOrderedLimitToFullBlockRead(orderByLimit, info) {
		// Ordered-limit pushdown can only prune sorted blocks. Fall back to the
		// normal UnionBatch+Shrink path on unsorted blocks to avoid building
		// full row-index slices that do not eliminate any rows.
		orderByLimit = nil
	}

	// No pre-filter rows, but vector TopN pushdown is requested:
	// apply TopN on live rows (exclude tombstones first), then materialize selected rows.
	if orderByLimit != nil {
		var dists []float64
		selectRows, dists, err = handleOrderByLimitOnLiveRows(
			ctx, orderByLimit, info, phyAddrColumnPos, deleteMask, cacheBat, &rowsBuf, mp,
		)
		if err != nil {
			return err
		}

		return fillOutputBatchBySelectedRows(
			info,
			columns,
			phyAddrColumnPos,
			outputBat,
			cacheBat,
			selectRows,
			orderByLimit,
			dists,
			mp,
		)
	}

	// build rowid column if needed
	if phyAddrColumnPos >= 0 {
		if err = buildRowidColumn(
			info, outputBat.Vecs[phyAddrColumnPos], nil, mp,
		); err != nil {
			return
		}
	}

	loadedColumnPos := 0
	for outputColPos := range columns {
		if outputColPos != phyAddrColumnPos {
			loadedCol := cacheBat.Vecs[loadedColumnPos]
			if err = outputBat.Vecs[outputColPos].UnionBatch(
				loadedCol,
				0,
				loadedCol.Length(),
				nil,
				mp,
			); err != nil {
				break
			}
			loadedColumnPos++
		}
		if !deleteMask.IsEmpty() {
			if err = outputBat.Vecs[outputColPos].ShrinkByMask(deleteMask.Bitmap(), true, 0, mp); err != nil {
				return
			}
		}
	}
	return
}

func materializeVectorTopNRows(
	ctx context.Context,
	info *objectio.BlockInfo,
	columns []uint16,
	colTypes []types.Type,
	phyAddrColumnPos int,
	topColPos int,
	winners []int64,
	dists []float64,
	policy fileservice.Policy,
	outputBat *batch.Batch,
	mp *mpool.MPool,
	fs fileservice.FileService,
) error {
	var rows bitmap.Bitmap
	defer rows.Free()
	if err := winnersMask(winners, int(info.MetaLocation().Rows()), &rows, mp); err != nil {
		return err
	}
	loadColumns := make([]uint16, 0, len(columns)-1)
	loadTypes := make([]types.Type, 0, len(columns)-1)
	destinations := make([]*vector.Vector, 0, len(columns)-1)
	for pos := range columns {
		if pos == phyAddrColumnPos || pos == topColPos {
			continue
		}
		loadColumns = append(loadColumns, columns[pos])
		loadTypes = append(loadTypes, colTypes[pos])
		destinations = append(destinations, outputBat.Vecs[pos])
	}
	if len(loadColumns) > 0 {
		if _, _, err := ioutil.LoadColumnsDataInto(
			ctx,
			loadColumns,
			loadTypes,
			fs,
			info.MetaLocation(),
			destinations,
			&rows,
			nil,
			mp,
			policy,
		); err != nil {
			return err
		}
	}

	outputBat.Vecs[topColPos].CleanOnlyData()
	if phyAddrColumnPos >= 0 {
		if rows.IsEmpty() {
			outputBat.Vecs[phyAddrColumnPos].CleanOnlyData()
		} else if err := buildRowidColumn(
			info,
			outputBat.Vecs[phyAddrColumnPos],
			&rows,
			mp,
		); err != nil {
			return err
		}
	}

	var distVec *vector.Vector
	if len(outputBat.Vecs) == len(columns) {
		distVec = vector.NewVec(types.T_float64.ToType(), mp)
		outputBat.Vecs = append(outputBat.Vecs, distVec)
	} else {
		distVec = outputBat.Vecs[len(columns)]
	}
	return vector.AppendFixedList(distVec, dists, nil, mp)
}

// buildTopInputRows returns the live rows of a block of length rows, the rows
// deleteMask leaves, set in out. It returns nil, meaning every row, when no
// row is deleted, and an empty bitmap when every row is.
func buildTopInputRows(
	length int, deleteMask objectio.Bitmap, out *bitmap.Bitmap, mp *mpool.MPool,
) (*bitmap.Bitmap, error) {
	if length <= 0 || deleteMask.IsEmpty() {
		return nil, nil
	}
	if err := liveRowsMask(length, deleteMask, out, mp); err != nil {
		return nil, err
	}
	return out, nil
}

// liveRowsMask sets in out the rows of [0, length) that deleteMask leaves.
func liveRowsMask(length int, deleteMask objectio.Bitmap, out *bitmap.Bitmap, mp *mpool.MPool) error {
	if err := out.InitWithSize(int64(length), mp.Base()); err != nil {
		return err
	}
	out.AddRange(0, uint64(length))
	if !deleteMask.IsEmpty() {
		out.AndNot(deleteMask.Bitmap())
	}
	return nil
}

func excludePhyAddrColumn(
	colIndexes []uint16, colTypes []types.Type, phyAddrColumnPos int,
) ([]uint16, []types.Type) {
	if phyAddrColumnPos < 0 {
		return colIndexes, colTypes
	}
	idxes := make([]uint16, 0, len(colTypes)-1)
	typs := make([]types.Type, 0, len(colTypes)-1)
	idxes = append(idxes, colIndexes[:phyAddrColumnPos]...)
	idxes = append(idxes, colIndexes[phyAddrColumnPos+1:]...)
	typs = append(typs, colTypes[:phyAddrColumnPos]...)
	typs = append(typs, colTypes[phyAddrColumnPos+1:]...)
	return idxes, typs
}

// buildRowidColumn appends the rowids of the rows set in sels, or of every
// row of the block when sels is nil.
func buildRowidColumn(
	info *objectio.BlockInfo,
	vec *vector.Vector,
	sels *bitmap.Bitmap,
	m *mpool.MPool,
) (err error) {
	if sels == nil {
		return objectio.ConstructRowidColumnTo(
			vec,
			&info.BlockID,
			0,
			info.MetaLocation().Rows(),
			m,
		)
	}
	return objectio.ConstructRowidColumnToWithMask(vec, &info.BlockID, sels, m)
}

// This func load columns from storage of specified column indexes
// No memory copy, the loaded data is directly stored in cacheBat, whose vectors
// are created here when it has too few
// if `phyAddrColumnPos` >= 0, it means one of the columns is the physical address column,
// which is not loaded from storage, but generated by the blockid and rowid. We should exclude it.
// `release` is a function to release the pinned memory cache
// Example 1:
// colIndexes = [0, 1, 2, 3], phyAddrColumnPos = 2
// 1) exclude the physical address column => [0, 1, 3]
// 2) load columns [0, 1, 3] from storage into cacheBat[0, 1, 2]
// Example 2:
// colIndexes = [0, 1, 2, 3], phyAddrColumnPos = -1
// load columns [0, 1, 2, 3] from storage into cacheBat.Vecs[0, 1, 2, 3]
func readBlockData(
	ctx context.Context,
	colIndexes []uint16,
	colTypes []types.Type,
	phyAddrColumnPos int,
	info *objectio.BlockInfo,
	ts types.TS,
	policy fileservice.Policy,
	cacheBat *batch.Batch,
	m *mpool.MPool,
	fs fileservice.FileService,
) (
	deleteMask objectio.Bitmap,
	release func(),
	err error,
) {
	cacheBat.FreeColumns(m)
	ensureCacheVectors(cacheBat, len(colIndexes), info.IsAppendable())

	idxes, typs := excludePhyAddrColumn(colIndexes, colTypes, phyAddrColumnPos)

	readColumns := func(
		cols []uint16,
		cacheBat2 *batch.Batch,
	) (err2 error) {
		if len(cols) == 0 && phyAddrColumnPos >= 0 {
			// only read rowid column on non appendable block, return early
			release = func() {}
			return
		}

		release, _, err2 = ioutil.LoadColumns(
			ctx, cols, typs, fs, info.MetaLocation(), cacheBat2, m, policy,
		)
		return
	}

	readABlkColumns := func(
		cols []uint16,
		cacheBat2 *batch.Batch,
	) (
		deletes objectio.Bitmap,
		err2 error,
	) {
		// Appendable blocks are filtered by both MVCC special columns. The
		// object reader synthesizes a NULL abort vector for old commitTS-only
		// objects, which is interpreted as "no aborted rows".
		cols = append(cols, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT)
		typs = append(typs, objectio.TSType, types.T_bool.ToType())

		if err2 = readColumns(
			cols, cacheBat2,
		); err2 != nil {
			return
		}

		deletes = objectio.GetReusableBitmap()

		t0 := time.Now()
		abortVec := cacheBat2.Vecs[len(cols)-1]
		commits := vector.MustFixedColWithTypeCheck[types.TS](cacheBat2.Vecs[len(cols)-2])
		var aborts []bool
		if !abortVec.IsConstNull() {
			aborts = vector.MustFixedColWithTypeCheck[bool](abortVec)
		}
		for i := 0; i < len(commits); i++ {
			if commits[i].GT(&ts) || (aborts != nil && aborts[i]) {
				deletes.Add(uint64(i))
			}
		}
		logutil.Debugf(
			"blockread %s scan filter cost %v: base %s filter out %v\n ",
			info.BlockID.String(),
			time.Since(t0),
			ts.ToString(),
			deletes.Count(),
		)
		return
	}

	if info.IsAppendable() {
		deleteMask, err = readABlkColumns(idxes, cacheBat)
	} else {
		err = readColumns(idxes, cacheBat)
	}

	return
}

// ensureCacheVectors makes room in cacheBat, which holds no rows, for columns
// columns and, of an appendable block, its two visibility columns. It keeps
// the vectors cacheBat has.
func ensureCacheVectors(cacheBat *batch.Batch, columns int, appendable bool) {
	if appendable {
		columns += 2
	}
	switch have := len(cacheBat.Vecs); {
	case have >= columns:
	case have == 0:
		cacheBat.InitVectors(columns)
	default:
		var more batch.Batch
		more.InitVectors(columns - have)
		cacheBat.Vecs = append(cacheBat.Vecs, more.Vecs...)
	}
}

// handleOrderByLimitOnSelectRows applies the limit or vector TopN to a
// storage selection. The result is selectRows itself when the limit keeps
// every row, or is set in out.
func handleOrderByLimitOnSelectRows(
	ctx context.Context,
	selectRows *bitmap.Bitmap,
	orderByLimit *objectio.IndexReaderTopOp,
	info *objectio.BlockInfo,
	phyAddrColumnPos int,
	cacheBat *batch.Batch,
	out *bitmap.Bitmap,
	mp *mpool.MPool,
) (*bitmap.Bitmap, []float64, error) {
	if orderByLimit.OrderedLimit {
		if info == nil || !info.IsSorted() || uint64(selectRows.Count()) <= orderByLimit.Limit {
			return selectRows, nil, nil
		}
		if err := out.InitWith(selectRows, mp.Base()); err != nil {
			return nil, nil, err
		}
		keepLimit(out, int(orderByLimit.Limit), orderByLimit.Desc)
		return out, nil, nil
	}

	vecColPos := orderByLimit.ColPos
	if phyAddrColumnPos >= 0 && vecColPos > int32(phyAddrColumnPos) {
		vecColPos--
	}
	vecCol := cacheBat.Vecs[vecColPos]

	winners, dists, err := HandleOrderByLimitOnIVFFlatIndex(ctx, selectRows, vecCol, orderByLimit)
	if err != nil {
		return nil, nil, err
	}
	if err = winnersMask(winners, vecCol.Length(), out, mp); err != nil {
		return nil, nil, err
	}
	return out, dists, nil
}

// handleOrderByLimitOnLiveRows applies the limit or vector TopN to the rows
// deleteMask leaves. The result is set in out.
func handleOrderByLimitOnLiveRows(
	ctx context.Context,
	orderByLimit *objectio.IndexReaderTopOp,
	info *objectio.BlockInfo,
	phyAddrColumnPos int,
	deleteMask objectio.Bitmap,
	cacheBat *batch.Batch,
	out *bitmap.Bitmap,
	mp *mpool.MPool,
) (*bitmap.Bitmap, []float64, error) {
	vecColPos := orderByLimit.ColPos
	if phyAddrColumnPos >= 0 && vecColPos > int32(phyAddrColumnPos) {
		vecColPos--
	}
	if orderByLimit.OrderedLimit {
		rowCount := 0
		if int(vecColPos) < len(cacheBat.Vecs) {
			rowCount = cacheBat.Vecs[vecColPos].Length()
		} else if info != nil {
			rowCount = int(info.MetaLocation().Rows())
		}
		if err := buildOrderedLiveRows(
			rowCount, deleteMask, orderByLimit, info != nil && info.IsSorted(), out, mp,
		); err != nil {
			return nil, nil, err
		}
		return out, nil, nil
	}

	vecCol := cacheBat.Vecs[vecColPos]
	var liveBuf bitmap.Bitmap
	defer liveBuf.Free()
	live, err := buildTopInputRows(vecCol.Length(), deleteMask, &liveBuf, mp)
	if err != nil {
		return nil, nil, err
	}
	winners, dists, err := HandleOrderByLimitOnIVFFlatIndex(ctx, live, vecCol, orderByLimit)
	if err != nil {
		return nil, nil, err
	}
	if err = winnersMask(winners, vecCol.Length(), out, mp); err != nil {
		return nil, nil, err
	}
	return out, dists, nil
}

func shouldFallbackOrderedLimitToFullBlockRead(
	orderByLimit *objectio.IndexReaderTopOp,
	info *objectio.BlockInfo,
) bool {
	return orderByLimit != nil && orderByLimit.OrderedLimit && (info == nil || !info.IsSorted())
}

// buildOrderedLiveRows sets in out the live rows of a block of rowCount rows
// that an ordered limit reads: on a sorted block the first (or, descending,
// the last) Limit live rows, else every live row.
func buildOrderedLiveRows(
	rowCount int,
	deleteMask objectio.Bitmap,
	orderByLimit *objectio.IndexReaderTopOp,
	isSorted bool,
	out *bitmap.Bitmap,
	mp *mpool.MPool,
) error {
	if err := liveRowsMask(max(rowCount, 0), deleteMask, out, mp); err != nil {
		return err
	}
	if isSorted && orderByLimit.Limit > 0 && orderByLimit.Limit < uint64(rowCount) {
		keepLimit(out, int(orderByLimit.Limit), orderByLimit.Desc)
	}
	return nil
}

// keepLimit keeps the first limit set rows of rows, or the last limit when
// desc.
func keepLimit(rows *bitmap.Bitmap, limit int, desc bool) {
	if !desc {
		rows.KeepFirstN(limit)
		return
	}
	skip := rows.Count() - limit
	itr := rows.IteratorValue()
	for ; skip > 0 && itr.HasNext(); skip-- {
		rows.Remove(itr.Next())
	}
}
