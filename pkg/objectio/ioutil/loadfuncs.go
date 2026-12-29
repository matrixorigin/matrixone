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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

// LoadColumnsData reads columns into the vectors of cacheBat, in order, and
// sets its row count. The vectors are read-only references to the cache or, for
// validated varlen data, copies in m. Vectors past the columns stay empty.
// release frees the columns and ends the batch's validity; the caller may then
// read into it again.
func LoadColumnsData(
	ctx context.Context,
	columns []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	cacheBat *batch.Batch, // cacheBat.Allocated() must be 0
	m *mpool.MPool,
	policy fileservice.Policy,
) (dataMeta objectio.ObjectDataMeta, release func(), fromCache bool, err error) {
	var meta objectio.ObjectMeta
	if meta, err = objectio.FastLoadObjectMeta(ctx, &location, false, fs); err != nil {
		return
	}
	dataMeta = meta.MustGetMeta(objectio.SchemaData)
	policy = sparseBlockReadPolicy(ctx, location, columns, meta, policy)
	release, fromCache, err = LoadColumnsDataFromMeta(
		ctx, dataMeta, columns, typs, fs, location, cacheBat, m, policy,
	)
	return
}

// LoadColumnsDataFromMeta reads columns using the already loaded data metadata
// for location. Its release and ownership are the same as LoadColumnsData.
func LoadColumnsDataFromMeta(
	ctx context.Context,
	dataMeta objectio.ObjectDataMeta,
	columns []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	cacheBat *batch.Batch,
	m *mpool.MPool,
	policy fileservice.Policy,
) (release func(), fromCache bool, err error) {
	var vectors fileservice.IOVector
	name := location.Name().UnsafeString()
	if vectors, err = objectio.ReadOneBlock(
		ctx,
		&dataMeta,
		name,
		location.ID(),
		columns,
		typs,
		m,
		fs,
		policy,
	); err != nil {
		return
	}
	// fromCache is true only when every entry was served from cache.
	fromCache = len(vectors.Entries) > 0
	for _, entry := range vectors.Entries {
		if !entry.WasFromCache() {
			fromCache = false
			break
		}
	}
	// release captures neither cacheBat, which may be the caller's local
	// variable, nor vectors: both would move to the heap.
	entries, vecs := vectors.Entries, cacheBat.Vecs
	release = func() {
		(&fileservice.IOVector{Entries: entries}).Release()
		for _, vec := range vecs {
			vec.Free(m)
		}
	}
	for i := range columns {
		if err = objectio.MustVectorToCachedWithMpool(cacheBat.Vecs[i], vectors.Entries[i].CachedData, m); err != nil {
			logutil.Errorf("LoadColumnsData %s error: %v", location.String(), err.Error())
			release()
			release = nil
			return
		}
	}
	if len(columns) > 0 {
		cacheBat.SetRowCount(vecs[0].Length())
	}
	return
}

func readColumnsData(
	ctx context.Context,
	columns []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	extraTSColumn *uint16,
	m *mpool.MPool,
	policy fileservice.Policy,
) (ioVectors fileservice.IOVector, fromCache bool, err error) {
	if len(columns) != len(typs) {
		return ioVectors, false, moerr.NewInvalidInputNoCtxf(
			"object column count %d does not match type count %d",
			len(columns), len(typs),
		)
	}
	if len(columns) == 0 && extraTSColumn == nil {
		return
	}

	readColumns := columns
	readTypes := typs
	if extraTSColumn != nil {
		readColumns = make([]uint16, len(columns), len(columns)+2)
		copy(readColumns, columns)
		readColumns = append(readColumns, *extraTSColumn, objectio.SEQNUM_ABORT)
		readTypes = make([]types.Type, len(typs), len(typs)+2)
		copy(readTypes, typs)
		readTypes = append(readTypes, objectio.TSType, types.T_bool.ToType())
	}

	meta, err := objectio.FastLoadObjectMeta(ctx, &location, false, fs)
	if err != nil {
		return ioVectors, false, err
	}
	name := location.Name().UnsafeString()
	dataMeta := meta.MustGetMeta(objectio.SchemaData)
	policy = sparseBlockReadPolicy(ctx, location, readColumns, meta, policy)
	ioVectors, err = objectio.ReadOneBlock(
		ctx, &dataMeta, name, location.ID(), readColumns, readTypes, m, fs, policy, objectio.ShareInFlightArray,
	)
	if err != nil {
		return ioVectors, false, err
	}
	fromCache = len(ioVectors.Entries) > 0
	for i := range ioVectors.Entries {
		if !ioVectors.Entries[i].WasFromCache() {
			fromCache = false
			break
		}
	}
	return
}

// LoadColumnsDataInto reads a block while its FileService cache entries are
// pinned and materializes directly into caller-owned destination Vectors. A
// nil rows copies every row; a non-nil rows copies only the rows set in it.
//
// visibilityTS is non-nil for appendable blocks. In that case the internal
// commit-ts column is read in the same IOVector and rows newer than the
// snapshot are returned in deleteMask. The commit-ts Vector never escapes this
// scoped read. On an allocation or decode error, destinations may contain a
// successfully materialized prefix; ownership remains with the caller.
func LoadColumnsDataInto(
	ctx context.Context,
	columns []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	destinations []*vector.Vector,
	rows *bitmap.Bitmap,
	visibilityTS *types.TS,
	m *mpool.MPool,
	policy fileservice.Policy,
) (deleteMask objectio.Bitmap, fromCache bool, err error) {
	return loadColumnsDataInto(ctx, columns, typs, fs, location, destinations,
		rows, visibilityTS, m, policy, false, nil, nil)
}

// WithDictOutput marks the reads made under ctx to keep dictionary-coded
// columns coded: LoadColumnsDataIntoReadonly copies a DICT cache entry as an
// owned DICT vector instead of expanding its rows, and the exact-scan filter
// compacts a DICT column's codes. Only readers whose consumers take DICT
// vectors natively set it.
func WithDictOutput(ctx context.Context) context.Context {
	return objectio.WithDictOutput(ctx)
}

func dictOutput(ctx context.Context) bool {
	return objectio.DictOutput(ctx)
}

// LoadColumnsDataIntoReadonly materializes complete, non-appendable columns
// into empty destinations. Varlen payloads get a fresh, exactly-sized owned
// area (stale scratch capacity is retired first) so one block's leftover
// capacity does not count against the next block's budget. Selected rows and
// appendable visibility keep LoadColumnsDataInto's owned path. Under
// WithDictOutput, a DICT column stays coded.
func LoadColumnsDataIntoReadonly(
	ctx context.Context,
	columns []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	destinations []*vector.Vector,
	m *mpool.MPool,
	policy fileservice.Policy,
) (fromCache bool, err error) {
	_, fromCache, err = loadColumnsDataInto(ctx, columns, typs, fs, location,
		destinations, nil, nil, m, policy, true, nil, nil)
	return
}

// LoadColumnsDataIntoBorrowed borrows only entries with ObjectIO's immutable
// validation capability and an admitted per-column borrow policy. A nil policy
// preserves full borrowing; an incompatible policy conservatively copies owned.
// pins takes the cache pins of every borrowed destination for the lender, the
// producer that published the destinations (for a scan, its reader request):
// the producer releases them when it reuses or drops those vectors. Nil pins
// copy every column.
func LoadColumnsDataIntoBorrowed(ctx context.Context, columns []uint16, typs []types.Type, fs fileservice.FileService, location objectio.Location, destinations []*vector.Vector, m *mpool.MPool, policy fileservice.Policy, allowBorrow []bool, pins *objectio.CachePins) (bool, error) {
	_, hit, err := loadColumnsDataInto(ctx, columns, typs, fs, location, destinations, nil, nil, m, policy, false, pins, allowBorrow)
	return hit, err
}

// destinationMP returns the pool a load into vec must use: vec's own pool.
// An empty read-only vec is first turned into an owned vector of m.
func destinationMP(vec *vector.Vector, m *mpool.MPool) *mpool.MPool {
	if vec.IsReadOnly() && vec.Length() == 0 && m != nil {
		typ := *vec.GetType()
		vec.Free(nil)
		vec.InitVec(typ, m)
	}
	if mp := vec.MPool(); mp != nil {
		return mp
	}
	return m
}

func loadColumnsDataInto(
	ctx context.Context,
	columns []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	destinations []*vector.Vector,
	rows *bitmap.Bitmap,
	visibilityTS *types.TS,
	m *mpool.MPool,
	policy fileservice.Policy,
	readonlyArea bool,
	pins *objectio.CachePins,
	allowBorrow []bool,
) (deleteMask objectio.Bitmap, fromCache bool, err error) {
	if len(columns) != len(destinations) {
		err = moerr.NewInvalidInputNoCtxf(
			"object column count %d does not match destination count %d",
			len(columns), len(destinations),
		)
		return
	}
	if len(columns) != len(typs) {
		err = moerr.NewInvalidInputNoCtxf(
			"object column count %d does not match type count %d",
			len(columns), len(typs),
		)
		return
	}
	for i := range destinations {
		if destinations[i] == nil {
			err = moerr.NewInvalidInputNoCtxf("nil destination for object column %d", columns[i])
			return
		}
		if readonlyArea && destinations[i].Length() != 0 {
			err = moerr.NewInvalidInputNoCtxf("readonly destination for object column %d is not empty", columns[i])
			return
		}
	}
	if (len(columns) > 0 || visibilityTS != nil) && m == nil {
		err = moerr.NewInvalidInputNoCtx("nil mpool for object column materialization")
		return
	}
	keepDict := readonlyArea && dictOutput(ctx)
	if visibilityTS != nil && rows != nil {
		err = moerr.NewInvalidInputNoCtx("selected-row materialization cannot return a block-coordinate visibility mask")
		return
	}
	var commitTSColumn *uint16
	if visibilityTS != nil {
		column := uint16(objectio.SEQNUM_COMMITTS)
		commitTSColumn = &column
	}
	ioVectors, fromCache, err := readColumnsData(
		ctx,
		columns,
		typs,
		fs,
		location,
		commitTSColumn,
		m,
		policy,
	)
	if err != nil {
		return deleteMask, false, err
	}
	defer objectio.ReleaseIOVector(&ioVectors)
	defer func() {
		if err != nil {
			deleteMask.Release()
			deleteMask = objectio.NullBitmap
		}
	}()

	if visibilityTS != nil {
		var commits vector.Vector
		if err = objectio.MustVectorToCached(
			&commits,
			ioVectors.Entries[len(columns)].CachedData,
			m,
		); err != nil {
			return
		}
		defer commits.Free(m)
		if commits.GetType().Oid != types.T_TS || commits.IsConstNull() {
			err = moerr.NewInvalidInputNoCtx("object commit-ts column is unavailable")
			return
		}
		var aborts vector.Vector
		if err = objectio.MustVectorToCached(
			&aborts,
			ioVectors.Entries[len(columns)+1].CachedData,
			m,
		); err != nil {
			return
		}
		defer aborts.Free(m)
		hasAborts := !aborts.IsConstNull()
		if hasAborts && (aborts.GetType().Oid != types.T_bool || aborts.Length() != commits.Length()) {
			err = moerr.NewInvalidInputNoCtx("object abort column is unavailable")
			return
		}

		deleteMask = objectio.GetReusableBitmap()
		for i := 0; i < commits.Length(); i++ {
			if commits.IsNull(uint64(i)) {
				err = moerr.NewInvalidInputNoCtxf("object commit-ts row %d is null", i)
				return
			}
			if hasAborts && aborts.IsNull(uint64(i)) {
				err = moerr.NewInvalidInputNoCtxf("object abort row %d is null", i)
				return
			}
			commit := vector.GetFixedAtNoTypeCheck[types.TS](&commits, i)
			if commit.GT(visibilityTS) ||
				(hasAborts && vector.GetFixedAtNoTypeCheck[bool](&aborts, i)) {
				deleteMask.Add(uint64(i))
			}
		}
	}

	for i := range columns {
		// A destination is filled through its own pool. An empty read-only
		// destination (a column borrowed by an earlier block) becomes an owned
		// vector of m again.
		dm := destinationMP(destinations[i], m)
		if pins != nil && (allowBorrow == nil || len(allowBorrow) == len(columns) && allowBorrow[i]) {
			var borrowed bool
			borrowed, err = objectio.TryBorrowCachedVector(destinations[i], ioVectors.Entries[i].CachedData, dm, pins)
			if err != nil {
				return
			}
			if borrowed {
				continue
			}
			err = objectio.CopyCachedVectorAll(destinations[i], ioVectors.Entries[i].CachedData, destinationMP(destinations[i], dm))
		} else if readonlyArea && keepDict {
			err = objectio.CopyCachedVectorAllReadonlyDict(
				destinations[i],
				ioVectors.Entries[i].CachedData,
				dm,
			)
		} else if readonlyArea {
			err = objectio.CopyCachedVectorAllReadonly(
				destinations[i],
				ioVectors.Entries[i].CachedData,
				dm,
			)
		} else if rows == nil {
			err = objectio.CopyCachedVectorAll(
				destinations[i],
				ioVectors.Entries[i].CachedData,
				dm,
			)
		} else {
			err = objectio.CopyCachedVectorMask(
				destinations[i],
				ioVectors.Entries[i].CachedData,
				rows,
				dm,
			)
		}
		if err != nil {
			logutil.Errorf("LoadColumnsDataInto %s error: %v", location.String(), err)
			return
		}
	}
	return
}

// LoadColumnDataBySearch executes a fixed supported varlen search while the
// cache entry is pinned and sets the visible matching rows in out, which the
// caller owns (see objectio.SearchCachedVector). The cache-backed Vector
// remains private to ObjectIO.
func LoadColumnDataBySearch(
	ctx context.Context,
	column uint16,
	typ types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	search *objectio.ReadFilterSearch,
	sorted bool,
	visibilityTS *types.TS,
	out *bitmap.Bitmap,
	m *mpool.MPool,
	policy fileservice.Policy,
) (fromCache bool, err error) {
	if m == nil {
		return false, moerr.NewInvalidInputNoCtx("nil mpool for object column search")
	}
	var commitTSColumn *uint16
	if visibilityTS != nil {
		column := uint16(objectio.SEQNUM_COMMITTS)
		commitTSColumn = &column
	}
	ioVectors, fromCache, err := readColumnsData(
		ctx,
		[]uint16{column},
		[]types.Type{typ},
		fs,
		location,
		commitTSColumn,
		m,
		policy,
	)
	if err != nil {
		return false, err
	}
	defer objectio.ReleaseIOVector(&ioVectors)

	if err = objectio.SearchCachedVector(
		ioVectors.Entries[0],
		search,
		sorted,
		out,
		m,
	); err != nil {
		return false, err
	}
	if visibilityTS != nil && !out.IsEmpty() {
		if err = objectio.FilterCachedRowsByCommitTSAndAbort(
			ioVectors.Entries[1].CachedData,
			ioVectors.Entries[2].CachedData,
			out,
			*visibilityTS,
		); err != nil {
			return false, err
		}
	}
	return
}

// LoadColumnDataByTopN computes vector TopN while the FileService cache entry
// is pinned. The cached Vector remains private to ObjectIO and only row
// coordinates plus distances escape this function.
func LoadColumnDataByTopN(
	ctx context.Context,
	column uint16,
	typ types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	selectRows *bitmap.Bitmap,
	orderByLimit *objectio.IndexReaderTopOp,
	m *mpool.MPool,
	policy fileservice.Policy,
) (sels []int64, dists []float64, fromCache bool, err error) {
	return objectio.ReadColumnTopN(ctx, column, typ, fs, location, selectRows, orderByLimit, m, policy)
}

// LoadColumnsDataIntoAndTopN reads residual-filter columns, the vector order
// column, and deferred result columns in one ObjectIO request. Filter columns
// are copied before selectTopRows is invoked. The vector and deferred columns
// stay borrowed from pinned cache entries; after TopN only winner rows from the
// deferred columns are copied into caller-owned destinations.
//
// materializeRows (nil: every row) and the rows selectTopRows sets use
// physical block coordinates. selectTopRows sets the TopN candidates in a
// cleared bitmap over the block that this function owns.
func LoadColumnsDataIntoAndTopN(
	ctx context.Context,
	columns []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	destinations []*vector.Vector,
	materializeRows *bitmap.Bitmap,
	topColumn uint16,
	topType types.Type,
	deferredColumns []uint16,
	deferredTypes []types.Type,
	deferredDestinations []*vector.Vector,
	selectTopRows func(*bitmap.Bitmap) error,
	orderByLimit *objectio.IndexReaderTopOp,
	m *mpool.MPool,
	policy fileservice.Policy,
) (sels []int64, dists []float64, fromCache bool, err error) {
	if len(columns) != len(typs) || len(columns) != len(destinations) {
		return nil, nil, false, moerr.NewInvalidInputNoCtxf(
			"object filter column count %d does not match type count %d or destination count %d",
			len(columns), len(typs), len(destinations),
		)
	}
	if len(deferredColumns) != len(deferredTypes) ||
		len(deferredColumns) != len(deferredDestinations) {
		return nil, nil, false, moerr.NewInvalidInputNoCtxf(
			"deferred object column count %d does not match type count %d or destination count %d",
			len(deferredColumns), len(deferredTypes), len(deferredDestinations),
		)
	}
	if len(columns) == 0 {
		return nil, nil, false, moerr.NewInvalidInputNoCtx("no object filter columns for fused topn")
	}
	if selectTopRows == nil || orderByLimit == nil {
		return nil, nil, false, moerr.NewInvalidInputNoCtx("nil fused object topn input")
	}
	if m == nil {
		return nil, nil, false, moerr.NewInvalidInputNoCtx("nil mpool for fused object topn")
	}
	for i := range columns {
		if destinations[i] == nil {
			return nil, nil, false, moerr.NewInvalidInputNoCtxf(
				"nil destination for object column %d", columns[i],
			)
		}
		if columns[i] == topColumn {
			return nil, nil, false, moerr.NewInvalidInputNoCtxf(
				"object topn column %d is also a filter column", topColumn,
			)
		}
	}
	for i := range deferredColumns {
		if deferredDestinations[i] == nil {
			return nil, nil, false, moerr.NewInvalidInputNoCtxf(
				"nil destination for deferred object column %d", deferredColumns[i],
			)
		}
		if deferredColumns[i] == topColumn {
			return nil, nil, false, moerr.NewInvalidInputNoCtxf(
				"object topn column %d is also a deferred column", topColumn,
			)
		}
		for _, filterColumn := range columns {
			if deferredColumns[i] == filterColumn {
				return nil, nil, false, moerr.NewInvalidInputNoCtxf(
					"deferred object column %d is also a filter column", deferredColumns[i],
				)
			}
		}
	}

	readColumns := make([]uint16, len(columns)+1+len(deferredColumns))
	copy(readColumns, columns)
	readColumns[len(columns)] = topColumn
	copy(readColumns[len(columns)+1:], deferredColumns)
	readTypes := make([]types.Type, len(typs)+1+len(deferredTypes))
	copy(readTypes, typs)
	readTypes[len(typs)] = topType
	copy(readTypes[len(typs)+1:], deferredTypes)

	read, err := objectio.ReadBlockForTopN(ctx, readColumns, readTypes, fs, location,
		len(columns), orderByLimit, m, policy)
	if err != nil {
		return nil, nil, false, err
	}
	defer read.Release()
	fromCache = read.FromCache()
	for i := range columns {
		if materializeRows == nil {
			err = objectio.CopyCachedVectorAll(
				destinations[i], read.Entry(i).CachedData, m,
			)
		} else {
			err = objectio.CopyCachedVectorMask(
				destinations[i], read.Entry(i).CachedData, materializeRows, m,
			)
		}
		if err != nil {
			return nil, nil, false, err
		}
	}

	var selectedRows bitmap.Bitmap
	defer selectedRows.Free()
	if err = selectedRows.InitWithSize(int64(location.Rows()), m.Base()); err != nil {
		return nil, nil, false, err
	}
	if err = selectTopRows(&selectedRows); err != nil {
		return nil, nil, false, err
	}
	sels, dists, err = read.TopN(ctx, &selectedRows)
	if err != nil {
		return nil, nil, false, err
	}
	deferredOffset := len(columns) + 1
	for i := range deferredColumns {
		err = objectio.CopyCachedVectorRows(
			deferredDestinations[i],
			read.Entry(deferredOffset+i).CachedData,
			sels,
			m,
		)
		if err != nil {
			return nil, nil, false, err
		}
	}
	return sels, dists, fromCache, err
}

// LoadColumnDataBySearchAndCheckTS searches a varlen column and checks whether
// any selected row's requested commit timestamp lies in (from, to].
func LoadColumnDataBySearchAndCheckTS(
	ctx context.Context,
	column uint16,
	typ types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	search *objectio.ReadFilterSearch,
	sorted bool,
	commitTSColumn uint16,
	from, to types.TS,
	m *mpool.MPool,
	policy fileservice.Policy,
) (matched bool, usable bool, fromCache bool, err error) {
	if m == nil {
		err = moerr.NewInvalidInputNoCtx("nil mpool for object column search")
		return
	}
	ioVectors, fromCache, err := readColumnsData(
		ctx,
		[]uint16{column, commitTSColumn, objectio.SEQNUM_ABORT},
		[]types.Type{typ, objectio.TSType, types.T_bool.ToType()},
		fs,
		location,
		nil,
		m,
		policy,
	)
	if err != nil {
		return false, false, false, err
	}
	defer objectio.ReleaseIOVector(&ioVectors)

	var rows bitmap.Bitmap
	defer rows.Free()
	if err = objectio.SearchCachedVector(
		ioVectors.Entries[0],
		search,
		sorted,
		&rows,
		m.Base(),
	); err != nil {
		return false, false, false, err
	}
	if rows.IsEmpty() {
		return false, true, fromCache, nil
	}
	matched, usable, err = objectio.AnyCachedTSInRangeWithAbort(
		ioVectors.Entries[1].CachedData,
		ioVectors.Entries[2].CachedData,
		&rows,
		from,
		to,
	)
	return
}

func LoadColumnsData2(
	ctx context.Context,
	cols []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	policy fileservice.Policy,
	needCopy bool,
	vPool *vector.VectorPool,
) (vectors []*vector.Vector, release func(), err error) {
	return loadColumnsData2(ctx, cols, typs, fs, location, policy, needCopy, vPool, nil)
}

// BorrowColumns loads columns as read-only views of the file cache, also those
// of strings, which LoadColumns2 copies. They must not be changed, and not be
// used after release.
func BorrowColumns(
	ctx context.Context,
	cols []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	policy fileservice.Policy,
) (vectors []*vector.Vector, release func(), err error) {
	return loadColumnsData2(ctx, cols, typs, fs, location, policy, false, nil, new(objectio.CachePins))
}

func loadColumnsData2(
	ctx context.Context,
	cols []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	policy fileservice.Policy,
	needCopy bool,
	vPool *vector.VectorPool,
	pins *objectio.CachePins,
) (vectors []*vector.Vector, release func(), err error) {
	var meta objectio.ObjectMeta
	var ioVectors fileservice.IOVector
	if meta, err = objectio.FastLoadObjectMeta(ctx, &location, false, fs); err != nil {
		return
	}
	name := location.Name()
	dataMeta := meta.MustGetMeta(objectio.SchemaData)
	if ioVectors, err = objectio.ReadOneBlock(ctx, &dataMeta, name.UnsafeString(), location.ID(),
		cols, typs, nil, fs, policy, objectio.BindTransientColumns); err != nil {
		return
	}
	vectors = make([]*vector.Vector, len(cols))
	// A DICT column is bound against the vector pool's mpool; dicts are
	// freed with it once the zero-copy vectors are done.
	m := objectio.DictPool()
	if vPool != nil {
		m = vPool.GetMPool()
	}
	var dicts []*vector.Vector
	defer func() {
		if needCopy || err != nil {
			// needCopy: caller owns copied vectors; IOVector can be freed now.
			// err != nil: clean up IOVector internally so callers don't have
			// to call release on error paths.
			freeCachedDicts(dicts, m)
			pins.Release()
			objectio.ReleaseIOVector(&ioVectors)
			return
		}
		// needCopy=false, success: caller must call release to free IOVector
		// after it is done with the zero-copy vectors.
		release = func() {
			freeCachedDicts(dicts, m)
			pins.Release()
			objectio.ReleaseIOVector(&ioVectors)
		}
	}()
	for i := range cols {
		data := ioVectors.Entries[i].CachedData
		if needCopy {
			vectors[i], err = objectio.CloneCachedVector(data, vPool)
		} else {
			var v vector.Vector
			borrowed := false
			if pins != nil {
				v.SetType(typs[i])
				borrowed, err = objectio.TryBorrowCachedVector(&v, data, m, pins)
			}
			if err == nil && !borrowed {
				err = objectio.MustVectorToCached(&v, data, m)
			}
			if err == nil {
				vectors[i] = &v
				dicts = appendCachedDict(dicts, &v)
			}
		}
		if err != nil {
			// Borrowed dictionaries are released with the IOVector above.
			if needCopy {
				for _, col := range vectors[:i] {
					vector.ReleaseVector(col)
				}
			}
			vectors = nil
			return
		}
	}
	return
}

func LoadTombstoneColumns(
	ctx context.Context,
	cols []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	cacheBat *batch.Batch, // cacheBat.Allocated() must be 0
	m *mpool.MPool,
	policy fileservice.Policy,
) (meta objectio.ObjectDataMeta, release func(), err error) {
	meta, release, _, err = LoadColumnsData(
		ctx, cols, typs, fs, location, cacheBat, m, policy,
	)
	return
}

func LoadColumns(
	ctx context.Context,
	cols []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	cacheBat *batch.Batch, // Allocated() must be 0
	m *mpool.MPool,
	policy fileservice.Policy,
) (release func(), fromCache bool, err error) {
	_, release, fromCache, err = LoadColumnsData(
		ctx, cols, typs, fs, location, cacheBat, m, policy,
	)
	return
}

// LoadColumns2 returns read-only columns valid until the caller calls release.
// With needCopy, the caller owns the clones from vPool and must return them
// with vector.ReleaseVector. In that case release is nil.
func LoadColumns2(
	ctx context.Context,
	cols []uint16,
	typs []types.Type,
	fs fileservice.FileService,
	location objectio.Location,
	policy fileservice.Policy,
	needCopy bool,
	vPool *vector.VectorPool,
) (vectors []*vector.Vector, release func(), err error) {
	return LoadColumnsData2(ctx, cols, typs, fs, location, policy, needCopy, vPool)
}

func LoadOneBlock(
	ctx context.Context,
	fs fileservice.FileService,
	key objectio.Location,
	metaType objectio.DataMetaType,
) (*batch.Batch, uint16, error) {
	bat, sortKey, _, err := LoadOneBlockWithSpecialLayout(ctx, fs, key, metaType)
	return bat, sortKey, err
}

// LoadOneBlockWithSpecialLayout returns the physical special-column layout
// alongside the loaded batch. Callers that expose logical rows must use this
// metadata to remove storage-only columns without guessing from vector types or
// the physical column count.
func LoadOneBlockWithSpecialLayout(
	ctx context.Context,
	fs fileservice.FileService,
	key objectio.Location,
	metaType objectio.DataMetaType,
) (*batch.Batch, uint16, objectio.SpecialColumnLayout, error) {
	sortKey := uint16(math.MaxUint16)
	layout := objectio.SpecialColumnLayout{
		PhysicalAddr: objectio.InvalidSpecialColumnPosition,
		CommitTS:     objectio.InvalidSpecialColumnPosition,
		Abort:        objectio.InvalidSpecialColumnPosition,
	}
	meta, err := objectio.FastLoadObjectMeta(ctx, &key, false, fs)
	if err != nil {
		return nil, sortKey, layout, err
	}
	data := meta.MustGetMeta(metaType)
	if data.BlockHeader().Appendable() {
		sortKey = data.BlockHeader().SortKey()
	}
	blockMeta := data.GetBlockMeta(uint32(key.ID()))
	rawLayout := objectio.ResolveSpecialColumnLayout(blockMeta)
	idxes := objectio.PersistedColumnSeqnums(blockMeta)
	layout = objectio.RemapSpecialColumnLayout(rawLayout, idxes)
	bat, err := objectio.ReadOneBlockAllColumns(ctx, &data, key.Name().String(),
		uint32(key.ID()), idxes, fileservice.SkipAllCache, fs)
	return bat, sortKey, layout, err
}

func LoadOneBlockWithIndex(
	ctx context.Context,
	fs fileservice.FileService,
	idxes []uint16,
	key objectio.Location,
	metaType objectio.DataMetaType,
) (*batch.Batch, uint16, error) {
	sortKey := uint16(math.MaxUint16)
	meta, err := objectio.FastLoadObjectMeta(ctx, &key, false, fs)
	if err != nil {
		return nil, sortKey, err
	}
	data := meta.MustGetMeta(metaType)
	if data.BlockHeader().Appendable() {
		sortKey = data.BlockHeader().SortKey()
	}
	bat, err := objectio.ReadOneBlockAllColumns(ctx, &data, key.Name().String(),
		uint32(key.ID()), idxes, fileservice.SkipAllCache, fs)
	return bat, sortKey, err
}

// WithColumnsDataInto keeps one IOVector pinned through consume. Privately
// validated columns use scoped readonly headers; other formats materialize into
// the original owned destinations. The callback must publish only owned data
// and consume any cache aliases before returning, including on error.
func WithColumnsDataInto(ctx context.Context, columns []uint16, typs []types.Type, fs fileservice.FileService, location objectio.Location, destinations []*vector.Vector, scope *objectio.CachedColumnScope, m *mpool.MPool, policy fileservice.Policy, consume func([]*vector.Vector, []bool) error) (bool, error) {
	return withColumnsDataInto(ctx, columns, typs, fs, location, destinations, scope, m, policy, false, consume)
}

// WithColumnsDataIntoBorrowedFixed lends fully validated fixed-width and private
// variable-width inputs. Unmarked columns remain unloaded so a caller can
// decline before copying unsupported formats. Every alias is synchronous;
// ordinary WithColumnsDataInto callers keep their existing policy.
func WithColumnsDataIntoBorrowedFixed(ctx context.Context, columns []uint16, typs []types.Type, fs fileservice.FileService, location objectio.Location, destinations []*vector.Vector, scope *objectio.CachedColumnScope, m *mpool.MPool, policy fileservice.Policy, consume func([]*vector.Vector, []bool) error) (bool, error) {
	return withColumnsDataInto(ctx, columns, typs, fs, location, destinations, scope, m, policy, true, consume)
}

func withColumnsDataInto(ctx context.Context, columns []uint16, typs []types.Type, fs fileservice.FileService, location objectio.Location, destinations []*vector.Vector, scope *objectio.CachedColumnScope, m *mpool.MPool, policy fileservice.Policy, fixed bool, consume func([]*vector.Vector, []bool) error) (bool, error) {
	if scope == nil || consume == nil || len(columns) != len(typs) || len(columns) != len(destinations) || m == nil {
		return false, moerr.NewInvalidInputNoCtx("invalid scoped column read")
	}
	ioVector, hit, err := readColumnsData(ctx, columns, typs, fs, location, nil, m, policy)
	if err != nil {
		return false, err
	}
	defer objectio.ReleaseIOVector(&ioVector)
	consumeInputs := func(inputs []*vector.Vector, marked []bool) error {
		for i := range columns {
			if !marked[i] && !fixed {
				if err := objectio.CopyCachedVectorAll(destinations[i], ioVector.Entries[i].CachedData, m); err != nil {
					return err
				}
			}
		}
		return consume(inputs, marked)
	}
	if fixed {
		err = scope.WithFixed(ioVector.Entries, destinations, m, consumeInputs)
	} else {
		err = scope.With(ioVector.Entries, destinations, m, consumeInputs)
	}
	return hit, err
}

// LoadBlocksWithSpecialLayouts loads the given blocks from one object with a single FileService
// read. Block IDs must have been grouped using their physical column ranges.
func LoadBlocksWithSpecialLayouts(
	ctx context.Context,
	fs fileservice.FileService,
	key objectio.Location,
	blockIDs []uint16,
	mp *mpool.MPool,
) ([]*batch.Batch, []objectio.SpecialColumnLayout, error) {
	if len(blockIDs) == 0 {
		return nil, nil, nil
	}
	meta, err := objectio.FastLoadObjectMeta(ctx, &key, false, fs)
	if err != nil {
		return nil, nil, err
	}
	data := meta.MustGetMeta(objectio.SchemaData)
	cols := objectio.PersistedColumnSeqnums(data.GetBlockMeta(uint32(blockIDs[0])))
	layouts := make([]objectio.SpecialColumnLayout, len(blockIDs))
	for i, id := range blockIDs {
		blockMeta := data.GetBlockMeta(uint32(id))
		if i > 0 {
			blockCols := objectio.PersistedColumnSeqnums(blockMeta)
			if !slices.Equal(blockCols, cols) {
				return nil, nil, moerr.NewInternalErrorNoCtx("block column layout mismatch within object")
			}
		}
		layouts[i] = objectio.RemapSpecialColumnLayout(
			objectio.ResolveSpecialColumnLayout(blockMeta),
			cols,
		)
	}
	batches, err := objectio.ReadBlocksAllColumns(ctx, &data, key.Name().String(), blockIDs, cols, fileservice.SkipAllCache, fs, mp)
	if err != nil {
		return nil, nil, err
	}
	return batches, layouts, nil
}
