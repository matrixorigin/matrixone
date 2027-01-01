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

package objectio

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/util"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
)

func ReleaseIOVector(vector *fileservice.IOVector) {
	vector.Release()
	// A block read's entry slice goes back to its pool: the vector is the
	// caller's own and is not read after its release.
	vector.RecycleEntries()
}

func ReadExtent(
	ctx context.Context,
	name string,
	extent *Extent,
	policy fileservice.Policy,
	fs fileservice.FileService,
	factory CacheConstructorFactory,
) (buf []byte, err error) {
	ioVec := &fileservice.IOVector{
		FilePath: name,
		Entries:  make([]fileservice.IOEntry, 1),
		Policy:   policy,
	}

	ioVec.Entries[0] = fileservice.IOEntry{
		Offset:      int64(extent.Offset()),
		Size:        int64(extent.Length()),
		ToCacheData: factory(int64(extent.OriginSize()), extent.Alg()),
	}
	if err = fs.Read(ctx, ioVec); err != nil {
		ioVec.ReleaseReadResultOnError()
		return
	}
	if ioVec.Entries[0].CachedData == nil {
		logutil.Errorf("ReadExtent: ioVec.Entries[0].CachedData is nil, name: %s, extent: %v",
			name, extent.String())
		util.EnableCoreDump()
		util.CoreDump()
	}
	//TODO when to call ioVec.Release?
	v := ioVec.Entries[0].CachedData.Bytes()
	buf = make([]byte, len(v))
	copy(buf, v)
	ReleaseIOVector(ioVec)
	return
}

func ReadBloomFilter(
	ctx context.Context,
	name string,
	extent *Extent,
	policy fileservice.Policy,
	fs fileservice.FileService,
) (filters BloomFilter, err error) {
	var v []byte
	if v, err = ReadExtent(
		ctx,
		name,
		extent,
		policy,
		fs,
		constructorFactory); err != nil {
		return
	}

	var obj any
	obj, err = Decode(v)
	if err != nil {
		return
	}

	filters = obj.([]byte)
	return
}

func ReadObjectMeta(
	ctx context.Context,
	name string,
	extent *Extent,
	policy fileservice.Policy,
	fs fileservice.FileService,
) (meta ObjectMeta, err error) {
	var v []byte
	if v, err = ReadExtent(ctx, name, extent, policy, fs, constructorFactory); err != nil {
		return
	}
	meta = MustObjectMeta(v)
	return
}

// ReadOneBlockOption controls opt-in scoped behavior, not the stored format.
type ReadOneBlockOption uint8

// ShareScopedDecodedColumn requires the complete IOVector to remain alive until
// all decoded views have been consumed. Only scalar/owned results may escape.
const ShareScopedDecodedColumn ReadOneBlockOption = 1

// ShareInFlightArray coalesces overlapping conversions of one array column.
// Each reader owns its cache data reference, including any separately pinned view.
const ShareInFlightArray ReadOneBlockOption = 2

// BindTransientColumns lets a consumer validate private columns as it binds
// them. It may borrow the decoded bytes until the IOVector is released.
const BindTransientColumns ReadOneBlockOption = 3

const firstPhysicalArray = -2

func ReadOneBlock(
	ctx context.Context,
	meta *ObjectDataMeta,
	name string,
	blk uint16,
	seqnums []uint16,
	typs []types.Type,
	m *mpool.MPool,
	fs fileservice.FileService,
	policy fileservice.Policy,
	options ...ReadOneBlockOption,
) (ioVec fileservice.IOVector, err error) {
	factory := columnCacheConstructorFactory
	sharedPosition := -1
	if len(seqnums) == 1 && len(typs) == 1 && slices.Contains(options, ShareScopedDecodedColumn) {
		sharedPosition = 0
	} else if len(seqnums) == len(typs) && slices.Contains(options, ShareInFlightArray) {
		sharedPosition = firstPhysicalArray
	} else if policy&fileservice.SkipAllCache == fileservice.SkipAllCache && slices.Contains(options, BindTransientColumns) {
		// An unnamed decoder cannot publish a cache value or share a decode.
		// Unmarked bytes get the full validation on bind.
		factory = func(size int64, algo uint8) CacheConstructor {
			return CacheConstructor{Decode: constructorFactory(size, algo).Decode}
		}
	}
	return readOneBlockWithMeta(ctx, meta, name, blk, seqnums, typs, m, fs, factory, policy,
		sharedPosition, nil)
}

// ReadOneBlockWithScopedDecode opts one requested column into immutable decoded
// sharing. The caller must keep the complete IOVector until all views are consumed.
// Position is in seqnums/typs, not in the compacted physical-entry list.
func ReadOneBlockWithScopedDecode(
	ctx context.Context, meta *ObjectDataMeta, name string, blk uint16,
	seqnums []uint16, typs []types.Type, m *mpool.MPool, fs fileservice.FileService,
	policy fileservice.Policy, sharedPosition int,
) (fileservice.IOVector, error) {
	if sharedPosition < 0 || sharedPosition >= len(seqnums) || sharedPosition >= len(typs) {
		return fileservice.IOVector{}, moerr.NewInvalidInputNoCtxf(
			"scoped decode column position %d is outside column/type lists", sharedPosition)
	}
	return readOneBlockWithMeta(ctx, meta, name, blk, seqnums, typs, m, fs, columnCacheConstructorFactory, policy, sharedPosition, nil)
}

func ReadOneBlockWithMeta(
	ctx context.Context,
	meta *ObjectDataMeta,
	name string,
	blk uint16,
	seqnums []uint16,
	typs []types.Type,
	m *mpool.MPool,
	fs fileservice.FileService,
	factory CacheConstructorFactory,
	policy fileservice.Policy,
) (ioVec fileservice.IOVector, err error) {
	return readOneBlockWithMeta(ctx, meta, name, blk, seqnums, typs, m, fs, factory, policy, -1, nil)
}

func readOneBlockWithMeta(
	ctx context.Context, meta *ObjectDataMeta, name string, blk uint16,
	seqnums []uint16, typs []types.Type, m *mpool.MPool, fs fileservice.FileService,
	factory CacheConstructorFactory, policy fileservice.Policy, sharedPosition int, selectedEntry *fileservice.IOEntry,
) (ioVec fileservice.IOVector, err error) {
	ioVec = fileservice.IOVector{
		FilePath: name,
		Policy:   policy,
		Caches:   fileservice.CachesFromContext(ctx),
	}
	ioVec.UsePooledEntries(len(seqnums))
	var generatedIOVec fileservice.IOVector
	defer func() {
		if err != nil {
			ioVec.ReleaseReadResultOnError()
			generatedIOVec.ReleaseReadResultOnError()
			ioVec = fileservice.IOVector{}
		}
	}()

	var filledEntries []fileservice.IOEntry
	putFillHolder := func(i int, seqnum uint16) {
		if filledEntries == nil {
			filledEntries = make([]fileservice.IOEntry, len(seqnums))
		}
		filledEntries[i] = fileservice.IOEntry{
			Size: int64(seqnum) + 1, // a marker, it must not be zero
		}
	}

	blkmeta := meta.GetBlockMeta(uint32(blk))
	maxSeqnum := blkmeta.GetMaxSeqnum()
	var spec *ColumnReadSpec
	var specLoaded bool
	specialLayout := ResolveSpecialColumnLayout(blkmeta)
	for i, seqnum := range seqnums {
		// special columns
		if seqnum >= SEQNUM_UPPER {
			var ok bool
			if seqnum != SEQNUM_COMMITTS && seqnum != SEQNUM_ABORT {
				panic(fmt.Sprintf("bad path to read special column %d", seqnum))
			}
			seqnum, ok = specialLayout.Resolve(seqnum)
			if !ok {
				putFillHolder(i, seqnum)
			} else {
				col := blkmeta.ColumnMeta(seqnum)
				ext := col.Location()
				entry := newColumnIOEntry(ext, factory)
				annotateColumnPrefetchBounds(meta, seqnum, policy, &entry)
				ioVec.Entries = append(ioVec.Entries, entry)
			}
			continue
		}

		// need fill vector
		if seqnum > maxSeqnum || seqnum >= blkmeta.GetMetaColumnCount() || blkmeta.ColumnMeta(seqnum).DataType() == 0 {
			// Only a missing data column needs the read schema. A nil
			// spec is also a result, shared by all such columns here.
			if !specLoaded {
				spec = ColumnReadSpecFromContext(ctx)
				specLoaded = true
			}
			if spec.Classify(seqnum, maxSeqnum, false) == ColCorruptedMissing {
				err = moerr.NewInternalErrorNoCtxf("column sequence %d is missing within block layout ending at %d", seqnum, maxSeqnum)
				return
			}
			putFillHolder(i, seqnum)
			continue
		}

		// read written normal column
		col := blkmeta.ColumnMeta(seqnum)
		ext := col.Location()
		entry := newColumnIOEntry(ext, factory)
		if dictColumnCandidate(meta, blkmeta, seqnum, col) {
			entry.ToCacheData = dictColumnConstructor(entry.ToCacheData, int64(ext.OriginSize()), ext.Alg())
			entry.CachedDataSize = dictCachedDataSize(meta, blkmeta, seqnum, col)
		}
		if i == sharedPosition && selectedEntry != nil {
			entry = *selectedEntry
		} else if (i == sharedPosition || sharedPosition == firstPhysicalArray) && typs[i].Oid.IsArrayRelate() {
			entry.DecodeSharing = fileservice.DecodeSharing{
				InFlightOnly: sharedPosition == firstPhysicalArray,
				Codec:        "objectio-validated-column-v1",
				Parameters:   [2]uint64{uint64(ext.Alg()), uint64(ext.OriginSize())},
			}
			sharedPosition = -1
		}
		annotateColumnPrefetchBounds(meta, seqnum, policy, &entry)
		ioVec.Entries = append(ioVec.Entries, entry)
	}
	if len(ioVec.Entries) > 0 {
		err = fs.Read(ctx, &ioVec)
		if err != nil {
			return
		}

		// Record actual bytes read from storage layer (excluding rowid, which is generated, not loaded)
		var totalReadSize int64
		for _, entry := range ioVec.Entries {
			totalReadSize += entry.Size
		}

		// Record actual bytes read from storage layer using CounterSet
		// Note: S3 and Disk read sizes are recorded in filesystem layer (S3FS/LocalFS)
		// where we can accurately determine the data source
		if totalReadSize > 0 {
			perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
				counter.FileService.ReadSize.Add(totalReadSize)
			})
		}
		//TODO when to call ioVec.Release?
	}

	// need to generate vector
	if filledEntries != nil {
		if len(typs) == 0 {
			panic(fmt.Sprintf("block %s generate need typs", meta.BlockHeader().BlockID().String()))
		}
		length := int(blkmeta.GetRows())
		readed := ioVec.Entries
		for i := range filledEntries {
			if filledEntries[i].Size == 0 { // we can tell it is the placeholder for the readed column
				filledEntries[i] = readed[0]
				readed = readed[1:]
			} else {
				buf := &bytes.Buffer{}
				buf.Write(EncodeIOEntryHeader(&IOEntryHeader{Type: IOET_ColData, Version: IOET_ColumnData_CurrVer}))
				var vec *vector.Vector
				if seqnums[i] < SEQNUM_UPPER {
					vec, err = spec.MaterializeMissingVector(seqnums[i], typs[i], length, m)
					if err != nil {
						return
					}
				} else {
					vec = vector.NewConstNull(typs[i], length, m)
				}
				if err = vec.MarshalBinaryWithBuffer(buf); err != nil {
					return
				}
				cacheData := fileservice.DefaultCacheDataAllocator().CopyToCacheData(ctx, buf.Bytes())
				filledEntries[i].CachedData = cacheData
				generatedIOVec.Entries = append(generatedIOVec.Entries, fileservice.IOEntry{
					CachedData: cacheData,
				})
			}
		}
		// The read entries were copied into filledEntries.
		ioVec.RecycleEntries()
		ioVec.Entries = filledEntries
	}

	return
}

func annotateColumnPrefetchBounds(meta *ObjectDataMeta, seqnum uint16, policy fileservice.Policy, entry *fileservice.IOEntry) {
	if entry == nil {
		return
	}
	entry.PrefetchBounds = fileservice.PrefetchRange{}
	if meta == nil ||
		!policy.Any(fileservice.BoundedColumnPrefetch) ||
		!policy.Any(fileservice.ColumnPrefetch) ||
		policy.Any(fileservice.ExactRead) {
		return
	}
	if seqnum > meta.BlockHeader().MaxSeqnum() {
		return
	}
	colExt := meta.MustGetColumn(seqnum).Location()
	colOff, colLen := int64(colExt.Offset()), int64(colExt.Length())
	if entry.Offset < 0 || entry.Size <= 0 || entry.Offset > math.MaxInt64-entry.Size {
		return
	}
	if colOff < 0 || colLen <= 0 || colOff > math.MaxInt64-colLen {
		return
	}
	if colOff <= entry.Offset && entry.Offset+entry.Size <= colOff+colLen {
		entry.PrefetchBounds = fileservice.PrefetchRange{Offset: colOff, Size: colLen}
	}
}

func ReadAllBlocksWithMeta(
	ctx context.Context,
	meta *ObjectDataMeta,
	name string,
	cols []uint16,
	policy fileservice.Policy,
	m *mpool.MPool,
	fs fileservice.FileService,
	factory CacheConstructorFactory,
) (ioVec fileservice.IOVector, err error) {
	ioVec = fileservice.IOVector{
		FilePath: name,
		Entries:  make([]fileservice.IOEntry, 0, len(cols)*int(meta.BlockCount())),
		Policy:   policy,
	}
	for blk := uint32(0); blk < meta.BlockCount(); blk++ {
		for _, seqnum := range cols {
			blkmeta := meta.GetBlockMeta(blk)
			if seqnum > blkmeta.GetMaxSeqnum() || blkmeta.ColumnMeta(seqnum).DataType() == 0 {
				// prefetch, do not generate
				panic("ReadAllBlocksWithMeta expect no schema changes")
			}
			col := blkmeta.ColumnMeta(seqnum)
			ext := col.Location()
			ioVec.Entries = append(ioVec.Entries, newColumnIOEntry(ext, factory))

		}
	}

	err = fs.Read(ctx, &ioVec)
	if err != nil {
		ioVec.ReleaseReadResultOnError()
		ioVec = fileservice.IOVector{}
		return
	}
	//TODO when to call ioVec.Release?
	return
}

func ReadOneBlockAllColumns(
	ctx context.Context,
	meta *ObjectDataMeta,
	name string,
	id uint32,
	cols []uint16,
	cachePolicy fileservice.Policy,
	fs fileservice.FileService,
) (bat *batch.Batch, err error) {
	ioVec := &fileservice.IOVector{
		FilePath: name,
		Entries:  make([]fileservice.IOEntry, 0),
		Policy:   cachePolicy,
	}
	ioVec.Entries = appendBlockColumnEntries(ioVec.Entries, meta.GetBlockMeta(id), cols)
	if err = fs.Read(ctx, ioVec); err != nil {
		ioVec.ReleaseReadResultOnError()
		return nil, err
	}
	defer ioVec.Release()
	return decodeBlockColumns(ioVec.Entries)
}

// ReadBlocksAllColumns reads the requested blocks in one FileService request.
// The caller groups only blocks whose physical read ranges overlap enough to
// make a combined range useful. Batches are returned in blockIDs order.
func ReadBlocksAllColumns(
	ctx context.Context,
	meta *ObjectDataMeta,
	name string,
	blockIDs []uint16,
	cols []uint16,
	cachePolicy fileservice.Policy,
	fs fileservice.FileService,
	mp *mpool.MPool,
) ([]*batch.Batch, error) {
	ioVec := &fileservice.IOVector{
		FilePath: name,
		Entries:  make([]fileservice.IOEntry, 0, len(blockIDs)*len(cols)),
		Policy:   cachePolicy,
	}
	for _, id := range blockIDs {
		ioVec.Entries = appendBlockColumnEntries(ioVec.Entries, meta.GetBlockMeta(uint32(id)), cols)
	}
	if err := fs.Read(ctx, ioVec); err != nil {
		ioVec.ReleaseReadResultOnError()
		return nil, err
	}
	defer ioVec.Release()

	batches := make([]*batch.Batch, 0, len(blockIDs))
	for start := 0; start < len(ioVec.Entries); start += len(cols) {
		bat, err := decodeBlockColumns(ioVec.Entries[start : start+len(cols)])
		if err != nil {
			for _, b := range batches {
				b.Clean(mp)
			}
			return nil, err
		}
		batches = append(batches, bat)
	}
	return batches, nil
}

func appendBlockColumnEntries(entries []fileservice.IOEntry, block BlockObject, cols []uint16) []fileservice.IOEntry {
	for _, seqnum := range cols {
		ext := block.ColumnMeta(seqnum).Location()
		entries = append(entries, fileservice.IOEntry{
			Offset:         int64(ext.Offset()),
			Size:           int64(ext.Length()),
			CachedDataSize: int64(ext.OriginSize()),
			ToCacheData:    constructorFactory(int64(ext.OriginSize()), ext.Alg()),
		})
	}
	return entries
}

func decodeBlockColumns(entries []fileservice.IOEntry) (*batch.Batch, error) {
	bat := batch.NewWithSize(len(entries))
	for i, entry := range entries {
		// always copy to avoid memory leak
		bs := slices.Clone(entry.CachedData.Bytes())
		obj, err := Decode(bs)
		if err != nil {
			return nil, err
		}
		bat.Vecs[i] = obj.(*vector.Vector)
		bat.SetRowCount(bat.Vecs[i].Length())
	}
	return bat, nil
}

// ReadOneBlockAllColumnsWindow materializes only the requested rows and reads
// columns sequentially. This keeps the retained source working set to one
// decoded column plus the bounded output window.
func ReadOneBlockAllColumnsWindow(
	ctx context.Context,
	meta *ObjectDataMeta,
	name string,
	id uint32,
	cols []uint16,
	offset, length int,
	cachePolicy fileservice.Policy,
	fs fileservice.FileService,
	mp *mpool.MPool,
	maxSourceBytes int,
	spillFactory ColumnWindowSpillFactory,
) (bat *batch.Batch, err error) {
	if length <= 0 {
		return nil, moerr.NewInvalidInputNoCtx("object block window must contain rows")
	}
	bat = batch.NewWithSize(len(cols))
	ownedBat := bat
	defer func() {
		if err != nil {
			// An explicit `return nil, err` assigns nil to the named result
			// before deferred functions run. Keep the owned allocation in a
			// separate variable so partially materialized vectors are still
			// released on every error path.
			ownedBat.Clean(mp)
			bat = nil
		}
	}()
	for i, seqnum := range cols {
		col := meta.GetBlockMeta(id).ColumnMeta(seqnum)
		ext := col.Location()
		if ext.Alg() == compress.Lz4Chunked {
			bat.Vecs[i], err = readChunkedColumnWindow(
				ctx, name, ext, offset, length, cachePolicy, fs, mp,
			)
			if err != nil {
				return nil, err
			}
			continue
		}
		// A DICT column is smaller than any plain form of its rows, and the
		// streaming reader reads only plain ones.
		if maxSourceBytes > 0 && int64(ext.OriginSize()) > int64(maxSourceBytes) &&
			!writtenAsDict(col, types.T(col.DataType()).ToType(), int(meta.GetBlockMeta(id).GetRows())) {
			bat.Vecs[i], err = readLegacyColumnWindow(
				ctx, name, ext, offset, length, fs, mp, spillFactory,
			)
			if err != nil {
				return nil, err
			}
			continue
		}
		ioVec := &fileservice.IOVector{
			FilePath: name,
			Entries: []fileservice.IOEntry{{
				Offset: int64(ext.Offset()), Size: int64(ext.Length()),
				CachedDataSize: int64(ext.OriginSize()),
				ToCacheData:    constructorFactory(int64(ext.OriginSize()), ext.Alg()),
			}},
			Policy: cachePolicy,
		}
		if err = fs.Read(ctx, ioVec); err != nil {
			ioVec.ReleaseReadResultOnError()
			return nil, err
		}
		vec, materializeErr := MaterializeCachedVectorWindow(
			ioVec.Entries[0].CachedData, offset, length, mp,
		)
		ioVec.Release()
		if materializeErr != nil {
			return nil, materializeErr
		}
		bat.Vecs[i] = vec
	}
	bat.SetRowCount(length)
	return bat, nil
}

func readChunkedColumnWindow(
	ctx context.Context,
	name string,
	ext Extent,
	offset, length int,
	policy fileservice.Policy,
	fs fileservice.FileService,
	mp *mpool.MPool,
) (*vector.Vector, error) {
	readRange := func(relativeOffset, size uint32, originSize uint32, algorithm uint8) (fscache.Data, error) {
		ioVec := &fileservice.IOVector{
			FilePath: name,
			Entries: []fileservice.IOEntry{{
				Offset: int64(ext.Offset() + relativeOffset), Size: int64(size),
				CachedDataSize: int64(originSize),
				ToCacheData:    constructorFactory(int64(originSize), algorithm),
			}},
			Policy: policy,
		}
		if err := fs.Read(ctx, ioVec); err != nil {
			ioVec.ReleaseReadResultOnError()
			return nil, err
		}
		data := ioVec.Entries[0].CachedData
		data.Retain()
		ioVec.Release()
		return data, nil
	}
	prefix, err := readRange(0, columnChunkHeaderSize, columnChunkHeaderSize, compress.None)
	if err != nil {
		return nil, err
	}
	headerSize, err := chunkedColumnHeaderReadSize(prefix.Bytes(), ext.Length())
	prefix.Release()
	if err != nil {
		return nil, err
	}
	header, err := readRange(0, uint32(headerSize), uint32(headerSize), compress.None)
	if err != nil {
		return nil, err
	}
	totalRows, metas, err := parseColumnChunkHeader(header.Bytes(), ext.Length())
	header.Release()
	if err != nil {
		return nil, err
	}
	if offset < 0 || length <= 0 || offset > int(totalRows)-length {
		return nil, moerr.NewInvalidInputNoCtx("chunked object column window is out of range")
	}
	windowEnd := offset + length
	var dst *vector.Vector
	for _, meta := range metas {
		chunkStart, chunkEnd := int(meta.rowStart), int(meta.rowStart+meta.rowCount)
		if chunkEnd <= offset || chunkStart >= windowEnd {
			continue
		}
		chunkData, readErr := readRange(meta.offset, meta.length, meta.originSize, meta.algorithm)
		if readErr != nil {
			if dst != nil {
				dst.Free(mp)
			}
			return nil, readErr
		}
		localStart := max(offset, chunkStart) - chunkStart
		localEnd := min(windowEnd, chunkEnd) - chunkStart
		part, materializeErr := MaterializeCachedVectorWindow(
			chunkData, localStart, localEnd-localStart, mp,
		)
		chunkData.Release()
		if materializeErr != nil {
			if dst != nil {
				dst.Free(mp)
			}
			return nil, materializeErr
		}
		if dst == nil {
			dst = part
		} else if *part.GetType() != *dst.GetType() {
			part.Free(mp)
			dst.Free(mp)
			return nil, moerr.NewInvalidInputNoCtx("chunked object column payload type mismatch")
		} else {
			if err = dst.UnionBatch(part, 0, part.Length(), nil, mp); err != nil {
				part.Free(mp)
				dst.Free(mp)
				return nil, err
			}
			part.Free(mp)
		}
	}
	if dst == nil || dst.Length() != length {
		if dst != nil {
			dst.Free(mp)
		}
		return nil, moerr.NewInvalidInputNoCtx("chunked object column window row count mismatch")
	}
	return dst, nil
}
