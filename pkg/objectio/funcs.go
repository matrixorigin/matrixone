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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/util"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
)

func ReleaseIOVector(vector *fileservice.IOVector) {
	vector.Release()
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
		Offset:         int64(extent.Offset()),
		Size:           int64(extent.Length()),
		CachedDataSize: int64(extent.OriginSize()),
		ToCacheData:    factory(int64(extent.OriginSize()), extent.Alg()),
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

// BindTransientColumns lets a consumer that checks each column when binding
// it use the IOVector's own storage until Release. Only fully uncached reads
// may take this path. Shared values must retain their validation boundary.
const BindTransientColumns ReadOneBlockOption = 2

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
	share := slices.Contains(options, ShareScopedDecodedColumn)
	factory := columnCacheConstructorFactory
	if !share && policy&fileservice.SkipAllCache == fileservice.SkipAllCache &&
		slices.Contains(options, BindTransientColumns) {
		// An unnamed decoder cannot populate a value cache or join a shared
		// decode. The resulting data carries no trusted validation marker.
		factory = func(size int64, algo uint8) CacheConstructor {
			return CacheConstructor{Decode: constructorFactory(size, algo).Decode}
		}
	}
	return readOneBlockWithMeta(ctx, meta, name, blk, seqnums, typs, m, fs, factory, policy, share)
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
	return readOneBlockWithMeta(ctx, meta, name, blk, seqnums, typs, m, fs, factory, policy, false)
}

func readOneBlockWithMeta(
	ctx context.Context, meta *ObjectDataMeta, name string, blk uint16,
	seqnums []uint16, typs []types.Type, m *mpool.MPool, fs fileservice.FileService,
	factory CacheConstructorFactory, policy fileservice.Policy, shareDecode bool,
) (ioVec fileservice.IOVector, err error) {
	ioVec = fileservice.IOVector{
		FilePath: name,
		Entries:  make([]fileservice.IOEntry, 0, len(seqnums)),
		Policy:   policy,
	}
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
	sharedChar := -1
	for i, seqnum := range seqnums {
		// special columns
		if seqnum >= SEQNUM_UPPER {
			metaColCnt := blkmeta.GetMetaColumnCount()
			switch seqnum {
			case SEQNUM_COMMITTS:
				if metaColCnt == 0 {
					putFillHolder(i, 0)
					continue
				}
				seqnum = metaColCnt - 1
			case SEQNUM_ABORT:
				panic("not support")
			default:
				panic(fmt.Sprintf("bad path to read special column %d", seqnum))
			}
			// Type alone is insufficient: the last user column may itself be
			// T_TS. A hidden commit-TS column must sit beyond MaxSeqnum.
			// If the last column is not commits, do not read it:
			//  1. created by cn
			//  2. old version tn nonappendable block
			col := blkmeta.ColumnMeta(seqnum)
			hasHiddenColumn := metaColCnt > maxSeqnum+1
			if !hasHiddenColumn || col.DataType() != uint8(types.T_TS) {
				putFillHolder(i, seqnum)
			} else {
				ext := col.Location()
				ioVec.Entries = append(ioVec.Entries, newColumnIOEntry(ext, factory))
			}
			continue
		}

		// need fill vector
		if seqnum > maxSeqnum || blkmeta.ColumnMeta(seqnum).DataType() == 0 {
			putFillHolder(i, seqnum)
			continue
		}

		// read written normal column
		col := blkmeta.ColumnMeta(seqnum)
		ext := col.Location()
		entry := newColumnIOEntry(ext, factory)
		if shareDecode && len(seqnums) == 1 && len(typs) == 1 && typs[0].Oid.IsArrayRelate() {
			entry.ShareDecoded = true
		}
		// S3FS accepts one decode lease per request. Prefer the largest
		// stored CHAR payload, even when the key is projected alongside it.
		if shareDecode && len(typs) == len(seqnums) && typs[i].Oid == types.T_char &&
			(sharedChar < 0 || entry.CachedDataSize > ioVec.Entries[sharedChar].CachedDataSize) {
			sharedChar = len(ioVec.Entries)
		}
		ioVec.Entries = append(ioVec.Entries, entry)
	}
	if sharedChar >= 0 {
		ioVec.Entries[sharedChar].ShareDecoded = true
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
				if err = vector.NewConstNull(typs[i], length, m).MarshalBinaryWithBuffer(buf); err != nil {
					return
				}
				cacheData := fileservice.DefaultCacheDataAllocator().CopyToCacheData(ctx, buf.Bytes())
				filledEntries[i].CachedData = cacheData
				generatedIOVec.Entries = append(generatedIOVec.Entries, fileservice.IOEntry{
					CachedData: cacheData,
				})
			}
		}
		ioVec.Entries = filledEntries
	}

	return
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
		entries = append(entries, newColumnIOEntry(ext, columnCacheConstructorFactory))
	}
	return entries
}

func decodeBlockColumns(entries []fileservice.IOEntry) (*batch.Batch, error) {
	bat := batch.NewWithSize(len(entries))
	for i, entry := range entries {
		buf, trusted := vectorCacheDataBytes(entry.CachedData)
		if !trusted {
			buf = slices.Clone(buf) // Batches outlive the IOVector.
		}
		obj, err := decode(buf, trusted)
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
		if maxSourceBytes > 0 && int64(ext.OriginSize()) > int64(maxSourceBytes) {
			bat.Vecs[i], err = readLegacyColumnWindow(
				ctx, name, ext, offset, length, fs, mp, spillFactory,
			)
			if err != nil {
				return nil, err
			}
			continue
		}
		data, err := readCachedColumnRange(ctx, name, ext, cachePolicy, fs)
		if err != nil {
			return nil, err
		}
		vec, materializeErr := MaterializeCachedVectorWindow(data, offset, length, mp)
		data.Release()
		if materializeErr != nil {
			return nil, materializeErr
		}
		bat.Vecs[i] = vec
	}
	bat.SetRowCount(length)
	return bat, nil
}
