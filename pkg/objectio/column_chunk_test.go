// Copyright 2026 Matrix Origin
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
	"encoding/binary"
	"errors"
	"math"
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
)

func TestChunkedColumnRoundTripAndRangedRead(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	const rows = 640
	source := vector.NewVec(types.T_varchar.ToType())
	for i := 0; i < rows; i++ {
		value := strings.Repeat(string(rune('a'+i%20)), 20<<10)
		require.NoError(t, vector.AppendBytes(source, []byte(value), false, mp))
	}
	defer source.Free(mp)

	encoded, chunked, err := encodeChunkedColumn(source)
	require.NoError(t, err)
	require.True(t, chunked)
	totalRows, metas, err := parseColumnChunkHeader(encoded, uint32(len(encoded)))
	require.NoError(t, err)
	require.Equal(t, uint32(rows), totalRows)
	require.Greater(t, len(metas), 1)

	cacheData, err := constructorFactory(int64(source.Size()), compress.Lz4Chunked)(
		ctx, bytes.NewReader(encoded), encoded, fileservice.DefaultCacheDataAllocator(),
	)
	require.NoError(t, err)
	decodedObject, err := DecodeCached(cacheData)
	require.NoError(t, err)
	decoded := decodedObject.(*vector.Vector)
	require.Equal(t, source.Length(), decoded.Length())
	require.Equal(t, source.GetStringAt(0), decoded.GetStringAt(0))
	require.Equal(t, source.GetStringAt(rows-1), decoded.GetStringAt(rows-1))
	decoded.Free(mp)
	cacheData.Release()

	fs, err := fileservice.NewMemoryFS(
		defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil,
	)
	require.NoError(t, err)
	const name = "chunked-column"
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: name,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(encoded)), Data: encoded}},
	}))
	extent := NewExtent(compress.Lz4Chunked, 0, uint32(len(encoded)), uint32(source.Size()))
	windowStart := int(metas[1].rowStart) - 2
	window, err := readChunkedColumnWindow(
		ctx, name, extent, windowStart, 7, fileservice.SkipAllCache, fs, mp,
	)
	require.NoError(t, err)
	defer window.Free(mp)
	require.Equal(t, 7, window.Length())
	for i := 0; i < window.Length(); i++ {
		require.Equal(t, source.GetStringAt(windowStart+i), window.GetStringAt(i))
	}
	meta := BuildMetaData(1, 1)
	block := meta.GetBlockMeta(0)
	block.BlockHeader().SetRows(rows)
	col := block.ColumnMeta(0)
	col.setDataType(uint8(types.T_varchar))
	col.setLocation(extent)
	spillCalls := 0
	noSpill := func(context.Context) (ColumnWindowSpill, error) {
		spillCalls++
		return nil, errors.New("unexpected chunked window spill")
	}
	budgeted, admitted, err := ReadOneBlockAllColumnsBudgetedWindow(
		ctx, &meta, name, 0, []uint16{0}, windowStart, 7, 1<<20,
		fileservice.SkipAllCache, fs, mp, noSpill,
	)
	require.NoError(t, err)
	require.Equal(t, 7, admitted)
	require.Zero(t, spillCalls)
	for i := 0; i < admitted; i++ {
		require.Equal(t, source.GetStringAt(windowStart+i), budgeted.Vecs[0].GetStringAt(i))
	}
	budgeted.Clean(mp)
	const sourceBudget = 10 << 20
	require.Less(t, int(metas[0].originSize), sourceBudget)
	require.Less(t, int(metas[1].originSize), sourceBudget)
	require.Greater(t, int(metas[0].originSize+metas[1].originSize), sourceBudget)
	countedFS := &countingColumnFS{FileService: fs}
	budgeted, admitted, err = ReadOneBlockAllColumnsBudgetedWindow(
		ctx, &meta, name, 0, []uint16{0}, windowStart, 7, sourceBudget,
		fileservice.SkipAllCache, countedFS, mp, noSpill,
	)
	require.NoError(t, err)
	require.Equal(t, 7, admitted)
	require.Zero(t, spillCalls)
	require.Equal(t, int32(4), countedFS.reads.Load(), "header and each selected chunk are read once")
	for i := 0; i < admitted; i++ {
		require.Equal(t, source.GetStringAt(windowStart+i), budgeted.Vecs[0].GetStringAt(i))
	}
	budgeted.Clean(mp)
	budgeted, admitted, err = ReadOneBlockAllColumnsBudgetedWindow(
		ctx, &meta, name, 0, []uint16{0}, windowStart, 7, 100<<10,
		fileservice.SkipAllCache, fs, mp, noSpill,
	)
	require.NoError(t, err)
	require.Equal(t, 4, admitted, "the second chunk narrows the admitted prefix")
	require.Zero(t, spillCalls)
	for i := 0; i < admitted; i++ {
		require.Equal(t, source.GetStringAt(windowStart+i), budgeted.Vecs[0].GetStringAt(i))
	}
	budgeted.Clean(mp)
	beforeFailure := mp.CurrNB()
	readErr := errors.New("second chunk read failed")
	failingFS := &countingColumnFS{FileService: fs, failAt: 4, failErr: readErr}
	budgeted, admitted, err = ReadOneBlockAllColumnsBudgetedWindow(
		ctx, &meta, name, 0, []uint16{0}, windowStart, 7, sourceBudget,
		fileservice.SkipAllCache, failingFS, mp, noSpill,
	)
	require.Nil(t, budgeted)
	require.Zero(t, admitted)
	require.ErrorIs(t, err, readErr)
	require.Equal(t, beforeFailure, mp.CurrNB(), "earlier chunk output is released on a later read error")
	require.Zero(t, spillCalls)
	_, err = readChunkedColumnWindow(
		ctx, name, extent, -1, 1, fileservice.SkipAllCache, fs, mp,
	)
	require.Error(t, err)

	const invalidName = "invalid-chunked-column"
	invalid := make([]byte, columnChunkHeaderSize)
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: invalidName,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(invalid)), Data: invalid}},
	}))
	_, err = readChunkedColumnWindow(
		ctx, invalidName,
		NewExtent(compress.Lz4Chunked, 0, uint32(len(invalid)), uint32(len(invalid))),
		0, 1, fileservice.SkipAllCache, fs, mp,
	)
	require.Error(t, err)
	_, err = readChunkedColumnWindow(
		ctx, "missing-chunked-column",
		NewExtent(compress.Lz4Chunked, 0, columnChunkHeaderSize, columnChunkHeaderSize),
		0, 1, fileservice.SkipAllCache, fs, mp,
	)
	require.Error(t, err)

	const malformedName = "malformed-chunked-column"
	malformed := make([]byte, columnChunkHeaderSize+columnChunkEntrySize)
	copy(malformed, columnChunkMagic[:])
	binary.LittleEndian.PutUint32(malformed[8:12], 1)
	binary.LittleEndian.PutUint32(malformed[12:16], 1)
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: malformedName,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(malformed)), Data: malformed}},
	}))
	_, err = readChunkedColumnWindow(
		ctx, malformedName,
		NewExtent(compress.Lz4Chunked, 0, uint32(len(malformed)), uint32(len(malformed))),
		0, 1, fileservice.SkipAllCache, fs, mp,
	)
	require.Error(t, err)
}

func TestChunkedColumnRejectsMalformedMetadata(t *testing.T) {
	_, _, err := parseColumnChunkHeader([]byte("short"), 5)
	require.Error(t, err)
	_, err = chunkedColumnHeaderReadSize([]byte("short"), columnChunkHeaderSize)
	require.Error(t, err)

	prefix := make([]byte, columnChunkHeaderSize)
	copy(prefix, columnChunkMagic[:])
	binary.LittleEndian.PutUint32(prefix[12:16], math.MaxUint32)
	_, err = chunkedColumnHeaderReadSize(prefix, columnChunkHeaderSize)
	require.ErrorContains(t, err, "header is too large")

	// Reject impossible chunk counts before using them to size the header read.
	binary.LittleEndian.PutUint32(prefix[8:12], 1)
	binary.LittleEndian.PutUint32(prefix[12:16], 2)
	_, err = chunkedColumnHeaderReadSize(
		prefix, columnChunkHeaderSize+2*columnChunkEntrySize,
	)
	require.ErrorContains(t, err, "invalid chunked object column size")
	binary.LittleEndian.PutUint32(prefix[8:12], BlockMaxRows+1)
	binary.LittleEndian.PutUint32(prefix[12:16], 1)
	_, err = chunkedColumnHeaderReadSize(
		prefix, columnChunkHeaderSize+columnChunkEntrySize,
	)
	require.ErrorContains(t, err, "invalid chunked object column size")

	header := make([]byte, columnChunkHeaderSize+columnChunkEntrySize)
	copy(header, columnChunkMagic[:])
	binary.LittleEndian.PutUint32(header[8:12], 1)
	binary.LittleEndian.PutUint32(header[12:16], 1)
	encodeColumnChunkMeta(header[columnChunkHeaderSize:], columnChunkMeta{
		rowStart: 1, rowCount: 1, offset: uint32(len(header)), length: 1,
		originSize: 1, algorithm: compress.None,
	})
	_, _, err = parseColumnChunkHeader(header, uint32(len(header)+1))
	require.Error(t, err)

	// The writer never emits a chunk whose decoded representation exceeds the
	// target. Validate that bound before a corrupt originSize reaches an
	// allocation in the decompressor.
	header = append(header[:columnChunkHeaderSize+columnChunkEntrySize], 0)
	encodeColumnChunkMeta(header[columnChunkHeaderSize:], columnChunkMeta{
		rowCount: 1, offset: uint32(len(header) - 1), length: 1,
		originSize: columnChunkTargetBytes + 1, algorithm: compress.Lz4,
	})
	_, _, err = parseColumnChunkHeader(header, uint32(len(header)))
	require.ErrorContains(t, err, "invalid chunked object column entry")

	// Row counts must not wrap around uint32 and accidentally match totalRows.
	header = make([]byte, columnChunkHeaderSize+2*columnChunkEntrySize)
	copy(header, columnChunkMagic[:])
	binary.LittleEndian.PutUint32(header[8:12], 1)
	binary.LittleEndian.PutUint32(header[12:16], 2)
	encodeColumnChunkMeta(header[columnChunkHeaderSize:], columnChunkMeta{
		rowCount: math.MaxUint32,
		offset:   uint32(len(header)), algorithm: uint8(compress.None),
	})
	encodeColumnChunkMeta(header[columnChunkHeaderSize+columnChunkEntrySize:], columnChunkMeta{
		rowStart: math.MaxUint32, rowCount: 2,
		offset: uint32(len(header)), algorithm: uint8(compress.None),
	})
	_, _, err = parseColumnChunkHeader(header, uint32(len(header)))
	require.Error(t, err)
}

func TestChunkedColumnSharedAreaFallsBackToLegacyWriter(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	constant, err := vector.NewConstBytes(
		types.T_text.ToType(), bytes.Repeat([]byte("x"), columnChunkTargetBytes+1), 3, mp,
	)
	require.NoError(t, err)
	defer constant.Free(mp)
	shared := vector.NewVec(types.T_text.ToType())
	require.NoError(t, shared.UnionBatch(constant, 0, constant.Length(), nil, mp))
	require.False(t, shared.VarlenaAreaIsDisjoint())
	fullSize, err := shared.MarshalBinarySize()
	require.NoError(t, err)
	require.Greater(t, fullSize+IOEntryHeaderSize, columnChunkTargetBytes)

	encoded, chunked, err := encodeChunkedColumn(shared)
	require.NoError(t, err)
	require.False(t, chunked)
	require.Nil(t, encoded)

	fs, err := fileservice.NewMemoryFS(
		defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil,
	)
	require.NoError(t, err)
	objectID := NewObjectid()
	objectName := BuildObjectNameWithObjectID(&objectID)
	writer, err := NewObjectWriter(
		objectName, fs, 0, []uint16{0}, nil,
	)
	require.NoError(t, err)
	writer.SetChunkedColumnPolicy(func() bool { return true })
	bat := batch.NewWithSize(1)
	bat.SetVector(0, shared)
	bat.SetRowCount(shared.Length())
	defer bat.Clean(mp)

	block, err := writer.Write(bat)
	require.NoError(t, err)
	extent := block.MustGetColumn(0).Location()
	require.Equal(t, uint8(compress.Lz4), extent.Alg())
	require.Less(t, extent.OriginSize(), uint32(2*columnChunkTargetBytes),
		"shared payload must remain O(source bytes), not O(rows*source bytes)")
	blocks, err := writer.WriteEnd(context.Background())
	require.NoError(t, err)
	require.Len(t, blocks, 1)

	reader, err := NewObjectReaderWithStr(objectName.String(), fs)
	require.NoError(t, err)
	metaExtent := blocks[0].GetExtent()
	reader.CacheMetaExtent(&metaExtent)
	read, err := reader.ReadOneBlock(
		context.Background(), []uint16{0}, []types.Type{types.T_text.ToType()}, 0, mp,
	)
	require.NoError(t, err)
	defer read.Release()
	decoded, err := DecodeCached(read.Entries[0].CachedData)
	require.NoError(t, err)
	got := decoded.(*vector.Vector)
	require.Equal(t, 3, got.Length())
	for row := range got.Length() {
		require.Equal(t, constant.GetBytesAt(0), got.GetBytesAt(row))
	}
	window, err := MaterializeCachedVectorWindow(read.Entries[0].CachedData, 0, 3, mp)
	require.NoError(t, err)
	defer window.Free(mp)
	require.Less(t, window.Allocated(), 2*columnChunkTargetBytes,
		"read-side materialization must preserve the compact shared area")
	for row := range window.Length() {
		require.Equal(t, constant.GetBytesAt(0), window.GetBytesAt(row))
	}
}

func TestChunkedColumnRejectsPayloadRowCountMismatch(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	source := vector.NewVec(types.T_int32.ToType())
	require.NoError(t, vector.AppendFixed(source, int32(1), false, mp))
	require.NoError(t, vector.AppendFixed(source, int32(2), false, mp))
	defer source.Free(mp)

	encoded, _, err := encodeChunkedColumn(source)
	require.NoError(t, err)
	_, metas, err := parseColumnChunkHeader(encoded, uint32(len(encoded)))
	require.NoError(t, err)
	require.Len(t, metas, 1)
	// Keep the header internally consistent while claiming that the payload
	// contains one row. The serialized vector still contains two rows.
	binary.LittleEndian.PutUint32(encoded[8:12], 1)
	binary.LittleEndian.PutUint32(encoded[columnChunkHeaderSize+4:columnChunkHeaderSize+8], 1)
	_, err = decodeChunkedColumn(context.Background(), encoded, fileservice.DefaultCacheDataAllocator())
	require.Error(t, err)
	require.Contains(t, err.Error(), "payload row count mismatch")
}

func makeMixedTypeChunkedColumn(t *testing.T, mp *mpool.MPool) []byte {
	t.Helper()
	left := vector.NewVec(types.T_int64.ToType())
	right := vector.NewVec(types.T_int32.ToType())
	require.NoError(t, vector.AppendFixed(left, int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(right, int32(2), false, mp))
	defer left.Free(mp)
	defer right.Free(mp)
	leftPayload, err := marshalColumnVectorWindow(left, 0, 1, mp)
	require.NoError(t, err)
	rightPayload, err := marshalColumnVectorWindow(right, 0, 1, mp)
	require.NoError(t, err)
	headerSize := columnChunkHeaderSize + 2*columnChunkEntrySize
	encoded := make([]byte, headerSize+len(leftPayload)+len(rightPayload))
	copy(encoded, columnChunkMagic[:])
	binary.LittleEndian.PutUint32(encoded[8:12], 2)
	binary.LittleEndian.PutUint32(encoded[12:16], 2)
	encodeColumnChunkMeta(encoded[columnChunkHeaderSize:], columnChunkMeta{
		rowCount: 1, offset: uint32(headerSize), length: uint32(len(leftPayload)),
		originSize: uint32(len(leftPayload)), algorithm: compress.None,
	})
	secondOffset := headerSize + len(leftPayload)
	encodeColumnChunkMeta(encoded[columnChunkHeaderSize+columnChunkEntrySize:], columnChunkMeta{
		rowStart: 1, rowCount: 1, offset: uint32(secondOffset), length: uint32(len(rightPayload)),
		originSize: uint32(len(rightPayload)), algorithm: compress.None,
	})
	copy(encoded[headerSize:], leftPayload)
	copy(encoded[secondOffset:], rightPayload)
	return encoded
}

func TestChunkedColumnRejectsMixedLogicalTypes(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	encoded := makeMixedTypeChunkedColumn(t, mp)
	_, err := decodeChunkedColumn(ctx, encoded, fileservice.DefaultCacheDataAllocator())
	require.ErrorContains(t, err, "payload type mismatch")

	fs, err := fileservice.NewMemoryFS(
		defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil,
	)
	require.NoError(t, err)
	defer fs.Close(ctx)
	const name = "mixed-type-chunked-column"
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: name,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(encoded)), Data: encoded}},
	}))
	_, err = readChunkedColumnWindow(ctx, name,
		NewExtent(compress.Lz4Chunked, 0, uint32(len(encoded)), uint32(len(encoded))),
		0, 2, fileservice.SkipAllCache, fs, mp)
	require.ErrorContains(t, err, "payload type mismatch")
}

func TestChunkedColumnRejectsInvalidPayloadAndEmptySource(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	empty := vector.NewVec(types.T_int32.ToType())
	_, chunked, err := encodeChunkedColumn(empty)
	require.Error(t, err)
	require.False(t, chunked)
	empty.Free(mp)

	_, err = decompressColumnChunk([]byte{1}, columnChunkMeta{
		algorithm: compress.None, originSize: 2,
	})
	require.ErrorContains(t, err, "uncompressed")
	_, err = decompressColumnChunk([]byte{1, 2}, columnChunkMeta{
		algorithm: compress.Lz4, originSize: 8,
	})
	require.Error(t, err)

	header := make([]byte, columnChunkHeaderSize+columnChunkEntrySize+1)
	copy(header, columnChunkMagic[:])
	binary.LittleEndian.PutUint32(header[8:12], 1)
	binary.LittleEndian.PutUint32(header[12:16], 1)
	encodeColumnChunkMeta(header[columnChunkHeaderSize:], columnChunkMeta{
		rowCount: 1, offset: uint32(columnChunkHeaderSize + columnChunkEntrySize),
		length: 1, originSize: 1, algorithm: 9,
	})
	_, _, err = parseColumnChunkHeader(header, uint32(len(header)))
	require.ErrorContains(t, err, "invalid chunked object column entry")
}

func TestChunkedColumnIncompressiblePayloadAndOversizedRow(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	source := vector.NewVec(types.T_blob.ToType())
	defer source.Free(mp)
	payload := make([]byte, 1<<20)
	_, err := rand.New(rand.NewSource(17)).Read(payload)
	require.NoError(t, err)
	require.NoError(t, vector.AppendBytes(source, payload, false, mp))

	encoded, chunked, err := encodeChunkedColumn(source)
	require.NoError(t, err)
	require.True(t, chunked)
	_, metas, err := parseColumnChunkHeader(encoded, uint32(len(encoded)))
	require.NoError(t, err)
	require.Len(t, metas, 1)
	require.Equal(t, uint8(compress.None), metas[0].algorithm,
		"incompressible data must be stored without an LZ4 expansion")
	data, err := decodeChunkedColumn(context.Background(), encoded, fileservice.DefaultCacheDataAllocator())
	require.NoError(t, err)
	decoded, err := DecodeCached(data)
	require.NoError(t, err)
	require.Equal(t, payload, decoded.(*vector.Vector).GetBytesAt(0))
	decoded.(*vector.Vector).Free(mp)
	data.Release()

	big := vector.NewVec(types.T_blob.ToType())
	defer big.Free(mp)
	require.NoError(t, vector.AppendBytes(big, bytes.Repeat([]byte("x"), columnChunkTargetBytes+1), false, mp))
	encoded, chunked, err = encodeChunkedColumn(big)
	require.NoError(t, err)
	require.False(t, chunked, "one row larger than a chunk must use the legacy column format")
	require.Nil(t, encoded)
}
