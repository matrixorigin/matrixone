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
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ModuleName = "ObjectIo"
)

func GetDefaultTestPath(module string, name string) string {
	return filepath.Join(os.TempDir(), module, name)
}

func MakeDefaultTestPath(module string, name string) string {
	path := GetDefaultTestPath(module, name)
	os.MkdirAll(path, os.FileMode(0755))
	return path
}

func RemoveDefaultTestPath(module string, name string) {
	path := GetDefaultTestPath(module, name)
	os.RemoveAll(path)
}

func InitTestEnv(module string, name string) string {
	RemoveDefaultTestPath(module, name)
	return MakeDefaultTestPath(module, name)
}

func TestNewObjectWriter(t *testing.T) {
	ctx := context.Background()

	dir := InitTestEnv(ModuleName, t.Name())
	dir = path.Join(dir, "/local")
	id := 1
	name := fmt.Sprintf("%d.blk", id)
	mp := mpool.MustNewZero()
	bat := newBatch(mp)
	defer bat.Clean(mp)
	bat2 := newBatch2(mp)
	defer bat.Clean(mp)
	c := fileservice.Config{
		Name:    defines.LocalFileServiceName,
		Backend: "DISK",
		DataDir: dir,
		Cache:   fileservice.DisabledCacheConfig,
	}
	service, err := fileservice.NewFileService(ctx, c, nil)
	assert.Nil(t, err)
	defer service.Close(ctx)

	objectWriter, err := NewObjectWriterSpecial(WriterNormal, name, service)
	assert.Nil(t, err)
	objectWriter.SetAppendable()
	//objectWriter.pkColIdx = 3
	fd, err := objectWriter.Write(bat)
	assert.Nil(t, err)
	for i := range bat.Vecs {
		zbuf := make([]byte, 64)
		zbuf[31] = 1
		zbuf[63] = 10
		fd.ColumnMeta(uint16(i)).SetZoneMap(zbuf)
	}
	_, err = objectWriter.Write(bat)
	assert.Nil(t, err)
	_, err = objectWriter.WriteWithoutSeqnum(bat2)
	assert.Nil(t, err)
	ts := time.Now()
	option := WriteOptions{
		Type: WriteTS,
		Val:  ts,
	}
	blocks, err := objectWriter.WriteEnd(context.Background(), option)
	assert.Nil(t, err)
	assert.Equal(t, 3, len(blocks))
	assert.Nil(t, objectWriter.buffer)
	require.Equal(t, objectWriter.objStats.Size(), blocks[0].GetExtent().End()+FooterSize)

	objectReader, _ := NewObjectReaderWithStr(name, service)
	extents := make([]Extent, 3)
	for i, blk := range blocks {
		extents[i] = NewExtent(1, blk.GetExtent().Offset(), blk.GetExtent().Length(), blk.GetExtent().OriginSize())
	}
	pool, err := mpool.NewMPool("objectio_test", 0, mpool.NoFixed)
	assert.NoError(t, err)
	nb0 := pool.CurrNB()
	objectReader.CacheMetaExtent(&extents[0])
	metaHeader, err := objectReader.ReadMeta(context.Background(), pool)
	assert.Nil(t, err)
	meta, _ := metaHeader.DataMeta()
	oSize := uint32(0)
	for i := uint32(0); i < 3; i++ {
		blockMeta := meta.GetBlockMeta(i)
		for y := uint16(0); y < blockMeta.GetColumnCount(); y++ {
			oSize += blockMeta.MustGetColumn(y).Location().OriginSize()
		}
	}
	oSize += meta.BlockHeader().BFExtent().OriginSize()
	oSize += meta.BlockHeader().ZoneMapArea().OriginSize()
	// 24 is the size of empty bf and zm
	oSize += HeaderSize + FooterSize + 24 + extents[0].OriginSize()
	require.Equal(t, objectWriter.objStats.OriginSize(), oSize)
	assert.Equal(t, uint32(3), meta.BlockCount())
	assert.True(t, meta.BlockHeader().Appendable())
	assert.Equal(t, uint16(math.MaxUint16), meta.BlockHeader().SortKey())
	idxs := make([]uint16, 3)
	idxs[0] = 0
	idxs[1] = 2
	idxs[2] = 3
	typs := []types.Type{types.T_int8.ToType(), types.T_int32.ToType(), types.T_int64.ToType()}
	vec1, err := objectReader.ReadOneBlock(context.Background(), idxs, typs, 0, pool)
	assert.Nil(t, err)
	defer vec1.Release()
	for i := range vec1.Entries {
		require.False(t, isValidatedVectorCacheData(vec1.Entries[i].CachedData),
			"fixed vectors keep their O(1) checked zero-copy decode")
	}

	obj, err := DecodeCached(vec1.Entries[0].CachedData, nil)
	assert.Nil(t, err)
	vector1 := obj.(*vector.Vector)
	assert.Equal(t, int8(3), vector.MustFixedColWithTypeCheck[int8](vector1)[3])

	obj, err = DecodeCached(vec1.Entries[1].CachedData, nil)
	assert.Nil(t, err)
	vector2 := obj.(*vector.Vector)
	assert.Equal(t, int32(3), vector.MustFixedColWithTypeCheck[int32](vector2)[3])

	obj, err = DecodeCached(vec1.Entries[2].CachedData, nil)
	assert.Nil(t, err)
	vector3 := obj.(*vector.Vector)
	assert.Equal(t, int64(3), vector.GetFixedAtWithTypeCheck[int64](vector3, 3))

	blk := blocks[0].MustGetColumn(idxs[0])
	buf := blk.ZoneMap()
	assert.Equal(t, uint8(0x1), buf[31])
	assert.Equal(t, uint8(0xa), buf[63])
	assert.True(t, nb0 == pool.CurrNB())

	dirs, err := fileservice.SortedList(service.List(ctx, ""))
	assert.Nil(t, err)
	assert.Equal(t, 1, len(dirs))
	objectReader, err = NewObjectReaderWithStr(name, service)
	assert.Nil(t, err)
	metaHeader, err = objectReader.ReadAllMeta(context.Background(), pool)
	assert.Nil(t, err)
	meta, _ = metaHeader.DataMeta()
	assert.Equal(t, uint32(3), meta.BlockCount())
	assert.Nil(t, err)
	assert.Equal(t, uint32(3), meta.BlockCount())
	idxs = make([]uint16, 3)
	idxs[0] = 0
	idxs[1] = 2
	idxs[2] = 3
	vec2, err := objectReader.ReadOneBlock(context.Background(), idxs, typs, 0, pool)
	assert.Nil(t, err)
	defer vec2.Release()
	for i := range vec2.Entries {
		require.False(t, isValidatedVectorCacheData(vec2.Entries[i].CachedData),
			"fixed vectors keep their O(1) checked zero-copy decode")
	}

	obj, err = DecodeCached(vec2.Entries[0].CachedData, nil)
	assert.Nil(t, err)
	vector1 = obj.(*vector.Vector)
	assert.Equal(t, int8(3), vector.MustFixedColWithTypeCheck[int8](vector1)[3])

	obj, err = DecodeCached(vec2.Entries[1].CachedData, nil)
	assert.Nil(t, err)
	vector2 = obj.(*vector.Vector)
	assert.Equal(t, int32(3), vector.MustFixedColWithTypeCheck[int32](vector2)[3])

	obj, err = DecodeCached(vec2.Entries[2].CachedData, nil)
	assert.Nil(t, err)
	vector3 = obj.(*vector.Vector)
	assert.Equal(t, int64(3), vector.GetFixedAtWithTypeCheck[int64](vector3, 3))
	blk = blocks[0].MustGetColumn(idxs[0])
	buf = blk.ZoneMap()
	assert.Equal(t, uint8(0x1), buf[31])
	assert.Equal(t, uint8(0xa), buf[63])
	assert.True(t, nb0 == pool.CurrNB())
	buf1, err := objectReader.ReadExtent(context.Background(), meta.BlockHeader().ZoneMapArea())
	assert.Nil(t, err)
	zma := ZoneMapArea(buf1)
	buf = zma.GetZoneMap(0, 0)
	assert.Equal(t, uint8(0x1), buf[31])
	assert.Equal(t, uint8(0xa), buf[63])
}

func TestChunkedColumnRolloutPolicyIsPerWriterAndLive(t *testing.T) {
	first := &objectWriterV1{}
	second := &objectWriterV1{}
	enabled := false
	first.SetChunkedColumnPolicy(func() bool { return enabled })

	require.False(t, first.chunkedColumnPolicy())
	require.Nil(t, second.chunkedColumnPolicy)
	enabled = true
	require.True(t, first.chunkedColumnPolicy())
}

func TestObjectWriterPropagatesMarshalError(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	fs, err := fileservice.NewMemoryFS(
		defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil,
	)
	require.NoError(t, err)

	tests := []struct {
		name  string
		write func(*objectWriterV1, *batch.Batch) (BlockObject, error)
	}{
		{name: "Write", write: func(writer *objectWriterV1, bat *batch.Batch) (BlockObject, error) {
			return writer.Write(bat)
		}},
		{name: "WriteWithoutSeqnum", write: func(writer *objectWriterV1, bat *batch.Batch) (BlockObject, error) {
			return writer.WriteWithoutSeqnum(bat)
		}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			objectID := NewObjectid()
			writer, err := NewObjectWriter(
				BuildObjectNameWithObjectID(&objectID), fs, 0, []uint16{0}, nil,
			)
			require.NoError(t, err)

			invalid := vector.NewVec(types.T_text.ToType(), mp)
			invalid.SetLength(1) // Deliberately omit the required varlena descriptor.
			bat := batch.NewWithSize(1)
			bat.SetVector(0, invalid)
			bat.SetRowCount(1)
			defer bat.Clean(mp)

			block, err := test.write(writer, bat)
			require.ErrorContains(t, err, "vector data is shorter than its marshal length")
			require.Nil(t, block)
		})
	}
}

func TestObjectWriterRollsBackRejectedBlock(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	fs, err := fileservice.NewMemoryFS(
		defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil,
	)
	require.NoError(t, err)
	defer fs.Close(t.Context())

	for _, mode := range []string{"Write", "WriteWithoutSeqnum", "WriteSubBlock"} {
		t.Run(mode, func(t *testing.T) {
			// Exercise both direct compression into the arena and a fallback
			// scratch allocation when the first column does not fit.
			capacity := 1
			if mode == "Write" {
				capacity = 8 << 10
			}
			arena := NewArena(capacity)
			defer arena.FreeBuffers()
			id := NewObjectid()
			name := BuildObjectNameWithObjectID(&id)
			writer, err := NewObjectWriter(name, fs, 0, []uint16{0, 1}, arena)
			require.NoError(t, err)

			bat := batch.NewWithSize(2)
			defer bat.Clean(mp)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(7), false, mp))
			invalid := vector.NewVec(types.T_text.ToType(), mp)
			invalid.SetLength(1) // Deliberately omit the required varlena descriptor.
			bat.Vecs[1] = invalid
			bat.SetRowCount(1)

			write := func() (BlockObject, error) {
				switch mode {
				case "Write":
					return writer.Write(bat)
				case "WriteWithoutSeqnum":
					return writer.WriteWithoutSeqnum(bat)
				default:
					block, _, err := writer.WriteSubBlock(bat, CkpMetaStart)
					return block, err
				}
			}

			beforeSlots := len(writer.blocks)
			block, err := write()
			require.ErrorContains(t, err, "vector data is shorter than its marshal length")
			require.Nil(t, block)
			require.Zero(t, writer.originSize)
			require.Zero(t, writer.lastId)
			require.Zero(t, arena.usedOffset)
			require.Zero(t, arena.totalRequested)
			require.Zero(t, arena.serialPeak)
			require.Zero(t, arena.serialBuf.Cap())
			require.Empty(t, arena.compressBuf)
			require.Equal(t, beforeSlots, len(writer.blocks), "a failed sub-block must not publish schema slots")
			require.Empty(t, writer.blocks[SchemaData])

			bat.Vecs[1].Free(mp)
			bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(8), false, mp))
			block, err = write()
			require.NoError(t, err)
			require.NotNil(t, block)
			require.EqualValues(t, 1, writer.lastId)
			require.NotZero(t, writer.originSize)
			if mode == "WriteSubBlock" {
				require.Greater(t, len(writer.blocks), beforeSlots)
				require.Len(t, writer.blocks[CkpMetaStart], 1)
			} else {
				require.Len(t, writer.blocks[SchemaData], 1)
			}

			origin := writer.originSize
			used, requested, peak := arena.usedOffset, arena.totalRequested, arena.serialPeak
			bat.Vecs[1].Free(mp)
			bat.Vecs[1] = vector.NewVec(types.T_text.ToType(), mp)
			bat.Vecs[1].SetLength(1)
			block, err = write()
			require.ErrorContains(t, err, "vector data is shorter than its marshal length")
			require.Nil(t, block)
			require.Equal(t, origin, writer.originSize, "a later rejection must preserve committed blocks")
			require.EqualValues(t, 1, writer.lastId)
			require.Equal(t, used, arena.usedOffset)
			require.Equal(t, requested, arena.totalRequested)
			require.Equal(t, peak, arena.serialPeak)
			if mode != "WriteSubBlock" {
				blocks, err := writer.WriteEnd(t.Context())
				require.NoError(t, err)
				require.Len(t, blocks, 1)
				reader, err := NewObjectReaderWithStr(name.String(), fs)
				require.NoError(t, err)
				meta, err := reader.ReadAllMeta(t.Context(), mp)
				require.NoError(t, err)
				data, ok := meta.DataMeta()
				require.True(t, ok)
				require.EqualValues(t, 1, data.BlockCount())
			}
		})
	}

	require.Zero(t, mp.CurrNB())
}

func TestObjectWriterFailedFirstWriteDoesNotFixSchema(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	fs, err := fileservice.NewMemoryFS(
		defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil,
	)
	require.NoError(t, err)
	defer fs.Close(t.Context())
	arena := NewArena(1)
	defer arena.FreeBuffers()
	id := NewObjectid()
	writer, err := NewObjectWriter(BuildObjectNameWithObjectID(&id), fs, 0, nil, arena)
	require.NoError(t, err)

	bat := batch.NewWithSize(1)
	defer bat.Clean(mp)
	invalid := vector.NewVec(types.T_text.ToType(), mp)
	invalid.SetLength(1)
	bat.Vecs[0] = invalid
	bat.SetRowCount(1)
	_, err = writer.Write(bat)
	require.ErrorContains(t, err, "vector data is shorter than its marshal length")
	require.Empty(t, writer.GetSeqnums(), "failed first write must not fix an inferred schema")

	retry := batch.NewWithSize(2)
	defer retry.Clean(mp)
	for i := range retry.Vecs {
		retry.Vecs[i] = vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(retry.Vecs[i], int64(i), false, mp))
	}
	retry.SetRowCount(1)
	_, err = writer.Write(retry)
	require.NoError(t, err)
	require.Equal(t, []uint16{0, 1}, writer.GetSeqnums())
}

func getObjectMeta(ctx context.Context, t *testing.B) ObjectDataMeta {
	dir := InitTestEnv(ModuleName, t.Name())
	dir = path.Join(dir, "/local")
	id := 1
	name := fmt.Sprintf("%d.blk", id)
	mp := mpool.MustNewZero()
	bat := newBatch(mp)
	defer bat.Clean(mp)
	c := fileservice.Config{
		Name:    defines.LocalFileServiceName,
		Backend: "DISK",
		DataDir: dir,
	}
	service, err := fileservice.NewFileService(ctx, c, nil)
	assert.Nil(t, err)

	objectWriter, err := NewObjectWriterSpecial(WriterNormal, name, service)
	assert.Nil(t, err)
	for y := 0; y < 1; y++ {
		fd, err := objectWriter.Write(bat)
		assert.Nil(t, err)
		for i := range bat.Vecs {
			zbuf := make([]byte, 64)
			zbuf[31] = 1
			zbuf[63] = 10
			fd.ColumnMeta(uint16(i)).SetZoneMap(zbuf)
		}
	}
	ts := time.Now()
	option := WriteOptions{
		Type: WriteTS,
		Val:  ts,
	}
	blocks, err := objectWriter.WriteEnd(context.Background(), option)
	assert.Nil(t, err)
	assert.Equal(t, 1, len(blocks))
	assert.Nil(t, objectWriter.buffer)
	objectReader, _ := NewObjectReaderWithStr(name, service)
	ext := blocks[0].BlockHeader().MetaLocation()
	objectReader.CacheMetaExtent(&ext)
	metaHeader, err := objectReader.ReadMeta(context.Background(), nil)
	assert.Nil(t, err)
	meta, _ := metaHeader.DataMeta()
	return meta
}

func BenchmarkMetadata(b *testing.B) {
	ctx := context.Background()
	meta := getObjectMeta(ctx, b)
	b.Run("GetBlockMeta", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			meta.GetBlockMeta(0)
		}
	})
	b.Log(meta.GetBlockMeta(0).GetID())
	b.Run("GetColumnMeta", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			meta.Length()
		}
	})
	b.Run("BlockCount", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			meta.BlockCount()
		}
	})
	b.Log(meta.BlockCount())
}

func TestNewObjectReader(t *testing.T) {
	ctx := context.Background()

	dir := InitTestEnv(ModuleName, t.Name())
	dir = path.Join(dir, "/local")
	id := 1
	name := fmt.Sprintf("%d.blk", id)
	mp := mpool.MustNewZero()
	bat := newBatch(mp)
	defer bat.Clean(mp)
	c := fileservice.Config{
		Name:    defines.LocalFileServiceName,
		Backend: "DISK",
		DataDir: dir,
	}
	service, err := fileservice.NewFileService(ctx, c, nil)
	assert.Nil(t, err)
	defer service.Close(ctx)

	objectWriter, err := NewObjectWriterSpecial(WriterNormal, name, service)
	assert.Nil(t, err)
	fd, err := objectWriter.Write(bat)
	assert.Nil(t, err)
	for i := range bat.Vecs {
		zbuf := make([]byte, 64)
		zbuf[31] = 1
		zbuf[63] = 10
		fd.ColumnMeta(uint16(i)).SetZoneMap(zbuf)
	}
	_, err = objectWriter.Write(bat)
	assert.Nil(t, err)
	_, _, err = objectWriter.WriteSubBlock(bat, 2)
	assert.Nil(t, err)
	_, _, err = objectWriter.WriteSubBlock(bat, 26)
	assert.Nil(t, err)
	ts := time.Now()
	option := WriteOptions{
		Type: WriteTS,
		Val:  ts,
	}
	blocks, err := objectWriter.WriteEnd(context.Background(), option)
	assert.Nil(t, err)
	assert.Equal(t, 4, len(blocks))
	assert.Nil(t, objectWriter.buffer)
	objectReader, _ := NewObjectReaderWithStr(name, service)
	ext := blocks[0].BlockHeader().MetaLocation()
	objectReader.CacheMetaExtent(&ext)
	metaHeader, err := objectReader.ReadMeta(context.Background(), nil)
	assert.Nil(t, err)
	meta, _ := metaHeader.DataMeta()
	assert.Equal(t, uint32(2), meta.BlockCount())
	meta, _ = metaHeader.SubMeta(0)
	assert.Equal(t, uint32(1), meta.BlockCount())
	meta, _ = metaHeader.SubMeta(24)
	assert.Equal(t, uint32(1), meta.BlockCount())
}

func newBatch(mp *mpool.MPool) *batch.Batch {
	types := []types.Type{
		types.T_int8.ToType(),
		types.T_int16.ToType(),
		types.T_int32.ToType(),
		types.T_int64.ToType(),
		types.T_uint16.ToType(),
		types.T_uint32.ToType(),
		types.T_uint8.ToType(),
		types.T_uint64.ToType(),
	}
	return NewBatch(types, false, int(40000*2), mp)
}

func newBatch2(mp *mpool.MPool) *batch.Batch {
	types := []types.Type{
		types.T_int8.ToType(),
		types.T_int16.ToType(),
		types.T_int32.ToType(),
		types.T_int64.ToType(),
		types.T_uint16.ToType(),
		types.T_uint32.ToType(),
	}
	return NewBatch(types, false, int(40000*2), mp)
}

func TestWriteArena(t *testing.T) {
	t.Run("alloc within capacity", func(t *testing.T) {
		a := NewArena(1024)
		b1 := a.Alloc(100)
		require.Len(t, b1, 100)
		require.Equal(t, 100, a.usedOffset)

		b2 := a.Alloc(200)
		require.Len(t, b2, 200)
		require.Equal(t, 300, a.usedOffset)

		// b1 and b2 should be from the same backing array
		require.Equal(t, &a.data[0], &b1[0])
		require.Equal(t, &a.data[100], &b2[0])
	})

	t.Run("alloc overflow falls back to exact make", func(t *testing.T) {
		a := NewArena(64)
		b1 := a.Alloc(32)
		require.Equal(t, 32, a.usedOffset)

		// exceeds remaining capacity — falls back to plain make; arena unchanged
		b2 := a.Alloc(64)
		require.Len(t, b2, 64)
		require.Equal(t, 32, a.usedOffset) // not advanced — overflow took fallback path
		require.Equal(t, 64, len(a.data))  // backing array not yet grown
		_ = b1
	})

	t.Run("reset reuses capacity", func(t *testing.T) {
		a := NewArena(256)
		a.Alloc(100)
		a.Alloc(100)
		require.Equal(t, 200, a.usedOffset)

		a.Reset()
		require.Equal(t, 0, a.usedOffset)
		require.Equal(t, 256, len(a.data)) // backing array retained (no overflow)

		b := a.Alloc(50)
		require.Equal(t, &a.data[0], &b[0]) // reuses from beginning
	})

	t.Run("compress buf grows and persists", func(t *testing.T) {
		a := NewArena(64)

		cb1 := a.CompressBuf(100)
		require.Len(t, cb1, 100)
		require.GreaterOrEqual(t, cap(a.compressBuf), 100)

		// smaller request reuses same buffer
		cb2 := a.CompressBuf(50)
		require.Len(t, cb2, 50)
		require.Equal(t, &cb1[0], &cb2[0])

		// larger request grows
		cb3 := a.CompressBuf(200)
		require.Len(t, cb3, 200)

		// Reset does not clear compressBuf
		a.Reset()
		require.GreaterOrEqual(t, len(a.compressBuf), 200)
	})

	t.Run("compress capacity respects allocation boundary", func(t *testing.T) {
		// Exercise the real GiB boundary without allocating a GiB buffer.
		limit := int(mpool.MaxAllocationSize())
		require.Equal(t, 1<<30, arenaCompressBufSize(1<<30))
		require.Equal(t, 1<<30+1, arenaCompressBufSize(1<<30+1))
		require.Equal(t, limit, arenaCompressBufSize(limit))
		// An illegal request must still reach Alloc's existing failure path.
		require.Greater(t, arenaCompressBufSize(limit+1), limit)
		require.Equal(t, math.MaxInt, arenaCompressBufSize(math.MaxInt))

		a := NewArena(64)
		defer a.FreeBuffers()
		_, err := a.compressBufChecked(limit + 1)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal))
		require.Panics(t, func() { a.CompressBuf(limit + 1) })
	})

	t.Run("zero-size arena falls back to exact make", func(t *testing.T) {
		a := NewArena(0)
		b := a.Alloc(10)
		require.Len(t, b, 10)
		require.Equal(t, 0, len(a.data))  // not grown yet — happens on Reset
		require.Equal(t, 0, a.usedOffset) // not advanced

		// after Reset, the arena grows to accommodate future rounds
		a.Reset()
		require.GreaterOrEqual(t, len(a.data), 10)
		require.Equal(t, 0, a.usedOffset)
	})

	t.Run("reset grows arena to eliminate overflow in future rounds", func(t *testing.T) {
		a := NewArena(8)
		// First round: only the first 8-byte slot fits; rest are exact-make fallbacks.
		var round1 [][]byte
		for i := 0; i < 8; i++ {
			s := a.Alloc(8)
			require.Len(t, s, 8)
			round1 = append(round1, s)
		}
		// All returned slices are distinct and writable.
		for i, s := range round1 {
			s[0] = byte(i)
		}
		require.Equal(t, 8, a.usedOffset) // only first alloc landed in arena

		// Reset: totalRequested=64 > len(data)=8 → grow to nextPow2(64)=64.
		a.Reset()
		require.GreaterOrEqual(t, len(a.data), 64)
		require.Equal(t, 0, a.usedOffset)

		// Second round: all 8 allocations fit in the arena — no fallback.
		for i := 0; i < 8; i++ {
			s := a.Alloc(8)
			require.Len(t, s, 8)
			require.Equal(t, &a.data[i*8], &s[0]) // served from arena, not fallback
		}
		require.Equal(t, 64, a.usedOffset)
	})

	t.Run("reset clamps growth to non-power-of-two limit", func(t *testing.T) {
		a := NewArena(128)
		t.Cleanup(a.FreeBuffers)
		a.sizeLimit = 200 // scaled-down arenaMaxSize boundary
		a.Alloc(129)
		a.Reset()
		require.Len(t, a.data, 200)

		a.Alloc(201)
		a.Reset()
		require.Len(t, a.data, 200, "over-limit cycle must not grow the arena")
	})

	t.Run("serial buf is reused across Reset calls", func(t *testing.T) {
		a := NewArena(256)
		// First use: grow serialBuf to 100 bytes.
		a.serialBuf.Grow(100)
		cap1 := a.serialBuf.Cap()
		require.GreaterOrEqual(t, cap1, 100)

		// Reset does not clear serialBuf capacity.
		a.Reset()
		require.GreaterOrEqual(t, a.serialBuf.Cap(), cap1)
		require.Equal(t, 0, a.serialBuf.Len())

		// Second use: no growth needed — same backing array.
		ptr1 := &a.serialBuf
		a.serialBuf.Grow(50)
		require.Equal(t, ptr1, &a.serialBuf) // pointer identity — same struct
		require.GreaterOrEqual(t, a.serialBuf.Cap(), cap1)
	})

	t.Run("large serial buf follows current cycle", func(t *testing.T) {
		a := NewArena(0)
		t.Cleanup(a.FreeBuffers)
		a.serialBuf.Grow(32 << 20)
		largeCap := a.serialBuf.Cap()
		require.NoError(t, a.serialBuf.WriteByte(1))
		backing := &a.serialBuf.Bytes()[0]
		a.serialPeak = 32 << 20
		a.Reset()
		require.Equal(t, largeCap, a.serialBuf.Cap(), "repeated large objects reuse scratch")
		require.NoError(t, a.serialBuf.WriteByte(2))
		require.Same(t, backing, &a.serialBuf.Bytes()[0])

		a.serialPeak = 1 << 20
		a.Reset()
		require.Zero(t, a.serialBuf.Cap(), "a later small object releases the old peak")
		a.FreeBuffers()
		require.Zero(t, a.serialBuf.Cap())
	})
}

func TestWriterUsesExactSerializedSize(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	vec, err := vector.NewConstFixed(types.T_int64.ToType(), int64(7), 8192, mp)
	require.NoError(t, err)
	t.Cleanup(func() { vec.Free(mp) })
	bat := batch.NewWithSize(1)
	bat.SetVector(0, vec)
	bat.SetRowCount(vec.Length())
	arena := NewArena(0)
	t.Cleanup(arena.FreeBuffers)
	fs, err := fileservice.NewMemoryFS(
		defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil,
	)
	require.NoError(t, err)
	objectID := NewObjectid()
	writer, err := NewObjectWriter(BuildObjectNameWithObjectID(&objectID), fs, 0, []uint16{0}, arena)
	require.NoError(t, err)
	_, err = writer.Write(bat)
	require.NoError(t, err)

	var expected bytes.Buffer
	h := IOEntryHeader{IOET_ColData, IOET_ColumnData_CurrVer}
	_, err = expected.Write(EncodeIOEntryHeader(&h))
	require.NoError(t, err)
	require.NoError(t, vec.MarshalBinaryWithBuffer(&expected))
	require.Equal(t, expected.Bytes(), arena.serialBuf.Bytes())
	require.Equal(t, expected.Len(), arena.serialPeak)
	require.Less(t, arena.serialBuf.Cap(), vec.Size())
}

func TestBoolZoneMapPersistence(t *testing.T) {
	ctx := context.Background()
	service, err := fileservice.NewFileService(ctx, fileservice.Config{Name: defines.LocalFileServiceName, Backend: "DISK", DataDir: t.TempDir(), Cache: fileservice.DisabledCacheConfig}, nil)
	require.NoError(t, err)
	defer service.Close(ctx)
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_bool.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int8.ToType(), mp)
	defer bat.Clean(mp)
	require.NoError(t, vector.AppendFixedList(bat.Vecs[0], []bool{false, true}, nil, mp))
	require.NoError(t, vector.AppendFixedList(bat.Vecs[1], []int8{0, 1}, nil, mp))
	bat.SetRowCount(2)
	writer, err := NewObjectWriterSpecial(WriterNormal, "bool.blk", service)
	require.NoError(t, err)
	writer.SetSortKeySeqnum(0)
	for _, legacy := range []bool{true, false} {
		block, err := writer.Write(bat)
		require.NoError(t, err)
		zm := index.NewZM(types.T_bool, 0)
		if legacy {
			index.UpdateZM(zm, []byte{0})
		} else {
			require.NoError(t, index.BatchUpdateZM(zm, bat.Vecs[0]))
		}
		require.Equal(t, !legacy, types.DecodeBool(zm.GetMaxBuf()))
		block.ColumnMeta(0).SetZoneMap(zm)
	}
	_, err = writer.WriteEnd(ctx, WriteOptions{Type: WriteTS, Val: time.Now()})
	require.NoError(t, err)
	reader, err := NewObjectReaderWithStr("bool.blk", service)
	require.NoError(t, err)
	loaded, err := reader.ReadAllMeta(ctx, mp)
	require.NoError(t, err)
	meta, ok := loaded.DataMeta()
	require.True(t, ok)
	for i := uint32(0); i < 2; i++ {
		col := meta.GetBlockMeta(i).MustGetColumn(0)
		require.Equal(t, i == 1, types.DecodeBool(col.rawZoneMap().GetMaxBuf()), "writer must preserve physical bounds")
		require.True(t, types.DecodeBool(col.ZoneMap().GetMaxBuf()), "reader must protect legacy bounds")
	}
	raw, err := reader.ReadExtent(ctx, meta.BlockHeader().ZoneMapArea())
	require.NoError(t, err)
	area := ZoneMapArea(raw)
	// The existing area API exposes the block's metadata length from each index.
	first := area.GetZoneMap(0, 0)
	require.Len(t, first, 2*ZoneMapSize)
	require.True(t, types.DecodeBool(first.GetMaxBuf()))
	offset, _ := BlockIndex(raw).BlockMetaPos(0)
	require.False(t, types.DecodeBool(ZoneMap(raw[offset:offset+ZoneMapSize]).GetMaxBuf()))
}

func TestObjectWriterRejectsUnresolvedTypeBeforeMutation(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(t.Context())
	for _, entry := range []string{"Write", "WriteWithoutSeqnum", "WriteSubBlock"} {
		for _, flat := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/flat=%v", entry, flat), func(t *testing.T) {
				arena := NewArena(1024)
				defer arena.FreeBuffers()
				id := NewObjectid()
				writer, err := NewObjectWriter(BuildObjectNameWithObjectID(&id), fs, 0, []uint16{0, 1}, arena)
				require.NoError(t, err)
				bat := batch.NewWithSize(2)
				defer bat.Clean(mp)
				bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(7), false, mp))
				if flat {
					bat.Vecs[1] = vector.NewVec(types.T_any.ToType(), mp)
					require.NoError(t, vector.AppendNull(bat.Vecs[1], mp))
				} else {
					bat.Vecs[1] = vector.NewConstNull(types.T_any.ToType(), 1, mp)
				}
				bat.SetRowCount(1)
				write := func() error {
					switch entry {
					case "Write":
						_, err := writer.Write(bat)
						return err
					case "WriteWithoutSeqnum":
						_, err := writer.WriteWithoutSeqnum(bat)
						return err
					default:
						_, _, err := writer.WriteSubBlock(bat, CkpMetaStart)
						return err
					}
				}
				err = write()
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
				require.Zero(t, writer.originSize)
				require.Zero(t, writer.lastId)
				require.Zero(t, arena.serialPeak)
				require.Zero(t, arena.usedOffset)
				for _, blocks := range writer.blocks {
					require.Empty(t, blocks)
				}
				bat.Vecs[1].Free(mp)
				bat.Vecs[1] = vector.NewConstNull(types.T_text.ToType(), 1, mp)
				require.NoError(t, write(), "supported same-schema retry")
				require.EqualValues(t, 1, writer.lastId)
				origin := writer.originSize
				bat.Vecs[1].Free(mp)
				bat.Vecs[1] = vector.NewConstNull(types.T_any.ToType(), 1, mp)
				require.True(t, moerr.IsMoErrCode(write(), moerr.ErrNotSupported))
				require.Equal(t, origin, writer.originSize, "later rejection preserves an admitted block")
				require.EqualValues(t, 1, writer.lastId)
				_, err = writer.WriteEnd(t.Context())
				require.NoError(t, err)
			})
		}
	}
	require.Zero(t, mp.CurrNB())
}

func TestObjectWriterSortKeyZoneMapSparseAndNonMonotonic(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	tests := []struct {
		name          string
		seqnums       []uint16
		colVals       [][]int64
		sortKeySeqnum uint16
		wantInited    bool
		wantMin       int64
		wantMax       int64
	}{
		{
			name:    "non-monotonic composite pk evolved layout",
			seqnums: []uint16{0, 1, 3, 2},
			colVals: [][]int64{
				{1, 2},
				{10, 20},
				{1000, 2000}, // added user column at positional idx 2, seqnum 3
				{50, 60},     // composite PK at positional idx 3, seqnum 2
			},
			sortKeySeqnum: 2,
			wantInited:    true,
			wantMin:       50,
			wantMax:       60,
		},
		{
			name:    "sparse dropped column layout with sortKey >= len(colmeta)",
			seqnums: []uint16{0, 5},
			colVals: [][]int64{
				{1, 2},
				{700, 800},
			},
			sortKeySeqnum: 5,
			wantInited:    true,
			wantMin:       700,
			wantMax:       800,
		},
		{
			name:    "absent sortKey seqnum leaves sortKey zonemap uninitialized",
			seqnums: []uint16{0, 5},
			colVals: [][]int64{
				{1, 2},
				{700, 800},
			},
			sortKeySeqnum: 99,
			wantInited:    false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			defer fs.Close(ctx)

			bat := batch.NewWithSize(len(tc.colVals))
			defer bat.Clean(mp)
			metas := make([]ColumnMeta, len(tc.colVals))
			for i, vals := range tc.colVals {
				vec := vector.NewVec(types.T_int64.ToType(), mp)
				require.NoError(t, vector.AppendFixedList(vec, vals, nil, mp))
				bat.Vecs[i] = vec
				zm := index.NewZM(types.T_int64, 0)
				require.NoError(t, index.BatchUpdateZM(zm, vec))
				meta := BuildObjectColumnMeta()
				meta.SetZoneMap(zm)
				metas[i] = meta
			}
			bat.SetRowCount(len(tc.colVals[0]))

			id := NewObjectid()
			objName := BuildObjectNameWithObjectID(&id)
			writer, err := NewObjectWriter(objName, fs, 0, tc.seqnums, nil)
			require.NoError(t, err)
			writer.SetSortKeySeqnum(tc.sortKeySeqnum)
			_, err = writer.Write(bat)
			require.NoError(t, err)
			writer.WriteObjectMeta(ctx, uint32(bat.RowCount()), metas)
			blocks, err := writer.WriteEnd(ctx)
			require.NoError(t, err)
			require.Len(t, blocks, 1)

			stats := writer.GetObjectStats()
			zm := stats.SortKeyZoneMap()
			require.Equal(t, tc.wantInited, zm.IsInited())
			if tc.wantInited {
				require.Equal(t, tc.wantMin, types.DecodeInt64(zm.GetMinBuf()))
				require.Equal(t, tc.wantMax, types.DecodeInt64(zm.GetMaxBuf()))
			}

			loc := BuildLocation(objName, blocks[0].BlockHeader().MetaLocation(), blocks[0].GetRows(), blocks[0].GetID())
			loaded, err := FastLoadObjectMeta(ctx, &loc, false, fs)
			require.NoError(t, err)
			dataMeta := loaded.MustDataMeta()
			require.Equal(t, tc.sortKeySeqnum, dataMeta.BlockHeader().SortKey())
			for i, seq := range tc.seqnums {
				colZM := dataMeta.MustGetColumn(seq).ZoneMap()
				require.True(t, colZM.IsInited())
				require.Equal(t, tc.colVals[i][0], types.DecodeInt64(colZM.GetMinBuf()))
				require.Equal(t, tc.colVals[i][len(tc.colVals[i])-1], types.DecodeInt64(colZM.GetMaxBuf()))
			}
		})
	}
	require.Zero(t, mp.CurrNB())
}

func TestPrepareZoneMapAreaHighMetaColumnCountNoOverflow(t *testing.T) {
	for _, count := range []uint16{1023, 1024, 1025} {
		for _, blockCount := range []uint32{1, 2} {
			t.Run(fmt.Sprintf("%d-slots-%d-blocks", count, blockCount), func(t *testing.T) {
				ctx := t.Context()
				mp := mpool.MustNewZero()
				defer func() {
					require.Zero(t, mp.CurrNB())
					mpool.DeleteMPool(mp)
				}()
				fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
				require.NoError(t, err)
				defer fs.Close(ctx)

				lastSeqnum := count - 1
				id := NewObjectid()
				objName := BuildObjectNameWithObjectID(&id)
				writer, err := NewObjectWriter(objName, fs, 0, []uint16{0, lastSeqnum}, nil)
				require.NoError(t, err)
				writer.SetSortKeySeqnum(lastSeqnum)

				objectZMs := []ZoneMap{index.NewZM(types.T_int64, 0), index.NewZM(types.T_int64, 0)}
				for i := range blockCount {
					bat := batch.NewWithSize(2)
					defer bat.Clean(mp)
					for col := range bat.Vecs {
						min := int64(100*i) + int64(10*col) + 42
						bat.Vecs[col] = vector.NewVec(types.T_int64.ToType(), mp)
						require.NoError(t, vector.AppendFixedList(bat.Vecs[col], []int64{min, min + 5}, nil, mp))
						require.NoError(t, index.BatchUpdateZM(objectZMs[col], bat.Vecs[col]))
					}
					bat.SetRowCount(2)
					block, err := writer.Write(bat)
					require.NoError(t, err)
					for col, seqnum := range []uint16{0, lastSeqnum} {
						zm := index.NewZM(types.T_int64, 0)
						require.NoError(t, index.BatchUpdateZM(zm, bat.Vecs[col]))
						block.ColumnMeta(seqnum).SetZoneMap(zm)
					}
				}
				objectCols := []ColumnMeta{BuildObjectColumnMeta(), BuildObjectColumnMeta()}
				for i, col := range objectCols {
					col.SetZoneMap(objectZMs[i])
				}
				writer.WriteObjectMeta(ctx, 2*blockCount, objectCols)
				blocks, err := writer.WriteEnd(ctx)
				require.NoError(t, err)
				require.Len(t, blocks, int(blockCount))

				stats := writer.GetObjectStats()
				statsZM := stats.SortKeyZoneMap()
				require.True(t, statsZM.IsInited())
				require.Equal(t, int64(52), types.DecodeInt64(statsZM.GetMinBuf()))
				require.Equal(t, 57+100*int64(blockCount-1), types.DecodeInt64(statsZM.GetMaxBuf()))

				ext := blocks[0].BlockHeader().MetaLocation()
				reader, err := NewObjectReader(&objName, &ext, fs)
				require.NoError(t, err)
				meta, err := reader.ReadAllMeta(ctx, mp)
				require.NoError(t, err)
				dataMeta := meta.MustDataMeta()
				require.Equal(t, count, dataMeta.BlockHeader().MetaColumnCount())
				raw, err := reader.ReadExtent(ctx, dataMeta.BlockHeader().ZoneMapArea())
				require.NoError(t, err)
				area := ZoneMapArea(raw)
				require.Equal(t, blockCount, area.BlockCount())
				blockLength := uint32(count) * ZoneMapSize
				for i := range blockCount {
					offset, length := BlockIndex(area).BlockMetaPos(i)
					require.Equal(t, BlockIndex(area).Length()+i*blockLength, offset)
					require.Equal(t, blockLength, length)
					first := area.GetZoneMap(0, i)
					require.Len(t, first, int(blockLength))
					require.True(t, first[:ZoneMapSize].IsInited())
					require.Equal(t, 42+100*int64(i), types.DecodeInt64(first.GetMinBuf()))
					require.Equal(t, 47+100*int64(i), types.DecodeInt64(first.GetMaxBuf()))
					last := area.GetZoneMap(lastSeqnum, i)
					require.Len(t, last, ZoneMapSize)
					require.True(t, last.IsInited())
					require.Equal(t, 52+100*int64(i), types.DecodeInt64(last.GetMinBuf()))
					require.Equal(t, 57+100*int64(i), types.DecodeInt64(last.GetMaxBuf()))
				}

				if count >= 1024 {
					// Reproduce the old writer: both each length and every subsequent
					// offset were computed from the wrapped uint16 length.
					legacy := ZoneMapArea(bytes.Clone(area))
					index := BlockIndex(legacy)
					legacyLength := uint32(uint16(blockLength))
					for i := range blockCount {
						index.SetBlockMetaPos(i, index.Length()+i*legacyLength, legacyLength)
					}
					for i := range blockCount {
						for _, seqnum := range []uint16{0, lastSeqnum} {
							if blockCount == 1 {
								want := area.GetZoneMap(seqnum, i)
								got := legacy.GetZoneMap(seqnum, i)
								require.Len(t, got, len(want))
								require.Equal(t, want[:ZoneMapSize], got[:ZoneMapSize])
							} else {
								require.Nil(t, legacy.GetZoneMap(seqnum, i))
							}
						}
					}
				}
				require.Nil(t, area.GetZoneMap(count, 0))
				require.Nil(t, area.GetZoneMap(0, blockCount))
			})
		}
	}
}

func TestPersistedColumnSeqnumsAndRemapSpecialColumnLayout(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer func() {
		require.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)

	// Non-monotonic sparse layout: seqs [0, 3, 2, ROWID(4), COMMITTS(5), ABORT(6)].
	bat := batch.NewWithSize(6)
	defer bat.Clean(mp)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[3] = vector.NewVec(types.T_Rowid.ToType(), mp)
	bat.Vecs[4] = vector.NewVec(types.T_TS.ToType(), mp)
	bat.Vecs[5] = vector.NewVec(types.T_bool.ToType(), mp)
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(30), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[2], int64(20), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[3], types.Rowid{}, false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[4], types.BuildTS(10, 0), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[5], false, false, mp))
	bat.SetRowCount(1)

	id := NewObjectid()
	objName := BuildObjectNameWithObjectID(&id)
	writer, err := NewObjectWriter(
		objName,
		fs,
		0,
		[]uint16{0, 3, 2, SEQNUM_ROWID, SEQNUM_COMMITTS, SEQNUM_ABORT},
		nil,
	)
	require.NoError(t, err)
	writer.SetAppendable()
	_, err = writer.Write(bat)
	require.NoError(t, err)
	blocks, err := writer.WriteEnd(ctx)
	require.NoError(t, err)
	require.Len(t, blocks, 1)

	gotSeqnums := PersistedColumnSeqnums(blocks[0])
	require.Equal(t, []uint16{0, 3, 2, 4, 5, 6}, gotSeqnums)

	rawLayout := ResolveSpecialColumnLayout(blocks[0])
	require.Equal(t, SpecialColumnLayout{PhysicalAddr: 4, CommitTS: 5, Abort: 6}, rawLayout)
	require.True(t, rawLayout.IsSpecial(4))
	require.True(t, rawLayout.IsSpecial(5))
	require.True(t, rawLayout.IsSpecial(6))
	require.False(t, rawLayout.IsSpecial(2))
	require.False(t, rawLayout.IsSpecial(InvalidSpecialColumnPosition))

	remapped := RemapSpecialColumnLayout(rawLayout, gotSeqnums)
	require.Equal(t, SpecialColumnLayout{PhysicalAddr: 3, CommitTS: 4, Abort: 5}, remapped)
	require.Equal(t, SpecialColumnLayout{
		PhysicalAddr: InvalidSpecialColumnPosition,
		CommitTS:     InvalidSpecialColumnPosition,
		Abort:        InvalidSpecialColumnPosition,
	}, RemapSpecialColumnLayout(rawLayout, []uint16{0, 3, 2}))
}
