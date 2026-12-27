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

func TestBoolZoneMapPersistence(t *testing.T) {
	ctx := context.Background()
	service, err := fileservice.NewFileService(ctx, fileservice.Config{
		Name: defines.LocalFileServiceName, Backend: "DISK", DataDir: t.TempDir(), Cache: fileservice.DisabledCacheConfig,
	}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { service.Close(ctx) })
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB())
	})
	for _, tc := range []struct {
		name   string
		values []bool
		legacy bool
		rawMax bool
	}{
		{"legacy_mixed", []bool{false, true}, true, false},
		{"mixed", []bool{false, true}, false, true},
		{"all_false", []bool{false, false}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bat := batch.NewWithSize(2)
			t.Cleanup(func() { bat.Clean(mp) })
			bat.Vecs[0] = vector.NewVec(types.T_bool.ToType())
			bat.Vecs[1] = vector.NewVec(types.T_int8.ToType())
			require.NoError(t, vector.AppendFixedList(bat.Vecs[0], tc.values, nil, mp))
			require.NoError(t, vector.AppendFixedList(bat.Vecs[1], []int8{0, 1}, nil, mp))
			bat.SetRowCount(2)
			name := tc.name + ".blk"
			writer, err := NewObjectWriterSpecial(WriterNormal, name, service)
			require.NoError(t, err)
			writer.SetSortKeySeqnum(0)
			block, err := writer.Write(bat)
			require.NoError(t, err)
			zm := index.NewZM(types.T_bool, 0)
			if tc.legacy {
				index.UpdateZM(zm, []byte{0})
			} else {
				require.NoError(t, index.BatchUpdateZM(zm, bat.Vecs[0]))
			}
			require.Equal(t, tc.rawMax, types.DecodeBool(zm.GetMaxBuf()))
			block.ColumnMeta(0).SetZoneMap(zm)
			writer.WriteObjectMeta(ctx, 2, []ColumnMeta{block.ColumnMeta(0), block.ColumnMeta(1)})
			_, err = writer.WriteEnd(ctx, WriteOptions{Type: WriteTS, Val: time.Now()})
			require.NoError(t, err)

			stats := writer.GetObjectStats()
			rawStats := ZoneMap(stats[zoneMapOffset : zoneMapOffset+zoneMapLen])
			require.Equal(t, tc.rawMax, types.DecodeBool(rawStats.GetMaxBuf()), "排序键序列化保持真实边界")
			require.True(t, types.DecodeBool(stats.SortKeyZoneMap().GetMaxBuf()))

			reader, err := NewObjectReaderWithStr(name, service)
			require.NoError(t, err)
			loaded, err := reader.ReadAllMeta(ctx, mp)
			require.NoError(t, err)
			meta, ok := loaded.DataMeta()
			require.True(t, ok)
			for _, col := range []ColumnMeta{meta.MustGetColumn(0), meta.GetBlockMeta(0).MustGetColumn(0)} {
				raw := ZoneMap(col[zoneMapOff : zoneMapOff+zoneMapLen])
				require.Equal(t, tc.rawMax, types.DecodeBool(raw.GetMaxBuf()), "写入不能使用兼容读视图")
				require.True(t, types.DecodeBool(col.ZoneMap().GetMaxBuf()), "读取必须保留可能存在的 true")
			}
			raw, err := reader.ReadExtent(ctx, meta.BlockHeader().ZoneMapArea())
			require.NoError(t, err)
			area := ZoneMapArea(raw)
			view := area.GetZoneMap(0, 0)
			require.Len(t, view, 2*ZoneMapSize)
			require.True(t, types.DecodeBool(view.GetMaxBuf()))
			offset, _ := BlockIndex(raw).BlockMetaPos(0)
			require.Equal(t, tc.rawMax, types.DecodeBool(ZoneMap(raw[offset:offset+ZoneMapSize]).GetMaxBuf()))
		})
	}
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

	obj, err := DecodeCached(vec1.Entries[0].CachedData)
	assert.Nil(t, err)
	vector1 := obj.(*vector.Vector)
	assert.Equal(t, int8(3), vector.MustFixedColWithTypeCheck[int8](vector1)[3])

	obj, err = DecodeCached(vec1.Entries[1].CachedData)
	assert.Nil(t, err)
	vector2 := obj.(*vector.Vector)
	assert.Equal(t, int32(3), vector.MustFixedColWithTypeCheck[int32](vector2)[3])

	obj, err = DecodeCached(vec1.Entries[2].CachedData)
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

	obj, err = DecodeCached(vec2.Entries[0].CachedData)
	assert.Nil(t, err)
	vector1 = obj.(*vector.Vector)
	assert.Equal(t, int8(3), vector.MustFixedColWithTypeCheck[int8](vector1)[3])

	obj, err = DecodeCached(vec2.Entries[1].CachedData)
	assert.Nil(t, err)
	vector2 = obj.(*vector.Vector)
	assert.Equal(t, int32(3), vector.MustFixedColWithTypeCheck[int32](vector2)[3])

	obj, err = DecodeCached(vec2.Entries[2].CachedData)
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

func TestObjectWriterPropagatesMarshalError(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	fs, err := fileservice.NewMemoryFS(
		defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil,
	)
	require.NoError(t, err)
	objectID := NewObjectid()
	writer, err := NewObjectWriter(
		BuildObjectNameWithObjectID(&objectID), fs, 0, []uint16{0}, nil,
	)
	require.NoError(t, err)

	invalid := vector.NewVec(types.T_text.ToType())
	invalid.SetLength(1) // Deliberately omit the required varlena descriptor.
	bat := batch.NewWithSize(1)
	bat.SetVector(0, invalid)
	bat.SetRowCount(1)
	defer bat.Clean(mp)

	_, err = writer.Write(bat)
	require.ErrorContains(t, err, "vector data is shorter than its marshal length")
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
}

func serializationBatch(t testing.TB, constant bool) *batch.Batch {
	t.Helper()
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(1)
	t.Cleanup(func() {
		bat.Clean(mp)
		mpool.DeleteMPool(mp)
	})
	if constant {
		bat.Vecs[0] = vector.NewConstNull(types.T_varchar.ToType(), BlockMaxRows, mp)
	} else {
		bat.Vecs[0] = vector.NewVec(types.T_int8.ToType())
		for i := range 8000 {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int8(i), i%2 == 0, mp))
		}
	}
	bat.SetRowCount(bat.Vecs[0].Length())
	return bat
}

func TestObjectWriterPreallocatesVectorWireSize(t *testing.T) {
	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(t.Context())
	for _, constant := range []bool{false, true} {
		bat := serializationBatch(t, constant)
		arena := NewArena(1 << 20)
		defer arena.FreeBuffers()
		id := NewObjectid()
		writer, err := NewObjectWriter(BuildObjectNameWithObjectID(&id), fs, 0, []uint16{0}, arena)
		require.NoError(t, err)
		_, err = writer.Write(bat)
		require.NoError(t, err)

		// A nullable column needs more than its data. A constant NULL
		// column needs much less than its logical row count suggests.
		payload, err := bat.Vecs[0].MarshalBinary()
		require.NoError(t, err)
		var expected bytes.Buffer
		expected.Grow(IOEntryHeaderSize + len(payload))
		expected.Write(EncodeIOEntryHeader(&IOEntryHeader{IOET_ColData, IOET_ColumnData_CurrVer}))
		expected.Write(payload)
		require.Equal(t, expected.Bytes(), arena.serialBuf.Bytes())
		require.Equal(t, expected.Cap(), arena.serialBuf.Cap())
	}
}

func BenchmarkObjectWriterSerialization(b *testing.B) {
	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(b, err)
	defer fs.Close(b.Context())
	id := NewObjectid()
	name := BuildObjectNameWithObjectID(&id)
	for _, constant := range []bool{false, true} {
		b.Run(fmt.Sprintf("constant=%t", constant), func(b *testing.B) {
			bat := serializationBatch(b, constant)
			b.ReportAllocs()
			for b.Loop() {
				w, err := NewObjectWriter(name, fs, 0, []uint16{0}, nil)
				if err != nil {
					b.Fatal(err)
				}
				if _, err = w.Write(bat); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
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
				bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(7), false, mp))
				if flat {
					bat.Vecs[1] = vector.NewVec(types.T_any.ToType())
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

func TestObjectWriterRejectsPartialBlock(t *testing.T) {
	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	defer fs.Close(t.Context())
	id := NewObjectid()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	arena := NewArena(8 << 10)
	defer arena.FreeBuffers()
	name := BuildObjectNameWithObjectID(&id)
	writer, err := NewObjectWriter(name, fs, 0, []uint16{0, 1}, arena)
	require.NoError(t, err)
	bat := batch.NewWithSize(2)
	defer bat.Clean(mp)
	for i := range bat.Vecs {
		bat.Vecs[i] = vector.NewVec(types.T_int64.ToType())
		require.NoError(t, vector.AppendFixed(bat.Vecs[i], int64(i), false, mp))
	}
	bat.SetRowCount(1)
	_, err = writer.Write(bat)
	require.NoError(t, err)
	before := writer.GetOrignalSize()
	require.Positive(t, before)
	usedOffset := arena.usedOffset
	totalRequested := arena.totalRequested
	serialPeak := arena.serialPeak

	// Fail after the first column was serialized. The rejected block must
	// contribute neither its partial size nor a sequence number to a retry.
	invalid := batch.NewWithSize(2)
	defer invalid.Clean(mp)
	invalid.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	// Make the first column larger than the previous peak before failure.
	require.NoError(t, vector.AppendFixedList(invalid.Vecs[0], []int64{1, 2, 3}, nil, mp))
	invalid.Vecs[1] = vector.NewVec(types.T_int64.ToType())
	invalid.Vecs[1].SetLength(3)
	invalid.SetRowCount(3)

	t.Run("infer schema on successful retry", func(t *testing.T) {
		// A writer with no declared schema can still infer it from the first
		// successful block, even if the rejected batch had a different width.
		firstID := NewObjectid()
		first, err := NewObjectWriter(BuildObjectNameWithObjectID(&firstID), fs, 0, nil, nil)
		require.NoError(t, err)
		_, err = first.Write(invalid)
		require.Error(t, err)
		require.Empty(t, first.GetSeqnums())
		one := batch.NewWithSize(1)
		one.Vecs[0] = bat.Vecs[0]
		one.SetRowCount(1)
		_, err = first.Write(one)
		require.NoError(t, err)
		require.Equal(t, []uint16{0}, first.GetSeqnums())
	})

	t.Run("discard scratch grown during fallback compression", func(t *testing.T) {
		// The first column cannot be compressed directly into this arena.
		small := NewArena(1)
		defer small.FreeBuffers()
		smallID := NewObjectid()
		w, err := NewObjectWriter(BuildObjectNameWithObjectID(&smallID), fs, 0, []uint16{0, 1}, small)
		require.NoError(t, err)
		initial := small.Allocated()
		_, err = w.Write(invalid)
		require.Error(t, err)
		require.Equal(t, initial, small.Allocated())
		require.Zero(t, small.totalRequested)
		_, err = w.Write(bat)
		require.NoError(t, err)
		require.NotEmpty(t, small.compressBuf)
	})

	for _, write := range []func(*batch.Batch) (BlockObject, error){writer.Write, writer.WriteWithoutSeqnum} {
		for range 2 {
			block, err := write(invalid)
			require.Error(t, err)
			require.Nil(t, block)
			require.Equal(t, before, writer.GetOrignalSize())
			require.Equal(t, usedOffset, arena.usedOffset)
			require.Equal(t, totalRequested, arena.totalRequested)
			require.Equal(t, serialPeak, arena.serialPeak)
			require.Zero(t, arena.serialBuf.Len())
		}
	}
	block, size, err := writer.WriteSubBlock(invalid, CkpMetaStart)
	require.Error(t, err)
	require.Nil(t, block)
	require.Zero(t, size)
	require.Equal(t, before, writer.GetOrignalSize())
	require.Len(t, writer.blocks, 2, "a failed first sub-block must not publish empty schema slots")
	block, err = writer.Write(bat)
	require.NoError(t, err)
	require.Equal(t, uint16(1), block.BlockHeader().Sequence())
	require.Equal(t, 2*before, writer.GetOrignalSize())
	denseBlock, err := writer.WriteWithoutSeqnum(bat)
	require.NoError(t, err)
	require.Equal(t, uint16(2), denseBlock.BlockHeader().Sequence())
	require.Equal(t, 3*before, writer.GetOrignalSize())
	blocks, err := writer.WriteEnd(t.Context())
	require.NoError(t, err)
	require.Len(t, blocks, 3)

	reader, err := NewObjectReaderWithStr(name.String(), fs)
	require.NoError(t, err)
	meta, err := reader.ReadAllMeta(t.Context(), mp)
	require.NoError(t, err)
	dataMeta, ok := meta.DataMeta()
	require.True(t, ok)
	require.Equal(t, uint32(3), dataMeta.BlockCount())
	require.Zero(t, objectMetaV3(meta[IOEntryHeaderSize:]).SubMetaCount())
}
