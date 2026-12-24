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
	"fmt"
	"os"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/pb/gossip"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

type releaseTrackingData struct {
	releases *atomic.Int32
	bytes    []byte
}

func (r *releaseTrackingData) Size() int64 {
	return int64(len(r.bytes))
}

func (r *releaseTrackingData) Bytes() []byte {
	return r.bytes
}

func (r *releaseTrackingData) Slice(int) fscache.Data {
	return r
}

func (r *releaseTrackingData) Retain() {
}

func (r *releaseTrackingData) Release() {
	r.releases.Add(1)
}

type validatedVectorBytesProbe struct {
	backing    []byte
	bytesCalls atomic.Int32
}

func (d *validatedVectorBytesProbe) Bytes() []byte {
	d.bytesCalls.Add(1)
	return bytes.Clone(d.backing)
}

func (d *validatedVectorBytesProbe) Size() int64            { return int64(len(d.backing)) }
func (d *validatedVectorBytesProbe) BackingSize() int64     { return int64(cap(d.backing)) }
func (d *validatedVectorBytesProbe) Slice(int) fscache.Data { return d }
func (d *validatedVectorBytesProbe) Retain()                {}
func (d *validatedVectorBytesProbe) Release()               {}
func (d *validatedVectorBytesProbe) validatedVectorSnapshot() []byte {
	return bytes.Clone(d.backing)
}
func (d *validatedVectorBytesProbe) validatedVectorBackingForScope() []byte {
	return d.backing
}

func TestValidatedVectorCacheDataSizesDoNotSnapshot(t *testing.T) {
	probe := &validatedVectorBytesProbe{backing: make([]byte, 9, 16)}
	data := &validatedVectorCacheData{data: probe}
	require.True(t, isValidatedVectorCacheData(data))
	require.Equal(t, int64(9), data.Size())
	require.Equal(t, int64(16), data.BackingSize())
	require.Zero(t, probe.bytesCalls.Load())
}

type partialReadErrorFS struct {
	fileservice.FileService
	data  fscache.Data
	err   error
	reads atomic.Int32
}

func (p *partialReadErrorFS) Name() string {
	return "partial-read-error"
}

func (p *partialReadErrorFS) Read(_ context.Context, vector *fileservice.IOVector) error {
	p.reads.Add(1)
	if len(vector.Entries) > 0 {
		vector.Entries[0].CachedData = p.data
	}
	return p.err
}

func TestMaterializeCachedAliasedWindowOmitsUnselectedArea(t *testing.T) {
	writerMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(writerMP)
	source := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(source, bytes.Repeat([]byte{'x'}, 1<<20), false, writerMP))
	for i := 0; i < 8; i++ {
		require.NoError(t, vector.AppendBytes(source, bytes.Repeat([]byte{'s'}, 32), false, writerMP))
	}
	values := vector.MustFixedColNoTypeCheck[types.Varlena](source)
	for i := 2; i < len(values); i++ {
		values[i] = values[1]
	}
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(writerMP)
	encoded := append(EncodeIOEntryHeader(&IOEntryHeader{
		Type: IOET_ColData, Version: IOET_ColumnData_V2,
	}), payload...)
	data := fileservice.NewBytes(encoded)
	defer data.Release()
	queryMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(queryMP)
	window, err := MaterializeCachedVectorWindow(data, 2, 6, queryMP)
	require.NoError(t, err)
	defer window.Free(queryMP)
	require.Less(t, window.Allocated(), 1<<20)
	for row := 0; row < 6; row++ {
		require.Equal(t, bytes.Repeat([]byte{'s'}, 32), window.GetBytesAt(row))
	}
}

func TestMaterializeCachedAliasedWindowPreservesNullSmallSharedAndGrouping(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	source := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(source, bytes.Repeat([]byte("a"), 64), false, mp))
	require.NoError(t, vector.AppendBytes(source, []byte("small"), false, mp))
	require.NoError(t, vector.AppendBytes(source, nil, true, mp))
	require.NoError(t, vector.AppendBytes(source, bytes.Repeat([]byte("b"), 64), false, mp))
	require.NoError(t, vector.AppendBytes(source, bytes.Repeat([]byte("c"), 64), false, mp))
	values := vector.MustFixedColNoTypeCheck[types.Varlena](source)
	values[4] = values[0]
	source.GetGrouping().Add(1)
	source.GetGrouping().Add(4)
	grouped, err := materializeAliasedVarlenaWindow(source, 0, 5, mp)
	require.NoError(t, err)
	require.True(t, grouped.GetGrouping().Contains(1))
	require.True(t, grouped.GetGrouping().Contains(4))
	grouped.Free(mp)
	encoded := marshalLegacyTestColumn(t, source)
	source.Free(mp)
	data := fileservice.NewBytes(encoded)
	defer data.Release()
	window, err := MaterializeCachedVectorWindow(data, 0, 5, mp)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte("a"), 64), window.GetBytesAt(0))
	require.Equal(t, []byte("small"), window.GetBytesAt(1))
	require.True(t, window.IsNull(2))
	require.Equal(t, bytes.Repeat([]byte("b"), 64), window.GetBytesAt(3))
	require.Equal(t, window.GetBytesAt(0), window.GetBytesAt(4))
	require.False(t, window.HasGrouping(), "the persisted vector format omits grouping")
	window.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestDecompressColumnExtentRejectsCorruptEncoding(t *testing.T) {
	ctx := context.Background()
	allocator := fileservice.DefaultCacheDataAllocator()
	_, err := DecompressColumnExtent(ctx, nil, NewExtent(compress.Lz4, 0, 0, 0), allocator)
	require.ErrorContains(t, err, "empty object column extent")
	data := []byte("truncated")
	_, err = DecompressColumnExtent(ctx, data,
		NewExtent(compress.None, 0, uint32(len(data)+1), uint32(len(data)+1)), allocator)
	require.ErrorContains(t, err, "does not match")
	_, err = DecompressColumnExtent(ctx, data,
		NewExtent(255, 0, uint32(len(data)), uint32(len(data))), allocator)
	require.ErrorContains(t, err, "unsupported object column compression")
}

func TestBudgetedWindowReadsOrdinaryExtentOnce(t *testing.T) {
	writerMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(writerMP)
	source := vector.NewVec(types.T_int64.ToType())
	for i := int64(0); i < 8; i++ {
		require.NoError(t, vector.AppendFixed(source, i, false, writerMP))
	}
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(writerMP)
	encoded := append(EncodeIOEntryHeader(&IOEntryHeader{
		Type: IOET_ColData, Version: IOET_ColumnData_V2,
	}), payload...)
	fs := &partialReadErrorFS{data: fileservice.NewBytes(encoded)}
	meta := BuildMetaData(1, 1)
	block := meta.GetBlockMeta(0)
	block.BlockHeader().SetRows(8)
	col := block.ColumnMeta(0)
	col.setDataType(uint8(types.T_int64))
	col.setLocation(NewExtent(compress.None, 0, uint32(len(encoded)), uint32(len(encoded))))
	queryMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(queryMP)
	bat, rows, err := ReadOneBlockAllColumnsBudgetedWindow(
		context.Background(), &meta, "test-object", 0, []uint16{0},
		0, 8, 1<<20, fileservice.SkipAllCache, fs, queryMP, nil,
	)
	require.NoError(t, err)
	require.Equal(t, 8, rows)
	require.Equal(t, int32(1), fs.reads.Load())
	require.Equal(t, []int64{0, 1, 2, 3, 4, 5, 6, 7},
		vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]))
	bat.Clean(queryMP)
}

type countingColumnFS struct {
	fileservice.FileService
	reads   atomic.Int32
	failAt  int32
	failErr error
}

func (f *countingColumnFS) Read(ctx context.Context, vector *fileservice.IOVector) error {
	if f.reads.Add(1) == f.failAt {
		return f.failErr
	}
	return f.FileService.Read(ctx, vector)
}

func TestBudgetedAliasedWindowReadsEachSpilledExtentOnce(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	source := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(source, bytes.Repeat([]byte{'x'}, 300<<10), false, mp))
	for i := 0; i < 8; i++ {
		require.NoError(t, vector.AppendBytes(source, bytes.Repeat([]byte{'s'}, 32), false, mp))
	}
	values := vector.MustFixedColNoTypeCheck[types.Varlena](source)
	for i := 2; i < len(values); i++ {
		values[i] = values[1]
	}
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(mp)
	encoded := append(EncodeIOEntryHeader(&IOEntryHeader{
		Type: IOET_ColData, Version: IOET_ColumnData_V2,
	}), payload...)
	rawFS, err := fileservice.NewMemoryFS("budgeted-window-test", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	const name = "aliased-columns"
	ext := writeLegacyTestExtent(t, rawFS, name, encoded, compress.None)
	fs := &countingColumnFS{FileService: rawFS}
	meta := BuildMetaData(1, 6)
	block := meta.GetBlockMeta(0)
	block.BlockHeader().SetRows(9)
	cols := []uint16{0, 1, 2, 3, 4, 5}
	for _, seqnum := range cols {
		col := block.ColumnMeta(seqnum)
		col.setDataType(uint8(types.T_varchar))
		col.setLocation(ext)
	}
	var spills []*testColumnWindowSpill
	factory := func(context.Context) (ColumnWindowSpill, error) {
		file, err := os.CreateTemp(t.TempDir(), "budgeted-column-*")
		if err != nil {
			return nil, err
		}
		spill := &testColumnWindowSpill{File: file}
		spills = append(spills, spill)
		return spill, nil
	}
	bat, rows, err := ReadOneBlockAllColumnsBudgetedWindow(
		ctx, &meta, name, 0, cols, 2, 6, 256<<10,
		fileservice.SkipAllCache, fs, mp, factory,
	)
	require.NoError(t, err)
	require.Equal(t, 6, rows)
	require.Equal(t, int32(len(cols)), fs.reads.Load())
	require.Len(t, spills, len(cols), "each spilled column releases its file before the next")
	for _, spill := range spills {
		require.True(t, spill.closed)
	}
	require.Less(t, bat.Allocated(), 1<<20)
	for _, vec := range bat.Vecs {
		for row := 0; row < rows; row++ {
			require.Equal(t, bytes.Repeat([]byte{'s'}, 32), vec.GetBytesAt(row))
		}
	}
	bat.Clean(mp)
	require.Zero(t, mp.CurrNB())
	spills = nil
	readErr := moerr.NewInternalErrorNoCtx("later column read failed")
	failingFS := &countingColumnFS{FileService: rawFS, failAt: 3, failErr: readErr}
	bat, rows, err = ReadOneBlockAllColumnsBudgetedWindow(
		ctx, &meta, name, 0, cols, 2, 6, 256<<10,
		fileservice.SkipAllCache, failingFS, mp, factory,
	)
	require.Nil(t, bat)
	require.Zero(t, rows)
	require.ErrorIs(t, err, readErr)
	require.Len(t, spills, 3)
	for _, spill := range spills {
		require.True(t, spill.closed)
	}
	require.Zero(t, mp.CurrNB())
}

func TestBudgetedWindowCompactsEarlierColumnsAfterWideLaterColumn(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	fixed := vector.NewVec(types.T_int64.ToType())
	wide := vector.NewVec(types.T_varchar.ToType())
	for row := 0; row < 8; row++ {
		require.NoError(t, vector.AppendFixed(fixed, int64(row), false, mp))
		width := 16
		if row < 2 {
			width = 180 << 10
		}
		require.NoError(t, vector.AppendBytes(wide, bytes.Repeat([]byte{'w'}, width), false, mp))
	}
	fixedEncoded := marshalLegacyTestColumn(t, fixed)
	wideEncoded := marshalLegacyTestColumn(t, wide)
	fixed.Free(mp)
	wide.Free(mp)
	stored := append(fixedEncoded, wideEncoded...)
	rawFS, err := fileservice.NewMemoryFS("budgeted-shrink-test", fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	const name = "narrow-then-wide"
	require.NoError(t, rawFS.Write(ctx, fileservice.IOVector{
		FilePath: name,
		Entries: []fileservice.IOEntry{{
			Offset: 0, Size: int64(len(stored)), Data: stored,
		}},
	}))
	fs := &countingColumnFS{FileService: rawFS}
	meta := BuildMetaData(1, 2)
	block := meta.GetBlockMeta(0)
	block.BlockHeader().SetRows(8)
	block.ColumnMeta(0).setDataType(uint8(types.T_int64))
	block.ColumnMeta(0).setLocation(NewExtent(compress.None, 0,
		uint32(len(fixedEncoded)), uint32(len(fixedEncoded))))
	block.ColumnMeta(1).setDataType(uint8(types.T_varchar))
	block.ColumnMeta(1).setLocation(NewExtent(compress.None, uint32(len(fixedEncoded)),
		uint32(len(wideEncoded)), uint32(len(wideEncoded))))
	var spills []*testColumnWindowSpill
	factory := func(context.Context) (ColumnWindowSpill, error) {
		file, err := os.CreateTemp(t.TempDir(), "budgeted-shrink-*")
		if err != nil {
			return nil, err
		}
		spill := &testColumnWindowSpill{File: file}
		spills = append(spills, spill)
		return spill, nil
	}
	bat, rows, err := ReadOneBlockAllColumnsBudgetedWindow(
		ctx, &meta, name, 0, []uint16{0, 1}, 0, 6, 256<<10,
		fileservice.SkipAllCache, fs, mp, factory,
	)
	require.NoError(t, err)
	require.Equal(t, 1, rows)
	require.Equal(t, 1, bat.Vecs[0].Length())
	require.Equal(t, int64(0), vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], 0))
	require.Equal(t, 1, bat.Vecs[1].Length())
	require.Equal(t, 180<<10, len(bat.Vecs[1].GetBytesAt(0)))
	require.Equal(t, int32(2), fs.reads.Load())
	require.Len(t, spills, 1)
	require.True(t, spills[0].closed)
	bat.Clean(mp)
	require.Zero(t, mp.CurrNB())
}

func (p *partialReadErrorFS) ReadCache(context.Context, *fileservice.IOVector) error {
	return nil
}

type trackingCacheDataAllocator struct {
	data fscache.Data
}

type objectioRemoteCacheClient struct {
	response *query.Response
	sends    atomic.Int32
	releases atomic.Int32
}

func (*objectioRemoteCacheClient) ServiceID() string { return "objectio-remote-cache-test" }

func (c *objectioRemoteCacheClient) SendMessage(
	context.Context,
	string,
	*query.Request,
) (*query.Response, error) {
	c.sends.Add(1)
	return c.response, nil
}

func (*objectioRemoteCacheClient) NewRequest(method query.CmdMethod) *query.Request {
	return &query.Request{CmdMethod: method}
}

func (c *objectioRemoteCacheClient) Release(resp *query.Response) {
	c.releases.Add(1)
	for _, data := range resp.GetCacheDataResponse.ResponseCacheData {
		clear(data.Data)
	}
}

func (*objectioRemoteCacheClient) Close() error { return nil }

type objectioRemoteCacheRouter struct{}

func (objectioRemoteCacheRouter) Target(fscache.CacheKey) string { return "remote" }
func (objectioRemoteCacheRouter) AddItem(gossip.CommonItem)      {}

func (t *trackingCacheDataAllocator) AllocateCacheData(context.Context, int) fscache.Data {
	return t.data
}

func (t *trackingCacheDataAllocator) AllocateCacheDataWithHint(context.Context, int, malloc.Hints) fscache.Data {
	return t.data
}

func (t *trackingCacheDataAllocator) CopyToCacheData(context.Context, []byte) fscache.Data {
	return t.data
}

func TestReadOneBlockWithMetaReleasesPartialReadOnError(t *testing.T) {
	var releases atomic.Int32
	readErr := moerr.NewInternalErrorNoCtx("read canceled after partial cache fill")
	fs := &partialReadErrorFS{
		data: &releaseTrackingData{releases: &releases},
		err:  readErr,
	}

	meta := BuildMetaData(1, 1)
	col := meta.GetBlockMeta(0).ColumnMeta(0)
	col.setDataType(uint8(types.T_int8))
	col.setLocation(NewExtent(1, 0, 1, 1))

	ioVec, err := ReadOneBlockWithMeta(
		context.Background(),
		&meta,
		"test-object",
		0,
		[]uint16{0},
		[]types.Type{types.T_int8.ToType()},
		mpool.MustNewZero(),
		fs,
		constructorFactory,
		fileservice.Policy(0),
	)
	require.ErrorIs(t, err, readErr)
	require.Equal(t, int32(1), releases.Load())
	require.Empty(t, ioVec.Entries)
}

func TestReadOneBlockDoesNotConfuseUserTSWithCommitTS(t *testing.T) {
	readErr := moerr.NewInternalErrorNoCtx("must not read the user timestamp")
	fs := &partialReadErrorFS{err: readErr}

	meta := BuildMetaData(1, 1)
	block := meta.GetBlockMeta(0)
	block.BlockHeader().SetRows(1)
	block.BlockHeader().SetMaxSeqnum(0)
	block.BlockHeader().SetMetaColumnCount(1)
	block.ColumnMeta(0).setDataType(uint8(types.T_TS))
	block.ColumnMeta(0).setLocation(NewExtent(1, 0, 1, 1))

	ioVec, err := ReadOneBlockWithMeta(
		context.Background(),
		&meta,
		"test-object",
		0,
		[]uint16{SEQNUM_COMMITTS},
		[]types.Type{types.T_TS.ToType()},
		mpool.MustNewZero(),
		fs,
		constructorFactory,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	require.Len(t, ioVec.Entries, 1)
	require.NotNil(t, ioVec.Entries[0].CachedData)
	ioVec.ReleaseReadResultOnError()
}

func TestReadOneBlockSynthesizesCommitTSForEmptyMetadata(t *testing.T) {
	readErr := moerr.NewInternalErrorNoCtx("must not issue a storage read")
	fs := &partialReadErrorFS{err: readErr}

	meta := BuildMetaData(1, 1)
	block := meta.GetBlockMeta(0)
	block.BlockHeader().SetRows(1)
	block.BlockHeader().SetMetaColumnCount(0)

	ioVec, err := ReadOneBlockWithMeta(
		context.Background(),
		&meta,
		"empty-metadata",
		0,
		[]uint16{SEQNUM_COMMITTS},
		[]types.Type{types.T_TS.ToType()},
		mpool.MustNewZero(),
		fs,
		constructorFactory,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	require.Len(t, ioVec.Entries, 1)
	require.NotNil(t, ioVec.Entries[0].CachedData)
	ioVec.ReleaseReadResultOnError()
}

func TestReadAllBlocksWithMetaReleasesPartialReadOnError(t *testing.T) {
	var releases atomic.Int32
	readErr := moerr.NewInternalErrorNoCtx("read canceled after partial all-blocks fill")
	fs := &partialReadErrorFS{
		data: &releaseTrackingData{releases: &releases},
		err:  readErr,
	}

	meta := BuildMetaData(1, 1)
	col := meta.GetBlockMeta(0).ColumnMeta(0)
	col.setDataType(uint8(types.T_int8))
	col.setLocation(NewExtent(1, 0, 1, 1))

	ioVec, err := ReadAllBlocksWithMeta(
		context.Background(),
		&meta,
		"test-object",
		[]uint16{0},
		fileservice.Policy(0),
		mpool.MustNewZero(),
		fs,
		constructorFactory,
	)
	require.ErrorIs(t, err, readErr)
	require.Equal(t, int32(1), releases.Load())
	require.Empty(t, ioVec.Entries)
}

func TestReadExtentReleasesPartialReadOnError(t *testing.T) {
	var releases atomic.Int32
	readErr := moerr.NewInternalErrorNoCtx("read canceled after partial extent fill")
	fs := &partialReadErrorFS{
		data: &releaseTrackingData{releases: &releases},
		err:  readErr,
	}
	extent := NewExtent(1, 0, 1, 1)

	_, err := ReadExtent(
		context.Background(),
		"test-object",
		&extent,
		fileservice.Policy(0),
		fs,
		constructorFactory,
	)
	require.ErrorIs(t, err, readErr)
	require.Equal(t, int32(1), releases.Load())
}

func TestConstructorFactoryReleasesDecompressionDataOnError(t *testing.T) {
	var releases atomic.Int32
	allocator := &trackingCacheDataAllocator{
		data: &releaseTrackingData{
			releases: &releases,
			bytes:    make([]byte, 16),
		},
	}

	cacheData, err := constructorFactory(16, compress.Lz4).Decode(
		context.Background(),
		bytes.NewReader([]byte("not-lz4")),
		[]byte("not-lz4"),
		allocator,
	)
	require.Error(t, err)
	require.Nil(t, cacheData)
	require.Equal(t, int32(1), releases.Load())
}

func TestColumnCacheConstructorValidatesAndMarksV2(t *testing.T) {
	mp := mpool.MustNewZero()
	source := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(source, []byte("value longer than inline storage"), false, mp))
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(mp)

	encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
		Type:    IOET_ColData,
		Version: IOET_ColumnData_V2,
	})...)
	encoded = append(encoded, payload...)

	cacheData, err := columnCacheConstructorFactory(int64(len(encoded)), compress.None).Decode(
		context.Background(),
		bytes.NewReader(encoded),
		encoded,
		fileservice.DefaultCacheDataAllocator(),
	)
	require.NoError(t, err)
	require.True(t, isValidatedVectorCacheData(cacheData))
	defer cacheData.Release()

	obj, err := DecodeCached(cacheData)
	require.NoError(t, err)
	require.Equal(t, "value longer than inline storage", obj.(*vector.Vector).GetStringAt(0))

	target := vector.NewVecFromReuse()
	require.NoError(t, MustVectorToCached(target, cacheData))
	require.Equal(t, "value longer than inline storage", target.GetStringAt(0))

	ownedTarget := vector.NewVecFromReuse()
	require.NoError(t, MustVectorToCachedWithMpool(ownedTarget, cacheData, mp))
	require.False(t, ownedTarget.NeedDup())
	require.Equal(t, "value longer than inline storage", ownedTarget.GetStringAt(0))
	invalidOffset := uint32(len(encoded) + 1)
	copy(ownedTarget.GetData()[4:8], types.EncodeUint32(&invalidOffset))
	ownedTarget.GetArea()[0] = 'X'
	ownedTarget.Free(mp)
	require.Equal(t, int64(0), mp.CurrNB())

	obj, err = DecodeCached(cacheData)
	require.NoError(t, err)
	require.Equal(t, "value longer than inline storage", obj.(*vector.Vector).GetStringAt(0))
}

func TestCopyCachedVectorRowsMaterializesOnlySelectedRows(t *testing.T) {
	const (
		rowCount = 8192
		valueLen = 119
	)

	writerMP := mpool.MustNewZero()
	source := vector.NewVec(types.T_varchar.ToType())
	for i := 0; i < rowCount; i++ {
		value := bytes.Repeat([]byte{byte('a' + i%26)}, valueLen)
		require.NoError(t, vector.AppendBytes(source, value, false, writerMP))
	}
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(writerMP)
	require.Zero(t, writerMP.CurrNB())
	mpool.DeleteMPool(writerMP)

	encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
		Type:    IOET_ColData,
		Version: IOET_ColumnData_V2,
	})...)
	encoded = append(encoded, payload...)
	cacheData, err := validateVectorCacheData(fileservice.NewBytes(encoded))
	require.NoError(t, err)
	require.True(t, isValidatedVectorCacheData(cacheData))
	defer cacheData.Release()

	queryMP, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	defer mpool.DeleteMPool(queryMP)

	sels := []int64{0, 7, 511, 1024, 2047, 4095, 6000, 7001, 8000, 8191}
	selected := vector.NewOffHeapVecWithType(types.T_varchar.ToType())
	require.NoError(t, CopyCachedVectorRows(selected, cacheData, sels, queryMP))
	require.Equal(t, len(sels), selected.Length())
	for i, sel := range sels {
		require.Equal(
			t,
			bytes.Repeat([]byte{byte('a' + int(sel)%26)}, valueLen),
			selected.GetBytesAt(i),
		)
	}

	// The result owns its payload. Mutating it cannot invalidate the cache's
	// validation marker or affect a later selected-row materialization.
	selected.GetBytesAt(0)[0] = 'X'
	again := vector.NewOffHeapVecWithType(types.T_varchar.ToType())
	require.NoError(t, CopyCachedVectorRows(again, cacheData, sels[:1], queryMP))
	require.Equal(t, bytes.Repeat([]byte{'a'}, valueLen), again.GetBytesAt(0))
	probe := &validatedVectorBytesProbe{
		backing: cacheData.(validatedVectorCacheDataMarker).validatedVectorBackingForScope(),
	}
	probeResult := vector.NewOffHeapVecWithType(types.T_varchar.ToType())
	require.NoError(t, CopyCachedVectorRows(probeResult, probe, sels[:1], queryMP))
	require.Zero(t, probe.bytesCalls.Load(), "sealed backing must not be cloned before scoped materialization")

	invalidRows := vector.NewOffHeapVecWithType(types.T_varchar.ToType())
	require.NotPanics(t, func() {
		err = CopyCachedVectorRows(invalidRows, cacheData, []int64{-1, rowCount}, queryMP)
	})
	require.Error(t, err)
	require.Zero(t, invalidRows.Length())
	wrongType := vector.NewOffHeapVecWithType(types.T_int64.ToType())
	require.Error(t, CopyCachedVectorRows(wrongType, cacheData, sels[:1], queryMP))
	widerType := vector.NewOffHeapVecWithType(types.New(types.T_varchar, 512, 0))
	require.NoError(t, CopyCachedVectorRows(widerType, cacheData, sels[:1], queryMP))
	require.Equal(t, bytes.Repeat([]byte{'a'}, valueLen), widerType.GetBytesAt(0))
	window, err := MaterializeCachedVectorWindow(cacheData, 7000, 3, queryMP)
	require.NoError(t, err)
	require.Equal(t, 3, window.Length())
	require.Equal(t, bytes.Repeat([]byte{byte('a' + 7000%26)}, valueLen), window.GetBytesAt(0))
	window.Free(queryMP)
	_, err = MaterializeCachedVectorWindow(cacheData, rowCount-1, 2, queryMP)
	require.Error(t, err)
	_, err = MaterializeCachedVectorWindow(cacheData, 0, 1, nil)
	require.Error(t, err)

	needle := bytes.Repeat([]byte{'h'}, valueLen)
	search := NewReadFilterSearch(types.T_varchar, [][]byte{needle})
	needle[0] = 'X'
	probeSearch := &validatedVectorBytesProbe{
		backing: cacheData.(validatedVectorCacheDataMarker).validatedVectorBackingForScope(),
	}
	searched, err := SearchCachedVector(
		fileservice.IOEntry{CachedData: probeSearch},
		search,
		false,
	)
	require.NoError(t, err)
	require.Zero(t, probeSearch.bytesCalls.Load(), "scoped search must not clone the sealed block")
	var expectedSearch []int64
	for row := 7; row < rowCount; row += 26 {
		expectedSearch = append(expectedSearch, int64(row))
	}
	require.Equal(t, expectedSearch, searched)

	require.NotPanics(t, func() {
		_, err = SearchCachedVector(
			fileservice.IOEntry{},
			search,
			false,
		)
	})
	require.Error(t, err)

	wrongOIDSearch := NewReadFilterSearch(types.T_char, [][]byte{[]byte("not present")})
	allRows, err := SearchCachedVector(
		fileservice.IOEntry{CachedData: cacheData},
		wrongOIDSearch,
		false,
	)
	require.NoError(t, err)
	require.Len(t, allRows, rowCount, "physical OID mismatch must fail open")

	// Copying the complete 8192-row payload cannot fit in this pool. The same
	// bounded pool succeeds above because only ten selected values are copied.
	whole := vector.NewOffHeapVecWithType(types.T_varchar.ToType())
	require.Error(t, CopyCachedVectorAll(whole, cacheData, queryMP))

	selected.Free(queryMP)
	again.Free(queryMP)
	probeResult.Free(queryMP)
	invalidRows.Free(queryMP)
	wrongType.Free(queryMP)
	widerType.Free(queryMP)
	whole.Free(queryMP)
	require.Zero(t, queryMP.CurrNB())
}

func TestSearchCachedVectorTopNDoesNotCloneSealedBacking(t *testing.T) {
	mp := mpool.MustNewZero()
	source := vector.NewVec(types.T_array_float32.ToType())
	for _, row := range [][]float32{{10, 10}, {1, 2}, {5, 5}} {
		require.NoError(t, vector.AppendBytes(
			source,
			types.ArrayToBytes(row),
			false,
			mp,
		))
	}
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(mp)

	encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
		Type:    IOET_ColData,
		Version: IOET_ColumnData_V2,
	})...)
	encoded = append(encoded, payload...)
	cacheData, err := validateVectorCacheData(fileservice.NewBytes(encoded))
	require.NoError(t, err)
	defer cacheData.Release()

	probe := &validatedVectorBytesProbe{
		backing: cacheData.(validatedVectorCacheDataMarker).validatedVectorBackingForScope(),
	}
	top := &IndexReaderTopOp{
		Typ:        types.T_array_float32,
		NumVec:     types.ArrayToBytes([]float32{0, 0}),
		MetricType: metric.Metric_L2Distance,
		Limit:      2,
		DistHeap:   make(Float64Heap, 0, 2),
	}
	sels, dists, err := SearchCachedVectorTopN(
		context.Background(),
		fileservice.IOEntry{CachedData: probe},
		nil,
		top,
	)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, sels)
	require.Equal(t, []float64{5, 50}, dists)
	require.Zero(t, probe.bytesCalls.Load(), "scoped topn must not clone sealed backing")
}

func TestReadFilterSearchMatchesLegacyVarlenPredicates(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	makeVector := func(values []string) *vector.Vector {
		vec := vector.NewVec(types.T_varchar.ToType())
		for _, value := range values {
			require.NoError(t, vector.AppendBytes(vec, []byte(value), false, mp))
		}
		return vec
	}
	sortedVec := makeVector([]string{"a", "aa", "ab", "aba", "b", "ba", "c"})
	unsortedVec := makeVector([]string{"ba", "a", "c", "aba", "b", "aa", "ab"})
	defer sortedVec.Free(mp)
	defer unsortedVec.Free(mp)

	exactValues := [][]byte{[]byte("aa"), []byte("ba")}
	prefixValues := [][]byte{[]byte("a"), []byte("ba")}
	prefixNeedles := makeVector([]string{"a", "ba"})
	defer prefixNeedles.Free(mp)

	type searchCase struct {
		name     string
		search   *ReadFilterSearch
		expected func(*vector.Vector, bool) []int64
	}
	cases := []searchCase{
		{
			name:   "exact",
			search: NewReadFilterSearch(types.T_varchar, exactValues),
			expected: func(vec *vector.Vector, sorted bool) []int64 {
				if sorted {
					return vector.VarlenBinarySearchOffsetByValFactory(exactValues)(vec)
				}
				return vector.VarlenLinearSearchOffsetByValFactory(exactValues)(vec)
			},
		},
		{
			name:   "prefix-equal",
			search: NewReadFilterPrefixSearch(types.T_varchar, [][]byte{[]byte("ab")}),
			expected: func(vec *vector.Vector, sorted bool) []int64 {
				if sorted {
					return vector.CollectOffsetsByPrefixEqFactory([]byte("ab"))(vec)
				}
				return vector.LinearCollectOffsetsByPrefixEqFactory([]byte("ab"))(vec)
			},
		},
		{
			name:   "prefix-in",
			search: NewReadFilterPrefixSearch(types.T_varchar, prefixValues),
			expected: func(vec *vector.Vector, sorted bool) []int64 {
				if sorted {
					return vector.CollectOffsetsByPrefixInFactory(prefixNeedles)(vec)
				}
				return vector.LinearCollectOffsetsByPrefixInFactory(prefixNeedles)(vec)
			},
		},
		{
			name:   "less-open",
			search: NewReadFilterLessSearch(types.T_varchar, []byte("b"), false),
			expected: func(vec *vector.Vector, sorted bool) []int64 {
				return vector.VarlenSearchOffsetByLess([]byte("b"), false, sorted)(vec)
			},
		},
		{
			name:   "less-closed",
			search: NewReadFilterLessSearch(types.T_varchar, []byte("b"), true),
			expected: func(vec *vector.Vector, sorted bool) []int64 {
				return vector.VarlenSearchOffsetByLess([]byte("b"), true, sorted)(vec)
			},
		},
		{
			name:   "greater-open",
			search: NewReadFilterGreaterSearch(types.T_varchar, []byte("ab"), false),
			expected: func(vec *vector.Vector, sorted bool) []int64 {
				return vector.VarlenSearchOffsetByGreat([]byte("ab"), false, sorted)(vec)
			},
		},
		{
			name:   "greater-closed",
			search: NewReadFilterGreaterSearch(types.T_varchar, []byte("ab"), true),
			expected: func(vec *vector.Vector, sorted bool) []int64 {
				return vector.VarlenSearchOffsetByGreat([]byte("ab"), true, sorted)(vec)
			},
		},
	}
	for hint := uint8(0); hint <= 3; hint++ {
		cases = append(cases, searchCase{
			name:   fmt.Sprintf("between-hint-%d", hint),
			search: NewReadFilterBetweenSearch(types.T_varchar, []byte("aa"), []byte("ba"), hint),
			expected: func(vec *vector.Vector, sorted bool) []int64 {
				if sorted {
					return vector.CollectOffsetsByBetweenString("aa", "ba", hint)(vec)
				}
				return vector.LinearCollectOffsetsByBetweenString("aa", "ba", hint)(vec)
			},
		})
		cases = append(cases, searchCase{
			name:   fmt.Sprintf("prefix-between-hint-%d", hint),
			search: NewReadFilterPrefixBetweenSearch(types.T_varchar, []byte("a"), []byte("b"), hint),
			expected: func(vec *vector.Vector, sorted bool) []int64 {
				if hint == 0 {
					if sorted {
						return vector.CollectOffsetsByPrefixBetweenFactory([]byte("a"), []byte("b"))(vec)
					}
					return vector.LinearCollectOffsetsByPrefixBetweenFactory([]byte("a"), []byte("b"))(vec)
				}
				if sorted {
					return vector.CollectOffsetsByPrefixInRangeFactory([]byte("a"), []byte("b"), hint)(vec)
				}
				return vector.LinearCollectOffsetsByPrefixInRangeFactory([]byte("a"), []byte("b"), hint)(vec)
			},
		})
	}

	for _, test := range cases {
		for _, sorted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/sorted=%t", test.name, sorted), func(t *testing.T) {
				vec := unsortedVec
				if sorted {
					vec = sortedVec
				}
				require.Equal(t, test.expected(vec, sorted), test.search.search(vec, sorted))
			})
		}
	}

	combined := CombineReadFilterSearch(
		NewReadFilterSearch(types.T_varchar, [][]byte{[]byte("aa"), []byte("b")}),
		NewReadFilterPrefixSearch(types.T_varchar, [][]byte{[]byte("a")}),
	)
	require.Equal(t, []int64{0, 1, 2, 3, 4}, combined.search(sortedVec, true))

	constVec, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("ab"), 4, mp)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 1, 2, 3}, NewReadFilterSearch(
		types.T_varchar, [][]byte{[]byte("ab")},
	).search(constVec, true))
	require.Equal(t, []int64{3, 2, 1, 0}, NewReadFilterGreaterSearch(
		types.T_varchar, []byte("aa"), false,
	).search(constVec, true))
	constVec.Free(mp)

	constNull := vector.NewConstNull(types.T_varchar.ToType(), 4, mp)
	require.Equal(t, []int64{0, 1, 2, 3}, NewReadFilterSearch(
		types.T_varchar, [][]byte{[]byte("ab")},
	).search(constNull, true))
	constNull.Free(mp)
	flatNull := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(flatNull, []byte("ab"), false, mp))
	require.NoError(t, vector.AppendBytes(flatNull, nil, true, mp))
	require.Equal(t, []int64{0, 1}, NewReadFilterSearch(
		types.T_varchar, [][]byte{[]byte("missing")},
	).search(flatNull, false))
	flatNull.Free(mp)

	wrongOID := vector.NewVec(types.T_char.ToType())
	require.NoError(t, vector.AppendBytes(wrongOID, []byte("missing"), false, mp))
	require.Equal(t, []int64{0}, NewReadFilterSearch(
		types.T_varchar, [][]byte{[]byte("ab")},
	).search(wrongOID, false))
	wrongOID.Free(mp)
}

func TestCachedCommitTSHelpersBroadcastConstants(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	encode := func(vec *vector.Vector) fscache.Data {
		payload, err := vec.MarshalBinary()
		require.NoError(t, err)
		encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
			Type:    IOET_ColData,
			Version: IOET_ColumnData_V2,
		})...)
		encoded = append(encoded, payload...)
		data, err := validateVectorCacheData(fileservice.NewBytes(encoded))
		require.NoError(t, err)
		return data
	}

	commit := types.BuildTS(20, 0)
	constTS, err := vector.NewConstFixed(types.T_TS.ToType(), commit, 4, mp)
	require.NoError(t, err)
	constData := encode(constTS)
	constTS.Free(mp)
	defer constData.Release()

	matched, usable, err := AnyCachedTSInRange(
		constData,
		[]int64{3},
		types.BuildTS(15, 0),
		types.BuildTS(20, 0),
	)
	require.NoError(t, err)
	require.True(t, usable)
	require.True(t, matched)

	matched, usable, err = AnyCachedTSInRange(
		constData,
		[]int64{3},
		types.BuildTS(20, 0),
		types.BuildTS(30, 0),
	)
	require.NoError(t, err)
	require.True(t, usable)
	require.False(t, matched, "the commit range is left-open")

	visible, err := FilterCachedRowsByCommitTS(
		constData,
		[]int64{0, 1, 2, 3},
		types.BuildTS(19, 0),
	)
	require.NoError(t, err)
	require.Empty(t, visible)
	visible, err = FilterCachedRowsByCommitTS(
		constData,
		[]int64{0, 1, 2, 3},
		commit,
	)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 1, 2, 3}, visible)

	matched, usable, err = AnyCachedTSInRange(
		constData,
		[]int64{4},
		types.BuildTS(15, 0),
		types.BuildTS(25, 0),
	)
	require.NoError(t, err)
	require.False(t, usable)
	require.False(t, matched)

	constNull := vector.NewConstNull(types.T_TS.ToType(), 4, mp)
	constNullData := encode(constNull)
	constNull.Free(mp)
	defer constNullData.Release()
	_, err = FilterCachedRowsByCommitTS(
		constNullData,
		[]int64{0},
		commit,
	)
	require.Error(t, err)
	matched, usable, err = AnyCachedTSInRange(
		constNullData,
		[]int64{0},
		types.BuildTS(15, 0),
		types.BuildTS(25, 0),
	)
	require.NoError(t, err)
	require.False(t, usable)
	require.False(t, matched)
}

func TestReadFilterPrefixSearchDoesNotAllocatePerBlockRow(t *testing.T) {
	const rowCount = 8192
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	source := vector.NewVec(types.T_varchar.ToType())
	for row := 0; row < rowCount; row++ {
		require.NoError(t, vector.AppendBytes(
			source,
			[]byte(fmt.Sprintf("key-%05d", row)),
			false,
			mp,
		))
	}
	defer source.Free(mp)
	values := make([][]byte, 10)
	for i := range values {
		values[i] = []byte(fmt.Sprintf("key-%05d", i*811))
	}
	search := NewReadFilterPrefixSearch(types.T_varchar, values)

	result := testing.Benchmark(func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			rows := search.search(source, true)
			if len(rows) != len(values) {
				b.Fatalf("unexpected prefix hits: %v", rows)
			}
		}
	})
	require.Less(
		t,
		result.AllocedBytesPerOp(),
		int64(4<<10),
		"sparse PREFIX_IN must not allocate a block-sized marks array",
	)
}

func TestCombinedReadFilterSearchDoesNotAllocatePerBlockRow(t *testing.T) {
	const rowCount = 8192
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	source := vector.NewVec(types.T_varchar.ToType())
	for row := 0; row < rowCount; row++ {
		require.NoError(t, vector.AppendBytes(
			source,
			[]byte(fmt.Sprintf("key-%05d", row)),
			false,
			mp,
		))
	}
	defer source.Free(mp)
	search := CombineReadFilterSearch(
		NewReadFilterSearch(types.T_varchar, [][]byte{[]byte("key-00123")}),
		NewReadFilterSearch(types.T_varchar, [][]byte{[]byte("key-07111")}),
	)

	result := testing.Benchmark(func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			rows := search.search(source, true)
			if len(rows) != 2 || rows[0] != 123 || rows[1] != 7111 {
				b.Fatalf("unexpected exact hits: %v", rows)
			}
		}
	})
	require.Less(
		t,
		result.AllocedBytesPerOp(),
		int64(16<<10),
		"combined exact search must not allocate an int64 mark per source row",
	)
}

func TestColumnCacheConstructorRejectsInvalidV2BeforeAdmission(t *testing.T) {
	mp := mpool.MustNewZero()
	source := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(source, []byte("value longer than inline storage"), false, mp))
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(mp)

	encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
		Type:    IOET_ColData,
		Version: IOET_ColumnData_V2,
	})...)
	encoded = append(encoded, payload...)
	varlenOffset := IOEntryHeaderSize + 1 + types.TSize + 4 + 4
	invalidOffset := uint32(len(encoded) + 1)
	copy(encoded[varlenOffset+4:varlenOffset+8], types.EncodeUint32(&invalidOffset))

	var releases atomic.Int32
	allocator := &trackingCacheDataAllocator{
		data: &releaseTrackingData{
			releases: &releases,
			bytes:    encoded,
		},
	}
	cacheData, err := columnCacheConstructorFactory(int64(len(encoded)), compress.None).Decode(
		context.Background(),
		bytes.NewReader(encoded),
		encoded,
		allocator,
	)
	require.Error(t, err)
	require.Nil(t, cacheData)
	require.Equal(t, int32(1), releases.Load())

	unmarked := fileservice.NewBytes(encoded)
	defer unmarked.Release()
	_, err = DecodeCached(unmarked)
	require.Error(t, err)
}

func TestColumnCacheConstructorRejectsNilCacheData(t *testing.T) {
	allocator := &trackingCacheDataAllocator{}
	cacheData, err := columnCacheConstructorFactory(1, compress.None).Decode(
		context.Background(),
		bytes.NewReader([]byte{1}),
		[]byte{1},
		allocator,
	)
	require.Error(t, err)
	require.Nil(t, cacheData)
}

func TestValidatedVectorCacheDataSliceDropsCapability(t *testing.T) {
	data := &validatedVectorCacheData{data: fileservice.NewBytes([]byte{1, 2, 3})}
	defer data.Release()
	require.True(t, isValidatedVectorCacheData(data))

	same := data.Slice(3)
	require.True(t, isValidatedVectorCacheData(same))

	shorter := same.Slice(2)
	require.False(t, isValidatedVectorCacheData(shorter))
	require.Equal(t, []byte{1, 2, 3}, data.Bytes())
	shorter.Release()
}

func TestValidatedVectorCacheDataDoesNotExposeMutableBackingBytes(t *testing.T) {
	mp := mpool.MustNewZero()
	source := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(source, []byte("value longer than inline storage"), false, mp))
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(mp)

	encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
		Type:    IOET_ColData,
		Version: IOET_ColumnData_V2,
	})...)
	encoded = append(encoded, payload...)
	cacheData, err := validateVectorCacheData(fileservice.NewBytes(encoded))
	require.NoError(t, err)
	defer cacheData.Release()

	// Bytes is part of the public FileService cache interface. Mutating the
	// returned slice must not mutate bytes covered by the validation capability.
	exposed := cacheData.Bytes()
	varlenOffset := IOEntryHeaderSize + 1 + types.TSize + 4 + 4
	invalidOffset := uint32(len(encoded) + 1)
	copy(exposed[varlenOffset+4:varlenOffset+8], types.EncodeUint32(&invalidOffset))

	var obj any
	require.NotPanics(t, func() {
		obj, err = DecodeCached(cacheData)
		if err == nil {
			require.Equal(t, "value longer than inline storage", obj.(*vector.Vector).GetStringAt(0))
		}
	})
	require.NoError(t, err)
}

func TestValidatedVectorCacheDataDecodedVectorDoesNotMutateCache(t *testing.T) {
	mp := mpool.MustNewZero()
	source := vector.NewVec(types.T_varchar.ToType())
	const value = "value longer than inline storage"
	require.NoError(t, vector.AppendBytes(source, []byte(value), false, mp))
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(mp)

	encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
		Type:    IOET_ColData,
		Version: IOET_ColumnData_V2,
	})...)
	encoded = append(encoded, payload...)
	cacheData, err := validateVectorCacheData(fileservice.NewBytes(encoded))
	require.NoError(t, err)
	defer cacheData.Release()

	firstObject, err := DecodeCached(cacheData)
	require.NoError(t, err)
	first := firstObject.(*vector.Vector)
	defer first.Free(mp)

	// A decoded Vector intentionally exposes mutable data and area slices. The
	// trusted cache marker must remain valid even if that Vector is modified.
	invalidOffset := uint32(len(encoded) + 1)
	copy(first.GetData()[4:8], types.EncodeUint32(&invalidOffset))
	first.GetArea()[0] = 'X'
	firstVarlena, _ := vector.MustVarlenaRawData(first)
	offset, _ := firstVarlena[0].OffsetLen()
	require.Equal(t, invalidOffset, offset)

	var secondObject any
	require.NotPanics(t, func() {
		secondObject, err = DecodeCached(cacheData)
	})
	require.NoError(t, err)
	second := secondObject.(*vector.Vector)
	defer second.Free(mp)
	require.Equal(t, value, second.GetStringAt(0))
}

func TestCompressedColumnAndRawExtentUseDistinctCacheKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	intType := types.T_int64.ToType()
	source := vector.NewVec(intType)
	t.Cleanup(func() { source.Free(mp) })
	for i := range 1024 {
		require.NoError(t, vector.AppendFixed(source, int64(i%4), false, mp))
	}
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
		Type: IOET_ColData, Version: IOET_ColumnData_V2,
	})...)
	encoded = append(encoded, payload...)
	raw, err := compress.Compress(encoded, make([]byte, len(encoded)), compress.Lz4)
	require.NoError(t, err)
	require.NotEmpty(t, raw)
	require.Less(t, len(raw), len(encoded))

	meta := BuildMetaData(1, 1)
	block := meta.GetBlockMeta(0)
	block.BlockHeader().SetRows(1024)
	block.BlockHeader().SetMetaColumnCount(1)
	col := block.ColumnMeta(0)
	col.setDataType(uint8(types.T_int64))
	col.setLocation(NewExtent(compress.Lz4, 0, uint32(len(raw)), uint32(len(encoded))))

	for _, backend := range []string{"local", "s3"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			capacity := toml.ByteSize(1 << 20)
			config := fileservice.CacheConfig{MemoryCapacity: &capacity}
			var fs fileservice.FileService
			var err error
			if backend == "local" {
				fs, err = fileservice.NewLocalFS(ctx, backend, t.TempDir(), config, nil)
			} else {
				fs, err = fileservice.NewS3FS(ctx, fileservice.ObjectStorageArguments{
					Name: backend, Endpoint: "disk", Bucket: t.TempDir(),
				}, config, nil, false, false)
			}
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })

			for _, first := range []string{"column", "raw"} {
				t.Run(first, func(t *testing.T) {
					require.NoError(t, fs.Write(ctx, fileservice.IOVector{
						FilePath: first, Entries: []fileservice.IOEntry{{Size: int64(len(raw)), Data: raw}},
					}))
					const policy fileservice.Policy = fileservice.MemoryCacheNoEvict | fileservice.PinnedObjectLifetime
					read := func(representation string, hit bool) {
						t.Helper()
						var v fileservice.IOVector
						var err error
						want := raw
						if representation == "column" {
							v, err = ReadOneBlock(ctx, &meta, first, 0, []uint16{0}, []types.Type{intType}, mp, fs, policy)
							want = encoded
						} else {
							v = fileservice.IOVector{FilePath: first, Policy: policy, Entries: []fileservice.IOEntry{{
								Size: int64(len(raw)), ToCacheData: fileservice.CacheOriginalData,
							}}}
							err = fs.Read(ctx, &v)
						}
						if err != nil {
							v.ReleaseReadResultOnError()
						} else {
							// A successful LocalFS read can own a raw buffer without a cache hit.
							defer v.Release()
						}
						require.NoError(t, err)
						require.Equal(t, want, v.Entries[0].CachedData.Bytes())
						require.Equal(t, hit, v.Entries[0].WasFromCache())
					}
					second := "column"
					if first == "column" {
						second = "raw"
					}
					read(first, false)
					read(second, false)
					read(first, true)
					read(second, true)

					// A physical stream has a destination even when the raw value is warm.
					var out bytes.Buffer
					stream := fileservice.IOVector{FilePath: first, Entries: []fileservice.IOEntry{{Size: int64(len(raw)), WriterForRead: &out}}}
					require.NoError(t, fs.Read(ctx, &stream))
					defer stream.Release()
					require.Equal(t, raw, out.Bytes())

					req := &query.Request{GetCacheDataRequest: &query.GetCacheDataRequest{
						MatchRepresentation: true,
						RequestCacheKey: []*query.RequestCacheKey{
							{Index: 0, CacheKey: &query.CacheKey{Path: first, Sz: int64(len(raw)), Representation: fileservice.CacheOriginalData.Format}},
							{Index: 1, CacheKey: &query.CacheKey{
								Path: first, Sz: int64(len(raw)), Representation: columnCacheConstructorFactory(int64(len(encoded)), compress.Lz4).Format,
							}},
						},
					}}
					resp := &query.WrappedResponse{Response: &query.Response{}}
					require.NoError(t, fileservice.HandleRemoteRead(ctx, fs, req, resp))
					defer resp.ReleaseFunc()
					require.Equal(t, []*query.ResponseCacheData{
						{Index: 0, Hit: true, Data: raw},
						{Index: 1, Hit: true, Data: encoded},
					}, resp.GetCacheDataResponse.ResponseCacheData)
				})
			}
		})
	}
}

func TestValidatedVectorCapabilitySurvivesMemoryCache(t *testing.T) {
	mp := mpool.MustNewZero()
	source := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(source, []byte("cached value"), false, mp))
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(mp)

	encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
		Type:    IOET_ColData,
		Version: IOET_ColumnData_V2,
	})...)
	encoded = append(encoded, payload...)
	cacheData, err := validateVectorCacheData(fileservice.NewBytes(encoded))
	require.NoError(t, err)

	ctx := context.Background()
	cache := fileservice.NewMemCache(fscache.ConstCapacity(1<<20), nil, nil, "")
	t.Cleanup(func() { cache.Close(ctx) })
	write := fileservice.IOVector{
		FilePath: "object",
		Entries: []fileservice.IOEntry{{
			ToCacheData: columnCacheConstructorFactory(int64(len(encoded)), compress.None),
			Offset:      0,
			Size:        int64(len(encoded)),
			CachedData:  cacheData,
		}},
	}
	require.NoError(t, cache.Update(ctx, &write, false))
	write.Release()

	read := fileservice.IOVector{
		FilePath: "object",
		Entries: []fileservice.IOEntry{{
			ToCacheData: columnCacheConstructorFactory(int64(len(encoded)), compress.None),
			Offset:      0,
			Size:        int64(len(encoded)),
		}},
	}
	require.NoError(t, cache.Read(ctx, &read))
	require.True(t, isValidatedVectorCacheData(read.Entries[0].CachedData))
	obj, err := DecodeCached(read.Entries[0].CachedData)
	require.NoError(t, err)
	require.Equal(t, "cached value", obj.(*vector.Vector).GetStringAt(0))
	read.Release()
}

func TestRemoteColumnCacheHitIsValidatedBeforeMemoryAdmission(t *testing.T) {
	mp := mpool.MustNewZero()
	source := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(source, []byte("remote cached value"), false, mp))
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(mp)

	encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
		Type:    IOET_ColData,
		Version: IOET_ColumnData_V2,
	})...)
	encoded = append(encoded, payload...)
	queryClient := &objectioRemoteCacheClient{
		response: &query.Response{
			GetCacheDataResponse: &query.GetCacheDataResponse{
				MatchedRepresentation: true,
				ResponseCacheData: []*query.ResponseCacheData{{
					Index: 0,
					Hit:   true,
					Data:  append([]byte(nil), encoded...),
				}},
			},
		},
	}
	capacity := toml.ByteSize(1 << 20)
	ctx := context.Background()
	fs, err := fileservice.NewS3FS(
		ctx,
		fileservice.ObjectStorageArguments{
			Name:     "s3",
			Endpoint: "disk",
			Bucket:   t.TempDir(),
		},
		fileservice.CacheConfig{
			MemoryCapacity:     &capacity,
			RemoteCacheEnabled: true,
			QueryClient:        queryClient,
			KeyRouterFactory: func() client.KeyRouter[query.CacheKey] {
				return objectioRemoteCacheRouter{}
			},
		},
		nil,
		false,
		false,
	)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })

	// The remote key uses the compressed extent length, while CachedData has
	// the decompressed OriginSize. This is the normal object-column contract.
	ext := NewExtent(compress.Lz4, 0, 1, uint32(len(encoded)))
	var validations atomic.Int32
	newRead := func() *fileservice.IOVector {
		entry := newColumnIOEntry(ext, columnCacheConstructorFactory)
		validate := entry.ToCacheData.Validate
		entry.ToCacheData.Validate = func(data fscache.Data) (fscache.Data, error) {
			validations.Add(1)
			return validate(data)
		}
		return &fileservice.IOVector{
			FilePath: "remote-object",
			Entries:  []fileservice.IOEntry{entry},
		}
	}

	first := newRead()
	require.NoError(t, fs.Read(ctx, first))
	require.True(t, first.Entries[0].WasFromCache())
	require.True(t, isValidatedVectorCacheData(first.Entries[0].CachedData))
	obj, err := DecodeCached(first.Entries[0].CachedData)
	require.NoError(t, err)
	require.Equal(t, "remote cached value", obj.(*vector.Vector).GetStringAt(0))
	first.Release()

	second := newRead()
	require.NoError(t, fs.Read(ctx, second))
	require.True(t, second.Entries[0].WasFromCache())
	require.True(t, isValidatedVectorCacheData(second.Entries[0].CachedData))
	obj, err = DecodeCached(second.Entries[0].CachedData)
	require.NoError(t, err)
	require.Equal(t, "remote cached value", obj.(*vector.Vector).GetStringAt(0))
	second.Release()

	require.Equal(t, int32(1), validations.Load(), "memory-cache hit must not revalidate")
	require.Equal(t, int32(1), queryClient.sends.Load(), "second read must not return to remote cache")
	require.Equal(t, int32(1), queryClient.releases.Load())
}

func TestReadOneBlockAllColumnsReleasesPartialReadOnError(t *testing.T) {
	var releases atomic.Int32
	readErr := moerr.NewInternalErrorNoCtx("read canceled after partial all-columns fill")
	fs := &partialReadErrorFS{
		data: &releaseTrackingData{releases: &releases},
		err:  readErr,
	}

	meta := BuildMetaData(1, 1)
	col := meta.GetBlockMeta(0).ColumnMeta(0)
	col.setDataType(uint8(types.T_int8))
	col.setLocation(NewExtent(1, 0, 1, 1))

	_, err := ReadOneBlockAllColumns(
		context.Background(),
		&meta,
		"test-object",
		0,
		[]uint16{0},
		fileservice.Policy(0),
		fs,
	)
	require.ErrorIs(t, err, readErr)
	require.Equal(t, int32(1), releases.Load())
}

func TestReadOneBlockAllColumnsWindowMaterializesRequestedRows(t *testing.T) {
	writerMP := mpool.MustNewZero()
	source := vector.NewVec(types.T_int64.ToType())
	for i := int64(0); i < 8; i++ {
		require.NoError(t, vector.AppendFixed(source, i, false, writerMP))
	}
	payload, err := source.MarshalBinary()
	require.NoError(t, err)
	source.Free(writerMP)
	encoded := append([]byte(nil), EncodeIOEntryHeader(&IOEntryHeader{
		Type: IOET_ColData, Version: IOET_ColumnData_V2,
	})...)
	encoded = append(encoded, payload...)
	var releases atomic.Int32
	fs := &partialReadErrorFS{data: &releaseTrackingData{releases: &releases, bytes: encoded}}
	meta := BuildMetaData(1, 1)
	col := meta.GetBlockMeta(0).ColumnMeta(0)
	col.setDataType(uint8(types.T_int64))
	col.setLocation(NewExtent(1, 0, uint32(len(encoded)), uint32(len(encoded))))
	queryMP := mpool.MustNewZero()
	bat, err := ReadOneBlockAllColumnsWindow(
		context.Background(), &meta, "test-object", 0, []uint16{0},
		2, 3, fileservice.Policy(0), fs, queryMP, 0, nil,
	)
	require.NoError(t, err)
	require.Equal(t, []int64{2, 3, 4}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]))
	bat.Clean(queryMP)
	require.Equal(t, int32(1), releases.Load())
	_, err = ReadOneBlockAllColumnsWindow(
		context.Background(), &meta, "test-object", 0, []uint16{0},
		0, 0, fileservice.Policy(0), fs, queryMP, 0, nil,
	)
	require.Error(t, err)

	var errorReleases atomic.Int32
	readErr := moerr.NewInternalErrorNoCtx("window read failed")
	errorFS := &partialReadErrorFS{
		data: &releaseTrackingData{releases: &errorReleases},
		err:  readErr,
	}
	_, err = ReadOneBlockAllColumnsWindow(
		context.Background(), &meta, "test-object", 0, []uint16{0},
		0, 1, fileservice.Policy(0), errorFS, queryMP, 0, nil,
	)
	require.ErrorIs(t, err, readErr)
	require.Equal(t, int32(1), errorReleases.Load())
	require.Zero(t, queryMP.CurrNB())
	mpool.DeleteMPool(queryMP)
	mpool.DeleteMPool(writerMP)
}

func TestCopyCachedLegacyNullColumn(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	for _, allNull := range []bool{true, false} {
		src := vector.NewVec(types.T_text.ToType())
		require.NoError(t, vector.AppendBytes(src, nil, true, mp))
		require.NoError(t, vector.AppendBytes(src, []byte("value"), allNull, mp))
		payload, err := src.MarshalBinary()
		require.NoError(t, err)
		src.Free(mp)
		header := EncodeIOEntryHeader(&IOEntryHeader{Type: IOET_ColData, Version: IOET_ColumnData_V2})
		data, err := validateVectorCacheData(fileservice.NewBytes(append(header, payload...)))
		require.NoError(t, err)
		dst := vector.NewVec(types.T_any.ToType())
		require.Error(t, CopyCachedVectorRows(dst, data, []int64{2}, mp))
		require.Zero(t, dst.Length())
		if allNull {
			require.NoError(t, CopyCachedVectorRows(dst, data, []int64{1}, mp))
			require.NoError(t, CopyCachedVectorAll(dst, data, mp))
			require.True(t, dst.AllNull())
			require.Equal(t, 3, dst.Length())
			dst.CleanOnlyData()
			require.Zero(t, dst.Length())
		} else {
			// A selection of just NULL rows must not hide a type mismatch.
			require.Error(t, CopyCachedVectorRows(dst, data, []int64{0}, mp))
			require.Error(t, CopyCachedVectorAll(dst, data, mp))
			require.Zero(t, dst.Length())
		}
		dst.Free(mp)
		data.Release()
	}
	require.Zero(t, mp.CurrNB())
}
