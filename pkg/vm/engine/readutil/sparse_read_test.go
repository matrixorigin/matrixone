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

package readutil

import (
	"context"
	"errors"
	"math/rand/v2"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const sparseTestBlockRows = 576

func writeSparseReadObject(t *testing.T, fs fileservice.FileService, dense bool) objectio.ObjectStats {
	t.Helper()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	vecType := types.T_array_float32.ToType()
	vecType.Width = 1024
	input := batch.NewWithSize(3)
	input.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	input.Vecs[1] = vector.NewVec(vecType, mp)
	if dense {
		input.Vecs[2] = vector.NewVec(types.T_varbinary.ToType(), mp)
	} else {
		input.Vecs[2] = vector.NewVec(types.T_int32.ToType(), mp)
	}
	defer input.Clean(mp)

	writer := ioutil.ConstructWriter(0, []uint16{0, 2, 3}, -1, false, false, fs)
	random := rand.NewChaCha8([32]byte{1})
	embedding := make([]byte, vecType.Width*4)
	for range 4 {
		input.CleanOnlyData()
		for row := range sparseTestBlockRows {
			require.NoError(t, vector.AppendBytes(input.Vecs[0], []byte(strconv.Itoa(row)), false, mp))
			_, err := random.Read(embedding)
			require.NoError(t, err)
			require.NoError(t, vector.AppendBytes(input.Vecs[1], embedding, false, mp))
			if dense {
				require.NoError(t, vector.AppendBytes(input.Vecs[2], embedding[:1024], false, mp))
			} else {
				require.NoError(t, vector.AppendFixed(input.Vecs[2], int32(row*2), false, mp))
			}
		}
		input.SetRowCount(sparseTestBlockRows)
		_, err := writer.WriteBatch(input)
		require.NoError(t, err)
	}
	_, _, err := writer.Sync(t.Context())
	require.NoError(t, err)
	return writer.GetObjectStats()
}

func sparseReadTableDef(width int32) *plan.TableDef {
	return &plan.TableDef{
		Name:          "wide_table",
		TableType:     catalog.SystemOrdinaryRel,
		Name2ColIndex: map[string]int32{"id": 0, "embedding": 1, "payload": 2},
		Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
		Cols: []*plan.ColDef{
			{Name: "id", Seqnum: 0, Primary: true, Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "embedding", Seqnum: 2, Typ: plan.Type{Id: int32(types.T_array_float32), Width: width}},
			{Name: "payload", Seqnum: 3, Typ: plan.Type{Id: int32(types.T_int32)}},
		},
	}
}

func TestReaderNarrowProjectionAvoidsFullObjectCache(t *testing.T) {
	ctx := context.Background()
	bucket := t.TempDir()
	fs, err := fileservice.NewS3FS(ctx,
		fileservice.ObjectStorageArguments{Name: t.Name(), Endpoint: "disk", Bucket: bucket},
		fileservice.CacheConfig{}, nil, true, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })
	stats := writeSparseReadObject(t, fs, false)
	loc := stats.ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
	require.NoError(t, err)
	require.Greater(t, meta.MustDataMeta().MustGetColumn(2).Location().Length(), uint32(8<<20))

	vecType := types.T_array_float32.ToType()
	vecType.Width = 1024
	const blockRows = sparseTestBlockRows

	for _, tt := range []struct {
		name          string
		filter        objectio.BlockReadFilter
		width         int32
		projectVector bool
		late          bool
		readPayload   bool
		wantKey       string
		rows          int
		sparse        bool
	}{
		{name: "narrow", width: 1024, rows: blockRows, sparse: true, readPayload: true},
		{name: "late materialization", width: 1024, rows: 1, sparse: true, readPayload: true, late: true, wantKey: "0"},
		{name: "cached PK hit", width: 1024, rows: 1, sparse: true, readPayload: true, wantKey: "17", filter: objectio.BlockReadFilter{
			Valid:              true,
			UnSortedSearchFunc: func([]*vector.Vector, *bitmap.Bitmap) { panic("expected cached search") },
			CachedSearch:       objectio.NewReadFilterSearch(types.T_varchar, [][]byte{[]byte("17")}),
		}},
		{name: "ordinary PK miss", width: 1024, sparse: true, filter: objectio.BlockReadFilter{
			Valid: true,
			UnSortedSearchFunc: func(vecs []*vector.Vector, matches *bitmap.Bitmap) {
				for i := 0; i < vecs[0].Length(); i++ {
					if vecs[0].GetStringAt(i) == "missing" {
						matches.Add(uint64(i))
					}
				}
			},
		}},
		{name: "cached PK miss", width: 1024, sparse: true, filter: objectio.BlockReadFilter{
			Valid:              true,
			UnSortedSearchFunc: func([]*vector.Vector, *bitmap.Bitmap) { panic("expected cached search") },
			CachedSearch:       objectio.NewReadFilterSearch(types.T_varchar, [][]byte{[]byte("missing")}),
		}},
		{name: "small declared vector", width: 1023, rows: blockRows, readPayload: true},
		{name: "projected vector", width: 1024, projectVector: true, rows: blockRows},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mp := mpool.MustNewZero()
			t.Cleanup(func() {
				require.Zero(t, mp.CurrNB())
				mpool.DeleteMPool(mp)
			})
			memoryCapacity, diskCapacity := toml.ByteSize(1<<20), toml.ByteSize(1<<30)
			diskPath := t.TempDir()
			var counters perfcounter.CounterSet
			fs, err := fileservice.NewS3FS(ctx,
				fileservice.ObjectStorageArguments{Name: t.Name(), Endpoint: "disk", Bucket: bucket},
				fileservice.CacheConfig{MemoryCapacity: &memoryCapacity, DiskCapacity: &diskCapacity, DiskPath: &diskPath},
				[]*perfcounter.CounterSet{&counters}, false, false)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(ctx) })
			require.False(t, fileservice.IsWholeObjectCached(fs, loc.Name().String()))
			tableDef := sparseReadTableDef(tt.width)
			rel := NewBlockListRelationData(0)
			for i := uint16(0); i < 4; i++ {
				block := stats.ConstructBlockInfo(i)
				block.SetMetaLocation(stats.BlockLocation(i, blockRows))
				rel.AppendBlockInfo(&block)
			}
			source := NewRemoteDataSource(ctx, fs, timestamp.Timestamp{}, rel)
			reader, err := NewReader(ctx, mp, nil, fs, tableDef, timestamp.Timestamp{}, nil, source, engine.FilterHint{})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reader.Close()) })
			reader.filterState.filter = tt.filter
			cols := []string{"id"}
			out := batch.NewWithSize(1)
			out.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
			if tt.projectVector {
				cols = append(cols, "embedding")
				out.Vecs = append(out.Vecs, vector.NewVec(vecType, mp))
			}
			if tt.readPayload {
				cols = append(cols, "payload")
				out.Vecs = append(out.Vecs, vector.NewVec(types.T_int32.ToType(), mp))
			}
			t.Cleanup(func() { out.Clean(mp) })

			read := func() (bool, error) {
				if !tt.late {
					return reader.Read(ctx, cols, nil, mp, out)
				}
				return reader.ReadWithFilter(ctx, cols, []int{0},
					&engine.ReaderFilterRequest{Apply: func(out *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
						require.Equal(t, []int{0}, loaded)
						require.Zero(t, out.Vecs[1].Length())
						sels := []int64{0}
						require.NoError(t, out.Vecs[0].ShrinkByRows(sels, mp))
						out.SetRowCount(1)
						return engine.ReaderFilterResult{Sels: sels}, nil
					}}, mp, out)
			}
			// The second block also exercises the late-scan cache policy.
			for range 2 {
				before := counters.FileService.S3.Get.Load()
				isEnd, err := read()
				require.NoError(t, err)
				require.False(t, isEnd)
				require.Equal(t, tt.rows, out.RowCount())
				for row := range tt.rows {
					wantKey := tt.wantKey
					if wantKey == "" {
						wantKey = strconv.Itoa(row)
					}
					require.Equal(t, wantKey, out.Vecs[0].GetStringAt(row))
					if tt.readPayload {
						key, err := strconv.Atoi(wantKey)
						require.NoError(t, err)
						require.Equal(t, int32(2*key), vector.GetFixedAtNoTypeCheck[int32](out.Vecs[1], row))
					}
				}
				reader.counters.Flush()
				gets := counters.FileService.S3.Get.Load() - before
				if tt.name == "narrow" {
					require.EqualValues(t, 2, gets,
						"the skipped vector must separate the two projected extents into bounded GETs")
				}
				if tt.sparse {
					require.Positive(t, gets, "each block must fetch its own ranges")
					require.False(t, fileservice.IsWholeObjectCached(fs, loc.Name().String()))
				} else {
					require.Eventually(t, func() bool { return fileservice.IsWholeObjectCached(fs, loc.Name().String()) }, 3*time.Second, time.Millisecond)
				}
			}
			require.Positive(t, counters.FileService.S3.Get.Load(), "each scan should start out cold")
		})
	}
}

type sparsePrefetchRuntime struct {
	runtime.Runtime
	prefetchLookups atomic.Int32
}

func (rt *sparsePrefetchRuntime) GetGlobalVariables(name string) (any, bool) {
	if name == "blockio" {
		rt.prefetchLookups.Add(1)
	}
	return rt.Runtime.GetGlobalVariables(name)
}

type sparsePrefetchEvent struct {
	file   string
	whole  bool
	policy fileservice.Policy
	offset int64
}

type recordingSparsePrefetchFS struct {
	fileservice.FileService
	events chan sparsePrefetchEvent
}

func (fs *recordingSparsePrefetchFS) Read(ctx context.Context, vector *fileservice.IOVector) error {
	err := fs.FileService.Read(ctx, vector)
	fs.events <- sparsePrefetchEvent{file: vector.FilePath, policy: vector.Policy, offset: vector.Entries[0].Offset}
	return err
}

func (fs *recordingSparsePrefetchFS) PrefetchFile(_ context.Context, file string) error {
	fs.events <- sparsePrefetchEvent{file: file, whole: true}
	return nil
}

func TestRemoteSparsePrefetchUsesPhysicalProjection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fs, err := fileservice.NewMemoryFS(t.Name(), fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	sparse := writeSparseReadObject(t, fs, false)
	sparseLoc := sparse.ObjectLocation()
	_, cached := objectio.TryCachedColumnMeta(ctx, sparseLoc, 0, 4)
	require.False(t, cached)

	dense := writeSparseReadObject(t, fs, true)
	denseLoc := dense.ObjectLocation()
	denseMeta, err := objectio.FastLoadObjectMeta(ctx, &denseLoc, false, fs)
	require.NoError(t, err)
	physical := denseMeta.MustDataMeta()
	vectorBytes := uint64(physical.MustGetColumn(2).Location().Length())
	payloadBytes := uint64(physical.MustGetColumn(3).Location().Length())
	require.Greater(t, vectorBytes, uint64(8<<20))
	require.LessOrEqual(t, vectorBytes, 7*payloadBytes)

	sid := t.Name()
	rt := &sparsePrefetchRuntime{Runtime: runtime.DefaultRuntime()}
	runtime.SetupServiceBasedRuntime(sid, rt)
	ioutil.Start(sid)
	t.Cleanup(func() { ioutil.Stop(sid) })
	wrapped := &recordingSparsePrefetchFS{FileService: fs, events: make(chan sparsePrefetchEvent, 4)}
	proc := &process.Process{Base: &process.BaseProcess{LockService: &prefetchTestLockService{id: sid}}}

	for _, tt := range []struct {
		name  string
		stats *objectio.ObjectStats
		cols  []string
		queue bool
		whole bool
	}{
		// Use the same synchronously warmed object for all three projections.
		// The cold read event precedes cache publication, so it cannot warm a later case.
		{name: "warm sparse candidate skips prefetch", stats: &dense, cols: []string{"id"}},
		{name: "warm dense candidate keeps whole prefetch", stats: &dense, cols: []string{"id", "payload"}, queue: true, whole: true},
		{name: "wide vector is projected", stats: &dense, cols: []string{"id", "embedding"}, queue: true, whole: true},
		{name: "cold sparse candidate warms metadata", stats: &sparse, cols: []string{"id"}, queue: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			loc := tt.stats.ObjectLocation()
			data := NewBlockListRelationDataOfObject(tt.stats, false)
			source := NewRemoteDataSource(ctx, wrapped, timestamp.Timestamp{}, data)
			source.proc = proc
			t.Cleanup(source.Close)
			mixin := withFilterMixin{tableDef: sparseReadTableDef(1024)}
			if tt.stats == &dense {
				mixin.tableDef.Cols[2].Typ.Id = int32(types.T_varbinary)
			}
			mixin.tryUpdateColumns(tt.cols)
			nextCtx := ctx
			if mixin.columns.sparseProjection != nil {
				nextCtx = sparsePrefetch{Context: ctx, projection: mixin.columns.sparseProjection}
			}
			before := rt.prefetchLookups.Load()
			blk, state, err := source.Next(nextCtx, tt.cols, mixin.columns.colTypes, mixin.columns.seqnums, -1, nil, nil, nil)
			require.NoError(t, err)
			require.Equal(t, engine.Persisted, state)
			require.Equal(t, uint16(0), blk.MetaLocation().ID())
			require.Equal(t, 4, source.batchPrefetchCursor)
			if !tt.queue {
				// Any enqueue must resolve the pipeline synchronously.
				require.Equal(t, before, rt.prefetchLookups.Load())
				return
			}
			require.Equal(t, before+1, rt.prefetchLookups.Load())
			select {
			case event := <-wrapped.events:
				require.Equal(t, loc.Name().String(), event.file)
				require.Equal(t, tt.whole, event.whole)
				if !tt.whole {
					require.Equal(t, int64(loc.Extent().Offset()), event.offset)
					require.True(t, event.policy.Any(fileservice.SkipFullFilePreloads))
				}
			case <-ctx.Done():
				t.Fatal("prefetch did not reach storage", ctx.Err())
			}
		})
	}
}

func TestSparseProjectionBindsAndClearsReaderColumns(t *testing.T) {
	for _, width := range []int32{511, 512, 1024} {
		def := sparseReadTableDef(width)
		def.Cols[1].Typ.Id = int32(types.T_array_float64)
		mixin := withFilterMixin{tableDef: def}
		mixin.tryUpdateColumns([]string{objectio.PhysicalAddr_Attr})
		require.Nil(t, mixin.columns.sparseProjection, "generated rowid is not a physical projection")
		mixin.reset()

		mixin.tryUpdateColumns([]string{"id"})
		if width < 512 {
			require.Nil(t, mixin.columns.sparseProjection)
			continue
		}
		require.NotNil(t, mixin.columns.sparseProjection)
		require.Equal(t, types.T_array_float64, mixin.columns.sparseProjection.OmittedVectors[2])
		mixin.reset()
		require.Nil(t, mixin.columns.sparseProjection)
		mixin.tryUpdateColumns([]string{"id", "embedding"})
		require.Nil(t, mixin.columns.sparseProjection, "rebind uses the new projection")
	}
}

func TestSparseProjectionRequiresPhysicalOutputAfterReset(t *testing.T) {
	mixin := withFilterMixin{tableDef: sparseReadTableDef(1024)}
	mixin.tryUpdateColumns([]string{"id"})
	require.NotNil(t, mixin.columns.sparseProjection)
	require.Equal(t, []uint16{0}, mixin.filterState.seqnums)

	mixin.reset()
	mixin.tryUpdateColumns([]string{objectio.PhysicalAddr_Attr})
	require.Nil(t, mixin.columns.sparseProjection)
	require.Empty(t, mixin.filterState.seqnums)
	require.Empty(t, mixin.filterState.colTypes)
}

func TestSparseProjectionVectorFamilies(t *testing.T) {
	for _, tc := range []struct {
		oid      types.T
		minWidth int32 // First dimension whose encoded cell occupies 4 KiB.
	}{
		{types.T_array_float32, 1024}, {types.T_array_float64, 512},
		{types.T_array_bf16, 2048}, {types.T_array_float16, 2048},
		{types.T_array_int8, 4096}, {types.T_array_uint8, 4096},
		// Block-scaled cells include a header and one scale per block.
		{types.T_array_float8, 3960}, {types.T_array_float4, 7259},
	} {
		t.Run(tc.oid.String(), func(t *testing.T) {
			def := sparseReadTableDef(tc.minWidth - 1)
			def.Cols[1].Typ.Id = int32(tc.oid)
			r := &reader{withFilterMixin: withFilterMixin{tableDef: def}}
			r.tryUpdateColumns([]string{"payload"})
			require.Nil(t, r.columns.sparseProjection)
			r.reset()
			def.Cols[1].Typ.Width = tc.minWidth
			r.tryUpdateColumns([]string{"payload"})
			require.NotNil(t, r.columns.sparseProjection)
			require.Equal(t, tc.oid, r.columns.sparseProjection.OmittedVectors[2])
			r.reset()
			r.tryUpdateColumns([]string{"id", "embedding"})
			require.Nil(t, r.columns.sparseProjection)
			r.reset()
			WithBlockFilter(objectio.BlockReadFilter{Valid: true}, 2, tc.oid.ToType())(r)
			r.tryUpdateColumns([]string{"payload"})
			require.Nil(t, r.columns.sparseProjection)
		})
	}
}

func TestSparseProjectionCountsOnlyActiveFilterColumns(t *testing.T) {
	active := objectio.BlockReadFilter{
		Valid:              true,
		UnSortedSearchFunc: func([]*vector.Vector, *bitmap.Bitmap) {},
	}
	for _, tt := range []struct {
		name   string
		output string
		filter objectio.BlockReadFilter
		bound  bool
		want   map[uint16]types.T
	}{
		{name: "active prebound filter", output: "payload", filter: active, bound: true,
			want: map[uint16]types.T{0: types.T_varchar, 3: types.T_int32}},
		{name: "inactive prebound filter", output: "payload", bound: true,
			want: map[uint16]types.T{3: types.T_int32}},
		{name: "unbound active filter", output: "payload", filter: active},
		{name: "active filter without physical output", output: objectio.PhysicalAddr_Attr, filter: active, bound: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := &reader{withFilterMixin: withFilterMixin{tableDef: sparseReadTableDef(1024)}}
			r.filterState.filter = tt.filter
			if tt.bound {
				WithBlockFilter(tt.filter, 0, types.T_varchar.ToType())(r)
			}
			r.tryUpdateColumns([]string{tt.output})
			if tt.want == nil {
				require.Nil(t, r.columns.sparseProjection)
				return
			}
			require.NotNil(t, r.columns.sparseProjection)
			require.Equal(t, tt.want, r.columns.sparseProjection.ReadColumns)
		})
	}
}

type sparseReadErrorFS struct {
	fileservice.FileService
	err   error
	calls int
}

func (fs *sparseReadErrorFS) Read(ctx context.Context, io *fileservice.IOVector) error {
	fs.calls++
	if err := ctx.Err(); err != nil {
		return err
	}
	return fs.err
}

func TestReaderSparseProjectionPropagatesReadFailures(t *testing.T) {
	fs, err := fileservice.NewMemoryFS(t.Name(), fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	stats := writeSparseReadObject(t, fs, false)
	loc := stats.ObjectLocation()
	_, err = objectio.FastLoadObjectMeta(t.Context(), &loc, false, fs)
	require.NoError(t, err)

	readErr := errors.New("storage failure")
	for _, cancelled := range []bool{false, true} {
		name, expected := "storage failure", readErr
		if cancelled {
			name, expected = "cancelled", context.Canceled
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			mp := mpool.MustNewZero()
			t.Cleanup(func() {
				require.Zero(t, mp.CurrNB())
				mpool.DeleteMPool(mp)
			})
			source := &singlePersistedBlockSource{info: stats.ConstructBlockInfo(0)}
			fs := &sparseReadErrorFS{FileService: fs, err: readErr}
			reader, err := NewReader(ctx, mp, nil, fs, sparseReadTableDef(1024), timestamp.Timestamp{}, nil, source, engine.FilterHint{})
			require.NoError(t, err)
			out := batch.NewWithSize(1)
			out.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
			t.Cleanup(func() { out.Clean(mp) })
			if cancelled {
				cancel()
			}
			_, err = reader.Read(ctx, []string{"id"}, nil, mp, out)
			require.ErrorIs(t, err, expected)
			require.Equal(t, 1, fs.calls)
			require.Equal(t, int32(1), source.closeCount)
			require.Zero(t, out.RowCount())
		})
	}
}
