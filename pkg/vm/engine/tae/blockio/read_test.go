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
	"fmt"

	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/stretchr/testify/require"
)

type blockReadTestDataSource struct {
	deleted []uint64
	err     error
}

type releaseCountingFS struct {
	fileservice.FileService
	acquired, released int
}

type releaseCountingData struct {
	fscache.Data
	fs *releaseCountingFS
}

func (d *releaseCountingData) Release() {
	d.fs.released++
	d.Data.Release()
}

func (fs *releaseCountingFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	if err := fs.FileService.Read(ctx, v); err != nil {
		return err
	}
	for i := range v.Entries {
		if data := v.Entries[i].CachedData; data != nil {
			fs.acquired++
			v.Entries[i].CachedData = &releaseCountingData{Data: data, fs: fs}
		}
	}
	return nil
}

// entryCountingFS counts the column entries read from the block's object,
// leaving metadata reads out.
type entryCountingFS struct {
	fileservice.FileService
	columnReads int
}

func (fs *entryCountingFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	for i := range v.Entries {
		if v.Entries[i].Offset > 0 {
			fs.columnReads++
		}
	}
	return fs.FileService.Read(ctx, v)
}

func (*blockReadTestDataSource) Next(
	context.Context,
	[]string,
	[]types.Type,
	[]uint16,
	int32,
	any,
	*mpool.MPool,
	*batch.Batch,
) (*objectio.BlockInfo, engine.DataState, error) {
	return nil, engine.End, nil
}

func (d *blockReadTestDataSource) ApplyTombstones(
	_ context.Context,
	_ *objectio.Blockid,
	rows *bitmap.Bitmap,
	_ engine.TombstoneApplyPolicy,
) error {
	for _, row := range d.deleted {
		if rows.Contains(row) {
			rows.Remove(row)
		}
	}
	return nil
}

func (d *blockReadTestDataSource) GetTombstones(
	context.Context,
	*objectio.Blockid,
) (objectio.Bitmap, error) {
	if d.err != nil {
		return objectio.NullBitmap, d.err
	}
	ret := objectio.GetReusableBitmap()
	for _, row := range d.deleted {
		ret.Add(row)
	}
	return ret, nil
}

func (*blockReadTestDataSource) SetOrderBy([]*plan.OrderBySpec)  {}
func (*blockReadTestDataSource) GetOrderBy() []*plan.OrderBySpec { return nil }
func (*blockReadTestDataSource) SetFilterZM(objectio.ZoneMap)    {}
func (*blockReadTestDataSource) Close()                          {}
func (*blockReadTestDataSource) String() string                  { return "block-read-test" }

func TestBlockDataReadInnerScopedMaterialization(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	typs := []types.Type{types.T_int32.ToType(), types.T_varchar.ToType()}

	writeMP := mpool.MustNewZero()
	input := batch.NewWithSize(len(typs))
	for i := range typs {
		input.Vecs[i] = vector.NewVec(typs[i], writeMP)
	}
	for i := 0; i < 16; i++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(i*10), false, writeMP))
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte("row-value-longer-than-inline-"+string(rune('a'+i))), false, writeMP))
	}
	input.SetRowCount(16)
	writer := ioutil.ConstructWriter(0, []uint16{0, 1}, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	input.Clean(writeMP)
	require.Zero(t, writeMP.CurrNB())
	mpool.DeleteMPool(writeMP)

	// A failure while copying the pinned cache vectors must still release the
	// read ticket and its vectors before returning to the caller.
	countingFS := &releaseCountingFS{FileService: fs}
	failureMP := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(failureMP) })
	registryFailure, err := mpool.NewAllocationAccountRegistry(1, 8)
	require.NoError(t, err)
	accountFailure, err := registryFailure.Open(1)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.Zero(t, accountFailure.Seal().Used)
		_, finalizeErr := registryFailure.Finalize(accountFailure)
		require.NoError(t, finalizeErr)
		require.Zero(t, failureMP.CurrNB())
	})
	selectionFailure, err := failureMP.WithAccount(accountFailure, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	failureOutput := batch.NewWithSize(1)
	failureOutput.Vecs[0] = vector.NewVec(typs[0], selectionFailure)
	t.Cleanup(func() { failureOutput.Clean(selectionFailure) })
	err = CopyBlockData(ctx, info.MetaLocation(), copyDeletes(t, []int64{0}), []uint16{0}, typs[:1], failureOutput, countingFS, selectionFailure)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	require.Positive(t, countingFS.acquired)
	require.Equal(t, countingFS.acquired, countingFS.released)

	queryMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(queryMP)
	columns := []uint16{0, objectio.SEQNUM_ROWID, 1}
	colTypes := []types.Type{typs[0], types.T_Rowid.ToType(), typs[1]}
	output := batch.NewWithSize(len(columns))
	for i := range colTypes {
		output.Vecs[i] = vector.NewVec(colTypes[i], queryMP)
	}
	cacheBat := batch.NewWithVectors(len(columns) + 1)
	stale := vector.NewVec(types.T_int32.ToType(), queryMP)
	require.NoError(t, vector.AppendFixed(stale, int32(999), false, queryMP))
	cacheBat.Vecs[0] = stale

	sels := []int64{1, 7, 15}
	require.NoError(t, BlockDataReadInner(
		ctx,
		&info,
		nil,
		columns,
		colTypes,
		1,
		types.TS{},
		rowsMask(t, sels, int(info.MetaLocation().Rows())),
		nil,
		fileservice.Policy(0),
		output,
		cacheBat,
		queryMP,
		fs,
	))
	require.Zero(t, cacheBat.Allocated())
	require.Equal(t, []int32{10, 70, 150}, vector.MustFixedColWithTypeCheck[int32](output.Vecs[0]))
	require.Equal(t, "row-value-longer-than-inline-b", output.Vecs[2].GetStringAt(0))
	require.Equal(t, "row-value-longer-than-inline-h", output.Vecs[2].GetStringAt(1))
	require.Equal(t, "row-value-longer-than-inline-p", output.Vecs[2].GetStringAt(2))
	require.False(t, output.Vecs[2].IsReadOnly(), "selected materialization stays owned")
	rowids := vector.MustFixedColWithTypeCheck[types.Rowid](output.Vecs[1])
	for i, sel := range sels {
		require.Equal(t, uint32(sel), rowids[i].GetRowOffset())
	}

	freeTestBatchWithOwnPools(output)
	empty := batch.NewWithSize(len(columns))
	for i := range colTypes {
		empty.Vecs[i] = vector.NewVec(colTypes[i], queryMP)
	}
	require.NoError(t, BlockDataReadInner(
		ctx,
		&info,
		nil,
		columns,
		colTypes,
		1,
		types.TS{},
		rowsMask(t, []int64{}, int(info.MetaLocation().Rows())),
		nil,
		fileservice.Policy(0),
		empty,
		cacheBat,
		queryMP,
		fs,
	))
	for i := range empty.Vecs {
		require.Zero(t, empty.Vecs[i].Length())
	}
	empty.Clean(queryMP)

	full := batch.NewWithSize(len(columns))
	registry, err := mpool.NewAllocationAccountRegistry(1, 16)
	require.NoError(t, err)
	account, err := registry.Open(2048)
	require.NoError(t, err)
	defer func() {
		freeTestBatchWithOwnPools(full)
		require.Zero(t, account.Seal().Used)
		_, finalizeErr := registry.Finalize(account)
		require.NoError(t, finalizeErr)
	}()
	selection, err := queryMP.WithAccount(account, 1, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	for i := range colTypes {
		full.Vecs[i] = vector.NewVec(colTypes[i], selection)
	}
	// An earlier owned/selected read may leave empty scratch in the reused
	// output. The next full block fits this account, but staging another copy
	// alongside unused scratch does not. End that old generation first.
	require.NoError(t, full.Vecs[2].PreExtendWithArea(16, 1024, selection))
	require.NoError(t, BlockDataReadInner(
		ctx,
		&info,
		&blockReadTestDataSource{deleted: []uint64{2, 9}},
		columns,
		colTypes,
		1,
		types.TS{},
		nil,
		nil,
		fileservice.Policy(0),
		full,
		// Read scratch is filled through, and freed with, the read's pool:
		// a read with another pool uses its own scratch.
		batch.NewWithVectors(len(columns)+1),
		selection,
		fs,
	))
	require.Equal(t, 14, full.Vecs[0].Length())
	require.Equal(
		t,
		[]int32{0, 10, 30, 40, 50, 60, 70, 80, 100, 110, 120, 130, 140, 150},
		vector.MustFixedColWithTypeCheck[int32](full.Vecs[0]),
	)
	require.False(t, full.Vecs[2].IsReadOnly(), "full persisted read publishes an owned private payload")
	require.False(t, full.Vecs[0].IsReadOnly(), "fixed-width materialization stays owned")
	fullRowids := vector.MustFixedColWithTypeCheck[types.Rowid](full.Vecs[1])
	for i, expected := range []uint32{0, 1, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14, 15} {
		require.Equal(t, expected, fullRowids[i].GetRowOffset())
		require.Equal(t, "row-value-longer-than-inline-"+string(rune('a'+expected)), full.Vecs[2].GetStringAt(i))
	}
	full.Clean(selection)
	require.Zero(t, account.Snapshot().Used)

	errorOutput := batch.NewWithSize(len(columns))
	for i := range colTypes {
		errorOutput.Vecs[i] = vector.NewVec(colTypes[i], queryMP)
	}
	err = BlockDataReadInner(
		ctx,
		&info,
		&blockReadTestDataSource{err: context.Canceled},
		columns,
		colTypes,
		1,
		types.TS{},
		nil,
		nil,
		fileservice.Policy(0),
		errorOutput,
		cacheBat,
		queryMP,
		fs,
	)
	require.ErrorIs(t, err, context.Canceled)
	for i := range errorOutput.Vecs {
		require.Zero(t, errorOutput.Vecs[i].Length())
	}
	errorOutput.Clean(queryMP)

	// A legacy/non-appendable object mislabeled appendable has no hidden
	// commit-ts column. It must fail closed with an error rather than panic or
	// expose rows at an unknown snapshot.
	missingCommitInfo := info
	missingCommitInfo.ObjectFlags |= objectio.ObjectFlag_Appendable
	rowidOnly := batch.NewWithSize(1)
	rowidOnly.Vecs[0] = vector.NewVec(objectio.RowidType, queryMP)
	require.Error(t, BlockDataReadInner(
		ctx,
		&missingCommitInfo,
		&blockReadTestDataSource{},
		[]uint16{objectio.SEQNUM_ROWID},
		[]types.Type{objectio.RowidType},
		0,
		types.BuildTS(7, 0),
		nil,
		nil,
		fileservice.Policy(0),
		rowidOnly,
		cacheBat,
		queryMP,
		fs,
	))
	require.Zero(t, rowidOnly.Vecs[0].Length())
	rowidOnly.Clean(queryMP)
	require.Zero(t, queryMP.CurrNB())
}

func TestBlockDataReadInnerPersistedVectorTopN(t *testing.T) {
	ctx := context.Background()
	cacheCapacity := toml.ByteSize(8 << 20)
	fs, err := fileservice.NewLocalFS2(
		ctx,
		defines.SharedFileServiceName,
		t.TempDir(),
		fileservice.CacheConfig{MemoryCapacity: &cacheCapacity},
		nil,
	)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })
	writeMP := mpool.MustNewZero()
	typesByColumn := []types.Type{
		types.T_int32.ToType(),
		types.T_array_float32.ToType(),
		types.T_varchar.ToType(),
	}
	input := batch.NewWithSize(len(typesByColumn))
	for i := range typesByColumn {
		input.Vecs[i] = vector.NewVec(typesByColumn[i], writeMP)
	}
	distanceInputs := []float32{10, 1, 5, 2, 3}
	for row, value := range distanceInputs {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(100+row), false, writeMP))
		require.NoError(t, vector.AppendBytes(input.Vecs[1],
			types.ArrayToBytes([]float32{value, 0}), false, writeMP))
		require.NoError(t, vector.AppendBytes(input.Vecs[2],
			[]byte{'p', byte('0' + row)}, false, writeMP))
	}
	input.SetRowCount(len(distanceInputs))
	writer := ioutil.ConstructWriter(0, []uint16{0, 1, 2}, -1, false, false, fs)
	_, err = writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	input.Clean(writeMP)
	require.Zero(t, writeMP.CurrNB())
	mpool.DeleteMPool(writeMP)

	queryMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(queryMP)
	newTop := func() *objectio.IndexReaderTopOp {
		return &objectio.IndexReaderTopOp{
			ColPos:     2,
			Limit:      2,
			Typ:        types.T_array_float32,
			NumVec:     types.ArrayToBytes([]float32{0, 0}),
			MetricType: metric.Metric_L2Distance,
			DistHeap:   make(objectio.Float64Heap, 0, 2),
		}
	}
	columns := []uint16{0, objectio.SEQNUM_ROWID, 1, 2}
	columnTypes := []types.Type{
		typesByColumn[0], objectio.RowidType, typesByColumn[1], typesByColumn[2],
	}
	newOutput := func() *batch.Batch {
		output := batch.NewWithSize(len(columns))
		for i := range columnTypes {
			output.Vecs[i] = vector.NewVec(columnTypes[i], queryMP)
		}
		return output
	}
	assertOutput := func(t *testing.T, output *batch.Batch, rows []int64, dists []float64) {
		t.Helper()
		require.Len(t, output.Vecs, len(columns)+1)
		require.Zero(t, output.Vecs[2].Length(),
			"persisted fast path must not materialize the embedding column")
		actualDists := vector.MustFixedColWithTypeCheck[float64](output.Vecs[len(columns)])
		require.Len(t, actualDists, len(dists))
		for i := range dists {
			require.Equal(t, dists[i], actualDists[i])
		}
		ids := vector.MustFixedColWithTypeCheck[int32](output.Vecs[0])
		rowids := vector.MustFixedColWithTypeCheck[types.Rowid](output.Vecs[1])
		require.Len(t, ids, len(rows))
		require.Len(t, rowids, len(rows))
		for i, row := range rows {
			require.Equal(t, int32(100+row), ids[i])
			require.Equal(t, uint32(row), rowids[i].GetRowOffset())
			require.Equal(t, []byte{'p', byte('0' + row)}, output.Vecs[3].GetBytesAt(i))
		}
	}
	run := func(
		name string,
		ds engine.DataSource,
		selectRows []int64,
		top *objectio.IndexReaderTopOp,
		rows []int64,
		dists []float64,
	) {
		t.Run(name, func(t *testing.T) {
			output := newOutput()
			require.NoError(t, BlockDataReadInner(
				ctx, &info, ds, columns, columnTypes, 1, types.TS{}, rowsMask(t, selectRows, int(info.MetaLocation().Rows())),
				top, fileservice.Policy(0), output, batch.NewWithVectors(len(columns)+1),
				queryMP, fs,
			))
			assertOutput(t, output, rows, dists)
			freeTestBatchWithOwnPools(output)
		})
	}

	// Force an uncached read, then allow publication and prove the next read is
	// served by the cache used by the persisted BlockIO path.
	_, _, fromCache, err := ioutil.LoadColumnDataByTopN(
		ctx, 1, typesByColumn[1], fs, info.MetaLocation(), nil, newTop(), queryMP,
		fileservice.SkipAllCache|fileservice.SkipFullFilePreloads,
	)
	require.NoError(t, err)
	require.False(t, fromCache)
	warmEmbedding := vector.NewVec(typesByColumn[1], queryMP)
	deleteMask, _, err := ioutil.LoadColumnsDataInto(
		ctx, []uint16{1}, []types.Type{typesByColumn[1]}, fs, info.MetaLocation(),
		[]*vector.Vector{warmEmbedding}, rowsMask(t, []int64{0}, int(info.MetaLocation().Rows())), nil, queryMP,
		fileservice.SkipFullFilePreloads,
	)
	require.NoError(t, err)
	deleteMask.Release()
	warmEmbedding.Free(queryMP)
	_, _, fromCache, err = ioutil.LoadColumnDataByTopN(
		ctx, 1, typesByColumn[1], fs, info.MetaLocation(), nil, newTop(), queryMP,
		fileservice.SkipFullFilePreloads,
	)
	require.NoError(t, err)
	require.True(t, fromCache)

	run("prefilter", &blockReadTestDataSource{}, []int64{0, 2, 4}, newTop(),
		[]int64{2, 4}, []float64{25, 9})
	run("tombstones", &blockReadTestDataSource{deleted: []uint64{1}}, nil, newTop(),
		[]int64{3, 4}, []float64{4, 9})
	run("all deleted", &blockReadTestDataSource{deleted: []uint64{0, 1, 2, 3, 4}},
		nil, newTop(), []int64{}, []float64{})
	emptyTop := newTop()
	emptyTop.UpperBoundType = plan.BoundType_EXCLUSIVE
	emptyTop.UpperBound = 0
	run("bounds remove every row", &blockReadTestDataSource{}, nil, emptyTop,
		[]int64{}, []float64{})
	t.Run("exact membership fused before topk", func(t *testing.T) {
		output := newOutput()
		top := newTop()
		top.Stats = new(objectio.IndexReaderTopStats)
		filter := objectio.BlockReadFilter{
			Valid:           true,
			ExactMembership: true,
			UnSortedSearchFunc: func(vectors []*vector.Vector, out *bitmap.Bitmap) {
				require.Equal(t, []int32{100, 101, 102, 103, 104},
					vector.MustFixedColWithTypeCheck[int32](vectors[0]))
				setRows(out, 0, 2, 4)
			},
		}
		require.NoError(t, BlockDataRead(
			ctx,
			&info,
			&blockReadTestDataSource{deleted: []uint64{2}},
			columns,
			columnTypes,
			1,
			timestamp.Timestamp{},
			[]uint16{0},
			[]types.Type{typesByColumn[0]},
			filter,
			top,
			fileservice.Policy(0),
			"entries",
			output,
			batch.NewWithVectors(len(columns)+1),
			queryMP,
			fs,
		))
		assertOutput(t, output, []int64{0, 4}, []float64{100, 9})
		require.Equal(t, uint64(5), top.Stats.StorageFilterInputRows)
		require.Equal(t, uint64(2), top.Stats.StorageFilterOutputRows)
		freeTestBatchWithOwnPools(output)
	})
	for _, tc := range []struct {
		name    string
		columns []uint16
		types   []types.Type
		scoped  bool
	}{
		{
			name:    "fixed membership retains legacy callback",
			columns: []uint16{0},
			types:   []types.Type{typesByColumn[0]},
		},
		{
			name:    "varlen membership uses scoped binding",
			columns: []uint16{2, 0},
			types:   []types.Type{typesByColumn[2], typesByColumn[0]},
			scoped:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			memberIDs := vector.NewVec(types.T_int32.ToType(), queryMP)
			defer memberIDs.Free(queryMP)
			require.NoError(t, vector.AppendFixedList(memberIDs, []int32{100, 102, 104}, nil, queryMP))
			data, err := docfilter.Build(memberIDs)
			require.NoError(t, err)
			member, err := docfilter.New(data)
			require.NoError(t, err)
			defer member.Free()
			output := newOutput()
			defer freeTestBatchWithOwnPools(output)
			top := newTop()
			top.Stats = new(objectio.IndexReaderTopStats)
			callbackCalls := 0
			filter := objectio.BlockReadFilter{
				Valid: true, ExactMembership: true,
				CachedMembership: objectio.NewReadFilterMembership(nil, member),
				UnSortedSearchFunc: func(vectors []*vector.Vector, out *bitmap.Bitmap) {
					require.False(t, tc.scoped, "varlen membership must not use the snapshot callback")
					callbackCalls++
					require.Equal(t, []int32{100, 101, 102, 103, 104},
						vector.MustFixedColWithTypeCheck[int32](vectors[0]))
					setRows(out, 0, 2, 4)
				},
			}
			require.NotNil(t, filter.CachedMembership)
			require.NoError(t, BlockDataRead(ctx, &info, &blockReadTestDataSource{deleted: []uint64{2}},
				columns, columnTypes, 1, timestamp.Timestamp{}, tc.columns, tc.types,
				filter, top, 0, "entries", output, batch.NewWithVectors(len(columns)+1), queryMP, fs))
			assertOutput(t, output, []int64{0, 4}, []float64{100, 9})
			require.Equal(t, uint64(5), top.Stats.StorageFilterInputRows)
			require.Equal(t, uint64(2), top.Stats.StorageFilterOutputRows)
			if tc.scoped {
				require.Zero(t, callbackCalls)
			} else {
				require.Equal(t, 1, callbackCalls)
			}
		})
	}
	t.Run("exact membership all tombstoned", func(t *testing.T) {
		output := newOutput()
		filter := objectio.BlockReadFilter{
			Valid:              true,
			ExactMembership:    true,
			UnSortedSearchFunc: func(_ []*vector.Vector, out *bitmap.Bitmap) { setRows(out, 0, 2, 4) },
		}
		require.NoError(t, BlockDataRead(
			ctx,
			&info,
			&blockReadTestDataSource{deleted: []uint64{0, 2, 4}},
			columns,
			columnTypes,
			1,
			timestamp.Timestamp{},
			[]uint16{0},
			[]types.Type{typesByColumn[0]},
			filter,
			newTop(),
			fileservice.Policy(0),
			"entries",
			output,
			batch.NewWithVectors(len(columns)+1),
			queryMP,
			fs,
		))
		assertOutput(t, output, []int64{}, []float64{})
		freeTestBatchWithOwnPools(output)
	})
	require.Zero(t, queryMP.CurrNB())
}

func TestCanFuseExactMembershipTopK(t *testing.T) {
	info := &objectio.BlockInfo{}
	top := &objectio.IndexReaderTopOp{Typ: types.T_array_float32, ColPos: 1}
	search := func(_ []*vector.Vector, out *bitmap.Bitmap) { setRows(out, 0) }
	filter := objectio.BlockReadFilter{ExactMembership: true}
	require.True(t, canFuseExactMembershipTopK(info, filter, search, []uint16{0}, top, -1, 2, nil))

	filter.ExactMembership = false
	require.False(t, canFuseExactMembershipTopK(info, filter, search, []uint16{0}, top, -1, 2, nil))
	filter.ExactMembership = true
	top.Desc = true
	require.False(t, canFuseExactMembershipTopK(info, filter, search, []uint16{0}, top, -1, 2, nil))
	top.Desc = false
	require.False(t, canFuseExactMembershipTopK(info, filter, search, []uint16{0}, top, -1, 2,
		&engine.ReaderFilterRequest{Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
			return engine.ReaderFilterResult{}, nil
		}}))
}

func TestBlockDataReadInnerAppendableVectorTopNUsesLegacyPath(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	writeMP := mpool.MustNewZero()
	input := batch.NewWithSize(3)
	input.Vecs[0] = vector.NewVec(types.T_int32.ToType(), writeMP)
	input.Vecs[1] = vector.NewVec(types.T_array_float32.ToType(), writeMP)
	input.Vecs[2] = vector.NewVec(objectio.TSType, writeMP)
	for row, value := range []float32{10, 1, 5, 2} {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(100+row), false, writeMP))
		require.NoError(t, vector.AppendBytes(input.Vecs[1],
			types.ArrayToBytes([]float32{value, 0}), false, writeMP))
		require.NoError(t, vector.AppendFixed(input.Vecs[2], types.BuildTS(1, 0), false, writeMP))
	}
	input.SetRowCount(4)
	writer := ioutil.ConstructWriter(
		0, []uint16{0, 1, objectio.SEQNUM_COMMITTS}, -1, false, false, fs,
	)
	writer.SetAppendable()
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats(objectio.WithAppendable())
	info := stats.ConstructBlockInfo(0)
	require.True(t, info.IsAppendable())
	input.Clean(writeMP)
	require.Zero(t, writeMP.CurrNB())
	mpool.DeleteMPool(writeMP)

	queryMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(queryMP)
	columns := []uint16{0, objectio.SEQNUM_ROWID, 1}
	columnTypes := []types.Type{
		types.T_int32.ToType(), objectio.RowidType, types.T_array_float32.ToType(),
	}
	output := batch.NewWithSize(len(columns))
	for i := range columnTypes {
		output.Vecs[i] = vector.NewVec(columnTypes[i], queryMP)
	}
	top := &objectio.IndexReaderTopOp{
		ColPos: 2, Limit: 2, Typ: types.T_array_float32,
		NumVec: types.ArrayToBytes([]float32{0, 0}), MetricType: metric.Metric_L2Distance,
		DistHeap: make(objectio.Float64Heap, 0, 2),
	}
	require.NoError(t, BlockDataReadInner(
		ctx, &info, &blockReadTestDataSource{}, columns, columnTypes, 1,
		types.BuildTS(10, 0), nil, top, fileservice.Policy(0), output,
		batch.NewWithVectors(len(columns)+1), queryMP, fs,
	))
	require.Equal(t, []int32{101, 103},
		vector.MustFixedColWithTypeCheck[int32](output.Vecs[0]))
	require.Equal(t, []float64{1, 4},
		vector.MustFixedColWithTypeCheck[float64](output.Vecs[len(columns)]))
	require.Equal(t, 2, output.Vecs[2].Length(),
		"appendable vector TopN must retain the legacy owned-vector materialization")
	rowids := vector.MustFixedColWithTypeCheck[types.Rowid](output.Vecs[1])
	require.Equal(t, uint32(1), rowids[0].GetRowOffset())
	require.Equal(t, uint32(3), rowids[1].GetRowOffset())
	freeTestBatchWithOwnPools(output)
	require.Zero(t, queryMP.CurrNB())
}

func TestBlockDataReadWithFilterDefersPayload(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	colTypes := []types.Type{types.T_int32.ToType(), types.T_text.ToType()}

	writeMP := mpool.MustNewZero()
	input := batch.NewWithSize(len(colTypes))
	for i := range colTypes {
		input.Vecs[i] = vector.NewVec(colTypes[i], writeMP)
	}
	for i := 0; i < 8; i++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(i), false, writeMP))
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte("payload-"+string(rune('0'+i))), false, writeMP))
	}
	input.SetRowCount(8)
	writer := ioutil.ConstructWriter(0, []uint16{0, 1}, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	input.Clean(writeMP)
	require.Zero(t, writeMP.CurrNB())
	mpool.DeleteMPool(writeMP)

	queryMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(queryMP)
	output := batch.NewWithSize(len(colTypes))
	for i := range colTypes {
		output.Vecs[i] = vector.NewVec(colTypes[i], queryMP)
	}
	cacheBat := batch.NewWithVectors(len(colTypes) + 2)
	ds := &blockReadTestDataSource{deleted: []uint64{3}}

	read := func(filter engine.ReaderFilter) error {
		_, err := BlockDataReadWithFilter(
			ctx,
			&info,
			ds,
			[]uint16{0, 1},
			colTypes,
			-1,
			timestamp.Timestamp{},
			nil,
			nil,
			objectio.BlockReadFilter{},
			nil,
			fileservice.Policy(0),
			"late-read-test",
			output,
			cacheBat,
			queryMP,
			fs,
			[]int{0},
			&engine.ReaderFilterRequest{Apply: filter},
		)
		return err
	}

	for _, tc := range []struct {
		name                                                     string
		member, residual                                         engine.ReaderFilterResult
		want                                                     []int32
		keyPredicate, unused, poison, memberError, residualError bool
	}{
		{name: "total membership precedes predicates", member: engine.ReaderFilterResult{Sels: []int64{1, 4, 6}}, residual: engine.ReaderFilterResult{Sels: []int64{1, 2}}, want: []int32{4, 6}},
		{name: "total predicate overlaps key", keyPredicate: true, member: engine.ReaderFilterResult{Sels: []int64{1, 4, 6}}, residual: engine.ReaderFilterResult{Sels: []int64{1, 2}}, want: []int32{4, 6}},
		{name: "total identity membership", member: engine.ReaderFilterResult{All: true}, residual: engine.ReaderFilterResult{Sels: []int64{4, 6}}, want: []int32{4, 6}},
		{name: "identity ignores poisoned map", poison: true, member: engine.ReaderFilterResult{All: true}, residual: engine.ReaderFilterResult{All: true}, want: []int32{0, 1, 2, 3, 4, 5, 6, 7}},
		{name: "empty membership skips predicates"},
		{name: "empty residual releases cached inputs", member: engine.ReaderFilterResult{Sels: []int64{1, 4, 6}}},
		{name: "unused private predicate stays empty", unused: true, member: engine.ReaderFilterResult{Sels: []int64{1, 4, 6}}, residual: engine.ReaderFilterResult{All: true}, want: []int32{1, 4, 6}},
		{name: "predicate error restores headers", member: engine.ReaderFilterResult{Sels: []int64{1, 4, 6}}, residualError: true},
		{name: "membership error restores headers", memberError: true},
	} {
		for _, residualMask := range []bool{false, true} {
			name := tc.name
			if residualMask {
				name += "/mask"
			}
			t.Run(name, func(t *testing.T) {
				registry, err := mpool.NewAllocationAccountRegistry(1, 128)
				require.NoError(t, err)
				account, err := registry.Open(1 << 20)
				require.NoError(t, err)
				allocation, err := queryMP.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
				require.NoError(t, err)
				freeTestBatchWithOwnPools(output)
				output = batch.NewWithTypes(colTypes, allocation)
				original := append([]*vector.Vector(nil), output.Vecs...)
				predicates := []int{1}
				if tc.keyPredicate {
					predicates = []int{0}
				}
				request := &engine.ReaderFilterRequest{
					OutputAllocation: allocation,
					ColumnUses:       []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnOwned},
					Membership:       &engine.ReaderMembershipFilter{Columns: []int{0}, PredicateColumns: predicates, PredicatesTotal: true},
				}
				if tc.unused {
					request.Membership.ColumnUses = []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnUnused}
				}
				t.Cleanup(func() {
					request.FreeMembership(queryMP)
					freeTestBatchWithOwnPools(output)
					cacheBat.FreeColumns(queryMP)
					require.Zero(t, account.Snapshot().Used)
					_, _, err := registry.CompleteTerminal(account)
					require.NoError(t, err)
					output = batch.NewWithTypes(colTypes, allocation)
				})
				failure := moerr.NewInvalidInputNoCtx("ordered membership callback error")
				memberCalls, predicateCalls := 0, 0
				request.Apply = func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
					t.Fatal("admitted total reader must use Select")
					return engine.ReaderFilterResult{}, nil
				}
				request.Membership.Select = func(bat *batch.Batch, columns []int) (engine.ReaderFilterResult, error) {
					memberCalls++
					require.Zero(t, predicateCalls)
					require.Equal(t, []int{0}, columns)
					require.Equal(t, 8, bat.RowCount())
					for row := range 8 {
						require.Equal(t, int32(row), vector.GetFixedAtNoTypeCheck[int32](bat.Vecs[0], row))
					}
					if tc.memberError {
						return engine.ReaderFilterResult{}, failure
					}
					return tc.member, nil
				}
				request.Select = func(bat *batch.Batch, columns []int) (engine.ReaderFilterResult, error) {
					predicateCalls++
					require.Equal(t, 1, memberCalls)
					require.Equal(t, predicates, columns)
					count := 8
					if !tc.member.All {
						count = len(tc.member.Sels)
					}
					require.Equal(t, count, bat.RowCount())
					for row := range count {
						physical := row
						if !tc.member.All {
							physical = int(tc.member.Sels[row])
						}
						if tc.keyPredicate {
							require.Equal(t, int32(physical), vector.GetFixedAtNoTypeCheck[int32](bat.Vecs[0], row))
						} else {
							require.Equal(t, "payload-"+string(rune('0'+physical)), string(bat.Vecs[1].GetBytesAt(row)))
						}
					}
					if tc.residualError {
						return engine.ReaderFilterResult{}, failure
					}
					if residualMask && !tc.residual.All {
						return maskResult(t, tc.residual.Sels, count), nil
					}
					return tc.residual, nil
				}
				if tc.poison {
					scratch, err := request.MembershipScratch(2, allocation)
					require.NoError(t, err)
					require.NoError(t, scratch.Physical.PreExtend(8, scratch.Physical.MPool()))
					scratch.Physical.SetLength(8)
					for row := range vector.MustFixedColNoTypeCheck[int64](scratch.Physical) {
						vector.MustFixedColNoTypeCheck[int64](scratch.Physical)[row] = -100 - int64(row)
					}
				}
				_, err = BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{}, []uint16{0, 1}, colTypes, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "total-membership-read", output, cacheBat, queryMP, fs, []int{0, 1}, request)
				for col, v := range output.Vecs {
					require.Same(t, original[col], v)
					require.False(t, v.IsReadOnly())
				}
				require.Equal(t, 1, memberCalls)
				wantPredicate := 1
				if tc.memberError || (!tc.member.All && len(tc.member.Sels) == 0) {
					wantPredicate = 0
				}
				require.Equal(t, wantPredicate, predicateCalls)
				if tc.memberError || tc.residualError {
					require.ErrorIs(t, err, failure)
					return
				}
				require.NoError(t, err)
				require.Equal(t, len(tc.want), output.RowCount())
				for row, want := range tc.want {
					require.Equal(t, want, vector.GetFixedAtNoTypeCheck[int32](output.Vecs[0], row))
					if !tc.unused {
						require.Equal(t, "payload-"+string(rune('0'+want)), string(output.Vecs[1].GetBytesAt(row)))
					}
				}
				if tc.unused {
					require.Zero(t, output.Vecs[1].Length())
					require.Equal(t, []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnOwned}, request.ColumnUses)
				}
			})
		}
	}

	for _, complete := range []bool{false, true} {
		t.Run(map[bool]string{false: "selected late rows", true: "selected complete columns"}[complete], func(t *testing.T) {
			registry, err := mpool.NewAllocationAccountRegistry(1, 128)
			require.NoError(t, err)
			account, err := registry.Open(1 << 20)
			require.NoError(t, err)
			selection, err := queryMP.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
			require.NoError(t, err)
			freeTestBatchWithOwnPools(output)
			output = batch.NewWithSize(len(colTypes))
			t.Cleanup(func() {
				freeTestBatchWithOwnPools(output)
				cacheBat.FreeColumns(queryMP)
				require.Zero(t, account.Snapshot().Used)
				_, _, err := registry.CompleteTerminal(account)
				require.NoError(t, err)
				output = batch.NewWithSize(len(colTypes))
				for i := range colTypes {
					output.Vecs[i] = vector.NewVec(colTypes[i], selection)
				}
			})
			for i := range colTypes {
				output.Vecs[i] = vector.NewVec(colTypes[i], selection)
			}
			early := []int{0}
			if complete {
				early = []int{0, 1}
			}
			calls := 0
			request := &engine.ReaderFilterRequest{
				OutputAllocation: selection,
				Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
					t.Fatal("selected read must not rerun Apply")
					return engine.ReaderFilterResult{}, nil
				},
				Select: func(bat *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
					calls++
					require.Equal(t, early, loaded)
					require.Equal(t, 7, bat.RowCount())
					if !complete {
						require.Zero(t, bat.Vecs[1].Length(), "late payload must remain unloaded")
					}
					if calls == 2 {
						// The reuse read gets the same rows as a mask.
						return maskResult(t, []int64{1, 3, 5}, bat.RowCount()), nil
					}
					return engine.ReaderFilterResult{Sels: []int64{1, 3, 5}}, nil
				},
			}
			_, err = BlockDataReadWithFilter(ctx, &info, ds, []uint16{0, 1}, colTypes, -1, timestamp.Timestamp{}, nil, nil,
				objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "selected-late-read", output, cacheBat, queryMP, fs, early, request)
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			require.Equal(t, 3, output.RowCount())
			first := output.Vecs[0]
			output.CleanOnlyData()
			_, err = BlockDataReadWithFilter(ctx, &info, ds, []uint16{0, 1}, colTypes, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "selected-late-read-reuse", output, cacheBat, queryMP, fs, early, request)
			require.NoError(t, err)
			require.Equal(t, 2, calls)
			require.Same(t, first, output.Vecs[0], "selection compacts the read vector in place")
			for i, want := range []int32{1, 4, 6} {
				require.Equal(t, want, vector.GetFixedAtNoTypeCheck[int32](output.Vecs[0], i))
				require.Equal(t, []byte("payload-"+string(rune('0'+want))), output.Vecs[1].GetBytesAt(i))
			}
		})

	}

	t.Run("immutable-cache-input-before-selection", func(t *testing.T) {
		registry, err := mpool.NewAllocationAccountRegistry(1, 128)
		require.NoError(t, err)
		account, err := registry.Open(1 << 20)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.Zero(t, account.Snapshot().Used)
			_, _, err := registry.CompleteTerminal(account)
			require.NoError(t, err)
		})
		allocation, err := queryMP.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
		require.NoError(t, err)
		out := batch.NewWithSize(2)
		t.Cleanup(func() { freeTestBatchWithOwnPools(out); cacheBat.FreeColumns(queryMP) })
		for i := range colTypes {
			out.Vecs[i] = vector.NewVec(colTypes[i], allocation)
		}
		// The test is the lender of the retained columns: borrowing is opt-in.
		request := &engine.ReaderFilterRequest{OutputAllocation: allocation, ColumnUses: []engine.ReaderColumnUse{engine.ReaderColumnRetain, engine.ReaderColumnRetain}, Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
			t.Fatal("selected reader must not rerun Apply")
			return engine.ReaderFilterResult{}, nil
		}, Select: func(b *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
			require.Equal(t, 8, b.RowCount())
			require.True(t, b.Vecs[1].IsReadOnly(), "sealed cached input must retain its byte owner")
			return maskResult(t, []int64{1, 3, 5}, b.RowCount()), nil
		}}
		t.Cleanup(request.ReleasePins)
		_, err = BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{}, []uint16{0, 1}, colTypes, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "retained-cache-read", out, cacheBat, queryMP, fs, []int{0, 1}, request)
		require.NoError(t, err)
		require.Equal(t, 3, out.RowCount())
		for i, want := range []int32{1, 3, 5} {
			require.Equal(t, want, vector.GetFixedAtNoTypeCheck[int32](out.Vecs[0], i))
			require.Equal(t, []byte("payload-"+string(rune('0'+want))), out.Vecs[1].GetBytesAt(i))
		}
	})

	t.Run("computed input stays owned and predicate-only column drops", func(t *testing.T) {
		registry, err := mpool.NewAllocationAccountRegistry(1, 128)
		require.NoError(t, err)
		account, err := registry.Open(1 << 20)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.Zero(t, account.Snapshot().Used)
			_, _, err := registry.CompleteTerminal(account)
			require.NoError(t, err)
		})
		allocation, err := queryMP.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
		require.NoError(t, err)
		out := batch.NewWithSize(2)
		t.Cleanup(func() { freeTestBatchWithOwnPools(out); cacheBat.FreeColumns(queryMP) })
		for i := range colTypes {
			out.Vecs[i] = vector.NewVec(colTypes[i], allocation)
		}
		var request *engine.ReaderFilterRequest
		request = &engine.ReaderFilterRequest{OutputAllocation: allocation, Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
			t.Fatal("selected read must not rerun Apply")
			return engine.ReaderFilterResult{}, nil
		}, ColumnUses: []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnUnused}, Select: func(b *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
			require.Equal(t, 8, b.RowCount())
			require.Equal(t, 8, b.Vecs[1].Length())
			require.Zero(t, request.Pins().Len(), "owned/unused demand must avoid cache pins")
			require.True(t, b.Vecs[1].IsReadOnly(), "validated varlen input should stay pinned only in the callback")
			return engine.ReaderFilterResult{Sels: []int64{1, 3, 5}}, nil
		}}
		scratch := request.SelectionScratch(2)
		_, err = BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{}, []uint16{0, 1}, colTypes, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "projected-column-use", out, cacheBat, queryMP, fs, []int{0, 1}, request)
		require.NoError(t, err)
		require.Equal(t, 3, out.RowCount())
		require.Equal(t, []int32{1, 3, 5}, vector.MustFixedColNoTypeCheck[int32](out.Vecs[0]))
		require.Zero(t, out.Vecs[1].Length())
		require.Empty(t, scratch.Sources)
		for _, source := range scratch.Sources[:cap(scratch.Sources)] {
			require.Nil(t, source)
		}
		seqStorage := &scratch.Seqnums[:cap(scratch.Seqnums)][0]
		typeStorage := &scratch.Types[:cap(scratch.Types)][0]
		out.CleanOnlyData()
		request.ColumnUses[1] = engine.ReaderColumnOwned
		_, err = BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{}, []uint16{0, 1}, colTypes, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "scoped-owned-payload", out, cacheBat, queryMP, fs, []int{0, 1}, request)
		require.NoError(t, err)
		require.Equal(t, 3, out.RowCount())
		require.False(t, out.Vecs[1].IsReadOnly())
		for i, want := range []int32{1, 3, 5} {
			require.Equal(t, []byte("payload-"+string(rune('0'+want))), out.Vecs[1].GetBytesAt(i))
		}

		require.Same(t, seqStorage, &scratch.Seqnums[:cap(scratch.Seqnums)][0])
		require.Same(t, typeStorage, &scratch.Types[:cap(scratch.Types)][0])
		out.CleanOnlyData()
		request.Select = func(b *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
			require.Equal(t, []int{0}, loaded)
			require.Equal(t, 8, b.Vecs[0].Length())
			return engine.ReaderFilterResult{Sels: []int64{1, 3, 5}}, nil
		}
		_, err = BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{}, []uint16{0, 1}, colTypes, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "scoped-reused-late-payload", out, cacheBat, queryMP, fs, []int{0}, request)
		require.NoError(t, err)
		require.Equal(t, []int32{1, 3, 5}, vector.MustFixedColNoTypeCheck[int32](out.Vecs[0]))
		for i, want := range []int32{1, 3, 5} {
			require.Equal(t, []byte("payload-"+string(rune('0'+want))), out.Vecs[1].GetBytesAt(i))
		}
		require.Same(t, seqStorage, &scratch.Seqnums[:cap(scratch.Seqnums)][0])
		require.Same(t, typeStorage, &scratch.Types[:cap(scratch.Types)][0])
		for _, source := range scratch.Sources[:cap(scratch.Sources)] {
			require.Nil(t, source, "completed reads release all borrowed scratch references")
		}
	})

	t.Run("scoped gather failure restores owned headers", func(t *testing.T) {
		registry, err := mpool.NewAllocationAccountRegistry(1, 128)
		require.NoError(t, err)
		account, err := registry.Open(8)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.Zero(t, account.Snapshot().Used)
			_, _, err := registry.CompleteTerminal(account)
			require.NoError(t, err)
		})
		allocation, err := queryMP.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
		require.NoError(t, err)
		out := batch.NewWithSize(2)
		t.Cleanup(func() { freeTestBatchWithOwnPools(out); cacheBat.FreeColumns(queryMP) })
		for i := range colTypes {
			out.Vecs[i] = vector.NewVec(colTypes[i], allocation)
		}
		original := out.Vecs[1]
		request := &engine.ReaderFilterRequest{OutputAllocation: allocation, ColumnUses: []engine.ReaderColumnUse{engine.ReaderColumnOwned, engine.ReaderColumnOwned}, Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
			t.Fatal("scope must use Select")
			return engine.ReaderFilterResult{}, nil
		}, Select: func(b *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
			require.Equal(t, []int{1}, loaded)
			require.True(t, b.Vecs[1].IsReadOnly())
			return engine.ReaderFilterResult{Sels: []int64{1, 3, 5}}, nil
		}}
		scratch := request.SelectionScratch(2)
		_, err = BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{}, []uint16{0, 1}, colTypes, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "scoped-gather-failure", out, cacheBat, queryMP, fs, []int{1}, request)
		require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
		for _, source := range scratch.Sources[:cap(scratch.Sources)] {
			require.Nil(t, source, "failed reads release all borrowed scratch references")
		}
		require.Same(t, original, out.Vecs[1])
		require.False(t, out.Vecs[1].IsReadOnly())
		require.False(t, out.Vecs[1].IsReadOnly())
		require.Zero(t, account.Snapshot().Used)
	})

	t.Run("exact selection observes tombstones and owns output", func(t *testing.T) {
		intType := colTypes[0]
		target := batch.NewWithSize(1)
		target.Vecs[0] = vector.NewVec(intType, queryMP)
		t.Cleanup(func() { target.Clean(queryMP) })
		state := objectio.NewExactScanState(objectio.NewExactScanFilter([]objectio.ExactScanPredicate{{Column: 0, Type: intType, Op: objectio.ExactScanGE, Value: 2}}))
		t.Cleanup(state.Close)
		genericCalls, observed := 0, 0
		request := &engine.ReaderFilterRequest{Exact: state, Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
			genericCalls++
			return engine.ReaderFilterResult{}, nil
		}, Observe: func(stats objectio.ExactScanStats) {
			observed++
			require.Equal(t, 7, stats.InputRows)
			require.Equal(t, 5, stats.OutputRows)
		}}
		_, err := BlockDataReadWithFilter(ctx, &info, ds, []uint16{0}, []types.Type{intType}, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "exact-test", target, cacheBat, queryMP, fs, []int{0}, request)
		require.NoError(t, err)
		require.Zero(t, genericCalls)
		require.Equal(t, 1, observed)
		require.Equal(t, []int32{2, 4, 5, 6, 7}, vector.MustFixedColNoTypeCheck[int32](target.Vecs[0]))
	})
	t.Run("exact selection treats a fully tombstoned block as empty", func(t *testing.T) {
		intType := colTypes[0]
		target := batch.NewWithSize(1)
		target.Vecs[0] = vector.NewVec(intType, queryMP)
		t.Cleanup(func() { target.Clean(queryMP) })
		state := objectio.NewExactScanState(objectio.NewExactScanFilter([]objectio.ExactScanPredicate{{Column: 0, Type: intType, Op: objectio.ExactScanGE, Value: 0}}))
		t.Cleanup(state.Close)
		deleted := make([]uint64, 8)
		for row := range deleted {
			deleted[row] = uint64(row)
		}
		observed := 0
		request := &engine.ReaderFilterRequest{
			Exact: state,
			Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
				t.Fatal("eligible exact filtering must not fall back to the generic filter")
				return engine.ReaderFilterResult{}, nil
			},
			Observe: func(stats objectio.ExactScanStats) {
				observed++
				require.Zero(t, stats.InputRows)
				require.Zero(t, stats.OutputRows)
			},
		}
		_, err := BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{deleted: deleted}, []uint16{0}, []types.Type{intType}, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "exact-all-tombstones-test", target, cacheBat, queryMP, fs, []int{0}, request)
		require.NoError(t, err)
		require.Equal(t, 1, observed)
		require.Zero(t, target.RowCount())
		require.Zero(t, target.Vecs[0].Length())
	})
	t.Run("exact projection with a string column", func(t *testing.T) {
		// Earlier subtests left output vectors of their own (now sealed)
		// accounts; the remaining subtests read through queryMP.
		freeTestBatchWithOwnPools(output)
		output = batch.NewWithSize(len(colTypes))
		for i := range colTypes {
			output.Vecs[i] = vector.NewVec(colTypes[i], queryMP)
		}
		state := objectio.NewExactScanState(objectio.NewExactScanFilter([]objectio.ExactScanPredicate{{Column: 0, Type: colTypes[0], Op: objectio.ExactScanGE, Value: 2}}))
		t.Cleanup(state.Close)
		request := &engine.ReaderFilterRequest{Exact: state, Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
			t.Fatal("a string column in the projection no longer needs the generic filter")
			return engine.ReaderFilterResult{}, nil
		}}
		_, err := BlockDataReadWithFilter(ctx, &info, ds, []uint16{0, 1}, colTypes, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "exact-string-test", output, cacheBat, queryMP, fs, []int{0, 1}, request)
		require.NoError(t, err)
		require.Equal(t, []int32{2, 4, 5, 6, 7}, vector.MustFixedColNoTypeCheck[int32](output.Vecs[0]))
		for i, row := range []int{2, 4, 5, 6, 7} {
			require.Equal(t, "payload-"+string(rune('0'+row)), output.Vecs[1].GetStringAt(i))
		}
		output.CleanOnlyData()
	})
	t.Run("exact unsupported predicate type reuses generic filtering", func(t *testing.T) {
		// The predicate's scale differs from the column's: the exact scan
		// cannot read it and the generic filter runs instead.
		scaled := types.New(types.T_int32, 0, 1)
		state := objectio.NewExactScanState(objectio.NewExactScanFilter([]objectio.ExactScanPredicate{{Column: 0, Type: scaled, Op: objectio.ExactScanGE, Value: 2}}))
		t.Cleanup(state.Close)
		calls := 0
		request := &engine.ReaderFilterRequest{Exact: state, Apply: func(bat *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
			calls++
			require.Nil(t, loaded)
			var rows []int64
			for row, value := range vector.MustFixedColNoTypeCheck[int32](bat.Vecs[0]) {
				if value >= 2 {
					rows = append(rows, int64(row))
				}
			}
			for _, vec := range bat.Vecs {
				require.NoError(t, vec.ShrinkByRows(rows, queryMP))
			}
			bat.SetRowCount(len(rows))
			return engine.ReaderFilterResult{}, nil
		}}
		_, err := BlockDataReadWithFilter(ctx, &info, ds, []uint16{0, 1}, colTypes, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "exact-fallback-test", output, cacheBat, queryMP, fs, []int{0, 1}, request)
		require.NoError(t, err)
		require.Equal(t, 1, calls)
		require.Equal(t, []int32{2, 4, 5, 6, 7}, vector.MustFixedColNoTypeCheck[int32](output.Vecs[0]))
		require.Equal(t, "payload-2", output.Vecs[1].GetStringAt(0))
		output.CleanOnlyData()
	})
	t.Run("exact program keeps a deferred schedule", func(t *testing.T) {
		// A scan that defers the payload column must not take the exact
		// loader, which reads every column before filtering: a block without
		// survivors reads only the filter column, and one with survivors
		// reads the payload afterwards.
		for _, tc := range []struct {
			name  string
			value uint64
			want  []int32
		}{
			{name: "zero survivors", value: 100},
			{name: "matching rows", value: 6, want: []int32{6}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				state := objectio.NewExactScanState(objectio.NewExactScanFilter([]objectio.ExactScanPredicate{{Column: 0, Type: colTypes[0], Op: objectio.ExactScanEQ, Value: tc.value}}))
				t.Cleanup(state.Close)
				counting := &entryCountingFS{FileService: fs}
				request := &engine.ReaderFilterRequest{Exact: state, Apply: func(bat *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
					require.Equal(t, []int{0}, loaded)
					require.Zero(t, bat.Vecs[1].Length(), "payload must not be loaded before filtering")
					var sels []int64
					for row, value := range vector.MustFixedColNoTypeCheck[int32](bat.Vecs[0]) {
						if uint64(value) == tc.value {
							sels = append(sels, int64(row))
						}
					}
					require.NoError(t, bat.Vecs[0].ShrinkByRows(sels, queryMP))
					bat.SetRowCount(len(sels))
					return engine.ReaderFilterResult{Sels: sels}, nil
				}}
				_, err := BlockDataReadWithFilter(ctx, &info, ds, []uint16{0, 1}, colTypes, -1, timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "exact-deferred-test", output, cacheBat, queryMP, counting, []int{0}, request)
				require.NoError(t, err)
				require.Equal(t, len(tc.want), output.RowCount())
				payloadReads := 0
				if len(tc.want) > 0 {
					require.Equal(t, tc.want, vector.MustFixedColNoTypeCheck[int32](output.Vecs[0]))
					require.Equal(t, "payload-6", output.Vecs[1].GetStringAt(0))
					payloadReads = 1
				}
				// One column read for the filter column, and one for the
				// payload only when rows survive.
				require.Equal(t, 1+payloadReads, counting.columnReads)
				output.CleanOnlyData()
			})
		}
	})

	t.Run("partial survivors map through tombstones", func(t *testing.T) {
		require.NoError(t, read(func(bat *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
			require.Equal(t, []int{0}, loaded)
			require.Zero(t, bat.Vecs[1].Length(), "payload must not be loaded before filtering")
			values := vector.MustFixedColWithTypeCheck[int32](bat.Vecs[0])
			sels := make([]int64, 0, len(values))
			for i, value := range values {
				if value >= 5 {
					sels = append(sels, int64(i))
				}
			}
			require.NoError(t, bat.Vecs[0].ShrinkByRows(sels, queryMP))
			bat.SetRowCount(len(sels))
			return engine.ReaderFilterResult{Sels: sels}, nil
		}))
		require.Equal(t, 3, output.RowCount())
		require.Equal(t, []int32{5, 6, 7}, vector.MustFixedColWithTypeCheck[int32](output.Vecs[0]))
		require.Equal(t, "payload-5", output.Vecs[1].GetStringAt(0))
		require.Equal(t, "payload-6", output.Vecs[1].GetStringAt(1))
		require.Equal(t, "payload-7", output.Vecs[1].GetStringAt(2))
	})

	t.Run("all survivors preserve tombstone mapping", func(t *testing.T) {
		output.CleanOnlyData()
		require.NoError(t, read(func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
			require.Zero(t, bat.Vecs[1].Length())
			return engine.ReaderFilterResult{All: true}, nil
		}))
		require.Equal(t, []int32{0, 1, 2, 4, 5, 6, 7}, vector.MustFixedColWithTypeCheck[int32](output.Vecs[0]))
		require.Equal(t, "payload-4", output.Vecs[1].GetStringAt(3))
	})

	t.Run("zero survivors never materialize payload", func(t *testing.T) {
		output.CleanOnlyData()
		require.NoError(t, read(func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
			require.Zero(t, bat.Vecs[1].Length())
			bat.Vecs[0].CleanOnlyData()
			bat.SetRowCount(0)
			return engine.ReaderFilterResult{}, nil
		}))
		require.Zero(t, output.RowCount())
		require.Zero(t, output.Vecs[0].Length())
		require.Zero(t, output.Vecs[1].Length())
	})

	t.Run("selected rows take the block's offsets in place of the row id", func(t *testing.T) {
		rowTypes := append(append([]types.Type{}, colTypes...), types.T_Rowid.ToType())
		rowOutput := batch.NewWithTypes(rowTypes, queryMP)
		defer rowOutput.Clean(queryMP)
		for _, tc := range []struct {
			name    string
			deleted []uint64
			min     int32
			want    []uint32 // nil: every row
			values  []int32
			search  []uint64 // rows the storage filter selects
		}{
			{name: "storage selected rows after a delete", deleted: []uint64{3}, search: []uint64{1, 3, 5, 6, 7}, min: 6, want: []uint32{6, 7}, values: []int32{6, 7}},
			{name: "all storage selected rows after a delete", deleted: []uint64{3}, search: []uint64{1, 3, 5, 6, 7}, want: []uint32{1, 5, 6, 7}, values: []int32{1, 5, 6, 7}},
			{name: "partial survivors after a delete", deleted: []uint64{3}, min: 2, want: []uint32{2, 4, 5, 6, 7}, values: []int32{2, 4, 5, 6, 7}},
			{name: "all survivors after a delete", deleted: []uint64{3}, want: []uint32{0, 1, 2, 4, 5, 6, 7}, values: []int32{0, 1, 2, 4, 5, 6, 7}},
			{name: "all rows without deletes", values: []int32{0, 1, 2, 3, 4, 5, 6, 7}},
			{name: "partial survivors without deletes", min: 6, want: []uint32{6, 7}, values: []int32{6, 7}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rowOutput.CleanOnlyData()
				calls := 0
				request := &engine.ReaderFilterRequest{
					Apply: func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
						require.Zero(t, bat.Vecs[1].Length())
						if tc.min == 0 {
							return engine.ReaderFilterResult{All: true}, nil
						}
						values := vector.MustFixedColWithTypeCheck[int32](bat.Vecs[0])
						var sels []int64
						for i, value := range values {
							if value >= tc.min {
								sels = append(sels, int64(i))
							}
						}
						require.NoError(t, bat.Vecs[0].ShrinkByRows(sels, queryMP))
						bat.SetRowCount(len(sels))
						return engine.ReaderFilterResult{Sels: sels}, nil
					},
					SelectedRows: func(got *objectio.BlockInfo, rows *bitmap.Bitmap, bat *batch.Batch) error {
						calls++
						require.Equal(t, info.BlockID, got.BlockID)
						if tc.want == nil {
							require.Nil(t, rows)
						} else {
							require.Equal(t, tc.want, bitmap.AppendRows[uint32](rows, nil))
						}
						require.Equal(t, len(tc.values), bat.RowCount())
						require.Equal(t, tc.values, vector.MustFixedColWithTypeCheck[int32](bat.Vecs[0]))
						require.Equal(t, len(tc.values), bat.Vecs[1].Length())
						for i, value := range tc.values {
							require.Equal(t, "payload-"+string(rune('0'+value)), bat.Vecs[1].GetStringAt(i))
						}
						require.Zero(t, bat.Vecs[2].Length(), "the row id column must not be built")
						return nil
					},
				}
				var (
					searchSeqnums []uint16
					searchTypes   []types.Type
					search        objectio.BlockReadFilter
				)
				if tc.search != nil {
					searchSeqnums, searchTypes = []uint16{0}, colTypes[:1]
					search = objectio.BlockReadFilter{Valid: true, UnSortedSearchFunc: func(_ []*vector.Vector, out *bitmap.Bitmap) {
						for _, row := range tc.search {
							out.Add(row)
						}
					}}
				}
				_, err := BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{deleted: tc.deleted}, []uint16{0, 1, objectio.SEQNUM_ROWID}, rowTypes, 2,
					timestamp.Timestamp{}, searchSeqnums, searchTypes, search, nil, fileservice.Policy(0), "selected-rows-test",
					rowOutput, batch.NewWithVectors(len(rowTypes)+2), queryMP, fs, []int{0}, request)
				require.NoError(t, err)
				require.Equal(t, 1, calls)
				require.Zero(t, rowOutput.RowCount())
				for _, vec := range rowOutput.Vecs {
					require.Zero(t, vec.Length())
				}
			})
		}
		t.Run("without the hook the row id column is built", func(t *testing.T) {
			rowOutput.CleanOnlyData()
			_, err := BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{deleted: []uint64{3}}, []uint16{0, 1, objectio.SEQNUM_ROWID}, rowTypes, 2,
				timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "selected-rows-test",
				rowOutput, batch.NewWithVectors(len(rowTypes)+2), queryMP, fs, []int{0},
				&engine.ReaderFilterRequest{Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
					return engine.ReaderFilterResult{All: true}, nil
				}})
			require.NoError(t, err)
			require.Equal(t, 7, rowOutput.RowCount())
			rowIDs := vector.MustFixedColNoTypeCheck[types.Rowid](rowOutput.Vecs[2])
			require.Len(t, rowIDs, 7)
			require.Equal(t, uint32(4), rowIDs[3].GetRowOffset())
		})
	})

	t.Run("rejects inconsistent filtered vector lengths", func(t *testing.T) {
		output.CleanOnlyData()
		err := read(func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
			bat.SetRowCount(0)
			return engine.ReaderFilterResult{}, nil
		})
		require.ErrorContains(t, err, "left early column 0 with 7 rows")
	})

	t.Run("rejects mismatched column metadata", func(t *testing.T) {
		output.CleanOnlyData()
		_, err := BlockDataReadWithFilter(
			ctx,
			&info,
			ds,
			[]uint16{0, 1},
			colTypes[:1],
			-1,
			timestamp.Timestamp{},
			nil,
			nil,
			objectio.BlockReadFilter{},
			nil,
			fileservice.Policy(0),
			"late-read-test",
			output,
			cacheBat,
			queryMP,
			fs,
			[]int{0},
			&engine.ReaderFilterRequest{Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
				return engine.ReaderFilterResult{All: true}, nil
			}},
		)
		require.ErrorContains(t, err, "column count 2 does not match type count 1")
	})

	t.Run("storage selections compose with residual selections", func(t *testing.T) {
		output.CleanOnlyData()
		require.NoError(t, blockDataReadWithFilter(
			ctx,
			&info,
			nil,
			[]uint16{0, 1},
			colTypes,
			-1,
			types.TS{},
			rowsMask(t, []int64{1, 4, 7}, int(info.MetaLocation().Rows())),
			fileservice.Policy(0),
			output,
			cacheBat,
			queryMP,
			fs,
			[]int{0},
			&engine.ReaderFilterRequest{Apply: func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
				sels := []int64{1}
				require.NoError(t, bat.Vecs[0].ShrinkByRows(sels, queryMP))
				bat.SetRowCount(1)
				return engine.ReaderFilterResult{Sels: sels}, nil
			}},
			nil,
			nil,
		))
		require.Equal(t, []int32{4}, vector.MustFixedColWithTypeCheck[int32](output.Vecs[0]))
		require.Equal(t, "payload-4", output.Vecs[1].GetStringAt(0))
	})

	// The read maps residual survivors back to block offsets. That mapping must
	// be built in its own bitmap: the storage selection belongs to the caller.
	t.Run("storage selections are not modified", func(t *testing.T) {
		output.CleanOnlyData()
		storageRows := rowsMask(t, []int64{1, 4, 7}, int(info.MetaLocation().Rows()))
		require.NoError(t, blockDataReadWithFilter(
			ctx,
			&info,
			nil,
			[]uint16{0, 1},
			colTypes,
			-1,
			types.TS{},
			storageRows,
			fileservice.Policy(0),
			output,
			cacheBat,
			queryMP,
			fs,
			[]int{0},
			&engine.ReaderFilterRequest{Apply: func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
				sels := []int64{1, 2}
				require.NoError(t, bat.Vecs[0].ShrinkByRows(sels, queryMP))
				bat.SetRowCount(len(sels))
				return engine.ReaderFilterResult{Sels: sels}, nil
			}},
			nil,
			nil,
		))
		require.Equal(t, []int64{1, 4, 7}, maskRows(storageRows))
		require.Equal(t, []int32{4, 7}, vector.MustFixedColWithTypeCheck[int32](output.Vecs[0]))
		require.Equal(t, "payload-4", output.Vecs[1].GetStringAt(0))
		require.Equal(t, "payload-7", output.Vecs[1].GetStringAt(1))
	})

	freeTestBatchWithOwnPools(output)
	require.Zero(t, queryMP.CurrNB())
}

func TestBlockDataReadWithFilterAppliesVectorTopKAfterResidual(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	t.Cleanup(func() { fs.Close(ctx) })
	colTypes := []types.Type{
		types.T_int32.ToType(),
		types.New(types.T_array_float32, 2, 0),
		types.T_text.ToType(),
	}
	writeMP := mpool.MustNewZero()
	input := batch.NewWithSize(len(colTypes))
	for pos := range colTypes {
		input.Vecs[pos] = vector.NewVec(colTypes[pos], writeMP)
	}
	firstCoordinates := []float32{9, 8, 1, 0, 5, 2, 3, 4}
	for row, coordinate := range firstCoordinates {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(row), false, writeMP))
		require.NoError(t, vector.AppendArray(input.Vecs[1], []float32{coordinate, 0}, row == 0, writeMP))
		require.NoError(t, vector.AppendBytes(input.Vecs[2], []byte("payload-"+string(rune('0'+row))), false, writeMP))
	}
	input.SetRowCount(len(firstCoordinates))
	writer := ioutil.ConstructWriter(0, []uint16{0, 1, 2}, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	input.Clean(writeMP)
	require.Zero(t, writeMP.CurrNB())
	mpool.DeleteMPool(writeMP)

	queryMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(queryMP)
	output := batch.NewWithSize(len(colTypes))
	for pos := range colTypes {
		output.Vecs[pos] = vector.NewVec(colTypes[pos], queryMP)
	}
	defer freeTestBatchWithOwnPools(output)
	cacheBat := batch.NewWithVectors(len(colTypes) + 2)
	defer cacheBat.FreeColumns(queryMP)
	top := &objectio.IndexReaderTopOp{
		ColPos: 1, Limit: 2, Typ: types.T_array_float32,
		NumVec: types.ArrayToBytes([]float32{0, 0}), MetricType: metric.Metric_L2sqDistance,
	}
	preFilterRows, err := BlockDataReadWithFilter(
		ctx,
		&info,
		&blockReadTestDataSource{deleted: []uint64{3}},
		[]uint16{0, 1, 2},
		colTypes,
		-1,
		timestamp.Timestamp{},
		nil,
		nil,
		objectio.BlockReadFilter{},
		top,
		fileservice.Policy(0),
		"filtered-topk-test",
		output,
		cacheBat,
		queryMP,
		fs,
		[]int{0},
		&engine.ReaderFilterRequest{Apply: func(bat *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
			require.Equal(t, []int{0}, loaded)
			require.Zero(t, bat.Vecs[1].Length(), "distance column must remain deferred until after filtering")
			require.Zero(t, bat.Vecs[2].Length(), "payload must remain deferred until after filtering")
			ids := vector.MustFixedColWithTypeCheck[int32](bat.Vecs[0])
			sels := make([]int64, 0, len(ids))
			for pos, id := range ids {
				if id >= 2 && id <= 5 {
					sels = append(sels, int64(pos))
				}
			}
			require.NoError(t, bat.Vecs[0].ShrinkByRows(sels, queryMP))
			bat.SetRowCount(len(sels))
			return engine.ReaderFilterResult{Sels: sels}, nil
		}},
	)
	require.NoError(t, err)
	require.Equal(t, 7, preFilterRows)
	require.Equal(t, 2, output.RowCount())
	require.Equal(t, []int32{2, 5}, vector.MustFixedColWithTypeCheck[int32](output.Vecs[0]))
	require.Zero(t, output.Vecs[1].Length(), "only distances, not embeddings, should escape storage Top-K")
	require.Equal(t, "payload-2", output.Vecs[2].GetStringAt(0))
	require.Equal(t, "payload-5", output.Vecs[2].GetStringAt(1))
	require.Equal(t, []float64{1, 4}, vector.MustFixedColWithTypeCheck[float64](output.Vecs[3]))

	// A storage predicate (the centroid-prefix lookup for IVFFLAT) supplies
	// physical block rows before the residual INCLUDE filter. This exercises
	// the fused filter-column/vector-column ObjectIO read.
	output.CleanOnlyData()
	top = &objectio.IndexReaderTopOp{
		ColPos: 1, Limit: 2, Typ: types.T_array_float32,
		NumVec: types.ArrayToBytes([]float32{0, 0}), MetricType: metric.Metric_L2sqDistance,
	}
	preFilterRows = 0
	err = blockDataReadWithFilter(
		ctx, &info, nil,
		[]uint16{0, 1, 2}, colTypes, -1, types.TS{},
		rowsMask(t, []int64{1, 2, 4, 5, 7}, int(info.MetaLocation().Rows())), fileservice.Policy(0), output,
		cacheBat, queryMP, fs, []int{0},
		&engine.ReaderFilterRequest{Apply: func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
			ids := vector.MustFixedColWithTypeCheck[int32](bat.Vecs[0])
			sels := make([]int64, 0, len(ids))
			for pos, id := range ids {
				if id >= 2 && id <= 5 {
					sels = append(sels, int64(pos))
				}
			}
			require.NoError(t, bat.Vecs[0].ShrinkByRows(sels, queryMP))
			bat.SetRowCount(len(sels))
			return engine.ReaderFilterResult{Sels: sels}, nil
		}},
		top, &preFilterRows,
	)
	require.NoError(t, err)
	require.Equal(t, 5, preFilterRows)
	require.Equal(t, 2, output.RowCount())
	require.Equal(t, []int32{2, 5}, vector.MustFixedColWithTypeCheck[int32](output.Vecs[0]))
	require.Zero(t, output.Vecs[1].Length())
	require.Equal(t, "payload-2", output.Vecs[2].GetStringAt(0))
	require.Equal(t, "payload-5", output.Vecs[2].GetStringAt(1))
	require.Equal(t, []float64{1, 4}, vector.MustFixedColWithTypeCheck[float64](output.Vecs[3]))

	// Keep storage-selected rows non-empty while the residual predicate rejects
	// all of them. The fused read must distinguish an empty result from nil,
	// which means "score every storage-selected row" to TopNVector.
	output.CleanOnlyData()
	top = &objectio.IndexReaderTopOp{
		ColPos: 1, Limit: 2, Typ: types.T_array_float32,
		NumVec: types.ArrayToBytes([]float32{0, 0}), MetricType: metric.Metric_L2sqDistance,
	}
	preFilterRows = 0
	err = blockDataReadWithFilter(
		ctx, &info, nil,
		[]uint16{0, 1, 2}, colTypes, -1, types.TS{},
		rowsMask(t, []int64{1, 2, 4, 5, 7}, int(info.MetaLocation().Rows())), fileservice.Policy(0), output,
		cacheBat, queryMP, fs, []int{0},
		&engine.ReaderFilterRequest{Apply: func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
			bat.Vecs[0].CleanOnlyData()
			bat.SetRowCount(0)
			return engine.ReaderFilterResult{Sels: []int64{}}, nil
		}},
		top, &preFilterRows,
	)
	require.NoError(t, err)
	require.Equal(t, 5, preFilterRows)
	require.True(t, output.IsEmpty())
	for _, vec := range output.Vecs {
		require.Zero(t, vec.Length())
	}

	output.CleanOnlyData()
	top = &objectio.IndexReaderTopOp{
		ColPos: 1, Limit: 2, Typ: types.T_array_float32,
		NumVec: types.ArrayToBytes([]float32{0, 0}), MetricType: metric.Metric_L2sqDistance,
	}
	preFilterRows, err = BlockDataReadWithFilter(
		ctx, &info, &blockReadTestDataSource{deleted: []uint64{3}},
		[]uint16{0, 1, 2}, colTypes, -1, timestamp.Timestamp{}, nil, nil,
		objectio.BlockReadFilter{}, top, fileservice.Policy(0), "filtered-topk-empty-test",
		output, cacheBat, queryMP, fs, []int{0},
		&engine.ReaderFilterRequest{Apply: func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
			bat.Vecs[0].CleanOnlyData()
			bat.SetRowCount(0)
			return engine.ReaderFilterResult{}, nil
		}},
	)
	require.NoError(t, err)
	require.Equal(t, 7, preFilterRows)
	require.True(t, output.IsEmpty())
	for _, vec := range output.Vecs {
		require.Zero(t, vec.Length())
	}

	var mask bitmap.Bitmap
	for _, tc := range []struct {
		name        string
		deleted     []uint64
		storageRows []int64
		filterSels  []int64 // nil means All; a non-nil empty slice rejects every row.
		noTopK      bool
		noWinners   bool
		wantPre     int
		wantIDs     []int32
		wantDists   []float64
	}{
		{name: "all_no_deletes", wantPre: 8, wantIDs: []int32{2, 3}, wantDists: []float64{1, 0}},
		{name: "all_no_winners", noWinners: true, wantPre: 8},
		{name: "all_delete_before_winners", deleted: []uint64{1}, wantPre: 7, wantIDs: []int32{2, 3}, wantDists: []float64{1, 0}},
		{name: "explicit_identity", filterSels: []int64{0, 1, 2, 3, 4, 5, 6, 7}, wantPre: 8, wantIDs: []int32{2, 3}, wantDists: []float64{1, 0}},
		{name: "all_storage_selection", storageRows: []int64{1, 2, 4, 5, 7}, wantPre: 5, wantIDs: []int32{2, 5}, wantDists: []float64{1, 4}},
		// The residual keeps storage rows 2 and 5 (positions 1 and 3 of the
		// selection); their positions map back through the selection.
		{name: "storage_selection_residual", storageRows: []int64{1, 2, 4, 5, 7}, filterSels: []int64{1, 3}, wantPre: 5, wantIDs: []int32{2, 5}, wantDists: []float64{1, 4}},
		{name: "empty_residual", filterSels: []int64{}, wantPre: 8},
		{name: "empty_storage_selection", storageRows: []int64{}},
		{name: "only_null_vector", filterSels: []int64{0}, wantPre: 8},
		{name: "all_without_topk", noTopK: true, wantPre: 8, wantIDs: []int32{0, 1, 2, 3, 4, 5, 6, 7}},
	} {
		// Each case runs with the residual reporting its kept rows as a list
		// and as a mask.
		for _, asMask := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/mask=%t", tc.name, asMask), func(t *testing.T) {
				output.CleanOnlyData()
				defer output.CleanOnlyData()
				var top *objectio.IndexReaderTopOp
				if !tc.noTopK {
					top = &objectio.IndexReaderTopOp{
						ColPos: 1, Limit: 2, Typ: types.T_array_float32,
						NumVec: types.ArrayToBytes([]float32{0, 0}), MetricType: metric.Metric_L2sqDistance,
					}
					if tc.noWinners {
						top.UpperBoundType = plan.BoundType_EXCLUSIVE
						top.UpperBound = 0
					}
				}
				filter := func(bat *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
					require.Equal(t, []int{0}, loaded)
					require.Zero(t, bat.Vecs[1].Length())
					require.Zero(t, bat.Vecs[2].Length())
					if tc.filterSels == nil {
						return engine.ReaderFilterResult{All: true}, nil
					}
					inputRows := bat.RowCount()
					require.NoError(t, bat.Vecs[0].ShrinkByRows(tc.filterSels, queryMP))
					bat.SetRowCount(len(tc.filterSels))
					if asMask {
						require.NoError(t, mask.InitWithRows(int64(inputRows), tc.filterSels, queryMP))
						return engine.ReaderFilterResult{Mask: &mask}, nil
					}
					return engine.ReaderFilterResult{Sels: tc.filterSels}, nil
				}
				var preRows int
				var readErr error
				if tc.storageRows != nil {
					readErr = blockDataReadWithFilter(
						ctx, &info, nil, []uint16{0, 1, 2}, colTypes, -1, types.TS{},
						rowsMask(t, tc.storageRows, int(info.MetaLocation().Rows())), fileservice.Policy(0), output, cacheBat, queryMP, fs,
						[]int{0}, &engine.ReaderFilterRequest{Apply: filter}, top, &preRows,
					)
				} else {
					preRows, readErr = BlockDataReadWithFilter(
						ctx, &info, &blockReadTestDataSource{deleted: tc.deleted},
						[]uint16{0, 1, 2}, colTypes, -1, timestamp.Timestamp{}, nil, nil,
						objectio.BlockReadFilter{}, top, fileservice.Policy(0), "filtered-topk-test",
						output, cacheBat, queryMP, fs, []int{0}, &engine.ReaderFilterRequest{Apply: filter},
					)
				}
				require.NoError(t, readErr)
				require.Equal(t, tc.wantPre, preRows)
				require.Equal(t, len(tc.wantIDs), output.RowCount())
				if len(tc.wantIDs) == 0 {
					for _, vec := range output.Vecs {
						require.Zero(t, vec.Length())
					}
					return
				}
				require.Equal(t, tc.wantIDs, vector.MustFixedColWithTypeCheck[int32](output.Vecs[0]))
				for pos, id := range tc.wantIDs {
					require.Equal(t, "payload-"+string(rune('0'+id)), output.Vecs[2].GetStringAt(pos))
				}
				if tc.noTopK {
					require.Equal(t, len(tc.wantIDs), output.Vecs[1].Length())
					require.True(t, output.Vecs[1].IsNull(0))
				} else {
					require.Zero(t, output.Vecs[1].Length(), "Top-K must not materialize embeddings")
					require.Equal(t, tc.wantDists, vector.MustFixedColWithTypeCheck[float64](output.Vecs[3]))
				}
			})
		}
	}

	mask.Free()
	freeTestBatchWithOwnPools(output)
	require.Zero(t, queryMP.CurrNB())
}

func TestPositionsOfSelectedRows(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		selected, subset, want []int64
		wantError              bool
	}{
		{name: "implicit_identity", subset: []int64{3, 5}, want: []int64{3, 5}},
		{name: "implicit_identity_empty"},
		{name: "explicit_empty", selected: []int64{}, want: []int64{}},
		{name: "nonidentity", selected: []int64{1, 3, 5}, subset: []int64{3, 5}, want: []int64{1, 2}},
		{name: "missing_from_empty", selected: []int64{}, subset: []int64{3}, wantError: true},
		{name: "missing_from_subset", selected: []int64{1, 5}, subset: []int64{3}, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			positions, err := positionsOfSelectedRows(rowsMask(t, tc.selected, 8), tc.subset)
			if tc.wantError {
				require.ErrorContains(t, err, "not present in the filtered row set")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, positions)
			if tc.selected == nil && len(tc.subset) > 0 {
				require.Same(t, &tc.subset[0], &positions[0], "implicit identity must not allocate a row map")
			}
		})
	}
}

func TestBlockDataReadInnerAppendableVisibility(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	writeMP := mpool.MustNewZero()

	input := batch.NewWithSize(2)
	input.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), writeMP)
	input.Vecs[1] = vector.NewVec(objectio.TSType, writeMP)
	for i, physical := range []int64{2, 4, 6, 8, 10} {
		require.NoError(t, vector.AppendBytes(input.Vecs[0], []byte{byte('k'), byte('0' + i)}, false, writeMP))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], types.BuildTS(physical, 0), false, writeMP))
	}
	input.SetRowCount(5)
	writer := ioutil.ConstructWriter(
		0,
		[]uint16{0, objectio.SEQNUM_COMMITTS},
		-1,
		false,
		false,
		fs,
	)
	writer.SetAppendable()
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats(objectio.WithAppendable())
	info := stats.ConstructBlockInfo(0)
	require.True(t, info.IsAppendable())
	input.Clean(writeMP)
	require.Zero(t, writeMP.CurrNB())
	mpool.DeleteMPool(writeMP)

	queryMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(queryMP)
	cacheBat := batch.NewWithVectors(3)
	search := objectio.NewReadFilterSearch(types.T_varchar, [][]byte{[]byte("k2")})
	matched, usable, _, err := ioutil.LoadColumnDataBySearchAndCheckTS(
		ctx,
		0,
		types.T_varchar.ToType(),
		fs,
		info.MetaLocation(),
		search,
		false,
		objectio.SEQNUM_COMMITTS,
		types.BuildTS(5, 0),
		types.BuildTS(7, 0),
		queryMP,
		fileservice.Policy(0),
	)
	require.NoError(t, err)
	require.True(t, usable)
	require.True(t, matched)

	observed := &filterPolicyFS{FileService: fs}
	filterPolicy := fileservice.Policy(fileservice.SkipFullFilePreloads | fileservice.SkipDiskCacheWrites)
	pointSearch := objectio.NewReadFilterSearch(types.T_varchar, [][]byte{
		[]byte("k1"), []byte("k2"), []byte("k3"),
	})
	var sels bitmap.Bitmap
	err = ReadDataByFilter(
		ctx,
		"test",
		&info,
		&blockReadTestDataSource{deleted: []uint64{1}},
		[]uint16{0},
		[]types.Type{types.T_varchar.ToType()},
		types.BuildTS(7, 0),
		nil,
		pointSearch,
		false,
		cacheBat,
		&sels,
		queryMP,
		observed,
		nil,
		filterPolicy,
	)

	require.Contains(t, observed.policies, filterPolicy)
	observed.policies = nil
	require.NoError(t, err)
	require.Equal(t, []int64{2}, maskRows(&sels))

	persistedInfo := info
	persistedInfo.ObjectFlags &^= objectio.ObjectFlag_Appendable
	prefixStats := new(objectio.IndexReaderTopStats)
	var prefixSels bitmap.Bitmap
	err = ReadDataByFilter(
		ctx,
		"test",
		&persistedInfo,
		&blockReadTestDataSource{deleted: []uint64{1}},
		[]uint16{0},
		[]types.Type{types.T_varchar.ToType()},
		types.BuildTS(7, 0),
		nil,
		objectio.NewReadFilterPrefixSearch(types.T_varchar, [][]byte{[]byte("k")}),
		false,
		cacheBat,
		&prefixSels,
		queryMP,
		observed,
		prefixStats,
		filterPolicy,
	)

	require.Contains(t, observed.policies, filterPolicy)
	observed.policies = nil
	require.NoError(t, err)
	require.Equal(t, []int64{0, 2, 3, 4}, maskRows(&prefixSels))
	prefixSels.Free()
	require.Equal(t, uint64(5), prefixStats.StorageFilterInputRows)
	require.Equal(t, uint64(4), prefixStats.StorageFilterOutputRows)

	noMatchStats := new(objectio.IndexReaderTopStats)
	var noMatchSels bitmap.Bitmap
	err = ReadDataByFilter(
		ctx,
		"test",
		&persistedInfo,
		&blockReadTestDataSource{},
		[]uint16{0},
		[]types.Type{types.T_varchar.ToType()},
		types.BuildTS(7, 0),
		nil,
		objectio.NewReadFilterPrefixSearch(types.T_varchar, [][]byte{[]byte("missing")}),
		false,
		cacheBat,
		&noMatchSels,
		queryMP,
		observed,
		noMatchStats,
		filterPolicy,
	)

	require.Contains(t, observed.policies, filterPolicy)
	observed.policies = nil
	require.NoError(t, err)
	require.True(t, noMatchSels.IsEmpty())
	noMatchSels.Free()
	require.Equal(t, uint64(5), noMatchStats.StorageFilterInputRows)
	require.Zero(t, noMatchStats.StorageFilterOutputRows)

	topStats := new(objectio.IndexReaderTopStats)
	var statsSels bitmap.Bitmap
	err = ReadDataByFilter(
		ctx,
		"test",
		&info,
		&blockReadTestDataSource{},
		[]uint16{0},
		[]types.Type{types.T_varchar.ToType()},
		types.BuildTS(7, 0),
		func(vectors []*vector.Vector, out *bitmap.Bitmap) {
			require.Equal(t, 5, vectors[0].Length())
			setRows(out, 0, 2)
		},
		nil,
		false,
		cacheBat,
		&statsSels,
		queryMP,
		observed,
		topStats,
		filterPolicy,
	)

	require.Contains(t, observed.policies, filterPolicy)
	observed.policies = nil
	require.NoError(t, err)
	require.Equal(t, []int64{0, 2}, maskRows(&statsSels))
	statsSels.Free()
	require.Equal(t, uint64(5), topStats.StorageFilterInputRows)
	require.Equal(t, uint64(2), topStats.StorageFilterOutputRows)
	selected := batch.NewWithSize(2)
	selected.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), queryMP)
	selected.Vecs[1] = vector.NewVec(objectio.RowidType, queryMP)
	require.NoError(t, BlockDataReadInner(
		ctx,
		&info,
		&blockReadTestDataSource{},
		[]uint16{0, objectio.SEQNUM_ROWID},
		[]types.Type{types.T_varchar.ToType(), objectio.RowidType},
		1,
		types.BuildTS(7, 0),
		&sels,
		nil,
		fileservice.Policy(0),
		selected,
		cacheBat,
		queryMP,
		fs,
	))
	require.Equal(t, "k2", selected.Vecs[0].GetStringAt(0))
	selectedRowid := vector.GetFixedAtNoTypeCheck[types.Rowid](selected.Vecs[1], 0)
	require.Equal(
		t,
		uint32(2),
		selectedRowid.GetRowOffset(),
	)
	selected.Clean(queryMP)
	sels.Free()

	output := batch.NewWithSize(2)
	output.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), queryMP)
	output.Vecs[1] = vector.NewVec(objectio.RowidType, queryMP)
	require.NoError(t, BlockDataReadInner(
		ctx,
		&info,
		&blockReadTestDataSource{deleted: []uint64{1}},
		[]uint16{0, objectio.SEQNUM_ROWID},
		[]types.Type{types.T_varchar.ToType(), objectio.RowidType},
		1,
		types.BuildTS(7, 0),
		nil,
		nil,
		fileservice.Policy(0),
		output,
		cacheBat,
		queryMP,
		fs,
	))
	require.Equal(t, []string{"k0", "k2"}, []string{output.Vecs[0].GetStringAt(0), output.Vecs[0].GetStringAt(1)})
	rowids := vector.MustFixedColWithTypeCheck[types.Rowid](output.Vecs[1])
	require.Equal(t, uint32(0), rowids[0].GetRowOffset())
	require.Equal(t, uint32(2), rowids[1].GetRowOffset())
	freeTestBatchWithOwnPools(output)

	lateOutput := batch.NewWithSize(2)
	lateOutput.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), queryMP)
	lateOutput.Vecs[1] = vector.NewVec(objectio.RowidType, queryMP)
	_, err = BlockDataReadWithFilter(
		ctx,
		&info,
		&blockReadTestDataSource{deleted: []uint64{1}},
		[]uint16{0, objectio.SEQNUM_ROWID},
		[]types.Type{types.T_varchar.ToType(), objectio.RowidType},
		1,
		timestamp.Timestamp{PhysicalTime: 7},
		nil,
		nil,
		objectio.BlockReadFilter{},
		nil,
		fileservice.Policy(0),
		"appendable-late-read-test",
		lateOutput,
		cacheBat,
		queryMP,
		fs,
		[]int{1},
		&engine.ReaderFilterRequest{Apply: func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
			require.Zero(t, bat.Vecs[0].Length(), "payload must remain deferred")
			visibleRowids := vector.MustFixedColWithTypeCheck[types.Rowid](bat.Vecs[1])
			require.Equal(t, []uint32{0, 2}, []uint32{
				visibleRowids[0].GetRowOffset(),
				visibleRowids[1].GetRowOffset(),
			})
			sels := []int64{1}
			require.NoError(t, bat.Vecs[1].ShrinkByRows(sels, queryMP))
			bat.SetRowCount(1)
			return engine.ReaderFilterResult{Sels: sels}, nil
		}},
	)
	require.NoError(t, err)
	require.Equal(t, "k2", lateOutput.Vecs[0].GetStringAt(0))
	lateRowid := vector.GetFixedAtNoTypeCheck[types.Rowid](lateOutput.Vecs[1], 0)
	require.Equal(t, uint32(2), lateRowid.GetRowOffset())
	lateOutput.Clean(queryMP)

	rowidOnly := batch.NewWithSize(1)
	rowidOnly.Vecs[0] = vector.NewVec(objectio.RowidType, queryMP)
	require.NoError(t, BlockDataReadInner(
		ctx,
		&info,
		&blockReadTestDataSource{},
		[]uint16{objectio.SEQNUM_ROWID},
		[]types.Type{objectio.RowidType},
		0,
		types.BuildTS(7, 0),
		nil,
		nil,
		fileservice.Policy(0),
		rowidOnly,
		cacheBat,
		queryMP,
		fs,
	))
	rowids = vector.MustFixedColWithTypeCheck[types.Rowid](rowidOnly.Vecs[0])
	require.Len(t, rowids, 3)
	for i := range rowids {
		require.Equal(t, uint32(i), rowids[i].GetRowOffset())
	}
	rowidOnly.Clean(queryMP)
	require.Zero(t, queryMP.CurrNB())
}

func TestBlockDataReadBackupCombinesAbortAndTombstoneMasks(t *testing.T) {
	for _, test := range []struct {
		name     string
		seqnums  []uint16
		commitTS []types.TS
		aborts   []bool
	}{
		{
			name:     "v11-abort-column",
			seqnums:  []uint16{0, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
			commitTS: []types.TS{types.BuildTS(1, 0), types.BuildTS(1, 0), types.BuildTS(1, 0), types.BuildTS(1, 0)},
			aborts:   []bool{false, true, false, false},
		},
		{
			name:     "v9-uncommitted-sentinel",
			seqnums:  []uint16{0, objectio.SEQNUM_COMMITTS},
			commitTS: []types.TS{types.BuildTS(1, 0), txnif.UncommitTS, types.BuildTS(1, 0), types.BuildTS(1, 0)},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			fs := testutil.NewSharedFS()
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)

			input := batch.NewWithSize(len(test.seqnums))
			input.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
			input.Vecs[1] = vector.NewVec(objectio.TSType, mp)
			if len(test.aborts) > 0 {
				input.Vecs[2] = vector.NewVec(types.T_bool.ToType(), mp)
			}
			for row := range 4 {
				require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(row), false, mp))
				require.NoError(t, vector.AppendFixed(input.Vecs[1], test.commitTS[row], false, mp))
				if len(test.aborts) > 0 {
					require.NoError(t, vector.AppendFixed(input.Vecs[2], test.aborts[row], false, mp))
				}
			}
			input.SetRowCount(4)
			writer := ioutil.ConstructWriter(0, test.seqnums, -1, false, false, fs)
			writer.SetAppendable()
			_, err := writer.WriteBatch(input)
			require.NoError(t, err)
			_, _, err = writer.Sync(ctx)
			require.NoError(t, err)
			stats := writer.GetObjectStats(objectio.WithAppendable())
			info := stats.ConstructBlockInfo(0)
			input.Clean(mp)

			for _, idxes := range [][]uint16{nil, {0}} {
				for _, cutoff := range []types.TS{types.BuildTS(2, 0), {}} {
					loaded, _, err := BlockDataReadBackup(
						ctx,
						&info,
						&blockReadTestDataSource{deleted: []uint64{2}},
						idxes,
						cutoff,
						fs,
						engine.DebugAllocator,
					)
					require.NoError(t, err)
					if len(idxes) > 0 {
						require.Len(t, loaded.Vecs, len(idxes))
					}
					require.Equal(t, []int32{0, 3}, vector.MustFixedColWithTypeCheck[int32](loaded.Vecs[0]))
					loaded.Clean(engine.DebugAllocator)
				}
			}
		})
	}
}

func TestFillOutputBatchBySelectedRows(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	// Test case 1: Basic case without phyAddr and without orderByLimit
	t.Run("basic_no_phyaddr_no_orderbylimit", func(t *testing.T) {
		vec0 := vector.NewVec(types.T_int32.ToType(), mp)
		vec1 := vector.NewVec(types.T_varchar.ToType(), mp)

		for i := 0; i < 10; i++ {
			vector.AppendFixed(vec0, int32(i), false, mp)
			vector.AppendBytes(vec1, []byte("test"), false, mp)
		}

		cacheBat := batch.NewWithSize(2)
		cacheBat.Vecs[0] = vec0
		cacheBat.Vecs[1] = vec1

		outputBat := batch.NewWithSize(2)
		outputBat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		outputBat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)

		selectRows := []int64{1, 3, 5}
		columns := []uint16{0, 1}
		info := &objectio.BlockInfo{}

		err := fillOutputBatchBySelectedRows(
			info, columns, -1, outputBat, cacheBat, rowsMask(t, selectRows, 10), nil, nil, mp,
		)

		require.NoError(t, err)
		require.Equal(t, 3, outputBat.Vecs[0].Length())
		require.Equal(t, 3, outputBat.Vecs[1].Length())
	})

	// Test case 2: With orderByLimit (distVec needs to be appended)
	t.Run("with_orderbylimit", func(t *testing.T) {
		vec0 := vector.NewVec(types.T_int32.ToType(), mp)
		vec1 := vector.NewVec(types.T_array_float32.ToType(), mp)

		for i := 0; i < 10; i++ {
			vector.AppendFixed(vec0, int32(i), false, mp)
			vector.AppendBytes(vec1, types.ArrayToBytes[float32]([]float32{0.1, 0.2}), false, mp)
		}

		cacheBat := batch.NewWithSize(2)
		cacheBat.Vecs[0] = vec0
		cacheBat.Vecs[1] = vec1

		outputBat := batch.NewWithSize(2)
		outputBat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		outputBat.Vecs[1] = vector.NewVec(types.T_array_float32.ToType(), mp)

		selectRows := []int64{1, 3}
		columns := []uint16{0, 1}
		dists := []float64{0.5, 0.8}

		orderByLimit := &objectio.IndexReaderTopOp{ColPos: 1, Limit: 2}
		info := &objectio.BlockInfo{}

		err := fillOutputBatchBySelectedRows(
			info, columns, -1, outputBat, cacheBat, rowsMask(t, selectRows, 10), orderByLimit, dists, mp,
		)

		require.NoError(t, err)
		require.Equal(t, 2, outputBat.Vecs[0].Length())
		require.Equal(t, 3, len(outputBat.Vecs))
		require.Equal(t, 2, outputBat.Vecs[2].Length())
	})

	// Test case 3: Empty selectRows with phyAddr column
	t.Run("empty_selectrows_with_phyaddr", func(t *testing.T) {
		vec0 := vector.NewVec(types.T_int32.ToType(), mp)
		for i := 0; i < 10; i++ {
			vector.AppendFixed(vec0, int32(i), false, mp)
		}

		cacheBat := batch.NewWithSize(1)
		cacheBat.Vecs[0] = vec0

		outputBat := batch.NewWithSize(2)
		outputBat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
		outputBat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)

		selectRows := []int64{}
		columns := []uint16{0, 1}
		info := &objectio.BlockInfo{}

		err := fillOutputBatchBySelectedRows(
			info, columns, 0, outputBat, cacheBat, rowsMask(t, selectRows, 10), nil, nil, mp,
		)

		require.NoError(t, err)
		require.Equal(t, 0, outputBat.Vecs[0].Length())
	})

	// Test case 4: With orderByLimit and distVec already exists
	t.Run("with_orderbylimit_distvec_exists", func(t *testing.T) {
		vec0 := vector.NewVec(types.T_int32.ToType(), mp)
		vec1 := vector.NewVec(types.T_array_float32.ToType(), mp)

		for i := 0; i < 10; i++ {
			vector.AppendFixed(vec0, int32(i), false, mp)
			vector.AppendBytes(vec1, types.ArrayToBytes[float32]([]float32{0.1, 0.2}), false, mp)
		}

		cacheBat := batch.NewWithSize(2)
		cacheBat.Vecs[0] = vec0
		cacheBat.Vecs[1] = vec1

		outputBat := batch.NewWithSize(3)
		outputBat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
		outputBat.Vecs[1] = vector.NewVec(types.T_array_float32.ToType(), mp)
		outputBat.Vecs[2] = vector.NewVec(types.T_float64.ToType(), mp)

		selectRows := []int64{1, 3}
		columns := []uint16{0, 1}
		dists := []float64{0.5, 0.8}

		orderByLimit := &objectio.IndexReaderTopOp{ColPos: 1, Limit: 2}
		info := &objectio.BlockInfo{}

		err := fillOutputBatchBySelectedRows(
			info, columns, -1, outputBat, cacheBat, rowsMask(t, selectRows, 10), orderByLimit, dists, mp,
		)

		require.NoError(t, err)
		require.Equal(t, 2, outputBat.Vecs[0].Length())
		require.Equal(t, 3, len(outputBat.Vecs))
		require.Equal(t, 2, outputBat.Vecs[2].Length())
	})

	// Test case 5: With phyAddr column and non-empty selectRows
	t.Run("with_phyaddr_and_selectrows", func(t *testing.T) {
		vec0 := vector.NewVec(types.T_int32.ToType(), mp)
		for i := 0; i < 10; i++ {
			vector.AppendFixed(vec0, int32(i*10), false, mp)
		}

		cacheBat := batch.NewWithSize(1)
		cacheBat.Vecs[0] = vec0

		outputBat := batch.NewWithSize(2)
		outputBat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
		outputBat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)

		selectRows := []int64{2, 5, 7}
		columns := []uint16{0, 1}

		info := &objectio.BlockInfo{}

		err := fillOutputBatchBySelectedRows(
			info, columns, 0, outputBat, cacheBat, rowsMask(t, selectRows, 10), nil, nil, mp,
		)

		require.NoError(t, err)
		require.Equal(t, 3, outputBat.Vecs[0].Length())
		require.Equal(t, 3, outputBat.Vecs[1].Length())
	})
}

func TestHandleOrderByLimitOnSelectRows(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ctx := context.Background()

	vec0 := vector.NewVec(types.T_int32.ToType(), mp)
	vec1 := vector.NewVec(types.T_array_float32.ToType(), mp)

	for i := 0; i < 3; i++ {
		vector.AppendFixed(vec0, int32(i), false, mp)
	}

	vector.AppendBytes(vec1, types.ArrayToBytes[float32]([]float32{1.0, 1.0}), false, mp) // dist: 2
	vector.AppendBytes(vec1, types.ArrayToBytes[float32]([]float32{0.1, 0.2}), false, mp) // dist: 0.05
	vector.AppendBytes(vec1, types.ArrayToBytes[float32]([]float32{0.5, 0.5}), false, mp) // dist: 0.5

	cacheBat := batch.NewWithSize(2)
	cacheBat.Vecs[0] = vec0
	cacheBat.Vecs[1] = vec1

	selectRows := rowsMask(t, []int64{0, 1, 2}, 3)

	orderByLimit := &objectio.IndexReaderTopOp{
		ColPos:     1,
		Limit:      2,
		Typ:        types.T_array_float32,
		NumVec:     types.ArrayToBytes[float32]([]float32{0.0, 0.0}),
		MetricType: metric.Metric_L2Distance,
		DistHeap:   make(objectio.Float64Heap, 0, 2),
	}

	var out bitmap.Bitmap
	defer out.Free()
	resSels, resDists, err := handleOrderByLimitOnSelectRows(ctx, selectRows, orderByLimit, nil, -1, cacheBat, &out, mp)
	require.NoError(t, err)
	require.Equal(t, 2, resSels.Count())
	require.Equal(t, 2, len(resDists))

	// The two closest are index 1 (0.1, 0.2) and index 2 (0.5, 0.5); the
	// winners are a row mask, so they read back in row order.
	require.Equal(t, []int64{1, 2}, maskRows(resSels))
}

// TestTopInputRowsConstruction tests the code section at lines 674-684
// This tests the construction of topInputRows by filtering out deleted rows
func TestBuildTopInputRows(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	defer func() { require.Zero(t, mp.CurrNB()) }()
	// build returns the live rows as a bitmap, or nil for every row.
	build := func(t *testing.T, length int, mask objectio.Bitmap) *bitmap.Bitmap {
		out := new(bitmap.Bitmap)
		t.Cleanup(out.Free)
		rows, err := buildTopInputRows(length, mask, out, mp)
		require.NoError(t, err)
		return rows
	}
	// empty deleteMask returns nil
	t.Run("empty_mask", func(t *testing.T) {
		mask := objectio.GetReusableBitmap()
		defer mask.Release()
		require.Nil(t, build(t, 100, mask))
	})

	// all rows deleted returns empty slice
	t.Run("all_deleted", func(t *testing.T) {
		mask := objectio.GetReusableBitmap()
		defer mask.Release()
		for i := 0; i < 10; i++ {
			mask.Add(uint64(i))
		}
		rows := build(t, 10, mask)
		require.NotNil(t, rows)
		require.True(t, rows.IsEmpty())
		require.Equal(t, int64(10), rows.Len())
	})

	// some rows deleted
	t.Run("some_deleted", func(t *testing.T) {
		mask := objectio.GetReusableBitmap()
		defer mask.Release()
		mask.Add(1)
		mask.Add(3)
		mask.Add(5)
		mask.Add(7)
		rows := build(t, 10, mask)
		require.Equal(t, []int64{0, 2, 4, 6, 8, 9}, maskRows(rows))
		require.Equal(t, 6, rows.Count())
	})

	// capHint clamped to 0 when all deleted
	t.Run("caphint_clamped", func(t *testing.T) {
		mask := objectio.GetReusableBitmap()
		defer mask.Release()
		for i := 0; i < 5; i++ {
			mask.Add(uint64(i))
		}
		rows := build(t, 5, mask)
		require.NotNil(t, rows)
		require.True(t, rows.IsEmpty())
	})

	// single row not deleted -> empty mask -> nil
	t.Run("single_row_no_delete", func(t *testing.T) {
		mask := objectio.GetReusableBitmap()
		defer mask.Release()
		require.Nil(t, build(t, 1, mask))
	})

	// single row deleted
	t.Run("single_row_deleted", func(t *testing.T) {
		mask := objectio.GetReusableBitmap()
		defer mask.Release()
		mask.Add(0)
		rows := build(t, 1, mask)
		require.NotNil(t, rows)
		require.True(t, rows.IsEmpty())
	})

	// large sparse deletes
	t.Run("large_sparse", func(t *testing.T) {
		mask := objectio.GetReusableBitmap()
		defer mask.Release()
		for i := 0; i < 1000; i += 10 {
			mask.Add(uint64(i))
		}
		rows := maskRows(build(t, 1000, mask))
		require.Equal(t, 900, len(rows))
		for _, r := range rows {
			require.False(t, mask.Contains(uint64(r)))
		}
	})

	// deletes at start
	t.Run("deletes_at_start", func(t *testing.T) {
		mask := objectio.GetReusableBitmap()
		defer mask.Release()
		for i := 0; i < 5; i++ {
			mask.Add(uint64(i))
		}
		rows := maskRows(build(t, 20, mask))
		require.Equal(t, 15, len(rows))
		require.Equal(t, int64(5), rows[0])
	})

	// deletes at end
	t.Run("deletes_at_end", func(t *testing.T) {
		mask := objectio.GetReusableBitmap()
		defer mask.Release()
		for i := 15; i < 20; i++ {
			mask.Add(uint64(i))
		}
		rows := maskRows(build(t, 20, mask))
		require.Equal(t, 15, len(rows))
		require.Equal(t, int64(14), rows[14])
	})

	// alternating deletes
	t.Run("alternating", func(t *testing.T) {
		mask := objectio.GetReusableBitmap()
		defer mask.Release()
		for i := 0; i < 20; i += 2 {
			mask.Add(uint64(i))
		}
		rows := maskRows(build(t, 20, mask))
		require.Equal(t, 10, len(rows))
		for _, r := range rows {
			require.Equal(t, int64(1), r%2)
		}
	})

	// length 0
	t.Run("zero_length", func(t *testing.T) {
		mask := objectio.GetReusableBitmap()
		defer mask.Release()
		mask.Add(0)
		require.Nil(t, build(t, 0, mask))
	})
}

func TestShouldFallbackOrderedLimitToFullBlockRead(t *testing.T) {
	sortedInfo := &objectio.BlockInfo{ObjectFlags: objectio.ObjectFlag_Sorted}
	unsortedInfo := &objectio.BlockInfo{}

	require.False(t, shouldFallbackOrderedLimitToFullBlockRead(nil, sortedInfo))
	require.False(t, shouldFallbackOrderedLimitToFullBlockRead(
		&objectio.IndexReaderTopOp{Limit: 2},
		unsortedInfo,
	))
	require.False(t, shouldFallbackOrderedLimitToFullBlockRead(
		&objectio.IndexReaderTopOp{Limit: 2, OrderedLimit: true},
		sortedInfo,
	))
	require.True(t, shouldFallbackOrderedLimitToFullBlockRead(
		&objectio.IndexReaderTopOp{Limit: 2, OrderedLimit: true},
		unsortedInfo,
	))
	require.True(t, shouldFallbackOrderedLimitToFullBlockRead(
		&objectio.IndexReaderTopOp{Limit: 2, OrderedLimit: true},
		nil,
	))
}

// TestHandleOrderByLimitAllNullVectors verifies that HandleOrderByLimitOnIVFFlatIndex
// returns empty sels/dists when all vector rows are NULL.
// This is the root cause of the IVF-Flat entries table panic: when the InMem
// path gets all-NULL vectors, empty sels caused Shuffle to be a no-op, leaving
// the batch with a stale row count while the distance vector had 0 elements.
func TestHandleOrderByLimitAllNullVectors(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ctx := context.Background()

	// Create a vector column where ALL rows are NULL.
	vecCol := vector.NewVec(types.T_array_float32.ToType(), mp)
	for i := 0; i < 5; i++ {
		vector.AppendBytes(vecCol, nil, true, mp) // null = true
	}

	orderByLimit := &objectio.IndexReaderTopOp{
		ColPos:     0,
		Limit:      2,
		Typ:        types.T_array_float32,
		NumVec:     types.ArrayToBytes[float32]([]float32{0.0, 0.0}),
		MetricType: metric.Metric_L2Distance,
	}

	sels, dists, err := HandleOrderByLimitOnIVFFlatIndex(ctx, nil, vecCol, orderByLimit)
	require.NoError(t, err)
	require.Empty(t, sels, "sels should be empty when all vectors are NULL")
	require.Empty(t, dists, "dists should be empty when all vectors are NULL")

	// Verify that Shuffle with empty sels is a no-op (the bug scenario).
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
	for i := 0; i < 5; i++ {
		vector.AppendFixed(bat.Vecs[0], int32(i), false, mp)
	}
	bat.SetRowCount(5)

	// Shuffle with empty sels does nothing — batch retains row count.
	err = bat.Permute(sels, mp)
	require.NoError(t, err)
	require.Equal(t, 5, bat.RowCount(), "Shuffle with empty sels should NOT reset row count")

	// The fix: caller must explicitly set row count to 0 when sels is empty.
	if len(sels) == 0 {
		bat.SetRowCount(0)
	}
	require.Equal(t, 0, bat.RowCount())
}

func TestHandleOrderByLimitOnSelectRowsRejectsOverflowLimit(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	vec := vector.NewVec(types.T_array_float32.ToType(), mp)
	vector.AppendBytes(vec, types.ArrayToBytes[float32]([]float32{0.1, 0.2}), false, mp)

	cacheBat := batch.NewWithSize(1)
	cacheBat.Vecs[0] = vec

	orderByLimit := &objectio.IndexReaderTopOp{
		ColPos:     0,
		Limit:      ^uint64(0),
		Typ:        types.T_array_float32,
		NumVec:     types.ArrayToBytes[float32]([]float32{0.0, 0.0}),
		MetricType: metric.Metric_L2Distance,
	}

	var out bitmap.Bitmap
	defer out.Free()
	_, _, err := handleOrderByLimitOnSelectRows(context.Background(), rowsMask(t, []int64{0}, 1), orderByLimit, nil, -1, cacheBat, &out, mp)
	require.Error(t, err)
	require.Contains(t, err.Error(), "overflows int")
}

func TestHandleOrderByLimitOnSelectRowsForOrderedLimit(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	selectRows := rowsMask(t, []int64{2, 4, 6, 8}, 10)
	info := &objectio.BlockInfo{ObjectFlags: objectio.ObjectFlag_Sorted}

	var descOut, ascOut bitmap.Bitmap
	descLimit := &objectio.IndexReaderTopOp{Limit: 2, OrderedLimit: true, Desc: true}
	descRows, descDists, err := handleOrderByLimitOnSelectRows(ctx, selectRows, descLimit, info, -1, nil, &descOut, mp)
	require.NoError(t, err)
	require.Nil(t, descDists)
	require.Equal(t, []int64{6, 8}, maskRows(descRows))

	ascLimit := &objectio.IndexReaderTopOp{Limit: 2, OrderedLimit: true}
	ascRows, ascDists, err := handleOrderByLimitOnSelectRows(ctx, selectRows, ascLimit, info, -1, nil, &ascOut, mp)
	require.NoError(t, err)
	require.Nil(t, ascDists)
	require.Equal(t, []int64{2, 4}, maskRows(ascRows))
	require.Equal(t, []int64{2, 4, 6, 8}, maskRows(selectRows), "the storage selection is not modified")
	descOut.Free()
	ascOut.Free()
	require.Zero(t, mp.CurrNB())
}

func TestHandleOrderByLimitOnLiveRowsForOrderedLimit(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	vec0 := vector.NewVec(types.T_int32.ToType(), mp)
	for i := 0; i < 6; i++ {
		vector.AppendFixed(vec0, int32(i), false, mp)
	}
	cacheBat := batch.NewWithSize(1)
	cacheBat.Vecs[0] = vec0
	var out bitmap.Bitmap
	defer out.Free()

	descLimit := &objectio.IndexReaderTopOp{
		Typ:          types.T_int32,
		ColPos:       0,
		Limit:        2,
		OrderedLimit: true,
		Desc:         true,
	}
	info := &objectio.BlockInfo{ObjectFlags: objectio.ObjectFlag_Sorted}

	rows, dists, err := handleOrderByLimitOnLiveRows(context.Background(), descLimit, info, -1, objectio.Bitmap{}, cacheBat, &out, mp)
	require.NoError(t, err)
	require.Nil(t, dists)
	require.Equal(t, []int64{4, 5}, maskRows(rows))

	ascLimit := &objectio.IndexReaderTopOp{
		Typ:          types.T_int32,
		ColPos:       0,
		Limit:        2,
		OrderedLimit: true,
	}
	rows, dists, err = handleOrderByLimitOnLiveRows(context.Background(), ascLimit, info, -1, objectio.Bitmap{}, cacheBat, &out, mp)
	require.NoError(t, err)
	require.Nil(t, dists)
	require.Equal(t, []int64{0, 1}, maskRows(rows))

	deleteMask := objectio.GetReusableBitmap()
	defer deleteMask.Release()
	deleteMask.Add(4)
	rows, dists, err = handleOrderByLimitOnLiveRows(context.Background(), descLimit, info, -1, deleteMask, cacheBat, &out, mp)
	require.NoError(t, err)
	require.Nil(t, dists)
	require.Equal(t, []int64{3, 5}, maskRows(rows))

	deleteMask.Add(0)
	rows, dists, err = handleOrderByLimitOnLiveRows(context.Background(), ascLimit, info, -1, deleteMask, cacheBat, &out, mp)
	require.NoError(t, err)
	require.Nil(t, dists)
	require.Equal(t, []int64{1, 2}, maskRows(rows))

	unsortedInfo := &objectio.BlockInfo{}
	rows, dists, err = handleOrderByLimitOnLiveRows(context.Background(), ascLimit, unsortedInfo, -1, deleteMask, cacheBat, &out, mp)
	require.NoError(t, err)
	require.Nil(t, dists)
	require.Equal(t, []int64{1, 2, 3, 5}, maskRows(rows))
}

// TestHandleOrderByLimitOnSelectRows_Narrow exercises the narrow (bf16/f16/int8)
// branch of the optimized vector top-k scan (the merged distOf path). Same data
// in each type: rows [10,10],[1,2],[5,5] vs query [0,0] -> dists 200,5,50, so the
// top-2 are row 1 then row 2.
func TestHandleOrderByLimitOnSelectRows_Narrow(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ctx := context.Background()

	cases := []struct {
		name string
		oid  types.T
		rows [][]byte
		num  []byte
	}{
		{"int8", types.T_array_int8, [][]byte{
			types.ArrayToBytes([]int8{10, 10}),
			types.ArrayToBytes([]int8{1, 2}),
			types.ArrayToBytes([]int8{5, 5}),
		}, types.ArrayToBytes([]int8{0, 0})},
		{"bf16", types.T_array_bf16, [][]byte{
			types.ArrayToBytes(types.Float32ToBF16Slice([]float32{10, 10})),
			types.ArrayToBytes(types.Float32ToBF16Slice([]float32{1, 2})),
			types.ArrayToBytes(types.Float32ToBF16Slice([]float32{5, 5})),
		}, types.ArrayToBytes(types.Float32ToBF16Slice([]float32{0, 0}))},
		{"f16", types.T_array_float16, [][]byte{
			types.ArrayToBytes(types.Float32ToFloat16Slice([]float32{10, 10})),
			types.ArrayToBytes(types.Float32ToFloat16Slice([]float32{1, 2})),
			types.ArrayToBytes(types.Float32ToFloat16Slice([]float32{5, 5})),
		}, types.ArrayToBytes(types.Float32ToFloat16Slice([]float32{0, 0}))},
	}

	for _, c := range cases {
		vec0 := vector.NewVec(types.T_int32.ToType(), mp)
		vec1 := vector.NewVec(c.oid.ToType(), mp)
		for i := 0; i < 3; i++ {
			vector.AppendFixed(vec0, int32(i), false, mp)
		}
		for _, b := range c.rows {
			vector.AppendBytes(vec1, b, false, mp)
		}
		cacheBat := batch.NewWithSize(2)
		cacheBat.Vecs[0] = vec0
		cacheBat.Vecs[1] = vec1

		orderByLimit := &objectio.IndexReaderTopOp{
			ColPos:     1,
			Limit:      2,
			Typ:        c.oid,
			NumVec:     c.num,
			MetricType: metric.Metric_L2Distance,
			DistHeap:   make(objectio.Float64Heap, 0, 2),
		}
		var out bitmap.Bitmap
		resSels, resDists, err := handleOrderByLimitOnSelectRows(ctx, rowsMask(t, []int64{0, 1, 2}, 3), orderByLimit, nil, -1, cacheBat, &out, mp)
		require.NoErrorf(t, err, c.name)
		require.Lenf(t, resDists, 2, c.name)
		// The two closest rows, 1 then 2, read back from the mask in row order.
		require.Equalf(t, []int64{1, 2}, maskRows(resSels), "%s winners", c.name)
		out.Free()
	}
}

type filterPolicyFS struct {
	fileservice.FileService
	policies []fileservice.Policy
}

func (fs *filterPolicyFS) Read(ctx context.Context, v *fileservice.IOVector) error {
	fs.policies = append(fs.policies, v.Policy)
	return fs.FileService.Read(ctx, v)
}

// A persisted constant has a compact on-disk vector, but an ordinary scan
// still materializes a full output column. The physical lower cost models
// this output work, not BlockMaxRows independent disk decodes.
func TestTemporalFullBlockConstantMaterialization(t *testing.T) {
	ctx := t.Context()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	value := types.DatetimeFromClock(2026, 6, 1, 0, 0, 0, 0)
	typ := types.T_datetime.ToType()
	input := batch.NewWithSize(2)
	var err error
	input.Vecs[0], err = vector.NewConstFixed(typ, value, objectio.BlockMaxRows, mp)
	require.NoError(t, err)
	input.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	for i := range objectio.BlockMaxRows {
		require.NoError(t, vector.AppendFixed(input.Vecs[1], int64(i), false, mp))
	}
	input.SetRowCount(objectio.BlockMaxRows)
	arena := objectio.NewArena(0)
	defer arena.FreeBuffers()
	id := objectio.NewObjectid()
	writer, err := objectio.NewObjectWriter(objectio.BuildObjectNameWithObjectID(&id), fs, 0, []uint16{1, 2}, arena)
	require.NoError(t, err)
	_, err = writer.Write(input)
	require.NoError(t, err)
	_, err = writer.WriteEnd(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	input.Clean(mp)
	for _, early := range []bool{false, true} {
		output := batch.NewWithSize(2)
		output.Vecs[0] = vector.NewVec(typ, mp)
		output.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
		cache := batch.NewWithVectors(3)
		if early {
			rows, err := BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{}, []uint16{1, 2}, []types.Type{typ, types.T_int64.ToType()}, -1,
				timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "events", output, cache, mp, fs, []int{0},
				&engine.ReaderFilterRequest{Apply: func(bat *batch.Batch, loaded []int) (engine.ReaderFilterResult, error) {
					require.Equal(t, []int{0}, loaded)
					require.Equal(t, objectio.BlockMaxRows, bat.RowCount())
					require.Equal(t, objectio.BlockMaxRows, bat.Vecs[0].Length())
					require.False(t, bat.Vecs[0].IsConst())
					return engine.ReaderFilterResult{All: true}, nil
				}})
			require.NoError(t, err)
			require.Equal(t, objectio.BlockMaxRows, rows)
		} else {
			require.NoError(t, BlockDataRead(ctx, &info, &blockReadTestDataSource{}, []uint16{1, 2}, []types.Type{typ, types.T_int64.ToType()}, -1,
				timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "events", output, cache, mp, fs))
		}
		require.Equal(t, objectio.BlockMaxRows, output.RowCount())
		require.Equal(t, objectio.BlockMaxRows, output.Vecs[0].Length())
		require.False(t, output.Vecs[0].IsConst())
		require.Equal(t, value, vector.GetFixedAtWithTypeCheck[types.Datetime](output.Vecs[0], objectio.BlockMaxRows-1))
		output.Clean(mp)
		cache.FreeColumns(mp)
	}
	require.Zero(t, mp.CurrNB())
}

// freeTestBatchWithOwnPools frees a test output batch whose columns may come
// from different pools (the output allocation, the query pool, or read-only
// cache references).
func freeTestBatchWithOwnPools(bat *batch.Batch) {
	if bat != nil {
		bat.CleanOwned()
		// With no vectors left, Clean only releases the batch's leases.
		bat.Clean(nil)
	}
}

// A Select read with PublishSelection keeps the block's physical rows in
// every column (early and late) and publishes the kept rows as the batch
// selection. A block with deletes has no physical-row identity and compacts.
func TestBlockDataReadWithFilterPublishesSelection(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	colTypes := []types.Type{types.T_int32.ToType(), types.T_text.ToType()}
	writeMP := mpool.MustNewZero()
	input := batch.NewWithSize(len(colTypes))
	for i := range colTypes {
		input.Vecs[i] = vector.NewVec(colTypes[i], writeMP)
	}
	const rows = 20
	payload := func(i int) string { return fmt.Sprintf("a payload longer than the inline varlena-%02d", i) }
	for i := 0; i < rows; i++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(i), false, writeMP))
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(payload(i)), false, writeMP))
	}
	input.SetRowCount(rows)
	writer := ioutil.ConstructWriter(0, []uint16{0, 1}, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	input.Clean(writeMP)

	// The kept rows come back as a list or as a mask, which is published by
	// copying its words into output's own selection: when the block has no
	// deletes and the selection is dense (batch.KeepSelection). A sparse one
	// (every even row) is compacted.
	for _, tc := range []struct {
		deleted []uint64
		mode    string
		dense   bool
	}{
		{nil, "list", true}, {[]uint64{3}, "list", true}, {nil, "mask", true}, {[]uint64{3}, "mask", true},
		{nil, "list", false}, {nil, "mask", false}, {[]uint64{3}, "list", false},
	} {
		deleted, mode, dense := tc.deleted, tc.mode, tc.dense
		keeps := func(v int32) bool { return v != 5 && (dense || v%2 == 0) }
		var want []int32
		for v := int32(0); v < rows; v++ {
			if keeps(v) && (deleted == nil || v != 3) {
				want = append(want, v)
			}
		}
		t.Run(fmt.Sprintf("deleted=%v/%s/dense=%t", deleted, mode, dense), func(t *testing.T) {
			queryMP := mpool.MustNewZero()
			defer mpool.DeleteMPool(queryMP)
			registry, err := mpool.NewAllocationAccountRegistry(1, 128)
			require.NoError(t, err)
			account, err := registry.Open(1 << 20)
			require.NoError(t, err)
			allocation, err := queryMP.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
			require.NoError(t, err)
			output := batch.NewWithTypes(colTypes, allocation)
			cacheBat := batch.NewWithVectors(len(colTypes) + 2)
			// The mask is the caller's; the published selection is output's own.
			var mask bitmap.Bitmap
			mask.Init(allocation)
			request := &engine.ReaderFilterRequest{
				OutputAllocation: allocation,
				ColumnUses:       []engine.ReaderColumnUse{engine.ReaderColumnRetain, engine.ReaderColumnRetain},
				PublishSelection: true,
				Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
					t.Fatal("a Select read must not call Apply")
					return engine.ReaderFilterResult{}, nil
				},
				Select: func(bat *batch.Batch, columns []int) (engine.ReaderFilterResult, error) {
					require.Equal(t, []int{0}, columns)
					var keep []int64
					for row := 0; row < bat.RowCount(); row++ {
						if keeps(vector.GetFixedAtNoTypeCheck[int32](bat.Vecs[0], row)) {
							keep = append(keep, int64(row))
						}
					}
					switch mode {
					case "mask":
						require.NoError(t, mask.InitWithRows(int64(bat.RowCount()), keep, allocation))
						return engine.ReaderFilterResult{Mask: &mask}, nil
					}
					return engine.ReaderFilterResult{Sels: keep}, nil
				},
			}
			_, err = BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{deleted: deleted}, []uint16{0, 1}, colTypes, -1,
				timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "publish-selection",
				output, cacheBat, queryMP, fs, []int{0}, request)
			require.NoError(t, err)
			require.Equal(t, len(want), output.RowCount())
			if deleted == nil && dense {
				require.True(t, output.HasSelection())
				require.Equal(t, rows, output.PhysicalRowCount())
				wantRows := make([]int64, 0, len(want))
				for _, v := range want {
					wantRows = append(wantRows, int64(v))
				}
				require.Equal(t, wantRows, output.SelectionRows(nil))
				for _, v := range output.Vecs {
					require.Equal(t, rows, v.Length())
				}
				require.Equal(t, payload(5), output.Vecs[1].GetStringAt(5))
			} else {
				require.False(t, output.HasSelection())
				require.Equal(t, want, vector.MustFixedColNoTypeCheck[int32](output.Vecs[0]))
				last := len(want) - 1
				require.Equal(t, payload(int(want[last])), output.Vecs[1].GetStringAt(last))
			}
			// The test, the lender, releases the pins once it is done with
			// the batch.
			output.CleanOnlyData()
			request.ReleasePins()
			freeTestBatchWithOwnPools(output)
			cacheBat.FreeColumns(queryMP)
			mask.Free()
			require.Zero(t, account.Snapshot().Used)
			_, _, err = registry.CompleteTerminal(account)
			require.NoError(t, err)
		})
	}
}

// An exact-filter read publishes the block's physical rows with a selection
// only when its consumer accepts one and the kept rows are dense; deleted
// rows are simply not selected. Otherwise it compacts the kept rows. A column
// the consumer does not read is left empty either way. A filter for whole blocks
// leaves a block with deleted rows to the ordinary read.
func TestBlockDataReadExactFilterKeepsDenseSelection(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	colTypes := []types.Type{types.T_int32.ToType(), types.T_int64.ToType(), types.T_int64.ToType()}
	writeMP := mpool.MustNewZero()
	input := batch.NewWithSize(len(colTypes))
	for i := range colTypes {
		input.Vecs[i] = vector.NewVec(colTypes[i], writeMP)
	}
	const rows = 40 // a deleted row and a filtered one leave 95%
	for i := 0; i < rows; i++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(i), false, writeMP))
		require.NoError(t, vector.AppendFixed(input.Vecs[1], int64(i*100), false, writeMP))
		require.NoError(t, vector.AppendFixed(input.Vecs[2], int64(-i), false, writeMP))
	}
	input.SetRowCount(rows)
	writer := ioutil.ConstructWriter(0, []uint16{0, 1, 2}, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	input.Clean(writeMP)

	for _, tc := range []struct {
		name    string
		op      objectio.ExactScanOp // against 5
		publish bool
		deleted []uint64
		keep    bool
		whole   bool
	}{
		{"dense", objectio.ExactScanNE, true, nil, true, false},
		{"sparse", objectio.ExactScanLT, true, nil, false, false},
		{"dense without a selecting consumer", objectio.ExactScanNE, false, nil, false, false},
		{"dense with deletes", objectio.ExactScanNE, true, []uint64{3}, true, false},
		{"every row", objectio.ExactScanNE, true, nil, true, false},
		{"whole blocks", objectio.ExactScanNE, true, nil, true, true},
		{"whole blocks, sparse", objectio.ExactScanLT, true, nil, false, true},
		{"whole blocks with deletes", objectio.ExactScanNE, true, []uint64{3}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound := uint64(5)
			if tc.name == "every row" {
				bound = 1000
			}
			var want []int32
			for v := int32(0); v < rows; v++ {
				passes := tc.op == objectio.ExactScanNE && uint64(v) != bound || tc.op == objectio.ExactScanLT && uint64(v) < bound
				if passes && (tc.deleted == nil || v != 3) {
					want = append(want, v)
				}
			}
			queryMP := mpool.MustNewZero()
			defer mpool.DeleteMPool(queryMP)
			registry, err := mpool.NewAllocationAccountRegistry(1, 128)
			require.NoError(t, err)
			account, err := registry.Open(1 << 20)
			require.NoError(t, err)
			allocation, err := queryMP.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
			require.NoError(t, err)
			output := batch.NewWithTypes(colTypes, allocation)
			cacheBat := batch.NewWithVectors(len(colTypes) + 2)
			state := objectio.NewExactScanState(objectio.NewExactScanFilter([]objectio.ExactScanPredicate{{Column: 0, Type: colTypes[0], Op: tc.op, Value: bound}}))
			defer state.Close()
			request := &engine.ReaderFilterRequest{
				OutputAllocation: allocation,
				// Column 2 is read only by the filter's caller: unused.
				ColumnUses:       []engine.ReaderColumnUse{engine.ReaderColumnRetain, engine.ReaderColumnRetain, engine.ReaderColumnUnused},
				PublishSelection: tc.publish,
				Exact:            state,
				Apply: func(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
					t.Fatal("an exact read must not call Apply")
					return engine.ReaderFilterResult{}, nil
				},
				ExactWholeBlocks: tc.whole,
			}
			ordinary := tc.whole && tc.deleted != nil
			selected := false
			if tc.whole {
				request.Select = func(bat *batch.Batch, _ []int) (engine.ReaderFilterResult, error) {
					selected = true
					var res engine.ReaderFilterResult
					for i, v := range vector.MustFixedColNoTypeCheck[int32](bat.Vecs[0]) {
						if uint64(v) != bound {
							res.Sels = append(res.Sels, int64(i))
						}
					}
					return res, nil
				}
			}
			_, err = BlockDataReadWithFilter(ctx, &info, &blockReadTestDataSource{deleted: tc.deleted}, []uint16{0, 1, 2}, colTypes, -1,
				timestamp.Timestamp{}, nil, nil, objectio.BlockReadFilter{}, nil, fileservice.Policy(0), "exact-keep-selection",
				output, cacheBat, queryMP, fs, []int{0, 1, 2}, request)
			require.NoError(t, err)
			require.Equal(t, ordinary, selected, "the ordinary read runs the selection callback")
			require.Equal(t, len(want), output.RowCount())
			require.Equal(t, tc.keep && len(want) < rows, output.HasSelection())
			if !ordinary {
				require.Zero(t, output.Vecs[2].Length(), "an unused column is not materialized")
			}
			var got []int32
			var gotWide []int64
			if tc.keep {
				// Each column keeps its physical rows: a cache reference when
				// the file service caches, else a whole copy.
				require.Equal(t, rows, output.PhysicalRowCount())
				for _, v := range output.Vecs[:2] {
					require.Equal(t, rows, v.Length())
				}
				for row := 0; row < rows; row++ {
					if output.HasSelection() && !output.Selection().Contains(uint64(row)) {
						continue
					}
					got = append(got, vector.GetFixedAtNoTypeCheck[int32](output.Vecs[0], row))
					gotWide = append(gotWide, vector.GetFixedAtNoTypeCheck[int64](output.Vecs[1], row))
				}
			} else {
				got = vector.MustFixedColNoTypeCheck[int32](output.Vecs[0])
				gotWide = vector.MustFixedColNoTypeCheck[int64](output.Vecs[1])
			}
			require.Equal(t, want, got)
			for i, v := range want {
				require.Equal(t, int64(v)*100, gotWide[i])
			}
			output.CleanOnlyData()
			request.ReleasePins()
			freeTestBatchWithOwnPools(output)
			cacheBat.FreeColumns(queryMP)
			require.Zero(t, account.Snapshot().Used)
			_, _, err = registry.CompleteTerminal(account)
			require.NoError(t, err)
		})
	}
}

// A backup read of an object without a commit-ts column removes the
// tombstoned rows with the delete mask itself.
func TestBlockDataReadBackupNoCommitTSAppliesTombstones(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	input := batch.NewWithSize(2)
	input.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
	input.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
	for row := range 6 {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(row), row == 3, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(fmt.Sprintf("value-longer-than-inline-%d", row)), false, mp))
	}
	input.SetRowCount(6)
	writer := ioutil.ConstructWriter(0, []uint16{0, 1}, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	input.Clean(mp)

	loaded, _, err := BlockDataReadBackup(
		ctx, &info, &blockReadTestDataSource{deleted: []uint64{1, 4}},
		nil, types.TS{}, fs, engine.DebugAllocator,
	)
	require.NoError(t, err)
	require.Equal(t, 4, loaded.RowCount())
	require.Equal(t, 4, loaded.Vecs[0].Length())
	got := vector.MustFixedColWithTypeCheck[int32](loaded.Vecs[0])
	require.Equal(t, int32(0), got[0])
	require.Equal(t, int32(2), got[1])
	require.True(t, loaded.Vecs[0].IsNull(2), "row 3 stays NULL")
	require.Equal(t, int32(5), got[3])
	for i, row := range []int{0, 2, 3, 5} {
		require.Equal(t, fmt.Sprintf("value-longer-than-inline-%d", row), loaded.Vecs[1].GetStringAt(i))
	}
	loaded.Clean(engine.DebugAllocator)
}

// An ordered limit on an unsorted block falls back to the full read, which
// removes the deleted rows from every column, the row-id column included.
func TestBlockDataReadInnerOrderedLimitFallbackAppliesDeletes(t *testing.T) {
	ctx := context.Background()
	fs := testutil.NewSharedFS()
	writeMP := mpool.MustNewZero()
	input := batch.NewWithSize(1)
	input.Vecs[0] = vector.NewVec(types.T_int32.ToType(), writeMP)
	for row := range 8 {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int32(row*10), row == 6, writeMP))
	}
	input.SetRowCount(8)
	writer := ioutil.ConstructWriter(0, []uint16{0}, -1, false, false, fs)
	_, err := writer.WriteBatch(input)
	require.NoError(t, err)
	_, _, err = writer.Sync(ctx)
	require.NoError(t, err)
	stats := writer.GetObjectStats()
	info := stats.ConstructBlockInfo(0)
	input.Clean(writeMP)
	mpool.DeleteMPool(writeMP)
	require.False(t, info.IsSorted())

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	columns := []uint16{0, objectio.SEQNUM_ROWID}
	colTypes := []types.Type{types.T_int32.ToType(), types.T_Rowid.ToType()}
	output := batch.NewWithSize(len(columns))
	for i := range colTypes {
		output.Vecs[i] = vector.NewVec(colTypes[i], mp)
	}
	cacheBat := batch.NewWithVectors(len(columns))
	require.NoError(t, BlockDataReadInner(
		ctx, &info, &blockReadTestDataSource{deleted: []uint64{0, 3, 7}},
		columns, colTypes, 1, types.TS{}, nil,
		&objectio.IndexReaderTopOp{Limit: 2, OrderedLimit: true},
		fileservice.Policy(0), output, cacheBat, mp, fs,
	))
	cacheBat.FreeColumns(mp)
	live := []int{1, 2, 4, 5, 6}
	require.Equal(t, len(live), output.Vecs[0].Length())
	require.Equal(t, len(live), output.Vecs[1].Length())
	vals := vector.MustFixedColWithTypeCheck[int32](output.Vecs[0])
	rowids := vector.MustFixedColWithTypeCheck[types.Rowid](output.Vecs[1])
	for i, row := range live {
		require.Equal(t, row == 6, output.Vecs[0].IsNull(uint64(i)), "row %d", row)
		if row != 6 {
			require.Equal(t, int32(row*10), vals[i])
		}
		require.Equal(t, uint32(row), rowids[i].GetRowOffset())
	}
	freeTestBatchWithOwnPools(output)
	require.Zero(t, mp.CurrNB())
}

// copyDeletes returns a delete mask over the listed rows for CopyBlockData.
func copyDeletes(t *testing.T, rows []int64) *bitmap.Bitmap {
	mp := mpool.MustNewZero()
	deletes := new(bitmap.Bitmap)
	deletes.Init(mp)
	t.Cleanup(func() {
		deletes.Free()
		mpool.DeleteMPool(mp)
	})
	var length int64
	for _, row := range rows {
		length = max(length, row+1)
	}
	require.NoError(t, deletes.InitWithRows(length, rows, mp))
	return deletes
}

func TestEnsureCacheVectors(t *testing.T) {
	var bat batch.Batch
	ensureCacheVectors(&bat, 3, false)
	require.Len(t, bat.Vecs, 3)
	first := bat.Vecs[0]
	ensureCacheVectors(&bat, 2, false)
	require.Len(t, bat.Vecs, 3)
	ensureCacheVectors(&bat, 3, true)
	require.Len(t, bat.Vecs, 5)
	require.Same(t, first, bat.Vecs[0], "growth keeps the vectors")
	for _, vec := range bat.Vecs {
		require.NotNil(t, vec)
	}
	ensureCacheVectors(&bat, 3, true)
	require.Len(t, bat.Vecs, 5)
}

func TestBlockDataReadBackupSparseAndNonMonotonic(t *testing.T) {
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	tests := []struct {
		name              string
		seqnums           []uint16
		sortKeyPos        int
		wantSortKeySeqnum uint16
	}{
		{
			name:              "sparse dropped column",
			seqnums:           []uint16{0, 3, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
			sortKeyPos:        1,
			wantSortKeySeqnum: 3,
		},
		{
			name:              "non-monotonic composite pk evolved",
			seqnums:           []uint16{0, 1, 3, 2, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT},
			sortKeyPos:        3,
			wantSortKeySeqnum: 2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fs := testutil.NewSharedFS()
			userColCount := len(tc.seqnums) - 2
			input := batch.NewWithSize(len(tc.seqnums))
			for c := range userColCount {
				input.Vecs[c] = vector.NewVec(types.T_int32.ToType(), mp)
				for row := range 4 {
					require.NoError(t, vector.AppendFixed(input.Vecs[c], int32(c*100+row), false, mp))
				}
			}
			input.Vecs[userColCount] = vector.NewVec(objectio.TSType, mp)
			input.Vecs[userColCount+1] = vector.NewVec(types.T_bool.ToType(), mp)
			commitTSs := []types.TS{
				types.BuildTS(1, 0),
				types.BuildTS(1, 0),
				types.BuildTS(1, 0),
				types.BuildTS(5, 0), // beyond cutoff=2
			}
			aborts := []bool{false, true, false, false}
			for row := range 4 {
				require.NoError(t, vector.AppendFixed(input.Vecs[userColCount], commitTSs[row], false, mp))
				require.NoError(t, vector.AppendFixed(input.Vecs[userColCount+1], aborts[row], false, mp))
			}
			input.SetRowCount(4)

			writer := ioutil.ConstructWriter(0, tc.seqnums, tc.sortKeyPos, true, false, fs)
			writer.SetAppendable()
			_, err := writer.WriteBatch(input)
			require.NoError(t, err)
			_, _, err = writer.Sync(ctx)
			require.NoError(t, err)
			stats := writer.GetObjectStats(objectio.WithAppendable())
			info := stats.ConstructBlockInfo(0)
			input.Clean(mp)

			// Row 1 is aborted, row 2 is deleted by tombstone, row 3 is beyond cutoff => only row 0 survives.
			loaded, sortKey, err := BlockDataReadBackup(
				ctx,
				&info,
				&blockReadTestDataSource{deleted: []uint64{2}},
				nil,
				types.BuildTS(2, 0),
				fs,
				engine.DebugAllocator,
			)
			require.NoError(t, err)
			defer loaded.Clean(engine.DebugAllocator)
			require.Equal(t, tc.wantSortKeySeqnum, sortKey)
			require.Len(t, loaded.Vecs, len(tc.seqnums))
			for c := range userColCount {
				require.Equal(t, []int32{int32(c * 100)}, vector.MustFixedColWithTypeCheck[int32](loaded.Vecs[c]))
			}
		})
	}
	require.Zero(t, mp.CurrNB())
}
