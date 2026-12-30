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

package disttae

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sort"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/stretchr/testify/require"
)

type scriptedReader struct {
	batches    []*batch.Batch
	idx        int
	readErr    error
	closeCount int
}

type visibleStateTombstoneSource struct {
	engine.DataSource
	deletes map[objectio.Blockid][]uint64
	err     error
}

func (s visibleStateTombstoneSource) GetTombstones(_ context.Context, block *objectio.Blockid) (objectio.Bitmap, error) {
	if s.err != nil {
		return objectio.NullBitmap, s.err
	}
	deleted := objectio.GetReusableBitmap()
	for _, row := range s.deletes[*block] {
		deleted.Add(row)
	}
	return deleted, nil
}

type testVisibleStateStore struct {
	rows     map[string][]byte
	putErr   error
	closeErr error
	closed   bool
}

func newTestVisibleStateStore() *testVisibleStateStore {
	return &testVisibleStateStore{rows: make(map[string][]byte)}
}

func (s *testVisibleStateStore) PutBatch(
	ctx context.Context, entries []engine.VisibleStateEntry, writeValue func(int, io.Writer) error,
) error {
	if s.putErr != nil {
		return s.putErr
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		var value bytes.Buffer
		if err := writeValue(entry.SourceRow, &value); err != nil {
			return err
		}
		s.rows[string(entry.Key)] = value.Bytes()
	}
	return nil
}

func (s *testVisibleStateStore) PopBatch(ctx context.Context, keys [][]byte, found func(int, []byte) error) error {
	for i, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		value, ok := s.rows[string(key)]
		if !ok {
			continue
		}
		delete(s.rows, string(key))
		if err := found(i, append([]byte(nil), value...)); err != nil {
			return err
		}
	}
	return nil
}

func (s *testVisibleStateStore) Drain(ctx context.Context, max int, fn func(key, value []byte) error) (int, error) {
	keys := make([]string, 0, len(s.rows))
	for key := range s.rows {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if len(keys) > max {
		keys = keys[:max]
	}
	for i, key := range keys {
		if err := ctx.Err(); err != nil {
			return i, err
		}
		value := s.rows[key]
		delete(s.rows, key)
		if err := fn([]byte(key), value); err != nil {
			return i, err
		}
	}
	return len(keys), nil
}

func (s *testVisibleStateStore) Len() int64 { return int64(len(s.rows)) }

func (*testVisibleStateStore) Spilled() bool { return false }

func (s *testVisibleStateStore) Close() error {
	s.closed = true
	s.rows = nil
	return s.closeErr
}

type testVisibleStateResources struct {
	store      *testVisibleStateStore
	reserveErr error
	failAt     int
	reserveCnt int
	reserved   int64
}

func newTestVisibleStateResources() *testVisibleStateResources {
	return &testVisibleStateResources{store: newTestVisibleStateStore()}
}

func (r *testVisibleStateResources) NewVisibleStateStore() (engine.VisibleStateStore, error) {
	return r.store, nil
}

func (r *testVisibleStateResources) ReserveBuffer(bytes int64) error {
	r.reserveCnt++
	if r.reserveErr != nil && (r.failAt == 0 || r.reserveCnt == r.failAt) {
		return r.reserveErr
	}
	r.reserved += bytes
	return nil
}

func (r *testVisibleStateResources) ReleaseBuffer(bytes int64) { r.reserved -= bytes }

func (r *scriptedReader) Close() error {
	r.closeCount++
	return nil
}

func (r *scriptedReader) Read(_ context.Context, _ []string, _ *pbplan.Expr, mp *mpool.MPool, dst *batch.Batch) (bool, error) {
	if r.readErr != nil {
		err := r.readErr
		r.readErr = nil
		return false, err
	}
	if r.idx >= len(r.batches) {
		return true, nil
	}
	src := r.batches[r.idx]
	r.idx++
	for row := 0; row < src.RowCount(); row++ {
		if err := dst.UnionOne(src, int64(row), mp); err != nil {
			return false, err
		}
	}
	dst.SetRowCount(src.RowCount())
	return false, nil
}

func (r *scriptedReader) SetOrderBy([]*plan.OrderBySpec) {}

func (r *scriptedReader) GetOrderBy() []*plan.OrderBySpec { return nil }

func (r *scriptedReader) SetIndexParam(*pbplan.IndexReaderParam) {}

func (r *scriptedReader) SetFilterZM(objectio.ZoneMap) {}

func TestNewVisibleStateChangesHandle(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})

	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	eng := mock_frontend.NewMockEngine(ctrl)
	beforeRel := mock_frontend.NewMockRelation(ctrl)
	afterRel := mock_frontend.NewMockRelation(ctrl)
	tbl := &txnTable{
		tableId:  42,
		db:       &txnDatabase{op: txnOp},
		eng:      eng,
		tableDef: makeVisibleStateTableDef(true, true),
	}
	start := types.BuildTS(10, 0)
	end := types.BuildTS(20, 0)
	beforeRowID := types.BuildTestRowid(1, 1)
	afterRowID := types.BuildTestRowid(2, 1)
	before := makeVisibleStateBatch(t, mp, []types.Rowid{beforeRowID}, [][2]int32{{1, 10}})
	after := makeVisibleStateBatch(t, mp, []types.Rowid{afterRowID}, [][2]int32{{1, 11}})
	t.Cleanup(func() {
		before.Clean(mp)
		after.Clean(mp)
	})
	beforeReader := &scriptedReader{batches: []*batch.Batch{before}}
	afterReader := &scriptedReader{batches: []*batch.Batch{after}}
	tableDef := makeVisibleStateTableDef(true, true)
	resources := newTestVisibleStateResources()

	gomock.InOrder(
		txnOp.EXPECT().CloneSnapshotOp(end.ToTimestamp()).Return(txnOp),
		eng.EXPECT().GetRelationById(gomock.Any(), txnOp, uint64(42)).Return("", "", afterRel, nil),
		beforeRel.EXPECT().GetTableDef(gomock.Any()).Return(tableDef),
		afterRel.EXPECT().GetTableDef(gomock.Any()).Return(tableDef),
		beforeRel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, nil),
		afterRel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, nil),
		beforeRel.EXPECT().BuildReaders(
			gomock.Any(), gomock.Any(), nil, gomock.Any(), 1, 0, false,
			gomock.Eq(engine.TombstoneApplyPolicy(engine.Policy_CheckCommittedOnly)), engine.FilterHint{},
		).Return([]engine.Reader{beforeReader}, nil),
		afterRel.EXPECT().BuildReaders(
			gomock.Any(), gomock.Any(), nil, gomock.Any(), 1, 0, false,
			gomock.Eq(engine.TombstoneApplyPolicy(engine.Policy_CheckCommittedOnly)), engine.FilterHint{},
		).Return([]engine.Reader{afterReader}, nil),
	)

	ctx := engine.WithRetainRowID(context.Background(), true)
	h, err := NewVisibleStateChangesHandle(ctx, tbl, start, end, false, 16, mp, resources, beforeRel)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, h.Close())
		require.Equal(t, 1, afterReader.closeCount)
	})
	require.Equal(t, 1, beforeReader.closeCount)
	require.Equal(t, []string{catalog.Row_ID, "id", "v"}, h.beforeScan.attrs)
	require.Equal(t, []string{catalog.Row_ID, "id", "v"}, h.afterScan.attrs)
	require.Equal(t, []string{"id", "v"}, h.dataAttrs)

	data, tombstone, hint, err := h.Next(ctx, mp)
	require.NoError(t, err)
	require.Equal(t, engine.ChangesHandle_Tail_done, hint)
	require.Equal(t, []types.Rowid{afterRowID}, vector.MustFixedColWithTypeCheck[types.Rowid](data.Vecs[0]))
	require.Equal(t, []types.Rowid{beforeRowID}, vector.MustFixedColWithTypeCheck[types.Rowid](tombstone.Vecs[0]))
	data.Clean(mp)
	tombstone.Clean(mp)
}

func TestVisibleStateRecoveryUsesTheSameKeysAtBothBoundaries(t *testing.T) {
	t.Run("materialized keys", func(t *testing.T) {
		checkVisibleStateRecoveryKeyScope(t, engine.VisibleStateKeyScope{
			LoadKeys: func(_ context.Context, mp *mpool.MPool) (*vector.Vector, error) {
				keys := vector.NewVec(types.T_int32.ToType(), mp)
				if err := vector.AppendFixedList(keys, []int32{5, 1, 2}, nil, mp); err != nil {
					keys.Free(mp)
					return nil, err
				}
				return keys, nil
			},
		})
	})
	t.Run("existing key set", func(t *testing.T) {
		checkVisibleStateRecoveryKeyScope(t, engine.VisibleStateKeyScope{
			ProbeType: types.T_int32.ToType(),
			LoadKeys:  func(context.Context, *mpool.MPool) (*vector.Vector, error) { return nil, nil },
			LoadSelector: func(context.Context) (engine.VisibleStateRowSelector, error) {
				return func(keys *vector.Vector) ([]int64, error) {
					var selected []int64
					for row, key := range vector.MustFixedColWithTypeCheck[int32](keys) {
						switch key {
						case 1, 2, 5:
							selected = append(selected, int64(row))
						}
					}
					return selected, nil
				}, nil
			},
		})
	})
}

func checkVisibleStateRecoveryKeyScope(t *testing.T, scope engine.VisibleStateKeyScope) {
	t.Helper()
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	eng := mock_frontend.NewMockEngine(ctrl)
	beforeRel := mock_frontend.NewMockRelation(ctrl)
	afterRel := mock_frontend.NewMockRelation(ctrl)
	tbl := &txnTable{tableId: 42, db: &txnDatabase{op: txnOp}, eng: eng}
	start, end := types.BuildTS(10, 0), types.BuildTS(20, 0)
	beforeIDs := []types.Rowid{types.BuildTestRowid(1, 1), types.BuildTestRowid(1, 2), types.BuildTestRowid(1, 3)}
	afterIDs := []types.Rowid{types.BuildTestRowid(2, 1), types.BuildTestRowid(2, 3), types.BuildTestRowid(2, 5)}
	before := makeVisibleStateBatch(t, mp, beforeIDs, [][2]int32{{1, 10}, {2, 20}, {3, 30}})
	after := makeVisibleStateBatch(t, mp, afterIDs, [][2]int32{{1, 11}, {3, 31}, {5, 50}})
	t.Cleanup(func() {
		before.Clean(mp)
		after.Clean(mp)
	})
	beforeDef := makeVisibleStateTableDef(true, true)
	beforeDef.Cols[1].Name = "old_id"
	beforeDef.Pkey.PkeyColName = "old_id"
	gomock.InOrder(
		txnOp.EXPECT().CloneSnapshotOp(end.ToTimestamp()).Return(txnOp),
		eng.EXPECT().GetRelationById(gomock.Any(), txnOp, uint64(42)).Return("", "", afterRel, nil),
		beforeRel.EXPECT().GetTableDef(gomock.Any()).Return(beforeDef),
		afterRel.EXPECT().GetTableDef(gomock.Any()).Return(makeVisibleStateTableDef(true, true)),
	)
	for _, boundary := range []struct {
		rel  *mock_frontend.MockRelation
		rows *batch.Batch
	}{{beforeRel, before}, {afterRel, after}} {
		boundary.rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, nil)
		boundary.rel.EXPECT().BuildReaders(
			gomock.Any(), gomock.Any(), nil, gomock.Any(), 1, 0, false,
			engine.TombstoneApplyPolicy(engine.Policy_CheckCommittedOnly), engine.FilterHint{},
		).Return([]engine.Reader{&scriptedReader{batches: []*batch.Batch{boundary.rows}}}, nil)
	}

	ctx := engine.WithRetainRowID(t.Context(), true)
	ctx = engine.WithVisibleStateKeyScope(ctx, scope)
	h, err := NewVisibleStateChangesHandle(ctx, tbl, start, end, false, 16, mp, newTestVisibleStateResources(), beforeRel)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })

	data, tombstones, _, err := h.Next(ctx, mp)
	require.NoError(t, err)
	t.Cleanup(func() {
		data.Clean(mp)
		tombstones.Clean(mp)
	})
	require.Equal(t, []int32{1, 5}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[1]))
	require.Equal(t, []int32{11, 50}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[2]))
	require.ElementsMatch(t, []int32{1, 2}, vector.MustFixedColWithTypeCheck[int32](tombstones.Vecs[1]))
	require.ElementsMatch(t, beforeIDs[:2], vector.MustFixedColWithTypeCheck[types.Rowid](tombstones.Vecs[0]))
}

func TestNewVisibleStateChangesHandleRejectsInvalidInputs(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})

	validEnd := types.BuildTS(10, 0)
	resources := newTestVisibleStateResources()
	_, err := NewVisibleStateChangesHandle(context.Background(), nil, types.TS{}, types.TS{}, false, 1, mp, resources, nil)
	require.ErrorContains(t, err, "invalid timestamp")

	_, err = NewVisibleStateChangesHandle(context.Background(), nil, types.BuildTS(11, 0), validEnd, false, 1, mp, resources, nil)
	require.ErrorContains(t, err, "invalid timestamp")

	_, err = NewVisibleStateChangesHandle(context.Background(), nil, types.TS{}, validEnd, false, 1, nil, resources, nil)
	require.ErrorContains(t, err, "requires a table")

	_, err = NewVisibleStateChangesHandle(context.Background(), &txnTable{}, types.TS{}, validEnd, false, 1, mp, nil, nil)
	require.ErrorContains(t, err, "bounded recovery resources")

	h := &VisibleStateChangesHandle{
		beforeScan: visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		afterScan:  visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
	}
	err = h.initSchema(nil, makeVisibleStateTableDef(false, true))
	require.ErrorContains(t, err, "primary key column not found")

	h = &VisibleStateChangesHandle{
		retainRowID: true,
		beforeScan:  visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		afterScan:   visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
	}
	err = h.initSchema(nil, makeVisibleStateTableDef(true, false))
	require.ErrorContains(t, err, "rowid column not found")
}

func TestVisibleStateChangesHandleNextChunksAndSkipsDeletes(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})

	h := newInt32VisibleStateHandle(mp, true, 1)
	before := makeInt32Batch(t, mp, [][2]int32{{1, 10}, {2, 20}})
	after := makeInt32Batch(t, mp, [][2]int32{{1, 11}, {3, 30}})
	t.Cleanup(func() {
		before.Clean(mp)
		after.Clean(mp)
	})
	putVisibleStateBatch(t, h, before, &h.beforeScan)
	h.afterScan.readers = []engine.Reader{&scriptedReader{batches: []*batch.Batch{after}}}
	t.Cleanup(func() {
		require.NoError(t, h.Close())
	})

	data, tombstone, _, err := h.Next(context.Background(), mp)
	require.NoError(t, err)
	require.Equal(t, []int32{1}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[0]))
	require.Nil(t, tombstone)
	data.Clean(mp)

	data, tombstone, _, err = h.Next(context.Background(), mp)
	require.NoError(t, err)
	require.Equal(t, []int32{3}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[0]))
	require.Nil(t, tombstone)
	data.Clean(mp)

	data, tombstone, _, err = h.Next(context.Background(), mp)
	require.NoError(t, err)
	require.Nil(t, data)
	require.Nil(t, tombstone)
}

func TestVisibleStateChangesHandleNextReaderError(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})

	wantErr := errors.New("snapshot read failed")
	h := newInt32VisibleStateHandle(mp, false, 1)
	h.afterScan.readers = []engine.Reader{&scriptedReader{readErr: wantErr}}
	t.Cleanup(func() {
		require.NoError(t, h.Close())
	})

	data, tombstone, _, err := h.Next(context.Background(), mp)
	require.ErrorIs(t, err, wantErr)
	require.Nil(t, data)
	require.Nil(t, tombstone)
}

func TestVisibleStateChangesHandleSpillWindowRetainsRowsWhenBudgetIsFull(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	resources := newTestVisibleStateResources()
	resources.reserveErr = moerr.NewMPoolCapacityNoCtxf("window budget reached")
	resources.failAt = 2

	h := newInt32VisibleStateHandle(mp, false, 1)
	h.beforeRows = resources.store
	h.resources = resources
	h.batchSpillIO = true
	t.Cleanup(func() {
		require.NoError(t, h.Close())
		require.Zero(t, resources.reserved)
	})
	before := makeInt32Batch(t, mp, [][2]int32{{1, 10}, {2, 20}, {4, 40}, {5, 50}})
	defer before.Clean(mp)
	putVisibleStateBatch(t, h, before, &h.beforeScan)

	reader := &scriptedReader{}
	for _, rows := range [][][2]int32{
		{{1, 10}}, {{2, 22}, {3, 30}}, {{5, 50}, {6, 60}}, {{7, 70}},
	} {
		src := makeInt32Batch(t, mp, rows)
		defer src.Clean(mp)
		reader.batches = append(reader.batches, src)
	}
	h.afterScan.readers = []engine.Reader{reader}

	for _, want := range []struct {
		data      [2]int32
		tombstone int32
	}{
		{data: [2]int32{2, 22}, tombstone: 2},
		{data: [2]int32{3, 30}},
		{data: [2]int32{6, 60}},
		{data: [2]int32{7, 70}},
		{tombstone: 4},
		{},
	} {
		data, tombstone, _, err := h.Next(t.Context(), mp)
		require.NoError(t, err)
		if data != nil {
			defer data.Clean(mp)
		}
		if tombstone != nil {
			defer tombstone.Clean(mp)
		}
		if want.data[0] == 0 {
			require.Nil(t, data)
		} else {
			require.NotNil(t, data)
			require.Equal(t, []int32{want.data[0]}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[0]))
			require.Equal(t, []int32{want.data[1]}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[1]))
		}
		if want.tombstone == 0 {
			require.Nil(t, tombstone)
		} else {
			require.NotNil(t, tombstone)
			require.Equal(t, []int32{want.tombstone}, vector.MustFixedColWithTypeCheck[int32](tombstone.Vecs[0]))
		}
	}
	require.Zero(t, resources.reserved)
}

func TestVisibleStateChangesHandleBuildSnapshotReadersErrors(t *testing.T) {
	at := types.BuildTS(50, 0)
	wantErr := errors.New("snapshot unavailable")

	t.Run("relation lookup", func(t *testing.T) {
		tbl, txnOp, eng := newVisibleStateMockTable(t)
		txnOp.EXPECT().CloneSnapshotOp(at.ToTimestamp()).Return(txnOp)
		eng.EXPECT().GetRelationById(gomock.Any(), txnOp, tbl.tableId).Return("", "", nil, wantErr)

		h := &VisibleStateChangesHandle{tbl: tbl}
		rel, err := h.getRelationAt(context.Background(), at)
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, rel)
	})

	t.Run("nil relation", func(t *testing.T) {
		tbl, txnOp, eng := newVisibleStateMockTable(t)
		txnOp.EXPECT().CloneSnapshotOp(at.ToTimestamp()).Return(txnOp)
		eng.EXPECT().GetRelationById(gomock.Any(), txnOp, tbl.tableId).Return("", "", nil, nil)

		h := &VisibleStateChangesHandle{tbl: tbl}
		got, err := h.getRelationAt(context.Background(), at)
		require.NoError(t, err)
		require.Nil(t, got)
	})

	t.Run("ranges", func(t *testing.T) {
		rel := mock_frontend.NewMockRelation(gomock.NewController(t))
		rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, wantErr)

		ranges, err := visibleStateSnapshotRanges(context.Background(), rel, nil)
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, ranges)
	})

	t.Run("partial readers", func(t *testing.T) {
		tbl, _, _ := newVisibleStateMockTable(t)
		rel := mock_frontend.NewMockRelation(gomock.NewController(t))
		partial := &scriptedReader{}
		rel.EXPECT().BuildReaders(
			gomock.Any(), gomock.Any(), nil, gomock.Any(), 1, 0, false,
			gomock.Eq(engine.TombstoneApplyPolicy(engine.Policy_CheckCommittedOnly)), engine.FilterHint{},
		).Return([]engine.Reader{partial}, wantErr)

		h := &VisibleStateChangesHandle{tbl: tbl}
		readers, err := h.buildSnapshotReaders(context.Background(), rel, nil)
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, readers)
		require.Equal(t, 1, partial.closeCount)
	})
}

func TestVisibleStateRecoverySelectsOffsetsVisibleAtOnlyOneBoundary(t *testing.T) {
	object := objectio.NewObjectid()
	name := objectio.BuildObjectNameWithObjectID(&object)
	newBlock := func(index uint16) objectio.BlockInfo {
		block := objectio.BlockInfo{BlockID: types.NewBlockidWithObjectID(&object, index)}
		block.SetMetaLocation(objectio.BuildLocation(name, objectio.Extent{}, 8, index))
		return block
	}
	unchanged, changed, appendable, replaced := newBlock(0), newBlock(1), newBlock(2), newBlock(3)
	deletedLater := newBlock(4)
	appendable.ObjectFlags = objectio.ObjectFlag_Appendable
	replacement := replaced
	replacement.SetMetaLocation(objectio.BuildLocation(name, objectio.Extent{}, 7, 3))
	before, after := readutil.NewBlockListRelationData(0), readutil.NewBlockListRelationData(0)
	for _, block := range []objectio.BlockInfo{objectio.EmptyBlockInfo, unchanged, changed, appendable, replaced, deletedLater} {
		before.AppendBlockInfo(&block)
	}
	for _, block := range []objectio.BlockInfo{objectio.EmptyBlockInfo, unchanged, changed, appendable, replacement, deletedLater} {
		after.AppendBlockInfo(&block)
	}
	beforeVisibility := visibleStateTombstoneSource{deletes: map[objectio.Blockid][]uint64{
		unchanged.BlockID: {1}, changed.BlockID: {2},
	}}
	afterVisibility := visibleStateTombstoneSource{deletes: map[objectio.Blockid][]uint64{
		unchanged.BlockID: {1}, changed.BlockID: {3}, deletedLater.BlockID: {5},
	}}
	shared, err := visibleStateSharedBlockRows(
		t.Context(), before.GetBlockInfoSlice(), after.GetBlockInfoSlice(), beforeVisibility, afterVisibility,
	)
	require.NoError(t, err)
	defer releaseVisibleStateBlockRows(shared)
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	h := VisibleStateChangesHandle{}
	for _, boundary := range []struct {
		ranges     engine.RelData
		before     bool
		wantBlocks []objectio.BlockInfo
		rowIDs     []types.Rowid
		wantRows   []int
	}{
		{before, true, []objectio.BlockInfo{objectio.EmptyBlockInfo, changed, appendable, replaced, deletedLater},
			[]types.Rowid{
				types.NewRowid(&changed.BlockID, 1), types.NewRowid(&changed.BlockID, 3),
				types.NewRowid(&deletedLater.BlockID, 4), types.NewRowid(&deletedLater.BlockID, 5),
			}, []int{1, 3}},
		{after, false, []objectio.BlockInfo{objectio.EmptyBlockInfo, changed, appendable, replacement},
			[]types.Rowid{
				types.NewRowid(&changed.BlockID, 1), types.NewRowid(&changed.BlockID, 2),
				types.NewRowid(&replacement.BlockID, 4),
			}, []int{1, 2}},
	} {
		scan := visibleStateSnapshotScan{pkIdx: 1, rowIDIdx: 0}
		remaining, err := scan.filterSharedBlocks(boundary.ranges, shared, boundary.before)
		require.NoError(t, err)
		got := make([]objectio.BlockInfo, 0, remaining.DataCnt())
		for i := range remaining.DataCnt() {
			got = append(got, remaining.GetBlockInfo(i))
		}
		require.Equal(t, boundary.wantBlocks, got)

		bat := makeVisibleStateBatch(t, mp, boundary.rowIDs, make([][2]int32, len(boundary.rowIDs)))
		defer bat.Clean(mp)
		var visited []int
		require.NoError(t, h.forEachSnapshotRow(t.Context(), bat, &scan, func(row int) error {
			visited = append(visited, row)
			return nil
		}))
		require.Equal(t, boundary.wantRows, visited)
	}

	wantErr := errors.New("snapshot tombstones unavailable")
	afterVisibility.err = wantErr
	_, err = visibleStateSharedBlockRows(
		t.Context(), before.GetBlockInfoSlice(), after.GetBlockInfoSlice(), beforeVisibility, afterVisibility,
	)
	require.ErrorIs(t, err, wantErr)
}

func TestVisibleStateChangesHandleRejectsInvalidRowIDs(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})

	t.Run("insert has null rowid", func(t *testing.T) {
		h := newRetainedRowIDChangesHandle(mp)
		after := makeNullableRowIDBatch(t, mp, true)
		t.Cleanup(func() {
			after.Clean(mp)
		})
		h.afterScan.readers = []engine.Reader{&scriptedReader{batches: []*batch.Batch{after}}}
		t.Cleanup(func() {
			require.NoError(t, h.Close())
		})

		data, tombstone, _, err := h.Next(context.Background(), mp)
		require.ErrorContains(t, err, "null rowid")
		require.Nil(t, data)
		require.Nil(t, tombstone)
	})

	t.Run("delete has invalid rowid", func(t *testing.T) {
		h := newRetainedRowIDChangesHandle(mp)
		pk := types.EncodeValue(int32(1), types.T_int32)
		wrongRowID := []byte{1, 0, 0, 0, 1}
		require.NoError(t, h.beforeRows.PutBatch(t.Context(),
			[]engine.VisibleStateEntry{{Key: pk, ValueSize: len(wrongRowID)}},
			func(_ int, dst io.Writer) error {
				_, err := dst.Write(wrongRowID)
				return err
			}))
		t.Cleanup(func() {
			require.NoError(t, h.Close())
		})

		data, tombstone, _, err := h.Next(context.Background(), mp)
		require.ErrorContains(t, err, "invalid rowid")
		require.Nil(t, data)
		require.Nil(t, tombstone)
	})
}

func TestVisibleStateChangesHandleNext(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() {
		mpool.DeleteMPool(mp)
	})

	h := newInt32VisibleStateHandle(mp, false, 16)

	before := makeInt32Batch(t, mp, [][2]int32{
		{1, 10},
		{2, 20},
	})
	defer before.Clean(mp)
	putVisibleStateBatch(t, h, before, &h.beforeScan)

	after := makeInt32Batch(t, mp, [][2]int32{
		{1, 11},
		{3, 30},
	})
	defer after.Clean(mp)
	h.afterScan.readers = []engine.Reader{&scriptedReader{batches: []*batch.Batch{after}}}

	data, tombstone, hint, err := h.Next(context.Background(), mp)
	require.NoError(t, err)
	require.Equal(t, engine.ChangesHandle_Tail_done, hint)
	require.NotNil(t, data)
	require.NotNil(t, tombstone)
	defer data.Clean(mp)
	defer tombstone.Clean(mp)

	require.Equal(t, []int32{1, 3}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[0]))
	require.Equal(t, []int32{11, 30}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[1]))
	require.Equal(t, []int32{1, 2}, vector.MustFixedColWithTypeCheck[int32](tombstone.Vecs[0]))
	require.Equal(t, []types.TS{h.end, h.end}, vector.MustFixedColWithTypeCheck[types.TS](data.Vecs[2]))
	require.Equal(t, []types.TS{h.end, h.end}, vector.MustFixedColWithTypeCheck[types.TS](tombstone.Vecs[1]))

	data, tombstone, hint, err = h.Next(context.Background(), mp)
	require.NoError(t, err)
	require.Equal(t, engine.ChangesHandle_Tail_done, hint)
	require.Nil(t, data)
	require.Nil(t, tombstone)
}

func TestVisibleStateChangesHandleIgnoresCompactionRowIDRewrite(t *testing.T) {
	for _, mode := range []struct {
		name    string
		spooled bool
	}{
		{name: "streamed"},
		{name: "spooled", spooled: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			mp := mpool.MustNewZeroNoFixed()
			t.Cleanup(func() {
				mpool.DeleteMPool(mp)
			})

			h := newRetainedRowIDChangesHandle(mp)
			h.end = types.BuildTS(20, 0)

			beforeRowIDs := []types.Rowid{
				types.BuildTestRowid(1, 1),
				types.BuildTestRowid(1, 2),
				types.BuildTestRowid(1, 4),
			}
			before := makeVisibleStateBatch(t, mp, beforeRowIDs, [][2]int32{
				{1, 10},
				{2, 20},
				{4, 40},
			})
			defer before.Clean(mp)
			putVisibleStateBatch(t, h, before, &h.beforeScan)

			afterRowIDs := []types.Rowid{
				types.BuildTestRowid(2, 1),
				types.BuildTestRowid(2, 2),
				types.BuildTestRowid(2, 3),
			}
			after := makeVisibleStateBatch(t, mp, afterRowIDs, [][2]int32{
				{1, 10}, // unchanged payload, rewritten physical rowid
				{2, 21}, // update
				{3, 30}, // insert
			})
			defer after.Clean(mp)
			after.Vecs[2].GetNulls().Add(2)
			h.afterScan.readers = []engine.Reader{&scriptedReader{batches: []*batch.Batch{after}}}
			if mode.spooled {
				h.afterSpool = newTestVisibleStateStore()
				h.spoolWindowRows = int(h.coarseMaxRow)
				_, err := h.loadVisibleRows(t.Context(), &h.afterScan, h.afterSpool)
				require.NoError(t, err)
			}
			t.Cleanup(func() { require.NoError(t, h.Close()) })

			data, tombstone, hint, err := h.Next(context.Background(), mp)
			require.NoError(t, err)
			require.Equal(t, engine.ChangesHandle_Tail_done, hint)
			require.NotNil(t, data)
			require.NotNil(t, tombstone)
			defer data.Clean(mp)
			defer tombstone.Clean(mp)

			require.Equal(t, afterRowIDs[1:], vector.MustFixedColWithTypeCheck[types.Rowid](data.Vecs[0]))
			require.Equal(t, []int32{2, 3}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[1]))
			require.Equal(t, int32(21), vector.GetFixedAtNoTypeCheck[int32](data.Vecs[2], 0))
			require.True(t, data.Vecs[2].IsNull(1))
			require.Equal(t, []types.TS{h.end, h.end}, vector.MustFixedColWithTypeCheck[types.TS](data.Vecs[3]))

			require.Equal(t, []types.Rowid{beforeRowIDs[1], beforeRowIDs[2]}, vector.MustFixedColWithTypeCheck[types.Rowid](tombstone.Vecs[0]))
			require.Equal(t, []int32{2, 4}, vector.MustFixedColWithTypeCheck[int32](tombstone.Vecs[1]))
			require.Equal(t, []types.TS{h.end, h.end}, vector.MustFixedColWithTypeCheck[types.TS](tombstone.Vecs[2]))
		})
	}
}

func TestVisibleStateChangesHandleProjectsHistoricalSchema(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })

	beforeDef := makeVisibleStateTableDef(true, true)
	afterDef := makeVisibleStateTableDef(true, true)
	afterDef.Cols = append(afterDef.Cols[:2], append([]*pbplan.ColDef{{
		Name: "branch_only", Typ: pbplan.Type{Id: int32(types.T_int32)}, Seqnum: 2,
	}}, afterDef.Cols[2:]...)...)

	h := &VisibleStateChangesHandle{
		end: types.BuildTS(70, 0), coarseMaxRow: 16, mp: mp,
		beforeScan: visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		afterScan:  visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		beforeRows: newTestVisibleStateStore(),
	}
	require.NoError(t, h.initSchema(beforeDef, afterDef))
	require.Equal(t, []string{catalog.Row_ID, "id", "v"}, h.beforeScan.attrs)
	require.Equal(t, []int{1, 2}, h.beforeScan.compareIdxes)
	require.Equal(t, []int{1, 3}, h.afterScan.compareIdxes)

	before := makeVisibleStateBatch(t, mp,
		[]types.Rowid{types.BuildTestRowid(1, 1), types.BuildTestRowid(1, 2)},
		[][2]int32{{1, 10}, {2, 20}},
	)
	after := makeSchemaEvolutionBatch(t, mp, [][3]int32{{1, 7, 10}, {2, 7, 21}})
	t.Cleanup(func() {
		before.Clean(mp)
		after.Clean(mp)
	})
	putVisibleStateBatch(t, h, before, &h.beforeScan)
	h.afterScan.readers = []engine.Reader{&scriptedReader{batches: []*batch.Batch{after}}}
	t.Cleanup(func() { require.NoError(t, h.Close()) })

	data, tombstone, _, err := h.Next(context.Background(), mp)
	require.NoError(t, err)
	require.Len(t, data.Vecs, 4)
	require.Equal(t, []int32{2}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[0]))
	require.Equal(t, []int32{7}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[1]))
	require.Equal(t, []int32{21}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[2]))
	require.Equal(t, []int32{2}, vector.MustFixedColWithTypeCheck[int32](tombstone.Vecs[0]))
	data.Clean(mp)
	tombstone.Clean(mp)
}

func TestVisibleStateChangesHandleCloseNilReceiver(t *testing.T) {
	var h *VisibleStateChangesHandle
	require.NotPanics(t, func() {
		_ = h.Close()
	})
}

func TestVisibleStateChangesHandleCloseNilMPoolAndTypedNilReader(t *testing.T) {
	var nilReader *scriptedReader
	h := &VisibleStateChangesHandle{
		mp:         nil,
		beforeRows: newTestVisibleStateStore(),
		pendingAfter: func() *batch.Batch {
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), nil)
			bat.SetRowCount(0)
			return bat
		}(),
		afterScan: visibleStateSnapshotScan{readers: []engine.Reader{nilReader}},
	}
	require.NotPanics(t, func() {
		_ = h.Close()
	})
	require.Nil(t, h.pendingAfter)
	require.Nil(t, h.beforeRows)
}

func makeInt32Batch(t *testing.T, mp *mpool.MPool, rows [][2]int32) *batch.Batch {
	t.Helper()

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
	for _, row := range rows {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], row[0], false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], row[1], false, mp))
	}
	bat.SetRowCount(len(rows))
	return bat
}

func makeVisibleStateBatch(
	t *testing.T,
	mp *mpool.MPool,
	rowIDs []types.Rowid,
	rows [][2]int32,
) *batch.Batch {
	t.Helper()
	require.Len(t, rowIDs, len(rows))

	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_int32.ToType(), mp)
	for i, row := range rows {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], rowIDs[i], false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], row[0], false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], row[1], false, mp))
	}
	bat.SetRowCount(len(rows))
	return bat
}

func makeSchemaEvolutionBatch(t *testing.T, mp *mpool.MPool, rows [][3]int32) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(4)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[3] = vector.NewVec(types.T_int32.ToType(), mp)
	for i, row := range rows {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.BuildTestRowid(2, int64(i+1)), false, mp))
		for col := range row {
			require.NoError(t, vector.AppendFixed(bat.Vecs[col+1], row[col], false, mp))
		}
	}
	bat.SetRowCount(len(rows))
	return bat
}

func makeVisibleStateTableDef(includePK, includeRowID bool) *pbplan.TableDef {
	cols := make([]*pbplan.ColDef, 0, 3)
	if includeRowID {
		cols = append(cols, &pbplan.ColDef{
			Name:   catalog.Row_ID,
			Typ:    pbplan.Type{Id: int32(types.T_Rowid)},
			Seqnum: objectio.SEQNUM_ROWID,
		})
	}
	cols = append(cols,
		&pbplan.ColDef{Name: "id", Typ: pbplan.Type{Id: int32(types.T_int32)}, Seqnum: 0},
		&pbplan.ColDef{Name: "v", Typ: pbplan.Type{Id: int32(types.T_int32)}, Seqnum: 1},
	)
	tblDef := &pbplan.TableDef{Cols: cols}
	if includePK {
		tblDef.Pkey = &pbplan.PrimaryKeyDef{PkeyColName: "id"}
	} else {
		tblDef.Pkey = &pbplan.PrimaryKeyDef{PkeyColName: "missing"}
	}
	return tblDef
}

func newVisibleStateMockTable(
	t *testing.T,
) (*txnTable, *mock_frontend.MockTxnOperator, *mock_frontend.MockEngine) {
	t.Helper()
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	eng := mock_frontend.NewMockEngine(ctrl)
	tbl := &txnTable{
		tableId: 42,
		db:      &txnDatabase{op: txnOp},
		eng:     eng,
	}
	return tbl, txnOp, eng
}

func newRetainedRowIDChangesHandle(mp *mpool.MPool) *VisibleStateChangesHandle {
	return &VisibleStateChangesHandle{
		end:          types.BuildTS(60, 0),
		coarseMaxRow: 16,
		mp:           mp,
		beforeScan: visibleStateSnapshotScan{
			attrs:        []string{catalog.Row_ID, "id", "v"},
			types:        []types.Type{types.T_Rowid.ToType(), types.T_int32.ToType(), types.T_int32.ToType()},
			compareIdxes: []int{1, 2}, pkIdx: 1, rowIDIdx: 0,
		},
		afterScan: visibleStateSnapshotScan{
			attrs:        []string{catalog.Row_ID, "id", "v"},
			types:        []types.Type{types.T_Rowid.ToType(), types.T_int32.ToType(), types.T_int32.ToType()},
			compareIdxes: []int{1, 2}, pkIdx: 1, rowIDIdx: 0,
		},
		dataScanIdxes: []int{1, 2},
		dataAttrs:     []string{"id", "v"},
		dataTypes:     []types.Type{types.T_int32.ToType(), types.T_int32.ToType()},
		pkType:        types.T_int32.ToType(),
		rowIDType:     types.T_Rowid.ToType(),
		retainRowID:   true,
		beforeRows:    newTestVisibleStateStore(),
	}
}

func newInt32VisibleStateHandle(mp *mpool.MPool, skipDeletes bool, maxRows uint32) *VisibleStateChangesHandle {
	scan := visibleStateSnapshotScan{
		attrs:        []string{"a", "b"},
		types:        []types.Type{types.T_int32.ToType(), types.T_int32.ToType()},
		compareIdxes: []int{0, 1}, pkIdx: 0, rowIDIdx: -1,
	}
	return &VisibleStateChangesHandle{
		end: types.BuildTS(30, 0), skipDeletes: skipDeletes,
		coarseMaxRow: maxRows, mp: mp,
		beforeScan: scan, afterScan: scan,
		dataScanIdxes: []int{0, 1}, dataAttrs: []string{"a", "b"},
		dataTypes: []types.Type{types.T_int32.ToType(), types.T_int32.ToType()},
		pkType:    types.T_int32.ToType(), beforeRows: newTestVisibleStateStore(),
	}
}

func putVisibleStateBatch(t *testing.T, h *VisibleStateChangesHandle, bat *batch.Batch, scan *visibleStateSnapshotScan) {
	t.Helper()
	_, err := h.putVisibleRows(t.Context(), bat, scan, h.beforeRows)
	require.NoError(t, err)
}

func makeNullableRowIDBatch(t *testing.T, mp *mpool.MPool, rowIDIsNull bool) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_int32.ToType(), mp)
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.BuildTestRowid(1, 1), rowIDIsNull, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[1], int32(1), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[2], int32(10), false, mp))
	bat.SetRowCount(1)
	return bat
}

func TestVisibleStateChangesHandleInstantAddColumn(t *testing.T) {
	for _, spooled := range []bool{false, true} {
		t.Run(map[bool]string{false: "streamed", true: "spooled"}[spooled], func(t *testing.T) {
			mp := mpool.MustNewZeroNoFixed()
			t.Cleanup(func() { mpool.DeleteMPool(mp) })

			beforeDef := makeVisibleStateTableDef(true, true)
			afterDef := makeVisibleStateTableDef(true, true)
			afterDef.FeatureFlag |= features.SchemaEvolved
			afterDef.Cols = append(afterDef.Cols, &pbplan.ColDef{
				Name:   "added",
				Typ:    pbplan.Type{Id: int32(types.T_int32)},
				Seqnum: 2,
			})

			h := &VisibleStateChangesHandle{
				end:          types.BuildTS(80, 0),
				coarseMaxRow: 16,
				mp:           mp,
				retainRowID:  true,
				beforeScan:   visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
				afterScan:    visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
				beforeRows:   newTestVisibleStateStore(),
			}
			require.NoError(t, h.initSchema(beforeDef, afterDef))
			require.Equal(t, []int{1, 2, -1}, h.beforeScan.compareIdxes)
			require.Equal(t, []int{1, 2, 3}, h.afterScan.compareIdxes)
			require.Equal(t, []int{1, 2, 3}, h.dataScanIdxes)
			require.False(t, h.sameBlockProjection(beforeDef, afterDef))

			beforeIDs := []types.Rowid{
				types.BuildTestRowid(1, 1),
				types.BuildTestRowid(1, 2),
				types.BuildTestRowid(1, 4),
			}
			before := makeVisibleStateBatch(t, mp, beforeIDs, [][2]int32{
				{1, 10}, // unchanged: added is NULL in both before (synthetic) and after
				{2, 20}, // updated: added changed from synthetic NULL to 99
				{4, 40}, // deleted
			})
			defer before.Clean(mp)
			putVisibleStateBatch(t, h, before, &h.beforeScan)

			after := batch.NewWithSize(4)
			defer after.Clean(mp)
			after.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
			after.Vecs[1] = vector.NewVec(types.T_int32.ToType(), mp)
			after.Vecs[2] = vector.NewVec(types.T_int32.ToType(), mp)
			after.Vecs[3] = vector.NewVec(types.T_int32.ToType(), mp)
			afterIDs := []types.Rowid{
				types.BuildTestRowid(2, 1),
				types.BuildTestRowid(2, 2),
				types.BuildTestRowid(2, 3),
			}
			for i, row := range []struct {
				id, v, added int32
				addedNull    bool
			}{
				{id: 1, v: 10, addedNull: true},
				{id: 2, v: 20, added: 99},
				{id: 3, v: 30, added: 77},
			} {
				require.NoError(t, vector.AppendFixed(after.Vecs[0], afterIDs[i], false, mp))
				require.NoError(t, vector.AppendFixed(after.Vecs[1], row.id, false, mp))
				require.NoError(t, vector.AppendFixed(after.Vecs[2], row.v, false, mp))
				require.NoError(t, vector.AppendFixed(after.Vecs[3], row.added, row.addedNull, mp))
			}
			after.SetRowCount(3)

			h.afterScan.readers = []engine.Reader{&scriptedReader{batches: []*batch.Batch{after}}}
			if spooled {
				h.afterSpool = newTestVisibleStateStore()
				h.spoolWindowRows = int(h.coarseMaxRow)
				_, err := h.loadVisibleRows(t.Context(), &h.afterScan, h.afterSpool)
				require.NoError(t, err)
			}
			t.Cleanup(func() { require.NoError(t, h.Close()) })

			data, tombstone, _, err := h.Next(t.Context(), mp)
			require.NoError(t, err)
			require.NotNil(t, data)
			require.NotNil(t, tombstone)
			defer data.Clean(mp)
			defer tombstone.Clean(mp)

			require.Equal(t, []types.Rowid{afterIDs[1], afterIDs[2]}, vector.MustFixedColWithTypeCheck[types.Rowid](data.Vecs[0]))
			require.Equal(t, []int32{2, 3}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[1]))
			require.Equal(t, []int32{20, 30}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[2]))
			require.Equal(t, []int32{99, 77}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[3]))
			require.Equal(t, []types.Rowid{beforeIDs[1], beforeIDs[2]}, vector.MustFixedColWithTypeCheck[types.Rowid](tombstone.Vecs[0]))
			require.Equal(t, []int32{2, 4}, vector.MustFixedColWithTypeCheck[int32](tombstone.Vecs[1]))
		})
	}
}

func TestVisibleStateChangesHandleLosslessVarlenaWidening(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })

	makeVarDef := func(width int32) *pbplan.TableDef {
		return &pbplan.TableDef{
			Cols: []*pbplan.ColDef{
				{Name: catalog.Row_ID, Typ: pbplan.Type{Id: int32(types.T_Rowid)}, Seqnum: objectio.SEQNUM_ROWID},
				{Name: "id", Typ: pbplan.Type{Id: int32(types.T_varchar), Width: width}, Seqnum: 0},
				{Name: "v", Typ: pbplan.Type{Id: int32(types.T_varchar), Width: width}, Seqnum: 1},
			},
			Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "id"},
		}
	}
	beforeDef := makeVarDef(10)
	afterDef := makeVarDef(20)

	h := &VisibleStateChangesHandle{
		end:          types.BuildTS(90, 0),
		coarseMaxRow: 16,
		mp:           mp,
		beforeScan:   visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		afterScan:    visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		beforeRows:   newTestVisibleStateStore(),
	}
	require.NoError(t, h.initSchema(beforeDef, afterDef))
	require.Equal(t, []int{1, 2}, h.beforeScan.compareIdxes)
	require.Equal(t, []int{1, 2}, h.afterScan.compareIdxes)

	makeVarBatch := func(width int32, rows [][2]string) *batch.Batch {
		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.New(types.T_varchar, width, 0), mp)
		bat.Vecs[2] = vector.NewVec(types.New(types.T_varchar, width, 0), mp)
		for i, r := range rows {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.BuildTestRowid(1, int64(i+1)), false, mp))
			require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(r[0]), false, mp))
			require.NoError(t, vector.AppendBytes(bat.Vecs[2], []byte(r[1]), false, mp))
		}
		bat.SetRowCount(len(rows))
		return bat
	}
	before := makeVarBatch(10, [][2]string{{"k1", "same"}, {"k2", "old"}})
	after := makeVarBatch(20, [][2]string{{"k1", "same"}, {"k2", "0123456789abcdef"}})
	defer before.Clean(mp)
	defer after.Clean(mp)
	putVisibleStateBatch(t, h, before, &h.beforeScan)
	h.afterScan.readers = []engine.Reader{&scriptedReader{batches: []*batch.Batch{after}}}
	t.Cleanup(func() { require.NoError(t, h.Close()) })

	data, tombstone, _, err := h.Next(t.Context(), mp)
	require.NoError(t, err)
	require.NotNil(t, data)
	require.NotNil(t, tombstone)
	defer data.Clean(mp)
	defer tombstone.Clean(mp)
	require.Equal(t, 1, data.RowCount())
	require.Equal(t, "k2", data.Vecs[0].GetStringAt(0))
	require.Equal(t, "0123456789abcdef", data.Vecs[1].GetStringAt(0))
	require.Equal(t, 1, tombstone.RowCount())
	require.Equal(t, "k2", tombstone.Vecs[0].GetStringAt(0))

	// Round 5 M01: MERGE selector pushdown (LoadSelector with >8192 keys) enforces
	// strict endpoint ProbeType equality (*pk.GetType() == h.pkType); beforeScan's
	// pre-widening VARCHAR(10) PK vector must be shallow-aligned to VARCHAR(20)
	// before invoking h.selectRows so both snapshots filter identically without
	// "key vector type mismatch".
	makeTypedVarBatch := func(typ types.Type, rows [][2]string) *batch.Batch {
		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(typ, mp)
		bat.Vecs[2] = vector.NewVec(typ, mp)
		for i, r := range rows {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.BuildTestRowid(1, int64(i+1)), false, mp))
			require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(r[0]), false, mp))
			require.NoError(t, vector.AppendBytes(bat.Vecs[2], []byte(r[1]), false, mp))
		}
		bat.SetRowCount(len(rows))
		return bat
	}
	selH := &VisibleStateChangesHandle{
		end:          types.BuildTS(90, 0),
		coarseMaxRow: 16,
		mp:           mp,
		beforeScan:   visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		afterScan:    visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		beforeRows:   newTestVisibleStateStore(),
	}
	require.NoError(t, selH.initSchema(beforeDef, afterDef))
	selBefore := makeTypedVarBatch(selH.beforeScan.types[1], [][2]string{{"k1", "same"}, {"k2", "old"}, {"k3", "ignored"}})
	selAfter := makeTypedVarBatch(selH.afterScan.types[1], [][2]string{{"k1", "same"}, {"k2", "0123456789abcdef"}, {"k3", "ignored_changed"}})
	defer selBefore.Clean(mp)
	defer selAfter.Clean(mp)
	var selectorCalls int
	selCtx := engine.WithVisibleStateKeyScope(t.Context(), engine.VisibleStateKeyScope{
		ProbeType: selH.pkType,
		LoadSelector: func(context.Context) (engine.VisibleStateRowSelector, error) {
			return func(pk *vector.Vector) ([]int64, error) {
				selectorCalls++
				if *pk.GetType() != selH.pkType {
					return nil, moerr.NewInvalidInputNoCtxf("key vector type mismatch at column 0: %s", pk.GetType())
				}
				var matched []int64
				for i := range pk.Length() {
					if v := pk.GetStringAt(i); v == "k1" || v == "k2" {
						matched = append(matched, int64(i))
					}
				}
				return matched, nil
			}, nil
		},
	})
	require.NoError(t, selH.initPrimaryKeys(selCtx))
	require.NotNil(t, selH.selectRows)
	putVisibleStateBatch(t, selH, selBefore, &selH.beforeScan)
	selH.afterScan.readers = []engine.Reader{&scriptedReader{batches: []*batch.Batch{selAfter}}}
	t.Cleanup(func() { require.NoError(t, selH.Close()) })
	selData, selTomb, _, err := selH.Next(selCtx, mp)
	require.NoError(t, err)
	require.NotNil(t, selData)
	require.NotNil(t, selTomb)
	defer selData.Clean(mp)
	defer selTomb.Clean(mp)
	require.Equal(t, 2, selectorCalls, "both beforeScan (VARCHAR(10)) and afterScan (VARCHAR(20)) must invoke selectRows")
	require.Equal(t, 1, selData.RowCount())
	require.Equal(t, "k2", selData.Vecs[0].GetStringAt(0))
	require.Equal(t, "0123456789abcdef", selData.Vecs[1].GetStringAt(0))
	require.Equal(t, 1, selTomb.RowCount())
	require.Equal(t, "k2", selTomb.Vecs[0].GetStringAt(0))
	// Original beforeScan batch vector type must remain untouched.
	require.Equal(t, int32(10), selBefore.Vecs[1].GetType().Width)

	// Cross-Oid PK change (VARCHAR -> CHAR) must still be rejected.
	badAfter := makeVarDef(20)
	badAfter.Cols[1].Typ.Id = int32(types.T_char)
	bad := &VisibleStateChangesHandle{
		beforeScan: visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		afterScan:  visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
	}
	require.ErrorContains(t, bad.initSchema(beforeDef, badAfter), "primary key lineage changed")

	// Narrowing, charset change, collation version change, and negative
	// widths must be rejected by isVisibleStateComparableType (M2).
	v10 := types.New(types.T_varchar, 10, 0)
	v20 := types.New(types.T_varchar, 20, 0)
	require.True(t, isVisibleStateComparableType(v10, v20))
	require.False(t, isVisibleStateComparableType(v20, v10), "narrowing must be rejected")

	v20Unicode := v20
	v20Unicode.Charset = types.CharsetUTF8MB4UnicodeCI
	require.False(t, isVisibleStateComparableType(v10, v20Unicode), "charset change must be rejected")

	v20CollVer := v20
	v20CollVer.CollationVersion = 1
	require.False(t, isVisibleStateComparableType(v10, v20CollVer), "collation version change must be rejected")

	vZero := types.New(types.T_varchar, 0, 0)
	require.True(t, isVisibleStateComparableType(vZero, v20))
	require.False(t, isVisibleStateComparableType(types.New(types.T_varchar, -1, 0), v20))
	require.False(t, isVisibleStateComparableType(v20, vZero))
	require.True(t, isVisibleStateComparableType(vZero, vZero), "identical zero-width types remain comparable")

	// BINARY/VARBINARY widening with a simultaneous Charset change must be rejected (M02).
	for _, oid := range []types.T{types.T_binary, types.T_varbinary} {
		b10 := types.New(oid, 10, 0)
		b20 := types.New(oid, 20, 0)
		require.True(t, isVisibleStateComparableType(b10, b20))
		b20Charset := b20
		b20Charset.Charset = types.CharsetUTF8MB4UnicodeCI
		require.False(t, isVisibleStateComparableType(b10, b20Charset), "binary/varbinary charset change must be rejected")
	}

	// ENUM domain encoding (CollationVersion) and collation (Charset) changes must
	// be rejected for both ordinary columns and PK lineage (M02).
	enumBefore := types.New(types.T_enum, 0, 0)
	enumAfterEncoding := enumBefore
	enumAfterEncoding.CollationVersion = 1
	require.False(t, isVisibleStateComparableType(enumBefore, enumAfterEncoding), "ENUM encoding change must be rejected")

	enumAfterCharset := enumBefore
	enumAfterCharset.Charset = types.CharsetUTF8MB4UnicodeCI
	require.False(t, isVisibleStateComparableType(enumBefore, enumAfterCharset), "ENUM collation change must be rejected")

	makeEnumPKDef := func(typ types.Type) *pbplan.TableDef {
		return &pbplan.TableDef{
			Cols: []*pbplan.ColDef{
				{Name: catalog.Row_ID, Typ: pbplan.Type{Id: int32(types.T_Rowid)}, Seqnum: objectio.SEQNUM_ROWID},
				{Name: "id", Typ: typ.PlanType(), Seqnum: 0},
				{Name: "e", Typ: typ.PlanType(), Seqnum: 1},
			},
			Pkey: &pbplan.PrimaryKeyDef{PkeyColName: "id"},
		}
	}
	enumBadPK := &VisibleStateChangesHandle{
		beforeScan: visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		afterScan:  visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
	}
	require.ErrorContains(t, enumBadPK.initSchema(makeEnumPKDef(enumBefore), makeEnumPKDef(enumAfterCharset)), "primary key lineage changed")
	enumBadEnc := &VisibleStateChangesHandle{
		beforeScan: visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		afterScan:  visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
	}
	require.ErrorContains(t, enumBadEnc.initSchema(makeEnumPKDef(enumBefore), makeEnumPKDef(enumAfterEncoding)), "primary key lineage changed")
}
