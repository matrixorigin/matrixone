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
	onPut    func(int)
	onProbe  func([][]byte)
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
	if s.onPut != nil {
		s.onPut(len(entries))
	}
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
	if s.onProbe != nil {
		s.onProbe(keys)
	}
	for i, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		value, ok := s.rows[string(key)]
		if !ok {
			continue
		}
		if err := found(i, value); err != nil {
			return err
		}
		delete(s.rows, string(key))
	}
	return nil
}

func (s *testVisibleStateStore) Drain(ctx context.Context, max int, visit func(key, value []byte) (bool, error)) (int, error) {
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
		consume, err := visit([]byte(key), s.rows[key])
		if err != nil || !consume {
			return i, err
		}
		delete(s.rows, key)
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
	limit      int64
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
	if r.limit > 0 && r.reserved+bytes > r.limit {
		return moerr.NewMPoolCapacityNoCtxf("snapshot window exceeds budget")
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
				keys := vector.NewVec(types.T_int32.ToType())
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

func TestVisibleStateChangesHandleNextError(t *testing.T) {
	for _, failure := range []string{"reader", "reservation"} {
		t.Run(failure, func(t *testing.T) {
			mp := mpool.MustNewZeroNoFixed()
			defer mpool.DeleteMPool(mp)
			defer func() { require.Zero(t, mp.CurrNB()) }()
			h := newInt32VisibleStateHandle(mp, false, 1)
			defer func() { require.NoError(t, h.Close()) }()
			reader := &scriptedReader{}
			h.afterScan.readers = []engine.Reader{reader}
			wantErr := errors.New("snapshot failed")
			if failure == "reader" {
				reader.readErr = wantErr
			} else {
				src := makeInt32Batch(t, mp, [][2]int32{{1, 10}, {2, 20}})
				defer src.Clean(mp)
				reader.batches = []*batch.Batch{src}
				h.resources.(*testVisibleStateResources).reserveErr = wantErr
			}
			live := mp.CurrNB()
			data, tombstone, _, err := h.Next(t.Context(), mp)
			require.ErrorIs(t, err, wantErr)
			require.Nil(t, data)
			require.Nil(t, tombstone)
			require.Equal(t, live, mp.CurrNB())
		})
	}
}

func TestVisibleStateChangesHandleSpillWindowRetainsRowsWhenBudgetIsFull(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	resources := newTestVisibleStateResources()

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

	// Deny the second after batch while the first is still reserved.
	resources.reserveErr = moerr.NewMPoolCapacityNoCtxf("window budget reached")
	resources.failAt = resources.reserveCnt + 2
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

func TestVisibleStateChangesHandleFirstWindow(t *testing.T) {
	for _, tc := range []struct {
		name    string
		room    int64
		maxRows uint32
		cancel  bool
	}{
		{"admitted", mpool.MB, 1, false},
		{"partial", 2 * visibleStateProbeBytes, 4, false},
		{"occupied", 0, 1, false},
		{"occupied large output", 0, 4, false},
		{"cancel admitted", mpool.MB, 1, true},
		{"cancel occupied", 0, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZeroNoFixed()
			defer mpool.DeleteMPool(mp)
			defer func() { require.Zero(t, mp.CurrNB()) }()
			h := newInt32VisibleStateHandle(mp, false, tc.maxRows)
			budget := newTestVisibleStateResources()
			budget.limit = mpool.MB
			initial := budget.limit - tc.room
			budget.reserved = initial
			h.resources, h.beforeRows = budget, budget.store
			defer func() {
				require.NoError(t, h.Close())
				require.Equal(t, initial, budget.reserved)
			}()
			h.pkType = types.T_varchar.ToType()
			h.beforeScan.types[0], h.afterScan.types[0], h.dataTypes[0] = h.pkType, h.pkType, h.pkType
			src := newVisibleStateScanBatch(&h.afterScan)
			defer src.Clean(mp)
			for i := range 4 {
				key := bytes.Repeat([]byte{byte(i + 1)}, 4*mpool.KB)
				require.NoError(t, vector.AppendBytes(src.Vecs[0], key, false, mp))
				require.NoError(t, vector.AppendFixed(src.Vecs[1], int32(i), false, mp))
			}
			src.SetRowCount(4)
			// Skip the first row, keep one unchanged row and update the last two.
			h.selectRows = func(pk *vector.Vector) ([]int64, error) {
				if pk.Length() > 1 {
					require.GreaterOrEqual(t, budget.reserved-initial, int64(len(pk.GetArea())))
				}
				rows := make([]int64, 0, pk.Length())
				for i := range pk.Length() {
					if pk.GetBytesAt(i)[0] != 1 {
						rows = append(rows, int64(i))
					}
				}
				return rows, nil
			}
			budget.store.onPut = func(rows int) {
				if rows > 1 {
					require.GreaterOrEqual(t, budget.reserved-initial, int64(rows)*visibleStateProbeBytes)
				}
			}
			putVisibleStateBatch(t, h, src, &h.beforeScan)
			require.Equal(t, initial, budget.reserved)
			values := vector.MustFixedColWithTypeCheck[int32](src.Vecs[1])
			values[2], values[3] = 12, 13
			h.afterScan.readers = []engine.Reader{&scriptedReader{batches: []*batch.Batch{src}}}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var probed []byte
			var largest int
			budget.store.onProbe = func(keys [][]byte) {
				charged := budget.reserved - initial
				require.LessOrEqual(t, charged, tc.room)
				if tc.room >= int64(src.Allocated()) {
					require.GreaterOrEqual(t, charged, int64(src.Allocated()))
				} else if len(keys) > 1 {
					require.GreaterOrEqual(t, charged, int64(len(keys))*visibleStateProbeBytes)
				}
				largest = max(largest, len(keys))
				for _, key := range keys {
					probed = append(probed, key[0])
				}
			}
			live := mp.CurrNB()
			read := func(want ...int) {
				t.Helper()
				data, tombstone, _, err := h.Next(ctx, mp)
				if data != nil {
					defer data.Clean(mp)
				}
				if tombstone != nil {
					defer tombstone.Clean(mp)
				}
				require.ErrorIs(t, err, ctx.Err())
				if len(want) == 0 {
					require.Nil(t, data)
					require.Nil(t, tombstone)
					require.Equal(t, initial, budget.reserved)
					require.Equal(t, live, mp.CurrNB())
					return
				}
				require.NotNil(t, data)
				require.NotNil(t, tombstone)
				require.Equal(t, len(want), data.RowCount())
				require.Equal(t, len(want), tombstone.RowCount())
				for row, i := range want {
					require.Equal(t, int32(i+10), vector.GetFixedAtNoTypeCheck[int32](data.Vecs[1], row))
					for _, out := range []*batch.Batch{data, tombstone} {
						require.Equal(t, src.Vecs[0].GetBytesAt(i), out.Vecs[0].GetBytesAt(row))
					}
				}
			}
			if tc.maxRows == 1 {
				read(2)
				if tc.cancel {
					cancel() // Next still owns queued changes or an unfinished input.
				} else {
					read(3)
				}
			} else {
				read(2, 3)
			}
			read()
			if !tc.cancel {
				require.Equal(t, []byte{2, 3, 4}, probed)
				require.Equal(t, tc.room > 0, largest > 1)
			}
		})
	}
}

func TestVisibleStateChangesHandleChargesSpooledReadback(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	h := newInt32VisibleStateHandle(mp, true, 1)
	defer func() { require.NoError(t, h.Close()) }()
	h.afterSpool = newTestVisibleStateStore()
	h.spoolWindowRows = 3
	payload := bytes.Repeat([]byte("a"), 8*mpool.KB)
	limit := int64(len(payload) + 2*mpool.KB)
	resources := &testVisibleStateResources{limit: limit}
	h.resources = resources

	valueType := types.T_varchar.ToType()
	h.afterScan.types[1] = valueType
	h.dataTypes[1] = valueType
	after := newVisibleStateScanBatch(&h.afterScan)
	defer after.Clean(mp)
	for _, key := range []int32{1, 2, 3} {
		require.NoError(t, vector.AppendFixed(after.Vecs[0], key, false, mp))
		require.NoError(t, vector.AppendBytes(after.Vecs[1], payload, false, mp))
	}
	after.SetRowCount(after.Vecs[0].Length())
	_, err := h.putVisibleRows(t.Context(), after, &h.afterScan, h.afterSpool)
	require.NoError(t, err)

	var during int64
	h.beforeRows.(*testVisibleStateStore).onProbe = func(_ [][]byte) { during = resources.reserved }
	for _, key := range []int32{1, 2, 3} {
		during = -1
		resources.limit = limit
		if key == 2 {
			// The row must still reach the output while the budget cannot
			// admit any copied payload.
			resources.limit = 1
		}
		data, tombstone, _, err := h.Next(t.Context(), mp)
		require.NoError(t, err)
		require.Nil(t, tombstone)
		require.NotNil(t, data)
		require.Equal(t, key, vector.GetFixedAtNoTypeCheck[int32](data.Vecs[0], 0))
		require.Equal(t, payload, data.Vecs[1].GetBytesAt(0))
		data.Clean(mp)
		require.Equal(t, int64(3-key), h.afterSpool.Len())
		if key == 2 {
			require.Zero(t, during)
		} else {
			require.GreaterOrEqual(t, during, int64(len(payload)))
			require.LessOrEqual(t, during, resources.limit)
		}
		require.Zero(t, resources.reserved)
	}
	data, tombstone, _, err := h.Next(t.Context(), mp)
	require.NoError(t, err)
	require.Nil(t, data)
	require.Nil(t, tombstone)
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

			require.Equal(t, []string{"__mo_rowid", "id", "v", objectio.DefaultCommitTS_Attr}, data.Attrs)
			require.Equal(t, afterRowIDs[1:], vector.MustFixedColWithTypeCheck[types.Rowid](data.Vecs[0]))
			require.Equal(t, []int32{2, 3}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[1]))
			require.Equal(t, int32(21), vector.GetFixedAtNoTypeCheck[int32](data.Vecs[2], 0))
			require.True(t, data.Vecs[2].IsNull(1))
			require.Equal(t, []types.TS{h.end, h.end}, vector.MustFixedColWithTypeCheck[types.TS](data.Vecs[3]))

			require.Equal(t, []string{"__mo_rowid", objectio.TombstoneAttr_PK_Attr, objectio.DefaultCommitTS_Attr}, tombstone.Attrs)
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
	beforeDef.TblId = 29
	afterDef := makeVisibleStateTableDef(true, true)
	afterDef.TblId = 30
	afterDef.Cols[1].Seqnum = 1
	afterDef.Cols[2].Seqnum = 2
	afterDef.Cols = append(afterDef.Cols[:1], append([]*pbplan.ColDef{{
		Name: "branch_only", Typ: pbplan.Type{Id: int32(types.T_int32)}, Seqnum: 0,
	}}, afterDef.Cols[1:]...)...)

	h := &VisibleStateChangesHandle{
		end: types.BuildTS(70, 0), coarseMaxRow: 16, mp: mp,
		beforeScan: visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		afterScan:  visibleStateSnapshotScan{pkIdx: -1, rowIDIdx: -1},
		beforeRows: newTestVisibleStateStore(),
		resources:  newTestVisibleStateResources(),
	}
	require.NoError(t, h.initSchema(beforeDef, afterDef))

	before := makeVisibleStateBatch(t, mp,
		[]types.Rowid{types.BuildTestRowid(1, 1), types.BuildTestRowid(1, 2)},
		[][2]int32{{1, 7}, {2, 7}},
	)
	after := makeSchemaEvolutionBatch(t, mp, [][3]int32{{1, 7, 7}, {2, 7, 9}})
	after.Attrs[1], after.Attrs[2] = after.Attrs[2], after.Attrs[1]
	after.Vecs[1], after.Vecs[2] = after.Vecs[2], after.Vecs[1]
	t.Cleanup(func() {
		before.Clean(mp)
		after.Clean(mp)
	})
	putVisibleStateBatch(t, h, before, &h.beforeScan)
	h.afterScan.readers = []engine.Reader{&scriptedReader{batches: []*batch.Batch{after}}}
	t.Cleanup(func() { require.NoError(t, h.Close()) })

	data, tombstone, _, err := h.Next(context.Background(), mp)
	require.NoError(t, err)
	require.NotNil(t, data)
	require.NotNil(t, tombstone)
	require.Equal(t, []string{"branch_only", "id", "v", objectio.DefaultCommitTS_Attr}, data.Attrs)
	require.Equal(t, []int32{7}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[0]))
	require.Equal(t, []int32{2}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[1]))
	require.Equal(t, []int32{9}, vector.MustFixedColWithTypeCheck[int32](data.Vecs[2]))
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
			bat.SetAttributes([]string{"a"})
			bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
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
	bat.SetAttributes([]string{"a", "b"})
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType())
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
	bat.SetAttributes([]string{"__mo_rowid", "id", "v"})
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType())
	bat.Vecs[2] = vector.NewVec(types.T_int32.ToType())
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
	bat.SetAttributes([]string{catalog.Row_ID, "id", "branch_only", "v"})
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType())
	bat.Vecs[2] = vector.NewVec(types.T_int32.ToType())
	bat.Vecs[3] = vector.NewVec(types.T_int32.ToType())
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
		resources:     newTestVisibleStateResources(),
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
		resources: newTestVisibleStateResources(),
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
	bat.SetAttributes([]string{catalog.Row_ID, "id", "v"})
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType())
	bat.Vecs[2] = vector.NewVec(types.T_int32.ToType())
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.BuildTestRowid(1, 1), rowIDIsNull, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[1], int32(1), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[2], int32(10), false, mp))
	bat.SetRowCount(1)
	return bat
}
