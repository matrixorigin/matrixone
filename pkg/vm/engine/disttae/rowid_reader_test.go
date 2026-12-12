// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package disttae

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestRowIDReaderValuePreservesNull(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer mpool.DeleteMPool(mp)
	vec := vector.NewVec(types.T_float64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(vec, 0.0, true, mp))
	require.NoError(t, vector.AppendFixed(vec, 20.0, false, mp))

	require.Nil(t, rowIDReaderValue(vec, 0))
	require.Equal(t, 20.0, rowIDReaderValue(vec, 1))
	vec.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestRowIDReaderValueHandlesConstVectors(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer mpool.DeleteMPool(mp)
	constant, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("constant"), 2, mp)
	require.NoError(t, err)
	require.Equal(t, []byte("constant"), rowIDReaderValue(constant, 1))
	constant.Free(mp)

	constNull := vector.NewConstNull(types.T_varchar.ToType(), 2, mp)
	require.Nil(t, rowIDReaderValue(constNull, 1))
	constNull.Free(mp)
	require.Zero(t, mp.CurrNB())
}

func TestRowIDReaderRejectsOversizedVariableValueBeforeCharging(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer mpool.DeleteMPool(mp)
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	defer vec.Free(mp)
	value := []byte(strings.Repeat("x", engine.MaxRowIDReadBytes/2+1))
	require.NoError(t, vector.AppendBytes(vec, value, false, mp))
	budget := &engine.RowIDReadBudget{RemainingBytes: engine.MaxRowIDReadBytes}
	_, err := copyRowIDReaderRow([]*vector.Vector{vec}, 0, budget)
	require.ErrorIs(t, err, engine.ErrRowIDReadLimit)
	require.Equal(t, engine.MaxRowIDReadBytes, budget.RemainingBytes)
}

func TestRowIDReaderOwnsVariableValuesAndChargesBeforeCopy(t *testing.T) {
	mp := mpool.MustNew(t.Name())
	defer mpool.DeleteMPool(mp)
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(vec, []byte("before"), false, mp))
	owned, err := copyRowIDReaderRow([]*vector.Vector{vec}, 0, &engine.RowIDReadBudget{RemainingBytes: 268})
	require.NoError(t, err)
	copy(vec.GetBytesAt(0), []byte("after!"))
	vec.Free(mp)
	require.Equal(t, []byte("before"), owned[0])
	require.Zero(t, mp.CurrNB())
	tiny := &engine.RowIDReadBudget{RemainingBytes: 127}
	_, err = copyRowIDReaderRow(nil, 0, tiny)
	require.ErrorIs(t, err, engine.ErrRowIDReadLimit)
	require.Equal(t, 127, tiny.RemainingBytes)
	budget := &engine.RowIDReadBudget{RemainingBytes: 256}
	_, err = copyRowIDReaderRow(nil, 0, budget)
	require.NoError(t, err)
	_, err = copyRowIDReaderRow(nil, 0, budget)
	require.NoError(t, err)
	_, err = copyRowIDReaderRow(nil, 0, budget)
	require.ErrorIs(t, err, engine.ErrRowIDReadLimit)
}

func TestRowIDReaderHistoricalBlock(t *testing.T) {
	ctx := t.Context()
	tbl, proc := newViewPathTxnTable(t)
	tbl.proc.Store(proc)
	tbl.tableDef = &plan.TableDef{
		Cols:          []*plan.ColDef{{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}}},
		Name2ColIndex: map[string]int32{"id": 0},
	}
	fs, err := fileservice.NewMemoryFS(t.Name(), fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(ctx) })
	tbl.getTxn().engine.fs = fs
	state, err := tbl.getPartitionState(ctx)
	require.NoError(t, err)

	loc := writeOrderedScanObject(t, fs, 7)
	obj := objectio.ObjectEntry{CreateTime: types.BuildTS(10, 0)}
	require.NoError(t, objectio.SetObjectStatsLocation(&obj.ObjectStats, loc))
	require.NoError(t, objectio.SetObjectStatsRowCnt(&obj.ObjectStats, 1))
	require.NoError(t, objectio.SetObjectStatsBlkCnt(&obj.ObjectStats, 1))
	require.NoError(t, objectio.SetObjectStatsSize(&obj.ObjectStats, loc.Extent().Length()))
	require.NoError(t, state.HandleObjectEntry(ctx, fs, obj, false))
	block := obj.ConstructBlockId(0)
	diskID := types.NewRowid(&block, 0)
	deleted := types.BuildTS(25, 0)
	deleteSnapshotRow(t, proc.Mp(), state, diskID, deleted)

	reader := txnTableDelegate{origin: tbl}
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	read := func(ts types.TS, ids ...types.Rowid) ([][]any, error) {
		budget := &engine.RowIDReadBudget{RemainingBytes: engine.MaxRowIDReadBytes}
		return reader.ReadRowsByRowID(ctx, ids, ts, []string{"id"}, mp, budget)
	}
	measure := func() int64 {
		t.Helper()
		before := mp.Stats().NumAllocBytes.Load()
		rows, err := read(deleted.Prev(), diskID)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(7)}}, rows)
		require.Zero(t, mp.CurrNB())
		return mp.Stats().NumAllocBytes.Load() - before
	}
	baseline := measure()
	// Unrelated replay rows must not be materialized during a disk lookup.
	live := make([]testMaterializedSnapshotRow, 512)
	id := buildTestMaterializedSnapshotRowID(t, 0)
	for i := range live {
		id.SetRowOffset(uint32(i))
		live[i] = testMaterializedSnapshotRow{rowID: id, ts: types.BuildTS(15, 0), id: int64(i + 10)}
	}
	appendSnapshotRows(t, proc.Mp(), state, live)
	withReplay := measure()
	t.Logf("single disk lookup, mpool bytes before/after %d unrelated rows: %d/%d", len(live), baseline, withReplay)
	require.LessOrEqual(t, withReplay, baseline)
	rows, err := read(deleted.Prev(), diskID, live[0].rowID, diskID)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(7)}, {int64(10)}, {int64(7)}}, rows)
	rows, err = read(deleted, live[0].rowID, diskID)
	require.ErrorContains(t, err, "not found at snapshot")
	require.Nil(t, rows)
	_, err = read(obj.CreateTime.Prev(), diskID)
	require.ErrorContains(t, err, "not found at snapshot")
	_, err = reader.ReadRowsByRowID(ctx, []types.Rowid{diskID}, deleted.Prev(), []string{"id"}, mp,
		&engine.RowIDReadBudget{RemainingBytes: 1})
	require.ErrorIs(t, err, engine.ErrRowIDReadLimit)

	// A retired object with missing row counts still serves older snapshots.
	obj.DeleteTime = types.BuildTS(30, 0)
	require.NoError(t, objectio.SetObjectStatsRowCnt(&obj.ObjectStats, 0))
	require.NoError(t, state.HandleObjectEntry(ctx, fs, obj, false))
	rows, err = read(deleted.Prev(), diskID)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(7)}}, rows)
	require.Zero(t, mp.CurrNB())
}
