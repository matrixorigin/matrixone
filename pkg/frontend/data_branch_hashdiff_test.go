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

package frontend

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/panjf2000/ants/v2"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

func TestCompareRowInWrappedBatches(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	insertBatch := buildVisibleComparisonBatch(t, ses.proc.Mp(), [][]any{
		{int64(1), "same"},
		{int64(2), "tar"},
	})
	defer insertBatch.Clean(ses.proc.Mp())

	otherBatch := buildVisibleComparisonBatch(t, ses.proc.Mp(), [][]any{
		{int64(1), "same"},
		{int64(2), "base"},
	})
	defer otherBatch.Clean(ses.proc.Mp())

	cmp, err := compareRowInWrappedBatches(
		context.Background(),
		ses,
		tblStuff,
		0,
		0,
		true,
		batchWithKind{kind: diffDelete, batch: insertBatch},
		batchWithKind{kind: diffDelete, batch: otherBatch},
	)
	require.NoError(t, err)
	require.Zero(t, cmp)

	cmp, err = compareRowInWrappedBatches(
		context.Background(),
		ses,
		tblStuff,
		1,
		1,
		false,
		batchWithKind{kind: diffInsert, batch: insertBatch},
		batchWithKind{kind: diffInsert, batch: otherBatch},
	)
	require.NoError(t, err)
	require.NotZero(t, cmp)
}

func TestCompareTupleWithBatchRow(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	bat := buildVisibleComparisonBatch(t, ses.proc.Mp(), [][]any{{int64(1), "alice"}})
	defer bat.Clean(ses.proc.Mp())

	cmp, err := compareTupleWithBatchRow(
		tblStuff,
		types.Tuple{int64(2), []byte("alice"), []byte("h1")},
		bat,
		0,
		true, nil,
	)
	require.NoError(t, err)
	require.Zero(t, cmp)

	cmp, err = compareTupleWithBatchRow(
		tblStuff,
		types.Tuple{int64(2), []byte("alice"), []byte("h1")},
		bat,
		0,
		false, nil,
	)
	require.NoError(t, err)
	require.NotZero(t, cmp)

	cmp, err = compareTupleWithBatchRow(
		tblStuff,
		types.Tuple{int64(1), []byte("bob"), []byte("h1")},
		bat,
		0,
		true, nil,
	)
	require.NoError(t, err)
	require.NotZero(t, cmp)

	tblStuff.def.visibleIdxes = []int{2}
	_, err = compareTupleWithBatchRow(
		tblStuff,
		types.Tuple{int64(1), []byte("alice"), []byte("h1")},
		bat,
		0,
		false, nil,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "out of range")
}

func TestDataBranchUpdateRequiresNativeUpdate(t *testing.T) {
	ses := newValidateSession(t)
	mp := ses.proc.Mp()
	tblStuff := tableStuff{}
	tblStuff.def.colTypes = []types.Type{types.T_int64.ToType(), types.T_uint64.ToType()}
	tblStuff.def.indexedSpecialUpdateIdxes = []int{1}

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_uint64.ToType(), mp)
	defer bat.Clean(mp)
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[1], uint64(1), false, mp))
	bat.SetRowCount(1)

	requiresNativeUpdate, err := dataBranchUpdateRequiresNativeUpdateFromBatch(
		tblStuff, types.Tuple{int64(1), uint64(2)}, bat, 0,
	)
	require.NoError(t, err)
	require.True(t, requiresNativeUpdate)

	requiresNativeUpdate, err = dataBranchUpdateRequiresNativeUpdateFromBatch(
		tblStuff, types.Tuple{int64(1), uint64(1)}, bat, 0,
	)
	require.NoError(t, err)
	require.False(t, requiresNativeUpdate)

	requiresNativeUpdate, err = dataBranchUpdateRequiresNativeUpdateFromTuples(
		tblStuff, types.Tuple{int64(1), uint64(2)}, types.Tuple{int64(1), uint64(1)},
	)
	require.NoError(t, err)
	require.True(t, requiresNativeUpdate)

	requiresNativeUpdate, err = dataBranchUpdateRequiresNativeUpdateFromTuples(
		tblStuff, types.Tuple{int64(1), uint64(1)}, types.Tuple{int64(1), uint64(1)},
	)
	require.NoError(t, err)
	require.False(t, requiresNativeUpdate)
}

func TestSplitDataBranchBatchForNativeUpdate(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	bat := tblStuff.retPool.acquireRetBatch(tblStuff, false, ses.proc.Mp())
	defer tblStuff.retPool.releaseRetBatch(bat, false)
	require.NoError(t, appendTupleToBat(
		ses, bat, types.Tuple{int64(1), []byte("source-one"), []byte("h1")}, tblStuff,
	))
	require.NoError(t, appendTupleToBat(
		ses, bat, types.Tuple{int64(2), []byte("source-two"), []byte("h2")}, tblStuff,
	))

	nativeKeys := map[string]struct{}{"1": {}}
	nativeBat, err := splitDataBranchBatchForNativeUpdate(ses, tblStuff, bat, nativeKeys)
	require.NoError(t, err)
	require.NotNil(t, nativeBat)
	defer tblStuff.retPool.releaseRetBatch(nativeBat, false)
	require.Empty(t, nativeKeys)
	require.Equal(t,
		[][]any{{int64(1), "source-one", "h1"}},
		decodeCapturedRows(t, nativeBat, tblStuff.def.colTypes),
	)
	require.Equal(t,
		[][]any{{int64(2), "source-two", "h2"}},
		decodeCapturedRows(t, bat, tblStuff.def.colTypes),
	)
}

func TestCompareTupleValueWithVectorNormalizesValues(t *testing.T) {
	ses := newValidateSession(t)
	mp := ses.proc.Mp()

	t.Run("varchar accepts string and bytes", func(t *testing.T) {
		vec := vector.NewVec(types.T_varchar.ToType(), mp)
		defer vec.Free(mp)
		require.NoError(t, vector.AppendBytes(vec, []byte("alice"), false, mp))

		cmp, err := compareTupleValueWithVector("alice", vec, 0)
		require.NoError(t, err)
		require.Zero(t, cmp)

		cmp, err = compareTupleValueWithVector([]byte("alice"), vec, 0)
		require.NoError(t, err)
		require.Zero(t, cmp)

		cmp, err = compareTupleValueWithVector("bob", vec, 0)
		require.NoError(t, err)
		require.NotZero(t, cmp)
	})

	t.Run("json accepts raw bytes", func(t *testing.T) {
		vec := vector.NewVec(types.T_json.ToType(), mp)
		defer vec.Free(mp)
		jsonVal, err := types.ParseStringToByteJson(`{"k":1}`)
		require.NoError(t, err)
		raw, err := jsonVal.Marshal()
		require.NoError(t, err)
		require.NoError(t, vector.AppendBytes(vec, raw, false, mp))

		cmp, err := compareTupleValueWithVector(raw, vec, 0)
		require.NoError(t, err)
		require.Zero(t, cmp)
	})

	t.Run("geometry32 accepts raw bytes", func(t *testing.T) {
		vec := vector.NewVec(types.T_geometry32.ToType(), mp)
		defer vec.Free(mp)
		geometry32WKB := []byte{0x01, 0x02, 0x03, 0x04}
		require.NoError(t, vector.AppendBytes(vec, geometry32WKB, false, mp))

		cmp, err := compareTupleValueWithVector(geometry32WKB, vec, 0)
		require.NoError(t, err)
		require.Zero(t, cmp)
	})

	t.Run("array accepts raw bytes", func(t *testing.T) {
		vec := vector.NewVec(types.T_array_float32.ToType(), mp)
		defer vec.Free(mp)
		val := []float32{1, 2}
		require.NoError(t, vector.AppendArray(vec, val, false, mp))

		cmp, err := compareTupleValueWithVector(types.ArrayToBytes(val), vec, 0)
		require.NoError(t, err)
		require.Zero(t, cmp)
	})

	t.Run("array float64 accepts raw bytes", func(t *testing.T) {
		vec := vector.NewVec(types.T_array_float64.ToType(), mp)
		defer vec.Free(mp)
		val := []float64{1, 2}
		require.NoError(t, vector.AppendArray(vec, val, false, mp))

		cmp, err := compareTupleValueWithVector(types.ArrayToBytes(val), vec, 0)
		require.NoError(t, err)
		require.Zero(t, cmp)
	})

	t.Run("rowid accepts raw bytes", func(t *testing.T) {
		vec := vector.NewVec(types.T_Rowid.ToType(), mp)
		defer vec.Free(mp)
		rowID := buildHashDiffRowID(t, 7)
		require.NoError(t, vector.AppendFixed(vec, rowID, false, mp))

		cmp, err := compareTupleValueWithVector(types.EncodeFixed(rowID), vec, 0)
		require.NoError(t, err)
		require.Zero(t, cmp)
	})

	t.Run("decimal256 accepts raw DecodeRow bytes", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		decimalTyp := types.New(types.T_decimal256, 40, 4)
		amount, err := types.ParseDecimal256("12345678901234567890123456789012345.1234", decimalTyp.Width, decimalTyp.Scale)
		require.NoError(t, err)

		tblStuff := newTestBranchTableStuff(ctrl)
		tblStuff.def.colNames = []string{"id", "amount"}
		tblStuff.def.colTypes = []types.Type{types.T_int64.ToType(), decimalTyp}
		tblStuff.def.visibleIdxes = []int{0, 1}
		tblStuff.def.pkColIdx = 0
		tblStuff.def.pkColIdxes = []int{0}

		hm := buildTestBranchHashmap(
			t,
			mp,
			tblStuff.def.colTypes,
			[][]any{{int64(1), amount}},
		)
		defer func() {
			require.NoError(t, hm.Close())
		}()

		probe := buildFixedVector(t, mp, types.T_int64.ToType(), int64(1))
		defer probe.Free(mp)

		results, err := hm.GetByVectors([]*vector.Vector{probe})
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.True(t, results[0].Exists)
		require.Len(t, results[0].Rows, 1)

		tuple, _, err := hm.DecodeRow(results[0].Rows[0])
		require.NoError(t, err)
		require.Len(t, tuple, 2)
		rawAmount, ok := tuple[1].([]byte)
		require.True(t, ok)
		require.Equal(t, types.EncodeFixed(amount), rawAmount)

		bat := batch.NewWithSize(2)
		defer bat.Clean(mp)
		bat.Vecs[0] = buildFixedVector(t, mp, types.T_int64.ToType(), int64(1))
		bat.Vecs[1] = buildFixedVector(t, mp, decimalTyp, amount)
		bat.SetRowCount(1)

		cmp, err := compareTupleWithBatchRow(tblStuff, tuple, bat, 0, false, nil)
		require.NoError(t, err)
		require.Zero(t, cmp)
	})

	t.Run("enum accepts uint16", func(t *testing.T) {
		vec := vector.NewVec(types.T_enum.ToType(), mp)
		defer vec.Free(mp)
		require.NoError(t, vector.AppendFixed(vec, types.Enum(3), false, mp))

		cmp, err := compareTupleValueWithVector(uint16(3), vec, 0)
		require.NoError(t, err)
		require.Zero(t, cmp)
	})

	t.Run("null handling", func(t *testing.T) {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		defer vec.Free(mp)
		require.NoError(t, vector.AppendFixed(vec, int64(0), true, mp))

		cmp, err := compareTupleValueWithVector(nil, vec, 0)
		require.NoError(t, err)
		require.Zero(t, cmp)

		cmp, err = compareTupleValueWithVector(int64(1), vec, 0)
		require.NoError(t, err)
		require.NotZero(t, cmp)
	})
}

func TestDataBranchCompareValueErrors(t *testing.T) {
	cmp, err := compareSingleValueByType(types.T_int64, nil, int64(1))
	require.NoError(t, err)
	require.Negative(t, cmp)

	_, err = compareSingleValueByType(types.T_int64, int64(1), int32(1))
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported or mismatched type")

	_, err = compareSingleValueByType(types.T_int64, struct{}{}, struct{}{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported or mismatched type")

	_, err = normalizeCompareValue(types.T_json.ToType(), "not-json-bytes")
	require.Error(t, err)
	require.Contains(t, err.Error(), "unexpected compare value type")

	_, err = normalizeCompareValue(types.T_Rowid.ToType(), []byte{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "empty raw compare value")

	_, err = normalizeCompareValue(types.T_Rowid.ToType(), "not-rowid")
	require.Error(t, err)
	require.Contains(t, err.Error(), "unexpected compare value type")
}

func TestNormalizeCompareValueSupportedForms(t *testing.T) {
	jsonVal, err := types.ParseStringToByteJson(`{"k":1}`)
	require.NoError(t, err)
	got, err := normalizeCompareValue(types.T_json.ToType(), jsonVal)
	require.NoError(t, err)
	require.Equal(t, jsonVal, got)

	got, err = normalizeCompareValue(types.T_varchar.ToType(), []byte("alice"))
	require.NoError(t, err)
	require.Equal(t, []byte("alice"), got)

	geometry32WKB := []byte{0x01, 0x02, 0x03, 0x04}
	got, err = normalizeCompareValue(types.T_geometry32.ToType(), geometry32WKB)
	require.NoError(t, err)
	require.Equal(t, geometry32WKB, got)

	array32 := []float32{1, 2}
	got, err = normalizeCompareValue(types.T_array_float32.ToType(), array32)
	require.NoError(t, err)
	require.Equal(t, array32, got)

	array64 := []float64{1, 2}
	got, err = normalizeCompareValue(types.T_array_float64.ToType(), array64)
	require.NoError(t, err)
	require.Equal(t, array64, got)

	rowID := buildHashDiffRowID(t, 8)
	got, err = normalizeCompareValue(types.T_Rowid.ToType(), rowID)
	require.NoError(t, err)
	require.Equal(t, rowID, got)

	var blockID types.Blockid
	got, err = normalizeCompareValue(types.T_Blockid.ToType(), types.EncodeFixed(blockID))
	require.NoError(t, err)
	require.Equal(t, blockID, got)

	ts := types.BuildTS(1, 2)
	got, err = normalizeCompareValue(types.T_TS.ToType(), types.EncodeFixed(ts))
	require.NoError(t, err)
	require.Equal(t, ts, got)

	year := types.MoYear(2026)
	got, err = normalizeCompareValue(types.T_year.ToType(), types.EncodeFixed(year))
	require.NoError(t, err)
	require.Equal(t, year, got)

	enum := types.Enum(5)
	got, err = normalizeCompareValue(types.T_enum.ToType(), enum)
	require.NoError(t, err)
	require.Equal(t, enum, got)

	got, err = normalizeCompareValue(types.T_int64.ToType(), int64(9))
	require.NoError(t, err)
	require.Equal(t, int64(9), got)
}

func TestCheckConflictAndAppendToBat(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	tarTuple := types.Tuple{int64(7), []byte("after"), []byte("target")}
	baseTuple := types.Tuple{int64(7), []byte("before"), []byte("base")}

	t.Run("default appends both sides", func(t *testing.T) {
		tarBat := tblStuff.retPool.acquireRetBatch(tblStuff, false, ses.proc.Mp())
		baseBat := tblStuff.retPool.acquireRetBatch(tblStuff, false, ses.proc.Mp())
		defer tblStuff.retPool.releaseRetBatch(tarBat, false)
		defer tblStuff.retPool.releaseRetBatch(baseBat, false)

		err := checkConflictAndAppendToBat(ses, compositeOption{}, tblStuff, tarBat, baseBat, tarTuple, baseTuple)
		require.NoError(t, err)
		require.Equal(t, 1, tarBat.RowCount())
		require.Equal(t, 1, baseBat.RowCount())
	})

	t.Run("skip keeps both batches empty", func(t *testing.T) {
		tarBat := tblStuff.retPool.acquireRetBatch(tblStuff, false, ses.proc.Mp())
		baseBat := tblStuff.retPool.acquireRetBatch(tblStuff, false, ses.proc.Mp())
		defer tblStuff.retPool.releaseRetBatch(tarBat, false)
		defer tblStuff.retPool.releaseRetBatch(baseBat, false)

		err := checkConflictAndAppendToBat(ses, compositeOption{
			conflictOpt: &tree.ConflictOpt{Opt: tree.CONFLICT_SKIP},
		}, tblStuff, tarBat, baseBat, tarTuple, baseTuple)
		require.NoError(t, err)
		require.Zero(t, tarBat.RowCount())
		require.Zero(t, baseBat.RowCount())
	})

	t.Run("accept appends target only", func(t *testing.T) {
		tarBat := tblStuff.retPool.acquireRetBatch(tblStuff, false, ses.proc.Mp())
		baseBat := tblStuff.retPool.acquireRetBatch(tblStuff, false, ses.proc.Mp())
		defer tblStuff.retPool.releaseRetBatch(tarBat, false)
		defer tblStuff.retPool.releaseRetBatch(baseBat, false)

		err := checkConflictAndAppendToBat(ses, compositeOption{
			conflictOpt: &tree.ConflictOpt{Opt: tree.CONFLICT_ACCEPT},
		}, tblStuff, tarBat, baseBat, tarTuple, baseTuple)
		require.NoError(t, err)
		require.Equal(t, 1, tarBat.RowCount())
		require.Zero(t, baseBat.RowCount())
	})

	t.Run("fail returns conflict error", func(t *testing.T) {
		tarBat := tblStuff.retPool.acquireRetBatch(tblStuff, false, ses.proc.Mp())
		baseBat := tblStuff.retPool.acquireRetBatch(tblStuff, false, ses.proc.Mp())
		defer tblStuff.retPool.releaseRetBatch(tarBat, false)
		defer tblStuff.retPool.releaseRetBatch(baseBat, false)

		err := checkConflictAndAppendToBat(ses, compositeOption{
			conflictOpt: &tree.ConflictOpt{Opt: tree.CONFLICT_FAIL},
		}, tblStuff, tarBat, baseBat, tarTuple, baseTuple)
		require.Error(t, err)
		require.Contains(t, err.Error(), "conflict:")
	})
}

func TestDiffDataHelper_Basic(t *testing.T) {
	t.Run("in memory", func(t *testing.T) {
		testDiffDataHelperBasic(t, false)
	})
	t.Run("spilled destination", func(t *testing.T) {
		testDiffDataHelperBasic(t, true)
	})
}

func testDiffDataHelperBasic(t *testing.T, spillBase bool) {
	t.Helper()
	ses := newValidateSession(t)
	mp := ses.proc.Mp()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	tarHashmap := buildTestBranchHashmap(
		t, mp, tblStuff.def.colTypes,
		[][]any{
			{int64(1), "tar-only", "h1"},
			{int64(2), "same", "shared"},
			{int64(3), "new", "h3"},
		},
	)
	defer func() {
		require.NoError(t, tarHashmap.Close())
	}()
	var baseOptions []databranchutils.BranchHashmapOption
	if spillBase {
		allocator := &branchHashmapAllocator{
			upstream: &trackingHashmapAllocator{},
			throttler: rscthrottler.NewMemThrottler(t.Name(), 1,
				rscthrottler.WithConstLimit(1)),
		}
		baseOptions = append(baseOptions,
			databranchutils.WithBranchHashmapAllocator(allocator),
			databranchutils.WithBranchHashmapSpillRoot(t.TempDir()),
		)
	}
	baseHashmap := buildTestBranchHashmap(
		t, mp, tblStuff.def.colTypes,
		[][]any{
			{int64(2), "same", "shared"},
			{int64(3), "old", "h4"},
			{int64(4), "base-only", "h5"},
		},
		baseOptions...,
	)
	defer func() {
		require.NoError(t, baseHashmap.Close())
	}()
	require.Equal(t, !spillBase, baseHashmap.CanProbeInMemory())

	got := make(map[string][][]any)
	var mu sync.Mutex
	err := diffDataHelper(
		context.Background(),
		ses,
		compositeOption{},
		tblStuff,
		func(w batchWithKind) (bool, error) {
			rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			if len(rows) == 0 {
				return false, nil
			}

			mu.Lock()
			key := fmt.Sprintf("%s-%d", w.kind, w.side)
			got[key] = append(got[key], rows...)
			mu.Unlock()
			return false, nil
		},
		tarHashmap,
		baseHashmap,
		nil,
	)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.ElementsMatch(t, [][]any{
		{int64(1), "tar-only", "h1"},
		{int64(3), "new", "h3"},
	}, got["INSERT-1"])
	require.ElementsMatch(t, [][]any{
		{int64(3), "old", "h4"},
		{int64(4), "base-only", "h5"},
	}, got["INSERT-2"])
}

func TestDiffDataHelperClosesMigratedHashmaps(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	tblStuff.def.pkKind = fakeKind

	baseMigratedHashmap := &closeTrackingBranchHashmap{}
	tarMigratedHashmap := &closeTrackingBranchHashmap{}
	baseHashmap := &closeTrackingBranchHashmap{migrated: baseMigratedHashmap}
	tarHashmap := &closeTrackingBranchHashmap{migrated: tarMigratedHashmap}

	err := diffDataHelper(
		context.Background(),
		nil,
		compositeOption{},
		tblStuff,
		func(batchWithKind) (bool, error) {
			return false, nil
		},
		tarHashmap,
		baseHashmap,
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, 1, baseHashmap.migrateCalls)
	require.Equal(t, 1, tarHashmap.migrateCalls)
	require.Equal(t, []int{1, 2}, baseHashmap.migrateKeyCols)
	require.Equal(t, []int{1, 2}, tarHashmap.migrateKeyCols)
	require.Equal(t, 1, baseHashmap.closeCalls)
	require.Equal(t, 1, tarHashmap.closeCalls)
	require.Equal(t, 1, baseMigratedHashmap.closeCalls)
	require.Equal(t, 1, tarMigratedHashmap.closeCalls)
}

func TestDiffDataHelperFakePKUsesCommonVisibleColumnsAsKey(t *testing.T) {
	ses := newValidateSession(t)
	mp := ses.proc.Mp()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	tblStuff.def.pkKind = fakeKind
	tblStuff.def.colNames = []string{"a", "c", "b", catalog.FakePrimaryKeyColName}
	tblStuff.def.colTypes = []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_uint64.ToType(),
	}
	tblStuff.def.visibleIdxes = []int{0, 1, 2}
	tblStuff.def.commonIdxes = []int{0, 2}
	tblStuff.def.commonVisibleIdxes = []int{0, 2}
	tblStuff.def.tarOnlyIdxes = []int{1}
	tblStuff.def.pkColIdxes = []int{0, 2}

	// Rows differ only in target-only column c. Fake-PK matching must use the
	// common visible columns [a,b], otherwise schema evolution turns a no-op
	// target-only update into one target INSERT plus one base INSERT.
	rowColTypes := append([]types.Type{types.T_Rowid.ToType()}, tblStuff.def.colTypes...)
	tarHashmap := buildTestBranchHashmap(
		t, mp, rowColTypes,
		[][]any{{buildHashDiffRowID(t, 1), int64(1), int64(99), int64(1), uint64(11)}},
	)
	defer func() {
		require.NoError(t, tarHashmap.Close())
	}()
	baseHashmap := buildTestBranchHashmap(
		t, mp, rowColTypes,
		[][]any{{buildHashDiffRowID(t, 2), int64(1), nil, int64(1), uint64(22)}},
	)
	defer func() {
		require.NoError(t, baseHashmap.Close())
	}()

	var got []capturedBatch
	var mu sync.Mutex
	err := diffDataHelper(
		context.Background(),
		ses,
		compositeOption{},
		tblStuff,
		func(w batchWithKind) (bool, error) {
			rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
			mu.Lock()
			if len(rows) != 0 {
				got = append(got, capturedBatch{
					kind: w.kind,
					side: w.side,
					rows: rows,
				})
			}
			mu.Unlock()
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			return false, nil
		},
		tarHashmap,
		baseHashmap,
		nil,
	)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestDataBranchFiltersSnapshotKeysFromSpilledRowsAndTombstones(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	newBudget := func(limit int64) *branchHashmapAllocator {
		return &branchHashmapAllocator{
			upstream: &trackingHashmapAllocator{},
			throttler: rscthrottler.NewMemThrottler(t.Name(), 1,
				rscthrottler.WithConstLimit(limit)),
		}
	}
	data, err := databranchutils.NewBranchHashmap(
		databranchutils.WithBranchHashmapAllocator(newBudget(800)),
		databranchutils.WithBranchHashmapSpillRoot(t.TempDir()),
		databranchutils.WithBranchHashmapSpillBucketCount(8),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, data.Close()) })
	tombstones, err := databranchutils.NewBranchHashmap()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tombstones.Close()) })

	for _, id := range []int64{-1, 7, 15} {
		func() {
			pk := vector.NewVec(types.T_int64.ToType(), mp)
			defer pk.Free(mp)
			value := vector.NewVec(types.T_varchar.ToType(), mp)
			defer value.Free(mp)
			require.NoError(t, vector.AppendFixed(pk, id, false, mp))
			require.NoError(t, vector.AppendBytes(value, []byte(strings.Repeat("payload", 48)), false, mp))
			require.NoError(t, data.PutByVectors([]*vector.Vector{pk, value}, []int{0}))
		}()
	}
	require.False(t, data.CanProbeInMemory())
	deleted := vector.NewVec(types.T_int64.ToType(), mp)
	defer deleted.Free(mp)
	require.NoError(t, vector.AppendFixedList(deleted, []int64{7, 21}, nil, mp))
	require.NoError(t, tombstones.PutByVectors([]*vector.Vector{deleted}, []int{0}))

	keys := dataBranchKeySet{data, tombstones}
	allowed := newBudget(mpool.MB)
	filter, err := keys.buildSpilledKeyFilter(t.Context(), &dataBranchVisibleStateRecoveryResources{allocator: allowed})
	require.NoError(t, err)
	require.NotNil(t, filter)
	t.Cleanup(filter.close)
	require.Less(t, allowed.Available(), int64(mpool.MB))
	probes := vector.NewVec(types.T_int64.ToType(), mp)
	defer probes.Free(mp)
	require.NoError(t, vector.AppendFixedList(probes, []int64{21, 8, 15, -1, 7, 42}, nil, mp))
	selected, err := filter.selectRows(probes)
	require.NoError(t, err)
	for _, row := range []int64{0, 2, 3, 4} {
		require.Contains(t, selected, row)
	}
	filter.close()
	require.Equal(t, int64(mpool.MB), allowed.Available())

	// Updates have both a source row and a tombstone for the same key.
	updated := vector.NewVec(types.T_int64.ToType(), mp)
	defer updated.Free(mp)
	values := vector.NewVec(types.T_varchar.ToType(), mp)
	defer values.Free(mp)
	for id := int64(1000); id < 1650; id++ {
		require.NoError(t, vector.AppendFixed(updated, id, false, mp))
		require.NoError(t, vector.AppendBytes(values, []byte("updated"), false, mp))
	}
	require.NoError(t, data.PutByVectors([]*vector.Vector{updated, values}, []int{0}))
	require.NoError(t, tombstones.PutByVectors([]*vector.Vector{updated}, []int{0}))

	const limitedBytes = 64 * mpool.KB
	limited := newBudget(limitedBytes)
	resources := &dataBranchVisibleStateRecoveryResources{allocator: limited}
	filter, err = keys.buildSpilledKeyFilter(t.Context(), resources)
	require.NoError(t, err)
	require.NotNil(t, filter)
	t.Cleanup(filter.close)
	probes.CleanOnlyData()
	require.NoError(t, vector.AppendFixedList(probes, []int64{999, 1000, 1649, 1650, 21, -1}, nil, mp))
	selected, err = filter.selectRows(probes)
	require.NoError(t, err)
	for _, row := range []int64{1, 2, 4, 5} {
		require.Contains(t, selected, row)
	}
	filter.close()
	require.Equal(t, int64(limitedBytes), limited.Available())

	const deniedBytes = 1
	denied := newBudget(deniedBytes)
	filter, err = keys.buildSpilledKeyFilter(t.Context(), &dataBranchVisibleStateRecoveryResources{allocator: denied})
	require.NoError(t, err)
	require.Nil(t, filter)
	require.Equal(t, int64(deniedBytes), denied.Available())
}

func TestDataBranchReconcilesSpilledVersionsByCommitTime(t *testing.T) {
	for _, tc := range []struct {
		name            string
		spillData       bool
		spillTombstones bool
	}{
		{name: "spilled data", spillData: true},
		{name: "spilled tombstones", spillTombstones: true},
		{name: "both spilled", spillData: true, spillTombstones: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testDataBranchReconcilesVersions(t, tc.spillData, tc.spillTombstones)
		})
	}
}

func testDataBranchReconcilesVersions(t *testing.T, spillData, spillTombstones bool) {
	t.Helper()
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	newHashmap := func(name string, spill bool) databranchutils.BranchHashmap {
		var options []databranchutils.BranchHashmapOption
		if spill {
			allocator := &branchHashmapAllocator{
				upstream: &trackingHashmapAllocator{},
				throttler: rscthrottler.NewMemThrottler(t.Name()+"/"+name, 1,
					rscthrottler.WithConstLimit(1)),
			}
			options = append(options,
				databranchutils.WithBranchHashmapAllocator(allocator),
				databranchutils.WithBranchHashmapSpillRoot(t.TempDir()),
			)
		}
		hashmap, err := databranchutils.NewBranchHashmap(options...)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, hashmap.Close()) })
		return hashmap
	}
	data := newHashmap("data", spillData)
	tombstones := newHashmap("tombstones", spillTombstones)

	ts1, ts2, ts3 := commitTSBytes(types.BuildTS(1, 0)), commitTSBytes(types.BuildTS(2, 0)), commitTSBytes(types.BuildTS(3, 0))
	dataRows := buildHashDiffDataBatch(t, mp, [][]any{
		{int64(1), "intermediate update", "", ts1},
		{int64(1), "latest update", "", ts3},
		{int64(2), "intermediate insert", "", ts1},
		{int64(2), "intermediate replacement", "", ts2},
		{int64(2), "latest insert", "", ts3},
		{int64(4), "deleted on the branch", "", ts1},
	})
	defer dataRows.Clean(mp)
	tombstoneRows := buildHashDiffTombstoneBatch(t, mp, [][]any{
		{int64(1), ts2},
		{int64(1), ts3},
		{int64(1), ts3},
		{int64(2), ts2},
		{int64(2), ts3},
		{int64(3), ts3},
		{int64(4), ts3},
	})
	defer tombstoneRows.Clean(mp)
	require.NoError(t, data.PutByVectors(dataRows.Vecs, []int{1}))
	require.NoError(t, tombstones.PutByVectors(tombstoneRows.Vecs, []int{1}))
	require.Equal(t, !spillData, data.CanProbeInMemory())
	require.Equal(t, !spillTombstones, tombstones.CanProbeInMemory())

	keys := vector.NewVec(types.T_int64.ToType(), mp)
	defer keys.Free(mp)
	require.NoError(t, vector.AppendFixedList(keys, []int64{1, 2, 3, 4}, nil, mp))
	before, err := tombstones.GetByVectors([]*vector.Vector{keys})
	require.NoError(t, err)
	var firstLatest []byte
	for _, row := range before[0].Rows {
		tuple, _, err := tombstones.DecodeRow(row)
		require.NoError(t, err)
		if bytes.Equal(ts3, tuple[2].([]byte)) {
			firstLatest = bytes.Clone(row)
			break
		}
	}
	require.NotEmpty(t, firstLatest)

	require.NoError(t, reconcileDataBranchTombstones(t.Context(), data, tombstones, 2, false))

	live, err := data.GetByVectors([]*vector.Vector{keys})
	require.NoError(t, err)
	for i, want := range []string{"latest update", "latest insert"} {
		require.True(t, live[i].Exists)
		require.Len(t, live[i].Rows, 1)
		tuple, _, err := data.DecodeRow(live[i].Rows[0])
		require.NoError(t, err)
		require.Equal(t, []byte(want), tuple[2])
	}
	require.False(t, live[2].Exists)
	require.False(t, live[3].Exists)
	deleted, err := tombstones.GetByVectors([]*vector.Vector{keys})
	require.NoError(t, err)
	for _, i := range []int{0, 2} {
		require.True(t, deleted[i].Exists)
		require.Len(t, deleted[i].Rows, 1)
		tuple, _, err := tombstones.DecodeRow(deleted[i].Rows[0])
		require.NoError(t, err)
		require.Equal(t, ts3, tuple[2])
	}
	require.Equal(t, firstLatest, deleted[0].Rows[0])
	require.False(t, deleted[1].Exists)
	require.False(t, deleted[3].Exists)
}

func TestBuildHashmapForTableProjectsBaseRowsBeforeKeying(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	tblStuff.def.colNames = []string{"a", "b", "c"}
	tblStuff.def.colTypes = []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_int64.ToType(),
	}
	tblStuff.def.visibleIdxes = []int{0, 1, 2}
	tblStuff.def.commonIdxes = []int{0, 1}
	tblStuff.def.commonVisibleIdxes = []int{0, 1}
	tblStuff.def.tarOnlyIdxes = []int{2}
	tblStuff.def.baseColToTarIdx = []int{0, 1}
	tblStuff.def.pkColIdx = 0
	tblStuff.def.pkColIdxes = []int{0}
	tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)
	worker, err := ants.NewPool(1)
	require.NoError(t, err)
	defer worker.Release()
	tblStuff.worker = worker

	baseRowID := buildHashDiffRowID(t, 1)
	baseBat := buildIntDataBatch(
		t, ses.proc.Mp(), []string{catalog.Row_ID, "a", "b"},
		[]types.Type{types.T_Rowid.ToType(), types.T_int64.ToType(), types.T_int64.ToType()},
		[][]any{{baseRowID, int64(1), int64(1)}},
	)
	baseDataHashmap, baseTombstoneHashmap, err := buildHashmapForTable(
		context.Background(),
		ses.proc.Mp(),
		&tblStuff,
		// The current base relation's handle projects its base-layout rows.
		[]engine.ChangesHandle{&currentBaseChangesHandle{
			inner: &stubEngineChangesHandle{
				responses: []stubEngineChangesHandleResponse{{data: baseBat}},
			},
			tblStuff: tblStuff,
		}},
		"base",
		nil,
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, baseDataHashmap.Close())
		require.NoError(t, baseTombstoneHashmap.Close())
	}()

	// A historical base relation's handle already yields the target layout
	// (here identical to it, so it is not wrapped): its rows must not be
	// projected again with the current base mapping.
	histRowID := buildHashDiffRowID(t, 3)
	histBat := buildIntDataBatch(
		t, ses.proc.Mp(), []string{catalog.Row_ID, "a", "b", "c"},
		[]types.Type{types.T_Rowid.ToType(), types.T_int64.ToType(), types.T_int64.ToType(), types.T_int64.ToType()},
		[][]any{{histRowID, int64(1), int64(99), int64(0)}},
	)
	histDataHashmap, histTombstoneHashmap, err := buildHashmapForTable(
		context.Background(),
		ses.proc.Mp(),
		&tblStuff,
		[]engine.ChangesHandle{&stubEngineChangesHandle{
			responses: []stubEngineChangesHandleResponse{{data: histBat}},
		}},
		"base",
		nil,
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, histDataHashmap.Close())
		require.NoError(t, histTombstoneHashmap.Close())
	}()

	targetRowID := buildHashDiffRowID(t, 2)
	targetBat := buildIntDataBatch(
		t, ses.proc.Mp(), []string{catalog.Row_ID, "a", "b", "c"},
		[]types.Type{types.T_Rowid.ToType(), types.T_int64.ToType(), types.T_int64.ToType(), types.T_int64.ToType()},
		[][]any{{targetRowID, int64(1), int64(99), int64(0)}},
	)
	targetDataHashmap, targetTombstoneHashmap, err := buildHashmapForTable(
		context.Background(),
		ses.proc.Mp(),
		&tblStuff,
		[]engine.ChangesHandle{&stubEngineChangesHandle{
			responses: []stubEngineChangesHandleResponse{{data: targetBat}},
		}},
		"target",
		nil,
	)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, targetDataHashmap.Close())
		require.NoError(t, targetTombstoneHashmap.Close())
	}()

	require.NoError(t, targetDataHashmap.ForEachShardParallel(func(cursor databranchutils.ShardCursor) error {
		return cursor.ForEach(t.Context(), func(key []byte, _ []byte) error {
			ret, err := baseDataHashmap.PopByEncodedKey(t.Context(), key, false)
			require.NoError(t, err)
			require.True(t, ret.Exists)
			require.Len(t, ret.Rows, 1)
			baseTuple, _, err := baseDataHashmap.DecodeRow(ret.Rows[0])
			require.NoError(t, err)
			require.Len(t, baseTuple, 4)

			ret, err = histDataHashmap.PopByEncodedKey(t.Context(), key, false)
			require.NoError(t, err)
			require.True(t, ret.Exists, "historical target-layout rows keep their key")
			require.Len(t, ret.Rows, 1)
			histTuple, _, err := histDataHashmap.DecodeRow(ret.Rows[0])
			require.NoError(t, err)
			require.Len(t, histTuple, 4)
			require.Equal(t, int64(99), histTuple[2])
			require.Equal(t, int64(0), histTuple[3], "column c is kept, not projected away")
			return nil
		})
	}, -1))
}

func TestDataBranchLineageTableIDReportsLegacyLogicalFallback(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	dag := databranchutils.NewDAG([]databranchutils.DataBranchMetadata{
		{TableID: 10, PTableID: 1, CloneTS: 100},
	})
	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(20)).AnyTimes()
	rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{
		TblId:     20,
		LogicalId: 10,
	}).AnyTimes()

	tableID, legacyFallback := dataBranchLineageTableID(context.Background(), dag, rel)
	require.Equal(t, uint64(10), tableID)
	require.True(t, legacyFallback)
}

func TestDiffDataHelper_ConflictAcceptExpandUpdate(t *testing.T) {
	ses := newValidateSession(t)
	mp := ses.proc.Mp()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	tarHashmap := buildTestBranchHashmap(
		t, mp, tblStuff.def.colTypes,
		[][]any{{int64(7), "after", "target"}},
	)
	defer func() {
		require.NoError(t, tarHashmap.Close())
	}()
	baseHashmap := buildTestBranchHashmap(
		t, mp, tblStuff.def.colTypes,
		[][]any{{int64(7), "before", "base"}},
	)
	defer func() {
		require.NoError(t, baseHashmap.Close())
	}()

	got := make(map[string][][]any)
	var mu sync.Mutex
	err := diffDataHelper(
		context.Background(),
		ses,
		compositeOption{
			conflictOpt:  &tree.ConflictOpt{Opt: tree.CONFLICT_ACCEPT},
			expandUpdate: true,
		},
		tblStuff,
		func(w batchWithKind) (bool, error) {
			rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			if len(rows) == 0 {
				return false, nil
			}

			mu.Lock()
			key := fmt.Sprintf("%s-%d", w.kind, w.side)
			got[key] = append(got[key], rows...)
			mu.Unlock()
			return false, nil
		},
		tarHashmap,
		baseHashmap,
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(7), "after", "target"}}, got["INSERT-1"])
	require.Equal(t, [][]any{{int64(7), "before", "base"}}, got["DELETE-2"])
}

func TestDiffDataHelper_ConflictAcceptExpandUpdateWithSparseCommonIdxes(t *testing.T) {
	ses := newValidateSession(t)
	mp := ses.proc.Mp()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	tblStuff.def.colNames = []string{"id", "target_only", "name"}
	tblStuff.def.colTypes = []types.Type{
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
	}
	tblStuff.def.visibleIdxes = []int{0, 1, 2}
	tblStuff.def.commonIdxes = []int{0, 2}
	tblStuff.def.commonVisibleIdxes = []int{0, 2}
	tblStuff.def.tarOnlyIdxes = []int{1}

	// Both sides changed the same PK after branching. The target-only value is
	// identical, while the trailing common column differs; conflict detection
	// must therefore compare target physical index 2, not dense ordinal 1.
	tarHashmap := buildTestBranchHashmap(
		t, mp, tblStuff.def.colTypes,
		[][]any{{int64(7), "same-extra", "target-update"}},
	)
	defer func() {
		require.NoError(t, tarHashmap.Close())
	}()
	baseHashmap := buildTestBranchHashmap(
		t, mp, tblStuff.def.colTypes,
		[][]any{{int64(7), "same-extra", "base-update"}},
	)
	defer func() {
		require.NoError(t, baseHashmap.Close())
	}()

	got := make(map[string][][]any)
	var mu sync.Mutex
	err := diffDataHelper(
		context.Background(),
		ses,
		compositeOption{
			conflictOpt:  &tree.ConflictOpt{Opt: tree.CONFLICT_ACCEPT},
			expandUpdate: true,
		},
		tblStuff,
		func(w batchWithKind) (bool, error) {
			rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			if len(rows) == 0 {
				return false, nil
			}

			mu.Lock()
			key := fmt.Sprintf("%s-%d", w.kind, w.side)
			got[key] = append(got[key], rows...)
			mu.Unlock()
			return false, nil
		},
		tarHashmap,
		baseHashmap,
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(7), "same-extra", "target-update"}}, got["INSERT-1"])
	require.Equal(t, [][]any{{int64(7), "same-extra", "base-update"}}, got["DELETE-2"])
}

type closeTrackingBranchHashmap struct {
	migrated           databranchutils.BranchHashmap
	migrateCalls       int
	migrateKeyCols     []int
	migrateParallelism int
	closeCalls         int
}

func (h *closeTrackingBranchHashmap) PutByVectorsWithContext(_ context.Context, vecs []*vector.Vector, keyCols []int) error {
	return h.PutByVectors(vecs, keyCols)
}

func (h *closeTrackingBranchHashmap) PutByVectors(_ []*vector.Vector, _ []int) error {
	return nil
}

func (h *closeTrackingBranchHashmap) GetByVectors(_ []*vector.Vector) ([]databranchutils.GetResult, error) {
	return nil, nil
}

func (h *closeTrackingBranchHashmap) GetByEncodedKey(_ context.Context, _ []byte) (databranchutils.GetResult, error) {
	return databranchutils.GetResult{}, nil
}

func (h *closeTrackingBranchHashmap) RemoveEncodedKeysMatching(
	_ context.Context, _ [][]byte, _ func(int, []byte) (bool, error),
) ([]int, error) {
	return nil, nil
}

func (h *closeTrackingBranchHashmap) PopByVectors(_ []*vector.Vector, _ bool) ([]databranchutils.GetResult, error) {
	return nil, nil
}

func (h *closeTrackingBranchHashmap) PopByVectorsStream(_ context.Context, _ []*vector.Vector, _ bool, _ func(idx int, key []byte, row []byte) error) (int, error) {
	return 0, nil
}

func (h *closeTrackingBranchHashmap) PopByEncodedKey(_ context.Context, _ []byte, _ bool) (databranchutils.GetResult, error) {
	return databranchutils.GetResult{}, nil
}

func (h *closeTrackingBranchHashmap) PopByEncodedKeysStream(
	_ context.Context, _ [][]byte, _ bool, _ func(int, []byte) error,
) error {
	return nil
}

func (h *closeTrackingBranchHashmap) PopByEncodedKeyValue(_ context.Context, _ []byte, _ []byte, _ bool) (int, error) {
	return 0, nil
}

func (h *closeTrackingBranchHashmap) PopByEncodedFullValue(_ context.Context, _ []byte, _ bool) (databranchutils.GetResult, error) {
	return databranchutils.GetResult{}, nil
}

func (h *closeTrackingBranchHashmap) PopByEncodedFullValueExact(_ context.Context, _ []byte, _ bool) (int, error) {
	return 0, nil
}

func (h *closeTrackingBranchHashmap) ForEachShardParallel(_ func(databranchutils.ShardCursor) error, _ int) error {
	return nil
}

func (h *closeTrackingBranchHashmap) Project(_ []int, _ int) (databranchutils.BranchHashmap, error) {
	return h.migrated, nil
}

func (h *closeTrackingBranchHashmap) Migrate(_ context.Context, keyCols []int, parallelism int) (databranchutils.BranchHashmap, error) {
	h.migrateCalls++
	h.migrateKeyCols = append([]int(nil), keyCols...)
	h.migrateParallelism = parallelism
	return h.migrated, nil
}

func (h *closeTrackingBranchHashmap) ItemCount() int64 {
	return 0
}

func (h *closeTrackingBranchHashmap) CanProbeInMemory() bool {
	return true
}

func (h *closeTrackingBranchHashmap) ShardCount() int {
	return 0
}

func (h *closeTrackingBranchHashmap) DecodeRow(_ []byte) (types.Tuple, []types.Type, error) {
	return nil, nil, nil
}

func (h *closeTrackingBranchHashmap) Close() error {
	h.closeCalls++
	return nil
}

type capturedBatch struct {
	kind       string
	side       int
	rows       [][]any
	fromUpdate bool
}

func TestRunLCAProbeWithReaderFallback_EarlyReturns(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)

	t.Run("nil batch", func(t *testing.T) {
		ret, err := runLCAProbeWithReaderFallback(
			context.Background(),
			ses,
			nil,
			tblStuff,
			types.BuildTS(10, 0),
		)
		require.NoError(t, err)
		require.Nil(t, ret.Batches)
	})

	t.Run("empty batch", func(t *testing.T) {
		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), ses.proc.Mp())
		defer tBat.Clean(ses.proc.Mp())

		ret, err := runLCAProbeWithReaderFallback(
			context.Background(),
			ses,
			tBat,
			tblStuff,
			types.BuildTS(10, 0),
		)
		require.NoError(t, err)
		require.Len(t, ret.Batches, 1)
		require.Equal(t, 0, ret.Batches[0].RowCount())
		ret.Close()
	})
}

func TestRunLCAProbeWithReaderFallback_PrepareAndPropagateReaderError(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().SnapshotTS().Return(types.BuildTS(10, 0).ToTimestamp()).AnyTimes()
	txnOp.EXPECT().CloneSnapshotOp(types.BuildTS(10, 0).ToTimestamp()).Return(txnOp)

	eng := mock_frontend.NewMockEngine(ctrl)
	rangeRel := mock_frontend.NewMockRelation(ctrl)
	lcaDef := newTestBranchTableDef("lca_tbl", "name")
	rangeRel.EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).Times(2)
	rangeRel.EXPECT().Ranges(gomock.Any(), gomock.Any()).
		Return(readutil.NewBlockListRelationData(0), nil).
		Times(1)
	eng.EXPECT().GetRelationById(gomock.Any(), txnOp, uint64(77)).
		Return("db1", "lca_tbl", rangeRel, nil)

	ses.txnHandler = &TxnHandler{
		storage: eng,
		txnOp:   txnOp,
	}

	tblStuff := newTestBranchTableStuff(ctrl)
	tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
	tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
	tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()

	tBat := batch.NewWithSize(1)
	tBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), ses.proc.Mp())
	require.NoError(t, vector.AppendFixed(tBat.Vecs[0], int64(1), false, ses.proc.Mp()))
	require.NoError(t, vector.AppendFixed(tBat.Vecs[0], int64(2), false, ses.proc.Mp()))
	tBat.SetRowCount(2)
	defer tBat.Clean(ses.proc.Mp())

	ret, err := runLCAProbeWithReaderFallback(
		context.Background(),
		ses,
		tBat,
		tblStuff,
		types.BuildTS(10, 0),
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "snapshot scan requires disttae relation")
	ret.Close()
}

func TestLCAProbeReaderFallbackRequiresSnapshotMatchedRange(t *testing.T) {
	fork := types.BuildTS(10, 2)
	for _, tc := range []struct {
		name                 string
		openedAt             types.TS
		definitionLookupHits bool
	}{
		{name: "live ancestor endpoint", openedAt: types.BuildTS(20, 0)},
		{name: "earlier sibling fork", openedAt: types.BuildTS(10, 1)},
		{name: "reuse relation opened at the fork", openedAt: types.BuildTS(20, 0), definitionLookupHits: true},
		{name: "matching historical relation", openedAt: fork},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ctrl := gomock.NewController(t)
			ses := newValidateSession(t)
			tables := newTestBranchTableStuff(ctrl)
			lcaRel := mock_frontend.NewMockRelation(ctrl)
			lcaRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()
			tables.lcaRel = lcaRel
			tables.lcaRelSnapshot = tc.openedAt
			lcaDef := newTestBranchTableDef("lca_tbl", "name")

			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			probeTxn := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().CloneSnapshotOp(fork.ToTimestamp()).Return(probeTxn)
			eng := mock_frontend.NewMockEngine(ctrl)
			lookupErr := moerr.NewInternalErrorNoCtx("cannot reopen historical relation")
			wantErr := lookupErr
			var rangeRel *mock_frontend.MockRelation
			switch {
			case tc.definitionLookupHits:
				snapshotRel := mock_frontend.NewMockRelation(ctrl)
				eng.EXPECT().GetRelationById(gomock.Any(), probeTxn, uint64(77)).
					Return("db1", "lca_tbl", snapshotRel, nil)
				rangeRel = snapshotRel
			case tc.openedAt == fork:
				eng.EXPECT().GetRelationById(gomock.Any(), probeTxn, uint64(77)).
					Return("", "", nil, lookupErr)
				rangeRel = lcaRel
			default:
				eng.EXPECT().GetRelationById(gomock.Any(), probeTxn, uint64(77)).
					Return("", "", nil, lookupErr)
			}
			ses.txnHandler = &TxnHandler{storage: eng, txnOp: txnOp}

			if rangeRel != nil {
				rangeRel.EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).Times(2)
				wantErr = moerr.NewInternalErrorNoCtx("historical ranges reached")
				rangeRel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, wantErr)
			}
			// A mismatched relation has no expectations for GetTableDef or Ranges.
			tombstones := buildIntDataBatch(t, ses.proc.Mp(), []string{"id"}, tables.def.colTypes[:1], [][]any{{int64(1)}})
			defer tombstones.Clean(ses.proc.Mp())
			ret, err := runLCAProbeWithReaderFallback(ctx, ses, tombstones, tables, fork)
			defer ret.Close()
			require.ErrorIs(t, err, wantErr)
		})
	}
}

func TestRunLCAProbeWithReaderFallback_AllHitsPreserveInputOrder(t *testing.T) {
	ctx := context.Background()
	ses := newValidateSession(t)
	mp := ses.proc.Mp()
	ctrl := gomock.NewController(t)
	tblStuff := newTestBranchTableStuff(ctrl)
	lcaRel := mock_frontend.NewMockRelation(ctrl)
	lcaRel.EXPECT().GetTableDef(gomock.Any()).Return(newTestBranchTableDef("lca_tbl", "name"))
	lcaRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()
	tblStuff.lcaRel = lcaRel
	tblStuff.lcaRelSnapshot = types.BuildTS(10, 0)

	keys := batch.NewWithSize(1)
	defer keys.Clean(mp)
	keys.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixedList(keys.Vecs[0], []int64{20, 10}, nil, mp))
	keys.SetRowCount(2)

	stub := gostub.Stub(&scanSnapshotRelationWithPreopened, func(
		_ context.Context, _ string, _ *Session, _ uint64, _ types.TS, _ engine.Relation,
		attrs []string, typs []types.Type, _ *plan.Expr, _ int, onBatch func(*batch.Batch) error,
	) error {
		require.Equal(t, []string{"id", "name", "hidden"}, attrs)
		readBatch := batch.NewWithSize(len(attrs))
		defer readBatch.Clean(mp)
		for i, typ := range typs {
			readBatch.Vecs[i] = vector.NewVec(typ, mp)
		}
		require.NoError(t, vector.AppendFixedList(readBatch.Vecs[0], []int64{10, 20}, nil, mp))
		require.NoError(t, vector.AppendBytes(readBatch.Vecs[1], []byte("ten"), false, mp))
		require.NoError(t, vector.AppendBytes(readBatch.Vecs[1], []byte("twenty"), false, mp))
		require.NoError(t, vector.AppendBytes(readBatch.Vecs[2], nil, true, mp))
		require.NoError(t, vector.AppendBytes(readBatch.Vecs[2], []byte("present"), false, mp))
		readBatch.SetRowCount(2)
		return onBatch(readBatch)
	})
	t.Cleanup(stub.Reset)

	ret, err := runLCAProbeWithReaderFallback(ctx, ses, keys, tblStuff, types.BuildTS(10, 0))
	require.NoError(t, err)
	defer ret.Close()
	require.Len(t, ret.Batches, 1)
	out := ret.Batches[0]
	require.Equal(t, 2, out.RowCount())
	require.Equal(t, []int64{0, 1}, vector.MustFixedColNoTypeCheck[int64](out.Vecs[0]))
	require.Equal(t, []int64{20, 10}, vector.MustFixedColNoTypeCheck[int64](out.Vecs[tblStuff.def.pkColIdx+1]))
	require.Equal(t, "twenty", out.Vecs[2].GetStringAt(0))
	require.Equal(t, "ten", out.Vecs[2].GetStringAt(1))
	require.Equal(t, "present", out.Vecs[3].GetStringAt(0))
	require.True(t, out.Vecs[3].IsNull(1))
}

func TestHandleDelsOnLCA_EarlyPaths(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	t.Run("invalid snapshot", func(t *testing.T) {
		tblStuff := newTestBranchTableStuff(ctrl)
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)

		_, err := handleDelsOnLCA(
			context.Background(),
			ses,
			nil,
			nil,
			tblStuff,
			timestamp.Timestamp{},
		)
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid branch ts")
	})

	t.Run("reader probe with empty tombstone batch", func(t *testing.T) {
		tblStuff := newTestBranchTableStuff(ctrl)
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
		tblStuff.lcaReaderProbeMode = &atomic.Bool{}
		tblStuff.lcaReaderProbeMode.Store(true)

		lcaDef := newTestBranchTableDef("lca_tbl", "name")
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()

		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), ses.proc.Mp())
		tBat.SetRowCount(0)
		defer tBat.Clean(ses.proc.Mp())

		dBat, err := handleDelsOnLCA(
			context.Background(),
			ses,
			nil,
			tBat,
			tblStuff,
			types.BuildTS(10, 0).ToTimestamp(),
		)
		require.NoError(t, err)
		require.NotNil(t, dBat)
		require.Equal(t, 0, dBat.RowCount())
		require.Equal(t, 0, tBat.RowCount())
		tblStuff.retPool.releaseRetBatch(dBat, false)
	})
}

func TestHandleDelsOnLCA_SQLFallbackKeepsSnapshotRelation(t *testing.T) {
	for _, tc := range []struct {
		name           string
		openedAt       types.TS
		lookupSucceeds bool
	}{
		{name: "historical lookup succeeds", openedAt: types.BuildTS(20, 0), lookupSucceeds: true},
		{name: "lookup fails with mismatched relation snapshot", openedAt: types.BuildTS(20, 0)},
		{name: "lookup fails with empty relation snapshot", openedAt: types.TS{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ctrl := gomock.NewController(t)
			ses := newValidateSession(t)
			mp := ses.proc.Mp()
			snapshot := types.BuildTS(10, 2)
			const tableID = uint64(77)
			tables := newTestBranchTableStuff(ctrl)
			defer tables.retPool.freeAllRetBatches(mp)
			live := mock_frontend.NewMockRelation(ctrl)
			live.EXPECT().GetTableID(gomock.Any()).Return(tableID).AnyTimes()
			// At the fork, the endpoint's current name belongs to a different table.
			live.EXPECT().GetTableDef(gomock.Any()).Return(newTestBranchTableDef("reused_name", "name")).AnyTimes()
			tables.lcaRel = live
			tables.lcaRelSnapshot = tc.openedAt

			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			probeTxn := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().CloneSnapshotOp(snapshot.ToTimestamp()).Return(probeTxn)
			storage := mock_frontend.NewMockEngine(ctrl)
			ses.txnHandler = &TxnHandler{storage: storage, txnOp: txnOp}
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			lookupErr := moerr.NewInternalErrorNoCtx("cannot reopen historical relation")
			firstLookup := storage.EXPECT().GetRelationById(gomock.Any(), probeTxn, tableID)
			if tc.lookupSucceeds {
				historical := mock_frontend.NewMockRelation(ctrl)
				def := newTestBranchTableDef("original_name", "name")
				historical.EXPECT().GetTableDef(gomock.Any()).Return(def).Times(2)
				stubDataBranchSnapshotRowsAfterRanges(t, historical, []string{"id", "name", "hidden"},
					[]any{int64(1), "historical", "h1"})
				gomock.InOrder(
					firstLookup.Return("db1", def.Name, historical, nil),
					bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string) error {
						require.Contains(t, sql, "`db1`.`original_name`{MO_TS='10-2'}")
						require.NotContains(t, sql, "`reused_name`")
						return moerr.NewBadDBNoCtx("db1")
					}),
				)
			} else {
				// The background executor has no SQL expectations on this path.
				firstLookup.Return("", "", nil, lookupErr)
			}

			tombstones := buildIntDataBatch(t, mp, []string{"id"}, tables.def.colTypes[:1], [][]any{{int64(1)}})
			defer tombstones.Clean(mp)
			deleted, err := handleDelsOnLCA(ctx, ses, bh, tombstones, tables, snapshot.ToTimestamp())
			if !tc.lookupSucceeds {
				require.ErrorIs(t, err, lookupErr)
				require.Nil(t, deleted)
				require.Equal(t, 1, tombstones.RowCount())
				return
			}
			require.NoError(t, err)
			defer tables.retPool.releaseRetBatch(deleted, false)
			require.Equal(t, [][]any{{int64(1), "historical", "h1"}}, decodeCapturedRows(t, deleted, tables.def.colTypes))
			require.Zero(t, tombstones.RowCount())
		})
	}
}

func TestHandleDelsOnLCA_ProbeGenerationTableID(t *testing.T) {
	for _, tc := range []struct {
		name        string
		lookupFails bool
		sqlFallback bool
	}{
		{name: "SQL reads the newer generation"},
		{name: "SQL fallback scans the newer generation", sqlFallback: true},
		{name: "failed lookup never touches the older generation", lookupFails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ctrl := gomock.NewController(t)
			ses := newValidateSession(t)
			mp := ses.proc.Mp()
			snapshot := types.BuildTS(10, 2)
			const newID = uint64(78)
			tables := newTestBranchTableStuff(ctrl)
			defer tables.retPool.freeAllRetBatches(mp)
			// The old generation must remain untouched, even if its recorded
			// snapshot happens to match.
			tables.lcaRel = mock_frontend.NewMockRelation(ctrl)
			tables.lcaRelSnapshot = snapshot
			tables.lcaProbeTableId = newID
			probeCols := []string{"id", "renamed", "hidden"}
			tables.def.lcaColNames = probeCols

			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			probeTxn := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().CloneSnapshotOp(snapshot.ToTimestamp()).Return(probeTxn)
			storage := mock_frontend.NewMockEngine(ctrl)
			ses.txnHandler = &TxnHandler{storage: storage, txnOp: txnOp}
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			lookupErr := moerr.NewInternalErrorNoCtx("cannot reopen the fork parent")
			lookup := storage.EXPECT().GetRelationById(gomock.Any(), probeTxn, newID)
			wantRow := []any{int64(1), "at fork", "h1"}
			if tc.lookupFails {
				lookup.Return("", "", nil, lookupErr)
			} else {
				newParent := mock_frontend.NewMockRelation(ctrl)
				def := newTestBranchTableDef("new_parent", "renamed")
				newParent.EXPECT().GetTableDef(gomock.Any()).Return(def)
				lookup.Return(def.DbName, def.Name, newParent, nil)
				bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string) error {
					require.Contains(t, sql, "`db1`.`new_parent`{MO_TS='10-2'}")
					require.Contains(t, sql, "lca.`renamed`")
					require.NotContains(t, sql, "lca.`name`")
					if tc.sqlFallback {
						return moerr.NewBadDBNoCtx("db1")
					}
					return nil
				})
				if tc.sqlFallback {
					newParent.EXPECT().GetTableDef(gomock.Any()).Return(def)
					stubDataBranchSnapshotRowsAfterRanges(t, newParent, probeCols, wantRow)
				} else {
					bh.EXPECT().GetExecResultSet().Return([]interface{}{buildLCAProbeResultSetWithRows(
						append([]any{int64(0)}, wantRow...),
					)})
					bh.EXPECT().ClearExecResultSet()
				}
			}

			tombstones := buildIntDataBatch(t, mp, []string{"id"}, tables.def.colTypes[:1], [][]any{{int64(1)}})
			defer tombstones.Clean(mp)
			deleted, err := handleDelsOnLCA(ctx, ses, bh, tombstones, tables, snapshot.ToTimestamp())
			if tc.lookupFails {
				require.ErrorIs(t, err, lookupErr)
				require.Nil(t, deleted)
				require.Equal(t, 1, tombstones.RowCount())
				return
			}
			require.NoError(t, err)
			defer tables.retPool.releaseRetBatch(deleted, false)
			require.Equal(t, [][]any{wantRow}, decodeCapturedRows(t, deleted, tables.def.colTypes))
			require.Zero(t, tombstones.RowCount())
		})
	}
}

func stubDataBranchSnapshotRowsAfterRanges(
	t *testing.T, rel *mock_frontend.MockRelation, wantAttrs []string, row []any,
) {
	t.Helper()
	rangesReached := moerr.NewInternalErrorNoCtx("historical ranges reached")
	rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, rangesReached)
	original := scanSnapshotRelationWithPreopened
	t.Cleanup(func() { scanSnapshotRelationWithPreopened = original })
	scanSnapshotRelationWithPreopened = func(
		ctx context.Context, caller string, ses *Session, id uint64, snap types.TS, fallback engine.Relation,
		attrs []string, colTypes []types.Type, filter *plan.Expr, parallelism int, onBatch func(*batch.Batch) error,
	) error {
		require.Same(t, rel, fallback)
		require.Equal(t, wantAttrs, attrs)
		// Run the real reopen, schema validation and Ranges. Replace only
		// the storage reader that would consume the ranges.
		require.ErrorIs(t, original(ctx, caller, ses, id, snap, fallback, attrs, colTypes, filter, parallelism, onBatch), rangesReached)
		rows := buildIntDataBatch(t, ses.proc.Mp(), attrs, colTypes, [][]any{row})
		defer rows.Clean(ses.proc.Mp())
		return onBatch(rows)
	}
}

func newTestBranchTableStuff(ctrl *gomock.Controller) tableStuff {
	tarRel := mock_frontend.NewMockRelation(ctrl)
	baseRel := mock_frontend.NewMockRelation(ctrl)

	tarTableDef := newTestBranchTableDef("target", "name")
	baseTableDef := newTestBranchTableDef("base", "name")

	tarRel.EXPECT().GetTableName().Return("target").AnyTimes()
	baseRel.EXPECT().GetTableName().Return("base").AnyTimes()
	tarRel.EXPECT().GetTableDef(gomock.Any()).Return(tarTableDef).AnyTimes()
	baseRel.EXPECT().GetTableDef(gomock.Any()).Return(baseTableDef).AnyTimes()

	var tblStuff tableStuff
	tblStuff.tarRel = tarRel
	tblStuff.baseRel = baseRel
	tblStuff.def.colNames = []string{"id", "name", "hidden"}
	tblStuff.def.colTypes = []types.Type{
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
	}
	tblStuff.def.pkKind = normalKind
	tblStuff.def.visibleIdxes = []int{0, 1}
	tblStuff.def.writableIdxes = []int{0, 1}
	tblStuff.def.commonVisibleIdxes = []int{0, 1}
	tblStuff.def.commonWritableIdxes = []int{0, 1}
	tblStuff.def.pkColIdx = 0
	tblStuff.def.pkColIdxes = []int{0}
	tblStuff.retPool = &retBatchList{}
	return tblStuff
}

func newTestBranchTableDef(tableName, dataColumnName string) *plan.TableDef {
	return &plan.TableDef{
		DbName: "db1",
		Name:   tableName,
		Cols: []*plan.ColDef{
			{Name: "id", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: dataColumnName, ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "hidden", ColId: 3, Seqnum: 2, Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"id"},
			PkeyColName: "id",
		},
	}
}

func TestLCAProbeColumnLayoutExcludesTargetOnlyColumns(t *testing.T) {
	lcaDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "id", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "old_name", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_varchar)}},
		{Name: catalog.Row_ID, Typ: plan.Type{Id: int32(types.T_Rowid)}},
	}}
	targetDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "id", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "name", OriginName: "old_name", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_varchar)}},
		{Name: "added", ColId: 3, Seqnum: 2, Typ: plan.Type{Id: int32(types.T_int64)}},
	}}

	layout, err := buildLCAProbeColumnLayout(
		lcaDef,
		targetDef,
		[]string{"id", "name", "added"},
		[]types.Type{types.T_int64.ToType(), types.T_varchar.ToType(), types.T_int64.ToType()},
		[]int{2},
		nil,
		false,
	)

	require.NoError(t, err)
	require.Equal(t, []string{"id", "old_name"}, layout.attrs)
	require.Equal(t, []int{0, 1}, layout.targetIdxes)
	require.Equal(t, []types.T{types.T_int64, types.T_varchar}, []types.T{layout.types[0].Oid, layout.types[1].Oid})
}

func TestLCAProbeColumnLayoutExcludesTargetOnlyColumnsWithoutLCAMetadata(t *testing.T) {
	layout, err := buildLCAProbeColumnLayout(
		&plan.TableDef{},
		&plan.TableDef{},
		[]string{"a", "c"},
		[]types.Type{types.T_int64.ToType(), types.T_int32.ToType()},
		[]int{1},
		nil,
		false,
	)

	require.NoError(t, err)
	require.Equal(t, []string{"a"}, layout.attrs)
	require.Equal(t, []int{0}, layout.targetIdxes)
}

func TestLCAProbeColumnLayoutUsesLineageResolvedRename(t *testing.T) {
	lcaDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "a", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "b", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
	}}
	targetDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "a", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "bb", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
	}}

	layout, err := buildLCAProbeColumnLayout(
		lcaDef,
		targetDef,
		[]string{"a", "bb"},
		[]types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
		nil,
		[]string{"a", "b"},
		false,
	)

	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, layout.attrs)
	require.Equal(t, []int{0, 1}, layout.targetIdxes)
}

func TestLCAProbeColumnLayoutKeepsHistoricalNameAfterEndpointRename(t *testing.T) {
	lcaDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "id_new", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
	}}
	targetDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "id", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
	}}

	layout, err := buildLCAProbeColumnLayout(
		lcaDef,
		targetDef,
		[]string{"id"},
		[]types.Type{types.T_int64.ToType()},
		nil,
		[]string{"id"},
		false,
	)

	require.NoError(t, err)
	require.Equal(t, []string{"id"}, layout.attrs)
	require.Equal(t, []int{0}, layout.targetIdxes)
	pkNames, err := layout.columnNamesForTargetIndexes([]int{0})
	require.NoError(t, err)
	require.Equal(t, []string{"id"}, pkNames)
}

func TestLCAProbeRenamedSnapshotSQLAndReaderParity(t *testing.T) {
	for _, tc := range []struct {
		name             string
		logical          uint32
		reader           bool
		lookupFails      bool
		matchingFallback bool
	}{
		{name: "SQL zero logical time"},
		{name: "SQL nonzero logical time", logical: 2},
		{name: "forced Reader nonzero logical time", logical: 2, reader: true},
		{name: "reader selected after lookup failure with matching historical metadata", logical: 2, lookupFails: true, matchingFallback: true},
		{name: "Reader with matching historical relation", logical: 2, reader: true, lookupFails: true, matchingFallback: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ctrl := gomock.NewController(t)
			ses := newValidateSession(t)
			mp := ses.proc.Mp()
			snapshot := types.BuildTS(10, tc.logical)
			parsed, err := timestamp.ParseTimestamp(snapshot.ToString())
			require.NoError(t, err)
			require.Equal(t, snapshot.ToTimestamp(), parsed)

			tables := newTestBranchTableStuff(ctrl)
			defer tables.retPool.freeAllRetBatches(mp)
			tables.tarRel.GetTableDef(ctx).Cols[1].Name = "w"
			tables.def.colNames[1] = "w"
			tables.def.lcaColNames = []string{"id", "w", "hidden"}
			lcaRel := mock_frontend.NewMockRelation(ctrl)
			lcaRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()
			tables.lcaRel = lcaRel
			tables.lcaRelSnapshot = types.BuildTS(20, 0)

			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			probeTxn := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().CloneSnapshotOp(snapshot.ToTimestamp()).Return(probeTxn)
			storage := mock_frontend.NewMockEngine(ctrl)
			var wantRangeFallback engine.Relation
			if tc.lookupFails {
				tables.def.lcaColNames[1] = "v"
				metadataColumn := "w"
				if tc.matchingFallback {
					metadataColumn = "v"
					tables.lcaRelSnapshot = snapshot
					wantRangeFallback = lcaRel
				}
				lcaRel.EXPECT().GetTableDef(gomock.Any()).Return(newTestBranchTableDef("lca_tbl", metadataColumn))
				storage.EXPECT().GetRelationById(gomock.Any(), probeTxn, uint64(77)).
					Return("", "", nil, moerr.NewInternalErrorNoCtx("cannot reopen historical relation"))
			} else {
				historicalRel := mock_frontend.NewMockRelation(ctrl)
				historicalRel.EXPECT().GetTableDef(gomock.Any()).Return(newTestBranchTableDef("original_name", "v"))
				storage.EXPECT().GetRelationById(gomock.Any(), probeTxn, uint64(77)).
					Return("db1", "original_name", historicalRel, nil)
				wantRangeFallback = historicalRel
			}
			ses.txnHandler = &TxnHandler{storage: storage, txnOp: txnOp}

			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			if tc.reader {
				tables.lcaReaderProbeMode = &atomic.Bool{}
				tables.lcaReaderProbeMode.Store(true)
			}
			if tc.reader || tc.matchingFallback {
				original := scanSnapshotRelationWithPreopened
				t.Cleanup(func() { scanSnapshotRelationWithPreopened = original })
				read := false
				scanSnapshotRelationWithPreopened = func(
					_ context.Context, caller string, _ *Session, id uint64, ts types.TS, fallback engine.Relation,
					attrs []string, colTypes []types.Type, _ *plan.Expr, _ int, onBatch func(*batch.Batch) error,
				) error {
					require.False(t, read)
					read = true
					require.Equal(t, "lca-reader-fallback", caller)
					require.Equal(t, uint64(77), id)
					require.Equal(t, snapshot, ts)
					require.Same(t, wantRangeFallback, fallback)
					require.Equal(t, []string{"id", "v", "hidden"}, attrs)
					rows := buildIntDataBatch(t, mp, attrs, colTypes, [][]any{{int64(1), "10", "h1"}})
					defer rows.Clean(mp)
					return onBatch(rows)
				}
				t.Cleanup(func() { require.True(t, read) })
			} else {
				bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string) error {
					require.Contains(t, sql, fmt.Sprintf("{MO_TS='10-%d'}", tc.logical))
					require.Contains(t, sql, "`db1`.`original_name`")
					require.Contains(t, sql, "lca.`v`")
					require.NotContains(t, sql, "lca.`w`")
					return nil
				})
				bh.EXPECT().GetExecResultSet().Return([]interface{}{buildLCAProbeResultSetWithRows(
					[]interface{}{int64(0), int64(1), "10", "h1"},
				)})
				bh.EXPECT().ClearExecResultSet()
			}
			tombstones := buildIntDataBatch(t, mp, []string{"id"}, tables.def.colTypes[:1], [][]any{{int64(1)}})
			defer tombstones.Clean(mp)
			deleted, err := handleDelsOnLCA(ctx, ses, bh, tombstones, tables, snapshot.ToTimestamp())
			require.NoError(t, err)
			defer tables.retPool.releaseRetBatch(deleted, false)
			require.Equal(t, [][]any{{int64(1), "10", "h1"}}, decodeCapturedRows(t, deleted, tables.def.colTypes))
			require.Zero(t, tombstones.RowCount())
		})
	}
}

func TestPickChildCommitRenamedColumns(t *testing.T) {
	t.Run("replaced_column", func(t *testing.T) {
		ctx := context.Background()
		tables := newTestBranchTableStuff(gomock.NewController(t))
		tables.lcaByIdentity = true
		snapshot := newTestBranchTableDef("target", "name")
		snapshot.Cols[1].Seqnum++
		_, err := tables.lcaProbeLayout(ctx, snapshot)
		require.EqualError(t, err, ambiguousPickClone(ctx).Error())
		tables.def.tarOnlyIdxes = []int{1}
		layout, err := tables.lcaProbeLayout(ctx, snapshot)
		require.NoError(t, err)
		require.Equal(t, []int{0, 2}, layout.targetIdxes)
	})

	for _, tc := range []struct {
		name      string
		creation  []string
		composite bool
	}{
		{"rename", []string{"child_id", "at_creation", "b"}, false},
		{"swap_values", []string{"id", "b", "a"}, false},
		{"swap_key_value", []string{"a", "id", "b"}, false},
		{"swap_key_parts", []string{"a", "id", "b"}, true},
	} {
		for _, mode := range []string{"sql", "reader"} {
			for _, changed := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/changed=%t", tc.name, mode, changed), func(t *testing.T) {
					testPickChildCommitColumns(t, mode, tc.creation, tc.composite, changed)
				})
			}
		}
	}
}

func testPickChildCommitColumns(t *testing.T, mode string, creation []string, composite, changed bool) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newValidateSession(t)
	mp := ses.proc.Mp()
	tables := newTestBranchTableStuff(ctrl)
	defer tables.retPool.freeAllRetBatches(mp)
	fork, commit := types.BuildTS(10, 1), types.BuildTS(20, 2)
	tables.lcaRel = tables.tarRel
	tables.def.colNames = []string{"new_pk", "new_a", "b"}
	tables.def.baseColNames = []string{"id", "a", "b"}
	if creation[0] == "child_id" {
		tables.def.baseColNames = []string{"child_pk", "child_a", "b"}
	}
	tables.def.baseLCAColNames = []string{"id", "a", "b"}
	tables.def.lcaColNames = tables.def.colNames
	tables.def.commonIdxes = []int{0, 1, 2}
	tables.def.colTypes = []types.Type{types.T_int64.ToType(), types.T_int64.ToType(), types.T_int64.ToType()}

	parentRow := []any{int64(1), int64(10), int64(20)}
	childRow := []any{int64(1), int64(10), int64(20)}
	if changed {
		// Swapping the values as well as their names fools a name-only comparison.
		if creation[1] == "b" {
			childRow[1], childRow[2] = childRow[2], childRow[1]
		} else {
			childRow[2] = int64(99)
		}
	}
	if composite {
		tables.def.pkKind, tables.def.pkColIdx, tables.def.pkColIdxes = compositeKind, 3, []int{0, 1}
		tables.def.colNames = append(tables.def.colNames, catalog.CPrimaryKeyColName)
		tables.def.baseColNames = append(tables.def.baseColNames, catalog.CPrimaryKeyColName)
		tables.def.baseLCAColNames = append(tables.def.baseLCAColNames, catalog.CPrimaryKeyColName)
		creation = append(creation, catalog.CPrimaryKeyColName)
		tables.def.colTypes = append(tables.def.colTypes, types.T_varchar.ToType())
		packer := types.NewPacker()
		defer packer.Close()
		packer.EncodeInt64(1)
		packer.EncodeInt64(10)
		parentRow = append(parentRow, string(packer.GetBuf()))
		childRow = append(childRow, string(packer.GetBuf()))
	}
	setSchema := func(def *plan.TableDef, id uint64, names []string) {
		def.TblId = id
		def.Cols = nil
		for i, name := range names {
			def.Cols = append(def.Cols, &plan.ColDef{
				Name: name, ColId: id*10 + uint64(i+1), Seqnum: uint32(i),
				Typ: plan.Type{Id: int32(tables.def.colTypes[i].Oid)},
			})
		}
		def.Pkey = &plan.PrimaryKeyDef{Names: names[:len(tables.def.pkColIdxes)], PkeyColName: names[tables.def.pkColIdx]}
	}
	for i, rel := range []engine.Relation{tables.tarRel, tables.baseRel} {
		id := uint64(i + 1)
		rel.(*mock_frontend.MockRelation).EXPECT().GetTableID(gomock.Any()).Return(id).AnyTimes()
		setSchema(rel.GetTableDef(ctx), id, [][]string{tables.def.colNames, tables.def.baseColNames}[i])
	}
	txn := mock_frontend.NewMockTxnOperator(ctrl)
	storage := mock_frontend.NewMockEngine(ctrl)
	ses.txnHandler = &TxnHandler{storage: storage, txnOp: txn}
	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	if mode == "reader" {
		tables.lcaReaderProbeMode = &atomic.Bool{}
		tables.lcaReaderProbeMode.Store(true)
		original := scanSnapshotRelationWithPreopened
		t.Cleanup(func() { scanSnapshotRelationWithPreopened = original })
		scanSnapshotRelationWithPreopened = func(
			_ context.Context, _ string, _ *Session, id uint64, ts types.TS, _ engine.Relation,
			attrs []string, typs []types.Type, _ *plan.Expr, _ int, consume func(*batch.Batch) error,
		) error {
			row := parentRow
			if id == 1 {
				require.Equal(t, fork, ts)
				require.Equal(t, tables.def.baseLCAColNames, attrs)
			} else {
				require.Equal(t, commit, ts)
				require.Equal(t, creation, attrs)
				row = childRow
			}
			rows := buildIntDataBatch(t, mp, attrs, typs, [][]any{row})
			defer rows.Clean(mp)
			return consume(rows)
		}
	}
	for _, side := range []struct {
		id    uint64
		at    types.TS
		names []string
		row   []any
	}{{2, commit, creation, childRow}, {1, fork, tables.def.baseLCAColNames, parentRow}} {
		op := mock_frontend.NewMockTxnOperator(ctrl)
		txn.EXPECT().CloneSnapshotOp(side.at.ToTimestamp()).Return(op)
		rel := mock_frontend.NewMockRelation(ctrl)
		def := &plan.TableDef{Name: "snapshot_table", DbName: "db1"}
		setSchema(def, side.id, side.names)
		rel.EXPECT().GetTableDef(gomock.Any()).Return(def)
		storage.EXPECT().GetRelationById(gomock.Any(), op, side.id).Return("db1", def.Name, rel, nil)
		if mode == "sql" {
			bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string) error {
				require.Contains(t, sql, side.at.ToString())
				projection, join, _ := strings.Cut(sql, " on ")
				var cols []string
				for _, name := range side.names {
					cols = append(cols, "lca."+quoteIdentifierForSQL(name))
				}
				require.Contains(t, projection, strings.Join(cols, ", "))
				for _, idx := range tables.def.pkColIdxes {
					require.Contains(t, join, cols[idx])
				}
				return nil
			})
			result := &MysqlResultSet{}
			for _, name := range append([]string{"ordinal"}, side.names...) {
				col := &MysqlColumn{}
				col.SetName(name)
				col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				if name == catalog.CPrimaryKeyColName {
					col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
				}
				result.AddColumn(col)
			}
			result.AddRow(append([]any{int64(0)}, side.row...))
			bh.EXPECT().GetExecResultSet().Return([]interface{}{result})
			bh.EXPECT().ClearExecResultSet()
		}
	}
	pk := tables.def.pkColIdx
	keys := buildIntDataBatch(t, mp, []string{"id"}, tables.def.colTypes[pk:pk+1], [][]any{{parentRow[pk]}})
	defer keys.Clean(mp)
	err := checkPickChildCommit(ctx, ses, bh, tables, fork, commit, keys.Vecs[0])
	if changed {
		require.EqualError(t, err, ambiguousPickClone(ctx).Error())
	} else {
		require.NoError(t, err)
	}
}

func TestDataBranchHistoricalProbeStuffMapsOnlyBaseEndpointNames(t *testing.T) {
	ctrl := gomock.NewController(t)
	targetRel := mock_frontend.NewMockRelation(ctrl)
	baseRel := mock_frontend.NewMockRelation(ctrl)
	historicalTargetRel := mock_frontend.NewMockRelation(ctrl)
	targetRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(2)).AnyTimes()
	baseRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(3)).AnyTimes()
	historicalTargetRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(4)).AnyTimes()
	tblStuff := tableStuff{tarRel: targetRel, baseRel: baseRel}
	tblStuff.def.baseColNames = []string{"a", "base_name"}
	tblStuff.def.lcaColNames = []string{"a", "ancestor_name"}

	targetProbe := dataBranchHistoricalProbeStuff(context.Background(), tblStuff, targetRel)
	require.Nil(t, targetProbe.def.lcaColNames)

	baseProbe := dataBranchHistoricalProbeStuff(context.Background(), tblStuff, baseRel)
	require.Equal(t, []string{"a", "base_name"}, baseProbe.def.lcaColNames)

	historicalTargetProbe := dataBranchHistoricalProbeStuff(
		context.Background(), tblStuff, historicalTargetRel,
	)
	require.Nil(t, historicalTargetProbe.def.lcaColNames)
	require.Same(t, targetRel, historicalTargetProbe.tarRel)
}

func TestDataBranchHistoricalHydrationRejectsMismatchedRelationSnapshot(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newValidateSession(t)
	mp := ses.proc.Mp()
	tables := newTestBranchTableStuff(ctrl)
	tables.lcaProbeTableId = 99
	tables.tarRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(ctx).Return(uint64(2))
	tables.baseRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(ctx).Return(uint64(3))
	const segmentID = uint64(4)
	segment := mock_frontend.NewMockRelation(ctrl)
	segment.EXPECT().GetTableID(gomock.Any()).Return(segmentID).Times(2)
	// The surviving generation was opened at the ALTER boundary, after BETWEEN's upper bound.
	betweenTo := types.BuildTS(10, 2)
	alterBoundary := types.BuildTS(20, 0)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	probeTxn := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().CloneSnapshotOp(betweenTo.ToTimestamp()).Return(probeTxn)
	storage := mock_frontend.NewMockEngine(ctrl)
	lookupErr := moerr.NewInternalErrorNoCtx("cannot reopen hydration relation at BETWEEN upper bound")
	storage.EXPECT().GetRelationById(gomock.Any(), probeTxn, segmentID).Return("", "", nil, lookupErr)
	ses.txnHandler = &TxnHandler{storage: storage, txnOp: txnOp}

	projected := buildIntDataBatch(t, mp, []string{catalog.Row_ID, "id"},
		[]types.Type{types.T_Rowid.ToType(), types.T_int64.ToType()}, [][]any{{types.Rowid{}, int64(1)}})
	defer projected.Clean(mp)
	err := hydrateHistoricalDataBranchBatch(ctx, ses, projected, tables, branchIdentity{}, segment, betweenTo, alterBoundary, nil)
	require.ErrorIs(t, err, lookupErr)
}

func TestConstructChangeHandleBetweenCompactsHydrationSnapshot(t *testing.T) {
	ts := func(seconds int64) types.TS { return types.BuildTS(seconds*1_000_000_000, 0) }
	alter := ts(30)
	for _, tc := range []struct {
		name      string
		betweenTo types.TS
	}{
		{name: "upper bound before handle snapshot", betweenTo: ts(25)},
		{name: "upper bound matches handle snapshot", betweenTo: alter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ctrl := gomock.NewController(t)
			ses := newValidateSession(t)
			mp := ses.proc.Mp()
			now := ts(50)
			betweenFrom := ts(12)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().SnapshotTS().Return(now.ToTimestamp()).AnyTimes()
			backTxn := mock_frontend.NewMockTxnOperator(ctrl)
			bh := &backExec{backSes: &backSession{feSessionImpl: feSessionImpl{
				txnHandler: &TxnHandler{txnOp: backTxn},
			}}}
			storage := mock_frontend.NewMockEngine(ctrl)
			ses.txnHandler = &TxnHandler{storage: storage, txnOp: txnOp}

			tables := newTestBranchTableStuff(ctrl)
			const databaseID = uint64(7)
			const segmentID, hydrationID, targetID, baseID = uint64(101), uint64(102), uint64(103), uint64(104)
			creation := []types.TS{ts(5), ts(10), ts(20), alter}
			generationIDs := []uint64{100, segmentID, hydrationID, targetID}
			openedAt := []types.TS{creation[1], creation[2], creation[3]}
			sourceDef := newTestBranchTableDef("before_alter", "old_name")
			sourceDef.Cols[2].Name = "dropped"
			hydrationDef := newTestBranchTableDef("at_bound", "name_at_bound")
			hydrationDef.Cols[1].OriginName = "old_name"
			// The third column in the bounded schema is a new column.
			hydrationDef.Cols[2].ColId, hydrationDef.Cols[2].Seqnum = 4, 3
			targetDef := tables.tarRel.GetTableDef(ctx)
			targetDef.Cols[1].OriginName = "name_at_bound"
			targetDef.Cols[2].ColId, targetDef.Cols[2].Seqnum = 4, 3
			target := tables.tarRel.(*mock_frontend.MockRelation)
			base := tables.baseRel.(*mock_frontend.MockRelation)
			target.EXPECT().GetTableID(gomock.Any()).Return(targetID).AnyTimes()
			target.EXPECT().GetDBID(gomock.Any()).Return(databaseID).AnyTimes()
			base.EXPECT().GetTableID(gomock.Any()).Return(baseID).AnyTimes()
			base.EXPECT().GetDBID(gomock.Any()).Return(databaseID).AnyTimes()

			// Keep two intermediate generations. Next projects changes from the
			// first and hydrates them against the last surviving generation.
			segments := make([]*mock_frontend.MockRelation, len(openedAt))
			for i, def := range []*plan.TableDef{sourceDef, sourceDef, hydrationDef} {
				rel := mock_frontend.NewMockRelation(ctrl)
				id := generationIDs[i]
				rel.EXPECT().GetTableID(gomock.Any()).Return(id).AnyTimes()
				rel.EXPECT().GetDBID(gomock.Any()).Return(databaseID).AnyTimes()
				rel.EXPECT().GetTableName().Return(def.Name).AnyTimes()
				rel.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
				openTxn := mock_frontend.NewMockTxnOperator(ctrl)
				backTxn.EXPECT().CloneSnapshotOp(openedAt[i].ToTimestamp()).Return(openTxn)
				storage.EXPECT().GetRelationById(gomock.Any(), openTxn, id).Return(def.DbName, def.Name, rel, nil)
				segments[i] = rel
			}
			// The collection range retains the generation opened at the ALTER. Hydration
			// must use the separate relation opened at the requested upper bound.
			upperRel := mock_frontend.NewMockRelation(ctrl)
			upperRel.EXPECT().GetTableID(gomock.Any()).Return(hydrationID).AnyTimes()
			upperRel.EXPECT().GetTableName().Return(hydrationDef.Name).AnyTimes()
			upperRel.EXPECT().GetTableDef(gomock.Any()).Return(hydrationDef).AnyTimes()
			upperTxn := mock_frontend.NewMockTxnOperator(ctrl)
			backTxn.EXPECT().CloneSnapshotOp(tc.betweenTo.ToTimestamp()).Return(upperTxn)
			storage.EXPECT().GetRelationById(gomock.Any(), upperTxn, hydrationID).
				Return(hydrationDef.DbName, hydrationDef.Name, upperRel, nil)
			tables.tarPathDefs = []*plan.TableDef{sourceDef, sourceDef, hydrationDef, targetDef}
			sourceHandle := mock_frontend.NewMockChangesHandle(ctrl)
			rowID := buildHashDiffRowID(t, 1)
			commit := ts(15)
			sourceHandle.EXPECT().Next(gomock.Any(), mp).DoAndReturn(
				func(context.Context, *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
					data := buildIntDataBatch(t, mp,
						[]string{catalog.Row_ID, "id", "old_name", "dropped", objectio.DefaultCommitTS_Attr},
						[]types.Type{types.T_Rowid.ToType(), tables.def.colTypes[0], tables.def.colTypes[1], tables.def.colTypes[2], types.T_TS.ToType()},
						[][]any{{rowID, int64(1), "before alter", "discarded", commit}},
					)
					return data, nil, engine.ChangesHandle_Snapshot, nil
				})
			sourceHandle.EXPECT().Close().Return(nil)
			segments[1].EXPECT().CollectChanges(gomock.Any(), betweenFrom.Next(), creation[2], false, mp).
				Return(sourceHandle, nil)
			upperRel.EXPECT().CollectChanges(gomock.Any(), creation[2].Next(), tc.betweenTo, false, mp).
				Return(nil, nil)
			base.EXPECT().CollectChanges(gomock.Any(), types.MinTs(), now, false, mp).Return(nil, nil)

			original := scanSnapshotRelationWithPreopened
			t.Cleanup(func() { scanSnapshotRelationWithPreopened = original })
			scanSnapshotRelationWithPreopened = func(
				_ context.Context, _ string, _ *Session, id uint64, snap types.TS, _ engine.Relation,
				attrs []string, colTypes []types.Type, _ *plan.Expr, _ int, onBatch func(*batch.Batch) error,
			) error {
				var rows [][]any
				switch id {
				case catalog.MO_DATABASE_ID:
					rows = [][]any{{databaseID, types.UnixToTimestamp(1)}}
				case catalog.MO_TABLES_ID:
					require.Equal(t, []string{catalog.SystemRelAttr_ID, objectio.DefaultCommitTS_Attr, catalog.SystemRelAttr_Version}, attrs)
					switch snap {
					case openedAt[0]:
						rows = [][]any{{generationIDs[0], creation[0]}}
					case openedAt[1]:
						rows = [][]any{{segmentID, creation[1]}}
					case openedAt[2]:
						rows = [][]any{{hydrationID, creation[2]}}
					case now:
						rows = [][]any{{targetID, alter}, {baseID, creation[0]}}
					default:
						t.Fatalf("unexpected catalog snapshot %s", snap.ToString())
					}
					for i := range rows {
						rows[i] = append(rows[i], uint32(0))
					}
				default:
					t.Fatalf("unexpected catalog relation %d", id)
				}
				read := buildIntDataBatch(t, mp, attrs, colTypes, rows)
				defer read.Clean(mp)
				return onBatch(read)
			}
			info := &branchMetaInfo{
				pathFromLCAToTar:            generationIDs,
				pathFromLCAToTarLineageOnly: []bool{false, true, true, true},
				pathFromLCAToTarTS:          []types.TS{{}, openedAt[0], openedAt[1], openedAt[2]},
				pathFromLCAToBase:           []uint64{baseID},
				pathFromLCAToBaseTS:         []types.TS{{}},
			}
			targetHandles, openBase, err := constructChangeHandle(ctx, ses, bh, &tables, info, nil, &betweenFrom, &tc.betweenTo, nil)
			require.NoError(t, err)
			baseHandles, err := openBase(ctx)
			for _, h := range append(targetHandles, baseHandles...) {
				t.Cleanup(func() { require.NoError(t, h.Close()) })
			}
			require.NoError(t, err)
			require.Len(t, targetHandles, 2)

			probeTxn := mock_frontend.NewMockTxnOperator(ctrl)
			lookupErr := moerr.NewInternalErrorNoCtx("cannot reopen the bounded hydration relation")
			txnOp.EXPECT().CloneSnapshotOp(tc.betweenTo.ToTimestamp()).Return(probeTxn)
			storage.EXPECT().GetRelationById(gomock.Any(), probeTxn, hydrationID).Return("", "", nil, lookupErr)
			scanSnapshotRelationWithPreopened = original
			stubDataBranchSnapshotRowsAfterRanges(t, upperRel, []string{"id", "name_at_bound", "hidden"},
				[]any{int64(1), "renamed", "added by alter"})

			data, tombstone, hint, err := targetHandles[0].Next(ctx, mp)
			if data != nil {
				defer data.Clean(mp)
			}
			if tombstone != nil {
				defer tombstone.Clean(mp)
			}
			require.Nil(t, tombstone)
			require.NoError(t, err)
			require.Equal(t, engine.ChangesHandle_Snapshot, hint)
			require.NotNil(t, data)
			require.Equal(t, 1, data.RowCount())
			require.Equal(t, rowID, vector.GetFixedAtNoTypeCheck[types.Rowid](data.Vecs[0], 0))
			require.Equal(t, int64(1), vector.GetFixedAtNoTypeCheck[int64](data.Vecs[1], 0))
			require.Equal(t, "renamed", string(data.Vecs[2].GetBytesAt(0)))
			require.Equal(t, "added by alter", string(data.Vecs[3].GetBytesAt(0)))
			require.Equal(t, commit, vector.GetFixedAtNoTypeCheck[types.TS](data.Vecs[4], 0))
		})
	}
}

func TestLCAProbeColumnLayoutExcludesIncompatibleTargetOnlyColumn(t *testing.T) {
	lcaDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "a", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "c", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int32)}},
		{Name: catalog.Row_ID, ColId: 3, Seqnum: 2, Typ: plan.Type{Id: int32(types.T_Rowid)}},
	}}
	targetDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "a", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "c", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}},
	}}

	layout, err := buildLCAProbeColumnLayout(
		lcaDef,
		targetDef,
		[]string{"a", "c"},
		[]types.Type{types.T_int64.ToType(), types.New(types.T_varchar, 20, 0)},
		[]int{1},
		nil,
		false,
	)

	require.NoError(t, err)
	require.Equal(t, []string{"a"}, layout.attrs)
	require.Equal(t, []int{0}, layout.targetIdxes)
}

func TestLCAProbeColumnLayoutRejectsIncompatibleCommonColumn(t *testing.T) {
	lcaDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "a", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "b", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int32)}},
	}}
	targetDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "a", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "b", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}},
	}}

	_, err := buildLCAProbeColumnLayout(
		lcaDef,
		targetDef,
		[]string{"a", "b"},
		[]types.Type{types.T_int64.ToType(), types.New(types.T_varchar, 20, 0)},
		nil,
		nil,
		false,
	)

	require.ErrorContains(t, err, "column b has a different type")
}

func TestLCAProbeColumnLayoutIgnoresTargetOnlyRowIDCollision(t *testing.T) {
	lcaDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "a", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: catalog.Row_ID, ColId: 3, Seqnum: 2, Typ: plan.Type{Id: int32(types.T_Rowid)}},
	}}
	targetDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "a", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "c", ColId: 3, Seqnum: 2, Typ: plan.Type{Id: int32(types.T_int32)}},
	}}

	layout, err := buildLCAProbeColumnLayout(
		lcaDef,
		targetDef,
		[]string{"a", "c"},
		[]types.Type{types.T_int64.ToType(), types.T_int32.ToType()},
		[]int{1},
		nil,
		false,
	)

	require.NoError(t, err)
	require.Equal(t, []string{"a"}, layout.attrs)
	require.Equal(t, []int{0}, layout.targetIdxes)
}

func TestLCAProbeColumnLayoutIgnoresUnrelatedIdentityCollision(t *testing.T) {
	lcaDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "a", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "b", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
	}}
	targetDef := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "a", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "c", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
	}}

	layout, err := buildLCAProbeColumnLayout(
		lcaDef,
		targetDef,
		[]string{"a", "c"},
		[]types.Type{types.T_int64.ToType(), types.T_int64.ToType()},
		nil,
		nil,
		false,
	)

	require.NoError(t, err)
	require.Equal(t, []string{"a"}, layout.attrs)
	require.Equal(t, []int{0}, layout.targetIdxes)
}

func TestLCAProbeResultTargetIndexes(t *testing.T) {
	layout := lcaProbeLayout{targetIdxes: []int{1, 2}}

	got, err := lcaProbeResultTargetIndexes(layout, 3, 2, false)
	require.NoError(t, err)
	require.Equal(t, []int{1, 2}, got, "SQL probe returns only LCA/common columns")

	got, err = lcaProbeResultTargetIndexes(layout, 3, 3, true)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2}, got, "reader fallback returns the full target layout")

	_, err = lcaProbeResultTargetIndexes(layout, 3, 1, false)
	require.ErrorContains(t, err, "unexpected LCA probe result width")
}

func TestDataBranchHistoricalProbeStuff(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ctx := context.Background()
	targetRel := mock_frontend.NewMockRelation(ctrl)
	baseRel := mock_frontend.NewMockRelation(ctrl)
	targetRel.EXPECT().GetTableID(ctx).Return(uint64(10)).AnyTimes()
	baseRel.EXPECT().GetTableID(ctx).Return(uint64(20)).AnyTimes()
	tblStuff := tableStuff{tarRel: targetRel, baseRel: baseRel}
	tblStuff.def.tarOnlyIdxes = []int{2}

	targetProbe := dataBranchHistoricalProbeStuff(ctx, tblStuff, targetRel)
	require.Same(t, targetRel, targetProbe.lcaRel)
	require.Same(t, targetRel, targetProbe.tarRel)
	require.Nil(t, targetProbe.def.tarOnlyIdxes)

	baseProbe := dataBranchHistoricalProbeStuff(ctx, tblStuff, baseRel)
	require.Same(t, baseRel, baseProbe.lcaRel)
	require.Same(t, targetRel, baseProbe.tarRel)
	require.Equal(t, []int{2}, baseProbe.def.tarOnlyIdxes)
}
func makeTestBranchTableStuffFakePK(tblStuff *tableStuff) {
	tblStuff.def.pkKind = fakeKind
	tblStuff.def.pkColIdxes = []int{0, 1}
	tblStuff.def.pkColIdx = 0
}

func buildTestBranchHashmap(
	t *testing.T,
	mp *mpool.MPool,
	colTypes []types.Type,
	rows [][]any,
	options ...databranchutils.BranchHashmapOption,
) databranchutils.BranchHashmap {
	t.Helper()

	vecs := make([]*vector.Vector, len(colTypes))
	for i, typ := range colTypes {
		vecs[i] = vector.NewVec(typ, mp)
		defer vecs[i].Free(mp)
	}
	for _, row := range rows {
		require.Len(t, row, len(colTypes))
		for i, val := range row {
			require.NoError(t, appendTestVectorValue(vecs[i], val, mp))
		}
	}

	options = append([]databranchutils.BranchHashmapOption{databranchutils.WithBranchHashmapShardCount(1)}, options...)
	hm, err := databranchutils.NewBranchHashmap(options...)
	require.NoError(t, err)
	require.NoError(t, hm.PutByVectors(vecs, []int{0}))
	return hm
}

func appendTestVectorValue(vec *vector.Vector, val any, mp *mpool.MPool) error {
	if val == nil {
		return vector.AppendAny(vec, nil, true, mp)
	}
	switch x := val.(type) {
	case int64:
		return vector.AppendFixed(vec, x, false, mp)
	case uint64:
		return vector.AppendFixed(vec, x, false, mp)
	case types.Rowid:
		return vector.AppendFixed(vec, x, false, mp)
	case string:
		return vector.AppendBytes(vec, []byte(x), false, mp)
	case []byte:
		return vector.AppendBytes(vec, x, false, mp)
	default:
		return vector.AppendAny(vec, x, false, mp)
	}
}

func decodeCapturedRows(t *testing.T, bat *batch.Batch, colTypes []types.Type) [][]any {
	t.Helper()

	rows := make([][]any, 0, bat.RowCount())
	for rowIdx := 0; rowIdx < bat.RowCount(); rowIdx++ {
		row := make([]any, len(colTypes))
		for colIdx, typ := range colTypes {
			vec := bat.Vecs[colIdx]
			if vec.GetNulls().Contains(uint64(rowIdx)) {
				row[colIdx] = nil
				continue
			}
			switch typ.Oid {
			case types.T_int64:
				row[colIdx] = vector.MustFixedColWithTypeCheck[int64](vec)[rowIdx]
			case types.T_varchar:
				row[colIdx] = string(vec.GetBytesAt(rowIdx))
			default:
				row[colIdx] = types.DecodeValue(vec.GetRawBytesAt(rowIdx), typ.Oid)
			}
		}
		rows = append(rows, row)
	}
	return rows
}

func stubLCAHistoricalLookup(t *testing.T, ctrl *gomock.Controller, ses *Session, id uint64, def *plan.TableDef) {
	t.Helper()
	original := ses.txnHandler
	var txnOp *mock_frontend.MockTxnOperator
	if original != nil && original.GetTxn() != nil {
		txnOp = original.GetTxn().(*mock_frontend.MockTxnOperator)
	} else {
		txnOp = mock_frontend.NewMockTxnOperator(ctrl)
	}
	snapshotTxn := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().CloneSnapshotOp(types.BuildTS(10, 0).ToTimestamp()).Return(snapshotTxn).AnyTimes()
	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
	storage := mock_frontend.NewMockEngine(ctrl)
	storage.EXPECT().GetRelationById(gomock.Any(), snapshotTxn, id).Return(def.DbName, def.Name, rel, nil).AnyTimes()
	ses.txnHandler = &TxnHandler{storage: storage, txnOp: txnOp}
	t.Cleanup(func() { ses.txnHandler = original })
}

func TestHandleDelsOnLCA_SQLPaths(t *testing.T) {
	ses := newValidateSession(t)

	t.Run("uses historical primary key name after LCA endpoint rename", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tblStuff := newTestBranchTableStuff(ctrl)
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
		tblStuff.def.lcaColNames = []string{"id", "name", "hidden"}
		lcaDef := newTestBranchTableDef("lca_tbl", "name")
		endpointDef := newTestBranchTableDef("lca_tbl", "name")
		endpointDef.Cols[0].Name = "id_new"
		endpointDef.Pkey.Names = []string{"id_new"}
		endpointDef.Pkey.PkeyColName = "id_new"
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().
			GetTableDef(gomock.Any()).Return(endpointDef).AnyTimes()
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().
			GetTableID(gomock.Any()).Return(uint64(75)).AnyTimes()
		stubLCAHistoricalLookup(t, ctrl, ses, 75, lcaDef)

		wantErr := moerr.NewInternalErrorNoCtx("stop after sql capture")
		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, sql string) error {
				require.Contains(t, sql, "lca.`id`")
				require.NotContains(t, sql, "lca.`id_new`")
				return wantErr
			}).
			Times(1)

		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), ses.proc.Mp())
		require.NoError(t, vector.AppendFixed(tBat.Vecs[0], int64(1), false, ses.proc.Mp()))
		tBat.SetRowCount(1)
		defer tBat.Clean(ses.proc.Mp())

		_, err := handleDelsOnLCA(
			context.Background(), ses, bh, tBat, tblStuff,
			types.BuildTS(10, 0).ToTimestamp(),
		)
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("quotes primary key identifiers in generated join", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tblStuff := newTestBranchTableStuff(ctrl)
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
		tblStuff.def.colNames[0] = "select"
		targetDef := tblStuff.tarRel.GetTableDef(context.Background())
		targetDef.Cols[0].Name = "select"
		targetDef.Pkey.Names = []string{"select"}
		targetDef.Pkey.PkeyColName = "select"
		lcaDef := newTestBranchTableDef("lca_tbl", "name")
		lcaDef.Cols[0].Name = "select"
		lcaDef.Pkey.Names = []string{"select"}
		lcaDef.Pkey.PkeyColName = "select"
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(gomock.Any()).Return(uint64(76)).AnyTimes()
		stubLCAHistoricalLookup(t, ctrl, ses, 76, lcaDef)

		wantErr := moerr.NewInternalErrorNoCtx("stop after sql capture")
		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, sql string) error {
				require.Contains(t, sql,
					"as pks(`__mo_data_branch_ordinal`,`__mo_data_branch_pk_0`) on")
				require.Contains(t, sql,
					"lca.`select` = cast(pks.`__mo_data_branch_pk_0` as BIGINT)")
				return wantErr
			}).
			Times(1)

		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), ses.proc.Mp())
		require.NoError(t, vector.AppendFixed(tBat.Vecs[0], int64(1), false, ses.proc.Mp()))
		tBat.SetRowCount(1)
		defer tBat.Clean(ses.proc.Mp())

		_, err := handleDelsOnLCA(
			context.Background(),
			ses,
			bh,
			tBat,
			tblStuff,
			types.BuildTS(10, 0).ToTimestamp(),
		)
		require.ErrorIs(t, err, wantErr)
	})

	for _, group := range dataBranchFloatLiterals {
		t.Run(group.sqlType+" primary key probe preserves bits", func(t *testing.T) {
			ctrl := gomock.NewController(t)
			tblStuff := newTestBranchTableStuff(ctrl)
			lcaRel := mock_frontend.NewMockRelation(ctrl)
			tblStuff.lcaRel = lcaRel
			tblStuff.def.colTypes[0] = group.typ.ToType()
			targetDef := tblStuff.tarRel.GetTableDef(context.Background())
			targetDef.Cols[0].Typ = plan.Type{Id: int32(group.typ)}
			baseDef := tblStuff.baseRel.GetTableDef(context.Background())
			baseDef.Cols[0].Typ = plan.Type{Id: int32(group.typ)}
			lcaDef := newTestBranchTableDef("lca_tbl", "name")
			lcaDef.Cols[0].Typ = plan.Type{Id: int32(group.typ)}
			lcaRel.EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
			lcaRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(76)).AnyTimes()
			stubLCAHistoricalLookup(t, ctrl, ses, 76, lcaDef)

			tBat := batch.NewWithSize(1)
			tBat.Vecs[0] = vector.NewVec(group.typ.ToType(), ses.proc.Mp())
			defer tBat.Clean(ses.proc.Mp())
			var wantRows []string
			for i, value := range group.values {
				require.NoError(t, vector.AppendAny(tBat.Vecs[0], value.value, false, ses.proc.Mp()))
				wantRows = append(wantRows, fmt.Sprintf("row(%d,%s)", i, value.bitLiteral(group.sqlType)))
			}
			tBat.SetRowCount(len(group.values))

			wantErr := moerr.NewInternalErrorNoCtx("stop after sql capture")
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			bh.EXPECT().Exec(gomock.Any(), gomock.Any()).
				DoAndReturn(func(_ context.Context, sql string) error {
					require.Contains(t, sql, "values "+strings.Join(wantRows, ","))
					right := "cast(pks.`__mo_data_branch_pk_0` as " + strings.ToUpper(group.sqlType) + ")"
					require.Contains(t, sql, "serial(lca.`id`) = serial("+right+")")
					return wantErr
				}).
				Times(1)

			_, err := handleDelsOnLCA(
				context.Background(), ses, bh, tBat, tblStuff,
				types.BuildTS(10, 0).ToTimestamp(),
			)
			require.ErrorIs(t, err, wantErr)
		})
	}

	t.Run("temporal primary key probe preserves fractional precision", func(t *testing.T) {
		ses.timeZone = time.UTC
		tests := []struct {
			name    string
			typ     types.Type
			literal string
			cast    string
			value   any
		}{
			{
				name:    "datetime(6)",
				typ:     types.New(types.T_datetime, 0, 6),
				literal: "2024-01-01 00:00:00.000001",
				cast:    "DATETIME(6)",
			},
			{
				name:    "timestamp(6)",
				typ:     types.New(types.T_timestamp, 0, 6),
				literal: "2024-01-01 00:00:00.000001",
				cast:    "TIMESTAMP(6)",
			},
			{
				name:    "time(6)",
				typ:     types.New(types.T_time, 0, 6),
				literal: "00:00:00.000001",
				cast:    "TIME(6)",
			},
		}
		for i := range tests {
			tc := &tests[i]
			var err error
			switch tc.typ.Oid {
			case types.T_datetime:
				tc.value, err = types.ParseDatetime(tc.literal, tc.typ.Scale)
			case types.T_timestamp:
				tc.value, err = types.ParseTimestamp(ses.timeZone, tc.literal, tc.typ.Scale)
			case types.T_time:
				tc.value, err = types.ParseTime(tc.literal, tc.typ.Scale)
			}
			require.NoError(t, err)
		}

		runProbe := func(t *testing.T, tc struct {
			name    string
			typ     types.Type
			literal string
			cast    string
			value   any
		}, composite bool) {
			t.Helper()
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			tblStuff := newTestBranchTableStuff(ctrl)
			tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
			tblStuff.def.colTypes[0] = tc.typ
			if composite {
				tblStuff.def.pkKind = compositeKind
				tblStuff.def.pkColIdxes = []int{0, 1}
				tblStuff.def.colTypes = []types.Type{
					tc.typ,
					types.T_int64.ToType(),
					types.T_varchar.ToType(),
				}
			}

			targetDef := tblStuff.tarRel.GetTableDef(context.Background())
			targetDef.Cols[0].Typ = plan.Type{Id: int32(tc.typ.Oid), Scale: tc.typ.Scale}
			lcaDef := newTestBranchTableDef("lca_tbl", "name")
			lcaDef.Cols[0].Typ = targetDef.Cols[0].Typ
			if composite {
				targetDef.Cols[1].Typ = plan.Type{Id: int32(types.T_int64)}
				lcaDef.Cols[1].Typ = targetDef.Cols[1].Typ
			}
			tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().
				GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
			tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().
				GetTableID(gomock.Any()).Return(uint64(82)).AnyTimes()
			stubLCAHistoricalLookup(t, ctrl, ses, 82, lcaDef)

			wantErr := moerr.NewInternalErrorNoCtx("stop after sql capture")
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string) error {
				wantLiteral := "'" + tc.literal + "'"
				if ts, ok := tc.value.(types.Timestamp); ok {
					wantLiteral = fmt.Sprintf("bit_cast(unhex('%x') AS %s)", types.EncodeTimestamp(&ts), tc.cast)
				}
				if composite {
					require.Contains(t, sql, "values row(0,"+wantLiteral+", 7)")
					require.Contains(t, sql,
						"lca.`name` = cast(pks.`__mo_data_branch_pk_1` as BIGINT)")
				} else {
					require.Contains(t, sql, "values row(0,"+wantLiteral+")")
				}
				require.Contains(t, sql,
					"lca.`id` = cast(pks.`__mo_data_branch_pk_0` as "+tc.cast+")")
				return wantErr
			}).Times(1)

			tBat := batch.NewWithSize(1)
			if composite {
				tBat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), ses.proc.Mp())
				packer := types.NewPacker()
				defer packer.Close()
				switch value := tc.value.(type) {
				case types.Datetime:
					packer.EncodeDatetime(value)
				case types.Timestamp:
					packer.EncodeTimestamp(value)
				case types.Time:
					packer.EncodeTime(value)
				}
				packer.EncodeInt64(7)
				require.NoError(t, vector.AppendBytes(tBat.Vecs[0], packer.GetBuf(), false, ses.proc.Mp()))
			} else {
				tBat.Vecs[0] = vector.NewVec(tc.typ, ses.proc.Mp())
				switch value := tc.value.(type) {
				case types.Datetime:
					require.NoError(t, vector.AppendFixed(tBat.Vecs[0], value, false, ses.proc.Mp()))
				case types.Timestamp:
					require.NoError(t, vector.AppendFixed(tBat.Vecs[0], value, false, ses.proc.Mp()))
				case types.Time:
					require.NoError(t, vector.AppendFixed(tBat.Vecs[0], value, false, ses.proc.Mp()))
				}
			}
			tBat.SetRowCount(1)
			defer tBat.Clean(ses.proc.Mp())

			_, err := handleDelsOnLCA(
				context.Background(), ses, bh, tBat, tblStuff,
				types.BuildTS(10, 0).ToTimestamp(),
			)
			require.ErrorIs(t, err, wantErr)
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				runProbe(t, tc, false)
			})
		}
		t.Run("datetime(6) first column of composite primary key", func(t *testing.T) {
			runProbe(t, tests[0], true)
		})
		t.Run("timestamp(6) first column of composite primary key", func(t *testing.T) {
			runProbe(t, tests[1], true)
		})
	})

	t.Run("internal aliases do not collide with user primary key", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tblStuff := newTestBranchTableStuff(ctrl)
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
		tblStuff.def.colNames[0] = "__idx_"
		targetDef := tblStuff.tarRel.GetTableDef(context.Background())
		targetDef.Cols[0].Name = "__idx_"
		targetDef.Pkey.Names = []string{"__idx_"}
		targetDef.Pkey.PkeyColName = "__idx_"
		lcaDef := newTestBranchTableDef("lca_tbl", "name")
		lcaDef.Cols[0].Name = "__idx_"
		lcaDef.Pkey.Names = []string{"__idx_"}
		lcaDef.Pkey.PkeyColName = "__idx_"
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().
			GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().
			GetTableID(gomock.Any()).Return(uint64(76)).AnyTimes()
		stubLCAHistoricalLookup(t, ctrl, ses, 76, lcaDef)

		wantErr := moerr.NewInternalErrorNoCtx("stop after sql capture")
		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, sql string) error {
				require.Contains(t, sql,
					"select pks.`__mo_data_branch_ordinal`, lca.`__idx_`")
				require.Contains(t, sql,
					"as pks(`__mo_data_branch_ordinal`,`__mo_data_branch_pk_0`) on")
				require.Contains(t, sql,
					"lca.`__idx_` = cast(pks.`__mo_data_branch_pk_0` as BIGINT)")
				require.Contains(t, sql, "order by pks.`__mo_data_branch_ordinal`")
				require.NotContains(t, sql, "as pks(__idx_,")
				return wantErr
			}).
			Times(1)

		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), ses.proc.Mp())
		require.NoError(t, vector.AppendFixed(tBat.Vecs[0], int64(1), false, ses.proc.Mp()))
		tBat.SetRowCount(1)
		defer tBat.Clean(ses.proc.Mp())

		_, err := handleDelsOnLCA(
			context.Background(),
			ses,
			bh,
			tBat,
			tblStuff,
			types.BuildTS(10, 0).ToTimestamp(),
		)
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("target-only first column preserves LCA delete", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tblStuff := newTestBranchTableStuff(ctrl)
		defer tblStuff.retPool.freeAllRetBatches(ses.proc.Mp())
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
		tblStuff.def.colNames = []string{"added", "id", "name"}
		tblStuff.def.colTypes = []types.Type{
			types.T_int64.ToType(),
			types.T_int64.ToType(),
			types.T_varchar.ToType(),
		}
		tblStuff.def.visibleIdxes = []int{0, 1, 2}
		tblStuff.def.pkColIdx = 1
		tblStuff.def.pkColIdxes = []int{1}
		targetDef := tblStuff.tarRel.GetTableDef(context.Background())
		targetDef.Cols = []*plan.ColDef{
			{Name: "added", ColId: 4, Seqnum: 3, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "id", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "name", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_varchar)}},
		}
		lcaDef := &plan.TableDef{
			DbName: "db1",
			Name:   "lca_tbl",
			Pkey: &plan.PrimaryKeyDef{
				Names:       []string{"id"},
				PkeyColName: "id",
			},
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "name", Typ: plan.Type{Id: int32(types.T_varchar)}},
			},
		}
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(gomock.Any()).Return(uint64(76)).AnyTimes()
		stubLCAHistoricalLookup(t, ctrl, ses, 76, lcaDef)

		mrs := &MysqlResultSet{}
		for _, col := range []struct {
			name string
			typ  defines.MysqlType
		}{
			{name: "__idx_", typ: defines.MYSQL_TYPE_LONGLONG},
			{name: "id", typ: defines.MYSQL_TYPE_LONGLONG},
			{name: "name", typ: defines.MYSQL_TYPE_VARCHAR},
		} {
			mysqlCol := &MysqlColumn{}
			mysqlCol.SetName(col.name)
			mysqlCol.SetColumnType(col.typ)
			mrs.AddColumn(mysqlCol)
		}
		mrs.AddRow([]interface{}{int64(0), int64(1), "alice"})

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).Times(1)
		bh.EXPECT().GetExecResultSet().Return([]interface{}{mrs}).Times(1)
		bh.EXPECT().ClearExecResultSet().Times(1)

		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), ses.proc.Mp())
		require.NoError(t, vector.AppendFixed(tBat.Vecs[0], int64(1), false, ses.proc.Mp()))
		tBat.SetRowCount(1)
		defer tBat.Clean(ses.proc.Mp())

		dBat, err := handleDelsOnLCA(
			context.Background(), ses, bh, tBat, tblStuff,
			types.BuildTS(10, 0).ToTimestamp(),
		)
		require.NoError(t, err)
		require.Equal(t, 1, dBat.RowCount())
		require.True(t, dBat.Vecs[0].IsNull(0))
		require.Equal(t, []int64{1}, vector.MustFixedColWithTypeCheck[int64](dBat.Vecs[1]))
		require.Equal(t, "alice", string(dBat.Vecs[2].GetBytesAt(0)))
		require.Zero(t, tBat.RowCount())
		tblStuff.retPool.releaseRetBatch(dBat, false)
	})

	t.Run("sql result keeps hits and leaves misses in tombstone batch", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tblStuff := newTestBranchTableStuff(ctrl)
		defer tblStuff.retPool.freeAllRetBatches(ses.proc.Mp())
		targetTblDef := tblStuff.tarRel.GetTableDef(context.Background())
		targetTblDef.Cols[1].OriginName = "b"
		targetTblDef.Cols[1].Name = "bb"
		tblStuff.def.colNames[1] = "bb"
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
		lcaDef := newTestBranchTableDef("lca_tbl", "b")
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()
		stubLCAHistoricalLookup(t, ctrl, ses, 77, lcaDef)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string) error {
			require.Contains(t, sql, "lca.`b`")
			require.NotContains(t, sql, "lca.`bb`")
			return nil
		}).Times(1)
		bh.EXPECT().GetExecResultSet().Return([]interface{}{buildLCAProbeResultSet()}).Times(1)
		bh.EXPECT().ClearExecResultSet().Times(1)

		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), ses.proc.Mp())
		require.NoError(t, vector.AppendFixed(tBat.Vecs[0], int64(1), false, ses.proc.Mp()))
		require.NoError(t, vector.AppendFixed(tBat.Vecs[0], int64(2), false, ses.proc.Mp()))
		tBat.SetRowCount(2)
		defer tBat.Clean(ses.proc.Mp())

		dBat, err := handleDelsOnLCA(
			context.Background(),
			ses,
			bh,
			tBat,
			tblStuff,
			types.BuildTS(10, 0).ToTimestamp(),
		)
		require.NoError(t, err)
		require.Equal(t, 1, dBat.RowCount())
		require.Equal(t, int64(1), vector.MustFixedColWithTypeCheck[int64](dBat.Vecs[0])[0])
		require.Equal(t, "alice", string(dBat.Vecs[1].GetBytesAt(0)))
		require.Equal(t, "h1", string(dBat.Vecs[2].GetBytesAt(0)))
		require.Equal(t, []int64{2}, vector.MustFixedColWithTypeCheck[int64](tBat.Vecs[0]))
		tblStuff.retPool.releaseRetBatch(dBat, false)
	})

	t.Run("recoverable sql error falls back to reader mode", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tblStuff := newTestBranchTableStuff(ctrl)
		defer tblStuff.retPool.freeAllRetBatches(ses.proc.Mp())
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
		tblStuff.lcaReaderProbeMode = &atomic.Bool{}
		lcaDef := newTestBranchTableDef("lca_tbl", "name")
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(gomock.Any()).Return(uint64(78)).AnyTimes()
		stubLCAHistoricalLookup(t, ctrl, ses, 78, lcaDef)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(moerr.NewBadDBNoCtx("snapshot_gc")).Times(1)

		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), ses.proc.Mp())
		tBat.SetRowCount(0)
		defer tBat.Clean(ses.proc.Mp())

		dBat, err := handleDelsOnLCA(
			context.Background(),
			ses,
			bh,
			tBat,
			tblStuff,
			types.BuildTS(10, 0).ToTimestamp(),
		)
		require.NoError(t, err)
		require.NotNil(t, dBat)
		require.Equal(t, 0, dBat.RowCount())
		require.Equal(t, 0, tBat.RowCount())
		require.True(t, tblStuff.lcaReaderProbeMode.Load())
		tblStuff.retPool.releaseRetBatch(dBat, false)
	})

	t.Run("recoverable sql error returns fallback error when reader probe fails", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().SnapshotTS().Return(types.BuildTS(10, 0).ToTimestamp()).AnyTimes()
		txnOp.EXPECT().CloneSnapshotOp(gomock.Any()).Return(txnOp)

		eng := mock_frontend.NewMockEngine(ctrl)
		rangeRel := mock_frontend.NewMockRelation(ctrl)
		lcaDef := newTestBranchTableDef("lca_tbl", "name")
		rangeRel.EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).Times(2)
		rangeRel.EXPECT().Ranges(gomock.Any(), gomock.Any()).
			Return(readutil.NewBlockListRelationData(0), nil).
			Times(1)
		eng.EXPECT().GetRelationById(gomock.Any(), txnOp, uint64(781)).
			Return("db1", "lca_tbl", rangeRel, nil)

		ses.txnHandler = &TxnHandler{
			storage: eng,
			txnOp:   txnOp,
		}
		t.Cleanup(func() { ses.txnHandler = nil })

		tblStuff := newTestBranchTableStuff(ctrl)
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
		tblStuff.lcaReaderProbeMode = &atomic.Bool{}
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(gomock.Any()).Return(uint64(781)).AnyTimes()

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(moerr.NewBadDBNoCtx("snapshot_gc")).Times(1)

		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), ses.proc.Mp())
		require.NoError(t, vector.AppendFixed(tBat.Vecs[0], int64(1), false, ses.proc.Mp()))
		tBat.SetRowCount(1)
		defer tBat.Clean(ses.proc.Mp())

		_, err := handleDelsOnLCA(
			context.Background(),
			ses,
			bh,
			tBat,
			tblStuff,
			types.BuildTS(10, 0).ToTimestamp(),
		)
		require.Error(t, err)
		require.Contains(t, err.Error(), "snapshot scan requires disttae relation")
		require.True(t, tblStuff.lcaReaderProbeMode.Load())
	})

	t.Run("fake pk sql builder propagates non recoverable error", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tblStuff := newTestBranchTableStuff(ctrl)
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
		tblStuff.def.pkKind = fakeKind
		lcaDef := newTestBranchTableDef("lca_tbl", "name")
		lcaDef.Pkey = &plan.PrimaryKeyDef{
			Names:       []string{"__mo_fake_pk_col"},
			PkeyColName: "__mo_fake_pk_col",
		}
		baseRel := mock_frontend.NewMockRelation(ctrl)
		baseDef := &plan.TableDef{
			Pkey: &plan.PrimaryKeyDef{
				Names:       []string{"__mo_fake_pk_col"},
				PkeyColName: "__mo_fake_pk_col",
			},
		}
		baseRel.EXPECT().GetTableName().Return("base").AnyTimes()
		baseRel.EXPECT().GetTableDef(gomock.Any()).Return(baseDef).AnyTimes()
		tblStuff.baseRel = baseRel
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(gomock.Any()).Return(uint64(79)).AnyTimes()
		stubLCAHistoricalLookup(t, ctrl, ses, 79, lcaDef)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		wantErr := moerr.NewInternalErrorNoCtx("sql failed")
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(wantErr).Times(1)

		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_uint64.ToType(), ses.proc.Mp())
		require.NoError(t, vector.AppendFixed(tBat.Vecs[0], uint64(42), false, ses.proc.Mp()))
		tBat.SetRowCount(1)
		defer tBat.Clean(ses.proc.Mp())

		_, err := handleDelsOnLCA(
			context.Background(),
			ses,
			bh,
			tBat,
			tblStuff,
			types.BuildTS(10, 0).ToTimestamp(),
		)
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("fake pk sql builder uses the hidden key type", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tblStuff := newTestBranchTableStuff(ctrl)
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
		tblStuff.def.pkKind = fakeKind
		tblStuff.def.colNames = []string{"f", "note", catalog.FakePrimaryKeyColName}
		tblStuff.def.colTypes = []types.Type{
			types.T_float64.ToType(),
			types.T_varchar.ToType(),
			types.T_uint64.ToType(),
		}
		tblStuff.def.visibleIdxes = []int{0, 1}
		tblStuff.def.writableIdxes = []int{0, 1}
		tblStuff.def.pkColIdx = 2
		tblStuff.def.pkColIdxes = []int{0, 1}

		targetDef := tblStuff.tarRel.GetTableDef(context.Background())
		targetDef.Cols = []*plan.ColDef{
			{Name: "f", ColId: 1, Typ: plan.Type{Id: int32(types.T_float64)}},
			{Name: "note", ColId: 2, Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: catalog.FakePrimaryKeyColName, ColId: 3, Hidden: true, Typ: plan.Type{Id: int32(types.T_uint64)}},
		}
		targetDef.Pkey = &plan.PrimaryKeyDef{
			Names:       []string{catalog.FakePrimaryKeyColName},
			PkeyColName: catalog.FakePrimaryKeyColName,
		}
		lcaDef := &plan.TableDef{
			DbName: "db1",
			Name:   "lca_tbl",
			Cols:   targetDef.Cols,
			Pkey:   targetDef.Pkey,
		}
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(gomock.Any()).Return(uint64(81)).AnyTimes()
		stubLCAHistoricalLookup(t, ctrl, ses, 81, lcaDef)

		wantErr := moerr.NewInternalErrorNoCtx("stop after sql capture")
		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string) error {
			require.Contains(t, sql,
				"lca.`__mo_fake_pk_col` = cast(pks.`__mo_data_branch_pk_0` as BIGINT UNSIGNED)")
			require.NotContains(t, sql, "serial(lca.`__mo_fake_pk_col`)")
			return wantErr
		}).Times(1)

		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_uint64.ToType(), ses.proc.Mp())
		require.NoError(t, vector.AppendFixed(tBat.Vecs[0], uint64(42), false, ses.proc.Mp()))
		tBat.SetRowCount(1)
		defer tBat.Clean(ses.proc.Mp())

		_, err := handleDelsOnLCA(
			context.Background(), ses, bh, tBat, tblStuff,
			types.BuildTS(10, 0).ToTimestamp(),
		)
		require.ErrorIs(t, err, wantErr)
	})

	t.Run("composite pk sql builder propagates non recoverable error", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tblStuff := newTestBranchTableStuff(ctrl)
		tblStuff.lcaRel = mock_frontend.NewMockRelation(ctrl)
		tblStuff.def.pkKind = compositeKind
		lcaDef := newTestBranchTableDef("lca_tbl", "name")
		lcaDef.Pkey = &plan.PrimaryKeyDef{
			Names:       []string{"id", "name"},
			PkeyColName: "__cpkey__",
		}
		baseRel := mock_frontend.NewMockRelation(ctrl)
		baseDef := &plan.TableDef{
			Pkey: &plan.PrimaryKeyDef{
				Names:       []string{"id", "name"},
				PkeyColName: "__cpkey__",
				CompPkeyCol: &plan.ColDef{Name: "__cpkey__"},
			},
		}
		baseRel.EXPECT().GetTableName().Return("base").AnyTimes()
		baseRel.EXPECT().GetTableDef(gomock.Any()).Return(baseDef).AnyTimes()
		tblStuff.baseRel = baseRel
		tblStuff.def.pkColIdxes = []int{0, 1}
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
		tblStuff.lcaRel.(*mock_frontend.MockRelation).EXPECT().GetTableID(gomock.Any()).Return(uint64(80)).AnyTimes()
		stubLCAHistoricalLookup(t, ctrl, ses, 80, lcaDef)

		bh := mock_frontend.NewMockBackgroundExec(ctrl)
		wantErr := moerr.NewInternalErrorNoCtx("sql failed")
		bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(wantErr).Times(1)

		packer := types.NewPacker()
		packer.EncodeInt64(1)
		packer.EncodeStringType([]byte("alice"))
		defer packer.Close()

		tBat := batch.NewWithSize(1)
		tBat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), ses.proc.Mp())
		require.NoError(t, vector.AppendBytes(tBat.Vecs[0], packer.GetBuf(), false, ses.proc.Mp()))
		tBat.SetRowCount(1)
		defer tBat.Clean(ses.proc.Mp())

		_, err := handleDelsOnLCA(
			context.Background(),
			ses,
			bh,
			tBat,
			tblStuff,
			types.BuildTS(10, 0).ToTimestamp(),
		)
		require.ErrorIs(t, err, wantErr)
	})
}

func openTestDataBranchChanges(handles []engine.ChangesHandle) dataBranchChangeOpener {
	return func(context.Context) ([]engine.ChangesHandle, error) {
		return handles, nil
	}
}

func TestHashDiff_NoLCAWithStubHandles(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	worker, err := ants.NewPool(1)
	require.NoError(t, err)
	defer worker.Release()
	tblStuff.worker = worker
	tblStuff.maxTombstoneBatchCnt = 1
	tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)

	tarData := buildHashDiffDataBatch(t, ses.proc.Mp(), [][]any{
		{int64(1), "old", "h1", commitTSBytes(types.BuildTS(5, 0))},
		{int64(1), "new", "h2", commitTSBytes(types.BuildTS(15, 0))},
	})
	tarTombstone := buildHashDiffTombstoneBatch(t, ses.proc.Mp(), [][]any{
		{int64(1), commitTSBytes(types.BuildTS(10, 0))},
	})
	baseData := buildHashDiffDataBatch(t, ses.proc.Mp(), [][]any{
		{int64(3), "base-only", "hb", commitTSBytes(types.BuildTS(12, 0))},
	})

	var got []capturedBatch
	var mu sync.Mutex
	err = hashDiff(
		context.Background(),
		ses,
		nil,
		tblStuff,
		branchMetaInfo{},
		compositeOption{},
		func(w batchWithKind) (bool, error) {
			rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
			mu.Lock()
			got = append(got, capturedBatch{
				kind: w.kind,
				side: w.side,
				rows: rows,
			})
			if len(rows) == 0 {
				got = got[:len(got)-1]
			}
			mu.Unlock()
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			return false, nil
		},
		[]engine.ChangesHandle{&stubEngineChangesHandle{
			responses: []stubEngineChangesHandleResponse{{
				data:      tarData,
				tombstone: tarTombstone,
			}},
		}},
		openTestDataBranchChanges([]engine.ChangesHandle{&stubEngineChangesHandle{
			responses: []stubEngineChangesHandleResponse{{
				data: baseData,
			}},
		}}),
		nil, // no pickKeyHashmap for DIFF test
	)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, diffInsert, got[0].kind)
	require.Equal(t, diffSideTarget, got[0].side)
	require.Equal(t, [][]any{{int64(1), "new", "h2"}}, got[0].rows)
	require.Equal(t, diffInsert, got[1].kind)
	require.Equal(t, diffSideBase, got[1].side)
	require.Equal(t, [][]any{{int64(3), "base-only", "hb"}}, got[1].rows)
}

func TestHashDiff_NoLCABoundedUpdateKeepsLatestRow(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	worker, err := ants.NewPool(1)
	require.NoError(t, err)
	defer worker.Release()
	tblStuff.worker = worker
	tblStuff.maxTombstoneBatchCnt = 1
	tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)

	updateTS := types.BuildTS(15, 0)
	tarData := buildHashDiffDataBatch(t, ses.proc.Mp(), [][]any{
		{int64(1), "bounded", "h1", commitTSBytes(updateTS)},
	})
	tarTombstone := buildHashDiffTombstoneBatch(t, ses.proc.Mp(), [][]any{
		{int64(1), commitTSBytes(updateTS)},
	})
	baseData := buildHashDiffDataBatch(t, ses.proc.Mp(), [][]any{
		{int64(1), "destination", "h1", commitTSBytes(types.BuildTS(5, 0))},
	})

	var got []capturedBatch
	var mu sync.Mutex
	err = hashDiff(
		context.Background(), ses, nil, tblStuff, branchMetaInfo{},
		compositeOption{
			conflictOpt:  &tree.ConflictOpt{Opt: tree.CONFLICT_ACCEPT},
			expandUpdate: true,
		},
		func(w batchWithKind) (bool, error) {
			rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
			mu.Lock()
			if len(rows) > 0 {
				got = append(got, capturedBatch{
					kind: w.kind, side: w.side, rows: rows, fromUpdate: w.fromUpdate,
				})
			}
			mu.Unlock()
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			return false, nil
		},
		[]engine.ChangesHandle{&stubEngineChangesHandle{responses: []stubEngineChangesHandleResponse{{
			data: tarData, tombstone: tarTombstone,
		}}}},
		openTestDataBranchChanges([]engine.ChangesHandle{&stubEngineChangesHandle{responses: []stubEngineChangesHandleResponse{{
			data: baseData,
		}}}}),
		nil,
	)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, diffDelete, got[0].kind)
	require.Equal(t, diffSideBase, got[0].side)
	require.True(t, got[0].fromUpdate)
	require.Equal(t, [][]any{{int64(1), "destination", "h1"}}, got[0].rows)
	require.Equal(t, diffInsert, got[1].kind)
	require.Equal(t, diffSideTarget, got[1].side)
	require.True(t, got[1].fromUpdate)
	require.Equal(t, [][]any{{int64(1), "bounded", "h1"}}, got[1].rows)
}

func TestHashDiffConflictReportsExpandedUpdatesWithoutValueClaim(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().SnapshotTS().Return(types.BuildTS(20, 0).ToTimestamp()).AnyTimes()
	ses.txnHandler = &TxnHandler{txnOp: txnOp}

	tblStuff := newTestBranchTableStuff(ctrl)
	defer tblStuff.retPool.freeAllRetBatches(ses.proc.Mp())
	worker, err := ants.NewPool(1)
	require.NoError(t, err)
	defer worker.Release()
	tblStuff.worker = worker
	tblStuff.maxTombstoneBatchCnt = 1
	tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)

	lcaRel := mock_frontend.NewMockRelation(ctrl)
	lcaRel.EXPECT().GetTableDef(gomock.Any()).Return(newTestBranchTableDef("lca_tbl", "name")).AnyTimes()
	lcaRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()
	tblStuff.lcaRel = lcaRel
	stubLCAHistoricalLookup(t, ctrl, ses, 77, tblStuff.lcaRel.GetTableDef(context.Background()))

	lcaResult := []interface{}{buildLCAProbeResultSetWithRows([]interface{}{int64(0), int64(7), "ancestor", "h0"})}
	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).Times(2)
	bh.EXPECT().GetExecResultSet().Return(lcaResult).Times(2)
	bh.EXPECT().ClearExecResultSet().Times(2)

	oldRowID := buildHashDiffRowID(t, 0)
	targetRowID := buildHashDiffRowID(t, 1)
	baseRowID := buildHashDiffRowID(t, 2)
	updateTS := types.BuildTS(15, 0)
	targetData := buildHashDiffDataBatchWithRowIDs(t, ses.proc.Mp(), []types.Rowid{targetRowID}, [][]any{
		{int64(7), "same", "same-hidden", commitTSBytes(updateTS)},
	})
	targetTombstone := buildHashDiffTombstoneBatchWithRowIDs(t, ses.proc.Mp(), []types.Rowid{oldRowID}, [][]any{
		{int64(7), commitTSBytes(types.BuildTS(12, 0))},
	})
	baseData := buildHashDiffDataBatchWithRowIDs(t, ses.proc.Mp(), []types.Rowid{baseRowID}, [][]any{
		{int64(7), "same", "same-hidden", commitTSBytes(updateTS)},
	})
	baseTombstone := buildHashDiffTombstoneBatchWithRowIDs(t, ses.proc.Mp(), []types.Rowid{oldRowID}, [][]any{
		{int64(7), commitTSBytes(types.BuildTS(12, 0))},
	})

	dagInfo := branchMetaInfo{
		lcaTableId:          77,
		pathFromLCAToTar:    []uint64{77, 88},
		pathFromLCAToTarTS:  []types.TS{{}, types.BuildTS(10, 0)},
		pathFromLCAToBase:   []uint64{77, 99},
		pathFromLCAToBaseTS: []types.TS{{}, types.BuildTS(11, 0)},
	}
	var emitted []capturedBatch
	err = hashDiff(
		context.Background(), ses, bh, tblStuff, dagInfo,
		compositeOption{conflictOpt: &tree.ConflictOpt{Opt: tree.CONFLICT_FAIL}, expandUpdate: true},
		func(w batchWithKind) (bool, error) {
			rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
			if len(rows) > 0 {
				emitted = append(emitted, capturedBatch{kind: w.kind, side: w.side, rows: rows})
			}
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			return false, nil
		},
		[]engine.ChangesHandle{&stubEngineChangesHandle{responses: []stubEngineChangesHandleResponse{{data: targetData, tombstone: targetTombstone}}}},
		openTestDataBranchChanges([]engine.ChangesHandle{&stubEngineChangesHandle{responses: []stubEngineChangesHandleResponse{{data: baseData, tombstone: baseTombstone}}}}),
		nil,
	)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrDataBranchConflict), err)
	require.ErrorContains(t, err, "target UPDATE and base UPDATE on pk(7)")
	require.NotContains(t, err.Error(), "different values")
	require.Empty(t, emitted)
}

func TestBatchWithKindLogicalOperation(t *testing.T) {
	for _, tt := range []struct {
		kind       string
		fromUpdate bool
		want       string
	}{
		{kind: diffDelete, fromUpdate: true, want: diffUpdate},
		{kind: diffInsert, fromUpdate: true, want: diffUpdate},
		{kind: diffDelete, want: diffDelete},
		{kind: diffInsert, want: diffInsert},
	} {
		require.Equal(t, tt.want, (batchWithKind{kind: tt.kind, fromUpdate: tt.fromUpdate}).logicalOperation())
	}
}

func TestHashDiff_HasLCANoopUpdateFiltering(t *testing.T) {
	for _, tt := range []struct {
		name      string
		rowName   string
		hidden    string
		wantRows  [][]any
		wantEmits int
	}{
		{
			name:      "update reverted to lca value is suppressed",
			rowName:   "alice",
			hidden:    "h1",
			wantEmits: 0,
		},
		{
			name:      "real update is still emitted",
			rowName:   "bob",
			hidden:    "h2",
			wantRows:  [][]any{{int64(1), "bob", "h2"}},
			wantEmits: 1,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ses := newValidateSession(t)
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().SnapshotTS().Return(types.BuildTS(20, 0).ToTimestamp()).AnyTimes()
			ses.txnHandler = &TxnHandler{
				txnOp: txnOp,
			}

			tblStuff := newTestBranchTableStuff(ctrl)
			defer tblStuff.retPool.freeAllRetBatches(ses.proc.Mp())
			worker, err := ants.NewPool(1)
			require.NoError(t, err)
			defer worker.Release()
			tblStuff.worker = worker
			tblStuff.maxTombstoneBatchCnt = 1
			tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)

			lcaRel := mock_frontend.NewMockRelation(ctrl)
			lcaDef := newTestBranchTableDef("lca_tbl", "name")
			lcaRel.EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
			lcaRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()
			tblStuff.lcaRel = lcaRel
			stubLCAHistoricalLookup(t, ctrl, ses, 77, tblStuff.lcaRel.GetTableDef(context.Background()))

			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, sql string) error {
					// The raw changes contain two same-PK tombstones, but
					// buildHashmapForTable compacts them before LCA probing.
					require.Equal(t, 1, strings.Count(sql, "row("))
					return nil
				},
			).Times(1)
			bh.EXPECT().GetExecResultSet().Return([]interface{}{
				buildLCAProbeResultSetWithRows([]interface{}{int64(0), int64(1), "alice", "h1"}),
			}).Times(1)
			bh.EXPECT().ClearExecResultSet().Times(1)

			oldRowID := buildHashDiffRowID(t, 0)
			midRowID := buildHashDiffRowID(t, 1)
			newRowID := buildHashDiffRowID(t, 2)
			tarData := buildHashDiffDataBatchWithRowIDs(
				t, ses.proc.Mp(), []types.Rowid{midRowID, newRowID},
				[][]any{
					{int64(1), "intermediate", "h0", commitTSBytes(types.BuildTS(12, 0))},
					{int64(1), tt.rowName, tt.hidden, commitTSBytes(types.BuildTS(15, 0))},
				},
			)
			tarTombstone := buildHashDiffTombstoneBatchWithRowIDs(
				t, ses.proc.Mp(), []types.Rowid{oldRowID, midRowID},
				[][]any{
					{int64(1), commitTSBytes(types.BuildTS(12, 0))},
					{int64(1), commitTSBytes(types.BuildTS(15, 0))},
				},
			)

			dagInfo := branchMetaInfo{
				lcaTableId:          77,
				pathFromLCAToTar:    []uint64{77, 88},
				pathFromLCAToTarTS:  []types.TS{{}, types.BuildTS(10, 0)},
				pathFromLCAToBase:   []uint64{77},
				pathFromLCAToBaseTS: []types.TS{{}},
			}

			var got []capturedBatch
			var mu sync.Mutex
			err = hashDiff(
				context.Background(),
				ses,
				bh,
				tblStuff,
				dagInfo,
				compositeOption{},
				func(w batchWithKind) (bool, error) {
					rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
					mu.Lock()
					if len(rows) != 0 {
						got = append(got, capturedBatch{
							kind: w.kind,
							side: w.side,
							rows: rows,
						})
					}
					mu.Unlock()
					tblStuff.retPool.releaseRetBatch(w.batch, false)
					return false, nil
				},
				[]engine.ChangesHandle{&stubEngineChangesHandle{
					responses: []stubEngineChangesHandleResponse{{
						data:      tarData,
						tombstone: tarTombstone,
					}},
				}},
				openTestDataBranchChanges(nil),
				nil,
			)
			require.NoError(t, err)
			require.Len(t, got, tt.wantEmits)
			if tt.wantEmits == 0 {
				return
			}
			require.Equal(t, diffUpdate, got[0].kind)
			require.Equal(t, diffSideTarget, got[0].side)
			require.Equal(t, tt.wantRows, got[0].rows)
		})
	}
}

func TestHashDiff_HasLCAUpdateIgnoresTargetOnlyColumns(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().SnapshotTS().Return(types.BuildTS(20, 0).ToTimestamp()).AnyTimes()
	ses.txnHandler = &TxnHandler{
		txnOp: txnOp,
	}

	tblStuff := newTestBranchTableStuff(ctrl)
	defer tblStuff.retPool.freeAllRetBatches(ses.proc.Mp())
	tblStuff.def.commonIdxes = []int{0, 1}
	tblStuff.def.commonVisibleIdxes = []int{0, 1}
	tblStuff.def.tarOnlyIdxes = []int{2}
	tblStuff.def.baseColToTarIdx = []int{0, 1}
	worker, err := ants.NewPool(1)
	require.NoError(t, err)
	defer worker.Release()
	tblStuff.worker = worker
	tblStuff.maxTombstoneBatchCnt = 1
	tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)

	lcaRel := mock_frontend.NewMockRelation(ctrl)
	lcaDef := &plan.TableDef{
		DbName: "db1",
		Name:   "lca_tbl",
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"id"},
			PkeyColName: "id",
		},
	}
	lcaRel.EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
	lcaRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()
	tblStuff.lcaRel = lcaRel
	stubLCAHistoricalLookup(t, ctrl, ses, 77, tblStuff.lcaRel.GetTableDef(context.Background()))

	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).Times(1)
	bh.EXPECT().GetExecResultSet().Return([]interface{}{
		buildLCAProbeResultSetWithColumnCount(3, []interface{}{int64(0), int64(1), "before"}),
	}).Times(1)
	bh.EXPECT().ClearExecResultSet().Times(1)

	oldRowID := buildHashDiffRowID(t, 0)
	newRowID := buildHashDiffRowID(t, 1)
	tarData := buildHashDiffDataBatchWithRowIDs(
		t, ses.proc.Mp(), []types.Rowid{newRowID},
		[][]any{{int64(1), "after", "target-only", commitTSBytes(types.BuildTS(15, 0))}},
	)
	tarTombstone := buildHashDiffTombstoneBatchWithRowIDs(
		t, ses.proc.Mp(), []types.Rowid{oldRowID},
		[][]any{{int64(1), commitTSBytes(types.BuildTS(12, 0))}},
	)

	dagInfo := branchMetaInfo{
		lcaTableId:          77,
		pathFromLCAToTar:    []uint64{77, 88},
		pathFromLCAToTarTS:  []types.TS{{}, types.BuildTS(10, 0)},
		pathFromLCAToBase:   []uint64{77},
		pathFromLCAToBaseTS: []types.TS{{}},
	}

	var got []capturedBatch
	var mu sync.Mutex
	err = hashDiff(
		context.Background(),
		ses,
		bh,
		tblStuff,
		dagInfo,
		compositeOption{},
		func(w batchWithKind) (bool, error) {
			rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
			mu.Lock()
			if len(rows) != 0 {
				got = append(got, capturedBatch{
					kind: w.kind,
					side: w.side,
					rows: rows,
				})
			}
			mu.Unlock()
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			return false, nil
		},
		[]engine.ChangesHandle{&stubEngineChangesHandle{
			responses: []stubEngineChangesHandleResponse{{
				data:      tarData,
				tombstone: tarTombstone,
			}},
		}},
		openTestDataBranchChanges(nil),
		nil,
	)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, diffUpdate, got[0].kind)
	require.Equal(t, diffSideTarget, got[0].side)
	require.Equal(t, [][]any{{int64(1), "after", "target-only"}}, got[0].rows)
}

func TestHashDiff_HasLCAFakePKUpdateIsNotNoop(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().SnapshotTS().Return(types.BuildTS(20, 0).ToTimestamp()).AnyTimes()
	ses.txnHandler = &TxnHandler{
		txnOp: txnOp,
	}

	tblStuff := newTestBranchTableStuff(ctrl)
	defer tblStuff.retPool.freeAllRetBatches(ses.proc.Mp())
	makeTestBranchTableStuffFakePK(&tblStuff)
	worker, err := ants.NewPool(1)
	require.NoError(t, err)
	defer worker.Release()
	tblStuff.worker = worker
	tblStuff.maxTombstoneBatchCnt = 1
	tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)

	lcaRel := mock_frontend.NewMockRelation(ctrl)
	lcaDef := newTestBranchTableDef("lca_tbl", "name")
	lcaRel.EXPECT().GetTableDef(gomock.Any()).Return(lcaDef).AnyTimes()
	lcaRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()
	tblStuff.lcaRel = lcaRel
	stubLCAHistoricalLookup(t, ctrl, ses, 77, tblStuff.lcaRel.GetTableDef(context.Background()))

	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).Times(1)
	bh.EXPECT().GetExecResultSet().Return([]interface{}{
		buildLCAProbeResultSetWithRows([]interface{}{int64(0), int64(1), "alice", "h1"}),
	}).Times(1)
	bh.EXPECT().ClearExecResultSet().Times(1)

	oldRowID := buildHashDiffRowID(t, 0)
	newRowID := buildHashDiffRowID(t, 1)
	tarData := buildHashDiffDataBatchWithRowIDs(
		t, ses.proc.Mp(), []types.Rowid{newRowID},
		[][]any{{int64(1), "bob", "h1", commitTSBytes(types.BuildTS(15, 0))}},
	)
	tarTombstone := buildHashDiffTombstoneBatchWithRowIDs(
		t, ses.proc.Mp(), []types.Rowid{oldRowID},
		[][]any{{int64(1), commitTSBytes(types.BuildTS(12, 0))}},
	)

	dagInfo := branchMetaInfo{
		lcaTableId:          77,
		pathFromLCAToTar:    []uint64{77, 88},
		pathFromLCAToTarTS:  []types.TS{{}, types.BuildTS(10, 0)},
		pathFromLCAToBase:   []uint64{77},
		pathFromLCAToBaseTS: []types.TS{{}},
	}

	var got []capturedBatch
	var mu sync.Mutex
	err = hashDiff(
		context.Background(),
		ses,
		bh,
		tblStuff,
		dagInfo,
		compositeOption{},
		func(w batchWithKind) (bool, error) {
			rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
			mu.Lock()
			if len(rows) != 0 {
				got = append(got, capturedBatch{
					kind: w.kind,
					side: w.side,
					rows: rows,
				})
			}
			mu.Unlock()
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			return false, nil
		},
		[]engine.ChangesHandle{&stubEngineChangesHandle{
			responses: []stubEngineChangesHandleResponse{{
				data:      tarData,
				tombstone: tarTombstone,
			}},
		}},
		openTestDataBranchChanges(nil),
		nil,
	)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, diffUpdate, got[0].kind)
	require.Equal(t, diffSideTarget, got[0].side)
	require.Equal(t, [][]any{{int64(1), "bob", "h1"}}, got[0].rows)
}

// newTestBranchTableStuffDecimal256PK builds a tableStuff whose primary key is
// DECIMAL(40,0), the smallest precision that MatrixOne stores as Decimal256.
// A Decimal256 key is encoded into the branch hashmaps via EncodeStringType,
// so it decodes back as a raw byte slice; every consumer must convert it to
// the physical column type before touching a typed vector.
func newTestBranchTableStuffDecimal256PK(ctrl *gomock.Controller, pkType types.Type) tableStuff {
	decimalPK := func(tableName string) *plan.TableDef {
		def := newTestBranchTableDef(tableName, "name")
		def.Cols[0].Typ = plan.Type{Id: int32(types.T_decimal256), Width: pkType.Width, Scale: pkType.Scale}
		return def
	}

	tarRel := mock_frontend.NewMockRelation(ctrl)
	tarRel.EXPECT().GetTableName().Return("target").AnyTimes()
	tarRel.EXPECT().GetTableDef(gomock.Any()).Return(decimalPK("target")).AnyTimes()
	baseRel := mock_frontend.NewMockRelation(ctrl)
	baseRel.EXPECT().GetTableName().Return("base").AnyTimes()
	baseRel.EXPECT().GetTableDef(gomock.Any()).Return(decimalPK("base")).AnyTimes()
	lcaRel := mock_frontend.NewMockRelation(ctrl)
	lcaRel.EXPECT().GetTableDef(gomock.Any()).Return(decimalPK("lca_tbl")).AnyTimes()
	lcaRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()

	var tblStuff tableStuff
	tblStuff.tarRel = tarRel
	tblStuff.baseRel = baseRel
	tblStuff.lcaRel = lcaRel
	tblStuff.def.colNames = []string{"id", "name", "hidden"}
	tblStuff.def.colTypes = []types.Type{pkType, types.T_varchar.ToType(), types.T_varchar.ToType()}
	tblStuff.def.pkKind = normalKind
	tblStuff.def.visibleIdxes = []int{0, 1}
	tblStuff.def.writableIdxes = []int{0, 1}
	tblStuff.def.commonVisibleIdxes = []int{0, 1}
	tblStuff.def.commonWritableIdxes = []int{0, 1}
	tblStuff.def.pkColIdx = 0
	tblStuff.def.pkColIdxes = []int{0}
	tblStuff.retPool = &retBatchList{}
	return tblStuff
}

// buildLCAProbeResultSetDecimal256PK mimics the LCA SQL probe answer for the
// Decimal256 primary key: the ordinal column plus the row as it exists at the
// LCA snapshot. DECIMAL columns travel through the wire as NEWDECIMAL, so the
// result-set column must carry the same precision and scale to convert back
// exactly. MySQL's display length adds one byte for a sign and one for the
// decimal point when a scale is present.
func buildLCAProbeResultSetDecimal256PK(precision, scale int32, row []interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	displayLength := uint32(precision)
	if scale > 0 {
		displayLength += mysqlDecimalExtraLength
	}
	displayLength += mysqlDecimalExtraLength

	cols := []struct {
		name     string
		typ      defines.MysqlType
		length   uint32
		decimal  int32
		decimalP bool
	}{
		{name: "__mo_data_branch_ordinal", typ: defines.MYSQL_TYPE_LONGLONG},
		{name: "id", typ: defines.MYSQL_TYPE_NEWDECIMAL, length: displayLength, decimal: scale, decimalP: true},
		{name: "name", typ: defines.MYSQL_TYPE_VARCHAR},
		{name: "hidden", typ: defines.MYSQL_TYPE_VARCHAR},
	}
	for _, col := range cols {
		mysqlCol := &MysqlColumn{}
		mysqlCol.SetName(col.name)
		mysqlCol.SetColumnType(col.typ)
		if col.decimalP {
			mysqlCol.SetLength(col.length)
			mysqlCol.SetDecimal(col.decimal)
		}
		mrs.AddColumn(mysqlCol)
	}
	mrs.AddRow(row)
	return mrs
}

// TestHashDiff_HasLCADecimal256PKUpdateIsNotMisclassified reproduces the issue
// #28589 update path: one existing Decimal256-PK row is updated on the branch.
// The tombstone pipeline must classify the delete+insert pair as a single
// UPDATE, and the surviving live row must be consumed by that pairing instead
// of leaking into the plain-insert comparison.
func TestHashDiff_HasLCADecimal256PKUpdateIsNotMisclassified(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	pkType := types.New(types.T_decimal256, 40, 0)
	kVal, err := types.ParseDecimal256("9999999999999999999999999999999999999999", 40, 0)
	require.NoError(t, err)

	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().SnapshotTS().Return(types.BuildTS(20, 0).ToTimestamp()).AnyTimes()
	ses.txnHandler = &TxnHandler{
		txnOp: txnOp,
	}

	tblStuff := newTestBranchTableStuffDecimal256PK(ctrl, pkType)
	stubLCAHistoricalLookup(t, ctrl, ses, 77, tblStuff.lcaRel.GetTableDef(context.Background()))
	defer tblStuff.retPool.freeAllRetBatches(ses.proc.Mp())
	worker, err := ants.NewPool(1)
	require.NoError(t, err)
	defer worker.Release()
	tblStuff.worker = worker
	tblStuff.maxTombstoneBatchCnt = 1
	tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)

	// The LCA probe must embed the exact Decimal256 literal; scientific or
	// rounded literals would silently miss the LCA row.
	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, sql string) error {
			require.Contains(t, sql, "values row(0,9999999999999999999999999999999999999999)")
			require.Contains(t, sql, "cast(pks.`__mo_data_branch_pk_0` as DECIMAL(40,0))")
			return nil
		},
	).Times(1)
	bh.EXPECT().GetExecResultSet().Return([]interface{}{
		buildLCAProbeResultSetDecimal256PK(40, 0, []interface{}{
			int64(0), "9999999999999999999999999999999999999999", "before", "hb0",
		}),
	}).Times(1)
	bh.EXPECT().ClearExecResultSet().Times(1)

	oldRowID := buildHashDiffRowID(t, 0)
	newRowID := buildHashDiffRowID(t, 1)

	mp := ses.proc.Mp()
	tarData := batch.NewWithSize(5)
	tarData.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	tarData.Vecs[1] = vector.NewVec(pkType, mp)
	tarData.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
	tarData.Vecs[3] = vector.NewVec(types.T_varchar.ToType(), mp)
	tarData.Vecs[4] = vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendFixed(tarData.Vecs[0], newRowID, false, mp))
	require.NoError(t, vector.AppendFixed(tarData.Vecs[1], kVal, false, mp))
	require.NoError(t, vector.AppendBytes(tarData.Vecs[2], []byte("after"), false, mp))
	require.NoError(t, vector.AppendBytes(tarData.Vecs[3], []byte("target-only"), false, mp))
	require.NoError(t, vector.AppendBytes(tarData.Vecs[4], commitTSBytes(types.BuildTS(15, 0)), false, mp))
	tarData.SetRowCount(1)

	tarTombstone := batch.NewWithSize(3)
	tarTombstone.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	tarTombstone.Vecs[1] = vector.NewVec(pkType, mp)
	tarTombstone.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendFixed(tarTombstone.Vecs[0], oldRowID, false, mp))
	require.NoError(t, vector.AppendFixed(tarTombstone.Vecs[1], kVal, false, mp))
	require.NoError(t, vector.AppendBytes(tarTombstone.Vecs[2], commitTSBytes(types.BuildTS(12, 0)), false, mp))
	tarTombstone.SetRowCount(1)

	dagInfo := branchMetaInfo{
		lcaTableId:          77,
		pathFromLCAToTar:    []uint64{77, 88},
		pathFromLCAToTarTS:  []types.TS{{}, types.BuildTS(10, 0)},
		pathFromLCAToBase:   []uint64{77},
		pathFromLCAToBaseTS: []types.TS{{}},
	}

	var got []capturedBatch
	var mu sync.Mutex
	err = hashDiff(
		context.Background(),
		ses,
		bh,
		tblStuff,
		dagInfo,
		compositeOption{},
		func(w batchWithKind) (bool, error) {
			rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
			mu.Lock()
			if len(rows) != 0 {
				got = append(got, capturedBatch{
					kind: w.kind,
					side: w.side,
					rows: rows,
				})
			}
			mu.Unlock()
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			return false, nil
		},
		[]engine.ChangesHandle{&stubEngineChangesHandle{
			responses: []stubEngineChangesHandleResponse{{
				data:      tarData,
				tombstone: tarTombstone,
			}},
		}},
		openTestDataBranchChanges(nil),
		nil,
	)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, diffUpdate, got[0].kind)
	require.Equal(t, diffSideTarget, got[0].side)
	require.Equal(t, [][]any{{kVal, "after", "target-only"}}, got[0].rows)
}

// TestHashDiff_HasLCADecimal256PKDeleteIsReported covers the second reported
// face of issue #28589: a branch DELETE of a Decimal256 key was silently
// dropped, so DIFF was empty and MERGE reported success while the base kept
// the deleted row. The deletion must be classified against the LCA snapshot
// and emitted as a DELETE.
func TestHashDiff_HasLCADecimal256PKDeleteIsReported(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	pkType := types.New(types.T_decimal256, 65, 30)
	kVal, err := types.ParseDecimal256(
		"9007199254740993.000000000000000000000000000001", 65, 30,
	)
	require.NoError(t, err)

	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().SnapshotTS().Return(types.BuildTS(20, 0).ToTimestamp()).AnyTimes()
	ses.txnHandler = &TxnHandler{
		txnOp: txnOp,
	}

	tblStuff := newTestBranchTableStuffDecimal256PK(ctrl, pkType)
	stubLCAHistoricalLookup(t, ctrl, ses, 77, tblStuff.lcaRel.GetTableDef(context.Background()))
	defer tblStuff.retPool.freeAllRetBatches(ses.proc.Mp())
	worker, err := ants.NewPool(1)
	require.NoError(t, err)
	defer worker.Release()
	tblStuff.worker = worker
	tblStuff.maxTombstoneBatchCnt = 1
	tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)

	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	bh.EXPECT().Exec(gomock.Any(), gomock.Any()).Return(nil).Times(1)
	bh.EXPECT().GetExecResultSet().Return([]interface{}{
		buildLCAProbeResultSetDecimal256PK(65, 30, []interface{}{
			int64(0), "9007199254740993.000000000000000000000000000001", "before", "hb0",
		}),
	}).Times(1)
	bh.EXPECT().ClearExecResultSet().Times(1)

	oldRowID := buildHashDiffRowID(t, 0)
	tarTombstone := batch.NewWithSize(3)
	tarTombstone.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), ses.proc.Mp())
	tarTombstone.Vecs[1] = vector.NewVec(pkType, ses.proc.Mp())
	tarTombstone.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), ses.proc.Mp())
	require.NoError(t, vector.AppendFixed(tarTombstone.Vecs[0], oldRowID, false, ses.proc.Mp()))
	require.NoError(t, vector.AppendFixed(tarTombstone.Vecs[1], kVal, false, ses.proc.Mp()))
	require.NoError(t, vector.AppendBytes(tarTombstone.Vecs[2], commitTSBytes(types.BuildTS(12, 0)), false, ses.proc.Mp()))
	tarTombstone.SetRowCount(1)

	dagInfo := branchMetaInfo{
		lcaTableId:          77,
		pathFromLCAToTar:    []uint64{77, 88},
		pathFromLCAToTarTS:  []types.TS{{}, types.BuildTS(10, 0)},
		pathFromLCAToBase:   []uint64{77},
		pathFromLCAToBaseTS: []types.TS{{}},
	}

	var got []capturedBatch
	var mu sync.Mutex
	err = hashDiff(
		context.Background(),
		ses,
		bh,
		tblStuff,
		dagInfo,
		compositeOption{},
		func(w batchWithKind) (bool, error) {
			rows := decodeCapturedRows(t, w.batch, tblStuff.def.colTypes)
			mu.Lock()
			if len(rows) != 0 {
				got = append(got, capturedBatch{
					kind: w.kind,
					side: w.side,
					rows: rows,
				})
			}
			mu.Unlock()
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			return false, nil
		},
		[]engine.ChangesHandle{&stubEngineChangesHandle{
			responses: []stubEngineChangesHandleResponse{{
				tombstone: tarTombstone,
			}},
		}},
		openTestDataBranchChanges(nil),
		nil,
	)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, diffDelete, got[0].kind)
	require.Equal(t, diffSideTarget, got[0].side)
	require.Equal(t, [][]any{{kVal, "before", "hb0"}}, got[0].rows)
}

func TestHashDiff_FakePKClosesMigratedHashmaps(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	tblStuff.def.pkKind = fakeKind
	worker, err := ants.NewPool(1)
	require.NoError(t, err)
	defer worker.Release()
	tblStuff.worker = worker
	tblStuff.maxTombstoneBatchCnt = 1
	alloc := &trackingHashmapAllocator{}
	tblStuff.hashmapAllocator = &branchHashmapAllocator{upstream: alloc}

	tarData := buildHashDiffDataBatch(t, ses.proc.Mp(), [][]any{
		{int64(1), "target", "h1", commitTSBytes(types.BuildTS(15, 0))},
	})
	baseData := buildHashDiffDataBatch(t, ses.proc.Mp(), [][]any{
		{int64(2), "base", "h2", commitTSBytes(types.BuildTS(12, 0))},
	})

	err = hashDiff(
		context.Background(),
		ses,
		nil,
		tblStuff,
		branchMetaInfo{},
		compositeOption{},
		func(w batchWithKind) (bool, error) {
			tblStuff.retPool.releaseRetBatch(w.batch, false)
			return false, nil
		},
		[]engine.ChangesHandle{&stubEngineChangesHandle{
			responses: []stubEngineChangesHandleResponse{{data: tarData}},
		}},
		openTestDataBranchChanges([]engine.ChangesHandle{&stubEngineChangesHandle{
			responses: []stubEngineChangesHandleResponse{{data: baseData}},
		}}),
		nil,
	)
	require.NoError(t, err)
	require.Zero(t, alloc.outstanding.Load())
}

func buildVisibleComparisonBatch(t *testing.T, mp *mpool.MPool, rows [][]any) *batch.Batch {
	t.Helper()

	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)

	for _, row := range rows {
		require.Len(t, row, 2)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], row[0].(int64), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(row[1].(string)), false, mp))
	}
	bat.SetRowCount(len(rows))
	return bat
}

func buildIntDataBatch(t *testing.T, mp *mpool.MPool, attrs []string, colTypes []types.Type, rows [][]any) *batch.Batch {
	t.Helper()

	require.Len(t, attrs, len(colTypes))
	bat := batch.NewWithSize(len(colTypes))
	for i, typ := range colTypes {
		bat.Vecs[i] = vector.NewVec(typ, mp)
	}
	for _, row := range rows {
		require.Len(t, row, len(colTypes))
		for i, val := range row {
			require.NoError(t, appendTestVectorValue(bat.Vecs[i], val, mp))
		}
	}
	bat.SetRowCount(len(rows))
	return bat
}

func buildLCAProbeResultSet() *MysqlResultSet {
	return buildLCAProbeResultSetWithRows(
		[]interface{}{int64(0), int64(1), "alice", "h1"},
		[]interface{}{int64(1), nil, nil, nil},
	)
}

func buildLCAProbeResultSetWithRows(rows ...[]interface{}) *MysqlResultSet {
	return buildLCAProbeResultSetWithColumnCount(4, rows...)
}

func buildLCAProbeResultSetWithColumnCount(columnCount int, rows ...[]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	cols := []struct {
		name string
		typ  defines.MysqlType
	}{
		{name: "__idx_", typ: defines.MYSQL_TYPE_LONGLONG},
		{name: "id", typ: defines.MYSQL_TYPE_LONGLONG},
		{name: "name", typ: defines.MYSQL_TYPE_VARCHAR},
		{name: "hidden", typ: defines.MYSQL_TYPE_VARCHAR},
	}
	for _, col := range cols[:columnCount] {
		mysqlCol := &MysqlColumn{}
		mysqlCol.SetName(col.name)
		mysqlCol.SetColumnType(col.typ)
		mrs.AddColumn(mysqlCol)
	}

	for _, row := range rows {
		mrs.AddRow(row)
	}
	return mrs
}

type stubEngineChangesHandle struct {
	responses []stubEngineChangesHandleResponse
	idx       int
}

type stubEngineChangesHandleResponse struct {
	data      *batch.Batch
	tombstone *batch.Batch
	hint      engine.ChangesHandle_Hint
	err       error
}

func (s *stubEngineChangesHandle) Next(context.Context, *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
	if s.idx >= len(s.responses) {
		return nil, nil, engine.ChangesHandle_Snapshot, nil
	}
	resp := s.responses[s.idx]
	s.idx++
	return resp.data, resp.tombstone, resp.hint, resp.err
}

func (s *stubEngineChangesHandle) Close() error {
	return nil
}

type trackingHashmapAllocator struct {
	outstanding atomic.Int64
}

func (a *trackingHashmapAllocator) Allocate(size uint64, _ malloc.Hints) ([]byte, malloc.Deallocator, error) {
	a.outstanding.Add(int64(size))
	return make([]byte, int(size)), &trackingHashmapDeallocator{
		allocator: a,
		size:      size,
	}, nil
}

type trackingHashmapDeallocator struct {
	allocator *trackingHashmapAllocator
	size      uint64
}

func (d *trackingHashmapDeallocator) Deallocate() {
	d.allocator.outstanding.Add(-int64(d.size))
}

func buildHashDiffDataBatch(t *testing.T, mp *mpool.MPool, rows [][]any) *batch.Batch {
	rowIDs := make([]types.Rowid, len(rows))
	for i := range rows {
		rowIDs[i] = buildHashDiffRowID(t, i)
	}
	return buildHashDiffDataBatchWithRowIDs(t, mp, rowIDs, rows)
}

func buildHashDiffDataBatchWithRowIDs(t *testing.T, mp *mpool.MPool, rowIDs []types.Rowid, rows [][]any) *batch.Batch {
	t.Helper()
	require.Len(t, rowIDs, len(rows))

	bat := batch.NewWithSize(5)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
	bat.Vecs[3] = vector.NewVec(types.T_varchar.ToType(), mp)
	bat.Vecs[4] = vector.NewVec(types.T_varchar.ToType(), mp)

	for rowIdx, row := range rows {
		require.Len(t, row, 4)
		require.NoError(t, appendTestVectorValue(bat.Vecs[0], rowIDs[rowIdx], mp))
		for i, val := range row {
			require.NoError(t, appendTestVectorValue(bat.Vecs[i+1], val, mp))
		}
	}
	bat.SetRowCount(len(rows))
	return bat
}

func buildHashDiffTombstoneBatch(t *testing.T, mp *mpool.MPool, rows [][]any) *batch.Batch {
	rowIDs := make([]types.Rowid, len(rows))
	for i := range rows {
		rowIDs[i] = buildHashDiffRowID(t, i)
	}
	return buildHashDiffTombstoneBatchWithRowIDs(t, mp, rowIDs, rows)
}

func buildHashDiffTombstoneBatchWithRowIDs(t *testing.T, mp *mpool.MPool, rowIDs []types.Rowid, rows [][]any) *batch.Batch {
	t.Helper()
	require.Len(t, rowIDs, len(rows))

	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)

	for rowIdx, row := range rows {
		require.Len(t, row, 2)
		require.NoError(t, appendTestVectorValue(bat.Vecs[0], rowIDs[rowIdx], mp))
		for i, val := range row {
			require.NoError(t, appendTestVectorValue(bat.Vecs[i+1], val, mp))
		}
	}
	bat.SetRowCount(len(rows))
	return bat
}

func buildHashDiffRowID(t *testing.T, rowIdx int) types.Rowid {
	t.Helper()
	var uid types.Uuid
	uid[0] = byte(rowIdx + 1)
	uid[15] = byte(rowIdx + 1)
	blkID := objectio.NewBlockid(&uid, 0, 1)
	return types.NewRowid(blkID, uint32(rowIdx))
}

func commitTSBytes(ts types.TS) []byte {
	buf := make([]byte, len(ts))
	copy(buf, ts[:])
	return buf
}

func TestLCAProbeJoinCastType(t *testing.T) {
	tests := []struct {
		name string
		typ  types.Type
		want string
		ok   bool
	}{
		{name: "bit", typ: types.T_bit.ToType(), want: types.T_bit.ToType().DescString(), ok: true},
		{name: "int32", typ: types.T_int32.ToType(), want: "INT", ok: true},
		{name: "int64", typ: types.T_int64.ToType(), want: "BIGINT", ok: true},
		{name: "uint32", typ: types.T_uint32.ToType(), want: "INT UNSIGNED", ok: true},
		{name: "uint64", typ: types.T_uint64.ToType(), want: "BIGINT UNSIGNED", ok: true},
		{name: "float32", typ: types.T_float32.ToType(), want: "FLOAT", ok: true},
		{name: "float64", typ: types.T_float64.ToType(), want: "DOUBLE", ok: true},
		{name: "varchar", typ: types.T_varchar.ToType(), want: "VARCHAR", ok: true},
		{name: "varbinary", typ: types.T_varbinary.ToType(), want: "VARBINARY", ok: true},
		{name: "decimal64", typ: types.New(types.T_decimal64, 12, 2), want: types.New(types.T_decimal64, 12, 2).DescString(), ok: true},
		{name: "decimal256", typ: types.New(types.T_decimal256, 39, 4), want: types.New(types.T_decimal256, 39, 4).DescString(), ok: true},
		{name: "date", typ: types.T_date.ToType(), want: "DATE", ok: true},
		{name: "year", typ: types.T_year.ToType(), want: "YEAR", ok: true},
		{name: "unsupported", typ: types.T_bool.ToType(), want: "", ok: false},
	}
	for _, tc := range []struct {
		oid  types.T
		name string
	}{
		{oid: types.T_datetime, name: "DATETIME"},
		{oid: types.T_time, name: "TIME"},
		{oid: types.T_timestamp, name: "TIMESTAMP"},
	} {
		for scale := int32(0); scale <= 6; scale++ {
			typ := types.New(tc.oid, 0, scale)
			tests = append(tests, struct {
				name string
				typ  types.Type
				want string
				ok   bool
			}{
				name: fmt.Sprintf("%s(%d)", tc.name, scale),
				typ:  typ,
				want: fmt.Sprintf("%s(%d)", tc.name, scale),
				ok:   true,
			})
		}
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := lcaProbeJoinCastType(tt.typ)
			require.Equal(t, tt.ok, ok)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestAppendLCAProbeValue(t *testing.T) {
	mp := mpool.MustNewZero()

	t.Run("preserves enum ordinals and null", func(t *testing.T) {
		src := vector.NewVec(types.T_uint64.ToType(), mp)
		dst := vector.NewVec(types.T_enum.ToType(), mp)
		defer src.Free(mp)
		defer dst.Free(mp)

		for _, ordinal := range []uint64{0, 1, 2} {
			require.NoError(t, vector.AppendFixed(src, ordinal, false, mp))
		}
		require.NoError(t, vector.AppendFixed(src, uint64(0), true, mp))
		for i := range 4 {
			require.NoError(t, appendLCAProbeValue(dst, src, i, mp))
		}
		require.Equal(t, []types.Enum{0, 1, 2, 0}, vector.MustFixedColWithTypeCheck[types.Enum](dst))
		require.True(t, dst.IsNull(3))
		require.NoError(t, vector.AppendFixed(src, uint64(types.MaxEnumLen)+1, false, mp))
		require.ErrorContains(t, appendLCAProbeValue(dst, src, 4, mp), "exceeds uint16")
	})

	t.Run("rejects enum display text rather than guessing an ordinal", func(t *testing.T) {
		src := vector.NewVec(types.T_varchar.ToType(), mp)
		dst := vector.NewVec(types.T_enum.ToType(), mp)
		defer src.Free(mp)
		defer dst.Free(mp)
		require.NoError(t, vector.AppendBytes(src, []byte(""), false, mp))
		require.ErrorContains(t, appendLCAProbeValue(dst, src, 0, mp), "unexpected LCA probe type conversion")
	})

	t.Run("rejects unsupported storage conversion", func(t *testing.T) {
		src := vector.NewVec(types.T_varchar.ToType(), mp)
		dst := vector.NewVec(types.T_int64.ToType(), mp)
		defer src.Free(mp)
		defer dst.Free(mp)

		require.NoError(t, vector.AppendBytes(src, []byte("2"), false, mp))
		err := appendLCAProbeValue(dst, src, 0, mp)
		require.Error(t, err)
		require.Contains(t, err.Error(), "unexpected LCA probe type conversion")
	})

	t.Run("rejects set display label instead of guessing its bitmap", func(t *testing.T) {
		src := vector.NewVec(types.T_varchar.ToType(), mp)
		dst := vector.NewVec(types.T_uint64.ToType(), mp)
		defer src.Free(mp)
		defer dst.Free(mp)

		require.NoError(t, vector.AppendBytes(src, []byte("2"), false, mp))
		err := appendLCAProbeValue(dst, src, 0, mp)
		require.ErrorContains(t, err, "unexpected LCA probe type conversion")
	})
}

func TestValidateLeadingRowID(t *testing.T) {
	mp := mpool.MustNewZero()

	makeBatchWithLeadingType := func(t *testing.T, oid types.T) *batch.Batch {
		t.Helper()
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(oid.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(1), false, mp))
		bat.SetRowCount(1)
		return bat
	}

	t.Run("nil and empty pass", func(t *testing.T) {
		require.NoError(t, validateLeadingRowID("base", "t", false, nil))
		bat := batch.NewWithSize(0)
		bat.SetRowCount(0)
		require.NoError(t, validateLeadingRowID("base", "t", false, bat))
	})

	t.Run("missing rowid vector", func(t *testing.T) {
		bat := batch.NewWithSize(0)
		bat.SetRowCount(1)
		err := validateLeadingRowID("base", "t", false, bat)
		require.Error(t, err)
		require.Contains(t, err.Error(), "DataBranch-CollectChanges-MissingRowID")
	})

	t.Run("wrong leading type", func(t *testing.T) {
		bat := makeBatchWithLeadingType(t, types.T_int64)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(1), false, mp))
		err := validateLeadingRowID("base", "t", false, bat)
		require.Error(t, err)
		require.Contains(t, err.Error(), "DataBranch-CollectChanges-InvalidRowIDVector")
	})

	t.Run("length mismatch", func(t *testing.T) {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(1), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(2), false, mp))
		uid, err := types.BuildUuid()
		require.NoError(t, err)
		blkID := objectio.NewBlockid(&uid, 0, 1)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.NewRowid(blkID, 0), false, mp))
		bat.SetRowCount(2)
		err = validateLeadingRowID("base", "t", false, bat)
		require.Error(t, err)
		require.Contains(t, err.Error(), "DataBranch-CollectChanges-RowIDLenMismatch")
	})

	t.Run("null rowid", func(t *testing.T) {
		bat := makeBatchWithLeadingType(t, types.T_Rowid)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.Rowid{}, true, mp))
		err := validateLeadingRowID("base", "t", false, bat)
		require.Error(t, err)
		require.Contains(t, err.Error(), "DataBranch-CollectChanges-NullRowID")
	})

	t.Run("empty rowid", func(t *testing.T) {
		bat := makeBatchWithLeadingType(t, types.T_Rowid)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.EmptyRowid, false, mp))
		err := validateLeadingRowID("base", "t", false, bat)
		require.Error(t, err)
		require.Contains(t, err.Error(), "DataBranch-CollectChanges-InvalidRowID")
	})

	t.Run("valid rowid passes", func(t *testing.T) {
		bat := makeBatchWithLeadingType(t, types.T_Rowid)
		uid, err := types.BuildUuid()
		require.NoError(t, err)
		blkID := objectio.NewBlockid(&uid, 0, 1)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.NewRowid(blkID, 0), false, mp))
		require.NoError(t, validateLeadingRowID("base", "t", false, bat))
	})
}

func TestProjectBaseBatchToTarget(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)

	// Simulate target having [a, c, b], base has [a, b].
	tblStuff.def.colNames = []string{"a", "c", "b"}
	tblStuff.def.colTypes = []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	}
	// base has [a, b] only. baseColToTarIdx says:
	// base col 0 (a) -> target idx 0
	// base col 1 (b) -> target idx 2
	// c is target-only and sits between the common columns
	tblStuff.def.baseColToTarIdx = []int{0, 2}
	tblStuff.def.tarOnlyIdxes = []int{1}

	mp := ses.proc.Mp()

	// Build a base-side data batch with 1 RowID + 2 columns [a, b]
	baseBat := batch.NewWithSize(3)
	baseBat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	baseBat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	baseBat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)

	uid, err := types.BuildUuid()
	require.NoError(t, err)
	blkID := objectio.NewBlockid(&uid, 0, 1)
	require.NoError(t, vector.AppendFixed(baseBat.Vecs[0], types.NewRowid(blkID, 0), false, mp))
	require.NoError(t, vector.AppendFixed(baseBat.Vecs[1], int64(42), false, mp))
	require.NoError(t, vector.AppendBytes(baseBat.Vecs[2], []byte("hello"), false, mp))
	baseBat.SetRowCount(1)

	rowIDVec := baseBat.Vecs[0]
	aVec := baseBat.Vecs[1]
	bVec := baseBat.Vecs[2]
	projected := projectBaseBatchToTarget(baseBat, &tblStuff, mp)

	// Should have 4 vectors: RowID + [a, c, b]
	require.Equal(t, 4, projected.VectorCount())
	require.Equal(t, 1, projected.RowCount())

	// Moved vectors transfer ownership to projected.
	require.Same(t, rowIDVec, projected.Vecs[0])
	require.Same(t, aVec, projected.Vecs[1])
	require.Same(t, bVec, projected.Vecs[3])

	// RowID should be preserved
	require.Equal(t, types.T_Rowid, projected.Vecs[0].GetType().Oid)

	// Col a (index 1): should be int64(42)
	require.Equal(t, types.T_int64, projected.Vecs[1].GetType().Oid)
	require.Equal(t, int64(42), vector.MustFixedColWithTypeCheck[int64](projected.Vecs[1])[0])

	// Col c (index 2): should be constant NULL (target-only)
	require.Equal(t, types.T_int64, projected.Vecs[2].GetType().Oid)
	require.True(t, projected.Vecs[2].IsConst())
	require.True(t, projected.Vecs[2].IsConstNull(), "target-only column should be const NULL")

	// Col b (index 3): should be "hello"
	require.Equal(t, types.T_varchar, projected.Vecs[3].GetType().Oid)
	require.Equal(t, "hello", string(projected.Vecs[3].GetBytesAt(0)))

	projected.Clean(mp)
}

func TestProjectBaseBatchToTargetPreservesTrailingCommitTS(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	tblStuff.def.colNames = []string{"a", "c", "b"}
	tblStuff.def.colTypes = []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	}
	tblStuff.def.baseColToTarIdx = []int{0, 2}
	tblStuff.def.tarOnlyIdxes = []int{1}

	mp := ses.proc.Mp()
	baseline := mp.CurrNB()
	baseBat := batch.NewWithSize(4)
	baseBat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	baseBat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	baseBat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
	baseBat.Vecs[3] = vector.NewVec(types.T_TS.ToType(), mp)

	uid, err := types.BuildUuid()
	require.NoError(t, err)
	blkID := objectio.NewBlockid(&uid, 0, 1)
	commitTS := types.BuildTS(42, 7)
	require.NoError(t, vector.AppendFixed(baseBat.Vecs[0], types.NewRowid(blkID, 0), false, mp))
	require.NoError(t, vector.AppendFixed(baseBat.Vecs[1], int64(11), false, mp))
	require.NoError(t, vector.AppendBytes(baseBat.Vecs[2], []byte("base"), false, mp))
	require.NoError(t, vector.AppendFixed(baseBat.Vecs[3], commitTS, false, mp))
	baseBat.SetRowCount(1)

	rowIDVec := baseBat.Vecs[0]
	aVec := baseBat.Vecs[1]
	bVec := baseBat.Vecs[2]
	commitTSVec := baseBat.Vecs[3]
	projected := projectBaseBatchToTarget(baseBat, &tblStuff, mp)

	// CollectChanges data batches are [RowID, data..., commit_ts]. Projection
	// changes only the data-column layout and retains both boundary vectors.
	require.Equal(t, 5, projected.VectorCount())
	require.Same(t, rowIDVec, projected.Vecs[0])
	require.Same(t, aVec, projected.Vecs[1])
	require.True(t, projected.Vecs[2].IsConstNull())
	require.Same(t, bVec, projected.Vecs[3])
	require.Same(t, commitTSVec, projected.Vecs[4])
	require.Equal(t, commitTS, vector.GetFixedAtNoTypeCheck[types.TS](projected.Vecs[4], 0))

	projected.Clean(mp)
	require.Equal(t, baseline, mp.CurrNB(), "projection must transfer or clean every input vector")
}

func TestProjectBaseBatchToTargetIfNeededForPureColumnReorder(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	// MODIFY ... FIRST/AFTER can reorder columns without adding any target-only
	// column. The base physical layout is [a, b], while target indexes refer to
	// [b, a].
	tblStuff.def.colNames = []string{"b", "a"}
	tblStuff.def.colTypes = []types.Type{types.T_int64.ToType(), types.T_int64.ToType()}
	tblStuff.def.baseColToTarIdx = []int{1, 0}
	require.Empty(t, tblStuff.def.tarOnlyIdxes)

	mp := ses.proc.Mp()
	baseline := mp.CurrNB()
	baseBat := batch.NewWithSize(3)
	baseBat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	baseBat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	baseBat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
	uid, err := types.BuildUuid()
	require.NoError(t, err)
	blkID := objectio.NewBlockid(&uid, 0, 1)
	require.NoError(t, vector.AppendFixed(baseBat.Vecs[0], types.NewRowid(blkID, 0), false, mp))
	require.NoError(t, vector.AppendFixed(baseBat.Vecs[1], int64(11), false, mp))
	require.NoError(t, vector.AppendFixed(baseBat.Vecs[2], int64(22), false, mp))
	baseBat.SetRowCount(1)

	projected := projectBaseBatchToTargetIfNeeded("base", baseBat, &tblStuff, mp)
	require.Equal(t, 3, projected.VectorCount())
	require.Equal(t, int64(22), vector.GetFixedAtNoTypeCheck[int64](projected.Vecs[1], 0))
	require.Equal(t, int64(11), vector.GetFixedAtNoTypeCheck[int64](projected.Vecs[2], 0))

	projected.Clean(mp)
	require.Equal(t, baseline, mp.CurrNB(), "reorder projection must transfer every input vector")
}

func TestDataBranchSourceColToTargetIdxRejectsHistoricalTypeDrift(t *testing.T) {
	sourceDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
	}
	targetDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "c", Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
	}

	_, err := dataBranchSourceColToTargetIdx(
		sourceDef, targetDef, []string{"a", "c"}, []int{1}, false,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "historical data branch column a has a different type")
}

func TestDataBranchSourceColToTargetIdxAllowsLosslessVarlenaWideningOnly(t *testing.T) {
	makeDef := func(sTyp plan.Type, extra bool) *plan.TableDef {
		cols := []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}, Seqnum: 0},
			{Name: "s", Typ: sTyp, Seqnum: 1},
		}
		if extra {
			cols = append(cols, &plan.ColDef{Name: "extra", Typ: plan.Type{Id: int32(types.T_int32)}, Seqnum: 2})
		}
		return &plan.TableDef{
			Cols: cols,
			Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		}
	}

	// Lossless positive widening VARCHAR(10) -> VARCHAR(30) with same collation is allowed.
	src := makeDef(plan.Type{Id: int32(types.T_varchar), Width: 10}, false)
	dst := makeDef(plan.Type{Id: int32(types.T_varchar), Width: 30}, true)
	mapping, err := dataBranchSourceColToTargetIdx(src, dst, []string{"id", "s", "extra"}, nil, false)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, mapping)

	// Narrowing VARCHAR(30) -> VARCHAR(10) must still be rejected.
	narrowSrc := makeDef(plan.Type{Id: int32(types.T_varchar), Width: 30}, false)
	narrowDst := makeDef(plan.Type{Id: int32(types.T_varchar), Width: 10}, true)
	_, err = dataBranchSourceColToTargetIdx(narrowSrc, narrowDst, []string{"id", "s", "extra"}, nil, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "historical data branch column s has a different type")

	// Widening with a collation/charset change must still be rejected.
	badCharsetDst := makeDef(plan.Type{Id: int32(types.T_varchar), Width: 30, Charset: uint32(types.CharsetUTF8MB4UnicodeCI)}, true)
	_, err = dataBranchSourceColToTargetIdx(src, badCharsetDst, []string{"id", "s", "extra"}, nil, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "historical data branch column s has a different type")

	// LCA probe layout must follow the exact same strict varlena widening rule.
	dstTypes := []types.Type{types.T_int32.ToType(), types.New(types.T_varchar, 30, 0), types.T_int32.ToType()}
	layout, err := buildLCAProbeColumnLayout(src, dst, []string{"id", "s", "extra"}, dstTypes, nil, nil, true)
	require.NoError(t, err)
	require.Equal(t, []string{"id", "s"}, layout.attrs)
	require.Equal(t, []int{0, 1}, layout.targetIdxes)

	_, err = buildLCAProbeColumnLayout(narrowSrc, narrowDst, []string{"id", "s", "extra"}, dstTypes, nil, nil, true)
	require.Error(t, err)
	require.Contains(t, err.Error(), "LCA data branch column s has a different type")

	_, err = buildLCAProbeColumnLayout(src, badCharsetDst, []string{"id", "s", "extra"}, dstTypes, nil, nil, true)
	require.Error(t, err)
	require.Contains(t, err.Error(), "LCA data branch column s has a different type")

	// Guard: narrowing or charset mismatch must NOT be rewritten.
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)

	for _, oid := range []types.T{types.T_char, types.T_varchar} {
		from := plan.Type{Id: int32(oid)}
		to := plan.Type{Id: int32(oid), Width: 10}
		require.True(t, isDataBranchHistoricalVarlenaWidening(from, to))
		require.False(t, isDataBranchHistoricalVarlenaWidening(to, from))
		v := vector.NewVec(types.New(oid, 0, 0), mp)
		normalizeWidenedVarlenaVectorType(v, types.New(oid, 10, 0))
		require.Equal(t, int32(10), v.GetType().Width)
		v.Free(mp)
	}

	narrowVec := vector.NewVec(types.New(types.T_varchar, 50, 0), mp)
	defer narrowVec.Free(mp)
	normalizeWidenedVarlenaVectorType(narrowVec, types.New(types.T_varchar, 30, 0))
	require.Equal(t, int32(50), narrowVec.GetType().Width)

	badCharsetTyp := types.New(types.T_varchar, 30, 0)
	badCharsetTyp.Charset = types.CharsetUTF8MB4UnicodeCI
	charsetVec := vector.NewVec(types.New(types.T_varchar, 10, 0), mp)
	defer charsetVec.Free(mp)
	normalizeWidenedVarlenaVectorType(charsetVec, badCharsetTyp)
	require.Equal(t, int32(10), charsetVec.GetType().Width)

	// Unified buildHashmapForTable normalization + real commit_ts reconciliation
	// across mixed pre-widening (width=10) and post-widening (width=30) data and
	// tombstone batches, including tombstone-only batches and same-PK INSERT/DELETE
	// pairs with distinct commit timestamps (Round 4 M01 + Round 5 M02/L01).
	var tblStuff tableStuff
	tblStuff.def.colNames = []string{"pk", "s"}
	tblStuff.def.colTypes = []types.Type{types.New(types.T_varchar, 30, 0), types.New(types.T_varchar, 30, 0)}
	tblStuff.def.pkColIdx = 0
	tblStuff.def.pkKind = normalKind
	tblStuff.def.pkColIdxes = []int{0}
	tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)
	worker, err := ants.NewPool(1)
	require.NoError(t, err)
	defer worker.Release()
	tblStuff.worker = worker

	makeKeyedDataBat := func(w int32, rowNum int64, k, v string, ts types.TS) *batch.Batch {
		b := batch.NewWithSize(4)
		b.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
		b.Vecs[1] = vector.NewVec(types.New(types.T_varchar, w, 0), mp)
		b.Vecs[2] = vector.NewVec(types.New(types.T_varchar, w, 0), mp)
		b.Vecs[3] = vector.NewVec(types.T_TS.ToType(), mp)
		require.NoError(t, vector.AppendFixed(b.Vecs[0], types.BuildTestRowid(1, rowNum), false, mp))
		require.NoError(t, vector.AppendBytes(b.Vecs[1], []byte(k), false, mp))
		require.NoError(t, vector.AppendBytes(b.Vecs[2], []byte(v), false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[3], ts, false, mp))
		b.SetRowCount(1)
		return b
	}
	makeKeyedTombBat := func(w int32, rowNum int64, k string, ts types.TS) *batch.Batch {
		b := batch.NewWithSize(3)
		b.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
		b.Vecs[1] = vector.NewVec(types.New(types.T_varchar, w, 0), mp)
		b.Vecs[2] = vector.NewVec(types.T_TS.ToType(), mp)
		require.NoError(t, vector.AppendFixed(b.Vecs[0], types.BuildTestRowid(2, rowNum), false, mp))
		require.NoError(t, vector.AppendBytes(b.Vecs[1], []byte(k), false, mp))
		require.NoError(t, vector.AppendFixed(b.Vecs[2], ts, false, mp))
		b.SetRowCount(1)
		return b
	}

	ts10 := types.BuildTS(10, 0)
	ts20 := types.BuildTS(20, 0)
	ts30 := types.BuildTS(30, 0)
	mixedHandles := []engine.ChangesHandle{
		// Segment 1 (width=30):
		//  - k_wide_ins: surviving INSERT at ts30
		//  - k_del_after_ins: DELETE at ts20 (cancels width=10 INSERT at ts10!)
		//  - k_reins: INSERT at ts30 (supersedes width=10 DELETE at ts10!)
		//  - t_only_hist: standalone tombstone-only batch
		&stubDataBranchChangesHandle{
			batches: []stubChangeBatch{
				{
					data:      makeKeyedDataBat(30, 1, "k_wide_ins_over_10", "v_wide", ts30),
					tombstone: makeKeyedTombBat(30, 2, "k_del_after", ts20),
				},
				{
					data:      makeKeyedDataBat(30, 3, "k_reins", "v_reins_wide", ts30),
					tombstone: makeKeyedTombBat(30, 4, "t_hist_only", ts20),
				},
			},
		},
		// Segment 2 (pre-widening width=10):
		//  - k_pre_ins: surviving INSERT at ts10
		//  - k_del_after: older INSERT at ts10 (must be removed by reconciliation)
		//  - k_reins: older DELETE at ts10 (surviving tombstone paired with later INSERT)
		//  - t_pre_only: standalone tombstone-only batch with data==nil
		&stubDataBranchChangesHandle{
			batches: []stubChangeBatch{
				{
					data:      makeKeyedDataBat(10, 5, "k_pre_ins", "v_pre", ts10),
					tombstone: makeKeyedTombBat(10, 6, "k_reins", ts10),
				},
				{
					data:      makeKeyedDataBat(10, 7, "k_del_after", "v_old", ts10),
					tombstone: nil,
				},
				{
					data:      nil,
					tombstone: makeKeyedTombBat(10, 8, "t_pre_only", ts10),
				},
			},
		},
	}
	dataHM, tombHM, err := buildHashmapForTable(t.Context(), mp, &tblStuff, mixedHandles, "target", nil)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, dataHM.Close())
		require.NoError(t, tombHM.Close())
	}()

	collectKeys := func(hm databranchutils.BranchHashmap) []string {
		var keys []string
		require.NoError(t, hm.ForEachShardParallel(func(cursor databranchutils.ShardCursor) error {
			return cursor.ForEach(t.Context(), func(_ []byte, row []byte) error {
				tuple, _, uErr := hm.DecodeRow(row)
				if uErr != nil {
					return uErr
				}
				keys = append(keys, string(tuple[1].([]byte)))
				return nil
			})
		}, 1))
		return keys
	}

	// k_del_after (ephemeral INSERT@ts10 followed by DELETE@ts20 across mixed
	// widths) must cancel out of BOTH dataHM and tombHM; k_reins (DELETE@ts10
	// followed by INSERT@ts30) stays in both as a net update.
	gotDataKeys := collectKeys(dataHM)
	gotTombKeys := collectKeys(tombHM)
	require.ElementsMatch(t, []string{"k_wide_ins_over_10", "k_reins", "k_pre_ins"}, gotDataKeys)
	require.ElementsMatch(t, []string{"t_hist_only", "k_reins", "t_pre_only"}, gotTombKeys)
}

type stubChangeBatch struct {
	data      *batch.Batch
	tombstone *batch.Batch
}

type stubDataBranchChangesHandle struct {
	batches []stubChangeBatch
	idx     int
}

func (s *stubDataBranchChangesHandle) Next(context.Context, *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
	if s.idx >= len(s.batches) {
		return nil, nil, engine.ChangesHandle_Tail_done, nil
	}
	b := s.batches[s.idx]
	s.idx++
	return b.data, b.tombstone, engine.ChangesHandle_Tail_wip, nil
}

func (s *stubDataBranchChangesHandle) Close() error { return nil }

func TestDataBranchSourceColToTargetIdxSkipsTargetOnlyHistoricalTypeDrift(t *testing.T) {
	sourceDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "c", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
	}
	targetDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "c", Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
	}

	mapping, err := dataBranchSourceColToTargetIdx(
		sourceDef, targetDef, []string{"a", "c"}, []int{1}, false,
	)
	require.NoError(t, err)
	require.Equal(t, []int{0, -1}, mapping)

	ses := newValidateSession(t)
	mp := ses.proc.Mp()
	baseline := mp.CurrNB()
	tblStuff := tableStuff{}
	tblStuff.def.colNames = []string{"a", "c"}
	tblStuff.def.colTypes = []types.Type{
		types.T_int64.ToType(), types.New(types.T_varchar, 20, 0),
	}
	source := batch.NewWithSize(3)
	source.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	source.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	source.Vecs[2] = vector.NewVec(types.T_int32.ToType(), mp)
	require.NoError(t, vector.AppendFixed(source.Vecs[0], buildHashDiffRowID(t, 0), false, mp))
	require.NoError(t, vector.AppendFixed(source.Vecs[1], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(source.Vecs[2], int32(70), false, mp))
	source.SetRowCount(1)

	projected := projectDataBranchBatchToTarget(source, &tblStuff, mapping, mp)
	require.True(t, projected.Vecs[2].IsConstNull())
	require.Equal(t, types.T_varchar, projected.Vecs[2].GetType().Oid)
	projected.Clean(mp)
	require.Equal(t, baseline, mp.CurrNB())
}

func TestDataBranchSourceColToTargetIdxExcludesBaseHistoricalTargetOnlyColumns(t *testing.T) {
	// The historical base and the current target have the same schema, but
	// x and y no longer exist on the current base.
	def := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "x", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "y", ColId: 3, Seqnum: 2, Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "amount", ColId: 4, Seqnum: 3, Typ: plan.Type{Id: int32(types.T_decimal64), Width: 9, Scale: 2}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	}
	tblStuff := tableStuff{}
	tblStuff.def.colNames = []string{"id", "x", "y", "amount"}
	intType := types.T_int32.ToType()
	decimalType := types.New(types.T_decimal64, 9, 2)
	tblStuff.def.colTypes = []types.Type{intType, intType, intType, decimalType}
	targetOnly := []int{1, 2}
	targetMapping, err := dataBranchSourceColToTargetIdx(def, def, tblStuff.def.colNames, targetOnly, false)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2, 3}, targetMapping)
	require.False(t, dataBranchNeedsHistoricalProjection(targetMapping, len(tblStuff.def.colNames)))
	baseMapping, err := dataBranchSourceColToTargetIdx(def, def, tblStuff.def.colNames, targetOnly, true)
	require.NoError(t, err)
	require.Equal(t, []int{0, -1, -1, 3}, baseMapping)
	require.True(t, dataBranchNeedsHistoricalProjection(baseMapping, len(tblStuff.def.colNames)))

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	source := batch.NewWithSize(6)
	defer source.Clean(mp)
	source.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	source.Vecs[1] = vector.NewVec(intType, mp)
	source.Vecs[2] = vector.NewVec(intType, mp)
	source.Vecs[3] = vector.NewVec(intType, mp)
	source.Vecs[4] = vector.NewVec(decimalType, mp)
	source.Vecs[5] = vector.NewVec(types.T_TS.ToType(), mp)
	rowID := buildHashDiffRowID(t, 0)
	commitTS := types.BuildTS(42, 7)
	require.NoError(t, vector.AppendFixed(source.Vecs[0], rowID, false, mp))
	require.NoError(t, vector.AppendFixed(source.Vecs[1], int32(2), false, mp))
	require.NoError(t, vector.AppendFixed(source.Vecs[2], int32(77), false, mp))
	require.NoError(t, vector.AppendFixed(source.Vecs[3], int32(88), false, mp))
	require.NoError(t, vector.AppendFixed(source.Vecs[4], types.Decimal64(2000), false, mp))
	require.NoError(t, vector.AppendFixed(source.Vecs[5], commitTS, false, mp))
	source.SetRowCount(1)

	projected := projectDataBranchBatchToTarget(source, &tblStuff, baseMapping, mp)
	defer projected.Clean(mp)
	require.Equal(t, 6, projected.VectorCount())
	require.Equal(t, 1, projected.RowCount())
	require.Equal(t, rowID, vector.GetFixedAtNoTypeCheck[types.Rowid](projected.Vecs[0], 0))
	require.Equal(t, int32(2), vector.GetFixedAtNoTypeCheck[int32](projected.Vecs[1], 0))
	require.True(t, projected.Vecs[2].IsConstNull())
	require.True(t, projected.Vecs[3].IsConstNull())
	require.Equal(t, types.Decimal64(2000), vector.GetFixedAtNoTypeCheck[types.Decimal64](projected.Vecs[4], 0))
	require.Equal(t, commitTS, vector.GetFixedAtNoTypeCheck[types.TS](projected.Vecs[5], 0))
}

func TestDataBranchSourceColToTargetIdxAllowsCopyAlterIdentityReassignment(t *testing.T) {
	sourceDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "a", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
	}
	targetDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "a", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Seqnum: 2, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
	}

	mapping, err := dataBranchSourceColToTargetIdx(sourceDef, targetDef, []string{"a", "b"}, nil, false)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, mapping)
}

func TestDataBranchSourceColToTargetIdxPreservesRenamedPrimaryKeyIdentity(t *testing.T) {
	sourceDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "payload", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	}
	targetDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id_new", ColId: 1, Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "payload", ColId: 2, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id_new", Names: []string{"id_new"}},
	}

	mapping, err := dataBranchSourceColToTargetIdx(
		sourceDef, targetDef, []string{"id_new", "payload"}, nil, false,
	)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, mapping)
}

func TestDataBranchSourceColToTargetIdxPreservesRebuiltCompositePrimaryKey(t *testing.T) {
	compositePK := func(seqnum uint32) (*plan.ColDef, *plan.PrimaryKeyDef) {
		col := &plan.ColDef{
			Name: catalog.CPrimaryKeyColName, Hidden: true, Seqnum: seqnum,
			Typ: plan.Type{Id: int32(types.T_varchar)},
		}
		return col, &plan.PrimaryKeyDef{
			PkeyColName: catalog.CPrimaryKeyColName,
			Names:       []string{"select", "line item"},
			CompPkeyCol: col,
		}
	}
	sourceCPK, sourcePK := compositePK(2)
	targetCPK, targetPK := compositePK(3)
	sourceCPK.Typ.Width = 100
	targetCPK.Typ.Width = 200
	sourceDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "select", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "line item", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
			sourceCPK,
			{Name: catalog.Row_ID, Hidden: true, Seqnum: 3, Typ: plan.Type{Id: int32(types.T_Rowid)}},
		},
		Pkey: sourcePK,
	}
	targetDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "select", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "line item", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "payload", Seqnum: 2, Typ: plan.Type{Id: int32(types.T_int64)}},
			targetCPK,
		},
		Pkey: targetPK,
	}

	mapping, err := dataBranchSourceColToTargetIdx(
		sourceDef, targetDef,
		[]string{"select", "line item", "payload", catalog.CPrimaryKeyColName},
		[]int{2}, false,
	)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 3}, mapping)
	layout, err := buildLCAProbeColumnLayout(
		sourceDef, targetDef,
		[]string{"select", "line item", "payload", catalog.CPrimaryKeyColName},
		[]types.Type{
			types.T_int64.ToType(), types.T_int64.ToType(),
			types.T_int64.ToType(), types.T_varchar.ToType(),
		},
		[]int{2},
		nil,
		false,
	)
	require.NoError(t, err)
	require.Equal(t, []string{"select", "line item", catalog.CPrimaryKeyColName}, layout.attrs)
	require.Equal(t, []int{0, 1, 3}, layout.targetIdxes)

	targetDef.Pkey.Names = []string{"select", "other"}
	require.False(t, isDataBranchDerivedCompositePKColumn(sourceDef, targetDef, sourceCPK, targetCPK))
	_, err = dataBranchSourceColToTargetIdx(
		sourceDef, targetDef,
		[]string{"select", "line item", "payload", catalog.CPrimaryKeyColName},
		[]int{2}, false,
	)
	require.ErrorContains(t, err, "primary key is incompatible")

	targetDef.Pkey.Names = []string{"select", "line item"}
	targetDef.Cols[1].Seqnum = 4
	require.True(t, isDataBranchDerivedCompositePKColumn(sourceDef, targetDef, sourceCPK, targetCPK))
	mapping, err = dataBranchSourceColToTargetIdx(
		sourceDef, targetDef,
		[]string{"select", "line item", "payload", catalog.CPrimaryKeyColName},
		[]int{2}, false,
	)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 3}, mapping)

	targetDef.Cols[1].Seqnum = 1
	targetDef.Cols[1].Typ.Id = int32(types.T_varchar)
	require.False(t, isDataBranchDerivedCompositePKColumn(sourceDef, targetDef, sourceCPK, targetCPK))
}

func TestDataBranchSourceColToTargetIdxPreservesCompatibleAndReorderedColumns(t *testing.T) {
	sourceDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "removed", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}},
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "extra", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
	}
	targetDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "extra", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_varchar), Width: 20}},
			{Name: "renamed", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
	}

	mapping, err := dataBranchSourceColToTargetIdx(
		sourceDef, targetDef, []string{"a", "extra", "b", "renamed"}, []int{1, 3}, false,
	)
	require.NoError(t, err)
	require.Equal(t, []int{-1, 2, 0, 1}, mapping,
		"source-only/renamed columns are dropped while compatible target-only and reordered columns stay mapped")
}

func TestDataBranchSourceColToTargetIdxRejectsHistoricalPrimaryKeyDrift(t *testing.T) {
	cols := []*plan.ColDef{
		{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
	}
	sourceDef := &plan.TableDef{
		Cols: cols,
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "b", Names: []string{"b"}},
	}
	targetDef := &plan.TableDef{
		Cols: cols,
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
	}

	_, err := dataBranchSourceColToTargetIdx(sourceDef, targetDef, []string{"a", "b"}, nil, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "historical data branch primary key is incompatible")
}

func TestDataBranchSourceColToTargetIdxRejectsHistoricalFakePrimaryKeyDrift(t *testing.T) {
	fakePK := &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName}
	sourceDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.FakePrimaryKeyColName, Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
		Pkey: fakePK,
	}
	targetDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.FakePrimaryKeyColName, Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
		Pkey: fakePK,
	}

	_, err := dataBranchSourceColToTargetIdx(
		sourceDef, targetDef, []string{"a", "b", catalog.FakePrimaryKeyColName}, nil, false,
	)
	require.Error(t, err)
	require.Contains(t, err.Error(), "historical data branch fake primary key schema differs")
}

func TestDataBranchNeedsHistoricalProjection(t *testing.T) {
	require.False(t, dataBranchNeedsHistoricalProjection([]int{0, 1}, 2),
		"a lineage ancestor with the endpoint layout must keep its raw change rows")
	require.True(t, dataBranchNeedsHistoricalProjection([]int{0, 2}, 3),
		"a target-only column requires projection and endpoint hydration")
	require.True(t, dataBranchNeedsHistoricalProjection([]int{1, 0}, 2),
		"a reordered layout requires projection")
}

func TestHistoricalDataBranchChangesHandleSkipsHydrationAtBoundedGeneration(t *testing.T) {
	ses := newValidateSession(t)
	mp := ses.proc.Mp()

	source := batch.NewWithSize(4)
	source.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	source.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	source.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
	source.Vecs[3] = vector.NewVec(types.T_TS.ToType(), mp)
	require.NoError(t, vector.AppendFixed(source.Vecs[0], buildHashDiffRowID(t, 0), false, mp))
	require.NoError(t, vector.AppendFixed(source.Vecs[1], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(source.Vecs[2], int64(15), false, mp))
	require.NoError(t, vector.AppendFixed(source.Vecs[3], types.BuildTS(20, 0), false, mp))
	source.SetRowCount(1)

	tblStuff := tableStuff{}
	tblStuff.def.colNames = []string{"a", "b", "c"}
	tblStuff.def.colTypes = []types.Type{
		types.T_int64.ToType(), types.T_int64.ToType(), types.T_int64.ToType(),
	}
	h := historicalDataBranchChangesHandle{
		inner:         &stubEngineChangesHandle{responses: []stubEngineChangesHandleResponse{{data: source}}},
		sourceMapping: []int{0, 1},
		tblStuff:      tblStuff,
		hydrate:       false,
	}

	got, tombstone, _, err := h.Next(context.Background(), mp)
	require.NoError(t, err)
	require.Nil(t, tombstone)
	require.NotNil(t, got)
	defer got.Clean(mp)
	require.Equal(t, 1, got.RowCount())
	require.Equal(t, int64(15), vector.GetFixedAtNoTypeCheck[int64](got.Vecs[2], 0))
	require.True(t, got.Vecs[3].IsNull(0), "column added after the upper bound must stay NULL")
}

func TestOverlayDataBranchProbeResultHydratesTargetDefaults(t *testing.T) {
	ses := newValidateSession(t)
	mp := ses.proc.Mp()

	projected := batch.NewWithSize(5)
	projected.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	projected.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	projected.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
	projected.Vecs[3] = vector.NewConstNull(types.T_int64.ToType(), 1, mp)
	projected.Vecs[4] = vector.NewVec(types.T_TS.ToType(), mp)
	rowID := buildHashDiffRowID(t, 1)
	require.NoError(t, vector.AppendFixed(projected.Vecs[0], rowID, false, mp))
	require.NoError(t, vector.AppendFixed(projected.Vecs[1], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(projected.Vecs[2], int64(11), false, mp))
	commitTS := types.BuildTS(20, 1)
	require.NoError(t, vector.AppendFixed(projected.Vecs[4], commitTS, false, mp))
	projected.SetRowCount(1)
	defer projected.Clean(mp)

	probeBatch := batch.NewWithSize(4)
	probeBatch.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	probeBatch.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	probeBatch.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
	probeBatch.Vecs[3] = vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(probeBatch.Vecs[0], int64(0), false, mp))
	require.NoError(t, vector.AppendFixed(probeBatch.Vecs[1], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(probeBatch.Vecs[2], int64(11), false, mp))
	require.NoError(t, vector.AppendFixed(probeBatch.Vecs[3], int64(0), false, mp))
	probeBatch.SetRowCount(1)
	probe := executor.Result{Mp: mp, Batches: []*batch.Batch{probeBatch}}
	defer probe.Close()

	require.NoError(t, overlayDataBranchProbeResult(projected, probe, 0, mp))
	require.Equal(t, []int64{0}, vector.MustFixedColWithTypeCheck[int64](projected.Vecs[3]))
	require.Equal(t, []types.TS{commitTS}, vector.MustFixedColWithTypeCheck[types.TS](projected.Vecs[4]))
}

func TestProjectBaseBatchToTargetMovesHiddenKeyColumns(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)
	tblStuff.def.colNames = []string{"a", "b", "d", catalog.CPrimaryKeyColName}
	tblStuff.def.colTypes = []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	}
	tblStuff.def.baseColToTarIdx = []int{0, 1, 3}
	tblStuff.def.tarOnlyIdxes = []int{2}
	tblStuff.def.pkColIdx = 3
	tblStuff.def.pkColIdxes = []int{0, 1}

	mp := ses.proc.Mp()
	baseBat := batch.NewWithSize(4)
	baseBat.Vecs[0] = vector.NewVec(types.T_Rowid.ToType(), mp)
	baseBat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	baseBat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
	baseBat.Vecs[3] = vector.NewVec(types.T_varchar.ToType(), mp)

	uid, err := types.BuildUuid()
	require.NoError(t, err)
	blkID := objectio.NewBlockid(&uid, 0, 1)
	require.NoError(t, vector.AppendFixed(baseBat.Vecs[0], types.NewRowid(blkID, 0), false, mp))
	require.NoError(t, vector.AppendFixed(baseBat.Vecs[1], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(baseBat.Vecs[2], int64(2), false, mp))
	require.NoError(t, vector.AppendBytes(baseBat.Vecs[3], []byte("cpk-1-2"), false, mp))
	baseBat.SetRowCount(1)

	cpkVec := baseBat.Vecs[3]
	projected := projectBaseBatchToTarget(baseBat, &tblStuff, mp)
	defer projected.Clean(mp)

	require.Equal(t, 5, projected.VectorCount())
	require.Same(t, cpkVec, projected.Vecs[4])
	require.False(t, projected.Vecs[4].IsConstNull())
	require.Equal(t, "cpk-1-2", string(projected.Vecs[4].GetBytesAt(0)))
	require.True(t, projected.Vecs[3].IsConstNull())
}

func TestCompareRowInWrappedBatches_WithCommonIdxes(t *testing.T) {
	ses := newValidateSession(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tblStuff := newTestBranchTableStuff(ctrl)

	// Set up: target has [id(0), extra(1), name(2)]
	// commonIdxes = [0, 2] (only id and name are common, extra is target-only)
	tblStuff.def.colNames = []string{"id", "extra", "name"}
	tblStuff.def.colTypes = []types.Type{
		types.T_int64.ToType(),
		types.T_int64.ToType(),
		types.T_varchar.ToType(),
	}
	tblStuff.def.pkKind = normalKind
	tblStuff.def.visibleIdxes = []int{0, 1, 2}
	tblStuff.def.commonIdxes = []int{0, 2} // only compare id and name
	tblStuff.def.pkColIdx = 0
	tblStuff.def.pkColIdxes = []int{0}

	mp := ses.proc.Mp()

	// Batch1: [id=1, extra=999, name="same"]
	bat1 := batch.NewWithSize(3)
	bat1.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat1.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	bat1.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendFixed(bat1.Vecs[0], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(bat1.Vecs[1], int64(999), false, mp))
	require.NoError(t, vector.AppendBytes(bat1.Vecs[2], []byte("same"), false, mp))
	bat1.SetRowCount(1)

	// Batch2: [id=1, extra=0, name="same"] (extra differs but is target-only)
	bat2 := batch.NewWithSize(3)
	bat2.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat2.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	bat2.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendFixed(bat2.Vecs[0], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(bat2.Vecs[1], int64(0), false, mp))
	require.NoError(t, vector.AppendBytes(bat2.Vecs[2], []byte("same"), false, mp))
	bat2.SetRowCount(1)

	wrapped1 := batchWithKind{kind: diffInsert, batch: bat1}
	wrapped2 := batchWithKind{kind: diffInsert, batch: bat2}

	// Rows should be considered equal because extra (index 1) is NOT in commonIdxes
	cmp, err := compareRowInWrappedBatches(
		context.Background(),
		ses,
		tblStuff,
		0, 0,
		true, // skipPKCols
		wrapped1,
		wrapped2,
	)
	require.NoError(t, err)
	require.Zero(t, cmp, "rows should be considered equal when only non-common columns differ")

	// Now test with a difference in a common column (name)
	bat3 := batch.NewWithSize(3)
	bat3.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat3.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	bat3.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendFixed(bat3.Vecs[0], int64(1), false, mp))
	require.NoError(t, vector.AppendFixed(bat3.Vecs[1], int64(999), false, mp))
	require.NoError(t, vector.AppendBytes(bat3.Vecs[2], []byte("different"), false, mp))
	bat3.SetRowCount(1)

	wrapped3 := batchWithKind{kind: diffInsert, batch: bat3}

	// Rows should differ because name differs and name IS in commonIdxes
	cmp, err = compareRowInWrappedBatches(
		context.Background(),
		ses,
		tblStuff,
		0, 0,
		false, // do NOT skip PK
		wrapped1,
		wrapped3,
	)
	require.NoError(t, err)
	require.NotZero(t, cmp, "rows should differ when a common column differs")

	bat1.Clean(mp)
	bat2.Clean(mp)
	bat3.Clean(mp)
}

func TestHashDiffOnlineApplyOrdersLCAChunks(t *testing.T) {
	for _, failApply := range []bool{false, true} {
		t.Run(fmt.Sprintf("apply_failure_%t", failApply), func(t *testing.T) {
			wantProbes := 3
			if failApply {
				wantProbes = 1
			}
			sentinel := moerr.NewInternalErrorNoCtx("inline apply failed")
			ses := newValidateSession(t)
			ctrl := gomock.NewController(t)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().SnapshotTS().Return(types.BuildTS(20, 0).ToTimestamp()).AnyTimes()
			ses.txnHandler = &TxnHandler{txnOp: txnOp}
			tblStuff := newTestBranchTableStuff(ctrl)
			defer tblStuff.retPool.freeAllRetBatches(ses.proc.Mp())
			worker, err := ants.NewPool(1)
			require.NoError(t, err)
			defer worker.Release()
			tblStuff.worker = worker
			tblStuff.maxTombstoneBatchCnt = 1
			tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)
			lcaRel := mock_frontend.NewMockRelation(ctrl)
			lcaRel.EXPECT().GetTableDef(gomock.Any()).Return(newTestBranchTableDef("lca_tbl", "name")).AnyTimes()
			lcaRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(77)).AnyTimes()
			tblStuff.lcaRel = lcaRel
			stubLCAHistoricalLookup(t, ctrl, ses, 77, tblStuff.lcaRel.GetTableDef(context.Background()))
			var active atomic.Bool
			var key atomic.Int64
			var probes atomic.Int32
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			bh.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string) error {
				require.True(t, active.CompareAndSwap(false, true), "no overlapping probe/apply SQL")
				var id int64
				_, err := fmt.Sscanf(sql[strings.Index(sql, "values row(0,"):], "values row(0,%d)", &id)
				require.NoError(t, err)
				key.Store(id)
				return nil
			}).Times(wantProbes)
			bh.EXPECT().GetExecResultSet().DoAndReturn(func() []interface{} {
				return []interface{}{buildLCAProbeResultSetWithRows([]interface{}{int64(0), key.Load(), "old", "h"})}
			}).Times(wantProbes)
			bh.EXPECT().ClearExecResultSet().Do(func() {
				probes.Add(1)
				active.Store(false)
			}).Times(wantProbes)
			var dataRows, tombRows [][]any
			var oldIDs, newIDs []types.Rowid
			for i := 1; i <= 3; i++ {
				dataRows = append(dataRows, []any{int64(i), "new", "h", commitTSBytes(types.BuildTS(15, 0))})
				tombRows = append(tombRows, []any{int64(i), commitTSBytes(types.BuildTS(15, 0))})
				oldIDs = append(oldIDs, buildHashDiffRowID(t, i))
				newIDs = append(newIDs, buildHashDiffRowID(t, i+10))
			}
			tarData := buildHashDiffDataBatchWithRowIDs(t, ses.proc.Mp(), newIDs, dataRows)
			tarTombstone := buildHashDiffTombstoneBatchWithRowIDs(t, ses.proc.Mp(), oldIDs, tombRows)
			var updates int
			var failedBatch *batch.Batch
			var earlyApply bool
			err = hashDiff(t.Context(), ses, bh, tblStuff, branchMetaInfo{
				lcaTableId: 77, pathFromLCAToTar: []uint64{77, 88}, pathFromLCAToTarTS: []types.TS{{}, types.BuildTS(10, 0)},
				pathFromLCAToBase: []uint64{77}, pathFromLCAToBaseTS: []types.TS{{}},
			}, compositeOption{onlineApply: true, expandUpdate: true, conflictOpt: &tree.ConflictOpt{Opt: tree.CONFLICT_ACCEPT}}, func(w batchWithKind) (bool, error) {
				if failApply && probes.Load() > 0 {
					failedBatch = w.batch
					return false, sentinel
				}
				require.True(t, active.CompareAndSwap(false, true), "probe must exit before inline apply/flush")
				if w.kind == diffInsert && w.fromUpdate {
					updates += w.batch.RowCount()
					earlyApply = earlyApply || probes.Load() < 3
				}
				tblStuff.retPool.releaseRetBatch(w.batch, false)
				active.Store(false)
				return false, nil
			}, []engine.ChangesHandle{&stubEngineChangesHandle{responses: []stubEngineChangesHandleResponse{{data: tarData, tombstone: tarTombstone}}}}, openTestDataBranchChanges(nil), nil)
			if failApply {
				require.ErrorIs(t, err, sentinel)
				require.NotNil(t, failedBatch)
				require.Zero(t, failedBatch.RowCount(), "emitBatch releases rejected output")
			} else {
				require.NoError(t, err)
				require.Equal(t, 3, updates)
				require.True(t, earlyApply, "multiple chunks interleave ordered probe/apply instead of retaining all results")
			}
			require.Equal(t, int32(wantProbes), probes.Load())
		})
	}
}

// TestNormalizeCompareValueRune: a RuneX value compares as the UTF-8 text the
// vector side reads, whether it arrives decoded or as text.
func TestNormalizeCompareValueRune(t *testing.T) {
	typ, _ := types.NewRuneType(2, false, types.CharsetUTF8)
	r, err := types.ParseRune[types.Rune2]([]byte("中a"), false)
	require.NoError(t, err)
	for _, val := range []any{r, []byte("中a"), "中a"} {
		got, err := normalizeCompareValue(typ, val)
		require.NoError(t, err)
		require.Equal(t, []byte("中a"), got)
	}
}
