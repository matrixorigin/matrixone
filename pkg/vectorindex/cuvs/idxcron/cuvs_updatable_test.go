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

package idxcron

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	idxcronplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/idxcron"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	cuvscdc "github.com/matrixorigin/matrixone/pkg/vectorindex/cuvs"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

const (
	testIndexName  = "test_idx"
	testTableName  = "tab"
	testDbName     = "db"
	testVecColName = "v"
	testDim        = 4
)

// buildTestTableDef constructs a TableDef with one vector column and a
// single storage IndexDef matching tblType + carrying the given
// algoParams. dim is the declared vector width.
func buildTestTableDef(tblType, algoParams string, dim int32) *plan.TableDef {
	return &plan.TableDef{
		DbName: testDbName,
		Name:   testTableName,
		Cols: []*plan.ColDef{
			{Name: testVecColName, Typ: plan.Type{Id: int32(types.T_array_float32), Width: dim}},
		},
		Name2ColIndex: map[string]int32{testVecColName: 0},
		Indexes: []*plan.IndexDef{
			{
				IndexName:          testIndexName,
				IndexTableName:     "__mo_storage",
				IndexAlgoTableType: tblType,
				IndexAlgoParams:    algoParams,
				Parts:              []string{testVecColName},
			},
		},
	}
}

// chunkBytesWithRecords builds a single tag=1 chunk frame carrying
// nIns+nDel DELETE records (the smallest encoding, 9 bytes each),
// with the chunk header advertising the per-op counts as (nIns, nDel).
// Gate logic reads counts from the header (not by walking records),
// so the chosen record opcode doesn't affect the unit under test.
func chunkBytesWithRecords(t *testing.T, nIns, nDel int) []byte {
	t.Helper()
	var records []byte
	for i := 0; i < nIns+nDel; i++ {
		rec, err := cuvscdc.EncodeEventRecord(nil, cuvscdc.CdcOpDelete, int64(i+1), nil, nil, testDim, 0)
		require.NoError(t, err)
		records = append(records, rec...)
	}
	return cuvscdc.FrameCdcChunk(records, nil, uint32(nIns), uint32(nDel), 0)
}

// stubSelect returns a runSelectChunkSql replacement that yields a
// single-row batch whose `data` column holds the supplied framed
// chunk bytes. mp is the test mpool the caller owns and frees.
func stubSelect(t *testing.T, mp *mpool.MPool, framed [][]byte) func(*sqlexec.SqlProcess, string) (executor.Result, error) {
	return func(_ *sqlexec.SqlProcess, _ string) (executor.Result, error) {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.New(types.T_varchar, 0, 0))
		for _, b := range framed {
			require.NoError(t, vector.AppendBytes(bat.Vecs[0], b, false, mp))
		}
		bat.SetRowCount(len(framed))
		return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
	}
}

func TestCuvsUpdatable_EmptySpec(t *testing.T) {
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, `{}`, testDim)
	_, _, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "must set StorageTableType and ThresholdParam")
}

func TestCuvsUpdatable_IndexDefMissing(t *testing.T) {
	tableDef := buildTestTableDef("__some_other_type", `{}`, testDim)
	_, _, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no IndexDef found")
}

func TestCuvsUpdatable_ThresholdMissingNoDefault(t *testing.T) {
	// algoParams has no IntermediateGraphDegree key → threshold reads as 0.
	// Spec.MinSizeDefault is also 0 (unset) → effective threshold stays 0.
	// Fall through to count; count < 0 is never true so any count fires.
	mp := mpool.MustNewZero()
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, `{}`, testDim)
	stub := gostub.Stub(&runSelectChunkSql, stubSelect(t, mp, nil))
	defer stub.Reset()

	ok, reason, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
		// MinSizeDefault deliberately unset (0).
	})
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, reason)
}

func TestCuvsUpdatable_ThresholdMissingFallsBackToMinSize(t *testing.T) {
	// algoParams missing IntermediateGraphDegree → threshold reads as 0
	// → falls back to spec.MinSizeDefault=128 (the cuvs CAGRA default).
	// With only 5 delta records, gate still skips (5 < 128).
	const minSizeDefault = 128
	mp := mpool.MustNewZero()
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, `{}`, testDim)
	stub := gostub.Stub(&runSelectChunkSql, stubSelect(t, mp, [][]byte{chunkBytesWithRecords(t, 5, 0)}))
	defer stub.Reset()

	ok, reason, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
		MinSizeDefault:   minSizeDefault,
	})
	require.NoError(t, err)
	require.False(t, ok)
	require.Contains(t, reason, fmt.Sprintf("CDC delta records 5 < threshold %d", minSizeDefault))
}

func TestCuvsUpdatable_ExplicitThresholdOverridesMinSize(t *testing.T) {
	// algoParams CARRIES IntermediateGraphDegree=2 → threshold=2.
	// MinSizeDefault=128 should NOT kick in because the explicit value
	// wins. With 3 delta records, gate fires (3 >= 2).
	mp := mpool.MustNewZero()
	algoParams := fmt.Sprintf(`{"%s":2}`, catalog.IntermediateGraphDegree)
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, algoParams, testDim)
	stub := gostub.Stub(&runSelectChunkSql, stubSelect(t, mp, [][]byte{chunkBytesWithRecords(t, 3, 0)}))
	defer stub.Reset()

	ok, _, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
		MinSizeDefault:   128,
	})
	require.NoError(t, err)
	require.True(t, ok)
}

func TestCuvsUpdatable_ThresholdNegative(t *testing.T) {
	// Negative threshold is invalid and surfaces as an error.
	algoParams := fmt.Sprintf(`{"%s":-1}`, catalog.IntermediateGraphDegree)
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, algoParams, testDim)
	_, _, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "negative threshold")
}

func TestCuvsUpdatable_ThresholdNonInt(t *testing.T) {
	// Threshold is the wrong type — surfaces as an error.
	algoParams := fmt.Sprintf(`{"%s":"not-an-int"}`, catalog.IntermediateGraphDegree)
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, algoParams, testDim)
	_, _, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "not int64")
}

func TestCuvsUpdatable_BelowThreshold(t *testing.T) {
	const threshold = 128
	mp := mpool.MustNewZero()

	algoParams := fmt.Sprintf(`{"%s":%d}`, catalog.IntermediateGraphDegree, threshold)
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, algoParams, testDim)

	// 5 records, threshold 128 → not enough delta to rebuild.
	stub := gostub.Stub(&runSelectChunkSql, stubSelect(t, mp, [][]byte{chunkBytesWithRecords(t, 5, 0)}))
	defer stub.Reset()

	ok, reason, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
	})
	require.NoError(t, err)
	require.False(t, ok)
	require.Contains(t, reason, "CDC delta records 5 < threshold 128")
}

func TestCuvsUpdatable_AtOrAboveThreshold(t *testing.T) {
	const threshold = 4
	mp := mpool.MustNewZero()

	algoParams := fmt.Sprintf(`{"%s":%d}`, catalog.IntermediateGraphDegree, threshold)
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, algoParams, testDim)

	// 6 records across 2 chunks → comfortably above threshold 4.
	stub := gostub.Stub(&runSelectChunkSql, stubSelect(t, mp, [][]byte{
		chunkBytesWithRecords(t, 4, 0),
		chunkBytesWithRecords(t, 2, 0),
	}))
	defer stub.Reset()

	ok, reason, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
	})
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, reason)
}

func TestCuvsUpdatable_EmptyTag1(t *testing.T) {
	const threshold = 1
	mp := mpool.MustNewZero()

	algoParams := fmt.Sprintf(`{"%s":%d}`, catalog.IntermediateGraphDegree, threshold)
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, algoParams, testDim)

	// Zero rows returned from SELECT — count is 0, threshold is 1.
	stub := gostub.Stub(&runSelectChunkSql, stubSelect(t, mp, nil))
	defer stub.Reset()

	ok, reason, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
	})
	require.NoError(t, err)
	require.False(t, ok)
	require.True(t, strings.HasPrefix(reason, "CDC delta records 0 < threshold 1"))
}

func TestCuvsUpdatable_MaxOverflowSizeOverridesThreshold(t *testing.T) {
	// algoParams claims an impossibly-high threshold so the per-algo
	// gate would never fire on its own. But the chunk header reports a
	// count >= MaxOverflowSize, so the safety cap should fire instead.
	// Cadence: LastUpdateAt is nil → cadence check passes trivially.
	mp := mpool.MustNewZero()
	algoParams := fmt.Sprintf(`{"%s":%d}`, catalog.IntermediateGraphDegree, 10_000_000)
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, algoParams, testDim)

	// chunkBytesWithRecords advertises 100_000 inserts in the chunk
	// header without actually encoding that many records (the gate
	// reads counts from the header, not by walking records).
	stub := gostub.Stub(&runSelectChunkSql, stubSelect(t, mp, [][]byte{chunkBytesWithRecords(t, MaxOverflowSize, 0)}))
	defer stub.Reset()

	ok, reason, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
	})
	require.NoError(t, err)
	require.True(t, ok)
	require.Contains(t, reason, fmt.Sprintf("CDC tail records %d >= MaxOverflowSize %d", MaxOverflowSize, MaxOverflowSize))
}

func TestCuvsUpdatable_DeleteOnlyRangeChurn(t *testing.T) {
	for _, tc := range []struct {
		name, storageType, thresholdParam string
	}{
		{"cagra", catalog.Cagra_TblType_Storage, catalog.IntermediateGraphDegree},
		{"ivfpq", catalog.Ivfpq_TblType_Storage, catalog.IndexAlgoParamLists},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const threshold = 3
			mp := mpool.MustNewZero()
			t.Cleanup(func() { mpool.DeleteMPool(mp) })
			params := fmt.Sprintf(`{"%s":%d}`, tc.thresholdParam, threshold)
			tableDef := buildTestTableDef(tc.storageType, params, testDim)
			spec := CuvsUpdatableSpec{StorageTableType: tc.storageType, ThresholdParam: tc.thresholdParam}
			input := idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName}

			// Each range inserted and deleted a fresh key. Collection keeps
			// only its trailing DELETE; the source table does not grow.
			var tail [][]byte
			selectChunks := func(proc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
				return stubSelect(t, mp, tail)(proc, sql)
			}
			stub := gostub.Stub(&runSelectChunkSql, selectChunks)
			t.Cleanup(stub.Reset)
			for rangeNo := 1; rangeNo <= threshold; rangeNo++ {
				tail = append(tail, chunkBytesWithRecords(t, 0, 1))
				ok, reason, err := CuvsUpdatable(input, spec)
				require.NoError(t, err)
				if rangeNo < threshold {
					require.False(t, ok)
					require.Contains(t, reason, fmt.Sprintf("CDC delta records %d < threshold %d", rangeNo, threshold))
				} else {
					require.True(t, ok, "retained DELETEs must trigger tail reclamation")
				}
			}

			// After a successful rebuild the old tail has been removed.
			tail = nil
			ok, _, err := CuvsUpdatable(input, spec)
			require.NoError(t, err)
			require.False(t, ok)
		})
	}
}

func TestCuvsUpdatable_DeleteOnlyTailCap(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	params := fmt.Sprintf(`{"%s":%d}`, catalog.IntermediateGraphDegree, MaxOverflowSize+1)
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, params, testDim)
	// A DELETE record uses nine bytes. Keep each frame within the storage
	// limit, including its header and footer.
	const deletesPerFrame = 7000
	frames := make([][]byte, 0, (MaxOverflowSize+deletesPerFrame-1)/deletesPerFrame)
	for remaining := MaxOverflowSize; remaining > 0; remaining -= deletesPerFrame {
		frame := chunkBytesWithRecords(t, 0, min(remaining, deletesPerFrame))
		require.LessOrEqual(t, len(frame), vectorindex.MaxChunkSize)
		frames = append(frames, frame)
	}
	stub := gostub.Stub(&runSelectChunkSql, stubSelect(t, mp, frames))
	t.Cleanup(stub.Reset)
	ok, reason, err := CuvsUpdatable(idxcronplugin.UpdatableInput{
		TableDef: tableDef, IndexName: testIndexName,
	}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
	})
	require.NoError(t, err)
	require.True(t, ok)
	require.Contains(t, reason, "CDC tail records 200000 >= MaxOverflowSize 200000")
}

func TestCuvsUpdatable_CadenceBlocksMaxOverflowSize(t *testing.T) {
	// Cadence active and not elapsed: even a runaway overflow size
	// must not override — operators set the interval for a reason.
	mp := mpool.MustNewZero()
	algoParams := fmt.Sprintf(`{"%s":%d}`, catalog.IntermediateGraphDegree, 4)
	tableDef := buildTestTableDef(catalog.Cagra_TblType_Storage, algoParams, testDim)

	stub := gostub.Stub(&runSelectChunkSql, stubSelect(t, mp, [][]byte{chunkBytesWithRecords(t, MaxOverflowSize*2, 0)}))
	defer stub.Reset()

	// LastUpdateAt = now, Interval = 1h → cadence still active → skip.
	nowTs := types.CurrentTimestamp()
	ok, reason, err := CuvsUpdatable(idxcronplugin.UpdatableInput{
		TableDef:     tableDef,
		IndexName:    testIndexName,
		Sqlproc:      nil,
		LastUpdateAt: &nowTs,
		Interval:     time.Hour,
	}, CuvsUpdatableSpec{
		StorageTableType: catalog.Cagra_TblType_Storage,
		ThresholdParam:   catalog.IntermediateGraphDegree,
	})
	require.NoError(t, err)
	require.False(t, ok)
	require.Contains(t, reason, "current time < interval after lastUpdateAt")
}

func TestCuvsUpdatable_IvfpqShape(t *testing.T) {
	// Mirror IVF-PQ wiring: lists key + IVF-PQ storage type.
	const threshold = 2
	mp := mpool.MustNewZero()

	algoParams := fmt.Sprintf(`{"%s":%d}`, catalog.IndexAlgoParamLists, threshold)
	tableDef := buildTestTableDef(catalog.Ivfpq_TblType_Storage, algoParams, testDim)

	stub := gostub.Stub(&runSelectChunkSql, stubSelect(t, mp, [][]byte{chunkBytesWithRecords(t, 3, 0)}))
	defer stub.Reset()

	ok, _, err := CuvsUpdatable(idxcronplugin.UpdatableInput{TableDef: tableDef, IndexName: testIndexName, Sqlproc: nil}, CuvsUpdatableSpec{
		StorageTableType: catalog.Ivfpq_TblType_Storage,
		ThresholdParam:   catalog.IndexAlgoParamLists,
	})
	require.NoError(t, err)
	require.True(t, ok)
}
