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

package ivfflat

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type scriptedRelationScanner struct {
	requests []sqlexec.RelationScanRequest
	run      func(sqlexec.RelationScanRequest) executor.Result
}

func (s *scriptedRelationScanner) ScanRelation(req sqlexec.RelationScanRequest) (executor.Result, error) {
	if req.FilterHint.BF != nil {
		defer req.FilterHint.BF.Free()
	}
	s.requests = append(s.requests, req)
	res := s.run(req)
	if req.BatchTransform != nil {
		for _, bat := range res.Batches {
			if err := req.BatchTransform(bat); err != nil {
				res.Close()
				return executor.Result{}, err
			}
		}
	}
	return res, nil
}

func TestGetVersionUsesTypedRelationScan(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	scanner := &scriptedRelationScanner{}
	scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
		require.Equal(t, "db1", req.Schema)
		require.Equal(t, "meta1", req.Table)
		require.Equal(t, int32(1), req.PartitionCount)
		require.Equal(t, []string{
			catalog.SystemSI_IVFFLAT_TblCol_Metadata_key,
			catalog.SystemSI_IVFFLAT_TblCol_Metadata_val,
		}, req.Columns)
		require.NotNil(t, req.Filter)
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte("version"), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte("17"), false, mp))
		bat.SetRowCount(1)
		return executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
	}
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RelationScanner = scanner

	version, err := GetVersion(sqlproc, vectorindex.IndexTableConfig{DbName: "db1", MetadataTable: "meta1"})
	require.NoError(t, err)
	require.Equal(t, int64(17), version)
	require.Len(t, scanner.requests, 1)
}

func TestRelationScanPolicyAssignsInMemoryRowsOnlyToCoordinator(t *testing.T) {
	require.Equal(t, engine.DataCollectPolicy(engine.Policy_CollectAllData), relationScanPolicy(1, false))
	require.Equal(t, engine.DataCollectPolicy(engine.Policy_CollectAllData), relationScanPolicy(2, true))
	require.Equal(t, engine.DataCollectPolicy(engine.Policy_CollectCommittedPersistedData), relationScanPolicy(2, false))
	advancePlanCursor(nil, 1)
	advancePlanCursor(&vectorindex.IvfSearchCursor{Exhausted: true}, 1)
}

func TestValidateIvfQueryDimensions(t *testing.T) {
	require.NoError(t, validateIvfQueryDimensions(3, 3))
	require.NoError(t, validateIvfQueryDimensions(0, 3))
	err := validateIvfQueryDimensions(128, 9)
	require.Error(t, err)
	require.Contains(t, err.Error(), "vector ops between different dimensions (128, 9) is not permitted")
}

func TestScanEntriesUsesTypedFilterAndPhysicalTop(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	scanner := &scriptedRelationScanner{}
	scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
		require.Equal(t, fileservice.Policy(fileservice.NarrowRead), req.ReadPolicy)
		require.Equal(t, "entries1", req.Table)
		require.NotNil(t, req.Filter)
		require.NotNil(t, req.IndexParam)
		require.False(t, req.PostFilterTopOnly)
		require.Equal(t, uint64(3), req.IndexParam.GetLimit().GetLit().GetU64Val())
		require.Equal(t, plan.OrderBySpec_ASC, req.IndexParam.OrderBy[0].Flag)
		require.Empty(t, req.FilterHint.MembershipFilterBytes)
		require.Equal(t, []string{
			catalog.SystemSI_IVFFLAT_TblCol_Entries_version,
			catalog.SystemSI_IVFFLAT_TblCol_Entries_id,
			catalog.SystemSI_IVFFLAT_TblCol_Entries_pk,
			catalog.SystemSI_IVFFLAT_TblCol_Entries_entry,
			catalog.SystemSI_IVFFLAT_IncludeColPrefix + "payload",
			catalog.CPrimaryKeyColName,
		}, req.Columns)

		filterFn := req.Filter.GetF()
		require.NotNil(t, filterFn)
		require.Equal(t, function.PrefixInFunctionName, filterFn.Func.ObjName)
		require.Equal(t, []*plan.Expr{req.Filter}, req.BlockFilters)
		require.Equal(t, catalog.CPrimaryKeyColName, filterFn.Args[0].GetCol().Name)
		require.Equal(t, int32(5), filterFn.Args[0].GetCol().ColPos)
		prefixes := new(vector.Vector)
		require.NoError(t, prefixes.UnmarshalBinary(filterFn.Args[1].GetVec().Data))
		require.Equal(t, 2, prefixes.Length())
		packer := types.NewPacker()
		defer packer.Close()
		for row, centroidID := range []int64{2, 3} {
			packer.Reset()
			packer.EncodeInt64(4)
			packer.EncodeInt64(centroidID)
			require.Equal(t, packer.Bytes(), prefixes.GetBytesAt(row))
		}

		orderFn := req.IndexParam.OrderBy[0].Expr.GetF()
		require.NotNil(t, orderFn)
		require.Equal(t, metric.MetricTypeToDistFuncName[metric.Metric_L2sqDistance], orderFn.Func.ObjName)
		require.Equal(t, int32(3), orderFn.Args[0].GetCol().ColPos)
		require.Equal(t, types.ArrayToBytes([]float32{0, 0}), []byte(orderFn.Args[1].GetLit().GetVecVal()))

		bat := batch.NewWithSize(7) // version, centroid, pk, entry, include, cpkey, distance
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[3] = vector.NewVec(types.New(types.T_array_float32, 2, 0), mp)
		bat.Vecs[4] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[5] = vector.NewVec(types.T_varchar.ToType(), mp)
		bat.Vecs[6] = vector.NewVec(types.T_float64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(4), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(2), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], int64(7), false, mp))
		require.NoError(t, vector.AppendArray(bat.Vecs[3], []float32{1, 2}, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[4], int32(9), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[5], []byte("cpkey"), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[6], float64(5), false, mp))
		bat.SetRowCount(1)
		return executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
	}
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RelationScanner = scanner
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{
		OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}},
	}
	idx := &IvfflatSearchIndex[float32]{Version: 4, QuantMul: 1}
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)

	res, err := idx.scanEntries(sqlproc, idxcfg, vectorindex.IndexTableConfig{
		DbName:         "db1",
		EntriesTable:   "entries1",
		IncludeColumns: []string{"payload"},
	}, []float32{0, 0}, 4, []int64{2, 3}, []string{"payload"}, nil, 3)
	require.NoError(t, err)
	defer res.Close()
	require.Len(t, res.Batches, 1)
	require.Len(t, res.Batches[0].Vecs, 3)
	require.Equal(t, int64(7), vector.GetFixedAtNoTypeCheck[int64](res.Batches[0].Vecs[0], 0))
	require.Equal(t, float64(5), vector.GetFixedAtNoTypeCheck[float64](res.Batches[0].Vecs[1], 0))
	require.Equal(t, int32(9), vector.GetFixedAtNoTypeCheck[int32](res.Batches[0].Vecs[2], 0))
}

// TestScanEntriesOversizedLimitKeepsStorageTopK scans with a limit of the largest uint
// (an oversized itopk): storage receives a Top-K limit it accepts (at most the largest
// int) and returns the distance column.
func TestScanEntriesOversizedLimitKeepsStorageTopK(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	scanner := &scriptedRelationScanner{}
	scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
		require.NotNil(t, req.IndexParam)
		require.Equal(t, uint64(math.MaxInt), req.IndexParam.GetLimit().GetLit().GetU64Val())

		bat := batch.NewWithSize(7) // version, centroid, pk, entry, include, cpkey, distance
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[3] = vector.NewVec(types.New(types.T_array_float32, 2, 0), mp)
		bat.Vecs[4] = vector.NewVec(types.T_int32.ToType(), mp)
		bat.Vecs[5] = vector.NewVec(types.T_varchar.ToType(), mp)
		bat.Vecs[6] = vector.NewVec(types.T_float64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(4), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(2), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], int64(7), false, mp))
		require.NoError(t, vector.AppendArray(bat.Vecs[3], []float32{1, 2}, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[4], int32(9), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[5], []byte("cpkey"), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[6], float64(5), false, mp))
		bat.SetRowCount(1)
		return executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
	}
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RelationScanner = scanner
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{
		OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}},
	}
	idx := &IvfflatSearchIndex[float32]{Version: 4, QuantMul: 1}
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)

	res, err := idx.scanEntries(sqlproc, idxcfg, vectorindex.IndexTableConfig{
		DbName:         "db1",
		EntriesTable:   "entries1",
		IncludeColumns: []string{"payload"},
	}, []float32{0, 0}, 4, []int64{2, 3}, []string{"payload"}, nil, ^uint(0))
	require.NoError(t, err)
	defer res.Close()
	require.Len(t, res.Batches, 1)
	require.Equal(t, int64(7), vector.GetFixedAtNoTypeCheck[int64](res.Batches[0].Vecs[0], 0))
	require.Equal(t, float64(5), vector.GetFixedAtNoTypeCheck[float64](res.Batches[0].Vecs[1], 0))
}

func TestScanEntriesKeepsPostFilterTopKForResiduals(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	residual, err := ivfFuncExpr(proc.Ctx, "=", ivfInt64Expr(1), ivfInt64Expr(1))
	require.NoError(t, err)
	scanner := &scriptedRelationScanner{}
	scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
		require.True(t, req.PostFilterTopOnly)
		require.Nil(t, req.IndexParam.OrderBy[0].Expr)
		require.Equal(t, plan.OrderBySpec_DESC, req.IndexParam.OrderBy[0].Flag)
		require.NotNil(t, req.Filter)
		require.Len(t, req.BlockFilters, 1)
		require.Contains(t, req.Columns, catalog.CPrimaryKeyColName)

		bat := batch.NewWithSize(5)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[3] = vector.NewVec(types.New(types.T_array_float32, 2, 0), mp)
		bat.Vecs[4] = vector.NewVec(types.T_varchar.ToType(), mp)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(4), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(2), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], int64(7), false, mp))
		require.NoError(t, vector.AppendArray(bat.Vecs[3], []float32{1, 2}, false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[4], []byte("cpkey"), false, mp))
		bat.SetRowCount(1)
		return executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
	}
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RelationScanner = scanner
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{
		OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_DESC}},
	}
	idx := &IvfflatSearchIndex[float32]{QuantMul: 1}
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)

	res, err := idx.scanEntries(sqlproc, idxcfg, vectorindex.IndexTableConfig{
		DbName:       "db1",
		EntriesTable: "entries1",
	}, []float32{0, 0}, 4, []int64{2, 3}, nil, []*plan.Expr{residual}, 3)
	require.NoError(t, err)
	defer res.Close()
	require.Len(t, res.Batches, 1)
	require.Len(t, res.Batches[0].Vecs, 2)
	require.Equal(t, int64(7), vector.GetFixedAtNoTypeCheck[int64](res.Batches[0].Vecs[0], 0))
	require.Equal(t, float64(5), vector.GetFixedAtNoTypeCheck[float64](res.Batches[0].Vecs[1], 0))
}

func TestScanEntriesPrunesFilteredSearchToSelectedCentroids(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	residual, err := ivfFuncExpr(proc.Ctx, "=", ivfInt64Expr(1), ivfInt64Expr(1))
	require.NoError(t, err)
	scanner := &scriptedRelationScanner{}
	scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
		require.False(t, req.PostFilterTopOnly)
		require.True(t, req.FilterBeforeTopK)
		require.NotNil(t, req.IndexParam.OrderBy[0].Expr)
		require.Contains(t, req.Columns, catalog.CPrimaryKeyColName)
		require.Len(t, req.BlockFilters, 1)
		prefix := req.BlockFilters[0].GetF()
		require.NotNil(t, prefix)
		require.Equal(t, function.PrefixInFunctionName, prefix.Func.ObjName)
		require.Equal(t, catalog.CPrimaryKeyColName, prefix.Args[0].GetCol().Name)
		return executor.Result{Mp: mp}
	}
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RelationScanner = scanner
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{
		OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}},
	}
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)

	res, err := (&IvfflatSearchIndex[float32]{QuantMul: 1}).scanEntries(
		sqlproc,
		idxcfg,
		vectorindex.IndexTableConfig{DbName: "db", EntriesTable: "entries"},
		[]float32{0, 0},
		4,
		[]int64{2, 3},
		nil,
		[]*plan.Expr{residual},
		3,
	)
	require.NoError(t, err)
	res.Close()
}

func TestStorageTopKEligibility(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	sqlproc := sqlexec.NewSqlProcess(proc)
	centroids := []int64{1}
	require.True(t, canUseStorageTopK(sqlproc, centroids, nil, 1, true))
	require.False(t, canUseStorageTopK(nil, centroids, nil, 1, true))
	require.False(t, canUseStorageTopK(sqlproc, nil, nil, 1, true))
	require.False(t, canUseStorageTopK(sqlproc, centroids, []*plan.Expr{ivfInt64Expr(1)}, 1, true))
	require.False(t, canUseStorageTopK(sqlproc, centroids, nil, 0, true))
	require.False(t, canUseStorageTopK(sqlproc, centroids, nil, 1, false))
	require.True(t, canUseFilteredStorageTopK(sqlproc, centroids, []*plan.Expr{ivfInt64Expr(1)}, 1, true))
	require.False(t, canUseFilteredStorageTopK(nil, centroids, []*plan.Expr{ivfInt64Expr(1)}, 1, true))
	require.False(t, canUseFilteredStorageTopK(sqlproc, centroids, nil, 1, true))
	require.False(t, canUseFilteredStorageTopK(sqlproc, centroids, []*plan.Expr{ivfInt64Expr(1)}, 0, true))
	require.False(t, canUseFilteredStorageTopK(sqlproc, centroids, []*plan.Expr{ivfInt64Expr(1)}, 1, false))

	sqlproc.IvfHasMembershipFilter = true
	require.False(t, canUseStorageTopK(sqlproc, centroids, nil, 1, true))
	require.False(t, canUseFilteredStorageTopK(sqlproc, centroids, []*plan.Expr{ivfInt64Expr(1)}, 1, true))
	sqlproc.IvfMembershipFilter = []byte{1}
	require.True(t, canUseStorageTopK(sqlproc, centroids, nil, 1, true))
	sqlproc.IvfMembershipFilterRequired = true
	require.False(t, canUseStorageTopK(sqlproc, centroids, nil, 1, true),
		"required membership must be applied before bounded Top-K")
	sqlproc.IvfMembershipFilterRequired = false
	require.True(t, canUseStorageTopK(sqlproc, centroids, nil, 1, true),
		"optional membership retains the storage Top-K path")
	sqlproc.IvfHasMembershipFilter = false
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{DistRange: &plan.DistRange{
		LowerBoundType: plan.BoundType_INCLUSIVE,
		LowerBound:     ivfFloat64Expr(1),
	}}
	_, _, rangeSupported, err := (&IvfflatSearchIndex[float32]{QuantMul: 1}).storageDistanceRange(
		sqlproc.IndexReaderParam.DistRange)
	require.NoError(t, err)
	require.False(t, rangeSupported)
	require.False(t, canUseStorageTopK(sqlproc, centroids, nil, 1, rangeSupported))
	sqlproc.IndexReaderParam.DistRange = &plan.DistRange{
		LowerBoundType: plan.BoundType_UNBOUNDED,
		UpperBoundType: plan.BoundType_UNBOUNDED,
	}
	require.True(t, canUseStorageTopK(sqlproc, centroids, nil, 1, true))

	require.Equal(t, plan.OrderBySpec_ASC, ivfOrderFlag(nil))
	sqlproc.IndexReaderParam.OrderBy = []*plan.OrderBySpec{{Flag: plan.OrderBySpec_DESC}}
	require.Equal(t, plan.OrderBySpec_DESC, ivfOrderFlag(sqlproc.IndexReaderParam))
	require.False(t, canUseStorageTopK(sqlproc, centroids, nil, 1, true))
	require.False(t, canUseFilteredStorageTopK(sqlproc, centroids, []*plan.Expr{ivfInt64Expr(1)}, 1, true))
}

func TestStorageDistanceRangeAdmission(t *testing.T) {
	upperOnly := &plan.DistRange{
		LowerBoundType: plan.BoundType_UNBOUNDED,
		UpperBoundType: plan.BoundType_INCLUSIVE,
		UpperBound:     ivfFloat64Expr(2),
	}

	identity := &IvfflatSearchIndex[float32]{QuantMul: 1}
	converted, empty, supported, err := identity.storageDistanceRange(upperOnly)
	require.NoError(t, err)
	require.False(t, empty)
	require.True(t, supported)
	require.NotSame(t, upperOnly, converted)
	require.Equal(t, float64(2), converted.UpperBound.GetLit().GetDval())

	lowerBounded := &plan.DistRange{
		LowerBoundType: plan.BoundType_EXCLUSIVE,
		LowerBound:     ivfFloat64Expr(1),
		UpperBoundType: plan.BoundType_UNBOUNDED,
	}
	converted, empty, supported, err = identity.storageDistanceRange(lowerBounded)
	require.NoError(t, err)
	require.False(t, empty)
	require.False(t, supported)
	require.Nil(t, converted)

	quantized := &IvfflatSearchIndex[float32]{QuantMul: 3}
	converted, empty, supported, err = quantized.storageDistanceRange(upperOnly)
	require.NoError(t, err)
	require.False(t, empty)
	require.False(t, supported)
	require.Nil(t, converted)

	converted, empty, supported, err = quantized.storageDistanceRange(&plan.DistRange{})
	require.NoError(t, err)
	require.False(t, empty)
	require.True(t, supported)
	require.NotNil(t, converted)

	nullBound := ivfFloat64Expr(0)
	nullBound.GetLit().Isnull = true
	_, empty, supported, err = identity.storageDistanceRange(&plan.DistRange{
		LowerBoundType: plan.BoundType_UNBOUNDED,
		UpperBoundType: plan.BoundType_INCLUSIVE,
		UpperBound:     nullBound,
	})
	require.NoError(t, err)
	require.True(t, empty)
	require.True(t, supported)

	_, empty, supported, err = identity.storageDistanceRange(&plan.DistRange{
		LowerBoundType: plan.BoundType_UNBOUNDED,
		UpperBoundType: plan.BoundType_INCLUSIVE,
		UpperBound:     ivfFloat64Expr(math.NaN()),
	})
	require.NoError(t, err)
	require.True(t, empty)
	require.True(t, supported)
}

func TestStorageTopKEligibilityMatchesVectorTopNDirection(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	entries := vector.NewVec(types.New(types.T_array_float32, 1, 0), mp)
	defer entries.Free(mp)
	for _, entry := range [][]float32{{1}, {10}} {
		require.NoError(t, vector.AppendArray(entries, entry, false, mp))
	}

	storageTop := &objectio.IndexReaderTopOp{
		Typ:        types.T_array_float32,
		MetricType: metric.Metric_L2sqDistance,
		NumVec:     types.ArrayToBytes([]float32{0}),
		Limit:      1,
		Desc:       true,
	}
	rows, distances, err := objectio.TopNVector(context.Background(), nil, entries, storageTop)
	require.NoError(t, err)
	require.Equal(t, []int64{0}, rows)
	require.Equal(t, []float64{1}, distances)

	proc := testutil.NewProcessWithMPool(t, "", mp)
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{
		OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_DESC}},
	}
	require.False(t, canUseStorageTopK(sqlproc, []int64{1}, nil, 1, true),
		"descending requests must use local Top-K until storage implements descending vector selection")
}

func TestScanEntriesPushesDistanceRangeToStorageTopK(t *testing.T) {
	for _, tc := range []struct {
		name          string
		upper         float64
		wantIDs       []int64
		wantDistances []float64
		malformed     bool
	}{
		{name: "all", upper: 3, wantIDs: []int64{7, 8}, wantDistances: []float64{1, 6.25}},
		{name: "none", upper: 0},
		{name: "partial", upper: 2.49999999, wantIDs: []int64{7}, wantDistances: []float64{1}},
		{name: "empty_scalar", upper: 3, malformed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			scanner := &scriptedRelationScanner{}
			scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
				require.False(t, req.PostFilterTopOnly)
				require.Equal(t, metric.DistFn_L2Distance, req.IndexParam.OrigFuncName)
				require.Equal(t, tc.upper, req.IndexParam.DistRange.UpperBound.GetLit().GetDval())
				require.Equal(t, []byte{1}, req.FilterHint.MembershipFilterBytes)
				bat := batch.NewWithSize(len(req.Columns) + 1)
				for pos := 0; pos < 3; pos++ {
					bat.Vecs[pos] = vector.NewVec(types.T_int64.ToType(), mp)
				}
				bat.Vecs[3] = vector.NewVec(types.New(types.T_array_float32, 1, 0), mp)
				bat.Vecs[4] = vector.NewVec(types.T_varchar.ToType(), mp)
				bat.Vecs[5] = vector.NewVec(types.T_varchar.ToType(), mp)
				bat.Vecs[6] = vector.NewVec(types.T_float64.ToType(), mp)
				for row, distance := range []float64{1, 6.25} {
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(1), false, mp))
					require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(2), false, mp))
					if !tc.malformed {
						require.NoError(t, vector.AppendFixed(bat.Vecs[2], int64(7+row), false, mp))
					}
					require.NoError(t, vector.AppendBytes(bat.Vecs[4], []byte(fmt.Sprintf("payload-%d", row)), row == 0, mp))
					require.NoError(t, vector.AppendBytes(bat.Vecs[5], []byte("cpkey"), false, mp))
					require.NoError(t, vector.AppendFixed(bat.Vecs[6], distance, false, mp))
				}
				bat.SetRowCount(2)
				return executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
			}
			sqlproc := sqlexec.NewSqlProcess(proc)
			sqlproc.RelationScanner = scanner
			sqlproc.IvfHasMembershipFilter = true
			sqlproc.IvfMembershipFilter = []byte{1}
			sqlproc.IndexReaderParam = &plan.IndexReaderParam{DistRange: &plan.DistRange{
				LowerBoundType: plan.BoundType_UNBOUNDED, UpperBoundType: plan.BoundType_INCLUSIVE,
				UpperBound: ivfFloat64Expr(tc.upper),
			}}
			idxcfg := vectorindex.IndexConfig{}
			idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
			idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
			res, err := (&IvfflatSearchIndex[float32]{QuantMul: 1}).scanEntries(sqlproc, idxcfg, vectorindex.IndexTableConfig{
				DbName: "db", EntriesTable: "entries", PKeyType: int32(types.T_int64), OrigFuncName: metric.DistFn_L2Distance, IncludeColumns: []string{"payload"},
			}, []float32{0}, 1, []int64{2}, []string{"payload"}, nil, 2)
			if tc.malformed {
				require.ErrorContains(t, err, "storage Top-K column 2 has 0 rows, expected 2")
				return
			}
			require.NoError(t, err)
			defer res.Close()
			var ids []int64
			var distances []float64
			for _, bat := range res.Batches {
				require.Equal(t, len(tc.wantIDs), bat.RowCount())
				ids = append(ids, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0])...)
				distances = append(distances, vector.MustFixedColWithTypeCheck[float64](bat.Vecs[1])...)
				for row, id := range vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]) {
					require.Equal(t, id == 7, bat.Vecs[2].IsNull(uint64(row)))
					if id == 8 {
						require.Equal(t, "payload-1", bat.Vecs[2].GetStringAt(row))
					}
				}
			}
			require.Equal(t, tc.wantIDs, ids)
			require.Equal(t, tc.wantDistances, distances)
		})
	}
}

func TestScanEntriesFallsBackForUnsafeDistanceRanges(t *testing.T) {
	makeRange := func(lower, excl bool, bound float64) *plan.DistRange {
		r := &plan.DistRange{}
		bt := plan.BoundType_INCLUSIVE
		if excl {
			bt = plan.BoundType_EXCLUSIVE
		}
		if lower {
			r.LowerBoundType = bt
			r.LowerBound = ivfFloat64Expr(bound)
		} else {
			r.UpperBoundType = bt
			r.UpperBound = ivfFloat64Expr(bound)
		}
		return r
	}
	// exposedL2 is the entry's distance in the float32 domain the post-filter compares in:
	// float32(sqrt(rawSquared / QuantMul^2)), QuantMul=255.
	exposedL2 := func(raw int) float64 { return float64(float32(math.Sqrt(float64(raw) / (255.0 * 255.0)))) }

	for _, test := range []struct {
		name      string
		lower     bool
		excl      bool
		raw       int
		entry     []int8
		bound     float64
		wantDist  float64
		wantEmpty bool
	}{
		{
			// #29040 blocker: exclusive upper bound one f64 ULP ABOVE the entry's exposed distance.
			// `exposed < bound` is true, so the row must be KEPT. The previous code rounded the bound
			// into float32 -- which rounds back DOWN to the exposed distance -- making `exposed < exposed`
			// false and dropping the row (rowCount 0 instead of 1). Keeping the raw f64 bound fixes it.
			name: "exclusive upper one ULP above exposed keeps row", entry: []int8{7, 2, 2}, raw: 57, excl: true,
			bound: math.Nextafter(exposedL2(57), math.Inf(1)), wantDist: 57,
		},
		{
			// upper bound sqrt(57)/255 (raw f64). The entry's exposed distance is
			// float32(sqrt(57/255^2)) = 0.029607193544507027, just BELOW the bound
			// 0.029607193863806863, so `<= bound` keeps it -- matching the scalar l2_distance for the
			// dequantized vector. The post-filter compares the f32 distance against the RAW f64 bound;
			// it must NOT round the bound (#29040).
			name: "quantized upper rounding boundary", entry: []int8{7, 2, 2}, raw: 57,
			bound: math.Sqrt(57.0 / (255.0 * 255.0)), wantDist: 57,
		},
		{
			// lower bound sqrt(11)/255 (raw f64). The entry's exposed distance
			// float32(sqrt(11/255^2)) = 0.013006371445953846 is just BELOW that bound
			// (0.01300637172688392), so `>= bound` is FALSE and the row is dropped -- exactly what the
			// scalar l2_distance predicate does for the dequantized vector. The previous bound-rounding
			// wrongly rounded the bound down to the entry and kept the row, diverging from the scalar
			// (#29040).
			name: "quantized lower rounding boundary", lower: true, entry: []int8{3, 1, 1}, raw: 11,
			bound: math.Sqrt(11.0 / (255.0 * 255.0)), wantEmpty: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
			scanner := &scriptedRelationScanner{}
			scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
				require.True(t, req.PostFilterTopOnly)
				require.Nil(t, req.IndexParam.DistRange)
				require.Len(t, req.BlockFilters, 1)

				bat := batch.NewWithSize(5)
				bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
				bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
				bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
				bat.Vecs[3] = vector.NewVec(types.New(types.T_array_int8, 3, 0), mp)
				bat.Vecs[4] = vector.NewVec(types.T_varchar.ToType(), mp)
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(1), false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(2), false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[2], int64(test.raw), false, mp))
				require.NoError(t, vector.AppendArray(bat.Vecs[3], test.entry, false, mp))
				require.NoError(t, vector.AppendBytes(bat.Vecs[4], []byte("cpkey"), false, mp))
				bat.SetRowCount(1)
				return executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
			}

			sqlproc := sqlexec.NewSqlProcess(proc)
			sqlproc.RelationScanner = scanner
			sqlproc.IndexReaderParam = &plan.IndexReaderParam{
				DistRange: makeRange(test.lower, test.excl, test.bound),
			}
			idxcfg := vectorindex.IndexConfig{}
			idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
			idxcfg.Ivfflat.VectorType = int32(types.T_array_int8)
			idx := &IvfflatSearchIndex[float32]{QuantMul: 255}
			res, err := idx.scanEntries(sqlproc, idxcfg, vectorindex.IndexTableConfig{
				DbName: "db", EntriesTable: "entries", PKeyType: int32(types.T_int64),
				OrigFuncName: metric.DistFn_L2Distance,
			}, []float32{0, 0, 0}, 1, []int64{2}, nil, nil, 1)
			require.NoError(t, err)
			defer res.Close()
			require.Len(t, res.Batches, 1)
			if test.wantEmpty {
				require.Zero(t, res.Batches[0].RowCount(),
					"exposed f32 distance below the raw f64 lower bound must be dropped, matching the scalar predicate")
				return
			}
			require.Equal(t, []int64{int64(test.raw)},
				vector.MustFixedColWithTypeCheck[int64](res.Batches[0].Vecs[0]))
			require.Equal(t, []float64{test.wantDist},
				vector.MustFixedColWithTypeCheck[float64](res.Batches[0].Vecs[1]))
		})
	}
}

func TestScanEntriesFallsBackBeforeL2LowerBoundTopK(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	scanner := &scriptedRelationScanner{}
	scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
		require.True(t, req.PostFilterTopOnly)
		require.Nil(t, req.IndexParam.DistRange)

		bat := batch.NewWithSize(5)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[3] = vector.NewVec(types.New(types.T_array_float32, 1, 0), mp)
		bat.Vecs[4] = vector.NewVec(types.T_varchar.ToType(), mp)
		for row, value := range []float32{1, 2} {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(1), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(2), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[2], int64(row+1), false, mp))
			require.NoError(t, vector.AppendArray(bat.Vecs[3], []float32{value}, false, mp))
			require.NoError(t, vector.AppendBytes(bat.Vecs[4], []byte("cpkey"), false, mp))
		}
		bat.SetRowCount(2)
		return executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
	}

	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RelationScanner = scanner
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{DistRange: &plan.DistRange{
		LowerBoundType: plan.BoundType_EXCLUSIVE,
		LowerBound:     ivfFloat64Expr(1),
		UpperBoundType: plan.BoundType_UNBOUNDED,
	}}
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
	res, err := (&IvfflatSearchIndex[float32]{QuantMul: 1}).scanEntries(
		sqlproc, idxcfg, vectorindex.IndexTableConfig{
			DbName: "db", EntriesTable: "entries", PKeyType: int32(types.T_int64),
			OrigFuncName: metric.DistFn_L2Distance,
		}, []float32{0}, 1, []int64{2}, nil, nil, 1)
	require.NoError(t, err)
	defer res.Close()
	require.Len(t, res.Batches, 1)
	require.Equal(t, []int64{2}, vector.MustFixedColWithTypeCheck[int64](res.Batches[0].Vecs[0]))
	require.Equal(t, []float64{4}, vector.MustFixedColWithTypeCheck[float64](res.Batches[0].Vecs[1]))
}

func TestScanEntriesFailsClosedAtTopKBoundaries(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	baseConfig := func() vectorindex.IndexConfig {
		cfg := vectorindex.IndexConfig{}
		cfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
		cfg.Ivfflat.VectorType = int32(types.T_array_float32)
		return cfg
	}
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", EntriesTable: "entries", PKeyType: int32(types.T_int64)}
	query := []float32{0, 0}

	t.Run("malformed membership", func(t *testing.T) {
		testutil.AssertInvalidRuntimeKeys(t, []byte("not-a-vector"))
	})

	t.Run("unknown storage metric", func(t *testing.T) {
		cfg := baseConfig()
		cfg.Ivfflat.Metric = math.MaxUint16
		sqlproc := sqlexec.NewSqlProcess(proc)
		_, err := (&IvfflatSearchIndex[float32]{}).scanEntries(
			sqlproc, cfg, tblcfg, query, 1, []int64{2}, nil, nil, 1)
		require.Error(t, err)
	})

	t.Run("storage omits distance", func(t *testing.T) {
		scanner := &scriptedRelationScanner{run: func(req sqlexec.RelationScanRequest) executor.Result {
			bat := batch.NewWithSize(len(req.Columns))
			for i := range bat.Vecs {
				bat.Vecs[i] = vector.NewVec(types.T_int64.ToType(), mp)
				require.NoError(t, vector.AppendFixed(bat.Vecs[i], int64(0), false, mp))
			}
			bat.SetRowCount(1)
			return executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
		}}
		sqlproc := sqlexec.NewSqlProcess(proc)
		sqlproc.RelationScanner = scanner
		_, err := (&IvfflatSearchIndex[float32]{}).scanEntries(
			sqlproc, baseConfig(), tblcfg, query, 1, []int64{2}, nil, nil, 1)
		require.ErrorContains(t, err, "storage Top-K returned")
	})

	t.Run("local distance evaluation fails", func(t *testing.T) {
		residual, err := ivfFuncExpr(proc.Ctx, "=", ivfInt64Expr(1), ivfInt64Expr(1))
		require.NoError(t, err)
		scanner := &scriptedRelationScanner{run: func(sqlexec.RelationScanRequest) executor.Result {
			bat := batch.NewWithSize(5)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
			bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
			bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
			bat.Vecs[3] = vector.NewVec(types.New(types.T_array_float32, 2, 0), mp)
			bat.Vecs[4] = vector.NewVec(types.T_varchar.ToType(), mp)
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(1), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(2), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[2], int64(3), false, mp))
			require.NoError(t, vector.AppendArray(bat.Vecs[3], []float32{1, 2}, false, mp))
			require.NoError(t, vector.AppendBytes(bat.Vecs[4], []byte("cpkey"), false, mp))
			bat.SetRowCount(1)
			return executor.Result{Batches: []*batch.Batch{bat}, Mp: mp}
		}}
		cfg := baseConfig()
		cfg.Ivfflat.Metric = math.MaxUint16
		sqlproc := sqlexec.NewSqlProcess(proc)
		sqlproc.RelationScanner = scanner
		_, err = (&IvfflatSearchIndex[float32]{}).scanEntries(
			sqlproc, cfg, tblcfg, query, 1, []int64{2}, nil, []*plan.Expr{residual}, 1)
		require.Error(t, err)
	})

	_, err := ivfCentroidPrefixFilter(proc.Ctx, mp, 1, nil, 4)
	require.ErrorContains(t, err, "requires at least one centroid")
}

func TestRuntimeMembershipLowersToTypedSourcePkPredicate(t *testing.T) {
	mp := mpool.MustNewZero()
	keys := vector.NewVec(types.T_int32.ToType(), mp)
	defer keys.Free(mp)
	require.NoError(t, vector.AppendFixedList(keys, []int32{3, 4}, nil, mp))
	data, err := keys.MarshalBinary()
	require.NoError(t, err)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)

	expr, err := ivfRuntimeMembershipExpr(proc.Ctx, testutil.RuntimeKeyPayload(t, data),
		ivfColExpr(2, plan.Type{Id: int32(types.T_int32)}))

	require.NoError(t, err)
	require.Equal(t, function.InFunctionName, expr.GetF().Func.ObjName)
	require.Equal(t, int32(2), expr.GetF().Args[0].GetCol().ColPos)
	require.Equal(t, int32(2), expr.GetF().Args[1].GetVec().Len)
	require.Equal(t, data, expr.GetF().Args[1].GetVec().Data)
	_, err = ivfRuntimeMembershipExpr(proc.Ctx, nil, nil)
	require.ErrorContains(t, err, "runtime membership filter is empty")
	testutil.AssertInvalidRuntimeKeys(t, []byte("not-a-vector"))

	bitKeys := vector.NewVec(types.New(types.T_bit, 64, 0), mp)
	defer bitKeys.Free(mp)
	require.NoError(t, vector.AppendFixedList(bitKeys, []uint64{uint64(1) << 63, ^uint64(0)}, nil, mp))
	bitData, err := bitKeys.MarshalBinary()
	require.NoError(t, err)
	bitExpr, err := ivfRuntimeMembershipExpr(proc.Ctx, testutil.RuntimeKeyPayload(t, bitData),
		ivfColExpr(2, plan.Type{Id: int32(types.T_bit)}))
	require.NoError(t, err)
	require.Equal(t, function.InFunctionName, bitExpr.GetF().Func.ObjName)
	require.Equal(t, int32(types.T_bit), bitExpr.GetF().Args[0].Typ.Id)
	require.Equal(t, int32(types.T_bit), bitExpr.GetF().Args[1].Typ.Id)
	require.Equal(t, 2, int(bitExpr.GetF().Args[1].GetVec().Len))
	require.Equal(t, bitData, bitExpr.GetF().Args[1].GetVec().Data)
}

func TestPlanReaderSortsAndBoundsCandidates(t *testing.T) {
	r := &planReader{
		spec:         &plan.IndexSearchScan{},
		req:          searchplugin.Request{CandidateBudget: 2},
		keys:         []any{int64(3), int64(1), int64(2)},
		distances:    []float64{3, 1, 2},
		includeData:  map[string][]any{"payload": {int32(30), int32(10), int32(20)}},
		includeNulls: map[string][]bool{"payload": {false, false, false}},
	}
	r.sortAndLimit(2)
	require.Equal(t, []any{int64(1), int64(2)}, r.keys)
	require.Equal(t, []float64{1, 2}, r.distances)
	require.Equal(t, []any{int32(10), int32(20)}, r.includeData["payload"])
}

func TestPlanReaderSortAndLimitHandlesMaxUint64(t *testing.T) {
	r := &planReader{
		spec:         &plan.IndexSearchScan{},
		keys:         []any{int64(1)},
		distances:    []float64{1},
		includeData:  map[string][]any{},
		includeNulls: map[string][]bool{},
	}
	require.NotPanics(t, func() { r.sortAndLimit(math.MaxUint64) })
	require.Equal(t, []any{int64(1)}, r.keys)
}

func TestAdvancePlanCursorExpandsDisjointCentroidWindows(t *testing.T) {
	cursor := &vectorindex.IvfSearchCursor{
		RankedCentroidIDs:  []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
		Round:              1,
		NextBucketOffset:   0,
		CurrentBucketCount: 2,
	}
	advancePlanCursor(cursor, 4)
	require.Equal(t, uint(2), cursor.NextBucketOffset)
	require.Equal(t, uint(4), cursor.CurrentBucketCount)
	require.False(t, cursor.Exhausted)

	cursor.Round++
	advancePlanCursor(cursor, 8)
	require.Equal(t, uint(6), cursor.NextBucketOffset)
	require.Equal(t, uint(4), cursor.CurrentBucketCount)

	cursor.Round++
	advancePlanCursor(cursor, 8)
	require.True(t, cursor.Exhausted)
	require.Equal(t, uint(10), cursor.NextBucketOffset)
}

func TestCompactRelationTopBoundsRowsWithClearedEntryVector(t *testing.T) {
	mp := mpool.MustNewZero()
	makeBatch := func(pk int64, dist float64) *batch.Batch {
		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
		bat.Vecs[1] = vector.NewVec(types.New(types.T_array_float32, 2, 0), mp) // consumed entry slot
		bat.Vecs[2] = vector.NewVec(types.T_float64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], pk, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], dist, false, mp))
		bat.SetRowCount(1)
		return bat
	}
	res := executor.Result{Mp: mp, Batches: []*batch.Batch{
		makeBatch(1, 3), makeBatch(2, 1), makeBatch(3, 2),
	}}
	require.NoError(t, compactRelationTop(&res, 2, false))
	defer res.Close()
	require.Len(t, res.Batches, 1)
	require.Equal(t, 2, res.Batches[0].RowCount())
	require.Equal(t, []int64{2, 3}, vector.MustFixedColWithTypeCheck[int64](res.Batches[0].Vecs[0]))
	require.Zero(t, res.Batches[0].Vecs[1].Length())
	require.Equal(t, []float64{1, 2}, vector.MustFixedColWithTypeCheck[float64](res.Batches[0].Vecs[2]))

	desc := executor.Result{Mp: mp, Batches: []*batch.Batch{
		makeBatch(1, 3), makeBatch(2, 1), makeBatch(3, 2),
	}}
	require.NoError(t, compactRelationTop(&desc, 2, true))
	defer desc.Close()
	require.Equal(t, []int64{1, 3}, vector.MustFixedColWithTypeCheck[int64](desc.Batches[0].Vecs[0]))
	require.Equal(t, []float64{3, 2}, vector.MustFixedColWithTypeCheck[float64](desc.Batches[0].Vecs[2]))
}

func TestDistanceRangeFiltersBeforeTopInSourceUnits(t *testing.T) {
	mp := mpool.MustNewZero()
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_float64.ToType(), mp)
	for row, rawDistance := range []float64{1, 4, 9, 16} {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(row+1), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], rawDistance, false, mp))
	}
	bat.SetRowCount(4)
	res := executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
	defer res.Close()
	idx := &IvfflatSearchIndex[float32]{QuantMul: 1}
	floatLiteral := func(value float64) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_float64)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_Dval{Dval: value},
			}},
		}
	}
	distRange := &plan.DistRange{
		LowerBoundType: plan.BoundType_EXCLUSIVE,
		LowerBound:     floatLiteral(1),
		UpperBoundType: plan.BoundType_INCLUSIVE,
		UpperBound:     floatLiteral(3),
	}

	require.NoError(t, idx.filterEntryDistanceRange(
		&res, distRange, metric.DistFn_L2Distance, metric.Metric_L2sqDistance, nil, mp))
	require.NoError(t, compactRelationTop(&res, 2, false))

	require.Equal(t, []int64{2, 3}, vector.MustFixedColWithTypeCheck[int64](res.Batches[0].Vecs[0]))
	require.Equal(t, []float64{4, 9}, vector.MustFixedColWithTypeCheck[float64](res.Batches[0].Vecs[1]))
	require.False(t, vectorDistanceInRange(math.NaN(), distRange, 1, true, 3, true))
	require.False(t, vectorDistanceInRange(2, distRange, math.NaN(), true, 3, true))
}

func TestFilterRelationBatchAppliesResidualBeforeTop(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
	for _, value := range []string{"clustering_start", "version"} {
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(value), false, mp))
	}
	for _, value := range []string{"timestamp", "17"} {
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(value), false, mp))
	}
	bat.SetRowCount(2)
	filter, err := ivfFuncExpr(proc.Ctx, "=",
		ivfColExpr(0, plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}),
		ivfStringExpr("version"))
	require.NoError(t, err)
	executor, err := colexec.NewExpressionExecutor(proc, filter)
	require.NoError(t, err)
	defer executor.Free()
	require.NoError(t, filterRelationBatch(proc, executor, bat, relationKeep(t, proc)))
	defer bat.Clean(mp)
	require.Equal(t, 1, bat.RowCount())
	require.Equal(t, "version", bat.Vecs[0].GetStringAt(0))
	require.Equal(t, "17", bat.Vecs[1].GetStringAt(0))
}

func TestRelationFilterAndTopHelpersCoverEmptyAndDescendingCases(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	filter, err := ivfFuncExpr(proc.Ctx, "=",
		ivfColExpr(0, plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}),
		ivfStringExpr("keep"))
	require.NoError(t, err)
	executor, err := colexec.NewExpressionExecutor(proc, filter)
	require.NoError(t, err)
	defer executor.Free()
	makeBatch := func(values ...string) *batch.Batch {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
		for _, value := range values {
			require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(value), false, mp))
		}
		bat.SetRowCount(len(values))
		return bat
	}
	all := makeBatch("keep", "keep")
	require.NoError(t, filterRelationBatch(proc, executor, all, relationKeep(t, proc)))
	require.Equal(t, 2, all.RowCount())
	all.Clean(mp)
	none := makeBatch("drop")
	require.NoError(t, filterRelationBatch(proc, executor, none, relationKeep(t, proc)))
	require.Zero(t, none.RowCount())
	none.Clean(mp)

	_, ok := relationVectorTopLimit(nil, false)
	require.False(t, ok)
	_, ok = relationVectorTopLimit(&plan.IndexReaderParam{Limit: ivfUint64Expr(0), OrderBy: []*plan.OrderBySpec{{}}}, true)
	require.False(t, ok)
	require.NoError(t, compactRelationTop(nil, 1, true))
}

func TestRelationSearchBoundaryBranches(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	floatLiteral := func(value float64) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_float64)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_Dval{Dval: value},
			}},
		}
	}

	_, typ, err := (&IvfflatSearchIndex[float64]{}).entryQueryBytes(vectorindex.IndexConfig{}, []float64{1, 2})
	require.NoError(t, err)
	require.Equal(t, int32(types.T_array_float64), typ.Id)

	emptyKeys := vector.NewVec(types.T_int64.ToType(), mp)
	emptyKeyData, err := emptyKeys.MarshalBinary()
	require.NoError(t, err)
	emptyKeys.Free(mp)
	_, err = ivfRuntimeMembershipExpr(proc.Ctx, testutil.RuntimeKeyPayload(t, emptyKeyData),
		ivfColExpr(0, plan.Type{Id: int32(types.T_int64)}))
	require.ErrorContains(t, err, "runtime membership filter is empty")

	_, hasBound, _, err := vectorDistanceBound(plan.BoundType_UNBOUNDED, nil)
	require.NoError(t, err)
	require.False(t, hasBound)
	_, _, _, err = vectorDistanceBound(plan.BoundType_INCLUSIVE, nil)
	require.ErrorContains(t, err, "did not fold to a numeric literal")
	_, _, _, err = vectorDistanceBound(plan.BoundType(99), nil)
	require.ErrorContains(t, err, "invalid IVF distance bound type")

	rangeExclusive := &plan.DistRange{
		LowerBoundType: plan.BoundType_EXCLUSIVE,
		LowerBound:     floatLiteral(1),
		UpperBoundType: plan.BoundType_EXCLUSIVE,
		UpperBound:     floatLiteral(3),
	}
	require.False(t, vectorDistanceInRange(1, rangeExclusive, 1, true, 3, true))
	require.False(t, vectorDistanceInRange(3, rangeExclusive, 1, true, 3, true))
	require.True(t, vectorDistanceInRange(2, rangeExclusive, 1, true, 3, true))

	newResult := func(values ...float64) executor.Result {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_float64.ToType(), mp)
		for _, value := range values {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], value, false, mp))
		}
		bat.SetRowCount(len(values))
		return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
	}
	idx := &IvfflatSearchIndex[float32]{QuantMul: 1}
	require.NoError(t, idx.filterEntryDistanceRange(nil, rangeExclusive, metric.DistFn_L2sqDistance, metric.Metric_L2sqDistance, nil, mp))
	unbounded := &plan.DistRange{LowerBoundType: plan.BoundType_UNBOUNDED, UpperBoundType: plan.BoundType_UNBOUNDED}
	all := newResult(1, 2)
	require.NoError(t, idx.filterEntryDistanceRange(&all, unbounded, metric.DistFn_L2sqDistance, metric.Metric_L2sqDistance, nil, mp))
	require.Equal(t, 2, all.Batches[0].RowCount())
	all.Close()
	all = newResult(1, 2)
	noneRange := &plan.DistRange{LowerBoundType: plan.BoundType_INCLUSIVE, LowerBound: floatLiteral(3), UpperBoundType: plan.BoundType_UNBOUNDED}
	require.NoError(t, idx.filterEntryDistanceRange(&all, noneRange, metric.DistFn_L2sqDistance, metric.Metric_L2sqDistance, nil, mp))
	require.Zero(t, all.Batches[0].RowCount())
	all.Close()

	emptyResult := executor.Result{Mp: mp, Batches: []*batch.Batch{batch.NewWithSize(0)}}
	require.NoError(t, appendEntryDistances(nil, &emptyResult, nil, plan.Type{}, ""))
	emptyResult.Close()
	bat := batch.NewWithSize(4)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
	bat.Vecs[3] = vector.NewVec(types.New(types.T_array_float32, 2, 0), mp)
	require.NoError(t, vector.AppendArray(bat.Vecs[3], []float32{1, 2}, false, mp))
	bat.SetRowCount(1)
	badFunctionResult := executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
	require.Error(t, appendEntryDistances(sqlexec.NewSqlProcess(proc), &badFunctionResult,
		types.ArrayToBytes([]float32{0, 0}), plan.Type{Id: int32(types.T_array_float32), Width: 2}, "not_a_distance"))
	badFunctionResult.Close()
}

func TestPlanReaderReadStreamsAndCloses(t *testing.T) {
	mp := mpool.MustNewZero()
	r := &planReader{
		initialized:  true,
		keys:         []any{int64(7), int64(9)},
		distances:    []float64{0.25, 0.5},
		includeData:  map[string][]any{"payload": {int32(70), int32(90)}},
		includeNulls: map[string][]bool{"payload": {false, true}},
	}
	out := batch.NewWithSize(3)
	out.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	out.Vecs[1] = vector.NewVec(types.T_float64.ToType(), mp)
	out.Vecs[2] = vector.NewVec(types.T_int32.ToType(), mp)
	defer out.Clean(mp)

	attrs := []string{"pkid", "score", catalog.SystemSI_IVFFLAT_IncludeColPrefix + "payload"}
	end, err := r.Read(context.Background(), attrs, nil, mp, out)
	require.NoError(t, err)
	require.False(t, end)
	require.Equal(t, []int64{7, 9}, vector.MustFixedColWithTypeCheck[int64](out.Vecs[0]))
	require.Equal(t, []float64{0.25, 0.5}, vector.MustFixedColWithTypeCheck[float64](out.Vecs[1]))
	require.Equal(t, int32(70), vector.GetFixedAtNoTypeCheck[int32](out.Vecs[2], 0))
	require.True(t, out.Vecs[2].IsNull(1))

	end, err = r.Read(context.Background(), attrs, nil, mp, out)
	require.NoError(t, err)
	require.True(t, end)
	require.NoError(t, r.Close())
	require.NoError(t, r.Close())
	end, err = r.Read(context.Background(), attrs, nil, mp, out)
	require.NoError(t, err)
	require.True(t, end)
}

func TestPlanReaderReadRejectsCancelledAndInvalidOutput(t *testing.T) {
	mp := mpool.MustNewZero()
	newReader := func() *planReader {
		return &planReader{
			initialized:  true,
			keys:         []any{int64(7)},
			distances:    []float64{0.25},
			includeData:  map[string][]any{},
			includeNulls: map[string][]bool{},
		}
	}
	newOutput := func(typ types.Type) *batch.Batch {
		out := batch.NewWithSize(1)
		out.Vecs[0] = vector.NewVec(typ, mp)
		return out
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out := newOutput(types.T_int64.ToType())
	_, err := newReader().Read(ctx, []string{"pkid"}, nil, mp, out)
	require.ErrorIs(t, err, context.Canceled)
	out.Clean(mp)

	out = newOutput(types.T_int32.ToType())
	_, err = newReader().Read(context.Background(), []string{catalog.SystemSI_IVFFLAT_IncludeColPrefix + "missing"}, nil, mp, out)
	require.ErrorContains(t, err, "include output \"missing\" is not aligned")
	out.Clean(mp)

	out = newOutput(types.T_int32.ToType())
	_, err = newReader().Read(context.Background(), []string{"unexpected"}, nil, mp, out)
	require.ErrorContains(t, err, "unknown ivfflat vector scan output \"unexpected\"")
	out.Clean(mp)
}

func TestPlanReaderPureHelpersCoverDecodedQueriesAndScanBatches(t *testing.T) {
	r := &planReader{
		spec: &plan.IndexSearchScan{HiddenTables: []*plan.IndexHiddenTableRef{{
			Role:   "entries",
			Object: &plan.ObjectRef{ObjName: "entries_hidden"},
		}}},
	}
	require.Equal(t, "entries_hidden", r.hiddenTable("entries"))
	require.Empty(t, r.hiddenTable("missing"))

	r.req.QueryType = plan.Type{Id: int32(types.T_array_float32)}
	r.req.QueryPayload = types.ArrayToBytes([]float32{1, 2})
	query32, err := r.queryFloat32()
	require.NoError(t, err)
	require.Equal(t, []float32{1, 2}, query32)

	r.req.QueryType = plan.Type{Id: int32(types.T_array_float64)}
	r.req.QueryPayload = types.ArrayToBytes([]float64{1.5, 2.5})
	query32, err = r.queryFloat32()
	require.NoError(t, err)
	require.Equal(t, []float32{1.5, 2.5}, query32)
	query64, err := r.queryFloat64()
	require.NoError(t, err)
	require.Equal(t, []float64{1.5, 2.5}, query64)

	r.req.QueryType = plan.Type{Id: int32(types.T_int64)}
	_, err = r.queryFloat32()
	require.ErrorContains(t, err, "unsupported IVF query type")
	_, err = r.queryFloat64()
	require.ErrorContains(t, err, "f64 IVF centroids require a VECF64 query")

	for _, test := range []struct {
		typ  types.T
		data []byte
	}{
		{types.T_array_bf16, types.ArrayToBytes(types.Float32ToBF16Slice([]float32{1, 2}))},
		{types.T_array_float16, types.ArrayToBytes(types.Float32ToFloat16Slice([]float32{1, 2}))},
		{types.T_array_int8, types.ArrayToBytes([]int8{1, 2})},
		{types.T_array_uint8, types.ArrayToBytes([]uint8{1, 2})},
	} {
		r.req.QueryType = plan.Type{Id: int32(test.typ)}
		r.req.QueryPayload = test.data
		query32, err = r.queryFloat32()
		require.NoError(t, err)
		require.Equal(t, []float32{1, 2}, query32)
	}

	param := &plan.IndexReaderParam{
		Limit:   ivfUint64Expr(4),
		OrderBy: []*plan.OrderBySpec{{}},
	}
	limit, ok := relationVectorTopLimit(param, true)
	require.True(t, ok)
	require.Equal(t, 4, limit)
	_, ok = relationVectorTopLimit(param, false)
	require.False(t, ok)

	tableDef := &plan.TableDef{
		Name:          "entries",
		Cols:          []*plan.ColDef{{Name: "key", Typ: plan.Type{Id: int32(types.T_int64)}}},
		Name2ColIndex: map[string]int32{"key": 0},
	}
	bat, err := makeRelationScanBatch(tableDef, []string{"KEY"}, r.proc.Mp())
	require.NoError(t, err)
	require.Equal(t, types.T_int64, bat.Vecs[0].GetType().Oid)
	bat.Clean(r.proc.Mp())
	_, err = makeRelationScanBatch(tableDef, []string{"missing"}, r.proc.Mp())
	require.ErrorContains(t, err, "hidden column \"missing\" not found")

	wideDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "entry", Typ: plan.Type{Id: int32(types.T_array_float64)}},
			{Name: "bucket", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
		Name2ColIndex: map[string]int32{"entry": 0, "bucket": 1},
	}
	require.Equal(t, []int{1}, relationFilterEarlyColumns(
		wideDef, []string{"entry", "bucket"}, ivfColExpr(1, plan.Type{Id: int32(types.T_int64)})))
	require.Equal(t, []int{1}, relationPredicateColumns(
		[]string{"entry", "bucket"}, ivfColExpr(1, plan.Type{Id: int32(types.T_int64)})))
	require.Nil(t, relationFilterEarlyColumns(
		wideDef, []string{"entry", "bucket"}, ivfColExpr(0, plan.Type{Id: int32(types.T_array_float64)})))
	require.Nil(t, relationFilterEarlyColumns(wideDef, []string{"entry", "bucket"},
		&plan.Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{ColPos: 1}}}))
}

func TestCollectRelationFilterColumnsAcceptsOnlySafeExpressionShapes(t *testing.T) {
	column := ivfColExpr(1, plan.Type{Id: int32(types.T_int64)})
	valid := []*plan.Expr{
		nil,
		{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}},
		{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{column}}}},
		{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{column}}}},
		{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Src: column}}},
		{Expr: &plan.Expr_P{P: &plan.ParamRef{}}},
		{Expr: &plan.Expr_V{V: &plan.VarRef{}}},
		{Expr: &plan.Expr_T{T: &plan.TargetType{}}},
		{Expr: &plan.Expr_Max{Max: &plan.MaxValue{}}},
		{Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{}}},
		{Expr: &plan.Expr_Fold{Fold: &plan.FoldVal{}}},
	}
	for _, expr := range valid {
		columns := make(map[int32]struct{})
		require.True(t, collectRelationFilterColumns(expr, 2, columns))
	}

	invalid := []*plan.Expr{
		{Expr: &plan.Expr_Col{}},
		{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: -1}}},
		{Expr: &plan.Expr_F{}},
		{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 2}}}}}}},
		{Expr: &plan.Expr_List{}},
		{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 2}}}}}}},
		{Expr: &plan.Expr_Lit{}},
		{Expr: &plan.Expr_P{}},
		{Expr: &plan.Expr_V{}},
		{Expr: &plan.Expr_T{}},
		{Expr: &plan.Expr_Max{}},
		{Expr: &plan.Expr_Vec{}},
		{Expr: &plan.Expr_Fold{}},
		{Expr: &plan.Expr_Raw{Raw: &plan.RawColRef{}}},
		{Expr: &plan.Expr_W{W: &plan.WindowSpec{}}},
		{Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{}}},
		{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{}}},
		{},
	}
	for _, expr := range invalid {
		require.False(t, collectRelationFilterColumns(expr, 2, make(map[int32]struct{})))
	}
}

type fixedRelationReader struct {
	checkContext func(context.Context)
	emitted      bool
	closed       int
	rows         [][2]int64
}

var _ engine.Reader = (*fixedRelationReader)(nil)

func (r *fixedRelationReader) Read(ctx context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	if r.checkContext != nil {
		r.checkContext(ctx)
	}
	if r.emitted {
		return true, nil
	}
	for _, row := range r.rows {
		if err := vector.AppendFixed(out.Vecs[0], row[0], false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(out.Vecs[1], row[1], false, mp); err != nil {
			return false, err
		}
	}
	out.SetRowCount(len(r.rows))
	r.emitted = true
	return false, nil
}

func (r *fixedRelationReader) Close() error                  { r.closed++; return nil }
func (*fixedRelationReader) SetOrderBy([]*plan.OrderBySpec)  {}
func (*fixedRelationReader) GetOrderBy() []*plan.OrderBySpec { return nil }
func (*fixedRelationReader) SetIndexParam(*plan.IndexReaderParam) {
}
func (*fixedRelationReader) SetFilterZM(objectio.ZoneMap) {}

type fillRelationReader struct {
	emitted bool
	closed  int
	fill    func(*batch.Batch, *mpool.MPool) error
}

var _ engine.Reader = (*fillRelationReader)(nil)

func (r *fillRelationReader) Read(_ context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	if r.emitted {
		return true, nil
	}
	if err := r.fill(out, mp); err != nil {
		return false, err
	}
	r.emitted = true
	return false, nil
}

func (r *fillRelationReader) Close() error                  { r.closed++; return nil }
func (*fillRelationReader) SetOrderBy([]*plan.OrderBySpec)  {}
func (*fillRelationReader) GetOrderBy() []*plan.OrderBySpec { return nil }
func (*fillRelationReader) SetIndexParam(*plan.IndexReaderParam) {
}
func (*fillRelationReader) SetFilterZM(objectio.ZoneMap) {}

type lateFilterRelationReader struct {
	emitted         bool
	closed          int
	eagerReads      int
	lateReads       int
	earlyColumns    []int
	wideWasDeferred bool
}

var _ engine.Reader = (*lateFilterRelationReader)(nil)
var _ engine.LateMaterializationReader = (*lateFilterRelationReader)(nil)

func (r *lateFilterRelationReader) Read(
	context.Context,
	[]string,
	*plan.Expr,
	*mpool.MPool,
	*batch.Batch,
) (bool, error) {
	r.eagerReads++
	return false, errors.New("IVF filtered scan used eager reader")
}

func (r *lateFilterRelationReader) ReadWithFilter(
	_ context.Context,
	_ []string,
	earlyColumns []int,
	filter *engine.ReaderFilterRequest,
	mp *mpool.MPool,
	out *batch.Batch,
) (bool, error) {
	if r.emitted {
		return true, nil
	}
	r.lateReads++
	r.earlyColumns = append([]int(nil), earlyColumns...)

	rows := []struct {
		version  int64
		centroid int64
		pk       int64
		entry    []float64
		bucket   int64
	}{
		{7, 2, 11, []float64{4, 0}, 10},
		{7, 2, 12, []float64{9, 0}, 70},
		{7, 2, 13, []float64{1, 0}, 10},
	}
	for _, row := range rows {
		if err := vector.AppendFixed(out.Vecs[0], row.version, false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(out.Vecs[1], row.centroid, false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(out.Vecs[2], row.pk, false, mp); err != nil {
			return false, err
		}
		if err := vector.AppendFixed(out.Vecs[4], row.bucket, false, mp); err != nil {
			return false, err
		}
	}
	out.SetRowCount(len(rows))
	r.wideWasDeferred = out.Vecs[3].Length() == 0
	filtered, err := filter.Apply(out, earlyColumns)
	if err != nil {
		return false, err
	}
	selected := filtered.RowList(nil)
	if filtered.All {
		selected = []int64{0, 1, 2}
	}
	for _, row := range selected {
		if err := vector.AppendArray(out.Vecs[3], rows[row].entry, false, mp); err != nil {
			return false, err
		}
	}
	r.emitted = true
	return false, nil
}

func (r *lateFilterRelationReader) Close() error                  { r.closed++; return nil }
func (*lateFilterRelationReader) SetOrderBy([]*plan.OrderBySpec)  {}
func (*lateFilterRelationReader) GetOrderBy() []*plan.OrderBySpec { return nil }
func (*lateFilterRelationReader) SetIndexParam(*plan.IndexReaderParam) {
}
func (*lateFilterRelationReader) SetFilterZM(objectio.ZoneMap) {}

type filteredTopKRelationReader struct {
	emitted      bool
	closed       int
	topKReads    int
	earlyColumns []int
}

var _ engine.Reader = (*filteredTopKRelationReader)(nil)
var _ engine.FilteredTopKReader = (*filteredTopKRelationReader)(nil)

func (*filteredTopKRelationReader) Read(
	context.Context, []string, *plan.Expr, *mpool.MPool, *batch.Batch,
) (bool, error) {
	return false, errors.New("filtered Top-K scan used the eager reader")
}

func (r *filteredTopKRelationReader) ReadWithFilterAndTopK(
	_ context.Context,
	_ []string,
	earlyColumns []int,
	filter *engine.ReaderFilterRequest,
	indexParam *plan.IndexReaderParam,
	mp *mpool.MPool,
	out *batch.Batch,
) (bool, bool, error) {
	if r.emitted {
		return true, true, nil
	}
	if indexParam == nil || indexParam.OrderBy[0].Expr == nil {
		return false, false, errors.New("missing filtered Top-K parameter")
	}
	r.topKReads++
	r.earlyColumns = append([]int(nil), earlyColumns...)
	for _, row := range []struct {
		pk     int64
		bucket int64
	}{{pk: 1, bucket: 0}, {pk: 2, bucket: 1}} {
		if err := vector.AppendFixed(out.Vecs[2], row.bucket, false, mp); err != nil {
			return false, false, err
		}
	}
	out.SetRowCount(2)
	filtered, err := filter.Apply(out, earlyColumns)
	if err != nil {
		return false, false, err
	}
	if !slices.Equal(filtered.RowList(nil), []int64{1}) {
		return false, false, errors.New("exact filter did not run before Top-K")
	}
	if err = vector.AppendFixed(out.Vecs[0], int64(2), false, mp); err != nil {
		return false, false, err
	}
	distances := vector.NewVec(types.T_float64.ToType(), mp)
	if err = vector.AppendFixed(distances, float64(4), false, mp); err != nil {
		distances.Free(mp)
		return false, false, err
	}
	out.Vecs = append(out.Vecs, distances)
	r.emitted = true
	return false, true, nil
}

func (r *filteredTopKRelationReader) Close() error                  { r.closed++; return nil }
func (*filteredTopKRelationReader) SetOrderBy([]*plan.OrderBySpec)  {}
func (*filteredTopKRelationReader) GetOrderBy() []*plan.OrderBySpec { return nil }
func (*filteredTopKRelationReader) SetIndexParam(*plan.IndexReaderParam) {
}
func (*filteredTopKRelationReader) SetFilterZM(objectio.ZoneMap) {}

func TestRelationScannerExecutesTypedReaderLifecycle(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProc(t)
	proc.Ctx = fileservice.WithFileServicePolicy(proc.Ctx, fileservice.SkipDiskCacheWrites)
	checkPolicy := func(ctx context.Context) {
		require.Equal(t, fileservice.Policy(fileservice.SkipDiskCacheWrites|fileservice.SkipFullFilePreloads), fileservice.GetFileServicePolicy(ctx))
		require.Equal(t, uint64(9), fileservice.GetPreloadGroup(ctx), "reads are grouped by the entries table")
	}
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	proc.Base.SessionInfo.StorageEngine = eng

	tableDef := &plan.TableDef{
		TblId: 9,
		Name:  "entries",
		Cols: []*plan.ColDef{
			{Name: "version", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
		Name2ColIndex: map[string]int32{"version": 0, "id": 1},
	}
	reader := &fixedRelationReader{checkContext: checkPolicy, rows: [][2]int64{{7, 11}, {7, 12}}}
	eng.EXPECT().Database(gomock.Any(), "db", nil).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "entries", proc).Return(rel, nil)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(tableDef)
	rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, param engine.RangesParam) (engine.RelData, error) {
			checkPolicy(ctx)
			require.Equal(t, engine.DataCollectPolicy(engine.Policy_CollectCommittedPersistedData), param.Policy)
			require.Equal(t, int32(2), param.Rsp.CNCNT)
			require.Equal(t, int32(1), param.Rsp.CNIDX)
			require.True(t, param.Rsp.ShuffleByObjectID)
			return nil, nil
		})
	rel.EXPECT().BuildReaders(
		gomock.Any(), proc, nil, gomock.Nil(), 1, 0, false,
		gomock.Any(), gomock.Any()).Return([]engine.Reader{reader}, nil)

	scanner := &relationScanner{
		proc:           proc,
		partitionCount: 2,
		partitionIndex: 1,
		ownsInMemory:   false,
	}
	res, err := scanner.ScanRelation(sqlexec.RelationScanRequest{
		ReadPolicy: fileservice.SkipFullFilePreloads,
		Schema:     "db",
		Table:      "entries",
		Columns:    []string{"version", "id"},
	})
	require.NoError(t, err)
	defer res.Close()
	require.Len(t, res.Batches, 1)
	require.Equal(t, []int64{7, 7}, vector.MustFixedColWithTypeCheck[int64](res.Batches[0].Vecs[0]))
	require.Equal(t, []int64{11, 12}, vector.MustFixedColWithTypeCheck[int64](res.Batches[0].Vecs[1]))
	require.Equal(t, 1, reader.closed)
	require.Equal(t, fileservice.Policy(fileservice.SkipDiskCacheWrites), fileservice.GetFileServicePolicy(proc.Ctx))
}

func TestRelationScannerPropagatesStorageFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProc(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	proc.Base.SessionInfo.StorageEngine = eng
	eng.EXPECT().Database(gomock.Any(), "db", nil).Return(nil, errors.New("database unavailable"))

	res, err := (&relationScanner{proc: proc}).ScanRelation(sqlexec.RelationScanRequest{Schema: "db", Table: "entries"})
	require.ErrorContains(t, err, "database unavailable")
	require.Empty(t, res.Batches)
}

func TestRelationScannerUsesSnapshotCloneAndPublisherAccount(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProc(t)
	original := mock_frontend.NewMockTxnOperator(ctrl)
	clone := mock_frontend.NewMockTxnOperator(ctrl)
	proc.Base.TxnOperator = original
	snapshotTS := timestamp.Timestamp{PhysicalTime: 8}
	original.EXPECT().Txn().Return(txn.TxnMeta{SnapshotTS: timestamp.Timestamp{PhysicalTime: 10}})
	original.EXPECT().CloneSnapshotOp(snapshotTS).Return(clone)
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	proc.Base.SessionInfo.StorageEngine = eng
	eng.EXPECT().Database(gomock.Any(), "db", clone).DoAndReturn(
		func(ctx context.Context, _ string, _ any) (engine.Database, error) {
			accountID, err := defines.GetAccountId(ctx)
			require.NoError(t, err)
			require.Equal(t, uint32(42), accountID)
			return db, nil
		})
	db.EXPECT().Relation(gomock.Any(), "entries", proc).Return(nil, errors.New("snapshot relation unavailable"))

	accountID := uint32(42)
	reader, err := NewPlanReader(proc, &plan.IndexSearchScan{
		Index:       &plan.IndexDef{},
		SourceTable: &plan.ObjectRef{PubInfo: &plan.PubInfo{TenantId: 42}},
		ScanSnapshot: &plan.Snapshot{
			TS:     &snapshotTS,
			Tenant: &plan.SnapshotTenant{TenantID: 99},
		},
	}, searchplugin.Request{Identity: searchplugin.ScanIdentity{
		PhysicalAccountID: &accountID,
		Snapshot:          &plan.Snapshot{TS: &snapshotTS},
		PartitionCount:    1,
	}})
	require.NoError(t, err)
	_, err = reader.(*planReader).scanner.ScanRelation(sqlexec.RelationScanRequest{Schema: "db", Table: "entries"})
	require.ErrorContains(t, err, "snapshot relation unavailable")
	require.Same(t, original, proc.GetTxnOperator())
}

func TestRelationScannerDoesNotBorrowAnotherSnapshotsTransaction(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProc(t)
	original := mock_frontend.NewMockTxnOperator(ctrl)
	proc.Base.TxnOperator = original
	original.EXPECT().Txn().Return(txn.TxnMeta{SnapshotTS: timestamp.Timestamp{PhysicalTime: 30}}).AnyTimes()
	eng := mock_frontend.NewMockEngine(ctrl)
	proc.Base.SessionInfo.StorageEngine = eng
	openErr := errors.New("历史关系打开失败")
	times := []timestamp.Timestamp{{PhysicalTime: 10, LogicalTime: 1}, {PhysicalTime: 10, LogicalTime: 2}}
	scanners := make([]*relationScanner, len(times))
	clones := make([]*mock_frontend.MockTxnOperator, len(times))
	for i := range times {
		clones[i] = mock_frontend.NewMockTxnOperator(ctrl)
		clones[i].EXPECT().Txn().Return(txn.TxnMeta{SnapshotTS: times[i]}).AnyTimes()
		original.EXPECT().CloneSnapshotOp(times[i]).Return(clones[i]).Times(1)
		scanners[i] = &relationScanner{proc: proc, snapshot: &plan.Snapshot{TS: &times[i]}}
	}
	for _, i := range []int{0, 1, 0} {
		eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).DoAndReturn(
			func(_ context.Context, _ string, op client.TxnOperator) (engine.Database, error) {
				require.Equal(t, times[i], op.Txn().SnapshotTS)
				return nil, openErr
			})
		res, err := scanners[i].ScanRelation(sqlexec.RelationScanRequest{Schema: "db", Table: "entries"})
		res.Close()
		require.ErrorIs(t, err, openErr)
	}
	require.Same(t, original, proc.GetTxnOperator())
}

func TestRelationScannerKeepsCurrentTxnForEqualAndAheadSnapshots(t *testing.T) {
	for _, snapshotTS := range []timestamp.Timestamp{
		{PhysicalTime: 10},
		{PhysicalTime: 11},
	} {
		t.Run(snapshotTS.DebugString(), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProc(t)
			original := mock_frontend.NewMockTxnOperator(ctrl)
			proc.Base.TxnOperator = original
			original.EXPECT().Txn().Return(txn.TxnMeta{
				SnapshotTS: timestamp.Timestamp{PhysicalTime: 10},
			})

			eng := mock_frontend.NewMockEngine(ctrl)
			proc.Base.SessionInfo.StorageEngine = eng
			eng.EXPECT().Database(gomock.Any(), "db", original).
				Return(nil, errors.New("current relation unavailable"))

			reader, err := NewPlanReader(proc, &plan.IndexSearchScan{
				Index:       &plan.IndexDef{},
				SourceTable: &plan.ObjectRef{},
			}, searchplugin.Request{Identity: searchplugin.ScanIdentity{
				Snapshot:       &plan.Snapshot{TS: &snapshotTS},
				PartitionCount: 1,
			}})
			require.NoError(t, err)
			_, err = reader.(*planReader).scanner.ScanRelation(
				sqlexec.RelationScanRequest{Schema: "db", Table: "entries"})
			require.ErrorContains(t, err, "current relation unavailable")
		})
	}
}

func TestRelationScannerPropagatesRelationSetupFailures(t *testing.T) {
	validDef := &plan.TableDef{Name: "entries"}
	for _, test := range []struct {
		name  string
		setup func(*mock_frontend.MockEngine, *mock_frontend.MockDatabase, *mock_frontend.MockRelation)
	}{
		{
			name: "relation lookup",
			setup: func(eng *mock_frontend.MockEngine, db *mock_frontend.MockDatabase, _ *mock_frontend.MockRelation) {
				eng.EXPECT().Database(gomock.Any(), "db", nil).Return(db, nil)
				db.EXPECT().Relation(gomock.Any(), "entries", gomock.Any()).Return(nil, errors.New("relation unavailable"))
			},
		},
		{
			name: "missing table definition",
			setup: func(eng *mock_frontend.MockEngine, db *mock_frontend.MockDatabase, rel *mock_frontend.MockRelation) {
				eng.EXPECT().Database(gomock.Any(), "db", nil).Return(db, nil)
				db.EXPECT().Relation(gomock.Any(), "entries", gomock.Any()).Return(rel, nil)
				rel.EXPECT().GetTableDef(gomock.Any()).Return(nil)
			},
		},
		{
			name: "range collection",
			setup: func(eng *mock_frontend.MockEngine, db *mock_frontend.MockDatabase, rel *mock_frontend.MockRelation) {
				eng.EXPECT().Database(gomock.Any(), "db", nil).Return(db, nil)
				db.EXPECT().Relation(gomock.Any(), "entries", gomock.Any()).Return(rel, nil)
				rel.EXPECT().GetTableDef(gomock.Any()).Return(validDef)
				rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, errors.New("ranges unavailable"))
			},
		},
		{
			name: "reader construction",
			setup: func(eng *mock_frontend.MockEngine, db *mock_frontend.MockDatabase, rel *mock_frontend.MockRelation) {
				eng.EXPECT().Database(gomock.Any(), "db", nil).Return(db, nil)
				db.EXPECT().Relation(gomock.Any(), "entries", gomock.Any()).Return(rel, nil)
				rel.EXPECT().GetTableDef(gomock.Any()).Return(validDef)
				rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, nil)
				rel.EXPECT().BuildReaders(
					gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
					gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errors.New("readers unavailable"))
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProc(t)
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			proc.Base.SessionInfo.StorageEngine = eng
			test.setup(eng, db, rel)
			_, err := (&relationScanner{proc: proc}).ScanRelation(sqlexec.RelationScanRequest{Schema: "db", Table: "entries"})
			require.Error(t, err)
		})
	}
}

func TestRelationScannerFiltersBeforeApplyingTopLimit(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProc(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	proc.Base.SessionInfo.StorageEngine = eng
	tableDef := &plan.TableDef{
		Name: "ranked_entries",
		Cols: []*plan.ColDef{
			{Name: "pk", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "score", Typ: plan.Type{Id: int32(types.T_float64)}},
		},
		Name2ColIndex: map[string]int32{"pk": 0, "score": 1},
	}
	reader := &fillRelationReader{fill: func(out *batch.Batch, mp *mpool.MPool) error {
		for _, row := range []struct {
			pk    int64
			score float64
		}{{1, 2}, {2, 1}} {
			if err := vector.AppendFixed(out.Vecs[0], row.pk, false, mp); err != nil {
				return err
			}
			if err := vector.AppendFixed(out.Vecs[1], row.score, false, mp); err != nil {
				return err
			}
		}
		out.SetRowCount(2)
		return nil
	}}
	eng.EXPECT().Database(gomock.Any(), "db", nil).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "ranked_entries", proc).Return(rel, nil)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(tableDef)
	rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, nil)
	rel.EXPECT().BuildReaders(
		gomock.Any(), proc, gomock.Any(), gomock.Nil(), 1, 0, false,
		gomock.Any(), gomock.Any()).Return([]engine.Reader{reader}, nil)

	filter, err := ivfFuncExpr(proc.Ctx, "=", ivfInt64Expr(1), ivfInt64Expr(1))
	require.NoError(t, err)
	transformed := false
	res, err := (&relationScanner{proc: proc}).ScanRelation(sqlexec.RelationScanRequest{
		Schema:            "db",
		Table:             "ranked_entries",
		Columns:           []string{"pk", "score"},
		Filter:            filter,
		IndexParam:        &plan.IndexReaderParam{Limit: ivfUint64Expr(1), OrderBy: []*plan.OrderBySpec{{}}},
		PostFilterTopOnly: true,
		BatchTransform: func(*batch.Batch) error {
			transformed = true
			return nil
		},
	})
	require.NoError(t, err)
	defer res.Close()
	require.True(t, transformed)
	require.Len(t, res.Batches, 1)
	require.Equal(t, 1, res.Batches[0].RowCount())
	require.Equal(t, int64(2), vector.GetFixedAtNoTypeCheck[int64](res.Batches[0].Vecs[0], 0))
	require.Equal(t, 1, reader.closed)
}

func TestRelationScannerDefersWideVectorUntilAfterIncludeFilter(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProc(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	proc.Base.SessionInfo.StorageEngine = eng
	tableDef := &plan.TableDef{
		Name: "filtered_entries",
		Cols: []*plan.ColDef{
			{Name: "version", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "centroid", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "pk", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "entry", Typ: plan.Type{Id: int32(types.T_array_float64), Width: 2}},
			{Name: "filter_bucket", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
		Name2ColIndex: map[string]int32{
			"version": 0, "centroid": 1, "pk": 2, "entry": 3, "filter_bucket": 4,
		},
	}
	reader := &lateFilterRelationReader{}
	eng.EXPECT().Database(gomock.Any(), "db", nil).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "filtered_entries", proc).Return(rel, nil)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(tableDef)
	rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, nil)
	rel.EXPECT().BuildReaders(
		gomock.Any(), proc, gomock.Any(), gomock.Nil(), 1, 0, false,
		gomock.Any(), gomock.Any()).Return([]engine.Reader{reader}, nil)

	filter, err := ivfFuncExpr(proc.Ctx, "=",
		ivfColExpr(4, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(10))
	require.NoError(t, err)
	res, err := (&relationScanner{proc: proc}).ScanRelation(sqlexec.RelationScanRequest{
		Schema:  "db",
		Table:   "filtered_entries",
		Columns: []string{"version", "centroid", "pk", "entry", "filter_bucket"},
		Filter:  filter,
		IndexParam: &plan.IndexReaderParam{
			Limit:   ivfUint64Expr(1),
			OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}},
		},
		PostFilterTopOnly: true,
		BatchTransform: func(bat *batch.Batch) error {
			require.Equal(t, bat.RowCount(), bat.Vecs[3].Length())
			distances := vector.NewVec(types.T_float64.ToType(), proc.Mp())
			for row := 0; row < bat.RowCount(); row++ {
				entry := types.BytesToArray[float64](bat.Vecs[3].GetBytesAt(row))
				if err := vector.AppendFixed(distances, entry[0]*entry[0], false, proc.Mp()); err != nil {
					distances.Free(proc.Mp())
					return err
				}
			}
			bat.Vecs = append(bat.Vecs, distances)
			return nil
		},
	})
	require.NoError(t, err)
	defer res.Close()
	require.Zero(t, reader.eagerReads)
	require.Equal(t, 1, reader.lateReads)
	require.Equal(t, []int{0, 1, 2, 4}, reader.earlyColumns)
	require.True(t, reader.wideWasDeferred)
	require.Len(t, res.Batches, 1)
	require.Equal(t, 1, res.Batches[0].RowCount())
	require.Equal(t, int64(13), vector.GetFixedAtNoTypeCheck[int64](res.Batches[0].Vecs[2], 0))
	require.Equal(t, int64(10), vector.GetFixedAtNoTypeCheck[int64](res.Batches[0].Vecs[4], 0))
	require.Equal(t, 1, reader.closed)
}

func TestRelationScannerUsesFilterBeforeStorageTopKCapability(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProc(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	proc.Base.SessionInfo.StorageEngine = eng
	tableDef := &plan.TableDef{
		Name: "filtered_topk_entries",
		Cols: []*plan.ColDef{
			{Name: "pk", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "entry", Typ: plan.Type{Id: int32(types.T_array_float32), Width: 2}},
			{Name: "bucket", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
		Name2ColIndex: map[string]int32{"pk": 0, "entry": 1, "bucket": 2},
	}
	reader := &filteredTopKRelationReader{}
	eng.EXPECT().Database(gomock.Any(), "db", nil).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "filtered_topk_entries", proc).Return(rel, nil)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(tableDef)
	rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, nil)
	rel.EXPECT().BuildReaders(
		gomock.Any(), proc, gomock.Any(), gomock.Nil(), 1, 0, true,
		gomock.Any(), gomock.Any()).Return([]engine.Reader{reader}, nil)

	filter, err := ivfFuncExpr(proc.Ctx, "=",
		ivfColExpr(2, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(1))
	require.NoError(t, err)
	vectorType := plan.Type{Id: int32(types.T_array_float32), Width: 2}
	orderExpr, err := ivfFuncExpr(proc.Ctx, metric.DistFn_L2sqDistance,
		ivfColExpr(1, vectorType), &plan.Expr{
			Typ: vectorType,
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_VecVal{VecVal: string(types.ArrayToBytes([]float32{0, 0}))},
			}},
		})
	require.NoError(t, err)
	res, err := (&relationScanner{proc: proc}).ScanRelation(sqlexec.RelationScanRequest{
		Schema:           "db",
		Table:            "filtered_topk_entries",
		Columns:          []string{"pk", "entry", "bucket"},
		Filter:           filter,
		FilterBeforeTopK: true,
		IndexParam: &plan.IndexReaderParam{
			Limit:   ivfUint64Expr(1),
			OrderBy: []*plan.OrderBySpec{{Expr: orderExpr}},
		},
	})
	require.NoError(t, err)
	defer res.Close()
	require.Equal(t, 1, reader.topKReads)
	require.Equal(t, []int{2}, reader.earlyColumns)
	require.Len(t, res.Batches, 1)
	require.Equal(t, 1, res.Batches[0].RowCount())
	require.Equal(t, int64(2), vector.GetFixedAtNoTypeCheck[int64](res.Batches[0].Vecs[0], 0))
	require.Zero(t, res.Batches[0].Vecs[1].Length())
	require.Equal(t, float64(4), vector.GetFixedAtNoTypeCheck[float64](res.Batches[0].Vecs[3], 0))
	require.Equal(t, 1, reader.closed)
}

func TestRelationScannerFallsBackWhenReaderCannotDelayVectorLoading(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProc(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	proc.Base.SessionInfo.StorageEngine = eng
	tableDef := &plan.TableDef{
		Name: "fallback_entries",
		Cols: []*plan.ColDef{
			{Name: "entry", Typ: plan.Type{Id: int32(types.T_array_float64), Width: 2}},
			{Name: "filter_bucket", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
		Name2ColIndex: map[string]int32{"entry": 0, "filter_bucket": 1},
	}
	reader := &fillRelationReader{fill: func(out *batch.Batch, mp *mpool.MPool) error {
		for _, row := range []struct {
			entry  []float64
			bucket int64
		}{
			{entry: []float64{1, 0}, bucket: 10},
			{entry: []float64{2, 0}, bucket: 70},
		} {
			if err := vector.AppendArray(out.Vecs[0], row.entry, false, mp); err != nil {
				return err
			}
			if err := vector.AppendFixed(out.Vecs[1], row.bucket, false, mp); err != nil {
				return err
			}
		}
		out.SetRowCount(2)
		return nil
	}}
	eng.EXPECT().Database(gomock.Any(), "db", nil).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "fallback_entries", proc).Return(rel, nil)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(tableDef)
	rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, nil)
	rel.EXPECT().BuildReaders(
		gomock.Any(), proc, gomock.Any(), gomock.Nil(), 1, 0, true,
		gomock.Any(), gomock.Any()).Return([]engine.Reader{reader}, nil)

	filter, err := ivfFuncExpr(proc.Ctx, "=",
		ivfColExpr(1, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(70))
	require.NoError(t, err)
	vectorType := plan.Type{Id: int32(types.T_array_float64), Width: 2}
	orderExpr, err := ivfFuncExpr(proc.Ctx, metric.DistFn_L2sqDistance,
		ivfColExpr(0, vectorType), &plan.Expr{
			Typ: vectorType,
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_VecVal{VecVal: string(types.ArrayToBytes([]float64{0, 0}))},
			}},
		})
	require.NoError(t, err)
	res, err := (&relationScanner{proc: proc}).ScanRelation(sqlexec.RelationScanRequest{
		Schema:           "db",
		Table:            "fallback_entries",
		Columns:          []string{"entry", "filter_bucket"},
		Filter:           filter,
		FilterBeforeTopK: true,
		IndexParam: &plan.IndexReaderParam{
			Limit:   ivfUint64Expr(1),
			OrderBy: []*plan.OrderBySpec{{Expr: orderExpr}},
		},
		BatchTransform: func(bat *batch.Batch) error {
			require.Len(t, bat.Vecs, 2, "unsupported readers must leave distance calculation to the caller")
			distances := vector.NewVec(types.T_float64.ToType(), proc.Mp())
			entry := types.BytesToArray[float64](bat.Vecs[0].GetBytesAt(0))
			if err := vector.AppendFixed(distances, entry[0]*entry[0], false, proc.Mp()); err != nil {
				distances.Free(proc.Mp())
				return err
			}
			bat.Vecs = append(bat.Vecs, distances)
			return nil
		},
	})
	require.NoError(t, err)
	defer res.Close()
	require.Len(t, res.Batches, 1)
	require.Equal(t, 1, res.Batches[0].RowCount())
	require.Equal(t, []float64{2, 0}, types.BytesToArray[float64](res.Batches[0].Vecs[0].GetBytesAt(0)))
	require.Equal(t, int64(70), vector.GetFixedAtNoTypeCheck[int64](res.Batches[0].Vecs[1], 0))
	require.Equal(t, float64(4), vector.GetFixedAtNoTypeCheck[float64](res.Batches[0].Vecs[2], 0))
	require.Equal(t, 1, reader.closed)
}

func TestPlanReaderShortCircuitsEmptySearches(t *testing.T) {
	r := &planReader{req: searchplugin.Request{CandidateBudget: 0}}
	require.NoError(t, r.initialize())
	r.req = searchplugin.Request{CandidateBudget: 1, HasMembershipFilter: true}
	require.NoError(t, r.initialize())
	r.req = searchplugin.Request{CandidateBudget: 1}
	r.spec = &plan.IndexSearchScan{Index: &plan.IndexDef{IndexAlgoParams: "not-json"}}
	require.Error(t, r.initialize())

	r = &planReader{req: searchplugin.Request{CandidateBudget: 0}, spec: &plan.IndexSearchScan{}}
	require.NoError(t, searchPlanReader(r, nil, vectorindex.IndexConfig{}, vectorindex.IndexTableConfig{}, []float32{1}, false))
	require.Empty(t, r.keys)
}

func TestPlanReaderRejectsMalformedIndexMetadataBeforeStorageAccess(t *testing.T) {
	base := func() *plan.IndexSearchScan {
		return &plan.IndexSearchScan{
			Index: &plan.IndexDef{
				IndexAlgoParams: `{"lists":"1","op_type":"vector_l2_ops"}`,
				Parts:           []string{"embedding"},
			},
			SourceTable: &plan.ObjectRef{SchemaName: "db"},
			SourceTableDef: &plan.TableDef{
				Name: "source",
				Cols: []*plan.ColDef{
					{Name: "pk", Typ: plan.Type{Id: int32(types.T_int64)}},
					{Name: "embedding", Typ: plan.Type{Id: int32(types.T_array_float32), Width: 2}},
				},
				Name2ColIndex: map[string]int32{"pk": 0, "embedding": 1},
				Pkey:          &plan.PrimaryKeyDef{PkeyColName: "pk"},
			},
			HiddenTables: []*plan.IndexHiddenTableRef{
				{Role: catalog.SystemSI_IVFFLAT_TblType_Metadata, Object: &plan.ObjectRef{ObjName: "metadata"}},
				{Role: catalog.SystemSI_IVFFLAT_TblType_Centroids, Object: &plan.ObjectRef{ObjName: "centroids"}},
				{Role: catalog.SystemSI_IVFFLAT_TblType_Entries, Object: &plan.ObjectRef{ObjName: "entries"}},
			},
		}
	}
	tests := []struct {
		name   string
		mutate func(*plan.IndexSearchScan)
		want   string
	}{
		{
			name: "invalid lists",
			mutate: func(spec *plan.IndexSearchScan) {
				spec.Index.IndexAlgoParams = `{"lists":"0","op_type":"vector_l2_ops"}`
			},
			want: "invalid IVF lists",
		},
		{
			name: "invalid metric",
			mutate: func(spec *plan.IndexSearchScan) {
				spec.Index.IndexAlgoParams = `{"lists":"1","op_type":"not-a-metric"}`
			},
			want: "invalid IVF op_type",
		},
		{
			name: "missing index part",
			mutate: func(spec *plan.IndexSearchScan) {
				spec.Index.Parts = nil
			},
			want: "incomplete IVF source/index metadata",
		},
		{
			name: "missing hidden table",
			mutate: func(spec *plan.IndexSearchScan) {
				spec.HiddenTables = nil
			},
			want: "missing hidden-table references",
		},
		{
			name: "missing vector column",
			mutate: func(spec *plan.IndexSearchScan) {
				spec.Index.Parts = []string{"missing"}
			},
			want: "source vector column \"missing\" not found",
		},
		{
			name: "missing primary key column",
			mutate: func(spec *plan.IndexSearchScan) {
				spec.SourceTableDef.Pkey.PkeyColName = "missing"
			},
			want: "source primary key \"missing\" not found",
		},
		{
			name: "missing included column",
			mutate: func(spec *plan.IndexSearchScan) {
				spec.Index.IncludedColumns = []string{"missing"}
			},
			want: "included column \"missing\" not found",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			spec := base()
			test.mutate(spec)
			err := (&planReader{spec: spec, req: searchplugin.Request{CandidateBudget: 1}}).initialize()
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestSearchPlanReaderValidatesRoundLimitsBeforeScanning(t *testing.T) {
	idxcfg := vectorindex.IndexConfig{}
	tblcfg := vectorindex.IndexTableConfig{IndexTable: "round_limit_validation"}
	reader := &planReader{
		spec: &plan.IndexSearchScan{},
		req: searchplugin.Request{
			CandidateBudget: 1,
			AlgoValues: []searchplugin.AlgoValue{{
				Name:  ivfflatplan.FirstRoundLimitExpr,
				Value: &plan.Literal{Value: &plan.Literal_U64Val{U64Val: math.MaxUint64}},
			}},
		},
	}
	err := searchPlanReader(reader, nil, idxcfg, tblcfg, []float32{0}, false)
	require.ErrorContains(t, err, "first-round limit is not a platform uint")

	reader = &planReader{
		spec: &plan.IndexSearchScan{SourceTable: &plan.ObjectRef{PubInfo: &plan.PubInfo{TenantId: 7}}},
		req: searchplugin.Request{Identity: searchplugin.ScanIdentity{
			PartitionCount: 2,
			PartitionIndex: 1,
		}},
	}
	require.NoError(t, searchPlanReader(reader, nil, idxcfg, tblcfg, []float32{0}, false))
}

func TestSearchPlanReaderUsesBoundedMembershipStorageTopK(t *testing.T) {
	const cacheKey = "tenant=42:centroids_plan_reader:77:1/2"
	cache.Cache.Remove(cacheKey)
	t.Cleanup(func() { cache.Cache.Remove(cacheKey) })

	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	scanner := &scriptedRelationScanner{}
	currentFunction := metric.DistFn_L2Distance
	scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
		switch req.Table {
		case "centroids_plan_reader":
			bat := batch.NewWithSize(3)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
			bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
			bat.Vecs[2] = vector.NewVec(types.New(types.T_array_float32, 2, 0), mp)
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(77), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(0), false, mp))
			require.NoError(t, vector.AppendArray(bat.Vecs[2], []float32{0, 0}, false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(77), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(1), false, mp))
			require.NoError(t, vector.AppendArray(bat.Vecs[2], []float32{10, 10}, false, mp))
			bat.SetRowCount(2)
			return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
		case "entries_plan_reader":
			require.NotNil(t, req.IndexParam)
			require.Equal(t, uint64(12), req.IndexParam.GetLimit().GetLit().GetU64Val())
			require.Equal(t, currentFunction, req.IndexParam.OrigFuncName)
			require.False(t, req.PostFilterTopOnly)
			require.NotNil(t, req.IndexParam.DistRange)
			require.Equal(t, float64(3), req.IndexParam.DistRange.UpperBound.GetLit().GetDval())
			require.NotEmpty(t, req.FilterHint.MembershipFilterBytes)
			filterFn := req.Filter.GetF()
			require.NotNil(t, filterFn)
			require.Equal(t, function.PrefixInFunctionName, filterFn.Func.ObjName)
			prefixes := new(vector.Vector)
			require.NoError(t, prefixes.UnmarshalBinary(filterFn.Args[1].GetVec().Data))
			require.Equal(t, 1, prefixes.Length(), "nprobe=1 must not expand to every centroid")
			packer := types.NewPacker()
			defer packer.Close()
			packer.EncodeInt64(77)
			packer.EncodeInt64(0)
			require.Equal(t, packer.Bytes(), prefixes.GetBytesAt(0))
			bat := batch.NewWithSize(7)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
			bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
			bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), mp)
			bat.Vecs[3] = vector.NewVec(types.New(types.T_array_float32, 2, 0), mp)
			bat.Vecs[4] = vector.NewVec(types.T_int32.ToType(), mp)
			bat.Vecs[5] = vector.NewVec(types.T_varchar.ToType(), mp)
			bat.Vecs[6] = vector.NewVec(types.T_float64.ToType(), mp)
			for _, row := range []struct {
				pk  int64
				vec []float32
			}{{1, []float32{0, 0}}, {2, []float32{1, 0}}, {3, []float32{2, 0}}, {4, []float32{3, 0}}, {5, []float32{4, 0}}} {
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(77), false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[1], int64(0), false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[2], row.pk, false, mp))
				require.NoError(t, vector.AppendArray(bat.Vecs[3], row.vec, false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[4], int32(row.pk*10), false, mp))
				require.NoError(t, vector.AppendBytes(bat.Vecs[5], []byte("cpkey"), false, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[6], float64((row.pk-1)*(row.pk-1)), false, mp))
			}
			bat.SetRowCount(5)
			return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
		default:
			t.Fatalf("unexpected relation scan of %q", req.Table)
			return executor.Result{}
		}
	}
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RelationScanner = scanner
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{
		Limit:        ivfUint64Expr(2),
		OrigFuncName: metric.DistFn_L2Distance,
		DistRange: &plan.DistRange{
			LowerBoundType: plan.BoundType_UNBOUNDED,
			UpperBoundType: plan.BoundType_INCLUSIVE,
			UpperBound:     ivfFloat64Expr(3),
		},
	}
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Lists = 2
	idxcfg.Ivfflat.Version = 77
	idxcfg.Ivfflat.Dimensions = 2
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
	tblcfg := vectorindex.IndexTableConfig{
		DbName:             "db",
		IndexTable:         "centroids_plan_reader",
		EntriesTable:       "entries_plan_reader",
		OrigFuncName:       metric.DistFn_L2Distance,
		IncludeColumns:     []string{"payload"},
		IncludeColumnTypes: []int32{int32(types.T_int32)},
	}
	membershipVec := vector.NewVec(types.T_int64.ToType(), mp)
	defer membershipVec.Free(mp)
	membershipValues := make([]int64, exactPkFilterThreshold+1)
	for i := range membershipValues {
		membershipValues[i] = int64(i + 1)
	}
	require.NoError(t, vector.AppendFixedList(membershipVec, membershipValues, nil, mp))
	membership, err := membershipVec.MarshalBinary()
	require.NoError(t, err)
	sqlproc.IvfHasMembershipFilter = true

	for _, cachedFunction := range []string{metric.DistFn_L2Distance, metric.DistFn_L2sqDistance} {
		cache.Cache.Remove(cacheKey)
		tblcfg.OrigFuncName = cachedFunction
		for _, diagnosticsEnabled := range []bool{false, true} {
			for _, requestFunction := range []string{cachedFunction, metric.DistFn_L2Distance, metric.DistFn_L2sqDistance, cachedFunction} {
				currentFunction = requestFunction
				r := &planReader{
					recordExplainDiagnostics: diagnosticsEnabled,
					opts:                     ivfflatplan.ScanOptions{InitialProbeCount: 1},
					spec: &plan.IndexSearchScan{
						DistanceFunction: requestFunction,
						IncludedColumns:  []string{"payload"},
						SourceTable:      &plan.ObjectRef{PubInfo: &plan.PubInfo{TenantId: 42}},
					},
					req: searchplugin.Request{
						ResultLimit:         2,
						CandidateBudget:     12,
						MembershipFilter:    testutil.RuntimeKeyPayload(t, membership),
						HasMembershipFilter: true,
						DistanceRange: &plan.DistRange{
							LowerBoundType: plan.BoundType_UNBOUNDED,
							UpperBoundType: plan.BoundType_INCLUSIVE,
							UpperBound:     ivfFloat64Expr(3),
						},
						Identity: searchplugin.ScanIdentity{
							PartitionCount: 2,
							PartitionIndex: 1,
						},
					},
				}

				require.NoError(t, searchPlanReader(r, sqlproc, idxcfg, tblcfg, []float32{0, 0}, false))

				diagnostics := r.TakeExplainDiagnostics()
				if diagnosticsEnabled {
					require.Len(t, diagnostics, 1)
					round, ok := vectorindex.DecodeIvfSearchRoundDiagnostic(diagnostics[0])
					require.True(t, ok)
					require.Equal(t, vectorindex.IvfSearchRoundDiagnostic{
						Round:       1,
						BucketCount: 1,
						RowLimit:    12,
						OutputRows:  uint64(len(r.keys)),
						Partitioned: true,
					}, round)
				} else {
					require.Empty(t, diagnostics)
				}

				if requestFunction == metric.DistFn_L2Distance {
					require.Equal(t, []any{int64(1), int64(2), int64(3), int64(4)}, r.keys)
					require.Equal(t, []float64{0, 1, 2, 3}, r.distances)
					require.Equal(t, []any{int32(10), int32(20), int32(30), int32(40)}, r.includeData["payload"])
				} else {
					require.Equal(t, []any{int64(1), int64(2)}, r.keys)
					require.Equal(t, []float64{0, 1}, r.distances)
					require.Equal(t, []any{int32(10), int32(20)}, r.includeData["payload"])
				}
				require.Equal(t, cachedFunction, tblcfg.OrigFuncName)
			}
		}
	}
	require.Len(t, scanner.requests, 18) // One centroid load and eight searches per generation.
}

func TestPlanReaderInitializesThroughTypedEngineRelations(t *testing.T) {
	testTypedPlanReaders(t, 0)
}

func TestPlanReadersSharePreparedGeneration(t *testing.T) {
	for _, dop := range []int{1, 2} {
		t.Run(fmt.Sprint(dop), func(t *testing.T) { testTypedPlanReaders(t, dop) })
	}
}

func TestDistributedPlanReadersRetainIdentityAndMemoryOwner(t *testing.T) {
	for _, identity := range []searchplugin.ScanIdentity{
		{PartitionCount: 2, PartitionIndex: 1, IsRemote: false},
		{PartitionCount: 2, PartitionIndex: 0, IsRemote: true},
	} {
		t.Run(fmt.Sprint(identity.PartitionIndex), func(t *testing.T) { testTypedPlanReaders(t, 1, identity) })
	}
}

func testTypedPlanReaders(t *testing.T, parallelism int, identity ...searchplugin.ScanIdentity) {
	cache.Cache.Once()
	cache.Cache.Remove("centroids_init:991")
	t.Cleanup(func() { cache.Cache.Remove("centroids_init:991") })
	ctrl := gomock.NewController(t)
	proc := testutil.NewProc(t)
	// The search caches the loaded index under "<centroid table>:<version>", in a cache that is
	// process-global. Left behind, the SECOND -count pass is served from it and never opens the
	// relations this test exists to watch -- metadataReader.closed stays 0 and the assertions
	// below fail on a run that proved nothing was wrong. Registered before the cache can be
	// populated so it also runs after a failed assertion.
	t.Cleanup(func() { cache.Cache.RemovePrefix("centroids_init") })
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	proc.Base.SessionInfo.StorageEngine = eng
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	proc.Base.TxnOperator = txnOp
	readTxn := txnOp
	if parallelism > 1 {
		readTxn = mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().Txn().Return(txn.TxnMeta{SnapshotTS: timestamp.Timestamp{PhysicalTime: 20}}).Times(1)
		txnOp.EXPECT().CloneSnapshotOp(timestamp.Timestamp{PhysicalTime: 10}).Return(readTxn).Times(1)
	}

	metadataDef := &plan.TableDef{
		Name:      "metadata_init",
		TableType: catalog.SystemSI_IVFFLAT_TblType_Metadata,
		Cols: []*plan.ColDef{
			{Name: catalog.SystemSI_IVFFLAT_TblCol_Metadata_key, Typ: plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
			{Name: catalog.SystemSI_IVFFLAT_TblCol_Metadata_val, Typ: plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}},
		},
		Name2ColIndex: map[string]int32{
			catalog.SystemSI_IVFFLAT_TblCol_Metadata_key: 0,
			catalog.SystemSI_IVFFLAT_TblCol_Metadata_val: 1,
		},
	}
	centroidDef := &plan.TableDef{
		Name:      "centroids_init",
		TableType: catalog.SystemSI_IVFFLAT_TblType_Centroids,
		Cols: []*plan.ColDef{
			{Name: catalog.SystemSI_IVFFLAT_TblCol_Centroids_version, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.SystemSI_IVFFLAT_TblCol_Centroids_id, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.SystemSI_IVFFLAT_TblCol_Centroids_centroid, Typ: plan.Type{Id: int32(types.T_array_float32), Width: 2}},
		},
		Name2ColIndex: map[string]int32{
			catalog.SystemSI_IVFFLAT_TblCol_Centroids_version:  0,
			catalog.SystemSI_IVFFLAT_TblCol_Centroids_id:       1,
			catalog.SystemSI_IVFFLAT_TblCol_Centroids_centroid: 2,
		},
	}
	entriesDef := &plan.TableDef{
		Name:      "entries_init",
		TableType: catalog.SystemSI_IVFFLAT_TblType_Entries,
		Cols: []*plan.ColDef{
			{Name: catalog.SystemSI_IVFFLAT_TblCol_Entries_version, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.SystemSI_IVFFLAT_TblCol_Entries_id, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.SystemSI_IVFFLAT_TblCol_Entries_pk, Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: catalog.SystemSI_IVFFLAT_TblCol_Entries_entry, Typ: plan.Type{Id: int32(types.T_array_float32), Width: 2}},
			{Name: catalog.CPrimaryKeyColName, Typ: plan.Type{
				Id: int32(types.T_varchar), Width: types.MaxVarcharLen, Charset: uint32(types.CharsetBinary),
			}},
		},
		Name2ColIndex: map[string]int32{
			catalog.SystemSI_IVFFLAT_TblCol_Entries_version: 0,
			catalog.SystemSI_IVFFLAT_TblCol_Entries_id:      1,
			catalog.SystemSI_IVFFLAT_TblCol_Entries_pk:      2,
			catalog.SystemSI_IVFFLAT_TblCol_Entries_entry:   3,
			catalog.CPrimaryKeyColName:                      4,
		},
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{
				catalog.SystemSI_IVFFLAT_TblCol_Entries_version,
				catalog.SystemSI_IVFFLAT_TblCol_Entries_id,
				catalog.SystemSI_IVFFLAT_TblCol_Entries_pk,
			},
			PkeyColName: catalog.CPrimaryKeyColName,
		},
	}
	metadataReader := &fillRelationReader{fill: func(out *batch.Batch, mp *mpool.MPool) error {
		if err := vector.AppendBytes(out.Vecs[0], []byte("version"), false, mp); err != nil {
			return err
		}
		if err := vector.AppendBytes(out.Vecs[1], []byte("991"), false, mp); err != nil {
			return err
		}
		out.SetRowCount(1)
		return nil
	}}
	centroidReader := &fillRelationReader{fill: func(out *batch.Batch, mp *mpool.MPool) error {
		if err := vector.AppendFixed(out.Vecs[0], int64(991), false, mp); err != nil {
			return err
		}
		if err := vector.AppendFixed(out.Vecs[1], int64(0), false, mp); err != nil {
			return err
		}
		if err := vector.AppendArray(out.Vecs[2], []float32{0, 0}, false, mp); err != nil {
			return err
		}
		out.SetRowCount(1)
		return nil
	}}
	entriesReaders := make([]*fillRelationReader, max(1, parallelism))
	for shard := range entriesReaders {
		entriesReaders[shard] = &fillRelationReader{fill: func(out *batch.Batch, mp *mpool.MPool) error {
			entryPacker := types.NewPacker()
			defer entryPacker.Close()
			out.Vecs = append(out.Vecs, vector.NewVec(types.T_float64.ToType(), mp))
			for _, row := range []struct {
				pk  int64
				vec []float32
			}{{1, []float32{0, 0}}, {2, []float32{1, 0}}} {
				if parallelism > 1 && int(row.pk-1) != shard {
					continue
				}
				if err := vector.AppendFixed(out.Vecs[0], int64(991), false, mp); err != nil {
					return err
				}
				if err := vector.AppendFixed(out.Vecs[1], int64(0), false, mp); err != nil {
					return err
				}
				if err := vector.AppendFixed(out.Vecs[2], row.pk, false, mp); err != nil {
					return err
				}
				if err := vector.AppendArray(out.Vecs[3], row.vec, false, mp); err != nil {
					return err
				}
				entryPacker.Reset()
				entryPacker.EncodeInt64(991)
				entryPacker.EncodeInt64(0)
				entryPacker.EncodeInt64(row.pk)
				if err := vector.AppendBytes(out.Vecs[4], entryPacker.Bytes(), false, mp); err != nil {
					return err
				}
				if err := vector.AppendFixed(out.Vecs[5], float64((row.pk-1)*(row.pk-1)), false, mp); err != nil {
					return err
				}
			}
			out.SetRowCount(out.Vecs[0].Length())
			return nil
		}}
	}

	metadataRel := mock_frontend.NewMockRelation(ctrl)
	centroidRel := mock_frontend.NewMockRelation(ctrl)
	entriesRel := mock_frontend.NewMockRelation(ctrl)
	configureRelation := func(rel *mock_frontend.MockRelation, def *plan.TableDef, reader engine.Reader) {
		rel.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
		rel.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
		rel.EXPECT().BuildReaders(
			gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
			gomock.Any(), gomock.Any(), gomock.Any()).Return([]engine.Reader{reader}, nil).AnyTimes()
	}
	configureRelation(metadataRel, metadataDef, metadataReader)
	configureRelation(centroidRel, centroidDef, centroidReader)
	shards := make(map[*process.Process]int)
	ranges := make(chan int32, max(1, parallelism))
	entriesRel.EXPECT().GetTableDef(gomock.Any()).Return(entriesDef).AnyTimes()
	entriesRel.EXPECT().Ranges(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, param engine.RangesParam) (engine.RelData, error) {
		if len(identity) != 0 {
			require.Equal(t, identity[0].PartitionCount, param.Rsp.CNCNT)
			require.Equal(t, identity[0].PartitionIndex, param.Rsp.CNIDX)
			require.Equal(t, !identity[0].IsRemote, param.Rsp.IsLocalCN)
		} else {
			require.Equal(t, int32(max(1, parallelism)), param.Rsp.CNCNT)
			require.Equal(t, param.Rsp.CNIDX == 0, param.Rsp.IsLocalCN)
		}
		ranges <- param.Rsp.CNIDX
		return nil, nil
	}).Times(max(1, parallelism))
	entriesRel.EXPECT().BuildReaders(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
		gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, p *process.Process, _ *plan.Expr,
		_ engine.RelData, _ int, _ int, _ bool, _ engine.TombstoneApplyPolicy, hint engine.FilterHint) ([]engine.Reader, error) {
		if parallelism > 0 {
			require.NotNil(t, hint.BF)
			require.True(t, hint.BF.Exact())
		}
		return []engine.Reader{entriesReaders[shards[p]]}, nil
	}).Times(max(1, parallelism))
	eng.EXPECT().Database(gomock.Any(), "db", readTxn).Return(db, nil).AnyTimes()
	db.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, name string, _ any) (engine.Relation, error) {
			switch name {
			case "metadata_init":
				return metadataRel, nil
			case "centroids_init":
				return centroidRel, nil
			case "entries_init":
				return entriesRel, nil
			default:
				return nil, errors.New("unexpected relation " + name)
			}
		}).AnyTimes()

	spec := &plan.IndexSearchScan{
		Index: &plan.IndexDef{
			IndexAlgoParams: `{"lists":"1","op_type":"vector_l2_ops"}`,
			Parts:           []string{"embedding"},
		},
		SourceTable: &plan.ObjectRef{SchemaName: "db"},
		SourceTableDef: &plan.TableDef{
			Name: "source",
			Cols: []*plan.ColDef{
				{Name: "pk", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "embedding", Typ: plan.Type{Id: int32(types.T_array_float32), Width: 2}},
			},
			Name2ColIndex: map[string]int32{"pk": 0, "embedding": 1},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "pk"},
		},
		HiddenTables: []*plan.IndexHiddenTableRef{
			{Role: catalog.SystemSI_IVFFLAT_TblType_Metadata, Object: &plan.ObjectRef{ObjName: "metadata_init"}},
			{Role: catalog.SystemSI_IVFFLAT_TblType_Centroids, Object: &plan.ObjectRef{ObjName: "centroids_init"}},
			{Role: catalog.SystemSI_IVFFLAT_TblType_Entries, Object: &plan.ObjectRef{ObjName: "entries_init"}},
		},
		QueryPayload:     &plan.Expr{Typ: plan.Type{Id: int32(types.T_array_float32), Width: 2}},
		DistanceFunction: metric.DistFn_L2Distance,
	}
	r := &planReader{
		opts: ivfflatplan.ScanOptions{InitialProbeCount: 1},
		proc: proc,
		spec: spec,
		req: searchplugin.Request{
			QueryPayload:    types.ArrayToBytes([]float32{0, 0}),
			QueryType:       spec.QueryPayload.Typ,
			ResultLimit:     2,
			CandidateBudget: 2,
		},
		scanner: &relationScanner{proc: proc, ownsInMemory: true},
	}
	readers := []engine.Reader{r}
	var generation *planSearchGeneration
	if parallelism > 0 {
		keys := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		defer keys.Free(proc.Mp())
		require.NoError(t, vector.AppendFixedList(keys, []int64{1, 2}, nil, proc.Mp()))
		payload, err := keys.MarshalBinary()
		require.NoError(t, err)
		r.req.MembershipFilter, r.req.HasMembershipFilter, r.req.MembershipFilterRequired = testutil.RuntimeKeyPayload(t, payload), true, true
		r.req.CollectExplainDiagnostics = true
		if parallelism > 1 {
			r.req.Identity.Snapshot = &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 10}}
		}
		spec.ScanWork = &plan.IndexSearchScanWork{Rows: 2, Blocks: 2, Objects: 2, VectorBytesPerRow: 8}
		if len(identity) != 0 {
			r.req.Identity = identity[0]
		}
		readers, err = NewPlanReaders(proc, spec, r.req, parallelism)
		require.NoError(t, err)
		require.Len(t, readers, parallelism)
		require.Equal(t, 1, metadataReader.closed)
		require.Equal(t, 1, centroidReader.closed)
		require.Empty(t, ranges, "preparation must not open entries")
		generation = readers[0].(*planReader).generation
		for i, reader := range readers {
			rr := reader.(*planReader)
			shards[rr.proc] = i
			require.Same(t, generation, rr.generation)
			if len(identity) != 0 {
				require.Equal(t, identity[0].PartitionIndex, rr.scanner.partitionIndex)
				require.Equal(t, identity[0].PartitionCount, rr.scanner.partitionCount)
				require.Equal(t, !identity[0].IsRemote, rr.scanner.ownsInMemory)
				require.Equal(t, identity[0], rr.req.Identity)
			} else {
				require.Equal(t, int32(i), rr.scanner.partitionIndex)
				require.Equal(t, i == 0, rr.scanner.ownsInMemory)
				require.Equal(t, int32(0), rr.req.Identity.PartitionCount, "local shards do not change logical cache identity")
			}
			require.Same(t, r.req.MembershipFilter, rr.req.MembershipFilter)
			require.Same(t, generation.membership, rr.newSearchProcess().IvfMembershipFilterObject)
		}
	}
	defer func() {
		for _, reader := range readers {
			require.NoError(t, reader.Close())
		}
	}()
	results := make(chan []int64, len(readers))
	diagnostics := make(chan []*plan.Query, len(readers))
	var workers sync.WaitGroup
	for _, reader := range readers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			out := batch.NewWithSize(2)
			out.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			out.Vecs[1] = vector.NewVec(types.T_float64.ToType(), proc.Mp())
			defer out.Clean(proc.Mp())
			end, err := reader.Read(context.Background(), []string{"pkid", "score"}, nil, proc.Mp(), out)
			require.NoError(t, err)
			require.False(t, end)
			results <- append([]int64(nil), vector.MustFixedColWithTypeCheck[int64](out.Vecs[0])...)
			diagnostics <- reader.(*planReader).TakeExplainDiagnostics()
		}()
	}
	workers.Wait()
	close(results)
	close(diagnostics)
	var keys []int64
	for result := range results {
		keys = append(keys, result...)
	}
	slices.Sort(keys)
	require.Equal(t, []int64{1, 2}, keys)
	require.Equal(t, 1, metadataReader.closed)
	require.Equal(t, 1, centroidReader.closed)
	for _, reader := range entriesReaders {
		require.Equal(t, 1, reader.closed)
	}
	if generation != nil {
		var roundCount, executionCount int
		var executionSummary vectorindex.IvfExecutionDiagnostic
		for ds := range diagnostics {
			for _, diagnostic := range ds {
				if _, ok := vectorindex.DecodeIvfSearchRoundDiagnostic(diagnostic); ok {
					roundCount++
					continue
				}
				if execution, ok := vectorindex.DecodeIvfExecutionDiagnostic(diagnostic); ok {
					executionCount++
					executionSummary.Merge(execution)
				}
			}
		}
		require.Equal(t, 1, roundCount)
		require.Equal(t, len(readers), executionCount)
		logicalSearchCount := uint64(1)
		if len(identity) != 0 && identity[0].PartitionIndex != 0 {
			logicalSearchCount = 0
		}
		require.Equal(t, logicalSearchCount, executionSummary.SearchCount)
		require.Equal(t, uint64(len(readers)), executionSummary.ReaderCount)
		first := readers[0].(*planReader)
		childCtx, sharedCtx := first.proc.Ctx, generation.proc.Ctx
		require.NoError(t, first.Close())
		require.ErrorIs(t, childCtx.Err(), context.Canceled)
		if len(readers) > 1 {
			require.NoError(t, sharedCtx.Err())
			require.True(t, generation.membership.Valid())
		}
		for _, reader := range readers {
			require.NoError(t, reader.Close())
		}
		require.ErrorIs(t, sharedCtx.Err(), context.Canceled)
		require.NoError(t, proc.Ctx.Err())
		require.Nil(t, generation.membership)
	}
}

func TestNewPlanReaderOwnsItsExecutionState(t *testing.T) {
	require.Error(t, func() error {
		_, err := NewPlanReader(nil, nil, searchplugin.Request{})
		return err
	}())

	ctrl := gomock.NewController(t)
	proc := testutil.NewProc(t)
	proc.Base.TxnOperator = mock_frontend.NewMockTxnOperator(ctrl)
	proc.Base.SessionInfo.StorageEngine = mock_frontend.NewMockEngine(ctrl)
	_, err := NewPlanReader(proc, nil, searchplugin.Request{})
	require.ErrorContains(t, err, "missing source or index metadata")
	_, err = NewPlanReader(proc, &plan.IndexSearchScan{
		Index:       &plan.IndexDef{},
		SourceTable: &plan.ObjectRef{},
	}, searchplugin.Request{MembershipFilterRequired: true})
	require.ErrorContains(t, err, "required membership filter is unavailable")
	_, err = NewPlanReader(proc, &plan.IndexSearchScan{
		Index:       &plan.IndexDef{},
		SourceTable: &plan.ObjectRef{},
	}, searchplugin.Request{ResultLimit: 2, CandidateBudget: 1})
	require.ErrorContains(t, err, "candidate budget is smaller")
	reader, err := NewPlanReader(proc, &plan.IndexSearchScan{
		Index:       &plan.IndexDef{},
		SourceTable: &plan.ObjectRef{},
	}, searchplugin.Request{Identity: searchplugin.ScanIdentity{
		PartitionCount: 2,
		PartitionIndex: 1,
		IsRemote:       true,
	}})
	require.NoError(t, err)
	r := reader.(*planReader)
	require.False(t, r.scanner.ownsInMemory)
	r.SetOrderBy(nil)
	require.Nil(t, r.GetOrderBy())
	r.SetIndexParam(nil)
	r.SetFilterZM(objectio.ZoneMap{})
	require.NoError(t, r.Close())

	publisherID := uint32(42)
	reader, err = NewPlanReader(proc, &plan.IndexSearchScan{
		Index:       &plan.IndexDef{},
		SourceTable: &plan.ObjectRef{PubInfo: &plan.PubInfo{TenantId: 42}},
	}, searchplugin.Request{Identity: searchplugin.ScanIdentity{
		PhysicalAccountID: &publisherID,
		PartitionCount:    1,
	}})
	require.NoError(t, err)
	require.Equal(t, uint32(42), *reader.(*planReader).scanner.accountID)
	snapshotTS := &timestamp.Timestamp{PhysicalTime: 8}
	snapshotPublisherID := uint32(3)
	snapshotReader, err := NewPlanReader(proc, &plan.IndexSearchScan{
		Index:       &plan.IndexDef{},
		SourceTable: &plan.ObjectRef{PubInfo: &plan.PubInfo{TenantId: 3}},
		ScanSnapshot: &plan.Snapshot{
			TS:     &timestamp.Timestamp{PhysicalTime: 8},
			Tenant: &plan.SnapshotTenant{TenantID: 99},
		},
	}, searchplugin.Request{Identity: searchplugin.ScanIdentity{
		PhysicalAccountID: &snapshotPublisherID,
		Snapshot: &plan.Snapshot{
			TS:     snapshotTS,
			Tenant: &plan.SnapshotTenant{TenantID: 99},
		},
		PartitionCount: 1,
	}})
	require.NoError(t, err)
	snapshotPlanReader := snapshotReader.(*planReader)
	require.Equal(t, uint32(3), *snapshotPlanReader.scanner.accountID)
	require.Equal(t, int64(8), snapshotPlanReader.scanner.snapshot.TS.PhysicalTime)
}

func TestNewPlanReaderExecutionRouteOwnsMemory(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProc(t)
	proc.Base.TxnOperator = mock_frontend.NewMockTxnOperator(ctrl)
	proc.Base.SessionInfo.StorageEngine = mock_frontend.NewMockEngine(ctrl)
	for _, tc := range []struct {
		name         string
		count, index int32
		remote, owns bool
	}{
		{"local nonzero", 2, 1, false, true},
		{"remote zero", 2, 0, true, false},
		{"legacy local", 2, 0, false, true},
		{"legacy remote", 2, 1, true, false},
		{"single", 1, 0, false, true},
		{"replicated", 1, 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader, err := NewPlanReader(proc, &plan.IndexSearchScan{
				Index: &plan.IndexDef{}, SourceTable: &plan.ObjectRef{},
			}, searchplugin.Request{Identity: searchplugin.ScanIdentity{
				PartitionCount: tc.count, PartitionIndex: tc.index, IsRemote: tc.remote,
			}})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reader.Close()) })
			scanner := reader.(*planReader).scanner
			require.Equal(t, tc.owns, scanner.ownsInMemory)
			require.Equal(t, tc.index, scanner.partitionIndex)
		})
	}
}

// Centroid IDs reach ivfCentroidPrefixFilter ranked by distance to the query, not
// by value. Block pruning reads the prefix list's first and last element as the
// scan's lower and upper key bound (readutil/expr_filter.go), so publishing them
// in probe order makes the reader seek past centroids sorting below the nearest
// one and stop the scan at the last-listed one.
func TestIvfCentroidPrefixFilterPublishesSortedPrefixes(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	// Descending, so probe order is the exact reverse of value order.
	centroidIDs := []int64{900, 512, 77, 4, 1}
	filter, err := ivfCentroidPrefixFilter(context.Background(), mp, 3, centroidIDs, 4)
	require.NoError(t, err)

	fn := filter.GetF()
	require.NotNil(t, fn)
	require.Equal(t, function.PrefixInFunctionName, fn.Func.ObjName)
	require.Len(t, fn.Args, 2)

	literal := fn.Args[1].GetVec()
	require.NotNil(t, literal)

	published := vector.NewVec(types.T_any.ToType(), mp)
	defer published.Free(mp)
	require.NoError(t, published.UnmarshalBinary(literal.Data))

	// Every centroid must survive: the prefix set is the whole candidate set.
	require.Equal(t, len(centroidIDs), published.Length())
	require.Equal(t, int32(published.Length()), literal.Len)

	col, area := vector.MustVarlenaRawData(published)
	for i := 1; i < len(col); i++ {
		prev, cur := col[i-1].GetByteSlice(area), col[i].GetByteSlice(area)
		require.Negative(t, bytes.Compare(prev, cur),
			"prefix %d is not strictly greater than prefix %d", i, i-1)
	}

	// The pruning path never sorts, so the flag must state what is true.
	require.True(t, published.GetSorted())
}

// Sorting the prefixes also compacts them, so the published Len must describe the
// vector that was actually marshalled rather than the input slice. A Len that
// over-claims rows disagrees with the payload it labels.
func TestIvfCentroidPrefixFilterLenMatchesCompactedPayload(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	centroidIDs := []int64{7, 2, 7, 2, 5}
	filter, err := ivfCentroidPrefixFilter(context.Background(), mp, 1, centroidIDs, 4)
	require.NoError(t, err)

	literal := filter.GetF().Args[1].GetVec()
	require.NotNil(t, literal)

	published := vector.NewVec(types.T_any.ToType(), mp)
	defer published.Free(mp)
	require.NoError(t, published.UnmarshalBinary(literal.Data))

	// {7,2,7,2,5} carries three distinct centroids.
	require.Equal(t, 3, published.Length())
	require.Equal(t, int32(3), literal.Len)
	require.True(t, published.GetSorted())

	col, area := vector.MustVarlenaRawData(published)
	for i := 1; i < len(col); i++ {
		require.Negative(t, bytes.Compare(
			col[i-1].GetByteSlice(area), col[i].GetByteSlice(area)))
	}
}

// Storage Top-K is only chosen when a centroid restriction exists, so an empty
// set is a caller error rather than an unrestricted scan.
func TestIvfCentroidPrefixFilterRejectsEmptyCentroidSet(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	filter, err := ivfCentroidPrefixFilter(context.Background(), mp, 1, nil, 4)
	require.Error(t, err)
	require.Nil(t, filter)
}

// The IN centroid filter is the sibling of ivfCentroidPrefixFilter and takes the
// same distance-ranked input, so it must publish the same canonical membership
// set: sorted, compacted, and with Len describing the payload.
func TestIvfInInt64ExprPublishesSortedMembershipSet(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	left := ivfColExpr(1, plan.Type{Id: int32(types.T_int64)})
	expr, err := ivfInInt64Expr(context.Background(), mp, left, []int64{900, 7, 900, 42, 7})
	require.NoError(t, err)

	literal := expr.GetF().Args[1].GetVec()
	require.NotNil(t, literal)

	published := vector.NewVec(types.T_any.ToType(), mp)
	defer published.Free(mp)
	require.NoError(t, published.UnmarshalBinary(literal.Data))

	// {900,7,900,42,7} holds three distinct centroids.
	require.Equal(t, 3, published.Length())
	require.Equal(t, int32(3), literal.Len)
	require.True(t, published.GetSorted())

	col := vector.MustFixedColWithTypeCheck[int64](published)
	require.Equal(t, []int64{7, 42, 900}, col)
}

// relationKeep returns a selection bitmap freed when the test ends.
func relationKeep(t *testing.T, proc *process.Process) *bitmap.Bitmap {
	keep := new(bitmap.Bitmap)
	keep.Init(proc.Mp())
	t.Cleanup(keep.Free)
	return keep
}

// An all-lists entries scan without a membership reads the index version, applies the
// pushed-down filters before the storage Top-K, and returns that Top-K: an exact search
// over the entries that pass the filters.
func TestScanEntriesAllListsWithoutMembershipIsExactFilteredTopK(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	include, err := ivfFuncExpr(proc.Ctx, "=", ivfColExpr(4, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(1))
	require.NoError(t, err)
	scanner := &scriptedRelationScanner{}
	scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
		require.True(t, req.FilterBeforeTopK)
		require.NotNil(t, req.IndexParam.OrderBy[0].Expr)
		require.Contains(t, req.Columns, catalog.CPrimaryKeyColName)
		require.Len(t, req.BlockFilters, 1)
		prefix := req.BlockFilters[0].GetF()
		require.NotNil(t, prefix)
		require.Equal(t, function.PrefixEqualFunctionName, prefix.Func.ObjName)
		return executor.Result{Mp: mp}
	}
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RelationScanner = scanner
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{
		OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}},
	}
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)

	res, err := (&IvfflatSearchIndex[float32]{QuantMul: 1}).scanEntriesInDomain(
		sqlproc,
		idxcfg,
		vectorindex.IndexTableConfig{DbName: "db", EntriesTable: "entries"},
		[]float32{0, 0},
		4,
		nil,
		nil,
		[]*plan.Expr{include},
		3,
		true,
	)
	require.NoError(t, err)
	res.Close()
	require.Len(t, scanner.requests, 1)
}
