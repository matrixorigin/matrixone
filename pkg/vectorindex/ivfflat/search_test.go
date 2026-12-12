// Copyright 2022 Matrix Origin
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

package ivfflat

import (
	"context"
	"math"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/brute_force"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

// give blob
func mock_runSql(
	sqlproc *sqlexec.SqlProcess,
	sql string,
) (executor.Result, error) {
	return executor.Result{}, nil
}

func mock_runSql_parser_error(
	sqlproc *sqlexec.SqlProcess,
	sql string,
) (executor.Result, error) {
	return executor.Result{}, moerr.NewInternalErrorNoCtx("sql parser error")
}

func TestIvfflatSearchDoesNotAddRowPartitionFilterToEntriesSQL(t *testing.T) {
	oldRunSql := runSql
	defer func() { runSql = oldRunSql }()

	var statements []string
	runSql = func(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		statements = append(statements, sql)
		return executor.Result{}, nil
	}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{
		PartitionCnCnt: 2,
		PartitionCnIdx: 1,
	}

	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
	idxcfg.Ivfflat.Version = 7

	tblcfg := vectorindex.IndexTableConfig{
		DbName:       "db1",
		EntriesTable: "entries1",
	}
	idx := &IvfflatSearchIndex[float32]{Version: 7}

	_, _, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 1, 2}, vectorindex.RuntimeConfig{Limit: 4}, 1)
	require.NoError(t, err)
	require.Len(t, statements, 1)
	require.NotContains(t, statements[0], "crc32")
	require.NotContains(t, statements[0], "mod(")
	require.Contains(t, statements[0], "`__mo_index_centroid_fk_entry` IS NOT NULL")
	require.Contains(t, statements[0], "ORDER BY vec_dist LIMIT 4")
}

func TestIvfflatSearchDoesNotAddRowPartitionFilterToExactPkSQL(t *testing.T) {
	oldRunSql := runIvfExactSearch
	defer func() { runIvfExactSearch = oldRunSql }()

	var statement string
	runIvfExactSearch = func(sqlproc *sqlexec.SqlProcess, sql string, _ []byte) (executor.Result, error) {
		statement = sql
		return executor.Result{}, nil
	}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{
		PartitionCnCnt: 4,
		PartitionCnIdx: 3,
	}

	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
	idxcfg.Ivfflat.Version = 9

	tblcfg := vectorindex.IndexTableConfig{
		DbName:       "db1",
		EntriesTable: "entries1",
	}
	idx := &IvfflatSearchIndex[float32]{Version: 9}

	_, _, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 1, 2}, vectorindex.RuntimeConfig{Limit: 4, RuntimeFilterData: integerSearchKeys(t, m, 1, 2, 3)}, 1)
	require.NoError(t, err)
	require.Contains(t, statement, defines.IvfExactPkInName+"(`__mo_index_pri_col`, ?)")
	require.NotContains(t, statement, "crc32")
	require.NotContains(t, statement, "mod(")
	if gpumode.GpuMode {
		require.Contains(t, statement, "`__mo_index_centroid_fk_entry` IS NOT NULL")
	} else {
		require.NotContains(t, statement, "`__mo_index_centroid_fk_entry` IS NOT NULL")
		require.Contains(t, statement, "ORDER BY `__mo_index_centroid_fk_entry` IS NULL, vec_dist LIMIT 4")
	}
	// An exact chunk still qualifies the original range before its local LIMIT.
	sqlproc.IndexReaderParam.OrigFuncName = metric.DistFn_L2Distance
	sqlproc.IndexReaderParam.DistRange = &plan.DistRange{
		UpperBoundType: plan.BoundType_INCLUSIVE,
		UpperBound: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Value: &plan.Literal_Dval{Dval: 2},
		}}},
	}
	_, _, err = idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 1, 2}, vectorindex.RuntimeConfig{Limit: 4, RuntimeFilterData: integerSearchKeys(t, m, 1, 2)}, 1)
	require.NoError(t, err)
	if !gpumode.GpuMode {
		require.Contains(t, statement, "CASE WHEN l2_distance(")
		require.Contains(t, statement, " <= 2e+00 THEN ")
		require.Contains(t, statement, "ORDER BY vec_dist IS NULL, vec_dist LIMIT 4")
	}
	// Exact membership keeps its distance bound but never adds the round-only key.
	sqlproc.IndexReaderParam.OrderBy = []*plan.OrderBySpec{
		{Flag: plan.OrderBySpec_ASC}, {Flag: plan.OrderBySpec_ASC},
	}
	f64 := &IvfflatSearchIndex[float64]{Version: 9}
	_, _, err = f64.Search(sqlproc, idxcfg, tblcfg, []float64{0, 1, 2}, vectorindex.RuntimeConfig{Limit: 4, RuntimeFilterData: integerSearchKeys(t, m, 1, 2)}, 1)
	require.NoError(t, err)
	require.Contains(t, statement, "`__mo_index_centroid_fk_entry` IS NOT NULL")
	require.Contains(t, statement, " <= 2e+00 ORDER BY vec_dist LIMIT 4")
}

func integerSearchKeys(t *testing.T, mp *mpool.MPool, keys ...int64) *keycodec.KeyPayload {
	t.Helper()
	v := vector.NewVec(types.T_int64.ToType())
	defer v.Free(mp)
	require.NoError(t, vector.AppendFixedList(v, keys, nil, mp))
	encoded, err := v.MarshalBinary()
	require.NoError(t, err)
	return testutil.RuntimeKeyPayload(t, encoded)
}

func TestIvfflatSearchFloat32(t *testing.T) {
	runSql = mock_runSql

	var idxcfg vectorindex.IndexConfig
	var tblcfg vectorindex.IndexTableConfig

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
	idxcfg.Ivfflat.Dimensions = 3

	v := []float32{0, 1, 2}
	rt := vectorindex.RuntimeConfig{Limit: 1}

	s := &IvfflatSearch[float32]{
		Idxcfg: idxcfg,
		Tblcfg: tblcfg,
		Index:  &IvfflatSearchIndex[float32]{},
	}

	// 1. Test with nil/empty results (no centroids loaded)
	outKeys := make([]int64, 1)
	outDists := make([]float32, 1)
	err := s.SearchFloat32(sqlproc, v, rt, outKeys, outDists)
	require.NoError(t, err)

	// Since we are mocking everything, we can't easily run a full Ivf search without more mocks
	// But we've verified it doesn't crash on nil keys and calls the underlying Search.
}

func TestIvfflatSearchFloat32_BadQueryType(t *testing.T) {
	runSql = mock_runSql

	var idxcfg vectorindex.IndexConfig
	var tblcfg vectorindex.IndexTableConfig

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
	idxcfg.Ivfflat.Dimensions = 3

	rt := vectorindex.RuntimeConfig{Limit: 1}

	s := &IvfflatSearch[float32]{
		Idxcfg: idxcfg,
		Tblcfg: tblcfg,
		Index:  &IvfflatSearchIndex[float32]{},
	}

	// non-[]float32 query → Search returns error and SearchFloat32 propagates it
	err := s.SearchFloat32(sqlproc, "wrong", rt, nil, nil)
	require.Error(t, err)
}

func TestIvfSearchRace(t *testing.T) {

	runSql = mock_runSql

	var idxcfg vectorindex.IndexConfig
	var tblcfg vectorindex.IndexTableConfig

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)

	v := []float32{0, 1, 2}
	rt := vectorindex.RuntimeConfig{}

	idx := &IvfflatSearchIndex[float32]{}

	_, _, err := idx.Search(sqlproc, idxcfg, tblcfg, v, rt, 4)
	require.Nil(t, err)

}

func TestIvfSearchParserError(t *testing.T) {

	runSql = mock_runSql_parser_error

	var idxcfg vectorindex.IndexConfig
	var tblcfg vectorindex.IndexTableConfig

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)

	v := []float32{0, 1, 2}
	rt := vectorindex.RuntimeConfig{}

	idx := &IvfflatSearchIndex[float32]{}

	_, _, err := idx.Search(sqlproc, idxcfg, tblcfg, v, rt, 4)
	require.NotNil(t, err)
}

func TestIvfSearchSQLIncludesRequestedColumnsAndPushdown(t *testing.T) {
	oldRunSQL := runSql
	defer func() {
		runSql = oldRunSQL
	}()

	var capturedSQL string
	runSql = func(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		capturedSQL = sql
		require.Nil(t, sqlproc.IvfMembershipFilter)

		bat := batch.NewWithSize(4)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_float64.ToType())
		bat.Vecs[2] = vector.NewVec(types.T_int32.ToType())
		bat.Vecs[3] = vector.NewVec(types.T_bool.ToType())

		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(42), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(1.25), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], int32(7), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[3], true, false, sqlproc.Proc.Mp()))
		bat.SetRowCount(1)

		return executor.Result{Mp: sqlproc.Proc.Mp(), Batches: []*batch.Batch{bat}}, nil
	}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", m)

	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)

	tblcfg := vectorindex.IndexTableConfig{
		DbName:             "test_db",
		EntriesTable:       "test_entries",
		IncludeColumns:     []string{"rank", "flag"},
		IncludeColumnTypes: []int32{int32(types.T_int32), int32(types.T_bool)},
	}

	rt := vectorindex.RuntimeConfig{
		Limit:                   5,
		Probe:                   1,
		OrigFuncName:            "l2_distance",
		RequestedIncludeColumns: []string{"rank", "flag"},
		PushdownFilterSQL:       "`__mo_index_include_flag` = true",
		IncludeResult:           &vectorindex.IvfIncludeResult{},
		SearchCursor:            &vectorindex.IvfSearchCursor{},
		SearchRoundLimit:        3,
	}

	idx := &IvfflatSearchIndex[float32]{Version: 7}
	sqlproc := sqlexec.NewSqlProcess(proc)

	keys, distances, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 0, 0}, rt, 4)
	require.NoError(t, err)

	require.Contains(t, capturedSQL, "__mo_index_include_rank")
	require.Contains(t, capturedSQL, "__mo_index_include_flag")
	require.Contains(t, capturedSQL, "AND `__mo_index_include_flag` = true")
	require.Contains(t, capturedSQL, "vecf32_from_base64")
	require.Contains(t, capturedSQL, "LIMIT 3")

	require.Equal(t, []any{int64(42)}, keys.([]any))
	require.Equal(t, []float64{1.25}, distances)
	require.Equal(t, []string{"rank", "flag"}, rt.IncludeResult.ColNames)
	require.Equal(t, []any{int32(7)}, rt.IncludeResult.Data["rank"])
	require.Equal(t, []any{true}, rt.IncludeResult.Data["flag"])
	require.Equal(t, []bool{false}, rt.IncludeResult.Nulls["rank"])
	require.Equal(t, []bool{false}, rt.IncludeResult.Nulls["flag"])
	require.Equal(t, uint(0), rt.SearchCursor.NextBucketOffset)
	require.Equal(t, uint(1), rt.SearchCursor.CurrentBucketCount)
	require.Equal(t, uint(1), rt.SearchCursor.Round)
}

func TestBuildSearchRoundSQLQuotesIdentifiers(t *testing.T) {
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
	tblcfg := vectorindex.IndexTableConfig{
		DbName:       "db`name",
		EntriesTable: "entries`table",
	}
	idx := &IvfflatSearchIndex[float32]{}

	sql, err := idx.buildSearchRoundSQL(idxcfg, tblcfg, []float32{1, 2, 3}, []int64{4}, 7, []string{"payload`col"}, "", nil, 5)
	require.NoError(t, err)

	require.Contains(t, sql, sqlquote.QualifiedIdent("db`name", "entries`table"))
	require.Contains(t, sql, sqlquote.Ident(catalog.SystemSI_IVFFLAT_IncludeColPrefix+"payload`col"))
	require.Contains(t, sql, sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_entry))
	require.NotContains(t, sql, "`db`name`")
	require.NotContains(t, sql, "`"+catalog.SystemSI_IVFFLAT_IncludeColPrefix+"payload`col`")

}

func TestIvfSearchIncludeModePreservesNullFlagsAndPushesIsNullFilter(t *testing.T) {
	oldRunSQL := runSql
	defer func() {
		runSql = oldRunSQL
	}()

	var capturedSQL string
	runSql = func(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		capturedSQL = sql

		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		bat.Vecs[1] = vector.NewVec(types.T_float64.ToType())
		bat.Vecs[2] = vector.NewVec(types.T_int32.ToType())

		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(42), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(1.25), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], int32(0), true, sqlproc.Proc.Mp()))
		bat.SetRowCount(1)

		return executor.Result{Mp: sqlproc.Proc.Mp(), Batches: []*batch.Batch{bat}}, nil
	}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", m)

	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)

	tblcfg := vectorindex.IndexTableConfig{
		DbName:             "test_db",
		EntriesTable:       "test_entries",
		IncludeColumns:     []string{"rank"},
		IncludeColumnTypes: []int32{int32(types.T_int32)},
	}

	rt := vectorindex.RuntimeConfig{
		Limit:                   5,
		Probe:                   1,
		OrigFuncName:            "l2_distance",
		RequestedIncludeColumns: []string{"rank"},
		PushdownFilterSQL:       "`__mo_index_include_rank` IS NULL",
		IncludeResult:           &vectorindex.IvfIncludeResult{},
		SearchCursor:            &vectorindex.IvfSearchCursor{},
		SearchRoundLimit:        3,
	}

	idx := &IvfflatSearchIndex[float32]{Version: 7}
	sqlproc := sqlexec.NewSqlProcess(proc)

	keys, distances, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 0, 0}, rt, 4)
	require.NoError(t, err)

	require.Contains(t, capturedSQL, "AND `__mo_index_include_rank` IS NULL")
	require.Equal(t, []any{int64(42)}, keys.([]any))
	require.Equal(t, []float64{1.25}, distances)
	require.Equal(t, []any{nil}, rt.IncludeResult.Data["rank"])
	require.Equal(t, []bool{true}, rt.IncludeResult.Nulls["rank"])
}

func TestSortAndLimitExactResultsKeepsIncludeNullsAligned(t *testing.T) {
	keys := []any{int64(1), int64(2)}
	distances := []float64{2, 1}
	includeCols := []string{"rank"}
	includeData := map[string][]any{"rank": {nil, int32(9)}}
	includeNulls := map[string][]bool{"rank": {true, false}}

	sortedKeys, sortedDistances, sortedInclude, sortedNulls := sortAndLimitExactResults(
		keys,
		distances,
		includeCols,
		includeData,
		includeNulls,
		2,
	)

	require.Equal(t, []any{int64(2), int64(1)}, sortedKeys)
	require.Equal(t, []float64{1, 2}, sortedDistances)
	require.Equal(t, []any{int32(9), nil}, sortedInclude["rank"])
	require.Equal(t, []bool{false, true}, sortedNulls["rank"])
}

func TestIvfSearchSequentialCallsDoNotLeakQueryScopedRuntimeState(t *testing.T) {
	oldRunSQL := runSql
	defer func() {
		runSql = oldRunSQL
	}()

	var capturedSQL []string
	runSql = func(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		capturedSQL = append(capturedSQL, sql)

		switch len(capturedSQL) {
		case 1:
			bat := batch.NewWithSize(3)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
			bat.Vecs[1] = vector.NewVec(types.T_float64.ToType())
			bat.Vecs[2] = vector.NewVec(types.T_int32.ToType())

			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(7), false, sqlproc.Proc.Mp()))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(0.25), false, sqlproc.Proc.Mp()))
			require.NoError(t, vector.AppendFixed(bat.Vecs[2], int32(9), false, sqlproc.Proc.Mp()))
			bat.SetRowCount(1)
			return executor.Result{Mp: sqlproc.Proc.Mp(), Batches: []*batch.Batch{bat}}, nil
		case 2:
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
			bat.Vecs[1] = vector.NewVec(types.T_float64.ToType())

			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(8), false, sqlproc.Proc.Mp()))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(0.5), false, sqlproc.Proc.Mp()))
			bat.SetRowCount(1)
			return executor.Result{Mp: sqlproc.Proc.Mp(), Batches: []*batch.Batch{bat}}, nil
		default:
			return executor.Result{}, moerr.NewInternalErrorNoCtx("unexpected extra Search call")
		}
	}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", m)

	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)

	tblcfg := vectorindex.IndexTableConfig{
		DbName:             "test_db",
		EntriesTable:       "test_entries",
		IncludeColumns:     []string{"rank"},
		IncludeColumnTypes: []int32{int32(types.T_int32)},
	}

	idx := &IvfflatSearchIndex[float32]{Version: 9}
	sqlproc := sqlexec.NewSqlProcess(proc)

	rt1 := vectorindex.RuntimeConfig{
		Limit:                   4,
		Probe:                   1,
		OrigFuncName:            "l2_distance",
		RequestedIncludeColumns: []string{"rank"},
		PushdownFilterSQL:       "`__mo_index_include_rank` > 3",
		IncludeResult:           &vectorindex.IvfIncludeResult{},
		SearchCursor:            &vectorindex.IvfSearchCursor{},
		SearchRoundLimit:        2,
	}
	keys1, distances1, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 0, 0}, rt1, 4)
	require.NoError(t, err)

	rt2 := vectorindex.RuntimeConfig{
		Limit:         4,
		Probe:         1,
		OrigFuncName:  "l2_distance",
		IncludeResult: &vectorindex.IvfIncludeResult{},
		SearchCursor:  &vectorindex.IvfSearchCursor{},
	}
	keys2, distances2, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 0, 0}, rt2, 4)
	require.NoError(t, err)

	require.Len(t, capturedSQL, 2)
	require.Contains(t, capturedSQL[0], "__mo_index_include_rank")
	require.Contains(t, capturedSQL[0], "AND `__mo_index_include_rank` > 3")
	require.NotContains(t, capturedSQL[1], "__mo_index_include_rank")
	require.NotContains(t, capturedSQL[1], " > 3")

	require.Equal(t, []any{int64(7)}, keys1.([]any))
	require.Equal(t, []float64{0.25}, distances1)
	require.Equal(t, []string{"rank"}, rt1.IncludeResult.ColNames)
	require.Equal(t, []any{int32(9)}, rt1.IncludeResult.Data["rank"])
	require.Equal(t, []bool{false}, rt1.IncludeResult.Nulls["rank"])
	require.Equal(t, uint(1), rt1.SearchCursor.Round)

	require.Equal(t, []any{int64(8)}, keys2.([]any))
	require.Equal(t, []float64{0.5}, distances2)
	require.Empty(t, rt2.IncludeResult.ColNames)
	require.Empty(t, rt2.IncludeResult.Data)
	require.Empty(t, rt2.IncludeResult.Nulls)
	require.Equal(t, uint(1), rt2.SearchCursor.Round)
}

func TestExactPKSearchRespectsExplicitPreProbe(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := sqlexec.NewSqlProcess(testutil.NewProcessWithMPool(t, "", mp))
	proc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{UseMembershipFilter: true, MustApply: true}}
	cfg := vectorindex.IndexConfig{}
	cfg.Ivfflat.Lists = 2
	cfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	centroids, err := brute_force.NewCpuBruteForceIndex(
		[][]float32{{0, 0}, {10, 0}}, 2, metric.Metric_L2sqDistance, 4)
	require.NoError(t, err)
	idx := &IvfflatSearchIndex[float32]{Version: 1, Centroids: centroids}
	t.Cleanup(idx.Destroy)
	old := runIvfExactSearch
	t.Cleanup(func() { runIvfExactSearch = old })
	keys := make([]string, keycodec.SmallMembershipKeyRows+1)
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}
	for _, tc := range []struct {
		fixed bool
		probe uint
		x     float32
		rows  int
		want  string
	}{
		{true, 1, 10, 101, "IN (1)"},
		{false, 1, 10, 101, ""},
		{true, 1, 0, 101, "IN (0)"},
		{true, 2, 0, 101, ""},
		{true, 1, 10, 100, ""},
		{true, 1, float32(math.NaN()), 101, ""},
	} {
		var chunks [][]byte
		for _, part := range [][]string{keys[:50], keys[50:tc.rows]} {
			vec := testutil.MakeVarcharVector(part, nil, mp)
			data, err := vec.MarshalBinary()
			vec.Free(mp)
			require.NoError(t, err)
			chunks = append(chunks, data)
		}
		domain, err := keycodec.NewKeyPayload(t.Context(), chunks, 0, nil)
		require.NoError(t, err)
		rt := vectorindex.RuntimeConfig{Probe: tc.probe, Limit: 3, FixedPreProbe: tc.fixed,
			RuntimeFilterData: domain, SearchCursor: &vectorindex.IvfSearchCursor{}}
		calls := 0
		runIvfExactSearch = func(_ *sqlexec.SqlProcess, sql string, encoded []byte) (executor.Result, error) {
			require.Equal(t, chunks[calls], encoded)
			calls++
			require.Contains(t, sql, defines.IvfExactPkInName+"(`__mo_index_pri_col`, ?)")
			if tc.want != "" {
				require.Contains(t, sql, "`__mo_index_centroid_fk_id` "+tc.want)
			} else {
				require.NotContains(t, sql, "`__mo_index_centroid_fk_id` IN")
			}
			return executor.Result{}, nil
		}
		got, _, err := idx.Search(proc, cfg, vectorindex.IndexTableConfig{}, []float32{tc.x, 0}, rt, 1)
		domain.Release()
		require.NoError(t, err)
		require.Empty(t, got)
		require.True(t, rt.SearchCursor.Exhausted)
		if math.IsNaN(float64(tc.x)) {
			require.Zero(t, calls)
		} else {
			require.Equal(t, 2, calls)
		}
	}
}

func TestRequiredExactBatchesPublishOnlyGlobalTopK(t *testing.T) {
	oldRunSQL := runIvfExactSearch
	t.Cleanup(func() { runIvfExactSearch = oldRunSQL })
	for _, failSecond := range []bool{false, true} {
		mp := mpool.MustNewZero()
		sqlproc := sqlexec.NewSqlProcess(testutil.NewProcessWithMPool(t, "", mp))
		sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{UseMembershipFilter: true, MustApply: true}}
		chunks := make([][]byte, 0, 2)
		for _, key := range []string{"first", "second"} {
			vec := testutil.MakeVarcharVector([]string{key}, nil, mp)
			data, err := vec.MarshalBinary()
			vec.Free(mp)
			require.NoError(t, err)
			chunks = append(chunks, data)
		}
		domain, err := keycodec.NewKeyPayload(t.Context(), chunks, 0, nil)
		require.NoError(t, err)
		t.Cleanup(domain.Release)
		rt := vectorindex.RuntimeConfig{
			Limit: 1, Probe: 1, OrigFuncName: "l2_distance", RuntimeFilterData: domain,
			RequestedIncludeColumns: []string{"label"}, IncludeResult: &vectorindex.IvfIncludeResult{},
			SearchCursor: &vectorindex.IvfSearchCursor{RankedCentroidIDs: []int64{1}},
		}
		calls := 0
		runIvfExactSearch = func(p *sqlexec.SqlProcess, sql string, encoded []byte) (executor.Result, error) {
			calls++
			require.Contains(t, sql, "vec_dist LIMIT 1")
			var candidates vector.Vector
			require.NoError(t, candidates.UnmarshalBinary(encoded))
			defer candidates.Free(nil)
			pk, score := candidates.GetStringAt(0), 10.0
			if calls == 2 {
				require.Equal(t, "second", pk)
				if failSecond {
					return executor.Result{}, context.Canceled
				}
				score = 1.0
			}
			mp := p.Proc.Mp()
			b := batch.NewWithSize(3)
			b.Vecs[0] = testutil.MakeVarcharVector([]string{pk}, nil, mp)
			b.Vecs[1] = testutil.MakeFloat64Vector([]float64{score}, nil, mp)
			b.Vecs[2] = testutil.MakeInt32Vector([]int32{7}, nil, mp)
			if calls == 2 {
				b.Vecs[2].GetNulls().Add(0)
			}
			b.SetRowCount(1)
			return executor.Result{Mp: mp, Batches: []*batch.Batch{b}}, nil
		}
		idx := &IvfflatSearchIndex[float32]{Version: 1}
		cfg := vectorindex.IndexConfig{}
		cfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
		got, distances, err := idx.Search(sqlproc, cfg, vectorindex.IndexTableConfig{IncludeColumns: []string{"label"}}, []float32{0, 0}, rt, 1)
		require.Equal(t, 2, calls)
		if failSecond {
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, got)
			require.Nil(t, distances)
			require.Empty(t, rt.IncludeResult.Data)
			require.False(t, rt.SearchCursor.Exhausted)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, []any{[]byte("second")}, got)
		require.Equal(t, []float64{1}, distances)
		require.Equal(t, []any{nil}, rt.IncludeResult.Data["label"])
		require.Equal(t, []bool{true}, rt.IncludeResult.Nulls["label"])
		require.True(t, rt.SearchCursor.Exhausted)
	}
}

func TestBuildActiveCentroidIDsUsesNonOverlappingBucketSlices(t *testing.T) {
	cursor := &vectorindex.IvfSearchCursor{
		RankedCentroidIDs: []int64{11, 22, 33, 44, 55},
	}

	first := buildActiveCentroidIDs(cursor, 2)
	require.Equal(t, []int64{11, 22}, first)
	require.Equal(t, uint(0), cursor.NextBucketOffset)
	require.Equal(t, uint(2), cursor.CurrentBucketCount)
	require.False(t, cursor.Exhausted)

	cursor.Round = 1
	cursor.NextBucketOffset = 2
	cursor.CurrentBucketCount = 2
	second := buildActiveCentroidIDs(cursor, 2)
	require.Equal(t, []int64{33, 44}, second)
	require.Equal(t, uint(2), cursor.NextBucketOffset)
	require.Equal(t, uint(2), cursor.CurrentBucketCount)
	require.False(t, cursor.Exhausted)

	cursor.Round = 2
	cursor.NextBucketOffset = 4
	cursor.CurrentBucketCount = 2
	third := buildActiveCentroidIDs(cursor, 2)
	require.Equal(t, []int64{55}, third)
	require.Equal(t, uint(4), cursor.NextBucketOffset)
	require.Equal(t, uint(1), cursor.CurrentBucketCount)
	require.True(t, cursor.Exhausted)
}

// TestSearchIntoUnsupported covers the SearchInto stub (ivfflat has not migrated to the
// box-free SearchOutput path yet; it must report "not supported", not silently no-op).
func TestSearchIntoUnsupported(t *testing.T) {
	require.ErrorContains(t, (&IvfflatSearch[float32]{}).SearchInto(nil, nil, vectorindex.RuntimeConfig{}, nil), "not supported")
}

func TestCentroidCutoffUsesIDOrder(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	proc := sqlexec.NewSqlProcess(testutil.NewProcessWithMPool(t, "", mp))
	proc.Proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return int8(0), nil })
	cfg := vectorindex.IndexConfig{}
	cfg.Ivfflat.Lists = 3
	cfg.Ivfflat.Dimensions = 2
	cfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	idx := &IvfflatSearchIndex[float32]{}
	query := []float32{0, 0}
	empty, err := idx.findCentroids(proc, query, cfg, 2, 1)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, empty)

	previous := runSql
	t.Cleanup(func() { runSql = previous })
	for _, ids := range [][]int64{{0, 1, 2}, {2, 1, 0}} {
		runSql = func(*sqlexec.SqlProcess, string) (executor.Result, error) {
			centroids := [][]float32{{1, 1}, {-1, -1}, {1, 0}}
			res := executor.Result{Mp: mp}
			for _, id := range ids {
				bat := batch.NewWithSize(2)
				bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
				bat.Vecs[1] = vector.NewVec(types.T_array_float32.ToType())
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], id, false, mp))
				require.NoError(t, vector.AppendBytes(bat.Vecs[1], types.ArrayToBytes(centroids[id]), false, mp))
				bat.SetRowCount(1)
				res.Batches = append(res.Batches, bat)
			}
			return res, nil
		}
		func() {
			require.NoError(t, idx.LoadCentroids(proc, cfg, vectorindex.IndexTableConfig{}, 1))
			defer idx.Destroy()
			want := []int64{2, 0, 1}
			for _, k := range []uint{2, 1, 3} {
				got, err := idx.findCentroids(proc, query, cfg, k, 1)
				require.NoError(t, err)
				require.Equal(t, want[:k], got)
			}
			got, err := idx.rankCentroids(proc, query, cfg)
			require.NoError(t, err)
			require.Equal(t, want, got)
		}()
	}
	require.Zero(t, mp.CurrNB())
}

func TestNaNQueryHasNoCentroidProbes(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcess(t))
	cfg := vectorindex.IndexConfig{}
	cfg.Ivfflat.Lists = 2
	cfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	centroids, err := brute_force.NewCpuBruteForceIndex(
		[][]float32{{0, 0}, {1, 0}}, 2, metric.Metric_L2sqDistance, 4)
	require.NoError(t, err)
	idx := &IvfflatSearchIndex[float32]{Centroids: centroids}
	t.Cleanup(idx.Destroy)
	query := []float32{float32(math.NaN()), 0}
	for _, probe := range []uint{1, 2} {
		got, err := idx.findCentroids(proc, query, cfg, probe, 0)
		require.NoError(t, err)
		require.Empty(t, got)
	}
	previous := runSql
	t.Cleanup(func() { runSql = previous })
	runSql = func(*sqlexec.SqlProcess, string) (executor.Result, error) {
		t.Fatal("NaN probe must not issue an entries query")
		return executor.Result{}, nil
	}
	cursor := &vectorindex.IvfSearchCursor{}
	keys, distances, err := idx.Search(proc, cfg, vectorindex.IndexTableConfig{}, query,
		vectorindex.RuntimeConfig{Limit: 1, Probe: 2, SearchCursor: cursor}, 0)
	require.NoError(t, err)
	require.Empty(t, keys)
	require.Empty(t, distances)
	require.True(t, cursor.Exhausted)
}

func TestExactSearchRejectsRawRankScores(t *testing.T) {
	var rawScores []float64
	idx := &IvfflatSearchIndex[float32]{}
	keys, distances, err := idx.searchExact(nil, vectorindex.IndexConfig{}, vectorindex.IndexTableConfig{}, nil,
		vectorindex.RuntimeConfig{RawRankScores: &rawScores}, nil, 1)
	require.ErrorContains(t, err, "exact search does not support raw rank scores")
	require.Empty(t, keys)
	require.Empty(t, distances)
	require.Empty(t, rawScores)
}
