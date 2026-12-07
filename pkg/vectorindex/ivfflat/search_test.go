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
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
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
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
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
	require.Contains(t, statements[0], "ORDER BY vec_dist LIMIT 4")
}

func TestIvfflatSearchDoesNotAddRowPartitionFilterToExactPkSQL(t *testing.T) {
	oldRunSql := runSql
	defer func() { runSql = oldRunSql }()

	var statement string
	runSql = func(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		statement = sql
		return executor.Result{}, nil
	}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.ExactPkFilter = "1,2,3"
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

	_, _, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 1, 2}, vectorindex.RuntimeConfig{Limit: 4}, 1)
	require.NoError(t, err)
	require.Contains(t, statement, "`__mo_index_pri_col` IN (1,2,3)")
	require.NotContains(t, statement, "crc32")
	require.NotContains(t, statement, "mod(")
	require.False(t, strings.Contains(statement, "ORDER BY vec_dist"), statement)
}

func TestIvfflatSearchExactPkWindowCoversEveryList(t *testing.T) {
	oldRunSql := runSql
	defer func() { runSql = oldRunSql }()
	var statement string
	runSql = func(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		statement = sql
		return executor.Result{}, nil
	}

	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
	idxcfg.Ivfflat.Version = 9
	tblcfg := vectorindex.IndexTableConfig{DbName: "db1", EntriesTable: "entries1"}
	search := func(exactPkFilter string) *vectorindex.IvfSearchCursor {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		sqlproc := sqlexec.NewSqlProcess(proc)
		sqlproc.ExactPkFilter = exactPkFilter
		cursor := &vectorindex.IvfSearchCursor{RankedCentroidIDs: []int64{10, 20, 30, 40, 50}}
		idx := &IvfflatSearchIndex[float32]{Version: 9}
		_, _, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 1, 2},
			vectorindex.RuntimeConfig{Limit: 4, Probe: 2, SearchCursor: cursor, IvfRoutePrepared: true}, 1)
		require.NoError(t, err)
		return cursor
	}

	// nprobe lists: the window is the two nearest lists
	cursor := search("")
	require.Contains(t, statement, "IN (10,20)")
	require.Equal(t, uint(0), cursor.NextBucketOffset)
	require.Equal(t, uint(2), cursor.CurrentBucketCount)
	require.False(t, cursor.Exhausted)

	// an exact primary-key set reads every list in one round: the window is every list
	cursor = search("1,2,3")
	require.Contains(t, statement, "`__mo_index_pri_col` IN (1,2,3)")
	require.Equal(t, uint(0), cursor.NextBucketOffset)
	require.Equal(t, uint(5), cursor.CurrentBucketCount)
	require.True(t, cursor.Exhausted)
}

func TestIvfflatSearchFloat32(t *testing.T) {
	runSql = mock_runSql

	var idxcfg vectorindex.IndexConfig
	var tblcfg vectorindex.IndexTableConfig

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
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
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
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

// TestIvfflatEmptyGeneration: a loaded generation whose centroids table holds only the single
// NULL-vector placeholder row (an empty index, or the async-build window before the real
// centroids are written) reports EmptyGeneration -> true, so the cache does not retain the
// bucket-1-only routing model that pins stale results on one CN (#29011). A generation with a
// real centroid, and a not-yet-loaded search, report false.
func TestIvfflatEmptyGeneration(t *testing.T) {
	poolTag := t.Name()
	t.Cleanup(func() { require.Equal(t, "[]", mpool.ReportMemUsage(poolTag)) })
	mp := mpool.MustNew(poolTag)
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	t.Cleanup(func() {
		require.NotEqual(t, "[]", mpool.ReportMemUsage(poolTag), "shared pool must survive index, process and file-service cleanup")
	})

	load := func(id int64, isNull bool) *IvfflatSearch[float32] {
		proc := testutil.NewProcessWithMPool(t, "", mp)
		sqlproc := sqlexec.NewSqlProcess(proc)
		sqlproc.RelationScanner = &scriptedRelationScanner{run: func(req sqlexec.RelationScanRequest) executor.Result {
			bat := batch.NewWithSize(3)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			bat.Vecs[2] = vector.NewVec(types.New(types.T_array_float32, 2, 0), proc.Mp())
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(7), false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], id, false, mp))
			require.NoError(t, vector.AppendArray(bat.Vecs[2], []float32{0, 0}, isNull, mp))
			bat.SetRowCount(1)
			return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
		}}
		idxcfg := vectorindex.IndexConfig{}
		idxcfg.Ivfflat.Lists = 1
		idxcfg.Ivfflat.Version = 7
		idxcfg.Ivfflat.Dimensions = 2
		idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
		idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
		s := &IvfflatSearch[float32]{
			Idxcfg:        idxcfg,
			Tblcfg:        vectorindex.IndexTableConfig{DbName: "db", IndexTable: "centroids"},
			ThreadsSearch: 1,
		}
		require.NoError(t, s.Load(sqlproc))
		return s
	}

	// Not loaded: nothing to evict.
	require.False(t, (&IvfflatSearch[float32]{}).EmptyGeneration())

	// Empty: only the NULL placeholder (id=1) -> LoadCentroids leaves Centroids nil.
	empty := load(1, true)
	t.Cleanup(empty.Destroy)
	require.NotNil(t, empty.Index)
	require.Nil(t, empty.Index.Centroids)
	require.True(t, empty.EmptyGeneration())

	// Built: a real centroid (id=0) -> Centroids non-nil.
	full := load(0, false)
	t.Cleanup(full.Destroy)
	require.NotNil(t, full.Index)
	require.NotNil(t, full.Index.Centroids)
	require.False(t, full.EmptyGeneration())
}

func TestIvfSearchRace(t *testing.T) {

	runSql = mock_runSql

	var idxcfg vectorindex.IndexConfig
	var tblcfg vectorindex.IndexTableConfig

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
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
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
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
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), sqlproc.Proc.Mp())
		bat.Vecs[1] = vector.NewVec(types.T_float64.ToType(), sqlproc.Proc.Mp())
		bat.Vecs[2] = vector.NewVec(types.T_int32.ToType(), sqlproc.Proc.Mp())
		bat.Vecs[3] = vector.NewVec(types.T_bool.ToType(), sqlproc.Proc.Mp())

		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(42), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(1.25), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], int32(7), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[3], true, false, sqlproc.Proc.Mp()))
		bat.SetRowCount(1)

		return executor.Result{Mp: sqlproc.Proc.Mp(), Batches: []*batch.Batch{bat}}, nil
	}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)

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

func TestIvfSearchFloat64Overflow(t *testing.T) {
	oldRunSQL := runSql
	defer func() { runSql = oldRunSQL }()

	// The entries SQL computes the distance in float32, so a float64 base whose distance
	// overflows saturates to +/-Inf. Serving that would silently corrupt the value, Top-K order,
	// and any outer predicate (#29040 / #29050), so Search must fail fast.
	runSql = func(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), sqlproc.Proc.Mp())
		bat.Vecs[1] = vector.NewVec(types.T_float64.ToType(), sqlproc.Proc.Mp())
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(42), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], math.Inf(1), false, sqlproc.Proc.Mp()))
		bat.SetRowCount(1)
		return executor.Result{Mp: sqlproc.Proc.Mp(), Batches: []*batch.Batch{bat}}, nil
	}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
	tblcfg := vectorindex.IndexTableConfig{DbName: "test_db", EntriesTable: "test_entries"}
	rt := vectorindex.RuntimeConfig{
		Limit:            5,
		Probe:            1,
		OrigFuncName:     "l2_distance",
		SearchCursor:     &vectorindex.IvfSearchCursor{},
		SearchRoundLimit: 3,
	}

	idx := &IvfflatSearchIndex[float64]{Version: 7}
	_, _, err := idx.Search(sqlproc, idxcfg, tblcfg, []float64{0, 0, 0}, rt, 4)
	require.Error(t, err)
}

func TestBuildSearchRoundSQLQuotesIdentifiers(t *testing.T) {
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
	tblcfg := vectorindex.IndexTableConfig{
		DbName:       "db`name",
		EntriesTable: "entries`table",
	}
	idx := &IvfflatSearchIndex[float32]{}

	sql, err := idx.buildSearchRoundSQL(idxcfg, tblcfg, []float32{1, 2, 3}, []int64{4}, 7, []string{"payload`col"}, "", 5)
	require.NoError(t, err)

	require.Contains(t, sql, sqlquote.QualifiedIdent("db`name", "entries`table"))
	require.Contains(t, sql, sqlquote.Ident(catalog.SystemSI_IVFFLAT_IncludeColPrefix+"payload`col"))
	require.Contains(t, sql, sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_entry))
	require.NotContains(t, sql, "`db`name`")
	require.NotContains(t, sql, "`"+catalog.SystemSI_IVFFLAT_IncludeColPrefix+"payload`col`")

	exactSQL, err := idx.buildExactSearchSQL(idxcfg, tblcfg, []float32{1, 2, 3}, 7, "11", []string{"payload`col"}, "")
	require.NoError(t, err)
	require.Contains(t, exactSQL, sqlquote.QualifiedIdent("db`name", "entries`table"))
	require.Contains(t, exactSQL, sqlquote.Ident(catalog.SystemSI_IVFFLAT_IncludeColPrefix+"payload`col"))
	require.NotContains(t, exactSQL, "`db`name`")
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
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), sqlproc.Proc.Mp())
		bat.Vecs[1] = vector.NewVec(types.T_float64.ToType(), sqlproc.Proc.Mp())
		bat.Vecs[2] = vector.NewVec(types.T_int32.ToType(), sqlproc.Proc.Mp())

		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(42), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(1.25), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], int32(0), true, sqlproc.Proc.Mp()))
		bat.SetRowCount(1)

		return executor.Result{Mp: sqlproc.Proc.Mp(), Batches: []*batch.Batch{bat}}, nil
	}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)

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

// TestIvfSearchIncludeModeOversizedRoundLimit searches INCLUDE columns with a round limit
// of the largest uint (an oversized itopk): the result buffers are bounded and the
// search returns the rows found.
func TestIvfSearchIncludeModeOversizedRoundLimit(t *testing.T) {
	oldRunSQL := runSql
	defer func() {
		runSql = oldRunSQL
	}()

	var capturedSQL string
	runSql = func(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		capturedSQL = sql
		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), sqlproc.Proc.Mp())
		bat.Vecs[1] = vector.NewVec(types.T_float64.ToType(), sqlproc.Proc.Mp())
		bat.Vecs[2] = vector.NewVec(types.T_int32.ToType(), sqlproc.Proc.Mp())
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(42), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(1.25), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], int32(7), false, sqlproc.Proc.Mp()))
		bat.SetRowCount(1)
		return executor.Result{Mp: sqlproc.Proc.Mp(), Batches: []*batch.Batch{bat}}, nil
	}

	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
	tblcfg := vectorindex.IndexTableConfig{
		DbName:             "test_db",
		EntriesTable:       "test_entries",
		IncludeColumns:     []string{"rank"},
		IncludeColumnTypes: []int32{int32(types.T_int32)},
	}
	rt := vectorindex.RuntimeConfig{
		Limit:                   ^uint(0),
		Probe:                   1,
		OrigFuncName:            "l2_distance",
		RequestedIncludeColumns: []string{"rank"},
		IncludeResult:           &vectorindex.IvfIncludeResult{},
		SearchCursor:            &vectorindex.IvfSearchCursor{},
		SearchRoundLimit:        ^uint(0),
	}

	idx := &IvfflatSearchIndex[float32]{Version: 7}
	keys, distances, err := idx.Search(sqlexec.NewSqlProcess(proc), idxcfg, tblcfg, []float32{0, 0, 0}, rt, 4)
	require.NoError(t, err)
	require.Contains(t, capturedSQL, fmt.Sprintf("LIMIT %d", ^uint(0)))
	require.Equal(t, []any{int64(42)}, keys.([]any))
	require.Equal(t, []float64{1.25}, distances)
	require.Equal(t, []any{int32(7)}, rt.IncludeResult.Data["rank"])
	require.Equal(t, []bool{false}, rt.IncludeResult.Nulls["rank"])
	require.LessOrEqual(t, cap(rt.IncludeResult.Data["rank"]), vectorindex.SearchResultPreallocate(uint64(^uint(0))))
}

// TestSortAndLimitExactResultsOversizedLimit keeps every row under a limit of the
// largest uint.
func TestSortAndLimitExactResultsOversizedLimit(t *testing.T) {
	sortedKeys, sortedDistances, sortedInclude, sortedNulls := sortAndLimitExactResults(
		[]any{int64(1), int64(2)},
		[]float64{2, 1},
		[]string{"rank"},
		map[string][]any{"rank": {int32(8), int32(9)}},
		map[string][]bool{"rank": {false, false}},
		^uint(0),
	)
	require.Equal(t, []any{int64(2), int64(1)}, sortedKeys)
	require.Equal(t, []float64{1, 2}, sortedDistances)
	require.Equal(t, []any{int32(9), int32(8)}, sortedInclude["rank"])
	require.Equal(t, []bool{false, false}, sortedNulls["rank"])
	require.Equal(t, 2, cap(sortedKeys))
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
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), sqlproc.Proc.Mp())
			bat.Vecs[1] = vector.NewVec(types.T_float64.ToType(), sqlproc.Proc.Mp())
			bat.Vecs[2] = vector.NewVec(types.T_int32.ToType(), sqlproc.Proc.Mp())

			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(7), false, sqlproc.Proc.Mp()))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(0.25), false, sqlproc.Proc.Mp()))
			require.NoError(t, vector.AppendFixed(bat.Vecs[2], int32(9), false, sqlproc.Proc.Mp()))
			bat.SetRowCount(1)
			return executor.Result{Mp: sqlproc.Proc.Mp(), Batches: []*batch.Batch{bat}}, nil
		case 2:
			bat := batch.NewWithSize(2)
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), sqlproc.Proc.Mp())
			bat.Vecs[1] = vector.NewVec(types.T_float64.ToType(), sqlproc.Proc.Mp())

			require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(8), false, sqlproc.Proc.Mp()))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(0.5000000001), false, sqlproc.Proc.Mp()))
			bat.SetRowCount(1)
			return executor.Result{Mp: sqlproc.Proc.Mp(), Batches: []*batch.Batch{bat}}, nil
		default:
			return executor.Result{}, moerr.NewInternalErrorNoCtx("unexpected extra Search call")
		}
	}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)

	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)

	tblcfg := vectorindex.IndexTableConfig{
		OrigFuncName:       metric.DistFn_L2sqDistance,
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
	require.Equal(t, []float64{0.5}, distances1)
	require.Equal(t, []string{"rank"}, rt1.IncludeResult.ColNames)
	require.Equal(t, []any{int32(9)}, rt1.IncludeResult.Data["rank"])
	require.Equal(t, []bool{false}, rt1.IncludeResult.Nulls["rank"])
	require.Equal(t, uint(1), rt1.SearchCursor.Round)

	require.Equal(t, []any{int64(8)}, keys2.([]any))
	require.Equal(t, []float64{0.5000000001}, distances2)
	require.Empty(t, rt2.OrigFuncName)
	require.Equal(t, metric.DistFn_L2sqDistance, tblcfg.OrigFuncName)
	require.Empty(t, rt2.IncludeResult.ColNames)
	require.Empty(t, rt2.IncludeResult.Data)
	require.Empty(t, rt2.IncludeResult.Nulls)
	require.Equal(t, uint(1), rt2.SearchCursor.Round)
}

func TestGetBloomFilterUsesRuntimeFilterPayloadForExactPk(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{UseMembershipFilter: true}}

	keyVec := vector.NewVec(types.T_int64.ToType(), m)
	require.NoError(t, vector.AppendFixed(keyVec, int64(11), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(keyVec, int64(22), false, proc.Mp()))

	rawPayload, err := keyVec.MarshalBinary()
	require.NoError(t, err)
	sqlproc.IvfRuntimeFilterData = testutil.RuntimeKeyPayload(t, rawPayload)

	idx := &IvfflatSearchIndex[float32]{Version: 3}
	err = idx.getBloomFilter(sqlproc)
	require.NoError(t, err)
	require.Equal(t, "11,22", sqlproc.ExactPkFilter)
	require.Nil(t, sqlproc.IvfMembershipFilter)
}

func TestIvfSearchIncludeModeConvertsRuntimePayloadBeforeRunSql(t *testing.T) {
	oldRunSQL := runSql
	defer func() {
		runSql = oldRunSQL
	}()

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{UseMembershipFilter: true}}

	keyVec := vector.NewVec(types.T_int64.ToType(), m)
	require.NoError(t, vector.AppendFixed(keyVec, int64(42), false, proc.Mp()))
	rawPayload, err := keyVec.MarshalBinary()
	require.NoError(t, err)

	var capturedSQL string
	runSql = func(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		capturedSQL = sql
		require.Nil(t, sqlproc.IvfMembershipFilter)
		require.Equal(t, "42", sqlproc.ExactPkFilter)

		bat := batch.NewWithSize(3)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), m)
		bat.Vecs[1] = vector.NewVec(types.T_float64.ToType(), m)
		bat.Vecs[2] = vector.NewVec(types.T_int32.ToType(), m)

		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(42), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(0.125), false, sqlproc.Proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], int32(9), false, sqlproc.Proc.Mp()))
		bat.SetRowCount(1)

		return executor.Result{Mp: sqlproc.Proc.Mp(), Batches: []*batch.Batch{bat}}, nil
	}

	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)

	tblcfg := vectorindex.IndexTableConfig{
		DbName:             "test_db",
		EntriesTable:       "test_entries",
		IncludeColumns:     []string{"rank"},
		IncludeColumnTypes: []int32{int32(types.T_int32)},
	}

	rt := vectorindex.RuntimeConfig{
		Limit:                   3,
		Probe:                   1,
		OrigFuncName:            "l2_distance",
		RequestedIncludeColumns: []string{"rank"},
		IncludeResult:           &vectorindex.IvfIncludeResult{},
		SearchCursor: &vectorindex.IvfSearchCursor{
			RankedCentroidIDs: []int64{101},
		},
		SearchRoundLimit:  3,
		RuntimeFilterData: testutil.RuntimeKeyPayload(t, rawPayload),
	}

	idx := &IvfflatSearchIndex[float32]{Version: 7}
	keys, distances, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 0, 0}, rt, 4)
	require.NoError(t, err)
	require.Equal(t, []any{int64(42)}, keys.([]any))
	require.Equal(t, []float64{0.125}, distances)
	require.Equal(t, []string{"rank"}, rt.IncludeResult.ColNames)
	require.Equal(t, []any{int32(9)}, rt.IncludeResult.Data["rank"])
	require.Equal(t, []bool{false}, rt.IncludeResult.Nulls["rank"])
	require.Contains(t, capturedSQL, "`"+catalog.SystemSI_IVFFLAT_TblCol_Entries_pk+"`")
	require.Contains(t, capturedSQL, "IN (42)")
	require.NotContains(t, capturedSQL, "`"+catalog.SystemSI_IVFFLAT_TblCol_Entries_id+"` IN")
	require.NotContains(t, capturedSQL, "ORDER BY vec_dist")
	require.NotContains(t, capturedSQL, "LIMIT 3")
	require.True(t, rt.SearchCursor.Exhausted)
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

func TestCompleteCentroidRanking(t *testing.T) {
	require.Equal(t, []int64{2, 0, 1, 3}, completeCentroidRanking([]int64{2, 0, 1, 3}, 4))
	require.Equal(t, []int64{2, 0, 1, 3}, completeCentroidRanking([]int64{2, 2, 0, 2}, 4))
	require.Equal(t, []int64{3, 0, 1, 2}, completeCentroidRanking([]int64{3, 7, -1}, 4))
	require.Equal(t, []int64{0, 1}, completeCentroidRanking(nil, 2))
	require.Equal(t, []int64{5, 5}, completeCentroidRanking([]int64{5, 5}, 0))
}

// ExactAllLists reads every list in one round through the relation scanner.
func TestIvfflatSearchExactAllListsReadsEveryList(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	scanner := &scriptedRelationScanner{}
	scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
		require.Len(t, req.BlockFilters, 1)
		require.Equal(t, function.PrefixEqualFunctionName, req.BlockFilters[0].GetF().Func.ObjName)
		return executor.Result{Mp: proc.Mp()}
	}
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RelationScanner = scanner
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{
		OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}},
	}
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
	idxcfg.Ivfflat.Version = 9
	idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
	tblcfg := vectorindex.IndexTableConfig{DbName: "db1", EntriesTable: "entries1"}
	cursor := &vectorindex.IvfSearchCursor{RankedCentroidIDs: []int64{10, 20, 30, 40, 50}}
	idx := &IvfflatSearchIndex[float32]{Version: 9, QuantMul: 1}
	_, _, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 1, 2},
		vectorindex.RuntimeConfig{Limit: 4, Probe: 2, SearchCursor: cursor, IvfRoutePrepared: true, ExactAllLists: true}, 1)
	require.NoError(t, err)
	require.Len(t, scanner.requests, 1)
	require.Equal(t, uint(0), cursor.NextBucketOffset)
	require.Equal(t, uint(5), cursor.CurrentBucketCount)
	require.True(t, cursor.Exhausted)
}

// With AutoExact, the first round counts the entries that pass the pushed-down filters,
// reading no vector column, then searches every list exactly when the count is at most
// Selectivity × TableRows, runs the index rounds otherwise, and returns no rows for a
// count of 0 without searching.
func TestIvfflatSearchAutoExactCountsThenDecides(t *testing.T) {
	for _, tc := range []struct {
		name     string
		count    int
		requests int
		exact    bool
	}{
		{"few entries search every list", 3, 2, true},
		{"many entries search the probed lists", 50, 2, false},
		{"no entries return no rows", 0, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			scanner := &scriptedRelationScanner{}
			scanner.run = func(req sqlexec.RelationScanRequest) executor.Result {
				if len(scanner.requests) == 1 {
					require.NotContains(t, req.Columns, catalog.SystemSI_IVFFLAT_TblCol_Entries_entry)
					require.Equal(t, function.PrefixEqualFunctionName, req.BlockFilters[0].GetF().Func.ObjName)
					if tc.count == 0 {
						return executor.Result{Mp: proc.Mp()}
					}
					bat := batch.NewWithSize(1)
					bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
					for i := 0; i < tc.count; i++ {
						require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(i), false, proc.Mp()))
					}
					bat.SetRowCount(tc.count)
					return executor.Result{Batches: []*batch.Batch{bat}, Mp: proc.Mp()}
				}
				prefix := req.BlockFilters[0].GetF().Func.ObjName
				if tc.exact {
					require.Equal(t, function.PrefixEqualFunctionName, prefix)
				} else {
					require.Equal(t, function.PrefixInFunctionName, prefix)
				}
				return executor.Result{Mp: proc.Mp()}
			}
			sqlproc := sqlexec.NewSqlProcess(proc)
			sqlproc.RelationScanner = scanner
			sqlproc.IndexReaderParam = &plan.IndexReaderParam{
				OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}},
			}
			include, err := ivfFuncExpr(proc.Ctx, "=", ivfColExpr(4, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(1))
			require.NoError(t, err)
			idxcfg := vectorindex.IndexConfig{}
			idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
			idxcfg.Ivfflat.Version = 9
			idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
			tblcfg := vectorindex.IndexTableConfig{DbName: "db1", EntriesTable: "entries1", IncludeColumns: []string{"category"}}
			cursor := &vectorindex.IvfSearchCursor{RankedCentroidIDs: []int64{10, 20, 30, 40, 50}}
			auto := &vectorindex.IvfAutoExact{Selectivity: 0.01, TableRows: 1000}
			idx := &IvfflatSearchIndex[float32]{Version: 9, QuantMul: 1}
			_, _, err = idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 1, 2}, vectorindex.RuntimeConfig{
				Limit: 4, Probe: 2, SearchCursor: cursor, IvfRoutePrepared: true,
				PushdownFilters: []*plan.Expr{include}, AutoExact: auto,
			}, 1)
			require.NoError(t, err)
			require.Len(t, scanner.requests, tc.requests)
			require.True(t, auto.Decided)
			require.True(t, auto.Counted)
			require.Equal(t, uint64(tc.count), auto.Count)
			require.Equal(t, tc.exact && tc.count > 0, auto.Exact)
			require.Equal(t, tc.exact, cursor.Exhausted)
		})
	}
}
