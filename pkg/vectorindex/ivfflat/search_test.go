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
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/objectio"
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

func TestIvfflatSearchWindowIsTheNearestLists(t *testing.T) {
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
	search := func() *vectorindex.IvfSearchCursor {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		sqlproc := sqlexec.NewSqlProcess(proc)
		cursor := &vectorindex.IvfSearchCursor{RankedCentroidIDs: []int64{10, 20, 30, 40, 50}}
		idx := &IvfflatSearchIndex[float32]{Version: 9}
		_, _, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 1, 2},
			vectorindex.RuntimeConfig{Limit: 4, Probe: 2, SearchCursor: cursor, IvfRoutePrepared: true}, 1)
		require.NoError(t, err)
		return cursor
	}

	// nprobe lists: the window is the two nearest lists
	cursor := search()
	require.Contains(t, statement, "IN (10,20)")
	require.Equal(t, uint(0), cursor.NextBucketOffset)
	require.Equal(t, uint(2), cursor.CurrentBucketCount)
	require.False(t, cursor.Exhausted)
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

// selectEntry is one entries row of a selectingScanner: its centroid, primary key and
// vector, and whether it passes the filters.
type selectEntry struct {
	centroid, pk int64
	vec          []float32
	pass         bool
}

// selectingScanner serves SelectRelation from entries it holds, in blocks and in memory,
// and fails any ScanRelation. It passes block 1 one row per batch.
type selectingScanner struct {
	t        *testing.T
	mp       *mpool.MPool
	blocks   [][]selectEntry
	memory   []selectEntry
	infos    []objectio.BlockInfo
	requests []sqlexec.RelationSelectRequest
	mu       sync.Mutex
	reads    int
	topReads int
	closed   bool
	searches [][4]uint64
	// members, when not nil, is the primary keys a search may read.
	members map[int64]bool
	// scans, when not nil, records the ScanRelation requests, which return no rows.
	scans *[]sqlexec.RelationScanRequest
	// nonMembers is the rows removeSelectionRows removed.
	nonMembers uint64
}

func (s *selectingScanner) removeSelectionRows(rows uint64) { s.nonMembers += rows }

func (s *selectingScanner) recordSearch(search selectionSearch) {
	s.searches = append(s.searches, [4]uint64{search.selectedRows, search.blocksRead, search.rowsScored, search.outputRows})
}

func (s *selectingScanner) ScanRelation(req sqlexec.RelationScanRequest) (executor.Result, error) {
	if s.scans == nil {
		s.t.Fatal("the selection search must not scan the relation")
		return executor.Result{}, nil
	}
	*s.scans = append(*s.scans, req)
	if req.FilterHint.BF != nil {
		req.FilterHint.BF.Free()
	}
	return executor.Result{Mp: s.mp}, nil
}

func (s *selectingScanner) appendEntry(bat *batch.Batch, columns []string, e selectEntry, rowID types.Rowid) {
	for i, name := range columns {
		vec := bat.Vecs[i]
		var err error
		switch name {
		case catalog.SystemSI_IVFFLAT_TblCol_Entries_version:
			err = vector.AppendFixed(vec, int64(9), false, s.mp)
		case catalog.SystemSI_IVFFLAT_TblCol_Entries_id:
			err = vector.AppendFixed(vec, e.centroid, false, s.mp)
		case catalog.SystemSI_IVFFLAT_TblCol_Entries_pk, "__mo_index_include_category":
			err = vector.AppendFixed(vec, e.pk, false, s.mp)
		case catalog.SystemSI_IVFFLAT_TblCol_Entries_entry:
			err = vector.AppendArray(vec, e.vec, false, s.mp)
		case catalog.CPrimaryKeyColName:
			err = vector.AppendBytes(vec, nil, false, s.mp)
		case catalog.Row_ID:
			err = vector.AppendFixed(vec, rowID, false, s.mp)
		default:
			s.t.Fatalf("unexpected column %s", name)
		}
		require.NoError(s.t, err)
	}
	bat.SetRowCount(bat.Vecs[0].Length())
}

func (s *selectingScanner) newBatch(columns []string) *batch.Batch {
	bat := batch.NewWithSize(len(columns))
	for i, name := range columns {
		typ := types.T_int64.ToType()
		switch name {
		case catalog.SystemSI_IVFFLAT_TblCol_Entries_entry:
			typ = types.New(types.T_array_float32, 2, 0)
		case catalog.CPrimaryKeyColName:
			typ = types.T_varchar.ToType()
		case catalog.Row_ID:
			typ = types.T_Rowid.ToType()
		}
		bat.Vecs[i] = vector.NewVec(typ, s.mp)
	}
	return bat
}

func (s *selectingScanner) SelectRelation(req sqlexec.RelationSelectRequest) (sqlexec.RelationSelection, error) {
	s.requests = append(s.requests, req)
	persisted := append(append([]string{}, req.BlockColumns...), catalog.Row_ID)
	s.infos = make([]objectio.BlockInfo, len(s.blocks))
	for b, entries := range s.blocks {
		obj := types.NewObjectid()
		s.infos[b] = objectio.BlockInfo{BlockID: types.NewBlockidWithObjectID(&obj, 0)}
		bat := s.newBatch(persisted)
		var (
			err     error
			offsets []uint32
		)
		for offset, e := range entries {
			if e.pass {
				s.appendEntry(bat, persisted, e, types.NewRowid(&s.infos[b].BlockID, uint32(offset)))
				offsets = append(offsets, uint32(offset))
			}
			if b == 1 && bat.RowCount() > 0 && err == nil {
				err = req.Consume(1, &s.infos[b], offsets, bat)
				bat.CleanOnlyData()
				offsets = offsets[:0]
			}
		}
		if bat.RowCount() > 0 && err == nil {
			err = req.Consume(1, &s.infos[b], offsets, bat)
		}
		bat.Clean(s.mp)
		if err != nil {
			return nil, err
		}
	}
	memory := append(append(append([]string{}, req.Columns...), req.MemoryColumns...), catalog.Row_ID)
	bat := s.newBatch(memory)
	for _, e := range s.memory {
		if e.pass {
			s.appendEntry(bat, memory, e, types.Rowid{})
		}
	}
	defer bat.Clean(s.mp)
	if bat.RowCount() > 0 {
		if err := req.Consume(0, nil, nil, bat); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *selectingScanner) ReadRows(block *objectio.BlockInfo, columns []string, rows *bitmap.Bitmap, top *plan.IndexReaderParam, mp *mpool.MPool) (*batch.Batch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	if top != nil {
		s.topReads++
	}
	for b := range s.infos {
		if s.infos[b].BlockID != block.BlockID {
			continue
		}
		var offsets []uint64
		for it := rows.Iterator(); it.HasNext(); {
			offset := it.Next()
			require.True(s.t, s.blocks[b][offset].pass, "read a row that does not pass the filters")
			if s.members != nil {
				require.True(s.t, s.members[s.blocks[b][offset].pk], "read a row whose key the membership does not hold")
			}
			offsets = append(offsets, offset)
		}
		bat := s.newBatch(columns)
		if top == nil {
			for _, offset := range offsets {
				s.appendEntry(bat, columns, s.blocks[b][offset], types.Rowid{})
			}
			return bat, nil
		}
		// As storage Top-N does: the nearest top.Limit rows by squared L2 distance from
		// (0, 0), the vector column empty and the distance appended.
		dist := func(offset uint64) float64 {
			x := float64(s.blocks[b][offset].vec[0])
			return x * x
		}
		sort.Slice(offsets, func(i, j int) bool { return dist(offsets[i]) < dist(offsets[j]) })
		offsets = offsets[:min(len(offsets), int(top.Limit.GetLit().GetU64Val()))]
		distVec := vector.NewVec(types.T_float64.ToType(), mp)
		for _, offset := range offsets {
			e := s.blocks[b][offset]
			e.vec = nil
			for i, name := range columns {
				if name == catalog.SystemSI_IVFFLAT_TblCol_Entries_entry {
					continue
				}
				s.appendEntry(&batch.Batch{Vecs: bat.Vecs[i : i+1]}, columns[i:i+1], e, types.Rowid{})
			}
			require.NoError(s.t, vector.AppendFixed(distVec, dist(offset), false, mp))
		}
		bat.Vecs = append(bat.Vecs, distVec)
		bat.SetRowCount(len(offsets))
		return bat, nil
	}
	return nil, moerr.NewInternalErrorNoCtx("unknown block")
}

func (s *selectingScanner) Close() { s.closed = true }

func TestIvfflatSearchAutoExactSelectsOnceThenSearchesTheSelection(t *testing.T) {
	// Squared distances from the query (0, 0) are x*x. Block 0 is sorted by centroid,
	// block 1 interleaves centroids, and two passing rows are in memory.
	entry := func(centroid, pk int64, x float32, pass bool) selectEntry {
		return selectEntry{centroid: centroid, pk: pk, vec: []float32{x, 0}, pass: pass}
	}
	blocks := [][]selectEntry{
		{entry(10, 1, 1.1, true), entry(10, 2, 2, false), entry(10, 3, 3, true),
			entry(20, 4, 4, true), entry(20, 5, 5, false), entry(20, 6, 6, true)},
		{entry(30, 7, 0.5, true), entry(10, 8, 1, true), entry(30, 9, 1.5, false), entry(10, 10, 2, true)},
	}
	memory := []selectEntry{entry(20, 11, 0.1, true), entry(40, 12, 0.2, true)}
	// Passing rows per list: 10 → 4 (blocks 0 and 1), 20 → 3 (block 0 and memory),
	// 30 → 1 (block 1), 40 → 1 (memory).
	ranked := []int64{10, 20, 30, 40}
	k := func(ids ...int64) []any {
		out := make([]any, len(ids))
		for i, id := range ids {
			out[i] = id
		}
		return out
	}
	for _, tc := range []struct {
		name      string
		blocks    [][]selectEntry
		memory    []selectEntry
		ranked    []int64
		decide    bool   // DecideExact
		blocksMin int64  // ExactBlocks
		rowsMax   uint64 // ExactRows
		extend    bool   // ExtendLists
		factor    uint64 // CandidateFactor
		limit     uint
		count     uint64
		exact     bool
		exhausted bool
		lists     uint
		keys      []any
		// rows chosen, blocks read, rows scored and rows returned by the search over the
		// selection
		searches [][4]uint64
	}{
		// Lists 10 and 20 hold the 6 rows and read blocks 0 and 1, all the blocks.
		{"exact reads no more blocks than the lists", blocks, memory, ranked, true, 0, 0, true, 1, 6, 9, true, true, 4,
			k(11, 12, 7, 8, 1, 10), [][4]uint64{{9, 2, 9, 6}}},
		// List 30 holds the 1 row and reads block 1 only.
		{"lists that read fewer blocks than exact", blocks, memory, []int64{30, 10, 20, 40}, true, 0, 0, true, 1, 1, 9, false, false, 1,
			k(7), [][4]uint64{{1, 1, 1, 1}}},
		// The same lists, with vector_auto_exact_rows 9: the 9 passing entries are searched
		// exactly.
		{"exact within the exact rows", blocks, memory, []int64{30, 10, 20, 40}, true, 0, 9, true, 1, 1, 9, true, true, 4,
			k(11), [][4]uint64{{9, 2, 9, 1}}},
		// The same lists, with vector_auto_exact_blocks 2: exact reads 2 blocks.
		{"exact within the exact blocks", blocks, memory, []int64{30, 10, 20, 40}, true, 2, 0, true, 1, 1, 9, true, true, 4,
			k(11), [][4]uint64{{9, 2, 9, 1}}},
		// List 10 alone holds the limit 3; a factor of 2 needs 6 rows, so list 20 is added.
		{"factor 1 searches the lists that hold the limit", blocks, memory, ranked, false, 0, 0, true, 1, 3, 9, false, false, 1,
			k(8, 1, 10), [][4]uint64{{4, 2, 4, 3}}},
		{"factor 2 searches the lists that hold twice the limit", blocks, memory, ranked, false, 0, 0, true, 2, 3, 9, false, false, 2,
			k(11, 8, 1), [][4]uint64{{7, 2, 7, 3}}},
		{"lists that need every list search every list", blocks, memory, ranked, true, 0, 0, true, 1, 9, 9, true, true, 4,
			k(11, 12, 7, 8, 1, 10, 3, 4, 6), [][4]uint64{{9, 2, 9, 9}}},
		// Without extend (pre), the round searches its probed list 10 only.
		{"pre searches its probed list", blocks, memory, ranked, false, 0, 0, false, 1, 6, 9, false, false, 1,
			k(8, 1, 10, 3), [][4]uint64{{4, 2, 4, 4}}},
		{"no entries return no rows", nil, nil, ranked, true, 0, 0, true, 1, 6, 0, false, true, 4, []any{}, nil},
	} {
		for _, threads := range []int64{1, 2} {
			t.Run(fmt.Sprintf("%s threads=%d", tc.name, threads), func(t *testing.T) {
				proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
				admission := &generationAdmission{}
				setTestMemoryAdmission(t, proc.GetService(), admission)
				scanner := &selectingScanner{t: t, mp: proc.Mp(), blocks: tc.blocks, memory: tc.memory}
				sqlproc := sqlexec.NewSqlProcess(proc)
				sqlproc.RelationScanner = scanner
				sqlproc.IndexReaderParam = &plan.IndexReaderParam{
					OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}},
				}
				include, err := ivfFuncExpr(proc.Ctx, "=", ivfColExpr(4, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(1))
				require.NoError(t, err)
				idxcfg := vectorindex.IndexConfig{}
				idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
				idxcfg.Ivfflat.Version = 9
				idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
				tblcfg := vectorindex.IndexTableConfig{DbName: "db1", EntriesTable: "entries1",
					IncludeColumns: []string{"category"}, ThreadsSearch: threads}
				cursor := &vectorindex.IvfSearchCursor{RankedCentroidIDs: tc.ranked}
				auto := &vectorindex.IvfFilterSelection{ExtendLists: tc.extend, CandidateFactor: tc.factor,
					DecideExact: tc.decide, ExactBlocks: tc.blocksMin, ExactRows: tc.rowsMax}
				idx := &IvfflatSearchIndex[float32]{Version: 9, QuantMul: 1}
				keys, distances, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 0}, vectorindex.RuntimeConfig{
					Limit: tc.limit, Probe: 1, SearchCursor: cursor, IvfRoutePrepared: true,
					PushdownFilters: []*plan.Expr{include}, FilterSelection: auto,
				}, 1)
				require.NoError(t, err)
				require.Equal(t, tc.keys, keys)
				require.Len(t, distances, len(tc.keys))
				require.True(t, auto.Counted)
				require.Equal(t, tc.count, auto.Count)
				require.Equal(t, tc.exact, auto.Exact)
				require.Equal(t, tc.exhausted, cursor.Exhausted)
				require.Equal(t, tc.lists, cursor.NextBucketOffset+cursor.CurrentBucketCount)

				require.Len(t, scanner.requests, 1)
				req := scanner.requests[0]
				require.NotContains(t, req.Columns, catalog.SystemSI_IVFFLAT_TblCol_Entries_entry)
				require.Equal(t, []string{catalog.SystemSI_IVFFLAT_TblCol_Entries_entry}, req.MemoryColumns)
				require.Equal(t, []string{catalog.SystemSI_IVFFLAT_TblCol_Entries_id}, req.BlockColumns)
				require.Equal(t, function.PrefixEqualFunctionName, req.BlockFilters[0].GetF().Func.ObjName)
				if tc.count == 0 {
					require.Zero(t, scanner.reads)
					require.Zero(t, admission.held)
				} else {
					require.Equal(t, vectorindex.FilterMaskAdmissionBytes, admission.held)
				}
				require.Equal(t, tc.searches, scanner.searches)
				for _, search := range tc.searches {
					require.Equal(t, int(search[1]), scanner.reads)
				}
				require.Equal(t, scanner.reads, scanner.topReads, "an ascending search reads each block's nearest rows in storage")
				auto.Release()
				require.True(t, scanner.closed)
				require.Zero(t, admission.held)
			})
		}
	}
}

func setTestMemoryAdmission(t *testing.T, service string, admission docfilter.MemoryAdmission) {
	rt := moruntime.ServiceRuntime(service)
	require.NotNil(t, rt)
	old, exists := rt.GetGlobalVariables(moruntime.CNMemoryThrottler)
	rt.SetGlobalVariables(moruntime.CNMemoryThrottler, admission)
	t.Cleanup(func() {
		if exists {
			rt.SetGlobalVariables(moruntime.CNMemoryThrottler, old)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.CNMemoryThrottler, admission)
		}
	})
}

func TestIvfflatSelectionMemoryAdmission(t *testing.T) {
	t.Run("reservations grow by doubling and are released together", func(t *testing.T) {
		admission := &generationAdmission{}
		ledger := selectionLedger{admission: admission}
		chunk := vectorindex.FilterMaskAdmissionBytes
		require.NoError(t, ledger.charge(10))
		require.Equal(t, chunk, admission.held)
		require.NoError(t, ledger.charge(chunk-10))
		require.Equal(t, 1, admission.calls)
		require.NoError(t, ledger.charge(1))
		require.Equal(t, 2*chunk, admission.held)
		require.NoError(t, ledger.charge(5*chunk))
		require.Equal(t, 3, admission.calls)
		require.Equal(t, 6*chunk+1, admission.held)
		ledger.release()
		require.Zero(t, admission.held)
	})
	t.Run("a refusal fails the search and releases the selection", func(t *testing.T) {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		admission := &generationAdmission{denyAt: 1}
		setTestMemoryAdmission(t, proc.GetService(), admission)
		entry := selectEntry{centroid: 10, pk: 1, vec: []float32{1, 0}, pass: true}
		scanner := &selectingScanner{t: t, mp: proc.Mp(), blocks: [][]selectEntry{{entry}}, memory: []selectEntry{entry}}
		sqlproc := sqlexec.NewSqlProcess(proc)
		sqlproc.RelationScanner = scanner
		sqlproc.IndexReaderParam = &plan.IndexReaderParam{OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}}}
		include, err := ivfFuncExpr(proc.Ctx, "=", ivfColExpr(4, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(1))
		require.NoError(t, err)
		idxcfg := vectorindex.IndexConfig{}
		idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
		idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
		tblcfg := vectorindex.IndexTableConfig{DbName: "db1", EntriesTable: "entries1", IncludeColumns: []string{"category"}, ThreadsSearch: 1}
		auto := &vectorindex.IvfFilterSelection{ExtendLists: true, CandidateFactor: 1, DecideExact: true}
		idx := &IvfflatSearchIndex[float32]{Version: 9, QuantMul: 1}
		_, _, err = idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 0}, vectorindex.RuntimeConfig{
			Limit: 1, Probe: 1, SearchCursor: &vectorindex.IvfSearchCursor{RankedCentroidIDs: []int64{10}},
			IvfRoutePrepared: true, PushdownFilters: []*plan.Expr{include}, FilterSelection: auto,
		}, 1)
		var refused *docfilter.MemoryAdmissionError
		require.ErrorAs(t, err, &refused)
		require.Nil(t, auto.Selection)
		require.Zero(t, admission.held)
		require.Zero(t, scanner.reads)
	})
}

func TestIvfflatSelectionChargesListCounts(t *testing.T) {
	for _, tc := range []struct {
		name     string
		distinct bool
	}{
		{"one list", false},
		{"many lists", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			admission := &generationAdmission{}
			setTestMemoryAdmission(t, proc.GetService(), admission)
			blocks := make([][]selectEntry, 4)
			for b := range blocks {
				blocks[b] = make([]selectEntry, 8192)
				for i := range blocks[b] {
					centroid := int64(1)
					if tc.distinct {
						centroid = int64(b*8192 + i + 1)
					}
					blocks[b][i] = selectEntry{centroid: centroid, pk: centroid, pass: true}
				}
			}
			scanner := &selectingScanner{t: t, mp: proc.Mp(), blocks: blocks}
			sqlproc := sqlexec.NewSqlProcess(proc)
			sqlproc.RelationScanner = scanner
			filter, err := ivfFuncExpr(proc.Ctx, "=", ivfColExpr(4, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(1))
			require.NoError(t, err)
			idx := &IvfflatSearchIndex[float32]{Version: 9}
			sel, ok, err := idx.selectEntries(sqlproc, vectorindex.IndexTableConfig{IncludeColumns: []string{"category"}, ThreadsSearch: 1}, 9, []*plan.Expr{filter}, nil)
			require.NoError(t, err)
			require.True(t, ok)
			defer sel.Close()
			// Each block holds one passing row per offset: one run per row when every row
			// has its own list, one run per block otherwise.
			runs := int64(len(blocks))
			if tc.distinct {
				runs = int64(len(blocks) * 8192)
			}
			held := int64(len(sel.blocks))*entryBlockBytes + runs*listRangeBytes + int64(len(sel.listCounts))*16
			require.GreaterOrEqual(t, sel.ledger.used, held)
			require.GreaterOrEqual(t, sel.ledger.reserved, sel.ledger.used)
		})
	}
}

func TestIvfflatSelectionExtendsListsWithinMaxNprobe(t *testing.T) {
	for _, tc := range []struct {
		name      string
		firstRows int
	}{
		{"enough rows in the first list", 2},
		{"one row in the first list", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			setTestMemoryAdmission(t, proc.GetService(), &generationAdmission{})
			first := make([]selectEntry, tc.firstRows)
			for i := range first {
				first[i] = selectEntry{centroid: 10, pk: int64(i + 1), vec: []float32{float32(i + 1), 0}, pass: true}
			}
			scanner := &selectingScanner{t: t, mp: proc.Mp(), blocks: [][]selectEntry{
				first, {{centroid: 20, pk: 3, vec: []float32{3, 0}, pass: true}},
			}}
			sqlproc := sqlexec.NewSqlProcess(proc)
			sqlproc.RelationScanner = scanner
			sqlproc.IndexReaderParam = &plan.IndexReaderParam{}
			filter, err := ivfFuncExpr(proc.Ctx, "=", ivfColExpr(4, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(1))
			require.NoError(t, err)
			idxcfg := vectorindex.IndexConfig{}
			idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
			idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
			idxcfg.Ivfflat.Lists = 2
			tblcfg := vectorindex.IndexTableConfig{IncludeColumns: []string{"category"}, ThreadsSearch: 1}
			request := searchplugin.Request{CandidateBudget: 2, MaxNprobe: 1}
			round := (IterativeSearch{}).StartRound(&plan.IndexSearchScan{}, request, searchplugin.SearchStats{Lists: 2})
			require.Equal(t, uint64(1), round.NProbe)
			cursor := &vectorindex.IvfSearchCursor{RankedCentroidIDs: []int64{10, 20}}
			selection := &vectorindex.IvfFilterSelection{ExtendLists: true, CandidateFactor: 1,
				MaxLists: iterativeListCap(request, searchplugin.SearchStats{Lists: 2})}
			defer selection.Release()
			idx := &IvfflatSearchIndex[float32]{Version: 9, QuantMul: 1}
			_, _, err = idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 0}, vectorindex.RuntimeConfig{
				Limit: 2, Probe: uint(round.NProbe), SearchCursor: cursor, IvfRoutePrepared: true,
				PushdownFilters: []*plan.Expr{filter}, FilterSelection: selection,
			}, 1)
			require.NoError(t, err)
			require.LessOrEqual(t, cursor.CurrentBucketCount, uint(request.MaxNprobe))
		})
	}
}

func TestIvfflatSelectionLargeRowTarget(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit uint
	}{
		{"ordinary target", 2},
		{"large target", 1 << 54},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			setTestMemoryAdmission(t, proc.GetService(), &generationAdmission{})
			scanner := &selectingScanner{t: t, mp: proc.Mp(), blocks: [][]selectEntry{
				{{centroid: 10, pk: 1, vec: []float32{1, 0}, pass: true}},
				{{centroid: 20, pk: 2, vec: []float32{2, 0}, pass: true}},
			}}
			sqlproc := sqlexec.NewSqlProcess(proc)
			sqlproc.RelationScanner = scanner
			sqlproc.IndexReaderParam = &plan.IndexReaderParam{}
			filter, err := ivfFuncExpr(proc.Ctx, "=", ivfColExpr(4, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(1))
			require.NoError(t, err)
			idxcfg := vectorindex.IndexConfig{}
			idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
			idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
			tblcfg := vectorindex.IndexTableConfig{IncludeColumns: []string{"category"}, ThreadsSearch: 1}
			cursor := &vectorindex.IvfSearchCursor{RankedCentroidIDs: []int64{10, 20}}
			selection := &vectorindex.IvfFilterSelection{ExtendLists: true, CandidateFactor: 1024}
			defer selection.Release()
			idx := &IvfflatSearchIndex[float32]{Version: 9, QuantMul: 1}
			keys, _, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 0}, vectorindex.RuntimeConfig{
				Limit: tc.limit, Probe: 1, SearchCursor: cursor, IvfRoutePrepared: true,
				PushdownFilters: []*plan.Expr{filter}, FilterSelection: selection,
			}, 1)
			require.NoError(t, err)
			require.Equal(t, []any{int64(1), int64(2)}, keys)
		})
	}
}

func TestIvfflatSelectionExplainsOnlyAutoDecisions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		decide bool
	}{
		{"auto decision", true},
		{"single search", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &planReader{recordExplainDiagnostics: true}
			cursor := &vectorindex.IvfSearchCursor{Round: 1, CurrentBucketCount: 1}
			selection := &vectorindex.IvfFilterSelection{Counted: true, Count: 3, DecideExact: tc.decide}
			r.recordSearchRoundDiagnostic(cursor, 2, 2, 2, selection)
			require.Len(t, r.explainDiagnostics, 1)
			d, ok := vectorindex.DecodeIvfSearchRoundDiagnostic(r.explainDiagnostics[0])
			require.True(t, ok)
			require.Equal(t, tc.decide, d.AutoCounted)
		})
	}
}

// Persisted blocks read the block columns and the columns the filter reads, with the
// filter rebound to them.
func TestBlockSelectColumnsReadOnlyTheBlockAndFilterColumns(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	columns := selectColumns([]string{"category", "tag"})
	// version, centroid, pk, category, tag, cpkey
	include, err := ivfFuncExpr(proc.Ctx, "=", ivfColExpr(4, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(1))
	require.NoError(t, err)
	prefix, err := ivfVersionPrefixFilter(proc.Ctx, proc.Mp(), 9, int32(len(columns)-1))
	require.NoError(t, err)
	filter, err := ivfAndExpr(proc.Ctx, prefix, include)
	require.NoError(t, err)

	got, remapped, err := blockSelectColumns(sqlexec.RelationSelectRequest{
		Columns: columns, BlockColumns: []string{catalog.SystemSI_IVFFLAT_TblCol_Entries_id}, Filter: filter,
	})
	require.NoError(t, err)
	require.Equal(t, []string{
		catalog.SystemSI_IVFFLAT_TblCol_Entries_id,
		catalog.SystemSI_IVFFLAT_IncludeColPrefix + "tag",
		catalog.CPrimaryKeyColName,
		catalog.Row_ID,
	}, got)
	referenced := make(map[int32]struct{})
	require.True(t, collectRelationFilterColumns(remapped, int32(len(got)), referenced))
	require.Equal(t, map[int32]struct{}{1: {}, 2: {}}, referenced)
	// The request's filter is unchanged.
	referenced = make(map[int32]struct{})
	require.True(t, collectRelationFilterColumns(filter, int32(len(columns)), referenced))
	require.Equal(t, map[int32]struct{}{4: {}, 5: {}}, referenced)

	// Without block columns, every column is read.
	got, _, err = blockSelectColumns(sqlexec.RelationSelectRequest{Columns: columns, Filter: filter})
	require.NoError(t, err)
	require.Equal(t, append(append([]string{}, columns...), catalog.Row_ID), got)
}

// countingMembership is a membership that counts its live references.
type countingMembership struct {
	docfilter.MembershipFilter
	refs *atomic.Int64
}

func (m *countingMembership) Share() docfilter.MembershipFilter {
	inner := m.MembershipFilter.Share()
	if inner == nil {
		return nil
	}
	m.refs.Add(1)
	return &countingMembership{MembershipFilter: inner, refs: m.refs}
}

func (m *countingMembership) Free() {
	m.refs.Add(-1)
	m.MembershipFilter.Free()
}

func newTestMembership(t *testing.T, mp *mpool.MPool, bloom bool, keys ...int64) docfilter.MembershipFilter {
	v := vector.NewVec(types.T_int64.ToType(), mp)
	defer v.Free(mp)
	for _, key := range keys {
		require.NoError(t, vector.AppendFixed(v, key, false, mp))
	}
	if bloom {
		m, err := docfilter.NewBloom(func(fn func(*vector.Vector) error) error { return fn(v) }, uint64(len(keys)), nil)
		require.NoError(t, err)
		return m
	}
	data, err := docfilter.Build(v)
	require.NoError(t, err)
	m, err := docfilter.New(data)
	require.NoError(t, err)
	return m
}

// Step 1 tests the primary keys of the entries that pass the filters against the
// membership, persisted and in memory, and the count, the exact decision and the search
// run over the entries that pass both.
func TestIvfflatSelectionWithMembership(t *testing.T) {
	entry := func(centroid, pk int64, x float32, pass bool) selectEntry {
		return selectEntry{centroid: centroid, pk: pk, vec: []float32{x, 0}, pass: pass}
	}
	blocks := [][]selectEntry{
		{entry(10, 1, 1.1, true), entry(10, 2, 2, false), entry(10, 3, 3, true),
			entry(20, 4, 4, true), entry(20, 5, 5, false), entry(20, 6, 6, true)},
		{entry(30, 7, 0.5, true), entry(10, 8, 1, true), entry(30, 9, 1.5, false), entry(10, 10, 2, true)},
	}
	memory := []selectEntry{entry(20, 11, 0.1, true), entry(40, 12, 0.2, true)}
	allPass := func(in [][]selectEntry) [][]selectEntry {
		out := make([][]selectEntry, len(in))
		for b := range in {
			out[b] = append([]selectEntry(nil), in[b]...)
			for i := range out[b] {
				out[b][i].pass = true
			}
		}
		return out
	}
	k := func(ids ...int64) []any {
		out := make([]any, len(ids))
		for i, id := range ids {
			out[i] = id
		}
		return out
	}
	for _, tc := range []struct {
		name    string
		blocks  [][]selectEntry
		memory  []selectEntry
		filter  bool    // a covered filter, which passes the entries marked pass
		members []int64 // the membership's keys
		// count is the membership's key count; above exactPkFilterThreshold the search
		// does not scan every list for it.
		count   uint64
		ranked  []int64
		rowsMax uint64 // ExactRows
		limit   uint
		keys    []any
		counted uint64
		exact   bool
	}{
		{"membership only", allPass(blocks), allPass([][]selectEntry{memory})[0], false,
			[]int64{1, 2, 8, 9, 11, 99}, 200, []int64{10, 20, 30, 40}, 100, 10,
			k(11, 8, 1, 9, 2), 5, true},
		{"filters and membership", blocks, memory, true,
			[]int64{1, 2, 3, 8, 9, 12, 99}, 200, []int64{10, 20, 30, 40}, 100, 10,
			k(12, 8, 1, 3), 4, true},
		{"keys absent from the entries", blocks, memory, true,
			[]int64{100, 101}, 200, []int64{10, 20, 30, 40}, 100, 10,
			[]any{}, 0, false},
		// Two entries pass both: within vector_auto_exact_rows 2 the search is exact.
		{"the combined count decides exact", blocks, memory, true,
			[]int64{1, 7}, 200, []int64{30, 10, 20, 40}, 2, 1,
			k(7), 2, true},
		// The same with vector_auto_exact_rows 1: list 30 holds the limit, one block.
		{"the combined count decides the index search", blocks, memory, true,
			[]int64{1, 7}, 200, []int64{30, 10, 20, 40}, 1, 1,
			k(7), 2, false},
	} {
		for _, threads := range []int64{1, 2} {
			t.Run(fmt.Sprintf("%s threads=%d", tc.name, threads), func(t *testing.T) {
				proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
				admission := &generationAdmission{}
				setTestMemoryAdmission(t, proc.GetService(), admission)
				refs := &atomic.Int64{}
				refs.Store(1)
				membership := &countingMembership{MembershipFilter: newTestMembership(t, proc.Mp(), false, tc.members...), refs: refs}
				scanner := &selectingScanner{t: t, mp: proc.Mp(), blocks: tc.blocks, memory: tc.memory,
					members: make(map[int64]bool, len(tc.members))}
				for _, key := range tc.members {
					scanner.members[key] = true
				}
				sqlproc := sqlexec.NewSqlProcess(proc)
				sqlproc.RelationScanner = scanner
				sqlproc.IndexReaderParam = &plan.IndexReaderParam{OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}}}
				sqlproc.IvfHasMembershipFilter = true
				sqlproc.IvfMembershipFilterObject = membership
				sqlproc.IvfMembershipCount = tc.count
				var filters []*plan.Expr
				if tc.filter {
					include, err := ivfFuncExpr(proc.Ctx, "=", ivfColExpr(4, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(1))
					require.NoError(t, err)
					filters = []*plan.Expr{include}
				}
				idxcfg := vectorindex.IndexConfig{}
				idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
				idxcfg.Ivfflat.Version = 9
				idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
				tblcfg := vectorindex.IndexTableConfig{DbName: "db1", EntriesTable: "entries1",
					IncludeColumns: []string{"category"}, ThreadsSearch: threads}
				cursor := &vectorindex.IvfSearchCursor{RankedCentroidIDs: tc.ranked}
				auto := &vectorindex.IvfFilterSelection{ExtendLists: true, CandidateFactor: 1,
					DecideExact: true, ExactRows: tc.rowsMax}
				idx := &IvfflatSearchIndex[float32]{Version: 9, QuantMul: 1}
				keys, _, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 0}, vectorindex.RuntimeConfig{
					Limit: tc.limit, Probe: 1, SearchCursor: cursor, IvfRoutePrepared: true,
					PushdownFilters: filters, FilterSelection: auto,
				}, 1)
				require.NoError(t, err)
				require.Equal(t, tc.keys, keys)
				require.Equal(t, tc.counted, auto.Count)
				require.Equal(t, tc.exact, auto.Exact)
				require.True(t, auto.Counted)
				passing := uint64(0)
				for _, entries := range append(append([][]selectEntry{}, tc.blocks...), tc.memory) {
					for _, e := range entries {
						if e.pass {
							passing++
						}
					}
				}
				require.Equal(t, passing-tc.counted, scanner.nonMembers)
				require.Len(t, scanner.requests, 1)
				require.Equal(t, []string{catalog.SystemSI_IVFFLAT_TblCol_Entries_id, catalog.SystemSI_IVFFLAT_TblCol_Entries_pk},
					scanner.requests[0].BlockColumns)
				if tc.counted == 0 {
					require.Zero(t, scanner.reads)
				}
				require.Equal(t, int64(1), refs.Load(), "every share of the membership is released")
				auto.Release()
				require.Zero(t, admission.held)
				membership.Free()
				require.Zero(t, refs.Load())
			})
		}
	}
}

// A bloom membership, with or without filters, is not selected: the search scans its
// probed lists with the membership as the storage hint.
func TestIvfflatSelectionSkipsBloomMembership(t *testing.T) {
	for _, filtered := range []bool{false, true} {
		t.Run(fmt.Sprintf("filters=%v", filtered), func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			refs := &atomic.Int64{}
			refs.Store(1)
			membership := &countingMembership{MembershipFilter: newTestMembership(t, proc.Mp(), true, 1, 8, 12), refs: refs}
			require.False(t, membership.Exact())
			var scans []sqlexec.RelationScanRequest
			scanner := &selectingScanner{t: t, mp: proc.Mp(), scans: &scans,
				blocks: [][]selectEntry{{{centroid: 10, pk: 1, vec: []float32{1, 0}, pass: true}}}}
			sqlproc := sqlexec.NewSqlProcess(proc)
			sqlproc.RelationScanner = scanner
			sqlproc.IndexReaderParam = &plan.IndexReaderParam{OrderBy: []*plan.OrderBySpec{{Flag: plan.OrderBySpec_ASC}}}
			sqlproc.IvfHasMembershipFilter = true
			sqlproc.IvfMembershipFilterObject = membership
			sqlproc.IvfMembershipCount = 200
			var filters []*plan.Expr
			if filtered {
				include, err := ivfFuncExpr(proc.Ctx, "=", ivfColExpr(4, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(1))
				require.NoError(t, err)
				filters = []*plan.Expr{include}
			}
			idxcfg := vectorindex.IndexConfig{}
			idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
			idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
			tblcfg := vectorindex.IndexTableConfig{DbName: "db1", EntriesTable: "entries1",
				IncludeColumns: []string{"category"}, ThreadsSearch: 1}
			auto := &vectorindex.IvfFilterSelection{ExtendLists: true, CandidateFactor: 1, DecideExact: true}
			defer auto.Release()
			idx := &IvfflatSearchIndex[float32]{Version: 9, QuantMul: 1}
			_, _, err := idx.Search(sqlproc, idxcfg, tblcfg, []float32{0, 0}, vectorindex.RuntimeConfig{
				Limit: 1, Probe: 1, SearchCursor: &vectorindex.IvfSearchCursor{RankedCentroidIDs: []int64{10, 20}},
				IvfRoutePrepared: true, PushdownFilters: filters, FilterSelection: auto,
			}, 1)
			require.NoError(t, err)
			require.Empty(t, scanner.requests)
			require.False(t, auto.Counted)
			require.Len(t, scans, 1)
			require.NotNil(t, scans[0].FilterHint.BF)
			require.Equal(t, int64(1), refs.Load(), "every share of the membership is released")
			membership.Free()
			require.Zero(t, refs.Load())
		})
	}
}

// An empty membership returns no rows and selects nothing.
func TestIvfflatSelectionEmptyMembership(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	scanner := &selectingScanner{t: t, mp: proc.Mp(), blocks: [][]selectEntry{{{centroid: 10, pk: 1, vec: []float32{1, 0}, pass: true}}}}
	sqlproc := sqlexec.NewSqlProcess(proc)
	sqlproc.RelationScanner = scanner
	sqlproc.IndexReaderParam = &plan.IndexReaderParam{}
	sqlproc.IvfHasMembershipFilter = true
	idxcfg := vectorindex.IndexConfig{}
	idxcfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	idxcfg.Ivfflat.VectorType = int32(types.T_array_float32)
	auto := &vectorindex.IvfFilterSelection{ExtendLists: true, CandidateFactor: 1, DecideExact: true}
	defer auto.Release()
	idx := &IvfflatSearchIndex[float32]{Version: 9, QuantMul: 1}
	keys, _, err := idx.Search(sqlproc, idxcfg, vectorindex.IndexTableConfig{ThreadsSearch: 1}, []float32{0, 0}, vectorindex.RuntimeConfig{
		Limit: 1, Probe: 1, SearchCursor: &vectorindex.IvfSearchCursor{RankedCentroidIDs: []int64{10}},
		IvfRoutePrepared: true, FilterSelection: auto,
	}, 1)
	require.NoError(t, err)
	require.Empty(t, keys)
	require.Empty(t, scanner.requests)
}

// BenchmarkSelectionMembershipTest compares testing the primary keys of a whole block
// and keeping the rows that also pass the filters (whole) with gathering the keys of
// the rows that pass the filters and testing those (passing).
func BenchmarkSelectionMembershipTest(b *testing.B) {
	mp := mpool.MustNewZero()
	const rows = objectio.BlockMaxRows
	keys := vector.NewVec(types.T_int64.ToType(), mp)
	defer keys.Free(mp)
	members := vector.NewVec(types.T_int64.ToType(), mp)
	defer members.Free(mp)
	for i := 0; i < rows; i++ {
		_ = vector.AppendFixed(keys, int64(i*7), false, mp)
		if i%2 == 0 {
			_ = vector.AppendFixed(members, int64(i*7), false, mp)
		}
	}
	data, err := docfilter.Build(members)
	require.NoError(b, err)
	membership, err := docfilter.New(data)
	require.NoError(b, err)
	defer membership.Free()
	for _, percent := range []int{1, 10, 50, 100} {
		var passing bitmap.Bitmap
		passing.InitWithSize(rows, mp)
		var sels []int64
		for i := 0; i < rows; i++ {
			if i*percent/100 != (i+1)*percent/100 {
				passing.Add(uint64(i))
				sels = append(sels, int64(i))
			}
		}
		b.Run(fmt.Sprintf("whole/%d%%", percent), func(b *testing.B) {
			var kept bitmap.Bitmap
			kept.InitWithSize(rows, mp)
			defer kept.Free()
			for n := 0; n < b.N; n++ {
				kept.Clear()
				for i, in := range membership.TestVector(keys, nil) {
					if in != 0 {
						kept.Add(uint64(i))
					}
				}
				kept.And(&passing)
			}
		})
		b.Run(fmt.Sprintf("passing/%d%%", percent), func(b *testing.B) {
			gathered := vector.NewVec(types.T_int64.ToType(), mp)
			defer gathered.Free(mp)
			var kept []int64
			for n := 0; n < b.N; n++ {
				gathered.CleanOnlyData()
				if err := gathered.Union(keys, sels, mp); err != nil {
					b.Fatal(err)
				}
				kept, _, err = memberRows(membership, gathered, kept[:0])
				if err != nil {
					b.Fatal(err)
				}
			}
		})
		passing.Free()
	}
}
