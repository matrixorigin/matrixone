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
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

func TestCoveredL2SearchCrossover(t *testing.T) {
	old, oldNative := runIvfScalarSearch, runIvfCandidateSearch
	t.Cleanup(func() { runIvfScalarSearch, runIvfCandidateSearch = old, oldNative })
	for _, tc := range []struct {
		name                string
		domain, lists, rows int
		restrictList        bool
		nativeEmpty         bool
	}{
		{name: "small scalar domain", domain: 100, lists: 2, rows: 4},
		{name: "all lists", domain: 101, lists: 1, rows: 4},
		{name: "full page in selected list", domain: 101, lists: 2, rows: 4, restrictList: true},
		{name: "short page in selected list", domain: 101, lists: 2, rows: 2, restrictList: true},
		{name: "empty selected list", domain: 101, lists: 2, restrictList: true},
		{name: "certified empty selected list", domain: 101, lists: 2, restrictList: true, nativeEmpty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithMPool(t, "", mp)
			defer proc.Free()
			sqlproc := sqlexec.NewSqlProcess(proc)
			sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{UseMembershipFilter: true, MustApply: true}}
			domain := make([]int64, tc.domain)
			for i := range domain {
				domain[i] = int64(i + 1)
			}
			rt := vectorindex.RuntimeConfig{OrigFuncName: metric.DistFn_L2Distance, Limit: 4, Probe: 1,
				RuntimeFilterData: integerSearchKeys(t, mp, domain...)}
			idx := &IvfflatSearchIndex[float32]{Version: 9}
			var cfg vectorindex.IndexConfig
			cfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
			cfg.Ivfflat.Lists = uint(tc.lists)
			scalar := vectorindex.CoveredScalar{Column: "fi`le", Type: int32(types.T_int64), Value: "-7"}
			comparison := "CAST(? AS SIGNED)"
			switch tc.name {
			case "small scalar domain":
				scalar.Type, scalar.Value, comparison = int32(types.T_varchar), "a'\x00\\?", "?"
			case "all lists":
				scalar.Type, scalar.Value, comparison = int32(types.T_uint64), "18446744073709551615", "CAST(? AS UNSIGNED)"
			}
			rt.CoveredL2Table = &vectorindex.IndexTableConfig{DbName: "db", SrcTable: "new`name", PKey: "id", EntriesTable: "entries", PKeyType: int32(types.T_int64), UpperBoundType: int8(plan.BoundType_EXCLUSIVE), UpperBound: 2.5, CoveredScalar: &scalar}
			// The cached index may come from a different statement.
			tbl := vectorindex.IndexTableConfig{SrcTable: "old_name"}
			nativeCalls, strictCalls := 0, 0
			checkScope := func(sql string) {
				t.Helper()
				require.Equal(t, tc.restrictList, strings.Contains(sql, " IN (1)"))
				require.Contains(t, sql, " ORDER BY vec_dist LIMIT 4")
			}
			runIvfCandidateSearch = func(_ *sqlexec.SqlProcess, sql string, _ []byte) (executor.Result, error) {
				nativeCalls++
				checkScope(sql)
				if tc.nativeEmpty {
					return executor.Result{}, nil
				}
				// An invalid certificate forces strict SQL to check the same lists.
				return executor.Result{Batches: []*batch.Batch{batch.NewWithSize(0)}}, nil
			}
			runIvfScalarSearch = func(_ *sqlexec.SqlProcess, sql, value string) (executor.Result, error) {
				strictCalls++
				checkScope(sql)
				require.Contains(t, sql, "`__mo_index_pri_col` IN (SELECT `id` FROM `db`.`new``name` WHERE `fi``le` = "+comparison+")")
				require.Equal(t, scalar.Value, value)
				require.NotContains(t, sql, value)
				require.Contains(t, sql, " < CAST('2.5' AS DOUBLE)")
				require.Contains(t, sql, metric.MetricTypeToDistFuncName[metric.Metric_L2sqDistance]+"(")
				bat := batch.NewWithSize(2)
				bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
				bat.Vecs[1] = vector.NewVec(types.T_float64.ToType())
				for i := 0; i < tc.rows; i++ {
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(i+1), false, mp))
					require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(i)+1.5625, false, mp))
				}
				bat.SetRowCount(tc.rows)
				return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
			}
			out, dist, err := idx.Search(sqlproc, cfg, tbl, []float32{1, 2}, rt, 1)
			require.NoError(t, err)
			if tc.domain <= keycodec.SmallMembershipKeyRows {
				require.Zero(t, nativeCalls)
			} else {
				require.Equal(t, 1, nativeCalls)
			}
			if tc.nativeEmpty {
				require.Zero(t, strictCalls)
			} else {
				require.Equal(t, 1, strictCalls)
			}
			require.Len(t, out, tc.rows)
			if tc.rows > 0 {
				require.Equal(t, int64(1), out.([]any)[0])
				require.Equal(t, 1.25, dist[0])
			}
		})
	}
}

func TestCoveredL2ReadsOnlyCertifiedPrefix(t *testing.T) {
	native := runIvfCandidateSearch
	t.Cleanup(func() { runIvfCandidateSearch = native })

	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	sqlproc := sqlexec.NewSqlProcess(proc)
	domain := make([]int64, 101)
	for i := range domain {
		domain[i] = int64(i + 1)
	}
	rt := vectorindex.RuntimeConfig{OrigFuncName: metric.DistFn_L2Distance, Limit: 4, Probe: 1,
		RuntimeFilterData: integerSearchKeys(t, mp, domain...), BackgroundQueries: make([]*plan.Query, 1)}
	cfg := vectorindex.IndexConfig{}
	cfg.Ivfflat.Lists = 1
	cfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	tbl := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", EntriesTable: "entries",
		PKey: "id", PKeyType: int32(types.T_int64), UpperBoundType: int8(plan.BoundType_INCLUSIVE),
		CoveredScalar: &vectorindex.CoveredScalar{Column: "g", Type: int32(types.T_int64), Value: "1"}}
	idx := &IvfflatSearchIndex[float32]{Version: 1}
	for _, keep := range []int{0, 1, 2, 3, 4} {
		t.Run(strconv.Itoa(keep), func(t *testing.T) {
			innerPlan := &plan.Query{Steps: []int32{0}, Nodes: []*plan.Node{{}}}
			runIvfCandidateSearch = func(_ *sqlexec.SqlProcess, _ string, _ []byte) (executor.Result, error) {
				res := executor.Result{Mp: mp, LogicalPlan: innerPlan}
				for _, first := range []int64{1, 3} {
					second := first + 1
					bat := batch.NewWithSize(5)
					bat.Vecs[0] = testutil.MakeInt64Vector([]int64{first, second}, nil, mp)
					bat.Vecs[1] = testutil.MakeFloat64Vector([]float64{float64(first * first), float64(second * second)}, nil, mp)
					bat.Vecs[2] = testutil.MakeInt64Vector([]int64{1, 1}, nil, mp)
					bat.Vecs[3] = testutil.MakeInt64Vector([]int64{1, 1}, nil, mp)
					bat.Vecs[4] = testutil.MakeVarcharVector([]string{"a", "b"}, nil, mp)
					bat.SetRowCount(2)
					res.Batches = append(res.Batches, bat)
				}
				return res, nil
			}
			tbl.UpperBound = float64(keep)
			ids, distances, err := idx.searchCoveredL2(sqlproc, cfg, tbl, []float32{0, 0}, rt, true)
			require.NoError(t, err)
			require.Len(t, ids, keep)
			require.Len(t, distances, keep)
			for i := range keep {
				require.Equal(t, int64(i+1), ids[i])
				require.Equal(t, float64(i+1), distances[i])
			}
			if keep == 0 {
				// No Go result buffers should be allocated for the rejected rows.
				require.Zero(t, cap(ids))
				require.Zero(t, cap(distances))
			}
			require.Same(t, innerPlan, rt.BackgroundQueries[0])
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestCoveredL2CandidateCertificate(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	sqlproc := sqlexec.NewSqlProcess(proc)
	keys := integerSearchKeys(t, mp, 2, 6, 10)
	set, err := docfilter.BuildKeysWithMemoryAdmission(t.Context(), keys, nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		name           string
		pk, ver, list  int64
		squared, bound float64
		typ            plan.BoundType
		want           int
		valid          bool
	}{
		{"source rounds sqrt to f32", 2, 5, 3, 2, 1.41421355, plan.BoundType_EXCLUSIVE, 1, true},
		{"excluded scalar", 3, 5, 3, 2, 2.5, plan.BoundType_INCLUSIVE, 0, false},
		{"excluded list", 2, 5, 4, 2, 2.5, plan.BoundType_INCLUSIVE, 0, false},
		{"old version", 2, 4, 3, 2, 2.5, plan.BoundType_INCLUSIVE, 0, false},
		{"inclusive", 2, 5, 3, 4, 2, plan.BoundType_INCLUSIVE, 1, true},
		{"exclusive", 2, 5, 3, 4, 2, plan.BoundType_EXCLUSIVE, 0, true},
		{"NaN", 2, 5, 3, math.NaN(), 2, plan.BoundType_INCLUSIVE, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bat := batch.NewWithSize(5)
			for i := range bat.Vecs {
				bat.Vecs[i] = vector.NewVec(types.T_int64.ToType())
			}
			bat.Vecs[1] = vector.NewVec(types.T_float64.ToType())
			defer bat.Clean(mp)
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], tc.pk, false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[1], tc.squared, false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[2], tc.ver, false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[3], tc.list, false, mp))
			require.NoError(t, vector.AppendFixed(bat.Vecs[4], int64(0), false, mp))
			bat.SetRowCount(1)
			n, valid, err := certifyCoveredL2([]*batch.Batch{bat}, set, sqlproc, types.T_int64, 5, []int64{3},
				tc.typ, tc.bound)
			require.NoError(t, err)
			require.Equal(t, tc.valid, valid)
			require.Equal(t, tc.want, n)
		})
	}
}

func TestCoveredL2CandidateBoundsBeforeEncoding(t *testing.T) {
	const maxRows = (keycodec.MembershipKeyChunkBytes - 9) / 8
	require.False(t, boundedCandidateSet(keycodec.SmallMembershipKeyRows))
	require.True(t, boundedCandidateSet(keycodec.SmallMembershipKeyRows+1))
	require.True(t, boundedCandidateSet(maxRows))
	require.False(t, boundedCandidateSet(maxRows+1))
	// The first Sorted64 set larger than a SQL parameter must also bypass
	// native serialization and proceed straight to the relational fallback.
	require.False(t, boundedCandidateSet(268435453))
}

func TestCoveredL2LargeDomainUsesScalarSemijoinInSelectedLists(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := testutil.NewProcessWithMPool(t, "", mp)
	defer proc.Free()
	sqlproc := sqlexec.NewSqlProcess(proc)
	// Reuse immutable valid frames to exercise the real search with a cardinality
	// above a 2 GiB Sorted64 parameter without materializing that much test data.
	frame := vector.NewVec(types.T_int64.ToType())
	defer frame.Free(mp)
	require.NoError(t, vector.AppendFixedList(frame, make([]int64, keycodec.KeyChunkRows), nil, mp))
	data, err := frame.MarshalBinary()
	require.NoError(t, err)
	const firstOversized = 268435453
	chunks := make([][]byte, (firstOversized+keycodec.KeyChunkRows-1)/keycodec.KeyChunkRows)
	for i := range chunks {
		chunks[i] = data
	}
	keys, err := keycodec.NewTrustedKeyPayload(t.Context(), chunks, 0, nil)
	require.NoError(t, err)
	defer keys.Release()
	require.GreaterOrEqual(t, keys.Rows(), uint64(firstOversized))

	native, strict := runIvfCandidateSearch, runIvfScalarSearch
	t.Cleanup(func() { runIvfCandidateSearch, runIvfScalarSearch = native, strict })
	runIvfCandidateSearch = func(*sqlexec.SqlProcess, string, []byte) (executor.Result, error) {
		t.Fatal("large scalar domain sent to native readers")
		return executor.Result{}, nil
	}
	var statements []string
	runIvfScalarSearch = func(_ *sqlexec.SqlProcess, sql, value string) (executor.Result, error) {
		require.Equal(t, "g", value)
		statements = append(statements, sql)
		return executor.Result{}, nil
	}
	tbl := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", PKey: "id", PKeyType: int32(types.T_int64), EntriesTable: "entries",
		UpperBoundType: int8(plan.BoundType_INCLUSIVE), UpperBound: 2.5, CoveredScalar: &vectorindex.CoveredScalar{Column: "g", Type: int32(types.T_varchar), Value: "g"}}
	rt := vectorindex.RuntimeConfig{OrigFuncName: metric.DistFn_L2Distance, Limit: 10, Probe: 1, RuntimeFilterData: keys, CoveredL2Table: &tbl}
	var cfg vectorindex.IndexConfig
	cfg.Ivfflat.Lists = 2
	cfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
	idx := &IvfflatSearchIndex[float32]{Version: 1}
	ids, _, err := idx.searchCoveredL2(sqlproc, cfg, tbl, []float32{0, 0}, rt, true)
	require.NoError(t, err)
	require.Empty(t, ids)
	require.Len(t, statements, 1)
	require.Contains(t, statements[0], " IN (1)")
	require.Contains(t, statements[0], " IN (SELECT `id` FROM `db`.`src` WHERE `g` = ?)")
	require.Contains(t, statements[0], " ORDER BY vec_dist LIMIT 10")
}
