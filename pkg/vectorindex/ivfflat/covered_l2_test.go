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
	"errors"
	"fmt"
	"math"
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
	// An unverified native result must route all cases through strict SQL.
	runIvfCandidateSearch = func(_ *sqlexec.SqlProcess, _ string, _ []byte) (executor.Result, error) {
		return executor.Result{Batches: []*batch.Batch{batch.NewWithSize(0)}}, nil
	}
	for _, tc := range []struct {
		name                                 string
		domain, lists, probeRows, globalRows int
		wantProbe, wantGlobal, returnGlobal  bool
	}{
		{"small scalar domain", 100, 2, 0, 5, false, true, true},
		{"all lists", 101, 1, 0, 5, false, true, true},
		{"probe proves large domain", 200, 2, 101, 0, true, false, false},
		{"global exactly one hundred", 200, 2, 6, 100, true, true, true},
		{"large global retains sparse probe", 200, 2, 2, 101, true, true, false},
		{"empty probe and large global", 200, 2, 0, 101, true, true, false},
		{"empty global", 200, 2, 0, 0, true, true, true},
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
			var sawProbe, sawGlobal bool
			runIvfScalarSearch = func(_ *sqlexec.SqlProcess, sql, value string) (executor.Result, error) {
				require.Contains(t, sql, "`__mo_index_pri_col` IN (SELECT `id` FROM `db`.`new``name` WHERE `fi``le` = "+comparison+")")
				require.Equal(t, scalar.Value, value)
				require.NotContains(t, sql, value)
				require.Contains(t, sql, " < CAST('2.5' AS DOUBLE)")
				require.Contains(t, sql, metric.MetricTypeToDistFuncName[metric.Metric_L2sqDistance]+"(")
				probed := strings.Contains(sql, " IN (1)")
				rows := tc.globalRows
				var first int64 = 1
				if probed {
					require.False(t, sawProbe)
					sawProbe = true
					rows = tc.probeRows
					first = 11
				} else {
					require.False(t, sawGlobal)
					sawGlobal = true
				}
				fetch := 101
				if !tc.wantProbe {
					fetch = 4
				}
				require.Contains(t, sql, fmt.Sprintf(" LIMIT %d", fetch))
				witness := !probed && tc.wantProbe
				require.Equal(t, !witness, strings.Contains(sql, " ORDER BY vec_dist"))
				bat := batch.NewWithSize(2)
				bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
				bat.Vecs[1] = vector.NewVec(types.T_float64.ToType())
				for i := 0; i < min(rows, fetch); i++ {
					row := i
					if witness {
						row = min(rows, fetch) - 1 - i
					}
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], first+int64(row), false, mp))
					require.NoError(t, vector.AppendFixed(bat.Vecs[1], float64(row)+1.5625, false, mp))
				}
				bat.SetRowCount(bat.Vecs[0].Length())
				return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
			}
			out, dist, err := idx.Search(sqlproc, cfg, tbl, []float32{1, 2}, rt, 1)
			require.NoError(t, err)
			require.Equal(t, tc.wantProbe, sawProbe)
			require.Equal(t, tc.wantGlobal, sawGlobal)
			rows, first := tc.probeRows, int64(11)
			if tc.returnGlobal {
				rows, first = tc.globalRows, 1
			}
			require.Len(t, out, min(rows, 4))
			if rows > 0 {
				require.Equal(t, first, out.([]any)[0])
				require.Equal(t, 1.25, dist[0])
			}
			if tc.wantProbe && tc.wantGlobal {
				sentinel := errors.New("cancelled while checking the global domain")
				run := runIvfScalarSearch
				sawProbe = false
				runIvfScalarSearch = func(proc *sqlexec.SqlProcess, sql, value string) (executor.Result, error) {
					if strings.Contains(sql, " IN (1)") {
						return run(proc, sql, value)
					}
					return executor.Result{}, sentinel
				}
				_, dist, err = idx.Search(sqlproc, cfg, tbl, []float32{1, 2}, rt, 1)
				require.ErrorIs(t, err, sentinel)
				require.Nil(t, dist)
			}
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

func TestCoveredL2LargeDomainUsesSourceForGlobalWitness(t *testing.T) {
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
	require.Len(t, statements, 2)
	require.Contains(t, statements[0], " IN (1)")
	require.Contains(t, statements[0], " ORDER BY vec_dist LIMIT 101")
	require.NotContains(t, statements[1], " IN (1)")
	require.NotContains(t, statements[1], "ORDER BY")
	require.Contains(t, statements[1], " LIMIT 101")
}
