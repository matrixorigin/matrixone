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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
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
	old := runIvfIntegerSetSearch
	t.Cleanup(func() { runIvfIntegerSetSearch = old })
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
				RuntimeFilterData: integerSearchKeys(t, mp, domain...), L2UpperBoundType: plan.BoundType_EXCLUSIVE, L2UpperBound: 2.5}
			idx := &IvfflatSearchIndex[float32]{Version: 9}
			var cfg vectorindex.IndexConfig
			cfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
			cfg.Ivfflat.Lists = uint(tc.lists)
			tbl := vectorindex.IndexTableConfig{DbName: "db", EntriesTable: "entries", PKeyType: int32(types.T_int64)}
			var sawProbe, sawGlobal bool
			runIvfIntegerSetSearch = func(_ *sqlexec.SqlProcess, sql string, data []byte) (executor.Result, error) {
				require.Contains(t, sql, "_ivf_exact_pk_in(`__mo_index_pri_col`, ?,")
				require.Contains(t, sql, " < CAST('2.5' AS DOUBLE)")
				require.Contains(t, sql, metric.MetricTypeToDistFuncName[metric.Metric_L2sqDistance]+"(")
				filter, err := docfilter.New(data)
				require.NoError(t, err)
				defer filter.Free()
				require.True(t, filter.Exact())
				require.True(t, filter.Test(types.EncodeInt64(&domain[tc.domain-1])))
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
				run := runIvfIntegerSetSearch
				sawProbe = false
				runIvfIntegerSetSearch = func(proc *sqlexec.SqlProcess, sql string, data []byte) (executor.Result, error) {
					if strings.Contains(sql, " IN (1)") {
						return run(proc, sql, data)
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
