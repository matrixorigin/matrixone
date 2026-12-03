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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

type coveredAdmission struct {
	calls, denyAt int
	onDeny        func()
	held          int64
}

func (a *coveredAdmission) Acquire(size int64) (int64, bool) {
	a.calls++
	if a.calls == a.denyAt {
		if a.onDeny != nil {
			a.onDeny()
		}
		return a.held, false
	}
	a.held += size
	return a.held, true
}

func (a *coveredAdmission) Release(size int64) int64 {
	a.held -= size
	return a.held
}

func TestCoveredL2OptionalHintAdmission(t *testing.T) {
	native, strict := runIvfCandidateSearch, runIvfScalarSearch
	t.Cleanup(func() { runIvfCandidateSearch, runIvfScalarSearch = native, strict })
	for _, tc := range []struct {
		name            string
		denyAt          int
		cancel, corrupt bool
	}{
		{name: "build denied", denyAt: 1},
		{name: "certificate denied", denyAt: 2},
		{name: "cancel on denial", denyAt: 2, cancel: true},
		{name: "malformed certificate", corrupt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			gate := &coveredAdmission{denyAt: tc.denyAt}
			if tc.cancel {
				gate.onDeny = cancel
			}
			moruntime.RunTest(t.Name(), func(rt moruntime.Runtime) {
				rt.SetGlobalVariables(moruntime.CNMemoryThrottler, gate)
				t.Cleanup(func() { rt.CompareAndDeleteGlobalVariables(moruntime.CNMemoryThrottler, gate) })
			})
			cn := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(ctx, t.Name(), nil, 0, nil))
			mp := mpool.MustNewZero()
			domain := make([]int64, 101)
			for i := range domain {
				domain[i] = int64(i + 1)
			}
			keys := integerSearchKeys(t, mp, domain...)
			cfg := vectorindex.IndexConfig{}
			cfg.Ivfflat.Lists = 1
			cfg.Ivfflat.Metric = uint16(metric.Metric_L2sqDistance)
			tbl := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", PKey: "id", EntriesTable: "entries", PKeyType: int32(types.T_int64),
				UpperBoundType: int8(plan.BoundType_INCLUSIVE), UpperBound: 3, CoveredScalar: &vectorindex.CoveredScalar{Column: "g", Type: int32(types.T_int64), Value: "7"}}
			search := vectorindex.RuntimeConfig{OrigFuncName: metric.DistFn_L2Distance, Limit: 10, Probe: 1, RuntimeFilterData: keys, CoveredL2Table: &tbl}
			nativeCalls, strictCalls := 0, 0
			runIvfCandidateSearch = func(_ *sqlexec.SqlProcess, _ string, set []byte) (executor.Result, error) {
				nativeCalls++
				if tc.corrupt {
					set[0] = 0xff
				}
				// Certifying (or declining) the native batch transfers no result or
				// allocation to the strict caller.
				b := batch.NewWithSize(1)
				b.Vecs[0] = testutil.MakeInt64Vector([]int64{99}, nil, mp)
				b.SetRowCount(1)
				return executor.Result{Mp: mp, Batches: []*batch.Batch{b}}, nil
			}
			runIvfScalarSearch = func(_ *sqlexec.SqlProcess, sql, value string) (executor.Result, error) {
				strictCalls++
				require.Zero(t, mp.CurrNB())
				require.Contains(t, sql, "IN (SELECT `id` FROM `db`.`src`")
				require.Equal(t, "7", value)
				b := batch.NewWithSize(2)
				b.Vecs[0] = testutil.MakeInt64Vector([]int64{7}, nil, mp)
				b.Vecs[1] = testutil.MakeFloat64Vector([]float64{4}, nil, mp)
				b.SetRowCount(1)
				return executor.Result{Mp: mp, Batches: []*batch.Batch{b}}, nil
			}
			idx := &IvfflatSearchIndex[float32]{Version: 1}
			ids, distances, err := idx.searchCoveredL2(cn, cfg, tbl, []float32{0, 0}, search, true)
			if tc.cancel {
				require.ErrorIs(t, err, context.Canceled)
				require.Zero(t, strictCalls)
			} else if tc.corrupt {
				require.ErrorContains(t, err, "unknown filter tag")
				require.Zero(t, strictCalls)
			} else {
				require.NoError(t, err)
				require.Equal(t, []any{int64(7)}, ids)
				require.Equal(t, []float64{2}, distances)
				require.Equal(t, 1, strictCalls)
			}
			if tc.denyAt == 1 {
				require.Zero(t, nativeCalls)
			} else {
				require.Equal(t, 1, nativeCalls)
			}
			require.Zero(t, gate.held)
			require.Zero(t, mp.CurrNB())
		})
	}
}
