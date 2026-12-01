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
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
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

func TestSearchUsesDocfilterForLargeIntegerOrOptionalDomains(t *testing.T) {
	const rows = 8193
	for _, exact := range []bool{true, false} {
		t.Run(strconv.FormatBool(exact), func(t *testing.T) {
			mp := mpool.MustNewZero()
			proc := testutil.NewProcessWithMPool(t, "", mp)
			sqlproc := sqlexec.NewSqlProcess(proc)
			sqlproc.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{UseMembershipFilter: true, MustApply: exact}}
			keys := make([]int64, rows)
			for i := range keys {
				keys[i] = int64(i + 1)
			}
			var rt vectorindex.RuntimeConfig
			last := []byte(strconv.Itoa(rows))
			if exact {
				rt.RuntimeFilterData = integerSearchKeys(t, mp, keys...)
				last = types.EncodeFixed(keys[rows-1])
			} else {
				vec := vector.NewVec(types.T_varchar.ToType())
				defer vec.Free(mp)
				for _, key := range keys {
					require.NoError(t, vector.AppendBytes(vec, []byte(strconv.FormatInt(key, 10)), false, mp))
				}
				data, err := vec.MarshalBinary()
				require.NoError(t, err)
				rt.RuntimeFilterData = testutil.RuntimeKeyPayload(t, data)
			}

			previous := runSql
			t.Cleanup(func() { runSql = previous })
			calls := 0
			runSql = func(p *sqlexec.SqlProcess, _ string) (executor.Result, error) {
				calls++
				filter, err := docfilter.New(p.IvfMembershipFilter)
				require.NoError(t, err)
				defer filter.Free()
				require.Equal(t, exact, filter.Exact())
				require.True(t, filter.Test(last))
				return executor.Result{}, nil
			}
			idx := &IvfflatSearchIndex[float32]{Version: 1}
			cfg := vectorindex.IndexConfig{}
			cfg.Ivfflat.Lists = 1
			cfg.Ivfflat.Metric = uint16(metric.Metric_L2Distance)
			rt.Limit = 1
			_, _, err := idx.Search(sqlproc, cfg, vectorindex.IndexTableConfig{}, []float32{0, 0}, rt, 1)
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			require.Empty(t, sqlproc.IvfMembershipFilter)
		})
	}
}

func TestSearchRequiredEmptyDomain(t *testing.T) {
	sqlproc := &sqlexec.SqlProcess{
		RuntimeFilterSpecs: []*plan.RuntimeFilterSpec{{UseMembershipFilter: true, MustApply: true}},
	}
	idx := &IvfflatSearchIndex[float32]{}
	cursor := &vectorindex.IvfSearchCursor{}
	rt := vectorindex.RuntimeConfig{SearchCursor: cursor}
	keys, distances, err := idx.Search(sqlproc, vectorindex.IndexConfig{}, vectorindex.IndexTableConfig{}, nil, rt, 1)
	require.NoError(t, err)
	require.Equal(t, []any{}, keys)
	require.Empty(t, distances)
	require.True(t, cursor.Exhausted)
}
