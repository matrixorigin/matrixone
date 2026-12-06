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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestUnequalWitnessScope(t *testing.T) {
	const probe = "select p_partkey from part where p_partkey in (select a.l_partkey from lineitem a, lineitem b"
	for _, tc := range []struct {
		name, condition string
		domain          float64
		scans           int
		extraRows       float64
	}{
		{"internal pair", "a.l_suppkey <> b.l_suppkey", 100, 1, 0},
		{"asymmetric row restriction", "a.l_suppkey <> b.l_suppkey and b.l_linenumber=3", 100, 2, 0},
		{"already near unique", "a.l_suppkey <> b.l_suppkey", 10000, 2, 0},
		{"large retained relation is not eliminated work", "a.l_suppkey <> b.l_suppkey and z.ps_partkey = a.l_partkey", 100, 2, 1000000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockCompilerContext(false, newPlanTestProcess(t))
			cache := NewStatsCache()
			sql := probe
			if tc.extraRows > 0 {
				sql += ", partsupp z"
			}
			sql += " where a.l_partkey=b.l_partkey and " + tc.condition + ")"
			for _, name := range []string{"lineitem", "part", "partsupp"} {
				s := NewStatsInfo()
				s.TableName = name
				s.TableCnt = 10000
				if name == "partsupp" && tc.extraRows > 0 {
					s.TableCnt = tc.extraRows
				}
				s.AccurateObjectNumber = 1
				s.BlockNumber = 2
				for _, c := range mock.tables[name].Cols {
					s.NdvMap[c.Name] = tc.domain
				}
				cache.Set(mock.tables[name].TblId, s)
			}
			ctx := &fixedStatsCompilerContext{statsCacheCompilerContext: &statsCacheCompilerContext{MockCompilerContext: mock, statsCache: cache}}
			stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			q, err := NewBaseOptimizer(ctx).Optimize(stmts[0], false, nil)
			require.NoError(t, err)
			require.Equal(t, tc.scans, countReachableTableScans(q, "lineitem"))
		})
	}
}
