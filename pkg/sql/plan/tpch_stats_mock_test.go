// Copyright 2026 Matrix Origin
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

package plan

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

// optimizeTPCHWithStats plans sql against the mock TPC-H catalog with SF100
// statistics. Each column gets its TPC-H cardinality: key columns the size of
// the table they reference, low-cardinality columns and dates their value
// counts, the other columns their table's row count. Keys and dates get their
// TPC-H min/max values. ndv overrides a column's NDV, width its average bytes
// per row, where 0 leaves them unknown.
func optimizeTPCHWithStats(t *testing.T, sql string, ndv map[string]float64, width ...map[string]float64) *planpb.Query {
	t.Helper()
	rows := map[string]float64{"nation": 25, "region": 5, "part": 20e6, "supplier": 1e6,
		"partsupp": 80e6, "customer": 15e6, "orders": 150e6, "lineitem": 600037902}
	cardinality := map[string]float64{
		"orderkey": 150e6, "custkey": 15e6, "partkey": 20e6, "suppkey": 1e6, "nationkey": 25, "regionkey": 5,
		"l_returnflag": 3, "l_linestatus": 2, "l_shipmode": 7, "l_shipinstruct": 4,
		"o_orderstatus": 3, "o_orderpriority": 5, "c_mktsegment": 5, "n_name": 25, "r_name": 5,
		"p_brand": 25, "p_container": 40, "p_size": 50, "p_type": 150,
		"l_shipdate": 2526, "l_commitdate": 2466, "l_receiptdate": 2554, "o_orderdate": 2406,
	}
	date := func(y int32, m, d uint8) float64 { return float64(types.DateFromCalendar(y, m, d)) }
	dates := map[string][2]float64{
		"o_orderdate":   {date(1992, 1, 1), date(1998, 8, 2)},
		"l_shipdate":    {date(1992, 1, 2), date(1998, 12, 1)},
		"l_commitdate":  {date(1992, 1, 31), date(1998, 10, 31)},
		"l_receiptdate": {date(1992, 1, 3), date(1998, 12, 31)},
	}
	mock := NewMockCompilerContext(false, newPlanTestProcess(t))
	cache := NewStatsCache()
	for name, count := range rows {
		table := mock.tables[name]
		require.NotNil(t, table)
		stats := NewStatsInfo()
		stats.TableName, stats.TableCnt = name, count
		stats.AccurateObjectNumber = 1
		stats.BlockNumber = int64(count/8192) + 1
		for _, col := range table.Cols {
			n, isKey := count, false
			if c, ok := cardinality[col.Name]; ok {
				n = c
			} else if i := strings.IndexByte(col.Name, '_'); i >= 0 {
				if c, ok := cardinality[col.Name[i+1:]]; ok {
					n, isKey = c, true
				}
			}
			if o, ok := ndv[col.Name]; ok {
				n = o
			}
			stats.NdvMap[col.Name] = min(n, count)
			if isKey {
				stats.MinValMap[col.Name], stats.MaxValMap[col.Name] = 1, cardinality[col.Name[strings.IndexByte(col.Name, '_')+1:]]
			} else if r, ok := dates[col.Name]; ok {
				stats.MinValMap[col.Name], stats.MaxValMap[col.Name] = r[0], r[1]
			}
			stats.DataTypeMap[col.Name] = uint64(col.Typ.Id)
			stats.SizeMap[col.Name] = uint64(count) * 8
			for _, override := range width {
				if bytes, ok := override[col.Name]; ok {
					stats.SizeMap[col.Name] = uint64(count * bytes)
				}
			}
		}
		cache.Set(table.TblId, stats)
	}
	ctx := &fixedStatsCompilerContext{statsCacheCompilerContext: &statsCacheCompilerContext{MockCompilerContext: mock, statsCache: cache}}
	stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	query, err := NewBaseOptimizer(ctx).Optimize(stmts[0], false, nil)
	require.NoError(t, err)
	return query
}
