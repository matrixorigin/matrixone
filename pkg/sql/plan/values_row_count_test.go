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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/stretchr/testify/require"
)

func requireSingleValueScan(t *testing.T, query *planpb.Query) *planpb.Node {
	t.Helper()
	require.NotNil(t, query)
	var scans []*planpb.Node
	for _, node := range query.Nodes {
		if node.NodeType == planpb.Node_VALUE_SCAN {
			scans = append(scans, node)
		}
	}
	require.Len(t, scans, 1, query.String())
	return scans[0]
}

func requireRowsetStats(t *testing.T, node *planpb.Node, rowCount int32, columnCount int) {
	t.Helper()
	require.NotNil(t, node.RowsetData)
	require.Equal(t, rowCount, node.RowsetData.RowCount)
	require.Len(t, node.RowsetData.Cols, columnCount)
	for _, column := range node.RowsetData.Cols {
		require.Len(t, column.Data, int(rowCount))
	}
	require.NotNil(t, node.Stats)
	require.Equal(t, float64(rowCount), node.Stats.TableCnt)
	require.Equal(t, float64(rowCount), node.Stats.Cost)
	require.Equal(t, float64(rowCount), node.Stats.Outcnt)
}

func TestStandaloneValuesRowsetRowCount(t *testing.T) {
	for _, tc := range []struct {
		name          string
		sql           string
		rowCount      int32
		columnCount   int
		limit         bool
		noFromControl bool
	}{
		{
			name:        "singleton",
			sql:         "select * from (values row(7)) as v(a)",
			rowCount:    1,
			columnCount: 1,
		},
		{
			name:        "multiple rows and columns",
			sql:         "select * from (values row(7,'x'),row(8,'yy')) as v(a,b)",
			rowCount:    2,
			columnCount: 2,
		},
		{
			name:        "downstream limit",
			sql:         "select * from (values row(7),row(8)) as v(a) limit 1",
			rowCount:    2,
			columnCount: 1,
			limit:       true,
		},
		{
			name:          "no FROM singleton control",
			sql:           "select 7",
			rowCount:      1,
			noFromControl: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			query := result.GetQuery()
			scan := requireSingleValueScan(t, query)
			if tc.noFromControl {
				require.Nil(t, scan.RowsetData)
				require.Equal(t, float64(1), scan.Stats.TableCnt)
				require.Equal(t, float64(1), scan.Stats.Cost)
				require.Equal(t, float64(1), scan.Stats.Outcnt)
				return
			}

			requireRowsetStats(t, scan, tc.rowCount, tc.columnCount)
			if tc.columnCount == 2 {
				require.Equal(t, int32(types.T_int64), scan.TableDef.Cols[0].Typ.Id)
				require.Equal(t, int32(types.T_varchar), scan.TableDef.Cols[1].Typ.Id)
			}
			if tc.limit {
				root := query.Nodes[query.Steps[0]]
				require.NotNil(t, root.Limit)
				require.Equal(t, float64(1), root.Stats.Outcnt,
					"LIMIT must cap, rather than inherit or increase, the two-row input estimate")
			}
		})
	}
}

func TestPreparedStandaloneValuesRowsetRowCount(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"select * from (values row(?),row(?)) as v(a)", 1)
	require.NoError(t, err)
	defer stmt.Free()

	integer := types.T_int64.ToType()
	bound, err := BuildPreparedExecutionPlan(&mock.ctxt, stmt,
		[]PreparedSourceBinding{{Position: 0, Type: integer}, {Position: 1, Type: integer}},
		[]any{
			ParamValue{Value: int64(7), SourceType: integer, HasSourceType: true},
			ParamValue{Value: int64(8), SourceType: integer, HasSourceType: true},
		})
	require.NoError(t, err)
	scan := requireSingleValueScan(t, bound.Plan.GetQuery())
	requireRowsetStats(t, scan, 2, 1)
}
