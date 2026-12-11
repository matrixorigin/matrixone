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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestLiteralZeroValueWindowComputedColumn(t *testing.T) {
	for _, unique := range []bool{false, true} {
		t.Run(fmt.Sprintf("unique=%t", unique), func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			table := optimizer.ctxt.tablesByQualifiedName[mockQualifiedTableName("bvt_test1", "t1")]
			require.NotNil(t, table)
			table.Cols[1].Typ.NotNullable = false
			table.Cols[1].Default.NullAbility = true
			table.Cols[1].Unique = unique

			direct, err := runOneStmt(optimizer, t, "select b as x from bvt_test1.t1 order by x")
			require.NoError(t, err)
			directColumn := GetResultColumnsFromPlan(direct)[0]
			require.Equal(t, "t1", directColumn.OriginTblName)
			require.Equal(t, unique, directColumn.Unique)

			logical, err := runOneStmt(optimizer, t, "select x from (select lag(b,0) over (partition by c order by a) x from bvt_test1.t1) w order by x")
			require.NoError(t, err)
			require.False(t, reachableNodeType(logical.GetQuery(), planpb.Node_WINDOW))
			columns := GetResultColumnsFromPlan(logical)
			require.Len(t, columns, 1)
			require.Empty(t, columns[0].OriginTblName)
			require.Empty(t, columns[0].OriginName)
			require.False(t, columns[0].Unique)
		})
	}
}

func TestLiteralZeroValueWindow(t *testing.T) {
	for _, tt := range []struct {
		name       string
		sql        string
		wantWindow bool
	}{
		{"partitioned lag", "select x from (select lag(b,0) over (partition by c order by a) x from bvt_test1.t1) w order by x", false},
		{"named lead", "select x from (select lead(b,0) over named_window x from bvt_test1.t1 window named_window as (partition by c order by a desc)) w order by x", false},
		{"unpartitioned lag", "select x from (select lag(b,0) over (order by a) x from bvt_test1.t1) w order by x", false},
		{"derived nonnull source", "select x from (select lag(b,0) over () x from (select cast(42 as signed) b) s) w order by x", true},
		{"wrapped offset", "select x from (select lag(b,cast(0 as signed)) over (order by a) x from bvt_test1.t1) w order by x", true},
		{"nonzero offset", "select x from (select lag(b,1) over (order by a) x from bvt_test1.t1) w order by x", true},
		{"default argument", "select x from (select lag(b,0,0) over (order by a) x from bvt_test1.t1) w order by x", true},
		{"second consumer", "select x, x as y from (select lag(b,0) over (order by a) x from bvt_test1.t1) w order by x", true},
		{"another window", "select x, y from (select lag(b,0) over (order by a) x, row_number() over (order by a) y from bvt_test1.t1) w order by x", true},
		{"effectful window key", "select x from (select lag(b,0) over (order by rand()) x from bvt_test1.t1) w order by x", true},
		{"outer limit", "select x from (select lag(b,0) over (order by a) x from bvt_test1.t1) w order by x limit 1", true},
		{"inner filter", "select x from (select lag(b,0) over (order by a) x from bvt_test1.t1 where b > 0) w order by x", true},
		{"unordered result", "select x from (select lag(b,0) over (order by a) x from bvt_test1.t1) w", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			table := optimizer.ctxt.tablesByQualifiedName[mockQualifiedTableName("bvt_test1", "t1")]
			require.NotNil(t, table)
			table.Cols[1].Typ.NotNullable = false
			table.Cols[1].Default.NullAbility = true
			logical, err := runOneStmt(optimizer, t, tt.sql)
			require.NoError(t, err)
			query := logical.GetQuery()
			require.Equal(t, tt.wantWindow, reachableNodeType(query, planpb.Node_WINDOW))
			if !tt.wantWindow {
				require.False(t, reachableNodeType(query, planpb.Node_PARTITION))
				require.True(t, reachableNodeType(query, planpb.Node_SORT))
				require.Equal(t, []string{"x"}, query.Headings)
				result := query.Nodes[query.Steps[0]].ProjectList[0]
				require.Equal(t, int32(types.T_int64), result.Typ.Id)
				require.False(t, result.Typ.NotNullable)
			}
		})
	}
}
