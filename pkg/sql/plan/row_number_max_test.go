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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestRowNumberMax(t *testing.T) {
	for _, tc := range []struct {
		name, outer, inner string
		keepWindow         bool
	}{
		{"ordered", "max(rn) as n", "row_number() over (order by a) rn from bvt_test1.t1", false},
		{"filtered", "max(rn) as n", "row_number() over (order by b desc,a) rn from bvt_test1.t1 where b > 0", false},
		{"named", "max(rn) as n", "row_number() over w rn from bvt_test1.t1 window w as (order by a)", false},
		{"partition", "max(rn) as n", "row_number() over (partition by b order by a) rn from bvt_test1.t1", true},
		{"rank", "max(rn) as n", "rank() over (order by a) rn from bvt_test1.t1", true},
		{"unordered", "max(rn) as n", "row_number() over () rn from bvt_test1.t1", true},
		{"frame", "max(rn) as n", "row_number() over (order by a range between unbounded preceding and current row) rn from bvt_test1.t1", true},
		{"named frame", "max(rn) as n", "row_number() over w rn from bvt_test1.t1 window w as (order by a range between unbounded preceding and current row)", true},
		{"volatile order", "max(rn) as n", "row_number() over (order by rand()) rn from bvt_test1.t1", true},
		{"fallible order", "max(rn) as n", "row_number() over (order by 1 div a) rn from bvt_test1.t1", true},
		{"fallible filter", "max(rn) as n", "row_number() over (order by a) rn from bvt_test1.t1 where 1 div b > 0", true},
		{"computed order", "max(rn) as n", "row_number() over (order by a+0) rn from bvt_test1.t1", true},
		{"cast filter", "max(rn) as n", "row_number() over (order by a) rn from bvt_test1.t1 where cast(b as unsigned) > 0", true},
		{"extra output", "max(rn) as n", "row_number() over (order by a) rn, b from bvt_test1.t1", true},
		{"limit", "max(rn) as n", "row_number() over (order by a) rn from bvt_test1.t1 limit 1", true},
		{"distinct max", "max(distinct rn) as n", "row_number() over (order by a) rn from bvt_test1.t1", true},
		{"second consumer", "max(rn) as n, min(rn)", "row_number() over (order by a) rn from bvt_test1.t1", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			logical, err := runOneStmt(optimizer, t, "select "+tc.outer+" from (select "+tc.inner+") q")
			require.NoError(t, err)
			query := logical.GetQuery()
			require.Equal(t, tc.keepWindow, reachableNodeType(query, planpb.Node_WINDOW))
			if tc.keepWindow {
				return
			}
			require.Equal(t, []string{"n"}, query.Headings)
			columns := GetResultColumnsFromPlan(logical)
			require.Len(t, columns, 1)
			require.Equal(t, int32(types.T_uint64), columns[0].Typ.Id)
			require.False(t, columns[0].Typ.NotNullable)
			require.Empty(t, columns[0].OriginTblName)
			var count, maxCount int
			var hasFilter, scanCount bool
			var visit func(int32)
			visit = func(id int32) {
				node := query.Nodes[id]
				hasFilter = hasFilter || len(node.FilterList) > 0
				switch node.NodeType {
				case planpb.Node_AGG:
					for _, expr := range node.AggList {
						if IsBuiltinFunction(expr.GetF(), function.STARCOUNT) {
							require.Empty(t, node.GroupBy)
							count++
						}
						if IsBuiltinFunction(expr.GetF(), function.MAX) {
							maxCount++
						}
					}
				case planpb.Node_TABLE_SCAN:
					if len(node.AggList) != 0 {
						require.Len(t, node.AggList, 1)
						require.True(t, IsBuiltinFunction(node.AggList[0].GetF(), function.STARCOUNT))
						scanCount = true
					}
				}
				for _, child := range node.Children {
					visit(child)
				}
			}
			for _, step := range query.Steps {
				visit(step)
			}
			require.Equal(t, 1, count)
			require.Zero(t, maxCount)
			require.Equal(t, tc.name == "filtered", hasFilter)
			require.Equal(t, tc.name != "filtered", scanCount)
		})
	}
}

func TestRowNumberMaxConsumerGuards(t *testing.T) {
	const inner = "select row_number() over (order by a) rn from bvt_test1.t1"
	for _, tc := range []struct{ name, sql string }{
		{"rank filter", "select max(rn) from (" + inner + ") q where rn = 1"},
		{"outer limit", "select max(rn) from (" + inner + ") q limit 1"},
		{"outer having", "select max(rn) from (" + inner + ") q having max(rn) > 0"},
		{"cte", "with q as (" + inner + ") select max(rn) from q"},
		{"group", "select max(rn) from (" + inner + ") q group by rn"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
			logical, err := runOneStmt(optimizer, t, tc.sql)
			require.NoError(t, err)
			require.True(t, reachableNodeType(logical.GetQuery(), planpb.Node_WINDOW))
		})
	}
	t.Run("invalid order column", func(t *testing.T) {
		optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
		_, err := runOneStmt(optimizer, t, "select max(rn) from (select row_number() over (order by missing_column) rn from bvt_test1.t1) q")
		require.ErrorContains(t, err, "missing_column")
	})
}

func TestRowNumberMaxResult(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int64
	}{
		{"empty", 0},
		{"one", 1},
		{"signed count limit", math.MaxInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newPlanTestProcess(t)
			countType := makePlan2Int64ConstExprWithType(1).Typ
			unsigned := types.T_uint64.ToType()
			resultType := makePlan2Type(&unsigned)
			expr, err := bindRowNumberMaxResult(proc.Ctx, countType, 0, resultType)
			require.NoError(t, err)
			require.True(t, IsBuiltinFunction(expr.GetF(), function.CAST))
			require.Equal(t, int32(types.T_uint64), expr.Typ.Id)
			require.False(t, expr.Typ.NotNullable)

			input := batch.NewWithSize(1)
			input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			defer input.Clean(proc.Mp())
			require.NoError(t, vector.AppendFixed(input.Vecs[0], tc.count, false, proc.Mp()))
			input.SetRowCount(1)
			exec, err := colexec.NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			defer exec.Free()
			result, err := exec.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.Equal(t, types.T_uint64, result.GetType().Oid)
			require.Equal(t, tc.count == 0, result.IsNull(0))
			if tc.count != 0 {
				require.Equal(t, uint64(tc.count), vector.GetFixedAtNoTypeCheck[uint64](result, 0))
			}
		})
	}
}
