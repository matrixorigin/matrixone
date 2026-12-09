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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestRangeScalarKeyDedupPlan(t *testing.T) {
	mock := NewMockCompilerContext(true, newPlanTestProcess(t))
	ctx := &groupingSetStatsCompilerContext{MockCompilerContext: mock, statsCache: NewStatsCache()}
	bigint := plan.Type{Id: int32(types.T_int64), NotNullable: true}
	for i, name := range []string{"range_l", "range_r"} {
		cols := []*plan.ColDef{{Name: "id", Typ: bigint, Primary: true}, {Name: "k", Typ: bigint},
			{Name: catalog.Row_ID, Typ: plan.Type{Id: int32(types.T_Rowid), NotNullable: true}, Hidden: true}}
		id := uint64(340670 + i)
		mock.objects[name] = &plan.ObjectRef{Obj: int64(id), ObjName: name, DbName: "tpch", SchemaName: "tpch"}
		mock.tables[name] = &plan.TableDef{TblId: id, Name: name, DbName: "tpch", Cols: cols,
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}, PkeyColId: 0},
			Name2ColIndex: map[string]int32{"id": 0, "k": 1, catalog.Row_ID: 2}}
	}
	const subquery = "(SELECT SUM(r.k) FROM range_r r WHERE r.id>=l.k AND r.id<l.k+4)"
	const target = "SELECT SUM(q.s) FROM (SELECT " + subquery + " AS s FROM range_l l) q"
	for _, tc := range []struct {
		name  string
		ndv   float64
		query string
		scans int
	}{
		{"repeated", 256, target, 3},
		{"unique", 8192, target, 2},
		{"unknown", 0, target, 2},
		{"guarded", 256, "SELECT CASE WHEN l.id=1 THEN " + subquery + " ELSE 7 END FROM range_l l", 2},
		{"paginated", 256, "SELECT " + subquery + " FROM range_l l LIMIT 1", 2},
		{"filtered", 256, "SELECT " + subquery + " FROM range_l l WHERE l.id<10", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, name := range []string{"range_l", "range_r"} {
				stats := NewStatsInfo()
				stats.TableName = name
				stats.TableCnt = 8192
				stats.NdvMap["id"], stats.NdvMap["k"] = 8192, tc.ndv
				stats.MaxValMap["k"] = 256
				ctx.statsCache.Set(mock.tables[name].TblId, stats)
			}
			stmt, err := mysql.ParseOne(context.Background(), tc.query, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			q := p.GetQuery()
			scans := 0
			seen := make(map[int32]bool)
			var visit func(int32)
			visit = func(id int32) {
				if seen[id] {
					return
				}
				seen[id] = true
				node := q.Nodes[id]
				if node.NodeType == plan.Node_TABLE_SCAN {
					scans++
				}
				for _, child := range node.Children {
					visit(child)
				}
			}
			for _, root := range q.Steps {
				visit(root)
			}
			require.Equal(t, tc.scans, scans)
		})
	}
}
