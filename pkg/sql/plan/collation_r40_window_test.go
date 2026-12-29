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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestR40WindowPhysicalCollationKeys(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = "CREATE TABLE r40_window (id INT, s LONGTEXT COLLATE utf8mb4_unicode_ci, a VARCHAR(20) COLLATE utf8mb4_0900_ai_ci)"
	p, err := buildSingleStmt(mock, t, ddl)
	require.NoError(t, err)
	td := p.GetDdl().GetCreateTable().TableDef
	td.Createsql, td.TblId = ddl, 9400
	mock.ctxt.objects["r40_window"] = &planpb.ObjectRef{Obj: 9400, SchemaName: "tpch", ObjName: "r40_window"}
	mock.ctxt.tables["r40_window"] = td

	for _, tc := range []struct {
		column, partitionKey, orderKey string
		sourceType                     types.T
	}{
		{"s", "_unicode_ci_key", "_unicode_ci_order_key", types.T_text},
		{"a", "_uca0900_ai_ci_key", "_uca0900_ai_ci_key", types.T_varchar},
	} {
		t.Run(tc.column, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, "SELECT "+tc.column+", RANK() OVER (PARTITION BY "+tc.column+" ORDER BY "+tc.column+" DESC) FROM r40_window")
			require.NoError(t, err)
			assertNoPlannerOnlyCollationInPlan(t, p)
			var partition, window *planpb.Node
			for _, node := range reachableIndexOrderNodes(p) {
				switch node.NodeType {
				case planpb.Node_PARTITION:
					partition = node
				case planpb.Node_WINDOW:
					window = node
				}
			}
			require.NotNil(t, partition)
			require.NotNil(t, window)
			require.Len(t, partition.OrderBy, 1)
			spec := window.WinSpecList[0].GetW()
			require.Len(t, spec.PartitionBy, 1)
			require.Len(t, spec.OrderBy, 1)
			for _, key := range []*planpb.Expr{partition.OrderBy[0].Expr, spec.PartitionBy[0]} {
				require.NotNil(t, key.GetF())
				require.Equal(t, tc.partitionKey, key.GetF().Func.ObjName)
				require.Equal(t, int32(tc.sourceType), key.GetF().Args[0].Typ.Id)
			}
			key := spec.OrderBy[0].Expr
			require.NotNil(t, key.GetF())
			require.Equal(t, tc.orderKey, key.GetF().Func.ObjName)
			require.Equal(t, int32(tc.sourceType), key.GetF().Args[0].Typ.Id)
			require.NotZero(t, spec.OrderBy[0].Flag&planpb.OrderBySpec_DESC)
			root := p.GetQuery().Nodes[p.GetQuery().Steps[0]]
			require.Equal(t, int32(tc.sourceType), root.ProjectList[0].Typ.Id)
		})
	}
}
