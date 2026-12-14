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
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// A table function on the right of a comma or JOIN whose arguments read the
// left side runs once per left row (#34649). It must be planned as APPLY over
// the one left input: a JOIN would pair every left row with the function's
// rows for every left row, and a copied left input would scan it twice.
func TestCorrelatedTableFunctionInJoinIsApply(t *testing.T) {
	fullSchema := map[string]int{"unnest": 7, "generate_series": 1}
	for _, tc := range []struct {
		name, sql string
		applies   []planpb.Node_ApplyType
		filter    bool
	}{
		{"comma unnest", `SELECT n.n_nationkey, u.value FROM nation n, unnest(n.n_name, '$') u`,
			[]planpb.Node_ApplyType{planpb.Node_CROSSAPPLY}, false},
		{"cross join unnest", `SELECT n.n_nationkey, u.value FROM nation n CROSS JOIN unnest(n.n_name) u`,
			[]planpb.Node_ApplyType{planpb.Node_CROSSAPPLY}, false},
		{"comma two levels", `SELECT n.n_nationkey, v.value FROM nation n, unnest(n.n_name, '$') u, unnest(u.value, '$') v`,
			[]planpb.Node_ApplyType{planpb.Node_CROSSAPPLY, planpb.Node_CROSSAPPLY}, false},
		{"join on generate_series", `SELECT n.n_nationkey, g.result FROM nation n JOIN generate_series(1, n.n_nationkey) g ON g.result > 1`,
			[]planpb.Node_ApplyType{planpb.Node_CROSSAPPLY}, true},
		{"left join unnest", `SELECT n.n_nationkey, u.value FROM nation n LEFT JOIN unnest(n.n_name, '$') u ON true`,
			[]planpb.Node_ApplyType{planpb.Node_OUTERAPPLY}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			var applies []planpb.Node_ApplyType
			scans, filters := 0, 0
			for _, node := range p.GetQuery().Nodes {
				switch node.NodeType {
				case planpb.Node_JOIN:
					t.Fatalf("correlated table function planned as JOIN %s", node.JoinType)
				case planpb.Node_APPLY:
					applies = append(applies, node.ApplyType)
				case planpb.Node_TABLE_SCAN:
					scans++
				case planpb.Node_FUNCTION_SCAN:
					require.Empty(t, node.Children, "APPLY feeds the function its left rows")
					// Under APPLY a function computes its whole schema: some
					// (fulltext_index_tokenize, the index builders) write
					// their columns by position.
					require.Len(t, node.TableDef.Cols, fullSchema[node.TableDef.TblFunc.Name])
				case planpb.Node_FILTER:
					filters++
				}
			}
			require.Equal(t, tc.applies, applies)
			require.Equal(t, 1, scans, "the left input is scanned once")
			if tc.filter {
				require.Positive(t, filters, "the ON condition must not be dropped")
			}
		})
	}
}

func TestCorrelatedTableFunctionRejectsOtherJoins(t *testing.T) {
	_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		`SELECT n.n_nationkey, u.value FROM nation n RIGHT JOIN unnest(n.n_name, '$') u ON true`)
	require.ErrorContains(t, err, "correlated table function requires INNER or CROSS JOIN")
}
