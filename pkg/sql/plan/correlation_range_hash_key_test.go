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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// The aggregate above a range-correlated scalar subquery groups by the outer
// row's columns and its row ID. The row ID determines the others, so it is
// the only hash key, also with a second subquery and over a CTE (#35671). An
// integer primary key that is already the only hash key stays.
func TestRangeReaggregationHashesOnRowID(t *testing.T) {
	const scalar = `(SELECT COUNT(*) FROM REGION r WHERE r.R_REGIONKEY <= d.N_REGIONKEY)`
	for _, tc := range []struct {
		name, sql  string
		keepsPK    bool
		aggregates int
	}{
		{"table", `SELECT SUM(LENGTH(d.N_COMMENT) + ` + scalar + `) FROM NATION d`, true, 1},
		{"CTE", `WITH d AS (SELECT * FROM NATION) SELECT SUM(LENGTH(d.N_COMMENT) + ` + scalar + `) FROM d`, false, 1},
		{"two subqueries over a CTE", `WITH d AS (SELECT * FROM NATION) SELECT SUM(LENGTH(d.N_COMMENT) + LENGTH(d.N_NAME)), SUM(` + scalar + `) FROM d WHERE 0 < ` +
			`(SELECT COUNT(*) FROM REGION r WHERE r.R_REGIONKEY < d.N_NATIONKEY)`, false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(true, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			query := p.GetQuery()
			require.Nil(t, query.Correlation, "the subqueries become joins")
			grouped := 0
			for _, n := range query.Nodes {
				rowID := -1
				for i, g := range n.GetGroupBy() {
					if col := g.GetCol(); col != nil && col.Name != "" && hasRowIDName(col.Name) {
						rowID = i
					}
				}
				if rowID < 0 || len(n.GroupBy) < 2 {
					continue
				}
				grouped++
				if tc.keepsPK {
					// An integer primary key hashes faster than the row ID.
					require.Len(t, n.GroupByHashKey, 1)
					require.Equal(t, "n_nationkey", lowerColName(n.GroupBy[n.GroupByHashKey[0]]))
					continue
				}
				require.Len(t, n.GroupByHashKey, 1, "aggregate %d groups by %d columns", n.NodeId, len(n.GroupBy))
				key := n.GroupBy[n.GroupByHashKey[0]].GetCol()
				require.True(t, key != nil && hasRowIDName(key.Name), "aggregate %d hashes on %v", n.NodeId, n.GroupBy[n.GroupByHashKey[0]])
			}
			require.Equal(t, tc.aggregates, grouped, "aggregates that group by the row ID")
		})
	}
}

func lowerColName(e *planpb.Expr) string {
	col := e.GetCol()
	if col == nil {
		return ""
	}
	name := strings.ToLower(col.Name)
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		name = name[i+1:]
	}
	return name
}

func hasRowIDName(name string) bool {
	return name == catalog.Row_ID || len(name) > len(catalog.Row_ID) && name[len(name)-len(catalog.Row_ID)-1:] == "."+catalog.Row_ID
}
