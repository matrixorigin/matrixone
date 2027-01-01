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
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// A name in HAVING or ORDER BY that stands for a select item must still be that
// name when the same parsed query block is bound again.
func TestQueryBlockBoundTwiceKeepsSelectedNames(t *testing.T) {
	const grouped = "select +n_nationkey group by n_nationkey"
	for _, tc := range []struct{ name, sql string }{
		{"rollup", "select (select count(*) from (" + grouped + " with rollup having n_nationkey = 1) q) from nation n"},
		{"cube", "select (select count(*) from (select +n_nationkey group by cube(n_nationkey) having n_nationkey = 1) q) from nation n"},
		{"rollup with window", `select (select count(*) from (select +n_nationkey, row_number() over () as rn
			group by n_nationkey with rollup having n_nationkey = 1) q) from nation n`},
		{"cte read twice", "select (with c as (" + grouped + " having n_nationkey = 1) select count(*) from c c1, c c2) from nation n"},
		{"order by in cte read twice", `select (with c as (select -n_nationkey as n_nationkey order by n_nationkey + 1 limit 1)
			select count(*) from c c1, c c2) from nation n`},
		{"single block", "select (select count(*) from (" + grouped + " having n_nationkey = 1) q) from nation n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			first, err := BuildPlan(newTestOptimizer(t).CurrentContext(), stmt, false, nil)
			require.NoError(t, err)
			second, err := BuildPlan(newTestOptimizer(t).CurrentContext(), stmt, false, nil)
			require.NoError(t, err)
			require.Equal(t, first.String(), second.String())
			require.NotEmpty(t, tree.String(stmt, dialect.MYSQL))
		})
	}
}

func TestRestoreExpandedAliases(t *testing.T) {
	name := tree.NewUnresolvedColName("id")
	item := tree.NewUnaryExpr(tree.UNARY_PLUS, tree.NewUnresolvedColName("id"))
	bc := NewBindContext(nil, nil)

	stored := bc.wrapAliasExpansion(item, 3, name).(*tree.ParenExpr)
	temporary := bc.wrapAliasExpansion(item, 4, nil).(*tree.ParenExpr)
	_, pos, ok := bc.isAliasExpansion(stored)
	require.True(t, ok)
	require.EqualValues(t, 3, pos)

	bc.restoreExpandedAliases()
	require.Same(t, name, stored.Expr)
	require.Same(t, item, temporary.Expr)
	_, _, ok = bc.isAliasExpansion(stored)
	require.False(t, ok)
}
