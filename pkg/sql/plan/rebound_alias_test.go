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

// A name in HAVING or ORDER BY that stands for a select item must stand for the
// same item when the parsed query block is bound again.
func TestQueryBlockBoundTwiceKeepsSelectItems(t *testing.T) {
	const grouped = "select +n_nationkey group by n_nationkey"
	for _, tc := range []struct{ name, sql string }{
		{"rollup", "select (select count(*) from (" + grouped + " with rollup having n_nationkey = 1) q) from nation n"},
		{"cube", "select (select count(*) from (select +n_nationkey group by cube(n_nationkey) having n_nationkey = 1) q) from nation n"},
		{"rollup with window", `select (select count(*) from (select +n_nationkey, row_number() over () as rn
			group by n_nationkey with rollup having n_nationkey = 1) q) from nation n`},
		{"cte read twice", "select (with c as (" + grouped + " having n_nationkey = 1) select count(*) from c c1, c c2) from nation n"},
		{"order by in cte read twice", `select (with c as (select -n_nationkey as n_nationkey order by n_nationkey + 1 limit 1)
			select count(*) from c c1, c c2) from nation n`},
		{"order by with repeated aliases in cte read twice", `select (with c as (select -n_nationkey as n_nationkey, 1 as z, 2 as z
			order by n_nationkey + 1 limit 1) select count(*) from c c1, c c2) from nation n`},
		{"order by a repeated alias in cte read twice", `select (with c as (select n_nationkey as n_nationkey, -n_nationkey as n_nationkey
			order by n_nationkey + 1 limit 1) select count(*) from c c1, c c2) from nation n`},
		{"order by with repeated aliases in single block", `select (select count(*) from (select -n_nationkey as n_nationkey, 1 as z, 2 as z
			order by n_nationkey + 1 limit 1) q) from nation n`},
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

// A view that selects * stores its text after binding. The text must hold the
// resolved sort expression: a column that is added later can have the same name
// as the alias and would take its place.
func TestViewTextKeepsResolvedOrderAlias(t *testing.T) {
	optimizer := newTestOptimizer(t)
	p := mustPlan(t, optimizer, "create view v as select *, -n_nationkey as x from nation order by x + 1 limit 1")
	var text string
	for _, def := range p.GetDdl().GetCreateView().GetTableDef().GetDefs() {
		for _, property := range def.GetProperties().GetProperties() {
			text += property.Value
		}
	}
	text += p.GetDdl().GetCreateView().GetTableDef().GetViewSql().GetView()
	require.Contains(t, text, "order by (-")
	require.NotContains(t, text, "(`x`)")
}
