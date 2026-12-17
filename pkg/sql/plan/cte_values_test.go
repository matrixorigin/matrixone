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

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestValuesStatementCtePublicPlan(t *testing.T) {
	for _, tc := range []struct {
		name    string
		target  string
		control string
	}{
		{
			name:    "explicit columns",
			target:  "with c(x) as (values row(1), row(2)) select x from c order by x",
			control: "select * from (values row(1), row(2)) as c(x) order by x",
		},
		{
			name:    "implicit columns and types",
			target:  "with c as (values row(1, 'x'), row(2, 'y')) select column_0, column_1 from c order by column_0",
			control: "select column_0, column_1 from (values row(1, 'x'), row(2, 'y')) as c order by column_0",
		},
		{
			name:    "body order and limit",
			target:  "with c(x) as (values row(1), row(2), row(3) order by column_0 desc limit 2) select x from c order by x",
			control: "select * from (values row(1), row(2), row(3) order by column_0 desc limit 2) as c(x) order by x",
		},
		{
			name:   "shared and repeated references",
			target: "with c(x) as (values row(1), row(2)), d(y) as (select x+1 from c) select c.x, d.y from c join d on c.x+1=d.y order by c.x",
		},
		{
			name:   "recursive keyword with nonrecursive values body",
			target: "with recursive c(x) as (values row(1), row(2)) select x from c order by x",
		},
		{
			name:   "ordinary select cte control",
			target: "with c(x) as (select 1 union all select 2) select x from c order by x",
		},
		{
			name:   "recursive select cte control",
			target: "with recursive c(x) as (select 1 union all select x+1 from c where x<2) select x from c order by x",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.target)
			require.NoError(t, err)
			if tc.control == "" {
				return
			}
			control, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.control)
			require.NoError(t, err)

			got, want := GetResultColumnsFromPlan(target), GetResultColumnsFromPlan(control)
			require.Len(t, got, len(want))
			for i := range want {
				require.Equal(t, want[i].Name, got[i].Name)
				require.Equal(t, want[i].Typ, got[i].Typ)
			}
		})
	}
}

func TestValuesStatementCteRejectsAliasArityMismatch(t *testing.T) {
	_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		"with c(x,y) as (values row(1), row(2)) select * from c")
	require.ErrorContains(t, err, "table \"c\" has 1 columns available but 2 columns specified")
}

func TestValuesStatementCtePreservesParserAST(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"with c(x) as (values row(1), row(2), row(3) order by column_0 desc limit 2) select a.x from c a join c b on a.x=b.x order by a.x", 1)
	require.NoError(t, err)
	defer stmt.Free()
	before := tree.String(stmt, dialect.MYSQL)

	_, err = BuildPlan(mock.CurrentContext(), stmt, false, nil)
	require.NoError(t, err)
	require.Equal(t, before, tree.String(stmt, dialect.MYSQL))
}
