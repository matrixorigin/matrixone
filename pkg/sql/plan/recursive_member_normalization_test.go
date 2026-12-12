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

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestRecursiveMemberRetainsLocalWith(t *testing.T) {
	for _, member := range []string{
		"(with step as (select 1 as d) select n+d from r join step on true where n<3 limit 3)",
		"((with step as (select 1 as d) select n+d from r join step on true where n<3 limit 3))",
	} {
		t.Run(member, func(t *testing.T) {
			opt := NewMockOptimizer(false, newPlanTestProcess(t))
			_, err := runOneStmt(opt, t, "with recursive r(n) as (select 1 union all "+member+") select n from r")
			require.NoError(t, err, "local WITH must reach recursive-member binding")
		})
	}
}

func TestRecursiveMemberRejectsOrderBy(t *testing.T) {
	for _, member := range []string{
		"(select n+1 from r where n<3 order by n limit 3)",
		"((select n+1 from r where n<3 order by n) limit 3)",
	} {
		t.Run(member, func(t *testing.T) {
			opt := NewMockOptimizer(false, newPlanTestProcess(t))
			_, err := runOneStmt(opt, t, "with recursive r(n) as (select 1 union all "+member+") select n from r")
			require.ErrorContains(t, err, "order by in recursive cte", "unsupported ORDER BY must not be silently dropped")
		})
	}
}

func TestRecursiveMemberLimitDoesNotMutateDeclaration(t *testing.T) {
	opt := NewMockOptimizer(false, newPlanTestProcess(t))
	sql := `with recursive r(n) as (
        select 1 union all (select n+1 from r where n<10 limit 3 offset 1)
    ) select a.n,b.n from (select n from r) a join (select n from r) b on a.n=b.n`
	statements, err := mysql.Parse(t.Context(), sql, 1)
	require.NoError(t, err)
	defer statements[0].Free()
	declaration := statements[0].(*tree.Select).With.CTEs[0].Stmt.(*tree.Select)
	member := declaration.Select.(*tree.UnionClause).Right.(*tree.ParenSelect)
	originalLimit := member.Select.Limit
	require.NotNil(t, originalLimit)
	for range 2 {
		_, err = BuildPlan(opt.CurrentContext(), statements[0], false, nil)
		require.NoError(t, err, "independent consumers and repeated planning must not see a duplicate LIMIT")
		require.Nil(t, declaration.Limit, "hoisting must remain local to a single binding")
		require.Same(t, originalLimit, member.Select.Limit, "the declared member keeps its original result window")
	}
}

func TestRecursiveMemberNestedWithScopes(t *testing.T) {
	for _, inner := range []string{
		"with u as (select 1 as x) select n from t",
		"with u as (select n+2 as n from t) select n from u",
		"with t as (select n+1 as n from t) select n from t",
		"with t as (select 7 as n) select n from t",
	} {
		t.Run(inner, func(t *testing.T) {
			opt := NewMockOptimizer(false, newPlanTestProcess(t))
			_, err := runOneStmt(opt, t, "with recursive t(n) as (select 1 union all (with t as (select 5 as n) ("+inner+") limit 1)) select n from t order by n")
			require.NoError(t, err, "nested WITH must retain each enclosing declaration frame")
		})
	}
}

func TestParenthesizedWithKeepsEnclosingScope(t *testing.T) {
	opt := NewMockOptimizer(false, newPlanTestProcess(t))
	_, err := runOneStmt(opt, t, "with t as (select 5 as n) (with u as (select 1 as x) select n from t) limit 1")
	require.NoError(t, err, "flattened parentheses must preserve WITH scopes outside recursive CTEs too")
}
