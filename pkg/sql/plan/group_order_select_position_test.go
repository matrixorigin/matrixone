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

func plannedGroupKeys(t *testing.T, sql string) []string {
	t.Helper()
	optimizer := NewMockOptimizer(false, newPlanTestProcess(t))
	optimizer.CurrentContext().(*MockCompilerContext).SetSqlModeOverride("")
	logicPlan, err := runOneStmt(optimizer, t, sql)
	require.NoError(t, err)
	agg := firstReachableNode(logicPlan.GetQuery(), planpb.Node_AGG)
	require.NotNil(t, agg, "GROUP BY constants and ordinals must retain real grouping")
	require.NotEmpty(t, agg.GroupBy)
	keys := make([]string, len(agg.GroupBy))
	for i, expr := range agg.GroupBy {
		keys[i], err = projectExprKey(expr)
		require.NoError(t, err)
	}
	return keys
}

func TestGroupByUnaryPlusUsesSelectOrdinal(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ordinal  string
		explicit string
	}{
		{name: "first expression", ordinal: "+1", explicit: "ename"},
		{name: "second expression", ordinal: "+2", explicit: "deptno"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := "select ename, deptno, count(*) from constraint_test.emp group by "
			require.Equal(t,
				plannedGroupKeys(t, query+tc.explicit),
				plannedGroupKeys(t, query+tc.ordinal),
			)
		})
	}

	t.Run("parenthesized unary plus", func(t *testing.T) {
		require.Equal(t,
			plannedGroupKeys(t, "select ename, count(*) from constraint_test.emp group by ename"),
			plannedGroupKeys(t, "select ename, count(*) from constraint_test.emp group by (+1)"),
		)
	})

	t.Run("parenthesized bare integer keeps ordinal behavior", func(t *testing.T) {
		require.Equal(t,
			plannedGroupKeys(t, "select ename, count(*) from constraint_test.emp group by 1"),
			plannedGroupKeys(t, "select ename, count(*) from constraint_test.emp group by (1)"),
		)
	})
}

func TestGroupByUnaryPlusOrdinalPassesStrictGrouping(t *testing.T) {
	_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
		"select ename, count(*) from constraint_test.emp group by +1")
	require.NoError(t, err)
}

func TestGroupByUnaryPlusPreservesConstantAndErrorBoundaries(t *testing.T) {
	ordinalKeys := plannedGroupKeys(t,
		"select ename, count(*) from constraint_test.emp group by 1")
	for _, constant := range []string{"1+0", "null", "1.0", "-1", "+1.0"} {
		t.Run("constant "+constant, func(t *testing.T) {
			require.NotEqual(t, ordinalKeys, plannedGroupKeys(t,
				"select ename, count(*) from constraint_test.emp group by "+constant))
		})
	}

	for _, ordinal := range []string{"+0", "+99"} {
		t.Run("invalid "+ordinal, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
				"select ename, count(*) from constraint_test.emp group by "+ordinal)
			require.ErrorContains(t, err, "GROUP BY position "+ordinal[1:]+" is not in select list")
		})
	}
}

func TestGroupByOrdinalRejectsGroupingSetHiddenOrderProjection(t *testing.T) {
	for _, ordinal := range []string{"2", "+2", "(+2)"} {
		t.Run("hidden position "+ordinal, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
				"select count(*) from nation group by "+ordinal+" with rollup order by n_nationkey+1")
			require.ErrorContains(t, err, "GROUP BY position 2 is not in select list")
		})
	}

	t.Run("visible ordinal remains usable", func(t *testing.T) {
		_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
			"select n_regionkey, count(*) from nation group by +1 with rollup order by sum(n_nationkey)+1")
		require.NoError(t, err)
	})
}

func TestGroupByUnaryPlusOrdinalRollupWindowRemapping(t *testing.T) {
	for _, ordinal := range []string{"2", "+2", "(+2)"} {
		t.Run("visible projection "+ordinal, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
				"select row_number() over () as rn, n_regionkey as x, count(*) from nation group by x, "+ordinal+" with rollup")
			require.NoError(t, err)
		})
	}

	t.Run("out of range", func(t *testing.T) {
		_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
			"select row_number() over () as rn, n_regionkey as x, count(*) from nation group by x, +4 with rollup")
		require.ErrorContains(t, err, "GROUP BY position 4 is not in select list")
	})
}

func TestGroupByDuplicateExpressionAliasUsesFirst(t *testing.T) {
	const prefix = "select ename+0 as k, deptno+0 as k, count(*) from constraint_test.emp group by "
	first := plannedGroupKeys(t, prefix+"ename+0")
	second := plannedGroupKeys(t, prefix+"deptno+0")
	require.NotEqual(t, first, second, "the independent controls must discriminate the alias owner")
	require.Equal(t, first, plannedGroupKeys(t, prefix+"k"))
	require.Equal(t, first, plannedGroupKeys(t, prefix+"(k)"), "parenthesized alias control")
	require.Equal(t, first, plannedGroupKeys(t, prefix+"1"), "ordinal control")
	require.Equal(t, second, plannedGroupKeys(t, prefix+"2"), "explicit second-position control")
}

func TestGroupByAliasPrecedenceAndConstants(t *testing.T) {
	t.Run("input column precedes aliases", func(t *testing.T) {
		require.Equal(t,
			plannedGroupKeys(t, "select ename+0 as deptno, count(*) from constraint_test.emp group by emp.deptno"),
			plannedGroupKeys(t, "select ename+0 as deptno, count(*) from constraint_test.emp group by deptno"),
		)
	})

	t.Run("parenthesized input column precedes aliases", func(t *testing.T) {
		require.Equal(t,
			plannedGroupKeys(t, "select ename+0 as deptno, count(*) from constraint_test.emp group by emp.deptno"),
			plannedGroupKeys(t, "select ename+0 as deptno, count(*) from constraint_test.emp group by (deptno)"),
		)
	})

	t.Run("direct duplicate aliases keep existing fallback", func(t *testing.T) {
		const prefix = "select ename as k, deptno as k, count(*) from constraint_test.emp group by "
		require.Equal(t,
			plannedGroupKeys(t, prefix+"deptno"),
			plannedGroupKeys(t, prefix+"k"),
		)
	})

	t.Run("mixed duplicate aliases keep existing fallback", func(t *testing.T) {
		const prefix = "select ename+0 as k, deptno+0 as k, job as k, count(*) from constraint_test.emp group by "
		require.Equal(t,
			plannedGroupKeys(t, prefix+"job"),
			plannedGroupKeys(t, prefix+"k"),
		)
	})

	t.Run("parenthesized unary plus alias remains a constant", func(t *testing.T) {
		const prefix = "select +99 as k, count(*) from constraint_test.emp group by "
		require.Equal(t,
			plannedGroupKeys(t, prefix+"k"),
			plannedGroupKeys(t, prefix+"(k)"),
		)
	})

	t.Run("mixed expression fallback keeps projection provenance", func(t *testing.T) {
		const prefix = "select ename as k, +99 as k, count(*) from constraint_test.emp group by "
		constant := plannedGroupKeys(t, "select +99 as k, count(*) from constraint_test.emp group by k")
		require.Equal(t, constant, plannedGroupKeys(t, prefix+"k"))
		require.Equal(t, constant, plannedGroupKeys(t, prefix+"(k)"))
	})

	t.Run("unique integer alias remains a constant", func(t *testing.T) {
		logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t,
			"select 1 as k, count(*) from constraint_test.emp group by k")
		require.NoError(t, err)
		agg := firstReachableNode(logicPlan.GetQuery(), planpb.Node_AGG)
		require.NotNil(t, agg)
		require.Len(t, agg.GroupBy, 1)
		base := constantBaseOf(t, agg.GroupBy[0])
		lit := base.GetLit()
		require.NotNil(t, lit, "an integer alias must not be reinterpreted as an ordinal")
		value, ok := lit.Value.(*planpb.Literal_I64Val)
		require.True(t, ok)
		require.Equal(t, int64(1), value.I64Val)
	})
}

func TestOrderByOrdinalUsesVisibleSelectArity(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "hidden expression before ordinal",
			sql:     "select ename from constraint_test.emp order by empno+1,2",
			wantErr: "ORDER BY position 2 is not in select list",
		},
		{
			name:    "qualified hidden expression before ordinal",
			sql:     "select ename from constraint_test.emp order by emp.empno+1,2",
			wantErr: "ORDER BY position 2 is not in select list",
		},
		{
			name:    "ordinal before hidden expression",
			sql:     "select ename from constraint_test.emp order by 2,empno+1",
			wantErr: "ORDER BY position 2 is not in select list",
		},
		{
			name:    "ordinal beyond grown projection",
			sql:     "select ename from constraint_test.emp order by empno+1,3",
			wantErr: "ORDER BY position 3 is not in select list",
		},
		{
			name:    "distinct ordinal remains outside output",
			sql:     "select distinct ename from constraint_test.emp order by ename,2",
			wantErr: "ORDER BY position 2 is not in select list",
		},
		{
			name:    "union all hidden sort expression",
			sql:     "select 1 as a union all select 2 order by a+1,2",
			wantErr: "ORDER BY position 2 is not in select list",
		},
		{
			name:    "union hidden sort expression after two outputs",
			sql:     "select 1 as a,2 as b union select 2,1 order by a+b,3",
			wantErr: "ORDER BY position 3 is not in select list",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestOrderByVisibleOrdinalAfterHiddenExpression(t *testing.T) {
	plannedKeys := func(sql string) []string {
		t.Helper()
		logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
		require.NoError(t, err)
		sort := firstReachableNode(logicPlan.GetQuery(), planpb.Node_SORT)
		require.NotNil(t, sort)
		require.Len(t, sort.OrderBy, 2)
		keys := make([]string, len(sort.OrderBy))
		for i, spec := range sort.OrderBy {
			keys[i], err = projectExprKey(spec.Expr)
			require.NoError(t, err)
		}
		return keys
	}
	require.Equal(t,
		plannedKeys("select ename, empno from constraint_test.emp order by deptno+1,empno"),
		plannedKeys("select ename, empno from constraint_test.emp order by deptno+1,2"),
		"ordinal 2 must select the second visible expression after a hidden key is appended",
	)
}

func TestOrderByDMLDoesNotUseSelectOrdinals(t *testing.T) {
	for _, sql := range []string{
		"UPDATE nation SET n_name = 'x' ORDER BY n_nationkey+1,2 LIMIT 1",
		"DELETE FROM nation ORDER BY n_nationkey+1,2 LIMIT 1",
	} {
		t.Run(sql, func(t *testing.T) {
			logicPlan, err := buildMySQLDMLCompatibilityPlan(t, sql)
			require.NoError(t, err)
			require.NotNil(t, logicPlan)
		})
	}
}
