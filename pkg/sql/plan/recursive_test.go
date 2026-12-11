// Copyright 2021 - 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/internal/materialized"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestSplitRecursiveMember(t *testing.T) {
	sql := "with recursive c as (select a from t1 union all select a+1 from c where a < 3 union all select a+1 from c where a < 4) select * from c"
	stmts, err := parsers.Parse(context.TODO(), dialect.MYSQL, sql, 1)
	if err != nil {
		t.Errorf("Parse(%q) err: %v", sql, err)
		return
	}
	c := stmts[0].(*tree.Select).With.CTEs[0]
	name := string(c.Name.Alias)
	stmt := c.Stmt.(*tree.Select).Select
	b := &QueryBuilder{}

	var ss []tree.SelectStatement
	left, distinct, err := b.splitRecursiveMember(&stmt, name, &ss)
	if err != nil {
		t.Errorf("splitRecursiveMember err: %v", err)
		return
	}

	require.Equal(t, 2, len(ss))
	require.Equal(t, true, left != nil)
	require.False(t, distinct)
}

func TestRecursiveCTEParenthesizedRecursiveOperandLimit(t *testing.T) {
	sql := `with recursive r(n) as (
		select 1 union all (select n+1 from r where n<10 limit 3)
	) select n from r`
	statements, err := parsers.Parse(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	cte := statements[0].(*tree.Select).With.CTEs[0]
	stmt := cte.Stmt.(*tree.Select).Select
	builder := &QueryBuilder{}
	var members []tree.SelectStatement
	_, _, err = builder.splitRecursiveMember(&stmt, string(cte.Name.Alias), &members)
	require.NoError(t, err)
	require.Len(t, members, 1)
	member, ok := members[0].(*tree.ParenSelect)
	require.True(t, ok, "the original wrapper must survive recursive-member discovery")
	require.NotNil(t, member.Select.Limit)

	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
	require.NoError(t, err)
	hasLimit := false
	for _, node := range logicPlan.GetQuery().Nodes {
		if node.Limit != nil {
			hasLimit = true
			break
		}
	}
	require.True(t, hasLimit, "the parenthesized recursive member must retain its LIMIT")
}

func TestRecursiveCTEParenthesizedRecursiveOperandPlan(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{
			name: "both operands",
			sql: `WITH RECURSIVE r(n) AS (
				(SELECT 1) UNION ALL (SELECT n+1 FROM r WHERE n<3)
			) SELECT n FROM r ORDER BY n`,
		},
		{
			name: "right operand",
			sql: `WITH RECURSIVE r(n) AS (
				SELECT 1 UNION ALL (SELECT n+1 FROM r WHERE n<3)
			) SELECT n FROM r ORDER BY n`,
		},
		{
			name: "nested right operand parentheses",
			sql: `WITH RECURSIVE r(n) AS (
				SELECT 1 UNION ALL ((SELECT n+1 FROM r WHERE n<3))
			) SELECT n FROM r ORDER BY n`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tt.sql)
			require.NoError(t, err)
			require.NotNil(t, logicPlan.GetQuery())
			var recursiveNode *planpb.Node
			for _, node := range logicPlan.GetQuery().Nodes {
				if node.NodeType == planpb.Node_RECURSIVE_CTE {
					recursiveNode = node
					break
				}
			}
			require.NotNil(t, recursiveNode, "parenthesized operand must be planned as a recursive member")
		})
	}
}

func TestRecursiveUnionDistinctPlan(t *testing.T) {
	for _, test := range []struct {
		name     string
		union    string
		distinct bool
	}{
		{name: "union all", union: "union all", distinct: false},
		{name: "union", union: "union", distinct: true},
		{name: "union distinct", union: "union distinct", distinct: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			query := fmt.Sprintf(`
				with recursive r(n) as (
					select 1
					%s
					select n + 1 from r where n < 10
				)
				select * from r`, test.union)
			logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, query)
			require.NoError(t, err)

			var recursiveNode *planpb.Node
			for _, node := range logicPlan.GetQuery().Nodes {
				if node.NodeType == planpb.Node_RECURSIVE_CTE {
					recursiveNode = node
					break
				}
			}
			require.NotNil(t, recursiveNode)
			require.Equal(t, test.distinct, recursiveNode.RecursiveUnionDistinct)
		})
	}
}

func TestRecursiveUnionRejectsMixedModes(t *testing.T) {
	_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		with recursive r(n) as (
			select 1
			union all
			select n + 1 from r where n < 3
			union
			select n + 2 from r where n < 3
		)
		select * from r`)
	require.ErrorContains(t, err, "mixing UNION ALL and UNION DISTINCT")
}

func TestRecursiveCteAggregateQueryBlockScope(t *testing.T) {
	for _, test := range []struct {
		name      string
		sql       string
		wantError string
	}{
		{
			name: "grouped anchor with having",
			sql: `with recursive r(n, total) as (
				select a, count(*) from cte_test.t1 group by a having count(*) > 0
				union all
				select n + 1, total from r where n < 3
			) select * from r`,
		},
		{
			name: "grouped scalar projection",
			sql: `with recursive r(n, total) as (
				select 1, 0
				union all
				select n + 1, (select count(*) from cte_test.t1 group by b)
				from r where n < 3
			) select * from r`,
		},
		{
			name: "grouped scalar predicate with having",
			sql: `with recursive r(n) as (
				select 1
				union all
				select n + 1 from r where n < (
					select max(a) from cte_test.t1 where b = 'b'
					group by b having count(*) > 0)
			) select * from r`,
		},
		{
			name: "scalar having without grouping",
			sql: `with recursive r(n, total) as (
				select 1, 0
				union all
				select n + 1, (select count(*) from cte_test.t1 having count(*) > 0)
				from r where n < 3
			) select * from r`,
		},
		{
			name: "correlated grouped scalar projection",
			sql: `with recursive r(n, total) as (
				select 1, 0
				union all
				select n + 1, (select count(*) from cte_test.t1 where a = r.n group by a)
				from r where n < 3
			) select * from r`,
		},
		{
			name: "nested grouped scalar projection",
			sql: `with recursive r(n, total) as (
				select 1, 0
				union all
				select n + 1, (select (select count(*) from cte_test.t1 group by b))
				from r where n < 3
			) select * from r`,
		},
		{
			name: "grouping directly in recursive member remains rejected",
			sql: `with recursive r(n) as (
				select 1 union all select n + 1 from r where n < 3 group by n
			) select * from r`,
			wantError: "not support group by in recursive cte",
		},
		{
			name: "having directly in recursive member remains rejected",
			sql: `with recursive r(n) as (
				select 1 union all select n + 1 from r having n < 3
			) select * from r`,
			wantError: "not support having in recursive cte",
		},
		{
			name: "grouped nested recursive source remains rejected",
			sql: `with recursive r(n, total) as (
				select 1, 0
				union all
				select n + 1, (select count(*) from r group by n)
				from r where n < 3
			) select * from r`,
			wantError: "must be referenced only once, and not in any subquery",
		},
		{
			name: "independent scalar aggregate in predicate",
			sql: `with recursive r(n) as (
				select 1
				union all
				select n + 1 from r
				where n < (select max(a) from cte_test.t1)
			) select * from r`,
		},
		{
			name: "independent scalar aggregate in projection",
			sql: `with recursive r(n, total) as (
				select 1, 0
				union all
				select n + 1, (select count(*) from cte_test.t1)
				from r where n < 3
			) select * from r`,
		},
		{
			name: "correlated scalar aggregate in projection",
			sql: `with recursive r(n, total) as (
				select 1, 0
				union all
				select n + 1, (select count(*) from cte_test.t1 where a = r.n)
				from r where n < 3
			) select * from r`,
		},
		{
			name: "nested scalar subquery in aggregate input",
			sql: `with recursive r(n, total) as (
				select 1, 0
				union all
				select n + 1,
					   (select max(a + (select count(*) from cte_test.t1))
						from cte_test.t1)
				from r where n < 2
			) select * from r`,
		},
		{
			name: "aggregate directly in recursive member remains rejected",
			sql: `with recursive r(n) as (
				select 1
				union all
				select max(n) from r where n < 3
			) select * from r`,
			wantError: "not support aggregate function recursive cte",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.sql)
			if test.wantError == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.wantError)
		})
	}
}

func TestRecursiveCteConsumerAliases(t *testing.T) {
	for _, test := range []struct {
		name             string
		query            string
		expectedHeadings []string
	}{
		{
			name: "self join row shape",
			query: recursiveSequenceSQL(`
				select a.n as left_n, b.n as right_n
				from seq as a cross join seq as b`),
			expectedHeadings: []string{"left_n", "right_n"},
		},
		{
			name: "self join aggregate expectation",
			query: recursiveSequenceSQL(`
				select count(*) as pairs, sum(a.n + b.n) as checksum
				from seq as a cross join seq as b`),
			expectedHeadings: []string{"pairs", "checksum"},
		},
		{
			name: "single qualified alias",
			query: recursiveSequenceSQL(`
				select a.n from seq as a`),
			expectedHeadings: []string{"n"},
		},
		{
			name: "unaliased control",
			query: recursiveSequenceSQL(`
				select seq.n from seq`),
			expectedHeadings: []string{"n"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.query)
			require.NoError(t, err)
			require.Equal(t, test.expectedHeadings, logicPlan.GetQuery().Headings)
		})
	}
}

func TestRecursiveCteCanReferencePrecedingCte(t *testing.T) {
	for _, query := range []string{
		`with recursive limits(lo, hi) as (
			select 3, 9
		), seq(n) as (
			select lo from limits
			union all
			select n + 1 from seq, limits where n < hi
		)
		select count(*), sum(n), min(n), max(n) from seq`,
		`with recursive limits(lo, hi) as (
			select 3, 9
		), seq(n) as (
			select limits.lo from limits
			union all
			select seq.n + 1
			from seq join limits on 1 = 1
			where seq.n < limits.hi
		)
		select * from seq`,
	} {
		_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, query)
		require.NoError(t, err)
	}
}

func TestRecursiveCteFilteredPrecedingCteStaysInline(t *testing.T) {
	consumers := []string{
		"select * from seq",
		"select n from seq",
		"select count(*) from seq",
		"select sum(n) from seq",
	}
	for _, consumer := range consumers {
		t.Run(consumer, func(t *testing.T) {
			query := fmt.Sprintf(`with recursive base(n) as (
				select n_nationkey from nation where n_nationkey = 2
			), seq(n) as (
				select n from base
				union all
				select seq.n + base.n
				from seq cross join base
				where seq.n < 8
			)
			%s`, consumer)
			logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, query)
			require.NoError(t, err)
			for _, node := range logicPlan.GetQuery().Nodes {
				if node.ExtraOptions == materialized.CTESinkOption {
					require.Equal(t, planpb.Node_SINK, node.NodeType)
					require.Len(t, node.Children, 1)
					child := logicPlan.GetQuery().Nodes[node.Children[0]]
					require.Equal(t, planpb.Node_SINK_SCAN, child.NodeType, "only the completed recursive result is shared")
					require.True(t, logicPlan.GetQuery().Nodes[logicPlan.GetQuery().Steps[child.SourceStep[0]]].RecursiveSink)
				}
			}
		})
	}
}

func TestRecursiveCtePrecedingCteReuseStepGraphGuards(t *testing.T) {
	queries := []string{
		`with recursive base(n) as (
			select n_nationkey from nation where n_nationkey = 2
		), seq(n) as (
			select n from base
			union all
			select seq.n + base.n from seq cross join base where seq.n < 4
			union all
			select seq.n + base.n from seq cross join base where seq.n < 4
		)
		select count(*) from seq`,
		`with recursive base(n) as (
			select n_nationkey from nation where n_nationkey = 2
		), seq(n) as (
			select n from base
			union all
			select seq.n + base.n from seq cross join base where seq.n < 8
		)
		select count(*) from seq cross join base`,
	}
	for _, query := range queries {
		logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, query)
		require.NoError(t, err)
		for _, node := range logicPlan.GetQuery().Nodes {
			if node.ExtraOptions == materialized.CTESinkOption {
				require.Len(t, node.Children, 1)
				child := logicPlan.GetQuery().Nodes[node.Children[0]]
				require.Equal(t, planpb.Node_SINK_SCAN, child.NodeType, "preceding CTEs must remain inline")
				require.True(t, logicPlan.GetQuery().Nodes[logicPlan.GetQuery().Steps[child.SourceStep[0]]].RecursiveSink)
			}
		}
	}
}

func TestRecursiveCteConsumerColumnAliasList(t *testing.T) {
	statements, err := parsers.Parse(context.Background(), dialect.MYSQL, recursiveSequenceSQL(`
		select a.renamed_n, renamed_n from seq as a`), 1)
	require.NoError(t, err)
	defer func() {
		for _, statement := range statements {
			statement.Free()
		}
	}()

	stmt := statements[0].(*tree.Select)
	outer := stmt.Select.(*tree.SelectClause)
	join := outer.From.Tables[0].(*tree.JoinTableExpr)
	aliased := join.Left.(*tree.AliasedTableExpr)
	aliased.As.Cols = tree.IdentifierList{tree.Identifier("renamed_n")}

	logicPlan, err := BuildPlan(NewMockOptimizer(false, newPlanTestProcess(t)).CurrentContext(), stmt, false, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"renamed_n", "renamed_n"}, logicPlan.GetQuery().Headings)
}

func TestRecursiveCteExplicitAliasHidesOriginalName(t *testing.T) {
	_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, recursiveSequenceSQL(`
		select seq.n from seq as a`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "seq")
}

func TestRecursiveCteDuplicateExplicitAliasStillErrors(t *testing.T) {
	_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, recursiveSequenceSQL(`
		select a.n from seq as a cross join seq as a`))
	require.Error(t, err)
	require.Contains(t, err.Error(), "table 'a' specified more than once")
}

func TestRecursiveCteStringAnchorUsesAssignmentCast(t *testing.T) {
	query := `
		with recursive r(n, s) as (
			select 1, 'a'
			union all
			select n + 1, concat(s, 'b') from r where n < 4
		)
		select * from r`
	rt := runtime.ServiceRuntime("")
	defer rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)

	for _, test := range []struct {
		name        string
		version     int64
		mustContain string
		mustExclude []string
	}{
		{
			name:        "mixed version uses supported strict cast",
			version:     defines.MORPCVersion4,
			mustContain: "cast_strict",
			mustExclude: []string{"cast_assign", "cast_ignore"},
		},
		{
			name:        "latest version uses runtime assignment cast",
			version:     defines.MORPCVersion5,
			mustContain: "cast_assign",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			rt.SetGlobalVariables(runtime.MOProtocolVersion, test.version)
			logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, query)
			require.NoError(t, err)

			functionNames := recursivePlanFunctionNames(logicPlan)
			require.Contains(t, functionNames, test.mustContain)
			for _, name := range test.mustExclude {
				require.NotContains(t, functionNames, name)
			}
		})
	}
}

func TestRecursiveCteDecimalAnchorKeepsCheckedCast(t *testing.T) {
	logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, `
		with recursive r(n) as (
			select cast(999.99 as decimal(5, 2))
			union all
			select n + 0.01 from r where n < 1000
		)
		select n from r`)
	require.NoError(t, err)

	var found bool
	for _, node := range logicPlan.GetQuery().Nodes {
		for _, expr := range node.ProjectList {
			fn := expr.GetF()
			if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" {
				continue
			}
			if expr.Typ.Id == int32(types.T_decimal64) && expr.Typ.Width == 5 && expr.Typ.Scale == 2 {
				found = true
			}
		}
	}
	require.True(t, found, "recursive member must retain the checked cast to its decimal anchor type")
}

func recursivePlanFunctionNames(logicPlan *planpb.Plan) map[string]struct{} {
	functionNames := make(map[string]struct{})
	var visit func(*planpb.Expr)
	visit = func(expr *planpb.Expr) {
		if expr == nil {
			return
		}
		if fn := expr.GetF(); fn != nil {
			if fn.Func != nil {
				functionNames[fn.Func.ObjName] = struct{}{}
			}
			for _, arg := range fn.Args {
				visit(arg)
			}
		}
		if list := expr.GetList(); list != nil {
			for _, item := range list.List {
				visit(item)
			}
		}
	}
	for _, node := range logicPlan.GetQuery().Nodes {
		for _, expr := range node.ProjectList {
			visit(expr)
		}
	}
	return functionNames
}

func TestOrdinaryAliasesRemainUnchanged(t *testing.T) {
	for _, test := range []struct {
		query   string
		heading string
	}{
		{query: "select n.n_name from nation as n", heading: "n_name"},
		{query: "select d.n from (select 1 as n) as d", heading: "n"},
	} {
		logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, test.query)
		require.NoError(t, err)
		require.Equal(t, []string{test.heading}, logicPlan.GetQuery().Headings)
	}
}

func recursiveSequenceSQL(query string) string {
	return `
		with recursive seq(n) as (
			select 1
			union all
			select n + 1 from seq where n < 3
		)
	` + query
}

func splitRecursiveMembersForTest(t *testing.T, sql string) []tree.SelectStatement {
	t.Helper()
	statements, err := parsers.Parse(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	cte := statements[0].(*tree.Select).With.CTEs[0]
	stmt := cte.Stmt.(*tree.Select).Select
	opt := NewMockOptimizer(false, newPlanTestProcess(t))
	builder := NewQueryBuilder(planpb.Query_SELECT, opt.CurrentContext(), false, true)
	var members []tree.SelectStatement
	_, _, err = builder.splitRecursiveMember(&stmt, string(cte.Name.Alias), &members)
	require.NoError(t, err)
	return members
}

func TestRecursiveCTEQualifiedTablesAreNotRecursiveReferences(t *testing.T) {
	// A parenthesized member that joins qualified physical tables sharing the
	// CTE's name binds them to the physical tables, never to the CTE, so the
	// member is nonrecursive: no rejection, no recursive-member split.
	members := splitRecursiveMembersForTest(t,
		"with recursive t(n) as (select 1 union all (select a.x from db1.t a join db2.t b on a.x = b.x)) select n from t")
	require.Empty(t, members, "qualified physical tables must not be counted as recursive references")

	// Control: a genuine unqualified self-reference still splits the member.
	members = splitRecursiveMembersForTest(t,
		"with recursive t(n) as (select 1 union all (select n+1 from t where n < 3)) select n from t")
	require.Len(t, members, 1, "an unqualified reference to the CTE itself is a recursive member")
}

func TestRecursiveCTEMemberLocalWithShadowsOuterName(t *testing.T) {
	// A member-local WITH declaring the same name shadows the outer recursive
	// CTE for the whole member, so the inner reference resolves locally and
	// the member is nonrecursive.
	members := splitRecursiveMembersForTest(t,
		"with recursive t(n) as (select 1 union all (with t as (select 2) select * from t)) select n from t")
	require.Empty(t, members, "a member-local WITH shadowing the outer name must not be counted as a recursive reference")

	// WITH can belong to an outer Select wrapper (with its own LIMIT),
	// rather than the innermost SelectClause. It still hides the outer CTE.
	for _, member := range []string{
		"(with t as (select 5 as n) (select a.n from t a join t b on a.n=b.n) limit 1)",
		"((with t as (select 5 as n) (select a.n from t a join t b on a.n=b.n) limit 1))",
	} {
		t.Run(member, func(t *testing.T) {
			members := splitRecursiveMembersForTest(t,
				"with recursive t(n) as (select 1 union all "+member+") select n from t")
			require.Empty(t, members, "WITH scopes survive every parenthesized query wrapper")
		})
	}

	// Control: a local WITH declaring a different name leaves the genuine
	// outer self-reference intact.
	members = splitRecursiveMembersForTest(t,
		"with recursive t(n) as (select 1 union all (with u as (select 2) select n+1 from t where n < 3)) select n from t")
	require.Len(t, members, 1, "a local WITH with a different name must not disable recursion")
}
