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
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type jsonMergeWarningTestSink struct {
	codes    []uint16
	messages []string
}

func (s *jsonMergeWarningTestSink) AppendWarningDiagnostic(code uint16, msg string) {
	s.codes = append(s.codes, code)
	s.messages = append(s.messages, msg)
}

func buildJSONMergeWarningTestPlan(
	t *testing.T,
	ctx *MockCompilerContext,
	origin JSONMergeWarningOrigin,
	sink JSONMergeWarningSink,
) {
	t.Helper()
	stmt, err := mysql.ParseOne(context.Background(),
		"select json_merge('{\"a\":1}', '{\"b\":2}'), json_merge('[1]', '[2]')", 1)
	require.NoError(t, err)
	defer stmt.Free()
	ctx.SetContext(WithJSONMergeWarningContext(context.Background(), sink, origin))
	_, err = BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
}

func TestJSONMergeWarningLifecycle(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	sink := new(jsonMergeWarningTestSink)

	buildJSONMergeWarningTestPlan(t, ctx, JSONMergeWarningUser, sink)
	require.Equal(t, []uint16{moerr.ER_WARN_DEPRECATED_SYNTAX, moerr.ER_WARN_DEPRECATED_SYNTAX}, sink.codes)
	require.Equal(t, []string{JSONMergeDeprecatedWarning, JSONMergeDeprecatedWarning}, sink.messages)

	// An internal EXECUTE reprepare rebuilds the AST and plan, but it must not
	// replay the warning emitted while the user first prepared the statement.
	buildJSONMergeWarningTestPlan(t, ctx, JSONMergeWarningInternalReprepare, sink)
	require.Len(t, sink.codes, 2)

	// A later user PREPARE starts a new warning lifecycle and warns again.
	buildJSONMergeWarningTestPlan(t, ctx, JSONMergeWarningUser, sink)
	require.Len(t, sink.codes, 4)

	// Expanding a stored view is an internal bind and must remain silent.
	buildJSONMergeWarningTestPlan(t, ctx, JSONMergeWarningStoredView, sink)
	require.Len(t, sink.codes, 4)
}

func TestJSONMergeWarningWithoutSinkIsSafe(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	buildJSONMergeWarningTestPlan(t, ctx, JSONMergeWarningUser, nil)
}

func TestJSONMergeWarningContextHelpersAndDeduplication(t *testing.T) {
	var nilCtx context.Context
	origin, ok := JSONMergeWarningOriginFromContext(nilCtx)
	require.False(t, ok)
	require.Equal(t, JSONMergeWarningUser, origin)

	origin, ok = JSONMergeWarningOriginFromContext(context.Background())
	require.False(t, ok)
	require.Equal(t, JSONMergeWarningUser, origin)

	// Nil context promotion in all three constructors.
	sink := new(jsonMergeWarningTestSink)
	userCtx := WithJSONMergeWarningContext(nilCtx, sink, JSONMergeWarningUser)
	origin, ok = JSONMergeWarningOriginFromContext(userCtx)
	require.True(t, ok)
	require.Equal(t, JSONMergeWarningUser, origin)

	freshAttached := AttachJSONMergeWarningContext(nilCtx, sink, JSONMergeWarningUser)
	origin, ok = JSONMergeWarningOriginFromContext(freshAttached)
	require.True(t, ok)
	require.Equal(t, JSONMergeWarningUser, origin)

	freshOriginOnly := WithJSONMergeWarningOrigin(nilCtx, JSONMergeWarningInternalReprepare)
	origin, ok = JSONMergeWarningOriginFromContext(freshOriginOnly)
	require.True(t, ok)
	require.Equal(t, JSONMergeWarningInternalReprepare, origin)

	// AttachJSONMergeWarningContext shares the seen call-site set across re-binds,
	// while WithJSONMergeWarningOrigin toggles suppression without losing seen state.
	expr := &tree.FuncExpr{}
	appendJSONMergeWarning(nilCtx, expr)
	appendJSONMergeWarning(userCtx, nil)
	appendJSONMergeWarning(userCtx, expr)
	require.Len(t, sink.codes, 1)

	reattached := AttachJSONMergeWarningContext(userCtx, sink, JSONMergeWarningUser)
	appendJSONMergeWarning(reattached, expr)
	require.Len(t, sink.codes, 1)

	suppressed := WithJSONMergeWarningOrigin(userCtx, JSONMergeWarningStoredView)
	expr2 := &tree.FuncExpr{}
	appendJSONMergeWarning(suppressed, expr2)
	require.Len(t, sink.codes, 1)

	// A context carrying a nil seen map lazily initializes it.
	lazyCtx := context.WithValue(context.Background(), jsonMergeWarningContextKey{}, &jsonMergeWarningContext{
		sink:   sink,
		origin: JSONMergeWarningUser,
	})
	appendJSONMergeWarning(lazyCtx, expr2)
	require.Len(t, sink.codes, 2)
}

func TestJSONMergeWarningStoredViewSuppressesAndRestoresOuterOrigin(t *testing.T) {
	ctx := NewEmptyCompilerContext()
	ctx.dbs = map[string]bool{"db": true}
	ctx.objects["v_merge"] = &ObjectRef{SchemaName: "db", ObjName: "v_merge"}
	viewJSON, err := json.Marshal(ViewData{
		Stmt:            "create view v_merge as select json_merge('[1]', '[2]') as doc",
		DefaultDatabase: "db",
		SecurityType:    "DEFINER",
	})
	require.NoError(t, err)
	ctx.tables["v_merge"] = &TableDef{
		DbName:    "db",
		Name:      "v_merge",
		TableType: catalog.SystemViewRel,
		ViewSql:   &plan.ViewDef{View: string(viewJSON)},
		Cols: []*ColDef{
			{Name: "doc", Typ: plan.Type{Id: int32(types.T_json)}},
		},
	}

	sink := new(jsonMergeWarningTestSink)
	ctx.SetContext(WithJSONMergeWarningContext(context.Background(), sink, JSONMergeWarningUser))

	// Outer query uses json_merge on top of a stored view that also uses json_merge:
	// the stored view expansion must stay silent while the outer call site warns once.
	stmt, err := mysql.ParseOne(context.Background(),
		"select json_merge(doc, '[3]') from db.v_merge", 1)
	require.NoError(t, err)
	defer stmt.Free()

	_, err = BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	require.Equal(t, []uint16{moerr.ER_WARN_DEPRECATED_SYNTAX}, sink.codes)
	require.Equal(t, []string{JSONMergeDeprecatedWarning}, sink.messages)

	origin, ok := JSONMergeWarningOriginFromContext(ctx.GetContext())
	require.True(t, ok)
	require.Equal(t, JSONMergeWarningUser, origin)
}

func TestJSONMergeWarningSemanticReusePreservesSyntacticCardinality(t *testing.T) {
	ctx := NewEmptyCompilerContext()
	ctx.dbs = map[string]bool{"db": true}
	ctx.objects["jm_group"] = &ObjectRef{SchemaName: "db", ObjName: "jm_group"}
	ctx.tables["jm_group"] = &TableDef{
		DbName:    "db",
		Name:      "jm_group",
		TableType: catalog.SystemOrdinaryRel,
		Cols: []*ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "a", Typ: plan.Type{Id: int32(types.T_json)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_json)}},
		},
	}

	for _, tc := range []struct {
		name      string
		sql       string
		wantCount int
	}{
		{
			name:      "group_by_explicit_repeated_expr_warns_twice",
			sql:       "SELECT JSON_LENGTH(JSON_MERGE(a, b)) AS n, COUNT(*) FROM db.jm_group GROUP BY JSON_LENGTH(JSON_MERGE(a, b))",
			wantCount: 2,
		},
		{
			name:      "group_by_alias_warns_once",
			sql:       "SELECT JSON_LENGTH(JSON_MERGE(a, b)) AS n, COUNT(*) FROM db.jm_group GROUP BY n",
			wantCount: 1,
		},
		{
			name:      "group_by_ordinal_warns_once",
			sql:       "SELECT JSON_LENGTH(JSON_MERGE(a, b)) AS n, COUNT(*) FROM db.jm_group GROUP BY 1",
			wantCount: 1,
		},
		{
			name:      "group_by_having_order_by_explicit_warns_four_times",
			sql:       "SELECT JSON_LENGTH(JSON_MERGE(a, b)) AS n, COUNT(*) FROM db.jm_group GROUP BY JSON_LENGTH(JSON_MERGE(a, b)) HAVING JSON_LENGTH(JSON_MERGE(a, b)) > 0 ORDER BY JSON_LENGTH(JSON_MERGE(a, b))",
			wantCount: 4,
		},
		{
			name:      "group_by_having_order_by_alias_warns_once",
			sql:       "SELECT JSON_LENGTH(JSON_MERGE(a, b)) AS n, COUNT(*) FROM db.jm_group GROUP BY n HAVING n > 0 ORDER BY n",
			wantCount: 1,
		},
		{
			name:      "aggregate_reuse_select_and_having_warns_twice",
			sql:       "SELECT COUNT(JSON_MERGE(a, b)) FROM db.jm_group HAVING COUNT(JSON_MERGE(a, b)) > 0",
			wantCount: 2,
		},
		{
			name:      "window_reuse_select_and_order_by_warns_twice",
			sql:       "SELECT SUM(JSON_LENGTH(JSON_MERGE(a, b))) OVER () FROM db.jm_group ORDER BY SUM(JSON_LENGTH(JSON_MERGE(a, b))) OVER ()",
			wantCount: 2,
		},
		{
			name:      "nested_json_merge_in_reused_group_by_warns_four_times",
			sql:       "SELECT JSON_MERGE(JSON_MERGE(a, b), '[9]'), COUNT(*) FROM db.jm_group GROUP BY JSON_MERGE(JSON_MERGE(a, b), '[9]')",
			wantCount: 4,
		},
		{
			name:      "sample_reuse_warns_twice",
			sql:       "SELECT SAMPLE(JSON_MERGE(a, b), JSON_MERGE(a, b), 1 rows) FROM db.jm_group",
			wantCount: 2,
		},
		{
			name:      "group_concat_select_and_order_by_warns_twice",
			sql:       "SELECT GROUP_CONCAT(JSON_MERGE(a, b)) FROM db.jm_group ORDER BY GROUP_CONCAT(JSON_MERGE(a, b))",
			wantCount: 2,
		},
		{
			name:      "rollup_distinct_order_by_explicit_warns_three_times",
			sql:       "SELECT DISTINCT JSON_LENGTH(JSON_MERGE(a, b)) AS n FROM db.jm_group GROUP BY ROLLUP(JSON_LENGTH(JSON_MERGE(a, b))) ORDER BY JSON_LENGTH(JSON_MERGE(a, b))",
			wantCount: 3,
		},
		{
			name:      "inline_window_partition_scalar_alias_order_by_warns_once",
			sql:       "SELECT SUM(id) OVER (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM db.jm_group ORDER BY ABS(w)",
			wantCount: 1,
		},
		{
			name:      "inline_window_partition_bare_alias_order_by_warns_once",
			sql:       "SELECT SUM(id) OVER (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM db.jm_group ORDER BY w",
			wantCount: 1,
		},
		{
			name:      "inline_window_partition_ordinal_order_by_warns_once",
			sql:       "SELECT SUM(id) OVER (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM db.jm_group ORDER BY 1",
			wantCount: 1,
		},
		{
			name:      "inline_window_order_by_scalar_alias_warns_once",
			sql:       "SELECT SUM(id) OVER (ORDER BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM db.jm_group ORDER BY ABS(w)",
			wantCount: 1,
		},
		{
			name:      "inline_window_two_independent_calls_warn_twice",
			sql:       "SELECT SUM(id) OVER (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM db.jm_group ORDER BY ABS(SUM(id) OVER (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING))",
			wantCount: 2,
		},
		{
			name:      "named_window_two_references_warn_once",
			sql:       "SELECT SUM(id) OVER w AS s, ROW_NUMBER() OVER w AS r FROM db.jm_group WINDOW w AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)))",
			wantCount: 1,
		},
		{
			name:      "named_window_single_reference_warns_once",
			sql:       "SELECT SUM(id) OVER w AS s FROM db.jm_group WINDOW w AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)))",
			wantCount: 1,
		},
		{
			name:      "named_window_unused_warns_once",
			sql:       "SELECT 1 FROM db.jm_group WINDOW w AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)))",
			wantCount: 1,
		},
		{
			name:      "named_window_wrapped_alias_order_by_warns_once",
			sql:       "SELECT SUM(id) OVER w AS s FROM db.jm_group WINDOW w AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b))) ORDER BY ABS(s)",
			wantCount: 1,
		},
		{
			name:      "named_window_inheritance_two_calls_warn_twice",
			sql:       "SELECT SUM(id) OVER w1 AS s, ROW_NUMBER() OVER w2 AS r FROM db.jm_group WINDOW w1 AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b))), w2 AS (w1 ORDER BY JSON_LENGTH(JSON_MERGE(a, b)))",
			wantCount: 2,
		},
		{
			name:      "named_window_plus_inline_extension_warns_twice",
			sql:       "SELECT SUM(id) OVER (w ORDER BY JSON_LENGTH(JSON_MERGE(a, b))) AS s FROM db.jm_group WINDOW w AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)))",
			wantCount: 2,
		},
		{
			name:      "distinct_rollup_repeated_group_concat_order_by_warns_twice",
			sql:       "SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM db.jm_group GROUP BY id WITH ROLLUP ORDER BY GROUP_CONCAT(JSON_MERGE(a, b))",
			wantCount: 2,
		},
		{
			name:      "distinct_rollup_group_concat_alias_order_by_warns_once",
			sql:       "SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM db.jm_group GROUP BY id WITH ROLLUP ORDER BY g",
			wantCount: 1,
		},
		{
			name:      "distinct_rollup_group_concat_ordinal_order_by_warns_once",
			sql:       "SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM db.jm_group GROUP BY id WITH ROLLUP ORDER BY 2",
			wantCount: 1,
		},
		{
			name:      "distinct_rollup_group_concat_wrapped_alias_order_by_warns_once",
			sql:       "SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM db.jm_group GROUP BY id WITH ROLLUP ORDER BY CONCAT(g, 'x')",
			wantCount: 1,
		},
		{
			name:      "rollup_non_distinct_repeated_group_concat_order_by_warns_twice",
			sql:       "SELECT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM db.jm_group GROUP BY id WITH ROLLUP ORDER BY GROUP_CONCAT(JSON_MERGE(a, b))",
			wantCount: 2,
		},
		{
			name:      "distinct_cube_repeated_group_concat_order_by_warns_twice",
			sql:       "SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM db.jm_group GROUP BY CUBE(id) ORDER BY GROUP_CONCAT(JSON_MERGE(a, b))",
			wantCount: 2,
		},
		{
			name:      "distinct_grouping_sets_repeated_group_concat_order_by_warns_twice",
			sql:       "SELECT DISTINCT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g FROM db.jm_group GROUP BY GROUPING SETS((id), ()) ORDER BY GROUP_CONCAT(JSON_MERGE(a, b))",
			wantCount: 2,
		},
		{
			name:      "rollup_window_rewrite_explicit_calls_warn_twice",
			sql:       "SELECT id, GROUP_CONCAT(JSON_MERGE(a, b)) AS g, SUM(COUNT(*)) OVER (PARTITION BY id ORDER BY JSON_LENGTH(JSON_MERGE('[1]', '[2]'))) AS w FROM db.jm_group GROUP BY id WITH ROLLUP",
			wantCount: 2,
		},
		{
			name:      "case_wrapper_group_by_explicit_warns_twice",
			sql:       "SELECT CASE WHEN JSON_LENGTH(JSON_MERGE(a, b)) > 0 THEN 1 ELSE 0 END AS c, COUNT(*) FROM db.jm_group GROUP BY CASE WHEN JSON_LENGTH(JSON_MERGE(a, b)) > 0 THEN 1 ELSE 0 END",
			wantCount: 2,
		},
		{
			name:      "case_wrapper_group_by_alias_warns_once",
			sql:       "SELECT CASE WHEN JSON_LENGTH(JSON_MERGE(a, b)) > 0 THEN 1 ELSE 0 END AS c, COUNT(*) FROM db.jm_group GROUP BY c",
			wantCount: 1,
		},
		{
			name:      "case_wrapper_inline_window_alias_order_by_warns_once",
			sql:       "SELECT SUM(id) OVER (PARTITION BY CASE WHEN JSON_LENGTH(JSON_MERGE(a, b)) > 0 THEN 1 ELSE 0 END ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM db.jm_group ORDER BY ABS(w)",
			wantCount: 1,
		},
		{
			name:      "subquery_wrapper_select_and_order_by_explicit_warns_twice",
			sql:       "SELECT (SELECT JSON_MERGE('[1]', '[2]')) AS s, id FROM db.jm_group ORDER BY (SELECT JSON_MERGE('[1]', '[2]'))",
			wantCount: 2,
		},
		{
			name:      "subquery_wrapper_select_and_order_by_alias_warns_once",
			sql:       "SELECT (SELECT JSON_MERGE('[1]', '[2]')) AS s, id FROM db.jm_group ORDER BY s",
			wantCount: 1,
		},
		{
			name:      "subquery_wrapper_inline_window_alias_order_by_warns_once",
			sql:       "SELECT SUM(id) OVER (PARTITION BY (SELECT JSON_LENGTH(JSON_MERGE('[1]', '[2]'))) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w FROM db.jm_group ORDER BY ABS(w)",
			wantCount: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			sink := new(jsonMergeWarningTestSink)
			ctx.SetContext(WithJSONMergeWarningContext(context.Background(), sink, JSONMergeWarningUser))

			_, err = BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			require.Len(t, sink.codes, tc.wantCount)
			for i := range sink.codes {
				require.Equal(t, moerr.ER_WARN_DEPRECATED_SYNTAX, sink.codes[i])
				require.Equal(t, JSONMergeDeprecatedWarning, sink.messages[i])
			}
		})
	}
}

func TestJSONMergeWarningCloneLineageAcrossRetriesAndStorageProbe(t *testing.T) {
	ctx := NewEmptyCompilerContext()
	ctx.dbs = map[string]bool{"db": true}
	ctx.objects["jm_group"] = &ObjectRef{SchemaName: "db", ObjName: "jm_group"}
	ctx.tables["jm_group"] = &TableDef{
		DbName:    "db",
		Name:      "jm_group",
		TableType: catalog.SystemOrdinaryRel,
		Cols: []*ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "a", Typ: plan.Type{Id: int32(types.T_json)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_json)}},
			{Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "x,y"}},
		},
	}

	// Rebuilding the same parsed AST via AttachJSONMergeWarningContext (CTAS /
	// compile retry) must deduplicate cloned named-window expressions to 1 warning.
	stmt, err := mysql.ParseOne(context.Background(),
		"SELECT SUM(id) OVER w AS s, ROW_NUMBER() OVER w AS r FROM db.jm_group WINDOW w AS (PARTITION BY JSON_LENGTH(JSON_MERGE(a, b)))", 1)
	require.NoError(t, err)
	defer stmt.Free()

	sink := new(jsonMergeWarningTestSink)
	baseCtx := WithJSONMergeWarningContext(context.Background(), sink, JSONMergeWarningUser)
	ctx.SetContext(AttachJSONMergeWarningContext(baseCtx, sink, JSONMergeWarningUser))
	_, err = BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	ctx.SetContext(AttachJSONMergeWarningContext(baseCtx, sink, JSONMergeWarningUser))
	_, err = BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	require.Equal(t, []uint16{moerr.ER_WARN_DEPRECATED_SYNTAX}, sink.codes)

	// Speculative groupingSetStorageOrders probe over ENUM column must not
	// duplicate warnings for a single ORDER BY JSON_MERGE call.
	enumStmt, err := mysql.ParseOne(context.Background(),
		"SELECT e, COUNT(*) FROM db.jm_group GROUP BY e WITH ROLLUP ORDER BY CONCAT(e, CAST(JSON_MERGE('[1]', '[2]') AS CHAR))", 1)
	require.NoError(t, err)
	defer enumStmt.Free()

	enumSink := new(jsonMergeWarningTestSink)
	ctx.SetContext(WithJSONMergeWarningContext(context.Background(), enumSink, JSONMergeWarningUser))
	_, err = BuildPlan(ctx, enumStmt, false)
	require.NoError(t, err)
	require.Equal(t, []uint16{moerr.ER_WARN_DEPRECATED_SYNTAX}, enumSink.codes)
}
