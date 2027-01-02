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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestPreserveRestoredViewDefinition(t *testing.T) {
	const original = `{"Stmt":"old SQL","DefaultDatabase":"source","definition":"old select","security_type":"INVOKER","sql_mode":"ANSI_QUOTES","lower_case_table_names":0,"check_option":"LOCAL","dependencies":[{"RelationID":7}],"required_protocol_version":100,"future_attribute":{"owner":"source","values":[1,null,"x"]}}`
	const generated = `{"Stmt":"new SQL","DefaultDatabase":"target","definition":"new select","security_type":"DEFINER","sql_mode":"","lower_case_table_names":1,"check_option":"NONE","dependencies":[{"RelationID":9}],"required_protocol_version":72}`
	ctx := WithRestoredViewDefinition(t.Context(), "target", "v", original, "")
	result, err := preserveRestoredViewDefinition(ctx, "target", "v", generated)
	require.NoError(t, err)
	require.JSONEq(t, `{"Stmt":"new SQL","DefaultDatabase":"source","definition":"new select","security_type":"INVOKER","sql_mode":"ANSI_QUOTES","lower_case_table_names":0,"check_option":"LOCAL","dependencies":[{"RelationID":9}],"required_protocol_version":100,"future_attribute":{"owner":"source","values":[1,null,"x"]}}`, result)
	for _, tc := range []struct {
		name, source, rebuilt, want string
	}{
		{"legacy fields stay absent", `{"Stmt":"old","opaque":true}`, `{"Stmt":"new","DefaultDatabase":"target","sql_mode":"ANSI_QUOTES","lower_case_table_names":1,"security_type":"DEFINER"}`, `{"Stmt":"new","opaque":true}`},
		{"empty payload stays unqualified", "", generated, `{"Stmt":"new SQL","definition":"new select","dependencies":[{"RelationID":9}],"required_protocol_version":72}`},
		{"known no USE stays empty", `{"DefaultDatabase":""}`, `{"DefaultDatabase":"target"}`, `{"DefaultDatabase":""}`},
		{"unknown default database stays null", `{"DefaultDatabase":null}`, `{"DefaultDatabase":"target"}`, `{"DefaultDatabase":null}`},
		{"missing rebuilt default database keeps source", `{"DefaultDatabase":"source"}`, `{}`, `{"DefaultDatabase":"source"}`},
		{"source protocol survives unmarked rebuild", `{"required_protocol_version":100}`, `{}`, `{"required_protocol_version":100}`},
		{"new protocol may rise", `{"required_protocol_version":72}`, `{"required_protocol_version":100}`, `{"required_protocol_version":100}`},
		{"equal protocol", `{"required_protocol_version":100}`, `{"required_protocol_version":100}`, `{"required_protocol_version":100}`},
		{"new protocol only", `{}`, `{"required_protocol_version":100}`, `{"required_protocol_version":100}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := WithRestoredViewDefinition(t.Context(), "target", "v", tc.source, "")
			result, err := preserveRestoredViewDefinition(ctx, "target", "v", tc.rebuilt)
			require.NoError(t, err)
			require.JSONEq(t, tc.want, result)
		})
	}
	for _, tc := range []struct {
		name, database, view string
		ctx                  context.Context
	}{
		{"nil context", "target", "v", nil},
		{"ordinary statement", "target", "v", t.Context()},
		{"another database", "other", "v", ctx},
		{"another view", "target", "other", ctx},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := preserveRestoredViewDefinition(tc.ctx, tc.database, tc.view, generated)
			require.NoError(t, err)
			require.Equal(t, generated, result, "恢复上下文不能改变其它 CREATE 或普通用户语句")
		})
	}
	for _, tc := range []struct{ name, source, rebuilt string }{
		{"malformed source", `{`, `{}`},
		{"null source", `null`, `{}`},
		{"malformed source field", `{"sql_mode":7}`, `{}`},
		{"malformed rebuilt", `{}`, `{`},
		{"malformed rebuilt field", `{}`, `{"required_protocol_version":"100"}`},
		{"null rebuilt", `{}`, `null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := WithRestoredViewDefinition(t.Context(), "target", "v", tc.source, "")
			result, err := preserveRestoredViewDefinition(ctx, "target", "v", tc.rebuilt)
			require.Error(t, err)
			require.Empty(t, result)
		})
	}
}

func TestRestoredViewParserPolicyIsScoped(t *testing.T) {
	const replay = "create view v as select 1"
	for _, tc := range []struct {
		name, definition, sql string
		want                  int64
		invalid               bool
	}{
		{"case sensitive", `{"lower_case_table_names":0}`, replay, 0, false},
		{"lowercase", `{"lower_case_table_names":1}`, replay, 1, false},
		{"preserve names", `{"lower_case_table_names":2}`, replay, 2, false},
		{"legacy absent", `{}`, replay, 2, false},
		{"legacy null", `{"lower_case_table_names":null}`, replay, 2, false},
		{"another statement", `{"lower_case_table_names":0}`, "select 1", 2, false},
		{"negative mode", `{"lower_case_table_names":-1}`, replay, 0, true},
		{"unknown mode", `{"lower_case_table_names":3}`, replay, 0, true},
		{"invalid json", `{`, replay, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := WithRestoredViewDefinition(t.Context(), "tpch", "v", tc.definition, replay)
			got, err := RestoredViewLowerCaseTableNames(ctx, tc.sql, 2)
			if tc.invalid {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			}
		})
	}
	for _, ctx := range []context.Context{nil, t.Context(), WithRestoredViewDefinition(t.Context(), "tpch", "v", `{"lower_case_table_names":0}`, "")} {
		got, err := RestoredViewLowerCaseTableNames(ctx, replay, 2)
		require.NoError(t, err)
		require.EqualValues(t, 2, got)
	}
}

func TestRestoredViewCreationContext(t *testing.T) {
	compiler := newTestCompiler(t, false)
	originalDatabase, originalMode := compiler.DefaultDatabase(), compiler.GetLowerCaseTableNames()
	for _, tc := range []struct {
		name, definition, wantDatabase string
		invalid                        bool
	}{
		{"creation database differs from view location", `{"DefaultDatabase":"creation_env","lower_case_table_names":0}`, "creation_env", false},
		{"known no USE", `{"DefaultDatabase":"","lower_case_table_names":0}`, "", false},
		{"legacy null", `{"DefaultDatabase":null,"lower_case_table_names":0}`, originalDatabase, false},
		{"legacy missing", `{"lower_case_table_names":0}`, originalDatabase, false},
		{"invalid json", `{`, "", true},
		{"null definition", `null`, "", true},
		{"invalid field", `{"DefaultDatabase":7}`, "", true},
		{"invalid mode", `{"lower_case_table_names":3}`, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			compiler.SetContext(WithRestoredViewDefinition(t.Context(), "target", "v", tc.definition, ""))
			owned, err := restoredViewCreationContext(compiler, "target", "v")
			if tc.invalid {
				require.Error(t, err)
				require.Nil(t, owned)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantDatabase, owned.DefaultDatabase())
			require.Zero(t, owned.GetLowerCaseTableNames())
			require.Equal(t, compiler.GetRootSql(), owned.GetRootSql())
			require.Equal(t, originalDatabase, compiler.DefaultDatabase())
			require.Equal(t, originalMode, compiler.GetLowerCaseTableNames())
		})
	}
	for _, ctx := range []context.Context{t.Context(), WithRestoredViewDefinition(t.Context(), "target", "other", `{}`, "")} {
		compiler.SetContext(ctx)
		owned, err := restoredViewCreationContext(compiler, "target", "v")
		require.NoError(t, err)
		require.Same(t, compiler, owned)
	}
}

func TestRestoredLegacyStarDoesNotBecomeQualifiedByReplay(t *testing.T) {
	f := newViewSchemaTestFixture(t)
	def := f.addView(t, "root_v", "select * from nation")
	original := def.ViewSql.View
	var rebuilt ViewData
	require.NoError(t, json.Unmarshal([]byte(original), &rebuilt))
	rebuilt.Stmt = "create view root_v as select n_name from nation"
	generated, err := json.Marshal(rebuilt)
	require.NoError(t, err)
	ctx := WithRestoredViewDefinition(t.Context(), "tpch", "root_v", original, "create view root_v as select * from nation")
	def.ViewSql.View, err = preserveRestoredViewDefinition(ctx, "tpch", "root_v", string(generated))
	require.NoError(t, err)
	for _, disabled := range []bool{false, true} {
		r := f.request(t)
		r.memoDisabled = disabled
		result, err := r.Describe("tpch", "root_v", nil)
		result.Release()
		require.Nil(t, result)
		require.ErrorContains(t, err, "LEGACY_STAR_UNAVAILABLE")
		r.Close()
	}
}

func TestBuildCreateViewPreservesRestoredDefinition(t *testing.T) {
	for _, tc := range []struct {
		name, definition string
		wantError        bool
	}{
		{"saved invoker", `{"security_type":"INVOKER","sql_mode":"","lower_case_table_names":1,"future_attribute":{"retain":true}}`, false},
		{"legacy remains distinguishable", `{"future_attribute":{"retain":true}}`, false},
		{"empty legacy remains unqualified", ``, false},
		{"invalid payload", `{`, true},
		{"known no USE cannot inherit restore database", `{"DefaultDatabase":""}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			compiler := newTestCompiler(t, false)
			compiler.SetContext(WithRestoredViewDefinition(t.Context(), "tpch", "restored_v", tc.definition, "create view restored_v as select n_name from nation"))
			statements, err := mysql.Parse(t.Context(), "create view restored_v as select n_name from nation", 1)
			require.NoError(t, err)
			defer statements[0].Free()
			p, err := BuildPlan(compiler, statements[0], false, nil)
			if tc.wantError {
				require.Error(t, err)
				require.Nil(t, p)
				return
			}
			require.NoError(t, err)
			view := p.GetDdl().GetCreateView().TableDef
			require.Len(t, view.Cols, 1)
			var stored map[string]json.RawMessage
			require.NoError(t, json.Unmarshal([]byte(view.ViewSql.View), &stored))
			if tc.definition == "" {
				require.NotContains(t, stored, "future_attribute")
			} else {
				require.JSONEq(t, `{"retain":true}`, string(stored["future_attribute"]))
			}
			require.NotContains(t, stored, "DefaultDatabase")
			if tc.name == "saved invoker" {
				require.JSONEq(t, `"INVOKER"`, string(stored["security_type"]))
			} else {
				require.NotContains(t, stored, "security_type")
				require.NotContains(t, stored, "sql_mode")
				require.NotContains(t, stored, "lower_case_table_names")
			}
		})
	}
}

type viewPowerContextRecorder struct {
	*MockCompilerContext
	contexts []context.Context
}

func (c *viewPowerContextRecorder) SetContext(ctx context.Context) {
	c.contexts = append(c.contexts, ctx)
	c.MockCompilerContext.SetContext(ctx)
}

func TestStoredViewPowerBinding(t *testing.T) {
	compiler := &viewPowerContextRecorder{MockCompilerContext: newTestCompiler(t, false)}
	compiler.GetAccountIdFunc = func() (uint32, error) { return 42, nil }
	compiler.tables["nation"].Cols[0].Typ.NotNullable = true
	previous := t.Context()
	compiler.SetContext(previous)
	build := func(sql string) *Plan {
		t.Helper()
		statements, err := mysql.Parse(compiler.GetContext(), sql, 1)
		require.NoError(t, err)
		defer statements[0].Free()
		p := mustBuildPlan(t, compiler, statements[0])
		return p
	}
	store := func(name, sql string, def *TableDef, current bool) {
		t.Helper()
		definition, err := json.Marshal(ViewData{Stmt: sql, DefaultDatabase: "tpch", PowerNullOnNonFinite: current})
		require.NoError(t, err)
		def.Name, def.TableType, def.TblId = name, catalog.SystemViewRel, uint64(9000+len(compiler.tables))
		def.ViewSql.View = string(definition)
		compiler.tables[name] = def
		compiler.objects[name] = &ObjectRef{SchemaName: "tpch", ObjName: name, Obj: int64(def.TblId)}
	}
	checkScope := func(t *testing.T, before int, caller context.Context, stored bool, overload int32) {
		t.Helper()
		transitions := compiler.contexts[before:]
		require.Len(t, transitions, 2, "publish and restore one binding context")
		require.Equal(t, stored, defines.IsPersistentViewBinding(transitions[0]))
		require.Same(t, caller, transitions[1])
		float := types.T_float64.ToType()
		resolved, err := function.GetFunctionByName(transitions[0], "power", []types.Type{float, float})
		require.NoError(t, err)
		require.Equal(t, function.EncodeOverloadID(function.POW, overload), resolved.GetEncodedOverloadID())
	}
	const oldSQL = "create view old_v as select power(n_nationkey, 0.5) as x from nation"
	const newSQL = "create view new_v as select pow(n_nationkey, 0.5) as x from nation"
	const legacy = `{"DefaultDatabase":"tpch"}`
	restoreContext := WithRestoredViewDefinition(previous, "tpch", "old_v", legacy, oldSQL)
	compiler.SetContext(restoreContext)
	before := len(compiler.contexts)
	oldView := build(oldSQL).GetDdl().GetCreateView().TableDef
	checkScope(t, before, restoreContext, false, 0)
	require.True(t, oldView.Cols[0].Typ.NotNullable, "restore inference uses the released semantics")
	require.NotContains(t, oldView.ViewSql.View, "power_null_on_non_finite")
	compiler.SetContext(previous)
	newView := build(newSQL).GetDdl().GetCreateView().TableDef
	require.False(t, newView.Cols[0].Typ.NotNullable)
	require.Contains(t, newView.ViewSql.View, `"power_null_on_non_finite":true`)
	store("old_v", oldSQL, oldView, false)
	store("new_v", newSQL, newView, true)

	for _, name := range []string{"old_v", "new_v"} {
		t.Run("regenerate/"+name, func(t *testing.T) {
			before := len(compiler.contexts)
			def, err := RegenerateViewDefinition(compiler, compiler.tables[name].ViewSql.View)
			require.NoError(t, err)
			require.Equal(t, name == "old_v", def.TableDef.Cols[0].Typ.NotNullable)
			require.Equal(t, name == "old_v", !strings.Contains(def.TableDef.ViewSql.View, "power_null_on_non_finite"))
			overload := int32(1)
			if name == "old_v" {
				overload = 0
			}
			checkScope(t, before, previous, true, overload)
			require.Same(t, previous, compiler.GetContext())
		})
	}

	t.Run("restore caller after binding failure", func(t *testing.T) {
		before := len(compiler.contexts)
		_, err := DescribeViewColumns(compiler,
			`{"Stmt":"create view invalid_v as select pow(missing_column, 0.5) from nation","DefaultDatabase":"tpch"}`)
		require.ErrorContains(t, err, "missing_column")
		checkScope(t, before, previous, true, 0)
		require.Same(t, previous, compiler.GetContext())
	})

	const nestedSQL = "create view outer_v as select pow(x, 0.5) as x from new_v"
	nested := build(nestedSQL).GetDdl().GetCreateView().TableDef
	store("outer_v", nestedSQL, nested, false)
	for _, query := range []string{
		"select power(x, 0.5) from old_v",
		"select x from outer_v",
	} {
		seen := map[int32]bool{}
		for _, node := range build(query).GetQuery().Nodes {
			for _, expr := range node.ProjectList {
				require.NoError(t, planpb.VisitExprTree(expr, func(expr *Expr) error {
					if ref := expr.GetF().GetFunc(); ref != nil {
						fid, overload := function.DecodeOverloadID(ref.Obj)
						if fid == function.POW {
							seen[overload] = true
						}
					}
					return nil
				}))
			}
		}
		require.Equal(t, map[int32]bool{0: true, 1: true}, seen, query)
		require.Same(t, previous, compiler.GetContext())
	}
	altered := build("alter view old_v as select pow(n_nationkey, 0.5) as x from nation").GetDdl().GetAlterView().TableDef
	require.False(t, altered.Cols[0].Typ.NotNullable)
	require.Contains(t, altered.ViewSql.View, `"power_null_on_non_finite":true`)
}

func TestStoredViewCompactDateBinding(t *testing.T) {
	f := newViewSchemaTestFixture(t)
	f.compiler.tables["nation"].Cols[1].Typ.NotNullable = true
	build := func(sql string) *Plan {
		t.Helper()
		f.compiler.rootSQL = sql
		return mustPlanWithContext(t, f.compiler.GetContext(), f.compiler, sql)
	}
	const oldSQL = "create view old_v as select cast(n_name as date) as d, n_name from nation"
	const newSQL = "create view new_v as select cast(n_name as date) as d, n_name from nation"
	// Released ViewData stores SQL without a binding marker.
	const oldData = `{"Stmt":"` + oldSQL + `","DefaultDatabase":"tpch","sql_mode":""}`
	caller := f.compiler.GetContext()
	f.compiler.SetContext(WithRestoredViewDefinition(caller, "tpch", "old_v", oldData, oldSQL))
	old := build(oldSQL).GetDdl().GetCreateView().TableDef
	f.compiler.SetContext(caller)
	fresh := build(newSQL).GetDdl().GetCreateView().TableDef
	f.addDefinition(t, "old_v", oldSQL).ViewSql.View = oldData
	f.addDefinition(t, "new_v", newSQL).ViewSql.View = fresh.ViewSql.View

	for _, def := range []*TableDef{old, fresh} {
		current := def == fresh
		require.Equal(t, !current, def.Cols[0].Typ.NotNullable)
		require.Equal(t, current, strings.Contains(def.ViewSql.View, `"compact_date_cast":true`))
		cols, err := DescribeViewColumns(f.compiler, def.ViewSql.View)
		require.NoError(t, err)
		require.Equal(t, !current, cols[0].Typ.NotNullable)
		rebuilt, err := RegenerateViewDefinition(f.compiler, def.ViewSql.View)
		require.NoError(t, err)
		require.Equal(t, !current, rebuilt.TableDef.Cols[0].Typ.NotNullable)
		require.Equal(t, current, strings.Contains(rebuilt.TableDef.ViewSql.View, `"compact_date_cast":true`))
		require.Same(t, caller, f.compiler.GetContext())
	}

	const outerOld = "create view outer_old as select d, cast(n_name as date) as d2 from new_v"
	const outerNew = "create view outer_new as select d, cast(n_name as date) as d2 from old_v"
	f.addDefinition(t, "outer_old", outerOld)
	f.addDefinition(t, "outer_new", outerNew).ViewSql.View = build(outerNew).GetDdl().GetCreateView().TableDef.ViewSql.View
	check := func(sql string, want ...int32) {
		t.Helper()
		seen := make(map[int32]bool)
		for _, node := range build(sql).GetQuery().Nodes {
			for _, expr := range node.ProjectList {
				require.NoError(t, planpb.VisitExprTree(expr, func(e *Expr) error {
					if ref := e.GetF().GetFunc(); ref != nil && types.T(e.Typ.Id) == types.T_date {
						if fid, overload := function.DecodeOverloadID(ref.Obj); fid == function.CAST {
							seen[overload] = true
						}
					}
					return nil
				}))
			}
		}
		require.Len(t, seen, len(want), sql)
		for _, overload := range want {
			require.Contains(t, seen, overload, sql)
		}
		require.Same(t, caller, f.compiler.GetContext())
	}
	check("select d from old_v", 0)
	check("select d from new_v", function.CompactDateCastOverload)
	check("select d, cast(n_name as date) from old_v", 0, function.CompactDateCastOverload)
	check("select d, d2 from outer_old", 0, function.CompactDateCastOverload)
	check("select d, d2 from outer_new", 0, function.CompactDateCastOverload)
	altered := build("alter view old_v as select cast(n_name as date) as d from nation").GetDdl().GetAlterView().TableDef
	require.False(t, altered.Cols[0].Typ.NotNullable)
	require.Contains(t, altered.ViewSql.View, `"compact_date_cast":true`)
}

func TestStoredUsingStarAliasOrder(t *testing.T) {
	f := newViewSchemaTestFixture(t)
	buildAt := func(sql string, pos int) *Plan {
		t.Helper()
		f.compiler.rootSQL = sql
		stmts, err := mysql.Parse(t.Context(), sql, 1)
		require.NoError(t, err)
		for _, stmt := range stmts {
			defer stmt.Free()
		}
		return mustBuildPlan(t, f.compiler, stmts[pos])
	}
	build := func(sql string) *Plan { return buildAt(sql, 0) }
	const source = "(first_key,second_key) as select * from (select 10 as k1, 'abc' as k2) a join (select 10 as k1, 'abc' as k2) b using(k2,k1)"
	old := f.addDefinition(t, "old_v", "create view old_v"+source)
	const replay = "create view replay_v" + source
	f.compiler.SetContext(WithRestoredViewDefinition(t.Context(), "tpch", "replay_v", old.ViewSql.View, replay))
	restored := build(replay).GetDdl().GetCreateView().TableDef
	require.Equal(t, types.T_varchar, types.T(restored.Cols[0].Typ.Id))
	f.compiler.SetContext(t.Context())
	fresh := build("create view new_v" + source).GetDdl().GetCreateView().TableDef
	f.addView(t, "new_v", "select 1").ViewSql = fresh.ViewSql
	multi := build("create view multi_v" + source + "; select 1").GetDdl().GetCreateView().TableDef
	var data ViewData
	require.NoError(t, json.Unmarshal([]byte(multi.ViewSql.View), &data))
	require.Contains(t, data.Stmt, "select `a`.`k1`")
	require.Contains(t, data.Stmt, "; select 1")
	f.addView(t, "multi_v", "select 1").ViewSql = multi.ViewSql
	batch := "create view first_v" + source + "; create view other_v" + strings.ReplaceAll(source, "10 as k1", "42 as k1")
	for i, name := range []string{"first_v", "other_v"} {
		def := buildAt(batch, i).GetDdl().GetCreateView().TableDef
		f.addView(t, name, "select 1").ViewSql = def.ViewSql
		q := build("select first_key from " + name).GetQuery()
		root := q.Nodes[q.Steps[0]]
		require.Equal(t, types.T_int64, types.T(root.ProjectList[0].Typ.Id))
		for root.ProjectList[0].GetCol() != nil && len(root.Children) > 0 {
			root = q.Nodes[root.Children[0]]
		}
		require.Equal(t, []int64{10, 42}[i], root.ProjectList[0].GetLit().GetI64Val())
	}
	for _, tc := range []struct {
		name string
		want types.T
	}{
		{"old_v", types.T_varchar},
		{"new_v", types.T_int64},
		{"multi_v", types.T_int64},
	} {
		q := build("select first_key from " + tc.name).GetQuery()
		require.Equal(t, tc.want, types.T(q.Nodes[q.Steps[0]].ProjectList[0].Typ.Id), tc.name)
	}
}

func TestShowCreateViewDateReplay(t *testing.T) {
	f := newViewSchemaTestFixture(t)
	compiler := f.compiler
	compiler.tables["nation"].Cols[1].Typ.NotNullable = true
	show := func(sql string) (*Plan, error) {
		t.Helper()
		stmt := mustParseStmt(t, t.Context(), sql)
		defer stmt.Free()
		return BuildPlan(compiler, stmt, false, nil)
	}
	const source = "select cast(n_name as date) as d from nation"
	f.addView(t, "old_v", source)
	for _, sql := range []string{"show create view old_v", "show create table old_v"} {
		t.Run(sql, func(t *testing.T) {
			p, err := show(sql)
			require.ErrorContains(t, err, "cannot emit CREATE VIEW")
			require.Nil(t, p)
		})
	}

	for _, query := range []string{
		"select cast('990101' as date) as d",
		"select cast('0000-00-00' as date) as d",
		"select {d '990101'} as d",
		"select {d n_name} as d from nation",
		"with x as (select cast(n_name as date) as d from nation) (select d from x)",
		"select n_name from nation where convert(n_name, date) is null",
		"select * from (select n_name::date as d from nation) x",
		"with x as (select cast(n_name as date) as d from nation) select d from x",
	} {
		t.Run(query, func(t *testing.T) {
			def := f.addView(t, "legacy_v", query)
			_, _, _, err := bindViewForMetadata(compiler, def, compiler.objects["legacy_v"], 42, nil, true)
			require.ErrorContains(t, err, "legacy text-to-DATE cast")
			_, err = show("show create view legacy_v")
			require.ErrorContains(t, err, "cannot emit CREATE VIEW")
		})
	}

	// Read the actual SHOW result literal and feed that text back to CREATE.
	emitted := func(t *testing.T, name string) string {
		t.Helper()
		p, err := show("show create view " + name)
		require.NoError(t, err)
		q := p.GetQuery()
		root := q.Nodes[q.Steps[len(q.Steps)-1]]
		return root.ProjectList[1].GetLit().GetSval()
	}
	for _, query := range []string{
		"select 'cast(n_name as date)' as s",
		"select cast('1999-01-01' as date) as d",
		"select cast(cast(n_name as datetime) as date) as d from nation",
		"select cast(d as date) as d from old_v",
		"select d from old_v",
	} {
		t.Run(query, func(t *testing.T) {
			def := f.addView(t, "safe_v", query)
			_, _, _, err := bindViewForMetadata(compiler, def, compiler.objects["safe_v"], 42, nil, true)
			require.NoError(t, err)
			require.Equal(t, "create view safe_v as "+query, emitted(t, "safe_v"))
		})
	}

	// A safe DATETIME source can become text without replacing the view.
	original := compiler.tables["nation"].Cols[1].Typ
	compiler.tables["nation"].Cols[1].Typ = types.T_datetime.ToType().PlanType()
	f.addView(t, "typed_v", source)
	p, err := show("show create view typed_v")
	require.NoError(t, err)
	require.Equal(t, int64(10), showPrepareTargetDependency(t, p, "nation").GetObj())
	require.NotNil(t, showPrepareTargetDependency(t, p, "typed_v"))
	compiler.namedSnapshot = &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 456}}
	p, err = show("show create table typed_v {snapshot='daily'}")
	require.NoError(t, err)
	require.Equal(t, compiler.namedSnapshot.TS, showPrepareTargetDependency(t, p, "nation").GetSnapshot().GetTS())
	require.Nil(t, compiler.GetSnapshot())
	compiler.tables["nation"].Cols[1].Typ = original
	_, err = show("show create view typed_v")
	require.ErrorContains(t, err, "cannot emit CREATE VIEW")

	create := func(sql string) *TableDef {
		t.Helper()
		compiler.rootSQL = sql
		return mustPlanWithContext(t, t.Context(), compiler, sql).GetDdl().GetCreateView().TableDef
	}
	const sql = "create view fresh_v as " + source
	fresh := create(sql)
	f.addDefinition(t, "fresh_v", sql).ViewSql.View = fresh.ViewSql.View
	text := emitted(t, "fresh_v")
	require.Equal(t, sql, text)
	rebuilt := create(strings.Replace(text, "fresh_v", "copy_v", 1))
	require.Contains(t, rebuilt.ViewSql.View, `"compact_date_cast":true`)
	require.False(t, rebuilt.Cols[0].Typ.NotNullable)
}

func TestViewDateCastReplayPrefilter(t *testing.T) {
	mode := "ANSI_QUOTES"
	data := ViewData{SQLMode: &mode}
	for _, stmt := range []string{
		`select "cast(x as date)" from t`,
		"select 'convert(x, date)' /* ::date */",
		"select date(v), cast(id as char) from t {snapshot='daily'}",
	} {
		data.Stmt = stmt
		require.False(t, data.NeedsDateCastReplayCheck(), stmt)
	}
	data.Stmt = "select {D '990101'}"
	require.True(t, data.NeedsDateCastReplayCheck())
	data.CompactDateCast = true
	require.False(t, data.NeedsDateCastReplayCheck())
}
