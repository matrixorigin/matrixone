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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

type viewTrackingMockContext struct {
	*MockCompilerContext
	views []string
}

func (m *viewTrackingMockContext) GetViews() []string {
	return m.views
}

func (m *viewTrackingMockContext) SetViews(views []string) {
	m.views = views
}

func registerMockUpdatableView(
	t *testing.T,
	ctx *MockCompilerContext,
	db, name, createSQL string,
	tblID uint64,
	colNames []string,
) {
	t.Helper()
	if db == "" {
		db = ctx.DefaultDatabase()
	}
	viewJSON, err := json.Marshal(ViewData{
		Stmt:            createSQL,
		DefaultDatabase: db,
		SecurityType:    "DEFINER",
	})
	require.NoError(t, err)
	cols := make([]*plan.ColDef, len(colNames))
	for i, cn := range colNames {
		cols[i] = &plan.ColDef{
			Name: cn,
			Typ:  plan.Type{Id: int32(types.T_int32)},
			Default: &plan.Default{
				NullAbility: true,
			},
		}
	}
	def := &plan.TableDef{
		DbName:    db,
		Name:      name,
		TblId:     tblID,
		TableType: catalog.SystemViewRel,
		Cols:      cols,
		ViewSql:   &plan.ViewDef{View: string(viewJSON)},
		Defs: []*plan.TableDef_DefType{
			{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: []*plan.Property{
							{Key: catalog.SystemRelAttr_Kind, Value: catalog.SystemViewRel},
							{Key: catalog.SystemRelAttr_CreateSQL, Value: createSQL},
						},
					},
				},
			},
		},
	}
	obj := &plan.ObjectRef{
		Obj:        int64(tblID),
		SchemaName: db,
		ObjName:    name,
	}
	ctx.tables[name] = def
	ctx.objects[name] = obj
}

func buildMockPlanForSQL(t *testing.T, ctx CompilerContext, sql string, isPrepare bool) (*Plan, error) {
	t.Helper()
	stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, sql, 1)
	require.NoError(t, err, sql)
	defer stmt.Free()
	return BuildPlan(ctx, stmt, isPrepare)
}

func countViewCheckAsserts(q *plan.Query) int {
	return countViewCheckAssertsByType(q, "view_check_failed")
}

func countViewCheckAssertsByType(q *plan.Query, want string) int {
	if q == nil {
		return 0
	}
	n := 0
	var walk func(*plan.Expr)
	walk = func(e *plan.Expr) {
		if e == nil {
			return
		}
		if fn := e.GetF(); fn != nil {
			if fn.Func.GetObjName() == "assert" && len(fn.Args) == 3 {
				if lit := fn.Args[2].GetLit(); lit != nil && lit.GetSval() == want {
					n++
				}
			}
			for _, a := range fn.Args {
				walk(a)
			}
		}
		if lst := e.GetList(); lst != nil {
			for _, a := range lst.List {
				walk(a)
			}
		}
	}
	for _, node := range q.Nodes {
		if node == nil {
			continue
		}
		for _, f := range node.FilterList {
			walk(f)
		}
		for _, p := range node.ProjectList {
			walk(p)
		}
		if actions := node.GetPreInsertUkCtx().GetOdkuActions(); actions != nil {
			for _, c := range actions.UpdateChecks {
				walk(c)
			}
			for _, c := range actions.InsertChecks {
				walk(c)
			}
		}
	}
	return n
}

func assertMoMySQLErrorCode(t *testing.T, err error, wantMySQLCode uint16) {
	t.Helper()
	require.Error(t, err)
	var me *moerr.Error
	require.ErrorAs(t, err, &me, "expected *moerr.Error, got: %v", err)
	require.Equal(t, wantMySQLCode, me.MySQLCode(), "unexpected MySQL error code: %v", err)
	require.Equal(t, moerr.MySQLDefaultSqlState, me.SqlState(), "unexpected SQLSTATE: %v", err)
}

func TestUpdatableViewPlannerCore(t *testing.T) {
	opt := NewMockOptimizer(false)
	ctx := opt.CurrentContext().(*MockCompilerContext)
	db := ctx.DefaultDatabase()

	// nation has columns: n_nationkey (int32 PK), n_name (varchar), n_regionkey (int32), n_comment (varchar)
	registerMockUpdatableView(t, ctx, db, "v_simple",
		"create view v_simple as select n_nationkey, n_name, n_regionkey from nation where n_regionkey > 0",
		910001, []string{"n_nationkey", "n_name", "n_regionkey"})
	registerMockUpdatableView(t, ctx, db, "v_star",
		"create view v_star as select * from nation",
		910002, []string{"n_nationkey", "n_name", "n_regionkey", "n_comment"})
	registerMockUpdatableView(t, ctx, db, "v_alias",
		"create view v_alias (k, nm, rk) as select n_nationkey, n_name, n_regionkey from nation where n_regionkey = 1 with check option",
		910003, []string{"k", "nm", "rk"})
	registerMockUpdatableView(t, ctx, db, "v_nested_local",
		"create view v_nested_local as select n_nationkey, n_name, n_regionkey from v_simple where n_regionkey < 10 with local check option",
		910004, []string{"n_nationkey", "n_name", "n_regionkey"})
	registerMockUpdatableView(t, ctx, db, "v_nested_cascaded",
		"create view v_nested_cascaded as select n_nationkey, n_name, n_regionkey from v_simple where n_regionkey < 10 with cascaded check option",
		910005, []string{"n_nationkey", "n_name", "n_regionkey"})
	registerMockUpdatableView(t, ctx, db, "v_computed",
		"create view v_computed as select n_nationkey as id, n_regionkey + 1 as rk_plus from nation where n_regionkey > 0",
		910006, []string{"id", "rk_plus"})
	registerMockUpdatableView(t, ctx, db, "v_dup_base",
		"create view v_dup_base as select n_nationkey as k1, n_nationkey as k2, n_name from nation",
		910007, []string{"k1", "k2", "n_name"})

	t.Run("simple INSERT UPDATE DELETE REPLACE plans succeed", func(t *testing.T) {
		for _, q := range []string{
			"insert into v_simple (n_nationkey, n_name, n_regionkey) values (100, 'x', 2)",
			"insert into v_star values (101, 'y', 3, 'c')",
			"insert into v_simple set n_nationkey = 102, n_name = 'z', n_regionkey = 4",
			"replace into v_simple (n_nationkey, n_name, n_regionkey) values (100, 'r', 2)",
			"update v_simple set n_name = 'u' where n_nationkey = 1",
			"update v_simple as s set s.n_regionkey = s.n_regionkey + 1 where s.n_nationkey = 1 order by s.n_nationkey limit 1",
			"delete from v_simple where n_nationkey = 1",
			"delete from v_star",
			"delete v_simple from v_simple where n_nationkey = 1",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
			// DELETE FROM view must never rewrite to TRUNCATE TABLE.
			require.Nil(t, p.GetDdl(), q)
		}
	})

	t.Run("WITH CHECK OPTION local vs cascaded assert count", func(t *testing.T) {
		pAlias, err := buildMockPlanForSQL(t, ctx, "insert into v_alias (k, nm, rk) values (10, 'ok', 1)", false)
		require.NoError(t, err)
		require.Equal(t, 1, countViewCheckAsserts(pAlias.GetQuery()))

		pLocal, err := buildMockPlanForSQL(t, ctx, "insert into v_nested_local (n_nationkey, n_name, n_regionkey) values (10, 'l', 5)", false)
		require.NoError(t, err)
		// v_nested_local has LOCAL on itself and NONE on v_simple -> exactly 1 check assert.
		require.Equal(t, 1, countViewCheckAsserts(pLocal.GetQuery()))

		pCasc, err := buildMockPlanForSQL(t, ctx, "insert into v_nested_cascaded (n_nationkey, n_name, n_regionkey) values (10, 'c', 5)", false)
		require.NoError(t, err)
		// v_nested_cascaded has CASCADED -> checks BOTH v_nested_cascaded AND v_simple -> 2 check asserts.
		require.Equal(t, 2, countViewCheckAsserts(pCasc.GetQuery()))

		pUpd, err := buildMockPlanForSQL(t, ctx, "update v_nested_cascaded set n_regionkey = 8 where n_nationkey = 1", false)
		require.NoError(t, err)
		require.Equal(t, 2, countViewCheckAsserts(pUpd.GetQuery()))

		pRepl, err := buildMockPlanForSQL(t, ctx, "replace into v_nested_cascaded (n_nationkey, n_name, n_regionkey) values (10, 'r', 5)", false)
		require.NoError(t, err)
		require.Equal(t, 2, countViewCheckAsserts(pRepl.GetQuery()))

		pOdku, err := buildMockPlanForSQL(t, ctx, "insert into v_nested_cascaded (n_nationkey, n_name, n_regionkey) values (10, 'o', 5) on duplicate key update n_regionkey = 7", false)
		require.NoError(t, err)
		require.GreaterOrEqual(t, countViewCheckAsserts(pOdku.GetQuery()), 2)
	})

	t.Run("computed columns and duplicate base columns", func(t *testing.T) {
		// Updating a direct base column while reading a computed column in WHERE succeeds.
		p, err := buildMockPlanForSQL(t, ctx, "update v_computed set id = 2 where rk_plus > 3", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())

		// Deleting using a computed column in WHERE succeeds.
		p, err = buildMockPlanForSQL(t, ctx, "delete from v_computed where rk_plus > 3", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())

		// Updating a computed column fails with 1288.
		_, err = buildMockPlanForSQL(t, ctx, "update v_computed set rk_plus = 5 where id = 1", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_UPDATABLE_TABLE)

		// Inserting into a view with computed columns fails with 1471.
		_, err = buildMockPlanForSQL(t, ctx, "insert into v_computed (id, rk_plus) values (1, 5)", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)
		_, err = buildMockPlanForSQL(t, ctx, "replace into v_computed (id, rk_plus) values (1, 5)", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)

		// Duplicate base column: INSERT/REPLACE rejected with 1471, conflicting UPDATE rejected with 1288, single alias UPDATE allowed.
		_, err = buildMockPlanForSQL(t, ctx, "insert into v_dup_base (k1, k2, n_name) values (1, 2, 'a')", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)
		_, err = buildMockPlanForSQL(t, ctx, "update v_dup_base set k1 = 1, k2 = 2", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_UPDATABLE_TABLE)
		p, err = buildMockPlanForSQL(t, ctx, "update v_dup_base set k1 = 1 where k2 = 2", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())
	})

	t.Run("hidden base columns cannot be referenced through view", func(t *testing.T) {
		_, err := buildMockPlanForSQL(t, ctx, "update v_simple set n_name = 'x' where n_comment = 'secret'", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_simple where n_comment = 'secret'", false)
		require.Error(t, err)
	})

	t.Run("OriginViews set on target write nodes and not user SELECT source", func(t *testing.T) {
		p, err := buildMockPlanForSQL(t, ctx, "insert into v_simple (n_nationkey, n_name, n_regionkey) select n_nationkey, n_name, n_regionkey from nation", false)
		require.NoError(t, err)
		q := p.GetQuery()
		hasTaggedWrite := false
		hasUntaggedSourceScan := false
		for _, node := range q.Nodes {
			if node == nil {
				continue
			}
			switch node.NodeType {
			case plan.Node_MULTI_UPDATE, plan.Node_PRE_INSERT, plan.Node_INSERT:
				if len(node.OriginViews) > 0 {
					hasTaggedWrite = true
				}
			case plan.Node_TABLE_SCAN:
				if node.TableDef != nil && node.TableDef.Name == "nation" && len(node.OriginViews) == 0 {
					hasUntaggedSourceScan = true
				}
			}
		}
		require.True(t, hasTaggedWrite, "target write node must carry OriginViews")
		require.True(t, hasUntaggedSourceScan, "user SELECT source TABLE_SCAN must not inherit target view OriginViews")
	})

	t.Run("PREPARE tracks view schemas and does not mutate original AST", func(t *testing.T) {
		trackCtx := &viewTrackingMockContext{MockCompilerContext: ctx}
		stmt, err := parsers.ParseOne(trackCtx.GetContext(), dialect.MYSQL, "prepare ps from 'insert into v_nested_cascaded (n_nationkey, n_name, n_regionkey) values (?, ?, ?)'", 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(trackCtx, stmt, false)
		require.NoError(t, err)
		prep := p.GetDcl().GetPrepare()
		require.NotNil(t, prep)
		seenViews := map[string]bool{}
		for _, ref := range prep.Schemas {
			if ref != nil {
				seenViews[ref.ObjName] = true
			}
		}
		require.True(t, seenViews["v_nested_cascaded"], "PREPARE must record outer view schema")
		require.True(t, seenViews["v_simple"], "PREPARE must record inner view schema")

		// Repeated BuildPlan on the same AST must keep stmt.Table pointing to v_simple.
		rawIns, err := parsers.ParseOne(trackCtx.GetContext(), dialect.MYSQL, "insert into v_simple (n_nationkey, n_name, n_regionkey) values (1, 'a', 2)", 1)
		require.NoError(t, err)
		defer rawIns.Free()
		origSQL := tree.String(rawIns, dialect.MYSQL)
		_, err = BuildPlan(trackCtx, rawIns, false)
		require.NoError(t, err)
		require.Equal(t, origSQL, tree.String(rawIns, dialect.MYSQL))
	})

	t.Run("subquery_check_option_qualified_views_multitable_and_expression_forms", func(t *testing.T) {
		// Qualified SELECT/WHERE + aliased FROM + qualified star + ALTER VIEW stored def.
		registerMockUpdatableView(t, ctx, db, "v_qual",
			"create view v_qual as select n.n_nationkey as k, n.n_name as nm, n.n_regionkey as rk from nation as n where n.n_regionkey between 0 and 10 and (not (n.n_name is null) or n.n_name is not null) and (n.n_regionkey > 0 xor n.n_nationkey < 0) and (cast(n.n_regionkey as signed) >= 0) and (case when n.n_regionkey = 1 then 1 else 2 end) > 0",
			910020, []string{"k", "nm", "rk"})
		registerMockUpdatableView(t, ctx, db, "v_qstar",
			"create view v_qstar as select n.* from nation as n where (n.n_regionkey > 0) is true and (n.n_regionkey < 0) is not true and (n.n_regionkey < 0) is false and (n.n_regionkey > 0) is not false and (n.n_regionkey > 0) is not unknown",
			910021, []string{"n_nationkey", "n_name", "n_regionkey", "n_comment"})
		registerMockUpdatableView(t, ctx, db, "v_alter_stored",
			"alter view v_alter_stored as select n_nationkey, n_name, n_regionkey from nation where n_regionkey > 0 with local check option",
			910022, []string{"n_nationkey", "n_name", "n_regionkey"})
		registerMockUpdatableView(t, ctx, db, "v_sub_other",
			"create view v_sub_other as select n_nationkey, n_name, n_regionkey from nation where n_regionkey in (select r_regionkey from region where r_name is not null) with check option",
			910023, []string{"n_nationkey", "n_name", "n_regionkey"})
		registerMockUpdatableView(t, ctx, db, "v_ro_join",
			"create view v_ro_join as select n.n_nationkey, r.r_regionkey from nation n join region r on n.n_regionkey = r.r_regionkey",
			910024, []string{"n_nationkey", "r_regionkey"})

		hasRawSubquery := func(q *plan.Query) bool {
			if q == nil {
				return false
			}
			found := false
			var walk func(*plan.Expr)
			walk = func(e *plan.Expr) {
				if e == nil || found {
					return
				}
				if e.GetSub() != nil {
					found = true
					return
				}
				if fn := e.GetF(); fn != nil {
					for _, a := range fn.Args {
						walk(a)
					}
				}
			}
			for _, node := range q.Nodes {
				if node == nil {
					continue
				}
				for _, f := range node.FilterList {
					walk(f)
				}
				for _, p := range node.ProjectList {
					walk(p)
				}
			}
			return found
		}

		// Subquery WITH CHECK OPTION on INSERT / UPDATE / REPLACE / ODKU must flatten all Expr_Sub.
		for _, q := range []string{
			"insert into v_sub_other (n_nationkey, n_name, n_regionkey) values (50, 's', 1)",
			"insert into v_sub_other (n_nationkey, n_name, n_regionkey) values (50, 's', 1) on duplicate key update n_name = 's2'",
			"replace into v_sub_other (n_nationkey, n_name, n_regionkey) values (50, 's', 1)",
			"replace into v_sub_other set n_nationkey = 50, n_name = 's', n_regionkey = 1",
			"update v_sub_other set n_name = 'u' where n_nationkey = 1",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.False(t, hasRawSubquery(p.GetQuery()), "unflattened Expr_Sub in %s", q)
			require.GreaterOrEqual(t, countViewCheckAsserts(p.GetQuery()), 1, q)
		}
		{
			q := "insert ignore into v_sub_other (n_nationkey, n_name, n_regionkey) values (50, 's', 1)"
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.False(t, hasRawSubquery(p.GetQuery()), "unflattened Expr_Sub in %s", q)
			require.Equal(t, 0, countViewCheckAsserts(p.GetQuery()), q)
			require.GreaterOrEqual(t, countViewCheckAssertsByType(p.GetQuery(), "view_check_failed_ignore"), 1, q)
		}

		// Qualified views, ALTER VIEW stored def, ODKU VALUES()/AS row_alias, correlated subqueries in DML WHERE,
		// multi-table UPDATE/DELETE with read-only joined view and other base tables, diverse expression forms.
		for _, q := range []string{
			"insert into v_qual (k, nm, rk) values (10, 'q', 1) on duplicate key update nm = values(nm), rk = rk + 1",
			"insert into v_qual (k, nm, rk) values (10, 'q', 1) as nr on duplicate key update nm = nr.nm, rk = -nr.rk",
			"insert into v_qual (k, nm, rk) values (10, 'q', 1) as nr(c1, c2, c3) on duplicate key update nm = nr.c2",
			"insert into v_alter_stored (n_nationkey, n_name, n_regionkey) values (11, 'a', 1)",
			"replace into v_qual set k = 12, nm = 'r', rk = 1 + 1",
			"update v_qual set nm = case when rk between 1 and 5 then cast(rk as char) else 'x' end where (k, rk) = (1, 1) and exists (select 1 from region r where r.r_regionkey = v_qual.rk and r.r_name is not null)",
			"update v_qstar set n_name = 'qs' where n_regionkey in (select r_regionkey from region where r_regionkey > 0 union select r_regionkey from region where r_regionkey = 0)",
			"update v_qual as v join region as r on v.rk = r.r_regionkey set v.nm = r.r_name where r.r_regionkey = 1",
			"update v_qual as v join v_ro_join as ro on v.k = ro.n_nationkey set v.nm = 'j' where ro.r_regionkey > 0",
			"update nation join v_ro_join as ro on nation.n_nationkey = ro.n_nationkey set nation.n_name = 'ok'",
			"delete v from v_qual as v join region as r on v.rk = r.r_regionkey where v.k = 1 and r.r_regionkey = 1",
			"delete from v_qual where exists (select 1 from region r where r.r_regionkey = rk) order by k desc limit 1",
			"delete v from v_qual as v join v_ro_join as ro on v.k = ro.n_nationkey where ro.r_regionkey = 1",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
		}

		// Bad field / ambiguous column / bad qualifier error paths on view DML.
		_, err := buildMockPlanForSQL(t, ctx, "insert into v_qual (no_such_col) values (1)", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "replace into v_qual (no_such_col) values (1)", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "insert into v_qual (k, nm, rk) values (1, 'a', 1) on duplicate key update no_such_col = 2", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "insert into v_qual (k, nm, rk) values (1, 'a', 1) on duplicate key update other_tbl.k = 2", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "update v_qual set no_such_col = 1", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "update v_qual as v set other_db.v.nm = 'x'", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "update v_qual as v join region as r on v.rk = r.r_regionkey set v.nm = 'x' where bad_col = 1", false)
		require.Error(t, err)
	})

	t.Run("ddl_repeated_update_legacy_dml_and_subquery_coverage", func(t *testing.T) {
		// CREATE VIEW and ALTER VIEW with CHECK OPTION through build_ddl.go & query_builder.go.
		for _, ddl := range []string{
			"create view v_ddl_chk as select n_nationkey, n_name, n_regionkey from nation where n_regionkey > 0 with check option",
			"create view v_ddl_loc as select n_nationkey, n_name, n_regionkey from nation where n_regionkey > 0 with local check option",
			"alter view v_simple as select n_nationkey, n_name, n_regionkey from nation where n_regionkey >= 0 with cascaded check option",
		} {
			p, err := buildMockPlanForSQL(t, ctx, ddl, false)
			require.NoError(t, err, ddl)
			require.NotNil(t, p.GetDdl(), ddl)
		}

		// Repeated self-join UPDATE (hits repeated_update_constraints.go & build_update.go).
		repBase := DeepCopyTableDef(ctx.tables["nation"], true)
		repBase.Name = "nation_rep"
		repBase.TblId = 910899
		repBase.Name2ColIndex = make(map[string]int32, len(repBase.Cols))
		for i, c := range repBase.Cols {
			repBase.Name2ColIndex[c.Name] = int32(i)
		}
		ctx.tables["nation_rep"] = repBase
		ctx.objects["nation_rep"] = &plan.ObjectRef{Obj: int64(repBase.TblId), SchemaName: db, ObjName: "nation_rep"}
		registerMockUpdatableView(t, ctx, db, "v_rep_chk",
			"create view v_rep_chk as select n_nationkey, n_name, n_regionkey from nation_rep where n_regionkey > 0 with check option",
			910898, []string{"n_nationkey", "n_name", "n_regionkey"})
		for _, q := range []string{
			"update v_rep_chk as v1 join v_rep_chk as v2 on v1.n_nationkey = v2.n_nationkey set v1.n_name = 'r1', v2.n_regionkey = 2 where v1.n_nationkey = 1",
			"update ignore v_rep_chk as v1 join v_rep_chk as v2 on v1.n_nationkey = v2.n_nationkey set v1.n_name = 'r2', v2.n_regionkey = 3 where v1.n_nationkey = 1",
			"update v_rep_chk as v1 left join region as r on v1.n_regionkey = r.r_regionkey set v1.n_name = 'lj'",
			"update v_rep_chk set n_name = 'pf' from region where v_rep_chk.n_regionkey = region.r_regionkey",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
		}

		// Multi-table DELETE / USING & legacy DML paths (via FK base table forcing legacy fallback).
		fkBase := DeepCopyTableDef(repBase, true)
		fkBase.Name = "nation_fk"
		fkBase.TblId = 910900
		fkBase.Fkeys = []*plan.ForeignKeyDef{{
			Name:        "fk_region",
			Cols:        []uint64{fkBase.Cols[2].ColId},
			ForeignTbl:  ctx.tables["region"].TblId,
			ForeignCols: []uint64{ctx.tables["region"].Cols[0].ColId},
		}}
		ctx.tables["nation_fk"] = fkBase
		ctx.objects["nation_fk"] = &plan.ObjectRef{Obj: int64(fkBase.TblId), SchemaName: db, ObjName: "nation_fk"}
		registerMockUpdatableView(t, ctx, db, "v_fk_chk",
			"create view v_fk_chk as select n_nationkey, n_name, n_regionkey from nation_fk where n_regionkey > 0 with check option",
			910901, []string{"n_nationkey", "n_name", "n_regionkey"})
		registerMockUpdatableView(t, ctx, db, "v_fk_sub",
			"create view v_fk_sub as select n_nationkey, n_name, n_regionkey from nation_fk where n_regionkey in (select r_regionkey from region) with check option",
			910902, []string{"n_nationkey", "n_name", "n_regionkey"})
		for _, q := range []string{
			"insert into v_fk_chk (n_nationkey, n_name, n_regionkey) values (1, 'a', 1)",
			"insert into v_fk_sub (n_nationkey, n_name, n_regionkey) values (1, 'a', 1)",
			"update v_fk_chk set n_name = 'b' where n_nationkey = 1",
			"delete from v_fk_chk where n_nationkey = 1",
			"delete v_fk_chk from v_fk_chk join region on v_fk_chk.n_regionkey = region.r_regionkey",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
		}

		// Correlated subquery with CTE, GROUP BY, HAVING, ORDER BY, JOIN ON, derived table.
		registerMockUpdatableView(t, ctx, db, "v_dbqual",
			"create view v_dbqual as select "+db+".nation.n_nationkey, "+db+".nation.n_name, "+db+".nation.n_regionkey from "+db+".nation where "+db+".nation.n_regionkey > 0",
			910903, []string{"n_nationkey", "n_name", "n_regionkey"})
		registerMockUpdatableView(t, ctx, db, "v_sub_nested_self",
			"create view v_sub_nested_self as select n_nationkey from nation where n_nationkey in (with c as (select n_nationkey from v_simple) select n_nationkey from c join region on c.n_nationkey = region.r_regionkey group by n_nationkey having count(*) > 0 union select n_nationkey from (select n_nationkey from nation) d)",
			910904, []string{"n_nationkey"})
		for _, q := range []string{
			"update v_dbqual set n_name = 'dq' where n_regionkey in (with rcte as (select r_regionkey from region) select r.r_regionkey from rcte join region r on rcte.r_regionkey = r.r_regionkey where r.r_regionkey = v_dbqual.n_regionkey group by r.r_regionkey having count(*) >= 1 order by r.r_regionkey)",
			"update v_dbqual set n_name = 'dq2' where (n_regionkey > 0) is unknown or n_regionkey in (select r_regionkey from (select r_regionkey from region) dt)",
			"delete from v_dbqual where n_nationkey = 1",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
		}
		_, err := buildMockPlanForSQL(t, ctx, "delete from v_sub_nested_self", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_UPDATABLE_TABLE)

		// Default-values INSERT on nullable-only table with PK default.
		defTbl := &plan.TableDef{
			DbName: db, Name: "t_all_def", TblId: 910910, TableType: catalog.SystemOrdinaryRel,
			Cols: []*plan.ColDef{
				{ColId: 0, Name: "a", Typ: plan.Type{Id: int32(types.T_int32), Width: 32}, Primary: true, Default: &plan.Default{NullAbility: true, Expr: &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I32Val{I32Val: 1}}}}}},
				{ColId: 1, Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
			Name2ColIndex: map[string]int32{"a": 0, catalog.Row_ID: 1},
		}
		ctx.tables["t_all_def"] = defTbl
		ctx.objects["t_all_def"] = &plan.ObjectRef{Obj: int64(defTbl.TblId), SchemaName: db, ObjName: "t_all_def"}
		registerMockUpdatableView(t, ctx, db, "v_all_def", "create view v_all_def as select a from t_all_def", 910911, []string{"a"})
		pDef, err := buildMockPlanForSQL(t, ctx, "insert into v_all_def values ()", false)
		require.NoError(t, err)
		require.NotNil(t, pDef.GetQuery())

		// System-DB view, external base table view, bad view JSON, bad qualifier -> rejection / ErrBadView.
		extTbl := DeepCopyTableDef(defTbl, true)
		extTbl.Name = "t_ext_base"
		extTbl.TblId = 910912
		extTbl.TableType = catalog.SystemExternalRel
		ctx.tables["t_ext_base"] = extTbl
		ctx.objects["t_ext_base"] = &plan.ObjectRef{Obj: int64(extTbl.TblId), SchemaName: db, ObjName: "t_ext_base"}
		registerMockUpdatableView(t, ctx, db, "v_ext", "create view v_ext as select a from t_ext_base", 910913, []string{"a"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_ext", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_UPDATABLE_TABLE)

		registerMockUpdatableView(t, ctx, db, "v_bad_qual", "create view v_bad_qual as select other_db.nation.n_nationkey from nation", 910914, []string{"n_nationkey"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_bad_qual", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)

		registerMockUpdatableView(t, ctx, db, "v_bad_col", "create view v_bad_col as select no_such_col from nation", 910915, []string{"no_such_col"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_bad_col", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)

		registerMockUpdatableView(t, ctx, db, "v_bad_collist", "create view v_bad_collist (c1, c2) as select n_nationkey from nation", 910916, []string{"c1", "c2"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_bad_collist", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)

		badDef := DeepCopyTableDef(ctx.tables["v_simple"], true)
		badDef.Name = "v_bad_json"
		badDef.TblId = 910917
		badDef.ViewSql = &plan.ViewDef{View: "{not-json"}
		ctx.tables["v_bad_json"] = badDef
		ctx.objects["v_bad_json"] = &plan.ObjectRef{Obj: int64(badDef.TblId), SchemaName: db, ObjName: "v_bad_json"}
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_bad_json", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)

		// Stored JSON containing a non-view statement -> ErrBadView.
		registerMockUpdatableView(t, ctx, db, "v_nonview_stmt", "select 1", 910918, []string{"a"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_nonview_stmt", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)

		// Non-boolean CHECK OPTION predicates (scalar & subquery) cast to bool cleanly.
		registerMockUpdatableView(t, ctx, db, "v_int_chk",
			"create view v_int_chk as select n_nationkey, n_name, n_regionkey from nation where n_regionkey with check option",
			910919, []string{"n_nationkey", "n_name", "n_regionkey"})
		registerMockUpdatableView(t, ctx, db, "v_int_sub_chk",
			"create view v_int_sub_chk as select n_nationkey, n_name, n_regionkey from nation where (select max(r_regionkey) from region) with check option",
			910920, []string{"n_nationkey", "n_name", "n_regionkey"})
		for _, q := range []string{
			"insert into v_int_chk (n_nationkey, n_name, n_regionkey) values (1, 'a', 1)",
			"insert into v_int_sub_chk (n_nationkey, n_name, n_regionkey) values (1, 'a', 1)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.GreaterOrEqual(t, countViewCheckAsserts(p.GetQuery()), 1, q)
		}

		// Legacy INSERT (SystemClusterRel triggers legacy buildInsertWithViewCtx + inputTag==0 subquery check)
		// and legacy multi-table DELETE (buildDeleteWithViewCtx).
		clusterBase := DeepCopyTableDef(repBase, true)
		clusterBase.Name = "nation_cluster"
		clusterBase.TblId = 910921
		clusterBase.TableType = catalog.SystemClusterRel
		ctx.tables["nation_cluster"] = clusterBase
		ctx.objects["nation_cluster"] = &plan.ObjectRef{Obj: int64(clusterBase.TblId), SchemaName: db, ObjName: "nation_cluster"}
		registerMockUpdatableView(t, ctx, db, "v_cluster_sub",
			"create view v_cluster_sub as select n_nationkey, n_name, n_regionkey from nation_cluster where n_regionkey in (select r_regionkey from region) with check option",
			910922, []string{"n_nationkey", "n_name", "n_regionkey"})
		for _, q := range []string{
			"insert into v_cluster_sub (n_nationkey, n_name, n_regionkey) values (1, 'a', 1)",
			"delete v_simple, region from v_simple join region on v_simple.n_regionkey = region.r_regionkey",
			"with c as (select r_regionkey from region) update v_simple set n_name = 'cte' where n_regionkey in (select r_regionkey from c order by r_regionkey)",
			"with c as (select r_regionkey from region) delete from v_simple where n_regionkey in (select r_regionkey from c order by r_regionkey)",
			"update (v_simple) set n_name = 'paren' where n_nationkey = 1",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
		}

		// Hidden base-column collision with another joined table & unqualified non-view column in UPDATE.
		otherWithHidden := &plan.TableDef{
			DbName: db, Name: "t_other_hid", TblId: 910923, TableType: catalog.SystemOrdinaryRel,
			Cols: []*plan.ColDef{
				{ColId: 0, Name: "oid", Typ: plan.Type{Id: int32(types.T_int32), Width: 32}, Primary: true, Default: &plan.Default{NullAbility: false}},
				{ColId: 1, Name: "n_comment", Typ: plan.Type{Id: int32(types.T_varchar), Width: 64}, Default: &plan.Default{NullAbility: true}},
				{ColId: 2, Name: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}},
			},
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: "oid", Names: []string{"oid"}},
			Name2ColIndex: map[string]int32{"oid": 0, "n_comment": 1, catalog.Row_ID: 2},
		}
		ctx.tables["t_other_hid"] = otherWithHidden
		ctx.objects["t_other_hid"] = &plan.ObjectRef{Obj: int64(otherWithHidden.TblId), SchemaName: db, ObjName: "t_other_hid"}
		for _, q := range []string{
			"update v_simple as v join t_other_hid as o on v.n_nationkey = o.oid set v.n_name = n_comment",
			"update v_simple as v join region as r on v.n_regionkey = r.r_regionkey set n_name = r_name",
			"update v_simple set n_name = _binary 'b' where n_nationkey = 1",
			"update v_simple set n_name = 'ok' where n_name = (select group_concat(r_name order by r_regionkey) from region)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
		}

		// Extra error paths: wrong DB in ODKU LHS, wrong DB in UPDATE/subquery, bad qualifier on star, ambiguous col.
		_, err = buildMockPlanForSQL(t, ctx, "insert into v_simple (n_nationkey, n_name, n_regionkey) values (1, 'a', 1) on duplicate key update other_db.v_simple.n_name = 'x'", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "update v_simple as v1 join v_simple as v2 on v1.n_nationkey = v2.n_nationkey set n_name = 'ambig'", false)
		require.Error(t, err)
		registerMockUpdatableView(t, ctx, db, "v_bad_qstar", "create view v_bad_qstar as select wrong_alias.* from nation as n", 910924, []string{"n_nationkey"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_bad_qstar", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)

		// Parenthesized SELECT/FROM in view definition, read-only joined view in multi-table UPDATE/DELETE,
		// explicit db.view INSERT/REPLACE, and system-DB / empty / unparseable stored views.
		registerMockUpdatableView(t, ctx, db, "v_paren_def",
			"create view v_paren_def as (select n_nationkey, n_name, n_regionkey from (nation) where n_regionkey > 0)",
			910925, []string{"n_nationkey", "n_name", "n_regionkey"})
		for _, q := range []string{
			"insert into " + db + ".v_paren_def (n_nationkey, n_name, n_regionkey) values (1, 'p', 1)",
			"replace into " + db + ".v_paren_def (n_nationkey, n_name, n_regionkey) values (1, 'p', 1)",
			"update v_simple as v join region as r on v.n_regionkey = r.r_regionkey set r.r_name = 'ro_view'",
			"delete region from v_simple join region on v_simple.n_regionkey = region.r_regionkey",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
		}

		emptyViewDef := DeepCopyTableDef(ctx.tables["v_simple"], true)
		emptyViewDef.Name = "v_empty_sql"
		emptyViewDef.TblId = 910926
		emptyViewDef.ViewSql = &plan.ViewDef{View: ""}
		ctx.tables["v_empty_sql"] = emptyViewDef
		ctx.objects["v_empty_sql"] = &plan.ObjectRef{Obj: int64(emptyViewDef.TblId), SchemaName: db, ObjName: "v_empty_sql"}
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_empty_sql", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)

		registerMockUpdatableView(t, ctx, db, "v_bad_syntax", "create view v_bad_syntax as select from", 910927, []string{"a"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_bad_syntax", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)

		registerMockUpdatableView(t, ctx, "system", "v_sys_mock", "create view v_sys_mock as select n_nationkey from nation", 910928, []string{"n_nationkey"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from system.v_sys_mock", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_UPDATABLE_TABLE)
		_, err = buildMockPlanForSQL(t, ctx, "insert into system.v_sys_mock (n_nationkey) values (1)", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)

		// Combined table CHECK constraint + view WITH CHECK OPTION (INSERT & repeated UPDATE IGNORE),
		// SELECT through ALTER VIEW stored definition, stored column-name mismatch, and subquery ORDER BY self-ref.
		chkTbl := DeepCopyTableDef(repBase, true)
		chkTbl.Name = "nation_chk"
		chkTbl.TblId = 910929
		rkPos := chkTbl.Name2ColIndex["n_regionkey"]
		chkExpr, err := BindFuncExprImplByPlanExpr(
			t.Context(),
			">=",
			[]*plan.Expr{
				{Typ: chkTbl.Cols[rkPos].Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: rkPos}}},
				MakePlan2Int64ConstExprWithType(0),
			},
		)
		require.NoError(t, err)
		chkTbl.Checks = []*plan.CheckDef{{Name: "chk_rk", Check: chkExpr, OriginSql: "n_regionkey >= 0"}}
		ctx.tables["nation_chk"] = chkTbl
		ctx.objects["nation_chk"] = &plan.ObjectRef{Obj: int64(chkTbl.TblId), SchemaName: db, ObjName: "nation_chk"}
		registerMockUpdatableView(t, ctx, db, "v_both_chk",
			"create view v_both_chk as select n_nationkey, n_name, n_regionkey from nation_chk where n_regionkey < 100 with check option",
			910930, []string{"n_nationkey", "n_name", "n_regionkey"})
		for _, q := range []string{
			"insert into v_both_chk (n_nationkey, n_name, n_regionkey) values (1, 'c', 5)",
			"update ignore v_both_chk as v1 join v_both_chk as v2 on v1.n_nationkey = v2.n_nationkey set v1.n_name = 'c1', v2.n_regionkey = 6",
			"select * from v_alter_stored",
			"delete v_simple from (v_simple join region on n_regionkey = r_regionkey)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
		}
		_, err = buildMockPlanForSQL(t, ctx, "update v_simple set n_name = 'x' where exists (select 1 from region r where r.r_regionkey = 1 and other_db.v_simple.n_nationkey = 1)", false)
		require.Error(t, err)

		registerMockUpdatableView(t, ctx, db, "v_col_mismatch", "create view v_col_mismatch as select n_nationkey from nation", 910931, []string{"wrong_col_name"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_col_mismatch", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)

		registerMockUpdatableView(t, ctx, db, "v_sub_orderby_self",
			"create view v_sub_orderby_self as select n_nationkey from nation where n_nationkey in (select n_nationkey from nation order by n_nationkey)",
			910932, []string{"n_nationkey"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_sub_orderby_self", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_UPDATABLE_TABLE)
	})
}

func TestUpdatableViewPlannerRejections(t *testing.T) {
	opt := NewMockOptimizer(false)
	ctx := opt.CurrentContext().(*MockCompilerContext)
	db := ctx.DefaultDatabase()

	nonUpdatableCases := []struct {
		name string
		ddl  string
		cols []string
	}{
		{"v_distinct", "create view v_distinct as select distinct n_regionkey from nation", []string{"n_regionkey"}},
		{"v_groupby", "create view v_groupby as select n_regionkey from nation group by n_regionkey", []string{"n_regionkey"}},
		{"v_having", "create view v_having as select n_regionkey from nation group by n_regionkey having count(*) > 1", []string{"n_regionkey"}},
		{"v_union", "create view v_union as select n_nationkey from nation union select n_nationkey from nation", []string{"n_nationkey"}},
		{"v_limit", "create view v_limit as select n_nationkey from nation limit 5", []string{"n_nationkey"}},
		{"v_window", "create view v_window as select n_nationkey, row_number() over (order by n_nationkey) as rn from nation", []string{"n_nationkey", "rn"}},
		{"v_agg", "create view v_agg as select count(*) as cnt from nation", []string{"cnt"}},
		{"v_derived", "create view v_derived as select n_nationkey from (select n_nationkey from nation) dt", []string{"n_nationkey"}},
		{"v_cte", "create view v_cte as with c as (select n_nationkey from nation) select n_nationkey from c", []string{"n_nationkey"}},
		{"v_temptable", "create algorithm = temptable view v_temptable as select n_nationkey from nation", []string{"n_nationkey"}},
		{"v_join", "create view v_join as select n.n_nationkey, r.r_regionkey from nation n join region r on n.n_regionkey = r.r_regionkey", []string{"n_nationkey", "r_regionkey"}},
		{"v_nofrom", "create view v_nofrom as select 1 as a", []string{"a"}},
		{"v_dual", "create view v_dual as select 1 as a from dual", []string{"a"}},
		{"v_subq_select", "create view v_subq_select as select n_nationkey, (select count(*) from region) as rc from nation", []string{"n_nationkey", "rc"}},
		{"v_subq_where_self", "create view v_subq_where_self as select n_nationkey from nation where n_nationkey in (select n_nationkey from nation)", []string{"n_nationkey"}},
		{"v_snapshot", "create view v_snapshot as select n_nationkey from nation {snapshot = 'sp1'}", []string{"n_nationkey"}},
	}

	for i, tc := range nonUpdatableCases {
		registerMockUpdatableView(t, ctx, db, tc.name, tc.ddl, uint64(920000+i), tc.cols)
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildMockPlanForSQL(t, ctx, "insert into "+tc.name+" ("+tc.cols[0]+") values (1)", false)
			assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)
			_, err = buildMockPlanForSQL(t, ctx, "replace into "+tc.name+" ("+tc.cols[0]+") values (1)", false)
			assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)
			_, err = buildMockPlanForSQL(t, ctx, "update "+tc.name+" set "+tc.cols[0]+" = 1", false)
			assertMoMySQLErrorCode(t, err, moerr.ER_NON_UPDATABLE_TABLE)
			_, err = buildMockPlanForSQL(t, ctx, "delete from "+tc.name, false)
			assertMoMySQLErrorCode(t, err, moerr.ER_NON_UPDATABLE_TABLE)
		})
	}

	t.Run("cycle, missing base table, and schema mismatch return ErrBadView", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "v_cyc_a", "create view v_cyc_a as select a from v_cyc_b", 921001, []string{"a"})
		registerMockUpdatableView(t, ctx, db, "v_cyc_b", "create view v_cyc_b as select a from v_cyc_a", 921002, []string{"a"})
		_, err := buildMockPlanForSQL(t, ctx, "delete from v_cyc_a", false)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)

		registerMockUpdatableView(t, ctx, db, "v_missing_base", "create view v_missing_base as select a from dropped_tbl_999", 921003, []string{"a"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_missing_base", false)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)

		// Stored view schema has frozen subset [n_nationkey, n_name] while nation has 4 cols:
		// additive columns must preserve the valid frozen projection, whereas a genuinely missing
		// original column must still return ErrBadView.
		registerMockUpdatableView(t, ctx, db, "v_frozen_star", "create view v_frozen_star as select * from nation", 921004, []string{"n_nationkey", "n_name"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_frozen_star", false)
		require.NoError(t, err)

		registerMockUpdatableView(t, ctx, db, "v_missing_orig_star", "create view v_missing_orig_star as select * from nation", 921005, []string{"n_nationkey", "dropped_col"})
		_, err = buildMockPlanForSQL(t, ctx, "delete from v_missing_orig_star", false)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)
	})

	t.Run("CreateView and AlterView format round-trip CHECK OPTION", func(t *testing.T) {
		for _, tc := range []struct {
			in, want string
		}{
			{"create view v1 as select n_nationkey from nation with check option", "with cascaded check option"},
			{"create view v1 as select n_nationkey from nation with local check option", "with local check option"},
			{"alter view v1 as select n_nationkey from nation with check option", "with cascaded check option"},
			{"alter view v1 as select n_nationkey from nation with local check option", "with local check option"},
		} {
			st, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, tc.in, 1)
			require.NoError(t, err, tc.in)
			formatted := strings.ToLower(tree.String(st, dialect.MYSQL))
			st.Free()
			require.Contains(t, formatted, tc.want)
			// Re-parsing formatted output must succeed cleanly.
			st2, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, formatted, 1)
			require.NoError(t, err, formatted)
			st2.Free()
		}
	})
}

func TestUpdatableViewR2Regressions(t *testing.T) {
	opt := NewMockOptimizer(false)
	ctx := opt.CurrentContext().(*MockCompilerContext)
	db := ctx.DefaultDatabase()

	// Helper to register a table with custom columns in the mock catalog.
	registerTable := func(name string, id uint64, cols []*plan.ColDef) *plan.TableDef {
		td := &plan.TableDef{
			TblId:         id,
			Name:          name,
			DbName:        db,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: make(map[string]int32, len(cols)),
			Pkey:          &plan.PrimaryKeyDef{PkeyColName: cols[0].Name, Names: []string{cols[0].Name}},
		}
		for i, c := range cols {
			td.Name2ColIndex[c.Name] = int32(i)
		}
		ctx.tables[name] = td
		ctx.objects[name] = &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		return td
	}

	intCol := func(name string, notNull bool, hasDefault bool) *plan.ColDef {
		var defExpr *plan.Expr
		if hasDefault {
			defExpr = MakePlan2Int64ConstExprWithType(1)
		}
		return &plan.ColDef{
			Name:    name,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: notNull},
			Default: &plan.Default{NullAbility: !notNull, Expr: defExpr},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Typ:    plan.Type{Id: int32(types.T_Rowid), NotNullable: true},
		Hidden: true,
	}

	registerTable("r2_t", 930001, []*plan.ColDef{
		intCol("id", true, false),
		intCol("x", false, false),
		intCol("y", false, false),
		intCol("secret", false, false),
		rowIDCol,
	})
	registerTable("r2_allowed", 930002, []*plan.ColDef{
		intCol("id", true, false),
		rowIDCol,
	})
	registerTable("r2_b", 930003, []*plan.ColDef{
		intCol("id", true, false),
		intCol("y", false, false),
		rowIDCol,
	})
	registerTable("r2_u", 930004, []*plan.ColDef{
		intCol("vid", true, false),
		intCol("secret", false, false),
		rowIDCol,
	})
	registerTable("r2_strict", 930005, []*plan.ColDef{
		intCol("id", true, false),
		intCol("req", true, false),
		intCol("opt", false, true),
		rowIDCol,
	})
	registerTable("r2_ts", 930006, []*plan.ColDef{
		intCol("id", true, false),
		{
			Name:    "ts",
			Typ:     plan.Type{Id: int32(types.T_timestamp), Scale: 3},
			Default: &plan.Default{NullAbility: true},
		},
		intCol("x", false, false),
		rowIDCol,
	})

	t.Run("F1 correlated view predicate preserves outer binding across scan and check", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "r2_v_corr",
			"create view r2_v_corr as select r2_t.id, r2_t.x from r2_t where exists (select 1 from r2_allowed a where a.id = r2_t.id) with check option",
			930101, []string{"id", "x"})

		// UPDATE r2_v_corr AS a: even though outer alias is `a` (same as subquery alias `a`),
		// the JOIN condition for EXISTS must compare r2_t's tag with r2_allowed's tag (two distinct tags!).
		p, err := buildMockPlanForSQL(t, ctx, "update r2_v_corr as a set a.x = a.x + 1", false)
		require.NoError(t, err)
		foundCorrelatedEq := false
		for _, n := range p.GetQuery().GetNodes() {
			if n != nil && n.NodeType == plan.Node_JOIN {
				for _, cond := range n.OnList {
					if fn := cond.GetF(); fn != nil && len(fn.Args) == 2 {
						c0, c1 := fn.Args[0].GetCol(), fn.Args[1].GetCol()
						if c0 != nil && c1 != nil && c0.RelPos != c1.RelPos {
							foundCorrelatedEq = true
						}
					}
				}
			}
		}
		require.True(t, foundCorrelatedEq, "correlated view WHERE must join outer r2_t.id with inner r2_allowed.id (distinct RelPos)")

		// INSERT check option must also correlate outer offered id with r2_allowed.id.
		pIns, err := buildMockPlanForSQL(t, ctx, "insert into r2_v_corr values (3, 30)", false)
		require.NoError(t, err)
		foundInsCorr := false
		for _, n := range pIns.GetQuery().GetNodes() {
			if n != nil && n.NodeType == plan.Node_JOIN {
				for _, cond := range n.OnList {
					if fn := cond.GetF(); fn != nil && len(fn.Args) == 2 {
						c0, c1 := fn.Args[0].GetCol(), fn.Args[1].GetCol()
						if c0 != nil && c1 != nil && c0.RelPos != c1.RelPos {
							foundInsCorr = true
						}
					}
				}
			}
		}
		require.True(t, foundInsCorr, "correlated view CHECK OPTION must join outer row id with r2_allowed.id")
	})

	t.Run("F2A DELETE explicit schema mismatch rejected before rewrite", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "r2_v_del", "create view r2_v_del as select id from r2_t", 930102, []string{"id"})
		_, err := buildMockPlanForSQL(t, ctx, "delete other_db.r2_v_del from "+db+".r2_v_del", false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "does not match its source")

		p, err := buildMockPlanForSQL(t, ctx, "delete "+db+".r2_v_del from "+db+".r2_v_del", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())
	})

	t.Run("F2B and F2C repeated UPDATE role check isolation and occurrence authorization", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "r2_plain", "create view r2_plain as select id, x, y from r2_t", 930103, []string{"id", "x", "y"})
		registerMockUpdatableView(t, ctx, db, "r2_pos", "create view r2_pos as select id, x, y from r2_t where x > 0 with check option", 930104, []string{"id", "x", "y"})
		registerMockUpdatableView(t, ctx, db, "r2_subq_chk", "create view r2_subq_chk as select id, x, y from r2_t where id in (select id from r2_allowed) with check option", 930105, []string{"id", "x", "y"})

		// Role 0 (plain) has no check; role 1 (pos) has WITH CHECK OPTION -> must emit assert!
		p, err := buildMockPlanForSQL(t, ctx, "update r2_plain p join r2_pos q on p.id = q.id set p.y = 1, q.x = -1", false)
		require.NoError(t, err)
		require.Equal(t, 1, countViewCheckAsserts(p.GetQuery()), "second view role check option must not be dropped")

		// Repeated UPDATE with subquery CHECK OPTION on second role must plan cleanly with assert!
		pSub, err := buildMockPlanForSQL(t, ctx, "update r2_plain p join r2_subq_chk q on p.id = q.id set p.y = 1, q.x = 5", false)
		require.NoError(t, err)
		require.Equal(t, 1, countViewCheckAsserts(pSub.GetQuery()), "subquery check option on second repeated role must emit assert")

		// Direct table + view over same base table: direct scan AND consolidated writer must NOT inherit view OriginViews.
		pMix, err := buildMockPlanForSQL(t, ctx, "update r2_t dt join r2_plain vv on dt.id = vv.id set dt.y = 1, vv.x = 2", false)
		require.NoError(t, err)
		var directScans, viewScans, taggedWriters int
		for _, n := range pMix.GetQuery().GetNodes() {
			if n == nil {
				continue
			}
			if n.NodeType == plan.Node_TABLE_SCAN && n.TableDef != nil && n.TableDef.TblId == 930001 {
				if len(n.OriginViews) == 0 {
					directScans++
				} else {
					viewScans++
				}
			}
			if n.NodeType == plan.Node_INSERT || n.NodeType == plan.Node_DELETE || n.NodeType == plan.Node_MULTI_UPDATE {
				if len(n.OriginViews) > 0 {
					taggedWriters++
				}
			}
		}
		require.Equal(t, 1, directScans, "direct table scan must keep empty OriginViews")
		require.Equal(t, 1, viewScans, "view scan must carry view OriginViews")
		require.Equal(t, 0, taggedWriters, "consolidated writer shared with direct table must keep empty OriginViews")
	})

	t.Run("F3 DML RETURNING on view fails closed across INSERT UPDATE DELETE", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "r2_v_ret", "create view r2_v_ret as select id, x from r2_t", 930106, []string{"id", "x"})
		for _, q := range []string{
			"insert into r2_v_ret values (1, 10) returning *",
			"update r2_v_ret set x = 11 where id = 1 returning *",
			"update r2_v_ret set x = 11 where id = 1 returning secret",
			"delete from r2_v_ret where id = 1 returning *",
		} {
			_, err := buildMockPlanForSQL(t, ctx, q, false)
			require.Error(t, err, q)
			require.Contains(t, err.Error(), "DML RETURNING does not support", q)
		}
	})

	t.Run("F4 outer join predicate placement and USING NATURAL logical join columns", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "r2_v_pos", "create view r2_v_pos as select id, x from r2_t where x > 0", 930107, []string{"id", "x"})
		p, err := buildMockPlanForSQL(t, ctx, "update r2_b left join r2_v_pos on r2_b.id = r2_v_pos.id set r2_b.y = 1, r2_v_pos.x = 6", false)
		require.NoError(t, err)
		// Verify LEFT JOIN exists (not degraded to INNER JOIN by outer WHERE injection).
		hasLeftJoin := false
		for _, n := range p.GetQuery().GetNodes() {
			if n != nil && n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_LEFT {
				hasLeftJoin = true
				break
			}
		}
		require.True(t, hasLeftJoin, "LEFT JOIN must remain LEFT JOIN (view WHERE stays inside right child)")

		registerMockUpdatableView(t, ctx, db, "r2_v_alias", "create view r2_v_alias as select id as vid, x from r2_t", 930108, []string{"vid", "x"})
		pUsing, err := buildMockPlanForSQL(t, ctx, "update r2_v_alias join r2_u using (vid) set r2_v_alias.x = 7", false)
		require.NoError(t, err)
		require.NotNil(t, pUsing.GetQuery())
		_, err = buildMockPlanForSQL(t, ctx, "update r2_v_alias join r2_u using (secret) set r2_v_alias.x = 7", false)
		require.Error(t, err)
		pNat, err := buildMockPlanForSQL(t, ctx, "update r2_v_alias natural join r2_u set r2_v_alias.x = 9", false)
		require.NoError(t, err)
		require.NotNil(t, pNat.GetQuery())
	})

	t.Run("F5 ODKU subquery CHECK OPTION enables per-action ActionFinalColumn", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "r2_v_odku_sub",
			"create view r2_v_odku_sub as select id, x from r2_t where id in (select id from r2_allowed) with check option",
			930109, []string{"id", "x"})
		p, err := buildMockPlanForSQL(t, ctx, "insert into r2_v_odku_sub values (1, 1), (1, 2) on duplicate key update x = values(x)", false)
		require.NoError(t, err)
		foundActionFinal := false
		for _, n := range p.GetQuery().GetNodes() {
			if n != nil && n.NodeType == plan.Node_PRE_INSERT_UK && n.PreInsertUkCtx != nil && n.PreInsertUkCtx.OdkuActions != nil {
				act := n.PreInsertUkCtx.OdkuActions
				if act.ActionFinalColumn >= 0 && act.PhysicalChangedColumn != 0 {
					foundActionFinal = true
				}
			}
		}
		require.True(t, foundActionFinal, "ODKU with subquery view CHECK OPTION must emit intermediate rows via ActionFinalColumn")
	})

	t.Run("F6 persisted legacy ViewData epoch semantics preserved in DML filter and CHECK OPTION", func(t *testing.T) {
		legacyRaw := `{"stmt":"create view r2_v_legacy_ts as select id, ts, x from r2_ts where unix_timestamp(ts) = 1709164800 with check option","default_database":"` + db + `"}`
		vDef := &plan.TableDef{
			TblId:         930110,
			Name:          "r2_v_legacy_ts",
			DbName:        db,
			TableType:     catalog.SystemViewRel,
			ViewSql:       &plan.ViewDef{View: legacyRaw},
			Name2ColIndex: map[string]int32{"id": 0, "ts": 1, "x": 2},
			Cols: []*plan.ColDef{
				intCol("id", true, false),
				{Name: "ts", Typ: plan.Type{Id: int32(types.T_timestamp), Scale: 3}},
				intCol("x", false, false),
			},
		}
		ctx.tables["r2_v_legacy_ts"] = vDef
		ctx.objects["r2_v_legacy_ts"] = &plan.ObjectRef{Obj: int64(vDef.TblId), SchemaName: db, ObjName: "r2_v_legacy_ts"}

		p, err := buildMockPlanForSQL(t, ctx, "update r2_v_legacy_ts set x = 1", false)
		require.NoError(t, err)
		// Walk expressions to verify unix_timestamp(ts) bound with legacy T_int64 (NOT fresh T_decimal128).
		var foundUnixTsType types.T
		var walkExpr func(e *plan.Expr)
		walkExpr = func(e *plan.Expr) {
			if e == nil {
				return
			}
			if fn := e.GetF(); fn != nil {
				if fn.Func != nil && strings.EqualFold(fn.Func.ObjName, "unix_timestamp") {
					foundUnixTsType = types.T(e.Typ.Id)
				}
				for _, arg := range fn.Args {
					walkExpr(arg)
				}
			}
		}
		for _, n := range p.GetQuery().GetNodes() {
			if n == nil {
				continue
			}
			for _, f := range n.FilterList {
				walkExpr(f)
			}
		}
		require.Equal(t, types.T_int64, foundUnixTsType, "legacy view without fresh_epoch_semantics must bind unix_timestamp(timestamp(3)) as INT64")
	})

	t.Run("F7 DDL WITH CHECK OPTION rejects non-updatable views with 1368", func(t *testing.T) {
		for _, ddl := range []string{
			"create view r2_chk_dist as select distinct id from r2_t with check option",
			"create view r2_chk_grp as (select id from r2_t group by id) with local check option",
			"create view r2_chk_hav as select id from r2_t group by id having count(*) > 0 with local check option",
			"create algorithm = temptable view r2_chk_tmp as select id from r2_t with check option",
			"create view r2_chk_expr as select id + 1 as k from r2_t with check option",
			"alter view r2_plain as select distinct id from r2_t with local check option",
		} {
			_, err := buildMockPlanForSQL(t, ctx, ddl, false)
			assertMoMySQLErrorCode(t, err, moerr.ER_VIEW_NONUPD_CHECK)
		}
	})

	t.Run("F8 ALGORITHM round-trip Format and ALTER VIEW", func(t *testing.T) {
		for _, tc := range []struct {
			in      string
			wantAlg string
			wantChk string
		}{
			{"create algorithm = temptable view v1 as select id from r2_t with local check option", "algorithm = temptable", "with local check option"},
			{"create or replace algorithm = merge view v1 as select id from r2_t with check option", "algorithm = merge", "with cascaded check option"},
			{"alter algorithm = temptable view `v1` as select `id` from `r2_t` with local check option", "algorithm = temptable", "with local check option"},
		} {
			st, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, tc.in, 1)
			require.NoError(t, err, tc.in)
			formatted := strings.ToLower(tree.String(st, dialect.MYSQL))
			st.Free()
			require.Contains(t, formatted, tc.wantAlg, tc.in)
			require.Contains(t, formatted, tc.wantChk, tc.in)
			// Re-parse formatted SQL and verify second Format matches identically.
			st2, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, formatted, 1)
			require.NoError(t, err, formatted)
			formatted2 := strings.ToLower(tree.String(st2, dialect.MYSQL))
			st2.Free()
			require.Equal(t, formatted, formatted2)
		}
	})

	t.Run("F9 omitted required base column fails INSERT and REPLACE with 1471", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "r2_v_omit_req", "create view r2_v_omit_req as select id, opt from r2_strict", 930111, []string{"id", "opt"})
		_, err := buildMockPlanForSQL(t, ctx, "insert into r2_v_omit_req values (1, 2)", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)
		_, err = buildMockPlanForSQL(t, ctx, "replace into r2_v_omit_req values (1, 2)", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)

		registerMockUpdatableView(t, ctx, db, "r2_v_with_req", "create view r2_v_with_req as select id, req, opt from r2_strict", 930112, []string{"id", "req", "opt"})
		p, err := buildMockPlanForSQL(t, ctx, "insert into r2_v_with_req values (1, 10, 2)", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())
	})

	t.Run("F10 ordinary SQL cannot invoke internal view_check_failed assert", func(t *testing.T) {
		for _, q := range []string{
			"select assert(false, 'not_a_view', 'view_check_failed')",
			"select assert(false, 'db1\x00v1', 'view_check_failed')",
			"select assert(false, 'db1\x00v1', concat('view_check_', 'failed'))",
		} {
			_, err := buildMockPlanForSQL(t, ctx, q, false)
			require.Error(t, err, q)
			if moerr.IsMoErrCode(err, moerr.ErrViewCheckFailed) {
				t.Fatalf("unexpected 1369 from ordinary SQL %s: %v", q, err)
			}
		}
		// Public 2-arg assert remains callable.
		p, err := buildMockPlanForSQL(t, ctx, "select assert(true, 'ok')", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())
	})

	t.Run("temporary base shadow and outer DML snapshot ref rejected", func(t *testing.T) {
		tmpTbl := registerTable("r2_tmp", 930099, []*plan.ColDef{intCol("id", true, false), rowIDCol})
		tmpTbl.IsTemporary = true
		tmpTbl.TableType = catalog.SystemTemporaryTable
		registerMockUpdatableView(t, ctx, db, "r2_v_tmp", "create view r2_v_tmp as select id from r2_tmp", 930113, []string{"id"})
		_, err := buildMockPlanForSQL(t, ctx, "delete from r2_v_tmp", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_UPDATABLE_TABLE)
		_, err = buildMockPlanForSQL(t, ctx, "insert into r2_v_tmp values (1)", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)
	})

	t.Run("F3 validateReturningTarget directly rejects view TableDef", func(t *testing.T) {
		qb := NewQueryBuilder(plan.Query_UPDATE, ctx, false, true)
		err := validateReturningTarget(qb, &plan.TableDef{Name: "r2_plain", TableType: catalog.SystemViewRel}, &plan.ObjectRef{SchemaName: db, ObjName: "r2_plain"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "view")
	})

	t.Run("F4 USING and NATURAL outer/right/full/paren join matrix", func(t *testing.T) {
		for _, q := range []string{
			"update r2_v_alias right join r2_u using (vid) set r2_v_alias.x = 1",
			"update r2_v_alias full join r2_u using (vid) set r2_v_alias.x = 1",
			"update (r2_v_alias) join r2_u using (vid) set r2_v_alias.x = 1",
			"update r2_v_alias natural left join r2_u set r2_v_alias.x = 1",
			"update r2_v_alias natural right join r2_u set r2_v_alias.x = 1",
			"update r2_v_alias natural full join r2_u set r2_v_alias.x = 1",
			"update r2_v_alias natural join r2_allowed set r2_v_alias.x = 1",
			"delete r2_v_alias from r2_v_alias left join r2_u using (vid) where vid > 0",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
		}
		// Known-schema derived table with USING / NATURAL on an updatable view rewrites cleanly;
		// unknown-schema derived source (VALUES without column list) fails closed.
		p, err := buildMockPlanForSQL(t, ctx, "update r2_v_alias join (select vid from r2_u) d using (vid) set r2_v_alias.x = 1", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())
		p, err = buildMockPlanForSQL(t, ctx, "update r2_v_alias natural join (select vid from r2_u) d set r2_v_alias.x = 1", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())
		_, err = buildMockPlanForSQL(t, ctx, "update r2_v_alias join (values row(1)) d using (vid) set r2_v_alias.x = 1", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "update r2_v_alias natural join (values row(1)) d set r2_v_alias.x = 1", false)
		require.Error(t, err)
	})

	t.Run("F6 legacy mode-sensitive derived columns rejected on DML", func(t *testing.T) {
		legacyRaw, err := json.Marshal(ViewData{
			Stmt:            "create view r2_v_leg_expr as select id, unix_timestamp(ts) as ut, cast(x as signed) as cx, x from r2_ts",
			DefaultDatabase: db,
			SecurityType:    "DEFINER",
		})
		require.NoError(t, err)
		vLegDef := &plan.TableDef{
			TblId:     930115,
			DbName:    db,
			Name:      "r2_v_leg_expr",
			TableType: catalog.SystemViewRel,
			ViewSql:   &plan.ViewDef{View: string(legacyRaw)},
			Cols: []*plan.ColDef{
				intCol("id", false, false),
				intCol("ut", false, false),
				intCol("cx", false, false),
				intCol("x", false, false),
			},
			Name2ColIndex: map[string]int32{"id": 0, "ut": 1, "cx": 2, "x": 3},
		}
		ctx.tables["r2_v_leg_expr"] = vLegDef
		ctx.objects["r2_v_leg_expr"] = &plan.ObjectRef{Obj: int64(vLegDef.TblId), SchemaName: db, ObjName: "r2_v_leg_expr"}
		_, err = buildMockPlanForSQL(t, ctx, "update r2_v_leg_expr set x = 1 where ut > 0", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "update r2_v_leg_expr set x = 1 where cx > 0", false)
		require.Error(t, err)
		// Updating base column without referencing the legacy derived columns succeeds.
		p, err := buildMockPlanForSQL(t, ctx, "update r2_v_leg_expr set x = 1 where id = 1", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())
	})

	t.Run("F7 DDL WITH CHECK OPTION full non-updatable matrix", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "r2_nonupd_dist", "create view r2_nonupd_dist as select distinct id from r2_t", 930116, []string{"id"})
		for _, ddl := range []string{
			"create view r2_c_union as select id from r2_t union select id from r2_t with check option",
			"create view r2_c_limit as select id from r2_t limit 5 with check option",
			"create view r2_c_join as select a.id from r2_t a join r2_u b on a.id = b.vid with check option",
			"create view r2_c_nofrom as select 1 as a with check option",
			"create view r2_c_derived as select id from (select id from r2_t) d with check option",
			"create view r2_c_cte as with c as (select id from r2_t) select id from c with check option",
			"create view r2_c_win as select id, row_number() over (order by id) as rn from r2_t with check option",
			"create view r2_c_agg as select count(id) as c from r2_t with check option",
			"create view r2_c_selsub as select id, (select max(vid) from r2_u) as m from r2_t with check option",
			"create view r2_c_selfsub as select id from r2_t where id in (select id from r2_t) with check option",
			"create view r2_c_nested_bad as select id from r2_nonupd_dist with check option",
		} {
			_, err := buildMockPlanForSQL(t, ctx, ddl, false)
			assertMoMySQLErrorCode(t, err, moerr.ER_VIEW_NONUPD_CHECK)
		}
	})

	t.Run("F1 complex AST expressions and CTE/UNION/JOIN subqueries in view DML", func(t *testing.T) {
		for _, q := range []string{
			"update r2_plain set x = case when x between 1 and 10 then -x when x is null then 0 else cast(x as signed) end where not (x in (99, 100)) and (x > 0 or x <= 0) and exists (with c as (select id from r2_allowed union select vid as id from r2_u) select c.id from c join r2_allowed a on c.id = a.id where c.id = r2_plain.id group by c.id having count(*) > 0 order by c.id limit 1 offset 0)",
			"update r2_plain set x = 1 where exists (select id from (select id from r2_allowed) sub where sub.id = r2_plain.id)",
			"delete from r2_plain where id between 1 and 5 and x is not null and cast(id as char) like '1%' escape '!'",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
		}
	})
}

func exprHasDistinctRelPosEquality(e *plan.Expr) bool {
	if e == nil {
		return false
	}
	f := e.GetF()
	if f == nil {
		return false
	}
	if f.Func != nil && f.Func.ObjName == "=" && len(f.Args) == 2 {
		leftTags := make(map[int32]struct{})
		rightTags := make(map[int32]struct{})
		var collect func(ex *plan.Expr, dst map[int32]struct{})
		collect = func(ex *plan.Expr, dst map[int32]struct{}) {
			if ex == nil {
				return
			}
			if c := ex.GetCol(); c != nil {
				dst[c.RelPos] = struct{}{}
				return
			}
			if corr := ex.GetCorr(); corr != nil {
				dst[-1000-corr.RelPos] = struct{}{}
				return
			}
			if fn := ex.GetF(); fn != nil {
				for _, a := range fn.Args {
					collect(a, dst)
				}
			}
		}
		collect(f.Args[0], leftTags)
		collect(f.Args[1], rightTags)
		for lt := range leftTags {
			for rt := range rightTags {
				if lt != rt {
					return true
				}
			}
		}
	}
	for _, a := range f.Args {
		if exprHasDistinctRelPosEquality(a) {
			return true
		}
	}
	return false
}

func queryHasCrossRelationJoinEquality(qry *plan.Query) bool {
	if qry == nil {
		return false
	}
	for _, n := range qry.Nodes {
		if n == nil || n.NodeType != plan.Node_JOIN {
			continue
		}
		for _, on := range n.OnList {
			if exprHasDistinctRelPosEquality(on) {
				return true
			}
		}
	}
	return false
}

func TestUpdatableViewR3Regressions(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk, nullable bool) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Primary: pk,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: !nullable},
			Default: &plan.Default{NullAbility: nullable},
		}
	}
	tsCol := func(name string) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Typ:     plan.Type{Id: int32(types.T_timestamp), Width: 3, Scale: 3, NotNullable: false},
			Default: &plan.Default{NullAbility: true},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:    catalog.Row_ID,
		Hidden:  true,
		Typ:     plan.Type{Id: int32(types.T_Rowid), NotNullable: true},
		Default: &plan.Default{NullAbility: false},
	}

	registerTable := func(name string, id uint64, cols []*plan.ColDef) *plan.TableDef {
		name2Idx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, c := range cols {
			name2Idx[c.Name] = int32(i)
			if c.Primary {
				pkNames = append(pkNames, c.Name)
			}
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: name2Idx,
		}
		if len(pkNames) > 0 {
			td.Pkey = &plan.PrimaryKeyDef{Names: pkNames, PkeyColName: pkNames[0]}
		}
		ctx.tables[name] = td
		ctx.objects[name] = &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		return td
	}

	registerViewWithMode := func(name, ddl string, id uint64, cols []string, vd ViewData) {
		vd.Stmt = ddl
		vd.DefaultDatabase = db
		if vd.SecurityType == "" {
			vd.SecurityType = "DEFINER"
		}
		raw, err := json.Marshal(vd)
		require.NoError(t, err)
		colDefs := make([]*plan.ColDef, len(cols))
		name2Idx := make(map[string]int32, len(cols))
		for i, c := range cols {
			colDefs[i] = intCol(c, false, true)
			name2Idx[c] = int32(i)
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemViewRel,
			ViewSql:       &plan.ViewDef{View: string(raw)},
			Cols:          colDefs,
			Name2ColIndex: name2Idx,
		}
		ctx.tables[name] = td
		ctx.objects[name] = &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
	}

	registerTable("r3_scope_t", 940001, []*plan.ColDef{intCol("id", true, false), intCol("x", false, true), rowIDCol})
	registerTable("r3_scope_allowed", 940002, []*plan.ColDef{intCol("id", true, false), rowIDCol})
	registerTable("r3_j_t", 940003, []*plan.ColDef{intCol("id", true, false), intCol("x", false, true), rowIDCol})
	registerTable("r3_j_u", 940004, []*plan.ColDef{intCol("id", true, false), rowIDCol})
	registerTable("r3_j_w", 940005, []*plan.ColDef{intCol("id", true, false), rowIDCol})
	registerTable("r3_j_w2", 940006, []*plan.ColDef{intCol("id", true, false), rowIDCol})
	registerTable("r3_j_z", 940007, []*plan.ColDef{intCol("k", true, false), rowIDCol})
	registerTable("r3_ts", 940008, []*plan.ColDef{intCol("id", true, false), tsCol("ts"), intCol("x", false, true), rowIDCol})

	t.Run("R2-F1a derived wildcard and unspoofable ViewBaseRow correlation", func(t *testing.T) {
		// Derived SELECT * in view WHERE + WITH CHECK OPTION must preserve local id vs outer t.id correlation.
		registerMockUpdatableView(t, ctx, db, "r3_scope_v",
			"create view r3_scope_v as select t.id, t.x from r3_scope_t as t where exists (select 1 from (select * from r3_scope_allowed) as d where id = t.id) with check option",
			940101, []string{"id", "x"})
		p, err := buildMockPlanForSQL(t, ctx, "update r3_scope_v set x = x + 1", false)
		require.NoError(t, err)
		require.True(t, queryHasCrossRelationJoinEquality(p.GetQuery()), "derived SELECT * must keep local id correlated against outer t.id")

		// Local alias named __mo_view_base_row__ must NEVER capture outer view base-row references.
		registerMockUpdatableView(t, ctx, db, "r3_scope_v_alias",
			"create view r3_scope_v_alias as select t.id, t.x from r3_scope_t as t where exists (select 1 from (select * from r3_scope_allowed) as __mo_view_base_row__ where __mo_view_base_row__.id = t.id) with check option",
			940102, []string{"id", "x"})
		p, err = buildMockPlanForSQL(t, ctx, "update r3_scope_v_alias set x = x + 1", false)
		require.NoError(t, err)
		require.True(t, queryHasCrossRelationJoinEquality(p.GetQuery()), "alias __mo_view_base_row__ must not capture outer base-row ref")

		// Nested derived table with alias.*, CTE with SELECT *, UNION with SELECT *, explicit derived column list, GROUP BY/HAVING, and joined subquery with duplicate id.
		for idx, ddl := range []string{
			"create view r3_scope_v_nested as select t.id, t.x from r3_scope_t as t where exists (select 1 from (select d.* from (select * from r3_scope_allowed) as d) as e where id = t.id) with check option",
			"create view r3_scope_v_cte as select t.id, t.x from r3_scope_t as t where exists (with c as (select * from r3_scope_allowed) select 1 from c where id = t.id) with check option",
			"create view r3_scope_v_union as select t.id, t.x from r3_scope_t as t where exists (select 1 from (select * from r3_scope_allowed union all select * from r3_scope_allowed) as u where id = t.id) with check option",
			"create view r3_scope_v_cols as select t.id, t.x from r3_scope_t as t where exists (select 1 from (select * from r3_scope_allowed) as d(k) where k = t.id and id > 0) with check option",
			"create view r3_scope_v_having as select t.id, t.x from r3_scope_t as t where exists (select 1 from r3_scope_allowed where id = t.id group by id having count(*) > 0) with check option",
			"create view r3_scope_v_join_dup as select t.id, t.x from r3_scope_t as t where exists (select 1 from r3_scope_allowed a join r3_scope_allowed b on a.id = b.id where a.id = t.id) with check option",
		} {
			vname := []string{"r3_scope_v_nested", "r3_scope_v_cte", "r3_scope_v_union", "r3_scope_v_cols", "r3_scope_v_having", "r3_scope_v_join_dup"}[idx]
			registerMockUpdatableView(t, ctx, db, vname, ddl, uint64(940103+idx), []string{"id", "x"})
			p, err = buildMockPlanForSQL(t, ctx, "update "+vname+" set x = x + 1", false)
			require.NoError(t, err, vname)
			require.True(t, queryHasCrossRelationJoinEquality(p.GetQuery()), vname)
		}
	})

	t.Run("R2-F4a enclosing join ambiguity preserved after USING and NATURAL", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "r3_j_v", "create view r3_j_v as select id, x from r3_j_t", 940120, []string{"id", "x"})
		registerMockUpdatableView(t, ctx, db, "r3_j_v_nox", "create view r3_j_v_nox as select x from r3_j_t", 940121, []string{"x"})

		// Enclosing ON-joined table contributes an independent id -> unqualified id MUST be rejected as ambiguous.
		for _, q := range []string{
			"update r3_j_v join r3_j_u using (id) join r3_j_w on r3_j_w.id = r3_j_u.id set r3_j_v.x = 11 where id = 1",
			"delete r3_j_v from r3_j_v join r3_j_u using (id) join r3_j_w on r3_j_w.id = r3_j_u.id where id = 1",
			"update r3_j_v natural join r3_j_u join r3_j_w on r3_j_w.id = r3_j_u.id set r3_j_v.x = 11 where id = 1",
			"update (r3_j_v join r3_j_u using (id)) join r3_j_w on id = r3_j_w.id set r3_j_v.x = 11",
			"update (r3_j_v join r3_j_u using (id)) join (r3_j_w join r3_j_w2 using (id)) on r3_j_v.id = r3_j_w.id set r3_j_v.x = 11 where id = 1",
			"update (r3_j_v join r3_j_u using (id)) join (select * from r3_j_w) as d on d.id = r3_j_u.id set r3_j_v.x = 11 where id = 1",
		} {
			_, err := buildMockPlanForSQL(t, ctx, q, false)
			require.Error(t, err, q)
			require.Contains(t, strings.ToLower(err.Error()), "ambiguous", q)
		}

		// Positive controls: qualified reference, non-colliding sibling table, and non-view USING joined with hidden-id view.
		for _, q := range []string{
			"update r3_j_v join r3_j_u using (id) join r3_j_w on r3_j_w.id = r3_j_u.id set r3_j_v.x = 11 where r3_j_v.id = 1",
			"delete r3_j_v from r3_j_v join r3_j_u using (id) join r3_j_w on r3_j_w.id = r3_j_u.id where r3_j_v.id = 1",
			"update r3_j_v join r3_j_u using (id) join r3_j_z on id = r3_j_z.k set r3_j_v.x = 11 where id = 1",
			"update (r3_j_u join r3_j_w using (id)) join r3_j_v_nox on r3_j_v_nox.x = r3_j_u.id set r3_j_v_nox.x = 11 where id = 1",
		} {
			p, err := buildMockPlanForSQL(t, ctx, q, false)
			require.NoError(t, err, q)
			require.NotNil(t, p.GetQuery(), q)
		}
	})

	t.Run("R2-F6a transitive and independent persisted binding modes across nested views", func(t *testing.T) {
		// Two-layer legacy views: outer wraps inner legacy UNIX_TIMESTAMP(ts) in u + 1.
		registerViewWithMode("r3_mode_i",
			"create view r3_mode_i as select id, x, ts, unix_timestamp(ts) as u from r3_ts",
			940130, []string{"id", "x", "ts", "u"}, ViewData{})
		registerViewWithMode("r3_mode_o",
			"create view r3_mode_o as select id, x, u + 1 as w from r3_mode_i",
			940131, []string{"id", "x", "w"}, ViewData{})
		_, err := buildMockPlanForSQL(t, ctx, "update r3_mode_o set x = 1 where w = 1709164801", false)
		require.Error(t, err, "wrapped legacy derived expression must fail closed in fresh DML")
		p, err := buildMockPlanForSQL(t, ctx, "update r3_mode_o set x = 1 where id = 1", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())

		// Fresh outer wrapper over legacy inner view must also fail closed when w is referenced.
		registerViewWithMode("r3_mode_o_fresh",
			"create view r3_mode_o_fresh as select id, x, u + 1 as w from r3_mode_i",
			940132, []string{"id", "x", "w"}, ViewData{
				RightJoinUsingStarOrder: true,
				IntegerCastDiagnostics:  true,
				FreshEpochSemantics:     true,
			})
		_, err = buildMockPlanForSQL(t, ctx, "update r3_mode_o_fresh set x = 1 where w = 1709164801", false)
		require.Error(t, err)
		p, err = buildMockPlanForSQL(t, ctx, "update r3_mode_o_fresh set x = 1 where id = 1", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())

		// Independent mode bits: inner has legacyIntegerCast (fresh epoch), outer has legacyEpoch (fresh integer cast).
		registerViewWithMode("r3_cast_i",
			"create view r3_cast_i as select id, x, cast(x as signed) as c from r3_ts",
			940133, []string{"id", "x", "c"}, ViewData{
				RightJoinUsingStarOrder: true,
				IntegerCastDiagnostics:  false,
				FreshEpochSemantics:     true,
			})
		registerViewWithMode("r3_cast_o",
			"create view r3_cast_o as select id, x, c from r3_cast_i where c > 0",
			940134, []string{"id", "x", "c"}, ViewData{
				RightJoinUsingStarOrder: true,
				IntegerCastDiagnostics:  true,
				FreshEpochSemantics:     false,
			})
		_, err = buildMockPlanForSQL(t, ctx, "update r3_cast_o set x = 2", false)
		require.Error(t, err, "legacyEpoch on outer layer must not satisfy inner legacyIntegerCast requirement")

		// Both layers fresh -> composed epoch expression succeeds in fresh DML.
		registerViewWithMode("r3_fresh_i",
			"create view r3_fresh_i as select id, x, ts, unix_timestamp(ts) as u from r3_ts",
			940135, []string{"id", "x", "ts", "u"}, ViewData{
				RightJoinUsingStarOrder: true,
				IntegerCastDiagnostics:  true,
				FreshEpochSemantics:     true,
			})
		registerViewWithMode("r3_fresh_o",
			"create view r3_fresh_o as select id, x, u + 1 as w from r3_fresh_i",
			940136, []string{"id", "x", "w"}, ViewData{
				RightJoinUsingStarOrder: true,
				IntegerCastDiagnostics:  true,
				FreshEpochSemantics:     true,
			})
		p, err = buildMockPlanForSQL(t, ctx, "update r3_fresh_o set x = 1 where w = 1709164801.500", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())
	})

	t.Run("R2-F10a public 3-arg ASSERT contract preserved while internal discriminator blocked", func(t *testing.T) {
		for _, okSQL := range []string{
			"select assert(true, 'ok', 'bad_null')",
			"select assert(true, 'ok', concat('bad_', 'null'))",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}
		p, err := buildMockPlanForSQL(t, ctx, "select assert(true, 'ok', ?)", true)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())

		for _, badSQL := range []string{
			"select assert(true, 'ok', 'view_check_failed')",
			"select assert(false, 'db1\x00v1', 'view_check_failed')",
			"select assert(true, 'ok', concat('view_', 'check_failed'))",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badSQL, false)
			require.Error(t, err, badSQL)
			require.False(t, moerr.IsMoErrCode(err, moerr.ErrViewCheckFailed), badSQL)
		}
	})
}

func TestUpdatableViewR3EdgeCoverage(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk, nullable bool) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Primary: pk,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: !nullable},
			Default: &plan.Default{NullAbility: nullable},
		}
	}
	tsCol := func(name string) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Typ:     plan.Type{Id: int32(types.T_timestamp), Scale: 3, NotNullable: false},
			Default: &plan.Default{NullAbility: true},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Hidden: true,
		Typ:    plan.Type{Id: int32(types.T_Rowid)},
	}
	registerTable := func(name string, id uint64, cols []*plan.ColDef) {
		name2Idx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, c := range cols {
			name2Idx[c.Name] = int32(i)
			if c.Primary {
				pkNames = append(pkNames, c.Name)
			}
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: name2Idx,
		}
		if len(pkNames) > 0 {
			td.Pkey = &plan.PrimaryKeyDef{Names: pkNames, PkeyColName: pkNames[0]}
		}
		ctx.tables[name] = td
		ctx.objects[name] = &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
	}
	registerViewWithMode := func(name, ddl string, id uint64, cols []string, vd ViewData) {
		vd.Stmt = ddl
		vd.DefaultDatabase = db
		if vd.SecurityType == "" {
			vd.SecurityType = "DEFINER"
		}
		raw, err := json.Marshal(vd)
		require.NoError(t, err)
		colDefs := make([]*plan.ColDef, len(cols))
		name2Idx := make(map[string]int32, len(cols))
		for i, c := range cols {
			colDefs[i] = intCol(c, false, true)
			name2Idx[c] = int32(i)
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemViewRel,
			ViewSql:       &plan.ViewDef{View: string(raw)},
			Cols:          colDefs,
			Name2ColIndex: name2Idx,
		}
		ctx.tables[name] = td
		ctx.objects[name] = &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
	}

	registerTable("e_t", 950001, []*plan.ColDef{intCol("id", true, false), intCol("x", false, true), intCol("y", false, true), tsCol("ts"), rowIDCol})
	registerTable("e_u", 950002, []*plan.ColDef{intCol("id", true, false), intCol("k", false, true), rowIDCol})
	registerTable("e_w", 950003, []*plan.ColDef{intCol("id", true, false), intCol("m", false, true), rowIDCol})
	registerTable("e_z", 950004, []*plan.ColDef{intCol("z", true, false), rowIDCol})
	registerTable("e_wcol", 950005, []*plan.ColDef{intCol("w", true, false), rowIDCol})

	registerMockUpdatableView(t, ctx, db, "e_v", "create view e_v as select id, x, y from e_t", 950101, []string{"id", "x", "y"})
	registerMockUpdatableView(t, ctx, db, "e_v_hide_id", "create view e_v_hide_id as select x from e_t", 950102, []string{"x"})
	registerMockUpdatableView(t, ctx, db, "e_v_all_derived", "create view e_v_all_derived as select id + 1 as id1 from e_t", 950103, []string{"id1"})
	registerMockUpdatableView(t, ctx, db, "e_v_ren", "create view e_v_ren (vid, vx) as select id, x from e_t", 950104, []string{"vid", "vx"})

	t.Run("rich expression tree rewriting in view WHERE and DML", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "e_v_exprs",
			"create view e_v_exprs as select id, x, y from e_t "+
				"where (x between 1 and 100) and (x in (1, 2, 3) or not (y = 0)) "+
				"and (x is not null) and (y is null or (x > 0) is true) "+
				"and ((y > 0) is not true or (x < 0) is false or (y < 0) is not false) "+
				"and (case when x > 5 then x + 1 else -x end > -100) "+
				"and (cast(x as signed) xor y) >= 0 "+
				"and (x, y) = (1, 2) with check option",
			950110, []string{"id", "x", "y"})
		p, err := buildMockPlanForSQL(t, ctx, "update e_v_exprs set x = case when y > 0 then -y else x end where id between 1 and 10", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())
	})

	t.Run("subquery CTEs, UNION, derived column lists, ORDER BY, LIMIT, GROUP BY, HAVING", func(t *testing.T) {
		registerMockUpdatableView(t, ctx, db, "e_v_sub_cte",
			"create view e_v_sub_cte as select t.id, t.x from e_t as t "+
				"where exists (with c1(a) as (select id from e_u), c2 as (select a from c1) "+
				"select * from c2 where a = t.id order by a limit 1 offset 0) with check option",
			950111, []string{"id", "x"})
		p, err := buildMockPlanForSQL(t, ctx, "update e_v_sub_cte set x = 5", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())

		registerMockUpdatableView(t, ctx, db, "e_v_sub_union",
			"create view e_v_sub_union as select t.id, t.x from e_t as t "+
				"where exists (select 1 from (select id from e_u union select id from e_w) as d(k) where k = t.id) "+
				"and exists (select 1 from (e_u a join e_w b on a.id = b.id) where a.id = t.id) "+
				"and exists (select 1 from (select 1 as one) as const_src where one = 1) "+
				"and exists (select id as g from e_u where id = t.id group by g having count(*) > 0 order by g limit 1) "+
				"with check option",
			950112, []string{"id", "x"})
		p, err = buildMockPlanForSQL(t, ctx, "update e_v_sub_union set x = 6", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())

		// Shadowed single-view alias in user DML subquery: non-colliding base column vs colliding base column.
		p, err = buildMockPlanForSQL(t, ctx, "update e_v set x = 1 where exists (select 1 from e_z as e_v where e_v.z = 1 and x > 0)", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())
		_, err = buildMockPlanForSQL(t, ctx, "update e_v_ren set vx = 1 where exists (select 1 from e_u as e_v_ren where vid > 0)", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "update e_v join e_u using (id) set e_v.x = 1 where exists (select 1 from e_z as e_v where id > 0)", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "update (e_u natural join e_w) join e_v_hide_id on e_v_hide_id.x = e_u.id set e_v_hide_id.x = 1 where exists (select 1 from e_z as e_u where id > 0)", false)
		require.Error(t, err)
	})

	t.Run("replaceViewTableExprs join scope edges (CTE, derived As.Cols, NATURAL, non-view coalescing, errors)", func(t *testing.T) {
		for _, okSQL := range []string{
			"with c1(id, k) as (select id, k from e_u), c2 as (select id from e_w) update e_v join c1 using (id) join c2 using (id) set e_v.x = 7",
			"update e_v join (select id, k from e_u union select id, m from e_w) as d(id, k) using (id) set e_v.x = 8",
			"update e_v join (select id from e_u) as d using (id) set e_v.x = 9",
			"update (e_u natural join e_w) join e_v_hide_id on e_v_hide_id.x = e_u.id set e_v_hide_id.x = 10 where id = 1",
			"update (e_u natural left join e_w) join e_v_hide_id on e_v_hide_id.x = e_u.id set e_v_hide_id.x = 11 where id = 1",
			"update e_v natural join e_z set e_v.x = 12",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}

		for _, badSQL := range []string{
			"update e_v join e_u using (no_such_col) set e_v.x = 1",
			"update (e_u join e_w on e_u.id = e_w.id) join e_v using (id) set e_v.x = 1",
			"update (e_u join e_w on e_u.id = e_w.id) natural join e_v set e_v.x = 1",
			"update e_v join (select * from no_such_table) as d using (id) set e_v.x = 1",
			"update e_v natural join (select * from no_such_table) as d set e_v.x = 1",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badSQL, false)
			require.Error(t, err, badSQL)
		}
	})

	t.Run("exprDirectModeReq and modeCompatible across legacy/fresh epoch and integer cast", func(t *testing.T) {
		legacyEpochOnly := ViewData{RightJoinUsingStarOrder: true, IntegerCastDiagnostics: true, FreshEpochSemantics: false}
		legacyCastOnly := ViewData{RightJoinUsingStarOrder: true, IntegerCastDiagnostics: false, FreshEpochSemantics: true}
		freshAll := ViewData{RightJoinUsingStarOrder: true, IntegerCastDiagnostics: true, FreshEpochSemantics: true}

		registerViewWithMode("e_fresh_ep", "create view e_fresh_ep as select id, x, from_unixtime(x) as ft from e_t", 950120, []string{"id", "x", "ft"}, freshAll)
		registerViewWithMode("e_leg_wrap_ep", "create view e_leg_wrap_ep as select id, x, ft from e_fresh_ep where ft is not null", 950121, []string{"id", "x", "ft"}, legacyEpochOnly)
		_, err := buildMockPlanForSQL(t, ctx, "update e_leg_wrap_ep set x = 1", false)
		require.Error(t, err)

		registerViewWithMode("e_fresh_cast", "create view e_fresh_cast as select id, x, convert(x, signed) as c from e_t", 950122, []string{"id", "x", "c"}, freshAll)
		registerViewWithMode("e_leg_wrap_cast", "create view e_leg_wrap_cast as select id, x, c from e_fresh_cast where c > 0", 950123, []string{"id", "x", "c"}, legacyCastOnly)
		_, err = buildMockPlanForSQL(t, ctx, "update e_leg_wrap_cast set x = 1", false)
		require.Error(t, err)

		registerViewWithMode("e_leg_ep_using", "create view e_leg_ep_using as select id, x, unix_timestamp(ts) as w from e_t", 950124, []string{"id", "x", "w"}, legacyEpochOnly)
		_, err = buildMockPlanForSQL(t, ctx, "update e_leg_ep_using join e_wcol using (w) set e_leg_ep_using.x = 1", false)
		require.Error(t, err)
		_, err = buildMockPlanForSQL(t, ctx, "update e_leg_ep_using natural join e_wcol set e_leg_ep_using.x = 1", false)
		require.Error(t, err)
	})

	t.Run("DDL WITH CHECK OPTION admission variants and guardPublicThreeArgAssert subquery/cast", func(t *testing.T) {
		for _, okDDL := range []string{
			"create view e_chk_star as select * from e_t with check option",
			"create view e_chk_tstar as select e_t.* from e_t with check option",
			"create view e_chk_dbtstar as select " + db + ".e_t.* from e_t with check option",
			"create view e_chk_paren as select (id) as id, x from e_t with check option",
			"create view e_chk_nested_ok as select * from e_v with local check option",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okDDL, false)
			require.NoError(t, err, okDDL)
			require.NotNil(t, p)
		}
		for _, badDDL := range []string{
			"create view e_chk_bad_nested as select id1 from e_v_all_derived with check option",
			"create view e_chk_bad_sub as select id, x from e_t where id in (select id from e_t) with check option",
			"create view information_schema.e_chk_sys as select id from e_t with check option",
			"create algorithm = temptable view e_chk_tmp as select id from e_t with check option",
			"create view e_chk_dist as select distinct id from e_t with check option",
			"create view e_chk_grp as select id from e_t group by id having id > 0 with check option",
			"create view e_chk_lim as select id from e_t limit 1 with check option",
			"create view e_chk_uni as select id from e_t union select id from e_u with check option",
			"create view e_chk_join as select e_t.id from e_t join e_u on e_t.id = e_u.id with check option",
			"create view e_chk_nofrom as select 1 as id with check option",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badDDL, false)
			require.Error(t, err, badDDL)
		}

		// Qualified star (db.t.*), derived unknown-table fail-closed, bad fields, non-hidden coalesced, and DELETE/INSERT/REPLACE edges.
		registerMockUpdatableView(t, ctx, db, "e_v_dbstar",
			"create view e_v_dbstar as select "+db+".e_t.* from "+db+".e_t",
			950130, []string{"id", "x", "y", "ts"})
		for _, okSQL := range []string{
			"update e_v_dbstar set x = 5 where id = 1",
			"delete e_v from e_v join e_u using (id) where id = 1",
			"update (e_u join e_w using (id)) join e_v on e_v.x = e_u.id set e_v.y = 2 where e_u.k = 1 and m = 1",
			"update e_v_hide_id join e_u on e_v_hide_id.x = e_u.k set e_v_hide_id.x = 3 where id = 1",
			"replace into e_v (id, x, y) values (1, 2, 3)",
			"update e_v set x = 1 where exists (select 1 from e_u where e_u.id = e_v.id and exists (select 1 from e_w where e_w.id = e_u.id))",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}
		for _, badSQL := range []string{
			"update e_v set x = 1 where e_v.no_such_col = 1",
			"update e_v set x = 1 where other_db.e_v.id = 1",
			"insert into e_v (no_such_col) values (1)",
			"insert into e_v (id, x) values (1, 2) on duplicate key update other_tbl.x = 3",
			"insert into e_v (id, x) values (1, 2) on duplicate key update other_db.e_v.x = 3",
			"insert into e_v (id, x) values (1, 2) on duplicate key update e_v.no_such = 3",
			"insert into e_v_all_derived (id1) values (1)",
			"replace into e_v_all_derived (id1) values (1)",
			"replace into e_v (no_such_col) values (1)",
			"update e_v set x = 1 where exists (select 1 from (select * from no_such_tbl) as d where id = 1)",
			"update e_v set x = 1 where exists (with c as (select * from no_such_tbl) select 1 from c where id = 1)",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badSQL, false)
			require.Error(t, err, badSQL)
		}

		// Public 3-arg ASSERT with subquery and CHAR cast arguments.
		for _, okSQL := range []string{
			"select assert(true, 'ok', (select 'bad_null'))",
			"select assert(true, 'ok', cast('bad_null' as char(20)))",
			"select assert(true, 'ok', (select 'view_check_failed'))",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}
		_, err := buildMockPlanForSQL(t, ctx, "select assert(true, 'ok', cast('view_check_failed' as char(20)))", false)
		require.Error(t, err)
	})
}

type crossDBMockContext struct {
	*MockCompilerContext
	byDBTables  map[string]*plan.TableDef
	byDBObjects map[string]*plan.ObjectRef
}

func (m *crossDBMockContext) DatabaseExists(name string, snapshot *Snapshot) bool {
	if strings.EqualFold(name, "other_db") {
		return true
	}
	return m.MockCompilerContext.DatabaseExists(name, snapshot)
}

func (m *crossDBMockContext) Resolve(dbName, tableName string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	if dbName == "" {
		dbName = m.DefaultDatabase()
	}
	key := strings.ToLower(dbName) + "." + strings.ToLower(tableName)
	if td, ok := m.byDBTables[key]; ok {
		return m.byDBObjects[key], DeepCopyTableDef(td, true), nil
	}
	return m.MockCompilerContext.Resolve(dbName, tableName, snapshot)
}

func TestUpdatableViewR4Regressions(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk, nullable bool) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Primary: pk,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: !nullable},
			Default: &plan.Default{NullAbility: nullable},
		}
	}
	textCol := func(name string) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Typ:     plan.Type{Id: int32(types.T_text), NotNullable: false},
			Default: &plan.Default{NullAbility: true},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Hidden: true,
		Typ:    plan.Type{Id: int32(types.T_Rowid)},
	}
	registerTableInDB := func(schema, name string, id uint64, cols []*plan.ColDef) {
		name2Idx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, c := range cols {
			name2Idx[c.Name] = int32(i)
			if c.Primary {
				pkNames = append(pkNames, c.Name)
			}
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        schema,
			Name:          name,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: name2Idx,
		}
		if len(pkNames) > 0 {
			td.Pkey = &plan.PrimaryKeyDef{Names: pkNames, PkeyColName: pkNames[0]}
		}
		ref := &plan.ObjectRef{Obj: int64(id), SchemaName: schema, ObjName: name}
		ctx.byDBTables[strings.ToLower(schema)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(schema)+"."+strings.ToLower(name)] = ref
		if schema == db {
			ctx.tables[name] = td
			ctx.objects[name] = ref
		}
	}

	registerTableInDB(db, "r4_scope_b", 960001, []*plan.ColDef{intCol("id", true, false), intCol("x", false, true), intCol("omitted", false, true), rowIDCol})
	registerTableInDB(db, "r4_scope_src", 960002, []*plan.ColDef{intCol("k", true, false), rowIDCol})
	registerTableInDB(db, "r4_on_b", 960003, []*plan.ColDef{intCol("id", true, false), intCol("x", false, true), rowIDCol})
	registerTableInDB(db, "r4_on_u", 960004, []*plan.ColDef{intCol("k", true, false), rowIDCol})
	registerTableInDB(db, "r4_on_w", 960005, []*plan.ColDef{intCol("id", true, false), rowIDCol})
	registerTableInDB(db, "r4_assert_dyn", 960006, []*plan.ColDef{intCol("id", true, false), textCol("et"), rowIDCol})

	registerMockUpdatableView(t, baseCtx, db, "r4_scope_visible", "create view r4_scope_visible as select id, x from r4_scope_b", 960101, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r4_on_v", "create view r4_on_v as select id, x from r4_on_b", 960102, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r4_on_x", "create view r4_on_x as select x from r4_on_b", 960103, []string{"x"})

	t.Run("R3-F1b caller subqueries cannot resolve omitted base columns and cross-db shadowing respects db", func(t *testing.T) {
		for _, badSQL := range []string{
			"update r4_scope_visible set x = x + 1 where exists (select 1 from r4_scope_src where omitted = 1)",
			"delete from r4_scope_visible where exists (select 1 from r4_scope_src where omitted = 1)",
			"update r4_scope_visible set x = (select omitted from r4_scope_src where k = 1)",
			"insert into r4_scope_visible (id, x) values (1, 10) on duplicate key update x = (select omitted from r4_scope_src where k = 1)",
			"update r4_on_x join r4_on_u on r4_on_x.x = r4_on_u.k set id = 99",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badSQL, false)
			require.Error(t, err, badSQL)
		}
		for _, okSQL := range []string{
			"update r4_scope_visible set x = x + 1 where exists (select 1 from r4_scope_src where k = 1)",
			"update r4_scope_visible set x = x + 1 where exists (select 1 from r4_scope_src where k = id)",
			"delete from r4_scope_visible where exists (select 1 from r4_scope_src where k = id)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}

		// Cross-database stored predicate: db.r4_x_t vs other_db.r4_x_t with explicit db.r4_x_t.id correlation.
		registerTableInDB(db, "r4_x_t", 960010, []*plan.ColDef{intCol("id", true, false), intCol("x", false, true), rowIDCol})
		registerTableInDB("other_db", "r4_x_t", 960011, []*plan.ColDef{intCol("id", true, false), rowIDCol})
		registerMockUpdatableView(t, baseCtx, db, "r4_x_v",
			"create view r4_x_v as select id, x from "+db+".r4_x_t where exists (select 1 from other_db.r4_x_t where "+db+".r4_x_t.id = r4_x_t.id) with check option",
			960110, []string{"id", "x"})
		p, err := buildMockPlanForSQL(t, ctx, "update r4_x_v set x = x + 1", false)
		require.NoError(t, err)
		require.True(t, queryHasCrossRelationJoinEquality(p.GetQuery()), "different-db inner table must not shadow db-qualified outer correlation")

		// Cross-database same-name view (other_db.r4_x_t view over db.r4_x_t omitting hidden_c):
		// caller subquery db.r4_x_t.hidden_c must be rejected cleanly.
		registerTableInDB(db, "r4_same_t", 960012, []*plan.ColDef{intCol("id", true, false), intCol("x", false, true), intCol("hidden_c", false, true), rowIDCol})
		registerMockUpdatableView(t, baseCtx, "other_db", "r4_same_t",
			"create view other_db.r4_same_t as select id, x from "+db+".r4_same_t",
			960112, []string{"id", "x"})
		ctx.byDBTables["other_db.r4_same_t"] = baseCtx.tables["r4_same_t"]
		ctx.byDBObjects["other_db.r4_same_t"] = baseCtx.objects["r4_same_t"]
		_, err = buildMockPlanForSQL(t, ctx, "update other_db.r4_same_t set x = x + 1 where exists (select 1 from r4_scope_src where "+db+".r4_same_t.hidden_c = 1)", false)
		require.Error(t, err)
	})

	t.Run("R3-F4b authoritative local joinScope for nested ON and derived/CTE hidden-base collision", func(t *testing.T) {
		for _, okSQL := range []string{
			"update (r4_on_v join r4_on_u on id = r4_on_u.k) join r4_on_w on r4_on_w.id = r4_on_v.id set r4_on_v.x = 11",
			"update r4_on_x join (select k as id from r4_on_u) as d on r4_on_x.x = 10 set r4_on_x.x = 12 where id = 1",
			"with c as (select k as id from r4_on_u) update r4_on_x join c on r4_on_x.x = 10 set r4_on_x.x = 12 where id = 1",
			"delete r4_on_x from r4_on_x join (select k as id from r4_on_u) as d on r4_on_x.x = 10 where id = 1",
			"update (r4_on_x join (select k as id from r4_on_u) as d on id = 1) join r4_on_w on r4_on_w.id = d.id set r4_on_x.x = 12",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}
		for _, badSQL := range []string{
			"update (r4_on_v join r4_on_u on id = r4_on_u.k) join r4_on_w on r4_on_w.id = r4_on_v.id set r4_on_v.x = 11 where id = 1",
			"update r4_on_v join (select k as id from r4_on_u) as d on r4_on_v.id = d.id set r4_on_v.x = 12 where id = 1",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badSQL, false)
			require.Error(t, err, badSQL)
		}
	})

	t.Run("R3-F10b dynamic public 3-arg ASSERT evaluates third argument once without substring REPLACE", func(t *testing.T) {
		countNodes := func(e *plan.Expr) (replaces, cols, params int) {
			var walk func(*plan.Expr)
			walk = func(cur *plan.Expr) {
				if cur == nil {
					return
				}
				switch impl := cur.Expr.(type) {
				case *plan.Expr_F:
					if impl.F != nil && impl.F.Func != nil && impl.F.Func.ObjName == "replace" {
						replaces++
					}
					for _, a := range impl.F.Args {
						walk(a)
					}
				case *plan.Expr_Col:
					cols++
				case *plan.Expr_P:
					params++
				}
			}
			walk(e)
			return
		}
		findAssertArg2 := func(q *plan.Query) *plan.Expr {
			for _, n := range q.Nodes {
				for _, e := range n.ProjectList {
					if f := e.GetF(); f != nil && f.Func != nil && f.Func.ObjName == "assert" && len(f.Args) == 3 {
						return f.Args[2]
					}
				}
			}
			return nil
		}

		pCol, err := buildMockPlanForSQL(t, ctx, "select assert(false, 'col1', et) from r4_assert_dyn where id = 1", false)
		require.NoError(t, err)
		arg2Col := findAssertArg2(pCol.GetQuery())
		require.NotNil(t, arg2Col)
		replaces, cols, _ := countNodes(arg2Col)
		require.Equal(t, 0, replaces, "must not rewrite dynamic ASSERT error type with REPLACE")
		require.Equal(t, 1, cols, "must evaluate dynamic ASSERT third argument exactly once")

		pParam, err := buildMockPlanForSQL(t, ctx, "select assert(true, 'ok', ?)", true)
		require.NoError(t, err)
		arg2Param := findAssertArg2(pParam.GetQuery())
		require.NotNil(t, arg2Param)
		replaces, _, params := countNodes(arg2Param)
		require.Equal(t, 0, replaces, "must not rewrite prepared ASSERT error type with REPLACE")
		require.Equal(t, 1, params, "must evaluate prepared ASSERT parameter exactly once")
	})
}

func TestUpdatableViewR5Regressions(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk, nullable bool) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Primary: pk,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: !nullable},
			Default: &plan.Default{NullAbility: nullable},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Hidden: true,
		Typ:    plan.Type{Id: int32(types.T_Rowid)},
	}
	registerTable := func(name string, id uint64, cols []*plan.ColDef) {
		name2Idx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, c := range cols {
			name2Idx[c.Name] = int32(i)
			if c.Primary {
				pkNames = append(pkNames, c.Name)
			}
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: name2Idx,
		}
		if len(pkNames) > 0 {
			td.Pkey = &plan.PrimaryKeyDef{Names: pkNames, PkeyColName: pkNames[0]}
		}
		ref := &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}

	registerTable("r5_alias_b", 970001, []*plan.ColDef{intCol("id", true, false), intCol("x", false, true), intCol("omitted", false, true), rowIDCol})
	registerTable("r5_alias_src", 970002, []*plan.ColDef{intCol("k", true, false), rowIDCol})

	registerMockUpdatableView(t, baseCtx, db, "r5_alias_v", "create view r5_alias_v as select id as exposed_key, x from r5_alias_b", 970101, []string{"exposed_key", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r5_alias_collist", "create view r5_alias_collist (exposed_key, x) as select id, x from r5_alias_b", 970102, []string{"exposed_key", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r5_visible", "create view r5_visible as select id, x from r5_alias_b", 970103, []string{"id", "x"})

	t.Run("R4-F1c-A renamed physical column absent from logical namespace rejected in caller subqueries", func(t *testing.T) {
		for _, badSQL := range []string{
			"update r5_alias_v set x = x + 1 where exists (select 1 from r5_alias_src where id = 1)",
			"delete from r5_alias_v where exists (select 1 from r5_alias_src where id = 1)",
			"update r5_alias_v set x = (select id from r5_alias_src where k = 1)",
			"insert into r5_alias_v (exposed_key, x) values (1, 10) on duplicate key update x = (select id from r5_alias_src where k = 1)",
			"update r5_alias_collist set x = x + 1 where exists (select 1 from r5_alias_src where id = 1)",
			"delete from r5_alias_collist where exists (select 1 from r5_alias_src where id = 1)",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badSQL, false)
			require.Error(t, err, badSQL)
		}
		for _, okSQL := range []string{
			"update r5_alias_v set x = x + 1 where exists (select 1 from r5_alias_src where exposed_key = 1)",
			"delete from r5_alias_v where exists (select 1 from r5_alias_src where exposed_key = 1)",
			"update r5_alias_collist set x = x + 1 where exists (select 1 from r5_alias_src where exposed_key = 1)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}
	})

	t.Run("R4-F1c-B explicit alias with database qualifier rejected in caller subquery", func(t *testing.T) {
		for _, badSQL := range []string{
			"update r5_visible as a set x = x + 1 where exists (select 1 from r5_alias_src where " + db + ".a.omitted = 1)",
			"update r5_visible as a set x = x + 1 where exists (select 1 from r5_alias_src where " + db + ".a.id = 1)",
			"delete a from r5_visible as a where exists (select 1 from r5_alias_src where " + db + ".a.omitted = 1)",
			"update r5_alias_v as a set x = x + 1 where exists (select 1 from r5_alias_src where " + db + ".a.id = 1)",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badSQL, false)
			require.Error(t, err, badSQL)
		}
		// Positive control: unaliased exposed ref and unqualified explicit alias ref work.
		for _, okSQL := range []string{
			"update r5_visible as a set x = x + 1 where exists (select 1 from r5_alias_src where a.id = 1)",
			"update r5_visible set x = x + 1 where exists (select 1 from r5_alias_src where " + db + ".r5_visible.id = 1)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}
	})

	t.Run("R4-F1c-C ODKU qualified physical target and unknown qualifiers rejected", func(t *testing.T) {
		for _, badSQL := range []string{
			"insert into r5_visible (id, x) values (1, 10) on duplicate key update x = r5_alias_b.omitted",
			"insert into r5_visible (id, x) values (1, 10) on duplicate key update x = " + db + ".r5_alias_b.omitted",
			"insert into r5_visible (id, x) values (1, 10) on duplicate key update x = r5_alias_b.x",
			"insert into r5_alias_v (exposed_key, x) values (1, 10) on duplicate key update x = r5_alias_b.id",
			"insert into r5_visible (id, x) values (1, 10) on duplicate key update x = (select r5_alias_b.omitted from r5_alias_src where k = 1)",
			"insert into r5_visible (id, x) values (1, 10) on duplicate key update x = (select " + db + ".r5_alias_b.omitted from r5_alias_src where k = 1)",
			"insert into r5_visible (id, x) values (1, 10) as nr on duplicate key update x = " + db + ".nr.x",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badSQL, false)
			require.Error(t, err, badSQL)
		}
		// Positive controls: logical view qualifier, DB-qualified logical view, row alias, and locally shadowed subquery table work.
		for _, okSQL := range []string{
			"insert into r5_visible (id, x) values (1, 10) on duplicate key update x = r5_visible.x + 1",
			"insert into r5_visible (id, x) values (1, 10) on duplicate key update x = " + db + ".r5_visible.x + 1",
			"insert into r5_alias_v (exposed_key, x) values (1, 10) on duplicate key update x = r5_alias_v.exposed_key + 1",
			"insert into r5_alias_v (exposed_key, x) values (1, 10) as nr on duplicate key update x = nr.exposed_key + 1",
			"insert into r5_visible (id, x) values (1, 10) on duplicate key update x = (select r5_alias_b.x from r5_alias_b where r5_alias_b.id = 1)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}
	})

	t.Run("R4-F1c-F4 derived and CTE ordinary column colliding with renamed physical base column", func(t *testing.T) {
		for _, okSQL := range []string{
			"update r5_alias_v join (select k as id from r5_alias_src) as d on r5_alias_v.exposed_key = d.id set r5_alias_v.x = 12 where id = 1",
			"with c as (select k as id from r5_alias_src) update r5_alias_v join c on r5_alias_v.exposed_key = c.id set r5_alias_v.x = 13 where id = 1",
			"delete r5_alias_v from r5_alias_v join (select k as id from r5_alias_src) as d on r5_alias_v.exposed_key = d.id where id = 1",
			"update r5_alias_collist join (select k as id from r5_alias_src) as d on r5_alias_collist.exposed_key = d.id set r5_alias_collist.x = 14 where id = 1",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}
		// Unqualified SET targeting derived table column of renamed base name must not update base table.
		_, err := buildMockPlanForSQL(t, ctx, "update r5_alias_v join (select k as id from r5_alias_src) as d on r5_alias_v.exposed_key = d.id set id = 99", false)
		require.Error(t, err)
	})
}

func TestUpdatableViewR6Regressions(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk, nullable bool) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Primary: pk,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: !nullable},
			Default: &plan.Default{NullAbility: nullable},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Hidden: true,
		Typ:    plan.Type{Id: int32(types.T_Rowid)},
	}
	registerTable := func(name string, id uint64, cols []*plan.ColDef) {
		name2Idx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, c := range cols {
			name2Idx[c.Name] = int32(i)
			if c.Primary {
				pkNames = append(pkNames, c.Name)
			}
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: name2Idx,
		}
		if len(pkNames) > 0 {
			td.Pkey = &plan.PrimaryKeyDef{Names: pkNames, PkeyColName: pkNames[0]}
		}
		ref := &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}

	registerTable("r6_scope_base", 980001, []*plan.ColDef{intCol("id", true, false), intCol("x", false, true), intCol("omitted", false, true), rowIDCol})
	registerTable("r6_scope_local", 980002, []*plan.ColDef{intCol("k", true, false), intCol("id", false, true), rowIDCol})
	registerTable("r6_scope_local_x", 980003, []*plan.ColDef{intCol("k", true, false), intCol("x", false, true), rowIDCol})
	registerMockUpdatableView(t, baseCtx, db, "r6_scope_v", "create view r6_scope_v as select id as exposed_key, x from r6_scope_base", 980101, []string{"exposed_key", "x"})

	t.Run("R5-F1d ODKU and VALUES outer logical view references in subqueries fail closed instead of local capture", func(t *testing.T) {
		for _, badODKUSQL := range []string{
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select r6_scope_v.exposed_key from r6_scope_local where k = 1)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select " + db + ".r6_scope_v.exposed_key from r6_scope_local where k = 1)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select exposed_key from r6_scope_local where k = 1)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select r6_scope_v.x from r6_scope_local_x where k = 1)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select r6_scope_v.exposed_key from r6_scope_base where id = 2)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select k from r6_scope_local where id = r6_scope_v.exposed_key)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select sub_v from (select r6_scope_v.exposed_key as sub_v from r6_scope_local where k = 1) as r6_scope_v)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select exposed_key from (select exposed_key from r6_scope_local where k = 1) as d(exposed_key))",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badODKUSQL, false)
			require.Error(t, err, badODKUSQL)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML), "expected ErrUnsupportedDML for %s, got %v", badODKUSQL, err)
		}
		// INSERT/REPLACE VALUES subqueries referencing outer view columns also fail closed at the rewriter boundary.
		for _, badValuesSQL := range []string{
			"insert into r6_scope_v (exposed_key, x) values (3, (select r6_scope_v.exposed_key from r6_scope_local where k = 1))",
			"insert into r6_scope_v (exposed_key, x) values (3, (select exposed_key from r6_scope_local where k = 1))",
			"replace into r6_scope_v (exposed_key, x) values (1, (select r6_scope_v.exposed_key from r6_scope_local where k = 1))",
		} {
			stmts, parseErr := parsers.Parse(ctx.GetContext(), dialect.MYSQL, badValuesSQL, 1)
			require.NoError(t, parseErr, badValuesSQL)
			switch s := stmts[0].(type) {
			case *tree.Insert:
				_, _, err := rewriteInsertForUpdatableView(ctx, s, nil)
				require.Error(t, err, badValuesSQL)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML), "expected ErrUnsupportedDML for %s, got %v", badValuesSQL, err)
			case *tree.Replace:
				_, _, err := rewriteReplaceForUpdatableView(ctx, s, nil)
				require.Error(t, err, badValuesSQL)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML), "expected ErrUnsupportedDML for %s, got %v", badValuesSQL, err)
			}
			_, err := buildMockPlanForSQL(t, ctx, badValuesSQL, false)
			require.Error(t, err, badValuesSQL)
		}

		// Positive controls: genuinely local qualified/unqualified refs, derived/column-list aliases,
		// inner self-view reads, and outer ODKU logical refs mixed with local scalar subqueries.
		for _, okSQL := range []string{
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select r6_scope_local.id from r6_scope_local where k = 1)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select id from r6_scope_local where k = 1)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select d.id from (select 1 as k, 41 as id) as d where d.k = 1)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select d.id from (select 1, 41) as d(k, id) where d.k = 1)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = (select r6_scope_v.exposed_key from r6_scope_v where exposed_key = 2)",
			"insert into r6_scope_v (exposed_key, x) values (1, 99) on duplicate key update x = r6_scope_v.exposed_key + (select r6_scope_local.id from r6_scope_local where k = 1)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}
	})

	t.Run("R5-F1d sibling UPDATE and DELETE subquery correlation and shadowed-alias fail-closed controls", func(t *testing.T) {
		for _, okSQL := range []string{
			"update r6_scope_v set x = (select r6_scope_v.exposed_key from r6_scope_local where k = 1) where exposed_key = 1",
			"update r6_scope_v set x = (select exposed_key from r6_scope_local where k = 1) where exposed_key = 1",
			"update r6_scope_v set x = (select r6_scope_v.exposed_key from r6_scope_base where id = 2) where exposed_key = 1",
			"update r6_scope_v set x = (select r6_scope_local.id from r6_scope_local where k = 1) where exposed_key = 1",
			"delete from r6_scope_v where exists (select 1 from r6_scope_local where r6_scope_local.k = r6_scope_v.exposed_key and r6_scope_local.id = 41)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, okSQL, false)
			require.NoError(t, err, okSQL)
			require.NotNil(t, p.GetQuery(), okSQL)
		}
		for _, badSQL := range []string{
			"update r6_scope_v set x = (select exposed_key from r6_scope_local as r6_scope_v where r6_scope_v.k = 1) where exposed_key = 1",
			"delete from r6_scope_v where exists (select 1 from r6_scope_local as r6_scope_v where r6_scope_v.k = exposed_key)",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badSQL, false)
			require.Error(t, err, badSQL)
		}
	})
}

func TestUpdatableViewR8Regressions(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk, nullable bool) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Primary: pk,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: !nullable},
			Default: &plan.Default{NullAbility: nullable},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Hidden: true,
		Typ:    plan.Type{Id: int32(types.T_Rowid)},
	}
	registerTable := func(name string, id uint64, cols []*plan.ColDef) {
		name2Idx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, c := range cols {
			name2Idx[c.Name] = int32(i)
			if c.Primary {
				pkNames = append(pkNames, c.Name)
			}
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: name2Idx,
		}
		if len(pkNames) > 0 {
			td.Pkey = &plan.PrimaryKeyDef{Names: pkNames, PkeyColName: pkNames[0]}
		}
		ref := &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}

	registerTable("r8_t", 990001, []*plan.ColDef{intCol("id", true, false), intCol("x", false, true), rowIDCol})
	registerTable("r8_allowed", 990002, []*plan.ColDef{intCol("x", true, false), rowIDCol})
	registerTable("r8_other", 990003, []*plan.ColDef{intCol("id", true, false), intCol("y", false, true), rowIDCol})
	registerMockUpdatableView(t, baseCtx, db, "r8_v", "create view r8_v as select id, x from r8_t where x > 0 with check option", 990101, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r8_v_subq", "create view r8_v_subq as select id, x from r8_t where x in (select x from r8_allowed) with check option", 990102, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r8_v1", "create view r8_v1 as select id, x from r8_t where x > 0", 990103, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r8_v2_casc", "create view r8_v2_casc as select id, x from r8_v1 where x < 100 with cascaded check option", 990104, []string{"id", "x"})

	countAssertType := countViewCheckAssertsByType

	t.Run("CR-1 ODKU InputCheckCount includes scalar view check option and subquery ODKU checks incoming and updated images", func(t *testing.T) {
		p, err := buildMockPlanForSQL(t, ctx, "insert into r8_v values (1, -1) on duplicate key update x = values(x)", false)
		require.NoError(t, err)
		var foundODKU *plan.OdkuActionCtx
		for _, node := range p.GetQuery().GetNodes() {
			if uk := node.GetPreInsertUkCtx(); uk != nil && uk.OdkuActions != nil {
				foundODKU = uk.OdkuActions
				break
			}
		}
		require.NotNil(t, foundODKU)
		require.EqualValues(t, 1, foundODKU.InputCheckCount, "scalar view CHECK OPTION must be included in InputCheckCount for incoming-image validation")
		require.GreaterOrEqual(t, len(foundODKU.UpdateChecks), 1)

		// Chained CASCADED view has 2 scalar view checks -> InputCheckCount == 2.
		pCasc, err := buildMockPlanForSQL(t, ctx, "insert into r8_v2_casc values (1, -1) on duplicate key update x = values(x)", false)
		require.NoError(t, err)
		foundODKU = nil
		for _, node := range pCasc.GetQuery().GetNodes() {
			if uk := node.GetPreInsertUkCtx(); uk != nil && uk.OdkuActions != nil {
				foundODKU = uk.OdkuActions
				break
			}
		}
		require.NotNil(t, foundODKU)
		require.EqualValues(t, 2, foundODKU.InputCheckCount)

		// Subquery CHECK OPTION in ODKU validates both incoming and post-action images (>= 2 view_check_failed asserts).
		pSubq, err := buildMockPlanForSQL(t, ctx, "insert into r8_v_subq values (1, 1) on duplicate key update x = 2", false)
		require.NoError(t, err)
		require.Equal(t, 2, countAssertType(pSubq.GetQuery(), "view_check_failed"))
	})

	t.Run("CR-2 INSERT IGNORE and UPDATE IGNORE emit view_check_failed_ignore instead of throwing view_check_failed", func(t *testing.T) {
		for _, ignoreSQL := range []string{
			"insert ignore into r8_v values (1, 1), (2, 0), (3, null)",
			"insert ignore into r8_v select id, y from r8_other",
			"insert ignore into r8_v2_casc values (1, 50), (2, -1)",
			"insert ignore into r8_v_subq values (1, 10), (2, 99)",
			"update ignore r8_v set x = x - 10",
			"update ignore r8_v_subq set x = 99",
			"update ignore r8_v join r8_other on r8_v.id = r8_other.id set r8_v.x = -1, r8_other.y = 5",
			"update ignore r8_v as a join r8_v as b on a.id = b.id set a.x = -1, b.x = 5",
			"update ignore r8_v_subq as a join r8_v_subq as b on a.id = b.id set a.x = 99, b.x = 2",
		} {
			p, err := buildMockPlanForSQL(t, ctx, ignoreSQL, false)
			require.NoError(t, err, ignoreSQL)
			require.GreaterOrEqual(t, countAssertType(p.GetQuery(), "view_check_failed_ignore"), 1, ignoreSQL)
			require.Equal(t, 0, countAssertType(p.GetQuery(), "view_check_failed"), ignoreSQL)
		}

		// Strict DML continues to emit throwing view_check_failed (never ignore).
		for _, strictSQL := range []string{
			"insert into r8_v values (1, -1)",
			"replace into r8_v values (1, -1)",
			"update r8_v set x = -1",
		} {
			p, err := buildMockPlanForSQL(t, ctx, strictSQL, false)
			require.NoError(t, err, strictSQL)
			require.GreaterOrEqual(t, countAssertType(p.GetQuery(), "view_check_failed"), 1, strictSQL)
			require.Equal(t, 0, countAssertType(p.GetQuery(), "view_check_failed_ignore"), strictSQL)
		}

		// Public SQL cannot spoof view_check_failed_ignore.
		for _, badSQL := range []string{
			"select assert(true, 'db1\x00v1', 'view_check_failed_ignore')",
			"select assert(false, 'db1\x00v1', 'view_check_failed_ignore')",
			"select assert(true, 'db1\x00v1', cast('view_check_failed_ignore' as char(32)))",
		} {
			_, err := buildMockPlanForSQL(t, ctx, badSQL, false)
			require.Error(t, err, badSQL)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), badSQL)
		}
	})
}

func TestUpdatableViewR9IncomingSubqueryODKUOrder(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk, nullable bool) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Primary: pk,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: !nullable},
			Default: &plan.Default{NullAbility: nullable},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Hidden: true,
		Typ:    plan.Type{Id: int32(types.T_Rowid)},
	}
	registerTable := func(name string, id uint64, cols []*plan.ColDef) {
		name2Idx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, c := range cols {
			name2Idx[c.Name] = int32(i)
			if c.Primary {
				pkNames = append(pkNames, c.Name)
			}
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: name2Idx,
		}
		if len(pkNames) > 0 {
			td.Pkey = &plan.PrimaryKeyDef{Names: pkNames, PkeyColName: pkNames[0]}
		}
		ref := &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}

	registerTable("r9_t", 991001, []*plan.ColDef{intCol("id", true, false), intCol("x", false, false), rowIDCol})
	registerTable("r9_allowed", 991002, []*plan.ColDef{intCol("x", true, false), rowIDCol})
	registerTable("r9_allowed2", 991003, []*plan.ColDef{intCol("x", true, false), rowIDCol})
	registerTable("r9_src", 991004, []*plan.ColDef{intCol("seq", true, false), intCol("id", false, false), intCol("x", false, false), rowIDCol})

	registerMockUpdatableView(t, baseCtx, db, "r9_v_in",
		"create view r9_v_in as select id, x from r9_t where x in (select x from r9_allowed) with check option",
		991101, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r9_v_exists",
		"create view r9_v_exists as select id, x from r9_t where exists (select 1 from r9_allowed a where a.x = r9_t.x) with check option",
		991102, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r9_v_scalar",
		"create view r9_v_scalar as select id, x from r9_t where x <= (select max(x) from r9_allowed) with check option",
		991103, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r9_v_chain1",
		"create view r9_v_chain1 as select id, x from r9_t where x in (select x from r9_allowed)",
		991104, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r9_v_chain2",
		"create view r9_v_chain2 as select id, x from r9_v_chain1 where x in (select x from r9_allowed2) with cascaded check option",
		991105, []string{"id", "x"})

	hasDescendant := func(q *plan.Query, rootID, targetID int32) bool {
		seen := make(map[int32]bool)
		var walk func(int32) bool
		walk = func(id int32) bool {
			if id == targetID {
				return true
			}
			if id < 0 || int(id) >= len(q.Nodes) || seen[id] {
				return false
			}
			seen[id] = true
			n := q.Nodes[id]
			if n == nil {
				return false
			}
			for _, ch := range n.Children {
				if walk(ch) {
					return true
				}
			}
			return false
		}
		return walk(rootID)
	}

	filterHasViewCheckAssert := func(n *plan.Node) bool {
		if n == nil || n.NodeType != plan.Node_FILTER {
			return false
		}
		found := false
		var walk func(*plan.Expr)
		walk = func(e *plan.Expr) {
			if e == nil || found {
				return
			}
			if fn := e.GetF(); fn != nil {
				if fn.Func.GetObjName() == "assert" && len(fn.Args) == 3 {
					if lit := fn.Args[2].GetLit(); lit != nil && lit.GetSval() == "view_check_failed" {
						found = true
						return
					}
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
		}
		for _, f := range n.FilterList {
			walk(f)
		}
		return found
	}

	t.Run("R8-F1 source ordinal WINDOW precedes every incoming subquery check JOIN and feeds restoration SORT", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			sql             string
			wantCheckAssert int
		}{
			{
				name:            "multi-row VALUES IN subquery",
				sql:             "insert into r9_v_in values (1, 10), (1, 20) on duplicate key update x = values(x)",
				wantCheckAssert: 2,
			},
			{
				name:            "ordered INSERT SELECT IN subquery",
				sql:             "insert into r9_v_in (id, x) select id, x from r9_src order by seq on duplicate key update x = values(x)",
				wantCheckAssert: 2,
			},
			{
				name:            "multi-row VALUES row alias IN subquery",
				sql:             "insert into r9_v_in values (1, 10), (1, 20) as nr on duplicate key update x = nr.x",
				wantCheckAssert: 2,
			},
			{
				name:            "multi-row VALUES correlated EXISTS subquery",
				sql:             "insert into r9_v_exists values (1, 10), (1, 20) on duplicate key update x = values(x)",
				wantCheckAssert: 2,
			},
			{
				name:            "multi-row VALUES scalar subquery",
				sql:             "insert into r9_v_scalar values (1, 10), (1, 20) on duplicate key update x = values(x)",
				wantCheckAssert: 2,
			},
			{
				name:            "chained CASCADED two-subquery views",
				sql:             "insert into r9_v_chain2 values (1, 10), (1, 20) on duplicate key update x = values(x)",
				wantCheckAssert: 4,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildMockPlanForSQL(t, ctx, tc.sql, false)
				require.NoError(t, err, tc.sql)
				q := p.GetQuery()
				require.Equal(t, tc.wantCheckAssert, countViewCheckAssertsByType(q, "view_check_failed"), tc.sql)

				var actionNode *plan.Node
				var windowIDs []int32
				for _, n := range q.Nodes {
					if n == nil {
						continue
					}
					if n.NodeType == plan.Node_WINDOW {
						windowIDs = append(windowIDs, n.NodeId)
					}
					if n.GetPreInsertUkCtx().GetOdkuActions() != nil {
						actionNode = n
					}
				}
				require.NotNil(t, actionNode, "missing ODKU action node for %s", tc.sql)
				require.Len(t, windowIDs, 1, "expected exactly 1 source-ordinal WINDOW (no duplicate numbering) for %s", tc.sql)
				windowID := windowIDs[0]

				// Validate action node's LOCK_OP child and materialized T_int64 SourceOrdinal.
				actions := actionNode.PreInsertUkCtx.OdkuActions
				lockNode := q.Nodes[actionNode.Children[0]]
				require.Equal(t, plan.Node_LOCK_OP, lockNode.NodeType)
				require.NotNil(t, actions.SourceOrdinal.GetCol())
				require.Equal(t, int32(0), actions.SourceOrdinal.GetCol().RelPos)
				ordPos := actions.SourceOrdinal.GetCol().ColPos
				require.GreaterOrEqual(t, ordPos, int32(0))
				require.Less(t, int(ordPos), len(lockNode.ProjectList))
				require.Equal(t, int32(types.T_int64), lockNode.ProjectList[ordPos].Typ.Id)

				// Every incoming view-check FILTER below actionNode must have its check JOIN above windowID,
				// and there must be a restoration SORT above every incoming view-check FILTER and below actionNode.
				var incomingCheckFilters []int32
				var restorationSorts []int32
				for _, n := range q.Nodes {
					if n == nil || !hasDescendant(q, actionNode.NodeId, n.NodeId) {
						continue
					}
					if filterHasViewCheckAssert(n) {
						incomingCheckFilters = append(incomingCheckFilters, n.NodeId)
					}
					if n.NodeType == plan.Node_SORT && hasDescendant(q, n.NodeId, windowID) {
						restorationSorts = append(restorationSorts, n.NodeId)
					}
				}
				require.NotEmpty(t, incomingCheckFilters, "expected incoming subquery view-check filter(s) below ODKU action owner for %s", tc.sql)
				require.NotEmpty(t, restorationSorts, "expected restoration SORT above source-ordinal WINDOW and below ODKU action owner for %s", tc.sql)

				for _, filterID := range incomingCheckFilters {
					// Locate the incoming view-check JOIN below filterID.
					foundCheckJoin := false
					for _, n := range q.Nodes {
						if n == nil || n.NodeType != plan.Node_JOIN {
							continue
						}
						if hasDescendant(q, filterID, n.NodeId) && hasDescendant(q, n.NodeId, windowID) {
							foundCheckJoin = true
							break
						}
					}
					require.True(t, foundCheckJoin,
						"source-ordinal WINDOW (node %d) must precede incoming subquery check JOIN feeding filter (node %d) in %s",
						windowID, filterID, tc.sql)

					// Ensure restoration SORT sits above this incoming check filter (and below actionNode).
					sortedAfterCheck := false
					for _, sortID := range restorationSorts {
						if hasDescendant(q, sortID, filterID) {
							sortedAfterCheck = true
							break
						}
					}
					require.True(t, sortedAfterCheck,
						"restoration SORT must sit above incoming subquery check filter (node %d) in %s",
						filterID, tc.sql)
				}
			})
		}
	})

	t.Run("R8-F1 proven singleton incoming subquery ODKU avoids unnecessary WINDOW and SORT", func(t *testing.T) {
		p, err := buildMockPlanForSQL(t, ctx, "insert into r9_v_in values (1, 10) on duplicate key update x = values(x)", false)
		require.NoError(t, err)
		q := p.GetQuery()
		require.Equal(t, 2, countViewCheckAssertsByType(q, "view_check_failed"))
		windows, sorts := 0, 0
		for _, n := range q.Nodes {
			if n == nil {
				continue
			}
			if n.NodeType == plan.Node_WINDOW {
				windows++
			}
			if n.NodeType == plan.Node_SORT {
				sorts++
			}
		}
		require.Equal(t, 0, windows, "proven singleton ODKU should not allocate a WINDOW")
		require.Equal(t, 0, sorts, "proven singleton ODKU should not allocate a restoration SORT")
	})
}

func TestUpdatableViewR10InsertIgnoreSubqueryOrder(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk, nullable bool) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Primary: pk,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: !nullable},
			Default: &plan.Default{NullAbility: nullable},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Hidden: true,
		Typ:    plan.Type{Id: int32(types.T_Rowid)},
	}
	registerTable := func(name string, id uint64, cols []*plan.ColDef, indexes []*plan.IndexDef) {
		name2Idx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, c := range cols {
			name2Idx[c.Name] = int32(i)
			if c.Primary {
				pkNames = append(pkNames, c.Name)
			}
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: name2Idx,
			Indexes:       indexes,
		}
		if len(pkNames) > 0 {
			td.Pkey = &plan.PrimaryKeyDef{Names: pkNames, PkeyColName: pkNames[0]}
		} else {
			fakeCol := &plan.ColDef{
				Name:    catalog.FakePrimaryKeyColName,
				Primary: true,
				Hidden:  true,
				Typ:     plan.Type{Id: int32(types.T_uint64), NotNullable: true, AutoIncr: true},
				Default: &plan.Default{NullAbility: false},
			}
			// Place __mo_fake_pk_col immediately before __mo_rowid to match MO catalog layout.
			if len(td.Cols) > 0 && td.Cols[len(td.Cols)-1].Name == catalog.Row_ID {
				rowID := td.Cols[len(td.Cols)-1]
				td.Cols[len(td.Cols)-1] = fakeCol
				td.Cols = append(td.Cols, rowID)
			} else {
				td.Cols = append(td.Cols, fakeCol)
			}
			td.Name2ColIndex = make(map[string]int32, len(td.Cols))
			for i, c := range td.Cols {
				td.Name2ColIndex[c.Name] = int32(i)
			}
			td.Pkey = &plan.PrimaryKeyDef{
				Names:       []string{catalog.FakePrimaryKeyColName},
				PkeyColName: catalog.FakePrimaryKeyColName,
			}
		}
		ref := &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}

	// Register unique index table for r10_ig_t (id PK, u UNIQUE, x).
	registerTable("__mo_index_unique_r10_u", 992099, []*plan.ColDef{
		intCol(catalog.IndexTableIndexColName, true, false),
		intCol(catalog.IndexTablePrimaryColName, false, false),
		rowIDCol,
	}, nil)
	registerTable("r10_ig_t", 992001, []*plan.ColDef{
		intCol("id", true, false), intCol("u", false, false), intCol("x", false, false), rowIDCol,
	}, []*plan.IndexDef{{
		IndexName:      "u",
		TableExist:     true,
		Unique:         true,
		Parts:          []string{"u"},
		IndexTableName: "__mo_index_unique_r10_u",
	}})
	registerTable("__mo_index_unique_r10_uk_only", 992098, []*plan.ColDef{
		intCol(catalog.IndexTableIndexColName, true, false),
		{Name: catalog.IndexTablePrimaryColName, Typ: plan.Type{Id: int32(types.T_uint64), NotNullable: true}, Default: &plan.Default{NullAbility: false}},
		rowIDCol,
	}, nil)
	registerTable("r10_uk_only_t", 992006, []*plan.ColDef{
		intCol("u", false, true), intCol("x", false, false), rowIDCol,
	}, []*plan.IndexDef{{
		IndexName:      "u",
		TableExist:     true,
		Unique:         true,
		Parts:          []string{"u"},
		IndexTableName: "__mo_index_unique_r10_uk_only",
	}})
	registerTable("r10_pk_t", 992002, []*plan.ColDef{
		intCol("id", true, false), intCol("x", false, false), rowIDCol,
	}, nil)
	registerTable("r10_lut", 992003, []*plan.ColDef{
		intCol("x", true, false), intCol("ok", false, true), rowIDCol,
	}, nil)
	registerTable("r10_allowed", 992004, []*plan.ColDef{
		intCol("x", true, false), rowIDCol,
	}, nil)
	registerTable("r10_src", 992005, []*plan.ColDef{
		intCol("seq", true, false), intCol("id", false, false), intCol("u", false, false), intCol("x", false, false), rowIDCol,
	}, nil)

	registerMockUpdatableView(t, baseCtx, db, "r10_ig_v",
		"create view r10_ig_v as select id, u, x from r10_ig_t where coalesce((select a.ok from r10_lut a where a.x = r10_ig_t.x), 1) = 1 with check option",
		992101, []string{"id", "u", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r10_uk_only_v",
		"create view r10_uk_only_v as select u, x from r10_uk_only_t where coalesce((select a.ok from r10_lut a where a.x = r10_uk_only_t.x), 1) = 1 with check option",
		992107, []string{"u", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r10_pk_v",
		"create view r10_pk_v as select id, x from r10_pk_t where coalesce((select a.ok from r10_lut a where a.x = r10_pk_t.x), 1) = 1 with check option",
		992102, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r10_pk_v_in",
		"create view r10_pk_v_in as select id, x from r10_pk_t where x in (select x from r10_allowed) with check option",
		992103, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r10_pk_v_plain",
		"create view r10_pk_v_plain as select id, x from r10_pk_t where x > 0 with check option",
		992104, []string{"id", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r10_chain1",
		"create view r10_chain1 as select id, u, x from r10_ig_t where x in (select x from r10_allowed)",
		992105, []string{"id", "u", "x"})
	registerMockUpdatableView(t, baseCtx, db, "r10_chain2",
		"create view r10_chain2 as select id, u, x from r10_chain1 where coalesce((select a.ok from r10_lut a where a.x = r10_chain1.x), 1) = 1 with cascaded check option",
		992106, []string{"id", "u", "x"})

	hasDescendant := func(q *plan.Query, rootID, targetID int32) bool {
		seen := make(map[int32]bool)
		var walk func(int32) bool
		walk = func(id int32) bool {
			if id == targetID {
				return true
			}
			if id < 0 || int(id) >= len(q.Nodes) || seen[id] {
				return false
			}
			seen[id] = true
			n := q.Nodes[id]
			if n == nil {
				return false
			}
			for _, ch := range n.Children {
				if walk(ch) {
					return true
				}
			}
			return false
		}
		return walk(rootID)
	}

	filterHasIgnoreViewAssert := func(n *plan.Node) bool {
		if n == nil || n.NodeType != plan.Node_FILTER {
			return false
		}
		found := false
		var walk func(*plan.Expr)
		walk = func(e *plan.Expr) {
			if e == nil || found {
				return
			}
			if fn := e.GetF(); fn != nil {
				if fn.Func.GetObjName() == "assert" && len(fn.Args) == 3 {
					if lit := fn.Args[2].GetLit(); lit != nil && lit.GetSval() == "view_check_failed_ignore" {
						found = true
						return
					}
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
		}
		for _, f := range n.FilterList {
			walk(f)
		}
		return found
	}

	t.Run("R9-F1 INSERT IGNORE and ON DUPLICATE KEY IGNORE capture ordinal before subquery check join and restore before UPDATE_UNIQUE", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			sql         string
			wantKeys    int
			wantAsserts int
		}{
			{
				name:        "multi-key INSERT IGNORE scalar subquery witness",
				sql:         "insert ignore into r10_ig_v values (1, 101, 10), (1, 102, 20), (1, 103, 30)",
				wantKeys:    2,
				wantAsserts: 1,
			},
			{
				name:        "multi-key ON DUPLICATE KEY IGNORE scalar subquery witness",
				sql:         "insert into r10_ig_v values (1, 101, 10), (1, 102, 20), (1, 103, 30) on duplicate key ignore",
				wantKeys:    2,
				wantAsserts: 1,
			},
			{
				name:        "fake-PK single unique key INSERT IGNORE scalar subquery",
				sql:         "insert ignore into r10_uk_only_v values (10, 10), (10, 20), (10, 30)",
				wantKeys:    1,
				wantAsserts: 1,
			},
			{
				name:        "single-key PK-only INSERT IGNORE scalar subquery",
				sql:         "insert ignore into r10_pk_v values (1, 10), (1, 20), (1, 30)",
				wantKeys:    1,
				wantAsserts: 1,
			},
			{
				name:        "single-key PK-only ON DUPLICATE KEY IGNORE IN subquery",
				sql:         "insert into r10_pk_v_in values (1, 10), (1, 20) on duplicate key ignore",
				wantKeys:    1,
				wantAsserts: 1,
			},
			{
				name:        "ordered INSERT IGNORE SELECT ORDER BY seq",
				sql:         "insert ignore into r10_ig_v (id, u, x) select id, u, x from r10_src order by seq",
				wantKeys:    2,
				wantAsserts: 1,
			},
			{
				name:        "chained CASCADED two-subquery INSERT IGNORE",
				sql:         "insert ignore into r10_chain2 values (1, 101, 10), (1, 102, 20)",
				wantKeys:    2,
				wantAsserts: 2,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildMockPlanForSQL(t, ctx, tc.sql, false)
				require.NoError(t, err, tc.sql)
				q := p.GetQuery()
				require.Equal(t, tc.wantAsserts, countViewCheckAssertsByType(q, "view_check_failed_ignore"), tc.sql)
				require.Equal(t, 0, countViewCheckAssertsByType(q, "view_check_failed"), tc.sql)

				var windowIDs []int32
				var updateUniqueNode *plan.Node
				var checkFilters []int32
				var antiJoins []int32
				for _, n := range q.Nodes {
					if n == nil {
						continue
					}
					if n.NodeType == plan.Node_WINDOW {
						windowIDs = append(windowIDs, n.NodeId)
					}
					if n.NodeType == plan.Node_UPDATE_UNIQUE {
						updateUniqueNode = n
					}
					if filterHasIgnoreViewAssert(n) {
						checkFilters = append(checkFilters, n.NodeId)
					}
					if n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_ANTI {
						antiJoins = append(antiJoins, n.NodeId)
					}
					require.False(t, n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_DEDUP && n.OnDuplicateAction == plan.Node_IGNORE,
						"ordered subquery-checked IGNORE must use ANTI+SORT+UPDATE_UNIQUE, not unordered DEDUP in %s", tc.sql)
				}
				require.Len(t, windowIDs, 1, "expected exactly 1 source-ordinal WINDOW for %s", tc.sql)
				windowID := windowIDs[0]
				require.NotNil(t, updateUniqueNode, "expected UPDATE_UNIQUE first-winner admission node for %s", tc.sql)
				require.Len(t, updateUniqueNode.GetUpdateUniqueCtx().GetKeys(), tc.wantKeys, tc.sql)
				require.Len(t, checkFilters, tc.wantAsserts, tc.sql)
				require.Len(t, antiJoins, tc.wantKeys, tc.sql)

				// Find restoration SORT strictly above windowID and below updateUniqueNode.
				var restoreSort *plan.Node
				for _, n := range q.Nodes {
					if n == nil || n.NodeType != plan.Node_SORT {
						continue
					}
					if hasDescendant(q, updateUniqueNode.NodeId, n.NodeId) && hasDescendant(q, n.NodeId, windowID) {
						restoreSort = n
						break
					}
				}
				require.NotNil(t, restoreSort, "expected restoration SORT above WINDOW (node %d) and below UPDATE_UNIQUE (node %d) in %s", windowID, updateUniqueNode.NodeId, tc.sql)
				require.Len(t, restoreSort.OrderBy, 1, tc.sql)
				require.Equal(t, int32(types.T_int64), restoreSort.OrderBy[0].Expr.Typ.Id, tc.sql)

				// Every incoming view-check JOIN must sit ABOVE windowID and BELOW restoreSort.
				for _, filterID := range checkFilters {
					foundCheckJoin := false
					for _, n := range q.Nodes {
						if n == nil || n.NodeType != plan.Node_JOIN {
							continue
						}
						if hasDescendant(q, filterID, n.NodeId) && hasDescendant(q, n.NodeId, windowID) {
							foundCheckJoin = true
							break
						}
					}
					require.True(t, foundCheckJoin,
						"source-ordinal WINDOW (node %d) must precede incoming subquery check JOIN feeding filter (node %d) in %s",
						windowID, filterID, tc.sql)
					require.True(t, hasDescendant(q, restoreSort.NodeId, filterID),
						"restoration SORT (node %d) must sit above incoming check filter (node %d) in %s",
						restoreSort.NodeId, filterID, tc.sql)
				}
				// Every snapshot ANTI join must sit BELOW restoreSort.
				for _, antiID := range antiJoins {
					require.True(t, hasDescendant(q, restoreSort.NodeId, antiID),
						"restoration SORT (node %d) must sit above snapshot ANTI join (node %d) in %s",
						restoreSort.NodeId, antiID, tc.sql)
				}
			})
		}
	})

	t.Run("R9-F1 singleton and scalar-only INSERT IGNORE preserve zero-WINDOW fast paths", func(t *testing.T) {
		for _, sql := range []string{
			"insert ignore into r10_ig_v values (1, 101, 10)",
			"insert ignore into r10_pk_v values (1, 10)",
			"insert ignore into r10_pk_v_plain values (1, 10), (1, 20)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.NoError(t, err, sql)
			q := p.GetQuery()
			windows, sorts, updUniq := 0, 0, 0
			for _, n := range q.Nodes {
				if n == nil {
					continue
				}
				switch n.NodeType {
				case plan.Node_WINDOW:
					windows++
				case plan.Node_SORT:
					sorts++
				case plan.Node_UPDATE_UNIQUE:
					updUniq++
				}
			}
			require.Equal(t, 0, windows, "fast path should not allocate WINDOW for %s", sql)
			require.Equal(t, 0, sorts, "fast path should not allocate SORT for %s", sql)
			require.Equal(t, 0, updUniq, "fast path should not allocate UPDATE_UNIQUE for %s", sql)
		}
	})
}

func TestUpdatableViewR10cLikeCollationPreservation(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk bool) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Primary: pk,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: pk},
			Default: &plan.Default{NullAbility: !pk},
		}
	}
	varcharCol := func(name string) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Typ:     plan.Type{Id: int32(types.T_varchar), Width: 30},
			Default: &plan.Default{NullAbility: true},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Hidden: true,
		Typ:    plan.Type{Id: int32(types.T_Rowid)},
	}
	registerTable := func(name string, id uint64, createSQL string, cols []*plan.ColDef) {
		name2Idx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, c := range cols {
			name2Idx[c.Name] = int32(i)
			if c.Primary {
				pkNames = append(pkNames, c.Name)
			}
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemOrdinaryRel,
			Createsql:     createSQL,
			Cols:          cols,
			Name2ColIndex: name2Idx,
			Pkey:          &plan.PrimaryKeyDef{Names: pkNames, PkeyColName: pkNames[0]},
		}
		ref := &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}

	registerTable("r10c_t_ci", 993001,
		"CREATE TABLE r10c_t_ci (id INT PRIMARY KEY, s VARCHAR(30) COLLATE utf8mb4_0900_ai_ci, p VARCHAR(30) COLLATE utf8mb4_0900_ai_ci)",
		[]*plan.ColDef{intCol("id", true), varcharCol("s"), varcharCol("p"), rowIDCol})
	registerTable("r10c_t_cs", 993002,
		"CREATE TABLE r10c_t_cs (id INT PRIMARY KEY, s VARCHAR(30) COLLATE utf8mb4_0900_as_cs, p VARCHAR(30) COLLATE utf8mb4_0900_as_cs)",
		[]*plan.ColDef{intCol("id", true), varcharCol("s"), varcharCol("p"), rowIDCol})
	registerTable("r10c_t_tbl_cs", 993003,
		"CREATE TABLE r10c_t_tbl_cs (id INT PRIMARY KEY, s VARCHAR(30), p VARCHAR(30)) DEFAULT COLLATE utf8mb4_0900_as_cs",
		[]*plan.ColDef{intCol("id", true), varcharCol("s"), varcharCol("p"), rowIDCol})
	registerTable("r10c_aux", 993004,
		"CREATE TABLE r10c_aux (id INT PRIMARY KEY, pat VARCHAR(30) COLLATE utf8mb4_0900_ai_ci)",
		[]*plan.ColDef{intCol("id", true), varcharCol("pat"), rowIDCol})

	registerMockUpdatableView(t, baseCtx, db, "r10c_v_ci",
		"create view r10c_v_ci as select id, s as vcol, p as pcol from r10c_t_ci",
		993101, []string{"id", "vcol", "pcol"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_v_chain",
		"create view r10c_v_chain as select id, vcol as vcol2, pcol as pcol2 from r10c_v_ci",
		993102, []string{"id", "vcol2", "pcol2"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_v_comp",
		"create view r10c_v_comp as select id, concat(s, '') as vcol, p as pcol from r10c_t_ci",
		993103, []string{"id", "vcol", "pcol"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_v_sel_cs",
		"create view r10c_v_sel_cs as select id, (s collate utf8mb4_0900_as_cs) as sc from r10c_t_ci",
		993104, []string{"id", "sc"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_vc_ci",
		"create view r10c_vc_ci as select id, s, p from r10c_t_ci where s like p with check option",
		993105, []string{"id", "s", "p"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_vc_cs",
		"create view r10c_vc_cs as select id, s, p from r10c_t_cs where s like p with check option",
		993106, []string{"id", "s", "p"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_vc_tbl_cs",
		"create view r10c_vc_tbl_cs as select id, s, p from r10c_t_tbl_cs where s like p with check option",
		993107, []string{"id", "s", "p"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_vc_sub_cs",
		"create view r10c_vc_sub_cs as select id, s, p from r10c_t_cs where s like p and exists (select 1 from r10c_aux where id > 0) with check option",
		993108, []string{"id", "s", "p"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_vc_corr_cs",
		"create view r10c_vc_corr_cs as select id, s, p from r10c_t_cs where exists (select 1 from r10c_aux a where r10c_t_cs.s like a.pat) with check option",
		993109, []string{"id", "s", "p"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_vc_sub_ci",
		"create view r10c_vc_sub_ci as select id, s, p from r10c_t_ci where s like p and exists (select 1 from r10c_aux where id > 0) with check option",
		993110, []string{"id", "s", "p"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_vc_explicit_conflict",
		"create view r10c_vc_explicit_conflict as select id, vcol, pcol from r10c_v_ci where (vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs) with check option",
		993111, []string{"id", "vcol", "pcol"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_vc_explicit_override",
		"create view r10c_vc_explicit_override as select id, vcol, pcol from r10c_v_ci where (vcol collate utf8mb4_0900_as_cs) like pcol with check option",
		993112, []string{"id", "vcol", "pcol"})
	registerMockUpdatableView(t, baseCtx, db, "r10c_vc_lit_cs",
		"create view r10c_vc_lit_cs as select id, s, p from r10c_t_cs where 'A' like p with check option",
		993113, []string{"id", "s", "p"})

	findUnicodeCILikeFlags := func(q *plan.Query) []bool {
		var flags []bool
		var walk func(*plan.Expr)
		walk = func(e *plan.Expr) {
			if e == nil {
				return
			}
			if fn := e.GetF(); fn != nil {
				if fn.Func.GetObjName() == "_unicode_ci_like" && len(fn.Args) == 4 {
					if lit := fn.Args[3].GetLit(); lit != nil {
						flags = append(flags, lit.GetBval())
					}
				}
				for _, a := range fn.Args {
					walk(a)
				}
			}
		}
		for _, n := range q.Nodes {
			if n == nil {
				continue
			}
			for _, f := range n.FilterList {
				walk(f)
			}
			for _, p := range n.ProjectList {
				walk(p)
			}
			for _, o := range n.OnList {
				walk(o)
			}
			if actions := n.GetPreInsertUkCtx().GetOdkuActions(); actions != nil {
				for _, act := range actions.UpdateChecks {
					walk(act)
				}
				for _, act := range actions.InsertChecks {
					walk(act)
				}
			}
		}
		return flags
	}

	t.Run("explicit conflicting LIKE collations raise 1267 across view DML and stored predicates", func(t *testing.T) {
		for _, sql := range []string{
			"delete from r10c_v_ci where (vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
			"delete from r10c_v_ci where (vcol collate utf8mb4_0900_ai_ci) not like ('a' collate utf8mb4_0900_as_cs)",
			"delete from r10c_v_ci where ('a' collate utf8mb4_0900_as_cs) like (vcol collate utf8mb4_0900_ai_ci)",
			"delete a from r10c_v_ci as a where (a.vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
			"update r10c_v_ci set pcol = 'x' where (vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
			"delete from r10c_v_chain where (vcol2 collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
			"delete from r10c_v_comp where (vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
			"delete from r10c_v_sel_cs where (sc collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
			"insert into r10c_v_ci (id, vcol, pcol) values (1, 'A', 'a') on duplicate key update pcol = if((vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs), 'x', 'y')",
			"insert into r10c_vc_explicit_conflict values (1, 'a', 'a')",
			"delete from r10c_vc_explicit_conflict where id = 1",
			"delete v from r10c_v_ci v left join (select id, s as vcol from r10c_t_ci) r using (vcol) where (vcol collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
			"select a.id from r10c_t_ci a full join r10c_t_cs b using (s) where (s collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs)",
		} {
			_, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.Error(t, err, "expected 1267 Illegal mix of collations for %s", sql)
			require.Contains(t, err.Error(), "Illegal mix of collations", sql)
		}
	})

	t.Run("view SELECT explicit COLLATE marks column read-only and preserves as_cs in LIKE", func(t *testing.T) {
		p, err := buildMockPlanForSQL(t, ctx, "delete from r10c_v_sel_cs where sc like 'a'", false)
		require.NoError(t, err)
		flags := findUnicodeCILikeFlags(p.GetQuery())
		require.NotEmpty(t, flags, "SELECT-list COLLATE utf8mb4_0900_as_cs must emit 4-arg _unicode_ci_like")
		for _, f := range flags {
			require.True(t, f, "SELECT-list COLLATE utf8mb4_0900_as_cs must survive rewrite")
		}

		_, err = buildMockPlanForSQL(t, ctx, "update r10c_v_sel_cs set sc = 'b' where id = 1", false)
		require.Error(t, err, "collated view SELECT expression should not be directly updatable")
	})

	t.Run("explicit COLLATE override on view column survives in DELETE, UPDATE, and CHECK OPTION", func(t *testing.T) {
		for _, tc := range []struct {
			sql      string
			wantCS   bool
			minCount int
		}{
			{"delete from r10c_v_ci where (vcol collate utf8mb4_0900_as_cs) like pcol", true, 1},
			{"delete from r10c_v_ci where vcol like (pcol collate utf8mb4_0900_as_cs)", true, 1},
			{"delete from r10c_v_comp where (vcol collate utf8mb4_0900_as_cs) like 'a'", true, 1},
			{"insert into r10c_vc_explicit_override values (1, 'A', 'a')", true, 1},
		} {
			p, err := buildMockPlanForSQL(t, ctx, tc.sql, false)
			require.NoError(t, err, tc.sql)
			flags := findUnicodeCILikeFlags(p.GetQuery())
			require.GreaterOrEqual(t, len(flags), tc.minCount, "expected _unicode_ci_like(4-arg) for %s", tc.sql)
			for _, f := range flags {
				require.Equal(t, tc.wantCS, f, tc.sql)
			}
		}
	})

	t.Run("implicit declared 0900 collation survives scalar and subquery CHECK OPTION on INSERT and UPDATE", func(t *testing.T) {
		collectLikeFlagsInExpr := func(root *plan.Expr) []bool {
			var out []bool
			var walk func(*plan.Expr)
			walk = func(e *plan.Expr) {
				if e == nil {
					return
				}
				if fn := e.GetF(); fn != nil {
					if fn.Func.GetObjName() == "_unicode_ci_like" && len(fn.Args) == 4 {
						if lit := fn.Args[3].GetLit(); lit != nil {
							out = append(out, lit.GetBval())
						}
					}
					for _, a := range fn.Args {
						walk(a)
					}
				}
			}
			walk(root)
			return out
		}
		findViewCheckOnlyLikeFlags := func(q *plan.Query) []bool {
			var out []bool
			var walkForAssert func(*plan.Expr)
			walkForAssert = func(e *plan.Expr) {
				if e == nil {
					return
				}
				if fn := e.GetF(); fn != nil {
					if fn.Func.GetObjName() == "assert" && len(fn.Args) == 3 {
						if lit := fn.Args[2].GetLit(); lit != nil &&
							(lit.GetSval() == viewCheckFailedAssertType || lit.GetSval() == viewCheckFailedIgnoreAssertType) {
							out = append(out, collectLikeFlagsInExpr(fn.Args[0])...)
							return
						}
					}
					for _, a := range fn.Args {
						walkForAssert(a)
					}
				}
			}
			for _, n := range q.Nodes {
				if n == nil {
					continue
				}
				for _, f := range n.FilterList {
					walkForAssert(f)
				}
				for _, p := range n.ProjectList {
					walkForAssert(p)
				}
				if n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_MARK {
					for _, o := range n.OnList {
						out = append(out, collectLikeFlagsInExpr(o)...)
					}
					if len(n.Children) == 2 {
						right := n.Children[1]
						if right >= 0 && int(right) < len(q.Nodes) && q.Nodes[right] != nil {
							for _, f := range q.Nodes[right].FilterList {
								out = append(out, collectLikeFlagsInExpr(f)...)
							}
						}
					}
				}
			}
			return out
		}
		for _, tc := range []struct {
			name   string
			sql    string
			wantCS bool
		}{
			{"scalar INSERT ai_ci", "insert into r10c_vc_ci values (1, 'A', 'a')", false},
			{"scalar INSERT as_cs", "insert into r10c_vc_cs values (1, 'A', 'a')", true},
			{"scalar INSERT table default as_cs", "insert into r10c_vc_tbl_cs values (1, 'A', 'a')", true},
			{"scalar UPDATE as_cs", "update r10c_vc_cs set s = 'A' where id = 1", true},
			{"subquery INSERT ai_ci", "insert into r10c_vc_sub_ci values (1, 'A', 'a')", false},
			{"subquery INSERT as_cs", "insert into r10c_vc_sub_cs values (1, 'A', 'a')", true},
			{"subquery UPDATE as_cs (shifted projected slots)", "update r10c_vc_sub_cs set s = 'A' where id = 1", true},
			{"correlated subquery INSERT as_cs", "insert into r10c_vc_corr_cs values (1, 'A', 'a')", true},
			{"correlated subquery UPDATE as_cs", "update r10c_vc_corr_cs set s = 'A' where id = 1", true},
			{"plain literal LIKE declared as_cs column", "insert into r10c_vc_lit_cs values (1, 'a', 'a')", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildMockPlanForSQL(t, ctx, tc.sql, false)
				require.NoError(t, err, tc.sql)
				flags := findViewCheckOnlyLikeFlags(p.GetQuery())
				require.NotEmpty(t, flags, "expected _unicode_ci_like(4-arg) directly inside CHECK OPTION predicate for %s", tc.sql)
				for _, f := range flags {
					require.Equal(t, tc.wantCS, f, "wrong case-sensitivity flag in CHECK OPTION predicate for %s", tc.sql)
				}
			})
		}
	})
}

func TestUpdatableViewR10dRepeatedUpdateCapturedLikeCollation(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk bool) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: pk},
			Primary: pk,
			Default: &plan.Default{NullAbility: !pk},
		}
	}
	varcharCol := func(name string) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Typ:     plan.Type{Id: int32(types.T_varchar), Width: 8},
			Default: &plan.Default{NullAbility: true},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Typ:    plan.Type{Id: int32(types.T_Rowid), NotNullable: true},
		Hidden: true,
	}

	registerTable := func(name string, id uint64, createSQL string, cols []*plan.ColDef) {
		name2Idx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, col := range cols {
			name2Idx[col.Name] = int32(i)
			if col.Primary {
				pkNames = append(pkNames, col.Name)
			}
		}
		var pkey *plan.PrimaryKeyDef
		if len(pkNames) > 0 {
			pkey = &plan.PrimaryKeyDef{PkeyColName: pkNames[0], Names: pkNames}
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: name2Idx,
			Pkey:          pkey,
			Createsql:     createSQL,
		}
		ref := &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}

	registerTable("rc_t", 994001,
		"CREATE TABLE rc_t (id INT PRIMARY KEY, s_ci VARCHAR(8) COLLATE utf8mb4_0900_ai_ci, s_cs VARCHAR(8) COLLATE utf8mb4_0900_as_cs, pat VARCHAR(8) COLLATE utf8mb4_0900_ai_ci, hit INT)",
		[]*plan.ColDef{intCol("id", true), varcharCol("s_ci"), varcharCol("s_cs"), varcharCol("pat"), intCol("hit", false), rowIDCol})
	registerTable("rc_p", 994002,
		"CREATE TABLE rc_p (pat VARCHAR(8) COLLATE utf8mb4_0900_ai_ci)",
		[]*plan.ColDef{varcharCol("pat"), rowIDCol})

	registerMockUpdatableView(t, baseCtx, db, "rc_v",
		"create view rc_v as select id, s_ci as vci, s_cs as vcs, pat, hit from rc_t where hit = 9 or (id = 1 and hit = if(s_ci like pat, 1, 0)) or (id = 2 and hit = if(s_cs like pat, 1, 0)) with check option",
		994101, []string{"id", "vci", "vcs", "pat", "hit"})
	registerMockUpdatableView(t, baseCtx, db, "rc_v_perm",
		"create view rc_v_perm as select id, s_ci as vci, s_cs as vcs, pat, hit from rc_t where id > 0 with check option",
		994102, []string{"id", "vci", "vcs", "pat", "hit"})
	registerMockUpdatableView(t, baseCtx, db, "rc_v_base",
		"create view rc_v_base as select id, s_ci as vci, s_cs as vcs, pat, hit from rc_t where hit = 9 or (id = 1 and hit = if(s_ci like pat, 1, 0)) or (id = 2 and hit = if(s_cs like pat, 1, 0))",
		994103, []string{"id", "vci", "vcs", "pat", "hit"})
	registerMockUpdatableView(t, baseCtx, db, "rc_v_casc",
		"create view rc_v_casc as select id, vci, vcs, pat, hit from rc_v_base where id > 0 with cascaded check option",
		994104, []string{"id", "vci", "vcs", "pat", "hit"})

	// Inspect ONLY assignment MARK join predicates whose right subtree scans rc_p,
	// completely independent from rc_t scan filters and CHECK OPTION assertions.
	findAssignmentMarkLikeFlags := func(q *plan.Query) [][]bool {
		var subtreeScansTable func(nodeID int32, tbl string) bool
		subtreeScansTable = func(nodeID int32, tbl string) bool {
			if nodeID < 0 || int(nodeID) >= len(q.Nodes) || q.Nodes[nodeID] == nil {
				return false
			}
			n := q.Nodes[nodeID]
			if n.NodeType == plan.Node_TABLE_SCAN && n.TableDef != nil && n.TableDef.Name == tbl {
				return true
			}
			for _, c := range n.Children {
				if subtreeScansTable(c, tbl) {
					return true
				}
			}
			return false
		}
		collectExpr := func(e *plan.Expr) []bool {
			var out []bool
			var walk func(*plan.Expr)
			walk = func(cur *plan.Expr) {
				if cur == nil {
					return
				}
				if fn := cur.GetF(); fn != nil {
					if fn.Func.GetObjName() == "_unicode_ci_like" && len(fn.Args) == 4 {
						if lit := fn.Args[3].GetLit(); lit != nil {
							out = append(out, lit.GetBval())
						}
					}
					for _, a := range fn.Args {
						walk(a)
					}
				}
			}
			walk(e)
			return out
		}
		var perMark [][]bool
		for _, n := range q.Nodes {
			if n == nil || n.NodeType != plan.Node_JOIN || n.JoinType != plan.Node_MARK || len(n.Children) != 2 {
				continue
			}
			if !subtreeScansTable(n.Children[1], "rc_p") {
				continue
			}
			var flags []bool
			for _, o := range n.OnList {
				flags = append(flags, collectExpr(o)...)
			}
			right := q.Nodes[n.Children[1]]
			if right != nil {
				for _, f := range right.FilterList {
					flags = append(flags, collectExpr(f)...)
				}
			}
			perMark = append(perMark, flags)
		}
		return perMark
	}

	t.Run("dual-alias repeated UPDATE assignment MARK joins preserve opposite 0900 flags", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			sql      string
			wantPair [2]bool
		}{
			{
				name:     "exact R10c-F1 strict view",
				sql:      "update rc_v a join rc_v b on b.id = a.id + 1 set a.hit = if(exists(select 1 from rc_p r where a.vci like r.pat), 1, 0), b.hit = if(exists(select 1 from rc_p r where b.vcs like r.pat), 1, 0) where a.id = 1",
				wantPair: [2]bool{false, true},
			},
			{
				name:     "permissive view",
				sql:      "update rc_v_perm a join rc_v_perm b on b.id = a.id + 1 set a.hit = if(exists(select 1 from rc_p r where a.vci like r.pat), 1, 0), b.hit = if(exists(select 1 from rc_p r where b.vcs like r.pat), 1, 0) where a.id = 1",
				wantPair: [2]bool{false, true},
			},
			{
				name:     "chained CASCADED view",
				sql:      "update rc_v_casc a join rc_v_casc b on b.id = a.id + 1 set a.hit = if(exists(select 1 from rc_p r where a.vci like r.pat), 1, 0), b.hit = if(exists(select 1 from rc_p r where b.vcs like r.pat), 1, 0) where a.id = 1",
				wantPair: [2]bool{false, true},
			},
			{
				name:     "cross-alias outer references inside assignment subqueries",
				sql:      "update rc_v_perm a join rc_v_perm b on b.id = a.id + 1 set a.hit = if(exists(select 1 from rc_p r where b.vcs like r.pat), 1, 0), b.hit = if(exists(select 1 from rc_p r where a.vci like r.pat), 1, 0) where a.id = 1",
				wantPair: [2]bool{true, false},
			},
			{
				name:     "reversed plain-text literal LIKE captured outer column",
				sql:      "update rc_v_perm a join rc_v_perm b on b.id = a.id + 1 set a.hit = if(exists(select 1 from rc_p r where 'A' like a.vci), 1, 0), b.hit = if(exists(select 1 from rc_p r where 'A' like b.vcs), 1, 0) where a.id = 1",
				wantPair: [2]bool{false, true},
			},
			{
				name:     "NOT LIKE inside assignment subqueries",
				sql:      "update rc_v_perm a join rc_v_perm b on b.id = a.id + 1 set a.hit = if(exists(select 1 from rc_p r where a.vci not like r.pat), 1, 0), b.hit = if(exists(select 1 from rc_p r where b.vcs not like r.pat), 1, 0) where a.id = 1",
				wantPair: [2]bool{false, true},
			},
			{
				name:     "explicit COLLATE overrides beat declared column collations",
				sql:      "update rc_v_perm a join rc_v_perm b on b.id = a.id + 1 set a.hit = if(exists(select 1 from rc_p r where (a.vci collate utf8mb4_0900_as_cs) like r.pat), 1, 0), b.hit = if(exists(select 1 from rc_p r where (b.vcs collate utf8mb4_0900_ai_ci) like r.pat), 1, 0) where a.id = 1",
				wantPair: [2]bool{true, false},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p, err := buildMockPlanForSQL(t, ctx, tc.sql, false)
				require.NoError(t, err, tc.sql)
				marks := findAssignmentMarkLikeFlags(p.GetQuery())
				require.Len(t, marks, 2, "expected 2 assignment MARK joins for %s", tc.sql)
				require.Equal(t, []bool{tc.wantPair[0]}, marks[0], "role A assignment MARK join mismatch for %s", tc.sql)
				require.Equal(t, []bool{tc.wantPair[1]}, marks[1], "role B assignment MARK join mismatch for %s", tc.sql)
			})
		}
	})

	t.Run("UPDATE IGNORE assignment MARK joins and explicit 1267 conflict", func(t *testing.T) {
		p, err := buildMockPlanForSQL(t, ctx,
			"update ignore rc_v a join rc_v b on b.id = a.id + 1 set a.hit = if(exists(select 1 from rc_p r where a.vci like r.pat), 1, 0), b.hit = if(exists(select 1 from rc_p r where b.vcs like r.pat), 0, 1) where a.id = 1",
			false)
		require.NoError(t, err)
		marks := findAssignmentMarkLikeFlags(p.GetQuery())
		require.Len(t, marks, 2)
		require.Equal(t, []bool{false}, marks[0])
		require.Equal(t, []bool{true}, marks[1])

		_, err = buildMockPlanForSQL(t, ctx,
			"update rc_v_perm a join rc_v_perm b on b.id = a.id + 1 set a.hit = if(exists(select 1 from rc_p r where (a.vci collate utf8mb4_0900_ai_ci) like (r.pat collate utf8mb4_0900_as_cs)), 1, 0), b.hit = 0 where a.id = 1",
			false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "Illegal mix of collations")
	})

	t.Run("captured role slot bounds and provenance safety via declared0900ColumnCollation", func(t *testing.T) {
		builder := NewQueryBuilder(plan.Query_SELECT, ctx, false, true)
		rcT := baseCtx.tables["rc_t"]
		scanID := builder.appendNode(&plan.Node{
			NodeType:    plan.Node_TABLE_SCAN,
			TableDef:    rcT,
			BindingTags: []int32{11},
		}, nil)
		outerCtx := NewBindContext(builder, nil)
		outerCtx.bindingByTag[11] = &Binding{tag: 11, nodeId: scanID, table: "rc_t"}

		src := newRepeatedUpdateSource(&plan.Node{
			ProjectList: []*plan.Expr{
				makePlan2Int32ConstExprWithType(1),
				GetColExpr(plan.Type{Id: int32(types.T_varchar)}, 11, 2), // s_cs (utf8mb4_0900_as_cs)
				nil,
			},
		})
		role := src.newRole(71, 3)
		role.inputs = []int{0, 1, 99, 2}
		outerCtx.repeatedUpdateRole = role

		innerCtx := NewBindContext(builder, outerCtx)
		binder := &baseBinder{builder: builder, ctx: innerCtx, sysCtx: t.Context()}
		corr := func(tag, pos int32) *plan.Expr {
			return &plan.Expr{Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{RelPos: tag, ColPos: pos, Depth: 1}}}
		}

		require.Equal(t, "", binder.declared0900ColumnCollation(corr(72, 4)))                   // mismatched role tag
		require.Equal(t, "", binder.declared0900ColumnCollation(corr(71, 2)))                   // colPos < oldWidth
		require.Equal(t, "", binder.declared0900ColumnCollation(corr(71, 3)))                   // non-Col project expr
		require.Equal(t, "utf8mb4_0900_as_cs", binder.declared0900ColumnCollation(corr(71, 4))) // valid captured direct Col
		require.Equal(t, "", binder.declared0900ColumnCollation(corr(71, 5)))                   // sourcePos out of range
		require.Equal(t, "", binder.declared0900ColumnCollation(corr(71, 6)))                   // nil project expr

		// Depth-2 nested subquery context resolves captured role on grandparent context.
		deepCtx := NewBindContext(builder, innerCtx)
		deepBinder := &baseBinder{builder: builder, ctx: deepCtx, sysCtx: t.Context()}
		require.Equal(t, "utf8mb4_0900_as_cs", deepBinder.declared0900ColumnCollation(corr(71, 4)))

		// Nil role source safety.
		outerCtx.repeatedUpdateRole = &repeatedUpdateRole{tag: 71, oldWidth: 3}
		require.Equal(t, "", binder.declared0900ColumnCollation(corr(71, 4)))
	})
}

func TestUpdatableViewR11StarViewAdditiveBaseSchema(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk, nullable bool, defExpr *plan.Expr) *plan.ColDef {
		return &plan.ColDef{
			Name:    name,
			Primary: pk,
			Typ:     plan.Type{Id: int32(types.T_int32), NotNullable: !nullable},
			Default: &plan.Default{NullAbility: nullable, Expr: defExpr},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Hidden: true,
		Typ:    plan.Type{Id: int32(types.T_Rowid)},
	}
	registerTable := func(name string, id uint64, cols []*plan.ColDef) *plan.TableDef {
		name2Idx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, c := range cols {
			name2Idx[c.Name] = int32(i)
			if c.Primary {
				pkNames = append(pkNames, c.Name)
			}
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: name2Idx,
			Pkey:          &plan.PrimaryKeyDef{Names: pkNames, PkeyColName: pkNames[0]},
		}
		ref := &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
		return td
	}
	registerStarView := func(name, ddl string, id uint64, colNames []string, starSourceCols []string) {
		vd := ViewData{
			Stmt:                    ddl,
			DefaultDatabase:         db,
			RightJoinUsingStarOrder: true,
			IntegerCastDiagnostics:  true,
			FreshEpochSemantics:     true,
		}
		raw, err := json.Marshal(vd)
		require.NoError(t, err)
		if len(starSourceCols) > 0 {
			var m map[string]any
			require.NoError(t, json.Unmarshal(raw, &m))
			m["star_source_cols"] = starSourceCols
			raw, err = json.Marshal(m)
			require.NoError(t, err)
		}
		cols := make([]*plan.ColDef, 0, len(colNames))
		name2Idx := make(map[string]int32, len(colNames))
		for i, cn := range colNames {
			name2Idx[cn] = int32(i)
			cols = append(cols, &plan.ColDef{Name: cn, Typ: plan.Type{Id: int32(types.T_int32)}})
		}
		td := &plan.TableDef{
			TblId:         id,
			DbName:        db,
			Name:          name,
			TableType:     catalog.SystemViewRel,
			Cols:          cols,
			Name2ColIndex: name2Idx,
			ViewSql:       &plan.ViewDef{View: string(raw)},
		}
		ref := &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}

	// Base table starts with (id, x) at view creation time.
	registerTable("r11_t", 995001, []*plan.ColDef{
		intCol("id", true, false, nil),
		intCol("x", false, true, nil),
		rowIDCol,
	})
	registerStarView("r11_v_exp", "create view r11_v_exp as select id, x from r11_t where x > 0 with check option", 995101, []string{"id", "x"}, nil)
	registerStarView("r11_v_star", "create view r11_v_star as select * from r11_t where x > 0 with check option", 995102, []string{"id", "x"}, nil)
	registerStarView("r11_v_qstar", "create view r11_v_qstar as select r11_t.* from r11_t where x > 0 with check option", 995103, []string{"id", "x"}, nil)
	registerStarView("r11_v_mix", "create view r11_v_mix as select id as id_copy, r11_t.*, x + 1 as x1 from r11_t", 995104, []string{"id_copy", "id", "x", "x1"}, nil)
	registerStarView("r11_v_chain", "create view r11_v_chain as select * from r11_v_star where x < 100 with cascaded check option", 995105, []string{"id", "x"}, nil)
	registerStarView("r11_v_cols", "create view r11_v_cols (cid, cx) as select * from r11_t where x > 0 with check option", 995106, []string{"cid", "cx"}, []string{"id", "x"})
	registerStarView("r11_v_cols_legacy", "create view r11_v_cols_legacy (cid, cx) as select * from r11_t", 995107, []string{"cid", "cx"}, nil)

	// Verify DDL builder persists star_source_cols strictly for single-source star views
	// (including plain SELECT * and explicit-column-list star views), and omits it for
	// explicit non-star views and multi-table JOIN views.
	t.Run("DDL builder freezes star_source_cols strictly for single-source star views", func(t *testing.T) {
		p, err := buildMockPlanForSQL(t, ctx, "create view r11_ddl_cols (cid, cx) as select * from r11_t where x > 0 with check option", false)
		require.NoError(t, err)
		var vd map[string]any
		require.NoError(t, json.Unmarshal([]byte(p.GetDdl().GetCreateView().GetTableDef().GetViewSql().GetView()), &vd))
		require.Equal(t, []any{"id", "x"}, vd["star_source_cols"])

		pPlain, err := buildMockPlanForSQL(t, ctx, "create view r11_ddl_star as select * from r11_t where x > 0 with check option", false)
		require.NoError(t, err)
		var vdPlain map[string]any
		require.NoError(t, json.Unmarshal([]byte(pPlain.GetDdl().GetCreateView().GetTableDef().GetViewSql().GetView()), &vdPlain))
		require.Equal(t, []any{"id", "x"}, vdPlain["star_source_cols"])

		pExp, err := buildMockPlanForSQL(t, ctx, "create view r11_ddl_exp as select id, x from r11_t", false)
		require.NoError(t, err)
		var vdExp map[string]any
		require.NoError(t, json.Unmarshal([]byte(pExp.GetDdl().GetCreateView().GetTableDef().GetViewSql().GetView()), &vdExp))
		_, hasExp := vdExp["star_source_cols"]
		require.False(t, hasExp, "non-star view must omit star_source_cols")

		pJoin, err := buildMockPlanForSQL(t, ctx, "create view r11_ddl_join as select a.* from r11_t a join r11_t b on a.id = b.id", false)
		require.NoError(t, err)
		var vdJoin map[string]any
		require.NoError(t, json.Unmarshal([]byte(pJoin.GetDdl().GetCreateView().GetTableDef().GetViewSql().GetView()), &vdJoin))
		_, hasJoin := vdJoin["star_source_cols"]
		require.False(t, hasJoin, "multi-table JOIN star view must omit star_source_cols")
	})

	t.Run("legacy renamed star view without star_source_cols refuses writes even on unchanged schema", func(t *testing.T) {
		// Unchanged 2-col table: legacy read still works, but writes conservatively refuse (ErrBadView).
		pSel, err := buildMockPlanForSQL(t, ctx, "select * from r11_v_cols_legacy", false)
		require.NoError(t, err)
		require.Equal(t, []string{"cid", "cx"}, pSel.GetQuery().GetHeadings())

		_, err = buildMockPlanForSQL(t, ctx, "update r11_v_cols_legacy set cx = 99 where cid = 1", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)
		_, err = buildMockPlanForSQL(t, ctx, "delete from r11_v_cols_legacy where cid = 1", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)
	})

	// Simulate additive base-table evolution: ADD COLUMN extra_first INT NULL FIRST, ADD COLUMN extra INT NULL, ADD COLUMN extra_def INT NOT NULL DEFAULT 7.
	registerTable("r11_t", 995001, []*plan.ColDef{
		intCol("extra_first", false, true, nil),
		intCol("id", true, false, nil),
		intCol("x", false, true, nil),
		intCol("extra", false, true, nil),
		intCol("extra_def", false, false, makePlan2Int32ConstExprWithType(7)),
		rowIDCol,
	})

	t.Run("read, DDL, and write share identical frozen projection after additive base columns (including FIRST)", func(t *testing.T) {
		// Read path matches frozen 2-column schema for both plain star and explicit-column-list star views.
		for _, tc := range []struct {
			view string
			want []string
		}{
			{"r11_v_exp", []string{"id", "x"}},
			{"r11_v_star", []string{"id", "x"}},
			{"r11_v_qstar", []string{"id", "x"}},
			{"r11_v_chain", []string{"id", "x"}},
			{"r11_v_cols", []string{"cid", "cx"}},
		} {
			pSel, err := buildMockPlanForSQL(t, ctx, "select * from "+tc.view, false)
			require.NoError(t, err, tc.view)
			require.Equal(t, tc.want, pSel.GetQuery().GetHeadings(), "SELECT * headings mismatch for %s", tc.view)
		}

		// INSERT INTO star_view SELECT * FROM star_view and joined self-DELETE on renamed star view both succeed.
		for _, sql := range []string{
			"insert into r11_v_star select * from r11_v_star where id = 99",
			"delete a from r11_v_cols a join r11_v_cols b on a.cid = b.cid",
		} {
			p, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.NoError(t, err, sql)
			require.NotNil(t, p.GetQuery(), sql)
		}

		// Creating a child SELECT * WITH CHECK OPTION view over frozen star view freezes 2 cols (not 5)
		// and rejects selecting newly added hidden column `extra`.
		pChild, err := buildMockPlanForSQL(t, ctx, "create view r11_v_child_star as select * from r11_v_star where x > 5 with check option", false)
		require.NoError(t, err)
		childCols := visibleColsOfTableDef(pChild.GetDdl().GetCreateView().GetTableDef())
		require.Len(t, childCols, 2)
		require.Equal(t, "id", childCols[0].Name)
		require.Equal(t, "x", childCols[1].Name)

		_, err = buildMockPlanForSQL(t, ctx, "create view r11_v_bad_extra as select id, extra from r11_v_star where x > 5 with check option", false)
		require.Error(t, err, "added base column must not leak into child view over frozen star view")

		for _, v := range []string{"r11_v_exp", "r11_v_star", "r11_v_qstar", "r11_v_chain"} {
			for _, sql := range []string{
				"insert into " + v + " values (1, 10)",
				"insert into " + v + " (id, x) values (2, 20)",
				"replace into " + v + " values (1, 15)",
				"insert into " + v + " values (1, 10) on duplicate key update x = x + 1",
				"update " + v + " set x = 25 where id = 1",
				"delete from " + v + " where id = 1",
			} {
				p, err := buildMockPlanForSQL(t, ctx, sql, false)
				require.NoError(t, err, "%s on %s", sql, v)
				require.NotNil(t, p.GetQuery(), "%s on %s", sql, v)
			}
			// Newly added base columns stay hidden from the frozen view namespace.
			for _, badSQL := range []string{
				"insert into " + v + " (id, x, extra) values (3, 30, 1)",
				"update " + v + " set extra = 1 where id = 1",
				"delete from " + v + " where extra is null",
			} {
				_, err := buildMockPlanForSQL(t, ctx, badSQL, false)
				require.Error(t, err, badSQL)
			}
		}

		// Explicit-column-list star view with persisted star_source_cols survives ADD COLUMN FIRST.
		for _, sql := range []string{
			"insert into r11_v_cols values (1, 10)",
			"update r11_v_cols set cx = 20 where cid = 1",
			"delete from r11_v_cols where cid = 1",
		} {
			p, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.NoError(t, err, sql)
			require.NotNil(t, p.GetQuery(), sql)
		}

		// Mixed star + derived view remains updatable on direct column x and rejects derived x1 / duplicate INSERT.
		p, err := buildMockPlanForSQL(t, ctx, "update r11_v_mix set x = 30 where id = 1", false)
		require.NoError(t, err)
		require.NotNil(t, p.GetQuery())
		_, err = buildMockPlanForSQL(t, ctx, "update r11_v_mix set x1 = 5 where id = 1", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_UPDATABLE_TABLE)
		_, err = buildMockPlanForSQL(t, ctx, "insert into r11_v_mix (id, x) values (1, 10)", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)

		// Creating a new explicit WITH CHECK OPTION view over the frozen star view succeeds.
		_, err = buildMockPlanForSQL(t, ctx, "create view r11_v_over_star as select id, x from r11_v_star where x > 5 with check option", false)
		require.NoError(t, err)

		// Legacy renamed star view without star_source_cols still rejects safely on base count drift.
		_, err = buildMockPlanForSQL(t, ctx, "delete from r11_v_cols_legacy where cid = 1", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)
	})

	t.Run("reordered underlying view keeps read and write bound to identical source columns", func(t *testing.T) {
		registerTable("r11_ord_t", 995003, []*plan.ColDef{
			intCol("id", true, false, nil),
			intCol("a", false, true, nil),
			intCol("b", false, true, nil),
			rowIDCol,
		})
		// v1 initially exposes (id, a, b); v2(k,p,q) freezes star_source_cols=[id,a,b]; w filters p > 0.
		// Then v1 is altered to (id, b, a).
		registerStarView("r11_ord_v1", "create view r11_ord_v1 as select id, b, a from r11_ord_t", 995301, []string{"id", "b", "a"}, nil)
		registerStarView("r11_ord_v2", "create view r11_ord_v2 (k, p, q) as select * from r11_ord_v1", 995302, []string{"k", "p", "q"}, []string{"id", "a", "b"})
		registerStarView("r11_ord_w", "create view r11_ord_w as select * from r11_ord_v2 where p > 0 with cascaded check option", 995303, []string{"k", "p", "q"}, []string{"k", "p", "q"})

		findScanGTColNames := func(q *plan.Query) []string {
			var cols []string
			var walk func(*plan.TableDef, *plan.Expr)
			walk = func(td *plan.TableDef, e *plan.Expr) {
				if e == nil {
					return
				}
				if fn := e.GetF(); fn != nil {
					if fn.Func.GetObjName() == ">" && len(fn.Args) == 2 {
						if c := fn.Args[0].GetCol(); c != nil && td != nil && int(c.ColPos) >= 0 && int(c.ColPos) < len(td.Cols) {
							cols = append(cols, td.Cols[c.ColPos].Name)
						}
					}
					for _, a := range fn.Args {
						walk(td, a)
					}
				}
			}
			for _, n := range q.Nodes {
				if n != nil && n.NodeType == plan.Node_TABLE_SCAN && n.TableDef != nil && n.TableDef.Name == "r11_ord_t" {
					for _, f := range n.FilterList {
						walk(n.TableDef, f)
					}
				}
			}
			return cols
		}

		pSel, err := buildMockPlanForSQL(t, ctx, "select k from r11_ord_w", false)
		require.NoError(t, err)
		pDel, err := buildMockPlanForSQL(t, ctx, "delete from r11_ord_w", false)
		require.NoError(t, err)
		// Assert actual scanned column name (not just ColPos, which optimizer column pruning can re-index).
		require.Equal(t, []string{"a"}, findScanGTColNames(pSel.GetQuery()), "SELECT k FROM w must filter on column a, not b")
		require.Equal(t, []string{"a"}, findScanGTColNames(pDel.GetQuery()), "DELETE FROM w must filter on column a, not b")
	})

	t.Run("additive NOT NULL column without default blocks INSERT but allows UPDATE and DELETE", func(t *testing.T) {
		registerTable("r11_t_req", 995002, []*plan.ColDef{
			intCol("id", true, false, nil),
			intCol("x", false, true, nil),
			intCol("req", false, false, nil),
			rowIDCol,
		})
		registerStarView("r11_v_req_exp", "create view r11_v_req_exp as select id, x from r11_t_req", 995201, []string{"id", "x"}, nil)
		registerStarView("r11_v_req_star", "create view r11_v_req_star as select * from r11_t_req", 995202, []string{"id", "x"}, nil)

		for _, v := range []string{"r11_v_req_exp", "r11_v_req_star"} {
			_, err := buildMockPlanForSQL(t, ctx, "insert into "+v+" values (1, 10)", false)
			assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)
			_, err = buildMockPlanForSQL(t, ctx, "update "+v+" set x = 20 where id = 1", false)
			require.NoError(t, err, v)
			_, err = buildMockPlanForSQL(t, ctx, "delete from "+v+" where id = 1", false)
			require.NoError(t, err, v)
		}
	})

	t.Run("genuinely dropped original column, legacy equal-width swap, and malformed star_source_cols return errors", func(t *testing.T) {
		// Drop x and add y: column count stays 2, but original frozen column x is missing.
		registerTable("r11_t", 995001, []*plan.ColDef{
			intCol("id", true, false, nil),
			intCol("y", false, true, nil),
			rowIDCol,
		})
		for _, v := range []string{"r11_v_exp", "r11_v_star", "r11_v_qstar", "r11_v_chain", "r11_v_cols", "r11_v_cols_legacy", "r11_v_mix"} {
			_, err := buildMockPlanForSQL(t, ctx, "delete from "+v, false)
			require.Error(t, err, v)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), "%s: %v", v, err)
		}
		// Read path also rejects dropped column on frozen star views (never silently serves y as x).
		for _, v := range []string{"r11_v_star", "r11_v_qstar", "r11_v_cols"} {
			_, err := buildMockPlanForSQL(t, ctx, "select * from "+v, false)
			require.Error(t, err, "SELECT * FROM %s must reject dropped original column x", v)
		}

		// Malformed non-empty star_source_cols (wrong length or blank entry) must never silently degrade.
		registerStarView("r11_v_bad_arr", "create view r11_v_bad_arr (cid, cx) as select * from r11_t", 995297, []string{"cid", "cx"}, []string{"id"})
		registerStarView("r11_v_blank_arr", "create view r11_v_blank_arr (cid, cx) as select * from r11_t", 995298, []string{"cid", "cx"}, []string{"id", " "})
		for _, v := range []string{"r11_v_bad_arr", "r11_v_blank_arr"} {
			_, err := buildMockPlanForSQL(t, ctx, "delete from "+v, false)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), "%s delete: %v", v, err)
			_, err = buildMockPlanForSQL(t, ctx, "select * from "+v, false)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), "%s select: %v", v, err)
		}

		// Malformed stored schema (non-star count exceeds storedCols) also returns ErrBadView.
		registerStarView("r11_v_bad_count", "create view r11_v_bad_count as select id, * from r11_t", 995299, []string{"id"}, nil)
		_, err := buildMockPlanForSQL(t, ctx, "delete from r11_v_bad_count", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)
	})

	t.Run("restore and clone replay freezes star_source_cols and refuses broken replacement columns", func(t *testing.T) {
		// Widened table: replay with persisted star_source_cols=[id,x] succeeds without 1353 and preserves [id,x].
		registerTable("r11_t", 995001, []*plan.ColDef{
			intCol("extra_first", false, true, nil),
			intCol("id", true, false, nil),
			intCol("x", false, true, nil),
			rowIDCol,
		})
		rcWidened := &r11RestoreStarMockContext{crossDBMockContext: ctx, starCols: []string{"id", "x"}}
		pOk, err := buildMockPlanForSQL(t, rcWidened, "create view r11_restored_cols (cid, cx) as select * from r11_t where x > 0 with check option", false)
		require.NoError(t, err)
		restoredCols := visibleColsOfTableDef(pOk.GetDdl().GetCreateView().GetTableDef())
		require.Len(t, restoredCols, 2)
		var vd map[string]any
		require.NoError(t, json.Unmarshal([]byte(pOk.GetDdl().GetCreateView().GetTableDef().GetViewSql().GetView()), &vd))
		require.Equal(t, []any{"id", "x"}, vd["star_source_cols"])

		// Legacy restore (no star_source_cols) must NOT fabricate fresh star_source_cols.
		registerTable("r11_t", 995001, []*plan.ColDef{
			intCol("id", true, false, nil),
			intCol("y", false, true, nil),
			rowIDCol,
		})
		rcLegacy := &r11RestoreStarMockContext{crossDBMockContext: ctx, starCols: nil}
		pLeg, err := buildMockPlanForSQL(t, rcLegacy, "create view r11_restored_legacy (cid, cx) as select * from r11_t", false)
		require.NoError(t, err)
		var vdLeg map[string]any
		require.NoError(t, json.Unmarshal([]byte(pLeg.GetDdl().GetCreateView().GetTableDef().GetViewSql().GetView()), &vdLeg))
		_, hasLegStar := vdLeg["star_source_cols"]
		require.False(t, hasLegStar, "legacy restore without star_source_cols must not fabricate star_source_cols")

		// Broken replacement table (id, y): replay with persisted star_source_cols=[id,x] MUST fail on both DDL and dependency collection!
		rcBroken := &r11RestoreStarMockContext{crossDBMockContext: ctx, starCols: []string{"id", "x"}}
		_, err = buildMockPlanForSQL(t, rcBroken, "create view r11_restored_broken (cid, cx) as select * from r11_t", false)
		require.Error(t, err, "restore/clone must reject dropped original column x instead of rebinding to y")

		stmts, parseErr := parsers.Parse(t.Context(), dialect.MYSQL, "create view r11_restored_broken (cid, cx) as select * from r11_t", 1)
		require.NoError(t, parseErr)
		defer func() {
			for _, s := range stmts {
				s.Free()
			}
		}()
		_, depErr := CollectRestoreViewDependencies(rcBroken, stmts[0].(*tree.CreateView), nil, nil)
		require.Error(t, depErr, "CollectRestoreViewDependencies must reject dropped original column x")
	})
}

type r11RootSQLMockContext struct {
	*crossDBMockContext
	rootSQL string
}

func (c *r11RootSQLMockContext) GetRootSql() string {
	return c.rootSQL
}

type r11RestoreStarMockContext struct {
	*crossDBMockContext
	starCols          []string
	fromLegacyCatalog bool
	rootSQL           string
}

func (c *r11RestoreStarMockContext) GetRootSql() string {
	return c.rootSQL
}

func (c *r11RestoreStarMockContext) GetRestoreViewStarSourceCols() ([]string, bool) {
	return append([]string(nil), c.starCols...), true
}

func (c *r11RestoreStarMockContext) GetRestoreViewStarSourceColsFromLegacyCatalog() bool {
	return c.fromLegacyCatalog
}

func TestUpdatableViewR11cFrozenStarBoundaries(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()
	registerObj := func(name string, id uint64, td *plan.TableDef) {
		td.DbName = db
		ref := &plan.ObjectRef{Obj: int64(id), SchemaName: db, ObjName: name}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}
	intCol := func(name string, pk, nullable bool) *plan.ColDef {
		return &plan.ColDef{
			Name:       name,
			OriginName: name,
			Typ:        plan.Type{Id: int32(types.T_int32), Width: 32, NotNullable: !nullable},
			Primary:    pk,
			Default:    &plan.Default{NullAbility: nullable},
		}
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Hidden: true,
		Typ:    plan.Type{Id: int32(types.T_Rowid), Width: 24, NotNullable: true},
	}
	registerTable := func(name string, id uint64, cols []*plan.ColDef) {
		colIdx := make(map[string]int32, len(cols))
		var pkNames []string
		for i, c := range cols {
			colIdx[c.Name] = int32(i)
			if c.Primary {
				pkNames = append(pkNames, c.Name)
			}
		}
		td := &plan.TableDef{
			Name:          name,
			DbName:        db,
			TblId:         id,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: colIdx,
		}
		if len(pkNames) > 0 {
			td.Pkey = &plan.PrimaryKeyDef{
				PkeyColName: pkNames[0],
				Names:       pkNames,
			}
		}
		registerObj(name, id, td)
	}
	registerStarView := func(name, ddl string, id uint64, colNames []string, starSourceCols []string) {
		m := map[string]any{
			"Stmt":                        ddl,
			"DefaultDatabase":             db,
			"right_join_using_star_order": true,
			"integer_cast_diagnostics":    true,
			"fresh_epoch_semantics":       true,
		}
		if len(starSourceCols) > 0 {
			m["star_source_cols"] = starSourceCols
		}
		raw, err := json.Marshal(m)
		require.NoError(t, err)
		cols := make([]*plan.ColDef, 0, len(colNames))
		colIdx := make(map[string]int32, len(colNames))
		for i, c := range colNames {
			cols = append(cols, intCol(c, false, true))
			colIdx[c] = int32(i)
		}
		registerObj(name, id, &plan.TableDef{
			Name:          name,
			DbName:        db,
			TblId:         id,
			TableType:     catalog.SystemViewRel,
			Cols:          cols,
			Name2ColIndex: colIdx,
			ViewSql:       &plan.ViewDef{View: string(raw)},
		})
	}

	t.Run("B1 bare star rewrite qualifies source columns so SP locals cannot shadow them", func(t *testing.T) {
		registerTable("r11c_t", 996001, []*plan.ColDef{
			intCol("id", true, false),
			intCol("x", false, true),
			rowIDCol,
		})
		registerTable("r11c_copied", 996002, []*plan.ColDef{
			intCol("cid", true, false),
			intCol("cx", false, true),
			rowIDCol,
		})
		registerStarView("r11c_v_alias", "create view r11c_v_alias (cid, cx) as select * from r11c_t as s", 996101, []string{"cid", "cx"}, []string{"id", "x"})
		registerStarView("r11c_v_plain", "create view r11c_v_plain (cid, cx) as select * from r11c_t", 996102, []string{"cid", "cx"}, []string{"id", "x"})

		scopes := []map[string]interface{}{{"x": int64(99), "s": int64(88)}}
		spCtx := context.WithValue(context.WithValue(ctx.GetContext(), defines.InSp{}, true), defines.VarScopeKey{}, &scopes)
		savedCtx := ctx.GetContext()
		ctx.SetContext(spCtx)
		defer ctx.SetContext(savedCtx)

		hasVarRef := func(q *plan.Query) bool {
			found := false
			var walk func(*plan.Expr)
			walk = func(e *plan.Expr) {
				if e == nil || found {
					return
				}
				if e.GetV() != nil {
					found = true
					return
				}
				if fn := e.GetF(); fn != nil {
					for _, a := range fn.Args {
						walk(a)
					}
				}
			}
			for _, n := range q.Nodes {
				if n == nil {
					continue
				}
				for _, p := range n.ProjectList {
					walk(p)
				}
				for _, f := range n.FilterList {
					walk(f)
				}
			}
			return found
		}

		for _, sql := range []string{
			"select r.cid, r.cx from r11c_v_alias as r",
			"insert into r11c_copied select r.cid, r.cx from r11c_v_alias as r",
			"select r.cid, r.cx from r11c_v_plain as r",
			"insert into r11c_copied select r.cid, r.cx from r11c_v_plain as r",
		} {
			p, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.NoError(t, err, sql)
			require.False(t, hasVarRef(p.GetQuery()), "SP local variable must NOT shadow expanded star column in %s", sql)
		}
	})

	t.Run("B2 legacy catalog frozen columns preserve order on restore without fabricating JSON star_source_cols", func(t *testing.T) {
		registerTable("r11c_b2_t", 996003, []*plan.ColDef{
			intCol("id", true, false),
			intCol("a", false, true),
			intCol("b", false, true),
			rowIDCol,
		})
		// v1 was altered from (id, a, b) to (id, b, a); legacy v2 had no star_source_cols in JSON,
		// so restore forwards its catalog visible columns [id, a, b] with fromLegacyCatalog=true.
		registerStarView("r11c_b2_v1", "create view r11c_b2_v1 as select id, b, a from r11c_b2_t", 996103, []string{"id", "b", "a"}, nil)
		b2DDL := "create view r11c_b2_v2 as select * from r11c_b2_v1"
		rc := &r11RestoreStarMockContext{
			crossDBMockContext: ctx,
			starCols:           []string{"id", "a", "b"},
			fromLegacyCatalog:  true,
			rootSQL:            b2DDL,
		}
		pCreate, err := buildMockPlanForSQL(t, rc, b2DDL, false)
		require.NoError(t, err)
		td := pCreate.GetDdl().GetCreateView().GetTableDef()
		vis := visibleColsOfTableDef(td)
		require.Len(t, vis, 3)
		require.Equal(t, []string{"id", "a", "b"}, []string{vis[0].Name, vis[1].Name, vis[2].Name})
		var vd map[string]any
		require.NoError(t, json.Unmarshal([]byte(td.GetViewSql().GetView()), &vd))
		_, hasStarJSON := vd["star_source_cols"]
		require.False(t, hasStarJSON, "legacy catalog restore must preserve omitted star_source_cols JSON semantics")

		// Register restored legacy v2 and verify positional INSERT maps col1->a, col2->b identically to source.
		td.TblId = 996104
		td.TableType = catalog.SystemViewRel
		registerObj("r11c_b2_v2", 996104, td)
		rv, err := resolveUpdatableView(ctx, db, "r11c_b2_v2", nil, "insert")
		require.NoError(t, err)
		require.Len(t, rv.cols, 3)
		require.Equal(t, []string{"id", "a", "b"}, []string{rv.cols[0].baseCol, rv.cols[1].baseCol, rv.cols[2].baseCol})
	})

	t.Run("B3 published star views agree with publisher after underlying column reorder", func(t *testing.T) {
		buildSubFilterColNames := func(t *testing.T, allPublic bool) ([]string, string) {
			t.Helper()
			f := newPublishedViewBindingFixture(t)
			f.all = allPublic
			f.named = map[string]bool{"v2": true}
			f.defs["t"] = &TableDef{
				Name:      "t",
				DbId:      17,
				DbName:    "src",
				TblId:     143,
				LogicalId: 243,
				Version:   1,
				TableType: catalog.SystemOrdinaryRel,
				Cols:      []*ColDef{f.col("id"), f.col("a"), f.col("b")},
			}
			v1Raw, err := json.Marshal(ViewData{DefaultDatabase: "src", Stmt: "create view src.v1 as select id, b, a from t"})
			require.NoError(t, err)
			f.defs["v1"] = &TableDef{
				Name:      "v1",
				DbName:    "src",
				DbId:      17,
				TblId:     142,
				LogicalId: 242,
				TableType: catalog.SystemViewRel,
				ViewSql:   &plan.ViewDef{View: string(v1Raw)},
				Cols:      []*ColDef{f.col("id"), f.col("b"), f.col("a")},
			}
			v2Map := map[string]any{
				"DefaultDatabase":  "src",
				"Stmt":             "create view src.v2 (k, p, q) as select * from v1",
				"star_source_cols": []string{"id", "a", "b"},
			}
			v2Raw, err := json.Marshal(v2Map)
			require.NoError(t, err)
			f.defs["v2"] = &TableDef{
				Name:      "v2",
				DbName:    "src",
				DbId:      17,
				TblId:     141,
				LogicalId: 241,
				TableType: catalog.SystemViewRel,
				ViewSql:   &plan.ViewDef{View: string(v2Raw)},
				Cols:      []*ColDef{f.col("k"), f.col("p"), f.col("q")},
			}

			p, err := f.build("select k, p, q from sub.v2 where p > 0", !allPublic)
			require.NoError(t, err)
			q := p.Plan.GetQuery()
			var resolveFromNode func(nodeID, colPos int32, depth int) string
			resolveFromNode = func(nodeID, colPos int32, depth int) string {
				if depth > 24 || int(nodeID) < 0 || int(nodeID) >= len(q.Nodes) {
					return ""
				}
				n := q.Nodes[nodeID]
				if n == nil {
					return ""
				}
				switch n.NodeType {
				case plan.Node_TABLE_SCAN:
					if n.TableDef != nil && int(colPos) >= 0 && int(colPos) < len(n.TableDef.Cols) {
						return n.TableDef.Cols[colPos].Name
					}
					return ""
				case plan.Node_PROJECT:
					if int(colPos) >= 0 && int(colPos) < len(n.ProjectList) {
						if c := n.ProjectList[colPos].GetCol(); c != nil && int(c.RelPos) >= 0 && int(c.RelPos) < len(n.Children) {
							return resolveFromNode(n.Children[c.RelPos], c.ColPos, depth+1)
						}
					}
					return ""
				case plan.Node_SINK_SCAN:
					if len(n.SourceStep) > 0 && int(n.SourceStep[0]) >= 0 && int(n.SourceStep[0]) < len(q.Steps) {
						sinkID := q.Steps[n.SourceStep[0]]
						if len(n.ProjectList) > 0 && int(colPos) >= 0 && int(colPos) < len(n.ProjectList) {
							if c := n.ProjectList[colPos].GetCol(); c != nil {
								return resolveFromNode(sinkID, c.ColPos, depth+1)
							}
						}
						return resolveFromNode(sinkID, colPos, depth+1)
					}
					return ""
				default:
					if len(n.Children) == 1 {
						return resolveFromNode(n.Children[0], colPos, depth+1)
					}
					return ""
				}
			}
			root := q.Nodes[q.Steps[len(q.Steps)-1]]
			require.NotNil(t, root)
			cols := make([]string, 0, len(root.ProjectList))
			for i := range root.ProjectList {
				cols = append(cols, resolveFromNode(root.NodeId, int32(i), 0))
			}
			visited := make(map[int32]bool)
			var filterCol string
			var findFilter func(nodeID int32)
			findFilter = func(nodeID int32) {
				if visited[nodeID] || int(nodeID) < 0 || int(nodeID) >= len(q.Nodes) {
					return
				}
				visited[nodeID] = true
				n := q.Nodes[nodeID]
				if n == nil {
					return
				}
				for _, flt := range n.FilterList {
					fn := flt.GetF()
					if fn == nil || fn.Func.ObjName != ">" || len(fn.Args) != 2 {
						continue
					}
					if c := fn.Args[0].GetCol(); c != nil {
						switch n.NodeType {
						case plan.Node_TABLE_SCAN:
							filterCol = resolveFromNode(n.NodeId, c.ColPos, 0)
						case plan.Node_SINK_SCAN:
							if len(n.SourceStep) > 0 && int(n.SourceStep[0]) >= 0 && int(n.SourceStep[0]) < len(q.Steps) {
								filterCol = resolveFromNode(q.Steps[n.SourceStep[0]], c.ColPos, 0)
							}
						default:
							if int(c.RelPos) >= 0 && int(c.RelPos) < len(n.Children) {
								filterCol = resolveFromNode(n.Children[c.RelPos], c.ColPos, 0)
							}
						}
					}
				}
				for _, ch := range n.Children {
					findFilter(ch)
				}
				if n.NodeType == plan.Node_SINK_SCAN {
					for _, st := range n.SourceStep {
						if int(st) >= 0 && int(st) < len(q.Steps) {
							findFilter(q.Steps[st])
						}
					}
				}
			}
			findFilter(root.NodeId)
			return cols, filterCol
		}

		privCols, privFilterCol := buildSubFilterColNames(t, false)
		require.Equal(t, []string{"id", "a", "b"}, privCols, "private-dependency published star view must project [id,a,b], not reordered [id,b,a]")
		require.Equal(t, "a", privFilterCol, "private-dependency published star view WHERE p > 0 must filter base column a")
		allPubCols, allPubFilterCol := buildSubFilterColNames(t, true)
		require.Equal(t, []string{"id", "a", "b"}, allPubCols, "all-public published star view must project [id,a,b], not reordered [id,b,a]")
		require.Equal(t, "a", allPubFilterCol, "all-public published star view WHERE p > 0 must filter base column a")
	})

	t.Run("B4 multi-column SAMPLE star views read cleanly and reject DML/CHECK OPTION", func(t *testing.T) {
		registerTable("r11c_st", 996004, []*plan.ColDef{
			intCol("id", true, false),
			intCol("x", false, true),
			rowIDCol,
		})
		for i, tc := range []struct {
			name string
			ddl  string
		}{
			{"r11c_sv_post", "create view r11c_sv_post (c1, c2, c3, c4) as select *, sample(id, x, 1 rows) from r11c_st"},
			{"r11c_sv_pre", "create view r11c_sv_pre (c1, c2, c3, c4) as select sample(id, x, 1 rows), * from r11c_st"},
		} {
			pCreate, err := buildMockPlanForSQL(t, &r11RootSQLMockContext{crossDBMockContext: ctx, rootSQL: tc.ddl}, tc.ddl, false)
			require.NoError(t, err, tc.name)
			td := pCreate.GetDdl().GetCreateView().GetTableDef()
			var vd map[string]any
			require.NoError(t, json.Unmarshal([]byte(td.GetViewSql().GetView()), &vd))
			_, hasStar := vd["star_source_cols"]
			require.False(t, hasStar, "%s must not persist misleading star_source_cols for multi-column SAMPLE", tc.name)

			td.TblId = uint64(996200 + i)
			td.TableType = catalog.SystemViewRel
			registerObj(tc.name, uint64(996200+i), td)
			pSel, err := buildMockPlanForSQL(t, ctx, "select * from "+tc.name, false)
			require.NoError(t, err, "%s SELECT * must succeed without 1353", tc.name)
			require.Equal(t, []string{"c1", "c2", "c3", "c4"}, pSel.GetQuery().Headings)

			_, err = buildMockPlanForSQL(t, ctx, "update "+tc.name+" set c2 = 20", false)
			assertMoMySQLErrorCode(t, err, moerr.ER_NON_UPDATABLE_TABLE)
			_, err = buildMockPlanForSQL(t, ctx, "insert into "+tc.name+" values (1, 2, 3, 4)", false)
			assertMoMySQLErrorCode(t, err, moerr.ER_NON_INSERTABLE_TABLE)
		}
		_, err := buildMockPlanForSQL(t, ctx, "create view r11c_sv_chk as select *, sample(id, x, 1 rows) from r11c_st with check option", false)
		assertMoMySQLErrorCode(t, err, moerr.ER_VIEW_NONUPD_CHECK)
	})

	t.Run("defensive star_source_cols consistency rejects mismatched order and unequal duplicate stars", func(t *testing.T) {
		registerTable("r11c_cons_t", 996005, []*plan.ColDef{
			intCol("id", true, false),
			intCol("x", false, true),
			rowIDCol,
		})
		registerStarView("r11c_bad_order", "create view r11c_bad_order as select * from r11c_cons_t", 996301, []string{"id", "x"}, []string{"x", "id"})
		_, err := buildMockPlanForSQL(t, ctx, "select * from r11c_bad_order", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), "mismatched unrenamed star_source_cols must fail ErrBadView: %v", err)

		registerStarView("r11c_bad_dup", "create view r11c_bad_dup (a, b, c, d) as select *, * from r11c_cons_t", 996302, []string{"a", "b", "c", "d"}, []string{"id", "x", "x", "id"})
		_, err = buildMockPlanForSQL(t, ctx, "select * from r11c_bad_dup", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), "inconsistent repeated star segments must fail ErrBadView: %v", err)
	})
}

func TestUpdatableViewR11dSPLocalAndUnicodeColumnBoundaries(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk, nullable bool, defVal *int64) *plan.ColDef {
		col := &plan.ColDef{
			Name:       name,
			OriginName: name,
			Primary:    pk,
			Typ:        plan.Type{Id: int32(types.T_int32), Width: 32, NotNullable: !nullable},
			Default:    &plan.Default{NullAbility: nullable},
		}
		if defVal != nil {
			col.Default.Expr = makePlan2Int64ConstExprWithType(*defVal)
		}
		return col
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Hidden: true,
		Typ:    plan.Type{Id: int32(types.T_Rowid), Width: 24, NotNullable: true},
	}
	registerObj := func(name string, tblID uint64, td *plan.TableDef) {
		td.DbName = db
		ref := &plan.ObjectRef{SchemaName: db, ObjName: name, Obj: int64(tblID)}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}
	registerTable := func(name string, tblID uint64, cols []*plan.ColDef) {
		n2i := make(map[string]int32, len(cols))
		for i, c := range cols {
			c.ColId = uint64(i)
			n2i[c.Name] = int32(i)
		}
		td := &plan.TableDef{
			TblId:         tblID,
			Name:          name,
			DbName:        db,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: n2i,
			Pkey: &plan.PrimaryKeyDef{
				PkeyColName: cols[0].Name,
				Names:       []string{cols[0].Name},
			},
		}
		registerObj(name, tblID, td)
	}
	registerStarView := func(name, ddl string, tblID uint64, colNames []string, starCols []string) {
		vdMap := map[string]any{"Stmt": ddl, "DefaultDatabase": db}
		if starCols != nil {
			vdMap["star_source_cols"] = starCols
		}
		raw, err := json.Marshal(vdMap)
		require.NoError(t, err)
		cols := make([]*plan.ColDef, len(colNames))
		n2i := make(map[string]int32, len(colNames))
		for i, cn := range colNames {
			cols[i] = intCol(cn, false, true, nil)
			cols[i].ColId = uint64(i)
			n2i[cn] = int32(i)
		}
		td := &plan.TableDef{
			TblId:         tblID,
			Name:          name,
			DbName:        db,
			TableType:     catalog.SystemViewRel,
			Cols:          cols,
			Name2ColIndex: n2i,
			ViewSql:       &plan.ViewDef{View: string(raw)},
		}
		registerObj(name, tblID, td)
	}

	collectVarRefNames := func(q *plan.Query) []string {
		var names []string
		var walk func(*plan.Expr)
		walk = func(e *plan.Expr) {
			if e == nil {
				return
			}
			if v := e.GetV(); v != nil {
				names = append(names, v.Name)
			}
			if fn := e.GetF(); fn != nil {
				for _, a := range fn.Args {
					walk(a)
				}
			}
			if list := e.GetList(); list != nil {
				for _, item := range list.List {
					walk(item)
				}
			}
		}
		for _, n := range q.Nodes {
			if n == nil {
				continue
			}
			for _, e := range n.ProjectList {
				walk(e)
			}
			for _, e := range n.FilterList {
				walk(e)
			}
			for _, e := range n.OnList {
				walk(e)
			}
			for _, ob := range n.OrderBy {
				if ob != nil {
					walk(ob.Expr)
				}
			}
			if n.RowsetData != nil {
				for _, col := range n.RowsetData.Cols {
					for _, row := range col.Data {
						walk(row.Expr)
					}
				}
			}
			if actions := n.GetPreInsertUkCtx().GetOdkuActions(); actions != nil {
				for _, e := range actions.UpdateExprs {
					walk(e)
				}
				for _, e := range actions.InsertChecks {
					walk(e)
				}
				for _, e := range actions.UpdateChecks {
					walk(e)
				}
			}
		}
		return names
	}

	t.Run("C1 caller SP local precedence in view DML and column semantics preservation", func(t *testing.T) {
		def42 := int64(42)
		registerTable("r11d_t", 997001, []*plan.ColDef{
			intCol("id", true, false, nil),
			intCol("x", false, true, &def42),
			rowIDCol,
		})
		registerTable("r11d_t2", 997002, []*plan.ColDef{
			intCol("id", true, false, nil),
			intCol("x", false, true, nil),
			rowIDCol,
		})
		registerStarView("r11d_v", "create view r11d_v (cid, cx) as select * from r11d_t", 997101, []string{"cid", "cx"}, []string{"id", "x"})
		registerStarView("r11d_v2", "create view r11d_v2 (cid, cx) as select * from r11d_t2", 997102, []string{"cid", "cx"}, []string{"id", "x"})

		scopes := []map[string]interface{}{{"cid": int64(1), "cx": int64(77), "x": int64(5), "p_id": int64(2)}}
		spCtx := context.WithValue(context.WithValue(ctx.GetContext(), defines.InSp{}, true), defines.VarScopeKey{}, &scopes)
		savedCtx := ctx.GetContext()
		ctx.SetContext(spCtx)
		defer ctx.SetContext(savedCtx)

		// DELETE WHERE v.cid = cid must keep RHS cid as SP VarRef (NOT v.id = v.id).
		pDel, err := buildMockPlanForSQL(t, ctx, "delete from r11d_v where r11d_v.cid = cid", false)
		require.NoError(t, err)
		require.Contains(t, collectVarRefNames(pDel.GetQuery()), "cid", "DELETE WHERE v.cid = cid must bind RHS cid to SP local")

		// Non-column SP parameter p_id must not fail with unknown column.
		pDelParam, err := buildMockPlanForSQL(t, ctx, "delete from r11d_v where r11d_v.cid = p_id", false)
		require.NoError(t, err)
		require.Contains(t, collectVarRefNames(pDelParam.GetQuery()), "p_id")

		// UPDATE SET cx = r11d_v.cx + cx WHERE r11d_v.cid = cid: LHS cx is column, r11d_v.cx is column, bare cx & cid are SP locals.
		pUpd, err := buildMockPlanForSQL(t, ctx, "update r11d_v set cx = r11d_v.cx + cx where r11d_v.cid = cid", false)
		require.NoError(t, err)
		updVars := collectVarRefNames(pUpd.GetQuery())
		require.Contains(t, updVars, "cid")
		require.Contains(t, updVars, "cx")

		// Multi-table UPDATE where both views share cid/cx must NOT raise ambiguity for bare SP locals cid/cx.
		pMultiUpd, err := buildMockPlanForSQL(t, ctx, "update r11d_v a join r11d_v2 b on a.cid = b.cid set a.cx = cx where b.cid = cid", false)
		require.NoError(t, err)
		multiVars := collectVarRefNames(pMultiUpd.GetQuery())
		require.Contains(t, multiVars, "cid")
		require.Contains(t, multiVars, "cx")

		// INSERT VALUES(cid, cx), REPLACE VALUES(cid, cx), and INSERT VALUES(p_id, DEFAULT(cx))
		// must bind bare SP locals while keeping DEFAULT(cx) as column semantics.
		pIns, err := buildMockPlanForSQL(t, ctx, "insert into r11d_v (cid, cx) values (cid, cx)", false)
		require.NoError(t, err)
		insVars := collectVarRefNames(pIns.GetQuery())
		require.Contains(t, insVars, "cid")
		require.Contains(t, insVars, "cx")

		pRep, err := buildMockPlanForSQL(t, ctx, "replace into r11d_v (cid, cx) values (cid, cx)", false)
		require.NoError(t, err)
		repVars := collectVarRefNames(pRep.GetQuery())
		require.Contains(t, repVars, "cid")
		require.Contains(t, repVars, "cx")

		pInsDef, err := buildMockPlanForSQL(t, ctx, "insert into r11d_v (cid, cx) values (p_id, default(cx))", false)
		require.NoError(t, err)
		defVars := collectVarRefNames(pInsDef.GetQuery())
		require.Contains(t, defVars, "p_id")
		require.NotContains(t, defVars, "cx", "DEFAULT(cx) must resolve column default, not SP local cx")

		// ODKU: r11d_v.cx must stay base table column t.x (NOT hijacked by SP local x),
		// VALUES(cx) must stay offered column (NOT SP local cx), while bare cx & x bind SP locals.
		pOdkuNoX, err := buildMockPlanForSQL(t, ctx, "insert into r11d_v (cid, cx) values (cid, 100) on duplicate key update cx = r11d_v.cx + values(cx) + cx", false)
		require.NoError(t, err)
		odkuNoXVars := collectVarRefNames(pOdkuNoX.GetQuery())
		require.Contains(t, odkuNoXVars, "cid")
		require.Contains(t, odkuNoXVars, "cx")
		require.NotContains(t, odkuNoXVars, "x", "r11d_v.cx must bind base column r11d_t.x, not SP local x")

		pOdkuWithX, err := buildMockPlanForSQL(t, ctx, "insert into r11d_v (cid, cx) values (cid, 100) on duplicate key update cx = r11d_v.cx + values(cx) + cx + x", false)
		require.NoError(t, err)
		odkuWithXVars := collectVarRefNames(pOdkuWithX.GetQuery())
		require.Contains(t, odkuWithXVars, "cid")
		require.Contains(t, odkuWithXVars, "cx")
		require.Contains(t, odkuWithXVars, "x")

		// Correlated subquery alias shadowing in SP must fail closed instead of dropping qualifier into SP local id.
		registerTable("r11d_inner", 997007, []*plan.ColDef{
			intCol("k", true, false, nil),
			intCol("y", false, true, nil),
			rowIDCol,
		})
		ctx.SetContext(savedCtx)
		_, err = buildMockPlanForSQL(t, ctx, "delete from r11d_v where exists (select 1 from r11d_inner as r11d_v where r11d_v.y = cid)", false)
		require.NoError(t, err, "without SP local id, dropping shadowed alias qualifier safely binds outer id")
		scopesWithID := []map[string]interface{}{{"id": int64(99)}}
		spCtxID := context.WithValue(context.WithValue(savedCtx, defines.InSp{}, true), defines.VarScopeKey{}, &scopesWithID)
		ctx.SetContext(spCtxID)
		shadowSQL := "delete from r11d_v where exists (select 1 from r11d_inner as r11d_v where r11d_v.y = cid)"
		shadowStmt, parseErr := parsers.ParseOne(spCtxID, dialect.MYSQL, shadowSQL, 1)
		require.NoError(t, parseErr)
		defer shadowStmt.Free()
		_, _, rwErr := rewriteDeleteForUpdatableView(ctx, shadowStmt.(*tree.Delete), nil)
		require.True(t, moerr.IsMoErrCode(rwErr, moerr.ErrUnsupportedDML), "rewriteDeleteForUpdatableView must fail closed with ErrUnsupportedDML when shadowed alias collides with SP local id: %v", rwErr)
		_, err = buildMockPlanForSQL(t, ctx, shadowSQL, false)
		require.Error(t, err, "BuildPlan must reject shadowed subquery alias colliding with SP local id")
	})

	t.Run("C1 reverse isolation strips caller SP locals when binding stored view SELECT, WHERE, and CHECK OPTION", func(t *testing.T) {
		registerTable("r11d_wt", 997003, []*plan.ColDef{
			intCol("id", true, false, nil),
			intCol("x", false, true, nil),
			rowIDCol,
		})
		registerTable("r11d_allow", 997004, []*plan.ColDef{
			intCol("aid", true, false, nil),
			intCol("allow_col", false, true, nil),
			rowIDCol,
		})
		registerStarView("r11d_w", "create view r11d_w as select * from r11d_wt where x > 0 with check option", 997103, []string{"id", "x"}, []string{"id", "x"})
		registerStarView("r11d_w_sub", "create view r11d_w_sub as select * from r11d_wt where exists (select 1 from r11d_allow where allow_col > 0) with check option", 997104, []string{"id", "x"}, []string{"id", "x"})

		scopes := []map[string]interface{}{{"x": int64(-1), "allow_col": int64(-1)}}
		spCtx := context.WithValue(context.WithValue(ctx.GetContext(), defines.InSp{}, true), defines.VarScopeKey{}, &scopes)
		savedCtx := ctx.GetContext()
		ctx.SetContext(spCtx)
		defer ctx.SetContext(savedCtx)

		for _, sql := range []string{
			"select r11d_w.id from r11d_w",
			"delete from r11d_w",
			"insert into r11d_w values (3, 30)",
			"select r11d_w_sub.id from r11d_w_sub",
			"delete from r11d_w_sub",
			"insert into r11d_w_sub values (3, 30)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.NoError(t, err, sql)
			require.Empty(t, collectVarRefNames(p.GetQuery()), "stored view definition/WHERE/CHECK OPTION must NOT bind caller SP locals in %s", sql)
		}
	})

	t.Run("C2 Unicode SameColumnName accepts dotted-I star view and rejects s vs long-s swapped duplicate stars", func(t *testing.T) {
		registerTable("r11d_u", 997005, []*plan.ColDef{
			intCol("id", true, false, nil),
			intCol("x", false, true, nil),
			rowIDCol,
		})
		u1DDL := "create view r11d_u1 as select id, x as `İ` from r11d_u"
		pU1, err := buildMockPlanForSQL(t, &r11RootSQLMockContext{crossDBMockContext: ctx, rootSQL: u1DDL}, u1DDL, false)
		require.NoError(t, err)
		u1TD := pU1.GetDdl().GetCreateView().GetTableDef()
		u1TD.TblId = 997201
		u1TD.TableType = catalog.SystemViewRel
		registerObj("r11d_u1", 997201, u1TD)

		u2DDL := "create view r11d_u2 as select * from r11d_u1"
		pU2, err := buildMockPlanForSQL(t, &r11RootSQLMockContext{crossDBMockContext: ctx, rootSQL: u2DDL}, u2DDL, false)
		require.NoError(t, err)
		u2TD := pU2.GetDdl().GetCreateView().GetTableDef()
		u2TD.TblId = 997202
		u2TD.TableType = catalog.SystemViewRel
		registerObj("r11d_u2", 997202, u2TD)

		// SELECT * and UPDATE SET i=18 must succeed on u2 despite StarSourceCols=["id","İ"] vs catalog ColDef.Name="i".
		_, err = buildMockPlanForSQL(t, ctx, "select * from r11d_u2", false)
		require.NoError(t, err, "SELECT * FROM u2 with dotted-I column alias must succeed")
		_, err = buildMockPlanForSQL(t, ctx, "update r11d_u2 set i = 18 where id = 1", false)
		require.NoError(t, err, "UPDATE u2 SET i = 18 with dotted-I column alias must succeed")

		// Opposite direction: distinct Unicode columns `s` and `ſ` (U+017F) swapped in duplicate star metadata must fail ErrBadView.
		registerTable("r11d_z", 997006, []*plan.ColDef{
			intCol("s", true, false, nil),
			intCol("ſ", false, true, nil),
			rowIDCol,
		})
		registerStarView("r11d_zd", "create view r11d_zd (a, b, c, d) as select *, * from r11d_z", 997203, []string{"a", "b", "c", "d"}, []string{"s", "ſ", "ſ", "s"})
		_, err = buildMockPlanForSQL(t, ctx, "select * from r11d_zd", false)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), "swapped s vs long-s duplicate stars must fail ErrBadView: %v", err)
	})
}

func TestUpdatableViewR11eOrderValuesAndODKURowAliasBoundaries(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk bool, nullable bool, def *plan.Default) *plan.ColDef {
		if def == nil {
			def = &plan.Default{NullAbility: nullable}
		}
		return &plan.ColDef{
			Name:       name,
			OriginName: name,
			Typ:        plan.Type{Id: int32(types.T_int32), Width: 32, NotNullable: !nullable},
			Primary:    pk,
			Default:    def,
		}
	}
	def42 := &plan.Default{
		NullAbility:  true,
		Expr:         makePlan2Int32ConstExprWithType(42),
		OriginString: "42",
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Typ:    plan.Type{Id: int32(types.T_Rowid), Width: 24, NotNullable: true},
		Hidden: true,
	}
	registerObj := func(name string, tblID uint64, td *plan.TableDef) {
		td.DbName = db
		ref := &plan.ObjectRef{SchemaName: db, ObjName: name, Obj: int64(tblID)}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}
	registerTable := func(name string, tblID uint64, cols []*plan.ColDef) {
		n2i := make(map[string]int32, len(cols))
		for i, c := range cols {
			c.ColId = uint64(i)
			n2i[c.Name] = int32(i)
		}
		td := &plan.TableDef{
			TblId:         tblID,
			Name:          name,
			DbName:        db,
			TableType:     catalog.SystemOrdinaryRel,
			Cols:          cols,
			Name2ColIndex: n2i,
			Pkey:          &plan.PrimaryKeyDef{Names: []string{cols[0].Name}, PkeyColName: cols[0].Name},
		}
		registerObj(name, tblID, td)
	}
	registerStarView := func(name, ddl string, tblID uint64, cols []string, starCols []string) {
		vdMap := map[string]any{"Stmt": ddl, "DefaultDatabase": db}
		if starCols != nil {
			vdMap["star_source_cols"] = starCols
		}
		viewJSON, err := json.Marshal(vdMap)
		require.NoError(t, err)
		colDefs := make([]*plan.ColDef, len(cols))
		n2i := make(map[string]int32, len(cols))
		for i, c := range cols {
			colDefs[i] = intCol(c, false, true, nil)
			colDefs[i].ColId = uint64(i)
			n2i[c] = int32(i)
		}
		td := &plan.TableDef{
			TblId:         tblID,
			Name:          name,
			DbName:        db,
			TableType:     catalog.SystemViewRel,
			ViewSql:       &plan.ViewDef{View: string(viewJSON)},
			Cols:          colDefs,
			Name2ColIndex: n2i,
		}
		registerObj(name, tblID, td)
	}
	collectVarRefNames := func(q *plan.Query) []string {
		var names []string
		var walk func(*plan.Expr)
		walk = func(e *plan.Expr) {
			if e == nil {
				return
			}
			if v := e.GetV(); v != nil {
				names = append(names, v.Name)
			}
			if fn := e.GetF(); fn != nil {
				for _, a := range fn.Args {
					walk(a)
				}
			}
			if list := e.GetList(); list != nil {
				for _, item := range list.List {
					walk(item)
				}
			}
		}
		for _, n := range q.Nodes {
			if n == nil {
				continue
			}
			for _, e := range n.ProjectList {
				walk(e)
			}
			for _, e := range n.FilterList {
				walk(e)
			}
			for _, e := range n.OnList {
				walk(e)
			}
			for _, ob := range n.OrderBy {
				if ob != nil {
					walk(ob.Expr)
				}
			}
			if n.RowsetData != nil {
				for _, col := range n.RowsetData.Cols {
					for _, row := range col.Data {
						walk(row.Expr)
					}
				}
			}
			if actions := n.GetPreInsertUkCtx().GetOdkuActions(); actions != nil {
				for _, e := range actions.UpdateExprs {
					walk(e)
				}
				for _, e := range actions.InsertChecks {
					walk(e)
				}
				for _, e := range actions.UpdateChecks {
					walk(e)
				}
			}
		}
		return names
	}

	registerTable("r11e_t", 998001, []*plan.ColDef{
		intCol("id", true, false, &plan.Default{
			NullAbility:  false,
			Expr:         makePlan2Int32ConstExprWithType(1),
			OriginString: "1",
		}),
		intCol("x", false, true, def42),
		rowIDCol,
	})
	registerStarView("r11e_v", "create view r11e_v (cid, cx) as select * from r11e_t", 998101, []string{"cid", "cx"}, []string{"id", "x"})

	findFirstSortOrderVarNames := func(q *plan.Query) (firstKeyVars []string, foundSort bool) {
		if q == nil {
			return nil, false
		}
		var collectFromExpr func(e *plan.Expr, out *[]string)
		collectFromExpr = func(e *plan.Expr, out *[]string) {
			if e == nil {
				return
			}
			if v := e.GetV(); v != nil {
				*out = append(*out, v.Name)
			}
			if f := e.GetF(); f != nil {
				for _, arg := range f.Args {
					collectFromExpr(arg, out)
				}
			}
		}
		var resolveProj func(n *plan.Node, tag, pos int32, depth int) *plan.Expr
		resolveProj = func(n *plan.Node, tag, pos int32, depth int) *plan.Expr {
			if n == nil || depth > 8 {
				return nil
			}
			if depth > 0 {
				for _, t := range n.BindingTags {
					if t == tag && int(pos) < len(n.ProjectList) {
						return n.ProjectList[pos]
					}
				}
				if len(n.BindingTags) == 0 && tag == 0 && n.NodeType == plan.Node_PROJECT && int(pos) < len(n.ProjectList) {
					return n.ProjectList[pos]
				}
			}
			for _, cid := range n.Children {
				if int(cid) >= 0 && int(cid) < len(q.Nodes) {
					if res := resolveProj(q.Nodes[cid], tag, pos, depth+1); res != nil {
						return res
					}
				}
			}
			return nil
		}
		for _, n := range q.Nodes {
			if n != nil && n.NodeType == plan.Node_SORT && len(n.OrderBy) > 0 {
				e := n.OrderBy[0].Expr
				if col := e.GetCol(); col != nil {
					if resolved := resolveProj(n, col.RelPos, col.ColPos, 0); resolved != nil {
						e = resolved
					}
				}
				collectFromExpr(e, &firstKeyVars)
				return firstKeyVars, true
			}
		}
		return nil, false
	}

	t.Run("D1 ORDER BY SP local precedence over hidden physical DML projection", func(t *testing.T) {
		savedCtx := ctx.GetContext()
		defer ctx.SetContext(savedCtx)

		scopesX := []map[string]interface{}{{"x": int64(99)}}
		ctx.SetContext(context.WithValue(context.WithValue(savedCtx, defines.InSp{}, true), defines.VarScopeKey{}, &scopesX))

		for _, sql := range []string{
			"delete from r11e_v order by x, r11e_v.cid limit 1",
			"delete from r11e_v order by (x), r11e_v.cid limit 1",
			"update r11e_v set cx = 0 order by x, r11e_v.cid limit 1",
		} {
			p, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.NoError(t, err, sql)
			vars, foundSort := findFirstSortOrderVarNames(p.GetQuery())
			require.True(t, foundSort, "expected SORT node for %s", sql)
			require.Contains(t, vars, "x", "first ORDER BY key must bind SP local x, not hidden physical r11e_t.x, in %s", sql)
		}

		// Non-colliding control SP parameter p must also bind VarRef("p") on first ORDER BY key.
		scopesP := []map[string]interface{}{{"p": int64(99)}}
		ctx.SetContext(context.WithValue(context.WithValue(savedCtx, defines.InSp{}, true), defines.VarScopeKey{}, &scopesP))
		pCtrl, err := buildMockPlanForSQL(t, ctx, "delete from r11e_v order by p, r11e_v.cid limit 1", false)
		require.NoError(t, err)
		varsP, foundSort := findFirstSortOrderVarNames(pCtrl.GetQuery())
		require.True(t, foundSort)
		require.Contains(t, varsP, "p")
	})

	t.Run("D2 INSERT and REPLACE VALUES keep column identity and never capture SP local", func(t *testing.T) {
		savedCtx := ctx.GetContext()
		defer ctx.SetContext(savedCtx)

		// Without SP, qualified/bare view columns in VALUES are rejected.
		for _, sql := range []string{
			"insert into r11e_v (cid, cx) values (3, r11e_v.cx)",
			"insert into r11e_v (cid, cx) values (3, cx)",
			"replace into r11e_v (cid, cx) values (1, r11e_v.cx)",
			"replace into r11e_v (cid, cx) values (1, cx)",
			"replace into r11e_v set cid = 1, cx = r11e_v.cx",
		} {
			_, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.Error(t, err, "must reject column ref in VALUES/REPLACE SET without SP: %s", sql)
		}

		// With SP local x=777 (matching hidden physical base column name x), v.cx and bare cx
		// must STILL be rejected instead of degenerating to bare x and capturing 777.
		scopesX := []map[string]interface{}{{"x": int64(777)}}
		ctx.SetContext(context.WithValue(context.WithValue(savedCtx, defines.InSp{}, true), defines.VarScopeKey{}, &scopesX))
		for _, sql := range []string{
			"insert into r11e_v (cid, cx) values (3, r11e_v.cx)",
			"insert into r11e_v (cid, cx) values (3, cx)",
			"replace into r11e_v (cid, cx) values (1, r11e_v.cx)",
			"replace into r11e_v (cid, cx) values (1, cx)",
			"replace into r11e_v set cid = 1, cx = r11e_v.cx",
		} {
			_, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.Error(t, err, "must NOT capture SP local x in %s", sql)
		}

		// Bare SP local x still binds VarRef("x"); DEFAULT(cx), DEFAULT(v.cx), and REPLACE SET bare cx
		// resolve column default without capturing SP local x.
		pSpX, err := buildMockPlanForSQL(t, ctx, "insert into r11e_v (cid, cx) values (3, x)", false)
		require.NoError(t, err)
		require.Contains(t, collectVarRefNames(pSpX.GetQuery()), "x")

		for _, sql := range []string{
			"insert into r11e_v (cid, cx) values (3, default(cx))",
			"insert into r11e_v (cid, cx) values (3, default(r11e_v.cx))",
			"replace into r11e_v set cid = 1, cx = cx + 1",
		} {
			pDef, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.NoError(t, err, sql)
			require.NotContains(t, collectVarRefNames(pDef.GetQuery()), "x", "must NOT capture SP local x in %s", sql)
		}
	})

	t.Run("D3 ODKU row alias logical namespace ambiguity and explicit aliases", func(t *testing.T) {
		savedCtx := ctx.GetContext()
		defer ctx.SetContext(savedCtx)

		errCases := []struct {
			name string
			sql  string
			want string
		}{
			{"D3a explicit target bare cx ambiguous", "insert into r11e_v (cid, cx) values (1, 100) as n on duplicate key update cx = cx + n.cx", "ambiguous column reference"},
			{"D3a implicit target bare cx ambiguous", "insert into r11e_v values (1, 100) as n on duplicate key update cx = cx + n.cx", "ambiguous column reference"},
			{"D3a explicit col alias collides with view col", "insert into r11e_v (cid, cx) values (1, 100) as n(k, cx) on duplicate key update cx = cx", "ambiguous column reference"},
			{"D3a partial list bare cid ambiguous", "insert into r11e_v (cid) values (1) as n on duplicate key update cx = cid", "ambiguous column reference"},
			{"D3b row alias collides with logical view name", "insert into r11e_v (cid, cx) values (1, 100) as r11e_v on duplicate key update cx = r11e_v.cx", "not unique table/alias"},
			{"D3b row alias collides without ODKU", "insert into r11e_v (cid, cx) values (1, 100) as r11e_v", "not unique table/alias"},
			{"omitted incoming col rejected", "insert into r11e_v (cid) values (1) as n on duplicate key update cx = n.cx + 1", "unknown row alias column"},
			{"unknown explicit alias col rejected", "insert into r11e_v (cid, cx) values (1, 100) as n(k, z) on duplicate key update cx = n.cx", "unknown row alias column"},
			{"hidden base col through row alias rejected", "insert into r11e_v (cid, cx) values (1, 100) as n on duplicate key update cx = n.x", "unknown row alias column"},
			{"3-part row alias rejected", "insert into r11e_v (cid, cx) values (1, 100) as n on duplicate key update cx = " + db + ".n.cx", "unknown row alias column"},
			{"row alias col count mismatch", "insert into r11e_v (cid, cx) values (1, 100) as n(k) on duplicate key update cx = k", "insert column alias count does not match"},
			{"duplicate row alias col", "insert into r11e_v (cid, cx) values (1, 100) as n(k, k) on duplicate key update cx = k", "Duplicate column name"},
			{"VALUES rejects explicit row alias col", "insert into r11e_v (cid, cx) values (1, 100) as n(k, z) on duplicate key update cx = values(z)", "Unknown column"},
			{"DEFAULT rejects row alias qualifier", "insert into r11e_v (cid, cx) values (1, 100) as n on duplicate key update cx = default(n.cx)", "Unknown column"},
		}
		for _, tc := range errCases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := buildMockPlanForSQL(t, ctx, tc.sql, false)
				require.ErrorContains(t, err, tc.want, tc.sql)
			})
		}

		okCases := []string{
			"insert into r11e_v (cid, cx) values (1, 100) as n on duplicate key update cx = r11e_v.cx + n.cx",
			"insert into r11e_v (cid, cx) values (1, 100) as r11e_t on duplicate key update cx = r11e_v.cx + r11e_t.cx",
			"insert into r11e_v (cid, cx) values (1, 100) as n(k, z) on duplicate key update cx = z",
			"insert into r11e_v (cid, cx) values (1, 100) as n(k, z) on duplicate key update cx = cx + z",
			"insert into r11e_v (cid, cx) values (1, 100) as n(k, x) on duplicate key update cx = x",
			"insert into r11e_v (cid) values (1) as n on duplicate key update cx = cx + 1",
			"insert into r11e_v (cid, cx) values (1, 100) as n on duplicate key update cx = values(cx) + default(cx)",
			"insert into r11e_v values () as n(k, z) on duplicate key update cx = z",
		}
		for _, sql := range okCases {
			_, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.NoError(t, err, sql)
		}

		// With SP local x=777, bare cx (old) and bare z (incoming) must NOT capture physical SP local x.
		scopesX := []map[string]interface{}{{"x": int64(777)}}
		ctx.SetContext(context.WithValue(context.WithValue(savedCtx, defines.InSp{}, true), defines.VarScopeKey{}, &scopesX))
		pNoX, err := buildMockPlanForSQL(t, ctx, "insert into r11e_v (cid, cx) values (1, 100) as n(k, z) on duplicate key update cx = cx + z", false)
		require.NoError(t, err)
		require.NotContains(t, collectVarRefNames(pNoX.GetQuery()), "x")

		// With SP local z=555, bare z binds SP local z while qualified n.z binds incoming column.
		scopesZ := []map[string]interface{}{{"z": int64(555)}}
		ctx.SetContext(context.WithValue(context.WithValue(savedCtx, defines.InSp{}, true), defines.VarScopeKey{}, &scopesZ))
		pBareZ, err := buildMockPlanForSQL(t, ctx, "insert into r11e_v (cid, cx) values (1, 100) as n(k, z) on duplicate key update cx = z", false)
		require.NoError(t, err)
		require.Contains(t, collectVarRefNames(pBareZ.GetQuery()), "z")
		pQualZ, err := buildMockPlanForSQL(t, ctx, "insert into r11e_v (cid, cx) values (1, 100) as n(k, z) on duplicate key update cx = n.z", false)
		require.NoError(t, err)
		require.NotContains(t, collectVarRefNames(pQualZ.GetQuery()), "z")
	})

	t.Run("M3_unicode_ci_view_filter_check_option_and_repeated_update_parity", func(t *testing.T) {
		uciCols := []*plan.ColDef{
			intCol("id", true, false, nil),
			{
				Name:       "s",
				OriginName: "s",
				Typ:        plan.Type{Id: int32(types.T_varchar), Width: 20, EnumEncoding: types.EnumCollationGeneralCI},
				Default:    &plan.Default{NullAbility: true},
			},
			intCol("hit", false, true, nil),
			rowIDCol,
		}
		n2i := make(map[string]int32, len(uciCols))
		for i, c := range uciCols {
			c.ColId = uint64(i)
			n2i[c.Name] = int32(i)
		}
		uciTD := &plan.TableDef{
			TblId:         998002,
			Name:          "r11e_uci_t",
			DbName:        db,
			TableType:     catalog.SystemOrdinaryRel,
			Createsql:     "create table r11e_uci_t (id int primary key, s varchar(20) collate utf8mb4_unicode_ci, hit int)",
			Cols:          uciCols,
			Name2ColIndex: n2i,
			Pkey:          &plan.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
		}
		registerObj("r11e_uci_t", 998002, uciTD)
		registerTable("r11e_uci_p", 998003, []*plan.ColDef{
			intCol("pid", true, false, nil),
			rowIDCol,
		})
		registerStarView("r11e_uci_v", "create view r11e_uci_v as select * from r11e_uci_t where s = 'ss' with check option", 998102, []string{"id", "s", "hit"}, []string{"id", "s", "hit"})
		registerStarView("r11e_uci_v_sub", "create view r11e_uci_v_sub as select * from r11e_uci_t where exists (select 1 from r11e_uci_p where r11e_uci_t.s = 'ss' and pid = 1) with check option", 998103, []string{"id", "s", "hit"}, []string{"id", "s", "hit"})
		registerStarView("r11e_uci_v_all", "create view r11e_uci_v_all as select * from r11e_uci_t where id > 0 with check option", 998104, []string{"id", "s", "hit"}, []string{"id", "s", "hit"})
		registerStarView("r11e_uci_v_bet", "create view r11e_uci_v_bet as select * from r11e_uci_t where s between 'sr' and 'st' with check option", 998105, []string{"id", "s", "hit"}, []string{"id", "s", "hit"})

		hasUnicodeCIFunc := func(q *plan.Query) bool {
			found := false
			var walk func(e *plan.Expr)
			walk = func(e *plan.Expr) {
				if e == nil || found {
					return
				}
				if f := e.GetF(); f != nil {
					if f.Func != nil && (f.Func.ObjName == "_unicode_ci_key" || f.Func.ObjName == "_unicode_ci_compare") {
						found = true
						return
					}
					for _, arg := range f.Args {
						walk(arg)
					}
				}
			}
			for _, n := range q.GetNodes() {
				if n == nil {
					continue
				}
				for _, e := range n.FilterList {
					walk(e)
				}
				for _, e := range n.ProjectList {
					walk(e)
				}
				for _, e := range n.OnList {
					walk(e)
				}
			}
			return found
		}

		// Target scan filter (DELETE), scalar CHECK OPTION (INSERT & BETWEEN), subquery CHECK OPTION (INSERT),
		// and repeated-update assignment subquery must all preserve utf8mb4_unicode_ci comparison semantics.
		for _, sql := range []string{
			"delete from r11e_uci_v",
			"insert into r11e_uci_v values (1, 'ß', 0)",
			"insert into r11e_uci_v_bet values (1, 'ß', 0)",
			"insert into r11e_uci_v_sub values (1, 'ß', 0)",
			"update r11e_uci_v_all a join r11e_uci_v_all b on a.id = b.id set a.hit = if(exists(select 1 from r11e_uci_p where a.s = 'ss' and pid = 1), 1, 0), b.hit = if(exists(select 1 from r11e_uci_p where b.s = 'ss' and pid = 1), 1, 0)",
		} {
			p, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.NoError(t, err, sql)
			require.True(t, hasUnicodeCIFunc(p.GetQuery()), "expected _unicode_ci_key/_unicode_ci_compare in %s", sql)
		}
	})
}

func TestUpdatableViewR11fODKUUnicodeCIAndMultiRowAllDefaultValues(t *testing.T) {
	baseCtx := NewMockCompilerContext(true)
	ctx := &crossDBMockContext{
		MockCompilerContext: baseCtx,
		byDBTables:          make(map[string]*plan.TableDef),
		byDBObjects:         make(map[string]*plan.ObjectRef),
	}
	db := ctx.DefaultDatabase()

	intCol := func(name string, pk, nullable, autoIncr bool, def *plan.Default) *plan.ColDef {
		if def == nil {
			def = &plan.Default{NullAbility: nullable}
		}
		return &plan.ColDef{
			Name:       name,
			OriginName: name,
			Typ:        plan.Type{Id: int32(types.T_int32), Width: 32, NotNullable: !nullable, AutoIncr: autoIncr},
			Primary:    pk,
			Default:    def,
		}
	}
	def42 := &plan.Default{
		NullAbility:  true,
		Expr:         makePlan2Int32ConstExprWithType(42),
		OriginString: "42",
	}
	def99 := &plan.Default{
		NullAbility:  true,
		Expr:         makePlan2Int32ConstExprWithType(99),
		OriginString: "99",
	}
	rowIDCol := &plan.ColDef{
		Name:   catalog.Row_ID,
		Typ:    plan.Type{Id: int32(types.T_Rowid), Width: 24, NotNullable: true},
		Hidden: true,
	}
	registerObj := func(name string, tblID uint64, td *plan.TableDef) {
		td.DbName = db
		ref := &plan.ObjectRef{SchemaName: db, ObjName: name, Obj: int64(tblID)}
		ctx.byDBTables[strings.ToLower(db)+"."+strings.ToLower(name)] = td
		ctx.byDBObjects[strings.ToLower(db)+"."+strings.ToLower(name)] = ref
		baseCtx.tables[name] = td
		baseCtx.objects[name] = ref
	}
	registerTable := func(name string, tblID uint64, createSQL string, cols []*plan.ColDef) {
		n2i := make(map[string]int32, len(cols))
		for i, c := range cols {
			c.ColId = uint64(i)
			n2i[c.Name] = int32(i)
		}
		td := &plan.TableDef{
			TblId:         tblID,
			Name:          name,
			DbName:        db,
			TableType:     catalog.SystemOrdinaryRel,
			Createsql:     createSQL,
			Cols:          cols,
			Name2ColIndex: n2i,
			Pkey:          &plan.PrimaryKeyDef{Names: []string{cols[0].Name}, PkeyColName: cols[0].Name},
		}
		registerObj(name, tblID, td)
	}
	registerView := func(name, ddl string, tblID uint64, colDefs []*plan.ColDef, starCols []string) {
		vdMap := map[string]any{"Stmt": ddl, "DefaultDatabase": db}
		if starCols != nil {
			vdMap["star_source_cols"] = starCols
		}
		viewJSON, err := json.Marshal(vdMap)
		require.NoError(t, err)
		n2i := make(map[string]int32, len(colDefs))
		for i, c := range colDefs {
			c.ColId = uint64(i)
			n2i[c.Name] = int32(i)
		}
		td := &plan.TableDef{
			TblId:         tblID,
			Name:          name,
			DbName:        db,
			TableType:     catalog.SystemViewRel,
			ViewSql:       &plan.ViewDef{View: string(viewJSON)},
			Cols:          colDefs,
			Name2ColIndex: n2i,
		}
		registerObj(name, tblID, td)
	}

	t.Run("E1_ODKU_unicode_ci_and_explicit_collate_provenance", func(t *testing.T) {
		uciCol := func(name string, pk bool) *plan.ColDef {
			return &plan.ColDef{
				Name:       name,
				OriginName: name,
				Primary:    pk,
				Typ:        plan.Type{Id: int32(types.T_varchar), Width: 20, NotNullable: pk, EnumEncoding: types.EnumCollationGeneralCI},
				Default:    &plan.Default{NullAbility: !pk},
			}
		}
		registerTable(
			"r11f_u",
			999001,
			"create table r11f_u (id int primary key, s varchar(20) collate utf8mb4_unicode_ci, hit int)",
			[]*plan.ColDef{
				intCol("id", true, false, false, nil),
				uciCol("s", false),
				intCol("hit", false, true, false, nil),
				rowIDCol,
			},
		)
		registerView(
			"r11f_vu",
			"create view r11f_vu (k, txt, h) as select id, s, hit from r11f_u where s = 'ss' with check option",
			999101,
			[]*plan.ColDef{
				intCol("k", false, true, false, nil),
				uciCol("txt", false),
				intCol("h", false, true, false, nil),
			},
			nil,
		)
		registerView(
			"r11f_vu_base",
			"create view r11f_vu_base (k, txt, h) as select id, s, hit from r11f_u where s = 'ss'",
			999102,
			[]*plan.ColDef{
				intCol("k", false, true, false, nil),
				uciCol("txt", false),
				intCol("h", false, true, false, nil),
			},
			nil,
		)
		registerView(
			"r11f_vu_loc",
			"create view r11f_vu_loc as select * from r11f_vu_base where h >= 0 with local check option",
			999103,
			[]*plan.ColDef{
				intCol("k", false, true, false, nil),
				uciCol("txt", false),
				intCol("h", false, true, false, nil),
			},
			[]string{"k", "txt", "h"},
		)
		registerView(
			"r11f_vu_casc",
			"create view r11f_vu_casc as select * from r11f_vu_base where h >= 0 with cascaded check option",
			999104,
			[]*plan.ColDef{
				intCol("k", false, true, false, nil),
				uciCol("txt", false),
				intCol("h", false, true, false, nil),
			},
			[]string{"k", "txt", "h"},
		)
		// Legacy raw primary key text column must retain legacy raw-key policy (no unicode_ci rewrite).
		registerTable(
			"r11f_raw_pk",
			999002,
			"create table r11f_raw_pk (k varchar(20) collate utf8mb4_unicode_ci primary key, hit int)",
			[]*plan.ColDef{
				uciCol("k", true),
				intCol("hit", false, true, false, nil),
				rowIDCol,
			},
		)

		inspectODKUUpdateExprs := func(q *plan.Query) (hasUnicode, hasGeneral, hasRaw224 bool) {
			var walk func(e *plan.Expr)
			walk = func(e *plan.Expr) {
				if e == nil {
					return
				}
				if e.Typ.EnumEncoding == unicodeCILiteralCollation {
					hasRaw224 = true
				}
				if f := e.GetF(); f != nil {
					if f.Func != nil {
						switch f.Func.ObjName {
						case "_unicode_ci_key", "_unicode_ci_compare":
							hasUnicode = true
						case "_enum_general_ci_key":
							hasGeneral = true
						}
					}
					for _, arg := range f.Args {
						walk(arg)
					}
				}
				if l := e.GetList(); l != nil {
					for _, item := range l.List {
						walk(item)
					}
				}
			}
			for _, n := range q.GetNodes() {
				if n == nil {
					continue
				}
				if actions := n.GetPreInsertUkCtx().GetOdkuActions(); actions != nil {
					for _, e := range actions.UpdateExprs {
						walk(e)
					}
				}
			}
			return
		}

		unicodeODKUCases := []string{
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z = 'ss', 1, 0)",
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(n.z = 'ss', 1, 0)",
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) on duplicate key update h = if(values(txt) = 'ss', 1, 0)",
			"insert into r11f_vu (k, txt, h) values (1, 'ss', 7) on duplicate key update h = if(r11f_vu.txt = 'ss', 1, 0)",
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as r11f_u(a, z, b) on duplicate key update h = if(z = 'ss', 1, 0)",
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z in ('ss', 'zz'), 1, 0)",
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z between 'sr' and 'st', 1, 0)",
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z > 'sr' and z < 'st', 1, 0)",
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z collate utf8mb4_unicode_ci = 'ss' collate utf8mb4_unicode_ci, 1, 0)",
			"insert into r11f_vu_loc (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z = 'ss', 1, 0)",
			"insert into r11f_vu_casc (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z = 'ss', 1, 0)",
		}
		for _, sql := range unicodeODKUCases {
			p, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.NoError(t, err, sql)
			hasUnicode, _, hasRaw224 := inspectODKUUpdateExprs(p.GetQuery())
			require.True(t, hasUnicode, "ODKU RHS update expression must use unicode_ci comparison in %s", sql)
			require.False(t, hasRaw224, "ODKU RHS must never leak logical ID 224 into physical column EnumEncoding in %s", sql)
		}

		// Explicit general_ci override on a unicode_ci column must win over column's implicit unicode_ci.
		pGen, err := buildMockPlanForSQL(t, ctx, "insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z collate utf8mb4_general_ci = 'ss', 1, 0)", false)
		require.NoError(t, err)
		hasUnicode, hasGeneral, hasRaw224 := inspectODKUUpdateExprs(pGen.GetQuery())
		require.False(t, hasUnicode, "explicit general_ci override must not use unicode_ci")
		require.True(t, hasGeneral, "explicit general_ci override must use general_ci")
		require.False(t, hasRaw224)

		// Explicit mismatched COLLATE across incoming alias, qualified alias, old column, and VALUES() must fail with 1267.
		conflictCases := []string{
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(z collate utf8mb4_unicode_ci = 'ss' collate utf8mb4_general_ci, 1, 0)",
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) as n(a, z, b) on duplicate key update h = if(n.z collate utf8mb4_unicode_ci = 'ss' collate utf8mb4_bin, 1, 0)",
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) on duplicate key update h = if(r11f_vu.txt collate utf8mb4_unicode_ci = 'ss' collate utf8mb4_general_ci, 1, 0)",
			"insert into r11f_vu (k, txt, h) values (1, 'ß', 7) on duplicate key update h = if(values(txt) collate utf8mb4_unicode_ci = 'ss' collate utf8mb4_general_ci, 1, 0)",
		}
		for _, sql := range conflictCases {
			_, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.Error(t, err, "expected illegal mix of collations (1267) in %s", sql)
			require.Contains(t, strings.ToLower(err.Error()), "illegal mix of collations", sql)
		}

		// Legacy raw primary key column must retain raw-key policy (no unicode_ci rewrite in ODKU RHS).
		pRaw, err := buildMockPlanForSQL(t, ctx, "insert into r11f_raw_pk (k, hit) values ('ss', 1) as n(a, b) on duplicate key update hit = if(a = 'ss', 1, 0)", false)
		require.NoError(t, err)
		hasUnicode, _, hasRaw224 = inspectODKUUpdateExprs(pRaw.GetQuery())
		require.False(t, hasUnicode, "legacy raw text primary key must retain legacy raw-key policy in ODKU")
		require.False(t, hasRaw224)
	})

	t.Run("E2_multirow_all_default_values_and_negative_controls", func(t *testing.T) {
		registerTable(
			"r11f_d",
			999003,
			"create table r11f_d (id int auto_increment primary key, x int default 42)",
			[]*plan.ColDef{
				intCol("id", true, false, true, nil),
				intCol("x", false, true, false, def42),
				rowIDCol,
			},
		)
		registerView(
			"r11f_vd",
			"create view r11f_vd (cid, cx) as select * from r11f_d",
			999105,
			[]*plan.ColDef{
				intCol("cid", false, true, false, nil),
				intCol("cx", false, true, false, nil),
			},
			[]string{"id", "x"},
		)
		registerTable(
			"r11f_dh",
			999004,
			"create table r11f_dh (id int auto_increment primary key, x int default 42, extra int default 99)",
			[]*plan.ColDef{
				intCol("id", true, false, true, nil),
				intCol("x", false, true, false, def42),
				intCol("extra", false, true, false, def99),
				rowIDCol,
			},
		)
		registerView(
			"r11f_vdh",
			"create view r11f_vdh (cid, cx) as select id, x from r11f_dh",
			999106,
			[]*plan.ColDef{
				intCol("cid", false, true, false, nil),
				intCol("cx", false, true, false, nil),
			},
			nil,
		)
		genCol := intCol("g", false, true, false, nil)
		genCol.GeneratedCol = &plan.GeneratedCol{
			Expr:     makePlan2Int32ConstExprWithType(43),
			IsStored: true,
		}
		registerTable(
			"r11f_dg",
			999005,
			"create table r11f_dg (id int auto_increment primary key, x int default 42, g int as (x + 1) stored)",
			[]*plan.ColDef{
				intCol("id", true, false, true, nil),
				intCol("x", false, true, false, def42),
				genCol,
				rowIDCol,
			},
		)
		registerView(
			"r11f_vdg",
			"create view r11f_vdg (cid, cx, cg) as select id, x, g from r11f_dg",
			999107,
			[]*plan.ColDef{
				intCol("cid", false, true, false, nil),
				intCol("cx", false, true, false, nil),
				intCol("cg", false, true, false, nil),
			},
			nil,
		)

		okCases := []string{
			"insert into r11f_vd values (), ()",
			"replace into r11f_vd values (), ()",
			"insert into r11f_vd values (), () as n(k, z) on duplicate key update cx = z",
			"insert into r11f_vdh values (), ()",
			"insert into r11f_vdh values (), () as n(k, z) on duplicate key update cx = z",
			"insert into r11f_vdg values (), ()",
			"insert into r11f_vdg values (), () as n(k, z, w) on duplicate key update cx = w",
		}
		for _, sql := range okCases {
			_, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.NoError(t, err, sql)
		}

		badCases := []string{
			"insert into r11f_vd values (), (1, 2)",
			"insert into r11f_vd values (1, 2), ()",
			"insert into r11f_vd (cid) values ()",
			"insert into r11f_vd (cid) values (), ()",
			"insert into r11f_vd values (), () as n(k) on duplicate key update cx = k",
			"insert into r11f_vdh values (), () as n on duplicate key update cx = n.extra",
		}
		for _, sql := range badCases {
			_, err := buildMockPlanForSQL(t, ctx, sql, false)
			require.Error(t, err, "must reject invalid empty-tuple shape: %s", sql)
		}
	})
}
