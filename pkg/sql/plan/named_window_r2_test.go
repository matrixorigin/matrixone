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
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestNamedWindowR2NestedCarriers(t *testing.T) {
	// Direct transitive propagation across child windowValidationScans and zeroScalarPrivilegeScans.
	owner := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	child := NewQueryBuilder(planpb.Query_SELECT, NewMockCompilerContext(true), false, true)
	child.windowValidationScans = []*planpb.Node{
		{
			NodeType: planpb.Node_TABLE_SCAN,
			ObjRef:   &planpb.ObjectRef{SchemaName: "tpch", ObjName: "region", Obj: 1},
			TableDef: &planpb.TableDef{Name: "region", TableType: "ordinary"},
		},
		{
			NodeType: planpb.Node_EXTERNAL_SCAN,
			ObjRef:   &planpb.ObjectRef{SchemaName: "ext_db", ObjName: "ext_csv", Obj: 2},
			TableDef: &planpb.TableDef{TableType: catalog.SystemExternalRel},
			ExternScan: &planpb.ExternScan{
				Type: int32(planpb.ExternType_EXTERNAL_TB),
			},
		},
		{
			NodeType: planpb.Node_FUNCTION_SCAN,
			ObjRef:   &planpb.ObjectRef{SchemaName: "tpch", ObjName: "nation", Obj: 3},
			TableDef: &planpb.TableDef{TableType: "func_table", TblFunc: &planpb.TableFunction{Name: "table_changes"}},
		},
		{
			NodeType:    planpb.Node_VALUE_SCAN,
			OriginViews: []string{"tpch.const_view"},
			DirectView:  "tpch.const_view",
		},
	}
	child.zeroScalarPrivilegeScans = []*planpb.Node{
		{
			NodeType: planpb.Node_TABLE_SCAN,
			ObjRef:   &planpb.ObjectRef{SchemaName: "tpch", ObjName: "orders", Obj: 4},
			TableDef: &planpb.TableDef{Name: "orders", TableType: "ordinary"},
		},
	}

	appendWindowValidationPrivilegeScans(owner, child)
	require.Len(t, owner.windowValidationScans, 5)
	// Repeated merge deduplicates against carriers already on owner.
	appendWindowValidationPrivilegeScans(owner, child)
	require.Len(t, owner.windowValidationScans, 5)

	// End-to-end nested unused named windows retain inner TABLE_SCAN carrier on final plan.
	queryPlan, err := buildNamedWindowPlan(t,
		"select 1 from nation window outer_w as (order by (select 1 from nation window inner_w as (order by (select r_name from region limit 1))))")
	require.NoError(t, err)
	require.False(t, queryHasReachableTable(queryPlan.GetQuery(), "region"))
	foundRegionCarrier := false
	for _, node := range queryPlan.GetQuery().GetNodes() {
		if node != nil && node.NodeType == planpb.Node_TABLE_SCAN && node.GetObjRef().GetObjName() == "region" {
			foundRegionCarrier = true
		}
	}
	require.True(t, foundRegionCarrier, "expected nested unused window region carrier in plan nodes")
}

func TestNamedWindowR2ViewDependenciesForPrepareAndRestore(t *testing.T) {
	parse := func(sql string) tree.Statement {
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		return stmt
	}

	t.Run("restore dependency collector retains unused, nested, and CTE view keys", func(t *testing.T) {
		ctx := &queryPublicationRestoreContext{
			queryPublicationOptimizerContext: newQueryPublicationOptimizerContext(t, "select id as exposed_id from terms"),
			snapshot:                         &Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 123}, Tenant: &SnapshotTenant{TenantID: 42}},
		}
		ctx.explicit = &Snapshot{TS: ctx.snapshot.TS, Tenant: ctx.snapshot.Tenant}
		ctx.dbs["local_db"] = true
		srcView, err := json.Marshal(ViewData{
			DefaultDatabase: "local_db",
			Stmt:            "create view v_source as select 1 as a",
		})
		require.NoError(t, err)
		ctx.tables["v_source"] = &TableDef{Name: "v_source", DbName: "local_db", TableType: catalog.SystemViewRel, ViewSql: &planpb.ViewDef{View: string(srcView)}}
		ctx.objects["v_source"] = &ObjectRef{ObjName: "v_source", SchemaName: "local_db"}

		collectViews := func(sql string, resolver func(string) (*SubscriptionMeta, error)) ([]string, error) {
			deps, err := CollectRestoreViewDependencies(ctx, parse(sql).(*tree.CreateView), ctx.snapshot, resolver)
			if err != nil {
				return nil, err
			}
			out := make([]string, 0, len(deps))
			for _, dep := range deps {
				db, view, snap, err := ParseViewDependencyKey(dep)
				require.NoError(t, err)
				require.Equal(t, "local_db", db)
				require.Equal(t, ctx.snapshot, snap)
				out = append(out, view)
			}
			return out, nil
		}

		// Direct unused window referencing view.
		views, err := collectViews("create view local_db.v_target as select 1 window unused as (order by (select a from local_db.v_source))", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"v_source"}, views)

		// Nested unused window referencing view.
		views, err = collectViews("create view local_db.v_nested as select 1 window w1 as (order by (select 1 window w2 as (order by (select a from local_db.v_source))))", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"v_source"}, views)

		// Unused CTE referenced only by unused window matches regular used-CTE dependency keys.
		usedCTEDeps, err := CollectRestoreViewDependencies(ctx,
			parse("create view local_db.v_cte_used as with c as (select a from local_db.v_source) select a from c").(*tree.CreateView),
			ctx.snapshot, nil)
		require.NoError(t, err)
		unusedCTEDeps, err := CollectRestoreViewDependencies(ctx,
			parse("create view local_db.v_cte as with c as (select a from local_db.v_source) select 1 window unused as (order by (select a from c))").(*tree.CreateView),
			ctx.snapshot, nil)
		require.NoError(t, err)
		require.Equal(t, usedCTEDeps, unusedCTEDeps)
		require.Len(t, unusedCTEDeps, 1)
		db, view, _, err := ParseViewDependencyKey(unusedCTEDeps[0])
		require.NoError(t, err)
		require.Equal(t, "local_db", db)
		require.Equal(t, "v_source", view)

		// Inherited restore snapshot subscription resolver must run inside unused window validation.
		retained := ctx.meta
		ctx.meta = nil
		resolverCalled := false
		_, err = CollectRestoreViewDependencies(
			ctx,
			parse("create view local_db.v_sub as select 1 window unused as (order by (select exposed_id from sub.export))").(*tree.CreateView),
			ctx.snapshot,
			func(schema string) (*SubscriptionMeta, error) {
				if schema == "sub" {
					resolverCalled = true
					return retained, nil
				}
				return nil, nil
			},
		)
		ctx.meta = retained
		require.NoError(t, err)
		require.True(t, resolverCalled, "expected restore subscription resolver to be propagated into window validation")
	})

	t.Run("prepare schema invalidation retains unused view dependency", func(t *testing.T) {
		mockCtx := NewMockCompilerContext(false)
		srcView, err := json.Marshal(ViewData{
			DefaultDatabase: "tpch",
			Stmt:            "create view v_source as select 1 as a",
		})
		require.NoError(t, err)
		mockCtx.objects["v_source"] = &ObjectRef{SchemaName: "tpch", ObjName: "v_source", Obj: 9001}
		mockCtx.tables["v_source"] = &TableDef{
			DbName:    "tpch",
			Name:      "v_source",
			TblId:     9001,
			Version:   7,
			TableType: catalog.SystemViewRel,
			ViewSql:   &planpb.ViewDef{View: string(srcView)},
		}
		ctx := &viewDependencyCompilerContext{
			MockCompilerContext: mockCtx,
			resolve:             mockCtx.Resolve,
		}

		for _, tc := range []struct {
			name string
			sql  string
		}{
			{
				name: "unused named window view",
				sql:  "prepare p_unused_v from 'select 1 window unused as (order by (select a from tpch.v_source))'",
			},
			{
				name: "used named window view control",
				sql:  "prepare p_used_v from 'select sum(1) over used_w window used_w as (order by (select a from tpch.v_source))'",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx.SetViews(nil)
				stmt := parse(tc.sql)
				logicPlan, err := BuildPlan(ctx, stmt, false)
				require.NoError(t, err)
				prepare := logicPlan.GetDcl().GetPrepare()
				foundView := false
				for _, schema := range prepare.GetSchemas() {
					if schema.GetObjName() == "v_source" {
						foundView = true
					}
				}
				require.True(t, foundView, "expected v_source in Prepare.Schemas for %s", tc.name)
			})
		}
	})
}

func TestNamedWindowR2RollupReuseLimit(t *testing.T) {
	makeRollupSQL := func(count int, parenthesized bool) string {
		var b strings.Builder
		b.WriteString("select n_regionkey")
		for i := range count {
			b.WriteString(", sum(count(*)) over ")
			if parenthesized {
				b.WriteString("(w)")
			} else {
				b.WriteString("w")
			}
			b.WriteString(" as c")
			b.WriteString(strconv.Itoa(i))
		}
		b.WriteString(" from nation group by n_regionkey with rollup window w as ()")
		return b.String()
	}

	_, err := buildNamedWindowPlan(t, makeRollupSQL(127, false))
	require.NoError(t, err)

	_, err = buildNamedWindowPlan(t, makeRollupSQL(128, false))
	require.NoError(t, err)

	_, err = buildNamedWindowPlan(t, makeRollupSQL(128, true))
	require.Error(t, err)
	moErr, ok := err.(*moerr.Error)
	require.True(t, ok)
	require.Equal(t, moerr.ER_TOO_MANY_WINDOWS, moErr.MySQLCode())
}

func TestNamedWindowR2PreservesImplicitResultHeadings(t *testing.T) {
	queryPlan, err := buildNamedWindowPlan(t, "select row_number() over w from nation window w as ()")
	require.NoError(t, err)
	require.Equal(t, []string{"row_number() over w"}, queryPlan.GetQuery().GetHeadings())

	// Derived table must expose the original named-window display heading.
	derivedPlan, err := buildNamedWindowPlan(t, "select d.`row_number() over w` from (select row_number() over w from nation window w as ()) d")
	require.NoError(t, err)
	require.Equal(t, []string{"row_number() over w"}, derivedPlan.GetQuery().GetHeadings())

	// ROLLUP window rewrite preserves original named-window heading.
	rollupPlan, err := buildNamedWindowPlan(t, "select n_regionkey, sum(count(*)) over w from nation group by n_regionkey with rollup window w as ()")
	require.NoError(t, err)
	require.Equal(t, []string{"n_regionkey", "sum(count(*)) over w"}, rollupPlan.GetQuery().GetHeadings())

	// Explicit alias control stays unchanged.
	aliasPlan, err := buildNamedWindowPlan(t, "select row_number() over w as rn from nation window w as ()")
	require.NoError(t, err)
	require.Equal(t, []string{"rn"}, aliasPlan.GetQuery().GetHeadings())

	// PREPARE preserves original named-window heading metadata.
	prepPlan, err := runOneStmt(NewMockOptimizer(false), t, "prepare p_heading from 'select row_number() over w from nation window w as ()'")
	require.NoError(t, err)
	require.Equal(t, []string{"row_number() over w"}, prepPlan.GetDcl().GetPrepare().GetPlan().GetQuery().GetHeadings())
}

func TestNamedWindowR2ViewRejectsTempTableInUnusedWindow(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{
			name: "create view direct unused window temp table",
			sql:  "create view v_tmp as select 1 window unused as (order by (select n_nationkey from nation limit 1))",
		},
		{
			name: "create view nested unused window temp table",
			sql:  "create view v_tmp_nested as select 1 window w1 as (order by (select 1 window w2 as (order by (select n_nationkey from nation limit 1))))",
		},
		{
			name: "alter view direct unused window temp table",
			sql:  "alter view v_existing as select 1 window unused as (order by (select n_nationkey from nation limit 1))",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false)
			ctx.tables["nation"].IsTemporary = true
			existingView, err := json.Marshal(ViewData{
				DefaultDatabase: "tpch",
				Stmt:            "create view v_existing as select 1 as a",
			})
			require.NoError(t, err)
			ctx.objects["v_existing"] = &ObjectRef{SchemaName: "tpch", ObjName: "v_existing", Obj: 9002}
			ctx.tables["v_existing"] = &TableDef{
				DbName:    "tpch",
				Name:      "v_existing",
				TblId:     9002,
				TableType: catalog.SystemViewRel,
				ViewSql:   &planpb.ViewDef{View: string(existingView)},
			}

			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			_, err = BuildPlan(ctx, stmt, false)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrViewSelectTmpTable), "got: %v", err)
			require.Equal(t, uint16(moerr.ER_VIEW_SELECT_TMPTABLE), err.(*moerr.Error).MySQLCode())
		})
	}

	// Persistent table control in unused window remains admissible.
	ctx := NewMockCompilerContext(false)
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create view v_persist as select 1 window unused as (order by (select r_regionkey from region limit 1))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
}
