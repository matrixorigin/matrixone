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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// A prepared assignment and a scalar subquery infer types before the SELECT
// is bound. Check both against the same independently specified visible schema.
func requireStarOrder(t *testing.T, sql string, want []string) {
	t.Helper()
	optimizer := NewMockOptimizer(false)
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	source := stmt.(*tree.Select)
	builder := NewQueryBuilder(plan.Query_SELECT, optimizer.CurrentContext(), true, false)
	ctx := NewBindContext(builder, nil)
	require.Equal(t, want, numericProjectionOutputNames(builder, source, ctx, make(map[*tree.Select]bool)))
	binder := NewProjectionBinder(builder, ctx, nil)
	names, _, ok, err := binder.numericScalarSelectOutputs(source, 0, make(map[*tree.Select]bool), nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, want, names)

	p, err := runOneStmt(optimizer, t, sql)
	require.NoError(t, err)
	require.Equal(t, want, p.GetQuery().Headings)
}

func TestUnqualifiedStarJoinUsingOrder(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "explicit using",
			sql: "select * from (select 1 as id, 2 as left_only) l " +
				"right join (select 1 as id, 3 as right_only) r using (id)",
			want: []string{"id", "right_only", "left_only"},
		},
		{
			name: "natural right",
			sql: "select * from (select 1 as id, 2 as left_only) l " +
				"natural right join (select 1 as id, 3 as right_only) r",
			want: []string{"id", "right_only", "left_only"},
		},
		{
			name: "multiple using columns follow right operand",
			sql: "select * from (select 1 as a, 2 as b, 10 as left_only) l " +
				"right join (select 2 as b, 1 as a, 20 as right_only) r using (a, b)",
			want: []string{"b", "a", "right_only", "left_only"},
		},
		{
			name: "multiple natural columns follow right operand",
			sql: "select * from (select 1 as a, 2 as b, 10 as left_only) l " +
				"natural right join (select 2 as b, 1 as a, 20 as right_only) r",
			want: []string{"b", "a", "right_only", "left_only"},
		},
		{
			name: "merged column leads in the right operand",
			sql: "select * from (select 1 as a, 2 as b, 10 as left_only) l " +
				"right join ((select 1 as a, 2 as b, 20 as mid_only) m " +
				"left join (select 2 as b, 30 as right_only) r using (b)) using (a, b)",
			want: []string{"b", "a", "mid_only", "right_only", "left_only"},
		},
		{
			name: "left join explicit using preserves clause order",
			sql: "select * from (select 1 as a, 2 as b, 10 as left_only) l " +
				"left join (select 2 as b, 1 as a, 20 as right_only) r using (b, a)",
			want: []string{"b", "a", "left_only", "right_only"},
		},
		{
			name: "inner join explicit using preserves clause order",
			sql: "select * from (select 1 as a, 2 as b, 10 as left_only) l " +
				"join (select 2 as b, 1 as a, 20 as right_only) r using (b, a)",
			want: []string{"b", "a", "left_only", "right_only"},
		},
		{
			name: "nested right join using",
			sql: "select * from (select 1 as id, 2 as left_only) l " +
				"right join ((select 1 as id, 3 as mid_only) m " +
				"left join (select 1 as id, 4 as right_only) r using (id)) using (id)",
			want: []string{"id", "mid_only", "right_only", "left_only"},
		},
		{
			name: "right join on keeps existing order",
			sql: "select * from (select 1 as left_id, 2 as left_only) l " +
				"right join (select 1 as right_id, 3 as right_only) r " +
				"on l.left_id = r.right_id",
			want: []string{"left_id", "left_only", "right_id", "right_only"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requireStarOrder(t, test.sql, test.want)
		})
	}
}

type restoreViewOrderMockCompilerContext struct {
	*MockCompilerContext
	rootSQL                  string
	legacyRightJoinUsingStar bool
	legacyNaturalJoinStar    bool
}

func (c *restoreViewOrderMockCompilerContext) GetRootSql() string {
	return c.rootSQL
}

func (c *restoreViewOrderMockCompilerContext) GetRestoreViewLegacyRightJoinUsingStar() bool {
	return c.legacyRightJoinUsingStar
}

func (c *restoreViewOrderMockCompilerContext) GetRestoreViewLegacyNaturalJoinStar() bool {
	return c.legacyNaturalJoinStar
}

func TestRightJoinUsingViewUpgradeCompatibility(t *testing.T) {
	newTables := func() *MockCompilerContext {
		ctx := NewMockCompilerContext(true)
		intTyp := plan.Type{Id: int32(types.T_int32), Width: 32}
		ctx.objects["l"] = &ObjectRef{SchemaName: ctx.DefaultDatabase(), ObjName: "l"}
		ctx.tables["l"] = &TableDef{
			Name:      "l",
			DbName:    ctx.DefaultDatabase(),
			TableType: catalog.SystemOrdinaryRel,
			Cols: []*ColDef{
				{Name: "id", Typ: intTyp},
				{Name: "left_value", Typ: intTyp},
			},
		}
		ctx.objects["r"] = &ObjectRef{SchemaName: ctx.DefaultDatabase(), ObjName: "r"}
		ctx.tables["r"] = &TableDef{
			Name:      "r",
			DbName:    ctx.DefaultDatabase(),
			TableType: catalog.SystemOrdinaryRel,
			Cols: []*ColDef{
				{Name: "id", Typ: intTyp},
				{Name: "right_value", Typ: intTyp},
			},
		}
		return ctx
	}

	addView := func(ctx *MockCompilerContext, name string, data ViewData, colNames []string) {
		t.Helper()
		raw, err := json.Marshal(data)
		require.NoError(t, err)
		intTyp := plan.Type{Id: int32(types.T_int32), Width: 32}
		cols := make([]*ColDef, len(colNames))
		for i, col := range colNames {
			cols[i] = &ColDef{Name: col, Typ: intTyp}
		}
		ctx.objects[name] = &ObjectRef{SchemaName: ctx.DefaultDatabase(), ObjName: name}
		ctx.tables[name] = &TableDef{
			Name:      name,
			DbName:    ctx.DefaultDatabase(),
			TableType: catalog.SystemViewRel,
			Cols:      cols,
			ViewSql:   &plan.ViewDef{View: string(raw)},
		}
	}

	buildSelect := func(t *testing.T, ctx CompilerContext, sql string) *Query {
		t.Helper()
		stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(ctx, stmt, false)
		require.NoError(t, err)
		return p.GetQuery()
	}

	resolveProjectedSources := func(t *testing.T, q *Query) []string {
		t.Helper()
		var trace func(nodeID int32, expr *Expr) string
		trace = func(nodeID int32, expr *Expr) string {
			col := expr.GetCol()
			if col == nil {
				return ""
			}
			node := q.Nodes[nodeID]
			if node.NodeType == plan.Node_TABLE_SCAN && node.TableDef != nil {
				return node.TableDef.Name + "." + node.TableDef.Cols[col.ColPos].Name
			}
			if len(node.Children) == 0 {
				return col.Name
			}
			childID := node.Children[col.RelPos]
			child := q.Nodes[childID]
			if child.NodeType == plan.Node_TABLE_SCAN && child.TableDef != nil {
				return child.TableDef.Name + "." + child.TableDef.Cols[col.ColPos].Name
			}
			if len(child.ProjectList) > int(col.ColPos) {
				return trace(childID, child.ProjectList[col.ColPos])
			}
			return trace(childID, expr)
		}
		rootID := q.Steps[len(q.Steps)-1]
		root := q.Nodes[rootID]
		names := make([]string, len(root.ProjectList))
		for i, expr := range root.ProjectList {
			names[i] = trace(rootID, expr)
		}
		return names
	}

	t.Run("natural join preserves saved positions across restore", func(t *testing.T) {
		const sql = "create view v_natural (x,y) as select * from l natural join r"
		for _, legacy := range []bool{true, false} {
			ctx := &restoreViewOrderMockCompilerContext{MockCompilerContext: newTables(), rootSQL: sql, legacyNaturalJoinStar: legacy}
			ctx.tables["l"].Cols[1].Name = "v"
			ctx.tables["r"].Cols[1].Name = "v"
			cols := ctx.tables["r"].Cols
			cols[0], cols[1] = cols[1], cols[0]
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			def := p.GetDdl().GetCreateView().GetTableDef()
			var data ViewData
			require.NoError(t, json.Unmarshal([]byte(def.GetViewSql().GetView()), &data))
			require.Equal(t, !legacy, data.NaturalJoinStarOrder)
			addView(ctx.MockCompilerContext, "v_natural", data, []string{"x", "y"})
			q := buildSelect(t, ctx.MockCompilerContext, "select x,y from v_natural")
			want := []string{"l.id", "l.v"}
			if legacy {
				want = []string{"l.v", "l.id"}
			}
			require.Equal(t, want, resolveProjectedSources(t, q))
		}
	})

	t.Run("legacy aliased view preserves released ordinal mapping", func(t *testing.T) {
		ctx := newTables()
		addView(ctx, "v_legacy", ViewData{
			Stmt:            "create view v_legacy (id, left_value, right_value) as select * from l right join r using (id)",
			DefaultDatabase: ctx.DefaultDatabase(),
			SecurityType:    "DEFINER",
		}, []string{"id", "left_value", "right_value"})

		q := buildSelect(t, ctx, "select left_value, right_value from v_legacy")
		require.Equal(t, []string{"left_value", "right_value"}, q.Headings)
		require.Equal(t, []string{"l.left_value", "r.right_value"}, resolveProjectedSources(t, q))
	})

	t.Run("fresh view creation stamps flag and uses MySQL 8.0 order", func(t *testing.T) {
		const createSQL = "create view v_fresh (id, right_value, left_value) as select * from l right join r using (id)"
		ctx := &restoreViewOrderMockCompilerContext{
			MockCompilerContext: newTables(),
			rootSQL:             createSQL,
		}
		stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, createSQL, 1)
		require.NoError(t, err)
		defer stmt.Free()

		p, err := BuildPlan(ctx, stmt, false)
		require.NoError(t, err)
		def := p.GetDdl().GetCreateView().GetTableDef()
		var data ViewData
		require.NoError(t, json.Unmarshal([]byte(def.GetViewSql().GetView()), &data))
		require.True(t, data.RightJoinUsingStarOrder)

		def.DbName = ctx.DefaultDatabase()
		def.TableType = catalog.SystemViewRel
		ctx.objects["v_fresh"] = &ObjectRef{SchemaName: ctx.DefaultDatabase(), ObjName: "v_fresh"}
		ctx.tables["v_fresh"] = def

		q := buildSelect(t, ctx, "select right_value, left_value from v_fresh")
		require.Equal(t, []string{"right_value", "left_value"}, q.Headings)
		require.Equal(t, []string{"r.right_value", "l.left_value"}, resolveProjectedSources(t, q))
	})

	t.Run("restore of legacy view keeps legacy order and omits flag", func(t *testing.T) {
		const createSQL = "create view v_restored as select * from l right join r using (id)"
		ctx := &restoreViewOrderMockCompilerContext{
			MockCompilerContext:      newTables(),
			rootSQL:                  createSQL,
			legacyRightJoinUsingStar: true,
		}
		stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, createSQL, 1)
		require.NoError(t, err)
		defer stmt.Free()

		p, err := BuildPlan(ctx, stmt, false)
		require.NoError(t, err)
		def := p.GetDdl().GetCreateView().GetTableDef()
		require.Equal(t, []string{"id", "left_value", "right_value"}, []string{def.Cols[0].Name, def.Cols[1].Name, def.Cols[2].Name})
		require.NotContains(t, def.GetViewSql().GetView(), "right_join_using_star_order")

		var data ViewData
		require.NoError(t, json.Unmarshal([]byte(def.GetViewSql().GetView()), &data))
		require.False(t, data.RightJoinUsingStarOrder)

		// Also check dependency collection honors the restore legacy flag cleanly.
		_, err = CollectRestoreViewDependencies(ctx, stmt.(*tree.CreateView), nil, nil)
		require.NoError(t, err)
	})

	t.Run("outer fresh right join using over legacy view does not leak legacy order", func(t *testing.T) {
		ctx := newTables()
		addView(ctx, "v_legacy", ViewData{
			Stmt:            "create view v_legacy (id, left_value, right_value) as select * from l right join r using (id)",
			DefaultDatabase: ctx.DefaultDatabase(),
			SecurityType:    "DEFINER",
		}, []string{"id", "left_value", "right_value"})

		q := buildSelect(t, ctx, "select * from v_legacy right join (select 1 as id, 30 as extra_value) x using (id)")
		require.Equal(t, []string{"id", "extra_value", "left_value", "right_value"}, q.Headings)
	})
}

func TestNaturalJoinVisibleColumnOrder(t *testing.T) {
	const left = "(select 10 as c, 1 as b) l"
	const right = "(select 2 as a, 1 as b, 10 as c) r"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{"inner", "select * from " + left + " natural join " + right, []string{"c", "b", "a"}},
		{"left", "select * from " + left + " natural left join " + right, []string{"c", "b", "a"}},
		{"full", "select * from " + left + " natural full join " + right, []string{"c", "b", "a"}},
		{
			"right follows preserved operand",
			"select * from (select 10 as c, 1 as b, 4 as x) l natural right join " + right,
			[]string{"b", "c", "a", "x"},
		},
		{
			"right nested",
			"select * from " + left + " natural join " +
				"((select 2 as a, 1 as b) m natural join (select 1 as b, 10 as c) r)",
			[]string{"c", "b", "a"},
		},
		{
			"left nested uses merged order",
			"select * from ((select 2 as a, 1 as b) l natural join (select 1 as b, 10 as c) m) " +
				"natural join (select 10 as c, 2 as a, 1 as b) r",
			[]string{"b", "a", "c"},
		},
		{
			"flat three table control",
			"select * from " + left + " natural join (select 2 as a, 1 as b) m " +
				"natural join (select 1 as b, 10 as c) r",
			[]string{"b", "c", "a"},
		},
		{
			"case insensitive common names",
			"select * from (select 10 as C, 1 as b) l natural join (select 2 as a, 1 as B, 10 as c) r",
			[]string{"c", "b", "a"},
		},
		{"empty literal heading", "select * from (select '') l natural join (select '') r", []string{""}},
		{"empty name_const heading", "select * from (select name_const('',1)) l natural right join (select 2 as v, name_const('',1)) r", []string{"", "v"}},
		{"implicit key", "select * from (select 1) l natural right join (select 2 as v, 1) r", []string{"1", "v"}},
		{"quoted key", "select * from (select 1 as `K X`) l natural right join (select 2 as v, 1 as `k x`) r", []string{"k x", "v"}},
		{"expression key", "select * from (select (1 + 2)) l natural right join (select 2 as v, 1 + 2) r", []string{"1 + 2", "v"}},
		{
			"derived full using under natural right",
			"select * from (select * from (select 2 as a, 1 as b, 4 as x) l full join " +
				"(select 3 as b, 5 as a, 8 as y) r using (b,a)) d natural right join (select 5 as a, 3 as b, 7 as z) t",
			[]string{"a", "b", "z", "x", "y"},
		},
		{"no common columns", "select * from (select 10 as c) l natural join (select 2 as a) r", []string{"c", "a"}},
		{"explicit using order unchanged", "select * from " + left + " join " + right + " using (b, c)", []string{"b", "c", "a"}},
		{"qualified stars unchanged", "select l.*, r.* from " + left + " natural join " + right, []string{"c", "b", "a", "b", "c"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requireStarOrder(t, test.sql, test.want)
		})
	}
}

func TestNaturalJoinUnknownStarOutput(t *testing.T) {
	join := &tree.JoinTableExpr{JoinType: tree.JOIN_TYPE_NATURAL, Left: &tree.TableName{}, Right: &tree.TableName{}}
	sources := []numericProjectionSourceInfo{
		{outputKnown: true, outputNames: []string{""}},
		{outputKnown: false},
	}
	cursor := 0
	_, ok := numericProjectionStarOutputs(join, sources, &cursor)
	require.False(t, ok)
}

func TestNaturalJoinRejectsAmbiguousCommonColumns(t *testing.T) {
	for _, sql := range []string{
		"select * from ((select 1 as c) l cross join (select 2 as c) m) natural join (select 1 as c) r",
		"select * from (select 1 as c) l natural join ((select 1 as c) m cross join (select 2 as c) r)",
	} {
		_, err := runOneStmt(NewMockOptimizer(false), t, sql)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
	}
}

func TestNaturalJoinColumnVisibility(t *testing.T) {
	optimizer := NewMockOptimizer(false)
	builder := &QueryBuilder{compCtx: optimizer.CurrentContext()}
	left, right := NewBindContext(nil, nil), NewBindContext(nil, nil)
	left.bindingTree = &BindingTreeNode{binding: &Binding{
		table:          "l",
		cols:           []string{"account_id", "c", "left_hidden", "b", "right_hidden"},
		colIsHidden:    []bool{false, false, true, false, false},
		isClusterTable: true,
	}}
	right.bindingTree = &BindingTreeNode{binding: &Binding{
		table:          "r",
		cols:           []string{"right_hidden", "b", "account_id", "c", "left_hidden"},
		colIsHidden:    []bool{true, false, false, false, false},
		isClusterTable: true,
	}}
	for _, test := range []struct {
		name    string
		account uint32
		want    []string
	}{
		{"system account", 0, []string{"account_id", "c", "b"}},
		{"tenant account", 1, []string{"c", "b"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			optimizer.ctxt.GetAccountIdFunc = func() (uint32, error) { return test.account, nil }
			cols, err := builder.naturalJoinUsingColumns(left, right, plan.Node_INNER)
			require.NoError(t, err)
			require.Equal(t, test.want, cols)
		})
	}
	lookupErr := moerr.NewInternalErrorNoCtx("account lookup failed")
	optimizer.ctxt.GetAccountIdFunc = func() (uint32, error) { return 0, lookupErr }
	_, err := builder.naturalJoinUsingColumns(left, right, plan.Node_INNER)
	require.ErrorIs(t, err, lookupErr)
}
