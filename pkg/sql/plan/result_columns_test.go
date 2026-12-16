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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
)

func TestGetResultColumnsFromPlanCarriesConstraintMetadata(t *testing.T) {
	tableDef := &planpb.TableDef{
		Name: "t",
		Pkey: &planpb.PrimaryKeyDef{Names: []string{"id"}},
		Cols: []*planpb.ColDef{
			{
				Name:    "id",
				Primary: true,
				Typ: planpb.Type{
					Id:          int32(types.T_int32),
					NotNullable: true,
					AutoIncr:    true,
				},
			},
			{Name: "uk", Typ: planpb.Type{Id: int32(types.T_int32)}, NotNull: true},
			{Name: "nullable", Typ: planpb.Type{Id: int32(types.T_int32)}},
		},
		Indexes: []*planpb.IndexDef{{IndexName: "uk_t", Parts: []string{"uk"}, Unique: true}},
	}

	scanProjects := make([]*planpb.Expr, len(tableDef.Cols))
	for i, col := range tableDef.Cols {
		scanProjects[i] = &planpb.Expr{
			Typ: col.Typ,
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
				ColPos: int32(i),
				Name:   "t." + col.Name,
			}},
		}
	}
	resultProjects := make([]*planpb.Expr, len(tableDef.Cols))
	for i, col := range tableDef.Cols {
		resultProjects[i] = &planpb.Expr{
			Typ: col.Typ,
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
				ColPos:  int32(i),
				Name:    "t." + col.Name,
				TblName: "t",
			}},
		}
	}

	got := GetResultColumnsFromPlan(&planpb.Plan{Plan: &planpb.Plan_Query{Query: &planpb.Query{
		StmtType: planpb.Query_SELECT,
		Steps:    []int32{1},
		Nodes: []*planpb.Node{
			{NodeId: 0, NodeType: planpb.Node_TABLE_SCAN, TableDef: tableDef, ProjectList: scanProjects},
			{NodeId: 1, NodeType: planpb.Node_PROJECT, Children: []int32{0}, ProjectList: resultProjects},
		},
		Headings: []string{"id", "uk", "nullable"},
	}}})

	require.Len(t, got, 3)
	require.True(t, got[0].Primary)
	require.False(t, got[0].Unique)
	require.True(t, got[0].NotNull)
	require.True(t, got[0].Typ.NotNullable)
	require.True(t, got[0].Typ.AutoIncr)
	require.False(t, got[1].Primary)
	require.True(t, got[1].Unique)
	require.True(t, got[1].NotNull)
	require.False(t, got[2].Primary)
	require.False(t, got[2].Unique)
	require.False(t, got[2].NotNull)

	wire, err := got[1].Marshal()
	require.NoError(t, err)
	var roundTrip planpb.ColDef
	require.NoError(t, roundTrip.Unmarshal(wire))
	require.True(t, roundTrip.Unique)
}

func TestGetResultColumnsFromPlanPreservesReorderedConstraintMetadata(t *testing.T) {
	tableDef := &planpb.TableDef{
		Name: "t",
		Pkey: &planpb.PrimaryKeyDef{Names: []string{"id"}},
		Cols: []*planpb.ColDef{
			{
				Name:    "id",
				Primary: true,
				Typ: planpb.Type{
					Id:          int32(types.T_int32),
					NotNullable: true,
					AutoIncr:    true,
				},
			},
			{Name: "unique_value", Typ: planpb.Type{Id: int32(types.T_int32)}, NotNull: true},
		},
		Indexes: []*planpb.IndexDef{{IndexName: "uk_t", Parts: []string{"unique_value"}, Unique: true}},
	}

	const scanRelPos = int32(7)
	scanProjects := []*planpb.Expr{
		{Typ: tableDef.Cols[0].Typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
			RelPos: scanRelPos, ColPos: 0, Name: "t.id", TblName: "t",
		}}},
		{Typ: tableDef.Cols[1].Typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
			RelPos: scanRelPos, ColPos: 1, Name: "t.unique_value", TblName: "t",
		}}},
	}
	// The output order differs from the source order. In particular, ColPos=1
	// is the first output expression, not the second entry in ProjectList.
	resultProjects := []*planpb.Expr{
		{Typ: tableDef.Cols[1].Typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
			RelPos: scanRelPos, ColPos: 1, Name: "t.unique_value", TblName: "t",
		}}},
		{Typ: tableDef.Cols[0].Typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
			RelPos: scanRelPos, ColPos: 0, Name: "t.id", TblName: "t",
		}}},
	}

	got := GetResultColumnsFromPlan(&planpb.Plan{Plan: &planpb.Plan_Query{Query: &planpb.Query{
		StmtType: planpb.Query_SELECT,
		Steps:    []int32{1},
		Nodes: []*planpb.Node{
			{NodeId: 0, NodeType: planpb.Node_TABLE_SCAN, TableDef: tableDef, ProjectList: scanProjects},
			{NodeId: 1, NodeType: planpb.Node_PROJECT, Children: []int32{0}, ProjectList: resultProjects},
		},
		Headings: []string{"unique_value", "id"},
	}}})

	require.Len(t, got, 2)
	require.False(t, got[0].Primary)
	require.True(t, got[0].Unique)
	require.True(t, got[0].NotNull)
	require.False(t, got[0].Typ.AutoIncr)
	require.True(t, got[1].Primary)
	require.False(t, got[1].Unique)
	require.True(t, got[1].NotNull)
	require.True(t, got[1].Typ.AutoIncr)
}

func TestGetResultColumnsFromPlanCarriesJoinedColumnMetadata(t *testing.T) {
	mock := NewMockOptimizer(false)
	logicalPlan, err := runOneStmt(mock, t,
		"select n.n_nationkey from nation n join region r on n.n_regionkey = r.r_regionkey")
	require.NoError(t, err)

	columns := GetResultColumnsFromPlan(logicalPlan)
	require.Len(t, columns, 1)
	require.True(t, columns[0].Primary)
	require.True(t, columns[0].NotNull)
	require.True(t, columns[0].Typ.NotNullable)
}

func TestGetResultColumnsFromPlanClearsNotNullForOuterJoinedColumn(t *testing.T) {
	mock := NewMockOptimizer(false)
	logicalPlan, err := runOneStmt(mock, t,
		"select r.r_regionkey from nation n left join region r on n.n_regionkey = r.r_regionkey")
	require.NoError(t, err)

	columns := GetResultColumnsFromPlan(logicalPlan)
	require.Len(t, columns, 1)
	require.True(t, columns[0].Primary)
	require.False(t, columns[0].NotNull)
	require.False(t, columns[0].Typ.NotNullable)
}

func TestGetResultColumnsFromPlanPrunedRemappedSlotsDoNotCollide(t *testing.T) {
	mock := NewMockOptimizer(false)

	t.Run("filter pruned PK column does not leak to non-PK projection", func(t *testing.T) {
		logicalPlan, err := runOneStmt(mock, t,
			"select n_name, n_comment from nation where n_nationkey = 1")
		require.NoError(t, err)

		columns := GetResultColumnsFromPlan(logicalPlan)
		require.Len(t, columns, 2)
		require.False(t, columns[0].Primary, "n_name must not inherit n_nationkey Primary flag")
		require.False(t, columns[1].Primary, "n_comment must not inherit n_nationkey Primary flag")
		require.False(t, columns[1].NotNull, "n_comment is nullable")
	})

	t.Run("sort with pruned key preserves per-column metadata", func(t *testing.T) {
		logicalPlan, err := runOneStmt(mock, t,
			"select n_comment, n_nationkey from nation order by n_regionkey")
		require.NoError(t, err)

		columns := GetResultColumnsFromPlan(logicalPlan)
		require.Len(t, columns, 2)
		require.False(t, columns[0].Primary, "n_comment must not inherit Primary")
		require.False(t, columns[0].NotNull, "n_comment is nullable")
		require.True(t, columns[1].Primary, "n_nationkey must keep Primary")
		require.True(t, columns[1].NotNull, "n_nationkey must keep NotNull")
	})

	t.Run("left join with pruned key and non-PK right column", func(t *testing.T) {
		logicalPlan, err := runOneStmt(mock, t,
			"select n.n_comment, n.n_nationkey, r.r_comment, r.r_regionkey from nation n left join region r on n.n_regionkey = r.r_regionkey")
		require.NoError(t, err)

		columns := GetResultColumnsFromPlan(logicalPlan)
		require.Len(t, columns, 4)
		require.False(t, columns[0].Primary)
		require.False(t, columns[0].NotNull)
		require.True(t, columns[1].Primary)
		require.True(t, columns[1].NotNull)
		require.False(t, columns[2].Primary)
		require.False(t, columns[2].NotNull)
		require.True(t, columns[3].Primary)
		require.False(t, columns[3].NotNull)
		require.False(t, columns[3].Typ.NotNullable)
	})

	t.Run("derived expression in slot 0 does not inherit sibling column flags", func(t *testing.T) {
		logicalPlan, err := runOneStmt(mock, t,
			"select expr_col, n_nationkey from (select n_nationkey + 1 as expr_col, n_nationkey from nation) sub")
		require.NoError(t, err)

		columns := GetResultColumnsFromPlan(logicalPlan)
		require.Len(t, columns, 2)
		require.False(t, columns[0].Primary, "expression column must not inherit Primary")
		require.False(t, columns[0].Typ.AutoIncr)
		require.True(t, columns[1].Primary)
	})
}

// The helpers below build the smallest typed plan fragments for the
// result-column source tracer. Table "t" has a primary auto-increment key
// (id), a column made unique by a single-part unique index (uk), and a plain
// nullable column; table "t2" has one plain column, so tracing that reaches a
// different table is observably different.
func rcTableDef() *planpb.TableDef {
	return &planpb.TableDef{
		Name: "t",
		Pkey: &planpb.PrimaryKeyDef{Names: []string{"id"}},
		Cols: []*planpb.ColDef{
			{Name: "id", Primary: true, Typ: planpb.Type{Id: int32(types.T_int32), NotNullable: true, AutoIncr: true}},
			{Name: "uk", Typ: planpb.Type{Id: int32(types.T_int32)}},
			{Name: "plain", Typ: planpb.Type{Id: int32(types.T_int32)}},
		},
		Indexes: []*planpb.IndexDef{{IndexName: "uk_t", Parts: []string{"uk"}, Unique: true}},
	}
}

func rcPlainTableDef() *planpb.TableDef {
	return &planpb.TableDef{
		Name: "t2",
		Cols: []*planpb.ColDef{{Name: "plain", Typ: planpb.Type{Id: int32(types.T_int32)}}},
	}
}

var (
	rcPKSource    = resultColumnSource{primary: true, notNull: true, autoIncr: true}
	rcUKSource    = resultColumnSource{unique: true}
	rcPlainSource = resultColumnSource{}
)

func rcCol(relPos, colPos int32) *planpb.Expr {
	return &planpb.Expr{
		Typ:  planpb.Type{Id: int32(types.T_int32)},
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: relPos, ColPos: colPos}},
	}
}

func rcLit() *planpb.Expr {
	return &planpb.Expr{
		Typ:  planpb.Type{Id: int32(types.T_int64)},
		Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: 1}}},
	}
}

func rcScan(tableDef *planpb.TableDef, tags []int32, projects ...*planpb.Expr) *planpb.Node {
	return &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, TableDef: tableDef, BindingTags: tags, ProjectList: projects}
}

func rcNode(nodeType planpb.Node_NodeType, children []int32, projects ...*planpb.Expr) *planpb.Node {
	return &planpb.Node{NodeType: nodeType, Children: children, ProjectList: projects}
}

func rcJoin(joinType planpb.Node_JoinType, children []int32, projects ...*planpb.Expr) *planpb.Node {
	return &planpb.Node{NodeType: planpb.Node_JOIN, JoinType: joinType, Children: children, ProjectList: projects}
}

func rcRequireSource(t *testing.T, want *resultColumnSource, got *resultColumnSource) {
	t.Helper()
	if want == nil {
		require.Nil(t, got)
		return
	}
	require.NotNil(t, got)
	require.Equal(t, *want, *got)
}

func TestResultColumnSourceFromTableDefDerivesKeyAndNullability(t *testing.T) {
	tests := []struct {
		name   string
		nilDef bool
		mutate func(*planpb.TableDef)
		colPos int32
		want   *resultColumnSource
	}{
		{name: "nil table def", nilDef: true, want: nil},
		{name: "hidden index table is never a user source", colPos: 0, want: nil,
			mutate: func(d *planpb.TableDef) { d.Name = catalog.IndexTableNamePrefix + "secondary_t" }},
		{name: "negative column position", colPos: -1, want: nil},
		{name: "column position past end", colPos: 3, want: nil},
		{name: "nil column definition", colPos: 2, want: nil,
			mutate: func(d *planpb.TableDef) { d.Cols[2] = nil }},
		{name: "hidden column", colPos: 2, want: nil,
			mutate: func(d *planpb.TableDef) { d.Cols[2].Hidden = true }},
		{name: "column primary flag", colPos: 0, want: &rcPKSource},
		{name: "primary from pkey names implies not null", colPos: 0, want: &rcPKSource,
			mutate: func(d *planpb.TableDef) {
				d.Cols[0].Primary = false
				d.Cols[0].Typ.NotNullable = false
				d.Pkey.Names = []string{"ID"}
			}},
		{name: "primary suppresses column unique flag", colPos: 0, want: &rcPKSource,
			mutate: func(d *planpb.TableDef) { d.Cols[0].Unique = true }},
		{name: "column unique flag", colPos: 2, want: &rcUKSource,
			mutate: func(d *planpb.TableDef) { d.Cols[2].Unique = true }},
		{name: "single-part unique index", colPos: 1, want: &rcUKSource},
		{name: "single-part unique index matches case-insensitively", colPos: 2, want: &rcUKSource,
			mutate: func(d *planpb.TableDef) {
				d.Indexes = []*planpb.IndexDef{{IndexName: "u", Parts: []string{"PLAIN"}, Unique: true}}
			}},
		{name: "nil, non-unique and multi-part indexes are not unique keys", colPos: 2, want: &rcPlainSource,
			mutate: func(d *planpb.TableDef) {
				d.Indexes = []*planpb.IndexDef{
					nil,
					{IndexName: "k", Parts: []string{"plain"}},
					{IndexName: "u2", Parts: []string{"plain", "uk"}, Unique: true},
				}
			}},
		{name: "column not null", colPos: 2, want: &resultColumnSource{notNull: true},
			mutate: func(d *planpb.TableDef) { d.Cols[2].NotNull = true }},
		{name: "type not nullable", colPos: 2, want: &resultColumnSource{notNull: true},
			mutate: func(d *planpb.TableDef) { d.Cols[2].Typ.NotNullable = true }},
		{name: "default disallows null", colPos: 2, want: &resultColumnSource{notNull: true},
			mutate: func(d *planpb.TableDef) { d.Cols[2].Default = &planpb.Default{NullAbility: false} }},
		{name: "default allows null", colPos: 2, want: &rcPlainSource,
			mutate: func(d *planpb.TableDef) { d.Cols[2].Default = &planpb.Default{NullAbility: true} }},
		{name: "auto increment on non-key column", colPos: 2, want: &resultColumnSource{autoIncr: true},
			mutate: func(d *planpb.TableDef) { d.Cols[2].Typ.AutoIncr = true }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var tableDef *planpb.TableDef
			if !test.nilDef {
				tableDef = rcTableDef()
				if test.mutate != nil {
					test.mutate(tableDef)
				}
			}
			rcRequireSource(t, test.want, resultColumnSourceFromTableDef(tableDef, test.colPos))
		})
	}
}

func TestResultColumnNodeClassification(t *testing.T) {
	sources := map[planpb.Node_NodeType]bool{
		planpb.Node_TABLE_SCAN:    true,
		planpb.Node_EXTERNAL_SCAN: true,
		planpb.Node_FUNCTION_SCAN: true,
		planpb.Node_PROJECT:       false,
		planpb.Node_JOIN:          false,
		planpb.Node_VALUE_SCAN:    false,
	}
	for nodeType, want := range sources {
		require.Equal(t, want, isResultColumnSourceNode(nodeType), nodeType.String())
	}

	// Transparent nodes forward a child's column unchanged; every other node
	// either computes its output (AGG, WINDOW, UNION) or is handled
	// separately (JOIN, scans).
	transparent := map[planpb.Node_NodeType]bool{
		planpb.Node_PROJECT:    true,
		planpb.Node_FILTER:     true,
		planpb.Node_SORT:       true,
		planpb.Node_SAMPLE:     true,
		planpb.Node_MATERIAL:   true,
		planpb.Node_PARTITION:  true,
		planpb.Node_GATHER:     true,
		planpb.Node_AGG:        false,
		planpb.Node_WINDOW:     false,
		planpb.Node_UNION:      false,
		planpb.Node_JOIN:       false,
		planpb.Node_TABLE_SCAN: false,
	}
	for nodeType, want := range transparent {
		require.Equal(t, want, isResultColumnTransparentNode(nodeType), nodeType.String())
	}
}

func TestResultColumnRefIdentityAndNameMatching(t *testing.T) {
	ref := func(relPos, colPos int32, name, tbl, db string) *planpb.ColRef {
		return &planpb.ColRef{RelPos: relPos, ColPos: colPos, Name: name, TblName: tbl, DbName: db}
	}

	t.Run("same position", func(t *testing.T) {
		require.False(t, resultColumnRefsHaveSamePosition(nil, ref(1, 2, "", "", "")))
		require.False(t, resultColumnRefsHaveSamePosition(ref(1, 2, "", "", ""), nil))
		require.True(t, resultColumnRefsHaveSamePosition(ref(1, 2, "a", "", ""), ref(1, 2, "b", "", "")))
		require.False(t, resultColumnRefsHaveSamePosition(ref(1, 2, "", "", ""), ref(1, 3, "", "", "")))
		require.False(t, resultColumnRefsHaveSamePosition(ref(1, 2, "", "", ""), ref(0, 2, "", "", "")))
	})

	tests := []struct {
		name        string
		left, right *planpb.ColRef
		want        bool
	}{
		{name: "nil left", left: nil, right: ref(0, 0, "a", "t", ""), want: false},
		{name: "nil right", left: ref(0, 0, "a", "t", ""), right: nil, want: false},
		{name: "names equal case-insensitively", left: ref(0, 0, "A", "t", "d"), right: ref(9, 9, "a", "T", "D"), want: true},
		{name: "names differ", left: ref(0, 0, "a", "t", ""), right: ref(0, 0, "b", "t", ""), want: false},
		{name: "names equal but tables differ", left: ref(0, 0, "a", "t", ""), right: ref(0, 0, "a", "u", ""), want: false},
		{name: "names equal but databases differ", left: ref(0, 0, "a", "t", "d1"), right: ref(0, 0, "a", "t", "d2"), want: false},
		{name: "names equal and missing qualifiers do not conflict", left: ref(0, 0, "a", "", ""), right: ref(0, 0, "a", "t", "d"), want: true},
		{name: "unnamed refs match on table", left: ref(0, 0, "", "t", "d"), right: ref(9, 9, "", "T", "D"), want: true},
		{name: "unnamed ref without table name", left: ref(0, 0, "", "", ""), right: ref(0, 0, "", "t", ""), want: false},
		{name: "unnamed refs on different tables", left: ref(0, 0, "", "t", ""), right: ref(0, 0, "", "u", ""), want: false},
		{name: "unnamed refs on different databases", left: ref(0, 0, "", "t", "d1"), right: ref(0, 0, "", "t", "d2"), want: false},
		{name: "table-only match requires both names empty", left: ref(0, 0, "a", "t", ""), right: ref(0, 0, "", "t", ""), want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, resultColumnRefsMatchByName(test.left, test.right))
		})
	}
}

func TestResultColumnProjectionAtNodeResolvesIdentityBeforeName(t *testing.T) {
	named := func(relPos, colPos int32, name string) *planpb.Expr {
		expr := rcCol(relPos, colPos)
		expr.GetCol().Name = name
		expr.GetCol().TblName = "t"
		return expr
	}
	byName := named(3, 1, "t.b")
	byPos := named(3, 0, "t.a")
	node := rcNode(planpb.Node_PROJECT, nil, rcLit(), byName, byPos)

	require.Nil(t, resultColumnProjectionAtNode(nil, byPos.GetCol()))
	require.Nil(t, resultColumnProjectionAtNode(node, nil))
	// Identity wins over the projection slot: ColPos=0 is the third entry.
	require.Same(t, byPos, resultColumnProjectionAtNode(node, &planpb.ColRef{RelPos: 3, ColPos: 0, Name: "t.b"}))
	// Without an identity match the qualified name is used.
	require.Same(t, byName, resultColumnProjectionAtNode(node, &planpb.ColRef{RelPos: 8, ColPos: 8, Name: "T.B", TblName: "t"}))
	require.Nil(t, resultColumnProjectionAtNode(node, &planpb.ColRef{RelPos: 8, ColPos: 8, Name: "t.c", TblName: "t"}))
}

func TestNodeProjectListIsLocallyRemapped(t *testing.T) {
	tests := []struct {
		name string
		node *planpb.Node
		want bool
	}{
		{name: "nil node", node: nil, want: false},
		{name: "empty projection", node: rcNode(planpb.Node_PROJECT, nil), want: false},
		{name: "single-input node references input 0", node: rcNode(planpb.Node_PROJECT, nil, rcLit(), rcCol(0, 3)), want: true},
		{name: "single-input node with binding tag ref", node: rcNode(planpb.Node_PROJECT, nil, rcCol(0, 0), rcCol(1, 0)), want: false},
		{name: "join references both inputs", node: rcJoin(planpb.Node_INNER, nil, rcCol(0, 0), rcCol(1, 2)), want: true},
		{name: "join with binding tag ref", node: rcJoin(planpb.Node_INNER, nil, rcCol(2, 0)), want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, nodeProjectListIsLocallyRemapped(test.node))
		})
	}
}

func TestResultColumnBindingTagLookup(t *testing.T) {
	query := &planpb.Query{Nodes: []*planpb.Node{
		rcScan(rcTableDef(), []int32{10}),                                               // 0
		rcScan(rcTableDef(), []int32{20}),                                               // 1
		{NodeType: planpb.Node_PROJECT, BindingTags: []int32{30}, Children: []int32{0}}, // 2
		nil, // 3
		rcNode(planpb.Node_FILTER, []int32{3, 99, -1}), // 4: only invalid children
	}}

	t.Run("node has binding tag", func(t *testing.T) {
		require.False(t, resultColumnNodeHasBindingTag(nil, 0, 10, map[int32]bool{}))
		require.False(t, resultColumnNodeHasBindingTag(query, -1, 10, map[int32]bool{}))
		require.False(t, resultColumnNodeHasBindingTag(query, 99, 10, map[int32]bool{}))
		require.False(t, resultColumnNodeHasBindingTag(query, 3, 10, map[int32]bool{}))
		require.False(t, resultColumnNodeHasBindingTag(query, 2, 30, map[int32]bool{2: true}))
		require.True(t, resultColumnNodeHasBindingTag(query, 2, 30, map[int32]bool{}))
		require.True(t, resultColumnNodeHasBindingTag(query, 2, 10, map[int32]bool{}))
		require.False(t, resultColumnNodeHasBindingTag(query, 2, 20, map[int32]bool{}))
		require.False(t, resultColumnNodeHasBindingTag(query, 4, 10, map[int32]bool{}))
	})

	t.Run("join child by binding", func(t *testing.T) {
		join := rcJoin(planpb.Node_INNER, []int32{2, 1})
		require.Equal(t, -1, resultColumnJoinChildByBinding(nil, join, &planpb.ColRef{RelPos: 20}))
		require.Equal(t, -1, resultColumnJoinChildByBinding(query, nil, &planpb.ColRef{RelPos: 20}))
		require.Equal(t, -1, resultColumnJoinChildByBinding(query, join, nil))
		require.Equal(t, -1, resultColumnJoinChildByBinding(query, rcJoin(planpb.Node_INNER, nil), &planpb.ColRef{RelPos: 20}))
		require.Equal(t, 1, resultColumnJoinChildByBinding(query, join, &planpb.ColRef{RelPos: 20}))
		require.Equal(t, 0, resultColumnJoinChildByBinding(query, join, &planpb.ColRef{RelPos: 10}))
		require.Equal(t, -1, resultColumnJoinChildByBinding(query, join, &planpb.ColRef{RelPos: 40}))
		// Tag 10 is visible below both children: no single owner.
		ambiguous := rcJoin(planpb.Node_INNER, []int32{0, 2})
		require.Equal(t, -1, resultColumnJoinChildByBinding(query, ambiguous, &planpb.ColRef{RelPos: 10}))
	})
}

func TestJoinRefUsesLocalChildPos(t *testing.T) {
	query := &planpb.Query{Nodes: []*planpb.Node{
		rcScan(rcTableDef(), nil, rcCol(0, 0), rcCol(0, 1)), // 0: locally remapped
		rcScan(rcTableDef(), nil, rcCol(7, 0)),              // 1: binding-tag refs, no tags
		rcScan(rcTableDef(), []int32{1}, rcCol(7, 0)),       // 2: binding-tag refs, owns tag 1
		rcScan(rcTableDef(), nil),                           // 3: no projection
		nil,                                                 // 4
	}}
	tests := []struct {
		name     string
		query    *planpb.Query
		children []int32
		ref      *planpb.ColRef
		want     bool
	}{
		{name: "nil query", query: nil, children: []int32{0, 1}, ref: &planpb.ColRef{}, want: false},
		{name: "nil ref", query: query, children: []int32{0, 1}, ref: nil, want: false},
		{name: "negative relpos", query: query, children: []int32{0, 1}, ref: &planpb.ColRef{RelPos: -1}, want: false},
		{name: "relpos beyond children", query: query, children: []int32{0, 1}, ref: &planpb.ColRef{RelPos: 2}, want: false},
		{name: "child id out of range", query: query, children: []int32{99, 1}, ref: &planpb.ColRef{RelPos: 0}, want: false},
		{name: "nil child node", query: query, children: []int32{4, 1}, ref: &planpb.ColRef{RelPos: 0}, want: false},
		{name: "locally remapped child", query: query, children: []int32{0, 1}, ref: &planpb.ColRef{RelPos: 0, ColPos: 1}, want: true},
		{name: "unremapped child without binding owner", query: query, children: []int32{0, 1}, ref: &planpb.ColRef{RelPos: 1, ColPos: 0}, want: true},
		{name: "unremapped child whose relpos is a binding tag", query: query, children: []int32{0, 2}, ref: &planpb.ColRef{RelPos: 1, ColPos: 0}, want: false},
		{name: "child without projection", query: query, children: []int32{0, 3}, ref: &planpb.ColRef{RelPos: 1, ColPos: 0}, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			join := rcJoin(planpb.Node_INNER, test.children)
			require.Equal(t, test.want, joinRefUsesLocalChildPos(test.query, join, test.ref))
		})
	}
	require.False(t, joinRefUsesLocalChildPos(query, nil, &planpb.ColRef{}))
}

func TestResultColumnSourceAfterJoinClearsNotNullOnNullExtendedSide(t *testing.T) {
	extended := resultColumnSource{primary: true, autoIncr: true, nullExtended: true}
	tests := []struct {
		name     string
		node     *planpb.Node
		childIdx int
		want     resultColumnSource
	}{
		{name: "inner join", node: rcJoin(planpb.Node_INNER, nil), childIdx: 1, want: rcPKSource},
		{name: "left join right child", node: rcJoin(planpb.Node_LEFT, nil), childIdx: 1, want: extended},
		{name: "left join left child", node: rcJoin(planpb.Node_LEFT, nil), childIdx: 0, want: rcPKSource},
		{name: "right join left child", node: rcJoin(planpb.Node_RIGHT, nil), childIdx: 0, want: extended},
		{name: "right join right child", node: rcJoin(planpb.Node_RIGHT, nil), childIdx: 1, want: rcPKSource},
		{name: "full outer join left child", node: rcJoin(planpb.Node_OUTER, nil), childIdx: 0, want: extended},
		{name: "full outer join right child", node: rcJoin(planpb.Node_OUTER, nil), childIdx: 1, want: extended},
		{name: "single join right child", node: rcJoin(planpb.Node_SINGLE, nil), childIdx: 1, want: extended},
		{name: "right single join left child",
			node: &planpb.Node{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_SINGLE, IsRightJoin: true}, childIdx: 0, want: extended},
		{name: "right single join right child",
			node: &planpb.Node{NodeType: planpb.Node_JOIN, JoinType: planpb.Node_SINGLE, IsRightJoin: true}, childIdx: 1, want: rcPKSource},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := rcPKSource
			got := resultColumnSourceAfterJoin(&source, test.node, test.childIdx)
			rcRequireSource(t, &test.want, got)
			require.Equal(t, rcPKSource, source, "the child's source must not be mutated")
		})
	}
	require.Nil(t, resultColumnSourceAfterJoin(nil, rcJoin(planpb.Node_LEFT, nil), 1))
}

// TestFindResultColumnSourceFromNodeExprTraversal uses synthetic plan graphs:
// several guards (nil nodes, out-of-range ids, revisits, ambiguous children)
// cannot be produced by the planner and are totality/defensive contracts that
// must yield "no source" rather than panic or attach another column's flags.
func TestFindResultColumnSourceFromNodeExprTraversal(t *testing.T) {
	// Node 0 scans t with its projection reordered: local slot 0 is "plain"
	// and slot 1 is "id", so local-slot and identity resolution disagree.
	query := &planpb.Query{Nodes: []*planpb.Node{
		rcScan(rcTableDef(), nil, rcCol(5, 2), rcCol(5, 0)), // 0
		rcScan(rcTableDef(), nil, rcCol(5, 0)),              // 1: same source as 0
		rcScan(rcPlainTableDef(), nil, rcCol(5, 0)),         // 2: different source
		rcScan(rcTableDef(), nil, rcCol(6, 0)),              // 3: no match for (5,0)
		nil,                                                 // 4
		rcNode(planpb.Node_AGG, []int32{0}, rcCol(0, 0)),    // 5
		rcNode(planpb.Node_PROJECT, nil, rcCol(0, 0)),       // 6: no children
		rcJoin(planpb.Node_INNER, []int32{0, 3}),            // 7
		rcNode(planpb.Node_PROJECT, []int32{0}),             // 8
		rcNode(planpb.Node_PROJECT, []int32{0, 1, 3}),       // 9
		rcNode(planpb.Node_PROJECT, []int32{0, 2}),          // 10
	}}
	tests := []struct {
		name    string
		query   *planpb.Query
		nodeID  int32
		expr    *planpb.Expr
		visited map[int32]bool
		want    *resultColumnSource
	}{
		{name: "nil query", query: nil, nodeID: 0, expr: rcCol(5, 0)},
		{name: "nil expression", query: query, nodeID: 0, expr: nil},
		{name: "non-column expression", query: query, nodeID: 0, expr: rcLit()},
		{name: "negative node id", query: query, nodeID: -1, expr: rcCol(5, 0)},
		{name: "node id out of range", query: query, nodeID: 99, expr: rcCol(5, 0)},
		{name: "visited node", query: query, nodeID: 0, expr: rcCol(5, 0), visited: map[int32]bool{0: true}},
		{name: "nil node", query: query, nodeID: 4, expr: rcCol(5, 0)},
		{name: "source node uses column position", query: query, nodeID: 0, expr: rcCol(5, 1), want: &rcUKSource},
		{name: "negative relpos above a source", query: query, nodeID: 8, expr: rcCol(-1, 0)},
		{name: "join delegates to child selection", query: query, nodeID: 7, expr: rcCol(0, 1), want: &rcPKSource},
		{name: "computing node hides source", query: query, nodeID: 5, expr: rcCol(0, 0)},
		{name: "transparent node without children", query: query, nodeID: 6, expr: rcCol(0, 0)},
		{name: "single child relpos 0 uses local slot", query: query, nodeID: 8, expr: rcCol(0, 0), want: &rcPlainSource},
		{name: "single child binding ref uses identity", query: query, nodeID: 8, expr: rcCol(5, 0), want: &rcPKSource},
		{name: "children agreeing on one source", query: query, nodeID: 9, expr: rcCol(5, 0), want: &rcPKSource},
		{name: "children disagreeing on the source", query: query, nodeID: 10, expr: rcCol(5, 0)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			visited := test.visited
			if visited == nil {
				visited = map[int32]bool{}
			}
			rcRequireSource(t, test.want, findResultColumnSourceFromNodeExpr(test.query, test.nodeID, test.expr, visited))
		})
	}
}

// TestFindResultColumnSourceFromOutputSlotTraversal covers the child-output
// lookup. Nodes without a ProjectList forward their child's slots, which is
// the shape of plans before column remapping; the nil/out-of-range guards are
// defensive contracts.
func TestFindResultColumnSourceFromOutputSlotTraversal(t *testing.T) {
	query := &planpb.Query{Nodes: []*planpb.Node{
		rcScan(rcTableDef(), nil, rcCol(5, 2), rcCol(5, 0)), // 0
		rcScan(rcTableDef(), []int32{1}),                    // 1: no projection, tag 1
		rcScan(rcPlainTableDef(), nil),                      // 2: no projection, other table
		nil,                                                 // 3
		rcNode(planpb.Node_FILTER, []int32{1}),              // 4
		rcNode(planpb.Node_AGG, []int32{1}),                 // 5
		rcNode(planpb.Node_FILTER, nil),                     // 6
		rcJoin(planpb.Node_LEFT, []int32{2, 1}),             // 7
		rcNode(planpb.Node_MATERIAL, []int32{1, 4}),         // 8: both reach t
		rcNode(planpb.Node_MATERIAL, []int32{1, 2}),         // 9: t vs t2
		rcNode(planpb.Node_MATERIAL, []int32{1, 3}),         // 10: one child has no node
	}}
	tests := []struct {
		name        string
		query       *planpb.Query
		nodeID      int32
		ref         *planpb.ColRef
		preferLocal bool
		visited     map[int32]bool
		want        *resultColumnSource
	}{
		{name: "nil query", query: nil, nodeID: 0, ref: &planpb.ColRef{}},
		{name: "nil ref", query: query, nodeID: 0, ref: nil},
		{name: "negative node id", query: query, nodeID: -1, ref: &planpb.ColRef{}},
		{name: "node id out of range", query: query, nodeID: 99, ref: &planpb.ColRef{}},
		{name: "visited node", query: query, nodeID: 1, ref: &planpb.ColRef{}, visited: map[int32]bool{1: true}},
		{name: "nil node", query: query, nodeID: 3, ref: &planpb.ColRef{}},
		{name: "local slot below range", query: query, nodeID: 0, ref: &planpb.ColRef{ColPos: -1}, preferLocal: true},
		{name: "local slot past range", query: query, nodeID: 0, ref: &planpb.ColRef{ColPos: 2}, preferLocal: true},
		{name: "local slot in range", query: query, nodeID: 0, ref: &planpb.ColRef{ColPos: 1}, preferLocal: true, want: &rcPKSource},
		{name: "identity lookup", query: query, nodeID: 0, ref: &planpb.ColRef{RelPos: 5, ColPos: 2}, want: &rcPlainSource},
		{name: "identity lookup miss", query: query, nodeID: 0, ref: &planpb.ColRef{RelPos: 5, ColPos: 1}},
		{name: "unprojected source node", query: query, nodeID: 1, ref: &planpb.ColRef{RelPos: 5, ColPos: 1}, want: &rcUKSource},
		{name: "unprojected node with negative relpos", query: query, nodeID: 4, ref: &planpb.ColRef{RelPos: -1, ColPos: 0}},
		{name: "unprojected join", query: query, nodeID: 7, ref: &planpb.ColRef{RelPos: 1, ColPos: 0},
			want: &resultColumnSource{primary: true, autoIncr: true, nullExtended: true}},
		{name: "unprojected computing node", query: query, nodeID: 5, ref: &planpb.ColRef{RelPos: 5, ColPos: 0}},
		{name: "unprojected transparent node without children", query: query, nodeID: 6, ref: &planpb.ColRef{RelPos: 5, ColPos: 0}},
		{name: "unprojected single child", query: query, nodeID: 4, ref: &planpb.ColRef{RelPos: 5, ColPos: 0}, want: &rcPKSource},
		{name: "unprojected children agreeing", query: query, nodeID: 8, ref: &planpb.ColRef{RelPos: 5, ColPos: 0}, want: &rcPKSource},
		{name: "unprojected children disagreeing", query: query, nodeID: 9, ref: &planpb.ColRef{RelPos: 5, ColPos: 0}},
		{name: "unprojected children skip missing source", query: query, nodeID: 10, ref: &planpb.ColRef{RelPos: 5, ColPos: 0}, want: &rcPKSource},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			visited := test.visited
			if visited == nil {
				visited = map[int32]bool{}
			}
			rcRequireSource(t, test.want,
				findResultColumnSourceFromOutputSlot(test.query, test.nodeID, test.ref, test.preferLocal, visited))
		})
	}
}

// TestFindResultColumnSourceFromJoinExprChildSelection covers the three ways
// a JOIN reference is attributed to a child (local child position, binding
// tag, unique identity fallback) and that an ambiguous fallback claims nothing.
func TestFindResultColumnSourceFromJoinExprChildSelection(t *testing.T) {
	query := &planpb.Query{Nodes: []*planpb.Node{
		rcScan(rcTableDef(), nil, rcCol(0, 0)),       // 0: locally remapped
		rcScan(rcPlainTableDef(), nil, rcCol(0, 0)),  // 1: locally remapped
		rcScan(rcPlainTableDef(), []int32{10}),       // 2: tag 10
		rcScan(rcTableDef(), []int32{20}),            // 3: tag 20
		rcScan(rcPlainTableDef(), nil, rcCol(10, 0)), // 4
		rcScan(rcTableDef(), nil, rcCol(20, 0)),      // 5
		rcScan(rcTableDef(), nil, rcCol(20, 0)),      // 6
	}}
	extended := resultColumnSource{primary: true, autoIncr: true, nullExtended: true}
	tests := []struct {
		name  string
		query *planpb.Query
		join  *planpb.Node
		ref   *planpb.ColRef
		want  *resultColumnSource
	}{
		{name: "nil query", query: nil, join: rcJoin(planpb.Node_INNER, []int32{0, 1}), ref: &planpb.ColRef{}},
		{name: "nil node", query: query, join: nil, ref: &planpb.ColRef{}},
		{name: "nil ref", query: query, join: rcJoin(planpb.Node_INNER, []int32{0, 1}), ref: nil},
		{name: "no children", query: query, join: rcJoin(planpb.Node_INNER, nil), ref: &planpb.ColRef{}},
		{name: "local child position", query: query, join: rcJoin(planpb.Node_INNER, []int32{1, 0}),
			ref: &planpb.ColRef{RelPos: 1, ColPos: 0}, want: &rcPKSource},
		{name: "local child position on null-extended side", query: query, join: rcJoin(planpb.Node_RIGHT, []int32{0, 1}),
			ref: &planpb.ColRef{RelPos: 0, ColPos: 0}, want: &extended},
		{name: "binding tag child", query: query, join: rcJoin(planpb.Node_INNER, []int32{2, 3}),
			ref: &planpb.ColRef{RelPos: 20, ColPos: 0}, want: &rcPKSource},
		{name: "binding tag child on null-extended side", query: query, join: rcJoin(planpb.Node_OUTER, []int32{2, 3}),
			ref: &planpb.ColRef{RelPos: 20, ColPos: 0}, want: &extended},
		{name: "unique identity fallback", query: query, join: rcJoin(planpb.Node_LEFT, []int32{4, 5}),
			ref: &planpb.ColRef{RelPos: 20, ColPos: 0}, want: &extended},
		{name: "ambiguous identity fallback", query: query, join: rcJoin(planpb.Node_INNER, []int32{5, 6}),
			ref: &planpb.ColRef{RelPos: 20, ColPos: 0}},
		{name: "no child produces the column", query: query, join: rcJoin(planpb.Node_INNER, []int32{4, 5}),
			ref: &planpb.ColRef{RelPos: 30, ColPos: 0}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rcRequireSource(t, test.want,
				findResultColumnSourceFromJoinExpr(test.query, test.join, test.ref, map[int32]bool{}))
		})
	}
}

// TestGetResultColumnsFromPlanDdlQueryOmitsSourceFlags covers result columns
// of DDL plans that carry a query. CREATE TABLE ... AS SELECT is the planner
// witness: when prepared, its DDL carries the SELECT, yet it returns no
// result set. Other DDL
// types with a query (no 4.2 builder emits one: SHOW statements are planned
// as SELECT queries) are a defensive contract: their columns are reported
// without source key/nullability flags, while the same query planned as a
// SELECT reports them.
func TestGetResultColumnsFromPlanDdlQueryOmitsSourceFlags(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctx := mock.CurrentContext()
	stmt, err := mysql.ParseOne(ctx.GetContext(), "create table rc_ctas as select n_nationkey from nation", 1)
	require.NoError(t, err)
	ctas, err := BuildPlan(ctx, stmt, true)
	require.NoError(t, err)
	require.Equal(t, planpb.DataDefinition_CREATE_TABLE, ctas.GetDdl().GetDdlType())
	require.NotNil(t, ctas.GetDdl().GetQuery())
	require.Nil(t, GetResultColumnsFromPlan(ctas))

	query := &planpb.Query{
		StmtType: planpb.Query_SELECT,
		Steps:    []int32{1},
		Nodes: []*planpb.Node{
			rcScan(rcTableDef(), nil, rcCol(0, 0)),
			rcNode(planpb.Node_PROJECT, []int32{0}, rcCol(0, 0)),
		},
		Headings: []string{"id"},
	}
	got := GetResultColumnsFromPlan(&planpb.Plan{Plan: &planpb.Plan_Ddl{Ddl: &planpb.DataDefinition{
		DdlType: planpb.DataDefinition_SHOW_COLUMNS,
		Query:   query,
	}}})
	require.Len(t, got, 1)
	require.Equal(t, "id", got[0].Name)
	require.False(t, got[0].Primary)
	require.False(t, got[0].NotNull)
	// The projection's own (nullable) type is reported unchanged.
	require.False(t, got[0].Typ.NotNullable)
	require.False(t, got[0].Typ.AutoIncr)

	got = GetResultColumnsFromPlan(&planpb.Plan{Plan: &planpb.Plan_Query{Query: query}})
	require.Len(t, got, 1)
	require.True(t, got[0].Primary)
	require.True(t, got[0].NotNull)
	require.True(t, got[0].Typ.NotNullable)
	require.True(t, got[0].Typ.AutoIncr)

	require.Nil(t, GetResultColumnsFromPlan(&planpb.Plan{Plan: &planpb.Plan_Ddl{Ddl: &planpb.DataDefinition{
		DdlType: planpb.DataDefinition_SHOW_COLUMNS,
	}}}))
	require.Nil(t, GetResultColumnsFromPlan(&planpb.Plan{Plan: &planpb.Plan_Query{Query: &planpb.Query{
		StmtType: planpb.Query_SELECT,
	}}}))
}

// TestGetResultColumnsFromPlanSQLSourceTracing is the planner witness for the
// tracer: a column keeps its source flags through derived tables, CTEs and
// ENUM display wrappers; the null-extended side of an outer join loses
// NOT NULL; computed outputs (set operations, aggregates, expressions) claim
// no key flags.
func TestGetResultColumnsFromPlanSQLSourceTracing(t *testing.T) {
	type flags struct{ primary, unique, notNull, typNotNullable bool }
	tests := []struct {
		name  string
		sql   string
		setup func(*MockOptimizer)
		want  flags
	}{
		{name: "derived table", sql: "select k from (select n_nationkey as k from nation) s",
			want: flags{primary: true, notNull: true, typNotNullable: true}},
		{name: "common table expression", sql: "with c as (select n_nationkey from nation) select n_nationkey from c",
			want: flags{primary: true, notNull: true, typNotNullable: true}},
		{name: "right join null-extends left side",
			sql:  "select n.n_nationkey from nation n right join region r on n.n_regionkey = r.r_regionkey",
			want: flags{primary: true}},
		{name: "right join keeps preserved side",
			sql:  "select r.r_regionkey from nation n right join region r on n.n_regionkey = r.r_regionkey",
			want: flags{primary: true, notNull: true, typNotNullable: true}},
		{name: "union all output", sql: "select n_nationkey from nation union all select r_regionkey from region",
			want: flags{typNotNullable: true}},
		{name: "aggregate output", sql: "select max(n_nationkey) from nation"},
		{name: "enum display wrapper keeps unique index flag", sql: "select n_name from nation",
			setup: rcMakeNationNameUniqueEnum, want: flags{unique: true, notNull: true, typNotNullable: true}},
		{name: "expression over enum column claims no key", sql: "select concat(n_name, 'x') from nation",
			setup: rcMakeNationNameUniqueEnum},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			if test.setup != nil {
				test.setup(mock)
			}
			logicalPlan, err := runOneStmt(mock, t, test.sql)
			require.NoError(t, err)
			columns := GetResultColumnsFromPlan(logicalPlan)
			require.Len(t, columns, 1)
			got := flags{
				primary:        columns[0].Primary,
				unique:         columns[0].Unique,
				notNull:        columns[0].NotNull,
				typNotNullable: columns[0].Typ.NotNullable,
			}
			require.Equal(t, test.want, got)
		})
	}
}

// rcMakeNationNameUniqueEnum turns nation.n_name into an ENUM column backed by
// a single-part unique index, so a plain read is bound as the ENUM display
// wrapper over the stored ordinal.
func rcMakeNationNameUniqueEnum(mock *MockOptimizer) {
	table := mock.ctxt.tables["nation"]
	table.Cols[1].Typ = planpb.Type{Id: int32(types.T_enum), Enumvalues: "alpha,beta"}
	table.Indexes = append(table.Indexes, &planpb.IndexDef{IndexName: "uk_name", Parts: []string{"n_name"}, Unique: true})
}
