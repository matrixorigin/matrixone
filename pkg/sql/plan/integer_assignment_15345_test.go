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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestIntegerAssignment15345Literal(t *testing.T) {
	proc := testutil.NewProcess(t)
	typ := types.T_uint8.ToType()
	n := tree.NewNumVal(int64(300), "300", false, tree.P_int64)
	for _, tc := range []struct {
		mode   string
		ignore bool
		name   string
	}{
		{"STRICT_TRANS_TABLES", true, "cast_ignore"},
		{"", false, "cast_assign"},
		{"STRICT_ALL_TABLES", false, ""},
	} {
		proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return tc.mode, nil })
		expr, err := MakeInsertValueConstExpr(proc, n, &typ, tc.ignore)
		if tc.name == "" {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, tc.name, expr.GetF().GetFunc().GetObjName())
	}
}

func TestIntegerAssignment15345ValuesModeSnapshot(t *testing.T) {
	mock := NewMockOptimizer(false)
	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
	proc := mock.CurrentContext().GetProcess()
	lookups := 0
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
		if name == "sql_mode" {
			lookups++
			return "", nil
		}
		return nil, nil
	})
	typ := types.T_uint8.ToType()
	table := &TableDef{Name: "integer_target", Cols: []*ColDef{{Name: "v", Typ: makePlan2Type(&typ)}}, Name2ColIndex: map[string]int32{"v": 0}}
	values := &tree.ValuesClause{}
	for i := 0; i < 64; i++ {
		values.Rows = append(values.Rows, tree.Exprs{tree.NewNumVal(int64(300), "300", false, tree.P_int64)})
	}
	root, err := builder.buildValueScan(false, false, NewBindContext(builder, nil), table, values, []string{"v"})
	require.NoError(t, err)
	require.Equal(t, 1, lookups)
	data := builder.qry.Nodes[builder.qry.Nodes[root].Children[0]].RowsetData.Cols[0].Data
	require.Len(t, data, 64)
	for _, cell := range data {
		require.Equal(t, "cast_assign", cell.Expr.GetF().GetFunc().GetObjName())
	}
}

func TestIntegerAssignment15345ValuesRowPrepared(t *testing.T) {
	mock := NewMockOptimizer(false)
	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), true, true)
	builder.isInsertIgnore = true
	ctx := NewBindContext(builder, nil)
	typ := types.T_uint64.ToType()
	ctx.numericProjectionTypes = []Type{makePlan2Type(&typ)}
	values := &tree.ValuesClause{Rows: []tree.Exprs{{tree.NewParamExpr(0)}}}
	node, _, err := builder.bindValues(ctx, values)
	require.NoError(t, err)
	expr := builder.qry.Nodes[node].RowsetData.Cols[0].Data[0].Expr
	require.NotNil(t, expr.GetP())
	require.Equal(t, int32(types.T_text), expr.Typ.Id)
}

func TestIntegerAssignment15345GeneratedCastCompatibility(t *testing.T) {
	mock := NewMockOptimizer(false)
	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
	target := Type{Id: int32(types.T_uint8)}
	source := &Expr{Typ: Type{Id: int32(types.T_int64)}}
	stored, err := forceCastExprWithName(builder.GetContext(), source, target, "cast")
	require.NoError(t, err)
	require.Equal(t, "cast_assign", builder.applyGeneratedColumnAssignmentCast(stored, false).GetF().GetFunc().GetObjName())
	require.Equal(t, "cast_ignore", builder.applyGeneratedColumnAssignmentCast(stored, true).GetF().GetFunc().GetObjName())
	stored.GetF().SyntaxExplicitCast = true
	require.Same(t, stored, builder.applyGeneratedColumnAssignmentCast(stored, true))
}

func TestIntegerAssignment15345DistinctPredicateBoundary(t *testing.T) {
	b := NewQueryBuilder(planpb.Query_INSERT, NewMockCompilerContext(true), false, false)
	scan, project := b.genNewBindTag(), b.genNewBindTag()
	num := Type{Id: int32(types.T_int64)}
	str := Type{Id: int32(types.T_varchar), Width: 32}
	bind := func(name string, args ...*Expr) *Expr {
		t.Helper()
		expr, err := BindFuncExprImplByPlanExpr(b.GetContext(), name, args)
		require.NoError(t, err)
		return expr
	}
	key := GetColExpr(str, project, 0)
	marker := GetColExpr(num, project, 1)
	distinct := &Node{NodeType: planpb.Node_DISTINCT, Children: []int32{1}, AggList: []*Expr{bind("min", DeepCopyExpr(marker))}}
	b.qry.Nodes = []*Node{
		{NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{scan}},
		{NodeType: planpb.Node_PROJECT, BindingTags: []int32{project}, Children: []int32{0},
			ProjectList: []*Expr{GetColExpr(str, scan, 0), GetColExpr(num, scan, 1)}},
		distinct,
	}
	cast, err := appendExplicitCastBeforeExpr(b.GetContext(), DeepCopyExpr(key), num)
	require.NoError(t, err)
	keep := []*Expr{
		bind("isnotnull", bind("nextval", MakePlan2StringConstExprWithType("s"))),
		bind(">", bind("rand"), makePlan2Float64ConstExprWithType(0.5)),
		bind("isnotnull", bind("uuid")),
		bind(">", cast, makePlan2Int64ConstExprWithType(0)),
		bind(">", marker, makePlan2Int64ConstExprWithType(1)),
	}
	pure := bind("isnotnull", key)
	root, remaining := b.pushdownFilters(2, append([]*Expr{pure}, keep...), false)
	require.EqualValues(t, 2, root)
	require.Equal(t, keep, remaining)
	require.Equal(t, project, marker.GetCol().RelPos)
	require.Empty(t, distinct.FilterList)
	require.Equal(t, []int32{1}, distinct.Children)
	require.Len(t, b.qry.Nodes[0].FilterList, 1)
	require.Equal(t, scan, b.qry.Nodes[0].FilterList[0].GetF().Args[0].GetCol().RelPos)

	// A key predicate blocked by the input projection must also survive.
	b.qry.Nodes[1].Limit = makePlan2Int64ConstExprWithType(1)
	blocked := bind("isnotnull", GetColExpr(str, project, 0))
	_, remaining = b.pushdownFilters(2, []*Expr{blocked}, true)
	require.Equal(t, []*Expr{blocked}, remaining)
	require.Equal(t, []int32{1}, distinct.Children)
	b.qry.Nodes[1].Limit = nil

	// The same boundary can survive without any payload over a VALUES input.
	distinct.AggList = nil
	b.qry.Nodes[0] = &Node{NodeType: planpb.Node_VALUE_SCAN}
	_, remaining = b.pushdownFilters(2, keep[:3], true)
	require.Equal(t, keep[:3], remaining)
	require.Equal(t, []int32{1}, distinct.Children)
}

func TestIntegerAssignment15345TinyIntOnePlan(t *testing.T) {
	target := Type{Id: int32(types.T_int8), Width: 1, Scale: -1}
	source := makePlan2Int64ConstExprWithType(300)
	strict, err := forceAssignmentCastExpr(t.Context(), source, target)
	require.NoError(t, err)
	require.Equal(t, "cast_assign", strict.GetF().GetFunc().GetObjName())

	proc := testutil.NewProcess(t)
	defer proc.Free()
	ignore, err := forceAssignmentCastExprWithProcess(t.Context(), source, target, true, proc)
	require.NoError(t, err)
	require.Equal(t, "cast_ignore", ignore.GetF().GetFunc().GetObjName())
}

func TestIntegerAssignment15345ValuesExplicitCastContext(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"SELECT (123.45::int), CAST(123.45 AS DECIMAL(10,2)), (123.45), "+
			"(123.45::int)::int, (-123.45)::int, (+123.45)::int, ((-123.45)::int)::int, "+
			"CAST(300 AS BIGINT), CAST(300 AS SIGNED), CAST(300 AS UNSIGNED), 300, "+
			"(123.45::bigint)::int, CAST(CAST(123.45 AS DECIMAL(10,2)) AS INT), (123.45+0)::int, (~123)::int", 1)
	require.NoError(t, err)
	defer stmt.Free()
	exprs := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs
	for _, legacy := range []bool{false, true} {
		mock := NewMockOptimizer(false)
		builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
		builder.isInsertIgnore = true
		typ := types.T_int32.ToType()
		table := &TableDef{Name: "integer_target", Cols: []*ColDef{{Name: "v", Typ: makePlan2Type(&typ)}}, Name2ColIndex: map[string]int32{"v": 0}}
		values := &tree.ValuesClause{}
		for _, expr := range exprs[:7] {
			values.Rows = append(values.Rows, tree.Exprs{expr.Expr})
		}
		for _, expr := range exprs[7:] {
			require.False(t, valuesUseLegacyIntegerCast(t.Context(), expr.Expr, table.Cols[0].Typ), tree.String(expr.Expr, dialect.MYSQL))
		}
		require.False(t, valuesUseLegacyIntegerCast(t.Context(), exprs[8].Expr, Type{Id: int32(types.T_int64)}))
		require.False(t, valuesUseLegacyIntegerCast(t.Context(), exprs[9].Expr, Type{Id: int32(types.T_uint64)}))
		ctx := NewBindContext(builder, nil)
		var root int32
		if legacy {
			info := &dmlSelectInfo{}
			require.NoError(t, buildValueScan(false, info, builder, ctx, table, values, []string{"v"}, map[string]int{"v": 0}))
			root = info.rootId
		} else {
			root, err = builder.buildValueScan(false, false, ctx, table, values, []string{"v"})
			require.NoError(t, err)
		}
		data := builder.qry.Nodes[builder.qry.Nodes[root].Children[0]].RowsetData.Cols[0].Data
		require.Len(t, data, 7)
		cast := data[0].Expr.GetF()
		require.Equal(t, "cast", cast.GetFunc().GetObjName())
		inner := cast.Args[0].GetF()
		require.Equal(t, "cast", inner.GetFunc().GetObjName())
		require.Equal(t, "123.45", inner.Args[0].GetLit().GetSval())
		for _, cell := range data[1:3] {
			assignment := cell.Expr.GetF()
			require.Equal(t, "cast_ignore", assignment.GetFunc().GetObjName())
			require.True(t, types.T(assignment.Args[0].Typ.Id).IsDecimal())
		}
		for i, cell := range data[3:] {
			ast := exprs[i+3].Expr
			t.Run(tree.String(ast, dialect.MYSQL), func(t *testing.T) {
				// The target-typed binder preserves legacy lexical conversion.
				binder := NewDefaultBinder(builder.GetContext(), builder, nil, table.Cols[0].Typ, nil)
				want, err := binder.BindExpr(ast, 0, true)
				require.NoError(t, err)
				want, err = builder.forceAssignmentCastExpr(want, table.Cols[0].Typ, true)
				require.NoError(t, err)
				require.Equal(t, want, cell.Expr)
			})
		}
	}
}

func TestIntegerAssignment15345CR1ExplicitSourceParam(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"SELECT ?, CAST(? AS CHAR(1)), CAST(? AS CHAR(2)), CAST(? AS VARCHAR(2)), CAST(? AS BINARY(2))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	builder := NewQueryBuilder(planpb.Query_INSERT, NewMockCompilerContext(true), true, false)
	ctx := NewBindContext(builder, nil)
	binder := NewProjectionBinder(builder, ctx, nil)
	exprs := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs
	param, err := binder.BindExpr(exprs[0].Expr, 0, true)
	require.NoError(t, err)
	require.NotNil(t, sourceAssignmentParam(param))
	implicit, err := appendCastBeforeExpr(builder.GetContext(), param, Type{Id: int32(types.T_varchar), Width: 32})
	require.NoError(t, err)
	require.NotNil(t, sourceAssignmentParam(implicit))
	for _, expr := range exprs[1:] {
		t.Run(tree.String(expr.Expr, dialect.MYSQL), func(t *testing.T) {
			bound, err := binder.BindExpr(expr.Expr, 0, true)
			require.NoError(t, err)
			require.Nil(t, sourceAssignmentParam(bound))
		})
	}
}

func TestIntegerAssignment15345CR1DestinationColumnPlan(t *testing.T) {
	mock := NewMockOptimizer(false)
	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
	builder.isInsertIgnore = true
	typ := makeSimplePlan2Type(types.T_int8)
	table := &TableDef{
		Name:          "integer_target",
		Cols:          []*ColDef{{Name: "col_a", Typ: typ}, {Name: "col_b", Typ: typ}},
		Name2ColIndex: map[string]int32{"col_a": 0, "col_b": 1},
	}
	values := &tree.ValuesClause{Rows: []tree.Exprs{{
		tree.NewNumVal(int64(300), "300", false, tree.P_int64),
		tree.NewNumVal(int64(300), "300", false, tree.P_int64),
	}}}
	root, err := builder.buildValueScan(false, false, NewBindContext(builder, nil), table, values, []string{"col_a", "col_b"})
	require.NoError(t, err)
	rowset := builder.qry.Nodes[builder.qry.Nodes[root].Children[0]].RowsetData
	for i, column := range table.Cols {
		cast := rowset.Cols[i].Data[0].Expr.GetF()
		require.Equal(t, "cast_ignore", cast.GetFunc().GetObjName())
		require.Len(t, cast.Args, 3)
		require.Equal(t, column.Name, cast.Args[2].GetLit().GetSval())
	}
}

func TestIntegerAssignment15345CR2ExplicitSourceParam(t *testing.T) {
	for _, cast := range []string{"FLOAT", "DOUBLE", "INT", "BOOL", "DATE"} {
		t.Run(cast, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "SELECT CAST(? AS "+cast+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			builder := NewQueryBuilder(planpb.Query_INSERT, NewMockCompilerContext(true), true, false)
			binder := NewProjectionBinder(builder, NewBindContext(builder, nil), nil)
			expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			bound, err := binder.BindExpr(expr, 0, true)
			require.NoError(t, err)
			outer, err := appendCastBeforeExpr(builder.GetContext(), bound, Type{Id: int32(types.T_varchar), Width: 32})
			require.NoError(t, err)
			require.Nil(t, sourceAssignmentParam(outer))
			_, overload := function.DecodeOverloadID(bound.GetF().Func.Obj)
			require.Zero(t, overload)
			require.True(t, bound.GetF().SyntaxExplicitCast)
			// The AST uses a one-based parameter offset prior to prepare normalization.
			rule := NewResetParamRefRule(builder.GetContext(), []*Expr{nil, makePlan2StringConstExprWithType("1")})
			rebound, err := rule.ApplyExpr(bound)
			require.NoError(t, err)
			_, overload = function.DecodeOverloadID(rebound.GetF().Func.Obj)
			require.Zero(t, overload)
			require.True(t, rebound.GetF().SyntaxExplicitCast)
		})
	}
}

func TestIntegerAssignment15345GeneratedExplicitBinding(t *testing.T) {
	for _, storage := range []string{"STORED", "VIRTUAL"} {
		for _, tc := range []struct {
			source, target, expression string
			marker                     bool
		}{
			{"INT", "BIGINT UNSIGNED", "CAST(x AS UNSIGNED)", false},
			{"BIGINT", "BIGINT UNSIGNED", "CONVERT(x, UNSIGNED)", false},
			{"BIGINT UNSIGNED", "BIGINT", "CAST(x AS SIGNED)", false},
			{"BIGINT UNSIGNED", "BIGINT", "CONVERT(x, SIGNED)", false},
			{"DOUBLE", "BIGINT UNSIGNED", "CAST(x AS UNSIGNED)", false},
			{"DECIMAL(20,2)", "BIGINT", "CAST(x AS SIGNED)", false},
			{"VARCHAR(24)", "BIGINT UNSIGNED", "CAST(x AS UNSIGNED)", true},
			{"CHAR(24)", "BIGINT", "CAST(x AS SIGNED)", true},
		} {
			t.Run(storage+"/"+tc.source+"/"+tc.expression, func(t *testing.T) {
				mock := NewMockOptimizer(false)
				ddl, err := buildSingleStmt(mock, t, "CREATE TABLE generated_cast (x "+tc.source+", g "+tc.target+" AS ("+tc.expression+") "+storage+")")
				require.NoError(t, err)
				col := FindColumn(ddl.GetDdl().GetCreateTable().TableDef.Cols, "g")
				expr := col.GeneratedCol.Expr
				require.Equal(t, function.EncodeOverloadID(function.CAST, 1), expr.GetF().GetFunc().GetObj())
				require.Equal(t, tc.marker, expr.GetF().GetSyntaxExplicitCast())
				builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
				for _, ignore := range []bool{false, true} {
					require.Same(t, expr, builder.applyGeneratedColumnAssignmentCast(expr, ignore, col.Name))
				}
			})
		}
	}
}

func TestIntegerAssignment15345GeneratedImplicitBinding(t *testing.T) {
	mock := NewMockOptimizer(false)
	ddl, err := buildSingleStmt(mock, t, "CREATE TABLE generated_cast (x INT, g TINYINT UNSIGNED AS (x+1) STORED, s VARCHAR(3) AS (CAST(x AS CHAR(8))) STORED)")
	require.NoError(t, err)
	cols := ddl.GetDdl().GetCreateTable().TableDef.Cols
	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
	for _, tc := range []struct {
		column string
		id     int32
	}{
		{"g", function.CAST},
		{"s", function.CAST_STRICT},
	} {
		t.Run(tc.column, func(t *testing.T) {
			col := FindColumn(cols, tc.column)
			expr := col.GeneratedCol.Expr
			require.Equal(t, function.EncodeOverloadID(tc.id, 0), expr.GetF().GetFunc().GetObj())
			require.False(t, expr.GetF().GetSyntaxExplicitCast())
			require.Equal(t, "cast_assign", builder.applyGeneratedColumnAssignmentCast(expr, false, col.Name).GetF().GetFunc().GetObjName())
			require.Equal(t, "cast_ignore", builder.applyGeneratedColumnAssignmentCast(expr, true, col.Name).GetF().GetFunc().GetObjName())
		})
	}
}

func TestIntegerAssignment15345GeneratedArchiveBinding(t *testing.T) {
	for _, storage := range []string{"STORED", "VIRTUAL"} {
		for _, tc := range []struct {
			name, target, castType string
			assignment             bool
		}{
			{"c4a-unsigned", "INT UNSIGNED", "UNSIGNED INTEGER", true},
			{"c4a-signed", "INT", "SIGNED INTEGER", true},
			{"c4b-unsigned", "BIGINT UNSIGNED", "UNSIGNED INT", false},
			{"c4b-signed", "BIGINT", "SIGNED INT", false},
			{"c4b-int-narrow", "INT UNSIGNED", "UNSIGNED INT", true},
			{"c4b-int-narrow-signed", "INT", "SIGNED INT", true},
			{"c4b-narrow", "TINYINT UNSIGNED", "UNSIGNED INT", true},
			{"c4b-narrow-signed", "TINYINT", "SIGNED INT", true},
			{"unsigned-control", "TINYINT UNSIGNED", "UNSIGNED", true},
		} {
			for _, expression := range []string{"CAST(x AS " + tc.castType + ")", "CONVERT(x, " + tc.castType + ")"} {
				t.Run(storage+"/"+tc.name+"/"+expression, func(t *testing.T) {
					checkGeneratedArchiveAssignment(t, storage, tc.target, expression, tc.assignment)
				})
			}
		}
		for _, tc := range []struct {
			name, target, expression string
			assignment               bool
		}{
			{"c4c", "TINYINT UNSIGNED", "IF(s REGEXP '^x', x, 0)", true},
			{"decimal-control", "TINYINT UNSIGNED", "CAST(x AS DECIMAL(20,0))", true},
			{"c4c-explicit", "BIGINT UNSIGNED", "CAST(IF(s REGEXP '^x', x, 0) AS UNSIGNED INT)", false},
			{"nested-matching", "BIGINT UNSIGNED", "CAST(CAST(x AS SIGNED) AS UNSIGNED INT)", false},
			{"nested-narrow", "INT UNSIGNED", "CAST(CAST(x AS SIGNED) AS UNSIGNED INT)", true},
			{"width-control", "INT UNSIGNED", "CAST(x AS INT UNSIGNED)", false},
			{"nested-width-control", "INT UNSIGNED", "CAST(CAST(x AS UNSIGNED INT) AS INT UNSIGNED)", false},
		} {
			t.Run(storage+"/"+tc.name, func(t *testing.T) {
				checkGeneratedArchiveAssignment(t, storage, tc.target, tc.expression, tc.assignment)
			})
		}
	}
}

func checkGeneratedArchiveAssignment(t *testing.T, storage, target, expression string, assignment bool) {
	t.Helper()
	mock := NewMockOptimizer(false)
	ddl, err := buildSingleStmt(mock, t, "CREATE TABLE generated_archive (id INT PRIMARY KEY, x BIGINT, s VARCHAR(8), g "+target+" AS ("+expression+") "+storage+")")
	require.NoError(t, err)
	col := FindColumn(ddl.GetDdl().GetCreateTable().TableDef.Cols, "g")
	archived := DeepCopyGeneratedCol(col.GeneratedCol)
	require.Equal(t, function.EncodeOverloadID(function.CAST, 0), archived.Expr.GetF().GetFunc().GetObj())
	require.False(t, archived.Expr.GetF().GetSyntaxExplicitCast())
	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
	for _, ignore := range []bool{false, true} {
		got := builder.generatedColumnAssignmentExpr(col, ignore)
		if assignment {
			name := "cast_assign"
			if ignore {
				name = "cast_ignore"
			}
			require.Equal(t, name, got.GetF().GetFunc().GetObjName())
			require.Equal(t, archived.Expr.GetF().Args[0], got.GetF().Args[0])
			require.Equal(t, "g", got.GetF().Args[2].GetLit().GetSval())
		} else {
			require.Equal(t, archived.Expr, got)
		}
		require.Equal(t, archived, col.GeneratedCol)
	}
}
