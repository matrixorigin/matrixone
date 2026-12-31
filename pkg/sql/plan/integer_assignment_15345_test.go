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
	"os"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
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
			{"c4c-alias-narrow", "INT UNSIGNED", "CAST(IF(s REGEXP '^x', x, 0) AS UNSIGNED INTEGER)", true},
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
	table := ddl.GetDdl().GetCreateTable().TableDef
	col := FindColumn(table.Cols, "g")
	archived := DeepCopyGeneratedCol(col.GeneratedCol)
	require.Equal(t, function.EncodeOverloadID(function.CAST, 0), archived.Expr.GetF().GetFunc().GetObj())
	require.False(t, archived.Expr.GetF().GetSyntaxExplicitCast())
	for _, ignore := range []bool{false, true} {
		got := generatedArchiveInsertProjection(t, mock, table, col, ignore)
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

func TestIntegerAssignment15345GeneratedComposedBinding(t *testing.T) {
	for _, storage := range []string{"STORED", "VIRTUAL"} {
		for _, tc := range []struct {
			name, target, castType string
			innerOverload          int32
			assignment             bool
		}{
			{"c5a", "TINYINT UNSIGNED", "INT", 0, true},
			{"c5a-alias", "INT UNSIGNED", "UNSIGNED INTEGER", 1, true},
			{"c5a-explicit", "INT", "INT", 0, false},
			{"same-type-integer", "TINYINT UNSIGNED", "INT", 0, true},
		} {
			t.Run(storage+"/"+tc.name, func(t *testing.T) {
				mock := NewMockOptimizer(false)
				source, expression := "e ENUM('1','300','4294967296')", "CAST(CAST(e AS JSON) AS "+tc.castType+")"
				if tc.name == "same-type-integer" {
					source, expression = "e INT", "CAST(e AS INT)"
				}
				ddl, err := buildSingleStmt(mock, t, "CREATE TABLE composed (id INT PRIMARY KEY, "+source+", g "+tc.target+" AS ("+expression+") "+storage+")")
				require.NoError(t, err)
				table := ddl.GetDdl().GetCreateTable().TableDef
				col := FindColumn(table.Cols, "g")
				archived := DeepCopyGeneratedCol(col.GeneratedCol)
				require.Equal(t, function.EncodeOverloadID(function.CAST, 0), archived.Expr.GetF().GetFunc().GetObj())
				inner := archived.Expr
				if tc.assignment {
					inner = inner.GetF().Args[0]
				}
				require.Equal(t, function.EncodeOverloadID(function.CAST, tc.innerOverload), inner.GetF().GetFunc().GetObj())
				if tc.name == "same-type-integer" {
					require.NotNil(t, inner.GetF().Args[0].GetCol())
				} else {
					quoted := inner.GetF().Args[0].GetF()
					require.Equal(t, "json_quote", quoted.GetFunc().GetObjName())
					require.Equal(t, moEnumCastIndexToValueFun, quoted.Args[0].GetF().GetFunc().GetObjName())
				}
				for _, ignore := range []bool{false, true} {
					got := generatedArchiveInsertProjection(t, mock, table, col, ignore)
					if tc.assignment {
						name := "cast_assign"
						if ignore {
							name = "cast_ignore"
						}
						require.Equal(t, name, got.GetF().GetFunc().GetObjName())
						require.Equal(t, inner, got.GetF().Args[0])
						require.Equal(t, "g", got.GetF().Args[2].GetLit().GetSval())
					} else {
						require.Equal(t, archived.Expr, got)
					}
					require.Equal(t, archived, col.GeneratedCol)
				}
			})
		}
	}
}

func TestIntegerAssignment15345GeneratedReservedArchiveBinding(t *testing.T) {
	// Exact mo_columns.attr_generated bytes from v4.2.9 (6c05e42f9f),
	// captured for both storage modes and both reserved-identifier expressions.
	data, err := os.ReadFile("testdata/integer_assignment_15345_v429.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 106)
	for _, storage := range []string{"STORED", "VIRTUAL"} {
		for _, tc := range []struct{ name, expression, archive string }{
			{"c5b", "`order`", "order"},
			{"c5b-plus", "`order` + 1", "(order + 1)"},
			{"select", "`select`", "select"},
			{"two-keywords", "`order` + `select`", "(order + select)"},
			{"literal", "ifnull(`NULL`, NULL)", "ifnull(NULL, null)"},
			{"reserved-alias", "CAST(`order` AS UNSIGNED INTEGER)", ""},
		} {
			t.Run(storage+"/"+tc.name, func(t *testing.T) {
				mock := NewMockOptimizer(false)
				columns := "`order` BIGINT, `select` BIGINT, `NULL` BIGINT"
				var fixture []byte
				switch tc.name {
				case "c5b":
					fixture = fixtures[strings.ToLower(storage)+"_order"]
				case "c5b-plus":
					fixture = fixtures[strings.ToLower(storage)+"_plus"]
				}
				if strings.HasPrefix(tc.name, "c5b") {
					require.NotEmpty(t, fixture)
					columns = "`order` BIGINT"
				}
				target := "TINYINT UNSIGNED"
				if tc.name == "reserved-alias" {
					target = "INT UNSIGNED"
				}
				ddl, err := buildSingleStmt(mock, t, "CREATE TABLE reserved_archive (id INT PRIMARY KEY, "+columns+", g "+target+" AS ("+tc.expression+") "+storage+")")
				require.NoError(t, err)
				table := ddl.GetDdl().GetCreateTable().TableDef
				col := FindColumn(table.Cols, "g")
				// v4.2.9 buildGeneratedExpr used WithSingleQuoteString alone,
				// so quoted identifiers were written without their delimiters.
				stmt, spec, err := parseGeneratedColumnOrigin(t.Context(), col.GeneratedCol.OriginString, col.GeneratedCol.IsStored)
				require.NoError(t, err)
				defer stmt.Free()
				ast := extractGeneratedAttr(spec).Expr
				fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithSingleQuoteString())
				fmtCtx.PrintExpr(ast, ast, false)
				origin := tc.archive
				if tc.name == "reserved-alias" {
					origin = fmtCtx.String()
					require.Contains(t, origin, "cast(order as ")
					require.NotContains(t, origin, "`")
				} else {
					require.Equal(t, origin, fmtCtx.String())
				}
				if fixture != nil {
					var released planpb.GeneratedCol
					require.NoError(t, released.Unmarshal(fixture))
					require.Equal(t, tc.archive, released.OriginString)
					require.Equal(t, storage == "STORED", released.IsStored)
					require.True(t, generatedOriginExprEqual(t.Context(), released.Expr, col.GeneratedCol.Expr))
					col.GeneratedCol = &released
				} else {
					col.GeneratedCol.OriginString = origin
				}
				archived := DeepCopyGeneratedCol(col.GeneratedCol)
				require.Equal(t, function.EncodeOverloadID(function.CAST, 0), archived.Expr.GetF().GetFunc().GetObj())
				_, verified := generatedColumnOrigin(t.Context(), col, table.Cols)
				if tc.name != "reserved-alias" {
					require.True(t, verified)
				} else {
					// The integer alias lost its original width in the archive;
					// replay cannot necessarily reconstruct the same bound cast.
					require.Equal(t, function.EncodeOverloadID(function.CAST, 1), archived.Expr.GetF().Args[0].GetF().GetFunc().GetObj())
				}
				for _, ignore := range []bool{false, true} {
					name := "cast_assign"
					if ignore {
						name = "cast_ignore"
					}
					assignment := generatedArchiveInsertProjection(t, mock, table, col, ignore)
					require.Equal(t, name, assignment.GetF().GetFunc().GetObjName())
					require.Equal(t, archived.Expr.GetF().Args[0], assignment.GetF().Args[0])
					require.Equal(t, "g", assignment.GetF().Args[2].GetLit().GetSval())
					require.Equal(t, archived, col.GeneratedCol)
				}
			})
		}
	}
}

func TestIntegerAssignment15345GeneratedReleaseProvenance(t *testing.T) {
	data, err := os.ReadFile("testdata/integer_assignment_15345_v429.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	for _, storage := range []string{"STORED", "VIRTUAL"} {
		for _, tc := range []struct {
			name, source, target, expression, archive string
			assignment                                bool
			width                                     int32
		}{
			{"c6a", "x BIGINT", "TINYINT(1)", "CAST(x AS TINYINT(1))", "cast(x as tinyint(1))", false, 8},
			{"c6a_assign", "x BIGINT", "TINYINT(1)", "x", "x", true, 8},
			{"c6b", "`order total` BIGINT", "TINYINT UNSIGNED", "`order total`", "order total", true, 8},
			{"c6b_plus", "`order total` BIGINT", "TINYINT UNSIGNED", "`order total` + 1", "(order total + 1)", true, 8},
			{"c6b_cast", "`order total` BIGINT", "BIGINT UNSIGNED", "CAST(`order total` AS UNSIGNED INT)", "cast(order total as int unsigned)", false, 64},
			{"c6b_literal", "`order total` BIGINT", "TINYINT UNSIGNED", "IF('order total' = 'order total', `order total`, 0)", "IF('order total' = 'order total', order total, 0)", true, 8},
			{"c6b_punct", "`order-total` BIGINT", "TINYINT UNSIGNED", "`order-total` + 1", "(order-total + 1)", true, 8},
			{"c6b_tick", "`order``total` BIGINT", "TINYINT UNSIGNED", "`order``total` + 1", "(order`total + 1)", true, 8},
			{"c8_hash", "`# total` BIGINT", "TINYINT UNSIGNED", "`# total`", "# total", true, 8},
			{"c8_hash_plus", "`# total` BIGINT", "TINYINT UNSIGNED", "`# total` + 1", "(# total + 1)", true, 8},
			{"c8_hash_cast", "`# total` BIGINT", "TINYINT UNSIGNED", "CAST(`# total` AS TINYINT UNSIGNED)", "cast(# total as tinyint unsigned)", false, 8},
			{"c8_hash_alias", "`# total` BIGINT", "BIGINT UNSIGNED", "CAST(`# total` AS UNSIGNED INTEGER)", "cast(# total as integer unsigned)", false, 64},
			{"c8_dash", "`-- total` BIGINT", "TINYINT UNSIGNED", "`-- total`", "-- total", true, 8},
			{"c8_block", "`/* total */` BIGINT", "TINYINT UNSIGNED", "`/* total */`", "/* total */", true, 8},
			{"c8_openblock", "`/* total` BIGINT", "TINYINT UNSIGNED", "`/* total`", "/* total", true, 8},
			{"c8_slash", "`// total` BIGINT", "TINYINT UNSIGNED", "`// total`", "// total", true, 8},
			{"c8_quote", "`'total` BIGINT", "TINYINT UNSIGNED", "`'total`", "'total", true, 8},
			{"c8_double_open", "`\"total` BIGINT", "TINYINT UNSIGNED", "`\"total`", "\"total", true, 8},
			{"c8_tick_open", "```total` BIGINT", "TINYINT UNSIGNED", "```total`", "`total", true, 8},
			{"c8_pair", "`'a` BIGINT", "TINYINT UNSIGNED", "`'a` + `'a`", "('a + 'a)", true, 8},
			{"c8_double_pair", "`\"a` BIGINT", "TINYINT UNSIGNED", "`\"a` + `\"a`", "(\"a + \"a)", true, 8},
			{"c8_tick_pair", "```a` BIGINT", "TINYINT UNSIGNED", "```a` + ```a`", "(`a + `a)", true, 8},
			{"c8_prefix", "`'a' b` BIGINT", "TINYINT UNSIGNED", "`'a' b`", "'a' b", true, 8},
			{"c8_double_prefix", "`\"a\" b` BIGINT", "TINYINT UNSIGNED", "`\"a\" b`", "\"a\" b", true, 8},
			{"c8_tick_prefix", "```a`` b` BIGINT", "TINYINT UNSIGNED", "```a`` b`", "`a` b", true, 8},
			{"c8_hex_prefix", "`0x10 b` BIGINT", "TINYINT UNSIGNED", "`0x10 b`", "0x10 b", true, 8},
			{"c8_bit_prefix", "`b'1' b` BIGINT", "TINYINT UNSIGNED", "`b'1' b`", "b'1' b", true, 8},
			{"c8_leading", "` order` BIGINT", "TINYINT UNSIGNED", "` order`", " order", true, 8},
			{"c8_leading_plain", "` total` BIGINT", "TINYINT UNSIGNED", "` total`", " total", true, 8},
			{"c8_castname", "`cast(x as tinyint unsigned)` BIGINT", "TINYINT UNSIGNED", "`cast(x as tinyint unsigned)`", "cast(x as tinyint unsigned)", true, 8},
			{"c8_castname_explicit", "`cast(x as tinyint unsigned)` BIGINT", "TINYINT UNSIGNED", "CAST(`cast(x as tinyint unsigned)` AS TINYINT UNSIGNED)", "cast(cast(x as tinyint unsigned) as tinyint unsigned)", false, 8},
			{"c8_executable", "`/*!50000 total */` BIGINT", "TINYINT UNSIGNED", "`/*!50000 total */`", "/*!50000 total */", true, 8},
			{"c8_paren", "`# total` BIGINT", "TINYINT UNSIGNED", "((`# total`))", "((# total))", true, 8},
			{"c8_unary", "`# total` BIGINT", "TINYINT UNSIGNED", "-`# total`", "(-# total)", true, 8},
			{"c8_coalesce", "`# total` BIGINT", "TINYINT UNSIGNED", "COALESCE(`# total`,1)", "COALESCE(# total, 1)", true, 8},
			{"c8_mixed", "`# total` BIGINT", "TINYINT UNSIGNED", "IF(`# total` > 0, '# total', `# total`)", "IF(# total > 0, '# total', # total)", true, 8},
			{"c8_literal", "`# total` BIGINT", "TINYINT UNSIGNED", "CAST('# total' AS TINYINT UNSIGNED)", "cast('# total' as tinyint unsigned)", false, 8},
			{"c8_castname_paren", "`cast(x as tinyint unsigned)` BIGINT", "TINYINT UNSIGNED", "((`cast(x as tinyint unsigned)`))", "((cast(x as tinyint unsigned)))", true, 8},
			{"c8_pair_alias", "`'a` BIGINT", "BIGINT UNSIGNED", "CAST(`'a` + `'a` AS UNSIGNED INT)", "cast('a + 'a as int unsigned)", false, 64},
			{"c9_gap", "`/*!50000 */` BIGINT", "TINYINT UNSIGNED", "1 + `/*!50000 */`", "(1 + /*!50000 */)", true, 8},
			{"c9_gap_cast", "`/*!50000 */` BIGINT", "TINYINT UNSIGNED", "CAST(1 + `/*!50000 */` AS TINYINT UNSIGNED)", "cast(1 + /*!50000 */ as tinyint unsigned)", false, 8},
			{"c9_gap_bare_cast", "`/*!50000 */` BIGINT", "TINYINT UNSIGNED", "CAST(`/*!50000 */` AS TINYINT UNSIGNED)", "cast(/*!50000 */ as tinyint unsigned)", false, 8},
			{"c9_gap_bare", "`/*!50000 */` BIGINT", "TINYINT UNSIGNED", "`/*!50000 */`", "/*!50000 */", true, 8},
			{"c9_gap_ws", "` /*!50000 */` BIGINT", "TINYINT UNSIGNED", "1 + ` /*!50000 */`", "(1 +  /*!50000 */)", true, 8},
			{"c9_gap_pair", "`/*!50000` BIGINT, `*/` BIGINT", "TINYINT UNSIGNED", "`/*!50000` + `*/`", "(/*!50000 + */)", true, 8},
			{"c9_castgap", "`cast(x` BIGINT, `y as tinyint unsigned)` BIGINT", "TINYINT UNSIGNED", "`cast(x` + `y as tinyint unsigned)`", "(cast(x + y as tinyint unsigned))", true, 8},
			{"c9_castgap_real", "`cast(x` BIGINT, `y as tinyint unsigned)` BIGINT, x BIGINT, y BIGINT", "TINYINT UNSIGNED", "`cast(x` + `y as tinyint unsigned)`", "(cast(x + y as tinyint unsigned))", true, 8},
			{"c9_inv", "`x as tinyint unsigned) + cast(y` BIGINT", "TINYINT UNSIGNED", "CAST(`x as tinyint unsigned) + cast(y` AS TINYINT UNSIGNED)", "cast(x as tinyint unsigned) + cast(y as tinyint unsigned)", false, 8},
			{"c9_alias_gap", "`cast(x` BIGINT, `y as unsigned integer)` BIGINT", "BIGINT UNSIGNED", "`cast(x` + `y as unsigned integer)`", "(cast(x + y as unsigned integer))", true, 64},
			{"c9_alias_inv", "`x as int unsigned) + cast(y` BIGINT", "BIGINT UNSIGNED", "CAST(`x as int unsigned) + cast(y` AS UNSIGNED INTEGER)", "cast(x as int unsigned) + cast(y as integer unsigned)", false, 64},
			{"c9_ab", "`a-b` BIGINT, a BIGINT, b BIGINT", "TINYINT UNSIGNED", "`a-b`", "a-b", true, 8},
		} {
			t.Run(storage+"/"+tc.name, func(t *testing.T) {
				mock := NewMockOptimizer(false)
				ddl, err := buildSingleStmt(mock, t, "CREATE TABLE released_archive (id INT PRIMARY KEY, "+tc.source+", g "+tc.target+" AS ("+tc.expression+") "+storage+")")
				require.NoError(t, err)
				table := ddl.GetDdl().GetCreateTable().TableDef
				col := FindColumn(table.Cols, "g")
				if strings.HasPrefix(tc.name, "c9_") {
					t.Run("fresh", func(t *testing.T) {
						got := generatedArchiveInsertProjection(t, mock, table, col, true)
						if tc.assignment {
							require.Equal(t, "cast_ignore", got.GetF().GetFunc().GetObjName())
						} else {
							require.Equal(t, col.GeneratedCol.Expr, got)
						}
					})
				}
				var released planpb.GeneratedCol
				fixture := fixtures[strings.ToLower(storage)+"_"+tc.name]
				require.NotEmpty(t, fixture)
				require.NoError(t, released.Unmarshal(fixture))
				require.Equal(t, tc.archive, released.OriginString)
				require.Equal(t, storage == "STORED", released.IsStored)
				require.Equal(t, tc.width, released.Expr.Typ.Width)
				overload := int32(0)
				if tc.name == "c8_hash_alias" || tc.name == "c9_alias_inv" {
					overload = 1
				}
				require.Equal(t, function.EncodeOverloadID(function.CAST, overload), released.Expr.GetF().GetFunc().GetObj())
				require.False(t, released.Expr.GetF().GetSyntaxExplicitCast())
				col.Typ.Width = tc.width
				col.GeneratedCol = &released
				archived := DeepCopyGeneratedCol(col.GeneratedCol)
				switch tc.name {
				case "c8_pair", "c8_double_pair", "c8_tick_pair", "c8_hash_plus", "c8_hash_cast", "c8_hash_alias", "c8_pair_alias":
					t.Run("recovery", func(t *testing.T) {
						candidate, _ := generatedColumnOriginCandidate(t.Context(), col, table.Cols, false)
						stmt, _, err := parseGeneratedColumnOrigin(t.Context(), candidate, released.IsStored)
						require.NoError(t, err)
						stmt.Free()
						require.Contains(t, candidate, tc.source[:strings.LastIndexByte(tc.source, ' ')])
					})
				}
				for _, ignore := range []bool{false, true} {
					name := "cast_assign"
					if ignore {
						name = "cast_ignore"
					}
					t.Run(name, func(t *testing.T) {
						got := generatedArchiveInsertProjection(t, mock, table, col, ignore)
						if tc.assignment {
							require.Equal(t, name, got.GetF().GetFunc().GetObjName())
							require.Equal(t, archived.Expr.GetF().Args[0], got.GetF().Args[0])
							require.Equal(t, "g", got.GetF().Args[2].GetLit().GetSval())
						} else {
							require.Equal(t, archived.Expr, got)
						}
						require.Equal(t, archived, col.GeneratedCol)
					})
				}
			})
		}
		t.Run(storage+"/fresh", func(t *testing.T) {
			checkGeneratedArchiveAssignment(t, storage, "TINYINT(1)", "CAST(x AS TINYINT(1))", false)
		})
		t.Run(storage+"/nested_width", func(t *testing.T) {
			checkGeneratedArchiveAssignment(t, storage, "TINYINT(4)", "CAST(x AS TINYINT(1))", true)
		})
	}
}

func TestIntegerAssignment15345GeneratedCastTypeSpellings(t *testing.T) {
	for _, spelling := range []string{
		"TINYINT(1)", "TINYINT(4)", "SMALLINT(5)", "MEDIUMINT(8)", "INT(11)", "INTEGER(11)", "BIGINT(20)",
		"TINYINT(1) UNSIGNED", "SMALLINT(5) UNSIGNED", "MEDIUMINT(8) UNSIGNED", "INT(11) UNSIGNED", "INTEGER(11) UNSIGNED", "BIGINT(20) UNSIGNED",
		"INT1", "INT2", "INT3", "INT4", "INT8", "SIGNED", "UNSIGNED", "SIGNED INT", "UNSIGNED INT", "SIGNED INTEGER", "UNSIGNED INTEGER", "BOOL", "BOOLEAN", "BIT(4)",
	} {
		t.Run(spelling, func(t *testing.T) {
			stmt, spec, err := parseGeneratedColumnOrigin(t.Context(), "CAST(x AS "+spelling+")", true)
			require.NoError(t, err)
			defer stmt.Free()
			cast := unwrapParenExpr(extractGeneratedAttr(spec).Expr).(*tree.CastExpr)
			target, err := getTypeFromAst(t.Context(), cast.Type)
			require.NoError(t, err)
			var overload int32
			if useExplicitCastOverload(t.Context(), cast.Type) {
				overload = 1
			}
			require.True(t, matchesGeneratedCastType(t.Context(), cast.Type, target, overload))
			if types.T(target.Id).IsInteger() {
				target.Width++
				require.True(t, matchesGeneratedCastType(t.Context(), cast.Type, target, overload))
				require.False(t, matchesGeneratedCastType(t.Context(), cast.Type, target, 1-overload))
			} else {
				target.Width++
				require.False(t, matchesGeneratedCastType(t.Context(), cast.Type, target, overload))
			}
		})
	}
}

func TestIntegerAssignment15345GeneratedArchiveNameRecovery(t *testing.T) {
	names := map[string]string{"order": "order", "order total": "order total", "order total due": "order total due", "order-total": "order-total", "order`total": "order`total"}
	for _, tc := range []struct{ origin, want string }{
		{"order total", "`order total`"},
		{"(order total + 1)", "(`order total` + 1)"},
		{"cast(order total as int unsigned)", "cast(`order total` as int unsigned)"},
		{"order total due + order total", "`order total due` + `order total`"},
		{"order-total + order`total", "`order-total` + `order``total`"},
		{"if('order total' = 'order total', order total, 0)", "if('order total' = 'order total', `order total`, 0)"},
		{"`order total` + `order``total`", "`order total` + `order``total`"},
		{"border_total + order_total", "border_total + order_total"},
		{"cast(x as int unsigned)", "cast(x as int unsigned)"},
	} {
		t.Run(tc.origin, func(t *testing.T) {
			got, _ := quoteGeneratedKeywordTokens(tc.origin, names)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestIntegerAssignment15345GeneratedLexicalRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, origin, want string
	}{
		{"# total", "# total + 1", "`# total` + 1"},
		{"# total", "x # total", "x # total"},
		{"# total", "cast(x as tinyint unsigned) # total", "cast(x as tinyint unsigned) # total"},
		{"# total", "/* note */ x", "/* note */ x"},
		{"# total", "IF(# total > 0, '# total', # total)", "IF(`# total` > 0, '# total', `# total`)"},
		{"# total", "CAST('# total' AS TINYINT UNSIGNED)", "CAST('# total' AS TINYINT UNSIGNED)"},
		{"-- total", "-- total + 1", "`-- total` + 1"},
		{"/* total */", "/* total */ + 1", "`/* total */` + 1"},
		{"/* total */", "x /* total */", "x /* total */"},
		{"/* total", "/* total + 1", "`/* total` + 1"},
		{"// total", "// total + 1", "`// total` + 1"},
		{"'total", "'total + 1", "`'total` + 1"},
		{"'a' b", "'a' b + 1", "`'a' b` + 1"},
		{"'a'", "'a' + 1", "'a' + 1"},
		{"`a` b", "`a` b + 1", "```a`` b` + 1"},
		{"0x10 b", "0x10 b + 1", "`0x10 b` + 1"},
		{"0x10", "0x10 + 1", "0x10 + 1"},
		{"b'1' b", "b'1' b + 1", "`b'1' b` + 1"},
		{"b'1'", "b'1' + 1", "b'1' + 1"},
		{" order", "( order + 1)", "(` order` + 1)"},
		{" total", "(  total + 1)", "( ` total` + 1)"},
		{" total", "(total + 1)", "(total + 1)"},
		{"/*!50000 total */", "/*!50000 total */ + 'a'", "`/*!50000 total */` + 'a'"},
		{"/*!50000 total", "/*!50000 total + 1", "`/*!50000 total` + 1"},
		{"/*!50000 */", "(1 + /*!50000 */)", "(1 + `/*!50000 */`)"},
		{"/*!50000 */", "1 + /*!50000 */", "1 + `/*!50000 */`"},
		{"/*!50000 */", "/*!50000 */", "`/*!50000 */`"},
		{" /*!50000 */", "(1 +  /*!50000 */)", "(1 + ` /*!50000 */`)"},
		{"/*!50000 */", "1 + /*!50000 2 */", "1 + /*!50000 2 */"},
		{"/*!50000 */", "x /*!50000 */", "x /*!50000 */"},
		{"/*!50000 */", "cast(x as tinyint unsigned) /*!50000 */", "cast(x as tinyint unsigned) /*!50000 */"},
		{"/*!50000 */", "/* note */ x", "/* note */ x"},
		{"/*!50000 */", "(1 + /*!50000 */x)", "(1 + /*!50000 */x)"},
		{"# total", "x <= # total", "x <= `# total`"},
		{"# total", "x <=> # total", "x <=> `# total`"},
		{"# total", "x IS NOT # total", "x IS NOT `# total`"},
		{"# total", "x COLLATE # total", "x COLLATE # total"},
		{"# total", "x::# total", "x::# total"},
		{"# total", "cast(x as # total)", "cast(x as # total)"},
		{"# total", "'x' # total", "'x' # total"},
		{"# total", "1 # total", "1 # total"},
		{"# total", "NULL # total", "NULL # total"},
	} {
		t.Run(tc.origin, func(t *testing.T) {
			got, _ := quoteGeneratedKeywordTokens(tc.origin, map[string]string{tc.name: tc.name})
			require.Equal(t, tc.want, got)
		})
	}
}

func TestIntegerAssignment15345GeneratedLexicalReplay(t *testing.T) {
	for _, tc := range []struct {
		column, expression, origin, want string
		verified                         bool
	}{
		{"'a", "`'a` + `'a`", "('a + 'a)", "(`'a` + `'a`)", true},
		{"\"a", "`\"a` + `\"a`", "(\"a + \"a)", "(`\"a` + `\"a`)", true},
		{"`a", "```a` + ```a`", "(`a + `a)", "(```a` + ```a`)", true},
		{"'a", "`'a` + `'a`", "('a + 'a +)", "('a + 'a +)", false},
		{" order", "` order` + 1", "( order + 1)", "(` order` + 1)", true},
		{"# total", "`# total` + 1", "(# total + 1)", "(`# total` + 1)", true},
		{"/* note */", "`/* note */` + x", "/* note */ `/* note */` + x", "/* note */ `/* note */` + x", true},
		{"# total", "`# total` + x", "`# total` + x # total\n", "`# total` + x # total\n", true},
		{"a-b", "`a-b`", "a-b", "a-b", false},
	} {
		t.Run(tc.origin, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			ident := "`" + strings.ReplaceAll(tc.column, "`", "``") + "`"
			ddl, err := buildSingleStmt(mock, t, "CREATE TABLE replay_archive (id INT PRIMARY KEY, x BIGINT, "+ident+" BIGINT, g BIGINT AS ("+tc.expression+") STORED)")
			require.NoError(t, err)
			table := ddl.GetDdl().GetCreateTable().TableDef
			col := FindColumn(table.Cols, "g")
			col.GeneratedCol.OriginString = tc.origin
			origin, verified := generatedColumnOrigin(t.Context(), col, table.Cols)
			require.Equal(t, tc.verified, verified)
			require.Equal(t, tc.want, origin)
		})
	}
}

// These archived spellings exercise the parser fallback independently of
// release catalog fixtures. In particular, already valid comment syntax must
// be retained even when a referenced column has the spelling of the comment.
func TestIntegerAssignment15345GeneratedProvenanceRecovery(t *testing.T) {
	for _, tc := range []struct {
		column, expression, origin string
		assignment                 bool
	}{
		{"/*!50000 */", "`/*!50000 */` + 1", "`/*!50000 */` + 1 /*!50000 */", true},
		{"/*!50000 */", "`/*!50000 */` + 2", "`/*!50000 */` + /*!50000 2 */", true},
		{"/*!50000 */", "CAST(`/*!50000 */` AS TINYINT UNSIGNED)", "cast(`/*!50000 */` as tinyint unsigned) /*!50000 */", false},
		{"/* note */", "`/* note */` + 1", "/* note */ `/* note */` + 1", true},
		{"'a'", "`'a'` + 1", "('a' + 1)", true},
		{"x", "x", "x +", false},
		{"order total", "`order total`", "order total +", false},
	} {
		t.Run(tc.origin, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			ddl, err := buildSingleStmt(mock, t, "CREATE TABLE origin_archive (id INT PRIMARY KEY, `"+tc.column+"` BIGINT, g TINYINT UNSIGNED AS ("+tc.expression+") STORED)")
			require.NoError(t, err)
			table := ddl.GetDdl().GetCreateTable().TableDef
			col := FindColumn(table.Cols, "g")
			col.GeneratedCol.OriginString = tc.origin
			require.Equal(t, tc.assignment, isGeneratedIntegerAssignmentCast(t.Context(), col, table.Cols))
		})
	}
	t.Run("invalid archived column ordinal", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		ddl, err := buildSingleStmt(mock, t, "CREATE TABLE origin_archive (id INT PRIMARY KEY, x BIGINT, g TINYINT UNSIGNED AS (CAST(x AS TINYINT UNSIGNED)) STORED)")
		require.NoError(t, err)
		table := ddl.GetDdl().GetCreateTable().TableDef
		col := FindColumn(table.Cols, "g")
		ref := col.GeneratedCol.Expr.GetF().Args[0].GetCol()
		require.NotNil(t, ref)
		ref.ColPos = int32(len(table.Cols))
		origin, verified := generatedColumnOrigin(t.Context(), col, table.Cols)
		require.False(t, verified)
		require.Equal(t, col.GeneratedCol.OriginString, origin)
		require.False(t, isGeneratedIntegerAssignmentCast(t.Context(), col, table.Cols))
	})
}

// Use the INSERT projection builder with identity inputs, preserving the
// archived ColRefs and types so the generated operand can be compared exactly.
func generatedArchiveInsertProjection(t *testing.T, mock *MockOptimizer, table *TableDef, col *ColDef, ignore bool) *Expr {
	t.Helper()
	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
	builder.isInsertIgnore = ignore
	ctx := NewBindContext(builder, nil)
	inputs := make(map[string]*Expr)
	for i, base := range table.Cols {
		if base.GeneratedCol == nil && base.Name != catalog.Row_ID {
			inputs[base.Name] = GetColExpr(base.Typ, 0, int32(i))
		}
	}
	require.NoError(t, visitGeneratedColumnRefs(col.GeneratedCol.Expr, func(ref *planpb.ColRef, expr *Expr) error {
		inputs[table.Cols[ref.ColPos].Name] = DeepCopyExpr(expr)
		return nil
	}))
	root := builder.appendNode(&planpb.Node{NodeType: planpb.Node_VALUE_SCAN}, ctx)
	root, positions, _, err := builder.appendNodesForInsertStmt(ctx, root, table, &ObjectRef{ObjName: table.Name}, inputs)
	require.NoError(t, err)
	project := builder.qry.Nodes[builder.qry.Nodes[root].Children[0]]
	return project.ProjectList[positions[table.Name+"."+col.Name]]
}
