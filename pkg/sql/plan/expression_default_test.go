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
	"context"
	"encoding/hex"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestExpressionDefaultNullIfStringSource(t *testing.T) {
	// IF/CASE/COALESCE follow MySQL collation aggregation: a binary literal arm
	// (COERCIBLE) loses to a text column (IMPLICIT), so the result is text;
	// binary columns, casts and explicit COLLATE binary keep it binary.
	for _, tc := range []struct {
		name, sourceType, expression, input, wantHex string
		nullInput, nullResult, integerResult         bool
		wantLength                                   int64
	}{
		{name: "selected text", sourceType: "varchar(16)", expression: "reverse(nullif(coalesce(txt,_binary ''),''))", input: "你a", wantHex: "61e4bda0"},
		{name: "without NULLIF", sourceType: "varchar(16)", expression: "reverse(coalesce(txt,_binary ''))", input: "你a", wantHex: "61e4bda0"},
		{name: "independent text owner", sourceType: "varchar(16)", expression: "reverse(nullif(txt,''))", input: "你a", wantHex: "61e4bda0"},
		{name: "independent binary owner", sourceType: "varbinary(16)", expression: "reverse(nullif(coalesce(txt,_binary ''),''))", input: "你a", wantHex: "61a0bde4"},
		{name: "CASE selected text through NULLIF", sourceType: "varchar(16)", expression: "reverse(nullif(case when txt is not null then txt else _binary '' end,''))", input: "你a", wantHex: "61e4bda0"},
		{name: "CASE pure text LPAD", sourceType: "varchar(16)", expression: "reverse(case when txt is not null then lpad(txt,3,'z') else _binary '' end)", input: "你a", wantHex: "61e4bda07a"},
		{name: "CASE binary LPAD", sourceType: "varbinary(16)", expression: "reverse(case when txt is not null then lpad(txt,3,_binary 'z') else _binary '' end)", input: "你a", wantHex: "a0bde4"},
		{name: "CASE pure text LPAD numeric DEFAULT", sourceType: "varchar(16)", expression: "char_length(case when txt is not null then lpad(txt,3,'z') else _binary '0' end)", input: "你a", integerResult: true, wantLength: 3},
		{name: "CASE selected text", sourceType: "varchar(16)", expression: "reverse(case when txt is not null then txt else _binary '' end)", input: "你a", wantHex: "61e4bda0"},
		{name: "IF selected text", sourceType: "varchar(16)", expression: "reverse(if(txt is not null,txt,_binary ''))", input: "你a", wantHex: "61e4bda0"},
		{name: "IF length with numeric DEFAULT target", sourceType: "varchar(16)", expression: "char_length(if(txt is not null,txt,_binary ''))", input: "你a", integerResult: true, wantLength: 2},
		{name: "CASE length with numeric DEFAULT target", sourceType: "varchar(16)", expression: "char_length(case when txt is not null then txt else _binary '0' end)", input: "你a", integerResult: true, wantLength: 2},
		{name: "IF length of empty text", sourceType: "varchar(16)", expression: "char_length(if(txt is not null,txt,_binary '0'))", integerResult: true},
		{name: "IF length with numeric compatible fallback", sourceType: "varchar(16)", expression: "char_length(if(txt is not null,txt,_binary '0'))", nullInput: true, integerResult: true, wantLength: 1},
		{name: "IF length of binary column", sourceType: "varbinary(16)", expression: "char_length(if(txt is not null,txt,_binary '0'))", input: "你a", integerResult: true, wantLength: 4},
		{name: "CASE length with explicit binary peer", sourceType: "varchar(16)", expression: "char_length(case when txt is not null then txt else cast('' as binary(4)) end)", input: "你a", integerResult: true, wantLength: 4},
		{name: "CASE explicit binary COLLATE", sourceType: "varchar(16)", expression: "reverse(case when txt is not null then txt else _binary '' collate binary end)", input: "你a", wantHex: "61a0bde4"},
		{name: "CASE explicit text COLLATE", sourceType: "varchar(16)", expression: "reverse(case when txt is not null then txt collate utf8mb4_bin else _binary '' end)", input: "你a", wantHex: "61e4bda0"},
		{name: "CASE explicit binary peer", sourceType: "varchar(16)", expression: "reverse(case when txt is not null then txt else cast('' as binary(4)) end)", input: "你a", wantHex: "61a0bde4"},
		{name: "CASE explicit binary NULL", sourceType: "varchar(16)", expression: "reverse(case when txt is not null then txt else cast(null as binary(4)) end)", input: "你a", wantHex: "61a0bde4"},
		{name: "CASE hex literal peer", sourceType: "varchar(16)", expression: "reverse(case when txt is not null then txt else X'ff' end)", input: "你a", wantHex: "61e4bda0"},
		{name: "CASE selected binary column", sourceType: "varbinary(16)", expression: "reverse(case when txt is not null then txt else '' end)", input: "你a", wantHex: "61a0bde4"},
		{name: "CASE NULL input", sourceType: "varchar(16)", expression: "reverse(nullif(case when txt is not null then txt else _binary '' end,''))", nullInput: true, nullResult: true},
		{name: "nested NULLIF", sourceType: "varchar(16)", expression: "reverse(nullif(nullif(coalesce(txt,_binary ''),''),'x'))", input: "你a", wantHex: "61e4bda0"},
		{name: "matching value", sourceType: "varchar(16)", expression: "reverse(nullif(coalesce(txt,_binary ''),''))", nullResult: true},
		{name: "NULL input", sourceType: "varchar(16)", expression: "reverse(nullif(coalesce(txt,_binary ''),''))", nullInput: true, nullResult: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newPlanTestProcess(t)
			ctx := NewMockCompilerContext(false, proc)
			resultType, resultOID := "varbinary(64)", types.T_varbinary
			if tc.integerResult {
				resultType, resultOID = "bigint", types.T_int64
			}
			stmt, err := mysql.ParseOne(proc.Ctx, "create table t(txt "+tc.sourceType+
				", result "+resultType+" default ("+tc.expression+"))", 1)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)
			bound, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			original := DeepCopyPlan(bound)
			require.Equal(t, bound.GetDdl().GetCreateTable().TableDef.Cols[1].Default.Expr,
				original.GetDdl().GetCreateTable().TableDef.Cols[1].Default.Expr)
			encoded, err := bound.Marshal()
			require.NoError(t, err)
			restored := &planpb.Plan{}
			require.NoError(t, restored.Unmarshal(encoded))
			cols := restored.GetDdl().GetCreateTable().TableDef.Cols
			expr := DeepCopyExpr(cols[1].Default.Expr)
			require.Equal(t, original.GetDdl().GetCreateTable().TableDef.Cols[1].Default.Expr, expr)
			require.Equal(t, int32(resultOID), expr.Typ.Id)
			require.Equal(t, int32(64), expr.Typ.Width)
			snapshot := DeepCopyExpr(expr)

			input := batch.NewWithSize(1)
			t.Cleanup(func() { input.Clean(proc.Mp()) })
			input.Vecs[0] = vector.NewVec(makeTypeByPlan2Expr(&Expr{Typ: cols[0].Typ}), proc.Mp())
			require.NoError(t, vector.AppendBytes(input.Vecs[0], []byte(tc.input), tc.nullInput, proc.Mp()))
			input.SetRowCount(1)
			executor, err := colexec.NewExpressionExecutor(proc, expr)
			require.NoError(t, err)
			t.Cleanup(executor.Free)
			result, err := executor.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.nullResult, result.IsNull(0))
			if !tc.nullResult {
				if tc.integerResult {
					require.Equal(t, tc.wantLength, vector.MustFixedColNoTypeCheck[int64](result)[0])
				} else {
					require.Equal(t, tc.wantHex, hex.EncodeToString(result.GetBytesAt(0)))
				}
			}
			require.Equal(t, snapshot, expr, "executing a DEFAULT must not mutate its bound declaration or source proof")
		})
	}
}

func TestExpressionDefaultProtocolAdmission(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	proc := ctx.GetProcess()
	rt := moruntime.ServiceRuntime(proc.GetService())
	old, _ := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() { rt.SetGlobalVariables(moruntime.MOProtocolVersion, old) })
	for _, version := range []any{defines.MORPCVersion58, "59", defines.MORPCVersion59, defines.MORPCVersion60} {
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, version)
		stmt, err := mysql.ParseOne(context.Background(), "create table t(a int, b int default (a+1))", 1)
		require.NoError(t, err)
		_, err = BuildPlan(ctx, stmt, false, nil)
		stmt.Free()
		if version == defines.MORPCVersion60 {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "protocol version 60")
		}
		stmt, err = mysql.ParseOne(context.Background(), "create table t(a int default (1+1))", 1)
		require.NoError(t, err)
		_, err = BuildPlan(ctx, stmt, false, nil)
		stmt.Free()
		require.NoError(t, err, "constant defaults remain compatible")
	}
	require.Error(t, requireExpressionDefaultProtocol(nil))
}

func TestCTASDefaultRebindAndReplay(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	stmt, err := mysql.ParseOne(context.Background(), "create table src(a bigint, b bigint default (a+a))", 1)
	require.NoError(t, err)
	p, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
	stmt.Free()
	require.NoError(t, err)
	table := p.GetDdl().GetCreateTable().TableDef
	table.TblId = 29002
	mock.ctxt.tables["src"] = table
	mock.ctxt.objects["src"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "src", Obj: 29002}
	for _, sql := range []string{
		"create table dst(a varchar(20)) as select a,b from src",
		"create table dst as select a as x,b from src",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
			require.NoError(t, err)
			cols := p.GetDdl().GetCreateTable().TableDef.Cols
			ref := expressionDefaultFindLocalCol(cols[1].Default.Expr)
			require.NotNil(t, ref)
			require.Equal(t, cols[0].Typ.Id, ref.Typ.Id)
			require.Equal(t, cols[0].Name, ref.GetCol().Name)
			if cols[0].Name == "x" {
				require.Contains(t, cols[1].Default.OriginString, "x")
				require.NotContains(t, cols[1].Default.OriginString, "a")
			}
			// The stored SQL must bind independently against the target schema.
			require.NoError(t, finalizeCTASDefaults(mock.CurrentContext(), cols))
		})
	}
	stmt, err = mysql.ParseOne(context.Background(),
		"create table dst(a int default (1+1), b int default (a+1)) as select 10 as a", 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = BuildPlan(mock.CurrentContext(), stmt, false, nil)
	require.ErrorContains(t, err, "defined after it", "reject non-replayable physical order before publication")
}

// A CTAS column inherited from a source row keeps its already-bound DEFAULT.
// Only a changed operand type or an explicitly authored target DEFAULT should
// bind under the target session's precision setting.
func TestCTASInheritedDefaultKeepsBoundDivisionPrecision(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	// Keep the unrelated reverse-FK catalog lookup inside the mock.
	mock.ctxt.tables["src"] = &planpb.TableDef{Name: "src"}
	mock.ctxt.tables["dst"] = &planpb.TableDef{Name: "dst"}
	build := func(tb *testing.T, ctx CompilerContext, sql string) *planpb.TableDef {
		tb.Helper()
		stmt, err := mysql.ParseOne(tb.Context(), sql, 1)
		require.NoError(tb, err)
		defer stmt.Free()
		p, err := BuildPlan(ctx, stmt, false, nil)
		require.NoError(tb, err)
		return p.GetDdl().GetCreateTable().TableDef
	}
	ctx10 := divPrecisionCompilerContext{CompilerContext: mock.CurrentContext(), increment: 10}
	ctx4 := divPrecisionCompilerContext{CompilerContext: mock.CurrentContext(), increment: 4}
	source := build(t, ctx10, "create table src(a decimal(10,2), b decimal(10,2), q decimal(30,12) default (a/b))")
	source.TblId = 29003
	// Catalog resolution decorates column types with their source table name;
	// bound DEFAULT expression types have no such lineage marker. Reproduce
	// that difference instead of testing only freshly created mock types.
	for _, col := range source.Cols {
		col.Typ.Table = "src"
	}
	mock.ctxt.tables["src"] = source
	mock.ctxt.objects["src"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "src", Obj: 29003}

	division := func(expr *planpb.Expr) *planpb.Expr {
		var find func(*planpb.Expr) *planpb.Expr
		find = func(e *planpb.Expr) *planpb.Expr {
			if e == nil {
				return nil
			}
			if f := e.GetF(); f != nil {
				fid, _ := function.DecodeOverloadID(f.Func.Obj)
				if fid == function.DIV {
					return e
				}
				for _, arg := range f.Args {
					if found := find(arg); found != nil {
						return found
					}
				}
			}
			return nil
		}
		return find(expr)
	}
	sourceDivision := division(source.Cols[2].Default.Expr)
	require.NotNil(t, sourceDivision)
	require.Equal(t, int32(12), sourceDivision.Typ.Scale)

	for _, tc := range []struct {
		name      string
		sql       string
		wantScale int32
	}{
		{"inherited", "create table dst as select * from src", 12},
		{"aliased", "create table dst as select a as x,b as y,q from src", 12},
		{"reordered", "create table dst as select b,a,q from src", 12},
		{"prepended", "create table dst(note int) as select a,b,q from src", 12},
		{"changed operand type", "create table dst(a decimal(12,3)) as select a,b,q from src", 7},
		{"authored default", "create table dst(a decimal(10,2),b decimal(10,2),q decimal(30,12) default (a/b)) as select a,b,q from src", 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := build(t, ctx4, tc.sql)
			var q *planpb.ColDef
			for _, col := range table.Cols {
				if col.Name == "q" {
					q = col
					break
				}
			}
			require.NotNil(t, q)
			got := division(q.Default.Expr)
			require.NotNil(t, got)
			require.Equal(t, tc.wantScale, got.Typ.Scale)
		})
	}
	// Planning a CTAS must not alter the source catalog expression.
	require.Equal(t, int32(12), division(source.Cols[2].Default.Expr).Typ.Scale)

	// Widening nullability keeps the arithmetic scale but must not leave a
	// stale non-null claim on the copied ColRef.
	mock.ctxt.tables["src_nn"] = &planpb.TableDef{Name: "src_nn"}
	nonnullSource := build(t, ctx10, "create table src_nn(a decimal(10,2) not null, b decimal(10,2) not null, q decimal(30,12) default (a/b))")
	nonnullSource.TblId = 29004
	for _, col := range nonnullSource.Cols {
		col.Typ.Table = "src_nn"
	}
	mock.ctxt.tables["src_nn"] = nonnullSource
	mock.ctxt.objects["src_nn"] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: "src_nn", Obj: 29004}
	nonnullDefault := DeepCopyDefault(nonnullSource.Cols[2].Default)
	relaxed := build(t, ctx4, "create table dst(a decimal(10,2) null) as select a,b,q from src_nn")
	got := division(relaxed.Cols[2].Default.Expr)
	require.NotNil(t, got)
	require.Equal(t, int32(12), got.Typ.Scale)
	ref := expressionDefaultFindLocalCol(got)
	require.NotNil(t, ref)
	require.False(t, ref.Typ.NotNullable)
	require.False(t, got.Typ.NotNullable)
	require.Equal(t, nonnullDefault, nonnullSource.Cols[2].Default,
		"CTAS must not alter source default metadata")

	t.Run("reused default still requires protocol admission", func(t *testing.T) {
		rt := moruntime.ServiceRuntime(ctx4.GetProcess().GetService())
		oldFloor, hadFloor := rt.GetGlobalVariables(moruntime.PersistedExpressionProtocolAuthoringFloor)
		t.Cleanup(func() {
			if hadFloor {
				rt.SetGlobalVariables(moruntime.PersistedExpressionProtocolAuthoringFloor, oldFloor)
			} else if current, ok := rt.GetGlobalVariables(moruntime.PersistedExpressionProtocolAuthoringFloor); ok {
				rt.CompareAndDeleteGlobalVariables(moruntime.PersistedExpressionProtocolAuthoringFloor, current)
			}
		})
		rt.SetGlobalVariables(moruntime.PersistedExpressionProtocolAuthoringFloor, defines.MORPCVersion96)
		stmt, err := mysql.ParseOne(t.Context(), "create table dst as select * from src", 1)
		require.NoError(t, err)
		defer stmt.Free()
		_, err = BuildPlan(ctx4, stmt, false, nil)
		require.ErrorContains(t, err, "protocol version 97")
	})
}

func TestLoadDefaultMaterialization(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
		stmt, err := mysql.ParseOne(context.Background(),
			"create table t(a bigint, b bigint, c bigint default (a+1), d bigint default (c+1))", 1)
		require.NoError(t, err)
		p, err := BuildPlan(ctx, stmt, false, nil)
		stmt.Free()
		require.NoError(t, err)
		table := p.GetDdl().GetCreateTable().TableDef
		builder := NewQueryBuilder(planpb.Query_INSERT, ctx, false, false)
		bindCtx := NewBindContext(builder, nil)
		child := builder.appendNode(&planpb.Node{NodeType: planpb.Node_VALUE_SCAN}, bindCtx)
		node := &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{child}}
		load := &tree.Load{Table: &tree.TableName{}, Param: &tree.ExternParam{}}
		supplied := map[string]int32{"b": 0, "a": 1}
		_, err = getProjectNode(load, ctx, node, table, supplied, nil)
		require.NoError(t, err)
		if parallel {
			before := node.ProjectList[2]
			node.ProjectList = makeCastExpr(load, "row.csv", table, node, supplied)
			require.Same(t, before, node.ProjectList[2], "default is already typed")
		}
		id, err := builder.appendLoadDefaultProjections(bindCtx, node, table, supplied, nil, nil)
		require.NoError(t, err)
		last := builder.qry.Nodes[id]
		require.Equal(t, []int32{2}, collectRefColPos(last.ProjectList[3]))
		previous := builder.qry.Nodes[last.Children[0]]
		require.Equal(t, []int32{0}, collectRefColPos(previous.ProjectList[2]))
		initial := builder.qry.Nodes[previous.Children[0]]
		require.Equal(t, []int32{1}, collectRefColPos(initial.ProjectList[0]))
		require.Equal(t, []int32{0}, collectRefColPos(initial.ProjectList[1]))
		require.True(t, initial.ProjectList[2].GetLit().Isnull)
		require.Nil(t, last.BindingTags, "LOAD consumes physical child-batch coordinates")
	}
}

func expressionDefaultIntType() planpb.Type {
	return planpb.Type{Id: int32(types.T_int64), Width: 64}
}

func expressionDefaultCol(pos int32, relPos int32) *planpb.Expr {
	return &planpb.Expr{
		Typ: expressionDefaultIntType(),
		Expr: &planpb.Expr_Col{Col: &planpb.ColRef{
			RelPos: relPos,
			ColPos: pos,
		}},
	}
}

func expressionDefaultAdd(left, right *planpb.Expr) *planpb.Expr {
	return &planpb.Expr{
		Typ: expressionDefaultIntType(),
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{ObjName: "+"},
			Args: []*planpb.Expr{left, right},
		}},
	}
}

func expressionDefaultInt(value int64) *planpb.Expr {
	return makePlan2Int64ConstExprWithType(value)
}

func expressionDefaultRand(t *testing.T) *planpb.Expr {
	randFn, err := function.GetFunctionByName(context.Background(), "rand", nil)
	require.NoError(t, err)
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_float64), Width: 64},
		Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{
			Obj: randFn.GetEncodedOverloadID(), ObjName: "rand",
		}}},
	}
}

func expressionDefaultFindLocalCol(expr *planpb.Expr) *planpb.Expr {
	if expr == nil {
		return nil
	}
	switch impl := expr.Expr.(type) {
	case *planpb.Expr_Col:
		if impl.Col != nil && impl.Col.RelPos == 0 {
			return expr
		}
	case *planpb.Expr_F:
		for _, arg := range impl.F.Args {
			if found := expressionDefaultFindLocalCol(arg); found != nil {
				return found
			}
		}
	case *planpb.Expr_List:
		for _, item := range impl.List.List {
			if found := expressionDefaultFindLocalCol(item); found != nil {
				return found
			}
		}
	}
	return nil
}

func TestExpressionDefaultBindsAgainstCompleteRowSchema(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(),
		"create table t (id int primary key, a int default 5, b int default (a+1), c int default (b+1))", 1)
	require.NoError(t, err)
	defer stmt.Free()

	p, err := BuildPlan(NewMockCompilerContext(false, newPlanTestProcess(t)), stmt, false, nil)
	require.NoError(t, err)
	cols := p.GetDdl().GetCreateTable().GetTableDef().GetCols()
	require.Len(t, cols, 4)
	require.Equal(t, []int32{1}, collectRefColPos(cols[2].GetDefault().GetExpr()))
	require.Equal(t, []int32{2}, collectRefColPos(cols[3].GetDefault().GetExpr()))
	ref := expressionDefaultFindLocalCol(cols[2].GetDefault().GetExpr())
	require.NotNil(t, ref)
	require.Equal(t, cols[1].Typ, ref.Typ)
}

func TestExpressionDefaultAllowsForwardReferenceToBaseColumn(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(),
		"create table forward_base (b int default (a+1), a int)", 1)
	require.NoError(t, err)
	defer stmt.Free()

	p, err := BuildPlan(NewMockCompilerContext(false, newPlanTestProcess(t)), stmt, false, nil)
	require.NoError(t, err)
	cols := p.GetDdl().GetCreateTable().GetTableDef().GetCols()
	require.GreaterOrEqual(t, len(cols), 2)
	require.Equal(t, "b", cols[0].Name)
	require.Equal(t, "a", cols[1].Name)
	require.Equal(t, []int32{1}, collectRefColPos(cols[0].GetDefault().GetExpr()))
}

func TestExpressionDefaultRejectsInvalidDependencyGraph(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "self",
			sql:  "create table bad_self (id int primary key, a int default (a+1))",
			want: "cannot refer to itself",
		},
		{
			name: "cycle",
			sql:  "create table bad_cycle (id int primary key, a int default (b+1), b int default (a+1))",
			want: "circular dependency",
		},
		{
			name: "generated",
			sql:  "create table bad_generated (a int, b int as (a+1) stored, c int default (b+1))",
			want: "cannot refer to generated column",
		},
		{
			name: "auto increment",
			sql:  "create table bad_auto (a int auto_increment primary key, b int default (a+1))",
			want: "cannot refer to auto-increment column",
		},
		{
			name: "forward expression default",
			sql:  "create table bad_forward_expr (b int default (a+1), a int default (7))",
			want: "defined after it when that column has an expression default",
		},
		{
			name: "forward current timestamp default",
			sql:  "create table bad_forward_timestamp (b int default (a+1), a timestamp default current_timestamp)",
			want: "defined after it when that column has an expression default",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), tt.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			_, err = BuildPlan(NewMockCompilerContext(false, newPlanTestProcess(t)), stmt, false, nil)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestDefaultExprExpanderResolvesChainsAndPreservesOuterRefs(t *testing.T) {
	columnExprs := map[int32]*planpb.Expr{
		0: expressionDefaultInt(10),
		1: expressionDefaultAdd(expressionDefaultCol(0, 0), expressionDefaultInt(1)),
		2: expressionDefaultAdd(expressionDefaultCol(1, 0), expressionDefaultInt(1)),
	}

	expanded, err := expandDefaultExprWithColumnExprs(
		context.Background(), columnExprs[2], columnExprs,
	)
	require.NoError(t, err)
	require.NotNil(t, expanded)
	require.Empty(t, collectRefColPos(expanded))
	require.Equal(t, int64(10), expanded.GetF().GetArgs()[0].GetF().GetArgs()[0].GetLit().GetI64Val())

	outer := expressionDefaultCol(7, 42)
	preserved, err := expandDefaultExprWithColumnExprs(
		context.Background(), outer, columnExprs,
	)
	require.NoError(t, err)
	require.Equal(t, int32(42), preserved.GetCol().GetRelPos())
	require.Equal(t, int32(7), preserved.GetCol().GetColPos())
}

func TestDefaultExprExpanderRejectsCycle(t *testing.T) {
	columnExprs := map[int32]*planpb.Expr{
		0: expressionDefaultAdd(expressionDefaultCol(1, 0), expressionDefaultInt(1)),
		1: expressionDefaultAdd(expressionDefaultCol(0, 0), expressionDefaultInt(1)),
	}

	_, err := expandDefaultExprWithColumnExprs(
		context.Background(), columnExprs[0], columnExprs,
	)
	require.ErrorContains(t, err, "circular dependency")
}

func TestMaterializedDefaultProjectionKeepsDependencyBoundedAndStable(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_INSERT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
	nodeCtx := NewBindContext(builder, nil)
	intTyp := expressionDefaultIntType()
	childID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_VALUE_SCAN,
		TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{
			{Name: "source", Typ: intTyp},
		}},
	}, nodeCtx)

	const depth = 128
	projection := make([]*planpb.Expr, depth)
	colIdxToProjPos := make(map[int32]int32, depth)
	expressions := make(map[int32]*planpb.Expr, depth)
	materialize := make(map[int32]bool, depth)
	order := make([]int32, depth)
	for i := 0; i < depth; i++ {
		colIdx := int32(i)
		colIdxToProjPos[colIdx] = colIdx
		materialize[colIdx] = true
		order[i] = colIdx
		if i == 0 {
			expressions[colIdx] = expressionDefaultInt(7)
		} else {
			expressions[colIdx] = expressionDefaultAdd(
				expressionDefaultCol(int32(i-1), 0), expressionDefaultInt(1))
		}
		null := makePlan2NullConstExprWithType()
		null.Typ = intTyp
		projection[i] = null
	}

	lastID, finalTag, err := builder.appendMaterializedExprProjections(
		nodeCtx, childID, builder.genNewBindTag(), projection,
		colIdxToProjPos, expressions, materialize, order,
	)
	require.NoError(t, err)
	// One initial image plus one fixed-width stage per dependency. The plan
	// stays linear in schema depth instead of embedding an exponentially copied
	// expression tree.
	require.Equal(t, depth+2, len(builder.qry.Nodes)-int(childID))
	final := builder.qry.Nodes[lastID]
	require.Equal(t, finalTag, final.BindingTags[0])
	require.Equal(t, depth, len(final.ProjectList))
	for i := 1; i < depth; i++ {
		stage := builder.qry.Nodes[childID+2+int32(i)]
		arg := stage.ProjectList[i].GetF().GetArgs()[0].GetCol()
		require.NotNil(t, arg)
		previous := builder.qry.Nodes[stage.Children[0]]
		require.Equal(t, previous.BindingTags[0], arg.RelPos)
		require.Equal(t, int32(i-1), arg.ColPos)
	}
}

func TestMaterializedProjectionStagesVolatileGeneratedDependency(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_INSERT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
	nodeCtx := NewBindContext(builder, nil)
	floatTyp := planpb.Type{Id: int32(types.T_float64), Width: 64}
	childID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_VALUE_SCAN,
		TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{
			{Name: "a", Typ: floatTyp},
		}},
	}, nodeCtx)

	randExpr := expressionDefaultRand(t)
	generatedExpr := expressionDefaultAdd(
		&planpb.Expr{Typ: floatTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0}}},
		expressionDefaultInt(1),
	)
	generatedExpr.Typ = floatTyp
	projection := []*planpb.Expr{randExpr, makePlan2NullConstExprWithType()}
	projection[1].Typ = floatTyp
	colIdxToProjPos := map[int32]int32{0: 0, 1: 1}
	expressions := map[int32]*planpb.Expr{0: randExpr, 1: generatedExpr}

	lastID, finalTag, err := builder.appendMaterializedExprProjections(
		nodeCtx, childID, builder.genNewBindTag(), projection,
		colIdxToProjPos, expressions, nil, nil,
	)
	require.NoError(t, err)
	require.Equal(t, finalTag, builder.qry.Nodes[lastID].BindingTags[0])
	// The generated column must read a's first-stage value. If it were inlined,
	// the plan would contain only the initial projection and RAND would execute
	// twice for one inserted row.
	require.Equal(t, 3, len(builder.qry.Nodes)-int(childID))
	stage := builder.qry.Nodes[lastID]
	arg := stage.ProjectList[1].GetF().GetArgs()[0].GetCol()
	require.NotNil(t, arg)
	require.Equal(t, builder.qry.Nodes[childID+1].BindingTags[0], arg.RelPos)
	require.Equal(t, int32(0), arg.ColPos)
}

func TestMaterializedProjectionGroupsIndependentDependencyLevels(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_INSERT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
	nodeCtx := NewBindContext(builder, nil)
	intTyp := expressionDefaultIntType()
	childID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_VALUE_SCAN,
		TableDef: &planpb.TableDef{Cols: []*planpb.ColDef{
			{Name: "source", Typ: intTyp},
		}},
	}, nodeCtx)

	// Columns 0 and 1 are independent roots; columns 2 and 3 each depend on
	// one root. The two roots can share a projection and the two dependents can
	// share the next projection without reading a sibling from the same stage.
	projection := make([]*planpb.Expr, 4)
	colIdxToProjPos := make(map[int32]int32, len(projection))
	expressions := make(map[int32]*planpb.Expr, len(projection))
	materialize := make(map[int32]bool, len(projection))
	for i := range projection {
		colIdx := int32(i)
		colIdxToProjPos[colIdx] = colIdx
		materialize[colIdx] = true
		null := makePlan2NullConstExprWithType()
		null.Typ = intTyp
		projection[i] = null
	}
	expressions[0] = expressionDefaultInt(7)
	expressions[1] = expressionDefaultInt(11)
	expressions[2] = expressionDefaultAdd(expressionDefaultCol(0, 0), expressionDefaultInt(1))
	expressions[3] = expressionDefaultAdd(expressionDefaultCol(1, 0), expressionDefaultInt(1))

	_, finalTag, err := builder.appendMaterializedExprProjections(
		nodeCtx, childID, builder.genNewBindTag(), projection,
		colIdxToProjPos, expressions, materialize, []int32{0, 1, 2, 3},
	)
	require.NoError(t, err)
	// Child + initial image + one stage for each dependency level.
	require.Equal(t, 4, len(builder.qry.Nodes)-int(childID))
	firstStage := builder.qry.Nodes[childID+2]
	secondStage := builder.qry.Nodes[childID+3]
	require.Equal(t, finalTag, secondStage.BindingTags[0])
	require.Equal(t, int64(7), firstStage.ProjectList[0].GetLit().GetI64Val())
	require.Equal(t, int64(11), firstStage.ProjectList[1].GetLit().GetI64Val())
	for _, pos := range []int32{2, 3} {
		arg := secondStage.ProjectList[pos].GetF().GetArgs()[0].GetCol()
		require.NotNil(t, arg)
		require.Equal(t, firstStage.BindingTags[0], arg.RelPos)
	}
}

func TestDefaultExprExpanderHonorsCancellationBeforeExpansion(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	expander := newDefaultExprExpander(ctx, func(int32) (*planpb.Expr, bool) {
		return expressionDefaultInt(1), true
	})
	_, err := expander.expandExpr(expressionDefaultAdd(
		expressionDefaultCol(0, 0), expressionDefaultInt(1)))
	require.ErrorIs(t, err, context.Canceled)
}

func TestDefaultExprExpanderHonorsAggregateExpansionBudget(t *testing.T) {
	expander := newDefaultExprExpander(context.Background(), func(colIdx int32) (*planpb.Expr, bool) {
		return nil, false
	})
	expander.maxNodes = 16
	expr := expressionDefaultInt(0)
	for i := int64(1); i <= 32; i++ {
		expr = expressionDefaultAdd(expr, expressionDefaultInt(i))
	}
	_, err := expander.expandExpr(expr)
	require.ErrorContains(t, err, "planner limit")
}

func TestInsertExpressionDefaultReadsMaterializedVolatileDependency(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	const (
		tableName = "expression_default_dml"
		tableID   = uint64(29001)
	)
	stmt, err := mysql.ParseOne(context.Background(),
		"create table expression_default_dml (id int primary key, a double default (rand()), b double default (a))", 1)
	require.NoError(t, err)
	createPlan, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
	require.NoError(t, err)
	stmt.Free()
	tableDef := createPlan.GetDdl().GetCreateTable().GetTableDef()
	tableDef.Name = tableName
	tableDef.TblId = tableID
	qualifiedName := mockQualifiedTableName("tpch", tableName)
	objRef := &planpb.ObjectRef{SchemaName: "tpch", ObjName: tableName, Obj: int64(tableID)}
	mock.ctxt.tables[tableName] = tableDef
	mock.ctxt.objects[tableName] = objRef
	mock.ctxt.tablesByQualifiedName[qualifiedName] = tableDef
	mock.ctxt.objectsByQualifiedName[qualifiedName] = objRef
	mock.ctxt.legacyTableOwners[tableName] = qualifiedName
	mock.ctxt.legacyObjectOwners[tableName] = qualifiedName
	mock.ctxt.id2name[tableID] = qualifiedName

	logicPlan, err := runOneStmt(mock, t,
		"insert into expression_default_dml(id) values (1)")
	require.NoError(t, err)
	query := logicPlan.GetQuery()
	require.NotNil(t, query)

	foundMaterializedDependency := false
	for _, node := range query.Nodes {
		if node.NodeType != planpb.Node_PROJECT || len(node.ProjectList) < 3 {
			continue
		}
		bExpr := node.ProjectList[2]
		bCol := bExpr.GetCol()
		if bCol == nil || len(node.Children) != 1 {
			continue
		}
		child := query.Nodes[node.Children[0]]
		if bCol.ColPos != 1 {
			continue
		}
		// createQuery may normalize a single-child relation to RelPos=0 and
		// remove the planner-only binding tag. Before normalization the same
		// reference points at the preceding stage's binding tag.
		if len(child.BindingTags) > 0 && bCol.RelPos != child.BindingTags[0] {
			continue
		}
		foundMaterializedDependency = true
		break
	}
	require.True(t, foundMaterializedDependency,
		"the dependent default must read the preceding materialized a value")

	// When the dependency is omitted from the user column list, VALUE_SCAN must
	// carry it as an internal input column. Otherwise b's DEFAULT(a) would
	// inline rand() and the later table projection would evaluate a second,
	// unrelated rand() for the stored a value.
	logicPlan, err = runOneStmt(mock, t,
		"insert into expression_default_dml(id, b) values (1, default)")
	require.NoError(t, err)
	query = logicPlan.GetQuery()
	var valueScan *planpb.Node
	for _, node := range query.Nodes {
		if node.NodeType == planpb.Node_VALUE_SCAN {
			valueScan = node
			break
		}
	}
	require.NotNil(t, valueScan)
	require.Len(t, valueScan.TableDef.Cols, 3,
		"the omitted a dependency must be carried through VALUE_SCAN")
	require.Len(t, valueScan.RowsetData.Cols, 3)
	require.Equal(t, []int32{2}, collectRefColPos(valueScan.RowsetData.Cols[1].Data[0].Expr),
		"b's row expression must read the appended a input, not inline rand()")
}

func TestNormalizeUpdateAssignmentDefault(t *testing.T) {
	for _, tc := range []struct {
		name       string
		typ        types.T
		autoIncr   bool
		defaultVal *planpb.Default
		rowImage   map[int32]*planpb.Expr
		ignore     bool
		want       any
		wantErr    string
	}{
		{name: "signed auto increment without default metadata", typ: types.T_int32, autoIncr: true, want: int32(0)},
		{name: "unsigned auto increment under ignore", typ: types.T_uint64, autoIncr: true, defaultVal: &planpb.Default{}, ignore: true, want: uint64(0)},
		{name: "ordinary column default", typ: types.T_int32, defaultVal: &planpb.Default{Expr: expressionDefaultInt(7)}, want: int32(7)},
		{
			name:    "ordinary not null column without a default",
			typ:     types.T_int32,
			wantErr: "invalid default value for column 'id'",
		},
		{
			name:       "ordinary column default with a circular row reference",
			typ:        types.T_int64,
			defaultVal: &planpb.Default{Expr: expressionDefaultCol(0, 0)},
			rowImage:   map[int32]*planpb.Expr{0: expressionDefaultCol(0, 0)},
			wantErr:    "default expression has a circular dependency at column position 0",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newPlanTestProcess(t)
			builder := NewQueryBuilder(planpb.Query_UPDATE, NewMockCompilerContext(true, proc), false, true)
			binder := NewProjectionBinder(builder, NewBindContext(builder, nil), nil)
			rhs, err := binder.BindExpr(&tree.DefaultVal{}, 0, true)
			require.NoError(t, err)

			col := &ColDef{
				Name:    "id",
				Typ:     planpb.Type{Id: int32(tc.typ), NotNullable: true, AutoIncr: tc.autoIncr},
				Default: tc.defaultVal,
			}
			table := &TableDef{Name: "update_default", Cols: []*ColDef{col}}
			expr, err := builder.normalizeUpdateAssignment(rhs, col, table, tc.rowImage, tc.ignore, true)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Nil(t, expr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, int32(tc.typ), expr.Typ.Id)

			result, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{batch.EmptyForConstFoldBatch})
			require.NoError(t, err)
			t.Cleanup(free)
			require.Equal(t, tc.typ, result.GetType().Oid)
			require.False(t, result.IsNull(0))
			require.Equal(t, tc.want, vector.GetAny(result, 0, false))
		})
	}
}

func TestSequentialUpdateDefaultReadsCurrentRowImage(t *testing.T) {
	builder := NewQueryBuilder(planpb.Query_UPDATE, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
	nodeCtx := NewBindContext(builder, nil)
	floatTyp := planpb.Type{Id: int32(types.T_float64), Width: 64}
	rowIDTyp := planpb.Type{Id: int32(types.T_Rowid), Width: 16}
	tableDef := &TableDef{
		Name: "expression_default_update",
		Name2ColIndex: map[string]int32{
			"a": 0, "b": 1, catalog.Row_ID: 2,
		},
		Cols: []*ColDef{
			{Name: "a", Typ: floatTyp, Default: &planpb.Default{Expr: expressionDefaultRand(t)}},
			{Name: "b", Typ: floatTyp, Default: &planpb.Default{Expr: expressionDefaultCol(0, 0)}},
			{Name: catalog.Row_ID, Typ: rowIDTyp, Hidden: true},
		},
		Pkey: &PrimaryKeyDef{PkeyColName: "a", Names: []string{"a"}},
	}
	selectTag := builder.genNewBindTag()
	selectNode := &planpb.Node{
		NodeType:    planpb.Node_TABLE_SCAN,
		BindingTags: []int32{selectTag},
		ProjectList: []*planpb.Expr{
			{Typ: floatTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: selectTag, ColPos: 0}}},
			{Typ: floatTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: selectTag, ColPos: 1}}},
			{Typ: rowIDTyp, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: selectTag, ColPos: 2}}},
		},
	}
	childID := builder.appendNode(selectNode, nodeCtx)
	oldColName2Idx := make(map[string]int32)
	newColName2Idx := make(map[string]int32)
	_, _, _, err := builder.appendSequentialSingleTableUpdateAssignments(
		nodeCtx,
		childID,
		selectNode,
		selectTag,
		tableDef,
		"expression_default_update",
		[]UpdateAssignment{
			{Column: "a", Expr: &tree.DefaultVal{}},
			{Column: "b", Expr: &tree.DefaultVal{}},
		},
		false,
		-1,
		oldColName2Idx,
		newColName2Idx,
	)
	require.NoError(t, err)

	var countRand func(*planpb.Expr) int
	countRand = func(expr *planpb.Expr) int {
		if expr == nil {
			return 0
		}
		count := 0
		switch impl := expr.Expr.(type) {
		case *planpb.Expr_F:
			if impl.F != nil && impl.F.Func != nil && impl.F.Func.ObjName == "rand" {
				count++
			}
			if impl.F != nil {
				for _, arg := range impl.F.Args {
					count += countRand(arg)
				}
			}
		case *planpb.Expr_List:
			if impl.List != nil {
				for _, item := range impl.List.List {
					count += countRand(item)
				}
			}
		}
		return count
	}
	count := 0
	for _, node := range builder.qry.Nodes {
		for _, expr := range node.ProjectList {
			count += countRand(expr)
		}
	}
	// RAND is the source default for a, and b=DEFAULT must read that
	// materialized value instead of carrying a second RAND root.
	require.Equal(t, 1, count)
}

func TestExpandDefaultExprsInValueScanIsRowLocal(t *testing.T) {
	tableDef := &TableDef{
		Name2ColIndex: map[string]int32{"a": 0, "b": 1},
		Cols: []*ColDef{
			{Name: "a", Typ: expressionDefaultIntType()},
			{
				Name: "b",
				Typ:  expressionDefaultIntType(),
				Default: &planpb.Default{Expr: expressionDefaultAdd(
					expressionDefaultCol(0, 0), expressionDefaultInt(1),
				)},
			},
		},
	}
	rowset := &planpb.RowsetData{
		RowCount: 2,
		Cols: []*planpb.ColData{
			{Data: []*planpb.RowsetExpr{
				{Expr: expressionDefaultInt(10)},
				{Expr: expressionDefaultInt(20)},
			}},
			{Data: []*planpb.RowsetExpr{
				{Expr: expressionDefaultAdd(expressionDefaultCol(0, 0), expressionDefaultInt(1))},
				{Expr: expressionDefaultInt(99)},
			}},
		},
	}

	require.NoError(t, expandDefaultExprsInValueScan(
		context.Background(), tableDef, []string{"a", "b"}, rowset,
	))
	// Supplied values remain row-local references so VALUE_SCAN reads the
	// materialized source once; the reference is remapped to the input vector
	// position rather than inlined (which would replay volatile expressions).
	require.Equal(t, []int32{0}, collectRefColPos(rowset.Cols[1].Data[0].Expr))
	require.Equal(t, int32(0), rowset.Cols[1].Data[0].Expr.GetF().GetArgs()[0].GetCol().GetColPos())
	require.Equal(t, int64(99), rowset.Cols[1].Data[1].Expr.GetLit().GetI64Val())
}

func TestExpandDefaultExprsInValueScanRemapsExplicitColumnOrder(t *testing.T) {
	intTyp := expressionDefaultIntType()
	tableDef := &TableDef{
		Name2ColIndex: map[string]int32{"a": 0, "b": 1},
		Cols: []*ColDef{
			{Name: "a", Typ: intTyp},
			{Name: "b", Typ: intTyp},
		},
	}
	// The synthetic VALUE_SCAN vectors follow the explicit INSERT order b,a;
	// the expression is still written in table-column coordinates initially.
	rowset := &planpb.RowsetData{
		RowCount: 1,
		Cols: []*planpb.ColData{
			{Data: []*planpb.RowsetExpr{{Expr: expressionDefaultAdd(
				expressionDefaultCol(0, 0), expressionDefaultInt(1),
			)}}},
			{Data: []*planpb.RowsetExpr{{Expr: expressionDefaultInt(7)}}},
		},
	}
	require.NoError(t, expandDefaultExprsInValueScan(
		context.Background(), tableDef, []string{"b", "a"}, rowset,
	))
	require.Equal(t, int32(1), rowset.Cols[0].Data[0].Expr.GetF().GetArgs()[0].GetCol().GetColPos())
}

func TestValidateDefaultColumnDependenciesCoversInvalidAndSharedGraphs(t *testing.T) {
	ctx := context.Background()
	intTyp := expressionDefaultIntType()
	autoTyp := intTyp
	autoTyp.AutoIncr = true

	tests := []struct {
		name string
		cols []*planpb.ColDef
		want string
	}{
		{
			name: "negative reference",
			cols: []*planpb.ColDef{{
				Name:    "a",
				Typ:     intTyp,
				Default: &planpb.Default{Expr: expressionDefaultCol(-1, 0)},
			}},
			want: "invalid column position -1",
		},
		{
			name: "out of range reference",
			cols: []*planpb.ColDef{{
				Name:    "a",
				Typ:     intTyp,
				Default: &planpb.Default{Expr: expressionDefaultCol(1, 0)},
			}},
			want: "invalid column position 1",
		},
		{
			name: "nil referenced column",
			cols: []*planpb.ColDef{
				{Name: "a", Typ: intTyp, Default: &planpb.Default{Expr: expressionDefaultCol(1, 0)}},
				nil,
			},
			want: "invalid column position 1",
		},
		{
			name: "generated reference",
			cols: []*planpb.ColDef{
				{Name: "a", Typ: intTyp, Default: &planpb.Default{Expr: expressionDefaultCol(1, 0)}},
				{Name: "g", Typ: intTyp, GeneratedCol: &planpb.GeneratedCol{}},
			},
			want: "cannot refer to generated column",
		},
		{
			name: "auto increment reference",
			cols: []*planpb.ColDef{
				{Name: "a", Typ: intTyp, Default: &planpb.Default{Expr: expressionDefaultCol(1, 0)}},
				{Name: "id", Typ: autoTyp},
			},
			want: "cannot refer to auto-increment column",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateDefaultColumnDependencies(ctx, tt.cols)
			require.ErrorContains(t, err, tt.want)
		})
	}

	// A shared dependency must be visited once and then accepted from the
	// second branch. All expression dependencies point backwards, so this is a
	// valid graph rather than a forward-reference rejection.
	shared := []*planpb.ColDef{
		{Name: "base", Typ: intTyp, Default: &planpb.Default{Expr: expressionDefaultInt(1)}},
		{Name: "left", Typ: intTyp, Default: &planpb.Default{Expr: expressionDefaultCol(0, 0)}},
		{Name: "right", Typ: intTyp, Default: &planpb.Default{Expr: expressionDefaultCol(0, 0)}},
		{Name: "top", Typ: intTyp, Default: &planpb.Default{Expr: expressionDefaultAdd(
			expressionDefaultCol(1, 0), expressionDefaultCol(2, 0),
		)}},
	}
	require.NoError(t, validateDefaultColumnDependencies(ctx, shared))
	require.NoError(t, validateDefaultColumnDependencies(ctx, nil))
}

func TestDefaultExprExpanderBoundaryCases(t *testing.T) {
	ctx := context.Background()
	literal := expressionDefaultInt(10)
	expander := newDefaultExprExpander(ctx, func(colIdx int32) (*planpb.Expr, bool) {
		if colIdx == 0 {
			return literal, true
		}
		return nil, false
	})

	nilExpr, err := expander.expandExpr(nil)
	require.NoError(t, err)
	require.Nil(t, nilExpr)

	unresolved := expressionDefaultCol(9, 0)
	got, err := expander.expandExpr(unresolved)
	require.NoError(t, err)
	require.Equal(t, int32(9), got.GetCol().GetColPos())

	withNilCol := &planpb.Expr{
		Typ:  expressionDefaultIntType(),
		Expr: &planpb.Expr_Col{Col: nil},
	}
	got, err = expander.expandExpr(withNilCol)
	require.NoError(t, err)
	require.NotNil(t, got.GetCol())

	outer := expressionDefaultCol(4, 2)
	got, err = expander.expandExpr(outer)
	require.NoError(t, err)
	require.Equal(t, int32(2), got.GetCol().GetRelPos())

	list := &planpb.Expr{
		Typ: expressionDefaultIntType(),
		Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{
			expressionDefaultCol(0, 0),
			outer,
		}}},
	}
	got, err = expander.expandExpr(list)
	require.NoError(t, err)
	require.Equal(t, int64(10), got.GetList().GetList()[0].GetLit().GetI64Val())
	require.Equal(t, int32(2), got.GetList().GetList()[1].GetCol().GetRelPos())

	// The second expansion uses the memoized copy, while an unknown column
	// has no replacement and expandColumn returns nil.
	first, err := expander.expandColumn(0)
	require.NoError(t, err)
	second, err := expander.expandColumn(0)
	require.NoError(t, err)
	require.Equal(t, first, second)
	missing, err := expander.expandColumn(100)
	require.NoError(t, err)
	require.Nil(t, missing)

	require.False(t, exprHasLocalColumnRef(nil))
	require.False(t, exprHasLocalColumnRef(&planpb.Expr{
		Expr: &planpb.Expr_Col{Col: nil},
	}))
	require.False(t, exprHasLocalColumnRef(outer))
	require.True(t, exprHasLocalColumnRef(list))
	require.False(t, exprHasLocalColumnRef(literal))
}

func TestExpandDefaultExprsInValueScanRejectsMalformedInputs(t *testing.T) {
	ctx := context.Background()
	intTyp := expressionDefaultIntType()
	tableDef := &TableDef{
		Name2ColIndex: map[string]int32{"a": 0},
		Cols: []*ColDef{
			{Name: "a", Typ: intTyp},
			{Name: "b", Typ: intTyp},
		},
	}

	require.NoError(t, expandDefaultExprsInValueScan(ctx, nil, []string{"a"}, nil))
	require.NoError(t, expandDefaultExprsInValueScan(ctx, tableDef, nil, &planpb.RowsetData{}))
	require.NoError(t, expandDefaultExprsInValueScan(ctx, tableDef, []string{"a"}, &planpb.RowsetData{
		RowCount: 0,
	}))

	// The fallback lookup is case-insensitive, and rows without local refs
	// take the cheap no-expansion path.
	require.NoError(t, expandDefaultExprsInValueScan(
		ctx, tableDef, []string{"A"}, &planpb.RowsetData{
			RowCount: 1,
			Cols: []*planpb.ColData{{Data: []*planpb.RowsetExpr{{
				Expr: expressionDefaultInt(7),
			}}}},
		},
	))

	bad := &planpb.RowsetData{RowCount: 1}
	err := expandDefaultExprsInValueScan(ctx, tableDef, []string{"missing"}, bad)
	require.ErrorContains(t, err, "does not exist")

	badPositionTable := &TableDef{
		Name2ColIndex: map[string]int32{"bad": -1},
		Cols:          []*ColDef{{Name: "a", Typ: intTyp}},
	}
	require.ErrorContains(t,
		expandDefaultExprsInValueScan(ctx, badPositionTable, []string{"bad"}, &planpb.RowsetData{}),
		"does not exist")

	for _, rowset := range []*planpb.RowsetData{
		{RowCount: 1},
		{RowCount: 1, Cols: []*planpb.ColData{{}}},
		{RowCount: 1, Cols: []*planpb.ColData{{Data: []*planpb.RowsetExpr{nil}}}},
	} {
		require.ErrorContains(t,
			expandDefaultExprsInValueScan(ctx, tableDef, []string{"a"}, rowset),
			"invalid VALUES rowset")
	}

	// A local reference to a non-nullable column without a default exercises
	// the error returned by the default resolver rather than a successful row
	// expansion.
	resolveErrorRowset := &planpb.RowsetData{
		RowCount: 1,
		Cols: []*planpb.ColData{{Data: []*planpb.RowsetExpr{{
			Expr: expressionDefaultCol(1, 0),
		}}}},
	}
	tableDef.Cols[1].Typ.NotNullable = true
	require.ErrorContains(t,
		expandDefaultExprsInValueScan(ctx, tableDef, []string{"a"}, resolveErrorRowset),
		"invalid default value")
}

func TestGetDefaultExprHandlesMissingAndNullableMetadata(t *testing.T) {
	ctx := context.Background()
	intTyp := expressionDefaultIntType()

	_, err := getDefaultExpr(ctx, nil, "")
	require.ErrorContains(t, err, "missing column definition")

	nonNullable := &planpb.ColDef{Name: "required", Typ: planpb.Type{
		Id: int32(types.T_int64), NotNullable: true,
	}}
	_, err = getDefaultExpr(ctx, nonNullable, "")
	require.ErrorContains(t, err, "invalid default value")

	nullable := &planpb.ColDef{Name: "nullable", Typ: intTyp}
	expr, err := getDefaultExpr(ctx, nullable, "")
	require.NoError(t, err)
	require.True(t, expr.GetLit().GetIsnull())
	require.False(t, expr.Typ.NotNullable)

	auto := &planpb.ColDef{Name: "id", Typ: planpb.Type{
		Id: int32(types.T_int64), NotNullable: true, AutoIncr: true,
	}}
	expr, err = getDefaultExpr(ctx, auto, "")
	require.NoError(t, err)
	require.True(t, expr.GetLit().GetIsnull())
	require.False(t, expr.Typ.NotNullable)

	invalidMetadata := &planpb.ColDef{
		Name: "bad",
		Typ:  intTyp,
		Default: &planpb.Default{
			NullAbility: false,
		},
	}
	_, err = getDefaultExpr(ctx, invalidMetadata, "")
	require.ErrorContains(t, err, "invalid default value")

	autoInvalidMetadata := &planpb.ColDef{
		Name: "auto",
		Typ:  planpb.Type{Id: int32(types.T_int64), AutoIncr: true},
		Default: &planpb.Default{
			NullAbility: false,
		},
	}
	expr, err = getDefaultExpr(ctx, autoInvalidMetadata, "")
	require.NoError(t, err)
	require.True(t, expr.GetLit().GetIsnull())

	expr, err = getDefaultExpr(ctx, &planpb.ColDef{
		Name:    "explicit_null",
		Typ:     intTyp,
		Default: &planpb.Default{NullAbility: true},
	}, "")
	require.NoError(t, err)
	require.True(t, expr.GetLit().GetIsnull())

	expr, err = getDefaultExpr(ctx, &planpb.ColDef{
		Name:    "explicit_value",
		Typ:     intTyp,
		Default: &planpb.Default{Expr: expressionDefaultInt(7)},
	}, "")
	require.NoError(t, err)
	require.Equal(t, int64(7), expr.GetLit().GetI64Val())
}

func TestDefaultBinderWithColumnsUsesSourceTypeAndRejectsInvalidNames(t *testing.T) {
	ctx := context.Background()
	sourceTyp := planpb.Type{Id: int32(types.T_int32), Width: 32}
	targetTyp := planpb.Type{Id: int32(types.T_float64)}
	binder := NewDefaultBinderWithColumns(ctx, targetTyp, []*ColDef{
		{Name: "Source", Typ: sourceTyp},
	})

	expr, err := binder.BindColRef(tree.NewUnresolvedColName("source"), 0, true)
	require.NoError(t, err)
	require.Equal(t, sourceTyp, expr.Typ)
	require.Equal(t, int32(0), expr.GetCol().GetColPos())

	qualified := tree.NewUnresolvedName(tree.NewCStr("t", 1), tree.NewCStr("source", 1))
	_, err = binder.BindColRef(qualified, 0, true)
	require.ErrorContains(t, err, "qualified column name")

	_, err = binder.BindColRef(tree.NewUnresolvedColName("missing"), 0, true)
	require.ErrorContains(t, err, "does not exist")
}

func TestDefaultBinderColumnScopes(t *testing.T) {
	ctx := context.Background()
	source := planpb.Type{Id: int32(types.T_int32), Width: 32}
	target := planpb.Type{Id: int32(types.T_varchar), Width: 64}
	cols := []*ColDef{nil, {Name: "First", Typ: source}, {Name: "FIRST", Typ: target}}
	binder := NewDefaultBinderWithColumns(ctx, target, cols)
	expr, err := binder.BindColRef(tree.NewUnresolvedColName("first"), 0, true)
	require.NoError(t, err)
	require.Equal(t, source, expr.Typ)
	require.Equal(t, int32(1), expr.GetCol().ColPos)
	_, err = binder.BindColRef(tree.NewUnresolvedColName("missing"), 0, true)
	require.ErrorContains(t, err, "does not exist")
	require.Nil(t, cols[0])
	require.Equal(t, "First", cols[1].Name)
	require.Equal(t, source, cols[1].Typ)

	for _, empty := range [][]*ColDef{nil, {}} {
		_, err = NewDefaultBinderWithColumns(ctx, target, empty).BindColRef(
			tree.NewUnresolvedColName("missing"), 0, true)
		require.ErrorContains(t, err, "does not exist")
	}

	// SHOW VARIABLES and SHOW COLLATION use names with a common result type.
	expr, err = NewDefaultBinder(ctx, nil, nil, target, []string{"name", "value"}).BindColRef(
		tree.NewUnresolvedColName("VALUE"), 0, true)
	require.NoError(t, err)
	require.Equal(t, target, expr.Typ)
	require.Equal(t, int32(1), expr.GetCol().ColPos)
}

func TestRemapExpressionDefaultsAndReferencesAfterColumnChanges(t *testing.T) {
	ctx := context.Background()
	typ := expressionDefaultIntType()

	shiftColPosInExpr(nil, 1, 1)
	shiftColPosInExpr(&planpb.Expr{
		Typ:  typ,
		Expr: &planpb.Expr_Col{Col: nil},
	}, 1, 1)
	outer := expressionDefaultCol(2, 1)
	shiftColPosInExpr(outer, 1, 1)
	require.Equal(t, int32(2), outer.GetCol().GetColPos())

	newTable := func() *TableDef {
		return &TableDef{Cols: []*ColDef{
			{
				Name: "first",
				Default: &planpb.Default{Expr: expressionDefaultAdd(
					expressionDefaultCol(0, 0), expressionDefaultCol(2, 0),
				)},
			},
			{
				Name:         "generated",
				GeneratedCol: &planpb.GeneratedCol{Expr: expressionDefaultCol(2, 0)},
			},
			{
				Name:    "outer",
				Default: &planpb.Default{Expr: expressionDefaultCol(0, 1)},
			},
		}}
	}

	inserted := newTable()
	remapGeneratedColExprsAfterInsert(inserted, 1)
	require.Equal(t, []int32{0, 3}, collectRefColPos(inserted.Cols[0].Default.Expr))
	require.Equal(t, []int32{3}, collectRefColPos(inserted.Cols[1].GeneratedCol.Expr))
	require.Nil(t, collectRefColPos(inserted.Cols[2].Default.Expr))

	dropped := newTable()
	remapGeneratedColExprsAfterDrop(dropped, 1)
	require.Equal(t, []int32{0, 1}, collectRefColPos(dropped.Cols[0].Default.Expr))
	require.Equal(t, []int32{1}, collectRefColPos(dropped.Cols[1].GeneratedCol.Expr))

	cols := []*ColDef{{Name: "First"}, {Name: "Second"}}
	require.False(t, exprReferencesColumn(nil, "first", cols))
	require.False(t, exprReferencesColumn(expressionDefaultInt(1), "first", cols))
	require.False(t, exprReferencesColumn(&planpb.Expr{
		Expr: &planpb.Expr_Col{Col: nil},
	}, "first", cols))
	require.False(t, exprReferencesColumn(expressionDefaultCol(0, 1), "first", cols))
	require.False(t, exprReferencesColumn(expressionDefaultCol(9, 0), "first", cols))
	require.True(t, exprReferencesColumn(expressionDefaultCol(0, 0), "FIRST", cols))
	require.True(t, exprReferencesColumn(expressionDefaultAdd(
		expressionDefaultInt(1), expressionDefaultCol(1, 0),
	), "second", cols))
	require.False(t, exprReferencesColumn(&planpb.Expr{
		Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{
			expressionDefaultInt(1),
		}}},
	}, "first", cols))

	defaultDependent := &TableDef{
		Cols: []*ColDef{{
			Name:    "value",
			Default: &planpb.Default{Expr: expressionDefaultCol(0, 0)},
		}},
	}
	require.ErrorContains(t,
		checkColumnWithDefaultDependency(ctx, defaultDependent, "value"),
		"depends on it")
	require.NoError(t, checkColumnWithDefaultDependency(ctx, &TableDef{
		Cols: []*ColDef{{Name: "value", Default: &planpb.Default{Expr: expressionDefaultInt(1)}}},
	}, "value"))
}

func TestRemapCTASColumnExpressionsUsesTheirOriginSchema(t *testing.T) {
	typ := expressionDefaultIntType()

	// Explicit target columns are bound in declaration order [a, b, g], but
	// CTAS stores target-only b before the source column a. Both expression
	// kinds must use the final [b, a, g] coordinates.
	a := &planpb.ColDef{Name: "a", Typ: typ}
	b := &planpb.ColDef{
		Name:    "b",
		Typ:     typ,
		Default: &planpb.Default{Expr: expressionDefaultCol(0, 0)},
	}
	g := &planpb.ColDef{
		Name: "g",
		Typ:  typ,
		GeneratedCol: &planpb.GeneratedCol{
			Expr: expressionDefaultCol(1, 0),
		},
	}
	remapCTASColumnExprsToTableOrder(
		[]*ColDef{b, a, g},
		[]*ColDef{a, b, g},
		[]*ColDef{{Name: "a", Typ: typ}},
	)
	require.Equal(t, []int32{1}, collectRefColPos(b.Default.Expr))
	require.Equal(t, []int32{0}, collectRefColPos(g.GeneratedCol.Expr))
	require.NoError(t, validateDefaultColumnDependencies(context.Background(), []*ColDef{b, a, g}))

	// A SELECT-only column inherits a source default whose coordinates are the
	// SELECT output order [a, c]. It must not be remapped using the explicit
	// target schema [x], or c's dependency would incorrectly remain at zero.
	x := &planpb.ColDef{Name: "x", Typ: typ}
	sourceA := &planpb.ColDef{Name: "a", Typ: typ}
	sourceC := &planpb.ColDef{
		Name:    "c",
		Typ:     typ,
		Default: &planpb.Default{Expr: expressionDefaultCol(0, 0)},
	}
	final := []*ColDef{x, sourceA, sourceC}
	remapCTASColumnExprsToTableOrder(
		final,
		[]*ColDef{x},
		[]*ColDef{sourceA, sourceC},
	)
	require.Equal(t, []int32{1}, collectRefColPos(sourceC.Default.Expr))
	require.NoError(t, validateDefaultColumnDependencies(context.Background(), final))
}

func TestRemapCTASSourceDefaultsUsesSourceAndOutputCoordinates(t *testing.T) {
	typ := expressionDefaultIntType()
	b := &planpb.ColDef{
		Name:    "b",
		Typ:     typ,
		Default: &planpb.Default{Expr: expressionDefaultCol(0, 0)},
	}
	cols := []*ColDef{b, {Name: "a", Typ: typ}}
	provenance := []OutputColumnProvenance{
		{State: ProvenanceSingleSource, Source: &SourceColumn{RelPos: 7, ColPos: 1}},
		{State: ProvenanceSingleSource, Source: &SourceColumn{RelPos: 7, ColPos: 0}},
	}
	require.NoError(t, remapCTASSourceDefaultsToOutput(
		context.Background(), cols, provenance, nil,
	))
	require.Equal(t, []int32{1}, collectRefColPos(b.Default.Expr))

	missing := []*ColDef{{
		Name:    "b",
		Typ:     typ,
		Default: &planpb.Default{Expr: expressionDefaultCol(2, 0)},
	}}
	err := remapCTASSourceDefaultsToOutput(context.Background(), missing, provenance[:1], nil)
	require.ErrorContains(t, err, "not in the SELECT output")
}

func TestRemapCTASSourceDefaultsSkipsExplicitTargetOverride(t *testing.T) {
	typ := expressionDefaultIntType()
	cols := []*ColDef{{
		Name:    "b",
		Typ:     typ,
		Default: &planpb.Default{Expr: expressionDefaultCol(0, 0)},
	}}
	provenance := []OutputColumnProvenance{{
		State:  ProvenanceSingleSource,
		Source: &SourceColumn{RelPos: 7, ColPos: 1},
	}}

	// The source default refers to source column 0, which is absent from the
	// SELECT output. An explicit target DEFAULT replaces this metadata before
	// the final TableDef is published, so it must not be rejected here.
	require.NoError(t, remapCTASSourceDefaultsToOutput(
		context.Background(), cols, provenance, map[string]struct{}{"b": {}},
	))
	require.Equal(t, []int32{0}, collectRefColPos(cols[0].Default.Expr))
}

func TestModifyColPositionRemapsChangedColumnDefaults(t *testing.T) {
	ctx := context.Background()
	typ := expressionDefaultIntType()
	tableDef := &planpb.TableDef{Cols: []*planpb.ColDef{
		{Name: "a", Typ: typ},
		{Name: "b", Typ: typ},
		{Name: "c", Typ: typ},
	}}
	oCol := tableDef.Cols[1]
	nCol := &planpb.ColDef{
		Name:    "b",
		Typ:     typ,
		Default: &planpb.Default{Expr: expressionDefaultCol(2, 0)},
	}
	require.NoError(t, modifyColPosition(
		ctx, tableDef, oCol, nCol,
		&tree.ColumnPosition{Typ: tree.ColumnPositionFirst},
	))
	require.Equal(t, []string{"b", "a", "c"}, []string{
		tableDef.Cols[0].Name, tableDef.Cols[1].Name, tableDef.Cols[2].Name,
	})
	// b's DEFAULT(c) was bound before the move. It must still point at c's
	// final position after the old slot is removed and the new slot inserted.
	require.Equal(t, []int32{2}, collectRefColPos(nCol.Default.Expr))
}

func TestModifyColPositionRemapsReferencesToMovedColumn(t *testing.T) {
	typ := expressionDefaultIntType()

	newTable := func(refPos int32) *TableDef {
		return &planpb.TableDef{Cols: []*planpb.ColDef{
			{Name: "a", Typ: typ},
			{
				Name:    "b",
				Typ:     typ,
				Default: &planpb.Default{Expr: expressionDefaultCol(refPos, 0)},
			},
			{Name: "c", Typ: typ},
		}}
	}

	// Moving the referenced first column later is the case missed by a
	// delete-shift plus insert-shift implementation: the reference at oldPos
	// is not included in either shift.
	tableDef := newTable(0)
	require.NoError(t, modifyColPosition(
		context.Background(),
		tableDef,
		tableDef.Cols[0],
		&planpb.ColDef{Name: "a", Typ: typ},
		&tree.ColumnPosition{
			Typ:            tree.ColumnPositionAfter,
			RelativeColumn: tree.NewUnresolvedColName("b"),
		},
	))
	require.Equal(t, []string{"b", "a", "c"}, []string{
		tableDef.Cols[0].Name, tableDef.Cols[1].Name, tableDef.Cols[2].Name,
	})
	require.Equal(t, []int32{1}, collectRefColPos(tableDef.Cols[0].Default.Expr))

	// Moving a later referenced column to FIRST exercises the opposite
	// direction and makes sure all neighbor coordinates are remapped too.
	tableDef = newTable(2)
	require.NoError(t, modifyColPosition(
		context.Background(),
		tableDef,
		tableDef.Cols[2],
		&planpb.ColDef{Name: "c", Typ: typ},
		&tree.ColumnPosition{Typ: tree.ColumnPositionFirst},
	))
	require.Equal(t, []string{"c", "a", "b"}, []string{
		tableDef.Cols[0].Name, tableDef.Cols[1].Name, tableDef.Cols[2].Name,
	})
	require.Equal(t, []int32{0}, collectRefColPos(tableDef.Cols[2].Default.Expr))
}

func TestRemapColumnExprsByPositionRemapsDefaultsAndGeneratedColumns(t *testing.T) {
	typ := expressionDefaultIntType()
	cols := []*ColDef{
		{
			Name:    "b",
			Typ:     typ,
			Default: &planpb.Default{Expr: expressionDefaultCol(0, 0)},
		},
		{
			Name: "a",
			Typ:  typ,
			GeneratedCol: &planpb.GeneratedCol{
				Expr: expressionDefaultCol(2, 0),
			},
		},
		{Name: "c", Typ: typ},
	}
	remapColumnExprsByPosition(cols, map[int32]int32{0: 1, 1: 0, 2: 2})
	require.Equal(t, []int32{1}, collectRefColPos(cols[0].Default.Expr))
	require.Equal(t, []int32{2}, collectRefColPos(cols[1].GeneratedCol.Expr))
}

func TestDefaultDependencyDiscoveryHandlesMissingMetadata(t *testing.T) {
	typ := expressionDefaultIntType()
	tableDef := &planpb.TableDef{
		Name2ColIndex: map[string]int32{"a": 0, "b": 1},
		Cols: []*planpb.ColDef{
			{Name: "a", Typ: typ}, // implicit NULL default; no catalog metadata
			{Name: "b", Typ: typ, Default: &planpb.Default{Expr: expressionDefaultCol(0, 0)}},
		},
	}
	branches := []*multiInsertBranch{{insertColumns: []string{"b"}}}
	columns, err := multiInsertUnionColumnsWithDefaultDependencies(
		context.Background(), branches, tableDef,
	)
	require.NoError(t, err)
	require.Equal(t, []string{"b", "a"}, columns)
}

func TestExpressionDefaultClassification(t *testing.T) {
	require.False(t, isExpressionDefault(nil))
	require.False(t, isExpressionDefault(&planpb.Default{}))
	require.False(t, isExpressionDefault(&planpb.Default{Expr: expressionDefaultInt(1)}))
	require.True(t, isExpressionDefault(&planpb.Default{
		OriginString: "(1)",
		Expr:         expressionDefaultInt(1),
	}))
	require.True(t, isExpressionDefault(&planpb.Default{Expr: expressionDefaultCol(0, 0)}))
	require.True(t, isExpressionDefault(&planpb.Default{
		Expr: expressionDefaultAdd(expressionDefaultInt(1), expressionDefaultInt(2)),
	}))
}
