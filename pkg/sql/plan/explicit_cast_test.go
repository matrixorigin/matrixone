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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestCastHexAsSigned(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want int64
	}{
		{"select cast(0x8fffffffffffffff as signed)", -8070450532247928833},
		{"select cast(0x8fffffffffffffff as signed int)", -8070450532247928833},
		{"select cast(0x8fffffffffffffff as signed integer)", -8070450532247928833},
		{"select convert(0x8fffffffffffffff, signed)", -8070450532247928833},
		{"select convert(0x8fffffffffffffff, signed int)", -8070450532247928833},
		{"select convert(0x8fffffffffffffff, signed integer)", -8070450532247928833},
		{"select cast(+0x8fffffffffffffff as signed)", -8070450532247928833},
		{"select cast(+(0x8fffffffffffffff) as signed int)", -8070450532247928833},
		{"select cast(-0x8000000000000000 as signed)", -9223372036854775808},
		{"select cast(-0x8000000000000000 as signed int)", -9223372036854775808},
		{"select cast(-0x8000000000000000 as signed integer)", -9223372036854775808},
		{"select convert(-0x8000000000000000, signed)", -9223372036854775808},
		{"select convert(-0x8000000000000000, signed int)", -9223372036854775808},
		{"select convert(-0x8000000000000000, signed integer)", -9223372036854775808},
		{"select cast(0x8000000000000000 as signed)", -9223372036854775808},
		{"select cast((0XFFFFFFFFFFFFFFFF) as signed integer)", -1},
		{"select cast((0XFFFFFFFFFFFFFFFF) as signed int)", -1},
		{"select cast(X'FFFFFFFFFFFFFFFE' as signed)", -2},
		{"select cast((-(0x8000000000000000)) as signed)", -9223372036854775808},
		{"select cast(+(-0x8000000000000000) as signed)", -9223372036854775808},
		{"select cast(-(+0x8000000000000000) as signed int)", -9223372036854775808},
		{"select cast(0b1000000000000000000000000000000000000000000000000000000000000000 as signed)", -9223372036854775808},
		{"select cast(-0b1000000000000000000000000000000000000000000000000000000000000000 as signed int)", -9223372036854775808},
		{"select cast(b'1111111111111111111111111111111111111111111111111111111111111111' as signed integer)", -1},
	} {
		q := mustPlanSQL(t, tc.sql).GetQuery()
		result := q.Nodes[q.Steps[0]].ProjectList[0]
		require.Equal(t, int32(types.T_int64), result.Typ.Id, tc.sql)
		require.Equal(t, int32(64), result.Typ.Width, tc.sql)
		require.True(t, result.Typ.NotNullable, tc.sql)
		require.NotNil(t, result.GetLit(), tc.sql)
		require.Equal(t, tc.want, result.GetLit().GetI64Val(), tc.sql)
	}
}

func TestCastHexAsSignedBoundariesAndControls(t *testing.T) {
	mock := newTestOptimizer(t)
	proc := mock.CurrentContext().GetProcess()
	assertOutOfRange := func(ctx CompilerContext, sql string) {
		t.Helper()
		stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
		require.NoError(t, err, sql)
		defer stmt.Free()
		p, err := BuildPlan(ctx, stmt, false, nil)
		if err != nil {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%s: %v", sql, err)
			return
		}
		q := p.GetQuery()
		result := q.Nodes[q.Steps[0]].ProjectList[0]
		require.Nil(t, result.GetLit(), "%s should not fold to a literal", sql)
		executor, err := colexec.NewExpressionExecutor(proc, result)
		require.NoError(t, err, sql)
		defer executor.Free()
		_, err = executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), "%s: %v", sql, err)
	}

	for _, sql := range []string{
		"select cast(-0x8000000000000001 as signed)",
		"select cast(-0x8000000000000001 as signed int)",
		"select convert(-0x8000000000000001, signed integer)",
		"select cast(-0xffffffffffffffff as signed)",
		"select cast(--0x8000000000000000 as signed)",
		"select cast(0x10000000000000000 as signed)",
		"select cast(0x008000000000000000 as signed)",
		"select cast(X'11111111111111111111111111' as signed)",
		"select cast(0b10000000000000000000000000000000000000000000000000000000000000000 as signed)",
		"select cast(-0b1000000000000000000000000000000000000000000000000000000000000001 as signed)",
		"select cast(0x8fffffffffffffff as bigint)",
		"select cast(0x8fffffffffffffff as int)",
		"select cast(0x8fffffffffffffff as integer)",
	} {
		assertOutOfRange(mock.CurrentContext(), sql)
	}

	// Historical persisted radix binding keeps rejecting high-bit hex literals.
	legacyCtx := mock.CurrentContext()
	origCtx := legacyCtx.GetContext()
	legacyCtx.SetContext(function.WithPersistedRadixBinding(origCtx, true))
	assertOutOfRange(legacyCtx, "select cast(0x8fffffffffffffff as signed)")
	legacyCtx.SetContext(origCtx)

	// In-range positive/negative hex literals and unsigned target stay intact.
	evalInt64 := func(expr *Expr) int64 {
		t.Helper()
		executor, err := colexec.NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()
		vec, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
		return vector.GetFixedAtNoTypeCheck[int64](vec, 0)
	}
	evalUint64 := func(expr *Expr) uint64 {
		t.Helper()
		executor, err := colexec.NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()
		vec, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
		return vector.GetFixedAtNoTypeCheck[uint64](vec, 0)
	}
	q := mustPlanSQL(t, "select cast(0x7fffffffffffffff as signed), cast(-0x7fffffffffffffff as signed), cast(0x8fffffffffffffff as unsigned)").GetQuery()
	proj := q.Nodes[q.Steps[0]].ProjectList
	require.Len(t, proj, 3)
	require.Equal(t, int64(0x7fffffffffffffff), evalInt64(proj[0]))
	require.Equal(t, int64(-0x7fffffffffffffff), evalInt64(proj[1]))
	require.Equal(t, uint64(0x8fffffffffffffff), evalUint64(proj[2]))
}

func TestIsSignedCastTarget(t *testing.T) {
	tests := []struct {
		name string
		typ  tree.InternalType
		want bool
	}{
		{name: "signed", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "signed"}, want: true},
		{name: "signed upper", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "SIGNED"}, want: true},
		{name: "signed integer", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "integer"}, want: true},
		{name: "signed int", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "int"}, want: true},
		{name: "signed int upper", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "INT"}, want: true},
		{name: "bigint", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "bigint"}},
		{name: "int8", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "int8"}},
		{name: "int 32", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONG), FamilyString: "int"}},
		{name: "integer 32", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONG), FamilyString: "integer"}},
		{name: "unsigned", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), Unsigned: true}},
		{name: "unsigned integer", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "integer", Unsigned: true}},
		{name: "unsigned int", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "int", Unsigned: true}},
		{name: "bigint unsigned", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "bigint", Unsigned: true}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tree.IsSignedCastTarget(&tree.T{InternalType: tc.typ}))
		})
	}
}

func TestSignedCastResultHeadings(t *testing.T) {
	ctx := newDateFormatCompilerContext(t)
	q := mustPlanWithContext(t, context.Background(), ctx, `select
		cast(date_format(col2, '%Y') as signed integer),
		cast(time_format(time_col, '%H') as signed int),
		cast(1 as signed int), cast(2 as signed integer), cast(3 as signed)
		from time01`).GetQuery()
	require.Equal(t, []string{
		"cast(date_format(col2, '%Y') as integer)",
		"cast(time_format(time_col, '%H') as int)",
		"cast(1 as int)", "cast(2 as integer)", "cast(3 as signed)",
	}, q.Headings)

	// A view needs both an executable cast and the original implicit name.
	stmt := mustParseStmt(t, context.Background(), "select cast(1 as signed int)")
	defer stmt.Free()
	view := tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithViewDefinition())
	require.Contains(t, view, "cast(1 as signed int) as `cast(1 as int)`")
}

func TestCastSignedGeneratedColumnShowCreateRoundTrip(t *testing.T) {
	mock := newTestOptimizer(t)
	origDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE signed_hex_gen_rt (
		v TIME(6),
		id INT PRIMARY KEY,
		g_time_int BIGINT GENERATED ALWAYS AS (CAST(v AS SIGNED INT)) STORED,
		g_time_integer BIGINT GENERATED ALWAYS AS (CAST(v AS SIGNED INTEGER)) VIRTUAL,
		g_si BIGINT GENERATED ALWAYS AS (CAST(0xffffffffffffffff AS SIGNED INTEGER)) STORED,
		g_binary BIGINT GENERATED ALWAYS AS (CAST(_binary 0xffffffffffffffff AS SIGNED)) VIRTUAL,
		g_sint BIGINT GENERATED ALWAYS AS (CAST(0x8fffffffffffffff AS SIGNED INT)) VIRTUAL,
		g_conv_min BIGINT GENERATED ALWAYS AS (CONVERT(-0x8000000000000000, SIGNED INTEGER)) STORED,
		g_conv_int BIGINT GENERATED ALWAYS AS (CONVERT(0xfffffffffffffffe, SIGNED INT)) VIRTUAL,
		g_int32 INT GENERATED ALWAYS AS (CAST(1 AS INTEGER)) STORED,
		g_bare_int INT GENERATED ALWAYS AS (CAST(1 AS INT)) STORED,
		g_bigint BIGINT GENERATED ALWAYS AS (CAST(1 AS BIGINT)) STORED,
		g_unsigned BIGINT UNSIGNED GENERATED ALWAYS AS (CAST(0xffffffffffffffff AS UNSIGNED)) STORED
	)`)
	require.NoError(t, err)

	emittedDDL, _, err := constructCreateTableSQL(
		&mock.ctxt, origDef, nil, true, nil, true, nil,
		false, "", nil, nil, nil,
	)
	require.NoError(t, err)

	require.Contains(t, emittedDDL, "GENERATED ALWAYS AS (cast(0xffffffffffffffff as signed integer)) STORED")
	require.Contains(t, emittedDDL, "GENERATED ALWAYS AS (cast(_binary 0xffffffffffffffff as signed)) VIRTUAL")
	require.Contains(t, emittedDDL, "GENERATED ALWAYS AS (cast(0x8fffffffffffffff as signed int)) VIRTUAL")
	require.Contains(t, emittedDDL, "GENERATED ALWAYS AS (cast(-0x8000000000000000 as signed integer)) STORED")
	require.Contains(t, emittedDDL, "GENERATED ALWAYS AS (cast(0xfffffffffffffffe as signed int)) VIRTUAL")
	require.Contains(t, emittedDDL, "GENERATED ALWAYS AS (cast(1 as integer)) STORED")
	require.Contains(t, emittedDDL, "GENERATED ALWAYS AS (cast(1 as int)) STORED")
	require.Contains(t, emittedDDL, "GENERATED ALWAYS AS (cast(1 as bigint)) STORED")
	require.Contains(t, emittedDDL, "GENERATED ALWAYS AS (cast(0xffffffffffffffff as unsigned)) STORED")

	reboundDef, err := buildTestCreateTableStmt(mock, emittedDDL)
	require.NoError(t, err)

	findCol := func(def *TableDef, name string) *ColDef {
		t.Helper()
		for _, col := range def.Cols {
			if col.Name == name {
				return col
			}
		}
		t.Fatalf("column %s not found", name)
		return nil
	}

	for _, tc := range []struct {
		name string
		want int64
	}{
		{"g_si", -1},
		{"g_sint", -8070450532247928833},
		{"g_conv_min", -9223372036854775808},
		{"g_conv_int", -2},
	} {
		origCol := findCol(origDef, tc.name)
		reboundCol := findCol(reboundDef, tc.name)
		require.Equal(t, origCol.Typ, reboundCol.Typ, tc.name)
		require.Equal(t, origCol.GeneratedCol.IsStored, reboundCol.GeneratedCol.IsStored, tc.name)
		require.Equal(t, origCol.GeneratedCol.OriginString, reboundCol.GeneratedCol.OriginString, tc.name)
		require.Equal(t, origCol.GeneratedCol.Expr.Typ, reboundCol.GeneratedCol.Expr.Typ, tc.name)
		require.Equal(t, tc.want, origCol.GeneratedCol.Expr.GetLit().GetI64Val(), tc.name)
		require.Equal(t, tc.want, reboundCol.GeneratedCol.Expr.GetLit().GetI64Val(), tc.name)
	}

	for _, name := range []string{"g_int32", "g_bare_int", "g_bigint", "g_unsigned"} {
		origCol := findCol(origDef, name)
		reboundCol := findCol(reboundDef, name)
		require.Equal(t, origCol.Typ, reboundCol.Typ, name)
		require.Equal(t, origCol.GeneratedCol.OriginString, reboundCol.GeneratedCol.OriginString, name)
		require.Equal(t, origCol.GeneratedCol.Expr.Typ, reboundCol.GeneratedCol.Expr.Typ, name)
	}

	// SIGNED INT truncates TIME, while SIGNED INTEGER rounds it. Exercise
	// the bound column expressions on both sides of the replay boundary.
	proc := mock.CurrentContext().GetProcess()
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = vector.NewVec(types.T_time.ToTypeWithScale(6), proc.Mp())
	values := []types.Time{
		types.TimeFromClock(false, 12, 34, 56, 499999),
		types.TimeFromClock(false, 12, 34, 56, 500000),
		types.TimeFromClock(false, 12, 34, 56, 600000),
	}
	require.NoError(t, vector.AppendFixedList(input.Vecs[0], values, nil, proc.Mp()))
	input.SetRowCount(len(values))
	checkValues := func(def *TableDef, name string, want []int64) {
		t.Helper()
		expr := findCol(def, name).GeneratedCol.Expr
		exec, err := colexec.NewExpressionExecutor(proc, expr)
		require.NoError(t, err, name)
		defer exec.Free()
		out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err, name)
		require.Equal(t, len(want), out.Length(), name)
		require.False(t, out.HasNull(), name)
		for row, value := range want {
			require.Equal(t, value, vector.GetFixedAtNoTypeCheck[int64](out, row), name)
		}
	}
	for _, def := range []*TableDef{origDef, reboundDef} {
		checkValues(def, "g_time_int", []int64{123456, 123456, 123456})
		checkValues(def, "g_time_integer", []int64{123456, 123457, 123457})
		// Identical bytes, different SQL operands. A lost introducer yields -1.
		checkValues(def, "g_binary", []int64{0, 0, 0})
		checkValues(def, "g_si", []int64{-1, -1, -1})
	}
}

func TestTemporalIntegerCastWrapperPolicy(t *testing.T) {
	ctx := context.Background()
	temporal := types.T_datetime.ToTypeWithScale(6)
	target := types.T_int64.ToType()
	column := &Expr{Typ: makePlan2Type(&temporal), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1}}}
	cast, err := appendSyntaxExplicitCastBeforeExpr(ctx, makePlan2StringConstExprWithType("2024-02-29 23:59:59.500000"), column.Typ)
	require.NoError(t, err)
	condition := &Expr{Typ: makeSimplePlan2Type(types.T_bool), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 2}}}
	for _, name := range []string{"if", "case"} {
		t.Run(name, func(t *testing.T) {
			source := mustBindFunction(t, ctx, name, []*Expr{condition, column, cast})
			converted, err := appendExplicitCastBeforeExpr(ctx, source, makePlan2Type(&target))
			require.NoError(t, err)
			require.Equal(t, source.GetF().Func.ObjName, converted.GetF().Func.ObjName)
			require.Same(t, condition, converted.GetF().Args[0], "do not duplicate or convert the selector condition")
			for i, want := range []int32{1, function.TemporalCastIntegerOverload} {
				_, id := function.DecodeOverloadID(converted.GetF().Args[i+1].GetF().Func.Obj)
				require.Equal(t, want, id, "the column branch must not inherit its CAST sibling's policy")
			}
			require.Equal(t, int32(types.T_int64), converted.Typ.Id)
		})
	}
	for _, name := range []string{"coalesce", "least", "greatest"} {
		source := mustBindFunction(t, ctx, name, []*Expr{column, cast})
		converted, err := appendExplicitCastBeforeExpr(ctx, source, makePlan2Type(&target))
		require.NoError(t, err)
		_, id := function.DecodeOverloadID(converted.GetF().Func.Obj)
		require.Equal(t, function.TemporalCastIntegerOverload, id, name)
	}
}

func TestTemporalIntegerCastGuardedLiftProof(t *testing.T) {
	ctx := context.Background()
	temporal := types.T_datetime.ToTypeWithScale(6)
	target := types.T_int64.ToType()
	column := &Expr{Typ: makePlan2Type(&temporal), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 1}}}
	random := mustBindFunction(t, ctx, "rand", nil)
	condition := mustBindFunction(t, ctx, "<", []*Expr{random, makePlan2Float64ConstExprWithType(0.5)})
	unstable := mustBindFunction(t, ctx, "if", []*Expr{condition, column, column})
	for _, tc := range []struct {
		name   string
		source *Expr
		unsafe bool
	}{
		{"stored_input", column, false},
		{"volatile_input", unstable, true},
		{"diagnostic_input", makePlan2StringConstExprWithType("2024-02-29 23:59:59.500000"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, err := appendSyntaxExplicitCastBeforeExpr(ctx, tc.source, column.Typ)
			require.NoError(t, err)
			converted, err := appendExplicitCastBeforeExpr(ctx, source, makePlan2Type(&target))
			require.NoError(t, err)
			require.True(t, isTemporalIntegerPolicyCast(converted))
			require.True(t, containsVolatileFunction(converted), "folding/index admission must remain conservative")
			require.Equal(t, tc.unsafe, containsVolatileFunctionImpl(converted, true), "guarded lifting must still reject effects in inputs")
		})
	}
}

func TestTemporalIntegerCastFilteredCorrelation(t *testing.T) {
	for _, projection := range []string{"l_shipdate", "cast(l_shipdate as datetime(6))", "least(l_shipdate,l_shipdate)", "if(l_orderkey=1,l_shipdate,cast(l_shipdate as datetime(6)))"} {
		for _, target := range []string{"signed", "unsigned"} {
			t.Run(projection+"/"+target, func(t *testing.T) {
				opt := newTestOptimizer(t)
				ctx := opt.CurrentContext().(*MockCompilerContext)
				col := ctx.tables["lineitem"].Cols[ctx.tables["lineitem"].Name2ColIndex["l_shipdate"]]
				col.Typ.Id, col.Typ.Scale = int32(types.T_datetime), 6
				_, err := runOneStmt(opt, t, "select cast((select "+projection+" where l_orderkey=1) as "+target+") from lineitem")
				require.NoError(t, err, "filtered correlation must retain its projection contract before decorrelation")
			})
		}
	}
}

func TestTemporalIntegerCastDecorrelationExits(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		dependent bool
	}{
		{"direct", "select cast(cast(l_shipdate as datetime(6)) as signed) from lineitem", false},
		{"scalar", "select cast((select cast(l_shipdate as datetime(6))) as signed) from lineitem", false},
		{"inner_on", "select a.l_orderkey from lineitem a join lineitem b on cast((select cast(a.l_shipdate as datetime(6))) as signed)=b.l_orderkey", false},
		{"left_on", "select b.l_orderkey from lineitem a left join lineitem b on cast((select cast(a.l_shipdate as datetime(6))) as signed)=b.l_orderkey", false},
		{"right_on", "select a.l_orderkey from lineitem a right join lineitem b on a.l_orderkey=cast((select cast(b.l_shipdate as datetime(6))) as signed)", false},
		{"deep", "select cast((select (select cast(l_shipdate as datetime(6)))) as signed) from lineitem", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newTestOptimizer(t)
			ctx := opt.CurrentContext().(*MockCompilerContext)
			col := ctx.tables["lineitem"].Cols[ctx.tables["lineitem"].Name2ColIndex["l_shipdate"]]
			col.Typ.Id, col.Typ.Scale = int32(types.T_datetime), 6
			p := mustPlan(t, opt, tc.sql)
			found := false
			require.NoError(t, planpb.WalkQueryNodes(p.GetQuery(), func(_ int32, n *planpb.Node) error {
				return planpb.VisitExpressionsInOwner(n, func(e *Expr) error {
					return planpb.VisitExprTree(e, func(e *Expr) error {
						if f := e.GetF(); f != nil && f.Func != nil {
							id, overload := function.DecodeOverloadID(f.Func.Obj)
							found = found || id == function.CAST && overload == function.TemporalCastIntegerOverload
						}
						return nil
					})
				})
			}))
			require.True(t, found, "every decorrelation exit must retain the producer's integer protocol")
			if tc.dependent {
				require.NotNil(t, p.GetQuery().Correlation)
				require.NoError(t, p.GetQuery().ValidateCorrelation())
				for _, program := range p.GetQuery().Correlation.Programs {
					require.Equal(t, int32(types.T_int64), program.OutputTypes[0].Id)
				}
			}
		})
	}
}

func TestTemporalIntegerCastMaterializedCorrelation(t *testing.T) {
	opt := newTestOptimizer(t)
	ctx := opt.CurrentContext().(*MockCompilerContext)
	col := ctx.tables["lineitem"].Cols[ctx.tables["lineitem"].Name2ColIndex["l_shipdate"]]
	col.Typ.Id, col.Typ.Scale = int32(types.T_datetime), 6
	p := mustPlan(t, opt, "select cast((select distinct cast(l_shipdate as datetime(6))) as signed) from lineitem")
	require.NotNil(t, p.GetQuery().Correlation, "the final integer projection must not be lost during lifting")
	require.NoError(t, p.GetQuery().ValidateCorrelation())
	for _, program := range p.GetQuery().Correlation.Programs {
		require.Equal(t, int32(types.T_int64), program.OutputTypes[0].Id)
	}
	found := false
	for _, node := range p.GetQuery().Nodes {
		for _, key := range node.GroupBy {
			found = found || key.Typ.Id == int32(types.T_datetime)
		}
	}
	require.True(t, found, "DISTINCT must retain the original temporal domain before integer conversion")
}

func TestTemporalIntegerCastAliasPreservesScalarOutput(t *testing.T) {
	for _, tc := range []namedSQL{
		{"literal", "select (select cast('2024-02-29 23:59:59.500000' as datetime(6))) as d order by cast(d as signed)"},
		{"correlated", "select (select cast(l_shipdate as datetime(6))) as d from lineitem order by cast(d as signed)"},
		{"dependent", "select (select (select cast(l_shipdate as datetime(6)))) as d from lineitem order by cast(d as signed)"},
		{"wrapped", "select coalesce((select cast(l_shipdate as datetime(6))),null) as d from lineitem order by cast(d as signed)"},
		{"consumers", "select (select cast(l_shipdate as datetime(6))) as d from lineitem order by cast(d as signed),cast(d as unsigned)"},
		{"having", "select (select cast(l_shipdate as datetime(6))) as d from lineitem having cast(d as signed)>0 order by cast(d as unsigned)"},
		{"having_wrapped", "select coalesce((select cast(l_shipdate as datetime(6))),null) as d from lineitem having cast(d as signed)>0 order by cast(d as unsigned)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opt := newTestOptimizer(t)
			ctx := opt.CurrentContext().(*MockCompilerContext)
			col := ctx.tables["lineitem"].Cols[ctx.tables["lineitem"].Name2ColIndex["l_shipdate"]]
			col.Typ.Id, col.Typ.Scale = int32(types.T_datetime), 6
			ctx.SetSqlModeOverride("")
			p := mustPlan(t, opt, tc.sql)
			q := p.GetQuery()
			result := q.Nodes[q.Steps[0]].ProjectList[0]
			require.Equal(t, int32(types.T_datetime), result.Typ.Id, "sort/filter consumers must not rewrite a published scalar producer")
			require.Equal(t, int32(6), result.Typ.Scale)
			if q.Correlation != nil {
				require.NoError(t, q.ValidateCorrelation())
			}
		})
	}
}

func TestTemporalIntegerCastScalarProjectionPolicy(t *testing.T) {
	opt := newTestOptimizer(t)
	p := mustPlan(t, opt, "select cast((select cast('2024-02-29 23:59:59.500000' as datetime(6))) as signed)")
	found := false
	var visit func(*Expr)
	visit = func(expr *Expr) {
		if fn := expr.GetF(); fn != nil {
			id, overload := function.DecodeOverloadID(fn.Func.Obj)
			found = found || id == function.CAST && overload == function.TemporalCastIntegerOverload
			for _, arg := range fn.Args {
				visit(arg)
			}
		}
	}
	for _, node := range p.GetQuery().Nodes {
		for _, expr := range node.ProjectList {
			visit(expr)
		}
	}
	require.True(t, found, "the scalar projection must retain the CAST result's integer protocol")
}

func TestTemporalIntegerCastPreservesNestedCastPolicy(t *testing.T) {
	for _, temporal := range []types.T{types.T_datetime, types.T_time, types.T_timestamp} {
		for _, target := range []types.T{types.T_int64, types.T_uint64} {
			t.Run(temporal.String()+"/"+target.String(), func(t *testing.T) {
				ctx := context.Background()
				temporalType := temporal.ToTypeWithScale(6)
				integerType := target.ToType()
				inner, err := appendSyntaxExplicitCastBeforeExpr(ctx,
					makePlan2StringConstExprWithType("2024-02-29 23:59:59.500000"), makePlan2Type(&temporalType))
				require.NoError(t, err)
				outer, err := appendExplicitCastBeforeExpr(ctx, inner, makePlan2Type(&integerType))
				require.NoError(t, err)
				_, overload := function.DecodeOverloadID(outer.GetF().Func.Obj)
				require.Equal(t, function.TemporalCastIntegerOverload, overload, "the integer policy must retain the nested CAST source")
				wire, err := outer.Marshal()
				require.NoError(t, err)
				decoded := &Expr{}
				require.NoError(t, decoded.Unmarshal(wire))
				for _, expr := range []*Expr{decoded, DeepCopyExpr(decoded)} {
					_, id := function.DecodeOverloadID(expr.GetF().Func.Obj)
					require.Equal(t, overload, id)
					impl, err := function.GetFunctionById(ctx, expr.GetF().Func.Obj)
					require.NoError(t, err)
					require.True(t, impl.IsVolatile(), "SQL mode must be resolved at execution, not frozen by folding")
					require.True(t, isExplicitPreparedCast(expr))
				}
				// A typed value without the nested CAST keeps the storage-value policy.
				value := DeepCopyExpr(inner)
				value.Expr = &planpb.Expr_Col{Col: &planpb.ColRef{RelPos: 0, ColPos: 0}}
				control, err := appendExplicitCastBeforeExpr(ctx, value, makePlan2Type(&integerType))
				require.NoError(t, err)
				_, id := function.DecodeOverloadID(control.GetF().Func.Obj)
				require.EqualValues(t, 1, id)
			})
		}
	}
}

func TestExplicitCastProvenanceUsesLegacyOverload(t *testing.T) {
	ctx := context.Background()
	source := makePlan2StringConstExprWithType("1")
	targetType := types.T_int64.ToType()
	target := makePlan2TypeValue(&targetType)

	ordinary, err := appendCastBeforeExpr(ctx, DeepCopyExpr(source), target)
	require.NoError(t, err)
	explicit, err := appendExplicitCastBeforeExpr(ctx, DeepCopyExpr(source), target)
	require.NoError(t, err)
	syntaxExplicit, err := appendSyntaxExplicitCastBeforeExpr(ctx, DeepCopyExpr(source), target)
	require.NoError(t, err)

	ordinaryFunction := ordinary.GetF().GetFunc()
	explicitFunction := explicit.GetF().GetFunc()
	syntaxExplicitFunction := syntaxExplicit.GetF().GetFunc()
	require.Equal(t, "cast", ordinaryFunction.GetObjName())
	require.Equal(t, "cast", explicitFunction.GetObjName())
	require.Equal(t, "cast", syntaxExplicitFunction.GetObjName())
	_, ordinaryOverload := function.DecodeOverloadID(ordinaryFunction.GetObj())
	_, explicitOverload := function.DecodeOverloadID(explicitFunction.GetObj())
	_, syntaxExplicitOverload := function.DecodeOverloadID(syntaxExplicitFunction.GetObj())
	require.Equal(t, int32(0), ordinaryOverload)
	require.Equal(t, int32(1), explicitOverload)
	require.Equal(t, int32(0), syntaxExplicitOverload,
		"syntax provenance must not allocate a wire-visible function overload")
	require.True(t, syntaxExplicit.GetF().GetSyntaxExplicitCast())
	_, err = function.GetFunctionById(ctx, syntaxExplicitFunction.GetObj())
	require.NoError(t, err, "the expression must execute on the legacy CAST registry")

	wire, err := syntaxExplicit.Marshal()
	require.NoError(t, err)
	roundTrip := &Expr{}
	require.NoError(t, roundTrip.Unmarshal(wire))
	require.True(t, roundTrip.GetF().GetSyntaxExplicitCast())
	_, roundTripOverload := function.DecodeOverloadID(roundTrip.GetF().GetFunc().GetObj())
	require.Equal(t, int32(0), roundTripOverload)
	require.True(t, DeepCopyExpr(roundTrip).GetF().GetSyntaxExplicitCast())
}

func TestTypedDateExplicitCastRetainsProtocolAndNullabilityAfterSerialization(t *testing.T) {
	for _, sourceType := range []types.T{types.T_date, types.T_datetime} {
		t.Run(sourceType.String(), func(t *testing.T) {
			opt := newTestOptimizer(t)
			ctx := opt.CurrentContext().(*MockCompilerContext)
			source := ctx.tables["lineitem"].Cols[ctx.tables["lineitem"].Name2ColIndex["l_shipdate"]]
			source.Typ.Id = int32(sourceType)
			source.Typ.NotNullable = true
			p := mustPlan(t, opt, "select cast(l_shipdate as date) from lineitem")
			expr := findPlanFunctionExpr(p, "cast")
			require.NotNil(t, expr)
			_, overload := function.DecodeOverloadID(expr.GetF().Func.Obj)
			require.Equal(t, int32(1), overload)
			require.True(t, expr.GetF().GetSyntaxExplicitCast())
			require.False(t, expr.Typ.NotNullable)
			require.False(t, expr.GetF().Args[1].Typ.NotNullable)
			wire, err := expr.Marshal()
			require.NoError(t, err)
			decoded := &Expr{}
			require.NoError(t, decoded.Unmarshal(wire))
			decoded.GetF().SyntaxExplicitCast = false // old serialized CAST1 has no syntax provenance
			for _, candidate := range []*Expr{decoded, DeepCopyExpr(decoded)} {
				floor, err := RequiredPersistedExpressionProtocolVersion(candidate)
				require.NoError(t, err)
				require.Equal(t, defines.MORPCVersion98, floor)
				require.False(t, candidate.Typ.NotNullable)
			}
		})
	}
}

func TestHexExplicitRealCastUsesTruncatingOverload(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		source     *Expr
		target     types.Type
		overloadID int32
	}{
		{
			name:       "float32",
			source:     MakePlan2Float64ConstExprWithType(15.5),
			target:     types.T_float32.ToType(),
			overloadID: function.HexExplicitFloat32Overload,
		},
		{
			name:       "float64",
			source:     MakePlan2Float64ConstExprWithType(15.5),
			target:     types.T_float64.ToType(),
			overloadID: function.HexExplicitFloat64Overload,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			explicit, err := appendExplicitCastBeforeExpr(
				ctx, tc.source, makePlan2TypeValue(&tc.target))
			require.NoError(t, err)
			hexExpr := mustBindFunction(t, ctx, "hex", []*Expr{explicit})
			_, overloadID := function.DecodeOverloadID(hexExpr.GetF().GetFunc().GetObj())
			require.Equal(t, int32(2), overloadID)
			conversion := hexExpr.GetF().Args[0]
			_, conversionID := function.DecodeOverloadID(conversion.GetF().Func.Obj)
			require.Equal(t, function.TruncatedIntegerArgumentCastOverload, conversionID)
			require.Same(t, explicit, conversion.GetF().Args[0])
			_, err = function.GetFunctionById(ctx, function.EncodeOverloadID(function.HEX, tc.overloadID))
			require.NoError(t, err, "legacy explicit REAL identities remain executable")
		})
	}

	ordinary := mustBindFunction(t, ctx, "hex", []*Expr{MakePlan2Float64ConstExprWithType(15.5)})
	_, overloadID := function.DecodeOverloadID(ordinary.GetF().GetFunc().GetObj())
	require.Equal(t, int32(2), overloadID)
	_, conversionID := function.DecodeOverloadID(ordinary.GetF().Args[0].GetF().Func.Obj)
	require.Equal(t, function.IntegerArgumentCastOverload, conversionID)
}

func TestCharComparisonUsesDedicatedCastOverload(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		name string
	}{
		{name: "="},
		{name: "<=>"},
		{name: "!="},
		{name: "<>"},
		{name: "<"},
		{name: "<="},
		{name: ">"},
		{name: ">="},
	} {
		t.Run(test.name, func(t *testing.T) {
			left := makePlan2StringConstExprWithType("MO      ")
			leftType := types.New(types.T_char, 8, 0)
			left.Typ = makePlan2Type(&leftType)
			args := []*Expr{left, makePlan2StringConstExprWithType("MO")}
			comparison := mustBindFunction(t, ctx, test.name, args)
			leftCast := comparison.GetF().GetArgs()[0].GetF()
			require.NotNil(t, leftCast)
			require.Equal(t, "cast", leftCast.GetFunc().GetObjName())
			_, overload := function.DecodeOverloadID(leftCast.GetFunc().GetObj())
			require.Equal(t, int32(2), overload)
		})
	}
}

func TestPromotedCharComparisonUsesDedicatedCastOverload(t *testing.T) {
	ctx := context.Background()
	charType := types.New(types.T_char, 8, 0)
	varcharType := types.New(types.T_varchar, 8, 0)
	charValue := makePlan2StringConstExprWithType("MO      ")
	charValue.Typ = makePlan2Type(&charType)
	varcharValue := makePlan2StringConstExprWithType("MO")
	varcharValue.Typ = makePlan2Type(&varcharType)

	promoted := mustBindFunction(t, ctx, "coalesce", []*Expr{charValue, varcharValue})
	require.True(t, hasPadSpaceStringProvenance(promoted), promoted.String())
	comparison := mustBindFunction(t, ctx, "=", []*Expr{promoted, makePlan2StringConstExprWithType("MO")})

	leftCast := comparison.GetF().GetArgs()[0].GetF()
	require.NotNil(t, leftCast)
	require.Equal(t, "cast", leftCast.GetFunc().GetObjName())
	_, overload := function.DecodeOverloadID(leftCast.GetFunc().GetObj())
	require.Equal(t, int32(2), overload)
}

func TestValueSelectingPromotedCharComparisonUsesDedicatedCastOverload(t *testing.T) {
	ctx := context.Background()
	charType := types.New(types.T_char, 8, 0)
	varcharType := types.New(types.T_varchar, 8, 0)

	for _, tc := range []struct {
		name string
		fn   string
	}{
		{name: "case", fn: "case"},
		{name: "if", fn: "if"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			charValue := makePlan2StringConstExprWithType("MO      ")
			charValue.Typ = makePlan2Type(&charType)
			varcharValue := makePlan2StringConstExprWithType("MO")
			varcharValue.Typ = makePlan2Type(&varcharType)
			promoted := mustBindFunction(t, ctx, tc.fn, []*Expr{
				makePlan2BoolConstExprWithType(true), charValue, varcharValue,
			})
			require.True(t, hasPadSpaceStringProvenance(promoted), promoted.String())
			comparison := mustBindFunction(t, ctx, "=", []*Expr{promoted, makePlan2StringConstExprWithType("MO")})

			leftCast := comparison.GetF().GetArgs()[0].GetF()
			require.NotNil(t, leftCast)
			_, overload := function.DecodeOverloadID(leftCast.GetFunc().GetObj())
			require.Equal(t, int32(2), overload)
		})
	}
}

func TestSetOperationCharCastUsesDedicatedOverload(t *testing.T) {
	ctx := context.Background()
	sourceType := types.New(types.T_char, 4, 0)
	targetType := types.New(types.T_char, 8, 0)
	source := makePlan2StringConstExprWithType("MO")
	source.Typ = makePlan2Type(&sourceType)

	cast, err := appendSetOperationCastBeforeExpr(ctx, source, makePlan2TypeValue(&targetType))
	require.NoError(t, err)
	require.Equal(t, "cast", cast.GetF().GetFunc().GetObjName())
	_, overload := function.DecodeOverloadID(cast.GetF().GetFunc().GetObj())
	require.Equal(t, int32(3), overload)
}

func TestUseExplicitCastOverload(t *testing.T) {
	tests := []struct {
		name string
		typ  tree.InternalType
		want bool
	}{
		{name: "signed", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "signed"}, want: true},
		{name: "signed integer", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "integer"}, want: true},
		{name: "unsigned", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), Unsigned: true}, want: true},
		{name: "float", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_FLOAT), FamilyString: "float"}, want: true},
		{name: "double", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_DOUBLE), FamilyString: "double"}, want: true},
		{name: "decimal", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_NEWDECIMAL), FamilyString: "decimal"}, want: true},
		{name: "char", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_STRING), FamilyString: "char"}, want: true},
		{name: "varchar", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_VARCHAR), FamilyString: "varchar"}, want: true},
		{name: "text", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_TEXT), FamilyString: "text"}, want: true},
		{name: "binary", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_STRING), FamilyString: "binary"}, want: true},
		{name: "varbinary", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_VAR_STRING), FamilyString: "varbinary"}, want: true},
		{name: "blob", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_BLOB), FamilyString: "blob"}, want: true},
		{name: "tinyint", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_TINY), FamilyString: "tinyint"}},
		{name: "smallint", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_SHORT), FamilyString: "smallint"}},
		{name: "int", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONG), FamilyString: "int"}},
		{name: "bigint", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "bigint"}},
		{name: "bigint unsigned", typ: tree.InternalType{Oid: uint32(defines.MYSQL_TYPE_LONGLONG), FamilyString: "bigint", Unsigned: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, useExplicitCastOverload(&tree.T{InternalType: test.typ}))
		})
	}
}
