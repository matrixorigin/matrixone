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
	"bytes"
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// runeMockContext is a mock compiler context with MapShortCharTypeVariable set to
// value (nil: unset, an error); every other variable keeps the mock value.
func runeMockContext(t *testing.T, value any) *MockCompilerContext {
	proc := newPlanTestProcess(t)
	base := NewMockCompilerContext(false, proc)
	ctx := NewMockCompilerContext(false, proc)
	ctx.ResolveVariableFunc = func(name string, isSystem, isGlobal bool) (any, error) {
		if name == MapShortCharTypeVariable && value != nil {
			return value, nil
		}
		return base.ResolveVariable(name, isSystem, isGlobal)
	}
	return ctx
}

func buildRuneDDL(t *testing.T, ctx CompilerContext, sql string) *Plan {
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err, sql)
	return p
}

func colTypeByName(t *testing.T, def *planpb.TableDef, name string) types.Type {
	col := FindColumn(def.Cols, name)
	require.NotNil(t, col, name)
	return makeTypeByPlan2Type(col.Typ)
}

// TestRuneDDLRemap: with the variable on, CREATE TABLE stores CHAR(N) /
// VARCHAR(N), N <= 4, of a bytewise collation as RuneX, and every other
// declaration as declared.
func TestRuneDDLRemap(t *testing.T) {
	const sql = "create table rt (a char(1), b varchar(4), c char(5), d varchar(2) collate utf8mb4_unicode_ci, " +
		"e char(2) collate utf8mb4_bin, f binary(2), g varchar(3) character set binary, h char, i char(4) primary key)"
	want := map[string]types.T{
		"a": types.T_rune1, "b": types.T_rune4, "c": types.T_char, "d": types.T_varchar,
		"e": types.T_rune2, "f": types.T_binary, "g": types.T_varbinary, "h": types.T_rune1, "i": types.T_rune4,
	}
	for _, value := range []any{int64(1), int8(1)} {
		def := buildRuneDDL(t, runeMockContext(t, value), sql).GetDdl().GetCreateTable().GetTableDef()
		for name, oid := range want {
			typ := colTypeByName(t, def, name)
			require.Equal(t, oid, typ.Oid, name)
			if oid.IsRune() {
				// the declared kind, width and collation survive
				decl := typ.DeclaredType()
				require.Equal(t, int32(oid.RuneLen()), decl.Width, name)
				require.Equal(t, name == "b", decl.Oid == types.T_varchar, name)
			}
		}
		require.Equal(t, types.CharsetUTF8MB4Bin, colTypeByName(t, def, "e").Charset)
		require.Equal(t, types.CharsetUTF8, colTypeByName(t, def, "a").Charset)
		require.True(t, FindColumn(def.Cols, "i").Primary)
	}

	// variable off, unset or unreadable: nothing is remapped
	for _, value := range []any{int64(0), int8(0), nil, "on"} {
		def := buildRuneDDL(t, runeMockContext(t, value), sql).GetDdl().GetCreateTable().GetTableDef()
		for name := range want {
			require.False(t, colTypeByName(t, def, name).Oid.IsRune(), "%v %s", value, name)
		}
	}
}

// TestRuneDDLAlter: ALTER TABLE declarations follow the same rule.
func TestRuneDDLAlter(t *testing.T) {
	for _, on := range []bool{true, false} {
		value := int64(0)
		if on {
			value = 1
		}
		p := buildRuneDDL(t, runeMockContext(t, value), "alter table nation add column z char(3)")
		alter := p.GetDdl().GetAlterTable()
		require.NotNil(t, alter)
		typ := colTypeByName(t, alter.CopyTableDef, "z")
		if on {
			require.Equal(t, types.T_rune3, typ.Oid)
		} else {
			require.Equal(t, types.T_char, typ.Oid)
		}
	}
}

// TestRuneRemapScope: system databases and external tables keep their
// declared types, and a statement context is only marked while the variable
// is on.
func TestRuneRemapScope(t *testing.T) {
	on := runeMockContext(t, int64(1))
	marked := func(ctx context.Context) bool {
		v, _ := ctx.Value(runeRemapKey{}).(bool)
		return v
	}
	require.True(t, marked(withRuneRemap(on, "db1", false)))
	require.False(t, marked(withRuneRemap(on, "db1", true)))
	for _, db := range []string{"mo_catalog", "MO_TASK", "information_schema", "mysql", "system", "system_metrics"} {
		require.False(t, marked(withRuneRemap(on, db, false)), db)
	}
	require.False(t, marked(withRuneRemap(runeMockContext(t, int64(0)), "db1", false)))

	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"create external table ext (a char(2)) infile{'filepath'='/tmp/x.csv'}", 1)
	require.NoError(t, err)
	defer stmt.Free()
	require.True(t, createsExternalTable(stmt.(*tree.CreateTable)))
}

// TestRuneColumnStorageType: the storage type of one declaration in a marked
// statement, in trusted internal DDL, and in a rebuild replay.
func TestRuneColumnStorageType(t *testing.T) {
	column := &tree.ColumnTableDef{Name: tree.NewUnresolvedColName("c")}
	declared := planpb.Type{Id: int32(types.T_varchar), Width: 3, Charset: uint32(types.CharsetUTF8), NotNullable: true}
	marked := context.WithValue(context.Background(), runeRemapKey{}, true)
	internal := context.WithValue(marked, defines.InternalExecutorKey{}, true)

	got := columnStorageType(marked, column, declared, nil)
	require.Equal(t, int32(types.T_rune3), got.Id)
	require.Equal(t, types.RuneKindVarchar, got.Scale)
	require.Equal(t, int32(3), got.Width)
	require.True(t, got.NotNullable, "column attributes are kept")

	require.Equal(t, declared, columnStorageType(context.Background(), column, declared, nil))
	require.Equal(t, declared, columnStorageType(internal, column, declared, nil))
	unicode := declared
	unicode.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)
	unicode.CollationVersion = uint32(types.CollationVersionV1)
	require.Equal(t, unicode, columnStorageType(marked, column, unicode, nil))

	// a rebuild keeps the RuneX type its planned schema has, whoever runs it,
	// as long as the declaration is the one the RuneX stands for
	runeTyp, _ := types.NewRuneType(3, true, types.CharsetUTF8)
	replay := &persistedDDLReplay{target: &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "c", Typ: runeTyp.PlanType()}}}}
	require.Equal(t, int32(types.T_rune3), columnStorageType(internal, column, declared, replay).Id)
	require.Equal(t, int32(types.T_rune3), columnStorageType(context.Background(), column, declared, replay).Id)
	widened := declared
	widened.Width = 4
	require.Equal(t, widened, columnStorageType(internal, column, widened, replay))
	asChar := declared
	asChar.Id = int32(types.T_char)
	require.Equal(t, asChar, columnStorageType(internal, column, asChar, replay))
	plain := &persistedDDLReplay{target: &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "c", Typ: declared}}}}
	require.Equal(t, declared, columnStorageType(internal, column, declared, plain))
}

// TestRuneShowCreateCollation: SHOW CREATE spells a RuneX column's collation
// as for the CHAR / VARCHAR it stands for.
func TestRuneShowCreateCollation(t *testing.T) {
	for _, charset := range []uint8{types.CharsetUTF8MB4Bin, types.CharsetUTF8, types.CharsetLegacy} {
		runeTyp, _ := types.NewRuneType(2, false, charset)
		for _, table := range []uint32{uint32(types.CharsetUTF8), uint32(types.CharsetUTF8MB4Bin)} {
			var got, want bytes.Buffer
			appendTextCharsetForShowCreate(&got, runeTyp.PlanType(), table)
			appendTextCharsetForShowCreate(&want, runeTyp.RuneStringType().PlanType(), table)
			require.Equal(t, want.String(), got.String())
		}
		require.True(t, isCharacterColumnType(runeTyp.PlanType()))
		def := &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "c", Typ: runeTyp.PlanType()}}}
		strDef := &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "c", Typ: runeTyp.RuneStringType().PlanType()}}}
		require.Equal(t, effectiveTableCharsetForShowCreate(strDef), effectiveTableCharsetForShowCreate(def))
	}
	require.False(t, isCharacterColumnType(types.T_int32.ToType().PlanType()))
}

// TestRuneCloneExactStorage: a CLONE replay keeps every column's planned
// storage type, CHAR or RuneX, while a LIKE replay remaps a CHAR in a marked
// statement.
func TestRuneCloneExactStorage(t *testing.T) {
	column := &tree.ColumnTableDef{Name: tree.NewUnresolvedColName("c")}
	declared := planpb.Type{Id: int32(types.T_char), Width: 2, Charset: uint32(types.CharsetUTF8)}
	marked := context.WithValue(context.Background(), runeRemapKey{}, true)
	old := &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "c", Typ: declared}}}

	like := &persistedDDLReplay{target: old}
	require.Equal(t, int32(types.T_rune2), columnStorageType(marked, column, declared, like).Id)
	clone := &persistedDDLReplay{target: old, exactStorage: true}
	require.Equal(t, declared, columnStorageType(marked, column, declared, clone))

	runeTyp, _ := types.NewRuneType(2, false, types.CharsetUTF8)
	runeClone := &persistedDDLReplay{target: &planpb.TableDef{Cols: []*planpb.ColDef{{Name: "c", Typ: runeTyp.PlanType()}}}, exactStorage: true}
	require.Equal(t, int32(types.T_rune2), columnStorageType(context.Background(), column, declared, runeClone).Id)
}

// TestRuneAdaptReplayedExpr: an expression LIKE copies from its source reads
// each remapped column back as the type it was bound with, and its value is
// cast to the stored type of the column it computes.
func TestRuneAdaptReplayedExpr(t *testing.T) {
	ctx := context.Background()
	charTyp := planpb.Type{Id: int32(types.T_char), Width: 4, Charset: uint32(types.CharsetUTF8)}
	runeTyp, _ := types.NewRuneType(4, false, types.CharsetUTF8)
	idTyp := types.T_int32.ToType().PlanType()
	planned := []*ColDef{{Name: "id", Typ: idTyp}, {Name: "c", Typ: charTyp}}
	stored := []*ColDef{{Name: "id", Typ: idTyp}, {Name: "c", Typ: runeTyp.PlanType()}}
	changes := columnTypeChanges(planned, stored)
	require.Len(t, changes, 1)
	require.Contains(t, changes, int32(1))
	require.Nil(t, columnTypeChanges(planned, planned))

	ref := func(pos int32, typ planpb.Type) *Expr {
		return &Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: pos}}}
	}
	expr, err := BindFuncExprImplByPlanExpr(ctx, "concat", []*Expr{ref(1, charTyp), ref(0, idTyp)})
	require.NoError(t, err)
	resultTyp := runeTyp.PlanType()
	got, err := adaptReplayedExpr(ctx, DeepCopyExpr(expr), changes, &resultTyp)
	require.NoError(t, err)
	require.Equal(t, resultTyp.Id, got.Typ.Id, "the value is cast to the stored type")
	args := got.GetF().GetArgs()[0].GetF().GetArgs()
	castC := args[0]
	require.Equal(t, charTyp.Id, castC.Typ.Id, "the reference reads back as CHAR")
	require.Equal(t, int32(types.T_rune4), castC.GetF().GetArgs()[0].Typ.Id)
	// concat binds the int column through its own cast; the column itself is
	// left alone
	require.Equal(t, idTyp.Id, args[1].GetF().GetArgs()[0].Typ.Id)
	require.NotNil(t, args[1].GetF().GetArgs()[0].GetCol())

	same, err := adaptReplayedExpr(ctx, DeepCopyExpr(expr), nil, nil)
	require.NoError(t, err)
	require.Equal(t, expr.String(), same.String())
}
