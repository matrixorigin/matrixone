// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestPersistedDDLReplayRemapsExistingExpressions(t *testing.T) {
	decimal := planpb.Type{Id: 10, Width: 10, Scale: 2}
	ref := func(pos int32) *planpb.Expr {
		return &planpb.Expr{Typ: decimal, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: pos}}}
	}
	division := func(a, b int32) *planpb.Expr {
		return &planpb.Expr{Typ: decimal, Expr: &planpb.Expr_F{F: &planpb.Function{Args: []*planpb.Expr{ref(a), ref(b)}}}}
	}
	old := &planpb.TableDef{Name: "copy", Cols: []*planpb.ColDef{
		{ColId: 1, Name: "a", Typ: decimal},
		{ColId: 2, Name: "b", Typ: decimal},
		{ColId: 3, Name: "q", Typ: decimal, GeneratedCol: &planpb.GeneratedCol{Expr: division(0, 1)}},
	}, Checks: []*planpb.CheckDef{{Name: "valid", Check: division(0, 1)}}}
	target := &planpb.TableDef{Name: "copy", Cols: []*planpb.ColDef{
		{ColId: 4, Name: "note", Typ: planpb.Type{Id: 6}},
		{ColId: 1, Name: "a", Typ: decimal},
		{ColId: 2, Name: "b", Typ: decimal},
		{ColId: 3, Name: "q", Typ: decimal, GeneratedCol: &planpb.GeneratedCol{Expr: division(1, 2)}},
	}, Checks: []*planpb.CheckDef{{Name: "valid", Check: division(0, 1)}}}

	replay := ddlReplayForTable(WithPersistedDDLReplay(context.Background(), old, target), "copy")
	require.NotNil(t, replay)
	require.Equal(t, int32(1), replay.columns["q"].generated.Expr.GetF().Args[0].GetCol().ColPos)
	require.Equal(t, int32(2), replay.checks["valid"].Check.GetF().Args[1].GetCol().ColPos)
	// Replay construction must not rewrite the catalog source or target plan.
	require.Equal(t, int32(0), old.Cols[2].GeneratedCol.Expr.GetF().Args[0].GetCol().ColPos)
	require.Equal(t, int32(0), target.Checks[0].Check.GetF().Args[0].GetCol().ColPos)
	hiddenAndMoved := &planpb.TableDef{Name: "copy", Cols: []*planpb.ColDef{
		{ColId: 2, Name: "b", Typ: decimal},
		{ColId: 3, Name: "q", Typ: decimal, GeneratedCol: &planpb.GeneratedCol{Expr: division(4, 0)}},
		{ColId: 5, Name: "__mo_hidden", Hidden: true},
		{ColId: 4, Name: "note", Typ: planpb.Type{Id: 6}},
		{ColId: 1, Name: "a", Typ: decimal},
	}, Checks: []*planpb.CheckDef{{Name: "valid", Check: division(0, 1)}}}
	replay = ddlReplayForTable(WithPersistedDDLReplay(context.Background(), old, hiddenAndMoved), "copy")
	require.Equal(t, int32(3), replay.columns["q"].generated.Expr.GetF().Args[0].GetCol().ColPos)
	require.Equal(t, int32(0), replay.columns["q"].generated.Expr.GetF().Args[1].GetCol().ColPos)
	require.Equal(t, int32(3), replay.checks["valid"].Check.GetF().Args[0].GetCol().ColPos)

	changedType := DeepCopyTableDef(target, true)
	changedType.Cols[2].Typ.Scale = 3
	replay = ddlReplayForTable(WithPersistedDDLReplay(context.Background(), old, changedType), "copy")
	require.Nil(t, replay.columns["q"].generated)
	require.Nil(t, replay.checks["valid"])

	changedEnum := DeepCopyTableDef(target, true)
	changedEnum.Cols[2].Typ.Enumvalues = "b,a"
	replay = ddlReplayForTable(WithPersistedDDLReplay(context.Background(), old, changedEnum), "copy")
	require.Nil(t, replay.columns["q"].generated)
	require.Nil(t, replay.checks["valid"])

	changedAutoIncrement := DeepCopyTableDef(target, true)
	changedAutoIncrement.Cols[2].Typ.AutoIncr = true
	replay = ddlReplayForTable(WithPersistedDDLReplay(context.Background(), old, changedAutoIncrement), "copy")
	require.Nil(t, replay.columns["q"].generated)
	require.Nil(t, replay.checks["valid"])

	changedExpr := DeepCopyTableDef(target, true)
	changedExpr.Cols[3].GeneratedCol.Expr = ref(1)
	replay = ddlReplayForTable(WithPersistedDDLReplay(context.Background(), old, changedExpr), "copy")
	require.Nil(t, replay.columns["q"].generated)
	require.Nil(t, ddlReplayForTable(WithPersistedDDLReplay(context.Background(), old, target), "other"))
}

func TestPersistedDDLReplayRebindsChangedOwningAssignmentTarget(t *testing.T) {
	text := planpb.Type{Id: int32(types.T_varchar), Width: 2, Charset: uint32(types.CharsetUTF8)}
	constant := MakePlan2StringConstExprWithType("中")
	constant.Typ = text
	old := &planpb.TableDef{Name: "converted", Cols: []*planpb.ColDef{
		{ColId: 1, Name: "v", Typ: text, Default: &planpb.Default{Expr: constant, OriginString: "'中'"}, OnUpdate: &planpb.OnUpdate{Expr: DeepCopyExpr(constant)}, GeneratedCol: &planpb.GeneratedCol{Expr: DeepCopyExpr(constant)}},
		{ColId: 2, Name: "unchanged", Typ: text, Default: &planpb.Default{Expr: DeepCopyExpr(constant), OriginString: "'中'"}},
	}}
	converted := DeepCopyTableDef(old, true)
	converted.Cols[0].Typ.Id = int32(types.T_varbinary)
	converted.Cols[0].Typ.Charset = uint32(types.CharsetBinary)
	before, err := old.Marshal()
	require.NoError(t, err)
	replay := ddlReplayForTable(WithPersistedDDLReplay(context.Background(), old, converted), "converted")
	entry := replay.columns["v"]
	require.NotNil(t, entry, "retain the computation and retarget its owning assignment")
	for _, expr := range []*planpb.Expr{entry.defaultExpr.Expr, entry.generated.Expr, entry.onUpdate.Expr} {
		require.Equal(t, int32(types.T_varbinary), expr.Typ.Id)
		require.Equal(t, int32(2), expr.Typ.Width)
		require.Equal(t, "cast_strict", expr.GetF().Func.ObjName)
		require.Equal(t, "中", expr.GetF().Args[0].GetLit().GetSval())
	}
	require.NotNil(t, replay.columns["unchanged"].defaultExpr, "unchanged unrelated binding remains preserved")
	after, err := old.Marshal()
	require.NoError(t, err)
	require.Equal(t, before, after)
	// Catalog lineage and nullability alone do not change the assignment value domain.
	lineage := DeepCopyTableDef(old, true)
	lineage.Cols[0].Typ.Table = "new_catalog_lineage"
	lineage.Cols[0].Typ.NotNullable = true
	replay = ddlReplayForTable(WithPersistedDDLReplay(context.Background(), old, lineage), "converted")
	require.NotNil(t, replay.columns["v"].defaultExpr)
	require.NotNil(t, replay.columns["v"].generated)
	require.NotNil(t, replay.columns["v"].onUpdate)
}

func legacyBinaryReplayTable(width int32) *planpb.TableDef {
	sourceType := planpb.Type{Id: int32(types.T_varchar), Width: width, Charset: uint32(types.CharsetUTF8)}
	resultType := planpb.Type{Id: int32(types.T_binary), Width: 255, Charset: uint32(types.CharsetBinary)}
	source := &planpb.Expr{Typ: sourceType, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: 0}}}
	binary := &planpb.Expr{Typ: resultType, Expr: &planpb.Expr_F{F: &planpb.Function{
		Func: &planpb.ObjectRef{Obj: function.EncodeOverloadID(function.BINARY, 0), ObjName: "binary"},
		Args: []*planpb.Expr{source},
	}}}
	return &planpb.TableDef{Name: "legacy_binary", Cols: []*planpb.ColDef{
		{ColId: 1, Name: "src", Typ: sourceType},
		{ColId: 2, Name: "g", Typ: resultType, GeneratedCol: &planpb.GeneratedCol{Expr: binary}},
	}}
}

func TestPersistedDDLReplayLegacyBinaryVarcharWidening(t *testing.T) {
	original := legacyBinaryReplayTable(256)
	target := DeepCopyTableDef(original, true)
	target.Cols[0].Typ.Width = 512
	originalBefore, err := original.Marshal()
	require.NoError(t, err)
	targetBefore, err := target.Marshal()
	require.NoError(t, err)

	replay := ddlReplayForTable(WithPersistedDDLReplay(context.Background(), original, target), "legacy_binary")
	require.NotNil(t, replay)
	require.NoError(t, replay.err)
	generated := replay.columns["g"].generated
	require.NotNil(t, generated, "compatible VARCHAR widening must retain the released BINARY binding")
	fn := generated.Expr.GetF()
	require.Equal(t, function.EncodeOverloadID(function.BINARY, 0), fn.Func.Obj)
	require.Equal(t, int32(types.T_binary), generated.Expr.Typ.Id)
	require.Equal(t, int32(255), generated.Expr.Typ.Width)
	require.Equal(t, int32(512), fn.Args[0].Typ.Width)

	originalAfter, err := original.Marshal()
	require.NoError(t, err)
	targetAfter, err := target.Marshal()
	require.NoError(t, err)
	require.Equal(t, originalBefore, originalAfter, "replay must not mutate the catalog source")
	require.Equal(t, targetBefore, targetAfter, "replay must not mutate the replacement definition")
}

func TestPersistedDDLReplayLegacyBinaryVarcharWideningAfterInplace(t *testing.T) {
	newPreviousInplace := func() (*planpb.TableDef, *planpb.TableDef) {
		original := legacyBinaryReplayTable(384)
		original.Cols[0].Typ.Charset = uint32(types.CharsetLegacy)
		argument := original.Cols[1].GeneratedCol.Expr.GetF().Args[0]
		argument.Typ.Width = 256
		argument.Typ.Charset = uint32(types.CharsetLegacy)
		target := DeepCopyTableDef(original, true)
		target.Cols[0].Typ.Width = 512
		return original, target
	}

	t.Run("previous inplace width", func(t *testing.T) {
		original, target := newPreviousInplace()
		originalBefore, err := original.Marshal()
		require.NoError(t, err)
		targetBefore, err := target.Marshal()
		require.NoError(t, err)

		replay := ddlReplayForTable(WithPersistedDDLReplay(context.Background(), original, target), "legacy_binary")
		require.NotNil(t, replay)
		require.NoError(t, replay.err)
		generated := replay.columns["g"].generated
		require.NotNil(t, generated, "a compatible narrower argument from INPLACE widening must be retained")
		fn := generated.Expr.GetF()
		require.Equal(t, function.EncodeOverloadID(function.BINARY, 0), fn.Func.Obj)
		require.Equal(t, int32(255), generated.Expr.Typ.Width)
		require.Equal(t, int32(512), fn.Args[0].Typ.Width)

		originalAfter, err := original.Marshal()
		require.NoError(t, err)
		targetAfter, err := target.Marshal()
		require.NoError(t, err)
		require.Equal(t, originalBefore, originalAfter)
		require.Equal(t, targetBefore, targetAfter)
	})

	for _, tc := range []struct {
		name   string
		mutate func(original, target *planpb.TableDef)
	}{
		{name: "narrowing 300", mutate: func(_, target *planpb.TableDef) {
			target.Cols[0].Typ.Width = 300
		}},
		{name: "requested collation change", mutate: func(_, target *planpb.TableDef) {
			target.Cols[0].Typ.Charset = uint32(types.CharsetUTF8)
		}},
		{name: "argument collation change", mutate: func(original, _ *planpb.TableDef) {
			original.Cols[1].GeneratedCol.Expr.GetF().Args[0].Typ.Charset = uint32(types.CharsetUTF8)
		}},
		{name: "argument type change", mutate: func(original, _ *planpb.TableDef) {
			original.Cols[1].GeneratedCol.Expr.GetF().Args[0].Typ.Id = int32(types.T_text)
		}},
		{name: "argument scale change", mutate: func(original, _ *planpb.TableDef) {
			original.Cols[1].GeneratedCol.Expr.GetF().Args[0].Typ.Scale = 1
		}},
		{name: "wider stale argument", mutate: func(original, _ *planpb.TableDef) {
			original.Cols[1].GeneratedCol.Expr.GetF().Args[0].Typ.Width = 512
		}},
		{name: "other overload", mutate: func(original, _ *planpb.TableDef) {
			original.Cols[1].GeneratedCol.Expr.GetF().Func.Obj = function.EncodeOverloadID(function.BINARY, 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original, target := newPreviousInplace()
			tc.mutate(original, target)
			replay := ddlReplayForTable(WithPersistedDDLReplay(context.Background(), original, target), "legacy_binary")
			require.NotNil(t, replay)
			require.Nil(t, replay.columns["g"].generated)
		})
	}
}

func TestPersistedDDLReplayLegacyBinaryVarcharWideningAfterDumpRestore(t *testing.T) {
	newRestored := func() (*planpb.TableDef, *planpb.TableDef) {
		original := legacyBinaryReplayTable(256)
		// LOAD spells the restored declaration with the current bytewise text
		// collation but transplants the released argument unchanged.
		original.Cols[0].Typ.Charset = uint32(types.CharsetUTF8MB4Bin)
		original.Cols[1].GeneratedCol.Expr.GetF().Args[0].Typ.Charset = uint32(types.CharsetLegacy)
		target := DeepCopyTableDef(original, true)
		target.Cols[0].Typ.Width = 512
		return original, target
	}

	t.Run("width only", func(t *testing.T) {
		original, target := newRestored()
		originalBefore, err := original.Marshal()
		require.NoError(t, err)
		targetBefore, err := target.Marshal()
		require.NoError(t, err)

		replay := ddlReplayForTable(WithPersistedDDLReplay(context.Background(), original, target), "legacy_binary")
		require.NotNil(t, replay)
		require.NoError(t, replay.err)
		generated := replay.columns["g"].generated
		require.NotNil(t, generated, "DUMP/LOAD declaration normalization must not reject widening")
		fn := generated.Expr.GetF()
		require.Equal(t, function.EncodeOverloadID(function.BINARY, 0), fn.Func.Obj)
		require.Equal(t, int32(255), generated.Expr.Typ.Width)
		require.Equal(t, int32(512), fn.Args[0].Typ.Width)
		require.Equal(t, uint32(types.CharsetLegacy), fn.Args[0].Typ.Charset)

		originalAfter, err := original.Marshal()
		require.NoError(t, err)
		targetAfter, err := target.Marshal()
		require.NoError(t, err)
		require.Equal(t, originalBefore, originalAfter)
		require.Equal(t, targetBefore, targetAfter)
	})

	for _, tc := range []struct {
		name   string
		mutate func(original, target *planpb.TableDef)
	}{
		{name: "requested collation change", mutate: func(_, target *planpb.TableDef) {
			target.Cols[0].Typ.Charset = uint32(types.CharsetUTF8)
		}},
		{name: "unproved argument collation", mutate: func(original, _ *planpb.TableDef) {
			original.Cols[1].GeneratedCol.Expr.GetF().Args[0].Typ.Charset = uint32(types.CharsetUTF8)
		}},
		{name: "argument type change", mutate: func(original, _ *planpb.TableDef) {
			original.Cols[1].GeneratedCol.Expr.GetF().Args[0].Typ.Id = int32(types.T_text)
		}},
		{name: "changed generated expression", mutate: func(_, target *planpb.TableDef) {
			target.Cols[1].GeneratedCol.Expr = MakePlan2StringConstExprWithType("changed")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original, target := newRestored()
			tc.mutate(original, target)
			replay := ddlReplayForTable(WithPersistedDDLReplay(context.Background(), original, target), "legacy_binary")
			require.NotNil(t, replay)
			require.Nil(t, replay.columns["g"].generated)
		})
	}
}

func TestPersistedDDLReplayLegacyBinaryRejectsSemanticTypeChange(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*planpb.Type)
	}{
		{name: "narrowing", mutate: func(typ *planpb.Type) { typ.Width = 128 }},
		{name: "different string OID", mutate: func(typ *planpb.Type) {
			typ.Id = int32(types.T_text)
			typ.Width = 0
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			original := legacyBinaryReplayTable(256)
			target := DeepCopyTableDef(original, true)
			test.mutate(&target.Cols[0].Typ)
			replay := ddlReplayForTable(WithPersistedDDLReplay(context.Background(), original, target), "legacy_binary")
			require.NotNil(t, replay)
			require.Nil(t, replay.columns["g"].generated, "an incompatible source change must not retain or silently rebind legacy BINARY")
			require.Equal(t, int32(256), original.Cols[0].Typ.Width)
		})
	}
}

func TestRetainedGeneratedBinaryOverloadControl(t *testing.T) {
	legacy := legacyBinaryReplayTable(256)
	require.True(t, retainedGeneratedBinary(legacy.Cols[1]))
	fresh := DeepCopyTableDef(legacy, true)
	fresh.Cols[1].GeneratedCol.Expr.GetF().Func.Obj = function.EncodeOverloadID(function.BINARY, 1)
	require.False(t, retainedGeneratedBinary(fresh.Cols[1]), "fresh overloads must keep their ordinary replay/fallback behavior")
	require.ErrorContains(t, retainedGeneratedBinaryReplayError(context.Background(), "g"), "legacy BINARY")
}

func downgradeBinaryForLegacyReplayTest(expr *planpb.Expr) bool {
	if expr == nil {
		return false
	}
	if fn := expr.GetF(); fn != nil {
		fid, _ := function.DecodeOverloadID(fn.Func.GetObj())
		if fid == function.BINARY {
			fn.Func.Obj = function.EncodeOverloadID(function.BINARY, 0)
			expr.Typ = planpb.Type{Id: int32(types.T_binary), Width: 255, Charset: uint32(types.CharsetBinary)}
			return true
		}
		for _, arg := range fn.Args {
			if downgradeBinaryForLegacyReplayTest(arg) {
				return true
			}
		}
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if downgradeBinaryForLegacyReplayTest(item) {
				return true
			}
		}
	}
	return false
}

func TestAlterRetainedReleasedBinaryGeneratedMetadata(t *testing.T) {
	for _, tc := range []struct {
		name       string
		expression string
		alter      string
		legacy     bool
		wantLegacy bool
		rejected   bool
	}{
		// Compatible widening is covered by TestPersistedDDLReplayLegacyBinaryVarcharWidening.
		{
			name: "retain legacy alongside a new generated default", expression: "binary b",
			alter:  "add column d varchar(256) as (default(b)) stored, algorithm=copy",
			legacy: true, wantLegacy: true,
		},
		{
			name: "reject narrowing alongside a new generated default", expression: "binary b",
			alter:  "modify column b varchar(128) default 'x', add column d varchar(128) as (default(b)) stored, algorithm=copy",
			legacy: true, rejected: true,
		},
		{name: "same width collation change", expression: "binary b", alter: "modify column b varchar(256) collate utf8mb4_bin", legacy: true, rejected: true},
		{name: "nested legacy argument", expression: "lower(binary b)", alter: "modify column b varchar(256) collate utf8mb4_bin", legacy: true, rejected: true},
		{name: "fresh overload control", expression: "binary b", alter: "modify column b varchar(256) collate utf8mb4_bin"},
		{name: "explicit redefinition", expression: "binary b", alter: "modify column b varchar(256) collate utf8mb4_bin, modify column g varbinary(255) generated always as (binary b) stored", legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key, b varchar(256), g varbinary(255) generated always as ("+tc.expression+") stored)")
			source := tableDumpDDLCatalog(mock.ctxt.tables["check_t"])
			source.Name2ColIndex = make(map[string]int32, len(source.Cols))
			sourcePos := int32(-1)
			for i, col := range source.Cols {
				col.ColId = uint64(i + 1)
				source.Name2ColIndex[col.Name] = int32(i)
				if col.Name == "b" {
					sourcePos = int32(i)
				}
			}
			require.GreaterOrEqual(t, sourcePos, int32(0))
			if tc.legacy {
				generated := FindColumn(source.Cols, "g")
				if tc.expression == "binary b" {
					expr := legacyBinaryReplayTable(256).Cols[1].GeneratedCol.Expr
					expr.GetF().Args[0].GetCol().ColPos = sourcePos
					generated.GeneratedCol.Expr = expr
					generated.Typ = expr.Typ
				} else {
					require.True(t, downgradeBinaryForLegacyReplayTest(generated.GeneratedCol.Expr))
				}
			}
			mock.ctxt.tables["check_t"] = source

			p, err := runOneStmt(mock, t, "alter table check_t "+tc.alter)
			if err == nil {
				alter := p.GetDdl().GetAlterTable()
				var parent context.Context
				parent, err = WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), alter.TableDef, alter.CopyTableDef)
				if err == nil {
					mock.ctxt.SetContext(parent)
					var rebuilt *Plan
					rebuilt, err = runOneStmt(mock, t, alter.CreateTmpTableSql)
					if err == nil {
						def := rebuilt.GetDdl().GetCreateTable().TableDef
						require.Equal(t, tc.wantLegacy, retainedGeneratedBinary(FindColumn(def.Cols, "g")))
					}
				}
			}
			if tc.rejected {
				require.ErrorContains(t, err, "changing a generated column with legacy BINARY requires explicitly redefining column 'g'")
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestAlterRetainedReleasedBinaryCheckMetadata(t *testing.T) {
	for _, tc := range []struct {
		name       string
		expression string
		alter      string
		legacy     bool
		wantLegacy bool
		rejected   bool
	}{
		{name: "compatible widening", expression: "length(binary b) <= 255", alter: "modify column b varchar(512), algorithm=copy", legacy: true, wantLegacy: true},
		{name: "same width collation change", expression: "length(binary b) <= 255", alter: "modify column b varchar(256) collate utf8mb4_bin, algorithm=copy", legacy: true, wantLegacy: true, rejected: true},
		{name: "nested legacy collation change", expression: "length(lower(binary b)) <= 255", alter: "modify column b varchar(256) collate utf8mb4_bin, algorithm=copy", legacy: true, wantLegacy: true, rejected: true},
		{name: "fresh overload control", expression: "length(binary b) <= 255", alter: "modify column b varchar(256) collate utf8mb4_bin, algorithm=copy", wantLegacy: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key, b varchar(256), constraint binary_width check ("+tc.expression+"))")
			source := tableDumpDDLCatalog(mock.ctxt.tables["check_t"])
			source.Name2ColIndex = make(map[string]int32, len(source.Cols))
			for i, col := range source.Cols {
				col.ColId = uint64(i + 1)
				source.Name2ColIndex[col.Name] = int32(i)
			}
			require.Len(t, source.Checks, 1)
			if tc.legacy {
				require.True(t, downgradeBinaryForLegacyReplayTest(source.Checks[0].Check))
			}
			mock.ctxt.tables["check_t"] = source

			p, err := runOneStmt(mock, t, "alter table check_t "+tc.alter)
			if err == nil {
				alter := p.GetDdl().GetAlterTable()
				var parent context.Context
				parent, err = WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), alter.TableDef, alter.CopyTableDef)
				if err == nil {
					mock.ctxt.SetContext(parent)
					var rebuilt *Plan
					rebuilt, err = runOneStmt(mock, t, alter.CreateTmpTableSql)
					if err == nil {
						def := rebuilt.GetDdl().GetCreateTable().TableDef
						require.Len(t, def.Checks, 1)
						require.Equal(t, tc.wantLegacy, containsLegacyBinary(def.Checks[0].Check), "fresh name binding must not replace the released CHECK overload")
					}
				}
			}
			if tc.rejected {
				require.ErrorContains(t, err, "changing a check constraint with legacy BINARY requires explicitly redefining the constraint")
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestAlterRetainedReleasedBinaryDefaultMetadata(t *testing.T) {
	for _, tc := range []struct {
		name       string
		expression string
		alter      string
		legacy     bool
		wantLegacy bool
		rejected   bool
	}{
		{name: "compatible widening", expression: "binary b", alter: "modify column b varchar(512), algorithm=copy", legacy: true, wantLegacy: true},
		{name: "same width collation change", expression: "binary b", alter: "modify column b varchar(256) collate utf8mb4_bin, algorithm=copy", legacy: true, wantLegacy: true, rejected: true},
		{name: "nested legacy collation change", expression: "lower(binary b)", alter: "modify column b varchar(256) collate utf8mb4_bin, algorithm=copy", legacy: true, wantLegacy: true, rejected: true},
		{name: "fresh overload control", expression: "binary b", alter: "modify column b varchar(256) collate utf8mb4_bin, algorithm=copy", wantLegacy: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key, b varchar(256), d varbinary(512) default ("+tc.expression+"))")
			source := tableDumpDDLCatalog(mock.ctxt.tables["check_t"])
			source.Name2ColIndex = make(map[string]int32, len(source.Cols))
			for i, col := range source.Cols {
				col.ColId = uint64(i + 1)
				source.Name2ColIndex[col.Name] = int32(i)
			}
			defaultCol := FindColumn(source.Cols, "d")
			require.NotNil(t, defaultCol.GetDefault().GetExpr())
			if tc.legacy {
				require.True(t, downgradeBinaryForLegacyReplayTest(defaultCol.Default.Expr))
			}
			mock.ctxt.tables["check_t"] = source

			p, err := runOneStmt(mock, t, "alter table check_t "+tc.alter)
			if err == nil {
				alter := p.GetDdl().GetAlterTable()
				var parent context.Context
				parent, err = WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), alter.TableDef, alter.CopyTableDef)
				if err == nil {
					mock.ctxt.SetContext(parent)
					var rebuilt *Plan
					rebuilt, err = runOneStmt(mock, t, alter.CreateTmpTableSql)
					if err == nil {
						def := rebuilt.GetDdl().GetCreateTable().TableDef
						require.Equal(t, tc.wantLegacy, containsLegacyBinary(FindColumn(def.Cols, "d").GetDefault().GetExpr()), "fresh name binding must not replace the released DEFAULT overload")
					}
				}
			}
			if tc.rejected {
				require.ErrorContains(t, err, "changing a default expression with legacy BINARY requires explicitly redefining column 'd'")
				return
			}
			require.NoError(t, err)
		})
	}
}
