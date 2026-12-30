// Copyright 2021 - 2026 Matrix Origin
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
	"strings"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/stretchr/testify/require"
)

func TestCreateTableLikePreservesCheckAcrossSQLModes(t *testing.T) {
	testCases := []struct {
		name       string
		sourceMode string
		likeMode   string
		createSQL  string
	}{
		{
			name:       "no backslash escapes to default",
			sourceMode: "NO_BACKSLASH_ESCAPES",
			likeMode:   "",
			createSQL:  `create table source_t(s varchar(10), check (s = 'a\nb'))`,
		},
		{
			name:       "default to no backslash escapes",
			sourceMode: "",
			likeMode:   "NO_BACKSLASH_ESCAPES",
			createSQL:  `create table source_t(s varchar(10), check (s = 'a\\nb'))`,
		},
		{
			name:       "no backslash escapes trailing backslash",
			sourceMode: "NO_BACKSLASH_ESCAPES",
			likeMode:   "",
			createSQL:  `create table source_t(s varchar(20), check (s = 'a\'))`,
		},
	}

	build := func(t *testing.T, mock *MockOptimizer, sql, mode string) *plan.TableDef {
		t.Helper()
		mock.ctxt.SetSqlModeOverride(mode)
		stmts, err := mysql.ParseWithSQLMode(t.Context(), sql, 1, mode)
		require.NoError(t, err)
		require.Len(t, stmts, 1)
		defer stmts[0].Free()
		built, err := BuildPlan(mock.CurrentContext(), stmts[0], false)
		require.NoError(t, err)
		return built.GetDdl().GetCreateTable().GetTableDef()
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source := build(t, mock, tc.createSQL, tc.sourceMode)
			require.Len(t, source.Checks, 1)
			mock.ctxt.tables["source_t"] = source

			clone := build(t, mock, "create table clone_t like source_t", tc.likeMode)
			require.Len(t, clone.Checks, 1)
			require.Equal(t, source.Checks[0].Check, clone.Checks[0].Check)
			require.Equal(t, source.Checks[0].OriginSql, clone.Checks[0].OriginSql)
			require.NotSame(t, source.Checks[0].Check, clone.Checks[0].Check)
		})
	}
}

func TestRecoverLegacyChecksSkipsViewDefinitions(t *testing.T) {
	mock := NewMockOptimizer(false)
	view := &plan.TableDef{
		Name: "checkpoint", TableType: catalog.SystemViewRel,
		Createsql: "create view checkpoint as select 1",
	}
	require.NoError(t, recoverLegacyChecks(mock.CurrentContext(), view))
	require.Empty(t, view.Checks)
}

func TestCreateTableLikeCloneProvenance(t *testing.T) {
	for _, tc := range []struct {
		name, sql  string
		structured bool
		wantError  bool
	}{
		{name: "clone identifier", sql: "create table source_t clone app.checkpoint"},
		{name: "clone comment", sql: "create table source_t clone app.t /* CHECK */"},
		{name: "create identifier", sql: "create table checkpoint(a int)"},
		{name: "create comment", sql: "create table source_t(a int) /* CHECK */"},
		{name: "structured clone", sql: "create table source_t clone app.checkpoint", structured: true},
		{name: "malformed check", sql: "create table source_t(a int, check (", wantError: true},
		{name: "unexpected statement", sql: "select 'CHECK'", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			stmt, err := mysql.ParseOne(t.Context(), "create table source_t(a int check (a > 0))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(mock.CurrentContext(), stmt, false)
			require.NoError(t, err)
			source := built.GetDdl().GetCreateTable().GetTableDef()
			source.Createsql = tc.sql
			if !tc.structured {
				source.Checks = nil
			}
			mock.ctxt.tables["source_t"] = source
			likeStmt, err := mysql.ParseOne(t.Context(), "create table clone_t like source_t", 1)
			require.NoError(t, err)
			defer likeStmt.Free()
			clonePlan, err := BuildPlan(mock.CurrentContext(), likeStmt, false)
			if tc.wantError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			checks := clonePlan.GetDdl().GetCreateTable().GetTableDef().Checks
			if tc.structured {
				require.Len(t, checks, 1)
				require.Equal(t, source.Checks[0].Check, checks[0].Check)
			} else {
				require.Empty(t, checks)
			}
		})
	}
}

func TestCreateTableLikeRequiresCheckProtocol(t *testing.T) {
	mock := NewMockOptimizer(false)
	source := func() *plan.TableDef {
		stmt, err := mysql.ParseOne(t.Context(), "create table source_t(a int check (a > 0))", 1)
		require.NoError(t, err)
		defer stmt.Free()
		built, err := BuildPlan(mock.CurrentContext(), stmt, false)
		require.NoError(t, err)
		return built.GetDdl().GetCreateTable().GetTableDef()
	}()
	proc := mock.ctxt.GetProcess()
	rt := moruntime.ServiceRuntime(proc.GetService())
	old, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion6)
	defer func() {
		if ok {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, old)
		} else {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	}()

	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "structured", true: "legacy"}[legacy], func(t *testing.T) {
			sourceDef := DeepCopyTableDef(source, true)
			if legacy {
				sourceDef.Checks = nil
				sourceDef.Createsql = "create table source_t(a int, constraint legacy_positive check (a > 0))"
			}
			mock.ctxt.tables["source_t"] = sourceDef

			stmt, err := mysql.ParseOne(t.Context(), "create table clone_t like source_t", 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = BuildPlan(mock.CurrentContext(), stmt, false)
			require.ErrorContains(t, err, "protocol version 7")
		})
	}
}

func TestRecoverLegacyChecksFailureDoesNotPublishPartialConstraints(t *testing.T) {
	for _, legacySQL := range []string{
		"create table source_t(a int, check (a > 0), check (missing > 0))",
		"create table source_t(a int, check (a > 0), check (missing < 10) not enforced)",
		"create table source_t(a int check (a > 0), b int check (b > 0))",
		"create table source_t(a int check (missing > 0) not enforced)",
		"create table source_t(a int, check (a > 0), check ())",
	} {
		t.Run(legacySQL, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			stmt, err := mysql.ParseOne(t.Context(), "create table source_t(a int)", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(mock.CurrentContext(), stmt, false)
			require.NoError(t, err)
			source := built.GetDdl().GetCreateTable().GetTableDef()
			source.Createsql = legacySQL
			before := proto.Clone(source)
			require.Error(t, recoverLegacyChecks(mock.CurrentContext(), source))
			require.True(t, proto.Equal(before, source), "failed recovery mutated source metadata")

			// A rejected attempt must not poison the next valid bind.
			source.Createsql = "create table source_t(a int, constraint positive check (a > 0))"
			require.NoError(t, recoverLegacyChecks(mock.CurrentContext(), source))
			require.Len(t, source.Checks, 1)
			require.Equal(t, "positive", source.Checks[0].Name)
		})
	}
}

func TestCreateTableLikePreservesLegacyCheck(t *testing.T) {
	for _, tc := range []struct {
		name          string
		baseSQL       string
		legacySQL     string
		checkName     string
		checkOrigin   string
		persistedText string
		wantAmbiguous bool
	}{
		{
			name:          "top level",
			baseSQL:       "create table source_t(a int)",
			legacySQL:     "create table source_t(a int, constraint legacy_positive check (a > 0))",
			checkName:     "legacy_positive",
			checkOrigin:   "`a` > 0",
			persistedText: "constraint `legacy_positive` check (`a` > 0) enforced",
		},
		{
			name:          "column level",
			baseSQL:       "create table source_t(a int)",
			legacySQL:     "create table source_t(a int check (a > 0))",
			checkName:     "__mo_chk_1",
			checkOrigin:   "`a` > 0",
			persistedText: "constraint `__mo_chk_1` check (`a` > 0) enforced",
		},
		{
			name:          "comment before top level",
			baseSQL:       "create table source_t(a int)",
			legacySQL:     "create table source_t(a int, /* retained */ constraint c check (a > 0))",
			checkName:     "c",
			checkOrigin:   "`a` > 0",
			persistedText: "constraint `c` check (`a` > 0) enforced",
		},
		{
			name:          "no backslash escapes source",
			baseSQL:       "create table source_t(s varchar(10))",
			legacySQL:     `create table source_t(s varchar(10), check (s = 'a\nb'))`,
			wantAmbiguous: true,
		},
		{
			name:          "default source with escaped backslash",
			baseSQL:       "create table source_t(s varchar(10))",
			legacySQL:     `create table source_t(s varchar(10), check (s = 'a\\nb'))`,
			wantAmbiguous: true,
		},
		{
			name:          "pipes as concat source",
			baseSQL:       "create table source_t(s varchar(10))",
			legacySQL:     "create table source_t(s varchar(10), check (s = 'a' || 'b'))",
			wantAmbiguous: true,
		},
		{
			name:          "ansi quotes source",
			baseSQL:       "create table source_t(a int)",
			legacySQL:     `create table source_t(a int, check ("a" > 0))`,
			wantAmbiguous: true,
		},
		{
			name:          "real as float uses catalog column type",
			baseSQL:       "create table source_t(r float)",
			legacySQL:     "create table source_t(r real, check (r > 0))",
			checkName:     "__mo_chk_1",
			checkOrigin:   "`r` > 0",
			persistedText: "constraint `__mo_chk_1` check (`r` > 0) enforced",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			stmt, err := mysql.ParseOne(t.Context(), tc.baseSQL, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(mock.CurrentContext(), stmt, false)
			require.NoError(t, err)

			source := built.GetDdl().GetCreateTable().GetTableDef()
			require.Empty(t, source.Checks)
			source.Createsql = tc.legacySQL
			mock.ctxt.tables["source_t"] = source

			likeStmt, err := mysql.ParseOne(t.Context(), "create table clone_t like source_t", 1)
			require.NoError(t, err)
			defer likeStmt.Free()
			clonePlan, err := BuildPlan(mock.CurrentContext(), likeStmt, false)
			if tc.wantAmbiguous {
				require.ErrorContains(t, err, "ambiguous SQL mode")
				return
			}
			require.NoError(t, err)
			clone := clonePlan.GetDdl().GetCreateTable().GetTableDef()
			require.Len(t, clone.Checks, 1)
			require.Equal(t, "clone_t_chk_1", clone.Checks[0].Name)
			require.Equal(t, tc.checkOrigin, clone.Checks[0].OriginSql)
			var createSQL string
			for _, def := range clone.Defs {
				for _, property := range def.GetProperties().GetProperties() {
					if property.Key == catalog.SystemRelAttr_CreateSQL {
						createSQL = property.Value
					}
				}
			}
			require.Contains(t, createSQL, strings.Replace(tc.persistedText, "constraint `"+tc.checkName+"` ", "constraint `clone_t_chk_1` ", 1))
		})
	}
}

func TestTruncateRecoversLegacyInlineCheckForLike(t *testing.T) {
	mock := NewMockOptimizer(false)
	source, err := buildTestCreateTableStmt(mock, "create table source_t(a int)")
	require.NoError(t, err)
	source.Createsql = "create table source_t(a int check (a > 0))"
	ddl, recovered, err := ConstructCreateTableSQLForTruncate(&mock.ctxt, source)
	require.NoError(t, err)
	require.Empty(t, source.Checks)
	require.Len(t, recovered.Checks, 1)
	require.Contains(t, ddl, "CONSTRAINT `__mo_chk_1` CHECK (`a` > 0)")

	stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
	require.NoError(t, err)
	defer stmt.Free()
	create := stmt.(*tree.CreateTable)
	create.InheritedChecks = tree.InheritedChecks(recovered)
	built, err := BuildPlan(mock.CurrentContext(), create, false)
	require.NoError(t, err)
	mock.ctxt.tables["source_t"] = built.GetDdl().GetCreateTable().GetTableDef()
	cloned, err := runOneStmt(mock, t, "create table d like source_t")
	require.NoError(t, err)
	checks := cloned.GetDdl().GetCreateTable().GetTableDef().Checks
	require.Len(t, checks, 1)
	require.True(t, proto.Equal(recovered.Checks[0].Check, checks[0].Check))
}

func TestTruncateAndLikeRecoverReleasedGeneratedOrigin(t *testing.T) {
	mock := NewMockOptimizer(false)
	const createSQL = "CREATE TABLE source_t (g INT AS (`a b` + 1) STORED, `a b` INT)"
	source, err := buildTestCreateTableStmt(mock, createSQL)
	require.NoError(t, err)
	source.Createsql = createSQL
	gen := FindColumn(source.Cols, "g").GeneratedCol
	// v4.2.9 wrapped binary expression roots and omitted identifier quotes.
	gen.OriginString = "(a b + 1)"
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name}

	ddl, recovered, err := ConstructCreateTableSQLForTruncate(&mock.ctxt, source)
	require.NoError(t, err)
	require.Contains(t, ddl, "AS ((`a b` + 1))")
	stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
	require.NoError(t, err)
	defer stmt.Free()
	create := stmt.(*tree.CreateTable)
	create.InheritedGenerated = tree.InheritedGenerated(recovered)
	truncated, err := BuildPlan(mock.CurrentContext(), create, false)
	require.NoError(t, err)
	like, err := runOneStmt(mock, t, "CREATE TABLE d LIKE source_t")
	require.NoError(t, err)
	for _, replay := range []*Plan{like, truncated} {
		table := replay.GetDdl().GetCreateTable().GetTableDef()
		generated := FindColumn(table.Cols, "g").GeneratedCol
		require.Equal(t, "(`a b` + 1)", generated.OriginString)
		require.Equal(t, []int32{1}, collectRefColPos(generated.Expr))
		require.True(t, proto.Equal(gen.Expr, generated.Expr))
	}
	require.Equal(t, "(a b + 1)", gen.OriginString)
}

func TestAlterRenamePreservesReleasedDeclarations(t *testing.T) {
	for _, algorithm := range []string{"INPLACE", "COPY"} {
		for _, tc := range []struct {
			name, declaration, rename, output, origin string
		}{
			{"implicit sibling", "a int check (a > 0), c varchar(8)", "c to d", "", ""},
			{"collated sibling", "a int check (a > 0), c varchar(8) collate utf8mb4_general_ci", "c to d", "", ""},
			{"generated output with spaces", "`a b` int, g int as (`a b` + 1) stored", "g to h", "h", "(a b + 1)"},
			{"generated output with numeric identifier", "`1` int, g int as (`1` + 1) stored", "g to h", "h", "(1 + 1)"},
		} {
			t.Run(algorithm+"/"+tc.name, func(t *testing.T) {
				mock := NewMockOptimizer(false)
				sql := "create table source_t (" + tc.declaration + ")"
				source, err := buildTestCreateTableStmt(mock, sql)
				require.NoError(t, err)
				source.Createsql = sql
				source.Checks = nil
				if tc.output != "" {
					FindColumn(source.Cols, "g").GeneratedCol.OriginString = tc.origin
				}
				mock.ctxt.tables["source_t"] = source
				mock.ctxt.objects["source_t"] = &plan.ObjectRef{SchemaName: "tpch", ObjName: "source_t"}
				built, err := runOneStmt(mock, t, "alter table source_t rename column "+tc.rename+", algorithm="+algorithm)
				require.NoError(t, err)
				alter := built.GetDdl().GetAlterTable()
				target := alter.CopyTableDef
				saved := target.Createsql
				if algorithm == "COPY" {
					saved = alter.CreateTmpTableSql
				}
				require.NotEmpty(t, saved)
				if tc.output == "" {
					require.Len(t, target.Checks, 1)
					require.Contains(t, saved, "CHECK (`a` > 0)")
					require.Contains(t, saved, "`d`")
				} else {
					output := FindColumn(target.Cols, tc.output).GeneratedCol
					require.Contains(t, saved, "`h`")
					require.Contains(t, output.OriginString, "`")
					require.Equal(t, []int32{0}, collectRefColPos(output.Expr))
					require.True(t, proto.Equal(FindColumn(source.Cols, "g").GeneratedCol.Expr, output.Expr))
				}

				// Reopen the replacement catalog definition for LIKE and TRUNCATE.
				target.Createsql = saved
				mock.ctxt.tables["source_t"] = target
				_, err = runOneStmt(mock, t, "create table clone_t like source_t")
				require.NoError(t, err)
				_, replay, err := ConstructCreateTableSQLForTruncate(mock.CurrentContext(), target)
				require.NoError(t, err)
				require.Len(t, replay.Checks, len(target.Checks))
			})
		}
	}
}

func TestAlterCopyPreservesImplicitSiblingCollation(t *testing.T) {
	mock := NewMockOptimizer(false)
	const sql = "create table source_t (c varchar(8), e varchar(8) collate utf8_bin)"
	source, err := buildTestCreateTableStmt(mock, sql)
	require.NoError(t, err)
	source.Createsql = sql
	source.DefaultCharset = types.EnumCollationGeneralCI
	mock.ctxt.tables["source_t"] = source
	mock.ctxt.objects["source_t"] = &plan.ObjectRef{SchemaName: "tpch", ObjName: "source_t"}
	built, err := runOneStmt(mock, t, "alter table source_t add column n int, algorithm=copy")
	require.NoError(t, err)
	alter := built.GetDdl().GetAlterTable()
	require.NotContains(t, alter.CreateTmpTableSql, "DEFAULT CHARACTER SET")
	stmt, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	create := stmt.(*tree.CreateTable)
	create.InheritedTableDefault = tree.NewInheritedTableDefault(alter.CopyTableDef)
	targetPlan, err := BuildPlan(mock.CurrentContext(), create, false)
	require.NoError(t, err)
	target := targetPlan.GetDdl().GetCreateTable().GetTableDef()
	target.Createsql = alter.CreateTmpTableSql
	before, beforeDefault := declaredColumnCollations(t.Context(), source)
	after, afterDefault := declaredColumnCollations(t.Context(), target)
	require.Equal(t, before, after)
	require.Equal(t, beforeDefault, afterDefault)
	require.Equal(t, source.DefaultCharset, target.DefaultCharset)
}

func TestAlterCopyKeepsReleasedTemporalCheckSubtree(t *testing.T) {
	for _, op := range []string{"=", "<>"} {
		t.Run(op, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			sql := "create table source_t (id int primary key, ts timestamp(0), d datetime(6), s varchar(8), " +
				"constraint keep_rule check (ts " + op + " d and s <> ''))"
			source, err := buildTestCreateTableStmt(mock, sql)
			require.NoError(t, err)
			check := source.Checks[0]
			fresh := check.Check.GetF().Args[0]
			require.True(t, function.IsFullPrecisionTemporalComparison(fresh.GetF().Func.Obj))
			ctx := context.WithValue(t.Context(), legacyTemporalComparisonBindingKey{}, true)
			check.Check, err = bindCheckExpr(ctx, source, check.OriginSql, -1)
			require.NoError(t, err)
			legacy := check.Check.GetF().Args[0]
			_, slot := function.DecodeOverloadID(legacy.GetF().Func.Obj)
			require.Zero(t, slot)
			require.EqualValues(t, types.T_timestamp, legacy.GetF().Args[1].Typ.Id)
			require.Zero(t, legacy.GetF().Args[1].Typ.Scale)
			require.EqualValues(t, 6, fresh.GetF().Args[1].Typ.Scale)

			mock.ctxt.tables["source_t"] = source
			mock.ctxt.objects["source_t"] = &ObjectRef{SchemaName: "tpch", ObjName: "source_t"}
			built, err := runOneStmt(mock, t, "alter table source_t modify s varchar(16), algorithm=copy")
			require.NoError(t, err)
			replacement := built.GetDdl().GetAlterTable()
			verify := func(def *TableDef) {
				t.Helper()
				require.Len(t, def.Checks, 1)
				args := def.Checks[0].Check.GetF().Args
				require.True(t, proto.Equal(legacy, args[0]))
				require.EqualValues(t, 16, args[1].GetF().Args[0].Typ.Width)
			}
			verify(replacement.CopyTableDef)
			stmt, err := mysql.ParseOne(t.Context(), replacement.CreateTmpTableSql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			create := stmt.(*tree.CreateTable)
			create.InheritedChecks = tree.InheritedChecks(replacement.CopyTableDef)
			replayed, err := BuildPlan(mock.CurrentContext(), create, false)
			require.NoError(t, err)
			verify(replayed.GetDdl().GetCreateTable().GetTableDef())
		})
	}
}

func TestAlterInplaceModifyRecoversOriginalDeclarations(t *testing.T) {
	for _, extra := range []string{"", ", rename column g to h"} {
		t.Run("modify"+extra, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			const sql = "create table source_t (a int check (a > 0), g int as (`1` + 1) stored, `1` int, c varchar(8) collate utf8mb4_general_ci)"
			source, err := buildTestCreateTableStmt(mock, sql)
			require.NoError(t, err)
			wantCheck := source.Checks[0].Check
			source.Checks, source.Createsql = nil, sql
			const unquoted = "(1 + 1)"
			gen := FindColumn(source.Cols, "g").GeneratedCol
			gen.OriginString = unquoted
			mock.ctxt.tables["source_t"] = source
			mock.ctxt.objects["source_t"] = &ObjectRef{SchemaName: "tpch", ObjName: "source_t"}

			built, err := runOneStmt(mock, t, "alter table source_t modify column c varchar(12) collate utf8mb4_general_ci"+extra+", algorithm=inplace")
			require.NoError(t, err)
			target := built.GetDdl().GetAlterTable().CopyTableDef
			require.Contains(t, target.Createsql, "CHECK (`a` > 0)")
			require.Contains(t, target.Createsql, "AS ((`1` + 1))")
			require.EqualValues(t, 12, FindColumn(target.Cols, "c").Typ.Width)
			require.EqualValues(t, types.CharsetUTF8, FindColumn(target.Cols, "c").Typ.EnumEncoding)
			require.Empty(t, source.Checks)
			require.Equal(t, sql, source.Createsql)
			require.Equal(t, unquoted, gen.OriginString)

			var savedSQL string
			for _, def := range target.Defs {
				for _, property := range def.GetProperties().GetProperties() {
					if property.Key == catalog.SystemRelAttr_CreateSQL {
						savedSQL = property.Value
					}
				}
			}
			require.Equal(t, target.Createsql, savedSQL)
			reopened := DeepCopyTableDef(target, true)
			reopened.Createsql = savedSQL
			mock.ctxt.tables["source_t"] = reopened
			like, err := runOneStmt(mock, t, "create table clone_t like source_t")
			require.NoError(t, err)
			ddl, truncate, err := ConstructCreateTableSQLForTruncate(mock.CurrentContext(), reopened)
			require.NoError(t, err)
			require.Contains(t, ddl, "AS ((`1` + 1))")
			output := "g"
			if extra != "" {
				output = "h"
			}
			for _, replay := range []*TableDef{target, truncate, like.GetDdl().GetCreateTable().GetTableDef()} {
				require.Len(t, replay.Checks, 1)
				require.True(t, proto.Equal(wantCheck, replay.Checks[0].Check))
				require.True(t, proto.Equal(gen.Expr, FindColumn(replay.Cols, output).GeneratedCol.Expr))
			}
		})
	}
}

func TestPartitionProvesSavedDateFallback(t *testing.T) {
	for _, tc := range []struct {
		expr      string
		savedType types.T
	}{
		{"ifnull(d,s)", types.T_date},
		{"coalesce(d,b)", types.T_date},
		{"coalesce(d,b,c)", types.T_blob},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			sql := "create table src (id int primary key, d date, s varchar(24), b varbinary(24), c varbinary(24), " +
				"g varchar(40) as (" + tc.expr + ") stored) partition by hash(id) partitions 2"
			table, err := buildTestCreateTableStmt(NewMockOptimizer(false), sql)
			require.NoError(t, err)
			stmt, err := mysql.ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			create := stmt.(*tree.CreateTable)
			require.NoError(t, ValidatePartitionGeneratedDeclarations(t.Context(), table, create))
			decl := create.Defs[5].(*tree.ColumnTableDef).Attributes[0].(*tree.AttributeGeneratedAlways)
			col := table.Cols[5]
			legacy := context.WithValue(t.Context(), legacyDateFallbackBindingKey{}, true)
			saved, err := bindGeneratedColumnExpression(legacy, decl.Expr, col.Typ, col.Name, table.Cols)
			require.NoError(t, err)
			conditional := *schemaExprAfterImplicitCasts(&saved)
			require.Equal(t, tc.savedType, types.T(conditional.Typ.Id))
			require.False(t, proto.Equal(col.GeneratedCol.Expr, saved))
			col.GeneratedCol.Expr = saved
			require.NoError(t, ValidatePartitionGeneratedDeclarations(t.Context(), table, create))
			if tc.savedType == types.T_blob {
				// Preserve the SQL, overload and types but swap the two binary columns.
				args := conditional.GetF().Args
				require.Len(t, args, 3)
				args[1], args[2] = args[2], args[1]
			} else {
				conditional.GetF().Func.Obj = function.EncodeOverloadID(function.NOT_EQUAL, 0)
			}
			require.ErrorContains(t, ValidatePartitionGeneratedDeclarations(t.Context(), table, create), "cannot prove the saved declaration")
		})
	}
}

func TestPartitionProvesReleasedTemporalGeneratedDeclaration(t *testing.T) {
	for _, method := range []string{"HASH", "KEY"} {
		t.Run(method, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			sql := "create table source_t (id int primary key, ts timestamp(0), d datetime(6), " +
				"g bool as (ts = d) stored) partition by " + method + "(id) partitions 2"
			source, err := buildTestCreateTableStmt(mock, sql)
			require.NoError(t, err)
			stmt, err := mysql.ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			create := stmt.(*tree.CreateTable)
			require.NoError(t, ValidatePartitionGeneratedDeclarations(t.Context(), source, create))
			decl := create.Defs[3].(*tree.ColumnTableDef).Attributes[0].(*tree.AttributeGeneratedAlways)
			column := source.Cols[3]
			legacyCtx := context.WithValue(t.Context(), legacyTemporalComparisonBindingKey{}, true)
			column.GeneratedCol.Expr, err = bindGeneratedColumnExpression(legacyCtx, decl.Expr, column.Typ, column.Name, source.Cols)
			require.NoError(t, err)
			require.NoError(t, ValidatePartitionGeneratedDeclarations(t.Context(), source, create))
			fake := DeepCopyTableDef(source, true)
			comparison := *schemaExprAfterImplicitCasts(&fake.Cols[3].GeneratedCol.Expr)
			_, slot := function.DecodeOverloadID(comparison.GetF().Func.Obj)
			require.Zero(t, slot)
			cast := comparison.GetF().Args[1]
			require.Zero(t, cast.Typ.Scale)
			cast.GetF().Args[1].Typ.Scale = 6
			require.ErrorContains(t, ValidatePartitionGeneratedDeclarations(t.Context(), fake, create), "cannot prove the saved declaration")

			fake = DeepCopyTableDef(source, true)
			comparison = *schemaExprAfterImplicitCasts(&fake.Cols[3].GeneratedCol.Expr)
			comparison.GetF().Func.Obj = function.EncodeOverloadID(function.NOT_EQUAL, 0)
			require.ErrorContains(t, ValidatePartitionGeneratedDeclarations(t.Context(), fake, create), "cannot prove the saved declaration")
		})
	}
}

func TestReplayKeepsReleasedTemporalBindingsWithTextCollation(t *testing.T) {
	for _, tc := range []struct {
		checkOp, genOp string
		check, gen     []bool
	}{
		{"<>", "=", []bool{false, true, false}, []bool{true, false, false}},
		{"=", "<>", []bool{true, false, false}, []bool{false, true, false}},
	} {
		t.Run(tc.checkOp, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			ddl := "create table source_t (id int primary key, ts timestamp(0), d datetime(6), " +
				"s varchar(8) collate utf8mb4_bin, g bool as (ts " + tc.genOp + " d and s <> '') stored, " +
				"constraint keep_rule check (ts " + tc.checkOp + " d and s <> ''))"
			source, err := buildTestCreateTableStmt(mock, ddl)
			require.NoError(t, err)
			source.Createsql = ddl
			// v4.2.9 stored the collation in CREATE SQL and the VARCHAR at scale 0.
			source.Cols[3].Typ.Scale = 0
			ctx := context.WithValue(t.Context(), legacyTemporalComparisonBindingKey{}, true)
			check, generated := source.Checks[0], source.Cols[4].GeneratedCol
			check.Check, err = bindCheckExpr(ctx, source, check.OriginSql, -1)
			require.NoError(t, err)
			genStmt, err := mysql.ParseOne(t.Context(), "select "+generated.OriginString, 1)
			require.NoError(t, err)
			defer genStmt.Free()
			generated.Expr, err = bindGeneratedColumnExpression(ctx, schemaSelectExpr(genStmt), source.Cols[4].Typ, "g", source.Cols)
			require.NoError(t, err)
			for _, expr := range []*Expr{check.Check, generated.Expr} {
				comparison := (*schemaExprAfterImplicitCasts(&expr)).GetF().Args[0].GetF()
				_, slot := function.DecodeOverloadID(comparison.Func.Obj)
				require.Zero(t, slot)
				require.EqualValues(t, types.T_timestamp, comparison.Args[1].Typ.Id)
				require.Zero(t, comparison.Args[1].GetF().Args[1].Typ.Scale)
			}
			mock.ctxt.tables["source_t"] = source
			mock.ctxt.objects["source_t"] = &ObjectRef{SchemaName: "tpch", ObjName: "source_t"}

			proc := testutil.NewProcess(t)
			defer proc.Free()
			proc.GetSessionInfo().TimeZone = time.UTC
			rows := make([]*batch.Batch, 3)
			for i, input := range []struct{ datetime, text string }{
				{"2024-02-29 13:14:15.123456", "x"},
				{"2024-02-29 13:14:16.123456", "x"},
				{"2024-02-29 13:14:15.123456", ""},
			} {
				row := batch.NewWithSize(4)
				defer row.Clean(proc.Mp())
				row.SetRowCount(1)
				ts, err := types.ParseTimestamp(time.UTC, "2024-02-29 13:14:15", 0)
				require.NoError(t, err)
				d, err := types.ParseDatetime(input.datetime, 6)
				require.NoError(t, err)
				row.Vecs[1], err = vector.NewConstFixed(types.T_timestamp.ToTypeWithScale(0), ts, 1, proc.Mp())
				require.NoError(t, err)
				row.Vecs[2], err = vector.NewConstFixed(types.T_datetime.ToTypeWithScale(6), d, 1, proc.Mp())
				require.NoError(t, err)
				row.Vecs[3], err = vector.NewConstBytes(types.New(types.T_varchar, 8, types.UTF8MB4BinColumnScale), []byte(input.text), 1, proc.Mp())
				require.NoError(t, err)
				rows[i] = row
			}

			verify := func(t *testing.T, table *TableDef) {
				t.Helper()
				require.EqualValues(t, types.UTF8MB4BinColumnScale, FindColumn(table.Cols, "s").Typ.Scale)
				installed := FindColumn(table.Cols, "g").GeneratedCol.Expr
				require.True(t, proto.Equal(generated.Expr, installed), "%s", installed)
				require.True(t, proto.Equal(check.Check, table.Checks[0].Check), "%s", table.Checks[0].Check)
				projections := make([]*Expr, len(table.Cols))
				for i, col := range table.Cols {
					projections[i] = GetColExpr(col.Typ, 0, int32(i))
				}
				checks, err := buildCheckConstraintExprs(NewQueryBuilder(plan.Query_INSERT, mock.CurrentContext(), false, false), table, projections, false)
				require.NoError(t, err)
				require.Len(t, checks, 1)
				checkEval, err := colexec.NewExpressionExecutor(proc, checks[0])
				require.NoError(t, err)
				defer checkEval.Free()
				genEval, err := colexec.NewExpressionExecutor(proc, installed)
				require.NoError(t, err)
				defer genEval.Free()
				for i, row := range rows {
					_, err = checkEval.Eval(proc, []*batch.Batch{row}, nil)
					if tc.check[i] {
						require.NoError(t, err)
					} else {
						var violation *moerr.Error
						require.ErrorAs(t, err, &violation)
						require.Equal(t, moerr.ER_CHECK_CONSTRAINT_VIOLATED, violation.MySQLCode())
					}
					value, err := genEval.Eval(proc, []*batch.Batch{row}, nil)
					require.NoError(t, err)
					require.False(t, value.IsNull(0))
					require.Equal(t, tc.gen[i], vector.GetFixedAtWithTypeCheck[bool](value, 0))
				}
			}
			rebuild := func(t *testing.T, ddl string, source *TableDef) *TableDef {
				t.Helper()
				parsed, err := mysql.ParseOne(t.Context(), ddl, 1)
				require.NoError(t, err)
				defer parsed.Free()
				create := parsed.(*tree.CreateTable)
				create.InheritedTableDefault = tree.NewInheritedTableDefault(source)
				create.InheritedChecks = tree.InheritedChecks(source)
				create.InheritedGenerated = tree.InheritedGenerated(source)
				built, err := BuildPlan(mock.CurrentContext(), create, false)
				require.NoError(t, err)
				return built.GetDdl().GetCreateTable().GetTableDef()
			}
			t.Run("LIKE", func(t *testing.T) {
				like, err := runOneStmt(mock, t, "create table clone_t like source_t")
				require.NoError(t, err)
				verify(t, like.GetDdl().GetCreateTable().GetTableDef())
			})
			t.Run("TRUNCATE", func(t *testing.T) {
				ddl, inherited, err := ConstructCreateTableSQLForTruncate(mock.CurrentContext(), source)
				require.NoError(t, err)
				verify(t, rebuild(t, ddl, inherited))
			})
			t.Run("ALTER COPY", func(t *testing.T) {
				built, err := runOneStmt(mock, t, "alter table source_t add column pad int, algorithm=copy")
				require.NoError(t, err)
				alter := built.GetDdl().GetAlterTable()
				require.Contains(t, strings.SplitN(alter.InsertTmpDataSql, " SELECT ", 2)[0], "`g`")
				verify(t, rebuild(t, alter.CreateTmpTableSql, alter.CopyTableDef))
			})
			t.Run("partial reconstruction", func(t *testing.T) {
				ddl, inherited, err := ConstructCreateTableSQLForTruncate(mock.CurrentContext(), source)
				require.NoError(t, err)
				require.Contains(t, ddl, "varchar(8)")
				table := rebuild(t, strings.Replace(ddl, "varchar(8)", "varchar(16)", 1), inherited)
				checkBefore := check.Check.GetF().Args[0]
				checkAfter := table.Checks[0].Check.GetF().Args
				require.True(t, proto.Equal(checkBefore, checkAfter[0]))
				require.EqualValues(t, 16, checkAfter[1].GetF().Args[0].Typ.Width)
				genBefore := (*schemaExprAfterImplicitCasts(&generated.Expr)).GetF().Args[0]
				gen := FindColumn(table.Cols, "g").GeneratedCol.Expr
				genAfter := (*schemaExprAfterImplicitCasts(&gen)).GetF().Args
				require.True(t, proto.Equal(genBefore, genAfter[0]))
				require.EqualValues(t, 16, genAfter[1].GetF().Args[0].Typ.Width)
			})
			t.Run("unprovable comparison replacement", func(t *testing.T) {
				changed := strings.Replace(ddl, "d datetime(6)", "d datetime(3)", 1)
				parsed, err := mysql.ParseOne(t.Context(), changed, 1)
				require.NoError(t, err)
				defer parsed.Free()
				create := parsed.(*tree.CreateTable)
				create.InheritedGenerated = tree.InheritedGenerated(source)
				_, err = BuildPlan(mock.CurrentContext(), create, false)
				require.ErrorContains(t, err, "cannot preserve binding of generated column 'g'")
			})
			t.Run("explicit generated redefinition", func(t *testing.T) {
				built, err := runOneStmt(mock, t, "alter table source_t modify g bool as (ts "+tc.genOp+" d and s <> '') stored, algorithm=copy")
				require.NoError(t, err)
				alter := built.GetDdl().GetAlterTable()
				require.NotContains(t, strings.SplitN(alter.InsertTmpDataSql, " SELECT ", 2)[0], "`g`")
				gen := FindColumn(rebuild(t, alter.CreateTmpTableSql, alter.CopyTableDef).Cols, "g").GeneratedCol.Expr
				comparison := (*schemaExprAfterImplicitCasts(&gen)).GetF().Args[0].GetF()
				require.True(t, function.IsFullPrecisionTemporalComparison(comparison.Func.Obj))
			})
		})
	}
}

func TestPartitionProvesReleasedDirectTextGeneratedDeclaration(t *testing.T) {
	for _, method := range []string{"hash", "key"} {
		t.Run(method, func(t *testing.T) {
			ctx := t.Context()
			mock := NewMockOptimizer(false)
			ddl := "create table p_text (id int primary key, s varchar(8) collate utf8mb4_bin, " +
				"g varchar(8) as (s) stored) partition by " + method + "(id) partitions "
			parse := func(sql string) *tree.CreateTable {
				t.Helper()
				stmt, err := mysql.ParseOne(ctx, sql, 1)
				require.NoError(t, err)
				t.Cleanup(stmt.Free)
				return stmt.(*tree.CreateTable)
			}

			source, err := buildTestCreateTableStmt(mock, ddl+"2")
			require.NoError(t, err)
			source.Cols[1].Typ.Scale = 0 // 4.2.9 saved the collation only in CREATE SQL.
			original := parse(ddl + "2")
			gen := source.Cols[2].GeneratedCol
			gen.Expr, err = bindGeneratedColumnExpression(ctx, tree.NewUnresolvedColName("s"), source.Cols[2].Typ, "g", source.Cols)
			require.NoError(t, err)
			require.NotNil(t, gen.Expr.GetCol())
			require.Zero(t, gen.Expr.Typ.Scale)
			require.NoError(t, ValidatePartitionGeneratedDeclarations(ctx, source, original))

			replacement := parse(ddl + "4")
			replacement.InheritedGenerated = tree.InheritedGenerated(source)
			built, err := BuildPlan(mock.CurrentContext(), replacement, false)
			require.NoError(t, err)
			parent := built.GetDdl().GetCreateTable().GetTableDef()
			require.EqualValues(t, types.UTF8MB4BinColumnScale, parent.Cols[1].Typ.Scale)
			require.True(t, proto.Equal(gen.Expr, parent.Cols[2].GeneratedCol.Expr))

			saved := persistedReplayCreateSQL(t, parent)
			require.NoError(t, ValidatePartitionGeneratedDeclarations(ctx, parent, parse(saved)))
			data, err := parent.Marshal()
			require.NoError(t, err)
			var reopened TableDef
			require.NoError(t, reopened.Unmarshal(data))
			reopened.Createsql = saved
			require.NoError(t, ValidatePartitionGeneratedDeclarations(ctx, &reopened, parse(reopened.Createsql)))

			wider := DeepCopyTableDef(&reopened, true)
			wider.Cols[1].Typ.Width = 12
			require.ErrorContains(t, ValidatePartitionGeneratedDeclarations(ctx, wider, parse(saved)), "cannot prove the saved declaration")

			cast := DeepCopyTableDef(&reopened, true)
			castDecl := parse(strings.Replace(ddl+"4", "as (s)", "as (cast(s as char(8)))", 1))
			cast.Cols[2].GeneratedCol.OriginString = "cast(s as char(8))"
			require.ErrorContains(t, ValidatePartitionGeneratedDeclarations(ctx, cast, castDecl), "cannot prove the saved declaration")
		})
	}
}

func TestPartitionProvesReleasedNullSafeTemporalGeneratedDeclaration(t *testing.T) {
	for _, method := range []string{"hash", "key"} {
		for _, tc := range []struct {
			name, ts, dt string
			reversed     bool
		}{
			{"columns", "ts", "d", false},
			{"columns_reversed", "ts", "d", true},
			{"constant_datetime", "ts", "cast('2024-02-29 13:14:15.123456' as datetime(6))", false},
			{"constant_timestamp_reversed", "cast('2024-02-29 13:14:15' as timestamp(0))", "d", true},
		} {
			t.Run(method+"/"+tc.name, func(t *testing.T) {
				mock := NewMockOptimizer(false)
				left, right := tc.ts, tc.dt
				if tc.reversed {
					left, right = right, left
				}
				sql := "create table source_t (id int primary key, ts timestamp(0), d datetime(6), " +
					"g bool as (" + left + " <=> " + right + ") stored) partition by " + method + "(id) partitions 2"
				def, err := buildTestCreateTableStmt(mock, sql)
				require.NoError(t, err)
				stmt, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				create := stmt.(*tree.CreateTable)
				generated := def.Cols[3].GeneratedCol
				names := []string{"id", "ts", "d"}
				typs := []Type{def.Cols[0].Typ, def.Cols[1].Typ, def.Cols[2].Typ}
				bindOperand := func(sql string) *Expr {
					t.Helper()
					stmt, err := mysql.ParseOne(t.Context(), "select "+sql, 1)
					require.NoError(t, err)
					defer stmt.Free()
					expr, err := NewGeneratedColBinder(t.Context(), names, typs).BindExpr(schemaSelectExpr(stmt), 0, false)
					require.NoError(t, err)
					return expr
				}
				stamp, date := bindOperand(tc.ts), bindOperand(tc.dt)
				stampType := makeTypeByPlan2Expr(stamp)
				target := makePlan2Type(&stampType)
				target.NotNullable = date.Typ.NotNullable
				require.EqualValues(t, types.T_timestamp, target.Id)
				require.Zero(t, target.Scale)
				cast := &Expr{Typ: target, Expr: &plan.Expr_F{F: &plan.Function{
					Func: getFunctionObjRef(function.EncodeOverloadID(function.CAST, 0), "cast"),
					Args: []*Expr{date, {Typ: target, Expr: &plan.Expr_T{T: &plan.TargetType{}}}},
				}}}
				args := []*Expr{stamp, cast}
				if tc.reversed {
					args[0], args[1] = args[1], args[0]
				}
				comparison := *schemaExprAfterImplicitCasts(&generated.Expr)
				comparison.Expr = &plan.Expr_F{F: &plan.Function{
					Func: getFunctionObjRef(function.EncodeOverloadID(function.NULL_SAFE_EQUAL, 0), "<=>"),
					Args: args,
				}}
				require.NoError(t, ValidatePartitionGeneratedDeclarations(t.Context(), def, create))
				create.InheritedGenerated = tree.InheritedGenerated(def)
				create.PartitionOption.PartBy.Num = 4
				built, err := BuildPlan(mock.CurrentContext(), create, false)
				require.NoError(t, err)
				replayed := FindColumn(built.GetDdl().GetCreateTable().GetTableDef().Cols, "g")
				require.True(t, proto.Equal(generated.Expr, replayed.GeneratedCol.Expr))
				cast.GetF().Args[1].Typ.Scale = 6
				require.ErrorContains(t, ValidatePartitionGeneratedDeclarations(t.Context(), def, create), "cannot prove the saved declaration")
				cast.GetF().Args[1].Typ.Scale = 0
				comparison.GetF().Func.Obj = function.EncodeOverloadID(function.EQUAL, 0)
				require.ErrorContains(t, ValidatePartitionGeneratedDeclarations(t.Context(), def, create), "cannot prove the saved declaration")
			})
		}
	}
}

func persistedReplayCreateSQL(t *testing.T, def *TableDef) string {
	t.Helper()
	for _, entry := range def.Defs {
		for _, prop := range entry.GetProperties().GetProperties() {
			if prop.Key == catalog.SystemRelAttr_CreateSQL {
				require.NotEmpty(t, prop.Value)
				return prop.Value
			}
		}
	}
	t.Fatal("missing persisted CREATE property")
	return ""
}

func TestAlterInplaceRefreshUsesCatalogIndexVisibility(t *testing.T) {
	for _, combined := range []bool{false, true} {
		for _, wantVisible := range []bool{true, false} {
			name := "visible"
			if !wantVisible {
				name = "invisible"
			}
			if combined {
				name += "_combined"
			}
			t.Run(name, func(t *testing.T) {
				mock := NewMockOptimizer(false)
				ddl := "create table source_t (id int primary key, v int, s varchar(8) collate utf8mb4_general_ci, index ix(v)"
				if wantVisible {
					ddl += " invisible"
				}
				ddl += ")"
				source, err := buildTestCreateTableStmt(mock, ddl)
				require.NoError(t, err)
				source.Createsql = ddl
				source.Indexes[0].Visible = false // Released index metadata may omit visibility.
				mock.ctxt.tables["source_t"] = source
				mock.ctxt.objects["source_t"] = &ObjectRef{Obj: 52, ObjName: "source_t", SchemaName: "tpch"}
				ctx := &indexVisibilityTestContext{CompilerContext: mock.CurrentContext()}
				if wantVisible == combined {
					ctx.invisible = []string{"ix"}
				}
				sql := "alter table source_t modify s varchar(12) collate utf8mb4_general_ci, algorithm=inplace"
				if combined {
					sql += ", alter index ix " + strings.TrimSuffix(name, "_combined")
				}
				parsed, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				defer parsed.Free()
				built, err := BuildPlan(ctx, parsed, false)
				require.NoError(t, err)
				target := built.GetDdl().GetAlterTable().CopyTableDef
				saved := persistedReplayCreateSQL(t, target)
				require.Equal(t, saved, target.Createsql)
				reopened, err := buildTestCreateTableStmt(mock, saved)
				require.NoError(t, err)
				require.Equal(t, wantVisible, reopened.Indexes[0].Visible)
			})
		}
	}
}

type partitionMetadataTestService struct {
	partitionservice.PartitionService
	meta partition.PartitionMetadata
}

func (s *partitionMetadataTestService) Enabled() bool { return true }

func (s *partitionMetadataTestService) GetPartitionMetadata(
	context.Context, uint64, client.TxnOperator,
) (partition.PartitionMetadata, error) {
	return s.meta, nil
}

func TestHashKeyPartitionNameReplay(t *testing.T) {
	for _, tc := range []struct {
		method string
		kind   partition.PartitionMethod
	}{
		{"hash", partition.PartitionMethod_Hash},
		{"linear hash", partition.PartitionMethod_LinearHash},
		{"key", partition.PartitionMethod_Key},
		{"linear key", partition.PartitionMethod_LinearKey},
	} {
		t.Run(tc.method, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			ctx := mock.CurrentContext()
			service := &partitionMetadataTestService{meta: partition.PartitionMetadata{
				Method: tc.kind, Description: tc.method + "(k)",
				Partitions: []partition.Partition{{Name: "p0"}, {Name: "p1"}},
			}}
			ctx.GetProcess().Base.PartitionService = service
			source, err := buildTestCreateTableStmt(mock, "create table t (k int) partition by "+tc.method+"(k) partitions 2")
			require.NoError(t, err)
			sql, stmt, err := constructShowCreateTableSQL(ctx, source, nil)
			require.NoError(t, err)
			defer stmt.Free()
			require.Contains(t, sql, "partitions 2")
			require.Empty(t, stmt.(*tree.CreateTable).PartitionOption.Partitions)

			service.meta.Partitions[1].Name = "west`side"
			sql, named, err := constructShowCreateTableSQL(ctx, source, nil)
			require.NoError(t, err)
			defer named.Free()
			require.Contains(t, sql, "partition `p0`, partition `west``side`")
			parts := named.(*tree.CreateTable).PartitionOption.Partitions
			require.Len(t, parts, 2)
			require.Equal(t, "p0", string(parts[0].Name))
			require.Equal(t, "west`side", string(parts[1].Name))
		})
	}
}

func TestAlterInplaceRefreshUsesFinalIndexDefinitions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		method partition.PartitionMethod
	}{
		{name: "hash", method: partition.PartitionMethod_Hash},
		{name: "key", method: partition.PartitionMethod_Key},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			mock.CurrentContext().GetProcess().Base.PartitionService = &partitionMetadataTestService{
				meta: partition.PartitionMetadata{
					Method:      tc.method,
					Description: tc.name + "(k)",
					Partitions:  make([]partition.Partition, 2),
				},
			}
			ddl := "create table source_t (k int, id int, v int, s varchar(8) collate utf8mb4_general_ci, " +
				"primary key (k, id), index obsolete(v)) partition by " + tc.name + "(k) partitions 2"
			source, err := buildTestCreateTableStmt(mock, ddl)
			require.NoError(t, err)
			source.Createsql = ddl
			mock.ctxt.tables["source_t"] = source
			mock.ctxt.objects["source_t"] = &ObjectRef{Obj: 52, ObjName: "source_t", SchemaName: "tpch"}

			alter, err := runOneStmt(mock, t, "alter table source_t modify s varchar(12) collate utf8mb4_general_ci, "+
				"add unique index ux(k,v) invisible, add index ix(v), drop index obsolete, algorithm=inplace")
			require.NoError(t, err)
			target := alter.GetDdl().GetAlterTable().CopyTableDef
			saved := persistedReplayCreateSQL(t, target)
			require.Equal(t, saved, target.Createsql)
			require.Len(t, target.Indexes, 1) // The executor applies the constraint actions separately.
			require.Equal(t, "obsolete", target.Indexes[0].IndexName)

			reopened, err := buildTestCreateTableStmt(mock, saved)
			require.NoError(t, err)
			require.EqualValues(t, 12, FindColumn(reopened.Cols, "s").Typ.Width)
			require.Len(t, reopened.Indexes, 2)
			for _, index := range reopened.Indexes {
				switch index.IndexName {
				case "ux":
					require.True(t, index.Unique)
					require.False(t, index.Visible)
					require.Equal(t, []string{"k", "v"}, index.Parts)
				case "ix":
					require.False(t, index.Unique)
					require.True(t, index.Visible)
					require.Equal(t, "v", index.Parts[0])
				default:
					t.Fatalf("unexpected index %s", index.IndexName)
				}
			}
		})
	}
}

func TestPartitionProvesReleasedUnixTime(t *testing.T) {
	for _, method := range []string{"hash", "key"} {
		for _, input := range []string{"double", "decimal(20,6)", "decimal(12,0)", "decimal(20,0)", "decimal(45,0)", "varchar(20)"} {
			t.Run(method+"_"+input, func(t *testing.T) {
				mock := NewMockOptimizer(false)
				kind := partition.PartitionMethod_Hash
				if method == "key" {
					kind = partition.PartitionMethod_Key
				}
				mock.CurrentContext().GetProcess().Base.PartitionService = &partitionMetadataTestService{
					meta: partition.PartitionMetadata{Method: kind, Description: method + "(id)", Partitions: make([]partition.Partition, 2)},
				}
				const generated = "g datetime(6) as (from_unixtime(s)) stored"
				sql := "create table source_t (id int primary key, s " + input + ", " + generated +
					", f varchar(30) as (from_unixtime(s, '%s.%f')) stored) partition by " + method + "(id) partitions 2"
				source, err := buildTestCreateTableStmt(mock, sql)
				require.NoError(t, err)
				stmt, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				create := stmt.(*tree.CreateTable)
				require.NoError(t, ValidatePartitionGeneratedDeclarations(t.Context(), source, create))
				fresh := DeepCopyExpr(source.Cols[2].GeneratedCol.Expr)
				legacy := context.WithValue(t.Context(), legacyEpochBindingKey{}, true)
				for _, pos := range []int{2, 3} {
					col := source.Cols[pos]
					attr := create.Defs[pos].(*tree.ColumnTableDef).Attributes[0].(*tree.AttributeGeneratedAlways)
					col.GeneratedCol.Expr, err = bindGeneratedColumnExpression(legacy, attr.Expr, col.Typ, col.Name, source.Cols)
					require.NoError(t, err)
				}
				saved := source.Cols[2].GeneratedCol.Expr
				require.Equal(t, "cast_strict", saved.GetF().Func.ObjName)
				call := saved.GetF().Args[0]
				require.Zero(t, call.Typ.Scale)
				require.Zero(t, call.Typ.Width)
				if input == "decimal(45,0)" {
					require.Equal(t, function.EncodeOverloadID(function.FROM_UNIXTIME, 3), call.GetF().Func.Obj)
					require.EqualValues(t, types.T_decimal256, call.GetF().Args[0].Typ.Id)
				} else if input != "varchar(20)" {
					require.Equal(t, function.EncodeOverloadID(function.FROM_UNIXTIME, 2), call.GetF().Func.Obj)
					require.EqualValues(t, types.T_float64, call.GetF().Args[0].Typ.Id)
				}
				require.NoError(t, ValidatePartitionGeneratedDeclarations(t.Context(), source, create))
				require.True(t, proto.Equal(saved, source.Cols[2].GeneratedCol.Expr))
				changed := DeepCopyTableDef(source, true)
				changed.Cols[2].GeneratedCol.Expr.GetF().Args[0].Typ.Scale = 3
				require.ErrorContains(t, ValidatePartitionGeneratedDeclarations(t.Context(), changed, create), "cannot prove the saved declaration")
				registerCopyTestTable(mock, source)
				alter, err := buildSingleStmt(mock, t, "alter table source_t algorithm=copy, modify "+generated)
				require.NoError(t, err)
				redefined := FindColumn(alter.GetDdl().GetAlterTable().CopyTableDef.Cols, "g").GeneratedCol.Expr
				require.True(t, proto.Equal(fresh, redefined), "%s", redefined)
				require.False(t, proto.Equal(saved, redefined))
			})
		}
	}
}

func TestCreateTableLikeRecoversLegacyCheckIntegerCast(t *testing.T) {
	for _, tc := range []struct {
		name      string
		legacySQL string
	}{
		{
			name:      "table check constraint",
			legacySQL: "create table source_t(s varchar(8), constraint c check (cast(s as signed) > 0))",
		},
		{
			name:      "inline column check constraint",
			legacySQL: "create table source_t(s varchar(8) check (cast(s as signed) > 0))",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source, err := buildTestCreateTableStmt(mock, "create table source_t(s varchar(8))")
			require.NoError(t, err)
			require.Empty(t, source.Checks)
			source.Createsql = tc.legacySQL
			mock.ctxt.tables["source_t"] = source

			likeStmt, err := mysql.ParseOne(t.Context(), "create table clone_t like source_t", 1)
			require.NoError(t, err)
			defer likeStmt.Free()
			clonePlan, err := BuildPlan(mock.CurrentContext(), likeStmt, false)
			require.NoError(t, err)
			clone := clonePlan.GetDdl().GetCreateTable().GetTableDef()
			require.Len(t, clone.Checks, 1)
			require.False(t, exprHasFreshIntegerCast(clone.Checks[0].Check),
				"SQL-only CHECK recovery must preserve legacy non-diagnostic CAST provenance")

			// A freshly authored CHECK persists structured metadata with diagnostic CAST
			// and keeps fresh provenance across CREATE TABLE ... LIKE.
			freshSource, err := buildTestCreateTableStmt(mock, tc.legacySQL)
			require.NoError(t, err)
			require.Len(t, freshSource.Checks, 1)
			require.True(t, exprHasFreshIntegerCast(freshSource.Checks[0].Check))
			mock.ctxt.tables["fresh_source_t"] = freshSource

			freshLikeStmt, err := mysql.ParseOne(t.Context(), "create table fresh_clone_t like fresh_source_t", 1)
			require.NoError(t, err)
			defer freshLikeStmt.Free()
			freshClonePlan, err := BuildPlan(mock.CurrentContext(), freshLikeStmt, false)
			require.NoError(t, err)
			freshClone := freshClonePlan.GetDdl().GetCreateTable().GetTableDef()
			require.Len(t, freshClone.Checks, 1)
			require.True(t, exprHasFreshIntegerCast(freshClone.Checks[0].Check))
		})
	}
}
