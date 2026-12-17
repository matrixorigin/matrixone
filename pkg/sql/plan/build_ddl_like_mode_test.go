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
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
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
		"create table source_t(a int, check (a > 0), check (a < 10) not enforced)",
		"create table source_t(a int check (a > 0), b int check (b > 0))",
		"create table source_t(a int check (a > 0) not enforced)",
		"create table source_t clone /* CHECK */",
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
			require.Equal(t, tc.checkName, clone.Checks[0].Name)
			require.Equal(t, tc.checkOrigin, clone.Checks[0].OriginSql)
			var createSQL string
			for _, def := range clone.Defs {
				for _, property := range def.GetProperties().GetProperties() {
					if property.Key == catalog.SystemRelAttr_CreateSQL {
						createSQL = property.Value
					}
				}
			}
			require.Contains(t, createSQL, tc.persistedText)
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
	const createSQL = "CREATE TABLE source_t (`a b` INT, g INT AS (`a b` + 1) STORED)"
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
		require.Equal(t, []int32{0}, collectRefColPos(generated.Expr))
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
