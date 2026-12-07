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

func TestPartitionLikeIndexOrder(t *testing.T) {
	// The parent acquired a multi-table index before its UNIQUE index. CREATE
	// builds UNIQUE first; each physical component still has to match its parent.
	idx := func(name, role string) *plan.IndexDef {
		return &plan.IndexDef{IndexName: name, IndexAlgoTableType: role}
	}
	parent := []*plan.IndexDef{idx("v", "metadata"), idx("v", "entries"), idx("u", "")}
	child := &plan.CreateTable{
		TableDef:    &plan.TableDef{Indexes: []*plan.IndexDef{idx("u", ""), idx("v", "metadata"), idx("v", "entries")}},
		IndexTables: []*plan.TableDef{{Name: "unique_table"}, {Name: "metadata_table"}, {Name: "entries_table"}},
	}
	require.NoError(t, alignPartitionIndexTables(t.Context(), child, parent))
	require.Equal(t, parent, child.TableDef.Indexes)
	require.Equal(t, "metadata_table", child.IndexTables[0].Name)
	require.Equal(t, "entries_table", child.IndexTables[1].Name)
	require.Equal(t, "unique_table", child.IndexTables[2].Name)

	parent[1] = idx("v", "centroids")
	require.ErrorContains(t, alignPartitionIndexTables(t.Context(), child, parent), "centroids")
}

func TestCreateTableLikePreservesTextCollationMetadata(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	stmt, err := mysql.ParseOne(t.Context(), `create table source_t(
		bin_text varchar(10),
		general_text varchar(10) collate utf8mb4_general_ci,
		packed varchar(10)
	) collate utf8mb4_bin`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
	require.NoError(t, err)
	source := built.GetDdl().GetCreateTable().GetTableDef()
	FindColumn(source.Cols, "packed").Typ.Charset = uint32(types.CharsetBinary)
	mock.ctxt.tables["source_t"] = source

	likeStmt, err := mysql.ParseOne(t.Context(), "create table clone_t like source_t", 1)
	require.NoError(t, err)
	defer likeStmt.Free()
	clonePlan, err := BuildPlan(mock.CurrentContext(), likeStmt, false, nil)
	require.NoError(t, err)
	clone := clonePlan.GetDdl().GetCreateTable().GetTableDef()
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin), clone.DefaultCharset)
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin), FindColumn(clone.Cols, "bin_text").Typ.Charset)
	require.Equal(t, uint32(types.CharsetUTF8), FindColumn(clone.Cols, "general_text").Typ.Charset)
	require.Equal(t, uint32(types.CharsetBinary), FindColumn(clone.Cols, "packed").Typ.Charset)
}

func TestCreateTableLikePreservesStoredUnsupportedDefault(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	stmt, err := mysql.ParseOne(t.Context(), "create table source_t (e enum('a','b') collate utf8mb4_bin)", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
	require.NoError(t, err)
	source := built.GetDdl().GetCreateTable().GetTableDef()
	source.DefaultCharset = 0
	source.EnumUnsupportedDefault = &plan.EnumUnsupportedDefault{Charset: "latin1"}
	mock.ctxt.tables["source_t"] = source

	show, _, err := ConstructCreateTableSQL(&mock.ctxt, source, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, show, "DEFAULT CHARACTER SET `latin1`")
	require.Contains(t, show, "COLLATE utf8mb4_bin")
	likeStmt, err := mysql.ParseOne(t.Context(), "create table clone_t like source_t", 1)
	require.NoError(t, err)
	defer likeStmt.Free()
	clonePlan, err := BuildPlan(mock.CurrentContext(), likeStmt, false, nil)
	require.NoError(t, err)
	clone := clonePlan.GetDdl().GetCreateTable().GetTableDef()
	require.Zero(t, clone.DefaultCharset)
	require.Equal(t, source.EnumUnsupportedDefault, clone.EnumUnsupportedDefault)
	require.NotSame(t, source.EnumUnsupportedDefault, clone.EnumUnsupportedDefault)
	require.Equal(t, types.EnumCollationUTF8Bin, FindColumn(clone.Cols, "e").Typ.EnumCollation)
}

func TestCreateTableLikePreservesGeneralCIDefaultWhenServerUsesBin(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	mock.ctxt.ResolveVariableFunc = func(name string, isSystem, isGlobal bool) (interface{}, error) {
		if name == "collation_server" && isSystem && !isGlobal {
			return "utf8mb4_bin", nil
		}
		return nil, nil
	}
	stmt, err := mysql.ParseOne(t.Context(),
		"create table source_general(v varchar(10)) collate utf8mb4_general_ci", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
	require.NoError(t, err)
	mock.ctxt.tables["source_general"] = built.GetDdl().GetCreateTable().GetTableDef()

	likeStmt, err := mysql.ParseOne(t.Context(),
		"create table clone_general like source_general", 1)
	require.NoError(t, err)
	defer likeStmt.Free()
	clonePlan, err := BuildPlan(mock.CurrentContext(), likeStmt, false, nil)
	require.NoError(t, err)
	clone := clonePlan.GetDdl().GetCreateTable().GetTableDef()
	require.Equal(t, uint32(types.CharsetUTF8), clone.DefaultCharset)
	require.Equal(t, int32(types.T_varchar), FindColumn(clone.Cols, "v").Typ.Id)
	require.Equal(t, uint32(types.CharsetUTF8), FindColumn(clone.Cols, "v").Typ.Charset)
}

func TestCreateTableLikePreservesLegacyBytewiseTextBehavior(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	stmt, err := mysql.ParseOne(t.Context(), `create table source_t(
		legacy_text varchar(10),
		general_text varchar(10) collate utf8mb4_general_ci
	)`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
	require.NoError(t, err)
	source := built.GetDdl().GetCreateTable().GetTableDef()
	source.DefaultCharset = uint32(types.CharsetLegacy)
	FindColumn(source.Cols, "legacy_text").Typ.Charset = uint32(types.CharsetLegacy)
	mock.ctxt.tables["source_t"] = source

	likeStmt, err := mysql.ParseOne(t.Context(), "create table clone_t like source_t", 1)
	require.NoError(t, err)
	defer likeStmt.Free()
	clonePlan, err := BuildPlan(mock.CurrentContext(), likeStmt, false, nil)
	require.NoError(t, err)
	clone := clonePlan.GetDdl().GetCreateTable().GetTableDef()
	// The legacy identity is reconstructed as the explicit bytewise collation;
	// exact zero is not required, but its pre-upgrade ordering is.
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin), clone.DefaultCharset)
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin), FindColumn(clone.Cols, "legacy_text").Typ.Charset)
	require.Equal(t, uint32(types.CharsetUTF8), FindColumn(clone.Cols, "general_text").Typ.Charset)
}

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
		built, err := BuildPlan(mock.CurrentContext(), stmts[0], false, nil)
		require.NoError(t, err)
		return built.GetDdl().GetCreateTable().GetTableDef()
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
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
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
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
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			stmt, err := mysql.ParseOne(t.Context(), "create table source_t(a int check (a > 0))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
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
			clonePlan, err := BuildPlan(mock.CurrentContext(), likeStmt, false, nil)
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
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	source := func() *plan.TableDef {
		stmt, err := mysql.ParseOne(t.Context(), "create table source_t(a int check (a > 0))", 1)
		require.NoError(t, err)
		defer stmt.Free()
		built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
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
			_, err = BuildPlan(mock.CurrentContext(), stmt, false, nil)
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
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			stmt, err := mysql.ParseOne(t.Context(), "create table source_t(a int)", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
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
			legacySQL:     "create table source_t(a int, constraint clone_t_chk_1 check (a > 0))",
			checkName:     "clone_t_chk_1",
			checkOrigin:   "`a` > 0",
			persistedText: "constraint clone_t_chk_1 check (`a` > 0) enforced",
		},
		{
			name:          "column level",
			baseSQL:       "create table source_t(a int)",
			legacySQL:     "create table source_t(a int check (a > 0))",
			checkName:     "clone_t_chk_1",
			checkOrigin:   "`a` > 0",
			persistedText: "constraint clone_t_chk_1 check (`a` > 0) enforced",
		},
		{
			name:          "comment before top level",
			baseSQL:       "create table source_t(a int)",
			legacySQL:     "create table source_t(a int, /* retained */ constraint clone_t_chk_1 check (a > 0))",
			checkName:     "clone_t_chk_1",
			checkOrigin:   "`a` > 0",
			persistedText: "constraint clone_t_chk_1 check (`a` > 0) enforced",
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
			checkName:     "clone_t_chk_1",
			checkOrigin:   "`r` > 0",
			persistedText: "constraint clone_t_chk_1 check (`r` > 0) enforced",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			stmt, err := mysql.ParseOne(t.Context(), tc.baseSQL, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
			require.NoError(t, err)

			source := built.GetDdl().GetCreateTable().GetTableDef()
			require.Empty(t, source.Checks)
			source.Createsql = tc.legacySQL
			mock.ctxt.tables["source_t"] = source

			likeStmt, err := mysql.ParseOne(t.Context(), "create table clone_t like source_t", 1)
			require.NoError(t, err)
			defer likeStmt.Free()
			clonePlan, err := BuildPlan(mock.CurrentContext(), likeStmt, false, nil)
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

// Snapshot/account restore reuses the LIKE planner branch but must keep the
// captured constraint identity: a restored table has to come back with its
// original explicit CHECK names, while an ordinary LIKE (and an ordinary
// CLONE) regenerates <dst>_chk_<n>.
func TestCloneRestorePreservesExplicitCheckNames(t *testing.T) {
	for _, tc := range []struct {
		name           string
		restore        bool
		sessionRestore bool
		cloneLevel     tree.CloneLevelType
		wantName       string
	}{
		{name: "like regenerates", wantName: "clone_t_chk_1"},
		{name: "restore preserves", restore: true, wantName: "ck_positive"},
		{name: "background restore preserves", sessionRestore: true, wantName: "ck_positive"},
		{name: "data branch table regenerates", restore: true, sessionRestore: true, cloneLevel: tree.NormalCloneLevelTable, wantName: "clone_t_chk_1"},
		{name: "data branch database regenerates", restore: true, sessionRestore: true, cloneLevel: tree.NormalCloneLevelDatabase, wantName: "clone_t_chk_1"},
		{name: "normal account clone regenerates", restore: true, sessionRestore: true, cloneLevel: tree.NormalCloneLevelAccount, wantName: "clone_t_chk_1"},
		{name: "normal cluster clone regenerates", restore: true, sessionRestore: true, cloneLevel: tree.NormalCloneLevelCluster, wantName: "clone_t_chk_1"},
		{name: "table restore preserves", cloneLevel: tree.RestoreCloneLevelTable, wantName: "ck_positive"},
		{name: "database restore preserves", cloneLevel: tree.RestoreCloneLevelDatabase, wantName: "ck_positive"},
		{name: "account restore preserves", cloneLevel: tree.RestoreCloneLevelAccount, wantName: "ck_positive"},
		{name: "cluster restore preserves", cloneLevel: tree.RestoreCloneLevelCluster, wantName: "ck_positive"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.GetProcess().GetSessionInfo().IsRestore = tc.sessionRestore
			if tc.cloneLevel != 0 {
				mock.ctxt.SetContext(context.WithValue(mock.ctxt.GetContext(), tree.CloneLevelCtxKey{}, tc.cloneLevel))
			}
			require.Equal(t, tc.wantName == "ck_positive",
				IsCheckConstraintRestoreReplay(mock.ctxt.GetContext(), tc.restore || tc.sessionRestore))
			stmt, err := mysql.ParseOne(t.Context(), "create table source_t(a int, constraint ck_positive check (a > 0))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
			require.NoError(t, err)
			source := built.GetDdl().GetCreateTable().GetTableDef()
			require.Len(t, source.Checks, 1)
			mock.ctxt.tables["source_t"] = source

			raw, err := mysql.ParseOne(t.Context(), "create table clone_t like source_t", 1)
			require.NoError(t, err)
			defer raw.Free()
			createStmt := raw.(*tree.CreateTable)
			var cloneStmt *tree.CloneTable
			if tc.restore {
				cloneStmt = &tree.CloneTable{IsRestore: true}
			}
			got, err := buildCreateTable(mock.CurrentContext(), createStmt, cloneStmt, false)
			require.NoError(t, err)
			clone := got.GetDdl().GetCreateTable().GetTableDef()
			require.Len(t, clone.Checks, 1)
			require.Equal(t, tc.wantName, clone.Checks[0].Name)
			require.Equal(t, "`a` > 0", clone.Checks[0].OriginSql)
		})
	}
}

// CREATE TABLE LIKE must preserve the complete, framed ENUM domain.
func TestCreateTableLikePreservesEnumDomain(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	stmt, err := mysql.ParseOne(t.Context(), "create table legacy_enum_src(v enum('a,b','','red'))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
	require.NoError(t, err)
	source := built.GetDdl().GetCreateTable().GetTableDef()
	mock.ctxt.tables["legacy_enum_src"] = source

	likeStmt, err := mysql.ParseOne(t.Context(), "create table legacy_enum_clone like legacy_enum_src", 1)
	require.NoError(t, err)
	defer likeStmt.Free()
	clonePlan, err := BuildPlan(mock.CurrentContext(), likeStmt, false, nil)
	require.NoError(t, err)
	clone := clonePlan.GetDdl().GetCreateTable().GetTableDef()
	require.Equal(t, FindColumn(source.Cols, "v").Typ, FindColumn(clone.Cols, "v").Typ)
}
