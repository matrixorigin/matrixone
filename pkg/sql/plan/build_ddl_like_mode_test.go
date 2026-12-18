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

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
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
	require.NoError(t, RecoverLegacyChecks(mock.CurrentContext(), view))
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
			require.Error(t, RecoverLegacyChecks(mock.CurrentContext(), source))
			require.True(t, proto.Equal(before, source), "failed recovery mutated source metadata")

			// A rejected attempt must not poison the next valid bind.
			source.Createsql = "create table source_t(a int, constraint positive check (a > 0))"
			require.NoError(t, RecoverLegacyChecks(mock.CurrentContext(), source))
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

type likePartitionService struct {
	partitionservice.PartitionService
	meta partition.PartitionMetadata
}

func (s likePartitionService) Enabled() bool { return true }

func (s likePartitionService) GetPartitionMetadata(context.Context, uint64, client.TxnOperator) (partition.PartitionMetadata, error) {
	return s.meta, nil
}

func TestCreateTableLikeRetainsReleaseBindingsAndPartitionReplay(t *testing.T) {
	for _, method := range []string{"ordinary", "hash", "key"} {
		t.Run(method, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			suffix := ""
			if method != "ordinary" {
				suffix = " partition by " + method + "(id) partitions 2"
			}
			source, err := buildTestCreateTableStmt(mock, "create table src (id int primary key, v varchar(64), "+
				"g varchar(10) as (left(hex(compress(v)),10)) stored, constraint pos check (id>0) not enforced)"+suffix)
			require.NoError(t, err)
			mock.ctxt.tables["src"] = source
			if method != "ordinary" {
				source.Partition = &plan.Partition{}
				meta := partition.PartitionMetadata{Description: method + "(id)", Partitions: make([]partition.Partition, 2)}
				meta.Method = partition.PartitionMethod_Hash
				if method == "key" {
					meta.Method = partition.PartitionMethod_Key
				}
				mock.ctxt.GetProcess().Base.PartitionService = likePartitionService{meta: meta}
			}
			require.NoError(t, visitPlanExprTree(FindColumn(source.Cols, "g").GeneratedCol.Expr, func(node *plan.Expr) error {
				if f := node.GetF().GetFunc(); f.GetObjName() == "compress" {
					f.Obj = function.EncodeOverloadID(387, 0)
				}
				return nil
			}))

			p, err := buildSingleStmt(mock, t, "create table dst like src")
			require.NoError(t, err)
			cloned := p.GetDdl().GetCreateTable()
			require.Len(t, cloned.TableDef.Checks, 1)
			require.False(t, cloned.TableDef.CheckEnforced("pos"))
			if method != "ordinary" {
				require.Contains(t, strings.ToLower(cloned.RawSQL), "constraint `pos` check")
				replay, err := mysql.ParseOne(t.Context(), cloned.RawSQL, 1)
				require.NoError(t, err)
				defer replay.Free()
				require.NotNil(t, replay.(*tree.CreateTable).PartitionOption)
				var catalogSQL string
				for _, def := range cloned.TableDef.Defs {
					for _, property := range def.GetProperties().GetProperties() {
						if property.Key == catalog.SystemRelAttr_CreateSQL {
							catalogSQL = property.Value
						}
					}
				}
				require.Equal(t, cloned.RawSQL, catalogSQL)
			}

			for _, def := range []*plan.TableDef{source, cloned.TableDef} {
				func() {
					proc := testutil.NewProcess(t)
					defer proc.Free()
					v, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte(strings.Repeat("A", 40)), 1, proc.Mp())
					require.NoError(t, err)
					defer v.Free(proc.Mp())
					row := batch.NewWithSize(len(def.Cols))
					row.Vecs[1] = v
					row.SetRowCount(1)
					eval, err := colexec.NewExpressionExecutor(proc, FindColumn(def.Cols, "g").GeneratedCol.Expr)
					require.NoError(t, err)
					defer eval.Free()
					result, err := eval.Eval(proc, []*batch.Batch{row}, nil)
					require.NoError(t, err)
					require.Equal(t, "2800000072", result.GetStringAt(0))
				}()
			}
		})
	}
}

func TestGeneratedColumnQuotedIdentifierReplay(t *testing.T) {
	for _, released := range []bool{false, true} {
		mock := NewMockOptimizer(false)
		const ddl = "create table quoted (`a b` int, g int as (`a b`+1) stored)"
		source, err := buildTestCreateTableStmt(mock, ddl)
		require.NoError(t, err)
		origin := FindColumn(source.Cols, "g").GeneratedCol
		require.Contains(t, origin.OriginString, "`a b`")
		if released {
			origin.OriginString = strings.ReplaceAll(origin.OriginString, "`", "")
		}
		source.Createsql = ddl
		mock.ctxt.tables[source.Name] = source
		mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name}

		sql, ast, err := ConstructCreateTableSQL(mock.CurrentContext(), source, nil, false, nil)
		require.NoError(t, err)
		defer ast.Free()
		require.Contains(t, sql, "(`a b` + 1)")
		clone, err := buildSingleStmt(mock, t, "create table clone like quoted")
		require.NoError(t, err)
		require.Equal(t, origin.Expr, FindColumn(clone.GetDdl().GetCreateTable().TableDef.Cols, "g").GeneratedCol.Expr)
		alter, err := buildSingleStmt(mock, t, "alter table quoted add column spare int, algorithm=copy")
		require.NoError(t, err)
		require.Contains(t, alter.GetDdl().GetAlterTable().CreateTmpTableSql, "(`a b` + 1)")
		retyped, err := buildSingleStmt(mock, t, "alter table quoted change `a b` `a b` bigint, algorithm=copy")
		require.NoError(t, err)
		require.Contains(t, retyped.GetDdl().GetAlterTable().CreateTmpTableSql, "(`a b` + 1)")
	}
}
