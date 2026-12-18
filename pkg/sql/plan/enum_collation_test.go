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
	"context"
	"errors"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestEnumAssignmentDDLIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, ddl         string
		wantIdentity      uint32
		wantOrdinal       types.Enum
		inherited, reject bool
	}{
		{"explicit binary", "create table t(e enum('A','a') collate utf8mb4_bin)", types.EnumCollationUTF8Bin, 2, false, false},
		{"explicit general ci", "create table t(e enum('A','Other') collate utf8mb4_general_ci)", types.EnumCollationGeneralCI, 1, false, false},
		{"same CREATE default", "create table t(e enum('A','a')) collate=utf8mb4_bin", types.EnumCollationUTF8Bin, 2, false, false},
		{"explicit overrides CREATE default", "create table t(e enum('A','a') collate utf8mb4_bin) collate=utf8mb4_general_ci", types.EnumCollationUTF8Bin, 2, false, false},
		{"column charset overrides table collation", "create table t(e enum('A','a') character set utf8mb4) collate=utf8mb4_general_ci", types.EnumCollationUTF8Bin, 2, false, false},
		{"utf8 table charset", "create table t(e enum('A','a')) default charset=utf8", types.EnumCollationUTF8Bin, 2, false, false},
		{"utf8 column charset", "create table t(e enum('A','a') character set utf8) collate=utf8mb4_general_ci", types.EnumCollationUTF8Bin, 2, false, false},
		{"utf8 general ci", "create table t(e enum('A','Other') collate utf8_general_ci)", types.EnumCollationGeneralCI, 1, false, false},
		{"bare uses server default", "create table t(e enum('A','a'))", types.EnumCollationUTF8Bin, 2, false, false},
		{"typed legacy overrides displayed options", "create table t(e enum('A','a')) collate=utf8mb4_bin", types.EnumCollationLegacy, 1, true, false},
		{"binary padding", "create table t(e enum('B','a ')) collate=utf8mb4_bin", types.EnumCollationUTF8Bin, 2, false, false},
		{"binary duplicate after normalization", "create table t(e enum('a','a ') collate utf8mb4_bin)", types.EnumCollationUTF8Bin, 1, false, false},
		{"general ci equivalent duplicate", "create table t(e enum('a','A ') collate utf8mb4_general_ci)", types.EnumCollationGeneralCI, 1, false, false},
		{"unsupported explicit collation", "create table t(e enum('A','a') collate utf8mb4_0900_bin)", 0, 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			parsed, err := mysql.ParseOne(ctx, tc.ddl, 1)
			require.NoError(t, err)
			stmt := parsed.(*tree.CreateTable)
			if tc.inherited {
				stmt.InheritedEnumSetTypes = map[string]Type{
					"e": {Id: int32(types.T_enum), Enumvalues: "A,a", EnumEncoding: types.EnumEncodingLegacy},
				}
			}
			col, err := getCreateColumnType(ctx, stmt, stmt.Defs[0].(*tree.ColumnTableDef), enumCreateTableDefault(stmt.Options))
			if tc.reject {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantIdentity, col.EnumCollation)
			if tc.inherited {
				require.Equal(t, types.EnumEncodingLegacy, col.EnumEncoding)
			} else {
				require.Equal(t, types.EnumEncodingFramed, col.EnumEncoding)
			}
			members, err := types.DecodeEnumMembers(col.Enumvalues, col.EnumEncoding)
			require.NoError(t, err)
			got, err := members.ParseCollated("a", col.EnumCollation)
			require.NoError(t, err)
			require.Equal(t, tc.wantOrdinal, got)
		})
	}
}

func TestEnumAssignmentDomainIncludesCollation(t *testing.T) {
	legacy := Type{Id: int32(types.T_enum), Enumvalues: "A,a"}
	bin := legacy
	bin.EnumCollation = types.EnumCollationUTF8Bin
	require.False(t, isSameColumnType(legacy, bin), "different assignment domains cannot pass through an ordinal")
	require.True(t, isSameColumnType(bin, *DeepCopyType(&bin)), "typed plan copies retain identity")
}

func TestCreateTableEnumSelectBoundarySurvivesPlanCopy(t *testing.T) {
	require.NotEmpty(t, proto.FileDescriptor("plan.proto"))
	ddl := &planpb.DataDefinition{
		Definition: &planpb.DataDefinition_CreateTable{CreateTable: &planpb.CreateTable{
			TableDef:             &planpb.TableDef{},
			SpecialSelectStart:   4,
			InvalidDefaultColumn: "E",
		}},
	}
	copy := DeepCopyDataDefinition(ddl)
	encoded, err := copy.Marshal()
	require.NoError(t, err)
	var decoded planpb.DataDefinition
	require.NoError(t, decoded.Unmarshal(encoded))
	require.EqualValues(t, 4, decoded.GetCreateTable().GetSpecialSelectStart())
	require.Equal(t, "E", decoded.GetCreateTable().GetInvalidDefaultColumn())
}

func TestEnumTableDefault(t *testing.T) {
	for _, tc := range []struct {
		server, table string
		want          uint32
		unsupported   *planpb.EnumUnsupportedDefault
	}{
		{"utf8mb4_general_ci", "", types.EnumCollationGeneralCI, nil},
		{"", "", types.EnumCollationUTF8Bin, nil},
		{"utf8mb4_general_ci", "collate=utf8mb4_bin", types.EnumCollationUTF8Bin, nil},
		{"utf8mb4_general_ci", "default charset=utf8mb4", types.EnumCollationUTF8Bin, nil},
		{"utf8mb4_general_ci", "default charset=utf8", types.EnumCollationUTF8Bin, nil},
		{"utf8mb4_0900_ai_ci", "", 0, &planpb.EnumUnsupportedDefault{Collation: "utf8mb4_0900_ai_ci"}},
		{"utf8mb4_bin", "collate=utf8mb4_0900_ai_ci", 0, &planpb.EnumUnsupportedDefault{Collation: "utf8mb4_0900_ai_ci"}},
		{"utf8mb4_bin", "default charset=latin1", 0, &planpb.EnumUnsupportedDefault{Charset: "latin1"}},
	} {
		t.Run(tc.server+"/"+tc.table, func(t *testing.T) {
			optimizer := NewMockOptimizer(true)
			optimizer.ctxt.ResolveVariableFunc = func(name string, system, global bool) (any, error) {
				require.Equal(t, "collation_server", name)
				require.True(t, system && global)
				return tc.server, nil
			}
			stmt, err := mysql.ParseOne(t.Context(), "create table t(id int) "+tc.table, 1)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)
			id, unsupported, err := enumTableDefault(&optimizer.ctxt, stmt.(*tree.CreateTable).Options)
			require.NoError(t, err)
			require.Equal(t, tc.want, id)
			require.Equal(t, tc.unsupported, unsupported)
			fallback, err := enumDefaultForTable(&optimizer.ctxt, &TableDef{DefaultCharset: id, EnumUnsupportedDefault: unsupported})
			require.NoError(t, err)
			_, err = resolveEnumColumnCollation(t.Context(), nil, fallback)
			if tc.unsupported != nil {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
	t.Run("server error is preserved", func(t *testing.T) {
		optimizer := NewMockOptimizer(true)
		want := errors.New("global variable unavailable")
		optimizer.ctxt.ResolveVariableFunc = func(string, bool, bool) (any, error) { return nil, want }
		_, _, err := enumTableDefault(&optimizer.ctxt, nil)
		require.ErrorIs(t, err, want)
	})
	t.Run("invalid persisted metadata is rejected", func(t *testing.T) {
		optimizer := NewMockOptimizer(true)
		for _, table := range []*TableDef{
			{EnumUnsupportedDefault: &planpb.EnumUnsupportedDefault{}},
			{DefaultCharset: types.EnumCollationUTF8Bin, EnumUnsupportedDefault: &planpb.EnumUnsupportedDefault{Charset: "latin1"}},
		} {
			_, err := enumDefaultForTable(&optimizer.ctxt, table)
			require.ErrorContains(t, err, "invalid ENUM table default metadata")
		}
	})
}

func TestExternalTableRejectsOrdinalLoadOption(t *testing.T) {
	opt := NewMockOptimizer(false)
	stmt, err := mysql.ParseOne(t.Context(), "create external table ext(e enum('2','1')) infile {'filepath'='/tmp/enum.csv','enum_as_ordinal'='true'}", 1)
	require.NoError(t, err)
	defer stmt.Free()
	_, err = BuildPlan(&opt.ctxt, stmt, false)
	require.ErrorContains(t, err, "enum_as_ordinal")
}

func TestEnumAssignmentBindsSourceOnce(t *testing.T) {
	ctx := t.Context()
	src, err := makeEnumType(ctx, []string{"A", "a", "comma,value"}, types.EnumCollationUTF8Bin)
	require.NoError(t, err)
	dst, err := makeEnumType(ctx, []string{"a", "A"}, types.EnumCollationUTF8Bin)
	require.NoError(t, err)
	source, err := forceAssignmentCastExpr(ctx, makePlan2StringConstExprWithType("A"), src)
	require.NoError(t, err)
	expr, err := forceAssignmentCastExpr(ctx, source, dst)
	require.NoError(t, err)
	fn := expr.GetF()
	require.NotNil(t, fn)
	id, overload := function.DecodeOverloadID(fn.Func.Obj)
	require.EqualValues(t, function.CAST_VALUE_TO_INDEX, id)
	require.EqualValues(t, 3, overload)
	require.Len(t, fn.Args, 6)
	require.Equal(t, dst, expr.Typ)
	require.Equal(t, dst.Enumvalues, fn.Args[0].GetLit().GetSval())
	require.Same(t, source, fn.Args[1])
	require.EqualValues(t, dst.EnumEncoding, fn.Args[2].GetLit().GetI64Val())
	require.EqualValues(t, dst.EnumCollation, fn.Args[3].GetLit().GetI64Val())
	require.Equal(t, src.Enumvalues, fn.Args[4].GetLit().GetSval())
	require.EqualValues(t, src.EnumEncoding, fn.Args[5].GetLit().GetI64Val())
}

func TestTruncatePreservesDefaultsForFutureEnumSet(t *testing.T) {
	for _, server := range []string{"utf8mb4_bin", "utf8mb4_0900_ai_ci"} {
		t.Run(server, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			globalCollation := server
			mock.ctxt.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
				if name == "collation_server" {
					return globalCollation, nil
				}
				return (&MockCompilerContext{}).ResolveVariable(name, true, false)
			}
			source, err := buildTestCreateTableStmt(mock, "CREATE TABLE t(id INT)")
			require.NoError(t, err)
			source.Createsql = "CREATE TABLE t(id INT)"
			globalCollation = "utf8mb4_general_ci"

			ddl, replay, err := ConstructCreateTableSQLForTruncate(&mock.ctxt, source)
			require.NoError(t, err)
			require.NotContains(t, ddl, " COLLATE ")
			stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
			require.NoError(t, err)
			defer stmt.Free()
			create := stmt.(*tree.CreateTable)
			create.InheritedTableDefault = tree.NewInheritedTableDefault(replay)
			built, err := BuildPlan(mock.CurrentContext(), create, false)
			require.NoError(t, err)
			replacement := built.GetDdl().GetCreateTable().GetTableDef()
			require.Equal(t, source.DefaultCharset, replacement.DefaultCharset)
			require.Equal(t, source.EnumUnsupportedDefault, replacement.EnumUnsupportedDefault)
			if source.EnumUnsupportedDefault != nil {
				require.NotSame(t, source.EnumUnsupportedDefault, replacement.EnumUnsupportedDefault)
			}

			declarations, err := mysql.ParseOne(t.Context(), "CREATE TABLE future (e ENUM('x'), s SET('x'))", 1)
			require.NoError(t, err)
			defer declarations.Free()
			for _, col := range declarations.(*tree.CreateTable).Defs {
				typ, err := getTableDDLColumnType(&mock.ctxt, col.(*tree.ColumnTableDef), replacement)
				if server == "utf8mb4_bin" {
					require.NoError(t, err)
					require.EqualValues(t, types.EnumCollationUTF8Bin, typ.EnumCollation)
				} else {
					require.ErrorContains(t, err, server)
				}
			}
		})
	}
}
