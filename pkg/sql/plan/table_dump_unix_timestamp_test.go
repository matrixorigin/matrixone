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
	"os"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// The fixture was marshaled from TableDef produced by v4.2.9 BuildPlan for:
// CREATE TABLE released_default (
//
//	negative BIGINT DEFAULT (UNIX_TIMESTAMP('1969-12-31 23:59:59')),
//	positive BIGINT DEFAULT (UNIX_TIMESTAMP('1970-01-01 00:00:01')));
//
// It exercises saved function IDs without rewriting a current-version plan.
func TestReleasedUnixTimestampDefaultAfterUpgrade(t *testing.T) {
	data, err := os.ReadFile("testdata/v429_unix_timestamp_default.pb")
	require.NoError(t, err)
	var table planpb.TableDef
	require.NoError(t, proto.Unmarshal(data, &table))
	require.Equal(t, "released_default", table.Name)
	require.GreaterOrEqual(t, len(table.Cols), 2)

	proc := newPlanTestProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	compiler := NewMockCompilerContext(true, proc)
	compiler.tables[table.Name] = &table
	compiler.objects[table.Name] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: table.Name, Obj: int64(table.TblId)}
	stmt, err := mysql.ParseOne(t.Context(), "insert into tpch.released_default values ()", 1)
	require.NoError(t, err)
	defer stmt.Free()
	insert, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	require.Equal(t, planpb.Query_INSERT, insert.GetQuery().StmtType)
	var insertDefaults []*planpb.Expr
	for _, node := range insert.GetQuery().Nodes {
		if node.NodeType != planpb.Node_VALUE_SCAN || node.RowsetData == nil {
			continue
		}
		for _, col := range node.RowsetData.Cols {
			for _, row := range col.Data {
				insertDefaults = append(insertDefaults, row.Expr)
				found := false
				require.NoError(t, planpb.VisitExprTree(row.Expr, func(expr *planpb.Expr) error {
					if fn := expr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "unix_timestamp" {
						id, overload := function.DecodeOverloadID(fn.Func.Obj)
						require.Equal(t, int32(function.UNIX_TIMESTAMP), id)
						require.Equal(t, int32(2), overload)
						found = true
					}
					return nil
				}))
				require.True(t, found, "omitted column must use the saved overload")
			}
		}
	}
	require.Len(t, insertDefaults, 2, "omitted columns must populate the values scan")

	for i, tc := range []struct {
		name   string
		isNull bool
		value  int64
	}{
		{"negative", true, 0},
		{"positive", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := table.Cols[i]
			require.Equal(t, tc.name, col.Name)
			found := false
			require.NoError(t, planpb.VisitExprTree(col.Default.Expr, func(expr *planpb.Expr) error {
				if fn := expr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "unix_timestamp" {
					id, overload := function.DecodeOverloadID(fn.Func.Obj)
					require.Equal(t, int32(function.UNIX_TIMESTAMP), id)
					require.Equal(t, int32(2), overload)
					found = true
				}
				return nil
			}))
			require.True(t, found)
			executor, err := colexec.NewExpressionExecutor(proc, insertDefaults[i])
			require.NoError(t, err)
			defer executor.Free()
			result, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			require.Equal(t, tc.isNull, result.IsNull(0))
			if !tc.isNull {
				require.Equal(t, tc.value, vector.GetFixedAtNoTypeCheck[int64](result, 0))
			}
		})
	}
}

func TestPersistedUnixTimestampDefaultRetainsReleasedOverload(t *testing.T) {
	proc := newPlanTestProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	compiler := NewMockCompilerContext(false, proc)
	stmt, err := mysql.ParseOne(t.Context(), "create table t("+
		"future bigint default (unix_timestamp('3001-01-20 00:00:00')),"+
		"in_range bigint default (unix_timestamp('3001-01-18 23:59:58')))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	current := built.GetDdl().GetCreateTable().GetTableDef()
	legacy := proto.Clone(current).(*planpb.TableDef)
	for _, col := range legacy.Cols[:2] {
		found := false
		require.NoError(t, planpb.VisitExprTree(col.Default.Expr, func(expr *planpb.Expr) error {
			if fn := expr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "unix_timestamp" {
				fid, overload := function.DecodeOverloadID(fn.Func.Obj)
				require.Equal(t, int32(function.UNIX_TIMESTAMP), fid)
				require.Equal(t, int32(6), overload)
				fn.Func.Obj = function.EncodeOverloadID(fid, 2)
				found = true
			}
			return nil
		}))
		require.True(t, found)
	}
	encoded, err := proto.Marshal(legacy)
	require.NoError(t, err)
	var restored planpb.TableDef
	require.NoError(t, proto.Unmarshal(encoded, &restored))
	_, err = AnalyzeTableDumpBindings(compiler, &restored, &restored)
	require.NoError(t, err)
	_, err = AnalyzeTableDumpBindings(compiler, current, &restored)
	require.NoError(t, err)
	evaluate := func(col *planpb.ColDef) int64 {
		t.Helper()
		expr, err := getDefaultExprForAssignment(t.Context(), col, "", proc, false)
		require.NoError(t, err)
		executor, err := colexec.NewExpressionExecutor(proc, expr)
		require.NoError(t, err)
		defer executor.Free()
		result, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
		require.NoError(t, err)
		return vector.GetFixedAtNoTypeCheck[int64](result, 0)
	}
	require.Equal(t, int64(0), evaluate(current.Cols[0]))
	require.Equal(t, int64(32536857600), evaluate(restored.Cols[0]))
	require.Equal(t, int64(32536771198), evaluate(current.Cols[1]))
	require.Equal(t, int64(32536771198), evaluate(restored.Cols[1]))
}

func TestTableDumpV1UnixTimestampDefaultWithStableLiteral(t *testing.T) {
	proc := newPlanTestProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	compiler := NewMockCompilerContext(false, proc)
	stmt, err := mysql.ParseOne(t.Context(),
		"create table t(a bigint default (unix_timestamp('1971-01-01 00:00:00')))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	current := built.GetDdl().GetCreateTable().GetTableDef()
	legacy := proto.Clone(current).(*planpb.TableDef)
	changed := false
	require.NoError(t, planpb.VisitExprTree(legacy.Cols[0].Default.Expr, func(expr *planpb.Expr) error {
		if fn := expr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "unix_timestamp" {
			id, overload := function.DecodeOverloadID(fn.Func.Obj)
			require.Equal(t, int32(function.UNIX_TIMESTAMP), id)
			require.Equal(t, int32(6), overload)
			fn.Func.Obj = function.EncodeOverloadID(id, 2)
			changed = true
		}
		return nil
	}))
	require.True(t, changed)

	for _, tc := range []struct {
		name string
		def  *planpb.TableDef
	}{{"current", current}, {"legacy", legacy}} {
		t.Run(tc.name, func(t *testing.T) {
			before := proto.Clone(tc.def)
			_, err := AnalyzeTableDumpBindings(compiler, tc.def, tc.def)
			require.NoError(t, err)
			sensitive, err := AnalyzeTableDumpBindings(compiler, tc.def, nil)
			require.NoError(t, err)
			require.False(t, sensitive, "v1 restore has no bound payload, but these overloads agree for the literal")
			require.True(t, proto.Equal(before, tc.def))
		})
	}
}

func TestTableDumpV1UnixTimestampBoundaryRemainsSensitive(t *testing.T) {
	for _, value := range []string{"1970-01-01 00:00:00", "3001-01-20 00:00:00"} {
		t.Run(value, func(t *testing.T) {
			proc := newPlanTestProcess(t)
			proc.GetSessionInfo().TimeZone = time.UTC
			compiler := NewMockCompilerContext(false, proc)
			stmt, err := mysql.ParseOne(t.Context(),
				"create table t(a bigint default (unix_timestamp('"+value+"')))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(compiler, stmt, false, nil)
			require.NoError(t, err)
			def := built.GetDdl().GetCreateTable().GetTableDef()
			sensitive, err := AnalyzeTableDumpBindings(compiler, def, nil)
			require.NoError(t, err)
			require.True(t, sensitive, "v1 has no payload to distinguish the changed range semantics")
		})
	}
}

func TestTableDumpV1UnixTimestampBoundaryRestoresSavedLegacyBinding(t *testing.T) {
	proc := newPlanTestProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	compiler := NewMockCompilerContext(false, proc)
	stmt, err := mysql.ParseOne(t.Context(),
		"create table t(a bigint default (unix_timestamp('3001-01-20 00:00:00')))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	current := built.GetDdl().GetCreateTable().GetTableDef()
	legacy := proto.Clone(current).(*planpb.TableDef)
	changed := false
	require.NoError(t, planpb.VisitExprTree(legacy.Cols[0].Default.Expr, func(expr *planpb.Expr) error {
		if fn := expr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "unix_timestamp" {
			id, overload := function.DecodeOverloadID(fn.Func.Obj)
			require.Equal(t, int32(function.UNIX_TIMESTAMP), id)
			require.Equal(t, int32(6), overload)
			fn.Func.Obj = function.EncodeOverloadID(id, 2)
			changed = true
		}
		return nil
	}))
	require.True(t, changed)
	encoded, err := proto.Marshal(legacy)
	require.NoError(t, err)
	var persisted planpb.TableDef
	require.NoError(t, proto.Unmarshal(encoded, &persisted))
	before := proto.Clone(&persisted)
	restored, changed, err := RecoverTableDumpV1Bindings(compiler, &persisted)
	require.NoError(t, err)
	require.False(t, changed)
	require.Nil(t, restored)
	require.True(t, proto.Equal(before, &persisted))
	forged := proto.Clone(&persisted).(*planpb.TableDef)
	forged.Cols[0].Default.Expr.Typ.Scale++
	_, _, err = RecoverTableDumpV1Bindings(compiler, forged)
	require.ErrorContains(t, err, "cannot verify bound default expression")
	_, _, err = RecoverTableDumpV1Bindings(compiler, current)
	require.ErrorContains(t, err, "legacy table dump cannot verify persisted expression bindings")
}

func TestTableDumpV1UnixTimestampDatetimeRemainsSensitive(t *testing.T) {
	proc := newPlanTestProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	compiler := NewMockCompilerContext(false, proc)
	stmt, err := mysql.ParseOne(t.Context(),
		"create table t(a bigint default (unix_timestamp(cast('1971-01-01 00:00:00' as datetime))))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	def := built.GetDdl().GetCreateTable().GetTableDef()
	sensitive, err := AnalyzeTableDumpBindings(compiler, def, nil)
	require.NoError(t, err)
	require.True(t, sensitive, "v1 cannot distinguish the earlier DATETIME-to-string binding")
}

func TestTableDumpReleasedUnixTimestampDatetimeOverload(t *testing.T) {
	proc := newPlanTestProcess(t)
	proc.GetSessionInfo().TimeZone = time.UTC
	compiler := NewMockCompilerContext(false, proc)
	stmt, err := mysql.ParseOne(t.Context(),
		"create table t(a bigint default (unix_timestamp(cast('3001-01-20 00:00:00' as datetime))))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	current := built.GetDdl().GetCreateTable().GetTableDef()
	legacy := proto.Clone(current).(*planpb.TableDef)
	found := false
	require.NoError(t, planpb.VisitExprTree(legacy.Cols[0].Default.Expr, func(expr *planpb.Expr) error {
		if fn := expr.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "unix_timestamp" {
			fid, overload := function.DecodeOverloadID(fn.Func.Obj)
			require.Equal(t, int32(8), overload)
			fn.Func.Obj = function.EncodeOverloadID(fid, 4)
			found = true
		}
		return nil
	}))
	require.True(t, found)
	_, err = AnalyzeTableDumpBindings(compiler, legacy, legacy)
	require.NoError(t, err)
	_, err = AnalyzeTableDumpBindings(compiler, current, legacy)
	require.NoError(t, err)
}

func TestTableDumpHistoricalUnixTimestampDatetimeDefault(t *testing.T) {
	for _, tc := range []struct{ name, value, column string }{
		{"seconds", "2024-01-01 01:02:03", "bigint"},
		{"fractional", "2024-01-01 01:02:03.123456", "decimal(38,6)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := newPlanTestProcess(t)
			proc.GetSessionInfo().TimeZone = time.UTC
			compiler := NewMockCompilerContext(false, proc)
			sql := "create table historical_datetime (a " + tc.column +
				" default (unix_timestamp(cast('" + tc.value + "' as datetime))), " +
				"b varchar(64) default (monthname('2024-01-01')))"
			stmt, err := mysql.ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			build := func(legacy bool) *planpb.TableDef {
				var ctx CompilerContext = compiler
				if legacy {
					ctx = tableDumpBindContext{CompilerContext: compiler,
						ctx: function.WithLegacyUnixTimestampDatetime(compiler.GetContext())}
				}
				built, buildErr := BuildPlan(ctx, stmt, false, nil)
				require.NoError(t, buildErr)
				return built.GetDdl().GetCreateTable().GetTableDef()
			}
			source, target := build(true), build(false)
			require.False(t, sameTableDumpBoundExpression(source.Cols[0].Default.Expr, target.Cols[0].Default.Expr),
				"source=%s target=%s", source.Cols[0].Default.Expr, target.Cols[0].Default.Expr)
			data, err := proto.Marshal(source)
			require.NoError(t, err)
			var restored planpb.TableDef
			require.NoError(t, proto.Unmarshal(data, &restored))
			snapshot := proto.Clone(&restored)
			_, err = AnalyzeTableDumpBindings(compiler, &restored, &restored)
			require.NoError(t, err)
			_, err = AnalyzeTableDumpBindings(compiler, target, &restored)
			require.NoError(t, err)
			require.True(t, proto.Equal(snapshot, &restored))

			forged := proto.Clone(&restored).(*planpb.TableDef)
			forged.Cols[0].Default.Expr.Typ.Scale++
			_, err = AnalyzeTableDumpBindings(compiler, target, forged)
			require.ErrorContains(t, err, "cannot verify bound default expression a")
		})
	}
}
