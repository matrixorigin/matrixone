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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// trimCalls returns every TRIM call in expr.
func trimCalls(t *testing.T, expr *planpb.Expr) []*planpb.Expr {
	t.Helper()
	var calls []*planpb.Expr
	require.NoError(t, planpb.VisitExprTree(expr, func(node *planpb.Expr) error {
		if fid, _ := function.DecodeOverloadID(node.GetF().GetFunc().GetObj()); fid == function.TRIM {
			calls = append(calls, node)
		}
		return nil
	}))
	return calls
}

func requireTrimOverload(t *testing.T, want int32, expr *planpb.Expr) {
	t.Helper()
	calls := trimCalls(t, expr)
	require.NotEmpty(t, calls)
	for _, call := range calls {
		require.Equal(t, function.EncodeOverloadID(function.TRIM, want), call.GetF().Func.Obj)
	}
}

func buildTrimPlan(t *testing.T, compiler CompilerContext, sql string) *planpb.Plan {
	t.Helper()
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	return built
}

func queryTrimCall(t *testing.T, compiler CompilerContext, sql string) *planpb.Expr {
	t.Helper()
	query := buildTrimPlan(t, compiler, sql).GetQuery()
	require.Len(t, query.Steps, 1)
	project := query.Nodes[query.Steps[0]].ProjectList
	require.Len(t, project, 1)
	return project[0]
}

// evalTrimCall evaluates expr with value in the first column.
func evalTrimCall(t *testing.T, compiler *MockCompilerContext, expr *planpb.Expr, typ planpb.Type, value string) string {
	t.Helper()
	proc := compiler.GetProcess()
	input := batch.NewWithSize(1)
	input.Vecs[0] = vector.NewVec(makeTypeByPlan2Type(typ), proc.Mp())
	defer input.Clean(proc.Mp())
	require.NoError(t, vector.AppendBytes(input.Vecs[0], []byte(value), false, proc.Mp()))
	input.SetRowCount(1)
	exec, err := colexec.NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer exec.Free()
	result, err := exec.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	return result.GetStringAt(0)
}

// A table keeps the TRIM(BOTH) order its expressions were stored with, because
// a stored generated value and a CHECK must not change their meaning. A query
// over the same column removes the leading matches first.
func TestStoredTrimKeepsCatalogBinding(t *testing.T) {
	for _, columnType := range []string{"varchar(20)", "char(20)", "text", "varbinary(20)"} {
		t.Run(columnType, func(t *testing.T) {
			compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
			compiler.tables["t"] = &planpb.TableDef{Name: "t"}
			def := buildTableDumpLabelEraTableDef(t, compiler, `create table t(
				v `+columnType+`,
				g varchar(20) generated always as (trim(both '202' from v)) stored,
				check (trim(both '202' from v) <> 'x'))`)
			generated := FindColumn(def.Cols, "g").GeneratedCol.Expr
			requireTrimOverload(t, 0, generated)
			require.Len(t, def.Checks, 1)
			requireTrimOverload(t, 0, def.Checks[0].Check)
			_, err := AnalyzeTableDumpBindings(compiler, def, def)
			require.NoError(t, err)

			compiler.tables["t"] = def
			compiler.objects["t"] = &ObjectRef{SchemaName: "tpch", ObjName: "t"}
			query := queryTrimCall(t, compiler, "select trim(both '202' from v) from t")
			requireTrimOverload(t, 1, query)
			for _, value := range []string{"20202", "20202202"} {
				require.Equal(t, "20", evalTrimCall(t, compiler, generated, def.Cols[0].Typ, value))
				require.Equal(t, "02", evalTrimCall(t, compiler, query, def.Cols[0].Typ, value))
			}
		})
	}
}

func TestResolvingTrimAgainKeepsOverload(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	def := buildTableDumpLabelEraTableDef(t, compiler,
		"create table t(v varchar(20), g varchar(20) generated always as (trim(both '202' from v)) stored)")
	compiler.tables["t"] = def
	compiler.objects["t"] = &ObjectRef{SchemaName: "tpch", ObjName: "t"}
	for overload, call := range []*planpb.Expr{
		FindColumn(def.Cols, "g").GeneratedCol.Expr,
		queryTrimCall(t, compiler, "select trim(both '202' from v) from t"),
	} {
		requireTrimOverload(t, int32(overload), call)
		calls := trimCalls(t, call)
		require.Len(t, calls, 1)
		call = calls[0]
		fn := call.GetF()
		prepared, err := bindPreparedFuncExprImplByPlanExpr(
			t.Context(), call, fn.Func.ObjName, DeepCopyExprList(fn.Args), nil)
		require.NoError(t, err)
		requireTrimOverload(t, int32(overload), prepared)
		catalog, err := rebindFloatStringFunction(t.Context(), call, DeepCopyExprList(fn.Args))
		require.NoError(t, err)
		requireTrimOverload(t, int32(overload), catalog)
	}
}

// ALTER TABLE ... CONVERT resolves a stored call again when the character set
// of its column changes, without binding the SQL text of the expression.
func TestCharsetConversionKeepsStoredTrim(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	def := buildTableDumpLabelEraTableDef(t, compiler, `create table t(
		v varchar(20),
		g varchar(20) generated always as (trim(both '202' from v)) stored,
		check (trim(both '202' from v) <> 'x')) collate utf8mb4_bin`)
	compiler.tables["t"] = def
	compiler.objects["t"] = &ObjectRef{SchemaName: "tpch", ObjName: "t"}
	alter := buildTrimPlan(t, compiler,
		"alter table t convert to character set utf8mb4 collate utf8mb4_general_ci").GetDdl().GetAlterTable()

	check := func(table *planpb.TableDef) {
		t.Helper()
		require.NotEqual(t, def.Cols[0].Typ.Charset, table.Cols[0].Typ.Charset)
		requireTrimOverload(t, 0, FindColumn(table.Cols, "g").GeneratedCol.Expr)
		require.Len(t, table.Checks, 1)
		requireTrimOverload(t, 0, table.Checks[0].Check)
	}
	check(alter.CopyTableDef)
	ctx, err := WithAlterTableDDLReplay(compiler.GetContext(), "tpch", def, alter.CopyTableDef)
	require.NoError(t, err)
	compiler.SetContext(ctx)
	check(buildTrimPlan(t, compiler, alter.CreateTmpTableSql).GetDdl().GetCreateTable().TableDef)
}
