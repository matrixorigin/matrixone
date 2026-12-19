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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/stretchr/testify/require"
)

// The script built-ins run whatever body they are given, so SQL text may not
// call them; only the routine binder does, after resolving a revision.
func TestScriptUdfBuiltinsAreNotCallableFromSQL(t *testing.T) {
	mock := NewMockOptimizer(false, nil)
	for _, sql := range []string{
		`select __mo_starlark_udf('{"definition_schema_version":1,"handler":"main","source":"def main(): return 1"}', cast(null as bigint))`,
		`select __MO_STARLARK_UDF('{}', cast(null as bigint), 1)`,
		`select __mo_jq_udf('{"definition_schema_version":1,"source":"1","arg_names":[]}', cast(null as bigint))`,
		`select n_name from nation where __mo_jq_udf('{}', cast(null as bool), n_nationkey)`,
	} {
		_, err := runOneStmt(mock, t, sql)
		require.ErrorContains(t, err, "not supported", sql)
	}
	// The guard is by name; an ordinary built-in still binds.
	_, err := runOneStmt(mock, t, `select jq('{"a":1}', '.a')`)
	require.NoError(t, err)
}

// A script call binds as a routine call: the arguments are the call's, the
// RoutineCall carries the body, and the call keeps its language's built-in
// id, so the planner sees an internal, volatile call as before.
func TestScriptCallBindsAsRoutineCall(t *testing.T) {
	built, err := buildMultiValuePlan(t, "select sv(n_nationkey), sv(n_nationkey) from nation")
	require.NoError(t, err)
	project := built.GetQuery().Nodes[built.GetQuery().Steps[0]].ProjectList
	require.Len(t, project, 2)
	for _, e := range project {
		f := e.GetF()
		require.NotNil(t, f)
		require.Equal(t, function.EncodeOverloadID(function.STARLARK_UDF, 0), f.Func.Obj)
		require.Len(t, f.Args, 1)
		require.Equal(t, udf.LanguageStarlark, f.RoutineCall.Language)
		require.Contains(t, f.RoutineCall.GetSql().GetBody(), "def main(a): return a")
		require.Empty(t, f.RoutineCall.CallsiteId)
		require.Equal(t, int32(types.T_int64), f.RoutineCall.ReturnType.Id)
	}
	// Two calls of one function on the same arguments are one expression.
	require.True(t, exprStructuralEqual(project[0], project[1]))
	require.NotEmpty(t, built.GetQuery().RoutineDependencies)
}

// As in MySQL, a partition expression calls built-in functions only: a
// user-defined function's body can change after the table is created.
func TestPartitionExpressionRejectsUdf(t *testing.T) {
	for _, sql := range []string{
		"create table pt (a bigint) partition by hash(sv(a)) partitions 2",
		"create table pt (a bigint) partition by range(sv(a)) (partition p0 values less than (10), partition p1 values less than maxvalue)",
		"create table pt (a bigint) partition by list(jv(a).1) (partition p0 values in (1, 2))",
	} {
		_, err := buildMultiValuePlan(t, sql)
		require.ErrorContains(t, err, "This partition function is not allowed", sql)
	}
	_, err := buildMultiValuePlan(t, "create table pt (a bigint) partition by hash(abs(a)) partitions 2")
	require.NoError(t, err)

	// A table created with one before keeps working: ADD PARTITION re-binds
	// its stored definition.
	ctx := &multiValueMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t)), t: t,
		resolved: make(map[string]int)}
	tableDef := &plan.TableDef{
		Name:      "pt",
		DbName:    "tpch",
		Cols:      []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{NullAbility: true}}},
		Createsql: "create table pt (a bigint) partition by range(sv(a)) (partition p0 values less than (10))",
	}
	added, err := constructAddedPartitionDefs(ctx, tableDef, tree.NewAlterPartitionAddPartitionClause(tree.AlterPartitionAddPartition,
		[]*tree.Partition{tree.NewPartition(tree.Identifier("p1"), tree.NewValuesLessThan(tree.Exprs{tree.NewMaxValue()}), nil, nil)}))
	require.NoError(t, err)
	require.Len(t, added, 1)
	require.Positive(t, ctx.resolved["sv"])

	// The bound ADD PARTITION adds is a new definition: no UDF in it.
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL,
		"alter table pt add partition (partition p1 values less than (sv(20)))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	clause := stmt.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionAddPartitionClause)
	_, err = constructAddedPartitionDefs(ctx, tableDef, clause)
	require.ErrorContains(t, err, "This partition function is not allowed")

	// LIKE, CLONE and TRUNCATE replay the stored definition: it binds.
	hashed := "create table pt (a bigint) partition by hash(sv(a)) partitions 2"
	replay := &multiValueMockCompilerContext{MockCompilerContext: NewMockCompilerContext(true, newPlanTestProcess(t)), t: t,
		resolved: make(map[string]int)}
	replay.SetContext(WithPersistedDDLReplay(replay.GetContext(), tableDef, tableDef))
	create, err := parsers.ParseOne(context.Background(), dialect.MYSQL, hashed, 1)
	require.NoError(t, err)
	defer create.Free()
	_, err = BuildPlan(replay, create, false, nil)
	require.NoError(t, err)
	require.Positive(t, replay.resolved["sv"])
}
