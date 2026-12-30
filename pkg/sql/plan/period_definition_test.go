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
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// Catalog fixtures are literal bytes so the reader cannot accidentally
// change in lockstep with the writer. The frontend tests exercise the writer.
const periodUdfMarker = "{mo_sql_udf_numeric_period_v1}\n"

func periodRoutine(t *testing.T, body string) *function.Udf {
	t.Helper()
	u := &function.Udf{Language: "sql", RetType: "bigint"}
	require.NoError(t, u.SetCatalogBody(body))
	require.Equal(t, strings.TrimPrefix(body, periodUdfMarker), u.Body)
	return u
}

// Use different functions on either side of a definition boundary. Checking
// their IDs separately catches the caller and callee policies being swapped.
func requirePeriodDefinitionSlots(t *testing.T, compiler CompilerContext, sql string, add, diff int32) {
	t.Helper()
	caller := compiler.GetContext()
	built := mustPlanWithContext(t, caller, compiler, sql)
	require.Same(t, caller, compiler.GetContext())
	seen := make(map[int64]bool)
	require.NoError(t, planpb.VisitExpressionsInOwner(built.GetQuery(), func(expr *Expr) error {
		return planpb.VisitExprTree(expr, func(e *Expr) error {
			if id := e.GetF().GetFunc().GetObj(); function.IsPeriodOverload(id) {
				seen[id] = true
			}
			return nil
		})
	}))
	require.Equal(t, map[int64]bool{
		function.EncodeOverloadID(function.PERIOD_ADD, add):   true,
		function.EncodeOverloadID(function.PERIOD_DIFF, diff): true,
	}, seen, sql)
}

type periodViewCompiler struct {
	*tableUdfMockCompilerContext
	root     string
	contexts []context.Context
}

func (c *periodViewCompiler) GetRootSql() string { return c.root }
func (c *periodViewCompiler) SetContext(ctx context.Context) {
	c.contexts = append(c.contexts, ctx)
	c.MockCompilerContext.SetContext(ctx)
}

func TestPeriodR2ViewDefinitionPolicy(t *testing.T) {
	cc := &periodViewCompiler{tableUdfMockCompilerContext: newTableUdfContext(t)}
	cc.GetAccountIdFunc = func() (uint32, error) { return 42, nil }
	caller := t.Context()
	cc.SetContext(caller)
	install := func(t *testing.T, name, sql string, restore bool) {
		t.Helper()
		if restore {
			cc.SetContext(WithRestoredViewDefinition(caller, "tpch", name, `{"DefaultDatabase":"tpch"}`, sql))
			defer cc.SetContext(caller)
		}
		cc.root = sql
		owner := cc.GetContext()
		before := len(cc.contexts)
		def := mustPlanWithContext(t, owner, cc, sql).GetDdl().GetCreateView().TableDef
		require.Same(t, owner, cc.GetContext())
		require.Equal(t, !restore, strings.Contains(def.ViewSql.View, `"numeric_period":true`))
		if name == "period_v" {
			checkPeriodInferenceContext(t, cc.contexts[before], restore)
		}
		def.Name, def.TableType, def.TblId = name, catalog.SystemViewRel, uint64(9000+len(cc.tables))
		cc.tables[name] = def
		cc.objects[name] = &ObjectRef{SchemaName: "tpch", ObjName: name, Obj: int64(def.TblId)}
	}
	const source = "view period_v as select period_add(n_nationkey,1) as a, period_diff(n_nationkey,200001) as d from nation"
	for _, tc := range []struct {
		name, ddl string
		restore   bool
		slot      int32
	}{
		{"restore", "create " + source, true, 0},
		{"replace", "create or replace " + source, false, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			install(t, "period_v", tc.ddl, tc.restore)
			requirePeriodDefinitionSlots(t, cc, "select a,d from period_v", tc.slot, tc.slot)
			before := len(cc.contexts)
			regen, err := RegenerateViewDefinition(cc, cc.tables["period_v"].ViewSql.View)
			require.NoError(t, err)
			require.Same(t, caller, cc.GetContext())
			checkPeriodInferenceContext(t, cc.contexts[before], tc.restore)
			require.Equal(t, !tc.restore, strings.Contains(regen.TableDef.ViewSql.View, `"numeric_period":true`))
			cc.tables["period_v"].ViewSql = regen.TableDef.ViewSql
			requirePeriodDefinitionSlots(t, cc, "select a,d from period_v", tc.slot, tc.slot)
		})
	}
	t.Run("nested views and routine", func(t *testing.T) {
		cc.udfs["old_delta"] = periodRoutine(t, "period_diff($1,200001)")
		install(t, "old_v", "create view old_v as select period_add(n_nationkey,1) as a from nation", true)
		install(t, "new_v", "create view new_v as select period_diff(a,200001) as d from old_v", false)
		requirePeriodDefinitionSlots(t, cc, "select d from new_v", 0, 7)
		install(t, "new_next", "create view new_next as select period_add(n_nationkey,1) as a from nation", false)
		install(t, "old_outer", "create view old_outer as select period_diff(a,200001) as d from new_next", true)
		requirePeriodDefinitionSlots(t, cc, "select d from old_outer", 7, 0)
		install(t, "new_uses_old", "create view new_uses_old as select old_delta(period_add(n_nationkey,1)) as d from nation", false)
		requirePeriodDefinitionSlots(t, cc, "select d from new_uses_old", 7, 0)
		cc.udfs["new_delta"] = periodRoutine(t, periodUdfMarker+"period_diff($1,200001)")
		install(t, "old_uses_new", "create view old_uses_new as select new_delta(period_add(n_nationkey,1)) as d from nation", true)
		requirePeriodDefinitionSlots(t, cc, "select d from old_uses_new", 0, 7)
	})
	_, err := DescribeViewColumns(cc, `{"Stmt":"create view broken as select period_add(missing_col,1) from nation","DefaultDatabase":"tpch"}`)
	require.ErrorContains(t, err, "missing_col")
	require.Same(t, caller, cc.GetContext())
}

func checkPeriodInferenceContext(t *testing.T, ctx context.Context, legacy bool) {
	t.Helper()
	i64 := types.T_int64.ToType()
	resolved, err := function.GetFunctionByName(ctx, "period_add", []types.Type{i64, i64})
	require.NoError(t, err)
	slot := int32(7)
	if legacy {
		slot = 0
	}
	require.Equal(t, function.EncodeOverloadID(function.PERIOD_ADD, slot), resolved.GetEncodedOverloadID())
}

func TestPeriodR2RoutineScope(t *testing.T) {
	cc := newTableUdfContext(t)
	cc.SetContext(t.Context())
	cc.udfs["old_next"] = periodRoutine(t, "select period_add($1,1)")
	cc.udfs["old_diff"] = periodRoutine(t, "period_diff($1,200001)")
	t.Run("fresh argument in old query", func(t *testing.T) {
		requirePeriodDefinitionSlots(t, cc, "select old_next(period_diff(n_nationkey,200001)) from nation", 0, 7)
	})
	t.Run("mixed bodies", func(t *testing.T) {
		cc.udfs["new_next"] = periodRoutine(t, periodUdfMarker+"period_add($1,1)")
		cc.udfs["old_outer"] = periodRoutine(t, "period_diff(new_next($1),200001)")
		cc.udfs["new_outer"] = periodRoutine(t, periodUdfMarker+"select period_add(old_diff($1),1)")
		requirePeriodDefinitionSlots(t, cc, "select old_outer(n_nationkey) from nation", 7, 0)
		requirePeriodDefinitionSlots(t, cc, "select new_outer(n_nationkey) from nation", 7, 0)
	})
	for _, tc := range []struct {
		name, marker string
		slot         int32
	}{{"released table", "", 0}, {"current table", periodUdfMarker, 7}} {
		t.Run(tc.name, func(t *testing.T) {
			name, u := tableUdf(t, "create function period_rows(n bigint) returns table(a bigint,d bigint) language sql as 'select period_add(n_nationkey,n), period_diff(n_nationkey,200001) from nation'")
			body := u.Body
			require.NoError(t, u.SetCatalogBody(tc.marker+body))
			require.Equal(t, body, u.Body)
			cc.udfs[name] = u
			requirePeriodDefinitionSlots(t, cc, "select a,d from period_rows(1)", tc.slot, tc.slot)
		})
	}
}

func TestPeriodR2PreparedRoutineValues(t *testing.T) {
	for _, tc := range []struct {
		name, body  string
		fid, slot   int32
		input, want int64
	}{
		{"old add", "period_add($1,1)", function.PERIOD_ADD, 0, 999912, 0},
		{"new add", periodUdfMarker + "period_add($1,1)", function.PERIOD_ADD, 7, 999912, 1000001},
		{"old diff", "period_diff($1,200001)", function.PERIOD_DIFF, 0, 1, 0},
		{"new diff", periodUdfMarker + "period_diff($1,200001)", function.PERIOD_DIFF, 7, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc := newTableUdfContext(t)
			cc.udfs["period_scalar"] = periodRoutine(t, tc.body)
			prepared := mustPlanWithContext(t, t.Context(), cc, "prepare p from 'set @answer = period_scalar(?)'").GetDcl().GetPrepare().GetPlan()
			original := prepared.GetDcl().GetSetVariables().Items[0].Value
			wantID := function.EncodeOverloadID(tc.fid, tc.slot)
			require.Equal(t, wantID, periodCall(t, original, tc.fid).Func.Obj)
			filled, err := FillValuesOfParamsInPlan(t.Context(), prepared, []any{sqlIntParam(tc.input)})
			require.NoError(t, err)
			bound := filled.GetDcl().GetSetVariables().Items[0].Value
			require.Equal(t, wantID, periodCall(t, bound, tc.fid).Func.Obj)
			proc := cc.GetProcess()
			exec := mustNewExecutor(t, proc, bound)
			defer exec.Free()
			result, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
			require.NoError(t, err)
			got, isNull := vector.GenerateFunctionFixedTypeParameter[int64](result).GetValue(0)
			require.Equal(t, tc.slot == 0, isNull)
			if !isNull {
				require.Equal(t, tc.want, got)
			}
		})
	}
}
