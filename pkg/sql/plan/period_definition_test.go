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
	"encoding/hex"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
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

// The v4.2.9 registry (6c05e42) bound BIGINT/DOUBLE to slot 5 and
// truncated the floating operand in the kernel. Markerless ViewData has
// neither a numeric_period field nor any private integer cast in its SQL.
func TestPeriodCR1FractionalViewBinding(t *testing.T) {
	cc := &periodViewCompiler{tableUdfMockCompilerContext: newTableUdfContext(t)}
	cc.GetAccountIdFunc = func() (uint32, error) { return 42, nil }
	caller := t.Context()
	cc.SetContext(caller)
	inputs := tableDumpDDLCreate(t, cc, "create table inputs(p bigint, d double, q double)")
	inputs.TblId = 8900
	cc.tables["inputs"] = inputs
	cc.objects["inputs"] = &ObjectRef{SchemaName: "tpch", ObjName: "inputs", Obj: 8900}
	for _, tc := range []struct {
		name string
		slot int32
		arg  types.T
	}{{"released_v", 5, types.T_float64}, {"fresh_v", 7, types.T_int64}} {
		t.Run(tc.name, func(t *testing.T) {
			defer cc.SetContext(caller)
			ddl := "create view " + tc.name + " as select period_add(p,d) as a, period_diff(p,q) as b from inputs"
			cc.root = ddl
			if tc.slot == 5 {
				// Captured from mo_catalog.mo_tables on v4.2.9 (6c05e42).
				const released = `{"Stmt":"create view released_v as select period_add(p,d) as a, period_diff(p,q) as b from inputs","DefaultDatabase":"tpch","sql_mode":"","security_type":"DEFINER"}`
				cc.SetContext(WithRestoredViewDefinition(caller, "tpch", tc.name, released, ddl))
			}
			def := mustPlanWithContext(t, cc.GetContext(), cc, ddl).GetDdl().GetCreateView().TableDef
			cc.SetContext(caller)
			def.Name, def.TableType, def.TblId = tc.name, catalog.SystemViewRel, uint64(9000+len(cc.tables))
			cc.tables[tc.name] = def
			cc.objects[tc.name] = &ObjectRef{SchemaName: "tpch", ObjName: tc.name, Obj: int64(def.TblId)}
			built := mustPlanWithContext(t, t.Context(), cc, "select a,b from "+tc.name)
			seen := map[int32]bool{}
			require.NoError(t, planpb.VisitExpressionsInOwner(built.GetQuery(), func(expr *Expr) error {
				return planpb.VisitExprTree(expr, func(e *Expr) error {
					id := e.GetF().GetFunc().GetObj()
					if function.IsPeriodOverload(id) {
						fid, slot := function.DecodeOverloadID(id)
						require.Equal(t, tc.slot, slot)
						require.Equal(t, int32(tc.arg), e.GetF().Args[1].Typ.Id)
						if tc.slot == 5 {
							require.NotNil(t, e.GetF().Args[1].GetCol())
						} else {
							require.True(t, isCastOverload(e.GetF().Args[1], function.IntegerArgumentCastOverload))
						}
						seen[fid] = true
					}
					return nil
				})
			}))
			require.Equal(t, map[int32]bool{function.PERIOD_ADD: true, function.PERIOD_DIFF: true}, seen)
		})
	}
}

func TestPeriodCR1AddPartitionPhysicalPrefix(t *testing.T) {
	for _, tc := range []struct {
		name, method, key, first, second string
		fid                              int32
	}{
		{"list", "list", "coalesce(period_add(p,0),-1)", "values in (-1)", "values in (200001)", function.PERIOD_ADD},
		{"range", "range", "coalesce(period_add(p,0),-1)", "values less than (0)", "values less than (200002)", function.PERIOD_ADD},
		{"diff", "list", "coalesce(period_diff(p,200001),-1)", "values in (-1)", "values in (0)", function.PERIOD_DIFF},
		{"folded_bound", "list", "p", "values in (period_add(202401,cast(1.5 as double)))", "values in (202404)", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc := newTestCompiler(t, false)
			ddl := "create table ps(p bigint) partition by " + tc.method + "(" + tc.key + ") (partition p0 " + tc.first
			fresh := tableDumpDDLCreate(t, cc, ddl+")")
			freshTwo := tableDumpDDLCreate(t, cc, ddl+", partition p1 "+tc.second+")")
			cc.SetContext(function.WithPeriodBinding(cc.GetContext(), function.PeriodBindingV42))
			old := tableDumpDDLCreate(t, cc, ddl+")")
			cc.SetContext(t.Context())
			if tc.name == "list" {
				// Physical predicate captured from v4.2.9 (6c05e42).
				data, err := hex.DecodeString("0a04080a10013ab2010a0342013d12730a04081710013a6b0a112085808080a0094208636f616c6573636512410a0208173a3b0a132080808080f02e420a706572696f645f61646412180a0f0817204028ffffffffffffffffff012a0508011a0170120a0a04081710011202280012130a0408171001120b28ffffffffffffffffff0112360a04081710013a2e0a0d2080808080d00242046361737412130a0408171001120b28ffffffffffffffffff0112080a04081710015a00")
				require.NoError(t, err)
				var released Expr
				require.NoError(t, released.Unmarshal(data))
				old.Partition.PartitionDefs[0].Def = &released
			}
			require.False(t, sameTableDumpBoundExpression(fresh.Partition.PartitionDefs[0].Def, old.Partition.PartitionDefs[0].Def))
			if tc.fid != 0 {
				require.Equal(t, function.EncodeOverloadID(tc.fid, 0), periodCall(t, old.Partition.PartitionDefs[0].Def, tc.fid).Func.Obj)
			}
			statement := mustParseStmt(t, t.Context(), "alter table ps add partition (partition p1 "+tc.second+")")
			defer statement.Free()
			clause := statement.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionAddPartitionClause)
			service := &mixedBitPartitionMetadata{}
			cc.GetProcess().Base.PartitionService = service
			fresh.Createsql, old.Createsql = ddl+")", ddl+")"
			service.data.Partitions = []partition.Partition{{Name: "p0", Expr: fresh.Partition.PartitionDefs[0].Def}}
			added, err := constructAddedPartitionDefs(cc, fresh, clause)
			require.NoError(t, err)
			require.Len(t, added, 1)
			require.True(t, sameTableDumpBoundExpression(freshTwo.Partition.PartitionDefs[1].Def, added[0].Def))
			service.data.Partitions[0].Expr = old.Partition.PartitionDefs[0].Def
			added, err = constructAddedPartitionDefs(cc, old, clause)
			require.ErrorContains(t, err, "cannot preserve existing partition predicates")
			require.Empty(t, added)
			cc.GetProcess().Base.PartitionService = nil
			added, err = constructAddedPartitionDefs(cc, fresh, clause)
			require.ErrorContains(t, err, "cannot verify existing partition predicates")
			require.Empty(t, added)
		})
	}
}
