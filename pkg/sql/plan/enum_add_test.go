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
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func assertEnumPairAdd(t *testing.T, expr *planpb.Expr) {
	t.Helper()
	require.Equal(t, types.T_float64, types.T(expr.Typ.Id))
	require.Equal(t, "+", expr.GetF().GetFunc().GetObjName())
	require.Len(t, expr.GetF().Args, 2)
	for _, arg := range expr.GetF().Args {
		require.Equal(t, types.T_float64, types.T(arg.Typ.Id))
		require.Equal(t, "cast", arg.GetF().GetFunc().GetObjName())
		require.Equal(t, types.T_enum, arithmeticSourceType(arg))
	}
	require.False(t, containsEnumOrSetDisplayValue(expr))
}

func TestEnumPairAddPreparedBindingUsesDouble(t *testing.T) {
	mock := newTestOptimizer(t)
	cols := mock.ctxt.tables["nation"].Cols
	cols[1].Typ = planpb.Type{Id: int32(types.T_enum), Enumvalues: "17,0"}
	cols[3].Typ = planpb.Type{Id: int32(types.T_enum), Enumvalues: "0,17"}
	prepared := mustPlan(t, mock, "prepare p from 'select (n_name + n_comment) + ? from nation'")
	p := prepared.GetDcl().GetPrepare().Plan
	double := types.T_float64.ToType()
	for _, value := range []string{"0.5", "-0.25"} {
		filled, _, err := FillValuesOfParamsInPlanWithSpecialization(context.Background(), p,
			[]any{ParamValue{Value: value, SourceType: double, HasSourceType: true}})
		require.NoError(t, err)
		outer := findPlanFunctionExpr(filled, "+")
		require.NotNil(t, outer)
		require.Equal(t, types.T_float64, types.T(outer.Typ.Id))
		require.Len(t, outer.GetF().Args, 2)
		assertEnumPairAdd(t, outer.GetF().Args[0])
	}
}

func TestEnumPairAddStoredBinding(t *testing.T) {
	compiler := newTestCompiler(t, false)
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	def := buildTableDumpLabelEraTableDef(t, compiler,
		"create table t(e enum('17','0'), f enum('0','17'), g double generated always as (e + f) stored, check (e + f < 4))")

	for _, root := range []*planpb.Expr{tableDumpLabelEraGeneratedExpr(t, def), tableDumpLabelEraCheckExpr(t, def)} {
		found := false
		require.NoError(t, planpb.VisitExprTree(root, func(expr *planpb.Expr) error {
			if expr.GetF().GetFunc().GetObjName() == "+" {
				assertEnumPairAdd(t, expr)
				found = true
			}
			return nil
		}))
		require.True(t, found)
	}
	mustAnalyzeDumpBindings(t, compiler, def, def)
}
