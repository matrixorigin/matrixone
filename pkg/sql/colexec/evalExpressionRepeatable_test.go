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

package colexec

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// TestRepeatableExpression: columns, literals and deterministic calls over
// them can be evaluated once for two consumers; a call that is volatile, tied
// to the clock or owns per-row diagnostics cannot, nor anything over one.
func TestRepeatableExpression(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	column := func(typ types.Type) *plan.Expr {
		return &plan.Expr{Typ: typ.PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
	}
	double := column(types.T_float64.ToType())
	text := column(types.T_varchar.ToType())
	literal := &plan.Expr{Typ: types.T_float64.ToType().PlanType(), Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dval{Dval: 2}}}}
	random := bindTestFunction(t, proc, "rand")
	unknown := &plan.Expr{Typ: double.Typ, Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: -1, ObjName: "missing"}}}}
	for _, tc := range []struct {
		name string
		expr *plan.Expr
		want bool
	}{
		{"column", double, true},
		{"literal", literal, true},
		{"arithmetic over columns and literals", bindTestFunction(t, proc, "+", bindTestFunction(t, proc, "abs", double), literal), true},
		{"list of columns", &plan.Expr{Typ: double.Typ, Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{double, literal}}}}, true},
		{"rand", random, false},
		{"over rand", bindTestFunction(t, proc, "+", double, random), false},
		{"list with rand", &plan.Expr{Typ: double.Typ, Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{double, random}}}}, false},
		{"sysdate", bindTestFunction(t, proc, "sysdate"), false},
		{"string to number cast", bindTestCast(t, proc, 0, text, types.T_int64.ToType()), false},
		{"subquery", &plan.Expr{Typ: double.Typ, Expr: &plan.Expr_Sub{Sub: &plan.SubqueryRef{}}}, false},
		{"unknown function", unknown, false},
		{"nil", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, RepeatableExpression(tc.expr))
		})
	}
}
