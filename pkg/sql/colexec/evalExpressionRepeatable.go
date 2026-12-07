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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// RepeatableExpression reports whether two evaluations of expr over the same
// rows give the same values and the same diagnostics, so that one evaluation
// can stand for both. That holds for columns, literals, parameters and
// variables, and for calls of functions that can be folded, are not tied to
// the clock, and have no diagnostics of their own per row, over such
// arguments. rand(), sysdate(), a string-to-number cast and a subquery are not
// repeatable.
func RepeatableExpression(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col, *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_T, *plan.Expr_Vec, *plan.Expr_Fold:
		return true
	case *plan.Expr_List:
		if e.List == nil {
			return false
		}
		for _, item := range e.List.List {
			if !RepeatableExpression(item) {
				return false
			}
		}
		return true
	case *plan.Expr_F:
		if e.F == nil || e.F.Func == nil {
			return false
		}
		// The same checks that make the executor treat a call as volatile
		// or as owning per-row diagnostics (NewExpressionExecutor).
		overload, ok := function.GetFunctionByIdWithoutError(e.F.Func.Obj)
		if !ok || overload.CannotFold() || overload.IsRealTimeRelated() ||
			function.RequiresRuntimeEvaluation(expr) || isStringToNumericCast(expr, false) ||
			function.IsExplicitDecimalCast(expr) || function.IsTemporalTextDiagnosticCall(expr) {
			return false
		}
		for _, arg := range e.F.Args {
			if !RepeatableExpression(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}
