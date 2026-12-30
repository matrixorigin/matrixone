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

package function

import "github.com/matrixorigin/matrixone/pkg/pb/plan"

// IsRuntimeConstant reports whether expr evaluates to a single row-independent
// value without per-row diagnostics for a scan, matching the planner's
// index-filter and zonemap admission rules.
func IsRuntimeConstant(expr *plan.Expr) bool {
	return isRuntimeConstant(expr, false)
}

// CanProbeRuntimeConstant permits a row-independent expression to be tested
// with the current bindings and an isolated warning sink. On a warning or
// error the caller must leave evaluation to the original operator.
func CanProbeRuntimeConstant(expr *plan.Expr) bool {
	return isRuntimeConstant(expr, true)
}

func isRuntimeConstant(expr *plan.Expr, probe bool) bool {
	if expr == nil {
		return false
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Lit:
		return !probe || exprImpl.Lit != nil && exprImpl.Lit.Src == nil
	case *plan.Expr_V:
		return !probe
	case *plan.Expr_P, *plan.Expr_Vec, *plan.Expr_T:
		return true

	case *plan.Expr_F:
		if exprImpl.F == nil || exprImpl.F.Func == nil {
			return false
		}
		f, exists := GetFunctionByIdWithoutError(exprImpl.F.Func.GetObj())
		if !exists || f.CannotFold() {
			return false
		}
		if probe {
			if hasObservableEvaluation(exprImpl.F.Func.Obj, exprImpl.F.Args) {
				return false
			}
		} else if f.HasRowScopedDiagnostics() || MayWarnOnIntegerCast(exprImpl.F) {
			return false
		}
		for _, subExpr := range exprImpl.F.Args {
			if !isRuntimeConstant(subExpr, probe) {
				return false
			}
		}
		return true

	case *plan.Expr_List:
		if exprImpl.List == nil {
			return false
		}
		for _, subExpr := range exprImpl.List.List {
			if !isRuntimeConstant(subExpr, probe) {
				return false
			}
		}
		return true

	default:
		return false
	}
}
