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
	if expr == nil {
		return false
	}
	switch exprImpl := expr.Expr.(type) {
	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_Vec, *plan.Expr_T:
		return true

	case *plan.Expr_F:
		if exprImpl.F == nil || exprImpl.F.Func == nil {
			return false
		}
		f, exists := GetFunctionByIdWithoutError(exprImpl.F.Func.GetObj())
		if !exists || f.CannotFold() || f.HasRowScopedDiagnostics() || MayWarnOnIntegerCast(exprImpl.F) {
			return false
		}
		for _, subExpr := range exprImpl.F.Args {
			if !IsRuntimeConstant(subExpr) {
				return false
			}
		}
		return true

	case *plan.Expr_List:
		if exprImpl.List == nil {
			return false
		}
		for _, subExpr := range exprImpl.List.List {
			if !IsRuntimeConstant(subExpr) {
				return false
			}
		}
		return true

	default:
		return false
	}
}
