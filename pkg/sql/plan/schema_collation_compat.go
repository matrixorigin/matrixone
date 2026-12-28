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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

type legacyCollationBindingKey struct{}

// The VARCHAR-only slots predate the native TEXT signatures. Their casts
// are part of the persisted schema contract, including CAST0's width check.
func legacyCollationSlot(id int64) bool {
	fid, slot := function.DecodeOverloadID(id)
	if slot < 0 {
		return false
	}
	switch fid {
	case function.ENUM_GENERAL_CI_KEY, function.COLLATION_UTF8_BIN_KEY,
		function.UNICODE_CI_ORDER_KEY, function.UCA0900_AI_CI_LIKE:
		return slot == 0
	case function.ENUM_GENERAL_CI_COMPARE, function.COLLATION_UTF8_BIN_COMPARE:
		return slot < 2
	case function.UNICODE_CI_KEY, function.UNICODE_CI_LIKE:
		return slot < 3
	case function.UCA0900_AI_CI_KEY:
		return slot < 6
	default:
		return false
	}
}

func legacyCollationCast(expr *Expr) *plan.Function {
	fn := expr.GetF()
	if fn == nil || fn.SyntaxExplicitCast || len(fn.Args) != 2 ||
		expr.Typ.Id != int32(types.T_varchar) || expr.Typ.Width != types.MaxVarcharLen ||
		fn.Args[0] == nil || fn.Args[1].GetT() == nil || fn.Args[1].Typ.Id != expr.Typ.Id || fn.Args[1].Typ.Width != expr.Typ.Width {
		return nil
	}
	id := fn.GetFunc().GetObj()
	if id == function.EncodeOverloadID(function.CAST, function.CollationValidationCastOverload) ||
		id == function.EncodeOverloadID(function.CAST, 0) && fn.Args[0].Typ.Id == int32(types.T_text) {
		return fn
	}
	return nil
}

// Mark only historical calls that actually used one of the old carriers.
func hasLegacyCollationBinding(fn *plan.Function) bool {
	if !legacyCollationSlot(fn.GetFunc().GetObj()) {
		return false
	}
	for _, arg := range fn.Args {
		if legacyCollationCast(arg) != nil {
			return true
		}
	}
	return false
}

func restoreSavedCollationBindings(ctx context.Context, rebound *Expr) *Expr {
	if saved, ok := ctx.Value(legacyCollationBindingKey{}).(*Expr); ok {
		restoreCollationSubtree(ctx, saved, &rebound)
	}
	return rebound
}

// Align corresponding function arguments through ordinary coercions. The
// caller still proves dependencies, literals and other overload changes
// using the existing schema rebind/declaration checks.
func restoreCollationSubtree(ctx context.Context, old *Expr, rebound **Expr) {
	if old == nil || *rebound == nil {
		return
	}
	oldCore := *schemaExprAfterImplicitCasts(&old)
	newCore := schemaExprAfterImplicitCasts(rebound)
	oldFn, newFn := oldCore.GetF(), (*newCore).GetF()
	if oldFn != nil && newFn != nil {
		oldID, newID := oldFn.GetFunc().GetObj(), newFn.GetFunc().GetObj()
		oldFID, _ := function.DecodeOverloadID(oldID)
		newFID, _ := function.DecodeOverloadID(newID)
		if oldFID != newFID || len(oldFn.Args) != len(newFn.Args) {
			return
		}
		if hasLegacyCollationBinding(oldFn) && oldCore.Typ.Id == (*newCore).Typ.Id {
			restoreLegacyCollationCall(ctx, oldFn, newFn)
		}
		for i := range oldFn.Args {
			restoreCollationSubtree(ctx, oldFn.Args[i], &newFn.Args[i])
		}
	} else if oldList, newList := oldCore.GetList(), (*newCore).GetList(); oldList != nil && newList != nil && len(oldList.List) == len(newList.List) {
		for i := range oldList.List {
			restoreCollationSubtree(ctx, oldList.List[i], &newList.List[i])
		}
	}
}

func restoreLegacyCollationCall(ctx context.Context, old, rebound *plan.Function) {
	args := append([]*Expr(nil), rebound.Args...)
	restored := false
	for i, saved := range old.Args {
		if saved == nil || args[i] == nil {
			return
		}
		if cast := legacyCollationCast(saved); cast != nil {
			if arg := restoreLegacyCollationCast(saved, cast, args[i]); arg != nil {
				args[i] = arg
				restored = true
			}
		}
		if saved.Typ.Id != args[i].Typ.Id {
			return
		}
	}
	if !restored {
		return
	}
	// Let the registered type checker prove the exact saved ordinal. This
	// also checks arity and optional AS_CS flag positions, and excludes an invalid
	// old slot with a coincidentally matching function ID.
	argTypes := make([]types.Type, len(args))
	for i, arg := range args {
		argTypes[i] = makeTypeByPlan2Expr(arg)
	}
	matched, err := function.GetFunctionByName(ctx, rebound.GetFunc().GetObjName(), argTypes)
	if err != nil || matched.GetEncodedOverloadID() != old.GetFunc().GetObj() {
		return
	}
	if _, needsCast := matched.ShouldDoImplicitTypeCast(); needsCast {
		return
	}
	rebound.Args = args
	rebound.Func = getFunctionObjRef(old.GetFunc().GetObj(), rebound.GetFunc().GetObjName())
}

func restoreLegacyCollationCast(saved *Expr, cast *plan.Function, rebound *Expr) *Expr {
	input := rebound
	slot13 := cast.GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, function.CollationValidationCastOverload)
	if slot13 {
		// A preserved CHAR carrier can acquire an ordinary VARCHAR coercion
		// before the collation call. The old validation cast provided that
		// carrier directly.
		core := *schemaExprAfterImplicitCasts(&rebound)
		next := core.GetF()
		if next == nil || next.SyntaxExplicitCast || next.GetFunc().GetObj() != cast.GetFunc().GetObj() || len(next.Args) != 2 ||
			next.Args[0] == nil || next.Args[1].GetT() == nil || !isCharacterPlanOID(types.T(core.Typ.Id)) ||
			core.Typ.EnumEncoding != saved.Typ.EnumEncoding ||
			next.Args[1].Typ.EnumEncoding != cast.Args[1].Typ.EnumEncoding {
			return nil
		}
		input = next.Args[0]
	}
	if input.Typ.Id != cast.Args[0].Typ.Id || schemaExprColumnTypeIDChanged(cast.Args[0], input) {
		return nil
	}
	// Reuse only the saved cast contract. The freshly bound input carries the
	// target column ordinal, width and any other retyped dependencies.
	restored := DeepCopyExpr(saved)
	restored.GetF().Args[0] = input
	restored.Typ.NotNullable = input.Typ.NotNullable
	restored.GetF().Args[1].Typ.NotNullable = input.Typ.NotNullable
	return restored
}
