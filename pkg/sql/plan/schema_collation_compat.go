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

	"github.com/gogo/protobuf/proto"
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

func legacyCollationCastShape(expr *Expr) *plan.Function {
	fn := expr.GetF()
	if fn == nil || fn.SyntaxExplicitCast || len(fn.Args) != 2 ||
		expr.Typ.Id != int32(types.T_varchar) || expr.Typ.Width != types.MaxVarcharLen ||
		fn.Args[0] == nil || fn.Args[1].GetT() == nil || fn.Args[1].Typ.Id != expr.Typ.Id || fn.Args[1].Typ.Width != expr.Typ.Width {
		return nil
	}
	return fn
}

func legacyCollationCast(expr *Expr) *plan.Function {
	fn := legacyCollationCastShape(expr)
	if fn == nil {
		return nil
	}
	id := fn.GetFunc().GetObj()
	if id == function.EncodeOverloadID(function.CAST, function.CollationValidationCastOverload) {
		return fn
	}
	if id == function.EncodeOverloadID(function.CAST, 0) {
		source := fn.Args[0]
		charset := persistedTextCollation(expr.Typ.EnumEncoding)
		if source.Typ.Id == int32(types.T_text) ||
			(charset == uint32(types.CharsetUTF8) || charset == uint32(types.CharsetUTF8MB4Bin)) &&
				fn.Args[1].Typ.EnumEncoding == expr.Typ.EnumEncoding &&
				(types.T(source.Typ.Id) == types.T_blob || types.T(source.Typ.Id) == types.T_binary ||
					types.T(source.Typ.Id) == types.T_varbinary || source.GetLit().GetIsBin() ||
					isCharacterPlanOID(types.T(source.Typ.Id)) && source.Typ.EnumEncoding == uint32(types.CharsetBinary) ||
					legacyCollationCast(source) != nil) {
			return fn
		}
	}
	return nil
}

// The old Unicode LIKE subject explicitly carried the matcher charset in
// CAST0. Native character overloads now stamp the subject directly.
// Accept the published UTF-8 marker too for a subsequent COPY of that table.
func legacyUnicodeLikeSubjectCast(expr *Expr) *plan.Function {
	fn := legacyCollationCastShape(expr)
	if fn == nil || fn.GetFunc().GetObj() != function.EncodeOverloadID(function.CAST, 0) ||
		persistedTextCollation(expr.Typ.EnumEncoding) != uint32(types.CharsetUTF8) ||
		fn.Args[1].Typ.EnumEncoding != expr.Typ.EnumEncoding {
		return nil
	}
	source := fn.Args[0]
	if !isCharacterPlanOID(types.T(source.Typ.Id)) ||
		(source.Typ.EnumEncoding != 0 && persistedTextCollation(source.Typ.EnumEncoding) != uint32(types.CharsetUTF8)) {
		return nil
	}
	return fn
}

// Mark only historical calls that actually used one of the old carriers.
func hasLegacyCollationBinding(fn *plan.Function) bool {
	fid, _ := function.DecodeOverloadID(fn.GetFunc().GetObj())
	if !legacyCollationSlot(fn.GetFunc().GetObj()) {
		switch fid {
		case function.LIKE, function.REG_MATCH, function.NOT_REG_MATCH,
			function.REGEXP_LIKE, function.REGEXP_INSTR, function.REGEXP_SUBSTR, function.REGEXP_REPLACE:
			// These consumers retained their slots but used historical casts.
		default:
			return false
		}
	}
	for i, arg := range fn.Args {
		if legacyCollationCast(arg) != nil ||
			(fid == function.UNICODE_CI_LIKE && i == 0 && legacyUnicodeLikeSubjectCast(arg) != nil) {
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
	oldFID, _ := function.DecodeOverloadID(old.GetFunc().GetObj())
	for i, saved := range old.Args {
		if saved == nil || args[i] == nil {
			return
		}
		var arg *Expr
		if oldFID == function.UNICODE_CI_LIKE && i == 0 {
			if cast := legacyUnicodeLikeSubjectCast(saved); cast != nil {
				arg = restoreLegacyUnicodeLikeSubject(saved, cast, args[i])
			}
		}
		if arg == nil {
			if cast := legacyCollationCast(saved); cast != nil {
				arg = restoreLegacyCollationCast(saved, cast, args[i])
			}
		}
		if arg != nil {
			args[i] = arg
			restored = true
		}
		if saved.Typ.Id != args[i].Typ.Id {
			return
		}
		// The pinned producer persisted the Unicode planner marker on
		// literals and explicitly collated LIKE patterns. Preserve it for
		// the declaration proof before publication sanitizes the marker.
		if saved.Typ.EnumEncoding == unicodeCILiteralCollation &&
			args[i].Typ.EnumEncoding == uint32(types.CharsetUTF8) &&
			(saved.GetLit() != nil && proto.Equal(saved.GetLit(), args[i].GetLit()) ||
				oldFID == function.UNICODE_CI_LIKE && i == 1 &&
					isCharacterPlanOID(types.T(saved.Typ.Id)) && hasExplicitCollation(saved) &&
					hasExplicitCollation(args[i]) && !schemaExprColumnTypeIDChanged(saved, args[i])) {
			args[i] = DeepCopyExpr(args[i])
			args[i].Typ.EnumEncoding = saved.Typ.EnumEncoding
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

// validateBinaryTextExpr inserts this bridge for character values whose
// bytes need validation. A character producer may carry binary provenance
// even when its own charset metadata is legacy.
func unwrapCollationValidationBlobBridge(expr *plan.Expr) *plan.Expr {
	fn := expr.GetF()
	if fn != nil && !fn.SyntaxExplicitCast && fn.GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, 0) &&
		expr.Typ.Id == int32(types.T_blob) && len(fn.Args) == 2 && fn.Args[0] != nil &&
		fn.Args[1].GetT() != nil && fn.Args[1].Typ.Id == int32(types.T_blob) &&
		isCharacterPlanOID(types.T(fn.Args[0].Typ.Id)) {
		return fn.Args[0]
	}
	return expr
}

// A CAST may be the original SQL value producer rather than a matcher
// coercion. Its executable identity and target contract must survive a rebind.
// Width changes are allowed on the underlying input, not on a cast target.
func valueCastFunction(expr *Expr) *plan.Function {
	fn := expr.GetF()
	fid, _ := function.DecodeOverloadID(fn.GetFunc().GetObj())
	if fid == function.CAST || fid == function.CAST_STRICT {
		return fn
	}
	return nil
}

func matchesSavedValueCast(saved, rebound *Expr) bool {
	old, fresh := valueCastFunction(saved), valueCastFunction(rebound)
	if old == nil || fresh == nil || old.GetFunc().GetObj() != fresh.GetFunc().GetObj() ||
		old.SyntaxExplicitCast != fresh.SyntaxExplicitCast || len(old.Args) != 2 || len(fresh.Args) != 2 ||
		old.Args[0] == nil || fresh.Args[0] == nil || old.Args[1].GetT() == nil || fresh.Args[1].GetT() == nil {
		return false
	}
	oldResult, newResult := saved.Typ, rebound.Typ
	oldTarget, newTarget := old.Args[1].Typ, fresh.Args[1].Typ
	oldResult.EnumEncoding = persistedTextCollation(oldResult.EnumEncoding)
	newResult.EnumEncoding = persistedTextCollation(newResult.EnumEncoding)
	oldTarget.EnumEncoding = persistedTextCollation(oldTarget.EnumEncoding)
	newTarget.EnumEncoding = persistedTextCollation(newTarget.EnumEncoding)
	if !isSameColumnType(oldResult, newResult) || !isSameColumnType(oldTarget, newTarget) ||
		saved.Typ.Id != oldTarget.Id || rebound.Typ.Id != newTarget.Id {
		return false
	}
	oldInput, newInput := old.Args[0], fresh.Args[0]
	if valueCastFunction(oldInput) != nil || valueCastFunction(newInput) != nil {
		return matchesSavedValueCast(oldInput, newInput)
	}
	return oldInput.Typ.Id == newInput.Typ.Id && !schemaExprColumnTypeIDChanged(oldInput, newInput)
}

func restoreLegacyUnicodeLikeSubject(saved *Expr, cast *plan.Function, rebound *Expr) *Expr {
	source := cast.Args[0]
	// The native overload registry still coerces CHAR to VARCHAR. Only
	// unwrap that exact implicit coercion to reach the directly stamped input.
	if source.Typ.Id == int32(types.T_char) {
		if coercion := legacyCollationCastShape(rebound); coercion != nil &&
			coercion.GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, 0) &&
			rebound.Typ.EnumEncoding == 0 && coercion.Args[1].Typ.EnumEncoding == 0 {
			rebound = coercion.Args[0]
		}
	}
	if rebound.Typ.Id != source.Typ.Id ||
		persistedTextCollation(rebound.Typ.EnumEncoding) != uint32(types.CharsetUTF8) ||
		schemaExprColumnTypeIDChanged(source, rebound) {
		return nil
	}
	// LIKE stamps the value root with the selected matcher collation. Undo
	// that stamp before comparing the original cast contract.
	input := *rebound
	input.Typ.EnumEncoding = source.Typ.EnumEncoding
	if (valueCastFunction(source) != nil || valueCastFunction(&input) != nil) &&
		!matchesSavedValueCast(source, &input) {
		return nil
	}
	return wrapSavedCollationCast(saved, DeepCopyExpr(&input))
}

func restoreLegacyCollationCast(saved *Expr, cast *plan.Function, rebound *Expr) *Expr {
	if cast.SyntaxExplicitCast {
		return nil
	}
	input := rebound
	validationID := function.EncodeOverloadID(function.CAST, function.CollationValidationCastOverload)
	validationCast := cast.GetFunc().GetObj() == validationID
	if nested := legacyCollationCast(cast.Args[0]); nested != nil {
		if persistedTextCollation(saved.Typ.EnumEncoding) != persistedTextCollation(rebound.Typ.EnumEncoding) {
			return nil
		}
		input = restoreLegacyCollationCast(cast.Args[0], nested, rebound)
	} else {
		// The current carrier can have an ordinary character coercion before
		// the consumer. Align through it without discarding explicit casts.
		core := rebound
		for next := core.GetF(); next != nil && next.GetFunc().GetObj() == function.EncodeOverloadID(function.CAST, 0) &&
			len(next.Args) == 2 && next.Args[1].GetT() != nil; next = core.GetF() {
			if matchesSavedValueCast(cast.Args[0], core) {
				break
			}
			if next.SyntaxExplicitCast {
				return nil
			}
			core = next.Args[0]
		}
		if !validationCast && core != rebound &&
			persistedTextCollation(rebound.Typ.EnumEncoding) != persistedTextCollation(saved.Typ.EnumEncoding) {
			return nil
		}
		next := core.GetF()
		if next.GetFunc().GetObj() == validationID {
			if next.SyntaxExplicitCast || len(next.Args) != 2 || next.Args[0] == nil || next.Args[1].GetT() == nil ||
				!isCharacterPlanOID(types.T(core.Typ.Id)) ||
				persistedTextCollation(core.Typ.EnumEncoding) != persistedTextCollation(saved.Typ.EnumEncoding) ||
				persistedTextCollation(next.Args[1].Typ.EnumEncoding) != persistedTextCollation(cast.Args[1].Typ.EnumEncoding) {
				return nil
			}
			input = next.Args[0]
			if isCharacterPlanOID(types.T(cast.Args[0].Typ.Id)) {
				input = unwrapCollationValidationBlobBridge(input)
			}
		} else if validationCast || cast.Args[0].Typ.Id != int32(types.T_text) {
			return nil
		} else {
			input = core
		}
	}
	if input == nil || input.Typ.Id != cast.Args[0].Typ.Id ||
		persistedTextCollation(input.Typ.EnumEncoding) != persistedTextCollation(cast.Args[0].Typ.EnumEncoding) ||
		schemaExprColumnTypeIDChanged(cast.Args[0], input) ||
		(valueCastFunction(cast.Args[0]) != nil || valueCastFunction(input) != nil) &&
			!matchesSavedValueCast(cast.Args[0], input) {
		return nil
	}
	return wrapSavedCollationCast(saved, input)
}

func wrapSavedCollationCast(saved, input *Expr) *Expr {
	// Reuse only the saved cast contract. The freshly bound input carries the
	// target column ordinal, width and any other retyped dependencies.
	restored := DeepCopyExpr(saved)
	restored.GetF().Args[0] = input
	restored.Typ.NotNullable = input.Typ.NotNullable
	restored.GetF().Args[1].Typ.NotNullable = input.Typ.NotNullable
	return restored
}
