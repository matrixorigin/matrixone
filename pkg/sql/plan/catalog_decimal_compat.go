// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"slices"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// MigrateLegacyCatalogTableDef normalizes execution-owned catalog expressions
// before binding consumers. Catalog storage and its shared nested objects are
// immutable; individual migrations must detach anything they change.
// ctx belongs to this compilation; proc.Ctx belongs to a pipeline and may have
// been canceled by the preceding statement before the process is reused.
func MigrateLegacyCatalogTableDef(ctx context.Context, proc *process.Process, tableDef *plan.TableDef) error {
	if tableDef == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// DEFAULT(col) needs the original syntax even in a bind-only view
	// probe. Recovering it requires no expression evaluation.
	recoverLegacySignedDefaults(ctx, tableDef)

	// The HEX default repair below evaluates a reconstructed expression. These
	// execution-expression repairs do not change the relation's column types,
	// and must wait for ordinary compilation after a bind-only view probe.
	if defines.IsNoEvaluationViewBinding(ctx) {
		return ctx.Err()
	}
	if err := MigrateLegacyHexTableDef(proc, tableDef); err != nil {
		return err
	}
	checksOwned, colsOwned := false, false
	for i, check := range tableDef.Checks {
		if check == nil {
			continue
		}
		expr, changed, err := normalizeCatalogExpr(ctx, check.Check)
		if err != nil {
			return err
		}
		if changed {
			if !checksOwned {
				tableDef.Checks = slices.Clone(tableDef.Checks)
				checksOwned = true
			}
			owned := *check
			owned.Check = expr
			tableDef.Checks[i] = &owned
		}
	}
	for i, col := range tableDef.Cols {
		if col == nil {
			continue
		}
		defaultExpr, defaultChanged, err := normalizeCatalogExpr(ctx, col.GetDefault().GetExpr())
		if err != nil {
			return err
		}
		onUpdateExpr, onUpdateChanged, err := normalizeCatalogExpr(ctx, col.GetOnUpdate().GetExpr())
		if err != nil {
			return err
		}
		generatedExpr, generatedChanged, err := normalizeCatalogExpr(ctx, col.GetGeneratedCol().GetExpr())
		if err != nil {
			return err
		}
		if !defaultChanged && !onUpdateChanged && !generatedChanged {
			continue
		}
		// Taking this copy's address makes it escape. Allocate it only after
		// finding a rewrite, so ordinary schemas pay no per-column allocation.
		owned := *col
		if defaultChanged {
			def := *col.Default
			def.Expr = defaultExpr
			owned.Default = &def
		}
		if onUpdateChanged {
			update := *col.OnUpdate
			update.Expr = onUpdateExpr
			owned.OnUpdate = &update
		}
		if generatedChanged {
			generated := *col.GeneratedCol
			generated.Expr = generatedExpr
			owned.GeneratedCol = &generated
		}
		if !colsOwned {
			tableDef.Cols = slices.Clone(tableDef.Cols)
			colsOwned = true
		}
		tableDef.Cols[i] = &owned
	}
	return nil
}

// Only the operator that synthesized a coercion may remove it. In particular,
// a top-level column assignment and an explicit CAST keep their target domains.
func catalogDecimalOperator(name string, arity int) bool {
	if name == "between" {
		return arity == 3
	}
	if name == "in_range" {
		return arity == 4
	}
	if arity != 2 {
		return false
	}
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=", "+", "-", "*", "/", "div", "%", "mod":
		return true
	default:
		return false
	}
}

func catalogImplicitDecimalSource(expr *plan.Expr) *plan.Expr {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.SyntaxExplicitCast ||
		fn.Func.ObjName != "cast" || len(fn.Args) != 2 ||
		!types.T(expr.Typ.Id).IsDecimal() {
		return nil
	}
	fid, overload := function.DecodeOverloadID(fn.Func.Obj)
	if fid != function.CAST || overload != 0 {
		return nil
	}
	return fn.Args[0]
}

func insufficientCatalogIntegerCast(expr *plan.Expr) bool {
	source := catalogImplicitDecimalSource(expr)
	if source == nil || expr.Typ.Width <= 0 {
		return false
	}
	var digits int32
	switch types.T(source.Typ.Id) {
	case types.T_int8, types.T_uint8:
		digits = 3
	case types.T_int16, types.T_uint16:
		digits = 5
	case types.T_int32, types.T_uint32:
		digits = 10
	case types.T_int64:
		digits = 19
	case types.T_uint64, types.T_bit:
		digits = 20
	default:
		return false
	}
	return digits > expr.Typ.Width-expr.Typ.Scale
}

// normalizeCatalogExpr is copy-on-write and structural: do not reparse
// OriginString using today's SQL mode or reevaluate folded literal provenance.
// Restore the identity of stored calls and repair insufficient implicit integer
// domains. Rebind dependent operators only when their argument types change.
func normalizeCatalogExpr(ctx context.Context, expr *plan.Expr) (*plan.Expr, bool, error) {
	if expr == nil {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if list := expr.GetList(); list != nil {
		items, _, err := normalizeCatalogArgs(ctx, list.List)
		if err != nil || items == nil {
			return expr, false, err
		}
		owned, values := *expr, *list
		values.List = items
		owned.Expr = &plan.Expr_List{List: &values}
		return &owned, true, nil
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return expr, false, nil
	}
	ownedArgs, typeChanged, err := normalizeCatalogArgs(ctx, fn.Args)
	if err != nil {
		return nil, false, err
	}
	args := fn.Args
	if ownedArgs != nil {
		args = ownedArgs
	}
	id := currentCatalogCallID(ctx, fn)
	operator := catalogDecimalOperator(fn.Func.ObjName, len(args))
	needsDomainRepair := false
	if operator {
		for _, arg := range args {
			needsDomainRepair = needsDomainRepair || insufficientCatalogIntegerCast(arg)
		}
	}
	if ownedArgs == nil && !needsDomainRepair && id == fn.Func.Obj {
		return expr, false, nil
	}
	if operator && (needsDomainRepair || typeChanged) {
		args = slices.Clone(args)
		for i, arg := range args {
			if source := catalogImplicitDecimalSource(arg); source != nil {
				args[i] = source
			}
		}
		typeChanged = true
	}
	owned := *expr
	if !typeChanged || fn.Func.ObjName == "cast" || fn.Func.ObjName == "cast_strict" || fn.Func.ObjName == "cast_assign" || fn.Func.ObjName == "cast_assign_ignore" {
		// Assignment/explicit casts retain both their overload and destination.
		copyFn := *fn
		if id != fn.Func.Obj {
			ref := *fn.Func
			ref.Obj = id
			copyFn.Func = &ref
		}
		copyFn.Args = args
		owned.Expr = &plan.Expr_F{F: &copyFn}
		return &owned, true, nil
	}
	// Binding may normalize argument metadata: detach even unchanged siblings.
	for i, arg := range args {
		if i == 0 {
			args = slices.Clone(args)
		}
		args[i] = DeepCopyExpr(arg)
	}
	rebound, err := BindFuncExprImplByPlanExpr(ctx, fn.Func.ObjName, args)
	if err != nil {
		return nil, false, err
	}
	owned.Typ, owned.Expr = rebound.Typ, rebound.Expr
	if newFn := owned.GetF(); newFn != nil {
		newFn.AggConfig = fn.AggConfig
	}
	return &owned, true, nil
}

// Copy only the paths that change. A function identity repair can change its
// value without changing the argument type seen by the parent operator.
func normalizeCatalogArgs(ctx context.Context, args []*plan.Expr) (owned []*plan.Expr, typeChanged bool, err error) {
	for i, arg := range args {
		item, changed, err := normalizeCatalogExpr(ctx, arg)
		if err != nil {
			return nil, false, err
		}
		if changed {
			if owned == nil {
				owned = slices.Clone(args)
			}
			owned[i] = item
			typeChanged = typeChanged || arg.Typ.Id != item.Typ.Id || arg.Typ.Width != item.Typ.Width || arg.Typ.Scale != item.Typ.Scale
		}
	}
	return owned, typeChanged, nil
}

// JSON decimal conversions can occur at the assignment boundary or inside
// another generated expression or CHECK.
func isJSONDecimalConversion(expr *plan.Expr) bool {
	fn := expr.GetF()
	return fn != nil && fn.Func != nil && fn.Func.ObjName == "cast" &&
		len(fn.Args) == 2 && fn.Args[0] != nil && fn.Args[0].Typ.Id == int32(types.T_json) &&
		(expr.Typ.Id == int32(types.T_decimal64) || expr.Typ.Id == int32(types.T_decimal128))
}

func exprHasJSONDecimalConversion(expr *plan.Expr) bool {
	found := false
	_ = plan.VisitExprTree(expr, func(node *plan.Expr) error {
		if isJSONDecimalConversion(node) {
			found = true
		}
		return nil
	})
	return found
}

func hasLegacyJSONDecimalCast(expr *plan.Expr) bool {
	found := false
	_ = plan.VisitExprTree(expr, func(node *plan.Expr) error {
		if isJSONDecimalConversion(node) && (isCastOverload(node, 0) || isCastOverload(node, 1) || isCastOverload(node, function.ReleasedJSONDecimalCastOverload)) {
			found = true
		}
		return nil
	})
	return found
}

func isSameDefaultTargetType(a, b plan.Type) bool {
	return isSameColumnType(a, b) &&
		a.SameCollation(b) &&
		a.PadSpace == b.PadSpace &&
		a.GetNumericAttributes() == b.GetNumericAttributes()
}

func isFoldedDefaultExpr(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if inner, _, ok := matchUnsignedDecimalAssignmentComposition(expr); ok {
		expr = inner
	}
	return expr.GetLit() != nil
}

// foldedDefaultUsesJSONDecimal identifies an unchanged folded historical
// JSON-to-DECIMAL DEFAULT whose stored literal can be reused losslessly for
// targetType. Reusing a post-assignment literal is lossless only when the
// column type is unchanged, or when both old and new columns are DECIMAL at the
// same scale and the DEFAULT expression itself had scale at most oldCol's scale.
func foldedDefaultUsesJSONDecimal(
	bindCtx context.Context,
	oldCol *ColDef,
	defaultAttr *tree.AttributeDefault,
	targetType plan.Type,
	columns []*ColDef,
) bool {
	if oldCol == nil || oldCol.Default == nil || oldCol.Default.Expr == nil ||
		defaultAttr == nil || defaultAttr.Expr == nil ||
		!isFoldedDefaultExpr(oldCol.Default.Expr) {
		return false
	}
	semanticExpr := unwrapParenExpr(defaultAttr.Expr)
	if semanticExpr == nil || isNullAstExpr(semanticExpr) {
		return false
	}
	switch e := semanticExpr.(type) {
	case *tree.NumVal, *tree.StrVal:
		return false
	case *tree.UnaryExpr:
		if _, ok := unwrapParenExpr(e.Expr).(*tree.NumVal); ok {
			return false
		}
	}
	bindForType := func(typ plan.Type) (*plan.Expr, error) {
		if types.T(typ.Id).IsRune() {
			str := makeTypeByPlan2Type(typ).RuneStringType()
			typ.Id, typ.Width, typ.Scale = int32(str.Oid), str.Width, str.Scale
		}
		binder := NewDefaultBinderWithColumns(bindCtx, typ, columns)
		if isAttributedDecimalPlanType(typ) {
			binder.baseBinder.suppressDefaultValueBindType = true
		}
		return binder.bindPersistedExpr(semanticExpr, 0, false)
	}
	planExpr, err := bindForType(oldCol.Typ)
	if err != nil {
		return false
	}
	if exprHasJSONDecimalConversion(planExpr) {
		if isSameDefaultTargetType(oldCol.Typ, targetType) {
			return true
		}
		if !types.T(oldCol.Typ.Id).IsDecimal() ||
			!types.T(targetType.Id).IsDecimal() ||
			oldCol.Typ.Scale != targetType.Scale ||
			!types.T(planExpr.Typ.Id).IsDecimal() ||
			planExpr.Typ.Scale > oldCol.Typ.Scale {
			return false
		}
		targetPlanExpr, err := bindForType(targetType)
		if err != nil {
			return false
		}
		return types.T(targetPlanExpr.Typ.Id).IsDecimal() &&
			targetPlanExpr.Typ.Scale <= oldCol.Typ.Scale
	}
	if planExpr.Typ.Id != int32(types.T_json) {
		return false
	}
	if (oldCol.Typ.Id != int32(types.T_decimal64) && oldCol.Typ.Id != int32(types.T_decimal128)) ||
		(targetType.Id != int32(types.T_decimal64) && targetType.Id != int32(types.T_decimal128)) ||
		oldCol.Typ.Scale != targetType.Scale {
		return false
	}
	// Adding UNSIGNED to a previously signed implicit JSON default must
	// re-evaluate the JSON text so a negative value rounded to 0.00 is rejected.
	if !isAttributedDecimalPlanType(oldCol.Typ) && isAttributedDecimalPlanType(targetType) {
		return false
	}
	return true
}

func unwrapOuterDefaultAssignmentCast(expr *plan.Expr, hasConversion func(*plan.Expr) bool) *plan.Expr {
	for expr != nil {
		if inner, _, ok := matchUnsignedDecimalAssignmentComposition(expr); ok && hasConversion(inner) {
			expr = inner
			continue
		}
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || fn.SyntaxExplicitCast || len(fn.Args) != 2 ||
			fn.Args[0] == nil || fn.Args[1].GetT() == nil || !hasConversion(fn.Args[0]) {
			break
		}
		switch fn.Func.ObjName {
		case "cast_strict", "cast_assign", "cast_assign_ignore":
			expr = fn.Args[0]
		case "cast":
			if isCastOverload(expr, 0) {
				expr = fn.Args[0]
			} else {
				return expr
			}
		default:
			return expr
		}
	}
	return expr
}

// restoreUnchangedJSONDecimalDefaultCasts restores surviving historical
// JSON-to-DECIMAL CAST overloads onto a freshly bound non-folded DEFAULT when
// MODIFY or CHANGE repeats the same expression on an unchanged or lossless
// same-scale DECIMAL destination.
func restoreUnchangedJSONDecimalDefaultCasts(
	bindCtx context.Context,
	oldCol *ColDef,
	specNewColumn *tree.ColumnTableDef,
	colType plan.Type,
	defaultValue *plan.Default,
) {
	if oldCol == nil || oldCol.Default == nil || oldCol.Default.Expr == nil ||
		defaultValue == nil || defaultValue.Expr == nil {
		return
	}
	stored := oldCol.Default.Expr
	if !hasLegacyJSONDecimalCast(stored) {
		return
	}
	matched := false
	for _, attr := range specNewColumn.Attributes {
		if a, ok := attr.(*tree.AttributeDefault); ok && defaultAstExprEquals(bindCtx, oldCol.Default.OriginString, a.Expr) {
			matched = true
			break
		}
	}
	if !matched {
		return
	}
	oldInner := unwrapOuterDefaultAssignmentCast(stored, hasLegacyJSONDecimalCast)
	if !isSameDefaultTargetType(oldCol.Typ, colType) {
		if !types.T(oldCol.Typ.Id).IsDecimal() ||
			!types.T(colType.Id).IsDecimal() ||
			oldCol.Typ.Scale != colType.Scale ||
			!types.T(oldInner.Typ.Id).IsDecimal() ||
			oldInner.Typ.Scale > oldCol.Typ.Scale {
			return
		}
	}
	candidate := DeepCopyExpr(defaultValue.Expr)
	newInner := unwrapOuterDefaultAssignmentCast(candidate, exprHasJSONDecimalConversion)
	if preserveRetainedJSONDecimalCasts(bindCtx, oldInner, newInner) == nil {
		defaultValue.Expr = candidate
	}
}

func retargetPreservedDefaultExpr(
	bindCtx context.Context,
	proc *process.Process,
	stored *plan.Expr,
	target plan.Type,
	colNameOrigin string,
) (*plan.Expr, error) {
	if stored == nil {
		return nil, nil
	}
	if isSameDefaultTargetType(stored.Typ, target) {
		if _, existingCol, ok := matchUnsignedDecimalAssignmentComposition(stored); !ok || existingCol == colNameOrigin {
			return DeepCopyExpr(stored), nil
		}
	}
	source := DeepCopyExpr(stored)
	if inner, _, ok := matchUnsignedDecimalAssignmentComposition(source); ok {
		source = inner
	}
	if isAttributedDecimalPlanType(target) {
		if err := validateUnsignedDecimalStrictConstantDefault(bindCtx, proc, target, source, colNameOrigin); err != nil {
			return nil, err
		}
		return makePlan2AssignmentCastExprForColumn(bindCtx, source, target, colNameOrigin)
	}
	converted, err := convertedPersistedAssignment(bindCtx, source, target)
	if err != nil {
		return nil, err
	}
	if source.GetLit() == nil {
		return converted, nil
	}
	folded, err := foldBoundConstant(bindCtx, DeepCopyExpr(converted), proc)
	if err != nil {
		return nil, mapDDLAssignmentCastError(bindCtx, target, colNameOrigin, err)
	}
	return folded, nil
}

// CHANGE and MODIFY repeat the DEFAULT even for a rename, comment, or
// same-scale precision change. Preserve an unchanged folded historical
// JSON-to-DECIMAL literal when it is lossless for the destination and apply
// normal destination assignment and range checks.
func preserveUnchangedFoldedJSONDecimalDefault(
	bindCtx context.Context,
	oldCol *ColDef,
	specNewColumn *tree.ColumnTableDef,
	colType plan.Type,
	proc *process.Process,
	columns []*ColDef,
) (*plan.Default, error) {
	if oldCol == nil || oldCol.Default == nil || oldCol.Default.Expr == nil ||
		!isFoldedDefaultExpr(oldCol.Default.Expr) {
		return nil, nil
	}
	for _, attr := range specNewColumn.Attributes {
		a, ok := attr.(*tree.AttributeDefault)
		if !ok || !defaultAstExprEquals(bindCtx, oldCol.Default.OriginString, a.Expr) {
			continue
		}
		if !foldedDefaultUsesJSONDecimal(bindCtx, oldCol, a, colType, columns) {
			return nil, nil
		}
		value := *oldCol.Default
		value.NullAbility = getColumnNullAbility(specNewColumn)
		var err error
		value.Expr, err = retargetPreservedDefaultExpr(bindCtx, proc, value.Expr, colType, specNewColumn.Name.ColNameOrigin())
		if err != nil {
			return nil, err
		}
		return &value, nil
	}
	return nil, nil
}

// replayPreservedJSONDecimalDefault proves folded-literal retargets produced
// during COPY ALTER so the internal CREATE TABLE preserves the exact converted
// literal without re-authoring the SQL under fresh exact semantics.
func replayPreservedJSONDecimalDefault(
	bindCtx context.Context,
	replay *persistedDDLReplay,
	source *ColDef,
	defaultDef *tree.ColumnTableDef,
	colType plan.Type,
	proc *process.Process,
) (*plan.Default, error) {
	if replay == nil || replay.original == nil || source == nil || source.Default == nil || source.Default.Expr == nil {
		return nil, nil
	}
	var oldCol *ColDef
	if source.ColId != 0 {
		for _, col := range replay.original.Cols {
			if col != nil && col.ColId == source.ColId {
				oldCol = col
				break
			}
		}
	}
	if oldCol == nil {
		oldCol = FindColumn(replay.original.Cols, source.Name)
	}
	if oldCol == nil || oldCol.Default == nil || !isFoldedDefaultExpr(oldCol.Default.Expr) {
		return nil, nil
	}
	candidate, err := preserveUnchangedFoldedJSONDecimalDefault(bindCtx, oldCol, defaultDef, colType, proc, replay.original.Cols)
	if err != nil || candidate == nil || !proto.Equal(candidate.Expr, source.Default.Expr) {
		return nil, nil
	}
	return candidate, nil
}

// Both trees bind the same retained expression. Keep newly bound inputs
// (including DEFAULT values and remapped column positions), but carry each
// historical conversion at its original location. A different tree shape
// cannot safely identify which conversions have verified release provenance.
func preserveRetainedJSONDecimalCasts(ctx context.Context, source, bound *plan.Expr) error {
	if !hasLegacyJSONDecimalCast(source) {
		return nil
	}
	var restore func(*plan.Expr, *plan.Expr) bool
	restore = func(old, next *plan.Expr) bool {
		before, after := old.GetF(), next.GetF()
		if isJSONDecimalConversion(old) {
			if !isJSONDecimalConversion(next) || !sameGeneratedBindingType(old.Typ, next.Typ) {
				return false
			}
			after.Func.Obj = before.Func.Obj
		}
		args, rebound := before.GetArgs(), after.GetArgs()
		if old.GetList() != nil {
			args, rebound = old.GetList().List, next.GetList().GetList()
		}
		if before.GetFunc().GetObjName() != after.GetFunc().GetObjName() || len(args) != len(rebound) {
			return !hasLegacyJSONDecimalCast(old)
		}
		for i, arg := range args {
			if !restore(arg, rebound[i]) {
				return false
			}
		}
		return true
	}
	if !restore(source, bound) {
		return moerr.NewNotSupported(ctx, "cannot preserve historical JSON to DECIMAL conversion in retained expression")
	}
	return nil
}
