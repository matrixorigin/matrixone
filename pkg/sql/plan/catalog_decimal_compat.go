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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// MigrateLegacyCatalogTableDef repairs the bound CHECK, DEFAULT, ON UPDATE and
// generated-column expressions of a resolved TableDef before plans consume
// them. Catalogs written before integer -> DECIMAL casts enforced their target
// width (#30367, #34559) persisted operator coercions such as
// CAST(bigint AS DECIMAL64(18,0)) inside `bigint > time`. Reusing them as
// stored would now reject in-domain values. tableDef must be the planner-owned
// shell returned by CloneTableDefForPlan: the catalog's nested objects are
// shared and immutable, so every rewrite detaches what it changes.
func MigrateLegacyCatalogTableDef(ctx context.Context, tableDef *plan.TableDef) error {
	if tableDef == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	checksOwned, colsOwned := false, false
	for i, check := range tableDef.Checks {
		if check == nil {
			continue
		}
		expr, changed, err := normalizeCatalogDecimalExpr(ctx, check.Check)
		if err != nil {
			return err
		}
		if repaired := recoverFormatTextCasts(ctx, tableDef, expr, check.OriginSql, nil); repaired != nil {
			expr, changed = repaired, true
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
		defaultExpr, defaultChanged, err := normalizeCatalogColumnExpr(ctx, col.GetDefault().GetExpr())
		if err != nil {
			return err
		}
		onUpdateExpr, onUpdateChanged, err := normalizeCatalogColumnExpr(ctx, col.GetOnUpdate().GetExpr())
		if err != nil {
			return err
		}
		generatedExpr, generatedChanged, err := normalizeCatalogColumnExpr(ctx, col.GetGeneratedCol().GetExpr())
		if err != nil {
			return err
		}
		if repaired := recoverFormatTextCasts(ctx, tableDef, generatedExpr, col.GetGeneratedCol().GetOriginString(), col); repaired != nil {
			generatedExpr, generatedChanged = repaired, true
		}
		if !defaultChanged && !onUpdateChanged && !generatedChanged {
			continue
		}
		// Copy the column only after finding a rewrite, so ordinary schemas
		// pay no per-column allocation.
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

// Released binders used CAST slot 0 for both an explicit CAST AS CHAR and
// FORMAT's implicit conversion. Consult the declaration only for ambiguous
// expressions. Accept the rebind only if removing the explicit CAST markers
// reproduces the saved expression. Never mutate the shared catalog tree.
func recoverFormatTextCasts(ctx context.Context, table *TableDef, expr *Expr, origin string, col *ColDef) *Expr {
	if expr.GetF() == nil {
		return nil
	}
	lower := strings.ToLower(origin)
	if !strings.Contains(lower, "format") || !strings.Contains(lower, "cast") {
		return nil
	}
	ambiguous := false
	_ = visitPlanExprTree(expr, func(node *Expr) error {
		if fn := node.GetF(); fn != nil && function.PreserveFormatCast(fn) && !fn.Args[0].Typ.CollationCoercibilitySet {
			ambiguous = true
		}
		return nil
	})
	if !ambiguous {
		return nil
	}
	ctx = schemaExprRebindContext(ctx, expr)
	var rebound *Expr
	if col == nil {
		rebound, _ = bindCheckExpr(ctx, table, origin, -1)
	} else {
		gen, err := bindGeneratedColumnOrigin(ctx, origin, col, table.Cols, col.GeneratedCol.IsStored)
		if err != nil {
			return nil
		}
		rebound = gen.GetExpr()
	}
	if rebound == nil {
		return nil
	}
	var casts []*plan.ObjectRef
	_ = visitPlanExprTree(rebound, func(node *Expr) error {
		fn := node.GetF()
		if id, _ := function.DecodeOverloadID(fn.GetFunc().GetObj()); id == function.FORMAT && len(fn.Args) > 0 {
			cast := fn.Args[0].GetF().GetFunc()
			if cast.GetObj() == function.EncodeOverloadID(function.CAST, 1) && fn.Args[0].Typ.Id == int32(types.T_varchar) {
				casts = append(casts, cast)
				cast.Obj = function.EncodeOverloadID(function.CAST, 0)
			}
		}
		return nil
	})
	if len(casts) == 0 || !generatedOriginExprEqual(ctx, expr, rebound) {
		return nil
	}
	for _, cast := range casts {
		cast.Obj = function.EncodeOverloadID(function.CAST, 1)
	}
	return rebound
}

// LegacyCatalogGeneratedExprChanged lets a tenant upgrade identify affected
// tables directly from the persisted generated-column definitions. Use the
// same normalization as the DDL and DML planners.
func LegacyCatalogGeneratedExprChanged(ctx context.Context, generated *plan.GeneratedCol) (bool, error) {
	_, changed, err := normalizeCatalogColumnExpr(ctx, generated.GetExpr())
	return changed || catalogBinaryDecimalEvaluationChanged(generated.GetExpr()), err
}

// Flagged literal casts historically interpreted the binary magnitude as an
// already scaled coefficient. The cast stays bound to the same overload even
// though evaluation now scales the integer magnitude before storing it.
func catalogBinaryDecimalEvaluationChanged(expr *plan.Expr) bool {
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		if catalogCastFunction(fn.Func.ObjName) && len(fn.Args) == 2 && types.T(expr.Typ.Id).IsDecimal() &&
			fn.Args[0].GetLit().GetIsBin() {
			return true
		}
		for _, arg := range fn.Args {
			if catalogBinaryDecimalEvaluationChanged(arg) {
				return true
			}
		}
	}
	for _, arg := range expr.GetList().GetList() {
		if catalogBinaryDecimalEvaluationChanged(arg) {
			return true
		}
	}
	return false
}

// Only the operator that synthesized a coercion may remove it. A top-level
// column assignment and an explicit CAST keep their declared target domains.
// GREATEST and LEAST synthesize one common DECIMAL target for their operands;
// before #34559 that target ignored BIT operands (e.g. BIT(8) with
// DECIMAL(4,2) stored CAST(b AS DECIMAL64(4,2))).
func catalogDecimalOperator(name string, arity int) bool {
	switch name {
	case "between":
		return arity == 3
	case "in_range":
		return arity == 4
	case "greatest", "least":
		return arity >= 2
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

// catalogIntegerDecimalDigits is the number of integral decimal digits that
// hold every value of an integer-family operand, including BIT(n) by its
// declared width, or 0 for any other type.
func catalogIntegerDecimalDigits(typ plan.Type) int32 {
	digits, _ := function.IntegerDecimalDigits(makeTypeByPlan2Type(typ))
	return digits
}

// catalogImplicitIntegerDecimalSource returns the integer-family operand of an
// implicit CAST to DECIMAL. Explicit CAST(... AS DECIMAL) binds to overload 1
// (#25898) and is never returned. Writers older than that persisted explicit
// casts with overload 0 as well; limiting the repair to integer sources keeps
// it value-preserving for them too, because no writer before #34559 checked
// the width of an integer -> DECIMAL cast.
func catalogImplicitIntegerDecimalSource(expr *plan.Expr) *plan.Expr {
	fn := catalogImplicitCast(expr)
	if fn == nil || !types.T(expr.Typ.Id).IsDecimal() {
		return nil
	}
	if catalogIntegerDecimalDigits(fn.Args[0].Typ) == 0 {
		return nil
	}
	return fn.Args[0]
}

// insufficientCatalogIntegerCast reports whether an implicit integer ->
// DECIMAL cast cannot hold every value of its operand's integer type. An
// integer literal is sized by its type, e.g. BIGINT for 5, as the head
// arithmetic, comparison and GREATEST/LEAST binders size it (#34559). A
// cast to DECIMAL256(76,s) has no wider DECIMAL domain to rebind to; head
// binders use it when only a BIT operand's declared domain exceeds
// DECIMAL256.
func insufficientCatalogIntegerCast(expr *plan.Expr) bool {
	source := catalogImplicitIntegerDecimalSource(expr)
	if source == nil || expr.Typ.Width <= 0 ||
		(expr.Typ.Id == int32(types.T_decimal256) && expr.Typ.Width >= types.T_decimal256.ToType().Width) {
		return false
	}
	return catalogIntegerDecimalDigits(source.Typ) > expr.Typ.Width-expr.Typ.Scale
}

// catalogComparisonConstantCast reports whether args[i] is a constant cast
// that one of the binder's value-based rewrites writes. Each casts a literal
// to the type T of the operand it is compared with, only when checkNoNeedCast
// proves T holds the literal's value (see catalogFittingConstant), and a
// fresh binding stores the same cast:
//   - the column-vs-constant rewrite of =, <, <=, >, >= and <> casts the
//     constant compared with a column, e.g. CAST(5 AS DECIMAL64(4,2)) in
//     CHECK(d > 5);
//   - IN and NOT IN cast a list item to the left operand's type, whatever the
//     operand is, and compare a single such item with = or != (the left
//     operand first), e.g. CAST(5 AS DECIMAL64(4,2)) in d NOT IN (5, 500);
//   - BETWEEN casts both bounds to its first operand's type when that type
//     holds both, e.g. CHECK(d BETWEEN 0 AND 5) for DECIMAL(4,0).
//
// A literal T does not hold, e.g. 500 in CHECK(d < 500), is sized by its
// type and rebound. The IN and BETWEEN operand is the expression as the user
// wrote it, never the binder's implicit CAST: an operator's own coercion
// casts every operand, as the base stored tm BETWEEN 0 AND 5 with TIME and
// both bounds cast to DECIMAL64(18,0).
func catalogComparisonConstantCast(name string, args []*plan.Expr, i int) bool {
	switch name {
	case "between":
		if len(args) != 3 || i == 0 || catalogImplicitCast(args[0]) != nil {
			return false
		}
		return catalogFittingConstant(args[0].Typ, args[1]) && catalogFittingConstant(args[0].Typ, args[2])
	case "=", "!=", "<", "<=", ">", ">=", "<>":
	default:
		return false
	}
	if len(args) != 2 {
		return false
	}
	other := args[1-i]
	inListItem := (name == "=" || name == "!=") && i == 1 && catalogImplicitCast(other) == nil
	if other.GetCol() == nil && !inListItem {
		return false
	}
	return catalogFittingConstant(other.Typ, args[i])
}

// catalogFittingConstant reports whether arg is a literal, or the implicit
// CAST of one, of type typ, where checkNoNeedCast admits the literal to typ:
// the form the binder's value-based rewrites write for a constant.
func catalogFittingConstant(typ plan.Type, arg *plan.Expr) bool {
	if !isSameColumnType(typ, arg.Typ) {
		return false
	}
	lit := arg
	if fn := catalogImplicitCast(arg); fn != nil {
		lit = fn.Args[0]
	}
	if lit.GetLit() == nil {
		return false
	}
	return checkNoNeedCast(makeTypeByPlan2Expr(lit), makeTypeByPlan2Type(typ), lit)
}

// catalogInListRejectsItem reports whether an IN or NOT IN list holds an
// insufficient integer -> DECIMAL item that the binder's value check no
// longer admits to the typed list. The binder casts an item to the left
// operand's type only when checkNoNeedCast holds (base_binder.go in/not_in).
// The base admitted any integer literal in the INT32 range, so d IN (5, 500)
// for DECIMAL(4,2) stored CAST(500 AS DECIMAL64(4,2)), which the width check
// rejects for every row. A fresh binding keeps the items that fit in the
// typed list and compares each other item with = or != in a common domain
// that holds it; the rebound list does the same.
func catalogInListRejectsItem(name string, args []*plan.Expr) bool {
	if (name != "in" && name != "not_in") || len(args) != 2 || args[0].GetList() != nil {
		return false
	}
	list := args[1].GetList()
	if list == nil {
		return false
	}
	for _, item := range list.List {
		if insufficientCatalogIntegerCast(item) && !catalogFittingConstant(args[0].Typ, item) {
			return true
		}
	}
	return false
}

// catalogInsufficientIntegerOperand reports whether an operator holds an
// insufficient implicit integer -> DECIMAL operand.
func catalogInsufficientIntegerOperand(name string, args []*plan.Expr) bool {
	for i, arg := range args {
		if insufficientCatalogIntegerCast(arg) && !catalogComparisonConstantCast(name, args, i) {
			return true
		}
	}
	return false
}

// catalogImplicitCast returns the function of an implicit (overload 0) CAST,
// the form the binder inserts to coerce an operand, or nil.
func catalogImplicitCast(expr *plan.Expr) *plan.Function {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) != 2 ||
		fn.Args[0] == nil || fn.Args[1] == nil {
		return nil
	}
	if fid, overload := function.DecodeOverloadID(fn.Func.Obj); fid != function.CAST || overload != 0 {
		return nil
	}
	return fn
}

// catalogExactCastSource returns the operand of the implicit CAST the binder
// inserted to convert an operator's argument to a DECIMAL domain, when that
// cast either rejects a value or keeps it exactly, or nil. A rebound operator
// can drop such a cast and derive its operand domain from the operand itself,
// as a fresh binding does, without changing any value the stored tree
// accepted:
//   - a bare NULL, which the binder typed with the operator's common type;
//   - a cast to the operand's own type;
//   - an integer-family operand cast to DECIMAL (see
//     catalogImplicitIntegerDecimalSource);
//   - a DECIMAL, TIME, DATETIME or TIMESTAMP operand cast to a DECIMAL with at
//     least the operand's scale.
//
// The binder converts an argument once, so callers consider only its
// outermost CAST. Any CAST below it, and an implicit cast to a type other
// than DECIMAL, can be the user's: CAST(NULL AS INT), BIGINT, YEAR or TIME
// binds to overload 0. Other implicit casts, e.g. DECIMAL to DOUBLE or a
// scale-reducing DECIMAL cast, can change a value and stay in place. An
// explicit CAST to DECIMAL (overload 1) is never returned.
func catalogExactCastSource(expr *plan.Expr) *plan.Expr {
	fn := catalogImplicitCast(expr)
	if fn == nil || !types.T(expr.Typ.Id).IsDecimal() {
		return nil
	}
	source := fn.Args[0]
	if isNullExpr(source) || isSameColumnType(source.Typ, expr.Typ) ||
		catalogIntegerDecimalDigits(source.Typ) > 0 {
		return source
	}
	switch types.T(source.Typ.Id) {
	case types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_time, types.T_datetime, types.T_timestamp:
		if expr.Typ.Scale >= max(source.Typ.Scale, 0) {
			return source
		}
	}
	return nil
}

// catalogOperandType is the type an operator's binder derives its operand
// domain from: the type below the argument's exact implicit cast.
func catalogOperandType(expr *plan.Expr) plan.Type {
	if source := catalogExactCastSource(expr); source != nil {
		return source.Typ
	}
	return expr.Typ
}

func sameCatalogDecimalType(a, b plan.Type) bool {
	return a.Id == b.Id && a.Width == b.Width && a.Scale == b.Scale
}

// catalogOperandChanged reports whether the migration changed the type of an
// operand, directly or below the implicit cast that coerced it, e.g. a
// repaired GREATEST under COALESCE's CAST(... AS DECIMAL128(18,2)).
func catalogOperandChanged(stored, migrated *plan.Expr) bool {
	if !sameCatalogDecimalType(stored.Typ, migrated.Typ) ||
		!sameCatalogDecimalType(catalogOperandType(stored), catalogOperandType(migrated)) {
		return true
	}
	storedList, migratedList := stored.GetList(), migrated.GetList()
	if storedList == nil || migratedList == nil || len(storedList.List) != len(migratedList.List) {
		return false
	}
	for i := range storedList.List {
		if catalogOperandChanged(storedList.List[i], migratedList.List[i]) {
			return true
		}
	}
	return false
}

// catalogBinderOperand strips the exact implicit cast from an owned copy of
// an operand, including the items of an IN list, so the binder sees the
// operand's own type. A CAST below it is kept (see catalogExactCastSource).
func catalogBinderOperand(expr *plan.Expr) *plan.Expr {
	if source := catalogExactCastSource(expr); source != nil {
		expr = source
	}
	if list := expr.GetList(); list != nil {
		for i := range list.List {
			list.List[i] = catalogBinderOperand(list.List[i])
		}
	}
	return expr
}

func catalogCastFunction(name string) bool {
	switch name {
	case "cast", "cast_strict", "cast_assign", "cast_ignore":
		return true
	default:
		return false
	}
}

// normalizeCatalogColumnExpr repairs a column-valued (DEFAULT, ON UPDATE or
// generated) expression and keeps its stored result type. CREATE TABLE omits
// the assignment cast when an operator already returns the column type, e.g.
// g DECIMAL(4,2) AS (GREATEST(b, d)) on the base. A rebound operator can
// return a wider type, so the assignment cast a fresh CREATE adds is restored
// and the declared column width keeps rejecting values. A stored assignment
// cast keeps its destination (see rebindCatalogCast).
func normalizeCatalogColumnExpr(ctx context.Context, expr *plan.Expr) (*plan.Expr, bool, error) {
	migrated, changed, err := normalizeCatalogDecimalExpr(ctx, expr)
	if err != nil {
		return nil, false, err
	}
	if !changed || isSameColumnType(expr.Typ, migrated.Typ) {
		return migrated, changed, nil
	}
	migrated, err = makePlan2AssignmentCastExpr(ctx, migrated, expr.Typ)
	if err != nil {
		return nil, false, err
	}
	return migrated, true, nil
}

// normalizeCatalogDecimalExpr repairs a stored expression bottom up. It is
// copy-on-write: a subtree that needs no repair is returned as stored, so an
// expression without a legacy coercion below it is unchanged. It is
// structural and does not reparse the origin SQL under today's session
// settings.
//
// A function is rebound by the head binder from its operands, the way a
// fresh CREATE TABLE binds it, when
//   - it is an operator holding an insufficient implicit integer -> DECIMAL
//     operand, the legacy coercion itself; or
//   - it is IN or NOT IN and its list holds such an item that the binder no
//     longer admits to the typed list (see catalogInListRejectsItem); or
//   - the migration changed the type of one of its operands, directly or
//     below the implicit cast the binder inserted for it. COALESCE(GREATEST(b,
//     a), d) stored CAST(GREATEST(...) AS DECIMAL128(18,2)); keeping it around
//     the widened GREATEST would reject values the base accepted.
//
// The exact implicit cast on each operand is dropped first (see
// catalogExactCastSource), so the binder derives the common domain from the
// operands, and a bare NULL typed by the old domain is typed again. CAST nodes,
// including explicit CASTs and the final column assignment, keep their
// overload and destination type (see rebindCatalogCast).
func normalizeCatalogDecimalExpr(ctx context.Context, expr *plan.Expr) (*plan.Expr, bool, error) {
	if expr == nil {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		if e.F != nil && e.F.Func != nil {
			return normalizeCatalogDecimalFunction(ctx, expr, e.F)
		}
	case *plan.Expr_List:
		if e.List != nil {
			return normalizeCatalogDecimalList(ctx, expr, e.List)
		}
	}
	return expr, false, nil
}

func normalizeCatalogDecimalList(ctx context.Context, expr *plan.Expr, list *plan.ExprList) (*plan.Expr, bool, error) {
	var items []*plan.Expr
	for i, item := range list.List {
		migrated, changed, err := normalizeCatalogDecimalExpr(ctx, item)
		if err != nil {
			return nil, false, err
		}
		if changed {
			if items == nil {
				items = slices.Clone(list.List)
			}
			items[i] = migrated
		}
	}
	if items == nil {
		return expr, false, nil
	}
	ownedList := *list
	ownedList.List = items
	owned := *expr
	owned.Expr = &plan.Expr_List{List: &ownedList}
	return &owned, true, nil
}

func normalizeCatalogDecimalFunction(ctx context.Context, expr *plan.Expr, fn *plan.Function) (*plan.Expr, bool, error) {
	var ownedArgs []*plan.Expr
	operandChanged := false
	for i, arg := range fn.Args {
		migrated, changed, err := normalizeCatalogDecimalExpr(ctx, arg)
		if err != nil {
			return nil, false, err
		}
		if changed {
			if ownedArgs == nil {
				ownedArgs = slices.Clone(fn.Args)
			}
			ownedArgs[i] = migrated
			operandChanged = operandChanged || catalogOperandChanged(arg, migrated)
		}
	}
	args := fn.Args
	if ownedArgs != nil {
		args = ownedArgs
	}
	if catalogCastFunction(fn.Func.ObjName) {
		if ownedArgs == nil {
			return expr, false, nil
		}
		owned, err := rebindCatalogCast(ctx, expr, fn, args)
		if err != nil {
			return nil, false, err
		}
		return owned, true, nil
	}
	rebind := operandChanged
	if !rebind && catalogDecimalOperator(fn.Func.ObjName, len(args)) {
		rebind = catalogInsufficientIntegerOperand(fn.Func.ObjName, args)
	}
	if !rebind {
		rebind = catalogInListRejectsItem(fn.Func.ObjName, args)
	}
	if !rebind {
		if ownedArgs == nil {
			return expr, false, nil
		}
		return withCatalogFunctionArgs(expr, fn, args), true, nil
	}
	owned, err := rebindCatalogFunction(ctx, expr, fn, args)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, false, ctxErr
		}
		// The binder rewrites a few functions into forms it does not accept
		// again, e.g. date_add(d, n, unit). Keep such a function and convert
		// each changed operand back to its stored type, so the table stays
		// resolvable and the function sees the operand types it was bound
		// for.
		owned, err = keepCatalogFunctionTypes(ctx, expr, fn, args)
		if err != nil {
			return nil, false, err
		}
	}
	return owned, true, nil
}

func withCatalogFunctionArgs(expr *plan.Expr, fn *plan.Function, args []*plan.Expr) *plan.Expr {
	owned := *expr
	ownedFn := *fn
	ownedFn.Args = args
	owned.Expr = &plan.Expr_F{F: &ownedFn}
	return &owned
}

// rebindCatalogFunction binds fn again from args, the operands below their
// exact implicit cast, and keeps the node's other stored fields.
func rebindCatalogFunction(ctx context.Context, expr *plan.Expr, fn *plan.Function, args []*plan.Expr) (*plan.Expr, error) {
	// The binder may normalize argument metadata in place: detach every
	// argument, including unchanged siblings shared with the catalog.
	rebindArgs := make([]*plan.Expr, len(args))
	for i, arg := range args {
		rebindArgs[i] = catalogBinderOperand(DeepCopyExpr(arg))
	}
	return bindCatalogFunction(ctx, expr, fn, rebindArgs)
}

func bindCatalogFunction(ctx context.Context, expr *plan.Expr, fn *plan.Function, args []*plan.Expr) (*plan.Expr, error) {
	rebound, err := BindFuncExprImplByPlanExpr(ctx, fn.Func.ObjName, args)
	if err != nil {
		return nil, err
	}
	owned := *expr
	owned.Typ, owned.Expr = rebound.Typ, rebound.Expr
	if newFn := owned.GetF(); newFn != nil {
		newFn.AggConfig, newFn.AggConfigType = fn.AggConfig, fn.AggConfigType
	}
	return &owned, nil
}

// keepCatalogFunctionTypes keeps a function that cannot be rebound and casts
// each operand whose type changed back to its stored type. An IN list keeps
// its stored items.
func keepCatalogFunctionTypes(ctx context.Context, expr *plan.Expr, fn *plan.Function, args []*plan.Expr) (*plan.Expr, error) {
	args = slices.Clone(args)
	for i, arg := range args {
		stored := fn.Args[i]
		switch {
		case stored == arg:
		case stored.GetList() != nil:
			args[i] = stored
		case !sameCatalogDecimalType(stored.Typ, arg.Typ):
			restored, err := appendCastBeforeExpr(ctx, arg, stored.Typ)
			if err != nil {
				return nil, err
			}
			args[i] = restored
		}
	}
	return withCatalogFunctionArgs(expr, fn, args), nil
}

// rebindCatalogCast keeps a CAST node's overload and destination type when its
// operand was repaired, so explicit CASTs and declared assignment widths keep
// their semantics, and resolves the overload again for the operand's new
// type. An implicit cast whose operand the repair converted to the
// destination type is dropped, as a fresh binding omits it (see
// makePlan2CastExprWithName). A cast whose operand kept its type keeps its
// node: a stored overload-0 CAST to its operand's own type is the user's,
// e.g. the outer CAST in CAST(CAST(5 + tm AS BIGINT) AS BIGINT), which the
// binder emits as written (appendCastBeforeExprWithOverload).
func rebindCatalogCast(ctx context.Context, expr *plan.Expr, fn *plan.Function, args []*plan.Expr) (*plan.Expr, error) {
	if len(args) != 2 || args[0] == nil || args[1] == nil {
		return withCatalogFunctionArgs(expr, fn, args), nil
	}
	source := args[0]
	_, overload := function.DecodeOverloadID(fn.Func.Obj)
	name := fn.Func.ObjName
	operandTypeChanged := !sameCatalogDecimalType(fn.Args[0].Typ, source.Typ)
	if overload == 0 && (name == "cast" || name == "cast_strict") && operandTypeChanged &&
		!isEnumPlanType(&expr.Typ) && isSameColumnType(source.Typ, expr.Typ) {
		return source, nil
	}
	ownedFn := *fn
	if !sameCatalogDecimalType(fn.Args[0].Typ, source.Typ) {
		fGet, err := function.GetFunctionByNameWithOverload(ctx, name,
			[]types.Type{makeTypeByPlan2Expr(source), makeTypeByPlan2Type(expr.Typ)}, overload)
		if err != nil {
			return nil, err
		}
		ref := *fn.Func
		ref.Obj = fGet.GetEncodedOverloadID()
		ownedFn.Func = &ref
	}
	// Every cast builder takes the result's nullability from its operand.
	target := *args[1]
	target.Typ.NotNullable = source.Typ.NotNullable
	ownedFn.Args = []*plan.Expr{source, &target}
	owned := *expr
	owned.Typ.NotNullable = source.Typ.NotNullable
	owned.Expr = &plan.Expr_F{F: &ownedFn}
	return &owned, nil
}
