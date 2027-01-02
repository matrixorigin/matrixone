// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// bindEnumVariableTypes resolves the comparison collation for session values
// consumed with an ENUM value or its collated text result.
func (b *baseBinder) bindEnumVariableTypes(args []*Expr) {
	if b.builder == nil || b.builder.compCtx == nil {
		return
	}
	resolver, ok := b.builder.compCtx.(userVariableTypeResolver)
	if !ok {
		return
	}
	relevant := false
	for _, arg := range args {
		if arg == nil {
			continue
		}
		if isEnumPlanType(&arg.Typ) {
			relevant = true
		} else if raw, exists := storedMySQLSpecialTypeExpr(arg); exists && isEnumPlanType(&raw.Typ) {
			relevant = true
		} else if b.ctx != nil && isEnumPlanType(b.ctx.mysqlSpecialNumericTypeForExpr(arg)) {
			relevant = true
		} else if arg.GetV() == nil && arg.GetLit() == nil && arg.Typ.CollationCoercibilitySet &&
			(arg.Typ.EnumEncoding == types.EnumCollationGeneralCI || arg.Typ.EnumEncoding == types.EnumCollationUTF8Bin) {
			relevant = true
		}
		if relevant {
			break
		}
	}
	if !relevant {
		return
	}

	var bind func(*Expr) bool
	bind = func(expr *Expr) bool {
		if expr == nil {
			return false
		}
		if variable := b.builder.sourceUserVariable(expr); variable != nil {
			kind, identity, tracked, err := resolver.ResolveUserVariableType(variable.Name)
			if !tracked {
				b.builder.hasUntrackedSessionDependency = true
			}
			if err != nil {
				return false // An undefined variable still fails at execution.
			}
			if variable.ValueKindBound {
				kind = vector.PrepareParamKind(variable.ValueKind)
			} else if direct := expr.GetV(); direct != nil {
				direct.ValueKind, direct.ValueKindBound = uint32(kind), true
			}
			domain := userVariableStringCollation(identity)
			if !kind.IsString() {
				domain = stringCollation{identity: uint32(b.connectionStringCollation()), rank: 5}
			}
			domain.apply(&expr.Typ)
			return true
		}
		changed := false
		if list := expr.GetList(); list != nil {
			for _, item := range list.List {
				changed = bind(item) || changed
			}
		}
		if fn := expr.GetF(); fn != nil {
			for _, arg := range fn.Args {
				changed = bind(arg) || changed
			}
			if changed && fn.Func != nil && !hasExplicitCollation(expr) && types.T(expr.Typ.Id).IsMySQLString() &&
				len(stringResultValueIndexes(strings.ToLower(fn.Func.ObjName), len(fn.Args))) != 0 {
				domain, ok := b.ctx.stringResultCollation(strings.ToLower(fn.Func.ObjName), fn.Args, types.T(expr.Typ.Id))
				if ok {
					b.ctx.applyTextCollation(expr, domain)
				} else {
					expr.Typ.EnumEncoding = 0
					expr.Typ.CollationCoercibility = 0
					expr.Typ.CollationCoercibilitySet = false
				}
			}
		}
		return changed
	}
	for _, arg := range args {
		bind(arg)
	}
}

// Only a pass-through column or scalar query still reads the variable's
// value. A cast, aggregate, or set operation supplies its own domain.
func (builder *QueryBuilder) sourceUserVariable(expr *Expr) *plan.VarRef {
	for expr != nil {
		if variable := expr.GetV(); variable != nil && !variable.System {
			return variable
		}
		if builder == nil {
			break
		}
		if sub := expr.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_SCALAR && sub.RowSize == 1 {
			ctx := builder.ctxByNode[sub.NodeId]
			if ctx == nil || len(ctx.projects) != 1 {
				break
			}
			expr = ctx.projects[0]
			continue
		}
		if col := expr.GetCol(); col != nil {
			if id, ok := builder.tag2NodeID[col.RelPos]; ok {
				node := builder.qry.Nodes[id]
				if node.NodeType == plan.Node_PROJECT && len(node.BindingTags) == 1 &&
					node.BindingTags[0] == col.RelPos && col.ColPos >= 0 && int(col.ColPos) < len(node.ProjectList) {
					expr = node.ProjectList[col.ColPos]
					continue
				}
			}
		}
		break
	}
	return nil
}

func (b *baseBinder) bindOrdinaryVariableStringComparison(name string, args []*Expr) error {
	if len(args) != 2 {
		return nil
	}
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=":
	default:
		return nil
	}
	for i, arg := range args {
		if !makeTypeByPlan2Expr(arg).IsNumeric() || !types.T(args[1-i].Typ.Id).IsMySQLString() {
			continue
		}
		variable := b.builder.sourceUserVariable(arg)
		if variable == nil || variable.ValueKindBound {
			continue
		}
		// Let the JSON comparator consume the variable's original type,
		// just as it does for a numeric literal, column or range bound.
		if jsonTextNumericOperand(b.GetContext(), args) >= 0 {
			return nil
		}
		if _, enum := enumComparisonIdentity(args, b.ctx); enum {
			continue
		}
		text, err := appendCastBeforeExpr(b.GetContext(), arg, makeSimplePlan2Type(types.T_text))
		if err != nil {
			return err
		}
		args[i] = text
	}
	return nil
}

// enumComparisonIdentity resolves result domains rather than walking function
// inputs: conditions and conversion sources do not necessarily define a
// function's output collation.
func enumComparisonIdentity(args []*Expr, bindCtx *BindContext) (uint32, bool) {
	selected, found := stringComparisonCollation(args, bindCtx)
	return selected.identity, found
}

// MySQL collation 224 requires UCA expansions. Keep it distinct from the
// general-CI matcher until the comparison has selected its collation.
const unicodeCILiteralCollation uint32 = 224

func stringComparisonCollation(args []*Expr, bindCtx *BindContext) (stringCollation, bool) {
	return stringComparisonCollationWithConnection(args, bindCtx, 0)
}

// Connection collation is consulted only when an ENUM comparison has an
// equally strong value whose own result collation depends on the connection.
// This leaves unrelated 4.2 string comparisons on their existing path.
func stringComparisonCollationWithConnection(args []*Expr, bindCtx *BindContext, connection uint32) (stringCollation, bool) {
	var selected stringCollation
	found, selectedSet := false, false
	var visit func(*Expr)
	visit = func(expr *Expr) {
		if expr == nil {
			return
		}
		if list := expr.GetList(); list != nil {
			for _, item := range list.List {
				visit(item)
			}
			return
		}
		// An untyped parameter has no collation until execution. An
		// explicit COLLATE is known even before a value is supplied.
		if (expr.GetP() != nil && !hasExplicitCollation(expr)) || (expr.GetV() != nil && !expr.GetV().ValueKindBound) {
			return
		}
		var source *plan.Type
		if isEnumPlanType(&expr.Typ) {
			source = &expr.Typ
		} else if bindCtx != nil {
			source = bindCtx.mysqlSpecialNumericTypeForExpr(expr)
		} else if raw, ok := storedMySQLSpecialTypeExpr(expr); ok {
			source = &raw.Typ
		}
		var candidate stringCollation
		var ok bool
		if isEnumPlanType(source) {
			found = true
			candidate, ok = stringCollation{identity: source.EnumCollation, rank: 2}, true
		} else {
			candidate, ok = expressionStringCollationForComparison(expr, bindCtx, connection)
		}
		if !ok {
			return
		}
		if candidate.identity == types.EnumCollationGeneralCI || candidate.identity == types.EnumCollationUTF8Bin || candidate.identity == unicodeCILiteralCollation {
			found = true
		}
		if !selectedSet {
			selected, selectedSet = candidate, true
		} else {
			selected = mergeStringCollation(selected, candidate)
		}
	}
	for _, arg := range args {
		visit(arg)
	}
	return selected, found
}

func expressionStringCollationForComparison(expr *Expr, bindCtx *BindContext, connection uint32) (stringCollation, bool) {
	candidate, ok := expressionStringCollation(expr)
	if ok && candidate.identity == types.EnumCollationGeneralCI && bindCtx.unicodeCIResult(expr) {
		candidate.identity = unicodeCILiteralCollation
	}
	if !ok || connection == 0 || candidate.identity != types.EnumCollationLegacy {
		return candidate, ok
	}
	if isEnumPlanType(&expr.Typ) {
		return candidate, true
	}
	if raw, exists := storedMySQLSpecialTypeExpr(expr); exists && isEnumPlanType(&raw.Typ) {
		return candidate, true
	}
	if bindCtx != nil && isEnumPlanType(bindCtx.mysqlSpecialNumericTypeForExpr(expr)) {
		return candidate, true
	}
	if expr.GetLit() != nil {
		candidate.identity = connection
		return candidate, true
	}
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		name := strings.ToLower(fn.Func.ObjName)
		if name == "cast" || name == "convert" {
			candidate.identity = connection
			return candidate, true
		}
		merged, found := inheritedStringCollation(name, fn.Args, func(arg *Expr) (stringCollation, bool) {
			return expressionStringCollationForComparison(arg, bindCtx, connection)
		})
		if found {
			return merged, true
		}
		if stringResultUsesConnectionCollation(name) {
			candidate.identity = connection
		}
	}
	return candidate, true
}

func needsConnectionCollation(expr *Expr, rank uint32) bool {
	if expr == nil {
		return false
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if needsConnectionCollation(item, rank) {
				return true
			}
		}
		return false
	}
	candidate, ok := expressionStringCollation(expr)
	if !ok || candidate.identity != types.EnumCollationLegacy || candidate.rank > rank || isEnumPlanType(&expr.Typ) {
		return false
	}
	if raw, exists := storedMySQLSpecialTypeExpr(expr); exists && isEnumPlanType(&raw.Typ) {
		return false
	}
	if expr.GetLit() != nil {
		return true
	}
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		name := strings.ToLower(fn.Func.ObjName)
		if name == "cast" || name == "convert" || stringResultUsesConnectionCollation(name) {
			return true
		}
		for _, index := range stringResultValueIndexes(name, len(fn.Args)) {
			if needsConnectionCollation(fn.Args[index], rank) {
				return true
			}
		}
	}
	return false
}

func enumComparisonCollation(args []*Expr, bindCtx *BindContext) (stringCollation, bool) {
	return resolveComparisonCollation(args, bindCtx, false)
}

func resolveComparisonCollation(args []*Expr, bindCtx *BindContext, allowImplicit bool) (stringCollation, bool) {
	selected, found := stringComparisonCollation(args, bindCtx)
	// An unmarked CAST, column or variable is not a connection literal.
	// Preserve its released comparison and plan-cache dependencies.
	if !found && allowImplicit {
		for _, arg := range args {
			if list := arg.GetList(); list != nil {
				for _, item := range list.List {
					if !enumPlainTextLiteral(item) && !item.GetLit().GetIsnull() {
						return selected, false
					}
				}
			} else if !enumPlainTextLiteral(arg) && !arg.GetLit().GetIsnull() {
				return selected, false
			}
		}
	}
	if (!found && !allowImplicit) || selected.identity != types.EnumCollationLegacy || bindCtx == nil || bindCtx.binder == nil {
		return selected, found
	}
	resolver, ok := bindCtx.binder.(interface{ connectionStringCollation() uint8 })
	if !ok {
		return selected, found
	}
	for _, arg := range args {
		if needsConnectionCollation(arg, selected.rank) {
			return stringComparisonCollationWithConnection(args, bindCtx, uint32(resolver.connectionStringCollation()))
		}
	}
	return selected, found
}

// A binary value whose weaker derivation loses to a text collation must be
// converted as text. The cast validates its bytes and preserves NULL/selection
// semantics; simply clearing a binary flag would accept malformed UTF-8.
func coerceWeakerBinaryStrings(ctx context.Context, args []*Expr, selected stringCollation) ([]*Expr, error) {
	if selected.identity != types.EnumCollationGeneralCI && selected.identity != types.EnumCollationUTF8Bin && selected.identity != unicodeCILiteralCollation {
		return args, nil
	}
	var convert func(*Expr) (*Expr, error)
	convert = func(expr *Expr) (*Expr, error) {
		if list := expr.GetList(); list != nil {
			copy := *expr
			items := make([]*Expr, len(list.List))
			for i, item := range list.List {
				var err error
				items[i], err = convert(item)
				if err != nil {
					return nil, err
				}
			}
			copy.Expr = &plan.Expr_List{List: &plan.ExprList{List: items}}
			return &copy, nil
		}
		candidate, ok := expressionStringCollation(expr)
		if !ok || candidate.identity != uint32(types.CharsetBinary) || candidate.rank <= selected.rank {
			return expr, nil
		}
		target := Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
		(stringCollation{identity: selected.identity, rank: candidate.rank}).apply(&target)
		return appendCastBeforeExpr(ctx, expr, target)
	}
	result := make([]*Expr, len(args))
	for i, expr := range args {
		var err error
		result[i], err = convert(expr)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func enumTextOperand(expr *Expr) bool {
	if expr == nil {
		return false
	}
	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if !enumTextOperand(item) {
				return false
			}
		}
		return true
	}
	return types.T(expr.Typ.Id).IsMySQLString() || (types.T(expr.Typ.Id) == types.T_any && isNullLiteralExpr(expr))
}

// The text charset is plan field 8 on main. Mark only the LIKE subject, so
// existing LIKE execution can select the resolved text or byte semantics.
func enumLikeWithCharset(ctx context.Context, args []*Expr, charset uint32) ([]*Expr, error) {
	var value *Expr
	if isEnumOrSetDisplayValueExpr(args[0]) || enumRuntimeParameter(args[0]) {
		value = DeepCopyExpr(args[0])
		value.Typ.Id = int32(types.T_varchar)
		value.Typ.EnumEncoding = charset
	} else {
		target := plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen, EnumEncoding: charset}
		var err error
		value, err = appendCastBeforeExpr(ctx, args[0], target)
		if err != nil {
			return nil, err
		}
	}
	result := append([]*Expr(nil), args...)
	result[0] = value
	for i := 1; i < len(args); i++ {
		if !enumRuntimeParameter(args[i]) {
			continue
		}
		// Runtime inputs are carried as text. A cast would discard their
		// binary domain and turn a statement-constant escape into a vector.
		result[i] = DeepCopyExpr(args[i])
		result[i].Typ.Id = int32(types.T_varchar)
	}
	return result, nil
}

// Literal equality can use the physical ordinal only when the selected
// collation maps the literal to exactly one stored value (including zero).
func enumLiteralEquality(args []*Expr, identity uint32, builder *QueryBuilder) ([]*Expr, bool, error) {
	for column := range 2 {
		raw, ok := storedMySQLSpecialTypeExprForBuilder(args[column], builder)
		if !ok || !isEnumPlanType(&raw.Typ) || (raw.GetCol() == nil && raw.GetCorr() == nil) {
			continue
		}
		lit := args[1-column].GetLit()
		if lit == nil || lit.Isnull || lit.Src != nil {
			continue
		}
		text, ok := lit.Value.(*plan.Literal_Sval)
		if !ok {
			continue
		}
		members, err := types.DecodeEnumMembers(raw.Typ.Enumvalues, raw.Typ.EnumEncoding)
		if err != nil {
			return nil, false, err
		}
		equal := func(a, b string) bool {
			a, b = strings.TrimRight(a, " "), strings.TrimRight(b, " ")
			return a == b || (identity == types.EnumCollationGeneralCI && collation.EqualGeneralCI(a, b))
		}
		matches := 0
		var ordinal uint32
		if equal("", text.Sval) {
			matches++
		}
		for i, member := range members {
			if equal(member, text.Sval) {
				matches++
				ordinal = uint32(i + 1)
			}
		}
		if matches != 1 {
			continue
		}
		result := append([]*Expr(nil), args...)
		result[column], result[1-column] = raw, enumOrdinalLiteral(raw.Typ, ordinal)
		return result, true, nil
	}
	return nil, false, nil
}

func enumOrdinalLiteral(typ Type, ordinal uint32) *Expr {
	typ.NotNullable = true
	return &Expr{Typ: typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_EnumVal{EnumVal: ordinal}}}}
}

// Resolve the whole list before wrapping the operands in collation functions.
// Index only the requested labels and scan the ENUM domain once.
func enumLiteralList(args []*Expr, identity uint32, builder *QueryBuilder) ([]*Expr, error) {
	list := args[1].GetList()
	if list == nil || len(list.List) == 0 {
		return nil, nil
	}
	raw := enumDisplayColumnForBuilder(args[0], builder)
	if raw == nil {
		return nil, nil
	}
	wanted := make(map[string]bool, len(list.List))
	for _, item := range list.List {
		if !enumPlainTextLiteral(item) {
			return nil, nil
		}
		key, err := types.EnumMemberKey(identity, strings.TrimRight(item.GetLit().GetSval(), " "))
		if err != nil {
			return nil, err
		}
		wanted[key] = true
	}
	members, err := types.DecodeEnumMembers(raw.Typ.Enumvalues, raw.Typ.EnumEncoding)
	if err != nil {
		return nil, err
	}
	items := make([]*Expr, 0, len(wanted))
	var buf []byte
	// Ordinal zero displays as the empty label. Include every matching
	// ordinal, even when distinct labels compare equal under COLLATE.
	for ordinal := 0; ordinal <= len(members); ordinal++ {
		var label string
		if ordinal != 0 {
			label = strings.TrimRight(members[ordinal-1], " ")
		}
		var match bool
		if identity == types.EnumCollationGeneralCI {
			buf = collation.AppendGeneralCIKey(buf[:0], label)
			match = wanted[string(buf)]
		} else {
			match = wanted[label]
		}
		if match {
			items = append(items, enumOrdinalLiteral(raw.Typ, uint32(ordinal)))
		}
	}
	if len(items) == 0 {
		return nil, nil
	}
	right := *args[1]
	right.Expr = &plan.Expr_List{List: &plan.ExprList{List: items}}
	return []*Expr{DeepCopyExpr(raw), &right}, nil
}

func enumRuntimeParameter(expr *Expr) bool {
	return expr != nil && (expr.GetP() != nil || expr.GetV() != nil)
}

func enumPlainTextLiteral(expr *Expr) bool {
	if expr == nil {
		return false
	}
	lit := expr.GetLit()
	if lit == nil || lit.Isnull || lit.IsBin || lit.Src != nil {
		return false
	}
	if _, ok := lit.Value.(*plan.Literal_Sval); !ok {
		return false
	}
	coll, ok := expressionStringCollation(expr)
	return !ok || coll.identity != uint32(types.CharsetBinary)
}

func enumComparisonOrdinal(expr *Expr, bindCtx *BindContext, builder *QueryBuilder) (*Expr, bool, error) {
	if isEnumPlanType(&expr.Typ) {
		return expr, true, nil
	}
	if raw, ok := storedMySQLSpecialTypeExprForBuilder(expr, builder); ok && isEnumPlanType(&raw.Typ) {
		return raw, true, nil
	}
	if bindCtx == nil || builder == nil || expr.GetCol() == nil ||
		!isEnumPlanType(bindCtx.mysqlSpecialNumericTypeForExpr(expr)) {
		return nil, false, nil
	}
	return builder.projectedMemberValue(expr, bindCtx.mysqlSpecialNumericTypeForExpr(expr))
}

// Keep the logical domain until the parameter selects storage or display.
func memberComparisonValue(ctx context.Context, expr *Expr, bindCtx *BindContext, builder *QueryBuilder) (*Expr, bool, error) {
	if isEnumOrSetPlanType(&expr.Typ) {
		return expr, true, nil
	}
	if isSetDisplayValueExpr(expr) {
		return expr.GetF().Args[1], true, nil
	}
	if domain := bindCtx.mysqlSpecialNumericTypeForExpr(expr); isSetPlanType(domain) {
		if builder != nil && expr.GetCol() != nil {
			if raw, ok, err := builder.projectedMemberValue(expr, domain); ok || err != nil {
				return raw, ok, err
			}
		}
		// A GROUP BY can expose only the display value. Recover the bitmap
		// only when the column definition proves the conversion lossless.
		if mysqlSpecialOrderTypeReversible(domain) {
			raw, err := makeMySQLSpecialOrderKey(ctx, expr, domain)
			return raw, err == nil, err
		}
		return nil, false, nil
	}
	return enumComparisonOrdinal(expr, bindCtx, builder)
}

// A parameter retains its runtime kind; a text literal has a fixed text kind.
func rewriteEnumValueComparison(ctx context.Context, name string, args []*Expr, bindCtx *BindContext, builder *QueryBuilder, binary, allowLiteral bool) ([]*Expr, bool, error) {
	if len(args) != 2 {
		return nil, false, nil
	}
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=":
	default:
		return nil, false, nil
	}
	for column := range 2 {
		if args[column] == nil {
			continue
		}
		isParameter := enumRuntimeParameter(args[1-column])
		if !isParameter && (!allowLiteral || !isEnumPlanType(&args[column].Typ) || !enumPlainTextLiteral(args[1-column])) {
			continue
		}
		raw, ok, err := memberComparisonValue(ctx, args[column], bindCtx, builder)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			continue
		}
		identity, found := enumComparisonIdentity(args, bindCtx)
		if (!found && !isSetPlanType(&raw.Typ)) || (!isParameter && (binary || identity != types.EnumCollationGeneralCI)) {
			continue
		}
		collationID := int64(identity)
		if binary {
			collationID = -1
		}
		value := DeepCopyExpr(args[1-column])
		// A cast would discard a parameter's runtime numeric and binary kind.
		value.Typ.Id = int32(types.T_varchar)
		boundKind := int64(-1)
		var warningID int64
		if variable := value.GetV(); variable != nil && variable.ValueKindBound {
			boundKind = int64(variable.ValueKind)
			if builder != nil && builder.isPrepareStatement && !vector.PrepareParamKind(boundKind).IsString() {
				builder.qry.WarningExpressionCount++
				warningID = int64(builder.qry.WarningExpressionCount)
			}
		}
		// Decoding the stored value uses the column's domain. The comparison
		// itself can have a different collation (for example, explicit COLLATE).
		var definition *Expr
		var tag uint32
		if isSetPlanType(&raw.Typ) {
			definition, tag = mysqlSpecialDomainConst(raw.Typ.Enumvalues), raw.Typ.EnumCollation
			raw = setStorageBitmap(raw)
		} else {
			definition, tag = builder.enumDomainLiteral(&raw.Typ), raw.Typ.EnumEncoding
		}
		cmp, err := BindFuncExprImplByPlanExpr(ctx, "_enum_param_compare", []*Expr{
			raw, value, definition,
			makePlan2Int64ConstExprWithType(int64(tag)),
			makePlan2Int64ConstExprWithType(collationID),
			makePlan2BoolConstExprWithType(name == "<=>"),
			makePlan2Int64ConstExprWithType(boundKind),
			makePlan2Int64ConstExprWithType(warningID),
		})
		if err != nil {
			return nil, false, err
		}
		zero := makePlan2Int64ConstExprWithType(0)
		if column == 0 {
			return []*Expr{cmp, zero}, true, nil
		}
		return []*Expr{zero, cmp}, true, nil
	}
	return nil, false, nil
}

func explicitCollationName(id uint32) string {
	if id == unicodeCILiteralCollation {
		return "utf8mb4_unicode_ci"
	}
	return types.EnumCollationName(id)
}

func hasExplicitCollation(expr *Expr) bool {
	return expr != nil && expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 0
}

// An explicit derivation cannot lose a tie to another explicit collation.
// Check before rewriting either operand into an ordinal or a weight string.
func checkExplicitCollations(ctx context.Context, name string, args []*Expr, bindCtx *BindContext) error {
	var first uint32
	var visit func(*Expr) error
	visit = func(arg *Expr) error {
		if list := arg.GetList(); list != nil {
			for _, item := range list.List {
				if err := visit(item); err != nil {
					return err
				}
			}
		} else if hasExplicitCollation(arg) {
			id := arg.Typ.EnumEncoding
			if bindCtx.unicodeCIResult(arg) {
				id = unicodeCILiteralCollation
			}
			if first != 0 && first != id {
				return moerr.NewIllegalMixOfCollations(ctx, explicitCollationName(first), "EXPLICIT",
					explicitCollationName(id), "EXPLICIT", name)
			}
			first = id
		}
		return nil
	}
	for _, arg := range args {
		if err := visit(arg); err != nil {
			return err
		}
	}
	return nil
}

// Both BETWEEN and its negation must resolve a single collation across
// all three operands. The column can supply it without an explicit COLLATE.
func hasRangeCollation(args []*Expr) bool {
	collated := false
	for _, arg := range args {
		if !enumTextOperand(arg) || arg.GetList() != nil {
			return false
		}
		if hasExplicitCollation(arg) {
			collated = true
		}
		switch arg.Typ.EnumEncoding {
		case types.EnumCollationGeneralCI, types.EnumCollationUTF8Bin, unicodeCILiteralCollation:
			collated = true
		}
	}
	return collated
}

func useCollatedRange(args []*Expr, bindCtx *BindContext) bool {
	if hasRangeCollation(args) {
		return true
	}
	for _, arg := range args {
		if !enumTextOperand(arg) || arg.GetList() != nil {
			return false
		}
	}
	_, found := resolveComparisonCollation(args, bindCtx, true)
	return found
}

func rewriteCollatedRange(ctx context.Context, args []*Expr, bindCtx *BindContext) (string, []*Expr, error) {
	const name = "between"
	if len(args) != 3 || !useCollatedRange(args, bindCtx) {
		return "between", args, nil
	}
	if err := checkExplicitCollations(ctx, name, args, bindCtx); err != nil {
		return "", nil, err
	}
	selected, found := resolveComparisonCollation(args, bindCtx, true)
	if found {
		// Equality keys discard trailing spaces, so they cannot order a
		// longer value whose next character sorts below a space.
		switch selected.identity {
		case types.EnumCollationGeneralCI, types.EnumCollationUTF8Bin, unicodeCILiteralCollation:
			operands, err := coerceWeakerBinaryStrings(ctx, args, selected)
			if selected.identity == types.EnumCollationGeneralCI {
				return "_enum_general_ci_compare", operands, err
			}
			if selected.identity == unicodeCILiteralCollation {
				return "_unicode_ci_key", operands, err
			}
			return "_collation_utf8_bin_compare", operands, err
		}
	}
	operands, err := rewriteCollatedOperands(ctx, name, args, bindCtx, nil)
	return name, operands, err
}

func isRegexpMatchTypeValueFunc(name string, argc int) bool {
	return (name == "regexp_substr" && argc == 5) ||
		((name == "regexp_instr" || name == "regexp_replace") && argc == 6)
}

func rewriteEnumTextComparison(ctx context.Context, name string, args []*Expr, bindCtx *BindContext, builder *QueryBuilder) ([]*Expr, error) {
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=", "in", "not_in", "like", "reg_match", "not_reg_match", "regexp_like":
		// ESCAPE and REGEXP_LIKE flags are not comparison operands.
		if len(args) >= 2 {
			if err := checkExplicitCollations(ctx, name, args[:2], bindCtx); err != nil {
				return nil, err
			}
		}
	default:
		if isRegexpMatchTypeValueFunc(name, len(args)) {
			if err := checkExplicitCollations(ctx, name, args[:2], bindCtx); err != nil {
				return nil, err
			}
		}
	}
	if result, ok, err := rewriteEnumValueComparison(ctx, name, args, bindCtx, builder, false, true); ok || err != nil {
		return result, err
	}
	if len(args) == 2 {
		switch name {
		case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=", "in", "not_in", "like":
			for i, arg := range args {
				other := args[1-i]
				if arg == nil || !isEnumPlanType(&arg.Typ) || !enumTextOperand(other) || enumRuntimeParameter(other) {
					continue
				}
				display, err := makeEnumOrSetDisplayValue(ctx, arg)
				if err != nil {
					return nil, err
				}
				args = append([]*Expr(nil), args...)
				args[i] = display
			}
		}
	}
	if (name == "in" || name == "not_in") && len(args) == 2 {
		if list := args[1].GetList(); list != nil {
			if _, found := enumComparisonIdentity(args, bindCtx); found {
				for _, item := range list.List {
					if enumRuntimeParameter(item) {
						// Keep the operands intact; the IN binder expands runtime
						// parameters into individually typed comparisons.
						if _, direct := storedMySQLSpecialTypeExpr(args[0]); !direct && !isEnumPlanType(&args[0].Typ) {
							raw, ok, err := memberComparisonValue(ctx, args[0], bindCtx, builder)
							if err != nil {
								return nil, err
							}
							if ok {
								wrapped, err := makeEnumOrSetDisplayValue(ctx, raw)
								if err != nil {
									return nil, err
								}
								args = append([]*Expr(nil), args...)
								args[0] = wrapped
							}
						}
						return args, nil
					}
				}
			}
		}
	}
	if (name == "reg_match" || name == "not_reg_match" || name == "regexp_like") &&
		(len(args) == 2 || (name == "regexp_like" && len(args) == 3)) &&
		enumTextOperand(args[0]) && enumTextOperand(args[1]) {
		// Match flags are not a collation input. Keep historical defaults when
		// neither string explicitly selects a collation.
		operands := args[:2]
		if hasExplicitCollation(operands[0]) || hasExplicitCollation(operands[1]) {
			selected, found := enumComparisonCollation(operands, bindCtx)
			if found && selected.identity != types.EnumCollationLegacy {
				converted, err := coerceWeakerBinaryStrings(ctx, operands, selected)
				if err != nil {
					return nil, err
				}
				// REGEXP needs case sensitivity only; LIKE also needs the UCA identity.
				if selected.identity == unicodeCILiteralCollation {
					selected.identity = types.EnumCollationGeneralCI
				}
				converted, err = enumLikeWithCharset(ctx, converted, selected.identity)
				if err != nil {
					return nil, err
				}
				return append(converted, args[2:]...), nil
			}
		}
		return args, nil
	}
	if isRegexpMatchTypeValueFunc(name, len(args)) && enumTextOperand(args[0]) && enumTextOperand(args[1]) {
		return rewriteRegexpMatchTypeOperands(ctx, args, bindCtx)
	}
	if name == "like" && (len(args) == 2 || len(args) == 3) && enumTextOperand(args[0]) && enumTextOperand(args[1]) {
		// COLLATE on the escape character must not choose the comparison
		// collation. Keep the existing byte semantics of ESCAPE BINARY.
		operands := args
		if len(args) == 3 && hasExplicitCollation(args[2]) {
			operands = args[:2]
		}
		selected, found := enumComparisonCollation(operands, bindCtx)
		if found && selected.identity != types.EnumCollationLegacy {
			converted, err := coerceWeakerBinaryStrings(ctx, args, selected)
			if err != nil {
				return nil, err
			}
			return enumLikeWithCharset(ctx, converted, selected.identity)
		}
		return args, nil
	}
	if len(args) != 2 {
		return args, nil
	}
	switch name {
	case "=", "<=>", "!=", "<>", "<", "<=", ">", ">=", "in", "not_in":
	default:
		return args, nil
	}
	if !enumTextOperand(args[0]) || !enumTextOperand(args[1]) {
		return args, nil
	}
	return rewriteCollatedOperands(ctx, name, args, bindCtx, builder)
}

func regexpOperandWithCollation(ctx context.Context, args []*Expr, resolved stringCollation) ([]*Expr, error) {
	converted, err := enumLikeWithCharset(ctx, args, resolved.identity)
	if err != nil {
		return nil, err
	}
	resolved.apply(&converted[0].Typ)
	if fn := converted[0].GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "cast" && len(fn.Args) == 2 {
		resolved.apply(&fn.Args[1].Typ)
	}
	return converted, nil
}

func rewriteRegexpMatchTypeOperands(ctx context.Context, args []*Expr, bindCtx *BindContext) ([]*Expr, error) {
	operands := args[:2]
	if hasExplicitCollation(operands[0]) || hasExplicitCollation(operands[1]) {
		selected, found := enumComparisonCollation(operands, bindCtx)
		if found && selected.identity != types.EnumCollationLegacy {
			converted, err := coerceWeakerBinaryStrings(ctx, operands, selected)
			if err != nil {
				return nil, err
			}
			// REGEXP needs case sensitivity only; LIKE also needs the UCA identity.
			if selected.identity == unicodeCILiteralCollation {
				selected.identity = types.EnumCollationGeneralCI
			}
			converted, err = regexpOperandWithCollation(ctx, converted, selected)
			if err != nil {
				return nil, err
			}
			return append(converted, args[2:]...), nil
		}
		return args, nil
	}

	left, _ := expressionStringCollation(operands[0])
	right, _ := expressionStringCollation(operands[1])
	var resolved stringCollation
	switch {
	case left.identity == types.EnumCollationGeneralCI && right.identity == uint32(types.CharsetBinary):
		resolved = stringCollation{identity: uint32(types.CharsetBinary), rank: min(left.rank, right.rank)}
	case left.identity == types.EnumCollationGeneralCI &&
		(right.identity == types.EnumCollationUTF8Bin || hasExplicitUTF8MB4Bin(&operands[1].Typ)):
		resolved = stringCollation{identity: types.EnumCollationUTF8Bin, rank: min(left.rank, right.rank)}
	case !isNullLiteralExpr(operands[0]) && left.identity == types.EnumCollationLegacy &&
		!hasExplicitUTF8MB4Bin(&operands[0].Typ) && left.rank > right.rank &&
		right.identity == types.EnumCollationGeneralCI:
		resolved = stringCollation{identity: types.EnumCollationGeneralCI, rank: right.rank}
	default:
		return args, nil
	}
	converted, err := regexpOperandWithCollation(ctx, operands, resolved)
	if err != nil {
		return nil, err
	}
	return append(converted, args[2:]...), nil
}

func rewriteCollatedOperands(ctx context.Context, name string, args []*Expr, bindCtx *BindContext, builder *QueryBuilder) ([]*Expr, error) {
	// Plain text literals inherit the connection collation even if neither
	// side has stored metadata. Keep pattern matching on its own path.
	selected, found := resolveComparisonCollation(args, bindCtx, true)
	if !found || selected.identity == types.EnumCollationLegacy {
		return args, nil
	}
	var err error
	args, err = coerceWeakerBinaryStrings(ctx, args, selected)
	if err != nil {
		return nil, err
	}
	identity := selected.identity
	if identity != unicodeCILiteralCollation && identity != uint32(types.CharsetBinary) && (name == "=" || name == "<=>" || name == "!=" || name == "<>") {
		if result, ok, err := enumLiteralEquality(args, identity, builder); ok || err != nil {
			return result, err
		}
	}
	if identity != types.EnumCollationGeneralCI && identity != types.EnumCollationUTF8Bin && identity != unicodeCILiteralCollation {
		return args, nil
	}
	if (name == "in" || name == "not_in") && identity != unicodeCILiteralCollation {
		if result, err := enumLiteralList(args, identity, builder); result != nil || err != nil {
			return result, err
		}
	}
	keyName, compareName := "_enum_general_ci_key", "_enum_general_ci_compare"
	if identity == types.EnumCollationUTF8Bin {
		keyName, compareName = "_collation_utf8_bin_key", "_collation_utf8_bin_compare"
	}
	if identity == unicodeCILiteralCollation {
		keyName, compareName = "_unicode_ci_key", "_unicode_ci_key"
	}
	if name == "<" || name == "<=" || name == ">" || name == ">=" {
		cmp, err := BindFuncExprImplByPlanExpr(ctx, compareName, args)
		if err != nil {
			return nil, err
		}
		return []*Expr{cmp, makePlan2Int64ConstExprWithType(0)}, nil
	}
	var key func(*Expr) (*Expr, error)
	key = func(expr *Expr) (*Expr, error) {
		if list := expr.GetList(); list != nil {
			copy := *expr
			items := make([]*Expr, len(list.List))
			for i, item := range list.List {
				var err error
				items[i], err = key(item)
				if err != nil {
					return nil, err
				}
			}
			copy.Expr = &plan.Expr_List{List: &plan.ExprList{List: items}}
			return &copy, nil
		}
		return BindFuncExprImplByPlanExpr(ctx, keyName, []*Expr{expr})
	}
	result := make([]*Expr, len(args))
	for i, arg := range args {
		var err error
		result[i], err = key(arg)
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}
