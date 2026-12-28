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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// bindEnumVariableTypes resolves the comparison collation for session values
// consumed with an ENUM value or its collated text result.
func (b *baseBinder) bindEnumVariableTypes(args []*Expr) error {
	if b.builder == nil || b.builder.compCtx == nil {
		return nil
	}
	resolver, ok := b.builder.compCtx.(userVariableTypeResolver)
	if !ok {
		return nil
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
		} else if arg.GetV() == nil && arg.GetLit() == nil &&
			isCollatedTextIdentity(arg.Typ.EnumEncoding) {
			relevant = true
		}
		if relevant {
			break
		}
	}
	if !relevant {
		return nil
	}

	var bind func(*Expr) (bool, error)
	bind = func(expr *Expr) (bool, error) {
		if expr == nil {
			return false, nil
		}
		if _, done := b.builder.boundEnumVarExprs[expr]; done {
			return false, nil
		}
		markBound := func() {
			if b.builder.boundEnumVarExprs == nil {
				b.builder.boundEnumVarExprs = make(map[*Expr]struct{})
			}
			b.builder.boundEnumVarExprs[expr] = struct{}{}
		}
		if variable := b.builder.sourceUserVariable(expr); variable != nil {
			kind, identity, tracked, err := resolver.ResolveUserVariableType(variable.Name)
			if !tracked {
				b.builder.hasUntrackedSessionDependency = true
			}
			if err != nil {
				return false, nil // An undefined variable still fails at execution.
			}
			if variable.ValueKindBound {
				kind = vector.PrepareParamKind(variable.ValueKind)
			} else if direct := expr.GetV(); direct != nil {
				direct.ValueKind, direct.ValueKindBound = uint32(kind), true
			}
			markBound()
			if expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 0 {
				return false, nil
			}
			domain := userVariableStringCollation(identity)
			if !kind.IsString() {
				domain = stringCollation{identity: uint32(b.connectionStringCollation()), rank: 5}
			}
			prevEnc, prevRank, prevSet := expr.Typ.EnumEncoding, expr.Typ.CollationCoercibility, expr.Typ.CollationCoercibilitySet
			domain.apply(&expr.Typ)
			return expr.Typ.EnumEncoding != prevEnc ||
				expr.Typ.CollationCoercibility != prevRank ||
				expr.Typ.CollationCoercibilitySet != prevSet, nil
		}
		changed := false
		if list := expr.GetList(); list != nil {
			for _, item := range list.List {
				itemChanged, err := bind(item)
				if err != nil {
					return false, err
				}
				changed = itemChanged || changed
			}
		}
		if fn := expr.GetF(); fn != nil {
			fnName := ""
			var valueIndexes []int
			if fn.Func != nil {
				fnName = strings.ToLower(fn.Func.ObjName)
				valueIndexes = stringResultValueIndexes(fnName, len(fn.Args))
			}
			matcherSubjectProtected := fn.Func != nil && len(fn.Args) >= 2 &&
				(isRegexpMatchTypeValueFunc(fnName, len(fn.Args)) ||
					fnName == "like" || fnName == "_unicode_ci_like" || fnName == "_uca0900_ai_ci_like" ||
					fnName == "reg_match" || fnName == "not_reg_match" || fnName == "regexp_like") &&
				(isCollatedTextIdentity(fn.Args[0].Typ.EnumEncoding) || fn.Args[0].Typ.EnumEncoding == uint32(types.CharsetBinary))
			valueChanged := false
			skippedProtected := false
			var changedValueArgs []*Expr
			for i, arg := range fn.Args {
				if i == 0 && matcherSubjectProtected && b.builder.sourceUserVariable(arg) != nil {
					// Preserve the runtime matching charset already stamped onto
					// the subject variable by enumLikeWithCharset/regexpOperandWithCollation.
					skippedProtected = true
					continue
				}
				argChanged, err := bind(arg)
				if err != nil {
					return false, err
				}
				if argChanged {
					changed = true
					if slices.Contains(valueIndexes, i) {
						valueChanged = true
						changedValueArgs = append(changedValueArgs, arg)
					}
				}
			}
			if !skippedProtected {
				markBound()
			}
			if hasExplicitCollation(expr) {
				return false, nil
			}
			if valueChanged && fn.Func != nil && types.T(expr.Typ.Id).IsMySQLString() && len(valueIndexes) != 0 {
				isLogicalUCA := expr.Typ.CollationCoercibilitySet &&
					(isUCAPlannerCollation(expr.Typ.EnumEncoding) || b.ctx.unicodeCIResult(expr))
				if isRegexpMatchTypeValueFunc(fnName, len(fn.Args)) && isLogicalUCA {
					// Preserve the logical UCA result domain across enclosing
					// rebinds instead of re-deriving from physically lowered
					// CharsetUTF8(3) runtime matcher arguments.
					curID := expr.Typ.EnumEncoding
					if curID == types.EnumCollationGeneralCI && b.ctx.unicodeCIResult(expr) {
						curID = unicodeCILiteralCollation
					}
					var acc stringCollationAccumulator
					acc.add(stringCollation{identity: curID, rank: expr.Typ.CollationCoercibility})
					for _, arg := range changedValueArgs {
						if cand, ok := expressionStringCollationForComparison(arg, b.ctx, 0); ok {
							acc.add(cand)
						}
					}
					b.ctx.applyTextCollation(expr, acc.result())
				} else {
					domain, ok, err := b.ctx.stringResultCollation(b.GetContext(), fnName, fn.Args, types.T(expr.Typ.Id))
					if err != nil {
						return false, err
					}
					if ok {
						b.ctx.applyTextCollation(expr, domain)
					} else {
						expr.Typ.EnumEncoding = 0
						expr.Typ.CollationCoercibility = 0
						expr.Typ.CollationCoercibilitySet = false
					}
				}
			}
			if fn.Func != nil && types.T(expr.Typ.Id).IsMySQLString() {
				changed = valueChanged
			}
		} else {
			markBound()
		}
		return changed, nil
	}
	for _, arg := range args {
		if _, err := bind(arg); err != nil {
			return err
		}
	}
	return nil
}

// Only a pass-through column or scalar query still reads the variable's
// value. A cast, aggregate, or set operation supplies its own domain.
func (builder *QueryBuilder) sourceUserVariable(expr *Expr) *plan.VarRef {
	var seen map[*Expr]bool
	for expr != nil {
		if seen[expr] {
			break
		}
		if variable := expr.GetV(); variable != nil && !variable.System {
			return variable
		}
		if builder == nil || builder.qry == nil {
			break
		}
		if seen == nil {
			seen = make(map[*Expr]bool)
		}
		seen[expr] = true
		if sub := expr.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_SCALAR && sub.RowSize == 1 {
			if sub.NodeId < 0 || int(sub.NodeId) >= len(builder.ctxByNode) {
				break
			}
			ctx := builder.ctxByNode[sub.NodeId]
			if ctx == nil || len(ctx.projects) != 1 {
				break
			}
			expr = ctx.projects[0]
			continue
		}
		if col := expr.GetCol(); col != nil {
			if id, ok := builder.tag2NodeID[col.RelPos]; ok && id >= 0 && int(id) < len(builder.qry.Nodes) {
				node := builder.qry.Nodes[id]
				if node != nil && node.NodeType == plan.Node_PROJECT && len(node.BindingTags) == 1 &&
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

// Planner-only UCA collation markers: 224 for utf8mb4_unicode_ci (UCA 4.0.0
// PAD SPACE), 255 for utf8mb4_0900_ai_ci (UCA 9.0.0 NO PAD), and 278 for
// utf8mb4_0900_as_cs (UCA 9.0.0 NO PAD, AS CS). They stay strictly inside
// planner binding/optimization and are normalized back to released 4.2
// storage/wire charsets (<= types.CharsetUTF8) before leaving the planner.
const (
	unicodeCILiteralCollation uint32 = 224
	uca0900AICollation        uint32 = 255
	uca0900ASCSCollation      uint32 = 278
)

func isUCAPlannerCollation(id uint32) bool {
	return id == unicodeCILiteralCollation || id == uca0900AICollation || id == uca0900ASCSCollation
}

func persistedTextCollation(id uint32) uint32 {
	switch id {
	case unicodeCILiteralCollation:
		return uint32(types.CharsetUTF8)
	case uca0900AICollation, uca0900ASCSCollation:
		return types.EnumCollationLegacy
	default:
		return id
	}
}

func sanitizePlannerCollationType(typ *plan.Type, clearCoercibility bool) {
	if typ == nil {
		return
	}
	oid := types.T(typ.Id)
	if oid == types.T_any {
		if typ.EnumEncoding != 0 {
			typ.EnumEncoding = 0
		}
		if clearCoercibility {
			typ.CollationCoercibility = 0
			typ.CollationCoercibilitySet = false
		}
		return
	}
	if !oid.IsMySQLString() {
		return
	}
	if persisted := persistedTextCollation(typ.EnumEncoding); persisted != typ.EnumEncoding {
		typ.EnumEncoding = persisted
	}
	if clearCoercibility {
		typ.CollationCoercibility = 0
		typ.CollationCoercibilitySet = false
	}
}

func hasPlannerOnlyCollationType(typ *plan.Type) bool {
	if typ == nil {
		return false
	}
	oid := types.T(typ.Id)
	if oid == types.T_any {
		return typ.EnumEncoding != 0
	}
	return oid.IsMySQLString() &&
		persistedTextCollation(typ.EnumEncoding) != typ.EnumEncoding
}

func sanitizeNativeVectorCollation(vec *vector.Vector) bool {
	if vec == nil || !vec.GetType().Oid.IsMySQLString() {
		return false
	}
	typ := vec.GetType()
	persisted := persistedTextCollation(uint32(typ.Charset))
	if persisted == uint32(typ.Charset) {
		return false
	}
	typ.Charset = uint8(persisted)
	return true
}

func isPlannerOnlyStringExplicitCast(expr *plan.Expr) bool {
	if expr == nil || !types.T(expr.Typ.Id).IsMySQLString() {
		return false
	}
	fn := expr.GetF()
	return fn != nil && fn.SyntaxExplicitCast && fn.Func != nil && strings.EqualFold(fn.Func.ObjName, "cast")
}

func hasPlannerOnlyCollationExprNode(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if hasPlannerOnlyCollationType(&expr.Typ) || isPlannerOnlyStringExplicitCast(expr) {
		return true
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		if e.F != nil {
			for _, arg := range e.F.Args {
				if hasPlannerOnlyCollationExprNode(arg) {
					return true
				}
			}
		}
	case *plan.Expr_List:
		if e.List != nil {
			for _, item := range e.List.List {
				if hasPlannerOnlyCollationExprNode(item) {
					return true
				}
			}
		}
	case *plan.Expr_Lit:
		return e.Lit != nil && hasPlannerOnlyCollationExprNode(e.Lit.Src)
	case *plan.Expr_Sub:
		return e.Sub != nil && hasPlannerOnlyCollationExprNode(e.Sub.Child)
	case *plan.Expr_W:
		if w := e.W; w != nil {
			if hasPlannerOnlyCollationExprNode(w.WindowFunc) {
				return true
			}
			for _, p := range w.PartitionBy {
				if hasPlannerOnlyCollationExprNode(p) {
					return true
				}
			}
			for _, o := range w.OrderBy {
				if o != nil && hasPlannerOnlyCollationExprNode(o.Expr) {
					return true
				}
			}
			if f := w.Frame; f != nil {
				if (f.Start != nil && hasPlannerOnlyCollationExprNode(f.Start.Val)) ||
					(f.End != nil && hasPlannerOnlyCollationExprNode(f.End.Val)) {
					return true
				}
			}
		}
	case *plan.Expr_Vec:
		if e.Vec != nil && len(e.Vec.Data) > 0 {
			var vec vector.Vector
			if err := vec.UnmarshalBinary(e.Vec.Data); err == nil {
				vt := vec.GetType()
				return vt.Oid.IsMySQLString() && persistedTextCollation(uint32(vt.Charset)) != uint32(vt.Charset)
			}
		}
	}
	return false
}

func hasPlannerOnlyCollationExpr(roots ...*plan.Expr) bool {
	for _, root := range roots {
		if hasPlannerOnlyCollationExprNode(root) {
			return true
		}
	}
	return false
}

func cloneSanitizeExprSliceCOW(exprs []*plan.Expr) []*plan.Expr {
	var cloned []*plan.Expr
	for i, expr := range exprs {
		if updated := sanitizePlanExprCOW(expr); updated != expr {
			if cloned == nil {
				cloned = append([]*plan.Expr(nil), exprs...)
			}
			cloned[i] = updated
		}
	}
	if cloned != nil {
		return cloned
	}
	return exprs
}

func sanitizePlanExprSliceCOW(exprs []*plan.Expr) {
	for i, expr := range exprs {
		if updated := sanitizePlanExprCOW(expr); updated != expr {
			exprs[i] = updated
		}
	}
}

// sanitizePlanExprCOW returns expr unchanged (zero allocations) when no
// planner-only UCA marker exists, and otherwise returns a path-cloned tree
// whose markers (including serialized Expr_Vec payloads) are lowered without
// mutating any borrowed original Expr nodes.
func sanitizePlanExprCOW(expr *plan.Expr) *plan.Expr {
	if !hasPlannerOnlyCollationExprNode(expr) {
		return expr
	}
	copied := *expr
	sanitizePlannerCollationType(&copied.Typ, false)
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		if e.F != nil {
			fnCopy := *e.F
			if isPlannerOnlyStringExplicitCast(expr) {
				fnCopy.SyntaxExplicitCast = false
			}
			fnCopy.Args = cloneSanitizeExprSliceCOW(e.F.Args)
			copied.Expr = &plan.Expr_F{F: &fnCopy}
		}
	case *plan.Expr_List:
		if e.List != nil {
			listCopy := *e.List
			listCopy.List = cloneSanitizeExprSliceCOW(e.List.List)
			copied.Expr = &plan.Expr_List{List: &listCopy}
		}
	case *plan.Expr_Lit:
		if e.Lit != nil && e.Lit.Src != nil {
			if updated := sanitizePlanExprCOW(e.Lit.Src); updated != e.Lit.Src {
				litCopy := *e.Lit
				litCopy.Src = updated
				copied.Expr = &plan.Expr_Lit{Lit: &litCopy}
			}
		}
	case *plan.Expr_Sub:
		if e.Sub != nil && e.Sub.Child != nil {
			if updated := sanitizePlanExprCOW(e.Sub.Child); updated != e.Sub.Child {
				subCopy := *e.Sub
				subCopy.Child = updated
				copied.Expr = &plan.Expr_Sub{Sub: &subCopy}
			}
		}
	case *plan.Expr_W:
		if w := e.W; w != nil {
			wCopy := *w
			wCopy.WindowFunc = sanitizePlanExprCOW(w.WindowFunc)
			wCopy.PartitionBy = cloneSanitizeExprSliceCOW(w.PartitionBy)
			var orders []*plan.OrderBySpec
			for i, o := range w.OrderBy {
				if o != nil {
					if updated := sanitizePlanExprCOW(o.Expr); updated != o.Expr {
						if orders == nil {
							orders = append([]*plan.OrderBySpec(nil), w.OrderBy...)
						}
						oCopy := *o
						oCopy.Expr = updated
						orders[i] = &oCopy
					}
				}
			}
			if orders != nil {
				wCopy.OrderBy = orders
			}
			if f := w.Frame; f != nil {
				fCopy := *f
				frameChanged := false
				if f.Start != nil {
					if updated := sanitizePlanExprCOW(f.Start.Val); updated != f.Start.Val {
						sCopy := *f.Start
						sCopy.Val = updated
						fCopy.Start = &sCopy
						frameChanged = true
					}
				}
				if f.End != nil {
					if updated := sanitizePlanExprCOW(f.End.Val); updated != f.End.Val {
						eCopy := *f.End
						eCopy.Val = updated
						fCopy.End = &eCopy
						frameChanged = true
					}
				}
				if frameChanged {
					wCopy.Frame = &fCopy
				}
			}
			copied.Expr = &plan.Expr_W{W: &wCopy}
		}
	case *plan.Expr_Vec:
		if e.Vec != nil && len(e.Vec.Data) > 0 {
			var vec vector.Vector
			if err := vec.UnmarshalBinary(e.Vec.Data); err == nil && sanitizeNativeVectorCollation(&vec) {
				if data, err := vec.MarshalBinary(); err == nil {
					vecCopy := *e.Vec
					vecCopy.Data = data
					copied.Expr = &plan.Expr_Vec{Vec: &vecCopy}
				}
			}
		}
	}
	return &copied
}

// SanitizePlanExprCollations lowers planner-only UCA collation markers (224/255)
// to released storage/wire charsets (<= types.CharsetUTF8) across an expression
// tree (including serialized Expr_Vec payloads) before runtime evaluation or
// serialization.
func SanitizePlanExprCollations(roots ...*plan.Expr) {
	for _, root := range roots {
		_ = visitPlanExprTree(root, func(expr *plan.Expr) error {
			sanitizePlannerCollationType(&expr.Typ, false)
			if isPlannerOnlyStringExplicitCast(expr) {
				expr.GetF().SyntaxExplicitCast = false
			}
			if ev := expr.GetVec(); ev != nil && len(ev.Data) > 0 {
				var vec vector.Vector
				if err := vec.UnmarshalBinary(ev.Data); err == nil && sanitizeNativeVectorCollation(&vec) {
					if data, err := vec.MarshalBinary(); err == nil {
						ev.Data = data
					}
				}
			}
			return nil
		})
	}
}

func sanitizePlanExprCollations(root *plan.Expr) {
	SanitizePlanExprCollations(root)
}

func colDefHasPlannerOnlyCollation(col *plan.ColDef) bool {
	if col == nil {
		return false
	}
	return hasPlannerOnlyCollationType(&col.Typ) ||
		hasPlannerOnlyCollationType(col.QueryPublicationMetadata.GetDeclaredType()) ||
		hasPlannerOnlyCollationExpr(col.Default.GetExpr(), col.OnUpdate.GetExpr(), col.GeneratedCol.GetExpr())
}

func tableDefHasPlannerOnlyCollation(td *plan.TableDef) bool {
	if td == nil {
		return false
	}
	for _, col := range td.Cols {
		if colDefHasPlannerOnlyCollation(col) {
			return true
		}
	}
	for _, chk := range td.Checks {
		if hasPlannerOnlyCollationExprNode(chk.GetCheck()) {
			return true
		}
	}
	if colDefHasPlannerOnlyCollation(td.Pkey.GetCompPkeyCol()) ||
		colDefHasPlannerOnlyCollation(td.ClusterBy.GetCompCbkeyCol()) {
		return true
	}
	for _, pdef := range td.Partition.GetPartitionDefs() {
		if hasPlannerOnlyCollationExprNode(pdef.GetDef()) {
			return true
		}
	}
	return false
}

func sanitizeColDefCollationsCOW(col *plan.ColDef) *plan.ColDef {
	if !colDefHasPlannerOnlyCollation(col) {
		return col
	}
	copied := *col
	sanitizePlannerCollationType(&copied.Typ, false)
	if def := col.Default; def != nil {
		if updated := sanitizePlanExprCOW(def.Expr); updated != def.Expr {
			defCopy := *def
			defCopy.Expr = updated
			copied.Default = &defCopy
		}
	}
	if upd := col.OnUpdate; upd != nil {
		if updated := sanitizePlanExprCOW(upd.Expr); updated != upd.Expr {
			updCopy := *upd
			updCopy.Expr = updated
			copied.OnUpdate = &updCopy
		}
	}
	if gen := col.GeneratedCol; gen != nil {
		if updated := sanitizePlanExprCOW(gen.Expr); updated != gen.Expr {
			genCopy := *gen
			genCopy.Expr = updated
			copied.GeneratedCol = &genCopy
		}
	}
	if pub := col.QueryPublicationMetadata; pub != nil && hasPlannerOnlyCollationType(pub.DeclaredType) {
		pubCopy := *pub
		dtCopy := *pub.DeclaredType
		sanitizePlannerCollationType(&dtCopy, false)
		pubCopy.DeclaredType = &dtCopy
		copied.QueryPublicationMetadata = &pubCopy
	}
	return &copied
}

// sanitizeTableDefCollationsCOW preserves immutable catalog-shared TableDef
// metadata (and full field fidelity such as OriginalName/IsDynamic) by cloning
// only dirty descendants when a planner-only UCA marker is present.
func sanitizeTableDefCollationsCOW(td *plan.TableDef) *plan.TableDef {
	if !tableDefHasPlannerOnlyCollation(td) {
		return td
	}
	copied := *td
	var cols []*plan.ColDef
	for i, col := range td.Cols {
		if updated := sanitizeColDefCollationsCOW(col); updated != col {
			if cols == nil {
				cols = append([]*plan.ColDef(nil), td.Cols...)
			}
			cols[i] = updated
		}
	}
	if cols != nil {
		copied.Cols = cols
	}
	var checks []*plan.CheckDef
	for i, chk := range td.Checks {
		if chk != nil {
			if updated := sanitizePlanExprCOW(chk.Check); updated != chk.Check {
				if checks == nil {
					checks = append([]*plan.CheckDef(nil), td.Checks...)
				}
				chkCopy := *chk
				chkCopy.Check = updated
				checks[i] = &chkCopy
			}
		}
	}
	if checks != nil {
		copied.Checks = checks
	}
	if pk := td.Pkey; pk != nil {
		if updated := sanitizeColDefCollationsCOW(pk.CompPkeyCol); updated != pk.CompPkeyCol {
			pkCopy := *pk
			pkCopy.CompPkeyCol = updated
			copied.Pkey = &pkCopy
		}
	}
	if cb := td.ClusterBy; cb != nil {
		if updated := sanitizeColDefCollationsCOW(cb.CompCbkeyCol); updated != cb.CompCbkeyCol {
			cbCopy := *cb
			cbCopy.CompCbkeyCol = updated
			copied.ClusterBy = &cbCopy
		}
	}
	if part := td.Partition; part != nil {
		var pdefs []*plan.PartitionDef
		for i, pdef := range part.PartitionDefs {
			if pdef != nil {
				if updated := sanitizePlanExprCOW(pdef.Def); updated != pdef.Def {
					if pdefs == nil {
						pdefs = append([]*plan.PartitionDef(nil), part.PartitionDefs...)
					}
					pdCopy := *pdef
					pdCopy.Def = updated
					pdefs[i] = &pdCopy
				}
			}
		}
		if pdefs != nil {
			partCopy := *part
			partCopy.PartitionDefs = pdefs
			copied.Partition = &partCopy
		}
	}
	return &copied
}

func sanitizePreInsertUkCtxCollations(uk *plan.PreInsertUkCtx) {
	if uk == nil {
		return
	}
	sanitizePlannerCollationType(&uk.PkType, false)
	sanitizePlannerCollationType(&uk.UkType, false)
	actions := uk.GetOdkuActions()
	if actions == nil {
		return
	}
	for _, list := range [][]*plan.Expr{
		actions.SourceColumns, actions.OldColumns, actions.UpdateExprs,
		actions.InsertChecks, actions.UpdateChecks,
	} {
		sanitizePlanExprSliceCOW(list)
	}
	for _, key := range actions.Constraints {
		if key == nil {
			continue
		}
		for i := range key.Types {
			sanitizePlannerCollationType(&key.Types[i], false)
		}
		key.InputKey = sanitizePlanExprCOW(key.InputKey)
		key.PriorTarget = sanitizePlanExprCOW(key.PriorTarget)
		key.CurrentKey = sanitizePlanExprCOW(key.CurrentKey)
	}
	for _, fk := range actions.ForeignKeyChecks {
		if fk != nil {
			fk.Eligibility = sanitizePlanExprCOW(fk.Eligibility)
		}
	}
	actions.SourceOrdinal = sanitizePlanExprCOW(actions.SourceOrdinal)
	if pd := actions.GetPriorData(); pd != nil {
		pd.TableDef = sanitizeTableDefCollationsCOW(pd.TableDef)
	}
}

func sanitizeRuntimeFilterSpecs(specs []*plan.RuntimeFilterSpec) {
	for _, rf := range specs {
		if rf == nil {
			continue
		}
		rf.Expr = sanitizePlanExprCOW(rf.Expr)
		rf.BuildExpr = sanitizePlanExprCOW(rf.BuildExpr)
		sanitizePlannerCollationType(rf.ProbeType, false)
		for i := range rf.KeyComponentProbeTypes {
			sanitizePlannerCollationType(&rf.KeyComponentProbeTypes[i], false)
		}
	}
}

func sanitizeQueryPlanCollations(qry *plan.Query) {
	if qry == nil {
		return
	}
	sanitizePlanExprSliceCOW(qry.Params)
	for _, bg := range qry.BackgroundQueries {
		sanitizeQueryPlanCollations(bg)
	}
	for _, rc := range qry.QueryPublicationResultColumns {
		sanitizePlannerCollationType(rc.GetMetadata().GetDeclaredType(), false)
	}
	for _, node := range qry.Nodes {
		if node == nil {
			continue
		}
		node.TableDef = sanitizeTableDefCollationsCOW(node.TableDef)
		if node.InsertCtx != nil {
			node.InsertCtx.TableDef = sanitizeTableDefCollationsCOW(node.InsertCtx.TableDef)
		}
		if node.PreInsertCtx != nil {
			node.PreInsertCtx.TableDef = sanitizeTableDefCollationsCOW(node.PreInsertCtx.TableDef)
			node.PreInsertCtx.CompPkeyExpr = sanitizePlanExprCOW(node.PreInsertCtx.CompPkeyExpr)
			node.PreInsertCtx.ClusterByExpr = sanitizePlanExprCOW(node.PreInsertCtx.ClusterByExpr)
		}
		if node.DeleteCtx != nil {
			node.DeleteCtx.TableDef = sanitizeTableDefCollationsCOW(node.DeleteCtx.TableDef)
		}
		for _, uctx := range node.UpdateCtxList {
			if uctx != nil {
				uctx.TableDef = sanitizeTableDefCollationsCOW(uctx.TableDef)
			}
		}
		sanitizePreInsertUkCtxCollations(node.PreInsertUkCtx)
		sanitizePreInsertUkCtxCollations(node.PreInsertSkCtx)
		if fm := node.Fuzzymessage; fm != nil {
			var clonedCols []*plan.ColDef
			for i, col := range fm.ParentUniqueCols {
				if updated := sanitizeColDefCollationsCOW(col); updated != col {
					if clonedCols == nil {
						clonedCols = append([]*plan.ColDef(nil), fm.ParentUniqueCols...)
					}
					clonedCols[i] = updated
				}
			}
			if clonedCols != nil {
				fm.ParentUniqueCols = clonedCols
			}
		}
		for _, list := range [][]*plan.Expr{
			node.ProjectList, node.FilterList, node.BlockFilterList, node.OnList,
			node.GroupBy, node.AggList, node.WinSpecList, node.TblFuncExprList,
			node.FillVal, node.TimeWindowPartitionBy,
		} {
			sanitizePlanExprSliceCOW(list)
		}
		node.Limit = sanitizePlanExprCOW(node.Limit)
		node.Offset = sanitizePlanExprCOW(node.Offset)
		node.Interval = sanitizePlanExprCOW(node.Interval)
		node.Sliding = sanitizePlanExprCOW(node.Sliding)
		node.Timestamp = sanitizePlanExprCOW(node.Timestamp)
		node.WEnd = sanitizePlanExprCOW(node.WEnd)
		node.SingleJoinDistinctKey = sanitizePlanExprCOW(node.SingleJoinDistinctKey)
		if irp := node.IndexReaderParam; irp != nil {
			irp.Limit = sanitizePlanExprCOW(irp.Limit)
			if dr := irp.DistRange; dr != nil {
				dr.LowerBound = sanitizePlanExprCOW(dr.LowerBound)
				dr.UpperBound = sanitizePlanExprCOW(dr.UpperBound)
			}
			for _, order := range irp.OrderBy {
				if order != nil {
					order.Expr = sanitizePlanExprCOW(order.Expr)
				}
			}
		}
		for _, order := range node.OrderBy {
			if order != nil {
				order.Expr = sanitizePlanExprCOW(order.Expr)
			}
		}
		for _, col := range node.RowsetData.GetCols() {
			for _, row := range col.GetData() {
				if row != nil {
					row.Expr = sanitizePlanExprCOW(row.Expr)
				}
			}
		}
		for _, lt := range node.LockTargets {
			if lt != nil {
				sanitizePlannerCollationType(&lt.PrimaryColTyp, false)
				lt.LockRows = sanitizePlanExprCOW(lt.LockRows)
			}
		}
		for i := range node.DedupColTypes {
			sanitizePlannerCollationType(&node.DedupColTypes[i], false)
		}
		sanitizeRuntimeFilterSpecs(node.RuntimeFilterProbeList)
		sanitizeRuntimeFilterSpecs(node.RuntimeFilterBuildList)
	}
}

func sanitizePlanCollations(p *plan.Plan) {
	if p == nil {
		return
	}
	switch pl := p.Plan.(type) {
	case *plan.Plan_Query:
		sanitizeQueryPlanCollations(pl.Query)
	case *plan.Plan_Dcl:
		if dcl := pl.Dcl; dcl != nil {
			for _, item := range dcl.GetSetVariables().GetItems() {
				if item != nil {
					item.Value = sanitizePlanExprCOW(item.Value)
					item.Reserved = sanitizePlanExprCOW(item.Reserved)
				}
			}
			sanitizePlanExprSliceCOW(dcl.GetExecute().GetArgs())
			sanitizePlanCollations(dcl.GetPrepare().GetPlan())
		}
	case *plan.Plan_Ddl:
		if ddl := pl.Ddl; ddl != nil {
			sanitizeQueryPlanCollations(ddl.Query)
			switch def := ddl.Definition.(type) {
			case *plan.DataDefinition_CreateTable:
				if ct := def.CreateTable; ct != nil {
					ct.TableDef = sanitizeTableDefCollationsCOW(ct.TableDef)
					for i, idx := range ct.IndexTables {
						ct.IndexTables[i] = sanitizeTableDefCollationsCOW(idx)
					}
				}
			case *plan.DataDefinition_AlterTable:
				if at := def.AlterTable; at != nil {
					at.TableDef = sanitizeTableDefCollationsCOW(at.TableDef)
					at.CopyTableDef = sanitizeTableDefCollationsCOW(at.CopyTableDef)
					for k, col := range at.ChangeTblColIdMap {
						if updated := sanitizeColDefCollationsCOW(col); updated != col {
							at.ChangeTblColIdMap[k] = updated
						}
					}
					for _, act := range at.Actions {
						if add := act.GetAddColumn(); add != nil {
							sanitizePlannerCollationType(&add.Type, false)
						}
					}
				}
			case *plan.DataDefinition_CreateView:
				if cv := def.CreateView; cv != nil {
					cv.TableDef = sanitizeTableDefCollationsCOW(cv.TableDef)
				}
			case *plan.DataDefinition_AlterView:
				if av := def.AlterView; av != nil {
					av.TableDef = sanitizeTableDefCollationsCOW(av.TableDef)
				}
			case *plan.DataDefinition_CreateIndex:
				if ci := def.CreateIndex; ci != nil {
					ci.TableDef = sanitizeTableDefCollationsCOW(ci.TableDef)
				}
			case *plan.DataDefinition_CreateSequence:
				if cs := def.CreateSequence; cs != nil {
					cs.TableDef = sanitizeTableDefCollationsCOW(cs.TableDef)
				}
			case *plan.DataDefinition_AlterSequence:
				if as := def.AlterSequence; as != nil {
					as.TableDef = sanitizeTableDefCollationsCOW(as.TableDef)
				}
			case *plan.DataDefinition_DropTable:
				if dt := def.DropTable; dt != nil {
					dt.TableDef = sanitizeTableDefCollationsCOW(dt.TableDef)
				}
			case *plan.DataDefinition_CloneTable:
				if cl := def.CloneTable; cl != nil {
					cl.SrcTableDef = sanitizeTableDefCollationsCOW(cl.SrcTableDef)
				}
			case *plan.DataDefinition_LockTables:
				if lt := def.LockTables; lt != nil {
					for _, lock := range lt.TableLocks {
						if lock != nil {
							lock.TableDef = sanitizeTableDefCollationsCOW(lock.TableDef)
						}
					}
				}
			case *plan.DataDefinition_ShowVariables:
				sanitizePlanExprSliceCOW(def.ShowVariables.GetWhere())
			}
		}
	}
}

func isCollatedTextIdentity(id uint32) bool {
	return id == types.EnumCollationGeneralCI ||
		id == types.EnumCollationUTF8Bin ||
		isUCAPlannerCollation(id)
}

func explicitCollationIdentity(name string) (uint32, bool) {
	switch strings.ToLower(name) {
	case "utf8mb4_0900_ai_ci":
		return uca0900AICollation, true
	case "utf8mb4_0900_as_cs":
		return uca0900ASCSCollation, true
	case "utf8mb4_unicode_ci", "utf8_unicode_ci", "utf8mb3_unicode_ci":
		return unicodeCILiteralCollation, true
	case "utf8mb4_general_ci", "utf8_general_ci", "utf8mb3_general_ci":
		return types.EnumCollationGeneralCI, true
	case "utf8mb4_bin", "utf8_bin", "utf8mb3_bin":
		return types.EnumCollationUTF8Bin, true
	case "binary":
		return uint32(types.CharsetBinary), true
	default:
		return 0, false
	}
}

func stringComparisonCollation(args []*Expr, bindCtx *BindContext) (stringCollation, bool) {
	return stringComparisonCollationWithConnection(args, bindCtx, 0)
}

// Connection collation is consulted only when an ENUM comparison has an
// equally strong value whose own result collation depends on the connection.
// This leaves unrelated 4.2 string comparisons on their existing path.
func stringComparisonCollationWithConnection(args []*Expr, bindCtx *BindContext, connection uint32) (stringCollation, bool) {
	var acc stringCollationAccumulator
	found := false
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
		var candidate stringCollation
		var ok bool
		if expr.Typ.CollationCoercibilitySet && expr.Typ.CollationCoercibility == 0 &&
			(types.T(expr.Typ.Id).IsMySQLString() || isNullLiteralExpr(expr)) {
			id := expr.Typ.EnumEncoding
			if id == types.EnumCollationGeneralCI && bindCtx.unicodeCIResult(expr) {
				id = unicodeCILiteralCollation
			}
			candidate, ok = stringCollation{identity: id, rank: 0}, true
		} else {
			var source *plan.Type
			if isEnumPlanType(&expr.Typ) {
				source = &expr.Typ
			} else if bindCtx != nil {
				source = bindCtx.mysqlSpecialNumericTypeForExpr(expr)
			} else if raw, ok := storedMySQLSpecialTypeExpr(expr); ok {
				source = &raw.Typ
			}
			if isEnumPlanType(source) {
				found = true
				candidate, ok = stringCollation{identity: source.EnumCollation, rank: 2}, true
			} else {
				candidate, ok = expressionStringCollationForComparison(expr, bindCtx, connection)
			}
		}
		if !ok {
			return
		}
		if isCollatedTextIdentity(candidate.identity) || candidate.hasConflict() {
			found = true
		}
		acc.add(candidate)
	}
	for _, arg := range args {
		visit(arg)
	}
	selected := acc.result()
	if selected.hasConflict() {
		found = true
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
	selected, found := stringComparisonCollation(args, bindCtx)
	if !found || selected.identity != types.EnumCollationLegacy || bindCtx == nil || bindCtx.binder == nil {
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

func coerceSingleWeakerBinaryExpr(
	ctx context.Context,
	expr *Expr,
	candidate stringCollation,
	selected stringCollation,
) (*Expr, error) {
	if !isCollatedTextIdentity(selected.identity) ||
		candidate.identity != uint32(types.CharsetBinary) ||
		candidate.rank <= selected.rank {
		return expr, nil
	}
	selected.rank = candidate.rank
	return validateBinaryTextExpr(ctx, expr, selected)
}

// validateBinaryTextExpr materializes a binary carrier so a text consumer
// validates the actual bytes even if the producer returned a VARCHAR vector.
func validateBinaryTextExpr(ctx context.Context, expr *Expr, domain stringCollation) (*Expr, error) {
	source := expr
	oid := types.T(expr.Typ.Id)
	if oid != types.T_binary && oid != types.T_varbinary && oid != types.T_blob &&
		!(expr.GetLit() != nil && expr.GetLit().IsBin) {
		// A binary-charset VARCHAR value flowing through a join or derived
		// projection can lose CharsetBinary/IsBin metadata across join
		// output vectors. Materialize a binary OID before the UTF-8 cast so
		// func_cast unconditionally validates UTF-8 bytes at execution time.
		var err error
		source, err = appendCastBeforeExpr(ctx, expr, Type{Id: int32(types.T_blob)})
		if err != nil {
			return nil, err
		}
	}
	// Character values keep their visible type. Binary LOBs (and binary
	// carriers with no bounded width) need a TEXT target to represent all bytes.
	target := Type{Id: expr.Typ.Id, Width: expr.Typ.Width}
	if !isCharacterPlanOID(oid) {
		if oid == types.T_blob || target.Width <= 0 || target.Width > types.MaxVarcharLen {
			target = Type{Id: int32(types.T_text)}
		} else {
			target.Id = int32(types.T_varchar)
		}
	}
	castIdentity := domain.identity
	if isUCAPlannerCollation(castIdentity) {
		// Use released CharsetUTF8 on the runtime cast target so func_cast
		// enforces UTF-8 validation without emitting planner-only markers.
		castIdentity = uint32(types.CharsetUTF8)
	}
	(stringCollation{identity: castIdentity, rank: domain.rank}).apply(&target)
	// Collation validates the complete value, including computed strings
	// that can exceed their declared width.
	castExpr, err := appendCastBeforeExprWithOverload(ctx, source, target, function.CollationValidationCastOverload)
	if err != nil {
		return nil, err
	}
	domain.apply(&castExpr.Typ)
	return castExpr, nil
}

// A binary value whose weaker derivation loses to a text collation must be
// converted as text. The cast validates its bytes and preserves NULL/selection
// semantics; simply clearing a binary flag would accept malformed UTF-8.
func coerceWeakerBinaryStrings(ctx context.Context, args []*Expr, selected stringCollation) ([]*Expr, error) {
	if !isCollatedTextIdentity(selected.identity) {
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
		if !ok {
			return expr, nil
		}
		return coerceSingleWeakerBinaryExpr(ctx, expr, candidate, selected)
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

func coerceWeakerBinaryExprTree(
	ctx context.Context,
	expr *Expr,
	selected stringCollation,
	bindCtx *BindContext,
	builder *QueryBuilder,
	resolveVars bool,
) (*Expr, error) {
	if expr == nil || !isCollatedTextIdentity(selected.identity) {
		return expr, nil
	}
	if list := expr.GetList(); list != nil {
		var items []*Expr
		for i, item := range list.List {
			next, err := coerceWeakerBinaryExprTree(ctx, item, selected, bindCtx, builder, resolveVars)
			if err != nil {
				return nil, err
			}
			if next != item {
				if items == nil {
					items = append([]*Expr(nil), list.List...)
				}
				items[i] = next
			}
		}
		if items == nil {
			return expr, nil
		}
		copied := *expr
		copied.Expr = &plan.Expr_List{List: &plan.ExprList{List: items}}
		return &copied, nil
	}
	if builder == nil || builder.qry == nil {
		converted, err := coerceWeakerBinaryStrings(ctx, []*Expr{expr}, selected)
		if err != nil {
			return nil, err
		}
		return converted[0], nil
	}
	walk := &likeCollationWalk{
		ctx:         ctx,
		builder:     builder,
		resolveVars: resolveVars,
	}
	return walk.coerceWeakerBinaryExpr(expr, selected, bindCtx)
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
	} else if isUCAPlannerCollation(charset) && isCharacterPlanOID(types.T(args[0].Typ.Id)) {
		// UCA LIKE reads complete character values with native overloads.
		// Only its logical collation changes here.
		value = DeepCopyExpr(args[0])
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
func enumLiteralEquality(args []*Expr, identity uint32) ([]*Expr, bool, error) {
	for column := range 2 {
		raw, ok := storedMySQLSpecialTypeExpr(args[column])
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
		typ := *DeepCopyType(&raw.Typ)
		typ.NotNullable = true
		constant := &plan.Expr{Typ: typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_EnumVal{EnumVal: ordinal}}}}
		result := append([]*Expr(nil), args...)
		result[column], result[1-column] = raw, constant
		return result, true, nil
	}
	return nil, false, nil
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
	return builder.projectedEnumOrdinal(expr, bindCtx.mysqlSpecialNumericTypeForExpr(expr))
}

// A parameter retains its runtime kind; a text literal has a fixed text kind.
// Both can compare directly with an ordinal without generating collation keys.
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
		raw, ok, err := enumComparisonOrdinal(args[column], bindCtx, builder)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			continue
		}
		selected, found := stringComparisonCollation(args, bindCtx)
		if !found || selected.hasConflict() ||
			selected.identity == uca0900AICollation || selected.identity == uca0900ASCSCollation ||
			(!isParameter && (binary || selected.identity != types.EnumCollationGeneralCI)) {
			continue
		}
		collationID := int64(selected.identity)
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
		cmp, err := BindFuncExprImplByPlanExpr(ctx, "_enum_param_compare", []*Expr{
			raw, value, builder.enumDomainLiteral(&raw.Typ),
			makePlan2Int64ConstExprWithType(int64(raw.Typ.EnumEncoding)),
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
	switch id {
	case unicodeCILiteralCollation:
		return "utf8mb4_unicode_ci"
	case uca0900AICollation:
		return "utf8mb4_0900_ai_ci"
	case uca0900ASCSCollation:
		return "utf8mb4_0900_as_cs"
	default:
		return types.EnumCollationName(id)
	}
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
		if hasExplicitCollation(arg) ||
			(arg.Typ.CollationCoercibilitySet && arg.Typ.CollationCoercibility == 1) ||
			isCollatedTextIdentity(arg.Typ.EnumEncoding) {
			collated = true
		}
	}
	return collated
}

func hasResolvedRangeCollation(ctx context.Context, args []*Expr, bindCtx *BindContext, builder *QueryBuilder) bool {
	if len(args) != 3 {
		return false
	}
	for _, arg := range args {
		if !enumTextOperand(arg) || arg.GetList() != nil {
			return false
		}
	}
	if hasRangeCollation(args) {
		return true
	}
	if builder == nil || builder.qry == nil {
		return false
	}
	_, cmpOperands, _ := resolveTextComparisonOperands(ctx, args, bindCtx, builder)
	return hasRangeCollation(cmpOperands)
}

func rewriteCollatedRange(ctx context.Context, args []*Expr, bindCtx *BindContext, builder *QueryBuilder) (string, []*Expr, error) {
	const name = "between"
	if len(args) != 3 {
		return "between", args, nil
	}
	for _, arg := range args {
		if !enumTextOperand(arg) || arg.GetList() != nil {
			return "between", args, nil
		}
	}
	_, cmpOperands, resolveVars := resolveTextComparisonOperands(ctx, args, bindCtx, builder)
	if !hasRangeCollation(cmpOperands) {
		return "between", args, nil
	}
	if err := checkExplicitCollations(ctx, name, cmpOperands, bindCtx); err != nil {
		return "", nil, err
	}
	selected, found := enumComparisonCollation(cmpOperands, bindCtx)
	if found {
		if err := selected.conflictError(ctx, name); err != nil {
			return "", nil, err
		}
		// Equality keys discard trailing spaces, so they cannot order a
		// longer value whose next character sorts below a space.
		switch selected.identity {
		case types.EnumCollationGeneralCI, types.EnumCollationUTF8Bin, unicodeCILiteralCollation, uca0900AICollation, uca0900ASCSCollation:
			operands := make([]*Expr, len(args))
			for i, arg := range args {
				var err error
				operands[i], err = coerceWeakerBinaryExprTree(ctx, arg, selected, bindCtx, builder, resolveVars)
				if err != nil {
					return "", nil, err
				}
			}
			if selected.identity == types.EnumCollationGeneralCI {
				return "_enum_general_ci_compare", operands, nil
			}
			if selected.identity == unicodeCILiteralCollation {
				return "_unicode_ci_key", operands, nil
			}
			if selected.identity == uca0900AICollation {
				return "_uca0900_ai_ci_key", operands, nil
			}
			if selected.identity == uca0900ASCSCollation {
				return "_uca0900_ai_ci_key", append(operands, makePlan2BoolConstExprWithType(true)), nil
			}
			return "_collation_utf8_bin_compare", operands, nil
		}
	}
	operands, err := rewriteCollatedOperands(ctx, name, args, bindCtx, builder)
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
	if (name == "in" || name == "not_in") && len(args) == 2 && (enumTextOperand(args[0]) || isEnumPlanType(&args[0].Typ)) {
		if list := args[1].GetList(); list != nil {
			_, cmpArgs, _ := resolveTextComparisonOperands(ctx, args, bindCtx, builder)
			if selected, found := enumComparisonCollation(cmpArgs, bindCtx); found {
				if err := selected.conflictError(ctx, name); err != nil {
					return nil, err
				}
				for _, item := range list.List {
					if enumRuntimeParameter(item) {
						// Keep the operands intact; the IN binder expands runtime
						// parameters into individually typed comparisons.
						if _, direct := storedMySQLSpecialTypeExpr(args[0]); !direct && !isEnumPlanType(&args[0].Typ) {
							raw, ok, err := enumComparisonOrdinal(args[0], bindCtx, builder)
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
		_, cmpOperands, resolveVars := resolveTextComparisonOperands(ctx, operands, bindCtx, builder)
		explicitOrUCA := func(e *Expr) bool {
			return hasExplicitCollation(e) ||
				(e.Typ.CollationCoercibilitySet && e.Typ.CollationCoercibility == 1) ||
				isUCAPlannerCollation(e.Typ.EnumEncoding) ||
				bindCtx.unicodeCIResult(e)
		}
		if explicitOrUCA(operands[0]) || explicitOrUCA(operands[1]) ||
			(len(cmpOperands) > 0 && explicitOrUCA(cmpOperands[0])) ||
			(len(cmpOperands) > 1 && explicitOrUCA(cmpOperands[1])) {
			selected, found := enumComparisonCollation(cmpOperands, bindCtx)
			if found {
				if err := selected.conflictError(ctx, name); err != nil {
					return nil, err
				}
			}
			if found && selected.identity != types.EnumCollationLegacy {
				converted := operands
				if isCollatedTextIdentity(selected.identity) {
					converted = make([]*Expr, len(operands))
					for i, arg := range operands {
						var err error
						converted[i], err = coerceWeakerBinaryExprTree(ctx, arg, selected, bindCtx, builder, resolveVars)
						if err != nil {
							return nil, err
						}
					}
				}
				// REGEXP needs case sensitivity only; LIKE also needs the UCA identity.
				if selected.identity == unicodeCILiteralCollation || selected.identity == uca0900AICollation {
					selected.identity = types.EnumCollationGeneralCI
				} else if selected.identity == uca0900ASCSCollation {
					selected.identity = types.EnumCollationUTF8Bin
				}
				var err error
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
		return rewriteRegexpMatchTypeOperands(ctx, name, args, bindCtx, builder)
	}
	if name == "like" && (len(args) == 2 || len(args) == 3) && enumTextOperand(args[0]) && enumTextOperand(args[1]) {
		// COLLATE on the escape character must not choose the comparison
		// collation. Keep the existing byte semantics of ESCAPE BINARY.
		operands := args
		if len(args) == 3 && hasExplicitCollation(args[2]) {
			operands = args[:2]
		}
		var cmpOperands []*Expr
		var resolveVars bool
		operands, cmpOperands, resolveVars = resolveTextComparisonOperands(ctx, operands, bindCtx, builder)
		selected, found := enumComparisonCollation(cmpOperands, bindCtx)
		if found {
			if err := selected.conflictError(ctx, name); err != nil {
				return nil, err
			}
		}
		if found && selected.identity != types.EnumCollationLegacy {
			converted := args
			if isCollatedTextIdentity(selected.identity) {
				converted = make([]*Expr, len(args))
				for i, arg := range args {
					var err error
					converted[i], err = coerceWeakerBinaryExprTree(ctx, arg, selected, bindCtx, builder, resolveVars)
					if err != nil {
						return nil, err
					}
				}
			}
			return enumLikeWithCharset(ctx, converted, selected.identity)
		}
		if selected.identity == types.EnumCollationLegacy &&
			(isUCAPlannerCollation(args[0].Typ.EnumEncoding) ||
				bindCtx.unicodeCIResult(args[0]) ||
				(args[0].Typ.CollationCoercibilitySet && args[0].Typ.CollationCoercibility == 1) ||
				(found && isUCAPlannerCollation(operands[0].Typ.EnumEncoding))) {
			result := append([]*Expr(nil), args...)
			subject := DeepCopyExpr(args[0])
			selected.apply(&subject.Typ)
			result[0] = subject
			return result, nil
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

func regexpOperandWithCollation(ctx context.Context, args []*Expr, resolved stringCollation, bindCtx *BindContext) ([]*Expr, error) {
	converted, err := enumLikeWithCharset(ctx, args, resolved.identity)
	if err != nil {
		return nil, err
	}
	resolved.apply(&converted[0].Typ)
	if fn := converted[0].GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "cast" && len(fn.Args) == 2 {
		resolved.apply(&fn.Args[1].Typ)
	}
	if len(converted) >= 2 &&
		(resolved.identity == types.EnumCollationGeneralCI || resolved.identity == types.EnumCollationUTF8Bin) &&
		(isUCAPlannerCollation(converted[1].Typ.EnumEncoding) || bindCtx.unicodeCIResult(converted[1])) {
		pat := *converted[1]
		pat.Typ.EnumEncoding = resolved.identity
		if bindCtx != nil {
			bindCtx.rememberUnicodeCI(&pat, false)
		}
		converted[1] = &pat
	}
	return converted, nil
}

func rewriteRegexpMatchTypeOperands(ctx context.Context, name string, args []*Expr, bindCtx *BindContext, builder *QueryBuilder) ([]*Expr, error) {
	operands := args[:2]
	enriched, cmpOperands, resolveVars := resolveTextComparisonOperands(ctx, operands, bindCtx, builder)
	explicitOrUCA := func(e *Expr) bool {
		return hasExplicitCollation(e) ||
			(e.Typ.CollationCoercibilitySet && e.Typ.CollationCoercibility == 1) ||
			isUCAPlannerCollation(e.Typ.EnumEncoding) ||
			bindCtx.unicodeCIResult(e)
	}
	if explicitOrUCA(operands[0]) || explicitOrUCA(operands[1]) ||
		explicitOrUCA(enriched[0]) || explicitOrUCA(enriched[1]) {
		selected, found := enumComparisonCollation(cmpOperands, bindCtx)
		if found {
			if err := selected.conflictError(ctx, name); err != nil {
				return nil, err
			}
		}
		if found && selected.identity == types.EnumCollationLegacy {
			switch {
			case hasExplicitUTF8MB4Bin(&enriched[0].Typ) || hasExplicitUTF8MB4Bin(&enriched[1].Typ):
				selected.identity = types.EnumCollationUTF8Bin
			case enriched[0].Typ.EnumEncoding == uca0900ASCSCollation &&
				!hasExplicitCollation(enriched[1]):
				selected.identity = types.EnumCollationUTF8Bin
			case (enriched[0].Typ.EnumEncoding == uca0900AICollation || enriched[0].Typ.EnumEncoding == unicodeCILiteralCollation || bindCtx.unicodeCIResult(operands[0])) &&
				!hasExplicitCollation(enriched[1]):
				selected.identity = types.EnumCollationGeneralCI
			}
		}
		if found && selected.identity != types.EnumCollationLegacy {
			converted := operands
			if isCollatedTextIdentity(selected.identity) {
				converted = make([]*Expr, len(operands))
				for i, arg := range operands {
					var err error
					converted[i], err = coerceWeakerBinaryExprTree(ctx, arg, selected, bindCtx, builder, resolveVars)
					if err != nil {
						return nil, err
					}
				}
			}
			// REGEXP needs case sensitivity only; LIKE also needs the UCA identity.
			if selected.identity == unicodeCILiteralCollation || selected.identity == uca0900AICollation {
				selected.identity = types.EnumCollationGeneralCI
			} else if selected.identity == uca0900ASCSCollation {
				selected.identity = types.EnumCollationUTF8Bin
			}
			var err error
			converted, err = regexpOperandWithCollation(ctx, converted, selected, bindCtx)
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
	converted, err := regexpOperandWithCollation(ctx, operands, resolved, bindCtx)
	if err != nil {
		return nil, err
	}
	return append(converted, args[2:]...), nil
}

func rewriteCollatedOperands(ctx context.Context, name string, args []*Expr, bindCtx *BindContext, builder *QueryBuilder) ([]*Expr, error) {
	_, cmpOperands, resolveVars := resolveTextComparisonOperands(ctx, args, bindCtx, builder)
	selected, found := enumComparisonCollation(cmpOperands, bindCtx)
	if !found {
		return args, nil
	}
	if err := selected.conflictError(ctx, name); err != nil {
		return nil, err
	}
	if selected.identity == types.EnumCollationLegacy {
		return args, nil
	}
	if isCollatedTextIdentity(selected.identity) {
		converted := make([]*Expr, len(args))
		for i, arg := range args {
			var err error
			converted[i], err = coerceWeakerBinaryExprTree(ctx, arg, selected, bindCtx, builder, resolveVars)
			if err != nil {
				return nil, err
			}
		}
		args = converted
	}
	identity := selected.identity
	if !isUCAPlannerCollation(identity) && identity != uint32(types.CharsetBinary) && (name == "=" || name == "<=>" || name == "!=" || name == "<>") {
		if result, ok, err := enumLiteralEquality(args, identity); ok || err != nil {
			return result, err
		}
	}
	if !isCollatedTextIdentity(identity) {
		return args, nil
	}
	keyName, compareName := "_enum_general_ci_key", "_enum_general_ci_compare"
	asCSFlag := false
	switch identity {
	case types.EnumCollationUTF8Bin:
		keyName, compareName = "_collation_utf8_bin_key", "_collation_utf8_bin_compare"
	case unicodeCILiteralCollation:
		keyName, compareName = "_unicode_ci_key", "_unicode_ci_key"
	case uca0900AICollation:
		keyName, compareName = "_uca0900_ai_ci_key", "_uca0900_ai_ci_key"
	case uca0900ASCSCollation:
		keyName, compareName = "_uca0900_ai_ci_key", "_uca0900_ai_ci_key"
		asCSFlag = true
	}
	if name == "<" || name == "<=" || name == ">" || name == ">=" {
		cmpArgs := args
		if asCSFlag {
			cmpArgs = []*Expr{args[0], args[1], makePlan2BoolConstExprWithType(true)}
		}
		cmp, err := BindFuncExprImplByPlanExpr(ctx, compareName, cmpArgs)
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
		if asCSFlag {
			return BindFuncExprImplByPlanExpr(ctx, keyName, []*Expr{expr, makePlan2BoolConstExprWithType(true)})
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

func bindUsingEqExpr(bc *BindContext, leftEq, rightEq *Expr) (*Expr, error) {
	eqArgs := []*Expr{leftEq, rightEq}
	if enumTextOperand(leftEq) && enumTextOperand(rightEq) {
		var builder *QueryBuilder
		if g, ok := bc.binder.(interface{ getBuilder() *QueryBuilder }); ok {
			builder = g.getBuilder()
		}
		var err error
		eqArgs, err = rewriteCollatedOperands(bc.binder.GetContext(), "=", eqArgs, bc, builder)
		if err != nil {
			return nil, err
		}
	}
	return BindFuncExprImplByPlanExpr(bc.binder.GetContext(), "=", eqArgs)
}
