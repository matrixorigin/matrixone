// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

func (builder *QueryBuilder) mergeFiltersOnCompositeKey(nodeID int32, beforeIndexSelection bool) {
	node := builder.qry.Nodes[nodeID]
	if node.NodeType != plan.Node_TABLE_SCAN {
		for _, childID := range node.Children {
			builder.mergeFiltersOnCompositeKey(childID, beforeIndexSelection)
		}

		return
	}

	if node.TableDef.Pkey == nil || len(node.BindingTags) == 0 {
		return
	}

	deferred := compositeKeyFiltersNeedIndexSelection(node.TableDef)
	if beforeIndexSelection && deferred {
		// Keep logical normalization before matching, but never hide a key
		// component behind physical compound-key encoding at this phase.
		for _, filter := range node.FilterList {
			if fn := filter.GetF(); fn != nil && fn.Func != nil && fn.Func.ObjName == "or" {
				node.FilterList = builder.doMergeFiltersOnCompositeKey(false, node.TableDef, node.BindingTags[0], node.FilterList...)
				break
			}
		}
		// optimizeFilters owns the following fold/statistics refresh.
		return
	}
	if !beforeIndexSelection && !deferred {
		return
	}

	newFilterList := builder.doMergeFiltersOnCompositeKey(true, node.TableDef, node.BindingTags[0], node.FilterList...)
	node.FilterList = newFilterList
	if beforeIndexSelection {
		node.Stats = calcScanStats(node, builder)
		resetHashMapStats(node.Stats)
	} else {
		// Lower only after index consumers have used the logical predicates.
		// Preserve distribution decisions; the following stats pass does too.
		foldTableScanFilters(builder.compCtx.GetProcess(), builder.qry, nodeID, true)
	}
}

// Secondary access matching needs the component predicates, not their physical
// compound encoding. Keep one logical FilterList until that consumer finishes.
func compositeKeyFiltersNeedIndexSelection(table *plan.TableDef) bool {
	if table == nil {
		return false
	}
	for _, index := range table.Indexes {
		if index != nil && index.TableExist && catalog.IsRegularIndexAlgo(index.IndexAlgo) && !isSpatialIndexDef(index) {
			return len(compositeKeyPartColumns(table)) > 1
		}
	}
	return false
}

func comparisonCastSource(expr *plan.Expr) *plan.Expr {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.GetObjName() != "cast" || len(fn.Args) != 2 {
		return nil
	}
	return fn.Args[0]
}

// Evaluate a bound DOUBLE peer only for the uniqueness proof. Keep the
// executable expression intact, and keep value-dependent plans out of the
// type-only prepared cache.
func (builder *QueryBuilder) decimalFloatPeerValue(expr *plan.Expr) (float64, bool) {
	if value, ok := floatingComparisonConstant(expr); ok {
		return value, true
	}
	state := preparedBindingState(builder.GetContext())
	if state == nil || !state.selectStatement || expr.Typ.Id != int32(types.T_float64) ||
		!preparedExprContainsParam(expr) {
		return 0, false
	}
	copy := DeepCopyExpr(expr)
	var substitute func(*plan.Expr) bool
	substitute = func(current *plan.Expr) bool {
		if param := current.GetP(); param != nil {
			binding, ok := state.bindingForPosition(param.Pos)
			if !ok {
				return false
			}
			if binding.Type.Oid == types.T_float64 && current.Typ.Id == int32(types.T_float64) {
				bound, ok := preparedBoundDoubleValue(builder.GetContext(), current)
				if !ok {
					return false
				}
				current.Expr = &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dval{Dval: bound}}}
				current.Typ = makeSimplePlan2Type(types.T_float64)
				return true
			}
			if binding.Type.Oid.IsMySQLString() && types.T(current.Typ.Id).IsMySQLString() {
				raw, present := preparedConfigurationValue(builder.GetContext(), current)
				value, isText := raw.(string)
				if !present || !isText || !PreparedNumericStringIsComplete(value) {
					return false
				}
				current.Expr = &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: value}}}
				return true
			}
			return false
		}
		if fn := current.GetF(); fn != nil {
			for _, arg := range fn.Args {
				if !substitute(arg) {
					return false
				}
			}
			return true
		}
		return current.GetLit() != nil || current.GetT() != nil
	}
	if !substitute(copy) || !function.IsConstant(copy, false) {
		return 0, false
	}
	folded, err := ConstantFold(batch.EmptyForConstFoldBatch, copy, builder.compCtx.GetProcess(), false, true)
	if err != nil {
		return 0, false
	}
	return floatingComparisonConstant(folded)
}

// Resolve only actual expressions from the executor's one-row dummy input.
// The returned copy is a proof witness; callers retain the executable peer.
func (builder *QueryBuilder) singletonProjectedPeerExpression(node *plan.Node, peer *plan.Expr) (*plan.Expr, bool) {
	if node == nil || node.NodeType != plan.Node_JOIN {
		return nil, false
	}
	projections := make(map[[2]int32]*plan.Expr)
	for _, childID := range node.Children {
		project := builder.qry.Nodes[childID]
		_, expanded := DecodeGroupingSetExpandOption(project.ExtraOptions)
		if project.NodeType != plan.Node_PROJECT || len(project.BindingTags) != 1 || len(project.Children) != 1 ||
			project.Limit != nil || project.Offset != nil || project.RankOption != nil || len(project.FilterList) != 0 || expanded {
			continue
		}
		input := builder.qry.Nodes[project.Children[0]]
		if input.NodeType != plan.Node_VALUE_SCAN || input.TableDef != nil || input.RowsetData != nil || len(input.Children) != 0 ||
			input.Limit != nil || input.Offset != nil || input.RankOption != nil || len(input.FilterList) != 0 {
			continue
		}
		for position, candidate := range project.ProjectList {
			projections[[2]int32{project.BindingTags[0], int32(position)}] = candidate
		}
	}
	var compatible func(*plan.Expr) bool
	compatible = func(current *plan.Expr) bool {
		if current == nil {
			return false
		}
		if column := current.GetCol(); column != nil {
			candidate := projections[[2]int32{column.RelPos, column.ColPos}]
			return candidate != nil && isSameColumnType(current.Typ, candidate.Typ) && current.Typ.PadSpace == candidate.Typ.PadSpace
		}
		if fn := current.GetF(); fn != nil {
			for _, arg := range fn.Args {
				if !compatible(arg) {
					return false
				}
			}
		}
		if list := current.GetList(); list != nil {
			for _, item := range list.List {
				if !compatible(item) {
					return false
				}
			}
		}
		return true
	}
	if !compatible(peer) {
		return nil, false
	}
	resolved := replaceColumnsForExpr(DeepCopyExpr(peer), projections)
	return resolved, function.IsStatementConstantInput(resolved)
}

func (builder *QueryBuilder) singletonProjectedFloatValue(node *plan.Node, expr *plan.Expr) (float64, bool) {
	candidate, ok := builder.singletonProjectedPeerExpression(node, expr)
	if !ok {
		return 0, false
	}
	if value, ok := builder.decimalFloatPeerValue(candidate); ok {
		return value, true
	}
	if !function.IsConstant(candidate, false) {
		return 0, false
	}
	folded, err := ConstantFold(batch.EmptyForConstFoldBatch, candidate, builder.compCtx.GetProcess(), false, true)
	if err != nil {
		return 0, false
	}
	return floatingComparisonConstant(folded)
}

func (builder *QueryBuilder) preparedIntegerPeerWitness(node *plan.Node, peer *plan.Expr) (*plan.Expr, bool) {
	if function.ContainsParameter(peer) && function.IsStatementConstantInput(peer) {
		return peer, true
	}
	resolved, ok := builder.singletonProjectedPeerExpression(node, peer)
	return resolved, ok && function.ContainsParameter(resolved)
}

func (builder *QueryBuilder) rewriteUniqueDecimalFloatComparison(node *plan.Node, expr *plan.Expr) *plan.Expr {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return expr
	}
	name := fn.Func.GetObjName()
	isList := (name == "in" || name == "not_in") && len(fn.Args) == 2 && fn.Args[1].GetList() != nil
	isBetween := name == "between" && len(fn.Args) == 3
	if !isList && !isBetween && (!isDecimalComparisonOperator(name) || len(fn.Args) != 2) {
		return expr
	}
	for side := range fn.Args {
		if (isList || isBetween) && side != 0 {
			break
		}
		castColumn := fn.Args[side]
		column := comparisonCastSource(castColumn)
		if castColumn.Typ.Id != int32(types.T_float64) || isExplicitPreparedCast(castColumn) ||
			column == nil || column.GetCol() == nil || !types.T(column.Typ.Id).IsDecimal() {
			continue
		}
		peers := []*plan.Expr{fn.Args[1-side]}
		if isList {
			peers = fn.Args[1].GetList().List
		} else if isBetween {
			peers = fn.Args[1:]
		}
		if len(peers) == 0 {
			return expr
		}
		converted := make([]*plan.Expr, len(peers))
		for i, peer := range peers {
			value, ok := builder.decimalFloatPeerValue(peer)
			if !ok && node.NodeType == plan.Node_JOIN {
				value, ok = builder.singletonProjectedFloatValue(node, peer)
			}
			if !ok || !decimalFloatComparisonHasUniqueValue(value, makeTypeByPlan2Expr(column)) {
				break
			}
			var err error
			converted[i], err = makePlan2CastExpr(builder.GetContext(), DeepCopyExpr(peer), column.Typ)
			if err != nil {
				break
			}
		}
		if converted[len(converted)-1] == nil {
			continue
		}
		args := make([]*plan.Expr, len(fn.Args))
		for i, arg := range fn.Args {
			args[i] = DeepCopyExpr(arg)
		}
		args[side] = DeepCopyExpr(column)
		if isList {
			args[1].Typ = column.Typ
			args[1].GetList().List = converted
		} else if isBetween {
			copy(args[1:], converted)
		} else {
			args[1-side] = converted[0]
		}
		rewritten, err := BindFuncExprImplByPlanExpr(builder.GetContext(), name, args)
		if err == nil {
			return rewritten
		}
	}
	return expr
}

// integerComparisonCastColumn proves every conversion, not just the chain's
// endpoints. A small peer cannot authorize removing a lossy column conversion.
// Explicit integer casts are transparent only in this predicate-local proof;
// projection metadata and explicitly selected non-integer domains stay intact.
func integerComparisonCastColumn(expr *plan.Expr) *plan.Expr {
	for {
		source := comparisonCastSource(expr)
		if source == nil || !types.T(source.Typ.Id).IsInteger() || isEnumOrSetPlanType(&source.Typ) {
			return nil
		}
		fn := expr.GetF()
		castID, overload := function.DecodeOverloadID(fn.Func.Obj)
		if castID != function.CAST || overload < 0 || overload > 1 {
			return nil
		}
		target := fn.Args[1]
		if target == nil || target.GetT() == nil || target.Typ.Id != expr.Typ.Id ||
			target.Typ.Width != expr.Typ.Width || target.Typ.Scale != expr.Typ.Scale {
			return nil
		}
		sourceID, targetID := types.T(source.Typ.Id), types.T(expr.Typ.Id)
		if targetID.IsInteger() {
			if !integerDomainFits(sourceID, targetID) {
				return nil
			}
		} else {
			if !targetID.IsDecimal() || fn.SyntaxExplicitCast || overload != 0 {
				return nil
			}
			precision := expr.Typ.Width
			capacity := targetID.ToType().Width
			if precision == 0 {
				// Width=0 still has the physical carrier's precision bound.
				precision = capacity
			}
			if precision <= 0 || precision > capacity || expr.Typ.Scale < 0 ||
				integerDecimalDigits(sourceID) > precision-expr.Typ.Scale {
				return nil
			}
		}
		if source.GetCol() != nil {
			return source
		}
		expr = source
	}
}

// Folded literals can retain their executable source in Src. Do not use an
// execution-specific value or unresolved prepared provenance as a static proof.
func staticIntegerComparisonPeer(expr *plan.Expr) bool {
	if expr == nil || expr.PreparedNumeric != nil {
		return false
	}
	if lit := expr.GetLit(); lit != nil {
		return !lit.Isnull && (lit.Src == nil || staticIntegerComparisonPeer(lit.Src))
	}
	if expr.GetT() != nil {
		return true
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	f, ok := function.GetFunctionByIdWithoutError(fn.Func.Obj)
	if !ok || f.CannotFold() || f.IsRealTimeRelated() || f.IsAgg() || f.IsWin() {
		return false
	}
	for _, arg := range fn.Args {
		if !staticIntegerComparisonPeer(arg) {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) rewriteNativeIntegerComparison(expr *plan.Expr) *plan.Expr {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return expr
	}
	name := fn.Func.ObjName
	isList := (name == "in" || name == "not_in") && len(fn.Args) == 2
	isBetween := name == "between" && len(fn.Args) == 3
	if !isList && !isBetween && (!isDecimalComparisonOperator(name) || len(fn.Args) != 2) {
		return expr
	}
	for side, castColumn := range fn.Args {
		if (isList || isBetween) && side != 0 {
			break
		}
		column := integerComparisonCastColumn(castColumn)
		if column == nil {
			continue
		}
		peers := []*plan.Expr{fn.Args[1-side]}
		if isList {
			var ok bool
			peers, ok = inRHSValues(fn.Args[1], castColumn.Typ)
			if !ok {
				continue
			}
		} else if isBetween {
			peers = fn.Args[1:]
		}
		if len(peers) == 0 {
			return expr
		}
		converted := make([]*plan.Expr, len(peers))
		for i, peer := range peers {
			peerID := types.T(peer.Typ.Id)
			if !staticIntegerComparisonPeer(peer) || (!peerID.IsInteger() && !peerID.IsDecimal()) ||
				!checkNoNeedCast(builder.GetContext(), makeTypeByPlan2Expr(peer), makeTypeByPlan2Expr(column), peer) {
				break
			}
			var err error
			converted[i], err = makePlan2CastExpr(builder.GetContext(), DeepCopyExpr(peer), column.Typ)
			if err != nil {
				break
			}
		}
		if converted[len(converted)-1] == nil {
			continue
		}
		args := make([]*plan.Expr, len(fn.Args))
		for i, arg := range fn.Args {
			args[i] = DeepCopyExpr(arg)
		}
		args[side] = DeepCopyExpr(column)
		if isList {
			args[1].Typ = column.Typ
			args[1].Expr = &plan.Expr_List{List: &plan.ExprList{List: converted}}
		} else if isBetween {
			copy(args[1:], converted)
		} else {
			args[1-side] = converted[0]
			name = canonicalRangeOp(&plan.Function{Func: fn.Func, Args: args})
			args = []*plan.Expr{args[side], args[1-side]}
		}
		rewritten, err := BindFuncExprImplByPlanExpr(builder.GetContext(), name, args)
		if err == nil {
			rewritten.PreparedNumeric = copyPreparedNumericMetadata(expr.PreparedNumeric)
			return rewritten
		}
	}
	return expr
}

// Rewrite scan domains after filter pushdown, before choosing block filters.
// Rewrite JOIN domains after simple projections expose singleton peers.
func (builder *QueryBuilder) rewriteNumericDomainFilters(nodeID int32, target plan.Node_NodeType) error {
	var visit func(int32) error
	visit = func(id int32) error {
		if err := builder.checkPlanningCanceled(); err != nil {
			return err
		}
		node := builder.qry.Nodes[id]
		for _, child := range node.Children {
			if err := visit(child); err != nil {
				return err
			}
		}
		if node.NodeType != target {
			return nil
		}
		filters := node.FilterList
		if target == plan.Node_JOIN {
			filters = node.OnList
		}
		for _, filter := range filters {
			changed := false
			if err := plan.VisitExprTree(filter, func(current *plan.Expr) error {
				if rewritten := builder.rewriteNativeIntegerComparison(current); rewritten != current {
					*current = *rewritten
					changed = true
				}
				if rewritten := builder.rewriteUniqueDecimalFloatComparison(node, current); rewritten != current {
					*current = *rewritten
					changed = true
				}
				rewritten, err := builder.rewritePreparedIntegerComparison(node, current)
				if err != nil {
					return err
				}
				if rewritten != current {
					*current = *rewritten
					changed = true
				}
				return nil
			}); err != nil {
				return err
			}
			if changed && target == plan.Node_JOIN {
				// Logical parents may still carry estimates from the old domain.
				if err := plan.VisitExprTree(filter, func(current *plan.Expr) error {
					current.Ndv, current.Selectivity = 0, 0
					return nil
				}); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return visit(nodeID)
}

// A derived expression is proved through its actual executor result, not its
// marker spelling. Keep that expression executable and use the vector only as
// a witness; value-dependent planning remains owned by prepared binding.
func (builder *QueryBuilder) rewritePreparedIntegerComparison(node *plan.Node, expr *plan.Expr) (*plan.Expr, error) {
	state := preparedBindingState(builder.GetContext())
	fn := expr.GetF()
	if state != nil && state.selectStatement && fn != nil && fn.Func != nil && fn.Func.ObjName == "between" && len(fn.Args) == 3 {
		column := preparedIntegerComparisonCastColumn(fn.Args[0])
		_, lowerOK := builder.preparedIntegerPeerWitness(node, fn.Args[1])
		_, upperOK := builder.preparedIntegerPeerWitness(node, fn.Args[2])
		if column != nil && lowerOK && upperOK {
			// BETWEEN may survive folding as one function. Reuse its existing
			// comparison lowering so each bound has the same domain proof.
			lowered, err := bindBetweenAsComparisons(builder.GetContext(), []*plan.Expr{DeepCopyExpr(fn.Args[0]), DeepCopyExpr(fn.Args[1]), DeepCopyExpr(fn.Args[2])})
			if err != nil {
				return expr, err
			}
			if err := plan.VisitExprTree(lowered, func(current *plan.Expr) error {
				rewritten, err := builder.rewritePreparedIntegerComparison(node, current)
				if err == nil && rewritten != current {
					*current = *rewritten
				}
				return err
			}); err != nil {
				return expr, err
			}
			return lowered, nil
		}
	}
	if state == nil || !state.selectStatement || fn == nil || fn.Func == nil ||
		!isPreparedNumericComparison(fn.Func.GetObjName()) || len(fn.Args) != 2 {
		return expr, nil
	}
	proc := builder.compCtx.GetProcess()
	if proc == nil || proc.GetPrepareParams() == nil {
		return expr, nil
	}
	for side, castColumn := range fn.Args {
		column := preparedIntegerComparisonCastColumn(castColumn)
		peer := fn.Args[1-side]
		witness, admitted := builder.preparedIntegerPeerWitness(node, peer)
		if column == nil || !makeTypeByPlan2Expr(peer).IsNumeric() || !admitted {
			continue
		}
		state.valueDependent = true
		vec, free, warned, err := rule.EvaluateConstantExpression(proc, witness, batch.EmptyForConstFoldBatch)
		if err != nil {
			if free != nil {
				free()
			}
			if isStatementConversionError(err) {
				continue
			}
			return expr, err
		}
		// The evaluator owns the witness even when admission fails.
		converted, ok, err := func() (*plan.Expr, bool, error) {
			defer free()
			if warned || vec == nil || vec.Length() == 0 || vec.IsConstNull() || vec.GetNulls().Contains(0) {
				return nil, false, nil
			}
			spelling, ok := numericComparisonWitness(vec)
			if !ok || !integerComparisonMappingIsExact(makeTypeByPlan2Expr(column), makeTypeByPlan2Expr(castColumn), spelling) {
				return nil, false, nil
			}
			_, exact, err := preparedComparisonExactIntegerExpr(builder.GetContext(), spelling, column.Typ)
			if err != nil || !exact {
				return nil, false, err
			}
			converted, err := makePlan2CastExpr(builder.GetContext(), DeepCopyExpr(peer), column.Typ)
			return converted, err == nil, err
		}()
		if err != nil {
			return expr, err
		}
		if !ok {
			continue
		}
		args := make([]*plan.Expr, 2)
		args[side], args[1-side] = DeepCopyExpr(column), converted
		name := canonicalRangeOp(&plan.Function{Func: fn.Func, Args: args})
		rewritten, err := BindFuncExprImplByPlanExpr(builder.GetContext(), name, []*plan.Expr{args[side], args[1-side]})
		return rewritten, err
	}
	return expr, nil
}

// Retain the existing value-dependent implicit DOUBLE/DECIMAL proof, while
// admitting explicit integer chains only through the full-domain proof above.
func preparedIntegerComparisonCastColumn(expr *plan.Expr) *plan.Expr {
	if column := integerComparisonCastColumn(expr); column != nil {
		return column
	}
	column := comparisonCastSource(expr)
	if isExplicitPreparedCast(expr) || column == nil || column.GetCol() == nil || !types.T(column.Typ.Id).IsInteger() {
		return nil
	}
	return column
}

// The comparison conversion must preserve the column domain independently of
// whether this execution's peer happens to produce an integer.
func integerComparisonMappingIsExact(column, domain types.Type, spelling string) bool {
	switch {
	case domain.Oid.IsInteger():
		return integerDomainFits(column.Oid, domain.Oid)
	case domain.Oid.IsDecimal():
		required, ok := function.InferNumericParameterType([]types.Type{column, domain}, nil)
		return ok && domain.Width >= required.Width && domain.Scale == required.Scale && domain.Oid.TypeLen() >= required.Oid.TypeLen()
	case domain.Oid.IsFloat():
		value, err := strconv.ParseFloat(spelling, 64)
		limit := float64((1 << 53) - 1)
		if domain.Oid == types.T_float32 {
			limit = (1 << 24) - 1
		}
		return err == nil && !math.IsNaN(value) && !math.IsInf(value, 0) && math.Trunc(value) == value && value >= -limit && value <= limit
	default:
		return false
	}
}

func numericComparisonWitness(vec *vector.Vector) (string, bool) {
	switch vec.GetType().Oid {
	case types.T_int8:
		return strconv.FormatInt(int64(vector.GetFixedAtNoTypeCheck[int8](vec, 0)), 10), true
	case types.T_int16:
		return strconv.FormatInt(int64(vector.GetFixedAtNoTypeCheck[int16](vec, 0)), 10), true
	case types.T_int32:
		return strconv.FormatInt(int64(vector.GetFixedAtNoTypeCheck[int32](vec, 0)), 10), true
	case types.T_int64:
		return strconv.FormatInt(vector.GetFixedAtNoTypeCheck[int64](vec, 0), 10), true
	case types.T_uint8:
		return strconv.FormatUint(uint64(vector.GetFixedAtNoTypeCheck[uint8](vec, 0)), 10), true
	case types.T_uint16:
		return strconv.FormatUint(uint64(vector.GetFixedAtNoTypeCheck[uint16](vec, 0)), 10), true
	case types.T_uint32:
		return strconv.FormatUint(uint64(vector.GetFixedAtNoTypeCheck[uint32](vec, 0)), 10), true
	case types.T_uint64:
		return strconv.FormatUint(vector.GetFixedAtNoTypeCheck[uint64](vec, 0), 10), true
	case types.T_float32:
		return strconv.FormatFloat(float64(vector.GetFixedAtNoTypeCheck[float32](vec, 0)), 'g', -1, 32), true
	case types.T_float64:
		return strconv.FormatFloat(vector.GetFixedAtNoTypeCheck[float64](vec, 0), 'g', -1, 64), true
	case types.T_decimal64:
		return vector.GetFixedAtNoTypeCheck[types.Decimal64](vec, 0).Format(vec.GetType().Scale), true
	case types.T_decimal128:
		return vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, 0).Format(vec.GetType().Scale), true
	case types.T_decimal256:
		return vector.GetFixedAtNoTypeCheck[types.Decimal256](vec, 0).Format(vec.GetType().Scale), true
	default:
		return "", false
	}
}

// collectCompositePartBlockFilters preserves zonemappable predicates on the
// physical columns that make up a composite primary/cluster key.  The regular
// filter rewrite replaces a useful equality/range prefix with one predicate on
// the hidden compound column.  That compound predicate is ideal for the read
// filter and sorted-key pruning, but ranges can additionally prune blocks with
// the zonemap of every constituent column.
type compositePartBlockFilter struct {
	original *plan.Expr
	copy     *plan.Expr
}

func (builder *QueryBuilder) collectCompositePartBlockFilters(nodeID int32, deferredOnly bool, points *compositePointCapture) (map[int32][]compositePartBlockFilter, bool) {
	var ret map[int32][]compositePartBlockFilter
	needsLate := false
	blockDisabled := builder.optimizerHints != nil && builder.optimizerHints.blockFilter == 2
	if blockDisabled && !deferredOnly && points == nil {
		return nil, false
	}
	visited := make(map[int32]struct{})
	var visit func(int32)
	visit = func(id int32) {
		if _, ok := visited[id]; ok {
			return
		}
		visited[id] = struct{}{}
		node := builder.qry.Nodes[id]
		if node.NodeType != plan.Node_TABLE_SCAN {
			for _, childID := range node.Children {
				visit(childID)
			}
			return
		}
		if points != nil {
			points.collect(builder, id, node)
		}

		if deferredOnly {
			if len(node.FilterList) == 0 || len(node.BindingTags) == 0 || node.TableDef.Pkey == nil || !compositeKeyFiltersNeedIndexSelection(node.TableDef) {
				return
			}
			needsLate = true
		} else if compositeKeyFiltersNeedIndexSelection(node.TableDef) && !hasCompoundKeyFilter(node.FilterList, node) {
			// Fresh deferred scans consume no component predicates in the early
			// phase. Snapshot them only at late lowering; preserve already-lowered
			// scans whose component predicates survive only in BlockFilterList.
			return
		}
		if blockDisabled {
			return
		}

		partCols := compositeKeyPartColumns(node.TableDef)
		if len(partCols) < 2 || len(node.BindingTags) == 0 {
			return
		}
		filters := make([]*plan.Expr, 0, len(node.FilterList)+len(node.BlockFilterList))
		filters = append(filters, node.FilterList...)
		// A high-cost/AP optimization can revisit an already rewritten scan.  In
		// that case the constituent predicates only survive in BlockFilterList;
		// preserve them before the next stats pass rebuilds that list.
		filters = append(filters, node.BlockFilterList...)
		for _, filter := range filters {
			if ExprIsZonemappable(builder.GetContext(), filter) &&
				exprOnlyReferencesColumns(filter, node.BindingTags[0], partCols) {
				if ret == nil {
					ret = make(map[int32][]compositePartBlockFilter)
				}
				ret[id] = append(ret[id], compositePartBlockFilter{original: filter, copy: DeepCopyExpr(filter)})
			}
		}
	}
	visit(nodeID)
	return ret, needsLate
}

func compositeKeyPartColumns(tableDef *plan.TableDef) map[int32]struct{} {
	if tableDef == nil {
		return nil
	}
	var parts []string
	if tableDef.ClusterBy != nil && util.JudgeIsCompositeClusterByColumn(tableDef.ClusterBy.Name) {
		parts = util.SplitCompositeClusterByColumnName(tableDef.ClusterBy.Name)
	} else if tableDef.Pkey != nil && len(tableDef.Pkey.Names) > 1 {
		parts = tableDef.Pkey.Names
	}
	if len(parts) < 2 {
		return nil
	}
	cols := make(map[int32]struct{}, len(parts))
	for _, part := range parts {
		if pos, ok := tableDef.Name2ColIndex[part]; ok {
			cols[pos] = struct{}{}
		}
	}
	return cols
}

// exprOnlyReferencesColumns accepts constants nested in the predicate but
// requires at least one column and rejects any column outside allowed.
func exprOnlyReferencesColumns(expr *plan.Expr, tableTag int32, allowed map[int32]struct{}) bool {
	found := false
	var visit func(*plan.Expr) bool
	visit = func(e *plan.Expr) bool {
		if e == nil {
			return true
		}
		switch impl := e.Expr.(type) {
		case *plan.Expr_Col:
			if impl.Col.RelPos != tableTag {
				return false
			}
			if _, ok := allowed[impl.Col.ColPos]; !ok {
				return false
			}
			found = true
			return true
		case *plan.Expr_F:
			for _, arg := range impl.F.Args {
				if !visit(arg) {
					return false
				}
			}
			return true
		case *plan.Expr_List:
			for _, item := range impl.List.List {
				if !visit(item) {
					return false
				}
			}
			return true
		case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_Raw,
			*plan.Expr_Vec, *plan.Expr_Max, *plan.Expr_T, *plan.Expr_Fold:
			return true
		default:
			return false
		}
	}
	return visit(expr) && found
}

func (builder *QueryBuilder) appendCompositePartBlockFilters(filters map[int32][]compositePartBlockFilter) {
	for nodeID, candidates := range filters {
		node := builder.qry.Nodes[nodeID]
		for _, candidate := range candidates {
			appendUniqueBlockFilter(node, candidate.copy, false)
		}
	}
}

func appendUniqueBlockFilter(node *plan.Node, filter *plan.Expr, copyFilter bool) {
	for _, existing := range node.BlockFilterList {
		if existing.GetCandidateFilter() == filter.GetCandidateFilter() && blockFilterEquivalent(existing, filter) {
			return
		}
	}
	if copyFilter {
		filter = DeepCopyExpr(filter)
	}
	node.BlockFilterList = append(node.BlockFilterList, filter)
}

// retainConsumedCompositePartBlockFilters keeps only predicates removed by the
// compound-key rewrite.  Predicates that remain in FilterList will be handled
// by the later date/LIKE rewrites and ReCalcNodeStats; re-appending their stale
// pre-rewrite form could disable the ranges fast compiler for the entire list.
func (builder *QueryBuilder) retainConsumedCompositePartBlockFilters(filters map[int32][]compositePartBlockFilter) {
	for nodeID, candidates := range filters {
		node := builder.qry.Nodes[nodeID]
		remaining := node.FilterList
		if !hasCompoundKeyFilter(remaining, node) {
			delete(filters, nodeID)
			continue
		}
		partCols := compositeKeyPartColumns(node.TableDef)
		tableTag := node.BindingTags[0]
		kept := candidates[:0]
		for _, candidate := range candidates {
			stillPresent := false
			for _, filter := range remaining {
				if candidate.original == filter && exprOnlyReferencesColumns(filter, tableTag, partCols) {
					stillPresent = true
					break
				}
			}
			if !stillPresent {
				kept = append(kept, candidate)
			}
		}
		if len(kept) == 0 {
			delete(filters, nodeID)
		} else {
			filters[nodeID] = kept
		}
	}
}

func hasCompoundKeyFilter(filters []*plan.Expr, node *plan.Node) bool {
	if node.TableDef == nil || len(node.BindingTags) == 0 {
		return false
	}
	compoundPos, ok := compoundKeyColumn(node.TableDef)
	if !ok {
		return false
	}
	allowed := map[int32]struct{}{compoundPos: {}}
	for _, filter := range filters {
		if exprOnlyReferencesColumns(filter, node.BindingTags[0], allowed) {
			return true
		}
	}
	return false
}

func compoundKeyColumn(tableDef *plan.TableDef) (int32, bool) {
	if tableDef == nil {
		return 0, false
	}
	compoundName := ""
	if tableDef.ClusterBy != nil && util.JudgeIsCompositeClusterByColumn(tableDef.ClusterBy.Name) {
		compoundName = tableDef.ClusterBy.Name
	} else if tableDef.Pkey != nil && len(tableDef.Pkey.Names) > 1 {
		compoundName = tableDef.Pkey.PkeyColName
	}
	if compoundName == "" {
		return 0, false
	}
	pos, ok := tableDef.Name2ColIndex[compoundName]
	return pos, ok
}

// appendCompoundKeyBlockFilters keeps the generated compound predicate in the
// block-pruning set even when estimates are unavailable or selectivity rounds
// to one.  Compound-key filters are sort-key predicates and use the ranges fast
// path, so skipping them loses the cheapest pruning opportunity.
func (builder *QueryBuilder) appendCompoundKeyBlockFilters(nodeID int32) {
	if builder.optimizerHints != nil && builder.optimizerHints.blockFilter == 2 {
		return
	}
	visited := make(map[int32]struct{})
	var visit func(int32)
	visit = func(id int32) {
		if _, ok := visited[id]; ok {
			return
		}
		visited[id] = struct{}{}
		node := builder.qry.Nodes[id]
		if node.NodeType != plan.Node_TABLE_SCAN {
			for _, childID := range node.Children {
				visit(childID)
			}
			return
		}
		if node.TableDef == nil || len(node.BindingTags) == 0 {
			return
		}
		compoundPos, ok := compoundKeyColumn(node.TableDef)
		if !ok {
			return
		}
		allowed := map[int32]struct{}{compoundPos: {}}
		var leadingPos int32 = -1
		if node.TableDef.ClusterBy != nil && util.JudgeIsCompositeClusterByColumn(node.TableDef.ClusterBy.Name) {
			parts := util.SplitCompositeClusterByColumnName(node.TableDef.ClusterBy.Name)
			if len(parts) > 0 {
				if pos, found := node.TableDef.Name2ColIndex[parts[0]]; found {
					leadingPos = pos
				}
			}
		} else if node.TableDef.Pkey != nil && len(node.TableDef.Pkey.Names) > 1 {
			if pos, found := node.TableDef.Name2ColIndex[node.TableDef.Pkey.Names[0]]; found {
				leadingPos = pos
			}
		}
		for _, filter := range node.FilterList {
			zonemappable := ExprIsZonemappable(builder.GetContext(), filter)
			if leadingPos >= 0 && zonemappable {
				if prefix := builder.leadingCompositeRangeBlockFilter(filter, node.TableDef, node.BindingTags[0], leadingPos, compoundPos); prefix != nil {
					appendUniqueBlockFilter(node, prefix, false)
				}
			}
			if !zonemappable || !exprOnlyReferencesColumns(filter, node.BindingTags[0], allowed) {
				continue
			}
			appendUniqueBlockFilter(node, filter, true)
		}
	}
	visit(nodeID)
}

// leadingCompositeRangeBlockFilter adds an object-pruning predicate without
// replacing the SQL row predicate. In particular, NULL and unsupported bound
// types must continue through the ordinary row comparison.
func (builder *QueryBuilder) leadingCompositeRangeBlockFilter(filter *plan.Expr, tableDef *plan.TableDef, tag, leadingPos, compoundPos int32) *plan.Expr {
	fn := filter.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) < 2 || fn.Args[0] == nil {
		return nil
	}
	op := fn.Func.ObjName
	col := fn.Args[0]
	if op == "<" || op == "<=" || op == ">" || op == ">=" {
		op = canonicalRangeOp(fn)
		if fn.Args[0].GetCol() == nil && len(fn.Args) == 2 {
			col = fn.Args[1]
		}
	}
	if col.GetCol() == nil || col.GetCol().RelPos != tag || col.GetCol().ColPos != leadingPos ||
		!compositeRangeOrderPreserving(types.T(col.Typ.Id)) {
		return nil
	}
	boundCompatible := func(bound *plan.Expr) bool {
		if bound == nil {
			return false
		}
		if lit := stripConstLiteralCasts(bound).GetLit(); lit != nil && lit.Isnull {
			return false
		}
		// DATETIME comparison and SERIAL both use the raw microsecond value.
		return isRuntimeConstExpr(bound) && bound.Typ.Id == col.Typ.Id &&
			(bound.Typ.Scale == col.Typ.Scale || types.T(col.Typ.Id) == types.T_datetime)
	}
	key := plan.NewColExpr(tableDef.Cols[compoundPos].Typ, tag, compoundPos, tableDef.Cols[compoundPos].Name)
	serial := func(bound *plan.Expr) *plan.Expr {
		ret, ok := builder.bindCompositeKeySerial([]*plan.Expr{bound})
		if !ok {
			return nil
		}
		return ret
	}
	var name string
	var args []*plan.Expr
	switch op {
	case "between", "in_range":
		if (op == "between" && len(fn.Args) != 3) ||
			(op == "in_range" && len(fn.Args) != 4) {
			return nil
		}
		if !boundCompatible(fn.Args[1]) || !boundCompatible(fn.Args[2]) {
			return nil
		}
		lower, upper := serial(fn.Args[1]), serial(fn.Args[2])
		if lower == nil || upper == nil {
			return nil
		}
		name = "prefix_between"
		args = []*plan.Expr{key, lower, upper}
		if op == "in_range" {
			if fn.Args[3] == nil || !isRuntimeConstExpr(fn.Args[3]) {
				return nil
			}
			name = "prefix_in_range"
			args = append(args, fn.Args[3])
		}
	case "<", "<=", ">", ">=":
		boundExpr := rangeFilterConstValue(fn)
		if len(fn.Args) != 2 || !boundCompatible(boundExpr) {
			return nil
		}
		bound := serial(boundExpr)
		if bound == nil {
			return nil
		}
		empty := makePlan2StringConstExprWithType("")
		empty.Typ.Id = int32(types.T_varchar)
		var flag byte
		if op == "<" || op == "<=" {
			args = []*plan.Expr{key, empty, bound}
			if op == "<" {
				flag = 2
			}
		} else {
			args = []*plan.Expr{key, bound, empty}
			if op == ">" {
				flag = 1
			}
		}
		name = "prefix_in_range"
		args = append(args, makePlan2Uint8ConstExprWithType(flag))
	default:
		return nil
	}
	ret, ok := builder.bindCompositeKeyPredicate(name, args...)
	if !ok {
		return nil
	}
	return ret
}

func compositeRangeOrderPreserving(oid types.T) bool {
	switch oid {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_date, types.T_time, types.T_datetime, types.T_timestamp,
		types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return true
	}
	return false
}

func existingCompositeBlockFilters(node *plan.Node) []*plan.Expr {
	if node.TableDef == nil || len(node.BindingTags) == 0 {
		return nil
	}
	allowed := compositeKeyPartColumns(node.TableDef)
	if compoundPos, ok := compoundKeyColumn(node.TableDef); ok && allowed != nil {
		allowed[compoundPos] = struct{}{}
	}
	ret := node.BlockFilterList[:0]
	for _, filter := range node.BlockFilterList {
		if filter.GetCandidateFilter() ||
			(allowed != nil && exprOnlyReferencesColumns(filter, node.BindingTags[0], allowed)) {
			// calcScanStats replaces BlockFilterList at the end of the pass and
			// does not mutate preserved entries. Transfer the already-independent
			// block-filter expression instead of deep-copying it on every stats
			// recalculation; the initial FilterList boundary is still copied.
			ret = append(ret, filter)
		}
	}
	return ret
}

func blockFilterEquivalent(left, right *plan.Expr) bool {
	return exprStructuralEqual(left, right)
}

// blockFilterSemanticallyEquivalent handles the two representation changes a
// block predicate can undergo between stats passes: constant IN lists are
// folded into vectors, and logical expressions can be flattened. Keep this
// deliberately narrower than general expression equivalence so deduplication
// can never discard two different range predicates on the same column.
func blockFilterSemanticallyEquivalent(left, right *plan.Expr) bool {
	if exprStructuralEqual(left, right) {
		return true
	}
	if left == nil || right == nil {
		return false
	}
	leftFn, rightFn := left.GetF(), right.GetF()
	if leftFn == nil || rightFn == nil || leftFn.Func == nil || rightFn.Func == nil ||
		leftFn.Func.ObjName != rightFn.Func.ObjName {
		return false
	}

	switch leftFn.Func.ObjName {
	case "and", "or":
		var leftArgs, rightArgs []*plan.Expr
		flattenLogicalExpressions(left, leftFn.Func.ObjName, &leftArgs)
		flattenLogicalExpressions(right, rightFn.Func.ObjName, &rightArgs)
		if len(leftArgs) != len(rightArgs) {
			return false
		}
		// Flattening preserves operand order. Comparing positionally keeps this
		// linear for large OR trees and avoids a matched-object allocation.
		for i := range leftArgs {
			if !blockFilterSemanticallyEquivalent(leftArgs[i], rightArgs[i]) {
				return false
			}
		}
		return true
	case "in", "not_in", "prefix_in":
		if len(leftFn.Args) != 2 || len(rightFn.Args) != 2 ||
			!exprStructuralEqual(leftFn.Args[0], rightFn.Args[0]) {
			return false
		}
		return blockFilterConstantSetsEqual(leftFn.Args[1], rightFn.Args[1])
	default:
		return false
	}
}

func blockFilterConstantSetsEqual(left, right *plan.Expr) bool {
	// Build value maps only after structural equality failed. The one-time O(n)
	// comparison is cheaper than retaining an O(n) IN predicate for every block.
	leftSet, ok := blockFilterConstantSet(left)
	if !ok {
		return false
	}
	rightSet, ok := blockFilterConstantSet(right)
	if !ok || len(leftSet) != len(rightSet) {
		return false
	}
	for key := range leftSet {
		if _, ok = rightSet[key]; !ok {
			return false
		}
	}
	return true
}

func blockFilterConstantSet(expr *plan.Expr) (map[string]struct{}, bool) {
	if expr == nil {
		return nil, false
	}
	if list := expr.GetList(); list != nil {
		ret := make(map[string]struct{}, len(list.List))
		for _, item := range list.List {
			lit, typ, ok := blockFilterConstLiteral(item)
			if !ok {
				return nil, false
			}
			key, ok := blockFilterLiteralKey(lit, typ)
			if !ok {
				return nil, false
			}
			ret[key] = struct{}{}
		}
		return ret, true
	}

	return blockFilterConstantVectorSet(expr.GetVec())
}

func blockFilterConstantVectorSet(literalVec *plan.LiteralVec) (ret map[string]struct{}, ok bool) {
	defer func() {
		if recover() != nil {
			ret = nil
			ok = false
		}
	}()

	vec, physicalLength, ok := decodeLiteralVec(literalVec)
	if !ok {
		return nil, false
	}
	typ := plan.Type{
		Id:               int32(vec.GetType().Oid),
		Scale:            vec.GetType().Scale,
		Width:            vec.GetType().Width,
		Charset:          uint32(vec.GetType().Charset),
		CollationVersion: uint32(vec.GetType().CollationVersion),
	}
	if physicalLength == 0 {
		return make(map[string]struct{}), true
	}
	ret = make(map[string]struct{}, physicalLength)
	for i := 0; i < physicalLength; i++ {
		lit := rule.GetConstantValue(&vec, true, uint64(i), types.StringSource(literalVec.StringSource))
		key, ok := blockFilterLiteralKey(lit, typ)
		if !ok {
			return nil, false
		}
		ret[key] = struct{}{}
	}
	return ret, true
}

// inRHSValues returns the individual constants represented by an IN RHS.
// Constant folding changes Expr_List into Expr_Vec, but composite-key rewrites
// need individual values to serialize each compound key. A serialized vector
// must match the comparison column's type: its payload type is executable data,
// so accepting inconsistent plan metadata could encode a different compound key.
func inRHSValues(expr *plan.Expr, expectedType plan.Type) (values []*plan.Expr, ok bool) {
	return materializeInRHSValues(expr, &expectedType)
}

func materializeInRHSValues(expr *plan.Expr, expectedType *plan.Type) (values []*plan.Expr, ok bool) {
	if expr == nil {
		return nil, false
	}
	if list := expr.GetList(); list != nil {
		return list.List, true
	}

	defer func() {
		if recover() != nil {
			values = nil
			ok = false
		}
	}()

	vec, physicalLength, ok := decodeLiteralVec(expr.GetVec())
	if !ok {
		return nil, false
	}
	// Composite-key callers require the packed values to match their column.
	// Execute-time IN rebinding has no fixed element type; use the vector's own.
	if expectedType != nil && !literalVecMatchesType(vec.GetType(), *expectedType) {
		return nil, false
	}

	typ := makePlan2Type(vec.GetType())
	values = make([]*plan.Expr, physicalLength)
	for i := range physicalLength {
		lit := rule.GetConstantValue(&vec, true, uint64(i), types.StringSource(expr.GetVec().StringSource))
		if lit == nil {
			return nil, false
		}
		// LiteralVec provenance is container-level. Conservatively restore it
		// on every materialized value so subsequent composite-key rewrites
		// cannot expose an encoded member or lose a protocol requirement after
		// vector-to-literal conversion.
		lit.IsSerialized = expr.GetVec().IsSerialized
		lit.DecimalLiteralRequiresV82 = expr.GetVec().DecimalLiteralRequiresV82
		literalTyp := typ
		literalTyp.NotNullable = !lit.Isnull
		values[i] = &plan.Expr{
			Typ:  literalTyp,
			Expr: &plan.Expr_Lit{Lit: lit},
		}
	}
	return values, true
}

func literalVecMatchesType(vecType *types.Type, expectedType plan.Type) bool {
	return vecType != nil &&
		int32(vecType.Oid) == expectedType.Id &&
		vecType.Width == expectedType.Width &&
		vecType.Scale == expectedType.Scale
}

// decodeLiteralVec validates the minimum structural invariants needed before
// reading a serialized literal vector. Checked UnmarshalBinary validates its
// framing and payload; the planner additionally checks logical length and
// provenance before using the no-copy vector or materializing its members.
func decodeLiteralVec(literalVec *plan.LiteralVec) (vec vector.Vector, physicalLength int, ok bool) {
	if literalVec == nil || literalVec.Len < 0 {
		return vector.Vector{}, 0, false
	}
	if err := vec.UnmarshalBinary(literalVec.Data); err != nil || int64(vec.Length()) != int64(literalVec.Len) {
		return vector.Vector{}, 0, false
	}
	// LiteralVec.Data is the stable Vector payload; the container-level source
	// lives on the LiteralVec. Validate it before callers materialize literals.
	if literalVec.StringSource > uint32(types.StringSourceCOMStmt) {
		return vector.Vector{}, 0, false
	}

	physicalLength = vec.Length()
	if vec.IsConst() && physicalLength > 0 {
		// A const vector stores one physical value for every logical row. IN has
		// set semantics, so one value is sufficient for the compound predicate.
		return vec, 1, true
	}
	if physicalLength == 0 {
		return vec, 0, true
	}

	typeSize := vec.GetType().TypeSize()
	if typeSize <= 0 || physicalLength > len(vec.GetData())/typeSize {
		return vector.Vector{}, 0, false
	}
	return vec, physicalLength, true
}

func blockFilterConstLiteral(expr *plan.Expr) (*plan.Literal, plan.Type, bool) {
	if expr == nil {
		return nil, plan.Type{}, false
	}
	effectiveTyp := expr.Typ
	for {
		if lit := expr.GetLit(); lit != nil {
			return lit, effectiveTyp, true
		}
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || fn.Func.ObjName != "cast" || len(fn.Args) == 0 {
			return nil, plan.Type{}, false
		}
		expr = fn.Args[0]
	}
}

func blockFilterLiteralKey(lit *plan.Literal, typ plan.Type) (string, bool) {
	if lit == nil {
		return "", false
	}
	// IsSerialized and StringSource do not change the value set tested by a
	// block filter. Normalize both only at this specialized value-comparison
	// boundary; general expression identity must continue to preserve source.
	// The normalized-spelling decimal provenance marker is equally inert for
	// the tested value set and is normalized here for the same reason. The
	// retained Literal.Src decides value identity the same way it does for
	// the domain key: a statically evaluable source is normalized out, and
	// an execution-dependent source declines the comparison.
	lit = literalForExecutableIdentity(typ, lit)
	if normalized, ok := literalDomainValueIdentity(lit); ok {
		lit = normalized
	} else {
		return "", false
	}
	if lit.StringSource != 0 {
		literalCopy := *lit
		literalCopy.StringSource = 0
		lit = &literalCopy
	}
	if lit.DecimalLiteralRequiresV82 {
		literalCopy := *lit
		literalCopy.DecimalLiteralRequiresV82 = false
		lit = &literalCopy
	}
	if canonical, ok := sqlEqualFloat32ScaledLiteral(typ, lit); ok {
		lit = canonical
	}
	typ = literalSemanticKeyType(typ)
	litBytes, err := lit.Marshal()
	if err != nil {
		return "", false
	}
	key := make([]byte, 12+len(litBytes))
	key[0] = byte(typ.Id)
	key[1] = byte(typ.Id >> 8)
	key[2] = byte(typ.Id >> 16)
	key[3] = byte(typ.Id >> 24)
	key[4] = byte(typ.Scale)
	key[5] = byte(typ.Scale >> 8)
	key[6] = byte(typ.Scale >> 16)
	key[7] = byte(typ.Scale >> 24)
	key[8] = byte(typ.Width)
	key[9] = byte(typ.Width >> 8)
	key[10] = byte(typ.Width >> 16)
	key[11] = byte(typ.Width >> 24)
	copy(key[12:], litBytes)
	return string(key), true
}

// blockFilterSemanticHash buckets expressions that can be equal under
// blockFilterSemanticallyEquivalent. Collisions are resolved with that exact
// comparison. Unsupported expression forms retain their structural hash.
func blockFilterSemanticHash(expr *plan.Expr) uint64 {
	h := fnv.New64a()
	hashBlockFilterSemanticInto(h, expr)
	return h.Sum64()
}

func hashBlockFilterSemanticInto(h writeByter, expr *plan.Expr) {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		writeByte(h, 0)
		writeUint64(h, exprStructuralHash(expr))
		return
	}

	switch fn.Func.ObjName {
	case "and", "or":
		writeByte(h, 1)
		writeString(h, fn.Func.ObjName)
		var args []*plan.Expr
		flattenLogicalExpressions(expr, fn.Func.ObjName, &args)
		writeUint64(h, uint64(len(args)))
		for _, arg := range args {
			hashBlockFilterSemanticInto(h, arg)
		}
	case "in", "not_in", "prefix_in":
		if len(fn.Args) != 2 {
			writeByte(h, 0)
			writeUint64(h, exprStructuralHash(expr))
			return
		}
		set, ok := blockFilterConstantSet(fn.Args[1])
		if !ok {
			writeByte(h, 0)
			writeUint64(h, exprStructuralHash(expr))
			return
		}
		writeByte(h, 2)
		writeString(h, fn.Func.ObjName)
		writeUint64(h, exprStructuralHash(fn.Args[0]))
		writeUint64(h, uint64(len(set)))
		// Two order-independent accumulators keep key construction linear. A
		// collision only adds an exact comparison; it cannot remove a filter.
		var xor, sum uint64
		for value := range set {
			valueHash := hashString(value)
			xor ^= valueHash
			sum += valueHash
		}
		writeUint64(h, xor)
		writeUint64(h, sum)
	default:
		writeByte(h, 0)
		writeUint64(h, exprStructuralHash(expr))
	}
}

func deduplicateBlockFilterList(filters []*plan.Expr) []*plan.Expr {
	if len(filters) < 2 {
		return filters
	}
	originalLength := len(filters)
	unique := filters[:0]
	buckets := make(map[uint64][]*plan.Expr, len(filters))
	for _, filter := range filters {
		hash := blockFilterSemanticHash(filter)
		duplicate := false
		for _, existing := range buckets[hash] {
			if existing.GetCandidateFilter() == filter.GetCandidateFilter() &&
				((filter.GetCandidateFilter() && blockFilterEquivalent(existing, filter)) ||
					(!filter.GetCandidateFilter() && blockFilterSemanticallyEquivalent(existing, filter))) {
				duplicate = true
				break
			}
		}
		if duplicate {
			continue
		}
		unique = append(unique, filter)
		buckets[hash] = append(buckets[hash], filter)
	}
	clear(filters[len(unique):originalLength])
	return unique
}

func (builder *QueryBuilder) deduplicateBlockFilters(nodeID int32) {
	visited := make(map[int32]struct{})
	var visit func(int32)
	visit = func(id int32) {
		if _, ok := visited[id]; ok {
			return
		}
		visited[id] = struct{}{}
		node := builder.qry.Nodes[id]
		for _, childID := range node.Children {
			visit(childID)
		}
		if len(node.BlockFilterList) < 2 {
			return
		}
		node.BlockFilterList = deduplicateBlockFilterList(node.BlockFilterList)
	}
	visit(nodeID)
}

func (builder *QueryBuilder) rewriteInDomainNotInFilters(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	if node.NodeType != plan.Node_TABLE_SCAN {
		for _, childID := range node.Children {
			builder.rewriteInDomainNotInFilters(childID)
		}
		return
	}
	if len(node.FilterList) == 0 {
		return
	}

	node.FilterList = builder.normalizeColumnDomain(node.FilterList)
}

type domainKind int

const (
	domainOther domainKind = iota
	domainPointIn
	domainPointOut
	domainBetween
	domainIsNull
	domainIsNotNull
)

type orderedValueSet struct {
	keys   map[string]int
	values []*plan.Expr
}

func newOrderedValueSet() *orderedValueSet {
	return &orderedValueSet{keys: make(map[string]int)}
}

func (s *orderedValueSet) add(key string, value *plan.Expr) {
	if _, ok := s.keys[key]; ok {
		return
	}
	s.keys[key] = len(s.values)
	s.values = append(s.values, value)
}

func (s *orderedValueSet) intersect(other map[string]struct{}) *orderedValueSet {
	result := newOrderedValueSet()
	for _, value := range s.values {
		key, ok := constLiteralKey(value)
		if !ok {
			continue
		}
		if _, hit := other[key]; hit {
			result.add(key, value)
		}
	}
	return result
}

func (s *orderedValueSet) difference(other map[string]struct{}) []*plan.Expr {
	diff := make([]*plan.Expr, 0, len(s.values))
	for _, value := range s.values {
		key, ok := constLiteralKey(value)
		if !ok {
			return nil
		}
		if _, excluded := other[key]; excluded {
			continue
		}
		diff = append(diff, DeepCopyExpr(value))
	}
	return diff
}

func (s *orderedValueSet) keySet() map[string]struct{} {
	out := make(map[string]struct{}, len(s.keys))
	for k := range s.keys {
		out[k] = struct{}{}
	}
	return out
}

type columnDomain struct {
	colExpr       *plan.Expr
	pointsIn      *orderedValueSet
	pointsInInit  bool
	pointsInIdxs  []int
	pointsOut     *orderedValueSet
	pointsOutIdxs []int
	hasRange      bool
	isNullSeen    bool
}

func (builder *QueryBuilder) normalizeColumnDomain(filters []*plan.Expr) []*plan.Expr {
	var conjuncts []*plan.Expr
	for _, filter := range filters {
		flattenLogicalExpressions(filter, "and", &conjuncts)
	}

	kinds := make([]domainKind, len(conjuncts))
	domains := make(map[[2]int32]*columnDomain)
	for idx, conjunct := range conjuncts {
		col, kind, vs := classifyDomainConjunct(conjunct)
		kinds[idx] = kind
		if col == nil || kind == domainOther {
			continue
		}
		ref := col.GetCol()
		key := [2]int32{ref.RelPos, ref.ColPos}
		domain := domains[key]
		if domain == nil {
			domain = &columnDomain{colExpr: DeepCopyExpr(col)}
			domains[key] = domain
		}
		switch kind {
		case domainPointIn:
			if !domain.pointsInInit {
				domain.pointsIn = newOrderedValueSet()
				for _, v := range vs {
					k, _ := constLiteralKey(v)
					domain.pointsIn.add(k, DeepCopyExpr(v))
				}
				domain.pointsInInit = true
			} else {
				incoming := make(map[string]struct{}, len(vs))
				for _, v := range vs {
					k, _ := constLiteralKey(v)
					incoming[k] = struct{}{}
				}
				domain.pointsIn = domain.pointsIn.intersect(incoming)
			}
			domain.pointsInIdxs = append(domain.pointsInIdxs, idx)
		case domainPointOut:
			if domain.pointsOut == nil {
				domain.pointsOut = newOrderedValueSet()
			}
			for _, v := range vs {
				k, _ := constLiteralKey(v)
				domain.pointsOut.add(k, DeepCopyExpr(v))
			}
			domain.pointsOutIdxs = append(domain.pointsOutIdxs, idx)
		case domainBetween:
			domain.hasRange = true
		case domainIsNull:
			domain.isNullSeen = true
		}
	}

	toDrop := make(map[int]struct{})
	appended := make([]*plan.Expr, 0, len(domains))
	changed := false

	for _, domain := range domains {
		if domain.isNullSeen && domain.pointsInInit {
			return []*plan.Expr{MakeFalseExpr()}
		}
		if !domain.pointsInInit {
			continue
		}
		// A same-column range only bypasses the point-domain merging below; it
		// cannot resurrect a point domain that already proves the conjuncts
		// match no row. Decide satisfiability before that bypass, or a
		// surviving between keeps contradictory equalities unfolded.
		if domain.pointsIn.keys != nil && len(domain.pointsIn.values) == 0 {
			return []*plan.Expr{MakeFalseExpr()}
		}
		if domain.pointsOut != nil {
			excluded := domain.pointsIn.difference(domain.pointsOut.keySet())
			if excluded != nil && len(excluded) == 0 {
				return []*plan.Expr{MakeFalseExpr()}
			}
		}
		if domain.hasRange {
			continue
		}

		col := domain.colExpr
		var outKeys map[string]struct{}
		if domain.pointsOut != nil {
			outKeys = domain.pointsOut.keySet()
		}

		mergePointsIn := len(domain.pointsInIdxs) > 1
		if outKeys == nil && !mergePointsIn {
			continue
		}

		keep := domain.pointsIn.difference(outKeys)
		if keep == nil {
			continue
		}

		for _, i := range domain.pointsInIdxs {
			toDrop[i] = struct{}{}
		}
		for _, i := range domain.pointsOutIdxs {
			toDrop[i] = struct{}{}
		}

		newExpr, err := buildColumnDomainExpr(builder.GetContext(), col, keep)
		if err != nil {
			for _, i := range domain.pointsInIdxs {
				delete(toDrop, i)
			}
			for _, i := range domain.pointsOutIdxs {
				delete(toDrop, i)
			}
			continue
		}
		appended = append(appended, newExpr)
		changed = true
	}

	// Propagate domains into non-domain conjuncts (OR branches, inner NOTs).
	inheritedDomains := make(map[[2]int32]*inFilterDomain)
	for key, domain := range domains {
		if !domain.pointsInInit || domain.pointsIn == nil || len(domain.pointsIn.values) == 0 {
			continue
		}
		inheritedDomains[key] = &inFilterDomain{
			colExpr: DeepCopyExpr(domain.colExpr),
			values:  append([]*plan.Expr{}, domain.pointsIn.values...),
		}
	}
	propagatedChanged := false
	for idx, conjunct := range conjuncts {
		if _, drop := toDrop[idx]; drop {
			continue
		}
		if kinds[idx] != domainOther {
			continue
		}
		rewritten, rewritten2 := builder.rewriteExprByInDomains(conjunct, inheritedDomains)
		if rewritten2 {
			conjuncts[idx] = rewritten
			changed = true
			propagatedChanged = true
		}
	}

	if !changed {
		return filters
	}

	newFilters := make([]*plan.Expr, 0, len(conjuncts)+len(appended)-len(toDrop))
	for idx, conjunct := range conjuncts {
		if _, drop := toDrop[idx]; drop {
			continue
		}
		newFilters = append(newFilters, conjunct)
	}
	newFilters = append(newFilters, appended...)
	if len(newFilters) == 0 {
		return []*plan.Expr{makePlan2BoolConstExprWithType(true)}
	}
	if propagatedChanged {
		return builder.normalizeColumnDomain(newFilters)
	}
	return newFilters
}

// foldContradictedScanFilters replaces the filters of a scan that keep no row
// by FALSE, so that it reads nothing (see columnEqualityContradicted). It runs
// after join ordering, which pushes deduced column equalities onto scans.
func (builder *QueryBuilder) foldContradictedScanFilters(nodeID int32) {
	node := builder.qry.Nodes[nodeID]
	for _, child := range node.Children {
		builder.foldContradictedScanFilters(child)
	}
	if node.NodeType != plan.Node_TABLE_SCAN || len(node.FilterList) == 0 {
		return
	}
	if columnEqualityContradicted(node.FilterList) {
		node.FilterList = []*plan.Expr{MakeFalseExpr()}
	}
}

// columnEqualityContradicted reports conjuncts x = y and x <> y on the same two
// columns of one type: no row satisfies both, and a NULL fails x = y. A join
// that equates two columns of one table with a third, such as v.id = e.src
// and v.id = e.dst, gives that table's scan e.src = e.dst; a predicate
// e.src <> e.dst beside it then keeps no row, and the scan reads nothing.
// Filters are walked through AND in place; only column-vs-column (in)equalities
// are recorded, so a scan without one allocates nothing.
func columnEqualityContradicted(filters []*plan.Expr) bool {
	var seen columnEqualities
	for _, filter := range filters {
		if seen.contradicted(filter) {
			return true
		}
	}
	return false
}

type columnPair [4]int32

type columnEqualities struct {
	equal, unequal []columnPair
}

func (s *columnEqualities) contradicted(expr *plan.Expr) bool {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return false
	}
	if fn.Func.ObjName == "and" {
		for _, arg := range fn.Args {
			if s.contradicted(arg) {
				return true
			}
		}
		return false
	}
	if len(fn.Args) != 2 {
		return false
	}
	left, right := fn.Args[0].GetCol(), fn.Args[1].GetCol()
	if left == nil || right == nil || fn.Args[0].Typ.Id != fn.Args[1].Typ.Id || fn.Args[0].Typ.Scale != fn.Args[1].Typ.Scale {
		return false
	}
	pair := columnPair{left.RelPos, left.ColPos, right.RelPos, right.ColPos}
	if pair[0] > pair[2] || pair[0] == pair[2] && pair[1] > pair[3] {
		pair = columnPair{right.RelPos, right.ColPos, left.RelPos, left.ColPos}
	}
	switch fn.Func.ObjName {
	case "=":
		if slices.Contains(s.unequal, pair) {
			return true
		}
		s.equal = append(s.equal, pair)
	case "<>", "!=":
		if slices.Contains(s.equal, pair) {
			return true
		}
		s.unequal = append(s.unequal, pair)
	}
	return false
}

// inFilterDomain carries a column's constant IN set for propagation into
// OR branches or nested NOT expressions.
type inFilterDomain struct {
	colExpr *plan.Expr
	values  []*plan.Expr
}

type domainFilterOperand struct {
	colExpr *plan.Expr
	relPos  int32
	colPos  int32
	castTyp plan.Type
	hasCast bool
}

// rewriteExprByInDomains preserves the set of rows accepted by a scan filter.
// Descend only through positive AND/OR contexts: other operators can observe
// the difference between UNKNOWN and FALSE produced by an empty intersection.
func (builder *QueryBuilder) rewriteExprByInDomains(
	expr *plan.Expr,
	domains map[[2]int32]*inFilterDomain,
) (*plan.Expr, bool) {
	fn := expr.GetF()
	if fn == nil {
		return expr, false
	}

	switch fn.Func.ObjName {
	case "in":
		if rewritten := builder.rewriteInFuncByDomains(expr, domains); rewritten != nil {
			return rewritten, true
		}
		return expr, false
	case "=":
		if rewritten := builder.rewriteEqualByDomains(expr, domains); rewritten != nil {
			return rewritten, true
		}
		return expr, false
	case "not":
		if len(fn.Args) != 1 {
			return expr, false
		}
		if rewritten := builder.rewriteNotInByDomains(fn.Args[0], domains); rewritten != nil {
			return rewritten, true
		}
		return expr, false
	case "not_in":
		if rewritten := builder.rewriteNotInFuncByDomains(expr, domains); rewritten != nil {
			return rewritten, true
		}
		return expr, false
	case "!=", "<>":
		if rewritten := builder.rewriteNotEqualByDomains(expr, domains); rewritten != nil {
			return rewritten, true
		}
		return expr, false
	case "and", "or":
		// Process the entire component once, rather than flattening and
		// rebinding every prefix of a left-associated logical tree.
		op := fn.Func.ObjName
		leaves := collectInDomainLogicalLeaves(expr, op)
		parts := make([]*plan.Expr, 0, len(leaves))
		anyChanged := false
		for _, leaf := range leaves {
			newArg, changed := builder.rewriteExprByInDomains(leaf.expr, domains)
			if changed {
				// Keep successful child rewrites in the original topology so
				// a failed merge/rebind can return a valid fallback expression.
				leaf.parent.Args[leaf.index] = newArg
				anyChanged = true
			}
			// A rewrite can generate a new component of the same kind.
			if newFn := newArg.GetF(); newFn != nil && newFn.Func.ObjName == op {
				for _, generated := range collectInDomainLogicalLeaves(newArg, op) {
					parts = append(parts, generated.expr)
				}
			} else {
				parts = append(parts, newArg)
			}
		}
		var newExpr *plan.Expr
		var changed bool
		if op == "and" {
			newExpr, changed = builder.mergeInsInAnd(expr, parts)
		} else {
			newExpr, changed = builder.mergeEqualsInOr(expr, parts)
		}
		return newExpr, anyChanged || changed
	default:
		return expr, false
	}
}

type inDomainLogicalLeaf struct {
	expr   *plan.Expr
	parent *plan.Function
	index  int
}

// collectInDomainLogicalLeaves walks a maximal component in input order.
// Parent slots preserve child rewrites if reconstruction fails.
func collectInDomainLogicalLeaves(expr *plan.Expr, op string) []inDomainLogicalLeaf {
	stack := []inDomainLogicalLeaf{{expr: expr}}
	leaves := make([]inDomainLogicalLeaf, 0, 4)
	for len(stack) > 0 {
		last := len(stack) - 1
		item := stack[last]
		stack = stack[:last]
		fn := item.expr.GetF()
		if fn == nil || fn.Func.ObjName != op {
			leaves = append(leaves, item)
			continue
		}
		for i := len(fn.Args) - 1; i >= 0; i-- {
			stack = append(stack, inDomainLogicalLeaf{expr: fn.Args[i], parent: fn, index: i})
		}
	}
	return leaves
}

func (builder *QueryBuilder) rewriteNotInByDomains(
	inExpr *plan.Expr,
	domains map[[2]int32]*inFilterDomain,
) *plan.Expr {
	operand, listValues, ok := extractInListFilterForDomain(inExpr)
	if !ok {
		return nil
	}
	domain := domains[[2]int32{operand.relPos, operand.colPos}]
	if domain == nil {
		return nil
	}
	return builder.buildDomainDifferenceExpr(domain, listValues, operand)
}

func (builder *QueryBuilder) rewriteInFuncByDomains(
	inExpr *plan.Expr,
	domains map[[2]int32]*inFilterDomain,
) *plan.Expr {
	operand, listValues, ok := extractInListFilterForDomain(inExpr)
	if !ok {
		return nil
	}
	if !operand.hasCast {
		return nil
	}
	domain := domains[[2]int32{operand.relPos, operand.colPos}]
	if domain == nil {
		return nil
	}
	return builder.buildDomainIntersectionExpr(domain, listValues, operand)
}

func (builder *QueryBuilder) rewriteNotInFuncByDomains(
	notInExpr *plan.Expr,
	domains map[[2]int32]*inFilterDomain,
) *plan.Expr {
	operand, listValues, ok := extractNotInListFilterForDomain(notInExpr)
	if !ok {
		return nil
	}
	domain := domains[[2]int32{operand.relPos, operand.colPos}]
	if domain == nil {
		return nil
	}
	return builder.buildDomainDifferenceExpr(domain, listValues, operand)
}

// rewriteNotEqualByDomains rewrites a bare `col <> v` under an outer IN(S)
// domain into `col IN (S \ {v})`. Returns nil when the column has no active
// IN domain or v is not a literal.
func (builder *QueryBuilder) rewriteNotEqualByDomains(
	expr *plan.Expr,
	domains map[[2]int32]*inFilterDomain,
) *plan.Expr {
	operand, value, ok := extractNotEqualConstForDomain(expr)
	if !ok {
		return nil
	}
	domain := domains[[2]int32{operand.relPos, operand.colPos}]
	if domain == nil {
		return nil
	}
	return builder.buildDomainDifferenceExpr(domain, []*plan.Expr{value}, operand)
}

func (builder *QueryBuilder) rewriteEqualByDomains(
	expr *plan.Expr,
	domains map[[2]int32]*inFilterDomain,
) *plan.Expr {
	operand, value, ok := extractEqualConstForDomain(expr)
	if !ok {
		return nil
	}
	if !operand.hasCast {
		return nil
	}
	domain := domains[[2]int32{operand.relPos, operand.colPos}]
	if domain == nil {
		return nil
	}
	return builder.buildDomainIntersectionExpr(domain, []*plan.Expr{value}, operand)
}

// mergeInsInAnd collapses multiple `col IN (...)` siblings under an AND into a
// single IN with the intersection of their point sets. Runs after child
// rewrites have turned NOT IN / <> / not_in into IN, which can leave several
// equivalent IN filters on the same column.
func (builder *QueryBuilder) mergeInsInAnd(expr *plan.Expr, conjuncts []*plan.Expr) (*plan.Expr, bool) {
	if len(conjuncts) < 2 {
		return expr, false
	}

	type inGroup struct {
		positions  []int
		colExpr    *plan.Expr
		values     *orderedValueSet
		firstInit  bool
		invalidate bool
	}
	groups := make(map[[2]int32]*inGroup)
	groupOrder := make([][2]int32, 0)
	for idx, conjunct := range conjuncts {
		colExpr, listValues, ok := extractInListFilter(conjunct)
		if !ok {
			continue
		}
		ref := colExpr.GetCol()
		colKey := [2]int32{ref.RelPos, ref.ColPos}
		group := groups[colKey]
		if group == nil {
			group = &inGroup{colExpr: DeepCopyExpr(colExpr)}
			groups[colKey] = group
			groupOrder = append(groupOrder, colKey)
		}
		if group.invalidate {
			continue
		}
		_, keys, ok := constLiteralListValues(listValues)
		if !ok {
			group.invalidate = true
			continue
		}
		if !group.firstInit {
			group.values = newOrderedValueSet()
			for _, v := range listValues {
				k, _ := constLiteralKey(v)
				group.values.add(k, DeepCopyExpr(v))
			}
			group.firstInit = true
		} else {
			group.values = group.values.intersect(keys)
		}
		group.positions = append(group.positions, idx)
	}

	replaced := false
	skip := make(map[int]struct{})
	extras := make([]*plan.Expr, 0)
	for _, colKey := range groupOrder {
		group := groups[colKey]
		if group.invalidate || !group.firstInit || len(group.positions) < 2 {
			continue
		}
		if len(group.values.values) == 0 {
			return MakeFalseExpr(), true
		}
		merged, err := buildColumnDomainExpr(builder.GetContext(), group.colExpr, group.values.values)
		if err != nil {
			continue
		}
		for _, pos := range group.positions {
			skip[pos] = struct{}{}
		}
		extras = append(extras, merged)
		replaced = true
	}
	if !replaced {
		return expr, false
	}

	newConjuncts := make([]*plan.Expr, 0, len(conjuncts)+len(extras)-len(skip))
	for idx, conjunct := range conjuncts {
		if _, ok := skip[idx]; ok {
			continue
		}
		newConjuncts = append(newConjuncts, conjunct)
	}
	newConjuncts = append(newConjuncts, extras...)
	if len(newConjuncts) == 0 {
		return makePlan2BoolConstExprWithType(true), true
	}
	newExpr, err := combinePlanExprsBalanced(builder.GetContext(), "and", newConjuncts)
	if err != nil {
		return expr, false
	}
	return newExpr, true
}

// mergeEqualsInOr collapses same-column equality and literal IN arms into
// one IN containing their union. It runs after cast-aware rewrites, where a
// cast IN list may have been represented as equality disjuncts by the binder.
func (builder *QueryBuilder) mergeEqualsInOr(expr *plan.Expr, disjuncts []*plan.Expr) (*plan.Expr, bool) {
	if len(disjuncts) < 2 {
		return expr, false
	}

	type equalGroup struct {
		positions []int
		colExpr   *plan.Expr
		values    *orderedValueSet
	}
	groups := make(map[[2]int32]*equalGroup)
	groupOrder := make([][2]int32, 0)
	skip := make(map[int]struct{})
	changed := false
	for idx, disjunct := range disjuncts {
		if IsFalseExpr(disjunct) {
			skip[idx] = struct{}{}
			changed = true
			continue
		}
		colExpr, value, equal := extractEqualConst(disjunct)
		var values []*plan.Expr
		if equal {
			values = []*plan.Expr{value}
		} else {
			var ok bool
			colExpr, values, ok = extractInListFilter(disjunct)
			if !ok || len(values) == 0 {
				continue
			}
			if isJSONNumericComparisonArgs(disjunct.GetF().Args) {
				continue
			}
		}
		unique, _, ok := constLiteralListValues(values)
		if !ok {
			continue
		}
		ref := colExpr.GetCol()
		colKey := [2]int32{ref.RelPos, ref.ColPos}
		group := groups[colKey]
		if group == nil {
			group = &equalGroup{colExpr: DeepCopyExpr(colExpr), values: newOrderedValueSet()}
			groups[colKey] = group
			groupOrder = append(groupOrder, colKey)
		} else if !isSameColumnType(group.colExpr.Typ, colExpr.Typ) ||
			group.colExpr.Typ.PadSpace != colExpr.Typ.PadSpace ||
			group.colExpr.Typ.CollationVersion != colExpr.Typ.CollationVersion {
			continue
		}
		group.positions = append(group.positions, idx)
		for _, item := range unique {
			key, _ := constLiteralKey(item)
			group.values.add(key, item)
		}
	}

	extras := make([]*plan.Expr, 0)
	for _, colKey := range groupOrder {
		group := groups[colKey]
		if len(group.positions) < 2 {
			continue
		}
		merged, err := buildColumnDomainExpr(builder.GetContext(), group.colExpr, group.values.values)
		if err != nil {
			continue
		}
		// Values that still need coercion can make the binder expand the IN back
		// into an OR-of-equalities. That is not a merge and must not be reported
		// as progress to normalizeColumnDomain's fixpoint loop.
		if mergedFn := merged.GetF(); mergedFn != nil && mergedFn.Func.ObjName == "or" {
			continue
		}
		for _, pos := range group.positions {
			skip[pos] = struct{}{}
		}
		extras = append(extras, merged)
		changed = true
	}
	if !changed {
		return expr, false
	}

	newDisjuncts := make([]*plan.Expr, 0, len(disjuncts)+len(extras)-len(skip))
	for idx, disjunct := range disjuncts {
		if _, ok := skip[idx]; ok {
			continue
		}
		newDisjuncts = append(newDisjuncts, disjunct)
	}
	newDisjuncts = append(newDisjuncts, extras...)
	if len(newDisjuncts) == 0 {
		return MakeFalseExpr(), true
	}
	newExpr, err := combinePlanExprsBalanced(builder.GetContext(), "or", newDisjuncts)
	if err != nil {
		return expr, false
	}
	return newExpr, true
}

func extractEqualConst(expr *plan.Expr) (*plan.Expr, *plan.Expr, bool) {
	fn := expr.GetF()
	if fn == nil || len(fn.Args) != 2 || fn.Func.ObjName != "=" {
		return nil, nil, false
	}
	if isJSONNumericComparisonArgs(fn.Args) {
		return nil, nil, false
	}
	if fn.Args[0].GetCol() != nil && fn.Args[1].GetLit() != nil {
		return fn.Args[0], fn.Args[1], true
	}
	if fn.Args[1].GetCol() != nil && fn.Args[0].GetLit() != nil {
		return fn.Args[1], fn.Args[0], true
	}
	return nil, nil, false
}

func extractNotEqualConstForDomain(expr *plan.Expr) (*domainFilterOperand, *plan.Expr, bool) {
	fn := expr.GetF()
	if fn == nil || len(fn.Args) != 2 {
		return nil, nil, false
	}
	if isJSONNumericComparisonArgs(fn.Args) {
		return nil, nil, false
	}
	if fn.Func.ObjName != "!=" && fn.Func.ObjName != "<>" {
		return nil, nil, false
	}
	if operand, ok := extractDomainFilterOperand(fn.Args[0]); ok && fn.Args[1].GetLit() != nil {
		return operand, fn.Args[1], true
	}
	if operand, ok := extractDomainFilterOperand(fn.Args[1]); ok && fn.Args[0].GetLit() != nil {
		return operand, fn.Args[0], true
	}
	return nil, nil, false
}

func extractEqualConstForDomain(expr *plan.Expr) (*domainFilterOperand, *plan.Expr, bool) {
	fn := expr.GetF()
	if fn == nil || len(fn.Args) != 2 || fn.Func.ObjName != "=" {
		return nil, nil, false
	}
	if isJSONNumericComparisonArgs(fn.Args) {
		return nil, nil, false
	}
	if operand, ok := extractDomainFilterOperand(fn.Args[0]); ok && fn.Args[1].GetLit() != nil {
		return operand, fn.Args[1], true
	}
	if operand, ok := extractDomainFilterOperand(fn.Args[1]); ok && fn.Args[0].GetLit() != nil {
		return operand, fn.Args[0], true
	}
	return nil, nil, false
}

func (builder *QueryBuilder) buildDomainDifferenceExpr(
	domain *inFilterDomain,
	excludeValues []*plan.Expr,
	operand *domainFilterOperand,
) *plan.Expr {
	excludeKeys, ok := constLiteralKeysForOperand(excludeValues, operand)
	if !ok {
		return nil
	}
	diffValues := make([]*plan.Expr, 0, len(domain.values))
	overlap := false
	seen := make(map[string]struct{}, len(domain.values))
	for _, value := range domain.values {
		key, ok := constLiteralKeyForOperand(value, operand)
		if !ok {
			return nil
		}
		if _, exists := seen[key]; exists {
			return nil
		}
		seen[key] = struct{}{}
		if _, excluded := excludeKeys[key]; excluded {
			overlap = true
			continue
		}
		diffValues = append(diffValues, DeepCopyExpr(value))
	}
	if !overlap {
		return nil
	}
	if len(diffValues) == 0 {
		return MakeFalseExpr()
	}
	expr, err := buildColumnDomainExpr(builder.GetContext(), domain.colExpr, diffValues)
	if err != nil {
		return nil
	}
	return expr
}

func (builder *QueryBuilder) buildDomainIntersectionExpr(
	domain *inFilterDomain,
	includeValues []*plan.Expr,
	operand *domainFilterOperand,
) *plan.Expr {
	includeKeys, ok := constLiteralKeysForOperand(includeValues, operand)
	if !ok {
		return nil
	}
	keepValues := make([]*plan.Expr, 0, len(domain.values))
	seen := make(map[string]struct{}, len(domain.values))
	for _, value := range domain.values {
		key, ok := constLiteralKeyForOperand(value, operand)
		if !ok {
			return nil
		}
		if _, exists := seen[key]; exists {
			return nil
		}
		seen[key] = struct{}{}
		if _, included := includeKeys[key]; included {
			keepValues = append(keepValues, DeepCopyExpr(value))
		}
	}
	if len(keepValues) == len(domain.values) {
		return nil
	}
	if len(keepValues) == 0 {
		return MakeFalseExpr()
	}
	expr, err := buildColumnDomainExpr(builder.GetContext(), domain.colExpr, keepValues)
	if err != nil {
		return nil
	}
	return expr
}

func classifyDomainConjunct(expr *plan.Expr) (*plan.Expr, domainKind, []*plan.Expr) {
	fn := expr.GetF()
	if fn == nil {
		return nil, domainOther, nil
	}

	switch fn.Func.ObjName {
	case "in":
		col, listValues, ok := extractInListFilter(expr)
		if !ok {
			return nil, domainOther, nil
		}
		unique, _, ok := constLiteralListValues(listValues)
		if !ok || len(unique) == 0 {
			return nil, domainOther, nil
		}
		return col, domainPointIn, unique
	case "not_in":
		col, listValues, ok := extractNotInListFilter(expr)
		if !ok {
			return nil, domainOther, nil
		}
		unique, _, ok := constLiteralListValues(listValues)
		if !ok || len(unique) == 0 {
			return nil, domainOther, nil
		}
		return col, domainPointOut, unique
	case "not":
		if len(fn.Args) != 1 {
			return nil, domainOther, nil
		}
		child := fn.Args[0].GetF()
		if child == nil || child.Func.ObjName != "in" {
			return nil, domainOther, nil
		}
		col, listValues, ok := extractInListFilter(fn.Args[0])
		if !ok {
			return nil, domainOther, nil
		}
		unique, _, ok := constLiteralListValues(listValues)
		if !ok || len(unique) == 0 {
			return nil, domainOther, nil
		}
		return col, domainPointOut, unique
	case "=":
		return classifyDomainEquality(fn, domainPointIn)
	case "!=", "<>":
		return classifyDomainEquality(fn, domainPointOut)
	case "isnull", "is_null":
		if len(fn.Args) == 1 && fn.Args[0].GetCol() != nil {
			return fn.Args[0], domainIsNull, nil
		}
	case "isnotnull", "is_not_null":
		if len(fn.Args) == 1 && fn.Args[0].GetCol() != nil {
			return fn.Args[0], domainIsNotNull, nil
		}
	case "between":
		if len(fn.Args) == 3 && fn.Args[0].GetCol() != nil {
			return fn.Args[0], domainBetween, nil
		}
	}
	return nil, domainOther, nil
}

func classifyDomainEquality(fn *plan.Function, kind domainKind) (*plan.Expr, domainKind, []*plan.Expr) {
	if len(fn.Args) != 2 {
		return nil, domainOther, nil
	}
	if isJSONNumericComparisonArgs(fn.Args) {
		return nil, domainOther, nil
	}
	var colExpr, constExpr *plan.Expr
	if fn.Args[0].GetCol() != nil {
		colExpr, constExpr = fn.Args[0], fn.Args[1]
	} else if fn.Args[1].GetCol() != nil {
		colExpr, constExpr = fn.Args[1], fn.Args[0]
	} else {
		return nil, domainOther, nil
	}
	if _, ok := constLiteralKey(constExpr); !ok {
		return nil, domainOther, nil
	}
	return colExpr, kind, []*plan.Expr{DeepCopyExpr(constExpr)}
}

func extractInListFilter(expr *plan.Expr) (*plan.Expr, []*plan.Expr, bool) {
	return extractInLikeFilter(expr, "in")
}

func extractNotInListFilter(expr *plan.Expr) (*plan.Expr, []*plan.Expr, bool) {
	return extractInLikeFilter(expr, "not_in")
}

func extractInListFilterForDomain(expr *plan.Expr) (*domainFilterOperand, []*plan.Expr, bool) {
	return extractInLikeFilterForDomain(expr, "in")
}

func extractNotInListFilterForDomain(expr *plan.Expr) (*domainFilterOperand, []*plan.Expr, bool) {
	return extractInLikeFilterForDomain(expr, "not_in")
}

func extractInLikeFilter(expr *plan.Expr, opName string) (*plan.Expr, []*plan.Expr, bool) {
	fn := expr.GetF()
	if fn == nil || fn.Func.ObjName != opName || len(fn.Args) != 2 {
		return nil, nil, false
	}
	colExpr := fn.Args[0]
	if colExpr.GetCol() == nil {
		return nil, nil, false
	}
	list := fn.Args[1].GetList()
	if list == nil {
		return nil, nil, false
	}
	return colExpr, list.List, true
}

func extractInLikeFilterForDomain(expr *plan.Expr, opName string) (*domainFilterOperand, []*plan.Expr, bool) {
	fn := expr.GetF()
	if fn == nil || fn.Func.ObjName != opName || len(fn.Args) != 2 {
		return nil, nil, false
	}
	operand, ok := extractDomainFilterOperand(fn.Args[0])
	if !ok {
		return nil, nil, false
	}
	list := fn.Args[1].GetList()
	if list == nil {
		return nil, nil, false
	}
	return operand, list.List, true
}

func extractDomainFilterOperand(expr *plan.Expr) (*domainFilterOperand, bool) {
	if col := expr.GetCol(); col != nil {
		return &domainFilterOperand{
			colExpr: expr,
			relPos:  col.RelPos,
			colPos:  col.ColPos,
		}, true
	}
	fn := expr.GetF()
	if fn == nil || fn.Func.ObjName != "cast" || len(fn.Args) == 0 {
		return nil, false
	}
	col := fn.Args[0].GetCol()
	if col == nil || !isSupportedIntegralDomainCast(expr.Typ) {
		return nil, false
	}
	return &domainFilterOperand{
		colExpr: expr,
		relPos:  col.RelPos,
		colPos:  col.ColPos,
		castTyp: expr.Typ,
		hasCast: true,
	}, true
}

func constLiteralListValues(values []*plan.Expr) ([]*plan.Expr, map[string]struct{}, bool) {
	keys := make(map[string]struct{}, len(values))
	uniqueValues := make([]*plan.Expr, 0, len(values))
	for _, value := range values {
		key, ok := constLiteralKey(value)
		if !ok {
			return nil, nil, false
		}
		if _, exists := keys[key]; exists {
			continue
		}
		keys[key] = struct{}{}
		uniqueValues = append(uniqueValues, DeepCopyExpr(value))
	}
	return uniqueValues, keys, true
}

func constLiteralKeysForOperand(values []*plan.Expr, operand *domainFilterOperand) (map[string]struct{}, bool) {
	keys := make(map[string]struct{}, len(values))
	for _, value := range values {
		key, ok := constLiteralKeyForOperand(value, operand)
		if !ok {
			return nil, false
		}
		keys[key] = struct{}{}
	}
	return keys, true
}

func constLiteralKey(expr *plan.Expr) (string, bool) {
	lit, typ, ok := unwrapConstLiteral(expr)
	if !ok {
		return "", false
	}
	lit = literalForExecutableIdentity(typ, lit)
	lit, ok = literalDomainValueIdentity(lit)
	if !ok {
		return "", false
	}
	if lit.StringSource != 0 {
		// Source ownership affects executable-expression identity, not SQL value
		// equality used to intersect filter domains.
		literalCopy := *lit
		literalCopy.StringSource = 0
		lit = &literalCopy
	}
	if lit.DecimalLiteralRequiresV82 {
		// Normalized-spelling provenance ('019.00' versus its canonical
		// '19.00') gates protocol dispatch on the executable expression and
		// stays in expression hashing, but it is inert for the SQL value
		// equality used to intersect filter domains.
		literalCopy := *lit
		literalCopy.DecimalLiteralRequiresV82 = false
		lit = &literalCopy
	}
	if types.T(typ.Id).IsArray() {
		// Only a materialized vector has element bytes in the comparison
		// type. A cast can still parse text or convert between element types.
		value, ok := lit.Value.(*plan.Literal_VecVal)
		if !ok || expr.GetLit() == nil {
			return "", false
		}
		vecType, data := makeTypeByPlan2Type(typ), []byte(value.VecVal)
		if !function.BindVectorSelfEqual(vecType)(data) {
			return "", false
		}
		key := keycodec.AppendCanonicalValue(nil, vecType, data)
		literalCopy := *lit
		literalCopy.Value = &plan.Literal_VecVal{VecVal: string(key)}
		lit = &literalCopy
	}
	if canonical, ok := sqlEqualFloatingLiteral(lit); ok {
		lit = canonical
	}
	if canonical, ok := sqlEqualFloat32ScaledLiteral(typ, lit); ok {
		lit = canonical
	}
	if canonical, ok := sqlEqualStringLiteral(typ, lit); ok {
		lit = canonical
	}
	typ = literalSemanticKeyType(typ)
	// Serialize the literal with proto binary Marshal rather than String(),
	// which goes through the reflection-driven TextMarshaler and can dominate
	// CPU when called per-value across large IN lists.
	litBytes, err := lit.Marshal()
	if err != nil {
		return "", false
	}
	var buf [16]byte
	n := 0
	appendInt32 := func(v int32) {
		buf[n] = byte(v)
		buf[n+1] = byte(v >> 8)
		buf[n+2] = byte(v >> 16)
		buf[n+3] = byte(v >> 24)
		n += 4
	}
	appendInt32(typ.Id)
	appendInt32(typ.Width)
	appendInt32(typ.Scale)
	key := make([]byte, 0, n+len(litBytes))
	key = append(key, buf[:n]...)
	key = append(key, litBytes...)
	return string(key), true
}

// sqlEqualFloatingLiteral restores SQL value equality for floating signed zero.
// SQL comparison treats +0 and -0 as one value (f = -0 matches the rows
// f = 0 matches), but the marshaled literal bits differ, so a raw-bits domain
// key would prove a false contradiction and fold satisfiable filters to
// constant false. Only a negative zero is rebound to +0; every distinct
// nonzero value keeps its exact key.
func sqlEqualFloatingLiteral(lit *plan.Literal) (*plan.Literal, bool) {
	switch value := lit.Value.(type) {
	case *plan.Literal_Dval:
		if math.Signbit(value.Dval) && value.Dval == 0 {
			literalCopy := *lit
			literalCopy.Value = &plan.Literal_Dval{Dval: 0}
			return &literalCopy, true
		}
	case *plan.Literal_Fval:
		if math.Signbit(float64(value.Fval)) && value.Fval == 0 {
			literalCopy := *lit
			literalCopy.Value = &plan.Literal_Fval{Fval: 0}
			return &literalCopy, true
		}
	}
	return lit, false
}

// sqlEqualFloat32ScaledLiteral mirrors runtime FLOAT comparison for scaled
// float32 literals. Runtime equality normalizes each float32 operand by its
// own declared scale (function/func_compare.go float32ComparisonNormalizers
// -> types.Float32ScaleNormalizer), so the value a literal actually tests is
// its scale-normalized payload: cross-width spellings of one value test the
// same rows and must share one domain key, while spellings whose normalized
// payloads differ (19.004 at scale 2 tests 19.00 while scale 3 tests 19.004)
// stay distinct points. DOUBLE comparison tests the float64 payload bits
// only, so no scale normalization applies there.
func sqlEqualFloat32ScaledLiteral(typ plan.Type, lit *plan.Literal) (*plan.Literal, bool) {
	if types.T(typ.Id) != types.T_float32 || typ.Scale <= 0 {
		return lit, false
	}
	value, ok := lit.Value.(*plan.Literal_Fval)
	if !ok {
		return lit, false
	}
	normalized := types.NewFloat32ScaleNormalizer(typ.Scale).Normalize(value.Fval)
	if normalized == value.Fval {
		return lit, false
	}
	literalCopy := *lit
	literalCopy.Value = &plan.Literal_Fval{Fval: normalized}
	return &literalCopy, true
}

// literalDomainValueIdentity separates the materialized value that decides
// SQL-domain identity from the source expression a fold retains on a
// literal. Bind-time constant folding attaches the folded origin to
// Literal.Src (an integer-division fold keeps its precision source; prepared
// specialization keeps the parameter peer), and that source stays
// value-bearing for executable-expression identity. Domain identity must not
// follow it: when every node of the retained source is statically evaluable
// constant state (staticIntegerComparisonPeer), the materialized payload
// alone decides and the source is normalized out of the key. A source that
// embeds execution-dependent state (parameter references or real-time,
// aggregate or window functions) cannot prove the payload's value identity,
// so callers must decline any domain decision built on it rather than
// falsify a possibly satisfiable filter.
func literalDomainValueIdentity(lit *plan.Literal) (*plan.Literal, bool) {
	if lit.Src == nil {
		return lit, true
	}
	if !staticIntegerComparisonPeer(lit.Src) {
		return nil, false
	}
	literalCopy := *lit
	literalCopy.Src = nil
	return &literalCopy, true
}

// sqlEqualStringLiteral restores SQL value equality for text literals. Runtime
// scalar string comparison (types.CompareStringValues) resolves values in the
// comparison domain carried by the bound type: the native Unicode collations
// compare collation keys that fold SQL-equal spellings (for example 'a' and
// 'A', 'e' and 'é'), and CHAR columns with byte-domain identities trim
// trailing spaces; every other identity compares raw bytes. Keying by the
// marshaled literal bytes alone would make two SQL-equal spellings look like
// an equal-column distinct-literal contradiction and fold satisfiable filters
// to constant false. Binary-payload literals (IsBin) keep their exact bytes.
func sqlEqualStringLiteral(typ plan.Type, lit *plan.Literal) (*plan.Literal, bool) {
	value, ok := lit.Value.(*plan.Literal_Sval)
	if !ok || lit.IsBin || typ.Charset > 255 {
		return lit, false
	}
	charset := uint8(typ.Charset)
	var canonical []byte
	if types.IsUnicodeCollation(charset) {
		canonical = types.CollationKeyOrOriginal(charset, []byte(value.Sval))
	} else if makeTypeByPlan2Type(typ).DeclaredType().Oid == types.T_char {
		// a RuneX CHAR stores its value trimmed, like CHAR
		canonical = []byte(strings.TrimRight(value.Sval, " "))
	} else {
		return lit, false
	}
	if string(canonical) == value.Sval {
		return lit, false
	}
	literalCopy := *lit
	literalCopy.Value = &plan.Literal_Sval{Sval: string(canonical)}
	return &literalCopy, true
}

// literalSemanticKeyType removes declaration metadata that the comparison
// operators do not consult once a value has been materialized. String equality
// is byte-based, so different maximum widths cannot make identical values
// distinct. Temporal equality tests the materialized payload only
// (function/func_compare.go), so Width and Scale cannot make the same clock
// value folded at DATETIME(0) and DATETIME(6) a distinct-literal contradiction.
// Decimal equality rescales coefficient/scale pairs by operand scale and never
// consults the DECIMAL(M,D) width M (function/func_compare.go), so Width is
// declaration metadata there too, while Scale stays part of the value.
// Integral equality dispatches on the type and compares the materialized
// payload only (function/func_compare.go), and integral Type.Eq ignores
// Width/Scale (pkg/container/types/types.go), so the declared Width/Scale of
// an integral literal (a plain token is 0/0 while a folded CAST('19' AS
// SIGNED) carries 64/-1) is declaration metadata as well. Floating equality is
// the same payload-only decision for DOUBLE (function/func_compare.go
// compares the float64 bits), so the DOUBLE(M,D) width/scale an explicit cast
// carries cannot decide identity; float32 comparison normalizes each operand
// by its own declared scale (float32ComparisonNormalizers ->
// types.Float32ScaleNormalizer), so its width is metadata too while the scale
// folds into the effective payload at sqlEqualFloat32ScaledLiteral. Type
// identity and non-string widths otherwise remain part of the key.
func literalSemanticKeyType(typ plan.Type) plan.Type {
	// typeswitch:partial plan.Literal carries no bf16/float16/float8/float4 payload and
	// unwrapConstLiteral declines casts to those types (the cast rounds, so the source
	// literal is not its value), so the domain keys only ever materialize FLOAT32/FLOAT64
	// literals, whose equality ignores FLOAT64 width and normalizes FLOAT32 by its own scale
	switch types.T(typ.Id) {
	case types.T_char, types.T_varchar, types.T_blob, types.T_text,
		types.T_binary, types.T_varbinary, types.T_datalink:
		typ.Width = 0
	case types.T_date, types.T_datetime, types.T_time, types.T_timestamp:
		typ.Width = 0
		typ.Scale = 0
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		typ.Width = 0
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		typ.Width = 0
		typ.Scale = 0
	case types.T_float64, types.T_float32:
		typ.Width = 0
		typ.Scale = 0
	}
	return typ
}

func constLiteralKeyForOperand(expr *plan.Expr, operand *domainFilterOperand) (string, bool) {
	if operand == nil || !operand.hasCast {
		return constLiteralKey(expr)
	}
	lit, typ, ok := unwrapConstLiteral(expr)
	if !ok {
		return "", false
	}
	return integralCastLiteralKey(lit, typ, operand.castTyp)
}

func integralCastLiteralKey(lit *plan.Literal, typ plan.Type, target plan.Type) (string, bool) {
	normalized, ok := normalizedIntegralLiteral(lit, typ, types.T(target.Id))
	if !ok {
		return "", false
	}
	return fmt.Sprintf("%d/%s", target.Id, normalized), true
}

func normalizedIntegralLiteral(lit *plan.Literal, typ plan.Type, target types.T) (string, bool) {
	if lit == nil || lit.Isnull || !isSupportedIntegralType(target) {
		return "", false
	}
	if s, ok := literalStringValue(lit, typ); ok {
		return normalizeStringIntegralLiteral(s, target)
	}
	if v, ok := literalSignedValue(lit); ok {
		return normalizeSignedIntegralLiteral(v, target)
	}
	if v, ok := literalUnsignedValue(lit); ok {
		return normalizeUnsignedIntegralLiteral(v, target)
	}
	return "", false
}

func literalStringValue(lit *plan.Literal, typ plan.Type) (string, bool) {
	switch types.T(typ.Id) {
	case types.T_char, types.T_varchar, types.T_text:
	default:
		return "", false
	}
	if lit.IsBin {
		return "", false
	}
	if _, ok := lit.Value.(*plan.Literal_Sval); !ok {
		return "", false
	}
	return lit.GetSval(), true
}

func literalSignedValue(lit *plan.Literal) (int64, bool) {
	switch lit.Value.(type) {
	case *plan.Literal_I8Val:
		return int64(lit.GetI8Val()), true
	case *plan.Literal_I16Val:
		return int64(lit.GetI16Val()), true
	case *plan.Literal_I32Val:
		return int64(lit.GetI32Val()), true
	case *plan.Literal_I64Val:
		return lit.GetI64Val(), true
	default:
		return 0, false
	}
}

func literalUnsignedValue(lit *plan.Literal) (uint64, bool) {
	switch lit.Value.(type) {
	case *plan.Literal_U8Val:
		return uint64(lit.GetU8Val()), true
	case *plan.Literal_U16Val:
		return uint64(lit.GetU16Val()), true
	case *plan.Literal_U32Val:
		return uint64(lit.GetU32Val()), true
	case *plan.Literal_U64Val:
		return lit.GetU64Val(), true
	default:
		return 0, false
	}
}

func normalizeStringIntegralLiteral(s string, target types.T) (string, bool) {
	if s == "" {
		return "", false
	}
	offset := 0
	if s[0] == '-' {
		if !isSignedIntegralType(target) || len(s) == 1 {
			return "", false
		}
		offset = 1
	}
	if s[offset] == '0' && len(s)-offset > 1 {
		return "", false
	}
	for i := offset; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return "", false
		}
	}
	if isSignedIntegralType(target) {
		v, err := strconv.ParseInt(s, 10, integralBitSize(target))
		if err != nil {
			return "", false
		}
		return strconv.FormatInt(v, 10), true
	}
	v, err := strconv.ParseUint(s, 10, integralBitSize(target))
	if err != nil {
		return "", false
	}
	return strconv.FormatUint(v, 10), true
}

func normalizeSignedIntegralLiteral(v int64, target types.T) (string, bool) {
	if isSignedIntegralType(target) {
		parsed, err := strconv.ParseInt(strconv.FormatInt(v, 10), 10, integralBitSize(target))
		if err != nil {
			return "", false
		}
		return strconv.FormatInt(parsed, 10), true
	}
	if v < 0 {
		return "", false
	}
	parsed, err := strconv.ParseUint(strconv.FormatInt(v, 10), 10, integralBitSize(target))
	if err != nil {
		return "", false
	}
	return strconv.FormatUint(parsed, 10), true
}

func normalizeUnsignedIntegralLiteral(v uint64, target types.T) (string, bool) {
	if isSignedIntegralType(target) {
		parsed, err := strconv.ParseInt(strconv.FormatUint(v, 10), 10, integralBitSize(target))
		if err != nil {
			return "", false
		}
		return strconv.FormatInt(parsed, 10), true
	}
	parsed, err := strconv.ParseUint(strconv.FormatUint(v, 10), 10, integralBitSize(target))
	if err != nil {
		return "", false
	}
	return strconv.FormatUint(parsed, 10), true
}

func isSupportedIntegralDomainCast(typ plan.Type) bool {
	return isSupportedIntegralType(types.T(typ.Id))
}

func isSupportedIntegralType(t types.T) bool {
	return isSignedIntegralType(t) || isUnsignedIntegralType(t)
}

func isSignedIntegralType(t types.T) bool {
	switch t {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64:
		return true
	default:
		return false
	}
}

func isUnsignedIntegralType(t types.T) bool {
	switch t {
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		return true
	default:
		return false
	}
}

func integralBitSize(t types.T) int {
	switch t {
	case types.T_int8, types.T_uint8:
		return 8
	case types.T_int16, types.T_uint16:
		return 16
	case types.T_int32, types.T_uint32:
		return 32
	default:
		return 64
	}
}

// unwrapConstLiteral returns the underlying literal and its effective type,
// peeling off any trailing cast(...) wrappers produced by re-binding. Returns
// ok=false when the expression is not a constant literal.
func unwrapConstLiteral(expr *plan.Expr) (*plan.Literal, plan.Type, bool) {
	effectiveTyp := expr.Typ
	for {
		if lit := expr.GetLit(); lit != nil {
			if lit.Isnull {
				return nil, plan.Type{}, false
			}
			return lit, effectiveTyp, true
		}
		fn := expr.GetF()
		if fn == nil || fn.Func.ObjName != "cast" || len(fn.Args) == 0 {
			return nil, plan.Type{}, false
		}
		// a cast to bf16/float16/float8/float4 rounds; the source literal is not its value
		if types.T(expr.Typ.Id).IsLowPrecisionFloat() {
			return nil, plan.Type{}, false
		}
		expr = fn.Args[0]
	}
}

func buildColumnDomainExpr(ctx context.Context, colExpr *plan.Expr, values []*plan.Expr) (*plan.Expr, error) {
	stripped := make([]*plan.Expr, len(values))
	for i, v := range values {
		stripped[i] = stripConstLiteralCasts(v)
	}
	if len(stripped) == 1 {
		return BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{
			DeepCopyExpr(colExpr),
			stripped[0],
		})
	}
	if types.T(colExpr.Typ.Id).IsLowPrecisionFloat() {
		// bf16/float16/float8/float4: a disjunction of equalities
		eqs := make([]*plan.Expr, len(stripped))
		for i, v := range stripped {
			eq, err := BindFuncExprImplByPlanExpr(ctx, "=", []*plan.Expr{DeepCopyExpr(colExpr), v})
			if err != nil {
				return nil, err
			}
			eqs[i] = eq
		}
		return combinePlanDisjunction(ctx, eqs)
	}
	listExpr := &plan.Expr{
		Typ: colExpr.Typ,
		Expr: &plan.Expr_List{
			List: &plan.ExprList{List: stripped},
		},
	}
	return BindFuncExprImplByPlanExpr(ctx, "in", []*plan.Expr{
		DeepCopyExpr(colExpr),
		listExpr,
	})
}

func combinePlanDisjunction(ctx context.Context, exprs []*plan.Expr) (expr *plan.Expr, err error) {
	expr = exprs[0]

	for i := 1; i < len(exprs); i++ {
		expr, err = BindFuncExprImplByPlanExpr(ctx, "or", []*plan.Expr{expr, exprs[i]})
		if err != nil {
			break
		}
	}

	return
}

// stripConstLiteralCasts unwraps trailing cast() wrappers from a constant
// literal so it can be re-bound through BindFuncExprImplByPlanExpr without
// triggering the IN-list expansion to OR of =. Non-literal expressions and
// null literals are returned as-is.
func stripConstLiteralCasts(expr *plan.Expr) *plan.Expr {
	cur := expr
	for {
		if cur.GetLit() != nil {
			return cur
		}
		fn := cur.GetF()
		if fn == nil || fn.Func.ObjName != "cast" || len(fn.Args) == 0 {
			return expr
		}
		cur = fn.Args[0]
	}
}

func hasNonNilFunctionArgs(fn *plan.Function, argCount int) bool {
	if fn == nil || fn.Func == nil || len(fn.Args) != argCount {
		return false
	}
	for _, arg := range fn.Args {
		if arg == nil {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) bindCompositeKeySerial(args []*plan.Expr) (*plan.Expr, bool) {
	expr, err := bindFuncExprAndConstFold(builder.GetContext(), builder.compCtx.GetProcess(), "serial", args)
	return expr, err == nil && expr != nil
}

func (builder *QueryBuilder) bindCompositeKeyPredicate(name string, args ...*plan.Expr) (*plan.Expr, bool) {
	expr, err := BindFuncExprImplByPlanExpr(builder.GetContext(), name, args)
	return expr, err == nil && expr != nil
}

// Composite-key rewrites require a shared key domain. Mixed JSON/numeric
// predicates must stay as SQL residuals, including both bounds of a range.
func compositeKeyPredicateHasMixedJSONNumericArgs(fn *plan.Function) bool {
	if fn == nil || fn.Func == nil {
		return false
	}
	switch fn.Func.ObjName {
	case "=", "<", "<=", ">", ">=":
		return isJSONNumericComparisonArgs(fn.Args)
	case "between", "in_range":
		return len(fn.Args) >= 3 && (isJSONNumericComparisonArgs(fn.Args[:2]) ||
			isJSONNumericComparisonArgs([]*plan.Expr{fn.Args[0], fn.Args[2]}))
	}
	return false
}

func (builder *QueryBuilder) doMergeFiltersOnCompositeKey(lowerCompoundKey bool, tableDef *plan.TableDef, tableTag int32, filters ...*plan.Expr) []*plan.Expr {
	sortkeyIdx := tableDef.Name2ColIndex[tableDef.Pkey.PkeyColName]
	var col2filter map[int32]int
	if lowerCompoundKey {
		col2filter = make(map[int32]int)
	}
	Parts := tableDef.Pkey.Names
	numParts := len(Parts)
	if tableDef.ClusterBy != nil && util.JudgeIsCompositeClusterByColumn(tableDef.ClusterBy.Name) {
		sortkeyIdx = tableDef.Name2ColIndex[tableDef.ClusterBy.Name]
		Parts = util.SplitCompositeClusterByColumnName(tableDef.ClusterBy.Name)
		numParts = len(Parts)
	}
	// The serialized composite-key shortcut is byte-oriented.  It is not a
	// valid replacement for predicates over native Unicode collations, whose
	// equality domain is defined by the UCA key rather than the source bytes.
	// Keep the original component predicates so the normal collation-aware
	// expression path remains responsible for filtering rows.  Treat missing
	// metadata as unsafe as well; this path must never optimize on an unknown
	// key definition.
	if tableDefHasNativeUnicodeKeyPart(tableDef, Parts) {
		return filters
	}

	for i, expr := range filters {
		if expr == nil {
			continue
		}
		fn := expr.GetF()
		if fn != nil && fn.Func != nil && fn.Func.ObjName == "in" && len(fn.Args) == 2 &&
			fn.Args[0] != nil && fn.Args[1] != nil && fn.Args[1].GetVec() != nil &&
			!serializedIndexInUsable(builder.GetContext(), fn.Args[1], fn.Args[0].Typ) {
			// A malformed or incompatible folded vector is not an executable
			// scalar bound. Leave this optional rewrite entirely unchanged.
			return filters
		}
		if fn == nil || fn.Func == nil || compositeKeyPredicateHasMixedJSONNumericArgs(fn) ||
			lowerCompoundKey && numParts > 1 && !builder.compositeKeyComparisonUsable(fn, tableDef) {
			continue
		}

		funcName := fn.Func.ObjName
		if !lowerCompoundKey && funcName != "=" && funcName != "or" {
			continue
		}
		if funcName == "=" {
			if !hasNonNilFunctionArgs(fn, 2) {
				continue
			}
			if isRuntimeConstExpr(fn.Args[0]) && fn.Args[1].GetCol() != nil {
				fn.Args[0], fn.Args[1] = fn.Args[1], fn.Args[0]
			}

			col := fn.Args[0].GetCol()
			if col == nil || !isRuntimeConstExpr(fn.Args[1]) {
				continue
			}

			if lowerCompoundKey {
				col2filter[col.ColPos] = i
			}
		} else if funcName == "between" {
			if !hasNonNilFunctionArgs(fn, 3) {
				continue
			}
			col := fn.Args[0].GetCol()
			if col == nil || !isRuntimeConstExpr(fn.Args[1]) || !isRuntimeConstExpr(fn.Args[2]) {
				continue
			}

			col2filter[col.ColPos] = i
		} else if funcName == "<" || funcName == "<=" || funcName == ">" || funcName == ">=" {
			if !hasNonNilFunctionArgs(fn, 2) {
				continue
			}
			col := fn.Args[0].GetCol()
			if col == nil || !isRuntimeConstExpr(fn.Args[1]) {
				continue
			}

			if _, ok := col2filter[col.ColPos]; !ok {
				col2filter[col.ColPos] = i
			}
		} else if funcName == "in_range" {
			if !hasNonNilFunctionArgs(fn, 4) {
				continue
			}
			col := fn.Args[0].GetCol()
			if col == nil || !isRuntimeConstExpr(fn.Args[1]) || !isRuntimeConstExpr(fn.Args[2]) {
				continue
			}

			if _, ok := col2filter[col.ColPos]; !ok {
				col2filter[col.ColPos] = i
			}
		} else if funcName == "in" {
			if !hasNonNilFunctionArgs(fn, 2) || fn.Args[0].GetCol() == nil {
				continue
			}

			col := fn.Args[0].GetCol()
			if _, ok := col2filter[col.ColPos]; ok {
				continue
			}

			col2filter[col.ColPos] = i
		} else if funcName == "or" {
			var orArgs []*plan.Expr
			flattenLogicalExpressions(expr, "or", &orArgs)

			newOrArgs := make([]*plan.Expr, 0, len(orArgs))
			var inArgs []*plan.Expr
			var mergeCandidates []*plan.Expr
			var firstEquiExpr *plan.Expr
			pkFnName := "in"
			hasPrefixEq := false
			hasEquality := false

			currColPos := int32(-1)
			for _, subExpr := range orArgs {
				if subExpr == nil {
					newOrArgs = append(newOrArgs, subExpr)
					continue
				}
				subFn := subExpr.GetF()
				if subFn == nil || subFn.Func == nil {
					newOrArgs = append(newOrArgs, subExpr)
					continue
				}

				if subFn.Func.ObjName == "=" || subFn.Func.ObjName == "in" {
					if numParts > 1 {
						newArgs := builder.doMergeFiltersOnCompositeKey(lowerCompoundKey, tableDef, tableTag, subExpr)
						if len(newArgs) != 1 {
							// A candidate with residuals is not an equivalent OR arm.
							newOrArgs = append(newOrArgs, subExpr)
							continue
						}
						subExpr = newArgs[0]
					}
				} else if subFn.Func.ObjName == "and" {
					var andArgs []*plan.Expr
					flattenLogicalExpressions(subExpr, "and", &andArgs)

					newArgs := builder.doMergeFiltersOnCompositeKey(lowerCompoundKey, tableDef, tableTag, andArgs...)
					if len(newArgs) > 0 {
						combined, err := combinePlanConjunction(builder.GetContext(), newArgs)
						if err == nil {
							subExpr = combined
						}
					}
				}

				mergedFn := subExpr.GetF()
				if !hasNonNilFunctionArgs(mergedFn, 2) || compositeKeyPredicateHasMixedJSONNumericArgs(mergedFn) ||
					mergedFn.Args[0].GetCol() == nil || !isRuntimeConstExpr(mergedFn.Args[1]) {
					newOrArgs = append(newOrArgs, subExpr)
					continue
				}

				var candidateValues []*plan.Expr
				switch mergedFn.Func.ObjName {
				case "=", "prefix_eq":
					candidateValues = []*plan.Expr{mergedFn.Args[1]}
				case "in":
					var ok bool
					candidateValues, ok = inRHSValues(mergedFn.Args[1], mergedFn.Args[0].Typ)
					if !ok || len(candidateValues) == 0 {
						// Preserve an unsupported or empty IN arm. It is safer to
						// forgo this optional OR merge than to change its semantics.
						newOrArgs = append(newOrArgs, subExpr)
						continue
					}
				default:
					newOrArgs = append(newOrArgs, subExpr)
					continue
				}

				// IN reads every element with the column's physical type. Do not
				// relabel a heterogeneous list as homogeneous when merging OR.
				compatible := true
				for _, value := range candidateValues {
					if value == nil {
						compatible = false
						break
					}
					leftType, valueType := mergedFn.Args[0].Typ, value.Typ
					// String arms can carry serialized byte constants with a
					// different declared width or varchar/varbinary identity.
					// Keep that existing byte-valued IN representation valid.
					sameStorage := leftType.Id == valueType.Id && leftType.Scale == valueType.Scale ||
						types.T(leftType.Id).IsMySQLString() && types.T(valueType.Id).IsMySQLString()
					if !sameStorage {
						compatible = false
						break
					}
				}
				if !compatible {
					newOrArgs = append(newOrArgs, subExpr)
					continue
				}

				if currColPos == -1 {
					currColPos = mergedFn.Args[0].GetCol().ColPos
				} else if currColPos != mergedFn.Args[0].GetCol().ColPos {
					newOrArgs = append(newOrArgs, subExpr)
					continue
				}

				if len(inArgs) == 0 {
					firstEquiExpr = subExpr
				}

				switch mergedFn.Func.ObjName {
				case "=":
					inArgs = append(inArgs, candidateValues...)
					mergeCandidates = append(mergeCandidates, subExpr)
					hasEquality = true

				case "prefix_eq":
					inArgs = append(inArgs, candidateValues...)
					mergeCandidates = append(mergeCandidates, subExpr)
					pkFnName = "prefix_in"
					hasPrefixEq = true

				case "in":
					inArgs = append(inArgs, candidateValues...)
					mergeCandidates = append(mergeCandidates, subExpr)
					hasEquality = true
				}
			}

			canMerge := !(hasPrefixEq && hasEquality)
			if canMerge && hasEquality && len(inArgs) > 0 {
				// Equality may compare compatible but physically distinct domains
				// (for example TIMESTAMP and DATETIME). A typed IN vector cannot.
				// Retain those OR arms rather than imposing a lossy column cast.
				leftType := makeTypeByPlan2Expr(firstEquiExpr.GetF().Args[0])
				for _, candidate := range mergeCandidates {
					if !makeTypeByPlan2Expr(candidate.GetF().Args[0]).Eq(leftType) {
						canMerge = false
						break
					}
				}
				for _, value := range inArgs {
					if value == nil {
						canMerge = false
						break
					}
					valueType := makeTypeByPlan2Expr(value)
					// Text and binary strings share the existing collation-aware
					// IN kernel. Preserve that path, including serialized bytes.
					if !valueType.Eq(leftType) &&
						!(leftType.Oid.IsMySQLString() && valueType.Oid.IsMySQLString()) {
						canMerge = false
						break
					}
				}
			}

			if len(inArgs) == 0 {
				// no merge candidates
			} else if !canMerge {
				newOrArgs = append(newOrArgs, mergeCandidates...)
			} else if len(inArgs) == 1 {
				newOrArgs = append(newOrArgs, firstEquiExpr)
			} else if len(inArgs) > 1 {
				leftExpr := firstEquiExpr.GetF().Args[0]
				leftType := makeTypeByPlan2Expr(leftExpr)
				argsType := []types.Type{leftType, leftType}
				fGet, err := function.GetFunctionByName(builder.GetContext(), pkFnName, argsType)
				if err != nil {
					newOrArgs = append(newOrArgs, mergeCandidates...)
				} else {
					funcID := fGet.GetEncodedOverloadID()
					returnType := fGet.GetReturnType()
					exprType := makePlan2Type(&returnType)
					args := []*plan.Expr{
						leftExpr,
						{
							Typ: leftExpr.Typ,
							Expr: &plan.Expr_List{
								List: &plan.ExprList{
									List: inArgs,
								},
							},
						},
					}
					exprType.NotNullable = function.DeduceNotNullable(funcID, args)
					inExpr := plan.NewFunctionExpr(exprType, getFunctionObjRef(funcID, pkFnName), args)

					newOrArgs = append(newOrArgs, inExpr)
				}
			}

			if len(newOrArgs) == 1 {
				filters[i] = newOrArgs[0]
				if lowerCompoundKey && firstEquiExpr != nil {
					colPos := firstEquiExpr.GetF().Args[0].GetCol().ColPos
					if colPos != sortkeyIdx {
						col2filter[colPos] = i
					}
				}
			} else {
				fn.Args = newOrArgs
			}
		}
	}

	if !lowerCompoundKey || numParts == 1 {
		return filters
	}

	sortKeyPartCols := make(map[int32]struct{}, len(Parts))
	for _, part := range Parts {
		if colIdx, ok := tableDef.Name2ColIndex[part]; ok {
			sortKeyPartCols[colIdx] = struct{}{}
		}
	}

	// Pre-merge paired range conditions on composite sort-key parts
	// (e.g., pk_a = 1 AND pk_b > 3 AND pk_b < 10) into in_range.
	colLowerBounds := make(map[int32]int) // colPos -> filter index
	colUpperBounds := make(map[int32]int) // colPos -> filter index
	for i, expr := range filters {
		if expr == nil {
			continue
		}
		fn := expr.GetF()
		if fn == nil || fn.Func == nil || compositeKeyPredicateHasMixedJSONNumericArgs(fn) ||
			lowerCompoundKey && numParts > 1 && !builder.compositeKeyComparisonUsable(fn, tableDef) {
			continue
		}
		col, isLower := classifyRangeBound(fn)
		if col == nil {
			continue
		}
		if _, ok := sortKeyPartCols[col.ColPos]; !ok {
			continue
		}
		// Keep first-component SQL bounds intact. Their optional compound-key
		// object filter is added separately without casting or consuming them.
		if col.ColPos == tableDef.Name2ColIndex[Parts[0]] {
			continue
		}
		if isLower {
			colLowerBounds[col.ColPos] = i
		} else {
			colUpperBounds[col.ColPos] = i
		}
	}
	for colPos, lowerIdx := range colLowerBounds {
		upperIdx, hasUpper := colUpperBounds[colPos]
		if !hasUpper {
			continue
		}
		// Only merge if col2filter points to a range op (not =, between, in, in_range).
		if existingIdx, ok := col2filter[colPos]; ok {
			fn := filters[existingIdx].GetF()
			if fn != nil {
				switch fn.Func.ObjName {
				case "=", "between", "in", "in_range":
					continue
				}
			}
		}
		lowerFn := filters[lowerIdx].GetF()
		upperFn := filters[upperIdx].GetF()
		lowerOp := canonicalRangeOp(lowerFn)
		upperOp := canonicalRangeOp(upperFn)
		lowerVal := rangeFilterConstValue(lowerFn)
		upperVal := rangeFilterConstValue(upperFn)
		if lowerVal == nil || upperVal == nil ||
			!builder.compositeKeyComparisonUsable(lowerFn, tableDef) ||
			!builder.compositeKeyComparisonUsable(upperFn, tableDef) {
			continue
		}

		colExpr := lowerFn.Args[0]
		if colExpr.GetCol() == nil {
			colExpr = lowerFn.Args[1]
		}

		// Only proven lossless key-domain conversions may precede range
		// coalescing. Assignment casts can round a bound or change timezones.
		lb, err := normalizeIndexComparisonBound(builder.GetContext(), lowerVal, colExpr.Typ)
		if err != nil {
			continue
		}
		ub, err := normalizeIndexComparisonBound(builder.GetContext(), upperVal, colExpr.Typ)
		if err != nil {
			continue
		}

		compositeFilterSel := filters[lowerIdx].Selectivity * filters[upperIdx].Selectivity

		var merged *plan.Expr
		if lowerOp == ">=" && upperOp == "<=" {
			merged = makeBetweenExpr(colExpr, lb, ub)
		} else {
			var flag uint8
			if lowerOp == ">" {
				flag |= 1
			}
			if upperOp == "<" {
				flag |= 2
			}
			merged = makeInRangeExpr(colExpr, lb, ub, flag)
		}
		merged.Selectivity = compositeFilterSel

		filters[lowerIdx] = merged
		filters[upperIdx] = makePlan2BoolConstExprWithType(true)
		col2filter[colPos] = lowerIdx
	}

	filterIdx := make([]int, 0, numParts)
	for _, part := range Parts {
		colIdx := tableDef.Name2ColIndex[part]
		idx, ok := col2filter[colIdx]
		if !ok {
			break
		}

		fn := filters[idx].GetF()
		if fn == nil || fn.Func == nil {
			return filters
		}
		if compositeKeyPredicateHasMixedJSONNumericArgs(fn) ||
			!builder.compositeKeyComparisonUsable(fn, tableDef) {
			break
		}
		filterIdx = append(filterIdx, idx)
		funcName := fn.Func.ObjName
		if funcName == "in" || funcName == "between" ||
			funcName == "<" || funcName == "<=" || funcName == ">" || funcName == ">=" ||
			funcName == "in_range" {
			break
		}
	}

	if len(filterIdx) == 0 {
		return filters
	}

	// Normalize copies only after selecting the safe prefix. Remaining SQL
	// filters retain their original comparison overload and operand metadata.
	lookupFilters := make([]*plan.Expr, len(filterIdx))
	for i, pos := range filterIdx {
		column := indexComparisonColumn(filters[pos].GetF())
		if column == nil {
			return filters
		}
		normalized, err := normalizeSerializedIndexComparison(builder.GetContext(), filters[pos], column.Typ)
		if err != nil {
			return filters
		}
		lookupFilters[i] = normalized
	}

	var compositePKFilter *plan.Expr
	pkExpr := GetColExpr(tableDef.Cols[sortkeyIdx].Typ, tableTag, sortkeyIdx)

	compositePKFilterSel := 1.0
	for i := range filterIdx {
		compositePKFilterSel *= (lookupFilters[i]).Selectivity
	}

	lastFilter := lookupFilters[len(lookupFilters)-1]
	lastFn := lastFilter.GetF()
	if lastFn == nil || lastFn.Func == nil {
		return filters
	}
	lastFuncName := lastFn.Func.ObjName
	if len(filterIdx) == 1 && (lastFuncName == "between" || lastFuncName == "in_range" ||
		lastFuncName == "<" || lastFuncName == "<=" || lastFuncName == ">" || lastFuncName == ">=") {
		return filters
	}
	if lastFuncName == "in" {
		if !hasNonNilFunctionArgs(lastFn, 2) {
			return filters
		}
		lastArgs, ok := inRHSValues(lastFn.Args[1], lastFn.Args[0].Typ)
		if !ok {
			return filters
		}

		serialArgs := make([]*plan.Expr, len(filterIdx)-1)
		for i := 0; i < len(filterIdx)-1; i++ {
			serialArgs[i] = lookupFilters[i].GetF().Args[1]
		}

		inArgs := make([]*plan.Expr, len(lastArgs))
		for i, lastArg := range lastArgs {
			tmpSerialArgs := DeepCopyExprList(serialArgs)
			tmpSerialArgs = append(tmpSerialArgs, lastArg)
			rightArg, ok := builder.bindCompositeKeySerial(tmpSerialArgs)
			if !ok {
				return filters
			}
			inArgs[i] = rightArg
		}

		funcName := "in"
		if len(filterIdx) < numParts {
			funcName = "prefix_in"
		}

		compositePKFilter, ok = builder.bindCompositeKeyPredicate(funcName,
			pkExpr,
			&plan.Expr{
				Typ: pkExpr.Typ,
				Expr: &plan.Expr_List{
					List: &plan.ExprList{
						List: inArgs,
					},
				},
			},
		)
		if !ok {
			return filters
		}
	} else if lastFuncName == "between" {
		if !hasNonNilFunctionArgs(lastFn, 3) {
			return filters
		}
		serialArgs := make([]*plan.Expr, len(filterIdx)-1)
		for i := 0; i < len(filterIdx)-1; i++ {
			serialArgs[i] = lookupFilters[i].GetF().Args[1]
		}

		tmpSerialArgs := DeepCopyExprList(serialArgs)
		tmpSerialArgs = append(tmpSerialArgs, lastFn.Args[1])
		leftArg, ok := builder.bindCompositeKeySerial(tmpSerialArgs)
		if !ok {
			return filters
		}

		tmpSerialArgs = append(DeepCopyExprList(serialArgs), lastFn.Args[2])
		rightArg, ok := builder.bindCompositeKeySerial(tmpSerialArgs)
		if !ok {
			return filters
		}

		funcName := "between"
		if len(filterIdx) < numParts {
			funcName = "prefix_between"
		}

		compositePKFilter, ok = builder.bindCompositeKeyPredicate(funcName,
			pkExpr,
			leftArg,
			rightArg,
		)
		if !ok {
			return filters
		}
	} else if lastFuncName == "in_range" {
		if !hasNonNilFunctionArgs(lastFn, 4) {
			return filters
		}
		serialArgs := make([]*plan.Expr, len(filterIdx)-1)
		for i := 0; i < len(filterIdx)-1; i++ {
			serialArgs[i] = lookupFilters[i].GetF().Args[1]
		}

		tmpSerialArgs := DeepCopyExprList(serialArgs)
		tmpSerialArgs = append(tmpSerialArgs, lastFn.Args[1])
		leftArg, ok := builder.bindCompositeKeySerial(tmpSerialArgs)
		if !ok {
			return filters
		}

		tmpSerialArgs = append(DeepCopyExprList(serialArgs), lastFn.Args[2])
		rightArg, ok := builder.bindCompositeKeySerial(tmpSerialArgs)
		if !ok {
			return filters
		}

		funcName := "in_range"
		if len(filterIdx) < numParts {
			funcName = "prefix_in_range"
		}

		flag := lastFn.Args[3]
		if funcName == "prefix_in_range" && indexFunctionComparesByteStringColumn(lastFn) {
			flag = closePrefixRangeLowerBound(flag)
		}
		compositePKFilter, ok = builder.bindCompositeKeyPredicate(funcName,
			pkExpr,
			leftArg,
			rightArg,
			flag,
		)
		if !ok {
			return filters
		}
	} else if lastFuncName == "<" || lastFuncName == "<=" || lastFuncName == ">" || lastFuncName == ">=" {
		if !hasNonNilFunctionArgs(lastFn, 2) {
			return filters
		}
		serialArgs := make([]*plan.Expr, len(filterIdx)-1)
		for i := 0; i < len(filterIdx)-1; i++ {
			serialArgs[i] = lookupFilters[i].GetF().Args[1]
		}

		tmpSerialArgs := append(DeepCopyExprList(serialArgs), lastFn.Args[1])
		boundArg, ok := builder.bindCompositeKeySerial(tmpSerialArgs)
		if !ok {
			return filters
		}

		prefixArg, ok := builder.bindCompositeKeySerial(DeepCopyExprList(serialArgs))
		if !ok {
			return filters
		}

		var flag byte
		var leftArg, rightArg *plan.Expr
		switch lastFuncName {
		case "<":
			leftArg = prefixArg
			rightArg = boundArg
			flag = 2 // RightOpen
		case "<=":
			leftArg = prefixArg
			rightArg = boundArg
			flag = 0 // both closed
		case ">":
			leftArg = boundArg
			rightArg = prefixArg
			flag = 1 // LeftOpen
		case ">=":
			leftArg = boundArg
			rightArg = prefixArg
			flag = 0 // both closed
		}

		// Prefix comparison treats an escaped embedded NUL as equality
		// with the shorter endpoint. Widen an open string lower bound and
		// retain the original SQL predicate below for exact filtering.
		if indexFunctionComparesByteStringColumn(lastFn) {
			flag &^= 1
		}
		flagExpr := makePlan2Uint8ConstExprWithType(flag)

		compositePKFilter, ok = builder.bindCompositeKeyPredicate("prefix_in_range",
			pkExpr,
			leftArg,
			rightArg,
			flagExpr,
		)
		if !ok {
			return filters
		}
	} else {
		serialArgs := make([]*plan.Expr, len(filterIdx))
		for i := range filterIdx {
			serialArgs[i] = lookupFilters[i].GetF().Args[1]
		}
		rightArg, ok := builder.bindCompositeKeySerial(serialArgs)
		if !ok {
			return filters
		}

		funcName := "="
		if len(filterIdx) < numParts {
			funcName = "prefix_eq"
		}

		compositePKFilter, ok = builder.bindCompositeKeyPredicate(funcName,
			pkExpr,
			rightArg,
		)
		if !ok {
			return filters
		}
	}
	if compositePKFilter == nil {
		return filters
	}
	compositePKFilter.Selectivity = compositePKFilterSel

	hitFilterSet := make(map[int]bool)
	for i := range filterIdx {
		hitFilterSet[filterIdx[i]] = true
	}

	leadingPos := make([]int32, len(filterIdx))
	for i, pos := range filterIdx {
		leadingPos[i] = int32(pos)
	}
	residualPos := serializedLookupResidualLeadingFilterPositions(tableDef, filters, leadingPos,
		indexLookupUsesPrefixComparison(compositePKFilter),
		tableDef.ClusterBy != nil && util.JudgeIsCompositeClusterByColumn(tableDef.ClusterBy.Name))
	newFilterList := make([]*plan.Expr, 0, len(filters)-len(filterIdx)+1+len(residualPos))
	newFilterList = append(newFilterList, compositePKFilter)
	for i, filter := range filters {
		if !hitFilterSet[i] {
			newFilterList = append(newFilterList, filter)
		} else if slices.Contains(residualPos, int32(i)) {
			residual := DeepCopyExpr(filter)
			residual.Selectivity = 1 // The candidate already carries SQL selectivity.
			newFilterList = append(newFilterList, residual)
		}
	}

	return newFilterList
}

func tableDefHasNativeUnicodeKeyPart(tableDef *plan.TableDef, parts []string) bool {
	if tableDef == nil || len(parts) == 0 {
		return true
	}
	for _, part := range parts {
		idx, ok := tableDef.Name2ColIndex[part]
		if !ok || idx < 0 || int(idx) >= len(tableDef.Cols) || tableDef.Cols[idx] == nil {
			return true
		}
		if types.IsUnicodeCollation(uint8(tableDef.Cols[idx].Typ.GetCharset())) {
			return true
		}
	}
	return false
}

func flattenLogicalExpressions(expr *plan.Expr, opName string, args *[]*plan.Expr) {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || fn.Func.ObjName != opName {
		*args = append(*args, expr)
		return
	}

	for _, arg := range fn.Args {
		flattenLogicalExpressions(arg, opName, args)
	}
}

var (
	boolType       = plan.Type{Id: int32(types.T_bool), NotNullable: false}
	betweenFuncRef = getFunctionObjRef(int64(function.BETWEEN)<<32, "between")
	inRangeFuncRef = getFunctionObjRef(int64(function.IN_RANGE)<<32, "in_range")
)

func makeBetweenExpr(col, lb, ub *plan.Expr) *plan.Expr {
	return plan.NewFunctionExpr(boolType, betweenFuncRef, []*plan.Expr{col, lb, ub})
}

func makeInRangeExpr(col, lb, ub *plan.Expr, flag uint8) *plan.Expr {
	return &plan.Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: inRangeFuncRef,
				Args: []*plan.Expr{col, lb, ub, MakePlan2Uint8ConstExprWithType(flag)},
			},
		},
		Typ: boolType,
	}
}
