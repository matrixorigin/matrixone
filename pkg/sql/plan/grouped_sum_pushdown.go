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
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// pushDownGroupedMeasures delays dimension payload construction until after a
// narrow partial aggregation. The final grouping is retained: distinct primary
// keys may still have identical dimension attributes. Estimates decide only
// profitability; total exact arguments and the join domain prove legality.
func (builder *QueryBuilder) pushDownGroupedMeasures(rootID int32) int32 {
	if builder.optimizerHints != nil && builder.optimizerHints.aggPushDown != 0 {
		return rootID
	}
	parents := make(map[int32]int)
	var count func(int32)
	count = func(id int32) {
		parents[id]++
		if parents[id] > 1 {
			return
		}
		for _, child := range builder.qry.Nodes[id].Children {
			count(child)
		}
	}
	count(rootID)
	skippedCurrentRoot := false
	for _, stepRoot := range builder.qry.Steps {
		if stepRoot == rootID && !skippedCurrentRoot {
			skippedCurrentRoot = true
			continue
		}
		count(stepRoot)
	}
	outputs := make(map[[2]int32]*plan.Expr)
	var visit func(int32) int32
	visit = func(id int32) int32 {
		n := builder.qry.Nodes[id]
		if parents[id] != 1 {
			return id
		}
		for i, child := range n.Children {
			n.Children[i] = visit(child)
		}
		if n.NodeType != plan.Node_AGG || len(n.Children) != 1 ||
			len(n.BindingTags) != 2 || len(n.GroupBy) == 0 || len(n.AggList) == 0 ||
			slices.Contains(n.GroupingFlag, false) || len(n.PhysicalEqualityKeyList) != 0 ||
			!scalarAggPlainNode(n) {
			return id
		}
		join := builder.qry.Nodes[n.Children[0]]
		if parents[join.NodeId] != 1 || join.NodeType != plan.Node_JOIN ||
			(join.JoinType != plan.Node_INNER && join.JoinType != plan.Node_LEFT) || len(join.Children) != 2 ||
			joinNodeHasLocalSemantics(join) || join.FilterIsBarrier || builder.joinOwnsConstantDiagnostic(join) {
			return id
		}
		if builder.pushRangeCount(n, join, parents, outputs) || join.JoinType != plan.Node_INNER {
			return id
		}
		for side := range join.Children {
			if result, ok := builder.pushGroupedMeasureSide(n, join, side, parents[join.Children[side]] == 1, outputs); ok {
				return result
			}
		}
		return id
	}
	rootID = visit(rootID)
	if len(outputs) != 0 {
		builder.applyEffectlessAggRemap(rootID, outputs)
	}
	return rootID
}

func (builder *QueryBuilder) pushGroupedMeasureSide(
	agg, join *plan.Node, side int, privateFact bool, outputs map[[2]int32]*plan.Expr,
) (int32, bool) {
	fact := builder.qry.Nodes[join.Children[side]]
	dim := builder.qry.Nodes[join.Children[1-side]]
	if dim.NodeType != plan.Node_TABLE_SCAN || len(dim.BindingTags) != 1 ||
		!scalarAggPlainNode(dim) || dim.FilterIsBarrier || fact.Stats == nil ||
		dim.Stats == nil || fact.Stats.Outcnt <= 1 || dim.Stats.Outcnt <= 0 ||
		len(builder.scalarReaggAliases[agg.NodeId]) != 0 {
		return 0, false
	}
	pk, ok := sqlEqualityCompatiblePrimaryKeyColumnPositions(dim.TableDef)
	if !ok || len(join.OnList) != len(pk) {
		return 0, false
	}
	// A blocking partial aggregate can change which join input is built first.
	// Prove both complete inputs total: an empty build used to skip the other
	// input's predicates/projections, not just the SUM argument. Statistics may
	// choose profitability but cannot prove those evaluations safe.
	if !builder.scalarRuntimeFilterSiblingIsSafeToSkip(fact.NodeId) ||
		!builder.scalarRuntimeFilterSiblingIsSafeToSkip(dim.NodeId) {
		return 0, false
	}
	factTags := make(map[int32]bool)
	for _, tag := range builder.enumerateTags(fact.NodeId) {
		factTags[tag] = true
	}
	keys := make([]*plan.Expr, 0, len(join.OnList)+len(agg.GroupBy))
	keyPos := make(map[[2]int32]int32)
	addKey := func(expr *plan.Expr) bool {
		col := expr.GetCol()
		if col == nil || !factTags[col.RelPos] || !types.T(expr.Typ.Id).IsInteger() {
			return false
		}
		ref := [2]int32{col.RelPos, col.ColPos}
		if _, found := keyPos[ref]; !found {
			keyPos[ref] = int32(len(keys))
			keys = append(keys, DeepCopyExpr(expr))
		}
		return true
	}
	var dimKeys []int32
	for _, on := range join.OnList {
		fn := on.GetF()
		if fn == nil || fn.Func == nil || !IsEqualFunc(fn.Func.Obj) || len(fn.Args) != 2 ||
			!sqlEqualityJoinUsesOneIdentityDomain(fn.Args[0].Typ, fn.Args[1].Typ) {
			return 0, false
		}
		f, d := fn.Args[0], fn.Args[1]
		if c := d.GetCol(); c == nil || c.RelPos != dim.BindingTags[0] {
			f, d = d, f
		}
		c := d.GetCol()
		if c == nil || c.RelPos != dim.BindingTags[0] || !addKey(f) {
			return 0, false
		}
		dimKeys = append(dimKeys, c.ColPos)
	}
	if !containsAllSQLEqualityCompatiblePKs(dimKeys, dim.TableDef) {
		return 0, false
	}
	if len(pk) == 1 && len(keys) == 1 {
		if id, ok := builder.pushKeyedLookupAfterCount(agg, join, fact, dim, side, keys[0], dimKeys[0], factTags, privateFact, outputs); ok {
			return id, true
		}
	}
	joinKeyCount := len(keys)
	for _, group := range agg.GroupBy {
		col := group.GetCol()
		if col == nil || (col.RelPos != dim.BindingTags[0] && !addKey(group)) {
			return 0, false
		}
	}
	partials := agg.AggList
	var guards []dimSumGuard
	for _, measure := range agg.AggList {
		if !builder.canPreaggregateMeasure(measure, factTags) {
			partials, guards = builder.factorDimGuardedSums(agg, dim, fact, factTags)
			if guards == nil {
				return 0, false
			}
			break
		}
	}
	// Legacy estimate: the dimension's unique domain stands in for the fact
	// join-key tuple. It does not count orphan, NULL or dimension-filtered
	// fact keys, so it is only used with the original equal-cost gate.
	groups := estimateNDVAfterSelection(dim.Stats.Outcnt, fact.Stats)
	// The join-aware estimate counts the partial groups from the fact keys.
	partialGroups, partialOK := builder.groupedJoinKeyTupleNdv(keys[:joinKeyCount])
	if partialOK {
		partialGroups = estimateNDVAfterSelection(partialGroups, fact.Stats)
	}
	for _, key := range keys[joinKeyCount:] {
		ndv := getExprNdv(key, builder)
		if builder.groupedSumKeyIsConstant(fact.NodeId, key) {
			ndv = 1
		}
		if ndv <= 0 || math.IsNaN(ndv) || math.IsInf(ndv, 0) {
			return 0, false
		}
		groups *= ndv
		partialGroups *= ndv
	}
	var wideTypes, keyTypes []plan.Type
	for _, group := range agg.GroupBy {
		wideTypes = append(wideTypes, group.Typ)
	}
	if guards != nil {
		// Orphans also enter a group before the lookup; the dimension's size
		// cannot stand in for distinct fact keys here.
		partialOK = false
		groups = 1
		for _, key := range keys {
			ndv := getExprNdv(key, builder)
			if fact.NodeType == plan.Node_UNION_ALL {
				units, d := builder.guardedFactKey(fact, key.GetCol().ColPos, make(map[int32]bool))
				if units == 0 {
					return 0, false
				}
				ndv = d
			}
			if !(ndv >= 1) || math.IsInf(ndv, 0) {
				return 0, false
			}
			groups = min(fact.Stats.Outcnt, groups*(ndv+1))
		}
		seen := make(map[[2]int32]bool)
		for _, group := range agg.GroupBy {
			c := group.GetCol()
			seen[[2]int32{c.RelPos, c.ColPos}] = true
		}
		for _, guard := range guards {
			c := guard.column.GetCol()
			k := [2]int32{c.RelPos, c.ColPos}
			if !seen[k] {
				seen[k] = true
				wideTypes = append(wideTypes, guard.column.Typ)
			}
		}
	}
	for _, key := range keys {
		keyTypes = append(keyTypes, key.Typ)
	}
	wide, wideOK := MaterializedDeclaredRowSize(wideTypes)
	narrow, narrowOK := MaterializedDeclaredRowSize(keyTypes)
	legacyGroups, ok := groupedLegacyGroups(agg, groups, partialGroups, partialOK)
	if !wideOK || !narrowOK || !ok {
		return 0, false
	}
	if !groupedPreaggregationPays(fact.Stats.Outcnt, legacyGroups, wide, narrow) &&
		(!partialOK || !groupedDimensionUnfiltered(dim) || join.Stats == nil ||
			!groupedJoinAwarePreaggregationPays(fact.Stats.Outcnt, partialGroups, join.Stats.Outcnt, wide, narrow)) {
		return 0, false
	}

	partialTags := []int32{builder.genNewBindTag(), builder.genNewBindTag()}
	finalTags := []int32{builder.genNewBindTag(), builder.genNewBindTag()}
	projectTag := builder.genNewBindTag()
	keyRefs := make(map[[2]int32]*plan.Expr, len(keys))
	for ref, pos := range keyPos {
		keyRefs[ref] = GetColExpr(keys[pos].Typ, partialTags[0], pos)
	}
	merged := make([]*plan.Expr, len(agg.AggList))
	project := make([]*plan.Expr, 0, len(agg.GroupBy)+len(agg.AggList))
	localRefs := make(map[[2]int32]*plan.Expr)
	for i, group := range agg.GroupBy {
		project = append(project, GetColExpr(group.Typ, finalTags[0], int32(i)))
		localRefs[[2]int32{agg.BindingTags[0], int32(i)}] = project[i]
	}
	for i, measure := range agg.AggList {
		var err error
		pos := i
		if guards != nil {
			pos = guards[i].partial
		}
		arg := GetColExpr(partials[pos].Typ, partialTags[1], int32(pos))
		if guards != nil {
			arg, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{
				DeepCopyExpr(guards[i].predicate), arg, makePlan2NullConstExprWithType(),
			})
			if err != nil || !samePlanType(arg.Typ, partials[pos].Typ) {
				return 0, false
			}
		}
		merge, isCount := groupedMeasureMergeName(measure)
		merged[i], err = BindFuncExprImplByPlanExpr(builder.GetContext(), merge, []*plan.Expr{arg})
		if err != nil {
			return 0, false
		}
		restored, err := builder.scalarTotalValue(GetColExpr(merged[i].Typ, finalTags[1], int32(i)), measure.Typ)
		if err != nil {
			return 0, false
		}
		if isCount {
			// SUM widens COUNT's BIGINT and is nullable. The merged sum equals
			// the original count and every final group has a partial count, so
			// COALESCE never applies; it lets later passes derive NOT NULL.
			restored, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "coalesce",
				[]*plan.Expr{restored, makePlan2Int64ConstExprWithType(0)})
			if err != nil || types.T(restored.Typ.Id) != types.T_int64 || !restored.Typ.NotNullable {
				return 0, false
			}
			restored.Typ = measure.Typ
		}
		project = append(project, restored)
		localRefs[[2]int32{agg.BindingTags[1], int32(i)}] = restored
	}
	ctx := builder.ctxByNode[agg.NodeId]
	partialID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{fact.NodeId}, BindingTags: partialTags,
		GroupBy: keys, AggList: DeepCopyExprList(partials), SpillMem: builder.aggSpillMem,
	}, ctx)
	join.Children[side] = partialID
	replaceColumnsForExprList(join.OnList, keyRefs)
	replaceColumnsForExprList(agg.GroupBy, keyRefs)
	replaceColumnsForExprList(agg.FilterList, localRefs)
	for ref, restored := range localRefs {
		pos := ref[1]
		if ref[0] == agg.BindingTags[1] {
			pos = int32(len(agg.GroupBy)) + ref[1]
		}
		outputs[ref] = GetColExpr(restored.Typ, projectTag, pos)
		builder.nameByColRef[[2]int32{projectTag, pos}] = builder.nameByColRef[ref]
	}
	for i, tag := range agg.BindingTags {
		delete(builder.tag2NodeID, tag)
		builder.tag2NodeID[finalTags[i]] = agg.NodeId
	}
	agg.BindingTags, agg.AggList = finalTags, merged
	projectID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT, Children: []int32{agg.NodeId},
		BindingTags: []int32{projectTag}, ProjectList: project,
	}, ctx)
	return projectID, true
}

// groupedJoinKeyTupleNdv bounds the distinct fact join-key tuples by the
// product of the per-key NDVs. Any unknown or non-finite NDV gives no bound.
func (builder *QueryBuilder) groupedJoinKeyTupleNdv(keys []*plan.Expr) (float64, bool) {
	if len(keys) == 0 {
		return 0, false
	}
	product := 1.0
	for _, key := range keys {
		ndv := getExprNdv(key, builder)
		if !finitePositive(ndv) {
			return 0, false
		}
		product *= ndv
	}
	return product, finitePositive(product)
}

// groupedPreaggregationPays is the original gate. With G partial groups out
// of F fact rows, it requires the saved final-aggregate work on wide keys to
// exceed the partial aggregate's work on narrow keys.
func groupedPreaggregationPays(factRows, groups, wide, narrow float64) bool {
	if groups <= 0 || groups >= factRows || math.IsNaN(groups) || math.IsInf(groups, 0) {
		return false
	}
	return (factRows-groups)*wide > factRows*narrow
}

// groupedLegacyGroups returns the partial-group estimate for the legacy gate.
// SUM/MIN/MAX keep the dimension bound. COUNT is new to this rewrite, and the
// dimension bound misses orphan, NULL and dimension-filtered fact keys, so
// COUNT requires the fact-key estimate and uses the larger of the two. It
// reports false when COUNT has no fact-key estimate, which rejects both rules.
func groupedLegacyGroups(agg *plan.Node, groups, partialGroups float64, partialOK bool) (float64, bool) {
	for _, measure := range agg.AggList {
		if fn := measure.GetF(); fn != nil && IsBuiltinFunction(fn, function.COUNT, function.STARCOUNT) {
			if !partialOK {
				return 0, false
			}
			return max(groups, partialGroups), true
		}
	}
	return groups, true
}

// groupedJoinAwarePreaggregationPays also prices the join. With F fact rows,
// J join output rows and Gp partial groups estimated from the fact keys:
//
//	before: probe F (narrow) + final aggregate J (wide)
//	after:  partial aggregate F (narrow) + probe Gp (narrow) + final aggregate <= Gp (wide)
//
// so the rewrite pays iff (J-Gp)*wide > Gp*narrow. A complete-PK INNER join
// outputs at most F rows, so J is clamped to F.
func groupedJoinAwarePreaggregationPays(factRows, partialGroups, joinRows, wide, narrow float64) bool {
	if !finitePositive(factRows) || !finitePositive(partialGroups) || partialGroups >= factRows ||
		!finitePositive(joinRows) || !finitePositive(wide) || !finitePositive(narrow) {
		return false
	}
	joinRows = min(joinRows, factRows)
	return (joinRows-partialGroups)*wide > partialGroups*narrow
}

// groupedDimensionUnfiltered reports whether the join can drop fact rows only
// through orphan keys. A filtered dimension can prune fact rows through the
// join and its runtime filters, which preaggregating every fact row would lose.
// Zero selectivity means unknown.
func groupedDimensionUnfiltered(dim *plan.Node) bool {
	return len(dim.FilterList) == 0 && len(dim.BlockFilterList) == 0 &&
		dim.Stats != nil && dim.Stats.Selectivity >= 1
}

// groupedMeasureMergeName returns the function that merges partial results of
// an admitted measure. COUNT merges with SUM and reports true so that the
// caller restores COUNT's result type.
func groupedMeasureMergeName(measure *plan.Expr) (string, bool) {
	fn := measure.GetF()
	if IsBuiltinFunction(fn, function.COUNT, function.STARCOUNT) {
		return "sum", true
	}
	return fn.Func.ObjName, false
}

func (builder *QueryBuilder) canPreaggregateMeasure(measure *plan.Expr, factTags map[int32]bool) bool {
	fn := measure.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 1 || fn.Args[0] == nil ||
		uint64(fn.Func.Obj)&function.Distinct != 0 || fn.AggConfig != nil {
		return false
	}
	arg := fn.Args[0]
	fid, _ := BuiltinFunctionID(fn)
	switch fid {
	case function.SUM:
		if !types.T(arg.Typ.Id).IsDecimal() || arg.Typ.Width > 38 || measure.Typ.Width < arg.Typ.Width+20 {
			return false
		}
		if _, total := builder.groupedSumIntegerDigits(arg, factTags); !total {
			return false
		}
	case function.MIN, function.MAX:
		// Extrema of exact values combine without widening or reordering errors.
		// A direct column cannot introduce a new error on an unmatched fact row.
		col := arg.GetCol()
		if col == nil || !factTags[col.RelPos] || arg.PreparedNumeric != nil || arg.AuxId < 0 ||
			!(types.T(arg.Typ.Id).IsInteger() || validDecimalPlanType(arg.Typ)) {
			return false
		}
	case function.COUNT, function.STARCOUNT:
		// Partial counts merge with SUM. Only a constant row marker or a
		// direct fact column is evaluated on unmatched fact rows.
		if types.T(measure.Typ.Id) != types.T_int64 || arg.PreparedNumeric != nil || arg.AuxId < 0 {
			return false
		}
		if fid == function.STARCOUNT {
			if lit := arg.GetLit(); lit == nil || lit.Isnull || lit.Src != nil {
				return false
			}
		} else if col := arg.GetCol(); col == nil || !factTags[col.RelPos] {
			return false
		}
	default:
		return false
	}
	return canonicalBoundFunction(builder.GetContext(), measure, fn.Func.ObjName)
}

func (builder *QueryBuilder) groupedSumKeyIsConstant(id int32, key *plan.Expr) bool {
	n := builder.qry.Nodes[id]
	if n.NodeType == plan.Node_TABLE_SCAN {
		for _, pred := range n.FilterList {
			fn := pred.GetF()
			if fn == nil || fn.Func == nil || !IsEqualFunc(fn.Func.Obj) || len(fn.Args) != 2 ||
				fn.Args[0] == nil || fn.Args[1] == nil || !sqlEqualityJoinUsesOneIdentityDomain(fn.Args[0].Typ, fn.Args[1].Typ) {
				continue
			}
			for i, arg := range fn.Args {
				if col := arg.GetCol(); col != nil && sqlEqualityJoinUsesOneIdentityDomain(arg.Typ, key.Typ) && col.RelPos == key.GetCol().RelPos && col.ColPos == key.GetCol().ColPos {
					if lit := fn.Args[1-i].GetLit(); lit != nil && !lit.Isnull && lit.Src == nil {
						return true
					}
				}
			}
		}
	}
	if n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_INNER {
		for _, child := range n.Children {
			if builder.groupedSumKeyIsConstant(child, key) {
				return true
			}
		}
	}
	return false
}

// Prove a strict 10^digits bound from declared domains, not sampled extrema.
// Only total exact decimal operations may move before a filtering join: an
// error-producing unmatched row must remain unobserved, just as before.
func (builder *QueryBuilder) groupedSumIntegerDigits(expr *plan.Expr, tags map[int32]bool) (int32, bool) {
	if expr == nil || expr.PreparedNumeric != nil || expr.AuxId < 0 ||
		!types.T(expr.Typ.Id).IsDecimal() || expr.Typ.Width <= 0 || expr.Typ.Width > 38 ||
		expr.Typ.Scale < 0 || expr.Typ.Scale > expr.Typ.Width {
		return 0, false
	}
	capacity := expr.Typ.Width - expr.Typ.Scale
	if col := expr.GetCol(); col != nil {
		return capacity, tags[col.RelPos]
	}
	if lit := expr.GetLit(); lit != nil {
		return capacity, lit.Src == nil
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 2 {
		return 0, false
	}
	left, ok := builder.groupedSumIntegerDigits(fn.Args[0], tags)
	if !ok {
		return 0, false
	}
	var digits int32
	switch fn.Func.ObjName {
	case "cast":
		if fn.Args[1].GetT() == nil || expr.Typ.Scale < fn.Args[0].Typ.Scale ||
			!canonicalExactAffineIntegerCast(builder.GetContext(), expr) {
			return 0, false
		}
		digits = left
	case "+", "-":
		right, total := builder.groupedSumIntegerDigits(fn.Args[1], tags)
		if !total || !canonicalBoundFunction(builder.GetContext(), expr, fn.Func.ObjName) {
			return 0, false
		}
		digits = max(left, right) + 1
	case "/":
		denom := fn.Args[1]
		lit := denom.GetLit()
		id, overload := function.DecodeOverloadID(fn.Func.Obj)
		if lit == nil || lit.Src != nil || lit.Isnull || denom.PreparedNumeric != nil || denom.Typ.Scale != 0 ||
			id != function.DIV || overload != 0 {
			return 0, false
		}
		// Preserve the already bound expression verbatim. Decimal division's
		// binder can refine precision from the original operands; rebinding its
		// widened argument casts is not idempotent and loses that refinement.
		positiveInteger := false
		switch v := lit.Value.(type) {
		case *plan.Literal_Decimal64Val:
			positiveInteger = v.Decimal64Val.A > 0
		case *plan.Literal_Decimal128Val:
			positiveInteger = v.Decimal128Val.B == 0 && v.Decimal128Val.A > 0
		}
		if !positiveInteger {
			return 0, false
		}
		digits = left + 1 // includes a possible rounding carry
	default:
		return 0, false
	}
	return digits, digits <= capacity
}
