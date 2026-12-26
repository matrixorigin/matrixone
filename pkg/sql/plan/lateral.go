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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// Keep the existing predicate pull-up for transparent derived tables. A
// reduction, page or projected reference instead needs the parameter domain
// of the enclosing subquery. That input isn't available until flattening.
func (builder *QueryBuilder) deferDerivedCorrelation(id int32, ctx *BindContext) error {
	found := false
	invalid := builder.subtreeContains(id, func(n *plan.Node) bool {
		valid := true
		visitDerivedExprs(n, func(e *Expr) {
			if c := e.GetCorr(); c != nil {
				found = true
				if !derivedAncestor(ctx, c.RelPos) {
					valid = false
				}
			}
		})
		return !valid
	})
	if invalid || !found {
		return moerr.NewNYI(builder.GetContext(), "correlated subquery in FROM clause")
	}
	ctx.derivedDomain, ctx.isCorrelated = true, true
	return nil
}

// Binding tags survive binder-less FROM contexts. Count ownership instead
// of decrementing depth through those contexts, including empty SELECTs.
func derivedAncestor(ctx *BindContext, tag int32) bool {
	for scope := ctx.parent; scope != nil; scope = scope.parent {
		if ownsDerivedColumn(scope, tag) {
			return true
		}
		if binder, ok := scope.binder.(*TableBinder); ok && ownsDerivedColumn(binder.ctx, tag) {
			return true
		}
	}
	return false
}

// A subquery inside a derived table can refer both to the derived input
// and to an enclosing query. Resolve the local captures now and leave the
// others for the enclosing domain, including across a MARK join.
func (builder *QueryBuilder) forwardDerivedCapture(root int32, ctx *BindContext) bool {
	if ctx.memberConsumer != derivedMember {
		return false
	}
	return builder.subtreeContains(root, func(n *plan.Node) bool {
		forward := false
		visitDerivedExprs(n, func(e *Expr) {
			if c := e.GetCorr(); c != nil && !ownsDerivedColumn(ctx, c.RelPos) && derivedAncestor(ctx, c.RelPos) {
				forward = true
			}
		})
		return forward
	})
}

func ownsDerivedColumn(ctx *BindContext, tag int32) bool {
	return ctx.bindingByTag[tag] != nil || tag > 0 && (tag == ctx.groupTag || tag == ctx.aggregateTag || tag == ctx.projectTag || tag == ctx.resultTag)
}

// A tuple includes precisely the referenced columns, in plan traversal
// order. serial_full includes NULL markers. Only the copied parameter input
// is deduplicated. The original bag remains the probe side of the final join.
type derivedDomain struct {
	*QueryBuilder
	outer         int32
	ctx           *BindContext
	columns       []*Expr
	filters       []*Expr
	key           *Expr
	captures      map[[2]int32]bool
	dependent     map[int32]bool
	localCaptures int
}

type derivedInput struct {
	id     int32
	key    *Expr
	values map[[2]int32]*Expr
}

func visitDerivedExprs(n *plan.Node, fn func(*Expr)) {
	visit := func(e *Expr) error { fn(e); return nil }
	for _, list := range [][]*Expr{n.ProjectList, n.FilterList, n.OnList, n.GroupBy, n.AggList, n.WinSpecList, n.BlockFilterList, n.TblFuncExprList} {
		for _, e := range list {
			_ = visitPlanExprTree(e, visit)
		}
	}
	for _, e := range []*Expr{n.Limit, n.Offset, n.SingleJoinDistinctKey} {
		_ = visitPlanExprTree(e, visit)
	}
	for _, col := range n.RowsetData.GetCols() {
		for _, row := range col.Data {
			_ = visitPlanExprTree(row.Expr, visit)
		}
	}
	for _, order := range n.OrderBy {
		_ = visitPlanExprTree(order.Expr, visit)
	}
}

func (d *derivedDomain) collect(id int32, owner *BindContext) bool {
	n := d.qry.Nodes[id]
	dependent := false
	visitDerivedExprs(n, func(e *Expr) {
		if c := e.GetCorr(); c != nil {
			if !ownsDerivedColumn(owner, c.RelPos) {
				d.ctx.derivedDomain, d.ctx.isCorrelated = true, true
				return
			}
			dependent = true
			ref := [2]int32{c.RelPos, c.ColPos}
			if !d.captures[ref] {
				d.captures[ref] = true
				d.columns = append(d.columns, DeepCopyExpr(e))
			}
		}
	})
	if dependent {
		d.localCaptures++
	}
	for _, child := range n.Children {
		if d.collect(child, owner) {
			dependent = true
		}
	}
	d.dependent[id] = dependent
	return dependent
}

// Guard the copy, including chained LATERAL joins. Rebinding a volatile
// source would compute a different domain. Bound expansion before cloning
// any input, since every set arm and implicit aggregate needs its own copy.
func (d *derivedDomain) validate(root int32) error {
	for _, e := range d.columns {
		if !function.SerialTypeSupported(types.T(e.Typ.Id)) {
			return moerr.NewNotSupported(d.GetContext(), "LATERAL parameter type")
		}
	}
	size, copies := 0, 1+d.localCaptures
	var windows []*plan.Node
	unsafe := d.subtreeContains(d.outer, func(n *plan.Node) bool {
		size++
		switch n.NodeType {
		case plan.Node_TABLE_SCAN, plan.Node_VALUE_SCAN, plan.Node_JOIN, plan.Node_FILTER, plan.Node_PROJECT, plan.Node_AGG, plan.Node_DISTINCT, plan.Node_SORT, plan.Node_WINDOW, plan.Node_PARTITION, plan.Node_UNION, plan.Node_UNION_ALL:
		default:
			return true
		}
		switch n.NodeType {
		case plan.Node_WINDOW:
			windows = append(windows, n)
		case plan.Node_AGG:
			if !d.repeatableGrouping(n) {
				return true
			}
		case plan.Node_DISTINCT:
			// Equal display values can have different bytes. A private
			// domain already groups by its full serialized tuple.
			if d.derivedDomainKeys[n.NodeId] == nil && !d.unionDistinctInputRepeatable(n) {
				return true
			}
		case plan.Node_UNION:
			for _, e := range n.ProjectList {
				if !unionRawEqualityType(e.Typ) {
					return true
				}
			}
		}
		return n.NotCacheable || len(n.LockTargets) > 0 || n.RankOption != nil || n.Limit != nil || n.Offset != nil || !repeatableDerivedNode(n)
	})
	if unsafe || d.isForUpdate || d.inLockingSelect {
		return moerr.NewNotSupported(d.GetContext(), "LATERAL requires a repeatable left input")
	}
	unsafe = d.subtreeContains(root, func(n *plan.Node) bool {
		switch n.NodeType {
		case plan.Node_JOIN:
			if n.JoinType != plan.Node_INNER && n.JoinType != plan.Node_LEFT && n.JoinType != plan.Node_MARK && n.JoinType != plan.Node_SINGLE && d.dependent[n.NodeId] {
				return true
			}
			if d.dependent[n.Children[1]] {
				copies++
			}
		case plan.Node_AGG:
			if slices.Contains(n.GroupingFlag, false) {
				return true
			}
			if len(n.GroupBy) == 0 {
				for _, agg := range n.AggList {
					if aggexec.GetEmptyResultKind(agg.GetF().Func.Obj&function.DistinctMask) == aggexec.EmptyResultUnsupported {
						return true
					}
				}
				copies++
			}
		case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_DISTINCT, plan.Node_SORT, plan.Node_WINDOW, plan.Node_PARTITION, plan.Node_TABLE_SCAN, plan.Node_VALUE_SCAN:
		default:
			if !isSetOperation(n.NodeType) {
				return true
			}
			copies++
		}
		return n.RankOption != nil || !repeatableDerivedNode(n)
	})
	if unsafe {
		return moerr.NewNotSupported(d.GetContext(), "unsupported dependent derived table input for LATERAL evaluation")
	}
	const maxDerivedNodes = 8192
	// Each local capture can need another domain after a projection.
	// Allow for grouping, projection, DISTINCT and the attachment join,
	// plus the window, filter and aggregate completion at each boundary.
	if (size+4)*copies+len(d.qry.Nodes)+4*len(d.dependent) > maxDerivedNodes {
		return moerr.NewNotSupported(d.GetContext(), "LATERAL plan too large")
	}
	// Refine ties on the original producer *before* taking any copies.
	for _, window := range windows {
		if !d.stabilizeWindow(window) {
			return moerr.NewNotSupported(d.GetContext(), "LATERAL cannot replay this window input")
		}
	}
	return nil
}

func repeatableDerivedNode(n *plan.Node) bool {
	// Rowset values are evaluated by VALUE_SCAN before a binding can
	// be attached. They cannot refer to the parameter input.
	if n.DedupJoinCtx != nil || n.Limit != nil && hasCorrCol(n.Limit) || n.Offset != nil && hasCorrCol(n.Offset) {
		return false
	}
	for _, col := range n.RowsetData.GetCols() {
		for _, row := range col.Data {
			if hasCorrCol(row.Expr) {
				return false
			}
		}
	}
	stable := true
	visitDerivedExprs(n, func(e *Expr) {
		if f := e.GetF(); f != nil {
			if function.EvaluationCountMatters(f.Func.Obj&function.DistinctMask, f.Args...) || function.MayWarnOnIntegerCast(f) {
				stable = false
			}
			if overload, ok := function.GetFunctionByIdWithoutError(f.Func.Obj & function.DistinctMask); ok && overload.CannotFold() && !overload.IsAgg() && !overload.IsWin() {
				stable = false
			}
		}
	})
	return stable
}

// Replaying an ordered aggregate, or an arbitrary representative of a
// group, is only deterministic when the grouping fixes its input row.
func (d *derivedDomain) repeatableGrouping(n *plan.Node) bool {
	for _, e := range n.GroupBy {
		if !exactHashJoinEquality(e, e) {
			return false
		}
	}
	for _, agg := range n.AggList {
		// Parallel partial aggregates need not merge in the same order twice.
		// Admit only proven commutative, associative, representation-canonical
		// aggregates without requiring the grouping to fix each input row.
		typ := types.T(agg.Typ.Id)
		id, _ := function.DecodeOverloadID(agg.GetF().Func.Obj & function.DistinctMask)
		var repeatable bool
		switch id {
		case function.COUNT, function.STARCOUNT,
			function.BIT_AND, function.BIT_OR, function.BIT_XOR,
			function.BITMAP_CONSTRUCT_AGG, function.BITMAP_OR_AGG,
			function.HLL_ADD_AGG, function.HLL_MERGE_AGG,
			function.APPROX_COUNT, function.APPROX_COUNT_DISTINCT:
			repeatable = true
		case function.SUM, function.AVG, function.MIN, function.MAX, function.MEDIAN:
			repeatable = typ != types.T_float32 && typ != types.T_float64 &&
				typ != types.T_array_float32 && typ != types.T_array_float64
		}
		if !repeatable {
			key := d.paginationOuterIdentity(n.Children[0])
			return key != nil && !slices.Contains(n.GroupingFlag, false) && slices.ContainsFunc(n.GroupBy, func(e *Expr) bool { return sameDerivedColumn(e, key) })
		}
	}
	return true
}

func (builder *QueryBuilder) markPlanNodeMutated(id int32) {
	if builder.mutatedPlanNodes == nil {
		builder.mutatedPlanNodes = make(map[int32]bool)
	}
	builder.mutatedPlanNodes[id] = true
}

func sameDerivedColumn(a, b *Expr) bool {
	x, y := a.GetCol(), b.GetCol()
	return x != nil && y != nil && x.RelPos == y.RelPos && x.ColPos == y.ColPos
}

// A row number can be observed by a later LATERAL even after LIMIT has
// become a window filter. Complete its ordering on the original input so
// an independent copy cannot pick another peer. RANK must retain its peers.
func (d *derivedDomain) stabilizeWindow(n *plan.Node) bool {
	w := n.WinSpecList[0].GetW()
	switch w.Name {
	case "rank", "dense_rank":
		return true
	case "row_number":
		keys := d.replayKeys(n.Children[0])
		for _, key := range keys {
			if slices.ContainsFunc(w.PartitionBy, func(e *Expr) bool { return sameDerivedColumn(key, e) }) ||
				slices.ContainsFunc(w.OrderBy, func(o *plan.OrderBySpec) bool { return sameDerivedColumn(key, o.Expr) }) {
				continue
			}
			w.OrderBy = append(w.OrderBy, &plan.OrderBySpec{Expr: key, Flag: plan.OrderBySpec_INTERNAL})
			d.markPlanNodeMutated(n.NodeId)
		}
		return len(keys) > 0
	default:
		return false
	}
}

// A scan contributes its primary key or physical row ID. A parameter
// relation is unique on its serialized tuple. Their product identifies
// each candidate, including under a projection below a pagination window.
func (d *derivedDomain) replayKeys(id int32) []*Expr {
	if key := d.derivedDomainKeys[id]; key != nil {
		return []*Expr{DeepCopyExpr(key)}
	}
	n := d.qry.Nodes[id]
	switch n.NodeType {
	case plan.Node_TABLE_SCAN:
		if key := d.paginationOuterIdentity(id); key != nil {
			return []*Expr{key}
		}
	case plan.Node_FILTER, plan.Node_SORT, plan.Node_PARTITION, plan.Node_WINDOW:
		return d.replayKeys(n.Children[0])
	case plan.Node_JOIN:
		if n.JoinType == plan.Node_INNER || n.JoinType == plan.Node_LEFT {
			left, right := d.replayKeys(n.Children[0]), d.replayKeys(n.Children[1])
			if len(left) > 0 && len(right) > 0 {
				return append(left, right...)
			}
		}
	case plan.Node_PROJECT:
		keys := d.replayKeys(n.Children[0])
		for i, key := range keys {
			pos := slices.IndexFunc(n.ProjectList, func(e *Expr) bool { return sameDerivedColumn(key, e) })
			if pos < 0 {
				keys[i] = d.pullupThroughProj(d.ctx, n, n.BindingTags[0], key)
				d.markPlanNodeMutated(n.NodeId)
			} else {
				keys[i] = GetColExpr(key.Typ, n.BindingTags[0], int32(pos))
			}
		}
		return keys
	}
	return nil
}

func (builder *QueryBuilder) decorrelateDerived(outer, root int32, owner, ctx *BindContext, join plan.Node_JoinType, demand *Expr) (int32, *Expr, error) {
	d := derivedDomain{QueryBuilder: builder, outer: outer, ctx: ctx, captures: make(map[[2]int32]bool), dependent: make(map[int32]bool)}
	if !d.collect(root, owner) {
		return root, nil, nil
	}
	// Direction is a property of a dependency on this edge, including
	// references forwarded by nested joins. An independent RHS is legal.
	if join != plan.Node_INNER && join != plan.Node_LEFT {
		return 0, nil, moerr.NewInvalidInput(builder.GetContext(), "dependent LATERAL requires an INNER, CROSS or LEFT join")
	}
	if demand != nil {
		d.filters = []*Expr{demand}
	}
	if err := d.validate(root); err != nil {
		return 0, nil, err
	}
	key, err := BindFuncExprImplByPlanExpr(builder.GetContext(), function.SerialFullFunctionName, DeepCopyExprList(d.columns))
	if err != nil {
		return 0, nil, err
	}
	key.Typ.NotNullable = true
	d.key = key
	out, err := d.partition(root)
	if err != nil {
		return 0, nil, err
	}
	probe := DeepCopyExpr(key)
	_ = visitPlanExprTree(probe, func(e *Expr) error {
		if c := e.GetCorr(); c != nil {
			e.Expr = &plan.Expr_Col{Col: &plan.ColRef{RelPos: c.RelPos, ColPos: c.ColPos}}
		}
		return nil
	})
	on, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*Expr{probe, out.key})
	return out.id, on, err
}

func (d *derivedDomain) domain() derivedInput {
	id, key, values := d.copyCorrelatedSetValueDomain(d.outer, d.ctx, d.filters, d.columns, d.key)
	if d.derivedDomainKeys == nil {
		d.derivedDomainKeys = make(map[int32]*Expr)
	}
	d.derivedDomainKeys[id] = key
	return derivedInput{id, key, values}
}

// Attach the tuple at the input of the first dependent expression. A
// projection or aggregate hides the source columns, so a later capture can
// recover them by joining the private key to its unique parameter tuple.
func (d *derivedDomain) attach(input derivedInput) (derivedInput, error) {
	src := d.domain()
	if singleRowSetInput(d.qry.Nodes[input.id]) {
		return src, nil
	}
	join := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{input.id, src.id}, SpillMem: d.joinSpillMem}
	if input.key != nil {
		eq, err := BindFuncExprImplByPlanExpr(d.GetContext(), "=", []*Expr{input.key, DeepCopyExpr(src.key)})
		if err != nil {
			return derivedInput{}, err
		}
		join.OnList = []*Expr{eq}
	}
	src.id = d.appendNode(join, d.ctx)
	return src, nil
}

func (d *derivedDomain) partition(id int32) (derivedInput, error) {
	n := d.qry.Nodes[id]
	// Independent inputs, including shared CTE producers, keep their
	// original schema. Attach the domain above the entire input.
	if len(n.Children) == 0 || !d.dependent[id] {
		return d.attach(derivedInput{id: id})
	}
	// PARTITION orders the input of this specific WINDOW. Any attachment
	// needed by a window argument must happen before that ordering.
	child := &n.Children[0]
	if part := d.qry.Nodes[*child]; n.NodeType == plan.Node_WINDOW && part.NodeType == plan.Node_PARTITION {
		child = &part.Children[0]
	}
	in, err := d.partition(*child)
	if err != nil {
		return derivedInput{}, err
	}
	if in.values == nil {
		needed := false
		visitDerivedExprs(n, func(e *Expr) {
			if c := e.GetCorr(); c != nil && d.captures[[2]int32{c.RelPos, c.ColPos}] {
				needed = true
			}
		})
		if needed {
			in, err = d.attach(in)
			if err != nil {
				return derivedInput{}, err
			}
		}
	}
	*child = in.id
	visitDerivedExprs(n, func(e *Expr) {
		if c := e.GetCorr(); c != nil {
			if v := in.values[[2]int32{c.RelPos, c.ColPos}]; v != nil {
				*e = *DeepCopyExpr(v)
			}
		}
	})
	in.id = id
	switch {
	case n.NodeType == plan.Node_JOIN:
		if d.dependent[n.Children[1]] {
			right, err := d.partition(n.Children[1])
			if err != nil {
				return derivedInput{}, err
			}
			eq, err := BindFuncExprImplByPlanExpr(d.GetContext(), "=", []*Expr{DeepCopyExpr(in.key), right.key})
			if err != nil {
				return derivedInput{}, err
			}
			n.Children[1] = right.id
			n.OnList = append(n.OnList, eq)
		}
	case isSetOperation(n.NodeType):
		right, err := d.partition(n.Children[1])
		if err != nil {
			return derivedInput{}, err
		}
		// Pagination leaves a FILTER above the window. Re-establish the
		// arm's positional schema before UNION pruning or comparison.
		in.id = n.Children[0]
		left := d.setArm(in, n.ProjectList)
		right = d.setArm(right, n.ProjectList)
		n.Children[0], n.Children[1] = left.id, right.id
		for i, e := range n.ProjectList {
			n.ProjectList[i] = GetColExpr(e.Typ, left.key.GetCol().RelPos, int32(i))
		}
		in.id, in.key = id, left.key
		fallthrough
	case n.NodeType == plan.Node_PROJECT:
		in.key = d.pullupThroughProj(d.ctx, n, n.BindingTags[0], in.key)
		in.values = nil
	case n.NodeType == plan.Node_AGG:
		implicit := len(n.GroupBy) == 0
		in.key = d.pullupThroughAgg(d.ctx, n, n.BindingTags[0], in.key)
		in.values = nil
		if implicit {
			in.id, in.key, err = d.completeCorrelatedSetAggregate(id, in.key, func() (int32, *Expr) {
				params := d.domain()
				return params.id, params.key
			}, d.ctx)
			if err != nil {
				return derivedInput{}, err
			}
		}
	case n.NodeType == plan.Node_WINDOW:
		d.addWindowPartitionKeys(n, []*Expr{in.key}, d.ctx)
	}
	if n.Limit != nil || n.Offset != nil {
		in.id, err = d.page(in, n)
	}
	return in, err
}

func (d *derivedDomain) setArm(arm derivedInput, visible []*Expr) derivedInput {
	n := d.qry.Nodes[arm.id]
	if n.NodeType == plan.Node_PROJECT || isSetOperation(n.NodeType) {
		return arm
	}
	source := arm.key.GetCol().RelPos
	if n.NodeType == plan.Node_JOIN {
		// An independent arm was attached above its output projection.
		// Its visible columns and the domain key have different owners.
		source = d.qry.Nodes[n.Children[0]].BindingTags[0]
	}
	cols := make([]*Expr, len(visible)+1)
	for i, e := range visible {
		cols[i] = GetColExpr(e.Typ, source, int32(i))
	}
	cols[len(visible)] = arm.key
	tag := d.genNewBindTag()
	id := d.appendNode(&plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{arm.id}, BindingTags: []int32{tag}, ProjectList: cols}, d.ctx)
	return derivedInput{id: id, key: GetColExpr(arm.key.Typ, tag, int32(len(visible)))}
}

func (d *derivedDomain) page(in derivedInput, n *plan.Node) (int32, error) {
	// An empty page is empty for every binding. Preserve the compiler's
	// early stop and the original table and parameter dependencies.
	if limit, literal := getLiteralUint64(n.Limit); literal && limit == 0 {
		return in.id, nil
	}
	limit, offset := n.Limit, n.Offset
	n.Limit, n.Offset = nil, nil
	// Consume the sort inside the window. Global sorting would mix bindings.
	if n.NodeType == plan.Node_SORT {
		in.id = n.Children[0]
	}
	window, rn, err := d.appendPaginationWindow(in.id, d.ctx, []*Expr{in.key}, n.OrderBy, "row_number", nil)
	if err != nil {
		return 0, err
	}
	var filters []*Expr
	if offset != nil {
		lower, err := BindFuncExprImplByPlanExpr(d.GetContext(), ">", []*Expr{DeepCopyExpr(rn), DeepCopyExpr(offset)})
		if err != nil {
			return 0, err
		}
		filters = append(filters, lower)
		if limit != nil {
			// Both bounds are uint64 and can be prepared parameters. Widen
			// before addition so OFFSET + LIMIT never wraps.
			wide := plan.Type{Id: int32(types.T_decimal128), Width: 22}
			a, err := makePlan2CastExpr(d.GetContext(), limit, wide)
			if err != nil {
				return 0, err
			}
			b, err := makePlan2CastExpr(d.GetContext(), offset, wide)
			if err != nil {
				return 0, err
			}
			limit, err = BindFuncExprImplByPlanExpr(d.GetContext(), "+", []*Expr{a, b})
			if err != nil {
				return 0, err
			}
		}
	}
	if limit != nil {
		upper, err := BindFuncExprImplByPlanExpr(d.GetContext(), "<=", []*Expr{rn, limit})
		if err != nil {
			return 0, err
		}
		filters = append(filters, upper)
	}
	return d.appendNode(&plan.Node{NodeType: plan.Node_FILTER, Children: []int32{window}, FilterList: filters}, d.ctx), nil
}

func (builder *QueryBuilder) flattenDerivedDomain(outer int32, sub *plan.SubqueryRef, ctx, inner *BindContext, selective, canEvaluateAllRows bool, demand *Expr) (int32, *Expr, error) {
	// Filter the domain before evaluating the build input. The probe guard
	// is separate: two rows sharing a tuple can take different branches.
	if !selective {
		demand = nil
	} else if !canEvaluateAllRows || !builder.scalarDemandAvailable(outer, demand) || hasCorrCol(demand) || evaluationCountMatters(demand) || scalarResultMayChangeWhenRepeated(demand) {
		return 0, nil, moerr.NewNotSupported(builder.GetContext(), "conditional LATERAL subquery without a safe branch demand")
	}
	// A MARK comparison may run once per candidate, including on a row
	// outside the selected branch. Check the original operand as well as
	// any conversions introduced by binding the comparison.
	var pred *Expr
	if sub.Child != nil {
		comparison, err := builder.quantifiedMarkPredicate(sub, inner)
		if err != nil {
			return 0, nil, err
		}
		if evaluationCountMatters(sub.Child) || evaluationCountMatters(comparison) {
			return 0, nil, moerr.NewNotSupported(builder.GetContext(), "unsafe quantified comparison in a correlated derived table")
		}
		pred, err = builder.argumentMarkPredicate(comparison, selective)
		if err != nil {
			return 0, nil, err
		}
	}
	right, on, err := builder.decorrelateDerived(outer, sub.NodeId, ctx, ctx, plan.Node_INNER, demand)
	if err != nil {
		return 0, nil, err
	}
	if on == nil {
		// All references belong to a more distant ancestor. The enclosing
		// partition pass will add its key to the join.
		if demand != nil {
			return 0, nil, moerr.NewNotSupported(builder.GetContext(), "cannot forward a conditional derived subquery")
		}
		on = DeepCopyExpr(constTrue)
	}
	preds := []*Expr{on}
	if demand != nil {
		preds = append(preds, DeepCopyExpr(demand))
	}
	if sub.Typ == plan.SubqueryRef_SCALAR {
		join := plan.Node_SINGLE
		if inner.hasSingleRow {
			join = plan.Node_LEFT
		}
		root := builder.appendNode(&plan.Node{NodeType: plan.Node_JOIN, JoinType: join, Children: []int32{outer, right}, OnList: preds, SpillMem: builder.joinSpillMem}, ctx)
		value := GetColExpr(inner.results[0].Typ, inner.topTag(), 0)
		value.Typ.NotNullable = false
		return root, value, nil
	}
	negate := sub.Typ == plan.SubqueryRef_NOT_EXISTS || sub.Typ == plan.SubqueryRef_NOT_IN || sub.Typ == plan.SubqueryRef_ALL
	return builder.insertMarkJoin(outer, right, preds, pred, negate, ctx)
}
