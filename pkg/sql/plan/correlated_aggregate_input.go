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
	"reflect"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// correlatedAggregateInput is a decorrelated scalar aggregate that reads the
// same rows as the outer query it is compared against:
//
//	FILTER f                              FILTER f without the outer conjuncts
//	  LEFT JOIN g = s.x                     LEFT JOIN g = s.x
//	    outer: R ⋈ S               ==>        reader of X
//	    PROJECT                               PROJECT
//	      AGG group by r.k AS g                 AGG group by r.k AS g
//	        R [SEMI key domain]                   reader of X
//
// where X is the outer join filtered by the conjuncts of f that read only the
// outer relations. X is computed once in its own step and read twice.
//
// The aggregate input is the relations R with predicates P. The outer join is
// R and one more relation S, with P, predicates on S alone, and exactly the
// correlation equalities r.k = s.x. S is unique on x, so every R row joins at
// most one S row. For an outer row whose key is v, the rows of X with r.k = v
// are therefore exactly the R rows that pass P and have r.k = v: its group in
// X equals its group in the original input, and is never empty. The key
// domain join only removed groups no outer row reads, so it is not needed.
type correlatedAggregateInput struct {
	filterID, outerID, inputID int32
	filter, join, agg          *planpb.Node
	// outerScans are the outer relations by binding tag; inputTags maps an
	// aggregate input relation to the outer relation that reads the same table.
	outerScans map[int32]*planpb.Node
	inputTags  map[int32]int32
	// shared conjuncts of f move into X; kept ones stay above the join.
	shared, kept []*planpb.Expr
}

// shareCorrelatedAggregateInputs computes each proven correlatedAggregateInput
// once. It runs on the bound tree, before reuseMultiReferenceCTEs, so the new
// producer step is optimized like any other step.
func (builder *QueryBuilder) shareCorrelatedAggregateInputs(rootID int32) int32 {
	if builder.isForUpdate || builder.sharedComputationDisabled() ||
		builder.sessionSelectLimitMayStopEarly || len(builder.scalarAggregateKeyDomains) == 0 {
		return rootID
	}
	parents := make(map[int32]int)
	var count func(int32)
	count = func(id int32) {
		parents[id]++
		if parents[id] == 1 {
			for _, child := range builder.qry.Nodes[id].Children {
				count(child)
			}
		}
	}
	count(rootID)
	for _, step := range builder.qry.Steps {
		count(step)
	}
	// Candidates never nest: both inputs of a match are plain inner joins.
	var filters []int32
	seen := make(map[int32]bool)
	var visit func(int32)
	visit = func(id int32) {
		if seen[id] {
			return
		}
		seen[id] = true
		for _, child := range builder.qry.Nodes[id].Children {
			visit(child)
		}
		if builder.qry.Nodes[id].NodeType == planpb.Node_FILTER {
			filters = append(filters, id)
		}
	}
	visit(rootID)
	for _, id := range filters {
		if m, ok := builder.matchCorrelatedAggregateInput(id, parents); ok {
			builder.shareCorrelatedAggregateInput(rootID, m)
		}
	}
	return rootID
}

func (builder *QueryBuilder) matchCorrelatedAggregateInput(
	filterID int32,
	parents map[int32]int,
) (m correlatedAggregateInput, ok bool) {
	nodes := builder.qry.Nodes
	filter := nodes[filterID]
	if len(filter.Children) != 1 || filter.FilterIsBarrier || !scalarAggPlainNode(filter) {
		return m, false
	}
	joinID := filter.Children[0]
	join := nodes[joinID]
	if parents[joinID] != 1 || join.NodeType != planpb.Node_JOIN || join.JoinType != planpb.Node_LEFT ||
		len(join.Children) != 2 || len(join.OnList) == 0 || len(join.FilterList) != 0 ||
		!scalarAggPlainNode(join) || builder.joinOwnsConstantDiagnostic(join) {
		return m, false
	}
	outerID, projectID := join.Children[0], join.Children[1]
	project := nodes[projectID]
	if parents[outerID] != 1 || parents[projectID] != 1 || project.NodeType != planpb.Node_PROJECT ||
		len(project.Children) != 1 || len(project.BindingTags) != 1 {
		return m, false
	}
	aggID := project.Children[0]
	agg := nodes[aggID]
	if parents[aggID] != 1 || agg.NodeType != planpb.Node_AGG || len(agg.Children) != 1 ||
		len(agg.BindingTags) != 2 || len(agg.GroupBy) == 0 || slices.Contains(agg.GroupingFlag, false) ||
		len(agg.FilterList) != 0 || len(agg.BlockFilterList) != 0 ||
		len(agg.PhysicalEqualityKeyList) != 0 || !scalarAggPlainNode(agg) {
		return m, false
	}
	inputID := agg.Children[0]
	bodyID := inputID
	if _, domain := builder.scalarAggregateKeyDomains[inputID]; domain {
		if parents[inputID] != 1 {
			return m, false
		}
		bodyID = nodes[inputID].Children[0]
	}
	if !builder.subtreeIsDeterministic(filterID, make(map[int32]bool), false) {
		return m, false
	}
	outerScans, outerPreds, ok := builder.innerJoinRelation(outerID, parents)
	if !ok {
		return m, false
	}
	inputScans, inputPreds, ok := builder.innerJoinRelation(bodyID, parents)
	if !ok || len(outerScans) != len(inputScans)+1 {
		return m, false
	}

	// Pair every input relation with the outer relation of the same table.
	m.outerScans = make(map[int32]*planpb.Node, len(outerScans))
	for _, scan := range outerScans {
		m.outerScans[scan.BindingTags[0]] = scan
	}
	m.inputTags = make(map[int32]int32, len(inputScans))
	used := make(map[int32]bool, len(inputScans))
	for _, in := range inputScans {
		match := int32(-1)
		for _, out := range outerScans {
			if sameScannedRelation(in, out) {
				if match >= 0 {
					return m, false
				}
				match = out.BindingTags[0]
			}
		}
		if match < 0 || used[match] {
			return m, false
		}
		used[match] = true
		m.inputTags[in.BindingTags[0]] = match
	}
	var extra *planpb.Node
	for _, out := range outerScans {
		if !used[out.BindingTags[0]] {
			extra = out
		}
	}
	extraTag := extra.BindingTags[0]

	outerTags := make(map[int32]bool, len(outerScans))
	for tag := range m.outerScans {
		outerTags[tag] = true
	}
	for _, conj := range splitPlanConjunctions(filter.FilterList) {
		tags, ok := correlatedInputExprTags(conj)
		if !ok {
			return m, false
		}
		inOuter := true
		for tag := range tags {
			inOuter = inOuter && outerTags[tag]
		}
		if inOuter {
			m.shared = append(m.shared, conj)
		} else {
			m.kept = append(m.kept, conj)
		}
	}
	if len(m.kept) == 0 {
		return m, false
	}

	// Split the predicates of X: those without S must be exactly the input's,
	// those with S must be filters on S alone or a correlation equality.
	var sameRows []*planpb.Expr
	pairs := make(map[[3]int32]bool)
	for _, pred := range append(slices.Clip(outerPreds), m.shared...) {
		tags, ok := correlatedInputExprTags(pred)
		if !ok {
			return m, false
		}
		switch {
		case !tags[extraTag]:
			sameRows = append(sameRows, pred)
		case len(tags) == 1:
		default:
			pair, ok := correlationEquality(pred, extra, outerTags)
			if !ok {
				return m, false
			}
			pairs[pair] = true
		}
	}
	mapped := make([]*planpb.Expr, len(inputPreds))
	for i, pred := range inputPreds {
		mapped[i] = DeepCopyExpr(pred)
		for from, to := range m.inputTags {
			replaceColRefTag(mapped[i], from, to)
		}
	}
	if !sameConjunctSet(sameRows, mapped) || !sameConjunctSet(mapped, sameRows) {
		return m, false
	}

	// The readers replace the input relations under the aggregate and the outer
	// relations under the join, so nothing between them may read either.
	projectTag, groupTag := project.BindingTags[0], agg.BindingTags[0]
	if !exprsReadOnly(project.ProjectList, map[int32]bool{groupTag: true, agg.BindingTags[1]: true}) {
		return m, false
	}
	inputTagSet := make(map[int32]bool, len(m.inputTags))
	for tag := range m.inputTags {
		inputTagSet[tag] = true
	}
	if !exprsReadOnly(agg.GroupBy, inputTagSet) || !exprsReadOnly(agg.AggList, inputTagSet) {
		return m, false
	}

	// The join must look groups up by exactly the correlation equalities, and
	// the aggregate must group by nothing else.
	grouped := make([]bool, len(agg.GroupBy))
	onPairs := make(map[[3]int32]bool)
	for _, on := range join.OnList {
		f := on.GetF()
		if f == nil || f.Func == nil || f.Func.ObjName != "=" || len(f.Args) != 2 {
			return m, false
		}
		left, right := f.Args[0].GetCol(), f.Args[1].GetCol()
		if left == nil || right == nil {
			return m, false
		}
		if left.RelPos != projectTag {
			left, right = right, left
		}
		if left.RelPos != projectTag || right.RelPos != extraTag ||
			left.ColPos < 0 || int(left.ColPos) >= len(project.ProjectList) {
			return m, false
		}
		out := project.ProjectList[left.ColPos].GetCol()
		if out == nil || out.RelPos != groupTag || out.ColPos < 0 || int(out.ColPos) >= len(agg.GroupBy) {
			return m, false
		}
		key := agg.GroupBy[out.ColPos].GetCol()
		if key == nil {
			return m, false
		}
		outerTag, ok := m.inputTags[key.RelPos]
		if !ok {
			return m, false
		}
		pair := [3]int32{outerTag, key.ColPos, right.ColPos}
		if !pairs[pair] {
			return m, false
		}
		onPairs[pair] = true
		grouped[out.ColPos] = true
	}
	if slices.Contains(grouped, false) || len(onPairs) != len(pairs) {
		return m, false
	}
	keyCols := make([]int32, 0, len(pairs))
	for pair := range pairs {
		keyCols = append(keyCols, pair[2])
	}
	if !scanUniqueOn(extra, keyCols) {
		return m, false
	}

	m.filterID, m.outerID, m.inputID = filterID, outerID, inputID
	m.filter, m.join, m.agg = filter, join, agg
	return m, true
}

// innerJoinRelation collects the relations and predicates of an inner join
// tree that no other node shares.
func (builder *QueryBuilder) innerJoinRelation(
	id int32,
	parents map[int32]int,
) (scans []*planpb.Node, preds []*planpb.Expr, ok bool) {
	var walk func(int32) bool
	walk = func(id int32) bool {
		node := builder.qry.Nodes[id]
		if parents[id] != 1 || !scalarAggPlainNode(node) {
			return false
		}
		switch node.NodeType {
		case planpb.Node_FILTER:
			if len(node.Children) != 1 || node.FilterIsBarrier {
				return false
			}
			preds = append(preds, splitPlanConjunctions(node.FilterList)...)
			return walk(node.Children[0])
		case planpb.Node_JOIN:
			if node.JoinType != planpb.Node_INNER || len(node.Children) != 2 || len(node.FilterList) != 0 ||
				builder.joinOwnsConstantDiagnostic(node) {
				return false
			}
			preds = append(preds, splitPlanConjunctions(node.OnList)...)
			return walk(node.Children[0]) && walk(node.Children[1])
		case planpb.Node_TABLE_SCAN:
			if !plainCorrelatedInputScan(node) {
				return false
			}
			scans = append(scans, node)
			preds = append(preds, splitPlanConjunctions(node.FilterList)...)
			return true
		}
		return false
	}
	ok = walk(id)
	return scans, preds, ok
}

func plainCorrelatedInputScan(scan *planpb.Node) bool {
	return len(scan.Children) == 0 && len(scan.BindingTags) == 1 && scan.ObjRef != nil &&
		scan.TableDef != nil && scan.ParentObjRef == nil && scan.IndexReaderParam == nil &&
		scan.IndexSearchScan == nil && scan.ClusterTable == nil && scan.ExternScan == nil &&
		len(scan.BlockFilterList) == 0 && len(scan.TblFuncExprList) == 0 &&
		(scan.TableDef.TableType == "" || scan.TableDef.TableType == catalog.SystemOrdinaryRel) &&
		scan.ObjRef.SchemaName != catalog.MO_CATALOG
}

func sameScannedRelation(a, b *planpb.Node) bool {
	return a.TableDef.TblId == b.TableDef.TblId && a.TableDef.Name == b.TableDef.Name &&
		len(a.TableDef.Cols) == len(b.TableDef.Cols) &&
		a.ObjRef.SchemaName == b.ObjRef.SchemaName && a.ObjRef.ObjName == b.ObjRef.ObjName &&
		reflect.DeepEqual(a.ScanSnapshot, b.ScanSnapshot)
}

// correlatedInputExprTags returns the relations an expression reads. It
// rejects anything that is not a plain scalar expression over columns.
func correlatedInputExprTags(expr *planpb.Expr) (map[int32]bool, bool) {
	tags := make(map[int32]bool)
	var walk func(*planpb.Expr) bool
	walk = func(e *planpb.Expr) bool {
		if e == nil {
			return true
		}
		switch x := e.Expr.(type) {
		case *planpb.Expr_Col:
			tags[x.Col.RelPos] = true
		case *planpb.Expr_F:
			for _, arg := range x.F.Args {
				if !walk(arg) {
					return false
				}
			}
		case *planpb.Expr_List:
			for _, arg := range x.List.List {
				if !walk(arg) {
					return false
				}
			}
		case *planpb.Expr_Lit, *planpb.Expr_T, *planpb.Expr_P, *planpb.Expr_V:
		default:
			return false
		}
		return true
	}
	return tags, walk(expr)
}

func exprsReadOnly(exprs []*planpb.Expr, allowed map[int32]bool) bool {
	for _, expr := range exprs {
		tags, ok := correlatedInputExprTags(expr)
		if !ok {
			return false
		}
		for tag := range tags {
			if !allowed[tag] {
				return false
			}
		}
	}
	return true
}

// correlationEquality matches r.k = s.x, returning {r tag, k, x}. Both sides
// have one type whose SQL equality is storage identity, so S's unique key
// proof applies to the comparison.
func correlationEquality(expr *planpb.Expr, extra *planpb.Node, outerTags map[int32]bool) ([3]int32, bool) {
	f := expr.GetF()
	if f == nil || f.Func == nil || f.Func.ObjName != "=" || len(f.Args) != 2 {
		return [3]int32{}, false
	}
	left, right := f.Args[0].GetCol(), f.Args[1].GetCol()
	if left == nil || right == nil {
		return [3]int32{}, false
	}
	extraTag := extra.BindingTags[0]
	if left.RelPos == extraTag {
		left, right = right, left
	}
	if right.RelPos != extraTag || left.RelPos == extraTag || !outerTags[left.RelPos] {
		return [3]int32{}, false
	}
	lt, rt := f.Args[0].Typ, f.Args[1].Typ
	if lt.Id != rt.Id || lt.Width != rt.Width || lt.Scale != rt.Scale ||
		!primaryKeyColumnTypeSupportsSQLEqualityProof(lt) {
		return [3]int32{}, false
	}
	return [3]int32{left.RelPos, left.ColPos, right.ColPos}, true
}

func scanUniqueOn(scan *planpb.Node, cols []int32) bool {
	for _, key := range sqlEqualityCompatibleScanUniqueKeys(scan.TableDef) {
		covered := len(key.columnPositions) > 0
		for _, pos := range key.columnPositions {
			covered = covered && slices.Contains(cols, pos)
		}
		if covered {
			return true
		}
	}
	return false
}

// sameConjunctSet reports whether every conjunct of a appears in b.
func sameConjunctSet(a, b []*planpb.Expr) bool {
	for _, x := range a {
		if !slices.ContainsFunc(b, func(y *planpb.Expr) bool { return sameConjunct(x, y) }) {
			return false
		}
	}
	return true
}

func sameConjunct(a, b *planpb.Expr) bool {
	if exprStructuralEqual(a, b) {
		return true
	}
	fa, fb := a.GetF(), b.GetF()
	return fa != nil && fb != nil && fa.Func != nil && fb.Func != nil &&
		fa.Func.ObjName == "=" && fb.Func.ObjName == "=" && fa.Func.Obj == fb.Func.Obj &&
		len(fa.Args) == 2 && len(fb.Args) == 2 &&
		exprStructuralEqual(fa.Args[0], fb.Args[1]) && exprStructuralEqual(fa.Args[1], fb.Args[0])
}

// shareCorrelatedAggregateInput materializes X when the budget and the cost
// model admit it, and points both readers at it.
func (builder *QueryBuilder) shareCorrelatedAggregateInput(rootID int32, m correlatedAggregateInput) bool {
	hashBuild, ok := builder.cteConsumerDrainRequirements(rootID, []cteOccurrence{
		{rootID: m.outerID}, {rootID: m.inputID},
	})
	if !ok {
		return false
	}

	// The outer columns either reader still needs, in a fixed order.
	refs := make(map[[2]int32]int)
	seen := make(map[int32]bool)
	var walk func(int32)
	walk = func(id int32) {
		if seen[id] || id == m.outerID || id == m.inputID {
			return
		}
		seen[id] = true
		if id == m.filterID {
			increaseRefCntForExprList(m.kept, 1, refs)
		} else {
			countCTEConsumerNodeColRefs(builder.qry.Nodes[id], refs)
		}
		for _, child := range builder.qry.Nodes[id].Children {
			walk(child)
		}
	}
	walk(rootID)
	needed := make(map[[2]int32]bool)
	// X stores s.x even though it equals r.k: a column the query returns
	// keeps the table and key metadata of the column it names.
	for ref := range refs {
		if _, ok := m.outerScans[ref[0]]; ok {
			needed[ref] = true
		} else if tag, ok := m.inputTags[ref[0]]; ok {
			needed[[2]int32{tag, ref[1]}] = true
		}
	}
	cols := make([][2]int32, 0, len(needed))
	for ref := range needed {
		cols = append(cols, ref)
	}
	slices.SortFunc(cols, func(a, b [2]int32) int {
		if a[0] != b[0] {
			return int(a[0] - b[0])
		}
		return int(a[1] - b[1])
	})
	outputTypes := make([]planpb.Type, len(cols))
	names := make([]string, len(cols))
	for i, ref := range cols {
		scan := m.outerScans[ref[0]]
		ctx := builder.ctxByNode[scan.NodeId]
		if ctx == nil {
			return false
		}
		binding := ctx.bindingByTag[ref[0]]
		if binding == nil || ref[1] < 0 || int(ref[1]) >= len(binding.types) || int(ref[1]) >= len(binding.cols) {
			return false
		}
		outputTypes[i], names[i] = *binding.types[ref[1]], binding.cols[ref[1]]
	}
	if len(cols) == 0 {
		return false
	}

	// X has exactly the rows of the aggregate input whose group an outer row
	// reads, so the input's estimate bounds it, and computing X once costs
	// about what computing the input costs.
	stats, cost := builder.estimateDetached(m.inputID)
	if stats == nil || !cteReuseIsProfitable(cost, stats.Outcnt, 2) {
		return false
	}
	// The declared width of the stored columns sizes each row.
	storage := &planpb.Stats{Outcnt: stats.Outcnt, Rowsize: 1}
	if !cteReuseFitsStorage(storage, outputTypes, true) {
		return false
	}
	bytes, _, known := cteEstimatedMaterializedBytes(storage, outputTypes)
	if !known || !builder.reserveSharedMaterialization(bytes, storage.Outcnt, outputTypes) {
		return false
	}

	ctx := builder.ctxByNode[m.filterID]
	producerID := m.outerID
	if len(m.shared) > 0 {
		producerID = builder.appendNode(&planpb.Node{
			NodeType:   planpb.Node_FILTER,
			Children:   []int32{producerID},
			FilterList: m.shared,
		}, ctx)
	}
	producerTag := builder.genNewBindTag()
	projectList := make([]*planpb.Expr, len(cols))
	for i, ref := range cols {
		projectList[i] = planpb.NewColExpr(outputTypes[i], ref[0], ref[1], names[i])
	}
	producerID = builder.appendNode(&planpb.Node{
		NodeType:    planpb.Node_PROJECT,
		Children:    []int32{producerID},
		ProjectList: projectList,
		BindingTags: []int32{producerTag},
	}, ctx)
	sourceStep := builder.appendCTEProducer(producerID, ctx, producerTag)
	outerReader, outerTag := builder.appendMaterializedScan(
		"correlated_input", names, outputTypes, sourceStep, hashBuild[m.outerID], builder.ctxByNode[m.outerID])
	inputReader, inputTag := builder.appendMaterializedScan(
		"correlated_input", names, outputTypes, sourceStep, hashBuild[m.inputID], builder.ctxByNode[m.agg.NodeId])
	remap := make(map[[2]int32]*planpb.Expr, 2*len(cols))
	for i, ref := range cols {
		remap[ref] = planpb.NewColExpr(outputTypes[i], outerTag, int32(i), names[i])
	}
	for from, to := range m.inputTags {
		for i, ref := range cols {
			if ref[0] == to {
				remap[[2]int32{from, ref[1]}] = planpb.NewColExpr(outputTypes[i], inputTag, int32(i), names[i])
			}
		}
	}
	m.filter.FilterList = m.kept
	m.join.Children[0] = outerReader
	m.agg.Children[0] = inputReader
	builder.applyEffectlessAggRemap(rootID, remap)
	return true
}

// estimateDetached estimates a subtree from table statistics on a copy that it
// removes again. Planning has not folded or pushed down the predicates yet:
// the scan estimates and the selectivity each filter caches would be kept by
// the later passes if they were computed on the nodes the optimizer plans.
func (builder *QueryBuilder) estimateDetached(rootID int32) (*planpb.Stats, float64) {
	mark := len(builder.qry.Nodes)
	defer func() {
		builder.qry.Nodes = builder.qry.Nodes[:mark]
		builder.ctxByNode = builder.ctxByNode[:mark]
	}()
	var copyTree func(int32) int32
	copyTree = func(id int32) int32 {
		node := DeepCopyNode(builder.qry.Nodes[id])
		for i, child := range node.Children {
			node.Children[i] = copyTree(child)
		}
		node.NodeId = int32(len(builder.qry.Nodes))
		builder.qry.Nodes = append(builder.qry.Nodes, node)
		builder.ctxByNode = append(builder.ctxByNode, builder.ctxByNode[id])
		return node.NodeId
	}
	root := copyTree(rootID)
	ReCalcNodeStats(root, builder, true, true, true)
	stats := builder.qry.Nodes[root].Stats
	if stats == nil {
		return nil, 0
	}
	cost := builder.cteProducerCost(root, make(map[int32]bool))
	result := DeepCopyStats(stats)
	if _, domain := builder.scalarAggregateKeyDomains[rootID]; domain {
		builder.refineCorrelatedInputRows(builder.qry.Nodes[root], result)
	}
	return result, cost
}

// refineCorrelatedInputRows costs a filtered chain of comma joins before
// predicate pushdown. The detached joins still look like cross products,
// even when the WHERE clause matches each new table on a unique key.
// Such joins can only remove rows from the first table. Estimate its
// membership in the correlation domain, ignoring any further reductions.
// The membership selectivity is an estimate, not a bound under skew.
func (builder *QueryBuilder) refineCorrelatedInputRows(domain *planpb.Node, stats *planpb.Stats) {
	nodes := builder.qry.Nodes
	if domain.NodeType != planpb.Node_JOIN || domain.JoinType != planpb.Node_SEMI ||
		len(domain.Children) != 2 || len(domain.OnList) == 0 || !finitePositive(stats.Outcnt) {
		return
	}
	filter, keys := nodes[domain.Children[0]], nodes[domain.Children[1]]
	if filter.NodeType != planpb.Node_FILTER || len(filter.Children) != 1 ||
		keys.NodeType != planpb.Node_TABLE_SCAN || len(keys.BindingTags) != 1 || len(keys.FilterList) == 0 ||
		keys.Stats == nil || IsDefaultStats(keys.Stats) || !finitePositive(keys.Stats.Outcnt) {
		return
	}
	first := nodes[filter.Children[0]]
	var dimensions []*planpb.Node
	for first.NodeType == planpb.Node_JOIN {
		if first.JoinType != planpb.Node_INNER || len(first.Children) != 2 || len(first.OnList) != 0 {
			return
		}
		right := nodes[first.Children[1]]
		if right.NodeType != planpb.Node_TABLE_SCAN || len(right.BindingTags) != 1 {
			return
		}
		dimensions = append(dimensions, right)
		first = nodes[first.Children[0]]
	}
	if len(dimensions) == 0 || first.NodeType != planpb.Node_TABLE_SCAN || len(first.BindingTags) != 1 ||
		first.Stats == nil || IsDefaultStats(first.Stats) || !finitePositive(first.Stats.Outcnt) {
		return
	}

	// Check the domain before adding any dimension tags. Looking up a
	// dimension's key instead of a column of the first table is different.
	seen := map[int32]bool{first.BindingTags[0]: true}
	cols := make([]int32, 0, len(domain.OnList))
	for _, eq := range domain.OnList {
		pair, ok := correlationEquality(eq, keys, seen)
		if !ok {
			return
		}
		cols = append(cols, pair[2])
	}
	if !scanUniqueOn(keys, cols) {
		return
	}
	conjuncts := splitPlanConjunctions(filter.FilterList)
	for i := len(dimensions) - 1; i >= 0; i-- {
		right := dimensions[i]
		cols = cols[:0]
		for _, pred := range conjuncts {
			if pair, ok := correlationEquality(pred, right, seen); ok {
				cols = append(cols, pair[2])
			}
		}
		if !scanUniqueOn(right, cols) {
			return
		}
		seen[right.BindingTags[0]] = true
	}
	rows := estimateSemiJoinOutcnt(domain, builder, first.NodeId, keys.NodeId, first.Stats, keys.Stats)
	// The local saving does not include transferring the wide shared
	// input between CNs. Retain the original estimate when placement is
	// uncertain, just as for the local scalar-total window cost.
	if finitePositive(rows) && rows < stats.Outcnt &&
		!builder.isPrepareStatement && builder.runsOnOneCN() {
		stats.Outcnt = rows
	}
}
