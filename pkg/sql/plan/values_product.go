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
	"fmt"
	"reflect"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// singletonValuesProductRewrite works on a private query copy. A candidate is
// published only after every reference to its removed binding has disappeared
// from the complete live DAG. In particular, a positional reference cannot be
// repaired after the fact by leaving the VALUE_SCAN in place.
type singletonValuesProductRewrite struct {
	builder             *QueryBuilder
	changedNodes        map[int32]struct{}
	rewritten           map[int32]int32
	visiting            map[int32]bool
	eliminatedTag       map[int32]struct{}
	replacedExpressions map[*plan.Expr]struct{}
	eliminatedJoins     int
	failed              bool
}

func (builder *QueryBuilder) eliminateSingletonValuesProducts(rootID int32) (int32, bool) {
	if builder == nil || builder.qry == nil || !builder.hasSingletonValuesProductShape(rootID) {
		return rootID, false
	}

	trialQuery := DeepCopyQuery(builder.qry)
	trialBuilder := *builder
	trialBuilder.qry = trialQuery
	rewrite := singletonValuesProductRewrite{
		builder:             &trialBuilder,
		changedNodes:        make(map[int32]struct{}),
		rewritten:           make(map[int32]int32),
		visiting:            make(map[int32]bool),
		eliminatedTag:       make(map[int32]struct{}),
		replacedExpressions: make(map[*plan.Expr]struct{}),
	}
	newRoot := rewrite.rewrite(rootID)
	if rewrite.failed || len(rewrite.eliminatedTag) == 0 {
		return rootID, false
	}
	for i, step := range trialQuery.Steps {
		if step == rootID {
			trialQuery.Steps[i] = newRoot
		}
	}

	// Check every live step, including upper and correlated consumers which
	// are not descendants of the join being removed.
	live := rewrite.liveNodes()
	if rewrite.failed {
		return rootID, false
	}
	for tag := range rewrite.eliminatedTag {
		for id := range live {
			if singletonValuesProductNodeReferenceCount(trialQuery.Nodes[id], tag, false) != 0 {
				return rootID, false
			}
		}
	}

	// Preserve planner maps keyed by node identity: publish changed payloads
	// into the original nodes rather than replacing those node pointers. The
	// expression copier behind the trial drops the bound table/database names
	// on ordinary columns, so untouched slots are restored to the original
	// expressions here; republishing their lossy copies would let
	// result-column metadata replace the user alias with the physical table
	// name.
	if !publishSingletonValuesProductRewrite(builder.qry, trialQuery, rewrite.changedNodes, rewrite.replacedExpressions) {
		return rootID, false
	}
	builder.qry.Steps = append(builder.qry.Steps[:0], trialQuery.Steps...)
	builder.optimizationHistory = append(builder.optimizationHistory,
		fmt.Sprintf("singleton-values-product: joins=%d", rewrite.eliminatedJoins))
	return newRoot, true
}

// publishSingletonValuesProductRewrite restores the untouched expressions
// of every changed node on the trial copy first, and only after all
// restorations succeed writes the payloads into the original nodes.
// Restoration mutates only the trial, so a node that rejects restoration
// leaves the original graph completely untouched and the caller can treat
// the rewrite as not happened. Publishing node by node instead would
// already have written earlier nodes by the time a later one rejects:
// for example a sort whose two entries share one OrderBySpec is visited
// once on the original but twice on the deep-copied trial, so restoring
// it fails after other nodes were already republished.
func publishSingletonValuesProductRewrite(
	original, trial *plan.Query, changedNodes map[int32]struct{},
	replacedExpressions map[*plan.Expr]struct{},
) bool {
	for id := range changedNodes {
		if id < 0 || int(id) >= len(original.Nodes) || int(id) >= len(trial.Nodes) ||
			original.Nodes[id] == nil || trial.Nodes[id] == nil {
			return false
		}
		if !restoreSingletonValuesProductUntouchedExpressions(original.Nodes[id], trial.Nodes[id], replacedExpressions) {
			return false
		}
	}
	for id := range changedNodes {
		*original.Nodes[id] = *trial.Nodes[id]
	}
	return true
}

func (builder *QueryBuilder) hasSingletonValuesProductShape(rootID int32) bool {
	if rootID < 0 || int(rootID) >= len(builder.qry.Nodes) {
		return false
	}
	visited := make(map[int32]bool)
	var visit func(int32) bool
	visit = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) || visited[id] {
			return false
		}
		visited[id] = true
		node := builder.qry.Nodes[id]
		if node == nil {
			return false
		}
		if node.NodeType == plan.Node_JOIN && len(node.Children) == 2 {
			right := builder.qry.Nodes[node.Children[1]]
			if right != nil && right.NodeType == plan.Node_PROJECT && len(right.Children) == 1 {
				scan := builder.qry.Nodes[right.Children[0]]
				if scan != nil && scan.NodeType == plan.Node_VALUE_SCAN && scan.RowsetData != nil {
					return true
				}
			}
		}
		for _, child := range node.Children {
			if visit(child) {
				return true
			}
		}
		return false
	}
	return visit(rootID)
}

func (rewrite *singletonValuesProductRewrite) rewrite(id int32) int32 {
	if rewrite.failed {
		return id
	}
	if replacement, ok := rewrite.rewritten[id]; ok {
		return replacement
	}
	if id < 0 || int(id) >= len(rewrite.builder.qry.Nodes) || rewrite.builder.qry.Nodes[id] == nil {
		rewrite.failed = true
		return id
	}
	if rewrite.visiting[id] {
		return id
	}
	rewrite.visiting[id] = true
	node := rewrite.builder.qry.Nodes[id]
	for i, child := range node.Children {
		newChild := rewrite.rewrite(child)
		if newChild != child {
			node.Children[i] = newChild
			rewrite.changedNodes[id] = struct{}{}
		}
	}
	delete(rewrite.visiting, id)

	replacement := id
	if literals, left, ok := rewrite.admit(id); ok {
		if rewrite.replaceReferences(literals) {
			replacement = left
			project := rewrite.builder.qry.Nodes[node.Children[1]]
			scan := rewrite.builder.qry.Nodes[project.Children[0]]
			rewrite.eliminatedTag[project.BindingTags[0]] = struct{}{}
			rewrite.eliminatedTag[scan.BindingTags[0]] = struct{}{}
			rewrite.eliminatedJoins++
		}
	}
	rewrite.rewritten[id] = replacement
	return replacement
}

func (rewrite *singletonValuesProductRewrite) admit(joinID int32) (map[[2]int32]*plan.Expr, int32, bool) {
	query := rewrite.builder.qry
	join := query.Nodes[joinID]
	if !singletonValuesProductPlainNode(join) || join.NodeType != plan.Node_JOIN ||
		join.JoinType != plan.Node_INNER || join.IsRightJoin || len(join.Children) != 2 ||
		len(join.BindingTags) != 0 || len(join.ProjectList) != 0 || len(join.OnList) != 0 ||
		join.TableDef != nil || join.RowsetData != nil || join.ObjRef != nil || join.ParentObjRef != nil ||
		len(join.Uuid) != 0 || join.NotCacheable {
		return nil, joinID, false
	}

	projectID := join.Children[1]
	project := query.Nodes[projectID]
	if !singletonValuesProductPlainNode(project) || project.NodeType != plan.Node_PROJECT ||
		len(project.Children) != 1 || len(project.BindingTags) != 1 || len(project.OnList) != 0 ||
		project.TableDef != nil || project.RowsetData != nil || project.ObjRef != nil || project.ParentObjRef != nil ||
		len(project.Uuid) != 0 || project.NotCacheable || len(project.ProjectList) == 0 {
		return nil, joinID, false
	}
	scanID := project.Children[0]
	scan := query.Nodes[scanID]
	if !singletonValuesProductPlainNode(scan) || scan.NodeType != plan.Node_VALUE_SCAN ||
		len(scan.Children) != 0 || len(scan.BindingTags) != 1 || len(scan.ProjectList) != 0 || len(scan.OnList) != 0 ||
		scan.TableDef == nil || scan.RowsetData == nil || scan.ObjRef != nil || scan.ParentObjRef != nil ||
		len(scan.RowsetData.Cols) == 0 || len(scan.TableDef.Cols) != len(scan.RowsetData.Cols) {
		return nil, joinID, false
	}

	live := rewrite.liveNodes()
	uses := rewrite.builder.nodeUseCounts(query.Steps)
	if uses[joinID] != 1 || uses[projectID] != 1 || uses[scanID] != 1 ||
		project.BindingTags[0] == scan.BindingTags[0] {
		return nil, joinID, false
	}
	for id := range live {
		for _, tag := range query.Nodes[id].BindingTags {
			if (tag == project.BindingTags[0] && id != projectID) ||
				(tag == scan.BindingTags[0] && id != scanID) {
				return nil, joinID, false
			}
		}
	}

	literals := make([]*plan.Expr, len(scan.RowsetData.Cols))
	for i, column := range scan.RowsetData.Cols {
		if column == nil || len(column.Data) != 1 || column.Data[0] == nil || column.Data[0].RowPos != 0 ||
			scan.TableDef.Cols[i] == nil {
			return nil, joinID, false
		}
		expr := column.Data[0].Expr
		if !singletonValuesProductLiteral(expr) || !singletonValuesProductSameType(scan.TableDef.Cols[i].Typ, expr.Typ) {
			return nil, joinID, false
		}
		literals[i] = expr
	}

	projectTag := project.BindingTags[0]
	scanTag := scan.BindingTags[0]
	remap := make(map[[2]int32]*plan.Expr, len(project.ProjectList))
	for position, expr := range project.ProjectList {
		column := expr.GetCol()
		if column == nil || column.RelPos != scanTag || column.ColPos < 0 ||
			int(column.ColPos) >= len(literals) || !singletonValuesProductSameType(expr.Typ, literals[column.ColPos].Typ) ||
			expr.PreparedNumeric != nil || expr.AuxId != 0 || expr.CandidateFilter {
			return nil, joinID, false
		}
		remap[[2]int32{projectTag, int32(position)}] = literals[column.ColPos]
	}

	observed := 0
	for id := range live {
		// ColRef slots outside expressions are operator protocol, not expression
		// consumers. A literal has no representation in those slots.
		if singletonValuesProductNodeReferenceCount(query.Nodes[id], projectTag, true) != 0 ||
			singletonValuesProductNodeReferenceCount(query.Nodes[id], scanTag, true) != 0 {
			return nil, joinID, false
		}
		// The hidden VALUE_SCAN binding is visible only to the direct projection.
		// Do not leave a stray correlated or hand-built reference after deleting it.
		scanReferences := singletonValuesProductNodeReferenceCount(query.Nodes[id], scanTag, false)
		if (id == projectID && scanReferences != len(project.ProjectList)) ||
			(id != projectID && scanReferences != 0) {
			return nil, joinID, false
		}
		references := singletonValuesProductNodeReferenceCount(query.Nodes[id], projectTag, false)
		if references != singletonValuesProductSupportedReferenceCount(query.Nodes[id], projectTag) ||
			(references != 0 && !singletonValuesProductExpressionConsumer(query.Nodes[id])) {
			return nil, joinID, false
		}
		observed += references
	}
	if observed == 0 {
		return nil, joinID, false
	}
	return remap, join.Children[0], true
}

func singletonValuesProductLiteral(expr *plan.Expr) bool {
	if expr == nil || expr.PreparedNumeric != nil || expr.AuxId != 0 || expr.CandidateFilter ||
		!types.T(expr.Typ.Id).IsSignedInt() {
		return false
	}
	literal := expr.GetLit()
	if literal == nil || literal.Isnull || literal.Src != nil {
		return false
	}
	switch types.T(expr.Typ.Id) {
	case types.T_int8:
		_, ok := literal.Value.(*plan.Literal_I8Val)
		return ok
	case types.T_int16:
		_, ok := literal.Value.(*plan.Literal_I16Val)
		return ok
	case types.T_int32:
		_, ok := literal.Value.(*plan.Literal_I32Val)
		return ok
	case types.T_int64:
		_, ok := literal.Value.(*plan.Literal_I64Val)
		return ok
	default:
		return false
	}
}

// singletonValuesProductPlainNode excludes executable decorations and payloads
// whose ownership is not part of this local VALUES proof. VALUE_SCAN's UUID and
// NotCacheable marker are deliberately allowed by the caller: parameters and
// all other non-literal sources are rejected independently.
func singletonValuesProductPlainNode(node *plan.Node) bool {
	return node != nil && node.Limit == nil && node.Offset == nil && node.RankOption == nil &&
		len(node.FilterList) == 0 && len(node.BlockFilterList) == 0 && len(node.GroupBy) == 0 &&
		len(node.AggList) == 0 && len(node.WinSpecList) == 0 && len(node.OrderBy) == 0 &&
		len(node.TblFuncExprList) == 0 && len(node.OnUpdateExprs) == 0 && len(node.FillVal) == 0 &&
		len(node.TimeWindowPartitionBy) == 0 && len(node.PhysicalEqualityKeyList) == 0 &&
		len(node.DedupKeyExprs) == 0 && len(node.SourceStep) == 0 && len(node.RuntimeFilterProbeList) == 0 &&
		len(node.RuntimeFilterBuildList) == 0 && len(node.SendMsgList) == 0 && len(node.RecvMsgList) == 0 &&
		len(node.LockTargets) == 0 && len(node.ViewPath) == 0 && node.ExtraOptions == "" &&
		node.DeleteCtx == nil && node.InsertCtx == nil && node.PreInsertCtx == nil && node.PreInsertUkCtx == nil &&
		node.PreInsertSkCtx == nil && node.DedupJoinCtx == nil && len(node.UpdateCtxList) == 0 &&
		node.PostDmlCtx == nil && node.IndexReaderParam == nil && node.IndexSearchScan == nil &&
		node.SampleFunc == nil && node.ClusterTable == nil && node.ExternScan == nil && node.ScanSnapshot == nil &&
		node.AnalyzeInfo == nil && !node.IsEnd && !node.RecursiveSink && !node.RecursiveCte &&
		!node.FilterIsBarrier && !node.EmitCompressedRowCount && !node.RecursiveUnionDistinct &&
		len(node.RecursiveDedupKey) == 0 &&
		!node.MarkExistenceOnly && node.ValuesWarningRow() == 0
}

func (rewrite *singletonValuesProductRewrite) liveNodes() map[int32]struct{} {
	live := make(map[int32]struct{})
	var visit func(int32)
	visit = func(id int32) {
		if id < 0 || int(id) >= len(rewrite.builder.qry.Nodes) {
			rewrite.failed = true
			return
		}
		if _, ok := live[id]; ok {
			return
		}
		if rewrite.builder.qry.Nodes[id] == nil {
			rewrite.failed = true
			return
		}
		live[id] = struct{}{}
		for _, child := range rewrite.builder.qry.Nodes[id].Children {
			visit(child)
		}
	}
	for _, step := range rewrite.builder.qry.Steps {
		visit(step)
	}
	return live
}

func (rewrite *singletonValuesProductRewrite) replaceReferences(literals map[[2]int32]*plan.Expr) bool {
	changed := false
	for id := range rewrite.liveNodes() {
		nodeChanged := false
		_ = plan.VisitExpressionsInOwner(rewrite.builder.qry.Nodes[id], func(expr *plan.Expr) error {
			if replaceSingletonValuesProductExpr(expr, literals) {
				nodeChanged = true
				rewrite.replacedExpressions[expr] = struct{}{}
			}
			return nil
		})
		if nodeChanged {
			rewrite.changedNodes[id] = struct{}{}
			changed = true
		}
	}
	return changed
}

// restoreSingletonValuesProductUntouchedExpressions puts the original
// expressions back into every trial slot the rewrite did not substitute.
// The trial tree comes from DeepCopyQuery, whose expression copier drops
// the bound table/database names on ordinary columns; republishing an
// untouched slot from that copy would let result-column metadata replace
// the user alias with the physical table name. Slots whose subtree was
// substituted keep the trial payload. Both walks traverse isomorphic
// nodes, so any count or shape divergence fails the rewrite closed
// instead of restoring by guesswork.
func restoreSingletonValuesProductUntouchedExpressions(original, trial *plan.Node, replaced map[*plan.Expr]struct{}) bool {
	if original == nil || trial == nil {
		return false
	}
	var slots []*plan.Expr
	if err := plan.VisitExpressionsInOwner(original, func(expr *plan.Expr) error {
		slots = append(slots, expr)
		return nil
	}); err != nil {
		return false
	}
	paired := true
	position := 0
	_ = plan.VisitExpressionsInOwner(trial, func(expr *plan.Expr) error {
		if !paired || position >= len(slots) {
			paired = false
			return nil
		}
		source := slots[position]
		position++
		if _, ok := replaced[expr]; ok {
			return nil
		}
		if reflect.TypeOf(expr.Expr) != reflect.TypeOf(source.Expr) {
			paired = false
			return nil
		}
		*expr = *source
		return nil
	})
	return paired && position == len(slots)
}

func replaceSingletonValuesProductExpr(expr *plan.Expr, literals map[[2]int32]*plan.Expr) bool {
	if expr == nil {
		return false
	}
	var column *plan.ColRef
	switch current := expr.Expr.(type) {
	case *plan.Expr_Col:
		column = current.Col
	case *plan.Expr_Corr:
		if current.Corr != nil {
			column = &plan.ColRef{RelPos: current.Corr.RelPos, ColPos: current.Corr.ColPos}
		}
	case *plan.Expr_Lit:
		return current.Lit != nil && replaceSingletonValuesProductExpr(current.Lit.Src, literals)
	case *plan.Expr_F:
		if current.F == nil {
			return false
		}
		changed := false
		for _, arg := range current.F.Args {
			changed = replaceSingletonValuesProductExpr(arg, literals) || changed
		}
		return changed
	case *plan.Expr_W:
		if current.W == nil {
			return false
		}
		changed := replaceSingletonValuesProductExpr(current.W.WindowFunc, literals)
		for _, partition := range current.W.PartitionBy {
			changed = replaceSingletonValuesProductExpr(partition, literals) || changed
		}
		for _, order := range current.W.OrderBy {
			if order != nil {
				changed = replaceSingletonValuesProductExpr(order.Expr, literals) || changed
			}
		}
		if current.W.Frame != nil {
			if current.W.Frame.Start != nil {
				changed = replaceSingletonValuesProductExpr(current.W.Frame.Start.Val, literals) || changed
			}
			if current.W.Frame.End != nil {
				changed = replaceSingletonValuesProductExpr(current.W.Frame.End.Val, literals) || changed
			}
		}
		return changed
	case *plan.Expr_List:
		if current.List == nil {
			return false
		}
		changed := false
		for _, item := range current.List.List {
			changed = replaceSingletonValuesProductExpr(item, literals) || changed
		}
		return changed
	case *plan.Expr_Sub:
		return current.Sub != nil && replaceSingletonValuesProductExpr(current.Sub.Child, literals)
	default:
		// Unknown expression protocols remain as residual references and make
		// the transaction fail closed before any original node is changed.
		return false
	}
	if column == nil {
		return false
	}
	literal, ok := literals[[2]int32{column.RelPos, column.ColPos}]
	if !ok || !singletonValuesProductSameType(expr.Typ, literal.Typ) ||
		expr.PreparedNumeric != nil || expr.AuxId != 0 || expr.CandidateFilter {
		return false
	}
	*expr = *DeepCopyExpr(literal)
	return true
}

func singletonValuesProductSameType(left, right plan.Type) bool {
	left.XXX_unrecognized = nil
	right.XXX_unrecognized = nil
	left.XXX_sizecache = 0
	right.XXX_sizecache = 0
	return reflect.DeepEqual(left, right)
}

func singletonValuesProductExpressionConsumer(node *plan.Node) bool {
	switch node.NodeType {
	case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_AGG, plan.Node_SORT,
		plan.Node_WINDOW, plan.Node_TABLE_SCAN:
	case plan.Node_JOIN:
		// MARK, ASOF, DEDUP and future protocol joins require their equality
		// keys to remain column comparisons. Only ordinary INNER residuals are
		// admitted here.
		if node.JoinType != plan.Node_INNER {
			return false
		}
	default:
		return false
	}
	if len(node.DedupKeyExprs) != 0 || len(node.PhysicalEqualityKeyList) != 0 ||
		len(node.TimeWindowPartitionBy) != 0 || len(node.TblFuncExprList) != 0 {
		return false
	}
	// Expression substitution does not discharge DML, locking, diagnostic or
	// message protocols carried alongside an otherwise ordinary ProjectList.
	return node.DeleteCtx == nil && node.InsertCtx == nil && node.PreInsertCtx == nil &&
		node.PreInsertUkCtx == nil && node.PreInsertSkCtx == nil && node.DedupJoinCtx == nil &&
		len(node.UpdateCtxList) == 0 && node.PostDmlCtx == nil && len(node.LockTargets) == 0 &&
		len(node.RuntimeFilterProbeList) == 0 && len(node.RuntimeFilterBuildList) == 0 &&
		len(node.SendMsgList) == 0 && len(node.RecvMsgList) == 0
}

func singletonValuesProductSupportedReferenceCount(node *plan.Node, tag int32) int {
	if node == nil {
		return 0
	}
	count := 0
	countExpressions := func(expressions []*plan.Expr) {
		for _, expr := range expressions {
			count += singletonValuesProductReferenceCount(expr, tag, false)
		}
	}
	countExpressions(node.ProjectList)
	countExpressions(node.OnList)
	countExpressions(node.DedupKeyExprs)
	countExpressions(node.FilterList)
	countExpressions(node.GroupBy)
	countExpressions(node.PhysicalEqualityKeyList)
	countExpressions(node.AggList)
	countExpressions(node.WinSpecList)
	countExpressions(node.TimeWindowPartitionBy)
	countExpressions(node.TblFuncExprList)
	for _, order := range node.OrderBy {
		if order != nil {
			count += singletonValuesProductReferenceCount(order.Expr, tag, false)
		}
	}
	if node.PreInsertUkCtx != nil {
		for _, expressions := range node.PreInsertUkCtx.KeyDiagnosticExprs {
			if expressions != nil {
				countExpressions(expressions.GetList())
			}
		}
	}
	if node.DedupJoinCtx != nil {
		countExpressions(node.DedupJoinCtx.UpdateColExprList)
	}
	return count
}

var (
	singletonValuesProductExprType = reflect.TypeOf(plan.Expr{})
)

// singletonValuesProductNodeReferenceCount finds both ordinary and correlated
// references in every expression owner. With skipExpressions set, it instead
// finds positional ColRef protocol slots and lock-target binding pairs only.
func singletonValuesProductNodeReferenceCount(node *plan.Node, tag int32, skipExpressions bool) int {
	if node == nil {
		return 0
	}
	count := singletonValuesProductReferenceCount(node, tag, skipExpressions)
	for _, target := range node.LockTargets {
		if target != nil && (target.PrimaryColRelPos == tag || target.FilterColRelPos == tag) {
			count++
		}
	}
	return count
}

func singletonValuesProductReferenceCount(owner any, tag int32, skipExpressions bool) int {
	count := 0
	seen := make(map[uintptr]struct{})
	var walk func(reflect.Value)
	walk = func(value reflect.Value) {
		if !value.IsValid() {
			return
		}
		if value.Kind() == reflect.Interface {
			if !value.IsNil() {
				walk(value.Elem())
			}
			return
		}
		if value.Kind() == reflect.Pointer {
			if value.IsNil() || (skipExpressions && value.Type() == reflect.PointerTo(singletonValuesProductExprType)) {
				return
			}
			pointer := value.Pointer()
			if _, ok := seen[pointer]; ok {
				return
			}
			seen[pointer] = struct{}{}
			walk(value.Elem())
			return
		}
		switch value.Kind() {
		case reflect.Struct:
			if skipExpressions && value.Type() == singletonValuesProductExprType {
				return
			}
			if value.CanInterface() {
				switch reference := value.Interface().(type) {
				case plan.ColRef:
					if reference.RelPos == tag {
						count++
					}
					return
				case plan.CorrColRef:
					if reference.RelPos == tag {
						count++
					}
					return
				}
			}
			for i := 0; i < value.NumField(); i++ {
				walk(value.Field(i))
			}
		case reflect.Slice, reflect.Array:
			for i := 0; i < value.Len(); i++ {
				walk(value.Index(i))
			}
		case reflect.Map:
			iterator := value.MapRange()
			for iterator.Next() {
				walk(iterator.Value())
			}
		}
	}
	walk(reflect.ValueOf(owner))
	return count
}
