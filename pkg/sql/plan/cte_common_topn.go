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
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// hoistCommonCTEConsumerTopN bounds a shared CTE producer when every consumer
// reads it only through the same literal ORDER BY ... LIMIT. The union of the
// consumer demands is then one top-L of the producer, so the producer may
// materialize just those rows. Consumer TopNs are kept: they restore each
// consumer's ordering contract on at most L rows and keep the drain proofs
// computed during admission valid. Any other consumer shape keeps the full
// producer.
func (builder *QueryBuilder) hoistCommonCTEConsumerTopN(
	cteRef *CTERef,
	rootID, producerRootID int32,
) int32 {
	if builder.sqlCalcFoundRows || builder.isForUpdate ||
		builder.optimizerHints != nil && builder.optimizerHints.pushDownLimitToScan != 0 {
		return producerRootID
	}
	if cteRef == nil || len(cteRef.occurrences) < 2 {
		return producerRootID
	}

	parents := make(map[int32][]int32)
	builder.collectCTEParents(rootID, parents, make(map[int32]bool))
	first := cteRef.occurrences[0]
	var commonOrder []*planpb.OrderBySpec
	var commonLimit uint64
	for i, occurrence := range cteRef.occurrences {
		order, limit, ok := builder.cteConsumerTopN(occurrence, parents)
		if !ok {
			return producerRootID
		}
		for _, spec := range order {
			replaceColRefTag(spec.Expr, occurrence.rootTag, first.rootTag)
		}
		if i == 0 {
			commonOrder, commonLimit = order, limit
			continue
		}
		if limit != commonLimit || !sameCTEConsumerOrder(commonOrder, order) {
			return producerRootID
		}
	}

	// Resolve the producer output before the SORT hides it: the SINK column
	// remap reads the binding tag of its direct child, so the bounded producer
	// keeps the usual SINK -> PROJECT(tag) shape with a pass-through PROJECT.
	// Its fresh tag makes unused SINK outputs and Sink Scan NDVs unprovable;
	// both only affect the at most L materialized rows.
	output := getProjectionByLastNodeWithTag(builder, producerRootID, first.rootTag)
	if len(output) != len(first.types) || len(output) == 0 || output[0].GetCol().GetRelPos() != first.rootTag {
		return producerRootID
	}
	sortID := builder.appendNode(&planpb.Node{
		NodeType: planpb.Node_SORT,
		Children: []int32{producerRootID},
		OrderBy:  commonOrder,
		Limit:    makePlan2Uint64ConstExprWithType(commonLimit),
		SpillMem: builder.sortSpillMem,
	}, first.ctx)
	return builder.appendNode(&planpb.Node{
		NodeType:    planpb.Node_PROJECT,
		Children:    []int32{sortID},
		ProjectList: output,
		BindingTags: []int32{builder.genNewBindTag()},
	}, first.ctx)
}

// cteConsumerTopN returns the ORDER BY of the TopN directly above one CTE
// occurrence, rewritten to reference only the occurrence's output tag. Only
// single-parent plain projections with total entries may separate the
// occurrence from the TopN.
func (builder *QueryBuilder) cteConsumerTopN(
	occurrence cteOccurrence,
	parents map[int32][]int32,
) ([]*planpb.OrderBySpec, uint64, bool) {
	var projects []*planpb.Node
	nodeID := occurrence.rootID
	for range builder.qry.Nodes {
		nodeParents := parents[nodeID]
		if len(nodeParents) != 1 {
			return nil, 0, false
		}
		nodeID = nodeParents[0]
		node := builder.qry.Nodes[nodeID]
		if node == nil || len(node.Children) != 1 {
			return nil, 0, false
		}
		switch node.NodeType {
		case planpb.Node_PROJECT:
			if len(node.BindingTags) != 1 || !plainUnboundedInputNode(node) ||
				!builder.cteConsumerProjectionIsTotal(node) {
				return nil, 0, false
			}
			projects = append(projects, node)
		case planpb.Node_SORT:
			return builder.canonicalCTEConsumerTopN(occurrence, node, projects)
		default:
			return nil, 0, false
		}
	}
	return nil, 0, false
}

// cteConsumerProjectionIsTotal reports whether every entry of a reader
// projection below the TopN is a column, a literal or a proven total
// expression. The hoist moves these entries from every producer row to the at
// most L rows the producer TopN keeps, so a fallible entry could otherwise
// lose the error an excluded row raises.
func (builder *QueryBuilder) cteConsumerProjectionIsTotal(project *planpb.Node) bool {
	for _, expr := range project.ProjectList {
		if !isTruncationSafeRowExpr(expr) && !builder.existentialValueIsTotal(expr, nil) {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) canonicalCTEConsumerTopN(
	occurrence cteOccurrence,
	sort *planpb.Node,
	projects []*planpb.Node,
) ([]*planpb.OrderBySpec, uint64, bool) {
	if len(sort.OrderBy) == 0 || len(sort.FilterList) != 0 || sort.RankOption != nil || sort.Offset != nil {
		return nil, 0, false
	}
	limit, ok := getLiteralUint64(sort.Limit)
	if !ok || limit == 0 {
		return nil, 0, false
	}
	order := make([]*planpb.OrderBySpec, len(sort.OrderBy))
	for i, spec := range sort.OrderBy {
		if spec == nil || spec.Expr == nil {
			return nil, 0, false
		}
		expr := DeepCopyExpr(spec.Expr)
		for j := len(projects) - 1; j >= 0 && expr != nil; j-- {
			expr = inlineCTEConsumerProjection(expr, projects[j])
		}
		if expr == nil || !cteConsumerOrderExprIsLocal(expr, occurrence.rootTag, len(occurrence.types)) ||
			ContainsVolatileFunction(expr) {
			return nil, 0, false
		}
		order[i] = &planpb.OrderBySpec{Expr: expr, Flag: spec.Flag, Collation: spec.Collation}
	}
	return order, limit, true
}

// inlineCTEConsumerProjection replaces references to project's output by
// copies of its ProjectList entries. It returns nil for an invalid reference.
func inlineCTEConsumerProjection(expr *planpb.Expr, project *planpb.Node) *planpb.Expr {
	tag := project.BindingTags[0]
	switch e := expr.Expr.(type) {
	case *planpb.Expr_Col:
		if e.Col == nil || e.Col.RelPos != tag {
			return expr
		}
		if e.Col.ColPos < 0 || int(e.Col.ColPos) >= len(project.ProjectList) {
			return nil
		}
		return DeepCopyExpr(project.ProjectList[e.Col.ColPos])
	case *planpb.Expr_F:
		if e.F == nil {
			return nil
		}
		for i, arg := range e.F.Args {
			if arg == nil {
				return nil
			}
			if e.F.Args[i] = inlineCTEConsumerProjection(arg, project); e.F.Args[i] == nil {
				return nil
			}
		}
	}
	return expr
}

// cteConsumerOrderExprIsLocal accepts scalar column, literal, type (cast
// target) and function expressions over the occurrence output only. Subquery,
// correlated, window, parameter and variable nodes are rejected because they
// are not a pure function of one producer row.
func cteConsumerOrderExprIsLocal(expr *planpb.Expr, tag int32, width int) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *planpb.Expr_Col:
		return e.Col != nil && e.Col.RelPos == tag && e.Col.ColPos >= 0 && int(e.Col.ColPos) < width
	case *planpb.Expr_Lit, *planpb.Expr_T:
		return true
	case *planpb.Expr_F:
		if e.F == nil || e.F.Func == nil {
			return false
		}
		for _, arg := range e.F.Args {
			if !cteConsumerOrderExprIsLocal(arg, tag, width) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func sameCTEConsumerOrder(a, b []*planpb.OrderBySpec) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Flag != b[i].Flag || a[i].Collation != b[i].Collation ||
			!exprStructuralEqual(a[i].Expr, b[i].Expr) {
			return false
		}
	}
	return true
}
