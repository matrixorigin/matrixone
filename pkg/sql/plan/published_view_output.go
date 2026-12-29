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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// finishPublishedViewOutput ends one bound definition before binding the SQL
// that consumes it. The SINK's child, not the SINK itself, produces the actual
// visible row layout. The caller can reference only the independent scan tag.
// The edge is not an authorization decision and must not enable private name
// resolution on its own.
func (builder *QueryBuilder) finishPublishedViewOutput(root int32, definition *BindContext, columns []*ColDef) (int32, error) {
	node := builder.qry.Nodes[root]
	width := len(definition.headings)
	if width == 0 || width != len(columns) || width > len(definition.projects) || width > len(node.ProjectList) || len(node.BindingTags) != 1 || node.BindingTags[0] != definition.rootTag() {
		return 0, moerr.NewViewWrongList(builder.GetContext())
	}
	for i, col := range columns {
		bound, slot := definition.projects[i], node.ProjectList[i]
		if col == nil || col.Hidden || col.Name != sqlcompat.ToLower(definition.headings[i]) ||
			bound == nil || slot == nil || !publishedViewSlotTypeMatches(bound.Typ, slot.Typ) {
			return 0, moerr.NewViewWrongList(builder.GetContext())
		}
		logicalType := bound.Typ
		domain := definition.mysqlSpecialOrderTypeForProject(int32(i))
		if domain == nil && isEnumOrSetPlanType(&col.Typ) {
			// Released parsers ignored COLLATE while retaining the original SQL.
			// Recover the member domain for catalog validation only; the visible
			// expression and its definition retain the explicit text collation.
			domain = builder.publishedViewLegacyMemberDomain(definition, bound)
		}
		if domain != nil {
			// Use the same logical domain as CREATE VIEW.
			logicalType = *domain
		}
		// CREATE VIEW persists the storage representation of planner text types.
		sanitizePlannerCollationType(&logicalType, true)
		if !publishedViewSlotTypeMatches(col.Typ, logicalType) {
			return 0, moerr.NewViewWrongList(builder.GetContext())
		}
	}

	producerTag, scanTag, callerTag := builder.genNewBindTag(), builder.genNewBindTag(), builder.genNewBindTag()
	producer, scan, caller := make([]*Expr, width), make([]*Expr, width), make([]*Expr, width)
	for i := range columns {
		typ := node.ProjectList[i].Typ
		producer[i] = publishedViewSlot(definition.rootTag(), int32(i), typ)
		scan[i] = publishedViewSlot(scanTag, int32(i), typ)
		caller[i] = publishedViewSlot(scanTag, int32(i), typ)
	}
	projectID := builder.appendNode(&Node{
		NodeType: plan.Node_PROJECT, Children: []int32{root}, ProjectList: producer, BindingTags: []int32{producerTag},
	}, definition)
	sinkID := appendSinkNodeWithTag(builder, definition, projectID, producerTag)
	if builder.preserveSinkProjection == nil {
		builder.preserveSinkProjection = make(map[int32]struct{})
	}
	builder.preserveSinkProjection[sinkID] = struct{}{}
	step := int32(len(builder.qry.Steps))
	builder.qry.Steps = append(builder.qry.Steps, sinkID)

	callerCtx := NewBindContext(builder, nil)
	callerCtx.cteName = definition.cteName
	callerCtx.headings = append([]string(nil), definition.headings...)
	callerCtx.projects = caller
	callerCtx.projectTag = callerTag
	for i, col := range columns {
		if definition.unicodeCIResult(definition.projects[i]) {
			callerCtx.rememberUnicodeCI(caller[i], true)
		}
		if isEnumOrSetPlanType(&col.Typ) && definition.mysqlSpecialOrderTypeForProject(int32(i)) != nil {
			// ORDER BY may reconstruct a definition-order key from the display
			// slot, subject to the ordinary reversibility check. Never export
			// the raw producer expression or an extra storage slot.
			callerCtx.setMySQLSpecialOrderType(int32(i), &col.Typ)
		}
	}
	// Authorization for this boundary is carried by the bound occurrences,
	// not a legacy chain of subscriber-side view names.
	scanID := builder.appendNode(&Node{
		NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{step}, ProjectList: scan, BindingTags: []int32{scanTag},
	}, callerCtx)
	return builder.appendNode(&Node{
		NodeType: plan.Node_PROJECT, Children: []int32{scanID}, ProjectList: caller, BindingTags: []int32{callerTag},
	}, callerCtx), nil
}

// Follow only value-preserving references to the exact display wrapper. The
// catalog compatibility check must see the member domain even when COLLATE
// has removed ordering provenance from a derived or published view binding.
func (builder *QueryBuilder) publishedViewLegacyMemberDomain(definition *BindContext, expr *Expr) *Type {
	visited := make(map[[2]int32]struct{})
	explicit := false
	for expr != nil && types.T(expr.Typ.Id).IsMySQLString() {
		explicit = explicit || hasExplicitCollation(expr)
		if isEnumOrSetDisplayValueExpr(expr) {
			if !explicit {
				return nil
			}
			member := *expr
			member.Typ.CollationCoercibilitySet = false
			return definition.mysqlSpecialOrderTypeForExpr(&member)
		}
		col := expr.GetCol()
		if col == nil {
			return nil
		}
		nodeID, ok := builder.tag2NodeID[col.RelPos]
		if !ok {
			return nil
		}
		source := builder.publishedViewMemberProjection(nodeID, col.RelPos, col.ColPos, visited)
		// A COLLATE may change collation metadata, but a transparent text
		// reference cannot change its value type or carry a new member domain.
		if source == nil || source.Typ.Id != expr.Typ.Id || source.Typ.Width != expr.Typ.Width ||
			source.Typ.Scale != expr.Typ.Scale || source.Typ.Enumvalues != expr.Typ.Enumvalues ||
			source.Typ.EnumCollation != expr.Typ.EnumCollation {
			return nil
		}
		expr = source
	}
	return nil
}

// Before optimization, a stream's output position belongs to the SINK's
// child. SINK and SINK_SCAN may use their own tag for the passthrough refs;
// following that tag instead of the actual stream edge would form a cycle.
func (builder *QueryBuilder) publishedViewMemberProjection(nodeID, tag, pos int32, visited map[[2]int32]struct{}) *Expr {
	for nodeID >= 0 && int(nodeID) < len(builder.qry.Nodes) && pos >= 0 {
		key := [2]int32{nodeID, pos}
		if _, seen := visited[key]; seen {
			return nil
		}
		visited[key] = struct{}{}
		node := builder.qry.Nodes[nodeID]
		switch node.NodeType {
		case plan.Node_PROJECT:
			if int(pos) < len(node.ProjectList) {
				return node.ProjectList[pos]
			}
			return nil
		case plan.Node_AGG:
			// An active group key can be referenced by position, but an
			// aggregate result has no transparent member origin.
			if len(node.BindingTags) > 0 && tag == node.BindingTags[0] && int(pos) < len(node.GroupBy) {
				return node.GroupBy[pos]
			}
			return nil
		case plan.Node_SINK_SCAN:
			if len(node.SourceStep) != 1 || !publishedViewPassthroughSlot(node, pos) {
				return nil
			}
			step := node.SourceStep[0]
			if step < 0 || int(step) >= len(builder.qry.Steps) {
				return nil
			}
			nodeID = builder.qry.Steps[step]
			if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) || builder.qry.Nodes[nodeID].NodeType != plan.Node_SINK {
				return nil
			}
			continue
		case plan.Node_SINK:
			if !publishedViewPassthroughSlot(node, pos) {
				return nil
			}
		case plan.Node_FILTER, plan.Node_SORT, plan.Node_DISTINCT:
			// These nodes preserve the selected row's value positions.
			if len(node.ProjectList) != 0 && !publishedViewPassthroughSlot(node, pos) {
				return nil
			}
		default:
			return nil
		}
		if len(node.Children) != 1 {
			return nil
		}
		nodeID = node.Children[0]
	}
	return nil
}

func publishedViewPassthroughSlot(node *Node, pos int32) bool {
	if int(pos) >= len(node.ProjectList) || node.ProjectList[pos] == nil {
		return false
	}
	col := node.ProjectList[pos].GetCol()
	return col != nil && col.ColPos == pos
}

func publishedViewSlot(tag, pos int32, typ Type) *Expr {
	return &Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag, ColPos: pos}}}
}

func publishedViewSlotTypeMatches(a, b Type) bool {
	return a.Id == b.Id && a.Width == b.Width && a.Scale == b.Scale &&
		a.Enumvalues == b.Enumvalues && a.EnumEncoding == b.EnumEncoding && a.EnumCollation == b.EnumCollation
}
