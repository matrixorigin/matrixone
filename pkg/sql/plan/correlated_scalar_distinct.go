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
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

type scalarDistinctProbeInput struct {
	project   *plan.Node
	consumers []*plan.Node
}

// A numeric DISTINCT key may use a stored ENUM ordinal. Prove the
// conversion and every intermediate result before evaluating it eagerly.
func scalarDistinctIntegerSafe(expr *Expr) bool {
	_, ok := integerExpressionBoundsWithColumns(expr, nil, true)
	return ok
}

// A probe can count the original DISTINCT key after matching only when the
// subquery has one duplicate-eliminating boundary and pulling its predicates
// up leaves their evaluation total. The scalar's output need not be the key.
func (builder *QueryBuilder) scalarDistinctProbe(id int32) scalarDistinctProbeInput {
	var input scalarDistinctProbeInput
	hasNonEquality := false
	for {
		node := builder.qry.Nodes[id]
		if node.Limit != nil || node.Offset != nil || node.RankOption != nil ||
			len(node.OrderBy) != 0 || node.NotCacheable || len(node.SourceStep) != 0 {
			return scalarDistinctProbeInput{}
		}
		switch node.NodeType {
		case plan.Node_PROJECT:
			if len(node.BindingTags) != 1 {
				return scalarDistinctProbeInput{}
			}
			for _, expr := range node.ProjectList {
				if hasCorrCol(expr) || !correlatedSetExpressionSafe(expr) && !scalarDistinctIntegerSafe(expr) {
					return scalarDistinctProbeInput{}
				}
			}
			if input.project == nil {
				input.consumers = append(input.consumers, node)
			}
		case plan.Node_DISTINCT:
			if input.project != nil || len(node.Children) != 1 {
				return scalarDistinctProbeInput{}
			}
			input.project = builder.qry.Nodes[node.Children[0]]
			if input.project.NodeType != plan.Node_PROJECT {
				return scalarDistinctProbeInput{}
			}
		case plan.Node_FILTER:
			for _, pred := range node.FilterList {
				if !correlatedSetExpressionSafe(pred) {
					return scalarDistinctProbeInput{}
				}
				if !hasCorrCol(pred) {
					continue
				}
				if input.project == nil || !allCorrColsAtDepthOne(pred) {
					return scalarDistinctProbeInput{}
				}
				hasNonEquality = hasNonEquality || !correlatedSetEquality(pred)
			}
		case plan.Node_TABLE_SCAN:
			if len(input.consumers) > 0 && input.project != nil && hasNonEquality && correlatedExistenceScan(node) {
				return input
			}
			return scalarDistinctProbeInput{}
		default:
			return scalarDistinctProbeInput{}
		}
		if len(node.Children) != 1 {
			return scalarDistinctProbeInput{}
		}
		id = node.Children[0]
	}
}

// The key is a regular build projection column. Keep it beside the scalar
// payload so null extension and projection pruning preserve both identities.
func (builder *QueryBuilder) appendScalarDistinctProbeKey(input scalarDistinctProbeInput) (*Expr, error) {
	groups, keys, err := builder.distinctGroupKeys(input.project)
	if err != nil {
		return nil, err
	}
	position := int32(0)
	if len(keys) == 1 {
		position = keys[0]
	} else if len(keys) > 1 || len(groups) != 1 {
		return nil, nil
	}
	key := groups[position]
	oid := types.T(key.Typ.Id)
	if !keycodec.SupportsExactRawRuntimeFilter(oid) && oid != types.T_float32 && oid != types.T_float64 {
		return nil, nil
	}
	if int(position) >= len(input.project.ProjectList) {
		position = int32(len(input.project.ProjectList))
		input.project.ProjectList = append(input.project.ProjectList, DeepCopyExpr(key))
	}
	key = GetColExpr(key.Typ, input.project.BindingTags[0], position)
	for i := len(input.consumers) - 1; i >= 0; i-- {
		project := input.consumers[i]
		key = builder.pullupThroughProj(nil, project, project.BindingTags[0], key)
	}
	return key, nil
}

// Applying an unproven outer filter in a copied domain can evaluate it on rows
// the actual input would never see. Keeping it out can build quadratic work.
func (builder *QueryBuilder) distinctProbeNeedsActualInput(outerID int32, ctx *BindContext) bool {
	if len(ctx.whereFilters) == 0 {
		return false
	}
	outerTags := builder.collectBindingTags(builder.qry.Nodes[outerID])
	for _, filter := range splitPlanConjunctions(ctx.whereFilters) {
		if containsOnlyTags(filter, outerTags) && !paginationExpressionSafeWithLiteralCasts(filter, true) {
			return true
		}
	}
	return false
}
