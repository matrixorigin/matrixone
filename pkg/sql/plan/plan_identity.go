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
	"reflect"

	"github.com/gogo/protobuf/proto"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// planIdentity is transient proof state, not an executable copy of a plan.
// Nodes are kept in traversal order so child links and binding tags can be
// normalized consistently across independently bound trees.
type planIdentity struct {
	nodes     []*planpb.Node
	positions map[int32]int32
	tags      map[int32]int32
}

func (builder *QueryBuilder) collectPlanIdentity(rootID int32, allowJoinAndDistinct bool) (*planIdentity, bool) {
	identity := &planIdentity{positions: make(map[int32]int32), tags: make(map[int32]int32)}
	var visit func(int32) bool
	visit = func(id int32) bool {
		if id < 0 || int(id) >= len(builder.qry.Nodes) {
			return false
		}
		if _, seen := identity.positions[id]; seen {
			return false
		}
		node := builder.qry.Nodes[id]
		if node == nil || node.Limit != nil || node.Offset != nil {
			return false
		}
		switch node.NodeType {
		case planpb.Node_TABLE_SCAN:
			if len(node.Children) != 0 {
				return false
			}
		case planpb.Node_PROJECT, planpb.Node_FILTER, planpb.Node_AGG:
			if len(node.Children) != 1 {
				return false
			}
		case planpb.Node_DISTINCT:
			if !allowJoinAndDistinct || len(node.Children) != 1 {
				return false
			}
		case planpb.Node_JOIN:
			if !allowJoinAndDistinct || len(node.Children) != 2 {
				return false
			}
		default:
			return false
		}
		identity.positions[id] = int32(len(identity.nodes))
		for _, tag := range node.BindingTags {
			if _, exists := identity.tags[tag]; exists {
				return false
			}
			identity.tags[tag] = int32(len(identity.tags))
		}
		identity.nodes = append(identity.nodes, node)
		for _, child := range node.Children {
			if !visit(child) {
				return false
			}
		}
		return true
	}
	if !visit(rootID) {
		return nil, false
	}
	return identity, true
}

// normalize changes only planner-local node and binding identities. It keeps
// semantic fields, including source metadata, snapshots and expression types.
func (identity *planIdentity) normalize(allowCorrelated bool) ([]*planpb.Node, bool) {
	result := make([]*planpb.Node, 0, len(identity.nodes))
	for _, original := range identity.nodes {
		// Table definitions are read-only and are not normalized here. Share
		// them while comparing their complete contents, instead of cloning a
		// potentially wide schema.
		source := *original
		source.TableDef, source.Stats, source.AnalyzeInfo = nil, nil, nil
		node := proto.Clone(&source).(*planpb.Node)
		node.TableDef = original.TableDef
		node.NodeId = 0
		for i, child := range node.Children {
			node.Children[i] = identity.positions[child]
		}
		for i, tag := range node.BindingTags {
			node.BindingTags[i] = identity.tags[tag]
		}
		lists := [][]*planpb.Expr{node.ProjectList, node.FilterList, node.GroupBy, node.AggList, node.BlockFilterList}
		if node.NodeType == planpb.Node_JOIN {
			lists = append(lists, node.OnList)
		}
		for _, list := range lists {
			for _, expr := range list {
				if !normalizePlanIdentityExpr(expr, identity.tags, allowCorrelated) {
					return nil, false
				}
			}
		}
		result = append(result, node)
	}
	return result, true
}

func equalPlanIdentities(left, right []*planpb.Node) bool {
	if len(left) != len(right) {
		return false
	}
	for i, l := range left {
		r := right[i]
		// Avoid protobuf's costly reflective field lookup for identical table
		// definitions. Fall back to protobuf equality for equivalent encodings
		// such as nil and empty fields or different internal caches.
		if l.TableDef != r.TableDef && !reflect.DeepEqual(l.TableDef, r.TableDef) && !proto.Equal(l.TableDef, r.TableDef) {
			return false
		}
		leftNode, rightNode := *l, *r
		leftNode.TableDef, rightNode.TableDef = nil, nil
		if !proto.Equal(&leftNode, &rightNode) {
			return false
		}
	}
	return true
}

// Type contains only scalar, string, and byte fields, so an exact structural
// match implies protobuf equality. Keep protobuf's treatment of equivalent
// encodings as a fallback. Do not apply this shortcut to arbitrary messages:
// they may contain shared pointers to floating-point NaNs.
func equalPlanType(left, right *planpb.Type) bool {
	return reflect.DeepEqual(left, right) || proto.Equal(left, right)
}

func normalizePlanIdentityExpr(expr *planpb.Expr, tags map[int32]int32, allowCorrelated bool) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *planpb.Expr_Col:
		if e.Col == nil {
			return false
		}
		tag, ok := tags[e.Col.RelPos]
		if !ok {
			return false
		}
		e.Col.RelPos = tag
	case *planpb.Expr_Corr:
		// An outer reference is not owned by this subtree. Its original tag
		// and depth must match rather than being renumbered with local tags.
		if !allowCorrelated || e.Corr == nil {
			return false
		}
	case *planpb.Expr_F:
		if e.F == nil {
			return false
		}
		for _, arg := range e.F.Args {
			if !normalizePlanIdentityExpr(arg, tags, allowCorrelated) {
				return false
			}
		}
	case *planpb.Expr_List:
		if e.List == nil {
			return false
		}
		for _, arg := range e.List.List {
			if !normalizePlanIdentityExpr(arg, tags, allowCorrelated) {
				return false
			}
		}
	case *planpb.Expr_Lit, *planpb.Expr_T, *planpb.Expr_P:
	default:
		return false
	}
	return true
}
