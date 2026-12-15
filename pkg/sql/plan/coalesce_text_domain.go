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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func funcName(expr *Expr) string {
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		return strings.ToLower(fn.Func.ObjName)
	}
	return ""
}

// isBinderConversion reports a cast the binder inserted to align types. A SQL
// CAST, and the explicit overload that declares a binary value, are not.
func isBinderConversion(expr *Expr) bool {
	fn := expr.GetF()
	return fn != nil && funcName(expr) == "cast" && !fn.SyntaxExplicitCast &&
		isCastOverload(expr, 0) && len(fn.Args) == 2 && fn.Args[0] != nil
}

func isStaticBinaryString(expr *Expr) bool {
	return types.T(expr.Typ.Id).IsMySQLString() &&
		types.StaticStringDomain(makeTypeByPlan2Expr(expr)) == types.StringDomainBinary
}

// preserveProjectedTextHexWidth withdraws the byte-only slice bound before
// an outer expression or CTAS derives its type from HEX. A scalar subquery
// or transparent projection can hide a mixed COALESCE behind a reference
// until the physical projection layout is known.
func (b *baseBinder) preserveProjectedTextHexWidth(expr *Expr) {
	args := expr.GetF().GetArgs()
	if !b.builder.binarySelectors || len(args) != 1 || args[0].Typ.Id != int32(types.T_blob) {
		return
	}
	slice := args[0]
	var count *Expr
	switch funcName(slice) {
	case "left", "right":
		count = slice.GetF().Args[1]
	case "substring", "substr", "mid":
		if len(slice.GetF().Args) != 3 {
			return
		}
		count = slice.GetF().Args[2]
	default:
		return
	}
	width, known := binarySubstringLengthBound(count.GetLit())
	if !known || width == 0 || width > types.MaxVarcharLen {
		return
	}
	source := slice.GetF().Args[0]
	if !b.projectedMixedCoalesce(source, make(map[projectedCoalesceRef]bool), make(map[projectedCoalesceRef]bool)) {
		return
	}
	// With a BLOB source the slice bound above comes from the requested
	// length. On text rows that length counts characters, so ask HEX for
	// the capacity of that many UTF-8 characters, not that many bytes.
	textSlice := types.NewWithCharset(types.T_varchar, int32(width), 0, types.CharsetUTF8)
	resolved, ok := function.GetFunctionByNameWithoutError("hex", []types.Type{textSlice})
	if ok {
		typ := resolved.GetReturnType()
		if typ.Oid == types.T_text {
			// A wide text slice can produce more than a plain TEXT can store.
			typ.Width = types.MaxLongTextLen
		}
		expr.Typ.Id, expr.Typ.Width = int32(typ.Oid), typ.Width
	}
}

// A scalar subquery's row-selection boundary is transparent, unlike the
// same projection reached as a derived-table column.
type projectedCoalesceRef struct {
	nodeID, pos int32
	scalar      bool
}

// The first selector able to produce text must have a direct text arm.
// Inspect each operand only once while binding, including nested calls.
func selectsTextArm(e *Expr) bool {
	if !isStaticBinaryString(e) || e.GetF() == nil {
		return false
	}
	fid, _ := function.DecodeOverloadID(e.GetF().GetFunc().GetObj())
	args := e.GetF().Args
	for i, arg := range args {
		if function.IsStringValueArm(fid, i, len(args)) && function.TextRowSource(arg) {
			return true
		}
	}
	return false
}

// selectedTextValue follows only value edges, never predicates, lengths or
// padding. The caller resolves column references in its own coordinate space.
func selectedTextValue(expr *Expr, resolve func(*Expr) bool) bool {
	if expr == nil || !isStaticBinaryString(expr) {
		return false
	}
	if expr.GetLit() != nil {
		return function.TextRowSource(expr)
	}
	fn := expr.GetF()
	if fn == nil {
		return resolve != nil && resolve(expr)
	}
	if isBinderConversion(expr) {
		return selectedTextValue(fn.Args[0], resolve)
	}
	fid, _ := function.DecodeOverloadID(fn.Func.Obj)
	switch fid {
	case function.COALESCE, function.CASE, function.IFF:
		for i, arg := range fn.Args {
			if function.IsStringValueArm(fid, i, len(fn.Args)) && (function.TextRowSource(arg) || selectedTextValue(arg, resolve)) {
				return true
			}
		}
	default:
		i, _, forward := function.SelectedStringArgument(fid)
		return forward && i < len(fn.Args) && selectedTextValue(fn.Args[i], resolve)
	}
	return false
}

func (b *baseBinder) projectedMixedCoalesce(source *Expr, visiting, memo map[projectedCoalesceRef]bool) bool {
	return selectedTextValue(source, func(source *Expr) bool {
		var nodeID, pos int32
		if col := source.GetCol(); col != nil {
			var ok bool
			nodeID, ok = b.builder.tag2NodeID[col.RelPos]
			if !ok {
				return false
			}
			pos = col.ColPos
		} else if sub := source.GetSub(); sub != nil && sub.Typ == plan.SubqueryRef_SCALAR {
			nodeID = sub.NodeId
		} else {
			return false
		}
		if nodeID < 0 || int(nodeID) >= len(b.builder.qry.Nodes) || pos < 0 {
			return false
		}
		node := b.builder.qry.Nodes[nodeID]
		if node == nil || node.NodeType != plan.Node_PROJECT || int(pos) >= len(node.ProjectList) {
			return false
		}
		key := projectedCoalesceRef{nodeID: nodeID, pos: pos, scalar: source.GetSub() != nil}
		if result, ok := memo[key]; ok {
			return result
		}
		if visiting[key] {
			return false
		}
		visiting[key] = true
		defer delete(visiting, key)
		result := key.scalar && b.builder.singletonScalarTextGroup(nodeID) != nil ||
			!b.stringSourceHasDeclarationBoundary(source, nil, nil) &&
				b.projectedMixedCoalesce(node.ProjectList[pos], visiting, memo)
		memo[key] = result
		return result
	})
}

// A scalar projecting its sole grouping key can use a plain projection
// when a unique-key equality proves zero or one input rows. Keep the same
// proof for bind-time HEX capacity and for scalar subquery flattening.
func (builder *QueryBuilder) singletonScalarTextGroup(id int32) *Node {
	if !builder.binarySelectors || id < 0 || int(id) >= len(builder.ctxByNode) {
		return nil
	}
	scope := builder.ctxByNode[id]
	if scope == nil || len(scope.groups) != 1 || scope.isCorrelated || scope.isDistinct ||
		scope.hasHaving || len(scope.aggregates) != 0 || len(scope.windows) != 0 {
		return nil
	}
	root := builder.qry.Nodes[id]
	if root.NodeType != plan.Node_PROJECT || len(root.Children) != 1 || len(root.ProjectList) != 1 {
		return nil
	}
	group := builder.qry.Nodes[root.Children[0]]
	key := root.ProjectList[0].GetCol()
	if group.NodeType != plan.Node_AGG || len(group.BindingTags) != 2 ||
		key == nil || key.RelPos != group.BindingTags[0] || key.ColPos != 0 ||
		len(group.GroupBy) != 1 || len(group.AggList) != 0 || len(group.FilterList) != 0 ||
		hasInactiveGroupingColumn(group.GroupingFlag) || !selectedTextValue(group.GroupBy[0], nil) ||
		!builder.scalarGroupHasSingleInputRow(scope) {
		return nil
	}
	return group
}

// preserveMaterializedStringOutputs records the declaration on the producing
// projection. Inlining that projection must not expose a mixed COALESCE to
// consumers outside the query block.
func (builder *QueryBuilder) preserveMaterializedStringOutputs(node *Node, scope *BindContext) error {
	if !builder.binarySelectors || node.NodeType != plan.Node_PROJECT ||
		!builder.queryBlockOwnsStringDeclaration(node, scope) {
		return nil
	}
	binder := baseBinder{builder: builder}
	visiting, memo := make(map[projectedCoalesceRef]bool), make(map[projectedCoalesceRef]bool)
	for i, value := range node.ProjectList {
		if !binder.projectedMixedCoalesce(value, visiting, memo) {
			continue
		}
		declared, err := appendSyntaxExplicitCastBeforeExpr(builder.GetContext(), value, value.Typ)
		if err != nil {
			return err
		}
		declared.Typ = value.Typ
		node.ProjectList[i] = declared
	}
	return nil
}

// stringDomainWitness skips the physical slot and exposes only the original
// declaration. Keep the witness on the slot so it survives plan copies, RPC
// and parameter renumbering without duplicating its expression tree.
func stringDomainWitness(expr *Expr) *Expr {
	source := expr.GetPreparedNumeric().GetStringDomainSource()
	if function.TextRowsSlot(expr) != nil {
		return source.GetPreparedNumeric().GetStringDomainSource()
	}
	return source
}

func bindTextRowsSlot(expr *Expr, pos int32) {
	if function.TextRowsSlot(expr) != nil {
		return
	}
	slot := GetColExpr(types.T_bool.ToType().PlanType(), function.TextRowsRef, pos)
	if witness := stringDomainWitness(expr); witness != nil {
		ensurePreparedNumericMetadata(slot).StringDomainSource = witness
	}
	ensurePreparedNumericMetadata(expr).StringDomainSource = slot
}

// bindProjectedTextRows runs after pruning and column remapping. Only a
// demanded value crossing a retained projection needs another physical
// column. Pass-through operators (including scalar joins) transport that
// BOOL just like any other column, across local and remote pipelines alike.
func bindProjectedTextRows(q *Query) {
	type output struct{ node, pos int32 }
	columns := make(map[output]int32)
	added := make(map[int32]int32)
	windowResults := make(map[*plan.ColRef]int32)
	var maskFor func(*Node, *Expr) int32
	bind := func(n *Node, ref *Expr) bool {
		pos := maskFor(n, ref)
		if pos < 0 {
			return false
		}
		bindTextRowsSlot(ref, pos)
		return true
	}
	maskFor = func(parent *Node, ref *Expr) int32 {
		col := ref.GetCol()
		if col == nil || col.RelPos < 0 || int(col.RelPos) >= len(parent.Children) {
			return -1
		}
		id := parent.Children[col.RelPos]
		child := q.Nodes[id]
		key := output{id, col.ColPos}
		if pos, ok := columns[key]; ok {
			return pos
		}
		columns[key] = -1
		if col.ColPos < 0 || int(col.ColPos) >= len(child.ProjectList) {
			return -1
		}
		value := child.ProjectList[col.ColPos]
		var mask *Expr
		if input := value.GetCol(); input != nil {
			switch child.NodeType {
			case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT, plan.Node_JOIN, plan.Node_PARTITION, plan.Node_WINDOW:
				if pos := maskFor(child, value); pos >= 0 {
					mask = GetColExpr(types.T_bool.ToType().PlanType(), input.RelPos, pos)
				}
			}
		} else if child.NodeType == plan.Node_PROJECT && selectedTextValue(value, func(e *Expr) bool { return bind(child, e) }) {
			// Read a sibling's executor without duplicating its expression.
			mask = makePlan2BoolConstExprWithType(false)
			bindTextRowsSlot(mask, col.ColPos)
		}
		if mask == nil {
			return -1
		}
		pos := int32(len(child.ProjectList))
		child.ProjectList = append(child.ProjectList, mask)
		columns[key] = pos
		added[id]++
		return pos
	}
	visit := func(n *Node, e *Expr) {
		fn := e.GetF()
		if fn == nil {
			return
		}
		fid, _ := function.DecodeOverloadID(fn.GetFunc().GetObj())
		src, consume, forward := function.SelectedStringArgument(fid)
		if isBinderConversion(e) {
			src, forward = 0, true
		}
		for i, arg := range fn.Args {
			if arg.GetCol() != nil && isStaticBinaryString(arg) &&
				(i == src && (consume || forward) || function.IsStringValueArm(fid, i, len(fn.Args))) {
				bind(n, arg)
			}
		}
	}
	seen := make(map[int32]bool)
	var walk func(int32)
	walk = func(id int32) {
		if seen[id] {
			return
		}
		seen[id] = true
		n := q.Nodes[id]
		for _, c := range n.Children {
			walk(c)
		}
		// VisitExprTree includes each window function, partition and order key.
		bindInputs := func(e *Expr) error {
			if n.NodeType == plan.Node_WINDOW && len(n.Children) == 1 {
				if c := e.GetCol(); c != nil && c.RelPos == -1 {
					windowResults[c] = n.Children[0]
				}
			}
			visit(n, e)
			return nil
		}
		for _, list := range [][]*Expr{n.ProjectList, n.OnList, n.FilterList, n.AggList, n.GroupBy, n.WinSpecList} {
			for _, e := range list {
				_ = plan.VisitExprTree(e, bindInputs)
			}
		}
		for _, order := range n.OrderBy {
			_ = plan.VisitExprTree(order.Expr, bindInputs)
		}
	}
	for _, root := range q.Steps {
		walk(root)
	}

	// WINDOW appends its results after all child columns. A later consumer
	// can widen that input even after the window itself was visited. Move
	// only local result references, preserving every fused slot's offset and
	// the public ordering of the window's own projection.
	for col, input := range windowResults {
		col.ColPos += added[input]
	}
}
