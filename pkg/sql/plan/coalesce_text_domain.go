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
		result := !b.stringSourceHasDeclarationBoundary(source, nil, nil) &&
			b.projectedMixedCoalesce(node.ProjectList[pos], visiting, memo)
		memo[key] = result
		return result
	})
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

// bindProjectedTextRows runs after pruning and column remapping. Only a
// demanded value crossing a retained projection needs another physical
// column. Pass-through operators (including scalar joins) transport that
// BOOL just like any other column, across local and remote pipelines alike.
func bindProjectedTextRows(q *Query) {
	type output struct{ node, pos int32 }
	columns := make(map[output]int32)
	var maskFor func(*Node, *Expr) *Expr
	bind := func(n *Node, ref *Expr) bool {
		mask := maskFor(n, ref)
		if mask == nil {
			return false
		}
		ensurePreparedNumericMetadata(ref).StringDomainSource = mask
		return true
	}
	maskFor = func(parent *Node, ref *Expr) *Expr {
		col := ref.GetCol()
		if col == nil || col.RelPos < 0 || int(col.RelPos) >= len(parent.Children) {
			return nil
		}
		id := parent.Children[col.RelPos]
		child := q.Nodes[id]
		key := output{id, col.ColPos}
		pos, ok := columns[key]
		if !ok {
			columns[key] = -1
			if col.ColPos < 0 || int(col.ColPos) >= len(child.ProjectList) {
				return nil
			}
			value := child.ProjectList[col.ColPos]
			var mask *Expr
			if input := value.GetCol(); input != nil {
				switch child.NodeType {
				case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT, plan.Node_JOIN, plan.Node_PARTITION:
					mask = maskFor(child, value)
				}
			} else if child.NodeType == plan.Node_PROJECT && selectedTextValue(value, func(e *Expr) bool { return bind(child, e) }) {
				// A projection-local BOOL slot reads its earlier sibling's
				// executor. It has no executable copy of the value expression.
				mask = makePlan2BoolConstExprWithType(false)
				ensurePreparedNumericMetadata(mask).StringDomainSource = GetColExpr(mask.Typ, function.TextRowsSibling, col.ColPos)
			}
			if mask == nil {
				return nil
			}
			pos = int32(len(child.ProjectList))
			child.ProjectList = append(child.ProjectList, mask)
			columns[key] = pos
		}
		if pos < 0 {
			return nil
		}
		return GetColExpr(child.ProjectList[pos].Typ, col.RelPos, pos)
	}
	var visit func(*Node, *Expr)
	visit = func(n *Node, e *Expr) {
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
			visit(n, arg)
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
		for _, list := range [][]*Expr{n.ProjectList, n.OnList, n.FilterList, n.AggList, n.GroupBy} {
			for _, e := range list {
				visit(n, e)
			}
		}
		for _, order := range n.OrderBy {
			visit(n, order.Expr)
		}
	}
	for _, root := range q.Steps {
		walk(root)
	}
}
