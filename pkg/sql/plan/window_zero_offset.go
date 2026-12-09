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
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Keep the syntactic proof before folding can make a cast, expression or
// parameter look like the literal zero. The fully bound window still goes
// through the usual validation and is removed only if its plan is eligible.
func (builder *QueryBuilder) rememberLiteralZeroValueWindow(ast *tree.FuncExpr, spec *tree.WindowSpec, expr *plan.Expr) {
	window := expr.GetW()
	if (window.Name != "lag" && window.Name != "lead") || len(ast.Exprs) != 2 || spec.HasFrame {
		return
	}
	if _, ok := ast.Exprs[0].(*tree.UnresolvedName); !ok {
		return
	}
	offset, ok := ast.Exprs[1].(*tree.NumVal)
	if !ok || offset.Kind() != tree.Int || offset.Negative() {
		return
	}
	value, ok := offset.Uint64()
	if !ok || value != 0 {
		return
	}
	if builder.literalZeroValueWindows == nil {
		builder.literalZeroValueWindows = make(map[*plan.Expr]struct{})
	}
	builder.literalZeroValueWindows[expr] = struct{}{}
}

// A single result sorted by its projected value makes the window's input
// order unobservable. Match the whole live path from that result to one table
// scan, so there is no sibling consumer or later window to rebind.
func (builder *QueryBuilder) eliminateLiteralZeroValueWindow(rootID int32) {
	if len(builder.literalZeroValueWindows) != 1 || len(builder.userWindowNodes) != 1 ||
		len(builder.qry.Steps) != 1 || builder.sessionSelectLimitMayStopEarly || builder.sqlCalcFoundRows {
		return
	}
	root := builder.qry.Nodes[rootID]
	if !isZeroOffsetWindowProjection(root) {
		return
	}
	sort := builder.qry.Nodes[root.Children[0]]
	if sort.NodeType != plan.Node_SORT || !isUnboundedWindowIdentityEdge(sort) ||
		len(sort.OrderBy) != 1 || len(sort.ProjectList) != 0 {
		return
	}
	projection := builder.qry.Nodes[sort.Children[0]]
	if !isZeroOffsetWindowProjection(projection) ||
		!referencesWindowIdentitySlot(root.ProjectList[0], projection, 0) ||
		!referencesWindowIdentitySlot(sort.OrderBy[0].Expr, projection, 0) {
		return
	}

	child := builder.qry.Nodes[projection.Children[0]]
	for isZeroOffsetWindowProjection(child) {
		if !referencesWindowIdentitySlot(projection.ProjectList[0], child, 0) {
			return
		}
		projection = child
		child = builder.qry.Nodes[projection.Children[0]]
	}
	window := child
	if window.NodeType != plan.Node_WINDOW || !isUnboundedWindowIdentityEdge(window) ||
		len(window.ProjectList) != 0 || len(window.WinSpecList) != 1 ||
		!referencesWindowIdentitySlot(projection.ProjectList[0], window, window.WindowIdx) {
		return
	}
	if _, ok := builder.literalZeroValueWindows[window.WinSpecList[0]]; !ok {
		return
	}
	spec := window.WinSpecList[0].GetW()
	scan := builder.qry.Nodes[window.Children[0]]
	if len(spec.PartitionBy) != 0 {
		if scan.NodeType != plan.Node_PARTITION || !isUnboundedWindowIdentityEdge(scan) ||
			len(scan.ProjectList) != 0 || len(scan.OrderBy) != len(spec.PartitionBy) {
			return
		}
		scan = builder.qry.Nodes[scan.Children[0]]
	}
	if scan.NodeType != plan.Node_TABLE_SCAN || len(scan.Children) != 0 || scan.TableDef == nil ||
		len(scan.BindingTags) != 1 || len(scan.FilterList) != 0 || len(scan.ProjectList) != 0 ||
		scan.Limit != nil || scan.Offset != nil || scan.RankOption != nil {
		return
	}
	// The removed partition and ordering keys must be plain stored reads.
	for _, key := range spec.PartitionBy {
		if zeroOffsetStoredBigInt(key, scan) == nil {
			return
		}
	}
	for _, key := range spec.OrderBy {
		if zeroOffsetStoredBigInt(key.Expr, scan) == nil {
			return
		}
	}
	function := spec.WindowFunc.GetF()
	if function == nil || len(function.Args) != 2 {
		return
	}
	source := function.Args[0]
	column := zeroOffsetStoredBigInt(source, scan)
	resultType := projection.ProjectList[0].Typ
	if column == nil || column.Typ.NotNullable || source.Typ.NotNullable || resultType.NotNullable ||
		resultType.Id != source.Typ.Id || resultType.Width != source.Typ.Width || resultType.Scale != source.Typ.Scale {
		return
	}
	ref := source.GetCol()
	// Keep an expression boundary for MySQL result metadata. A bare column
	// reference would expose the stored column's origin and key flags.
	value, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "unary_plus", []*Expr{
		GetColExpr(source.Typ, ref.RelPos, ref.ColPos),
	})
	if err != nil {
		return
	}
	value.Typ = resultType
	projection.ProjectList[0] = value
	projection.Children[0] = scan.NodeId
}

func isUnboundedWindowIdentityEdge(node *plan.Node) bool {
	return len(node.Children) == 1 && node.Children[0] < node.NodeId &&
		node.Limit == nil && node.Offset == nil && node.RankOption == nil && len(node.FilterList) == 0
}

func isZeroOffsetWindowProjection(node *plan.Node) bool {
	return node.NodeType == plan.Node_PROJECT && isUnboundedWindowIdentityEdge(node) &&
		len(node.BindingTags) == 1 && len(node.ProjectList) == 1 && node.ProjectList[0].GetCol() != nil
}

func referencesWindowIdentitySlot(expr *plan.Expr, owner *plan.Node, slot int32) bool {
	col := expr.GetCol()
	return col != nil && len(owner.BindingTags) == 1 && col.RelPos == owner.BindingTags[0] && col.ColPos == slot
}

func zeroOffsetStoredBigInt(expr *plan.Expr, scan *plan.Node) *plan.ColDef {
	col := expr.GetCol()
	if col == nil || col.RelPos != scan.BindingTags[0] || col.ColPos < 0 ||
		int(col.ColPos) >= len(scan.TableDef.Cols) || expr.Typ.Id != int32(types.T_int64) {
		return nil
	}
	def := scan.TableDef.Cols[col.ColPos]
	if def == nil || def.GeneratedCol != nil || def.Typ.Id != expr.Typ.Id {
		return nil
	}
	return def
}
