// Copyright 2022 Matrix Origin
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
	"math"
	"strings"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// postJoinPagination carries the one pagination boundary that must be applied
// after the correlated join. Its expressions are remapped while predicates are
// pulled through the right-hand projections.
type postJoinPagination struct {
	boundary int32
	outerID  *plan.Expr
	marker   *plan.Expr
	orderBy  []*plan.OrderBySpec
	offset   uint64
	crossed  bool
}

type correlatedPaginationBoundary struct {
	id    int32
	root  bool
	preds []*plan.Expr
}

func zeroLimitScalarHasControlFunction(statement tree.SelectStatement) bool {
	var selectNode *tree.Select
	switch stmt := statement.(type) {
	case *tree.ParenSelect:
		if stmt != nil {
			selectNode = stmt.Select
		}
	case *tree.Select:
		selectNode = stmt
	}
	if selectNode == nil || selectNode.Limit == nil || !zeroLimitLiteral(selectNode.Limit.Count) {
		return false
	}

	found := false
	walkGroupingSetOrderByExpr(&tree.Subquery{Select: statement}, func(expr tree.Expr) bool {
		if found {
			return false
		}
		fn, ok := expr.(*tree.FuncExpr)
		if ok && fn.FuncName != nil {
			name := strings.ToLower(fn.FuncName.Origin())
			found = name == "mo_ctl" || name == "fault_inject"
		}
		return !found
	})
	return found
}

// zeroLimitScalarSourceSafe checks the original SQL tree before binding can
// inline SQL UDFs or fold away their unused arguments. The planner rewrite is
// limited to a one-column SELECT over one direct ordinary-table reference.
func zeroLimitScalarSourceSafe(statement tree.SelectStatement, ctx *BindContext) bool {
	if ctx == nil || ctx.remapOption != nil || ctx.snapshot != nil {
		return false
	}

	var selectNode *tree.Select
	switch stmt := statement.(type) {
	case *tree.ParenSelect:
		if stmt == nil {
			return false
		}
		selectNode = stmt.Select
	case *tree.Select:
		selectNode = stmt
	default:
		return false
	}
	if selectNode == nil || selectNode.IsPerform || selectNode.RewriteOption != nil ||
		selectNode.TimeWindow != nil || selectNode.RankOption != nil ||
		selectNode.With != nil || selectNode.Ep != nil || selectNode.SelectLockInfo != nil ||
		selectNode.Limit == nil || !zeroLimitLiteral(selectNode.Limit.Count) ||
		!nonNegativeIntegerLiteralOrNil(selectNode.Limit.Offset) {
		return false
	}
	clause, ok := selectNode.Select.(*tree.SelectClause)
	if !ok || clause == nil || clause.Distinct || clause.GroupBy != nil ||
		clause.Having != nil || clause.Option != 0 || clause.From == nil ||
		len(clause.From.Tables) != 1 || len(clause.Exprs) != 1 ||
		clause.Exprs[0].Expr == nil {
		return false
	}
	if !zeroLimitSourceExprSafe(clause.Exprs[0].Expr, true, 0) {
		return false
	}
	if clause.Where != nil && !zeroLimitSourceExprSafe(clause.Where.Expr, true, 0) {
		return false
	}
	// Bound-expression validation below still rejects unsafe sort keys.
	for _, order := range selectNode.OrderBy {
		if order == nil || !zeroLimitSourceExprSafe(order.Expr, false, 0) {
			return false
		}
	}

	var tableExpr tree.TableExpr = clause.From.Tables[0]
	if join, ok := tableExpr.(*tree.JoinTableExpr); ok {
		if join == nil || join.Right != nil || join.Cond != nil || join.Option != "" ||
			(join.JoinType != "" && join.JoinType != tree.JOIN_TYPE_CROSS) {
			return false
		}
		tableExpr = join.Left
	}
	aliased, ok := tableExpr.(*tree.AliasedTableExpr)
	if !ok || aliased == nil || len(aliased.IndexHints) != 0 || len(aliased.As.Cols) != 0 {
		return false
	}
	table, ok := aliased.Expr.(*tree.TableName)
	if !ok || table == nil || table.AtTsExpr != nil || table.IcebergRef != nil || table.ExplicitCatalog {
		return false
	}
	if table.Schema() == "" && ctx.findCTE(string(table.ObjectName)) != nil {
		return false
	}
	return true
}

func zeroLimitLiteral(expr tree.Expr) bool {
	value, ok := expr.(*tree.NumVal)
	if !ok || value == nil || value.Negative() ||
		(value.ValType != tree.P_int64 && value.ValType != tree.P_uint64) {
		return false
	}
	limit, ok := value.Uint64()
	return ok && limit == 0
}

func nonNegativeIntegerLiteralOrNil(expr tree.Expr) bool {
	if expr == nil {
		return true
	}
	value, ok := expr.(*tree.NumVal)
	if !ok || value == nil || value.Negative() ||
		(value.ValType != tree.P_int64 && value.ValType != tree.P_uint64) {
		return false
	}
	_, ok = value.Uint64()
	return ok
}

// This explicit, bounded AST walker is intentionally smaller than the SQL
// expression grammar. Unknown expression kinds fail closed; tree.Expr.Accept
// is not safe here because several parser nodes leave it unimplemented.
func zeroLimitSourceExprSafe(expr tree.Expr, allowValueOps bool, depth int) bool {
	if expr == nil || depth > 128 {
		return false
	}
	next := depth + 1
	switch node := expr.(type) {
	case *tree.NumVal:
		return node != nil && node.ValType != tree.P_any && node.ValType != tree.P_star
	case *tree.ParamExpr:
		return node != nil
	case *tree.StrVal:
		return node != nil
	case *tree.UnresolvedName:
		return node != nil && !node.Star && node.NumParts > 0 &&
			node.NumParts <= len(node.CStrParts) && node.ColName() != ""
	case *tree.ParenExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Expr, allowValueOps, next)
	case *tree.AndExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Left, allowValueOps, next) &&
			zeroLimitSourceExprSafe(node.Right, allowValueOps, next)
	case *tree.OrExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Left, allowValueOps, next) &&
			zeroLimitSourceExprSafe(node.Right, allowValueOps, next)
	case *tree.NotExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Expr, allowValueOps, next)
	case *tree.IsNullExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Expr, allowValueOps, next)
	case *tree.IsNotNullExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Expr, allowValueOps, next)
	case *tree.ComparisonExpr:
		return node != nil && node.SubOp == 0 && node.Escape == nil &&
			zeroLimitSourceExprSafe(node.Left, allowValueOps, next) &&
			zeroLimitSourceExprSafe(node.Right, allowValueOps, next)
	case *tree.IsTrueExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Expr, allowValueOps, next)
	case *tree.IsFalseExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Expr, allowValueOps, next)
	case *tree.IsNotTrueExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Expr, allowValueOps, next)
	case *tree.IsNotFalseExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Expr, allowValueOps, next)
	case *tree.IsUnknownExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Expr, allowValueOps, next)
	case *tree.IsNotUnknownExpr:
		return node != nil && zeroLimitSourceExprSafe(node.Expr, allowValueOps, next)
	case *tree.BinaryExpr:
		return allowValueOps && node != nil &&
			(node.Op == tree.PLUS || node.Op == tree.MINUS || node.Op == tree.MULTI ||
				node.Op == tree.DIV || node.Op == tree.INTEGER_DIV || node.Op == tree.MOD) &&
			zeroLimitSourceExprSafe(node.Left, true, next) &&
			zeroLimitSourceExprSafe(node.Right, true, next)
	case *tree.UnaryExpr:
		return allowValueOps && node != nil &&
			(node.Op == tree.UNARY_PLUS || node.Op == tree.UNARY_MINUS) &&
			zeroLimitSourceExprSafe(node.Expr, true, next)
	case *tree.CastExpr:
		if !allowValueOps || node == nil {
			return false
		}
		typ, typeOK := node.Type.(*tree.T)
		return typeOK && typ != nil &&
			zeroLimitSourceExprSafe(node.Expr, true, next)
	case *tree.FuncExpr:
		if !allowValueOps || node == nil || node.FuncName == nil ||
			node.Type != tree.FUNC_TYPE_DEFAULT || node.AggType != 0 ||
			node.WindowSpec != nil || len(node.OrderBy) != 0 {
			return false
		}
		name := strings.ToLower(node.FuncName.Origin())
		switch name {
		case "concat", "char", "coalesce", "ifnull":
		default:
			return false
		}
		if ref, ok := node.Func.FunctionReference.(*tree.UnresolvedName); !ok ||
			ref == nil || ref.NumParts != 1 || ref.Star ||
			!strings.EqualFold(ref.ColName(), name) {
			return false
		}
		for _, arg := range node.Exprs {
			if !zeroLimitSourceExprSafe(arg, true, next) {
				return false
			}
		}
		return len(node.Exprs) > 0
	default:
		return false
	}
}

// A LIMIT 0 at the semantic root makes the entire subquery empty. Do not
// cross aggregates, filters or other row-changing nodes when locating it.
func (builder *QueryBuilder) subqueryRootLimitIsZero(nodeID int32) bool {
	for {
		node := builder.qry.Nodes[nodeID]
		if node.RankOption != nil {
			return false
		}
		if node.Limit != nil {
			limit, literal := getLiteralUint64(node.Limit)
			return literal && limit == 0
		}
		if node.Offset != nil || len(node.Children) != 1 ||
			(node.NodeType != plan.Node_PROJECT && node.NodeType != plan.Node_SORT) {
			return false
		}
		nodeID = node.Children[0]
	}
}

// emptyCorrelatedScalarScan admits only a simple, already-bound relation.
// Replacing an entire subquery with a bare NULL would lose the reachable
// TABLE_SCAN used by authorization and prepared-schema validation.
func (builder *QueryBuilder) emptyCorrelatedScalarScan(root int32, subquery *plan.SubqueryRef, ctx *BindContext) (*plan.Node, bool) {
	if subquery.Typ != plan.SubqueryRef_SCALAR || subquery.Child != nil ||
		ctx == nil || !ctx.zeroScalarRootSourceSafe || len(ctx.results) != 1 || ctx.results[0] == nil ||
		len(ctx.projects) == 0 || ctx.projects[0] == nil || !hasCorrCol(ctx.projects[0]) {
		return nil, false
	}
	topRoot := root
	seen := make(map[int32]struct{})
	foundZero := false
	for {
		if root < 0 || int(root) >= len(builder.qry.Nodes) {
			return nil, false
		}
		if _, ok := seen[root]; ok {
			return nil, false
		}
		seen[root] = struct{}{}
		if int(root) >= len(builder.ctxByNode) || builder.ctxByNode[root] != ctx {
			return nil, false
		}
		node := builder.qry.Nodes[root]
		if node == nil {
			return nil, false
		}
		if node.NodeType == plan.Node_TABLE_SCAN {
			if !foundZero || len(node.Children) != 0 || len(node.BindingTags) != 1 ||
				node.TableDef == nil || node.TableDef.TableType != catalog.SystemOrdinaryRel ||
				node.TableDef.Partition != nil || node.TableDef.ViewSql != nil || node.TableDef.TblFunc != nil ||
				node.ObjRef == nil || node.ObjRef.Server != 0 || node.ObjRef.ServerName != "" ||
				node.ObjRef.SubscriptionName != "" || node.ObjRef.PubInfo != nil ||
				node.ObjRef.Snapshot != nil || node.ObjRef.NotLockMeta {
				return nil, false
			}
			// A fresh binding tag on the scan is safe only if no other field
			// can refer to its old tag or hide a dependency. Keep its complete
			// table and object metadata; reject unproved scan variants.
			rest := *node
			rest.NodeType, rest.NodeId = 0, 0
			rest.Stats, rest.AnalyzeInfo = nil, nil
			rest.Children, rest.BindingTags = nil, nil
			rest.TableDef, rest.ObjRef = nil, nil
			if !proto.Equal(&rest, &plan.Node{}) {
				return nil, false
			}
			return node, true
		}
		if node.NodeType != plan.Node_PROJECT && node.NodeType != plan.Node_FILTER && node.NodeType != plan.Node_SORT {
			return nil, false
		}
		if len(node.Children) != 1 {
			return nil, false
		}
		if node.Limit != nil {
			value, literal := getLiteralUint64(node.Limit)
			if foundZero || !literal || value != 0 {
				return nil, false
			}
			foundZero = true
		}
		if node.Offset != nil {
			if node.Limit == nil {
				return nil, false
			}
			if _, literal := getLiteralUint64(node.Offset); !literal {
				return nil, false
			}
		}
		for index, expr := range node.ProjectList {
			visibleProjection := node.NodeType == plan.Node_PROJECT && index == 0 &&
				len(node.BindingTags) > 0 && node.BindingTags[0] == ctx.projectTag
			if node.NodeId == topRoot || visibleProjection {
				if !emptyCorrelatedScalarResultSafe(expr) {
					return nil, false
				}
			} else if !emptyCorrelatedScalarExpressionSafe(expr) {
				return nil, false
			}
		}
		for _, expr := range node.FilterList {
			if !emptyCorrelatedScalarResultSafe(expr) {
				return nil, false
			}
		}
		for _, order := range node.OrderBy {
			if order == nil || !emptyCorrelatedScalarExpressionSafe(order.Expr) {
				return nil, false
			}
		}
		// Fail closed for node fields that are not part of this simple
		// projection/filter/sort relation, including source steps and views.
		rest := *node
		rest.NodeType, rest.NodeId = 0, 0
		rest.Stats, rest.AnalyzeInfo = nil, nil
		rest.Children, rest.BindingTags = nil, nil
		rest.ProjectList, rest.FilterList, rest.OrderBy = nil, nil, nil
		rest.Limit, rest.Offset = nil, nil
		if !proto.Equal(&rest, &plan.Node{}) {
			return nil, false
		}
		root = node.Children[0]
	}
}

// Unlike the pagination-movement proof, this proof must reject parameters
// that would disappear from a prepared plan and unsupported expression forms.
func emptyCorrelatedScalarResultSafe(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_T:
		return item.T != nil
	case *plan.Expr_Col:
		return item.Col != nil
	case *plan.Expr_Corr:
		return item.Corr != nil && item.Corr.Depth == 1
	case *plan.Expr_Lit:
		return item.Lit != nil && item.Lit.Src == nil
	case *plan.Expr_List:
		if item.List == nil {
			return false
		}
		for _, arg := range item.List.List {
			if !emptyCorrelatedScalarResultSafe(arg) {
				return false
			}
		}
		return true
	case *plan.Expr_F:
		if item.F == nil || item.F.Func == nil {
			return false
		}
		fid, _ := function.DecodeOverloadID(item.F.Func.Obj)
		overload, exists := function.GetFunctionByIdWithoutError(item.F.Func.Obj)
		if !exists || overload.IsAgg() || overload.IsWin() {
			return false
		}
		expectedName := ""
		switch fid {
		case function.CAST_INDEX_TO_VALUE:
			return directScalarProjectionCorr(expr) != nil
		case function.CAST:
			expectedName = "cast"
			if len(item.F.Args) != 2 || item.F.Args[1] == nil || item.F.Args[1].GetT() == nil {
				return false
			}
		case function.CONCAT:
			expectedName = "concat"
		case function.CHAR:
			expectedName = "char"
		case function.UNARY_PLUS:
			expectedName = "unary_plus"
			if len(item.F.Args) != 1 {
				return false
			}
		case function.UNARY_MINUS:
			expectedName = "unary_minus"
			if len(item.F.Args) != 1 {
				return false
			}
		case function.PLUS:
			expectedName = "+"
		case function.MINUS:
			expectedName = "-"
		case function.MULTI:
			expectedName = "*"
		case function.DIV:
			expectedName = "/"
		case function.INTEGER_DIV:
			expectedName = "div"
		case function.MOD:
			expectedName = "%"
		case function.COALESCE:
			expectedName = "coalesce"
		case function.IFNULL:
			expectedName = "ifnull"
			if len(item.F.Args) != 2 {
				return false
			}
		case function.CASE:
			// IFNULL is lowered by the binder to CASE WHEN ISNULL(x) THEN y ELSE x.
			expectedName = "case"
			if len(item.F.Args) != 3 {
				return false
			}
		case function.ISNULL:
			expectedName = "isnull"
			if len(item.F.Args) != 1 {
				return false
			}
		case function.ISNOTTRUE:
			expectedName = "isnottrue"
		case function.ISNOTFALSE:
			expectedName = "isnotfalse"
		case function.ISNOTNULL:
			expectedName = "isnotnull"
		default:
			// Reuse the boolean operator whitelist, but check its operands
			// under omission rules because the root LIMIT is zero.
			if !paginationBooleanOperator(item.F.Func.ObjName) {
				return false
			}
		}
		if len(item.F.Args) == 0 || (expectedName != "" && !strings.EqualFold(item.F.Func.ObjName, expectedName)) {
			return false
		}
		for _, arg := range item.F.Args {
			if !emptyCorrelatedScalarResultSafe(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func emptyCorrelatedScalarExpressionSafe(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_T:
		return item.T != nil
	case *plan.Expr_Col:
		return item.Col != nil
	case *plan.Expr_Corr:
		return item.Corr != nil && item.Corr.Depth == 1
	case *plan.Expr_Lit:
		return item.Lit != nil && item.Lit.Src == nil
	case *plan.Expr_List:
		if item.List == nil {
			return false
		}
		for _, arg := range item.List.List {
			if !emptyCorrelatedScalarExpressionSafe(arg) {
				return false
			}
		}
		return true
	case *plan.Expr_F:
		if item.F == nil || item.F.Func == nil || !paginationExpressionSafe(expr) {
			return false
		}
		for _, arg := range item.F.Args {
			if !emptyCorrelatedScalarExpressionSafe(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (builder *QueryBuilder) flattenEmptyCorrelatedScalar(nodeID int32, scan *plan.Node, subCtx, ctx *BindContext) (int32, *plan.Expr) {
	builder.zeroScalarRewriteGeneration++
	if subCtx != nil {
		subCtx.zeroScalarRewriteInPlan = true
	}
	if ctx != nil {
		ctx.zeroScalarRewriteInPlan = true
	}
	// Clone rather than mutate a scan that might also be referenced by another
	// plan. Admission above proved that no expression refers to its old tag.
	retainedScan := proto.Clone(scan).(*plan.Node)
	retainedScan.BindingTags = []int32{builder.genNewBindTag()}
	scanID := builder.appendNode(retainedScan, subCtx)

	value := makePlan2NullConstExprWithType()
	value.Typ = subCtx.results[0].Typ
	value.Typ.NotNullable = false
	tag := builder.genNewBindTag()
	projectID := builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{scanID},
		BindingTags: []int32{tag},
		ProjectList: []*plan.Expr{value},
		Limit:       makePlan2Uint64ConstExprWithType(0),
	}, subCtx)
	builder.zeroScalarScanIDs = append(builder.zeroScalarScanIDs, scanID)
	nodeID = builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		JoinType: plan.Node_SINGLE,
		Children: []int32{nodeID, projectID},
		SpillMem: builder.joinSpillMem,
	}, ctx)
	return nodeID, GetColExpr(value.Typ, tag, 0)
}

func (builder *QueryBuilder) emptySubqueryResult(nodeID int32, ctx *BindContext, subquery *plan.SubqueryRef) (int32, *plan.Expr, error) {
	switch subquery.Typ {
	case plan.SubqueryRef_SCALAR:
		result := makePlan2NullConstExprWithType()
		result.Typ = ctx.results[0].Typ
		result.Typ.NotNullable = false
		return nodeID, result, nil
	case plan.SubqueryRef_EXISTS:
		return nodeID, constFalse, nil
	case plan.SubqueryRef_NOT_EXISTS:
		return nodeID, constTrue, nil
	case plan.SubqueryRef_IN, plan.SubqueryRef_ANY, plan.SubqueryRef_NOT_IN, plan.SubqueryRef_ALL:
		if !paginationExpressionSafe(subquery.Child) {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "empty quantified subquery with an unsafe left operand")
		}
		if subquery.Typ == plan.SubqueryRef_IN || subquery.Typ == plan.SubqueryRef_ANY {
			return nodeID, constFalse, nil
		}
		return nodeID, constTrue, nil
	default:
		return 0, nil, moerr.NewNotSupportedf(builder.GetContext(), "%s subquery not supported", subquery.Typ.String())
	}
}

// COUNT's empty-input fallback applies only when the scalar aggregate row
// survives pagination. Otherwise a NULL right side can mean that LIMIT or
// OFFSET removed the row, which must remain a NULL scalar result.
func (builder *QueryBuilder) scalarPaginationProperties(nodeID int32) (mayDiscard, hasPagination bool) {
	for {
		node := builder.qry.Nodes[nodeID]
		if node.Limit != nil {
			hasPagination = true
			limit, ok := getLiteralUint64(node.Limit)
			if !ok || limit == 0 {
				return true, true
			}
		}
		if node.Offset != nil {
			hasPagination = true
			offset, ok := getLiteralUint64(node.Offset)
			if !ok || offset > 0 {
				return true, true
			}
		}
		if len(node.Children) != 1 || (node.NodeType != plan.Node_PROJECT && node.NodeType != plan.Node_SORT) {
			return false, hasPagination
		}
		nodeID = node.Children[0]
	}
}

// prepareCorrelatedPagination finds pagination crossed by predicate pull-up
// before modifying the plan. Pagination above a correlated projection or
// ordering is not safe to move using the predicate-only decorrelator. The
// returned boundary IDs authorize byte-key partitioning or retaining the
// original pagination only at that node; -1 means no such authorization.
func (builder *QueryBuilder) prepareCorrelatedPagination(
	outerID, subID int32, subCtx *BindContext, subqueryType plan.SubqueryRef_Type,
) (*postJoinPagination, int32, int32, error) {
	var hasPagination func(int32) bool
	hasPagination = func(id int32) bool {
		node := builder.qry.Nodes[id]
		if node.Limit != nil || node.Offset != nil || node.RankOption != nil {
			return true
		}
		for _, child := range node.Children {
			if hasPagination(child) {
				return true
			}
		}
		return false
	}
	if !hasPagination(subID) {
		return nil, -1, -1, nil
	}
	var boundaries []correlatedPaginationBoundary
	var visit func(int32, bool) ([]*plan.Expr, bool, bool, bool, bool)
	visit = func(id int32, root bool) ([]*plan.Expr, bool, bool, bool, bool) {
		node := builder.qry.Nodes[id]
		var preds []*plan.Expr
		otherRef, volatile, volatileExceptDistinctAgg, unsafe := false, false, false, false
		for _, child := range node.Children {
			childRoot := root && len(node.Children) == 1 && node.Limit == nil &&
				node.Offset == nil && (node.NodeType == plan.Node_PROJECT || node.NodeType == plan.Node_SORT)
			childPreds, childOther, childVolatile, childDistinctVolatile, childUnsafe := visit(child, childRoot)
			preds = append(preds, childPreds...)
			otherRef = otherRef || childOther
			volatile = volatile || childVolatile
			volatileExceptDistinctAgg = volatileExceptDistinctAgg || childDistinctVolatile
			unsafe = unsafe || childUnsafe
		}
		if len(preds) > 0 {
			switch node.NodeType {
			case plan.Node_FILTER, plan.Node_PROJECT, plan.Node_SORT:
			case plan.Node_AGG:
				// An aggregate may produce a row on empty input. EXISTS over a
				// nontrivial aggregate cannot be reduced to ordinary matches.
				if subqueryType == plan.SubqueryRef_EXISTS || subqueryType == plan.SubqueryRef_NOT_EXISTS {
					unsafe = true
				}
				// Pulling a predicate above aggregation evaluates group keys
				// for inner rows that the correlated filter would have skipped.
				for _, key := range node.GroupBy {
					if !paginationExpressionSafe(key) {
						unsafe = true
					}
				}
				for _, agg := range node.AggList {
					if !paginationAggregateSafe(agg) {
						unsafe = true
					}
				}
			default:
				unsafe = true
			}
		}
		for _, exprs := range [][]*plan.Expr{node.ProjectList, node.OnList, node.GroupBy, node.WinSpecList} {
			for _, expr := range exprs {
				otherRef = otherRef || paginationHasCorrCol(expr)
				if expr != nil {
					changes := exprMayChangeWhenRepeated(expr)
					volatile = volatile || changes
					volatileExceptDistinctAgg = volatileExceptDistinctAgg || changes
				}
			}
		}
		for _, agg := range node.AggList {
			otherRef = otherRef || paginationHasCorrCol(agg)
			if agg != nil {
				volatile = volatile || exprMayChangeWhenRepeated(agg)
				volatileExceptDistinctAgg = volatileExceptDistinctAgg || paginationAggregateMayChangeWhenRepeated(agg)
			}
		}
		for _, exprs := range [][]*plan.Expr{node.ProjectList, node.OnList} {
			for _, expr := range exprs {
				if !paginationExpressionSafe(expr) {
					unsafe = true
				}
			}
		}
		for _, order := range node.OrderBy {
			if order != nil {
				otherRef = otherRef || paginationHasCorrCol(order.Expr)
				if !paginationExpressionSafe(order.Expr) {
					unsafe = true
				}
				if order.Expr != nil {
					changes := exprMayChangeWhenRepeated(order.Expr)
					volatile = volatile || changes
					volatileExceptDistinctAgg = volatileExceptDistinctAgg || changes
				}
			}
		}
		for _, filter := range node.FilterList {
			if filter == nil {
				continue
			}
			if node.NodeType == plan.Node_FILTER && hasCorrCol(filter) {
				preds = append(preds, filter)
			} else {
				otherRef = otherRef || paginationHasCorrCol(filter)
			}
			changes := exprMayChangeWhenRepeated(filter)
			volatile = volatile || changes
			volatileExceptDistinctAgg = volatileExceptDistinctAgg || changes
			if !paginationExpressionSafe(filter) {
				unsafe = true
			}
		}
		if (node.Limit != nil || node.Offset != nil || node.RankOption != nil) && (len(preds) > 0 || otherRef) {
			boundaries = append(boundaries, correlatedPaginationBoundary{id: id, root: root, preds: preds})
		}
		return preds, otherRef, volatile, volatileExceptDistinctAgg, unsafe
	}
	_, allOtherRefs, allVolatile, allDistinctVolatile, allUnsafe := visit(subID, true)
	if len(boundaries) == 0 {
		return nil, -1, -1, nil
	}
	// If no correlated predicate crosses pagination, this decorrelator does
	// not move the boundary. Leave projection/order-only correlation to its
	// existing owner instead of changing otherwise independent plan binding.
	pulledAcross := false
	for _, boundary := range boundaries {
		pulledAcross = pulledAcross || len(boundary.preds) > 0
		if subqueryType == plan.SubqueryRef_SCALAR {
			for _, pred := range boundary.preds {
				if !allCorrColsAtDepthOne(pred) {
					return nil, -1, -1, moerr.NewNYIf(builder.GetContext(), "correlated columns in %s subquery deeper than 1 level will be supported in future version", subqueryType.String())
				}
			}
		}
	}
	if !pulledAcross {
		return nil, -1, -1, nil
	}
	if len(boundaries) != 1 || allOtherRefs {
		return nil, -1, -1, moerr.NewNYI(builder.GetContext(), "correlated pagination across nested boundaries or correlated expressions")
	}
	boundary := boundaries[0]
	node := builder.qry.Nodes[boundary.id]
	if node.RankOption != nil {
		return nil, -1, -1, moerr.NewNYI(builder.GetContext(), "correlated LIMIT with BY RANK")
	}
	outerOnly := len(boundary.preds) > 0
	nonEq := false
	for _, pred := range boundary.preds {
		outerOnly = outerOnly && !exprHasColRef(pred)
		nonEq = nonEq || containsCorrelatedNonEqComparison(pred)
	}
	if boundary.root && subqueryType == plan.SubqueryRef_SCALAR {
		// An outer-only predicate either admits the whole inner input or none.
		// Keep the existing pagination in place; a window and its INT64 bounds
		// would change both the plan and supported parameterized limits.
		if !allVolatile && outerOnly && len(subCtx.aggregates) == 0 &&
			(node.NodeType == plan.Node_PROJECT || node.NodeType == plan.Node_SORT) &&
			builder.simplePaginationInput(subID, boundary.id, true) {
			limit, literal := getLiteralUint64(node.Limit)
			limitSupported, limitStatic := paginationPreservableBound(node.Limit)
			offsetSupported, offsetStatic := paginationPreservableBound(node.Offset)
			if node.Limit != nil && limitSupported && offsetSupported && (!literal || limit > 0) &&
				(limitStatic && offsetStatic || builder.paginationDirectScanResult(subID, subCtx)) {
				return nil, -1, boundary.id, nil
			}
		}
		aggregateSafe := !allDistinctVolatile && builder.paginationRedundantAggregateLimit(subID, boundary.id, subCtx)
		if aggregateSafe {
			if outerOnly {
				return nil, -1, boundary.id, nil
			}
			if nonEq {
				// The comparison stays visible through pull-up, so the
				// existing non-equality aggregate owner will run.
				node.Limit, node.Offset = nil, nil
				return nil, -1, -1, nil
			}
		} else if nonEq && len(subCtx.aggregates) > 0 {
			if limit, literal := getLiteralUint64(node.Limit); literal && limit > 0 {
				// The non-equality owner aggregates a synthetic NULL row on
				// no match; do not fall through without proving it safe.
				return nil, -1, -1, moerr.NewNYI(builder.GetContext(), "non-equality scalar aggregate without safe NULL extension")
			}
		}
	}

	limit, literal := getLiteralUint64(node.Limit)
	if !literal {
		return nil, -1, -1, moerr.NewNYI(builder.GetContext(), "dynamic LIMIT in correlated subquery")
	}
	if limit == 0 {
		if !boundary.root {
			return nil, -1, -1, moerr.NewNYI(builder.GetContext(), "nested correlated LIMIT 0")
		}
		if node.Offset != nil {
			if _, ok := getLiteralUint64(node.Offset); !ok {
				return nil, -1, -1, moerr.NewNYI(builder.GetContext(), "correlated LIMIT 0 with a dynamic OFFSET")
			}
		}
		return nil, -1, -1, nil
	}
	if allVolatile || allUnsafe {
		return nil, -1, -1, moerr.NewNYI(builder.GetContext(), "correlated pagination with expressions or input that cannot be safely decorrelated")
	}
	offset := uint64(0)
	if node.Offset != nil {
		var ok bool
		offset, ok = getLiteralUint64(node.Offset)
		if !ok || offset > math.MaxInt64 {
			return nil, -1, -1, moerr.NewNYI(builder.GetContext(), "dynamic or oversized OFFSET in correlated subquery")
		}
	}
	keys, equality := correlatedPaginationPartitionKeys(boundary.preds)
	compatibleKeys := equality && len(keys) > 0
	for _, key := range keys {
		compatibleKeys = compatibleKeys && correlatedPaginationPartitionTypeSupported(types.T(key.Typ.Id))
	}
	// A plain scalar aggregate without GROUP BY has exactly one row before
	// pagination. A positive root LIMIT with zero OFFSET cannot remove it.
	// Drop that boundary only for the shape already handled by the existing
	// post-join aggregate projection reconstruction and predicates that
	// produce at most one aggregate group per outer row.
	if subqueryType == plan.SubqueryRef_SCALAR && boundary.id == subID && offset == 0 &&
		equality && (len(keys) == 0 || compatibleKeys) && len(subCtx.groups) == 0 && len(subCtx.aggregates) > 0 &&
		node.NodeType == plan.Node_PROJECT && len(node.Children) == 1 {
		agg := builder.qry.Nodes[node.Children[0]]
		if agg.NodeType == plan.Node_AGG && len(agg.GroupBy) == 0 &&
			agg.Limit == nil && agg.Offset == nil && agg.RankOption == nil {
			node.Limit = nil
			node.Offset = nil
			node.OrderBy = nil
			return nil, -1, -1, nil
		}
	}
	if boundary.root && offset == 0 && (subqueryType == plan.SubqueryRef_EXISTS || subqueryType == plan.SubqueryRef_NOT_EXISTS) {
		return nil, -1, -1, nil
	}
	if equality && (len(keys) == 0 || compatibleKeys) {
		return nil, -1, -1, nil
	}
	if !boundary.root || subqueryType != plan.SubqueryRef_SCALAR || limit != 1 {
		return nil, -1, -1, moerr.NewNYI(builder.GetContext(), "correlated pagination with non-equality predicates")
	}
	outerIdentity := builder.paginationOuterIdentity(outerID)
	simpleInput := builder.simplePaginationInput(subID, boundary.id, false)
	if outerIdentity == nil && simpleInput && equality && len(keys) > 0 {
		byteKey, supported := false, true
		for _, key := range keys {
			typ := types.T(key.Typ.Id)
			byteKey = byteKey || correlatedPaginationByteKeySupported(typ)
			supported = supported && (correlatedPaginationPartitionTypeSupported(typ) || correlatedPaginationByteKeySupported(typ))
		}
		if byteKey && supported {
			// Without an outer-row identity, rank the inner equality classes
			// instead. Retain the post-join path when identity is available:
			// ranking all inner keys can be slower for a selective outer input.
			return nil, boundary.id, -1, nil
		}
	}
	if outerIdentity == nil || !simpleInput {
		return nil, -1, -1, moerr.NewNYI(builder.GetContext(), "correlated pagination without a unique outer row or simple inner input")
	}
	var marker *plan.Expr
	if !builder.paginationDirectScanResult(subID, subCtx) {
		marker = builder.findRowIDColRef(subID)
		if marker == nil || types.T(marker.Typ.Id) != types.T_Rowid {
			return nil, -1, -1, moerr.NewNYI(builder.GetContext(), "correlated pagination without an inner row identity")
		}
	}
	return &postJoinPagination{boundary: boundary.id, outerID: outerIdentity, marker: marker, offset: offset}, -1, -1, nil
}

// Projection and ORDER BY can run on inner rows that no outer row matches.
// Accept only expressions known to be total and repeatable; function metadata
// alone does not describe either property for every built-in.
func paginationExpressionSafe(expr *plan.Expr) bool {
	return paginationExpressionSafeWithLiteralCasts(expr, false)
}

// Outer-domain filters contain binder-inserted casts of comparison constants.
// Admit only integer literals whose conversion is proven by the binder's own
// range check; inner pagination retains its existing conservative contract.
func paginationExpressionSafeWithLiteralCasts(expr *plan.Expr, allowLiteralCasts bool) bool {
	if expr == nil {
		return false
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col, *plan.Expr_Corr, *plan.Expr_P:
		return true
	case *plan.Expr_Lit:
		return item.Lit != nil && (item.Lit.Src == nil || paginationExpressionSafeWithLiteralCasts(item.Lit.Src, allowLiteralCasts))
	case *plan.Expr_List:
		if item.List == nil {
			return false
		}
		for _, arg := range item.List.List {
			if !paginationExpressionSafeWithLiteralCasts(arg, allowLiteralCasts) {
				return false
			}
		}
		return true
	case *plan.Expr_F:
		if item.F == nil || item.F.Func == nil {
			return false
		}
		switch item.F.Func.ObjName {
		case "in", "not_in":
			// Binding may leave a list of typed literals or fold it into a vector.
			if len(item.F.Args) != 2 || !paginationExpressionSafeWithLiteralCasts(item.F.Args[0], allowLiteralCasts) {
				return false
			}
			rhs := item.F.Args[1]
			if rhs.GetVec() != nil {
				return true
			}
			if rhs.GetList() == nil {
				return false
			}
			for _, value := range rhs.GetList().List {
				if value.GetLit() == nil && !(allowLiteralCasts && paginationIntegerLiteralCastSafe(value)) ||
					!paginationExpressionSafeWithLiteralCasts(value, allowLiteralCasts) {
					return false
				}
			}
			return true
		case moEnumCastIndexToValueFun:
			return directScalarProjectionCorr(expr) != nil
		case "cast":
			return (paginationCastConversionSafe(expr) || allowLiteralCasts && paginationIntegerLiteralCastSafe(expr)) && paginationExpressionSafeWithLiteralCasts(item.F.Args[0], allowLiteralCasts)
		default:
			if !paginationBooleanOperator(item.F.Func.ObjName) {
				return false
			}
			for _, arg := range item.F.Args {
				if !paginationExpressionSafeWithLiteralCasts(arg, allowLiteralCasts) {
					return false
				}
			}
			return true
		}
	}
	return false
}

func paginationBooleanOperator(name string) bool {
	switch name {
	case "coalesce", "ifnull", "case", "isnull", "isnotnull", "istrue", "isnottrue", "isfalse", "isnotfalse", "not",
		"and", "or", "=", "<=>", "<>", "!=", "<", "<=", ">", ">=":
		return true
	default:
		return false
	}
}

func paginationIntegerLiteralCastSafe(expr *plan.Expr) bool {
	f := expr.GetF()
	if f == nil || f.Func == nil || len(f.Args) != 2 || f.Args[0] == nil || f.Args[1] == nil ||
		f.Args[1].GetT() == nil || f.Args[0].GetLit() == nil {
		return false
	}
	fid, _ := function.DecodeOverloadID(f.Func.Obj)
	source, target := makeTypeByPlan2Expr(f.Args[0]), makeTypeByPlan2Expr(expr)
	if fid != function.CAST || !target.Oid.IsInteger() || !target.Eq(makeTypeByPlan2Expr(f.Args[1])) {
		return false
	}
	if f.Args[0].GetLit().Isnull {
		// Integer casts propagate NULL without converting a value.
		return source.Oid == types.T_any || source.Oid.IsInteger()
	}
	return source.Oid.IsInteger() && checkNoNeedCast(source, target, f.Args[0])
}

// Prove the conversion itself is total; callers separately prove the input.
func paginationCastConversionSafe(expr *plan.Expr) bool {
	f := expr.GetF()
	if f == nil || f.Func == nil || f.Func.ObjName != "cast" || len(f.Args) != 2 ||
		f.Args[0] == nil || f.Args[1] == nil || f.Args[1].GetT() == nil {
		return false
	}
	sourceWidth, sourceSigned, sourceOK := integerTypeWidth(types.T(f.Args[0].Typ.Id))
	targetWidth, targetSigned, targetOK := integerTypeWidth(types.T(expr.Typ.Id))
	// A decimal128 literal conversion with at least 20 integer digits can
	// represent every signed or unsigned integer input exactly.
	if sourceOK && f.Args[0].GetLit() != nil && types.T(expr.Typ.Id) == types.T_decimal128 &&
		expr.Typ.Scale >= 0 && expr.Typ.Width-expr.Typ.Scale >= 20 {
		return true
	}
	return sourceOK && targetOK && sourceSigned == targetSigned && sourceWidth <= targetWidth
}

// Evaluating an aggregate for an unrelated inner key must not create an
// error that the correlated subquery would not have seen. SUM and AVG, for
// example, can overflow and therefore are not admitted by this proof.
func paginationAggregateSafe(expr *plan.Expr) bool {
	return aggregateHasSafeInputs(expr, paginationExpressionSafe)
}

func aggregateHasSafeInputs(expr *plan.Expr, safe func(*plan.Expr) bool) bool {
	if expr == nil || expr.GetF() == nil || expr.GetF().Func == nil {
		return false
	}
	fn := expr.GetF()
	switch fn.Func.ObjName {
	case "count", "starcount", "min", "max":
		for _, arg := range fn.Args {
			if !safe(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// Direct-outer projection normalization can discard sorting or pagination.
// Only discard it when expressions beneath it are safe to move or omit.
func (builder *QueryBuilder) paginationSubtreeExpressionsSafe(nodeID int32, allowAggregate bool) bool {
	return builder.paginationSubtreeExpressionsSafeExceptProjection(nodeID, allowAggregate, -1)
}

func (builder *QueryBuilder) paginationSubtreeExpressionsSafeExceptProjection(nodeID int32, allowAggregate bool, skipProjection int32) bool {
	node := builder.qry.Nodes[nodeID]
	if node.NodeType == plan.Node_AGG && !allowAggregate {
		return false
	}
	for i, expr := range node.ProjectList {
		if nodeID == skipProjection && i == 0 {
			continue
		}
		if !paginationExpressionSafe(expr) {
			return false
		}
	}
	for _, exprs := range [][]*plan.Expr{node.FilterList, node.OnList, node.GroupBy} {
		for _, expr := range exprs {
			if !paginationExpressionSafe(expr) {
				return false
			}
		}
	}
	for _, order := range node.OrderBy {
		if order == nil || !paginationExpressionSafe(order.Expr) {
			return false
		}
	}
	for _, child := range node.Children {
		if !builder.paginationSubtreeExpressionsSafeExceptProjection(child, allowAggregate, skipProjection) {
			return false
		}
	}
	return len(node.WinSpecList) == 0
}

// A primary key or source row ID is unique here only if no operator can
// duplicate it or hide it. Derived tables and joins need per-occurrence IDs.
func (builder *QueryBuilder) paginationOuterIdentity(nodeID int32) *plan.Expr {
	for {
		node := builder.qry.Nodes[nodeID]
		switch node.NodeType {
		case plan.Node_TABLE_SCAN:
			if node.TableDef == nil || len(node.BindingTags) != 1 {
				return nil
			}
			// A narrow integer primary key avoids carrying the physical Row_ID
			// through every joined candidate. Other keys use the physical ID.
			if pk := node.TableDef.Pkey; pk != nil && len(pk.Names) == 1 &&
				pk.Names[0] == pk.PkeyColName && !catalog.IsFakePkName(pk.PkeyColName) {
				if pos, ok := node.TableDef.Name2ColIndex[pk.PkeyColName]; ok && pos >= 0 && int(pos) < len(node.TableDef.Cols) {
					col := node.TableDef.Cols[pos]
					if col.Typ.NotNullable && correlatedPaginationPartitionTypeSupported(types.T(col.Typ.Id)) {
						return GetColExpr(col.Typ, node.BindingTags[0], pos)
					}
				}
			}
			pos, ok := node.TableDef.Name2ColIndex[catalog.Row_ID]
			if !ok || pos < 0 || int(pos) >= len(node.TableDef.Cols) || types.T(node.TableDef.Cols[pos].Typ.Id) != types.T_Rowid {
				return nil
			}
			typ := node.TableDef.Cols[pos].Typ
			typ.NotNullable = true
			return GetColExpr(typ, node.BindingTags[0], pos)
		case plan.Node_FILTER, plan.Node_SORT:
			if len(node.Children) != 1 || len(node.ProjectList) != 0 {
				return nil
			}
			nodeID = node.Children[0]
		default:
			return nil
		}
	}
}

// A direct scan column is already NULL-extended by the LEFT JOIN. Expressions
// and constants need an independent marker because optimizer projection
// rewrites can otherwise evaluate them on a synthetic unmatched row.
func (builder *QueryBuilder) paginationDirectScanResult(nodeID int32, ctx *BindContext) bool {
	if len(ctx.projects) == 0 {
		return false
	}
	col := ctx.projects[0].GetCol()
	if col == nil {
		return false
	}
	for {
		node := builder.qry.Nodes[nodeID]
		if node.NodeType == plan.Node_TABLE_SCAN {
			return node.TableDef != nil && len(node.BindingTags) == 1 && col.RelPos == node.BindingTags[0] &&
				col.ColPos >= 0 && int(col.ColPos) < len(node.TableDef.Cols)
		}
		if len(node.Children) != 1 {
			return false
		}
		nodeID = node.Children[0]
	}
}

// Only literals and the parameter conversion produced by LimitBinder are
// statement-constant bounds that can be retained without a window rewrite.
func paginationPreservableBound(expr *plan.Expr) (supported, literal bool) {
	if expr == nil {
		return true, true
	}
	if _, ok := getLiteralUint64(expr); ok {
		return true, true
	}
	if expr.GetP() != nil {
		return types.T(expr.Typ.Id) == types.T_uint64, false
	}
	f := expr.GetF()
	if f == nil || f.Func == nil || len(f.Args) != 2 || f.Args[0] == nil || f.Args[1] == nil {
		return false, false
	}
	fid, _ := function.DecodeOverloadID(f.Func.Obj)
	return fid == function.CAST && types.T(expr.Typ.Id) == types.T_uint64 &&
		f.Args[0].GetP() != nil && f.Args[1].GetT() != nil && types.T(f.Args[1].Typ.Id) == types.T_uint64, false
}

// paginationPreservableExpr accepts only supported expression shapes whose
// function calls do not vary across evaluations.
func paginationPreservableExpr(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		return item.Col != nil
	case *plan.Expr_Corr:
		return item.Corr != nil
	case *plan.Expr_Lit:
		return item.Lit != nil
	case *plan.Expr_P:
		return item.P != nil
	case *plan.Expr_T:
		return item.T != nil
	case *plan.Expr_F:
		if item.F == nil || item.F.Func == nil {
			return false
		}
		overloadID := item.F.Func.Obj & function.DistinctMask
		overload, ok := function.GetFunctionByIdWithoutError(overloadID)
		if !ok || overload.CannotFold() {
			return false
		}
		for _, arg := range item.F.Args {
			if !paginationPreservableExpr(arg) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		if item.List == nil {
			return false
		}
		for _, arg := range item.List.List {
			if !paginationPreservableExpr(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// DISTINCT is encoded in the aggregate overload ID, but is not a volatile
// function. Only the single-aggregate preservation proof uses this result;
// ordinary pagination rewrites retain the conservative volatility check.
func paginationAggregateMayChangeWhenRepeated(expr *plan.Expr) bool {
	if f := expr.GetF(); f != nil && f.Func != nil && f.Func.Obj < 0 {
		normalized := DeepCopyExpr(expr)
		normalized.GetF().Func.Obj &= function.DistinctMask
		return exprMayChangeWhenRepeated(normalized)
	}
	return exprMayChangeWhenRepeated(expr)
}

// Prove that pagination cannot remove the single implicit aggregate row and
// that the existing aggregate owner can handle a synthetic unmatched row.
func (builder *QueryBuilder) paginationRedundantAggregateLimit(subID, boundaryID int32, ctx *BindContext) bool {
	if subID != boundaryID || len(ctx.groups) != 0 || len(ctx.aggregates) != 1 || len(ctx.results) != 1 {
		return false
	}
	project := builder.qry.Nodes[subID]
	limit, literal := getLiteralUint64(project.Limit)
	if project.NodeType != plan.Node_PROJECT || !literal || limit == 0 || len(project.Children) != 1 ||
		len(project.ProjectList) != 1 || len(project.FilterList) != 0 || len(project.OrderBy) != 0 {
		return false
	}
	if project.Offset != nil {
		offset, ok := getLiteralUint64(project.Offset)
		if !ok || offset != 0 {
			return false
		}
	}
	agg := builder.qry.Nodes[project.Children[0]]
	if agg.NodeType != plan.Node_AGG || len(agg.Children) != 1 || len(agg.BindingTags) < 2 ||
		len(agg.GroupBy) != 0 || len(agg.AggList) != 1 || len(agg.FilterList) != 0 ||
		agg.Limit != nil || agg.Offset != nil || agg.RankOption != nil {
		return false
	}
	col := project.ProjectList[0].GetCol()
	if col == nil || col.RelPos != agg.BindingTags[1] || col.ColPos != 0 {
		return false
	}
	f := agg.AggList[0].GetF()
	if f == nil || f.Func == nil || len(f.Args) == 0 || !paginationPreservableExpr(agg.AggList[0]) {
		return false
	}
	fid, _ := function.DecodeOverloadID(f.Func.Obj & function.DistinctMask)
	if f.Func.Obj < 0 && fid != function.COUNT && fid != function.SUM && fid != function.AVG {
		return false
	}
	if len(f.Args) != 1 && (fid != function.COUNT || f.Func.Obj >= 0) {
		return false
	}
	inputID := agg.Children[0]
	input := builder.qry.Nodes[inputID]
	if input.Limit != nil || input.Offset != nil || input.RankOption != nil ||
		!builder.simplePaginationInput(inputID, inputID, true) {
		return false
	}
	for input.NodeType == plan.Node_FILTER && len(input.Children) == 1 {
		input = builder.qry.Nodes[input.Children[0]]
	}
	if input.NodeType != plan.Node_TABLE_SCAN || len(input.BindingTags) != 1 || input.TableDef == nil {
		return false
	}
	if fid == function.STARCOUNT {
		// The non-equality aggregate owner counts a real scan Row_ID instead
		// of counting the synthetic NULL row produced by a LEFT JOIN.
		lit := f.Args[0].GetLit()
		marker := builder.findRowIDColRef(inputID)
		return f.Func.ObjName == "starcount" && lit != nil && !lit.Isnull &&
			marker != nil && types.T(marker.Typ.Id) == types.T_Rowid
	}
	if fid != function.MIN && fid != function.MAX && fid != function.SUM &&
		fid != function.COUNT && fid != function.AVG {
		return false
	}
	hasNull := false
	for _, arg := range f.Args {
		safe, alwaysNull := paginationAggregateArgOnNull(arg, input.BindingTags[0], len(input.TableDef.Cols))
		if !safe {
			return false
		}
		hasNull = hasNull || alwaysNull
	}
	return hasNull
}

// Aggregate arguments are evaluated even for a synthetic unmatched join row.
// Prove both that evaluation is safe on that row and whether it yields NULL.
// The generic function STRICT flag is insufficient for SQL AND/OR/COALESCE.
func paginationAggregateArgOnNull(expr *plan.Expr, scanTag int32, scanCols int) (safe, alwaysNull bool) {
	if expr == nil {
		return false, false
	}
	if col := expr.GetCol(); col != nil {
		valid := col.RelPos == scanTag && col.ColPos >= 0 && int(col.ColPos) < scanCols
		return valid, valid
	}
	if lit := expr.GetLit(); lit != nil {
		return true, lit.Isnull
	}
	if expr.GetP() != nil {
		return true, false
	}
	f := expr.GetF()
	if f == nil || f.Func == nil || f.Func.Obj < 0 {
		return false, false
	}
	fid, overload := function.DecodeOverloadID(f.Func.Obj)
	args := f.Args
	switch fid {
	case function.COALESCE:
		if len(args) == 0 {
			return false, false
		}
		allNull := true
		for _, arg := range args {
			safe, alwaysNull := paginationAggregateArgOnNull(arg, scanTag, scanCols)
			if !safe {
				return false, false
			}
			allNull = allNull && alwaysNull
		}
		return true, allNull
	case function.ISNULL:
		if len(args) != 1 {
			return false, false
		}
		safe, _ := paginationAggregateArgOnNull(args[0], scanTag, scanCols)
		return safe, false
	case function.CASE:
		if len(args) < 3 || len(args)%2 == 0 {
			return false, false
		}
		allNull := true
		for i, arg := range args {
			safe, alwaysNull := paginationAggregateArgOnNull(arg, scanTag, scanCols)
			if !safe {
				return false, false
			}
			if i%2 == 1 || i == len(args)-1 {
				allNull = allNull && alwaysNull
			}
		}
		return true, allNull
	case function.ABS:
		if overload < 0 || overload > 5 || len(args) != 1 || args[0] == nil ||
			!paginationNumericType(types.T(expr.Typ.Id)) || !paginationNumericType(types.T(args[0].Typ.Id)) {
			return false, false
		}
	case function.CAST:
		if len(args) != 2 || args[1] == nil || args[1].GetT() == nil {
			return false, false
		}
		safe, alwaysNull := paginationAggregateArgOnNull(args[0], scanTag, scanCols)
		if !safe || alwaysNull {
			return safe, alwaysNull
		}
		return paginationCastConversionSafe(expr), false
	case function.PLUS, function.MINUS, function.MULTI, function.DIV, function.INTEGER_DIV, function.MOD:
		if overload != 0 || len(args) != 2 || !paginationNumericType(types.T(expr.Typ.Id)) ||
			args[0] == nil || !paginationNumericType(types.T(args[0].Typ.Id)) ||
			args[1] == nil || !paginationNumericType(types.T(args[1].Typ.Id)) {
			return false, false
		}
	default:
		return false, false
	}
	hasNull := false
	for _, arg := range args {
		safe, alwaysNull := paginationAggregateArgOnNull(arg, scanTag, scanCols)
		if !safe {
			return false, false
		}
		hasNull = hasNull || alwaysNull
	}
	// A call with no guaranteed NULL argument could still fail when evaluated.
	return hasNull, hasNull
}

func paginationNumericType(typ types.T) bool {
	return typ.IsInteger() || typ.IsFloat() || typ.IsDecimal()
}

// The post-join rewrite moves a root pagination boundary across only simple,
// deterministic projection/filter nodes. It never moves it across an inner
// aggregate, join, DISTINCT, nested LIMIT or other cardinality boundary.
func (builder *QueryBuilder) simplePaginationInput(nodeID, boundaryID int32, preserve bool) bool {
	crossed := false
	for {
		node := builder.qry.Nodes[nodeID]
		if nodeID == boundaryID {
			crossed = true
		} else if node.Limit != nil || node.Offset != nil || node.RankOption != nil {
			return false
		}
		if !crossed && node.NodeType != plan.Node_PROJECT && node.NodeType != plan.Node_SORT {
			return false
		}
		for _, exprs := range [][]*plan.Expr{node.ProjectList, node.FilterList} {
			for _, expr := range exprs {
				if expr == nil || exprMayChangeWhenRepeated(expr) || preserve && !paginationPreservableExpr(expr) {
					return false
				}
			}
		}
		for _, order := range node.OrderBy {
			if order == nil || order.Expr == nil || exprMayChangeWhenRepeated(order.Expr) || preserve && !paginationPreservableExpr(order.Expr) {
				return false
			}
		}
		switch node.NodeType {
		case plan.Node_TABLE_SCAN:
			return crossed && len(node.Children) == 0
		case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT:
			if len(node.Children) != 1 {
				return false
			}
			nodeID = node.Children[0]
		default:
			return false
		}
	}
}

// Expose a right-side column through the existing projections. A grouped
// scalar needs a COUNT output, which is non-NULL for every existing group.
// For LIMIT 0, any right-side column suffices because no row can reach the join.
func (builder *QueryBuilder) scalarSubqueryMarker(nodeID int32, ctx *BindContext, grouped bool) *plan.Expr {
	node := builder.qry.Nodes[nodeID]
	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		if grouped {
			return nil
		}
		return builder.findRowIDColRef(nodeID)
	case plan.Node_AGG:
		if len(node.BindingTags) < 2 || len(node.AggList) == 0 {
			return nil
		}
		if grouped {
			if node.BindingTags[1] != ctx.aggregateTag {
				return nil
			}
			for i, agg := range node.AggList {
				fn := agg.GetF()
				if fn != nil && fn.Func != nil && (fn.Func.ObjName == "count" || fn.Func.ObjName == "starcount") {
					return GetColExpr(agg.Typ, node.BindingTags[1], int32(i))
				}
			}
			return nil
		}
		return GetColExpr(node.AggList[0].Typ, node.BindingTags[1], 0)
	case plan.Node_PROJECT, plan.Node_FILTER, plan.Node_SORT, plan.Node_PARTITION, plan.Node_WINDOW:
		if len(node.Children) != 1 {
			return nil
		}
		marker := builder.scalarSubqueryMarker(node.Children[0], ctx, grouped)
		if marker == nil {
			return nil
		}
		if node.NodeType == plan.Node_PROJECT {
			if len(node.BindingTags) != 1 {
				return nil
			}
			marker = builder.pullupThroughProj(ctx, node, node.BindingTags[0], marker)
		}
		return marker
	default:
		return nil
	}
}

func (builder *QueryBuilder) nullExtendScalarValue(marker, value *plan.Expr) (*plan.Expr, error) {
	marker = DeepCopyExpr(marker)
	marker.Typ.NotNullable = false
	isNull, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "isnull", []*plan.Expr{marker})
	if err != nil {
		return nil, err
	}
	result, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "case", []*plan.Expr{
		isNull, makePlan2NullConstExprWithType(), value,
	})
	if err != nil {
		return nil, err
	}
	if !makeTypeByPlan2Expr(result).Eq(makeTypeByPlan2Expr(value)) {
		return nil, moerr.NewNYI(builder.GetContext(), "correlated pagination result type")
	}
	result.Typ = value.Typ
	result.Typ.NotNullable = false
	return result, nil
}

// Apply all correlated predicates before ranking the matching rows for each
// outer row. The right-side marker distinguishes a real NULL value from the
// NULL-extended row produced by a LEFT JOIN.
func (builder *QueryBuilder) flattenPostJoinPagination(
	outerID, subID int32, subCtx *BindContext, preds []*plan.Expr, ctx *BindContext, pagination *postJoinPagination, lifted *plan.Expr,
) (int32, *plan.Expr, error) {
	filters, joins := decreaseDepthAndDispatch(preds)
	if !pagination.crossed || len(filters) != 0 || len(subCtx.results) != 1 {
		return 0, nil, moerr.NewNYI(builder.GetContext(), "deep or incomplete correlated pagination")
	}
	value := GetColExpr(subCtx.results[0].Typ, subCtx.topTag(), 0)
	if lifted != nil {
		if pagination.marker == nil || pagination.offset != 0 {
			return 0, nil, moerr.NewNYI(builder.GetContext(), "lifted correlated pagination without a safe match marker")
		}
		value = lifted
	}
	value.Typ.NotNullable = false
	if pagination.marker != nil {
		var err error
		value, err = builder.nullExtendScalarValue(pagination.marker, value)
		if err != nil {
			return 0, nil, err
		}
	}
	value.Typ.NotNullable = false
	joined := builder.appendNode(&plan.Node{
		NodeType: plan.Node_JOIN,
		Children: []int32{outerID, subID},
		JoinType: plan.Node_LEFT,
		OnList:   joins,
		SpillMem: builder.joinSpillMem,
	}, ctx)
	partition := []*plan.Expr{pagination.outerID}
	ranked, rank, err := builder.appendPaginationWindow(joined, ctx, partition, pagination.orderBy, "row_number", nil)
	if err != nil {
		return 0, nil, err
	}
	if pagination.offset > 0 {
		// The second window orders by the first one's unique row number. Two
		// independent sorts on tied user keys need not choose the same order.
		byRank := []*plan.OrderBySpec{{Expr: DeepCopyExpr(rank), Flag: plan.OrderBySpec_INTERNAL}}
		ranked, value, err = builder.appendPaginationWindow(ranked, ctx, partition, byRank, "lead", []*plan.Expr{
			value, makePlan2Int64ConstExprWithType(int64(pagination.offset)),
		})
		if err != nil {
			return 0, nil, err
		}
	}
	first, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "=", []*plan.Expr{rank, makePlan2Int64ConstExprWithType(1)})
	if err != nil {
		return 0, nil, err
	}
	ranked = builder.appendNode(&plan.Node{
		NodeType:   plan.Node_FILTER,
		Children:   []int32{ranked},
		FilterList: []*plan.Expr{first},
	}, ctx)
	return ranked, value, nil
}

// Sorting the returned integer itself to select its extremum needs no window.
// Normalize only the proven simple shape, after pagination preflight, and let
// the existing scalar aggregate owners handle correlation and empty input.
func (builder *QueryBuilder) rewriteScalarPaginationExtremum(
	outerID, subID int32, outerCtx, subCtx *BindContext, postJoin bool,
) (bool, error) {
	if len(subCtx.aggregates) != 0 || len(subCtx.groups) != 0 || len(subCtx.results) != 1 {
		return false, nil
	}
	result := builder.qry.Nodes[subID]
	if result.NodeType != plan.Node_PROJECT || len(result.Children) != 1 || len(result.BindingTags) != 1 ||
		len(result.ProjectList) != 1 || result.Limit != nil || result.Offset != nil || result.RankOption != nil ||
		len(result.FilterList) != 0 || len(result.OrderBy) != 0 {
		return false, nil
	}
	sort := builder.qry.Nodes[result.Children[0]]
	limit, literal := getLiteralUint64(sort.Limit)
	if sort.NodeType != plan.Node_SORT || len(sort.Children) != 1 || !literal || limit != 1 ||
		sort.RankOption != nil || len(sort.OrderBy) != 1 || sort.OrderBy[0] == nil ||
		len(sort.FilterList) != 0 || len(sort.ProjectList) != 0 {
		return false, nil
	}
	if sort.Offset != nil {
		if offset, ok := getLiteralUint64(sort.Offset); !ok || offset != 0 {
			return false, nil
		}
	}
	project := builder.qry.Nodes[sort.Children[0]]
	if project.NodeType != plan.Node_PROJECT || len(project.Children) != 1 || len(project.BindingTags) != 1 ||
		len(project.ProjectList) != 1 || project.Limit != nil || project.Offset != nil || project.RankOption != nil ||
		len(project.FilterList) != 0 || len(project.OrderBy) != 0 {
		return false, nil
	}
	value := project.ProjectList[0]
	col, output, order := value.GetCol(), result.ProjectList[0].GetCol(), sort.OrderBy[0].Expr.GetCol()
	if col == nil || output == nil || order == nil || output.RelPos != project.BindingTags[0] ||
		order.RelPos != output.RelPos || output.ColPos != 0 || order.ColPos != 0 ||
		!correlatedPaginationPartitionTypeSupported(types.T(value.Typ.Id)) {
		return false, nil
	}
	var preds []*plan.Expr
	scanID := project.Children[0]
	for builder.qry.Nodes[scanID].NodeType == plan.Node_FILTER {
		filter := builder.qry.Nodes[scanID]
		if len(filter.Children) != 1 || filter.Limit != nil || filter.Offset != nil || filter.RankOption != nil {
			return false, nil
		}
		for _, pred := range filter.FilterList {
			if hasCorrCol(pred) {
				preds = append(preds, pred)
			}
		}
		scanID = filter.Children[0]
	}
	scan := builder.qry.Nodes[scanID]
	if scan.NodeType != plan.Node_TABLE_SCAN || len(scan.Children) != 0 || len(scan.BindingTags) != 1 ||
		scan.TableDef == nil || col.RelPos != scan.BindingTags[0] || col.ColPos < 0 ||
		int(col.ColPos) >= len(scan.TableDef.Cols) || len(preds) == 0 {
		return false, nil
	}
	if !makeTypeByPlan2Type(scan.TableDef.Cols[col.ColPos].Typ).Eq(makeTypeByPlan2Expr(value)) {
		return false, nil
	}
	if postJoin {
		nonEq := false
		for _, pred := range preds {
			nonEq = nonEq || containsCorrelatedNonEqComparison(pred)
		}
		if !nonEq {
			return false, nil
		}
	} else {
		keys, equality := correlatedPaginationPartitionKeys(preds)
		if !equality || len(keys) == 0 {
			return false, nil
		}
		for _, key := range keys {
			if !correlatedPaginationPartitionTypeSupported(types.T(key.Typ.Id)) {
				return false, nil
			}
		}
	}
	flag := sort.OrderBy[0].Flag
	if flag & ^(plan.OrderBySpec_ASC|plan.OrderBySpec_DESC|plan.OrderBySpec_NULLS_FIRST|plan.OrderBySpec_NULLS_LAST) != 0 ||
		flag&plan.OrderBySpec_ASC != 0 && flag&plan.OrderBySpec_DESC != 0 ||
		flag&plan.OrderBySpec_NULLS_FIRST != 0 && flag&plan.OrderBySpec_NULLS_LAST != 0 {
		return false, nil
	}
	desc := flag&plan.OrderBySpec_DESC != 0
	nullsLast := flag&plan.OrderBySpec_NULLS_FIRST == 0 && (desc || flag&plan.OrderBySpec_NULLS_LAST != 0)
	if !nullsLast && !scan.TableDef.Cols[col.ColPos].Typ.NotNullable {
		return false, nil
	}
	if !builder.paginationExtremumOuterSafe(outerID, outerCtx, postJoin) {
		return false, nil
	}
	name := "min"
	if desc {
		name = "max"
	}
	agg, err := BindFuncExprImplByPlanExpr(builder.GetContext(), name, []*plan.Expr{DeepCopyExpr(value)})
	if err != nil {
		return false, err
	}
	if !makeTypeByPlan2Expr(agg).Eq(makeTypeByPlan2Expr(value)) {
		return false, nil
	}
	agg.Typ.NotNullable = false
	ref := GetColExpr(agg.Typ, subCtx.aggregateTag, 0)
	aggID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_AGG, Children: []int32{project.Children[0]},
		AggList: []*plan.Expr{agg}, BindingTags: []int32{subCtx.groupTag, subCtx.aggregateTag},
		SpillMem: builder.aggSpillMem,
	}, subCtx)
	result.Children = []int32{aggID}
	result.ProjectList = []*plan.Expr{ref}
	subCtx.aggregates = []*plan.Expr{agg}
	subCtx.projects = []*plan.Expr{ref}
	subCtx.results = []*plan.Expr{DeepCopyExpr(ref)}
	subCtx.hasSingleRow = true
	return true, nil
}

// The non-equality aggregate owner groups every original outer binding column.
// Restrict it to one unchanged scan with a physical occurrence ID and cheap
// integer columns. Also prove outer filters total before the equality owner can
// copy a point-lookup domain into the inner aggregate input.
func (builder *QueryBuilder) paginationExtremumOuterSafe(nodeID int32, ctx *BindContext, postJoin bool) bool {
	if len(ctx.bindings) != 1 {
		return false
	}
	for _, filter := range ctx.whereFilters {
		if !paginationExpressionSafeWithLiteralCasts(filter, true) {
			return false
		}
	}
	for {
		node := builder.qry.Nodes[nodeID]
		for _, filter := range node.FilterList {
			if !paginationExpressionSafeWithLiteralCasts(filter, true) {
				return false
			}
		}
		if node.NodeType != plan.Node_FILTER {
			break
		}
		if len(node.Children) != 1 || node.Limit != nil || node.Offset != nil || node.RankOption != nil {
			return false
		}
		nodeID = node.Children[0]
	}
	scan, binding := builder.qry.Nodes[nodeID], ctx.bindings[0]
	if scan.NodeType != plan.Node_TABLE_SCAN || len(scan.BindingTags) != 1 ||
		scan.BindingTags[0] != binding.tag || nodeID != binding.nodeId {
		return false
	}
	if !postJoin {
		return true
	}
	if scan.TableDef == nil {
		return false
	}
	pos, ok := scan.TableDef.Name2ColIndex[catalog.Row_ID]
	if !ok || pos < 0 || int(pos) >= len(binding.cols) || binding.cols[pos] != catalog.Row_ID ||
		types.T(binding.types[pos].Id) != types.T_Rowid {
		return false
	}
	for _, typ := range binding.types {
		if !correlatedPaginationPartitionTypeSupported(types.T(typ.Id)) && types.T(typ.Id) != types.T_Rowid {
			return false
		}
	}
	return true
}

func (builder *QueryBuilder) appendPaginationWindow(
	input int32, ctx *BindContext, partition []*plan.Expr, order []*plan.OrderBySpec, name string, args []*plan.Expr,
) (int32, *plan.Expr, error) {
	tag := builder.genNewBindTag()
	partitionOrder := make([]*plan.OrderBySpec, len(partition))
	for i, key := range partition {
		partitionOrder[i] = &plan.OrderBySpec{Expr: DeepCopyExpr(key), Flag: plan.OrderBySpec_INTERNAL}
	}
	input = builder.appendNode(&plan.Node{
		NodeType: plan.Node_PARTITION, Children: []int32{input},
		OrderBy: partitionOrder, BindingTags: []int32{tag},
	}, ctx)
	fn, err := BindFuncExprImplByPlanExpr(builder.GetContext(), name, args)
	if err != nil {
		return 0, nil, err
	}
	window := &plan.Expr{Typ: fn.Typ, Expr: &plan.Expr_W{W: &plan.WindowSpec{
		WindowFunc: fn, Name: name, PartitionBy: DeepCopyExprList(partition), OrderBy: DeepCopyOrderBySpecList(order),
		Frame: &plan.FrameClause{
			Type:  plan.FrameClause_ROWS,
			Start: &plan.FrameBound{Type: plan.FrameBound_PRECEDING, UnBounded: true},
			End:   &plan.FrameBound{Type: plan.FrameBound_FOLLOWING, UnBounded: true},
		},
	}}}
	input = builder.appendNode(&plan.Node{
		NodeType: plan.Node_WINDOW, Children: []int32{input}, WinSpecList: []*plan.Expr{window},
		WindowIdx: 0, BindingTags: []int32{tag},
	}, ctx)
	return input, GetColExpr(fn.Typ, tag, 0), nil
}

// rewriteCorrelatedPagination preserves the evaluation boundary of LIMIT and
// OFFSET while decorrelating an equality-correlated subquery. Before predicate
// pull-up, pagination runs once for every outer correlation key. After pull-up,
// a plain LIMIT on the right input would run once globally and silently remove
// rows belonging to other keys.
//
// Rewrite the pagination as ROW_NUMBER over the inner equality keys, then keep
// the requested row-number interval. Predicates that cannot define stable
// inner partitions are rejected instead of being executed with global limit
// semantics. In particular, a non-equality predicate may select a different
// set for two outer rows that share every equality key.
func (builder *QueryBuilder) rewriteCorrelatedPagination(
	nodeID int32,
	node *plan.Node,
	preds []*plan.Expr,
	ctx *BindContext,
	subqueryType plan.SubqueryRef_Type,
	isSubqueryRoot, allowByteKeys bool,
) (int32, error) {
	limit, literal := getLiteralUint64(node.Limit)
	if !literal {
		return 0, moerr.NewNYI(builder.GetContext(), "dynamic LIMIT in correlated subquery")
	}
	if limit == 0 {
		// An empty right input is empty for every correlation key, so the global
		// zero-row plan already has the same scalar and existential semantics.
		return nodeID, nil
	}

	offset := uint64(0)
	if node.Offset != nil {
		var ok bool
		offset, ok = getLiteralUint64(node.Offset)
		if !ok {
			return 0, moerr.NewNYI(builder.GetContext(), "dynamic OFFSET in correlated subquery")
		}
	}
	if offset > math.MaxInt64 || limit > uint64(math.MaxInt64)-offset {
		return 0, moerr.NewNYI(builder.GetContext(), "correlated LIMIT or OFFSET larger than INT64_MAX")
	}
	if node.RankOption != nil {
		return 0, moerr.NewNYI(builder.GetContext(), "correlated LIMIT with BY RANK")
	}
	if offset == 0 && isSubqueryRoot {
		switch subqueryType {
		case plan.SubqueryRef_EXISTS, plan.SubqueryRef_NOT_EXISTS:
			// A positive LIMIT and its ordering cannot change whether the
			// complete existential input is empty.  The semantic root can be
			// below transparent PROJECT/SORT wrappers, so remove the complete
			// pagination boundary before validating or copying its ORDER BY.
			node.Limit = nil
			node.Offset = nil
			if node.NodeType == plan.Node_SORT {
				if len(node.Children) != 1 {
					return 0, moerr.NewInternalError(builder.GetContext(), "correlated LIMIT sort must have one child")
				}
				return node.Children[0], nil
			}
			node.OrderBy = nil
			return nodeID, nil
		}
	}
	for _, pred := range preds {
		if !allCorrColsAtDepthOne(pred) {
			if subqueryType == plan.SubqueryRef_SCALAR {
				// Preserve the established deep-scalar rejection below, including
				// its public diagnostic, instead of partially rewriting its limit.
				return nodeID, nil
			}
			return 0, moerr.NewNYI(builder.GetContext(), "deeply correlated LIMIT")
		}
	}

	partitionBy, ok := correlatedPaginationPartitionKeys(preds)
	if !ok {
		return 0, moerr.NewNYI(builder.GetContext(), "correlated LIMIT with non-equality predicates")
	}
	if len(partitionBy) == 0 {
		// Correlated predicates depending only on the outer row do not change
		// the right-side set, so its pagination is legitimately global.
		return nodeID, nil
	}
	for _, key := range partitionBy {
		if typ := types.T(key.Typ.Id); !correlatedPaginationPartitionTypeSupported(typ) &&
			!(allowByteKeys && correlatedPaginationByteKeySupported(typ)) {
			return 0, moerr.NewNYIf(builder.GetContext(),
				"correlated LIMIT partition key type %s", makeTypeByPlan2Expr(key))
		}
	}

	inputID := nodeID
	if node.NodeType == plan.Node_SORT {
		if len(node.Children) != 1 {
			return 0, moerr.NewInternalError(builder.GetContext(), "correlated LIMIT sort must have one child")
		}
		inputID = node.Children[0]
	}
	orderBy := DeepCopyOrderBySpecList(node.OrderBy)
	node.Limit = nil
	node.Offset = nil

	windowID, rowNumberCol, err := builder.appendPaginationWindow(inputID, ctx, partitionBy, orderBy, "row_number", nil)
	if err != nil {
		return 0, err
	}
	upperBound := makePlan2Int64ConstExprWithType(int64(offset + limit))
	rowFilter, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "<=", []*plan.Expr{
		DeepCopyExpr(rowNumberCol),
		upperBound,
	})
	if err != nil {
		return 0, err
	}
	if offset > 0 {
		lowerBound := makePlan2Int64ConstExprWithType(int64(offset))
		afterOffset, bindErr := BindFuncExprImplByPlanExpr(builder.GetContext(), ">", []*plan.Expr{
			DeepCopyExpr(rowNumberCol),
			lowerBound,
		})
		if bindErr != nil {
			return 0, bindErr
		}
		rowFilter, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*plan.Expr{
			afterOffset,
			rowFilter,
		})
		if err != nil {
			return 0, err
		}
	}

	builder.qry.Nodes[windowID].FilterList = []*plan.Expr{rowFilter}
	return windowID, nil
}

// The preflight visits every node under the boundary, so projected aliases
// need no separate graph chase to find their correlated expressions.
func paginationHasCorrCol(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Corr:
		return true
	case *plan.Expr_F:
		for _, arg := range item.F.Args {
			if paginationHasCorrCol(arg) {
				return true
			}
		}
	case *plan.Expr_List:
		for _, arg := range item.List.List {
			if paginationHasCorrCol(arg) {
				return true
			}
		}
	case *plan.Expr_W:
		if item.W == nil {
			return false
		}
		if paginationHasCorrCol(item.W.WindowFunc) {
			return true
		}
		for _, arg := range item.W.PartitionBy {
			if paginationHasCorrCol(arg) {
				return true
			}
		}
		for _, order := range item.W.OrderBy {
			if order != nil && paginationHasCorrCol(order.Expr) {
				return true
			}
		}
	}
	return false
}

func correlatedPaginationPartitionKeys(preds []*plan.Expr) ([]*plan.Expr, bool) {
	keys := make([]*plan.Expr, 0, len(preds))
	for _, pred := range preds {
		if !collectCorrelatedPaginationPartitionKeys(pred, &keys) {
			return nil, false
		}
	}
	return keys, true
}

func collectCorrelatedPaginationPartitionKeys(expr *plan.Expr, keys *[]*plan.Expr) bool {
	if expr == nil || !hasCorrCol(expr) {
		return true
	}
	// An outer-only condition either admits every row in a partition or none.
	if !exprHasColRef(expr) {
		return allCorrColsAtDepthOne(expr)
	}

	fn := expr.GetF()
	if fn != nil && fn.Func != nil && fn.Func.ObjName == "and" {
		for _, arg := range fn.Args {
			if !collectCorrelatedPaginationPartitionKeys(arg, keys) {
				return false
			}
		}
		return true
	}

	if fn != nil && fn.Func != nil &&
		(fn.Func.ObjName == "=" || fn.Func.ObjName == "<=>") && len(fn.Args) == 2 {
		leftCorr := hasCorrCol(fn.Args[0])
		rightCorr := hasCorrCol(fn.Args[1])
		if leftCorr != rightCorr {
			outerExpr := fn.Args[0]
			innerExpr := fn.Args[1]
			if rightCorr {
				outerExpr, innerExpr = innerExpr, outerExpr
			}
			// Partition identity must agree with the equality used by the JOIN.
			// Restrict this path to a direct, same-typed column comparison; casts,
			// functions and other SQL comparison domains need a separate proof.
			if outerExpr.GetCorr() == nil || outerExpr.GetCorr().Depth != 1 ||
				innerExpr.GetCol() == nil || outerExpr.Typ.Id != innerExpr.Typ.Id {
				return false
			}
			*keys = append(*keys, DeepCopyExpr(innerExpr))
			return true
		}
	}

	// A predicate depending only on outer columns does not change which inner
	// rows belong to an equality partition; the eventual join still applies it.
	return !exprHasColRef(expr) && allCorrColsAtDepthOne(expr)
}

func exprHasColRef(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	if _, ok := expr.Expr.(*plan.Expr_Col); ok {
		return true
	}
	for _, arg := range scalarExprChildren(expr) {
		if exprHasColRef(arg) {
			return true
		}
	}
	return false
}

func allCorrColsAtDepthOne(expr *plan.Expr) bool {
	if expr == nil {
		return true
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Corr:
		return item.Corr != nil && item.Corr.Depth == 1
	case *plan.Expr_F:
		for _, arg := range item.F.Args {
			if !allCorrColsAtDepthOne(arg) {
				return false
			}
		}
	case *plan.Expr_List:
		for _, arg := range item.List.List {
			if !allCorrColsAtDepthOne(arg) {
				return false
			}
		}
	}
	return true
}

// Only types whose partition identity is known to match SQL equality are
// admitted here. In particular, this branch groups JSON by its raw bytes.
func correlatedPaginationPartitionTypeSupported(typ types.T) bool {
	switch typ {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		return true
	default:
		return false
	}
}

// These direct same-type SQL equality keys and window partitions both use
// byte identity. Other variable-length types (such as JSON) need their own
// equality proof before they can be used as partition keys.
func correlatedPaginationByteKeySupported(typ types.T) bool {
	switch typ {
	case types.T_char, types.T_varchar:
		return true
	default:
		return false
	}
}
