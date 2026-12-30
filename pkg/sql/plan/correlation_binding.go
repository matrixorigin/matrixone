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
	"math"
	"strings"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Policies separate query execution from owners that only validate a bound
// expression or retain its authorization dependencies.
type zeroScalarPolicy uint8

const (
	zeroScalarDisabled zeroScalarPolicy = iota
	zeroScalarValidateOnly
	zeroScalarRetainOnly
	zeroScalarExecutable
)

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

type zeroScalarLiveRequirement uint8

const (
	zeroScalarLiveSavedResult zeroScalarLiveRequirement = 1 << iota
	zeroScalarLiveControl
)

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

// scalarRootZeroNeedsDependent selects the existing invocation-local owner
// before scalar projection normalization can reject or move an outer value.
// A nested zero is not enough: an aggregate or set operation above it may
// still produce rows.
func (builder *QueryBuilder) zeroScalarDirectTablePlan(root int32, ctx *BindContext) bool {
	if builder.qry == nil || ctx == nil {
		return false
	}
	seen := make(map[int32]struct{})
	foundZero := false
	for steps := 0; steps < len(builder.qry.Nodes); steps++ {
		if root < 0 || int(root) >= len(builder.qry.Nodes) ||
			int(root) >= len(builder.ctxByNode) || builder.ctxByNode[root] != ctx {
			return false
		}
		if _, ok := seen[root]; ok {
			return false
		}
		seen[root] = struct{}{}
		node := builder.qry.Nodes[root]
		if node == nil || node.RankOption != nil {
			return false
		}
		if node.Limit != nil {
			limit, literal := getLiteralUint64(node.Limit)
			if foundZero || !literal || limit != 0 {
				return false
			}
			foundZero = true
		}
		if node.NodeType == plan.Node_TABLE_SCAN {
			return foundZero && len(node.Children) == 0 && len(node.BindingTags) == 1 &&
				node.TableDef != nil && node.TableDef.TableType == catalog.SystemOrdinaryRel &&
				node.TableDef.Partition == nil && node.TableDef.ViewSql == nil &&
				node.TableDef.TblFunc == nil && node.ObjRef != nil &&
				node.ObjRef.Server == 0 && node.ObjRef.ServerName == "" &&
				node.ObjRef.SubscriptionName == "" && node.ObjRef.PubInfo == nil &&
				node.ObjRef.Snapshot == nil && !node.ObjRef.NotLockMeta
		}
		if node.NodeType != plan.Node_PROJECT && node.NodeType != plan.Node_FILTER &&
			node.NodeType != plan.Node_SORT || len(node.Children) != 1 {
			return false
		}
		if node.Offset != nil {
			if node.Limit == nil {
				return false
			}
			if _, literal := getLiteralUint64(node.Offset); !literal {
				return false
			}
		}
		root = node.Children[0]
	}
	return false
}

func (builder *QueryBuilder) scalarRootZeroNeedsDependent(sub *plan.SubqueryRef) bool {
	if builder == nil || builder.qry == nil || sub == nil || sub.Typ != plan.SubqueryRef_SCALAR || sub.Child != nil ||
		sub.NodeId < 0 || int(sub.NodeId) >= len(builder.qry.Nodes) ||
		int(sub.NodeId) >= len(builder.ctxByNode) {
		return false
	}
	subCtx := builder.ctxByNode[sub.NodeId]
	if subCtx == nil || !subCtx.zeroScalarRootSourceSafe ||
		len(subCtx.results) != 1 || len(subCtx.projects) == 0 || subCtx.projects[0] == nil ||
		!builder.zeroScalarDirectTablePlan(sub.NodeId, subCtx) {
		return false
	}
	hasOuter, invalidDepth := false, false
	if err := plan.VisitExprTree(subCtx.projects[0], func(expr *plan.Expr) error {
		if corr := expr.GetCorr(); corr != nil {
			hasOuter = true
			invalidDepth = invalidDepth || corr.Depth != 1
		}
		return nil
	}); err != nil || !hasOuter || invalidDepth {
		return false
	}

	id := sub.NodeId
	// Bound traversal even for a malformed cyclic plan.
	for range len(builder.qry.Nodes) {
		if id < 0 || int(id) >= len(builder.qry.Nodes) {
			return false
		}
		node := builder.qry.Nodes[id]
		if node == nil || node.RankOption != nil {
			return false
		}
		if node.Limit != nil {
			limit, literal := getLiteralUint64(node.Limit)
			if !literal || limit != 0 {
				return false
			}
			if node.Offset != nil {
				if _, literal = getLiteralUint64(node.Offset); !literal {
					return false
				}
			}
			return true
		}
		if node.Offset != nil || len(node.Children) != 1 ||
			(node.NodeType != plan.Node_PROJECT && node.NodeType != plan.Node_SORT) {
			return false
		}
		id = node.Children[0]
	}
	return false
}

// Select the general path before any destructive pull-up. A previously bound
// dependent child makes its enclosing relation dependent even when all of its
// own references are local. Ordinary one-level plans keep their existing path.
func (builder *QueryBuilder) subqueryNeedsDependent(subquery *plan.SubqueryRef) bool {
	q := &plan.Query{Nodes: builder.qry.Nodes, Steps: builder.qry.Steps}
	// WalkQueryNodes walks the global directory; this selection is restricted
	// to the candidate relation and its source dependencies.
	type candidate struct {
		id           int32
		subqueryRoot bool
		setInput     bool
		paginated    bool
		windowInput  bool
	}
	pending := []candidate{{id: subquery.NodeId, subqueryRoot: true}}
	seen := make(map[candidate]bool)
	for len(pending) > 0 {
		current := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		id := current.id
		if id < 0 || int(id) >= len(q.Nodes) || q.Nodes[id] == nil {
			return true // The binding validator will report the malformed input.
		}
		if seen[current] {
			continue
		}
		seen[current] = true
		n := q.Nodes[id]
		if builder.dependentRelations[id] {
			return true
		}
		// Pulling a predicate above a window is safe only when the inner
		// equality key can partition both the window and its physical input.
		if current.windowInput {
			for _, pred := range n.FilterList {
				if hasCorrCol(pred) {
					if _, ok := correlatedWindowIdentityKey(pred); !ok {
						return true
					}
				}
			}
		}
		// Keep a mixed-domain filter below pagination in the same invocation.
		// Its comparison can match rows from several inner partitions.
		paginated := current.paginated || (n.Limit != nil || n.Offset != nil) &&
			!(current.subqueryRoot && legacyRootPagination(n, subquery.Typ))
		if paginated && n.NodeType == plan.Node_FILTER {
			for _, predicate := range n.FilterList {
				if hasMixedCorrelationPartitionEquality(predicate) {
					return true
				}
			}
		}
		// Legacy pull-up only extracts filter predicates. Correlated ON
		// predicates on JOIN and APPLY must stay at the row matching boundary.
		if n.NodeType == plan.Node_JOIN || n.NodeType == plan.Node_APPLY {
			for _, cond := range n.OnList {
				if hasCorrCol(cond) {
					return true
				}
			}
		}
		needed := false
		// An outer grouping key is constant only within its invocation. It
		// cannot be pulled above the grouping operation into the caller.
		for _, key := range n.GroupBy {
			_ = plan.VisitExprTree(key, func(e *plan.Expr) error { needed = needed || e.GetCorr() != nil; return nil })
		}
		_ = plan.VisitExpressionsInOwner(n, func(e *plan.Expr) error {
			return plan.VisitExprTree(e, func(e *plan.Expr) error {
				// Pulling a correlation out of a set input changes that branch's
				// rows (and can widen its schema) before set equality is applied.
				corr := e.GetCorr()
				needed = needed || e.GetDependent() != nil || corr != nil && (current.setInput || corr.Depth > 1)
				return nil
			})
		})
		if needed {
			return true
		}
		setInput := current.setInput || isSetOperation(n.NodeType)
		windowInput := current.windowInput || n.NodeType == plan.Node_WINDOW
		childIsSubqueryRoot := current.subqueryRoot && isTransparentSubqueryRoot(n)
		for _, child := range n.Children {
			pending = append(pending, candidate{
				id: child, subqueryRoot: childIsSubqueryRoot, setInput: setInput, paginated: paginated, windowInput: windowInput,
			})
		}
		for _, step := range n.SourceStep {
			if step < 0 || int(step) >= len(q.Steps) {
				return true
			}
			pending = append(pending, candidate{id: q.Steps[step], setInput: setInput, paginated: paginated, windowInput: windowInput})
		}
	}
	return false
}

// These are the root pages rewriteCorrelatedPagination can handle without
// partitioning. It accepts a zero limit before inspecting the offset.
func legacyRootPagination(node *plan.Node, subqueryType plan.SubqueryRef_Type) bool {
	limit, literalLimit := getLiteralUint64(node.Limit)
	if !literalLimit {
		return false
	}
	if limit == 0 {
		switch subqueryType {
		case plan.SubqueryRef_EXISTS, plan.SubqueryRef_NOT_EXISTS,
			plan.SubqueryRef_IN, plan.SubqueryRef_NOT_IN, plan.SubqueryRef_ANY, plan.SubqueryRef_ALL:
			return true
		default:
			return false
		}
	}
	offset, _, literalOffset := literalPaginationValue(node.Offset)
	return (subqueryType == plan.SubqueryRef_EXISTS || subqueryType == plan.SubqueryRef_NOT_EXISTS) &&
		literalOffset && offset == 0 && limit <= math.MaxInt64 && node.RankOption == nil
}

// Remap each region without moving expressions across demand stages. Ordinary
// set rewrites have already run only in regions selected by their own proof.
func (builder *QueryBuilder) createDependentQuery() (*Query, error) {
	if err := builder.finalizeCorrelationBindings(); err != nil {
		return nil, err
	}
	q := builder.qry
	// Normalize side ownership before physical column remapping.
	if err := plan.WalkQueryNodes(q, func(_ int32, n *plan.Node) error {
		if n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_RIGHT {
			n.JoinType = plan.Node_LEFT
			n.Children[0], n.Children[1] = n.Children[1], n.Children[0]
		}
		return nil
	}); err != nil {
		return nil, err
	}
	colRefBool := make(map[[2]int32]bool)
	sinkColRef := make(map[[2]int32]int)
	for i, root := range q.Steps {
		if err := builder.rewriteDistinctToAGG(root); err != nil {
			return nil, err
		}
		for j := range q.Nodes[root].ProjectList {
			colRefBool[[2]int32{int32(i), int32(j)}] = true
		}
	}
	for i, root := range q.Steps {
		builder.markSinkProject(root, int32(i), colRefBool)
	}
	for i := len(q.Steps) - 1; i >= 0; i-- {
		root := q.Nodes[q.Steps[i]]
		refs := make(map[[2]int32]int)
		if len(root.BindingTags) > 0 {
			for j := range root.ProjectList {
				refs[[2]int32{root.BindingTags[0], int32(j)}] = 1
			}
		}
		if _, err := builder.remapAllColRefs(root.NodeId, int32(i), refs, colRefBool, sinkColRef); err != nil {
			return nil, err
		}
	}
	builder.sinkColRef = sinkColRef
	if err := builder.remapRecursiveDedupKeys(sinkColRef); err != nil {
		return nil, err
	}
	for id := range builder.positionalSinkScans {
		n := q.Nodes[id]
		if n.NodeType != plan.Node_SINK_SCAN || len(n.SourceStep) == 0 {
			continue
		}
		for _, e := range n.ProjectList {
			if col := e.GetCol(); col != nil {
				if pos, ok := sinkColRef[[2]int32{n.SourceStep[0], col.ColPos}]; ok {
					col.ColPos = int32(pos)
				}
			}
		}
	}
	if err := builder.lockTableIfLockNoRowsAtTheEndForDelAndUpdate(); err != nil {
		return nil, err
	}
	if err := builder.deferDependentProjectionsAfterSort(); err != nil {
		return nil, err
	}
	if err := builder.assignCorrelationStages(); err != nil {
		return nil, err
	}
	// Remapping resolves aggregate/window output nullability and physical
	// widths. Freeze call and comparison contracts from those actual outputs.
	if _, err := refreshPreparedPlanProjectionTypes(builder.GetContext(),
		&Plan{Plan: &plan.Plan_Query{Query: q}}, nil, nil,
		NewResetParamRefRule(builder.GetContext(), nil)); err != nil {
		return nil, err
	}
	if err := q.ValidateCorrelation(); err != nil {
		return nil, moerr.NewInternalErrorf(builder.GetContext(), "invalid dependent plan: %v", err)
	}
	return q, nil
}

// Program roots and stage owners are node references, just like Children and
// Steps. Compact all of them under one map, preserving shared node identity.
func compactCorrelationPlan(q *plan.Query) error {
	oldNodes := q.Nodes
	ids := make(map[int32]int32)
	var nodes []*plan.Node
	if err := plan.WalkQueryNodes(q, func(id int32, n *plan.Node) error {
		ids[id] = int32(len(nodes))
		nodes = append(nodes, n)
		return nil
	}); err != nil {
		return err
	}
	for _, n := range nodes {
		n.NodeId = ids[n.NodeId]
		for i, child := range n.Children {
			n.Children[i] = ids[child]
		}
	}
	for i, root := range q.Steps {
		q.Steps[i] = ids[root]
	}
	for _, p := range q.Correlation.Programs {
		p.RootNode = ids[p.RootNode]
	}
	for _, s := range q.Correlation.Stages {
		s.OwnerNode = ids[s.OwnerNode]
	}
	appendWindowValidationPrivilegeCarriers(oldNodes, &nodes)
	q.Nodes = nodes
	return q.ValidateCorrelation()
}

// CorrelatedScalarResultLimit marks a result LIMIT below its output projection.
const CorrelatedScalarResultLimit = "correlated-scalar-result-limit"

// bindDependentSubquery closes one lexical boundary. A reference to the direct
// parent becomes a caller column; a reference beyond it remains correlated in
// the caller and is forwarded when that caller's boundary is closed. Binding
// tags identify semantic owners, so shadowed names cannot alias slots.
func (builder *QueryBuilder) bindDependentSubquery(sub *plan.SubqueryRef, statementOwners ...*BindContext) (*plan.Expr, error) {
	builder.stableCTERoots = nil
	if sub == nil || sub.NodeId < 0 || int(sub.NodeId) >= len(builder.qry.Nodes) {
		return nil, moerr.NewInternalError(builder.GetContext(), "invalid dependent subquery root")
	}
	ctx := builder.ctxByNode[sub.NodeId]
	if ctx == nil || len(ctx.results) == 0 {
		return nil, moerr.NewInternalError(builder.GetContext(), "dependent subquery has no result binding")
	}
	var statementOwner *BindContext
	if len(statementOwners) > 0 {
		statementOwner = statementOwners[0]
	}
	if err := builder.validateCTEInvocation(sub.NodeId, statementOwner); err != nil {
		return nil, err
	}
	spec := builder.qry.Correlation
	if spec == nil {
		spec = &plan.CorrelationSpec{Version: plan.CorrelationVersion}
	}
	if uint64(len(spec.Programs)) >= uint64(^uint32(0)) {
		return nil, moerr.NewOOM(builder.GetContext())
	}
	programID := uint32(len(spec.Programs) + 1)
	program := &plan.CorrelationProgram{RootNode: sub.NodeId}
	for _, result := range ctx.results {
		program.OutputTypes = append(program.OutputTypes, *DeepCopyType(&result.Typ))
	}
	call := &plan.DependentExpr{ProgramId: programID, Reducer: sub.Typ}
	result := &plan.Expr{Expr: &plan.Expr_Dependent{Dependent: call}, Typ: plan.Type{Id: int32(types.T_bool)}}
	if sub.Typ == plan.SubqueryRef_SCALAR && sub.Child == nil {
		if len(program.OutputTypes) != 1 {
			return nil, moerr.NewInternalError(builder.GetContext(), "unconsumed row subquery")
		}
		result.Typ = *DeepCopyType(&program.OutputTypes[0])
		result.Typ.NotNullable = false
	}
	if sub.Typ == plan.SubqueryRef_EXISTS || sub.Typ == plan.SubqueryRef_NOT_EXISTS {
		result.Typ.NotNullable = true
	}
	if sub.Child != nil {
		if list := sub.Child.GetList(); list != nil {
			call.Lhs = DeepCopyExprList(list.List)
		} else {
			call.Lhs = []*plan.Expr{DeepCopyExpr(sub.Child)}
		}
		op := sub.Op
		if sub.Typ == plan.SubqueryRef_IN || sub.Typ == plan.SubqueryRef_NOT_IN {
			op = "="
		}
		lhs := make([]*plan.Expr, len(call.Lhs))
		rhs := make([]*plan.Expr, len(program.OutputTypes))
		for i, e := range call.Lhs {
			lhs[i] = GetColExpr(e.Typ, 0, int32(i))
			// Materializing a literal as a column must not give it the
			// coercibility of a column, or it can conflict with the projection.
			virtual, _ := collationForExpression(lhs[i])
			if source, ok := collationForExpression(e); ok && source != virtual {
				source.apply(&e.Typ)
				lhs[i].Typ = e.Typ
			}
		}
		for i, typ := range program.OutputTypes {
			rhs[i] = GetColExpr(typ, 1, int32(i))
			// Local slots carry the display type but not its ENUM origin.
			// Resolve the rule on the same operands as MARK, then apply it
			// to the slots so the comparison never replays the probe.
			if i < len(lhs) && needsEnumTextPredicate(op, []*plan.Expr{call.Lhs[i], getProjectExpr(i, ctx, false)}, ctx) {
				args, err := applyEnumTextPredicate(builder.GetContext(), op, []*plan.Expr{lhs[i], rhs[i]})
				if err != nil {
					return nil, err
				}
				lhs[i], rhs[i] = args[0], args[1]
			}
		}
		var left *plan.Expr
		if len(lhs) == 1 {
			left = lhs[0]
		} else {
			left = &plan.Expr{Typ: plan.Type{Id: int32(types.T_tuple)}, Expr: &plan.Expr_List{List: &plan.ExprList{List: lhs}}}
		}
		var err error
		call.Comparison, err = builder.generateRowComparisonWithProjects(op, left, rhs, false)
		if err != nil {
			return nil, err
		}
	}
	// Prepare substitutions without changing the source graph. An error cannot
	// leave half the nodes parameterized under an unpublished program id.
	type replacement struct {
		target  *plan.Expr
		ordinal uint32
	}
	var replacements []replacement
	slots := make(map[[3]int32]uint32)
	pending := []int32{sub.NodeId}
	visited := make(map[int32]bool)
	for len(pending) > 0 {
		id := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if id < 0 || int(id) >= len(builder.qry.Nodes) || builder.qry.Nodes[id] == nil {
			return nil, moerr.NewInternalError(builder.GetContext(), "invalid dependent relation")
		}
		if visited[id] {
			continue
		}
		visited[id] = true
		node := builder.qry.Nodes[id]
		pending = append(pending, node.Children...)
		for _, step := range node.SourceStep {
			if step < 0 || int(step) >= len(builder.qry.Steps) {
				return nil, moerr.NewInternalError(builder.GetContext(), "invalid dependent source step")
			}
			root := builder.qry.Steps[step]
			if builder.qry.Nodes[root].StatementSharedCte {
				continue
			}
			pending = append(pending, root)
		}
		if err := plan.VisitExpressionsInOwner(node, func(expr *plan.Expr) error {
			return plan.VisitExprTree(expr, func(e *plan.Expr) error {
				corr := e.GetCorr()
				if corr == nil {
					return nil
				}
				if corr.Depth < 1 {
					return moerr.NewInternalError(builder.GetContext(), "invalid correlation depth")
				}
				depth := dependentCaptureDepth(ctx, corr)
				key := [3]int32{corr.RelPos, corr.ColPos, depth}
				ordinal, ok := slots[key]
				if !ok {
					if uint64(len(call.Inputs)) >= uint64(^uint32(0)) {
						return moerr.NewOOM(builder.GetContext())
					}
					ordinal = uint32(len(call.Inputs))
					slots[key] = ordinal
					input := DeepCopyExpr(e)
					if depth == 1 {
						input.Expr = &plan.Expr_Col{Col: &plan.ColRef{RelPos: corr.RelPos, ColPos: corr.ColPos}}
					} else {
						input.GetCorr().Depth = depth - 1
					}
					call.Inputs = append(call.Inputs, input)
					program.InputTypes = append(program.InputTypes, *DeepCopyType(&e.Typ))
				} else if !proto.Equal(&e.Typ, &program.InputTypes[ordinal]) {
					return moerr.NewInternalError(builder.GetContext(), "inconsistent correlation slot type")
				}
				replacements = append(replacements, replacement{e, ordinal})
				return nil
			})
		}); err != nil {
			return nil, err
		}
	}
	for _, r := range replacements {
		r.target.Expr = &plan.Expr_Slot{Slot: &plan.CorrelationSlot{ProgramId: programID, Ordinal: r.ordinal}}
	}
	root := builder.qry.Nodes[program.RootNode]
	if sub.Typ == plan.SubqueryRef_SCALAR && isTransparentSubqueryRoot(root) {
		// Binding attaches pagination before adding the final output projection.
		// Only that query block's child can own the scalar result page.
		child := root.Children[0]
		page := builder.qry.Nodes[child]
		if builder.ctxByNode[child] == ctx && page.Limit != nil {
			page.ExtraOptions = CorrelatedScalarResultLimit
		}
	}
	spec.Programs = append(spec.Programs, program)
	builder.qry.Correlation = spec
	return result, nil
}

// A CTE body resolves names at its declaration, whereas its containing program
// closes the boundary at the use site. Recover the capture distance from the
// unique binding tag in the program's ancestors rather than forwarding the
// declaration-relative depth. Structural contexts without binders do not add a
// lexical boundary, matching baseBindColRef. The original depth remains useful
// for transformed plans whose binding contexts are no longer retained.
func dependentCaptureDepth(ctx *BindContext, corr *plan.CorrColRef) int32 {
	depth := int32(0)
	for ancestor := ctx.parent; ancestor != nil; ancestor = ancestor.parent {
		if ancestor.binder == nil {
			continue
		}
		depth++
		if ancestor.bindingByTag[corr.RelPos] != nil ||
			(corr.RelPos > 0 && (corr.RelPos == ancestor.groupTag || corr.RelPos == ancestor.aggregateTag ||
				corr.RelPos == ancestor.projectTag || corr.RelPos == ancestor.resultTag)) {
			return depth
		}
	}
	return corr.Depth
}

// finalizeCorrelationBindings freezes step ownership after all query blocks
// have been bound. Program output steps are explicit even when the binder did
// not need a SINK for them. The main output remains the pre-append output step.
func (builder *QueryBuilder) finalizeCorrelationBindings() error {
	q := builder.qry
	spec := q.Correlation
	if spec == nil {
		return nil
	}
	spec.MainOutputStep = int32(len(q.Steps) - 1)
	stepByRoot := make(map[int32]int)
	for i, root := range q.Steps {
		stepByRoot[root] = i
	}
	for _, p := range spec.Programs {
		if _, ok := stepByRoot[p.RootNode]; !ok {
			stepByRoot[p.RootNode] = len(q.Steps)
			q.Steps = append(q.Steps, p.RootNode)
		}
	}
	return builder.refreshCorrelationBindings()
}

// Late DML graph rewrites keep the main output identity but can add or remove
// materialized steps and expression owners. Derive their directory from the
// final graph rather than extending a stale step-owner slice.
func (builder *QueryBuilder) refreshCorrelationBindings() error {
	q := builder.qry
	spec := q.Correlation
	if spec == nil {
		return nil
	}
	stepByRoot := make(map[int32]int, len(q.Steps))
	for i, root := range q.Steps {
		stepByRoot[root] = i
	}
	spec.StepOwners = make([]uint32, len(q.Steps))
	nodeOwner := make(map[int32]uint32)
	for i, p := range spec.Programs {
		owner := uint32(i + 1)
		pending := []int32{p.RootNode}
		for len(pending) > 0 {
			id := pending[len(pending)-1]
			pending = pending[:len(pending)-1]
			if previous, ok := nodeOwner[id]; ok {
				if previous != owner {
					return moerr.NewInternalError(builder.GetContext(), "dependent programs share mutable relation")
				}
				continue
			}
			if id < 0 || int(id) >= len(q.Nodes) || q.Nodes[id] == nil {
				return moerr.NewInternalError(builder.GetContext(), "invalid dependent node")
			}
			nodeOwner[id] = owner
			if step, ok := stepByRoot[id]; ok {
				spec.StepOwners[step] = owner
			}
			pending = append(pending, q.Nodes[id].Children...)
			for _, step := range q.Nodes[id].SourceStep {
				if step < 0 || int(step) >= len(q.Steps) {
					return moerr.NewInternalError(builder.GetContext(), "invalid dependent step")
				}
				root := q.Steps[step]
				if q.Nodes[root].StatementSharedCte {
					continue // statement-owned once-run CTE, not mutable invocation state
				}
				pending = append(pending, root)
			}
		}
	}
	return builder.assignCorrelationStages()
}

// A legacy DML source was remapped before its writer nodes were built. Keep its
// directory slot until the final writer can replace it, so appended program
// steps and every SourceStep retain their indexes.
func (builder *QueryBuilder) replaceLegacyDMLSourceStep(sourceStep int32) {
	q := builder.qry
	if q.Correlation == nil {
		return
	}
	last := len(q.Steps) - 1
	q.Steps[sourceStep] = q.Steps[last]
	q.Steps = q.Steps[:last]
	q.Correlation.MainOutputStep = sourceStep
}

func (builder *QueryBuilder) assignCorrelationStages() error {
	q := builder.qry
	spec := q.Correlation
	// A plan without correlated programs has no stages to assign; the merge
	// tail re-anchors after the winner rework for correlated and uncorrelated
	// statements alike, so the no-correlation case is a valid no-op here.
	if spec == nil {
		return nil
	}
	spec.Stages = nil
	occurrence := uint32(0)
	type stageBinding struct {
		id      uint32
		kind    plan.CorrelationStage_Kind
		image   uint32
		aliases map[*plan.DependentExpr]uint32
	}
	return plan.WalkQueryNodes(q, func(id int32, node *plan.Node) error {
		// Stage identity belongs to an expression's evaluation owner, not to
		// binder aliases shared by nodes (for example PARTITION and WINDOW).
		// Detach before marking roles so mutations cannot overwrite another owner.
		hasDependent := false
		if err := plan.VisitExpressionsInOwner(node, func(e *plan.Expr) error {
			return plan.VisitExprTree(e, func(e *plan.Expr) error {
				hasDependent = hasDependent || e.GetDependent() != nil
				return nil
			})
		}); err != nil {
			return err
		}
		if hasDependent {
			*node = *DeepCopyNode(node)
		}
		ordinary := &stageBinding{kind: plan.CorrelationStage_INPUT}
		roles := make(map[*plan.DependentExpr]*stageBinding)
		mark := func(expr *plan.Expr, stage *stageBinding) {
			_ = plan.VisitExprTree(expr, func(e *plan.Expr) error {
				if d := e.GetDependent(); d != nil {
					roles[d] = stage
				}
				return nil
			})
		}
		markList := func(exprs []*plan.Expr, stage *stageBinding) {
			for _, e := range exprs {
				mark(e, stage)
			}
		}
		if node.NodeType == plan.Node_JOIN {
			markList(node.OnList, &stageBinding{kind: plan.CorrelationStage_JOIN_PAIR})
		}
		if node.NodeType == plan.Node_AGG {
			group := &stageBinding{kind: plan.CorrelationStage_GROUP}
			markList(node.ProjectList, group)
			markList(node.FilterList, group)
		}
		setup := &stageBinding{kind: plan.CorrelationStage_WINDOW_SETUP}
		if node.NodeType == plan.Node_WINDOW || node.NodeType == plan.Node_TIME_WINDOW || node.NodeType == plan.Node_FILL {
			row := &stageBinding{kind: plan.CorrelationStage_WINDOW_ROW}
			markList(node.ProjectList, row)
			markList(node.FilterList, row)
			for _, expr := range node.WinSpecList {
				if w := expr.GetW(); w != nil && w.Frame != nil {
					if w.Frame.Start != nil {
						mark(w.Frame.Start.Val, setup)
					}
					if w.Frame.End != nil {
						mark(w.Frame.End.Val, setup)
					}
				}
			}
			mark(node.GapFillStart, setup)
			mark(node.GapFillEnd, setup)
		}
		if node.NodeType == plan.Node_FILL && node.FillType == plan.Node_VALUE {
			markList(node.FillVal, setup)
		}
		if builder.correlationRouteNodes[id] {
			markList(node.ProjectList, &stageBinding{kind: plan.CorrelationStage_ROUTE})
		}
		if ctx := node.DedupJoinCtx; ctx != nil {
			for i, expr := range ctx.UpdateColExprList {
				mark(expr, &stageBinding{kind: plan.CorrelationStage_ASSIGNMENT, image: uint32(i + 1)})
			}
		}
		return plan.VisitExpressionsInOwner(node, func(e *plan.Expr) error {
			return plan.VisitExprTree(e, func(e *plan.Expr) error {
				d := e.GetDependent()
				if d == nil {
					return nil
				}
				stage := roles[d]
				if stage == nil {
					stage = ordinary
				}
				if stage.id == 0 {
					spec.Stages = append(spec.Stages, &plan.CorrelationStage{OwnerNode: id, Kind: stage.kind, ImageVersion: stage.image})
					stage.id = uint32(len(spec.Stages))
					stage.aliases = make(map[*plan.DependentExpr]uint32)
				}
				if prior, ok := stage.aliases[d]; ok {
					d.OccurrenceId, d.StageId = prior, stage.id
					return nil
				}
				if occurrence == ^uint32(0) {
					return moerr.NewOOM(builder.GetContext())
				}
				occurrence++
				d.OccurrenceId, d.StageId = occurrence, stage.id
				stage.aliases[d] = occurrence
				return nil
			})
		})
	})
}

// A non-lateral derived relation may capture a genuine ancestor. Its relational
// shape does not decide lexical visibility; ownership does. The immediate FROM
// siblings remain unavailable, and removing this transparent query boundary
// forwards exactly one lexical level.
//
// A subquery can still be nested in the relation, such as an EXISTS whose
// lowering waits for the enclosing query block. Its references count the
// subquery levels too: at nesting n, a reference of depth d leaves the
// relation when d > n and then names the scope a direct reference of depth
// d-n would name. Deeper references stay inside the relation.
func (builder *QueryBuilder) normalizeDependentDerivedTable(root int32, ctx *BindContext) error {
	type relationNode struct {
		id      int32
		nesting int32
	}
	refs := make(map[*plan.CorrColRef]int32)
	pending := []relationNode{{id: root}}
	seen := make(map[int32]bool)
	for len(pending) > 0 {
		current := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if seen[current.id] {
			continue
		}
		seen[current.id] = true
		if current.id < 0 || int(current.id) >= len(builder.qry.Nodes) || builder.qry.Nodes[current.id] == nil {
			return moerr.NewInternalErrorf(builder.GetContext(), "derived relation has no node %d", current.id)
		}
		n := builder.qry.Nodes[current.id]
		if err := plan.VisitExpressionsInOwner(n, func(e *plan.Expr) error {
			return plan.VisitExprTree(e, func(e *plan.Expr) error {
				if sub := e.GetSub(); sub != nil {
					pending = append(pending, relationNode{id: sub.NodeId, nesting: current.nesting + 1})
					return nil
				}
				corr := e.GetCorr()
				if corr == nil {
					return nil
				}
				if _, same := ctx.bindingByTag[corr.RelPos]; same {
					return moerr.NewNYI(builder.GetContext(), "correlated subquery in FROM clause")
				}
				found := ancestorOwnsCorrelation(ctx, corr)
				if !found && current.nesting > 0 && corr.Depth <= current.nesting {
					return nil // bound inside the relation
				}
				if !found || corr.Depth-current.nesting < 1 {
					return moerr.NewNYI(builder.GetContext(), "correlated subquery in FROM clause")
				}
				refs[corr] = current.nesting
				return nil
			})
		}); err != nil {
			return err
		}
		for _, child := range n.Children {
			pending = append(pending, relationNode{id: child, nesting: current.nesting})
		}
		for _, step := range n.SourceStep {
			pending = append(pending, relationNode{id: builder.qry.Steps[step], nesting: current.nesting})
		}
	}
	if len(refs) == 0 {
		return moerr.NewInternalError(builder.GetContext(), "derived correlation has no capture")
	}
	for corr, nesting := range refs {
		if ctx.binder != nil && corr.Depth-nesting > 1 {
			corr.Depth--
		}
	}
	ctx.isCorrelated = true
	if builder.dependentRelations == nil {
		builder.dependentRelations = make(map[int32]bool)
	}
	builder.dependentRelations[root] = true
	return nil
}

// ancestorOwnsCorrelation reports whether a context above ctx binds the
// reference: a FROM binding, or a grouping, aggregate or output column of its
// query block (an outer GROUP BY key binds to the group tag).
func ancestorOwnsCorrelation(ctx *BindContext, corr *plan.CorrColRef) bool {
	for ancestor := ctx.parent; ancestor != nil; ancestor = ancestor.parent {
		if _, ok := ancestor.bindingByTag[corr.RelPos]; ok {
			return true
		}
		if corr.RelPos > 0 && (corr.RelPos == ancestor.groupTag || corr.RelPos == ancestor.aggregateTag ||
			corr.RelPos == ancestor.projectTag || corr.RelPos == ancestor.resultTag) {
			return true
		}
	}
	return false
}

func (builder *QueryBuilder) bindDependentJoinCondition(e *plan.Expr) (*plan.Expr, error) {
	return builder.bindGuardedSubqueries(e, true, guardedSubqueryScope{})
}

type guardedSubqueryScope struct {
	memo map[int32]*plan.Expr
	// Only a SET guard that introduced dependent execution may carry the
	// update's statement owner through a comparison operand.
	updateCtx *BindContext
	outerID   int32
}

// Bind subqueries in conditionally demanded expressions as dependent calls.
// With guarded=false, the expression itself is demanded, but a later argument
// of a short-circuit function may still be skipped.
// A comparison operand or omitted UDF argument shares one memo across
// the condition and result arm of each lowered IFNULL.
func (builder *QueryBuilder) bindGuardedSubqueries(e *plan.Expr, guarded bool, scope guardedSubqueryScope) (bound *plan.Expr, err error) {
	if e == nil {
		return nil, nil
	}
	if memo := scope.memo; memo != nil && e.AuxId < 0 {
		id := e.AuxId
		if previous, ok := memo[id]; ok {
			return DeepCopyExpr(previous), nil
		}
		defer func() {
			if err == nil {
				bound.AuxId = id
				memo[id] = DeepCopyExpr(bound)
			}
		}()
	}
	if sub := e.GetSub(); sub != nil {
		var statementOwner *BindContext
		if ctx := scope.updateCtx; ctx != nil {
			required, err := builder.subqueryInvocationRequired(scope.outerID, sub, ctx, false, guarded)
			if err != nil {
				return nil, err
			}
			if required {
				// A pre-existing invocation cannot capture an outer CTE.
				// Scope is passed by value so sibling readers keep their owner.
				scope.updateCtx = nil
			} else {
				statementOwner = ctx.queryBlockOwner
			}
		}
		if sub.Child != nil {
			sub.Child, err = builder.bindGuardedSubqueries(sub.Child, guarded, scope)
			if err != nil {
				return nil, err
			}
		}
		if guarded {
			bound, err = builder.bindDependentSubquery(sub, statementOwner)
			if err == nil && scope.memo != nil {
				bound.PreparedNumeric = copyPreparedNumericMetadata(e.PreparedNumeric)
			}
			return bound, err
		}
		return e, nil
	}
	if f := e.GetF(); f != nil {
		for i, arg := range f.Args {
			childGuarded := guarded || i > 0 && conditionallyEvaluatesScalarArgument(f.Func)
			next, err := builder.bindGuardedSubqueries(arg, childGuarded, scope)
			if err != nil {
				return nil, err
			}
			f.Args[i] = next
		}
	}
	if list := e.GetList(); list != nil {
		for i, arg := range list.List {
			next, err := builder.bindGuardedSubqueries(arg, guarded, scope)
			if err != nil {
				return nil, err
			}
			list.List[i] = next
		}
	}
	return e, nil
}

// Prove the legacy null-rejected scalar aggregate before its pull-up mutates
// any predicate. General parameter execution is reserved for the complement.
func (builder *QueryBuilder) legacyDeepScalarAggregateSafe(sub *plan.SubqueryRef, nullRejected bool) bool {
	ctx := builder.ctxByNode[sub.NodeId]
	if sub.Typ != plan.SubqueryRef_SCALAR || !nullRejected || ctx == nil ||
		!ctx.hasSingleRow || len(ctx.groups) != 0 || len(ctx.aggregates) == 0 ||
		!scalarAggregateResultReturnsNullOnEmpty(ctx) ||
		!builder.scalarAggregatePlanSupportsDeepCorrelation(sub.NodeId, ctx.aggregateTag) {
		return false
	}
	var predicates []*plan.Expr
	aggregates := 0
	id := sub.NodeId
	for range builder.qry.Nodes {
		if id < 0 || int(id) >= len(builder.qry.Nodes) || builder.dependentRelations[id] {
			return false
		}
		n := builder.qry.Nodes[id]
		if n == nil || n.Limit != nil || n.Offset != nil || n.RankOption != nil || len(n.SourceStep) != 0 {
			return false
		}
		allowed := make(map[*plan.CorrColRef]bool)
		if n.NodeType == plan.Node_FILTER {
			for _, predicate := range n.FilterList {
				if !hasCorrCol(predicate) {
					continue
				}
				inner := exprHasColRef(predicate) || containsVolatileFunction(predicate)
				valid := true
				_ = plan.VisitExprTree(predicate, func(e *plan.Expr) error {
					if corr := e.GetCorr(); corr != nil {
						valid = valid && corr.Depth > 0 && (corr.Depth <= 2 || !inner)
						allowed[corr] = true
					}
					return nil
				})
				if !valid {
					return false
				}
				copy := DeepCopyExpr(predicate)
				_ = plan.VisitExprTree(copy, func(e *plan.Expr) error {
					if corr := e.GetCorr(); corr != nil {
						corr.Depth = 1
					}
					return nil
				})
				predicates = append(predicates, copy)
			}
		}
		valid := true
		_ = plan.VisitExpressionsInOwner(n, func(root *plan.Expr) error {
			return plan.VisitExprTree(root, func(e *plan.Expr) error {
				valid = valid && e.GetSub() == nil && e.GetDependent() == nil && (e.GetCorr() == nil || allowed[e.GetCorr()])
				return nil
			})
		})
		if !valid {
			return false
		}
		switch n.NodeType {
		case plan.Node_AGG:
			aggregates++
			if aggregates > 1 || len(n.GroupBy) != 0 {
				return false
			}
		case plan.Node_PROJECT, plan.Node_FILTER:
		case plan.Node_TABLE_SCAN, plan.Node_VALUE_SCAN:
			_, equality := correlatedPaginationPartitionKeys(splitPlanConjunctions(predicates))
			return aggregates == 1 && equality
		default:
			return false
		}
		if len(n.Children) != 1 {
			return false
		}
		id = n.Children[0]
	}
	return false
}
