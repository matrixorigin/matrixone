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
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/objectkey"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

const (
	viewCheckFailedAssertType       = "view_check_failed"
	viewCheckFailedIgnoreAssertType = "view_check_failed_ignore"
	maxUpdatableViewDepth           = 64
)

func isInternalViewCheckAssertType(s string) bool {
	return strings.EqualFold(s, viewCheckFailedAssertType) ||
		strings.EqualFold(s, viewCheckFailedIgnoreAssertType)
}

func newViewBaseRowColRef(colName string) *tree.UnresolvedName {
	u := tree.NewUnresolvedName(tree.NewCStr(colName, 1))
	u.ViewBaseRow = true
	return u
}

func viewLookupKey(name string, lower int64) string {
	if lower != 0 {
		return sqlcompat.ToLower(name)
	}
	return name
}

func (b *baseBinder) guardPublicThreeArgAssert(
	expr *plan.Expr,
) (*plan.Expr, error) {
	f := expr.GetF()
	if f == nil || len(f.Args) != 3 {
		return expr, nil
	}
	ctx := b.GetContext()
	if lit := f.Args[2].GetLit(); lit != nil {
		if lit.Isnull {
			return expr, nil
		}
		if isInternalViewCheckAssertType(lit.GetSval()) {
			return nil, moerr.NewNotSupportedf(ctx, "internal assert error type '%s'", strings.ToLower(lit.GetSval()))
		}
		f.Args[2] = makePlan2StringConstExprWithType(function.PublicAssertErrorTypePrefix + lit.GetSval())
		return expr, nil
	}
	if b.builder != nil && b.builder.compCtx != nil && b.builder.compCtx.GetProcess() != nil && !hasSubquery(f.Args[2]) {
		if folded, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(f.Args[2]), b.builder.compCtx.GetProcess(), false, true); err == nil && folded != nil {
			if lit := folded.GetLit(); lit != nil && !lit.Isnull && isInternalViewCheckAssertType(lit.GetSval()) {
				return nil, moerr.NewNotSupportedf(ctx, "internal assert error type '%s'", strings.ToLower(lit.GetSval()))
			}
		}
	}

	// Tag public 3-arg ASSERT calls injectively with a single evaluation of
	// f.Args[2]. The runtime executor strips one prefix and blocks only the
	// exact internal "view_check_failed" discriminator while leaving all other
	// discriminators and NULL propagation completely untouched.
	tagged, err := BindFuncExprImplByPlanExpr(ctx, "concat", []*plan.Expr{
		makePlan2StringConstExprWithType(function.PublicAssertErrorTypePrefix),
		f.Args[2],
	})
	if err != nil {
		return nil, err
	}
	f.Args[2] = tagged
	return expr, nil
}

type exprModeRequirement uint8

const (
	exprReqLegacyEpoch exprModeRequirement = 1 << iota
	exprReqFreshEpoch
	exprReqLegacyIntegerCast
	exprReqFreshIntegerCast
	exprReqIncompatible
)

type viewColumnMapping struct {
	viewCol       string
	viewColOrigin string
	baseCol       string
	baseExpr      tree.Expr
	explicitName  bool
	modeReq       exprModeRequirement
}

type viewLayerWhereSpec struct {
	predicate   tree.Expr
	defaultDB   string
	bindingMode viewBindingMode
	originViews []string
	directView  string
}

type viewCheckSpec struct {
	targetDB      string
	targetView    string
	predicate     tree.Expr
	viewDefaultDB string
	bindingMode   viewBindingMode
	hasSubquery   bool
	originViews   []string
	directView    string
}

type resolvedUpdatableView struct {
	viewDB                 string
	viewName               string
	baseDB                 string
	baseName               string
	baseObjRef             *plan.ObjectRef
	baseTableDef           *plan.TableDef
	cols                   []viewColumnMapping
	colMap                 map[string]viewColumnMapping
	hasDerivedCol          bool
	hasDuplicateBaseCol    bool
	hasMissingRequiredBase bool
	hasAnyUpdatableCol     bool
	layerPredicates        []viewLayerWhereSpec
	checkSpecs             []viewCheckSpec
	viewDependencyKeys     []string
	catalogDeps            []*plan.ObjectRef
	originViews            []string
	directView             string
}

type viewDMLRole struct {
	alias    string
	aliasKey string
	tblID    uint64
	isView   bool
	rv       *resolvedUpdatableView
}

type viewDMLPlanContext struct {
	isViewDML           bool
	isInsertOrRepl      bool
	lower               int64
	sourceEndNodeID     int32
	singleInsertTarget  *resolvedUpdatableView
	allViews            []*resolvedUpdatableView
	targetsByAlias      map[string]*resolvedUpdatableView
	directTargetAliases map[string]struct{}
	writeRoles          []viewDMLRole
}

func newViewDMLPlanContext(isInsertOrRepl bool, lower int64) *viewDMLPlanContext {
	return &viewDMLPlanContext{
		isViewDML:           true,
		isInsertOrRepl:      isInsertOrRepl,
		lower:               lower,
		targetsByAlias:      make(map[string]*resolvedUpdatableView),
		directTargetAliases: make(map[string]struct{}),
	}
}

func (vctx *viewDMLPlanContext) addViewTarget(alias string, rv *resolvedUpdatableView) {
	if vctx == nil || rv == nil {
		return
	}
	vctx.allViews = append(vctx.allViews, rv)
	if vctx.isInsertOrRepl {
		vctx.singleInsertTarget = rv
	}
	key := viewLookupKey(alias, vctx.lower)
	if alias != "" {
		vctx.targetsByAlias[key] = rv
	}
	var tblID uint64
	if rv.baseTableDef != nil {
		tblID = rv.baseTableDef.TblId
	}
	vctx.writeRoles = append(vctx.writeRoles, viewDMLRole{
		alias:    alias,
		aliasKey: key,
		tblID:    tblID,
		isView:   true,
		rv:       rv,
	})
}

func (vctx *viewDMLPlanContext) addDirectTarget(alias string, tblID uint64) {
	if vctx == nil {
		return
	}
	key := viewLookupKey(alias, vctx.lower)
	if alias != "" {
		vctx.directTargetAliases[key] = struct{}{}
	}
	vctx.writeRoles = append(vctx.writeRoles, viewDMLRole{
		alias:    alias,
		aliasKey: key,
		tblID:    tblID,
		isView:   false,
	})
}

func (vctx *viewDMLPlanContext) targetForAlias(alias string) *resolvedUpdatableView {
	if vctx == nil || alias == "" {
		return nil
	}
	return vctx.targetsByAlias[viewLookupKey(alias, vctx.lower)]
}

func (vctx *viewDMLPlanContext) targetForCheck(alias string, tblID uint64) *resolvedUpdatableView {
	if vctx == nil {
		return nil
	}
	if vctx.isInsertOrRepl {
		if vctx.singleInsertTarget != nil && vctx.singleInsertTarget.baseTableDef != nil &&
			vctx.singleInsertTarget.baseTableDef.TblId == tblID {
			return vctx.singleInsertTarget
		}
		return nil
	}
	if alias != "" {
		key := viewLookupKey(alias, vctx.lower)
		if _, isDirect := vctx.directTargetAliases[key]; isDirect {
			return nil
		}
		if rv, ok := vctx.targetsByAlias[key]; ok {
			return rv
		}
	}
	return nil
}

func (vctx *viewDMLPlanContext) hasWhereFilters() bool {
	if vctx == nil {
		return false
	}
	for _, rv := range vctx.allViews {
		if len(rv.layerPredicates) > 0 {
			return true
		}
	}
	return false
}

func (vctx *viewDMLPlanContext) writeTargetViewForNode(alias string, tblID uint64) *resolvedUpdatableView {
	if vctx == nil {
		return nil
	}
	if vctx.isInsertOrRepl {
		if vctx.singleInsertTarget != nil && vctx.singleInsertTarget.baseTableDef != nil &&
			vctx.singleInsertTarget.baseTableDef.TblId == tblID {
			return vctx.singleInsertTarget
		}
		return nil
	}
	// Check whether multiple logical write roles share this physical table ID
	// (e.g. repeated-target UPDATE consolidating a direct table and a view).
	var viewRoleCount, directRoleCount int
	var firstViewRole *resolvedUpdatableView
	for _, r := range vctx.writeRoles {
		if r.tblID != tblID {
			continue
		}
		if r.isView {
			viewRoleCount++
			if firstViewRole == nil {
				firstViewRole = r.rv
			}
		} else {
			directRoleCount++
		}
	}
	// When a direct-table write role shares the physical writer with a view role,
	// keep the consolidated write node untagged so direct-table write privileges
	// are enforced while each view role's TABLE_SCAN enforces its own view chain.
	if directRoleCount > 0 && viewRoleCount > 0 && alias != "" {
		if _, isDirect := vctx.directTargetAliases[viewLookupKey(alias, vctx.lower)]; isDirect {
			return nil
		}
		// Repeated UPDATE consolidates all roles for tblID onto first.tableDef's writer.
		return nil
	}
	if alias != "" {
		key := viewLookupKey(alias, vctx.lower)
		if _, isDirect := vctx.directTargetAliases[key]; isDirect {
			return nil
		}
		if rv, ok := vctx.targetsByAlias[key]; ok {
			return rv
		}
		return nil
	}
	if directRoleCount == 0 && viewRoleCount > 0 {
		return firstViewRole
	}
	return nil
}

func (builder *QueryBuilder) hasViewCheckOptions(tableDef *TableDef, targetAlias string) bool {
	if builder == nil || builder.viewDMLCtx == nil || tableDef == nil {
		return false
	}
	rv := builder.viewDMLCtx.targetForCheck(targetAlias, tableDef.TblId)
	return rv != nil && len(rv.checkSpecs) > 0
}

func (builder *QueryBuilder) viewCheckSpecsForTarget(tableDef *TableDef, targetAlias string) []viewCheckSpec {
	if builder == nil || builder.viewDMLCtx == nil || tableDef == nil {
		return nil
	}
	rv := builder.viewDMLCtx.targetForCheck(targetAlias, tableDef.TblId)
	if rv == nil {
		return nil
	}
	return rv.checkSpecs
}

func (builder *QueryBuilder) scalarViewCheckSpecsForTarget(tableDef *TableDef, targetAlias string) []viewCheckSpec {
	specs := builder.viewCheckSpecsForTarget(tableDef, targetAlias)
	if len(specs) == 0 {
		return nil
	}
	out := make([]viewCheckSpec, 0, len(specs))
	for _, s := range specs {
		if !s.hasSubquery {
			out = append(out, s)
		}
	}
	return out
}

func (builder *QueryBuilder) subqueryViewCheckSpecsForTarget(tableDef *TableDef, targetAlias string) []viewCheckSpec {
	specs := builder.viewCheckSpecsForTarget(tableDef, targetAlias)
	if len(specs) == 0 {
		return nil
	}
	out := make([]viewCheckSpec, 0, len(specs))
	for _, s := range specs {
		if s.hasSubquery {
			out = append(out, s)
		}
	}
	return out
}

func (builder *QueryBuilder) hasSubqueryViewCheckOptions(tableDef *TableDef, targetAlias string) bool {
	return len(builder.subqueryViewCheckSpecsForTarget(tableDef, targetAlias)) > 0
}

func validSnapshotOf(ctx CompilerContext) *Snapshot {
	if s := ctx.GetSnapshot(); IsSnapshotValid(s) {
		return s
	}
	return nil
}

func isViewSystemDatabase(db string) bool {
	switch sqlcompat.ToLower(db) {
	case catalog.MO_CATALOG, "information_schema", "system", "system_metrics", "mysql", "mo_task", "mo_debug", "performance_schema":
		return true
	default:
		return false
	}
}

func nonUpdatableViewErr(ctx context.Context, viewName, op string) error {
	if op == "INSERT" || op == "REPLACE" {
		return moerr.NewNonInsertableTable(ctx, viewName, op)
	}
	return moerr.NewNonUpdatableTable(ctx, viewName, op)
}

func unwrapParenSelectWithOuterChecks(s *tree.Select) (*tree.SelectClause, bool) {
	cur := s
	for cur != nil {
		if cur.With != nil || cur.Limit != nil {
			return nil, false
		}
		switch impl := cur.Select.(type) {
		case *tree.ParenSelect:
			cur = impl.Select
		case *tree.SelectClause:
			return impl, true
		default:
			return nil, false
		}
	}
	return nil, false
}

func isSimpleViewTableSource(tbl tree.TableExpr) (*tree.TableName, string, bool) {
	var alias string
	cur := tbl
	for {
		switch t := cur.(type) {
		case *tree.JoinTableExpr:
			if t.Right != nil || t.Cond != nil {
				return nil, "", false
			}
			cur = t.Left
		case *tree.ParenTableExpr:
			cur = t.Expr
		case *tree.AliasedTableExpr:
			if len(t.As.Cols) > 0 {
				return nil, "", false
			}
			if t.As.Alias != "" {
				alias = string(t.As.Alias)
			}
			cur = t.Expr
		case *tree.TableName:
			if t.AtTsExpr != nil || t.IcebergRef != nil {
				return nil, "", false
			}
			return t, alias, true
		default:
			return nil, "", false
		}
	}
}

func viewTableDefIsView(def *plan.TableDef) bool {
	return def != nil && (def.TableType == catalog.SystemViewRel || def.ViewSql != nil)
}

func visibleColsOfTableDef(def *plan.TableDef) []*plan.ColDef {
	if def == nil {
		return nil
	}
	cols := make([]*plan.ColDef, 0, len(def.Cols))
	for _, col := range def.Cols {
		if col == nil || col.Hidden {
			continue
		}
		cols = append(cols, col)
	}
	return cols
}

func funcExprLowerName(fn *tree.FuncExpr) string {
	if fn == nil {
		return ""
	}
	if fn.FuncName != nil {
		return sqlcompat.ToLower(fn.FuncName.Compare())
	}
	if ref, ok := fn.Func.FunctionReference.(*tree.UnresolvedName); ok && ref != nil {
		return sqlcompat.ToLower(ref.ColName())
	}
	return ""
}

func rewriteTreeExpr(
	e tree.Expr,
	visit func(tree.Expr) (tree.Expr, bool, error),
) (tree.Expr, error) {
	if e == nil {
		return nil, nil
	}
	repl, skip, err := visit(e)
	if err != nil || skip {
		return repl, err
	}
	switch n := repl.(type) {
	case *tree.ParenExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.UnaryExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.NotExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.IsNullExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.IsNotNullExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.IsUnknownExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.IsNotUnknownExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.IsTrueExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.IsNotTrueExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.IsFalseExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.IsNotFalseExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.CastExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.BitCastExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.IntervalExpr:
		n.Expr, err = rewriteTreeExpr(n.Expr, visit)
	case *tree.BinaryExpr:
		if n.Left, err = rewriteTreeExpr(n.Left, visit); err == nil {
			n.Right, err = rewriteTreeExpr(n.Right, visit)
		}
	case *tree.ComparisonExpr:
		if n.Left, err = rewriteTreeExpr(n.Left, visit); err == nil {
			if n.Right, err = rewriteTreeExpr(n.Right, visit); err == nil {
				n.Escape, err = rewriteTreeExpr(n.Escape, visit)
			}
		}
	case *tree.AndExpr:
		if n.Left, err = rewriteTreeExpr(n.Left, visit); err == nil {
			n.Right, err = rewriteTreeExpr(n.Right, visit)
		}
	case *tree.OrExpr:
		if n.Left, err = rewriteTreeExpr(n.Left, visit); err == nil {
			n.Right, err = rewriteTreeExpr(n.Right, visit)
		}
	case *tree.XorExpr:
		if n.Left, err = rewriteTreeExpr(n.Left, visit); err == nil {
			n.Right, err = rewriteTreeExpr(n.Right, visit)
		}
	case *tree.SerialExtractExpr:
		if n.SerialExpr, err = rewriteTreeExpr(n.SerialExpr, visit); err == nil {
			n.IndexExpr, err = rewriteTreeExpr(n.IndexExpr, visit)
		}
	case *tree.RangeCond:
		if n.Left, err = rewriteTreeExpr(n.Left, visit); err == nil {
			if n.From, err = rewriteTreeExpr(n.From, visit); err == nil {
				n.To, err = rewriteTreeExpr(n.To, visit)
			}
		}
	case *tree.FuncExpr:
		for i := range n.Exprs {
			if n.Exprs[i], err = rewriteTreeExpr(n.Exprs[i], visit); err != nil {
				return nil, err
			}
		}
		for i := range n.OrderBy {
			if n.OrderBy[i] != nil {
				if n.OrderBy[i].Expr, err = rewriteTreeExpr(n.OrderBy[i].Expr, visit); err != nil {
					return nil, err
				}
			}
		}
		if n.WindowSpec != nil {
			for i := range n.WindowSpec.PartitionBy {
				if n.WindowSpec.PartitionBy[i], err = rewriteTreeExpr(n.WindowSpec.PartitionBy[i], visit); err != nil {
					return nil, err
				}
			}
			for i := range n.WindowSpec.OrderBy {
				if n.WindowSpec.OrderBy[i] != nil {
					if n.WindowSpec.OrderBy[i].Expr, err = rewriteTreeExpr(n.WindowSpec.OrderBy[i].Expr, visit); err != nil {
						return nil, err
					}
				}
			}
			if n.WindowSpec.Frame != nil {
				if n.WindowSpec.Frame.Start != nil {
					if n.WindowSpec.Frame.Start.Expr, err = rewriteTreeExpr(n.WindowSpec.Frame.Start.Expr, visit); err != nil {
						return nil, err
					}
				}
				if n.WindowSpec.Frame.End != nil {
					if n.WindowSpec.Frame.End.Expr, err = rewriteTreeExpr(n.WindowSpec.Frame.End.Expr, visit); err != nil {
						return nil, err
					}
				}
			}
		}
	case *tree.Tuple:
		for i := range n.Exprs {
			if n.Exprs[i], err = rewriteTreeExpr(n.Exprs[i], visit); err != nil {
				return nil, err
			}
		}
	case *tree.ExprList:
		for i := range n.Exprs {
			if n.Exprs[i], err = rewriteTreeExpr(n.Exprs[i], visit); err != nil {
				return nil, err
			}
		}
	case *tree.CaseExpr:
		if n.Expr, err = rewriteTreeExpr(n.Expr, visit); err != nil {
			return nil, err
		}
		for _, w := range n.Whens {
			if w != nil {
				if w.Cond, err = rewriteTreeExpr(w.Cond, visit); err != nil {
					return nil, err
				}
				if w.Val, err = rewriteTreeExpr(w.Val, visit); err != nil {
					return nil, err
				}
			}
		}
		n.Else, err = rewriteTreeExpr(n.Else, visit)
	case *tree.FullTextMatchExpr:
		n.Pattern, err = rewriteTreeExpr(n.Pattern, visit)
	}
	return repl, err
}

func exprDirectModeReq(e tree.Expr, mode viewBindingMode) exprModeRequirement {
	var req exprModeRequirement
	_, _ = rewriteTreeExpr(e, func(node tree.Expr) (tree.Expr, bool, error) {
		switch n := node.(type) {
		case *tree.CastExpr:
			if mode.legacyIntegerCast {
				req |= exprReqLegacyIntegerCast
			} else {
				req |= exprReqFreshIntegerCast
			}
		case *tree.FuncExpr:
			name := funcExprLowerName(n)
			if name == "unix_timestamp" || name == "from_unixtime" {
				if mode.legacyEpoch {
					req |= exprReqLegacyEpoch
				} else {
					req |= exprReqFreshEpoch
				}
			} else if name == "cast" || name == "convert" {
				if mode.legacyIntegerCast {
					req |= exprReqLegacyIntegerCast
				} else {
					req |= exprReqFreshIntegerCast
				}
			}
		}
		return node, false, nil
	})
	return req
}

func modeCompatible(req exprModeRequirement, target viewBindingMode) bool {
	if req&exprReqIncompatible != 0 {
		return false
	}
	if req&exprReqLegacyEpoch != 0 && !target.legacyEpoch {
		return false
	}
	if req&exprReqFreshEpoch != 0 && target.legacyEpoch {
		return false
	}
	if req&exprReqLegacyIntegerCast != 0 && !target.legacyIntegerCast {
		return false
	}
	if req&exprReqFreshIntegerCast != 0 && target.legacyIntegerCast {
		return false
	}
	return true
}

func exprHasForbiddenConstruct(e tree.Expr, allowSubquery bool) bool {
	found := false
	_, _ = rewriteTreeExpr(e, func(node tree.Expr) (tree.Expr, bool, error) {
		if found {
			return node, true, nil
		}
		switch n := node.(type) {
		case *tree.SampleExpr:
			found = true
			return node, true, nil
		case *tree.Subquery:
			if !allowSubquery {
				found = true
			}
			return node, true, nil
		case *tree.FuncExpr:
			if n.WindowSpec != nil {
				found = true
				return node, true, nil
			}
			if name := funcExprLowerName(n); name != "" &&
				(function.GetFunctionIsAggregateByName(name) || function.GetFunctionIsWinFunByName(name)) {
				found = true
				return node, true, nil
			}
		}
		return node, false, nil
	})
	return found
}

func exprHasSubquery(e tree.Expr) bool {
	return exprHasForbiddenConstruct(e, false)
}

func collectSubqueriesInExpr(e tree.Expr, out *[]*tree.Subquery) {
	_, _ = rewriteTreeExpr(e, func(node tree.Expr) (tree.Expr, bool, error) {
		if sub, ok := node.(*tree.Subquery); ok {
			*out = append(*out, sub)
			return node, true, nil
		}
		return node, false, nil
	})
}

func collectTableNamesInSelectStmt(stmt tree.SelectStatement, ctes map[string]bool, out *[]*tree.TableName) {
	if stmt == nil {
		return
	}
	switch s := stmt.(type) {
	case *tree.Select:
		localCTEs := ctes
		if s.With != nil && len(s.With.CTEs) > 0 {
			localCTEs = make(map[string]bool, len(ctes)+len(s.With.CTEs))
			for k, v := range ctes {
				localCTEs[k] = v
			}
			for _, cte := range s.With.CTEs {
				if cte != nil {
					localCTEs[sqlcompat.ToLower(string(cte.Name.Alias))] = true
					if sub, ok := cte.Stmt.(tree.SelectStatement); ok {
						collectTableNamesInSelectStmt(sub, localCTEs, out)
					}
				}
			}
		}
		collectTableNamesInSelectStmt(s.Select, localCTEs, out)
		for _, ob := range s.OrderBy {
			if ob != nil {
				var subs []*tree.Subquery
				collectSubqueriesInExpr(ob.Expr, &subs)
				for _, sub := range subs {
					collectTableNamesInSelectStmt(sub.Select, localCTEs, out)
				}
			}
		}
		if s.Limit != nil {
			var subs []*tree.Subquery
			collectSubqueriesInExpr(s.Limit.Offset, &subs)
			collectSubqueriesInExpr(s.Limit.Count, &subs)
			for _, sub := range subs {
				collectTableNamesInSelectStmt(sub.Select, localCTEs, out)
			}
		}
	case *tree.ParenSelect:
		collectTableNamesInSelectStmt(s.Select, ctes, out)
	case *tree.UnionClause:
		collectTableNamesInSelectStmt(s.Left, ctes, out)
		collectTableNamesInSelectStmt(s.Right, ctes, out)
	case *tree.SelectClause:
		if s.From != nil {
			for _, tbl := range s.From.Tables {
				collectTableNamesInTableExpr(tbl, ctes, out)
			}
		}
		var subs []*tree.Subquery
		for _, se := range s.Exprs {
			collectSubqueriesInExpr(se.Expr, &subs)
		}
		if s.Where != nil {
			collectSubqueriesInExpr(s.Where.Expr, &subs)
		}
		if s.Having != nil {
			collectSubqueriesInExpr(s.Having.Expr, &subs)
		}
		if s.GroupBy != nil {
			for _, g := range s.GroupBy.GroupByExprsList {
				for _, ge := range g {
					collectSubqueriesInExpr(ge, &subs)
				}
			}
			for _, ge := range s.GroupBy.GroupingSet {
				collectSubqueriesInExpr(ge, &subs)
			}
		}
		for _, sub := range subs {
			collectTableNamesInSelectStmt(sub.Select, ctes, out)
		}
	}
}

func collectTableNamesInTableExpr(tbl tree.TableExpr, ctes map[string]bool, out *[]*tree.TableName) {
	if tbl == nil {
		return
	}
	switch t := tbl.(type) {
	case *tree.TableName:
		if t.SchemaName == "" && ctes[sqlcompat.ToLower(string(t.ObjectName))] {
			return
		}
		*out = append(*out, t)
	case *tree.AliasedTableExpr:
		collectTableNamesInTableExpr(t.Expr, ctes, out)
	case *tree.ParenTableExpr:
		collectTableNamesInTableExpr(t.Expr, ctes, out)
	case *tree.JoinTableExpr:
		collectTableNamesInTableExpr(t.Left, ctes, out)
		collectTableNamesInTableExpr(t.Right, ctes, out)
		if on, ok := t.Cond.(*tree.OnJoinCond); ok && on != nil {
			var subs []*tree.Subquery
			collectSubqueriesInExpr(on.Expr, &subs)
			for _, sub := range subs {
				collectTableNamesInSelectStmt(sub.Select, ctes, out)
			}
		}
	case *tree.ApplyTableExpr:
		collectTableNamesInTableExpr(t.Left, ctes, out)
		collectTableNamesInTableExpr(t.Right, ctes, out)
	case *tree.Select:
		collectTableNamesInSelectStmt(t, ctes, out)
	case *tree.ParenSelect:
		collectTableNamesInSelectStmt(t.Select, ctes, out)
	}
}

func parseStoredViewDefinition(ctx CompilerContext, tableDef *plan.TableDef) (*tree.CreateView, ViewData, error) {
	var viewData ViewData
	viewDefString := tableDef.GetViewSql().GetView()
	if viewDefString == "" {
		return nil, viewData, moerr.NewParseError(ctx.GetContext(), "empty view definition")
	}
	if err := json.Unmarshal([]byte(viewDefString), &viewData); err != nil {
		return nil, viewData, err
	}
	parserSQLMode := legacyViewParserSQLMode
	if viewData.SQLMode != nil {
		parserSQLMode = *viewData.SQLMode
	}
	lower := ctx.GetLowerCaseTableNames()
	stmts, err := mysql.ParseWithSQLMode(ctx.GetContext(), viewData.Stmt, lower, parserSQLMode)
	if err != nil {
		return nil, viewData, err
	}
	if len(stmts) == 0 {
		return nil, viewData, moerr.NewParseError(ctx.GetContext(), "can not get a unique view statement")
	}
	// Clone the first statement so we can safely free all pooled AST nodes.
	var cv *tree.CreateView
	switch st := stmts[0].(type) {
	case *tree.CreateView:
		cv = cloneTreeNode(st)
	case *tree.AlterView:
		av := cloneTreeNode(st)
		cv = &tree.CreateView{
			Name:        av.Name,
			ColNames:    av.ColNames,
			AsSource:    av.AsSource,
			CheckOption: av.CheckOption,
			Algorithm:   av.Algorithm,
		}
	default:
		for _, s := range stmts {
			s.Free()
		}
		return nil, viewData, moerr.NewParseError(ctx.GetContext(), "can not get view statement")
	}
	for _, s := range stmts {
		s.Free()
	}
	return cv, viewData, nil
}

func subqueryReferencesTargetTable(
	ctx CompilerContext,
	whereExpr tree.Expr,
	defaultDB string,
	snapshot *Snapshot,
	baseDB, baseName string,
	baseTblID uint64,
) bool {
	var subs []*tree.Subquery
	collectSubqueriesInExpr(whereExpr, &subs)
	if len(subs) == 0 {
		return false
	}
	visited := make(map[string]bool)
	var checkTables func(stmt tree.SelectStatement, curDefaultDB string) bool
	checkTables = func(stmt tree.SelectStatement, curDefaultDB string) bool {
		var tbls []*tree.TableName
		collectTableNamesInSelectStmt(stmt, nil, &tbls)
		for _, tbl := range tbls {
			schema := string(tbl.SchemaName)
			name := string(tbl.ObjectName)
			if isImplicitValueSource(schema, name) {
				continue
			}
			if schema == "" {
				schema = curDefaultDB
			}
			if matchesBindingDatabase(schema, baseDB, ctx.GetLowerCaseTableNames()) &&
				sqlcompat.EqualFold(name, baseName) {
				return true
			}
			_, def, err := ctx.Resolve(schema, name, snapshot)
			if err != nil || def == nil {
				continue
			}
			if baseTblID != 0 && def.TblId == baseTblID {
				return true
			}
			if viewTableDefIsView(def) {
				key := objectkey.Encode(sqlcompat.ToLower(schema), sqlcompat.ToLower(name))
				if visited[key] {
					continue
				}
				visited[key] = true
				cv, vd, parseErr := parseStoredViewDefinition(ctx, def)
				if parseErr != nil || cv == nil || cv.AsSource == nil {
					continue
				}
				nextDB := vd.DefaultDatabase
				if nextDB == "" {
					nextDB = schema
				}
				if checkTables(cv.AsSource, nextDB) {
					return true
				}
			}
		}
		return false
	}
	for _, sub := range subs {
		if checkTables(sub.Select, defaultDB) {
			return true
		}
	}
	return false
}

type viewLayer struct {
	db             string
	name           string
	objRef         *plan.ObjectRef
	tableDef       *plan.TableDef
	defaultDB      string
	sourceDB       string
	sourceName     string
	sourceAlias    string
	selectClause   *tree.SelectClause
	colNames       tree.IdentifierList
	starSourceCols []string
	checkOption    string
	bindingMode    viewBindingMode
	whereOnBase    tree.Expr
	depKey         string
	privKey        string
	catalogDep     *plan.ObjectRef
	cols           []viewColumnMapping
	colMap         map[string]viewColumnMapping
	hasDerived     bool
	hasDupBaseCol  bool
}

func isUnsupportedViewBaseTable(db string, objRef *plan.ObjectRef, tableDef *plan.TableDef) bool {
	if tableDef == nil || isViewSystemDatabase(db) || (objRef != nil && objRef.PubInfo != nil) {
		return true
	}
	if tableDef.IsTemporary || tableDef.TableType == catalog.SystemTemporaryTable {
		return true
	}
	switch tableDef.TableType {
	case catalog.SystemExternalRel, catalog.SystemSourceRel, catalog.SystemSequenceRel:
		return true
	}
	return false
}

func validateSimpleViewSelect(
	algorithm string,
	sel *tree.Select,
) (*tree.SelectClause, *tree.TableName, string, bool) {
	if strings.EqualFold(algorithm, "TEMPTABLE") {
		return nil, nil, "", false
	}
	sc, ok := unwrapParenSelectWithOuterChecks(sel)
	if !ok || sc == nil {
		return nil, nil, "", false
	}
	if sc.Distinct || sc.GroupBy != nil || sc.Having != nil || len(sc.Windows) > 0 {
		return nil, nil, "", false
	}
	if sc.From == nil || len(sc.From.Tables) != 1 {
		return nil, nil, "", false
	}
	srcTbl, srcAlias, simpleFrom := isSimpleViewTableSource(sc.From.Tables[0])
	if !simpleFrom || srcTbl == nil {
		return nil, nil, "", false
	}
	if isImplicitValueSource(string(srcTbl.SchemaName), string(srcTbl.ObjectName)) {
		return nil, nil, "", false
	}
	for _, se := range sc.Exprs {
		if exprHasForbiddenConstruct(se.Expr, false) {
			return nil, nil, "", false
		}
	}
	if sc.Where != nil && exprHasForbiddenConstruct(sc.Where.Expr, true) {
		return nil, nil, "", false
	}
	return sc, srcTbl, srcAlias, true
}

func validateViewDefinitionForCheckOption(
	ctx CompilerContext,
	dbName, viewName, algorithm string,
	sel *tree.Select,
	colNames tree.IdentifierList,
	snapshot *Snapshot,
) error {
	if dbName == "" {
		dbName = ctx.DefaultDatabase()
	}
	if isViewSystemDatabase(dbName) {
		return moerr.NewViewNonUpdCheck(ctx.GetContext(), dbName, viewName)
	}
	sc, srcTbl, srcAlias, ok := validateSimpleViewSelect(algorithm, sel)
	if !ok {
		return moerr.NewViewNonUpdCheck(ctx.GetContext(), dbName, viewName)
	}
	defaultDB := ctx.DefaultDatabase()
	if defaultDB == "" {
		defaultDB = dbName
	}
	srcDB := string(srcTbl.SchemaName)
	if srcDB == "" {
		srcDB = defaultDB
	}
	srcName := string(srcTbl.ObjectName)
	objRef, tableDef, err := ctx.Resolve(srcDB, srcName, snapshot)
	if err != nil {
		return err
	}
	if tableDef == nil {
		return moerr.NewViewNonUpdCheck(ctx.GetContext(), dbName, viewName)
	}

	var baseDB, baseName string
	var baseTblID uint64
	var innerCols []viewColumnMapping
	var innerColMap map[string]viewColumnMapping
	if viewTableDefIsView(tableDef) {
		rv, err := resolveUpdatableView(ctx, srcDB, srcName, snapshot, "UPDATE")
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrNonUpdatableTable) || moerr.IsMoErrCode(err, moerr.ErrNonInsertableTable) {
				return moerr.NewViewNonUpdCheck(ctx.GetContext(), dbName, viewName)
			}
			return err
		}
		if !rv.hasAnyUpdatableCol {
			return moerr.NewViewNonUpdCheck(ctx.GetContext(), dbName, viewName)
		}
		baseDB, baseName, baseTblID = rv.baseDB, rv.baseName, rv.baseTableDef.TblId
		innerCols, innerColMap = rv.cols, rv.colMap
	} else {
		if isUnsupportedViewBaseTable(srcDB, objRef, tableDef) {
			return moerr.NewViewNonUpdCheck(ctx.GetContext(), dbName, viewName)
		}
		baseDB = srcDB
		baseName = tableDef.Name
		if baseName == "" {
			baseName = srcName
		}
		baseTblID = tableDef.TblId
		baseVisible := visibleColsOfTableDef(tableDef)
		innerCols = make([]viewColumnMapping, 0, len(baseVisible))
		innerColMap = make(map[string]viewColumnMapping, len(baseVisible))
		for _, col := range baseVisible {
			low := sqlcompat.ToLower(col.Name)
			m := viewColumnMapping{viewCol: low, viewColOrigin: col.Name, baseCol: col.Name}
			innerCols = append(innerCols, m)
			innerColMap[low] = m
		}
	}

	if sc.Where != nil && subqueryReferencesTargetTable(ctx, sc.Where.Expr, defaultDB, snapshot, baseDB, baseName, baseTblID) {
		return moerr.NewViewNonUpdCheck(ctx.GetContext(), dbName, viewName)
	}

	// MySQL requires at least one updatable column (directly mapped to a base
	// column) for a view to be updatable and accept WITH CHECK OPTION.
	srcQualifier := srcAlias
	if srcQualifier == "" {
		srcQualifier = srcName
	}
	hasUpdatableCol := false
	for _, se := range sc.Exprs {
		switch expr := se.Expr.(type) {
		case tree.UnqualifiedStar:
			for _, ic := range innerCols {
				if ic.baseCol != "" {
					hasUpdatableCol = true
					break
				}
			}
		case *tree.UnresolvedName:
			if expr.Star {
				for _, ic := range innerCols {
					if ic.baseCol != "" {
						hasUpdatableCol = true
						break
					}
				}
				continue
			}
			if expr.ExplicitCollation == "" && (expr.NumParts == 1 || matchesViewSourceQualifier(ctx, expr.TblName(), expr.DbName(), srcQualifier, srcName, srcDB, srcAlias != "")) {
				if ic, exists := innerColMap[sqlcompat.ToLower(expr.ColName())]; exists && ic.baseCol != "" {
					hasUpdatableCol = true
				}
			}
		default:
			if explicitLikeCollation(se.Expr) == "" {
				if u, isCol := unwrapParenExpr(se.Expr).(*tree.UnresolvedName); isCol && !u.Star {
					if u.NumParts == 1 || matchesViewSourceQualifier(ctx, u.TblName(), u.DbName(), srcQualifier, srcName, srcDB, srcAlias != "") {
						if ic, exists := innerColMap[sqlcompat.ToLower(u.ColName())]; exists && ic.baseCol != "" {
							hasUpdatableCol = true
						}
					}
				}
			}
		}
		if hasUpdatableCol {
			break
		}
	}
	if !hasUpdatableCol {
		return moerr.NewViewNonUpdCheck(ctx.GetContext(), dbName, viewName)
	}
	_ = colNames
	return nil
}

func resolveUpdatableView(
	ctx CompilerContext,
	dbName, viewName string,
	snapshot *Snapshot,
	op string,
) (*resolvedUpdatableView, error) {
	if dbName == "" {
		dbName = ctx.DefaultDatabase()
	}
	curDB := dbName
	curName := viewName
	outerViewName := viewName
	lower := ctx.GetLowerCaseTableNames()

	visited := make(map[string]struct{})
	var layers []viewLayer
	var baseObjRef *plan.ObjectRef
	var baseTableDef *plan.TableDef
	var baseDB, baseName string

	for {
		objRef, tableDef, err := ctx.Resolve(curDB, curName, snapshot)
		if err != nil {
			return nil, err
		}
		if tableDef == nil {
			if len(layers) == 0 {
				return nil, moerr.NewNoSuchTable(ctx.GetContext(), curDB, curName)
			}
			return nil, moerr.NewBadView(ctx.GetContext(), layers[len(layers)-1].db, layers[len(layers)-1].name)
		}

		if !viewTableDefIsView(tableDef) {
			if isUnsupportedViewBaseTable(curDB, objRef, tableDef) {
				return nil, nonUpdatableViewErr(ctx.GetContext(), outerViewName, op)
			}
			baseObjRef = objRef
			baseTableDef = tableDef
			baseDB = curDB
			baseName = tableDef.Name
			if baseName == "" {
				baseName = curName
			}
			break
		}

		if isViewSystemDatabase(curDB) || (objRef != nil && objRef.PubInfo != nil) {
			return nil, nonUpdatableViewErr(ctx.GetContext(), outerViewName, op)
		}
		if len(layers) >= maxUpdatableViewDepth {
			return nil, moerr.NewBadView(ctx.GetContext(), layers[0].db, layers[0].name)
		}

		visitKey := objectkey.Encode(viewLookupKey(curDB, lower), viewLookupKey(curName, lower))
		if _, seen := visited[visitKey]; seen {
			return nil, moerr.NewBadView(ctx.GetContext(), layers[0].db, layers[0].name)
		}
		visited[visitKey] = struct{}{}

		cv, viewData, err := parseStoredViewDefinition(ctx, tableDef)
		if err != nil {
			return nil, moerr.NewBadView(ctx.GetContext(), curDB, curName)
		}
		sc, srcTbl, srcAlias, ok := validateSimpleViewSelect(cv.Algorithm, cv.AsSource)
		if !ok {
			return nil, nonUpdatableViewErr(ctx.GetContext(), outerViewName, op)
		}
		srcSchema := string(srcTbl.SchemaName)
		srcName := string(srcTbl.ObjectName)

		viewDefaultDB := viewData.DefaultDatabase
		if viewDefaultDB == "" {
			viewDefaultDB = curDB
		}
		nextDB := srcSchema
		if nextDB == "" {
			nextDB = viewDefaultDB
		}

		checkOpt := tree.NormalizeViewCheckOption(viewData.CheckOption)
		if checkOpt == "" {
			checkOpt = tree.NormalizeViewCheckOption(cv.CheckOption)
		}
		bindingMode := viewBindingMode{
			legacyRightJoinUsingStar: !viewData.RightJoinUsingStarOrder,
			legacyIntegerCast:        !viewData.IntegerCastDiagnostics,
			legacyEpoch:              !viewData.FreshEpochSemantics,
		}

		depKey, err := FormatViewDependencyKey(curDB, curName, snapshot)
		if err != nil {
			return nil, err
		}
		privKey := depKey
		if resolver, ok := ctx.(interface {
			ResolveViewPrivilegeSnapshot(*Snapshot) (uint32, *Snapshot, error)
		}); ok {
			account, effectiveSnapshot, resolveErr := resolver.ResolveViewPrivilegeSnapshot(snapshot)
			if resolveErr != nil {
				return nil, resolveErr
			}
			privKey, err = FormatViewPrivilegeKey(curDB, curName, effectiveSnapshot, account)
			if err != nil {
				return nil, err
			}
		}

		layers = append(layers, viewLayer{
			db:             curDB,
			name:           curName,
			objRef:         objRef,
			tableDef:       tableDef,
			defaultDB:      viewDefaultDB,
			sourceDB:       nextDB,
			sourceName:     srcName,
			sourceAlias:    srcAlias,
			selectClause:   sc,
			colNames:       cv.ColNames,
			starSourceCols: viewData.StarSourceCols,
			checkOption:    checkOpt,
			bindingMode:    bindingMode,
			depKey:         depKey,
			privKey:        privKey,
			catalogDep:     prepareSchemaRefWithSnapshot(objRef, tableDef, snapshot),
		})

		curDB = nextDB
		curName = srcName
	}

	// Reject any view whose WHERE clause contains a subquery referencing the base table.
	for i := range layers {
		if layers[i].selectClause.Where != nil {
			if subqueryReferencesTargetTable(
				ctx,
				layers[i].selectClause.Where.Expr,
				layers[i].defaultDB,
				snapshot,
				baseDB,
				baseName,
				baseTableDef.TblId,
			) {
				return nil, nonUpdatableViewErr(ctx.GetContext(), outerViewName, op)
			}
		}
	}

	// Build base-table column map (non-hidden columns only), tagging every base
	// column with the unspoofable AST ViewBaseRow marker so outer references
	// inside correlated subqueries never collide with any local table alias.
	baseVisible := visibleColsOfTableDef(baseTableDef)
	innerCols := make([]viewColumnMapping, 0, len(baseVisible))
	innerColMap := make(map[string]viewColumnMapping, len(baseVisible))
	for _, col := range baseVisible {
		low := sqlcompat.ToLower(col.Name)
		m := viewColumnMapping{
			viewCol:       low,
			viewColOrigin: col.Name,
			baseCol:       col.Name,
			baseExpr:      newViewBaseRowColRef(col.Name),
			explicitName:  true,
		}
		innerCols = append(innerCols, m)
		innerColMap[low] = m
	}

	// Compose column mappings and rewrite WHERE clauses bottom-up (innermost -> outermost).
	for i := len(layers) - 1; i >= 0; i-- {
		layer := &layers[i]
		srcQualifier := layer.sourceAlias
		if srcQualifier == "" {
			srcQualifier = layer.sourceName
		}

		// Expand SELECT list using frozen creation-time columns for * / t.* so
		// additive base-table changes preserve valid frozen projections while
		// still rejecting dropped or renamed original columns.
		storedCols := visibleColsOfTableDef(layer.tableDef)
		starCount := 0
		for _, se := range layer.selectClause.Exprs {
			if viewSelectExprIsStar(se.Expr) {
				starCount++
			}
		}
		var expanded []viewColumnMapping
		for _, se := range layer.selectClause.Exprs {
			switch expr := se.Expr.(type) {
			case tree.UnqualifiedStar:
				starCols, err := expandViewLayerStar(ctx, layer, storedCols, starCount, len(expanded), innerCols, innerColMap)
				if err != nil {
					return nil, err
				}
				expanded = append(expanded, starCols...)
				continue
			case *tree.UnresolvedName:
				if expr.Star {
					tblPart, dbPart := starQualifierParts(expr)
					if !matchesViewSourceQualifier(ctx, tblPart, dbPart, srcQualifier, layer.sourceName, layer.sourceDB, layer.sourceAlias != "") {
						return nil, moerr.NewBadView(ctx.GetContext(), layer.db, layer.name)
					}
					starCols, err := expandViewLayerStar(ctx, layer, storedCols, starCount, len(expanded), innerCols, innerColMap)
					if err != nil {
						return nil, err
					}
					expanded = append(expanded, starCols...)
					continue
				}
			}

			// Check whether expression is a simple column reference.
			unwrapped := unwrapParenExpr(se.Expr)
			if u, isCol := unwrapped.(*tree.UnresolvedName); isCol && !u.Star && explicitLikeCollation(se.Expr) == "" {
				if u.NumParts > 1 {
					if !matchesViewSourceQualifier(ctx, u.TblName(), u.DbName(), srcQualifier, layer.sourceName, layer.sourceDB, layer.sourceAlias != "") {
						return nil, moerr.NewBadView(ctx.GetContext(), layer.db, layer.name)
					}
				}
				srcCol := sqlcompat.ToLower(u.ColName())
				ic, ok := innerColMap[srcCol]
				if !ok {
					return nil, moerr.NewBadView(ctx.GetContext(), layer.db, layer.name)
				}
				colOrigin := u.ColNameOrigin()
				if se.As != nil && !se.As.Empty() {
					colOrigin = se.As.Origin()
				}
				expanded = append(expanded, viewColumnMapping{
					viewCol:       sqlcompat.ToLower(colOrigin),
					viewColOrigin: colOrigin,
					baseCol:       ic.baseCol,
					baseExpr:      cloneTreeNode(ic.baseExpr),
					explicitName:  true,
					modeReq:       ic.modeReq,
				})
				continue
			}

			// Derived / computed expression in SELECT list: collect transitive
			// mode requirements without failing until a DML predicate/layer
			// actually substitutes the composed expression across a mode boundary.
			rewrittenExpr, collectedReq, err := rewriteExprWithSingleSourceMap(
				ctx,
				cloneTreeNode(se.Expr),
				srcQualifier,
				layer.sourceName,
				layer.sourceDB,
				layer.sourceAlias != "",
				layer.defaultDB,
				innerColMap,
				"",
				true,
				snapshot,
				layer.bindingMode,
				true,
			)
			if err != nil {
				if moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML) {
					return nil, err
				}
				return nil, moerr.NewBadView(ctx.GetContext(), layer.db, layer.name)
			}
			composedReq := exprDirectModeReq(se.Expr, layer.bindingMode) | collectedReq
			if !modeCompatible(composedReq, layer.bindingMode) {
				composedReq |= exprReqIncompatible
			}
			colOrigin := ""
			explicitName := false
			if se.As != nil && !se.As.Empty() {
				colOrigin = se.As.Origin()
				explicitName = true
			} else {
				colOrigin = tree.String(se.Expr, dialect.MYSQL)
			}
			expanded = append(expanded, viewColumnMapping{
				viewCol:       sqlcompat.ToLower(colOrigin),
				viewColOrigin: colOrigin,
				baseCol:       "",
				baseExpr:      rewrittenExpr,
				explicitName:  explicitName,
				modeReq:       composedReq,
			})
		}

		// Apply explicit CREATE/ALTER VIEW (col1, col2, ...) column names.
		if len(layer.colNames) > 0 {
			if len(layer.colNames) != len(expanded) {
				return nil, moerr.NewBadView(ctx.GetContext(), layer.db, layer.name)
			}
			for idx, cn := range layer.colNames {
				expanded[idx].viewColOrigin = string(cn)
				expanded[idx].viewCol = sqlcompat.ToLower(string(cn))
				expanded[idx].explicitName = true
			}
		}

		// Verify against stored catalog view schema to catch altered/mismatched underlying tables.
		if len(storedCols) > 0 {
			if len(storedCols) != len(expanded) {
				return nil, moerr.NewBadView(ctx.GetContext(), layer.db, layer.name)
			}
			for idx, sc := range storedCols {
				storedLower := sqlcompat.ToLower(sc.Name)
				if expanded[idx].explicitName {
					if storedLower != expanded[idx].viewCol {
						return nil, moerr.NewBadView(ctx.GetContext(), layer.db, layer.name)
					}
				} else {
					expanded[idx].viewCol = storedLower
					expanded[idx].viewColOrigin = sc.Name
				}
			}
		}

		layerColMap := make(map[string]viewColumnMapping, len(expanded))
		seenBaseCols := make(map[string]struct{}, len(expanded))
		for _, m := range expanded {
			if _, dupViewCol := layerColMap[m.viewCol]; dupViewCol {
				layer.hasDupBaseCol = true
			}
			layerColMap[m.viewCol] = m
			if m.baseCol == "" {
				layer.hasDerived = true
			} else {
				if _, dupBase := seenBaseCols[m.baseCol]; dupBase {
					layer.hasDupBaseCol = true
				}
				seenBaseCols[m.baseCol] = struct{}{}
			}
		}

		// Rewrite layer WHERE predicate onto ViewBaseRow-marked base expressions,
		// enforcing compatibility with this layer's persisted binding mode.
		if layer.selectClause.Where != nil && layer.selectClause.Where.Expr != nil {
			rewrittenWhere, _, err := rewriteExprWithSingleSourceMap(
				ctx,
				cloneTreeNode(layer.selectClause.Where.Expr),
				srcQualifier,
				layer.sourceName,
				layer.sourceDB,
				layer.sourceAlias != "",
				layer.defaultDB,
				innerColMap,
				"",
				true,
				snapshot,
				layer.bindingMode,
				false,
			)
			if err != nil {
				if moerr.IsMoErrCode(err, moerr.ErrUnsupportedDML) {
					return nil, err
				}
				return nil, moerr.NewBadView(ctx.GetContext(), layer.db, layer.name)
			}
			layer.whereOnBase = rewrittenWhere
		}

		layer.cols = expanded
		layer.colMap = layerColMap
		innerCols = expanded
		innerColMap = layerColMap
	}

	outer := &layers[0]
	exposedBaseCols := make(map[string]struct{}, len(outer.cols))
	hasAnyUpdatableCol := false
	for _, m := range outer.cols {
		if m.baseCol != "" {
			exposedBaseCols[sqlcompat.ToLower(m.baseCol)] = struct{}{}
			hasAnyUpdatableCol = true
		}
	}
	// MySQL 8.0 insertability check: any omitted base column that is NOT NULL,
	// non-generated, non-auto_increment, non-enum, and has no default makes the
	// view non-insertable (ER_NON_INSERTABLE_TABLE / 1471).
	hasMissingRequiredBase := false
	for _, col := range baseVisible {
		if col.Name == catalog.Row_ID {
			continue
		}
		if _, exposed := exposedBaseCols[sqlcompat.ToLower(col.Name)]; exposed {
			continue
		}
		if col.GeneratedCol != nil || col.Typ.AutoIncr || isEnumPlanType(&col.Typ) {
			continue
		}
		if col.Default != nil && !col.Default.NullAbility && col.Default.Expr == nil {
			hasMissingRequiredBase = true
			break
		}
	}

	rv := &resolvedUpdatableView{
		viewDB:                 outer.db,
		viewName:               outer.name,
		baseDB:                 baseDB,
		baseName:               baseName,
		baseObjRef:             baseObjRef,
		baseTableDef:           baseTableDef,
		cols:                   outer.cols,
		colMap:                 outer.colMap,
		hasDerivedCol:          outer.hasDerived,
		hasDuplicateBaseCol:    outer.hasDupBaseCol,
		hasMissingRequiredBase: hasMissingRequiredBase,
		hasAnyUpdatableCol:     hasAnyUpdatableCol,
		directView:             objectkey.Encode(outer.db, outer.name),
	}

	if IsSnapshotValid(snapshot) {
		rv.directView = FormatViewKeyWithSnapshot(rv.directView, snapshot)
	}
	cascading := false
	for i := range layers {
		layer := &layers[i]
		rv.viewDependencyKeys = append(rv.viewDependencyKeys, layer.depKey)
		rv.originViews = append(rv.originViews, layer.privKey)
		if layer.catalogDep != nil {
			rv.catalogDeps = append(rv.catalogDeps, layer.catalogDep)
		}
		if layer.whereOnBase != nil {
			rv.layerPredicates = append(rv.layerPredicates, viewLayerWhereSpec{
				predicate:   layer.whereOnBase,
				defaultDB:   layer.defaultDB,
				bindingMode: layer.bindingMode,
				originViews: slices.Clone(rv.originViews),
				directView:  rv.directView,
			})
		}
		if layer.checkOption == tree.ViewCheckOptionCascaded {
			cascading = true
		}
		if (cascading || layer.checkOption == tree.ViewCheckOptionLocal) && layer.whereOnBase != nil {
			rv.checkSpecs = append(rv.checkSpecs, viewCheckSpec{
				targetDB:      outer.db,
				targetView:    outer.name,
				predicate:     layer.whereOnBase,
				viewDefaultDB: layer.defaultDB,
				bindingMode:   layer.bindingMode,
				hasSubquery:   exprHasSubquery(layer.whereOnBase),
				originViews:   slices.Clone(rv.originViews),
				directView:    rv.directView,
			})
		}
	}
	return rv, nil
}

func viewSelectExprIsStar(expr tree.Expr) bool {
	switch e := expr.(type) {
	case tree.UnqualifiedStar:
		return true
	case *tree.UnresolvedName:
		return e.Star
	}
	return false
}

func exprHasSample(e tree.Expr) bool {
	if e == nil {
		return false
	}
	found := false
	_, _ = rewriteTreeExpr(e, func(node tree.Expr) (tree.Expr, bool, error) {
		if found {
			return node, true, nil
		}
		if _, ok := node.(*tree.SampleExpr); ok {
			found = true
			return node, true, nil
		}
		return node, false, nil
	})
	return found
}

// NeedsLegacyStarSourceCols reports whether a stored CREATE/ALTER VIEW statement
// is a single-source star view without an explicit outer column list, which must
// forward creation-time catalog ColDef names across clone/restore when legacy
// ViewData JSON omits star_source_cols.
func NeedsLegacyStarSourceCols(stmt tree.Statement) bool {
	var colNames tree.IdentifierList
	var asSource *tree.Select
	switch s := stmt.(type) {
	case *tree.CreateView:
		colNames = s.ColNames
		asSource = s.AsSource
	case *tree.AlterView:
		colNames = s.ColNames
		asSource = s.AsSource
	default:
		return false
	}
	if len(colNames) > 0 || asSource == nil {
		return false
	}
	_, _, _, _, ok := unwrapSingleSourceStarSelect(asSource)
	return ok
}

// unwrapSingleSourceStarSelect extracts a single-source SELECT clause that
// contains at least one * or t.* projection and no CTE, UNION, GROUP BY,
// HAVING, window clause, SAMPLE expression, JOIN, derived table, or implicit
// DUAL source.
func unwrapSingleSourceStarSelect(sel *tree.Select) (*tree.SelectClause, *tree.TableName, string, int, bool) {
	cur := sel
	var sc *tree.SelectClause
	for cur != nil {
		if cur.With != nil {
			return nil, nil, "", 0, false
		}
		switch impl := cur.Select.(type) {
		case *tree.ParenSelect:
			cur = impl.Select
		case *tree.SelectClause:
			sc = impl
			cur = nil
		default:
			return nil, nil, "", 0, false
		}
	}
	if sc == nil || sc.GroupBy != nil || sc.Having != nil || len(sc.Windows) > 0 {
		return nil, nil, "", 0, false
	}
	if sc.From == nil || len(sc.From.Tables) != 1 {
		return nil, nil, "", 0, false
	}
	srcTbl, srcAlias, ok := isSimpleViewTableSource(sc.From.Tables[0])
	if !ok || srcTbl == nil || isImplicitValueSource(string(srcTbl.SchemaName), string(srcTbl.ObjectName)) {
		return nil, nil, "", 0, false
	}
	starCount := 0
	for _, se := range sc.Exprs {
		if exprHasSample(se.Expr) {
			return nil, nil, "", 0, false
		}
		if viewSelectExprIsStar(se.Expr) {
			starCount++
		}
	}
	if starCount == 0 {
		return nil, nil, "", 0, false
	}
	return sc, srcTbl, srcAlias, starCount, true
}

// resolveFrozenStarSourceNames computes the creation-time frozen source column
// names and per-star expansion width shared by read (bindViewDefinition) and
// write (resolveUpdatableView) paths.
//
// Invariants:
//   - A non-empty persisted StarSourceCols slice must match storedCols width (if
//     present) and divide evenly across star items with non-empty column names;
//     malformed slices never silently degrade.
//   - Without StarSourceCols, unrenamed star views (len(colNames) == 0) derive
//     their verified source names directly from storedCols.
//   - Legacy explicit-column-list star views (len(colNames) > 0) lacking
//     StarSourceCols cannot prove original column identity: writes conservatively
//     return ErrBadView, while read-only binding keeps legacy dynamic expansion.
func resolveFrozenStarSourceNames(
	ctx context.Context,
	db, name string,
	selectExprs tree.SelectExprs,
	starCount int,
	colNames tree.IdentifierList,
	storedCols []*plan.ColDef,
	starSourceCols []string,
	forWrite bool,
) ([]string, int, bool, error) {
	if starCount <= 0 {
		return nil, 0, false, nil
	}
	nonStarCount := len(selectExprs) - starCount

	if len(starSourceCols) > 0 {
		if len(storedCols) > 0 && len(starSourceCols) != len(storedCols) {
			return nil, 0, false, moerr.NewBadView(ctx, db, name)
		}
		totalStarCols := len(starSourceCols) - nonStarCount
		if totalStarCols <= 0 || totalStarCols%starCount != 0 {
			return nil, 0, false, moerr.NewBadView(ctx, db, name)
		}
		perStarCount := totalStarCols / starCount
		outIdx := 0
		firstStarStart := -1
		for _, se := range selectExprs {
			if viewSelectExprIsStar(se.Expr) {
				if outIdx+perStarCount > len(starSourceCols) {
					return nil, 0, false, moerr.NewBadView(ctx, db, name)
				}
				for i := 0; i < perStarCount; i++ {
					colName := starSourceCols[outIdx+i]
					if strings.TrimSpace(colName) == "" {
						return nil, 0, false, moerr.NewBadView(ctx, db, name)
					}
					if len(colNames) == 0 && len(storedCols) > 0 && !SameColumnName(colName, storedCols[outIdx+i].Name) {
						return nil, 0, false, moerr.NewBadView(ctx, db, name)
					}
					if firstStarStart >= 0 && !SameColumnName(colName, starSourceCols[firstStarStart+i]) {
						return nil, 0, false, moerr.NewBadView(ctx, db, name)
					}
				}
				if firstStarStart < 0 {
					firstStarStart = outIdx
				}
				outIdx += perStarCount
			} else {
				outIdx++
			}
		}
		return starSourceCols, perStarCount, true, nil
	}

	if len(storedCols) == 0 {
		return nil, 0, false, nil
	}

	totalStarCols := len(storedCols) - nonStarCount
	if totalStarCols <= 0 || totalStarCols%starCount != 0 {
		return nil, 0, false, moerr.NewBadView(ctx, db, name)
	}
	perStarCount := totalStarCols / starCount

	if len(colNames) == 0 {
		names := make([]string, len(storedCols))
		for i, sc := range storedCols {
			names[i] = sc.Name
		}
		return names, perStarCount, true, nil
	}

	if forWrite {
		return nil, 0, false, moerr.NewBadView(ctx, db, name)
	}
	return nil, 0, false, nil
}

func rewriteFrozenStarSelectAST(
	ctx context.Context,
	sel *tree.Select,
	sourceNames []string,
	perStarCount int,
	db, name string,
	lower int64,
) (*tree.Select, error) {
	cloned := cloneTreeNode(sel)
	clonedSC, srcTbl, srcAlias, _, ok := unwrapSingleSourceStarSelect(cloned)
	if !ok || clonedSC == nil {
		return sel, nil
	}
	bareQualifier := srcAlias
	if bareQualifier == "" && srcTbl != nil {
		bareQualifier = string(srcTbl.ObjectName)
	}
	newExprs := make(tree.SelectExprs, 0, len(sourceNames))
	outIdx := 0
	for _, se := range clonedSC.Exprs {
		switch expr := se.Expr.(type) {
		case tree.UnqualifiedStar:
			if outIdx+perStarCount > len(sourceNames) {
				return nil, moerr.NewBadView(ctx, db, name)
			}
			for i := 0; i < perStarCount; i++ {
				colCStr := tree.NewCStr(sourceNames[outIdx+i], 1)
				var colExpr *tree.UnresolvedName
				if bareQualifier != "" {
					// Match BindContext.doUnfoldStar by qualifying bare * columns
					// with the single-source alias/table name so stored-procedure
					// locals or parameters cannot shadow expanded view columns.
					colExpr = tree.NewUnresolvedName(tree.NewCStr(bareQualifier, lower), colCStr)
				} else {
					colExpr = tree.NewUnresolvedColName(sourceNames[outIdx+i])
				}
				newExprs = append(newExprs, tree.SelectExpr{Expr: colExpr})
			}
			outIdx += perStarCount
		case *tree.UnresolvedName:
			if expr.Star {
				if outIdx+perStarCount > len(sourceNames) {
					return nil, moerr.NewBadView(ctx, db, name)
				}
				for i := 0; i < perStarCount; i++ {
					colCStr := tree.NewCStr(sourceNames[outIdx+i], 1)
					var colExpr *tree.UnresolvedName
					switch {
					case expr.NumParts >= 2:
						colExpr = tree.NewUnresolvedName(expr.CStrParts[1], expr.CStrParts[0], colCStr)
					case expr.NumParts == 1:
						colExpr = tree.NewUnresolvedName(expr.CStrParts[0], colCStr)
					default:
						colExpr = tree.NewUnresolvedColName(sourceNames[outIdx+i])
					}
					newExprs = append(newExprs, tree.SelectExpr{Expr: colExpr})
				}
				outIdx += perStarCount
				continue
			}
			newExprs = append(newExprs, se)
			outIdx++
		default:
			newExprs = append(newExprs, se)
			outIdx++
		}
	}
	clonedSC.Exprs = newExprs
	return cloned, nil
}

// freezeStoredViewStarSelect rewrites * / t.* on a persisted single-source star
// view to its creation-time frozen source columns so SELECT, nested DDL,
// published-view reads, and non-target JOIN references match writable-view DML.
func freezeStoredViewStarSelect(
	ctx context.Context,
	sel *tree.Select,
	colNames tree.IdentifierList,
	tableDef *plan.TableDef,
	viewData ViewData,
	schema, table string,
	lower int64,
) (*tree.Select, error) {
	sc, _, _, starCount, ok := unwrapSingleSourceStarSelect(sel)
	if !ok {
		return sel, nil
	}
	storedCols := visibleColsOfTableDef(tableDef)
	sourceNames, perStarCount, freeze, err := resolveFrozenStarSourceNames(
		ctx, schema, table, sc.Exprs, starCount, colNames, storedCols, viewData.StarSourceCols, false,
	)
	if err != nil || !freeze {
		return sel, err
	}
	return rewriteFrozenStarSelectAST(ctx, sel, sourceNames, perStarCount, schema, table, lower)
}

// freezeViewStarSelectForRestore applies persisted creation-time StarSourceCols
// (or legacy unrenamed view ColDef names) while replaying CREATE VIEW during
// snapshot restore, database clone, or PITR.
func freezeViewStarSelectForRestore(
	ctx context.Context,
	sel *tree.Select,
	restoreStarCols []string,
	db, name string,
	lower int64,
) (*tree.Select, error) {
	if len(restoreStarCols) == 0 {
		return sel, nil
	}
	sc, _, _, starCount, ok := unwrapSingleSourceStarSelect(sel)
	if !ok {
		return sel, nil
	}
	sourceNames, perStarCount, freeze, err := resolveFrozenStarSourceNames(
		ctx, db, name, sc.Exprs, starCount, nil, nil, restoreStarCols, false,
	)
	if err != nil || !freeze {
		return sel, err
	}
	return rewriteFrozenStarSelectAST(ctx, sel, sourceNames, perStarCount, db, name, lower)
}

func expandViewLayerStar(
	ctx CompilerContext,
	layer *viewLayer,
	storedCols []*plan.ColDef,
	starCount int,
	startIdx int,
	innerCols []viewColumnMapping,
	innerColMap map[string]viewColumnMapping,
) ([]viewColumnMapping, error) {
	cloneMapping := func(ic viewColumnMapping) viewColumnMapping {
		return viewColumnMapping{
			viewCol:       ic.viewCol,
			viewColOrigin: ic.viewColOrigin,
			baseCol:       ic.baseCol,
			baseExpr:      cloneTreeNode(ic.baseExpr),
			explicitName:  true,
			modeReq:       ic.modeReq,
		}
	}

	sourceNames, perStarCount, freeze, err := resolveFrozenStarSourceNames(
		ctx.GetContext(), layer.db, layer.name,
		layer.selectClause.Exprs, starCount, layer.colNames, storedCols, layer.starSourceCols, true,
	)
	if err != nil {
		return nil, err
	}
	if !freeze {
		// Synthetic views without persisted catalog columns fall back to current source columns.
		out := make([]viewColumnMapping, 0, len(innerCols))
		for _, ic := range innerCols {
			out = append(out, cloneMapping(ic))
		}
		return out, nil
	}
	if startIdx < 0 || startIdx+perStarCount > len(sourceNames) {
		return nil, moerr.NewBadView(ctx.GetContext(), layer.db, layer.name)
	}
	out := make([]viewColumnMapping, 0, perStarCount)
	for i := 0; i < perStarCount; i++ {
		ic, ok := innerColMap[sqlcompat.ToLower(sourceNames[startIdx+i])]
		if !ok {
			return nil, moerr.NewBadView(ctx.GetContext(), layer.db, layer.name)
		}
		out = append(out, cloneMapping(ic))
	}
	return out, nil
}

func starQualifierParts(u *tree.UnresolvedName) (tblPart, dbPart string) {
	if u == nil || !u.Star || u.NumParts == 0 {
		return "", ""
	}
	// NewUnresolvedNameWithStar stores table in CStrParts[0] and optional db in CStrParts[1].
	tblPart = u.ColName()
	if u.NumParts >= 2 {
		dbPart = u.TblName()
	}
	return tblPart, dbPart
}

func matchesViewSourceQualifier(
	ctx CompilerContext,
	tblPart, dbPart, srcQualifier, srcTableName, srcDB string,
	hasExplicitAlias bool,
) bool {
	if tblPart == "" {
		return true
	}
	if !sqlcompat.EqualFold(tblPart, srcQualifier) {
		return false
	}
	if dbPart != "" {
		if hasExplicitAlias {
			return false
		}
		return matchesBindingDatabase(dbPart, srcDB, ctx.GetLowerCaseTableNames())
	}
	return true
}

func applyExplicitCollation(expr tree.Expr, explicitCollation string) tree.Expr {
	if expr == nil || explicitCollation == "" {
		return expr
	}
	switch e := expr.(type) {
	case *tree.UnresolvedName:
		if !e.Star {
			e.ExplicitCollation = explicitCollation
			return e
		}
	case *tree.ParenExpr:
		e.ExplicitCollation = explicitCollation
		return e
	}
	return &tree.ParenExpr{Expr: expr, ExplicitCollation: explicitCollation}
}

func wrapForSubstitution(expr tree.Expr, targetAlias string, keepViewBaseRow bool) tree.Expr {
	cloned := cloneTreeNode(expr)
	if !keepViewBaseRow {
		cloned = rebindBaseRowQualifier(cloned, targetAlias)
	}
	if _, ok := cloned.(*tree.UnresolvedName); ok {
		return cloned
	}
	return &tree.ParenExpr{Expr: cloned}
}

// rebindBaseRowQualifier replaces ONLY planner-marked ViewBaseRow references
// with the concrete target alias (or unqualified column name when targetAlias == "").
// View SELECT expressions cannot contain subqueries.
func rebindBaseRowQualifier(e tree.Expr, targetAlias string) tree.Expr {
	if e == nil {
		return nil
	}
	res, _ := rewriteTreeExpr(e, func(node tree.Expr) (tree.Expr, bool, error) {
		if n, ok := node.(*tree.UnresolvedName); ok {
			if n.ViewBaseRow && !n.Star {
				var out *tree.UnresolvedName
				if targetAlias == "" {
					out = tree.NewUnresolvedName(tree.NewCStr(n.ColNameOrigin(), 1))
				} else {
					out = tree.NewUnresolvedName(tree.NewCStr(targetAlias, 1), tree.NewCStr(n.ColNameOrigin(), 1))
				}
				out.ExplicitCollation = n.ExplicitCollation
				return out, true, nil
			}
			return node, true, nil
		}
		return node, false, nil
	})
	return res
}

func exprBaseRowColNames(e tree.Expr) []string {
	var cols []string
	_, _ = rewriteTreeExpr(e, func(node tree.Expr) (tree.Expr, bool, error) {
		if n, ok := node.(*tree.UnresolvedName); ok {
			if n.ViewBaseRow && !n.Star {
				cols = append(cols, sqlcompat.ToLower(n.ColName()))
			}
			return node, true, nil
		}
		return node, false, nil
	})
	return cols
}

func exprReferencesShadowedTable(e tree.Expr, rw *viewExprRewriter) bool {
	if e == nil || rw == nil || len(rw.shadowedTables) == 0 {
		return false
	}
	lower := rw.ctx.GetLowerCaseTableNames()
	found := false
	_, _ = rewriteTreeExpr(e, func(node tree.Expr) (tree.Expr, bool, error) {
		if found {
			return node, true, nil
		}
		if n, ok := node.(*tree.UnresolvedName); ok {
			if !n.ViewBaseRow && n.NumParts > 1 && rw.isTableShadowed(viewLookupKey(n.TblName(), lower), n.DbName()) {
				found = true
			}
			return node, true, nil
		}
		return node, false, nil
	})
	return found
}

type subquerySourceSchema struct {
	cols  map[string]bool
	known bool
}

func cloneSubquerySchemas(in map[string]subquerySourceSchema) map[string]subquerySourceSchema {
	out := make(map[string]subquerySourceSchema, len(in)+4)
	for k, v := range in {
		out[k] = v
	}
	return out
}

func collectWithCTESchemas(
	ctx CompilerContext,
	with *tree.With,
	snapshot *Snapshot,
	defaultDB string,
	outerCTEs map[string]subquerySourceSchema,
) map[string]subquerySourceSchema {
	out := cloneSubquerySchemas(outerCTEs)
	if with == nil || len(with.CTEs) == 0 {
		return out
	}
	lower := ctx.GetLowerCaseTableNames()
	for _, cte := range with.CTEs {
		if cte == nil {
			continue
		}
		cteKey := viewLookupKey(string(cte.Name.Alias), lower)
		if len(cte.Name.Cols) > 0 {
			cols := make(map[string]bool, len(cte.Name.Cols))
			for _, c := range cte.Name.Cols {
				cols[sqlcompat.ToLower(string(c))] = true
			}
			out[cteKey] = subquerySourceSchema{cols: cols, known: true}
			continue
		}
		if sub, ok := cte.Stmt.(tree.SelectStatement); ok {
			out[cteKey] = collectSelectOutputSchema(ctx, sub, snapshot, defaultDB, out)
		} else {
			out[cteKey] = subquerySourceSchema{known: false}
		}
	}
	return out
}

func collectFromTableSchemas(
	ctx CompilerContext,
	tbl tree.TableExpr,
	alias string,
	snapshot *Snapshot,
	defaultDB string,
	outerCTEs map[string]subquerySourceSchema,
	byAlias map[string]subquerySourceSchema,
	allCols map[string]bool,
	allKnown *bool,
) {
	if tbl == nil {
		return
	}
	lower := ctx.GetLowerCaseTableNames()
	mergeCols := func(src subquerySourceSchema, effAlias string) {
		if effAlias != "" {
			byAlias[viewLookupKey(effAlias, lower)] = src
		}
		for c := range src.cols {
			allCols[c] = true
		}
		if !src.known {
			*allKnown = false
		}
	}
	switch t := tbl.(type) {
	case *tree.AliasedTableExpr:
		effAlias := alias
		if t.As.Alias != "" {
			effAlias = string(t.As.Alias)
		}
		if len(t.As.Cols) > 0 {
			cols := make(map[string]bool, len(t.As.Cols))
			for _, c := range t.As.Cols {
				cols[sqlcompat.ToLower(string(c))] = true
			}
			mergeCols(subquerySourceSchema{cols: cols, known: true}, effAlias)
			return
		}
		collectFromTableSchemas(ctx, t.Expr, effAlias, snapshot, defaultDB, outerCTEs, byAlias, allCols, allKnown)
	case *tree.ParenTableExpr:
		collectFromTableSchemas(ctx, t.Expr, alias, snapshot, defaultDB, outerCTEs, byAlias, allCols, allKnown)
	case *tree.JoinTableExpr:
		collectFromTableSchemas(ctx, t.Left, "", snapshot, defaultDB, outerCTEs, byAlias, allCols, allKnown)
		collectFromTableSchemas(ctx, t.Right, "", snapshot, defaultDB, outerCTEs, byAlias, allCols, allKnown)
	case *tree.ApplyTableExpr:
		collectFromTableSchemas(ctx, t.Left, "", snapshot, defaultDB, outerCTEs, byAlias, allCols, allKnown)
		collectFromTableSchemas(ctx, t.Right, "", snapshot, defaultDB, outerCTEs, byAlias, allCols, allKnown)
	case *tree.TableName:
		schema := string(t.SchemaName)
		name := string(t.ObjectName)
		if isImplicitValueSource(schema, name) {
			return
		}
		effAlias := alias
		if effAlias == "" {
			effAlias = name
		}
		if schema == "" {
			if cteSch, ok := outerCTEs[viewLookupKey(name, lower)]; ok {
				mergeCols(cteSch, effAlias)
				return
			}
			schema = defaultDB
			if schema == "" {
				schema = ctx.DefaultDatabase()
			}
		}
		if _, def, err := ctx.Resolve(schema, name, snapshot); err == nil && def != nil {
			vis := visibleColsOfTableDef(def)
			if len(vis) > 0 {
				cols := make(map[string]bool, len(vis))
				for _, c := range vis {
					cols[sqlcompat.ToLower(c.Name)] = true
				}
				mergeCols(subquerySourceSchema{cols: cols, known: true}, effAlias)
				return
			}
		}
		*allKnown = false
	case *tree.Select:
		mergeCols(collectSelectOutputSchema(ctx, t, snapshot, defaultDB, outerCTEs), alias)
	case *tree.ParenSelect:
		mergeCols(collectSelectOutputSchema(ctx, t.Select, snapshot, defaultDB, outerCTEs), alias)
	default:
		*allKnown = false
	}
}

func collectSelectOutputSchema(
	ctx CompilerContext,
	stmt tree.SelectStatement,
	snapshot *Snapshot,
	defaultDB string,
	outerCTEs map[string]subquerySourceSchema,
) subquerySourceSchema {
	if stmt == nil {
		return subquerySourceSchema{known: false}
	}
	lower := ctx.GetLowerCaseTableNames()
	switch s := stmt.(type) {
	case *tree.Select:
		localCTEs := outerCTEs
		if s.With != nil && len(s.With.CTEs) > 0 {
			localCTEs = collectWithCTESchemas(ctx, s.With, snapshot, defaultDB, outerCTEs)
		}
		return collectSelectOutputSchema(ctx, s.Select, snapshot, defaultDB, localCTEs)
	case *tree.ParenSelect:
		return collectSelectOutputSchema(ctx, s.Select, snapshot, defaultDB, outerCTEs)
	case *tree.UnionClause:
		return collectSelectOutputSchema(ctx, s.Left, snapshot, defaultDB, outerCTEs)
	case *tree.SelectClause:
		hasStar := false
		for _, se := range s.Exprs {
			switch e := se.Expr.(type) {
			case tree.UnqualifiedStar:
				hasStar = true
			case *tree.UnresolvedName:
				if e.Star {
					hasStar = true
				}
			}
		}
		var byAlias map[string]subquerySourceSchema
		var fromCols map[string]bool
		fromKnown := true
		if hasStar {
			byAlias = make(map[string]subquerySourceSchema)
			fromCols = make(map[string]bool)
			if s.From == nil || len(s.From.Tables) == 0 {
				fromKnown = false
			} else {
				for _, tbl := range s.From.Tables {
					collectFromTableSchemas(ctx, tbl, "", snapshot, defaultDB, outerCTEs, byAlias, fromCols, &fromKnown)
				}
			}
		}
		out := make(map[string]bool, len(s.Exprs))
		known := true
		for _, se := range s.Exprs {
			switch e := se.Expr.(type) {
			case tree.UnqualifiedStar:
				for c := range fromCols {
					out[c] = true
				}
				if !fromKnown {
					known = false
				}
				continue
			case *tree.UnresolvedName:
				if e.Star {
					tblPart, _ := starQualifierParts(e)
					if src, ok := byAlias[viewLookupKey(tblPart, lower)]; ok {
						for c := range src.cols {
							out[c] = true
						}
						if !src.known {
							known = false
						}
					} else {
						known = false
					}
					continue
				}
			}
			if se.As != nil && !se.As.Empty() {
				out[sqlcompat.ToLower(se.As.Origin())] = true
				continue
			}
			if u, ok := unwrapParenExpr(se.Expr).(*tree.UnresolvedName); ok && !u.Star {
				out[sqlcompat.ToLower(u.ColName())] = true
				continue
			}
			out[sqlcompat.ToLower(tree.String(se.Expr, dialect.MYSQL))] = true
		}
		return subquerySourceSchema{cols: out, known: known}
	default:
		return subquerySourceSchema{known: false}
	}
}

type viewTargetScope struct {
	alias            string // mode-normalized lookup key
	aliasOrigin      string
	viewDB           string
	viewName         string
	baseDB           string
	baseName         string
	hasExplicitAlias bool
	colMap           map[string]viewColumnMapping
	hiddenBaseCols   map[string]struct{}
}

type nonViewTableScope struct {
	alias       string
	aliasOrigin string
	cols        map[string]struct{}
}

// shadowedTableScope mirrors MatrixOne's BindContext/baseBinder table-lookup
// contract: derived tables and CTEs (binding.db == "") shadow outer tables
// regardless of explicit database qualifier (base_binder.go:2148-2153), while
// physical tables (binding.db != "") shadow only unqualified or same-database
// qualifiers so different-database outer correlations continue (bind_context.go:515-529).
type shadowedTableScope struct {
	shadowsAnyDB bool
	dbs          map[string]bool
}

type viewExprRewriter struct {
	ctx                     CompilerContext
	snapshot                *Snapshot
	defaultDBForSubs        string
	viewTargets             map[string]*viewTargetScope
	otherTables             map[string]*nonViewTableScope
	joinScope               *logicalJoinSubtree
	singleTarget            *viewTargetScope
	targetAliasOut          string
	keepViewBaseRow         bool
	rowAliasOrig            string            // user-written row alias for INSERT ... AS row_alias ODKU
	rowAliasOut             string            // lowered row alias (renamed if colliding with base table name)
	rowAliasColMap          map[string]string // lower(incoming alias col) -> lowered incoming col name for OndupUpdateBinder
	allowValuesFunc         bool
	replaceSetBareAsDefault bool // true for REPLACE ... SET where bare RHS logical column means DEFAULT(col)
	targetBindingMode       viewBindingMode
	collectModeOnly         bool
	collectedModeReq        *exprModeRequirement
	inSubquery              bool
	strictTargetQualifier   bool // true for INSERT VALUES / ODKU where lowered target is unaliased base table
	allowProcedureLocals    bool // true for caller DML expressions so bare SP locals/params keep binder precedence
	shadowedTables          map[string]shadowedTableScope
	subqueryCols            map[string]bool
	cteSchemas              map[string]subquerySourceSchema
	hasUnknownSubqueryCols  bool
}

func rewriteExprWithSingleSourceMap(
	ctx CompilerContext,
	expr tree.Expr,
	srcQualifier, srcName, srcDB string,
	hasExplicitAlias bool,
	defaultDBForSubs string,
	colMap map[string]viewColumnMapping,
	targetAliasOut string,
	keepViewBaseRow bool,
	snapshot *Snapshot,
	targetBindingMode viewBindingMode,
	collectModeOnly bool,
) (tree.Expr, exprModeRequirement, error) {
	key := viewLookupKey(srcQualifier, ctx.GetLowerCaseTableNames())
	scope := &viewTargetScope{
		alias:            key,
		aliasOrigin:      srcQualifier,
		viewDB:           srcDB,
		viewName:         srcName,
		hasExplicitAlias: hasExplicitAlias,
		colMap:           colMap,
	}
	var collected exprModeRequirement
	rw := &viewExprRewriter{
		ctx:               ctx,
		snapshot:          snapshot,
		defaultDBForSubs:  defaultDBForSubs,
		viewTargets:       map[string]*viewTargetScope{key: scope},
		singleTarget:      scope,
		targetAliasOut:    targetAliasOut,
		keepViewBaseRow:   keepViewBaseRow,
		targetBindingMode: targetBindingMode,
		collectModeOnly:   collectModeOnly,
		collectedModeReq:  &collected,
	}
	rewritten, err := rw.rewriteExpr(expr)
	return rewritten, collected, err
}

func (rw *viewExprRewriter) rewriteExpr(e tree.Expr) (tree.Expr, error) {
	return rewriteTreeExpr(e, func(node tree.Expr) (tree.Expr, bool, error) {
		switch n := node.(type) {
		case *tree.UnresolvedName:
			if n.Star {
				return node, true, nil
			}
			repl, err := rw.rewriteColRef(n)
			return repl, true, err
		case *tree.FuncExpr:
			fnName := funcExprLowerName(n)
			if ((rw.allowValuesFunc && fnName == "values") || fnName == "default") && len(n.Exprs) == 1 {
				if u, ok := unwrapParenExpr(n.Exprs[0]).(*tree.UnresolvedName); ok && !u.Star {
					outerColl := explicitLikeCollation(n.Exprs[0])
					repl, err := rw.rewriteColRefWithSP(u, false)
					if err != nil {
						return nil, true, err
					}
					n.Exprs[0] = applyExplicitCollation(repl, outerColl)
					return n, true, nil
				}
			}
		case *tree.Subquery:
			if err := rw.rewriteSubquerySelect(n.Select); err != nil {
				return nil, true, err
			}
			return node, true, nil
		}
		return node, false, nil
	})
}

func (rw *viewExprRewriter) addShadowedTable(aliasKey string, shadowsAnyDB bool, db string) {
	if aliasKey == "" {
		return
	}
	if rw.shadowedTables == nil {
		rw.shadowedTables = make(map[string]shadowedTableScope, 4)
	}
	st := rw.shadowedTables[aliasKey]
	if shadowsAnyDB || db == "" {
		st.shadowsAnyDB = true
	} else {
		if st.dbs == nil {
			st.dbs = make(map[string]bool, 2)
		}
		st.dbs[db] = true
	}
	rw.shadowedTables[aliasKey] = st
}

func (rw *viewExprRewriter) isTableShadowed(tblKey, dbPart string) bool {
	st, ok := rw.shadowedTables[tblKey]
	if !ok {
		return false
	}
	if st.shadowsAnyDB || dbPart == "" {
		return true
	}
	lower := rw.ctx.GetLowerCaseTableNames()
	for db := range st.dbs {
		if matchesBindingDatabase(dbPart, db, lower) {
			return true
		}
	}
	return false
}

func (rw *viewExprRewriter) hasHiddenBaseCol(colLower string) bool {
	if rw.joinScope != nil {
		return rw.joinScope.hasHiddenBaseCol(colLower)
	}
	for _, target := range rw.viewTargets {
		if _, hidden := target.hiddenBaseCols[colLower]; hidden {
			return true
		}
	}
	return false
}

func (rw *viewExprRewriter) cloneSubqueryChild() viewExprRewriter {
	child := *rw
	child.inSubquery = true
	child.shadowedTables = make(map[string]shadowedTableScope, len(rw.shadowedTables)+4)
	for k, v := range rw.shadowedTables {
		copied := shadowedTableScope{shadowsAnyDB: v.shadowsAnyDB}
		if len(v.dbs) > 0 {
			copied.dbs = make(map[string]bool, len(v.dbs))
			for db := range v.dbs {
				copied.dbs[db] = true
			}
		}
		child.shadowedTables[k] = copied
	}
	child.subqueryCols = make(map[string]bool, len(rw.subqueryCols)+8)
	for k, v := range rw.subqueryCols {
		child.subqueryCols[k] = v
	}
	child.cteSchemas = cloneSubquerySchemas(rw.cteSchemas)
	return child
}

func (rw *viewExprRewriter) subqueryDefaultDB() string {
	if rw.defaultDBForSubs != "" {
		return rw.defaultDBForSubs
	}
	return rw.ctx.DefaultDatabase()
}

func (rw *viewExprRewriter) recordModeReq(req exprModeRequirement) error {
	if rw.collectedModeReq != nil {
		*rw.collectedModeReq |= req
	}
	if !rw.collectModeOnly && !modeCompatible(req, rw.targetBindingMode) {
		return moerr.NewUnsupportedDML(rw.ctx.GetContext(), "derived column crosses incompatible view binding mode in DML")
	}
	return nil
}

func (rw *viewExprRewriter) rewriteSubquerySelect(stmt tree.SelectStatement) error {
	if stmt == nil {
		return nil
	}
	lower := rw.ctx.GetLowerCaseTableNames()
	switch s := stmt.(type) {
	case *tree.Select:
		withRW := rw
		if s.With != nil && len(s.With.CTEs) > 0 {
			child := rw.cloneSubqueryChild()
			for _, cte := range s.With.CTEs {
				if cte == nil {
					continue
				}
				cteKey := viewLookupKey(string(cte.Name.Alias), lower)
				if sub, ok := cte.Stmt.(tree.SelectStatement); ok {
					if err := child.rewriteSubquerySelect(sub); err != nil {
						return err
					}
					if len(cte.Name.Cols) > 0 {
						cols := make(map[string]bool, len(cte.Name.Cols))
						for _, c := range cte.Name.Cols {
							cols[sqlcompat.ToLower(string(c))] = true
						}
						child.cteSchemas[cteKey] = subquerySourceSchema{cols: cols, known: true}
					} else {
						child.cteSchemas[cteKey] = collectSelectOutputSchema(
							child.ctx, sub, child.snapshot, child.subqueryDefaultDB(), child.cteSchemas,
						)
					}
				} else {
					child.cteSchemas[cteKey] = subquerySourceSchema{known: false}
				}
			}
			withRW = &child
		}
		if err := withRW.rewriteSubquerySelect(s.Select); err != nil {
			return err
		}
		if len(s.OrderBy) > 0 || s.Limit != nil {
			orderRW := withRW.cloneSubqueryChild()
			if sc, ok := s.Select.(*tree.SelectClause); ok && sc != nil {
				if sc.From != nil {
					for _, tbl := range sc.From.Tables {
						if err := orderRW.collectSubqueryFromScope(tbl, "", nil); err != nil {
							return err
						}
					}
				}
				sch := collectSelectOutputSchema(
					orderRW.ctx, sc, orderRW.snapshot, orderRW.subqueryDefaultDB(), orderRW.cteSchemas,
				)
				for c := range sch.cols {
					orderRW.subqueryCols[c] = true
				}
				if !sch.known {
					orderRW.hasUnknownSubqueryCols = true
				}
			}
			for i := range s.OrderBy {
				if s.OrderBy[i] != nil {
					var err error
					s.OrderBy[i].Expr, err = orderRW.rewriteExpr(s.OrderBy[i].Expr)
					if err != nil {
						return err
					}
				}
			}
			if s.Limit != nil {
				var err error
				if s.Limit.Offset, err = orderRW.rewriteExpr(s.Limit.Offset); err != nil {
					return err
				}
				if s.Limit.Count, err = orderRW.rewriteExpr(s.Limit.Count); err != nil {
					return err
				}
			}
		}
	case *tree.ParenSelect:
		return rw.rewriteSubquerySelect(s.Select)
	case *tree.UnionClause:
		if err := rw.rewriteSubquerySelect(s.Left); err != nil {
			return err
		}
		return rw.rewriteSubquerySelect(s.Right)
	case *tree.SelectClause:
		child := rw.cloneSubqueryChild()
		if s.From != nil {
			for _, tbl := range s.From.Tables {
				if err := child.collectSubqueryFromScope(tbl, "", nil); err != nil {
					return err
				}
			}
		}
		for i := range s.Exprs {
			var err error
			if s.Exprs[i].Expr, err = child.rewriteExpr(s.Exprs[i].Expr); err != nil {
				return err
			}
		}
		if s.Where != nil {
			var err error
			if s.Where.Expr, err = child.rewriteExpr(s.Where.Expr); err != nil {
				return err
			}
		}
		// HAVING and GROUP BY may also reference subquery SELECT output aliases.
		if s.Having != nil || s.GroupBy != nil {
			postRW := child.cloneSubqueryChild()
			sch := collectSelectOutputSchema(
				postRW.ctx, s, postRW.snapshot, postRW.subqueryDefaultDB(), postRW.cteSchemas,
			)
			for c := range sch.cols {
				postRW.subqueryCols[c] = true
			}
			if !sch.known {
				postRW.hasUnknownSubqueryCols = true
			}
			if s.Having != nil {
				var err error
				if s.Having.Expr, err = postRW.rewriteExpr(s.Having.Expr); err != nil {
					return err
				}
			}
			if s.GroupBy != nil {
				for i := range s.GroupBy.GroupByExprsList {
					for j := range s.GroupBy.GroupByExprsList[i] {
						var err error
						if s.GroupBy.GroupByExprsList[i][j], err = postRW.rewriteExpr(s.GroupBy.GroupByExprsList[i][j]); err != nil {
							return err
						}
					}
				}
				for i := range s.GroupBy.GroupingSet {
					var err error
					if s.GroupBy.GroupingSet[i], err = postRW.rewriteExpr(s.GroupBy.GroupingSet[i]); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func (rw *viewExprRewriter) collectSubqueryFromScope(
	tbl tree.TableExpr,
	explicitAliasKey string,
	overrideCols tree.IdentifierList,
) error {
	if tbl == nil {
		return nil
	}
	lower := rw.ctx.GetLowerCaseTableNames()
	switch t := tbl.(type) {
	case *tree.TableName:
		schema := string(t.SchemaName)
		name := string(t.ObjectName)
		if isImplicitValueSource(schema, name) {
			return nil
		}
		nameKey := viewLookupKey(name, lower)
		cteSch, isCTE := rw.cteSchemas[nameKey]
		isCTE = isCTE && schema == ""
		if !isCTE && schema == "" && rw.defaultDBForSubs != "" {
			t.SchemaName = tree.Identifier(rw.defaultDBForSubs)
			t.ExplicitSchema = true
			schema = rw.defaultDBForSubs
		}
		effAliasKey := explicitAliasKey
		if effAliasKey == "" {
			effAliasKey = nameKey
		}
		if isCTE {
			rw.addShadowedTable(effAliasKey, true, "")
		} else {
			effDB := schema
			if effDB == "" {
				effDB = rw.subqueryDefaultDB()
			}
			rw.addShadowedTable(effAliasKey, false, effDB)
		}
		if len(overrideCols) > 0 {
			return nil
		}
		if isCTE {
			for c := range cteSch.cols {
				rw.subqueryCols[c] = true
			}
			if !cteSch.known {
				rw.hasUnknownSubqueryCols = true
			}
			return nil
		}
		if schema == "" {
			schema = rw.subqueryDefaultDB()
		}
		if _, def, err := rw.ctx.Resolve(schema, name, rw.snapshot); err == nil && def != nil {
			vis := visibleColsOfTableDef(def)
			if len(vis) > 0 {
				for _, c := range vis {
					rw.subqueryCols[sqlcompat.ToLower(c.Name)] = true
				}
				return nil
			}
		}
		rw.hasUnknownSubqueryCols = true
		return nil
	case *tree.AliasedTableExpr:
		nextAliasKey := explicitAliasKey
		if t.As.Alias != "" {
			nextAliasKey = viewLookupKey(string(t.As.Alias), lower)
		}
		nextOverride := overrideCols
		if len(t.As.Cols) > 0 {
			nextOverride = t.As.Cols
		}
		if err := rw.collectSubqueryFromScope(t.Expr, nextAliasKey, nextOverride); err != nil {
			return err
		}
		for _, c := range t.As.Cols {
			rw.subqueryCols[sqlcompat.ToLower(string(c))] = true
		}
		return nil
	case *tree.ParenTableExpr:
		return rw.collectSubqueryFromScope(t.Expr, explicitAliasKey, overrideCols)
	case *tree.JoinTableExpr:
		if err := rw.collectSubqueryFromScope(t.Left, "", nil); err != nil {
			return err
		}
		if err := rw.collectSubqueryFromScope(t.Right, "", nil); err != nil {
			return err
		}
		if on, ok := t.Cond.(*tree.OnJoinCond); ok && on != nil {
			var err error
			if on.Expr, err = rw.rewriteExpr(on.Expr); err != nil {
				return err
			}
		}
		return nil
	case *tree.ApplyTableExpr:
		if err := rw.collectSubqueryFromScope(t.Left, "", nil); err != nil {
			return err
		}
		return rw.collectSubqueryFromScope(t.Right, "", nil)
	case *tree.Select, *tree.ParenSelect:
		sub := tbl.(tree.SelectStatement)
		if err := rw.rewriteSubquerySelect(sub); err != nil {
			return err
		}
		if explicitAliasKey != "" {
			rw.addShadowedTable(explicitAliasKey, true, "")
		}
		if len(overrideCols) == 0 {
			sch := collectSelectOutputSchema(
				rw.ctx, sub, rw.snapshot, rw.subqueryDefaultDB(), rw.cteSchemas,
			)
			for c := range sch.cols {
				rw.subqueryCols[c] = true
			}
			if !sch.known {
				rw.hasUnknownSubqueryCols = true
			}
		}
		return nil
	default:
		if explicitAliasKey != "" {
			rw.addShadowedTable(explicitAliasKey, true, "")
		}
		if len(overrideCols) == 0 {
			rw.hasUnknownSubqueryCols = true
		}
		return nil
	}
}

func (rw *viewExprRewriter) substituteMapping(m viewColumnMapping, outAlias string) (tree.Expr, error) {
	if err := rw.recordModeReq(m.modeReq); err != nil {
		return nil, err
	}
	if rw.keepViewBaseRow {
		return wrapForSubstitution(m.baseExpr, "", true), nil
	}
	if rw.inSubquery && outAlias == "" {
		return nil, moerr.NewUnsupportedDML(rw.ctx.GetContext(), "correlated view column reference in subquery")
	}
	lower := rw.ctx.GetLowerCaseTableNames()
	if rw.inSubquery && outAlias != "" && rw.isTableShadowed(viewLookupKey(outAlias, lower), "") {
		singleSource := len(rw.viewTargets) == 1 && len(rw.otherTables) == 0 && (rw.joinScope == nil || rw.joinScope.sourceCount <= 1)
		if singleSource && !rw.hasUnknownSubqueryCols {
			collides := false
			for _, baseCol := range exprBaseRowColNames(m.baseExpr) {
				if rw.subqueryCols[baseCol] || (rw.allowProcedureLocals && procedureLocalName(rw.ctx.GetContext(), baseCol)) {
					collides = true
					break
				}
			}
			if !collides {
				outAlias = ""
			} else {
				return nil, moerr.NewUnsupportedDML(rw.ctx.GetContext(), "correlated view column shadowed by subquery alias in DML")
			}
		} else {
			return nil, moerr.NewUnsupportedDML(rw.ctx.GetContext(), "correlated view column shadowed by subquery alias in DML")
		}
	}
	return wrapForSubstitution(m.baseExpr, outAlias, false), nil
}

func (rw *viewExprRewriter) rewriteColRef(u *tree.UnresolvedName) (tree.Expr, error) {
	return rw.rewriteColRefWithSP(u, true)
}

func (rw *viewExprRewriter) rewriteColRefWithSP(u *tree.UnresolvedName, allowSP bool) (tree.Expr, error) {
	repl, err := rw.rewriteColRefInner(u, allowSP)
	if err != nil {
		return nil, err
	}
	return applyExplicitCollation(repl, u.ExplicitCollation), nil
}

func (rw *viewExprRewriter) rewriteColRefInner(u *tree.UnresolvedName, allowSP bool) (tree.Expr, error) {
	if u.ViewBaseRow {
		return u, nil
	}
	colLower := sqlcompat.ToLower(u.ColName())
	lower := rw.ctx.GetLowerCaseTableNames()
	if u.NumParts > 1 {
		tblKey := viewLookupKey(u.TblName(), lower)
		dbPart := u.DbName()

		// Handle INSERT ... AS row_alias ON DUPLICATE KEY UPDATE row_alias.view_col.
		// Row aliases are only valid in ordinary ODKU RHS expressions (not VALUES()/DEFAULT()).
		if allowSP && !rw.inSubquery && rw.rowAliasOrig != "" && sqlcompat.EqualFold(u.TblName(), rw.rowAliasOrig) {
			mapped, exists := rw.rowAliasColMap[colLower]
			if u.NumParts != 2 || !exists {
				return nil, moerr.NewInvalidInputf(rw.ctx.GetContext(), "unknown row alias column '%s'", u.ColNameOrigin())
			}
			return tree.NewUnresolvedName(tree.NewCStr(rw.rowAliasOut, 1), tree.NewCStr(mapped, 1)), nil
		}

		if rw.inSubquery && rw.isTableShadowed(tblKey, dbPart) {
			return u, nil
		}

		if target, ok := rw.viewTargets[tblKey]; ok {
			if dbPart != "" {
				if target.hasExplicitAlias || !matchesBindingDatabase(dbPart, target.viewDB, lower) {
					return nil, moerr.NewBadFieldError(rw.ctx.GetContext(), dbPart+"."+u.TblNameOrigin()+"."+u.ColNameOrigin(), "field list")
				}
			}
			m, found := target.colMap[colLower]
			if !found {
				return nil, moerr.NewBadFieldError(rw.ctx.GetContext(), u.TblNameOrigin()+"."+u.ColNameOrigin(), "field list")
			}
			outAlias := rw.targetAliasOut
			if outAlias == "" && (len(rw.viewTargets) > 1 || rw.singleTarget == nil) {
				outAlias = target.aliasOrigin
			} else if outAlias == "" && !rw.inSubquery && rw.strictTargetQualifier && target.baseName != "" {
				// Qualify lowered INSERT/REPLACE VALUES and ODKU base-column references
				// with the base table name so caller SP locals or row aliases cannot
				// capture column refs while preserving subquery correlation checks.
				outAlias = target.baseName
			}
			return rw.substituteMapping(m, outAlias)
		}
		if rw.strictTargetQualifier {
			if !rw.inSubquery {
				qual := u.TblNameOrigin()
				if dbPart != "" {
					qual = dbPart + "." + qual
				}
				return nil, moerr.NewBadFieldError(rw.ctx.GetContext(), qual+"."+u.ColNameOrigin(), "field list")
			}
			for _, target := range rw.viewTargets {
				if target.baseName != "" && viewLookupKey(target.baseName, lower) == tblKey {
					if dbPart == "" || matchesBindingDatabase(dbPart, target.baseDB, lower) {
						qual := u.TblNameOrigin()
						if dbPart != "" {
							qual = dbPart + "." + qual
						}
						return nil, moerr.NewBadFieldError(rw.ctx.GetContext(), qual+"."+u.ColNameOrigin(), "field list")
					}
				}
			}
		}
		return u, nil
	}

	// Unqualified column reference.
	// In caller DML inside a stored procedure, visible local variables and
	// parameters take precedence over unqualified column references (matching
	// base_binder.go / bind_context.go). Qualified names, SET LHS, VALUES(col),
	// DEFAULT(col), and stored view definitions retain column semantics.
	if allowSP && rw.allowProcedureLocals {
		if _, _, local := procedureLocal(rw.ctx.GetContext(), u); local {
			return u, nil
		}
	}
	if rw.inSubquery && rw.subqueryCols[colLower] {
		return u, nil
	}

	// When a logical join scope is active (inside a JOIN ON subtree or at the
	// lowered UPDATE/DELETE root), resolve authoritatively against that scope
	// so enclosing siblings never cause false ambiguity and derived/CTE sources
	// never collide with hidden base columns.
	if rw.joinScope != nil {
		if jc, ok := rw.joinScope.colMap[colLower]; ok {
			if jc.ambiguous {
				return nil, moerr.NewInternalErrorf(rw.ctx.GetContext(), "Column '%v' in field list is ambiguous", u.ColNameOrigin())
			}
			if rw.inSubquery && rw.hasUnknownSubqueryCols {
				return nil, moerr.NewUnsupportedDML(rw.ctx.GetContext(), "correlated subquery with unresolved derived table columns in updatable view")
			}
			if !rw.joinScope.knownSchema {
				return nil, moerr.NewUnsupportedDML(rw.ctx.GetContext(), "unqualified column reference with unresolved join source in updatable view DML")
			}
			switch jc.kind {
			case joinColCoalescedView:
				if err := rw.recordModeReq(jc.modeReq); err != nil {
					return nil, err
				}
				if rw.inSubquery && exprReferencesShadowedTable(jc.expr, rw) {
					return nil, moerr.NewUnsupportedDML(rw.ctx.GetContext(), "correlated join column shadowed by subquery alias in DML")
				}
				return cloneTreeNode(jc.expr), nil
			case joinColOrdinaryView:
				outAlias := rw.targetAliasOut
				if outAlias == "" && jc.viewTarget != nil {
					outAlias = jc.viewTarget.aliasOrigin
				}
				return rw.substituteMapping(jc.viewMapping, outAlias)
			case joinColCoalescedNonView, joinColOrdinaryNonView:
				if rw.joinScope.hasHiddenBaseCol(colLower) {
					if rw.inSubquery && exprReferencesShadowedTable(jc.expr, rw) {
						return nil, moerr.NewUnsupportedDML(rw.ctx.GetContext(), "correlated join column shadowed by subquery alias in DML")
					}
					return cloneTreeNode(jc.expr), nil
				}
				return u, nil
			}
		}
		if !rw.joinScope.knownSchema {
			if rw.joinScope.hasHiddenBaseCol(colLower) {
				return nil, moerr.NewUnsupportedDML(rw.ctx.GetContext(), "unqualified column reference with unresolved join source in updatable view DML")
			}
			return u, nil
		}
		if rw.inSubquery {
			if rw.joinScope.hasHiddenBaseCol(colLower) {
				if rw.hasUnknownSubqueryCols {
					return nil, moerr.NewUnsupportedDML(rw.ctx.GetContext(), "correlated subquery with unresolved derived table columns in updatable view")
				}
				return nil, moerr.NewBadFieldError(rw.ctx.GetContext(), u.ColNameOrigin(), "where clause")
			}
			return u, nil
		}
		if len(rw.viewTargets) > 0 {
			return nil, moerr.NewBadFieldError(rw.ctx.GetContext(), u.ColNameOrigin(), "where clause")
		}
		return u, nil
	}

	var matchedTarget *viewTargetScope
	var matchedMapping viewColumnMapping
	viewMatches := 0
	for _, target := range rw.viewTargets {
		if m, ok := target.colMap[colLower]; ok {
			matchedTarget = target
			matchedMapping = m
			viewMatches++
		}
	}

	var matchedOther *nonViewTableScope
	otherMatches := 0
	for _, other := range rw.otherTables {
		if _, ok := other.cols[colLower]; ok {
			matchedOther = other
			otherMatches++
		}
	}

	var mappedIncoming string
	inRowAlias := false
	if allowSP && !rw.inSubquery && rw.rowAliasOrig != "" {
		mappedIncoming, inRowAlias = rw.rowAliasColMap[colLower]
	}

	if viewMatches+otherMatches > 1 {
		return nil, moerr.NewInternalErrorf(rw.ctx.GetContext(), "Column '%v' in field list is ambiguous", u.ColNameOrigin())
	}
	if viewMatches == 1 && inRowAlias {
		return nil, moerr.NewInvalidInputf(rw.ctx.GetContext(), "ambiguous column reference '%s'", u.ColNameOrigin())
	}
	if viewMatches == 0 && otherMatches == 0 && inRowAlias {
		return tree.NewUnresolvedName(tree.NewCStr(rw.rowAliasOut, 1), tree.NewCStr(mappedIncoming, 1)), nil
	}
	if viewMatches == 1 {
		if rw.inSubquery && rw.hasUnknownSubqueryCols {
			return nil, moerr.NewUnsupportedDML(rw.ctx.GetContext(), "correlated subquery with unresolved derived table columns in updatable view")
		}
		if rw.replaceSetBareAsDefault && !rw.inSubquery && allowSP && matchedTarget.baseName != "" && matchedMapping.baseCol != "" {
			if err := rw.recordModeReq(matchedMapping.modeReq); err != nil {
				return nil, err
			}
			return &tree.FuncExpr{
				Func: tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("default")),
				Exprs: tree.Exprs{
					tree.NewUnresolvedName(tree.NewCStr(matchedTarget.baseName, 1), tree.NewCStr(matchedMapping.baseCol, 1)),
				},
			}, nil
		}
		outAlias := rw.targetAliasOut
		if outAlias == "" && (len(rw.viewTargets) > 1 || len(rw.otherTables) > 0) {
			outAlias = matchedTarget.aliasOrigin
		} else if outAlias == "" && !rw.inSubquery && rw.strictTargetQualifier && matchedTarget.baseName != "" {
			outAlias = matchedTarget.baseName
		}
		return rw.substituteMapping(matchedMapping, outAlias)
	}
	if otherMatches == 1 {
		// Prevent a hidden column on a rewritten base table from colliding with an
		// unambiguous unqualified reference to another joined table.
		if rw.hasHiddenBaseCol(colLower) {
			return tree.NewUnresolvedName(tree.NewCStr(matchedOther.aliasOrigin, 1), tree.NewCStr(u.ColNameOrigin(), 1)), nil
		}
		return u, nil
	}

	// Not found in any view or joined table.
	if rw.inSubquery {
		if rw.hasHiddenBaseCol(colLower) {
			if rw.hasUnknownSubqueryCols {
				return nil, moerr.NewUnsupportedDML(rw.ctx.GetContext(), "correlated subquery with unresolved derived table columns in updatable view")
			}
			return nil, moerr.NewBadFieldError(rw.ctx.GetContext(), u.ColNameOrigin(), "where clause")
		}
		return u, nil
	}
	if len(rw.viewTargets) > 0 {
		return nil, moerr.NewBadFieldError(rw.ctx.GetContext(), u.ColNameOrigin(), "where clause")
	}
	return u, nil
}

func makeHiddenBaseColsSet(rv *resolvedUpdatableView) map[string]struct{} {
	hidden := make(map[string]struct{})
	if rv == nil || rv.baseTableDef == nil {
		return hidden
	}
	// Compute physical base column names absent from the view's logical exposed
	// column namespace (covering both omitted columns and renamed/aliased columns).
	exposedLogical := make(map[string]struct{}, len(rv.cols))
	for _, m := range rv.cols {
		if m.viewCol != "" {
			exposedLogical[m.viewCol] = struct{}{}
		}
	}
	for _, c := range visibleColsOfTableDef(rv.baseTableDef) {
		low := sqlcompat.ToLower(c.Name)
		if _, exposed := exposedLogical[low]; !exposed {
			hidden[low] = struct{}{}
		}
	}
	return hidden
}

func makeRewrittenBaseTableName(rv *resolvedUpdatableView) *tree.TableName {
	return tree.NewTableName(
		tree.Identifier(rv.baseName),
		tree.ObjectNamePrefix{
			SchemaName:     tree.Identifier(rv.baseDB),
			ExplicitSchema: rv.baseDB != "",
		},
		nil,
	)
}

func isAllDefaultInsertValues(rows *tree.Select, cols tree.IdentifierList) bool {
	if len(cols) != 0 || rows == nil {
		return false
	}
	vc, ok := rows.Select.(*tree.ValuesClause)
	if !ok || vc == nil || len(vc.Rows) == 0 {
		return false
	}
	for _, row := range vc.Rows {
		if len(row) != 0 {
			return false
		}
	}
	return true
}

func remapViewInsertColumns(
	ctx CompilerContext,
	rv *resolvedUpdatableView,
	rows *tree.Select,
	cols tree.IdentifierList,
	expandAllDefaults bool,
) (tree.IdentifierList, error) {
	if len(cols) == 0 {
		if isAllDefaultInsertValues(rows, cols) {
			if !expandAllDefaults {
				return cols, nil
			}
			// Materialize VALUES () into explicit DEFAULT slots matching the
			// view's logical column list so RowAlias resolution never exposes
			// hidden base columns and initInsertReplaceStmt accepts astCols != nil.
			if vc, ok := rows.Select.(*tree.ValuesClause); ok && vc != nil {
				for r := range vc.Rows {
					if len(vc.Rows[r]) == 0 {
						defaults := make(tree.Exprs, len(rv.cols))
						for i := range defaults {
							defaults[i] = &tree.DefaultVal{}
						}
						vc.Rows[r] = defaults
					}
				}
			}
		}
		mapped := make(tree.IdentifierList, len(rv.cols))
		for i, col := range rv.cols {
			mapped[i] = tree.Identifier(col.baseCol)
		}
		return mapped, nil
	}
	mapped := make(tree.IdentifierList, len(cols))
	for i, colIdent := range cols {
		m, found := rv.colMap[sqlcompat.ToLower(string(colIdent))]
		if !found {
			return nil, moerr.NewBadFieldError(ctx.GetContext(), string(colIdent), "field list")
		}
		mapped[i] = tree.Identifier(m.baseCol)
	}
	return mapped, nil
}

func rewriteInsertValuesClause(
	ctx CompilerContext,
	rows *tree.Select,
	tblName string,
	rv *resolvedUpdatableView,
	snapshot *Snapshot,
	isReplaceSet bool,
) error {
	if rows == nil {
		return nil
	}
	vc, ok := rows.Select.(*tree.ValuesClause)
	if !ok || vc == nil {
		return nil
	}
	lower := ctx.GetLowerCaseTableNames()
	targetScope := &viewTargetScope{
		alias:          viewLookupKey(tblName, lower),
		aliasOrigin:    tblName,
		viewDB:         rv.viewDB,
		viewName:       rv.viewName,
		baseDB:         rv.baseDB,
		baseName:       rv.baseName,
		colMap:         rv.colMap,
		hiddenBaseCols: makeHiddenBaseColsSet(rv),
	}
	rw := &viewExprRewriter{
		ctx:                     ctx,
		snapshot:                snapshot,
		viewTargets:             map[string]*viewTargetScope{targetScope.alias: targetScope},
		singleTarget:            targetScope,
		targetAliasOut:          "",
		replaceSetBareAsDefault: isReplaceSet,
		strictTargetQualifier:   true,
		allowProcedureLocals:    true,
	}
	for r := range vc.Rows {
		for c := range vc.Rows[r] {
			var err error
			if vc.Rows[r][c], err = rw.rewriteExpr(vc.Rows[r][c]); err != nil {
				return err
			}
		}
	}
	return nil
}

func rewriteInsertForUpdatableView(
	ctx CompilerContext,
	stmt *tree.Insert,
	snapshot *Snapshot,
) (*tree.Insert, *viewDMLPlanContext, error) {
	if stmt == nil || stmt.Table == nil {
		return stmt, nil, nil
	}
	tbl, ok := stmt.Table.(*tree.TableName)
	if !ok || tbl == nil {
		return stmt, nil, nil
	}
	dbName := string(tbl.SchemaName)
	if dbName == "" {
		dbName = ctx.DefaultDatabase()
	}
	tblName := string(tbl.ObjectName)
	_, tableDef, err := ctx.Resolve(dbName, tblName, snapshot)
	if err != nil || !viewTableDefIsView(tableDef) {
		return stmt, nil, err
	}
	if stmt.HasReturning() {
		return nil, nil, moerr.NewNotSupportedf(ctx.GetContext(), "DML RETURNING does not support view")
	}
	if tbl.AtTsExpr != nil || tbl.IcebergRef != nil {
		return nil, nil, nonUpdatableViewErr(ctx.GetContext(), tblName, "INSERT")
	}

	rv, err := resolveUpdatableView(ctx, dbName, tblName, snapshot, "INSERT")
	if err != nil {
		return nil, nil, err
	}
	if rv.hasDerivedCol || rv.hasDuplicateBaseCol || rv.hasMissingRequiredBase {
		return nil, nil, moerr.NewNonInsertableTable(ctx.GetContext(), tblName, "INSERT")
	}

	rewritten := cloneTreeNode(stmt)
	origViewCols := rewritten.Columns
	if len(origViewCols) == 0 {
		origViewCols = make(tree.IdentifierList, len(rv.cols))
		for i, col := range rv.cols {
			origViewCols[i] = tree.Identifier(col.viewCol)
		}
	}
	rewritten.Table = makeRewrittenBaseTableName(rv)
	rewritten.Columns, err = remapViewInsertColumns(ctx, rv, rewritten.Rows, rewritten.Columns, rewritten.RowAlias != nil)
	if err != nil {
		return nil, nil, err
	}
	if err = rewriteInsertValuesClause(ctx, rewritten.Rows, tblName, rv, snapshot, false); err != nil {
		return nil, nil, err
	}

	// Validate and map INSERT ... AS row_alias in the logical view namespace
	// before lowering to OndupUpdateBinder (matching resolveInsertAlias rules).
	var (
		rowAliasOrig   string
		rowAliasOut    string
		rowAliasColMap map[string]string
	)
	if rewritten.RowAlias != nil {
		rowAliasOrig = string(rewritten.RowAlias.Alias)
		if sqlcompat.EqualFold(rowAliasOrig, tblName) {
			return nil, nil, moerr.NewInvalidInputf(ctx.GetContext(), "not unique table/alias: '%s'", rowAliasOrig)
		}
		incomingNames := rewritten.RowAlias.Cols
		explicitRowAliasCols := len(incomingNames) > 0
		if !explicitRowAliasCols {
			incomingNames = origViewCols
		}
		if len(incomingNames) != len(origViewCols) {
			return nil, nil, moerr.NewInvalidInput(ctx.GetContext(), "insert column alias count does not match the target list")
		}
		rowAliasColMap = make(map[string]string, len(incomingNames))
		for i, name := range incomingNames {
			key := sqlcompat.ToLower(string(name))
			if _, dup := rowAliasColMap[key]; dup {
				return nil, nil, moerr.NewErrDupFieldName(ctx.GetContext(), name)
			}
			if explicitRowAliasCols {
				rowAliasColMap[key] = string(name)
			} else {
				rowAliasColMap[key] = string(rewritten.Columns[i])
			}
		}
		rowAliasOut = rowAliasOrig
		if sqlcompat.EqualFold(rowAliasOut, rv.baseName) {
			rowAliasOut = "__mo_view_row_alias"
			for sqlcompat.EqualFold(rowAliasOut, rv.baseName) {
				rowAliasOut += "_"
			}
			rewritten.RowAlias.Alias = tree.Identifier(rowAliasOut)
		}
	}

	// Rewrite ON DUPLICATE KEY UPDATE assignments (preserving [nil] sentinel for INSERT IGNORE).
	if len(rewritten.OnDuplicateUpdate) > 0 && !rewritten.IsIgnore() {
		lower := ctx.GetLowerCaseTableNames()
		targetScope := &viewTargetScope{
			alias:          viewLookupKey(tblName, lower),
			aliasOrigin:    tblName,
			viewDB:         rv.viewDB,
			viewName:       rv.viewName,
			baseDB:         rv.baseDB,
			baseName:       rv.baseName,
			colMap:         rv.colMap,
			hiddenBaseCols: makeHiddenBaseColsSet(rv),
		}
		rw := &viewExprRewriter{
			ctx:                   ctx,
			snapshot:              snapshot,
			viewTargets:           map[string]*viewTargetScope{targetScope.alias: targetScope},
			singleTarget:          targetScope,
			targetAliasOut:        "",
			rowAliasOrig:          rowAliasOrig,
			rowAliasOut:           rowAliasOut,
			rowAliasColMap:        rowAliasColMap,
			allowValuesFunc:       true,
			strictTargetQualifier: true,
			allowProcedureLocals:  true,
		}
		seenBase := make(map[string]string, len(rewritten.OnDuplicateUpdate))
		for _, ue := range rewritten.OnDuplicateUpdate {
			if ue == nil || len(ue.Names) == 0 {
				continue
			}
			if len(ue.Names) > 1 {
				return nil, nil, moerr.NewNYI(ctx.GetContext(), "unsupport expr")
			}
			lhs := ue.Names[0]
			if lhs.NumParts > 1 {
				if !sqlcompat.EqualFold(lhs.TblName(), tblName) {
					return nil, nil, moerr.NewBadFieldError(ctx.GetContext(), lhs.TblNameOrigin()+"."+lhs.ColNameOrigin(), "field list")
				}
				if lhs.DbName() != "" && !matchesBindingDatabase(lhs.DbName(), rv.viewDB, lower) {
					return nil, nil, moerr.NewBadFieldError(ctx.GetContext(), lhs.DbNameOrigin()+"."+lhs.TblNameOrigin()+"."+lhs.ColNameOrigin(), "field list")
				}
			}
			viewColLower := sqlcompat.ToLower(lhs.ColName())
			m, found := rv.colMap[viewColLower]
			if !found {
				return nil, nil, moerr.NewBadFieldError(ctx.GetContext(), lhs.ColNameOrigin(), "field list")
			}
			if m.baseCol == "" {
				return nil, nil, moerr.NewNonUpdatableTable(ctx.GetContext(), tblName, "UPDATE")
			}
			if prevViewCol, dup := seenBase[m.baseCol]; dup && prevViewCol != viewColLower {
				return nil, nil, moerr.NewNonUpdatableTable(ctx.GetContext(), tblName, "UPDATE")
			}
			seenBase[m.baseCol] = viewColLower
			ue.Names[0] = tree.NewUnresolvedName(tree.NewCStr(m.baseCol, 1))
			if ue.Expr, err = rw.rewriteExpr(ue.Expr); err != nil {
				return nil, nil, err
			}
		}
	}

	vctx := newViewDMLPlanContext(true, ctx.GetLowerCaseTableNames())
	vctx.addViewTarget(rv.baseName, rv)
	return rewritten, vctx, nil
}

func rewriteReplaceForUpdatableView(
	ctx CompilerContext,
	stmt *tree.Replace,
	snapshot *Snapshot,
) (*tree.Replace, *viewDMLPlanContext, error) {
	if stmt == nil || stmt.Table == nil {
		return stmt, nil, nil
	}
	tbl, ok := stmt.Table.(*tree.TableName)
	if !ok || tbl == nil {
		return stmt, nil, nil
	}
	dbName := string(tbl.SchemaName)
	if dbName == "" {
		dbName = ctx.DefaultDatabase()
	}
	tblName := string(tbl.ObjectName)
	_, tableDef, err := ctx.Resolve(dbName, tblName, snapshot)
	if err != nil || !viewTableDefIsView(tableDef) {
		return stmt, nil, err
	}
	if tbl.AtTsExpr != nil || tbl.IcebergRef != nil {
		return nil, nil, nonUpdatableViewErr(ctx.GetContext(), tblName, "REPLACE")
	}

	rv, err := resolveUpdatableView(ctx, dbName, tblName, snapshot, "REPLACE")
	if err != nil {
		return nil, nil, err
	}
	if rv.hasDerivedCol || rv.hasDuplicateBaseCol || rv.hasMissingRequiredBase {
		return nil, nil, moerr.NewNonInsertableTable(ctx.GetContext(), tblName, "REPLACE")
	}

	rewritten := cloneTreeNode(stmt)
	rewritten.Table = makeRewrittenBaseTableName(rv)
	rewritten.Columns, err = remapViewInsertColumns(ctx, rv, rewritten.Rows, rewritten.Columns, false)
	if err != nil {
		return nil, nil, err
	}
	if err = rewriteInsertValuesClause(ctx, rewritten.Rows, tblName, rv, snapshot, rewritten.IsSetFormat); err != nil {
		return nil, nil, err
	}

	vctx := newViewDMLPlanContext(true, ctx.GetLowerCaseTableNames())
	vctx.addViewTarget(rv.baseName, rv)
	return rewritten, vctx, nil
}

type tableExprEntry struct {
	schema           string
	name             string
	alias            string
	aliasKey         string
	hasExplicitAlias bool
	hasSnapshotRef   bool
	isView           bool
	tableDef         *plan.TableDef
}

func collectDMLTableEntries(
	ctx CompilerContext,
	exprs tree.TableExprs,
	ctes map[string]bool,
	snapshot *Snapshot,
	out *[]tableExprEntry,
) error {
	lower := ctx.GetLowerCaseTableNames()
	var walk func(tbl tree.TableExpr, alias string, explicitAlias bool) error
	walk = func(tbl tree.TableExpr, alias string, explicitAlias bool) error {
		switch t := tbl.(type) {
		case *tree.AliasedTableExpr:
			if t.As.Alias != "" {
				alias = string(t.As.Alias)
				explicitAlias = true
			}
			return walk(t.Expr, alias, explicitAlias)
		case *tree.ParenTableExpr:
			return walk(t.Expr, alias, explicitAlias)
		case *tree.JoinTableExpr:
			if err := walk(t.Left, "", false); err != nil {
				return err
			}
			return walk(t.Right, "", false)
		case *tree.TableName:
			name := string(t.ObjectName)
			schema := string(t.SchemaName)
			if schema == "" && ctes[viewLookupKey(name, lower)] {
				return nil
			}
			if schema == "" {
				schema = ctx.DefaultDatabase()
			}
			if alias == "" {
				alias = name
			}
			_, def, err := ctx.Resolve(schema, name, snapshot)
			if err != nil {
				return err
			}
			*out = append(*out, tableExprEntry{
				schema:           schema,
				name:             name,
				alias:            alias,
				aliasKey:         viewLookupKey(alias, lower),
				hasExplicitAlias: explicitAlias,
				hasSnapshotRef:   t.AtTsExpr != nil || t.IcebergRef != nil,
				isView:           viewTableDefIsView(def),
				tableDef:         def,
			})
			return nil
		default:
			return nil
		}
	}
	for _, e := range exprs {
		if err := walk(e, "", false); err != nil {
			return err
		}
	}
	return nil
}

type logicalJoinColKind uint8

const (
	joinColOrdinaryNonView logicalJoinColKind = iota
	joinColOrdinaryView
	joinColCoalescedView
	joinColCoalescedNonView
)

type logicalJoinCol struct {
	nameLower   string
	expr        tree.Expr
	modeReq     exprModeRequirement
	kind        logicalJoinColKind
	viewTarget  *viewTargetScope
	viewMapping viewColumnMapping
	ambiguous   bool
}

type logicalJoinSubtree struct {
	hasRewrittenView bool
	knownSchema      bool
	sourceCount      int
	hiddenBaseCols   map[string]struct{}
	cols             []logicalJoinCol
	colMap           map[string]logicalJoinCol
}

func (s *logicalJoinSubtree) hasHiddenBaseCol(colLower string) bool {
	if s == nil || len(s.hiddenBaseCols) == 0 {
		return false
	}
	_, ok := s.hiddenBaseCols[colLower]
	return ok
}

func unionHiddenBaseCols(a, b map[string]struct{}) map[string]struct{} {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(a)+len(b))
	for k := range a {
		out[k] = struct{}{}
	}
	for k := range b {
		out[k] = struct{}{}
	}
	return out
}

func makeLogicalJoinSubtree(
	cols []logicalJoinCol,
	hasView, known bool,
	sourceCount int,
	hiddenBaseCols map[string]struct{},
) logicalJoinSubtree {
	m := make(map[string]logicalJoinCol, len(cols))
	for _, c := range cols {
		if existing, dup := m[c.nameLower]; dup {
			existing.ambiguous = true
			existing.kind = joinColOrdinaryNonView
			existing.viewTarget = nil
			m[c.nameLower] = existing
		} else {
			m[c.nameLower] = c
		}
	}
	return logicalJoinSubtree{
		hasRewrittenView: hasView,
		knownSchema:      known,
		sourceCount:      sourceCount,
		hiddenBaseCols:   hiddenBaseCols,
		cols:             cols,
		colMap:           m,
	}
}

func mergeLogicalJoinSubtrees(
	left, right logicalJoinSubtree,
	commonCols []string,
	coalesced map[string]logicalJoinCol,
) logicalJoinSubtree {
	commonSet := make(map[string]struct{}, len(commonCols))
	for _, c := range commonCols {
		commonSet[c] = struct{}{}
	}
	out := make([]logicalJoinCol, 0, len(left.cols)+len(right.cols))
	for _, c := range commonCols {
		col := coalesced[c]
		col.expr = cloneTreeNode(col.expr)
		out = append(out, col)
	}
	for _, c := range left.cols {
		if _, skip := commonSet[c.nameLower]; skip {
			continue
		}
		out = append(out, c)
	}
	for _, c := range right.cols {
		if _, skip := commonSet[c.nameLower]; skip {
			continue
		}
		out = append(out, c)
	}
	return makeLogicalJoinSubtree(
		out,
		left.hasRewrittenView || right.hasRewrittenView,
		left.knownSchema && right.knownSchema,
		left.sourceCount+right.sourceCount,
		unionHiddenBaseCols(left.hiddenBaseCols, right.hiddenBaseCols),
	)
}

func buildCoalescedJoinExpr(joinType string, leftExpr, rightExpr tree.Expr) tree.Expr {
	switch joinType {
	case tree.JOIN_TYPE_RIGHT, tree.JOIN_TYPE_NATURAL_RIGHT:
		return cloneTreeNode(rightExpr)
	case tree.JOIN_TYPE_FULL, tree.JOIN_TYPE_NATURAL_FULL:
		return &tree.FuncExpr{
			Func: tree.FuncName2ResolvableFunctionReference(
				tree.NewUnresolvedName(tree.NewCStr("coalesce", 1)),
			),
			Exprs: tree.Exprs{cloneTreeNode(leftExpr), cloneTreeNode(rightExpr)},
		}
	default:
		return cloneTreeNode(leftExpr)
	}
}

func buildCoalescedJoinModeReq(joinType string, leftReq, rightReq exprModeRequirement) exprModeRequirement {
	switch joinType {
	case tree.JOIN_TYPE_RIGHT, tree.JOIN_TYPE_NATURAL_RIGHT:
		return rightReq
	case tree.JOIN_TYPE_FULL, tree.JOIN_TYPE_NATURAL_FULL:
		return leftReq | rightReq
	default:
		return leftReq
	}
}

func nonNaturalJoinType(joinType string) string {
	switch joinType {
	case tree.JOIN_TYPE_NATURAL_LEFT:
		return tree.JOIN_TYPE_LEFT
	case tree.JOIN_TYPE_NATURAL_RIGHT:
		return tree.JOIN_TYPE_RIGHT
	case tree.JOIN_TYPE_NATURAL_FULL:
		return tree.JOIN_TYPE_FULL
	default:
		return tree.JOIN_TYPE_INNER
	}
}

func isNaturalJoinType(joinType string) bool {
	switch joinType {
	case tree.JOIN_TYPE_NATURAL, tree.JOIN_TYPE_NATURAL_LEFT, tree.JOIN_TYPE_NATURAL_RIGHT, tree.JOIN_TYPE_NATURAL_FULL:
		return true
	default:
		return false
	}
}

func logicalJoinSubtreeFromSchema(alias string, sch subquerySourceSchema) logicalJoinSubtree {
	names := make([]string, 0, len(sch.cols))
	for c := range sch.cols {
		names = append(names, c)
	}
	slices.Sort(names)
	cols := make([]logicalJoinCol, 0, len(names))
	for _, c := range names {
		var expr tree.Expr
		if alias != "" {
			expr = tree.NewUnresolvedName(tree.NewCStr(alias, 1), tree.NewCStr(c, 1))
		} else {
			expr = tree.NewUnresolvedName(tree.NewCStr(c, 1))
		}
		cols = append(cols, logicalJoinCol{nameLower: c, expr: expr, kind: joinColOrdinaryNonView})
	}
	return makeLogicalJoinSubtree(cols, false, sch.known, 1, nil)
}

func logicalJoinSubtreeFromColIdents(alias string, idents tree.IdentifierList, hasView bool, hiddenBaseCols map[string]struct{}) logicalJoinSubtree {
	cols := make([]logicalJoinCol, 0, len(idents))
	for _, c := range idents {
		name := string(c)
		var expr tree.Expr
		if alias != "" {
			expr = tree.NewUnresolvedName(tree.NewCStr(alias, 1), tree.NewCStr(name, 1))
		} else {
			expr = tree.NewUnresolvedName(tree.NewCStr(name, 1))
		}
		cols = append(cols, logicalJoinCol{nameLower: sqlcompat.ToLower(name), expr: expr, kind: joinColOrdinaryNonView})
	}
	return makeLogicalJoinSubtree(cols, hasView, true, 1, hiddenBaseCols)
}

func replaceViewTableExprs(
	ctx CompilerContext,
	exprs tree.TableExprs,
	replacements map[string]*resolvedUpdatableView,
	entryByAlias map[string]tableExprEntry,
	rw *viewExprRewriter,
) error {
	lower := ctx.GetLowerCaseTableNames()
	var snapshot *Snapshot
	var cteSchemas map[string]subquerySourceSchema
	var targetMode viewBindingMode
	if rw != nil {
		snapshot = rw.snapshot
		cteSchemas = rw.cteSchemas
		targetMode = rw.targetBindingMode
	}
	colsForEntry := func(alias string) logicalJoinSubtree {
		key := viewLookupKey(alias, lower)
		if rv, matched := replacements[key]; matched {
			var vt *viewTargetScope
			if rw != nil {
				vt = rw.viewTargets[key]
			}
			cols := make([]logicalJoinCol, 0, len(rv.cols))
			for _, m := range rv.cols {
				cols = append(cols, logicalJoinCol{
					nameLower:   m.viewCol,
					expr:        wrapForSubstitution(m.baseExpr, alias, false),
					modeReq:     m.modeReq,
					kind:        joinColOrdinaryView,
					viewTarget:  vt,
					viewMapping: m,
				})
			}
			var hidden map[string]struct{}
			if vt != nil {
				hidden = vt.hiddenBaseCols
			} else {
				hidden = makeHiddenBaseColsSet(rv)
			}
			return makeLogicalJoinSubtree(cols, true, true, 1, hidden)
		}
		if e, ok := entryByAlias[key]; ok && e.tableDef != nil {
			vis := visibleColsOfTableDef(e.tableDef)
			if len(vis) == 0 {
				return logicalJoinSubtree{sourceCount: 1}
			}
			cols := make([]logicalJoinCol, 0, len(vis))
			for _, c := range vis {
				cols = append(cols, logicalJoinCol{
					nameLower: sqlcompat.ToLower(c.Name),
					expr:      tree.NewUnresolvedName(tree.NewCStr(alias, 1), tree.NewCStr(c.Name, 1)),
					kind:      joinColOrdinaryNonView,
				})
			}
			return makeLogicalJoinSubtree(cols, false, true, 1, nil)
		}
		return logicalJoinSubtree{sourceCount: 1}
	}

	var replaceOne func(tbl tree.TableExpr, alias string) (tree.TableExpr, logicalJoinSubtree, error)
	replaceOne = func(tbl tree.TableExpr, alias string) (tree.TableExpr, logicalJoinSubtree, error) {
		switch t := tbl.(type) {
		case *tree.AliasedTableExpr:
			effAlias := alias
			if t.As.Alias != "" {
				effAlias = string(t.As.Alias)
			}
			if tn, ok := unwrapTableName(t.Expr); ok {
				if effAlias == "" {
					effAlias = string(tn.ObjectName)
				}
				key := viewLookupKey(effAlias, lower)
				if rv, matched := replacements[key]; matched {
					t.Expr = makeRewrittenBaseTableName(rv)
					t.As.Alias = tree.Identifier(effAlias)
					return t, colsForEntry(effAlias), nil
				}
				if len(t.As.Cols) > 0 {
					return t, logicalJoinSubtreeFromColIdents(effAlias, t.As.Cols, false, nil), nil
				}
				if tn.SchemaName == "" {
					if cteSch, isCTE := cteSchemas[viewLookupKey(string(tn.ObjectName), lower)]; isCTE {
						return t, logicalJoinSubtreeFromSchema(effAlias, cteSch), nil
					}
				}
				return t, colsForEntry(effAlias), nil
			}
			var sub logicalJoinSubtree
			var err error
			t.Expr, sub, err = replaceOne(t.Expr, effAlias)
			if err != nil {
				return nil, logicalJoinSubtree{}, err
			}
			if len(t.As.Cols) > 0 {
				return t, logicalJoinSubtreeFromColIdents(effAlias, t.As.Cols, sub.hasRewrittenView, sub.hiddenBaseCols), nil
			}
			return t, sub, nil
		case *tree.ParenTableExpr:
			var sub logicalJoinSubtree
			var err error
			t.Expr, sub, err = replaceOne(t.Expr, alias)
			return t, sub, err
		case *tree.JoinTableExpr:
			var leftSub, rightSub logicalJoinSubtree
			var err error
			if t.Left, leftSub, err = replaceOne(t.Left, ""); err != nil {
				return nil, logicalJoinSubtree{}, err
			}
			if t.Right == nil {
				return t, leftSub, nil
			}
			if t.Right, rightSub, err = replaceOne(t.Right, ""); err != nil {
				return nil, logicalJoinSubtree{}, err
			}
			hasView := leftSub.hasRewrittenView || rightSub.hasRewrittenView
			switch cond := t.Cond.(type) {
			case *tree.OnJoinCond:
				onScope := mergeLogicalJoinSubtrees(leftSub, rightSub, nil, nil)
				if cond != nil && rw != nil {
					prevScope := rw.joinScope
					rw.joinScope = &onScope
					cond.Expr, err = rw.rewriteExpr(cond.Expr)
					rw.joinScope = prevScope
					if err != nil {
						return nil, logicalJoinSubtree{}, err
					}
				}
				return t, onScope, nil
			case *tree.UsingJoinCond:
				if hasView {
					if !leftSub.knownSchema || !rightSub.knownSchema {
						return nil, logicalJoinSubtree{}, moerr.NewUnsupportedDML(ctx.GetContext(), "USING join on updatable view with derived source")
					}
					var onExpr tree.Expr
					commonCols := make([]string, 0, len(cond.Cols))
					seenCommon := make(map[string]struct{}, len(cond.Cols))
					localCoalesced := make(map[string]logicalJoinCol, len(cond.Cols))
					for _, colIdent := range cond.Cols {
						colLower := sqlcompat.ToLower(string(colIdent))
						lc, lok := leftSub.colMap[colLower]
						rc, rok := rightSub.colMap[colLower]
						if !lok || !rok {
							return nil, logicalJoinSubtree{}, moerr.NewBadFieldError(ctx.GetContext(), string(colIdent), "from clause")
						}
						if lc.ambiguous || rc.ambiguous {
							return nil, logicalJoinSubtree{}, moerr.NewInternalErrorf(ctx.GetContext(), "Column '%v' in from clause is ambiguous", string(colIdent))
						}
						if !modeCompatible(lc.modeReq, targetMode) || !modeCompatible(rc.modeReq, targetMode) {
							return nil, logicalJoinSubtree{}, moerr.NewUnsupportedDML(ctx.GetContext(), "derived column crosses incompatible view binding mode in DML")
						}
						eq := tree.NewComparisonExpr(tree.EQUAL, cloneTreeNode(lc.expr), cloneTreeNode(rc.expr))
						if onExpr == nil {
							onExpr = eq
						} else {
							onExpr = tree.NewAndExpr(onExpr, eq)
						}
						if _, dup := seenCommon[colLower]; !dup {
							seenCommon[colLower] = struct{}{}
							commonCols = append(commonCols, colLower)
							localCoalesced[colLower] = logicalJoinCol{
								nameLower: colLower,
								expr:      buildCoalescedJoinExpr(t.JoinType, lc.expr, rc.expr),
								modeReq:   buildCoalescedJoinModeReq(t.JoinType, lc.modeReq, rc.modeReq),
								kind:      joinColCoalescedView,
							}
						}
					}
					if onExpr == nil {
						onExpr = tree.NewNumVal(int64(1), "1", false, tree.P_int64)
					}
					t.Cond = &tree.OnJoinCond{Expr: onExpr}
					return t, mergeLogicalJoinSubtrees(leftSub, rightSub, commonCols, localCoalesced), nil
				}
				if leftSub.knownSchema && rightSub.knownSchema {
					commonCols := make([]string, 0, len(cond.Cols))
					seenCommon := make(map[string]struct{}, len(cond.Cols))
					localCoalesced := make(map[string]logicalJoinCol, len(cond.Cols))
					valid := true
					for _, colIdent := range cond.Cols {
						colLower := sqlcompat.ToLower(string(colIdent))
						lc, lok := leftSub.colMap[colLower]
						rc, rok := rightSub.colMap[colLower]
						if !lok || !rok || lc.ambiguous || rc.ambiguous {
							valid = false
							break
						}
						if _, dup := seenCommon[colLower]; !dup {
							seenCommon[colLower] = struct{}{}
							commonCols = append(commonCols, colLower)
							localCoalesced[colLower] = logicalJoinCol{
								nameLower: colLower,
								expr:      buildCoalescedJoinExpr(t.JoinType, lc.expr, rc.expr),
								modeReq:   buildCoalescedJoinModeReq(t.JoinType, lc.modeReq, rc.modeReq),
								kind:      joinColCoalescedNonView,
							}
						}
					}
					if valid {
						return t, mergeLogicalJoinSubtrees(leftSub, rightSub, commonCols, localCoalesced), nil
					}
				}
				return t, mergeLogicalJoinSubtrees(leftSub, rightSub, nil, nil), nil
			default:
				if hasView && isNaturalJoinType(t.JoinType) {
					if !leftSub.knownSchema || !rightSub.knownSchema {
						return nil, logicalJoinSubtree{}, moerr.NewUnsupportedDML(ctx.GetContext(), "NATURAL join on updatable view with derived source")
					}
					var onExpr tree.Expr
					var commonCols []string
					seenCommon := make(map[string]struct{})
					localCoalesced := make(map[string]logicalJoinCol)
					for _, rc := range rightSub.cols {
						lc, lok := leftSub.colMap[rc.nameLower]
						if !lok {
							continue
						}
						if lc.ambiguous || rc.ambiguous {
							return nil, logicalJoinSubtree{}, moerr.NewInternalErrorf(ctx.GetContext(), "Column '%v' in from clause is ambiguous", rc.nameLower)
						}
						if !modeCompatible(lc.modeReq, targetMode) || !modeCompatible(rc.modeReq, targetMode) {
							return nil, logicalJoinSubtree{}, moerr.NewUnsupportedDML(ctx.GetContext(), "derived column crosses incompatible view binding mode in DML")
						}
						eq := tree.NewComparisonExpr(tree.EQUAL, cloneTreeNode(lc.expr), cloneTreeNode(rc.expr))
						if onExpr == nil {
							onExpr = eq
						} else {
							onExpr = tree.NewAndExpr(onExpr, eq)
						}
						if _, dup := seenCommon[rc.nameLower]; !dup {
							seenCommon[rc.nameLower] = struct{}{}
							commonCols = append(commonCols, rc.nameLower)
							localCoalesced[rc.nameLower] = logicalJoinCol{
								nameLower: rc.nameLower,
								expr:      buildCoalescedJoinExpr(t.JoinType, lc.expr, rc.expr),
								modeReq:   buildCoalescedJoinModeReq(t.JoinType, lc.modeReq, rc.modeReq),
								kind:      joinColCoalescedView,
							}
						}
					}
					t.JoinType = nonNaturalJoinType(t.JoinType)
					if onExpr != nil {
						t.Cond = &tree.OnJoinCond{Expr: onExpr}
					} else {
						t.Cond = &tree.OnJoinCond{Expr: tree.NewComparisonExpr(
							tree.EQUAL,
							tree.NewNumVal(int64(1), "1", false, tree.P_int64),
							tree.NewNumVal(int64(1), "1", false, tree.P_int64),
						)}
					}
					return t, mergeLogicalJoinSubtrees(leftSub, rightSub, commonCols, localCoalesced), nil
				}
				if !hasView && isNaturalJoinType(t.JoinType) && leftSub.knownSchema && rightSub.knownSchema {
					var commonCols []string
					seenCommon := make(map[string]struct{})
					localCoalesced := make(map[string]logicalJoinCol)
					valid := true
					for _, rc := range rightSub.cols {
						lc, lok := leftSub.colMap[rc.nameLower]
						if !lok {
							continue
						}
						if lc.ambiguous || rc.ambiguous {
							valid = false
							break
						}
						if _, dup := seenCommon[rc.nameLower]; !dup {
							seenCommon[rc.nameLower] = struct{}{}
							commonCols = append(commonCols, rc.nameLower)
							localCoalesced[rc.nameLower] = logicalJoinCol{
								nameLower: rc.nameLower,
								expr:      buildCoalescedJoinExpr(t.JoinType, lc.expr, rc.expr),
								modeReq:   buildCoalescedJoinModeReq(t.JoinType, lc.modeReq, rc.modeReq),
								kind:      joinColCoalescedNonView,
							}
						}
					}
					if valid {
						return t, mergeLogicalJoinSubtrees(leftSub, rightSub, commonCols, localCoalesced), nil
					}
				}
				return t, mergeLogicalJoinSubtrees(leftSub, rightSub, nil, nil), nil
			}
		case *tree.TableName:
			effAlias := alias
			if effAlias == "" {
				effAlias = string(t.ObjectName)
			}
			key := viewLookupKey(effAlias, lower)
			if rv, matched := replacements[key]; matched {
				return &tree.AliasedTableExpr{
					Expr: makeRewrittenBaseTableName(rv),
					As:   tree.AliasClause{Alias: tree.Identifier(effAlias)},
				}, colsForEntry(effAlias), nil
			}
			if t.SchemaName == "" {
				if cteSch, isCTE := cteSchemas[viewLookupKey(string(t.ObjectName), lower)]; isCTE {
					return t, logicalJoinSubtreeFromSchema(effAlias, cteSch), nil
				}
			}
			return t, colsForEntry(effAlias), nil
		case *tree.Select:
			sch := collectSelectOutputSchema(ctx, t, snapshot, ctx.DefaultDatabase(), cteSchemas)
			return t, logicalJoinSubtreeFromSchema(alias, sch), nil
		case *tree.ParenSelect:
			sch := collectSelectOutputSchema(ctx, t.Select, snapshot, ctx.DefaultDatabase(), cteSchemas)
			return t, logicalJoinSubtreeFromSchema(alias, sch), nil
		default:
			return tbl, logicalJoinSubtree{sourceCount: 1}, nil
		}
	}
	var rootScope logicalJoinSubtree
	hasRoot := false
	for i := range exprs {
		var sub logicalJoinSubtree
		var err error
		if exprs[i], sub, err = replaceOne(exprs[i], ""); err != nil {
			return err
		}
		if !hasRoot {
			rootScope = sub
			hasRoot = true
		} else {
			rootScope = mergeLogicalJoinSubtrees(rootScope, sub, nil, nil)
		}
	}
	if rw != nil && hasRoot {
		rw.joinScope = &rootScope
	}
	return nil
}

func unwrapTableName(tbl tree.TableExpr) (*tree.TableName, bool) {
	for {
		switch t := tbl.(type) {
		case *tree.ParenTableExpr:
			tbl = t.Expr
		case *tree.TableName:
			return t, true
		default:
			return nil, false
		}
	}
}

func rewriteUpdateForUpdatableView(
	ctx CompilerContext,
	stmt *tree.Update,
	snapshot *Snapshot,
) (*tree.Update, *viewDMLPlanContext, error) {
	if stmt == nil || len(stmt.Tables) == 0 {
		return stmt, nil, nil
	}
	lower := ctx.GetLowerCaseTableNames()
	ctes := make(map[string]bool)
	if stmt.With != nil {
		for _, cte := range stmt.With.CTEs {
			if cte != nil {
				ctes[viewLookupKey(string(cte.Name.Alias), lower)] = true
			}
		}
	}

	var entries []tableExprEntry
	if err := collectDMLTableEntries(ctx, stmt.Tables, ctes, snapshot, &entries); err != nil {
		return nil, nil, err
	}
	hasAnyView := false
	for _, e := range entries {
		if e.isView {
			hasAnyView = true
			break
		}
	}
	if !hasAnyView {
		return stmt, nil, nil
	}

	// Also collect PG-style UPDATE ... FROM entries for unqualified column disambiguation.
	var fromEntries []tableExprEntry
	if stmt.From != nil && len(stmt.From.Tables) > 0 {
		if err := collectDMLTableEntries(ctx, stmt.From.Tables, ctes, snapshot, &fromEntries); err != nil {
			return nil, nil, err
		}
	}

	// Determine which entries in stmt.Tables are targeted by SET clauses.
	entryByAlias := make(map[string]tableExprEntry, len(entries))
	entryCols := make(map[string]map[string]struct{}, len(entries))
	for _, e := range entries {
		entryByAlias[e.aliasKey] = e
		cols := make(map[string]struct{})
		for _, c := range visibleColsOfTableDef(e.tableDef) {
			cols[sqlcompat.ToLower(c.Name)] = struct{}{}
		}
		entryCols[e.aliasKey] = cols
	}

	targetedAliases := make(map[string]bool)
	for _, ue := range stmt.Exprs {
		if ue == nil || len(ue.Names) == 0 {
			continue
		}
		lhs := ue.Names[0]
		if lhs.NumParts > 1 {
			tblKey := viewLookupKey(lhs.TblName(), lower)
			if _, ok := entryByAlias[tblKey]; ok {
				targetedAliases[tblKey] = true
			}
			continue
		}
		colLower := sqlcompat.ToLower(lhs.ColName())
		for alias, cols := range entryCols {
			if _, ok := cols[colLower]; ok {
				targetedAliases[alias] = true
			}
		}
	}

	// Resolve every view entry that is targeted by SET.
	resolvedViews := make(map[string]*resolvedUpdatableView)
	for _, e := range entries {
		if !e.isView {
			continue
		}
		if !targetedAliases[e.aliasKey] && len(entries) > 1 {
			continue
		}
		if stmt.HasReturning() {
			return nil, nil, moerr.NewNotSupportedf(ctx.GetContext(), "DML RETURNING does not support view")
		}
		if e.hasSnapshotRef {
			return nil, nil, nonUpdatableViewErr(ctx.GetContext(), e.name, "UPDATE")
		}
		// Single-table UPDATE on a view always targets that view even if SET references an invalid column.
		rv, err := resolveUpdatableView(ctx, e.schema, e.name, snapshot, "UPDATE")
		if err != nil {
			return nil, nil, err
		}
		resolvedViews[e.aliasKey] = rv
	}
	if len(resolvedViews) == 0 {
		return stmt, nil, nil
	}

	rewritten := cloneTreeNode(stmt)

	viewTargets := make(map[string]*viewTargetScope, len(resolvedViews))
	otherTables := make(map[string]*nonViewTableScope)
	var singleTarget *viewTargetScope
	for _, e := range entries {
		if rv, isTarget := resolvedViews[e.aliasKey]; isTarget {
			scope := &viewTargetScope{
				alias:            e.aliasKey,
				aliasOrigin:      e.alias,
				viewDB:           rv.viewDB,
				viewName:         rv.viewName,
				baseDB:           rv.baseDB,
				baseName:         rv.baseName,
				hasExplicitAlias: e.hasExplicitAlias,
				colMap:           rv.colMap,
				hiddenBaseCols:   makeHiddenBaseColsSet(rv),
			}
			viewTargets[e.aliasKey] = scope
			if len(entries) == 1 && len(fromEntries) == 0 {
				singleTarget = scope
			}
		} else {
			otherTables[e.aliasKey] = &nonViewTableScope{
				alias:       e.aliasKey,
				aliasOrigin: e.alias,
				cols:        entryCols[e.aliasKey],
			}
		}
	}
	for _, fe := range fromEntries {
		cols := make(map[string]struct{})
		for _, c := range visibleColsOfTableDef(fe.tableDef) {
			cols[sqlcompat.ToLower(c.Name)] = struct{}{}
		}
		otherTables[fe.aliasKey] = &nonViewTableScope{
			alias:       fe.aliasKey,
			aliasOrigin: fe.alias,
			cols:        cols,
		}
	}

	targetAliasOut := ""
	if singleTarget != nil {
		targetAliasOut = singleTarget.aliasOrigin
	}
	cteSchemas := collectWithCTESchemas(ctx, stmt.With, snapshot, ctx.DefaultDatabase(), nil)
	rw := &viewExprRewriter{
		ctx:                  ctx,
		snapshot:             snapshot,
		viewTargets:          viewTargets,
		otherTables:          otherTables,
		singleTarget:         singleTarget,
		targetAliasOut:       targetAliasOut,
		cteSchemas:           cteSchemas,
		allowProcedureLocals: true,
	}

	// Replace view targets in stmt.Tables first (also lowering USING/NATURAL joins
	// against logical view columns and recording scope-local join output columns).
	if err := replaceViewTableExprs(ctx, rewritten.Tables, resolvedViews, entryByAlias, rw); err != nil {
		return nil, nil, err
	}
	if rewritten.From != nil && len(rewritten.From.Tables) > 0 {
		fromByAlias := make(map[string]tableExprEntry, len(fromEntries))
		for _, fe := range fromEntries {
			fromByAlias[fe.aliasKey] = fe
		}
		fromRW := &viewExprRewriter{
			ctx:                  ctx,
			snapshot:             snapshot,
			cteSchemas:           cteSchemas,
			allowProcedureLocals: true,
		}
		if err := replaceViewTableExprs(ctx, rewritten.From.Tables, nil, fromByAlias, fromRW); err != nil {
			return nil, nil, err
		}
		if rw.joinScope != nil && fromRW.joinScope != nil {
			merged := mergeLogicalJoinSubtrees(*rw.joinScope, *fromRW.joinScope, nil, nil)
			rw.joinScope = &merged
		}
	}

	// Validate and rewrite SET LHS + RHS.
	seenBasePerTarget := make(map[string]map[string]string, len(resolvedViews))
	for _, ue := range rewritten.Exprs {
		if ue == nil || len(ue.Names) == 0 {
			continue
		}
		if len(ue.Names) > 1 {
			return nil, nil, moerr.NewNYI(ctx.GetContext(), "unsupport expr")
		}
		lhs := ue.Names[0]
		colLower := sqlcompat.ToLower(lhs.ColName())
		var targetAlias string
		if lhs.NumParts > 1 {
			tblKey := viewLookupKey(lhs.TblName(), lower)
			if target, isView := viewTargets[tblKey]; isView {
				if lhs.DbName() != "" {
					if target.hasExplicitAlias || !matchesBindingDatabase(lhs.DbName(), target.viewDB, lower) {
						return nil, nil, moerr.NewBadFieldError(ctx.GetContext(), lhs.DbNameOrigin()+"."+lhs.TblNameOrigin()+"."+lhs.ColNameOrigin(), "field list")
					}
				}
				targetAlias = tblKey
			}
		} else if rw.joinScope != nil {
			if jc, ok := rw.joinScope.colMap[colLower]; ok {
				if jc.ambiguous {
					return nil, nil, moerr.NewInternalErrorf(ctx.GetContext(), "Column '%v' in field list is ambiguous", lhs.ColNameOrigin())
				}
				if !rw.joinScope.knownSchema {
					return nil, nil, moerr.NewUnsupportedDML(ctx.GetContext(), "unqualified column reference with unresolved join source in updatable view DML")
				}
				switch jc.kind {
				case joinColOrdinaryView:
					if jc.viewTarget != nil {
						targetAlias = jc.viewTarget.alias
					}
				case joinColCoalescedView, joinColCoalescedNonView:
					return nil, nil, moerr.NewInternalErrorf(ctx.GetContext(), "Column '%v' in field list is ambiguous", lhs.ColNameOrigin())
				case joinColOrdinaryNonView:
					if rw.joinScope.hasHiddenBaseCol(colLower) {
						if qualified, ok := jc.expr.(*tree.UnresolvedName); ok {
							ue.Names[0] = cloneTreeNode(qualified)
						}
					}
				}
			} else if !rw.joinScope.knownSchema {
				if rw.joinScope.hasHiddenBaseCol(colLower) {
					return nil, nil, moerr.NewUnsupportedDML(ctx.GetContext(), "unqualified column reference with unresolved join source in updatable view DML")
				}
			} else if len(rw.viewTargets) > 0 {
				return nil, nil, moerr.NewBadFieldError(ctx.GetContext(), lhs.ColNameOrigin(), "field list")
			}
		}

		if targetAlias != "" {
			vt := viewTargets[targetAlias]
			m, found := vt.colMap[colLower]
			if !found {
				return nil, nil, moerr.NewBadFieldError(ctx.GetContext(), lhs.ColNameOrigin(), "field list")
			}
			if m.baseCol == "" {
				return nil, nil, moerr.NewNonUpdatableTable(ctx.GetContext(), vt.viewName, "UPDATE")
			}
			seen := seenBasePerTarget[targetAlias]
			if seen == nil {
				seen = make(map[string]string)
				seenBasePerTarget[targetAlias] = seen
			}
			if prevViewCol, dup := seen[m.baseCol]; dup && prevViewCol != colLower {
				return nil, nil, moerr.NewNonUpdatableTable(ctx.GetContext(), vt.viewName, "UPDATE")
			}
			seen[m.baseCol] = colLower
			ue.Names[0] = tree.NewUnresolvedName(tree.NewCStr(vt.aliasOrigin, 1), tree.NewCStr(m.baseCol, 1))
		}

		var err error
		if ue.Expr, err = rw.rewriteExpr(ue.Expr); err != nil {
			return nil, nil, err
		}
	}

	if rewritten.Where != nil {
		var err error
		if rewritten.Where.Expr, err = rw.rewriteExpr(rewritten.Where.Expr); err != nil {
			return nil, nil, err
		}
	}
	for i := range rewritten.OrderBy {
		if rewritten.OrderBy[i] != nil {
			var err error
			if rewritten.OrderBy[i].Expr, err = rw.rewriteExpr(rewritten.OrderBy[i].Expr); err != nil {
				return nil, nil, err
			}
		}
	}

	// View WHERE predicates are bound per target occurrence in QueryBuilder.buildTable
	// BEFORE join null-extension (preserving outer joins, lexical scope, and legacy modes).
	vctx := newViewDMLPlanContext(false, lower)
	for _, e := range entries {
		if rv, ok := resolvedViews[e.aliasKey]; ok {
			vctx.addViewTarget(e.alias, rv)
		} else if targetedAliases[e.aliasKey] && e.tableDef != nil {
			vctx.addDirectTarget(e.alias, e.tableDef.TblId)
		}
	}
	return rewritten, vctx, nil
}

func rewriteDeleteForUpdatableView(
	ctx CompilerContext,
	stmt *tree.Delete,
	snapshot *Snapshot,
) (*tree.Delete, *viewDMLPlanContext, error) {
	if stmt == nil || len(stmt.Tables) == 0 {
		return stmt, nil, nil
	}
	lower := ctx.GetLowerCaseTableNames()
	ctes := make(map[string]bool)
	if stmt.With != nil {
		for _, cte := range stmt.With.CTEs {
			if cte != nil {
				ctes[viewLookupKey(string(cte.Name.Alias), lower)] = true
			}
		}
	}

	sourceExprs := stmt.Tables
	if len(stmt.TableRefs) > 0 {
		sourceExprs = stmt.TableRefs
	}
	var sourceEntries []tableExprEntry
	if err := collectDMLTableEntries(ctx, sourceExprs, ctes, snapshot, &sourceEntries); err != nil {
		return nil, nil, err
	}
	hasAnyView := false
	for _, e := range sourceEntries {
		if e.isView {
			hasAnyView = true
			break
		}
	}
	if !hasAnyView {
		return stmt, nil, nil
	}

	// Validate original DELETE target/source schema & alias matches BEFORE any rewriting.
	if _, err := resolveDeleteTargetAliases(ctx, stmt); err != nil {
		return nil, nil, err
	}

	// Collect target aliases named in stmt.Tables.
	targetAliasSet := make(map[string]bool, len(stmt.Tables))
	for _, tbl := range stmt.Tables {
		alias := ""
		if at, ok := tbl.(*tree.AliasedTableExpr); ok {
			if at.As.Alias != "" {
				alias = string(at.As.Alias)
			}
			tbl = at.Expr
		}
		if tn, ok := unwrapTableName(tbl); ok && tn != nil {
			if alias == "" {
				alias = string(tn.ObjectName)
			}
			targetAliasSet[viewLookupKey(alias, lower)] = true
		}
	}

	resolvedViews := make(map[string]*resolvedUpdatableView)
	entryByAlias := make(map[string]tableExprEntry, len(sourceEntries))
	for _, e := range sourceEntries {
		entryByAlias[e.aliasKey] = e
		if !e.isView || !targetAliasSet[e.aliasKey] {
			continue
		}
		if stmt.HasReturning() {
			return nil, nil, moerr.NewNotSupportedf(ctx.GetContext(), "DML RETURNING does not support view")
		}
		if e.hasSnapshotRef {
			return nil, nil, nonUpdatableViewErr(ctx.GetContext(), e.name, "DELETE")
		}
		rv, err := resolveUpdatableView(ctx, e.schema, e.name, snapshot, "DELETE")
		if err != nil {
			return nil, nil, err
		}
		resolvedViews[e.aliasKey] = rv
	}
	if len(resolvedViews) == 0 {
		return stmt, nil, nil
	}

	rewritten := cloneTreeNode(stmt)

	viewTargets := make(map[string]*viewTargetScope, len(resolvedViews))
	otherTables := make(map[string]*nonViewTableScope)
	var singleTarget *viewTargetScope
	for _, e := range sourceEntries {
		if rv, isTarget := resolvedViews[e.aliasKey]; isTarget {
			scope := &viewTargetScope{
				alias:            e.aliasKey,
				aliasOrigin:      e.alias,
				viewDB:           rv.viewDB,
				viewName:         rv.viewName,
				baseDB:           rv.baseDB,
				baseName:         rv.baseName,
				hasExplicitAlias: e.hasExplicitAlias,
				colMap:           rv.colMap,
				hiddenBaseCols:   makeHiddenBaseColsSet(rv),
			}
			viewTargets[e.aliasKey] = scope
			if len(sourceEntries) == 1 {
				singleTarget = scope
			}
		} else {
			cols := make(map[string]struct{})
			for _, c := range visibleColsOfTableDef(e.tableDef) {
				cols[sqlcompat.ToLower(c.Name)] = struct{}{}
			}
			otherTables[e.aliasKey] = &nonViewTableScope{
				alias:       e.aliasKey,
				aliasOrigin: e.alias,
				cols:        cols,
			}
		}
	}

	targetAliasOut := ""
	if singleTarget != nil {
		targetAliasOut = singleTarget.aliasOrigin
	}
	cteSchemas := collectWithCTESchemas(ctx, stmt.With, snapshot, ctx.DefaultDatabase(), nil)
	rw := &viewExprRewriter{
		ctx:                  ctx,
		snapshot:             snapshot,
		viewTargets:          viewTargets,
		otherTables:          otherTables,
		singleTarget:         singleTarget,
		targetAliasOut:       targetAliasOut,
		cteSchemas:           cteSchemas,
		allowProcedureLocals: true,
	}

	if len(rewritten.TableRefs) > 0 {
		if err := replaceViewTableExprs(ctx, rewritten.TableRefs, resolvedViews, entryByAlias, rw); err != nil {
			return nil, nil, err
		}
		// After target/source schema validation succeeded above, normalize explicit-schema
		// view target names in stmt.Tables (e.g. DELETE db.v FROM db.v) to match the alias.
		for i, tbl := range rewritten.Tables {
			if at, ok := tbl.(*tree.AliasedTableExpr); ok {
				tbl = at.Expr
			}
			if tn, ok := unwrapTableName(tbl); ok && tn != nil {
				if _, isTarget := resolvedViews[viewLookupKey(string(tn.ObjectName), lower)]; isTarget {
					rewritten.Tables[i] = tree.NewTableName(tn.ObjectName, tree.ObjectNamePrefix{}, nil)
				}
			}
		}
	} else {
		if err := replaceViewTableExprs(ctx, rewritten.Tables, resolvedViews, entryByAlias, rw); err != nil {
			return nil, nil, err
		}
	}

	if rewritten.Where != nil {
		var err error
		if rewritten.Where.Expr, err = rw.rewriteExpr(rewritten.Where.Expr); err != nil {
			return nil, nil, err
		}
	}
	for i := range rewritten.OrderBy {
		if rewritten.OrderBy[i] != nil {
			var err error
			if rewritten.OrderBy[i].Expr, err = rw.rewriteExpr(rewritten.OrderBy[i].Expr); err != nil {
				return nil, nil, err
			}
		}
	}

	// View WHERE predicates are bound per target occurrence in QueryBuilder.buildTable
	// BEFORE join null-extension (preserving outer joins, lexical scope, and legacy modes).
	vctx := newViewDMLPlanContext(false, lower)
	for _, e := range sourceEntries {
		if rv, ok := resolvedViews[e.aliasKey]; ok {
			vctx.addViewTarget(e.alias, rv)
		} else if targetAliasSet[e.aliasKey] && e.tableDef != nil {
			vctx.addDirectTarget(e.alias, e.tableDef.TblId)
		}
	}
	return rewritten, vctx, nil
}

func bindViewCheckExprAgainstTable(
	builder *QueryBuilder,
	tableDef *TableDef,
	spec viewCheckSpec,
	tableColProjList []*plan.Expr,
) (*plan.Expr, error) {
	savedMode := builder.viewBindingMode
	builder.viewBindingMode = spec.bindingMode
	prevCtx := builder.compCtx.GetContext()
	builder.compCtx.SetContext(withoutProcedureLocalScope(prevCtx))
	defer func() {
		builder.compCtx.SetContext(prevCtx)
		builder.viewBindingMode = savedMode
	}()

	checkBindCtx := NewBindContext(builder, nil)
	if spec.viewDefaultDB != "" {
		checkBindCtx.defaultDatabase = spec.viewDefaultDB
	}
	boundDef, unicodeCI := bindTableTextColumns(builder.GetContext(), tableDef)
	cols := make([]string, len(boundDef.Cols))
	colIsHidden := make([]bool, len(boundDef.Cols))
	colTypes := make([]*plan.Type, len(boundDef.Cols))
	defaults := make([]*plan.Default, len(boundDef.Cols))
	for i, col := range boundDef.Cols {
		if col.Name == catalog.Row_ID {
			colIsHidden[i] = true
		} else {
			cols[i] = sqlcompat.ToLower(col.Name)
			colIsHidden[i] = col.Hidden
		}
		t := col.Typ
		colTypes[i] = &t
		defaults[i] = col.Default
	}
	binding := NewBinding(0, -1, boundDef.DbName, boundDef.Name, boundDef.TblId, cols, colIsHidden, colTypes, false, defaults)
	binding.isViewBaseRow = true
	binding.colSourceTable = tableDef
	binding.unicodeCI = unicodeCI
	checkBindCtx.bindings = []*Binding{binding}
	checkBindCtx.bindingByTag[0] = binding

	binder := NewWhereBinder(builder, checkBindCtx)
	checkBindCtx.binder = binder
	bound, err := binder.BindExpr(cloneTreeNode(spec.predicate), 0, true)
	if err != nil {
		return nil, err
	}
	bound, err = bindMySQLSpecialTruthOperand(builder.GetContext(), builder, checkBindCtx, spec.predicate, bound)
	if err != nil {
		return nil, err
	}
	if bound.Typ.Id != int32(types.T_bool) {
		bound, err = makePlan2CastExpr(builder.GetContext(), bound, plan.Type{Id: int32(types.T_bool)})
		if err != nil {
			return nil, err
		}
	}
	if tableColProjList != nil {
		for _, pos := range collectRefColPos(bound) {
			if pos < 0 || int(pos) >= len(tableColProjList) || tableColProjList[pos] == nil {
				return nil, moerr.NewInternalError(builder.GetContext(), "invalid view CHECK OPTION column reference")
			}
		}
		bound = substituteColRefsInExpr(bound, tableColProjList, 0)
	}
	return bound, nil
}

func bindViewCheckExprOnNode(
	builder *QueryBuilder,
	tableDef *TableDef,
	spec viewCheckSpec,
	lastNodeID int32,
	inputTag int32,
	lookupColPos func(name string, tablePos int32) (int32, bool),
) (int32, *plan.Expr, error) {
	savedMode := builder.viewBindingMode
	builder.viewBindingMode = spec.bindingMode
	prevCtx := builder.compCtx.GetContext()
	builder.compCtx.SetContext(withoutProcedureLocalScope(prevCtx))
	defer func() {
		builder.compCtx.SetContext(prevCtx)
		builder.viewBindingMode = savedMode
	}()

	checkBindCtx := NewBindContext(builder, nil)
	if spec.viewDefaultDB != "" {
		checkBindCtx.defaultDatabase = spec.viewDefaultDB
	}
	if len(spec.originViews) > 0 {
		checkBindCtx.viewChain = slices.Clone(spec.originViews)
		checkBindCtx.directView = spec.directView
	}
	boundDef, tblUnicodeCI := bindTableTextColumns(builder.GetContext(), tableDef)
	maxPos := int32(len(boundDef.Cols))
	colPositions := make([]int32, len(boundDef.Cols))
	for i, col := range boundDef.Cols {
		colPositions[i] = -1
		if col.Name == catalog.Row_ID {
			continue
		}
		pos, ok := lookupColPos(col.Name, int32(i))
		if !ok {
			return 0, nil, moerr.NewInternalErrorf(
				builder.GetContext(),
				"cannot find column %s.%s for view CHECK OPTION",
				boundDef.Name,
				col.Name,
			)
		}
		colPositions[i] = pos
		if pos >= maxPos {
			maxPos = pos + 1
		}
	}
	cols := make([]string, maxPos)
	colIsHidden := make([]bool, maxPos)
	colTypes := make([]*plan.Type, maxPos)
	defaults := make([]*plan.Default, maxPos)
	for i, col := range boundDef.Cols {
		pos := colPositions[i]
		if pos < 0 {
			continue
		}
		cols[pos] = sqlcompat.ToLower(col.Name)
		colIsHidden[pos] = col.Hidden
		t := col.Typ
		colTypes[pos] = &t
		defaults[pos] = col.Default
	}
	binding := NewBinding(inputTag, lastNodeID, boundDef.DbName, boundDef.Name, boundDef.TblId, cols, colIsHidden, colTypes, false, defaults)
	binding.isViewBaseRow = true
	binding.colSourceTable = tableDef
	for i := range boundDef.Cols {
		if pos := colPositions[i]; pos >= 0 && i < len(tblUnicodeCI) && tblUnicodeCI[i] {
			binding.markUnicodeCIColumn(int(pos))
		}
	}
	checkBindCtx.bindings = []*Binding{binding}
	checkBindCtx.bindingByTag[inputTag] = binding

	binder := NewWhereBinder(builder, checkBindCtx)
	checkBindCtx.binder = binder
	bound, err := binder.BindExpr(cloneTreeNode(spec.predicate), 0, true)
	if err != nil {
		return 0, nil, err
	}
	bound, err = bindMySQLSpecialTruthOperand(builder.GetContext(), builder, checkBindCtx, spec.predicate, bound)
	if err != nil {
		return 0, nil, err
	}
	if hasSubquery(bound) {
		lastNodeID, bound, err = builder.flattenSubqueries(lastNodeID, bound, checkBindCtx)
		if err != nil {
			return 0, nil, err
		}
	}
	if bound.Typ.Id != int32(types.T_bool) {
		bound, err = makePlan2CastExpr(builder.GetContext(), bound, plan.Type{Id: int32(types.T_bool)})
		if err != nil {
			return 0, nil, err
		}
	}
	return lastNodeID, bound, nil
}

func appendSubqueryViewCheckSpecsOnNode(
	builder *QueryBuilder,
	bindCtx *BindContext,
	tableDef *TableDef,
	specs []viewCheckSpec,
	lastNodeID int32,
	inputTag int32,
	activePos int,
	markRepeatedCapacity bool,
	lookupColPos func(name string, tablePos int32) (int32, bool),
	ignoreMode bool,
) (int32, int, error) {
	if len(specs) == 0 {
		return lastNodeID, activePos, nil
	}
	assertType := viewCheckFailedAssertType
	if ignoreMode {
		assertType = viewCheckFailedIgnoreAssertType
	}
	positional := builder.sinkColRef != nil
	lookupTag := inputTag
	var projection []*plan.Expr
	var bindingProj []*plan.Expr
	var firstLookupStep int
	if positional {
		lookupTag = builder.genNewBindTag()
		source := builder.appendStep(appendSinkNode(builder, bindCtx, lastNodeID))
		lastNodeID = builder.appendTaggedSinkScan(bindCtx, source, lookupTag)
		firstLookupStep = len(builder.qry.Steps)
		projection = getProjectionByLastNodeWithTag(builder, lastNodeID, lookupTag)
	} else {
		bindingProj = getProjectionByLastNodeIfAvailable(builder, lastNodeID)
		if lookupTag == 0 && len(builder.qry.Nodes[lastNodeID].BindingTags) > 0 {
			lookupTag = builder.qry.Nodes[lastNodeID].BindingTags[0]
		}
	}

	for _, spec := range specs {
		var checkExpr *plan.Expr
		var err error
		lastNodeID, checkExpr, err = bindViewCheckExprOnNode(
			builder, tableDef, spec, lastNodeID, lookupTag, lookupColPos,
		)
		if err != nil {
			return -1, activePos, err
		}
		errPayload := makePlan2StringConstExprWithType(spec.targetDB + "\x00" + spec.targetView)
		if activePos >= 0 && ignoreMode {
			activeRef := &plan.Expr{
				Typ:  plan.Type{Id: int32(types.T_bool)},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: lookupTag, ColPos: int32(activePos)}},
			}
			activeBool, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "coalesce", []*plan.Expr{
				activeRef, makePlan2BoolConstExprWithType(false),
			})
			if err != nil {
				return -1, activePos, err
			}
			absent, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*plan.Expr{DeepCopyExpr(activeBool)})
			if err != nil {
				return -1, activePos, err
			}
			pass, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*plan.Expr{absent, checkExpr})
			if err != nil {
				return -1, activePos, err
			}
			viewOk, err := BindFuncExprImplByPlanExpr(
				builder.GetContext(),
				"assert",
				[]*plan.Expr{
					pass,
					errPayload,
					makePlan2StringConstExprWithType(assertType),
				},
			)
			if err != nil {
				return -1, activePos, err
			}
			nextActive, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "and", []*plan.Expr{activeBool, viewOk})
			if err != nil {
				return -1, activePos, err
			}
			nextTag := builder.genNewBindTag()
			if projection == nil {
				projection = getProjectionByLastNodeWithTag(builder, lastNodeID, lookupTag)
			}
			projList := make([]*plan.Expr, 0, len(projection)+1)
			projList = append(projList, DeepCopyExprList(projection)...)
			projList = append(projList, nextActive)
			activePos = len(projection)
			lastNodeID = builder.appendNode(&plan.Node{
				NodeType:    plan.Node_PROJECT,
				Children:    []int32{lastNodeID},
				BindingTags: []int32{nextTag},
				ProjectList: projList,
			}, bindCtx)
			lookupTag = nextTag
			projection = getProjectionByLastNodeWithTag(builder, lastNodeID, lookupTag)
			continue
		}
		if activePos >= 0 {
			activeRef := &plan.Expr{
				Typ:  plan.Type{Id: int32(types.T_bool)},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: lookupTag, ColPos: int32(activePos)}},
			}
			absent, err := BindFuncExprImplByPlanExpr(builder.GetContext(), "not", []*plan.Expr{activeRef})
			if err != nil {
				return -1, activePos, err
			}
			checkExpr, err = BindFuncExprImplByPlanExpr(builder.GetContext(), "or", []*plan.Expr{absent, checkExpr})
			if err != nil {
				return -1, activePos, err
			}
		}
		assertExpr, err := BindFuncExprImplByPlanExpr(
			builder.GetContext(),
			"assert",
			[]*plan.Expr{
				checkExpr,
				errPayload,
				makePlan2StringConstExprWithType(assertType),
			},
		)
		if err != nil {
			return -1, activePos, err
		}
		lastNodeID = builder.appendRowBoundFilter(bindCtx, lastNodeID, []*plan.Expr{assertExpr}, bindingProj)
		if markRepeatedCapacity {
			builder.markRepeatedUpdateCapacityFilter(lastNodeID)
		}
	}
	if !positional {
		return lastNodeID, activePos, nil
	}

	newTag := builder.genNewBindTag()
	lastNodeID = builder.appendNode(&plan.Node{
		NodeType:    plan.Node_PROJECT,
		Children:    []int32{lastNodeID},
		BindingTags: []int32{newTag},
		ProjectList: projection,
	}, bindCtx)
	// Late DML optimization does not populate stats or remap tags for new
	// subquery check leaves; isolate and remap only this appended subtree.
	colRefBool := make(map[[2]int32]bool)
	sinkColRef := make(map[[2]int32]int)
	finalStep := builder.appendStep(lastNodeID)
	for s := int32(firstLookupStep); s <= finalStep; s++ {
		rootID := builder.qry.Steps[s]
		ReCalcNodeStats(rootID, builder, true, true, true)
		if s < finalStep && rootID >= 0 && int(rootID) < len(builder.qry.Nodes) &&
			builder.qry.Nodes[rootID].NodeType == plan.Node_SINK {
			if builder.preserveSinkProjection == nil {
				builder.preserveSinkProjection = make(map[int32]struct{})
			}
			builder.preserveSinkProjection[rootID] = struct{}{}
		}
	}
	for step := finalStep; step >= int32(firstLookupStep); step-- {
		rootID := builder.qry.Steps[step]
		rootNode := builder.qry.Nodes[rootID]
		colRefs := make(map[[2]int32]int)
		if len(rootNode.BindingTags) > 0 {
			resultTag := rootNode.BindingTags[0]
			for j := range rootNode.ProjectList {
				colRefs[[2]int32{resultTag, int32(j)}] = 1
			}
		}
		if _, err := builder.remapAllColRefs(rootID, step, colRefs, colRefBool, sinkColRef); err != nil {
			return -1, activePos, err
		}
	}
	builder.qry.Steps = builder.qry.Steps[:finalStep]
	return lastNodeID, activePos, nil
}

func appendSubqueryViewCheckOptionPlan(
	builder *QueryBuilder,
	bindCtx *BindContext,
	tableDef *TableDef,
	targetAlias string,
	lastNodeID int32,
	inputTag int32,
	colName2Idx map[string]int32,
	ignoreMode bool,
) (int32, error) {
	specs := builder.subqueryViewCheckSpecsForTarget(tableDef, targetAlias)
	if len(specs) == 0 {
		return lastNodeID, nil
	}
	lookup := func(name string, _ int32) (int32, bool) {
		pos, ok := colName2Idx[tableDef.Name+"."+name]
		return pos, ok
	}
	nextID, _, err := appendSubqueryViewCheckSpecsOnNode(
		builder, bindCtx, tableDef, specs, lastNodeID, inputTag, -1, false, lookup, ignoreMode,
	)
	return nextID, err
}

func buildViewCheckOptionExprs(
	builder *QueryBuilder,
	tableDef *TableDef,
	tableColProjList []*plan.Expr,
	targetAlias string,
	ignoreMode bool,
) ([]*plan.Expr, error) {
	specs := builder.scalarViewCheckSpecsForTarget(tableDef, targetAlias)
	if len(specs) == 0 {
		return nil, nil
	}
	assertType := viewCheckFailedAssertType
	if ignoreMode {
		assertType = viewCheckFailedIgnoreAssertType
	}
	filterList := make([]*plan.Expr, 0, len(specs))
	for _, spec := range specs {
		checkExpr, err := bindViewCheckExprAgainstTable(builder, tableDef, spec, tableColProjList)
		if err != nil {
			return nil, err
		}
		// MySQL WITH CHECK OPTION requires the predicate to evaluate to TRUE:
		// both FALSE and NULL (UNKNOWN) fail with ER_VIEW_CHECK_FAILED (1369).
		// In IGNORE mode, view_check_failed_ignore emits warning 1369 and returns false.
		errPayload := makePlan2StringConstExprWithType(spec.targetDB + "\x00" + spec.targetView)
		assertExpr, err := BindFuncExprImplByPlanExpr(
			builder.GetContext(),
			"assert",
			[]*plan.Expr{
				checkExpr,
				errPayload,
				makePlan2StringConstExprWithType(assertType),
			},
		)
		if err != nil {
			return nil, err
		}
		filterList = append(filterList, assertExpr)
	}
	return filterList, nil
}

func isTopLevelDMLFromContext(ctx *BindContext) bool {
	if ctx == nil {
		return false
	}
	for p := ctx.parent; p != nil; p = p.parent {
		if p.binder != nil || len(p.bindingByTag) > 0 {
			return false
		}
	}
	return true
}

// applyViewDMLTargetOccurrence tags a rewritten view target's TABLE_SCAN with
// its exact occurrence privilege chain and binds each view layer's WHERE filter
// directly above the scan BEFORE any join null-extension, preserving unspoofable
// outer-row identity (ViewBaseRow) and per-layer persisted view modes.
func (builder *QueryBuilder) applyViewDMLTargetOccurrence(nodeID int32, alias string, ctx *BindContext) (int32, error) {
	if builder == nil || builder.viewDMLCtx == nil || builder.viewDMLCtx.isInsertOrRepl || !isTopLevelDMLFromContext(ctx) {
		return nodeID, nil
	}
	if nodeID < 0 || int(nodeID) >= len(builder.qry.Nodes) {
		return nodeID, nil
	}
	scanNode := builder.qry.Nodes[nodeID]
	if scanNode == nil || scanNode.NodeType != plan.Node_TABLE_SCAN || scanNode.TableDef == nil || len(scanNode.OriginViews) > 0 {
		return nodeID, nil
	}
	effAlias := alias
	if effAlias == "" {
		effAlias = scanNode.TableDef.Name
	}
	// Exact occurrence alias lookup only — never collapse a direct-table scan
	// onto a view occurrence that happens to share the same physical table ID.
	rv := builder.viewDMLCtx.targetForAlias(effAlias)
	if rv == nil {
		return nodeID, nil
	}
	scanNode.OriginViews = slices.Clone(rv.originViews)
	scanNode.DirectView = rv.directView

	if len(rv.layerPredicates) == 0 || len(scanNode.BindingTags) == 0 {
		return nodeID, nil
	}
	scanTag := scanNode.BindingTags[0]
	tableDef := scanNode.TableDef
	boundDef, unicodeCI := bindTableTextColumns(builder.GetContext(), tableDef)
	cols := make([]string, len(boundDef.Cols))
	colIsHidden := make([]bool, len(boundDef.Cols))
	colTypes := make([]*plan.Type, len(boundDef.Cols))
	defaults := make([]*plan.Default, len(boundDef.Cols))
	for i, col := range boundDef.Cols {
		if col.Name == catalog.Row_ID {
			colIsHidden[i] = true
		} else {
			cols[i] = sqlcompat.ToLower(col.Name)
			colIsHidden[i] = col.Hidden
		}
		t := col.Typ
		colTypes[i] = &t
		defaults[i] = col.Default
	}

	prevCtx := builder.compCtx.GetContext()
	builder.compCtx.SetContext(withoutProcedureLocalScope(prevCtx))
	defer builder.compCtx.SetContext(prevCtx)

	curNodeID := nodeID
	for _, wp := range rv.layerPredicates {
		savedMode := builder.viewBindingMode
		builder.viewBindingMode = wp.bindingMode

		layerCtx := NewBindContext(builder, nil)
		if wp.defaultDB != "" {
			layerCtx.defaultDatabase = wp.defaultDB
		}
		if len(wp.originViews) > 0 {
			layerCtx.viewChain = slices.Clone(wp.originViews)
			layerCtx.directView = wp.directView
		}
		binding := NewBinding(scanTag, nodeID, boundDef.DbName, boundDef.Name, boundDef.TblId, cols, colIsHidden, colTypes, false, defaults)
		binding.isViewBaseRow = true
		binding.colSourceTable = tableDef
		binding.unicodeCI = unicodeCI
		layerCtx.bindings = []*Binding{binding}
		layerCtx.bindingByTag[scanTag] = binding

		binder := NewWhereBinder(builder, layerCtx)
		layerCtx.binder = binder
		bound, err := binder.BindExpr(cloneTreeNode(wp.predicate), 0, true)
		if err == nil {
			bound, err = bindMySQLSpecialTruthOperand(builder.GetContext(), builder, layerCtx, wp.predicate, bound)
		}
		if err == nil && hasSubquery(bound) {
			curNodeID, bound, err = builder.flattenSubqueries(curNodeID, bound, layerCtx)
		}
		if err == nil && bound.Typ.Id != int32(types.T_bool) {
			bound, err = makePlan2CastExpr(builder.GetContext(), bound, plan.Type{Id: int32(types.T_bool)})
		}
		builder.viewBindingMode = savedMode
		if err != nil {
			return 0, err
		}
		curNodeID = builder.appendNode(&plan.Node{
			NodeType:   plan.Node_FILTER,
			Children:   []int32{curNodeID},
			FilterList: []*plan.Expr{bound},
		}, ctx)
	}
	return curNodeID, nil
}

func applyViewDMLPlanMetadata(
	ctx CompilerContext,
	bindCtx *BindContext,
	query *plan.Query,
	vctx *viewDMLPlanContext,
	isPrepareStmt bool,
) {
	if vctx == nil || !vctx.isViewDML {
		return
	}

	existingViews := ctx.GetViews()
	allDepKeys := make([]string, 0, len(existingViews)+len(vctx.allViews))
	seenDep := make(map[string]struct{}, len(existingViews)+len(vctx.allViews))
	for _, existing := range existingViews {
		seenDep[existing] = struct{}{}
		allDepKeys = append(allDepKeys, existing)
	}
	for _, rv := range vctx.allViews {
		if bindCtx != nil {
			bindCtx.recordViews(rv.viewDependencyKeys)
		}
		for _, key := range rv.viewDependencyKeys {
			if _, ok := seenDep[key]; ok {
				continue
			}
			seenDep[key] = struct{}{}
			allDepKeys = append(allDepKeys, key)
		}
		if !isPrepareStmt && query != nil {
			for _, dep := range rv.catalogDeps {
				query.CatalogDependencies = appendPrepareSchemas(query.CatalogDependencies, dep)
			}
		}
	}
	ctx.SetViews(allDepKeys)

	if query == nil {
		return
	}
	for _, node := range query.Nodes {
		if node == nil || len(node.OriginViews) > 0 {
			continue
		}
		var rv *resolvedUpdatableView
		switch node.NodeType {
		case plan.Node_PRE_INSERT, plan.Node_PRE_INSERT_UK, plan.Node_PRE_INSERT_SK:
			if node.PreInsertCtx != nil && node.PreInsertCtx.TableDef != nil {
				rv = vctx.writeTargetViewForNode(node.PreInsertCtx.TableDef.OriginalName, node.PreInsertCtx.TableDef.TblId)
			} else if node.TableDef != nil {
				rv = vctx.writeTargetViewForNode(node.TableDef.OriginalName, node.TableDef.TblId)
			}
		case plan.Node_INSERT:
			if node.InsertCtx != nil && node.InsertCtx.TableDef != nil {
				rv = vctx.writeTargetViewForNode(node.InsertCtx.TableDef.OriginalName, node.InsertCtx.TableDef.TblId)
			} else if node.TableDef != nil {
				rv = vctx.writeTargetViewForNode(node.TableDef.OriginalName, node.TableDef.TblId)
			}
		case plan.Node_DELETE:
			if node.DeleteCtx != nil && node.DeleteCtx.TableDef != nil {
				rv = vctx.writeTargetViewForNode(node.DeleteCtx.TableDef.OriginalName, node.DeleteCtx.TableDef.TblId)
			} else if node.TableDef != nil {
				rv = vctx.writeTargetViewForNode(node.TableDef.OriginalName, node.TableDef.TblId)
			}
		case plan.Node_MULTI_UPDATE:
			for _, uctx := range node.UpdateCtxList {
				if uctx != nil && uctx.TableDef != nil && !catalog.IsSecondaryIndexTable(uctx.TableDef.Name) {
					if matched := vctx.writeTargetViewForNode(uctx.TableDef.OriginalName, uctx.TableDef.TblId); matched != nil {
						rv = matched
						break
					}
				}
			}
		case plan.Node_TABLE_SCAN:
			// Only tag internal post-source dedup/old-row/admission scans
			// (never user-supplied SELECT source or direct-table scans!).
			if vctx.sourceEndNodeID > 0 && node.NodeId >= vctx.sourceEndNodeID && node.TableDef != nil {
				rv = vctx.writeTargetViewForNode(node.TableDef.OriginalName, node.TableDef.TblId)
			}
		}
		if rv != nil {
			node.OriginViews = slices.Clone(rv.originViews)
			node.DirectView = rv.directView
		}
	}
}
