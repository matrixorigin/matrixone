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
	"context"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/rule"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type windowFuncExprBinder interface {
	BindExpr(tree.Expr, int32, bool) (*plan.Expr, error)
	bindFuncExprImplByAstExpr(string, []tree.Expr, int32) (*plan.Expr, error)
	bindPreparedNumericFuncExpr(string, []tree.Expr, int32, bool) (*plan.Expr, error)
	bindPreparedWindowFrameBound(tree.Expr, *plan.Type) (*plan.Expr, error)
	bindYearPreparedWindowFrameBound(tree.Expr, *plan.Type, bool) (*plan.Expr, error)
	makeFrameConstValue(tree.Expr, *plan.Type) (*plan.Expr, error)
	makeYearFrameConstValue(tree.Expr, *plan.Type, bool) (*plan.Expr, error)
	mysqlSpecialOrderKey(*plan.Expr, *plan.Type) (*plan.Expr, error)
	GetContext() context.Context
	GetProcess() *process.Process
	isUdaCall(string) (bool, error)
	bindUdaCall(string, *tree.FuncExpr, int32) (*plan.Expr, error)
}

const maxWindowsPerQueryBlock = 127

func validateQueryBlockWindowCount(ctx context.Context, clause *tree.SelectClause, orderBy tree.OrderBy) error {
	count := len(clause.Windows)
	countExpr := func(expr tree.Expr) {
		if expr == nil || count > maxWindowsPerQueryBlock {
			return
		}
		walkGroupingSetOrderByExpr(expr, func(candidate tree.Expr) bool {
			if _, subquery := candidate.(*tree.Subquery); subquery {
				return false
			}
			if function, ok := candidate.(*tree.FuncExpr); ok && function.WindowSpec != nil {
				// OVER name reuses a named window. OVER (...) defines an
				// additional implicit window, including OVER (name ...).
				if function.WindowSpec.RefName == nil || !function.WindowSpec.ReferencedOnly {
					count++
				}
			}
			return count <= maxWindowsPerQueryBlock
		})
	}

	for _, selectExpr := range clause.Exprs {
		countExpr(selectExpr.Expr)
	}
	if clause.Where != nil {
		countExpr(clause.Where.Expr)
	}
	if clause.GroupBy != nil {
		for _, group := range clause.GroupBy.GroupByExprsList {
			for _, expr := range group {
				countExpr(expr)
			}
		}
	}
	if clause.Having != nil {
		countExpr(clause.Having.Expr)
	}
	for _, order := range orderBy {
		if order != nil {
			countExpr(order.Expr)
		}
	}

	if count > maxWindowsPerQueryBlock {
		return moerr.NewErrTooManyWindows(ctx, count, maxWindowsPerQueryBlock)
	}
	return nil
}

func windowExprAstKey(astExpr tree.Expr) string {
	funcExpr, ok := astExpr.(*tree.FuncExpr)
	if !ok || funcExpr.WindowSpec == nil || funcExpr.WindowSpec.Frame == nil || funcExpr.WindowSpec.HasFrame {
		return semanticAstKey(astExpr)
	}

	funcExprCopy := *funcExpr
	windowSpecCopy := *funcExpr.WindowSpec
	windowSpecCopy.HasFrame = true
	funcExprCopy.WindowSpec = &windowSpecCopy
	return semanticAstKey(&funcExprCopy)
}

func semanticAstKey(astExpr tree.Expr) string {
	return semanticNodeKey(astExpr)
}

// isGroupConcatAggregateExpr identifies an explicit GROUP_CONCAT call before
// the generic aggregate-expression cache is consulted. GROUP_CONCAT has an
// observable warning side effect when it truncates its result. Reusing one
// physical aggregate for two independent calls would therefore preserve the
// value but lose one MySQL-compatible warning. Alias and ordinal references
// are resolved to the materialized projection and continue to reuse it.
func isGroupConcatAggregateExpr(astExpr tree.Expr) bool {
	funcExpr, ok := astExpr.(*tree.FuncExpr)
	if !ok || funcExpr.FuncName == nil {
		return false
	}
	name := funcExpr.FuncName.Compare()
	return strings.EqualFold(name, NameGroupConcat) || strings.EqualFold(name, "listagg")
}

func semanticNodeKey(node tree.NodeFormatter) string {
	display := tree.String(node, dialect.MYSQL)
	// Display formatting omits string quotes: 0.5 and '0.5' look equal
	// but bind to different domains. Preserve literal boundaries as well as
	// parameter offsets in every consumer of the shared semantic key.
	identity := tree.StringWithOpts(node, dialect.MYSQL, tree.WithParamExprOffset(), tree.WithSingleQuoteString())
	if identity == display {
		return display
	}
	return identity + "\x00" + display
}

func semanticAstDisplayName(key string) string {
	if separator := strings.LastIndexByte(key, 0); separator >= 0 {
		return key[separator+1:]
	}
	return key
}

func windowFuncAstName(astExpr *tree.FuncExpr) string {
	if astExpr.FuncName != nil {
		return astExpr.FuncName.Origin()
	}
	if funcRef, ok := astExpr.Func.FunctionReference.(*tree.UnresolvedName); ok {
		return funcRef.ColName()
	}
	return "unknown"
}

func findNestedWindowFuncNameInExprs(exprs ...tree.Expr) (string, bool) {
	for _, expr := range exprs {
		if name, ok := findNestedWindowFuncName(expr); ok {
			return name, true
		}
	}
	return "", false
}

func findNestedWindowFuncNameInOrderBy(orderBy tree.OrderBy) (string, bool) {
	for _, order := range orderBy {
		if order == nil {
			continue
		}
		if name, ok := findNestedWindowFuncName(order.Expr); ok {
			return name, true
		}
	}
	return "", false
}

func findNestedWindowFuncName(expr tree.Expr) (string, bool) {
	switch e := expr.(type) {
	case nil:
		return "", false
	case *tree.ValueOf:
		return findNestedWindowFuncName(e.Call)
	case *tree.FuncExpr:
		if e.WindowSpec != nil {
			return windowFuncAstName(e), true
		}
		if name, ok := findNestedWindowFuncNameInExprs(e.Exprs...); ok {
			return name, true
		}
		return findNestedWindowFuncNameInOrderBy(e.OrderBy)
	case *tree.BinaryExpr:
		return findNestedWindowFuncNameInExprs(e.Left, e.Right)
	case *tree.UnaryExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.ComparisonExpr:
		return findNestedWindowFuncNameInExprs(e.Left, e.Right, e.Escape)
	case *tree.AndExpr:
		return findNestedWindowFuncNameInExprs(e.Left, e.Right)
	case *tree.XorExpr:
		return findNestedWindowFuncNameInExprs(e.Left, e.Right)
	case *tree.OrExpr:
		return findNestedWindowFuncNameInExprs(e.Left, e.Right)
	case *tree.NotExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.IsNullExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.IsNotNullExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.IsUnknownExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.IsNotUnknownExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.IsTrueExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.IsNotTrueExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.IsFalseExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.IsNotFalseExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.ParenExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.CastExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.CollateExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.BitCastExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.Tuple:
		return findNestedWindowFuncNameInExprs(e.Exprs...)
	case *tree.RangeCond:
		return findNestedWindowFuncNameInExprs(e.Left, e.From, e.To)
	case *tree.CaseExpr:
		if name, ok := findNestedWindowFuncName(e.Expr); ok {
			return name, true
		}
		for _, when := range e.Whens {
			if when == nil {
				continue
			}
			if name, ok := findNestedWindowFuncNameInExprs(when.Cond, when.Val); ok {
				return name, true
			}
		}
		return findNestedWindowFuncName(e.Else)
	case *tree.IntervalExpr:
		return findNestedWindowFuncName(e.Expr)
	case *tree.DefaultVal:
		return findNestedWindowFuncName(e.Expr)
	case *tree.SerialExtractExpr:
		return findNestedWindowFuncNameInExprs(e.SerialExpr, e.IndexExpr)
	case *tree.Subquery:
		return "", false
	default:
		return "", false
	}
}

func rejectNestedWindowFunc(ctx context.Context, expr tree.Expr) error {
	if name, ok := findNestedWindowFuncName(expr); ok {
		return moerr.NewSyntaxErrorf(ctx, "You cannot use the window function '%s' in this context", name)
	}
	return nil
}

func validateWindowFuncNoNested(ctx context.Context, astExpr *tree.FuncExpr) error {
	for _, arg := range astExpr.Exprs {
		if err := rejectNestedWindowFunc(ctx, arg); err != nil {
			return err
		}
	}
	if name, ok := findNestedWindowFuncNameInOrderBy(astExpr.OrderBy); ok {
		return moerr.NewSyntaxErrorf(ctx, "You cannot use the window function '%s' in this context", name)
	}

	ws := astExpr.WindowSpec
	if ws == nil {
		return nil
	}
	for _, group := range ws.PartitionBy {
		if err := rejectNestedWindowFunc(ctx, group); err != nil {
			return err
		}
	}
	if name, ok := findNestedWindowFuncNameInOrderBy(ws.OrderBy); ok {
		return moerr.NewSyntaxErrorf(ctx, "You cannot use the window function '%s' in this context", name)
	}
	if ws.Frame != nil {
		if ws.Frame.Start != nil {
			if err := rejectNestedWindowFunc(ctx, ws.Frame.Start.Expr); err != nil {
				return err
			}
		}
		if ws.Frame.End != nil {
			if err := rejectNestedWindowFunc(ctx, ws.Frame.End.Expr); err != nil {
				return err
			}
		}
	}
	return nil
}

func rejectWindowResultDependency(ctx context.Context, expr *plan.Expr, windowTag int32) error {
	if HasTag(expr, windowTag) {
		return moerr.NewSyntaxError(ctx, "You cannot use a window function result in another window function in the same query block")
	}
	return nil
}

func cloneWindowSpec(spec *tree.WindowSpec) *tree.WindowSpec {
	if spec == nil {
		return nil
	}
	cloned := *spec
	cloned.PartitionBy = cloneTreeExprs(spec.PartitionBy)
	if len(spec.OrderBy) > 0 {
		cloned.OrderBy = make(tree.OrderBy, len(spec.OrderBy))
		for i, order := range spec.OrderBy {
			if order == nil {
				continue
			}
			orderCopy := *order
			orderCopy.Expr = cloneTreeExpr(order.Expr)
			cloned.OrderBy[i] = &orderCopy
		}
	}
	if spec.Frame != nil {
		frameCopy := *spec.Frame
		if spec.Frame.Start != nil {
			startCopy := *spec.Frame.Start
			startCopy.Expr = cloneTreeExpr(spec.Frame.Start.Expr)
			frameCopy.Start = &startCopy
		}
		if spec.Frame.End != nil {
			endCopy := *spec.Frame.End
			endCopy.Expr = cloneTreeExpr(spec.Frame.End.Expr)
			frameCopy.End = &endCopy
		}
		cloned.Frame = &frameCopy
	}
	return &cloned
}

func inheritWindowSpec(
	ctx context.Context,
	base, local *tree.WindowSpec,
	childName, baseName string,
) (*tree.WindowSpec, error) {
	if len(local.PartitionBy) > 0 {
		return nil, moerr.NewWindowNoChildPartitioning(ctx)
	}
	if base.HasFrame {
		return nil, moerr.NewWindowNoInheritFrame(ctx, baseName)
	}
	if len(base.OrderBy) > 0 && len(local.OrderBy) > 0 {
		return nil, moerr.NewWindowNoRedefineOrderBy(ctx, childName, baseName)
	}

	merged := cloneWindowSpec(base)
	if len(local.OrderBy) > 0 {
		merged.OrderBy = cloneWindowSpec(local).OrderBy
	}
	if local.HasFrame {
		localCopy := cloneWindowSpec(local)
		merged.HasFrame = true
		merged.Frame = localCopy.Frame
	} else {
		// The parser materializes an implicit frame before named-window
		// inheritance is resolved. Drop that provisional frame here so it can
		// be rebuilt from the final inherited ORDER BY clause.
		merged.HasFrame = false
		merged.Frame = nil
	}
	merged.RefName = nil
	merged.ReferencedOnly = false
	return merged, nil
}

func resolveNamedWindowDefinitions(ctx context.Context, definitions tree.WindowDefinitions) (map[string]*tree.WindowSpec, error) {
	raw := make(map[string]*tree.WindowDefinition, len(definitions))
	for _, definition := range definitions {
		if definition == nil || definition.Name == nil || definition.Spec == nil {
			return nil, moerr.NewSyntaxError(ctx, "Invalid named window definition")
		}
		name := definition.Name.Compare()
		if _, exists := raw[name]; exists {
			return nil, moerr.NewWindowDuplicateName(ctx, definition.Name.Origin())
		}
		raw[name] = definition
	}

	resolved := make(map[string]*tree.WindowSpec, len(raw))
	state := make(map[string]uint8, len(raw))
	var resolve func(string, string) (*tree.WindowSpec, error)
	resolve = func(name, origin string) (*tree.WindowSpec, error) {
		if spec, ok := resolved[name]; ok {
			return spec, nil
		}
		definition, ok := raw[name]
		if !ok {
			return nil, moerr.NewWindowNoSuchWindow(ctx, origin)
		}
		if state[name] == 1 {
			return nil, moerr.NewWindowCircularityInWindowGraph(ctx)
		}
		state[name] = 1
		local := cloneWindowSpec(definition.Spec)
		var spec *tree.WindowSpec
		if local.RefName == nil {
			spec = local
			spec.ReferencedOnly = false
		} else {
			baseName := local.RefName.Compare()
			base, err := resolve(baseName, local.RefName.Origin())
			if err != nil {
				return nil, err
			}
			spec, err = inheritWindowSpec(
				ctx, base, local, definition.Name.Origin(), local.RefName.Origin(),
			)
			if err != nil {
				return nil, err
			}
		}
		state[name] = 2
		resolved[name] = spec
		return spec, nil
	}

	for _, definition := range definitions {
		if _, err := resolve(definition.Name.Compare(), definition.Name.Origin()); err != nil {
			return nil, err
		}
	}
	return resolved, nil
}

func resolveWindowSpecReference(
	ctx context.Context,
	spec *tree.WindowSpec,
	namedWindows map[string]*tree.WindowSpec,
) (*tree.WindowSpec, error) {
	local := cloneWindowSpec(spec)
	if local == nil || local.RefName == nil {
		return local, nil
	}
	baseName := local.RefName.Compare()
	base, ok := namedWindows[baseName]
	if !ok {
		return nil, moerr.NewWindowNoSuchWindow(ctx, local.RefName.Origin())
	}
	if local.ReferencedOnly {
		resolved := cloneWindowSpec(base)
		resolved.RefName = nil
		resolved.ReferencedOnly = false
		return resolved, nil
	}
	return inheritWindowSpec(ctx, base, local, "<unnamed window>", local.RefName.Origin())
}

func ensureDefaultWindowFrame(spec *tree.WindowSpec) {
	if spec == nil || spec.Frame != nil {
		return
	}
	spec.HasFrame = false
	spec.Frame = &tree.FrameClause{
		Type:  tree.Range,
		Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
	}
	if len(spec.OrderBy) == 0 {
		spec.Frame.End = &tree.FrameBound{Type: tree.Following, UnBounded: true}
	} else {
		spec.Frame.End = &tree.FrameBound{Type: tree.CurrentRow}
	}
}

func expandNamedWindowReferences(
	ctx context.Context,
	clause *tree.SelectClause,
	orderBy tree.OrderBy,
) (*tree.SelectClause, tree.OrderBy, error) {
	if len(clause.Windows) == 0 {
		return clause, orderBy, nil
	}
	namedWindows, err := resolveNamedWindowDefinitions(ctx, clause.Windows)
	if err != nil {
		return nil, nil, err
	}

	clonedClause := cloneTreeValue(
		reflect.ValueOf(clause), make(map[treeClonePointer]reflect.Value),
	).Interface().(*tree.SelectClause)
	for _, definition := range clonedClause.Windows {
		if definition == nil || definition.Name == nil {
			continue
		}
		definition.Spec = cloneWindowSpec(namedWindows[definition.Name.Compare()])
	}
	var clonedOrderBy tree.OrderBy
	if orderBy != nil {
		clonedOrderBy = make(tree.OrderBy, len(orderBy))
		for i, order := range orderBy {
			if order == nil {
				continue
			}
			orderCopy := *order
			orderCopy.Expr = cloneTreeExpr(order.Expr)
			clonedOrderBy[i] = &orderCopy
		}
	}

	var expandErr error
	expand := func(expr tree.Expr) bool {
		if _, subquery := expr.(*tree.Subquery); subquery {
			return false
		}
		function, ok := expr.(*tree.FuncExpr)
		if !ok || function.WindowSpec == nil || function.WindowSpec.RefName == nil {
			return true
		}
		function.WindowSpec, expandErr = resolveWindowSpecReference(ctx, function.WindowSpec, namedWindows)
		return expandErr == nil
	}
	walk := func(expr tree.Expr) {
		if expr != nil && expandErr == nil {
			walkGroupingSetOrderByExpr(expr, expand)
		}
	}
	for _, selectExpr := range clonedClause.Exprs {
		walk(selectExpr.Expr)
	}
	if clonedClause.Where != nil {
		walk(clonedClause.Where.Expr)
	}
	if clonedClause.GroupBy != nil {
		for _, group := range clonedClause.GroupBy.GroupByExprsList {
			for _, expr := range group {
				walk(expr)
			}
		}
	}
	if clonedClause.Having != nil {
		walk(clonedClause.Having.Expr)
	}
	for _, order := range clonedOrderBy {
		if order != nil {
			walk(order.Expr)
		}
	}
	if expandErr != nil {
		return nil, nil, expandErr
	}
	return clonedClause, clonedOrderBy, nil
}

func cloneWindowValidationMap[K comparable, V any](source map[K]V) map[K]V {
	if source == nil {
		return nil
	}
	cloned := make(map[K]V, len(source))
	for key, value := range source {
		cloned[key] = value
	}
	return cloned
}

func cloneBindContextForWindowValidation(ctx *BindContext) *BindContext {
	cloned := *ctx
	cloned.queryBlockOwner = &cloned
	cloned.groupByAst = cloneWindowValidationMap(ctx.groupByAst)
	cloned.groupByCanonicalAst = cloneWindowValidationMap(ctx.groupByCanonicalAst)
	cloned.groupByParamAst = cloneWindowValidationMap(ctx.groupByParamAst)
	cloned.aggregateByAst = cloneWindowValidationMap(ctx.aggregateByAst)
	cloned.aliasExpandedExprs = cloneWindowValidationMap(ctx.aliasExpandedExprs)
	cloned.groupConcatByExpr = cloneWindowValidationMap(ctx.groupConcatByExpr)
	cloned.sampleByAst = cloneWindowValidationMap(ctx.sampleByAst)
	cloned.windowByAst = cloneWindowValidationMap(ctx.windowByAst)
	cloned.projectByExpr = cloneWindowValidationMap(ctx.projectByExpr)
	cloned.timeByAst = cloneWindowValidationMap(ctx.timeByAst)
	cloned.projectColByAst = cloneWindowValidationMap(ctx.projectColByAst)
	cloned.flattenedVolatileExprs = cloneWindowValidationMap(ctx.flattenedVolatileExprs)
	cloned.groups = append([]*plan.Expr(nil), ctx.groups...)
	cloned.aggregates = append([]*plan.Expr(nil), ctx.aggregates...)
	cloned.projects = append([]*plan.Expr(nil), ctx.projects...)
	cloned.results = append([]*plan.Expr(nil), ctx.results...)
	cloned.windows = append([]*plan.Expr(nil), ctx.windows...)
	cloned.times = append([]*plan.Expr(nil), ctx.times...)
	cloned.timeAsts = append([]tree.Expr(nil), ctx.timeAsts...)
	cloned.views = append([]string(nil), ctx.views...)
	return &cloned
}

type windowValidationCTERefSnapshot struct {
	ref          *CTERef
	isRecursive  bool
	occurrences  []cteOccurrence
	hasNestedRef bool
	hasNestedUse bool
}

type windowValidationContextSnapshot struct {
	ctx   *BindContext
	views []string
}

// snapshotWindowValidationCTEState keeps the validation-only builder from
// publishing its node ids through the mutable CTE metadata shared by the real
// query builder. CTE declaration contexts are included because binding a CTE
// can also record view dependencies on the declaration root.
func snapshotWindowValidationCTEState(ctx *BindContext) func() {
	cteSnapshots := make(map[*CTERef]windowValidationCTERefSnapshot)
	contextSnapshots := make(map[*BindContext]windowValidationContextSnapshot)

	var collectContext func(*BindContext)
	collectCTE := func(ref *CTERef) {
		if ref == nil {
			return
		}
		if _, exists := cteSnapshots[ref]; exists {
			return
		}
		cteSnapshots[ref] = windowValidationCTERefSnapshot{
			ref:          ref,
			isRecursive:  ref.isRecursive,
			occurrences:  append([]cteOccurrence(nil), ref.occurrences...),
			hasNestedRef: ref.hasNestedRef,
			hasNestedUse: ref.hasNestedUse,
		}
		collectContext(ref.declarationCtx)
	}
	collectContext = func(current *BindContext) {
		if current == nil {
			return
		}
		if _, exists := contextSnapshots[current]; exists {
			return
		}
		contextSnapshots[current] = windowValidationContextSnapshot{
			ctx:   current,
			views: append([]string(nil), current.views...),
		}
		for _, ref := range current.cteByName {
			collectCTE(ref)
		}
		for _, ref := range current.boundCtes {
			collectCTE(ref)
		}
		collectCTE(current.cteState.cte)
		collectContext(current.parent)
	}
	collectContext(ctx)

	return func() {
		for _, snapshot := range cteSnapshots {
			snapshot.ref.isRecursive = snapshot.isRecursive
			snapshot.ref.occurrences = snapshot.occurrences
			snapshot.ref.hasNestedRef = snapshot.hasNestedRef
			snapshot.ref.hasNestedUse = snapshot.hasNestedUse
		}
		for _, snapshot := range contextSnapshots {
			snapshot.ctx.views = snapshot.views
		}
	}
}

func validateNamedWindowDefinitions(builder *QueryBuilder, ctx *BindContext, definitions tree.WindowDefinitions) error {
	if len(definitions) == 0 {
		return nil
	}

	validationBuilder := NewQueryBuilder(plan.Query_SELECT, builder.compCtx, builder.isPrepareStatement, true)
	validationBuilder.zeroScalarPolicy = zeroScalarValidateOnly
	validationBuilder.nextBindTag = builder.nextBindTag
	validationCtx := cloneBindContextForWindowValidation(ctx)
	restoreCTEState := snapshotWindowValidationCTEState(validationCtx)
	defer restoreCTEState()
	havingBinder := NewHavingBinder(validationBuilder, validationCtx)
	projectionBinder := NewProjectionBinder(validationBuilder, validationCtx, havingBinder)
	validationCtx.binder = projectionBinder

	for _, definition := range definitions {
		if definition == nil || definition.Spec == nil {
			continue
		}
		nodesBefore := len(validationBuilder.qry.Nodes)
		foldsBefore := validationBuilder.zeroScalarRetentionGeneration
		specialBefore := validationBuilder.zeroScalarValidationSpecialGeneration
		windowSpec := cloneWindowSpec(definition.Spec)
		ensureDefaultWindowFrame(windowSpec)
		validationExpr := &tree.FuncExpr{WindowSpec: windowSpec}
		if err := validateWindowFuncNoNested(builder.GetContext(), validationExpr); err != nil {
			return err
		}
		boundSpec, err := bindWindowSpec(
			projectionBinder, validationCtx, "", windowSpec, 0, true, false,
		)
		if err != nil {
			return err
		}
		hasSpecialCheck := windowSpecHasMoCtrl(boundSpec)
		for _, node := range validationBuilder.qry.Nodes[nodesBefore:] {
			hasSpecialCheck = hasSpecialCheck || zeroScalarNodeLiveRequirements(node) != 0
		}
		if hasSpecialCheck {
			validationBuilder.zeroScalarValidationSpecialGeneration++
		}
		if validationBuilder.zeroScalarRetentionGeneration != foldsBefore &&
			validationBuilder.zeroScalarValidationSpecialGeneration != specialBefore {
			return moerr.NewNYI(builder.GetContext(), "special source in correlated scalar LIMIT 0 wrapper")
		}
	}
	if validationBuilder.zeroScalarRetentionGeneration != 0 {
		// An enclosing scalar may later be folded away; its source closure
		// must include work performed in this isolated validation builder.
		builder.zeroScalarRetentionGeneration++
	}
	if validationBuilder.zeroScalarValidationSpecialGeneration != 0 {
		// Keep the special-check summary on the owning builder so a later fold
		// in the same query block cannot hide a validation-only source.
		builder.zeroScalarValidationSpecialGeneration++
	}
	if err := mergeWindowValidationDependencies(builder, validationBuilder); err != nil {
		return err
	}
	mergeValidationPrivilegeCarriers(builder, validationBuilder)
	if builder.isPrepareStatement {
		seen := make(map[int]struct{})
		for _, metadata := range builder.qry.Params {
			if param := metadata.GetP(); param != nil {
				seen[int(param.Pos)] = struct{}{}
			}
		}
		collect := func(expr tree.Expr) {
			walkGroupingSetOrderByExpr(expr, func(candidate tree.Expr) bool {
				param, ok := candidate.(*tree.ParamExpr)
				if !ok {
					return true
				}
				if _, exists := seen[param.Offset]; exists {
					return false
				}
				seen[param.Offset] = struct{}{}
				builder.qry.Params = append(builder.qry.Params, &plan.Expr{
					Typ:  plan.Type{Id: int32(types.T_any)},
					Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: int32(param.Offset)}},
				})
				return false
			})
		}
		for _, definition := range definitions {
			if definition == nil || definition.Spec == nil {
				continue
			}
			for _, expr := range definition.Spec.PartitionBy {
				collect(expr)
			}
			for _, order := range definition.Spec.OrderBy {
				if order != nil {
					collect(order.Expr)
				}
			}
			if definition.Spec.Frame != nil {
				if definition.Spec.Frame.Start != nil {
					collect(definition.Spec.Frame.Start.Expr)
				}
				if definition.Spec.Frame.End != nil {
					collect(definition.Spec.Frame.End.Expr)
				}
			}
		}
	}
	return nil
}

// mergeValidationPrivilegeCarriers keeps validation-only sources visible to
// frontend authorization without connecting them to executable query steps.
// Compact carriers avoid copying each full TableDef into the final plan.
const validationPrivilegeCarrierExtraOptions = "mo:window-validation-privilege-carrier"

// IsValidationPrivilegeCarrier reports metadata that must not be executed.
func IsValidationPrivilegeCarrier(node *plan.Node) bool {
	return node != nil && node.ExtraOptions == validationPrivilegeCarrierExtraOptions
}

func windowSpecHasMoCtrl(spec *plan.WindowSpec) bool {
	return HasMoCtrl(&plan.Expr{Expr: &plan.Expr_W{W: spec}})
}

func mergeValidationPrivilegeCarriers(builder, validationBuilder *QueryBuilder) {
	for _, node := range validationBuilder.qry.Nodes {
		if node != nil && node.NotCacheable {
			builder.appendValidationNotCacheableMarker()
		}
		builder.appendValidationCarrier(validationPrivilegeCarrier(node))
	}
	for _, carrier := range validationBuilder.validationPrivilegeCarriers {
		builder.appendValidationCarrier(carrier)
	}
}

func (builder *QueryBuilder) appendValidationCarrier(carrier *plan.Node) bool {
	if carrier == nil {
		return false
	}
	if builder.validationPrivilegeCarrierKeys == nil {
		builder.validationPrivilegeCarrierKeys = make(map[string]struct{})
	}
	key := validationPrivilegeCarrierKey(carrier)
	if _, exists := builder.validationPrivilegeCarrierKeys[key]; exists {
		return false
	}
	builder.validationPrivilegeCarrierKeys[key] = struct{}{}
	builder.validationPrivilegeCarriers = append(builder.validationPrivilegeCarriers, carrier)
	return true
}

func (builder *QueryBuilder) appendValidationNotCacheableMarker() {
	builder.appendValidationCarrier(&plan.Node{NodeType: plan.Node_VALUE_SCAN, NotCacheable: true})
}

// retainZeroScalarAuthorizationSources keeps sources of a bound subquery when
// an enclosing expression may be simplified away after a root-zero rewrite.
func (builder *QueryBuilder) retainZeroScalarAuthorizationSources(sources map[int32]struct{}) error {
	ids := make([]int32, 0, len(sources))
	for id := range sources {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		if id < 0 || int(id) >= len(builder.qry.Nodes) || builder.qry.Nodes[id] == nil {
			return moerr.NewInternalError(builder.GetContext(), "invalid zero-limit authorization source")
		}
		node := builder.qry.Nodes[id]
		if required := zeroScalarNodeLiveRequirements(node); required != 0 {
			if builder.zeroScalarRequiredLiveNodes == nil {
				builder.zeroScalarRequiredLiveNodes = make(map[int32]zeroScalarLiveRequirement)
			}
			builder.zeroScalarRequiredLiveNodes[id] |= required
		}
		if node.NotCacheable {
			builder.appendValidationNotCacheableMarker()
		}
		carrier := validationPrivilegeCarrier(node)
		carrierAdded := builder.appendValidationCarrier(carrier)
		if !carrierAdded && node.NodeType == plan.Node_TABLE_SCAN {
			continue
		}
		switch node.NodeType {
		case plan.Node_TABLE_SCAN:
			if err := builder.recordPreparedPluginDependencies(node); err != nil {
				return err
			}
		case plan.Node_EXTERNAL_SCAN:
			if carrier != nil && builder.isReusablePlan() {
				builder.qry.CatalogDependencies = appendPrepareSchemas(
					builder.qry.CatalogDependencies,
					prepareSchemaRefWithSnapshot(node.ObjRef, node.TableDef, node.ScanSnapshot))
			}
		}
	}
	return nil
}

// The frontend checks saved-result and control-function access using the
// original nodes. Reject a rewrite if compaction would remove those checks.
func (builder *QueryBuilder) validateZeroScalarLiveNodes() error {
	if len(builder.zeroScalarRequiredLiveNodes) == 0 {
		return nil
	}
	seen := make(map[int32]struct{}, len(builder.zeroScalarRequiredLiveNodes))
	if err := plan.WalkQueryNodes(builder.qry, func(id int32, node *plan.Node) error {
		if required := builder.zeroScalarRequiredLiveNodes[id]; required != 0 &&
			zeroScalarNodeLiveRequirements(node)&required == required {
			seen[id] = struct{}{}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(seen) != len(builder.zeroScalarRequiredLiveNodes) {
		return moerr.NewNYI(builder.GetContext(), "special source in correlated scalar LIMIT 0 wrapper")
	}
	return nil
}

// validationPrivilegeCarrier mirrors the node classes inspected by
// extractPrivilegeTipsFromPlan. Keep this closure in sync with that frontend
// contract rather than treating TABLE_SCAN as a proxy for every relation that
// semantic binding can resolve.
func validationPrivilegeCarrier(node *plan.Node) *plan.Node {
	if node == nil || node.ObjRef == nil {
		return nil
	}

	carrier := &plan.Node{
		NodeType:     node.NodeType,
		ObjRef:       DeepCopyObjectRef(node.ObjRef),
		ParentObjRef: DeepCopyObjectRef(node.ParentObjRef),
		ScanSnapshot: DeepCopySnapshot(node.ScanSnapshot),
		ViewPath:     DeepCopyViewPath(node.ViewPath),
	}
	if node.TableDef != nil {
		// Cache validation also needs the source catalog identity.
		carrier.TableDef = &plan.TableDef{TableType: node.TableDef.TableType,
			Name: node.TableDef.Name, TblId: node.TableDef.TblId, Version: node.TableDef.Version,
			DbName: node.TableDef.DbName, DbId: node.TableDef.DbId}
	}

	switch node.NodeType {
	case plan.Node_TABLE_SCAN:
		return carrier
	case plan.Node_EXTERNAL_SCAN:
		if !IsExternalScanRequiringSelectPrivilege(node) {
			return nil
		}
		carrier.ExternScan = &plan.ExternScan{Type: node.GetExternScan().GetType()}
		return carrier
	case plan.Node_FUNCTION_SCAN:
		if !IsSourceResolvingTableFunction(node) {
			return nil
		}
		// Keep the function discriminator for authorization. Catalog validation
		// uses the underlying source dependency recorded by the function binder.
		carrier.TableDef.TblFunc = &plan.TableFunction{Name: node.TableDef.TblFunc.Name}
		return carrier
	default:
		return nil
	}
}

// validationPrivilegeCarrierKey preserves distinct view and snapshot
// authorization contexts while coalescing repeated references to one relation.
func validationPrivilegeCarrierKey(node *plan.Node) string {
	data, err := node.Marshal()
	if err != nil {
		panic(err) // Compact carriers contain only generated protobuf value fields.
	}
	return string(data)
}

// mergeWindowValidationDependencies retains the catalog closure discovered
// while binding declarations that are not used by an executable window
// function. Those declarations still undergo semantic binding, so their table,
// view, and plugin-index dependencies must participate in privilege checks and
// prepared-plan invalidation without adding executable nodes to the query.
func mergeWindowValidationDependencies(builder, validationBuilder *QueryBuilder) error {
	dependencyRule := NewGetParamRule()
	for _, node := range validationBuilder.qry.Nodes {
		if node != nil {
			dependencyRule.MatchNode(node)
		}
	}

	dependencies := append([]*plan.ObjectRef(nil), validationBuilder.qry.CatalogDependencies...)
	dependencies = appendPrepareSchemas(dependencies, dependencyRule.schemas...)
	for _, dependency := range dependencyRule.indexDependencies {
		objRef, tableDef, err := builder.compCtx.ResolveIndexTableByRef(
			dependency.baseRef, dependency.tableName, dependency.snapshot, nil)
		if err != nil {
			return err
		}
		if objRef == nil || tableDef == nil {
			return moerr.NewInternalErrorf(
				builder.GetContext(), "resolved index table %q without catalog metadata", dependency.tableName)
		}
		dependencies = appendPrepareSchemas(
			dependencies, prepareSchemaRefWithSnapshot(objRef, tableDef, dependency.snapshot))
	}
	builder.qry.CatalogDependencies = appendPrepareSchemas(builder.qry.CatalogDependencies, dependencies...)
	builder.qry.ViewReferences = append(builder.qry.ViewReferences, validationBuilder.qry.ViewReferences...)
	builder.qry.SelectLockReferences = append(builder.qry.SelectLockReferences, validationBuilder.qry.SelectLockReferences...)
	return nil
}

func bindWindowSpec(
	b windowFuncExprBinder,
	ctx *BindContext,
	funcName string,
	ws *tree.WindowSpec,
	depth int32,
	isRoot bool,
	consumerSpecific bool,
) (*plan.WindowSpec, error) {
	w := &plan.WindowSpec{}

	if consumerSpecific && function.GetFunctionIgnoresWindowFrameByName(funcName) && !ws.HasFrame {
		ws.Frame = &tree.FrameClause{Type: tree.Rows}
		ws.Frame.Start = &tree.FrameBound{Type: tree.Preceding, UnBounded: true}
		ws.Frame.End = &tree.FrameBound{Type: tree.Following, UnBounded: true}
	}

	for _, group := range ws.PartitionBy {
		expr, err := b.BindExpr(group, depth, isRoot)
		if err != nil {
			return nil, err
		}
		if err = rejectStandaloneIntervalExpr(b.GetContext(), expr, "window PARTITION BY"); err != nil {
			return nil, err
		}
		if err = rejectWindowResultDependency(b.GetContext(), expr, ctx.windowTag); err != nil {
			return nil, err
		}
		// Partition membership is an equality boundary.  Normalize only the
		// key expression so value-returning window functions still expose the
		// original padded representation.
		expr, err = appendPadSpaceWindowKeyCastIfNeeded(b.GetContext(), expr)
		if err != nil {
			return nil, err
		}
		w.PartitionBy = append(w.PartitionBy, expr)
	}

	if ws.OrderBy != nil {
		w.OrderBy = make([]*plan.OrderBySpec, 0, len(ws.OrderBy))
		for _, order := range ws.OrderBy {
			expr, err := b.BindExpr(order.Expr, depth, isRoot)
			if err != nil {
				return nil, err
			}
			if err = rejectStandaloneIntervalOrderExpr(b.GetContext(), expr); err != nil {
				return nil, err
			}
			if err = rejectWindowResultDependency(b.GetContext(), expr, ctx.windowTag); err != nil {
				return nil, err
			}

			// Keep enum/set window ordering aligned with definition order. The
			// originating block can use the raw storage value; a pure display
			// column crossing a query boundary uses its planner provenance.
			if isEnumOrSetDisplayValueExpr(expr) {
				fn := expr.GetF()
				if validMySQLSpecialDisplayCall(fn) {
					expr = fn.Args[1]
				}
			} else if storageType := ctx.mysqlSpecialOrderTypeForExpr(expr); storageType != nil {
				expr, err = b.mysqlSpecialOrderKey(expr, storageType)
				if err != nil {
					return nil, err
				}
			}
			// Window peer groups and rank ordering use this expression as a key.
			// Apply the same semantic key normalization after any storage-order
			// rewrite, without touching the window function result itself.
			expr, err = appendPadSpaceWindowKeyCastIfNeeded(b.GetContext(), expr)
			if err != nil {
				return nil, err
			}

			orderBy := &plan.OrderBySpec{
				Expr: expr,
				Flag: plan.OrderBySpec_INTERNAL,
			}

			switch order.Direction {
			case tree.Ascending:
				orderBy.Flag |= plan.OrderBySpec_ASC
			case tree.Descending:
				orderBy.Flag |= plan.OrderBySpec_DESC
			}

			switch order.NullsPosition {
			case tree.NullsFirst:
				orderBy.Flag |= plan.OrderBySpec_NULLS_FIRST
			case tree.NullsLast:
				orderBy.Flag |= plan.OrderBySpec_NULLS_LAST
			}

			w.OrderBy = append(w.OrderBy, orderBy)
		}
	}

	if isLocalSlidingRankWindowFunction(funcName) {
		// Decision D4 (#29947): the three local-rank operators derive every
		// row's frame from their own arguments, so a user-written frame would
		// create two conflicting window sources; refuse it, and do not
		// synthesize a default frame on the window spec either: tmrank's
		// width travels as its published (count, unit) function arguments and
		// the operator derives each row's frame at evaluation time.
		if ws.HasFrame {
			return nil, moerr.NewInvalidInput(
				b.GetContext(),
				funcName+"'s window comes from its arguments and does not accept an explicit frame")
		}
		// Decision D21: tmrank resolves RANGE-interval membership through the
		// shared RANGE-search resolver, whose temporal key domain is exactly
		// DATE/TIME/DATETIME/TIMESTAMP (the switch has no T_year case even
		// though IsTemporal() admits it), so restrict the ORDER BY key domain
		// at binding time with a named diagnostic.
		if funcName == "tmrank" &&
			(len(w.OrderBy) != 1 || !isSupportedTmRankOrderKeyOid(w.OrderBy[0].Expr.Typ.Id)) {
			return nil, moerr.NewParseError(
				b.GetContext(),
				"tmrank window order key requires exactly one ORDER BY expression of DATE, TIME, DATETIME or TIMESTAMP type")
		}
		return w, nil
	}

	switch ws.Frame.Start.Type {
	case tree.Following:
		if ws.Frame.Start.UnBounded {
			return nil, moerr.NewParseError(b.GetContext(), "Window '<unnamed window>': frame start cannot be UNBOUNDED FOLLOWING.")
		}
		if ws.Frame.End.Type == tree.Preceding || ws.Frame.End.Type == tree.CurrentRow {
			return nil, newWindowFrameOrderError(b.GetContext())
		}
	case tree.CurrentRow:
		if ws.Frame.End.Type == tree.Preceding {
			return nil, newWindowFrameOrderError(b.GetContext())
		}
	}

	if ws.Frame.End.Type == tree.Preceding && ws.Frame.End.UnBounded {
		return nil, moerr.NewParseError(b.GetContext(), "Window '<unnamed window>': frame end cannot be UNBOUNDED PRECEDING.")
	}

	w.Frame = &plan.FrameClause{
		Type: plan.FrameClause_FrameType(ws.Frame.Type),
		Start: &plan.FrameBound{
			Type:      plan.FrameBound_BoundType(ws.Frame.Start.Type),
			UnBounded: ws.Frame.Start.UnBounded,
		},
		End: &plan.FrameBound{
			Type:      plan.FrameBound_BoundType(ws.Frame.End.Type),
			UnBounded: ws.Frame.End.UnBounded,
		},
	}
	var typ *plan.Type
	var yearNumericFrame bool
	var yearStartRoundsUp, yearEndRoundsUp bool
	switch ws.Frame.Type {
	case tree.Rows:
		typ = &plan.Type{Id: int32(types.T_uint64)}
	case tree.Range:
		if len(w.OrderBy) != 1 && isNRange(ws.Frame) {
			return nil, moerr.NewParseError(b.GetContext(), "Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type")
		}
		if len(w.OrderBy) == 0 {
			break
		}
		if types.T(w.OrderBy[0].Expr.Typ.Id).IsLowPrecisionFloat() && isNRange(ws.Frame) {
			// bf16/float16/float8/float4 order and offset as float32, which holds them exactly
			f32 := plan.Type{Id: int32(types.T_float32)}
			expr, err := appendCastBeforeExpr(b.GetContext(), w.OrderBy[0].Expr, f32)
			if err != nil {
				return nil, err
			}
			w.OrderBy[0].Expr = expr
		}
		if isNRange(ws.Frame) && !windowFrameHasIntervalBound(ws.Frame) &&
			types.T(w.OrderBy[0].Expr.Typ.Id) == types.T_year {
			// A YEAR key is temporal, yet its bounded numeric RANGE domain is
			// numeric (#33171), and rule.GetConstantValue has no T_year literal,
			// so binding the offset in the YEAR domain drops it and the executor
			// reports a missing window frame bound parameter. Install the
			// signed effective order key before the offset folds, so the key
			// and the folded offset share the RANGE search's 64-bit domain.
			// YEAR values are integers, so the membership a numeric offset
			// selects depends only on which side of an integer threshold its
			// boundary lands (PR 33446, review 6102317432 follow-up). Every
			// bound therefore reduces to that integral distance -- the frame's
			// low edge keeps Ceil(offset) when the boundary moves up,
			// Floor(offset) otherwise, mirrored on the high edge -- on the
			// exact bound value before the signed-integer cast, instead of
			// coercing literals into one fixed fractional scale, which
			// rounded 0.999999999999 PRECEDING up to 1 and silently widened
			// the frame. Literal and prepared bounds take the same reduction
			// in yearWindowFrameIntegerDistance.
			i64 := types.T_int64.ToType().PlanType()
			expr, err := appendCastBeforeExpr(b.GetContext(), w.OrderBy[0].Expr, i64)
			if err != nil {
				return nil, err
			}
			w.OrderBy[0].Expr = expr
			yearNumericFrame = true
			desc := ws.OrderBy[0].Direction == tree.Descending
			yearStartRoundsUp = yearFrameBoundRoundsUp(true, ws.Frame.Start.Type == tree.Following, desc)
			yearEndRoundsUp = yearFrameBoundRoundsUp(false, ws.Frame.End.Type == tree.Following, desc)
		}
		typ = rangeFrameBoundType(w.OrderBy[0].Expr.Typ)
		t := types.Type{Oid: types.T(typ.Id)}
		if consumerSpecific && !function.GetFunctionIsWinOrderFunByName(funcName) && isNRange(ws.Frame) && !t.IsNumericOrTemporal() {
			return nil, moerr.NewParseError(b.GetContext(), "Window '<unnamed window>' with RANGE frame requires ORDER BY expression of numeric or temporal type")
		}
	case tree.Groups:
		return nil, moerr.NewNYI(b.GetContext(), "GROUPS in WINDOW FUNCTION condition")
	}
	for _, bound := range []*tree.FrameBound{ws.Frame.Start, ws.Frame.End} {
		if isPreparedWindowIntervalBound(bound.Expr) && !isDirectPreparedWindowIntervalBound(bound.Expr) {
			return nil, moerr.NewNotSupported(b.GetContext(), "prepared parameter markers in interval window frames")
		}
		if isWindowIntervalBoundExpr(bound.Expr) {
			if ws.Frame.Type != tree.Range {
				return nil, moerr.NewParseError(b.GetContext(), "INTERVAL can only be used with RANGE frames")
			}
			if typ == nil || !(types.Type{Oid: types.T(typ.Id)}).IsTemporal() {
				return nil, moerr.NewParseError(b.GetContext(), "RANGE INTERVAL frame requires a temporal ORDER BY expression")
			}
			// MySQL 8 rejects an INTERVAL bound on a YEAR order key during
			// semantic checking -- for EXPLAIN and SELECT alike -- with ER 3589,
			// because YEAR orders numerically and has no interval arithmetic.
			// T_year is the temporal id whose RANGE-search interval key domain
			// is missing: the shared resolver implements DATE, TIME, DATETIME and
			// TIMESTAMP only (decision D21). Reject the same frame here with that
			// meaning instead of passing planning (#33396) and failing in the
			// executor with an internal unsupported-type error.
			if types.T(typ.Id) == types.T_year {
				return nil, moerr.NewParseError(
					b.GetContext(),
					"Window '<unnamed window>' with RANGE frame has ORDER BY expression of numeric type, INTERVAL bound value not allowed")
			}
		}
	}
	if ws.Frame.Type == tree.Range &&
		(isWindowFrameParam(ws.Frame.Start.Expr) || isWindowFrameParam(ws.Frame.End.Expr)) &&
		(typ == nil || !types.Type{Oid: types.T(typ.Id)}.IsNumeric()) {
		return nil, moerr.NewParseError(b.GetContext(), "Window '<unnamed window>' with a parameterized RANGE frame requires a numeric ORDER BY expression")
	}
	if ws.Frame.Type == tree.Rows {
		for _, bound := range []*tree.FrameBound{ws.Frame.Start, ws.Frame.End} {
			if bound != nil {
				if err := validateRowsWindowFrameLiteral(b.GetContext(), bound.Expr); err != nil {
					return nil, err
				}
			}
		}
	}
	var err error
	if ws.Frame.Start.Expr != nil {
		if isWindowFrameParam(ws.Frame.Start.Expr) || isDirectPreparedWindowIntervalBound(ws.Frame.Start.Expr) {
			if yearNumericFrame {
				w.Frame.Start.Val, err = b.bindYearPreparedWindowFrameBound(ws.Frame.Start.Expr, typ, yearStartRoundsUp)
			} else {
				w.Frame.Start.Val, err = b.bindPreparedWindowFrameBound(ws.Frame.Start.Expr, typ)
			}
		} else {
			if yearNumericFrame {
				w.Frame.Start.Val, err = b.makeYearFrameConstValue(ws.Frame.Start.Expr, typ, yearStartRoundsUp)
			} else {
				w.Frame.Start.Val, err = b.makeFrameConstValue(ws.Frame.Start.Expr, typ)
			}
		}
		if err != nil {
			return nil, err
		}
		if err = rejectWindowResultDependency(b.GetContext(), w.Frame.Start.Val, ctx.windowTag); err != nil {
			return nil, err
		}
	}
	if ws.Frame.End.Expr != nil {
		if isWindowFrameParam(ws.Frame.End.Expr) || isDirectPreparedWindowIntervalBound(ws.Frame.End.Expr) {
			if yearNumericFrame {
				w.Frame.End.Val, err = b.bindYearPreparedWindowFrameBound(ws.Frame.End.Expr, typ, yearEndRoundsUp)
			} else {
				w.Frame.End.Val, err = b.bindPreparedWindowFrameBound(ws.Frame.End.Expr, typ)
			}
		} else {
			if yearNumericFrame {
				w.Frame.End.Val, err = b.makeYearFrameConstValue(ws.Frame.End.Expr, typ, yearEndRoundsUp)
			} else {
				w.Frame.End.Val, err = b.makeFrameConstValue(ws.Frame.End.Expr, typ)
			}
		}
		if err != nil {
			return nil, err
		}
		if err = rejectWindowResultDependency(b.GetContext(), w.Frame.End.Val, ctx.windowTag); err != nil {
			return nil, err
		}
	}

	return w, nil
}

// yearFrameBoundRoundsUp reports whether one numeric YEAR frame bound reduces
// its exact offset with ceiling: DESC reverses which of PRECEDING and
// FOLLOWING moves the boundary toward larger keys, and only the frame's
// minimum-value edge keeps rows at or above it. That low edge holds every
// integer key at Ceil(offset) when the offset moves its boundary up and at
// Floor(offset) when it moves it down; the maximum-value edge mirrors it.
// An ascending start and a descending end are the low edge.
func yearFrameBoundRoundsUp(isStart bool, following bool, desc bool) bool {
	movesUp := following != desc
	lowEdge := (isStart && !desc) || (!isStart && desc)
	return movesUp == lowEdge
}

// yearWindowFrameIntegerDistance reduces one bound's exact numerical
// expression to the integral distance whose frame membership it selects
// (PR 33446, review 6102317432) before the signed-integer coercion rounds
// it: 0.999999999999 PRECEDING must stay below the 1 boundary while
// 1.000000000001 PRECEDING must cross it, for literals and for every
// prepared execution. Null bounds keep their null literal. Every numeric
// domain that can carry a frame offset reduces exactly here through the
// floor/ceiling overloads that domain already has, including a typed
// DECIMAL(65,20) prepared parameter binding as decimal256: the signed cast
// then only sees an already-integral distance, so it neither rounds a
// fractional boundary away nor changes the wide-magnitude out-of-range
// contract.
func yearWindowFrameIntegerDistance(ctx context.Context, proc *process.Process, e *plan.Expr, roundsUp bool) (*plan.Expr, error) {
	if e.GetLit() != nil && e.GetLit().Isnull {
		return e, nil
	}
	if !roundsUp {
		// Floor maps every negative offset to a negative distance, so the
		// executor's non-negative RANGE validation already rejects the
		// original value.
		return bindFuncExprImplByPlanExpr(ctx, proc, "floor", []*plan.Expr{e}, true, nil, nil, false, nil)
	}
	// Ceiling is the directional reduction for valid offsets, but it lifts
	// every negative offset in (-1, 0) to zero, which slips past the
	// executor's non-negative validation as a silently widened frame
	// (review 6103000588). Guard the reduction on the original bound value:
	// a negative parameter or literal reduces to -1 and takes the
	// established "window RANGE frame bound must be a finite non-negative
	// numeric value" rejection, while valid offsets keep their exact
	// ceiling.
	negative, err := bindFuncExprImplByPlanExpr(ctx, proc, "<",
		[]*plan.Expr{e, makeYearFrameGuardLiteral(0)}, true, nil, nil, false, nil)
	if err != nil {
		return nil, err
	}
	ceiling, err := bindFuncExprImplByPlanExpr(ctx, proc, "ceiling", []*plan.Expr{e}, true, nil, nil, false, nil)
	if err != nil {
		return nil, err
	}
	return bindFuncExprImplByPlanExpr(ctx, proc, "if",
		[]*plan.Expr{negative, makeYearFrameGuardLiteral(-1), ceiling}, true, nil, nil, false, nil)
}

// makeYearFrameGuardLiteral builds the signed guard literal for the
// integer-distance reduction: the comparison zero against the bound's own
// domain and the fixed negative distance that routes a rejected bound
// into the executor's established non-negative validation.
func makeYearFrameGuardLiteral(v int64) *plan.Expr {
	return &plan.Expr{
		Typ:  types.T_int64.ToType().PlanType(),
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: v}}},
	}
}

// makeYearFrameConstValue binds one numeric YEAR frame bound through the
// shared admission, evaluation and view-binding contracts, with the
// integer-distance reduction inserted before the signed-integer cast.
func (b *baseBinder) makeYearFrameConstValue(expr tree.Expr, typ *plan.Type, roundsUp bool) (*plan.Expr, error) {
	return makeWindowFrameConstValue(b.baseBindExpr, b.builder.compCtx.GetProcess(), b.GetContext(), expr, typ,
		func(e *plan.Expr) (*plan.Expr, error) {
			return yearWindowFrameIntegerDistance(b.GetContext(), b.builder.compCtx.GetProcess(), e, roundsUp)
		})
}

// bindYearPreparedWindowFrameBound threads a prepared numeric YEAR frame
// bound through the same reusability and cast contracts as
// bindPreparedWindowFrameBound, reducing the parameter's exact value to its
// integral distance at every execution instead of letting the integer cast
// round it.
func (b *baseBinder) bindYearPreparedWindowFrameBound(expr tree.Expr, typ *plan.Type, roundsUp bool) (*plan.Expr, error) {
	if b.builder == nil || !b.builder.isReusablePlan() {
		return nil, moerr.NewInvalidInput(b.GetContext(), "only prepare statement can use ? expr")
	}
	if typ == nil {
		return nil, moerr.NewInvalidInput(b.GetContext(), "window frame bound parameter requires a target type")
	}
	bound, err := b.impl.BindExpr(expr, 0, true)
	if err != nil {
		return nil, err
	}
	// Interval-shaped bounds never reach the YEAR numeric frame: the binder
	// rejected them before this specialization.
	bound, err = yearWindowFrameIntegerDistance(b.GetContext(), b.builder.compCtx.GetProcess(), bound, roundsUp)
	if err != nil {
		return nil, err
	}
	return appendCastBeforeExpr(b.GetContext(), bound, *typ)
}

// rangeFrameBoundType returns the arithmetic domain used to fold and carry a
// numeric RANGE offset. Narrow signed ORDER BY columns must not narrow the
// offset itself: key +/- offset is evaluated in the signed 64-bit domain and
// the window executor maps results outside the physical key domain to an
// insertion boundary.
func rangeFrameBoundType(orderType plan.Type) *plan.Type {
	switch types.T(orderType.Id) {
	case types.T_int8, types.T_int16, types.T_int32:
		typ := types.T_int64.ToType().PlanType()
		return &typ
	default:
		typ := orderType
		return &typ
	}
}

func bindWindowFuncExpr(b windowFuncExprBinder, ctx *BindContext, funcName string, astExpr *tree.FuncExpr, depth int32, isRoot bool) (*plan.Expr, error) {
	distinct := astExpr.Type == tree.FUNC_TYPE_DISTINCT
	scalarDistinct := distinct && !strings.EqualFold(funcName, NameQuantileExactWeighted)
	if scalarDistinct {
		switch strings.ToLower(funcName) {
		case "count", "sum", "avg":
		default:
			return nil, moerr.NewNYI(b.GetContext(), "DISTINCT in window function")
		}
		if len(astExpr.Exprs) != 1 {
			return nil, moerr.NewNYI(b.GetContext(), "DISTINCT in window function")
		}
		switch arg := astExpr.Exprs[0].(type) {
		case *tree.Tuple:
			return nil, moerr.NewNYI(b.GetContext(), "DISTINCT in window function")
		case *tree.NumVal:
			if arg.ValType == tree.P_star {
				return nil, moerr.NewNYI(b.GetContext(), "DISTINCT in window function")
			}
		case *tree.UnresolvedName:
			if arg.Star {
				return nil, moerr.NewNYI(b.GetContext(), "DISTINCT in window function")
			}
		}
	}

	if err := validateCountArgs(b.GetContext(), funcName, astExpr); err != nil {
		return nil, err
	}
	ws := cloneWindowSpec(astExpr.WindowSpec)
	if ws == nil {
		return nil, moerr.NewSyntaxErrorf(b.GetContext(), "Window function '%s' requires an OVER clause", funcName)
	}
	if ws.RefName != nil {
		return nil, moerr.NewWindowNoSuchWindow(b.GetContext(), ws.RefName.Origin())
	}
	ensureDefaultWindowFrame(ws)
	resolvedAstExpr := *astExpr
	resolvedAstExpr.WindowSpec = ws
	if err := validateWindowFuncNoNested(b.GetContext(), &resolvedAstExpr); err != nil {
		return nil, err
	}
	orderedSetSpec, orderedSet := orderedSetAggregateSpecFor(funcName, astExpr.WithinGroup)
	if len(astExpr.OrderBy) > 0 && !orderedSet {
		return nil, moerr.NewNYI(b.GetContext(), "function-local ORDER BY in window function")
	}

	astStr := windowExprAstKey(&resolvedAstExpr)

	// Ordered-set aggregates use the same executor overload as their scalar
	// aggregate form. Lower the WITHIN GROUP expression to the first function
	// argument while keeping OVER's PARTITION BY / ORDER BY / frame in the
	// WindowSpec below.
	windowArgs := astExpr.Exprs
	var err error
	var orderedSetOrder *tree.Order
	if orderedSet {
		orderedSetOrder, err = validateOrderedSetAggregateShape(
			b.GetContext(), funcName, astExpr, orderedSetSpec)
		if err != nil {
			return nil, err
		}
		windowArgs = make([]tree.Expr, 0, 1+len(astExpr.Exprs))
		windowArgs = append(windowArgs, orderedSetOrder.Expr)
		windowArgs = append(windowArgs, astExpr.Exprs...)
	}

	// The ewm shape rules (missing decay, explicit frame, ORDER BY
	// presence) run BEFORE the registry bind so the §7 messages win over
	// the generic wrong-parameters family.
	if function.GetFunctionIsWinEwmFunByName(strings.ToLower(funcName)) {
		if err := validateEwmWindowCallShape(b.GetContext(), funcName, astExpr, ws); err != nil {
			return nil, err
		}
	}

	// window function
	isUda, err := b.isUdaCall(funcName)
	if err != nil {
		return nil, err
	}
	var windowFunc *plan.Expr
	if isUda {
		windowFunc, err = b.bindUdaCall(funcName, astExpr, depth)
	} else {
		windowFunc, err = b.bindPreparedNumericFuncExpr(funcName, windowArgs, depth, distinct)
	}
	if err != nil {
		return nil, err
	}
	if distinct {
		if f := windowFunc.GetF(); f != nil {
			if scalarDistinct {
				if len(f.Args) != 1 || f.Args[0].Typ.Id == int32(types.T_tuple) {
					return nil, moerr.NewNYI(b.GetContext(), "DISTINCT in window function")
				}
				functionID, _ := function.DecodeOverloadID(f.Func.Obj)
				f.Args[0], err = normalizeDistinctAggArgument(b.GetContext(), functionID, f.Args[0])
				if err != nil {
					return nil, err
				}
			}
			f.Func.Obj = int64(uint64(f.Func.Obj) | function.Distinct)
		}
	}
	if function.GetFunctionIsWinIndicatorFunByName(funcName) || isLocalSlidingRankWindowFunction(funcName) {
		// bf16/float16/float8/float4 values reach the kernels as float32, which holds them exactly
		if f := windowFunc.GetF(); f != nil && len(f.Args) > 0 && types.T(f.Args[0].Typ.Id).IsLowPrecisionFloat() {
			arg, err := appendCastBeforeExpr(b.GetContext(), f.Args[0], plan.Type{Id: int32(types.T_float32)})
			if err != nil {
				return nil, err
			}
			f.Args[0] = arg
		}
	}
	if function.GetFunctionIsWinIndicatorFunByName(funcName) {
		// Section-4 SQL surface of the technical-indicator kernels
		// (issue #29949): required ORDER BY, explicit-frame rejection and
		// the constant-integer period domain.
		if err := validateIndicatorWindowSpec(
			b.GetContext(), funcName, ws, windowFunc, b.GetProcess()); err != nil {
			return nil, err
		}
	}
	if orderedSet {
		if err = applyOrderedSetAggregateDirection(
			b.GetContext(), windowFunc, orderedSetSpec, orderedSetOrder); err != nil {
			return nil, err
		}
	}
	if err = rejectWindowResultDependency(b.GetContext(), windowFunc, ctx.windowTag); err != nil {
		return nil, err
	}
	w, err := bindWindowSpec(b, ctx, funcName, ws, depth, isRoot, true)
	if err != nil {
		return nil, err
	}
	w.WindowFunc = windowFunc
	w.Name = funcName

	// Post-bind on the resolved arguments: decay and policy constancy, the
	// typed decay shape and the event-time ORDER BY rules (§7).
	if function.GetFunctionIsWinEwmFunByName(strings.ToLower(funcName)) {
		if err := validateEwmWindowCallSignatures(b.GetContext(), funcName, windowFunc, w); err != nil {
			return nil, err
		}
	}
	if !isUda {
		if err := SplitAggregateConfig(b.GetContext(), windowFunc.GetF()); err != nil {
			return nil, err
		}
	}

	if colPos, ok := ctx.windowByAst[astStr]; ok {
		return buildWindowColRefExpr(ctx, ctx.windows[colPos].Typ, colPos), nil
	}

	colPos := int32(len(ctx.windows))
	ctx.windows = append(ctx.windows, &plan.Expr{
		Typ:  w.WindowFunc.Typ,
		Expr: &plan.Expr_W{W: w},
	})
	ctx.windowByAst[astStr] = colPos
	if ctx.builder != nil {
		ctx.builder.rememberLiteralZeroValueWindow(astExpr, ws, ctx.windows[colPos])
	}

	return buildWindowColRefExpr(ctx, w.WindowFunc.Typ, colPos), nil
}

// validateIndicatorWindowSpec enforces the section-4 SQL surface contract
// of the technical-indicator window kernels (issue #29949; docs/design/
// technical_indicator_window_kernels.md): ORDER BY inside OVER is required
// (series order is part of the operator's mathematical definition),
// explicit ROWS/RANGE/GROUPS frames are rejected (the period parameter
// defines extent), and the period argument must fold to an integer constant
// in [1, 1024].
func validateIndicatorWindowSpec(
	ctx context.Context,
	funcName string,
	ws *tree.WindowSpec,
	bound *plan.Expr,
	proc *process.Process,
) error {
	if len(ws.OrderBy) == 0 {
		return moerr.NewInvalidInputf(ctx,
			"window function '%s' requires an ORDER BY expression: series order is part of the indicator's definition",
			funcName)
	}
	if ws.HasFrame {
		return moerr.NewInvalidInputf(ctx,
			"window frame is not applicable to %s: the period is given by %s's parameter",
			funcName, funcName)
	}
	fn := bound.GetF()
	if fn == nil {
		return moerr.NewInternalErrorf(ctx, "invalid bound window function %s", funcName)
	}
	if len(fn.Args) == 0 || !types.MustTypeFromPlan(fn.Args[0].Typ).IsNumeric() {
		return moerr.NewInvalidInputf(ctx, "argument 1 of %s must be numeric", funcName)
	}
	if funcName == "cumpositivestreak" {
		return nil
	}
	if len(fn.Args) != 2 {
		return moerr.NewInvalidInputf(ctx, "%s takes exactly two arguments (x, n)", funcName)
	}
	if defines.IsNoEvaluationViewBinding(ctx) {
		return nil
	}
	period, err := constantFoldedPeriod(ctx, fn.Args[1], proc)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if err != nil || period < 1 || period > 1024 {
		return moerr.NewInvalidInputf(ctx,
			"period argument of %s must be a constant integer in [1, 1024]", funcName)
	}
	return nil
}

// constantFoldedPeriod evaluates a period expression through the package's
// shared deterministic constant-expression evaluator - the same ConstantFold
// used inside base binding and the optimizer - and reports the folded
// integer. Section 4 admits any expression that folds to an integer
// constant, including deterministic scalar functions outside the base
// binder's automatic fold set (LENGTH('abc'), GREATEST(2,3)); the evaluator
// itself refuses to fold volatile, real-time, aggregate or window
// functions, expressions that evaluate only with warnings, and errors, so
// every such form plus non-constant inputs, NULL and non-integer results
// is rejected by the caller's period check. Without a
// process (builder-less unit-test stubs) only a directly-bound integer
// literal qualifies. The folded value decides admission only; the executed
// period still flows through the argument expression's own evaluation and
// the executor-side per-row validation.
func constantFoldedPeriod(ctx context.Context, expr *plan.Expr, proc *process.Process) (int64, error) {
	if expr == nil {
		return 0, nil
	}
	folded := expr
	if proc != nil {
		var err error
		folded, err = foldBoundConstant(ctx, DeepCopyExpr(expr), proc)
		if err != nil {
			return 0, err
		}
	}
	if !types.T(folded.Typ.Id).IsInteger() {
		return 0, nil
	}
	lit := folded.GetLit()
	if lit == nil || lit.Isnull {
		return 0, nil
	}
	if value, ok := literalSignedValue(lit); ok {
		return value, nil
	}
	if value, ok := literalUnsignedValue(lit); ok && value <= math.MaxInt64 {
		return int64(value), nil
	}
	return 0, nil
}

// validateRowsWindowFrameLiteral rejects a non-integral ROWS literal before
// the ordinary uint64 coercion can round it. Exact zero-scale spellings such
// as 2.0 remain integers; NULL retains the established illegal-frame error.
func validateRowsWindowFrameLiteral(ctx context.Context, expr tree.Expr) error {
	negative := false
	expr = unwrapParenExpr(expr)
	for {
		unary, ok := expr.(*tree.UnaryExpr)
		if !ok || (unary.Op != tree.UNARY_PLUS && unary.Op != tree.UNARY_MINUS) {
			break
		}
		negative = negative != (unary.Op == tree.UNARY_MINUS)
		expr = unwrapParenExpr(unary.Expr)
	}
	literal, ok := expr.(*tree.NumVal)
	if !ok {
		return nil
	}
	if literal.ValType == tree.P_null {
		return newWindowFrameIllegalError(ctx)
	}
	if literal.ValType != tree.P_decimal && literal.ValType != tree.P_float64 {
		return nil
	}
	text := literal.String()
	if negative {
		text = "-" + text
	}
	value, ok := windowFrameDecimal(text)
	if !ok || !value.IsInt() || !value.Num().IsUint64() {
		return newWindowFrameIllegalError(ctx)
	}
	return nil
}

func isWindowFrameParam(expr tree.Expr) bool {
	_, ok := expr.(*tree.ParamExpr)
	return ok
}

func isDirectPreparedWindowIntervalBound(expr tree.Expr) bool {
	interval, ok := expr.(*tree.FuncExpr)
	if !ok || len(interval.Exprs) != 2 || !isWindowFrameParam(interval.Exprs[0]) {
		return false
	}
	_, ok = interval.Exprs[1].(*tree.TimeUnitExpr)
	return ok
}

func isPreparedWindowIntervalBound(expr tree.Expr) bool {
	interval, ok := expr.(*tree.FuncExpr)
	if !ok {
		return false
	}
	return hasWindowFrameParam(interval)
}

// isWindowIntervalBoundExpr reports whether one frame bound is the
// INTERVAL n unit function form the RANGE binder treats as an interval bound.
func isWindowIntervalBoundExpr(expr tree.Expr) bool {
	interval, ok := expr.(*tree.FuncExpr)
	if !ok || len(interval.Exprs) != 2 {
		return false
	}
	_, ok = interval.Exprs[1].(*tree.TimeUnitExpr)
	return ok
}

// windowFrameHasIntervalBound reports whether either bound of the frame is
// interval-shaped. A YEAR order key keeps its temporal domain for such frames
// so the binder can distinguish the numeric-offset install from the interval
// rejection, instead of silently folding the offset into the numeric domain.
func windowFrameHasIntervalBound(f *tree.FrameClause) bool {
	return f != nil &&
		((f.Start != nil && isWindowIntervalBoundExpr(f.Start.Expr)) ||
			(f.End != nil && isWindowIntervalBoundExpr(f.End.Expr)))
}

func hasWindowFrameParam(expr tree.Expr) bool {
	switch expr := expr.(type) {
	case *tree.ParamExpr:
		return true
	case *tree.BinaryExpr:
		return hasWindowFrameParam(expr.Left) || hasWindowFrameParam(expr.Right)
	case *tree.UnaryExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.ComparisonExpr:
		return hasWindowFrameParam(expr.Left) ||
			hasWindowFrameParam(expr.Right) ||
			hasWindowFrameParam(expr.Escape)
	case *tree.AndExpr:
		return hasWindowFrameParam(expr.Left) || hasWindowFrameParam(expr.Right)
	case *tree.XorExpr:
		return hasWindowFrameParam(expr.Left) || hasWindowFrameParam(expr.Right)
	case *tree.OrExpr:
		return hasWindowFrameParam(expr.Left) || hasWindowFrameParam(expr.Right)
	case *tree.NotExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.IsNullExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.IsNotNullExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.IsUnknownExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.IsNotUnknownExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.IsTrueExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.IsNotTrueExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.IsFalseExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.IsNotFalseExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.Subquery:
		// A frame bound cannot be folded through a subquery safely.
		return true
	case *tree.ValueOf:
		return hasWindowFrameParam(expr.Call)
	case *tree.FuncExpr:
		return hasWindowFrameParamInExprs(expr.Exprs) || hasWindowFrameParamInOrderBy(expr.OrderBy)
	case *tree.ExprList:
		return hasWindowFrameParamInExprs(expr.Exprs)
	case *tree.ParenExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.CastExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.CollateExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.BitCastExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.Tuple:
		return hasWindowFrameParamInExprs(expr.Exprs)
	case *tree.RangeCond:
		return hasWindowFrameParam(expr.Left) ||
			hasWindowFrameParam(expr.From) ||
			hasWindowFrameParam(expr.To)
	case *tree.CaseExpr:
		if hasWindowFrameParam(expr.Expr) || hasWindowFrameParam(expr.Else) {
			return true
		}
		for _, when := range expr.Whens {
			if when != nil && (hasWindowFrameParam(when.Cond) || hasWindowFrameParam(when.Val)) {
				return true
			}
		}
	case *tree.IntervalExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.DefaultVal:
		return hasWindowFrameParam(expr.Expr)
	case *tree.VarExpr:
		return hasWindowFrameParam(expr.Expr)
	case *tree.SerialExtractExpr:
		return hasWindowFrameParam(expr.SerialExpr) || hasWindowFrameParam(expr.IndexExpr)
	case *tree.FullTextMatchExpr:
		return hasWindowFrameParam(expr.Pattern)
	}
	return false
}

func hasWindowFrameParamInExprs(exprs tree.Exprs) bool {
	for _, expr := range exprs {
		if hasWindowFrameParam(expr) {
			return true
		}
	}
	return false
}

func hasWindowFrameParamInOrderBy(orderBy tree.OrderBy) bool {
	for _, order := range orderBy {
		if order != nil && hasWindowFrameParam(order.Expr) {
			return true
		}
	}
	return false
}

func (b *baseBinder) bindPreparedWindowFrameBound(expr tree.Expr, typ *plan.Type) (*plan.Expr, error) {
	if b.builder == nil || !b.builder.isReusablePlan() {
		return nil, moerr.NewInvalidInput(b.GetContext(), "only prepare statement can use ? expr")
	}
	if typ == nil {
		return nil, moerr.NewInvalidInput(b.GetContext(), "window frame bound parameter requires a target type")
	}
	bound, err := b.impl.BindExpr(expr, 0, true)
	if err != nil {
		return nil, err
	}
	if isDirectPreparedWindowIntervalBound(expr) {
		// Retain the original unit and scalar source for per-execution
		// normalization. A temporal cast here would erase the offset's domain.
		return bound, nil
	}
	return appendCastBeforeExpr(b.GetContext(), bound, *typ)
}

func buildWindowColRefExpr(ctx *BindContext, typ plan.Type, colPos int32) *plan.Expr {
	return &plan.Expr{
		Typ: typ,
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				RelPos: ctx.windowTag,
				ColPos: colPos,
			},
		},
	}
}

// admitWindowIntervalBindSource is the shared pre-evaluation admission
// boundary for every window-interval bind source (frame bounds and tmrank's
// width alike). A bound is evaluated HERE at bind time -- before the
// frontend's mo_ctl sys-admin gate runs on the built plan -- and the evaluated
// bound is then replaced by a constant so the gate's plan scan can never see
// it. A control function (mo_ctl / fault_inject) is never a legitimate
// interval magnitude, so reject it outright rather than let its cluster-wide
// side effect fire unauthenticated (#28985). The ctl execution-entry backstop
// also blocks it, but this gives a precise error and refuses it for every
// account, including sys-admin.
func admitWindowIntervalBindSource(bindCtx context.Context, e *Expr) error {
	if HasMoCtrl(e) {
		return moerr.NewNotSupported(bindCtx, "mo_ctl or fault_inject is not allowed in a window frame bound")
	}
	return nil
}

// windowIntervalBindSourceAdmitted is the static shape admission for an
// eagerly evaluated window-interval source: literal constants, the direct
// prepared magnitude marker (the raw pair's retained source) and
// deterministic constant-foldable spines -- the resolver's fold-switch
// operators over literals plus functions the registry positively proves
// pure -- are admitted. Every other shape -- a column reference, an indirect
// prepared form (a marker inside arithmetic), a subquery, a window entry or
// a volatile/effectful function such as rand() or sleep() whose foldable
// argument shapes do not prove purity -- is refused BEFORE any eager
// evaluation (tmrank's conversion routes through it; frame bounds keep their
// established emergent rejection so their observable errors do not shift).
func windowIntervalBindSourceAdmitted(e *Expr) bool {
	switch item := e.Expr.(type) {
	case *plan.Expr_Lit, *plan.Expr_P:
		// Only the direct whole-magnitude marker is admitted at the top
		// level (D18's retained source); the spine walk below rejects a
		// marker nested inside arithmetic as an indirect prepared form.
		return true
	case *plan.Expr_F:
		return windowIntervalFunctionNodeAdmitted(item.F)
	default:
		return false
	}
}

// windowIntervalFoldSpineAdmitted walks the argument spine of a function
// source: literals (and the cast protocol's inert TargetType descriptor,
// which carries no evaluated child) and function nodes admitted by
// windowIntervalFunctionNodeAdmitted only. A prepared marker hidden inside
// arithmetic is an indirect prepared form and must not reach the eager
// executor.
func windowIntervalFoldSpineAdmitted(e *Expr) bool {
	switch item := e.Expr.(type) {
	case *plan.Expr_Lit:
		return true
	case *plan.Expr_T:
		// The base cast binder wraps a cast's target type as the function's
		// second argument; a decimal literal binds as cast(literal, type), so
		// the descriptor is part of every constant-foldable decimal source.
		return item.T != nil
	case *plan.Expr_F:
		return windowIntervalFunctionNodeAdmitted(item.F)
	default:
		return false
	}
}

// windowIntervalFunctionNodeAdmitted gates one function node of an eagerly
// evaluated window-interval source. Argument shapes alone cannot admit a
// function: rand() and sleep(0) take literal-shaped arguments, yet evaluating
// rand() at bind time freezes a nondeterministic width into the plan (D22's
// constant-foldable admission) and sleep() runs its side effect during
// binding. The gate therefore mirrors the guarded fold of the geometry SRID
// probe (isGeometrySRIDConstFoldSafe): the resolver's fold-switch operators
// that the ordinary bind's own constant fold evaluates stay admitted by
// name, and every other function is admitted only through the registry's
// positively proven pure value set -- GetFunctionIsProvenPureFoldableById,
// never through the absence of a flag, so rand/sleep-style volatility,
// real-time overloads, internal machinery and unproven builtins are all
// refused pre-evaluation. Every argument must pass the spine walk.
func windowIntervalFunctionNodeAdmitted(f *plan.Function) bool {
	if f == nil || f.Func == nil {
		return false
	}
	switch f.Func.GetObjName() {
	case "+", "-", "*", "/", "div", "%", "mod", "unary_plus", "unary_minus",
		"unary_tilde", "cast", "serial", "serial_full":
	default:
		if !function.GetFunctionIsProvenPureFoldableById(f.Func.GetObj()) {
			return false
		}
	}
	for _, arg := range f.Args {
		if !windowIntervalFoldSpineAdmitted(arg) {
			return false
		}
	}
	return true
}

func makeWindowFrameConstValue(
	baseBindExpr func(tree.Expr, int32, bool) (*Expr, error),
	proc *process.Process,
	bindCtx context.Context,
	expr tree.Expr,
	typ *plan.Type,
	wrap ...func(*plan.Expr) (*plan.Expr, error),
) (*plan.Expr, error) {
	e, err := baseBindExpr(expr, 0, true)
	if err != nil {
		return nil, err
	}
	// The shared admission boundary owns the #28985 control-function
	// prohibition for every route that eagerly evaluates a window interval
	// bind source (tmrank's conversion calls it too).
	if err := admitWindowIntervalBindSource(bindCtx, e); err != nil {
		return nil, err
	}
	if e.Typ.Id == int32(types.T_interval) {
		return resetWindowIntervalExpr(bindCtx, proc, e)
	}
	if typ == nil {
		return e, nil
	}
	if len(wrap) > 0 && wrap[0] != nil {
		e, err = wrap[0](e)
		if err != nil {
			return nil, err
		}
	}
	e, err = appendCastBeforeExpr(bindCtx, e, *typ)
	if err != nil {
		return nil, err
	}
	if defines.IsNoEvaluationViewBinding(bindCtx) {
		// Publication scope validation (#27767) binds a stored definition's
		// window frame bound without evaluating it: the eager executor here
		// executes every function of the bound expression at bind time. The
		// bound expression itself proves the frame clause binds against the
		// validating schema, the marker keeps the optimizer's rewrite
		// pipeline from running at all, and the subscriber's own compile
		// evaluates frame bounds as usual. Literal bounds - the only form a
		// well-formed view's frame uses - are unaffected: they bind to
		// literals and never needed the executor.
		return e, nil
	}

	executor, err := colexec.NewExpressionExecutor(proc, e)
	if err != nil {
		return nil, err
	}
	defer executor.Free()
	vec, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		return nil, err
	}
	if vec.GetType().Oid == types.T_decimal256 {
		// Literal has no Decimal256 scalar variant. Keep the exact coefficient
		// in the existing vector-literal representation, owned independently of
		// the expression executor, rather than publishing a nil scalar literal.
		data, err := vec.MarshalBinary()
		if err != nil {
			return nil, err
		}
		requiresDecimal, err := plan.RequiresMORPCVersion89DecimalLiteralSemantics(e)
		if err != nil {
			return nil, err
		}
		return &plan.Expr{Typ: *typ, Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{
			Len: int32(vec.Length()), Data: data, DecimalLiteralRequiresV82: requiresDecimal,
		}}}, nil
	}
	c := rule.GetConstantValue(vec, false, 0, rule.ExprStringSource(e, proc))
	rule.PreserveFoldedDecimalLiteralSemantics(e, c)

	return &plan.Expr{
		Typ:  *typ,
		Expr: &plan.Expr_Lit{Lit: c},
	}, nil
}

func resetWindowIntervalExpr(bindCtx context.Context, proc *process.Process, e *Expr) (*Expr, error) {
	// Defense-in-depth for the shared admission boundary (#28985 / decision
	// D22): the frame-bound gate already runs it, but this normalizer
	// evaluates its source eagerly and is safe only when every caller admits
	// first. A pure read-only re-check keeps any future route honest.
	if err := admitWindowIntervalBindSource(bindCtx, e.Expr.(*plan.Expr_List).List.List[0]); err != nil {
		return nil, err
	}
	e1 := e.Expr.(*plan.Expr_List).List.List[0]
	e2 := e.Expr.(*plan.Expr_List).List.List[1]

	intervalTypeStr := e2.Expr.(*plan.Expr_Lit).Lit.Value.(*plan.Literal_Sval).Sval
	intervalType, err := types.IntervalTypeOf(intervalTypeStr)
	if err != nil {
		return nil, err
	}

	if e1.GetLit() != nil && e1.GetLit().Isnull {
		return nil, newWindowFrameIllegalError(bindCtx)
	}
	if types.T(e1.Typ.Id).IsMySQLString() && e1.GetLit() != nil {
		value, unit, null, err := types.NormalizeWindowInterval(e1.GetLit().GetSval(), intervalType, false)
		if err != nil {
			return nil, err
		}
		result, err := setWindowIntervalValue(bindCtx, e, value, unit)
		if err == nil && null {
			result.GetList().List[0].GetLit().Isnull = true
			result.GetList().List[0].Typ.NotNullable = false
		}
		return result, err
	}

	isTimeUnit := intervalType == types.Second || intervalType == types.Minute ||
		intervalType == types.Hour || intervalType == types.Day
	if isTimeUnit {
		if finalValue, negative, handled, err := normalizeDecimalIntervalValue(e1, intervalType); err != nil {
			return nil, err
		} else if handled {
			if negative {
				return nil, newWindowFrameIllegalError(bindCtx)
			}
			return setWindowIntervalValue(bindCtx, e, finalValue, types.MicroSecond)
		}
	}
	isDecimalOrFloat := e1.Typ.Id == int32(types.T_decimal64) ||
		e1.Typ.Id == int32(types.T_decimal128) || e1.Typ.Id == int32(types.T_float32) ||
		e1.Typ.Id == int32(types.T_float64)
	lit := e1.GetLit()
	if isTimeUnit && isDecimalOrFloat && lit != nil && !lit.Isnull {
		var floatVal float64
		var hasValue bool

		if dval, ok := lit.Value.(*plan.Literal_Dval); ok {
			floatVal = dval.Dval
			hasValue = true
		} else if fval, ok := lit.Value.(*plan.Literal_Fval); ok {
			floatVal = float64(fval.Fval)
			hasValue = true
		} else if d64val, ok := lit.Value.(*plan.Literal_Decimal64Val); ok {
			d64 := types.Decimal64(d64val.Decimal64Val.A)
			scale := e1.Typ.Scale
			if scale < 0 {
				scale = 0
			}
			floatVal = types.Decimal64ToFloat64(d64, scale)
			hasValue = true
		} else if d128val, ok := lit.Value.(*plan.Literal_Decimal128Val); ok {
			d128 := types.Decimal128{B0_63: uint64(d128val.Decimal128Val.A), B64_127: uint64(d128val.Decimal128Val.B)}
			scale := e1.Typ.Scale
			if scale < 0 {
				scale = 0
			}
			floatVal = types.Decimal128ToFloat64(d128, scale)
			hasValue = true
		}

		if hasValue {
			if floatVal < 0 {
				return nil, newWindowFrameIllegalError(bindCtx)
			}
			var finalValue int64
			switch intervalType {
			case types.Second:
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec)))
			case types.Minute:
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec*types.SecsPerMinute)))
			case types.Hour:
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec*types.SecsPerHour)))
			case types.Day:
				finalValue = int64(math.Round(floatVal * float64(types.MicroSecsPerSec*types.SecsPerDay)))
			}
			return setWindowIntervalValue(bindCtx, e, finalValue, types.MicroSecond)
		}
	}

	typ := &plan.Type{Id: int32(types.T_int64)}
	numberExpr, err := appendCastBeforeExpr(bindCtx, e1, *typ)
	if err != nil {
		return nil, err
	}

	if defines.IsNoEvaluationViewBinding(bindCtx) {
		// Validation binds a stored definition's interval frame bound without
		// evaluating it (#27767): this executor executes every function of
		// the bound value at bind time, while the probe needs only the fact
		// that the interval binds. Normalization itself is pure literal
		// rewriting done above; the subscriber's own compile evaluates and
		// normalizes as usual.
		return e, nil
	}

	proc = processForBoundExpr(bindCtx, numberExpr, proc)
	executor, err := colexec.NewExpressionExecutor(proc, numberExpr)
	if err != nil {
		return nil, err
	}
	defer executor.Free()
	vec, err := executor.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
	if err != nil {
		return nil, err
	}
	c := rule.GetConstantValue(vec, false, 0, rule.ExprStringSource(numberExpr, proc))

	var finalValue int64
	if c.Isnull {
		return nil, newWindowFrameIllegalError(bindCtx)
	} else if ival, ok := c.Value.(*plan.Literal_I64Val); ok {
		finalValue = ival.I64Val
	} else {
		return nil, moerr.NewInvalidInput(bindCtx, "invalid interval value")
	}

	return setWindowIntervalValue(bindCtx, e, finalValue, intervalType)
}

func setWindowIntervalValue(
	bindCtx context.Context,
	e *Expr,
	value int64,
	intervalType types.IntervalType,
) (*Expr, error) {
	if value < 0 {
		return nil, newWindowFrameIllegalError(bindCtx)
	}

	list := e.Expr.(*plan.Expr_List).List.List
	valueExpr := makePlan2Int64ConstExprWithType(value)
	valueExpr.GetLit().DecimalLiteralRequiresV82 = decimalIntervalRequiresProtocol(list[0])
	list[0] = valueExpr
	e.Expr.(*plan.Expr_List).List.List[1] = makePlan2Int64ConstExprWithType(int64(intervalType))
	return e, nil
}

// bindTmRankWidthArgument converts tmrank's bound T_interval width into the
// internal (count, unit) function arguments the catalog registers (decisions
// D14/D18/D22). The binder's name-keyed conversion case calls it BEFORE
// overload resolution, so no raw T_interval is ever published.
//
//   - the #28985 control-function prohibition runs first (the shared
//     admission boundary's tier 1, same message as the frame-bound gate);
//   - a direct prepared magnitude retains the raw pair -- the marker source
//     expression plus the unit-string literal -- exactly as prepared frame
//     bounds retain theirs, materializing per execution through the shared
//     raw pipeline;
//   - every other source passes the static admission walk and then the window
//     frame-bound normalization matrix (D14/D20), yielding the normalized
//     pair (int64 count const -- possibly null-marked for the D15
//     NULL-arithmetic outcome -- plus int64 unit code).
//
// Non-foldable magnitudes and indirect prepared forms are refused by the
// admission walk ahead of the eager const-fold instead of relying on the
// executor's emergent failure.
func bindTmRankWidthArgument(
	bindCtx context.Context,
	proc *process.Process,
	interval *Expr,
	name string,
) (count *Expr, unit *Expr, err error) {
	listPair := interval.GetList()
	if listPair == nil || len(listPair.List) != 2 ||
		listPair.List[0] == nil || listPair.List[1] == nil {
		return nil, nil, moerr.NewInvalidArg(bindCtx, name+" interval width", "malformed interval")
	}
	if err := admitWindowIntervalBindSource(bindCtx, listPair.List[0]); err != nil {
		return nil, nil, err
	}
	if listPair.List[0].GetP() != nil {
		return listPair.List[0], listPair.List[1], nil
	}
	if !windowIntervalBindSourceAdmitted(listPair.List[0]) {
		return nil, nil, moerr.NewInvalidArg(bindCtx, name+" interval width",
			"a constant, foldable expression or direct parameter")
	}
	if proc == nil {
		return nil, nil, moerr.NewInvalidInput(bindCtx, name+" interval width must be a constant")
	}
	normalized, normErr := resetWindowIntervalExpr(bindCtx, proc, interval)
	if normErr != nil {
		return nil, nil, normErr
	}
	normList := normalized.GetList()
	return normList.List[0], normList.List[1], nil
}

// isLocalSlidingRankWindowFunction reports the three argument-windowed
// frame-local competition rank operators of issue #29947.
func isLocalSlidingRankWindowFunction(name string) bool {
	switch name {
	case "mrank", "cumrank", "tmrank":
		return true
	}
	return false
}

// isSupportedTmRankOrderKeyOid matches the shared RANGE-search resolver's
// temporal key domain exactly: T_year is deliberately absent (decision D21).
func isSupportedTmRankOrderKeyOid(id int32) bool {
	switch types.T(id) {
	case types.T_date, types.T_time, types.T_datetime, types.T_timestamp:
		return true
	}
	return false
}

func newWindowFrameOrderError(ctx context.Context) error {
	return moerr.NewParseError(ctx, "Window '<unnamed window>': frame start cannot be after frame end.")
}

func newWindowFrameIllegalError(ctx context.Context) error {
	return moerr.NewParseError(ctx, "Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type")
}

// ewmAstStringLiteral reads a SQL string literal from the AST (the
// parser hands strings to the binder as P_char NumVal constants).
func ewmAstStringLiteral(ast tree.Expr) (string, bool) {
	nv, ok := ast.(*tree.NumVal)
	if !ok || nv.ValType != tree.P_char {
		return "", false
	}
	return nv.String(), true
}

// validateEwmWindowCallShape enforces the §7 signature-table rules that
// need only the call shape: the declared decay argument itself (the
// positional arity below the minimum), the explicit-frame rejection and
// the required ORDER BY expression in the OVER clause.
func validateEwmWindowCallShape(
	ctx context.Context, funcName string, astExpr *tree.FuncExpr, ws *tree.WindowSpec,
) error {
	valueArgs := 1
	switch funcName {
	case NameEwmCov, NameEwmCorr:
		valueArgs = 2
	}
	if len(astExpr.Exprs) < valueArgs+1 {
		return moerr.NewInvalidInput(ctx,
			"invalid argument: ewm statistics require a declared decay (alpha or 'halflife' half-life)")
	}
	// The 'halflife' tag declares its h at the next position and is never a
	// policy argument. Its misuse must keep the specific halflife message
	// even when the registry's generic arity/type checkpoint would otherwise
	// fail first (§7 signature table).
	tagAtDecay := false
	if s, ok := ewmAstStringLiteral(astExpr.Exprs[valueArgs]); ok && s == NameEwmHalfLifeTag {
		tagAtDecay = true
		if len(astExpr.Exprs) < valueArgs+2 {
			return moerr.NewInvalidInput(ctx,
				"invalid argument: ewm halflife decay requires a strictly positive half-life constant")
		}
		if _, isString := ewmAstStringLiteral(astExpr.Exprs[valueArgs+1]); isString {
			return moerr.NewInvalidInput(ctx,
				"invalid argument: ewm halflife decay requires a strictly positive half-life constant")
		}
	}
	for i := valueArgs + 1; i < len(astExpr.Exprs); i++ {
		if s, ok := ewmAstStringLiteral(astExpr.Exprs[i]); ok && s == NameEwmHalfLifeTag {
			if !(tagAtDecay && i == valueArgs+1) {
				return moerr.NewInvalidInput(ctx,
					"invalid argument: ewm halflife decay requires a strictly positive half-life constant")
			}
		}
	}
	if astExpr.WindowSpec != nil && astExpr.WindowSpec.HasFrame {
		return moerr.NewInvalidInput(ctx,
			"ewm statistics do not support explicit window frames")
	}
	if ws == nil || len(ws.OrderBy) == 0 {
		return moerr.NewInvalidInput(ctx,
			"ewm statistics require an ORDER BY in the OVER clause")
	}
	return nil
}

// validateEwmWindowCallSignatures enforces the §7 rules that read the
// resolved arguments: every decay/policy position is a constant or a
// prepared marker (the composition boundary resolves values), and an
// EVENT-TIME call — the decay position is the 'halflife' tag as a
// string literal — requires exactly one ASC ORDER BY expression whose
// key type is numeric or temporal. Marker-typed decay positions defer
// the event-time verdict to the execution boundary (the resolved mode
// passes the same checks there), so those calls keep the row-mode
// ORDER BY latitude at bind time.
func validateEwmWindowCallSignatures(
	ctx context.Context, funcName string, windowFunc *plan.Expr, w *plan.WindowSpec,
) error {
	valueArgs := 1
	switch funcName {
	case NameEwmCov, NameEwmCorr:
		valueArgs = 2
	}
	f := windowFunc.GetF()
	if f == nil || len(f.Args) <= valueArgs {
		return moerr.NewInvalidInput(ctx,
			"invalid argument: ewm statistics require a declared decay (alpha or 'halflife' half-life)")
	}
	// §9: decay and policy arguments are constant per execution — a
	// prepare-time marker, a session variable, a real-time expression
	// (SECOND(CURRENT_TIMESTAMP()) and kin), and a statement-level
	// constant expression (a constant CASE, or IFNULL which binding
	// lowers to CASE) each resolve to one row-independent value at
	// every execution, so admission is judged with runtime-constant
	// semantics: function.IsRuntimeConstant reports input-row
	// independence, while the foldability policy of IsConstant rejects
	// every CASE node — including fully constant ones, which would
	// never reach the per-execution configuration evaluation that
	// already owns them. The prepared caches are gated
	// (PreparedPlanHasEwmParams) so each execution rebuilds its
	// configuration from a fresh evaluation; column-dependent
	// expressions, volatile functions and nested aggregate/window calls
	// are still rejected here.
	for i := valueArgs; i < len(f.Args); i++ {
		if !function.IsRuntimeConstant(f.Args[i]) {
			return moerr.NewInvalidInput(ctx,
				"ewm statistics require constant decay and policy arguments")
		}
	}
	decay := f.Args[valueArgs]
	// The event-time ORDER BY rules apply only when the decay resolves
	// to the 'halflife' tag as a string LITERAL at planning time. A
	// string-typed decay that is a prepare marker (a bare ? binds
	// T_text) defers the mode verdict to the per-execution configuration
	// boundary, which re-runs these same §7 checks on the resolved mode;
	// at bind time such a call keeps the row-mode ORDER BY latitude. A
	// string literal other than the tag falls through to the declared-
	// decay rejection below instead of the event-time catalog.
	if lit := decay.GetLit(); lit != nil && !lit.GetIsnull() {
		switch types.T(decay.Typ.Id) {
		case types.T_varchar, types.T_char, types.T_text:
			if lit.GetSval() == NameEwmHalfLifeTag {
				if len(w.OrderBy) != 1 {
					return moerr.NewInvalidInput(ctx,
						"invalid argument: event-time ewm statistics require exactly one ORDER BY expression")
				}
				flag := w.OrderBy[0].GetFlag()
				if flag&plan.OrderBySpec_DESC != 0 {
					return moerr.NewInvalidInput(ctx,
						"invalid argument: event-time ewm statistics require ascending ORDER BY")
				}
				switch types.T(w.OrderBy[0].Expr.Typ.Id) {
				case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
					types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
					types.T_float32, types.T_float64,
					types.T_bf16, types.T_float16, types.T_float8, types.T_float4,
					types.T_decimal64, types.T_decimal128, types.T_decimal256,
					types.T_timestamp, types.T_datetime, types.T_date:
				default:
					return moerr.NewInvalidInput(ctx,
						"event-time ewm statistics require a numeric or temporal ORDER BY key")
				}
			}
		}
	}
	return validateEwmLiteralDecayValues(ctx, f, valueArgs)
}

// ewmLiteralNumericValue reads the float64 value of an integral or
// floating literal. A boolean or string literal reports ok=false; a
// parameter, folded expression or decimal-typed literal has no literal
// value here and keeps the execution-boundary verdict.
func ewmLiteralNumericValue(expr *plan.Expr, lit *plan.Literal) (float64, bool) {
	// typeswitch:partial plan.Literal carries no bf16/float16/float8/float4 value; such constants stay unfolded
	switch types.T(expr.Typ.Id) {
	case types.T_float64:
		return lit.GetDval(), true
	case types.T_float32:
		return float64(lit.GetFval()), true
	case types.T_int64:
		return float64(lit.GetI64Val()), true
	case types.T_int32:
		return float64(lit.GetI32Val()), true
	case types.T_int16:
		return float64(lit.GetI16Val()), true
	case types.T_int8:
		return float64(lit.GetI8Val()), true
	case types.T_uint64:
		return float64(lit.GetU64Val()), true
	case types.T_uint32:
		return float64(lit.GetU32Val()), true
	case types.T_uint16:
		return float64(lit.GetU16Val()), true
	case types.T_uint8:
		return float64(lit.GetU8Val()), true
	case types.T_decimal64:
		d := lit.GetDecimal64Val()
		if d == nil {
			return 0, false
		}
		return types.Decimal64ToFloat64(types.Decimal64(d.A), expr.Typ.Scale), true
	case types.T_decimal128:
		d := lit.GetDecimal128Val()
		if d == nil {
			return 0, false
		}
		return types.Decimal128ToFloat64(types.Decimal128{
			B0_63: uint64(d.A), B64_127: uint64(d.B)}, expr.Typ.Scale), true
	}
	return 0, false
}

// validateEwmLiteralDecayValues binds the §7 literal decay rows at
// planning time: a literal alpha outside (0,1], a literal decay string
// other than 'halflife', a 'halflife' tag without a numeric strictly
// positive literal h, and the tag misplaced into a policy position.
// Parameters, folded expressions and decimal literals are validated at
// the per-execution configuration boundary instead.
func validateEwmLiteralDecayValues(ctx context.Context, f *plan.Function, valueArgs int) error {
	constant := func(arg *plan.Expr) (*plan.Literal, bool) {
		lit := arg.GetLit()
		return lit, lit != nil && !lit.GetIsnull()
	}
	decay := f.Args[valueArgs]
	lit, ok := constant(decay)
	if ok {
		// typeswitch:partial plan.Literal carries no bf16/float16/float8/float4 value; such constants stay unfolded
		switch types.T(decay.Typ.Id) {
		case types.T_varchar, types.T_char, types.T_text:
			if lit.GetSval() != NameEwmHalfLifeTag {
				return moerr.NewInvalidInput(ctx,
					"invalid argument: ewm statistics require a declared decay (alpha or 'halflife' half-life)")
			}
			if len(f.Args) < valueArgs+2 {
				return moerr.NewInvalidInput(ctx,
					"invalid argument: ewm halflife decay requires a strictly positive half-life constant")
			}
			hLit, hOk := constant(f.Args[valueArgs+1])
			if !hOk {
				return nil
			}
			v, numeric := ewmLiteralNumericValue(f.Args[valueArgs+1], hLit)
			if !numeric || !(v > 0) {
				return moerr.NewInvalidInput(ctx,
					"invalid argument: ewm halflife decay requires a strictly positive half-life constant")
			}
		case types.T_float64, types.T_float32, types.T_int64, types.T_int32,
			types.T_int16, types.T_int8, types.T_uint64, types.T_uint32,
			types.T_uint16, types.T_uint8, types.T_decimal64, types.T_decimal128:
			v, numeric := ewmLiteralNumericValue(decay, lit)
			if numeric && !(v > 0.0 && v <= 1.0) {
				return moerr.NewInvalidInput(ctx,
					"invalid argument: ewm statistics require alpha in (0,1]")
			}
		}
	}
	// the 'halflife' tag is only valid at the decay position (§7)
	for i := valueArgs + 1; i < len(f.Args); i++ {
		argLit, argOk := constant(f.Args[i])
		if !argOk {
			continue
		}
		switch t := types.T(f.Args[i].Typ.Id); t {
		case types.T_varchar, types.T_char, types.T_text:
			if argLit.GetSval() == NameEwmHalfLifeTag {
				return moerr.NewInvalidInput(ctx,
					"invalid argument: ewm halflife decay requires a strictly positive half-life constant")
			}
		}
	}
	return nil
}
