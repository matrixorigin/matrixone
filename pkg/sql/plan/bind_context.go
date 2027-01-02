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
	"github.com/matrixorigin/matrixone/pkg/defines"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

func NewBindContext(builder *QueryBuilder, parent *BindContext) *BindContext {
	bc := &BindContext{
		builder:             builder,
		groupByAst:          make(map[string]int32),
		groupByCanonicalAst: make(map[string]int32),
		groupByParamAst:     make(map[string]int32),
		aggregateByAst:      make(map[string]int32),
		aliasExpandedExprs:  make(map[*tree.ParenExpr]int32),
		groupConcatByExpr:   make(map[*tree.FuncExpr]int32),
		sampleByAst:         make(map[string]int32),
		projectByExpr:       make(map[string]int32),
		windowByAst:         make(map[string]int32),
		timeByAst:           make(map[string]int32),

		projectColByAst: make(map[string]int32),

		aliasMap:         make(map[string]*aliasItem),
		aliasFrequency:   make(map[string]int),
		bindingByTag:     make(map[int32]*Binding),
		nullExtendedTags: make(map[int32]bool),
		bindingByTable:   make(map[string]*Binding),
		bindingByCol:     make(map[string]*Binding),
		outerUsingCols:   make(map[string][]string),
		sqlUdfArgs:       make(map[string]*plan.Expr),
		parent:           parent,
		boundCtes:        make(map[string]*CTERef),
		boundViews:       make(map[[2]string]*tree.CreateView),
	}

	if builder != nil {
		if builder.integerPrecision == nil {
			builder.integerPrecision = newIntegerPrecisionBuilder()
		}
		if defines.IsLegacyViewCTEScope(builder.GetContext()) {
			bc.legacyCTEScope = true
			// The same marker-free definition also keeps the released
			// TimeWindow placement during schema inference: the regeneration
			// context installs this ambient only from the described
			// definition's own marker, so nested or marked definitions stay
			// whole-statement validated.
			bc.releasedTimeWindowPlacement = true
		}
		bc.integerPrecision = builder.integerPrecision
		bc.lower = builder.compCtx.GetLowerCaseTableNames()
		if parent == nil && builder.GetContext().Value(viewSchemaContextKey{}) != nil {
			bc.defaultDatabase = builder.compCtx.DefaultDatabase()
		}
		if parent == nil && builder.persistedViewTarget != "" {
			requiredProtocol := int64(0)
			bc.persistedExpressionProtocolRequirement = &requiredProtocol
		}
		if parent == nil {
			// D11 carrier one: resolve the statement compatibility scalar once
			// at (root) BindContext entry from the session flag the executors
			// read. Children inherit it below.
			bc.mysqlConditionalBooleanContracts = function.MySQLConditionalBooleanContractsFromProcess(builder.compCtx.GetProcess())
			bc.mysqlConditionalBooleanContractsValid = true
		}
	}

	if parent != nil {
		bc.persistedExpressionProtocolRequirement = parent.persistedExpressionProtocolRequirement
		bc.ctasExecutionProtocolRequirement = parent.ctasExecutionProtocolRequirement
		bc.mysqlConditionalBooleanContracts = parent.mysqlConditionalBooleanContracts
		bc.mysqlConditionalBooleanContractsValid = parent.mysqlConditionalBooleanContractsValid
		bc.existentialBlock = parent.existentialBlock
		bc.subqueryNestingDepth = parent.subqueryNestingDepth
		// Like parentQuery, skip scopes without a binder (set operations, WITH).
		if parent.binder == nil {
			bc.aggregateInputParent = parent.aggregateInputParent
		}
		bc.lower = parent.lower
		bc.defaultDatabase = parent.defaultDatabase
		bc.cteName = parent.cteName
		bc.queryBlockOwner = parent.queryBlockOwner
		bc.cteOwnerChain = parent.cteOwnerChain
		bc.legacyCTEScope = parent.legacyCTEScope
		bc.releasedTimeWindowPlacement = parent.releasedTimeWindowPlacement
		if parent.bindingCte() {
			bc.cteByName = parent.cteByName
			bc.cteState = parent.cteState
		}
		bc.snapshot = parent.snapshot
		bc.remapOption = parent.remapOption
		bc.numericCteByName = parent.numericCteByName
		bc.viewPath = append([]*plan.ViewStep(nil), parent.viewPath...)
		bc.publishedViewSource = parent.publishedViewSource
		bc.publishedViewSubscription = parent.publishedViewSubscription
		bc.publishedViewInPublisherCatalog = parent.publishedViewInPublisherCatalog
		bc.restoreViewMySQLSpecialTypes = parent.restoreViewMySQLSpecialTypes
		bc.captureViewStarExpansion = parent.captureViewStarExpansion
		bc.expandedSelectLists = parent.expandedSelectLists
	}

	return bc
}

func (bc *BindContext) appendHeading(heading string, provenance headingProvenance) {
	index := int32(len(bc.headings))
	bc.headings = append(bc.headings, heading)
	bc.setHeadingProvenance(index, provenance)
}

func (bc *BindContext) setHeading(index int, heading string, provenance headingProvenance) {
	bc.headings[index] = heading
	bc.setHeadingProvenance(int32(index), provenance)
}

func (bc *BindContext) headingProvenanceFor(index int) headingProvenance {
	return cloneHeadingProvenance(bc.headingProvenance[int32(index)])
}

func (bc *BindContext) setHeadingProvenance(index int32, provenance headingProvenance) {
	if len(provenance.parts) == 0 {
		if bc.headingProvenance != nil {
			delete(bc.headingProvenance, index)
		}
		return
	}
	if bc.headingProvenance == nil {
		bc.headingProvenance = make(headingProvenanceMap)
	}
	bc.headingProvenance[index] = cloneHeadingProvenance(provenance)
}

// headingProvenanceForBindingColumn returns the structural heading metadata
// for a column exposed by a derived binding. The lookup is deliberately based
// on the binding's column ordinal: the binding name is lower-cased for name
// resolution, while headingProvenance retains the original expression syntax.
func headingProvenanceForBindingColumn(binding *Binding, col string) headingProvenance {
	if binding == nil {
		return headingProvenance{}
	}
	colPos, ok := binding.colIdByName[col]
	if !ok || colPos < 0 || int(colPos) >= len(binding.cols) {
		return headingProvenance{}
	}
	return cloneHeadingProvenance(binding.headingProvenance[colPos])
}

// headingProvenanceForUsing returns metadata for the visible column emitted
// by a JOIN ... USING clause. A non-FOJ USING column is the chosen side's
// value, so only that binding contributes to its heading. A coalesced column
// can contain values from every listed arm; preserve metadata only when all
// arms have identical structural provenance. If any arm is ordinary or the
// arms disagree, returning empty metadata applies the existing safe
// full-lowercase normalization deterministically.
func (bc *BindContext) headingProvenanceForUsing(using NameTuple) headingProvenance {
	if len(using.coalesceArms) < 2 {
		return headingProvenanceForBindingColumn(bc.bindingByTable[using.table], using.col)
	}

	var provenance headingProvenance
	for i, table := range using.coalesceArms {
		candidate := headingProvenanceForBindingColumn(bc.bindingByTable[table], using.col)
		if len(candidate.parts) == 0 {
			return headingProvenance{}
		}
		if i == 0 {
			provenance = candidate
			continue
		}
		if !headingProvenanceEqual(provenance, candidate) {
			return headingProvenance{}
		}
	}
	return provenance
}

// newCTEDeclarationContext records the name-resolution scope at a WITH
// declaration without retaining bindings that the declaring query block adds
// later while binding its FROM clause. The normal child-context constructor
// carries default-database, snapshot, CTE-state, rewrite, and view metadata;
// detaching the new context from ctx then leaves only the already-existing
// outer query blocks available for correlation.
func newCTEDeclarationContext(builder *QueryBuilder, ctx *BindContext) *BindContext {
	declarationCtx := NewBindContext(builder, ctx)
	declarationCtx.parent = ctx.parent
	declarationCtx.cteByName = ctx.cteByName
	for name, cteRef := range ctx.boundCtes {
		declarationCtx.boundCtes[name] = cteRef
	}
	return declarationCtx
}

// parentQuery follows correlation ancestry. Declaration-only WITH frames have
// no binder: they participate in lexical lookup, but add no query depth.
func (bc *BindContext) parentQuery() *BindContext {
	if bc == nil {
		return nil
	}
	parent := bc.parent
	for parent != nil && parent.binder == nil {
		parent = parent.parent
	}
	return parent
}

func (bc *BindContext) rootTag() int32 {
	if bc.bindingRecurCte() && bc.sinkTag > 0 {
		return bc.sinkTag
	} else if bc.resultTag > 0 {
		return bc.resultTag
	} else {
		return bc.projectTag
	}
}

func (bc *BindContext) topTag() int32 {
	if bc.resultTag > 0 {
		return bc.resultTag
	} else {
		return bc.projectTag
	}
}

// displacedCandidateVisible reports whether a definition displaced by a
// later same-name declaration may serve the current lookup: it must not
// itself be a still-pending declaration under any active declaration-order
// restriction. A recursive seed reading an enclosing name can otherwise bind
// a later enclosing sibling that has not come into scope yet instead of
// failing (or falling back to a genuine physical table).
func (bc *BindContext) displacedCandidateVisible(name string, outer *CTERef) bool {
	return (outer.declaredRecursive || !bc.cteInBinding(name, outer)) &&
		(bc.cteOwnerChain == nil || !bc.cteOwnerChain.pendingCTE(name, outer))
}

// displacedVisibleCandidate walks the displaced-declaration chain in
// declaration order and returns the first definition of this name that is
// actually visible here: a displaced link records the older same-name
// declaration it shadowed, and that candidate may itself still be pending in
// this binding (a later enclosing sibling), so the walk follows each link
// until it reaches one that is not pending, instead of consulting a single
// hop or resolving by spelling. The chain is bounded by the recorded
// displaced links of this name's declaration history.
func (bc *BindContext) displacedVisibleCandidate(name string, cte *CTERef) *CTERef {
	if bc.legacyCTEScope {
		// Legacy persisted bindings resolve like the release: displaced links
		// are never consulted.
		return nil
	}
	for cte != nil {
		outer := cte.shadowedOuter
		if outer == nil || outer == cte {
			return nil
		}
		if bc.displacedCandidateVisible(name, outer) {
			return outer
		}
		cte = outer
	}
	return nil
}

// declaredInside reports whether this WITH declaration was authored in the
// body region of owner. A nested declaration cannot bypass that owner's
// later-sibling mask, while an enclosing declaration may still be visible.
func (cte *CTERef) declaredInside(owner *CTERef) bool {
	if cte.declarationCtx == nil {
		return false
	}
	for region := cte.declarationCtx.cteOwnerChain; region != nil; region = region.next {
		if region.cte == owner {
			return true
		}
	}
	return false
}

func (bc *BindContext) findCTE(name string) *CTERef {

	// the cte is masked already, we don't go further
	if bc.cteState.masked(name) {
		if bc.legacyCTEScope {
			// A persisted pre-correction definition keeps the released
			// resolution: a masked name has no CTE candidate here and the
			// lookup falls through exactly as the release that authored
			// the definition behaved.
			return nil
		}
		// A later same-WITH declaration is not yet in scope at this binding
		// frame. MySQL CTE name resolution keeps the enclosing definition
		// visible instead of failing the lookup: walk the frame chain — a map
		// entry declared by the same WITH clause as the CTE currently being
		// bound is the pending later declaration, so serve the enclosing
		// definition it displaced. Other entries can serve only when
		// declared outside the masked body and already visible here.
		cur := bc.cteState.cte
		for frame := bc; frame != nil; frame = frame.parent {
			if frame != bc && frame.cteState.masked(name) && frame.cteState.cte != cur {
				// Only a different region's pending declaration is a lexical
				// boundary: frames sharing the current mask owner belong to
				// the same region (the subquery/derived children of the body
				// being bound), so the walk continues to the declaration
				// frame and serves the displaced definition there. Before
				// stopping at a genuine outer boundary, consult that frame
				// for the displaced sibling once.
				if cte, ok := frame.cteByName[name]; ok && cur != nil && cte != cur &&
					cte.withClause != nil && cte.withClause == cur.withClause {
					if outer := bc.displacedVisibleCandidate(name, cte); outer != nil {
						return outer
					}
				}
				break
			}
			if cte, ok := frame.cteByName[name]; ok {
				if cur != nil && cte != cur && cte.withClause != nil && cte.withClause == cur.withClause {
					if outer := bc.displacedVisibleCandidate(name, cte); outer != nil {
						return outer
					}
					// The displaced link served nothing: an older lexically
					// visible definition of this name may still live in an
					// enclosing frame, so keep walking instead of failing here.
				} else if !cte.declaredInside(cur) && bc.displacedCandidateVisible(name, cte) {
					return cte
				}
			}
		}
		return nil
	}
	if cte, ok := bc.cteByName[name]; ok && (cte.declaredRecursive || !bc.cteInBinding(name, cte)) {
		if !bc.cteState.masked(name) {
			// Machinery frames can reach a declaration map without the
			// region state; the immutable owner chain still knows the regions
			// this lookup runs inside, so a later same-WITH declaration is
			// withheld (or resolves to the definition it displaced) while
			// earlier siblings keep serving normally.
			if bc.cteOwnerChain != nil && bc.cteOwnerChain.pendingCTE(name, cte) {
				if outer := bc.displacedVisibleCandidate(name, cte); outer != nil {
					return outer
				}
				return nil
			}
			return cte
		}
	}

	parent := bc.parent
	for parent != nil {
		// the cte is masked already, we don't go further
		if parent.cteState.masked(name) {
			// Before stopping at this boundary, serve the displaced
			// definition of a chain-pending sibling that this frame can
			// reach.
			if cte, ok := parent.cteByName[name]; ok && bc.cteOwnerChain != nil && bc.cteOwnerChain.pendingCTE(name, cte) {
				if outer := bc.displacedVisibleCandidate(name, cte); outer != nil {
					return outer
				}
			}
			break
		}
		if cte, ok := parent.cteByName[name]; ok && (cte.declaredRecursive || !bc.cteInBinding(name, cte)) {
			if !parent.cteState.masked(name) {
				if bc.cteOwnerChain != nil && bc.cteOwnerChain.pendingCTE(name, cte) {
					if outer := bc.displacedVisibleCandidate(name, cte); outer != nil {
						return outer
					}
					return nil
				}
				return cte
			}
		}

		parent = parent.parent
	}

	return nil
}

func (bc *BindContext) recordCteInBinding(name string, cte CteBindState) {
	bc.boundCtes[name] = cte.cte
	bc.cteState = cte
}

func (bc *BindContext) cteInBinding(name string, ref *CTERef) bool {
	for scope := bc; scope != nil; scope = scope.parent {
		// Numeric inference sets the active state without recording a binding.
		if scope.cteState.cte == ref || scope.boundCtes[name] == ref {
			return true
		}
	}
	return false
}

func (bc *BindContext) activeRecursiveCteState(cte *CTERef) (CteBindState, bool) {
	for cur := bc; cur != nil; cur = cur.parent {
		state := cur.cteState
		if state.cte == cte && state.cteBindType == CteBindTypeRecurStmt {
			return state, true
		}
	}
	return CteBindState{}, false
}

// initStmtInBinding reports whether the exact CTE declaration is currently
// being bound as the initial statement of a recursive CTE somewhere in the
// BindContext chain. bindRecursiveCte records that state only while it binds
// the anchor, so a reference that resolves to the same declaration inside the
// anchor re-enters bindCte before the declaration is published and rebinds the
// anchor again without bound. Only the resolved declaration counts: the same
// word bound to a different CTE (an inner WITH) or used as a derived-table
// alias resolves to a different declaration and stays resolvable.
func (bc *BindContext) initStmtInBinding(cte *CTERef) bool {
	for cur := bc; cur != nil; cur = cur.parent {
		state := cur.cteState
		if state.cte == cte && state.cteBindType == CteBindTypeInitStmt {
			return true
		}
	}
	return false
}

func (bc *BindContext) viewInBinding(schema, name string, view *tree.CreateView) bool {
	cur := bc
	pair := [2]string{schema, name}
	for cur != nil {
		if _, ok := cur.boundViews[pair]; ok {
			return true
		}
		cur = cur.parent
	}
	bc.boundViews[pair] = view
	return false
}

func (bc *BindContext) recordViews(views []string) {
	//go to the top BindContext
	cur := bc
	for cur != nil && cur.parent != nil {
		cur = cur.parent
	}
	//save views to the top BindContext
	if cur != nil {
		cur.views = append(cur.views, views...)
	}
}

// bindRecursiveRef makes the recursive reference with the given tag visible in
// bc, the context of the FROM item that names it without an alias.
// bindRecursiveCte binds the reference only in the context of the member's
// query block. That is bc itself when the reference is the whole FROM clause.
// A join gives each of its sides a context of its own, whose ON, USING and
// NATURAL conditions cannot see the block.
func (bc *BindContext) bindRecursiveRef(tag int32) {
	if bc.bindingByTag[tag] != nil {
		return
	}
	for scope := bc.parent; scope != nil; scope = scope.parent {
		binding := scope.bindingByTag[tag]
		if binding == nil {
			continue
		}
		bc.bindings = append(bc.bindings, binding)
		bc.bindingByTag[tag] = binding
		bc.bindingByTable[binding.table] = binding
		bc.bindingTree = &BindingTreeNode{binding: binding}
		bc.recursiveRef = binding
		return
	}
}

// bindingOfColumn returns the binding an unqualified column belongs to, or nil
// if the column is ambiguous. The columns of the recursive reference come last:
// another table of the FROM item with a column of the same name wins. That is
// not an ambiguity error, as it is in MySQL, because recursive members have
// always been accepted that way.
func (bc *BindContext) bindingOfColumn(col string) (*Binding, bool) {
	if binding, ok := bc.bindingByCol[col]; ok {
		return binding, true
	}
	if bc.recursiveRef == nil {
		return nil, false
	}
	pos, ok := bc.recursiveRef.colIdByName[col]
	if !ok {
		return nil, false
	}
	if pos == AmbiguousName {
		return nil, true
	}
	return bc.recursiveRef, true
}

// setRecursiveRef makes binding the recursive reference of bc. The block of a
// recursive member knows the columns of the reference under the name of the CTE
// before its FROM clause is bound. They move to binding, because with an alias
// for the reference that name can belong to another table.
func (bc *BindContext) setRecursiveRef(binding *Binding) {
	bc.recursiveRef = binding
	for col, existing := range bc.bindingByCol {
		if existing != nil && bc.hiddenByAlias(existing) {
			bc.bindingByCol[col] = binding
		}
	}
}

// hiddenByAlias reports whether binding is the recursive reference under the
// name of its CTE while the FROM clause gives it an alias. Another table may
// then use that name.
func (bc *BindContext) hiddenByAlias(binding *Binding) bool {
	return bc.recursiveRef != nil && binding != bc.recursiveRef && binding.tag == bc.recursiveRef.tag
}

func (bc *BindContext) mergeContexts(ctx context.Context, left, right *BindContext) error {
	left.parent = bc
	right.parent = bc
	for tag := range left.nullExtendedTags {
		bc.nullExtendedTags[tag] = true
	}
	for tag := range right.nullExtendedTags {
		bc.nullExtendedTags[tag] = true
	}

	if left.recursiveRef != nil {
		bc.setRecursiveRef(left.recursiveRef)
	} else if right.recursiveRef != nil {
		bc.setRecursiveRef(right.recursiveRef)
	}

	for _, binding := range left.bindings {
		bc.bindings = append(bc.bindings, binding)
		bc.bindingByTag[binding.tag] = binding
		bc.bindingByTable[binding.table] = binding
	}

	for _, binding := range right.bindings {
		if existing, ok := bc.bindingByTable[binding.table]; ok && existing != binding && !bc.hiddenByAlias(existing) {
			return moerr.NewInvalidInputf(ctx, "table '%s' specified more than once", binding.table)
		}

		bc.bindings = append(bc.bindings, binding)
		bc.bindingByTag[binding.tag] = binding
		bc.bindingByTable[binding.table] = binding
	}

	for col, binding := range left.bindingByCol {
		bc.bindingByCol[col] = binding
	}

	for col, binding := range right.bindingByCol {
		// The block of a recursive member knows the columns of the recursive
		// reference before its FROM clause is merged into it. They do not
		// conflict with the same columns of the reference itself.
		existing, ok := bc.bindingByCol[col]
		if ok && (existing == nil || binding == nil || existing.tag != binding.tag) {
			bc.bindingByCol[col] = nil
		} else {
			bc.bindingByCol[col] = binding
		}
	}

	// Propagate outer-using coalesce lists upward so that resolution at
	// this BindContext (or in an enclosing subquery) still emits coalesce
	// for cols merged through inner FOJ-USING. addUsingCol below reads from
	// the child contexts directly, so a second-overwrite here is safe; for
	// cols that become ambiguous (both children expose them), bindingByCol
	// is set to nil and the ambiguity error fires before outerUsingCols
	// is consulted.
	for col, list := range left.outerUsingCols {
		bc.outerUsingCols[col] = list
	}
	for col, list := range right.outerUsingCols {
		bc.outerUsingCols[col] = list
	}

	bc.bindingTree = &BindingTreeNode{
		left:  left.bindingTree,
		right: right.bindingTree,
	}

	return nil
}

// replaceBinding replaces one outward table binding without leaving its old
// table or column names visible. The caller must finish validating the new
// binding before calling this helper.
func (bc *BindContext) replaceBinding(oldBinding, newBinding *Binding) {
	for i, binding := range bc.bindings {
		if binding == oldBinding {
			bc.bindings[i] = newBinding
			break
		}
	}

	if bc.bindingByTag[oldBinding.tag] == oldBinding {
		bc.bindingByTag[oldBinding.tag] = newBinding
	}
	if bc.bindingByTable[oldBinding.table] == oldBinding {
		delete(bc.bindingByTable, oldBinding.table)
	}
	bc.bindingByTable[newBinding.table] = newBinding

	for col, binding := range bc.bindingByCol {
		if binding == oldBinding {
			delete(bc.bindingByCol, col)
		}
	}
	for _, col := range newBinding.cols {
		if _, ok := bc.bindingByCol[col]; ok {
			bc.bindingByCol[col] = nil
		} else {
			bc.bindingByCol[col] = newBinding
		}
	}

	bc.bindingTree = &BindingTreeNode{binding: newBinding}
}

func (bc *BindContext) addUsingCol(col string, typ plan.Node_JoinType, left, right *BindContext) (*plan.Expr, error) {
	leftBinding, ok := left.bindingOfColumn(col)
	if !ok {
		return nil, moerr.NewBadFieldErrorf(bc.binder.GetContext(), "invalid input: column '%s' specified in USING clause does not exist in left table", col)
	}
	if leftBinding == nil {
		return nil, moerr.NewInvalidInputf(bc.binder.GetContext(), "common column '%s' appears more than once in left table", col)
	}

	rightBinding, ok := right.bindingOfColumn(col)
	if !ok {
		return nil, moerr.NewBadFieldErrorf(bc.binder.GetContext(), "invalid input: column '%s' specified in USING clause does not exist in right table", col)
	}
	if rightBinding == nil {
		return nil, moerr.NewInvalidInputf(bc.binder.GetContext(), "common column '%s' appears more than once in right table", col)
	}

	leftCoalesce := left.outerUsingCols[col]
	rightCoalesce := right.outerUsingCols[col]
	if err := bc.checkUsingMemberLists(col, leftBinding, leftCoalesce, rightBinding, rightCoalesce); err != nil {
		return nil, err
	}

	chosen, chosenCoalesce := leftBinding, leftCoalesce
	if typ == plan.Node_RIGHT {
		chosen, chosenCoalesce = rightBinding, rightCoalesce
	}
	bc.bindingByCol[col] = chosen

	var mergedArms []string
	switch {
	case typ == plan.Node_OUTER:
		// FULL OUTER JOIN ... USING(col): merged value is
		// COALESCE(<left arms>, <right arms>). Each side may itself already
		// be a coalesce list from a nested FOJ-USING.
		leftArms := leftCoalesce
		if len(leftArms) == 0 {
			leftArms = []string{leftBinding.table}
		}
		rightArms := rightCoalesce
		if len(rightArms) == 0 {
			rightArms = []string{rightBinding.table}
		}
		mergedArms = make([]string, 0, len(leftArms)+len(rightArms))
		mergedArms = append(mergedArms, leftArms...)
		mergedArms = append(mergedArms, rightArms...)
		bc.outerUsingCols[col] = mergedArms
	case len(chosenCoalesce) > 0:
		// LEFT/INNER/RIGHT USING: merged column adopts the chosen side's
		// value; preserve any prior coalesce list from a nested FOJ-USING.
		mergedArms = chosenCoalesce
		bc.outerUsingCols[col] = chosenCoalesce
	default:
		// Drop any list inherited from the unchosen side via mergeContexts.
		delete(bc.outerUsingCols, col)
	}

	bc.bindingTree.using = append(bc.bindingTree.using, NameTuple{
		table:        chosen.table,
		col:          col,
		coalesceArms: mergedArms,
	})

	leftEq, err := bc.buildUsingEqOperand(col, leftBinding, leftCoalesce)
	if err != nil {
		return nil, err
	}
	rightEq, err := bc.buildUsingEqOperand(col, rightBinding, rightCoalesce)
	if err != nil {
		return nil, err
	}
	expr, err := BindFuncExprImplByPlanExpr(bc.binder.GetContext(), "=", []*plan.Expr{leftEq, rightEq})

	return expr, err
}

// checkUsingMemberLists rejects a USING column whose ENUM or SET lists number a
// label differently on the two sides. The equality compares stored numbers, so
// it would match different labels. Comparing labels instead costs the join its
// index lookup. A side merged by a prior FULL OUTER JOIN ... USING(col) stands
// for all its arms, which that join has already checked against each other. A
// View may still be defined with such a join, so that one an earlier version
// created can be described, dumped and restored; reading it fails.
func (bc *BindContext) checkUsingMemberLists(col string, left *Binding, leftArms []string, right *Binding, rightArms []string) error {
	if err := bc.builder.checkPlanningCanceled(); err != nil {
		return err
	}
	leftBindings := bc.usingArms(left, leftArms)
	rightBindings := bc.usingArms(right, rightArms)
	if bc.builder.usingMemberLists.sameNumbering(usingTypes(col, leftBindings), usingTypes(col, rightBindings)) {
		return nil
	}
	if _, viewBinding := bc.builder.compCtx.(persistentRelationResolver); viewBinding {
		return nil
	}
	return moerr.NewNotSupportedf(bc.binder.GetContext(),
		"JOIN USING or NATURAL JOIN on column '%s', whose ENUM or SET lists differ in members or order; use ON with %s = %s and any other join columns",
		col, usingOperandText(col, leftBindings), usingOperandText(col, rightBindings))
}

func usingTypes(col string, arms []*Binding) []*plan.Type {
	columns := make([]*plan.Type, len(arms))
	for i, arm := range arms {
		columns[i] = arm.types[arm.colIdByName[col]]
	}
	return columns
}

func (bc *BindContext) usingArms(binding *Binding, tables []string) []*Binding {
	if len(tables) < 2 {
		return []*Binding{binding}
	}
	arms := make([]*Binding, len(tables))
	for i, table := range tables {
		arms[i] = bc.bindingByTable[table]
	}
	return arms
}

func usingOperandText(col string, arms []*Binding) string {
	names := make([]string, len(arms))
	for i, arm := range arms {
		names[i] = arm.table + "." + col
	}
	if len(names) == 1 {
		return names[0]
	}
	return "coalesce(" + strings.Join(names, ", ") + ")"
}

// buildUsingEqOperand returns the operand for one side of a USING equality.
// If the side has been merged through a prior FULL OUTER JOIN ... USING(col),
// the operand is COALESCE(arm1.col, arm2.col, ...); otherwise it is just
// binding.col.
func (bc *BindContext) buildUsingEqOperand(col string, binding *Binding, coalesceArms []string) (*plan.Expr, error) {
	if len(coalesceArms) < 2 {
		colPos := binding.colIdByName[col]
		if read, affected, err := bc.bindVirtualTimestampRead(binding, colPos, 0); err != nil {
			return nil, err
		} else if affected {
			return read, nil
		}
		return GetColExpr(*binding.types[colPos], binding.tag, colPos), nil
	}
	args := make([]*plan.Expr, 0, len(coalesceArms))
	for _, t := range coalesceArms {
		b := bc.bindingByTable[t]
		colPos := b.colIdByName[col]
		if read, affected, err := bc.bindVirtualTimestampRead(b, colPos, 0); err != nil {
			return nil, err
		} else if affected {
			args = append(args, read)
			continue
		}
		args = append(args, GetColExpr(*b.types[colPos], b.tag, colPos))
	}
	return BindFuncExprImplByPlanExpr(bc.binder.GetContext(), "coalesce", args)
}

func (bc *BindContext) addUsingColForCrossL2(col string, typ plan.Node_JoinType, left, right *BindContext) (*plan.Expr, error) {
	leftBinding, ok := left.bindingByCol[col]
	if ok {
		leftPos := leftBinding.colIdByName[col]
		return GetColExpr(*leftBinding.types[leftPos], leftBinding.tag, leftPos), nil
	}

	rightBinding, ok := right.bindingByCol[col]
	if ok {
		rightPos := rightBinding.colIdByName[col]
		return GetColExpr(*rightBinding.types[rightPos], rightBinding.tag, rightPos), nil
	}
	return nil, moerr.NewBadFieldErrorf(bc.binder.GetContext(), "invalid input: column '%s' specified in USING clause does not exist in left or right table", col)
}

func (bc *BindContext) unfoldStar(ctx context.Context, table string, isSysAccount bool) ([]tree.SelectExpr, []string, headingProvenanceMap, error) {
	var exprs []tree.SelectExpr
	var names []string
	var provenances headingProvenanceMap

	if table == "" {
		bc.doUnfoldStar(bc.bindingTree, make(map[string]bool), &exprs, &names, &provenances, isSysAccount)
	} else {
		binding, ok := bc.bindingByTable[table]
		if !ok {
			return nil, nil, nil, moerr.NewInvalidInputf(ctx, "missing FROM-clause entry for table '%s'", table)
		}
		exprs = make([]tree.SelectExpr, 0)
		names = make([]string, 0)
		bc.appendBindingStar(binding, table, nil, &exprs, &names, &provenances, isSysAccount)
	}
	return exprs, names, provenances, nil
}

func (bc *BindContext) appendBindingStar(binding *Binding, table string, visitedUsingCols map[string]bool, exprs *[]tree.SelectExpr, names *[]string, provenances *headingProvenanceMap, isSysAccount bool) {
	displayCols := binding.originCols
	if len(displayCols) != len(binding.cols) {
		displayCols = binding.cols
	}

	count := len(binding.cols)
	order := binding.starColumnOrder
	if order != nil {
		count = len(order)
	}
	for i := range count {
		if order != nil {
			i = int(order[i])
		}
		col := binding.cols[i]
		if binding.colIsHidden[i] || catalog.ContainExternalHidenCol(col) {
			continue
		}
		if !isSysAccount && binding.isClusterTable && util.IsClusterTableAttribute(col) {
			continue
		}
		if visitedUsingCols[col] {
			continue
		}
		expr := tree.NewUnresolvedName(tree.NewCStr(table, bc.lower), tree.NewCStr(col, 1))
		*exprs = append(*exprs, tree.SelectExpr{Expr: expr})
		*names = append(*names, displayCols[i])
		if provenance, ok := binding.headingProvenance[int32(i)]; ok {
			if *provenances == nil {
				*provenances = make(headingProvenanceMap)
			}
			(*provenances)[int32(len(*exprs)-1)] = cloneHeadingProvenance(provenance)
		}
	}
}

func (bc *BindContext) doUnfoldStar(root *BindingTreeNode, visitedUsingCols map[string]bool, exprs *[]tree.SelectExpr, names *[]string, provenances *headingProvenanceMap, isSysAccount bool) {
	if root == nil {
		return
	}
	if root.binding != nil {
		bc.appendBindingStar(root.binding, root.binding.table, visitedUsingCols, exprs, names, provenances, isSysAccount)
		return
	}

	var handledUsingCols []string

	for _, using := range root.using {
		if catalog.ContainExternalHidenCol(using.col) {
			continue
		}
		//the non-sys account skips the column account_id for the cluster table.
		//root.binding is nil at JOIN nodes, so look up the chosen-side
		//binding via using.table (set in addUsingCol from chosen.table).
		if !isSysAccount {
			if b := bc.bindingByTable[using.table]; b != nil && b.isClusterTable && util.IsClusterTableAttribute(using.col) {
				continue
			}
		}
		if !visitedUsingCols[using.col] {
			handledUsingCols = append(handledUsingCols, using.col)
			visitedUsingCols[using.col] = true

			var expr tree.Expr
			if len(using.coalesceArms) >= 2 {
				expr = makeCoalesceUsingExprFromList(using.coalesceArms, using.col, bc.lower)
			} else {
				expr = tree.NewUnresolvedName(tree.NewCStr(using.table, bc.lower), tree.NewCStr(using.col, 1))
			}
			*exprs = append(*exprs, tree.SelectExpr{Expr: expr})
			*names = append(*names, using.col)
			if provenance := bc.headingProvenanceForUsing(using); len(provenance.parts) > 0 {
				if *provenances == nil {
					*provenances = make(headingProvenanceMap)
				}
				(*provenances)[int32(len(*exprs)-1)] = provenance
			}
		}
	}

	if root.rightJoinUsingStar {
		bc.doUnfoldStar(root.right, visitedUsingCols, exprs, names, provenances, isSysAccount)
		bc.doUnfoldStar(root.left, visitedUsingCols, exprs, names, provenances, isSysAccount)
	} else {
		bc.doUnfoldStar(root.left, visitedUsingCols, exprs, names, provenances, isSysAccount)
		bc.doUnfoldStar(root.right, visitedUsingCols, exprs, names, provenances, isSysAccount)
	}

	for _, col := range handledUsingCols {
		delete(visitedUsingCols, col)
	}
}

// isSQLUdfArgument reports whether an unqualified name is an argument of a SQL
// routine whose body is being bound here or in an enclosing scope.
func (bc *BindContext) isSQLUdfArgument(name string) bool {
	for ctx := bc; ctx != nil; ctx = ctx.parent {
		if _, ok := ctx.sqlUdfArgs[name]; ok {
			return true
		}
	}
	return false
}

// An unqualified routine argument or local hides a column of the same name.
func (bc *BindContext) isRoutineVariable(name string) bool {
	return bc.isSQLUdfArgument(name) || (bc.binder != nil &&
		storedProcedureVariableScope(bc.binder.GetContext(), strings.ToLower(name)) >= 0)
}

// A direct outer GROUP BY key takes precedence over a HAVING output
// alias or an unrelated local input. Competing grouped names are ambiguous.
func (bc *BindContext) correlatedHavingGroupKey(name *tree.UnresolvedName) (tree.Expr, error) {
	col := name.ColName()
	key, grouped := bc.correlatedGroupByName[col]
	if !grouped || len(bc.outerUsingCols[col]) >= 2 || bc.isRoutineVariable(col) {
		return nil, nil
	}
	if key == nil {
		return nil, ambiguousHavingColumn(bc.binder.GetContext(), col)
	}
	if source, local := bc.bindingOfColumn(col); local {
		if _, alsoGrouped := lookupGroupByAst(bc, name, semanticAstKey(name)); source == nil || alsoGrouped {
			return nil, ambiguousHavingColumn(bc.binder.GetContext(), col)
		}
	}
	return cloneTreeExpr(key), nil
}

func (bc *BindContext) qualifyColumnNames(astExpr tree.Expr, expandAlias ExpandAliasMode) (tree.Expr, error) {
	var err error

	switch exprImpl := astExpr.(type) {
	case *tree.ParenExpr:
		astExpr, err = bc.qualifyColumnNames(exprImpl.Expr, expandAlias)

	case *tree.OrExpr:
		exprImpl.Left, err = bc.qualifyColumnNames(exprImpl.Left, expandAlias)
		if err != nil {
			return nil, err
		}

		exprImpl.Right, err = bc.qualifyColumnNames(exprImpl.Right, expandAlias)

	case *tree.NotExpr:
		exprImpl.Expr, err = bc.qualifyColumnNames(exprImpl.Expr, expandAlias)

	case *tree.AndExpr:
		exprImpl.Left, err = bc.qualifyColumnNames(exprImpl.Left, expandAlias)
		if err != nil {
			return nil, err
		}

		exprImpl.Right, err = bc.qualifyColumnNames(exprImpl.Right, expandAlias)

	case *tree.UnaryExpr:
		exprImpl.Expr, err = bc.qualifyColumnNames(exprImpl.Expr, expandAlias)

	case *tree.BinaryExpr:
		exprImpl.Left, err = bc.qualifyColumnNames(exprImpl.Left, expandAlias)
		if err != nil {
			return nil, err
		}

		exprImpl.Right, err = bc.qualifyColumnNames(exprImpl.Right, expandAlias)

	case *tree.ComparisonExpr:
		exprImpl.Left, err = bc.qualifyColumnNames(exprImpl.Left, expandAlias)
		if err != nil {
			return nil, err
		}

		exprImpl.Right, err = bc.qualifyColumnNames(exprImpl.Right, expandAlias)

	case *tree.FuncExpr:
		if having, ok := bc.binder.(*HavingBinder); ok &&
			expandAlias == AliasAfterColumn && having.resolvesAggregateAliases() {
			name, _ := exprImpl.Func.FunctionReference.(*tree.UnresolvedName)
			if exprImpl.WindowSpec != nil || name != nil && having.builder.isAggregateName(name.ColName()) {
				// Aggregate/window inputs use source names, including when a
				// projected alias collides. Qualify before aggregate AST reuse.
				expandAlias = NoAlias
			}
		}
		for i := range exprImpl.Exprs {
			exprImpl.Exprs[i], err = bc.qualifyColumnNames(exprImpl.Exprs[i], expandAlias)
			if err != nil {
				return nil, err
			}
		}
		if exprImpl.WindowSpec != nil {
			for i := range exprImpl.WindowSpec.PartitionBy {
				exprImpl.WindowSpec.PartitionBy[i], err = bc.qualifyColumnNames(exprImpl.WindowSpec.PartitionBy[i], expandAlias)
				if err != nil {
					return nil, err
				}
			}
			for i := range exprImpl.WindowSpec.OrderBy {
				exprImpl.WindowSpec.OrderBy[i].Expr, err = bc.qualifyColumnNames(exprImpl.WindowSpec.OrderBy[i].Expr, expandAlias)
				if err != nil {
					return nil, err
				}
			}
		}

	case *tree.ValueOf:
		var call tree.Expr
		if call, err = bc.qualifyColumnNames(exprImpl.Call, expandAlias); err != nil {
			return nil, err
		}
		if fn, ok := call.(*tree.FuncExpr); ok {
			exprImpl.Call = fn
		}

	case *tree.RangeCond:
		exprImpl.Left, err = bc.qualifyColumnNames(exprImpl.Left, expandAlias)
		if err != nil {
			return nil, err
		}

		exprImpl.From, err = bc.qualifyColumnNames(exprImpl.From, expandAlias)
		if err != nil {
			return nil, err
		}

		exprImpl.To, err = bc.qualifyColumnNames(exprImpl.To, expandAlias)

	case *tree.UnresolvedName:
		if havingBinder, ok := bc.binder.(*HavingBinder); ok && havingBinder.rollupHaving &&
			!exprImpl.Star && exprImpl.NumParts > 0 {
			exprImpl.CStrParts[0] = tree.NewCStr(exprImpl.ColName(), 1)
		}
		if !exprImpl.Star && exprImpl.NumParts == 1 {
			col := exprImpl.ColName()
			if having, ok := bc.binder.(*HavingBinder); ok &&
				expandAlias == AliasAfterColumn && having.resolvesAggregateAliases() {
				if key, err := bc.correlatedHavingGroupKey(exprImpl); err != nil || key != nil {
					return key, err
				}
				if _, candidate := bc.aliasMap[col]; candidate {
					// HavingBinder checks GROUP BY identity before the output name.
					// Qualifying here would irreversibly choose the source column.
					return astExpr, nil
				}
			}
			if expandAlias == AliasBeforeColumn {
				if selectItem, ok := bc.aliasMap[col]; ok {
					if selectItem.astExpr != nil {
						if bc.trackAliasExpansion() {
							return bc.wrapAliasExpansion(selectItem.astExpr, selectItem.idx), nil
						}
						return selectItem.astExpr, nil
					}
					// aliasMap entry exists but astExpr is nil (e.g., UNION context)
					// Return the original expression unchanged - let the binder handle it
					return astExpr, nil
				}
			}
			if expandAlias == NoAlias {
				if havingBinder, ok := bc.binder.(*HavingBinder); ok &&
					havingBinder.builder.mysqlFullGroupByCompat &&
					!bc.aggregateQueryForFullGroupBy() {
					// Keep the original unqualified name for HavingBinder. It
					// resolves output aliases and implicit output names before
					// falling back to the source-column visibility checks.
					return astExpr, nil
				}
			}
			if bc.isRoutineVariable(col) {
				return astExpr, nil
			}
			if binding, ok := bc.bindingByCol[col]; ok {
				if binding != nil {
					if list := bc.outerUsingCols[col]; len(list) >= 2 {
						return makeCoalesceUsingExprFromList(list, col, bc.lower), nil
					}
					exprImpl.NumParts = 2
					exprImpl.CStrParts[1] = tree.NewCStr(binding.table, bc.lower)
					return astExpr, nil
				} else {
					return nil, moerr.NewInvalidInputf(bc.binder.GetContext(), "ambiguous column reference to '%s'", exprImpl.ColNameOrigin())
				}
			}

			if expandAlias == AliasAfterColumn {
				if _, ok := bc.binder.(*HavingBinder); ok {
					projected, found, ambiguous := bc.havingOutputExpr(col)
					if ambiguous {
						return nil, ambiguousHavingColumn(bc.binder.GetContext(), col)
					}
					if found {
						if bc.trackAliasExpansion() {
							return bc.wrapAliasExpansion(projected, bc.projectedExprPosition(projected)), nil
						}
						return projected, nil
					}
				}
				if selectItem, ok := bc.aliasMap[col]; ok {
					if selectItem.astExpr != nil {
						if bc.trackAliasExpansion() {
							return bc.wrapAliasExpansion(selectItem.astExpr, selectItem.idx), nil
						}
						return selectItem.astExpr, nil
					}
					// aliasMap entry exists but astExpr is nil (e.g., UNION context)
					// Return the original expression unchanged - let the binder handle it
					return astExpr, nil
				}
			}
		}

	case *tree.CastExpr:
		exprImpl.Expr, err = bc.qualifyColumnNames(exprImpl.Expr, expandAlias)
	case *tree.CollateExpr:
		exprImpl.Expr, err = bc.qualifyColumnNames(exprImpl.Expr, expandAlias)

	case *tree.IsNullExpr:
		exprImpl.Expr, err = bc.qualifyColumnNames(exprImpl.Expr, expandAlias)

	case *tree.IsNotNullExpr:
		exprImpl.Expr, err = bc.qualifyColumnNames(exprImpl.Expr, expandAlias)

	case *tree.Tuple:
		for i := range exprImpl.Exprs {
			exprImpl.Exprs[i], err = bc.qualifyColumnNames(exprImpl.Exprs[i], expandAlias)
			if err != nil {
				return nil, err
			}
		}

	case *tree.CaseExpr:
		exprImpl.Expr, err = bc.qualifyColumnNames(exprImpl.Expr, expandAlias)
		if err != nil {
			return nil, err
		}

		for _, when := range exprImpl.Whens {
			when.Cond, err = bc.qualifyColumnNames(when.Cond, expandAlias)
			if err != nil {
				return nil, err
			}

			when.Val, err = bc.qualifyColumnNames(when.Val, expandAlias)
			if err != nil {
				return nil, err
			}
		}

		exprImpl.Else, err = bc.qualifyColumnNames(exprImpl.Else, expandAlias)

	case *tree.XorExpr:
		exprImpl.Left, err = bc.qualifyColumnNames(exprImpl.Left, expandAlias)
		if err != nil {
			return nil, err
		}

		exprImpl.Right, err = bc.qualifyColumnNames(exprImpl.Right, expandAlias)
	}

	return astExpr, err
}

func (bc *BindContext) trackAliasExpansion() bool {
	if bc == nil || bc.binder == nil {
		return false
	}
	switch bc.binder.(type) {
	case *HavingBinder, *ProjectionBinder:
		return true
	default:
		return false
	}
}

func (bc *BindContext) wrapAliasExpansion(expr tree.Expr, projectPos int32) tree.Expr {
	wrapper := &tree.ParenExpr{Expr: expr}
	if bc.aliasExpandedExprs == nil {
		bc.aliasExpandedExprs = make(map[*tree.ParenExpr]int32)
	}
	bc.aliasExpandedExprs[wrapper] = projectPos
	return wrapper
}

func (bc *BindContext) isAliasExpansion(expr tree.Expr) (*tree.ParenExpr, int32, bool) {
	wrapper, ok := expr.(*tree.ParenExpr)
	if !ok || bc == nil {
		return nil, -1, false
	}
	projectPos, ok := bc.aliasExpandedExprs[wrapper]
	return wrapper, projectPos, ok
}

// DeepCopyExpr does not detach the query/program graph behind a scalar call.
// Rebind such aliases from their AST before a consumer can lower their output
// or decorrelate them; the published projection must retain its own graph.
func aliasProjectionNeedsRebind(expr *plan.Expr) bool {
	needsRebind := false
	_ = plan.VisitExprTree(expr, func(e *plan.Expr) error {
		needsRebind = needsRebind || e.GetSub() != nil || e.GetDependent() != nil
		return nil
	})
	return needsRebind
}

func (bc *BindContext) projectedExprPosition(expr tree.Expr) int32 {
	if bc == nil {
		return -1
	}
	for _, field := range bc.projectByAst {
		if field.ast == expr {
			return field.pos
		}
	}
	return -1
}

func (bc *BindContext) groupConcatAggregatePosition(expr tree.Expr) (int32, bool) {
	funcExpr, ok := expr.(*tree.FuncExpr)
	if !ok || bc == nil {
		return 0, false
	}
	pos, ok := bc.groupConcatByExpr[funcExpr]
	return pos, ok
}

// havingOutputExpr resolves an unqualified name against the query block's
// visible SELECT outputs. Explicit aliases and implicit output names share one
// candidate set: an explicit alias does not hide a separately projected column
// with the same output name. Only direct column projections (optionally
// wrapped in a no-op unary plus or parentheses) acquire an implicit name;
// anonymous expressions must not make their source columns HAVING-visible. The
// third return value reports duplicate output names with different expressions,
// which are ambiguous rather than silently last-wins.
func (bc *BindContext) havingOutputExpr(name string) (tree.Expr, bool, bool) {
	var selected tree.Expr
	found := false
	for _, field := range bc.projectByAst {
		outputName, ok := bc.havingImplicitOutputName(field)
		if !ok || !strings.EqualFold(outputName, name) {
			continue
		}
		if !found {
			selected = field.ast
			found = true
			continue
		}
		if !bc.sameHavingOutputExpr(selected, field.ast) {
			return nil, true, true
		}
	}
	return selected, found, false
}

// unwrapHavingNoopExpr removes the wrappers that do not change a projected
// output's direct-column identity. Keep this narrower than a general AST
// simplifier: only parentheses and unary plus are no-ops here. In particular,
// an expression such as a+1 must remain anonymous to HAVING.
func unwrapHavingNoopExpr(ast tree.Expr) tree.Expr {
	for {
		switch expr := ast.(type) {
		case *tree.ParenExpr:
			ast = expr.Expr
		case *tree.UnaryExpr:
			if expr.Op != tree.UNARY_PLUS {
				return ast
			}
			ast = expr.Expr
		default:
			return ast
		}
	}
}

func havingDirectColumnExpr(ast tree.Expr) (*tree.UnresolvedName, bool) {
	column, ok := unwrapHavingNoopExpr(ast).(*tree.UnresolvedName)
	if !ok || column.Star {
		return nil, false
	}
	return column, true
}

// naturalColumnName preserves the SQL name for lookup while the projection
// itself still binds to the rewritten column.
func (bc *BindContext) naturalColumnName(pos int32, column *tree.UnresolvedName) (string, bool) {
	if name, ok := bc.graphOutputColumns[pos]; ok {
		return name, name != ""
	}
	return column.ColName(), true
}

// havingImplicitOutputName returns the name exposed by a SELECT field when it
// has no explicit alias. MySQL treats unary plus as a no-op for this purpose,
// so SELECT +column and SELECT ++column retain column's implicit output name.
// Other expressions remain anonymous and must not make their source columns
// visible to HAVING.
func (bc *BindContext) havingImplicitOutputName(field SelectField) (string, bool) {
	if field.aliasName != "" {
		return field.aliasName, true
	}
	column, ok := havingDirectColumnExpr(field.ast)
	if !ok {
		return "", false
	}
	return bc.naturalColumnName(field.pos, column)
}

func (bc *BindContext) sameHavingOutputExpr(left, right tree.Expr) bool {
	leftColumn, leftIsColumn := havingDirectColumnExpr(left)
	rightColumn, rightIsColumn := havingDirectColumnExpr(right)
	if leftIsColumn && rightIsColumn {
		return sameHavingColumnReference(bc, leftColumn, rightColumn)
	}
	return semanticAstKey(unwrapHavingNoopExpr(left)) == semanticAstKey(unwrapHavingNoopExpr(right))
}

// havingProjectedColumnExpr resolves a qualified HAVING column only when the
// same source column is itself a SELECT output. An expression such as
// "a + 1 AS x" does not make the qualified source reference "t.a" visible.
func (bc *BindContext) havingProjectedColumnExpr(ref *tree.UnresolvedName) (tree.Expr, bool, bool) {
	if ref.NumParts == 1 {
		// An existing nil entry records an ambiguous unqualified source name.
		// Do not let the spelling fallback below select one projected table's
		// column and silently hide that ambiguity.
		if binding, ok := bc.bindingByCol[ref.ColName()]; ok && binding == nil {
			return nil, false, false
		}
	}

	var selected tree.Expr
	var selectedColumn *tree.UnresolvedName
	found := false
	for _, field := range bc.projectByAst {
		column, ok := havingDirectColumnExpr(field.ast)
		if !ok || !sameHavingColumnReference(bc, column, ref) {
			continue
		}
		if !found {
			selected = field.ast
			selectedColumn = column
			found = true
			continue
		}
		if !sameHavingColumnReference(bc, selectedColumn, column) {
			return nil, true, true
		}
	}
	return selected, found, false
}

// sameHavingColumnReference compares source-column identity rather than the
// spelling of optional qualifiers. A projected column may be qualified by the
// planner with its table name while HAVING repeats it with the database name
// (or vice versa); both references must resolve to the same binding and column.
func sameHavingColumnReference(ctx *BindContext, left, right *tree.UnresolvedName) bool {
	if ctx != nil {
		leftBinding, leftPos, leftOK := resolveColumnIdentity(ctx, left)
		rightBinding, rightPos, rightOK := resolveColumnIdentity(ctx, right)
		if leftOK && rightOK {
			return leftBinding.tag == rightBinding.tag && leftPos == rightPos
		}
		if leftOK || rightOK || leftPos == AmbiguousName || rightPos == AmbiguousName {
			return false
		}
	}

	// Keep a conservative spelling fallback for contexts where a source
	// binding is unavailable (for example a partially built UNION context).
	// An omitted qualifier is optional, but two explicit, different qualifiers
	// must not be treated as the same column.
	return strings.EqualFold(left.ColName(), right.ColName()) &&
		(left.TblName() == "" || right.TblName() == "" ||
			strings.EqualFold(left.TblName(), right.TblName())) &&
		(left.DbName() == "" || right.DbName() == "" ||
			strings.EqualFold(left.DbName(), right.DbName()))
}

// resolveTableBinding resolves only this scope. A different explicit database
// is a miss, while multiple implicit system table matches end parent lookup.
func (bc *BindContext) resolveTableBinding(db, table string) (binding *Binding, ambiguous bool) {
	binding = bc.bindingByTable[table]
	if binding != nil && (db == "" || binding.db != "" &&
		(db == binding.db || db == tree.NewCStr(binding.db, bc.lower).Compare() ||
			(slices.Contains(mysql.CaseInsensitiveDbs, binding.db) && strings.EqualFold(db, binding.db)))) {
		return binding, false
	}
	if db != "" && bc.remapOption != nil {
		if binding = bc.bindingByTable[db+"."+table]; binding != nil {
			return binding, false
		}
	}

	if bc.lower != 0 {
		return nil, false
	}
	db = strings.ToLower(db)
	if db != "" && !slices.Contains(mysql.CaseInsensitiveDbs, db) {
		return nil, false
	}
	// Catalog case folding applies to implicit table names, while explicit
	// aliases retain the spelling that was registered in the scope.
	table = strings.ToLower(table)
	var match *Binding
	for _, candidate := range bc.bindings {
		if !candidate.caseInsensitiveTable || table != strings.ToLower(candidate.table) ||
			db != "" && db != strings.ToLower(candidate.db) {
			continue
		}
		if match != nil {
			return nil, true
		}
		match = candidate
	}
	return match, false
}

func resolveColumnIdentity(ctx *BindContext, ref *tree.UnresolvedName) (*Binding, int32, bool) {
	if ctx == nil || ref == nil || ref.Star || ref.NumParts == 0 {
		return nil, 0, false
	}

	var binding *Binding
	if ref.TblName() == "" {
		binding = ctx.bindingByCol[ref.ColName()]
	} else {
		var ambiguous bool
		binding, ambiguous = ctx.builder.resolveTableBinding(ctx, ref.DbName(), ref.TblName())
		if ambiguous {
			return nil, AmbiguousName, false
		}
	}
	if binding == nil {
		return nil, 0, false
	}

	colPos := binding.FindColumn(ref.ColName())
	if colPos < 0 {
		return nil, 0, false
	}
	return binding, colPos, true
}

// makeCoalesceUsingExprFromList builds an AST coalesce(t1.col, t2.col, ...)
// from the ordered list of contributing leaf tables for a column merged
// through one or more FULL OUTER JOIN ... USING(col) clauses.
func makeCoalesceUsingExprFromList(tables []string, col string, lower int64) tree.Expr {
	exprs := make(tree.Exprs, 0, len(tables))
	for _, t := range tables {
		exprs = append(exprs, tree.NewUnresolvedName(tree.NewCStr(t, lower), tree.NewCStr(col, 1)))
	}
	return &tree.FuncExpr{
		Func:  tree.FuncName2ResolvableFunctionReference(tree.NewUnresolvedColName("coalesce")),
		Exprs: exprs,
	}
}
