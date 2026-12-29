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
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// graphExprPlan decides where each expression of one GRAPH_TABLE is evaluated.
//
// Expressions without aggregates, windows or subqueries are rewritten into
// every UNION ALL branch over that branch's scans. An aggregate, a window and
// MATCHNUM must see the matches of every branch, and a subquery should be
// planned once rather than once per branch. So when COLUMNS has one of them,
// or a predicate has a subquery, the plan is deferred: the branches project
// the per-match values those expressions read (slots), and an outer query over
// the UNION ALL evaluates COLUMNS and those predicates once.
type graphExprPlan struct {
	scopedVars map[string]bool
	sawScoped  bool
	clauses    []*tree.SelectClause
	filtered   *tree.SelectClause
	names      []string // output column names, in COLUMNS order
	deferred   bool
	// deferPredicate marks, by pattern position, the element predicates the
	// outer query evaluates; its last entry stands for the graph predicate.
	deferPredicate []bool

	alias       string // the derived table the outer query reads
	matchNumber string // generated column if COLUMNS reads MATCHNUM()
	placeholder string // generated column if no property is read
	slots       []graphSlot
	slotIndex   map[graphSlotKey]int
	slotNames   map[string]bool
	columns     tree.SelectExprs // COLUMNS over slots
	filter      tree.Expr        // deferred predicates over slots
}

// graphSlotKind is what a slot holds for a variable and a property.
type graphSlotKind int

const (
	graphSlotValue   graphSlotKind = iota // the property value
	graphSlotExists                       // PROPERTY_EXISTS
	graphSlotLength                       // PATH_LENGTH; the variable is a path
	graphStartColumn                      // physical input of a bound start condition
	graphRawProperty                      // property before its conversion for display
)

type graphSlotKey struct {
	kind               graphSlotKind
	variable, property string
}

// graphSlot is one per-match value a branch projects for the outer query.
type graphSlot struct {
	key  graphSlotKey
	name string
}

func (p *graphPatternPlanner) graphElements() []tree.GraphElement {
	elements := make([]tree.GraphElement, 0, len(p.positions))
	for i := range p.pattern.Paths {
		path := &p.pattern.Paths[i]
		elements = append(elements, path.Source)
		for _, hop := range path.Hops {
			elements = append(elements, hop.Edge, hop.Destination)
		}
	}
	return elements
}

// planExprs validates every expression of the pattern before enumeration and
// decides where each one is evaluated.
func (p *graphPatternPlanner) planExprs(ctx context.Context) error {
	g := p.pattern
	names, err := graphOutputNames(ctx, g.Columns, p.domains)
	if err != nil {
		return err
	}
	plan := &graphExprPlan{names: names}
	p.exprs = plan
	elements := p.graphElements()
	if err := p.placeStartFilters(ctx); err != nil {
		return err
	}
	predicates := make([]tree.Expr, len(elements)+1)
	for i, el := range elements {
		if el.Where != nil && !p.startFilters[i].moved {
			predicates[i] = el.Where.Expr
		}
	}
	predicates[len(elements)] = p.where

	// The probe leaves references unresolved: it rejects unsupported
	// constructs by name and records names that generated tables and columns
	// must avoid when binding subqueries.
	probe := graphExprRewriter{ctx: ctx, variables: p.domains, values: graphProbeValues{ctx: ctx, paths: p.paths}, reserved: make(map[string]bool), aliases: make(map[string]bool)}
	plan.deferPredicate = make([]bool, len(predicates))
	for i, e := range predicates {
		if e == nil {
			continue
		}
		probe.sawSubquery = false
		if _, err := probe.rewriteGraphExpr(e); err != nil {
			return err
		}
		if i < len(p.positions) && p.positions[i].repeated {
			if err := p.checkRepeatedPredicate(ctx, i, elements[i], probe.sawSubquery); err != nil {
				return err
			}
		}
		plan.deferPredicate[i] = probe.sawSubquery
		plan.deferred = plan.deferred || probe.sawSubquery
	}
	probe.sawAggregate, probe.sawSubquery, probe.inColumns = false, false, true
	for _, col := range g.Columns {
		if _, err := probe.rewriteGraphExpr(col.Expr); err != nil {
			return err
		}
	}
	plan.deferred = plan.deferred || probe.sawAggregate || probe.sawWindow || probe.sawSubquery || probe.sawMatchNumber
	if !plan.deferred {
		return nil
	}

	// A table a subquery declares under the derived table's name would hide it.
	plan.alias = "graph_table"
	for i := 1; probe.aliases[plan.alias]; i++ {
		plan.alias = "graph_table_" + strconv.Itoa(i)
	}
	plan.slotIndex = make(map[graphSlotKey]int)
	plan.slotNames = probe.reserved
	if probe.sawMatchNumber {
		plan.matchNumber = plan.uniqueName("matchnum()")
	}
	for i, e := range predicates {
		if !plan.deferPredicate[i] {
			continue
		}
		local, restricted := "", i < len(elements)
		if restricted && elements[i].Variable != nil {
			local = elements[i].Variable.Compare()
		}
		r := graphExprRewriter{ctx: ctx, variables: p.domains, values: plan.slotValues(ctx, p, restricted, local)}
		var subs []*tree.Subquery
		if restricted {
			r.top = &subs
			plan.sawScoped = false
		}
		expr, err := r.rewriteGraphExpr(e)
		if err != nil {
			return err
		}
		if restricted && plan.sawScoped {
			p.restrictGraphSubqueries(subs, local)
		}
		plan.filter = graphAnd(plan.filter, expr)
	}
	return p.planGraphOutputs(ctx)
}

func (p *graphPatternPlanner) planGraphOutputs(ctx context.Context) error {
	plan := p.exprs
	r := graphExprRewriter{ctx: ctx, variables: p.domains, values: plan.slotValues(ctx, p, false, ""), inColumns: true}
	for i, col := range p.pattern.Columns {
		expr, err := r.rewriteGraphExpr(col.Expr)
		if err != nil {
			return err
		}
		plan.columns = append(plan.columns, tree.SelectExpr{Expr: expr, As: graphOutputAlias(col, plan.names[i])})
	}
	if len(plan.slots) == 0 {
		plan.placeholder = plan.uniqueName("graph_match")
	}
	return nil
}

// checkRepeatedPredicate validates the predicate of a quantified edge, which
// holds for every repetition. The branches evaluate it, and none does when only
// zero repetitions match, so it is also bound here, as the WHERE clause of a
// query over one of the edge tables. Nothing of that enters the plan. A
// subquery would be evaluated over the union of branches, where the repetitions
// have no names.
func (p *graphPatternPlanner) checkRepeatedPredicate(ctx context.Context, position int, el tree.GraphElement, subquery bool) error {
	if subquery {
		return moerr.NewNotSupported(ctx, "GRAPH_TABLE subquery in the predicate of a quantified edge pattern")
	}
	scope := newGraphScope(p.domains)
	where := NewBindContext(p.builder, p.ctx)
	where.binder = NewWhereBinder(p.builder, where)
	if el.Variable != nil {
		name := el.Variable.Compare()
		table := &GraphElementTable{}
		if edges := p.positions[position].edges; len(edges) > 0 {
			table = &edges[0].GraphElementTable
		}
		scope.vars[name] = graphVariable{domain: p.domains[name], alias: name, table: table}

		columns := slices.Sorted(maps.Keys(table.columns))
		types := make([]*Type, len(columns))
		for i, column := range columns {
			typ := table.columns[column].typ
			types[i] = &typ
		}
		binding := NewBinding(p.builder.genNewBindTag(), -1, p.database, name, 0, columns,
			make([]bool, len(columns)), types, false, make([]string, len(columns)))
		where.bindings = append(where.bindings, binding)
		where.bindingByTag[binding.tag] = binding
		where.bindingByTable[name] = binding
	}
	expr, err := scope.rewrite(ctx, el.Where.Expr)
	if err != nil {
		return err
	}
	_, err = splitAndBindCondition(expr, NoAlias, where)
	return err
}

// graphOutputNames names the COLUMNS items. An item without AS gets the name
// the same item of a derived table gets: a property reference is named after
// its property, any other expression after its text as written. Output names
// must be distinct, as the columns of a MySQL derived table must.
func graphOutputNames(ctx context.Context, columns tree.SelectExprs, domains map[string]*graphVariableDomain) ([]string, error) {
	names := make([]string, len(columns))
	seen := make(map[string]bool, len(columns))
	for i, col := range columns {
		switch {
		case col.As != nil && !col.As.Empty():
			names[i] = col.As.Origin()
		default:
			if ref, ok := col.Expr.(*tree.UnresolvedName); ok {
				if err := graphRefShapeError(ctx, ref, domains); err != nil {
					return nil, err
				}
			}
			// Name the item before its references are rewritten for a branch.
			names[i], _ = implicitSelectHeading(col.Expr)
		}
		key := strings.ToLower(names[i])
		if seen[key] {
			return nil, moerr.NewErrDupFieldName(ctx, names[i])
		}
		seen[key] = true
	}
	return names, nil
}

func graphOutputAlias(col tree.SelectExpr, name string) *tree.CStr {
	if col.As != nil && !col.As.Empty() {
		return col.As
	}
	return tree.NewCStr(name, 1)
}

// graphSlotValues resolves the graph values of a deferred expression to
// slots. A restricted resolver serves an element predicate, which may only
// read its own variable, local.
type graphSlotValues struct {
	ctx        context.Context
	plan       *graphExprPlan
	planner    *graphPatternPlanner
	restricted bool
	local      string
}

func (plan *graphExprPlan) slotValues(ctx context.Context, p *graphPatternPlanner, restricted bool, local string) graphSlotValues {
	return graphSlotValues{ctx: ctx, plan: plan, planner: p, restricted: restricted, local: local}
}

func (v graphSlotValues) domain(variable string) (*graphVariableDomain, error) {
	domain, declared := v.planner.domains[variable]
	if declared && domain.repeated {
		return nil, graphRepeatedVariableError(v.ctx, variable)
	}
	if declared && v.restricted && variable != v.local {
		return nil, moerr.NewNotSupportedf(v.ctx, "GRAPH_TABLE element predicate referencing another element's variable %s", variable)
	}
	if !declared {
		return nil, moerr.NewInvalidInputf(v.ctx, "unknown graph variable %s", variable)
	}
	return domain, nil
}

func (v graphSlotValues) scoped(n *tree.UnresolvedName, local bool) {
	variable := graphVariableName(n)
	if v.plan.scopedVars == nil {
		v.plan.scopedVars = make(map[string]bool)
	}
	v.plan.scopedVars[variable] = true
	v.plan.sawScoped = true
	if local {
		return
	}
	property := strings.ToLower(n.ColName())
	if _, known, err := v.planner.scopedProperty(variable, property); known && err == nil {
		v.plan.slot(graphSlotKey{kind: graphSlotValue, variable: variable, property: property})
	}
}

func (v graphSlotValues) property(name *tree.UnresolvedName) (tree.Expr, error) {
	if err := graphRefShapeError(v.ctx, name, v.planner.domains); err != nil {
		return nil, err
	}
	key := graphSlotKey{kind: graphSlotValue, variable: graphVariableName(name), property: strings.ToLower(name.ColName())}
	domain, err := v.domain(key.variable)
	if err != nil {
		return nil, err
	}
	_, known, err := domain.propertyType(v.ctx, key.property)
	if err != nil {
		return nil, err
	}
	if !known {
		return nil, moerr.NewInvalidInputf(v.ctx, "unknown graph property %s", tree.String(name, dialect.MYSQL))
	}
	return v.plan.slot(key), nil
}

func (v graphSlotValues) propertyExists(variable, property string) (tree.Expr, error) {
	if _, err := v.domain(variable); err != nil {
		return nil, err
	}
	return v.plan.slot(graphSlotKey{kind: graphSlotExists, variable: variable, property: property}), nil
}

func (v graphSlotValues) pathLength(path string) (tree.Expr, error) {
	if v.restricted {
		return nil, graphElementPathError(v.ctx, path)
	}
	return v.plan.slot(graphSlotKey{kind: graphSlotLength, variable: path}), nil
}

func (v graphSlotValues) matchNumber() (tree.Expr, error) {
	return graphColumn(v.plan.alias, v.plan.matchNumber), nil
}

func (plan *graphExprPlan) slot(key graphSlotKey) tree.Expr {
	i, ok := plan.slotIndex[key]
	if !ok {
		i = len(plan.slots)
		plan.slotIndex[key] = i
		plan.slots = append(plan.slots, graphSlot{key: key, name: plan.slotName(key)})
	}
	return graphColumn(plan.alias, plan.slots[i].name)
}

// Name the slot after its expression when that name is available.
func (plan *graphExprPlan) slotName(key graphSlotKey) string {
	base := key.variable + "." + key.property
	switch key.kind {
	case graphSlotExists:
		base = "property_exists(" + key.variable + ", " + key.property + ")"
	case graphSlotLength:
		base = "path_length(" + key.variable + ")"
	}
	return plan.uniqueName(base)
}

func (plan *graphExprPlan) uniqueName(base string) string {
	name := base
	for i := 1; plan.slotNames[name]; i++ {
		name = base + "_" + strconv.Itoa(i)
	}
	plan.slotNames[name] = true
	return name
}

// branchColumns builds the projection of one branch: the COLUMNS items, or
// the slots when the plan is deferred.
func (plan *graphExprPlan) branchColumns(ctx context.Context, scope graphScope, columns tree.SelectExprs) (tree.SelectExprs, error) {
	if !plan.deferred {
		out := make(tree.SelectExprs, 0, len(columns))
		for i, col := range columns {
			expr, err := scope.rewrite(ctx, col.Expr)
			if err != nil {
				return nil, err
			}
			out = append(out, tree.SelectExpr{Expr: expr, As: graphOutputAlias(col, plan.names[i])})
		}
		return out, nil
	}
	out := make(tree.SelectExprs, 0, len(plan.slots)+1)
	for _, slot := range plan.slots {
		var expr tree.Expr
		var err error
		switch slot.key.kind {
		case graphSlotExists:
			expr, err = scope.propertyExists(ctx, slot.key.variable, slot.key.property)
		case graphSlotLength:
			expr = scope.lengths[slot.key.variable]
		default:
			ref := tree.NewUnresolvedName(tree.NewCStr(slot.key.variable, 1), tree.NewCStr(slot.key.property, 1))
			expr, err = scope.property(ctx, ref)
		}
		if err != nil {
			return nil, err
		}
		out = append(out, tree.SelectExpr{Expr: expr, As: tree.NewCStr(slot.name, 1)})
	}
	if len(out) == 0 {
		// The outer query reads no property, e.g. COLUMNS (count(*) AS n).
		out = append(out, tree.SelectExpr{Expr: tree.NewNumVal(int64(1), "1", false, tree.P_int64), As: tree.NewCStr(plan.placeholder, 1)})
	}
	return out, nil
}

// outer wraps the UNION ALL of the branches in the query that evaluates the
// deferred expressions. MATCHNUM numbers the matches that pass every
// predicate in a query between the two, so that COLUMNS reads one number per
// match even under aggregation.
func (plan *graphExprPlan) outer(union tree.SelectStatement) *tree.SelectClause {
	from := func(stmt tree.SelectStatement) *tree.From {
		derived := tree.NewAliasedTableExpr(&tree.ParenTableExpr{Expr: &tree.Select{Select: stmt}}, plan.alias, nil)
		return &tree.From{Tables: tree.TableExprs{derived}}
	}
	filtered := &tree.SelectClause{From: from(union)}
	plan.filtered = filtered
	if len(plan.scopedVars) > 0 {
		plan.clauses = append(plan.clauses, filtered)
	}
	if plan.filter != nil {
		filtered.Where = &tree.Where{Type: tree.AstWhere, Expr: plan.filter}
	}
	if plan.matchNumber == "" {
		filtered.Exprs = plan.columns
		return filtered
	}
	for _, slot := range plan.slots {
		filtered.Exprs = append(filtered.Exprs, tree.SelectExpr{Expr: graphColumn(plan.alias, slot.name), As: tree.NewCStr(slot.name, 1)})
	}
	filtered.Exprs = append(filtered.Exprs, tree.SelectExpr{Expr: graphRowNumber(), As: tree.NewCStr(plan.matchNumber, 1)})
	outer := &tree.SelectClause{From: from(filtered), Exprs: plan.columns}
	if len(plan.scopedVars) > 0 {
		plan.clauses = append(plan.clauses, outer)
	}
	return outer
}

// graphRowNumber is ROW_NUMBER() OVER (), as the parser builds it.
func graphRowNumber() tree.Expr {
	name := tree.NewUnresolvedColName("row_number")
	return &tree.FuncExpr{
		Func:     tree.FuncName2ResolvableFunctionReference(name),
		FuncName: tree.NewCStr("row_number", 1),
		WindowSpec: &tree.WindowSpec{Frame: &tree.FrameClause{
			Type:  tree.Range,
			Start: &tree.FrameBound{Type: tree.Preceding, UnBounded: true},
			End:   &tree.FrameBound{Type: tree.Following, UnBounded: true},
		}},
	}
}
