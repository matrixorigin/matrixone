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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

var errGraphPlanAgain = moerr.NewInternalErrorNoCtx("GRAPH_TABLE is planned again")

type graphConservativeKey struct{}

// A graph reference escaped a SQL scope. Retry the whole statement once,
// with a fresh builder, CTE registry, parameter list and graph budget. The
// bind-only entry points must consume the same signal as BuildPlan.
func planWithGraphRetry[T any](ctx CompilerContext, build func() (T, error)) (T, error) {
	result, err := build()
	if err != errGraphPlanAgain {
		return result, err
	}
	saved := ctx.GetContext()
	ctx.SetContext(context.WithValue(saved, graphConservativeKey{}, true))
	defer ctx.SetContext(saved)
	result, err = build()
	if err == errGraphPlanAgain {
		err = moerr.NewInternalError(saved, "GRAPH_TABLE scope could not be planned")
	}
	return result, err
}

// graphBindingScope supplies qualified names in the query evaluating the
// graph expression. Entries share the source's tag and column positions.
// They are never FROM items, star inputs or unqualified column candidates.
type graphBindingScope struct {
	planner   *graphPatternPlanner
	source    string
	vars      []graphScopeVar
	search    *graphSearch // an unused search need not be bound
	installed bool
}

type graphScopeVar struct {
	name    string
	domain  *graphVariableDomain
	columns map[string]string // exposed property to source column
}

type graphScopeEntry struct {
	binding  *Binding
	scope    *graphBindingScope
	variable *graphScopeVar
}

type graphRestriction struct {
	planner *graphPatternPlanner
	local   string
}

func (p *graphPatternPlanner) scopedProperty(variable, property string) (bool, error) {
	domain := p.domains[variable]
	ctx := p.builder.GetContext()
	if domain.repeated {
		return true, graphRepeatedVariableError(ctx, variable)
	}
	_, known, err := domain.propertyType(ctx, property)
	return known, err
}

func (s *graphBindingScope) install(ctx *BindContext) error {
	src := ctx.bindingByTable[s.source]
	if src == nil {
		return moerr.NewInternalErrorf(ctx.builder.GetContext(), "missing GRAPH_TABLE source %s", s.source)
	}
	ctx.graphVariables = make(map[string]*graphScopeEntry, len(s.vars))
	for i := range s.vars {
		v := &s.vars[i]
		b := *src
		b.table, b.db = v.name, ""
		b.cols = make([]string, len(src.cols))
		b.originCols = b.cols
		b.colIdByName = make(map[string]int32, len(v.columns))
		for property, column := range v.columns {
			pos, ok := src.colIdByName[strings.ToLower(column)]
			if !ok {
				return moerr.NewInternalErrorf(ctx.builder.GetContext(), "missing GRAPH_TABLE column %s", column)
			}
			b.colIdByName[property] = pos
			b.cols[pos] = property
		}
		entry := &graphScopeEntry{binding: &b, scope: s, variable: v}
		if ctx.lower == 0 {
			for _, name := range v.domain.spellings {
				ctx.graphVariables[name] = entry
			}
		} else {
			ctx.graphVariables[v.name] = entry
		}
	}
	s.installed = true
	return nil
}

func (bc *BindContext) graphVariable(table string) *graphScopeEntry {
	e := bc.graphVariables[table]
	if e == nil || bc.builder.graphPlanner != e.scope.planner {
		return nil
	}
	return e
}

// A table with no such property allows the normal outward SQL lookup.
// A known property without a column means the first plan's hint was wrong.
// Never let that miss reach an enclosing table of the same name.
func (bc *BindContext) bindGraphVariable(binding *Binding, name *tree.UnresolvedName) (bool, error) {
	e := bc.graphVariable(name.TblName())
	if e == nil || e.binding != binding {
		return false, nil
	}
	p := e.scope.planner
	builder := p.builder
	ctx := builder.GetContext()
	variable, property := e.variable.name, strings.ToLower(name.ColName())
	known, err := p.scopedProperty(variable, property)
	if !known && err == nil {
		return true, nil
	}
	if builder.tableFuncArgs > 0 {
		return true, moerr.NewNotSupportedf(ctx, "GRAPH_TABLE value %s in the arguments of a table function", tree.String(name, dialect.MYSQL))
	}
	if e.variable.domain.repeated {
		return true, err
	}
	if r := builder.graphRestricted; r != nil && r.planner == p && variable != r.local {
		return true, moerr.NewNotSupportedf(ctx, "GRAPH_TABLE element predicate referencing another element's variable %s", variable)
	}
	if err != nil {
		return true, err
	}
	if binding.FindColumn(property) == NotFound {
		if p.conservative {
			return true, moerr.NewInternalErrorf(ctx, "GRAPH_TABLE property %s.%s has no value in this scope", variable, property)
		}
		p.again = true
		return true, errGraphPlanAgain
	}
	return true, nil
}

func (p *graphPatternPlanner) registerGraphScope(clause *tree.SelectClause, source string, vars map[string]bool, search *graphSearch, start string) {
	if len(vars) == 0 {
		return
	}
	scope := &graphBindingScope{planner: p, source: source, search: search}
	for _, name := range slices.Sorted(maps.Keys(vars)) {
		v := graphScopeVar{name: name, domain: p.domains[name]}
		if search == nil {
			v.columns = make(map[string]string)
			for _, slot := range p.exprs.slots {
				if slot.key.kind == graphSlotValue && slot.key.variable == name {
					v.columns[slot.key.property] = slot.name
				}
			}
		} else if name == start && v.domain.matches(search.start) {
			v.columns = search.start.properties
		}
		scope.vars = append(scope.vars, v)
	}
	if p.scopes == nil {
		p.scopes = make(map[*tree.SelectClause]*graphBindingScope)
	}
	p.scopes[clause] = scope
}

func (p *graphPatternPlanner) restrictGraphSubqueries(subs []*tree.Subquery, local string) {
	if p.restrictions == nil {
		p.restrictions = make(map[*tree.Subquery]*graphRestriction)
	}
	r := &graphRestriction{planner: p, local: local}
	for _, sub := range subs {
		p.restrictions[sub] = r
	}
}
