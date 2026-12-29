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
	"maps"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// graphBindingScope supplies qualified names in the query evaluating the
// graph expression. Entries share the source's tag and column positions.
// They are never FROM items, star inputs or unqualified column candidates.
type graphBindingScope struct {
	planner   *graphPatternPlanner
	source    string
	vars      []graphScopeVar
	search    *graphSearch // an unused search need not be bound
	installed bool
	start     string
	anchor    *graphAnchor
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

func (p *graphPatternPlanner) scopedProperty(variable, property string) (Type, bool, error) {
	domain := p.domains[variable]
	ctx := p.builder.GetContext()
	if domain.repeated {
		return Type{}, true, graphRepeatedVariableError(ctx, variable)
	}
	return domain.propertyType(ctx, property)
}

func (s *graphBindingScope) install(ctx *BindContext) error {
	src := ctx.bindingByTable[s.source]
	if src == nil {
		return moerr.NewInternalErrorf(ctx.builder.GetContext(), "missing GRAPH_TABLE source %s", s.source)
	}
	if s.search != nil {
		s.anchor = &graphAnchor{start: s.start, source: src}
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
// A known property without a column means the initial slot list omitted it.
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
	declared, known, err := p.scopedProperty(variable, property)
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
	pos := binding.FindColumn(property)
	if anchor := e.scope.anchor; anchor != nil {
		if variable != anchor.start || pos == NotFound {
			anchor.capture(bc, e, property, declared)
		}
		return true, nil
	}
	// A public ENUM or SET projection can already contain its display
	// string. A correlated reference needs the declaration and raw value
	// so the SQL binder can choose between numeric and string use.
	if pos == NotFound || isEnumOrSetPlanType(&declared) && !isEnumOrSetPlanType(binding.types[pos]) {
		key := graphSlotKey{kind: graphSlotValue, variable: variable, property: property}
		if pos != NotFound {
			key.kind = graphRawProperty
		}
		pos, err := p.projectProperty(binding.nodeId, key)
		if err != nil {
			return true, err
		}
		typ := &builder.qry.Nodes[binding.nodeId].ProjectList[pos].Typ
		e.addProperty(property, pos, typ)
	}
	return true, nil
}

func (p *graphPatternPlanner) registerGraphScope(clause *tree.SelectClause, source string, vars map[string]bool, search *graphSearch, start string) {
	if len(vars) == 0 {
		return
	}
	scope := &graphBindingScope{planner: p, source: source, search: search, start: start}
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

func (e *graphScopeEntry) addProperty(property string, pos int32, typ *Type) {
	b := e.binding
	// Copy before extending. Different variable aliases can share a
	// relation tag, but have independent property maps and names.
	if int(pos) >= len(b.types) {
		b.types = append(b.types[:len(b.types):len(b.types)], make([]*Type, int(pos)+1-len(b.types))...)
		b.cols = append(b.cols, make([]string, int(pos)+1-len(b.cols))...)
		b.originCols = b.cols
	}
	b.types[pos] = typ
	b.cols[pos] = property
	b.colIdByName[property] = pos
}
