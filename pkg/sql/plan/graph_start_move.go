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
	"reflect"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// movable reports whether the subqueries of a condition on the start of a
// search can move into it, where a scan of the start table encloses them.
// Each must bind as a statement of its own: then every name in it resolves
// inside it, and none can reach a column of that scan. Binding alone sees no
// CTE of the enclosing query, so a subquery that reads a table named like one
// stays in place, where the name means the CTE. So does one with a GRAPH_TABLE,
// which binding alone would plan a second time, and again at each level.
func (p *graphPatternPlanner) movable(subqueries []*tree.Subquery) bool {
	ctes := make(map[string]bool)
	for ctx := p.ctx; ctx != nil; ctx = ctx.parent {
		for name := range ctx.cteByName {
			ctes[strings.ToLower(name)] = true
		}
	}
	for _, subquery := range subqueries {
		movable := true
		graphWalkTree(subquery, func(node any) bool {
			switch v := node.(type) {
			case *tree.GraphTable:
				movable = false
			case *tree.TableName:
				movable = movable && !ctes[strings.ToLower(string(v.ObjectName))]
			}
			return movable
		})
		if !movable {
			return false
		}
	}
	return p.bindAlone(subqueries)
}

// bindAlone reports whether each subquery binds as a statement of its own,
// without the enclosing query. A name of the start, of the enclosing query or
// of no table at all fails here.
func (p *graphPatternPlanner) bindAlone(subqueries []*tree.Subquery) bool {
	for _, subquery := range subqueries {
		stmt, ok := subquery.Select.(*tree.Select)
		if paren, isParen := subquery.Select.(*tree.ParenSelect); isParen {
			stmt, ok = paren.Select, true
		}
		if !ok {
			stmt = &tree.Select{Select: subquery.Select}
		}
		builder := NewQueryBuilder(plan.Query_SELECT, p.builder.compCtx, p.builder.isPrepareStatement, true)
		ctx := NewBindContext(builder, nil)
		ctx.snapshot = p.ctx.snapshot
		if _, err := builder.bindSelect(stmt, ctx, true); err != nil {
			return false
		}
	}
	return true
}

// graphWalkTree visits every pointer of a syntax tree, parents first, until
// visit returns false.
func graphWalkTree(root any, visit func(node any) bool) {
	seen := make(map[uintptr]bool)
	more := true
	var walk func(reflect.Value)
	walk = func(value reflect.Value) {
		if !more || !value.IsValid() {
			return
		}
		switch value.Kind() {
		case reflect.Interface:
			if !value.IsNil() {
				walk(value.Elem())
			}
		case reflect.Pointer:
			if value.IsNil() || seen[value.Pointer()] {
				return
			}
			seen[value.Pointer()] = true
			if value.CanInterface() && !visit(value.Interface()) {
				more = false
				return
			}
			walk(value.Elem())
		case reflect.Struct:
			for i := 0; i < value.NumField(); i++ {
				if value.Type().Field(i).IsExported() {
					walk(value.Field(i))
				}
			}
		case reflect.Slice, reflect.Array:
			for i := 0; i < value.Len(); i++ {
				walk(value.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(root))
}
