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
	"strings"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// graphSelectOutput records how a select item without an alias was named before
// its graph references became slots. columnName is the name ORDER BY and HAVING
// may use for a direct column; it is empty for any other expression. The value
// is immutable, so copies of the item share it.
type graphSelectOutput struct {
	heading    string
	provenance headingProvenance
	columnName string
}

func (o *graphSelectOutput) ImplicitHeading() string { return o.heading }

func newGraphSelectOutput(expr tree.Expr) *graphSelectOutput {
	output := &graphSelectOutput{}
	output.heading, output.provenance = implicitSelectHeading(expr)
	// HAVING also recognizes columns wrapped in unary plus. ORDER BY applies
	// its own, narrower direct-column rule when resolving names.
	if column, ok := havingDirectColumnExpr(expr); ok {
		output.columnName = column.ColName()
	}
	return output
}

// graphSelectOutputOf returns the original name of a rewritten item. An
// explicit alias replaces it.
func graphSelectOutputOf(item *tree.SelectExpr) (*graphSelectOutput, bool) {
	if item.As != nil && !item.As.Empty() {
		return nil, false
	}
	output, ok := item.ImplicitOutput.(*graphSelectOutput)
	return output, ok
}

// naturalSelectColumn returns the column name that a direct-column item
// without an alias exposes to ORDER BY.
func naturalSelectColumn(item *tree.SelectExpr) (string, bool) {
	column, ok := unwrapParenExpr(item.Expr).(*tree.UnresolvedName)
	if !ok || column.Star {
		return "", false
	}
	if output, rewritten := graphSelectOutputOf(item); rewritten {
		return output.columnName, output.columnName != ""
	}
	return column.ColName(), true
}

// subquery rewrites correlated graph references inside a SELECT statement.
func (r *graphExprRewriter) subquery(s tree.SelectStatement) error {
	switch v := s.(type) {
	case *tree.Select:
		if _, simple := v.Select.(*tree.SelectClause); !simple || v.With != nil {
			defer r.narrow(r.widen(v.Select))
		}
		if v.With != nil {
			// A CTE name hides a graph variable only where a FROM clause
			// names it, which the clause's own aliases record.
			for _, cte := range v.With.CTEs {
				inner, ok := cte.Stmt.(tree.SelectStatement)
				if !ok {
					return r.unsupported(cte.Stmt)
				}
				if err := r.subquery(inner); err != nil {
					return err
				}
			}
		}
		if clause, ok := v.Select.(*tree.SelectClause); ok {
			// ORDER BY sees the tables of the clause it orders.
			if err := r.clause(clause, v.OrderBy); err != nil {
				return err
			}
			return nil
		}
		if err := r.subquery(v.Select); err != nil {
			return err
		}
		// The ORDER BY of a set operation is still inside the subquery, and
		// names the columns the operation returns. Its branches have closed
		// their scopes by now, so it gets one of its own: a name without a
		// qualifier is left for the SQL binder to resolve, as in any other
		// clause of a subquery, instead of being read as a graph property.
		r.enter(map[string]bool{})
		defer r.leave()
		return r.orderBy(v.OrderBy)
	case *tree.ParenSelect:
		return r.subquery(v.Select)
	case *tree.UnionClause:
		if err := r.subquery(v.Left); err != nil {
			return err
		}
		return r.subquery(v.Right)
	case *tree.SelectClause:
		return r.clause(v, nil)
	default:
		return r.unsupported(s)
	}
}

func (r *graphExprRewriter) orderBy(order tree.OrderBy) error {
	for _, o := range order {
		if o == nil || o.Expr == nil {
			continue
		}
		rewritten, err := r.expr(o.Expr)
		if err != nil {
			return err
		}
		o.Expr = rewritten
	}
	return nil
}

func (r *graphExprRewriter) clause(c *tree.SelectClause, order tree.OrderBy) error {
	scope := map[string]bool{}
	r.enter(scope)
	defer r.leave()
	if c.From != nil {
		for _, t := range c.From.Tables {
			if err := r.collectAliases(t, scope); err != nil {
				return err
			}
		}
		// A GRAPH_TABLE without an alias goes by the name the FROM binder
		// gives it.
		for _, name := range graphTableImplicitNames(c.From.Tables) {
			r.hide(scope, name)
		}
		for _, t := range c.From.Tables {
			if err := r.tableExpr(t); err != nil {
				return err
			}
		}
	}
	_, replacingSlots := r.values.(graphSlotValues)
	for i := range c.Exprs {
		item := &c.Exprs[i]
		if isGraphStar(item.Expr) {
			continue
		}
		// A derived table or UNION exposes this heading to its consumers.
		// Save it before rewriting in place, so SELECT a.id still exports id
		// even when it becomes a reference to the slot named "a.id".
		var before *graphSelectOutput
		_, bareColumn := item.Expr.(*tree.UnresolvedName)
		if replacingSlots && (item.As == nil || item.As.Empty()) {
			before = newGraphSelectOutput(item.Expr)
		}
		rewritten, err := r.expr(item.Expr)
		if err != nil {
			return err
		}
		item.Expr = rewritten
		if before == nil {
			continue
		}
		after := newGraphSelectOutput(rewritten)
		if after.heading == before.heading && after.columnName == before.columnName {
			continue
		}
		if bareColumn {
			// SELECT a.id names its output id both inside and outside this
			// block, which is what SELECT a.id AS id means.
			item.As = tree.NewCStr(before.heading, 1)
			continue
		}
		// The heading of any other item is not a name its own block can use:
		// an alias would let HAVING resolve a.id + 1 as a column.
		item.ImplicitOutput = before
	}
	for _, w := range []*tree.Where{c.Where, c.Having} {
		if w == nil {
			continue
		}
		rewritten, err := r.expr(w.Expr)
		if err != nil {
			return err
		}
		w.Expr = rewritten
	}
	if c.GroupBy != nil {
		for _, exprs := range c.GroupBy.GroupByExprsList {
			if err := r.each(exprs); err != nil {
				return err
			}
		}
		if err := r.each(c.GroupBy.GroupingSet); err != nil {
			return err
		}
	}
	for _, w := range c.Windows {
		if err := r.windowSpec(w.Spec); err != nil {
			return err
		}
	}
	return r.orderBy(order)
}

// A statement can have an ORDER BY outside its parentheses, or a WITH
// visited before its FROM. Keep declared qualifiers for the SQL binder even
// there. Only shadowed, the narrower clause scope, influences the first plan.
func (r *graphExprRewriter) widen(s tree.SelectStatement) map[string]bool {
	var names map[string]bool
	add := func(name string) {
		name = strings.ToLower(name)
		if _, ok := r.variables[name]; !ok || names[name] {
			return
		}
		if names == nil {
			names = make(map[string]bool)
		}
		names[name] = true
		if r.wide == nil {
			r.wide = make(map[string]int)
		}
		r.wide[name]++
	}
	r.statementNames(s, add)
	return names
}

func (r *graphExprRewriter) narrow(names map[string]bool) {
	for name := range names {
		r.wide[name]--
	}
}

func (r *graphExprRewriter) statementNames(s tree.SelectStatement, add func(string)) {
	switch v := s.(type) {
	case *tree.Select:
		r.statementNames(v.Select, add)
	case *tree.ParenSelect:
		r.statementNames(v.Select.Select, add)
	case *tree.UnionClause:
		r.statementNames(v.Left, add)
		r.statementNames(v.Right, add)
	case *tree.SelectClause:
		if v.From != nil {
			for _, t := range v.From.Tables {
				// Report unsupported tables during the ordinary clause visit.
				_ = r.graphFromNames(t, add)
			}
			for _, name := range graphTableImplicitNames(v.From.Tables) {
				add(name)
			}
		}
	}
}

func (r *graphExprRewriter) collectAliases(t tree.TableExpr, scope map[string]bool) error {
	return r.graphFromNames(t, func(name string) { r.hide(scope, name) })
}

func (r *graphExprRewriter) graphFromNames(t tree.TableExpr, add func(string)) error {
	switch v := t.(type) {
	case *tree.AliasedTableExpr:
		if v.As.Alias != "" {
			add(string(v.As.Alias))
			return nil
		}
		return r.graphFromNames(v.Expr, add)
	case *tree.TableName:
		add(string(v.ObjectName))
	case *tree.JoinTableExpr:
		if err := r.graphFromNames(v.Left, add); err != nil {
			return err
		}
		if v.Right != nil {
			return r.graphFromNames(v.Right, add)
		}
	case *tree.ParenTableExpr:
		return r.graphFromNames(v.Expr, add)
	case *tree.ApplyTableExpr:
		if err := r.graphFromNames(v.Left, add); err != nil {
			return err
		}
		return r.graphFromNames(v.Right, add)
	case *tree.TableFunction:
		if v.Func != nil {
			add(v.Id())
		}
	case *tree.Select, *tree.GraphTable:
	default:
		return r.unsupported(t)
	}
	return nil
}

func (r *graphExprRewriter) tableExpr(t tree.TableExpr) error {
	switch v := t.(type) {
	case *tree.AliasedTableExpr:
		return r.tableExpr(v.Expr)
	case *tree.TableName, *tree.GraphTable:
		// A nested GRAPH_TABLE binds its own variables.
		return nil
	case *tree.JoinTableExpr:
		if err := r.tableExpr(v.Left); err != nil {
			return err
		}
		if v.Right != nil {
			if err := r.tableExpr(v.Right); err != nil {
				return err
			}
		}
		if on, ok := v.Cond.(*tree.OnJoinCond); ok && on != nil {
			rewritten, err := r.expr(on.Expr)
			if err != nil {
				return err
			}
			on.Expr = rewritten
		}
		return nil
	case *tree.ParenTableExpr:
		return r.tableExpr(v.Expr)
	case *tree.Select:
		return r.subquery(v)
	case *tree.ApplyTableExpr:
		if err := r.tableExpr(v.Left); err != nil {
			return err
		}
		return r.tableExpr(v.Right)
	case *tree.TableFunction:
		// The arguments may read earlier tables of the subquery, not graph values.
		if v.Func != nil {
			saved := r.inTableFn
			r.inTableFn = true
			err := r.each(v.Func.Exprs)
			r.inTableFn = saved
			if err != nil {
				return err
			}
		}
		if v.SelectStmt != nil {
			return r.subquery(v.SelectStmt)
		}
		return nil
	default:
		return r.unsupported(t)
	}
}
