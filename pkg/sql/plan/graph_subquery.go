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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type graphSelectHeading struct {
	name       string
	provenance headingProvenance
	columnName string
}

// subquery rewrites correlated graph references inside a SELECT statement.
func (r *graphExprRewriter) subquery(s tree.SelectStatement) error {
	switch v := s.(type) {
	case *tree.Select:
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
		r.shadow = append(r.shadow, map[string]bool{})
		defer func() { r.shadow = r.shadow[:len(r.shadow)-1] }()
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
	r.shadow = append(r.shadow, scope)
	defer func() { r.shadow = r.shadow[:len(r.shadow)-1] }()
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
	slots, replacingSlots := r.values.(graphSlotValues)
	for i := range c.Exprs {
		item := &c.Exprs[i]
		if isGraphStar(item.Expr) {
			continue
		}
		// A derived table or UNION exposes this heading to its consumers.
		// Save it before rewriting in place, so SELECT a.id still exports id
		// even when it becomes a reference to the slot named "a.id".
		implicit := replacingSlots && (item.As == nil || item.As.Empty())
		var heading graphSelectHeading
		if implicit {
			heading.name, heading.provenance = implicitSelectHeading(item.Expr)
			// Capture the source name before a.id becomes graph_table.`a.id`.
			// HAVING also recognizes columns wrapped in unary plus. ORDER BY
			// applies its own, narrower direct-column rule when resolving names.
			if column, ok := havingDirectColumnExpr(item.Expr); ok {
				heading.columnName = column.ColName()
			}
		}
		rewritten, err := r.expr(item.Expr)
		if err != nil {
			return err
		}
		item.Expr = rewritten
		if implicit {
			if after, _ := implicitSelectHeading(rewritten); after != heading.name {
				builder := slots.planner.builder
				if builder.graphHeadings == nil {
					builder.graphHeadings = make(map[*tree.SelectExpr]graphSelectHeading)
				}
				builder.graphHeadings[item] = heading
			}
		}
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

func (r *graphExprRewriter) collectAliases(t tree.TableExpr, scope map[string]bool) error {
	switch v := t.(type) {
	case *tree.AliasedTableExpr:
		if v.As.Alias != "" {
			r.hide(scope, string(v.As.Alias))
			return nil
		}
		return r.collectAliases(v.Expr, scope)
	case *tree.TableName:
		r.hide(scope, string(v.ObjectName))
	case *tree.JoinTableExpr:
		if err := r.collectAliases(v.Left, scope); err != nil {
			return err
		}
		if v.Right != nil {
			return r.collectAliases(v.Right, scope)
		}
	case *tree.ParenTableExpr:
		return r.collectAliases(v.Expr, scope)
	case *tree.ApplyTableExpr:
		if err := r.collectAliases(v.Left, scope); err != nil {
			return err
		}
		return r.collectAliases(v.Right, scope)
	case *tree.TableFunction:
		if v.Func != nil {
			r.hide(scope, v.Id())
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
