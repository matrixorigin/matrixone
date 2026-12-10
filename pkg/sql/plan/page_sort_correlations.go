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

// visitPageScalarFreeNames finds scalar references that are not owned by any
// intervening SELECT. The caller must still prove ownership in the page's
// subject. Unknown local output contracts are deliberately not negative
// ownership evidence. Only traverse a local block when every FROM source has
// a complete output-name proof.
func visitPageScalarFreeNames(
	stmt tree.SelectStatement,
	orderScopes []*tree.With,
	columns func(tree.TableExpr, []*tree.With) []string,
	reserved map[string]struct{},
	visit func(*tree.UnresolvedName),
) {
	type scope struct {
		cols, quals map[string]struct{}
	}
	var scan func(tree.SelectStatement, []*tree.With, []scope, tree.OrderBy)
	scanExpr := func(expr tree.Expr, withs []*tree.With, frames []scope) {
		if expr == nil {
			return
		}
		walkGroupingSetOrderByExpr(expr, func(e tree.Expr) bool {
			switch n := e.(type) {
			case *tree.Subquery:
				scan(n.Select, withs, frames, nil)
				return false
			case *tree.UnresolvedName:
				if n.Star || n.NumParts < 1 || n.NumParts > 2 || n.CStrParts[0] == nil {
					return true
				}
				for _, frame := range frames {
					if n.NumParts == 1 {
						if _, local := frame.cols[strings.ToLower(n.ColName())]; local {
							return true
						}
					} else if n.CStrParts[1] == nil {
						return true
					} else if _, local := frame.quals[strings.ToLower(n.CStrParts[1].Compare())]; local {
						return true
					}
				}
				visit(n)
			}
			return true
		})
	}

	scan = func(stmt tree.SelectStatement, withs []*tree.With, frames []scope, orders tree.OrderBy) {
		switch sel := stmt.(type) {
		case *tree.Select:
			if sel.With != nil {
				withs = append([]*tree.With{sel.With}, withs...)
			}
			// A suffix on a parenthesized or set expression owns a different
			// scope from its enclosed SELECT. Do not infer input ownership
			// for such suffixes from the inner arm's local FROM.
			if _, direct := sel.Select.(*tree.SelectClause); direct {
				scan(sel.Select, withs, frames, sel.OrderBy)
			} else {
				scan(sel.Select, withs, frames, nil)
			}
		case *tree.ParenSelect:
			if sel.Select != nil {
				scan(sel.Select, withs, frames, nil)
			}
		case *tree.UnionClause:
			// Each arm has its own local scope. The union-level ORDER owns
			// the set output, not either arm's input.
			scan(sel.Left, withs, frames, nil)
			scan(sel.Right, withs, frames, nil)
		case *tree.SelectClause:
			local := scope{cols: map[string]struct{}{}, quals: map[string]struct{}{}}
			var joinExprs []tree.Expr
			var source func(tree.TableExpr) bool
			source = func(te tree.TableExpr) bool {
				switch tbl := te.(type) {
				case *tree.JoinTableExpr:
					if !source(tbl.Left) || (tbl.Right != nil && !source(tbl.Right)) {
						return false
					}
					if on, ok := tbl.Cond.(*tree.OnJoinCond); ok {
						joinExprs = append(joinExprs, on.Expr)
					}
					return true
				case *tree.ParenTableExpr:
					return source(tbl.Expr)
				}

				// An alias over a join may hide multiple relations. The
				// single-source proof cannot certify its complete output.
				var qualifier string
				var names []string
				switch tbl := te.(type) {
				case *tree.AliasedTableExpr:
					// Unwrap parentheses and singleton joins before deciding
					// whether this alias names a single provable source.
					for child := tbl.Expr; child != nil; {
						switch v := child.(type) {
						case *tree.ParenTableExpr:
							child = v.Expr
						case *tree.JoinTableExpr:
							if v.Right != nil {
								return false
							}
							child = v.Left
						case *tree.TableName:
							// A value-only FROM placeholder introduces no local
							// columns or qualifier, even under an alias.
							if isPlaceholderTableName(string(v.SchemaName), string(v.ObjectName)) {
								return true
							}
							child = nil
						default:
							child = nil
						}
					}
					qualifier = string(tbl.As.Alias)
					if qualifier == "" {
						if tn, ok := tbl.Expr.(*tree.TableName); ok {
							qualifier = string(tn.ObjectName)
						} else {
							return false
						}
					}
					for _, col := range tbl.As.Cols {
						names = append(names, string(col))
					}
				case *tree.TableName:
					if isPlaceholderTableName(string(tbl.SchemaName), string(tbl.ObjectName)) {
						return true
					}
					qualifier = string(tbl.ObjectName)
				default:
					return false
				}
				if len(names) == 0 {
					names = columns(te, withs)
				}
				if len(names) == 0 {
					return false
				}
				for _, name := range names {
					name = strings.ToLower(name)
					local.cols[name] = struct{}{}
					// A newly generated carry alias must not become a
					// locally bound reference in this scalar.
					reserved[name] = struct{}{}
				}
				if qualifier != "" {
					local.quals[strings.ToLower(qualifier)] = struct{}{}
				}
				return true
			}
			if sel.From != nil {
				for _, te := range sel.From.Tables {
					if !source(te) {
						return
					}
				}
			}
			inner := append([]scope{local}, frames...)
			for _, ex := range sel.Exprs {
				scanExpr(ex.Expr, withs, inner)
			}
			for _, ex := range joinExprs {
				scanExpr(ex, withs, inner)
			}
			if sel.Where != nil {
				scanExpr(sel.Where.Expr, withs, inner)
			}
			// Alias-bearing contexts can name a projected output. Shield
			// those spellings too, instead of treating them as correlations.
			for _, ex := range sel.Exprs {
				if ex.As != nil && !ex.As.Empty() {
					name := strings.ToLower(ex.As.Compare())
					local.cols[name] = struct{}{}
					reserved[name] = struct{}{}
				}
			}
			if sel.GroupBy != nil {
				for _, list := range sel.GroupBy.GroupByExprsList {
					for _, ex := range list {
						scanExpr(ex, withs, inner)
					}
				}
				for _, ex := range sel.GroupBy.GroupingSet {
					scanExpr(ex, withs, inner)
				}
			}
			if sel.Having != nil {
				scanExpr(sel.Having.Expr, withs, inner)
			}
			for _, order := range orders {
				if order != nil {
					scanExpr(order.Expr, withs, inner)
				}
			}
		}
	}
	scan(stmt, orderScopes, nil, nil)
}
